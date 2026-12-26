/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.kafka.connect.runtime;

import org.apache.kafka.clients.consumer.AcknowledgeType;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.ShareConsumer;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicIdPartition;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.errors.InterruptException;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.sink.Ack;
import org.apache.kafka.connect.sink.AckType;
import org.apache.kafka.connect.sink.ShareSinkTask;
import org.apache.kafka.connect.sink.SinkRecord;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.ConcurrentModificationException;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.BiConsumer;
import java.util.function.Function;
import java.util.function.Supplier;

// Put and collect verdicts on the plugin lane; acknowledge the completed delivery on the consumer owner.
final class ShareSinkDelivery {
    private static final Logger log = LoggerFactory.getLogger(ShareSinkDelivery.class);

    private final List<Entry> entries;
    private final List<SinkRecord> delivered;
    private final Map<SinkRecord, List<Entry>> byInstance = new IdentityHashMap<>();
    private final Map<Coordinates, List<Entry>> byOriginal = new HashMap<>();
    private final Set<TopicPartition> partitions;
    private int unresolved;
    private boolean putReturned;
    private CompletedDelivery completed;

    ShareSinkDelivery(ConsumerRecords<byte[], byte[]> records,
                      Function<ConsumerRecord<byte[], byte[]>, ConversionResult> converter) {
        Objects.requireNonNull(records, "records");
        Objects.requireNonNull(converter, "converter");
        List<Entry> entries = new ArrayList<>(records.count());
        List<SinkRecord> delivered = new ArrayList<>(records.count());
        Set<TopicPartition> partitions = new LinkedHashSet<>();
        for (TopicPartition partition : records.partitions()) {
            if (!records.records(partition).isEmpty()) {
                partitions.add(partition);
            }
        }
        for (ConsumerRecord<byte[], byte[]> record : records) {
            ConversionResult result = converter.apply(record);
            if (result == null) {
                throw new ConnectException("Share sink conversion returned no classified outcome");
            }
            if (result.failure != null) {
                throw result.failure;
            }
            Entry entry = new Entry(record, result.record);
            entries.add(entry);
            if (result.record == null) {
                entry.verdict = AckType.ACCEPT;
            } else {
                delivered.add(result.record);
                byInstance.computeIfAbsent(result.record, ignored -> new ArrayList<>()).add(entry);
                byOriginal.computeIfAbsent(Coordinates.of(result.record), ignored -> new ArrayList<>()).add(entry);
                unresolved++;
            }
        }
        this.entries = List.copyOf(entries);
        this.delivered = List.copyOf(delivered);
        this.partitions = Set.copyOf(partitions);
    }

    void put(ShareSinkTask task) {
        Objects.requireNonNull(task, "task");
        if (!putReturned) {
            if (!delivered.isEmpty()) {
                task.put(new ArrayList<>(delivered));
            }
            putReturned = true;
        }
    }

    // Applies newly reported verdicts and returns whether every record now has one.
    boolean collect(Map<SinkRecord, Ack> verdicts) {
        if (!putReturned) {
            throw new IllegalStateException("Share verdicts are collected only after put returns");
        }
        if (verdicts != null) {
            match(verdicts).forEach(this::apply);
        }
        return resolved();
    }

    // Validates the whole result before any verdict is applied.
    private Map<Entry, Ack> match(Map<SinkRecord, Ack> verdicts) {
        Map<Entry, Ack> matched = new IdentityHashMap<>();
        for (Map.Entry<SinkRecord, Ack> verdict : verdicts.entrySet()) {
            SinkRecord record = verdict.getKey();
            Ack ack = verdict.getValue();
            if (record == null || ack == null) {
                throw new ConnectException("Share sink task returned a null record or verdict");
            }
            List<Entry> targets = resolve(record);
            if (targets.isEmpty()) {
                log.warn("Ignoring verdict {} for {}, which is not in the current share batch", ack.type(), describe(record));
            } else if (ack.type() == AckType.ERRANT_RECORD) {
                throw new ConnectException("Share sink task reported errant record " + describe(record)
                        + "; share mode requires errors.tolerance=none", ack.cause());
            }
            for (Entry target : targets) {
                if (matched.put(target, ack) != null) {
                    throw new ConnectException("Share sink task returned more than one verdict for " + describe(record));
                }
            }
        }
        return matched;
    }

    private void apply(Entry entry, Ack ack) {
        if (entry.verdict == null) {
            entry.verdict = ack.type();
            unresolved--;
        } else if (entry.verdict != ack.type()) {
            log.warn("Ignoring verdict {} for {}; its first verdict {} is final", ack.type(), describe(entry.record), entry.verdict);
        }
    }

    boolean resolved() {
        return putReturned && unresolved == 0;
    }

    // Gives every record without a verdict back to the broker, for example when the task stops.
    int releasePending() {
        int released = 0;
        for (Entry entry : entries) {
            if (entry.verdict == null) {
                entry.verdict = AckType.RELEASE;
                released++;
            }
        }
        unresolved = 0;
        return released;
    }

    CompletedDelivery complete() {
        if (completed == null) {
            if (!resolved()) {
                throw new IllegalStateException("Every share record needs a verdict before it is acknowledged");
            }
            List<ConsumerRecord<byte[], byte[]>> originals = new ArrayList<>(entries.size());
            List<AcknowledgeType> types = new ArrayList<>(entries.size());
            for (Entry entry : entries) {
                originals.add(entry.original);
                types.add(acknowledgeType(entry.verdict));
            }
            completed = new CompletedDelivery(List.copyOf(originals), List.copyOf(types), partitions);
        }
        return completed;
    }

    // Final verdicts keyed by the record objects passed to put.
    Map<SinkRecord, AckType> verdicts() {
        if (!resolved()) {
            throw new IllegalStateException("Every share record needs a verdict before verdicts are reported");
        }
        Map<SinkRecord, AckType> verdicts = new IdentityHashMap<>(delivered.size());
        for (Entry entry : entries) {
            if (entry.record != null) {
                verdicts.put(entry.record, entry.verdict);
            }
        }
        return Collections.unmodifiableMap(verdicts);
    }

    // Same object first, then the original coordinates that SinkRecord.newRecord keeps.
    private List<Entry> resolve(SinkRecord record) {
        List<Entry> sameInstance = byInstance.get(record);
        if (sameInstance != null) {
            return sameInstance;
        }
        List<Entry> sameOriginal = byOriginal.getOrDefault(Coordinates.of(record), List.of());
        for (Entry entry : sameOriginal) {
            if (entry.record != sameOriginal.get(0).record) {
                throw new ConnectException("Share sink task returned a copy of " + describe(record)
                        + ", but several records of the batch have those original coordinates");
            }
        }
        return sameOriginal;
    }

    private static AcknowledgeType acknowledgeType(AckType verdict) {
        return switch (verdict) {
            case ACCEPT -> AcknowledgeType.ACCEPT;
            case RELEASE -> AcknowledgeType.RELEASE;
            case ERRANT_RECORD -> throw new IllegalStateException("Errant share records are never acknowledged");
        };
    }

    private static String describe(SinkRecord record) {
        return record.originalTopic() + "-" + record.originalKafkaPartition() + "@" + record.originalKafkaOffset();
    }

    private record Coordinates(String topic, Integer partition, long offset) {
        private static Coordinates of(SinkRecord record) {
            return new Coordinates(record.originalTopic(), record.originalKafkaPartition(), record.originalKafkaOffset());
        }
    }

    private static final class Entry {
        private final ConsumerRecord<byte[], byte[]> original;
        private final SinkRecord record;
        private AckType verdict;

        private Entry(ConsumerRecord<byte[], byte[]> original, SinkRecord record) {
            this.original = original;
            this.record = record;
        }
    }

    static final class ConversionResult {
        private static final ConversionResult FILTERED = new ConversionResult(null, null);
        private final SinkRecord record;
        private final RuntimeException failure;

        private ConversionResult(SinkRecord record, RuntimeException failure) {
            this.record = record;
            this.failure = failure;
        }

        static ConversionResult deliver(SinkRecord record) {
            return new ConversionResult(Objects.requireNonNull(record, "record"), null);
        }

        static ConversionResult filtered() {
            return FILTERED;
        }

        static ConversionResult failed(RuntimeException failure) {
            return new ConversionResult(null, Objects.requireNonNull(failure, "failure"));
        }
    }

    static final class CompletedDelivery {
        private final List<ConsumerRecord<byte[], byte[]>> originals;
        private final List<AcknowledgeType> types;
        private final Set<TopicPartition> partitions;
        private AcknowledgementResult acknowledgementResult;

        private CompletedDelivery(List<ConsumerRecord<byte[], byte[]>> originals, List<AcknowledgeType> types,
                                  Set<TopicPartition> partitions) {
            this.originals = originals;
            this.types = types;
            this.partitions = partitions;
        }

        boolean matchesOriginals(List<ConsumerRecord<byte[], byte[]>> expected) {
            if (originals.size() != expected.size()) {
                return false;
            }
            for (int i = 0; i < originals.size(); i++) {
                if (originals.get(i) != expected.get(i)) {
                    return false;
                }
            }
            return true;
        }

        Optional<AcknowledgementResult> acknowledgementResult() {
            return Optional.ofNullable(acknowledgementResult);
        }

        AcknowledgementResult acknowledge(ShareConsumer<byte[], byte[]> consumer, Duration timeout) {
            if (acknowledgementResult != null) {
                return acknowledgementResult;
            }
            Objects.requireNonNull(consumer, "consumer");
            Objects.requireNonNull(timeout, "timeout");
            if (timeout.isNegative() || timeout.toMillis() < 0) {
                throw new IllegalArgumentException("Acknowledgement timeout must not be negative");
            }
            return acknowledge(consumer, (original, type) -> consumer.acknowledge(original, type), () -> timeout);
        }

        AcknowledgementResult acknowledge(ShareConsumer<byte[], byte[]> consumer,
                                          BiConsumer<ConsumerRecord<byte[], byte[]>, AcknowledgeType> stage,
                                          Supplier<Duration> commitTimeout) {
            if (acknowledgementResult != null) {
                return acknowledgementResult;
            }
            Objects.requireNonNull(consumer, "consumer");
            Objects.requireNonNull(stage, "stage");
            Objects.requireNonNull(commitTimeout, "commitTimeout");
            try {
                if (originals.isEmpty()) {
                    acknowledgementResult = AcknowledgementResult.fromResponses(partitions, Map.of());
                } else {
                    for (int i = 0; i < originals.size(); i++) {
                        stage.accept(originals.get(i), types.get(i));
                    }
                    acknowledgementResult = AcknowledgementResult.fromResponses(partitions, consumer.commitSync(commitTimeout.get()));
                }
            } catch (RuntimeException failure) {
                acknowledgementResult = AcknowledgementResult.unknown(partitions, failure);
                if (failure instanceof WakeupException || failure instanceof InterruptException
                        || failure instanceof ConcurrentModificationException) {
                    throw failure;
                }
            }
            return acknowledgementResult;
        }
    }

    enum AcknowledgementStatus {
        CONFIRMED,
        REPORTED_ERROR,
        UNKNOWN
    }

    static final class AcknowledgementResult {
        private final Map<TopicPartition, AcknowledgementStatus> statuses;
        private final Map<TopicPartition, RuntimeException> causes;
        private final Map<TopicIdPartition, Optional<KafkaException>> responses;
        private final boolean allConfirmed;

        private AcknowledgementResult(Map<TopicPartition, AcknowledgementStatus> statuses,
                                      Map<TopicPartition, RuntimeException> causes,
                                      Map<TopicIdPartition, Optional<KafkaException>> responses) {
            this.statuses = Map.copyOf(statuses);
            this.causes = Map.copyOf(causes);
            this.responses = Map.copyOf(responses);
            this.allConfirmed = !statuses.containsValue(AcknowledgementStatus.REPORTED_ERROR)
                    && !statuses.containsValue(AcknowledgementStatus.UNKNOWN);
        }

        private static AcknowledgementResult fromResponses(Set<TopicPartition> partitions,
                                                            Map<TopicIdPartition, Optional<KafkaException>> responses) {
            Map<TopicIdPartition, Optional<KafkaException>> snapshot = Map.copyOf(responses);
            Map<TopicPartition, Optional<KafkaException>> byPartition = new HashMap<>(partitions.size());
            Set<TopicPartition> ambiguous = new HashSet<>();
            for (Map.Entry<TopicIdPartition, Optional<KafkaException>> entry : snapshot.entrySet()) {
                TopicPartition partition = entry.getKey().topicPartition();
                if (partitions.contains(partition) && byPartition.putIfAbsent(partition, entry.getValue()) != null) {
                    ambiguous.add(partition);
                }
            }
            Map<TopicPartition, AcknowledgementStatus> statuses = new HashMap<>(partitions.size());
            Map<TopicPartition, RuntimeException> causes = new HashMap<>();
            for (TopicPartition partition : partitions) {
                Optional<KafkaException> error = byPartition.get(partition);
                if (ambiguous.contains(partition)) {
                    statuses.put(partition, AcknowledgementStatus.UNKNOWN);
                    causes.put(partition, new ConnectException("Ambiguous acknowledgement response for " + partition));
                } else if (error == null) {
                    statuses.put(partition, AcknowledgementStatus.UNKNOWN);
                    causes.put(partition, new ConnectException("Missing acknowledgement response for " + partition));
                } else if (error.isPresent()) {
                    statuses.put(partition, AcknowledgementStatus.REPORTED_ERROR);
                    causes.put(partition, error.get());
                } else {
                    statuses.put(partition, AcknowledgementStatus.CONFIRMED);
                }
            }
            return new AcknowledgementResult(statuses, causes, snapshot);
        }

        private static AcknowledgementResult unknown(Set<TopicPartition> partitions, RuntimeException failure) {
            Map<TopicPartition, AcknowledgementStatus> statuses = new HashMap<>(partitions.size());
            Map<TopicPartition, RuntimeException> causes = new HashMap<>(partitions.size());
            for (TopicPartition partition : partitions) {
                statuses.put(partition, AcknowledgementStatus.UNKNOWN);
                causes.put(partition, failure);
            }
            return new AcknowledgementResult(statuses, causes, Map.of());
        }

        Map<TopicPartition, AcknowledgementStatus> statuses() {
            return statuses;
        }

        AcknowledgementResult withExpectedTopicIds(Map<TopicPartition, Uuid> expected) {
            Map<TopicPartition, AcknowledgementStatus> checkedStatuses = new HashMap<>(statuses);
            Map<TopicPartition, RuntimeException> checkedCauses = new HashMap<>(causes);
            expected.forEach((partition, topicId) -> {
                TopicIdPartition identity = new TopicIdPartition(topicId, partition);
                if (!responses.containsKey(identity)) {
                    checkedStatuses.put(partition, AcknowledgementStatus.UNKNOWN);
                    checkedCauses.computeIfAbsent(partition,
                            ignored -> new ConnectException("Share acknowledgement identity was not confirmed for " + partition));
                }
            });
            return new AcknowledgementResult(checkedStatuses, checkedCauses, responses);
        }

        Optional<RuntimeException> cause(TopicPartition partition) {
            return Optional.ofNullable(causes.get(partition));
        }

        Map<TopicIdPartition, Optional<KafkaException>> responses() {
            return responses;
        }

        boolean allConfirmed() {
            return allConfirmed;
        }
    }
}
