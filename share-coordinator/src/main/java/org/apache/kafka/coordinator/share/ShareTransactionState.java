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

package org.apache.kafka.coordinator.share;

import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.message.ReadShareGroupStateResponseData;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.coordinator.share.generated.ShareUpdateValue;
import org.apache.kafka.server.share.SharePartitionKey;
import org.apache.kafka.server.share.persister.PersisterStateBatch;
import org.apache.kafka.timeline.SnapshotRegistry;
import org.apache.kafka.timeline.TimelineHashMap;
import org.apache.kafka.timeline.TimelineHashSet;

import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.stream.LongStream;

/**
 * The acknowledgements staged by open transactions, and the log offsets which must be retained for them.
 * State is indexed by share partition and by producer id, so an ordinary write or a transaction marker
 * does not get slower when there are many other transactions.
 */
final class ShareTransactionState {
    record Intent(String transactionalId, short producerEpoch, Uuid incarnationId, long firstLogOffset,
                  List<PersisterStateBatch> batches) {
        Intent {
            batches = List.copyOf(batches);
        }
    }

    private final SnapshotRegistry registry;
    // Staged acknowledgements by share partition and producer id. The nested maps are never empty.
    private final TimelineHashMap<SharePartitionKey, TimelineHashMap<Long, Intent>> pending;
    // Share partitions with staged acknowledgements by producer id. The nested sets are never empty.
    private final TimelineHashMap<Long, TimelineHashSet<SharePartitionKey>> partitionsByProducer;
    // First log offset of the completed acknowledgements which are not covered by a snapshot yet.
    private final TimelineHashMap<SharePartitionKey, Long> unsnapshotted;

    ShareTransactionState(SnapshotRegistry registry) {
        this.registry = registry;
        this.pending = new TimelineHashMap<>(registry, 0);
        this.partitionsByProducer = new TimelineHashMap<>(registry, 0);
        this.unsnapshotted = new TimelineHashMap<>(registry, 0);
    }

    boolean hasPending(SharePartitionKey key) {
        return pending.containsKey(key);
    }

    /**
     * @return The first offset staged for the share partition, or Long.MAX_VALUE if there is none.
     */
    long firstPendingOffset(SharePartitionKey key) {
        return intents(key).values().stream()
            .flatMap(intent -> intent.batches().stream())
            .mapToLong(PersisterStateBatch::firstOffset)
            .min().orElse(Long.MAX_VALUE);
    }

    /**
     * Checks a write against the staged acknowledgements. The transactional id is null for an ordinary write.
     */
    Errors validate(SharePartitionKey key, String transactionalId, long producerId, short producerEpoch,
                    List<PersisterStateBatch> batches) {
        if (transactionalId != null && hasConflictingBatches(batches)) return Errors.INVALID_REQUEST;
        for (Map.Entry<Long, Intent> entry : intents(key).entrySet()) {
            Intent held = entry.getValue();
            boolean sameProducer = transactionalId != null && entry.getKey() == producerId;
            if (sameProducer && !held.transactionalId().equals(transactionalId)) return Errors.INVALID_REQUEST;
            // The marker of the producer's previous transaction is still to come.
            if (sameProducer && held.producerEpoch() != producerEpoch) return Errors.CONCURRENT_TRANSACTIONS;
            for (PersisterStateBatch heldBatch : held.batches()) {
                if (batches.stream().anyMatch(batch -> overlaps(heldBatch, batch) &&
                        !(sameProducer && sameAcknowledgement(heldBatch, batch)))) return Errors.INVALID_RECORD_STATE;
            }
        }
        return Errors.NONE;
    }

    private static boolean hasConflictingBatches(List<PersisterStateBatch> batches) {
        for (int i = 0; i < batches.size(); i++) {
            for (int j = i + 1; j < batches.size(); j++) {
                PersisterStateBatch a = batches.get(i);
                PersisterStateBatch b = batches.get(j);
                if (overlaps(a, b) && !sameAcknowledgement(a, b)) return true;
            }
        }
        return false;
    }

    private static boolean sameAcknowledgement(PersisterStateBatch a, PersisterStateBatch b) {
        return a.deliveryState() == b.deliveryState() && a.deliveryCount() == b.deliveryCount();
    }

    boolean isDuplicate(SharePartitionKey key, long producerId, List<PersisterStateBatch> batches) {
        Intent intent = intents(key).get(producerId);
        if (intent == null) return false;
        for (PersisterStateBatch batch : batches) {
            long next = batch.firstOffset();
            boolean covered = false;
            for (PersisterStateBatch held : intent.batches()) {
                if (held.lastOffset() < next) continue;
                if (held.firstOffset() > next || !sameAcknowledgement(held, batch)) break;
                if (held.lastOffset() >= batch.lastOffset()) {
                    covered = true;
                    break;
                }
                next = held.lastOffset() + 1;
            }
            if (!covered) return false;
        }
        return true;
    }

    void replay(long offset, SharePartitionKey key, long producerId, short producerEpoch, ShareUpdateValue value) {
        List<PersisterStateBatch> batches = value.stateBatches().stream()
            .map(batch -> new PersisterStateBatch(batch.firstOffset(), batch.lastOffset(),
                batch.deliveryState(), batch.deliveryCount()))
            .toList();
        long firstLogOffset = offset;
        Intent previous = intents(key).get(producerId);
        if (previous != null) {
            if (!previous.transactionalId().equals(value.transactionalId()) || previous.producerEpoch() != producerEpoch ||
                    !previous.incarnationId().equals(value.stateIncarnationId())) {
                throw new IllegalStateException("Conflicting share transaction identity during replay");
            }
            batches = new PersisterStateBatchCombiner(previous.batches(), batches, 0).combineStateBatches();
            firstLogOffset = previous.firstLogOffset();
        }
        pending.computeIfAbsent(key, __ -> new TimelineHashMap<>(registry, 1)).put(producerId,
            new Intent(value.transactionalId(), producerEpoch, value.stateIncarnationId(), firstLogOffset, batches));
        partitionsByProducer.computeIfAbsent(producerId, __ -> new TimelineHashSet<>(registry, 1)).add(key);
    }

    /**
     * Removes the staged acknowledgements of a producer. A producer has one open transaction at most, and the log
     * rejects markers with an old epoch, so the producer id identifies the transaction.
     */
    Map<SharePartitionKey, Intent> complete(long producerId) {
        TimelineHashSet<SharePartitionKey> partitions = partitionsByProducer.remove(producerId);
        if (partitions == null) return Map.of();
        Map<SharePartitionKey, Intent> completed = new HashMap<>();
        for (SharePartitionKey key : partitions) {
            TimelineHashMap<Long, Intent> intents = pending.get(key);
            Intent intent = intents.remove(producerId);
            if (intents.isEmpty()) pending.remove(key);
            unsnapshotted.merge(key, intent.firstLogOffset(), Math::min);
            completed.put(key, intent);
        }
        return completed;
    }

    void snapshot(SharePartitionKey key) {
        unsnapshotted.remove(key);
    }

    void delete(SharePartitionKey key) {
        unsnapshotted.remove(key);
        TimelineHashMap<Long, Intent> intents = pending.remove(key);
        if (intents == null) return;
        intents.keySet().forEach(producerId -> {
            TimelineHashSet<SharePartitionKey> partitions = partitionsByProducer.get(producerId);
            partitions.remove(key);
            if (partitions.isEmpty()) partitionsByProducer.remove(producerId);
        });
    }

    boolean needsSnapshot() {
        return !unsnapshotted.isEmpty();
    }

    boolean needsSnapshot(SharePartitionKey key) {
        return unsnapshotted.containsKey(key);
    }

    OptionalLong firstRequiredOffset() {
        return LongStream.concat(
            pending.values().stream().flatMap(intents -> intents.values().stream()).mapToLong(Intent::firstLogOffset),
            unsnapshotted.values().stream().mapToLong(Long::longValue)).min();
    }

    List<ReadShareGroupStateResponseData.PendingTransaction> read(SharePartitionKey key) {
        return intents(key).entrySet().stream()
            .sorted(Map.Entry.comparingByKey())
            .map(entry -> new ReadShareGroupStateResponseData.PendingTransaction()
                .setTransactionalId(entry.getValue().transactionalId())
                .setProducerId(entry.getKey())
                .setProducerEpoch(entry.getValue().producerEpoch())
                .setStateBatches(entry.getValue().batches().stream()
                    .sorted(Comparator.comparingLong(PersisterStateBatch::firstOffset))
                    .map(batch -> new ReadShareGroupStateResponseData.StateBatch()
                        .setFirstOffset(batch.firstOffset()).setLastOffset(batch.lastOffset())
                        .setDeliveryState(batch.deliveryState()).setDeliveryCount(batch.deliveryCount()))
                    .toList()))
            .toList();
    }

    Optional<ShareCoordinatorShard.TransactionCompletion> completion(long producerId) {
        TimelineHashSet<SharePartitionKey> partitions = partitionsByProducer.get(producerId);
        if (partitions == null) return Optional.empty();
        Intent intent = pending.get(partitions.iterator().next()).get(producerId);
        return Optional.of(new ShareCoordinatorShard.TransactionCompletion(
            intent.transactionalId(), producerId, intent.producerEpoch(), Set.copyOf(partitions)));
    }

    private Map<Long, Intent> intents(SharePartitionKey key) {
        TimelineHashMap<Long, Intent> intents = pending.get(key);
        return intents == null ? Map.of() : intents;
    }

    static boolean overlaps(PersisterStateBatch a, PersisterStateBatch b) {
        return a.firstOffset() <= b.lastOffset() && b.firstOffset() <= a.lastOffset();
    }
}
