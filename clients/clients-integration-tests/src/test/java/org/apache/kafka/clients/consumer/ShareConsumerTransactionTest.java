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
package org.apache.kafka.clients.consumer;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.internals.ShareTransactionParticipant;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.test.ClusterInstance;
import org.apache.kafka.common.test.api.ClusterConfigProperty;
import org.apache.kafka.common.test.api.ClusterFeature;
import org.apache.kafka.common.test.api.ClusterTest;
import org.apache.kafka.common.test.api.ClusterTestDefaults;
import org.apache.kafka.common.test.api.Type;
import org.apache.kafka.server.common.Feature;
import org.apache.kafka.test.TestUtils;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@ClusterTestDefaults(
    types = {Type.KRAFT},
    brokers = 3,
    controllers = 3,
    serverProperties = {
        @ClusterConfigProperty(key = "unstable.api.versions.enable", value = "true"),
        @ClusterConfigProperty(key = "unstable.feature.versions.enable", value = "true"),
        @ClusterConfigProperty(key = "offsets.topic.replication.factor", value = "3"),
        @ClusterConfigProperty(key = "share.coordinator.state.topic.min.isr", value = "2"),
        @ClusterConfigProperty(key = "share.coordinator.state.topic.num.partitions", value = "3"),
        @ClusterConfigProperty(key = "share.coordinator.state.topic.replication.factor", value = "3"),
        @ClusterConfigProperty(key = "transaction.state.log.min.isr", value = "2"),
        @ClusterConfigProperty(key = "transaction.state.log.replication.factor", value = "3")
    }
)
public class ShareConsumerTransactionTest extends ShareConsumerTestBase {

    public ShareConsumerTransactionTest(ClusterInstance cluster) {
        super(cluster);
    }

    @ClusterTest(features = {
        @ClusterFeature(feature = Feature.SHARE_VERSION, version = 3),
        @ClusterFeature(feature = Feature.TRANSACTION_VERSION, version = 2)
    })
    public void testCommitMappedOutputAndFilteredInput() throws Exception {
        verifyCommitMappedOutputAndFilteredInput(false);
    }

    @ClusterTest(features = {
        @ClusterFeature(feature = Feature.SHARE_VERSION, version = 3),
        @ClusterFeature(feature = Feature.TRANSACTION_VERSION, version = 2)
    })
    public void testSourceLeaderLossAfterCommit() throws Exception {
        verifyCommitMappedOutputAndFilteredInput(true);
    }

    @ClusterTest(features = {
        @ClusterFeature(feature = Feature.SHARE_VERSION, version = 3),
        @ClusterFeature(feature = Feature.TRANSACTION_VERSION, version = 2)
    })
    public void testAbortedRecordsAreRedelivered() throws Exception {
        TopicPartition input = new TopicPartition("transaction-input", 0);
        TopicPartition output = new TopicPartition("transaction-output", 0);
        for (TopicPartition partition : List.of(input, output)) {
            cluster.createTopic(partition.topic(), 1, (short) 3, Map.of("min.insync.replicas", "2"));
        }
        String groupId = "transaction-share-group";
        alterShareAutoOffsetReset(groupId, "earliest");
        try (Producer<byte[], byte[]> inputProducer = createProducer();
             StagingFailureProducer producer = new StagingFailureProducer(cluster.bootstrapServers());
             ShareConsumer<byte[], byte[]> consumer = createShareConsumer(groupId, Map.of(
                 ConsumerConfig.SHARE_ACKNOWLEDGEMENT_MODE_CONFIG, "transactional",
                 ConsumerConfig.SHARE_ACQUIRE_MODE_CONFIG, RECORD_LIMIT));
             var admin = createAdminClient();
             Consumer<byte[], byte[]> outputConsumer = cluster.consumer(Map.of(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed"))) {
            for (byte value = 0; value < 3; value++) {
                inputProducer.send(new ProducerRecord<>(input.topic(), new byte[] {value}));
            }
            inputProducer.flush();
            producer.initTransactions();
            consumer.setTransactionContextProvider(producer);
            consumer.subscribe(List.of(input.topic()));
            List<ConsumerRecord<byte[], byte[]>> records = waitedPoll(consumer, 1000L, 3).records(input);

            // The producer aborts before the brokers know about the acknowledgement.
            forwardInTransaction(producer, consumer, output.topic(), records.get(0));
            producer.abortTransaction();

            // The producer aborts when the acknowledgement is already staged in the share-group state.
            producer.failAfterStaging = true;
            forwardInTransaction(producer, consumer, output.topic(), records.get(1));
            assertThrows(KafkaException.class, producer::commitTransaction);
            producer.abortTransaction();
            producer.failAfterStaging = false;

            forwardInTransaction(producer, consumer, output.topic(), records.get(2));
            producer.commitTransaction();

            Map<Long, Optional<Short>> redelivered = new TreeMap<>();
            TestUtils.waitForCondition(() -> {
                for (ConsumerRecord<byte[], byte[]> record : consumer.poll(Duration.ofMillis(500))) {
                    redelivered.put(record.offset(), record.deliveryCount());
                    forwardInTransaction(producer, consumer, output.topic(), record);
                    producer.commitTransaction();
                }
                return redelivered.size() == 2;
            }, "The records of the aborted transactions were not delivered again");
            assertEquals(Map.of(0L, Optional.of((short) 2), 1L, Optional.of((short) 2)), redelivered);

            verifySharePartitionLag(admin, groupId, input, 0);
            assertTrue(consumer.poll(Duration.ofSeconds(2)).isEmpty());

            outputConsumer.assign(List.of(output));
            List<Byte> outputValues = new ArrayList<>();
            TestUtils.waitForCondition(() -> {
                outputConsumer.poll(Duration.ofMillis(250)).forEach(record -> outputValues.add(record.value()[0]));
                return outputValues.size() >= 3;
            }, "The committed output was not visible");
            outputConsumer.poll(Duration.ofSeconds(1)).forEach(record -> outputValues.add(record.value()[0]));
            assertEquals(List.of((byte) 0, (byte) 1, (byte) 2), outputValues.stream().sorted().toList());
        }
    }

    private static void forwardInTransaction(
        Producer<byte[], byte[]> producer,
        ShareConsumer<byte[], byte[]> consumer,
        String outputTopic,
        ConsumerRecord<byte[], byte[]> record
    ) {
        producer.beginTransaction();
        producer.send(new ProducerRecord<>(outputTopic, record.value()));
        consumer.acknowledge(record, AcknowledgeType.ACCEPT);
    }

    /**
     * Can fail a commit after the brokers staged the acknowledgements, so that only the abort marker can release them.
     */
    private static class StagingFailureProducer extends KafkaProducer<byte[], byte[]> {
        private volatile boolean failAfterStaging;

        private StagingFailureProducer(String bootstrapServers) {
            super(Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers,
                ProducerConfig.TRANSACTIONAL_ID_CONFIG, "transaction-share-task"
            ), new ByteArraySerializer(), new ByteArraySerializer());
        }

        @Override
        public ShareTransactionParticipant.Registration registerShareTransactionParticipant(ShareTransactionParticipant participant) {
            return super.registerShareTransactionParticipant(new ShareTransactionParticipant() {
                @Override
                public CompletableFuture<Void> stage(TransactionContext transaction) {
                    return participant.stage(transaction).thenRun(() -> {
                        if (failAfterStaging) throw new KafkaException("Failed after staging");
                    });
                }

                @Override
                public void complete(TransactionContext transaction, Outcome outcome, RuntimeException exception) {
                    participant.complete(transaction, outcome, exception);
                }
            });
        }
    }

    private void verifyCommitMappedOutputAndFilteredInput(boolean shutDownSourceLeader) throws Exception {
        TopicPartition input = new TopicPartition("transaction-input", 0);
        TopicPartition output = new TopicPartition("transaction-output", 0);
        for (TopicPartition partition : List.of(input, output)) {
            cluster.createTopic(partition.topic(), 1, (short) 3, Map.of("min.insync.replicas", "2"));
        }
        String groupId = "transaction-share-group";
        alterShareAutoOffsetReset(groupId, "earliest");
        alterShareIsolationLevel(groupId, "read_committed");
        Map<String, Object> consumerConfig = Map.of(
            ConsumerConfig.SHARE_ACKNOWLEDGEMENT_MODE_CONFIG, "transactional",
            ConsumerConfig.SHARE_ACQUIRE_MODE_CONFIG, RECORD_LIMIT,
            ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 1
        );
        try (Producer<byte[], byte[]> inputProducer = createProducer();
             KafkaProducer<byte[], byte[]> producer = (KafkaProducer<byte[], byte[]>) cluster.<byte[], byte[]>producer(
                 Map.of(ProducerConfig.TRANSACTIONAL_ID_CONFIG, "transaction-share-task"));
             ShareConsumer<byte[], byte[]> consumer = createShareConsumer(groupId, consumerConfig);
             var admin = createAdminClient();
             Consumer<byte[], byte[]> outputConsumer = cluster.consumer(Map.of(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed"))) {
            inputProducer.send(new ProducerRecord<>(input.topic(), null, new byte[] {1})).get();
            inputProducer.send(new ProducerRecord<>(input.topic(), null, new byte[] {2})).get();
            producer.initTransactions();
            consumer.setTransactionContextProvider(producer);
            consumer.subscribe(List.of(input.topic()));

            ConsumerRecord<byte[], byte[]> first = waitedPoll(consumer, 1000L, 1).iterator().next();
            assertEquals(0L, first.offset());
            producer.beginTransaction();
            producer.send(new ProducerRecord<>(output.topic(), new byte[] {1}, new byte[] {11}));
            consumer.acknowledge(first, AcknowledgeType.ACCEPT);
            producer.commitTransaction();

            if (shutDownSourceLeader) {
                int originalLeader = topicPartitionLeader(admin, input.topic(), input.partition()).get(0);
                cluster.shutdownBroker(originalLeader);
                TestUtils.waitForCondition(() -> topicPartitionLeader(admin, input.topic(), input.partition())
                    .stream().anyMatch(leader -> leader != originalLeader), "The source partition did not elect a new leader");
            }
            ConsumerRecord<byte[], byte[]> filtered = waitedPoll(consumer, 1000L, 1).iterator().next();
            assertEquals(1L, filtered.offset());
            producer.beginTransaction();
            consumer.acknowledge(filtered, AcknowledgeType.ACCEPT);
            producer.commitTransaction();

            verifySharePartitionLag(admin, groupId, input, 0);
            assertTrue(consumer.poll(Duration.ofSeconds(2)).isEmpty());

            outputConsumer.assign(List.of(output));
            List<ConsumerRecord<byte[], byte[]>> outputRecords = new ArrayList<>();
            TestUtils.waitForCondition(() -> {
                outputConsumer.poll(Duration.ofMillis(250)).forEach(outputRecords::add);
                return !outputRecords.isEmpty();
            }, "The committed output was not visible");
            outputConsumer.poll(Duration.ofSeconds(1)).forEach(outputRecords::add);
            assertEquals(1, outputRecords.size());
            assertArrayEquals(new byte[] {1}, outputRecords.get(0).key());
            assertArrayEquals(new byte[] {11}, outputRecords.get(0).value());
        }
    }
}
