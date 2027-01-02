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
package org.apache.kafka.tiered.storage.integration;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewPartitionReassignment;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.IsolationLevel;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.test.ClusterInstance;
import org.apache.kafka.common.test.api.ClusterConfig;
import org.apache.kafka.common.test.api.ClusterTemplate;
import org.apache.kafka.common.test.api.Type;
import org.apache.kafka.storage.internals.log.UnifiedLog;
import org.apache.kafka.test.TestUtils;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

import static org.apache.kafka.tiered.storage.utils.TieredStorageTestUtils.createServerPropsForRemoteStorage;
import static org.apache.kafka.tiered.storage.utils.TieredStorageTestUtils.createTopicConfigForRemoteStorage;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Test Cases:
 *    A replica that builds its state from tiered storage, after the leader replied with
 *    OFFSET_MOVED_TO_TIERED_STORAGE, has the same producer state as the leader.
 */
public final class RestoreProducerStateFromTieredStorageTest {

    private static final int BROKER_COUNT = 2;
    private static final int BROKER_0 = 0;
    private static final int BROKER_1 = 1;
    private static final TopicPartition TP = new TopicPartition("topicA", 0);

    @SuppressWarnings("unused")
    private static List<ClusterConfig> clusterConfig() {
        Map<String, String> serverProps = createServerPropsForRemoteStorage(
                RestoreProducerStateFromTieredStorageTest.class.getSimpleName().toLowerCase(Locale.ROOT),
                BROKER_COUNT,
                1);
        serverProps.put("transaction.state.log.num.partitions", "1");
        serverProps.put("transaction.state.log.replication.factor", "1");
        serverProps.put("transaction.state.log.min.isr", "1");
        return List.of(ClusterConfig.defaultBuilder()
                .setTypes(Set.of(Type.KRAFT))
                .setBrokers(BROKER_COUNT)
                .setServerProperties(serverProps)
                .build());
    }

    @ClusterTemplate("clusterConfig")
    public void testReplicaBuiltFromTieredStorageHasProducerStateOfLeader(ClusterInstance cluster) throws Exception {
        final int oneBatchPerSegment = 1;
        try (Admin admin = cluster.admin()) {
            admin.createTopics(List.of(new NewTopic(TP.topic(), Map.of(TP.partition(), List.of(BROKER_0)))
                    .configs(createTopicConfigForRemoteStorage(true, oneBatchPerSegment)))).all().get();
            cluster.waitTopicCreation(TP.topic(), 1);

            // offset 0: a record of an idempotent producer, which writes nothing else
            // offset 1: a record of a transaction
            // offset 2: the ABORT marker of that transaction
            try (Producer<byte[], byte[]> producer = cluster.producer(Map.of(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true))) {
                producer.send(new ProducerRecord<>(TP.topic(), TP.partition(), null, new byte[1])).get();
            }
            try (Producer<byte[], byte[]> producer = cluster.producer(Map.of(ProducerConfig.TRANSACTIONAL_ID_CONFIG, "txn"))) {
                producer.initTransactions();
                producer.beginTransaction();
                producer.send(new ProducerRecord<>(TP.topic(), TP.partition(), null, new byte[1])).get();
                producer.abortTransaction();
            }
            // The segments of offsets 0 and 1 are offloaded and deleted locally. The ABORT marker stays in the local log.
            TestUtils.waitForCondition(() -> log(cluster, BROKER_0).localLogStartOffset() == 2L,
                    "The segments of offsets 0 and 1 were not offloaded and deleted from the local log of broker 0");

            // Broker 1 fetches from offset 0, gets OFFSET_MOVED_TO_TIERED_STORAGE and builds its state from tiered
            // storage. Then it replicates the ABORT marker.
            reassign(admin, List.of(BROKER_0, BROKER_1));
            UnifiedLog leaderLog = log(cluster, BROKER_0);
            UnifiedLog followerLog = log(cluster, BROKER_1);
            long logEndOffset = leaderLog.logEndOffset();
            TestUtils.waitForCondition(() -> followerLog.logEndOffset() == logEndOffset,
                    "Broker 1 did not catch up with the leader");
            assertEquals(2L, followerLog.localLogStartOffset(), "Broker 1 should have built its state from tiered storage");

            Set<Long> leaderProducerIds = Set.copyOf(leaderLog.producerStateManager().activeProducers().keySet());
            Set<Long> followerProducerIds = Set.copyOf(followerLog.producerStateManager().activeProducers().keySet());
            var leaderAbortedTxns = leaderLog.collectAbortedTransactions(2L, logEndOffset);
            var followerAbortedTxns = followerLog.collectAbortedTransactions(2L, logEndOffset);
            assertEquals(2, leaderProducerIds.size());
            assertEquals(1, leaderAbortedTxns.size());

            // The replica built from tiered storage becomes the leader and serves a read_committed consumer.
            reassign(admin, List.of(BROKER_1));
            List<Long> consumedOffsets = consumeReadCommitted(cluster, logEndOffset);

            assertAll(
                () -> assertEquals(leaderProducerIds, followerProducerIds,
                        "The replica built from tiered storage should know the producers of the offloaded records"),
                () -> assertEquals(leaderAbortedTxns, followerAbortedTxns,
                        "The replica built from tiered storage should record the aborted transaction that started in the offloaded records"),
                () -> assertEquals(List.of(0L), consumedOffsets,
                        "A read_committed consumer should not read the aborted record at offset 1")
            );
        }
    }

    private static void reassign(Admin admin, List<Integer> replicas) throws Exception {
        admin.alterPartitionReassignments(Map.of(TP, Optional.of(new NewPartitionReassignment(replicas)))).all().get();
        TestUtils.waitForCondition(() -> {
            TopicPartitionInfo partition = admin.describeTopics(List.of(TP.topic())).allTopicNames().get()
                    .get(TP.topic()).partitions().get(TP.partition());
            Set<Integer> isr = partition.isr().stream().map(Node::id).collect(Collectors.toSet());
            return admin.listPartitionReassignments().reassignments().get().isEmpty()
                    && partition.leader() != null
                    && partition.leader().id() == replicas.get(0)
                    && isr.equals(Set.copyOf(replicas));
        }, "The partition was not reassigned to " + replicas);
    }

    private static UnifiedLog log(ClusterInstance cluster, int brokerId) {
        return cluster.brokers().get(brokerId).logManager().getLog(TP, false).orElseThrow();
    }

    private static List<Long> consumeReadCommitted(ClusterInstance cluster, long untilOffset) throws InterruptedException {
        List<Long> offsets = new ArrayList<>();
        Map<String, Object> consumerProps = Map.of(
                ConsumerConfig.ISOLATION_LEVEL_CONFIG, IsolationLevel.READ_COMMITTED.toString(),
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        try (Consumer<byte[], byte[]> consumer = cluster.consumer(consumerProps)) {
            consumer.assign(List.of(TP));
            consumer.seekToBeginning(List.of(TP));
            TestUtils.waitForCondition(() -> {
                consumer.poll(Duration.ofMillis(100)).forEach(record -> offsets.add(record.offset()));
                return consumer.position(TP) >= untilOffset;
            }, "The consumer did not reach offset " + untilOffset);
        }
        return offsets;
    }
}
