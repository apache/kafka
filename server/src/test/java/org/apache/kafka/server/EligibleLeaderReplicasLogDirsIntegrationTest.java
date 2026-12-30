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
package org.apache.kafka.server;

import kafka.server.KafkaBroker;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionReplica;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.test.ClusterInstance;
import org.apache.kafka.common.test.api.ClusterFeature;
import org.apache.kafka.common.test.api.ClusterTest;
import org.apache.kafka.common.test.api.ClusterTestDefaults;
import org.apache.kafka.common.test.api.Type;
import org.apache.kafka.image.MetadataImage;
import org.apache.kafka.image.TopicImage;
import org.apache.kafka.metadata.BrokerRegistration;
import org.apache.kafka.metadata.PartitionRegistration;
import org.apache.kafka.metadata.Replicas;
import org.apache.kafka.server.common.Feature;

import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.apache.kafka.metadata.LeaderConstants.NO_LEADER;
import static org.apache.kafka.server.config.ServerLogConfigs.LOG_DIRS_CONFIG;
import static org.apache.kafka.test.TestUtils.waitForCondition;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * A broker that loses a log directory creates the replicas that were in it again, empty.
 * Such a broker must not be elected from the ELR.
 */
@ClusterTestDefaults(types = {Type.KRAFT}, brokers = 3, disksPerBroker = 2)
public class EligibleLeaderReplicasLogDirsIntegrationTest {
    private static final String TOPIC = "foo";
    private static final TopicPartition TOPIC_PARTITION = new TopicPartition(TOPIC, 0);
    private static final int NUM_RECORDS = 100;

    private final ClusterInstance cluster;

    EligibleLeaderReplicasLogDirsIntegrationTest(ClusterInstance cluster) {
        this.cluster = cluster;
    }

    @ClusterTest(features = {@ClusterFeature(feature = Feature.ELIGIBLE_LEADER_REPLICAS_VERSION, version = 1)})
    public void testBrokerRestartedWithoutLogDirIsNotElected() throws Exception {
        testBrokerWithoutLogDirIsNotElected(false);
    }

    @ClusterTest(features = {@ClusterFeature(feature = Feature.ELIGIBLE_LEADER_REPLICAS_VERSION, version = 1)})
    public void testBrokerWithFailedLogDirIsNotElected() throws Exception {
        testBrokerWithoutLogDirIsNotElected(true);
    }

    private void testBrokerWithoutLogDirIsNotElected(boolean failLogDirWhileRunning) throws Exception {
        try (Admin admin = cluster.admin()) {
            admin.createTopics(List.of(new NewTopic(TOPIC, Map.of(0, List.of(0, 1, 2)))
                .configs(Map.of(TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG, "2")))).all().get();
            cluster.waitTopicCreation(TOPIC, 1);

            // The first log directory of a broker also holds its metadata log, so broker 1 loses the
            // other one. Move its replica there first.
            KafkaBroker broker1 = cluster.brokers().get(1);
            String keptLogDir = broker1.config().metadataLogDir();
            String lostLogDir = broker1.config().logDirs().stream()
                .filter(logDir -> !logDir.equals(keptLogDir)).findFirst().orElseThrow();
            admin.alterReplicaLogDirs(Map.of(new TopicPartitionReplica(TOPIC, 0, 1), lostLogDir)).all().get();
            waitForCondition(() -> broker1.logManager().getLog(TOPIC_PARTITION)
                .map(log -> log.parentDir().equals(lostLogDir)).orElse(false),
                "The replica on broker 1 is not in " + lostLogDir);
            Uuid lostLogDirId = broker1.logManager().directoryId(lostLogDir).orElseThrow();
            waitForCondition(() -> lostLogDirId.equals(partition().directory(1)),
                "The controller does not know the log directory of the replica on broker 1");

            try (Producer<byte[], byte[]> producer = cluster.producer(Map.of(ProducerConfig.ACKS_CONFIG, "all"))) {
                for (int i = 0; i < NUM_RECORDS; i++) {
                    producer.send(new ProducerRecord<>(TOPIC, 0, null, new byte[10])).get();
                }
            }

            // Brokers 2, 1 and 0 leave the ISR in this order. The ISR is below min.insync.replicas when
            // broker 1 leaves it, by a clean shutdown or because the log directory of its replica fails.
            cluster.shutdownBroker(2);
            waitForIsr(Set.of(0, 1));
            if (failLogDirWhileRunning) {
                broker1.replicaManager().handleLogDirFailure(lostLogDir, true);
            } else {
                cluster.shutdownBroker(1);
            }
            waitForIsr(Set.of(0));
            cluster.shutdownBroker(0);
            waitForCondition(() -> partition().leader == NO_LEADER, "The partition still has a leader");

            // Broker 1 comes back first, without the log directory of its replica, and creates the replica again.
            cluster.restartBroker(1, Map.of(LOG_DIRS_CONFIG, keptLogDir)).get();
            waitForCondition(() -> {
                BrokerRegistration registration = image().cluster().broker(1);
                return registration != null && !registration.fenced() && !lostLogDirId.equals(partition().directory(1));
            }, "Broker 1 is not unfenced or did not create its replica again");
            PartitionRegistration partition = partition();
            assertEquals(NO_LEADER, partition.leader, partition.toString());
            assertArrayEquals(new int[]{}, partition.isr, partition.toString());
            assertArrayEquals(new int[]{0}, partition.elr, partition.toString());

            // Brokers 0 and 2 still have the records, and no record is lost once they are back.
            cluster.startBroker(0);
            cluster.startBroker(2);
            waitForIsr(Set.of(0, 1, 2));
            try (Consumer<byte[], byte[]> consumer = cluster.consumer()) {
                consumer.assign(List.of(TOPIC_PARTITION));
                consumer.seekToBeginning(List.of(TOPIC_PARTITION));
                TestUtils.consumeRecords(consumer, NUM_RECORDS);
            }
        }
    }

    private void waitForIsr(Set<Integer> isr) throws InterruptedException {
        waitForCondition(() -> isr.equals(Replicas.toSet(partition().isr)), () -> "Expected the ISR " + isr + ": " + partition());
    }

    private MetadataImage image() {
        return cluster.controllers().values().iterator().next().metadataCache().currentImage();
    }

    private PartitionRegistration partition() {
        TopicImage topic = image().topics().getTopic(TOPIC);
        return topic == null ? null : topic.partitions().get(0);
    }
}
