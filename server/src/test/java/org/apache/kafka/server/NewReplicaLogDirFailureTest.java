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
import org.apache.kafka.clients.admin.AlterConfigOp;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.LogDirDescription;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.DirectoryId;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.errors.KafkaStorageException;
import org.apache.kafka.common.test.ClusterInstance;
import org.apache.kafka.common.test.api.ClusterTest;
import org.apache.kafka.common.test.api.ClusterTestDefaults;
import org.apache.kafka.common.test.api.Type;
import org.apache.kafka.image.MetadataImage;
import org.apache.kafka.image.TopicImage;
import org.apache.kafka.metadata.PartitionRegistration;
import org.apache.kafka.metadata.Replicas;
import org.apache.kafka.server.config.ServerLogConfigs;
import org.apache.kafka.test.TestUtils;

import java.io.File;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

@ClusterTestDefaults(brokers = 3, disksPerBroker = 2)
public class NewReplicaLogDirFailureTest {
    private static final String TOPIC = "foo";
    private static final TopicPartition TP = new TopicPartition(TOPIC, 0);
    private static final ConfigResource BROKER_0 = new ConfigResource(ConfigResource.Type.BROKER, "0");

    private final ClusterInstance cluster;

    NewReplicaLogDirFailureTest(ClusterInstance cluster) {
        this.cluster = cluster;
    }

    /**
     * With several log directories, the controller does not know the directory of a new replica until the broker
     * has created the log. If the log directory fails at that point, the broker has to tell the controller that
     * the replica is not available, otherwise the broker stays the leader of a partition it has no log for.
     */
    @ClusterTest(types = Type.KRAFT)
    public void testLeadershipMovesWhenLogOfNewReplicaCannotBeCreated() throws Exception {
        KafkaBroker broker0 = cluster.brokers().get(0);
        String metadataDir = broker0.config().metadataLogDir();
        String failingDir = broker0.config().logDirs().stream()
            .filter(dir -> !dir.equals(metadataDir)).findFirst().orElseThrow();
        Uuid failingDirId = broker0.logManager().directoryId(failingDir).orElseThrow();
        try (Admin admin = cluster.admin()) {
            // A broker shuts down when its metadata log directory fails. Cordon that directory,
            // so that broker 0 places the new replica in the other one.
            admin.incrementalAlterConfigs(Map.of(BROKER_0, List.of(
                new AlterConfigOp(new ConfigEntry(ServerLogConfigs.CORDONED_LOG_DIRS_CONFIG, metadataDir),
                    AlterConfigOp.OpType.SET)))).all().get();
            TestUtils.waitForCondition(() -> logDir(admin, metadataDir).isCordoned(),
                "The metadata log directory of broker 0 was not cordoned");

            // A regular file with the name of the partition directory makes the creation of the log fail.
            assertTrue(new File(failingDir, TP.toString()).createNewFile());
            admin.createTopics(Set.of(new NewTopic(TOPIC, Map.of(0, List.of(0, 1, 2))))).all().get();
            TestUtils.waitForCondition(() -> logDir(admin, failingDir).error() instanceof KafkaStorageException &&
                    !image().cluster().broker(0).hasOnlineDir(failingDirId),
                "The log directory of the new replica did not go offline");

            TestUtils.waitForCondition(() -> {
                PartitionRegistration partition = partition();
                return (partition.leader == 1 || partition.leader == 2) && !Replicas.contains(partition.isr, 0);
            }, () -> "Broker 0 could not create its replica, but it is still the leader or in the ISR: " + partition());
            assertEquals(DirectoryId.LOST, partition().directory(0));
            assertFalse(broker0.logManager().getLog(TP).isPresent());
        }

        try (Producer<byte[], byte[]> producer = cluster.producer(Map.of(ProducerConfig.ACKS_CONFIG, "all"))) {
            producer.send(new ProducerRecord<>(TOPIC, 0, null, new byte[10])).get();
        }
    }

    private LogDirDescription logDir(Admin admin, String dir) throws Exception {
        return admin.describeLogDirs(Set.of(0)).allDescriptions().get().get(0).get(dir);
    }

    private MetadataImage image() {
        return cluster.controllers().values().iterator().next().metadataCache().currentImage();
    }

    private PartitionRegistration partition() {
        TopicImage topic = image().topics().getTopic(TOPIC);
        return topic.partitions().get(0);
    }
}
