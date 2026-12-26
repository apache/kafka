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

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AlterConfigOp;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.DescribeConfigsOptions;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.ElectionType;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.internals.Topic;
import org.apache.kafka.common.message.FindCoordinatorRequestData;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.requests.FindCoordinatorRequest;
import org.apache.kafka.common.requests.FindCoordinatorRequest.CoordinatorType;
import org.apache.kafka.common.requests.FindCoordinatorResponse;
import org.apache.kafka.common.test.ClusterInstance;
import org.apache.kafka.common.test.api.ClusterConfigProperty;
import org.apache.kafka.common.test.api.ClusterTest;
import org.apache.kafka.common.test.api.ClusterTestDefaults;
import org.apache.kafka.common.test.api.Type;
import org.apache.kafka.test.TestUtils;

import org.junit.jupiter.api.Timeout;

import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

/**
 * The static and cluster-level unclean.leader.election.enable do not apply to the internal topics: an unclean leader
 * election only happens for them when it is enabled on the topic itself, or when it is requested with ElectLeaders.
 */
@ClusterTestDefaults(
    types = {Type.KRAFT},
    brokers = 3,
    serverProperties = {
        @ClusterConfigProperty(key = "unclean.leader.election.enable", value = "true"),
        @ClusterConfigProperty(key = "offsets.topic.num.partitions", value = "1"),
        @ClusterConfigProperty(key = "offsets.topic.replication.factor", value = "2"),
        @ClusterConfigProperty(key = "share.coordinator.state.topic.num.partitions", value = "1"),
        @ClusterConfigProperty(key = "share.coordinator.state.topic.replication.factor", value = "2"),
        @ClusterConfigProperty(key = "share.coordinator.state.topic.min.isr", value = "1"),
        @ClusterConfigProperty(key = "transaction.state.log.num.partitions", value = "1"),
        @ClusterConfigProperty(key = "transaction.state.log.replication.factor", value = "2"),
        @ClusterConfigProperty(key = "transaction.state.log.min.isr", value = "1")
    }
)
public class InternalTopicUncleanElectionIntegrationTest {
    private final ClusterInstance cluster;

    InternalTopicUncleanElectionIntegrationTest(ClusterInstance cluster) {
        this.cluster = cluster;
    }

    @ClusterTest
    @Timeout(120)
    public void testConsumerOffsetsIgnoresTheStaticUncleanConfig() throws Exception {
        try (Admin admin = cluster.admin()) {
            createByCoordinator(admin, CoordinatorType.GROUP, Topic.GROUP_METADATA_TOPIC_NAME);
            verifyUncleanLeaderElectionDisabled(admin, Topic.GROUP_METADATA_TOPIC_NAME);
        }
    }

    @ClusterTest
    @Timeout(120)
    public void testShareGroupStateIgnoresTheStaticUncleanConfig() throws Exception {
        try (Admin admin = cluster.admin()) {
            createByCoordinator(admin, CoordinatorType.SHARE, Topic.SHARE_GROUP_STATE_TOPIC_NAME);
            verifyUncleanLeaderElectionDisabled(admin, Topic.SHARE_GROUP_STATE_TOPIC_NAME);
        }
    }

    @ClusterTest
    @Timeout(120)
    public void testTransactionStateInheritingTheStaticUncleanConfigIgnoresIt() throws Exception {
        try (Admin admin = cluster.admin()) {
            createByCoordinator(admin, CoordinatorType.TRANSACTION, Topic.TRANSACTION_STATE_TOPIC_NAME);
            deleteUncleanConfig(admin, Topic.TRANSACTION_STATE_TOPIC_NAME);
            verifyUncleanLeaderElectionDisabled(admin, Topic.TRANSACTION_STATE_TOPIC_NAME);
        }
    }

    @ClusterTest
    @Timeout(120)
    public void testConsumerOffsetsInheritingTheStaticUncleanConfigIgnoresIt() throws Exception {
        try (Admin admin = cluster.admin()) {
            createByCoordinator(admin, CoordinatorType.GROUP, Topic.GROUP_METADATA_TOPIC_NAME);
            deleteUncleanConfig(admin, Topic.GROUP_METADATA_TOPIC_NAME);
            verifyUncleanLeaderElectionDisabled(admin, Topic.GROUP_METADATA_TOPIC_NAME);
        }
    }

    @ClusterTest
    @Timeout(120)
    public void testShareGroupStateInheritingTheStaticUncleanConfigIgnoresIt() throws Exception {
        try (Admin admin = cluster.admin()) {
            createByCoordinator(admin, CoordinatorType.SHARE, Topic.SHARE_GROUP_STATE_TOPIC_NAME);
            deleteUncleanConfig(admin, Topic.SHARE_GROUP_STATE_TOPIC_NAME);
            verifyUncleanLeaderElectionDisabled(admin, Topic.SHARE_GROUP_STATE_TOPIC_NAME);
        }
    }

    @ClusterTest(serverProperties = {
        @ClusterConfigProperty(key = "unclean.leader.election.enable", value = "false")
    })
    @Timeout(120)
    public void testConsumerOffsetsIgnoresTheDynamicClusterUncleanConfig() throws Exception {
        try (Admin admin = cluster.admin()) {
            createByCoordinator(admin, CoordinatorType.GROUP, Topic.GROUP_METADATA_TOPIC_NAME);
            ConfigResource clusterResource = new ConfigResource(ConfigResource.Type.BROKER, "");
            admin.incrementalAlterConfigs(Map.of(clusterResource, List.of(new AlterConfigOp(
                new ConfigEntry(TopicConfig.UNCLEAN_LEADER_ELECTION_ENABLE_CONFIG, "true"), AlterConfigOp.OpType.SET))))
                .all().get();
            // A topic that is not internal follows the cluster-level value
            admin.createTopics(List.of(new NewTopic("topic", 1, (short) 1))).all().get();
            TestUtils.waitForCondition(() -> "true".equals(uncleanConfig(admin, "topic").value()), 60000,
                "the cluster-level config was not applied");
            deleteUncleanConfig(admin, Topic.GROUP_METADATA_TOPIC_NAME);
            verifyUncleanLeaderElectionDisabled(admin, Topic.GROUP_METADATA_TOPIC_NAME);
        }
    }

    @ClusterTest
    @Timeout(120)
    public void testConsumerOffsetsFollowsTheTopicUncleanConfig() throws Exception {
        try (Admin admin = cluster.admin()) {
            createByCoordinator(admin, CoordinatorType.GROUP, Topic.GROUP_METADATA_TOPIC_NAME);
            alterUncleanConfig(admin, Topic.GROUP_METADATA_TOPIC_NAME, "true");
            verifyUncleanLeaderElectionEnabled(admin, Topic.GROUP_METADATA_TOPIC_NAME);
        }
    }

    @ClusterTest
    @Timeout(120)
    public void testUncleanElectLeadersElectsTheOutOfSyncReplicaOfConsumerOffsets() throws Exception {
        try (Admin admin = cluster.admin()) {
            createByCoordinator(admin, CoordinatorType.GROUP, Topic.GROUP_METADATA_TOPIC_NAME);
            int follower = verifyUncleanLeaderElectionDisabled(admin, Topic.GROUP_METADATA_TOPIC_NAME);

            admin.electLeaders(ElectionType.UNCLEAN, Set.of(new TopicPartition(Topic.GROUP_METADATA_TOPIC_NAME, 0)))
                .all().get();
            TestUtils.waitForCondition(() -> {
                Node newLeader = describe(admin, Topic.GROUP_METADATA_TOPIC_NAME).leader();
                return newLeader != null && newLeader.id() == follower;
            }, 60000, "the out-of-sync replica was not elected");
        }
    }

    /**
     * Take down the only ISR member of the internal topic partition and bring back its out-of-sync replica, which can
     * only become the leader through an unclean election. Returns the id of the out-of-sync replica.
     */
    private int stopLeaderAndStartFollower(Admin admin, String topic) throws Exception {
        TestUtils.waitForCondition(() -> describe(admin, topic).isr().size() == 2, 60000, topic + " ISR did not reach 2");
        TopicPartitionInfo before = describe(admin, topic);
        int leader = before.leader().id();
        int follower = before.replicas().stream().map(Node::id).filter(id -> id != leader).findFirst().orElseThrow();

        cluster.shutdownBroker(follower);
        TestUtils.waitForCondition(() -> describe(admin, topic).isr().stream().map(Node::id).toList().equals(List.of(leader)),
            60000, "the ISR did not shrink to the leader");
        cluster.shutdownBroker(leader);
        TestUtils.waitForCondition(() -> describe(admin, topic).leader() == null, 60000, "the partition still has a leader");

        cluster.startBroker(follower);
        return follower;
    }

    private void verifyUncleanLeaderElectionEnabled(Admin admin, String topic) throws Exception {
        int follower = stopLeaderAndStartFollower(admin, topic);
        TestUtils.waitForCondition(() -> {
            Node newLeader = describe(admin, topic).leader();
            return newLeader != null && newLeader.id() == follower;
        }, 60000, "the out-of-sync replica was not elected");
    }

    /**
     * Returns the id of the out-of-sync replica, which is left without a leader.
     */
    private int verifyUncleanLeaderElectionDisabled(Admin admin, String topic) throws Exception {
        int follower = stopLeaderAndStartFollower(admin, topic);
        // The controller runs the unclean election when it unfences the out-of-sync replica
        TestUtils.waitForCondition(() -> admin.describeCluster().nodes().get().stream().anyMatch(node -> node.id() == follower),
            60000, "the out-of-sync replica was not unfenced");
        assertNull(describe(admin, topic).leader(), "an unclean election happened for " + topic);
        return follower;
    }

    private static void alterUncleanConfig(Admin admin, String topic, String value) throws Exception {
        ConfigResource topicResource = new ConfigResource(ConfigResource.Type.TOPIC, topic);
        admin.incrementalAlterConfigs(Map.of(topicResource, List.of(new AlterConfigOp(
            new ConfigEntry(TopicConfig.UNCLEAN_LEADER_ELECTION_ENABLE_CONFIG, value), AlterConfigOp.OpType.SET))))
            .all().get();
    }

    /**
     * Removes the topic-level config, after which the internal topic still reports the default rather than the static
     * or cluster-level config.
     */
    private static void deleteUncleanConfig(Admin admin, String topic) throws Exception {
        ConfigResource topicResource = new ConfigResource(ConfigResource.Type.TOPIC, topic);
        admin.incrementalAlterConfigs(Map.of(topicResource, List.of(new AlterConfigOp(
            new ConfigEntry(TopicConfig.UNCLEAN_LEADER_ELECTION_ENABLE_CONFIG, ""), AlterConfigOp.OpType.DELETE))))
            .all().get();
        TestUtils.waitForCondition(() -> uncleanConfig(admin, topic).source() == ConfigEntry.ConfigSource.DEFAULT_CONFIG,
            60000, "the topic config was not removed");
        ConfigEntry deleted = uncleanConfig(admin, topic);
        assertEquals("false", deleted.value());
        // Only the default is reported as a synonym, not the static or cluster-level config
        assertEquals(List.of(ConfigEntry.ConfigSource.DEFAULT_CONFIG + "=false"), deleted.synonyms().stream()
            .map(synonym -> synonym.source() + "=" + synonym.value()).toList());
    }

    private static ConfigEntry uncleanConfig(Admin admin, String topic) throws Exception {
        ConfigResource topicResource = new ConfigResource(ConfigResource.Type.TOPIC, topic);
        return admin.describeConfigs(List.of(topicResource), new DescribeConfigsOptions().includeSynonyms(true))
            .all().get().get(topicResource)
            .get(TopicConfig.UNCLEAN_LEADER_ELECTION_ENABLE_CONFIG);
    }

    /**
     * FindCoordinator makes the broker create the internal topic of the coordinator, which sets the topic-level config.
     */
    private void createByCoordinator(Admin admin, CoordinatorType type, String topic) throws Exception {
        String key = type == CoordinatorType.SHARE ? "group:" + Uuid.randomUuid() + ":0" : "key";
        FindCoordinatorRequest request = new FindCoordinatorRequest.Builder(new FindCoordinatorRequestData()
            .setKeyType(type.id())
            .setCoordinatorKeys(List.of(key)))
            .build(ApiKeys.FIND_COORDINATOR.latestVersion());
        int port = cluster.brokerBoundPorts().get(0);
        TestUtils.waitForCondition(() -> {
            FindCoordinatorResponse response = IntegrationTestUtils.connectAndReceive(request, port);
            return response.data().coordinators().get(0).errorCode() == 0;
        }, 60000, topic + " was not created");
        cluster.waitTopicCreation(topic, 1);

        ConfigEntry created = uncleanConfig(admin, topic);
        assertEquals("false", created.value());
        assertEquals(ConfigEntry.ConfigSource.DYNAMIC_TOPIC_CONFIG, created.source());
    }

    private static TopicPartitionInfo describe(Admin admin, String topic) throws Exception {
        return admin.describeTopics(List.of(topic)).allTopicNames().get().get(topic).partitions().get(0);
    }
}
