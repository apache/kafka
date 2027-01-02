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
package org.apache.kafka.server.requests;

import org.apache.kafka.common.message.StreamsGroupDescribeResponseData.DescribedGroup;
import org.apache.kafka.common.message.StreamsGroupHeartbeatRequestData;
import org.apache.kafka.common.message.StreamsGroupHeartbeatResponseData;
import org.apache.kafka.common.message.StreamsGroupTopologyDescriptionUpdateRequestData;
import org.apache.kafka.common.message.StreamsGroupTopologyDescriptionUpdateResponseData;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.requests.StreamsGroupDescribeResponse;
import org.apache.kafka.common.test.ClusterInstance;
import org.apache.kafka.common.test.api.ClusterConfigProperty;
import org.apache.kafka.common.test.api.ClusterTest;
import org.apache.kafka.common.test.api.ClusterTestDefaults;
import org.apache.kafka.common.test.api.Type;
import org.apache.kafka.coordinator.group.GroupCoordinatorConfig;
import org.apache.kafka.test.NoRetryException;
import org.apache.kafka.test.TestUtils;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

/**
 * Broker-level tests of the StreamsGroupTopologyDescriptionUpdate RPC when no topology
 * description plugin is configured ({@code group.streams.topology.description.plugin.class}
 * unset): the RPC is rejected with UNSUPPORTED_VERSION, heartbeats never solicit a push,
 * and describe reports NOT_STORED. See {@code StreamsGroupTopologyDescriptionRequestTest}
 * for the behavior with a plugin configured.
 */
@ClusterTestDefaults(
    types = {Type.KRAFT},
    serverProperties = {
        @ClusterConfigProperty(key = GroupCoordinatorConfig.OFFSETS_TOPIC_PARTITIONS_CONFIG, value = "1"),
        @ClusterConfigProperty(key = GroupCoordinatorConfig.OFFSETS_TOPIC_REPLICATION_FACTOR_CONFIG, value = "1"),
        @ClusterConfigProperty(key = GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_CONFIG, value = "0")
    }
)
public class StreamsGroupTopologyDescriptionNoPluginRequestTest {

    private static final int TOPOLOGY_EPOCH = 1;

    @ClusterTest
    public void testStreamsGroupTopologyDescriptionUpdateReturnsUnsupportedVersionWhenNoPluginConfigured(ClusterInstance cluster) throws Exception {
        var streams = new StreamsGroupRequestHelper(cluster);

        // The plugin gate is checked before any group lookup, so no group setup is needed.
        StreamsGroupTopologyDescriptionUpdateResponseData response = streams.streamsGroupTopologyDescriptionUpdate(
            "test-group",
            "test-member",
            TOPOLOGY_EPOCH,
            createTopologyDescription("test-topic")
        );
        assertEquals(Errors.UNSUPPORTED_VERSION.code(), response.errorCode());
        assertEquals("The broker has no streams group topology description plugin configured.", response.errorMessage());
    }

    @ClusterTest
    public void testHeartbeatDoesNotSolicitPushAndDescribeReturnsNotStoredWhenNoPluginConfigured(ClusterInstance cluster) throws Exception {
        var groups = new GroupCoordinatorRequestHelper(cluster);
        var streams = new StreamsGroupRequestHelper(cluster);
        String groupId = "test-group";
        String memberId = "test-member";
        String topicName = "test-topic";

        groups.createOffsetsTopic();
        groups.createTopic(topicName, 3);

        // Join the group and wait until the topology epoch is resolved (tasks assigned).
        // No heartbeat along the way may solicit a topology description push.
        TestUtils.waitForCondition(() -> {
            StreamsGroupHeartbeatResponseData response = streams.streamsGroupHeartbeat(
                new StreamsGroupHeartbeatRequestData()
                    .setGroupId(groupId)
                    .setMemberId(memberId)
                    .setRebalanceTimeoutMs(1000)
                    .setActiveTasks(List.of())
                    .setStandbyTasks(List.of())
                    .setWarmupTasks(List.of())
                    .setTopology(createMockTopology(topicName))
            );
            // waitForCondition retries on AssertionError, so fail without a retry.
            if (response.topologyDescriptionRequired()) {
                throw new NoRetryException(new AssertionError(
                    "Broker must not solicit a topology description push when no plugin is configured."
                ));
            }
            return response.errorCode() == Errors.NONE.code() && response.activeTasks() != null;
        }, "StreamsGroupHeartbeatRequest did not succeed within the timeout period.");

        // Describe with IncludeTopologyDescription: without a plugin the broker has no
        // description to serve, so the status is NOT_STORED.
        DescribedGroup describedGroup = streams.streamsGroupDescribe(
            List.of(groupId),
            true
        ).get(0);
        assertEquals(Errors.NONE.code(), describedGroup.errorCode());
        assertEquals(StreamsGroupDescribeResponse.TOPOLOGY_DESCRIPTION_STATUS_NOT_STORED, describedGroup.topologyDescriptionStatus());
        assertNull(describedGroup.topologyDescription());
    }

    private static StreamsGroupHeartbeatRequestData.Topology createMockTopology(String topicName) {
        return new StreamsGroupHeartbeatRequestData.Topology()
            .setEpoch(TOPOLOGY_EPOCH)
            .setSubtopologies(List.of(
                new StreamsGroupHeartbeatRequestData.Subtopology()
                    .setSubtopologyId("subtopology-1")
                    .setSourceTopics(List.of(topicName))
                    .setRepartitionSinkTopics(List.of())
                    .setRepartitionSourceTopics(List.of())
            ));
    }

    private static StreamsGroupTopologyDescriptionUpdateRequestData.TopologyDescription createTopologyDescription(String topicName) {
        return new StreamsGroupTopologyDescriptionUpdateRequestData.TopologyDescription()
            .setSubtopologies(List.of(
                new StreamsGroupTopologyDescriptionUpdateRequestData.TopologyDescriptionSubtopology()
                    .setSubtopologyId("subtopology-1")
                    .setNodes(List.of(
                        new StreamsGroupTopologyDescriptionUpdateRequestData.TopologyDescriptionNode()
                            .setName("KSTREAM-SOURCE-0000000000")
                            .setNodeType((byte) 1) // SOURCE
                            .setSourceTopics(List.of(topicName))
                            .setStores(List.of())
                            .setSuccessors(List.of())
                    ))
            ))
            .setGlobalStores(List.of());
    }
}
