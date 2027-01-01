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

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.internals.Topic;
import org.apache.kafka.common.message.ConsumerGroupHeartbeatRequestData;
import org.apache.kafka.common.message.ConsumerGroupHeartbeatResponseData;
import org.apache.kafka.common.message.DeleteGroupsRequestData;
import org.apache.kafka.common.message.DeleteGroupsResponseData.DeletableGroupResult;
import org.apache.kafka.common.message.DescribeGroupsRequestData;
import org.apache.kafka.common.message.DescribeGroupsResponseData.DescribedGroup;
import org.apache.kafka.common.message.JoinGroupRequestData;
import org.apache.kafka.common.message.JoinGroupResponseData;
import org.apache.kafka.common.message.LeaveGroupRequestData.MemberIdentity;
import org.apache.kafka.common.message.LeaveGroupResponseData;
import org.apache.kafka.common.message.LeaveGroupResponseData.MemberResponse;
import org.apache.kafka.common.message.OffsetCommitRequestData;
import org.apache.kafka.common.message.OffsetCommitResponseData;
import org.apache.kafka.common.message.SyncGroupRequestData;
import org.apache.kafka.common.message.SyncGroupRequestData.SyncGroupRequestAssignment;
import org.apache.kafka.common.message.SyncGroupResponseData;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.requests.AbstractRequest;
import org.apache.kafka.common.requests.AbstractResponse;
import org.apache.kafka.common.requests.ConsumerGroupHeartbeatRequest;
import org.apache.kafka.common.requests.ConsumerGroupHeartbeatResponse;
import org.apache.kafka.common.requests.DeleteGroupsRequest;
import org.apache.kafka.common.requests.DeleteGroupsResponse;
import org.apache.kafka.common.requests.DescribeGroupsRequest;
import org.apache.kafka.common.requests.DescribeGroupsResponse;
import org.apache.kafka.common.requests.JoinGroupRequest;
import org.apache.kafka.common.requests.JoinGroupResponse;
import org.apache.kafka.common.requests.LeaveGroupRequest;
import org.apache.kafka.common.requests.LeaveGroupResponse;
import org.apache.kafka.common.requests.OffsetCommitRequest;
import org.apache.kafka.common.requests.OffsetCommitResponse;
import org.apache.kafka.common.requests.SyncGroupRequest;
import org.apache.kafka.common.requests.SyncGroupResponse;
import org.apache.kafka.common.test.ClusterInstance;
import org.apache.kafka.coordinator.group.GroupCoordinatorConfig;
import org.apache.kafka.server.IntegrationTestUtils;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicReference;

import static org.apache.kafka.test.TestUtils.retryOnExceptionWithTimeout;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * Helper for the tests which send group coordinator requests to a broker. A test creates it with
 * the {@link ClusterInstance} it runs against.
 * <p>
 * This is the Java version of the helpers of the Scala {@code kafka.server.GroupCoordinatorBaseRequestTest}
 * in the core module. It only has the helpers used by the tests which have been rewritten in Java so far
 * (KAFKA-21705).
 */
public class GroupCoordinatorRequestHelper {

    /**
     * The id of a member which joined a group, with its member epoch (consumer protocol)
     * or its generation id (classic protocol).
     */
    public record MemberIdAndEpoch(String memberId, int memberEpoch) { }

    private final ClusterInstance cluster;

    public GroupCoordinatorRequestHelper(ClusterInstance cluster) {
        this.cluster = cluster;
    }

    public void createOffsetsTopic() {
        var broker = cluster.brokers().values().iterator().next();
        cluster.createTopic(
            Topic.GROUP_METADATA_TOPIC_NAME,
            broker.config().getInt(GroupCoordinatorConfig.OFFSETS_TOPIC_PARTITIONS_CONFIG),
            broker.config().getShort(GroupCoordinatorConfig.OFFSETS_TOPIC_REPLICATION_FACTOR_CONFIG),
            broker.groupCoordinator().groupMetadataTopicConfigs()
        );
    }

    public Uuid createTopic(String topic, int numPartitions) throws ExecutionException, InterruptedException {
        cluster.createTopic(topic, numPartitions, (short) 1);
        try (Admin admin = cluster.admin()) {
            return admin
                .describeTopics(List.of(topic))
                .allTopicNames()
                .get()
                .get(topic)
                .topicId();
        }
    }

    public boolean isUnstableApiEnabled() {
        return cluster.brokers().values().stream().allMatch(broker -> broker.config().unstableApiVersionsEnabled());
    }

    public void commitOffset(
        String groupId,
        String memberId,
        int memberEpoch,
        String topic,
        Uuid topicId,
        int partition,
        long offset,
        Errors expectedError,
        short version
    ) throws IOException {
        commitOffset(groupId, memberId, memberEpoch, topic, topicId, partition, offset, "", expectedError, version);
    }

    public void commitOffset(
        String groupId,
        String memberId,
        int memberEpoch,
        String topic,
        Uuid topicId,
        int partition,
        long offset,
        String metadata,
        Errors expectedError,
        short version
    ) throws IOException {
        if (version >= 10 && topicId.equals(Uuid.ZERO_UUID)) {
            throw new IllegalArgumentException("Cannot call OffsetCommit API version " + version + " without a topic id");
        }

        OffsetCommitRequest request = OffsetCommitRequest.Builder.forTopicIdsOrNames(
            new OffsetCommitRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId)
                .setGenerationIdOrMemberEpoch(memberEpoch)
                .setTopics(List.of(
                    new OffsetCommitRequestData.OffsetCommitRequestTopic()
                        .setTopicId(topicId)
                        .setName(topic)
                        .setPartitions(List.of(
                            new OffsetCommitRequestData.OffsetCommitRequestPartition()
                                .setPartitionIndex(partition)
                                .setCommittedOffset(offset)
                                .setCommittedMetadata(metadata)
                        ))
                ))
        ).build(version);

        OffsetCommitResponseData expectedResponse = new OffsetCommitResponseData()
            .setTopics(List.of(
                new OffsetCommitResponseData.OffsetCommitResponseTopic()
                    .setTopicId(version >= 10 ? topicId : Uuid.ZERO_UUID)
                    .setName(version < 10 ? topic : "")
                    .setPartitions(List.of(
                        new OffsetCommitResponseData.OffsetCommitResponsePartition()
                            .setPartitionIndex(partition)
                            .setErrorCode(expectedError.code())
                    ))
            ));

        OffsetCommitResponse response = connectAndReceive(request);
        assertEquals(expectedResponse, response.data());
    }

    public SyncGroupResponseData verifySyncGroupWithOldProtocol(
        String groupId,
        String memberId,
        int generationId,
        List<SyncGroupRequestAssignment> assignments,
        byte[] expectedAssignment
    ) throws IOException {
        SyncGroupResponseData syncGroupResponseData = syncGroupWithOldProtocol(groupId, memberId, generationId, assignments);

        assertEquals(
            new SyncGroupResponseData()
                .setErrorCode(Errors.NONE.code())
                .setProtocolType("consumer")
                .setProtocolName("consumer-range")
                .setAssignment(expectedAssignment),
            syncGroupResponseData
        );

        return syncGroupResponseData;
    }

    public SyncGroupResponseData syncGroupWithOldProtocol(
        String groupId,
        String memberId,
        int generationId,
        List<SyncGroupRequestAssignment> assignments
    ) throws IOException {
        SyncGroupRequestData syncGroupRequestData = new SyncGroupRequestData()
            .setGroupId(groupId)
            .setMemberId(memberId)
            .setGenerationId(generationId)
            .setProtocolType("consumer")
            .setProtocolName("consumer-range")
            .setAssignments(assignments);

        SyncGroupRequest syncGroupRequest = new SyncGroupRequest.Builder(syncGroupRequestData)
            .build(ApiKeys.SYNC_GROUP.latestVersion(isUnstableApiEnabled()));
        SyncGroupResponse syncGroupResponse = connectAndReceive(syncGroupRequest);
        return syncGroupResponse.data();
    }

    public JoinGroupResponseData sendJoinRequest(String groupId, String memberId) throws IOException {
        JoinGroupRequestData joinGroupRequestData = new JoinGroupRequestData()
            .setGroupId(groupId)
            .setMemberId(memberId)
            .setRebalanceTimeoutMs(5 * 50 * 1000)
            .setSessionTimeoutMs(600000)
            .setProtocolType("consumer")
            .setProtocols(new JoinGroupRequestData.JoinGroupRequestProtocolCollection(
                List.of(
                    new JoinGroupRequestData.JoinGroupRequestProtocol()
                        .setName("consumer-range")
                ).iterator()
            ));

        JoinGroupRequest joinGroupRequest = new JoinGroupRequest.Builder(joinGroupRequestData)
            .build(ApiKeys.JOIN_GROUP.latestVersion(isUnstableApiEnabled()));
        JoinGroupResponse joinGroupResponse = connectAndReceive(joinGroupRequest);
        return joinGroupResponse.data();
    }

    public MemberIdAndEpoch joinDynamicConsumerGroupWithOldProtocol(String groupId) throws IOException {
        JoinGroupResponseData joinGroupResponseData = sendJoinRequest(groupId, "");
        assertEquals(Errors.MEMBER_ID_REQUIRED.code(), joinGroupResponseData.errorCode());

        // Rejoin the group with the member id.
        JoinGroupResponseData rejoinGroupResponseData = sendJoinRequest(groupId, joinGroupResponseData.memberId());
        assertEquals(Errors.NONE.code(), rejoinGroupResponseData.errorCode());

        // Send the sync group request to complete the rebalance.
        byte[] assignment = new byte[0];
        verifySyncGroupWithOldProtocol(
            groupId,
            rejoinGroupResponseData.memberId(),
            rejoinGroupResponseData.generationId(),
            List.of(new SyncGroupRequestAssignment()
                .setMemberId(rejoinGroupResponseData.memberId())
                .setAssignment(assignment)),
            assignment
        );

        return new MemberIdAndEpoch(rejoinGroupResponseData.memberId(), rejoinGroupResponseData.generationId());
    }

    public MemberIdAndEpoch joinConsumerGroupWithNewProtocol(
        String groupId,
        String memberId
    ) throws InterruptedException {
        ConsumerGroupHeartbeatResponseData consumerGroupHeartbeatResponseData = consumerGroupHeartbeat(
            new ConsumerGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId)
                .setRebalanceTimeoutMs(5 * 60 * 1000)
                .setSubscribedTopicNames(List.of("foo"))
                .setTopicPartitions(List.of())
        );
        return new MemberIdAndEpoch(
            consumerGroupHeartbeatResponseData.memberId(),
            consumerGroupHeartbeatResponseData.memberEpoch()
        );
    }

    public MemberIdAndEpoch joinConsumerGroup(
        String groupId,
        boolean useNewProtocol
    ) throws IOException, InterruptedException {
        if (useNewProtocol) {
            // Note that we heartbeat only once to join the group and assume
            // that the test will complete within the session timeout.
            return joinConsumerGroupWithNewProtocol(groupId, Uuid.randomUuid().toString());
        } else {
            // Note that we don't heartbeat and assume that the test will
            // complete within the session timeout.
            return joinDynamicConsumerGroupWithOldProtocol(groupId);
        }
    }

    public List<DescribedGroup> describeGroups(List<String> groupIds) throws IOException {
        DescribeGroupsRequest describeGroupsRequest = new DescribeGroupsRequest.Builder(
            new DescribeGroupsRequestData().setGroups(groupIds)
        ).build(ApiKeys.DESCRIBE_GROUPS.latestVersion(isUnstableApiEnabled()));

        DescribeGroupsResponse describeGroupsResponse = connectAndReceive(describeGroupsRequest);

        return describeGroupsResponse.data().groups();
    }

    /**
     * Sends the heartbeat until the response has no error.
     * <p>
     * The caller passes the request data, so the fields which it does not set keep their default values.
     */
    public ConsumerGroupHeartbeatResponseData consumerGroupHeartbeat(
        ConsumerGroupHeartbeatRequestData data
    ) throws InterruptedException {
        ConsumerGroupHeartbeatRequest consumerGroupHeartbeatRequest = new ConsumerGroupHeartbeatRequest.Builder(data)
            .build(ApiKeys.CONSUMER_GROUP_HEARTBEAT.latestVersion(isUnstableApiEnabled()));

        // Send the request until receiving a successful response. There is a delay
        // here because the group coordinator is loaded in the background.
        AtomicReference<ConsumerGroupHeartbeatResponse> consumerGroupHeartbeatResponse = new AtomicReference<>();
        retryOnExceptionWithTimeout(() -> {
            consumerGroupHeartbeatResponse.set(connectAndReceive(consumerGroupHeartbeatRequest));
            assertEquals(
                Errors.NONE.code(),
                consumerGroupHeartbeatResponse.get().data().errorCode(),
                "Could not heartbeat successfully. Last response " + consumerGroupHeartbeatResponse.get() + "."
            );
        });

        return consumerGroupHeartbeatResponse.get().data();
    }

    public ConsumerGroupHeartbeatResponseData leaveGroupWithNewProtocol(
        String groupId,
        String memberId
    ) throws InterruptedException {
        return consumerGroupHeartbeat(
            new ConsumerGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId)
                .setMemberEpoch(ConsumerGroupHeartbeatRequest.LEAVE_GROUP_MEMBER_EPOCH)
        );
    }

    public LeaveGroupResponseData classicLeaveGroup(
        String groupId,
        List<String> memberIds,
        List<String> groupInstanceIds,
        short version
    ) throws IOException {
        List<MemberIdentity> members = new ArrayList<>();
        for (int i = 0; i < memberIds.size(); i++) {
            members.add(new MemberIdentity()
                .setMemberId(memberIds.get(i))
                .setGroupInstanceId(groupInstanceIds == null ? null : groupInstanceIds.get(i)));
        }

        LeaveGroupRequest leaveGroupRequest = new LeaveGroupRequest.Builder(groupId, members).build(version);
        LeaveGroupResponse leaveGroupResponse = connectAndReceive(leaveGroupRequest);
        return leaveGroupResponse.data();
    }

    public void leaveGroupWithOldProtocol(
        String groupId,
        List<String> memberIds,
        List<String> groupInstanceIds,
        Errors expectedLeaveGroupError,
        List<Errors> expectedMemberErrors,
        short version
    ) throws IOException {
        LeaveGroupResponseData leaveGroupResponse = classicLeaveGroup(groupId, memberIds, groupInstanceIds, version);

        LeaveGroupResponseData expectedResponseData = new LeaveGroupResponseData();
        if (expectedLeaveGroupError != Errors.NONE) {
            expectedResponseData.setErrorCode(expectedLeaveGroupError.code());
        } else {
            List<MemberResponse> members = new ArrayList<>();
            for (int i = 0; i < expectedMemberErrors.size(); i++) {
                members.add(new MemberResponse()
                    .setMemberId(memberIds.get(i))
                    .setGroupInstanceId(groupInstanceIds == null ? null : groupInstanceIds.get(i))
                    .setErrorCode(expectedMemberErrors.get(i).code()));
            }
            expectedResponseData.setMembers(members);
        }

        assertEquals(expectedResponseData, leaveGroupResponse);
    }

    public void leaveGroup(
        String groupId,
        String memberId,
        boolean useNewProtocol,
        short version
    ) throws IOException, InterruptedException {
        if (useNewProtocol) {
            leaveGroupWithNewProtocol(groupId, memberId);
        } else {
            leaveGroupWithOldProtocol(groupId, List.of(memberId), null, Errors.NONE, List.of(Errors.NONE), version);
        }
    }

    public void deleteGroups(
        List<String> groupIds,
        List<Errors> expectedErrors,
        short version
    ) throws IOException {
        if (groupIds.size() != expectedErrors.size()) {
            fail("deleteGroups: groupIds and expectedErrors have unmatched sizes.");
        }

        DeleteGroupsRequest deleteGroupsRequest = new DeleteGroupsRequest.Builder(
            new DeleteGroupsRequestData()
                .setGroupsNames(groupIds)
        ).build(version);

        Set<DeletableGroupResult> expectedResults = new HashSet<>();
        for (int i = 0; i < groupIds.size(); i++) {
            expectedResults.add(new DeletableGroupResult()
                .setGroupId(groupIds.get(i))
                .setErrorCode(expectedErrors.get(i).code()));
        }

        DeleteGroupsResponse deleteGroupsResponse = connectAndReceive(deleteGroupsRequest);
        assertEquals(expectedResults, new HashSet<>(deleteGroupsResponse.data().results()));
    }

    public <T extends AbstractResponse> T connectAndReceive(AbstractRequest request) throws IOException {
        return IntegrationTestUtils.connectAndReceive(request, cluster.brokerBoundPorts().get(0));
    }
}
