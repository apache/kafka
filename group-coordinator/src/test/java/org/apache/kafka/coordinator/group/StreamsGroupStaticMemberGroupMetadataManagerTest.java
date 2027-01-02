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
package org.apache.kafka.coordinator.group;

import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.errors.FencedInstanceIdException;
import org.apache.kafka.common.errors.FencedMemberEpochException;
import org.apache.kafka.common.errors.GroupIdNotFoundException;
import org.apache.kafka.common.errors.GroupMaxSizeReachedException;
import org.apache.kafka.common.errors.InvalidRequestException;
import org.apache.kafka.common.errors.StreamsInvalidTopologyEpochException;
import org.apache.kafka.common.errors.UnknownMemberIdException;
import org.apache.kafka.common.errors.UnreleasedInstanceIdException;
import org.apache.kafka.common.message.StreamsGroupHeartbeatRequestData;
import org.apache.kafka.common.message.StreamsGroupHeartbeatRequestData.Subtopology;
import org.apache.kafka.common.message.StreamsGroupHeartbeatRequestData.TopicInfo;
import org.apache.kafka.common.message.StreamsGroupHeartbeatRequestData.Topology;
import org.apache.kafka.common.message.StreamsGroupHeartbeatResponseData;
import org.apache.kafka.common.requests.StreamsGroupHeartbeatRequest;
import org.apache.kafka.coordinator.common.runtime.CoordinatorMetadataImage;
import org.apache.kafka.coordinator.common.runtime.CoordinatorRecord;
import org.apache.kafka.coordinator.common.runtime.CoordinatorResult;
import org.apache.kafka.coordinator.common.runtime.MetadataImageBuilder;
import org.apache.kafka.coordinator.common.runtime.MockCoordinatorTimer;
import org.apache.kafka.coordinator.group.StreamsGroupTestUtil.StreamsTopicFixture;
import org.apache.kafka.coordinator.group.generated.StreamsGroupMemberMetadataKey;
import org.apache.kafka.coordinator.group.generated.StreamsGroupMemberMetadataValue;
import org.apache.kafka.coordinator.group.generated.StreamsGroupMetadataKey;
import org.apache.kafka.coordinator.group.generated.StreamsGroupMetadataValue;
import org.apache.kafka.coordinator.group.streams.AssignmentRefinerImpl;
import org.apache.kafka.coordinator.group.streams.MemberState;
import org.apache.kafka.coordinator.group.streams.MockTaskAssignor;
import org.apache.kafka.coordinator.group.streams.StreamsCoordinatorRecordHelpers;
import org.apache.kafka.coordinator.group.streams.StreamsGroup;
import org.apache.kafka.coordinator.group.streams.StreamsGroupBuilder;
import org.apache.kafka.coordinator.group.streams.StreamsGroupHeartbeatResult;
import org.apache.kafka.coordinator.group.streams.StreamsGroupMember;
import org.apache.kafka.coordinator.group.streams.StreamsTopology;
import org.apache.kafka.coordinator.group.streams.TaskAssignmentTestUtil;
import org.apache.kafka.coordinator.group.streams.TaskRole;
import org.apache.kafka.coordinator.group.streams.TasksTuple;
import org.apache.kafka.coordinator.group.streams.TasksTupleWithEpochs;
import org.apache.kafka.coordinator.group.streams.assignor.AssignmentConfigsImpl;
import org.apache.kafka.coordinator.group.streams.assignor.StickyTaskAssignor;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Stream;

import static org.apache.kafka.common.requests.StreamsGroupHeartbeatRequest.JOIN_GROUP_MEMBER_EPOCH;
import static org.apache.kafka.common.requests.StreamsGroupHeartbeatRequest.LEAVE_GROUP_MEMBER_EPOCH;
import static org.apache.kafka.common.requests.StreamsGroupHeartbeatRequest.LEAVE_GROUP_STATIC_MEMBER_EPOCH;
import static org.apache.kafka.coordinator.group.Assertions.assertRecordsEquals;
import static org.apache.kafka.coordinator.group.Assertions.assertResponseEquals;
import static org.apache.kafka.coordinator.group.GroupMetadataManager.groupSessionTimeoutKey;
import static org.apache.kafka.coordinator.group.GroupMetadataManagerTestContext.DEFAULT_CLIENT_ADDRESS;
import static org.apache.kafka.coordinator.group.GroupMetadataManagerTestContext.DEFAULT_CLIENT_ID;
import static org.apache.kafka.coordinator.group.GroupMetadataManagerTestContext.DEFAULT_PROCESS_ID;
import static org.apache.kafka.coordinator.group.StreamsGroupTestUtil.DEFAULT_REBALANCE_TIMEOUT_MS;
import static org.apache.kafka.coordinator.group.StreamsGroupTestUtil.mkResponseTasks;
import static org.apache.kafka.coordinator.group.StreamsGroupTestUtil.resetAssignedTasksEpochsToZero;
import static org.apache.kafka.coordinator.group.StreamsGroupTestUtil.staticHeartbeat;
import static org.apache.kafka.coordinator.group.StreamsGroupTestUtil.staticJoinHeartbeat;
import static org.apache.kafka.coordinator.group.StreamsGroupTestUtil.streamsGroupMemberBuilderWithDefaults;
import static org.apache.kafka.coordinator.group.StreamsGroupTestUtil.streamsTopicFixture;
import static org.apache.kafka.coordinator.group.Utils.computeGroupHash;
import static org.apache.kafka.coordinator.group.Utils.computeTopicHash;
import static org.apache.kafka.coordinator.group.streams.TaskAssignmentTestUtil.mkTasks;
import static org.apache.kafka.coordinator.group.streams.TaskAssignmentTestUtil.mkTasksTuple;
import static org.apache.kafka.coordinator.group.streams.TaskAssignmentTestUtil.mkTasksTupleWithCommonEpoch;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class StreamsGroupStaticMemberGroupMetadataManagerTest {

    private static final int DEFAULT_MEMBER_EPOCH = 10;
    private static final int DEFAULT_GROUP_EPOCH = 10;
    private static final String SUBTOPOLOGY_1 = "subtopology1";
    private static final String INSTANCE_B = "instance-b";
    private static final String INSTANCE_S = "instance-s";


    @Test
    public void testUnknownStaticMemberLeaveStreamsGroup() {
        String groupId = "streams-group";

        String activeMemberId = "active-member";
        String activeInstanceId = "active-instance";

        String unknownMemberId = "unknown-member-id";
        String unknownInstanceId = "unknown-instance-id";

        StreamsTopicFixture topic = streamsTopicFixture("subtopology1", "foo", 1);
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroupTaskAssignors(List.of(new MockTaskAssignor("sticky")))
            .withMetadataImage(topic.metadataImage())
            .withStreamsGroup(new StreamsGroupBuilder(groupId, DEFAULT_GROUP_EPOCH)
                .withMember(streamsGroupMemberBuilderWithDefaults(activeMemberId, activeInstanceId)
                    .setMemberEpoch(DEFAULT_MEMBER_EPOCH)
                    .setPreviousMemberEpoch(DEFAULT_MEMBER_EPOCH - 1)
                    .build())
                .withTargetAssignmentEpoch(DEFAULT_GROUP_EPOCH)
                .withTopology(StreamsTopology.fromHeartbeatRequest(topic.topology()))
                .withValidatedTopologyEpoch(0)
                .withMetadataHash(topic.metadataHash())
                .withLastAssignmentConfigs(AssignmentConfigsImpl.DEFAULT))
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_CONFIG, GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_DEFAULT)
            .build();

        assertThrows(
            UnknownMemberIdException.class,
            () -> context.streamsGroupHeartbeat(staticHeartbeat(
                groupId,
                unknownMemberId,
                unknownInstanceId,
                LEAVE_GROUP_STATIC_MEMBER_EPOCH
            ))
        );
    }

    @Test
    public void testStreamsStaticJoinWithNewInstanceAtMaxSizeThrowsGroupMaxSizeReached() {
        // With max.size=2 already reached,
        // joining with a new static instanceId must throw GroupMaxSizeReachedException.
        int streamsGroupMaxSize = 2;
        String groupId = "streams-group";

        String activeMemberId = "active-member";
        String activeInstanceId = "active-instance";

        String leftMemberId = "left-member";
        String leftInstanceId = "left-instance";

        String newMemberId = "new-member";
        String newInstanceId = "new-instance";

        StreamsTopicFixture topic = streamsTopicFixture("subtopology1", "foo", 1);

        MockTaskAssignor assignor = new MockTaskAssignor("sticky");
        assignor.prepareGroupAssignment(Map.of(activeMemberId, TasksTuple.EMPTY));

        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroupTaskAssignors(List.of(assignor))
            .withMetadataImage(topic.metadataImage())
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_MAX_SIZE_CONFIG, streamsGroupMaxSize)
            .withStreamsGroup(new StreamsGroupBuilder(groupId, DEFAULT_GROUP_EPOCH)
                .withMember(streamsGroupMemberBuilderWithDefaults(activeMemberId, activeInstanceId)
                    .setMemberEpoch(DEFAULT_MEMBER_EPOCH)
                    .setPreviousMemberEpoch(DEFAULT_MEMBER_EPOCH - 1)
                    .build())
                .withMember(streamsGroupMemberBuilderWithDefaults(leftMemberId, leftInstanceId)
                    .setMemberEpoch(LEAVE_GROUP_STATIC_MEMBER_EPOCH)
                    .setPreviousMemberEpoch(DEFAULT_MEMBER_EPOCH - 1)
                    .build())
                .withTargetAssignmentEpoch(DEFAULT_GROUP_EPOCH)
                .withTopology(StreamsTopology.fromHeartbeatRequest(topic.topology()))
                .withMetadataHash(topic.metadataHash())
                .withValidatedTopologyEpoch(0)
            )
            .build();

        assertThrows(
            GroupMaxSizeReachedException.class,
            () -> context.streamsGroupHeartbeat(staticJoinHeartbeat(
                groupId,
                newMemberId,
                newInstanceId,
                topic
            ))
        );
        
    }

    @Test
    public void testStreamsStaticRejoinWithLeaveGroupStaticEpochAtMaxSizeSucceeds() {
        // If a static member is in leave epoch (-2),
        // rejoining with the same memberId/instanceId is allowed even at max size.
        int streamsGroupMaxSize = 2;
        String groupId = "streams-group";

        String activeMemberId = "active-member";
        String activeInstanceId = "active-instance";

        String leftMemberId = "left-member";
        String leftInstanceId = "left-instance";
        String newJoinMemberId = "new-join-member";

        StreamsTopicFixture topic = streamsTopicFixture("subtopology1", "foo", 1);

        MockTaskAssignor assignor = new MockTaskAssignor("sticky");
        assignor.prepareGroupAssignment(Map.of(
            activeMemberId, TasksTuple.EMPTY,
            leftMemberId, TasksTuple.EMPTY
        ));

        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroupTaskAssignors(List.of(assignor))
            .withMetadataImage(topic.metadataImage())
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_MAX_SIZE_CONFIG, streamsGroupMaxSize)
            .withStreamsGroup(new StreamsGroupBuilder(groupId, DEFAULT_GROUP_EPOCH)
                .withMember(streamsGroupMemberBuilderWithDefaults(activeMemberId, activeInstanceId)
                    .setMemberEpoch(DEFAULT_MEMBER_EPOCH)
                    .setPreviousMemberEpoch(DEFAULT_MEMBER_EPOCH - 1)
                    .build())
                .withMember(streamsGroupMemberBuilderWithDefaults(leftMemberId, leftInstanceId)
                    .setMemberEpoch(LEAVE_GROUP_STATIC_MEMBER_EPOCH)
                    .setPreviousMemberEpoch(DEFAULT_MEMBER_EPOCH - 1)
                    .build())
                .withTargetAssignmentEpoch(DEFAULT_GROUP_EPOCH)
                .withTopology(StreamsTopology.fromHeartbeatRequest(topic.topology()))
                .withMetadataHash(topic.metadataHash())
                .withValidatedTopologyEpoch(0)
                .withLastAssignmentConfigs(AssignmentConfigsImpl.DEFAULT)
            )
            .build();

        assertDoesNotThrow(() -> context.streamsGroupHeartbeat(staticJoinHeartbeat(
            groupId,
            newJoinMemberId,
            leftInstanceId,
            topic
        )));

    }

    @Test
    public void testStreamsStaticJoinWithUnreleasedInstanceThrowsUnreleasedInstanceIdAtMaxSize() {
        // If an active static member (epoch=10) still owns the instanceId,
        // a different memberId joining with that instanceId must fail even at max size.
        int streamsGroupMaxSize = 1;
        String groupId = "streams-group";

        String activeMemberId = "active-member";
        String activeInstanceId = "active-instance";

        String newMemberId = "new-member";

        StreamsTopicFixture topic = streamsTopicFixture("subtopology1", "foo", 1);

        MockTaskAssignor assignor = new MockTaskAssignor("sticky");
        assignor.prepareGroupAssignment(Map.of(activeMemberId, TasksTuple.EMPTY));

        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroupTaskAssignors(List.of(assignor))
            .withMetadataImage(topic.metadataImage())
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_MAX_SIZE_CONFIG, streamsGroupMaxSize)
            .withStreamsGroup(new StreamsGroupBuilder(groupId, DEFAULT_GROUP_EPOCH)
                .withMember(streamsGroupMemberBuilderWithDefaults(activeMemberId, activeInstanceId)
                    .setMemberEpoch(DEFAULT_MEMBER_EPOCH)
                    .setPreviousMemberEpoch(DEFAULT_MEMBER_EPOCH - 1)
                    .build())
                .withTargetAssignmentEpoch(DEFAULT_GROUP_EPOCH)
                .withTopology(StreamsTopology.fromHeartbeatRequest(topic.topology()))
                .withMetadataHash(topic.metadataHash())
                .withValidatedTopologyEpoch(0)
                .withLastAssignmentConfigs(AssignmentConfigsImpl.DEFAULT)
            )
            .build();

        assertThrows(
            UnreleasedInstanceIdException.class,
            () -> context.streamsGroupHeartbeat(staticJoinHeartbeat(
                groupId,
                newMemberId,
                activeInstanceId,
                topic
            ))
        );
    }
    
    @ParameterizedTest
    @MethodSource("staticMemberReusedInstanceErrorCases")
    public void testStaticMemberSendHeartbeatWithVariousEpochThenThrowError(
        int heartbeatMemberEpoch,
        Class<? extends Exception> expectedException
    ) {
        // same instance id is reused with mismatched member identity/epoch. 
        String groupId = "streams-group";

        String activeMemberId = "active-member";
        String activeInstanceId = "active-instance";
        String newMemberId = "new-member";

        StreamsTopicFixture topic = streamsTopicFixture("subtopology1", "foo", 1);

        MockTaskAssignor assignor = new MockTaskAssignor("sticky");
        assignor.prepareGroupAssignment(Map.of(activeMemberId, TasksTuple.EMPTY));

        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroupTaskAssignors(List.of(assignor))
            .withMetadataImage(topic.metadataImage())
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_MAX_SIZE_CONFIG, 2)
            .withStreamsGroup(new StreamsGroupBuilder(groupId, DEFAULT_GROUP_EPOCH)
                .withMember(streamsGroupMemberBuilderWithDefaults(activeMemberId, activeInstanceId)
                    .setMemberEpoch(DEFAULT_MEMBER_EPOCH)
                    .setPreviousMemberEpoch(DEFAULT_MEMBER_EPOCH - 1)
                    .build())
                .withTargetAssignmentEpoch(DEFAULT_GROUP_EPOCH)
                .withTopology(StreamsTopology.fromHeartbeatRequest(topic.topology()))
                .withMetadataHash(topic.metadataHash())
                .withValidatedTopologyEpoch(0)
                .withLastAssignmentConfigs(AssignmentConfigsImpl.DEFAULT)
            )
            .build();

        assertThrows(
            expectedException,
            () -> context.streamsGroupHeartbeat(staticHeartbeat(
                groupId,
                newMemberId,
                activeInstanceId,
                heartbeatMemberEpoch
            ))
        );
    }
    
    private static Stream<Arguments> staticMemberReusedInstanceErrorCases() {
        return Stream.of(
            Arguments.of(0, UnreleasedInstanceIdException.class), // static member try to join when static member already existed, then throw UnreleasedInstanceIdException.
            Arguments.of(1000, FencedInstanceIdException.class)   // static member try to send bigger epoch when static member already existed, then throw FencedInstanceIdException.
        );
    }

    @Test
    public void testStaticMemberJoinThenRevokeAndReceiveTasks() {
        int enoughMaxSize = 100;
        testStaticMemberJoinThenRevokeAndReceiveTasksWith2Members(enoughMaxSize);
    }

    @Test
    public void testStaticMemberJoinThenRevokeAndReceiveTasksInMaxSizeBoundary() {
        int boundarySize = 2;
        testStaticMemberJoinThenRevokeAndReceiveTasksWith2Members(boundarySize);
    }

    private void testStaticMemberJoinThenRevokeAndReceiveTasksWith2Members(int maxSize) {
        String groupId = "fooup";

        String memberId1 = Uuid.randomUuid().toString();
        String memberId2 = Uuid.randomUuid().toString();
        String otherMemberId2 = Uuid.randomUuid().toString();

        String instanceId1 = Uuid.randomUuid().toString();
        String instanceId2 = Uuid.randomUuid().toString();

        StreamsTopicFixture topic = streamsTopicFixture("subtopology1", "foo", 4);

        MockTaskAssignor assignor = new MockTaskAssignor("sticky");
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, false)
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_MAX_SIZE_CONFIG, maxSize)
            .withStreamsGroupTaskAssignors(List.of(assignor))
            .withMetadataImage(topic.metadataImage())
            .withStreamsGroup(new StreamsGroupBuilder(groupId, 10)
                .withMember(StreamsGroupTestUtil.streamsGroupMemberBuilderWithDefaults(memberId1)
                    .setInstanceId(instanceId1)
                    .setMemberEpoch(10)
                    .setPreviousMemberEpoch(9)
                    .setAssignedTasks(topic.assignedTasks(10, 0, 1, 2, 3))
                    .build())
                .withTargetAssignment(memberId1, topic.targetAssignment(0, 1, 2, 3))
                .withTargetAssignmentEpoch(10)
                .withTopology(StreamsTopology.fromHeartbeatRequest(topic.topology()))
                .withMetadataHash(topic.metadataHash())
                .withValidatedTopologyEpoch(0)
            )
            .build();

        // Next target assignment after member2 joins.
        assignor.prepareGroupAssignment(Map.of(
            memberId1, topic.targetAssignment(0, 1),
            memberId2, topic.targetAssignment(2, 3)
        ));

        // 1) Static member2 joins. It gets no active tasks yet because member1 still owns them.
        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> joinResult = context.streamsGroupHeartbeat(
            staticJoinHeartbeat(groupId, memberId2, instanceId2, topic)
        );

        assertResponseEquals(
            new StreamsGroupHeartbeatResponseData()
                .setMemberId(memberId2)
                .setMemberEpoch(11)
                .setHeartbeatIntervalMs(5000)
                .setTaskOffsetIntervalMs(60000)
                .setAcceptableRecoveryLag(10000)
                .setActiveTasks(List.of())
                .setWarmupTasks(List.of())
                .setStandbyTasks(List.of()),
            joinResult.response().data()
        );

        // 2) member1 receives revocation instruction: keep only [0,1].
        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> revokeInstructionResult = context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setInstanceId(instanceId1)
                .setMemberId(memberId1)
                .setMemberEpoch(10)
        );

        assertResponseEquals(
            new StreamsGroupHeartbeatResponseData()
                .setMemberId(memberId1)
                .setMemberEpoch(10)
                .setHeartbeatIntervalMs(5000)
                .setTaskOffsetIntervalMs(60000)
                .setAcceptableRecoveryLag(10000)
                .setActiveTasks(topic.responseTasks(0, 1))
                .setWarmupTasks(List.of())
                .setStandbyTasks(List.of()),
            revokeInstructionResult.response().data()
        );

        // 3) member1 acknowledges revocation by reporting owned active tasks [0,1].
        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> revokeAckResult = context.streamsGroupHeartbeat(
            staticHeartbeat(groupId, memberId1, instanceId1, 10)
                .setActiveTasks(List.of(
                    new StreamsGroupHeartbeatRequestData.TaskIds()
                        .setSubtopologyId("subtopology1")
                        .setPartitions(List.of(0, 1))
                ))
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of())
        );

        assertResponseEquals(
            new StreamsGroupHeartbeatResponseData()
                .setMemberId(memberId1)
                .setMemberEpoch(11)
                .setHeartbeatIntervalMs(5000)
                .setTaskOffsetIntervalMs(60000)
                .setAcceptableRecoveryLag(10000)
                .setActiveTasks(topic.responseTasks(0, 1))
                .setWarmupTasks(List.of())
                .setStandbyTasks(List.of())
                .setStatus(List.of()),
            revokeAckResult.response().data()
        );

        // 4) member2 heartbeats again and now receives [2,3].
        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> member2ReceiveResult = context.streamsGroupHeartbeat(
            staticHeartbeat(groupId, memberId2, instanceId2, 11)
        );

        assertResponseEquals(
            new StreamsGroupHeartbeatResponseData()
                .setMemberId(memberId2)
                .setMemberEpoch(11)
                .setHeartbeatIntervalMs(5000)
                .setTaskOffsetIntervalMs(60000)
                .setAcceptableRecoveryLag(10000)
                .setActiveTasks(topic.responseTasks(2, 3))
                .setWarmupTasks(List.of())
                .setStandbyTasks(List.of()), 
            member2ReceiveResult.response().data()
        );

        // 5) member2 leave.
        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> member2LeaveResult = context.streamsGroupHeartbeat(
            staticHeartbeat(groupId, memberId2, instanceId2, LEAVE_GROUP_STATIC_MEMBER_EPOCH)
        );

        assertResponseEquals(
            new StreamsGroupHeartbeatResponseData()
                .setMemberId(memberId2)
                .setMemberEpoch(LEAVE_GROUP_STATIC_MEMBER_EPOCH)
                .setStatus(List.of())
                .setActiveTasks(null)
                .setWarmupTasks(null)
                .setStandbyTasks(null)
                .setHeartbeatIntervalMs(0),
            member2LeaveResult.response().data()
        );

        // 6) member2 re-join with other memberId.
        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> member2rejoinResult = context.streamsGroupHeartbeat(
            staticHeartbeat(groupId, otherMemberId2, instanceId2, JOIN_GROUP_MEMBER_EPOCH)
        );

        assertResponseEquals(
            new StreamsGroupHeartbeatResponseData()
                .setMemberId(otherMemberId2)
                .setMemberEpoch(11)
                .setHeartbeatIntervalMs(5000)
                .setTaskOffsetIntervalMs(60000)
                .setAcceptableRecoveryLag(10000)
                .setActiveTasks(topic.responseTasks(2, 3))
                .setWarmupTasks(List.of())
                .setStandbyTasks(List.of()),
            member2rejoinResult.response().data()
        );
    }

    @Test
    public void testStaticMemberRejoinWithUpdatedProcessIdBumpsStreamsGroupEpoch() {
        String groupId = "fooup";
        int groupEpoch = DEFAULT_GROUP_EPOCH;
        int bumpedGroupEpoch = groupEpoch + 1;

        String oldMemberId = Uuid.randomUuid().toString();
        String rejoinMemberId = Uuid.randomUuid().toString();
        String instanceId = Uuid.randomUuid().toString();

        String oldProcessId = "old-process-id";
        String newProcessId = "new-process-id";

        StreamsTopicFixture topic = streamsTopicFixture("subtopology1", "foo", 4);
        TasksTupleWithEpochs assignedTasks = topic.assignedTasks(groupEpoch, 0, 1, 2, 3);
        TasksTuple targetAssignment = topic.targetAssignment(0, 1, 2, 3);

        MockTaskAssignor assignor = new MockTaskAssignor("sticky");
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, false)
            .withStreamsGroupTaskAssignors(List.of(assignor))
            .withMetadataImage(topic.metadataImage())
            .withStreamsGroup(new StreamsGroupBuilder(groupId, groupEpoch)
                .withMember(streamsGroupMemberBuilderWithDefaults(oldMemberId, instanceId)
                    .setMemberEpoch(LEAVE_GROUP_STATIC_MEMBER_EPOCH)
                    .setPreviousMemberEpoch(groupEpoch)
                    .setProcessId(oldProcessId)
                    .setAssignedTasks(assignedTasks)
                    .build())
                .withTargetAssignment(oldMemberId, targetAssignment)
                .withTargetAssignmentEpoch(groupEpoch)
                .withTopology(StreamsTopology.fromHeartbeatRequest(topic.topology()))
                .withValidatedTopologyEpoch(0)
                .withMetadataHash(topic.metadataHash())
                .withLastAssignmentConfigs(AssignmentConfigsImpl.DEFAULT))
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_CONFIG, GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_DEFAULT)
            .build();

        assignor.prepareGroupAssignment(Map.of(rejoinMemberId, targetAssignment));

        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result = context.streamsGroupHeartbeat(
            staticJoinHeartbeat(groupId, rejoinMemberId, instanceId, newProcessId)
        );

        assertEquals(rejoinMemberId, result.response().data().memberId());
        assertEquals(bumpedGroupEpoch, result.response().data().memberEpoch());

        CoordinatorRecord metadataRecord = result.records().stream()
            .filter(record -> record.key() instanceof StreamsGroupMetadataKey)
            .findFirst()
            .orElse(null);

        assertNotNull(metadataRecord, "Expected a StreamsGroupMetadata record when static member config changes.");
        StreamsGroupMetadataValue metadataValue = (StreamsGroupMetadataValue) metadataRecord.value().message();
        assertEquals(bumpedGroupEpoch, metadataValue.epoch());

        assertTrue(result.records().contains(
            StreamsCoordinatorRecordHelpers.newStreamsGroupMetadataRecord(
                groupId,
                bumpedGroupEpoch,
                topic.metadataHash(),
                0,
                AssignmentConfigsImpl.DEFAULT,
                -1,
                -1
            )
        ));
    }

    @ParameterizedTest
    @MethodSource("rackIdCases")
    public void testStaticMemberRejoinWithSameProcessIdDoesNotBumpStreamsGroupEpoch(String rackId) throws UnknownHostException {
        String groupId = "fooup";
        int groupEpoch = DEFAULT_GROUP_EPOCH;

        String oldMemberId = Uuid.randomUuid().toString();
        String rejoinMemberId = Uuid.randomUuid().toString();
        String instanceId = Uuid.randomUuid().toString();

        String processId = "process-id";
        String newClientId = "new-client-id";
        InetAddress newClientAddress = InetAddress.getByName("127.0.0.2");

        StreamsTopicFixture topic = streamsTopicFixture("subtopology1", "foo", 4);
        TasksTupleWithEpochs assignedTasks = topic.assignedTasks(groupEpoch, 0, 1, 2, 3);
        TasksTuple targetAssignment = topic.targetAssignment(0, 1, 2, 3);

        MockTaskAssignor assignor = new MockTaskAssignor("sticky");
        assignor.prepareGroupAssignment(Map.of(rejoinMemberId, targetAssignment));
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroupTaskAssignors(List.of(assignor))
            .withMetadataImage(topic.metadataImage())
            .withStreamsGroup(new StreamsGroupBuilder(groupId, groupEpoch)
                .withMember(streamsGroupMemberBuilderWithDefaults(oldMemberId, instanceId)
                    .setClientId(DEFAULT_CLIENT_ID)
                    .setClientHost(DEFAULT_CLIENT_ADDRESS.toString())
                    .setMemberEpoch(LEAVE_GROUP_STATIC_MEMBER_EPOCH)
                    .setPreviousMemberEpoch(groupEpoch)
                    .setProcessId(processId)
                    .setRackId(rackId)
                    .setAssignedTasks(assignedTasks)
                    .build())
                .withTargetAssignment(oldMemberId, targetAssignment)
                .withTargetAssignmentEpoch(groupEpoch)
                .withTopology(StreamsTopology.fromHeartbeatRequest(topic.topology()))
                .withValidatedTopologyEpoch(0)
                .withMetadataHash(topic.metadataHash())
                .withLastAssignmentConfigs(AssignmentConfigsImpl.DEFAULT))
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_CONFIG, GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_DEFAULT)
            .build();

        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result = context.streamsGroupHeartbeat(
            staticJoinHeartbeat(groupId, rejoinMemberId, instanceId, processId)
                .setRackId(rackId),
            newClientId,
            newClientAddress
        );
        
        assertEquals(groupEpoch, context.groupMetadataManager.streamsGroup(groupId).groupEpoch());
        assertEquals(Optional.ofNullable(rackId), context.groupMetadataManager.streamsGroup(groupId).getMemberOrThrow(rejoinMemberId).rackId());
        assertEquals(rejoinMemberId, result.response().data().memberId());
        assertEquals(groupEpoch, result.response().data().memberEpoch());

        // The static member rejoined with a new member id while the assignment is up to date, so the
        // target assignment is reused from the persisted state. Its relabelling to the new member id
        // is queued but not yet replayed, so the rejoining member must still get its assignment back
        // (not an empty one).
        assertEquals(topic.responseTasks(0, 1, 2, 3), result.response().data().activeTasks());

        Optional<StreamsGroupMemberMetadataValue> updatedMemberMetadataValue = result.records().stream()
            .filter(record -> record.key() instanceof StreamsGroupMemberMetadataKey)
            .filter(record -> ((StreamsGroupMemberMetadataKey) record.key()).memberId().equals(rejoinMemberId))
            .filter(record -> record.value() != null)
            .map(record -> (StreamsGroupMemberMetadataValue) record.value().message())
            .filter(value -> newClientId.equals(value.clientId()))
            .filter(value -> newClientAddress.toString().equals(value.clientHost()))
            .findFirst();

        assertTrue(
            updatedMemberMetadataValue.isPresent(),
            "Expected a StreamsGroupMemberMetadata record with the updated client id/host."
        );

        assertTrue(
            result.records().stream().noneMatch(record -> record.key() instanceof StreamsGroupMetadataKey),
            "Expected no StreamsGroupMetadata record when only client id/host changes."
        );

        assertEquals(groupEpoch, result.response().data().memberEpoch());
    }

    @Test
    public void testStaticMemberRejoinFromNewProcessDropsTaskHeldThereAsStandby() {
        String groupId = "fooup";
        int groupEpoch = DEFAULT_GROUP_EPOCH;

        String instanceId1 = Uuid.randomUuid().toString();
        String instanceId2 = Uuid.randomUuid().toString();
        String oldMemberId1 = Uuid.randomUuid().toString();
        String oldMemberId2 = Uuid.randomUuid().toString();
        String rejoinMemberId1 = Uuid.randomUuid().toString();
        String rejoinMemberId2 = Uuid.randomUuid().toString();

        String oldProcessId = "old-process-id";
        String newProcessId = "new-process-id";

        String subtopologyId = "subtopology1";
        String sourceTopicName = "foo";
        String changelogTopicName = "foo-changelog";
        StreamsGroupHeartbeatRequestData.Topology topology = new StreamsGroupHeartbeatRequestData.Topology()
            .setSubtopologies(List.of(new StreamsGroupHeartbeatRequestData.Subtopology()
                .setSubtopologyId(subtopologyId)
                .setSourceTopics(List.of(sourceTopicName))
                .setStateChangelogTopics(List.of(new StreamsGroupHeartbeatRequestData.TopicInfo().setName(changelogTopicName)))));
        CoordinatorMetadataImage metadataImage = new MetadataImageBuilder()
            .addTopic(Uuid.randomUuid(), sourceTopicName, 1)
            .addTopic(Uuid.randomUuid(), changelogTopicName, 1)
            .buildCoordinatorMetadataImage();

        // Two members of one process left with epoch -2. There is a single stateful task, which the first member
        // owned as active. Both members rejoin from a new process.
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, false)
            .withStreamsGroupTaskAssignors(List.of(new StickyTaskAssignor()))
            .withMetadataImage(metadataImage)
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_NUM_STANDBY_REPLICAS_CONFIG, 1)
            .withStreamsGroup(new StreamsGroupBuilder(groupId, groupEpoch)
                .withMember(streamsGroupMemberBuilderWithDefaults(oldMemberId1, instanceId1)
                    .setMemberEpoch(LEAVE_GROUP_STATIC_MEMBER_EPOCH)
                    .setPreviousMemberEpoch(groupEpoch)
                    .setProcessId(oldProcessId)
                    .setAssignedTasks(mkTasksTupleWithCommonEpoch(TaskRole.ACTIVE, groupEpoch, mkTasks(subtopologyId, 0)))
                    .build())
                .withMember(streamsGroupMemberBuilderWithDefaults(oldMemberId2, instanceId2)
                    .setMemberEpoch(LEAVE_GROUP_STATIC_MEMBER_EPOCH)
                    .setPreviousMemberEpoch(groupEpoch)
                    .setProcessId(oldProcessId)
                    .build())
                .withTargetAssignment(oldMemberId1, mkTasksTuple(TaskRole.ACTIVE, mkTasks(subtopologyId, 0)))
                .withTargetAssignment(oldMemberId2, TasksTuple.EMPTY)
                .withTargetAssignmentEpoch(groupEpoch)
                .withTopology(StreamsTopology.fromHeartbeatRequest(topology))
                .withValidatedTopologyEpoch(0)
                .withMetadataHash(computeGroupHash(Map.of(
                    sourceTopicName, computeTopicHash(sourceTopicName, metadataImage),
                    changelogTopicName, computeTopicHash(changelogTopicName, metadataImage))))
                .withLastAssignmentConfigs(new AssignmentConfigsImpl(1, List.of())))
            .build();
        StreamsGroup group = context.groupMetadataManager.streamsGroup(groupId);

        // The second member rejoins first and gets the standby task, since the active task is still on the old process.
        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result = context.streamsGroupHeartbeat(
            staticJoinHeartbeat(groupId, rejoinMemberId2, instanceId2, newProcessId)
        );
        assertEquals(mkResponseTasks(subtopologyId, 0), result.response().data().standbyTasks());

        // The first member copies its old member's active task, which the second member already holds on the new
        // process as a standby task, so the copy drops it.
        result = context.streamsGroupHeartbeat(
            staticJoinHeartbeat(groupId, rejoinMemberId1, instanceId1, newProcessId)
        );
        assertEquals(List.of(), result.response().data().activeTasks());
        assertEquals(TasksTupleWithEpochs.EMPTY, group.getMemberOrThrow(rejoinMemberId1).assignedTasks());
        assertNull(group.currentActiveTaskProcessId(subtopologyId, 0));
        assertEquals(Set.of(newProcessId), group.currentStandbyTaskProcessIds(subtopologyId, 0));
    }

    @Test
    public void testStaticMemberRejoinFromNewProcessDropsStandbyTaskHeldThereAsActive() {
        String groupId = "fooup";
        int groupEpoch = DEFAULT_GROUP_EPOCH;

        String instanceId1 = Uuid.randomUuid().toString();
        String instanceId2 = Uuid.randomUuid().toString();
        String oldMemberId1 = Uuid.randomUuid().toString();
        String oldMemberId2 = Uuid.randomUuid().toString();
        String rejoinMemberId1 = Uuid.randomUuid().toString();
        String rejoinMemberId2 = Uuid.randomUuid().toString();

        String oldProcessId1 = "old-process-id-1";
        String oldProcessId2 = "old-process-id-2";
        String newProcessId = "new-process-id";

        String subtopologyId = "subtopology1";
        StreamsTopicFixture topic = streamsTopicFixture(subtopologyId, "foo", 1);
        TasksTuple standbyTarget = mkTasksTuple(TaskRole.STANDBY, mkTasks(subtopologyId, 0));
        TasksTuple activeTarget = mkTasksTuple(TaskRole.ACTIVE, mkTasks(subtopologyId, 0));

        // Two static members of different processes left with epoch -2. There is a single task, which the first
        // member held as standby and the second member owned as active. Both members rejoin from the same new process.
        MockTaskAssignor assignor = new MockTaskAssignor("sticky");
        assignor.prepareGroupAssignment(Map.of(oldMemberId1, standbyTarget, rejoinMemberId2, activeTarget));
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, false)
            .withStreamsGroupTaskAssignors(List.of(assignor))
            .withMetadataImage(topic.metadataImage())
            .withStreamsGroup(new StreamsGroupBuilder(groupId, groupEpoch)
                .withMember(streamsGroupMemberBuilderWithDefaults(oldMemberId1, instanceId1)
                    .setMemberEpoch(LEAVE_GROUP_STATIC_MEMBER_EPOCH)
                    .setPreviousMemberEpoch(groupEpoch)
                    .setProcessId(oldProcessId1)
                    .setAssignedTasks(mkTasksTupleWithCommonEpoch(TaskRole.STANDBY, groupEpoch, mkTasks(subtopologyId, 0)))
                    .build())
                .withMember(streamsGroupMemberBuilderWithDefaults(oldMemberId2, instanceId2)
                    .setMemberEpoch(LEAVE_GROUP_STATIC_MEMBER_EPOCH)
                    .setPreviousMemberEpoch(groupEpoch)
                    .setProcessId(oldProcessId2)
                    .setAssignedTasks(mkTasksTupleWithCommonEpoch(TaskRole.ACTIVE, groupEpoch, mkTasks(subtopologyId, 0)))
                    .build())
                .withTargetAssignment(oldMemberId1, standbyTarget)
                .withTargetAssignment(oldMemberId2, activeTarget)
                .withTargetAssignmentEpoch(groupEpoch)
                .withTopology(StreamsTopology.fromHeartbeatRequest(topic.topology()))
                .withValidatedTopologyEpoch(0)
                .withMetadataHash(topic.metadataHash())
                .withLastAssignmentConfigs(AssignmentConfigsImpl.DEFAULT))
            .build();
        StreamsGroup group = context.groupMetadataManager.streamsGroup(groupId);

        // The second member rejoins first and keeps its active task, which no member holds on the new process.
        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result = context.streamsGroupHeartbeat(
            staticJoinHeartbeat(groupId, rejoinMemberId2, instanceId2, newProcessId)
        );
        assertEquals(mkResponseTasks(subtopologyId, 0), result.response().data().activeTasks());

        // The first member copies its old member's standby task, which the second member already runs on the new
        // process as an active task, so the copy drops it.
        result = context.streamsGroupHeartbeat(
            staticJoinHeartbeat(groupId, rejoinMemberId1, instanceId1, newProcessId)
        );
        assertEquals(List.of(), result.response().data().standbyTasks());
        assertEquals(TasksTupleWithEpochs.EMPTY, group.getMemberOrThrow(rejoinMemberId1).assignedTasks());
        assertEquals(newProcessId, group.currentActiveTaskProcessId(subtopologyId, 0));
        assertEquals(Set.of(), group.currentStandbyTaskProcessIds(subtopologyId, 0));
    }

    @Test
    public void testStaticMemberLeaveWithMinusOneFencesMemberAndBumpsStreamsGroupEpoch() {
        String groupId = "fooup";
        int groupEpoch = DEFAULT_GROUP_EPOCH;
        int bumpedGroupEpoch = groupEpoch + 1;

        String memberId = Uuid.randomUuid().toString();
        String instanceId = Uuid.randomUuid().toString();

        StreamsTopicFixture topic = streamsTopicFixture("subtopology1", "foo", 4);
        TasksTupleWithEpochs assignedTasks = topic.assignedTasks(groupEpoch, 0, 1, 2, 3);
        TasksTuple targetAssignment = topic.targetAssignment(0, 1, 2, 3);

        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroupTaskAssignors(List.of(new MockTaskAssignor("sticky")))
            .withMetadataImage(topic.metadataImage())
            .withStreamsGroup(new StreamsGroupBuilder(groupId, groupEpoch)
                .withMember(streamsGroupMemberBuilderWithDefaults(memberId, instanceId)
                    .setMemberEpoch(groupEpoch)
                    .setPreviousMemberEpoch(groupEpoch - 1)
                    .setAssignedTasks(assignedTasks)
                    .build())
                .withTargetAssignment(memberId, targetAssignment)
                .withTargetAssignmentEpoch(groupEpoch)
                .withTopology(StreamsTopology.fromHeartbeatRequest(topic.topology()))
                .withValidatedTopologyEpoch(0)
                .withMetadataHash(topic.metadataHash())
                .withLastAssignmentConfigs(AssignmentConfigsImpl.DEFAULT))
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_CONFIG, GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_DEFAULT)
            .build();

        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result = context.streamsGroupHeartbeat(
            staticHeartbeat(groupId, memberId, instanceId, LEAVE_GROUP_MEMBER_EPOCH)
        );

        assertResponseEquals(
            new StreamsGroupHeartbeatResponseData()
                .setMemberId(memberId)
                .setMemberEpoch(LEAVE_GROUP_MEMBER_EPOCH)
                .setStatus(List.of()),
            result.response().data()
        );

        assertRecordsEquals(
            List.of(
                StreamsCoordinatorRecordHelpers.newStreamsGroupCurrentAssignmentTombstoneRecord(groupId, memberId),
                StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentTombstoneRecord(groupId, memberId),
                StreamsCoordinatorRecordHelpers.newStreamsGroupMemberTombstoneRecord(groupId, memberId),
                StreamsCoordinatorRecordHelpers.newStreamsGroupMetadataRecord(groupId, bumpedGroupEpoch, topic.metadataHash(), 0, AssignmentConfigsImpl.DEFAULT, -1, -1),
                StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentMetadataRecord(groupId, bumpedGroupEpoch, 0L)
            ),
            result.records()
        );
    }

    @Test
    public void testStaticMemberLeaveWithLeaveGroupStaticMemberEpoch() {
        int leaveEpoch = LEAVE_GROUP_STATIC_MEMBER_EPOCH;
        int memberEpoch = DEFAULT_MEMBER_EPOCH;
        int groupEpoch = DEFAULT_GROUP_EPOCH;

        String groupId = "fooup";
        String memberId = Uuid.randomUuid().toString();
        String instanceId = Uuid.randomUuid().toString();

        StreamsTopicFixture topic = streamsTopicFixture("subtopology1", "foo", 4);
        TasksTupleWithEpochs assignedTasks = topic.assignedTasks(groupEpoch, 0, 1, 2, 3);
        TasksTupleWithEpochs pendingRevocationTasks = topic.assignedTasks(groupEpoch, 2, 3);

        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroupTaskAssignors(List.of(new MockTaskAssignor("sticky")))
            .withMetadataImage(topic.metadataImage())
            .withStreamsGroup(new StreamsGroupBuilder(groupId, groupEpoch)
                .withMember(streamsGroupMemberBuilderWithDefaults(memberId, instanceId)
                    .setMemberEpoch(memberEpoch)
                    .setPreviousMemberEpoch(memberEpoch - 1)
                    .setAssignedTasks(assignedTasks)
                    .setTasksPendingRevocation(pendingRevocationTasks)
                    .build())
                .withTargetAssignment(memberId, topic.targetAssignment(0, 1, 2, 3))
                .withTargetAssignmentEpoch(groupEpoch)
                .withTopology(StreamsTopology.fromHeartbeatRequest(topic.topology()))
                .withValidatedTopologyEpoch(0)
                .withMetadataHash(topic.metadataHash())
                .withLastAssignmentConfigs(AssignmentConfigsImpl.DEFAULT))
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_CONFIG, GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_DEFAULT)
            .build();

        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result = context.streamsGroupHeartbeat(
            staticHeartbeat(groupId, memberId, instanceId, leaveEpoch)
        );

        assertResponseEquals(
            new StreamsGroupHeartbeatResponseData()
                .setMemberId(memberId)
                .setMemberEpoch(leaveEpoch)
                .setStatus(List.of()), 
            result.response().data()
        );

        // No group epoch bump.
        // Member epoch should be -2.
        // task still remain. 
        // pendingRevocationTasks should be EMPTY.
        StreamsGroupMember expectedMemberInResponse = streamsGroupMemberBuilderWithDefaults(memberId, instanceId)
            .setMemberEpoch(leaveEpoch)
            .setPreviousMemberEpoch(memberEpoch - 1)
            .setTasksPendingRevocation(TasksTupleWithEpochs.EMPTY)
            .setAssignedTasks(resetAssignedTasksEpochsToZero(assignedTasks))
            .build();
        assertRecordsEquals(
            List.of(StreamsCoordinatorRecordHelpers.newStreamsGroupCurrentAssignmentRecord(groupId, expectedMemberInResponse)),
            result.records()
        );
        assertEquals(groupEpoch, context.groupMetadataManager.streamsGroup(groupId).groupEpoch());
    }

    @Test
    public void testStaticMemberLeaveWithLeaveGroupStaticMemberEpochThenShouldBeIdempotence() {
        int leaveEpoch = LEAVE_GROUP_STATIC_MEMBER_EPOCH;
        int memberEpoch = DEFAULT_MEMBER_EPOCH;
        int groupEpoch = DEFAULT_GROUP_EPOCH;

        String groupId = "fooup";
        String memberId = Uuid.randomUuid().toString();
        String instanceId = Uuid.randomUuid().toString();

        StreamsTopicFixture topic = streamsTopicFixture("subtopology1", "foo", 4);
        TasksTupleWithEpochs assignedTasks = topic.assignedTasks(groupEpoch, 0, 1, 2, 3);
        TasksTuple targetAssignment = topic.targetAssignment(0, 1, 2, 3);

        StreamsGroupMember alreadyLeftStaticMember = streamsGroupMemberBuilderWithDefaults(memberId, instanceId)
            .setMemberEpoch(leaveEpoch)
            .setPreviousMemberEpoch(memberEpoch - 1)
            .setAssignedTasks(resetAssignedTasksEpochsToZero(assignedTasks))
            .setTasksPendingRevocation(TasksTupleWithEpochs.EMPTY)
            .build();

        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroupTaskAssignors(List.of(new MockTaskAssignor("sticky")))
            .withMetadataImage(topic.metadataImage())
            .withStreamsGroup(new StreamsGroupBuilder(groupId, groupEpoch)
                .withMember(alreadyLeftStaticMember)
                .withTargetAssignment(memberId, targetAssignment)
                .withTargetAssignmentEpoch(groupEpoch)
                .withTopology(StreamsTopology.fromHeartbeatRequest(topic.topology()))
                .withValidatedTopologyEpoch(0)
                .withMetadataHash(topic.metadataHash())
                .withLastAssignmentConfigs(AssignmentConfigsImpl.DEFAULT))
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_CONFIG, GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_DEFAULT)
            .build();
        
        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result = context.streamsGroupHeartbeat(staticHeartbeat(groupId, memberId, instanceId, leaveEpoch));

        assertResponseEquals(
            new StreamsGroupHeartbeatResponseData()
                .setMemberId(memberId)
                .setMemberEpoch(leaveEpoch)
                .setStatus(List.of()), 
            result.response().data()
        );

        assertRecordsEquals(
            List.of(StreamsCoordinatorRecordHelpers.newStreamsGroupCurrentAssignmentRecord(groupId, alreadyLeftStaticMember)),
            result.records()
        );
        assertEquals(groupEpoch, context.groupMetadataManager.streamsGroup(groupId).groupEpoch());
    }

    @Test
    public void testStaticMemberLeaveWithLeaveGroupStaticMemberEpochAndRejoinWithNewMemberId() {
        String instanceId = Uuid.randomUuid().toString();
        String oldMemberId = Uuid.randomUuid().toString();
        String newMemberId = Uuid.randomUuid().toString();

        verifyStaticMemberLeaveAndRejoinNoGroupBump(instanceId, oldMemberId, newMemberId);
    }

    @Test
    public void testStaticMemberLeaveWithLeaveGroupStaticMemberEpochAndRejoinWithSameMemberId() {
        String instanceId = Uuid.randomUuid().toString();
        String memberId = Uuid.randomUuid().toString();

        verifyStaticMemberLeaveAndRejoinNoGroupBump(instanceId, memberId, memberId);
    }

    private void verifyStaticMemberLeaveAndRejoinNoGroupBump(String instanceId, String oldMemberId, String newMemberId) {
        /*
         * Verifies:
         * 1. leave(-2) does not bump group epoch.
         * 2. rejoin restores member epoch and assignment.
         * 3. replacement/tombstone records are written when the member id changes, and only the
         *    reconciled member is written when the member rejoins with its own member id.
         */

        int leaveEpoch = LEAVE_GROUP_STATIC_MEMBER_EPOCH;
        int memberEpoch = DEFAULT_MEMBER_EPOCH;
        int groupEpoch = DEFAULT_GROUP_EPOCH;

        String groupId = "fooup";

        String subtopology1 = "subtopology1";
        StreamsTopicFixture topic = streamsTopicFixture(subtopology1, "foo", 4);

        TasksTupleWithEpochs givenAssignedTasks = topic.assignedTasks(memberEpoch, 0, 1, 2, 3);
        TasksTuple givenTargetAssignment = topic.targetAssignment(0, 1, 2, 3);

        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroupTaskAssignors(List.of(new MockTaskAssignor("sticky")))
            .withMetadataImage(topic.metadataImage())
            .withStreamsGroup(new StreamsGroupBuilder(groupId, groupEpoch)
                .withMember(streamsGroupMemberBuilderWithDefaults(oldMemberId, instanceId)
                    .setMemberEpoch(memberEpoch)
                    .setPreviousMemberEpoch(memberEpoch - 1)
                    .setAssignedTasks(givenAssignedTasks)
                    .build())
                .withTargetAssignment(oldMemberId, givenTargetAssignment)
                .withTargetAssignmentEpoch(groupEpoch)
                .withTopology(StreamsTopology.fromHeartbeatRequest(topic.topology()))
                .withValidatedTopologyEpoch(0)
                .withMetadataHash(topic.metadataHash())
                .withLastAssignmentConfigs(AssignmentConfigsImpl.DEFAULT))
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_CONFIG, GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_DEFAULT)
            .build();
        
        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> normalHeartbeatResult = context.streamsGroupHeartbeat(
            staticHeartbeat(groupId, oldMemberId, instanceId, memberEpoch)
        );

         
        // all tasks should be null because assigned tasks unchanged.
        // Keep the group epoch.
        assertResponseEquals(
            new StreamsGroupHeartbeatResponseData()
                .setMemberId(oldMemberId)
                .setMemberEpoch(memberEpoch)
                .setHeartbeatIntervalMs(5000)
                .setTaskOffsetIntervalMs(60000)
                .setAcceptableRecoveryLag(10000)
                .setActiveTasks(null)
                .setWarmupTasks(null)
                .setStandbyTasks(null),
            normalHeartbeatResult.response().data());
        assertEquals(groupEpoch, context.groupMetadataManager.streamsGroup(groupId).groupEpoch());


        // Stream member leaves with epoch -2.
        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> leaveResult = context.streamsGroupHeartbeat(
            staticHeartbeat(groupId, oldMemberId, instanceId, leaveEpoch)
        );

        // Keep the group epoch.
        assertResponseEquals(
            new StreamsGroupHeartbeatResponseData()
                .setMemberId(oldMemberId)
                .setMemberEpoch(leaveEpoch)
                .setStatus(List.of())
                .setActiveTasks(null)
                .setWarmupTasks(null)
                .setStandbyTasks(null), 
            leaveResult.response().data()
        );
        assertEquals(groupEpoch, context.groupMetadataManager.streamsGroup(groupId).groupEpoch());

        // Streams Member rejoin with other memberId
        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> rejoinResult = context.streamsGroupHeartbeat(
            staticHeartbeat(groupId, newMemberId, instanceId, JOIN_GROUP_MEMBER_EPOCH)
        );

        // Inherit previous member's member epoch, and assigned tasks.
        // Keep the member epoch bump.
        // Keep the group epoch bump.
        assertResponseEquals(
            new StreamsGroupHeartbeatResponseData()
                .setMemberId(newMemberId)
                .setMemberEpoch(memberEpoch)
                .setHeartbeatIntervalMs(5000)
                .setTaskOffsetIntervalMs(60000)
                .setAcceptableRecoveryLag(10000)
                .setActiveTasks(topic.responseTasks(0, 1, 2, 3))
                .setWarmupTasks(List.of())
                .setStandbyTasks(List.of()), 
            rejoinResult.response().data()
        );
        assertEquals(groupEpoch, context.groupMetadataManager.streamsGroup(groupId).groupEpoch());

        StreamsGroupMember newJoinStaticMember = streamsGroupMemberBuilderWithDefaults(newMemberId, instanceId)
            .setMemberEpoch(JOIN_GROUP_MEMBER_EPOCH)
            .setPreviousMemberEpoch(JOIN_GROUP_MEMBER_EPOCH)
            .setAssignedTasks(resetAssignedTasksEpochsToZero(givenAssignedTasks))
            .build();

        StreamsGroupMember withPrevMemberId = streamsGroupMemberBuilderWithDefaults(newMemberId, instanceId)
            .setMemberEpoch(memberEpoch) // 0 -> 10
            .setPreviousMemberEpoch(0) //  0 -> 0
            .setAssignedTasks(resetAssignedTasksEpochsToZero(givenAssignedTasks))
            .build();

        if (oldMemberId.equals(newMemberId)) {
            // The member rejoins with its own member id. It is not replaced, its epoch is reset
            // and it is reconciled to the target assignment epoch.
            assertRecordsEquals(
                List.of(
                    StreamsCoordinatorRecordHelpers.newStreamsGroupCurrentAssignmentRecord(groupId, withPrevMemberId)
                ),
                rejoinResult.records()
            );
        } else {
            assertRecordsEquals(
                List.of(
                    StreamsCoordinatorRecordHelpers.newStreamsGroupCurrentAssignmentTombstoneRecord(groupId, oldMemberId),
                    StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentTombstoneRecord(groupId, oldMemberId),
                    StreamsCoordinatorRecordHelpers.newStreamsGroupMemberTombstoneRecord(groupId, oldMemberId),
                    StreamsCoordinatorRecordHelpers.newStreamsGroupMemberRecord(groupId, newJoinStaticMember),
                    StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentRecord(groupId, newJoinStaticMember.memberId(), givenTargetAssignment),
                    StreamsCoordinatorRecordHelpers.newStreamsGroupCurrentAssignmentRecord(groupId, newJoinStaticMember),
                    StreamsCoordinatorRecordHelpers.newStreamsGroupCurrentAssignmentRecord(groupId, withPrevMemberId)
                ),
                rejoinResult.records()
            );
        }
        assertEquals(
            Map.of(instanceId, newMemberId),
            context.groupMetadataManager.streamsGroup(groupId).staticMembers()
        );
    }

    @Test
    public void testStaticMemberLeaveWithLeaveGroupStaticMemberEpochFromUnrevokedState() {
        int leaveEpoch = LEAVE_GROUP_STATIC_MEMBER_EPOCH;
        int memberEpoch = DEFAULT_MEMBER_EPOCH;
        int groupEpoch = DEFAULT_GROUP_EPOCH;

        String groupId = "fooup";
        String instanceId = Uuid.randomUuid().toString();
        String memberId = Uuid.randomUuid().toString();

        StreamsTopicFixture topic = streamsTopicFixture("subtopology1", "foo", 4);
        TasksTupleWithEpochs assignedTasks = topic.assignedTasks(memberEpoch, 0, 1);
        TasksTupleWithEpochs tasksPendingRevocation = topic.assignedTasks(memberEpoch, 2, 3);
        TasksTuple targetAssignment = topic.targetAssignment(0, 1);

        StreamsGroupMember unrevokedMember = streamsGroupMemberBuilderWithDefaults(memberId, instanceId)
            .setMemberEpoch(memberEpoch)
            .setPreviousMemberEpoch(memberEpoch - 1)
            .setState(MemberState.UNREVOKED_TASKS)
            .setAssignedTasks(assignedTasks)
            .setTasksPendingRevocation(tasksPendingRevocation)
            .build();

        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroupTaskAssignors(List.of(new MockTaskAssignor("sticky")))
            .withMetadataImage(topic.metadataImage())
            .withStreamsGroup(new StreamsGroupBuilder(groupId, groupEpoch)
                .withMember(unrevokedMember)
                .withTargetAssignment(memberId, targetAssignment)
                .withTargetAssignmentEpoch(groupEpoch)
                .withTopology(StreamsTopology.fromHeartbeatRequest(topic.topology()))
                .withValidatedTopologyEpoch(0)
                .withMetadataHash(topic.metadataHash())
                .withLastAssignmentConfigs(AssignmentConfigsImpl.DEFAULT))
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_CONFIG, GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_DEFAULT)
            .build();

        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result = context.streamsGroupHeartbeat(
            staticHeartbeat(groupId, memberId, instanceId, leaveEpoch)
        );

        StreamsGroupMember expectedMember = streamsGroupMemberBuilderWithDefaults(memberId, instanceId)
            .setMemberEpoch(leaveEpoch)
            .setState(MemberState.UNREVOKED_TASKS)
            .setPreviousMemberEpoch(memberEpoch - 1)
            .setAssignedTasks(resetAssignedTasksEpochsToZero(assignedTasks))
            .build();

        assertResponseEquals(
            new StreamsGroupHeartbeatResponseData()
                .setMemberId(memberId)
                .setMemberEpoch(leaveEpoch)
                .setStatus(List.of())
                .setActiveTasks(null)
                .setWarmupTasks(null)
                .setStandbyTasks(null),
            result.response().data()
        );
        assertRecordsEquals(
            List.of(StreamsCoordinatorRecordHelpers.newStreamsGroupCurrentAssignmentRecord(groupId, expectedMember)),
            result.records()
        );
        assertEquals(MemberState.UNREVOKED_TASKS, context.streamsGroupMemberState(groupId, memberId));
        assertEquals(groupEpoch, context.groupMetadataManager.streamsGroup(groupId).groupEpoch());
    }

    @Test
    public void testStaticMemberRejoinsAfterTemporaryLeave() {
        int leaveEpoch = LEAVE_GROUP_STATIC_MEMBER_EPOCH;
        int memberEpoch = DEFAULT_MEMBER_EPOCH;
        int groupEpoch = DEFAULT_GROUP_EPOCH;

        String groupId = "fooup";
        String instanceId = Uuid.randomUuid().toString();
        String oldMemberId = Uuid.randomUuid().toString();
        String newMemberId = Uuid.randomUuid().toString();

        StreamsTopicFixture topic = streamsTopicFixture("subtopology1", "foo", 4);
        TasksTupleWithEpochs assignedTasks = topic.assignedTasks(memberEpoch, 0, 1);
        TasksTuple targetAssignment = topic.targetAssignment(0, 1);

        StreamsGroupMember temporarilyLeftMember = streamsGroupMemberBuilderWithDefaults(oldMemberId, instanceId)
            .setMemberEpoch(leaveEpoch)
            .setPreviousMemberEpoch(memberEpoch - 1)
            .setAssignedTasks(resetAssignedTasksEpochsToZero(assignedTasks))
            .build();

        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroupTaskAssignors(List.of(new MockTaskAssignor("sticky")))
            .withMetadataImage(topic.metadataImage())
            .withStreamsGroup(new StreamsGroupBuilder(groupId, groupEpoch)
                .withMember(temporarilyLeftMember)
                .withTargetAssignment(oldMemberId, targetAssignment)
                .withTargetAssignmentEpoch(groupEpoch)
                .withTopology(StreamsTopology.fromHeartbeatRequest(topic.topology()))
                .withValidatedTopologyEpoch(0)
                .withMetadataHash(topic.metadataHash())
                .withLastAssignmentConfigs(AssignmentConfigsImpl.DEFAULT))
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_CONFIG, GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_DEFAULT)
            .build();

        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result = context.streamsGroupHeartbeat(
            staticHeartbeat(groupId, newMemberId, instanceId, JOIN_GROUP_MEMBER_EPOCH)
        );

        assertResponseEquals(
            new StreamsGroupHeartbeatResponseData()
                .setMemberId(newMemberId)
                .setMemberEpoch(memberEpoch)
                .setHeartbeatIntervalMs(5000)
                .setTaskOffsetIntervalMs(60000)
                .setAcceptableRecoveryLag(10000)
                .setActiveTasks(topic.responseTasks(0, 1))
                .setWarmupTasks(List.of())
                .setStandbyTasks(List.of()), 
            result.response().data()
        );
        assertEquals(MemberState.STABLE, context.streamsGroupMemberState(groupId, newMemberId));
        assertEquals(groupEpoch, context.groupMetadataManager.streamsGroup(groupId).groupEpoch());
    }

    @Test
    public void testStaticMemberLeaveWithLeaveGroupStaticMemberEpochFromUnreleasedState() {
        int leaveEpoch = LEAVE_GROUP_STATIC_MEMBER_EPOCH;
        int memberEpoch = DEFAULT_MEMBER_EPOCH;
        int groupEpoch = DEFAULT_GROUP_EPOCH;

        String groupId = "fooup";
        String instanceId = Uuid.randomUuid().toString();
        String memberId = Uuid.randomUuid().toString();
        String processId = Uuid.randomUuid().toString();

        StreamsTopicFixture topic = streamsTopicFixture("subtopology1", "foo", 3);
        TasksTupleWithEpochs assignedTasks = topic.assignedTasks(memberEpoch, 0, 1);
        TasksTuple targetAssignment = topic.targetAssignment(0, 1, 2);

        StreamsGroupMember unreleasedMember = streamsGroupMemberBuilderWithDefaults(memberId, instanceId)
            .setProcessId(processId)
            .setMemberEpoch(memberEpoch)
            .setPreviousMemberEpoch(memberEpoch - 1)
            .setState(MemberState.UNRELEASED_TASKS)
            .setAssignedTasks(assignedTasks)
            .setTasksPendingRevocation(TasksTupleWithEpochs.EMPTY)
            .build();

        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroupTaskAssignors(List.of(new MockTaskAssignor("sticky")))
            .withMetadataImage(topic.metadataImage())
            .withStreamsGroup(new StreamsGroupBuilder(groupId, groupEpoch)
                .withMember(unreleasedMember)
                .withTargetAssignment(memberId, targetAssignment)
                .withTargetAssignmentEpoch(groupEpoch)
                .withTopology(StreamsTopology.fromHeartbeatRequest(topic.topology()))
                .withValidatedTopologyEpoch(0)
                .withMetadataHash(topic.metadataHash())
                .withLastAssignmentConfigs(AssignmentConfigsImpl.DEFAULT))
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_CONFIG, GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_DEFAULT)
            .build();

        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result = context.streamsGroupHeartbeat(
            staticHeartbeat(groupId, memberId, instanceId, leaveEpoch)
        );

        StreamsGroupMember expectedMember = streamsGroupMemberBuilderWithDefaults(memberId, instanceId)
            .setProcessId(processId)
            .setMemberEpoch(leaveEpoch)
            .setPreviousMemberEpoch(memberEpoch - 1)
            .setState(MemberState.UNRELEASED_TASKS)
            .setAssignedTasks(resetAssignedTasksEpochsToZero(assignedTasks))
            .setTasksPendingRevocation(TasksTupleWithEpochs.EMPTY)
            .build();

        assertResponseEquals(
            new StreamsGroupHeartbeatResponseData()
                .setMemberId(memberId)
                .setMemberEpoch(leaveEpoch)
                .setStatus(List.of())
                .setActiveTasks(null)
                .setWarmupTasks(null)
                .setStandbyTasks(null), 
            result.response().data()
        );
        assertRecordsEquals(
            List.of(StreamsCoordinatorRecordHelpers.newStreamsGroupCurrentAssignmentRecord(groupId, expectedMember)),
            result.records()
        );
        assertEquals(MemberState.UNRELEASED_TASKS, context.streamsGroupMemberState(groupId, memberId));
        assertEquals(groupEpoch, context.groupMetadataManager.streamsGroup(groupId).groupEpoch());
    }

    @Test
    public void testStaticMemberRejoinsAfterTemporaryLeaveFromUnreleasedState() {
        int leaveEpoch = LEAVE_GROUP_STATIC_MEMBER_EPOCH;
        int memberEpoch = DEFAULT_MEMBER_EPOCH;
        int groupEpoch = DEFAULT_GROUP_EPOCH;

        String groupId = "fooup";
        String instanceId = Uuid.randomUuid().toString();
        String oldMemberId = "old-member-id";
        String newMemberId = "new-member-id";
        String otherMemberId = "other-member-id";
        String oldProcessId = "old-process-id";
        String otherProcessId = "other-process-id";

        StreamsTopicFixture topic = streamsTopicFixture("subtopology1", "foo", 3);
        TasksTupleWithEpochs assignedTasks = topic.assignedTasks(memberEpoch, 0, 1);
        TasksTupleWithEpochs otherTasksPendingRevocation = topic.assignedTasks(memberEpoch, 2);
        TasksTuple targetAssignment = topic.targetAssignment(0, 1, 2);

        StreamsGroupMember temporarilyLeftMember = StreamsGroupTestUtil.streamsGroupMemberBuilderWithDefaults(oldMemberId, instanceId)
            .setProcessId(oldProcessId)
            .setMemberEpoch(leaveEpoch)
            .setPreviousMemberEpoch(memberEpoch - 1)
            .setState(MemberState.UNRELEASED_TASKS)
            .setAssignedTasks(assignedTasks)
            .setTasksPendingRevocation(TasksTupleWithEpochs.EMPTY)
            .build();

        StreamsGroupMember otherMember = StreamsGroupTestUtil.streamsGroupMemberBuilderWithDefaults(otherMemberId)
            .setProcessId(otherProcessId)
            .setMemberEpoch(memberEpoch)
            .setPreviousMemberEpoch(memberEpoch - 1)
            .setState(MemberState.UNREVOKED_TASKS)
            .setTasksPendingRevocation(otherTasksPendingRevocation)
            .build();

        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroupTaskAssignors(List.of(new MockTaskAssignor("sticky")))
            .withMetadataImage(topic.metadataImage())
            .withStreamsGroup(new StreamsGroupBuilder(groupId, groupEpoch)
                .withMember(temporarilyLeftMember)
                .withMember(otherMember)
                .withTargetAssignment(oldMemberId, targetAssignment)
                .withTargetAssignment(otherMemberId, TasksTuple.EMPTY)
                .withTargetAssignmentEpoch(groupEpoch)
                .withTopology(StreamsTopology.fromHeartbeatRequest(topic.topology()))
                .withValidatedTopologyEpoch(0)
                .withMetadataHash(topic.metadataHash())
                .withLastAssignmentConfigs(AssignmentConfigsImpl.DEFAULT))
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_CONFIG, GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_DEFAULT)
            .build();

        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result = context.streamsGroupHeartbeat(
            staticHeartbeat(groupId, newMemberId, instanceId, JOIN_GROUP_MEMBER_EPOCH)
        );

        assertResponseEquals(
            new StreamsGroupHeartbeatResponseData()
                .setMemberId(newMemberId)
                .setMemberEpoch(memberEpoch)
                .setHeartbeatIntervalMs(5000)
                .setTaskOffsetIntervalMs(60000)
                .setAcceptableRecoveryLag(10000)
                .setActiveTasks(topic.responseTasks(0, 1))
                .setWarmupTasks(List.of())
                .setStandbyTasks(List.of()), 
            result.response().data()
        );
        assertEquals(MemberState.UNRELEASED_TASKS, context.streamsGroupMemberState(groupId, newMemberId));
        assertEquals(groupEpoch, context.groupMetadataManager.streamsGroup(groupId).groupEpoch());
    }


    @Test
    public void testStaticMemberLeaveWithLeaveGroupStaticMemberEpochFromUnrevokedStateAllowsUnreleasedMemberToProgress() {
        int leaveEpoch = LEAVE_GROUP_STATIC_MEMBER_EPOCH;
        int memberEpoch = DEFAULT_MEMBER_EPOCH;
        int groupEpoch = DEFAULT_GROUP_EPOCH;

        String groupId = "fooup";
        String instanceId = Uuid.randomUuid().toString();
        String leavingMemberId = Uuid.randomUuid().toString();
        String waitingMemberId = Uuid.randomUuid().toString();

        String subtopology1 = "subtopology1";
        StreamsTopicFixture topic = streamsTopicFixture(subtopology1, "foo", 3);

        TasksTupleWithEpochs assignedTasks = topic.assignedTasks(memberEpoch, 0, 1);
        TasksTupleWithEpochs tasksPendingRevocation = topic.assignedTasks(memberEpoch, 2);
        TasksTuple leavingTargetAssignment = topic.targetAssignment(0, 1);
        TasksTuple waitingTargetAssignment = topic.targetAssignment(2);

        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroupTaskAssignors(List.of(new MockTaskAssignor("sticky")))
            .withMetadataImage(topic.metadataImage())
            .withStreamsGroup(new StreamsGroupBuilder(groupId, groupEpoch)
                .withMember(streamsGroupMemberBuilderWithDefaults(leavingMemberId, instanceId)
                    .setMemberEpoch(memberEpoch)
                    .setPreviousMemberEpoch(memberEpoch - 1)
                    .setState(MemberState.UNREVOKED_TASKS)
                    .setAssignedTasks(assignedTasks)
                    .setTasksPendingRevocation(tasksPendingRevocation)
                    .build())
                .withMember(StreamsGroupTestUtil.streamsGroupMemberBuilderWithDefaults(waitingMemberId)
                    .setMemberEpoch(memberEpoch)
                    .setPreviousMemberEpoch(memberEpoch)
                    .setState(MemberState.UNRELEASED_TASKS)
                    .build())
                .withTargetAssignment(leavingMemberId, leavingTargetAssignment)
                .withTargetAssignment(waitingMemberId, waitingTargetAssignment)
                .withTargetAssignmentEpoch(groupEpoch)
                .withTopology(StreamsTopology.fromHeartbeatRequest(topic.topology()))
                .withValidatedTopologyEpoch(0)
                .withMetadataHash(topic.metadataHash())
                .withLastAssignmentConfigs(AssignmentConfigsImpl.DEFAULT))
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_CONFIG, GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_DEFAULT)
            .build();

        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> leaveResult = context.streamsGroupHeartbeat(
            staticHeartbeat(groupId, leavingMemberId, instanceId, leaveEpoch)
        );

        assertResponseEquals(
            new StreamsGroupHeartbeatResponseData()
                .setMemberId(leavingMemberId)
                .setMemberEpoch(leaveEpoch)
                .setStatus(List.of())
                .setActiveTasks(null)
                .setWarmupTasks(null)
                .setStandbyTasks(null),
            leaveResult.response().data()
        );
        List<CoordinatorRecord> expectedRecordsTriggeredByLeave = List.of(
            StreamsCoordinatorRecordHelpers.newStreamsGroupCurrentAssignmentRecord(groupId,
                streamsGroupMemberBuilderWithDefaults(leavingMemberId, instanceId)
                    .setMemberEpoch(leaveEpoch)
                    .setState(MemberState.UNREVOKED_TASKS)
                    .setPreviousMemberEpoch(memberEpoch - 1)
                    .setAssignedTasks(resetAssignedTasksEpochsToZero(assignedTasks))
                    .build()));
        assertRecordsEquals(expectedRecordsTriggeredByLeave, leaveResult.records());
        assertEquals(MemberState.UNREVOKED_TASKS, context.streamsGroupMemberState(groupId, leavingMemberId));

        // Waiting member send a heartbeat expecting get unreleased tasks.
        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> waitingMemberResult = context.streamsGroupHeartbeat(
            staticHeartbeat(groupId, waitingMemberId, null, memberEpoch)
        );

        StreamsGroupHeartbeatResponseData expectedWaitingMemberResponse = new StreamsGroupHeartbeatResponseData()
            .setMemberId(waitingMemberId)
            .setMemberEpoch(memberEpoch)
            .setHeartbeatIntervalMs(5000)
            .setTaskOffsetIntervalMs(60000)
            .setAcceptableRecoveryLag(10000)
            .setActiveTasks(topic.responseTasks(2))
            .setWarmupTasks(List.of())
            .setStandbyTasks(List.of());
        assertResponseEquals(expectedWaitingMemberResponse, waitingMemberResult.response().data());

        List<CoordinatorRecord> expectedRecordsTriggeredByWaitngMember = List.of(
            StreamsCoordinatorRecordHelpers.newStreamsGroupCurrentAssignmentRecord(groupId,
                StreamsGroupTestUtil.streamsGroupMemberBuilderWithDefaults(waitingMemberId)
                    .setMemberEpoch(memberEpoch)
                    .setPreviousMemberEpoch(memberEpoch)
                    .setAssignedTasks(topic.assignedTasks(memberEpoch, 2))
                    .build())
        );
        assertRecordsEquals(expectedRecordsTriggeredByWaitngMember, waitingMemberResult.records());

        assertEquals(MemberState.STABLE, context.streamsGroupMemberState(groupId, waitingMemberId));
        assertEquals(groupEpoch, context.groupMetadataManager.streamsGroup(groupId).groupEpoch());
    }


    @ParameterizedTest
    @MethodSource("rackIdCases")
    public void testStaticMemberLeaveWithLeaveGroupStaticMemberEpochAndRejoinAndOtherRackIdThenGroupBumpOccur(String newRackId) {
        int leaveEpoch = LEAVE_GROUP_STATIC_MEMBER_EPOCH;
        int memberEpoch = DEFAULT_MEMBER_EPOCH;
        int groupEpoch = DEFAULT_GROUP_EPOCH;

        String groupId = "fooup";
        String rackId = Uuid.randomUuid().toString();
        String memberId = Uuid.randomUuid().toString();
        String instanceId = Uuid.randomUuid().toString();

        StreamsTopicFixture topic = streamsTopicFixture("subtopology1", "foo", 4);

        TasksTupleWithEpochs givenAssignedTasks = topic.assignedTasks(memberEpoch, 0, 1, 2, 3);
        TasksTuple givenTargetAssignment = topic.targetAssignment(0, 1, 2, 3);

        MockTaskAssignor assignor = new MockTaskAssignor("sticky");
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, false)
            .withStreamsGroupTaskAssignors(List.of(assignor))
            .withMetadataImage(topic.metadataImage())
            .withStreamsGroup(new StreamsGroupBuilder(groupId, groupEpoch)
                .withMember(streamsGroupMemberBuilderWithDefaults(memberId, instanceId)
                    .setMemberEpoch(memberEpoch)
                    .setRackId(rackId)
                    .setPreviousMemberEpoch(memberEpoch - 1)
                    .setAssignedTasks(givenAssignedTasks)
                    .build())
                .withTargetAssignment(memberId, givenTargetAssignment)
                .withTargetAssignmentEpoch(groupEpoch)
                .withTopology(StreamsTopology.fromHeartbeatRequest(topic.topology()))
                .withValidatedTopologyEpoch(0)
                .withMetadataHash(topic.metadataHash())
                .withLastAssignmentConfigs(AssignmentConfigsImpl.DEFAULT))
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_CONFIG, GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_DEFAULT)
            .build();

        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> normalHeartbeatResult = context.streamsGroupHeartbeat(
            staticHeartbeat(groupId, memberId, instanceId, memberEpoch)
        );

        assertResponseEquals(
            new StreamsGroupHeartbeatResponseData()
                .setMemberId(memberId)
                .setMemberEpoch(memberEpoch)
                .setHeartbeatIntervalMs(5000)
                .setTaskOffsetIntervalMs(60000)
                .setAcceptableRecoveryLag(10000)
                .setActiveTasks(null)
                .setWarmupTasks(null)
                .setStandbyTasks(null), 
            normalHeartbeatResult.response().data());
        assertEquals(groupEpoch, context.groupMetadataManager.streamsGroup(groupId).groupEpoch());
        assertEquals(Optional.of(rackId), context.groupMetadataManager.streamsGroup(groupId).getMemberOrThrow(memberId).rackId());

        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> leaveResult = context.streamsGroupHeartbeat(
            staticHeartbeat(groupId, memberId, instanceId, leaveEpoch)
                .setRackId(rackId)
        );

        assertResponseEquals(
            new StreamsGroupHeartbeatResponseData()
                .setMemberId(memberId)
                .setMemberEpoch(leaveEpoch)
                .setStatus(List.of())
                .setActiveTasks(null)
                .setWarmupTasks(null)
                .setStandbyTasks(null), 
            leaveResult.response().data()
        );
        assertEquals(groupEpoch, context.groupMetadataManager.streamsGroup(groupId).groupEpoch());

        String newMemberId = Uuid.randomUuid().toString();
        assignor.prepareGroupAssignment(Map.of(newMemberId, givenTargetAssignment));

        int bumpedGroupEpoch = groupEpoch + 1;
        int bumpedMemberEpoch = memberEpoch + 1;

        // Streams Member rejoin with other memberId and rackId
        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> rejoinResult = context.streamsGroupHeartbeat(
            staticHeartbeat(groupId, newMemberId, instanceId, JOIN_GROUP_MEMBER_EPOCH)
                .setRackId(newRackId)
        );

        // Inherit previous member's member epoch, and assigned tasks.
        // member epoch should be bumped.
        // group epoch should be bumped.
        assertResponseEquals(
            new StreamsGroupHeartbeatResponseData()
                .setMemberId(newMemberId)
                .setMemberEpoch(bumpedMemberEpoch)
                .setHeartbeatIntervalMs(5000)
                .setTaskOffsetIntervalMs(60000)
                .setAcceptableRecoveryLag(10000)
                .setActiveTasks(topic.responseTasks(0, 1, 2, 3))
                .setWarmupTasks(List.of())
                .setStandbyTasks(List.of()), 
            rejoinResult.response().data()
        );
        assertEquals(bumpedGroupEpoch, context.groupMetadataManager.streamsGroup(groupId).groupEpoch());
        assertEquals(Optional.ofNullable(newRackId), context.groupMetadataManager.streamsGroup(groupId).getMemberOrThrow(newMemberId).rackId());

        StreamsGroupMember transationStaticInitMember = streamsGroupMemberBuilderWithDefaults(newMemberId, instanceId)
            .setMemberEpoch(JOIN_GROUP_MEMBER_EPOCH)
            .setPreviousMemberEpoch(JOIN_GROUP_MEMBER_EPOCH)
            .setRackId(rackId)
            .setAssignedTasks(resetAssignedTasksEpochsToZero(givenAssignedTasks))
            .build();

        StreamsGroupMember newJoinStaticMember = streamsGroupMemberBuilderWithDefaults(newMemberId, instanceId)
            .setMemberEpoch(JOIN_GROUP_MEMBER_EPOCH)
            .setPreviousMemberEpoch(JOIN_GROUP_MEMBER_EPOCH)
            .setRackId(newRackId)
            .setAssignedTasks(resetAssignedTasksEpochsToZero(givenAssignedTasks))
            .build();

        StreamsGroupMember reconciledMember = streamsGroupMemberBuilderWithDefaults(newMemberId, instanceId)
            .setMemberEpoch(bumpedMemberEpoch)
            .setPreviousMemberEpoch(0)
            .setRackId(newRackId)
            .setAssignedTasks(resetAssignedTasksEpochsToZero(givenAssignedTasks))
            .build();

        assertRecordsEquals(
            List.of(
                // From replaceStreamsMembers
                StreamsCoordinatorRecordHelpers.newStreamsGroupCurrentAssignmentTombstoneRecord(groupId, memberId),
                StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentTombstoneRecord(groupId, memberId),
                StreamsCoordinatorRecordHelpers.newStreamsGroupMemberTombstoneRecord(groupId, memberId),
                StreamsCoordinatorRecordHelpers.newStreamsGroupMemberRecord(groupId, transationStaticInitMember),
                StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentRecord(groupId, transationStaticInitMember.memberId(), givenTargetAssignment),
                StreamsCoordinatorRecordHelpers.newStreamsGroupCurrentAssignmentRecord(groupId, transationStaticInitMember),

                // From hasStreamsMemberMetadataChanged
                StreamsCoordinatorRecordHelpers.newStreamsGroupMemberRecord(groupId, newJoinStaticMember),

                StreamsCoordinatorRecordHelpers.newStreamsGroupMetadataRecord(groupId, bumpedGroupEpoch, topic.metadataHash(), 0, AssignmentConfigsImpl.DEFAULT, -1, -1),
                StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentMetadataRecord(groupId, bumpedGroupEpoch, context.time.milliseconds()),
                StreamsCoordinatorRecordHelpers.newStreamsGroupCurrentAssignmentRecord(groupId, reconciledMember)
            ),
            rejoinResult.records()
        );
    }


    private static Stream<Arguments> rackIdCases() {
        return Stream.of(
            Arguments.of("rack-b"), // Give other rack id.
            Arguments.of((String) null) // Give no rack id.
        );
    }

    @Test
    public void testStaticMemberRejoinWritesReplacementRecordsInStreamsGroup() {
        int groupEpoch = DEFAULT_GROUP_EPOCH;


        String groupId = "fooup";
        String oldMemberId = Uuid.randomUuid().toString();
        String rejoinMemberId = Uuid.randomUuid().toString();
        String instanceId = Uuid.randomUuid().toString();

        StreamsTopicFixture topic = streamsTopicFixture("subtopology1", "foo", 4);
        TasksTuple oldTargetAssignment = topic.targetAssignment(0, 1, 2, 3);
        TasksTupleWithEpochs assignedTasks = topic.assignedTasks(groupEpoch, 0, 1, 2, 3);

        StreamsGroupMember oldMember = streamsGroupMemberBuilderWithDefaults(oldMemberId, instanceId)
            .setMemberEpoch(LEAVE_GROUP_STATIC_MEMBER_EPOCH)
            .setPreviousMemberEpoch(groupEpoch)
            .setAssignedTasks(resetAssignedTasksEpochsToZero(assignedTasks))
            .build();

        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroupTaskAssignors(List.of(new MockTaskAssignor("sticky")))
            .withMetadataImage(topic.metadataImage())
            .withStreamsGroup(new StreamsGroupBuilder(groupId, groupEpoch)
                .withMember(oldMember)
                .withTargetAssignment(oldMemberId, oldTargetAssignment)
                .withTargetAssignmentEpoch(groupEpoch)
                .withTopology(StreamsTopology.fromHeartbeatRequest(topic.topology()))
                .withValidatedTopologyEpoch(0)
                .withMetadataHash(topic.metadataHash())
                .withLastAssignmentConfigs(AssignmentConfigsImpl.DEFAULT))
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_CONFIG, GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_DEFAULT)
            .build();

        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result = context.streamsGroupHeartbeat(
            staticJoinHeartbeat(groupId, rejoinMemberId, instanceId, DEFAULT_PROCESS_ID)
        );

        assertEquals(rejoinMemberId, result.response().data().memberId());
        assertEquals(groupEpoch, result.response().data().memberEpoch());

        StreamsGroupMember expectedCopiedMember = new StreamsGroupMember.Builder(oldMember, rejoinMemberId)
                .setMemberEpoch(JOIN_GROUP_MEMBER_EPOCH)
                .setPreviousMemberEpoch(JOIN_GROUP_MEMBER_EPOCH)
                .build();

        assertTrue(result.records().contains(
            StreamsCoordinatorRecordHelpers.newStreamsGroupCurrentAssignmentTombstoneRecord(groupId, oldMemberId)
        ));
        assertTrue(result.records().contains(
            StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentTombstoneRecord(groupId, oldMemberId)
        ));
        assertTrue(result.records().contains(
            StreamsCoordinatorRecordHelpers.newStreamsGroupMemberTombstoneRecord(groupId, oldMemberId)
        ));
        assertTrue(result.records().contains(
            StreamsCoordinatorRecordHelpers.newStreamsGroupMemberRecord(groupId, expectedCopiedMember)
        ));
        assertTrue(result.records().contains(
            StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentRecord(groupId, rejoinMemberId, oldTargetAssignment)
        ));
        assertTrue(result.records().contains(
            StreamsCoordinatorRecordHelpers.newStreamsGroupCurrentAssignmentRecord(groupId, expectedCopiedMember)
        ));
    }

    @Test
    public void testStaticMemberReplacementRelabelsCachedRefinedAssignment() {
        int groupEpoch = DEFAULT_GROUP_EPOCH;

        String groupId = "fooup";
        String oldMemberId = Uuid.randomUuid().toString();
        String rejoinMemberId = Uuid.randomUuid().toString();
        String instanceId = Uuid.randomUuid().toString();

        StreamsTopicFixture topic = streamsTopicFixture("subtopology1", "foo", 4);
        TasksTuple oldTargetAssignment = topic.targetAssignment(0, 1, 2, 3);
        TasksTupleWithEpochs assignedTasks = topic.assignedTasks(groupEpoch, 0, 1, 2, 3);

        StreamsGroupMember oldMember = streamsGroupMemberBuilderWithDefaults(oldMemberId, instanceId)
            .setMemberEpoch(LEAVE_GROUP_STATIC_MEMBER_EPOCH)
            .setPreviousMemberEpoch(groupEpoch)
            .setAssignedTasks(resetAssignedTasksEpochsToZero(assignedTasks))
            .build();

        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroupTaskAssignors(List.of(new MockTaskAssignor("sticky")))
            .withMetadataImage(topic.metadataImage())
            .withStreamsGroup(new StreamsGroupBuilder(groupId, groupEpoch)
                .withMember(oldMember)
                .withTargetAssignment(oldMemberId, oldTargetAssignment)
                .withTargetAssignmentEpoch(groupEpoch)
                .withTopology(StreamsTopology.fromHeartbeatRequest(topic.topology()))
                .withValidatedTopologyEpoch(0)
                .withMetadataHash(topic.metadataHash())
                .withLastAssignmentConfigs(AssignmentConfigsImpl.DEFAULT))
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_CONFIG, GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_DEFAULT)
            .build();

        // Prime the frozen intermediate assignment for the current assignment epoch, keyed by the OLD member ID, as a
        // previous heartbeat of the departed member would have left it.
        StreamsGroup streamsGroup = context.groupMetadataManager.streamsGroup(groupId);
        streamsGroup.setRefinedAssignment(groupEpoch, Map.of(oldMemberId, oldTargetAssignment));

        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result = context.streamsGroupHeartbeat(
            staticJoinHeartbeat(groupId, rejoinMemberId, instanceId, DEFAULT_PROCESS_ID)
        );

        // A static replacement relabels the target assignment oldMemberId -> rejoinMemberId WITHOUT advancing the
        // assignment epoch, so the epoch alone cannot tell the cached entry apart from a still-valid one. Unless the
        // cached entry is re-keyed too, the replacing member is sliced out of a map that only knows the old ID and gets
        // no tasks at all.
        assertEquals(groupEpoch, result.response().data().memberEpoch());
        assertEquals(
            oldTargetAssignment.activeTasks(),
            streamsGroup.refinedAssignment(groupEpoch, streamsGroup.targetAssignment())
                .get(rejoinMemberId)
                .activeTasks()
        );
        assertFalse(
            streamsGroup.refinedAssignment(groupEpoch, streamsGroup.targetAssignment()).containsKey(oldMemberId)
        );
    }

    @ParameterizedTest
    @ValueSource(strings = {"rejected-member", "another-member"})
    public void testStaticMemberRejoinAfterTopologyRejection(String retryMemberId) {
        String groupId = "group";
        String instanceId = "instance";
        String oldMemberId = "old-member";
        String rejectedMemberId = "rejected-member";
        int epoch = DEFAULT_GROUP_EPOCH;
        StreamsTopicFixture topic = streamsTopicFixture("subtopology1", "foo", 1);
        TasksTuple assignment = topic.targetAssignment(0);

        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_NUM_WARMUP_REPLICAS_CONFIG, 1)
            .withMetadataImage(topic.metadataImage())
            .withStreamsGroup(new StreamsGroupBuilder(groupId, epoch)
                .withMember(streamsGroupMemberBuilderWithDefaults(oldMemberId, instanceId)
                    .setMemberEpoch(epoch)
                    .setAssignedTasks(topic.assignedTasks(epoch, 0))
                    .build())
                .withTargetAssignment(oldMemberId, assignment)
                .withTargetAssignmentEpoch(epoch)
                .withTopology(StreamsTopology.fromHeartbeatRequest(topic.topology()))
                .withValidatedTopologyEpoch(0)
                .withMetadataHash(topic.metadataHash())
                .withLastAssignmentConfigs(AssignmentConfigsImpl.DEFAULT))
            .build();

        StreamsGroup group = context.groupMetadataManager.streamsGroup(groupId);
        // Cache a copy of the intermediate assignment: the no-op refiner caches the target assignment itself, which
        // the records of a static replacement relabel, so only a copy shows whether the cache was relabeled.
        group.setRefinedAssignment(epoch, Map.of(oldMemberId, assignment));
        context.streamsGroupHeartbeat(staticHeartbeat(groupId, oldMemberId, instanceId, LEAVE_GROUP_STATIC_MEMBER_EPOCH));
        Map<String, TasksTuple> targetAssignment = group.targetAssignment();
        assertNotSame(
            targetAssignment,
            group.refinedAssignment(epoch, targetAssignment),
            "the cache must hold a copy, not the target assignment itself"
        );
        assertEquals(Map.of(oldMemberId, assignment), group.refinedAssignment(epoch, targetAssignment));

        Topology differentTopology = topic.topology().duplicate();
        differentTopology.subtopologies().get(0).setSourceTopics(List.of("foo", "bar"));

        // A different topology at the same epoch must be rejected without moving the old member's cached assignment
        assertThrows(StreamsInvalidTopologyEpochException.class, () -> context.streamsGroupHeartbeat(
            staticJoinHeartbeat(groupId, rejectedMemberId, instanceId, topic).setTopology(differentTopology)
        ));
        assertEquals(Map.of(oldMemberId, assignment), group.refinedAssignment(epoch, group.targetAssignment()));

        StreamsGroupHeartbeatResponseData response = context.streamsGroupHeartbeat(
            staticJoinHeartbeat(groupId, retryMemberId, instanceId, topic)
        ).response().data();
        assertEquals(topic.responseTasks(0), response.activeTasks());
        assertEquals(epoch, response.memberEpoch());
        assertEquals(Map.of(retryMemberId, assignment), group.refinedAssignment(epoch, group.targetAssignment()));
    }

    @Test
    public void testRejectedJoinDoesNotRelabelCachedRefinedAssignment() {
        int groupEpoch = DEFAULT_GROUP_EPOCH;

        String groupId = "fooup";
        String memberId1 = Uuid.randomUuid().toString();
        String memberId2 = Uuid.randomUuid().toString();
        String instanceId1 = "instance-1";
        String instanceId2 = "instance-2";

        StreamsTopicFixture topic = streamsTopicFixture("subtopology1", "foo", 4);
        TasksTuple targetAssignment1 = topic.targetAssignment(0, 1);
        TasksTuple targetAssignment2 = topic.targetAssignment(2, 3);

        // Streams group with two static members. Member 2 has left the group and released
        // instance id 2.
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroupTaskAssignors(List.of(new MockTaskAssignor("sticky")))
            .withMetadataImage(topic.metadataImage())
            .withStreamsGroup(new StreamsGroupBuilder(groupId, groupEpoch)
                .withMember(streamsGroupMemberBuilderWithDefaults(memberId1, instanceId1)
                    .setMemberEpoch(groupEpoch)
                    .setPreviousMemberEpoch(groupEpoch - 1)
                    .setAssignedTasks(topic.assignedTasks(groupEpoch, 0, 1))
                    .build())
                .withMember(streamsGroupMemberBuilderWithDefaults(memberId2, instanceId2)
                    .setMemberEpoch(LEAVE_GROUP_STATIC_MEMBER_EPOCH)
                    .setPreviousMemberEpoch(groupEpoch - 1)
                    .setAssignedTasks(topic.assignedTasks(groupEpoch, 2, 3))
                    .build())
                .withTargetAssignment(memberId1, targetAssignment1)
                .withTargetAssignment(memberId2, targetAssignment2)
                .withTargetAssignmentEpoch(groupEpoch)
                .withTopology(StreamsTopology.fromHeartbeatRequest(topic.topology()))
                .withValidatedTopologyEpoch(0)
                .withMetadataHash(topic.metadataHash())
                .withLastAssignmentConfigs(AssignmentConfigsImpl.DEFAULT))
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_CONFIG, GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_DEFAULT)
            .build();

        // Prime the cached intermediate assignment for the current assignment epoch with an entry
        // for each member.
        StreamsGroup streamsGroup = context.groupMetadataManager.streamsGroup(groupId);
        Map<String, TasksTuple> refinedAssignment = Map.of(
            memberId1, targetAssignment1,
            memberId2, targetAssignment2
        );
        streamsGroup.setRefinedAssignment(groupEpoch, refinedAssignment);

        // Member 1 rejoins with its own member id and the released instance id 2. The join is
        // rejected and the cached intermediate assignment must be left untouched. In particular,
        // member 2's entry must not be re-keyed to member 1, which would overwrite member 1's own
        // entry, because the cache is not rolled back when the request is rejected.
        assertThrows(InvalidRequestException.class, () -> context.streamsGroupHeartbeat(
            staticJoinHeartbeat(groupId, memberId1, instanceId2, topic)
        ));

        assertEquals(refinedAssignment, streamsGroup.refinedAssignment(groupEpoch, streamsGroup.targetAssignment()));
    }

    @Test
    public void testFencedHeartbeatDoesNotRelabelCachedRefinedAssignment() {
        int groupEpoch = DEFAULT_GROUP_EPOCH;

        String groupId = "fooup";
        String memberId1 = Uuid.randomUuid().toString();
        String memberId2 = Uuid.randomUuid().toString();
        String instanceId1 = "instance-1";
        String instanceId2 = "instance-2";

        StreamsTopicFixture topic = streamsTopicFixture("subtopology1", "foo", 4);
        TasksTuple targetAssignment1 = topic.targetAssignment(0, 1);
        TasksTuple targetAssignment2 = topic.targetAssignment(2, 3);

        // Streams group with two active static members.
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroupTaskAssignors(List.of(new MockTaskAssignor("sticky")))
            .withMetadataImage(topic.metadataImage())
            .withStreamsGroup(new StreamsGroupBuilder(groupId, groupEpoch)
                .withMember(streamsGroupMemberBuilderWithDefaults(memberId1, instanceId1)
                    .setMemberEpoch(groupEpoch)
                    .setPreviousMemberEpoch(groupEpoch - 1)
                    .setAssignedTasks(topic.assignedTasks(groupEpoch, 0, 1))
                    .build())
                .withMember(streamsGroupMemberBuilderWithDefaults(memberId2, instanceId2)
                    .setMemberEpoch(groupEpoch)
                    .setPreviousMemberEpoch(groupEpoch - 1)
                    .setAssignedTasks(topic.assignedTasks(groupEpoch, 2, 3))
                    .build())
                .withTargetAssignment(memberId1, targetAssignment1)
                .withTargetAssignment(memberId2, targetAssignment2)
                .withTargetAssignmentEpoch(groupEpoch)
                .withTopology(StreamsTopology.fromHeartbeatRequest(topic.topology()))
                .withValidatedTopologyEpoch(0)
                .withMetadataHash(topic.metadataHash())
                .withLastAssignmentConfigs(AssignmentConfigsImpl.DEFAULT))
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_CONFIG, GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_DEFAULT)
            .build();

        // Prime the cached intermediate assignment for the current assignment epoch with an entry
        // for each member.
        StreamsGroup streamsGroup = context.groupMetadataManager.streamsGroup(groupId);
        Map<String, TasksTuple> refinedAssignment = Map.of(
            memberId1, targetAssignment1,
            memberId2, targetAssignment2
        );
        streamsGroup.setRefinedAssignment(groupEpoch, refinedAssignment);

        // Member 1 heartbeats with instance id 2, which is owned by member 2. The heartbeat is
        // fenced and the cached intermediate assignment must be left untouched.
        assertThrows(FencedInstanceIdException.class, () -> context.streamsGroupHeartbeat(
            staticHeartbeat(groupId, memberId1, instanceId2, groupEpoch)
        ));

        assertEquals(refinedAssignment, streamsGroup.refinedAssignment(groupEpoch, streamsGroup.targetAssignment()));
    }

    @Test
    public void testStaticMemberRejoinFromNewProcessKeepsStatefulTaskWithWarmupsEnabled() {
        String groupId = "fooup";
        String oldMemberId = Uuid.randomUuid().toString();
        String rejoinMemberId = Uuid.randomUuid().toString();
        String instanceId = Uuid.randomUuid().toString();
        TasksTuple targetAssignment = mkTasksTuple(TaskRole.ACTIVE, TaskAssignmentTestUtil.mkTasks("subtopology1", 0));

        // The new process ID bumps the group epoch, so the target assignment is computed and refined in the
        // rejoining heartbeat.
        MockTaskAssignor assignor = new MockTaskAssignor("sticky");
        assignor.prepareGroupAssignment(Map.of(rejoinMemberId, targetAssignment));
        GroupMetadataManagerTestContext context =
            streamsGroupWithLeftStaticMemberRunningStatefulTask(groupId, oldMemberId, instanceId, assignor);

        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result = context.streamsGroupHeartbeat(
            staticJoinHeartbeat(groupId, rejoinMemberId, instanceId, "new-process-id")
        );

        // The refiner has to see the replacing member, which the target assignment is keyed by. Otherwise it keeps
        // the task on the replaced member, which no client runs, and the replacing member gets nothing.
        StreamsGroup streamsGroup = context.groupMetadataManager.streamsGroup(groupId);
        assertEquals(mkResponseTasks("subtopology1", 0), result.response().data().activeTasks());
        assertEquals(Map.of(rejoinMemberId, targetAssignment), streamsGroup.refinedAssignment(streamsGroup.assignmentEpoch(), streamsGroup.targetAssignment()));
    }

    @Test
    public void testStaticMemberRejoinWithoutCachedIntermediateAssignmentKeepsStatefulTask() {
        String groupId = "fooup";
        String oldMemberId = Uuid.randomUuid().toString();
        String rejoinMemberId = Uuid.randomUuid().toString();
        String instanceId = Uuid.randomUuid().toString();
        TasksTuple targetAssignment = mkTasksTuple(TaskRole.ACTIVE, TaskAssignmentTestUtil.mkTasks("subtopology1", 0));

        GroupMetadataManagerTestContext context = streamsGroupWithLeftStaticMemberRunningStatefulTask(
            groupId, oldMemberId, instanceId, new MockTaskAssignor("sticky"));

        // The coordinator has just loaded the group, as after a failover. No intermediate assignment is cached for
        // the epoch, so the rejoining heartbeat refines the relabelled target assignment of the unchanged epoch, and
        // every active task has to stay with the member that holds it.
        context.groupMetadataManager.onLoaded();
        StreamsGroup streamsGroup = context.groupMetadataManager.streamsGroup(groupId);
        assertNull(streamsGroup.refinedAssignment(DEFAULT_GROUP_EPOCH, streamsGroup.targetAssignment()));

        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result = context.streamsGroupHeartbeat(
            staticJoinHeartbeat(groupId, rejoinMemberId, instanceId, DEFAULT_PROCESS_ID)
        );

        assertEquals(mkResponseTasks("subtopology1", 0), result.response().data().activeTasks());
        assertEquals(Map.of(rejoinMemberId, targetAssignment), streamsGroup.refinedAssignment(DEFAULT_GROUP_EPOCH, streamsGroup.targetAssignment()));
    }

    /**
     * A streams group at the default epoch with one stateful task, whose static member has left the group with
     * epoch -2. Warm-up tasks are enabled, as by default, and the real refiner is used. The assignor is not
     * offloaded, so a new target assignment is computed in the heartbeat that asks for it.
     */
    private static GroupMetadataManagerTestContext streamsGroupWithLeftStaticMemberRunningStatefulTask(
        String groupId,
        String memberId,
        String instanceId,
        MockTaskAssignor assignor
    ) {
        // Only a task with a changelog can be warmed up, so the subtopology has to be stateful for the refiner to
        // hold anything back.
        StreamsGroupHeartbeatRequestData.Topology topology = new StreamsGroupHeartbeatRequestData.Topology()
            .setSubtopologies(List.of(
                new StreamsGroupHeartbeatRequestData.Subtopology()
                    .setSubtopologyId("subtopology1")
                    .setSourceTopics(List.of("foo"))
                    .setStateChangelogTopics(List.of(new StreamsGroupHeartbeatRequestData.TopicInfo().setName("changelog")))
            ));
        CoordinatorMetadataImage metadataImage = new MetadataImageBuilder()
            .addTopic(Uuid.randomUuid(), "foo", 1)
            .addTopic(Uuid.randomUuid(), "changelog", 1)
            .buildCoordinatorMetadataImage();

        return new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroupTaskAssignors(List.of(assignor))
            .withStreamsGroupAssignmentRefiner(new AssignmentRefinerImpl())
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, false)
            .withMetadataImage(metadataImage)
            .withStreamsGroup(new StreamsGroupBuilder(groupId, DEFAULT_GROUP_EPOCH)
                .withMember(streamsGroupMemberBuilderWithDefaults(memberId, instanceId)
                    .setMemberEpoch(LEAVE_GROUP_STATIC_MEMBER_EPOCH)
                    .setPreviousMemberEpoch(DEFAULT_GROUP_EPOCH)
                    .setAssignedTasks(mkTasksTupleWithCommonEpoch(TaskRole.ACTIVE, 0, TaskAssignmentTestUtil.mkTasks("subtopology1", 0)))
                    .build())
                .withTargetAssignment(memberId, mkTasksTuple(TaskRole.ACTIVE, TaskAssignmentTestUtil.mkTasks("subtopology1", 0)))
                .withTargetAssignmentEpoch(DEFAULT_GROUP_EPOCH)
                .withTopology(StreamsTopology.fromHeartbeatRequest(topology))
                .withValidatedTopologyEpoch(0)
                .withMetadataHash(computeGroupHash(Map.of(
                    "foo", computeTopicHash("foo", metadataImage),
                    "changelog", computeTopicHash("changelog", metadataImage)
                )))
                .withLastAssignmentConfigs(AssignmentConfigsImpl.DEFAULT))
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_CONFIG, GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_DEFAULT)
            .build();
    }

    @Test
    public void testStaticMemberCannotRejoinWithDifferentInstanceId() {
        int groupEpoch = DEFAULT_GROUP_EPOCH;

        String groupId = "fooup";
        String memberId = Uuid.randomUuid().toString();
        String instanceId1 = "instance-1";
        String instanceId2 = "instance-2";

        StreamsTopicFixture topic = streamsTopicFixture("subtopology1", "foo", 4);
        TasksTuple targetAssignment = topic.targetAssignment(0, 1, 2, 3);
        TasksTupleWithEpochs assignedTasks = topic.assignedTasks(groupEpoch, 0, 1, 2, 3);

        // Streams group with one static member using instanceId1.
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroupTaskAssignors(List.of(new MockTaskAssignor("sticky")))
            .withMetadataImage(topic.metadataImage())
            .withStreamsGroup(new StreamsGroupBuilder(groupId, groupEpoch)
                .withMember(streamsGroupMemberBuilderWithDefaults(memberId, instanceId1)
                    .setMemberEpoch(groupEpoch)
                    .setPreviousMemberEpoch(groupEpoch - 1)
                    .setAssignedTasks(assignedTasks)
                    .build())
                .withTargetAssignment(memberId, targetAssignment)
                .withTargetAssignmentEpoch(groupEpoch)
                .withTopology(StreamsTopology.fromHeartbeatRequest(topic.topology()))
                .withValidatedTopologyEpoch(0)
                .withMetadataHash(topic.metadataHash())
                .withLastAssignmentConfigs(AssignmentConfigsImpl.DEFAULT))
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_CONFIG, GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_DEFAULT)
            .build();

        assertEquals(
            Map.of(instanceId1, memberId),
            context.groupMetadataManager.streamsGroup(groupId).staticMembers()
        );

        // Member rejoins with the same member id and a different instance id. A member id
        // must never acquire a different instance id.
        InvalidRequestException e = assertThrows(InvalidRequestException.class, () -> context.streamsGroupHeartbeat(
            staticJoinHeartbeat(groupId, memberId, instanceId2, topic)
        ));
        assertEquals(String.format("Member %s with instance id %s cannot join the group because the member id is " +
            "already used by a static member with instance id %s.", memberId, instanceId2, instanceId1), e.getMessage());

        assertEquals(
            Map.of(instanceId1, memberId),
            context.groupMetadataManager.streamsGroup(groupId).staticMembers()
        );
    }

    @Test
    public void testDynamicMemberCannotRejoinWithInstanceId() {
        int groupEpoch = DEFAULT_GROUP_EPOCH;

        String groupId = "fooup";
        String memberId = Uuid.randomUuid().toString();
        String instanceId = "instance-1";

        StreamsTopicFixture topic = streamsTopicFixture("subtopology1", "foo", 4);
        TasksTuple targetAssignment = topic.targetAssignment(0, 1, 2, 3);
        TasksTupleWithEpochs assignedTasks = topic.assignedTasks(groupEpoch, 0, 1, 2, 3);

        // Streams group with one dynamic member.
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroupTaskAssignors(List.of(new MockTaskAssignor("sticky")))
            .withMetadataImage(topic.metadataImage())
            .withStreamsGroup(new StreamsGroupBuilder(groupId, groupEpoch)
                .withMember(streamsGroupMemberBuilderWithDefaults(memberId)
                    .setMemberEpoch(groupEpoch)
                    .setPreviousMemberEpoch(groupEpoch - 1)
                    .setAssignedTasks(assignedTasks)
                    .build())
                .withTargetAssignment(memberId, targetAssignment)
                .withTargetAssignmentEpoch(groupEpoch)
                .withTopology(StreamsTopology.fromHeartbeatRequest(topic.topology()))
                .withValidatedTopologyEpoch(0)
                .withMetadataHash(topic.metadataHash())
                .withLastAssignmentConfigs(AssignmentConfigsImpl.DEFAULT))
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_CONFIG, GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_DEFAULT)
            .build();

        assertEquals(Map.of(), context.groupMetadataManager.streamsGroup(groupId).staticMembers());

        // Member rejoins with the same member id and an instance id. A dynamic member must
        // never become a static member.
        InvalidRequestException e = assertThrows(InvalidRequestException.class, () -> context.streamsGroupHeartbeat(
            staticJoinHeartbeat(groupId, memberId, instanceId, topic)
        ));
        assertEquals(String.format("Member %s with instance id %s cannot join the group because the member id is " +
            "already used by a dynamic member.", memberId, instanceId), e.getMessage());

        assertEquals(Map.of(), context.groupMetadataManager.streamsGroup(groupId).staticMembers());
    }

    @Test
    public void testStaticMemberCannotRejoinWithReleasedInstanceId() {
        int groupEpoch = DEFAULT_GROUP_EPOCH;

        String groupId = "fooup";
        String memberId1 = Uuid.randomUuid().toString();
        String memberId2 = Uuid.randomUuid().toString();
        String instanceId1 = "instance-1";
        String instanceId2 = "instance-2";

        StreamsTopicFixture topic = streamsTopicFixture("subtopology1", "foo", 4);

        // Streams group with two static members. Member 2 has left the group and released
        // instance id 2.
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroupTaskAssignors(List.of(new MockTaskAssignor("sticky")))
            .withMetadataImage(topic.metadataImage())
            .withStreamsGroup(new StreamsGroupBuilder(groupId, groupEpoch)
                .withMember(streamsGroupMemberBuilderWithDefaults(memberId1, instanceId1)
                    .setMemberEpoch(groupEpoch)
                    .setPreviousMemberEpoch(groupEpoch - 1)
                    .setAssignedTasks(topic.assignedTasks(groupEpoch, 0, 1))
                    .build())
                .withMember(streamsGroupMemberBuilderWithDefaults(memberId2, instanceId2)
                    .setMemberEpoch(LEAVE_GROUP_STATIC_MEMBER_EPOCH)
                    .setPreviousMemberEpoch(groupEpoch - 1)
                    .setAssignedTasks(topic.assignedTasks(groupEpoch, 2, 3))
                    .build())
                .withTargetAssignment(memberId1, topic.targetAssignment(0, 1))
                .withTargetAssignment(memberId2, topic.targetAssignment(2, 3))
                .withTargetAssignmentEpoch(groupEpoch)
                .withTopology(StreamsTopology.fromHeartbeatRequest(topic.topology()))
                .withValidatedTopologyEpoch(0)
                .withMetadataHash(topic.metadataHash())
                .withLastAssignmentConfigs(AssignmentConfigsImpl.DEFAULT))
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_CONFIG, GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_DEFAULT)
            .build();

        assertEquals(
            Map.of(instanceId1, memberId1, instanceId2, memberId2),
            context.groupMetadataManager.streamsGroup(groupId).staticMembers()
        );

        // Member 1 rejoins with its own member id and the released instance id 2. The released
        // instance id may only be taken by a new member id.
        InvalidRequestException e = assertThrows(InvalidRequestException.class, () -> context.streamsGroupHeartbeat(
            staticJoinHeartbeat(groupId, memberId1, instanceId2, topic)
        ));
        assertEquals(String.format("Member %s with instance id %s cannot join the group because the member id is " +
            "already used by a static member with instance id %s.", memberId1, instanceId2, instanceId1), e.getMessage());

        assertEquals(
            Map.of(instanceId1, memberId1, instanceId2, memberId2),
            context.groupMetadataManager.streamsGroup(groupId).staticMembers()
        );
    }

    @Test
    public void testStaticMemberCannotRejoinWithUnreleasedInstanceId() {
        int groupEpoch = DEFAULT_GROUP_EPOCH;

        String groupId = "fooup";
        String memberId1 = Uuid.randomUuid().toString();
        String memberId2 = Uuid.randomUuid().toString();
        String instanceId1 = "instance-1";
        String instanceId2 = "instance-2";

        StreamsTopicFixture topic = streamsTopicFixture("subtopology1", "foo", 4);

        // Streams group with two active static members.
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroupTaskAssignors(List.of(new MockTaskAssignor("sticky")))
            .withMetadataImage(topic.metadataImage())
            .withStreamsGroup(new StreamsGroupBuilder(groupId, groupEpoch)
                .withMember(streamsGroupMemberBuilderWithDefaults(memberId1, instanceId1)
                    .setMemberEpoch(groupEpoch)
                    .setPreviousMemberEpoch(groupEpoch - 1)
                    .setAssignedTasks(topic.assignedTasks(groupEpoch, 0, 1))
                    .build())
                .withMember(streamsGroupMemberBuilderWithDefaults(memberId2, instanceId2)
                    .setMemberEpoch(groupEpoch)
                    .setPreviousMemberEpoch(groupEpoch - 1)
                    .setAssignedTasks(topic.assignedTasks(groupEpoch, 2, 3))
                    .build())
                .withTargetAssignment(memberId1, topic.targetAssignment(0, 1))
                .withTargetAssignment(memberId2, topic.targetAssignment(2, 3))
                .withTargetAssignmentEpoch(groupEpoch)
                .withTopology(StreamsTopology.fromHeartbeatRequest(topic.topology()))
                .withValidatedTopologyEpoch(0)
                .withMetadataHash(topic.metadataHash())
                .withLastAssignmentConfigs(AssignmentConfigsImpl.DEFAULT))
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_CONFIG, GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_DEFAULT)
            .build();

        assertEquals(
            Map.of(instanceId1, memberId1, instanceId2, memberId2),
            context.groupMetadataManager.streamsGroup(groupId).staticMembers()
        );

        // Member 1 rejoins with its own member id and instance id 2, which is owned by an active
        // member. The join is rejected because member 1 changes its instance id, before the
        // ownership of the instance id is even considered.
        InvalidRequestException e = assertThrows(InvalidRequestException.class, () -> context.streamsGroupHeartbeat(
            staticJoinHeartbeat(groupId, memberId1, instanceId2, topic)
        ));
        assertEquals(String.format("Member %s with instance id %s cannot join the group because the member id is " +
            "already used by a static member with instance id %s.", memberId1, instanceId2, instanceId1), e.getMessage());

        assertEquals(
            Map.of(instanceId1, memberId1, instanceId2, memberId2),
            context.groupMetadataManager.streamsGroup(groupId).staticMembers()
        );
    }

    @Test
    public void testDynamicMemberCannotRejoinWithReleasedInstanceId() {
        int groupEpoch = DEFAULT_GROUP_EPOCH;

        String groupId = "fooup";
        String memberId1 = Uuid.randomUuid().toString();
        String memberId2 = Uuid.randomUuid().toString();
        String instanceId2 = "instance-2";

        StreamsTopicFixture topic = streamsTopicFixture("subtopology1", "foo", 4);

        // Streams group with a dynamic member and a static member. The static member has left
        // the group and released instance id 2.
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroupTaskAssignors(List.of(new MockTaskAssignor("sticky")))
            .withMetadataImage(topic.metadataImage())
            .withStreamsGroup(new StreamsGroupBuilder(groupId, groupEpoch)
                .withMember(streamsGroupMemberBuilderWithDefaults(memberId1)
                    .setMemberEpoch(groupEpoch)
                    .setPreviousMemberEpoch(groupEpoch - 1)
                    .setAssignedTasks(topic.assignedTasks(groupEpoch, 0, 1))
                    .build())
                .withMember(streamsGroupMemberBuilderWithDefaults(memberId2, instanceId2)
                    .setMemberEpoch(LEAVE_GROUP_STATIC_MEMBER_EPOCH)
                    .setPreviousMemberEpoch(groupEpoch - 1)
                    .setAssignedTasks(topic.assignedTasks(groupEpoch, 2, 3))
                    .build())
                .withTargetAssignment(memberId1, topic.targetAssignment(0, 1))
                .withTargetAssignment(memberId2, topic.targetAssignment(2, 3))
                .withTargetAssignmentEpoch(groupEpoch)
                .withTopology(StreamsTopology.fromHeartbeatRequest(topic.topology()))
                .withValidatedTopologyEpoch(0)
                .withMetadataHash(topic.metadataHash())
                .withLastAssignmentConfigs(AssignmentConfigsImpl.DEFAULT))
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_CONFIG, GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_DEFAULT)
            .build();

        // Member 1 rejoins with its own member id and the released instance id 2. The released
        // instance id may only be taken by a new member id.
        InvalidRequestException e = assertThrows(InvalidRequestException.class, () -> context.streamsGroupHeartbeat(
            staticJoinHeartbeat(groupId, memberId1, instanceId2, topic)
        ));
        assertEquals(String.format("Member %s with instance id %s cannot join the group because the member id is " +
            "already used by a dynamic member.", memberId1, instanceId2), e.getMessage());

        assertEquals(
            Map.of(instanceId2, memberId2),
            context.groupMetadataManager.streamsGroup(groupId).staticMembers()
        );
    }

    @Test
    public void testDynamicMemberCannotRejoinWithUnreleasedInstanceId() {
        int groupEpoch = DEFAULT_GROUP_EPOCH;

        String groupId = "fooup";
        String memberId1 = Uuid.randomUuid().toString();
        String memberId2 = Uuid.randomUuid().toString();
        String instanceId2 = "instance-2";

        StreamsTopicFixture topic = streamsTopicFixture("subtopology1", "foo", 4);

        // Streams group with a dynamic member and an active static member using instance id 2.
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroupTaskAssignors(List.of(new MockTaskAssignor("sticky")))
            .withMetadataImage(topic.metadataImage())
            .withStreamsGroup(new StreamsGroupBuilder(groupId, groupEpoch)
                .withMember(streamsGroupMemberBuilderWithDefaults(memberId1)
                    .setMemberEpoch(groupEpoch)
                    .setPreviousMemberEpoch(groupEpoch - 1)
                    .setAssignedTasks(topic.assignedTasks(groupEpoch, 0, 1))
                    .build())
                .withMember(streamsGroupMemberBuilderWithDefaults(memberId2, instanceId2)
                    .setMemberEpoch(groupEpoch)
                    .setPreviousMemberEpoch(groupEpoch - 1)
                    .setAssignedTasks(topic.assignedTasks(groupEpoch, 2, 3))
                    .build())
                .withTargetAssignment(memberId1, topic.targetAssignment(0, 1))
                .withTargetAssignment(memberId2, topic.targetAssignment(2, 3))
                .withTargetAssignmentEpoch(groupEpoch)
                .withTopology(StreamsTopology.fromHeartbeatRequest(topic.topology()))
                .withValidatedTopologyEpoch(0)
                .withMetadataHash(topic.metadataHash())
                .withLastAssignmentConfigs(AssignmentConfigsImpl.DEFAULT))
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_CONFIG, GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_DEFAULT)
            .build();

        // Member 1 rejoins with its own member id and instance id 2, which is owned by an active
        // member. The join is rejected because member 1 changes its instance id, before the
        // ownership of the instance id is even considered.
        InvalidRequestException e = assertThrows(InvalidRequestException.class, () -> context.streamsGroupHeartbeat(
            staticJoinHeartbeat(groupId, memberId1, instanceId2, topic)
        ));
        assertEquals(String.format("Member %s with instance id %s cannot join the group because the member id is " +
            "already used by a dynamic member.", memberId1, instanceId2), e.getMessage());

        assertEquals(
            Map.of(instanceId2, memberId2),
            context.groupMetadataManager.streamsGroup(groupId).staticMembers()
        );
    }

    @Test
    public void testStaticMemberRejoinsWithSameMemberIdWhileActive() {
        int groupEpoch = DEFAULT_GROUP_EPOCH;

        String groupId = "fooup";
        String memberId = Uuid.randomUuid().toString();
        String instanceId = "instance-1";

        StreamsTopicFixture topic = streamsTopicFixture("subtopology1", "foo", 4);
        TasksTuple targetAssignment = topic.targetAssignment(0, 1, 2, 3);
        TasksTupleWithEpochs assignedTasks = topic.assignedTasks(groupEpoch, 0, 1, 2, 3);

        // Streams group with one active static member.
        StreamsGroupMember activeMember = streamsGroupMemberBuilderWithDefaults(memberId, instanceId)
            .setMemberEpoch(groupEpoch)
            .setPreviousMemberEpoch(groupEpoch - 1)
            .setAssignedTasks(assignedTasks)
            .build();

        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroupTaskAssignors(List.of(new MockTaskAssignor("sticky")))
            .withMetadataImage(topic.metadataImage())
            .withStreamsGroup(new StreamsGroupBuilder(groupId, groupEpoch)
                .withMember(activeMember)
                .withTargetAssignment(memberId, targetAssignment)
                .withTargetAssignmentEpoch(groupEpoch)
                .withTopology(StreamsTopology.fromHeartbeatRequest(topic.topology()))
                .withValidatedTopologyEpoch(0)
                .withMetadataHash(topic.metadataHash())
                .withLastAssignmentConfigs(AssignmentConfigsImpl.DEFAULT))
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_CONFIG, GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_DEFAULT)
            .build();

        // The member joins again with the same member id and instance id while it is still
        // active, e.g. because the response to its join was lost or because it was fenced.
        // Like a dynamic member, it is not fenced by its own instance id and gets its current
        // state back.
        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result = context.streamsGroupHeartbeat(
            staticJoinHeartbeat(groupId, memberId, instanceId, topic)
        );

        assertEquals(memberId, result.response().data().memberId());
        assertEquals(groupEpoch, result.response().data().memberEpoch());

        // Nothing changed, so nothing is written.
        assertRecordsEquals(List.of(), result.records());

        // The member keeps its epoch and its assignment.
        StreamsGroupMember member = context.groupMetadataManager.streamsGroup(groupId).getMemberOrThrow(memberId);
        assertEquals(groupEpoch, member.memberEpoch());
        assertEquals(assignedTasks, member.assignedTasks());

        assertEquals(
            Map.of(instanceId, memberId),
            context.groupMetadataManager.streamsGroup(groupId).staticMembers()
        );
    }

    @Test
    public void testStaticMemberLeaveWithMismatchedMemberIdThrowsFencedInstanceIdInStreamsGroup() {
        String groupId = "fooup";
        String memberId = Uuid.randomUuid().toString();
        String differentMemberId = Uuid.randomUuid().toString();
        String instanceId = Uuid.randomUuid().toString();

        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroup(new StreamsGroupBuilder(groupId, 10)
                .withMember(streamsGroupMemberBuilderWithDefaults(memberId, instanceId)
                    .setMemberEpoch(10)
                    .setPreviousMemberEpoch(9)
                    .build())
                .withTargetAssignmentEpoch(10)
            )
            .build();

        assertThrows(FencedInstanceIdException.class, () ->
            context.streamsGroupHeartbeat(
                staticHeartbeat(groupId, differentMemberId, instanceId, LEAVE_GROUP_STATIC_MEMBER_EPOCH)
            )
        );
    }

    @Test
    public void testUnknownStaticMemberHeartbeatWithPositiveEpochThrowsUnknownMemberIdInStreamsGroup() {
        String groupId = "fooup";
        String memberId = Uuid.randomUuid().toString();
        String instanceId = Uuid.randomUuid().toString();
        String unknownInstanceId = Uuid.randomUuid().toString();
        String unknownMemberId = Uuid.randomUuid().toString();

        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroup(new StreamsGroupBuilder(groupId, 10)
                .withMember(streamsGroupMemberBuilderWithDefaults(memberId, instanceId)
                    .setMemberEpoch(10)
                    .setPreviousMemberEpoch(9)
                    .build())
                .withTargetAssignmentEpoch(10)
            )
            .build();

        UnknownMemberIdException e = assertThrows(UnknownMemberIdException.class, () ->
            context.streamsGroupHeartbeat(staticHeartbeat(groupId, unknownMemberId, unknownInstanceId, 1))
        );
        assertEquals(String.format("Instance id %s is unknown.", unknownInstanceId), e.getMessage());
    }

    @ParameterizedTest
    @MethodSource("ownedActiveTasksAtPreviousEpochCases")
    public void testStreamsStaticMemberHeartbeatWithPreviousEpochAndOwnedActiveTasks(
        List<Integer> requestAssignedTaskIds, Class<? extends Exception> expectedException
    ) {
        Integer[] givenAssignedTasksIds = new Integer[]{0, 1, 2, 3};

        verifyStreamsStaticMemberHeartbeatWithOwnedActiveTasksAtPreviousEpoch(
            givenAssignedTasksIds,
            requestAssignedTaskIds,
            expectedException
        );
    }

    private static Stream<Arguments> ownedActiveTasksAtPreviousEpochCases() {
        return Stream.of(
            Arguments.of(List.of(0, 1, 2), null), // Subset Owned Active Tasks
            Arguments.of(List.of(0, 1, 2, 3), null), // Exact Owned Active Tasks
            Arguments.of(List.of(0, 1, 2, 3, 4), FencedMemberEpochException.class) // Non Subset active tasks
        );
    }

    private void verifyStreamsStaticMemberHeartbeatWithOwnedActiveTasksAtPreviousEpoch(
        Integer[] givenTaskIds,
        List<Integer> requestAssignedTaskIds,
        Class<? extends Exception> expectedException) {
        int groupEpoch = 10;
        int partitionSize = 5;
        int currentMemberEpoch = 10;
        int previousMemberEpoch = 9;
        int requestMemberEpoch = 9;

        String groupId = "fooup";
        String memberId = Uuid.randomUuid().toString();
        String instanceId = Uuid.randomUuid().toString();

        StreamsTopicFixture topic = streamsTopicFixture("subtopology1", "foo", partitionSize);
        TasksTupleWithEpochs givenAssignedTask = topic.assignedTasks(groupEpoch, givenTaskIds);

        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroupTaskAssignors(List.of(new MockTaskAssignor("sticky")))
            .withMetadataImage(topic.metadataImage())
            .withStreamsGroup(new StreamsGroupBuilder(groupId, groupEpoch)
                .withMember(streamsGroupMemberBuilderWithDefaults(memberId, instanceId)
                    .setMemberEpoch(currentMemberEpoch)
                    .setPreviousMemberEpoch(previousMemberEpoch)
                    .setAssignedTasks(givenAssignedTask)
                    .setTasksPendingRevocation(TasksTupleWithEpochs.EMPTY)
                    .build())
                .withTargetAssignment(memberId, topic.targetAssignment(givenTaskIds))
                .withTargetAssignmentEpoch(groupEpoch)
                .withTopology(StreamsTopology.fromHeartbeatRequest(topic.topology()))
                .withValidatedTopologyEpoch(0)
                .withMetadataHash(topic.metadataHash())
                .withLastAssignmentConfigs(AssignmentConfigsImpl.DEFAULT))
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_CONFIG, GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_DEFAULT)
            .build();
        
        StreamsGroupHeartbeatRequestData requestData = staticHeartbeat(groupId, memberId, instanceId, requestMemberEpoch)
            .setProcessId("process-id")
            .setRebalanceTimeoutMs(1500)
            .setTopology(topic.topology())
            .setActiveTasks(topic.requestTasks(requestAssignedTaskIds))
            .setStandbyTasks(List.of())
            .setWarmupTasks(List.of());

        if (expectedException != null) {
            assertThrows(expectedException, () -> context.streamsGroupHeartbeat(requestData));
        } else {
            assertDoesNotThrow(() -> context.streamsGroupHeartbeat(requestData));
        }
    }

    @Test
    public void testStreamsStaticMemberTemporaryLeaveSessionTimeoutExpiration() {
        String groupId = "fooup";
        String memberId = Uuid.randomUuid().toString();
        String instanceId = Uuid.randomUuid().toString();

        StreamsTopicFixture topic = streamsTopicFixture("subtopology1", "foo", 4);
        MockTaskAssignor assignor = new MockTaskAssignor("sticky");
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroupTaskAssignors(List.of(assignor))
            .withMetadataImage(topic.metadataImage())
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_CONFIG, 0)
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, false)
            .build();

        assignor.prepareGroupAssignment(Map.of(memberId, topic.targetAssignment(0, 1, 2, 3)));

        // static member joins (session timeout should be scheduled)
        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> firstJoinResult = context.streamsGroupHeartbeat(
            staticJoinHeartbeat(groupId, memberId, instanceId, topic).setRebalanceTimeoutMs(90000)
        );

        // member epoch should be bumped up.
        // session timeout should be 45000ms.
        assertEquals(2, firstJoinResult.response().data().memberEpoch());
        context.assertSessionTimeout(groupId, memberId, 45000);

        // static member leaves temporarily.
        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> temporaryLeaveResult = context.streamsGroupHeartbeat(
            staticHeartbeat(groupId, memberId, instanceId, LEAVE_GROUP_STATIC_MEMBER_EPOCH)
        );

        // member epoch should be -2.
        // session timeout still 45000ms.
        assertResponseEquals(
            new StreamsGroupHeartbeatResponseData()
                .setMemberId(memberId)
                .setMemberEpoch(LEAVE_GROUP_STATIC_MEMBER_EPOCH)
                .setStatus(List.of()), 
            temporaryLeaveResult.response().data()
        );
        context.assertSessionTimeout(groupId, memberId, 45000);

        // no rejoin, session timeout expires.
        List<MockCoordinatorTimer.ExpiredTimeout<CoordinatorRecord>> timeouts = context.sleep(45000 + 1);

        List<CoordinatorRecord> expectedRecords = List.of(
            StreamsCoordinatorRecordHelpers.newStreamsGroupCurrentAssignmentTombstoneRecord(groupId, memberId),
            StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentTombstoneRecord(groupId, memberId),
            StreamsCoordinatorRecordHelpers.newStreamsGroupMemberTombstoneRecord(groupId, memberId),
            StreamsCoordinatorRecordHelpers.newStreamsGroupMetadataRecord(groupId, 3, topic.metadataHash(), 0, AssignmentConfigsImpl.DEFAULT, -1, -1),
            StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentMetadataRecord(groupId, 3, 0L)
        );
        assertEquals(
            List.of(new MockCoordinatorTimer.ExpiredTimeout<>(
                groupSessionTimeoutKey(groupId, memberId),
                new CoordinatorResult<>(expectedRecords)
            )),
            timeouts
        );
        context.assertNoSessionTimeout(groupId, memberId);
        context.assertNoRebalanceTimeout(groupId, memberId);
    }

    @Test
    public void testStaticMemberJoinEmptyStreamsGroupRegistersStaticMember1() {
        String groupId = "fooup";
        String memberId = Uuid.randomUuid().toString();
        String instanceId = Uuid.randomUuid().toString();

        StreamsGroupHeartbeatRequestData.Topology topology = new StreamsGroupHeartbeatRequestData.Topology().setSubtopologies(List.of());
        MockTaskAssignor assignor = new MockTaskAssignor("sticky");
        assignor.prepareGroupAssignment(Map.of(memberId, TasksTuple.EMPTY));

        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withMetadataImage(new MetadataImageBuilder().buildCoordinatorMetadataImage())
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_CONFIG, 0)
            .withStreamsGroupTaskAssignors(List.of(assignor))
            .build();

        // There is no group at all.
        assertThrows(GroupIdNotFoundException.class, () ->
            context.groupMetadataManager.streamsGroup(groupId)
        );

        context.streamsGroupHeartbeat(
            staticHeartbeat(groupId, memberId, instanceId, JOIN_GROUP_MEMBER_EPOCH)
                .setProcessId(DEFAULT_PROCESS_ID)
                .setRebalanceTimeoutMs(1500)
                .setTopology(topology)
                .setActiveTasks(List.of())
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of())
        );

        StreamsGroup group = context.groupMetadataManager.streamsGroup(groupId);
        assertEquals(memberId, group.staticMember(instanceId).memberId());
        assertEquals(Optional.of(instanceId), group.getMemberOrThrow(memberId).instanceId());
    }

    @ParameterizedTest
    @MethodSource("userEndpointTestCases")
    public void testStaticMemberRejoinUpdatesUserEndpointInformationEpoch(
        StreamsGroupHeartbeatRequestData.Endpoint firstUserEndpoint,
        int firstExpectedUserEndpointEpoch,
        List<StreamsGroupHeartbeatResponseData.EndpointToPartitions> firstExpectedPartitionsByUserEndpoint,
        StreamsGroupMemberMetadataValue.Endpoint firstExpectedUserEndpointMetadata,

        StreamsGroupHeartbeatRequestData.Endpoint secondUserEndpoint,
        int secondExpectedUserEndpointEpoch,
        List<StreamsGroupHeartbeatResponseData.EndpointToPartitions> secondExpectedPartitionsByUserEndpoint,
        StreamsGroupMemberMetadataValue.Endpoint secondExpectedUserEndpointMetadata
    ) {
        int memberEpoch = DEFAULT_MEMBER_EPOCH;
        int groupEpoch = DEFAULT_GROUP_EPOCH;
        int bumpedEpoch = memberEpoch + 1;

        String groupId = "fooup";
        String instanceId = Uuid.randomUuid().toString();
        String oldMemberId = "old-member-id";
        String rejoinMemberId = "new-member-id";

        StreamsTopicFixture topic = streamsTopicFixture("subtopology1", "foo", 3);
        TasksTuple targetAssignment = topic.targetAssignment(0, 1, 2);


        MockTaskAssignor assignor = new MockTaskAssignor("sticky");
        assignor.prepareGroupAssignment(Map.of(oldMemberId, topic.targetAssignment(0, 1, 2)));

        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroupTaskAssignors(List.of(assignor))
            .withMetadataImage(topic.metadataImage())
            .withStreamsGroup(new StreamsGroupBuilder(groupId, groupEpoch)
                .withTargetAssignmentEpoch(groupEpoch)
                .withTopology(StreamsTopology.fromHeartbeatRequest(topic.topology()))
                .withValidatedTopologyEpoch(0)
                .withMetadataHash(topic.metadataHash())
                .withTargetAssignment(oldMemberId, targetAssignment)
                .withLastAssignmentConfigs(AssignmentConfigsImpl.DEFAULT))
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_CONFIG, 0)
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, false)
            .build();
        
        assertEquals(0, context.groupMetadataManager.streamsGroup(groupId).endpointInformationEpoch());

        // First Join -> First Input
        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result = context.streamsGroupHeartbeat(
            staticJoinHeartbeat(groupId, oldMemberId, instanceId, topic)
                .setUserEndpoint(firstUserEndpoint) // first input
        );

        // First Check
        assertResponseEquals(
            new StreamsGroupHeartbeatResponseData()
                .setMemberId(oldMemberId)
                .setMemberEpoch(bumpedEpoch)
                .setHeartbeatIntervalMs(5000)
                .setTaskOffsetIntervalMs(60000)
                .setAcceptableRecoveryLag(10000)
                .setActiveTasks(topic.responseTasks(0, 1, 2))
                .setWarmupTasks(List.of())
                .setStandbyTasks(List.of())
                .setEndpointInformationEpoch(firstExpectedUserEndpointEpoch) // first endpoint epoch
                .setPartitionsByUserEndpoint(firstExpectedPartitionsByUserEndpoint), // first partitions by user endpoint
            result.response().data()
        );

        if (firstExpectedUserEndpointMetadata != null) {
            assertEquals(firstExpectedUserEndpointMetadata, context.groupMetadataManager.streamsGroup(groupId).getMemberOrThrow(oldMemberId).userEndpoint().get());
        } else {
            assertTrue(context.groupMetadataManager.streamsGroup(groupId).getMemberOrThrow(oldMemberId).userEndpoint().isEmpty());
        }
        assertEquals(firstExpectedUserEndpointEpoch, context.groupMetadataManager.streamsGroup(groupId).endpointInformationEpoch());

        // static member leaves with epoch -2.
        context.streamsGroupHeartbeat(
            staticHeartbeat(groupId, oldMemberId, instanceId, StreamsGroupHeartbeatRequest.LEAVE_GROUP_STATIC_MEMBER_EPOCH)
        );

        // static member rejoins.
        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> rejoinResult = context.streamsGroupHeartbeat(
            staticJoinHeartbeat(groupId, rejoinMemberId, instanceId, topic)
                .setUserEndpoint(secondUserEndpoint)
        );

        assertResponseEquals(
            new StreamsGroupHeartbeatResponseData()
                .setMemberId(rejoinMemberId)
                .setMemberEpoch(bumpedEpoch)
                .setHeartbeatIntervalMs(5000)
                .setTaskOffsetIntervalMs(60000)
                .setAcceptableRecoveryLag(10000)
                .setActiveTasks(topic.responseTasks(0, 1, 2))
                .setWarmupTasks(List.of())
                .setStandbyTasks(List.of())
                .setEndpointInformationEpoch(secondExpectedUserEndpointEpoch)
                .setPartitionsByUserEndpoint(secondExpectedPartitionsByUserEndpoint),
            rejoinResult.response().data()
        );

        if (secondExpectedUserEndpointMetadata != null) {
            assertEquals(secondExpectedUserEndpointMetadata, context.groupMetadataManager.streamsGroup(groupId).getMemberOrThrow(rejoinMemberId).userEndpoint().get());
        } else {
            assertTrue(context.groupMetadataManager.streamsGroup(groupId).getMemberOrThrow(rejoinMemberId).userEndpoint().isEmpty());
        }
        assertEquals(secondExpectedUserEndpointEpoch, context.groupMetadataManager.streamsGroup(groupId).endpointInformationEpoch());
    }

    private static Stream<Arguments> userEndpointTestCases() {
        return Stream.of(
            Arguments.of(
                null, // firstInput
                0, // first endpoint Epoch
                null, // first partitionsByUserEndpoint 
                null, // first group metadata userEndpoint
                userEndpoint("bar.com", 8080), // second input
                1, // second endpoint epoch
                buildEndpoints("bar.com", 8080, "foo", List.of(0, 1, 2)), // second partitionsByUserEndpoint
                userEndpointForMetadata("bar.com", 8080)
            ),
            Arguments.of(
                null, // firstInput
                0, // first endpoint Epoch
                null, // first partitionsByUserEndpoint 
                null, // first group metadata userEndpoint
                null, // second input
                0, // second endpoint epoch
                null, // second partitionsByUserEndpoint
                null
            ),
            Arguments.of(
                userEndpoint("foo.com", 8080), // firstInput
                1, // first endpoint Epoch
                buildEndpoints("foo.com", 8080, "foo", List.of(0, 1, 2)), // first partitionsByUserEndpoint 
                userEndpointForMetadata("foo.com", 8080), // first group metadata userEndpoint
                null, // second input
                2, // second endpoint epoch
                List.of(), // second partitionsByUserEndpoint
                null
            ),
            Arguments.of(
                userEndpoint("foo.com", 8080), // firstInput
                1, // first endpoint Epoch
                buildEndpoints("foo.com", 8080, "foo", List.of(0, 1, 2)), // first partitionsByUserEndpoint 
                userEndpointForMetadata("foo.com", 8080), // first group metadata userEndpoint
                userEndpoint("foo.com", 8080), // second input
                1, // second endpoint epoch
                buildEndpoints("foo.com", 8080, "foo", List.of(0, 1, 2)), // second partitionsByUserEndpoint
                userEndpointForMetadata("foo.com", 8080)
            ),
            Arguments.of(
                userEndpoint("foo.com", 8080), // firstInput
                1, // first endpoint Epoch
                buildEndpoints("foo.com", 8080, "foo", List.of(0, 1, 2)), // first partitionsByUserEndpoint 
                userEndpointForMetadata("foo.com", 8080), // first group metadata userEndpoint
                userEndpoint("bar.com", 8080), // second input
                2, // second endpoint epoch
                buildEndpoints("bar.com", 8080, "foo", List.of(0, 1, 2)), // second partitionsByUserEndpoint
                userEndpointForMetadata("bar.com", 8080)
            )
        );
    }

    private static StreamsGroupHeartbeatRequestData.Endpoint userEndpoint(String host, int port) {
        return new StreamsGroupHeartbeatRequestData.Endpoint()
            .setHost(host)
            .setPort(port);
    }

    private static List<StreamsGroupHeartbeatResponseData.EndpointToPartitions> buildEndpoints(String host, int port, String topic, List<Integer> partitions) {
        List<StreamsGroupHeartbeatResponseData.EndpointToPartitions> endpoints = new ArrayList<>();
        endpoints.add(new StreamsGroupHeartbeatResponseData.EndpointToPartitions()
            .setUserEndpoint(new StreamsGroupHeartbeatResponseData.Endpoint()
                .setHost(host)
                .setPort(port))
            .setActivePartitions(List.of(topicPartition(topic, partitions))));
        return endpoints;
    }

    private static StreamsGroupMemberMetadataValue.Endpoint userEndpointForMetadata(String host, int port) {
        return new StreamsGroupMemberMetadataValue.Endpoint().setHost(host).setPort(port);
    }

    private static StreamsGroupHeartbeatResponseData.TopicPartition topicPartition(String topic, List<Integer> partitions) {
        return new StreamsGroupHeartbeatResponseData.TopicPartition().setTopic(topic).setPartitions(partitions);
    }

    @Test
    public void testRefinementOnUninvolvedMemberHeartbeatBumpsEpochAndMovesTask() {
        String groupId = "fooup";
        String memberA = Uuid.randomUuid().toString();
        String memberB = Uuid.randomUuid().toString();
        String memberS = Uuid.randomUuid().toString();
        GroupMetadataManagerTestContext context =
            contextAfterRefinementOnUninvolvedMemberHeartbeat(groupId, memberA, memberB, memberS);
        StreamsGroup group = context.groupMetadataManager.streamsGroup(groupId);

        // memberB must be told to release 0_2.
        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> resultB = context.streamsGroupHeartbeat(
            refinementHeartbeat(groupId, memberB, INSTANCE_B, 11, "process-b", List.of(0, 1, 2), List.of()));
        assertEquals(mkResponseTasks(SUBTOPOLOGY_1, 0, 1), resultB.response().data().activeTasks());
        context.streamsGroupHeartbeat(refinementHeartbeat(
            groupId, memberB, INSTANCE_B, resultB.response().data().memberEpoch(), "process-b", List.of(0, 1), List.of()));

        // Once memberB released 0_2, memberS must be told to take it over.
        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> resultS = context.streamsGroupHeartbeat(
            refinementHeartbeat(groupId, memberS, INSTANCE_S, 11, "process-s", List.of(), List.of(2)));
        assertEquals(mkResponseTasks(SUBTOPOLOGY_1, 2), resultS.response().data().activeTasks());

        assertEquals(12, group.groupEpoch());
        assertEquals(StreamsGroup.StreamsGroupState.STABLE, group.state());
        assertTrue(mkTasksTuple(TaskRole.ACTIVE, TaskAssignmentTestUtil.mkTasks(SUBTOPOLOGY_1, 2))
            .sameTasks(group.getMemberOrThrow(memberS).assignedTasks()));
    }

    @Test
    public void testStaticMemberBounceAfterRefinementOnUninvolvedMemberHeartbeat() {
        String groupId = "fooup";
        String memberA = Uuid.randomUuid().toString();
        String memberB = Uuid.randomUuid().toString();
        String memberS = Uuid.randomUuid().toString();
        String rejoinedMemberS = Uuid.randomUuid().toString();
        GroupMetadataManagerTestContext context =
            contextAfterRefinementOnUninvolvedMemberHeartbeat(groupId, memberA, memberB, memberS);
        StreamsGroup group = context.groupMetadataManager.streamsGroup(groupId);

        // memberS, which gains 0_2, bounces before memberB or memberS heartbeat again, and rejoins under a new member
        // ID.
        context.streamsGroupHeartbeat(staticHeartbeat(groupId, memberS, INSTANCE_S, LEAVE_GROUP_STATIC_MEMBER_EPOCH));
        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> rejoinResult = context.streamsGroupHeartbeat(
            staticJoinHeartbeat(groupId, rejoinedMemberS, INSTANCE_S, "process-s"));
        int rejoinedMemberEpoch = rejoinResult.response().data().memberEpoch();

        // memberB must be told to release 0_2, which the rejoined memberS waits for.
        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> resultB = context.streamsGroupHeartbeat(
            refinementHeartbeat(groupId, memberB, INSTANCE_B, 11, "process-b", List.of(0, 1, 2), List.of()));
        assertEquals(mkResponseTasks(SUBTOPOLOGY_1, 0, 1), resultB.response().data().activeTasks());

        context.streamsGroupHeartbeat(refinementHeartbeat(
            groupId, memberB, INSTANCE_B, resultB.response().data().memberEpoch(), "process-b", List.of(0, 1), List.of()));
        context.streamsGroupHeartbeat(refinementHeartbeat(
            groupId, rejoinedMemberS, INSTANCE_S, rejoinedMemberEpoch, "process-s", List.of(), List.of()));

        assertEquals(StreamsGroup.StreamsGroupState.STABLE, group.state());
        assertTrue(mkTasksTuple(TaskRole.ACTIVE, TaskAssignmentTestUtil.mkTasks(SUBTOPOLOGY_1, 2))
            .sameTasks(group.getMemberOrThrow(rejoinedMemberS).assignedTasks()));
    }

    @Test
    public void testStaticMemberLosingTaskBouncesAfterRefinementOnUninvolvedMemberHeartbeat() {
        String groupId = "fooup";
        String memberA = Uuid.randomUuid().toString();
        String memberB = Uuid.randomUuid().toString();
        String memberS = Uuid.randomUuid().toString();
        String rejoinedMemberB = Uuid.randomUuid().toString();
        GroupMetadataManagerTestContext context =
            contextAfterRefinementOnUninvolvedMemberHeartbeat(groupId, memberA, memberB, memberS);
        StreamsGroup group = context.groupMetadataManager.streamsGroup(groupId);

        // memberB, which loses 0_2, bounces before memberB or memberS heartbeat again, and rejoins under a new member
        // ID. It comes back without 0_2, which leaves the task without an active task until memberS takes it over.
        context.streamsGroupHeartbeat(staticHeartbeat(groupId, memberB, INSTANCE_B, LEAVE_GROUP_STATIC_MEMBER_EPOCH));
        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> rejoinResult = context.streamsGroupHeartbeat(
            staticJoinHeartbeat(groupId, rejoinedMemberB, INSTANCE_B, "process-b"));
        assertEquals(mkResponseTasks(SUBTOPOLOGY_1, 0, 1), rejoinResult.response().data().activeTasks());

        // memberS must be told to take over 0_2.
        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> resultS = context.streamsGroupHeartbeat(
            refinementHeartbeat(groupId, memberS, INSTANCE_S, 11, "process-s", List.of(), List.of(2)));
        assertEquals(mkResponseTasks(SUBTOPOLOGY_1, 2), resultS.response().data().activeTasks());
        assertTrue(mkTasksTuple(TaskRole.ACTIVE, TaskAssignmentTestUtil.mkTasks(SUBTOPOLOGY_1, 2))
            .sameTasks(group.getMemberOrThrow(memberS).assignedTasks()));
    }

    /**
     * A streams group at epoch 11 that moves 0_2 from the static memberB to the static memberS, after the first heartbeat
     * on the settled group -- one of memberA, which is not involved with 0_2 -- derived the grant of 0_2 to memberS.
     */
    private static GroupMetadataManagerTestContext contextAfterRefinementOnUninvolvedMemberHeartbeat(
        String groupId,
        String memberA,
        String memberB,
        String memberS
    ) {
        String fooTopicName = "foo";
        String changelogTopicName = "changelog";
        Topology topology = new Topology().setSubtopologies(List.of(
            new Subtopology()
                .setSubtopologyId(SUBTOPOLOGY_1)
                .setSourceTopics(List.of(fooTopicName))
                .setStateChangelogTopics(List.of(new TopicInfo().setName(changelogTopicName)))
        ));
        CoordinatorMetadataImage metadataImage = new MetadataImageBuilder()
            .addTopic(Uuid.randomUuid(), fooTopicName, 4)
            .addTopic(Uuid.randomUuid(), changelogTopicName, 4)
            .buildCoordinatorMetadataImage();
        long metadataHash = computeGroupHash(Map.of(
            fooTopicName, computeTopicHash(fooTopicName, metadataImage),
            changelogTopicName, computeTopicHash(changelogTopicName, metadataImage)
        ));

        // memberS warms 0_2 up while memberB keeps running it. memberA has not reconciled to epoch 11 yet, so the
        // group is RECONCILING.
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroupTaskAssignors(List.of(new MockTaskAssignor("sticky")))
            .withStreamsGroupAssignmentRefiner(new AssignmentRefinerImpl())
            .withMetadataImage(metadataImage)
            .withStreamsGroup(new StreamsGroupBuilder(groupId, 11)
                .withMember(streamsGroupMemberBuilderWithDefaults(memberA)
                    .setMemberEpoch(10)
                    .setPreviousMemberEpoch(10)
                    .setProcessId("process-a")
                    .setAssignedTasks(mkTasksTupleWithCommonEpoch(TaskRole.ACTIVE, 10,
                        TaskAssignmentTestUtil.mkTasks(SUBTOPOLOGY_1, 3)))
                    .build())
                .withMember(streamsGroupMemberBuilderWithDefaults(memberB, INSTANCE_B)
                    .setMemberEpoch(11)
                    .setPreviousMemberEpoch(10)
                    .setProcessId("process-b")
                    .setAssignedTasks(mkTasksTupleWithCommonEpoch(TaskRole.ACTIVE, 11,
                        TaskAssignmentTestUtil.mkTasks(SUBTOPOLOGY_1, 0, 1, 2)))
                    .build())
                .withMember(streamsGroupMemberBuilderWithDefaults(memberS, INSTANCE_S)
                    .setMemberEpoch(11)
                    .setPreviousMemberEpoch(10)
                    .setProcessId("process-s")
                    .setAssignedTasks(mkTasksTupleWithCommonEpoch(TaskRole.WARMUP, 11,
                        TaskAssignmentTestUtil.mkTasks(SUBTOPOLOGY_1, 2)))
                    .build())
                .withTargetAssignment(memberA, mkTasksTuple(TaskRole.ACTIVE, TaskAssignmentTestUtil.mkTasks(SUBTOPOLOGY_1, 3)))
                .withTargetAssignment(memberB, mkTasksTuple(TaskRole.ACTIVE, TaskAssignmentTestUtil.mkTasks(SUBTOPOLOGY_1, 0, 1)))
                .withTargetAssignment(memberS, mkTasksTuple(TaskRole.ACTIVE, TaskAssignmentTestUtil.mkTasks(SUBTOPOLOGY_1, 2)))
                .withTopology(StreamsTopology.fromHeartbeatRequest(topology))
                .withTargetAssignmentEpoch(11)
                .withMetadataHash(metadataHash)
                .withValidatedTopologyEpoch(0)
                .withLastAssignmentConfigs(AssignmentConfigsImpl.DEFAULT))
            .build();
        StreamsGroup group = context.groupMetadataManager.streamsGroup(groupId);

        // memberS reports its warm-up task far behind, which freezes the intermediate assignment of epoch 11 with the
        // migration of 0_2 staged.
        context.streamsGroupHeartbeat(
            refinementHeartbeat(groupId, memberS, INSTANCE_S, 11, "process-s", List.of(), List.of(2))
                .setTaskOffsets(taskOffsets(2, 0L))
                .setTaskEndOffsets(taskOffsets(2, 100_000L)));
        assertEquals(StreamsGroup.StreamsGroupState.RECONCILING, group.state());
        assertEquals(
            Map.of(
                memberA, mkTasksTuple(TaskRole.ACTIVE, TaskAssignmentTestUtil.mkTasks(SUBTOPOLOGY_1, 3)),
                memberB, mkTasksTuple(TaskRole.ACTIVE, TaskAssignmentTestUtil.mkTasks(SUBTOPOLOGY_1, 0, 1, 2)),
                memberS, mkTasksTuple(TaskRole.WARMUP, TaskAssignmentTestUtil.mkTasks(SUBTOPOLOGY_1, 2))
            ),
            group.refinedAssignment(11, group.targetAssignment())
        );

        // The warm-up task catches up while the group is still RECONCILING, so no refinement step is derived yet.
        context.streamsGroupHeartbeat(
            refinementHeartbeat(groupId, memberS, INSTANCE_S, 11, "process-s", List.of(), List.of(2))
                .setTaskOffsets(taskOffsets(2, 1000L))
                .setTaskEndOffsets(taskOffsets(2, 1050L)));
        assertEquals(11, group.groupEpoch());

        // memberA reconciles to epoch 11, which settles the group, and then heartbeats again. That heartbeat is the
        // first one on the settled group, so it derives the grant of 0_2 to memberS.
        context.streamsGroupHeartbeat(
            refinementHeartbeat(groupId, memberA, null, 10, "process-a", List.of(3), List.of()));
        assertEquals(StreamsGroup.StreamsGroupState.STABLE, group.state());
        context.streamsGroupHeartbeat(
            refinementHeartbeat(groupId, memberA, null, 11, "process-a", List.of(3), List.of()));
        // Guards the setup: every test using this context relies on the grant of 0_2 having bumped the group epoch, so
        // a failure here means the epoch bump on refinement is broken, not what the calling test exercises.
        assertEquals(12, group.groupEpoch(),
            "The refinement derived on the heartbeat of memberA, which is not involved with 0_2, did not bump the group epoch");

        return context;
    }

    private static StreamsGroupHeartbeatRequestData refinementHeartbeat(
        String groupId,
        String memberId,
        String instanceId,
        int memberEpoch,
        String processId,
        List<Integer> ownedActiveTasks,
        List<Integer> ownedWarmupTasks
    ) {
        return new StreamsGroupHeartbeatRequestData()
            .setGroupId(groupId)
            .setMemberId(memberId)
            .setInstanceId(instanceId)
            .setMemberEpoch(memberEpoch)
            .setProcessId(processId)
            .setRebalanceTimeoutMs(DEFAULT_REBALANCE_TIMEOUT_MS)
            .setActiveTasks(taskIds(ownedActiveTasks))
            .setStandbyTasks(List.of())
            .setWarmupTasks(taskIds(ownedWarmupTasks));
    }

    private static List<StreamsGroupHeartbeatRequestData.TaskIds> taskIds(List<Integer> partitions) {
        if (partitions.isEmpty()) {
            return List.of();
        }
        return List.of(new StreamsGroupHeartbeatRequestData.TaskIds()
            .setSubtopologyId(SUBTOPOLOGY_1)
            .setPartitions(partitions));
    }

    private static List<StreamsGroupHeartbeatRequestData.TaskOffset> taskOffsets(int partition, long offset) {
        return List.of(new StreamsGroupHeartbeatRequestData.TaskOffset()
            .setSubtopologyId(SUBTOPOLOGY_1)
            .setPartition(partition)
            .setOffset(offset));
    }

}