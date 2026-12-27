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

import org.apache.kafka.clients.consumer.ConsumerPartitionAssignor;
import org.apache.kafka.clients.consumer.internals.ConsumerProtocol;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.message.ConsumerGroupHeartbeatRequestData;
import org.apache.kafka.common.message.JoinGroupRequestData;
import org.apache.kafka.common.message.StreamsGroupHeartbeatRequestData;
import org.apache.kafka.common.message.StreamsGroupHeartbeatRequestData.Subtopology;
import org.apache.kafka.common.message.StreamsGroupHeartbeatRequestData.Topology;
import org.apache.kafka.common.message.StreamsGroupHeartbeatResponseData;
import org.apache.kafka.common.metadata.PartitionRecord;
import org.apache.kafka.common.requests.StreamsGroupHeartbeatRequest;
import org.apache.kafka.common.requests.StreamsGroupHeartbeatResponse.Status;
import org.apache.kafka.common.utils.Utils;
import org.apache.kafka.coordinator.common.runtime.CoordinatorMetadataImage;
import org.apache.kafka.coordinator.common.runtime.CoordinatorRecord;
import org.apache.kafka.coordinator.common.runtime.CoordinatorResult;
import org.apache.kafka.coordinator.common.runtime.KRaftCoordinatorMetadataDelta;
import org.apache.kafka.coordinator.common.runtime.KRaftCoordinatorMetadataImage;
import org.apache.kafka.coordinator.common.runtime.MetadataImageBuilder;
import org.apache.kafka.coordinator.common.runtime.MockCoordinatorExecutor;
import org.apache.kafka.coordinator.group.api.streams.assignor.TaskAssignor;
import org.apache.kafka.coordinator.group.api.streams.assignor.TaskAssignorException;
import org.apache.kafka.coordinator.group.classic.ClassicGroup;
import org.apache.kafka.coordinator.group.classic.ClassicGroupMember;
import org.apache.kafka.coordinator.group.streams.MockTaskAssignor;
import org.apache.kafka.coordinator.group.streams.StreamsCoordinatorRecordHelpers;
import org.apache.kafka.coordinator.group.streams.StreamsGroupBuilder;
import org.apache.kafka.coordinator.group.streams.StreamsGroupHeartbeatResult;
import org.apache.kafka.coordinator.group.streams.StreamsGroupMember;
import org.apache.kafka.coordinator.group.streams.StreamsTopology;
import org.apache.kafka.coordinator.group.streams.TaskAssignmentTestUtil;
import org.apache.kafka.coordinator.group.streams.TaskRole;
import org.apache.kafka.coordinator.group.streams.TasksTuple;
import org.apache.kafka.coordinator.group.streams.assignor.AssignmentConfigsImpl;
import org.apache.kafka.coordinator.group.streams.assignor.StickyTaskAssignor;
import org.apache.kafka.image.MetadataDelta;
import org.apache.kafka.image.MetadataImage;
import org.apache.kafka.image.MetadataProvenance;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;

import static org.apache.kafka.common.requests.ConsumerGroupHeartbeatRequest.LEAVE_GROUP_MEMBER_EPOCH;
import static org.apache.kafka.coordinator.group.Assertions.assertRecordsEquals;
import static org.apache.kafka.coordinator.group.Assertions.assertResponseEquals;
import static org.apache.kafka.coordinator.group.Assertions.assertUnorderedRecordsEquals;
import static org.apache.kafka.coordinator.group.GroupMetadataManagerTestUtils.streamsGroupMemberBuilderWithDefaults;
import static org.apache.kafka.coordinator.group.Utils.computeGroupHash;
import static org.apache.kafka.coordinator.group.Utils.computeTopicHash;
import static org.apache.kafka.coordinator.group.classic.ClassicGroupState.COMPLETING_REBALANCE;
import static org.apache.kafka.coordinator.group.classic.ClassicGroupState.EMPTY;
import static org.apache.kafka.coordinator.group.classic.ClassicGroupState.PREPARING_REBALANCE;
import static org.apache.kafka.coordinator.group.classic.ClassicGroupState.STABLE;
import static org.apache.kafka.coordinator.group.streams.TaskAssignmentTestUtil.mkTasksTupleWithCommonEpoch;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Tests assignment intervals and asynchronous target assignment of streams groups in {@link GroupMetadataManager}.
 */
public class GroupMetadataManagerStreamsAsyncAssignmentTest {

    @Test
    public void testStreamsGroupAssignmentInterval() {
        String groupId = "fooup";
        String memberId1 = Uuid.randomUuid().toString();
        String memberId2 = Uuid.randomUuid().toString();

        String subtopology = "subtopology";
        Uuid fooTopicId = Uuid.randomUuid();
        String fooTopicName = "foo";
        Topology topology = new Topology().setSubtopologies(List.of(
            new Subtopology().setSubtopologyId(subtopology).setSourceTopics(List.of(fooTopicName))
        ));

        MockTaskAssignor assignor = new MockTaskAssignor("sticky");

        CoordinatorMetadataImage metadataImage = new MetadataImageBuilder()
            .addTopic(fooTopicId, fooTopicName, 6)
            .buildCoordinatorMetadataImage();

        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_CONFIG, 0)
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_ASSIGNMENT_INTERVAL_MS_CONFIG, 5000)
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, false)
            .withStreamsGroupTaskAssignors(List.of(assignor))
            .withMetadataImage(metadataImage)
            .build();

        // Member 1 joins the group and gets an assignment immediately.
        assignor.prepareGroupAssignment(Map.of(memberId1, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
            TaskAssignmentTestUtil.mkTasks(subtopology, 0, 1, 2, 3, 4, 5)
        )));
        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result1 = context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId1)
                .setMemberEpoch(0)
                .setProcessId("process-id")
                .setRebalanceTimeoutMs(1500)
                .setTopology(topology)
                .setActiveTasks(List.of())
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of()));

        assertResponseEquals(
            new StreamsGroupHeartbeatResponseData()
                .setMemberId(memberId1)
                .setMemberEpoch(2)
                .setHeartbeatIntervalMs(5000)
                .setActiveTasks(List.of(
                    new StreamsGroupHeartbeatResponseData.TaskIds()
                        .setSubtopologyId(subtopology)
                        .setPartitions(List.of(0, 1, 2, 3, 4, 5))
                ))
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of())
                .setStatus(List.of())
                .setTaskOffsetIntervalMs(60_000)
                .setAcceptableRecoveryLag(10_000L),
            result1.response().data()
        );

        StreamsGroupMember expectedMember1 = streamsGroupMemberBuilderWithDefaults(memberId1)
            .setState(org.apache.kafka.coordinator.group.streams.MemberState.STABLE)
            .setMemberEpoch(2)
            .setPreviousMemberEpoch(0)
            .setAssignedTasks(mkTasksTupleWithCommonEpoch(TaskRole.ACTIVE, 2,
                TaskAssignmentTestUtil.mkTasks(subtopology, 0, 1, 2, 3, 4, 5)))
            .build();

        assertRecordsEquals(
            List.of(
                StreamsCoordinatorRecordHelpers.newStreamsGroupMemberRecord(groupId, expectedMember1),
                StreamsCoordinatorRecordHelpers.newStreamsGroupTopologyRecord(groupId, topology),
                StreamsCoordinatorRecordHelpers.newStreamsGroupMetadataRecord(groupId, 2, computeGroupHash(Map.of(
                    fooTopicName, computeTopicHash(fooTopicName, metadataImage)
                )), 0, AssignmentConfigsImpl.DEFAULT, -1, -1),
                StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentRecord(groupId, memberId1,
                    TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                        TaskAssignmentTestUtil.mkTasks(subtopology, 0, 1, 2, 3, 4, 5)
                    )),
                StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentMetadataRecord(groupId, 2, context.time.milliseconds()),
                StreamsCoordinatorRecordHelpers.newStreamsGroupCurrentAssignmentRecord(groupId, expectedMember1)
            ),
            result1.records()
        );

        // Wait until just before the expected delay.
        context.time.sleep(4995);

        // Member 2 joins the group and gets no assignment.
        assignor.prepareGroupAssignment(Map.of(
            memberId1, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                TaskAssignmentTestUtil.mkTasks(subtopology, 0, 1, 2)
            ),
            memberId2, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                TaskAssignmentTestUtil.mkTasks(subtopology, 3, 4, 5)
            )
        ));
        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result2 = context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId2)
                .setMemberEpoch(0)
                .setProcessId("process-id")
                .setRebalanceTimeoutMs(1500)
                .setTopology(topology)
                .setActiveTasks(List.of())
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of()));

        assertResponseEquals(
            new StreamsGroupHeartbeatResponseData()
                .setMemberId(memberId2)
                .setMemberEpoch(2)
                .setHeartbeatIntervalMs(5000)
                .setActiveTasks(List.of())
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of())
                .setEndpointInformationEpoch(0)
                .setStatus(List.of(new StreamsGroupHeartbeatResponseData.Status()
                    .setStatusCode(Status.ASSIGNMENT_DELAYED.code())
                    .setStatusDetail("Assignment delayed due to the configured assignment interval.")))
                .setTaskOffsetIntervalMs(60_000)
                .setAcceptableRecoveryLag(10_000L),
            result2.response().data()
        );

        StreamsGroupMember expectedMember2 = streamsGroupMemberBuilderWithDefaults(memberId2)
            .setState(org.apache.kafka.coordinator.group.streams.MemberState.STABLE)
            .setMemberEpoch(2)
            .setPreviousMemberEpoch(0)
            .build();

        assertRecordsEquals(
            List.of(
                StreamsCoordinatorRecordHelpers.newStreamsGroupMemberRecord(groupId, expectedMember2),
                StreamsCoordinatorRecordHelpers.newStreamsGroupMetadataRecord(groupId, 3, computeGroupHash(Map.of(
                    fooTopicName, computeTopicHash(fooTopicName, metadataImage)
                )), 0, AssignmentConfigsImpl.DEFAULT, -1, -1),
                StreamsCoordinatorRecordHelpers.newStreamsGroupCurrentAssignmentRecord(groupId, expectedMember2)
            ),
            result2.records()
        );

        // Wait a little more. The next target assignment can be computed now.
        context.time.sleep(10);

        // The next target assignment is computed.
        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result3 = context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId2)
                .setMemberEpoch(2));

        assertResponseEquals(
            new StreamsGroupHeartbeatResponseData()
                .setMemberId(memberId2)
                .setMemberEpoch(3)
                .setHeartbeatIntervalMs(5000)
                .setEndpointInformationEpoch(0)
                .setStatus(List.of())
                .setTaskOffsetIntervalMs(60_000)
                .setAcceptableRecoveryLag(10_000L),
            result3.response().data()
        );

        StreamsGroupMember expectedMember3 = streamsGroupMemberBuilderWithDefaults(memberId2)
            .setState(org.apache.kafka.coordinator.group.streams.MemberState.UNRELEASED_TASKS)
            .setMemberEpoch(3)
            .setPreviousMemberEpoch(2)
            .build();

        assertUnorderedRecordsEquals(
            List.of(
                List.of(
                    StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentRecord(groupId, memberId1,
                        TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                            TaskAssignmentTestUtil.mkTasks(subtopology, 0, 1, 2)
                        )),
                    StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentRecord(groupId, memberId2,
                        TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                            TaskAssignmentTestUtil.mkTasks(subtopology, 3, 4, 5)
                        ))
                ),
                List.of(StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentMetadataRecord(groupId, 3, context.time.milliseconds())),
                List.of(StreamsCoordinatorRecordHelpers.newStreamsGroupCurrentAssignmentRecord(groupId, expectedMember3))
            ),
            result3.records()
        );
    }

    @Test
    public void testStreamsGroupAsyncTargetAssignment() {
        String groupId = "fooup";
        String memberId1 = Uuid.randomUuid().toString();
        String memberId2 = Uuid.randomUuid().toString();

        String subtopology = "subtopology";
        Uuid fooTopicId = Uuid.randomUuid();
        String fooTopicName = "foo";
        Topology topology = new Topology().setSubtopologies(List.of(
            new Subtopology().setSubtopologyId(subtopology).setSourceTopics(List.of(fooTopicName))
        ));

        MockTaskAssignor assignor = new MockTaskAssignor("sticky");

        CoordinatorMetadataImage metadataImage = new MetadataImageBuilder()
            .addTopic(fooTopicId, fooTopicName, 6)
            .buildCoordinatorMetadataImage();

        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_CONFIG, 0)
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_ASSIGNMENT_INTERVAL_MS_CONFIG, 0)
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, true)
            .withStreamsGroupTaskAssignors(List.of(assignor))
            .withMetadataImage(metadataImage)
            .build();

        // Member 1 joins the group and gets no assignment yet.
        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result1 = context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId1)
                .setMemberEpoch(0)
                .setProcessId("process-id")
                .setRebalanceTimeoutMs(1500)
                .setTopology(topology)
                .setActiveTasks(List.of())
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of()));

        assertResponseEquals(
            new StreamsGroupHeartbeatResponseData()
                .setMemberId(memberId1)
                .setMemberEpoch(1)
                .setHeartbeatIntervalMs(5000)
                .setActiveTasks(List.of())
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of())
                .setEndpointInformationEpoch(0)
                .setStatus(List.of(new StreamsGroupHeartbeatResponseData.Status()
                    .setStatusCode(Status.ASSIGNMENT_DELAYED.code())
                    .setStatusDetail("Assignment calculation is in progress.")))
                .setTaskOffsetIntervalMs(60_000)
                .setAcceptableRecoveryLag(10_000),
            result1.response().data()
        );

        StreamsGroupMember expectedMember1 = streamsGroupMemberBuilderWithDefaults(memberId1)
            .setMemberEpoch(1)
            .setPreviousMemberEpoch(0)
            .build();

        assertRecordsEquals(
            List.of(
                StreamsCoordinatorRecordHelpers.newStreamsGroupMemberRecord(groupId, expectedMember1),
                StreamsCoordinatorRecordHelpers.newStreamsGroupTopologyRecord(groupId, topology),
                StreamsCoordinatorRecordHelpers.newStreamsGroupMetadataRecord(groupId, 2, computeGroupHash(Map.of(
                    fooTopicName, computeTopicHash(fooTopicName, metadataImage)
                )), 0, AssignmentConfigsImpl.DEFAULT, -1, -1),
                StreamsCoordinatorRecordHelpers.newStreamsGroupCurrentAssignmentRecord(groupId, expectedMember1)
            ),
            result1.records()
        );

        // Assignor is scheduled on executor.
        // Note that the run uses the topology configured on the temporary group instance at join. The
        // group instance created by replaying the join's records has no configured topology yet.
        assertTrue(context.executor.isScheduled(GroupMetadataManager.groupTargetAssignmentUpdateKey(groupId)));

        // Member 2 joins the group and gets no assignment yet.
        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result2 = context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId2)
                .setMemberEpoch(0)
                .setProcessId("process-id")
                .setRebalanceTimeoutMs(1500)
                .setTopology(topology)
                .setActiveTasks(List.of())
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of()));

        assertResponseEquals(
            new StreamsGroupHeartbeatResponseData()
                .setMemberId(memberId2)
                .setMemberEpoch(1)
                .setHeartbeatIntervalMs(5000)
                .setActiveTasks(List.of())
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of())
                .setEndpointInformationEpoch(0)
                .setStatus(List.of(new StreamsGroupHeartbeatResponseData.Status()
                    .setStatusCode(Status.ASSIGNMENT_DELAYED.code())
                    .setStatusDetail("Assignment calculation is in progress.")))
                .setTaskOffsetIntervalMs(60_000)
                .setAcceptableRecoveryLag(10_000),
            result2.response().data()
        );

        StreamsGroupMember expectedMember2 = streamsGroupMemberBuilderWithDefaults(memberId2)
            .setMemberEpoch(1)
            .setPreviousMemberEpoch(0)
            .build();

        assertRecordsEquals(
            List.of(
                StreamsCoordinatorRecordHelpers.newStreamsGroupMemberRecord(groupId, expectedMember2),
                StreamsCoordinatorRecordHelpers.newStreamsGroupMetadataRecord(groupId, 3, computeGroupHash(Map.of(
                    fooTopicName, computeTopicHash(fooTopicName, metadataImage)
                )), 0, AssignmentConfigsImpl.DEFAULT, -1, -1),
                StreamsCoordinatorRecordHelpers.newStreamsGroupCurrentAssignmentRecord(groupId, expectedMember2)
            ),
            result2.records()
        );

        // Assignor completes on executor.
        assignor.prepareGroupAssignment(Map.of(
            memberId1, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                TaskAssignmentTestUtil.mkTasks(subtopology, 0, 1, 2, 3, 4, 5)
            )
        ));

        // The target assignment is written.
        List<MockCoordinatorExecutor.ExecutorResult<CoordinatorRecord>> tasks = context.processTasks();
        assertEquals(1, tasks.size());
        assertEquals(GroupMetadataManager.groupTargetAssignmentUpdateKey(groupId), tasks.get(0).key());
        assertUnorderedRecordsEquals(
            List.of(
                List.of(
                    StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentRecord(groupId, memberId1,
                        TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                            TaskAssignmentTestUtil.mkTasks(subtopology, 0, 1, 2, 3, 4, 5)
                        )),
                    StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentRecord(groupId, memberId2, TasksTuple.EMPTY)
                ),
                List.of(StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentMetadataRecord(groupId, 2, context.time.milliseconds()))
            ),
            tasks.get(0).result().records()
        );

        // The next assignment is not started automatically.
        assertFalse(context.executor.isScheduled(GroupMetadataManager.groupTargetAssignmentUpdateKey(groupId)));

        // Member 1 heartbeats again and receives the first assignment.
        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result3 = context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId1)
                .setMemberEpoch(1));

        assertResponseEquals(
            new StreamsGroupHeartbeatResponseData()
                .setMemberId(memberId1)
                .setMemberEpoch(2)
                .setHeartbeatIntervalMs(5000)
                .setActiveTasks(List.of(
                    new StreamsGroupHeartbeatResponseData.TaskIds()
                        .setSubtopologyId(subtopology)
                        .setPartitions(List.of(0, 1, 2, 3, 4, 5))
                ))
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of())
                .setStatus(List.of(new StreamsGroupHeartbeatResponseData.Status()
                    .setStatusCode(Status.ASSIGNMENT_DELAYED.code())
                    .setStatusDetail("Assignment calculation is in progress.")))
                .setTaskOffsetIntervalMs(60_000)
                .setAcceptableRecoveryLag(10_000),
            result3.response().data()
        );

        StreamsGroupMember expectedMember3 = streamsGroupMemberBuilderWithDefaults(memberId1)
            .setMemberEpoch(2)
            .setPreviousMemberEpoch(1)
            .setAssignedTasks(TaskAssignmentTestUtil.mkTasksTupleWithCommonEpoch(TaskRole.ACTIVE, 2,
                TaskAssignmentTestUtil.mkTasks(subtopology, 0, 1, 2, 3, 4, 5)))
            .build();

        assertRecordsEquals(
            List.of(
                StreamsCoordinatorRecordHelpers.newStreamsGroupCurrentAssignmentRecord(groupId, expectedMember3)
            ),
            result3.records()
        );

        // The next assignor run is scheduled.
        assertTrue(context.executor.isScheduled(GroupMetadataManager.groupTargetAssignmentUpdateKey(groupId)));
    }

    @Test
    public void testStreamsGroupAsyncTargetAssignmentAndAssignmentInterval() {
        String groupId = "fooup";
        String memberId1 = Uuid.randomUuid().toString();
        String memberId2 = Uuid.randomUuid().toString();

        String subtopology = "subtopology";
        Uuid fooTopicId = Uuid.randomUuid();
        String fooTopicName = "foo";
        Topology topology = new Topology().setSubtopologies(List.of(
            new Subtopology().setSubtopologyId(subtopology).setSourceTopics(List.of(fooTopicName))
        ));

        MockTaskAssignor assignor = new MockTaskAssignor("sticky");

        CoordinatorMetadataImage metadataImage = new MetadataImageBuilder()
            .addTopic(fooTopicId, fooTopicName, 6)
            .buildCoordinatorMetadataImage();

        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_CONFIG, 0)
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_ASSIGNMENT_INTERVAL_MS_CONFIG, 5000)
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, true)
            .withStreamsGroupTaskAssignors(List.of(assignor))
            .withMetadataImage(metadataImage)
            .build();

        // Member 1 joins the group and gets no assignment yet.
        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result1 = context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId1)
                .setMemberEpoch(0)
                .setProcessId("process-id")
                .setRebalanceTimeoutMs(1500)
                .setTopology(topology)
                .setActiveTasks(List.of())
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of()));

        assertResponseEquals(
            new StreamsGroupHeartbeatResponseData()
                .setMemberId(memberId1)
                .setMemberEpoch(1)
                .setHeartbeatIntervalMs(5000)
                .setActiveTasks(List.of())
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of())
                .setEndpointInformationEpoch(0)
                .setStatus(List.of(new StreamsGroupHeartbeatResponseData.Status()
                    .setStatusCode(Status.ASSIGNMENT_DELAYED.code())
                    .setStatusDetail("Assignment calculation is in progress.")))
                .setTaskOffsetIntervalMs(60_000)
                .setAcceptableRecoveryLag(10_000),
            result1.response().data()
        );

        StreamsGroupMember expectedMember1 = streamsGroupMemberBuilderWithDefaults(memberId1)
            .setMemberEpoch(1)
            .setPreviousMemberEpoch(0)
            .build();

        assertRecordsEquals(
            List.of(
                StreamsCoordinatorRecordHelpers.newStreamsGroupMemberRecord(groupId, expectedMember1),
                StreamsCoordinatorRecordHelpers.newStreamsGroupTopologyRecord(groupId, topology),
                StreamsCoordinatorRecordHelpers.newStreamsGroupMetadataRecord(groupId, 2, computeGroupHash(Map.of(
                    fooTopicName, computeTopicHash(fooTopicName, metadataImage)
                )), 0, AssignmentConfigsImpl.DEFAULT, -1, -1),
                StreamsCoordinatorRecordHelpers.newStreamsGroupCurrentAssignmentRecord(groupId, expectedMember1)
            ),
            result1.records()
        );

        // Assignor is scheduled on executor.
        assertTrue(context.executor.isScheduled(GroupMetadataManager.groupTargetAssignmentUpdateKey(groupId)));

        // Member 2 joins the group and gets no assignment yet.
        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result2 = context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId2)
                .setMemberEpoch(0)
                .setProcessId("process-id")
                .setRebalanceTimeoutMs(1500)
                .setTopology(topology)
                .setActiveTasks(List.of())
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of()));

        assertResponseEquals(
            new StreamsGroupHeartbeatResponseData()
                .setMemberId(memberId2)
                .setMemberEpoch(1)
                .setHeartbeatIntervalMs(5000)
                .setActiveTasks(List.of())
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of())
                .setEndpointInformationEpoch(0)
                .setStatus(List.of(new StreamsGroupHeartbeatResponseData.Status()
                    .setStatusCode(Status.ASSIGNMENT_DELAYED.code())
                    .setStatusDetail("Assignment calculation is in progress.")))
                .setTaskOffsetIntervalMs(60_000)
                .setAcceptableRecoveryLag(10_000),
            result2.response().data()
        );

        StreamsGroupMember expectedMember2 = streamsGroupMemberBuilderWithDefaults(memberId2)
            .setMemberEpoch(1)
            .setPreviousMemberEpoch(0)
            .build();

        assertRecordsEquals(
            List.of(
                StreamsCoordinatorRecordHelpers.newStreamsGroupMemberRecord(groupId, expectedMember2),
                StreamsCoordinatorRecordHelpers.newStreamsGroupMetadataRecord(groupId, 3, computeGroupHash(Map.of(
                    fooTopicName, computeTopicHash(fooTopicName, metadataImage)
                )), 0, AssignmentConfigsImpl.DEFAULT, -1, -1),
                StreamsCoordinatorRecordHelpers.newStreamsGroupCurrentAssignmentRecord(groupId, expectedMember2)
            ),
            result2.records()
        );

        // Assignor completes on executor after 1000ms.
        context.time.sleep(1000);
        assignor.prepareGroupAssignment(Map.of(
            memberId1, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                TaskAssignmentTestUtil.mkTasks(subtopology, 0, 1, 2, 3, 4, 5)
            )
        ));

        // The target assignment is written.
        List<MockCoordinatorExecutor.ExecutorResult<CoordinatorRecord>> tasks = context.processTasks();
        assertEquals(1, tasks.size());
        assertEquals(GroupMetadataManager.groupTargetAssignmentUpdateKey(groupId), tasks.get(0).key());
        assertUnorderedRecordsEquals(
            List.of(
                List.of(
                    StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentRecord(groupId, memberId1,
                        TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                            TaskAssignmentTestUtil.mkTasks(subtopology, 0, 1, 2, 3, 4, 5)
                        )),
                    StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentRecord(groupId, memberId2, TasksTuple.EMPTY)
                ),
                List.of(StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentMetadataRecord(groupId, 2, context.time.milliseconds()))
            ),
            tasks.get(0).result().records()
        );

        // The next assignment is not started automatically.
        assertFalse(context.executor.isScheduled(GroupMetadataManager.groupTargetAssignmentUpdateKey(groupId)));

        // Wait until just before the expected delay, measured from when the assignor completed.
        context.time.sleep(4995);

        // Member 1 heartbeats again and receives the first assignment.
        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result3 = context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId1)
                .setMemberEpoch(1));

        assertResponseEquals(
            new StreamsGroupHeartbeatResponseData()
                .setMemberId(memberId1)
                .setMemberEpoch(2)
                .setHeartbeatIntervalMs(5000)
                .setActiveTasks(List.of(
                    new StreamsGroupHeartbeatResponseData.TaskIds()
                        .setSubtopologyId(subtopology)
                        .setPartitions(List.of(0, 1, 2, 3, 4, 5))
                ))
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of())
                .setStatus(List.of(new StreamsGroupHeartbeatResponseData.Status()
                    .setStatusCode(Status.ASSIGNMENT_DELAYED.code())
                    .setStatusDetail("Assignment delayed due to the configured assignment interval.")))
                .setTaskOffsetIntervalMs(60_000)
                .setAcceptableRecoveryLag(10_000),
            result3.response().data()
        );

        StreamsGroupMember expectedMember3 = streamsGroupMemberBuilderWithDefaults(memberId1)
            .setMemberEpoch(2)
            .setPreviousMemberEpoch(1)
            .setAssignedTasks(TaskAssignmentTestUtil.mkTasksTupleWithCommonEpoch(TaskRole.ACTIVE, 2,
                TaskAssignmentTestUtil.mkTasks(subtopology, 0, 1, 2, 3, 4, 5)))
            .build();

        assertRecordsEquals(
            List.of(
                StreamsCoordinatorRecordHelpers.newStreamsGroupCurrentAssignmentRecord(groupId, expectedMember3)
            ),
            result3.records()
        );

        // The next assignor run is not scheduled yet.
        assertFalse(context.executor.isScheduled(GroupMetadataManager.groupTargetAssignmentUpdateKey(groupId)));

        // Wait a little more. The next target assignment can be computed now.
        context.time.sleep(10);

        // Member 2 heartbeats again.
        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result4 = context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId2)
                .setMemberEpoch(1));

        assertResponseEquals(
            new StreamsGroupHeartbeatResponseData()
                .setMemberId(memberId2)
                .setMemberEpoch(2)
                .setHeartbeatIntervalMs(5000)
                .setStatus(List.of(new StreamsGroupHeartbeatResponseData.Status()
                    .setStatusCode(Status.ASSIGNMENT_DELAYED.code())
                    .setStatusDetail("Assignment calculation is in progress.")))
                .setTaskOffsetIntervalMs(60_000)
                .setAcceptableRecoveryLag(10_000),
            result4.response().data()
        );

        StreamsGroupMember expectedMember4 = streamsGroupMemberBuilderWithDefaults(memberId2)
            .setMemberEpoch(2)
            .setPreviousMemberEpoch(1)
            .build();

        assertRecordsEquals(
            List.of(
                StreamsCoordinatorRecordHelpers.newStreamsGroupCurrentAssignmentRecord(groupId, expectedMember4)
            ),
            result4.records()
        );

        // The next assignor run is scheduled.
        assertTrue(context.executor.isScheduled(GroupMetadataManager.groupTargetAssignmentUpdateKey(groupId)));
    }

    @Test
    public void testStreamsGroupAsyncTargetAssignmentAndInitialRebalanceDelay() {
        String groupId = "fooup";
        String memberId = Uuid.randomUuid().toString();

        String subtopology = "subtopology";
        Uuid fooTopicId = Uuid.randomUuid();
        String fooTopicName = "foo";
        Topology topology = new Topology().setSubtopologies(List.of(
            new Subtopology().setSubtopologyId(subtopology).setSourceTopics(List.of(fooTopicName))
        ));

        MockTaskAssignor assignor = new MockTaskAssignor("sticky");

        CoordinatorMetadataImage metadataImage = new MetadataImageBuilder()
            .addTopic(fooTopicId, fooTopicName, 6)
            .buildCoordinatorMetadataImage();

        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_CONFIG, 1000)
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_ASSIGNMENT_INTERVAL_MS_CONFIG, 0)
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, true)
            .withStreamsGroupTaskAssignors(List.of(assignor))
            .withMetadataImage(metadataImage)
            .build();

        // The member joins the group and gets no assignment yet.
        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result1 = context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId)
                .setMemberEpoch(0)
                .setProcessId("process-id")
                .setRebalanceTimeoutMs(1500)
                .setTopology(topology)
                .setActiveTasks(List.of())
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of()));

        assertResponseEquals(
            new StreamsGroupHeartbeatResponseData()
                .setMemberId(memberId)
                .setMemberEpoch(1)
                .setHeartbeatIntervalMs(5000)
                .setActiveTasks(List.of())
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of())
                .setEndpointInformationEpoch(0)
                .setStatus(List.of(new StreamsGroupHeartbeatResponseData.Status()
                    .setStatusCode(Status.ASSIGNMENT_DELAYED.code())
                    .setStatusDetail("Assignment delayed due to the configured initial rebalance delay.")))
                .setTaskOffsetIntervalMs(60_000)
                .setAcceptableRecoveryLag(10_000),
            result1.response().data()
        );

        // Assignor is not scheduled during the initial rebalance delay.
        assertFalse(context.executor.isScheduled(GroupMetadataManager.groupTargetAssignmentUpdateKey(groupId)));

        // We need a second heartbeat to configure the topology on the group instance created by replaying
        // the join's records. Without it, the delay timer finds no configured topology and skips the
        // assignment. The same happens with offloading disabled.
        context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId)
                .setMemberEpoch(1));

        // The initial rebalance delay expires.
        context.sleep(1000);

        // Assignor is scheduled on executor.
        assertTrue(context.executor.isScheduled(GroupMetadataManager.groupTargetAssignmentUpdateKey(groupId)));

        // The member heartbeats again and gets no assignment yet.
        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result2 = context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId)
                .setMemberEpoch(1));

        assertResponseEquals(
            new StreamsGroupHeartbeatResponseData()
                .setMemberId(memberId)
                .setMemberEpoch(1)
                .setHeartbeatIntervalMs(5000)
                .setStatus(List.of(new StreamsGroupHeartbeatResponseData.Status()
                    .setStatusCode(Status.ASSIGNMENT_DELAYED.code())
                    .setStatusDetail("Assignment calculation is in progress.")))
                .setTaskOffsetIntervalMs(60_000)
                .setAcceptableRecoveryLag(10_000),
            result2.response().data()
        );

        // Assignor completes on executor.
        assignor.prepareGroupAssignment(Map.of(
            memberId, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                TaskAssignmentTestUtil.mkTasks(subtopology, 0, 1, 2, 3, 4, 5)
            )
        ));

        // The target assignment is written.
        assertEquals(
            List.of(
                new MockCoordinatorExecutor.ExecutorResult<>(
                    GroupMetadataManager.groupTargetAssignmentUpdateKey(groupId),
                    new CoordinatorResult<>(List.of(
                        StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentRecord(groupId, memberId,
                            TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                                TaskAssignmentTestUtil.mkTasks(subtopology, 0, 1, 2, 3, 4, 5)
                            )),
                        StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentMetadataRecord(groupId, 2, context.time.milliseconds())
                    ))
                )
            ),
            context.processTasks()
        );

        // The member heartbeats again and receives the assignment.
        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result3 = context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId)
                .setMemberEpoch(1));

        assertResponseEquals(
            new StreamsGroupHeartbeatResponseData()
                .setMemberId(memberId)
                .setMemberEpoch(2)
                .setHeartbeatIntervalMs(5000)
                .setActiveTasks(List.of(
                    new StreamsGroupHeartbeatResponseData.TaskIds()
                        .setSubtopologyId(subtopology)
                        .setPartitions(List.of(0, 1, 2, 3, 4, 5))
                ))
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of())
                .setTaskOffsetIntervalMs(60_000)
                .setAcceptableRecoveryLag(10_000),
            result3.response().data()
        );
    }

    /**
     * Tests the records written when an offloaded assignor run completes. Target assignment records
     * are written only for members whose target assignment changed.
     *
     * @see #testStreamsGroupAsyncTargetAssignmentWithRemovedMember()
     * @see #testStreamsGroupAsyncTargetAssignmentWithReplacedStaticMember(boolean)
     */
    @Test
    public void testStreamsGroupAsyncTargetAssignmentRecords() {
        String groupId = "fooup";
        String memberId1 = Uuid.randomUuid().toString();
        String memberId2 = Uuid.randomUuid().toString();
        String memberId3 = Uuid.randomUuid().toString();

        String subtopology = "subtopology";
        Uuid fooTopicId = Uuid.randomUuid();
        String fooTopicName = "foo";
        Topology topology = new Topology().setSubtopologies(List.of(
            new Subtopology().setSubtopologyId(subtopology).setSourceTopics(List.of(fooTopicName))
        ));

        MockTaskAssignor assignor = new MockTaskAssignor("sticky");

        CoordinatorMetadataImage metadataImage = new MetadataImageBuilder()
            .addTopic(fooTopicId, fooTopicName, 6)
            .buildCoordinatorMetadataImage();

        long groupMetadataHash = computeGroupHash(Map.of(
            fooTopicName, computeTopicHash(fooTopicName, metadataImage)));

        StreamsGroupMember member1 = streamsGroupMemberBuilderWithDefaults(memberId1)
            .setMemberEpoch(10)
            .setPreviousMemberEpoch(10)
            .setAssignedTasks(TaskAssignmentTestUtil.mkTasksTupleWithCommonEpoch(TaskRole.ACTIVE, 10,
                TaskAssignmentTestUtil.mkTasks(subtopology, 0, 1, 2)))
            .build();

        StreamsGroupMember member2 = streamsGroupMemberBuilderWithDefaults(memberId2)
            .setMemberEpoch(10)
            .setPreviousMemberEpoch(10)
            .setAssignedTasks(TaskAssignmentTestUtil.mkTasksTupleWithCommonEpoch(TaskRole.ACTIVE, 10,
                TaskAssignmentTestUtil.mkTasks(subtopology, 3, 4, 5)))
            .build();

        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, true)
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_CONFIG, 0)
            .withStreamsGroupTaskAssignors(List.of(assignor))
            .withMetadataImage(metadataImage)
            .withStreamsGroup(new StreamsGroupBuilder(groupId, 10)
                .withMember(member1)
                .withMember(member2)
                .withTopology(StreamsTopology.fromHeartbeatRequest(topology))
                .withTargetAssignment(memberId1, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                    TaskAssignmentTestUtil.mkTasks(subtopology, 0, 1, 2)))
                .withTargetAssignment(memberId2, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                    TaskAssignmentTestUtil.mkTasks(subtopology, 3, 4, 5)))
                .withTargetAssignmentEpoch(10)
                .withMetadataHash(groupMetadataHash))
            .build();

        // Member 3 joins the group and gets no assignment yet.
        context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId3)
                .setMemberEpoch(0)
                .setProcessId("process-id")
                .setRebalanceTimeoutMs(1500)
                .setTopology(topology)
                .setActiveTasks(List.of())
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of()));

        // Assignor for epoch 11 is scheduled on executor.
        assertTrue(context.executor.isScheduled(GroupMetadataManager.groupTargetAssignmentUpdateKey(groupId)));

        // Assignor completes on executor. Member 2's target assignment is unchanged.
        assignor.prepareGroupAssignment(Map.of(
            memberId1, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                TaskAssignmentTestUtil.mkTasks(subtopology, 0, 1)
            ),
            memberId2, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                TaskAssignmentTestUtil.mkTasks(subtopology, 3, 4, 5)
            ),
            memberId3, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                TaskAssignmentTestUtil.mkTasks(subtopology, 2)
            )
        ));

        // The target assignment is written, excluding member 2.
        List<MockCoordinatorExecutor.ExecutorResult<CoordinatorRecord>> tasks = context.processTasks();
        assertEquals(1, tasks.size());
        assertEquals(GroupMetadataManager.groupTargetAssignmentUpdateKey(groupId), tasks.get(0).key());
        assertUnorderedRecordsEquals(
            List.of(
                List.of(
                    StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentRecord(groupId, memberId1,
                        TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                            TaskAssignmentTestUtil.mkTasks(subtopology, 0, 1)
                        )),
                    StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentRecord(groupId, memberId3,
                        TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                            TaskAssignmentTestUtil.mkTasks(subtopology, 2)
                        ))
                ),
                List.of(StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentMetadataRecord(groupId, 11, context.time.milliseconds()))
            ),
            tasks.get(0).result().records()
        );
    }

    @Test
    public void testStreamsGroupAsyncTargetAssignmentRescheduledOnAssignorFailure() {
        String groupId = "fooup";
        String memberId1 = Uuid.randomUuid().toString();
        String memberId2 = Uuid.randomUuid().toString();

        String subtopology = "subtopology";
        Uuid fooTopicId = Uuid.randomUuid();
        String fooTopicName = "foo";
        Topology topology = new Topology().setSubtopologies(List.of(
            new Subtopology().setSubtopologyId(subtopology).setSourceTopics(List.of(fooTopicName))
        ));

        TaskAssignor assignor = mock(TaskAssignor.class);
        when(assignor.name()).thenReturn("sticky");
        when(assignor.assign(any(), any()))
            .thenThrow(new TaskAssignorException("Assignment failed."));

        CoordinatorMetadataImage metadataImage = new MetadataImageBuilder()
            .addTopic(fooTopicId, fooTopicName, 6)
            .buildCoordinatorMetadataImage();

        long groupMetadataHash = computeGroupHash(Map.of(
            fooTopicName, computeTopicHash(fooTopicName, metadataImage)));

        StreamsGroupMember member1 = streamsGroupMemberBuilderWithDefaults(memberId1)
            .setMemberEpoch(10)
            .setPreviousMemberEpoch(10)
            .setAssignedTasks(TaskAssignmentTestUtil.mkTasksTupleWithCommonEpoch(TaskRole.ACTIVE, 10,
                TaskAssignmentTestUtil.mkTasks(subtopology, 0, 1, 2, 3, 4, 5)))
            .build();

        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_CONFIG, 0)
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_ASSIGNMENT_INTERVAL_MS_CONFIG, 0)
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, true)
            .withStreamsGroupTaskAssignors(List.of(assignor))
            .withMetadataImage(metadataImage)
            .withStreamsGroup(new StreamsGroupBuilder(groupId, 10)
                .withMember(member1)
                .withTopology(StreamsTopology.fromHeartbeatRequest(topology))
                .withTargetAssignment(memberId1, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                    TaskAssignmentTestUtil.mkTasks(subtopology, 0, 1, 2, 3, 4, 5)))
                .withTargetAssignmentEpoch(10)
                .withMetadataHash(groupMetadataHash))
            .build();

        // Member 2 joins the group and gets no assignment yet.
        context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId2)
                .setMemberEpoch(0)
                .setProcessId("process-id")
                .setRebalanceTimeoutMs(1500)
                .setTopology(topology)
                .setActiveTasks(List.of())
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of()));

        // Assignor is scheduled on executor.
        assertTrue(context.executor.isScheduled(GroupMetadataManager.groupTargetAssignmentUpdateKey(groupId)));

        // Assignor fails on executor. No records are written.
        List<MockCoordinatorExecutor.ExecutorResult<CoordinatorRecord>> tasks = context.processTasks();
        assertEquals(
            List.of(
                new MockCoordinatorExecutor.ExecutorResult<>(
                    GroupMetadataManager.groupTargetAssignmentUpdateKey(groupId),
                    new CoordinatorResult<>(List.of())
                )
            ),
            tasks
        );

        // The next assignment is not started automatically.
        assertFalse(context.executor.isScheduled(GroupMetadataManager.groupTargetAssignmentUpdateKey(groupId)));

        // Member 2 heartbeats again.
        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result = context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId2)
                .setMemberEpoch(10));

        assertResponseEquals(
            new StreamsGroupHeartbeatResponseData()
                .setMemberId(memberId2)
                .setMemberEpoch(10)
                .setHeartbeatIntervalMs(5000)
                .setStatus(List.of(new StreamsGroupHeartbeatResponseData.Status()
                    .setStatusCode(Status.ASSIGNMENT_DELAYED.code())
                    .setStatusDetail("Assignment calculation is in progress.")))
                .setTaskOffsetIntervalMs(60_000)
                .setAcceptableRecoveryLag(10_000),
            result.response().data()
        );

        // The next assignor run is scheduled.
        assertTrue(context.executor.isScheduled(GroupMetadataManager.groupTargetAssignmentUpdateKey(groupId)));
    }

    @Test
    public void testStreamsGroupAsyncTargetAssignmentRescheduledOnFailedWrite() {
        String groupId = "fooup";
        String memberId1 = Uuid.randomUuid().toString();
        String memberId2 = Uuid.randomUuid().toString();

        String subtopology = "subtopology";
        Uuid fooTopicId = Uuid.randomUuid();
        String fooTopicName = "foo";
        Topology topology = new Topology().setSubtopologies(List.of(
            new Subtopology().setSubtopologyId(subtopology).setSourceTopics(List.of(fooTopicName))
        ));

        MockTaskAssignor assignor = new MockTaskAssignor("sticky");

        CoordinatorMetadataImage metadataImage = new MetadataImageBuilder()
            .addTopic(fooTopicId, fooTopicName, 6)
            .buildCoordinatorMetadataImage();

        long groupMetadataHash = computeGroupHash(Map.of(
            fooTopicName, computeTopicHash(fooTopicName, metadataImage)));

        StreamsGroupMember member1 = streamsGroupMemberBuilderWithDefaults(memberId1)
            .setMemberEpoch(10)
            .setPreviousMemberEpoch(10)
            .setAssignedTasks(TaskAssignmentTestUtil.mkTasksTupleWithCommonEpoch(TaskRole.ACTIVE, 10,
                TaskAssignmentTestUtil.mkTasks(subtopology, 0, 1, 2, 3, 4, 5)))
            .build();

        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_CONFIG, 0)
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_ASSIGNMENT_INTERVAL_MS_CONFIG, 0)
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, true)
            .withStreamsGroupTaskAssignors(List.of(assignor))
            .withMetadataImage(metadataImage)
            .withStreamsGroup(new StreamsGroupBuilder(groupId, 10)
                .withMember(member1)
                .withTopology(StreamsTopology.fromHeartbeatRequest(topology))
                .withTargetAssignment(memberId1, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                    TaskAssignmentTestUtil.mkTasks(subtopology, 0, 1, 2, 3, 4, 5)))
                .withTargetAssignmentEpoch(10)
                .withMetadataHash(groupMetadataHash))
            .build();

        // Member 2 joins the group and gets no assignment yet.
        context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId2)
                .setMemberEpoch(0)
                .setProcessId("process-id")
                .setRebalanceTimeoutMs(1500)
                .setTopology(topology)
                .setActiveTasks(List.of())
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of()));
        context.commit();

        // Assignor is scheduled on executor.
        assertTrue(context.executor.isScheduled(GroupMetadataManager.groupTargetAssignmentUpdateKey(groupId)));

        // Assignor completes on executor.
        assignor.prepareGroupAssignment(Map.of(
            memberId1, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                TaskAssignmentTestUtil.mkTasks(subtopology, 0, 1, 2)
            ),
            memberId2, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                TaskAssignmentTestUtil.mkTasks(subtopology, 3, 4, 5)
            )
        ));

        // The target assignment is written.
        List<MockCoordinatorExecutor.ExecutorResult<CoordinatorRecord>> tasks = context.processTasks();
        assertEquals(1, tasks.size());
        assertEquals(GroupMetadataManager.groupTargetAssignmentUpdateKey(groupId), tasks.get(0).key());
        assertUnorderedRecordsEquals(
            List.of(
                List.of(
                    StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentRecord(groupId, memberId1,
                        TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                            TaskAssignmentTestUtil.mkTasks(subtopology, 0, 1, 2)
                        )),
                    StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentRecord(groupId, memberId2,
                        TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                            TaskAssignmentTestUtil.mkTasks(subtopology, 3, 4, 5)
                        ))
                ),
                List.of(StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentMetadataRecord(groupId, 11, context.time.milliseconds()))
            ),
            tasks.get(0).result().records()
        );

        // Simulate a failed write to the log.
        context.rollback();

        // The next assignment is not started automatically.
        assertFalse(context.executor.isScheduled(GroupMetadataManager.groupTargetAssignmentUpdateKey(groupId)));

        // Member 2 heartbeats again.
        context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId2)
                .setMemberEpoch(10));

        // The next assignor run is scheduled.
        assertTrue(context.executor.isScheduled(GroupMetadataManager.groupTargetAssignmentUpdateKey(groupId)));
    }

    @Test
    public void testStreamsGroupAsyncTargetAssignmentDiscardedOnRollback() {
        String groupId = "fooup";
        String memberId1 = Uuid.randomUuid().toString();
        String memberId2 = Uuid.randomUuid().toString();

        String subtopology = "subtopology";
        Uuid fooTopicId = Uuid.randomUuid();
        String fooTopicName = "foo";
        Topology topology = new Topology().setSubtopologies(List.of(
            new Subtopology().setSubtopologyId(subtopology).setSourceTopics(List.of(fooTopicName))
        ));

        MockTaskAssignor assignor = new MockTaskAssignor("sticky");

        CoordinatorMetadataImage metadataImage = new MetadataImageBuilder()
            .addTopic(fooTopicId, fooTopicName, 6)
            .buildCoordinatorMetadataImage();

        long groupMetadataHash = computeGroupHash(Map.of(
            fooTopicName, computeTopicHash(fooTopicName, metadataImage)));

        StreamsGroupMember member1 = streamsGroupMemberBuilderWithDefaults(memberId1)
            .setMemberEpoch(10)
            .setPreviousMemberEpoch(10)
            .setAssignedTasks(TaskAssignmentTestUtil.mkTasksTupleWithCommonEpoch(TaskRole.ACTIVE, 10,
                TaskAssignmentTestUtil.mkTasks(subtopology, 0, 1, 2, 3, 4, 5)))
            .build();

        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_CONFIG, 0)
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_ASSIGNMENT_INTERVAL_MS_CONFIG, 0)
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, true)
            .withStreamsGroupTaskAssignors(List.of(assignor))
            .withMetadataImage(metadataImage)
            .withStreamsGroup(new StreamsGroupBuilder(groupId, 10)
                .withMember(member1)
                .withTopology(StreamsTopology.fromHeartbeatRequest(topology))
                .withTargetAssignment(memberId1, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                    TaskAssignmentTestUtil.mkTasks(subtopology, 0, 1, 2, 3, 4, 5)))
                .withTargetAssignmentEpoch(10)
                .withMetadataHash(groupMetadataHash))
            .build();

        // Member 2 joins the group and gets no assignment yet.
        context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId2)
                .setMemberEpoch(0)
                .setProcessId("process-id")
                .setRebalanceTimeoutMs(1500)
                .setTopology(topology)
                .setActiveTasks(List.of())
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of()));

        // Assignor is scheduled on executor.
        assertTrue(context.executor.isScheduled(GroupMetadataManager.groupTargetAssignmentUpdateKey(groupId)));

        // Simulate a failed write to the log.
        context.rollback();

        // Assignor completes on executor.
        assignor.prepareGroupAssignment(Map.of(
            memberId1, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                TaskAssignmentTestUtil.mkTasks(subtopology, 0, 1, 2)
            ),
            memberId2, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                TaskAssignmentTestUtil.mkTasks(subtopology, 3, 4, 5)
            )
        ));

        // No records are written.
        List<MockCoordinatorExecutor.ExecutorResult<CoordinatorRecord>> tasks = context.processTasks();
        assertEquals(
            List.of(
                new MockCoordinatorExecutor.ExecutorResult<>(
                    GroupMetadataManager.groupTargetAssignmentUpdateKey(groupId),
                    new CoordinatorResult<>(List.of())
                )
            ),
            tasks
        );
    }

    @Test
    public void testStreamsGroupAsyncTargetAssignmentCancelledOnRollbackAfterHeartbeatEpochBump() {
        String groupId = "fooup";
        String memberId1 = Uuid.randomUuid().toString();
        String memberId2 = Uuid.randomUuid().toString();

        String subtopology = "subtopology";
        Uuid fooTopicId = Uuid.randomUuid();
        String fooTopicName = "foo";
        Topology topology = new Topology().setSubtopologies(List.of(
            new Subtopology().setSubtopologyId(subtopology).setSourceTopics(List.of(fooTopicName))
        ));

        MockTaskAssignor assignor = new MockTaskAssignor("sticky");

        CoordinatorMetadataImage metadataImage = new MetadataImageBuilder()
            .addTopic(fooTopicId, fooTopicName, 6)
            .buildCoordinatorMetadataImage();

        long groupMetadataHash = computeGroupHash(Map.of(
            fooTopicName, computeTopicHash(fooTopicName, metadataImage)));

        StreamsGroupMember member1 = streamsGroupMemberBuilderWithDefaults(memberId1)
            .setMemberEpoch(10)
            .setPreviousMemberEpoch(10)
            .setAssignedTasks(TaskAssignmentTestUtil.mkTasksTupleWithCommonEpoch(TaskRole.ACTIVE, 10,
                TaskAssignmentTestUtil.mkTasks(subtopology, 0, 1, 2, 3, 4, 5)))
            .build();

        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_CONFIG, 0)
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_ASSIGNMENT_INTERVAL_MS_CONFIG, 0)
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, true)
            .withStreamsGroupTaskAssignors(List.of(assignor))
            .withMetadataImage(metadataImage)
            .withStreamsGroup(new StreamsGroupBuilder(groupId, 10)
                .withMember(member1)
                .withTopology(StreamsTopology.fromHeartbeatRequest(topology))
                .withTargetAssignment(memberId1, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                    TaskAssignmentTestUtil.mkTasks(subtopology, 0, 1, 2, 3, 4, 5)))
                .withTargetAssignmentEpoch(10)
                .withMetadataHash(groupMetadataHash))
            .build();

        // Member 2 joins the group and gets no assignment yet.
        context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId2)
                .setMemberEpoch(0)
                .setProcessId("process-id")
                .setRebalanceTimeoutMs(1500)
                .setTopology(topology)
                .setActiveTasks(List.of())
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of()));

        // Assignor is scheduled on executor.
        assertTrue(context.executor.isScheduled(GroupMetadataManager.groupTargetAssignmentUpdateKey(groupId)));

        // Simulate a failed write to the log.
        context.rollback();

        // Member 2 rejoins, re-bumping the group epoch to the same value.
        // The stale assignor run is cancelled and replaced.
        context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId2)
                .setMemberEpoch(0)
                .setProcessId("process-id")
                .setRebalanceTimeoutMs(1500)
                .setTopology(topology)
                .setActiveTasks(List.of())
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of()));

        assertEquals(List.of(GroupMetadataManager.groupTargetAssignmentUpdateKey(groupId)), context.executor.cancelledTasks());
        assertTrue(context.executor.isScheduled(GroupMetadataManager.groupTargetAssignmentUpdateKey(groupId)));
    }

    @Test
    public void testStreamsGroupAsyncTargetAssignmentCancelledOnRollbackAfterFence() {
        String groupId = "fooup";
        String memberId1 = Uuid.randomUuid().toString();
        String memberId2 = Uuid.randomUuid().toString();
        String memberId3 = Uuid.randomUuid().toString();

        String subtopology = "subtopology";
        Uuid fooTopicId = Uuid.randomUuid();
        String fooTopicName = "foo";
        Topology topology = new Topology().setSubtopologies(List.of(
            new Subtopology().setSubtopologyId(subtopology).setSourceTopics(List.of(fooTopicName))
        ));

        MockTaskAssignor assignor = new MockTaskAssignor("sticky");

        CoordinatorMetadataImage metadataImage = new MetadataImageBuilder()
            .addTopic(fooTopicId, fooTopicName, 6)
            .buildCoordinatorMetadataImage();

        long groupMetadataHash = computeGroupHash(Map.of(
            fooTopicName, computeTopicHash(fooTopicName, metadataImage)));

        StreamsGroupMember member1 = streamsGroupMemberBuilderWithDefaults(memberId1)
            .setMemberEpoch(10)
            .setPreviousMemberEpoch(10)
            .setAssignedTasks(TaskAssignmentTestUtil.mkTasksTupleWithCommonEpoch(TaskRole.ACTIVE, 10,
                TaskAssignmentTestUtil.mkTasks(subtopology, 0, 1, 2)))
            .build();
        StreamsGroupMember member2 = streamsGroupMemberBuilderWithDefaults(memberId2)
            .setMemberEpoch(10)
            .setPreviousMemberEpoch(10)
            .setAssignedTasks(TaskAssignmentTestUtil.mkTasksTupleWithCommonEpoch(TaskRole.ACTIVE, 10,
                TaskAssignmentTestUtil.mkTasks(subtopology, 3, 4, 5)))
            .build();

        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_CONFIG, 0)
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_ASSIGNMENT_INTERVAL_MS_CONFIG, 0)
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, true)
            .withStreamsGroupTaskAssignors(List.of(assignor))
            .withMetadataImage(metadataImage)
            .withStreamsGroup(new StreamsGroupBuilder(groupId, 10)
                .withMember(member1)
                .withMember(member2)
                .withTopology(StreamsTopology.fromHeartbeatRequest(topology))
                .withTargetAssignment(memberId1, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                    TaskAssignmentTestUtil.mkTasks(subtopology, 0, 1, 2)))
                .withTargetAssignment(memberId2, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                    TaskAssignmentTestUtil.mkTasks(subtopology, 3, 4, 5)))
                .withTargetAssignmentEpoch(10)
                .withMetadataHash(groupMetadataHash))
            .build();

        // Member 3 joins the group, bumping the group epoch and scheduling the offloaded assignor.
        context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId3)
                .setMemberEpoch(0)
                .setProcessId("process-id")
                .setRebalanceTimeoutMs(1500)
                .setTopology(topology)
                .setActiveTasks(List.of())
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of()));

        // Assignor is scheduled on executor.
        assertTrue(context.executor.isScheduled(GroupMetadataManager.groupTargetAssignmentUpdateKey(groupId)));

        // Simulate a failed write to the log.
        context.rollback();

        // Member 2 leaves the group, re-bumping the group epoch to the same value.
        // The stale assignor run is cancelled.
        context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId2)
                .setMemberEpoch(LEAVE_GROUP_MEMBER_EPOCH));

        assertEquals(List.of(GroupMetadataManager.groupTargetAssignmentUpdateKey(groupId)), context.executor.cancelledTasks());
    }

    /**
     * Tests that creating a streams group cancels an offloaded assignor run scheduled for a previous
     * group with the same group id.
     *
     * @param replaceEmptyClassicGroup Whether the new group replaces an empty classic group, rather
     *                                 than being created when no group exists. The new group is
     *                                 created through a different branch in each case.
     */
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testStreamsGroupAsyncTargetAssignmentCancelledOnGroupCreation(boolean replaceEmptyClassicGroup) {
        // The new group's first epoch bump to 2 already cancels any run for epoch 2 or later as
        // stale, so only a run for epoch 1 reaches the cancellation on group creation. The only way
        // to schedule a run for epoch 1 is to upgrade a classic group at generation 0 to a consumer
        // group, so the test schedules its run for epoch 1 through such an upgrade.
        String groupId = "fooup";
        String memberId1 = Uuid.randomUuid().toString();
        String memberId2 = Uuid.randomUuid().toString();

        String subtopology = "subtopology";
        Uuid fooTopicId = Uuid.randomUuid();
        String fooTopicName = "foo";
        Topology topology = new Topology().setSubtopologies(List.of(
            new Subtopology().setSubtopologyId(subtopology).setSourceTopics(List.of(fooTopicName))
        ));

        MockPartitionAssignor consumerAssignor = new MockPartitionAssignor("range");
        MockTaskAssignor streamsAssignor = new MockTaskAssignor("sticky");

        CoordinatorMetadataImage metadataImage = new MetadataImageBuilder()
            .addTopic(fooTopicId, fooTopicName, 6)
            .buildCoordinatorMetadataImage();

        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withConfig(GroupCoordinatorConfig.CONSUMER_GROUP_MIGRATION_POLICY_CONFIG, ConsumerGroupMigrationPolicy.UPGRADE.toString())
            .withConfig(GroupCoordinatorConfig.CONSUMER_GROUP_ASSIGNMENT_INTERVAL_MS_CONFIG, 0)
            .withConfig(GroupCoordinatorConfig.CONSUMER_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, true)
            .withConfig(GroupCoordinatorConfig.CONSUMER_GROUP_ASSIGNORS_CONFIG, List.of(consumerAssignor))
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_CONFIG, 0)
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_ASSIGNMENT_INTERVAL_MS_CONFIG, 0)
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, true)
            .withStreamsGroupTaskAssignors(List.of(streamsAssignor))
            .withMetadataImage(metadataImage)
            .build();

        JoinGroupRequestData.JoinGroupRequestProtocolCollection protocols = new JoinGroupRequestData.JoinGroupRequestProtocolCollection(1);
        protocols.add(new JoinGroupRequestData.JoinGroupRequestProtocol()
            .setName("range")
            .setMetadata(Utils.toArray(ConsumerProtocol.serializeSubscription(new ConsumerPartitionAssignor.Subscription(
                List.of(fooTopicName),
                null,
                List.of(new TopicPartition(fooTopicName, 0))
            ))))
        );

        Map<String, byte[]> assignments = Map.of(
            memberId1,
            Utils.toArray(ConsumerProtocol.serializeAssignment(new ConsumerPartitionAssignor.Assignment(List.of(
                new TopicPartition(fooTopicName, 0)
            ))))
        );

        // Create a stable classic group with member 1 at generation 0.
        ClassicGroup group = context.createClassicGroup(groupId);
        group.setProtocolName(Optional.of("range"));
        group.add(
            new ClassicGroupMember(
                memberId1,
                Optional.empty(),
                "client-id",
                "client-host",
                10000,
                5000,
                "consumer",
                protocols,
                assignments.get(memberId1)
            )
        );

        group.transitionTo(PREPARING_REBALANCE);
        group.transitionTo(COMPLETING_REBALANCE);
        group.transitionTo(STABLE);

        context.replay(GroupCoordinatorRecordHelpers.newGroupMetadataRecord(group, assignments));
        context.commit();

        // Member 2 joins the classic group with the consumer protocol, upgrading the group and
        // bumping the group epoch to 1.
        context.consumerGroupHeartbeat(
            new ConsumerGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId2)
                .setMemberEpoch(0)
                .setRebalanceTimeoutMs(5000)
                .setServerAssignor("range")
                .setSubscribedTopicNames(List.of(fooTopicName))
                .setTopicPartitions(List.of()));

        // Assignor is scheduled on executor.
        assertTrue(context.executor.isScheduled(GroupMetadataManager.groupTargetAssignmentUpdateKey(groupId)));

        // Simulate a failed write to the log. The group is converted back to the classic group.
        context.rollback();

        // Member 1 leaves the classic group, which becomes empty.
        group = context.groupMetadataManager.getOrMaybeCreateClassicGroup(groupId, false);
        group.remove(memberId1);
        group.transitionTo(PREPARING_REBALANCE);
        group.transitionTo(EMPTY);

        context.replay(GroupCoordinatorRecordHelpers.newEmptyGroupMetadataRecord(group));
        context.commit();

        if (!replaceEmptyClassicGroup) {
            // Delete the classic group.
            List<CoordinatorRecord> records = new ArrayList<>();
            context.groupMetadataManager.createGroupTombstoneRecordsAndCancelTimers(groupId, records);
            records.forEach(context::replay);
            context.commit();
        }

        // Member 2 joins with the streams protocol, creating a new streams group. The stale
        // assignor run is cancelled and replaced.
        context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId2)
                .setMemberEpoch(0)
                .setProcessId("process-id")
                .setRebalanceTimeoutMs(1500)
                .setTopology(topology)
                .setActiveTasks(List.of())
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of()));

        assertEquals(List.of(GroupMetadataManager.groupTargetAssignmentUpdateKey(groupId)), context.executor.cancelledTasks());
        assertTrue(context.executor.isScheduled(GroupMetadataManager.groupTargetAssignmentUpdateKey(groupId)));
    }

    @Test
    public void testStreamsGroupAsyncTargetAssignmentCancelledWhenLastMemberLeaves() {
        String groupId = "fooup";
        String memberId = Uuid.randomUuid().toString();

        String subtopology = "subtopology";
        Uuid fooTopicId = Uuid.randomUuid();
        String fooTopicName = "foo";
        Topology topology = new Topology().setSubtopologies(List.of(
            new Subtopology().setSubtopologyId(subtopology).setSourceTopics(List.of(fooTopicName))
        ));

        MockTaskAssignor assignor = new MockTaskAssignor("sticky");

        CoordinatorMetadataImage metadataImage = new MetadataImageBuilder()
            .addTopic(fooTopicId, fooTopicName, 6)
            .buildCoordinatorMetadataImage();

        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_CONFIG, 0)
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_ASSIGNMENT_INTERVAL_MS_CONFIG, 0)
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, true)
            .withStreamsGroupTaskAssignors(List.of(assignor))
            .withMetadataImage(metadataImage)
            .build();

        // Member joins the group and gets no assignment yet.
        context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId)
                .setMemberEpoch(0)
                .setProcessId("process-id")
                .setRebalanceTimeoutMs(1500)
                .setTopology(topology)
                .setActiveTasks(List.of())
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of()));

        // Assignor for epoch 2 is scheduled on executor.
        assertTrue(context.executor.isScheduled(GroupMetadataManager.groupTargetAssignmentUpdateKey(groupId)));

        // Member leaves the group.
        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result = context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId)
                .setMemberEpoch(LEAVE_GROUP_MEMBER_EPOCH));

        // The member's target assignment is tombstoned.
        assertRecordsEquals(
            List.of(
                StreamsCoordinatorRecordHelpers.newStreamsGroupCurrentAssignmentTombstoneRecord(groupId, memberId),
                StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentTombstoneRecord(groupId, memberId),
                StreamsCoordinatorRecordHelpers.newStreamsGroupMemberTombstoneRecord(groupId, memberId),
                StreamsCoordinatorRecordHelpers.newStreamsGroupMetadataRecord(groupId, 3, computeGroupHash(Map.of(
                    fooTopicName, computeTopicHash(fooTopicName, metadataImage)
                )), 0, AssignmentConfigsImpl.DEFAULT, -1, -1),
                StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentMetadataRecord(groupId, 3, 0L)
            ),
            result.records()
        );

        // The assignor run is cancelled.
        assertEquals(List.of(GroupMetadataManager.groupTargetAssignmentUpdateKey(groupId)), context.executor.cancelledTasks());
    }

    /**
     * Tests that when a static member is replaced while an offloaded assignor run is in flight, the
     * new member inherits the target assignment computed for the old member.
     *
     * @param replaceJoiningMember Whether to replace the static member whose join scheduled the run
     *                             rather than the static member already in the group. The two cases
     *                             differ because the joining member is not yet in the group's static
     *                             members when the run is scheduled.
     */
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testStreamsGroupAsyncTargetAssignmentWithReplacedStaticMember(boolean replaceJoiningMember) {
        String groupId = "fooup";
        String memberId1 = Uuid.randomUuid().toString();
        String memberId2 = Uuid.randomUuid().toString();
        String memberId3 = Uuid.randomUuid().toString();
        String instanceId1 = "instance-id-1";
        String instanceId2 = "instance-id-2";
        String replacedMemberId = replaceJoiningMember ? memberId2 : memberId1;
        String replacedInstanceId = replaceJoiningMember ? instanceId2 : instanceId1;

        String subtopology = "subtopology";
        Uuid fooTopicId = Uuid.randomUuid();
        String fooTopicName = "foo";
        Topology topology = new Topology().setSubtopologies(List.of(
            new Subtopology().setSubtopologyId(subtopology).setSourceTopics(List.of(fooTopicName))
        ));

        MockTaskAssignor assignor = new MockTaskAssignor("sticky");

        CoordinatorMetadataImage metadataImage = new MetadataImageBuilder()
            .addTopic(fooTopicId, fooTopicName, 6)
            .buildCoordinatorMetadataImage();

        long groupMetadataHash = computeGroupHash(Map.of(
            fooTopicName, computeTopicHash(fooTopicName, metadataImage)));

        StreamsGroupMember member1 = streamsGroupMemberBuilderWithDefaults(memberId1)
            .setInstanceId(instanceId1)
            .setMemberEpoch(10)
            .setPreviousMemberEpoch(10)
            .setAssignedTasks(TaskAssignmentTestUtil.mkTasksTupleWithCommonEpoch(TaskRole.ACTIVE, 10,
                TaskAssignmentTestUtil.mkTasks(subtopology, 0, 1, 2, 3, 4, 5)))
            .build();

        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, true)
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_CONFIG, 0)
            .withStreamsGroupTaskAssignors(List.of(assignor))
            .withMetadataImage(metadataImage)
            .withStreamsGroup(new StreamsGroupBuilder(groupId, 10)
                .withMember(member1)
                .withTopology(StreamsTopology.fromHeartbeatRequest(topology))
                .withTargetAssignment(memberId1, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                    TaskAssignmentTestUtil.mkTasks(subtopology, 0, 1, 2, 3, 4, 5)))
                .withTargetAssignmentEpoch(10)
                .withMetadataHash(groupMetadataHash))
            .build();

        // Static member joins the group and gets no assignment yet.
        context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId2)
                .setInstanceId(instanceId2)
                .setMemberEpoch(0)
                .setProcessId("process-id-2")
                .setRebalanceTimeoutMs(1500)
                .setTopology(topology)
                .setActiveTasks(List.of())
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of()));

        // Assignor is scheduled on executor.
        assertTrue(context.executor.isScheduled(GroupMetadataManager.groupTargetAssignmentUpdateKey(groupId)));

        // Static member temporarily leaves the group.
        context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(replacedMemberId)
                .setInstanceId(replacedInstanceId)
                .setMemberEpoch(StreamsGroupHeartbeatRequest.LEAVE_GROUP_STATIC_MEMBER_EPOCH));

        // Static member re-joins the group with a new member id.
        context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId3)
                .setInstanceId(replacedInstanceId)
                .setMemberEpoch(0)
                .setProcessId("process-id-3")
                .setRebalanceTimeoutMs(1500)
                .setTopology(topology)
                .setActiveTasks(List.of())
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of()));

        // Assignor completes on executor.
        assignor.prepareGroupAssignment(Map.of(
            memberId1, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                TaskAssignmentTestUtil.mkTasks(subtopology, 0, 1, 2)
            ),
            memberId2, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                TaskAssignmentTestUtil.mkTasks(subtopology, 3, 4, 5)
            )
        ));

        // The target assignment is written, with the replaced static member id.
        List<MockCoordinatorExecutor.ExecutorResult<CoordinatorRecord>> tasks = context.processTasks();
        assertEquals(1, tasks.size());
        assertEquals(GroupMetadataManager.groupTargetAssignmentUpdateKey(groupId), tasks.get(0).key());
        assertUnorderedRecordsEquals(
            List.of(
                List.of(
                    StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentRecord(groupId, replaceJoiningMember ? memberId1 : memberId3,
                        TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                            TaskAssignmentTestUtil.mkTasks(subtopology, 0, 1, 2)
                        )),
                    StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentRecord(groupId, replaceJoiningMember ? memberId3 : memberId2,
                        TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                            TaskAssignmentTestUtil.mkTasks(subtopology, 3, 4, 5)
                        ))
                ),
                List.of(StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentMetadataRecord(groupId, 11, context.time.milliseconds()))
            ),
            tasks.get(0).result().records()
        );
    }

    @Test
    public void testStreamsGroupAsyncTargetAssignmentWithRemovedMember() {
        String groupId = "fooup";
        String memberId1 = Uuid.randomUuid().toString();
        String memberId2 = Uuid.randomUuid().toString();

        String subtopology = "subtopology";
        Uuid fooTopicId = Uuid.randomUuid();
        String fooTopicName = "foo";
        Topology topology = new Topology().setSubtopologies(List.of(
            new Subtopology().setSubtopologyId(subtopology).setSourceTopics(List.of(fooTopicName))
        ));

        MockTaskAssignor assignor = new MockTaskAssignor("sticky");

        CoordinatorMetadataImage metadataImage = new MetadataImageBuilder()
            .addTopic(fooTopicId, fooTopicName, 6)
            .buildCoordinatorMetadataImage();

        long groupMetadataHash = computeGroupHash(Map.of(
            fooTopicName, computeTopicHash(fooTopicName, metadataImage)));

        StreamsGroupMember member1 = streamsGroupMemberBuilderWithDefaults(memberId1)
            .setMemberEpoch(10)
            .setPreviousMemberEpoch(10)
            .setAssignedTasks(TaskAssignmentTestUtil.mkTasksTupleWithCommonEpoch(TaskRole.ACTIVE, 10,
                TaskAssignmentTestUtil.mkTasks(subtopology, 0, 1, 2, 3, 4, 5)))
            .build();

        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, true)
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_CONFIG, 0)
            .withStreamsGroupTaskAssignors(List.of(assignor))
            .withMetadataImage(metadataImage)
            .withStreamsGroup(new StreamsGroupBuilder(groupId, 10)
                .withMember(member1)
                .withTopology(StreamsTopology.fromHeartbeatRequest(topology))
                .withTargetAssignment(memberId1, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                    TaskAssignmentTestUtil.mkTasks(subtopology, 0, 1, 2, 3, 4, 5)))
                .withTargetAssignmentEpoch(10)
                .withMetadataHash(groupMetadataHash))
            .build();

        // Member 2 joins the group and gets no assignment yet.
        context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId2)
                .setMemberEpoch(0)
                .setProcessId("process-id")
                .setRebalanceTimeoutMs(1500)
                .setTopology(topology)
                .setActiveTasks(List.of())
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of()));

        // Assignor for epoch 11 is scheduled on executor.
        assertTrue(context.executor.isScheduled(GroupMetadataManager.groupTargetAssignmentUpdateKey(groupId)));

        // Member 1 leaves the group.
        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result = context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId1)
                .setMemberEpoch(LEAVE_GROUP_MEMBER_EPOCH));

        // The member's target assignment is tombstoned.
        assertRecordsEquals(
            List.of(
                StreamsCoordinatorRecordHelpers.newStreamsGroupCurrentAssignmentTombstoneRecord(groupId, memberId1),
                StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentTombstoneRecord(groupId, memberId1),
                StreamsCoordinatorRecordHelpers.newStreamsGroupMemberTombstoneRecord(groupId, memberId1),
                StreamsCoordinatorRecordHelpers.newStreamsGroupMetadataRecord(groupId, 12, groupMetadataHash, 0, AssignmentConfigsImpl.DEFAULT, -1, -1)
            ),
            result.records()
        );

        // The group stays non-empty so the assignor run is not cancelled.
        assertTrue(context.executor.isScheduled(GroupMetadataManager.groupTargetAssignmentUpdateKey(groupId)));

        // Assignor completes on executor.
        assignor.prepareGroupAssignment(Map.of(
            memberId1, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                TaskAssignmentTestUtil.mkTasks(subtopology, 0, 1, 2)
            ),
            memberId2, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                TaskAssignmentTestUtil.mkTasks(subtopology, 3, 4, 5)
            )
        ));

        // The target assignment is written, excluding the removed member.
        List<MockCoordinatorExecutor.ExecutorResult<CoordinatorRecord>> tasks = context.processTasks();
        assertEquals(
            List.of(
                new MockCoordinatorExecutor.ExecutorResult<>(
                    GroupMetadataManager.groupTargetAssignmentUpdateKey(groupId),
                    new CoordinatorResult<>(List.of(
                        StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentRecord(groupId, memberId2,
                            TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                                TaskAssignmentTestUtil.mkTasks(subtopology, 3, 4, 5)
                            )),
                        StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentMetadataRecord(groupId, 11, context.time.milliseconds())
                    ))
                )
            ),
            tasks
        );
    }

    @Test
    public void testStreamsGroupAsyncTargetAssignmentWithUpdatedMetadataImage() {
        String groupId = "fooup";
        String memberId1 = Uuid.randomUuid().toString();
        String memberId2 = Uuid.randomUuid().toString();

        String subtopology = "subtopology";
        Uuid fooTopicId = Uuid.randomUuid();
        String fooTopicName = "foo";
        Topology topology = new Topology().setSubtopologies(List.of(
            new Subtopology().setSubtopologyId(subtopology).setSourceTopics(List.of(fooTopicName))
        ));

        StickyTaskAssignor assignor = new StickyTaskAssignor();

        MetadataImage metadataImage = new MetadataImageBuilder()
            .addTopic(fooTopicId, fooTopicName, 6)
            .build();

        long groupMetadataHash = computeGroupHash(Map.of(
            fooTopicName, computeTopicHash(fooTopicName, new KRaftCoordinatorMetadataImage(metadataImage))));

        StreamsGroupMember member1 = streamsGroupMemberBuilderWithDefaults(memberId1)
            .setMemberEpoch(10)
            .setPreviousMemberEpoch(10)
            .setAssignedTasks(TaskAssignmentTestUtil.mkTasksTupleWithCommonEpoch(TaskRole.ACTIVE, 10,
                TaskAssignmentTestUtil.mkTasks(subtopology, 0, 1, 2)))
            .build();

        StreamsGroupMember member2 = streamsGroupMemberBuilderWithDefaults(memberId2)
            .setMemberEpoch(10)
            .setPreviousMemberEpoch(10)
            .setAssignedTasks(TaskAssignmentTestUtil.mkTasksTupleWithCommonEpoch(TaskRole.ACTIVE, 10,
                TaskAssignmentTestUtil.mkTasks(subtopology, 3, 4, 5)))
            .build();

        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, true)
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_CONFIG, 0)
            .withStreamsGroupTaskAssignors(List.of(assignor))
            .withMetadataImage(new KRaftCoordinatorMetadataImage(metadataImage))
            .withStreamsGroup(new StreamsGroupBuilder(groupId, 10)
                .withMember(member1)
                .withMember(member2)
                .withTopology(StreamsTopology.fromHeartbeatRequest(topology))
                .withTargetAssignment(memberId1, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                    TaskAssignmentTestUtil.mkTasks(subtopology, 0, 1, 2)))
                .withTargetAssignment(memberId2, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                    TaskAssignmentTestUtil.mkTasks(subtopology, 3, 4, 5)))
                .withTargetAssignmentEpoch(10)
                .withMetadataHash(groupMetadataHash)
                .withValidatedTopologyEpoch(0)
                .withLastAssignmentConfigs(AssignmentConfigsImpl.DEFAULT))
            .build();

        // Member 2 leaves the group.
        context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId2)
                .setMemberEpoch(LEAVE_GROUP_MEMBER_EPOCH));

        // Member 1 heartbeats.
        context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId1)
                .setMemberEpoch(10));

        // Assignor for epoch 11 is scheduled on executor.
        assertTrue(context.executor.isScheduled(GroupMetadataManager.groupTargetAssignmentUpdateKey(groupId)));

        assertEquals(6, context.groupMetadataManager.streamsGroup(groupId).configuredTopology().get()
            .subtopologies().get().get(subtopology).numberOfTasks());

        // The metadata image is updated.
        MetadataDelta delta = new MetadataDelta.Builder()
            .setImage(metadataImage)
            .build();
        delta.replay(new PartitionRecord().setTopicId(fooTopicId).setPartitionId(6));
        delta.replay(new PartitionRecord().setTopicId(fooTopicId).setPartitionId(7));
        context.groupMetadataManager.onMetadataUpdate(
            new KRaftCoordinatorMetadataDelta(delta),
            new KRaftCoordinatorMetadataImage(delta.apply(MetadataProvenance.EMPTY))
        );

        // Member 1 heartbeats again. The configured topology is updated.
        context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId1)
                .setMemberEpoch(10));

        assertEquals(8, context.groupMetadataManager.streamsGroup(groupId).configuredTopology().get()
            .subtopologies().get().get(subtopology).numberOfTasks());

        // The target assignment is written, computed from the configured topology from when the run was scheduled.
        assertEquals(
            List.of(
                new MockCoordinatorExecutor.ExecutorResult<>(
                    GroupMetadataManager.groupTargetAssignmentUpdateKey(groupId),
                    new CoordinatorResult<>(List.of(
                        StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentRecord(groupId, memberId1,
                            TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                                TaskAssignmentTestUtil.mkTasks(subtopology, 0, 1, 2, 3, 4, 5)
                            )),
                        StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentMetadataRecord(groupId, 11, context.time.milliseconds())
                    ))
                )
            ),
            context.processTasks()
        );
    }

    @Test
    public void testStreamsGroupAsyncTargetAssignmentWithOffloadDisabledWhileInFlight() {
        String groupId = "fooup";
        String memberId1 = Uuid.randomUuid().toString();
        String memberId2 = Uuid.randomUuid().toString();

        String subtopology = "subtopology";
        Uuid fooTopicId = Uuid.randomUuid();
        String fooTopicName = "foo";
        Topology topology = new Topology().setSubtopologies(List.of(
            new Subtopology().setSubtopologyId(subtopology).setSourceTopics(List.of(fooTopicName))
        ));

        MockTaskAssignor assignor = new MockTaskAssignor("sticky");

        CoordinatorMetadataImage metadataImage = new MetadataImageBuilder()
            .addTopic(fooTopicId, fooTopicName, 6)
            .buildCoordinatorMetadataImage();

        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_CONFIG, 0)
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_ASSIGNMENT_INTERVAL_MS_CONFIG, 0)
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, true)
            .withStreamsGroupTaskAssignors(List.of(assignor))
            .withMetadataImage(metadataImage)
            .build();

        // Member 1 joins the group and gets no assignment yet.
        context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId1)
                .setMemberEpoch(0)
                .setProcessId("process-id")
                .setRebalanceTimeoutMs(1500)
                .setTopology(topology)
                .setActiveTasks(List.of())
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of()));

        // Assignor for epoch 2 is scheduled on executor.
        assertTrue(context.executor.isScheduled(GroupMetadataManager.groupTargetAssignmentUpdateKey(groupId)));

        // Assignor offloading is disabled for the group.
        Properties groupConfig = new Properties();
        groupConfig.put(GroupConfig.STREAMS_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, false);
        context.updateGroupConfig(groupId, groupConfig);

        // Member 1 heartbeats while the run is in flight. The target assignment is not
        // computed in the heartbeat.
        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result2 = context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId1)
                .setMemberEpoch(1));

        assertResponseEquals(
            new StreamsGroupHeartbeatResponseData()
                .setMemberId(memberId1)
                .setMemberEpoch(1)
                .setHeartbeatIntervalMs(5000)
                .setStatus(List.of(new StreamsGroupHeartbeatResponseData.Status()
                    .setStatusCode(Status.ASSIGNMENT_DELAYED.code())
                    .setStatusDetail("Assignment calculation is in progress.")))
                .setTaskOffsetIntervalMs(60_000)
                .setAcceptableRecoveryLag(10_000),
            result2.response().data()
        );
        assertEquals(List.of(), result2.records());

        // Assignor completes on executor.
        assignor.prepareGroupAssignment(Map.of(
            memberId1, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                TaskAssignmentTestUtil.mkTasks(subtopology, 0, 1, 2, 3, 4, 5)
            )
        ));

        // The target assignment is written.
        List<MockCoordinatorExecutor.ExecutorResult<CoordinatorRecord>> tasks = context.processTasks();
        assertEquals(
            List.of(
                new MockCoordinatorExecutor.ExecutorResult<>(
                    GroupMetadataManager.groupTargetAssignmentUpdateKey(groupId),
                    new CoordinatorResult<>(List.of(
                        StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentRecord(groupId, memberId1,
                            TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                                TaskAssignmentTestUtil.mkTasks(subtopology, 0, 1, 2, 3, 4, 5)
                            )),
                        StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentMetadataRecord(groupId, 2, context.time.milliseconds())
                    ))
                )
            ),
            tasks
        );

        // Member 2 joins the group. The target assignment for epoch 3 is computed in the heartbeat.
        assignor.prepareGroupAssignment(Map.of(
            memberId1, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                TaskAssignmentTestUtil.mkTasks(subtopology, 0, 1, 2)
            ),
            memberId2, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                TaskAssignmentTestUtil.mkTasks(subtopology, 3, 4, 5)
            )
        ));
        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result3 = context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId2)
                .setMemberEpoch(0)
                .setProcessId("process-id")
                .setRebalanceTimeoutMs(1500)
                .setTopology(topology)
                .setActiveTasks(List.of())
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of()));

        assertResponseEquals(
            new StreamsGroupHeartbeatResponseData()
                .setMemberId(memberId2)
                .setMemberEpoch(3)
                .setHeartbeatIntervalMs(5000)
                .setActiveTasks(List.of(
                    new StreamsGroupHeartbeatResponseData.TaskIds()
                        .setSubtopologyId(subtopology)
                        .setPartitions(List.of(3, 4, 5))
                ))
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of())
                .setEndpointInformationEpoch(0)
                .setTaskOffsetIntervalMs(60_000)
                .setAcceptableRecoveryLag(10_000),
            result3.response().data()
        );

        StreamsGroupMember expectedMember2 = streamsGroupMemberBuilderWithDefaults(memberId2)
            .setMemberEpoch(3)
            .setPreviousMemberEpoch(0)
            .setAssignedTasks(TaskAssignmentTestUtil.mkTasksTupleWithCommonEpoch(TaskRole.ACTIVE, 3,
                TaskAssignmentTestUtil.mkTasks(subtopology, 3, 4, 5)))
            .build();

        assertUnorderedRecordsEquals(
            List.of(
                List.of(StreamsCoordinatorRecordHelpers.newStreamsGroupMemberRecord(groupId, expectedMember2)),
                List.of(StreamsCoordinatorRecordHelpers.newStreamsGroupMetadataRecord(groupId, 3, computeGroupHash(Map.of(
                    fooTopicName, computeTopicHash(fooTopicName, metadataImage)
                )), 0, AssignmentConfigsImpl.DEFAULT, -1, -1)),
                List.of(
                    StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentRecord(groupId, memberId1,
                        TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                            TaskAssignmentTestUtil.mkTasks(subtopology, 0, 1, 2)
                        )),
                    StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentRecord(groupId, memberId2,
                        TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                            TaskAssignmentTestUtil.mkTasks(subtopology, 3, 4, 5)
                        ))
                ),
                List.of(StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentMetadataRecord(groupId, 3, context.time.milliseconds())),
                List.of(StreamsCoordinatorRecordHelpers.newStreamsGroupCurrentAssignmentRecord(groupId, expectedMember2))
            ),
            result3.records()
        );

        // Assignor is not scheduled on executor.
        assertFalse(context.executor.isScheduled(GroupMetadataManager.groupTargetAssignmentUpdateKey(groupId)));
    }

    @Test
    public void testStreamsGroupAsyncTargetAssignmentWithDeletedGroup() {
        String groupId = "fooup";
        String memberId = Uuid.randomUuid().toString();

        String subtopology = "subtopology";
        Uuid fooTopicId = Uuid.randomUuid();
        String fooTopicName = "foo";
        Topology topology = new Topology().setSubtopologies(List.of(
            new Subtopology().setSubtopologyId(subtopology).setSourceTopics(List.of(fooTopicName))
        ));

        MockTaskAssignor assignor = new MockTaskAssignor("sticky");

        CoordinatorMetadataImage metadataImage = new MetadataImageBuilder()
            .addTopic(fooTopicId, fooTopicName, 6)
            .buildCoordinatorMetadataImage();

        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_CONFIG, 0)
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_ASSIGNMENT_INTERVAL_MS_CONFIG, 0)
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, true)
            .withStreamsGroupTaskAssignors(List.of(assignor))
            .withMetadataImage(metadataImage)
            .build();

        // Member joins the group and gets no assignment yet.
        context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId)
                .setMemberEpoch(0)
                .setProcessId("process-id")
                .setRebalanceTimeoutMs(1500)
                .setTopology(topology)
                .setActiveTasks(List.of())
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of()));

        // Assignor is scheduled on executor.
        assertTrue(context.executor.isScheduled(GroupMetadataManager.groupTargetAssignmentUpdateKey(groupId)));

        // Delete the group.
        List<CoordinatorRecord> records = new ArrayList<>();
        context.groupMetadataManager.createGroupTombstoneRecordsAndCancelTimers(groupId, records);
        records.forEach(context::replay);
        context.commit();

        // Assignor completes on executor.
        assignor.prepareGroupAssignment(Map.of(
            memberId, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                TaskAssignmentTestUtil.mkTasks(subtopology, 0, 1, 2, 3, 4, 5)
            )
        ));

        // No records are written.
        List<MockCoordinatorExecutor.ExecutorResult<CoordinatorRecord>> tasks = context.processTasks();
        assertEquals(
            List.of(
                new MockCoordinatorExecutor.ExecutorResult<>(
                    GroupMetadataManager.groupTargetAssignmentUpdateKey(groupId),
                    new CoordinatorResult<>(List.of()) // Empty records because group was deleted
                )
            ),
            tasks
        );
    }
}
