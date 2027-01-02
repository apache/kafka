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
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.common.errors.FencedMemberEpochException;
import org.apache.kafka.common.errors.GroupIdNotFoundException;
import org.apache.kafka.common.errors.GroupMaxSizeReachedException;
import org.apache.kafka.common.errors.InvalidRequestException;
import org.apache.kafka.common.errors.StreamsInvalidTopologyEpochException;
import org.apache.kafka.common.errors.UnknownMemberIdException;
import org.apache.kafka.common.errors.UnknownServerException;
import org.apache.kafka.common.message.ConsumerGroupHeartbeatRequestData;
import org.apache.kafka.common.message.CreateTopicsRequestData.CreatableTopic;
import org.apache.kafka.common.message.JoinGroupRequestData;
import org.apache.kafka.common.message.StreamsGroupDescribeResponseData;
import org.apache.kafka.common.message.StreamsGroupHeartbeatRequestData;
import org.apache.kafka.common.message.StreamsGroupHeartbeatRequestData.CopartitionGroup;
import org.apache.kafka.common.message.StreamsGroupHeartbeatRequestData.Subtopology;
import org.apache.kafka.common.message.StreamsGroupHeartbeatRequestData.TopicInfo;
import org.apache.kafka.common.message.StreamsGroupHeartbeatRequestData.Topology;
import org.apache.kafka.common.message.StreamsGroupHeartbeatResponseData;
import org.apache.kafka.common.metadata.PartitionRecord;
import org.apache.kafka.common.metadata.RemoveTopicRecord;
import org.apache.kafka.common.metadata.TopicRecord;
import org.apache.kafka.common.protocol.ByteBufferAccessor;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.protocol.MessageUtil;
import org.apache.kafka.common.requests.StreamsGroupHeartbeatRequest;
import org.apache.kafka.common.requests.StreamsGroupHeartbeatResponse.Status;
import org.apache.kafka.common.utils.LogCaptureAppender;
import org.apache.kafka.common.utils.Utils;
import org.apache.kafka.coordinator.common.runtime.CoordinatorMetadataImage;
import org.apache.kafka.coordinator.common.runtime.CoordinatorRecord;
import org.apache.kafka.coordinator.common.runtime.CoordinatorResult;
import org.apache.kafka.coordinator.common.runtime.KRaftCoordinatorMetadataDelta;
import org.apache.kafka.coordinator.common.runtime.KRaftCoordinatorMetadataImage;
import org.apache.kafka.coordinator.common.runtime.MetadataImageBuilder;
import org.apache.kafka.coordinator.common.runtime.MockCoordinatorExecutor;
import org.apache.kafka.coordinator.common.runtime.MockCoordinatorTimer.ExpiredTimeout;
import org.apache.kafka.coordinator.common.runtime.MockCoordinatorTimer.ScheduledTimeout;
import org.apache.kafka.coordinator.group.Group.GroupType;
import org.apache.kafka.coordinator.group.StreamsGroupTestUtil.StreamsTopicFixture;
import org.apache.kafka.coordinator.group.api.streams.assignor.MemberAssignment;
import org.apache.kafka.coordinator.group.api.streams.assignor.TaskAssignor;
import org.apache.kafka.coordinator.group.api.streams.assignor.TaskAssignorException;
import org.apache.kafka.coordinator.group.classic.ClassicGroup;
import org.apache.kafka.coordinator.group.classic.ClassicGroupMember;
import org.apache.kafka.coordinator.group.generated.StreamsGroupMemberMetadataValue.Endpoint;
import org.apache.kafka.coordinator.group.generated.StreamsGroupMetadataKey;
import org.apache.kafka.coordinator.group.generated.StreamsGroupMetadataValue;
import org.apache.kafka.coordinator.group.generated.StreamsGroupTargetAssignmentMemberKey;
import org.apache.kafka.coordinator.group.generated.StreamsGroupTopologyKey;
import org.apache.kafka.coordinator.group.generated.StreamsGroupTopologyValue;
import org.apache.kafka.coordinator.group.streams.AssignmentRefiner;
import org.apache.kafka.coordinator.group.streams.AssignmentRefinerImpl;
import org.apache.kafka.coordinator.group.streams.MemberTaskOffsets;
import org.apache.kafka.coordinator.group.streams.MockAssignmentRefiner;
import org.apache.kafka.coordinator.group.streams.MockTaskAssignor;
import org.apache.kafka.coordinator.group.streams.StreamsCoordinatorRecordHelpers;
import org.apache.kafka.coordinator.group.streams.StreamsGroup;
import org.apache.kafka.coordinator.group.streams.StreamsGroup.StreamsGroupState;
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
import org.apache.kafka.image.MetadataDelta;
import org.apache.kafka.image.MetadataImage;
import org.apache.kafka.image.MetadataProvenance;
import org.apache.kafka.server.common.ApiMessageAndVersion;

import org.apache.logging.log4j.Level;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static org.apache.kafka.common.requests.ConsumerGroupHeartbeatRequest.LEAVE_GROUP_MEMBER_EPOCH;
import static org.apache.kafka.coordinator.group.Assertions.assertRecordEquals;
import static org.apache.kafka.coordinator.group.Assertions.assertRecordsEquals;
import static org.apache.kafka.coordinator.group.Assertions.assertResponseEquals;
import static org.apache.kafka.coordinator.group.Assertions.assertUnorderedRecordsEquals;
import static org.apache.kafka.coordinator.group.GroupMetadataManager.groupRebalanceTimeoutKey;
import static org.apache.kafka.coordinator.group.GroupMetadataManager.groupSessionTimeoutKey;
import static org.apache.kafka.coordinator.group.GroupMetadataManagerTestContext.DEFAULT_CLIENT_ADDRESS;
import static org.apache.kafka.coordinator.group.GroupMetadataManagerTestContext.DEFAULT_CLIENT_ID;
import static org.apache.kafka.coordinator.group.GroupMetadataManagerTestContext.DEFAULT_PROCESS_ID;
import static org.apache.kafka.coordinator.group.GroupMetadataManagerTestUtils.assertReplayWithOtherGroupType;
import static org.apache.kafka.coordinator.group.GroupMetadataManagerTestUtils.groupRecordsWithOtherGroupType;
import static org.apache.kafka.coordinator.group.GroupMetadataManagerTestUtils.streamsGroupMemberBuilderWithDefaults;
import static org.apache.kafka.coordinator.group.StreamsGroupTestUtil.mkResponseTasks;
import static org.apache.kafka.coordinator.group.StreamsGroupTestUtil.streamsTopicFixture;
import static org.apache.kafka.coordinator.group.Utils.computeGroupHash;
import static org.apache.kafka.coordinator.group.Utils.computeTopicHash;
import static org.apache.kafka.coordinator.group.classic.ClassicGroupState.COMPLETING_REBALANCE;
import static org.apache.kafka.coordinator.group.classic.ClassicGroupState.EMPTY;
import static org.apache.kafka.coordinator.group.classic.ClassicGroupState.PREPARING_REBALANCE;
import static org.apache.kafka.coordinator.group.classic.ClassicGroupState.STABLE;
import static org.apache.kafka.coordinator.group.streams.TaskAssignmentTestUtil.mkTasksTuple;
import static org.apache.kafka.coordinator.group.streams.TaskAssignmentTestUtil.mkTasksTupleWithCommonEpoch;
import static org.apache.kafka.coordinator.group.streams.TaskAssignmentTestUtil.mkTasksTupleWithEpochs;
import static org.apache.kafka.coordinator.group.streams.TaskAssignmentTestUtil.mkTasksWithEpochs;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Tests streams groups in {@link GroupMetadataManager}.
 */
public class GroupMetadataManagerStreamsGroupTest {
    @Test
    public void testStreamsGroupMemberCanRejoinWithEpochZero() {
        String groupId = "fooup";
        String memberId = Uuid.randomUuid().toString();
        String subtopology1 = "subtopology1";
        Uuid fooTopicId = Uuid.randomUuid();
        String fooTopicName = "foo";
        Topology topology = new Topology()
            .setEpoch(1)
            .setSubtopologies(List.of(
                new Subtopology().setSubtopologyId(subtopology1).setSourceTopics(List.of(fooTopicName))
            ));

        CoordinatorMetadataImage metadataImage = new MetadataImageBuilder()
            .addTopic(fooTopicId, fooTopicName, 3)
            .addRacks()
            .buildCoordinatorMetadataImage();

        long fooTopicHash = computeTopicHash(fooTopicName, metadataImage);

        MockTaskAssignor assignor = new MockTaskAssignor("sticky");
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroupTaskAssignors(List.of(assignor))
            .withMetadataImage(metadataImage)
            .build();

        // Set up a Streams group member with epoch 100.
        StreamsGroupMember member = streamsGroupMemberBuilderWithDefaults(memberId)
            .setMemberEpoch(100)
            .setPreviousMemberEpoch(99)
            .setTopologyEpoch(1)
            .setAssignedTasks(mkTasksTupleWithCommonEpoch(TaskRole.ACTIVE, 100, TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1, 2)))
            .build();

        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupMemberRecord(groupId, member));
        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupTopologyRecord(groupId, topology));
        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupMetadataRecord(groupId, 100, computeGroupHash(Map.of(
            fooTopicName, fooTopicHash
        )), 1, AssignmentConfigsImpl.DEFAULT, -1, -1));
        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentRecord(groupId, memberId,
            TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1, 2)
            )));
        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentMetadataRecord(groupId, 100, 12345L));
        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupCurrentAssignmentRecord(groupId, member));

        // Member rejoins with epoch=0 - should succeed per KIP-848.
        // Since the topology/metadata hasn't changed, group epoch stays at 100.
        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result = context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId)
                .setMemberEpoch(0)
                .setRebalanceTimeoutMs(1500)
                .setTopology(topology)
                .setActiveTasks(List.of())
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of()));

        assertResponseEquals(
            new StreamsGroupHeartbeatResponseData()
                .setMemberId(memberId)
                .setMemberEpoch(100)
                .setHeartbeatIntervalMs(5000)
                .setActiveTasks(List.of(
                    new StreamsGroupHeartbeatResponseData.TaskIds()
                        .setSubtopologyId(subtopology1)
                        .setPartitions(List.of(0, 1, 2))))
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of())
                .setStatus(List.of())
                .setTaskOffsetIntervalMs(60_000)
                .setAcceptableRecoveryLag(10_000),
            result.response().data()
        );
    }

    @Test
    public void testOnLoadedWithStreamsGroup() {
        Uuid fooTopicId = Uuid.randomUuid();
        String fooTopicName = "foo";
        Uuid barTopicId = Uuid.randomUuid();
        String barTopicName = "bar";

        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withMetadataImage(new KRaftCoordinatorMetadataImage(new MetadataImageBuilder()
                .addTopic(fooTopicId, fooTopicName, 6)
                .addTopic(barTopicId, barTopicName, 3)
                .build()))
            .withStreamsGroup(new StreamsGroupBuilder("foo", 10)
                .withMember(new StreamsGroupMember.Builder("foo-1")
                    .setState(org.apache.kafka.coordinator.group.streams.MemberState.UNREVOKED_TASKS)
                    .setMemberEpoch(9)
                    .setPreviousMemberEpoch(9)
                    .setProcessId("process-id")
                    .setRackId(null)
                    .setInstanceId(null)
                    .setRebalanceTimeoutMs(100)
                    .setClientTags(new HashMap<>())
                    .setTopologyEpoch(1)
                    .setUserEndpoint(new Endpoint().setHost("localhost").setPort(1500))
                    .setClientId(DEFAULT_CLIENT_ID)
                    .setClientHost(DEFAULT_CLIENT_ADDRESS.toString())
                    .setAssignedTasks(mkTasksTupleWithCommonEpoch(TaskRole.ACTIVE, 9,
                        TaskAssignmentTestUtil.mkTasks(fooTopicName, 0, 1, 2)))
                    .setTasksPendingRevocation(mkTasksTupleWithCommonEpoch(TaskRole.ACTIVE, 9,
                        TaskAssignmentTestUtil.mkTasks(fooTopicName, 3, 4, 5)))
                    .build())
                .withMember(new StreamsGroupMember.Builder("foo-2")
                    .setState(org.apache.kafka.coordinator.group.streams.MemberState.STABLE)
                    .setMemberEpoch(10)
                    .setPreviousMemberEpoch(10)
                    .setProcessId("process-id")
                    .setRackId(null)
                    .setInstanceId(null)
                    .setAssignedTasks(TasksTupleWithEpochs.EMPTY)
                    .setTasksPendingRevocation(TasksTupleWithEpochs.EMPTY)
                    .setRebalanceTimeoutMs(100)
                    .setClientTags(new HashMap<>())
                    .setTopologyEpoch(1)
                    .setUserEndpoint(new Endpoint().setHost("localhost").setPort(1500))
                    .setClientId(DEFAULT_CLIENT_ID)
                    .setClientHost(DEFAULT_CLIENT_ADDRESS.toString())
                    .build())
                .withTargetAssignment("foo-1", TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                    TaskAssignmentTestUtil.mkTasks(fooTopicName, 3, 4, 5)))
                .withTargetAssignmentEpoch(10))
            .build();

        // Let's assume that all the records have been replayed and now
        // onLoaded is called to signal it.
        context.groupMetadataManager.onLoaded();

        // All members should have a session timeout in place.
        assertNotNull(context.timer.timeout(groupSessionTimeoutKey("foo", "foo-1")));
        assertNotNull(context.timer.timeout(groupSessionTimeoutKey("foo", "foo-2")));

        // foo-1 should also have a revocation timeout in place.
        assertNotNull(context.timer.timeout(groupRebalanceTimeoutKey("foo", "foo-1")));
    }

    @Test
    public void testUpdateStreamsGroupSizeCounter() {
        List<String> groupIds = new ArrayList<>();
        IntStream.range(0, 5).forEach(i -> groupIds.add("group-" + i));
        List<String> streamsMemberIds = List.of("streams-member-id-0", "streams-member-id-1", "streams-member-id-2", "streams-member-id-3");

        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroup(new StreamsGroupBuilder(groupIds.get(0), 10)) // Empty group
            .withStreamsGroup(new StreamsGroupBuilder(groupIds.get(1), 10) // Stable group
                .withTargetAssignmentEpoch(10)
                .withTopology(new StreamsTopology(1, Map.of()))
                .withValidatedTopologyEpoch(1)
                .withMember(streamsGroupMemberBuilderWithDefaults(streamsMemberIds.get(0))
                    .setMemberEpoch(10)
                    .build()))
            .withStreamsGroup(new StreamsGroupBuilder(groupIds.get(2), 10) // Assigning group
                .withTargetAssignmentEpoch(9)
                .withTopology(new StreamsTopology(1, Map.of()))
                .withValidatedTopologyEpoch(1)
                .withMember(streamsGroupMemberBuilderWithDefaults(streamsMemberIds.get(1))
                    .setMemberEpoch(9)
                    .build()))
            .withStreamsGroup(new StreamsGroupBuilder(groupIds.get(3), 10) // Reconciling group
                .withTargetAssignmentEpoch(10)
                .withTopology(new StreamsTopology(1, Map.of()))
                .withValidatedTopologyEpoch(1)
                .withMember(streamsGroupMemberBuilderWithDefaults(streamsMemberIds.get(2))
                    .setMemberEpoch(9)
                    .build()))
            .withStreamsGroup(new StreamsGroupBuilder(groupIds.get(4), 10) // NotReady group
                .withTargetAssignmentEpoch(10)
                .withTopology(new StreamsTopology(1, Map.of()))
                .withMember(streamsGroupMemberBuilderWithDefaults(streamsMemberIds.get(3))
                    .build()))
            .build();

        context.groupMetadataManager.updateGroupSizeCounter();
        verify(context.metrics, times(1)).setStreamsGroupGauges(eq(Utils.mkMap(
            Utils.mkEntry(StreamsGroup.StreamsGroupState.EMPTY, 1L),
            Utils.mkEntry(StreamsGroup.StreamsGroupState.ASSIGNING, 1L),
            Utils.mkEntry(StreamsGroup.StreamsGroupState.RECONCILING, 1L),
            Utils.mkEntry(StreamsGroup.StreamsGroupState.NOT_READY, 1L),
            Utils.mkEntry(StreamsGroup.StreamsGroupState.STABLE, 1L)
        )));

        context.groupMetadataManager.getStreamsGroupOrThrow(groupIds.get(1))
            .removeMember(streamsMemberIds.get(0));
        context.groupMetadataManager.getStreamsGroupOrThrow(groupIds.get(3))
            .updateMember(streamsGroupMemberBuilderWithDefaults(streamsMemberIds.get(2)).setMemberEpoch(10).build());

        context.groupMetadataManager.updateGroupSizeCounter();
        verify(context.metrics, times(1)).setStreamsGroupGauges(eq(Utils.mkMap(
            Utils.mkEntry(StreamsGroup.StreamsGroupState.EMPTY, 2L),
            Utils.mkEntry(StreamsGroup.StreamsGroupState.ASSIGNING, 1L),
            Utils.mkEntry(StreamsGroup.StreamsGroupState.NOT_READY, 1L),
            Utils.mkEntry(StreamsGroup.StreamsGroupState.STABLE, 1L)
        )));
    }

    @Test
    public void testStreamsGroupDeleteCancelsInitialRebalanceTimer() {
        String groupId = "streams-group-id";
        String memberId = Uuid.randomUuid().toString();
        String subtopology1 = "subtopology1";
        String fooTopicName = "foo";
        Uuid fooTopicId = Uuid.randomUuid();
        Topology topology = new Topology().setSubtopologies(List.of(
            new Subtopology().setSubtopologyId(subtopology1).setSourceTopics(List.of(fooTopicName))
        ));

        MockTaskAssignor assignor = new MockTaskAssignor("sticky");
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroupTaskAssignors(List.of(assignor))
            .withMetadataImage(new MetadataImageBuilder()
                .addTopic(fooTopicId, fooTopicName, 2)
                .buildCoordinatorMetadataImage())
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_CONFIG, 1000)
            .build();

        assignor.prepareGroupAssignment(
            Map.of(memberId, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE, TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1))));

        context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId)
                .setMemberEpoch(0)
                .setRebalanceTimeoutMs(1500)
                .setTopology(topology)
                .setActiveTasks(List.of())
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of()));

        String timerKey = GroupMetadataManager.streamsInitialRebalanceKey(groupId);
        assertTrue(context.timer.isScheduled(timerKey), "Timer should be scheduled after first member joins");

        List<CoordinatorRecord> records = new ArrayList<>();
        context.groupMetadataManager.createGroupTombstoneRecordsAndCancelTimers(groupId, records);

        assertFalse(context.timer.isScheduled(timerKey), "Timer should be cancelled after group deletion");

        List<CoordinatorRecord> expectedRecords = List.of(
            StreamsCoordinatorRecordHelpers.newStreamsGroupCurrentAssignmentTombstoneRecord(groupId, memberId),
            StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentTombstoneRecord(groupId, memberId),
            StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentMetadataTombstoneRecord(groupId),
            StreamsCoordinatorRecordHelpers.newStreamsGroupMemberTombstoneRecord(groupId, memberId),
            StreamsCoordinatorRecordHelpers.newStreamsGroupTopologyRecordTombstone(groupId),
            StreamsCoordinatorRecordHelpers.newStreamsGroupEpochTombstoneRecord(groupId)
        );
        assertEquals(expectedRecords, records);
    }

    @Test
    public void testUnknownStreamsGroupId() {
        String groupId = "fooup";
        String memberId = Uuid.randomUuid().toString();

        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .build();

        GroupIdNotFoundException e = assertThrows(GroupIdNotFoundException.class, () ->
            context.streamsGroupHeartbeat(
                new StreamsGroupHeartbeatRequestData()
                    .setGroupId(groupId)
                    .setMemberId(memberId)
                    .setMemberEpoch(100) // Epoch must be > 0.
                    .setRebalanceTimeoutMs(1500)
                    .setActiveTasks(List.of())
                    .setStandbyTasks(List.of())
                    .setWarmupTasks(List.of())));
        assertEquals("Streams group fooup not found.", e.getMessage());
    }

    @Test
    public void testUnknownMemberIdJoinsStreamsGroup() {
        String groupId = "fooup";
        String memberId = Uuid.randomUuid().toString();
        Topology topology = new Topology();

        MockTaskAssignor assignor = new MockTaskAssignor("sticky");
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroupTaskAssignors(List.of(assignor))
            .build();

        assignor.prepareGroupAssignment(Map.of(memberId, TasksTuple.EMPTY));

        // A first member joins to create the group.
        context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId)
                .setMemberEpoch(0)
                .setRebalanceTimeoutMs(1500)
                .setTopology(topology)
                .setActiveTasks(List.of())
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of()));

        // The second member is rejected because the member id is unknown and
        // the member epoch is not zero.
        final String memberId2 = Uuid.randomUuid().toString();
        UnknownMemberIdException e = assertThrows(UnknownMemberIdException.class, () ->
            context.streamsGroupHeartbeat(
                new StreamsGroupHeartbeatRequestData()
                    .setGroupId(groupId)
                    .setMemberId(memberId2)
                    .setMemberEpoch(1)
                    .setRebalanceTimeoutMs(1500)
                    .setActiveTasks(List.of())
                    .setStandbyTasks(List.of())
                    .setWarmupTasks(List.of())));
        assertEquals(String.format("Member %s is not a member of group %s.", memberId2, groupId), e.getMessage());
    }

    @Test
    public void testStreamsGroupUsesBrokerDefaultAssignorWhenGroupUnset() {
        // The broker registers two assignors; the first ("sticky") is the default.
        MockTaskAssignor defaultAssignor = new MockTaskAssignor("sticky");
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroupTaskAssignors(List.of(defaultAssignor, new MockTaskAssignor("custom")))
            .build();

        // The group does not select an assignor (streams.assignor.name is unset).
        assertSame(defaultAssignor, context.groupMetadataManager.streamsGroupAssignor("fooup", true));
    }

    @Test
    public void testStreamsGroupDefaultsToFirstAssignorWhenNoStickyConfigured() {
        // The broker registers only a custom assignor (no built-in "sticky"); it is the default.
        MockTaskAssignor customAssignor = new MockTaskAssignor("custom");
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroupTaskAssignors(List.of(customAssignor))
            .build();

        // Resolution must not assume that a "sticky" assignor is registered.
        assertSame(customAssignor, context.groupMetadataManager.streamsGroupAssignor("fooup", true));
    }

    @Test
    public void testStreamsGroupAssignorSelectedByGroupConfig() {
        String groupId = "fooup";

        MockTaskAssignor customAssignor = new MockTaskAssignor("custom");
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroupTaskAssignors(List.of(new MockTaskAssignor("sticky"), customAssignor))
            .build();

        // The group selects the custom assignor by name.
        Properties groupConfig = new Properties();
        groupConfig.setProperty(GroupConfig.STREAMS_ASSIGNOR_NAME_CONFIG, "custom");
        context.updateGroupConfig(groupId, groupConfig);

        assertSame(customAssignor, context.groupMetadataManager.streamsGroupAssignor(groupId, true));
    }

    @Test
    public void testStreamsGroupAssignorFallsBackToDefaultWhenUnavailable() {
        String groupId = "fooup";

        MockTaskAssignor defaultAssignor = new MockTaskAssignor("sticky");
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroupTaskAssignors(List.of(defaultAssignor, new MockTaskAssignor("custom")))
            .build();

        // The group selects an assignor that is not registered on the broker.
        Properties groupConfig = new Properties();
        groupConfig.setProperty(GroupConfig.STREAMS_ASSIGNOR_NAME_CONFIG, "does-not-exist");
        context.updateGroupConfig(groupId, groupConfig);

        try (LogCaptureAppender appender = LogCaptureAppender.createAndRegister(GroupMetadataManager.class)) {
            // The coordinator falls back to the default (first) assignor.
            assertSame(defaultAssignor, context.groupMetadataManager.streamsGroupAssignor(groupId, true));

            // A warning names the unavailable assignor and the fallback.
            assertEquals(1, appender.getMessages(Level.WARN).stream()
                .filter(msg -> msg.contains("The configured task assignor 'does-not-exist' is not available"))
                .count());
        }

        try (LogCaptureAppender appender = LogCaptureAppender.createAndRegister(GroupMetadataManager.class)) {
            // Read-only paths such as describe resolve the same fallback without warning.
            assertSame(defaultAssignor, context.groupMetadataManager.streamsGroupAssignor(groupId, false));

            assertEquals(List.of(), appender.getMessages(Level.WARN));
        }
    }

    @Test
    public void testStreamsGroupMemberEpochValidation() {
        String groupId = "fooup";
        String memberId = Uuid.randomUuid().toString();
        String subtopology1 = "subtopology1";
        String fooTopicName = "foo";
        Uuid fooTopicId = Uuid.randomUuid();
        Topology topology = new Topology().setSubtopologies(List.of(
            new Subtopology().setSubtopologyId(subtopology1).setSourceTopics(List.of(fooTopicName))
        ));

        MockTaskAssignor assignor = new MockTaskAssignor("sticky");
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroupTaskAssignors(List.of(assignor))
            .withMetadataImage(new MetadataImageBuilder()
                .addTopic(fooTopicId, fooTopicName, 6)
                .buildCoordinatorMetadataImage())
            .build();
        assignor.prepareGroupAssignment(Map.of(memberId, TasksTuple.EMPTY));

        StreamsGroupMember member = streamsGroupMemberBuilderWithDefaults(memberId)
            .setMemberEpoch(100)
            .setPreviousMemberEpoch(99)
            .setAssignedTasks(mkTasksTupleWithCommonEpoch(TaskRole.ACTIVE, 100, TaskAssignmentTestUtil.mkTasks(subtopology1, 1, 2, 3)))
            .build();

        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupMemberRecord(groupId, member));

        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupMetadataRecord(groupId, 100, 0, 0, AssignmentConfigsImpl.DEFAULT, -1, -1));

        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupTopologyRecord(groupId, topology));

        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentRecord(groupId, memberId,
            TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                TaskAssignmentTestUtil.mkTasks(subtopology1, 1, 2, 3)
            )));

        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentMetadataRecord(groupId, 100, 12345L));

        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupCurrentAssignmentRecord(groupId, member));

        // Member epoch is greater than the expected epoch.
        FencedMemberEpochException e1 = assertThrows(FencedMemberEpochException.class, () ->
            context.streamsGroupHeartbeat(
                new StreamsGroupHeartbeatRequestData()
                    .setGroupId(groupId)
                    .setMemberId(memberId)
                    .setMemberEpoch(200)
                    .setRebalanceTimeoutMs(1500)));
        assertEquals("The streams group member has a greater member epoch (200) than the one known by the group coordinator (100). "
            + "The member must abandon all its partitions and rejoin.", e1.getMessage());

        // Member epoch is smaller than the expected epoch.
        FencedMemberEpochException e2 = assertThrows(FencedMemberEpochException.class, () ->
            context.streamsGroupHeartbeat(
                new StreamsGroupHeartbeatRequestData()
                    .setGroupId(groupId)
                    .setMemberId(memberId)
                    .setMemberEpoch(50)
                    .setRebalanceTimeoutMs(1500)));
        assertEquals("The streams group member has a smaller member epoch (50) than the one known by the group coordinator (100). "
            + "The member must abandon all its partitions and rejoin.", e2.getMessage());

        // Member joins with previous epoch but without providing tasks.
        FencedMemberEpochException e3 = assertThrows(FencedMemberEpochException.class, () ->
            context.streamsGroupHeartbeat(
                new StreamsGroupHeartbeatRequestData()
                    .setGroupId(groupId)
                    .setMemberId(memberId)
                    .setMemberEpoch(99)
                    .setRebalanceTimeoutMs(1500)));
        assertEquals("The streams group member has a smaller member epoch (99) than the one known by the group coordinator (100). "
            + "The member must abandon all its partitions and rejoin.", e3.getMessage());

        // Member joins with previous epoch and has a subset of the owned tasks.
        // This is accepted as the response with the bumped epoch may have been lost.
        // In this case, we provide back the correct epoch to the member.
        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result = context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId)
                .setMemberEpoch(99)
                .setRebalanceTimeoutMs(1500)
                .setActiveTasks(List.of(new StreamsGroupHeartbeatRequestData.TaskIds()
                    .setSubtopologyId(subtopology1)
                    .setPartitions(List.of(1, 2))))
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of()));
        assertEquals(100, result.response().data().memberEpoch());
    }

    @Test
    public void testStreamsOwnedTasksValidation() {
        String groupId = "fooup";
        String memberId = Uuid.randomUuid().toString();
        String subtopology1 = "subtopology1";
        String subtopologyMissing = "subtopologyMissing";
        String fooTopicName = "foo";
        Uuid fooTopicId = Uuid.randomUuid();
        Topology topology = new Topology().setSubtopologies(List.of(
            new Subtopology().setSubtopologyId(subtopology1).setSourceTopics(List.of(fooTopicName))
        ));

        MockTaskAssignor assignor = new MockTaskAssignor("sticky");
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroupTaskAssignors(List.of(assignor))
            .withMetadataImage(new MetadataImageBuilder()
                .addTopic(fooTopicId, fooTopicName, 3)
                .buildCoordinatorMetadataImage())
            .withStreamsGroup(new StreamsGroupBuilder(groupId, 10)
                .withMember(streamsGroupMemberBuilderWithDefaults(memberId)
                    .setMemberEpoch(10)
                    .setPreviousMemberEpoch(10)
                    .setAssignedTasks(mkTasksTupleWithCommonEpoch(TaskRole.ACTIVE, 10,
                        TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1, 2)))
                    .build())
                .withTopology(StreamsTopology.fromHeartbeatRequest(topology))
                .withTargetAssignment(memberId, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                    TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1, 2)))
                .withTargetAssignmentEpoch(10)
            )
            .build();

        InvalidRequestException e1 = assertThrows(InvalidRequestException.class, () -> context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId)
                .setMemberEpoch(10)
                .setActiveTasks(List.of(
                    new StreamsGroupHeartbeatRequestData.TaskIds()
                        .setSubtopologyId(subtopologyMissing)
                        .setPartitions(List.of(0))
                ))
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of())));
        assertEquals("Subtopology subtopologyMissing does not exist in the topology.", e1.getMessage());

        InvalidRequestException e2 = assertThrows(InvalidRequestException.class, () -> context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId)
                .setMemberEpoch(10)
                .setActiveTasks(List.of(
                    new StreamsGroupHeartbeatRequestData.TaskIds()
                        .setSubtopologyId(subtopology1)
                        .setPartitions(List.of(3))
                ))
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of())));
        assertEquals("Task 3 for subtopology subtopology1 is invalid. Number of tasks for this subtopology: 3", e2.getMessage());
    }

    @Test
    public void testStreamsGroupHeartbeatDoesNotStoreTaskOffsetsWhenOwnedTasksAreInvalid() {
        String groupId = "fooup";
        String memberId = Uuid.randomUuid().toString();
        String subtopology1 = "subtopology1";
        String fooTopicName = "foo";
        Uuid fooTopicId = Uuid.randomUuid();
        Topology topology = new Topology().setSubtopologies(List.of(
            new Subtopology().setSubtopologyId(subtopology1).setSourceTopics(List.of(fooTopicName))
        ));

        MockTaskAssignor assignor = new MockTaskAssignor("sticky");
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroupTaskAssignors(List.of(assignor))
            .withMetadataImage(new MetadataImageBuilder()
                .addTopic(fooTopicId, fooTopicName, 3)
                .buildCoordinatorMetadataImage())
            .withStreamsGroup(new StreamsGroupBuilder(groupId, 10)
                .withMember(streamsGroupMemberBuilderWithDefaults(memberId)
                    .setMemberEpoch(10)
                    .setPreviousMemberEpoch(10)
                    .setAssignedTasks(mkTasksTupleWithCommonEpoch(TaskRole.ACTIVE, 10,
                        TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1, 2)))
                    .build())
                .withTopology(StreamsTopology.fromHeartbeatRequest(topology))
                .withTargetAssignment(memberId, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                    TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1, 2)))
                .withTargetAssignmentEpoch(10)
            )
            .build();

        // The heartbeat reports task offsets but also claims an invalid owned task, so it is rejected during
        // validation. The reported offsets must not be stored: updating the (non-timeline) task-offsets map before
        // validation would leave an orphaned entry that the coordinator runtime does not roll back.
        assertThrows(InvalidRequestException.class, () -> context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId)
                .setMemberEpoch(10)
                .setActiveTasks(List.of(new StreamsGroupHeartbeatRequestData.TaskIds()
                    .setSubtopologyId(subtopology1)
                    .setPartitions(List.of(3)))) // partition 3 is out of range (only 0, 1, 2 exist)
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of())
                .setTaskOffsets(List.of(new StreamsGroupHeartbeatRequestData.TaskOffset()
                    .setSubtopologyId(subtopology1).setPartition(0).setOffset(10L)))
                .setTaskEndOffsets(List.of(new StreamsGroupHeartbeatRequestData.TaskOffset()
                    .setSubtopologyId(subtopology1).setPartition(0).setOffset(20L)))));

        StreamsGroup group = context.groupMetadataManager.streamsGroup(groupId);
        assertEquals(MemberTaskOffsets.EMPTY, group.taskOffsets(memberId));
    }

    @Test
    public void testStreamsGroupHeartbeatRejectsDuplicateTaskOffsets() {
        String groupId = "fooup";
        String memberId = Uuid.randomUuid().toString();
        String subtopology1 = "subtopology1";
        String fooTopicName = "foo";
        Uuid fooTopicId = Uuid.randomUuid();
        Topology topology = new Topology().setSubtopologies(List.of(
            new Subtopology().setSubtopologyId(subtopology1).setSourceTopics(List.of(fooTopicName))
        ));

        MockTaskAssignor assignor = new MockTaskAssignor("sticky");
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroupTaskAssignors(List.of(assignor))
            .withMetadataImage(new MetadataImageBuilder()
                .addTopic(fooTopicId, fooTopicName, 3)
                .buildCoordinatorMetadataImage())
            .withStreamsGroup(new StreamsGroupBuilder(groupId, 10)
                .withMember(streamsGroupMemberBuilderWithDefaults(memberId)
                    .setMemberEpoch(10)
                    .setPreviousMemberEpoch(10)
                    .setAssignedTasks(mkTasksTupleWithCommonEpoch(TaskRole.ACTIVE, 10,
                        TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1, 2)))
                    .build())
                .withTopology(StreamsTopology.fromHeartbeatRequest(topology))
                .withTargetAssignment(memberId, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                    TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1, 2)))
                .withTargetAssignmentEpoch(10)
            )
            .build();

        // The owned tasks are valid, but the reported task offsets contain a duplicate (subtopologyId, partition)
        // entry. This is a malformed request and must be rejected with a clear client error; nothing is stored.
        InvalidRequestException e = assertThrows(InvalidRequestException.class, () -> context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId)
                .setMemberEpoch(10)
                .setActiveTasks(List.of(new StreamsGroupHeartbeatRequestData.TaskIds()
                    .setSubtopologyId(subtopology1)
                    .setPartitions(List.of(0, 1, 2))))
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of())
                .setTaskOffsets(List.of(
                    new StreamsGroupHeartbeatRequestData.TaskOffset().setSubtopologyId(subtopology1).setPartition(0).setOffset(10L),
                    new StreamsGroupHeartbeatRequestData.TaskOffset().setSubtopologyId(subtopology1).setPartition(0).setOffset(11L)))));
        assertEquals("Task offsets contain a duplicate entry for subtopology " + subtopology1 + " and partition 0.", e.getMessage());

        StreamsGroup group = context.groupMetadataManager.streamsGroup(groupId);
        assertEquals(MemberTaskOffsets.EMPTY, group.taskOffsets(memberId));
    }

    @Test
    public void testStreamsGroupHeartbeatStoresTaskOffsetsWithoutPersisting() {
        String groupId = "fooup";
        String memberId = Uuid.randomUuid().toString();
        String subtopology1 = "subtopology1";
        String fooTopicName = "foo";
        Uuid fooTopicId = Uuid.randomUuid();
        Topology topology = new Topology().setSubtopologies(List.of(
            new Subtopology().setSubtopologyId(subtopology1).setSourceTopics(List.of(fooTopicName))
        ));

        CoordinatorMetadataImage metadataImage = new MetadataImageBuilder()
            .addTopic(fooTopicId, fooTopicName, 3)
            .buildCoordinatorMetadataImage();
        long groupMetadataHash = computeGroupHash(Map.of(
            fooTopicName, computeTopicHash(fooTopicName, metadataImage)
        ));

        MockTaskAssignor assignor = new MockTaskAssignor("sticky");
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroupTaskAssignors(List.of(assignor))
            .withMetadataImage(metadataImage)
            .withStreamsGroup(new StreamsGroupBuilder(groupId, 10)
                .withMember(streamsGroupMemberBuilderWithDefaults(memberId)
                    .setMemberEpoch(10)
                    .setPreviousMemberEpoch(10)
                    .setAssignedTasks(mkTasksTupleWithCommonEpoch(TaskRole.ACTIVE, 10,
                        TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1, 2)))
                    .build())
                .withTopology(StreamsTopology.fromHeartbeatRequest(topology))
                .withTargetAssignment(memberId, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                    TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1, 2)))
                .withTargetAssignmentEpoch(10)
                .withMetadataHash(groupMetadataHash)
                .withValidatedTopologyEpoch(0)
                .withLastAssignmentConfigs(AssignmentConfigsImpl.DEFAULT)
            )
            .build();

        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result = context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId)
                .setMemberEpoch(10)
                .setProcessId("process-id")
                .setRebalanceTimeoutMs(1500)
                .setActiveTasks(List.of(new StreamsGroupHeartbeatRequestData.TaskIds()
                    .setSubtopologyId(subtopology1)
                    .setPartitions(List.of(0, 1, 2))))
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of())
                .setTaskOffsets(List.of(new StreamsGroupHeartbeatRequestData.TaskOffset()
                    .setSubtopologyId(subtopology1).setPartition(0).setOffset(10L)))
                .setTaskEndOffsets(List.of(new StreamsGroupHeartbeatRequestData.TaskOffset()
                    .setSubtopologyId(subtopology1).setPartition(0).setOffset(20L))));

        // An offset-only heartbeat on a stable member must not produce any records: the reported offsets are
        // transient telemetry, so they trigger no member-metadata record and no group-epoch bump.
        assertEquals(List.of(), result.records());

        // The reported offsets are retained in memory for the assignor / describe path.
        StreamsGroup group = context.groupMetadataManager.streamsGroup(groupId);
        assertEquals(
            new org.apache.kafka.coordinator.group.streams.MemberTaskOffsets(
                Map.of(subtopology1, Map.of(0, 10L)),
                Map.of(subtopology1, Map.of(0, 20L))
            ),
            group.taskOffsets(memberId)
        );

        // A follow-up heartbeat reports only the task offsets (end-offsets unchanged, i.e. null). The new offsets
        // are stored while the previously reported end-offsets are retained.
        result = context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId)
                .setMemberEpoch(10)
                .setProcessId("process-id")
                .setRebalanceTimeoutMs(1500)
                .setActiveTasks(List.of(new StreamsGroupHeartbeatRequestData.TaskIds()
                    .setSubtopologyId(subtopology1)
                    .setPartitions(List.of(0, 1, 2))))
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of())
                .setTaskOffsets(List.of(new StreamsGroupHeartbeatRequestData.TaskOffset()
                    .setSubtopologyId(subtopology1).setPartition(0).setOffset(12L))));

        assertEquals(List.of(), result.records());
        assertEquals(
            new org.apache.kafka.coordinator.group.streams.MemberTaskOffsets(
                Map.of(subtopology1, Map.of(0, 12L)),
                Map.of(subtopology1, Map.of(0, 20L))
            ),
            group.taskOffsets(memberId)
        );

        // Describing the group surfaces the retained offsets on the member, even though they were never persisted.
        context.commit();
        List<StreamsGroupDescribeResponseData.DescribedGroup> describedGroups =
            context.groupMetadataManager.streamsGroupDescribe(List.of(groupId), context.lastCommittedOffset).describedGroups();
        assertEquals(1, describedGroups.size());
        StreamsGroupDescribeResponseData.Member describedMember = describedGroups.get(0).members().get(0);
        assertEquals(
            List.of(new StreamsGroupDescribeResponseData.TaskOffset()
                .setSubtopologyId(subtopology1).setPartition(0).setOffset(12L)),
            describedMember.taskOffsets()
        );
        assertEquals(
            List.of(new StreamsGroupDescribeResponseData.TaskOffset()
                .setSubtopologyId(subtopology1).setPartition(0).setOffset(20L)),
            describedMember.taskEndOffsets()
        );
    }

    @Test
    public void testStreamsNewMemberIsRejectedWithMaximumMembersIsReached() {
        String groupId = "fooup";
        String memberId1 = Uuid.randomUuid().toString();
        String memberId2 = Uuid.randomUuid().toString();
        String memberId3 = Uuid.randomUuid().toString();
        Topology topology = new Topology().setSubtopologies(List.of());

        // Create a context with one streams group containing two members.
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withMetadataImage(new MetadataImageBuilder().buildCoordinatorMetadataImage())
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_MAX_SIZE_CONFIG, 2)
            .withStreamsGroup(new StreamsGroupBuilder(groupId, 10)
                .withMember(streamsGroupMemberBuilderWithDefaults(memberId1)
                    .setMemberEpoch(10)
                    .setPreviousMemberEpoch(9)
                    .build())
                .withMember(streamsGroupMemberBuilderWithDefaults(memberId2)
                    .setMemberEpoch(10)
                    .setPreviousMemberEpoch(9)
                    .build())
                .withTargetAssignmentEpoch(10)
                .withTopology(StreamsTopology.fromHeartbeatRequest(topology))
            )
            .build();

        assertThrows(GroupMaxSizeReachedException.class, () ->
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
                    .setWarmupTasks(List.of())
            ));
    }

    @Test
    public void testMemberJoinsEmptyStreamsGroup() {
        String groupId = "fooup";
        String memberId = Uuid.randomUuid().toString();

        String subtopology1 = "subtopology1";
        String fooTopicName = "foo";
        Uuid fooTopicId = Uuid.randomUuid();
        String subtopology2 = "subtopology2";
        String barTopicName = "bar";
        Uuid barTopicId = Uuid.randomUuid();
        Topology topology = new Topology().setSubtopologies(List.of(
            new Subtopology().setSubtopologyId(subtopology1).setSourceTopics(List.of(fooTopicName)),
            new Subtopology().setSubtopologyId(subtopology2).setSourceTopics(List.of(barTopicName))
        ));

        MockTaskAssignor assignor = new MockTaskAssignor("sticky");
        CoordinatorMetadataImage metadataImage = new MetadataImageBuilder()
            .addTopic(fooTopicId, fooTopicName, 6)
            .addTopic(barTopicId, barTopicName, 3)
            .buildCoordinatorMetadataImage();
        long groupMetadataHash = computeGroupHash(Map.of(
            fooTopicName, computeTopicHash(fooTopicName, metadataImage),
            barTopicName, computeTopicHash(barTopicName, metadataImage)
        ));
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroupTaskAssignors(List.of(assignor))
            .withMetadataImage(metadataImage)
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_CONFIG, 0)
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, false)
            .build();

        assignor.prepareGroupAssignment(Map.of(memberId, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
            TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1, 2, 3, 4, 5),
            TaskAssignmentTestUtil.mkTasks(subtopology2, 0, 1, 2)
        )));

        assertThrows(GroupIdNotFoundException.class, () ->
            context.groupMetadataManager.streamsGroup(groupId));

        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result = context.streamsGroupHeartbeat(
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
                .setMemberEpoch(2)
                .setHeartbeatIntervalMs(5000)
                .setActiveTasks(List.of(
                    new StreamsGroupHeartbeatResponseData.TaskIds()
                        .setSubtopologyId(subtopology1)
                        .setPartitions(List.of(0, 1, 2, 3, 4, 5)),
                    new StreamsGroupHeartbeatResponseData.TaskIds()
                        .setSubtopologyId(subtopology2)
                        .setPartitions(List.of(0, 1, 2))
                ))
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of())
                .setStatus(List.of())
                .setTaskOffsetIntervalMs(60_000)
                .setAcceptableRecoveryLag(10_000),
            result.response().data()
        );

        StreamsGroupMember expectedMember = streamsGroupMemberBuilderWithDefaults(memberId)
            .setState(org.apache.kafka.coordinator.group.streams.MemberState.STABLE)
            .setMemberEpoch(2)
            .setPreviousMemberEpoch(0)
            .setClientId(DEFAULT_CLIENT_ID)
            .setClientHost(DEFAULT_CLIENT_ADDRESS.toString())
            .setRebalanceTimeoutMs(1500)
            .setAssignedTasks(mkTasksTupleWithCommonEpoch(TaskRole.ACTIVE, 2,
                TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1, 2, 3, 4, 5),
                TaskAssignmentTestUtil.mkTasks(subtopology2, 0, 1, 2)))
            
            .build();

        List<CoordinatorRecord> expectedRecords = List.of(
            StreamsCoordinatorRecordHelpers.newStreamsGroupMemberRecord(groupId, expectedMember),
            StreamsCoordinatorRecordHelpers.newStreamsGroupTopologyRecord(groupId, topology),
            StreamsCoordinatorRecordHelpers.newStreamsGroupMetadataRecord(
                groupId,
                2,
                groupMetadataHash,
                0,
                AssignmentConfigsImpl.DEFAULT,
                -1,
                -1
            ),
            StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentRecord(groupId, memberId,
                TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                    TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1, 2, 3, 4, 5),
                    TaskAssignmentTestUtil.mkTasks(subtopology2, 0, 1, 2)
                )),
            StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentMetadataRecord(groupId, 2, context.time.milliseconds()),
            StreamsCoordinatorRecordHelpers.newStreamsGroupCurrentAssignmentRecord(groupId, expectedMember)
        );

        assertRecordsEquals(expectedRecords, result.records());
    }

    @Test
    public void testMissingClientTagsStatusWhenRackAwareTagsConfigured() {
        String groupId = "fooup";
        String memberId = Uuid.randomUuid().toString();

        String subtopology1 = "subtopology1";
        String fooTopicName = "foo";
        Uuid fooTopicId = Uuid.randomUuid();
        Topology topology = new Topology().setSubtopologies(List.of(
            new Subtopology().setSubtopologyId(subtopology1).setSourceTopics(List.of(fooTopicName))
        ));

        MockTaskAssignor assignor = new MockTaskAssignor("sticky");
        CoordinatorMetadataImage metadataImage = new MetadataImageBuilder()
            .addTopic(fooTopicId, fooTopicName, 6)
            .buildCoordinatorMetadataImage();
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroupTaskAssignors(List.of(assignor))
            .withMetadataImage(metadataImage)
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_CONFIG, 0)
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_RACK_AWARE_ASSIGNMENT_TAGS_CONFIG, "zone,cluster")
            .build();

        assignor.prepareGroupAssignment(Map.of(memberId, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
            TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1, 2, 3, 4, 5)
        )));

        // Member joins without any client tags — should get MISSING_CLIENT_TAGS status
        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result = context.streamsGroupHeartbeat(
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

        assertTrue(result.response().data().status().stream()
            .anyMatch(s -> s.statusCode() == Status.MISSING_CLIENT_TAGS.code()
                && s.statusDetail().contains("zone")
                && s.statusDetail().contains("cluster")));
    }

    @Test
    public void testMissingClientTagsStatusNotReturnedToVersion0Clients() {
        String groupId = "fooup";
        String memberId = Uuid.randomUuid().toString();

        String subtopology1 = "subtopology1";
        String fooTopicName = "foo";
        Uuid fooTopicId = Uuid.randomUuid();
        Topology topology = new Topology().setSubtopologies(List.of(
            new Subtopology().setSubtopologyId(subtopology1).setSourceTopics(List.of(fooTopicName))
        ));

        MockTaskAssignor assignor = new MockTaskAssignor("sticky");
        CoordinatorMetadataImage metadataImage = new MetadataImageBuilder()
            .addTopic(fooTopicId, fooTopicName, 6)
            .buildCoordinatorMetadataImage();
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroupTaskAssignors(List.of(assignor))
            .withMetadataImage(metadataImage)
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_CONFIG, 0)
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_RACK_AWARE_ASSIGNMENT_TAGS_CONFIG, "zone,cluster")
            .build();

        assignor.prepareGroupAssignment(Map.of(memberId, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
            TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1, 2, 3, 4, 5)
        )));

        // Member joins without any client tags using version 0 of the RPC. Version 0 clients throw on
        // the unknown MISSING_CLIENT_TAGS status code, so the broker must not return it to them.
        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result = context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId)
                .setMemberEpoch(0)
                .setProcessId("process-id")
                .setRebalanceTimeoutMs(1500)
                .setTopology(topology)
                .setActiveTasks(List.of())
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of()),
            (short) 0);

        assertTrue(result.response().data().status().stream()
            .noneMatch(s -> s.statusCode() == Status.MISSING_CLIENT_TAGS.code()));
    }

    @Test
    public void testMissingClientTagsStatusReportsOnlyMissingTags() {
        String groupId = "fooup";
        String memberId = Uuid.randomUuid().toString();

        String subtopology1 = "subtopology1";
        String fooTopicName = "foo";
        Uuid fooTopicId = Uuid.randomUuid();
        Topology topology = new Topology().setSubtopologies(List.of(
            new Subtopology().setSubtopologyId(subtopology1).setSourceTopics(List.of(fooTopicName))
        ));

        MockTaskAssignor assignor = new MockTaskAssignor("sticky");
        CoordinatorMetadataImage metadataImage = new MetadataImageBuilder()
            .addTopic(fooTopicId, fooTopicName, 6)
            .buildCoordinatorMetadataImage();
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroupTaskAssignors(List.of(assignor))
            .withMetadataImage(metadataImage)
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_CONFIG, 0)
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_RACK_AWARE_ASSIGNMENT_TAGS_CONFIG, "zone,cluster")
            .build();

        assignor.prepareGroupAssignment(Map.of(memberId, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
            TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1, 2, 3, 4, 5)
        )));

        // Member joins with only the "cluster" tag — only the missing "zone" tag should be reported.
        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result = context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId)
                .setMemberEpoch(0)
                .setProcessId("process-id")
                .setRebalanceTimeoutMs(1500)
                .setTopology(topology)
                .setClientTags(List.of(
                    new StreamsGroupHeartbeatRequestData.KeyValue().setKey("cluster").setValue("c1")))
                .setActiveTasks(List.of())
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of()));

        StreamsGroupHeartbeatResponseData.Status status = result.response().data().status().stream()
            .filter(s -> s.statusCode() == Status.MISSING_CLIENT_TAGS.code())
            .findFirst()
            .orElseThrow(() -> new AssertionError("Expected a MISSING_CLIENT_TAGS status"));
        assertTrue(status.statusDetail().contains("[zone]"));
        assertFalse(status.statusDetail().contains("cluster"));
    }

    @Test
    public void testNoMissingClientTagsStatusWhenAllTagsPresent() {
        String groupId = "fooup";
        String memberId = Uuid.randomUuid().toString();

        String subtopology1 = "subtopology1";
        String fooTopicName = "foo";
        Uuid fooTopicId = Uuid.randomUuid();
        Topology topology = new Topology().setSubtopologies(List.of(
            new Subtopology().setSubtopologyId(subtopology1).setSourceTopics(List.of(fooTopicName))
        ));

        MockTaskAssignor assignor = new MockTaskAssignor("sticky");
        CoordinatorMetadataImage metadataImage = new MetadataImageBuilder()
            .addTopic(fooTopicId, fooTopicName, 6)
            .buildCoordinatorMetadataImage();
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroupTaskAssignors(List.of(assignor))
            .withMetadataImage(metadataImage)
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_CONFIG, 0)
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_RACK_AWARE_ASSIGNMENT_TAGS_CONFIG, "zone")
            .build();

        assignor.prepareGroupAssignment(Map.of(memberId, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
            TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1, 2, 3, 4, 5)
        )));

        // Member joins with the required client tag — should NOT get MISSING_CLIENT_TAGS status
        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result = context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId)
                .setMemberEpoch(0)
                .setProcessId("process-id")
                .setRebalanceTimeoutMs(1500)
                .setTopology(topology)
                .setClientTags(List.of(
                    new StreamsGroupHeartbeatRequestData.KeyValue().setKey("zone").setValue("us-east-1a")))
                .setActiveTasks(List.of())
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of()));

        assertTrue(result.response().data().status().stream()
            .noneMatch(s -> s.statusCode() == Status.MISSING_CLIENT_TAGS.code()));
    }

    @Test
    public void testRackAwareAssignmentTagsRejectsEmptyTags() {
        assertThrows(ConfigException.class, () -> new GroupMetadataManagerTestContext.Builder()
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_RACK_AWARE_ASSIGNMENT_TAGS_CONFIG, "zone,,cluster")
            .build());
    }

    @Test
    public void testNoMissingClientTagsStatusWhenRackAwareTagsNotConfigured() {
        String groupId = "fooup";
        String memberId = Uuid.randomUuid().toString();

        String subtopology1 = "subtopology1";
        String fooTopicName = "foo";
        Uuid fooTopicId = Uuid.randomUuid();
        Topology topology = new Topology().setSubtopologies(List.of(
            new Subtopology().setSubtopologyId(subtopology1).setSourceTopics(List.of(fooTopicName))
        ));

        MockTaskAssignor assignor = new MockTaskAssignor("sticky");
        CoordinatorMetadataImage metadataImage = new MetadataImageBuilder()
            .addTopic(fooTopicId, fooTopicName, 6)
            .buildCoordinatorMetadataImage();
        // No rack-aware assignment tags configured (broker default is empty).
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroupTaskAssignors(List.of(assignor))
            .withMetadataImage(metadataImage)
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_CONFIG, 0)
            .build();

        assignor.prepareGroupAssignment(Map.of(memberId, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
            TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1, 2, 3, 4, 5)
        )));

        // Member joins without any client tags. Since the feature is not configured, no MISSING_CLIENT_TAGS
        // status should be returned.
        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result = context.streamsGroupHeartbeat(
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

        assertTrue(result.response().data().status().stream()
            .noneMatch(s -> s.statusCode() == Status.MISSING_CLIENT_TAGS.code()));
    }

    @Test
    public void testGroupConfigOverridesBrokerRackAwareAssignmentTags() {
        String groupId = "fooup";
        String memberId = Uuid.randomUuid().toString();

        String subtopology1 = "subtopology1";
        String fooTopicName = "foo";
        Uuid fooTopicId = Uuid.randomUuid();
        Topology topology = new Topology().setSubtopologies(List.of(
            new Subtopology().setSubtopologyId(subtopology1).setSourceTopics(List.of(fooTopicName))
        ));

        MockTaskAssignor assignor = new MockTaskAssignor("sticky");
        CoordinatorMetadataImage metadataImage = new MetadataImageBuilder()
            .addTopic(fooTopicId, fooTopicName, 6)
            .buildCoordinatorMetadataImage();
        // Broker default requires only the "zone" tag.
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroupTaskAssignors(List.of(assignor))
            .withMetadataImage(metadataImage)
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_CONFIG, 0)
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_RACK_AWARE_ASSIGNMENT_TAGS_CONFIG, "zone")
            .build();

        // The per-group override requires "rack" instead, taking precedence over the broker default.
        Properties newConfig = new Properties();
        newConfig.put(GroupConfig.STREAMS_RACK_AWARE_ASSIGNMENT_TAGS_CONFIG, "rack");
        context.groupConfigManager.updateGroupConfig(groupId, newConfig);

        assignor.prepareGroupAssignment(Map.of(memberId, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
            TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1, 2, 3, 4, 5)
        )));

        // Member reports the broker-default tag "zone" but not the group-override tag "rack". Because the
        // group override takes precedence, "rack" must be reported as missing (and "zone" must not be).
        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result = context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId)
                .setMemberEpoch(0)
                .setProcessId("process-id")
                .setRebalanceTimeoutMs(1500)
                .setTopology(topology)
                .setClientTags(List.of(
                    new StreamsGroupHeartbeatRequestData.KeyValue().setKey("zone").setValue("us-east-1a")))
                .setActiveTasks(List.of())
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of()));

        StreamsGroupHeartbeatResponseData.Status status = result.response().data().status().stream()
            .filter(s -> s.statusCode() == Status.MISSING_CLIENT_TAGS.code())
            .findFirst()
            .orElseThrow(() -> new AssertionError("Expected a MISSING_CLIENT_TAGS status"));
        assertTrue(status.statusDetail().contains("[rack]"),
            "The group-level override tag 'rack' should be reported as missing");
        assertFalse(status.statusDetail().contains("zone"),
            "The broker-default tag 'zone' should not be used once the group override is set");
    }

    @Test
    public void testStreamsGroupMemberRequestingShutdownApplication() {
        String groupId = "fooup";
        String memberId1 = Uuid.randomUuid().toString();
        String memberId2 = Uuid.randomUuid().toString();
        String subtopology1 = "subtopology1";
        String fooTopicName = "foo";
        Uuid fooTopicId = Uuid.randomUuid();
        Topology topology = new Topology().setSubtopologies(List.of(
            new Subtopology().setSubtopologyId(subtopology1).setSourceTopics(List.of(fooTopicName))
        ));

        CoordinatorMetadataImage metadataImage = new MetadataImageBuilder()
            .addTopic(fooTopicId, fooTopicName, 6)
            .buildCoordinatorMetadataImage();
        long groupMetadataHash = computeGroupHash(Map.of(fooTopicName, computeTopicHash(fooTopicName, metadataImage)));

        MockTaskAssignor assignor = new MockTaskAssignor("sticky");
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroupTaskAssignors(List.of(assignor))
            .withMetadataImage(metadataImage)
            .withStreamsGroup(new StreamsGroupBuilder(groupId, 10)
                .withMember(streamsGroupMemberBuilderWithDefaults(memberId1)
                    .setState(org.apache.kafka.coordinator.group.streams.MemberState.STABLE)
                    .setMemberEpoch(10)
                    .setPreviousMemberEpoch(9)
                    .setAssignedTasks(mkTasksTupleWithCommonEpoch(TaskRole.ACTIVE, 10,
                        TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1, 2)))
                    .build())
                .withMember(streamsGroupMemberBuilderWithDefaults(memberId2)
                    .setState(org.apache.kafka.coordinator.group.streams.MemberState.STABLE)
                    .setMemberEpoch(10)
                    .setPreviousMemberEpoch(9)
                    .setAssignedTasks(mkTasksTupleWithCommonEpoch(TaskRole.ACTIVE, 10,
                        TaskAssignmentTestUtil.mkTasks(subtopology1, 3, 4, 5)))
                    .build())
                .withTargetAssignment(memberId1, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                    TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1, 2)))
                .withTargetAssignment(memberId2, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                    TaskAssignmentTestUtil.mkTasks(subtopology1, 3, 4, 5)))
                .withTargetAssignmentEpoch(10)
                .withTopology(StreamsTopology.fromHeartbeatRequest(topology))
                .withMetadataHash(groupMetadataHash)
                .withValidatedTopologyEpoch(0)
                .withLastAssignmentConfigs(AssignmentConfigsImpl.DEFAULT)
            )
            .build();

        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result1 = context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId1)
                .setMemberEpoch(10)
                .setShutdownApplication(true)
        );

        String statusDetail = String.format("Streams group member %s encountered a fatal error and requested a shutdown for the entire application.", memberId1);

        assertResponseEquals(
            new StreamsGroupHeartbeatResponseData()
                .setMemberId(memberId1)
                .setMemberEpoch(10)
                .setHeartbeatIntervalMs(5000)
                .setStatus(List.of(
                    new StreamsGroupHeartbeatResponseData.Status()
                        .setStatusCode(Status.SHUTDOWN_APPLICATION.code())
                        .setStatusDetail(statusDetail)
                ))
                .setTaskOffsetIntervalMs(60_000)
                .setAcceptableRecoveryLag(10_000),
            result1.response().data()
        );
        assertRecordsEquals(List.of(), result1.records());

        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result2 = context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId2)
                .setMemberEpoch(10)
        );

        assertResponseEquals(
            new StreamsGroupHeartbeatResponseData()
                .setMemberId(memberId2)
                .setMemberEpoch(10)
                .setHeartbeatIntervalMs(5000)
                .setStatus(List.of(
                    new StreamsGroupHeartbeatResponseData.Status()
                        .setStatusCode(Status.SHUTDOWN_APPLICATION.code())
                        .setStatusDetail(statusDetail)
                ))
                .setTaskOffsetIntervalMs(60_000)
                .setAcceptableRecoveryLag(10_000),
            result2.response().data()
        );

        assertRecordsEquals(List.of(), result2.records());
    }

    @Test
    public void testStreamsGroupMemberRequestingShutdownApplicationUponLeaving() {
        String groupId = "fooup";
        String memberId1 = Uuid.randomUuid().toString();
        String memberId2 = Uuid.randomUuid().toString();
        String subtopology1 = "subtopology1";
        String fooTopicName = "foo";
        Uuid fooTopicId = Uuid.randomUuid();
        Topology topology = new Topology().setSubtopologies(List.of(
            new Subtopology().setSubtopologyId(subtopology1).setSourceTopics(List.of(fooTopicName))
        ));

        CoordinatorMetadataImage metadataImage = new MetadataImageBuilder()
            .addTopic(fooTopicId, fooTopicName, 2)
            .buildCoordinatorMetadataImage();

        MockTaskAssignor assignor = new MockTaskAssignor("sticky");
        long metadataHash = computeGroupHash(Map.of(fooTopicName, computeTopicHash(fooTopicName, metadataImage)));

        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, false)
            .withStreamsGroupTaskAssignors(List.of(assignor))
            .withMetadataImage(metadataImage)
            .withStreamsGroup(new StreamsGroupBuilder(groupId, 10)
                .withMember(streamsGroupMemberBuilderWithDefaults(memberId1)
                    .setState(org.apache.kafka.coordinator.group.streams.MemberState.STABLE)
                    .setMemberEpoch(10)
                    .setPreviousMemberEpoch(9)
                    .build())
                .withMember(streamsGroupMemberBuilderWithDefaults(memberId2)
                    .setState(org.apache.kafka.coordinator.group.streams.MemberState.STABLE)
                    .setMemberEpoch(10)
                    .setPreviousMemberEpoch(9)
                    .build())
                .withTargetAssignmentEpoch(10)
                .withTopology(StreamsTopology.fromHeartbeatRequest(topology))
                .withValidatedTopologyEpoch(0)
                .withMetadataHash(metadataHash)
                .withLastAssignmentConfigs(AssignmentConfigsImpl.DEFAULT)
            )
            .build();

        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result1 = context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId1)
                .setMemberEpoch(LEAVE_GROUP_MEMBER_EPOCH)
                .setShutdownApplication(true)
        );

        String statusDetail = String.format("Streams group member %s encountered a fatal error and requested a shutdown for the entire application.", memberId1);

        assertResponseEquals(
            new StreamsGroupHeartbeatResponseData()
                .setMemberId(memberId1)
                .setMemberEpoch(LEAVE_GROUP_MEMBER_EPOCH)
                .setStatus(List.of()),
            result1.response().data()
        );
        assertRecordsEquals(
            List.of(
                StreamsCoordinatorRecordHelpers.newStreamsGroupCurrentAssignmentTombstoneRecord(groupId, memberId1),
                StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentTombstoneRecord(groupId, memberId1),
                StreamsCoordinatorRecordHelpers.newStreamsGroupMemberTombstoneRecord(groupId, memberId1),
                StreamsCoordinatorRecordHelpers.newStreamsGroupMetadataRecord(groupId, 11, metadataHash, 0, AssignmentConfigsImpl.DEFAULT, -1, -1)
            ),
            result1.records()
        );

        assignor.prepareGroupAssignment(Map.of());

        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result2 = context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId2)
                .setMemberEpoch(10)
        );

        assertResponseEquals(
            new StreamsGroupHeartbeatResponseData()
                .setMemberId(memberId2)
                .setMemberEpoch(11)
                .setHeartbeatIntervalMs(5000)
                .setStatus(List.of(
                    new StreamsGroupHeartbeatResponseData.Status()
                        .setStatusCode(Status.SHUTDOWN_APPLICATION.code())
                        .setStatusDetail(statusDetail)
                ))
                .setTaskOffsetIntervalMs(60_000)
                .setAcceptableRecoveryLag(10_000),
            result2.response().data()
        );
    }

    @Test
    public void testStreamsUpdatingMemberMetadataTriggersNewTargetAssignment() {
        String groupId = "fooup";
        String memberId = Uuid.randomUuid().toString();
        String subtopology1 = "subtopology1";
        String fooTopicName = "foo";
        Uuid fooTopicId = Uuid.randomUuid();
        String subtopology2 = "subtopology2";
        String barTopicName = "bar";
        Uuid barTopicId = Uuid.randomUuid();
        Topology topology = new Topology().setSubtopologies(List.of(
            new Subtopology().setSubtopologyId(subtopology1).setSourceTopics(List.of(fooTopicName)),
            new Subtopology().setSubtopologyId(subtopology2).setSourceTopics(List.of(barTopicName))
        ));

        CoordinatorMetadataImage metadataImage = new MetadataImageBuilder()
            .addTopic(fooTopicId, fooTopicName, 6)
            .addTopic(barTopicId, barTopicName, 3)
            .buildCoordinatorMetadataImage();

        long groupMetadataHash = computeGroupHash(Map.of(
            fooTopicName, computeTopicHash(fooTopicName, metadataImage),
            barTopicName, computeTopicHash(barTopicName, metadataImage)
        ));

        MockTaskAssignor assignor = new MockTaskAssignor("sticky");
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, false)
            .withStreamsGroupTaskAssignors(List.of(assignor))
            .withMetadataImage(metadataImage)
            .withStreamsGroup(new StreamsGroupBuilder(groupId, 10)
                .withMember(streamsGroupMemberBuilderWithDefaults(memberId)
                    .setState(org.apache.kafka.coordinator.group.streams.MemberState.STABLE)
                    .setMemberEpoch(10)
                    .setPreviousMemberEpoch(9)
                    .setAssignedTasks(mkTasksTupleWithCommonEpoch(TaskRole.ACTIVE, 10,
                        TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1, 2, 3, 4, 5)))
                    .build())
                .withTargetAssignment(memberId, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                    TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1, 2, 3, 4, 5)))
                .withTargetAssignmentEpoch(10)
                .withTopology(StreamsTopology.fromHeartbeatRequest(topology))
                .withMetadataHash(groupMetadataHash)
            )
            .build();

        assignor.prepareGroupAssignment(
            Map.of(memberId, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1, 2, 3, 4, 5),
                TaskAssignmentTestUtil.mkTasks(subtopology2, 0, 1, 2)
            ))
        );

        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result = context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId)
                .setMemberEpoch(10)
                .setProcessId("process-id2")
        );

        assertResponseEquals(
            new StreamsGroupHeartbeatResponseData()
                .setMemberId(memberId)
                .setMemberEpoch(11)
                .setHeartbeatIntervalMs(5000)
                .setActiveTasks(List.of(
                    new StreamsGroupHeartbeatResponseData.TaskIds()
                        .setSubtopologyId(subtopology1)
                        .setPartitions(List.of(0, 1, 2, 3, 4, 5)),
                    new StreamsGroupHeartbeatResponseData.TaskIds()
                        .setSubtopologyId(subtopology2)
                        .setPartitions(List.of(0, 1, 2))
                ))
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of())
                .setStatus(List.of())
                .setTaskOffsetIntervalMs(60_000)
                .setAcceptableRecoveryLag(10_000),
            result.response().data()
        );

        StreamsGroupMember expectedMember = streamsGroupMemberBuilderWithDefaults(memberId)
            .setState(org.apache.kafka.coordinator.group.streams.MemberState.STABLE)
            .setMemberEpoch(11)
            .setPreviousMemberEpoch(10)
            .setAssignedTasks(mkTasksTupleWithEpochs(TaskRole.ACTIVE,
                mkTasksWithEpochs(subtopology1,
                    Map.of(
                        0, 10,
                        1, 10,
                        2, 10,
                        3, 10,
                        4, 10,
                        5, 10
                    )),
                mkTasksWithEpochs(subtopology2,
                    Map.of(
                        0, 11,
                        1, 11,
                        2, 11
                    ))))
            .setProcessId("process-id2")
            .build();

        List<CoordinatorRecord> expectedRecords = List.of(
            StreamsCoordinatorRecordHelpers.newStreamsGroupMemberRecord(groupId, expectedMember),
            StreamsCoordinatorRecordHelpers.newStreamsGroupMetadataRecord(
                groupId,
                11,
                groupMetadataHash,
                0,
                AssignmentConfigsImpl.DEFAULT,
                -1,
                -1
            ),
            StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentRecord(groupId, memberId,
                TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                    TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1, 2, 3, 4, 5),
                    TaskAssignmentTestUtil.mkTasks(subtopology2, 0, 1, 2)
                )),
            StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentMetadataRecord(groupId, 11, context.time.milliseconds()),
            StreamsCoordinatorRecordHelpers.newStreamsGroupCurrentAssignmentRecord(groupId, expectedMember)
        );

        assertRecordsEquals(expectedRecords, result.records());
    }

    @Test
    public void testStreamsUpdatingPartitionMetadataTriggersNewTargetAssignment() {
        int changedPartitionCount = 6; // New partition count for the topic.
        String groupId = "fooup";
        String memberId = Uuid.randomUuid().toString();
        String subtopology1 = "subtopology1";
        String fooTopicName = "foo";
        Uuid fooTopicId = Uuid.randomUuid();
        String subtopology2 = "subtopology2";
        String barTopicName = "bar";
        Uuid barTopicId = Uuid.randomUuid();
        Topology topology = new Topology().setSubtopologies(List.of(
            new Subtopology().setSubtopologyId(subtopology1).setSourceTopics(List.of(fooTopicName)),
            new Subtopology().setSubtopologyId(subtopology2).setSourceTopics(List.of(barTopicName))
        ));

        CoordinatorMetadataImage newMetadataImage = new MetadataImageBuilder()
            .addTopic(fooTopicId, fooTopicName, 6)
            .addTopic(barTopicId, barTopicName, changedPartitionCount)
            .buildCoordinatorMetadataImage();

        CoordinatorMetadataImage oldMetadataImage = new MetadataImageBuilder()
            .addTopic(fooTopicId, fooTopicName, 6)
            .addTopic(barTopicId, barTopicName, 3)
            .buildCoordinatorMetadataImage();
        long oldGroupMetadataHash = computeGroupHash(Map.of(
            fooTopicName, computeTopicHash(fooTopicName, oldMetadataImage),
            barTopicName, computeTopicHash(barTopicName, oldMetadataImage)
        ));

        MockTaskAssignor assignor = new MockTaskAssignor("sticky");
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, false)
            .withStreamsGroupTaskAssignors(List.of(assignor))
            .withMetadataImage(newMetadataImage)
            .withStreamsGroup(new StreamsGroupBuilder(groupId, 10)
                .withMember(streamsGroupMemberBuilderWithDefaults(memberId)
                    .setState(org.apache.kafka.coordinator.group.streams.MemberState.STABLE)
                    .setMemberEpoch(10)
                    .setPreviousMemberEpoch(9)
                    .setAssignedTasks(mkTasksTupleWithCommonEpoch(TaskRole.ACTIVE, 10,
                        TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1, 2, 3, 4, 5)))
                    .build())
                .withTargetAssignment(memberId, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                    TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1, 2, 3, 4, 5)))
                .withTargetAssignmentEpoch(10)
                .withTopology(StreamsTopology.fromHeartbeatRequest(topology))
                .withMetadataHash(oldGroupMetadataHash)
            )
            .build();

        assignor.prepareGroupAssignment(
            Map.of(memberId, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1, 2, 3, 4, 5),
                TaskAssignmentTestUtil.mkTasks(subtopology2, 0, 1, 2)
            ))
        );

        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result = context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId)
                .setMemberEpoch(10)
        );

        assertResponseEquals(
            new StreamsGroupHeartbeatResponseData()
                .setMemberId(memberId)
                .setMemberEpoch(11)
                .setHeartbeatIntervalMs(5000)
                .setActiveTasks(List.of(
                    new StreamsGroupHeartbeatResponseData.TaskIds()
                        .setSubtopologyId(subtopology1)
                        .setPartitions(List.of(0, 1, 2, 3, 4, 5)),
                    new StreamsGroupHeartbeatResponseData.TaskIds()
                        .setSubtopologyId(subtopology2)
                        .setPartitions(List.of(0, 1, 2))
                ))
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of())
                .setStatus(List.of())
                .setTaskOffsetIntervalMs(60_000)
                .setAcceptableRecoveryLag(10_000),
            result.response().data()
        );

        StreamsGroupMember expectedMember = streamsGroupMemberBuilderWithDefaults(memberId)
            .setState(org.apache.kafka.coordinator.group.streams.MemberState.STABLE)
            .setMemberEpoch(11)
            .setPreviousMemberEpoch(10)
            .setAssignedTasks(mkTasksTupleWithEpochs(TaskRole.ACTIVE,
                mkTasksWithEpochs(subtopology1,
                    Map.of(
                        0, 10,
                        1, 10,
                        2, 10,
                        3, 10,
                        4, 10,
                        5, 10
                    )),
                mkTasksWithEpochs(subtopology2,
                    Map.of(
                        0, 11,
                        1, 11,
                        2, 11
                    ))))
            .setProcessId("process-id2")
            .build();

        List<CoordinatorRecord> expectedRecords = List.of(
            StreamsCoordinatorRecordHelpers.newStreamsGroupMetadataRecord(
                groupId,
                11,
                computeGroupHash(Map.of(
                    fooTopicName, computeTopicHash(fooTopicName, newMetadataImage),
                    barTopicName, computeTopicHash(barTopicName, newMetadataImage)
                )),
                0,
                AssignmentConfigsImpl.DEFAULT,
                -1,
                -1
            ),
            StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentRecord(groupId, memberId,
                TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                    TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1, 2, 3, 4, 5),
                    TaskAssignmentTestUtil.mkTasks(subtopology2, 0, 1, 2)
                )),
            StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentMetadataRecord(groupId, 11, context.time.milliseconds()),
            StreamsCoordinatorRecordHelpers.newStreamsGroupCurrentAssignmentRecord(groupId, expectedMember)
        );

        assertRecordsEquals(expectedRecords, result.records());
    }

    @Test
    public void testStreamsNewJoiningMemberTriggersNewTargetAssignment() {
        String groupId = "fooup";
        String memberId1 = Uuid.randomUuid().toString();
        String memberId2 = Uuid.randomUuid().toString();
        String memberId3 = Uuid.randomUuid().toString();
        String subtopology1 = "subtopology1";
        String fooTopicName = "foo";
        Uuid fooTopicId = Uuid.randomUuid();
        String subtopology2 = "subtopology2";
        String barTopicName = "bar";
        Uuid barTopicId = Uuid.randomUuid();
        Topology topology = new Topology().setSubtopologies(List.of(
            new Subtopology().setSubtopologyId(subtopology1).setSourceTopics(List.of(fooTopicName)),
            new Subtopology().setSubtopologyId(subtopology2).setSourceTopics(List.of(barTopicName))
        ));

        CoordinatorMetadataImage metadataImage = new MetadataImageBuilder()
            .addTopic(fooTopicId, fooTopicName, 6)
            .addTopic(barTopicId, barTopicName, 3)
            .buildCoordinatorMetadataImage();

        MockTaskAssignor assignor = new MockTaskAssignor("sticky");
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, false)
            .withStreamsGroupTaskAssignors(List.of(assignor))
            .withMetadataImage(new MetadataImageBuilder()
                .addTopic(fooTopicId, fooTopicName, 6)
                .addTopic(barTopicId, barTopicName, 3)
                .buildCoordinatorMetadataImage())
            .withStreamsGroup(new StreamsGroupBuilder(groupId, 10)
                .withMember(streamsGroupMemberBuilderWithDefaults(memberId1)
                    .setState(org.apache.kafka.coordinator.group.streams.MemberState.STABLE)
                    .setMemberEpoch(10)
                    .setPreviousMemberEpoch(9)
                    .setAssignedTasks(mkTasksTupleWithCommonEpoch(TaskRole.ACTIVE, 10,
                        TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1, 2),
                        TaskAssignmentTestUtil.mkTasks(subtopology2, 0, 1)))
                    .build())
                .withMember(streamsGroupMemberBuilderWithDefaults(memberId2)
                    .setMemberEpoch(10)
                    .setPreviousMemberEpoch(9)
                    .setAssignedTasks(mkTasksTupleWithCommonEpoch(TaskRole.ACTIVE, 10,
                        TaskAssignmentTestUtil.mkTasks(subtopology1, 3, 4, 5),
                        TaskAssignmentTestUtil.mkTasks(subtopology2, 2)))
                    .build())
                .withTargetAssignment(memberId1, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                    TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1, 2),
                    TaskAssignmentTestUtil.mkTasks(subtopology2, 0, 1)))
                .withTargetAssignment(memberId2, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                    TaskAssignmentTestUtil.mkTasks(subtopology1, 3, 4, 5),
                    TaskAssignmentTestUtil.mkTasks(subtopology2, 2)))
                .withTargetAssignmentEpoch(10)
                .withTopology(StreamsTopology.fromHeartbeatRequest(topology))
                .withMetadataHash(computeGroupHash(Map.of(
                    fooTopicName, computeTopicHash(fooTopicName, metadataImage),
                    barTopicName, computeTopicHash(barTopicName, metadataImage)
                )))
            )
            .build();

        assignor.prepareGroupAssignment(Map.of(
            memberId1, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1),
                TaskAssignmentTestUtil.mkTasks(subtopology2, 0)
            ),
            memberId2, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                TaskAssignmentTestUtil.mkTasks(subtopology1, 2, 3),
                TaskAssignmentTestUtil.mkTasks(subtopology2, 1)
            ),
            memberId3, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                TaskAssignmentTestUtil.mkTasks(subtopology1, 4, 5),
                TaskAssignmentTestUtil.mkTasks(subtopology2, 2)
            )
        ));

        // Member 3 joins the streams group.
        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result = context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId3)
                .setMemberEpoch(0)
                .setRebalanceTimeoutMs(1500)
                .setTopology(topology)
                .setProcessId(DEFAULT_PROCESS_ID)
                .setActiveTasks(List.of())
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of()));

        assertResponseEquals(
            new StreamsGroupHeartbeatResponseData()
                .setMemberId(memberId3)
                .setMemberEpoch(11)
                .setHeartbeatIntervalMs(5000)
                .setActiveTasks(List.of())
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of())
                .setStatus(List.of())
                .setTaskOffsetIntervalMs(60_000)
                .setAcceptableRecoveryLag(10_000),

            result.response().data()
        );

    }

    @Test
    public void testStreamsLeavingMemberRemovesMemberAndBumpsGroupEpoch() {
        String groupId = "fooup";
        String memberId1 = Uuid.randomUuid().toString();
        String memberId2 = Uuid.randomUuid().toString();
        String subtopology1 = "subtopology1";
        String fooTopicName = "foo";
        Uuid fooTopicId = Uuid.randomUuid();
        String subtopology2 = "subtopology2";
        String barTopicName = "bar";
        Uuid barTopicId = Uuid.randomUuid();

        MockTaskAssignor assignor = new MockTaskAssignor("sticky");
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroupTaskAssignors(List.of(assignor))
            .withMetadataImage(new MetadataImageBuilder()
                .addTopic(fooTopicId, fooTopicName, 6)
                .addTopic(barTopicId, barTopicName, 3)
                .buildCoordinatorMetadataImage())
            .withStreamsGroup(new StreamsGroupBuilder(groupId, 10)
                .withMember(streamsGroupMemberBuilderWithDefaults(memberId1)
                    .setMemberEpoch(10)
                    .setPreviousMemberEpoch(9)
                    .setAssignedTasks(mkTasksTupleWithCommonEpoch(TaskRole.ACTIVE, 10,
                        TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1, 2),
                        TaskAssignmentTestUtil.mkTasks(subtopology2, 0, 1)))
                    .build())
                .withMember(streamsGroupMemberBuilderWithDefaults(memberId2)
                    .setMemberEpoch(10)
                    .setPreviousMemberEpoch(9)
                    .setAssignedTasks(mkTasksTupleWithCommonEpoch(TaskRole.ACTIVE, 10,
                        TaskAssignmentTestUtil.mkTasks(subtopology1, 3, 4, 5),
                        TaskAssignmentTestUtil.mkTasks(subtopology2, 2)))
                    .build())
                .withTargetAssignment(memberId1, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                    TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1, 2),
                    TaskAssignmentTestUtil.mkTasks(subtopology2, 0, 1)))
                .withTargetAssignment(memberId2, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                    TaskAssignmentTestUtil.mkTasks(subtopology1, 3, 4, 5),
                    TaskAssignmentTestUtil.mkTasks(subtopology2, 2)))
                .withTargetAssignmentEpoch(10))
            .build();

        // Member 2 leaves the streams group.
        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result = context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId2)
                .setMemberEpoch(LEAVE_GROUP_MEMBER_EPOCH)
                .setRebalanceTimeoutMs(1500)
                .setActiveTasks(List.of())
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of()));

        assertResponseEquals(
            new StreamsGroupHeartbeatResponseData()
                .setMemberId(memberId2)
                .setMemberEpoch(LEAVE_GROUP_MEMBER_EPOCH)
                .setStatus(List.of()),
            result.response().data()
        );

        List<CoordinatorRecord> expectedRecords = List.of(
            StreamsCoordinatorRecordHelpers.newStreamsGroupCurrentAssignmentTombstoneRecord(groupId, memberId2),
            StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentTombstoneRecord(groupId, memberId2),
            StreamsCoordinatorRecordHelpers.newStreamsGroupMemberTombstoneRecord(groupId, memberId2),
            StreamsCoordinatorRecordHelpers.newStreamsGroupMetadataRecord(groupId, 11, 0, -1, AssignmentConfigsImpl.DEFAULT, -1, -1)
        );

        assertRecordsEquals(expectedRecords, result.records());
    }

    @Test
    public void testStreamsGroupHeartbeatPartialResponseWhenNothingChanges() {
        String groupId = "fooup";
        String memberId = Uuid.randomUuid().toString();
        String subtopology1 = "subtopology1";
        String fooTopicName = "foo";
        Uuid fooTopicId = Uuid.randomUuid();
        Topology topology = new Topology().setSubtopologies(List.of(
            new Subtopology().setSubtopologyId(subtopology1).setSourceTopics(List.of(fooTopicName))
        ));

        MockTaskAssignor assignor = new MockTaskAssignor("sticky");
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroupTaskAssignors(List.of(assignor))
            .withMetadataImage(new MetadataImageBuilder()
                .addTopic(fooTopicId, fooTopicName, 2)
                .buildCoordinatorMetadataImage())
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_CONFIG, 0)
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, false)
            .build();

        // Prepare new assignment for the group.
        assignor.prepareGroupAssignment(
            Map.of(memberId, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE, TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1))));

        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result;

        // A full response should be sent back on joining.
        result = context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId)
                .setMemberEpoch(0)
                .setRebalanceTimeoutMs(1500)
                .setTopology(topology)
                .setActiveTasks(List.of())
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of()));

        assertResponseEquals(
            new StreamsGroupHeartbeatResponseData()
                .setMemberId(memberId)
                .setMemberEpoch(2)
                .setHeartbeatIntervalMs(5000)
                .setActiveTasks(List.of(
                    new StreamsGroupHeartbeatResponseData.TaskIds()
                        .setSubtopologyId(subtopology1)
                        .setPartitions(List.of(0, 1))))
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of())
                .setStatus(List.of())
                .setTaskOffsetIntervalMs(60_000)
                .setAcceptableRecoveryLag(10_000),
            result.response().data()
        );

        // Otherwise, a partial response should be sent back.
        result = context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId)
                .setMemberEpoch(result.response().data().memberEpoch()));

        assertResponseEquals(
            new StreamsGroupHeartbeatResponseData()
                .setMemberId(memberId)
                .setMemberEpoch(2)
                .setHeartbeatIntervalMs(5000)
                .setStatus(List.of())
                .setTaskOffsetIntervalMs(60_000)
                .setAcceptableRecoveryLag(10_000),
            result.response().data()
        );
    }

    @Test
    public void testStreamsGroupHeartbeatResendsAssignmentAfterEpochBumpResponseLoss() {
        String groupId = "fooup";
        String memberId = "member";
        StreamsTopicFixture topic = streamsTopicFixture("subtopology1", "foo", 2);
        StreamsGroupMember member = streamsGroupMemberBuilderWithDefaults(memberId)
            .setAssignedTasks(topic.assignedTasks(1, 0))
            .build();
        GroupMetadataManagerTestContext context =
            new GroupMetadataManagerTestContext.Builder()
                .withMetadataImage(topic.metadataImage())
                .withStreamsGroupTaskAssignors(List.of(new MockTaskAssignor("sticky")))
                .withStreamsGroup(new StreamsGroupBuilder(groupId, 2)
                    .withMember(member)
                    .withTopology(StreamsTopology.fromHeartbeatRequest(topic.topology()))
                    .withMetadataHash(topic.metadataHash())
                    .withValidatedTopologyEpoch(0)
                    .withLastAssignmentConfigs(AssignmentConfigsImpl.DEFAULT)
                    .withTargetAssignment(member.memberId(), topic.targetAssignment(0, 1))
                    .withTargetAssignmentEpoch(2))
                .build();
        StreamsGroupHeartbeatRequestData request = new StreamsGroupHeartbeatRequestData()
            .setGroupId(groupId)
            .setMemberId(memberId)
            .setMemberEpoch(1);

        StreamsGroupHeartbeatResponseData response = context.streamsGroupHeartbeat(request).response().data();
        assertEquals(2, response.memberEpoch());
        assertEquals(topic.responseTasks(0, 1), response.activeTasks());

        // The response is lost; retry with the old epoch and the client's unchanged owned tasks.
        request
            .setActiveTasks(topic.requestTasks(List.of(0)))
            .setStandbyTasks(List.of())
            .setWarmupTasks(List.of());
        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> retry = context.streamsGroupHeartbeat(request);
        assertResponseEquals(response, retry.response().data());
        assertEquals(List.of(), retry.records());
    }

    @Test
    public void testStreamsGroupHeartbeatResendsRevocationAfterResponseLoss() {
        String groupId = "fooup";
        String memberId = "member";
        StreamsTopicFixture topic = streamsTopicFixture("subtopology1", "foo", 2);
        StreamsGroupMember member = streamsGroupMemberBuilderWithDefaults(memberId)
            .setAssignedTasks(topic.assignedTasks(1, 0, 1))
            .build();
        GroupMetadataManagerTestContext context =
            new GroupMetadataManagerTestContext.Builder()
                .withMetadataImage(topic.metadataImage())
                .withStreamsGroupTaskAssignors(List.of(new MockTaskAssignor("sticky")))
                .withStreamsGroup(new StreamsGroupBuilder(groupId, 2)
                    .withMember(member)
                    .withTopology(StreamsTopology.fromHeartbeatRequest(topic.topology()))
                    .withMetadataHash(topic.metadataHash())
                    .withValidatedTopologyEpoch(0)
                    .withLastAssignmentConfigs(AssignmentConfigsImpl.DEFAULT)
                    .withTargetAssignment(member.memberId(), topic.targetAssignment(0))
                    .withTargetAssignmentEpoch(2))
                .build();
        StreamsGroupHeartbeatRequestData request = new StreamsGroupHeartbeatRequestData()
            .setGroupId(groupId)
            .setMemberId(memberId)
            .setMemberEpoch(1);

        StreamsGroupHeartbeatResponseData response = context.streamsGroupHeartbeat(request).response().data();
        assertEquals(1, response.memberEpoch());
        assertEquals(topic.responseTasks(0), response.activeTasks());

        // Without the response, the client still owns the task pending revocation.
        request
            .setActiveTasks(topic.requestTasks(List.of(0, 1)))
            .setStandbyTasks(List.of())
            .setWarmupTasks(List.of());
        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> retry = context.streamsGroupHeartbeat(request);
        assertResponseEquals(response, retry.response().data());
        assertEquals(List.of(), retry.records());

        request
            .setActiveTasks(topic.requestTasks(List.of(0)));
        assertEquals(2, context.streamsGroupHeartbeat(request).response().data().memberEpoch());
        context.assertNoRebalanceTimeout(groupId, memberId);
    }

    @Test
    public void testStreamsGroupHeartbeatResendsAssignmentAfterSameEpochResponseLoss() {
        String groupId = "fooup";
        String memberId = "member";
        StreamsTopicFixture topic = streamsTopicFixture("subtopology1", "foo", 1);
        StreamsGroupMember member = streamsGroupMemberBuilderWithDefaults(memberId)
            .setMemberEpoch(2)
            .setPreviousMemberEpoch(1)
            .setState(org.apache.kafka.coordinator.group.streams.MemberState.UNRELEASED_TASKS)
            .build();
        GroupMetadataManagerTestContext context =
            new GroupMetadataManagerTestContext.Builder()
                .withMetadataImage(topic.metadataImage())
                .withStreamsGroupTaskAssignors(List.of(new MockTaskAssignor("sticky")))
                .withStreamsGroup(new StreamsGroupBuilder(groupId, 2)
                    .withMember(member)
                    .withTopology(StreamsTopology.fromHeartbeatRequest(topic.topology()))
                    .withMetadataHash(topic.metadataHash())
                    .withValidatedTopologyEpoch(0)
                    .withLastAssignmentConfigs(AssignmentConfigsImpl.DEFAULT)
                    .withTargetAssignment(member.memberId(), topic.targetAssignment(0))
                    .withTargetAssignmentEpoch(2))
                .build();

        StreamsGroupHeartbeatRequestData request = new StreamsGroupHeartbeatRequestData()
            .setGroupId(groupId)
            .setMemberId(memberId)
            .setMemberEpoch(2);

        // The task's former owner has released it; assignment can advance without changing the member epoch.
        StreamsGroupHeartbeatResponseData response = context.streamsGroupHeartbeat(request).response().data();
        assertEquals(2, response.memberEpoch());
        assertEquals(topic.responseTasks(0), response.activeTasks());

        // The client missed the assignment and still reports no owned tasks.
        request
            .setActiveTasks(List.of())
            .setStandbyTasks(List.of())
            .setWarmupTasks(List.of());
        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> retry = context.streamsGroupHeartbeat(request);
        assertResponseEquals(response, retry.response().data());
        assertEquals(List.of(), retry.records());
    }

    @Test
    public void testStreamsGroupHeartbeatResponseVersion0() {
        String groupId = "fooup";
        String memberId = Uuid.randomUuid().toString();
        String subtopology1 = "subtopology1";
        String fooTopicName = "foo";
        Uuid fooTopicId = Uuid.randomUuid();
        Topology topology = new Topology().setSubtopologies(List.of(
            new Subtopology().setSubtopologyId(subtopology1).setSourceTopics(List.of(fooTopicName))
        ));

        MockTaskAssignor assignor = new MockTaskAssignor("sticky");
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroupTaskAssignors(List.of(assignor))
            .withMetadataImage(new MetadataImageBuilder()
                .addTopic(fooTopicId, fooTopicName, 2)
                .buildCoordinatorMetadataImage())
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_CONFIG, 0)
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, false)
            .build();

        assignor.prepareGroupAssignment(
            Map.of(memberId, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE, TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1))));

        // Send version 0 heartbeat request
        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result = context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId)
                .setMemberEpoch(0)
                .setRebalanceTimeoutMs(1500)
                .setTopology(topology)
                .setActiveTasks(List.of())
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of()),
            (short) 0 // Version 0
        );

        StreamsGroupHeartbeatResult response = result.response();
        StreamsGroupHeartbeatResponseData data = response.data();

        assertEquals(0, data.acceptableRecoveryLagLegacy(),
            "Version 0 response should NOT include acceptableRecoveryLagLegacy (should be default 0)");
        // It's ok for version0 to set `acceptableRecoveryLag` because the field is marked as `ignorable`
        assertEquals(10_000L, data.acceptableRecoveryLag(),
            "Version 0 response should NOT include acceptableRecoveryLag (should be default 10_000L)");

        // Verify other fields are set correctly
        assertEquals(memberId, data.memberId());
        assertEquals(2, data.memberEpoch());
        assertEquals(5000, data.heartbeatIntervalMs());
        assertEquals(60_000, data.taskOffsetIntervalMs());

        // Verify that AcceptableRecoveryLag (versions: "1+", ignorable: true) is dropped when the data is serialized
        // at version 0 and deserialized again, since a version-0 receiver would not know about it.
        ByteBufferAccessor serializedV0 = MessageUtil.toByteBufferAccessor(data, (short) 0);
        StreamsGroupHeartbeatResponseData deserializedData = new StreamsGroupHeartbeatResponseData();
        deserializedData.read(serializedV0, (short) 0);

        assertEquals(0, deserializedData.acceptableRecoveryLagLegacy(),
            "AcceptableRecoveryLagLegacy must survive the version-0 roundtrip unchanged");
        assertEquals(-1L, deserializedData.acceptableRecoveryLag(),
            "AcceptableRecoveryLag (ignorable, versions 1+) must be absent after version-0 roundtrip; should revert to default -1, even if it was set to default 10_000L");
    }

    @Test
    public void testStreamsGroupHeartbeatResponseVersion1() {
        String groupId = "fooup";
        String memberId = Uuid.randomUuid().toString();
        String subtopology1 = "subtopology1";
        String fooTopicName = "foo";
        Uuid fooTopicId = Uuid.randomUuid();
        Topology topology = new Topology().setSubtopologies(List.of(
            new Subtopology().setSubtopologyId(subtopology1).setSourceTopics(List.of(fooTopicName))
        ));

        MockTaskAssignor assignor = new MockTaskAssignor("sticky");
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroupTaskAssignors(List.of(assignor))
            .withMetadataImage(new MetadataImageBuilder()
                .addTopic(fooTopicId, fooTopicName, 2)
                .buildCoordinatorMetadataImage())
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_CONFIG, 0)
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, false)
            .build();

        assignor.prepareGroupAssignment(
            Map.of(memberId, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE, TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1))));

        // Send version 1 heartbeat request
        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result = context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId)
                .setMemberEpoch(0)
                .setRebalanceTimeoutMs(1500)
                .setTopology(topology)
                .setActiveTasks(List.of())
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of()),
            (short) 1  // Version 1
        );

        // Version 1 response should have AcceptableRecoveryLag (int64) set, not AcceptableRecoveryLagLegacy (int32)
        assertEquals(0, result.response().data().acceptableRecoveryLagLegacy(),
            "Version 1 response should NOT include acceptableRecoveryLagLegacy (should be default 0)");
        assertEquals(10_000L, result.response().data().acceptableRecoveryLag(),
            "Version 1 response should include acceptableRecoveryLag");

        // Verify other fields are set correctly
        assertEquals(memberId, result.response().data().memberId());
        assertEquals(2, result.response().data().memberEpoch());
        assertEquals(5000, result.response().data().heartbeatIntervalMs());
        assertEquals(60_000, result.response().data().taskOffsetIntervalMs());
    }

    @Test
    public void testStreamsGroupHeartbeatAlwaysSetsStatus() {
        String groupId = "fooup";
        String memberId = Uuid.randomUuid().toString();
        String subtopology1 = "subtopology1";
        String fooTopicName = "foo";
        Uuid fooTopicId = Uuid.randomUuid();
        Topology topology = new Topology().setSubtopologies(List.of(
            new Subtopology().setSubtopologyId(subtopology1).setSourceTopics(List.of(fooTopicName))
        ));

        MockTaskAssignor assignor = new MockTaskAssignor("sticky");
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroupTaskAssignors(List.of(assignor))
            .withMetadataImage(new MetadataImageBuilder()
                .addTopic(fooTopicId, fooTopicName, 2)
                .buildCoordinatorMetadataImage())
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_CONFIG, 0)
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, false)
            .build();

        // Prepare new assignment for the group.
        assignor.prepareGroupAssignment(
            Map.of(memberId, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE, TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1))));

        // Heartbeat with no errors should still have status field set to empty list.
        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result = context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId)
                .setMemberEpoch(0)
                .setRebalanceTimeoutMs(1500)
                .setTopology(topology)
                .setActiveTasks(List.of())
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of()));

        // Verify that status is always set, even when empty.
        assertResponseEquals(
            new StreamsGroupHeartbeatResponseData()
                .setMemberId(memberId)
                .setMemberEpoch(2)
                .setHeartbeatIntervalMs(5000)
                .setActiveTasks(List.of(
                    new StreamsGroupHeartbeatResponseData.TaskIds()
                        .setSubtopologyId(subtopology1)
                        .setPartitions(List.of(0, 1))))
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of())
                .setStatus(List.of())
                .setTaskOffsetIntervalMs(60_000)
                .setAcceptableRecoveryLag(10_000),
            result.response().data()
        );

        // Verify status field is present in subsequent heartbeats as well.
        result = context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId)
                .setMemberEpoch(result.response().data().memberEpoch()));

        assertResponseEquals(
            new StreamsGroupHeartbeatResponseData()
                .setMemberId(memberId)
                .setMemberEpoch(2)
                .setHeartbeatIntervalMs(5000)
                .setStatus(List.of())
                .setTaskOffsetIntervalMs(60_000)
                .setAcceptableRecoveryLag(10_000),
            result.response().data()
        );
    }

    @Test
    public void testStreamsInitialRebalanceDelayEmptyDuringDelayAssignsAfterTimer() {
        String groupId = "fooup";
        String memberId = Uuid.randomUuid().toString();
        String subtopology1 = "subtopology1";
        String fooTopicName = "foo";
        Uuid fooTopicId = Uuid.randomUuid();
        Topology topology = new Topology().setSubtopologies(List.of(
            new Subtopology().setSubtopologyId(subtopology1).setSourceTopics(List.of(fooTopicName))
        ));

        MockTaskAssignor assignor = new MockTaskAssignor("sticky");
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroupTaskAssignors(List.of(assignor))
            .withMetadataImage(new MetadataImageBuilder()
                .addTopic(fooTopicId, fooTopicName, 2)
                .buildCoordinatorMetadataImage())
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_CONFIG, 1000)
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, false)
            .build();

        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result;

        result = context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId)
                .setMemberEpoch(0)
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
                .setPartitionsByUserEndpoint(null)
                .setEndpointInformationEpoch(0)
                .setStatus(List.of(
                    new StreamsGroupHeartbeatResponseData.Status()
                        .setStatusCode(Status.ASSIGNMENT_DELAYED.code())
                        .setStatusDetail("Assignment delayed due to the configured initial rebalance delay.")
                ))
                .setTaskOffsetIntervalMs(60_000)
                .setAcceptableRecoveryLag(10_000),
            result.response().data()
        );

        // A second heartbeat, still within the delay window, is needed for the topology to be
        // configured on the group (the first join computes it on a throwaway group instance).
        context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId)
                .setMemberEpoch(1)
                .setActiveTasks(List.of())
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of()));

        assignor.prepareGroupAssignment(
                Map.of(memberId, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE, TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1))));

        context.sleep(10000);

        // The delay timer firing must update the target assignment without requiring a subsequent
        // heartbeat.
        StreamsGroup group = context.groupMetadataManager.streamsGroup(groupId);
        assertEquals(
            TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE, TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1)),
            group.targetAssignment(memberId, Optional.empty())
        );

        result = context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId)
                .setMemberEpoch(1)
                .setActiveTasks(List.of())
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of()));

        assertResponseEquals(
            new StreamsGroupHeartbeatResponseData()
                .setMemberId(memberId)
                .setMemberEpoch(2)
                .setHeartbeatIntervalMs(5000)
                .setActiveTasks(List.of(
                    new StreamsGroupHeartbeatResponseData.TaskIds()
                        .setSubtopologyId(subtopology1)
                        .setPartitions(List.of(0, 1))))
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of())
                .setStatus(List.of())
                .setTaskOffsetIntervalMs(60_000)
                .setAcceptableRecoveryLag(10_000),
            result.response().data()
        );
    }

    @Test
    public void testStreamsRebalanceDelayWhenJoiningEmptyGroupWithNonZeroEpoch() {
        String groupId = "fooup";
        String memberId = Uuid.randomUuid().toString();
        String subtopology1 = "subtopology1";
        String fooTopicName = "foo";
        Uuid fooTopicId = Uuid.randomUuid();
        Topology topology = new Topology().setSubtopologies(List.of(
            new Subtopology().setSubtopologyId(subtopology1).setSourceTopics(List.of(fooTopicName))
        ));

        MockTaskAssignor assignor = new MockTaskAssignor("sticky");
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroupTaskAssignors(List.of(assignor))
            .withMetadataImage(new MetadataImageBuilder()
                .addTopic(fooTopicId, fooTopicName, 2)
                .buildCoordinatorMetadataImage())
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_CONFIG, 1000)
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, false)
            .withStreamsGroup(new StreamsGroupBuilder(groupId, 10))
            .build();

        StreamsGroup group = context.groupMetadataManager.streamsGroup(groupId);
        assertTrue(group.isEmpty());
        assertEquals(10, group.groupEpoch());

        assignor.prepareGroupAssignment(
            Map.of(memberId, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE, TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1))));

        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result;

        result = context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId)
                .setMemberEpoch(0)
                .setRebalanceTimeoutMs(10000)
                .setTopology(topology)
                .setActiveTasks(List.of())
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of()));

        int memberEpoch = result.response().data().memberEpoch();
        assertTrue(result.response().data().activeTasks().isEmpty());

        context.sleep(2000);

        // The delay timer firing must update the target assignment without requiring a subsequent
        // heartbeat.
        assertEquals(
            TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE, TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1)),
            group.targetAssignment(memberId, Optional.empty())
        );

        result = context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId)
                .setMemberEpoch(memberEpoch)
                .setActiveTasks(List.of())
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of()));

        assertFalse(result.response().data().activeTasks().isEmpty());
    }

    @Test
    public void testStreamsReconciliationProcess() {
        String groupId = "fooup";
        String memberId1 = Uuid.randomUuid().toString();
        String memberId2 = Uuid.randomUuid().toString();
        String memberId3 = Uuid.randomUuid().toString();
        String subtopology1 = "subtopology1";
        String fooTopicName = "foo";
        Uuid fooTopicId = Uuid.randomUuid();
        String subtopology2 = "subtopology2";
        String barTopicName = "bar";
        Uuid barTopicId = Uuid.randomUuid();
        Topology topology = new Topology().setSubtopologies(List.of(
            new Subtopology().setSubtopologyId(subtopology1).setSourceTopics(List.of(fooTopicName)),
            new Subtopology().setSubtopologyId(subtopology2).setSourceTopics(List.of(barTopicName))
        ));

        CoordinatorMetadataImage metadataImage = new MetadataImageBuilder()
            .addTopic(fooTopicId, fooTopicName, 6)
            .addTopic(barTopicId, barTopicName, 3)
            .buildCoordinatorMetadataImage();
        long groupMetadataHash = computeGroupHash(Map.of(
            fooTopicName, computeTopicHash(fooTopicName, metadataImage),
            barTopicName, computeTopicHash(barTopicName, metadataImage)
        ));

        MockTaskAssignor assignor = new MockTaskAssignor("sticky");
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, false)
            .withStreamsGroupTaskAssignors(List.of(assignor))
            .withMetadataImage(metadataImage)
            .withStreamsGroup(new StreamsGroupBuilder(groupId, 10)
                .withMember(streamsGroupMemberBuilderWithDefaults(memberId1)
                    .setMemberEpoch(10)
                    .setPreviousMemberEpoch(9)
                    .setAssignedTasks(mkTasksTupleWithCommonEpoch(TaskRole.ACTIVE, 10,
                        TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1, 2),
                        TaskAssignmentTestUtil.mkTasks(subtopology2, 0, 1)))
                    .build())
                .withMember(streamsGroupMemberBuilderWithDefaults(memberId2)
                    .setMemberEpoch(10)
                    .setPreviousMemberEpoch(9)
                    .setAssignedTasks(mkTasksTupleWithCommonEpoch(TaskRole.ACTIVE, 10,
                        TaskAssignmentTestUtil.mkTasks(subtopology1, 3, 4, 5),
                        TaskAssignmentTestUtil.mkTasks(subtopology2, 2)))
                    .build())
                .withTopology(StreamsTopology.fromHeartbeatRequest(topology))
                .withTargetAssignment(memberId1, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                    TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1, 2),
                    TaskAssignmentTestUtil.mkTasks(subtopology2, 0, 1)))
                .withTargetAssignment(memberId2, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                    TaskAssignmentTestUtil.mkTasks(subtopology1, 3, 4, 5),
                    TaskAssignmentTestUtil.mkTasks(subtopology2, 2)))
                .withTargetAssignmentEpoch(10)
                .withMetadataHash(groupMetadataHash)
                .withValidatedTopologyEpoch(0)
            )
            .build();

        // Prepare new assignment for the group.
        assignor.prepareGroupAssignment(Map.of(
            memberId1, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1),
                TaskAssignmentTestUtil.mkTasks(subtopology2, 0)
            ),
            memberId2, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                TaskAssignmentTestUtil.mkTasks(subtopology1, 2, 3),
                TaskAssignmentTestUtil.mkTasks(subtopology2, 2)
            ),
            memberId3, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                TaskAssignmentTestUtil.mkTasks(subtopology1, 4, 5),
                TaskAssignmentTestUtil.mkTasks(subtopology2, 1)
            )
        ));

        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result;

        // Members in the group are in Stable state.
        assertEquals(org.apache.kafka.coordinator.group.streams.MemberState.STABLE, context.streamsGroupMemberState(groupId, memberId1));
        assertEquals(org.apache.kafka.coordinator.group.streams.MemberState.STABLE, context.streamsGroupMemberState(groupId, memberId2));
        assertEquals(StreamsGroup.StreamsGroupState.STABLE, context.streamsGroupState(groupId));

        // Member 3 joins the group. This triggers the computation of a new target assignment
        // for the group. Member 3 does not get any assigned tasks yet because they are
        // all owned by other members. However, it transitions to epoch 11 and the
        // Unreleased Tasks state.
        result = context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId3)
                .setMemberEpoch(0)
                .setRebalanceTimeoutMs(1500)
                .setTopology(topology)
                .setActiveTasks(List.of())
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of()));

        assertResponseEquals(
            new StreamsGroupHeartbeatResponseData()
                .setMemberId(memberId3)
                .setMemberEpoch(11)
                .setHeartbeatIntervalMs(5000)
                .setActiveTasks(List.of())
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of())
                .setStatus(List.of())
                .setTaskOffsetIntervalMs(60_000)
                .setAcceptableRecoveryLag(10_000),
            result.response().data()
        );

        // We only check the last record as the subscription/target assignment updates are
        // already covered by other tests.
        assertRecordEquals(
            StreamsCoordinatorRecordHelpers.newStreamsGroupCurrentAssignmentRecord(groupId, streamsGroupMemberBuilderWithDefaults(memberId3)
                .setState(org.apache.kafka.coordinator.group.streams.MemberState.UNRELEASED_TASKS)
                .setMemberEpoch(11)
                .setPreviousMemberEpoch(0)
                .build()),
            result.records().get(result.records().size() - 1)
        );

        assertEquals(org.apache.kafka.coordinator.group.streams.MemberState.UNRELEASED_TASKS,
            context.streamsGroupMemberState(groupId, memberId3));
        assertEquals(StreamsGroup.StreamsGroupState.RECONCILING, context.streamsGroupState(groupId));

        // Member 1 heartbeats. It remains at epoch 10 but transitions to Unrevoked Tasks
        // state until it acknowledges the revocation of its tasks. The response contains the new
        // assignment without the tasks that must be revoked.
        result = context.streamsGroupHeartbeat(new StreamsGroupHeartbeatRequestData()
            .setGroupId(groupId)
            .setMemberId(memberId1)
            .setMemberEpoch(10));

        assertResponseEquals(
            new StreamsGroupHeartbeatResponseData()
                .setMemberId(memberId1)
                .setMemberEpoch(10)
                .setHeartbeatIntervalMs(5000)
                .setActiveTasks(List.of(
                    new StreamsGroupHeartbeatResponseData.TaskIds()
                        .setSubtopologyId(subtopology1)
                        .setPartitions(List.of(0, 1)),
                    new StreamsGroupHeartbeatResponseData.TaskIds()
                        .setSubtopologyId(subtopology2)
                        .setPartitions(List.of(0))
                ))
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of())
                .setStatus(List.of())
                .setTaskOffsetIntervalMs(60_000)
                .setAcceptableRecoveryLag(10_000),
            result.response().data()
        );

        assertRecordsEquals(List.of(
                StreamsCoordinatorRecordHelpers.newStreamsGroupCurrentAssignmentRecord(groupId, streamsGroupMemberBuilderWithDefaults(memberId1)
                    .setState(org.apache.kafka.coordinator.group.streams.MemberState.UNREVOKED_TASKS)
                    .setMemberEpoch(10)
                    .setPreviousMemberEpoch(10)
                    .setAssignedTasks(mkTasksTupleWithCommonEpoch(TaskRole.ACTIVE, 10,
                        TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1),
                        TaskAssignmentTestUtil.mkTasks(subtopology2, 0)))
                    .setTasksPendingRevocation(mkTasksTupleWithCommonEpoch(TaskRole.ACTIVE, 10,
                        TaskAssignmentTestUtil.mkTasks(subtopology1, 2),
                        TaskAssignmentTestUtil.mkTasks(subtopology2, 1)))
                    .build())),
            result.records()
        );

        assertEquals(org.apache.kafka.coordinator.group.streams.MemberState.UNREVOKED_TASKS,
            context.streamsGroupMemberState(groupId, memberId1));
        assertEquals(StreamsGroup.StreamsGroupState.RECONCILING, context.streamsGroupState(groupId));

        // Member 2 heartbeats. It remains at epoch 10 but transitions to Unrevoked Tasks
        // state until it acknowledges the revocation of its tasks. The response contains the new
        // assignment without the tasks that must be revoked.
        result = context.streamsGroupHeartbeat(new StreamsGroupHeartbeatRequestData()
            .setGroupId(groupId)
            .setMemberId(memberId2)
            .setMemberEpoch(10));

        assertResponseEquals(
            new StreamsGroupHeartbeatResponseData()
                .setMemberId(memberId2)
                .setMemberEpoch(10)
                .setHeartbeatIntervalMs(5000)
                .setActiveTasks(List.of(
                    new StreamsGroupHeartbeatResponseData.TaskIds()
                        .setSubtopologyId(subtopology1)
                        .setPartitions(List.of(3)),
                    new StreamsGroupHeartbeatResponseData.TaskIds()
                        .setSubtopologyId(subtopology2)
                        .setPartitions(List.of(2))
                ))
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of())
                .setStatus(List.of())
                .setTaskOffsetIntervalMs(60_000)
                .setAcceptableRecoveryLag(10_000),
            result.response().data()
        );

        assertRecordsEquals(List.of(
                StreamsCoordinatorRecordHelpers.newStreamsGroupCurrentAssignmentRecord(groupId, streamsGroupMemberBuilderWithDefaults(memberId2)
                    .setState(org.apache.kafka.coordinator.group.streams.MemberState.UNREVOKED_TASKS)
                    .setMemberEpoch(10)
                    .setPreviousMemberEpoch(10)
                    .setAssignedTasks(mkTasksTupleWithCommonEpoch(TaskRole.ACTIVE, 10,
                        TaskAssignmentTestUtil.mkTasks(subtopology1, 3),
                        TaskAssignmentTestUtil.mkTasks(subtopology2, 2)))
                    .setTasksPendingRevocation(mkTasksTupleWithCommonEpoch(TaskRole.ACTIVE, 10,
                        TaskAssignmentTestUtil.mkTasks(subtopology1, 4, 5)))
                    .build())),
            result.records()
        );

        assertEquals(org.apache.kafka.coordinator.group.streams.MemberState.UNREVOKED_TASKS,
            context.streamsGroupMemberState(groupId, memberId2));
        assertEquals(StreamsGroup.StreamsGroupState.RECONCILING, context.streamsGroupState(groupId));

        // Member 3 heartbeats. The response does not contain any assignment
        // because the member is still waiting on other members to revoke tasks.
        result = context.streamsGroupHeartbeat(new StreamsGroupHeartbeatRequestData()
            .setGroupId(groupId)
            .setMemberId(memberId3)
            .setMemberEpoch(11));

        assertResponseEquals(
            new StreamsGroupHeartbeatResponseData()
                .setMemberId(memberId3)
                .setMemberEpoch(11)
                .setHeartbeatIntervalMs(5000)
                .setStatus(List.of())
                .setTaskOffsetIntervalMs(60_000)
                .setAcceptableRecoveryLag(10_000),
            result.response().data()
        );

        assertRecordsEquals(List.of(
                StreamsCoordinatorRecordHelpers.newStreamsGroupCurrentAssignmentRecord(groupId, streamsGroupMemberBuilderWithDefaults(memberId3)
                    .setState(org.apache.kafka.coordinator.group.streams.MemberState.UNRELEASED_TASKS)
                    .setMemberEpoch(11)
                    .setPreviousMemberEpoch(11)
                    .build())),
            result.records()
        );

        assertEquals(org.apache.kafka.coordinator.group.streams.MemberState.UNRELEASED_TASKS,
            context.streamsGroupMemberState(groupId, memberId3));
        assertEquals(StreamsGroup.StreamsGroupState.RECONCILING, context.streamsGroupState(groupId));

        // Member 1 acknowledges the revocation of the tasks. It does so by providing the
        // tasks that it still owns in the request. This allows him to transition to epoch 11
        // and to the Stable state.
        result = context.streamsGroupHeartbeat(new StreamsGroupHeartbeatRequestData()
            .setGroupId(groupId)
            .setMemberId(memberId1)
            .setMemberEpoch(10)
            .setActiveTasks(List.of(
                new StreamsGroupHeartbeatRequestData.TaskIds()
                    .setSubtopologyId(subtopology1)
                    .setPartitions(List.of(0, 1)),
                new StreamsGroupHeartbeatRequestData.TaskIds()
                    .setSubtopologyId(subtopology2)
                    .setPartitions(List.of(0))
            ))
            .setStandbyTasks(List.of())
            .setWarmupTasks(List.of()));

        assertResponseEquals(
            new StreamsGroupHeartbeatResponseData()
                .setMemberId(memberId1)
                .setMemberEpoch(11)
                .setHeartbeatIntervalMs(5000)
                .setActiveTasks(List.of(
                    new StreamsGroupHeartbeatResponseData.TaskIds()
                        .setSubtopologyId(subtopology1)
                        .setPartitions(List.of(0, 1)),
                    new StreamsGroupHeartbeatResponseData.TaskIds()
                        .setSubtopologyId(subtopology2)
                        .setPartitions(List.of(0))))
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of())
                .setStatus(List.of())
                .setTaskOffsetIntervalMs(60_000)
                .setAcceptableRecoveryLag(10_000),
            result.response().data()
        );

        assertRecordsEquals(List.of(
                StreamsCoordinatorRecordHelpers.newStreamsGroupCurrentAssignmentRecord(groupId, streamsGroupMemberBuilderWithDefaults(memberId1)
                    .setMemberEpoch(11)
                    .setPreviousMemberEpoch(10)
                    // Assignment epoch not bumped
                    .setAssignedTasks(mkTasksTupleWithCommonEpoch(TaskRole.ACTIVE, 10,
                        TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1),
                        TaskAssignmentTestUtil.mkTasks(subtopology2, 0)))
                    .build())),
            result.records()
        );

        assertEquals(org.apache.kafka.coordinator.group.streams.MemberState.STABLE, context.streamsGroupMemberState(groupId, memberId1));
        assertEquals(StreamsGroup.StreamsGroupState.RECONCILING, context.streamsGroupState(groupId));

        // Member 2 heartbeats but without acknowledging the revocation yet. This is basically a no-op.
        result = context.streamsGroupHeartbeat(new StreamsGroupHeartbeatRequestData()
            .setGroupId(groupId)
            .setMemberId(memberId2)
            .setMemberEpoch(10));

        assertResponseEquals(
            new StreamsGroupHeartbeatResponseData()
                .setMemberId(memberId2)
                .setMemberEpoch(10)
                .setHeartbeatIntervalMs(5000)
                .setStatus(List.of())
                .setTaskOffsetIntervalMs(60_000)
                .setAcceptableRecoveryLag(10_000),
            result.response().data()
        );

        assertEquals(List.of(), result.records());
        assertEquals(org.apache.kafka.coordinator.group.streams.MemberState.UNREVOKED_TASKS,
            context.streamsGroupMemberState(groupId, memberId2));
        assertEquals(StreamsGroup.StreamsGroupState.RECONCILING, context.streamsGroupState(groupId));

        // Member 3 heartbeats. It receives the tasks revoked by member 1 but remains
        // in Unreleased tasks state because it still waits on other tasks.
        result = context.streamsGroupHeartbeat(new StreamsGroupHeartbeatRequestData()
            .setGroupId(groupId)
            .setMemberId(memberId3)
            .setMemberEpoch(11));

        assertResponseEquals(
            new StreamsGroupHeartbeatResponseData()
                .setMemberId(memberId3)
                .setMemberEpoch(11)
                .setHeartbeatIntervalMs(5000)
                .setActiveTasks(List.of(
                    new StreamsGroupHeartbeatResponseData.TaskIds()
                        .setSubtopologyId(subtopology2)
                        .setPartitions(List.of(1))))
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of())
                .setStatus(List.of())
                .setTaskOffsetIntervalMs(60_000)
                .setAcceptableRecoveryLag(10_000),
            result.response().data()
        );

        assertRecordsEquals(List.of(
                StreamsCoordinatorRecordHelpers.newStreamsGroupCurrentAssignmentRecord(groupId, streamsGroupMemberBuilderWithDefaults(memberId3)
                    .setState(org.apache.kafka.coordinator.group.streams.MemberState.UNRELEASED_TASKS)
                    .setMemberEpoch(11)
                    .setPreviousMemberEpoch(11)
                    .setAssignedTasks(mkTasksTupleWithCommonEpoch(TaskRole.ACTIVE, 11,
                        TaskAssignmentTestUtil.mkTasks(subtopology2, 1)))
                    .build())),
            result.records()
        );

        assertEquals(org.apache.kafka.coordinator.group.streams.MemberState.UNRELEASED_TASKS,
            context.streamsGroupMemberState(groupId, memberId3));
        assertEquals(StreamsGroup.StreamsGroupState.RECONCILING, context.streamsGroupState(groupId));

        // Member 3 heartbeats. Member 2 has not acknowledged the revocation of its tasks so
        // member keeps its current assignment.
        result = context.streamsGroupHeartbeat(new StreamsGroupHeartbeatRequestData()
            .setGroupId(groupId)
            .setMemberId(memberId3)
            .setMemberEpoch(11));

        assertResponseEquals(
            new StreamsGroupHeartbeatResponseData()
                .setMemberId(memberId3)
                .setMemberEpoch(11)
                .setHeartbeatIntervalMs(5000)
                .setStatus(List.of())
                .setTaskOffsetIntervalMs(60_000)
                .setAcceptableRecoveryLag(10_000),
            result.response().data()
        );

        assertEquals(List.of(), result.records());
        assertEquals(org.apache.kafka.coordinator.group.streams.MemberState.UNRELEASED_TASKS,
            context.streamsGroupMemberState(groupId, memberId3));
        assertEquals(StreamsGroup.StreamsGroupState.RECONCILING, context.streamsGroupState(groupId));

        // Member 2 acknowledges the revocation of the tasks. It does so by providing the
        // tasks that it still owns in the request. This allows him to transition to epoch 11
        // and to the Stable state.
        result = context.streamsGroupHeartbeat(new StreamsGroupHeartbeatRequestData()
            .setGroupId(groupId)
            .setMemberId(memberId2)
            .setMemberEpoch(10)
            .setActiveTasks(List.of(
                new StreamsGroupHeartbeatRequestData.TaskIds()
                    .setSubtopologyId(subtopology1)
                    .setPartitions(List.of(3)),
                new StreamsGroupHeartbeatRequestData.TaskIds()
                    .setSubtopologyId(subtopology2)
                    .setPartitions(List.of(2))
            ))
            .setStandbyTasks(List.of())
            .setWarmupTasks(List.of())
        );

        assertResponseEquals(
            new StreamsGroupHeartbeatResponseData()
                .setMemberId(memberId2)
                .setMemberEpoch(11)
                .setHeartbeatIntervalMs(5000)
                .setActiveTasks(List.of(
                    new StreamsGroupHeartbeatResponseData.TaskIds()
                        .setSubtopologyId(subtopology1)
                        .setPartitions(List.of(2, 3)),
                    new StreamsGroupHeartbeatResponseData.TaskIds()
                        .setSubtopologyId(subtopology2)
                        .setPartitions(List.of(2))
                ))
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of())
                .setStatus(List.of())
                .setTaskOffsetIntervalMs(60_000)
                .setAcceptableRecoveryLag(10_000),
            result.response().data()
        );

        assertRecordsEquals(List.of(
                StreamsCoordinatorRecordHelpers.newStreamsGroupCurrentAssignmentRecord(groupId, streamsGroupMemberBuilderWithDefaults(memberId2)
                    .setMemberEpoch(11)
                    .setPreviousMemberEpoch(10)
                    // Assignment epoch of previous tasks is preserved, new tasks gets new assignment epoch
                    .setAssignedTasks(mkTasksTupleWithEpochs(TaskRole.ACTIVE,
                        mkTasksWithEpochs(subtopology1, Map.of(2, 11, 3, 10)),
                        mkTasksWithEpochs(subtopology2, Map.of(2, 10))
                    ))
                    .build())),
            result.records()
        );

        assertEquals(org.apache.kafka.coordinator.group.streams.MemberState.STABLE, context.streamsGroupMemberState(groupId, memberId2));
        assertEquals(StreamsGroup.StreamsGroupState.RECONCILING, context.streamsGroupState(groupId));

        // Member 3 heartbeats to acknowledge its current assignment. It receives all its tasks and
        // transitions to Stable state.
        result = context.streamsGroupHeartbeat(new StreamsGroupHeartbeatRequestData()
            .setGroupId(groupId)
            .setMemberId(memberId3)
            .setMemberEpoch(11)
            .setActiveTasks(List.of(
                new StreamsGroupHeartbeatRequestData.TaskIds()
                    .setSubtopologyId(subtopology2)
                    .setPartitions(List.of(1))))
            .setStandbyTasks(List.of())
            .setWarmupTasks(List.of()));

        assertResponseEquals(
            new StreamsGroupHeartbeatResponseData()
                .setMemberId(memberId3)
                .setMemberEpoch(11)
                .setHeartbeatIntervalMs(5000)
                .setActiveTasks(List.of(
                    new StreamsGroupHeartbeatResponseData.TaskIds()
                        .setSubtopologyId(subtopology1)
                        .setPartitions(List.of(4, 5)),
                    new StreamsGroupHeartbeatResponseData.TaskIds()
                        .setSubtopologyId(subtopology2)
                        .setPartitions(List.of(1))))
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of())
                .setStatus(List.of())
                .setTaskOffsetIntervalMs(60_000)
                .setAcceptableRecoveryLag(10_000),
            result.response().data()
        );

        assertRecordsEquals(List.of(
                StreamsCoordinatorRecordHelpers.newStreamsGroupCurrentAssignmentRecord(groupId, streamsGroupMemberBuilderWithDefaults(memberId3)
                    .setMemberEpoch(11)
                    .setPreviousMemberEpoch(11)
                    // All tasks were assigned in epoch 11
                    .setAssignedTasks(mkTasksTupleWithEpochs(TaskRole.ACTIVE,
                        mkTasksWithEpochs(subtopology1, Map.of(4, 11, 5, 11)),
                        mkTasksWithEpochs(subtopology2, Map.of(1, 11))))
                    .build())),
            result.records()
        );

        assertEquals(org.apache.kafka.coordinator.group.streams.MemberState.STABLE, context.streamsGroupMemberState(groupId, memberId3));
        assertEquals(StreamsGroup.StreamsGroupState.STABLE, context.streamsGroupState(groupId));
    }

    @Test
    public void testStreamsStreamsGroupStates() {
        String groupId = "fooup";
        String memberId1 = Uuid.randomUuid().toString();
        String subtopology1 = "subtopology1";
        String fooTopicName = "foo";
        Uuid fooTopicId = Uuid.randomUuid();
        String subtopology2 = "subtopology2";
        String barTopicName = "bar";
        Uuid barTopicId = Uuid.randomUuid();
        Topology topology = new Topology().setSubtopologies(List.of(
            new Subtopology().setSubtopologyId(subtopology1).setSourceTopics(List.of(fooTopicName)),
            new Subtopology().setSubtopologyId(subtopology2).setSourceTopics(List.of(barTopicName))
        ));

        CoordinatorMetadataImage metadataImage = new MetadataImageBuilder()
            .addTopic(fooTopicId, fooTopicName, 6)
            .addTopic(barTopicId, barTopicName, 3)
            .buildCoordinatorMetadataImage();

        long groupMetadataHash = computeGroupHash(Map.of(
            fooTopicName, computeTopicHash(fooTopicName, metadataImage),
            barTopicName, computeTopicHash(barTopicName, metadataImage)
        ));

        MockTaskAssignor assignor = new MockTaskAssignor("sticky");
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroupTaskAssignors(List.of(assignor))
            .withMetadataImage(metadataImage)
            .withStreamsGroup(new StreamsGroupBuilder(groupId, 10))
            .build();

        assertEquals(StreamsGroup.StreamsGroupState.EMPTY, context.streamsGroupState(groupId));

        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupTopologyRecord(groupId, topology));
        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupMemberRecord(groupId, streamsGroupMemberBuilderWithDefaults(memberId1)
            .build()));
        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupMetadataRecord(groupId, 11, groupMetadataHash, -1, AssignmentConfigsImpl.DEFAULT, -1, -1));

        assertEquals(StreamsGroupState.NOT_READY, context.streamsGroupState(groupId));

        context.groupMetadataManager.getStreamsGroupOrThrow(groupId)
            .setValidatedTopologyEpoch(0);

        assertEquals(StreamsGroup.StreamsGroupState.ASSIGNING, context.streamsGroupState(groupId));

        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentRecord(groupId, memberId1,
            TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                TaskAssignmentTestUtil.mkTasks(subtopology1, 1, 2, 3))));
        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentMetadataRecord(groupId, 11, 12345L));

        assertEquals(StreamsGroup.StreamsGroupState.RECONCILING, context.streamsGroupState(groupId));

        context.replay(
            StreamsCoordinatorRecordHelpers.newStreamsGroupCurrentAssignmentRecord(groupId, streamsGroupMemberBuilderWithDefaults(memberId1)
                .setState(org.apache.kafka.coordinator.group.streams.MemberState.UNREVOKED_TASKS)
                .setMemberEpoch(11)
                .setPreviousMemberEpoch(10)
                .setAssignedTasks(
                    mkTasksTupleWithCommonEpoch(TaskRole.ACTIVE, 11,
                        TaskAssignmentTestUtil.mkTasks(subtopology1, 1, 2, 3)))
                .build()));

        assertEquals(StreamsGroup.StreamsGroupState.RECONCILING, context.streamsGroupState(groupId));

        context.replay(
            StreamsCoordinatorRecordHelpers.newStreamsGroupCurrentAssignmentRecord(groupId, streamsGroupMemberBuilderWithDefaults(memberId1)
                .setMemberEpoch(11)
                .setPreviousMemberEpoch(10)
                .setAssignedTasks(
                    mkTasksTupleWithCommonEpoch(TaskRole.ACTIVE, 11,
                        TaskAssignmentTestUtil.mkTasks(subtopology1, 1, 2, 3)))
                .build()));

        assertEquals(StreamsGroup.StreamsGroupState.STABLE, context.streamsGroupState(groupId));
    }

    @Test
    public void testStreamsTaskAssignorExceptionOnRegularHeartbeat() {
        String groupId = "fooup";
        String memberId1 = Uuid.randomUuid().toString();
        String subtopology1 = "subtopology1";
        String fooTopicName = "foo";
        Uuid fooTopicId = Uuid.randomUuid();
        String subtopology2 = "subtopology2";
        String barTopicName = "bar";
        Uuid barTopicId = Uuid.randomUuid();
        Topology topology = new Topology().setSubtopologies(List.of(
            new Subtopology().setSubtopologyId(subtopology1).setSourceTopics(List.of(fooTopicName)),
            new Subtopology().setSubtopologyId(subtopology2).setSourceTopics(List.of(barTopicName))
        ));

        TaskAssignor assignor = mock(TaskAssignor.class);
        when(assignor.name()).thenReturn("sticky");
        when(assignor.assign(any(), any())).thenThrow(new TaskAssignorException("Assignment failed."));
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroupTaskAssignors(List.of(assignor))
            .withMetadataImage(new MetadataImageBuilder()
                .addTopic(fooTopicId, fooTopicName, 6)
                .addTopic(barTopicId, barTopicName, 3)
                .buildCoordinatorMetadataImage())
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_CONFIG, 0)
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, false)
            .build();

        // Member 1 joins the streams group. The request fails because the
        // target assignment computation failed.
        UnknownServerException e = assertThrows(UnknownServerException.class, () ->
            context.streamsGroupHeartbeat(
                new StreamsGroupHeartbeatRequestData()
                    .setGroupId(groupId)
                    .setMemberId(memberId1)
                    .setMemberEpoch(0)
                    .setRebalanceTimeoutMs(1500)
                    .setTopology(topology)
                    .setActiveTasks(List.of())
                    .setStandbyTasks(List.of())
                    .setWarmupTasks(List.of())));
        assertEquals("Failed to compute a new target assignment for epoch 2: Assignment failed.", e.getMessage());
    }

    @Test
    public void testStreamsPartitionMetadataRefreshedAfterGroupIsLoaded() {
        String groupId = "fooup";
        String memberId = Uuid.randomUuid().toString();
        String subtopology1 = "subtopology1";
        String fooTopicName = "foo";
        Uuid fooTopicId = Uuid.randomUuid();
        Topology topology = new Topology().setSubtopologies(List.of(
            new Subtopology().setSubtopologyId(subtopology1).setSourceTopics(List.of(fooTopicName))
        ));

        CoordinatorMetadataImage metadataImage = new MetadataImageBuilder()
            .addTopic(fooTopicId, fooTopicName, 6)
            .buildCoordinatorMetadataImage();

        MockTaskAssignor assignor = new MockTaskAssignor("sticky");
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, false)
            .withStreamsGroupTaskAssignors(List.of(assignor))
            .withMetadataImage(metadataImage)
            .withStreamsGroup(new StreamsGroupBuilder(groupId, 10)
                .withMember(streamsGroupMemberBuilderWithDefaults(memberId)
                    .setMemberEpoch(10)
                    .setPreviousMemberEpoch(10)
                    .setAssignedTasks(mkTasksTupleWithCommonEpoch(TaskRole.ACTIVE, 10,
                        TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1, 2)))
                    .build())
                .withTopology(StreamsTopology.fromHeartbeatRequest(topology))
                .withTargetAssignment(memberId, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                    TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1, 2)))
                .withTargetAssignmentEpoch(10)
                .withMetadataHash(computeGroupHash(Map.of(
                    // foo only has 3 tasks stored in the metadata but foo has
                    // 6 partitions the metadata image.
                    fooTopicName, computeTopicHash(
                        fooTopicName,
                        new MetadataImageBuilder()
                            .addTopic(fooTopicId, fooTopicName, 3)
                            .buildCoordinatorMetadataImage())
                ))))
            .build();

        // The metadata refresh flag should be true.
        StreamsGroup streamsGroup = context.groupMetadataManager
            .streamsGroup(groupId);
        assertTrue(streamsGroup.hasMetadataExpired(context.time.milliseconds()));

        // Prepare the assignment result.
        assignor.prepareGroupAssignment(Map.of(memberId, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
            TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1, 2, 3, 4, 5)
        )));

        // Heartbeat.
        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result = context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId)
                .setMemberEpoch(10));

        // The member gets tasks 3, 4 and 5 assigned.
        assertResponseEquals(
            new StreamsGroupHeartbeatResponseData()
                .setMemberId(memberId)
                .setMemberEpoch(11)
                .setHeartbeatIntervalMs(5000)
                .setActiveTasks(List.of(
                    new StreamsGroupHeartbeatResponseData.TaskIds()
                        .setSubtopologyId(subtopology1)
                        .setPartitions(List.of(0, 1, 2, 3, 4, 5))
                ))
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of())
                .setStatus(List.of())
                .setTaskOffsetIntervalMs(60_000)
                .setAcceptableRecoveryLag(10_000),
            result.response().data()
        );

        StreamsGroupMember expectedMember = streamsGroupMemberBuilderWithDefaults(memberId)
            .setMemberEpoch(11)
            .setPreviousMemberEpoch(10)
            .setAssignedTasks(mkTasksTupleWithEpochs(TaskRole.ACTIVE,
                mkTasksWithEpochs(subtopology1,
                    Map.of(
                        0, 10, // 0, 1, 2 were already assigned in epoch 10
                        1, 10,
                        2, 10,
                        3, 11, // 3, 4, 5 were added in epoch 11
                        4, 11,
                        5, 11
                    ))
            ))
            .build();

        List<CoordinatorRecord> expectedRecords = List.of(
            StreamsCoordinatorRecordHelpers.newStreamsGroupMetadataRecord(
                groupId,
                11,
                computeGroupHash(Map.of(fooTopicName, computeTopicHash(fooTopicName, metadataImage))),
                0,
                AssignmentConfigsImpl.DEFAULT,
                -1,
                -1
            ),
            StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentRecord(groupId, memberId,
                TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                    TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1, 2, 3, 4, 5)
                )),
            StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentMetadataRecord(groupId, 11, context.time.milliseconds()),
            StreamsCoordinatorRecordHelpers.newStreamsGroupCurrentAssignmentRecord(groupId, expectedMember)
        );

        assertRecordsEquals(expectedRecords, result.records());

        // Check next refresh time.
        assertFalse(streamsGroup.hasMetadataExpired(context.time.milliseconds()));
        assertEquals(context.time.milliseconds() + Integer.MAX_VALUE, streamsGroup.metadataRefreshDeadline().deadlineMs);
        assertEquals(11, streamsGroup.metadataRefreshDeadline().epoch);
    }

    @Test
    public void testStreamsPartitionMetadataRefreshedAgainAfterWriteFailure() {
        String groupId = "fooup";
        String memberId = Uuid.randomUuid().toString();
        String subtopology1 = "subtopology1";
        String fooTopicName = "foo";
        Uuid fooTopicId = Uuid.randomUuid();
        Topology topology = new Topology().setSubtopologies(List.of(
            new Subtopology().setSubtopologyId(subtopology1).setSourceTopics(List.of(fooTopicName))
        ));

        CoordinatorMetadataImage metadataImage = new MetadataImageBuilder()
            .addTopic(fooTopicId, fooTopicName, 6)
            .buildCoordinatorMetadataImage();

        MockTaskAssignor assignor = new MockTaskAssignor("sticky");
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, false)
            .withStreamsGroupTaskAssignors(List.of(assignor))
            .withMetadataImage(metadataImage)
            .withStreamsGroup(new StreamsGroupBuilder(groupId, 10)
                .withMember(streamsGroupMemberBuilderWithDefaults(memberId)
                    .setMemberEpoch(10)
                    .setPreviousMemberEpoch(10)
                    .setAssignedTasks(mkTasksTupleWithCommonEpoch(TaskRole.ACTIVE, 11,
                        TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1, 2)))
                    .build())
                .withTopology(StreamsTopology.fromHeartbeatRequest(topology))
                .withTargetAssignment(memberId, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                    TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1, 2)))
                .withTargetAssignmentEpoch(10)
                .withMetadataHash(computeGroupHash(Map.of(
                    // foo only has 3 partitions stored in the metadata but foo has
                    // 6 partitions the metadata image.
                    fooTopicName, computeTopicHash(
                        fooTopicName,
                        new MetadataImageBuilder()
                            .addTopic(fooTopicId, fooTopicName, 3)
                            .buildCoordinatorMetadataImage())
                ))))
            .build();

        // The metadata refresh flag should be true.
        StreamsGroup streamsGroup = context.groupMetadataManager
            .streamsGroup(groupId);
        assertTrue(streamsGroup.hasMetadataExpired(context.time.milliseconds()));

        // Prepare the assignment result.
        assignor.prepareGroupAssignment(
            Map.of(memberId, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1, 2, 3, 4, 5)
            ))
        );

        // Heartbeat.
        context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId)
                .setMemberEpoch(10));

        // The metadata refresh flag is set to a future time.
        assertFalse(streamsGroup.hasMetadataExpired(context.time.milliseconds()));
        assertEquals(context.time.milliseconds() + Integer.MAX_VALUE, streamsGroup.metadataRefreshDeadline().deadlineMs);
        assertEquals(11, streamsGroup.metadataRefreshDeadline().epoch);

        // Rollback the uncommitted changes. This does not rollback the metadata flag
        // because it is not using a timeline data structure.
        context.rollback();

        // However, the next heartbeat should detect the divergence based on the epoch and trigger
        // a metadata refresh.
        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result = context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId)
                .setMemberEpoch(10));

        // The member gets tasks 3, 4 and 5 assigned.
        assertResponseEquals(
            new StreamsGroupHeartbeatResponseData()
                .setMemberId(memberId)
                .setMemberEpoch(11)
                .setHeartbeatIntervalMs(5000)
                .setActiveTasks(List.of(
                    new StreamsGroupHeartbeatResponseData.TaskIds()
                        .setSubtopologyId(subtopology1)
                        .setPartitions(List.of(0, 1, 2, 3, 4, 5))
                ))
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of())
                .setStatus(List.of())
                .setTaskOffsetIntervalMs(60_000)
                .setAcceptableRecoveryLag(10_000),
            result.response().data()
        );

        StreamsGroupMember expectedMember = streamsGroupMemberBuilderWithDefaults(memberId)
            .setMemberEpoch(11)
            .setPreviousMemberEpoch(10)
            .setAssignedTasks(mkTasksTupleWithCommonEpoch(TaskRole.ACTIVE, 11,
                TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1, 2, 3, 4, 5)))
            .setTasksPendingRevocation(TasksTupleWithEpochs.EMPTY)
            .build();

        List<CoordinatorRecord> expectedRecords = List.of(
            StreamsCoordinatorRecordHelpers.newStreamsGroupMetadataRecord(
                groupId,
                11,
                computeGroupHash(Map.of(fooTopicName, computeTopicHash(fooTopicName, metadataImage))),
                0,
                AssignmentConfigsImpl.DEFAULT,
                -1,
                -1
            ),
            StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentRecord(groupId, memberId,
                TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                    TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1, 2, 3, 4, 5)
                )),
            StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentMetadataRecord(groupId, 11, context.time.milliseconds()),
            StreamsCoordinatorRecordHelpers.newStreamsGroupCurrentAssignmentRecord(groupId, expectedMember)
        );

        assertRecordsEquals(expectedRecords, result.records());

        // Check next refresh time.
        assertFalse(streamsGroup.hasMetadataExpired(context.time.milliseconds()));
        assertEquals(context.time.milliseconds() + Integer.MAX_VALUE, streamsGroup.metadataRefreshDeadline().deadlineMs);
        assertEquals(11, streamsGroup.metadataRefreshDeadline().epoch);
    }

    @Test
    public void testStreamsSessionTimeoutLifecycle() {
        String groupId = "fooup";
        String memberId = Uuid.randomUuid().toString();
        String subtopology1 = "subtopology1";
        String fooTopicName = "foo";
        Uuid fooTopicId = Uuid.randomUuid();
        Topology topology = new Topology().setSubtopologies(List.of(
            new Subtopology().setSubtopologyId(subtopology1).setSourceTopics(List.of(fooTopicName))
        ));

        MockTaskAssignor assignor = new MockTaskAssignor("sticky");
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, false)
            .withStreamsGroupTaskAssignors(List.of(assignor))
            .withMetadataImage(new MetadataImageBuilder()
                .addTopic(fooTopicId, fooTopicName, 6)
                .buildCoordinatorMetadataImage())
                .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_CONFIG, 0)
            .build();

        assignor.prepareGroupAssignment(Map.of(memberId, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
            TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1, 2, 3, 4, 5)
        )));

        // Session timer is scheduled on first heartbeat.
        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result =
            context.streamsGroupHeartbeat(
                new StreamsGroupHeartbeatRequestData()
                    .setGroupId(groupId)
                    .setMemberId(memberId)
                    .setMemberEpoch(0)
                    .setRebalanceTimeoutMs(90000)
                    .setTopology(topology)
                    .setActiveTasks(List.of())
                    .setStandbyTasks(List.of())
                    .setWarmupTasks(List.of()));
        assertEquals(2, result.response().data().memberEpoch());

        // Verify that there is a session time.
        context.assertSessionTimeout(groupId, memberId, 45000);

        // Advance time.
        assertEquals(
            List.of(),
            context.sleep(result.response().data().heartbeatIntervalMs())
        );

        // Session timer is rescheduled on second heartbeat.
        result = context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId)
                .setMemberEpoch(result.response().data().memberEpoch()));
        assertEquals(2, result.response().data().memberEpoch());

        // Verify that there is a session time.
        context.assertSessionTimeout(groupId, memberId, 45000);

        // Advance time.
        assertEquals(
            List.of(),
            context.sleep(result.response().data().heartbeatIntervalMs())
        );

        // Session timer is cancelled on leave.
        result = context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId)
                .setMemberEpoch(LEAVE_GROUP_MEMBER_EPOCH));
        assertEquals(LEAVE_GROUP_MEMBER_EPOCH, result.response().data().memberEpoch());

        // Verify that there are no timers.
        context.assertNoSessionTimeout(groupId, memberId);
        context.assertNoRebalanceTimeout(groupId, memberId);
    }

    @Test
    public void testStreamsSessionTimeoutExpiration() {
        String groupId = "fooup";
        String memberId = Uuid.randomUuid().toString();
        String subtopology1 = "subtopology1";
        String fooTopicName = "foo";
        Uuid fooTopicId = Uuid.randomUuid();
        Topology topology = new Topology().setSubtopologies(List.of(
            new Subtopology().setSubtopologyId(subtopology1).setSourceTopics(List.of(fooTopicName))
        ));
        CoordinatorMetadataImage metadataImage = new MetadataImageBuilder()
            .addTopic(fooTopicId, fooTopicName, 6)
            .buildCoordinatorMetadataImage();
        long groupMetadataHash = computeGroupHash(Map.of(
            fooTopicName, computeTopicHash(fooTopicName, metadataImage)
        ));

        MockTaskAssignor assignor = new MockTaskAssignor("sticky");
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroupTaskAssignors(List.of(assignor))
            .withMetadataImage(metadataImage)
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_CONFIG, 0)
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, false)
            .build();

        assignor.prepareGroupAssignment(Map.of(memberId, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
            TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1, 2, 3, 4, 5)
        )));

        // Session timer is scheduled on first heartbeat.
        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result =
            context.streamsGroupHeartbeat(
                new StreamsGroupHeartbeatRequestData()
                    .setGroupId(groupId)
                    .setMemberId(memberId)
                    .setMemberEpoch(0)
                    .setRebalanceTimeoutMs(90000)
                    .setTopology(topology)
                    .setActiveTasks(List.of())
                    .setStandbyTasks(List.of())
                    .setWarmupTasks(List.of()));
        assertEquals(2, result.response().data().memberEpoch());

        // Verify that there is a session time.
        context.assertSessionTimeout(groupId, memberId, 45000);

        // Advance time past the session timeout.
        List<ExpiredTimeout<CoordinatorRecord>> timeouts = context.sleep(45000 + 1);

        // Verify the expired timeout.
        assertEquals(
            List.of(new ExpiredTimeout<>(
                groupSessionTimeoutKey(groupId, memberId),
                new CoordinatorResult<>(
                    List.of(
                        StreamsCoordinatorRecordHelpers.newStreamsGroupCurrentAssignmentTombstoneRecord(groupId, memberId),
                        StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentTombstoneRecord(groupId, memberId),
                        StreamsCoordinatorRecordHelpers.newStreamsGroupMemberTombstoneRecord(groupId, memberId),
                        StreamsCoordinatorRecordHelpers.newStreamsGroupMetadataRecord(
                            groupId,
                            3,
                            groupMetadataHash,
                            0,
                            AssignmentConfigsImpl.DEFAULT,
                            -1,
                            -1
                        ),
                        StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentMetadataRecord(
                            groupId, 3, 0L)
                    )
                )
            )),
            timeouts
        );

        // Verify that there are no timers.
        context.assertNoSessionTimeout(groupId, memberId);
        context.assertNoRebalanceTimeout(groupId, memberId);
    }

    @Test
    public void testStreamsRebalanceTimeoutLifecycle() {
        String groupId = "fooup";
        String memberId1 = Uuid.randomUuid().toString();
        String memberId2 = Uuid.randomUuid().toString();
        String subtopology1 = "subtopology1";
        String fooTopicName = "foo";
        Uuid fooTopicId = Uuid.randomUuid();
        Topology topology = new Topology().setSubtopologies(List.of(
            new Subtopology().setSubtopologyId(subtopology1).setSourceTopics(List.of(fooTopicName))
        ));

        MockTaskAssignor assignor = new MockTaskAssignor("sticky");
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroupTaskAssignors(List.of(assignor))
            .withMetadataImage(new MetadataImageBuilder()
                .addTopic(fooTopicId, fooTopicName, 3)
                .buildCoordinatorMetadataImage())
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_CONFIG, 0)
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, false)
            .build();

        assignor.prepareGroupAssignment(Map.of(memberId1, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
            TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1, 2)
        )));

        // Member 1 joins the group.
        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result =
            context.streamsGroupHeartbeat(
                new StreamsGroupHeartbeatRequestData()
                    .setGroupId(groupId)
                    .setMemberId(memberId1)
                    .setMemberEpoch(0)
                    .setRebalanceTimeoutMs(12000)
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
                        .setSubtopologyId(subtopology1)
                        .setPartitions(List.of(0, 1, 2))))
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of())
                .setStatus(List.of())
                .setTaskOffsetIntervalMs(60_000)
                .setAcceptableRecoveryLag(10_000),
            result.response().data()
        );

        assertEquals(
            List.of(),
            context.sleep(result.response().data().heartbeatIntervalMs())
        );

        // Prepare next assignment.
        assignor.prepareGroupAssignment(Map.of(
            memberId1, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1)
            ),
            memberId2, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                TaskAssignmentTestUtil.mkTasks(subtopology1, 2)
            )
        ));

        // Member 2 joins the group.
        result = context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId2)
                .setMemberEpoch(0)
                .setRebalanceTimeoutMs(90000)
                .setTopology(topology)
                .setActiveTasks(List.of())
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of()));

        assertResponseEquals(
            new StreamsGroupHeartbeatResponseData()
                .setMemberId(memberId2)
                .setMemberEpoch(3)
                .setHeartbeatIntervalMs(5000)
                .setActiveTasks(List.of())
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of())
                .setStatus(List.of())
                .setTaskOffsetIntervalMs(60_000)
                .setAcceptableRecoveryLag(10_000),
            result.response().data()
        );

        assertEquals(
            List.of(),
            context.sleep(result.response().data().heartbeatIntervalMs())
        );

        // Member 1 heartbeats and transitions to unrevoked tasks. The rebalance timeout
        // is scheduled.
        result = context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId1)
                .setMemberEpoch(2)
                .setRebalanceTimeoutMs(12000));

        assertResponseEquals(
            new StreamsGroupHeartbeatResponseData()
                .setMemberId(memberId1)
                .setMemberEpoch(2)
                .setHeartbeatIntervalMs(5000)
                .setActiveTasks(List.of(
                    new StreamsGroupHeartbeatResponseData.TaskIds()
                        .setSubtopologyId(subtopology1)
                        .setPartitions(List.of(0, 1))))
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of())
                .setStatus(List.of())
                .setTaskOffsetIntervalMs(60_000)
                .setAcceptableRecoveryLag(10_000),
            result.response().data()
        );

        // Verify that there is a revocation timeout. Keep a reference
        // to the timeout for later.
        ScheduledTimeout<CoordinatorRecord> scheduledTimeout =
            context.assertRebalanceTimeout(groupId, memberId1, 12000);

        assertEquals(
            List.of(),
            context.sleep(result.response().data().heartbeatIntervalMs())
        );

        // Member 1 acks the revocation. The revocation timeout is cancelled.
        result = context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId1)
                .setMemberEpoch(2)
                .setActiveTasks(List.of(new StreamsGroupHeartbeatRequestData.TaskIds()
                    .setSubtopologyId(subtopology1)
                    .setPartitions(List.of(0, 1))))
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of()));

        assertResponseEquals(
            new StreamsGroupHeartbeatResponseData()
                .setMemberId(memberId1)
                .setMemberEpoch(3)
                .setHeartbeatIntervalMs(5000)
                .setActiveTasks(mkResponseTasks(subtopology1, 0, 1))
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of())
                .setEndpointInformationEpoch(0)
                .setStatus(List.of())
                .setTaskOffsetIntervalMs(60_000)
                .setAcceptableRecoveryLag(10_000),
            result.response().data()
        );

        // Verify that there is not revocation timeout.
        context.assertNoRebalanceTimeout(groupId, memberId1);

        // Execute the scheduled revocation timeout captured earlier to simulate a
        // stale timeout. This should be a no-op.
        assertEquals(List.of(), scheduledTimeout.operation().generateRecords().records());
    }

    @Test
    public void testStreamsRebalanceTimeoutExpiration() {
        final int rebalanceTimeoutMs = 10000;
        String groupId = "fooup";
        String memberId1 = Uuid.randomUuid().toString();
        String memberId2 = Uuid.randomUuid().toString();
        String subtopology1 = "subtopology1";
        String fooTopicName = "foo";
        Uuid fooTopicId = Uuid.randomUuid();
        Topology topology = new Topology().setSubtopologies(List.of(
            new Subtopology().setSubtopologyId(subtopology1).setSourceTopics(List.of(fooTopicName))
        ));
        CoordinatorMetadataImage metadataImage = new MetadataImageBuilder()
            .addTopic(fooTopicId, fooTopicName, 6)
            .buildCoordinatorMetadataImage();
        long groupMetadataHash = computeGroupHash(Map.of(
            fooTopicName, computeTopicHash(fooTopicName, metadataImage)
        ));

        MockTaskAssignor assignor = new MockTaskAssignor("sticky");
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroupTaskAssignors(List.of(assignor))
            .withMetadataImage(metadataImage)
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_CONFIG, 0)
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, false)
            .build();

        assignor.prepareGroupAssignment(
            Map.of(memberId1, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE, TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1, 2))));

        // Member 1 joins the group.
        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result =
            context.streamsGroupHeartbeat(
                new StreamsGroupHeartbeatRequestData()
                    .setGroupId(groupId)
                    .setMemberId(memberId1)
                    .setMemberEpoch(0)
                    .setRebalanceTimeoutMs(rebalanceTimeoutMs) // Use timeout smaller than session timeout.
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
                        .setSubtopologyId(subtopology1)
                        .setPartitions(List.of(0, 1, 2))))
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of())
                .setStatus(List.of())
                .setTaskOffsetIntervalMs(60_000)
                .setAcceptableRecoveryLag(10_000),
            result.response().data()
        );

        assertEquals(
            List.of(),
            context.sleep(result.response().data().heartbeatIntervalMs())
        );

        // Prepare next assignment.
        assignor.prepareGroupAssignment(Map.of(
            memberId1, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1)
            ),
            memberId2, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                TaskAssignmentTestUtil.mkTasks(subtopology1, 2)
            )
        ));

        // Member 2 joins the group.
        result = context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId2)
                .setMemberEpoch(0)
                .setRebalanceTimeoutMs(rebalanceTimeoutMs)
                .setTopology(topology)
                .setActiveTasks(List.of())
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of()));

        assertResponseEquals(
            new StreamsGroupHeartbeatResponseData()
                .setMemberId(memberId2)
                .setMemberEpoch(3)
                .setHeartbeatIntervalMs(5000)
                .setActiveTasks(List.of())
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of())
                .setStatus(List.of())
                .setTaskOffsetIntervalMs(60_000)
                .setAcceptableRecoveryLag(10_000),
            result.response().data()
        );

        assertEquals(
            List.of(),
            context.sleep(result.response().data().heartbeatIntervalMs())
        );

        // Member 1 heartbeats and transitions to revoking. The revocation timeout
        // is scheduled.
        result = context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId1)
                .setMemberEpoch(2));

        assertResponseEquals(
            new StreamsGroupHeartbeatResponseData()
                .setMemberId(memberId1)
                .setMemberEpoch(2)
                .setHeartbeatIntervalMs(5000)
                .setActiveTasks(List.of(
                    new StreamsGroupHeartbeatResponseData.TaskIds()
                        .setSubtopologyId(subtopology1)
                        .setPartitions(List.of(0, 1))))
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of())
                .setStatus(List.of())
                .setTaskOffsetIntervalMs(60_000)
                .setAcceptableRecoveryLag(10_000),
            result.response().data()
        );

        // Advance time past the revocation timeout.
        List<ExpiredTimeout<CoordinatorRecord>> timeouts = context.sleep(rebalanceTimeoutMs + 1);

        // Verify the expired timeout.
        assertEquals(
            List.of(new ExpiredTimeout<>(
                groupRebalanceTimeoutKey(groupId, memberId1),
                new CoordinatorResult<>(
                    List.of(
                        StreamsCoordinatorRecordHelpers.newStreamsGroupCurrentAssignmentTombstoneRecord(groupId, memberId1),
                        StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentTombstoneRecord(groupId, memberId1),
                        StreamsCoordinatorRecordHelpers.newStreamsGroupMemberTombstoneRecord(groupId, memberId1),
                        StreamsCoordinatorRecordHelpers.newStreamsGroupMetadataRecord(
                            groupId,
                            4,
                            groupMetadataHash,
                            0,
                            AssignmentConfigsImpl.DEFAULT,
                            -1,
                            -1
                        )
                    )
                )
            )),
            timeouts
        );

        // Verify that there are no timers.
        context.assertNoSessionTimeout(groupId, memberId1);
        context.assertNoRebalanceTimeout(groupId, memberId1);
    }

    @Test
    public void testStreamsOnMetadataUpdate() {
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder().build();

        // Topology of group 1 uses a and b.
        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupTopologyRecord("group1",
            new Topology().setSubtopologies(List.of(
                new Subtopology().setSubtopologyId("subtopology1")
                    .setSourceTopics(List.of("a"))
                    .setRepartitionSourceTopics(List.of(new TopicInfo().setName("b"))
            ))
        )));

        // Topology of group 2 uses b and c.
        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupTopologyRecord("group2",
            new Topology().setSubtopologies(List.of(
                new Subtopology().setSubtopologyId("subtopology2")
                    .setSourceTopics(List.of("b"))
                    .setStateChangelogTopics(List.of(new TopicInfo().setName("c")))
            ))
        ));

        // Topology of group 3 uses d.
        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupTopologyRecord("group3",
            new Topology().setSubtopologies(List.of(
                new Subtopology().setSubtopologyId("subtopology3")
                    .setSourceTopics(List.of("d"))
            ))
        ));

        // Topology of group 4 subscribes to e.
        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupTopologyRecord("group4",
            new Topology().setSubtopologies(List.of(
                new Subtopology().setSubtopologyId("subtopology4")
                    .setSourceTopics(List.of("e"))
            ))
        ));

        // Topology of group 5 subscribes to f.
        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupTopologyRecord("group5",
            new Topology().setSubtopologies(List.of(
                new Subtopology().setSubtopologyId("subtopology5")
                    .setSourceTopics(List.of("f"))
            ))
        ));

        // Ensures that all refresh flags are set to the future.
        List.of("group1", "group2", "group3", "group4", "group5").forEach(groupId -> {
            StreamsGroup group = context.groupMetadataManager.streamsGroup(groupId);
            group.setMetadataRefreshDeadline(context.time.milliseconds() + 5000L, 0);
            assertFalse(group.hasMetadataExpired(context.time.milliseconds()));
        });

        // Update the metadata image.
        Uuid topicA = Uuid.randomUuid();
        Uuid topicB = Uuid.randomUuid();
        Uuid topicC = Uuid.randomUuid();
        Uuid topicD = Uuid.randomUuid();
        Uuid topicE = Uuid.randomUuid();

        // Create a first base image with topic a, b, c and d.
        MetadataDelta delta = new MetadataDelta.Builder()
            .setImage(MetadataImage.EMPTY)
            .build();
        delta.replay(new TopicRecord().setTopicId(topicA).setName("a"));
        delta.replay(new PartitionRecord().setTopicId(topicA).setPartitionId(0));
        delta.replay(new TopicRecord().setTopicId(topicB).setName("b"));
        delta.replay(new PartitionRecord().setTopicId(topicB).setPartitionId(0));
        delta.replay(new TopicRecord().setTopicId(topicC).setName("c"));
        delta.replay(new PartitionRecord().setTopicId(topicC).setPartitionId(0));
        delta.replay(new TopicRecord().setTopicId(topicD).setName("d"));
        delta.replay(new PartitionRecord().setTopicId(topicD).setPartitionId(0));
        MetadataImage image = delta.apply(MetadataProvenance.EMPTY);

        // Create a delta which updates topic B, deletes topic D and creates topic E.
        delta = new MetadataDelta.Builder()
            .setImage(image)
            .build();
        delta.replay(new PartitionRecord().setTopicId(topicB).setPartitionId(2));
        delta.replay(new RemoveTopicRecord().setTopicId(topicD));
        delta.replay(new TopicRecord().setTopicId(topicE).setName("e"));
        delta.replay(new PartitionRecord().setTopicId(topicE).setPartitionId(1));
        image = delta.apply(MetadataProvenance.EMPTY);

        // Update metadata image with the delta.
        context.groupMetadataManager.onMetadataUpdate(new KRaftCoordinatorMetadataDelta(delta), new KRaftCoordinatorMetadataImage(image));

        // Verify the groups.
        List.of("group1", "group2", "group3", "group4").forEach(groupId -> {
            StreamsGroup group = context.groupMetadataManager.streamsGroup(groupId);
            assertTrue(group.hasMetadataExpired(context.time.milliseconds()), groupId);
        });

        List.of("group5").forEach(groupId -> {
            StreamsGroup group = context.groupMetadataManager.streamsGroup(groupId);
            assertFalse(group.hasMetadataExpired(context.time.milliseconds()));
        });

        // Verify image.
        assertEquals(new KRaftCoordinatorMetadataImage(image), context.groupMetadataManager.image());
    }

    @Test
    public void testStreamsGroupEpochIncreaseWithNumStandbyReplicasConfigChanges() {
        String groupId = "fooup";
        String memberId = Uuid.randomUuid().toString();
        String subtopology1 = "subtopology1";
        String fooTopicName = "foo";
        Uuid fooTopicId = Uuid.randomUuid();

        Topology topology = new Topology().setSubtopologies(List.of(
            new Subtopology().setSubtopologyId(subtopology1).setSourceTopics(List.of(fooTopicName))
        ));

        CoordinatorMetadataImage metadataImage = new MetadataImageBuilder()
            .addTopic(fooTopicId, fooTopicName, 6)
            .buildCoordinatorMetadataImage();

        MockTaskAssignor assignor = new MockTaskAssignor("sticky");
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroupTaskAssignors(List.of(assignor))
            .withMetadataImage(metadataImage)
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_NUM_STANDBY_REPLICAS_CONFIG, 0)
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, false)
            .withStreamsGroup(new StreamsGroupBuilder(groupId, 10)
                .withMember(streamsGroupMemberBuilderWithDefaults(memberId)
                    .setState(org.apache.kafka.coordinator.group.streams.MemberState.STABLE)
                    .setMemberEpoch(10)
                    .setPreviousMemberEpoch(9)
                    .setAssignedTasks(TaskAssignmentTestUtil.mkTasksTupleWithCommonEpoch(TaskRole.ACTIVE, 10,
                        TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1, 2, 3, 4, 5)))
                    .build())
                .withTargetAssignment(memberId, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                    TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1, 2, 3, 4, 5)))
                .withTargetAssignmentEpoch(10)
                .withTopology(StreamsTopology.fromHeartbeatRequest(topology))
                .withValidatedTopologyEpoch(0)
            )
            .build();

        // Change the group-level num.standby.replicas config
        Properties newConfig = new Properties();
        newConfig.put(GroupConfig.STREAMS_NUM_STANDBY_REPLICAS_CONFIG, "2");
        context.groupConfigManager.updateGroupConfig(groupId, newConfig);

        assignor.prepareGroupAssignment(
            Map.of(memberId, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1, 2, 3, 4, 5),
                TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1, 2)))
        );

        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result = context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId)
                .setMemberEpoch(10)
                .setActiveTasks(List.of(new StreamsGroupHeartbeatRequestData.TaskIds()
                    .setSubtopologyId(subtopology1)
                    .setPartitions(List.of(0, 1, 2))))
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of()));

        assertResponseEquals(
            new StreamsGroupHeartbeatResponseData()
                .setMemberId(memberId)
                .setMemberEpoch(11)
                .setHeartbeatIntervalMs(5000)
                .setActiveTasks(List.of(
                    new StreamsGroupHeartbeatResponseData.TaskIds()
                        .setSubtopologyId(subtopology1)
                        .setPartitions(List.of(0, 1, 2))))
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of())
                .setStatus(List.of())
                .setTaskOffsetIntervalMs(60_000)
                .setAcceptableRecoveryLag(10_000),
            result.response().data()
        );

        // Find the StreamsGroupMetadata record
        CoordinatorRecord metadataRecord = result.records().stream()
            .filter(record -> record.key() instanceof StreamsGroupMetadataKey)
            .findFirst()
            .orElse(null);

        assertNotNull(metadataRecord, "Expected a StreamsGroupMetadata record");
        // Verify the metadata record contains the updated assignment config
        StreamsGroupMetadataValue metadataValue = (StreamsGroupMetadataValue) metadataRecord.value().message();
        assertEquals(11, metadataValue.epoch());

        // Verify the assignment config contains the updated value
        List<StreamsGroupMetadataValue.LastAssignmentConfig> assignmentConfigs = metadataValue.lastAssignmentConfigs();
        assertFalse(assignmentConfigs.isEmpty(), "Expected assignment configs to be present");

        StreamsGroupMetadataValue.LastAssignmentConfig standbyReplicasConfig = assignmentConfigs.stream()
            .filter(config -> "num.standby.replicas".equals(config.key()))
            .findFirst()
            .orElse(null);

        assertNotNull(standbyReplicasConfig, "Expected num.standby.replicas config to be present");
        assertEquals("2", standbyReplicasConfig.value());

        // Verify that group epoch was bumped
        StreamsGroup group = context.groupMetadataManager.streamsGroup(groupId);
        int newGroupEpoch = group.groupEpoch();
        assertEquals(11, newGroupEpoch);
        assertEquals(2, group.lastAssignmentConfigs().numStandbyReplicas());
    }

    @Test
    public void testStreamsGroupEpochDoesNotIncreaseWhenEveryAssignmentConfigIsAtItsDefault() {
        // A broker upgrade can add configs that older records do not contain. A missing config is treated as its
        // default, so as long as a new config is not set, the stored configs equal the current ones and the heartbeat
        // must not bump the group epoch.
        String groupId = "fooup";
        String memberId = Uuid.randomUuid().toString();
        String subtopology1 = "subtopology1";
        String fooTopicName = "foo";
        Uuid fooTopicId = Uuid.randomUuid();

        Topology topology = new Topology().setSubtopologies(List.of(
            new Subtopology().setSubtopologyId(subtopology1).setSourceTopics(List.of(fooTopicName))
        ));

        CoordinatorMetadataImage metadataImage = new MetadataImageBuilder()
            .addTopic(fooTopicId, fooTopicName, 6)
            .buildCoordinatorMetadataImage();

        long metadataHash = computeGroupHash(Map.of(fooTopicName, computeTopicHash(fooTopicName, metadataImage)));

        MockTaskAssignor assignor = new MockTaskAssignor("sticky");
        // Nothing is set on the broker or on the group: every configuration is at its static default.
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroupTaskAssignors(List.of(assignor))
            .withMetadataImage(metadataImage)
            .withStreamsGroup(new StreamsGroupBuilder(groupId, 10)
                .withMember(streamsGroupMemberBuilderWithDefaults(memberId)
                    .setState(org.apache.kafka.coordinator.group.streams.MemberState.STABLE)
                    .setMemberEpoch(10)
                    .setPreviousMemberEpoch(9)
                    .setAssignedTasks(TaskAssignmentTestUtil.mkTasksTupleWithCommonEpoch(TaskRole.ACTIVE, 10,
                        TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1, 2, 3, 4, 5)))
                    .build())
                .withTargetAssignment(memberId, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                    TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1, 2, 3, 4, 5)))
                .withTargetAssignmentEpoch(10)
                .withTopology(StreamsTopology.fromHeartbeatRequest(topology))
                .withValidatedTopologyEpoch(0)
                .withMetadataHash(metadataHash)
                // Not the defaults, so the replay below must reset them.
                .withLastAssignmentConfigs(new AssignmentConfigsImpl(1, List.of()))
            )
            .build();

        // Replay a metadata record without assignment configs, as written by a 4.1 broker.
        context.replay(CoordinatorRecord.record(
            new StreamsGroupMetadataKey().setGroupId(groupId),
            new ApiMessageAndVersion(
                new StreamsGroupMetadataValue()
                    .setEpoch(10)
                    .setMetadataHash(metadataHash)
                    .setValidatedTopologyEpoch(0)
                    .setLastAssignmentConfigs(null),
                (short) 0
            )
        ));

        StreamsGroup group = context.groupMetadataManager.streamsGroup(groupId);
        assertEquals(AssignmentConfigsImpl.DEFAULT, group.lastAssignmentConfigs());

        // Nothing should be recomputed here; prepared anyway, so a spurious recompute reaches the assertion below.
        assignor.prepareGroupAssignment(
            Map.of(memberId, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1, 2, 3, 4, 5)))
        );

        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result = context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId)
                .setMemberEpoch(10)
                .setActiveTasks(List.of(new StreamsGroupHeartbeatRequestData.TaskIds()
                    .setSubtopologyId(subtopology1)
                    .setPartitions(List.of(0, 1, 2, 3, 4, 5))))
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of()));

        assertTrue(
            result.records().stream().noneMatch(record -> record.key() instanceof StreamsGroupMetadataKey),
            "Expected no StreamsGroupMetadata record, and therefore no group epoch bump. Configs missing from the "
                + "record are treated as their defaults, so a broker upgrade alone must not bump the group epoch."
        );
        assertEquals(10, result.response().data().memberEpoch());
        assertEquals(10, group.groupEpoch());
    }

    @Test
    public void testStreamsGroupEpochIncreasesWhenAnAssignmentConfigIsNotAtItsDefault() {
        // A record without assignment configs replays as the defaults, so if a config is set to a non-default value,
        // the stored configs differ from the current ones and the heartbeat must bump the group epoch.
        String groupId = "fooup";
        String memberId = Uuid.randomUuid().toString();
        String subtopology1 = "subtopology1";
        String fooTopicName = "foo";
        Uuid fooTopicId = Uuid.randomUuid();

        Topology topology = new Topology().setSubtopologies(List.of(
            new Subtopology().setSubtopologyId(subtopology1).setSourceTopics(List.of(fooTopicName))
        ));

        CoordinatorMetadataImage metadataImage = new MetadataImageBuilder()
            .addTopic(fooTopicId, fooTopicName, 6)
            .buildCoordinatorMetadataImage();

        long metadataHash = computeGroupHash(Map.of(fooTopicName, computeTopicHash(fooTopicName, metadataImage)));

        MockTaskAssignor assignor = new MockTaskAssignor("sticky");
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroupTaskAssignors(List.of(assignor))
            .withMetadataImage(metadataImage)
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, false)
            .withStreamsGroup(new StreamsGroupBuilder(groupId, 10)
                .withMember(streamsGroupMemberBuilderWithDefaults(memberId)
                    .setState(org.apache.kafka.coordinator.group.streams.MemberState.STABLE)
                    .setMemberEpoch(10)
                    .setPreviousMemberEpoch(9)
                    .setAssignedTasks(TaskAssignmentTestUtil.mkTasksTupleWithCommonEpoch(TaskRole.ACTIVE, 10,
                        TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1, 2, 3, 4, 5)))
                    .build())
                .withTargetAssignment(memberId, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                    TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1, 2, 3, 4, 5)))
                .withTargetAssignmentEpoch(10)
                .withTopology(StreamsTopology.fromHeartbeatRequest(topology))
                .withValidatedTopologyEpoch(0)
                .withMetadataHash(metadataHash)
                // Equal to the group config, so the epoch bumps only if the replay below resets them to the defaults.
                .withLastAssignmentConfigs(new AssignmentConfigsImpl(2, List.of()))
            )
            .build();

        Properties newConfig = new Properties();
        newConfig.put(GroupConfig.STREAMS_NUM_STANDBY_REPLICAS_CONFIG, "2");
        context.groupConfigManager.updateGroupConfig(groupId, newConfig);

        // Replay a metadata record without assignment configs, as written by a 4.1 broker.
        context.replay(CoordinatorRecord.record(
            new StreamsGroupMetadataKey().setGroupId(groupId),
            new ApiMessageAndVersion(
                new StreamsGroupMetadataValue()
                    .setEpoch(10)
                    .setMetadataHash(metadataHash)
                    .setValidatedTopologyEpoch(0)
                    .setLastAssignmentConfigs(null),
                (short) 0
            )
        ));

        StreamsGroup group = context.groupMetadataManager.streamsGroup(groupId);
        assertEquals(AssignmentConfigsImpl.DEFAULT, group.lastAssignmentConfigs());

        assignor.prepareGroupAssignment(
            Map.of(memberId, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1, 2, 3, 4, 5)))
        );

        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result = context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId)
                .setMemberEpoch(10)
                .setActiveTasks(List.of(new StreamsGroupHeartbeatRequestData.TaskIds()
                    .setSubtopologyId(subtopology1)
                    .setPartitions(List.of(0, 1, 2, 3, 4, 5))))
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of()));

        StreamsGroupMetadataValue metadataValue = result.records().stream()
            .filter(record -> record.key() instanceof StreamsGroupMetadataKey)
            .map(record -> (StreamsGroupMetadataValue) record.value().message())
            .findFirst()
            .orElseThrow(() -> new AssertionError("Expected a StreamsGroupMetadata record"));
        assertEquals(11, metadataValue.epoch());
        assertEquals(
            AssignmentConfigsImpl.DEFAULT.withNumStandbyReplicas(2),
            AssignmentConfigsImpl.fromRecord(metadataValue.lastAssignmentConfigs())
        );
        assertEquals(11, result.response().data().memberEpoch());
        assertEquals(11, group.groupEpoch());
        assertEquals(AssignmentConfigsImpl.DEFAULT.withNumStandbyReplicas(2), group.lastAssignmentConfigs());
    }

    @Test
    public void testStreamsGroupEpochShouldNotIncreaseWithAcceptableRecoveryLagConfigChange() {
        String groupId = "fooup";
        String memberId = Uuid.randomUuid().toString();
        String subtopology1 = "subtopology1";
        String fooTopicName = "foo";
        Uuid fooTopicId = Uuid.randomUuid();

        Topology topology = new Topology().setSubtopologies(List.of(
            new Subtopology().setSubtopologyId(subtopology1).setSourceTopics(List.of(fooTopicName))
        ));

        CoordinatorMetadataImage metadataImage = new MetadataImageBuilder()
            .addTopic(fooTopicId, fooTopicName, 6)
            .buildCoordinatorMetadataImage();

        MockTaskAssignor assignor = new MockTaskAssignor("sticky");
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, false)
            .withStreamsGroupTaskAssignors(List.of(assignor))
            .withMetadataImage(metadataImage)
            .withStreamsGroup(new StreamsGroupBuilder(groupId, 10)
                .withMember(streamsGroupMemberBuilderWithDefaults(memberId)
                    .setState(org.apache.kafka.coordinator.group.streams.MemberState.STABLE)
                    .setMemberEpoch(10)
                    .setPreviousMemberEpoch(9)
                    .setAssignedTasks(TaskAssignmentTestUtil.mkTasksTupleWithCommonEpoch(TaskRole.ACTIVE, 10,
                        TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1, 2, 3, 4, 5)))
                    .build())
                .withTargetAssignment(memberId, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                    TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1, 2, 3, 4, 5)))
                .withTargetAssignmentEpoch(10)
                .withTopology(StreamsTopology.fromHeartbeatRequest(topology))
                .withValidatedTopologyEpoch(0)
            )
            .build();

        // Change the group-level acceptable.recovery.lag config
        Properties newConfig = new Properties();
        newConfig.put(GroupConfig.STREAMS_ACCEPTABLE_RECOVERY_LAG_CONFIG, "50000");
        context.groupConfigManager.updateGroupConfig(groupId, newConfig);

        assignor.prepareGroupAssignment(
            Map.of(memberId, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1, 2, 3, 4, 5)))
        );

        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result = context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId)
                .setMemberEpoch(10)
                .setActiveTasks(List.of(new StreamsGroupHeartbeatRequestData.TaskIds()
                    .setSubtopologyId(subtopology1)
                    .setPartitions(List.of(0, 1, 2, 3, 4, 5))))
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of()));

        assertResponseEquals(
            new StreamsGroupHeartbeatResponseData()
                .setMemberId(memberId)
                .setMemberEpoch(11)
                .setHeartbeatIntervalMs(5000)
                .setActiveTasks(mkResponseTasks(subtopology1, 0, 1, 2, 3, 4, 5))
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of())
                .setStatus(List.of())
                .setTaskOffsetIntervalMs(60_000)
                .setAcceptableRecoveryLag(50_000L),
            result.response().data()
        );

        // Find the StreamsGroupMetadata record
        CoordinatorRecord metadataRecord = result.records().stream()
            .filter(record -> record.key() instanceof StreamsGroupMetadataKey)
            .findFirst()
            .orElse(null);

        assertNotNull(metadataRecord, "Expected a StreamsGroupMetadata record");
        // Verify the metadata record contains the updated assignment config
        StreamsGroupMetadataValue metadataValue = (StreamsGroupMetadataValue) metadataRecord.value().message();
        assertEquals(11, metadataValue.epoch());

        // Verify the assignment config does not store acceptable.recovery.lag
        List<StreamsGroupMetadataValue.LastAssignmentConfig> assignmentConfigs = metadataValue.lastAssignmentConfigs();
        assertFalse(assignmentConfigs.isEmpty(), "Expected assignment configs to be present");

        StreamsGroupMetadataValue.LastAssignmentConfig recoveryLagConfig = assignmentConfigs.stream()
            .filter(c -> "acceptable.recovery.lag".equals(c.key()))
            .findFirst()
            .orElse(null);

        assertNull(recoveryLagConfig, "Expected acceptable.recovery.lag to be null");

        // Verify that group epoch stays the same
        StreamsGroup group = context.groupMetadataManager.streamsGroup(groupId);
        int newGroupEpoch = group.groupEpoch();
        assertEquals(11, newGroupEpoch);
    }

    @Test
    public void testFinalizeAfterDeleteClearsUncertainToNone() {
        // The plugin.deleteTopology completed and stored is still UNCERTAIN: no push raced, the
        // plugin is empty, so the smart finalize clears stored to NONE while preserving the
        // other tagged fields (FailedDescriptionTopologyEpoch in particular).
        String groupId = "s";
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder().build();
        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupMetadataRecord(
            groupId, 3, 0L, -1, AssignmentConfigsImpl.DEFAULT, StreamsGroup.STORED_TOPOLOGY_EPOCH_UNCERTAIN, -1));

        CoordinatorResult<Void, CoordinatorRecord> r =
            context.groupMetadataManager.finalizeStoredDescriptionTopologyEpochAfterDelete(groupId);

        StreamsGroupMetadataValue v = (StreamsGroupMetadataValue) r.records().get(0).value().message();
        assertEquals(StreamsGroup.STORED_TOPOLOGY_EPOCH_NONE, v.storedDescriptionTopologyEpoch());
    }

    @Test
    public void testFinalizeAfterDeleteForcesUncertainWhenEpochRacedPush() {
        // A push advanced stored to 9 while our plugin.deleteTopology was in flight. The plugin op
        // order is unknown, so 9 may be orphaned over an empty plugin -> force UNCERTAIN to re-solicit.
        String groupId = "s";
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder().build();
        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupMetadataRecord(
            groupId, 3, 0L, -1, AssignmentConfigsImpl.DEFAULT, 9, -1));

        CoordinatorResult<Void, CoordinatorRecord> r =
            context.groupMetadataManager.finalizeStoredDescriptionTopologyEpochAfterDelete(groupId);

        StreamsGroupMetadataValue v = (StreamsGroupMetadataValue) r.records().get(0).value().message();
        assertEquals(StreamsGroup.STORED_TOPOLOGY_EPOCH_UNCERTAIN, v.storedDescriptionTopologyEpoch());
    }

    @Test
    public void testFinalizeAfterDeleteNoOpWhenAlreadyNone() {
        // Stored already NONE (e.g. a concurrent path cleared it): the smart finalize is a no-op.
        String groupId = "s";
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder().build();
        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupMetadataRecord(
            groupId, 3, 0L, -1, AssignmentConfigsImpl.DEFAULT, StreamsGroup.STORED_TOPOLOGY_EPOCH_NONE, -1));

        CoordinatorResult<Void, CoordinatorRecord> r =
            context.groupMetadataManager.finalizeStoredDescriptionTopologyEpochAfterDelete(groupId);

        assertEquals(List.of(), r.records());
    }

    @Test
    public void testFinalizeAfterDeleteNoOpForMissingGroup() {
        // No such group: the smart finalize returns no records. The join-conversion path relies on
        // this — after a group is tombstoned, its finalize must not resurrect a metadata record.
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder().build();

        CoordinatorResult<Void, CoordinatorRecord> r =
            context.groupMetadataManager.finalizeStoredDescriptionTopologyEpochAfterDelete("missing");

        assertEquals(List.of(), r.records());
    }

    @Test
    public void testFinalizeAfterDeleteNoOpForNonStreamsGroup() {
        // The group was converted to classic before the finalize ran: it is no longer a streams
        // group, so the finalize is a no-op. This is exactly the "no-op once the group has been
        // converted" behavior the classic-join conversion path depends on.
        String groupId = "classic-group";
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder().build();
        context.createClassicGroup(groupId);

        CoordinatorResult<Void, CoordinatorRecord> r =
            context.groupMetadataManager.finalizeStoredDescriptionTopologyEpochAfterDelete(groupId);

        assertEquals(List.of(), r.records());
    }

    @Test
    public void testSetStoredEpochWritesPushedEpochWhenBarrierPreserved() {
        // Mainline success path: the push committed the UNCERTAIN barrier before its plugin op, the
        // plugin succeeded, and no delete raced. setStoredDescriptionTopologyEpoch must advance
        // stored from UNCERTAIN to the pushed epoch via the max branch.
        String groupId = "s";
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder().build();
        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupMetadataRecord(
            groupId, 3, 0L, -1, AssignmentConfigsImpl.DEFAULT, StreamsGroup.STORED_TOPOLOGY_EPOCH_UNCERTAIN, -1));

        CoordinatorResult<Void, CoordinatorRecord> r =
            context.groupMetadataManager.setStoredDescriptionTopologyEpoch(groupId, 9);

        StreamsGroupMetadataValue v = (StreamsGroupMetadataValue) r.records().get(0).value().message();
        assertEquals(9, v.storedDescriptionTopologyEpoch());
        assertEquals(-1, v.failedDescriptionTopologyEpoch());
    }

    @Test
    public void testSetFailedEpochPreservesUncertainBarrier() {
        // Permanent-failure arm with the barrier preserved: setFailedDescriptionTopologyEpoch must
        // advance the failed epoch to the pushed epoch and leave stored at UNCERTAIN (delete still
        // eligible, re-soliciting), not regress it to a real epoch.
        String groupId = "s";
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder().build();
        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupMetadataRecord(
            groupId, 3, 0L, -1, AssignmentConfigsImpl.DEFAULT, StreamsGroup.STORED_TOPOLOGY_EPOCH_UNCERTAIN, -1));

        CoordinatorResult<Void, CoordinatorRecord> r =
            context.groupMetadataManager.setFailedDescriptionTopologyEpoch(groupId, 9);

        StreamsGroupMetadataValue v = (StreamsGroupMetadataValue) r.records().get(0).value().message();
        assertEquals(StreamsGroup.STORED_TOPOLOGY_EPOCH_UNCERTAIN, v.storedDescriptionTopologyEpoch());
        assertEquals(9, v.failedDescriptionTopologyEpoch());
    }

    @Test
    public void testSetStoredEpochReArmsUncertainWhenBarrierWasCleared() {
        // The push marked UNCERTAIN before its plugin op, but by the time its epoch write runs
        // the stored epoch is NONE: a racing delete's finalize cleared the barrier, meaning
        // plugin.deleteTopology may have wiped the topology this push just stored. The write must
        // re-arm UNCERTAIN (re-soliciting a push) instead of recording the pushed epoch.
        String groupId = "s";
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder().build();
        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupMetadataRecord(
            groupId, 3, 0L, -1, AssignmentConfigsImpl.DEFAULT, StreamsGroup.STORED_TOPOLOGY_EPOCH_NONE, -1));

        CoordinatorResult<Void, CoordinatorRecord> r =
            context.groupMetadataManager.setStoredDescriptionTopologyEpoch(groupId, 9);

        StreamsGroupMetadataValue v = (StreamsGroupMetadataValue) r.records().get(0).value().message();
        assertEquals(StreamsGroup.STORED_TOPOLOGY_EPOCH_UNCERTAIN, v.storedDescriptionTopologyEpoch());
    }

    @Test
    public void testMarkUncertainSkipsNonStreamsGroup() {
        // A missing or non-streams group must return false without emitting any record —
        // there is nothing in the plugin for it.
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder().build();

        CoordinatorResult<Boolean, CoordinatorRecord> r =
            context.groupMetadataManager.markStoredDescriptionTopologyEpochUncertain("c", false);

        assertEquals(List.of(), r.records());
        assertFalse(r.response());
    }

    @Test
    public void testMarkUncertainSkipsNoneWhenMarkWhenNoneFalse() {
        // A streams group with stored == NONE and markWhenNone=false must return false without
        // emitting a record — a delete caller uses this to skip the plugin op when the plugin
        // entry is definitely absent.
        String groupId = "streams-group";
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder().build();
        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupMetadataRecord(
            groupId, 1, 0L, -1, AssignmentConfigsImpl.DEFAULT, StreamsGroup.STORED_TOPOLOGY_EPOCH_NONE, -1));

        CoordinatorResult<Boolean, CoordinatorRecord> r =
            context.groupMetadataManager.markStoredDescriptionTopologyEpochUncertain(groupId, false);

        assertEquals(List.of(), r.records());
        assertFalse(r.response());
    }

    @Test
    public void testMarkUncertainMarksNoneWhenMarkWhenNoneTrue() {
        // A push caller passes markWhenNone=true so the UNCERTAIN barrier is written even when
        // stored == NONE: the push is about to put data in the plugin, so we need the barrier.
        String groupId = "streams-group";
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder().build();
        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupMetadataRecord(
            groupId, 3, 0L, -1, AssignmentConfigsImpl.DEFAULT, StreamsGroup.STORED_TOPOLOGY_EPOCH_NONE, -1));

        CoordinatorResult<Boolean, CoordinatorRecord> r =
            context.groupMetadataManager.markStoredDescriptionTopologyEpochUncertain(groupId, true);

        assertEquals(1, r.records().size());
        assertTrue(r.response());
        StreamsGroupMetadataValue v = (StreamsGroupMetadataValue) r.records().get(0).value().message();
        assertEquals(StreamsGroup.STORED_TOPOLOGY_EPOCH_UNCERTAIN, v.storedDescriptionTopologyEpoch());
    }

    @Test
    public void testMarkUncertainIdempotentWhenAlreadyUncertain() {
        // If the group is already UNCERTAIN, no additional record is emitted, but the caller
        // still gets true — the plugin op is still required.
        String groupId = "streams-group";
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder().build();
        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupMetadataRecord(
            groupId, 1, 0L, -1, AssignmentConfigsImpl.DEFAULT, StreamsGroup.STORED_TOPOLOGY_EPOCH_UNCERTAIN, -1));

        CoordinatorResult<Boolean, CoordinatorRecord> r =
            context.groupMetadataManager.markStoredDescriptionTopologyEpochUncertain(groupId, false);

        assertEquals(List.of(), r.records());
        assertTrue(r.response());
    }

    @Test
    public void testMarkUncertainMarksStoredEpochAndReturnsTrue() {
        // When stored == 5 (a real pushed epoch), the method must emit one record setting
        // stored to UNCERTAIN (-2) and return true.
        String groupId = "streams-group";
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder().build();
        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupMetadataRecord(
            groupId, 3, 0L, -1, AssignmentConfigsImpl.DEFAULT, 5, -1));

        CoordinatorResult<Boolean, CoordinatorRecord> r =
            context.groupMetadataManager.markStoredDescriptionTopologyEpochUncertain(groupId, false);

        assertTrue(r.response());
        assertEquals(1, r.records().size());
        StreamsGroupMetadataValue v = (StreamsGroupMetadataValue) r.records().get(0).value().message();
        assertEquals(StreamsGroup.STORED_TOPOLOGY_EPOCH_UNCERTAIN, v.storedDescriptionTopologyEpoch());
    }

    @Test
    public void testMarkUncertainSkipsRevivedGroupForDeleteCallers() {
        // markWhenNone=false is the delete callers' mode and they only ever target empty groups.
        // A group revived (a member joined) between the caller's committed read and this write
        // must return false without a record so its plugin data is not deleted underneath the
        // active member.
        String groupId = "streams-group";
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder().build();
        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupMemberRecord(
            groupId, streamsGroupMemberBuilderWithDefaults("member-1").build()));
        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupMetadataRecord(
            groupId, 3, 0L, -1, AssignmentConfigsImpl.DEFAULT, 5, -1));

        CoordinatorResult<Boolean, CoordinatorRecord> r =
            context.groupMetadataManager.markStoredDescriptionTopologyEpochUncertain(groupId, false);

        assertEquals(List.of(), r.records());
        assertFalse(r.response());
    }

    @Test
    public void testMarkUncertainMarksNonEmptyGroupForPushCallers() {
        // markWhenNone=true is the push path, which operates on live (non-empty) groups: the
        // emptiness re-check must not apply there — the barrier is still required before the
        // plugin setTopology.
        String groupId = "streams-group";
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder().build();
        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupMemberRecord(
            groupId, streamsGroupMemberBuilderWithDefaults("member-1").build()));
        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupMetadataRecord(
            groupId, 3, 0L, -1, AssignmentConfigsImpl.DEFAULT, 5, -1));

        CoordinatorResult<Boolean, CoordinatorRecord> r =
            context.groupMetadataManager.markStoredDescriptionTopologyEpochUncertain(groupId, true);

        assertTrue(r.response());
        assertEquals(1, r.records().size());
        StreamsGroupMetadataValue v = (StreamsGroupMetadataValue) r.records().get(0).value().message();
        assertEquals(StreamsGroup.STORED_TOPOLOGY_EPOCH_UNCERTAIN, v.storedDescriptionTopologyEpoch());
    }

    @Test
    public void testMarkUncertainBatchReturnsOnlyEligibleSubset() {
        // The batch mark folds the per-group mark with markWhenNone=false and returns only the
        // subset that was actually marked UNCERTAIN. A streams group at a real epoch is marked and
        // contributes a record; a group at NONE (nothing in the plugin) and a missing/non-streams
        // group both drop out so the cycle does not delete them.
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder().build();
        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupMetadataRecord(
            "a", 3, 0L, -1, AssignmentConfigsImpl.DEFAULT, 5, -1));
        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupMetadataRecord(
            "b", 1, 0L, -1, AssignmentConfigsImpl.DEFAULT, StreamsGroup.STORED_TOPOLOGY_EPOCH_NONE, -1));

        CoordinatorResult<Set<String>, CoordinatorRecord> r =
            context.groupMetadataManager.markStoredDescriptionTopologyEpochUncertainBatch(
                new LinkedHashSet<>(List.of("a", "b", "missing")));

        assertEquals(Set.of("a"), r.response());
        assertEquals(1, r.records().size());
        StreamsGroupMetadataValue v = (StreamsGroupMetadataValue) r.records().get(0).value().message();
        assertEquals(StreamsGroup.STORED_TOPOLOGY_EPOCH_UNCERTAIN, v.storedDescriptionTopologyEpoch());
        // The per-group records are independent, so a large shard's batch must be splittable
        // across log batches rather than failing on the atomic batch-size limit.
        assertFalse(r.isAtomic());
    }

    @Test
    public void testFinalizeAfterDeleteBatchIsNonAtomic() {
        // Same independence argument as the mark batch: the smart-finalize records for different
        // groups may be split across log batches on a shard with many cleaned-up groups.
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder().build();
        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupMetadataRecord(
            "a", 3, 0L, -1, AssignmentConfigsImpl.DEFAULT, StreamsGroup.STORED_TOPOLOGY_EPOCH_UNCERTAIN, -1));
        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupMetadataRecord(
            "b", 1, 0L, -1, AssignmentConfigsImpl.DEFAULT, StreamsGroup.STORED_TOPOLOGY_EPOCH_UNCERTAIN, -1));

        CoordinatorResult<Void, CoordinatorRecord> r =
            context.groupMetadataManager.finalizeStoredDescriptionTopologyEpochAfterDeleteBatch(
                new LinkedHashSet<>(List.of("a", "b")));

        assertEquals(2, r.records().size());
        assertFalse(r.isAtomic());
    }

    @Test
    public void testValidateStreamsGroupTopologyDescriptionUpdateThrowsWhenGroupAbsent() {
        // KIP-1331: validateStreamsGroupTopologyDescriptionUpdate surfaces GROUP_ID_NOT_FOUND for
        // the StreamsGroupTopologyDescriptionUpdate handler.
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder().build();
        assertThrows(GroupIdNotFoundException.class,
            () -> context.groupMetadataManager.validateStreamsGroupTopologyDescriptionUpdate(
                "nonexistent", "m1", 0, context.lastCommittedOffset));
    }

    @Test
    public void testValidateStreamsGroupTopologyDescriptionUpdateThrowsWhenMemberAbsent() {
        // KIP-1331: validateStreamsGroupTopologyDescriptionUpdate surfaces UNKNOWN_MEMBER_ID for
        // the StreamsGroupTopologyDescriptionUpdate handler.
        String groupId = "streams-group";
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder().build();
        // Replaying a metadata record materializes a streams group with no members; commit so the
        // group is visible at lastCommittedOffset.
        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupMetadataRecord(
            groupId, 1, 0L, -1, AssignmentConfigsImpl.DEFAULT, -1, -1));
        context.commit();

        assertThrows(UnknownMemberIdException.class,
            () -> context.groupMetadataManager.validateStreamsGroupTopologyDescriptionUpdate(
                groupId, "stranger", -1, context.lastCommittedOffset));
    }

    @Test
    public void testValidateStreamsGroupTopologyDescriptionUpdateRejectsStaleEpoch() {
        // KIP-1331: validateStreamsGroupTopologyDescriptionUpdate must reject a pushedEpoch that
        // does not match the group's current topology epoch with STREAMS_INVALID_TOPOLOGY_EPOCH. Without this
        // check, a stale push could regress storedDescriptionTopologyEpoch and the heartbeat
        // gate would never converge.
        String groupId = "streams-group";
        String memberId = "m1";
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder().build();

        StreamsGroupMember member = streamsGroupMemberBuilderWithDefaults(memberId).build();
        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupMetadataRecord(
            groupId, 1, 0L, -1, AssignmentConfigsImpl.DEFAULT, -1, -1));
        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupMemberRecord(groupId, member));
        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupCurrentAssignmentRecord(groupId, member));
        context.commit();

        // No topology has been pushed via heartbeat, so currentTopologyEpoch() returns -1.
        // A push claiming epoch 4 must be rejected.
        assertThrows(StreamsInvalidTopologyEpochException.class,
            () -> context.groupMetadataManager.validateStreamsGroupTopologyDescriptionUpdate(
                groupId, memberId, 4, context.lastCommittedOffset));
    }

    @Test
    public void testValidateStreamsGroupTopologyDescriptionUpdateDoesNotSeeUncommittedFence() {
        // KIP-1331: validateStreamsGroupTopologyDescriptionUpdate reads at committedOffset, so an
        // uncommitted fence (member tombstone) must not make a still-committed member appear unknown.
        String groupId = "streams-group";
        String memberId = "m1";
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder().build();

        // Commit the group + a member. Members need both metadata and current-assignment records
        // to be fully materialized on replay.
        StreamsGroupMember member = streamsGroupMemberBuilderWithDefaults(memberId).build();
        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupMetadataRecord(
            groupId, 1, 0L, -1, AssignmentConfigsImpl.DEFAULT, -1, -1));
        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupMemberRecord(groupId, member));
        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupCurrentAssignmentRecord(groupId, member));
        context.commit();
        long committedWithMember = context.lastCommittedOffset;

        // Apply uncommitted tombstones that fence the member (same order as removeStreamsMember).
        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupCurrentAssignmentTombstoneRecord(groupId, memberId));
        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentTombstoneRecord(groupId, memberId));
        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupMemberTombstoneRecord(groupId, memberId));

        // Validating at the still-committed offset must succeed; the uncommitted tombstone is invisible.
        // currentTopologyEpoch() is -1 since no topology has been pushed via heartbeat.
        StreamsGroupMember resolved = context.groupMetadataManager.validateStreamsGroupTopologyDescriptionUpdate(
            groupId, memberId, -1, committedWithMember);
        assertEquals(memberId, resolved.memberId());

        // Latest in-memory state, by contrast, sees the tombstone — verify by querying with Long.MAX_VALUE.
        assertThrows(UnknownMemberIdException.class,
            () -> context.groupMetadataManager.validateStreamsGroupTopologyDescriptionUpdate(
                groupId, memberId, -1, Long.MAX_VALUE));
    }

    @Test
    public void testStreamsGroupMemberJoiningWithMissingSourceTopic() {
        String groupId = "fooup";
        String memberId = Uuid.randomUuid().toString();
        String subtopology1 = "subtopology1";
        String fooTopicName = "foo";
        Uuid fooTopicId = Uuid.randomUuid();
        String subtopology2 = "subtopology2";
        String barTopicName = "bar";
        Topology topology = new Topology().setSubtopologies(List.of(
            new Subtopology().setSubtopologyId(subtopology1).setSourceTopics(List.of(fooTopicName)),
            new Subtopology().setSubtopologyId(subtopology2).setSourceTopics(List.of(barTopicName))
        ));

        CoordinatorMetadataImage metadataImage = new MetadataImageBuilder()
            .addTopic(fooTopicId, fooTopicName, 6)
            .buildCoordinatorMetadataImage();

        MockTaskAssignor assignor = new MockTaskAssignor("sticky");
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroupTaskAssignors(List.of(assignor))
            .withMetadataImage(metadataImage)
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_CONFIG, 0)
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, false)
            .build();

        // Member joins the streams group.
        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result = context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId)
                .setMemberEpoch(0)
                .setRebalanceTimeoutMs(1500)
                .setTopology(topology)
                .setProcessId(DEFAULT_PROCESS_ID)
                .setActiveTasks(List.of())
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of()));

        assertEquals(
            Map.of(),
            result.response().creatableTopics()
        );
        assertResponseEquals(
            new StreamsGroupHeartbeatResponseData()
                .setMemberId(memberId)
                .setMemberEpoch(2)
                .setHeartbeatIntervalMs(5000)
                .setActiveTasks(List.of())
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of())
                .setStatus(List.of(new StreamsGroupHeartbeatResponseData.Status()
                    .setStatusCode(Status.MISSING_SOURCE_TOPICS.code())
                    .setStatusDetail("Source topics bar are missing.")))
                .setTaskOffsetIntervalMs(60_000)
                .setAcceptableRecoveryLag(10_000),
            result.response().data()
        );

        StreamsGroupMember expectedMember = streamsGroupMemberBuilderWithDefaults(memberId)
            .setState(org.apache.kafka.coordinator.group.streams.MemberState.STABLE)
            .setMemberEpoch(2)
            .setPreviousMemberEpoch(0)
            .setClientId(DEFAULT_CLIENT_ID)
            .setClientHost(DEFAULT_CLIENT_ADDRESS.toString())
            .setRebalanceTimeoutMs(1500)
            .build();

        List<CoordinatorRecord> expectedRecords = List.of(
            StreamsCoordinatorRecordHelpers.newStreamsGroupMemberRecord(groupId, expectedMember),
            StreamsCoordinatorRecordHelpers.newStreamsGroupTopologyRecord(groupId, topology),
            StreamsCoordinatorRecordHelpers.newStreamsGroupMetadataRecord(
                groupId,
                2,
                computeGroupHash(Map.of(fooTopicName, computeTopicHash(fooTopicName, metadataImage))),
                -1,
                AssignmentConfigsImpl.DEFAULT,
                -1,
                -1
            ),
            StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentRecord(groupId, memberId, TasksTuple.EMPTY),
            StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentMetadataRecord(groupId, 2, context.time.milliseconds()),
            StreamsCoordinatorRecordHelpers.newStreamsGroupCurrentAssignmentRecord(groupId, expectedMember)
        );

        assertRecordsEquals(expectedRecords, result.records());
    }

    @Test
    public void testStreamsGroupMemberJoiningWithMissingInternalTopic() {
        String groupId = "fooup";
        String memberId = Uuid.randomUuid().toString();
        String subtopology1 = "subtopology1";
        String fooTopicName = "foo";
        Uuid fooTopicId = Uuid.randomUuid();
        String barTopicName = "bar";
        Topology topology = new Topology().setSubtopologies(List.of(
                new Subtopology()
                    .setSubtopologyId(subtopology1)
                    .setSourceTopics(List.of(fooTopicName))
                    .setStateChangelogTopics(List.of(new TopicInfo().setName(barTopicName)))
            )
        );

        CoordinatorMetadataImage metadataImage = new MetadataImageBuilder()
            .addTopic(fooTopicId, fooTopicName, 6)
            .buildCoordinatorMetadataImage();

        MockTaskAssignor assignor = new MockTaskAssignor("sticky");
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroupTaskAssignors(List.of(assignor))
            .withMetadataImage(metadataImage)
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_CONFIG, 0)
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, false)
            .build();

        // Member joins the streams group.
        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result = context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId)
                .setMemberEpoch(0)
                .setRebalanceTimeoutMs(1500)
                .setTopology(topology)
                .setProcessId(DEFAULT_PROCESS_ID)
                .setActiveTasks(List.of())
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of()));

        assertEquals(
            Map.of(barTopicName,
                new CreatableTopic()
                    .setName(barTopicName)
                    .setNumPartitions(6)
                    .setReplicationFactor((short) -1)
            ),
            result.response().creatableTopics()
        );
        assertResponseEquals(
            new StreamsGroupHeartbeatResponseData()
                .setMemberId(memberId)
                .setMemberEpoch(2)
                .setHeartbeatIntervalMs(5000)
                .setActiveTasks(List.of())
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of())
                .setStatus(List.of(new StreamsGroupHeartbeatResponseData.Status()
                    .setStatusCode(Status.MISSING_INTERNAL_TOPICS.code())
                    .setStatusDetail("Internal topics are missing: bar")))
                .setTaskOffsetIntervalMs(60_000)
                .setAcceptableRecoveryLag(10_000),
            result.response().data()
        );

        StreamsGroupMember expectedMember = streamsGroupMemberBuilderWithDefaults(memberId)
            .setState(org.apache.kafka.coordinator.group.streams.MemberState.STABLE)
            .setMemberEpoch(2)
            .setPreviousMemberEpoch(0)
            .setClientId(DEFAULT_CLIENT_ID)
            .setClientHost(DEFAULT_CLIENT_ADDRESS.toString())
            .setRebalanceTimeoutMs(1500)
            .build();

        List<CoordinatorRecord> expectedRecords = List.of(
            StreamsCoordinatorRecordHelpers.newStreamsGroupMemberRecord(groupId, expectedMember),
            StreamsCoordinatorRecordHelpers.newStreamsGroupTopologyRecord(groupId, topology),
            StreamsCoordinatorRecordHelpers.newStreamsGroupMetadataRecord(
                groupId,
                2,
                computeGroupHash(Map.of(fooTopicName, computeTopicHash(fooTopicName, metadataImage))),
                -1,
                AssignmentConfigsImpl.DEFAULT,
                -1,
                -1
            ),
            StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentRecord(groupId, memberId, TasksTuple.EMPTY),
            StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentMetadataRecord(groupId, 2, context.time.milliseconds()),
            StreamsCoordinatorRecordHelpers.newStreamsGroupCurrentAssignmentRecord(groupId, expectedMember)
        );

        assertEquals(StreamsGroupState.NOT_READY, context.streamsGroupState(groupId));
        assertRecordsEquals(expectedRecords, result.records());
    }

    @Test
    public void testStreamsGroupMemberJoiningWithIncorrectlyPartitionedTopic() {
        String groupId = "fooup";
        String memberId = Uuid.randomUuid().toString();
        String subtopology1 = "subtopology1";
        String fooTopicName = "foo";
        Uuid fooTopicId = Uuid.randomUuid();
        String barTopicName = "bar";
        Uuid barTopicId = Uuid.randomUuid();
        Topology topology = new Topology().setSubtopologies(List.of(
                new Subtopology()
                    .setSubtopologyId(subtopology1)
                    .setSourceTopics(List.of(fooTopicName, barTopicName))
                    .setCopartitionGroups(List.of(new CopartitionGroup().setSourceTopics(List.of((short) 0, (short) 1))))
            )
        );

        CoordinatorMetadataImage metadataImage = new MetadataImageBuilder()
            .addTopic(fooTopicId, fooTopicName, 6)
            .addTopic(barTopicId, barTopicName, 3)
            .buildCoordinatorMetadataImage();
        MockTaskAssignor assignor = new MockTaskAssignor("sticky");
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroupTaskAssignors(List.of(assignor))
            .withMetadataImage(metadataImage)
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_CONFIG, 0)
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, false)
            .build();

        // Member joins the streams group.
        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result = context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId)
                .setMemberEpoch(0)
                .setRebalanceTimeoutMs(1500)
                .setTopology(topology)
                .setProcessId(DEFAULT_PROCESS_ID)
                .setActiveTasks(List.of())
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of()));

        assertEquals(
            Map.of(),
            result.response().creatableTopics()
        );
        assertResponseEquals(
            new StreamsGroupHeartbeatResponseData()
                .setMemberId(memberId)
                .setMemberEpoch(2)
                .setHeartbeatIntervalMs(5000)
                .setActiveTasks(List.of())
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of())
                .setStatus(List.of(new StreamsGroupHeartbeatResponseData.Status()
                    .setStatusCode(Status.INCORRECTLY_PARTITIONED_TOPICS.code())
                    .setStatusDetail("Following topics do not have the same number of partitions: [{bar=3, foo=6}]")))
                .setTaskOffsetIntervalMs(60_000)
                .setAcceptableRecoveryLag(10_000),
            result.response().data()
        );

        StreamsGroupMember expectedMember = streamsGroupMemberBuilderWithDefaults(memberId)
            .setState(org.apache.kafka.coordinator.group.streams.MemberState.STABLE)
            .setMemberEpoch(2)
            .setPreviousMemberEpoch(0)
            .setClientId(DEFAULT_CLIENT_ID)
            .setClientHost(DEFAULT_CLIENT_ADDRESS.toString())
            .setRebalanceTimeoutMs(1500)
            .build();

        List<CoordinatorRecord> expectedRecords = List.of(
            StreamsCoordinatorRecordHelpers.newStreamsGroupMemberRecord(groupId, expectedMember),
            StreamsCoordinatorRecordHelpers.newStreamsGroupTopologyRecord(groupId, topology),
            StreamsCoordinatorRecordHelpers.newStreamsGroupMetadataRecord(
                groupId,
                2,
                computeGroupHash(Map.of(
                    fooTopicName, computeTopicHash(fooTopicName, metadataImage),
                    barTopicName, computeTopicHash(barTopicName, metadataImage)
                )),
                -1,
                AssignmentConfigsImpl.DEFAULT,
                -1,
                -1
            ),
            StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentRecord(groupId, memberId, TasksTuple.EMPTY),
            StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentMetadataRecord(groupId, 2, context.time.milliseconds()),
            StreamsCoordinatorRecordHelpers.newStreamsGroupCurrentAssignmentRecord(groupId, expectedMember)
        );

        assertEquals(StreamsGroupState.NOT_READY, context.streamsGroupState(groupId));
        assertRecordsEquals(expectedRecords, result.records());
    }

    @Test
    public void testStreamsGroupMemberJoiningWithReorderedCopartitionGroups() {
        // First - [[3, 2], [1, 0]]
        // Second - [[1, 0], [2, 3]]
        String groupId = "fooup";
        String memberId = Uuid.randomUuid().toString();
        Topology topology = new Topology().setSubtopologies(List.of(
            new Subtopology()
                .setSubtopologyId("subtopology1")
                .setSourceTopics(List.of("foo", "bar", "baz", "qux"))
                .setCopartitionGroups(List.of(
                    new CopartitionGroup().setSourceTopics(List.of((short) 3, (short) 2)),
                    new CopartitionGroup().setSourceTopics(List.of((short) 1, (short) 0))
                ))
        ));
        MockTaskAssignor assignor = new MockTaskAssignor("sticky");
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroupTaskAssignors(List.of(assignor))
            .withMetadataImage(new MetadataImageBuilder()
                .addTopic(Uuid.randomUuid(), "foo", 3)
                .addTopic(Uuid.randomUuid(), "bar", 3)
                .addTopic(Uuid.randomUuid(), "baz", 3)
                .addTopic(Uuid.randomUuid(), "qux", 3)
                .buildCoordinatorMetadataImage())
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_CONFIG, 0)
            .build();
        assignor.prepareGroupAssignment(Map.of(memberId, TasksTuple.EMPTY));
        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupTopologyRecord(groupId, topology));

        Topology reorderedTopology = topology.duplicate();
        reorderedTopology.subtopologies().get(0).setCopartitionGroups(List.of(
            new CopartitionGroup().setSourceTopics(List.of((short) 1, (short) 0)),
            new CopartitionGroup().setSourceTopics(List.of((short) 2, (short) 3))
        ));
        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result = context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId)
                .setMemberEpoch(0)
                .setRebalanceTimeoutMs(1500)
                .setTopology(reorderedTopology)
                .setProcessId(DEFAULT_PROCESS_ID)
                .setActiveTasks(List.of())
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of()));

        assertEquals(Errors.NONE.code(), result.response().data().errorCode());
        assertTrue(result.response().data().memberEpoch() > 0);
        assertTrue(result.records().stream().noneMatch(
            record -> record.key() instanceof StreamsGroupTopologyKey)
        );
    }

    @Test
    public void testStreamsGroupMemberJoiningWithDifferentCopartitionGroups() {
        // First -> [[0, 1], [2, 3]]
        // Second -> [[0, 2], [1, 3]]
        String groupId = "fooup";
        String memberId = Uuid.randomUuid().toString();
        Topology topology = new Topology().setEpoch(1).setSubtopologies(List.of(
            new Subtopology()
                .setSubtopologyId("subtopology1")
                .setSourceTopics(List.of("foo", "bar", "baz", "qux"))
                .setCopartitionGroups(List.of(
                    new CopartitionGroup().setSourceTopics(List.of((short) 0, (short) 1)),
                    new CopartitionGroup().setSourceTopics(List.of((short) 2, (short) 3))
                ))
        ));
        MockTaskAssignor assignor = new MockTaskAssignor("sticky");
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroupTaskAssignors(List.of(assignor))
            .withMetadataImage(new MetadataImageBuilder()
                .addTopic(Uuid.randomUuid(), "foo", 3)
                .addTopic(Uuid.randomUuid(), "bar", 3)
                .addTopic(Uuid.randomUuid(), "baz", 3)
                .addTopic(Uuid.randomUuid(), "qux", 3)
                .buildCoordinatorMetadataImage())
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_CONFIG, 0)
            .build();
        assignor.prepareGroupAssignment(Map.of(memberId, TasksTuple.EMPTY));
        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupTopologyRecord(groupId, topology));

        // Keep the epoch and topics unchanged, but change which topics must be copartitioned.
        Topology changedTopology = topology.duplicate();
        changedTopology.subtopologies().get(0).setCopartitionGroups(List.of(
            new CopartitionGroup().setSourceTopics(List.of((short) 0, (short) 2)),
            new CopartitionGroup().setSourceTopics(List.of((short) 1, (short) 3))
        ));
        StreamsInvalidTopologyEpochException exception = assertThrows(StreamsInvalidTopologyEpochException.class, () -> context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId)
                .setMemberEpoch(0)
                .setRebalanceTimeoutMs(1500)
                .setTopology(changedTopology)
                .setProcessId(DEFAULT_PROCESS_ID)
                .setActiveTasks(List.of())
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of())));

        assertEquals(
            "The topology sent by the member differs from the group's topology with the same epoch 1. Make sure all members of the group run the same topology.", 
            exception.getMessage()
        );
    }

    @Test
    public void testStreamsGroupMemberJoiningWithStaleTopology() {
        String groupId = "fooup";
        String memberId = Uuid.randomUuid().toString();
        String subtopology1 = "subtopology1";
        String fooTopicName = "foo";
        Uuid fooTopicId = Uuid.randomUuid();
        String barTopicName = "bar";
        Uuid barTopicId = Uuid.randomUuid();
        Topology topology0 = new Topology().setEpoch(0).setSubtopologies(List.of(
                new Subtopology()
                    .setSubtopologyId(subtopology1)
                    .setSourceTopics(List.of(fooTopicName))
            )
        );
        Topology topology1 = new Topology().setEpoch(1).setSubtopologies(List.of(
                new Subtopology()
                    .setSubtopologyId(subtopology1)
                    .setSourceTopics(List.of(fooTopicName, barTopicName))
            )
        );

        CoordinatorMetadataImage metadataImage = new MetadataImageBuilder()
            .addTopic(fooTopicId, fooTopicName, 6)
            .addTopic(barTopicId, barTopicName, 3)
            .buildCoordinatorMetadataImage();
        MockTaskAssignor assignor = new MockTaskAssignor("sticky");
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroupTaskAssignors(List.of(assignor))
            .withMetadataImage(metadataImage)
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_CONFIG, 0)
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, false)
            .withStreamsGroup(
                new StreamsGroupBuilder(groupId, 10)
                    .withTopology(StreamsTopology.fromHeartbeatRequest(topology1))
                    .withValidatedTopologyEpoch(1)
            )
            .build();

        assignor.prepareGroupAssignment(new org.apache.kafka.coordinator.group.api.streams.assignor.GroupAssignment(Map.of(
            memberId, new MemberAssignment(Map.of(), Map.of())
        )));

        // Member joins the streams group.
        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result = context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId)
                .setMemberEpoch(0)
                .setRebalanceTimeoutMs(1500)
                .setTopology(topology0)
                .setProcessId(DEFAULT_PROCESS_ID)
                .setActiveTasks(List.of())
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of()));

        assertEquals(
            Map.of(),
            result.response().creatableTopics()
        );
        assertResponseEquals(
            new StreamsGroupHeartbeatResponseData()
                .setMemberId(memberId)
                .setMemberEpoch(11)
                .setHeartbeatIntervalMs(5000)
                .setActiveTasks(List.of())
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of())
                .setStatus(List.of(new StreamsGroupHeartbeatResponseData.Status()
                    .setStatusCode(Status.STALE_TOPOLOGY.code())
                    .setStatusDetail("The member's topology epoch 0 is behind the group's topology epoch 1.")))
                .setTaskOffsetIntervalMs(60_000)
                .setAcceptableRecoveryLag(10_000),
            result.response().data()
        );

        StreamsGroupMember expectedMember = streamsGroupMemberBuilderWithDefaults(memberId)
            .setState(org.apache.kafka.coordinator.group.streams.MemberState.STABLE)
            .setMemberEpoch(11)
            .setPreviousMemberEpoch(0)
            .setClientId(DEFAULT_CLIENT_ID)
            .setClientHost(DEFAULT_CLIENT_ADDRESS.toString())
            .setRebalanceTimeoutMs(1500)
            .build();

        List<CoordinatorRecord> expectedRecords = List.of(
            StreamsCoordinatorRecordHelpers.newStreamsGroupMemberRecord(groupId, expectedMember),
            StreamsCoordinatorRecordHelpers.newStreamsGroupMetadataRecord(
                groupId,
                11,
                computeGroupHash(Map.of(
                    fooTopicName, computeTopicHash(fooTopicName, metadataImage),
                    barTopicName, computeTopicHash(barTopicName, metadataImage)
                )),
                1,
                AssignmentConfigsImpl.DEFAULT,
                -1,
                -1
            ),
            StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentRecord(groupId, memberId, TasksTuple.EMPTY),
            StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentMetadataRecord(groupId, 11, context.time.milliseconds()),
            StreamsCoordinatorRecordHelpers.newStreamsGroupCurrentAssignmentRecord(groupId, expectedMember)
        );

        assertRecordsEquals(expectedRecords, result.records());
    }

    @Test
    public void testStreamsGroupMemberJoiningWithDifferentTopologyAndSameEpoch() {
        String groupId = "fooup";
        String subtopology1 = "subtopology1";
        String fooTopicName = "foo";
        String barTopicName = "bar";
        Topology groupTopology = new Topology().setEpoch(1).setSubtopologies(List.of(
                new Subtopology()
                    .setSubtopologyId(subtopology1)
                    .setSourceTopics(List.of(fooTopicName))
            )
        );
        Topology memberTopology = new Topology().setEpoch(1).setSubtopologies(List.of(
                new Subtopology()
                    .setSubtopologyId(subtopology1)
                    .setSourceTopics(List.of(fooTopicName, barTopicName))
            )
        );

        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroup(
                new StreamsGroupBuilder(groupId, 10)
                    .withTopology(StreamsTopology.fromHeartbeatRequest(groupTopology))
            )
            .build();

        StreamsInvalidTopologyEpochException exception = assertThrows(StreamsInvalidTopologyEpochException.class,
            () -> context.streamsGroupHeartbeat(
                new StreamsGroupHeartbeatRequestData()
                    .setGroupId(groupId)
                    .setMemberId(Uuid.randomUuid().toString())
                    .setMemberEpoch(0)
                    .setRebalanceTimeoutMs(1500)
                    .setTopology(memberTopology)
                    .setProcessId(DEFAULT_PROCESS_ID)
                    .setActiveTasks(List.of())
                    .setStandbyTasks(List.of())
                    .setWarmupTasks(List.of())));
        assertEquals("The topology sent by the member differs from the group's topology with the same epoch 1. " +
            "Make sure all members of the group run the same topology.", exception.getMessage());
    }

    @Test
    public void testStreamsGroupMemberJoiningWithDifferentTopologyAndHigherEpoch() {
        String groupId = "fooup";
        String subtopology1 = "subtopology1";
        String fooTopicName = "foo";
        String barTopicName = "bar";
        Topology groupTopology = new Topology().setEpoch(0).setSubtopologies(List.of(
                new Subtopology()
                    .setSubtopologyId(subtopology1)
                    .setSourceTopics(List.of(fooTopicName))
            )
        );
        Topology memberTopology = new Topology().setEpoch(1).setSubtopologies(List.of(
                new Subtopology()
                    .setSubtopologyId(subtopology1)
                    .setSourceTopics(List.of(fooTopicName, barTopicName))
            )
        );

        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroup(
                new StreamsGroupBuilder(groupId, 10)
                    .withTopology(StreamsTopology.fromHeartbeatRequest(groupTopology))
            )
            .build();

        InvalidRequestException exception = assertThrows(InvalidRequestException.class,
            () -> context.streamsGroupHeartbeat(
                new StreamsGroupHeartbeatRequestData()
                    .setGroupId(groupId)
                    .setMemberId(Uuid.randomUuid().toString())
                    .setMemberEpoch(0)
                    .setRebalanceTimeoutMs(1500)
                    .setTopology(memberTopology)
                    .setProcessId(DEFAULT_PROCESS_ID)
                    .setActiveTasks(List.of())
                    .setStandbyTasks(List.of())
                    .setWarmupTasks(List.of())));
        assertEquals("Topology updates are not supported yet.", exception.getMessage());
    }

    @Test
    public void testStreamsGroupEndpointInformationOnlyWhenEpochGreater() {
        String groupId = "fooup";
        String memberId = Uuid.randomUuid().toString();
        String subtopology1 = "subtopology1";
        String fooTopicName = "foo";
        Uuid fooTopicId = Uuid.randomUuid();
        Topology topology = new Topology().setSubtopologies(List.of(
                new Subtopology().setSubtopologyId(subtopology1).setSourceTopics(List.of(fooTopicName))
        ));

        MockTaskAssignor assignor = new MockTaskAssignor("sticky");
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
                .withStreamsGroupTaskAssignors(List.of(assignor))
                .withMetadataImage(new MetadataImageBuilder()
                        .addTopic(fooTopicId, fooTopicName, 2)
                        .buildCoordinatorMetadataImage())
                .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_CONFIG, 0)
                .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, false)
                .build();

        // Prepare new assignment for the group.
        assignor.prepareGroupAssignment(
                Map.of(memberId, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE, TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1))));

        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result;

        // A full response should be sent back on joining.
        result = context.streamsGroupHeartbeat(
                new StreamsGroupHeartbeatRequestData()
                        .setGroupId(groupId)
                        .setMemberId(memberId)
                        .setMemberEpoch(0)
                        .setRebalanceTimeoutMs(1500)
                        .setTopology(topology)
                        .setActiveTasks(List.of())
                        .setStandbyTasks(List.of())
                        .setWarmupTasks(List.of())
                        .setUserEndpoint(new StreamsGroupHeartbeatRequestData.Endpoint().setHost("localhost").setPort(9092))
                        .setEndpointInformationEpoch(0));

        StreamsGroupHeartbeatResponseData.EndpointToPartitions expectedEndpointToPartitions = new StreamsGroupHeartbeatResponseData.EndpointToPartitions()
            .setUserEndpoint(new StreamsGroupHeartbeatResponseData.Endpoint().setHost("localhost").setPort(9092))
            .setActivePartitions(List.of(new StreamsGroupHeartbeatResponseData.TopicPartition().setTopic("foo").setPartitions(List.of(0, 1))))
            .setStandbyPartitions(List.of());

        assertResponseEquals(
            new StreamsGroupHeartbeatResponseData()
                .setMemberId(memberId)
                .setMemberEpoch(2)
                .setHeartbeatIntervalMs(5000)
                .setActiveTasks(List.of(
                        new StreamsGroupHeartbeatResponseData.TaskIds()
                                .setSubtopologyId(subtopology1)
                                .setPartitions(List.of(0, 1))))
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of())
                .setPartitionsByUserEndpoint(List.of(expectedEndpointToPartitions))
                .setStatus(List.of())
                .setTaskOffsetIntervalMs(60_000)
                .setAcceptableRecoveryLag(10_000),
            result.response().data()
        );

        result = context.streamsGroupHeartbeat(
                new StreamsGroupHeartbeatRequestData()
                        .setGroupId(groupId)
                        .setMemberId(memberId)
                        .setUserEndpoint(new StreamsGroupHeartbeatRequestData.Endpoint().setHost("localhost").setPort(9092))
                        .setMemberEpoch(result.response().data().memberEpoch())
                        .setEndpointInformationEpoch(result.response().data().endpointInformationEpoch()));

        assertNull(result.response().data().partitionsByUserEndpoint());
    }

    @Test
    public void testStreamsGroupHeartbeatWithUserEndpointAndMissingSourceTopics() {
        String groupId = "fooup";
        String memberId = Uuid.randomUuid().toString();
        String subtopology1 = "subtopology1";
        String fooTopicName = "foo";
        Topology topology = new Topology().setSubtopologies(List.of(
            new Subtopology().setSubtopologyId(subtopology1).setSourceTopics(List.of(fooTopicName))
        ));

        // The source topic does not exist, so the configured topology has no subtopologies.
        MockTaskAssignor assignor = new MockTaskAssignor("sticky");
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroupTaskAssignors(List.of(assignor))
            .withMetadataImage(new MetadataImageBuilder().buildCoordinatorMetadataImage())
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_CONFIG, 0)
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, false)
            .build();

        // A client that has not yet received endpoint information sends -1 as the endpoint information epoch.
        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result = context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId)
                .setMemberEpoch(0)
                .setRebalanceTimeoutMs(1500)
                .setTopology(topology)
                .setActiveTasks(List.of())
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of())
                .setUserEndpoint(new StreamsGroupHeartbeatRequestData.Endpoint().setHost("localhost").setPort(9092))
                .setEndpointInformationEpoch(-1));

        assertResponseEquals(
            new StreamsGroupHeartbeatResponseData()
                .setMemberId(memberId)
                .setMemberEpoch(2)
                .setHeartbeatIntervalMs(5000)
                .setActiveTasks(List.of())
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of())
                .setPartitionsByUserEndpoint(List.of())
                .setStatus(List.of(new StreamsGroupHeartbeatResponseData.Status()
                    .setStatusCode(Status.MISSING_SOURCE_TOPICS.code())
                    .setStatusDetail("Source topics foo are missing.")))
                .setTaskOffsetIntervalMs(60_000)
                .setAcceptableRecoveryLag(10_000),
            result.response().data()
        );

        // The client now knows the group's endpoint information epoch, so no mapping is sent again.
        result = context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId)
                .setMemberEpoch(result.response().data().memberEpoch())
                .setEndpointInformationEpoch(result.response().data().endpointInformationEpoch()));

        assertNull(result.response().data().partitionsByUserEndpoint());
    }

    @Test
    public void testStreamsGroupHeartbeatWithUserEndpointWhenSourceTopicIsDeleted() {
        String groupId = "fooup";
        String memberId = Uuid.randomUuid().toString();
        String subtopology1 = "subtopology1";
        String fooTopicName = "foo";
        Uuid fooTopicId = Uuid.randomUuid();
        Topology topology = new Topology().setSubtopologies(List.of(
            new Subtopology().setSubtopologyId(subtopology1).setSourceTopics(List.of(fooTopicName))
        ));
        StreamsGroupHeartbeatRequestData.Endpoint endpoint =
            new StreamsGroupHeartbeatRequestData.Endpoint().setHost("localhost").setPort(9092);

        MetadataDelta delta = new MetadataDelta.Builder()
            .setImage(MetadataImage.EMPTY)
            .build();
        delta.replay(new TopicRecord().setTopicId(fooTopicId).setName(fooTopicName));
        delta.replay(new PartitionRecord().setTopicId(fooTopicId).setPartitionId(0));
        delta.replay(new PartitionRecord().setTopicId(fooTopicId).setPartitionId(1));
        MetadataImage image = delta.apply(MetadataProvenance.EMPTY);

        MockTaskAssignor assignor = new MockTaskAssignor("sticky");
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroupTaskAssignors(List.of(assignor))
            .withMetadataImage(new KRaftCoordinatorMetadataImage(image))
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_CONFIG, 0)
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_ASSIGNMENT_INTERVAL_MS_CONFIG, 0)
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, false)
            .build();

        assignor.prepareGroupAssignment(
            Map.of(memberId, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE, TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1))));

        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result = context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId)
                .setMemberEpoch(0)
                .setRebalanceTimeoutMs(1500)
                .setTopology(topology)
                .setActiveTasks(List.of())
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of())
                .setUserEndpoint(endpoint)
                .setEndpointInformationEpoch(-1));
        assertEquals(
            List.of(new StreamsGroupHeartbeatResponseData.EndpointToPartitions()
                .setUserEndpoint(new StreamsGroupHeartbeatResponseData.Endpoint().setHost("localhost").setPort(9092))
                .setActivePartitions(List.of(new StreamsGroupHeartbeatResponseData.TopicPartition().setTopic("foo").setPartitions(List.of(0, 1))))
                .setStandbyPartitions(List.of())),
            result.response().data().partitionsByUserEndpoint()
        );

        // Delete the source topic while the member still owns its tasks.
        delta = new MetadataDelta.Builder()
            .setImage(image)
            .build();
        delta.replay(new RemoveTopicRecord().setTopicId(fooTopicId));
        image = delta.apply(MetadataProvenance.EMPTY);
        context.groupMetadataManager.onMetadataUpdate(new KRaftCoordinatorMetadataDelta(delta), new KRaftCoordinatorMetadataImage(image));

        result = context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId)
                .setMemberEpoch(result.response().data().memberEpoch())
                .setUserEndpoint(endpoint)
                .setEndpointInformationEpoch(result.response().data().endpointInformationEpoch()));

        // The tasks are revoked, and clients are told that there is nothing to route to.
        assertEquals(List.of(), result.response().data().activeTasks());
        assertEquals(1, result.response().data().endpointInformationEpoch());
        assertEquals(List.of(), result.response().data().partitionsByUserEndpoint());
        assertEquals(
            List.of(new StreamsGroupHeartbeatResponseData.Status()
                .setStatusCode(Status.MISSING_SOURCE_TOPICS.code())
                .setStatusDetail("Source topics foo are missing.")),
            result.response().data().status()
        );
    }

    @Test
    public void testStreamsGroupHeartbeatWithUserEndpointWhenSourceTopicIsDeletedBeforeAssignmentChanges() {
        String groupId = "fooup";
        String memberId = Uuid.randomUuid().toString();
        String subtopology1 = "subtopology1";
        String fooTopicName = "foo";
        Uuid fooTopicId = Uuid.randomUuid();
        Topology topology = new Topology().setSubtopologies(List.of(
            new Subtopology().setSubtopologyId(subtopology1).setSourceTopics(List.of(fooTopicName))
        ));
        StreamsGroupHeartbeatRequestData.Endpoint endpoint =
            new StreamsGroupHeartbeatRequestData.Endpoint().setHost("localhost").setPort(9092);

        MetadataDelta delta = new MetadataDelta.Builder()
            .setImage(MetadataImage.EMPTY)
            .build();
        delta.replay(new TopicRecord().setTopicId(fooTopicId).setName(fooTopicName));
        delta.replay(new PartitionRecord().setTopicId(fooTopicId).setPartitionId(0));
        delta.replay(new PartitionRecord().setTopicId(fooTopicId).setPartitionId(1));
        MetadataImage image = delta.apply(MetadataProvenance.EMPTY);

        // Assignment updates are delayed, so the tasks of the member stay unchanged after the topic is deleted.
        MockTaskAssignor assignor = new MockTaskAssignor("sticky");
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroupTaskAssignors(List.of(assignor))
            .withMetadataImage(new KRaftCoordinatorMetadataImage(image))
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_CONFIG, 0)
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_ASSIGNMENT_INTERVAL_MS_CONFIG, 10_000)
            .build();

        assignor.prepareGroupAssignment(
            Map.of(memberId, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE, TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1))));

        // The first heartbeat of a new group runs on a group that is not retained, so the topology is configured
        // again on the second heartbeat.
        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result = context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId)
                .setMemberEpoch(0)
                .setRebalanceTimeoutMs(1500)
                .setTopology(topology)
                .setActiveTasks(List.of())
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of())
                .setUserEndpoint(endpoint)
                .setEndpointInformationEpoch(-1));
        result = context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId)
                .setMemberEpoch(result.response().data().memberEpoch())
                .setUserEndpoint(endpoint)
                .setEndpointInformationEpoch(result.response().data().endpointInformationEpoch()));
        int endpointInformationEpoch = result.response().data().endpointInformationEpoch();

        delta = new MetadataDelta.Builder()
            .setImage(image)
            .build();
        delta.replay(new RemoveTopicRecord().setTopicId(fooTopicId));
        image = delta.apply(MetadataProvenance.EMPTY);
        context.groupMetadataManager.onMetadataUpdate(new KRaftCoordinatorMetadataDelta(delta), new KRaftCoordinatorMetadataImage(image));

        // The topology is no longer ready, so the member refetches the endpoint information although its tasks are unchanged.
        result = context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId)
                .setMemberEpoch(result.response().data().memberEpoch())
                .setUserEndpoint(endpoint)
                .setEndpointInformationEpoch(endpointInformationEpoch));
        assertNull(result.response().data().activeTasks());
        assertEquals(endpointInformationEpoch + 1, result.response().data().endpointInformationEpoch());
        assertEquals(List.of(), result.response().data().partitionsByUserEndpoint());
    }

    @Test
    public void testStreamsGroupHeartbeatWithUserEndpointWhenSourceTopicIsRecreatedBeforeAssignmentChanges() {
        String groupId = "fooup";
        String memberIdA = Uuid.randomUuid().toString();
        String memberIdB = Uuid.randomUuid().toString();
        String subtopology1 = "subtopology1";
        String fooTopicName = "foo";
        Uuid fooTopicId = Uuid.randomUuid();
        Topology topology = new Topology().setSubtopologies(List.of(
            new Subtopology().setSubtopologyId(subtopology1).setSourceTopics(List.of(fooTopicName))
        ));
        StreamsGroupHeartbeatRequestData.Endpoint endpoint =
            new StreamsGroupHeartbeatRequestData.Endpoint().setHost("localhost").setPort(9092);

        MetadataDelta delta = new MetadataDelta.Builder()
            .setImage(MetadataImage.EMPTY)
            .build();
        delta.replay(new TopicRecord().setTopicId(fooTopicId).setName(fooTopicName));
        delta.replay(new PartitionRecord().setTopicId(fooTopicId).setPartitionId(0));
        delta.replay(new PartitionRecord().setTopicId(fooTopicId).setPartitionId(1));
        MetadataImage image = delta.apply(MetadataProvenance.EMPTY);

        // Assignment updates are delayed, so the tasks of member A stay unchanged throughout the test.
        MockTaskAssignor assignor = new MockTaskAssignor("sticky");
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroupTaskAssignors(List.of(assignor))
            .withMetadataImage(new KRaftCoordinatorMetadataImage(image))
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_CONFIG, 0)
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_ASSIGNMENT_INTERVAL_MS_CONFIG, 10_000)
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, false)
            .build();

        assignor.prepareGroupAssignment(
            Map.of(memberIdA, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE, TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1))));

        // Member A has an endpoint and owns both tasks.
        context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberIdA)
                .setMemberEpoch(0)
                .setRebalanceTimeoutMs(1500)
                .setTopology(topology)
                .setActiveTasks(List.of())
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of())
                .setUserEndpoint(endpoint)
                .setEndpointInformationEpoch(-1));

        // The source topic is deleted.
        delta = new MetadataDelta.Builder()
            .setImage(image)
            .build();
        delta.replay(new RemoveTopicRecord().setTopicId(fooTopicId));
        image = delta.apply(MetadataProvenance.EMPTY);
        context.groupMetadataManager.onMetadataUpdate(new KRaftCoordinatorMetadataDelta(delta), new KRaftCoordinatorMetadataImage(image));

        // Member B joins without an endpoint while the topology is not ready.
        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result = context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberIdB)
                .setMemberEpoch(0)
                .setRebalanceTimeoutMs(1500)
                .setTopology(topology)
                .setActiveTasks(List.of())
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of())
                .setEndpointInformationEpoch(-1));
        assertEquals(List.of(), result.response().data().partitionsByUserEndpoint());

        // The source topic is created again before any assignment changes.
        Uuid newFooTopicId = Uuid.randomUuid();
        delta = new MetadataDelta.Builder()
            .setImage(image)
            .build();
        delta.replay(new TopicRecord().setTopicId(newFooTopicId).setName(fooTopicName));
        delta.replay(new PartitionRecord().setTopicId(newFooTopicId).setPartitionId(0));
        delta.replay(new PartitionRecord().setTopicId(newFooTopicId).setPartitionId(1));
        image = delta.apply(MetadataProvenance.EMPTY);
        context.groupMetadataManager.onMetadataUpdate(new KRaftCoordinatorMetadataDelta(delta), new KRaftCoordinatorMetadataImage(image));

        // The topology is ready again, so member B receives the endpoint of member A.
        result = context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberIdB)
                .setMemberEpoch(result.response().data().memberEpoch())
                .setEndpointInformationEpoch(result.response().data().endpointInformationEpoch()));
        assertEquals(
            List.of(new StreamsGroupHeartbeatResponseData.EndpointToPartitions()
                .setUserEndpoint(new StreamsGroupHeartbeatResponseData.Endpoint().setHost("localhost").setPort(9092))
                .setActivePartitions(List.of(new StreamsGroupHeartbeatResponseData.TopicPartition().setTopic("foo").setPartitions(List.of(0, 1))))
                .setStandbyPartitions(List.of())),
            result.response().data().partitionsByUserEndpoint()
        );
    }

    @Test
    public void testStreamsGroupHeartbeatWithUserEndpointWhenMissingSourceTopicsAreCreated() {
        String groupId = "fooup";
        String memberId = Uuid.randomUuid().toString();
        String subtopology1 = "subtopology1";
        String fooTopicName = "foo";
        Uuid fooTopicId = Uuid.randomUuid();
        Topology topology = new Topology().setSubtopologies(List.of(
            new Subtopology().setSubtopologyId(subtopology1).setSourceTopics(List.of(fooTopicName))
        ));
        StreamsGroupHeartbeatRequestData.Endpoint endpoint =
            new StreamsGroupHeartbeatRequestData.Endpoint().setHost("localhost").setPort(9092);

        MockTaskAssignor assignor = new MockTaskAssignor("sticky");
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroupTaskAssignors(List.of(assignor))
            .withMetadataImage(new MetadataImageBuilder().buildCoordinatorMetadataImage())
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_CONFIG, 0)
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_ASSIGNMENT_INTERVAL_MS_CONFIG, 0)
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, false)
            .build();

        // The source topic is missing, so the member joins without endpoint information.
        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result = context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId)
                .setMemberEpoch(0)
                .setRebalanceTimeoutMs(1500)
                .setTopology(topology)
                .setActiveTasks(List.of())
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of())
                .setUserEndpoint(endpoint)
                .setEndpointInformationEpoch(-1));
        assertEquals(List.of(), result.response().data().partitionsByUserEndpoint());

        // Create the source topic.
        MetadataDelta delta = new MetadataDelta.Builder()
            .setImage(MetadataImage.EMPTY)
            .build();
        delta.replay(new TopicRecord().setTopicId(fooTopicId).setName(fooTopicName));
        delta.replay(new PartitionRecord().setTopicId(fooTopicId).setPartitionId(0));
        delta.replay(new PartitionRecord().setTopicId(fooTopicId).setPartitionId(1));
        MetadataImage image = delta.apply(MetadataProvenance.EMPTY);
        context.groupMetadataManager.onMetadataUpdate(new KRaftCoordinatorMetadataDelta(delta), new KRaftCoordinatorMetadataImage(image));

        assignor.prepareGroupAssignment(
            Map.of(memberId, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE, TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1))));

        // The member's assignment changes, so it receives the endpoint information it was missing.
        result = context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId)
                .setMemberEpoch(result.response().data().memberEpoch())
                .setUserEndpoint(endpoint)
                .setEndpointInformationEpoch(result.response().data().endpointInformationEpoch()));

        assertEquals(
            List.of(new StreamsGroupHeartbeatResponseData.EndpointToPartitions()
                .setUserEndpoint(new StreamsGroupHeartbeatResponseData.Endpoint().setHost("localhost").setPort(9092))
                .setActivePartitions(List.of(new StreamsGroupHeartbeatResponseData.TopicPartition().setTopic("foo").setPartitions(List.of(0, 1))))
                .setStandbyPartitions(List.of())),
            result.response().data().partitionsByUserEndpoint()
        );
    }

    @Test
    public void testStreamsGroupEndpointInformationIncludesNewMember() {
        String groupId = "fooup";
        String memberId1 = Uuid.randomUuid().toString();
        String memberId2 = Uuid.randomUuid().toString();
        String subtopology1 = "subtopology1";
        String fooTopicName = "foo";
        Uuid fooTopicId = Uuid.randomUuid();
        Topology topology = new Topology().setSubtopologies(List.of(
                new Subtopology().setSubtopologyId(subtopology1).setSourceTopics(List.of(fooTopicName))
        ));

        MockTaskAssignor assignor = new MockTaskAssignor("sticky");
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
                .withStreamsGroupTaskAssignors(List.of(assignor))
                .withMetadataImage(new MetadataImageBuilder()
                        .addTopic(fooTopicId, fooTopicName, 4)
                        .buildCoordinatorMetadataImage())
                .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_CONFIG, 0)
                .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_ASSIGNMENT_INTERVAL_MS_CONFIG, 0)
                .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, false)
                .build();

        // Prepare assignment for first member
        assignor.prepareGroupAssignment(
                Map.of(memberId1, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE, TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1))));

        // First member joins
        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result = context.streamsGroupHeartbeat(
                new StreamsGroupHeartbeatRequestData()
                        .setGroupId(groupId)
                        .setMemberId(memberId1)
                        .setMemberEpoch(0)
                        .setRebalanceTimeoutMs(1500)
                        .setTopology(topology)
                        .setActiveTasks(List.of())
                        .setStandbyTasks(List.of())
                        .setWarmupTasks(List.of())
                        .setUserEndpoint(new StreamsGroupHeartbeatRequestData.Endpoint().setHost("host1").setPort(9092))
                        .setEndpointInformationEpoch(0));

        assertEquals(2, result.response().data().memberEpoch());

        // Prepare assignment for both members
        assignor.prepareGroupAssignment(
                Map.of(
                        memberId1, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE, TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1)),
                        memberId2, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE, TaskAssignmentTestUtil.mkTasks(subtopology1, 2, 3))
                ));

        // Second member joins
        result = context.streamsGroupHeartbeat(
                new StreamsGroupHeartbeatRequestData()
                        .setGroupId(groupId)
                        .setMemberId(memberId2)
                        .setMemberEpoch(0)
                        .setRebalanceTimeoutMs(1500)
                        .setTopology(topology)
                        .setActiveTasks(List.of())
                        .setStandbyTasks(List.of())
                        .setWarmupTasks(List.of())
                        .setUserEndpoint(new StreamsGroupHeartbeatRequestData.Endpoint().setHost("host2").setPort(9093)));

        // The response should include endpoint information because the member's epoch (0) differs from the group's (1)
        assertNotNull(result.response().data().partitionsByUserEndpoint());
        List<StreamsGroupHeartbeatResponseData.EndpointToPartitions> endpointsList = result.response().data().partitionsByUserEndpoint();
        assertEquals(2, endpointsList.size(), "Should include both members in endpoint information");

        // Sort by port for consistent ordering
        endpointsList.sort(Comparator.comparingInt(e -> e.userEndpoint().port()));

        // Verify first member's endpoint
        StreamsGroupHeartbeatResponseData.EndpointToPartitions member1Endpoint = endpointsList.get(0);
        assertEquals("host1", member1Endpoint.userEndpoint().host());
        assertEquals(9092, member1Endpoint.userEndpoint().port());
        assertEquals(1, member1Endpoint.activePartitions().size());
        StreamsGroupHeartbeatResponseData.TopicPartition member1Topic = member1Endpoint.activePartitions().get(0);
        assertEquals("foo", member1Topic.topic());
        List<Integer> member1Partitions = new ArrayList<>(member1Topic.partitions());
        Collections.sort(member1Partitions);
        assertEquals(List.of(0, 1), member1Partitions);

        // Verify second member's endpoint (the new member)
        StreamsGroupHeartbeatResponseData.EndpointToPartitions member2Endpoint = endpointsList.get(1);
        assertEquals("host2", member2Endpoint.userEndpoint().host());
        assertEquals(9093, member2Endpoint.userEndpoint().port());
        assertEquals(1, member2Endpoint.activePartitions().size());
        StreamsGroupHeartbeatResponseData.TopicPartition member2Topic = member2Endpoint.activePartitions().get(0);
        assertEquals("foo", member2Topic.topic());
        List<Integer> member2Partitions = new ArrayList<>(member2Topic.partitions());
        Collections.sort(member2Partitions);
        assertEquals(List.of(2, 3), member2Partitions);
    }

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

    @Test
    public void testStreamsGroupHeartbeatRefinementStepBumpsEpochWithoutRunningAssignor() {
        String groupId = "fooup";
        String memberId = Uuid.randomUuid().toString();
        String subtopology1 = "subtopology1";
        String fooTopicName = "foo";
        Uuid fooTopicId = Uuid.randomUuid();
        Topology topology = new Topology().setSubtopologies(List.of(
            new Subtopology().setSubtopologyId(subtopology1).setSourceTopics(List.of(fooTopicName))
        ));

        CoordinatorMetadataImage metadataImage = new MetadataImageBuilder()
            .addTopic(fooTopicId, fooTopicName, 4)
            .buildCoordinatorMetadataImage();
        long groupMetadataHash = computeGroupHash(Map.of(
            fooTopicName, computeTopicHash(fooTopicName, metadataImage)
        ));

        // maybeRefineAssignment() still returns the target unchanged, so the refinement predicate can only fire when a
        // member's assigned tasks differ from its target. The setup below forces that: assigned {0,1,2} vs target
        // {0,1,2,3}, with all epochs equal so the group still reports STABLE. Real reconciliation never leaves those two
        // out of sync at the same epoch; a real refiner will make this case reachable properly. Metadata, topology and
        // configs all match, so refinement is the only possible reason to bump the group epoch.
        MockTaskAssignor assignor = new MockTaskAssignor("sticky");
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroupTaskAssignors(List.of(assignor))
            .withMetadataImage(metadataImage)
            .withStreamsGroup(new StreamsGroupBuilder(groupId, 10)
                .withMember(streamsGroupMemberBuilderWithDefaults(memberId)
                    .setMemberEpoch(10)
                    .setPreviousMemberEpoch(10)
                    .setAssignedTasks(mkTasksTupleWithCommonEpoch(TaskRole.ACTIVE, 10,
                        TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1, 2)))
                    .build())
                .withTopology(StreamsTopology.fromHeartbeatRequest(topology))
                .withTargetAssignment(memberId, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                    TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1, 2, 3)))
                .withTargetAssignmentEpoch(10)
                .withTargetAssignmentTimestamp(12345L)
                .withMetadataHash(groupMetadataHash)
                .withValidatedTopologyEpoch(0)
                .withLastAssignmentConfigs(AssignmentConfigsImpl.DEFAULT)
            )
            .build();

        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result = context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId)
                .setMemberEpoch(10)
                .setProcessId("process-id")
                .setRebalanceTimeoutMs(1500)
                .setActiveTasks(List.of(new StreamsGroupHeartbeatRequestData.TaskIds()
                    .setSubtopologyId(subtopology1)
                    .setPartitions(List.of(0, 1, 2))))
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of()));

        // The refinement step bumped the group/assignment epoch to 11; the member reconciles toward it.
        assertEquals(11, result.response().data().memberEpoch());
        assertTrue(result.records().stream()
            .filter(r -> r.key() instanceof StreamsGroupMetadataKey)
            .map(r -> (StreamsGroupMetadataValue) r.value().message())
            .anyMatch(v -> v.epoch() == 11));

        // A refinement step only advances the assignment epoch of the unchanged final target. The target-assignment
        // metadata record carries the bumped epoch and PRESERVES the assignment timestamp (12345L) rather than
        // resetting it to the current time, so the assignment interval is not restarted.
        assertTrue(result.records().contains(
            StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentMetadataRecord(groupId, 11, 12345L)));

        // The assignor was not run: the final target is unchanged, so no per-member target-assignment record is written.
        assertTrue(result.records().stream()
            .noneMatch(r -> r.key() instanceof StreamsGroupTargetAssignmentMemberKey));
    }

    @Test
    public void testStreamsGroupKeepsNoRefinedAssignmentWhenWarmupsAreDisabled() {
        String groupId = "fooup";
        String memberId = Uuid.randomUuid().toString();
        String subtopology1 = "subtopology1";
        String fooTopicName = "foo";
        Uuid fooTopicId = Uuid.randomUuid();
        Topology topology = new Topology().setSubtopologies(List.of(
            new Subtopology().setSubtopologyId(subtopology1).setSourceTopics(List.of(fooTopicName))
        ));

        CoordinatorMetadataImage metadataImage = new MetadataImageBuilder()
            .addTopic(fooTopicId, fooTopicName, 4)
            .buildCoordinatorMetadataImage();
        long groupMetadataHash = computeGroupHash(Map.of(
            fooTopicName, computeTopicHash(fooTopicName, metadataImage)
        ));

        MockTaskAssignor assignor = new MockTaskAssignor("sticky");
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroupTaskAssignors(List.of(assignor))
            .withMetadataImage(metadataImage)
            .withStreamsGroup(new StreamsGroupBuilder(groupId, 10)
                .withMember(streamsGroupMemberBuilderWithDefaults(memberId)
                    .setMemberEpoch(10)
                    .setPreviousMemberEpoch(10)
                    .setAssignedTasks(mkTasksTupleWithCommonEpoch(TaskRole.ACTIVE, 10,
                        TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1, 2)))
                    .build())
                .withTopology(StreamsTopology.fromHeartbeatRequest(topology))
                .withTargetAssignment(memberId, TaskAssignmentTestUtil.mkTasksTuple(TaskRole.ACTIVE,
                    TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1, 2)))
                .withTargetAssignmentEpoch(10)
                .withMetadataHash(groupMetadataHash)
                .withValidatedTopologyEpoch(0)
                .withLastAssignmentConfigs(AssignmentConfigsImpl.DEFAULT)
            )
            .build();

        Properties groupConfig = new Properties();
        groupConfig.setProperty(GroupConfig.STREAMS_NUM_WARMUP_REPLICAS_CONFIG, "0");
        context.updateGroupConfig(groupId, groupConfig);

        context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId)
                .setMemberEpoch(10)
                .setProcessId("process-id")
                .setRebalanceTimeoutMs(1500)
                .setActiveTasks(List.of(new StreamsGroupHeartbeatRequestData.TaskIds()
                    .setSubtopologyId(subtopology1)
                    .setPartitions(List.of(0, 1, 2))))
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of()));

        // With warm-up tasks disabled the intermediate assignment is just the target assignment, which the caller has
        // anyway, so nothing is frozen for the group -- the group keeps no per-epoch state it would never read.
        StreamsGroup group = context.groupMetadataManager.streamsGroup(groupId);
        assertNull(group.refinedAssignment(group.assignmentEpoch(), group.targetAssignment()));
    }

    @Test
    public void testStreamsGroupRefinerIsPassedTheGroupContextAndTheGroupsConfigs() {
        String groupId = "fooup";
        String memberId = Uuid.randomUuid().toString();
        StreamsTopicFixture topic = streamsTopicFixture("subtopology1", "foo", 3);
        TasksTuple targetAssignment = topic.targetAssignment(0, 1, 2);

        MockAssignmentRefiner refiner = new MockAssignmentRefiner();
        GroupMetadataManagerTestContext context = streamsGroupContextForRefinement(
            groupId, refiner, topic, Map.of(memberId, List.of(0, 1, 2)), Map.of(memberId, DEFAULT_PROCESS_ID));

        Properties groupConfig = new Properties();
        groupConfig.setProperty(GroupConfig.STREAMS_NUM_WARMUP_REPLICAS_CONFIG, "3");
        groupConfig.setProperty(GroupConfig.STREAMS_ACCEPTABLE_RECOVERY_LAG_CONFIG, "17");
        context.updateGroupConfig(groupId, groupConfig);

        context.streamsGroupHeartbeat(
            streamsGroupRefinementHeartbeat(groupId, memberId, DEFAULT_PROCESS_ID, topic, List.of(0, 1, 2))
                .setTaskOffsets(List.of(new StreamsGroupHeartbeatRequestData.TaskOffset()
                    .setSubtopologyId("subtopology1")
                    .setPartition(0)
                    .setOffset(42L))));

        // The refiner derives the intermediate assignment for the whole group, so it is handed the group's members and
        // their target assignments rather than a single member's slice, plus the reported offsets it derives lag from.
        assertEquals(1, refiner.numRefinements());
        assertEquals(Set.of(memberId), refiner.lastPassedMembers().keySet());
        assertEquals(Map.of(memberId, targetAssignment), refiner.lastPassedTargetAssignment());
        assertEquals(
            Map.of("subtopology1", Map.of(0, 42L)),
            refiner.lastPassedTaskOffsets().get(memberId).taskOffsets());
        assertEquals(Set.of("subtopology1"), refiner.lastPassedSubtopologies().keySet());
        // Both configurations are overridable per group, so the group's values have to arrive, not the broker defaults.
        assertEquals(3, refiner.lastPassedNumWarmupReplicas());
        assertEquals(17L, refiner.lastPassedAcceptableRecoveryLag());
    }

    @Test
    public void testStreamsGroupReconcilesTowardsTheRefinedAssignment() {
        String groupId = "fooup";
        String memberA = Uuid.randomUuid().toString();
        String memberB = Uuid.randomUuid().toString();
        StreamsTopicFixture topic = streamsTopicFixture("subtopology1", "foo", 3);

        MockAssignmentRefiner refiner = new MockAssignmentRefiner();
        GroupMetadataManagerTestContext context = streamsGroupContextForRefinement(
            groupId,
            refiner,
            topic,
            Map.of(memberA, List.of(0, 1, 2), memberB, List.of()),
            Map.of(memberA, DEFAULT_PROCESS_ID, memberB, "process-b")
        );

        // What a refinement step does to stage a migration: memberA keeps 0_2 active while memberB warms it up.
        refiner.prepareRefinedAssignment(Map.of(
            memberA, topic.targetAssignment(0, 1, 2),
            memberB, mkTasksTuple(TaskRole.WARMUP, topic.tasks(2))
        ));

        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result = context.streamsGroupHeartbeat(
            streamsGroupRefinementHeartbeat(groupId, memberB, "process-b", topic, List.of()));

        // The refined assignment differs from what memberB holds, so this is a refinement step of its own: the epoch is
        // bumped for it and memberB is reconciled towards the warm-up task, which no target assignment ever held.
        StreamsGroup group = context.groupMetadataManager.streamsGroup(groupId);
        assertEquals(11, group.groupEpoch());
        assertEquals(topic.responseTasks(2), result.response().data().warmupTasks());
        assertEquals(List.of(), result.response().data().activeTasks());
        assertEquals(
            mkTasksTuple(TaskRole.WARMUP, topic.tasks(2)),
            group.refinedAssignment(group.assignmentEpoch(), group.targetAssignment()).get(memberB)
        );
    }

    @Test
    public void testStreamsGroupRefinerIsPassedTheHeartbeatVersionsOfTheMembers() {
        String groupId = "fooup";
        String memberA = Uuid.randomUuid().toString();
        String memberB = Uuid.randomUuid().toString();
        StreamsTopicFixture topic = streamsTopicFixture("subtopology1", "foo", 3);

        MockAssignmentRefiner refiner = new MockAssignmentRefiner();
        GroupMetadataManagerTestContext context = streamsGroupContextForRefinement(
            groupId,
            refiner,
            topic,
            Map.of(memberA, List.of(0, 1, 2), memberB, List.of()),
            Map.of(memberA, DEFAULT_PROCESS_ID, memberB, "process-b")
        );

        // memberA has not heartbeated since the coordinator loaded the group, so it is missing.
        context.streamsGroupHeartbeat(
            streamsGroupRefinementHeartbeat(groupId, memberB, "process-b", topic, List.of()), (short) 0);
        assertEquals(1, refiner.numRefinements());
        assertEquals(Map.of(memberB, 0), refiner.lastPassedHeartbeatVersions());

        context.streamsGroupHeartbeat(
            streamsGroupRefinementHeartbeat(groupId, memberA, DEFAULT_PROCESS_ID, topic, List.of(0, 1, 2)), (short) 1);
        assertEquals(2, refiner.numRefinements());
        assertEquals(Map.of(memberA, 1, memberB, 0), refiner.lastPassedHeartbeatVersions());
    }

    @Test
    public void testStreamsGroupDoesNotRefineWhenWarmupsAreDisabled() {
        String groupId = "fooup";
        String memberId = Uuid.randomUuid().toString();
        StreamsTopicFixture topic = streamsTopicFixture("subtopology1", "foo", 3);

        MockAssignmentRefiner refiner = new MockAssignmentRefiner();
        GroupMetadataManagerTestContext context = streamsGroupContextForRefinement(
            groupId, refiner, topic, Map.of(memberId, List.of(0, 1, 2)),
            Map.of(memberId, DEFAULT_PROCESS_ID));

        Properties groupConfig = new Properties();
        groupConfig.setProperty(GroupConfig.STREAMS_NUM_WARMUP_REPLICAS_CONFIG, "0");
        context.updateGroupConfig(groupId, groupConfig);

        context.streamsGroupHeartbeat(
            streamsGroupRefinementHeartbeat(groupId, memberId, DEFAULT_PROCESS_ID, topic, List.of(0, 1, 2)));

        // A group with no warm-up budget reconciles towards the target assignment directly, so there is nothing to
        // refine and the refiner is not consulted at all.
        assertEquals(0, refiner.numRefinements());
    }

    @Test
    public void testStreamsGroupDoesNotRefineWhileTheTopologyIsNotReady() {
        String groupId = "fooup";
        String memberId = Uuid.randomUuid().toString();
        // A source topic that does not exist in the metadata image leaves the topology unconfigurable, so we cannot
        // tell which subtopologies are stateful yet.
        StreamsTopicFixture topic = streamsTopicFixture("subtopology1", "foo", 3);
        StreamsGroupHeartbeatRequestData.Topology unresolvableTopology = new StreamsGroupHeartbeatRequestData.Topology()
            .setSubtopologies(List.of(new StreamsGroupHeartbeatRequestData.Subtopology()
                .setSubtopologyId("subtopology1")
                .setSourceTopics(List.of("does-not-exist"))));

        MockAssignmentRefiner refiner = new MockAssignmentRefiner();
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroupTaskAssignors(List.of(new MockTaskAssignor("sticky")))
            .withStreamsGroupAssignmentRefiner(refiner)
            .withMetadataImage(topic.metadataImage())
            .withStreamsGroup(new StreamsGroupBuilder(groupId, 10)
                .withMember(streamsGroupMemberBuilderWithDefaults(memberId)
                    .setMemberEpoch(10)
                    .setPreviousMemberEpoch(10)
                    .build())
                .withTopology(StreamsTopology.fromHeartbeatRequest(unresolvableTopology))
                .withTargetAssignment(memberId, TasksTuple.EMPTY)
                .withTargetAssignmentEpoch(10)
                .withMetadataHash(topic.metadataHash())
                .withLastAssignmentConfigs(AssignmentConfigsImpl.DEFAULT))
            .build();

        context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId)
                .setMemberEpoch(10)
                .setProcessId(DEFAULT_PROCESS_ID)
                .setRebalanceTimeoutMs(1500)
                .setTopology(unresolvableTopology)
                .setActiveTasks(List.of())
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of()));

        // Every refiner has to read the subtopologies to tell a stateful task from a stateless one, so it must not be
        // called before they are known.
        assertEquals(0, refiner.numRefinements());
    }

    @Test
    public void testStreamsGroupFallsBackToTargetAssignmentWhenRefinementLosesAnActiveTask() {
        String groupId = "fooup";
        String memberId = Uuid.randomUuid().toString();
        StreamsTopicFixture topic = streamsTopicFixture("subtopology1", "foo", 3);
        TasksTuple targetAssignment = topic.targetAssignment(0, 1, 2);

        MockAssignmentRefiner refiner = new MockAssignmentRefiner();
        GroupMetadataManagerTestContext context = streamsGroupContextForRefinement(
            groupId, refiner, topic, Map.of(memberId, List.of(0, 1, 2)), Map.of(memberId, DEFAULT_PROCESS_ID));

        refiner.prepareRefinedAssignment(Map.of(memberId, topic.targetAssignment(0, 1)));

        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result = context.streamsGroupHeartbeat(
            streamsGroupRefinementHeartbeat(groupId, memberId, DEFAULT_PROCESS_ID, topic, List.of(0, 1, 2)));

        // Reconciling towards an intermediate assignment that dropped an active task would leave input partitions
        // unprocessed, so the target assignment is used instead: the member keeps all three tasks, which leaves nothing
        // to reconcile and hence no epoch to bump. The assignment is echoed because owned tasks were reported.
        StreamsGroup group = context.groupMetadataManager.streamsGroup(groupId);
        assertEquals(10, group.groupEpoch());
        assertEquals(topic.responseTasks(0, 1, 2), result.response().data().activeTasks());
        assertEquals(List.of(), result.response().data().standbyTasks());
        assertEquals(List.of(), result.response().data().warmupTasks());
        assertEquals(
            mkTasksTupleWithCommonEpoch(TaskRole.ACTIVE, 10, topic.tasks(0, 1, 2)),
            group.getMemberOrThrow(memberId).assignedTasks()
        );
        assertEquals(
            Map.of(memberId, targetAssignment),
            group.refinedAssignment(group.assignmentEpoch(), group.targetAssignment())
        );
    }

    @Test
    public void testStreamsGroupGivesAFencedMemberNoTasksWhenItRejoinsBeforeTheNextAssignment() {
        String groupId = "fooup";
        String memberA = Uuid.randomUuid().toString();
        String memberB = Uuid.randomUuid().toString();
        StreamsTopicFixture topic = streamsTopicFixture("subtopology1", "foo", 2);

        // The assignment interval outlasts the session timeout, so the target assignment is not computed again between
        // fencing memberA and memberA rejoining.
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroupTaskAssignors(List.of(new MockTaskAssignor("sticky")))
            .withMetadataImage(topic.metadataImage())
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, false)
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_MAX_ASSIGNMENT_INTERVAL_MS_CONFIG, 120_000)
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_ASSIGNMENT_INTERVAL_MS_CONFIG, 120_000)
            .withStreamsGroup(settledStreamsGroup(
                groupId,
                topic,
                Map.of(memberA, List.of(0), memberB, List.of(1)),
                Map.of(memberA, "process-a", memberB, "process-b")
            ).withTargetAssignmentTimestamp(1000L))
            .build();
        StreamsGroup group = context.groupMetadataManager.streamsGroup(groupId);

        context.streamsGroupHeartbeat(
            streamsGroupRefinementHeartbeat(groupId, memberA, "process-a", topic, List.of(0)));
        context.streamsGroupHeartbeat(
            streamsGroupRefinementHeartbeat(groupId, memberB, "process-b", topic, List.of(1)));

        // memberB keeps heartbeating, memberA's session times out.
        context.sleep(30_000);
        context.streamsGroupHeartbeat(
            streamsGroupRefinementHeartbeat(groupId, memberB, "process-b", topic, List.of(1)));
        context.sleep(15_001);
        assertFalse(group.hasMember(memberA));
        assertEquals(11, group.groupEpoch());
        assertEquals(10, group.assignmentEpoch());

        // memberA rejoins with its previous member ID while the target assignment of epoch 10 is still the current one,
        // which no longer has an entry for memberA.
        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result = context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberA)
                .setMemberEpoch(0)
                .setProcessId("process-a")
                .setRebalanceTimeoutMs(1500)
                .setTopology(topic.topology())
                .setActiveTasks(List.of())
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of()));

        assertEquals(10, group.assignmentEpoch());
        assertEquals(List.of(), result.response().data().activeTasks());
        assertEquals(TasksTupleWithEpochs.EMPTY, group.getMemberOrThrow(memberA).assignedTasks());
    }

    @Test
    public void testStreamsGroupStagesAMigrationBehindAWarmupTask() {
        String groupId = "fooup";
        String memberA = Uuid.randomUuid().toString();
        String memberB = Uuid.randomUuid().toString();
        GroupMetadataManagerTestContext context = streamsGroupContextMovingTask2ToMemberB(
            groupId, 10, memberA, memberB, 10, TasksTupleWithEpochs.EMPTY);
        StreamsGroup group = context.groupMetadataManager.streamsGroup(groupId);

        // The coordinator has not heard from memberA since it loaded the group, so it does not plant a warm-up task
        // yet: it could not tell which destination is the best one to warm up.
        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result =
            context.streamsGroupHeartbeat(heartbeatOfIdleMemberB(groupId, memberB, 10));
        assertEquals(10, group.groupEpoch());
        assertEquals(List.of(), result.response().data().warmupTasks());

        // Once every member has been heard from, memberB is handed a warm-up task rather than the active one: 0_2
        // keeps running on memberA until the warm-up has caught up. The warm-up task is a refinement step of its own,
        // so memberA's heartbeat bumps the epoch.
        context.streamsGroupHeartbeat(heartbeatOfMemberA(groupId, memberA, 10));
        assertEquals(11, group.groupEpoch());
        result = context.streamsGroupHeartbeat(heartbeatOfIdleMemberB(groupId, memberB, 10));
        assertEquals(mkResponseTasks("subtopology1", 2), result.response().data().warmupTasks());
        assertEquals(List.of(), result.response().data().activeTasks());
        assertEquals(
            mkTasksTuple(TaskRole.WARMUP, TaskAssignmentTestUtil.mkTasks("subtopology1", 2)),
            group.refinedAssignment(group.assignmentEpoch(), group.targetAssignment()).get(memberB)
        );
        assertEquals(
            mkTasksTuple(TaskRole.ACTIVE, TaskAssignmentTestUtil.mkTasks("subtopology1", 0, 1, 2)),
            group.refinedAssignment(group.assignmentEpoch(), group.targetAssignment()).get(memberA)
        );
    }

    @Test
    public void testStreamsGroupJoiningMemberGetsWarmupForMovedStatefulTask() {
        String groupId = "fooup";
        String memberA = Uuid.randomUuid().toString();
        String memberB = Uuid.randomUuid().toString();
        String subtopology1 = "subtopology1";
        String fooTopicName = "foo";
        String changelogTopicName = "changelog";
        // Only a task with a changelog can be warmed up, so the subtopology has to be stateful for the refiner to
        // hold anything back.
        Topology topology = new Topology().setSubtopologies(List.of(
            new Subtopology()
                .setSubtopologyId(subtopology1)
                .setSourceTopics(List.of(fooTopicName))
                .setStateChangelogTopics(List.of(new TopicInfo().setName(changelogTopicName)))
        ));
        CoordinatorMetadataImage metadataImage = new MetadataImageBuilder()
            .addTopic(Uuid.randomUuid(), fooTopicName, 3)
            .addTopic(Uuid.randomUuid(), changelogTopicName, 3)
            .buildCoordinatorMetadataImage();

        // memberA runs all three tasks. The target assignment computed when memberB joins moves 0_2 to memberB. The
        // assignor is not offloaded, so that target assignment is computed and refined in the joining heartbeat.
        MockTaskAssignor assignor = new MockTaskAssignor("sticky");
        assignor.prepareGroupAssignment(Map.of(
            memberA, mkTasksTuple(TaskRole.ACTIVE, TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1)),
            memberB, mkTasksTuple(TaskRole.ACTIVE, TaskAssignmentTestUtil.mkTasks(subtopology1, 2))
        ));
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroupTaskAssignors(List.of(assignor))
            .withStreamsGroupAssignmentRefiner(new AssignmentRefinerImpl())
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, false)
            .withMetadataImage(metadataImage)
            .withStreamsGroup(new StreamsGroupBuilder(groupId, 10)
                .withMember(streamsGroupMemberBuilderWithDefaults(memberA)
                    .setMemberEpoch(10)
                    .setPreviousMemberEpoch(10)
                    .setProcessId(DEFAULT_PROCESS_ID)
                    .setAssignedTasks(mkTasksTupleWithCommonEpoch(TaskRole.ACTIVE, 10,
                        TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1, 2)))
                    .build())
                .withTargetAssignment(memberA, mkTasksTuple(TaskRole.ACTIVE,
                    TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1, 2)))
                .withTopology(StreamsTopology.fromHeartbeatRequest(topology))
                .withTargetAssignmentEpoch(10)
                .withMetadataHash(computeGroupHash(Map.of(
                    fooTopicName, computeTopicHash(fooTopicName, metadataImage),
                    changelogTopicName, computeTopicHash(changelogTopicName, metadataImage)
                )))
                .withValidatedTopologyEpoch(0)
                .withLastAssignmentConfigs(AssignmentConfigsImpl.DEFAULT))
            .build();
        // A warm-up task is only planted once the coordinator has heard from every member since it loaded the group.
        context.streamsGroupHeartbeat(heartbeatOfMemberA(groupId, memberA, 10));

        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result =
            context.streamsGroupHeartbeat(heartbeatOfIdleMemberB(groupId, memberB, 0).setTopology(topology));

        // The refiner has to see memberB, which the new target assignment is keyed by. memberB is then handed a
        // warm-up task for 0_2, which keeps running on memberA until the warm-up has caught up.
        StreamsGroup group = context.groupMetadataManager.streamsGroup(groupId);
        assertEquals(mkResponseTasks(subtopology1, 2), result.response().data().warmupTasks());
        assertEquals(List.of(), result.response().data().activeTasks());
        assertEquals(
            Map.of(
                memberA, mkTasksTuple(TaskRole.ACTIVE, TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1, 2)),
                memberB, mkTasksTuple(TaskRole.WARMUP, TaskAssignmentTestUtil.mkTasks(subtopology1, 2))
            ),
            group.refinedAssignment(group.assignmentEpoch(), group.targetAssignment())
        );
    }

    @Test
    public void testStreamsGroupJoiningStandbyHolderOfBorrowedTaskIsHeldBack() {
        String groupId = "fooup";
        String memberA = Uuid.randomUuid().toString();
        String memberB = Uuid.randomUuid().toString();
        String memberC = Uuid.randomUuid().toString();
        String subtopology1 = "subtopology1";
        String fooTopicName = "foo";
        String changelogTopicName = "changelog";
        Topology topology = new Topology().setSubtopologies(List.of(
            new Subtopology()
                .setSubtopologyId(subtopology1)
                .setSourceTopics(List.of(fooTopicName))
                .setStateChangelogTopics(List.of(new TopicInfo().setName(changelogTopicName)))
        ));
        CoordinatorMetadataImage metadataImage = new MetadataImageBuilder()
            .addTopic(Uuid.randomUuid(), fooTopicName, 1)
            .addTopic(Uuid.randomUuid(), changelogTopicName, 1)
            .buildCoordinatorMetadataImage();

        // memberA runs 0_0 and memberB holds its only standby. The target assignment computed when memberC joins
        // moves the active task to memberB and the standby to memberC. The assignor is not offloaded, so that target
        // assignment is computed and refined in the joining heartbeat.
        MockTaskAssignor assignor = new MockTaskAssignor("sticky");
        assignor.prepareGroupAssignment(Map.of(
            memberA, TasksTuple.EMPTY,
            memberB, mkTasksTuple(TaskRole.ACTIVE, TaskAssignmentTestUtil.mkTasks(subtopology1, 0)),
            memberC, mkTasksTuple(TaskRole.STANDBY, TaskAssignmentTestUtil.mkTasks(subtopology1, 0))
        ));
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroupTaskAssignors(List.of(assignor))
            .withStreamsGroupAssignmentRefiner(new AssignmentRefinerImpl())
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, false)
            .withMetadataImage(metadataImage)
            .withConfig(GroupCoordinatorConfig.STREAMS_GROUP_NUM_STANDBY_REPLICAS_CONFIG, 1)
            .withStreamsGroup(new StreamsGroupBuilder(groupId, 10)
                .withMember(streamsGroupMemberBuilderWithDefaults(memberA)
                    .setMemberEpoch(10)
                    .setPreviousMemberEpoch(10)
                    .setProcessId(DEFAULT_PROCESS_ID)
                    .setAssignedTasks(mkTasksTupleWithCommonEpoch(TaskRole.ACTIVE, 10,
                        TaskAssignmentTestUtil.mkTasks(subtopology1, 0)))
                    .build())
                .withMember(streamsGroupMemberBuilderWithDefaults(memberB)
                    .setMemberEpoch(10)
                    .setPreviousMemberEpoch(10)
                    .setProcessId("process-b")
                    .setAssignedTasks(mkTasksTupleWithCommonEpoch(TaskRole.STANDBY, 10,
                        TaskAssignmentTestUtil.mkTasks(subtopology1, 0)))
                    .build())
                .withTargetAssignment(memberA, mkTasksTuple(TaskRole.ACTIVE,
                    TaskAssignmentTestUtil.mkTasks(subtopology1, 0)))
                .withTargetAssignment(memberB, mkTasksTuple(TaskRole.STANDBY,
                    TaskAssignmentTestUtil.mkTasks(subtopology1, 0)))
                .withTopology(StreamsTopology.fromHeartbeatRequest(topology))
                .withTargetAssignmentEpoch(10)
                .withMetadataHash(computeGroupHash(Map.of(
                    fooTopicName, computeTopicHash(fooTopicName, metadataImage),
                    changelogTopicName, computeTopicHash(changelogTopicName, metadataImage)
                )))
                .withValidatedTopologyEpoch(0)
                .withLastAssignmentConfigs(AssignmentConfigsImpl.DEFAULT.withNumStandbyReplicas(1)))
            .build();

        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result = context.streamsGroupHeartbeat(
            new StreamsGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberC)
                .setMemberEpoch(0)
                .setProcessId("process-c")
                .setRebalanceTimeoutMs(1500)
                .setTopology(topology)
                .setActiveTasks(List.of())
                .setStandbyTasks(List.of())
                .setWarmupTasks(List.of()));

        // 0_0 keeps running on memberA until memberB's standby has caught up and is promoted in place. Until then
        // that standby still counts as the task's one standby. The refiner has to see memberC to hold its standby
        // back, or the task runs two standbys.
        StreamsGroup group = context.groupMetadataManager.streamsGroup(groupId);
        assertEquals(List.of(), result.response().data().standbyTasks());
        assertEquals(
            Map.of(
                memberA, mkTasksTuple(TaskRole.ACTIVE, TaskAssignmentTestUtil.mkTasks(subtopology1, 0)),
                memberB, mkTasksTuple(TaskRole.STANDBY, TaskAssignmentTestUtil.mkTasks(subtopology1, 0)),
                memberC, TasksTuple.EMPTY
            ),
            group.refinedAssignment(group.assignmentEpoch(), group.targetAssignment())
        );
    }

    @Test
    public void testStreamsGroupIgnoresARefinedAssignmentThatMovesATaskToAMemberTheTargetAssignmentDoesNotHave() {
        String groupId = "fooup";
        String memberA = Uuid.randomUuid().toString();
        String subtopology1 = "subtopology1";
        String fooTopicName = "foo";
        Topology topology = new Topology().setSubtopologies(List.of(
            new Subtopology()
                .setSubtopologyId(subtopology1)
                .setSourceTopics(List.of(fooTopicName))
        ));
        CoordinatorMetadataImage metadataImage = new MetadataImageBuilder()
            .addTopic(Uuid.randomUuid(), fooTopicName, 3)
            .buildCoordinatorMetadataImage();

        // The refiner hands out every active task once, but moves 0_2 to a member that no client heartbeats for.
        AssignmentRefiner refiner = (members, targetAssignment, taskOffsets, heartbeatVersions, keepActiveTasks,
                                     subtopologies, numWarmupReplicas, acceptableRecoveryLag) -> Map.of(
            memberA, mkTasksTuple(TaskRole.ACTIVE, TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1)),
            "unknown-member", mkTasksTuple(TaskRole.ACTIVE, TaskAssignmentTestUtil.mkTasks(subtopology1, 2))
        );
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroupTaskAssignors(List.of(new MockTaskAssignor("sticky")))
            .withStreamsGroupAssignmentRefiner(refiner)
            .withMetadataImage(metadataImage)
            .withStreamsGroup(new StreamsGroupBuilder(groupId, 10)
                .withMember(streamsGroupMemberBuilderWithDefaults(memberA)
                    .setMemberEpoch(10)
                    .setPreviousMemberEpoch(10)
                    .setProcessId(DEFAULT_PROCESS_ID)
                    .setAssignedTasks(mkTasksTupleWithCommonEpoch(TaskRole.ACTIVE, 10,
                        TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1, 2)))
                    .build())
                .withTargetAssignment(memberA, mkTasksTuple(TaskRole.ACTIVE,
                    TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1, 2)))
                .withTopology(StreamsTopology.fromHeartbeatRequest(topology))
                .withTargetAssignmentEpoch(10)
                .withMetadataHash(computeGroupHash(Map.of(fooTopicName, computeTopicHash(fooTopicName, metadataImage))))
                .withValidatedTopologyEpoch(0)
                .withLastAssignmentConfigs(AssignmentConfigsImpl.DEFAULT))
            .build();

        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result =
            context.streamsGroupHeartbeat(heartbeatOfMemberA(groupId, memberA, 10));

        // The coordinator reconciles towards the target assignment instead, which leaves memberA's tasks in place, so
        // no refinement step starts.
        StreamsGroup group = context.groupMetadataManager.streamsGroup(groupId);
        assertEquals(10, group.groupEpoch());
        assertEquals(10, result.response().data().memberEpoch());
        assertEquals(mkResponseTasks(subtopology1, 0, 1, 2), result.response().data().activeTasks());
    }

    @Test
    public void testStreamsGroupGrantsATaskAtOnceToAVersion0MemberInsteadOfWarmingItUp() {
        String groupId = "fooup";
        String memberA = Uuid.randomUuid().toString();
        String memberB = Uuid.randomUuid().toString();
        GroupMetadataManagerTestContext context = streamsGroupContextMovingTask2ToMemberB(
            groupId, 10, memberA, memberB, 10, TasksTupleWithEpochs.EMPTY);
        StreamsGroup group = context.groupMetadataManager.streamsGroup(groupId);
        context.streamsGroupHeartbeat(heartbeatOfMemberA(groupId, memberA, 10));

        // memberB runs an older client that never reports its restore progress, so a warm-up task could not be
        // promoted. It gets the active task right away, which memberA is told to give up.
        CoordinatorResult<StreamsGroupHeartbeatResult, CoordinatorRecord> result =
            context.streamsGroupHeartbeat(heartbeatOfIdleMemberB(groupId, memberB, 10), (short) 0);

        assertEquals(11, group.groupEpoch());
        assertEquals(List.of(), result.response().data().warmupTasks());
        assertEquals(
            mkTasksTuple(TaskRole.ACTIVE, TaskAssignmentTestUtil.mkTasks("subtopology1", 2)),
            group.refinedAssignment(group.assignmentEpoch(), group.targetAssignment()).get(memberB)
        );
        assertEquals(
            mkTasksTuple(TaskRole.ACTIVE, TaskAssignmentTestUtil.mkTasks("subtopology1", 0, 1)),
            group.refinedAssignment(group.assignmentEpoch(), group.targetAssignment()).get(memberA)
        );
    }

    @Test
    public void testStreamsGroupDoesNotGrantATaskColdToAMemberOfUnknownVersion() {
        String groupId = "fooup";
        String memberA = Uuid.randomUuid().toString();
        String memberB = Uuid.randomUuid().toString();
        GroupMetadataManagerTestContext context = streamsGroupContextMovingTask2ToMemberB(
            groupId, 10, memberA, memberB, 10, TasksTupleWithEpochs.EMPTY);
        StreamsGroup group = context.groupMetadataManager.streamsGroup(groupId);

        // After a coordinator failover memberB could be running either version. memberA keeps the task rather than
        // handing it over cold, as it would to a member known to be on version 0.
        context.streamsGroupHeartbeat(heartbeatOfMemberA(groupId, memberA, 10));
        assertEquals(10, group.groupEpoch());
        assertEquals(Set.of(memberA), group.heartbeatVersions().keySet());
        assertEquals(
            mkTasksTupleWithCommonEpoch(TaskRole.ACTIVE, 10, TaskAssignmentTestUtil.mkTasks("subtopology1", 0, 1, 2)),
            group.getMemberOrThrow(memberA).assignedTasks()
        );
    }

    private StreamsGroupHeartbeatRequestData heartbeatOfIdleMemberB(String groupId, String memberB, int memberEpoch) {
        return new StreamsGroupHeartbeatRequestData()
            .setGroupId(groupId)
            .setMemberId(memberB)
            .setMemberEpoch(memberEpoch)
            .setProcessId("process-b")
            .setRebalanceTimeoutMs(1500)
            .setActiveTasks(List.of())
            .setStandbyTasks(List.of())
            .setWarmupTasks(List.of());
    }

    private StreamsGroupHeartbeatRequestData heartbeatOfMemberA(String groupId, String memberA, int memberEpoch) {
        return new StreamsGroupHeartbeatRequestData()
            .setGroupId(groupId)
            .setMemberId(memberA)
            .setMemberEpoch(memberEpoch)
            .setProcessId(DEFAULT_PROCESS_ID)
            .setRebalanceTimeoutMs(1500)
            .setActiveTasks(List.of(new StreamsGroupHeartbeatRequestData.TaskIds()
                .setSubtopologyId("subtopology1")
                .setPartitions(List.of(0, 1, 2))))
            .setStandbyTasks(List.of())
            .setWarmupTasks(List.of());
    }

    @Test
    public void testStreamsGroupStopsStagingOnceTheWarmupTaskIsCaughtUp() {
        String groupId = "fooup";
        String memberA = Uuid.randomUuid().toString();
        String memberB = Uuid.randomUuid().toString();
        String subtopology1 = "subtopology1";
        GroupMetadataManagerTestContext context = streamsGroupContextMovingTask2ToMemberB(
            groupId, 11, memberA, memberB, 11,
            mkTasksTupleWithCommonEpoch(TaskRole.WARMUP, 11, TaskAssignmentTestUtil.mkTasks(subtopology1, 2)));
        context.streamsGroupHeartbeat(heartbeatOfMemberA(groupId, memberA, 11));

        // While the warm-up task is still far behind, the migration stays staged: memberA keeps running 0_2 and
        // memberB keeps warming it.
        context.streamsGroupHeartbeat(
            warmupProgressHeartbeat(groupId, memberB, subtopology1, 0L, 100_000L));

        StreamsGroup group = context.groupMetadataManager.streamsGroup(groupId);
        assertEquals(11, group.groupEpoch());
        assertEquals(
            Map.of(
                memberA, mkTasksTuple(TaskRole.ACTIVE, TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1, 2)),
                memberB, mkTasksTuple(TaskRole.WARMUP, TaskAssignmentTestUtil.mkTasks(subtopology1, 2))
            ),
            group.refinedAssignment(group.assignmentEpoch(), group.targetAssignment())
        );

        // Once it reports the task restored to within `acceptable.recovery.lag`, nothing is held back any more: the
        // intermediate assignment is the target assignment, so 0_2 moves to memberB as memberA releases it.
        context.streamsGroupHeartbeat(
            warmupProgressHeartbeat(groupId, memberB, subtopology1, 1000L, 1050L));

        assertEquals(12, group.groupEpoch());
        assertEquals(
            Map.of(
                memberA, mkTasksTuple(TaskRole.ACTIVE, TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1)),
                memberB, mkTasksTuple(TaskRole.ACTIVE, TaskAssignmentTestUtil.mkTasks(subtopology1, 2))
            ),
            group.refinedAssignment(group.assignmentEpoch(), group.targetAssignment())
        );
    }

    @Test
    public void testStreamsGroupMovesACaughtUpWarmupTaskInANewEpochBeforeEveryMemberHasHeartbeated() {
        String groupId = "fooup";
        String memberA = Uuid.randomUuid().toString();
        String memberB = Uuid.randomUuid().toString();
        String subtopology1 = "subtopology1";
        GroupMetadataManagerTestContext context = streamsGroupContextMovingTask2ToMemberB(
            groupId, 11, memberA, memberB, 11,
            mkTasksTupleWithCommonEpoch(TaskRole.WARMUP, 11, TaskAssignmentTestUtil.mkTasks(subtopology1, 2)));
        context.groupMetadataManager.onLoaded();
        StreamsGroup group = context.groupMetadataManager.streamsGroup(groupId);

        // memberA has not heartbeated since the coordinator loaded the settled group. The move of 0_2 to memberB is a
        // refinement step of its own, which memberA reconciles to as well, so it does not have to wait for memberA.
        context.streamsGroupHeartbeat(warmupProgressHeartbeat(groupId, memberB, subtopology1, 1000L, 1050L));
        assertEquals(12, group.groupEpoch());
        assertEquals(
            mkTasksTuple(TaskRole.ACTIVE, TaskAssignmentTestUtil.mkTasks(subtopology1, 2)),
            group.refinedAssignment(group.assignmentEpoch(), group.targetAssignment()).get(memberB)
        );
    }

    @Test
    public void testStreamsGroupDoesNotGrantATaskAgainstAnOwnerThatHasReconciledBeforeTheCoordinatorFailedOver() {
        String groupId = "fooup";
        String memberA = Uuid.randomUuid().toString();
        String memberB = Uuid.randomUuid().toString();
        String subtopology1 = "subtopology1";
        // The group is in the middle of a refinement step when the coordinator loads it: memberA has already
        // reconciled to epoch 12, which kept 0_2 with it, while memberB, which holds the warm-up task for 0_2, has not.
        GroupMetadataManagerTestContext context = streamsGroupContextMovingTask2ToMemberB(
            groupId, 12, memberA, memberB, 11,
            mkTasksTupleWithCommonEpoch(TaskRole.WARMUP, 11, TaskAssignmentTestUtil.mkTasks(subtopology1, 2)));
        context.groupMetadataManager.onLoaded();
        StreamsGroup group = context.groupMetadataManager.streamsGroup(groupId);

        // memberB is the first to heartbeat after the load, and reports its warm-up task caught up. Within epoch 12
        // memberA is not told anything new, so a grant to memberB would leave it waiting for 0_2 forever. memberB
        // keeps the warm-up task instead and reconciles to epoch 12.
        context.streamsGroupHeartbeat(warmupProgressHeartbeat(groupId, memberB, subtopology1, 1000L, 1050L));

        assertEquals(12, group.groupEpoch());
        assertEquals(
            org.apache.kafka.coordinator.group.streams.MemberState.STABLE,
            group.getMemberOrThrow(memberB).state()
        );
        assertEquals(12, group.getMemberOrThrow(memberB).memberEpoch());
        assertEquals(
            mkTasksTupleWithCommonEpoch(TaskRole.WARMUP, 11, TaskAssignmentTestUtil.mkTasks(subtopology1, 2)),
            group.getMemberOrThrow(memberB).assignedTasks()
        );
        assertEquals(
            mkTasksTuple(TaskRole.ACTIVE, TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1, 2)),
            group.refinedAssignment(12, group.targetAssignment()).get(memberA)
        );
    }

    @Test
    public void testStreamsGroupDoesNotWarmUpAVersion0MemberWhenDerivingAnEpochFromBeforeTheLoadAgain() {
        String groupId = "fooup";
        String memberA = Uuid.randomUuid().toString();
        String memberB = Uuid.randomUuid().toString();
        // The group is in the middle of a refinement step when the coordinator loads it: memberA has already
        // reconciled to epoch 12, which keeps 0_2 with it, while memberB, which runs an older client, has not.
        GroupMetadataManagerTestContext context = streamsGroupContextMovingTask2ToMemberB(
            groupId, 12, memberA, memberB, 11, TasksTupleWithEpochs.EMPTY);
        context.groupMetadataManager.onLoaded();
        context.commit();
        StreamsGroup group = context.groupMetadataManager.streamsGroup(groupId);

        // Both members heartbeat, then the writes fail. The rollback drops the intermediate assignment of epoch 12, but
        // the coordinator still remembers the heartbeat versions, so every member counts as heard from.
        context.streamsGroupHeartbeat(heartbeatOfMemberA(groupId, memberA, 12));
        context.streamsGroupHeartbeat(heartbeatOfIdleMemberB(groupId, memberB, 11), (short) 0);
        context.rollback();

        // The coordinator derives the intermediate assignment of epoch 12 again. 0_2 stays with memberA, and memberB
        // gets no warm-up task, since it never reports its restore progress.
        context.streamsGroupHeartbeat(heartbeatOfMemberA(groupId, memberA, 12));

        assertEquals(12, group.groupEpoch());
        assertEquals(
            mkTasksTuple(TaskRole.ACTIVE, TaskAssignmentTestUtil.mkTasks("subtopology1", 0, 1, 2)),
            group.refinedAssignment(12, group.targetAssignment()).get(memberA)
        );
        assertEquals(TasksTuple.EMPTY, group.refinedAssignment(12, group.targetAssignment()).get(memberB));
    }

    /**
     * A streams group with one stateful subtopology of three tasks, handled by the real {@link AssignmentRefinerImpl},
     * whose target assignment moves 0_2 from memberA to memberB, on another process. memberA holds all three tasks as
     * active tasks at the group epoch, and memberB holds the given tasks at the given member epoch. None of the
     * members has heartbeated since the coordinator loaded the group.
     */
    private GroupMetadataManagerTestContext streamsGroupContextMovingTask2ToMemberB(
        String groupId,
        int groupEpoch,
        String memberA,
        String memberB,
        int memberEpochOfMemberB,
        TasksTupleWithEpochs tasksOfMemberB
    ) {
        String subtopology1 = "subtopology1";
        String fooTopicName = "foo";
        String changelogTopicName = "changelog";
        // Only a task with a changelog can be warmed up, so the subtopology has to be stateful for the refiner to
        // hold anything back.
        Topology topology = new Topology().setSubtopologies(List.of(
            new Subtopology()
                .setSubtopologyId(subtopology1)
                .setSourceTopics(List.of(fooTopicName))
                .setStateChangelogTopics(List.of(new TopicInfo().setName(changelogTopicName)))
        ));

        // The changelog has to exist, or the topology never becomes ready and the refiner is not consulted at all.
        CoordinatorMetadataImage metadataImage = new MetadataImageBuilder()
            .addTopic(Uuid.randomUuid(), fooTopicName, 3)
            .addTopic(Uuid.randomUuid(), changelogTopicName, 3)
            .buildCoordinatorMetadataImage();
        long metadataHash = computeGroupHash(Map.of(
            fooTopicName, computeTopicHash(fooTopicName, metadataImage),
            changelogTopicName, computeTopicHash(changelogTopicName, metadataImage)
        ));

        return new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroupTaskAssignors(List.of(new MockTaskAssignor("sticky")))
            .withStreamsGroupAssignmentRefiner(new AssignmentRefinerImpl())
            .withMetadataImage(metadataImage)
            .withStreamsGroup(new StreamsGroupBuilder(groupId, groupEpoch)
                .withMember(streamsGroupMemberBuilderWithDefaults(memberA)
                    .setMemberEpoch(groupEpoch)
                    .setPreviousMemberEpoch(groupEpoch)
                    .setProcessId(DEFAULT_PROCESS_ID)
                    .setAssignedTasks(mkTasksTupleWithCommonEpoch(TaskRole.ACTIVE, groupEpoch,
                        TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1, 2)))
                    .build())
                .withMember(streamsGroupMemberBuilderWithDefaults(memberB)
                    .setMemberEpoch(memberEpochOfMemberB)
                    .setPreviousMemberEpoch(memberEpochOfMemberB)
                    .setProcessId("process-b")
                    .setAssignedTasks(tasksOfMemberB)
                    .build())
                .withTargetAssignment(memberA, mkTasksTuple(TaskRole.ACTIVE,
                    TaskAssignmentTestUtil.mkTasks(subtopology1, 0, 1)))
                .withTargetAssignment(memberB, mkTasksTuple(TaskRole.ACTIVE,
                    TaskAssignmentTestUtil.mkTasks(subtopology1, 2)))
                .withTopology(StreamsTopology.fromHeartbeatRequest(topology))
                .withTargetAssignmentEpoch(groupEpoch)
                .withMetadataHash(metadataHash)
                .withValidatedTopologyEpoch(0)
                .withLastAssignmentConfigs(AssignmentConfigsImpl.DEFAULT))
            .build();
    }

    /**
     * A heartbeat from a member that owns a warm-up task of the given task and reports how far it has restored it.
     */
    private StreamsGroupHeartbeatRequestData warmupProgressHeartbeat(
        String groupId,
        String memberId,
        String subtopologyId,
        long offset,
        long endOffset
    ) {
        return new StreamsGroupHeartbeatRequestData()
            .setGroupId(groupId)
            .setMemberId(memberId)
            .setMemberEpoch(11)
            .setProcessId("process-b")
            .setRebalanceTimeoutMs(1500)
            .setActiveTasks(List.of())
            .setStandbyTasks(List.of())
            .setWarmupTasks(List.of(new StreamsGroupHeartbeatRequestData.TaskIds()
                .setSubtopologyId(subtopologyId)
                .setPartitions(List.of(2))))
            .setTaskOffsets(List.of(new StreamsGroupHeartbeatRequestData.TaskOffset()
                .setSubtopologyId(subtopologyId)
                .setPartition(2)
                .setOffset(offset)))
            .setTaskEndOffsets(List.of(new StreamsGroupHeartbeatRequestData.TaskOffset()
                .setSubtopologyId(subtopologyId)
                .setPartition(2)
                .setOffset(endOffset)));
    }

    /**
     * A streams group that is settled at epoch 10 -- every member reconciled to its target assignment -- which is the
     * state a refinement step is derived from.
     */
    private GroupMetadataManagerTestContext streamsGroupContextForRefinement(
        String groupId,
        MockAssignmentRefiner refiner,
        StreamsTopicFixture topic,
        Map<String, List<Integer>> activeTasksByMemberId,
        Map<String, String> processIdByMemberId
    ) {
        return new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroupTaskAssignors(List.of(new MockTaskAssignor("sticky")))
            .withStreamsGroupAssignmentRefiner(refiner)
            .withMetadataImage(topic.metadataImage())
            .withStreamsGroup(settledStreamsGroup(groupId, topic, activeTasksByMemberId, processIdByMemberId))
            .build();
    }

    /**
     * A streams group that is settled at epoch 10: every member reconciled to its target assignment.
     */
    private StreamsGroupBuilder settledStreamsGroup(
        String groupId,
        StreamsTopicFixture topic,
        Map<String, List<Integer>> activeTasksByMemberId,
        Map<String, String> processIdByMemberId
    ) {
        StreamsGroupBuilder groupBuilder = new StreamsGroupBuilder(groupId, 10)
            .withTopology(StreamsTopology.fromHeartbeatRequest(topic.topology()))
            .withTargetAssignmentEpoch(10)
            .withMetadataHash(topic.metadataHash())
            .withValidatedTopologyEpoch(0)
            .withLastAssignmentConfigs(AssignmentConfigsImpl.DEFAULT);
        activeTasksByMemberId.forEach((memberId, partitions) -> {
            Integer[] activeTasks = partitions.toArray(Integer[]::new);
            groupBuilder
                .withMember(streamsGroupMemberBuilderWithDefaults(memberId)
                    .setMemberEpoch(10)
                    .setPreviousMemberEpoch(10)
                    .setProcessId(processIdByMemberId.get(memberId))
                    .setAssignedTasks(topic.assignedTasks(10, activeTasks))
                    .build())
                .withTargetAssignment(memberId, topic.targetAssignment(activeTasks));
        });
        return groupBuilder;
    }

    private StreamsGroupHeartbeatRequestData streamsGroupRefinementHeartbeat(
        String groupId,
        String memberId,
        String processId,
        StreamsTopicFixture topic,
        List<Integer> ownedActiveTasks
    ) {
        return new StreamsGroupHeartbeatRequestData()
            .setGroupId(groupId)
            .setMemberId(memberId)
            .setMemberEpoch(10)
            .setProcessId(processId)
            .setRebalanceTimeoutMs(1500)
            .setActiveTasks(ownedActiveTasks.isEmpty() ? List.of() : topic.requestTasks(ownedActiveTasks))
            .setStandbyTasks(List.of())
            .setWarmupTasks(List.of());
    }

    @Test
    public void testStreamsGroupMetadataReplayRoundTripsTopologyDescriptionEpochs() {
        // KIP-1331: replay must read storedDescriptionTopologyEpoch and failedDescriptionTopologyEpoch from the record
        // and apply them to the in-memory streams group.
        String groupId = "streams-group";
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder().build();

        // Initial replay sets both epochs.
        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupMetadataRecord(
            groupId, 1, 0L, -1, AssignmentConfigsImpl.DEFAULT, 7, 5));

        StreamsGroup group = context.groupMetadataManager.getStreamsGroupOrThrow(groupId);
        assertEquals(7, group.storedDescriptionTopologyEpoch());
        assertEquals(5, group.failedDescriptionTopologyEpoch());

        // A subsequent replay carrying defaults (-1, -1) overwrites — the latest record wins.
        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupMetadataRecord(
            groupId, 2, 0L, -1, AssignmentConfigsImpl.DEFAULT, -1, -1));
        assertEquals(-1, group.storedDescriptionTopologyEpoch());
        assertEquals(-1, group.failedDescriptionTopologyEpoch());
    }

    @Test
    public void testReplayStreamsGroupMemberMetadata() {
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .build();

        StreamsGroupMember member = new StreamsGroupMember.Builder("member")
            .setClientId("clientid")
            .setClientHost("clienthost")
            .setRackId("rackid")
            .setInstanceId("instanceid")
            .setRebalanceTimeoutMs(1000)
            .setTopologyEpoch(10)
            .setProcessId("processid")
            .setUserEndpoint(new Endpoint().setHost("localhost").setPort(9999))
            .setClientTags(Map.of("key", "value"))
            .build();

        // The group and the member are created if they do not exist.
        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupMemberRecord("foo", member));
        assertEquals(member, context.groupMetadataManager.streamsGroup("foo").getMemberOrThrow("member"));
    }

    @Test
    public void testReplayStreamsGroupMemberMetadataWithSimpleClassicGroup() {
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .build();

        // A simple classic group is created when replaying offset commits without a group.
        // This simulates the scenario where offset commit records are replayed before streams
        // group records after log compaction has cleaned up the group metadata tombstone.
        context.groupMetadataManager.getOrMaybeCreateClassicGroup("foo", true);

        StreamsGroupMember member = new StreamsGroupMember.Builder("member")
            .setClientId("clientid")
            .setClientHost("clienthost")
            .setRackId("rackid")
            .setInstanceId("instanceid")
            .setRebalanceTimeoutMs(1000)
            .setTopologyEpoch(10)
            .setProcessId("processid")
            .setUserEndpoint(new Endpoint().setHost("localhost").setPort(9999))
            .setClientTags(Map.of("key", "value"))
            .build();

        // The simple classic group should be replaced by a streams group.
        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupMemberRecord("foo", member));
        assertEquals(member, context.groupMetadataManager.streamsGroup("foo").getMemberOrThrow("member"));
    }

    @Test
    public void testReplayStreamsGroupMemberMetadataTombstone() {
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .build();

        // The group still exists but the member is already gone. Replaying the
        // StreamsGroupMemberMetadata tombstone should be a no-op.
        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupMetadataRecord("foo", 10, 0, 0, AssignmentConfigsImpl.DEFAULT, -1, -1));
        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupMemberTombstoneRecord("foo", "m1"));
        assertThrows(UnknownMemberIdException.class, () -> context.groupMetadataManager.streamsGroup("foo").getMemberOrThrow("m1"));

        // The group may not exist at all. Replaying the StreamsGroupMemberMetadata tombstone
        // should be a no-op.
        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupMemberTombstoneRecord("bar", "m1"));
        assertThrows(GroupIdNotFoundException.class, () -> context.groupMetadataManager.streamsGroup("bar"));
    }

    @Test
    public void testReplayStreamsGroupMemberMetadataTombstoneWithMissingSiblingTombstones() {
        final TasksTuple tasks =
            new TasksTuple(
                TaskAssignmentTestUtil.mkTasksPerSubtopology(
                    TaskAssignmentTestUtil.mkTasks("subtopology-1", 0, 1, 2)),
                TaskAssignmentTestUtil.mkTasksPerSubtopology(
                    TaskAssignmentTestUtil.mkTasks("subtopology-1", 3, 4, 5)),
                TaskAssignmentTestUtil.mkTasksPerSubtopology(
                    TaskAssignmentTestUtil.mkTasks("subtopology-1", 6, 7, 8))
            );
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroup(
                new StreamsGroupBuilder("foo", 10)
                    .withMember(streamsGroupMemberBuilderWithDefaults("m1").build())
                    .withTargetAssignment("m1", tasks)
            )
            .build();

        // The member is still in the group with a live member epoch and a target assignment,
        // i.e. the StreamsGroupCurrentMemberAssignment and StreamsGroupTargetAssignmentMember
        // tombstones have not been seen. This can happen when the coordinator loads while
        // compaction removed them. The member tombstone is authoritative and removes the member.
        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupMemberTombstoneRecord("foo", "m1"));

        assertFalse(context.groupMetadataManager.streamsGroup("foo").hasMember("m1"));
        assertEquals(Map.of(), context.groupMetadataManager.streamsGroup("foo").targetAssignment());
    }

    @Test
    public void testReplayStreamsGroupMemberMetadataTombstoneWithoutCurrentMemberAssignment() {
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .build();

        // Only the StreamsGroupMemberMetadata record of the member is replayed, so the member
        // has no member epoch.
        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupMemberRecord(
            "foo",
            streamsGroupMemberBuilderWithDefaults("m1").build()
        ));

        // The member tombstone is authoritative and removes the member.
        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupMemberTombstoneRecord("foo", "m1"));
        assertEquals(Map.of(), context.groupMetadataManager.streamsGroup("foo").members());
    }

    @Test
    public void testReplayStreamsGroupMetadata() {
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .build();

        // The group is created if it does not exist.
        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupMetadataRecord("foo", 10, 0, 0, AssignmentConfigsImpl.DEFAULT, -1, -1));
        assertEquals(10, context.groupMetadataManager.streamsGroup("foo").groupEpoch());
    }

    @Test
    public void testReplayStreamsGroupMetadataTombstone() {
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .build();

        // The group may not exist at all. Replaying the StreamsGroupMetadata tombstone
        // should be a no-op.
        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupEpochTombstoneRecord("foo"));
        assertThrows(GroupIdNotFoundException.class, () -> context.groupMetadataManager.streamsGroup("foo"));
    }

    @Test
    public void testReplayStreamsGroupMetadataTombstoneWithMissingSiblingTombstones() {
        final TasksTuple tasks =
            new TasksTuple(
                TaskAssignmentTestUtil.mkTasksPerSubtopology(
                    TaskAssignmentTestUtil.mkTasks("subtopology-1", 0, 1, 2)),
                TaskAssignmentTestUtil.mkTasksPerSubtopology(
                    TaskAssignmentTestUtil.mkTasks("subtopology-1", 3, 4, 5)),
                TaskAssignmentTestUtil.mkTasksPerSubtopology(
                    TaskAssignmentTestUtil.mkTasks("subtopology-1", 6, 7, 8))
            );
        final StreamsTopology topology = StreamsTopology.fromRecord(new StreamsGroupTopologyValue()
            .setEpoch(0)
            .setSubtopologies(List.of(new StreamsGroupTopologyValue.Subtopology()
                .setSubtopologyId("subtopology-1")
                .setSourceTopics(List.of("bar")))));
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroup(
                new StreamsGroupBuilder("foo", 10)
                    .withTargetAssignmentEpoch(10)
                    .withMember(streamsGroupMemberBuilderWithDefaults("m1").build())
                    .withTargetAssignment("m1", tasks)
                    .withTopology(topology)
            )
            .build();
        assertEquals(Set.of("foo"), context.groupMetadataManager.groupsSubscribedToTopic("bar"));

        // The group still has a member, a target assignment epoch and a topology, i.e. the member,
        // StreamsGroupTargetAssignmentMetadata and StreamsGroupTopology tombstones have not been
        // seen. This can happen when the coordinator loads while compaction removed them. The group
        // tombstone is authoritative and removes the group along with its topic subscriptions.
        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupEpochTombstoneRecord("foo"));

        assertThrows(GroupIdNotFoundException.class, () -> context.groupMetadataManager.streamsGroup("foo"));
        assertEquals(Set.of(), context.groupMetadataManager.groupsSubscribedToTopic("bar"));
    }

    @Test
    public void testReplayStreamsGroupEpochTombstoneUnsubscribesTopologyTopics() {
        String subtopologyId = "subtopology-1";
        StreamsTopology topology = new StreamsTopology(1, Map.of(subtopologyId,
            new StreamsGroupTopologyValue.Subtopology()
                .setSubtopologyId(subtopologyId)
                .setSourceTopics(List.of("bar"))));
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroup(new StreamsGroupBuilder("foo", 10).withTopology(topology))
            .build();

        assertEquals(Set.of("foo"), context.groupMetadataManager.groupsSubscribedToTopic("bar"));

        // The topology tombstone must be written before the group epoch tombstone: once the group
        // is gone, replaying the topology tombstone can no longer unsubscribe the group.
        List<CoordinatorRecord> records = new ArrayList<>();
        context.groupMetadataManager.streamsGroup("foo").createGroupTombstoneRecords(records);
        records.forEach(context::replay);

        assertThrows(GroupIdNotFoundException.class, () -> context.groupMetadataManager.streamsGroup("foo"));
        assertEquals(Set.of(), context.groupMetadataManager.groupsSubscribedToTopic("bar"));
    }

    @Test
    public void testReplayStreamsGroupTargetAssignmentMember() {
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .build();

        // The group is created if it does not exist.
        final TasksTuple tasks =
            new TasksTuple(
                TaskAssignmentTestUtil.mkTasksPerSubtopology(
                    TaskAssignmentTestUtil.mkTasks("subtopology-1", 0, 1, 2)),
                TaskAssignmentTestUtil.mkTasksPerSubtopology(
                    TaskAssignmentTestUtil.mkTasks("subtopology-1", 3, 4, 5)),
                TaskAssignmentTestUtil.mkTasksPerSubtopology(
                    TaskAssignmentTestUtil.mkTasks("subtopology-1", 6, 7, 8))
            );
        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentRecord("foo", "m1", tasks));
        assertEquals(tasks.activeTasks(), context.groupMetadataManager.streamsGroup("foo").targetAssignment("m1", Optional.empty()).activeTasks());
        assertEquals(tasks.standbyTasks(), context.groupMetadataManager.streamsGroup("foo").targetAssignment("m1", Optional.empty()).standbyTasks());
        assertEquals(tasks.warmupTasks(), context.groupMetadataManager.streamsGroup("foo").targetAssignment("m1", Optional.empty()).warmupTasks());
    }

    @Test
    public void testReplayStreamsGroupTargetAssignmentMemberTombstone() {
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .build();

        // The group may not exist at all. Replaying the StreamsGroupTargetAssignmentMember tombstone
        // should be a no-op.
        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentTombstoneRecord("foo", "m1"));
        assertThrows(GroupIdNotFoundException.class, () -> context.groupMetadataManager.streamsGroup("foo"));
    }

    @Test
    public void testReplayStreamsGroupTargetAssignmentMemberTombstoneExisting() {
        final TasksTuple tasks =
            new TasksTuple(
                TaskAssignmentTestUtil.mkTasksPerSubtopology(
                    TaskAssignmentTestUtil.mkTasks("subtopology-1", 0, 1, 2)),
                TaskAssignmentTestUtil.mkTasksPerSubtopology(
                    TaskAssignmentTestUtil.mkTasks("subtopology-1", 3, 4, 5)),
                TaskAssignmentTestUtil.mkTasksPerSubtopology(
                    TaskAssignmentTestUtil.mkTasks("subtopology-1", 6, 7, 8))
            );
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroup(new StreamsGroupBuilder("foo", 10).withTargetAssignment("m1", tasks))
            .build();

        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentTombstoneRecord("foo", "m1"));

        assertTrue(context.groupMetadataManager.streamsGroup("foo").targetAssignment("m1", Optional.empty()).isEmpty());
    }

    @Test
    public void testReplayStreamsGroupTargetAssignmentMetadata() {
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .build();

        // The group is created if it does not exist.
        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentMetadataRecord("foo", 10, 12345L));
        assertEquals(10, context.groupMetadataManager.streamsGroup("foo").assignmentEpoch());
        assertEquals(12345L, context.groupMetadataManager.streamsGroup("foo").assignmentTimestamp());
    }

    @Test
    public void testReplayStreamsGroupTargetAssignmentMetadataTombstone() {
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .build();

        // The group may not exist at all. Replaying the StreamsGroupTargetAssignmentMetadata tombstone
        // should be a no-op.
        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentMetadataTombstoneRecord("foo"));
        assertThrows(GroupIdNotFoundException.class, () -> context.groupMetadataManager.streamsGroup("foo"));
    }

    @Test
    public void testReplayStreamsGroupTargetAssignmentMetadataTombstoneExisting() {
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroup(
                new StreamsGroupBuilder("foo", 10)
                    .withTargetAssignmentEpoch(10)
                    .withTargetAssignmentTimestamp(12345L)
            )
            .build();

        assertEquals(10, context.groupMetadataManager.streamsGroup("foo").assignmentEpoch());
        assertEquals(12345L, context.groupMetadataManager.streamsGroup("foo").assignmentTimestamp());

        // Replay the tombstone. It should reset both the epoch and the timestamp.
        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentMetadataTombstoneRecord("foo"));
        assertEquals(-1, context.groupMetadataManager.streamsGroup("foo").assignmentEpoch());
        assertEquals(0L, context.groupMetadataManager.streamsGroup("foo").assignmentTimestamp());
    }

    @Test
    public void testReplayStreamsGroupTargetAssignmentMetadataTombstoneWithMissingSiblingTombstones() {
        final TasksTuple tasks =
            new TasksTuple(
                TaskAssignmentTestUtil.mkTasksPerSubtopology(
                    TaskAssignmentTestUtil.mkTasks("subtopology-1", 0, 1, 2)),
                TaskAssignmentTestUtil.mkTasksPerSubtopology(
                    TaskAssignmentTestUtil.mkTasks("subtopology-1", 3, 4, 5)),
                TaskAssignmentTestUtil.mkTasksPerSubtopology(
                    TaskAssignmentTestUtil.mkTasks("subtopology-1", 6, 7, 8))
            );

        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroup(
                new StreamsGroupBuilder("foo", 10)
                    .withTargetAssignmentEpoch(10)
                    .withTargetAssignmentTimestamp(12345L)
                    .withTargetAssignment("m1", tasks)
            )
            .build();

        // The target assignment still has a member, i.e. the StreamsGroupTargetAssignmentMember
        // tombstone has not been seen. This can happen when the coordinator loads while compaction
        // removed it. The metadata tombstone is authoritative: the target assignment is removed
        // along with the epoch.
        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentMetadataTombstoneRecord("foo"));

        assertEquals(-1, context.groupMetadataManager.streamsGroup("foo").assignmentEpoch());
        assertEquals(0L, context.groupMetadataManager.streamsGroup("foo").assignmentTimestamp());
        assertEquals(Map.of(), context.groupMetadataManager.streamsGroup("foo").targetAssignment());
    }

    @Test
    public void testReplayStreamsGroupCurrentMemberAssignment() {
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .build();

        StreamsGroupMember member = new StreamsGroupMember.Builder("member")
            .setMemberEpoch(10)
            .setPreviousMemberEpoch(9)
            .setState(org.apache.kafka.coordinator.group.streams.MemberState.UNRELEASED_TASKS)
            .setAssignedTasks(new TasksTupleWithEpochs(
                TaskAssignmentTestUtil.mkTasksPerSubtopologyWithCommonEpoch(10,
                    TaskAssignmentTestUtil.mkTasks("subtopology-1", 0, 1, 2)
                ),
                TaskAssignmentTestUtil.mkTasksPerSubtopology(TaskAssignmentTestUtil.mkTasks("subtopology-1", 3, 4, 5)),
                TaskAssignmentTestUtil.mkTasksPerSubtopology(TaskAssignmentTestUtil.mkTasks("subtopology-1", 6, 7, 8))
            ))
            .setTasksPendingRevocation(TasksTupleWithEpochs.EMPTY)
            .build();

        // The group and the member are created if they do not exist.
        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupCurrentAssignmentRecord("bar", member));
        assertEquals(member, context.groupMetadataManager.streamsGroup("bar").getMemberOrThrow("member"));
    }

    @Test
    public void testReplayStreamsGroupCurrentMemberAssignmentTombstone() {
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .build();

        // The group still exists, but the member is already gone. Replaying the
        // StreamsGroupCurrentMemberAssignment tombstone should be a no-op.
        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupMetadataRecord("foo", 10, 0, 0, AssignmentConfigsImpl.DEFAULT, -1, -1));
        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupCurrentAssignmentTombstoneRecord("foo", "m1"));
        assertThrows(UnknownMemberIdException.class, () -> context.groupMetadataManager.streamsGroup("foo").getMemberOrThrow("m1"));

        // The group may not exist at all. Replaying the StreamsGroupCurrentMemberAssignment tombstone
        // should be a no-op.
        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupCurrentAssignmentTombstoneRecord("bar", "m1"));
        assertThrows(GroupIdNotFoundException.class, () -> context.groupMetadataManager.streamsGroup("bar"));
    }

    @Test
    public void testReplayStreamsGroupCurrentMemberAssignmentTombstoneExisting() {
        final TasksTupleWithEpochs tasks =
            new TasksTupleWithEpochs(
                TaskAssignmentTestUtil.mkTasksPerSubtopologyWithCommonEpoch(1,
                    TaskAssignmentTestUtil.mkTasks("subtopology-1", 0, 1, 2)),
                TaskAssignmentTestUtil.mkTasksPerSubtopology(
                    TaskAssignmentTestUtil.mkTasks("subtopology-1", 3, 4, 5)),
                TaskAssignmentTestUtil.mkTasksPerSubtopology(
                    TaskAssignmentTestUtil.mkTasks("subtopology-1", 6, 7, 8))
            );
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroup(
                new StreamsGroupBuilder("foo", 10)
                    .withMember(
                        streamsGroupMemberBuilderWithDefaults("m1")
                            .setAssignedTasks(tasks)
                            .build()
                    )
            )
            .build();

        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupCurrentAssignmentTombstoneRecord("foo", "m1"));

        final StreamsGroupMember member = context.groupMetadataManager.streamsGroup("foo").getMemberOrThrow("m1");
        assertEquals(LEAVE_GROUP_MEMBER_EPOCH, member.memberEpoch());
        assertEquals(LEAVE_GROUP_MEMBER_EPOCH, member.previousMemberEpoch());
        assertTrue(member.assignedTasks().isEmpty());
        assertTrue(member.tasksPendingRevocation().isEmpty());
    }

    @Test
    public void testReplayStreamsGroupTopology() {
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .build();

        StreamsGroupTopologyValue topology = new StreamsGroupTopologyValue()
            .setEpoch(12)
            .setSubtopologies(
                List.of(
                    new StreamsGroupTopologyValue.Subtopology()
                        .setSubtopologyId("subtopology-1")
                        .setSourceTopics(List.of("source-topic"))
                        .setRepartitionSinkTopics(List.of("sink-topic"))
                )
            );

        // The group and the topology are created if they do not exist.
        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupTopologyRecord("bar", topology));
        final Optional<StreamsTopology> actualTopology = context.groupMetadataManager.streamsGroup("bar").topology();
        assertTrue(actualTopology.isPresent(), "topology should be set");
        assertEquals(topology.epoch(), actualTopology.get().topologyEpoch());
        assertEquals(topology.subtopologies().size(), actualTopology.get().subtopologies().size());
        assertEquals(
            topology.subtopologies().iterator().next(),
            actualTopology.get().subtopologies().values().iterator().next()
        );
    }

    @Test
    public void testReplayStreamsGroupTopologyTombstone() {
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .build();

        // The group still exists, but the member is already gone. Replaying the
        // StreamsGroupTopology tombstone should be a no-op.
        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupMetadataRecord("foo", 10, 0, 0, AssignmentConfigsImpl.DEFAULT, -1, -1));
        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupTopologyRecordTombstone("foo"));
        assertTrue(context.groupMetadataManager.streamsGroup("foo").topology().isEmpty());

        // The group may not exist at all. Replaying the StreamsGroupTopology tombstone
        // should be a no-op.
        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupTopologyRecordTombstone("bar"));
        assertThrows(GroupIdNotFoundException.class, () -> context.groupMetadataManager.streamsGroup("bar"));
    }

    @Test
    public void testReplayStreamsGroupTopologyTombstoneExisting() {
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withStreamsGroup(
                new StreamsGroupBuilder("foo", 10)
                    .withTopology(new StreamsTopology(10, Map.of()))
            )
            .build();

        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupTopologyRecordTombstone("foo"));

        assertTrue(context.groupMetadataManager.streamsGroup("foo").topology().isEmpty());
    }

    private static Stream<Arguments> streamsGroupRecordsWithOtherGroupType() {
        return groupRecordsWithOtherGroupType(GroupType.STREAMS);
    }

    @ParameterizedTest
    @MethodSource("streamsGroupRecordsWithOtherGroupType")
    public void testReplayStreamsGroupRecordWithOtherGroupType(String previousGroupType, CoordinatorRecord record) {
        assertReplayWithOtherGroupType(previousGroupType, GroupType.STREAMS, record);
    }

    @ParameterizedTest
    @MethodSource("streamsGroupRecordsWithOtherGroupType")
    public void testReplayStreamsGroupRecordTombstoneWithOtherGroupType(String previousGroupType, CoordinatorRecord record) {
        assertReplayWithOtherGroupType(previousGroupType, GroupType.STREAMS, CoordinatorRecord.tombstone(record.key()));
    }

    @Test
    public void testReplayStreamsGroupCurrentMemberAssignmentWithCompaction() {
        String groupId = "fooup";
        String memberIdA = "memberIdA";
        String memberIdB = "memberIdB";
        String processIdA = "processIdA";
        String processIdB = "processIdB";
        String subtopologyId = "subtopology";

        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder().build();
        // Initialize members with process Ids.
        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupMemberRecord(groupId, 
            streamsGroupMemberBuilderWithDefaults(memberIdA)
                .setProcessId(processIdA)
                .build()));
        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupMemberRecord(groupId, 
            streamsGroupMemberBuilderWithDefaults(memberIdB)
                .setProcessId(processIdB)
                .build()));

        // This test enacts the following scenario:
        // 1. Member A is assigned task 0.
        // 2. Member A is unassigned task 0 [record removed by compaction].
        // 3. Member B is assigned task 0. 
        // 4. Member A is assigned task 1. 
        // If record 2 is processed, there are no issues, however with compaction it is possible that 
        // unassignment records are removed. We would like to not fail in these cases.
        // Therefore we will allow assignments to owned tasks as long as the epoch is larger.

        // Assign task 0 to member A.
        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupCurrentAssignmentRecord(groupId, streamsGroupMemberBuilderWithDefaults(memberIdA)
            .setState(org.apache.kafka.coordinator.group.streams.MemberState.STABLE)
            .setMemberEpoch(11)
            .setPreviousMemberEpoch(10)
            .setAssignedTasks(TaskAssignmentTestUtil.mkTasksTupleWithEpochs(TaskRole.ACTIVE, 
                    TaskAssignmentTestUtil.mkTasksWithEpochs(subtopologyId, Map.of(0, 11))))
            .build()));

        // Task 0's owner is replaced by member B at epoch 12.
        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupCurrentAssignmentRecord(groupId, streamsGroupMemberBuilderWithDefaults(memberIdB)
            .setMemberEpoch(12)
            .setPreviousMemberEpoch(11)
            .setAssignedTasks(TaskAssignmentTestUtil.mkTasksTupleWithEpochs(TaskRole.ACTIVE, 
                    TaskAssignmentTestUtil.mkTasksWithEpochs(subtopologyId, Map.of(0, 12))))
            .build()));

        // Task 0 must remain with member B at epoch 12 even though member A has just been unassigned task 0.
        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupCurrentAssignmentRecord(groupId, streamsGroupMemberBuilderWithDefaults(memberIdA)
            .setMemberEpoch(13)
            .setPreviousMemberEpoch(12)
            .setAssignedTasks(TaskAssignmentTestUtil.mkTasksTupleWithEpochs(TaskRole.ACTIVE, 
                    TaskAssignmentTestUtil.mkTasksWithEpochs(subtopologyId, Map.of(1, 13))))
            .build()));

        // Verify task 1 is assigned to member A and task 0 to member B.
        StreamsGroup group = context.groupMetadataManager.streamsGroup(groupId);
        assertEquals(processIdA, group.currentActiveTaskProcessId(subtopologyId, 1));
        assertEquals(processIdB, group.currentActiveTaskProcessId(subtopologyId, 0));
    }

    @Test
    public void testReplayStreamsGroupCurrentMemberAssignmentUnownedTopologyWithCompaction() {
        String groupId = "fooup";
        String memberIdA = "memberIdA";
        String memberIdB = "memberIdB";
        String processIdA = "processIdA";
        String processIdB = "processIdB";
        String subtopologyFoo = "subtopologyFoo";
        String subtopologyBar = "subtopologyBar";

        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder().build();
        // Initialize members with process Ids.
        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupMemberRecord(groupId, 
            streamsGroupMemberBuilderWithDefaults(memberIdA)
                .setProcessId(processIdA)
                .build()));
        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupMemberRecord(groupId, 
            streamsGroupMemberBuilderWithDefaults(memberIdB)
                .setProcessId(processIdB)
                .build()));

        // This test enacts the following scenario:
        // 1. Member A is assigned task foo-0.
        // 2. Member A is unassigned task foo-0 [record removed by compaction].
        // 3. Member B is assigned task foo-0.
        // 4. Member B is unassigned task foo-0. 
        // 5. Member A is assigned task bar-0. 
        // This is a legitimate set of assignments but with compaction the unassignment record can be skipped.
        // This can lead to conflicts from updating an owned subtopology in step 3 and attempting to remove
        // nonexistent ownership in step 5. We want to ensure removing ownership from a 
        // completely unowned subtopology in step 5 is allowed.  

        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupCurrentAssignmentRecord(groupId, streamsGroupMemberBuilderWithDefaults(memberIdA)
            .setState(org.apache.kafka.coordinator.group.streams.MemberState.STABLE)
            .setMemberEpoch(11)
            .setPreviousMemberEpoch(10)
            .setAssignedTasks(TaskAssignmentTestUtil.mkTasksTupleWithEpochs(TaskRole.ACTIVE, 
                TaskAssignmentTestUtil.mkTasksWithEpochs(subtopologyFoo, Map.of(0, 11))))
            .build()));

        // foo-0's owner is replaced by member B at epoch 12.
        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupCurrentAssignmentRecord(groupId, streamsGroupMemberBuilderWithDefaults(memberIdB)
            .setMemberEpoch(12)
            .setPreviousMemberEpoch(11)
            .setAssignedTasks(TaskAssignmentTestUtil.mkTasksTupleWithEpochs(TaskRole.ACTIVE, 
                TaskAssignmentTestUtil.mkTasksWithEpochs(subtopologyFoo, Map.of(0, 12))))
            .build()));

        // foo becomes unowned
        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupCurrentAssignmentRecord(groupId, streamsGroupMemberBuilderWithDefaults(memberIdB)
            .setMemberEpoch(13)
            .setPreviousMemberEpoch(12)
            .build()));

        // Member A is unassigned foo-0.
        context.replay(StreamsCoordinatorRecordHelpers.newStreamsGroupCurrentAssignmentRecord(groupId, streamsGroupMemberBuilderWithDefaults(memberIdA)
            .setMemberEpoch(14)
            .setPreviousMemberEpoch(13)
            .setAssignedTasks(TaskAssignmentTestUtil.mkTasksTupleWithEpochs(TaskRole.ACTIVE, 
                TaskAssignmentTestUtil.mkTasksWithEpochs(subtopologyBar, Map.of(0, 14))))
            .build()));

        // Verify foo-0 is unassigned and bar-0 is assigned to member A.
        StreamsGroup group = context.groupMetadataManager.streamsGroup(groupId);
        assertNull(group.currentActiveTaskProcessId(subtopologyFoo, 0));
        assertEquals(processIdA, group.currentActiveTaskProcessId(subtopologyBar, 0));
    }
}
