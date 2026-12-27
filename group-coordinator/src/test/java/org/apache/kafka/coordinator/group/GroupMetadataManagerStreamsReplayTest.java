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

import org.apache.kafka.common.errors.GroupIdNotFoundException;
import org.apache.kafka.common.errors.UnknownMemberIdException;
import org.apache.kafka.coordinator.common.runtime.CoordinatorRecord;
import org.apache.kafka.coordinator.group.Group.GroupType;
import org.apache.kafka.coordinator.group.generated.StreamsGroupMemberMetadataValue.Endpoint;
import org.apache.kafka.coordinator.group.generated.StreamsGroupTopologyValue;
import org.apache.kafka.coordinator.group.streams.StreamsCoordinatorRecordHelpers;
import org.apache.kafka.coordinator.group.streams.StreamsGroup;
import org.apache.kafka.coordinator.group.streams.StreamsGroupBuilder;
import org.apache.kafka.coordinator.group.streams.StreamsGroupMember;
import org.apache.kafka.coordinator.group.streams.StreamsTopology;
import org.apache.kafka.coordinator.group.streams.TaskAssignmentTestUtil;
import org.apache.kafka.coordinator.group.streams.TaskRole;
import org.apache.kafka.coordinator.group.streams.TasksTuple;
import org.apache.kafka.coordinator.group.streams.TasksTupleWithEpochs;
import org.apache.kafka.coordinator.group.streams.assignor.AssignmentConfigsImpl;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Stream;

import static org.apache.kafka.common.requests.ConsumerGroupHeartbeatRequest.LEAVE_GROUP_MEMBER_EPOCH;
import static org.apache.kafka.coordinator.group.GroupMetadataManagerTestUtils.assertReplayWithOtherGroupType;
import static org.apache.kafka.coordinator.group.GroupMetadataManagerTestUtils.groupRecordsWithOtherGroupType;
import static org.apache.kafka.coordinator.group.GroupMetadataManagerTestUtils.streamsGroupMemberBuilderWithDefaults;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests replaying streams group records in {@link GroupMetadataManager}.
 */
public class GroupMetadataManagerStreamsReplayTest {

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
