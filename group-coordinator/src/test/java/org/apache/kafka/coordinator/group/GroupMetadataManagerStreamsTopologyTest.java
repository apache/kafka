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
import org.apache.kafka.common.errors.GroupIdNotFoundException;
import org.apache.kafka.common.errors.InvalidRequestException;
import org.apache.kafka.common.errors.StreamsInvalidTopologyEpochException;
import org.apache.kafka.common.errors.UnknownMemberIdException;
import org.apache.kafka.common.message.CreateTopicsRequestData.CreatableTopic;
import org.apache.kafka.common.message.StreamsGroupHeartbeatRequestData;
import org.apache.kafka.common.message.StreamsGroupHeartbeatRequestData.CopartitionGroup;
import org.apache.kafka.common.message.StreamsGroupHeartbeatRequestData.Subtopology;
import org.apache.kafka.common.message.StreamsGroupHeartbeatRequestData.TopicInfo;
import org.apache.kafka.common.message.StreamsGroupHeartbeatRequestData.Topology;
import org.apache.kafka.common.message.StreamsGroupHeartbeatResponseData;
import org.apache.kafka.common.metadata.PartitionRecord;
import org.apache.kafka.common.metadata.RemoveTopicRecord;
import org.apache.kafka.common.metadata.TopicRecord;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.requests.StreamsGroupHeartbeatResponse.Status;
import org.apache.kafka.coordinator.common.runtime.CoordinatorMetadataImage;
import org.apache.kafka.coordinator.common.runtime.CoordinatorRecord;
import org.apache.kafka.coordinator.common.runtime.CoordinatorResult;
import org.apache.kafka.coordinator.common.runtime.KRaftCoordinatorMetadataDelta;
import org.apache.kafka.coordinator.common.runtime.KRaftCoordinatorMetadataImage;
import org.apache.kafka.coordinator.common.runtime.MetadataImageBuilder;
import org.apache.kafka.coordinator.group.api.streams.assignor.MemberAssignment;
import org.apache.kafka.coordinator.group.generated.StreamsGroupMetadataValue;
import org.apache.kafka.coordinator.group.generated.StreamsGroupTopologyKey;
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
import org.apache.kafka.coordinator.group.streams.assignor.AssignmentConfigsImpl;
import org.apache.kafka.image.MetadataDelta;
import org.apache.kafka.image.MetadataImage;
import org.apache.kafka.image.MetadataProvenance;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.apache.kafka.coordinator.group.Assertions.assertRecordsEquals;
import static org.apache.kafka.coordinator.group.Assertions.assertResponseEquals;
import static org.apache.kafka.coordinator.group.GroupMetadataManagerTestContext.DEFAULT_CLIENT_ADDRESS;
import static org.apache.kafka.coordinator.group.GroupMetadataManagerTestContext.DEFAULT_CLIENT_ID;
import static org.apache.kafka.coordinator.group.GroupMetadataManagerTestContext.DEFAULT_PROCESS_ID;
import static org.apache.kafka.coordinator.group.GroupMetadataManagerTestUtils.streamsGroupMemberBuilderWithDefaults;
import static org.apache.kafka.coordinator.group.Utils.computeGroupHash;
import static org.apache.kafka.coordinator.group.Utils.computeTopicHash;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests streams group topologies, topology descriptions and endpoint information in {@link GroupMetadataManager}.
 */
public class GroupMetadataManagerStreamsTopologyTest {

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
}
