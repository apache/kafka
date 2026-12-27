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
import org.apache.kafka.common.errors.UnknownMemberIdException;
import org.apache.kafka.coordinator.common.runtime.CoordinatorRecord;
import org.apache.kafka.coordinator.group.Group.GroupType;
import org.apache.kafka.coordinator.group.api.assignor.GroupAssignment;
import org.apache.kafka.coordinator.group.generated.ShareGroupCurrentMemberAssignmentKey;
import org.apache.kafka.coordinator.group.generated.ShareGroupCurrentMemberAssignmentValue;
import org.apache.kafka.coordinator.group.generated.ShareGroupMemberMetadataKey;
import org.apache.kafka.coordinator.group.generated.ShareGroupMemberMetadataValue;
import org.apache.kafka.coordinator.group.generated.ShareGroupMetadataKey;
import org.apache.kafka.coordinator.group.generated.ShareGroupMetadataValue;
import org.apache.kafka.coordinator.group.generated.ShareGroupStatePartitionMetadataKey;
import org.apache.kafka.coordinator.group.generated.ShareGroupStatePartitionMetadataValue;
import org.apache.kafka.coordinator.group.generated.ShareGroupTargetAssignmentMemberKey;
import org.apache.kafka.coordinator.group.generated.ShareGroupTargetAssignmentMemberValue;
import org.apache.kafka.coordinator.group.generated.ShareGroupTargetAssignmentMetadataKey;
import org.apache.kafka.coordinator.group.generated.ShareGroupTargetAssignmentMetadataValue;
import org.apache.kafka.coordinator.group.modern.MemberState;
import org.apache.kafka.coordinator.group.modern.share.ShareGroup.InitMapValue;
import org.apache.kafka.coordinator.group.modern.share.ShareGroupMember;
import org.apache.kafka.server.common.ApiMessageAndVersion;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;

import static org.apache.kafka.coordinator.group.AssignmentTestUtil.mkAssignment;
import static org.apache.kafka.coordinator.group.AssignmentTestUtil.mkTopicAssignment;
import static org.apache.kafka.coordinator.group.GroupMetadataManagerTestUtils.assertReplayWithOtherGroupType;
import static org.apache.kafka.coordinator.group.GroupMetadataManagerTestUtils.groupRecordsWithOtherGroupType;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.spy;

/**
 * Tests replaying share group records in {@link GroupMetadataManager}.
 */
public class GroupMetadataManagerShareReplayTest {

    @Test
    public void testReplayShareGroupMemberMetadataTombstone() {
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .build();

        // The group still exists but the member is already gone. Replaying the
        // ShareGroupMemberMetadata tombstone should be a no-op.
        context.replay(GroupCoordinatorRecordHelpers.newShareGroupEpochRecord("foo", 10, 0));
        context.replay(GroupCoordinatorRecordHelpers.newShareGroupMemberSubscriptionTombstoneRecord("foo", "m1"));
        assertThrows(UnknownMemberIdException.class, () -> context.groupMetadataManager.shareGroup("foo").getOrMaybeCreateMember("m1", false));

        // The group may not exist at all. Replaying the ShareGroupMemberMetadata tombstone
        // should be a no-op.
        context.replay(GroupCoordinatorRecordHelpers.newShareGroupMemberSubscriptionTombstoneRecord("bar", "m1"));
        assertThrows(GroupIdNotFoundException.class, () -> context.groupMetadataManager.shareGroup("bar"));
    }

    @Test
    public void testReplayShareGroupMemberMetadataTombstoneWithMissingSiblingTombstones() {
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .build();

        Uuid topicId = Uuid.randomUuid();
        ShareGroupMember member = new ShareGroupMember.Builder("m1")
            .setState(MemberState.STABLE)
            .setMemberEpoch(10)
            .setPreviousMemberEpoch(9)
            .setSubscribedTopicNames(List.of("bar"))
            .setAssignedPartitions(mkAssignment(mkTopicAssignment(topicId, 0, 1, 2)))
            .build();

        // Create the group and the member, including their target and current assignments.
        context.replay(GroupCoordinatorRecordHelpers.newShareGroupMemberSubscriptionRecord("foo", member));
        context.replay(GroupCoordinatorRecordHelpers.newShareGroupEpochRecord("foo", 10, 0));
        context.replay(GroupCoordinatorRecordHelpers.newShareGroupTargetAssignmentRecord("foo", "m1", mkAssignment(
            mkTopicAssignment(topicId, 0, 1, 2))));
        context.replay(GroupCoordinatorRecordHelpers.newShareGroupTargetAssignmentMetadataRecord("foo", 10, 12345L));
        context.replay(GroupCoordinatorRecordHelpers.newShareGroupCurrentAssignmentRecord("foo", member));
        assertEquals(Set.of("foo"), context.groupMetadataManager.groupsSubscribedToTopic("bar"));

        // Replay the ShareGroupMemberMetadata tombstone without the ShareGroupCurrentMemberAssignment
        // and ShareGroupTargetAssignmentMember tombstones, as can happen when compaction removed
        // them. The member is removed along with its target assignment.
        context.replay(GroupCoordinatorRecordHelpers.newShareGroupMemberSubscriptionTombstoneRecord("foo", "m1"));
        assertThrows(UnknownMemberIdException.class, () -> context.groupMetadataManager.shareGroup("foo").getOrMaybeCreateMember("m1", false));
        assertEquals(Map.of(), context.groupMetadataManager.shareGroup("foo").targetAssignment());
        assertEquals(Set.of(), context.groupMetadataManager.groupsSubscribedToTopic("bar"));
    }

    @Test
    public void testReplayShareGroupMetadataTombstone() {
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .build();

        // The group may not exist at all. Replaying the ShareGroupMetadata tombstone
        // should be a no-op.
        context.replay(GroupCoordinatorRecordHelpers.newShareGroupEpochTombstoneRecord("foo"));
        assertThrows(GroupIdNotFoundException.class, () -> context.groupMetadataManager.shareGroup("foo"));
    }

    @Test
    public void testReplayShareGroupMetadataTombstoneWithMissingSiblingTombstones() {
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .build();

        Uuid topicId = Uuid.randomUuid();
        ShareGroupMember member = new ShareGroupMember.Builder("m1")
            .setState(MemberState.STABLE)
            .setMemberEpoch(10)
            .setPreviousMemberEpoch(9)
            .setSubscribedTopicNames(List.of("bar"))
            .setAssignedPartitions(mkAssignment(mkTopicAssignment(topicId, 0, 1, 2)))
            .build();

        // Create the group and the member, including their target and current assignments.
        context.replay(GroupCoordinatorRecordHelpers.newShareGroupMemberSubscriptionRecord("foo", member));
        context.replay(GroupCoordinatorRecordHelpers.newShareGroupEpochRecord("foo", 10, 0));
        context.replay(GroupCoordinatorRecordHelpers.newShareGroupTargetAssignmentRecord("foo", "m1", mkAssignment(
            mkTopicAssignment(topicId, 0, 1, 2))));
        context.replay(GroupCoordinatorRecordHelpers.newShareGroupTargetAssignmentMetadataRecord("foo", 10, 12345L));
        context.replay(GroupCoordinatorRecordHelpers.newShareGroupCurrentAssignmentRecord("foo", member));
        context.replay(GroupCoordinatorRecordHelpers.newShareGroupStatePartitionMetadataRecord("foo",
            Map.of(), Map.of(topicId, new InitMapValue("bar", Set.of(0, 1, 2), 1)), Map.of()));
        assertEquals(Set.of("foo"), context.groupMetadataManager.groupsSubscribedToTopic("bar"));
        assertTrue(context.groupMetadataManager.shareGroupStatePartitionMetadata().containsKey("foo"));

        // Replay the ShareGroupMetadata tombstone without the member, ShareGroupTargetAssignmentMetadata
        // and ShareGroupStatePartitionMetadata tombstones, as can happen when compaction removed
        // them. The group is removed along with its topic subscriptions and its state partition
        // metadata.
        context.replay(GroupCoordinatorRecordHelpers.newShareGroupEpochTombstoneRecord("foo"));
        assertThrows(GroupIdNotFoundException.class, () -> context.groupMetadataManager.shareGroup("foo"));
        assertEquals(Set.of(), context.groupMetadataManager.groupsSubscribedToTopic("bar"));
        assertFalse(context.groupMetadataManager.shareGroupStatePartitionMetadata().containsKey("foo"));
    }

    @Test
    public void testReplayShareGroupTargetAssignmentMemberTombstone() {
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .build();

        // The group may not exist at all. Replaying the ShareGroupTargetAssignmentMember tombstone
        // should be a no-op.
        context.replay(GroupCoordinatorRecordHelpers.newShareGroupTargetAssignmentTombstoneRecord("foo", "m1"));
        assertThrows(GroupIdNotFoundException.class, () -> context.groupMetadataManager.shareGroup("foo"));
    }

    @Test
    public void testReplayShareGroupTargetAssignmentMetadata() {
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .build();

        // The group is created if it does not exist.
        context.replay(GroupCoordinatorRecordHelpers.newShareGroupTargetAssignmentMetadataRecord("foo", 10, 12345L));
        assertEquals(10, context.groupMetadataManager.shareGroup("foo").assignmentEpoch());
        assertEquals(12345L, context.groupMetadataManager.shareGroup("foo").assignmentTimestamp());
    }

    @Test
    public void testReplayShareGroupTargetAssignmentMetadataTombstone() {
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .build();

        // The group may not exist at all. Replaying the ShareGroupTargetAssignmentMetadata tombstone
        // should be a no-op.
        context.replay(GroupCoordinatorRecordHelpers.newShareGroupTargetAssignmentMetadataTombstoneRecord("foo"));
        assertThrows(GroupIdNotFoundException.class, () -> context.groupMetadataManager.shareGroup("foo"));
    }

    @Test
    public void testReplayShareGroupTargetAssignmentMetadataTombstoneExisting() {
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .build();

        // Create the group by replaying a value record.
        context.replay(GroupCoordinatorRecordHelpers.newShareGroupTargetAssignmentMetadataRecord("foo", 10, 12345L));
        assertEquals(10, context.groupMetadataManager.shareGroup("foo").assignmentEpoch());
        assertEquals(12345L, context.groupMetadataManager.shareGroup("foo").assignmentTimestamp());

        // Replay the tombstone. It should reset both the epoch and the timestamp.
        context.replay(GroupCoordinatorRecordHelpers.newShareGroupTargetAssignmentMetadataTombstoneRecord("foo"));
        assertEquals(-1, context.groupMetadataManager.shareGroup("foo").assignmentEpoch());
        assertEquals(0L, context.groupMetadataManager.shareGroup("foo").assignmentTimestamp());
    }

    @Test
    public void testReplayShareGroupTargetAssignmentMetadataTombstoneWithMissingSiblingTombstones() {
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .build();

        // Create the group with a target assignment.
        Uuid topicId = Uuid.randomUuid();
        context.replay(GroupCoordinatorRecordHelpers.newShareGroupTargetAssignmentRecord("foo", "m1", mkAssignment(
            mkTopicAssignment(topicId, 0, 1, 2))));
        context.replay(GroupCoordinatorRecordHelpers.newShareGroupTargetAssignmentMetadataRecord("foo", 10, 12345L));
        assertEquals(10, context.groupMetadataManager.shareGroup("foo").assignmentEpoch());
        assertEquals(12345L, context.groupMetadataManager.shareGroup("foo").assignmentTimestamp());

        // Replay the ShareGroupTargetAssignmentMetadata tombstone without the
        // ShareGroupTargetAssignmentMember tombstone, as can happen when compaction removed it.
        // The target assignment is removed along with the epoch.
        context.replay(GroupCoordinatorRecordHelpers.newShareGroupTargetAssignmentMetadataTombstoneRecord("foo"));
        assertEquals(-1, context.groupMetadataManager.shareGroup("foo").assignmentEpoch());
        assertEquals(0L, context.groupMetadataManager.shareGroup("foo").assignmentTimestamp());
        assertEquals(Map.of(), context.groupMetadataManager.shareGroup("foo").targetAssignment());
    }

    @Test
    public void testReplayShareGroupCurrentMemberAssignmentTombstone() {
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .build();

        // The group still exists but the member is already gone. Replaying the
        // ShareGroupCurrentMemberAssignment tombstone should be a no-op.
        context.replay(GroupCoordinatorRecordHelpers.newShareGroupEpochRecord("foo", 10, 0));
        context.replay(GroupCoordinatorRecordHelpers.newShareGroupCurrentAssignmentTombstoneRecord("foo", "m1"));
        assertThrows(UnknownMemberIdException.class, () -> context.groupMetadataManager.shareGroup("foo").getOrMaybeCreateMember("m1", false));

        // The group may not exist at all. Replaying the ShareGroupCurrentMemberAssignment tombstone
        // should be a no-op.
        context.replay(GroupCoordinatorRecordHelpers.newShareGroupCurrentAssignmentTombstoneRecord("bar", "m1"));
        assertThrows(GroupIdNotFoundException.class, () -> context.groupMetadataManager.shareGroup("bar"));
    }

    private static Stream<Arguments> shareGroupRecordsWithOtherGroupType() {
        return groupRecordsWithOtherGroupType(GroupType.SHARE);
    }

    @ParameterizedTest
    @MethodSource("shareGroupRecordsWithOtherGroupType")
    public void testReplayShareGroupRecordWithOtherGroupType(String previousGroupType, CoordinatorRecord record) {
        assertReplayWithOtherGroupType(previousGroupType, GroupType.SHARE, record);
    }

    @ParameterizedTest
    @MethodSource("shareGroupRecordsWithOtherGroupType")
    public void testReplayShareGroupRecordTombstoneWithOtherGroupType(String previousGroupType, CoordinatorRecord record) {
        assertReplayWithOtherGroupType(previousGroupType, GroupType.SHARE, CoordinatorRecord.tombstone(record.key()));
    }

    private static Stream<CoordinatorRecord> shareGroupRecords() {
        String groupId = "groupId";
        String memberId = Uuid.randomUuid().toString();

        return Stream.of(
            // Tombstones
            CoordinatorRecord.tombstone(
                new ShareGroupMemberMetadataKey()
                    .setGroupId(groupId)
                    .setMemberId(memberId)
            ),
            CoordinatorRecord.tombstone(
                new ShareGroupMetadataKey()
                    .setGroupId(groupId)
            ),
            CoordinatorRecord.tombstone(
                new ShareGroupTargetAssignmentMemberKey()
                    .setGroupId(groupId)
                    .setMemberId(memberId)
            ),
            CoordinatorRecord.tombstone(
                new ShareGroupTargetAssignmentMetadataKey()
                    .setGroupId(groupId)
            ),
            CoordinatorRecord.tombstone(
                new ShareGroupCurrentMemberAssignmentKey()
                    .setGroupId(groupId)
                    .setMemberId(memberId)
            ),
            CoordinatorRecord.tombstone(
                new ShareGroupStatePartitionMetadataKey()
                    .setGroupId(groupId)
            ),
            // Data
            CoordinatorRecord.record(
                new ShareGroupMemberMetadataKey()
                    .setGroupId(groupId)
                    .setMemberId(memberId),
                new ApiMessageAndVersion(
                    new ShareGroupMemberMetadataValue()
                        .setSubscribedTopicNames(List.of("tp1")),
                    (short) 10
                )
            ),
            CoordinatorRecord.record(
                new ShareGroupMetadataKey()
                    .setGroupId(groupId),
                new ApiMessageAndVersion(
                    new ShareGroupMetadataValue()
                        .setEpoch(1)
                        .setMetadataHash(2L),
                    (short) 11
                )
            ),
            CoordinatorRecord.record(
                new ShareGroupTargetAssignmentMetadataKey()
                    .setGroupId(groupId),
                new ApiMessageAndVersion(
                    new ShareGroupTargetAssignmentMetadataValue()
                        .setAssignmentEpoch(5),
                    (short) 12
                )
            ),
            CoordinatorRecord.record(
                new ShareGroupTargetAssignmentMemberKey()
                    .setGroupId(groupId)
                    .setMemberId(memberId),
                new ApiMessageAndVersion(new ShareGroupTargetAssignmentMemberValue()
                    .setTopicPartitions(List.of(
                        new ShareGroupTargetAssignmentMemberValue.TopicPartition()
                            .setTopicId(Uuid.randomUuid())
                            .setPartitions(List.of(0, 1, 2))
                    )),
                    (short) 13
                )
            ),
            CoordinatorRecord.record(
                new ShareGroupCurrentMemberAssignmentKey()
                    .setGroupId(groupId)
                    .setMemberId(memberId),
                new ApiMessageAndVersion(new ShareGroupCurrentMemberAssignmentValue()
                    .setAssignedPartitions(List.of(
                            new ShareGroupCurrentMemberAssignmentValue.TopicPartitions()
                                .setTopicId(Uuid.randomUuid())
                                .setPartitions(List.of(0, 1, 2))
                        )
                    )
                    .setMemberEpoch(5)
                    .setPreviousMemberEpoch(4)
                    .setState((byte) 0),
                    (short) 14
                )
            ),
            CoordinatorRecord.record(
                new ShareGroupStatePartitionMetadataKey()
                    .setGroupId(groupId),
                new ApiMessageAndVersion(new ShareGroupStatePartitionMetadataValue()
                    .setInitializingTopics(List.of())
                    .setInitializedTopics(List.of())
                    .setDeletingTopics(List.of()),
                    (short) 15
                )
            )
        );
    }

    @ParameterizedTest
    @MethodSource("shareGroupRecords")
    public void testShareGroupRecordsNoExceptionOnReplay(CoordinatorRecord record) {
        MockPartitionAssignor assignor = new MockPartitionAssignor("simple");
        assignor.prepareGroupAssignment(new GroupAssignment(Map.of()));
        GroupMetadataManagerTestContext context = spy(new GroupMetadataManagerTestContext.Builder()
            .withShareGroupAssignor(assignor)
            .build());

        assertDoesNotThrow(() -> context.replay(record));
    }
}
