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
import org.apache.kafka.coordinator.group.generated.ConsumerGroupPartitionMetadataKey;
import org.apache.kafka.coordinator.group.generated.ConsumerGroupPartitionMetadataValue;
import org.apache.kafka.coordinator.group.modern.MemberState;
import org.apache.kafka.coordinator.group.modern.consumer.ConsumerGroup;
import org.apache.kafka.coordinator.group.modern.consumer.ConsumerGroupBuilder;
import org.apache.kafka.coordinator.group.modern.consumer.ConsumerGroupMember;
import org.apache.kafka.coordinator.group.modern.consumer.ResolvedRegularExpression;
import org.apache.kafka.server.common.ApiMessageAndVersion;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Stream;

import static org.apache.kafka.coordinator.group.AssignmentTestUtil.mkAssignment;
import static org.apache.kafka.coordinator.group.AssignmentTestUtil.mkTopicAssignment;
import static org.apache.kafka.coordinator.group.GroupMetadataManagerTestUtils.assertReplayWithOtherGroupType;
import static org.apache.kafka.coordinator.group.GroupMetadataManagerTestUtils.groupRecordsWithOtherGroupType;
import static org.apache.kafka.coordinator.group.Utils.toAssignmentWithEpochs;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests replaying consumer group records in {@link GroupMetadataManager}.
 */
public class GroupMetadataManagerConsumerReplayTest {

    @Test
    public void testReplayConsumerGroupMemberMetadata() {
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .build();

        ConsumerGroupMember member = new ConsumerGroupMember.Builder("member")
            .setClientId("clientid")
            .setClientHost("clienthost")
            .setServerAssignorName("range")
            .setRackId("rackid")
            .setSubscribedTopicNames(List.of("foo"))
            .build();

        // The group and the member are created if they do not exist.
        context.replay(GroupCoordinatorRecordHelpers.newConsumerGroupMemberSubscriptionRecord("foo", member));
        assertEquals(member, context.groupMetadataManager.consumerGroup("foo").getOrMaybeCreateMember("member", false));
    }

    @Test
    public void testReplayConsumerGroupMemberMetadataTombstone() {
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .build();

        // The group still exists but the member is already gone. Replaying the
        // ConsumerGroupMemberMetadata tombstone should be a no-op.
        context.replay(GroupCoordinatorRecordHelpers.newConsumerGroupEpochRecord("foo", 10, 0));
        context.replay(GroupCoordinatorRecordHelpers.newConsumerGroupMemberSubscriptionTombstoneRecord("foo", "m1"));
        assertThrows(UnknownMemberIdException.class, () -> context.groupMetadataManager.consumerGroup("foo").getOrMaybeCreateMember("m1", false));

        // The group may not exist at all. Replaying the ConsumerGroupMemberMetadata tombstone
        // should a no-op.
        context.replay(GroupCoordinatorRecordHelpers.newConsumerGroupMemberSubscriptionTombstoneRecord("bar", "m1"));
        assertThrows(GroupIdNotFoundException.class, () -> context.groupMetadataManager.consumerGroup("bar"));
    }

    @Test
    public void testReplayConsumerGroupMemberMetadataTombstoneWithMissingSiblingTombstones() {
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .build();

        Uuid topicId = Uuid.randomUuid();
        ConsumerGroupMember member = new ConsumerGroupMember.Builder("m1")
            .setState(MemberState.STABLE)
            .setMemberEpoch(10)
            .setPreviousMemberEpoch(9)
            .setSubscribedTopicNames(List.of("bar"))
            .setAssignedPartitions(toAssignmentWithEpochs(mkAssignment(
                mkTopicAssignment(topicId, 0, 1, 2)), 10))
            .build();

        // Create the group and the member, including their target and current assignments.
        context.replay(GroupCoordinatorRecordHelpers.newConsumerGroupMemberSubscriptionRecord("foo", member));
        context.replay(GroupCoordinatorRecordHelpers.newConsumerGroupEpochRecord("foo", 10, 0));
        context.replay(GroupCoordinatorRecordHelpers.newConsumerGroupTargetAssignmentRecord("foo", "m1", mkAssignment(
            mkTopicAssignment(topicId, 0, 1, 2))));
        context.replay(GroupCoordinatorRecordHelpers.newConsumerGroupTargetAssignmentMetadataRecord("foo", 10, 12345L));
        context.replay(GroupCoordinatorRecordHelpers.newConsumerGroupCurrentAssignmentRecord("foo", member));
        assertEquals(Set.of("foo"), context.groupMetadataManager.groupsSubscribedToTopic("bar"));

        // Replay the ConsumerGroupMemberMetadata tombstone without the ConsumerGroupCurrentMemberAssignment
        // and ConsumerGroupTargetAssignmentMember tombstones, as can happen when compaction removed
        // them. The member is removed along with its target assignment.
        context.replay(GroupCoordinatorRecordHelpers.newConsumerGroupMemberSubscriptionTombstoneRecord("foo", "m1"));
        assertThrows(UnknownMemberIdException.class, () -> context.groupMetadataManager.consumerGroup("foo").getOrMaybeCreateMember("m1", false));
        assertEquals(Map.of(), context.groupMetadataManager.consumerGroup("foo").targetAssignment());
        assertEquals(Set.of(), context.groupMetadataManager.groupsSubscribedToTopic("bar"));
    }

    @Test
    public void testReplayConsumerGroupMetadata() {
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .build();

        // The group is created if it does not exist.
        context.replay(GroupCoordinatorRecordHelpers.newConsumerGroupEpochRecord("foo", 10, 0));
        assertEquals(10, context.groupMetadataManager.consumerGroup("foo").groupEpoch());
    }

    @Test
    public void testReplayConsumerGroupMetadataTombstone() {
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .build();

        // The group may not exist at all. Replaying the ConsumerGroupMetadata tombstone
        // should be a no-op.
        context.replay(GroupCoordinatorRecordHelpers.newConsumerGroupEpochTombstoneRecord("foo"));
        assertThrows(GroupIdNotFoundException.class, () -> context.groupMetadataManager.consumerGroup("foo"));
    }

    @Test
    public void testReplayConsumerGroupMetadataTombstoneWithMissingSiblingTombstones() {
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .build();

        Uuid topicId = Uuid.randomUuid();
        ConsumerGroupMember member = new ConsumerGroupMember.Builder("m1")
            .setState(MemberState.STABLE)
            .setMemberEpoch(10)
            .setPreviousMemberEpoch(9)
            .setSubscribedTopicNames(List.of("bar"))
            .setAssignedPartitions(toAssignmentWithEpochs(mkAssignment(
                mkTopicAssignment(topicId, 0, 1, 2)), 10))
            .build();

        // Create the group and the member, including their target and current assignments.
        context.replay(GroupCoordinatorRecordHelpers.newConsumerGroupMemberSubscriptionRecord("foo", member));
        context.replay(GroupCoordinatorRecordHelpers.newConsumerGroupEpochRecord("foo", 10, 0));
        context.replay(GroupCoordinatorRecordHelpers.newConsumerGroupTargetAssignmentRecord("foo", "m1", mkAssignment(
            mkTopicAssignment(topicId, 0, 1, 2))));
        context.replay(GroupCoordinatorRecordHelpers.newConsumerGroupTargetAssignmentMetadataRecord("foo", 10, 12345L));
        context.replay(GroupCoordinatorRecordHelpers.newConsumerGroupCurrentAssignmentRecord("foo", member));
        assertEquals(Set.of("foo"), context.groupMetadataManager.groupsSubscribedToTopic("bar"));

        // Replay the ConsumerGroupMetadata tombstone without the member and
        // ConsumerGroupTargetAssignmentMetadata tombstones, as can happen when compaction removed
        // them. The group is removed along with its topic subscriptions.
        context.replay(GroupCoordinatorRecordHelpers.newConsumerGroupEpochTombstoneRecord("foo"));
        assertThrows(GroupIdNotFoundException.class, () -> context.groupMetadataManager.consumerGroup("foo"));
        assertEquals(Set.of(), context.groupMetadataManager.groupsSubscribedToTopic("bar"));
    }

    @Test
    public void testReplayConsumerGroupPartitionMetadata() {
        String groupId = "foo";
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .build();

        // The group is created if it does not exist.
        ConsumerGroupPartitionMetadataValue consumerGroupPartitionMetadataValue = new ConsumerGroupPartitionMetadataValue();
        consumerGroupPartitionMetadataValue.topics().add(new ConsumerGroupPartitionMetadataValue.TopicMetadata()
            .setTopicId(Uuid.randomUuid())
            .setTopicName("bar")
            .setNumPartitions(10));
        context.replay(CoordinatorRecord.record(
            new ConsumerGroupPartitionMetadataKey().setGroupId(groupId),
            new ApiMessageAndVersion(consumerGroupPartitionMetadataValue, (short) 0)
        ));
        assertTrue(context.groupMetadataManager.consumerGroup(groupId).hasSubscriptionMetadataRecord());
    }

    @Test
    public void testReplayConsumerGroupPartitionMetadataTombstone() {
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .build();

        // The group may not exist at all. Replaying the ConsumerGroupPartitionMetadata tombstone
        // should be a no-op.
        context.replay(GroupCoordinatorRecordHelpers.newConsumerGroupSubscriptionMetadataTombstoneRecord("foo"));
        assertThrows(GroupIdNotFoundException.class, () -> context.groupMetadataManager.consumerGroup("foo"));
    }

    @Test
    public void testReplayConsumerGroupPartitionMetadataTombstoneWithExistentGroup() {
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withConsumerGroup(new ConsumerGroupBuilder("foo", 10))
            .build();

        // The group exists. Replaying the ConsumerGroupPartitionMetadata tombstone
        // doesn't set addSubscriptionMetadataTombstoneRecord flag.
        context.replay(GroupCoordinatorRecordHelpers.newConsumerGroupSubscriptionMetadataTombstoneRecord("foo"));
        assertFalse(context.groupMetadataManager.consumerGroup("foo").hasSubscriptionMetadataRecord());
    }

    @Test
    public void testReplayConsumerGroupTargetAssignmentMember() {
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .build();

        Map<Uuid, Set<Integer>> assignment = mkAssignment(
            mkTopicAssignment(Uuid.randomUuid(), 0, 1, 2)
        );

        // The group is created if it does not exist.
        context.replay(GroupCoordinatorRecordHelpers.newConsumerGroupTargetAssignmentRecord("foo", "m1", assignment));
        assertEquals(assignment, context.groupMetadataManager.consumerGroup("foo").targetAssignment("m1").partitions());
    }

    @Test
    public void testReplayConsumerGroupTargetAssignmentMemberTombstone() {
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .build();

        // The group may not exist at all. Replaying the ConsumerGroupTargetAssignmentMember tombstone
        // should be a no-op.
        context.replay(GroupCoordinatorRecordHelpers.newConsumerGroupTargetAssignmentTombstoneRecord("foo", "m1"));
        assertThrows(GroupIdNotFoundException.class, () -> context.groupMetadataManager.consumerGroup("foo"));
    }

    @Test
    public void testReplayConsumerGroupTargetAssignmentMetadata() {
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .build();

        // The group is created if it does not exist.
        context.replay(GroupCoordinatorRecordHelpers.newConsumerGroupTargetAssignmentMetadataRecord("foo", 10, 12345L));
        assertEquals(10, context.groupMetadataManager.consumerGroup("foo").assignmentEpoch());
        assertEquals(12345L, context.groupMetadataManager.consumerGroup("foo").assignmentTimestamp());
    }

    @Test
    public void testReplayConsumerGroupTargetAssignmentMetadataTombstone() {
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .build();

        // The group may not exist at all. Replaying the ConsumerGroupTargetAssignmentMetadata tombstone
        // should be a no-op.
        context.replay(GroupCoordinatorRecordHelpers.newConsumerGroupTargetAssignmentMetadataTombstoneRecord("foo"));
        assertThrows(GroupIdNotFoundException.class, () -> context.groupMetadataManager.consumerGroup("foo"));
    }

    @Test
    public void testReplayConsumerGroupTargetAssignmentMetadataTombstoneExisting() {
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .build();

        // Create the group by replaying a value record.
        context.replay(GroupCoordinatorRecordHelpers.newConsumerGroupTargetAssignmentMetadataRecord("foo", 10, 12345L));
        assertEquals(10, context.groupMetadataManager.consumerGroup("foo").assignmentEpoch());
        assertEquals(12345L, context.groupMetadataManager.consumerGroup("foo").assignmentTimestamp());

        // Replay the tombstone. It should reset both the epoch and the timestamp.
        context.replay(GroupCoordinatorRecordHelpers.newConsumerGroupTargetAssignmentMetadataTombstoneRecord("foo"));
        assertEquals(-1, context.groupMetadataManager.consumerGroup("foo").assignmentEpoch());
        assertEquals(0L, context.groupMetadataManager.consumerGroup("foo").assignmentTimestamp());
    }

    @Test
    public void testReplayConsumerGroupTargetAssignmentMetadataTombstoneWithMissingSiblingTombstones() {
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .build();

        // Create the group with a target assignment.
        Uuid topicId = Uuid.randomUuid();
        context.replay(GroupCoordinatorRecordHelpers.newConsumerGroupTargetAssignmentRecord("foo", "m1", mkAssignment(
            mkTopicAssignment(topicId, 0, 1, 2))));
        context.replay(GroupCoordinatorRecordHelpers.newConsumerGroupTargetAssignmentMetadataRecord("foo", 10, 12345L));
        assertEquals(10, context.groupMetadataManager.consumerGroup("foo").assignmentEpoch());
        assertEquals(12345L, context.groupMetadataManager.consumerGroup("foo").assignmentTimestamp());

        // Replay the ConsumerGroupTargetAssignmentMetadata tombstone without the
        // ConsumerGroupTargetAssignmentMember tombstone, as can happen when compaction removed it.
        // The target assignment is removed along with the epoch.
        context.replay(GroupCoordinatorRecordHelpers.newConsumerGroupTargetAssignmentMetadataTombstoneRecord("foo"));
        assertEquals(-1, context.groupMetadataManager.consumerGroup("foo").assignmentEpoch());
        assertEquals(0L, context.groupMetadataManager.consumerGroup("foo").assignmentTimestamp());
        assertEquals(Map.of(), context.groupMetadataManager.consumerGroup("foo").targetAssignment());
    }

    @Test
    public void testReplayConsumerGroupCurrentMemberAssignment() {
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .build();

        Uuid topicId = Uuid.randomUuid();
        ConsumerGroupMember member = new ConsumerGroupMember.Builder("member")
            .setMemberEpoch(10)
            .setPreviousMemberEpoch(9)
            .setState(MemberState.UNRELEASED_PARTITIONS)
            .setAssignedPartitions(toAssignmentWithEpochs(mkAssignment(
                mkTopicAssignment(topicId, 0, 1, 2)), 10))
            .build();

        // The group and the member are created if they do not exist.
        context.replay(GroupCoordinatorRecordHelpers.newConsumerGroupCurrentAssignmentRecord("bar", member));
        assertEquals(member, context.groupMetadataManager.consumerGroup("bar").getOrMaybeCreateMember("member", false));
    }

    @Test
    public void testReplayConsumerGroupCurrentMemberAssignmentTombstone() {
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .build();

        // The group still exists but the member is already gone. Replaying the
        // ConsumerGroupCurrentMemberAssignment tombstone should be a no-op.
        context.replay(GroupCoordinatorRecordHelpers.newConsumerGroupEpochRecord("foo", 10, 0));
        context.replay(GroupCoordinatorRecordHelpers.newConsumerGroupCurrentAssignmentTombstoneRecord("foo", "m1"));
        assertThrows(UnknownMemberIdException.class, () -> context.groupMetadataManager.consumerGroup("foo").getOrMaybeCreateMember("m1", false));

        // The group may not exist at all. Replaying the ConsumerGroupCurrentMemberAssignment tombstone
        // should be a no-op.
        context.replay(GroupCoordinatorRecordHelpers.newConsumerGroupCurrentAssignmentTombstoneRecord("bar", "m1"));
        assertThrows(GroupIdNotFoundException.class, () -> context.groupMetadataManager.consumerGroup("bar"));
    }

    private static Stream<Arguments> consumerGroupRecordsWithOtherGroupType() {
        return groupRecordsWithOtherGroupType(GroupType.CONSUMER);
    }

    @ParameterizedTest
    @MethodSource("consumerGroupRecordsWithOtherGroupType")
    public void testReplayConsumerGroupRecordWithOtherGroupType(String previousGroupType, CoordinatorRecord record) {
        assertReplayWithOtherGroupType(previousGroupType, GroupType.CONSUMER, record);
    }

    @ParameterizedTest
    @MethodSource("consumerGroupRecordsWithOtherGroupType")
    public void testReplayConsumerGroupRecordTombstoneWithOtherGroupType(String previousGroupType, CoordinatorRecord record) {
        assertReplayWithOtherGroupType(previousGroupType, GroupType.CONSUMER, CoordinatorRecord.tombstone(record.key()));
    }

    @Test
    public void testReplayConsumerGroupRegularExpression() {
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .build();

        ResolvedRegularExpression resolvedRegularExpression = new ResolvedRegularExpression(
            Set.of("abc", "abcd"),
            10L,
            12345L
        );

        context.replay(GroupCoordinatorRecordHelpers.newConsumerGroupRegularExpressionRecord(
            "foo",
            "abc*",
            resolvedRegularExpression
        ));

        assertEquals(
            Optional.of(resolvedRegularExpression),
            context.groupMetadataManager.consumerGroup("foo").resolvedRegularExpression("abc*")
        );

        assertEquals(
            Set.of("foo"),
            context.groupMetadataManager.groupsSubscribedToTopic("abc")
        );
    }

    @Test
    public void testReplayConsumerGroupRegularExpressionTombstone() {
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .build();

        // The group may not exist at all. Replaying the ConsumerGroupRegularExpression tombstone
        // should be a no-op.
        context.replay(GroupCoordinatorRecordHelpers.newConsumerGroupRegularExpressionTombstone("foo", "abc*"));
        assertThrows(GroupIdNotFoundException.class, () -> context.groupMetadataManager.consumerGroup("foo"));

        // Otherwise, it should remove the regular expression.
        ResolvedRegularExpression resolvedRegularExpression = new ResolvedRegularExpression(
            Set.of("abc", "abcd"),
            10L,
            12345L
        );

        context.replay(GroupCoordinatorRecordHelpers.newConsumerGroupRegularExpressionRecord(
            "foo",
            "abc*",
            resolvedRegularExpression
        ));

        assertEquals(
            Set.of("foo"),
            context.groupMetadataManager.groupsSubscribedToTopic("abc")
        );

        context.replay(GroupCoordinatorRecordHelpers.newConsumerGroupRegularExpressionTombstone(
            "foo",
            "abc*"
        ));

        assertEquals(
            Optional.empty(),
            context.groupMetadataManager.consumerGroup("foo").resolvedRegularExpression("abc*")
        );

        assertEquals(
            Set.of(),
            context.groupMetadataManager.groupsSubscribedToTopic("abc")
        );
    }

    @Test
    public void testReplayConsumerGroupCurrentMemberAssignmentWithCompaction() {
        String groupId = "fooup";
        String memberIdA = "memberIdA";
        String memberIdB = "memberIdB";
        Uuid topicId = Uuid.randomUuid();

        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder().build();

        // This test enacts the following scenario:
        // 1. Member A is assigned partition 0.
        // 2. Member A is unassigned partition 0 [record removed by compaction].
        // 3. Member B is assigned partition 0. 
        // 4. Member A is assigned partition 1. 
        // If record 2 is processed, there are no issues, however with compaction it is possible that 
        // unassignment records are removed. We would like to not fail in these cases.
        // Therefore we will allow assignments to owned partitions as long as the epoch is larger. 

        context.replay(GroupCoordinatorRecordHelpers.newConsumerGroupCurrentAssignmentRecord(groupId, new ConsumerGroupMember.Builder(memberIdA)
            .setState(MemberState.STABLE)
            .setMemberEpoch(11)
            .setPreviousMemberEpoch(10)
            .setAssignedPartitions(toAssignmentWithEpochs(mkAssignment(mkTopicAssignment(topicId, 0)), 11))
            .build()));

        // Partition 0's owner is replaced by member B at epoch 12.
        context.replay(GroupCoordinatorRecordHelpers.newConsumerGroupCurrentAssignmentRecord(groupId, new ConsumerGroupMember.Builder(memberIdB)
            .setState(MemberState.STABLE)
            .setMemberEpoch(12)
            .setPreviousMemberEpoch(11)
            .setAssignedPartitions(toAssignmentWithEpochs(mkAssignment(mkTopicAssignment(topicId, 0)), 12))
            .build()));

        // Partition 0 must remain with member B at epoch 12 even though member A has just been unassigned partition 0.
        context.replay(GroupCoordinatorRecordHelpers.newConsumerGroupCurrentAssignmentRecord(groupId, new ConsumerGroupMember.Builder(memberIdA)
            .setState(MemberState.STABLE)
            .setMemberEpoch(13)
            .setPreviousMemberEpoch(12)
            .setAssignedPartitions(toAssignmentWithEpochs(mkAssignment(mkTopicAssignment(topicId, 1)), 13))
            .build()));

        // Verify partition epochs.
        ConsumerGroup group = context.groupMetadataManager.consumerGroup(groupId);
        assertEquals(12, group.currentPartitionEpoch(topicId, 0));
        assertEquals(13, group.currentPartitionEpoch(topicId, 1));
    }

    @Test
    public void testReplayConsumerGroupCurrentMemberAssignmentUnownedTopicWithCompaction() {
        String groupId = "fooup";
        String memberIdA = "memberIdA";
        String memberIdB = "memberIdB";
        Uuid fooTopicId = Uuid.randomUuid();
        Uuid barTopicId = Uuid.randomUuid();

        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder().build();

        // This test enacts the following scenario:
        // 1. Member A is assigned partition foo-0.
        // 2. Member A is unassigned partition foo-0 [record removed by compaction].
        // 3. Member B is assigned partition foo-0.
        // 4. Member B is unassigned partition foo-0. 
        // 5. Member A is assigned partition bar-0. 
        // This is a legitimate set of assignments but with compaction the unassignment record can be skipped.
        // This can lead to conflicts from updating an owned partition in step 3 and attempting 
        // to remove nonexistent ownership in step 5. We want to ensure removing ownership from a 
        // completely unowned partition in step 5 is allowed.  

        context.replay(GroupCoordinatorRecordHelpers.newConsumerGroupCurrentAssignmentRecord(groupId, new ConsumerGroupMember.Builder(memberIdA)
            .setState(MemberState.STABLE)
            .setMemberEpoch(11)
            .setPreviousMemberEpoch(10)
            .setAssignedPartitions(toAssignmentWithEpochs(mkAssignment(mkTopicAssignment(fooTopicId, 0)), 11))
            .build()));

        // foo-0's owner is replaced by member B at epoch 12.
        context.replay(GroupCoordinatorRecordHelpers.newConsumerGroupCurrentAssignmentRecord(groupId, new ConsumerGroupMember.Builder(memberIdB)
            .setState(MemberState.STABLE)
            .setMemberEpoch(12)
            .setPreviousMemberEpoch(11)
            .setAssignedPartitions(toAssignmentWithEpochs(mkAssignment(mkTopicAssignment(fooTopicId, 0)), 11))
            .build()));

        // foo becomes unowned.
        context.replay(GroupCoordinatorRecordHelpers.newConsumerGroupCurrentAssignmentRecord(groupId, new ConsumerGroupMember.Builder(memberIdB)
            .setState(MemberState.STABLE)
            .setMemberEpoch(13)
            .setPreviousMemberEpoch(12)
            .build()));

        // Member A is unassigned foo-0.
        context.replay(GroupCoordinatorRecordHelpers.newConsumerGroupCurrentAssignmentRecord(groupId, new ConsumerGroupMember.Builder(memberIdA)
            .setState(MemberState.STABLE)
            .setMemberEpoch(14)
            .setPreviousMemberEpoch(13)
            .setAssignedPartitions(toAssignmentWithEpochs(mkAssignment(mkTopicAssignment(barTopicId, 0)), 14))
            .build()));

        // Verify foo-0 is unowned and bar-0 is owned by member A at epoch 14.
        ConsumerGroup group = context.groupMetadataManager.consumerGroup(groupId);
        assertEquals(-1, group.currentPartitionEpoch(fooTopicId, 0));
        assertEquals(14, group.currentPartitionEpoch(barTopicId, 0));
    }
}
