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
import org.apache.kafka.common.message.ShareGroupHeartbeatRequestData;
import org.apache.kafka.coordinator.common.runtime.CoordinatorMetadataImage;
import org.apache.kafka.coordinator.common.runtime.CoordinatorRecord;
import org.apache.kafka.coordinator.common.runtime.MetadataImageBuilder;
import org.apache.kafka.coordinator.group.assignor.AdaptiveShareAssignor;
import org.apache.kafka.coordinator.group.assignor.PartitionLoad;
import org.apache.kafka.coordinator.group.generated.ShareGroupStatePartitionMetadataKey;
import org.apache.kafka.coordinator.group.generated.ShareGroupStatePartitionMetadataValue;
import org.apache.kafka.coordinator.group.modern.MemberState;
import org.apache.kafka.coordinator.group.modern.share.ShareGroup;
import org.apache.kafka.coordinator.group.modern.share.ShareGroupBuilder;
import org.apache.kafka.coordinator.group.modern.share.ShareGroupMember;
import org.apache.kafka.server.common.TopicIdPartition;

import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.apache.kafka.coordinator.group.AssignmentTestUtil.mkAssignment;
import static org.apache.kafka.coordinator.group.AssignmentTestUtil.mkTopicAssignment;
import static org.apache.kafka.coordinator.group.GroupMetadataManagerTestContext.DEFAULT_CLIENT_ADDRESS;
import static org.apache.kafka.coordinator.group.GroupMetadataManagerTestContext.DEFAULT_CLIENT_ID;
import static org.apache.kafka.coordinator.group.Utils.computeGroupHash;
import static org.apache.kafka.coordinator.group.Utils.computeTopicHash;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class AdaptiveShareGroupHeartbeatTest {
    private static final String GROUP_ID = "share-group";
    private static final String TOPIC_NAME = "t1";
    private static final Uuid TOPIC_ID = Uuid.randomUuid();

    @Test
    public void testHeartbeatBumpsGroupEpochWhenLoadMovesMembers() {
        CoordinatorMetadataImage metadataImage = new MetadataImageBuilder()
            .addTopic(TOPIC_ID, TOPIC_NAME, 2)
            .buildCoordinatorMetadataImage();
        long metadataHash = computeGroupHash(Map.of(TOPIC_NAME, computeTopicHash(TOPIC_NAME, metadataImage)));

        AdaptiveShareAssignor assignor = new AdaptiveShareAssignor(1000, 30_000, 20);
        // Partition 1 has records waiting for its only member; partition 0 has two members and no records.
        assignor.loadSource((groupId, partitions) -> Map.of(
            new TopicIdPartition(TOPIC_ID, 0), new PartitionLoad(0, 0, 0),
            new TopicIdPartition(TOPIC_ID, 1), new PartitionLoad(1000, 10, 1)));

        ShareGroupBuilder group = new ShareGroupBuilder(GROUP_ID, 10)
            .withAssignmentEpoch(10)
            .withMetadataHash(metadataHash);
        Map.of("member-a", 0, "member-b", 0, "member-c", 1).forEach((memberId, partition) -> group
            .withMember(new ShareGroupMember.Builder(memberId)
                .setState(MemberState.STABLE)
                .setMemberEpoch(10)
                .setPreviousMemberEpoch(9)
                .setClientId(DEFAULT_CLIENT_ID)
                .setClientHost(DEFAULT_CLIENT_ADDRESS.toString())
                .setSubscribedTopicNames(List.of(TOPIC_NAME))
                .setAssignedPartitions(mkAssignment(mkTopicAssignment(TOPIC_ID, partition)))
                .build())
            .withAssignment(memberId, mkAssignment(mkTopicAssignment(TOPIC_ID, partition))));

        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withConfig(GroupCoordinatorConfig.SHARE_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, false)
            .withConfig(GroupCoordinatorConfig.SHARE_GROUP_ASSIGNMENT_INTERVAL_MS_CONFIG, 0)
            .withShareGroupAssignor(assignor)
            .withMetadataImage(metadataImage)
            .withShareGroup(group)
            .build();
        context.groupMetadataManager.replay(
            new ShareGroupStatePartitionMetadataKey().setGroupId(GROUP_ID),
            new ShareGroupStatePartitionMetadataValue()
                .setInitializingTopics(List.of())
                .setInitializedTopics(List.of(new ShareGroupStatePartitionMetadataValue.TopicPartitionsInfo()
                    .setTopicId(TOPIC_ID)
                    .setTopicName(TOPIC_NAME)
                    .setPartitions(List.of(0, 1))))
                .setDeletingTopics(List.of()));

        // One sample is not enough evidence, and the next sample is not due yet.
        assertEquals(List.of(), heartbeat(context, "member-a"));
        context.time.sleep(999);
        assertEquals(List.of(), heartbeat(context, "member-b"));

        context.time.sleep(1);
        List<CoordinatorRecord> records = heartbeat(context, "member-c");
        assertTrue(records.contains(GroupCoordinatorRecordHelpers.newShareGroupEpochRecord(GROUP_ID, 11, metadataHash)));

        ShareGroup shareGroup = context.groupMetadataManager.shareGroup(GROUP_ID);
        assertEquals(11, shareGroup.assignmentEpoch());
        Map<Integer, Integer> members = new HashMap<>();
        shareGroup.targetAssignment().values().forEach(assignment ->
            assignment.partitions().get(TOPIC_ID).forEach(partition -> members.merge(partition, 1, Integer::sum)));
        assertEquals(Map.of(0, 1, 1, 2), members);
    }

    private static List<CoordinatorRecord> heartbeat(GroupMetadataManagerTestContext context, String memberId) {
        return context.shareGroupHeartbeat(new ShareGroupHeartbeatRequestData()
            .setGroupId(GROUP_ID)
            .setMemberId(memberId)
            .setMemberEpoch(10)).records();
    }
}
