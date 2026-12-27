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
import org.apache.kafka.common.message.JoinGroupResponseData;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.record.internal.RecordBatch;
import org.apache.kafka.coordinator.common.runtime.CoordinatorRecord;
import org.apache.kafka.coordinator.group.Group.GroupType;
import org.apache.kafka.coordinator.group.generated.ConsumerGroupPartitionMetadataKey;
import org.apache.kafka.coordinator.group.generated.ConsumerGroupPartitionMetadataValue;
import org.apache.kafka.coordinator.group.generated.GroupMetadataValue;
import org.apache.kafka.coordinator.group.generated.OffsetCommitKey;
import org.apache.kafka.coordinator.group.generated.OffsetCommitValue;
import org.apache.kafka.coordinator.group.generated.StreamsGroupTopologyValue;
import org.apache.kafka.coordinator.group.modern.consumer.ConsumerGroupMember;
import org.apache.kafka.coordinator.group.modern.consumer.ResolvedRegularExpression;
import org.apache.kafka.coordinator.group.modern.share.ShareGroup.InitMapValue;
import org.apache.kafka.coordinator.group.modern.share.ShareGroupMember;
import org.apache.kafka.coordinator.group.streams.StreamsCoordinatorRecordHelpers;
import org.apache.kafka.coordinator.group.streams.StreamsGroupMember;
import org.apache.kafka.coordinator.group.streams.TasksTuple;
import org.apache.kafka.coordinator.group.streams.TasksTupleWithEpochs;
import org.apache.kafka.coordinator.group.streams.assignor.AssignmentConfigsImpl;
import org.apache.kafka.server.common.ApiMessageAndVersion;
import org.apache.kafka.server.share.persister.InitializeShareGroupStateParameters;
import org.apache.kafka.server.share.persister.PartitionStateData;
import org.apache.kafka.server.share.persister.TopicData;

import org.junit.jupiter.params.provider.Arguments;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Stream;

import static org.apache.kafka.coordinator.group.GroupMetadataManagerTestContext.DEFAULT_CLIENT_ADDRESS;
import static org.apache.kafka.coordinator.group.GroupMetadataManagerTestContext.DEFAULT_CLIENT_ID;
import static org.apache.kafka.coordinator.group.GroupMetadataManagerTestContext.DEFAULT_PROCESS_ID;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * Helpers shared by the {@link GroupMetadataManager} test classes.
 */
final class GroupMetadataManagerTestUtils {

    private GroupMetadataManagerTestUtils() {}

    static StreamsGroupMember.Builder streamsGroupMemberBuilderWithDefaults(String memberId) {
        return new StreamsGroupMember.Builder(memberId)
            .setMemberEpoch(1)
            .setPreviousMemberEpoch(0)
            .setState(org.apache.kafka.coordinator.group.streams.MemberState.STABLE)
            .setRackId(null)
            .setInstanceId(null)
            .setRebalanceTimeoutMs(1500)
            .setAssignedTasks(TasksTupleWithEpochs.EMPTY)
            .setTasksPendingRevocation(TasksTupleWithEpochs.EMPTY)
            .setTopologyEpoch(0)
            .setClientTags(Map.of())
            .setClientId(DEFAULT_CLIENT_ID)
            .setClientHost(DEFAULT_CLIENT_ADDRESS.toString())
            .setProcessId(DEFAULT_PROCESS_ID)
            .setUserEndpoint(null);
    }

    static Map<Uuid, InitMapValue> mkShareGroupStateMap(List<Map.Entry<Uuid, Map.Entry<String, Set<Integer>>>> entries) {
        Map<Uuid, InitMapValue> map = new HashMap<>();
        for (Map.Entry<Uuid, Map.Entry<String, Set<Integer>>> entry : entries) {
            map.put(entry.getKey(), new InitMapValue(entry.getValue().getKey(), entry.getValue().getValue(), 1));
        }
        return map;
    }

    static Map.Entry<Uuid, Map.Entry<String, Set<Integer>>> mkShareGroupStateMetadataEntry(Uuid topicId, String topicName, List<Integer> partitions) {
        return Map.entry(
            topicId,
            Map.entry(topicName, new LinkedHashSet<>(partitions))
        );
    }

    static Stream<CoordinatorRecord> groupReplayRecords(GroupType groupType, String topicName) {
        String groupId = "group-id";
        String memberId = "member-id";
        return switch (groupType) {
            case CLASSIC -> Stream.of(GroupMetadataManagerTestContext.newGroupMetadataRecord(
                groupId,
                new GroupMetadataValue().setProtocolType("consumer").setGeneration(1)
            ));
            case CONSUMER -> {
                ConsumerGroupMember member = new ConsumerGroupMember.Builder(memberId)
                    .setSubscribedTopicNames(List.of(topicName))
                    .setMemberEpoch(10)
                    .build();
                yield Stream.of(
                    GroupCoordinatorRecordHelpers.newConsumerGroupMemberSubscriptionRecord(groupId, member),
                    GroupCoordinatorRecordHelpers.newConsumerGroupEpochRecord(groupId, 10, 0),
                    CoordinatorRecord.record(
                        new ConsumerGroupPartitionMetadataKey().setGroupId(groupId),
                        new ApiMessageAndVersion(new ConsumerGroupPartitionMetadataValue(), (short) 0)
                    ),
                    GroupCoordinatorRecordHelpers.newConsumerGroupTargetAssignmentRecord(groupId, memberId, Map.of()),
                    GroupCoordinatorRecordHelpers.newConsumerGroupTargetAssignmentMetadataRecord(groupId, 10, 12345L),
                    GroupCoordinatorRecordHelpers.newConsumerGroupCurrentAssignmentRecord(groupId, member),
                    GroupCoordinatorRecordHelpers.newConsumerGroupRegularExpressionRecord(
                        groupId,
                        topicName + ".*",
                        new ResolvedRegularExpression(Set.of(topicName), 1, 12345L)
                    )
                );
            }
            case SHARE -> {
                ShareGroupMember member = new ShareGroupMember.Builder(memberId)
                    .setSubscribedTopicNames(List.of(topicName))
                    .setMemberEpoch(10)
                    .build();
                yield Stream.of(
                    GroupCoordinatorRecordHelpers.newShareGroupMemberSubscriptionRecord(groupId, member),
                    GroupCoordinatorRecordHelpers.newShareGroupEpochRecord(groupId, 10, 0),
                    GroupCoordinatorRecordHelpers.newShareGroupTargetAssignmentRecord(groupId, memberId, Map.of()),
                    GroupCoordinatorRecordHelpers.newShareGroupTargetAssignmentMetadataRecord(groupId, 10, 12345L),
                    GroupCoordinatorRecordHelpers.newShareGroupCurrentAssignmentRecord(groupId, member),
                    GroupCoordinatorRecordHelpers.newShareGroupStatePartitionMetadataRecord(
                        groupId,
                        Map.of(),
                        Map.of(Uuid.ZERO_UUID, new InitMapValue(topicName, Set.of(0), 1)),
                        Map.of()
                    )
                );
            }
            case STREAMS -> {
                StreamsGroupMember member = GroupMetadataManagerTestContext.streamsGroupMemberBuilderWithDefaults(memberId)
                    .setMemberEpoch(10)
                    .setPreviousMemberEpoch(9)
                    .build();
                yield Stream.of(
                    StreamsCoordinatorRecordHelpers.newStreamsGroupMemberRecord(groupId, member),
                    StreamsCoordinatorRecordHelpers.newStreamsGroupMetadataRecord(groupId, 10, 0, 0, AssignmentConfigsImpl.DEFAULT, 0, 0),
                    StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentRecord(
                        groupId,
                        memberId,
                        new TasksTuple(Map.of(), Map.of(), Map.of())
                    ),
                    StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentMetadataRecord(groupId, 10, 12345L),
                    StreamsCoordinatorRecordHelpers.newStreamsGroupCurrentAssignmentRecord(groupId, member),
                    StreamsCoordinatorRecordHelpers.newStreamsGroupTopologyRecord(
                        groupId,
                        new StreamsGroupTopologyValue()
                            .setEpoch(10)
                            .setSubtopologies(List.of(new StreamsGroupTopologyValue.Subtopology()
                                .setSubtopologyId("subtopology")
                                .setSourceTopics(List.of(topicName))))
                    )
                );
            }
            default -> throw new IllegalArgumentException("Unexpected group type " + groupType);
        };
    }

    static Stream<Arguments> groupRecordsWithOtherGroupType(GroupType groupType) {
        return Stream.of("classic", "simple", "consumer", "share", "streams")
            .filter(previousGroupType -> !previousGroupType.equals(groupType.toString()))
            .flatMap(previousGroupType -> groupReplayRecords(groupType, "new-topic")
                .map(record -> Arguments.of(previousGroupType, record)));
    }

    static void assertReplayWithOtherGroupType(String previousGroupType, GroupType groupType, CoordinatorRecord record) {
        String groupId = "group-id";
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder().build();
        if (previousGroupType.equals("simple")) {
            OffsetMetadataManager offsets = new OffsetMetadataManager.Builder()
                .withSnapshotRegistry(context.snapshotRegistry)
                .withGroupMetadataManager(context.groupMetadataManager)
                .withGroupCoordinatorConfig(GroupCoordinatorConfig.fromProps(Map.of()))
                .withGroupCoordinatorMetricsShard(context.metrics)
                .build();
            OffsetCommitKey key = new OffsetCommitKey().setGroup(groupId).setTopic("old-topic").setPartition(0);
            offsets.replay(0, RecordBatch.NO_PRODUCER_ID, key, new OffsetCommitValue().setOffset(10));
            offsets.replay(1, RecordBatch.NO_PRODUCER_ID, key, null);
            assertTrue(context.groupMetadataManager.getOrMaybeCreateClassicGroup(groupId, false).isSimpleGroup());
            context.snapshotRegistry.idempotentCreateSnapshot(++context.lastWrittenOffset);
        } else {
            groupReplayRecords(GroupType.parse(previousGroupType), "old-topic").forEach(context::replay);
        }
        if (!previousGroupType.equals("classic") && !previousGroupType.equals("simple")) {
            assertEquals(Set.of(groupId), context.groupMetadataManager.groupsSubscribedToTopic("old-topic"));
        }
        if (previousGroupType.equals("share")) {
            assertNotNull(context.groupMetadataManager.shareGroupStatePartitionMetadata().get(groupId));
        }
        context.commit();

        context.replay(record);
        if (record.value() == null) {
            assertThrows(GroupIdNotFoundException.class, () -> context.groupMetadataManager.group(groupId));
        } else {
            assertEquals(groupType, context.groupMetadataManager.group(groupId).type());
        }
        assertEquals(Set.of(), context.groupMetadataManager.groupsSubscribedToTopic("old-topic"));
        if (previousGroupType.equals("share")) {
            assertFalse(context.groupMetadataManager.shareGroupStatePartitionMetadata().containsKey(groupId));
        }
    }

    static List<String> verifyClassicGroupJoinResponses(
        List<GroupMetadataManagerTestContext.JoinResult> joinResults,
        int expectedSuccessCount,
        Errors expectedFailure
    ) {
        int successCount = 0;
        List<String> memberIds = new ArrayList<>();
        for (GroupMetadataManagerTestContext.JoinResult joinResult : joinResults) {
            if (!joinResult.joinFuture.isDone()) {
                fail("All responseFutures should be completed.");
            }
            try {
                JoinGroupResponseData joinResponse = joinResult.joinFuture.get();
                if (joinResponse.errorCode() == Errors.NONE.code()) {
                    successCount++;
                } else {
                    assertEquals(expectedFailure.code(), joinResponse.errorCode());
                }
                memberIds.add(joinResponse.memberId());
            } catch (Exception e) {
                fail("Unexpected exception: " + e.getMessage());
            }
        }

        assertEquals(expectedSuccessCount, successCount);
        return memberIds;
    }

    static void verifyShareGroupHeartbeatInitializeRequest(
        Optional<InitializeShareGroupStateParameters> initRequest,
        Map<Uuid, Set<Integer>> expectedTopicPartitionsMap,
        String groupId,
        int stateEpoch,
        boolean shouldExist
    ) {
        // Brand-new topics are expected to use the uninitialized (-1) start offset.
        verifyShareGroupHeartbeatInitializeRequest(initRequest, expectedTopicPartitionsMap, Map.of(), groupId, stateEpoch, shouldExist);
    }

    static void verifyShareGroupHeartbeatInitializeRequest(
        Optional<InitializeShareGroupStateParameters> initRequest,
        Map<Uuid, Set<Integer>> expectedTopicPartitionsMap,
        Map<Uuid, Long> expectedStartOffsetByTopic,
        String groupId,
        int stateEpoch,
        boolean shouldExist
    ) {
        if (shouldExist) {
            assertTrue(initRequest.isPresent());
            InitializeShareGroupStateParameters request = initRequest.get();
            assertEquals(groupId, request.groupTopicPartitionData().groupId());
            Map<Uuid, Set<Integer>> actualTopicPartitionsMap = new HashMap<>();
            for (TopicData<PartitionStateData> topicData : request.groupTopicPartitionData().topicsData()) {
                long expectedStartOffset = expectedStartOffsetByTopic.getOrDefault(topicData.topicId(), -1L);
                actualTopicPartitionsMap.computeIfAbsent(topicData.topicId(), k -> new HashSet<>())
                    .addAll(topicData.partitions().stream().map(partitionData -> {
                        assertEquals(stateEpoch, partitionData.stateEpoch());
                        assertEquals(expectedStartOffset, partitionData.startOffset());
                        return partitionData.partition();
                    }).toList());
            }
            assertEquals(expectedTopicPartitionsMap, actualTopicPartitionsMap);
        } else {
            assertTrue(initRequest.isEmpty());
        }
    }
}
