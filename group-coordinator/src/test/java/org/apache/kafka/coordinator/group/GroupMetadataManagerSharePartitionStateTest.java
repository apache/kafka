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
import org.apache.kafka.common.errors.GroupNotEmptyException;
import org.apache.kafka.common.message.AlterShareGroupOffsetsRequestData;
import org.apache.kafka.common.message.AlterShareGroupOffsetsResponseData;
import org.apache.kafka.common.message.DeleteShareGroupOffsetsRequestData;
import org.apache.kafka.common.message.DeleteShareGroupOffsetsResponseData;
import org.apache.kafka.common.message.DeleteShareGroupStateRequestData;
import org.apache.kafka.common.message.ShareGroupHeartbeatRequestData;
import org.apache.kafka.common.message.ShareGroupHeartbeatResponseData;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.utils.MockTime;
import org.apache.kafka.coordinator.common.runtime.CoordinatorMetadataDelta;
import org.apache.kafka.coordinator.common.runtime.CoordinatorMetadataImage;
import org.apache.kafka.coordinator.common.runtime.CoordinatorRecord;
import org.apache.kafka.coordinator.common.runtime.CoordinatorResult;
import org.apache.kafka.coordinator.common.runtime.MetadataImageBuilder;
import org.apache.kafka.coordinator.group.api.assignor.GroupAssignment;
import org.apache.kafka.coordinator.group.generated.ShareGroupMetadataKey;
import org.apache.kafka.coordinator.group.generated.ShareGroupMetadataValue;
import org.apache.kafka.coordinator.group.generated.ShareGroupStatePartitionMetadataKey;
import org.apache.kafka.coordinator.group.generated.ShareGroupStatePartitionMetadataValue;
import org.apache.kafka.coordinator.group.modern.MemberAssignmentImpl;
import org.apache.kafka.coordinator.group.modern.MemberState;
import org.apache.kafka.coordinator.group.modern.share.ShareGroup;
import org.apache.kafka.coordinator.group.modern.share.ShareGroup.InitMapValue;
import org.apache.kafka.coordinator.group.modern.share.ShareGroupBuilder;
import org.apache.kafka.coordinator.group.modern.share.ShareGroupMember;
import org.apache.kafka.server.common.ApiMessageAndVersion;
import org.apache.kafka.server.share.persister.DeleteShareGroupStateParameters;
import org.apache.kafka.server.share.persister.InitializeShareGroupStateParameters;
import org.apache.kafka.server.share.persister.PartitionFactory;
import org.apache.kafka.server.share.persister.PartitionIdData;
import org.apache.kafka.server.share.persister.PartitionStateData;
import org.apache.kafka.server.share.persister.TopicData;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.apache.kafka.coordinator.group.Assertions.assertRecordEquals;
import static org.apache.kafka.coordinator.group.Assertions.assertRecordsEquals;
import static org.apache.kafka.coordinator.group.GroupCoordinatorRecordHelpers.newShareGroupStatePartitionMetadataRecord;
import static org.apache.kafka.coordinator.group.GroupMetadataManagerTestContext.DEFAULT_CLIENT_ADDRESS;
import static org.apache.kafka.coordinator.group.GroupMetadataManagerTestContext.DEFAULT_CLIENT_ID;
import static org.apache.kafka.coordinator.group.GroupMetadataManagerTestUtils.mkShareGroupStateMap;
import static org.apache.kafka.coordinator.group.GroupMetadataManagerTestUtils.mkShareGroupStateMetadataEntry;
import static org.apache.kafka.coordinator.group.GroupMetadataManagerTestUtils.verifyShareGroupHeartbeatInitializeRequest;
import static org.apache.kafka.coordinator.group.metrics.GroupCoordinatorMetrics.SHARE_GROUP_REBALANCES_SENSOR_NAME;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Tests initializing and deleting share partition state, and changing share group offsets in {@link GroupMetadataManager}.
 */
public class GroupMetadataManagerSharePartitionStateTest {

    @Test
    public void testShareGroupDeleteTombstones() {
        String groupId = "share-group-id";
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withShareGroup(new ShareGroupBuilder(groupId, 10))
            .build();

        List<CoordinatorRecord> expectedRecords = List.of(
            GroupCoordinatorRecordHelpers.newShareGroupTargetAssignmentMetadataTombstoneRecord(groupId),
            GroupCoordinatorRecordHelpers.newShareGroupStatePartitionMetadataTombstoneRecord(groupId),
            GroupCoordinatorRecordHelpers.newShareGroupEpochTombstoneRecord(groupId)
        );
        List<CoordinatorRecord> records = new ArrayList<>();
        context.groupMetadataManager.createGroupTombstoneRecordsAndCancelTimers("share-group-id", records);
        assertEquals(expectedRecords, records);
    }

    @Test
    public void testShareGroupDeleteRequestNoDeletingTopics() {
        MockPartitionAssignor assignor = new MockPartitionAssignor("range");
        assignor.prepareGroupAssignment(new GroupAssignment(Map.of()));
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withConfig(GroupCoordinatorConfig.CONSUMER_GROUP_ASSIGNORS_CONFIG, List.of(assignor))
            .build();

        Uuid t1Uuid = Uuid.randomUuid();
        Uuid t2Uuid = Uuid.randomUuid();
        String t1Name = "t1";
        String t2Name = "t2";

        String groupId = "share-group";
        ShareGroup shareGroup = mock(ShareGroup.class);
        when(shareGroup.groupId()).thenReturn(groupId);
        when(shareGroup.isEmpty()).thenReturn(false);

        CoordinatorMetadataImage image = new MetadataImageBuilder()
            .addTopic(t1Uuid, t1Name, 2)
            .addTopic(t2Uuid, t2Name, 2)
            .buildCoordinatorMetadataImage();

        context.groupMetadataManager.onMetadataUpdate(image.emptyDelta(), image);

        context.replay(GroupCoordinatorRecordHelpers.newShareGroupEpochRecord(groupId, 0, 0));

        context.replay(
            GroupCoordinatorRecordHelpers.newShareGroupStatePartitionMetadataRecord(
                groupId,
                Map.of(t1Uuid, new InitMapValue(t1Name, Set.of(0, 1), 1)),
                Map.of(t2Uuid, new InitMapValue(t2Name, Set.of(0, 1), 1)),
                Map.of()
            )
        );

        context.commit();

        Map<Uuid, Set<Integer>> expectedTopicPartitionMap = Map.of(
            t1Uuid, Set.of(0, 1),
            t2Uuid, Set.of(0, 1)
        );

        List<CoordinatorRecord> expectedRecords = List.of(
            newShareGroupStatePartitionMetadataRecord(
                groupId,
                Map.of(),
                Map.of(),
                Map.of(t1Uuid, t1Name, t2Uuid, t2Name)
            )
        );

        List<CoordinatorRecord> records = new ArrayList<>();
        Optional<DeleteShareGroupStateParameters> params = context.groupMetadataManager.shareGroupBuildPartitionDeleteRequest(groupId, records);
        verifyShareGroupDeleteRequest(
            params,
            expectedTopicPartitionMap,
            groupId,
            true
        );
        assertRecordsEquals(expectedRecords, records);
    }

    @Test
    public void testShareGroupDeleteRequestWithAlreadyDeletingTopics() {
        MockPartitionAssignor assignor = new MockPartitionAssignor("range");
        assignor.prepareGroupAssignment(new GroupAssignment(Map.of()));
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withConfig(GroupCoordinatorConfig.CONSUMER_GROUP_ASSIGNORS_CONFIG, List.of(assignor))
            .build();

        Uuid t1Uuid = Uuid.randomUuid();
        Uuid t2Uuid = Uuid.randomUuid();
        Uuid t3Uuid = Uuid.randomUuid();
        String t1Name = "t1";
        String t2Name = "t2";
        String t3Name = "t3";

        String groupId = "share-group";
        ShareGroup shareGroup = mock(ShareGroup.class);
        when(shareGroup.groupId()).thenReturn(groupId);
        when(shareGroup.isEmpty()).thenReturn(false);

        CoordinatorMetadataImage image = new MetadataImageBuilder()
            .addTopic(t1Uuid, t1Name, 2)
            .addTopic(t2Uuid, t2Name, 2)
            .addTopic(t3Uuid, t3Name, 2)
            .buildCoordinatorMetadataImage();

        context.groupMetadataManager.onMetadataUpdate(image.emptyDelta(), image);

        context.replay(GroupCoordinatorRecordHelpers.newShareGroupEpochRecord(groupId, 0, 0));

        context.replay(
            GroupCoordinatorRecordHelpers.newShareGroupStatePartitionMetadataRecord(
                groupId,
                Map.of(t1Uuid, new InitMapValue(t1Name, Set.of(0, 1), 1)),
                Map.of(t2Uuid, new InitMapValue(t2Name, Set.of(0, 1), 1)),
                Map.of(t3Uuid, t3Name)
            )
        );

        context.commit();

        Map<Uuid, Set<Integer>> expectedTopicPartitionMap = Map.of(
            t1Uuid, Set.of(0, 1),
            t2Uuid, Set.of(0, 1),
            t3Uuid, Set.of(0, 1)
        );

        List<CoordinatorRecord> expectedRecords = List.of(
            newShareGroupStatePartitionMetadataRecord(
                groupId,
                Map.of(),
                Map.of(),
                Map.of(t1Uuid, t1Name, t2Uuid, t2Name, t3Uuid, t3Name)  // Existing deleting topics should be included here.
            )
        );

        List<CoordinatorRecord> records = new ArrayList<>();
        Optional<DeleteShareGroupStateParameters> params = context.groupMetadataManager.shareGroupBuildPartitionDeleteRequest(groupId, records);
        verifyShareGroupDeleteRequest(
            params,
            expectedTopicPartitionMap,
            groupId,
            true
        );
        assertRecordsEquals(expectedRecords, records);
    }

    @Test
    public void testShareGroupDeleteRequestWithAlreadyDeletingTopicsButNotInMetadata() {
        MockPartitionAssignor assignor = new MockPartitionAssignor("range");
        assignor.prepareGroupAssignment(new GroupAssignment(Map.of()));
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withConfig(GroupCoordinatorConfig.CONSUMER_GROUP_ASSIGNORS_CONFIG, List.of(assignor))
            .build();

        Uuid t1Uuid = Uuid.randomUuid();
        Uuid t2Uuid = Uuid.randomUuid();
        Uuid t3Uuid = Uuid.randomUuid();
        String t1Name = "t1";
        String t2Name = "t2";
        String t3Name = "t3";

        String groupId = "share-group";
        ShareGroup shareGroup = mock(ShareGroup.class);
        when(shareGroup.groupId()).thenReturn(groupId);
        when(shareGroup.isEmpty()).thenReturn(false);

        CoordinatorMetadataImage image = new MetadataImageBuilder()
            .addTopic(t1Uuid, t1Name, 2)
            .addTopic(t2Uuid, t2Name, 2)
//            .addTopic(t3Uuid, t3Name, 2)  // Simulate deleting topic not present in metadata image.
            .buildCoordinatorMetadataImage();

        CoordinatorMetadataDelta delta = image.emptyDelta();
        context.groupMetadataManager.onMetadataUpdate(delta, image);

        context.replay(GroupCoordinatorRecordHelpers.newShareGroupEpochRecord(groupId, 0, 0));

        context.replay(
            GroupCoordinatorRecordHelpers.newShareGroupStatePartitionMetadataRecord(
                groupId,
                Map.of(t1Uuid, new InitMapValue(t1Name, Set.of(0, 1), 1)),
                Map.of(t2Uuid, new InitMapValue(t2Name, Set.of(0, 1), 1)),
                Map.of(t3Uuid, t3Name)
            )
        );

        context.commit();

        Map<Uuid, Set<Integer>> expectedTopicPartitionMap = Map.of(
            t1Uuid, Set.of(0, 1),
            t2Uuid, Set.of(0, 1)
        );

        List<CoordinatorRecord> expectedRecords = List.of(
            newShareGroupStatePartitionMetadataRecord(
                groupId,
                Map.of(),
                Map.of(),
                Map.of(t1Uuid, t1Name, t2Uuid, t2Name)  // Existing deleting topics should be ignored.
            )
        );

        List<CoordinatorRecord> records = new ArrayList<>();
        Optional<DeleteShareGroupStateParameters> params = context.groupMetadataManager.shareGroupBuildPartitionDeleteRequest(groupId, records);
        verifyShareGroupDeleteRequest(
            params,
            expectedTopicPartitionMap,
            groupId,
            true
        );
        assertRecordsEquals(expectedRecords, records);
    }

    @Test
    public void testShareGroupDeleteRequestWithAlreadyDeletingTopicsButMetadataIsEmpty() {
        MockPartitionAssignor assignor = new MockPartitionAssignor("range");
        assignor.prepareGroupAssignment(new GroupAssignment(Map.of()));
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withConfig(GroupCoordinatorConfig.CONSUMER_GROUP_ASSIGNORS_CONFIG, List.of(assignor))
            .build();

        Uuid t1Uuid = Uuid.randomUuid();
        Uuid t2Uuid = Uuid.randomUuid();
        Uuid t3Uuid = Uuid.randomUuid();
        String t1Name = "t1";
        String t2Name = "t2";
        String t3Name = "t3";

        String groupId = "share-group";
        ShareGroup shareGroup = mock(ShareGroup.class);
        when(shareGroup.groupId()).thenReturn(groupId);
        when(shareGroup.isEmpty()).thenReturn(false);

        CoordinatorMetadataImage image = CoordinatorMetadataImage.EMPTY;
        CoordinatorMetadataDelta delta = image.emptyDelta();
        context.groupMetadataManager.onMetadataUpdate(delta, image);

        context.replay(GroupCoordinatorRecordHelpers.newShareGroupEpochRecord(groupId, 0, 0));

        context.replay(
            GroupCoordinatorRecordHelpers.newShareGroupStatePartitionMetadataRecord(
                groupId,
                Map.of(t1Uuid, new InitMapValue(t1Name, Set.of(0, 1), 1)),
                Map.of(t2Uuid, new InitMapValue(t2Name, Set.of(0, 1), 1)),
                Map.of(t3Uuid, t3Name)
            )
        );

        context.commit();

        Map<Uuid, Set<Integer>> expectedTopicPartitionMap = Map.of(
            t1Uuid, Set.of(0, 1),
            t2Uuid, Set.of(0, 1)
        );

        List<CoordinatorRecord> expectedRecords = List.of(
            newShareGroupStatePartitionMetadataRecord(
                groupId,
                Map.of(),
                Map.of(),
                Map.of(t1Uuid, t1Name, t2Uuid, t2Name)  // Existing deleting topics should be ignored.
            )
        );

        List<CoordinatorRecord> records = new ArrayList<>();
        Optional<DeleteShareGroupStateParameters> params = context.groupMetadataManager.shareGroupBuildPartitionDeleteRequest(groupId, records);
        verifyShareGroupDeleteRequest(
            params,
            expectedTopicPartitionMap,
            groupId,
            true
        );
        assertRecordsEquals(expectedRecords, records);
    }

    @Test
    public void testSharePartitionsEligibleForOffsetDeletionSuccess() {
        MockPartitionAssignor assignor = new MockPartitionAssignor("range");
        assignor.prepareGroupAssignment(new GroupAssignment(Map.of()));
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withShareGroupAssignor(assignor)
            .build();

        String groupId = "share-group";
        String topicName1 = "topic-1";
        String topicName2 = "topic-2";
        Uuid topicId1 = Uuid.randomUuid();
        Uuid topicId2 = Uuid.randomUuid();

        CoordinatorMetadataImage image = new MetadataImageBuilder()
            .addTopic(topicId1, topicName1, 3)
            .addTopic(topicId2, topicName2, 2)
            .buildCoordinatorMetadataImage();

        context.groupMetadataManager.onMetadataUpdate(mock(CoordinatorMetadataDelta.class), image);

        context.replay(GroupCoordinatorRecordHelpers.newShareGroupEpochRecord(groupId, 0, 0));

        context.replay(
            GroupCoordinatorRecordHelpers.newShareGroupStatePartitionMetadataRecord(
                groupId,
                Map.of(),
                Map.of(
                    topicId1, new InitMapValue(topicName1, Set.of(0, 1, 2), 1),
                    topicId2, new InitMapValue(topicName2, Set.of(0, 1), 1)
                ),
                Map.of()
            )
        );

        context.commit();

        List<DeleteShareGroupStateRequestData.DeleteStateData> expectedResult = List.of(
            new DeleteShareGroupStateRequestData.DeleteStateData()
                .setTopicId(topicId1)
                .setPartitions(List.of(
                    new DeleteShareGroupStateRequestData.PartitionData()
                        .setPartition(0),
                    new DeleteShareGroupStateRequestData.PartitionData()
                        .setPartition(1),
                    new DeleteShareGroupStateRequestData.PartitionData()
                        .setPartition(2)
                )),
            new DeleteShareGroupStateRequestData.DeleteStateData()
                .setTopicId(topicId2)
                .setPartitions(List.of(
                    new DeleteShareGroupStateRequestData.PartitionData()
                        .setPartition(0),
                    new DeleteShareGroupStateRequestData.PartitionData()
                        .setPartition(1)
                ))
        );

        List<CoordinatorRecord> expectedRecords = List.of(
            newShareGroupStatePartitionMetadataRecord(
                groupId,
                Map.of(),
                Map.of(),
                Map.of(topicId1, topicName1, topicId2, topicName2)
            )
        );

        DeleteShareGroupOffsetsRequestData requestData = new DeleteShareGroupOffsetsRequestData()
            .setGroupId(groupId)
            .setTopics(List.of(
                new DeleteShareGroupOffsetsRequestData.DeleteShareGroupOffsetsRequestTopic()
                    .setTopicName(topicName1),
                new DeleteShareGroupOffsetsRequestData.DeleteShareGroupOffsetsRequestTopic()
                    .setTopicName(topicName2)
            ));
        List<DeleteShareGroupOffsetsResponseData.DeleteShareGroupOffsetsResponseTopic> errorTopicResponseList = new ArrayList<>();

        List<CoordinatorRecord> records = new ArrayList<>();

        List<DeleteShareGroupStateRequestData.DeleteStateData> result =
            context.groupMetadataManager.sharePartitionsEligibleForOffsetDeletion(groupId, requestData, errorTopicResponseList, records);

        assertTrue(errorTopicResponseList.isEmpty());
        assertEquals(expectedResult, result);
        assertRecordsEquals(expectedRecords, records);
    }

    @Test
    public void testSharePartitionsEligibleForOffsetDeletionContainsDeletingTopics() {
        MockPartitionAssignor assignor = new MockPartitionAssignor("range");
        assignor.prepareGroupAssignment(new GroupAssignment(Map.of()));
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withShareGroupAssignor(assignor)
            .build();

        String groupId = "share-group";
        String topicName1 = "topic-1";
        String topicName2 = "topic-2";
        String topicName3 = "topic-3";
        String topicName4 = "topic-4";
        Uuid topicId1 = Uuid.randomUuid();
        Uuid topicId2 = Uuid.randomUuid();
        Uuid topicId3 = Uuid.randomUuid();
        Uuid topicId4 = Uuid.randomUuid();

        CoordinatorMetadataImage image = new MetadataImageBuilder()
            .addTopic(topicId1, topicName1, 3)
            .addTopic(topicId2, topicName2, 2)
            .addTopic(topicId3, topicName3, 2)
            .addTopic(topicId4, topicName4, 2)
            .buildCoordinatorMetadataImage();

        context.groupMetadataManager.onMetadataUpdate(mock(CoordinatorMetadataDelta.class), image);

        context.replay(GroupCoordinatorRecordHelpers.newShareGroupEpochRecord(groupId, 0, 0));

        context.replay(
            GroupCoordinatorRecordHelpers.newShareGroupStatePartitionMetadataRecord(
                groupId,
                Map.of(),
                Map.of(
                    topicId1, new InitMapValue(topicName1, Set.of(0, 1, 2), 1),
                    topicId2, new InitMapValue(topicName2, Set.of(0, 1), 1)
                ),
                Map.of(
                    topicId3, topicName3,
                    topicId4, topicName4
                )
            )
        );

        context.commit();

        // Because "topic-4" not a part of the request data, it will not be added to the result, even though it is part
        // of the deletingTopics set. "topic-3" isn't currently initialized for the group, but since it is part of the
        // deletingTopics set, it will still be included in the result and tried to get deleted by the persister.
        List<DeleteShareGroupStateRequestData.DeleteStateData> expectedResult = List.of(
            new DeleteShareGroupStateRequestData.DeleteStateData()
                .setTopicId(topicId1)
                .setPartitions(List.of(
                    new DeleteShareGroupStateRequestData.PartitionData()
                        .setPartition(0),
                    new DeleteShareGroupStateRequestData.PartitionData()
                        .setPartition(1),
                    new DeleteShareGroupStateRequestData.PartitionData()
                        .setPartition(2)
                )),
            new DeleteShareGroupStateRequestData.DeleteStateData()
                .setTopicId(topicId2)
                .setPartitions(List.of(
                    new DeleteShareGroupStateRequestData.PartitionData()
                        .setPartition(0),
                    new DeleteShareGroupStateRequestData.PartitionData()
                        .setPartition(1)
                )),
            new DeleteShareGroupStateRequestData.DeleteStateData()
                .setTopicId(topicId3)
                .setPartitions(List.of(
                    new DeleteShareGroupStateRequestData.PartitionData()
                        .setPartition(0),
                    new DeleteShareGroupStateRequestData.PartitionData()
                        .setPartition(1)
                ))
        );

        // The ShareGroupStatePartitionMetadata record will contain all 4 topics in the deletingTopics list
        List<CoordinatorRecord> expectedRecords = List.of(
            newShareGroupStatePartitionMetadataRecord(
                groupId,
                Map.of(),
                Map.of(),
                Map.of(
                    topicId1, topicName1,
                    topicId2, topicName2,
                    topicId3, topicName3,
                    topicId4, topicName4
                )
            )
        );

        DeleteShareGroupOffsetsRequestData requestData = new DeleteShareGroupOffsetsRequestData()
            .setGroupId(groupId)
            .setTopics(List.of(
                new DeleteShareGroupOffsetsRequestData.DeleteShareGroupOffsetsRequestTopic()
                    .setTopicName(topicName1),
                new DeleteShareGroupOffsetsRequestData.DeleteShareGroupOffsetsRequestTopic()
                    .setTopicName(topicName2),
                new DeleteShareGroupOffsetsRequestData.DeleteShareGroupOffsetsRequestTopic()
                    .setTopicName(topicName3)
            ));
        List<DeleteShareGroupOffsetsResponseData.DeleteShareGroupOffsetsResponseTopic> errorTopicResponseList = new ArrayList<>();

        List<CoordinatorRecord> records = new ArrayList<>();

        List<DeleteShareGroupStateRequestData.DeleteStateData> result =
            context.groupMetadataManager.sharePartitionsEligibleForOffsetDeletion(groupId, requestData, errorTopicResponseList, records);

        assertTrue(errorTopicResponseList.isEmpty());
        assertEquals(expectedResult, result);
        assertRecordsEquals(expectedRecords, records);
    }

    @Test
    public void testSharePartitionsEligibleForOffsetDeletionErrorTopics() {
        MockPartitionAssignor assignor = new MockPartitionAssignor("range");
        assignor.prepareGroupAssignment(new GroupAssignment(Map.of()));
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withShareGroupAssignor(assignor)
            .build();

        String groupId = "share-group";
        String topicName1 = "topic-1";
        String topicName2 = "topic-2";
        Uuid topicId1 = Uuid.randomUuid();

        CoordinatorMetadataImage image = new MetadataImageBuilder()
            .addTopic(topicId1, topicName1, 3)
            .buildCoordinatorMetadataImage();

        context.groupMetadataManager.onMetadataUpdate(mock(CoordinatorMetadataDelta.class), image);

        context.replay(GroupCoordinatorRecordHelpers.newShareGroupEpochRecord(groupId, 0, 0));

        context.replay(
            GroupCoordinatorRecordHelpers.newShareGroupStatePartitionMetadataRecord(
                groupId,
                Map.of(),
                Map.of(topicId1, new InitMapValue(topicName1, Set.of(0, 1, 2), 1)),
                Map.of()
            )
        );

        context.commit();

        List<DeleteShareGroupStateRequestData.DeleteStateData> expectedResult = List.of(
            new DeleteShareGroupStateRequestData.DeleteStateData()
                .setTopicId(topicId1)
                .setPartitions(List.of(
                    new DeleteShareGroupStateRequestData.PartitionData()
                        .setPartition(0),
                    new DeleteShareGroupStateRequestData.PartitionData()
                        .setPartition(1),
                    new DeleteShareGroupStateRequestData.PartitionData()
                        .setPartition(2)
                ))
        );

        List<CoordinatorRecord> expectedRecords = List.of(
            newShareGroupStatePartitionMetadataRecord(
                groupId,
                Map.of(),
                Map.of(),
                Map.of(topicId1, topicName1)
            )
        );

        DeleteShareGroupOffsetsRequestData requestData = new DeleteShareGroupOffsetsRequestData()
            .setGroupId(groupId)
            .setTopics(List.of(
                new DeleteShareGroupOffsetsRequestData.DeleteShareGroupOffsetsRequestTopic()
                    .setTopicName(topicName1),
                new DeleteShareGroupOffsetsRequestData.DeleteShareGroupOffsetsRequestTopic()
                    .setTopicName(topicName2)
            ));
        List<DeleteShareGroupOffsetsResponseData.DeleteShareGroupOffsetsResponseTopic> errorTopicResponseList = new ArrayList<>();

        List<CoordinatorRecord> records = new ArrayList<>();

        List<DeleteShareGroupStateRequestData.DeleteStateData> result =
            context.groupMetadataManager.sharePartitionsEligibleForOffsetDeletion(groupId, requestData, errorTopicResponseList, records);

        assertEquals(
            List.of(
                new DeleteShareGroupOffsetsResponseData.DeleteShareGroupOffsetsResponseTopic()
                    .setTopicName(topicName2)
                    .setErrorCode(Errors.UNKNOWN_TOPIC_OR_PARTITION.code())
                    .setErrorMessage(Errors.UNKNOWN_TOPIC_OR_PARTITION.message())
            ),
            errorTopicResponseList
        );
        assertEquals(expectedResult, result);
        assertRecordsEquals(expectedRecords, records);
    }

    @Test
    public void testSharePartitionsEligibleForOffsetDeletionUninitializedTopics() {
        MockPartitionAssignor assignor = new MockPartitionAssignor("range");
        assignor.prepareGroupAssignment(new GroupAssignment(Map.of()));
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withShareGroupAssignor(assignor)
            .build();

        String groupId = "share-group";
        String topicName1 = "topic-1";
        String topicName2 = "topic-2";
        Uuid topicId1 = Uuid.randomUuid();
        Uuid topicId2 = Uuid.randomUuid();

        CoordinatorMetadataImage image = new MetadataImageBuilder()
            .addTopic(topicId1, topicName1, 3)
            .addTopic(topicId2, topicName2, 2)
            .buildCoordinatorMetadataImage();

        context.groupMetadataManager.onMetadataUpdate(mock(CoordinatorMetadataDelta.class), image);

        context.replay(GroupCoordinatorRecordHelpers.newShareGroupEpochRecord(groupId, 0, 0));

        context.replay(
            GroupCoordinatorRecordHelpers.newShareGroupStatePartitionMetadataRecord(
                groupId,
                Map.of(topicId2, new InitMapValue(topicName2, Set.of(0, 1), 1)),
                Map.of(topicId1, new InitMapValue(topicName1, Set.of(0, 1, 2), 1)),
                Map.of()
            )
        );

        context.commit();

        List<DeleteShareGroupStateRequestData.DeleteStateData> expectedResult = List.of(
            new DeleteShareGroupStateRequestData.DeleteStateData()
                .setTopicId(topicId1)
                .setPartitions(List.of(
                    new DeleteShareGroupStateRequestData.PartitionData()
                        .setPartition(0),
                    new DeleteShareGroupStateRequestData.PartitionData()
                        .setPartition(1),
                    new DeleteShareGroupStateRequestData.PartitionData()
                        .setPartition(2)
                ))
        );

        List<CoordinatorRecord> expectedRecords = List.of(
            newShareGroupStatePartitionMetadataRecord(
                groupId,
                Map.of(topicId2, new InitMapValue(topicName2, Set.of(0, 1), 1)),
                Map.of(),
                Map.of(topicId1, topicName1)
            )
        );

        DeleteShareGroupOffsetsRequestData requestData = new DeleteShareGroupOffsetsRequestData()
            .setGroupId(groupId)
            .setTopics(List.of(
                new DeleteShareGroupOffsetsRequestData.DeleteShareGroupOffsetsRequestTopic()
                    .setTopicName(topicName1),
                new DeleteShareGroupOffsetsRequestData.DeleteShareGroupOffsetsRequestTopic()
                    .setTopicName(topicName2)
            ));
        List<DeleteShareGroupOffsetsResponseData.DeleteShareGroupOffsetsResponseTopic> errorTopicResponseList = new ArrayList<>();

        List<CoordinatorRecord> records = new ArrayList<>();

        List<DeleteShareGroupStateRequestData.DeleteStateData> result =
            context.groupMetadataManager.sharePartitionsEligibleForOffsetDeletion(groupId, requestData, errorTopicResponseList, records);

        assertEquals(
            List.of(
                new DeleteShareGroupOffsetsResponseData.DeleteShareGroupOffsetsResponseTopic()
                    .setTopicName(topicName2)
                    .setErrorCode(Errors.UNKNOWN_TOPIC_OR_PARTITION.code())
                    .setErrorMessage("There is no offset information to delete.")
            ),
            errorTopicResponseList
        );
        assertEquals(expectedResult, result);
        assertRecordsEquals(expectedRecords, records);
    }

    @Test
    public void testSharePartitionsEligibleForOffsetDeletionUninitializedAndErrorTopics() {
        MockPartitionAssignor assignor = new MockPartitionAssignor("range");
        assignor.prepareGroupAssignment(new GroupAssignment(Map.of()));
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withShareGroupAssignor(assignor)
            .build();

        String groupId = "share-group";
        String topicName1 = "topic-1";
        String topicName2 = "topic-2";
        String topicName3 = "topic-3";
        Uuid topicId1 = Uuid.randomUuid();
        Uuid topicId2 = Uuid.randomUuid();

        CoordinatorMetadataImage image = new MetadataImageBuilder()
            .addTopic(topicId1, topicName1, 3)
            .addTopic(topicId2, topicName2, 2)
            .buildCoordinatorMetadataImage();

        context.groupMetadataManager.onMetadataUpdate(mock(CoordinatorMetadataDelta.class), image);

        context.replay(GroupCoordinatorRecordHelpers.newShareGroupEpochRecord(groupId, 0, 0));

        context.replay(
            GroupCoordinatorRecordHelpers.newShareGroupStatePartitionMetadataRecord(
                groupId,
                Map.of(topicId2, new InitMapValue(topicName2, Set.of(0, 1), 1)),
                Map.of(topicId1, new InitMapValue(topicName1, Set.of(0, 1, 2), 1)),
                Map.of()
            )
        );

        context.commit();

        List<DeleteShareGroupStateRequestData.DeleteStateData> expectedResult = List.of(
            new DeleteShareGroupStateRequestData.DeleteStateData()
                .setTopicId(topicId1)
                .setPartitions(List.of(
                    new DeleteShareGroupStateRequestData.PartitionData()
                        .setPartition(0),
                    new DeleteShareGroupStateRequestData.PartitionData()
                        .setPartition(1),
                    new DeleteShareGroupStateRequestData.PartitionData()
                        .setPartition(2)
                ))
        );

        List<CoordinatorRecord> expectedRecords = List.of(
            newShareGroupStatePartitionMetadataRecord(
                groupId,
                Map.of(topicId2, new InitMapValue(topicName2, Set.of(0, 1), 1)),
                Map.of(),
                Map.of(topicId1, topicName1)
            )
        );

        DeleteShareGroupOffsetsRequestData requestData = new DeleteShareGroupOffsetsRequestData()
            .setGroupId(groupId)
            .setTopics(List.of(
                new DeleteShareGroupOffsetsRequestData.DeleteShareGroupOffsetsRequestTopic()
                    .setTopicName(topicName1),
                new DeleteShareGroupOffsetsRequestData.DeleteShareGroupOffsetsRequestTopic()
                    .setTopicName(topicName2),
                new DeleteShareGroupOffsetsRequestData.DeleteShareGroupOffsetsRequestTopic()
                    .setTopicName(topicName3)
            ));
        List<DeleteShareGroupOffsetsResponseData.DeleteShareGroupOffsetsResponseTopic> errorTopicResponseList = new ArrayList<>();

        List<CoordinatorRecord> records = new ArrayList<>();

        List<DeleteShareGroupStateRequestData.DeleteStateData> result =
            context.groupMetadataManager.sharePartitionsEligibleForOffsetDeletion(groupId, requestData, errorTopicResponseList, records);

        assertEquals(
            List.of(
                new DeleteShareGroupOffsetsResponseData.DeleteShareGroupOffsetsResponseTopic()
                    .setTopicName(topicName2)
                    .setErrorCode(Errors.UNKNOWN_TOPIC_OR_PARTITION.code())
                    .setErrorMessage("There is no offset information to delete."),
                new DeleteShareGroupOffsetsResponseData.DeleteShareGroupOffsetsResponseTopic()
                    .setTopicName(topicName3)
                    .setErrorCode(Errors.UNKNOWN_TOPIC_OR_PARTITION.code())
                    .setErrorMessage(Errors.UNKNOWN_TOPIC_OR_PARTITION.message())
            ),
            errorTopicResponseList
        );
        assertEquals(expectedResult, result);
        assertRecordsEquals(expectedRecords, records);
    }

    @Test
    public void testCompleteDeleteShareGroupOffsets() {
        MockPartitionAssignor assignor = new MockPartitionAssignor("range");
        assignor.prepareGroupAssignment(new GroupAssignment(Map.of()));
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withShareGroupAssignor(assignor)
            .build();

        String groupId = "share-group";
        String topicName1 = "topic-1";
        String topicName2 = "topic-2";
        Uuid topicId1 = Uuid.randomUuid();
        Uuid topicId2 = Uuid.randomUuid();

        CoordinatorMetadataImage image = new MetadataImageBuilder()
            .addTopic(topicId1, topicName1, 3)
            .addTopic(topicId2, topicName2, 2)
            .buildCoordinatorMetadataImage();

        context.groupMetadataManager.onMetadataUpdate(mock(CoordinatorMetadataDelta.class), image);

        context.replay(GroupCoordinatorRecordHelpers.newShareGroupEpochRecord(groupId, 0, 0));

        context.replay(
            GroupCoordinatorRecordHelpers.newShareGroupStatePartitionMetadataRecord(
                groupId,
                Map.of(),
                Map.of(),
                Map.of(
                    topicId1, topicName1,
                    topicId2, topicName2
                )
            )
        );

        context.commit();

        List<DeleteShareGroupOffsetsResponseData.DeleteShareGroupOffsetsResponseTopic> expectedResult = List.of(
            new DeleteShareGroupOffsetsResponseData.DeleteShareGroupOffsetsResponseTopic()
                .setTopicId(topicId1)
                .setTopicName(topicName1)
                .setErrorCode(Errors.NONE.code())
                .setErrorMessage(null),
            new DeleteShareGroupOffsetsResponseData.DeleteShareGroupOffsetsResponseTopic()
                .setTopicId(topicId2)
                .setTopicName(topicName2)
                .setErrorCode(Errors.NONE.code())
                .setErrorMessage(null)
        );

        List<CoordinatorRecord> expectedRecords = List.of(
            newShareGroupStatePartitionMetadataRecord(
                groupId,
                Map.of(),
                Map.of(),
                Map.of()
            )
        );

        Map<Uuid, String> topics = Map.of(
            topicId1, topicName1,
            topicId2, topicName2
        );

        List<CoordinatorRecord> records = new ArrayList<>();

        List<DeleteShareGroupOffsetsResponseData.DeleteShareGroupOffsetsResponseTopic> result =
            context.groupMetadataManager.completeDeleteShareGroupOffsets(groupId, topics, records);

        assertEquals(convertResponseTopicListToMap(expectedResult), convertResponseTopicListToMap(result));
        assertRecordsEquals(expectedRecords, records);
    }

    @Test
    public void testCompleteDeleteShareGroupOffsetsEmptyResult() {
        MockPartitionAssignor assignor = new MockPartitionAssignor("range");
        assignor.prepareGroupAssignment(new GroupAssignment(Map.of()));
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withShareGroupAssignor(assignor)
            .build();

        String groupId = "share-group";
        String topicName1 = "topic-1";
        String topicName2 = "topic-2";
        Uuid topicId1 = Uuid.randomUuid();
        Uuid topicId2 = Uuid.randomUuid();

        CoordinatorMetadataImage image = new MetadataImageBuilder()
            .addTopic(topicId1, topicName1, 3)
            .addTopic(topicId2, topicName2, 2)
            .buildCoordinatorMetadataImage();

        context.groupMetadataManager.onMetadataUpdate(mock(CoordinatorMetadataDelta.class), image);

        context.replay(GroupCoordinatorRecordHelpers.newShareGroupEpochRecord(groupId, 0, 0));

        List<DeleteShareGroupOffsetsResponseData.DeleteShareGroupOffsetsResponseTopic> expectedResult = List.of();

        List<CoordinatorRecord> expectedRecords = List.of();

        Map<Uuid, String> topics = Map.of(
            topicId1, topicName1,
            topicId2, topicName2
        );

        List<CoordinatorRecord> records = new ArrayList<>();

        List<DeleteShareGroupOffsetsResponseData.DeleteShareGroupOffsetsResponseTopic> result =
            context.groupMetadataManager.completeDeleteShareGroupOffsets(groupId, topics, records);

        assertEquals(convertResponseTopicListToMap(expectedResult), convertResponseTopicListToMap(result));
        assertRecordsEquals(expectedRecords, records);
    }

    @Test
    public void testAlterShareGroupOffsetsBumpsGroupEpoch() {
        // Per KIP-932's Administration section, altering share group offsets must bump the
        // group epoch, write a ShareGroupMetadata record, and only then send the
        // InitializeShareGroupState request (using the bumped epoch) to the share coordinator.
        MockPartitionAssignor assignor = new MockPartitionAssignor("range");
        assignor.prepareGroupAssignment(new GroupAssignment(Map.of()));
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withShareGroupAssignor(assignor)
            .build();

        String groupId = "share-group";
        String topicName = "topic-1";
        Uuid topicId = Uuid.randomUuid();

        CoordinatorMetadataImage image = new MetadataImageBuilder()
            .addTopic(topicId, topicName, 3)
            .buildCoordinatorMetadataImage();

        context.groupMetadataManager.onMetadataUpdate(mock(CoordinatorMetadataDelta.class), image);

        // The share group already exists (empty) at epoch 5.
        context.replay(GroupCoordinatorRecordHelpers.newShareGroupEpochRecord(groupId, 5, 0));
        context.commit();

        AlterShareGroupOffsetsRequestData.AlterShareGroupOffsetsRequestTopicCollection requestTopics =
            new AlterShareGroupOffsetsRequestData.AlterShareGroupOffsetsRequestTopicCollection(List.of(
                new AlterShareGroupOffsetsRequestData.AlterShareGroupOffsetsRequestTopic()
                    .setTopicName(topicName)
                    .setPartitions(List.of(
                        new AlterShareGroupOffsetsRequestData.AlterShareGroupOffsetsRequestPartition()
                            .setPartitionIndex(0)
                            .setStartOffset(10L)
                    ))
            ));

        CoordinatorResult<Map.Entry<AlterShareGroupOffsetsResponseData, InitializeShareGroupStateParameters>, CoordinatorRecord> result =
            context.groupMetadataManager.alterShareGroupOffsets(groupId, requestTopics);

        // The group epoch must be bumped from 5 to 6 via a ShareGroupMetadata record.
        assertTrue(
            result.records().contains(GroupCoordinatorRecordHelpers.newShareGroupEpochRecord(groupId, 6, 0)),
            () -> "Expected records to contain a bumped ShareGroupMetadata record but got: " + result.records()
        );

        // The InitializeShareGroupState request sent to the share coordinator must carry the
        // bumped (new) group epoch as the partitions' state epoch.
        List<PartitionStateData> partitions = result.response().getValue()
            .groupTopicPartitionData()
            .topicsData()
            .get(0)
            .partitions();
        assertEquals(List.of(PartitionFactory.newPartitionStateData(0, 6, 10L)), partitions);
    }

    @Test
    public void testAlterShareGroupOffsetsErroneousCallDoesNotBumpGroupEpoch() {
        // A rejected AlterShareGroupOffsets request (e.g. because the group isn't empty) must
        // leave the group epoch untouched -- the epoch bump only applies to a successful call.
        String groupId = "share-group";
        String memberId = "member-1";
        Uuid topicId = Uuid.randomUuid();
        String topicName = "topic-1";

        MockPartitionAssignor assignor = new MockPartitionAssignor("range");
        assignor.prepareGroupAssignment(new GroupAssignment(Map.of()));
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withShareGroupAssignor(assignor)
            .withMetadataImage(new MetadataImageBuilder()
                .addTopic(topicId, topicName, 3)
                .buildCoordinatorMetadataImage())
            .withShareGroup(new ShareGroupBuilder(groupId, 5)
                .withMember(new ShareGroupMember.Builder(memberId)
                    .setState(MemberState.STABLE)
                    .setMemberEpoch(5)
                    .setPreviousMemberEpoch(5)
                    .setClientId(DEFAULT_CLIENT_ID)
                    .setClientHost(DEFAULT_CLIENT_ADDRESS.toString())
                    .setSubscribedTopicNames(List.of(topicName))
                    .build()))
            .build();

        assertEquals(5, context.groupMetadataManager.shareGroup(groupId).groupEpoch());

        AlterShareGroupOffsetsRequestData.AlterShareGroupOffsetsRequestTopicCollection requestTopics =
            new AlterShareGroupOffsetsRequestData.AlterShareGroupOffsetsRequestTopicCollection(List.of(
                new AlterShareGroupOffsetsRequestData.AlterShareGroupOffsetsRequestTopic()
                    .setTopicName(topicName)
                    .setPartitions(List.of(
                        new AlterShareGroupOffsetsRequestData.AlterShareGroupOffsetsRequestPartition()
                            .setPartitionIndex(0)
                            .setStartOffset(10L)
                    ))
            ));

        assertThrows(GroupNotEmptyException.class,
            () -> context.groupMetadataManager.alterShareGroupOffsets(groupId, requestTopics));

        // The group epoch must be unchanged since the request was rejected before any records
        // (including the epoch bump) were generated or replayed.
        assertEquals(5, context.groupMetadataManager.shareGroup(groupId).groupEpoch());
    }

    @Test
    public void testShareGroupHeartbeatInitializeOnPartitionUpdate() {
        MockPartitionAssignor assignor = new MockPartitionAssignor("range");
        assignor.prepareGroupAssignment(new GroupAssignment(Map.of()));
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withConfig(GroupCoordinatorConfig.SHARE_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, false)
            .withShareGroupAssignor(assignor)
            .build();

        Uuid t1Uuid = Uuid.randomUuid();
        String t1Name = "t1";
        Uuid t2Uuid = Uuid.randomUuid();
        String t2Name = "t2";
        CoordinatorMetadataImage image = new MetadataImageBuilder()
            .addTopic(t1Uuid, "t1", 2)
            .addTopic(t2Uuid, "t2", 2)
            .buildCoordinatorMetadataImage();

        String groupId = "share-group";

        context.groupMetadataManager.onMetadataUpdate(mock(CoordinatorMetadataDelta.class), image);

        Uuid memberId = Uuid.randomUuid();
        CoordinatorResult<Map.Entry<ShareGroupHeartbeatResponseData, Optional<InitializeShareGroupStateParameters>>, CoordinatorRecord> result = context.shareGroupHeartbeat(
            new ShareGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId.toString())
                .setMemberEpoch(0)
                .setSubscribedTopicNames(List.of(t1Name, t2Name)));

        CoordinatorRecord expected = newShareGroupStatePartitionMetadataRecord(
            groupId,
            mkShareGroupStateMap(List.of(
                mkShareGroupStateMetadataEntry(t1Uuid, t1Name, List.of(0, 1)),
                mkShareGroupStateMetadataEntry(t2Uuid, t2Name, List.of(0, 1))
            )),
            Map.of(),
            Map.of()
        );

        Optional<CoordinatorRecord> actual = result.records().stream().filter(record -> record.key() instanceof ShareGroupStatePartitionMetadataKey)
            .findAny();
        assertTrue(actual.isPresent());
        assertRecordEquals(expected, actual.get());

        verifyShareGroupHeartbeatInitializeRequest(
            result.response().getValue(),
            Map.of(
                t1Uuid,
                Set.of(0, 1),
                t2Uuid,
                Set.of(0, 1)
            ),
            groupId,
            2,
            true
        );

        context.groupMetadataManager.replay(
            new ShareGroupStatePartitionMetadataKey()
                .setGroupId(groupId),
            new ShareGroupStatePartitionMetadataValue()
                .setInitializingTopics(List.of())
                .setInitializedTopics(List.of(
                    new ShareGroupStatePartitionMetadataValue.TopicPartitionsInfo()
                        .setTopicId(t1Uuid)
                        .setTopicName(t1Name)
                        .setPartitions(List.of(0, 1)),
                    new ShareGroupStatePartitionMetadataValue.TopicPartitionsInfo()
                        .setTopicId(t2Uuid)
                        .setTopicName(t2Name)
                        .setPartitions(List.of(0, 1))
                ))
                .setDeletingTopics(List.of())
        );

        // Partition increase
        image = new MetadataImageBuilder()
            .addTopic(t1Uuid, "t1", 4)
            .addTopic(t2Uuid, "t2", 2)
            .buildCoordinatorMetadataImage();

        context.groupMetadataManager.onMetadataUpdate(mock(CoordinatorMetadataDelta.class), image);

        assignor.prepareGroupAssignment(new GroupAssignment(
            Map.of(
                memberId.toString(),
                new MemberAssignmentImpl(
                    Map.of(
                        t1Uuid,
                        Set.of(0, 1, 2, 3),
                        t2Uuid,
                        Set.of(0, 1)
                    )
                )
            )
        ));

        result = context.shareGroupHeartbeat(
            new ShareGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId.toString())
                .setMemberEpoch(2)
                .setSubscribedTopicNames(null));

        expected = newShareGroupStatePartitionMetadataRecord(
            groupId,
            mkShareGroupStateMap(List.of(
                mkShareGroupStateMetadataEntry(t1Uuid, t1Name, List.of(2, 3))
            )),
            mkShareGroupStateMap(List.of(
                mkShareGroupStateMetadataEntry(t1Uuid, t1Name, List.of(0, 1)),
                mkShareGroupStateMetadataEntry(t2Uuid, t2Name, List.of(0, 1))
            )),
            Map.of()
        );

        actual = result.records().stream().filter(record -> record.key() instanceof ShareGroupStatePartitionMetadataKey)
            .findAny();
        assertTrue(actual.isPresent());
        assertRecordEquals(expected, actual.get());

        // t1 is already initialized, so its newly added partitions (2, 3) must start at offset 0
        // to avoid losing records produced before initialization completes.
        verifyShareGroupHeartbeatInitializeRequest(
            result.response().getValue(),
            Map.of(
                t1Uuid,
                Set.of(2, 3)
            ),
            Map.of(t1Uuid, 0L),
            groupId,
            3,
            true
        );

        assertEquals(Map.of(t1Uuid, Set.of(0, 1), t2Uuid, Set.of(0, 1)), context.groupMetadataManager.initializedShareGroupPartitions(groupId));
        verify(context.metrics, times(2)).record(SHARE_GROUP_REBALANCES_SENSOR_NAME);
    }

    @Test
    public void testShareGroupHeartbeatInitializeMixedNewAndExpandedTopics() {
        // A single heartbeat that both adds a brand-new topic and expands an already-initialized
        // topic must produce one initialize request where the new topic uses the uninitialized (-1)
        // start offset (so share.auto.offset.reset applies) while the expanded topic's new
        // partitions use a fixed start offset of 0 (to avoid losing records).
        MockPartitionAssignor assignor = new MockPartitionAssignor("range");
        assignor.prepareGroupAssignment(new GroupAssignment(Map.of()));
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withConfig(GroupCoordinatorConfig.SHARE_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, false)
            .withShareGroupAssignor(assignor)
            .build();

        Uuid t1Uuid = Uuid.randomUuid();
        String t1Name = "t1";
        Uuid t2Uuid = Uuid.randomUuid();
        String t2Name = "t2";
        Uuid t3Uuid = Uuid.randomUuid();
        String t3Name = "t3";
        CoordinatorMetadataImage image = new MetadataImageBuilder()
            .addTopic(t1Uuid, t1Name, 2)
            .addTopic(t2Uuid, t2Name, 2)
            .buildCoordinatorMetadataImage();

        String groupId = "share-group";

        context.groupMetadataManager.onMetadataUpdate(mock(CoordinatorMetadataDelta.class), image);

        Uuid memberId = Uuid.randomUuid();
        CoordinatorResult<Map.Entry<ShareGroupHeartbeatResponseData, Optional<InitializeShareGroupStateParameters>>, CoordinatorRecord> result = context.shareGroupHeartbeat(
            new ShareGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId.toString())
                .setMemberEpoch(0)
                .setSubscribedTopicNames(List.of(t1Name, t2Name)));

        // Both topics are brand-new, so both initialize at the uninitialized (-1) start offset.
        verifyShareGroupHeartbeatInitializeRequest(
            result.response().getValue(),
            Map.of(
                t1Uuid, Set.of(0, 1),
                t2Uuid, Set.of(0, 1)
            ),
            groupId,
            2,
            true
        );

        context.groupMetadataManager.replay(
            new ShareGroupStatePartitionMetadataKey()
                .setGroupId(groupId),
            new ShareGroupStatePartitionMetadataValue()
                .setInitializingTopics(List.of())
                .setInitializedTopics(List.of(
                    new ShareGroupStatePartitionMetadataValue.TopicPartitionsInfo()
                        .setTopicId(t1Uuid)
                        .setTopicName(t1Name)
                        .setPartitions(List.of(0, 1)),
                    new ShareGroupStatePartitionMetadataValue.TopicPartitionsInfo()
                        .setTopicId(t2Uuid)
                        .setTopicName(t2Name)
                        .setPartitions(List.of(0, 1))
                ))
                .setDeletingTopics(List.of())
        );

        // t1 expands from 2 to 4 partitions and a brand-new topic t3 (3 partitions) is added.
        image = new MetadataImageBuilder()
            .addTopic(t1Uuid, t1Name, 4)
            .addTopic(t2Uuid, t2Name, 2)
            .addTopic(t3Uuid, t3Name, 3)
            .buildCoordinatorMetadataImage();

        context.groupMetadataManager.onMetadataUpdate(mock(CoordinatorMetadataDelta.class), image);

        assignor.prepareGroupAssignment(new GroupAssignment(
            Map.of(
                memberId.toString(),
                new MemberAssignmentImpl(
                    Map.of(
                        t1Uuid, Set.of(0, 1),
                        t2Uuid, Set.of(0, 1)
                    )
                )
            )
        ));

        result = context.shareGroupHeartbeat(
            new ShareGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId.toString())
                .setMemberEpoch(2)
                .setSubscribedTopicNames(List.of(t1Name, t2Name, t3Name)));

        // Single request: t1's new partitions {2,3} (already-initialized topic) start at 0, while
        // brand-new topic t3's partitions {0,1,2} use the uninitialized (-1) start offset.
        verifyShareGroupHeartbeatInitializeRequest(
            result.response().getValue(),
            Map.of(
                t1Uuid, Set.of(2, 3),
                t3Uuid, Set.of(0, 1, 2)
            ),
            Map.of(t1Uuid, 0L),
            groupId,
            3,
            true
        );
    }

    @Test
    public void testShareGroupHeartbeatPersisterRequestWithInitializing() {
        MockPartitionAssignor assignor = new MockPartitionAssignor("range");
        assignor.prepareGroupAssignment(new GroupAssignment(Map.of()));
        MockTime time = new MockTime();
        int initRetryTimeoutMs = 10;
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withShareGroupAssignor(assignor)
            .withTime(time)
            .withConfig(GroupCoordinatorConfig.OFFSET_COMMIT_TIMEOUT_MS_CONFIG, initRetryTimeoutMs - 1)
            .withConfig(GroupCoordinatorConfig.SHARE_GROUP_INITIALIZE_RETRY_INTERVAL_MS_CONFIG, initRetryTimeoutMs)
            .build();

        Uuid t1Uuid = Uuid.randomUuid();
        String t1Name = "t1";
        CoordinatorMetadataImage image = new MetadataImageBuilder()
            .addTopic(t1Uuid, t1Name, 2)
            .buildCoordinatorMetadataImage();

        String groupId = "share-group";

        context.groupMetadataManager.onMetadataUpdate(mock(CoordinatorMetadataDelta.class), image);
        context.groupMetadataManager.replay(
            new ShareGroupMetadataKey()
                .setGroupId(groupId),
            new ShareGroupMetadataValue()
                .setEpoch(1)
        );
        context.groupMetadataManager.replay(
            new ShareGroupStatePartitionMetadataKey()
                .setGroupId(groupId),
            new ShareGroupStatePartitionMetadataValue()
                .setInitializingTopics(List.of(
                    new ShareGroupStatePartitionMetadataValue.TopicPartitionsInfo()
                        .setTopicId(t1Uuid)
                        .setTopicName(t1Name)
                        .setPartitions(List.of(0, 1))
                ))
                .setInitializedTopics(List.of())
                .setDeletingTopics(List.of())
        );

        Uuid memberId = Uuid.randomUuid();
        CoordinatorResult<Map.Entry<ShareGroupHeartbeatResponseData, Optional<InitializeShareGroupStateParameters>>, CoordinatorRecord> result = context.shareGroupHeartbeat(
            new ShareGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId.toString())
                .setMemberEpoch(0)
                .setSubscribedTopicNames(List.of(t1Name)));

        assertFalse(result.records().contains(
            newShareGroupStatePartitionMetadataRecord(groupId, mkShareGroupStateMap(List.of(
                    mkShareGroupStateMetadataEntry(t1Uuid, t1Name, List.of(0, 1))
                )),
                Map.of(),
                Map.of()
            ))
        );

        verifyShareGroupHeartbeatInitializeRequest(
            result.response().getValue(),
            Map.of(t1Uuid, Set.of(0, 1)),
            groupId,
            2,
            false
        );

        // Manipulate time so the initializing topic becomes eligible for retry
        context.groupMetadataManager.replay(
            new ShareGroupStatePartitionMetadataKey()
                .setGroupId(groupId),
            new ShareGroupStatePartitionMetadataValue()
                .setInitializingTopics(List.of(
                    new ShareGroupStatePartitionMetadataValue.TopicPartitionsInfo()
                        .setTopicId(t1Uuid)
                        .setTopicName(t1Name)
                        .setPartitions(List.of(0, 1))
                ))
                .setInitializedTopics(List.of())
                .setDeletingTopics(List.of())
        );

        long timeNow = time.milliseconds() + initRetryTimeoutMs + 1;
        time.setCurrentTimeMs(timeNow);
        memberId = Uuid.randomUuid();
        result = context.shareGroupHeartbeat(
            new ShareGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId.toString())
                .setMemberEpoch(0)
                .setSubscribedTopicNames(List.of(t1Name)));

        assertTrue(result.records().contains(
            newShareGroupStatePartitionMetadataRecord(groupId, mkShareGroupStateMap(List.of(
                    mkShareGroupStateMetadataEntry(t1Uuid, t1Name, List.of(0, 1))
                )),
                Map.of(),
                Map.of()
            ))
        );

        // t1 was already in the initializing state, so retrying its initialization uses a fixed
        // start offset of 0 rather than re-deferring to the share.auto.offset.reset strategy.
        verifyShareGroupHeartbeatInitializeRequest(
            result.response().getValue(),
            Map.of(t1Uuid, Set.of(0, 1)),
            Map.of(t1Uuid, 0L),
            groupId,
            3,
            true
        );
        verify(context.metrics, times(2)).record(SHARE_GROUP_REBALANCES_SENSOR_NAME);
    }

    @Test
    public void testShareGroupInitializingClearsCommonDeleting() {
        MockPartitionAssignor assignor = new MockPartitionAssignor("range");
        assignor.prepareGroupAssignment(new GroupAssignment(Map.of()));
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withShareGroupAssignor(assignor)
            .build();

        Uuid t1Uuid = Uuid.randomUuid();
        String t1Name = "t1";
        CoordinatorMetadataImage image = new MetadataImageBuilder()
            .addTopic(t1Uuid, t1Name, 2)
            .buildCoordinatorMetadataImage();

        String groupId = "share-group";

        context.groupMetadataManager.onMetadataUpdate(mock(CoordinatorMetadataDelta.class), image);
        context.groupMetadataManager.replay(
            new ShareGroupMetadataKey()
                .setGroupId(groupId),
            new ShareGroupMetadataValue()
                .setEpoch(0)
        );

        // Replay a deleting record.
        context.groupMetadataManager.replay(
            new ShareGroupStatePartitionMetadataKey()
                .setGroupId(groupId),
            new ShareGroupStatePartitionMetadataValue()
                .setInitializingTopics(List.of())
                .setInitializedTopics(List.of())
                .setDeletingTopics(List.of(
                    new ShareGroupStatePartitionMetadataValue.TopicInfo()
                        .setTopicId(t1Uuid)
                        .setTopicName(t1Name)
                ))
        );

        List<CoordinatorRecord> records = new ArrayList<>();
        context.groupMetadataManager.addInitializingTopicsRecords(groupId, records, Map.of(t1Uuid, new InitMapValue(t1Name, Set.of(0, 1), 1)));

        List<CoordinatorRecord> expectedRecords = List.of(
            CoordinatorRecord.record(
                new ShareGroupStatePartitionMetadataKey()
                    .setGroupId(groupId),
                new ApiMessageAndVersion(
                    new ShareGroupStatePartitionMetadataValue()
                        .setInitializingTopics(List.of(
                            new ShareGroupStatePartitionMetadataValue.TopicPartitionsInfo()
                                .setTopicId(t1Uuid)
                                .setTopicName(t1Name)
                                .setPartitions(List.of(0, 1))
                        ))
                        .setInitializedTopics(List.of())
                        .setDeletingTopics(List.of()),
                    (short) 0
                )
            )
        );

        assertRecordsEquals(expectedRecords, records);
    }

    @Test
    public void testShareGroupInitializeSuccess() {
        String groupId = "groupId";
        Uuid topicId = Uuid.randomUuid();
        String topicName = "t1";

        MockPartitionAssignor assignor = new MockPartitionAssignor("range");
        assignor.prepareGroupAssignment(new GroupAssignment(Map.of()));
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withShareGroupAssignor(assignor)
            .withMetadataImage(new MetadataImageBuilder()
                .addTopic(topicId, topicName, 2)
                .buildCoordinatorMetadataImage()
            )
            .build();

        context.groupMetadataManager.replay(
            new ShareGroupMetadataKey()
                .setGroupId(groupId),
            new ShareGroupMetadataValue()
                .setEpoch(0)
        );

        context.groupMetadataManager.replay(
            new ShareGroupStatePartitionMetadataKey()
                .setGroupId(groupId),
            new ShareGroupStatePartitionMetadataValue()
                .setInitializingTopics(List.of(
                    new ShareGroupStatePartitionMetadataValue.TopicPartitionsInfo()
                        .setTopicId(topicId)
                        .setTopicName(topicName)
                        .setPartitions(List.of(0, 1))
                ))
                .setInitializedTopics(List.of())
                .setDeletingTopics(List.of())
        );

        Map<Uuid, Set<Integer>> snapshotMetadataInitializeMap = Map.of(
            topicId,
            Set.of(0, 1)
        );

        Map<Uuid, InitMapValue> snapshotMetadataInitializeRecordMap = Map.of(
            topicId,
            new InitMapValue(
                topicName,
                Set.of(0, 1),
                context.time.milliseconds()
            )
        );

        CoordinatorResult<Void, CoordinatorRecord> result = context.groupMetadataManager.initializeShareGroupState(groupId, snapshotMetadataInitializeMap);

        CoordinatorRecord record = newShareGroupStatePartitionMetadataRecord(groupId, Map.of(), snapshotMetadataInitializeRecordMap, Map.of());

        assertNull(result.response());
        assertEquals(1, result.records().size());
        assertRecordEquals(record, result.records().get(0));
        // Make sure the timeline map is not modified yet.
        assertEquals(snapshotMetadataInitializeRecordMap, context.groupMetadataManager.shareGroupStatePartitionMetadata().get(groupId).initializingTopics());
    }

    @Test
    public void testInitializeShareGroupStateWithMissingOrNonShareGroup() {
        String groupId = "unknown-group-id";
        Map<Uuid, Set<Integer>> topicPartitionMap = Map.of(Uuid.randomUuid(), Set.of(0, 1));

        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder().build();

        assertEquals(
            new CoordinatorResult<>(List.of(), null),
            context.groupMetadataManager.initializeShareGroupState(groupId, topicPartitionMap)
        );

        // The group id belongs to a consumer group.
        context.groupMetadataManager.getOrMaybeCreatePersistedConsumerGroup(groupId, true);
        assertEquals(
            new CoordinatorResult<>(List.of(), null),
            context.groupMetadataManager.initializeShareGroupState(groupId, topicPartitionMap)
        );
    }

    @Test
    public void testShareGroupInitializeEmptyMap() {
        MockPartitionAssignor assignor = new MockPartitionAssignor("range");
        assignor.prepareGroupAssignment(new GroupAssignment(Map.of()));
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withShareGroupAssignor(assignor)
            .build();

        String groupId = "groupId";
        context.groupMetadataManager.replay(
            new ShareGroupMetadataKey()
                .setGroupId(groupId),
            new ShareGroupMetadataValue()
                .setEpoch(0)
        );

        CoordinatorResult<Void, CoordinatorRecord> result = context.groupMetadataManager.initializeShareGroupState(groupId, Map.of());

        assertNull(result.response());
        assertEquals(List.of(), result.records());

        result = context.groupMetadataManager.initializeShareGroupState(groupId, null);

        assertNull(result.response());
        assertEquals(List.of(), result.records());

        assertEquals(Map.of(), context.groupMetadataManager.initializedShareGroupPartitions(groupId));
    }

    @Test
    public void testSubscribedTopicsChangeMap() {
        String topicName = "foo";
        Uuid topicId = Uuid.randomUuid();
        int partitions = 1;
        String groupId = "foogrp";
        MockTime time = new MockTime();
        int initRetryTimeoutMs = 10;

        MockPartitionAssignor assignor = new MockPartitionAssignor("simple");
        assignor.prepareGroupAssignment(new GroupAssignment(Map.of()));
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withShareGroupAssignor(assignor)
            .withTime(time)
            .withConfig(GroupCoordinatorConfig.OFFSET_COMMIT_TIMEOUT_MS_CONFIG, initRetryTimeoutMs - 1)
            .withConfig(GroupCoordinatorConfig.SHARE_GROUP_INITIALIZE_RETRY_INTERVAL_MS_CONFIG, initRetryTimeoutMs)
            .withMetadataImage(new MetadataImageBuilder()
                .addTopic(topicId, topicName, partitions)
                .buildCoordinatorMetadataImage())
            .build();

        // Empty on empty subscription topics
        assertEquals(
            Map.of(),
            context.groupMetadataManager.subscribedTopicsChangeMap(groupId, Set.of())
        );

        long timeNow = time.milliseconds() + 100;
        time.setCurrentTimeMs(timeNow);
        assertEquals(
            Map.of(
                topicId, new InitMapValue(topicName, Set.of(0), timeNow)
            ),
            context.groupMetadataManager.subscribedTopicsChangeMap(groupId, Set.of(
                topicName
            ))
        );

        // Calculates correct diff respecting both initialized and initializing maps.
        String t1Name = "t1";
        Uuid t1Id = Uuid.randomUuid();
        String t2Name = "t2";
        Uuid t2Id = Uuid.randomUuid();
        String t3Name = "t3";
        Uuid t3Id = Uuid.randomUuid();

        context.groupMetadataManager.replay(
            new ShareGroupMetadataKey()
                .setGroupId(groupId),
            new ShareGroupMetadataValue()
                .setEpoch(0)
        );

        context.groupMetadataManager.replay(
            new ShareGroupStatePartitionMetadataKey()
                .setGroupId(groupId),
            new ShareGroupStatePartitionMetadataValue()
                .setInitializingTopics(List.of(
                    new ShareGroupStatePartitionMetadataValue.TopicPartitionsInfo()
                        .setTopicId(t1Id)
                        .setTopicName(t1Name)
                        .setPartitions(List.of(0, 1))
                ))
                .setInitializedTopics(List.of(
                    new ShareGroupStatePartitionMetadataValue.TopicPartitionsInfo()
                        .setTopicId(t2Id)
                        .setTopicName(t2Name)
                        .setPartitions(List.of(0, 1, 2))
                ))
                .setDeletingTopics(List.of())
        );

        CoordinatorMetadataImage metadataImage = new MetadataImageBuilder()
            .addTopic(t1Id, t1Name, 2)
            .addTopic(t2Id, t2Name, 2)
            .addTopic(t3Id, t3Name, 3)
            .buildCoordinatorMetadataImage();

        context.groupMetadataManager.onMetadataUpdate(metadataImage.emptyDelta(), metadataImage);

        // Since t1 is initializing and t2 is initialized due to replay above.
        timeNow = timeNow + initRetryTimeoutMs + 1;
        time.setCurrentTimeMs(timeNow);
        assertEquals(
            Map.of(
                t1Id, new InitMapValue(t1Name, Set.of(0, 1), timeNow),      // initializing
                t3Id, new InitMapValue(t3Name, Set.of(0, 1, 2), timeNow)    // initialized
            ),
            context.groupMetadataManager.subscribedTopicsChangeMap(groupId, Set.of(
                t1Name,
                t2Name,
                t3Name
            ))
        );

        assertEquals(Map.of(t2Id, Set.of(0, 1, 2)), context.groupMetadataManager.initializedShareGroupPartitions(groupId));
    }

    @Test
    public void testUninitializeTopics() {
        MockPartitionAssignor assignor = new MockPartitionAssignor("simple");
        assignor.prepareGroupAssignment(new GroupAssignment(Map.of()));
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withShareGroupAssignor(assignor)
            .build();

        String groupId = "shareGroupId";
        Uuid t1Id = Uuid.randomUuid();
        String t1Name = "t1Name";
        Uuid t2Id = Uuid.randomUuid();
        String t2Name = "t2Name";

        // No records if topics to be uninitialized are not in metadata info.
        CoordinatorResult<Void, CoordinatorRecord> result = context.groupMetadataManager.uninitializeShareGroupState(groupId, Map.of(t1Id, Set.of(0)));
        assertEquals(
            List.of(),
            result.records()
        );

        CoordinatorMetadataImage image = new MetadataImageBuilder()
            .addTopic(t1Id, t1Name, 2)
            .addTopic(t2Id, t2Name, 3)
            .buildCoordinatorMetadataImage();

        context.groupMetadataManager.onMetadataUpdate(image.emptyDelta(), image);

        // Cleanup happens from initializing state only.
        context.groupMetadataManager.replay(
            new ShareGroupMetadataKey()
                .setGroupId(groupId),
            new ShareGroupMetadataValue()
                .setEpoch(0)
        );
        context.groupMetadataManager.replay(
            new ShareGroupStatePartitionMetadataKey()
                .setGroupId(groupId),
            new ShareGroupStatePartitionMetadataValue()
                .setInitializingTopics(List.of(
                    new ShareGroupStatePartitionMetadataValue.TopicPartitionsInfo()
                        .setTopicId(t1Id)
                        .setTopicName(t1Name)
                        .setPartitions(List.of(0, 1))
                ))
                .setInitializedTopics(List.of(
                    new ShareGroupStatePartitionMetadataValue.TopicPartitionsInfo()
                        .setTopicId(t2Id)
                        .setTopicName(t2Name)
                        .setPartitions(List.of(0, 1, 2))
                ))
                .setDeletingTopics(List.of())
        );
        result = context.groupMetadataManager.uninitializeShareGroupState(groupId, Map.of(t1Id, Set.of(0, 1)));
        Set<Integer> partitions = new LinkedHashSet<>(List.of(0, 1, 2));
        assertEquals(
            List.of(newShareGroupStatePartitionMetadataRecord(groupId, Map.of(), Map.of(t2Id, new InitMapValue(t2Name, partitions, 1)), Map.of())),
            result.records()
        );
    }

    @Test
    public void testMaybeCleanupShareGroupStateEmptyTopicIds() {
        MockPartitionAssignor assignor = new MockPartitionAssignor("simple");
        assignor.prepareGroupAssignment(new GroupAssignment(Map.of()));
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withShareGroupAssignor(assignor)
            .build();

        CoordinatorResult<Void, CoordinatorRecord> expectedResults = new CoordinatorResult<>(List.of());
        assertEquals(expectedResults, context.groupMetadataManager.maybeCleanupShareGroupState(Set.of()));

        context = new GroupMetadataManagerTestContext.Builder()
            .withShareGroupAssignor(assignor)
            .build();

        Set<Uuid> topicIds = Set.of(Uuid.randomUuid());
        assertEquals(expectedResults, context.groupMetadataManager.maybeCleanupShareGroupState(topicIds));
    }

    @Test
    public void testMaybeCleanupShareGroupStateInitDeletedTopicsPresent() {
        MockPartitionAssignor assignor = new MockPartitionAssignor("simple");
        assignor.prepareGroupAssignment(new GroupAssignment(Map.of()));
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withShareGroupAssignor(assignor)
            .build();

        String groupId = "sharegroup";
        Uuid t1Id = Uuid.randomUuid();
        String t1Name = "t1";
        Uuid t2Id = Uuid.randomUuid();
        String t2Name = "t2";
        Uuid t3Id = Uuid.randomUuid();
        String t3Name = "t3";
        Uuid t4Id = Uuid.randomUuid();
        String t4Name = "t4";
        Uuid t5Id = Uuid.randomUuid();
        String t5Name = "t5";
        Uuid t6Id = Uuid.randomUuid();
        String t6Name = "t6";

        CoordinatorMetadataImage image = new MetadataImageBuilder()
            .addTopic(t1Id, t1Name, 2)
            .addTopic(t2Id, t2Name, 3)
            .addTopic(t3Id, t3Name, 3)
            .addTopic(t4Id, t4Name, 3)
            .addTopic(t5Id, t5Name, 3)
            .addTopic(t6Id, t6Name, 3)
            .buildCoordinatorMetadataImage();

        context.groupMetadataManager.onMetadataUpdate(image.emptyDelta(), image);

        context.groupMetadataManager.replay(
            new ShareGroupMetadataKey()
                .setGroupId(groupId),
            new ShareGroupMetadataValue()
                .setEpoch(0)
        );
        context.groupMetadataManager.replay(
            new ShareGroupStatePartitionMetadataKey()
                .setGroupId(groupId),
            new ShareGroupStatePartitionMetadataValue()
                .setInitializingTopics(List.of(
                    new ShareGroupStatePartitionMetadataValue.TopicPartitionsInfo()
                        .setTopicId(t1Id)
                        .setTopicName(t1Name)
                        .setPartitions(List.of(0, 1)),
                    new ShareGroupStatePartitionMetadataValue.TopicPartitionsInfo()
                        .setTopicId(t3Id)
                        .setTopicName(t3Name)
                        .setPartitions(List.of(0, 1, 2))
                ))
                .setInitializedTopics(List.of(
                    new ShareGroupStatePartitionMetadataValue.TopicPartitionsInfo()
                        .setTopicId(t2Id)
                        .setTopicName(t2Name)
                        .setPartitions(List.of(0, 1, 2)),
                    new ShareGroupStatePartitionMetadataValue.TopicPartitionsInfo()
                        .setTopicId(t4Id)
                        .setTopicName(t4Name)
                        .setPartitions(List.of(0, 1, 2))
                ))
                .setDeletingTopics(List.of(
                    new ShareGroupStatePartitionMetadataValue.TopicInfo()
                        .setTopicId(t5Id)
                        .setTopicName(t5Name),
                    new ShareGroupStatePartitionMetadataValue.TopicInfo()
                        .setTopicId(t6Id)
                        .setTopicName(t6Name)
                ))
        );

        List<CoordinatorRecord> expectedRecords = List.of(
            CoordinatorRecord.record(
                new ShareGroupStatePartitionMetadataKey()
                    .setGroupId(groupId),
                new ApiMessageAndVersion(
                    new ShareGroupStatePartitionMetadataValue()
                        .setInitializingTopics(List.of(
                            new ShareGroupStatePartitionMetadataValue.TopicPartitionsInfo()
                                .setTopicId(t3Id)
                                .setTopicName(t3Name)
                                .setPartitions(List.of(0, 1, 2))
                        ))
                        .setInitializedTopics(List.of(
                            new ShareGroupStatePartitionMetadataValue.TopicPartitionsInfo()
                                .setTopicId(t4Id)
                                .setTopicName(t4Name)
                                .setPartitions(List.of(0, 1, 2))
                        ))
                        .setDeletingTopics(List.of(
                            new ShareGroupStatePartitionMetadataValue.TopicInfo()
                                .setTopicId(t5Id)
                                .setTopicName(t5Name)
                        )),
                    (short) 0
                )
            )
        );

        CoordinatorResult<Void, CoordinatorRecord> expectedResult = new CoordinatorResult<>(expectedRecords);
        assertEquals(expectedResult, context.groupMetadataManager.maybeCleanupShareGroupState(Set.of(t1Id, t2Id, t6Id)));
    }

    @Test
    public void testCombineInitMaps() {
        // Both empty.
        Map<Uuid, InitMapValue> m1 = Map.of();
        Map<Uuid, InitMapValue> m2 = Map.of();

        assertEquals(Map.of(), GroupMetadataManager.combineInitMaps(m1, m2));

        Uuid t1Id = Uuid.randomUuid();
        String t1Name = "t1";
        Uuid t2Id = Uuid.randomUuid();
        String t2Name = "t2";

        // m1 non-empty, m2 empty.
        m1 = Map.of(t1Id, new InitMapValue(t1Name, Set.of(0), 1));
        assertEquals(m1, GroupMetadataManager.combineInitMaps(m1, m2));

        // m1 empty, m2 non-empty.
        m1 = Map.of();
        m2 = Map.of(t1Id, new InitMapValue(t1Name, Set.of(0), 1));
        assertEquals(m2, GroupMetadataManager.combineInitMaps(m1, m2));

        // m1 non-empty, m2 non-empty.
        m1 = Map.of(t1Id, new InitMapValue(t1Name, Set.of(0), 1));
        m2 = Map.of(t2Id, new InitMapValue(t2Name, Set.of(0), 1));
        assertEquals(Map.of(
            t1Id, new InitMapValue(t1Name, Set.of(0), 1),
            t2Id, new InitMapValue(t2Name, Set.of(0), 1)
        ), GroupMetadataManager.combineInitMaps(m1, m2));

        // m1 non-empty, m2 non-empty (differ by partition)
        m1 = Map.of(t1Id, new InitMapValue(t1Name, Set.of(0), 1));
        m2 = Map.of(t1Id, new InitMapValue(t1Name, Set.of(1), 2));
        assertEquals(Map.of(t1Id, new InitMapValue(t1Name, Set.of(0, 1), 2)), GroupMetadataManager.combineInitMaps(m1, m2));

        // m1 and m2 exactly same
        m1 = Map.of(t1Id, new InitMapValue(t1Name, Set.of(0), 1));
        m2 = Map.of(t1Id, new InitMapValue(t1Name, Set.of(0), 1));
        assertEquals(Map.of(t1Id, new InitMapValue(t1Name, Set.of(0), 1)), GroupMetadataManager.combineInitMaps(m1, m2));
    }

    private void verifyShareGroupDeleteRequest(
        Optional<DeleteShareGroupStateParameters> deleteRequest,
        Map<Uuid, Set<Integer>> expectedTopicPartitionsMap,
        String groupId,
        boolean shouldExist
    ) {
        if (shouldExist) {
            assertTrue(deleteRequest.isPresent());
            DeleteShareGroupStateParameters request = deleteRequest.get();
            assertEquals(groupId, request.groupTopicPartitionData().groupId());
            Map<Uuid, Set<Integer>> actualTopicPartitionsMap = new HashMap<>();
            for (TopicData<PartitionIdData> topicData : request.groupTopicPartitionData().topicsData()) {
                actualTopicPartitionsMap.computeIfAbsent(topicData.topicId(), k -> new HashSet<>())
                    .addAll(topicData.partitions().stream().map(PartitionIdData::partition).toList());
            }
            assertEquals(expectedTopicPartitionsMap, actualTopicPartitionsMap);
        } else {
            assertTrue(deleteRequest.isEmpty());
        }
    }

    private Map<Uuid, DeleteShareGroupOffsetsResponseData.DeleteShareGroupOffsetsResponseTopic> convertResponseTopicListToMap(
        List<DeleteShareGroupOffsetsResponseData.DeleteShareGroupOffsetsResponseTopic> responseTopics
    ) {
        return responseTopics.stream()
            .collect(Collectors.toMap(DeleteShareGroupOffsetsResponseData.DeleteShareGroupOffsetsResponseTopic::topicId, Function.identity()));
    }
}
