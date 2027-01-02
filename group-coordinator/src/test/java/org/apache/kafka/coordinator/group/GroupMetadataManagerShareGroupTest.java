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
import org.apache.kafka.common.errors.GroupIdNotFoundException;
import org.apache.kafka.common.errors.GroupMaxSizeReachedException;
import org.apache.kafka.common.errors.GroupNotEmptyException;
import org.apache.kafka.common.errors.UnknownMemberIdException;
import org.apache.kafka.common.errors.UnknownServerException;
import org.apache.kafka.common.message.AlterShareGroupOffsetsRequestData;
import org.apache.kafka.common.message.AlterShareGroupOffsetsResponseData;
import org.apache.kafka.common.message.ConsumerGroupHeartbeatRequestData;
import org.apache.kafka.common.message.DeleteShareGroupOffsetsRequestData;
import org.apache.kafka.common.message.DeleteShareGroupOffsetsResponseData;
import org.apache.kafka.common.message.DeleteShareGroupStateRequestData;
import org.apache.kafka.common.message.JoinGroupRequestData;
import org.apache.kafka.common.message.ShareGroupHeartbeatRequestData;
import org.apache.kafka.common.message.ShareGroupHeartbeatResponseData;
import org.apache.kafka.common.metadata.PartitionRecord;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.utils.MockTime;
import org.apache.kafka.common.utils.Utils;
import org.apache.kafka.coordinator.common.runtime.CoordinatorMetadataDelta;
import org.apache.kafka.coordinator.common.runtime.CoordinatorMetadataImage;
import org.apache.kafka.coordinator.common.runtime.CoordinatorRecord;
import org.apache.kafka.coordinator.common.runtime.CoordinatorResult;
import org.apache.kafka.coordinator.common.runtime.KRaftCoordinatorMetadataDelta;
import org.apache.kafka.coordinator.common.runtime.KRaftCoordinatorMetadataImage;
import org.apache.kafka.coordinator.common.runtime.MetadataImageBuilder;
import org.apache.kafka.coordinator.common.runtime.MockCoordinatorExecutor;
import org.apache.kafka.coordinator.common.runtime.MockCoordinatorTimer.ExpiredTimeout;
import org.apache.kafka.coordinator.group.Group.GroupType;
import org.apache.kafka.coordinator.group.api.assignor.GroupAssignment;
import org.apache.kafka.coordinator.group.api.assignor.PartitionAssignorException;
import org.apache.kafka.coordinator.group.api.assignor.ShareGroupPartitionAssignor;
import org.apache.kafka.coordinator.group.assignor.SimpleAssignor;
import org.apache.kafka.coordinator.group.classic.ClassicGroup;
import org.apache.kafka.coordinator.group.classic.ClassicGroupMember;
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
import org.apache.kafka.coordinator.group.modern.Assignment;
import org.apache.kafka.coordinator.group.modern.MemberAssignmentImpl;
import org.apache.kafka.coordinator.group.modern.MemberState;
import org.apache.kafka.coordinator.group.modern.SubscriptionCount;
import org.apache.kafka.coordinator.group.modern.share.ShareGroup;
import org.apache.kafka.coordinator.group.modern.share.ShareGroup.InitMapValue;
import org.apache.kafka.coordinator.group.modern.share.ShareGroupBuilder;
import org.apache.kafka.coordinator.group.modern.share.ShareGroupMember;
import org.apache.kafka.image.MetadataDelta;
import org.apache.kafka.image.MetadataImage;
import org.apache.kafka.image.MetadataProvenance;
import org.apache.kafka.server.common.ApiMessageAndVersion;
import org.apache.kafka.server.share.persister.DeleteShareGroupStateParameters;
import org.apache.kafka.server.share.persister.InitializeShareGroupStateParameters;
import org.apache.kafka.server.share.persister.PartitionFactory;
import org.apache.kafka.server.share.persister.PartitionIdData;
import org.apache.kafka.server.share.persister.PartitionStateData;
import org.apache.kafka.server.share.persister.TopicData;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.apache.kafka.common.requests.ConsumerGroupHeartbeatRequest.LEAVE_GROUP_MEMBER_EPOCH;
import static org.apache.kafka.coordinator.group.Assertions.assertRecordEquals;
import static org.apache.kafka.coordinator.group.Assertions.assertRecordsEquals;
import static org.apache.kafka.coordinator.group.Assertions.assertResponseEquals;
import static org.apache.kafka.coordinator.group.Assertions.assertUnorderedRecordsEquals;
import static org.apache.kafka.coordinator.group.AssignmentTestUtil.mkAssignment;
import static org.apache.kafka.coordinator.group.AssignmentTestUtil.mkTopicAssignment;
import static org.apache.kafka.coordinator.group.GroupCoordinatorRecordHelpers.newShareGroupStatePartitionMetadataRecord;
import static org.apache.kafka.coordinator.group.GroupMetadataManager.groupSessionTimeoutKey;
import static org.apache.kafka.coordinator.group.GroupMetadataManagerTestContext.DEFAULT_CLIENT_ADDRESS;
import static org.apache.kafka.coordinator.group.GroupMetadataManagerTestContext.DEFAULT_CLIENT_ID;
import static org.apache.kafka.coordinator.group.GroupMetadataManagerTestUtils.assertReplayWithOtherGroupType;
import static org.apache.kafka.coordinator.group.GroupMetadataManagerTestUtils.groupRecordsWithOtherGroupType;
import static org.apache.kafka.coordinator.group.GroupMetadataManagerTestUtils.verifyShareGroupHeartbeatInitializeRequest;
import static org.apache.kafka.coordinator.group.Utils.computeGroupHash;
import static org.apache.kafka.coordinator.group.Utils.computeTopicHash;
import static org.apache.kafka.coordinator.group.classic.ClassicGroupState.COMPLETING_REBALANCE;
import static org.apache.kafka.coordinator.group.classic.ClassicGroupState.EMPTY;
import static org.apache.kafka.coordinator.group.classic.ClassicGroupState.PREPARING_REBALANCE;
import static org.apache.kafka.coordinator.group.classic.ClassicGroupState.STABLE;
import static org.apache.kafka.coordinator.group.metrics.GroupCoordinatorMetrics.SHARE_GROUP_REBALANCES_SENSOR_NAME;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Tests share groups in {@link GroupMetadataManager}.
 */
public class GroupMetadataManagerShareGroupTest {
    @Test
    public void testShareGroupMemberCanRejoinWithEpochZero() {
        String groupId = "fooup";
        String memberId = Uuid.randomUuid().toString();
        Uuid fooTopicId = Uuid.randomUuid();
        String fooTopicName = "foo";

        CoordinatorMetadataImage metadataImage = new MetadataImageBuilder()
            .addTopic(fooTopicId, fooTopicName, 3)
            .addRacks()
            .buildCoordinatorMetadataImage();

        long fooTopicHash = computeTopicHash(fooTopicName, metadataImage);

        MockPartitionAssignor assignor = new MockPartitionAssignor("share");
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withShareGroupAssignor(assignor)
            .withMetadataImage(metadataImage)
            .build();

        // Set up a Share group member with epoch 100.
        ShareGroupMember member = new ShareGroupMember.Builder(memberId)
            .setState(MemberState.STABLE)
            .setMemberEpoch(100)
            .setPreviousMemberEpoch(99)
            .setClientId(DEFAULT_CLIENT_ID)
            .setClientHost(DEFAULT_CLIENT_ADDRESS.toString())
            .setSubscribedTopicNames(List.of(fooTopicName))
            .setAssignedPartitions(mkAssignment(mkTopicAssignment(fooTopicId, 0, 1, 2)))
            .build();

        context.replay(GroupCoordinatorRecordHelpers.newShareGroupMemberSubscriptionRecord(groupId, member));
        context.replay(GroupCoordinatorRecordHelpers.newShareGroupEpochRecord(groupId, 100, computeGroupHash(Map.of(
            fooTopicName, fooTopicHash
        ))));
        context.replay(GroupCoordinatorRecordHelpers.newShareGroupTargetAssignmentRecord(groupId, memberId, mkAssignment(
            mkTopicAssignment(fooTopicId, 0, 1, 2)
        )));
        context.replay(GroupCoordinatorRecordHelpers.newShareGroupTargetAssignmentMetadataRecord(groupId, 100, 12345L));
        context.replay(GroupCoordinatorRecordHelpers.newShareGroupCurrentAssignmentRecord(groupId, member));

        // Member rejoins with epoch=0 - should succeed.
        // Since the subscription/metadata hasn't changed, group epoch stays at 100.
        CoordinatorResult<Map.Entry<ShareGroupHeartbeatResponseData, Optional<InitializeShareGroupStateParameters>>, CoordinatorRecord> result = context.shareGroupHeartbeat(
            new ShareGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId)
                .setMemberEpoch(0)
                .setSubscribedTopicNames(List.of(fooTopicName)));

        assertEquals(
            new ShareGroupHeartbeatResponseData()
                .setMemberId(memberId)
                .setMemberEpoch(100)
                .setHeartbeatIntervalMs(5000)
                .setAssignment(new ShareGroupHeartbeatResponseData.Assignment()
                    .setTopicPartitions(List.of(
                        new ShareGroupHeartbeatResponseData.TopicPartitions()
                            .setTopicId(fooTopicId)
                            .setPartitions(List.of(0, 1, 2))))),
            result.response().getKey()
        );
    }

    @Test
    public void testSessionTimeoutExpirationForShareMember() {
        String groupId = "fooup";
        // Use a static member id as it makes the test easier.
        String memberId = Uuid.randomUuid().toString();

        Uuid fooTopicId = Uuid.randomUuid();
        String fooTopicName = "foo";

        MockPartitionAssignor assignor = new MockPartitionAssignor("range");
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withConfig(GroupCoordinatorConfig.SHARE_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, false)
            .withShareGroupAssignor(assignor)
            .withMetadataImage(new KRaftCoordinatorMetadataImage(new MetadataImageBuilder()
                .addTopic(fooTopicId, fooTopicName, 6)
                .addRacks()
                .build()))
            .build();

        assignor.prepareGroupAssignment(new GroupAssignment(
            Map.of(memberId, new MemberAssignmentImpl(mkAssignment(
                mkTopicAssignment(fooTopicId, 0, 1, 2, 3, 4, 5)
            )))
        ));

        // Session timer is scheduled on first heartbeat.
        CoordinatorResult<Map.Entry<ShareGroupHeartbeatResponseData, Optional<InitializeShareGroupStateParameters>>, CoordinatorRecord> result =
            context.shareGroupHeartbeat(
                new ShareGroupHeartbeatRequestData()
                    .setGroupId(groupId)
                    .setMemberId(memberId)
                    .setMemberEpoch(0)
                    .setSubscribedTopicNames(List.of("foo")));
        assertEquals(2, result.response().getKey().memberEpoch());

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
                        GroupCoordinatorRecordHelpers.newShareGroupCurrentAssignmentTombstoneRecord(groupId, memberId),
                        GroupCoordinatorRecordHelpers.newShareGroupTargetAssignmentTombstoneRecord(groupId, memberId),
                        GroupCoordinatorRecordHelpers.newShareGroupMemberSubscriptionTombstoneRecord(groupId, memberId),
                        GroupCoordinatorRecordHelpers.newShareGroupEpochRecord(groupId, 3, 0),
                        GroupCoordinatorRecordHelpers.newShareGroupTargetAssignmentMetadataRecord(groupId, 3, 0L)
                    )
                )
            )),
            timeouts
        );

        // Verify that there are no timers.
        context.assertNoSessionTimeout(groupId, memberId);
    }

    @Test
    public void testOnLoadedSessionTimeoutExpirationForShareMember() {
        String groupId = "group";
        Uuid fooTopicId = Uuid.randomUuid();
        String fooTopicName = "foo";
        String memberId = "foo-1";

        MetadataImage metadataImage = new MetadataImageBuilder()
            .addTopic(fooTopicId, fooTopicName, 6)
            .build();

        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withMetadataImage(new KRaftCoordinatorMetadataImage(metadataImage))
            .withShareGroup(new ShareGroupBuilder(groupId, 10)
                .withMember(new ShareGroupMember.Builder(memberId)
                    .setState(MemberState.STABLE)
                    .setMemberEpoch(9)
                    .setPreviousMemberEpoch(9)
                    .setClientId(DEFAULT_CLIENT_ID)
                    .setClientHost(DEFAULT_CLIENT_ADDRESS.toString())
                    .setSubscribedTopicNames(List.of("foo"))
                    .setAssignedPartitions(mkAssignment(
                        mkTopicAssignment(fooTopicId, 0, 1, 2, 3, 4, 5)))
                    .build())
                .withAssignment(memberId, mkAssignment(
                    mkTopicAssignment(fooTopicId, 0, 1, 2, 3, 4, 5)))
                .withAssignmentEpoch(10)
                .withMetadataHash(computeGroupHash(Map.of(
                    fooTopicName, computeTopicHash(fooTopicName, new KRaftCoordinatorMetadataImage(metadataImage))
                ))))
            .build();

        // Let's assume that all the records have been replayed and now
        // onLoaded is called to signal it.
        context.groupMetadataManager.onLoaded();

        // All members should have a session timeout in place.
        assertNotNull(context.timer.timeout(groupSessionTimeoutKey(groupId, memberId)));

        // Advance time past the session timeout.
        List<ExpiredTimeout<CoordinatorRecord>> timeouts = context.sleep(45000 + 1);

        // Verify the expired timeout.
        assertEquals(
            List.of(
                new ExpiredTimeout<>(
                    groupSessionTimeoutKey(groupId, memberId),
                    new CoordinatorResult<>(
                        List.of(
                            GroupCoordinatorRecordHelpers.newShareGroupCurrentAssignmentTombstoneRecord(groupId, memberId),
                            GroupCoordinatorRecordHelpers.newShareGroupTargetAssignmentTombstoneRecord(groupId, memberId),
                            GroupCoordinatorRecordHelpers.newShareGroupMemberSubscriptionTombstoneRecord(groupId, memberId),
                            GroupCoordinatorRecordHelpers.newShareGroupEpochRecord(groupId, 11, 0),
                            GroupCoordinatorRecordHelpers.newShareGroupTargetAssignmentMetadataRecord(groupId, 11, 0L)
                        )
                    )
                )
            ),
            timeouts
        );

        // Verify that there are no timers.
        context.assertNoSessionTimeout(groupId, memberId);
    }

    @Test
    public void testOnLoadedWithShareGroup() {
        Uuid fooTopicId = Uuid.randomUuid();
        String fooTopicName = "foo";
        Uuid barTopicId = Uuid.randomUuid();
        String barTopicName = "bar";

        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withMetadataImage(new KRaftCoordinatorMetadataImage(new MetadataImageBuilder()
                .addTopic(fooTopicId, fooTopicName, 6)
                .addTopic(barTopicId, barTopicName, 3)
                .build()))
            .withShareGroup(new ShareGroupBuilder("foo", 10)
                .withMember(new ShareGroupMember.Builder("foo-1")
                    .setState(MemberState.STABLE)
                    .setMemberEpoch(9)
                    .setPreviousMemberEpoch(9)
                    .setClientId(DEFAULT_CLIENT_ID)
                    .setClientHost(DEFAULT_CLIENT_ADDRESS.toString())
                    .setSubscribedTopicNames(List.of("foo"))
                    .setAssignedPartitions(mkAssignment(
                        mkTopicAssignment(fooTopicId, 0, 1, 2)))
                    .build())
                .withMember(new ShareGroupMember.Builder("foo-2")
                    .setState(MemberState.STABLE)
                    .setMemberEpoch(10)
                    .setPreviousMemberEpoch(10)
                    .setClientId(DEFAULT_CLIENT_ID)
                    .setClientHost(DEFAULT_CLIENT_ADDRESS.toString())
                    .setSubscribedTopicNames(List.of("foo"))
                    .build())
                .withAssignment("foo-1", mkAssignment(
                    mkTopicAssignment(fooTopicId, 3, 4, 5)))
                .withAssignmentEpoch(10))
            .build();

        // Let's assume that all the records have been replayed and now
        // onLoaded is called to signal it.
        context.groupMetadataManager.onLoaded();

        // All members should have a session timeout in place.
        assertNotNull(context.timer.timeout(groupSessionTimeoutKey("foo", "foo-1")));
        assertNotNull(context.timer.timeout(groupSessionTimeoutKey("foo", "foo-2")));
    }

    @Test
    public void testShareGroupMemberIdGeneration() {
        MockPartitionAssignor assignor = new MockPartitionAssignor("share");
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withConfig(GroupCoordinatorConfig.SHARE_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, false)
            .withShareGroupAssignor(assignor)
            .withMetadataImage(CoordinatorMetadataImage.EMPTY)
            .build();

        assignor.prepareGroupAssignment(new GroupAssignment(
            Map.of()
        ));

        String memberId = Uuid.randomUuid().toString();
        Uuid topicId1 = Uuid.randomUuid();
        String topicName1 = "foo";
        Uuid topicId2 = Uuid.randomUuid();
        String topicName2 = "bar";
        String groupId = "group-foo";

        CoordinatorMetadataImage image = new MetadataImageBuilder()
            .addTopic(topicId1, topicName1, 1)
            .addTopic(topicId2, topicName2, 1)
            .buildCoordinatorMetadataImage();

        context.groupMetadataManager.onMetadataUpdate(image.emptyDelta(), image);

        CoordinatorResult<Map.Entry<ShareGroupHeartbeatResponseData, Optional<InitializeShareGroupStateParameters>>, CoordinatorRecord> result = context.shareGroupHeartbeat(
            new ShareGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId)
                .setMemberEpoch(0)
                .setSubscribedTopicNames(List.of(topicName1, topicName2)));

        verifyShareGroupHeartbeatInitializeRequest(
            result.response().getValue(),
            Map.of(
                topicId1,
                Set.of(0),
                topicId2,
                Set.of(0)
            ),
            groupId,
            2,
            true
        );

        assertEquals(
            memberId,
            result.response().getKey().memberId(),
            "MemberId should remain unchanged, as the server does not generate a new one since the consumer generates its own."
        );

        // The response should get a bumped epoch and should not
        // contain any assignment because we did not provide
        // topics metadata.
        assertEquals(
            new ShareGroupHeartbeatResponseData()
                .setMemberId(memberId)
                .setMemberEpoch(2)
                .setHeartbeatIntervalMs(5000)
                .setAssignment(new ShareGroupHeartbeatResponseData.Assignment()),
            result.response().getKey()
        );
    }

    @Test
    public void testShareGroupUnknownGroupId() {
        String groupId = "fooup";
        String memberId = Uuid.randomUuid().toString();

        MockPartitionAssignor assignor = new MockPartitionAssignor("share");
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withShareGroupAssignor(assignor)
            .build();

        assertThrows(GroupIdNotFoundException.class, () ->
            context.shareGroupHeartbeat(
                new ShareGroupHeartbeatRequestData()
                    .setGroupId(groupId)
                    .setMemberId(memberId)
                    .setMemberEpoch(100) // Epoch must be > 0.
                    .setSubscribedTopicNames(List.of("foo", "bar"))));
    }

    @Test
    public void testShareGroupUnknownMemberIdJoins() {
        String groupId = "fooup";
        String memberId = Uuid.randomUuid().toString();

        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withShareGroupAssignor(new NoOpPartitionAssignor())
            .build();

        Uuid topicId1 = Uuid.randomUuid();
        String topicName1 = "foo";
        Uuid topicId2 = Uuid.randomUuid();
        String topicName2 = "bar";

        CoordinatorMetadataImage image = new MetadataImageBuilder()
            .addTopic(topicId1, topicName1, 1)
            .addTopic(topicId2, topicName2, 1)
            .buildCoordinatorMetadataImage();

        context.groupMetadataManager.onMetadataUpdate(image.emptyDelta(), image);

        // A first member joins to create the group.
        CoordinatorResult<Map.Entry<ShareGroupHeartbeatResponseData, Optional<InitializeShareGroupStateParameters>>, CoordinatorRecord> result = context.shareGroupHeartbeat(
            new ShareGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId)
                .setMemberEpoch(0)
                .setSubscribedTopicNames(List.of(topicName1, topicName2)));

        verifyShareGroupHeartbeatInitializeRequest(
            result.response().getValue(),
            Map.of(
                topicId1,
                Set.of(0),
                topicId2,
                Set.of(0)
            ),
            groupId,
            2,
            true
        );

        // The second member is rejected because the member id is unknown and
        // the member epoch is not zero.
        assertThrows(UnknownMemberIdException.class, () ->
            context.shareGroupHeartbeat(
                new ShareGroupHeartbeatRequestData()
                    .setGroupId(groupId)
                    .setMemberId(Uuid.randomUuid().toString())
                    .setMemberEpoch(1)
                    .setSubscribedTopicNames(List.of("foo", "bar"))));
    }

    @Test
    public void testShareGroupMemberJoinsEmptyGroupWithAssignments() {
        String groupId = "fooup";
        String memberId = Uuid.randomUuid().toString();

        Uuid fooTopicId = Uuid.randomUuid();
        String fooTopicName = "foo";
        Uuid barTopicId = Uuid.randomUuid();
        String barTopicName = "bar";

        MockPartitionAssignor assignor = new MockPartitionAssignor("share");
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withConfig(GroupCoordinatorConfig.SHARE_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, false)
            .withShareGroupAssignor(assignor)
            .withMetadataImage(new MetadataImageBuilder()
                .addTopic(fooTopicId, fooTopicName, 6)
                .addTopic(barTopicId, barTopicName, 3)
                .addRacks()
                .buildCoordinatorMetadataImage())
            .build();

        assignor.prepareGroupAssignment(new GroupAssignment(
            Map.of(memberId, new MemberAssignmentImpl(mkAssignment(
                mkTopicAssignment(fooTopicId, 0, 1, 2, 3, 4, 5),
                mkTopicAssignment(barTopicId, 0, 1, 2)
            )))
        ));

        assertThrows(GroupIdNotFoundException.class, () ->
            context.groupMetadataManager.shareGroup(groupId));

        MetadataImage image = new MetadataImageBuilder()
            .addTopic(fooTopicId, fooTopicName, 6)
            .addTopic(barTopicId, barTopicName, 3)
            .build();
        
        CoordinatorMetadataImage coordinatorMetadataImage = new KRaftCoordinatorMetadataImage(image);

        MetadataDelta delta = new MetadataDelta.Builder()
            .setImage(image)
            .build();

        context.groupMetadataManager.onMetadataUpdate(new KRaftCoordinatorMetadataDelta(delta), coordinatorMetadataImage);

        CoordinatorResult<Map.Entry<ShareGroupHeartbeatResponseData, Optional<InitializeShareGroupStateParameters>>, CoordinatorRecord> result = context.shareGroupHeartbeat(
            new ShareGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId)
                .setMemberEpoch(0)
                .setSubscribedTopicNames(List.of("foo", "bar")));

        verifyShareGroupHeartbeatInitializeRequest(
            result.response().getValue(),
            Map.of(
                fooTopicId,
                Set.of(0, 1, 2, 3, 4, 5),
                barTopicId,
                Set.of(0, 1, 2)
            ),
            groupId,
            2,
            true
        );

        assertResponseEquals(
            new ShareGroupHeartbeatResponseData()
                .setMemberId(memberId)
                .setMemberEpoch(2)
                .setHeartbeatIntervalMs(5000)
                .setAssignment(new ShareGroupHeartbeatResponseData.Assignment()
                    .setTopicPartitions(List.of(
                        new ShareGroupHeartbeatResponseData.TopicPartitions()
                            .setTopicId(fooTopicId)
                            .setPartitions(List.of(0, 1, 2, 3, 4, 5)),
                        new ShareGroupHeartbeatResponseData.TopicPartitions()
                            .setTopicId(barTopicId)
                            .setPartitions(List.of(0, 1, 2))
                    ))),
            result.response().getKey()
        );

        ShareGroupMember expectedMember = new ShareGroupMember.Builder(memberId)
            .setClientId(DEFAULT_CLIENT_ID)
            .setClientHost(DEFAULT_CLIENT_ADDRESS.toString())
            .setMemberEpoch(2)
            .setPreviousMemberEpoch(0)
            .setSubscribedTopicNames(List.of("foo", "bar"))
            .setAssignedPartitions(mkAssignment(
                mkTopicAssignment(fooTopicId, 0, 1, 2, 3, 4, 5),
                mkTopicAssignment(barTopicId, 0, 1, 2)
            ))
            .build();

        List<CoordinatorRecord> expectedRecords = List.of(
            GroupCoordinatorRecordHelpers.newShareGroupMemberSubscriptionRecord(groupId, expectedMember),
            GroupCoordinatorRecordHelpers.newShareGroupEpochRecord(groupId, 2, computeGroupHash(Map.of(
                fooTopicName, computeTopicHash(fooTopicName, coordinatorMetadataImage),
                barTopicName, computeTopicHash(barTopicName, coordinatorMetadataImage)
            ))),
            GroupCoordinatorRecordHelpers.newShareGroupTargetAssignmentRecord(groupId, memberId, mkAssignment(
                mkTopicAssignment(fooTopicId, 0, 1, 2, 3, 4, 5),
                mkTopicAssignment(barTopicId, 0, 1, 2)
            )),
            GroupCoordinatorRecordHelpers.newShareGroupTargetAssignmentMetadataRecord(groupId, 2, context.time.milliseconds()),
            GroupCoordinatorRecordHelpers.newShareGroupCurrentAssignmentRecord(groupId, expectedMember),
            GroupCoordinatorRecordHelpers.newShareGroupStatePartitionMetadataRecord(groupId, mkShareGroupStateMap(List.of(
                    mkShareGroupStateMetadataEntry(fooTopicId, fooTopicName, List.of(0, 1, 2, 3, 4, 5)),
                    mkShareGroupStateMetadataEntry(barTopicId, barTopicName, List.of(0, 1, 2))
                )),
                Map.of(),
                Map.of()
            )
        );

        assertRecordsEquals(expectedRecords, result.records());
    }

    @Test
    public void testShareGroupLeavingMemberBumpsGroupEpoch() {
        String groupId = "fooup";
        // Use a static member id as it makes the test easier.
        String memberId1 = Uuid.randomUuid().toString();
        String memberId2 = Uuid.randomUuid().toString();

        Uuid fooTopicId = Uuid.randomUuid();
        String fooTopicName = "foo";
        Uuid barTopicId = Uuid.randomUuid();
        String barTopicName = "bar";
        Uuid zarTopicId = Uuid.randomUuid();
        String zarTopicName = "zar";

        CoordinatorMetadataImage metadataImage = new MetadataImageBuilder()
            .addTopic(fooTopicId, fooTopicName, 6)
            .addTopic(barTopicId, barTopicName, 3)
            .addTopic(zarTopicId, zarTopicName, 1)
            .addRacks()
            .buildCoordinatorMetadataImage();

        MockPartitionAssignor assignor = new MockPartitionAssignor("share");
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withShareGroupAssignor(assignor)
            .withMetadataImage(metadataImage)
            .withShareGroup(new ShareGroupBuilder(groupId, 10)
                .withMember(new ShareGroupMember.Builder(memberId1)
                    .setState(MemberState.STABLE)
                    .setMemberEpoch(10)
                    .setPreviousMemberEpoch(9)
                    .setClientId("client")
                    .setClientHost("localhost/127.0.0.1")
                    .setSubscribedTopicNames(List.of("foo", "bar"))
                    .setAssignedPartitions(mkAssignment(
                        mkTopicAssignment(fooTopicId, 0, 1, 2),
                        mkTopicAssignment(barTopicId, 0, 1)))
                    .build())
                .withMember(new ShareGroupMember.Builder(memberId2)
                    .setState(MemberState.STABLE)
                    .setMemberEpoch(10)
                    .setPreviousMemberEpoch(9)
                    .setClientId("client")
                    .setClientHost("localhost/127.0.0.1")
                    // Use zar only here to ensure that metadata needs to be recomputed.
                    .setSubscribedTopicNames(List.of("foo", "bar", "zar"))
                    .setAssignedPartitions(mkAssignment(
                        mkTopicAssignment(fooTopicId, 3, 4, 5),
                        mkTopicAssignment(barTopicId, 2)))
                    .build())
                .withAssignment(memberId1, mkAssignment(
                    mkTopicAssignment(fooTopicId, 0, 1, 2),
                    mkTopicAssignment(barTopicId, 0, 1)))
                .withAssignment(memberId2, mkAssignment(
                    mkTopicAssignment(fooTopicId, 3, 4, 5),
                    mkTopicAssignment(barTopicId, 2)))
                .withAssignmentEpoch(10)
                .withMetadataHash(computeGroupHash(Map.of(
                    fooTopicName, computeTopicHash(fooTopicName, metadataImage),
                    barTopicName, computeTopicHash(barTopicName, metadataImage),
                    zarTopicName, computeTopicHash(zarTopicName, metadataImage)
                ))))
            .build();

        // Member 2 leaves the consumer group.
        CoordinatorResult<Map.Entry<ShareGroupHeartbeatResponseData, Optional<InitializeShareGroupStateParameters>>, CoordinatorRecord> result = context.shareGroupHeartbeat(
            new ShareGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId2)
                .setMemberEpoch(LEAVE_GROUP_MEMBER_EPOCH)
                .setSubscribedTopicNames(List.of(fooTopicName, barTopicName)));

        verifyShareGroupHeartbeatInitializeRequest(
            result.response().getValue(),
            Map.of(),
            "",
            -1,
            false
        );

        assertResponseEquals(
            new ShareGroupHeartbeatResponseData()
                .setMemberId(memberId2)
                .setMemberEpoch(LEAVE_GROUP_MEMBER_EPOCH),
            result.response().getKey()
        );

        List<CoordinatorRecord> expectedRecords = List.of(
            GroupCoordinatorRecordHelpers.newShareGroupCurrentAssignmentTombstoneRecord(groupId, memberId2),
            GroupCoordinatorRecordHelpers.newShareGroupTargetAssignmentTombstoneRecord(groupId, memberId2),
            GroupCoordinatorRecordHelpers.newShareGroupMemberSubscriptionTombstoneRecord(groupId, memberId2),
            // Subscription metadata is recomputed because zar is no longer there.
            GroupCoordinatorRecordHelpers.newShareGroupEpochRecord(groupId, 11, computeGroupHash(Map.of(
                fooTopicName, computeTopicHash(fooTopicName, metadataImage),
                barTopicName, computeTopicHash(barTopicName, metadataImage)
            )))
        );

        assertRecordsEquals(expectedRecords, result.records());
    }

    @Test
    public void testShareGroupNewMemberIsRejectedWithMaximumMembersIsReached() {
        String groupId = "fooup";
        // Use a static member id as it makes the test easier.
        String memberId1 = Uuid.randomUuid().toString();
        String memberId2 = Uuid.randomUuid().toString();

        // A share group cannot have pre-defined members and member metadata as members and assignments
        // are not persisted.
        MockPartitionAssignor assignor = new MockPartitionAssignor("share");
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withShareGroupAssignor(assignor)
            .withConfig(GroupCoordinatorConfig.SHARE_GROUP_MAX_SIZE_CONFIG, 1)
            .withConfig(GroupCoordinatorConfig.SHARE_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, false)
            .build();

        assignor.prepareGroupAssignment(new GroupAssignment(
            Map.of()
        ));

        context.replay(GroupCoordinatorRecordHelpers.newShareGroupEpochRecord(groupId, 100, 0));

        Uuid fooTopicId = Uuid.randomUuid();
        String fooTopicName = "foo";
        Uuid barTopicId = Uuid.randomUuid();
        String barTopicName = "bar";

        CoordinatorMetadataImage image = new MetadataImageBuilder()
            .addTopic(fooTopicId, fooTopicName, 1)
            .addTopic(barTopicId, barTopicName, 1)
            .buildCoordinatorMetadataImage();

        context.groupMetadataManager.onMetadataUpdate(image.emptyDelta(), image);

        // Member 1 joins the group.
        CoordinatorResult<Map.Entry<ShareGroupHeartbeatResponseData, Optional<InitializeShareGroupStateParameters>>, CoordinatorRecord> result = context.shareGroupHeartbeat(
            new ShareGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId1)
                .setMemberEpoch(0)
                .setSubscribedTopicNames(List.of(fooTopicName, barTopicName)));
        assertEquals(101, result.response().getKey().memberEpoch());

        verifyShareGroupHeartbeatInitializeRequest(
            result.response().getValue(),
            Map.of(
                fooTopicId,
                Set.of(0),
                barTopicId,
                Set.of(0)
            ),
            groupId,
            101,
            true
        );

        // Member 2 joins the group.
        assertThrows(GroupMaxSizeReachedException.class, () -> context.shareGroupHeartbeat(
            new ShareGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId2)
                .setMemberEpoch(0)
                .setSubscribedTopicNames(List.of("foo", "bar"))));
    }

    @Test
    public void testShareGroupHeartbeatAssignorFailureDoesNotAddMember() {
        String groupId = "share-group-id";
        String memberId1 = Uuid.randomUuid().toString();
        String memberId2 = Uuid.randomUuid().toString();
        String memberId3 = Uuid.randomUuid().toString();

        ShareGroupPartitionAssignor assignor = mock(ShareGroupPartitionAssignor.class);
        when(assignor.name()).thenReturn("share");
        when(assignor.assign(any(), any()))
            .thenReturn(new GroupAssignment(Map.of()))
            .thenThrow(new PartitionAssignorException("Assignment failed."))
            .thenReturn(new GroupAssignment(Map.of()));

        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withShareGroupAssignor(assignor)
            .withConfig(GroupCoordinatorConfig.SHARE_GROUP_MAX_SIZE_CONFIG, 2)
            .withConfig(GroupCoordinatorConfig.SHARE_GROUP_ASSIGNMENT_INTERVAL_MS_CONFIG, 0)
            .withConfig(GroupCoordinatorConfig.SHARE_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, false)
            .withMetadataImage(new MetadataImageBuilder()
                .addTopic(Uuid.randomUuid(), "foo", 1)
                .buildCoordinatorMetadataImage())
            .build();

        // Member 1 joins the group.
        context.shareGroupHeartbeat(
            new ShareGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId1)
                .setMemberEpoch(0)
                .setSubscribedTopicNames(List.of("foo")));

        // Member 2 fails to join because the target assignment computation fails.
        assertThrows(UnknownServerException.class, () -> context.shareGroupHeartbeat(
            new ShareGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId2)
                .setMemberEpoch(0)
                .setSubscribedTopicNames(List.of("foo"))));

        // Member 3 joins the group. The failed member 2 does not count towards the group size.
        context.shareGroupHeartbeat(
            new ShareGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId3)
                .setMemberEpoch(0)
                .setSubscribedTopicNames(List.of("foo")));
        assertEquals(Set.of(memberId1, memberId3), context.groupMetadataManager.shareGroup(groupId).members().keySet());
    }

    @Test
    public void testShareGroupStates() {
        String groupId = "fooup";
        String memberId1 = Uuid.randomUuid().toString();
        Uuid fooTopicId = Uuid.randomUuid();
        String fooTopicName = "foo";

        MockPartitionAssignor assignor = new MockPartitionAssignor("share-range");
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withShareGroupAssignor(assignor)
            .withShareGroup(new ShareGroupBuilder(groupId, 10))
            .build();

        context.replay(GroupCoordinatorRecordHelpers.newShareGroupEpochRecord(groupId, 10, 0));

        assertEquals(ShareGroup.ShareGroupState.EMPTY, context.shareGroupState(groupId));

        context.replay(GroupCoordinatorRecordHelpers.newShareGroupMemberSubscriptionRecord(groupId, new ShareGroupMember.Builder(memberId1)
            .setState(MemberState.STABLE)
            .setSubscribedTopicNames(List.of(fooTopicName))
            .build()));
        context.replay(GroupCoordinatorRecordHelpers.newShareGroupEpochRecord(groupId, 11, 0));

        assertEquals(ShareGroup.ShareGroupState.STABLE, context.shareGroupState(groupId));

        context.replay(GroupCoordinatorRecordHelpers.newShareGroupTargetAssignmentRecord(groupId, memberId1, mkAssignment(
            mkTopicAssignment(fooTopicId, 1, 2, 3))));
        context.replay(GroupCoordinatorRecordHelpers.newShareGroupTargetAssignmentMetadataRecord(groupId, 11, 12345L));

        assertEquals(ShareGroup.ShareGroupState.STABLE, context.shareGroupState(groupId));

        context.replay(GroupCoordinatorRecordHelpers.newShareGroupCurrentAssignmentRecord(groupId, new ShareGroupMember.Builder(memberId1)
            .setState(MemberState.STABLE)
            .setMemberEpoch(11)
            .setPreviousMemberEpoch(10)
            .setAssignedPartitions(mkAssignment(mkTopicAssignment(fooTopicId, 1, 2)))
            .build()));

        assertEquals(ShareGroup.ShareGroupState.STABLE, context.shareGroupState(groupId));

        context.replay(GroupCoordinatorRecordHelpers.newShareGroupCurrentAssignmentRecord(groupId, new ShareGroupMember.Builder(memberId1)
            .setState(MemberState.STABLE)
            .setMemberEpoch(11)
            .setPreviousMemberEpoch(10)
            .setAssignedPartitions(mkAssignment(mkTopicAssignment(fooTopicId, 1, 2, 3)))
            .build()));

        assertEquals(ShareGroup.ShareGroupState.STABLE, context.shareGroupState(groupId));
    }

    @Test
    public void testShareGroupHeartbeatDoesNotBumpGroupEpochDuringAssignmentDelay() {
        Uuid t1Uuid = Uuid.randomUuid();
        String t1Name = "t1";
        CoordinatorMetadataImage metadataImage = new MetadataImageBuilder()
            .addTopic(t1Uuid, t1Name, 2)
            .buildCoordinatorMetadataImage();

        String groupId = "share-group";
        String memberId = Uuid.randomUuid().toString();

        ShareGroupMember member = new ShareGroupMember.Builder(memberId)
            .setState(MemberState.STABLE)
            .setMemberEpoch(2)
            .setPreviousMemberEpoch(0)
            .setClientId(DEFAULT_CLIENT_ID)
            .setClientHost(DEFAULT_CLIENT_ADDRESS.toString())
            .setSubscribedTopicNames(List.of(t1Name))
            .setAssignedPartitions(Map.of())
            .build();

        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withMetadataImage(metadataImage)
            .withShareGroup(new ShareGroupBuilder(groupId, 2)
                .withMember(member)
                .withAssignment(memberId, mkAssignment())
                .withAssignmentEpoch(2)
                // Suppress assignments.
                .withAssignmentTimestamp(Integer.MAX_VALUE)
                .withMetadataHash(computeGroupHash(Map.of(
                    t1Name, computeTopicHash(t1Name, metadataImage)
                ))))
            .build();

        // t1-0 and t1-1 are initialized and not yet assigned.
        context.groupMetadataManager.replay(
            new ShareGroupStatePartitionMetadataKey()
                .setGroupId(groupId),
            new ShareGroupStatePartitionMetadataValue()
                .setInitializingTopics(List.of())
                .setInitializedTopics(List.of(
                    new ShareGroupStatePartitionMetadataValue.TopicPartitionsInfo()
                        .setTopicId(t1Uuid)
                        .setTopicName(t1Name)
                        .setPartitions(List.of(0, 1))
                ))
                .setDeletingTopics(List.of())
        );

        // Group epoch is bumped on the next heartbeat.
        CoordinatorResult<Map.Entry<ShareGroupHeartbeatResponseData, Optional<InitializeShareGroupStateParameters>>, CoordinatorRecord> result1 = context.shareGroupHeartbeat(
            new ShareGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId)
                .setMemberEpoch(2));

        assertEquals(
            List.of(
                GroupCoordinatorRecordHelpers.newShareGroupEpochRecord(groupId, 3, computeGroupHash(Map.of(
                    t1Name, computeTopicHash(t1Name, metadataImage)
                )))
            ),
            result1.records()
        );

        // Group epoch is not bumped again.
        CoordinatorResult<Map.Entry<ShareGroupHeartbeatResponseData, Optional<InitializeShareGroupStateParameters>>, CoordinatorRecord> result2 = context.shareGroupHeartbeat(
            new ShareGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId)
                .setMemberEpoch(2));

        assertEquals(
            List.of(),
            result2.records()
        );
    }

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

    private record PendingAssignmentCase(
        String description,
        String groupId,
        ShareGroup group,
        boolean expectedValue,
        Runnable assertions
    ) {
    }

    private static Stream<Function<GroupMetadataManagerTestContext, PendingAssignmentCase>> generatePendingAssignmentCases() {
        String groupId1 = "groupId";
        Uuid tid1 = Uuid.randomUuid();
        String tName1 = "t1";
        Uuid tid2 = Uuid.randomUuid();
        String tName2 = "t2";

        return Stream.of(
            (GroupMetadataManagerTestContext context) -> {
                ShareGroup group = mock(ShareGroup.class);
                when(group.isEmpty()).thenReturn(true);
                return new PendingAssignmentCase("Group is empty", groupId1, group, false, () -> {
                    verify(group, times(0)).groupId();
                    verify(group).isEmpty();
                });
            },
            (GroupMetadataManagerTestContext context) -> {
                ShareGroup group = mock(ShareGroup.class);
                when(group.groupId()).thenReturn(groupId1);
                when(group.isEmpty()).thenReturn(false);
                return new PendingAssignmentCase("Group not in metadata", groupId1, group, false, () -> {
                    verify(group).groupId();
                    verify(group).isEmpty();
                });
            },
            (GroupMetadataManagerTestContext context) -> {
                ShareGroup group = mock(ShareGroup.class);
                when(group.groupId()).thenReturn(groupId1);
                when(group.isEmpty()).thenReturn(false);
                context.groupMetadataManager.replay(
                    new ShareGroupStatePartitionMetadataKey()
                        .setGroupId(groupId1),
                    new ShareGroupStatePartitionMetadataValue()
                );
                context.commit();
                return new PendingAssignmentCase("Group metadata initialized topics empty", groupId1, group, false, () -> {
                    verify(group).groupId();
                    verify(group).isEmpty();
                });
            },
            (GroupMetadataManagerTestContext context) -> {
                ShareGroup group = mock(ShareGroup.class);
                when(group.groupId()).thenReturn(groupId1);
                when(group.isEmpty()).thenReturn(false);
                when(group.subscribedTopicNames()).thenReturn(Map.of());
                context.groupMetadataManager.replay(
                    new ShareGroupStatePartitionMetadataKey()
                        .setGroupId(groupId1),
                    new ShareGroupStatePartitionMetadataValue()
                        .setInitializedTopics(List.of(
                            new ShareGroupStatePartitionMetadataValue.TopicPartitionsInfo()
                                .setTopicName(tName1)
                                .setTopicId(tid1)
                                .setPartitions(List.of(0, 1))
                        ))
                );
                context.commit();
                return new PendingAssignmentCase("Empty group subscription", groupId1, group, false, () -> {
                    verify(group).groupId();
                    verify(group).isEmpty();
                    verify(group).subscribedTopicNames();
                });
            },
            (GroupMetadataManagerTestContext context) -> {
                ShareGroup group = mock(ShareGroup.class);
                when(group.groupId()).thenReturn(groupId1);
                when(group.isEmpty()).thenReturn(false);
                when(group.subscribedTopicNames()).thenReturn(Map.of(tName2, new SubscriptionCount(1, 1)));
                when(group.targetAssignment()).thenReturn(Map.of());
                context.groupMetadataManager.replay(
                    new ShareGroupStatePartitionMetadataKey()
                        .setGroupId(groupId1),
                    new ShareGroupStatePartitionMetadataValue()
                        .setInitializedTopics(List.of(
                            new ShareGroupStatePartitionMetadataValue.TopicPartitionsInfo()
                                .setTopicName(tName1)
                                .setTopicId(tid1)
                                .setPartitions(List.of(0, 1))
                        ))
                );
                context.commit();
                return new PendingAssignmentCase("Subscribed topics not in metadata and empty assignment.", groupId1, group, false, () -> {
                    verify(group).groupId();
                    verify(group).isEmpty();
                    verify(group).subscribedTopicNames();
                    verify(group).targetAssignment();
                });
            },
            (GroupMetadataManagerTestContext context) -> {
                ShareGroup group = mock(ShareGroup.class);
                when(group.groupId()).thenReturn(groupId1);
                when(group.isEmpty()).thenReturn(false);
                when(group.subscribedTopicNames()).thenReturn(Map.of(tName1, new SubscriptionCount(1, 1)));
                when(group.targetAssignment()).thenReturn(Map.of(tName1, new Assignment(Map.of(tid1, Set.of(0, 1)))));
                context.groupMetadataManager.replay(
                    new ShareGroupStatePartitionMetadataKey()
                        .setGroupId(groupId1),
                    new ShareGroupStatePartitionMetadataValue()
                        .setInitializedTopics(List.of(
                            new ShareGroupStatePartitionMetadataValue.TopicPartitionsInfo()
                                .setTopicName(tName1)
                                .setTopicId(tid1)
                                .setPartitions(List.of(0, 1))
                        ))
                );
                context.commit();
                return new PendingAssignmentCase("Subscribed topics in metadata and assigned partitions match.", groupId1, group, false, () -> {
                    verify(group).groupId();
                    verify(group).isEmpty();
                    verify(group).subscribedTopicNames();
                    verify(group).targetAssignment();
                });
            },
            (GroupMetadataManagerTestContext context) -> {
                ShareGroup group = mock(ShareGroup.class);
                when(group.groupId()).thenReturn(groupId1);
                when(group.isEmpty()).thenReturn(false);
                when(group.subscribedTopicNames()).thenReturn(Map.of(tName1, new SubscriptionCount(1, 1)));
                when(group.targetAssignment()).thenReturn(Map.of(tName1, new Assignment(Map.of(tid1, Set.of(0)))));
                context.groupMetadataManager.replay(
                    new ShareGroupStatePartitionMetadataKey()
                        .setGroupId(groupId1),
                    new ShareGroupStatePartitionMetadataValue()
                        .setInitializedTopics(List.of(
                            new ShareGroupStatePartitionMetadataValue.TopicPartitionsInfo()
                                .setTopicName(tName1)
                                .setTopicId(tid1)
                                .setPartitions(List.of(0, 1))
                        ))
                );
                context.commit();
                return new PendingAssignmentCase("Subscribed topics in metadata but assigned partitions differ.", groupId1, group, true, () -> {
                    verify(group).groupId();
                    verify(group).isEmpty();
                    verify(group).subscribedTopicNames();
                    verify(group).targetAssignment();
                });
            },
            (GroupMetadataManagerTestContext context) -> {
                ShareGroup group = mock(ShareGroup.class);
                when(group.groupId()).thenReturn(groupId1);
                when(group.isEmpty()).thenReturn(false);
                when(group.subscribedTopicNames()).thenReturn(Map.of(tName1, new SubscriptionCount(1, 1)));
                when(group.targetAssignment()).thenReturn(Map.of(
                    tName1, new Assignment(Map.of(tid1, Set.of(0, 1))),
                    tName2, new Assignment(Map.of(tid2, Set.of(0)))
                ));
                context.groupMetadataManager.replay(
                    new ShareGroupStatePartitionMetadataKey()
                        .setGroupId(groupId1),
                    new ShareGroupStatePartitionMetadataValue()
                        .setInitializedTopics(List.of(
                            new ShareGroupStatePartitionMetadataValue.TopicPartitionsInfo()
                                .setTopicName(tName1)
                                .setTopicId(tid1)
                                .setPartitions(List.of(0, 1)),
                            new ShareGroupStatePartitionMetadataValue.TopicPartitionsInfo()
                                .setTopicName(tName2)
                                .setTopicId(tid2)
                                .setPartitions(List.of(0))
                        ))
                );
                context.commit();
                return new PendingAssignmentCase("Subscribed topics in metadata but assigned has other topics too.", groupId1, group, false, () -> {
                    verify(group).groupId();
                    verify(group).isEmpty();
                    verify(group).subscribedTopicNames();
                    verify(group).targetAssignment();
                });
            }
        );
    }

    @SuppressWarnings("ClassEscapesDefinedScope")
    @ParameterizedTest
    @MethodSource("generatePendingAssignmentCases")
    public void testShareGroupPendingAssignments(Function<GroupMetadataManagerTestContext, PendingAssignmentCase> testCase) {
        MockPartitionAssignor assignor = new MockPartitionAssignor("simple");
        assignor.prepareGroupAssignment(new GroupAssignment(Map.of()));
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withShareGroupAssignor(assignor)
            .build();

        PendingAssignmentCase test = testCase.apply(context);
        assertEquals(test.expectedValue, context.groupMetadataManager.initializedAssignmentPending(test.group), test.description);
        test.assertions.run();
    }

    @Test
    public void testShareGroupAssignmentInterval() {
        String groupId = "fooup";
        String memberId1 = Uuid.randomUuid().toString();
        String memberId2 = Uuid.randomUuid().toString();

        Uuid fooTopicId = Uuid.randomUuid();
        String fooTopicName = "foo";

        MockPartitionAssignor assignor = new MockPartitionAssignor("range");

        CoordinatorMetadataImage metadataImage = new MetadataImageBuilder()
            .addTopic(fooTopicId, fooTopicName, 6)
            .buildCoordinatorMetadataImage();

        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withConfig(GroupCoordinatorConfig.SHARE_GROUP_ASSIGNMENT_INTERVAL_MS_CONFIG, 5000)
            .withConfig(GroupCoordinatorConfig.SHARE_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, false)
            .withShareGroupAssignor(assignor)
            .withMetadataImage(metadataImage)
            .build();

        // Member 1 joins the group and gets an assignment immediately.
        assignor.prepareGroupAssignment(new GroupAssignment(Map.of(
            memberId1, new MemberAssignmentImpl(mkAssignment(
                mkTopicAssignment(fooTopicId, 0, 1, 2, 3, 4, 5)
            ))
        )));
        CoordinatorResult<Map.Entry<ShareGroupHeartbeatResponseData, Optional<InitializeShareGroupStateParameters>>, CoordinatorRecord> result1 = context.shareGroupHeartbeat(
            new ShareGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId1)
                .setMemberEpoch(0)
                .setSubscribedTopicNames(List.of(fooTopicName)));

        assertResponseEquals(
            new ShareGroupHeartbeatResponseData()
                .setMemberId(memberId1)
                .setMemberEpoch(2)
                .setHeartbeatIntervalMs(5000)
                .setAssignment(new ShareGroupHeartbeatResponseData.Assignment()
                    .setTopicPartitions(List.of(
                        new ShareGroupHeartbeatResponseData.TopicPartitions()
                            .setTopicId(fooTopicId)
                            .setPartitions(List.of(0, 1, 2, 3, 4, 5))
                    ))),
            result1.response().getKey()
        );

        ShareGroupMember expectedMember1 = new ShareGroupMember.Builder(memberId1)
            .setMemberEpoch(2)
            .setPreviousMemberEpoch(0)
            .setClientId(DEFAULT_CLIENT_ID)
            .setClientHost(DEFAULT_CLIENT_ADDRESS.toString())
            .setSubscribedTopicNames(List.of(fooTopicName))
            .setAssignedPartitions(mkAssignment(
                mkTopicAssignment(fooTopicId, 0, 1, 2, 3, 4, 5)))
            .build();

        assertRecordsEquals(
            List.of(
                GroupCoordinatorRecordHelpers.newShareGroupMemberSubscriptionRecord(groupId, expectedMember1),
                GroupCoordinatorRecordHelpers.newShareGroupEpochRecord(groupId, 2, computeGroupHash(Map.of(
                    fooTopicName, computeTopicHash(fooTopicName, metadataImage)
                ))),
                GroupCoordinatorRecordHelpers.newShareGroupTargetAssignmentRecord(groupId, memberId1, mkAssignment(
                    mkTopicAssignment(fooTopicId, 0, 1, 2, 3, 4, 5)
                )),
                GroupCoordinatorRecordHelpers.newShareGroupTargetAssignmentMetadataRecord(groupId, 2, context.time.milliseconds()),
                GroupCoordinatorRecordHelpers.newShareGroupCurrentAssignmentRecord(groupId, expectedMember1),
                GroupCoordinatorRecordHelpers.newShareGroupStatePartitionMetadataRecord(groupId, mkShareGroupStateMap(List.of(
                        mkShareGroupStateMetadataEntry(fooTopicId, fooTopicName, List.of(0, 1, 2, 3, 4, 5))
                    )),
                    Map.of(),
                    Map.of()
                )
            ),
            result1.records()
        );

        // Wait until just before the expected delay.
        context.time.sleep(4995);

        // Member 2 joins the group and gets no assignment.
        assignor.prepareGroupAssignment(new GroupAssignment(Map.of(
            memberId1, new MemberAssignmentImpl(mkAssignment(
                mkTopicAssignment(fooTopicId, 0, 1, 2, 3, 4, 5)
            )),
            memberId2, new MemberAssignmentImpl(mkAssignment(
                mkTopicAssignment(fooTopicId, 0, 1, 2, 3, 4, 5)
            ))
        )));
        CoordinatorResult<Map.Entry<ShareGroupHeartbeatResponseData, Optional<InitializeShareGroupStateParameters>>, CoordinatorRecord> result2 = context.shareGroupHeartbeat(
            new ShareGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId2)
                .setMemberEpoch(0)
                .setSubscribedTopicNames(List.of(fooTopicName)));

        assertResponseEquals(
            new ShareGroupHeartbeatResponseData()
                .setMemberId(memberId2)
                .setMemberEpoch(2)
                .setHeartbeatIntervalMs(5000)
                .setAssignment(new ShareGroupHeartbeatResponseData.Assignment()
                    .setTopicPartitions(List.of())),
            result2.response().getKey()
        );

        ShareGroupMember expectedMember2 = new ShareGroupMember.Builder(memberId2)
            .setMemberEpoch(2)
            .setPreviousMemberEpoch(0)
            .setClientId(DEFAULT_CLIENT_ID)
            .setClientHost(DEFAULT_CLIENT_ADDRESS.toString())
            .setSubscribedTopicNames(List.of(fooTopicName))
            .setAssignedPartitions(mkAssignment())
            .build();

        assertRecordsEquals(
            List.of(
                GroupCoordinatorRecordHelpers.newShareGroupMemberSubscriptionRecord(groupId, expectedMember2),
                GroupCoordinatorRecordHelpers.newShareGroupEpochRecord(groupId, 3, computeGroupHash(Map.of(
                    fooTopicName, computeTopicHash(fooTopicName, metadataImage)
                ))),
                GroupCoordinatorRecordHelpers.newShareGroupCurrentAssignmentRecord(groupId, expectedMember2)
            ),
            result2.records()
        );

        // Wait a little more. The next target assignment can be computed now.
        context.time.sleep(10);

        // The next target assignment is computed.
        CoordinatorResult<Map.Entry<ShareGroupHeartbeatResponseData, Optional<InitializeShareGroupStateParameters>>, CoordinatorRecord> result3 = context.shareGroupHeartbeat(
            new ShareGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId2)
                .setMemberEpoch(2));

        assertResponseEquals(
            new ShareGroupHeartbeatResponseData()
                .setMemberId(memberId2)
                .setMemberEpoch(3)
                .setHeartbeatIntervalMs(5000)
                .setAssignment(new ShareGroupHeartbeatResponseData.Assignment()
                    .setTopicPartitions(List.of(
                        new ShareGroupHeartbeatResponseData.TopicPartitions()
                            .setTopicId(fooTopicId)
                            .setPartitions(List.of(0, 1, 2, 3, 4, 5))
                    ))),
            result3.response().getKey()
        );

        ShareGroupMember expectedMember3 = new ShareGroupMember.Builder(memberId2)
            .setMemberEpoch(3)
            .setPreviousMemberEpoch(2)
            .setClientId(DEFAULT_CLIENT_ID)
            .setClientHost(DEFAULT_CLIENT_ADDRESS.toString())
            .setSubscribedTopicNames(List.of(fooTopicName))
            .setAssignedPartitions(mkAssignment(
                mkTopicAssignment(fooTopicId, 0, 1, 2, 3, 4, 5)))
            .build();

        assertRecordsEquals(
            List.of(
                GroupCoordinatorRecordHelpers.newShareGroupTargetAssignmentRecord(groupId, memberId2, mkAssignment(
                    mkTopicAssignment(fooTopicId, 0, 1, 2, 3, 4, 5)
                )),
                GroupCoordinatorRecordHelpers.newShareGroupTargetAssignmentMetadataRecord(groupId, 3, context.time.milliseconds()),
                GroupCoordinatorRecordHelpers.newShareGroupCurrentAssignmentRecord(groupId, expectedMember3)
            ),
            result3.records()
        );
    }

    @Test
    public void testShareGroupAsyncTargetAssignment() {
        String groupId = "fooup";
        String memberId1 = Uuid.randomUuid().toString();
        String memberId2 = Uuid.randomUuid().toString();

        Uuid fooTopicId = Uuid.randomUuid();
        String fooTopicName = "foo";

        MockPartitionAssignor assignor = new MockPartitionAssignor("range");

        CoordinatorMetadataImage metadataImage = new MetadataImageBuilder()
            .addTopic(fooTopicId, fooTopicName, 6)
            .buildCoordinatorMetadataImage();

        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withConfig(GroupCoordinatorConfig.SHARE_GROUP_ASSIGNMENT_INTERVAL_MS_CONFIG, 0)
            .withConfig(GroupCoordinatorConfig.SHARE_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, true)
            .withShareGroupAssignor(assignor)
            .withMetadataImage(metadataImage)
            .build();

        // Member 1 joins the group and gets no assignment yet.
        CoordinatorResult<Map.Entry<ShareGroupHeartbeatResponseData, Optional<InitializeShareGroupStateParameters>>, CoordinatorRecord> result1 = context.shareGroupHeartbeat(
            new ShareGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId1)
                .setMemberEpoch(0)
                .setSubscribedTopicNames(List.of(fooTopicName)));

        assertResponseEquals(
            new ShareGroupHeartbeatResponseData()
                .setMemberId(memberId1)
                .setMemberEpoch(1)
                .setHeartbeatIntervalMs(5000)
                .setAssignment(new ShareGroupHeartbeatResponseData.Assignment()
                    .setTopicPartitions(List.of())),
            result1.response().getKey()
        );

        ShareGroupMember expectedMember1 = new ShareGroupMember.Builder(memberId1)
            .setMemberEpoch(1)
            .setPreviousMemberEpoch(0)
            .setClientId(DEFAULT_CLIENT_ID)
            .setClientHost(DEFAULT_CLIENT_ADDRESS.toString())
            .setSubscribedTopicNames(List.of(fooTopicName))
            .setAssignedPartitions(Map.of())
            .build();

        assertRecordsEquals(
            List.of(
                GroupCoordinatorRecordHelpers.newShareGroupMemberSubscriptionRecord(groupId, expectedMember1),
                GroupCoordinatorRecordHelpers.newShareGroupEpochRecord(groupId, 2, computeGroupHash(Map.of(
                    fooTopicName, computeTopicHash(fooTopicName, metadataImage)
                ))),
                GroupCoordinatorRecordHelpers.newShareGroupCurrentAssignmentRecord(groupId, expectedMember1),
                GroupCoordinatorRecordHelpers.newShareGroupStatePartitionMetadataRecord(groupId, mkShareGroupStateMap(List.of(
                        mkShareGroupStateMetadataEntry(fooTopicId, fooTopicName, List.of(0, 1, 2, 3, 4, 5))
                    )),
                    Map.of(),
                    Map.of()
                )
            ),
            result1.records()
        );

        // Assignor is scheduled on executor.
        assertTrue(context.executor.isScheduled(GroupMetadataManager.groupTargetAssignmentUpdateKey(groupId)));

        // Member 2 joins the group and gets no assignment yet.
        CoordinatorResult<Map.Entry<ShareGroupHeartbeatResponseData, Optional<InitializeShareGroupStateParameters>>, CoordinatorRecord> result2 = context.shareGroupHeartbeat(
            new ShareGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId2)
                .setMemberEpoch(0)
                .setSubscribedTopicNames(List.of(fooTopicName)));

        assertResponseEquals(
            new ShareGroupHeartbeatResponseData()
                .setMemberId(memberId2)
                .setMemberEpoch(1)
                .setHeartbeatIntervalMs(5000)
                .setAssignment(new ShareGroupHeartbeatResponseData.Assignment()
                    .setTopicPartitions(List.of())),
            result2.response().getKey()
        );

        ShareGroupMember expectedMember2 = new ShareGroupMember.Builder(memberId2)
            .setMemberEpoch(1)
            .setPreviousMemberEpoch(0)
            .setClientId(DEFAULT_CLIENT_ID)
            .setClientHost(DEFAULT_CLIENT_ADDRESS.toString())
            .setSubscribedTopicNames(List.of(fooTopicName))
            .setAssignedPartitions(Map.of())
            .build();

        assertRecordsEquals(
            List.of(
                GroupCoordinatorRecordHelpers.newShareGroupMemberSubscriptionRecord(groupId, expectedMember2),
                GroupCoordinatorRecordHelpers.newShareGroupEpochRecord(groupId, 3, computeGroupHash(Map.of(
                    fooTopicName, computeTopicHash(fooTopicName, metadataImage)
                ))),
                GroupCoordinatorRecordHelpers.newShareGroupCurrentAssignmentRecord(groupId, expectedMember2)
            ),
            result2.records()
        );

        // Assignor completes on executor.
        assignor.prepareGroupAssignment(new GroupAssignment(Map.of(
            memberId1, new MemberAssignmentImpl(mkAssignment(
                mkTopicAssignment(fooTopicId, 0, 1, 2, 3, 4, 5)
            ))
        )));

        // The target assignment is written.
        List<MockCoordinatorExecutor.ExecutorResult<CoordinatorRecord>> tasks = context.processTasks();
        assertEquals(1, tasks.size());
        assertEquals(GroupMetadataManager.groupTargetAssignmentUpdateKey(groupId), tasks.get(0).key());
        assertUnorderedRecordsEquals(
            List.of(
                List.of(
                    GroupCoordinatorRecordHelpers.newShareGroupTargetAssignmentRecord(groupId, memberId1, mkAssignment(
                        mkTopicAssignment(fooTopicId, 0, 1, 2, 3, 4, 5)
                    )),
                    GroupCoordinatorRecordHelpers.newShareGroupTargetAssignmentRecord(groupId, memberId2, Map.of())
                ),
                List.of(GroupCoordinatorRecordHelpers.newShareGroupTargetAssignmentMetadataRecord(groupId, 2, context.time.milliseconds()))
            ),
            tasks.get(0).result().records()
        );

        // The next assignment is not started automatically.
        assertFalse(context.executor.isScheduled(GroupMetadataManager.groupTargetAssignmentUpdateKey(groupId)));

        // Member 1 heartbeats again and receives the first assignment.
        CoordinatorResult<Map.Entry<ShareGroupHeartbeatResponseData, Optional<InitializeShareGroupStateParameters>>, CoordinatorRecord> result3 = context.shareGroupHeartbeat(
            new ShareGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId1)
                .setMemberEpoch(1));

        assertResponseEquals(
            new ShareGroupHeartbeatResponseData()
                .setMemberId(memberId1)
                .setMemberEpoch(2)
                .setHeartbeatIntervalMs(5000)
                .setAssignment(new ShareGroupHeartbeatResponseData.Assignment()
                    .setTopicPartitions(List.of(
                        new ShareGroupHeartbeatResponseData.TopicPartitions()
                            .setTopicId(fooTopicId)
                            .setPartitions(List.of(0, 1, 2, 3, 4, 5))
                    ))),
            result3.response().getKey()
        );

        ShareGroupMember expectedMember3 = new ShareGroupMember.Builder(memberId1)
            .setMemberEpoch(2)
            .setPreviousMemberEpoch(1)
            .setClientId(DEFAULT_CLIENT_ID)
            .setClientHost(DEFAULT_CLIENT_ADDRESS.toString())
            .setSubscribedTopicNames(List.of(fooTopicName))
            .setAssignedPartitions(mkAssignment(
                mkTopicAssignment(fooTopicId, 0, 1, 2, 3, 4, 5)))
            .build();

        assertRecordsEquals(
            List.of(
                GroupCoordinatorRecordHelpers.newShareGroupCurrentAssignmentRecord(groupId, expectedMember3)
            ),
            result3.records()
        );

        // The next assignor run is scheduled.
        assertTrue(context.executor.isScheduled(GroupMetadataManager.groupTargetAssignmentUpdateKey(groupId)));
    }

    @Test
    public void testShareGroupAsyncTargetAssignmentAndAssignmentInterval() {
        String groupId = "fooup";
        String memberId1 = Uuid.randomUuid().toString();
        String memberId2 = Uuid.randomUuid().toString();

        Uuid fooTopicId = Uuid.randomUuid();
        String fooTopicName = "foo";

        MockPartitionAssignor assignor = new MockPartitionAssignor("range");

        CoordinatorMetadataImage metadataImage = new MetadataImageBuilder()
            .addTopic(fooTopicId, fooTopicName, 6)
            .buildCoordinatorMetadataImage();

        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withConfig(GroupCoordinatorConfig.SHARE_GROUP_ASSIGNMENT_INTERVAL_MS_CONFIG, 5000)
            .withConfig(GroupCoordinatorConfig.SHARE_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, true)
            .withShareGroupAssignor(assignor)
            .withMetadataImage(metadataImage)
            .build();

        // Member 1 joins the group and gets no assignment yet.
        CoordinatorResult<Map.Entry<ShareGroupHeartbeatResponseData, Optional<InitializeShareGroupStateParameters>>, CoordinatorRecord> result1 = context.shareGroupHeartbeat(
            new ShareGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId1)
                .setMemberEpoch(0)
                .setSubscribedTopicNames(List.of(fooTopicName)));

        assertResponseEquals(
            new ShareGroupHeartbeatResponseData()
                .setMemberId(memberId1)
                .setMemberEpoch(1)
                .setHeartbeatIntervalMs(5000)
                .setAssignment(new ShareGroupHeartbeatResponseData.Assignment()
                    .setTopicPartitions(List.of())),
            result1.response().getKey()
        );

        ShareGroupMember expectedMember1 = new ShareGroupMember.Builder(memberId1)
            .setMemberEpoch(1)
            .setPreviousMemberEpoch(0)
            .setClientId(DEFAULT_CLIENT_ID)
            .setClientHost(DEFAULT_CLIENT_ADDRESS.toString())
            .setSubscribedTopicNames(List.of(fooTopicName))
            .setAssignedPartitions(Map.of())
            .build();

        assertRecordsEquals(
            List.of(
                GroupCoordinatorRecordHelpers.newShareGroupMemberSubscriptionRecord(groupId, expectedMember1),
                GroupCoordinatorRecordHelpers.newShareGroupEpochRecord(groupId, 2, computeGroupHash(Map.of(
                    fooTopicName, computeTopicHash(fooTopicName, metadataImage)
                ))),
                GroupCoordinatorRecordHelpers.newShareGroupCurrentAssignmentRecord(groupId, expectedMember1),
                GroupCoordinatorRecordHelpers.newShareGroupStatePartitionMetadataRecord(groupId, mkShareGroupStateMap(List.of(
                        mkShareGroupStateMetadataEntry(fooTopicId, fooTopicName, List.of(0, 1, 2, 3, 4, 5))
                    )),
                    Map.of(),
                    Map.of()
                )
            ),
            result1.records()
        );

        // Assignor is scheduled on executor.
        assertTrue(context.executor.isScheduled(GroupMetadataManager.groupTargetAssignmentUpdateKey(groupId)));

        // Member 2 joins the group and gets no assignment yet.
        CoordinatorResult<Map.Entry<ShareGroupHeartbeatResponseData, Optional<InitializeShareGroupStateParameters>>, CoordinatorRecord> result2 = context.shareGroupHeartbeat(
            new ShareGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId2)
                .setMemberEpoch(0)
                .setSubscribedTopicNames(List.of(fooTopicName)));

        assertResponseEquals(
            new ShareGroupHeartbeatResponseData()
                .setMemberId(memberId2)
                .setMemberEpoch(1)
                .setHeartbeatIntervalMs(5000)
                .setAssignment(new ShareGroupHeartbeatResponseData.Assignment()
                    .setTopicPartitions(List.of())),
            result2.response().getKey()
        );

        ShareGroupMember expectedMember2 = new ShareGroupMember.Builder(memberId2)
            .setMemberEpoch(1)
            .setPreviousMemberEpoch(0)
            .setClientId(DEFAULT_CLIENT_ID)
            .setClientHost(DEFAULT_CLIENT_ADDRESS.toString())
            .setSubscribedTopicNames(List.of(fooTopicName))
            .setAssignedPartitions(Map.of())
            .build();

        assertRecordsEquals(
            List.of(
                GroupCoordinatorRecordHelpers.newShareGroupMemberSubscriptionRecord(groupId, expectedMember2),
                GroupCoordinatorRecordHelpers.newShareGroupEpochRecord(groupId, 3, computeGroupHash(Map.of(
                    fooTopicName, computeTopicHash(fooTopicName, metadataImage)
                ))),
                GroupCoordinatorRecordHelpers.newShareGroupCurrentAssignmentRecord(groupId, expectedMember2)
            ),
            result2.records()
        );

        // Assignor completes on executor after 1000ms.
        context.time.sleep(1000);
        assignor.prepareGroupAssignment(new GroupAssignment(Map.of(
            memberId1, new MemberAssignmentImpl(mkAssignment(
                mkTopicAssignment(fooTopicId, 0, 1, 2, 3, 4, 5)
            ))
        )));

        // The target assignment is written.
        List<MockCoordinatorExecutor.ExecutorResult<CoordinatorRecord>> tasks = context.processTasks();
        assertEquals(1, tasks.size());
        assertEquals(GroupMetadataManager.groupTargetAssignmentUpdateKey(groupId), tasks.get(0).key());
        assertUnorderedRecordsEquals(
            List.of(
                List.of(
                    GroupCoordinatorRecordHelpers.newShareGroupTargetAssignmentRecord(groupId, memberId1, mkAssignment(
                        mkTopicAssignment(fooTopicId, 0, 1, 2, 3, 4, 5)
                    )),
                    GroupCoordinatorRecordHelpers.newShareGroupTargetAssignmentRecord(groupId, memberId2, Map.of())
                ),
                List.of(GroupCoordinatorRecordHelpers.newShareGroupTargetAssignmentMetadataRecord(groupId, 2, context.time.milliseconds()))
            ),
            tasks.get(0).result().records()
        );

        // The next assignment is not started automatically.
        assertFalse(context.executor.isScheduled(GroupMetadataManager.groupTargetAssignmentUpdateKey(groupId)));

        // Wait until just before the expected delay, measured from when the assignor completed.
        context.time.sleep(4995);

        // Member 1 heartbeats again and receives the first assignment.
        CoordinatorResult<Map.Entry<ShareGroupHeartbeatResponseData, Optional<InitializeShareGroupStateParameters>>, CoordinatorRecord> result3 = context.shareGroupHeartbeat(
            new ShareGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId1)
                .setMemberEpoch(1));

        assertResponseEquals(
            new ShareGroupHeartbeatResponseData()
                .setMemberId(memberId1)
                .setMemberEpoch(2)
                .setHeartbeatIntervalMs(5000)
                .setAssignment(new ShareGroupHeartbeatResponseData.Assignment()
                    .setTopicPartitions(List.of(
                        new ShareGroupHeartbeatResponseData.TopicPartitions()
                            .setTopicId(fooTopicId)
                            .setPartitions(List.of(0, 1, 2, 3, 4, 5))
                    ))),
            result3.response().getKey()
        );

        ShareGroupMember expectedMember3 = new ShareGroupMember.Builder(memberId1)
            .setMemberEpoch(2)
            .setPreviousMemberEpoch(1)
            .setClientId(DEFAULT_CLIENT_ID)
            .setClientHost(DEFAULT_CLIENT_ADDRESS.toString())
            .setSubscribedTopicNames(List.of(fooTopicName))
            .setAssignedPartitions(mkAssignment(
                mkTopicAssignment(fooTopicId, 0, 1, 2, 3, 4, 5)))
            .build();

        assertRecordsEquals(
            List.of(
                GroupCoordinatorRecordHelpers.newShareGroupCurrentAssignmentRecord(groupId, expectedMember3)
            ),
            result3.records()
        );

        // The next assignor run is not scheduled yet.
        assertFalse(context.executor.isScheduled(GroupMetadataManager.groupTargetAssignmentUpdateKey(groupId)));

        // Wait a little more. The next target assignment can be computed now.
        context.time.sleep(10);

        // Member 2 heartbeats again.
        CoordinatorResult<Map.Entry<ShareGroupHeartbeatResponseData, Optional<InitializeShareGroupStateParameters>>, CoordinatorRecord> result4 = context.shareGroupHeartbeat(
            new ShareGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId2)
                .setMemberEpoch(1));

        assertResponseEquals(
            new ShareGroupHeartbeatResponseData()
                .setMemberId(memberId2)
                .setMemberEpoch(2)
                .setHeartbeatIntervalMs(5000),
            result4.response().getKey()
        );

        ShareGroupMember expectedMember4 = new ShareGroupMember.Builder(memberId2)
            .setMemberEpoch(2)
            .setPreviousMemberEpoch(1)
            .setClientId(DEFAULT_CLIENT_ID)
            .setClientHost(DEFAULT_CLIENT_ADDRESS.toString())
            .setSubscribedTopicNames(List.of(fooTopicName))
            .setAssignedPartitions(Map.of())
            .build();

        assertRecordsEquals(
            List.of(
                GroupCoordinatorRecordHelpers.newShareGroupCurrentAssignmentRecord(groupId, expectedMember4)
            ),
            result4.records()
        );

        // The next assignor run is scheduled.
        assertTrue(context.executor.isScheduled(GroupMetadataManager.groupTargetAssignmentUpdateKey(groupId)));
    }

    @Test
    public void testShareGroupAsyncTargetAssignmentWithPartitionInitialization() {
        String groupId = "fooup";
        String memberId = Uuid.randomUuid().toString();

        Uuid fooTopicId = Uuid.randomUuid();
        String fooTopicName = "foo";

        SimpleAssignor assignor = new SimpleAssignor();

        CoordinatorMetadataImage metadataImage = new MetadataImageBuilder()
            .addTopic(fooTopicId, fooTopicName, 6)
            .buildCoordinatorMetadataImage();

        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withConfig(GroupCoordinatorConfig.SHARE_GROUP_ASSIGNMENT_INTERVAL_MS_CONFIG, 0)
            .withConfig(GroupCoordinatorConfig.SHARE_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, true)
            .withShareGroupAssignor(assignor)
            .withMetadataImage(metadataImage)
            .build();

        // The member joins the group and gets no assignment yet. The share partitions start initializing.
        CoordinatorResult<Map.Entry<ShareGroupHeartbeatResponseData, Optional<InitializeShareGroupStateParameters>>, CoordinatorRecord> result1 = context.shareGroupHeartbeat(
            new ShareGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId)
                .setMemberEpoch(0)
                .setSubscribedTopicNames(List.of(fooTopicName)));

        assertResponseEquals(
            new ShareGroupHeartbeatResponseData()
                .setMemberId(memberId)
                .setMemberEpoch(1)
                .setHeartbeatIntervalMs(5000)
                .setAssignment(new ShareGroupHeartbeatResponseData.Assignment()
                    .setTopicPartitions(List.of())),
            result1.response().getKey()
        );
        verifyShareGroupHeartbeatInitializeRequest(
            result1.response().getValue(),
            Map.of(fooTopicId, Set.of(0, 1, 2, 3, 4, 5)),
            groupId,
            2,
            true
        );

        // Assignor for epoch 2 is scheduled on executor.
        assertTrue(context.executor.isScheduled(GroupMetadataManager.groupTargetAssignmentUpdateKey(groupId)));

        // The share partitions are initialized while the assignor is running.
        context.groupMetadataManager.initializeShareGroupState(groupId, Map.of(fooTopicId, Set.of(0, 1, 2, 3, 4, 5)))
            .records()
            .forEach(context::replay);

        // Assignor completes on executor. The share partitions were still initializing when the run
        // was scheduled, so nothing is assigned.
        assertEquals(
            List.of(
                new MockCoordinatorExecutor.ExecutorResult<>(
                    GroupMetadataManager.groupTargetAssignmentUpdateKey(groupId),
                    new CoordinatorResult<>(List.of(
                        GroupCoordinatorRecordHelpers.newShareGroupTargetAssignmentRecord(groupId, memberId, Map.of()),
                        GroupCoordinatorRecordHelpers.newShareGroupTargetAssignmentMetadataRecord(groupId, 2, context.time.milliseconds())
                    ))
                )
            ),
            context.processTasks()
        );

        // The member heartbeats again and gets no assignment yet. The group epoch is bumped to
        // assign the initialized share partitions.
        CoordinatorResult<Map.Entry<ShareGroupHeartbeatResponseData, Optional<InitializeShareGroupStateParameters>>, CoordinatorRecord> result2 = context.shareGroupHeartbeat(
            new ShareGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId)
                .setMemberEpoch(1));

        assertResponseEquals(
            new ShareGroupHeartbeatResponseData()
                .setMemberId(memberId)
                .setMemberEpoch(2)
                .setHeartbeatIntervalMs(5000),
            result2.response().getKey()
        );

        // Assignor for epoch 3 is scheduled on executor.
        assertTrue(context.executor.isScheduled(GroupMetadataManager.groupTargetAssignmentUpdateKey(groupId)));

        // Assignor completes on executor and assigns the initialized share partitions.
        assertEquals(
            List.of(
                new MockCoordinatorExecutor.ExecutorResult<>(
                    GroupMetadataManager.groupTargetAssignmentUpdateKey(groupId),
                    new CoordinatorResult<>(List.of(
                        GroupCoordinatorRecordHelpers.newShareGroupTargetAssignmentRecord(groupId, memberId, mkAssignment(
                            mkTopicAssignment(fooTopicId, 0, 1, 2, 3, 4, 5)
                        )),
                        GroupCoordinatorRecordHelpers.newShareGroupTargetAssignmentMetadataRecord(groupId, 3, context.time.milliseconds())
                    ))
                )
            ),
            context.processTasks()
        );

        // The member heartbeats again and receives the assignment.
        CoordinatorResult<Map.Entry<ShareGroupHeartbeatResponseData, Optional<InitializeShareGroupStateParameters>>, CoordinatorRecord> result3 = context.shareGroupHeartbeat(
            new ShareGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId)
                .setMemberEpoch(2));

        assertResponseEquals(
            new ShareGroupHeartbeatResponseData()
                .setMemberId(memberId)
                .setMemberEpoch(3)
                .setHeartbeatIntervalMs(5000)
                .setAssignment(new ShareGroupHeartbeatResponseData.Assignment()
                    .setTopicPartitions(List.of(
                        new ShareGroupHeartbeatResponseData.TopicPartitions()
                            .setTopicId(fooTopicId)
                            .setPartitions(List.of(0, 1, 2, 3, 4, 5))
                    ))),
            result3.response().getKey()
        );
    }

    /**
     * Tests the records written when an offloaded assignor run completes. Target assignment records
     * are written only for members whose target assignment changed.
     *
     * @see #testShareGroupAsyncTargetAssignmentWithRemovedMember()
     */
    @Test
    public void testShareGroupAsyncTargetAssignmentRecords() {
        String groupId = "fooup";
        String memberId1 = Uuid.randomUuid().toString();
        String memberId2 = Uuid.randomUuid().toString();
        String memberId3 = Uuid.randomUuid().toString();

        Uuid fooTopicId = Uuid.randomUuid();
        String fooTopicName = "foo";

        MockPartitionAssignor assignor = new MockPartitionAssignor("range");

        CoordinatorMetadataImage metadataImage = new MetadataImageBuilder()
            .addTopic(fooTopicId, fooTopicName, 6)
            .buildCoordinatorMetadataImage();

        long groupMetadataHash = computeGroupHash(Map.of(
            fooTopicName, computeTopicHash(fooTopicName, metadataImage)));

        ShareGroupMember member1 = new ShareGroupMember.Builder(memberId1)
            .setMemberEpoch(10)
            .setPreviousMemberEpoch(10)
            .setClientId(DEFAULT_CLIENT_ID)
            .setClientHost(DEFAULT_CLIENT_ADDRESS.toString())
            .setSubscribedTopicNames(List.of(fooTopicName))
            .setAssignedPartitions(mkAssignment(mkTopicAssignment(fooTopicId, 0, 1, 2)))
            .build();

        ShareGroupMember member2 = new ShareGroupMember.Builder(memberId2)
            .setMemberEpoch(10)
            .setPreviousMemberEpoch(10)
            .setClientId(DEFAULT_CLIENT_ID)
            .setClientHost(DEFAULT_CLIENT_ADDRESS.toString())
            .setSubscribedTopicNames(List.of(fooTopicName))
            .setAssignedPartitions(mkAssignment(mkTopicAssignment(fooTopicId, 3, 4, 5)))
            .build();

        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withConfig(GroupCoordinatorConfig.SHARE_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, true)
            .withShareGroupAssignor(assignor)
            .withMetadataImage(metadataImage)
            .withShareGroup(new ShareGroupBuilder(groupId, 10)
                .withMember(member1)
                .withMember(member2)
                .withAssignment(memberId1, mkAssignment(mkTopicAssignment(fooTopicId, 0, 1, 2)))
                .withAssignment(memberId2, mkAssignment(mkTopicAssignment(fooTopicId, 3, 4, 5)))
                .withAssignmentEpoch(10)
                .withMetadataHash(groupMetadataHash))
            .build();

        // Member 3 joins the group and gets no assignment yet.
        context.shareGroupHeartbeat(
            new ShareGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId3)
                .setMemberEpoch(0)
                .setSubscribedTopicNames(List.of(fooTopicName)));

        // Assignor for epoch 11 is scheduled on executor.
        assertTrue(context.executor.isScheduled(GroupMetadataManager.groupTargetAssignmentUpdateKey(groupId)));

        // Assignor completes on executor. Member 2's target assignment is unchanged.
        assignor.prepareGroupAssignment(new GroupAssignment(Map.of(
            memberId1, new MemberAssignmentImpl(mkAssignment(
                mkTopicAssignment(fooTopicId, 0, 1)
            )),
            memberId2, new MemberAssignmentImpl(mkAssignment(
                mkTopicAssignment(fooTopicId, 3, 4, 5)
            )),
            memberId3, new MemberAssignmentImpl(mkAssignment(
                mkTopicAssignment(fooTopicId, 2)
            ))
        )));

        // The target assignment is written, excluding member 2.
        List<MockCoordinatorExecutor.ExecutorResult<CoordinatorRecord>> tasks = context.processTasks();
        assertEquals(1, tasks.size());
        assertEquals(GroupMetadataManager.groupTargetAssignmentUpdateKey(groupId), tasks.get(0).key());
        assertUnorderedRecordsEquals(
            List.of(
                List.of(
                    GroupCoordinatorRecordHelpers.newShareGroupTargetAssignmentRecord(groupId, memberId1, mkAssignment(
                        mkTopicAssignment(fooTopicId, 0, 1)
                    )),
                    GroupCoordinatorRecordHelpers.newShareGroupTargetAssignmentRecord(groupId, memberId3, mkAssignment(
                        mkTopicAssignment(fooTopicId, 2)
                    ))
                ),
                List.of(GroupCoordinatorRecordHelpers.newShareGroupTargetAssignmentMetadataRecord(groupId, 11, context.time.milliseconds()))
            ),
            tasks.get(0).result().records()
        );
    }

    @Test
    public void testShareGroupAsyncTargetAssignmentRescheduledOnAssignorFailure() {
        String groupId = "fooup";
        String memberId1 = Uuid.randomUuid().toString();
        String memberId2 = Uuid.randomUuid().toString();

        Uuid fooTopicId = Uuid.randomUuid();
        String fooTopicName = "foo";

        ShareGroupPartitionAssignor assignor = mock(ShareGroupPartitionAssignor.class);
        when(assignor.name()).thenReturn("range");
        when(assignor.assign(any(), any()))
            .thenThrow(new PartitionAssignorException("Assignment failed."));

        CoordinatorMetadataImage metadataImage = new MetadataImageBuilder()
            .addTopic(fooTopicId, fooTopicName, 6)
            .buildCoordinatorMetadataImage();

        long groupMetadataHash = computeGroupHash(Map.of(
            fooTopicName, computeTopicHash(fooTopicName, metadataImage)));

        ShareGroupMember member1 = new ShareGroupMember.Builder(memberId1)
            .setMemberEpoch(10)
            .setPreviousMemberEpoch(10)
            .setClientId(DEFAULT_CLIENT_ID)
            .setClientHost(DEFAULT_CLIENT_ADDRESS.toString())
            .setSubscribedTopicNames(List.of(fooTopicName))
            .setAssignedPartitions(mkAssignment(mkTopicAssignment(fooTopicId, 0, 1, 2, 3, 4, 5)))
            .build();

        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withConfig(GroupCoordinatorConfig.SHARE_GROUP_ASSIGNMENT_INTERVAL_MS_CONFIG, 0)
            .withConfig(GroupCoordinatorConfig.SHARE_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, true)
            .withShareGroupAssignor(assignor)
            .withMetadataImage(metadataImage)
            .withShareGroup(new ShareGroupBuilder(groupId, 10)
                .withMember(member1)
                .withAssignment(memberId1, mkAssignment(mkTopicAssignment(fooTopicId, 0, 1, 2, 3, 4, 5)))
                .withAssignmentEpoch(10)
                .withMetadataHash(groupMetadataHash))
            .build();

        // Member 2 joins the group and gets no assignment yet.
        context.shareGroupHeartbeat(
            new ShareGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId2)
                .setMemberEpoch(0)
                .setSubscribedTopicNames(List.of(fooTopicName)));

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
        CoordinatorResult<Map.Entry<ShareGroupHeartbeatResponseData, Optional<InitializeShareGroupStateParameters>>, CoordinatorRecord> result = context.shareGroupHeartbeat(
            new ShareGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId2)
                .setMemberEpoch(10));

        assertResponseEquals(
            new ShareGroupHeartbeatResponseData()
                .setMemberId(memberId2)
                .setMemberEpoch(10)
                .setHeartbeatIntervalMs(5000),
            result.response().getKey()
        );

        // The next assignor run is scheduled.
        assertTrue(context.executor.isScheduled(GroupMetadataManager.groupTargetAssignmentUpdateKey(groupId)));
    }

    @Test
    public void testShareGroupAsyncTargetAssignmentRescheduledOnFailedWrite() {
        String groupId = "fooup";
        String memberId1 = Uuid.randomUuid().toString();
        String memberId2 = Uuid.randomUuid().toString();

        Uuid fooTopicId = Uuid.randomUuid();
        String fooTopicName = "foo";

        MockPartitionAssignor assignor = new MockPartitionAssignor("range");

        CoordinatorMetadataImage metadataImage = new MetadataImageBuilder()
            .addTopic(fooTopicId, fooTopicName, 6)
            .buildCoordinatorMetadataImage();

        long groupMetadataHash = computeGroupHash(Map.of(
            fooTopicName, computeTopicHash(fooTopicName, metadataImage)));

        ShareGroupMember member1 = new ShareGroupMember.Builder(memberId1)
            .setMemberEpoch(10)
            .setPreviousMemberEpoch(10)
            .setClientId(DEFAULT_CLIENT_ID)
            .setClientHost(DEFAULT_CLIENT_ADDRESS.toString())
            .setSubscribedTopicNames(List.of(fooTopicName))
            .setAssignedPartitions(mkAssignment(mkTopicAssignment(fooTopicId, 0, 1, 2, 3, 4, 5)))
            .build();

        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withConfig(GroupCoordinatorConfig.SHARE_GROUP_ASSIGNMENT_INTERVAL_MS_CONFIG, 0)
            .withConfig(GroupCoordinatorConfig.SHARE_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, true)
            .withShareGroupAssignor(assignor)
            .withMetadataImage(metadataImage)
            .withShareGroup(new ShareGroupBuilder(groupId, 10)
                .withMember(member1)
                .withAssignment(memberId1, mkAssignment(mkTopicAssignment(fooTopicId, 0, 1, 2, 3, 4, 5)))
                .withAssignmentEpoch(10)
                .withMetadataHash(groupMetadataHash))
            .build();

        // Member 2 joins the group and gets no assignment yet.
        context.shareGroupHeartbeat(
            new ShareGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId2)
                .setMemberEpoch(0)
                .setSubscribedTopicNames(List.of(fooTopicName)));
        context.commit();

        // Assignor is scheduled on executor.
        assertTrue(context.executor.isScheduled(GroupMetadataManager.groupTargetAssignmentUpdateKey(groupId)));

        // Assignor completes on executor.
        assignor.prepareGroupAssignment(new GroupAssignment(Map.of(
            memberId1, new MemberAssignmentImpl(mkAssignment(
                mkTopicAssignment(fooTopicId, 0, 1, 2)
            )),
            memberId2, new MemberAssignmentImpl(mkAssignment(
                mkTopicAssignment(fooTopicId, 3, 4, 5)
            ))
        )));

        // The target assignment is written.
        List<MockCoordinatorExecutor.ExecutorResult<CoordinatorRecord>> tasks = context.processTasks();
        assertEquals(1, tasks.size());
        assertEquals(GroupMetadataManager.groupTargetAssignmentUpdateKey(groupId), tasks.get(0).key());
        assertUnorderedRecordsEquals(
            List.of(
                List.of(
                    GroupCoordinatorRecordHelpers.newShareGroupTargetAssignmentRecord(groupId, memberId1, mkAssignment(
                        mkTopicAssignment(fooTopicId, 0, 1, 2)
                    )),
                    GroupCoordinatorRecordHelpers.newShareGroupTargetAssignmentRecord(groupId, memberId2, mkAssignment(
                        mkTopicAssignment(fooTopicId, 3, 4, 5)
                    ))
                ),
                List.of(GroupCoordinatorRecordHelpers.newShareGroupTargetAssignmentMetadataRecord(groupId, 11, context.time.milliseconds()))
            ),
            tasks.get(0).result().records()
        );

        // Simulate a failed write to the log.
        context.rollback();

        // The next assignment is not started automatically.
        assertFalse(context.executor.isScheduled(GroupMetadataManager.groupTargetAssignmentUpdateKey(groupId)));

        // Member 2 heartbeats again.
        context.shareGroupHeartbeat(
            new ShareGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId2)
                .setMemberEpoch(10));

        // The next assignor run is scheduled.
        assertTrue(context.executor.isScheduled(GroupMetadataManager.groupTargetAssignmentUpdateKey(groupId)));
    }

    @Test
    public void testShareGroupAsyncTargetAssignmentDiscardedOnRollback() {
        String groupId = "fooup";
        String memberId1 = Uuid.randomUuid().toString();
        String memberId2 = Uuid.randomUuid().toString();

        Uuid fooTopicId = Uuid.randomUuid();
        String fooTopicName = "foo";

        MockPartitionAssignor assignor = new MockPartitionAssignor("range");

        CoordinatorMetadataImage metadataImage = new MetadataImageBuilder()
            .addTopic(fooTopicId, fooTopicName, 6)
            .buildCoordinatorMetadataImage();

        long groupMetadataHash = computeGroupHash(Map.of(
            fooTopicName, computeTopicHash(fooTopicName, metadataImage)));

        ShareGroupMember member1 = new ShareGroupMember.Builder(memberId1)
            .setState(MemberState.STABLE)
            .setMemberEpoch(10)
            .setPreviousMemberEpoch(10)
            .setClientId(DEFAULT_CLIENT_ID)
            .setClientHost(DEFAULT_CLIENT_ADDRESS.toString())
            .setSubscribedTopicNames(List.of(fooTopicName))
            .setAssignedPartitions(mkAssignment(
                mkTopicAssignment(fooTopicId, 0, 1, 2, 3, 4, 5)))
            .build();

        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withConfig(GroupCoordinatorConfig.SHARE_GROUP_ASSIGNMENT_INTERVAL_MS_CONFIG, 0)
            .withConfig(GroupCoordinatorConfig.SHARE_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, true)
            .withShareGroupAssignor(assignor)
            .withMetadataImage(metadataImage)
            .withShareGroup(new ShareGroupBuilder(groupId, 10)
                .withMember(member1)
                .withAssignment(memberId1, mkAssignment(mkTopicAssignment(fooTopicId, 0, 1, 2, 3, 4, 5)))
                .withAssignmentEpoch(10)
                .withMetadataHash(groupMetadataHash))
            .build();

        // Member 2 joins the group and gets no assignment yet.
        context.shareGroupHeartbeat(
            new ShareGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId2)
                .setMemberEpoch(0)
                .setSubscribedTopicNames(List.of(fooTopicName)));

        // Assignor is scheduled on executor.
        assertTrue(context.executor.isScheduled(GroupMetadataManager.groupTargetAssignmentUpdateKey(groupId)));

        // Simulate a failed write to the log.
        context.rollback();

        // Assignor completes on executor.
        assignor.prepareGroupAssignment(new GroupAssignment(Map.of(
            memberId1, new MemberAssignmentImpl(mkAssignment(
                mkTopicAssignment(fooTopicId, 0, 1, 2)
            )),
            memberId2, new MemberAssignmentImpl(mkAssignment(
                mkTopicAssignment(fooTopicId, 3, 4, 5)
            ))
        )));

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
    public void testShareGroupAsyncTargetAssignmentCancelledOnRollbackAfterHeartbeatEpochBump() {
        String groupId = "fooup";
        String memberId1 = Uuid.randomUuid().toString();
        String memberId2 = Uuid.randomUuid().toString();

        Uuid fooTopicId = Uuid.randomUuid();
        String fooTopicName = "foo";

        MockPartitionAssignor assignor = new MockPartitionAssignor("range");

        CoordinatorMetadataImage metadataImage = new MetadataImageBuilder()
            .addTopic(fooTopicId, fooTopicName, 6)
            .buildCoordinatorMetadataImage();

        long groupMetadataHash = computeGroupHash(Map.of(
            fooTopicName, computeTopicHash(fooTopicName, metadataImage)));

        ShareGroupMember member1 = new ShareGroupMember.Builder(memberId1)
            .setMemberEpoch(10)
            .setPreviousMemberEpoch(10)
            .setClientId(DEFAULT_CLIENT_ID)
            .setClientHost(DEFAULT_CLIENT_ADDRESS.toString())
            .setSubscribedTopicNames(List.of(fooTopicName))
            .setAssignedPartitions(mkAssignment(mkTopicAssignment(fooTopicId, 0, 1, 2, 3, 4, 5)))
            .build();

        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withConfig(GroupCoordinatorConfig.SHARE_GROUP_ASSIGNMENT_INTERVAL_MS_CONFIG, 0)
            .withConfig(GroupCoordinatorConfig.SHARE_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, true)
            .withShareGroupAssignor(assignor)
            .withMetadataImage(metadataImage)
            .withShareGroup(new ShareGroupBuilder(groupId, 10)
                .withMember(member1)
                .withAssignment(memberId1, mkAssignment(mkTopicAssignment(fooTopicId, 0, 1, 2, 3, 4, 5)))
                .withAssignmentEpoch(10)
                .withMetadataHash(groupMetadataHash))
            .build();

        // Member 2 joins the group and gets no assignment yet.
        context.shareGroupHeartbeat(
            new ShareGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId2)
                .setMemberEpoch(0)
                .setSubscribedTopicNames(List.of(fooTopicName)));

        // Assignor is scheduled on executor.
        assertTrue(context.executor.isScheduled(GroupMetadataManager.groupTargetAssignmentUpdateKey(groupId)));

        // Simulate a failed write to the log.
        context.rollback();

        // Member 2 rejoins, re-bumping the group epoch to the same value.
        // The stale assignor run is cancelled and replaced.
        context.shareGroupHeartbeat(
            new ShareGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId2)
                .setMemberEpoch(0)
                .setSubscribedTopicNames(List.of(fooTopicName)));

        assertEquals(List.of(GroupMetadataManager.groupTargetAssignmentUpdateKey(groupId)), context.executor.cancelledTasks());
        assertTrue(context.executor.isScheduled(GroupMetadataManager.groupTargetAssignmentUpdateKey(groupId)));
    }

    @Test
    public void testShareGroupAsyncTargetAssignmentCancelledOnRollbackAfterFence() {
        String groupId = "fooup";
        String memberId1 = Uuid.randomUuid().toString();
        String memberId2 = Uuid.randomUuid().toString();
        String memberId3 = Uuid.randomUuid().toString();

        Uuid fooTopicId = Uuid.randomUuid();
        String fooTopicName = "foo";

        MockPartitionAssignor assignor = new MockPartitionAssignor("range");

        CoordinatorMetadataImage metadataImage = new MetadataImageBuilder()
            .addTopic(fooTopicId, fooTopicName, 6)
            .buildCoordinatorMetadataImage();

        long groupMetadataHash = computeGroupHash(Map.of(
            fooTopicName, computeTopicHash(fooTopicName, metadataImage)));

        ShareGroupMember member1 = new ShareGroupMember.Builder(memberId1)
            .setState(MemberState.STABLE)
            .setMemberEpoch(10)
            .setPreviousMemberEpoch(10)
            .setClientId(DEFAULT_CLIENT_ID)
            .setClientHost(DEFAULT_CLIENT_ADDRESS.toString())
            .setSubscribedTopicNames(List.of(fooTopicName))
            .setAssignedPartitions(mkAssignment(
                mkTopicAssignment(fooTopicId, 0, 1, 2)))
            .build();
        ShareGroupMember member2 = new ShareGroupMember.Builder(memberId2)
            .setState(MemberState.STABLE)
            .setMemberEpoch(10)
            .setPreviousMemberEpoch(10)
            .setClientId(DEFAULT_CLIENT_ID)
            .setClientHost(DEFAULT_CLIENT_ADDRESS.toString())
            .setSubscribedTopicNames(List.of(fooTopicName))
            .setAssignedPartitions(mkAssignment(
                mkTopicAssignment(fooTopicId, 3, 4, 5)))
            .build();

        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withConfig(GroupCoordinatorConfig.SHARE_GROUP_ASSIGNMENT_INTERVAL_MS_CONFIG, 0)
            .withConfig(GroupCoordinatorConfig.SHARE_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, true)
            .withShareGroupAssignor(assignor)
            .withMetadataImage(metadataImage)
            .withShareGroup(new ShareGroupBuilder(groupId, 10)
                .withMember(member1)
                .withMember(member2)
                .withAssignment(memberId1, mkAssignment(mkTopicAssignment(fooTopicId, 0, 1, 2)))
                .withAssignment(memberId2, mkAssignment(mkTopicAssignment(fooTopicId, 3, 4, 5)))
                .withAssignmentEpoch(10)
                .withMetadataHash(groupMetadataHash))
            .build();

        // Member 3 joins the group and gets no assignment yet.
        context.shareGroupHeartbeat(
            new ShareGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId3)
                .setMemberEpoch(0)
                .setSubscribedTopicNames(List.of(fooTopicName)));

        // Assignor is scheduled on executor.
        assertTrue(context.executor.isScheduled(GroupMetadataManager.groupTargetAssignmentUpdateKey(groupId)));

        // Simulate a failed write to the log.
        context.rollback();

        // Member 2 leaves the group, re-bumping the group epoch to the same value.
        // The stale assignor run is cancelled.
        context.shareGroupHeartbeat(
            new ShareGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId2)
                .setMemberEpoch(LEAVE_GROUP_MEMBER_EPOCH));

        assertEquals(List.of(GroupMetadataManager.groupTargetAssignmentUpdateKey(groupId)), context.executor.cancelledTasks());
    }

    @Test
    public void testShareGroupAsyncTargetAssignmentCancelledOnRollbackAfterAlterOffsets() {
        String groupId = "fooup";
        String memberId = Uuid.randomUuid().toString();

        Uuid fooTopicId = Uuid.randomUuid();
        String fooTopicName = "foo";

        MockPartitionAssignor assignor = new MockPartitionAssignor("range");

        CoordinatorMetadataImage metadataImage = new MetadataImageBuilder()
            .addTopic(fooTopicId, fooTopicName, 6)
            .buildCoordinatorMetadataImage();

        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withConfig(GroupCoordinatorConfig.SHARE_GROUP_ASSIGNMENT_INTERVAL_MS_CONFIG, 0)
            .withConfig(GroupCoordinatorConfig.SHARE_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, true)
            .withShareGroupAssignor(assignor)
            .withMetadataImage(metadataImage)
            .withShareGroup(new ShareGroupBuilder(groupId, 10)
                .withAssignmentEpoch(10))
            .build();

        // Member joins the group and gets no assignment yet.
        context.shareGroupHeartbeat(
            new ShareGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId)
                .setMemberEpoch(0)
                .setSubscribedTopicNames(List.of(fooTopicName)));

        // Assignor is scheduled on executor.
        assertTrue(context.executor.isScheduled(GroupMetadataManager.groupTargetAssignmentUpdateKey(groupId)));

        // Simulate a failed write to the log.
        context.rollback();

        // The offsets of the now empty group are altered, re-bumping the group epoch to the same value.
        // The stale assignor run is cancelled.
        context.groupMetadataManager.alterShareGroupOffsets(
            groupId,
            new AlterShareGroupOffsetsRequestData.AlterShareGroupOffsetsRequestTopicCollection(List.of(
                new AlterShareGroupOffsetsRequestData.AlterShareGroupOffsetsRequestTopic()
                    .setTopicName(fooTopicName)
                    .setPartitions(List.of(
                        new AlterShareGroupOffsetsRequestData.AlterShareGroupOffsetsRequestPartition()
                            .setPartitionIndex(0)
                            .setStartOffset(10L)
                    ))
            )));

        assertEquals(List.of(GroupMetadataManager.groupTargetAssignmentUpdateKey(groupId)), context.executor.cancelledTasks());
    }

    @Test
    public void testShareGroupAsyncTargetAssignmentCancelledOnGroupCreation() {
        // The new group's first epoch bump to 2 already cancels any run for epoch 2 or later as
        // stale, so only a run for epoch 1 reaches the cancellation on group creation. The only way
        // to schedule a run for epoch 1 is to upgrade a classic group at generation 0 to a consumer
        // group, so the test schedules its run for epoch 1 through such an upgrade.
        String groupId = "fooup";
        String memberId1 = Uuid.randomUuid().toString();
        String memberId2 = Uuid.randomUuid().toString();

        Uuid fooTopicId = Uuid.randomUuid();
        String fooTopicName = "foo";

        MockPartitionAssignor consumerAssignor = new MockPartitionAssignor("range");
        MockPartitionAssignor shareAssignor = new MockPartitionAssignor("range");

        CoordinatorMetadataImage metadataImage = new MetadataImageBuilder()
            .addTopic(fooTopicId, fooTopicName, 6)
            .buildCoordinatorMetadataImage();

        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withConfig(GroupCoordinatorConfig.CONSUMER_GROUP_MIGRATION_POLICY_CONFIG, ConsumerGroupMigrationPolicy.UPGRADE.toString())
            .withConfig(GroupCoordinatorConfig.CONSUMER_GROUP_ASSIGNMENT_INTERVAL_MS_CONFIG, 0)
            .withConfig(GroupCoordinatorConfig.CONSUMER_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, true)
            .withConfig(GroupCoordinatorConfig.CONSUMER_GROUP_ASSIGNORS_CONFIG, List.of(consumerAssignor))
            .withConfig(GroupCoordinatorConfig.SHARE_GROUP_ASSIGNMENT_INTERVAL_MS_CONFIG, 0)
            .withConfig(GroupCoordinatorConfig.SHARE_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, true)
            .withShareGroupAssignor(shareAssignor)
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

        // Delete the classic group.
        List<CoordinatorRecord> records = new ArrayList<>();
        context.groupMetadataManager.createGroupTombstoneRecordsAndCancelTimers(groupId, records);
        records.forEach(context::replay);
        context.commit();

        // Member 2 joins with the share protocol, creating a new share group. The stale assignor
        // run is cancelled and replaced.
        context.shareGroupHeartbeat(
            new ShareGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId2)
                .setMemberEpoch(0)
                .setSubscribedTopicNames(List.of(fooTopicName)));

        assertEquals(List.of(GroupMetadataManager.groupTargetAssignmentUpdateKey(groupId)), context.executor.cancelledTasks());
        assertTrue(context.executor.isScheduled(GroupMetadataManager.groupTargetAssignmentUpdateKey(groupId)));
    }

    @Test
    public void testShareGroupAsyncTargetAssignmentCancelledWhenLastMemberLeaves() {
        String groupId = "fooup";
        String memberId = Uuid.randomUuid().toString();

        Uuid fooTopicId = Uuid.randomUuid();
        String fooTopicName = "foo";

        MockPartitionAssignor assignor = new MockPartitionAssignor("range");

        CoordinatorMetadataImage metadataImage = new MetadataImageBuilder()
            .addTopic(fooTopicId, fooTopicName, 6)
            .buildCoordinatorMetadataImage();

        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withConfig(GroupCoordinatorConfig.SHARE_GROUP_ASSIGNMENT_INTERVAL_MS_CONFIG, 0)
            .withConfig(GroupCoordinatorConfig.SHARE_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, true)
            .withShareGroupAssignor(assignor)
            .withMetadataImage(metadataImage)
            .build();

        // Member joins the group and gets no assignment yet.
        context.shareGroupHeartbeat(
            new ShareGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId)
                .setMemberEpoch(0)
                .setSubscribedTopicNames(List.of(fooTopicName)));

        // Assignor for epoch 2 is scheduled on executor.
        assertTrue(context.executor.isScheduled(GroupMetadataManager.groupTargetAssignmentUpdateKey(groupId)));

        // Member leaves the group.
        CoordinatorResult<Map.Entry<ShareGroupHeartbeatResponseData, Optional<InitializeShareGroupStateParameters>>, CoordinatorRecord> result = context.shareGroupHeartbeat(
            new ShareGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId)
                .setMemberEpoch(LEAVE_GROUP_MEMBER_EPOCH));

        // The member's target assignment is tombstoned.
        assertRecordsEquals(
            List.of(
                GroupCoordinatorRecordHelpers.newShareGroupCurrentAssignmentTombstoneRecord(groupId, memberId),
                GroupCoordinatorRecordHelpers.newShareGroupTargetAssignmentTombstoneRecord(groupId, memberId),
                GroupCoordinatorRecordHelpers.newShareGroupMemberSubscriptionTombstoneRecord(groupId, memberId),
                GroupCoordinatorRecordHelpers.newShareGroupEpochRecord(groupId, 3, 0),
                GroupCoordinatorRecordHelpers.newShareGroupTargetAssignmentMetadataRecord(groupId, 3, 0L)
            ),
            result.records()
        );

        // The assignor run is cancelled.
        assertEquals(List.of(GroupMetadataManager.groupTargetAssignmentUpdateKey(groupId)), context.executor.cancelledTasks());
    }

    @Test
    public void testShareGroupAsyncTargetAssignmentWithRemovedMember() {
        String groupId = "fooup";
        String memberId1 = Uuid.randomUuid().toString();
        String memberId2 = Uuid.randomUuid().toString();

        Uuid fooTopicId = Uuid.randomUuid();
        String fooTopicName = "foo";

        MockPartitionAssignor assignor = new MockPartitionAssignor("range");

        CoordinatorMetadataImage metadataImage = new MetadataImageBuilder()
            .addTopic(fooTopicId, fooTopicName, 6)
            .buildCoordinatorMetadataImage();

        long groupMetadataHash = computeGroupHash(Map.of(
            fooTopicName, computeTopicHash(fooTopicName, metadataImage)));

        ShareGroupMember member1 = new ShareGroupMember.Builder(memberId1)
            .setMemberEpoch(10)
            .setPreviousMemberEpoch(10)
            .setClientId(DEFAULT_CLIENT_ID)
            .setClientHost(DEFAULT_CLIENT_ADDRESS.toString())
            .setSubscribedTopicNames(List.of(fooTopicName))
            .setAssignedPartitions(mkAssignment(mkTopicAssignment(fooTopicId, 0, 1, 2, 3, 4, 5)))
            .build();

        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withConfig(GroupCoordinatorConfig.SHARE_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, true)
            .withShareGroupAssignor(assignor)
            .withMetadataImage(metadataImage)
            .withShareGroup(new ShareGroupBuilder(groupId, 10)
                .withMember(member1)
                .withAssignment(memberId1, mkAssignment(mkTopicAssignment(fooTopicId, 0, 1, 2, 3, 4, 5)))
                .withAssignmentEpoch(10)
                .withMetadataHash(groupMetadataHash))
            .build();

        // Member 2 joins the group and gets no assignment yet.
        context.shareGroupHeartbeat(
            new ShareGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId2)
                .setMemberEpoch(0)
                .setSubscribedTopicNames(List.of(fooTopicName)));

        // Assignor for epoch 11 is scheduled on executor.
        assertTrue(context.executor.isScheduled(GroupMetadataManager.groupTargetAssignmentUpdateKey(groupId)));

        // Member 1 leaves the group.
        CoordinatorResult<Map.Entry<ShareGroupHeartbeatResponseData, Optional<InitializeShareGroupStateParameters>>, CoordinatorRecord> result = context.shareGroupHeartbeat(
            new ShareGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId1)
                .setMemberEpoch(LEAVE_GROUP_MEMBER_EPOCH));

        // The member's target assignment is tombstoned.
        assertRecordsEquals(
            List.of(
                GroupCoordinatorRecordHelpers.newShareGroupCurrentAssignmentTombstoneRecord(groupId, memberId1),
                GroupCoordinatorRecordHelpers.newShareGroupTargetAssignmentTombstoneRecord(groupId, memberId1),
                GroupCoordinatorRecordHelpers.newShareGroupMemberSubscriptionTombstoneRecord(groupId, memberId1),
                GroupCoordinatorRecordHelpers.newShareGroupEpochRecord(groupId, 12, groupMetadataHash)
            ),
            result.records()
        );

        // The group stays non-empty so the assignor run is not cancelled.
        assertTrue(context.executor.isScheduled(GroupMetadataManager.groupTargetAssignmentUpdateKey(groupId)));

        // Assignor completes on executor.
        assignor.prepareGroupAssignment(new GroupAssignment(Map.of(
            memberId1, new MemberAssignmentImpl(mkAssignment(
                mkTopicAssignment(fooTopicId, 0, 1, 2)
            )),
            memberId2, new MemberAssignmentImpl(mkAssignment(
                mkTopicAssignment(fooTopicId, 3, 4, 5)
            ))
        )));

        // The target assignment is written, excluding the removed member.
        List<MockCoordinatorExecutor.ExecutorResult<CoordinatorRecord>> tasks = context.processTasks();
        assertEquals(
            List.of(
                new MockCoordinatorExecutor.ExecutorResult<>(
                    GroupMetadataManager.groupTargetAssignmentUpdateKey(groupId),
                    new CoordinatorResult<>(List.of(
                        GroupCoordinatorRecordHelpers.newShareGroupTargetAssignmentRecord(groupId, memberId2, mkAssignment(
                            mkTopicAssignment(fooTopicId, 3, 4, 5)
                        )),
                        GroupCoordinatorRecordHelpers.newShareGroupTargetAssignmentMetadataRecord(groupId, 11, context.time.milliseconds())
                    ))
                )
            ),
            tasks
        );
    }

    @Test
    public void testShareGroupAsyncTargetAssignmentWithUpdatedMetadataImage() {
        String groupId = "fooup";
        String memberId1 = Uuid.randomUuid().toString();
        String memberId2 = Uuid.randomUuid().toString();

        Uuid fooTopicId = Uuid.randomUuid();
        String fooTopicName = "foo";

        SimpleAssignor assignor = new SimpleAssignor();

        MetadataImage metadataImage = new MetadataImageBuilder()
            .addTopic(fooTopicId, fooTopicName, 6)
            .build();

        long groupMetadataHash = computeGroupHash(Map.of(
            fooTopicName, computeTopicHash(fooTopicName, new KRaftCoordinatorMetadataImage(metadataImage))));

        ShareGroupMember member1 = new ShareGroupMember.Builder(memberId1)
            .setMemberEpoch(10)
            .setPreviousMemberEpoch(10)
            .setClientId(DEFAULT_CLIENT_ID)
            .setClientHost(DEFAULT_CLIENT_ADDRESS.toString())
            .setSubscribedTopicNames(List.of(fooTopicName))
            .setAssignedPartitions(mkAssignment(mkTopicAssignment(fooTopicId, 0, 1, 2)))
            .build();

        ShareGroupMember member2 = new ShareGroupMember.Builder(memberId2)
            .setMemberEpoch(10)
            .setPreviousMemberEpoch(10)
            .setClientId(DEFAULT_CLIENT_ID)
            .setClientHost(DEFAULT_CLIENT_ADDRESS.toString())
            .setSubscribedTopicNames(List.of(fooTopicName))
            .setAssignedPartitions(mkAssignment(mkTopicAssignment(fooTopicId, 3, 4, 5)))
            .build();

        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withConfig(GroupCoordinatorConfig.SHARE_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, true)
            .withShareGroupAssignor(assignor)
            .withMetadataImage(new KRaftCoordinatorMetadataImage(metadataImage))
            .withShareGroup(new ShareGroupBuilder(groupId, 10)
                .withMember(member1)
                .withMember(member2)
                .withAssignment(memberId1, mkAssignment(mkTopicAssignment(fooTopicId, 0, 1, 2)))
                .withAssignment(memberId2, mkAssignment(mkTopicAssignment(fooTopicId, 3, 4, 5)))
                .withAssignmentEpoch(10)
                .withMetadataHash(groupMetadataHash))
            .build();

        // The share partitions are initialized. Partitions 6 and 7 do not exist yet, but are initialized now because the
        // run only assigns share partitions that were initialized when it was scheduled. Otherwise, the run would not
        // assign them even if it read the updated metadata image. Partitions initialized while the run is in flight are
        // covered by testShareGroupAsyncTargetAssignmentWithPartitionInitialization.
        context.replay(GroupCoordinatorRecordHelpers.newShareGroupStatePartitionMetadataRecord(
            groupId,
            Map.of(),
            Map.of(fooTopicId, new InitMapValue(fooTopicName, Set.of(0, 1, 2, 3, 4, 5, 6, 7), 1)),
            Map.of()
        ));

        // Member 2 leaves the group.
        context.shareGroupHeartbeat(
            new ShareGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId2)
                .setMemberEpoch(LEAVE_GROUP_MEMBER_EPOCH));

        // Member 1 heartbeats.
        context.shareGroupHeartbeat(
            new ShareGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId1)
                .setMemberEpoch(10));

        // Assignor for epoch 11 is scheduled on executor.
        assertTrue(context.executor.isScheduled(GroupMetadataManager.groupTargetAssignmentUpdateKey(groupId)));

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

        // The target assignment is written, computed from the metadata image from when the run was scheduled.
        assertEquals(
            List.of(
                new MockCoordinatorExecutor.ExecutorResult<>(
                    GroupMetadataManager.groupTargetAssignmentUpdateKey(groupId),
                    new CoordinatorResult<>(List.of(
                        GroupCoordinatorRecordHelpers.newShareGroupTargetAssignmentRecord(groupId, memberId1, mkAssignment(
                            mkTopicAssignment(fooTopicId, 0, 1, 2, 3, 4, 5)
                        )),
                        GroupCoordinatorRecordHelpers.newShareGroupTargetAssignmentMetadataRecord(groupId, 11, context.time.milliseconds())
                    ))
                )
            ),
            context.processTasks()
        );
    }

    @Test
    public void testShareGroupAsyncTargetAssignmentWithOffloadDisabledWhileInFlight() {
        String groupId = "fooup";
        String memberId1 = Uuid.randomUuid().toString();
        String memberId2 = Uuid.randomUuid().toString();

        Uuid fooTopicId = Uuid.randomUuid();
        String fooTopicName = "foo";

        MockPartitionAssignor assignor = new MockPartitionAssignor("range");

        CoordinatorMetadataImage metadataImage = new MetadataImageBuilder()
            .addTopic(fooTopicId, fooTopicName, 6)
            .buildCoordinatorMetadataImage();

        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withConfig(GroupCoordinatorConfig.SHARE_GROUP_ASSIGNMENT_INTERVAL_MS_CONFIG, 0)
            .withConfig(GroupCoordinatorConfig.SHARE_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, true)
            .withShareGroupAssignor(assignor)
            .withMetadataImage(metadataImage)
            .build();

        // Member 1 joins the group and gets no assignment yet.
        context.shareGroupHeartbeat(
            new ShareGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId1)
                .setMemberEpoch(0)
                .setSubscribedTopicNames(List.of(fooTopicName)));

        // Assignor for epoch 2 is scheduled on executor.
        assertTrue(context.executor.isScheduled(GroupMetadataManager.groupTargetAssignmentUpdateKey(groupId)));

        // Assignor offloading is disabled for the group.
        Properties groupConfig = new Properties();
        groupConfig.put(GroupConfig.SHARE_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, false);
        context.updateGroupConfig(groupId, groupConfig);

        // Member 1 heartbeats while the run is in flight. The target assignment is not
        // computed in the heartbeat.
        CoordinatorResult<Map.Entry<ShareGroupHeartbeatResponseData, Optional<InitializeShareGroupStateParameters>>, CoordinatorRecord> result2 = context.shareGroupHeartbeat(
            new ShareGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId1)
                .setMemberEpoch(1));

        assertResponseEquals(
            new ShareGroupHeartbeatResponseData()
                .setMemberId(memberId1)
                .setMemberEpoch(1)
                .setHeartbeatIntervalMs(5000),
            result2.response().getKey()
        );
        assertEquals(List.of(), result2.records());

        // Assignor completes on executor.
        assignor.prepareGroupAssignment(new GroupAssignment(Map.of(
            memberId1, new MemberAssignmentImpl(mkAssignment(
                mkTopicAssignment(fooTopicId, 0, 1, 2, 3, 4, 5)
            ))
        )));

        // The target assignment is written.
        List<MockCoordinatorExecutor.ExecutorResult<CoordinatorRecord>> tasks = context.processTasks();
        assertEquals(
            List.of(
                new MockCoordinatorExecutor.ExecutorResult<>(
                    GroupMetadataManager.groupTargetAssignmentUpdateKey(groupId),
                    new CoordinatorResult<>(List.of(
                        GroupCoordinatorRecordHelpers.newShareGroupTargetAssignmentRecord(groupId, memberId1, mkAssignment(
                            mkTopicAssignment(fooTopicId, 0, 1, 2, 3, 4, 5)
                        )),
                        GroupCoordinatorRecordHelpers.newShareGroupTargetAssignmentMetadataRecord(groupId, 2, context.time.milliseconds())
                    ))
                )
            ),
            tasks
        );

        // Member 2 joins the group. The target assignment for epoch 3 is computed in the heartbeat.
        assignor.prepareGroupAssignment(new GroupAssignment(Map.of(
            memberId1, new MemberAssignmentImpl(mkAssignment(
                mkTopicAssignment(fooTopicId, 0, 1, 2)
            )),
            memberId2, new MemberAssignmentImpl(mkAssignment(
                mkTopicAssignment(fooTopicId, 3, 4, 5)
            ))
        )));
        CoordinatorResult<Map.Entry<ShareGroupHeartbeatResponseData, Optional<InitializeShareGroupStateParameters>>, CoordinatorRecord> result3 = context.shareGroupHeartbeat(
            new ShareGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId2)
                .setMemberEpoch(0)
                .setSubscribedTopicNames(List.of(fooTopicName)));

        assertResponseEquals(
            new ShareGroupHeartbeatResponseData()
                .setMemberId(memberId2)
                .setMemberEpoch(3)
                .setHeartbeatIntervalMs(5000)
                .setAssignment(new ShareGroupHeartbeatResponseData.Assignment()
                    .setTopicPartitions(List.of(
                        new ShareGroupHeartbeatResponseData.TopicPartitions()
                            .setTopicId(fooTopicId)
                            .setPartitions(List.of(3, 4, 5))
                    ))),
            result3.response().getKey()
        );

        ShareGroupMember expectedMember2 = new ShareGroupMember.Builder(memberId2)
            .setMemberEpoch(3)
            .setPreviousMemberEpoch(0)
            .setClientId(DEFAULT_CLIENT_ID)
            .setClientHost(DEFAULT_CLIENT_ADDRESS.toString())
            .setSubscribedTopicNames(List.of(fooTopicName))
            .setAssignedPartitions(mkAssignment(
                mkTopicAssignment(fooTopicId, 3, 4, 5)))
            .build();

        assertUnorderedRecordsEquals(
            List.of(
                List.of(GroupCoordinatorRecordHelpers.newShareGroupMemberSubscriptionRecord(groupId, expectedMember2)),
                List.of(GroupCoordinatorRecordHelpers.newShareGroupEpochRecord(groupId, 3, computeGroupHash(Map.of(
                    fooTopicName, computeTopicHash(fooTopicName, metadataImage)
                )))),
                List.of(
                    GroupCoordinatorRecordHelpers.newShareGroupTargetAssignmentRecord(groupId, memberId1, mkAssignment(
                        mkTopicAssignment(fooTopicId, 0, 1, 2)
                    )),
                    GroupCoordinatorRecordHelpers.newShareGroupTargetAssignmentRecord(groupId, memberId2, mkAssignment(
                        mkTopicAssignment(fooTopicId, 3, 4, 5)
                    ))
                ),
                List.of(GroupCoordinatorRecordHelpers.newShareGroupTargetAssignmentMetadataRecord(groupId, 3, context.time.milliseconds())),
                List.of(GroupCoordinatorRecordHelpers.newShareGroupCurrentAssignmentRecord(groupId, expectedMember2))
            ),
            result3.records()
        );

        // Assignor is not scheduled on executor.
        assertFalse(context.executor.isScheduled(GroupMetadataManager.groupTargetAssignmentUpdateKey(groupId)));
    }

    @Test
    public void testShareGroupAsyncTargetAssignmentWithDeletedGroup() {
        String groupId = "fooup";
        String memberId = Uuid.randomUuid().toString();

        Uuid fooTopicId = Uuid.randomUuid();
        String fooTopicName = "foo";

        MockPartitionAssignor assignor = new MockPartitionAssignor("range");

        CoordinatorMetadataImage metadataImage = new MetadataImageBuilder()
            .addTopic(fooTopicId, fooTopicName, 6)
            .buildCoordinatorMetadataImage();

        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withConfig(GroupCoordinatorConfig.SHARE_GROUP_ASSIGNMENT_INTERVAL_MS_CONFIG, 0)
            .withConfig(GroupCoordinatorConfig.SHARE_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, true)
            .withShareGroupAssignor(assignor)
            .withMetadataImage(metadataImage)
            .build();

        // Member joins the group and gets no assignment yet.
        context.shareGroupHeartbeat(
            new ShareGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(memberId)
                .setMemberEpoch(0)
                .setSubscribedTopicNames(List.of(fooTopicName)));

        // Assignor is scheduled on executor.
        assertTrue(context.executor.isScheduled(GroupMetadataManager.groupTargetAssignmentUpdateKey(groupId)));

        // Delete the group.
        List<CoordinatorRecord> records = new ArrayList<>();
        context.groupMetadataManager.createGroupTombstoneRecordsAndCancelTimers(groupId, records);
        records.forEach(context::replay);
        context.commit();

        // Assignor completes on executor.
        assignor.prepareGroupAssignment(new GroupAssignment(Map.of(
            memberId, new MemberAssignmentImpl(mkAssignment(
                mkTopicAssignment(fooTopicId, 0, 1, 2, 3, 4, 5)
            ))
        )));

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

    private Map<Uuid, InitMapValue> mkShareGroupStateMap(List<Map.Entry<Uuid, Map.Entry<String, Set<Integer>>>> entries) {
        Map<Uuid, InitMapValue> map = new HashMap<>();
        for (Map.Entry<Uuid, Map.Entry<String, Set<Integer>>> entry : entries) {
            map.put(entry.getKey(), new InitMapValue(entry.getValue().getKey(), entry.getValue().getValue(), 1));
        }
        return map;
    }

    private Map.Entry<Uuid, Map.Entry<String, Set<Integer>>> mkShareGroupStateMetadataEntry(Uuid topicId, String topicName, List<Integer> partitions) {
        return Map.entry(
            topicId,
            Map.entry(topicName, new LinkedHashSet<>(partitions))
        );
    }
}
