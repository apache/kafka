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
import org.apache.kafka.common.message.StreamsGroupHeartbeatRequestData;
import org.apache.kafka.common.message.StreamsGroupHeartbeatRequestData.Subtopology;
import org.apache.kafka.common.message.StreamsGroupHeartbeatRequestData.TopicInfo;
import org.apache.kafka.common.message.StreamsGroupHeartbeatRequestData.Topology;
import org.apache.kafka.coordinator.common.runtime.CoordinatorMetadataImage;
import org.apache.kafka.coordinator.common.runtime.CoordinatorRecord;
import org.apache.kafka.coordinator.common.runtime.CoordinatorResult;
import org.apache.kafka.coordinator.common.runtime.MetadataImageBuilder;
import org.apache.kafka.coordinator.group.StreamsGroupTestUtil.StreamsTopicFixture;
import org.apache.kafka.coordinator.group.generated.StreamsGroupMetadataKey;
import org.apache.kafka.coordinator.group.generated.StreamsGroupMetadataValue;
import org.apache.kafka.coordinator.group.generated.StreamsGroupTargetAssignmentMemberKey;
import org.apache.kafka.coordinator.group.streams.AssignmentRefiner;
import org.apache.kafka.coordinator.group.streams.AssignmentRefinerImpl;
import org.apache.kafka.coordinator.group.streams.MockAssignmentRefiner;
import org.apache.kafka.coordinator.group.streams.MockTaskAssignor;
import org.apache.kafka.coordinator.group.streams.StreamsCoordinatorRecordHelpers;
import org.apache.kafka.coordinator.group.streams.StreamsGroup;
import org.apache.kafka.coordinator.group.streams.StreamsGroupBuilder;
import org.apache.kafka.coordinator.group.streams.StreamsGroupHeartbeatResult;
import org.apache.kafka.coordinator.group.streams.StreamsTopology;
import org.apache.kafka.coordinator.group.streams.TaskAssignmentTestUtil;
import org.apache.kafka.coordinator.group.streams.TaskRole;
import org.apache.kafka.coordinator.group.streams.TasksTuple;
import org.apache.kafka.coordinator.group.streams.TasksTupleWithEpochs;
import org.apache.kafka.coordinator.group.streams.assignor.AssignmentConfigsImpl;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;

import static org.apache.kafka.coordinator.group.GroupMetadataManagerTestContext.DEFAULT_PROCESS_ID;
import static org.apache.kafka.coordinator.group.GroupMetadataManagerTestUtils.streamsGroupMemberBuilderWithDefaults;
import static org.apache.kafka.coordinator.group.StreamsGroupTestUtil.mkResponseTasks;
import static org.apache.kafka.coordinator.group.StreamsGroupTestUtil.streamsTopicFixture;
import static org.apache.kafka.coordinator.group.Utils.computeGroupHash;
import static org.apache.kafka.coordinator.group.Utils.computeTopicHash;
import static org.apache.kafka.coordinator.group.streams.TaskAssignmentTestUtil.mkTasksTuple;
import static org.apache.kafka.coordinator.group.streams.TaskAssignmentTestUtil.mkTasksTupleWithCommonEpoch;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests refining the target assignment of streams groups, including warm-up tasks in {@link GroupMetadataManager}.
 */
public class GroupMetadataManagerStreamsAssignmentRefinementTest {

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
}
