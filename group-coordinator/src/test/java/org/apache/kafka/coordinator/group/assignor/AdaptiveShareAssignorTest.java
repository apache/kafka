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
package org.apache.kafka.coordinator.group.assignor;

import org.apache.kafka.common.Uuid;
import org.apache.kafka.coordinator.common.runtime.MetadataImageBuilder;
import org.apache.kafka.coordinator.group.api.assignor.GroupAssignment;
import org.apache.kafka.coordinator.group.api.assignor.GroupSpec;
import org.apache.kafka.coordinator.group.api.assignor.MemberAssignment;
import org.apache.kafka.coordinator.group.api.assignor.ShareGroupPartitionAssignor;
import org.apache.kafka.coordinator.group.api.assignor.SubscribedTopicDescriber;
import org.apache.kafka.coordinator.group.api.assignor.SubscriptionType;
import org.apache.kafka.coordinator.group.modern.Assignment;
import org.apache.kafka.coordinator.group.modern.GroupSpecImpl;
import org.apache.kafka.coordinator.group.modern.MemberSubscriptionAndAssignmentImpl;
import org.apache.kafka.coordinator.group.modern.SubscribedTopicDescriberImpl;
import org.apache.kafka.coordinator.group.modern.share.ShareGroup.InitMapValue;
import org.apache.kafka.server.common.TopicIdPartition;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.apache.kafka.coordinator.group.api.assignor.SubscriptionType.HETEROGENEOUS;
import static org.apache.kafka.coordinator.group.api.assignor.SubscriptionType.HOMOGENEOUS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class AdaptiveShareAssignorTest {
    private static final Uuid TOPIC_ID = Uuid.randomUuid();
    private static final String TOPIC_NAME = "topic";
    private static final String GROUP_ID = "group";
    private static final long SAMPLE_MS = 5000;

    private final AdaptiveShareAssignor assignor = new AdaptiveShareAssignor(SAMPLE_MS, 30_000, 20);
    private final FakeLoadSource loadSource = new FakeLoadSource();

    private static final class FakeLoadSource implements ShareGroupLoadSource {
        private Map<TopicIdPartition, PartitionLoad> loads = Map.of();
        private int samples;

        @Override
        public Map<TopicIdPartition, PartitionLoad> sample(String groupId, Set<TopicIdPartition> partitions) {
            samples++;
            return loads;
        }
    }

    private static SubscribedTopicDescriber describer(int partitions) {
        return new SubscribedTopicDescriberImpl(new MetadataImageBuilder()
            .addTopic(TOPIC_ID, TOPIC_NAME, partitions)
            .buildCoordinatorMetadataImage());
    }

    private static GroupSpec spec(int partitions, Map<String, Map<Uuid, Set<Integer>>> assignments, SubscriptionType type) {
        Map<String, MemberSubscriptionAndAssignmentImpl> members = new HashMap<>();
        assignments.forEach((memberId, assignment) -> members.put(memberId, new MemberSubscriptionAndAssignmentImpl(
            Optional.empty(), Optional.empty(), Set.of(TOPIC_ID), new Assignment(assignment))));
        Set<Integer> initialized = IntStream.range(0, partitions).boxed().collect(Collectors.toSet());
        return new GroupSpecImpl.ShareGroupSpec(
            new MetadataImageBuilder().addTopic(TOPIC_ID, TOPIC_NAME, partitions).buildCoordinatorMetadataImage(),
            members,
            type,
            Map.of(TOPIC_ID, new InitMapValue(TOPIC_NAME, initialized, 0L)));
    }

    private static Map<String, Map<Uuid, Set<Integer>>> newMembers(int count) {
        Map<String, Map<Uuid, Set<Integer>>> members = new HashMap<>();
        for (int i = 0; i < count; i++) {
            members.put(String.format("member-%02d", i), Map.of());
        }
        return members;
    }

    private static Map<String, Map<Uuid, Set<Integer>>> current(GroupAssignment assignment) {
        Map<String, Map<Uuid, Set<Integer>>> members = new HashMap<>();
        assignment.members().forEach((memberId, memberAssignment) -> members.put(memberId, memberAssignment.partitions()));
        return members;
    }

    private static Map<TopicIdPartition, PartitionLoad> hotPartitionZero(int partitions) {
        Map<TopicIdPartition, PartitionLoad> loads = new HashMap<>();
        loads.put(new TopicIdPartition(TOPIC_ID, 0), new PartitionLoad(1960, 40, 4));
        for (int partition = 1; partition < partitions; partition++) {
            loads.put(new TopicIdPartition(TOPIC_ID, partition), new PartitionLoad(0, 10, 1));
        }
        return loads;
    }

    private static List<Integer> countsInOrder(GroupAssignment assignment, int partitions) {
        int[] counts = new int[partitions];
        assignment.members().values().forEach(member ->
            member.partitions().getOrDefault(TOPIC_ID, Set.of()).forEach(partition -> counts[partition]++));
        List<Integer> result = new ArrayList<>();
        for (int count : counts) {
            result.add(count);
        }
        return result;
    }

    private static void assertOnePartitionEach(GroupAssignment assignment) {
        assignment.members().forEach((memberId, member) ->
            assertEquals(1, member.partitions().values().stream().mapToInt(Set::size).sum(), memberId));
    }

    private static int movedMembers(GroupAssignment before, GroupAssignment after) {
        int moved = 0;
        for (Map.Entry<String, MemberAssignment> entry : after.members().entrySet()) {
            if (!entry.getValue().partitions().equals(before.members().get(entry.getKey()).partitions())) {
                moved++;
            }
        }
        return moved;
    }

    @Test
    public void testName() {
        assertEquals("adaptive", assignor.name());
        assertEquals("adaptive", assignor.forGroup(GROUP_ID).name());
    }

    @Test
    public void testEqualShareWithOnePartitionPerMember() {
        GroupAssignment assignment = assignor.assign(spec(10, newMembers(40), HOMOGENEOUS), describer(10));
        assertEquals(List.of(4, 4, 4, 4, 4, 4, 4, 4, 4, 4), countsInOrder(assignment, 10));
        assertOnePartitionEach(assignment);

        // The simple assignor would give some of 14 members two partitions; here each member reads one.
        assignment = assignor.assign(spec(10, newMembers(14), HOMOGENEOUS), describer(10));
        assertEquals(List.of(2, 2, 2, 2, 1, 1, 1, 1, 1, 1), countsInOrder(assignment, 10));
        assertOnePartitionEach(assignment);
    }

    @Test
    public void testFallsBackToSimpleAssignor() {
        SimpleAssignor simple = new SimpleAssignor();
        GroupSpec fewerMembersThanPartitions = spec(10, newMembers(3), HOMOGENEOUS);
        assertEquals(simple.assign(fewerMembersThanPartitions, describer(10)).members(),
            assignor.assign(fewerMembersThanPartitions, describer(10)).members());

        GroupSpec heterogeneous = spec(10, newMembers(20), HETEROGENEOUS);
        assertEquals(simple.assign(heterogeneous, describer(10)).members(),
            assignor.assign(heterogeneous, describer(10)).members());
    }

    @Test
    public void testLoadDecisionMovesFewestMembers() {
        assignor.loadSource(loadSource);
        loadSource.loads = hotPartitionZero(10);
        ShareGroupPartitionAssignor groupAssignor = assignor.forGroup(GROUP_ID);
        GroupAssignment first = groupAssignor.assign(spec(10, newMembers(40), HOMOGENEOUS), describer(10));

        assertFalse(assignor.reassignmentDue(GROUP_ID, first.members(), () -> true, 0));
        assertFalse(assignor.reassignmentDue(GROUP_ID, first.members(), () -> true, SAMPLE_MS - 1));
        assertEquals(1, loadSource.samples);
        assertTrue(assignor.reassignmentDue(GROUP_ID, first.members(), () -> true, SAMPLE_MS));
        // A pending decision stops sampling until an assignment uses it.
        assertFalse(assignor.reassignmentDue(GROUP_ID, first.members(), () -> true, 2 * SAMPLE_MS));
        assertEquals(2, loadSource.samples);

        GroupAssignment second = groupAssignor.assign(spec(10, current(first), HOMOGENEOUS), describer(10));
        assertEquals(List.of(12, 3, 3, 3, 3, 3, 3, 3, 3, 4), countsInOrder(second, 10));
        assertOnePartitionEach(second);
        assertEquals(8, movedMembers(first, second));

        // Without a new decision the layout stays.
        GroupAssignment third = groupAssignor.assign(spec(10, current(second), HOMOGENEOUS), describer(10));
        assertEquals(second.members(), third.members());
    }

    @Test
    public void testMembershipChangeDropsPendingDecision() {
        assignor.loadSource(loadSource);
        loadSource.loads = hotPartitionZero(10);
        ShareGroupPartitionAssignor groupAssignor = assignor.forGroup(GROUP_ID);
        GroupAssignment first = groupAssignor.assign(spec(10, newMembers(40), HOMOGENEOUS), describer(10));
        assignor.reassignmentDue(GROUP_ID, first.members(), () -> true, 0);
        assertTrue(assignor.reassignmentDue(GROUP_ID, first.members(), () -> true, SAMPLE_MS));

        // A member of partition 9 leaves before the decision is used.
        Map<String, Map<Uuid, Set<Integer>>> remaining = current(first);
        String leaving = remaining.entrySet().stream()
            .filter(entry -> entry.getValue().get(TOPIC_ID).contains(9))
            .findFirst().orElseThrow().getKey();
        remaining.remove(leaving);
        GroupAssignment second = groupAssignor.assign(spec(10, remaining, HOMOGENEOUS), describer(10));
        assertEquals(List.of(4, 4, 4, 4, 4, 4, 4, 4, 4, 3), countsInOrder(second, 10));
        assertEquals(0, movedMembers(first, second));

        // The next decision needs fresh samples.
        assertFalse(assignor.reassignmentDue(GROUP_ID, second.members(), () -> true, 2 * SAMPLE_MS));
        assertEquals(3, loadSource.samples);
    }

    @Test
    public void testLayoutFromAnotherAssignorIsNormalizedFirst() {
        assignor.loadSource(loadSource);
        GroupAssignment simple = new SimpleAssignor().assign(spec(3, newMembers(4), HOMOGENEOUS), describer(3));
        assertEquals(List.of(2, 2, 2), countsInOrder(simple, 3));

        assertTrue(assignor.reassignmentDue(GROUP_ID, simple.members(), () -> true, 0));
        assertEquals(0, loadSource.samples);

        GroupAssignment adaptive = assignor.forGroup(GROUP_ID).assign(spec(3, current(simple), HOMOGENEOUS), describer(3));
        assertEquals(List.of(1, 1, 2), countsInOrder(adaptive, 3));
        assertOnePartitionEach(adaptive);
    }

    @Test
    public void testNoSampleUntilMembersReconcile() {
        assignor.loadSource(loadSource);
        loadSource.loads = hotPartitionZero(10);
        GroupAssignment first = assignor.forGroup(GROUP_ID).assign(spec(10, newMembers(40), HOMOGENEOUS), describer(10));

        assertFalse(assignor.reassignmentDue(GROUP_ID, first.members(), () -> false, 0));
        assertEquals(0, loadSource.samples);
        assertFalse(assignor.reassignmentDue(GROUP_ID, first.members(), () -> true, 1));
        assertEquals(1, loadSource.samples);
    }

    @Test
    public void testNoChangeWithoutUsableLoad() {
        GroupAssignment first = assignor.forGroup(GROUP_ID).assign(spec(10, newMembers(40), HOMOGENEOUS), describer(10));
        for (int sample = 0; sample < 10; sample++) {
            assertFalse(assignor.reassignmentDue(GROUP_ID, first.members(), () -> true, sample * SAMPLE_MS));
        }

        assignor.loadSource((groupId, partitions) -> {
            throw new IllegalStateException("leader unavailable");
        });
        for (int sample = 10; sample < 20; sample++) {
            assertFalse(assignor.reassignmentDue(GROUP_ID, first.members(), () -> true, sample * SAMPLE_MS));
        }
    }
}
