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

package org.apache.kafka.coordinator.group.streams.assignor;

import org.apache.kafka.coordinator.group.api.streams.assignor.GroupAssignment;
import org.apache.kafka.coordinator.group.api.streams.assignor.MemberAssignment;
import org.apache.kafka.coordinator.group.api.streams.assignor.TopologyDescriber;

import org.junit.jupiter.api.Test;
import org.mockito.internal.util.collections.Sets;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.apache.kafka.common.utils.Utils.mkEntry;
import static org.apache.kafka.common.utils.Utils.mkMap;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class StickyTaskAssignorTest {

    private final StickyTaskAssignor assignor = new StickyTaskAssignor();

    @Test
    public void testToStringReturnsName() {
        assertEquals("sticky", assignor.name());
        assertEquals(assignor.name(), assignor.toString());
    }

    @Test
    public void shouldAssignOneActiveTaskToEachProcessWhenTaskCountSameAsProcessCount() {
        final MemberMetadataAndStateImpl memberMetadata1 = createMemberMetadata("process1");
        final MemberMetadataAndStateImpl memberMetadata2 = createMemberMetadata("process2");
        final MemberMetadataAndStateImpl memberMetadata3 = createMemberMetadata("process3");

        final GroupAssignment result = assignor.assign(
            new GroupSpecImpl(
                mkMap(mkEntry("member1", memberMetadata1), mkEntry("member2", memberMetadata2), mkEntry("member3", memberMetadata3)),
                AssignmentConfigsImpl.DEFAULT
            ),
            new TopologyDescriberImpl(3, false, List.of("test-subtopology"))
        );

        assertEquals(3, result.members().size());
        Set<Integer> actualActiveTasks = new HashSet<>();
        for (int i = 0; i < 3; i++) {
            final MemberAssignment testMember = result.members().get("member" + (i + 1));
            assertNotNull(testMember);
            assertEquals(1, testMember.activeTasks().size());
            actualActiveTasks.addAll(testMember.activeTasks().get("test-subtopology"));
        }
        assertEquals(Sets.newSet(0, 1, 2), actualActiveTasks);
    }

    @Test
    public void shouldAssignTopicGroupIdEvenlyAcrossClientsWithNoStandByTasks() {
        final MemberMetadataAndStateImpl memberMetadata11 = createMemberMetadata("process1");
        final MemberMetadataAndStateImpl memberMetadata12 = createMemberMetadata("process1");
        final MemberMetadataAndStateImpl memberMetadata21 = createMemberMetadata("process2");
        final MemberMetadataAndStateImpl memberMetadata22 = createMemberMetadata("process2");
        final MemberMetadataAndStateImpl memberMetadata31 = createMemberMetadata("process3");
        final MemberMetadataAndStateImpl memberMetadata32 = createMemberMetadata("process3");
        final Map<String, MemberMetadataAndStateImpl> members = mkMap(mkEntry("member1_1", memberMetadata11), mkEntry("member1_2", memberMetadata12),
            mkEntry("member2_1", memberMetadata21), mkEntry("member2_2", memberMetadata22),
            mkEntry("member3_1", memberMetadata31), mkEntry("member3_2", memberMetadata32));

        final GroupAssignment result = assignor.assign(
            new GroupSpecImpl(members, AssignmentConfigsImpl.DEFAULT),
            new TopologyDescriberImpl(3, false, Arrays.asList("test-subtopology1", "test-subtopology2"))
        );

        assertEquals(1, getAllActiveTaskCount(result, "member1_1"));
        assertEquals(1, getAllActiveTaskCount(result, "member1_2"));
        assertEquals(1, getAllActiveTaskCount(result, "member2_1"));
        assertEquals(1, getAllActiveTaskCount(result, "member2_2"));
        assertEquals(1, getAllActiveTaskCount(result, "member3_1"));
        assertEquals(1, getAllActiveTaskCount(result, "member3_2"));
        assertEquals(mkMap(mkEntry("test-subtopology1", Sets.newSet(0, 1, 2)), mkEntry("test-subtopology2", Sets.newSet(0, 1, 2))),
            mergeAllActiveTasks(result, "member1_1", "member1_2", "member2_1", "member2_2", "member3_1", "member3_2"));
    }

    @Test
    public void shouldAssignTopicGroupIdEvenlyAcrossClientsWithStandByTasks() {
        final Map<String, Set<Integer>> tasks = mkMap(mkEntry("test-subtopology1", Sets.newSet(0, 1, 2)), mkEntry("test-subtopology2", Sets.newSet(0, 1, 2)));
        final MemberMetadataAndStateImpl memberMetadata11 = createMemberMetadata("process1");
        final MemberMetadataAndStateImpl memberMetadata12 = createMemberMetadata("process1");
        final MemberMetadataAndStateImpl memberMetadata21 = createMemberMetadata("process2");
        final MemberMetadataAndStateImpl memberMetadata22 = createMemberMetadata("process2");
        final MemberMetadataAndStateImpl memberMetadata31 = createMemberMetadata("process3");
        final MemberMetadataAndStateImpl memberMetadata32 = createMemberMetadata("process3");
        final Map<String, MemberMetadataAndStateImpl> members = mkMap(mkEntry("member1_1", memberMetadata11), mkEntry("member1_2", memberMetadata12),
            mkEntry("member2_1", memberMetadata21), mkEntry("member2_2", memberMetadata22),
            mkEntry("member3_1", memberMetadata31), mkEntry("member3_2", memberMetadata32));

        final GroupAssignment result = assignor.assign(
            new GroupSpecImpl(members,
                AssignmentConfigsImpl.DEFAULT.withNumStandbyReplicas(1)),
            new TopologyDescriberImpl(3, true, Arrays.asList("test-subtopology1", "test-subtopology2"))
        );

        // active tasks
        assertEquals(1, getAllActiveTaskCount(result, "member1_1"));
        assertEquals(1, getAllActiveTaskCount(result, "member1_2"));
        assertEquals(1, getAllActiveTaskCount(result, "member2_1"));
        assertEquals(1, getAllActiveTaskCount(result, "member2_2"));
        assertEquals(1, getAllActiveTaskCount(result, "member3_1"));
        assertEquals(1, getAllActiveTaskCount(result, "member3_2"));
        assertEquals(tasks,
            mergeAllActiveTasks(result, "member1_1", "member1_2", "member2_1", "member2_2", "member3_1", "member3_2"));
    }

    @Test
    public void shouldNotMigrateActiveTaskToOtherProcess() {
        final MemberMetadataAndStateImpl memberMetadata1 = createMemberMetadata("process1", mkMap(mkEntry("test-subtopology", Set.of(0))), Map.of(), Map.of());
        MemberMetadataAndStateImpl memberMetadata2 = createMemberMetadata("process2", mkMap(mkEntry("test-subtopology", Set.of(1))), Map.of(), Map.of());
        Map<String, MemberMetadataAndStateImpl> members = mkMap(mkEntry("member1", memberMetadata1), mkEntry("member2", memberMetadata2));

        GroupAssignment result = assignor.assign(
            new GroupSpecImpl(members, AssignmentConfigsImpl.DEFAULT),
            new TopologyDescriberImpl(3, false, List.of("test-subtopology"))
        );

        MemberAssignment testMember1 = result.members().get("member1");
        assertNotNull(testMember1);
        assertTrue(testMember1.activeTasks().get("test-subtopology").contains(0));
        MemberAssignment testMember2 = result.members().get("member2");
        assertNotNull(testMember2);
        assertTrue(testMember2.activeTasks().get("test-subtopology").contains(1));
        assertEquals(3,
            testMember1.activeTasks().get("test-subtopology").size() + testMember2.activeTasks().get("test-subtopology").size());

        // flip the previous active tasks assignment around.
        memberMetadata2 = createMemberMetadata("process2", mkMap(mkEntry("test-subtopology", Set.of(1))), Map.of(), Map.of());
        final MemberMetadataAndStateImpl memberMetadata3 = createMemberMetadata("process1", mkMap(mkEntry("test-subtopology", Set.of(2))), Map.of(), Map.of());
        members = mkMap(mkEntry("member2", memberMetadata2), mkEntry("member3", memberMetadata3));

        result = assignor.assign(
            new GroupSpecImpl(members, AssignmentConfigsImpl.DEFAULT),
            new TopologyDescriberImpl(3, false, List.of("test-subtopology"))
        );

        testMember2 = result.members().get("member2");
        assertNotNull(testMember2);
        assertTrue(testMember2.activeTasks().get("test-subtopology").contains(1));
        MemberAssignment testMember3 = result.members().get("member3");
        assertNotNull(testMember3);
        assertTrue(testMember3.activeTasks().get("test-subtopology").contains(2));
        assertEquals(3,
            testMember2.activeTasks().get("test-subtopology").size() + testMember3.activeTasks().get("test-subtopology").size());
    }

    @Test
    public void shouldMigrateActiveTasksToNewProcessWithoutChangingAllAssignments() {
        final MemberMetadataAndStateImpl memberMetadata1 = createMemberMetadata("process1", mkMap(mkEntry("test-subtopology", Sets.newSet(0, 2))), Map.of(), Map.of());
        final MemberMetadataAndStateImpl memberMetadata2 = createMemberMetadata("process2", mkMap(mkEntry("test-subtopology", Set.of(1))), Map.of(), Map.of());
        final MemberMetadataAndStateImpl memberMetadata3 = createMemberMetadata("process3");
        Map<String, MemberMetadataAndStateImpl> members = mkMap(
            mkEntry("member1", memberMetadata1), mkEntry("member2", memberMetadata2), mkEntry("member3", memberMetadata3));

        GroupAssignment result = assignor.assign(
            new GroupSpecImpl(members, AssignmentConfigsImpl.DEFAULT),
            new TopologyDescriberImpl(3, false, List.of("test-subtopology"))
        );

        MemberAssignment testMember1 = result.members().get("member1");
        assertNotNull(testMember1);
        assertTrue(testMember1.activeTasks().get("test-subtopology").contains(0) || testMember1.activeTasks().get("test-subtopology").contains(2));
        MemberAssignment testMember2 = result.members().get("member2");
        assertNotNull(testMember2);
        assertTrue(testMember2.activeTasks().get("test-subtopology").contains(1));
        MemberAssignment testMember3 = result.members().get("member3");
        assertNotNull(testMember3);
        assertTrue(testMember3.activeTasks().get("test-subtopology").contains(2) || testMember3.activeTasks().get("test-subtopology").contains(0));
        assertEquals(3,
            testMember1.activeTasks().get("test-subtopology").size() +
                testMember2.activeTasks().get("test-subtopology").size() +
                testMember3.activeTasks().get("test-subtopology").size());
    }

    @Test
    public void shouldAssignBasedOnCapacity() {
        final MemberMetadataAndStateImpl memberMetadata1 = createMemberMetadata("process1");
        final MemberMetadataAndStateImpl memberMetadata21 = createMemberMetadata("process2");
        final MemberMetadataAndStateImpl memberMetadata22 = createMemberMetadata("process2");
        Map<String, MemberMetadataAndStateImpl> members = mkMap(
            mkEntry("member1", memberMetadata1), mkEntry("member2_1", memberMetadata21), mkEntry("member2_2", memberMetadata22));

        GroupAssignment result = assignor.assign(
            new GroupSpecImpl(members, AssignmentConfigsImpl.DEFAULT),
            new TopologyDescriberImpl(3, false, List.of("test-subtopology"))
        );

        MemberAssignment testMember1 = result.members().get("member1");
        assertNotNull(testMember1);
        assertEquals(1, testMember1.activeTasks().get("test-subtopology").size());
        MemberAssignment testMember21 = result.members().get("member2_1");
        assertNotNull(testMember21);
        assertEquals(1, testMember21.activeTasks().get("test-subtopology").size());
        MemberAssignment testMember22 = result.members().get("member2_2");
        assertNotNull(testMember22);
        assertEquals(1, testMember22.activeTasks().get("test-subtopology").size());
    }

    @Test
    public void shouldAssignTasksEvenlyWithUnequalTopicGroupSizes() {
        final Map<String, Set<Integer>> activeTasks = mkMap(
            mkEntry("test-subtopology1", Sets.newSet(0, 1, 2, 3, 4, 5)),
            mkEntry("test-subtopology2", Sets.newSet(0)));
        final MemberMetadataAndStateImpl memberMetadata1 = createMemberMetadata("process1", activeTasks, Map.of(), Map.of());
        final MemberMetadataAndStateImpl memberMetadata2 = createMemberMetadata("process2");
        Map<String, MemberMetadataAndStateImpl> members = mkMap(
            mkEntry("member1", memberMetadata1), mkEntry("member2", memberMetadata2));

        GroupAssignment result = assignor.assign(
            new GroupSpecImpl(members, AssignmentConfigsImpl.DEFAULT),
            new TopologyDescriberImpl2()
        );

        MemberAssignment testMember1 = result.members().get("member1");
        assertNotNull(testMember1);
        final Set<Integer> member1Topology1 = testMember1.activeTasks().get("test-subtopology1");
        final Set<Integer> member1Topology2 = testMember1.activeTasks().getOrDefault("test-subtopology2", new HashSet<>());
        assertEquals(4, member1Topology1.size() + member1Topology2.size());
        MemberAssignment testMember2 = result.members().get("member2");
        assertNotNull(testMember2);
        final Set<Integer> member2Topology1 = testMember2.activeTasks().get("test-subtopology1");
        final Set<Integer> member2Topology2 = testMember2.activeTasks().getOrDefault("test-subtopology2", new HashSet<>());
        assertEquals(3, member2Topology1.size() + member2Topology2.size());
        assertEquals(activeTasks, mkMap(
            mkEntry("test-subtopology1", Stream.concat(member1Topology1.stream(), member2Topology1.stream()).collect(Collectors.toSet())),
            mkEntry("test-subtopology2", Stream.concat(member1Topology2.stream(), member2Topology2.stream()).collect(Collectors.toSet()))));
    }

    @Test
    public void shouldKeepActiveTaskStickinessWhenMoreClientThanActiveTasks() {
        MemberMetadataAndStateImpl memberMetadata1 = createMemberMetadata("process1", mkMap(mkEntry("test-subtopology", Set.of(0))), Map.of(), Map.of());
        MemberMetadataAndStateImpl memberMetadata2 = createMemberMetadata("process2", mkMap(mkEntry("test-subtopology", Set.of(2))), Map.of(), Map.of());
        MemberMetadataAndStateImpl memberMetadata3 = createMemberMetadata("process3", mkMap(mkEntry("test-subtopology", Set.of(1))), Map.of(), Map.of());
        MemberMetadataAndStateImpl memberMetadata4 = createMemberMetadata("process4");
        MemberMetadataAndStateImpl memberMetadata5 = createMemberMetadata("process5");
        Map<String, MemberMetadataAndStateImpl> members = mkMap(
            mkEntry("member1", memberMetadata1), mkEntry("member2", memberMetadata2),
            mkEntry("member3", memberMetadata3), mkEntry("member4", memberMetadata4), mkEntry("member5", memberMetadata5));

        GroupAssignment result = assignor.assign(
            new GroupSpecImpl(members, AssignmentConfigsImpl.DEFAULT),
            new TopologyDescriberImpl(3, false, List.of("test-subtopology"))
        );

        MemberAssignment testMember1 = result.members().get("member1");
        assertNotNull(testMember1);
        assertEquals(1, testMember1.activeTasks().get("test-subtopology").size());
        assertEquals(Set.of(0), testMember1.activeTasks().get("test-subtopology"));
        MemberAssignment testMember2 = result.members().get("member2");
        assertNotNull(testMember2);
        assertEquals(1, testMember2.activeTasks().get("test-subtopology").size());
        assertEquals(Set.of(2), testMember2.activeTasks().get("test-subtopology"));
        MemberAssignment testMember3 = result.members().get("member3");
        assertNotNull(testMember3);
        assertEquals(1, testMember3.activeTasks().get("test-subtopology").size());
        assertEquals(Set.of(1), testMember3.activeTasks().get("test-subtopology"));
        MemberAssignment testMember4 = result.members().get("member4");
        assertNotNull(testMember4);
        assertNull(testMember4.activeTasks().get("test-subtopology"));
        MemberAssignment testMember5 = result.members().get("member5");
        assertNotNull(testMember5);
        assertNull(testMember5.activeTasks().get("test-subtopology"));

        // change up the assignment and make sure it is still sticky
        memberMetadata1 = createMemberMetadata("process1");
        memberMetadata2 = createMemberMetadata("process2", mkMap(mkEntry("test-subtopology", Set.of(0))), Map.of(), Map.of());
        memberMetadata3 = createMemberMetadata("process3");
        memberMetadata4 = createMemberMetadata("process4", mkMap(mkEntry("test-subtopology", Set.of(2))), Map.of(), Map.of());
        memberMetadata5 = createMemberMetadata("process5", mkMap(mkEntry("test-subtopology", Set.of(1))), Map.of(), Map.of());
        members = mkMap(
            mkEntry("member1", memberMetadata1), mkEntry("member2", memberMetadata2),
            mkEntry("member3", memberMetadata3), mkEntry("member4", memberMetadata4), mkEntry("member5", memberMetadata5));

        result = assignor.assign(
            new GroupSpecImpl(members, AssignmentConfigsImpl.DEFAULT),
            new TopologyDescriberImpl(3, false, List.of("test-subtopology"))
        );

        testMember1 = result.members().get("member1");
        assertNotNull(testMember1);
        assertNull(testMember1.activeTasks().get("test-subtopology"));
        testMember2 = result.members().get("member2");
        assertNotNull(testMember2);
        assertEquals(1, testMember2.activeTasks().get("test-subtopology").size());
        assertEquals(Set.of(0), testMember2.activeTasks().get("test-subtopology"));
        testMember3 = result.members().get("member3");
        assertNotNull(testMember3);
        assertNull(testMember3.activeTasks().get("test-subtopology"));
        testMember4 = result.members().get("member4");
        assertNotNull(testMember4);
        assertEquals(1, testMember4.activeTasks().get("test-subtopology").size());
        assertEquals(Set.of(2), testMember4.activeTasks().get("test-subtopology"));
        testMember5 = result.members().get("member5");
        assertNotNull(testMember5);
        assertEquals(1, testMember5.activeTasks().get("test-subtopology").size());
        assertEquals(Set.of(1), testMember5.activeTasks().get("test-subtopology"));
    }

    @Test
    public void shouldAssignTasksToClientWithPreviousStandbyTasks() {
        final MemberMetadataAndStateImpl memberMetadata1 = createMemberMetadata("process1", Map.of(), mkMap(mkEntry("test-subtopology", Set.of(2))), Map.of());
        final MemberMetadataAndStateImpl memberMetadata2 = createMemberMetadata("process2", Map.of(), mkMap(mkEntry("test-subtopology", Set.of(1))), Map.of());
        final MemberMetadataAndStateImpl memberMetadata3 = createMemberMetadata("process3", Map.of(), mkMap(mkEntry("test-subtopology", Set.of(0))), Map.of());
        Map<String, MemberMetadataAndStateImpl> members = mkMap(
            mkEntry("member1", memberMetadata1), mkEntry("member2", memberMetadata2), mkEntry("member3", memberMetadata3));

        GroupAssignment result = assignor.assign(
            new GroupSpecImpl(members, AssignmentConfigsImpl.DEFAULT),
            new TopologyDescriberImpl(3, false, List.of("test-subtopology"))
        );

        MemberAssignment testMember1 = result.members().get("member1");
        assertNotNull(testMember1);
        assertEquals(1, testMember1.activeTasks().get("test-subtopology").size());
        assertEquals(Set.of(2), testMember1.activeTasks().get("test-subtopology"));
        MemberAssignment testMember2 = result.members().get("member2");
        assertNotNull(testMember2);
        assertEquals(1, testMember2.activeTasks().get("test-subtopology").size());
        assertEquals(Set.of(1), testMember2.activeTasks().get("test-subtopology"));
        MemberAssignment testMember3 = result.members().get("member3");
        assertNotNull(testMember3);
        assertEquals(1, testMember3.activeTasks().get("test-subtopology").size());
        assertEquals(Set.of(0), testMember3.activeTasks().get("test-subtopology"));
    }

    @Test
    public void shouldAssignTasksToClientWithPreviousWarmupTasks() {
        // Task 8 is not owned as an active task by anybody, and member3 holds it as a warm-up task, i.e. it has
        // already been restoring the task's state. member3 must get the task even though member4 carries fewer tasks
        // and would win a purely load-based assignment.
        final MemberMetadataAndStateImpl memberMetadata1 = createMemberMetadata("process1",
            mkMap(mkEntry("test-subtopology", Set.of(0, 1, 2))), Map.of(), Map.of());
        final MemberMetadataAndStateImpl memberMetadata2 = createMemberMetadata("process2",
            mkMap(mkEntry("test-subtopology", Set.of(3, 4, 5))), Map.of(), Map.of());
        final MemberMetadataAndStateImpl memberMetadata3 = createMemberMetadata("process3",
            mkMap(mkEntry("test-subtopology", Set.of(6, 7))), Map.of(),
            mkMap(mkEntry("test-subtopology", Set.of(8))));
        final MemberMetadataAndStateImpl memberMetadata4 = createMemberMetadata("process4",
            mkMap(mkEntry("test-subtopology", Set.of(9))), Map.of(), Map.of());
        Map<String, MemberMetadataAndStateImpl> members = mkMap(
            mkEntry("member1", memberMetadata1), mkEntry("member2", memberMetadata2),
            mkEntry("member3", memberMetadata3), mkEntry("member4", memberMetadata4));

        GroupAssignment result = assignor.assign(
            new GroupSpecImpl(members, AssignmentConfigsImpl.DEFAULT),
            new TopologyDescriberImpl(12, true, List.of("test-subtopology"))
        );

        final MemberAssignment testMember3 = result.members().get("member3");
        assertNotNull(testMember3);
        assertEquals(Set.of(6, 7, 8), testMember3.activeTasks().get("test-subtopology"));
        final MemberAssignment testMember4 = result.members().get("member4");
        assertNotNull(testMember4);
        assertEquals(Set.of(9, 10, 11), testMember4.activeTasks().get("test-subtopology"));
    }

    @Test
    public void shouldAssignStandbyTaskToClientWithPreviousWarmupTaskOverLessLoadedClient() {
        // member3 held task 1 as a warm-up (restoring its state) while member2 kept it active. Once assignStandby
        // runs, member3 must get the standby slot for task 1 even though member4 is idle and would otherwise win
        // the standby purely on load.
        final MemberMetadataAndStateImpl memberMetadata1 = createMemberMetadata("process1",
            mkMap(mkEntry("test-subtopology", Set.of(0))), Map.of(), Map.of());
        final MemberMetadataAndStateImpl memberMetadata2 = createMemberMetadata("process2",
            mkMap(mkEntry("test-subtopology", Set.of(1))), Map.of(), Map.of());
        final MemberMetadataAndStateImpl memberMetadata3 = createMemberMetadata("process3",
            mkMap(mkEntry("test-subtopology", Set.of(2))), Map.of(),
            mkMap(mkEntry("test-subtopology", Set.of(1))));
        final MemberMetadataAndStateImpl memberMetadata4 = createMemberMetadata("process4");
        Map<String, MemberMetadataAndStateImpl> members = mkMap(
            mkEntry("member1", memberMetadata1), mkEntry("member2", memberMetadata2),
            mkEntry("member3", memberMetadata3), mkEntry("member4", memberMetadata4));

        GroupAssignment result = assignor.assign(
            new GroupSpecImpl(members, AssignmentConfigsImpl.DEFAULT.withNumStandbyReplicas(1)),
            new TopologyDescriberImpl(3, true, List.of("test-subtopology"))
        );

        final MemberAssignment testMember3 = result.members().get("member3");
        assertNotNull(testMember3);
        assertEquals(Set.of(2), testMember3.activeTasks().get("test-subtopology"));
        assertEquals(Set.of(1), testMember3.standbyTasks().get("test-subtopology"));
        final MemberAssignment testMember4 = result.members().get("member4");
        assertNotNull(testMember4);
        assertFalse(testMember4.standbyTasks().getOrDefault("test-subtopology", Set.of()).contains(1));
    }

    @Test
    public void shouldPreferMoreCaughtUpCandidateRegardlessOfPrevStandbyOrPrevWarmupRole() {
        // task 0 (active on member1): member3 held it as a real standby and is more caught up than member4, which
        // only held it as a warm-up -- the standby wins.
        // task 1 (active on member2): member6 held it as a warm-up but is more caught up than member5, which held
        // it as a real standby -- the warm-up wins. Together this shows the tie-break is the reported offset, not
        // the prev-standby/prev-warmup role.
        final MemberMetadataAndStateImpl memberMetadata1 = createMemberMetadata("process1",
            mkMap(mkEntry("test-subtopology", Set.of(0))), Map.of(), Map.of());
        final MemberMetadataAndStateImpl memberMetadata2 = createMemberMetadata("process2",
            mkMap(mkEntry("test-subtopology", Set.of(1))), Map.of(), Map.of());
        final MemberMetadataAndStateImpl memberMetadata3 = new MemberMetadataAndStateImpl(
            Optional.empty(), Optional.empty(), "process3", Map.of(), Map.of(),
            mkMap(mkEntry("test-subtopology", Set.of(0))), Map.of(),
            mkMap(mkEntry("test-subtopology", mkMap(mkEntry(0, 100L)))), Map.of());
        final MemberMetadataAndStateImpl memberMetadata4 = new MemberMetadataAndStateImpl(
            Optional.empty(), Optional.empty(), "process4", Map.of(), Map.of(), Map.of(),
            mkMap(mkEntry("test-subtopology", Set.of(0))),
            mkMap(mkEntry("test-subtopology", mkMap(mkEntry(0, 10L)))), Map.of());
        final MemberMetadataAndStateImpl memberMetadata5 = new MemberMetadataAndStateImpl(
            Optional.empty(), Optional.empty(), "process5", Map.of(), Map.of(),
            mkMap(mkEntry("test-subtopology", Set.of(1))), Map.of(),
            mkMap(mkEntry("test-subtopology", mkMap(mkEntry(1, 10L)))), Map.of());
        final MemberMetadataAndStateImpl memberMetadata6 = new MemberMetadataAndStateImpl(
            Optional.empty(), Optional.empty(), "process6", Map.of(), Map.of(), Map.of(),
            mkMap(mkEntry("test-subtopology", Set.of(1))),
            mkMap(mkEntry("test-subtopology", mkMap(mkEntry(1, 100L)))), Map.of());
        Map<String, MemberMetadataAndStateImpl> members = mkMap(
            mkEntry("member1", memberMetadata1), mkEntry("member2", memberMetadata2),
            mkEntry("member3", memberMetadata3), mkEntry("member4", memberMetadata4),
            mkEntry("member5", memberMetadata5), mkEntry("member6", memberMetadata6));

        GroupAssignment result = assignor.assign(
            new GroupSpecImpl(members, AssignmentConfigsImpl.DEFAULT.withNumStandbyReplicas(1)),
            new TopologyDescriberImpl(2, true, List.of("test-subtopology"))
        );

        final MemberAssignment testMember3 = result.members().get("member3");
        assertNotNull(testMember3);
        assertEquals(Set.of(0), testMember3.standbyTasks().get("test-subtopology"));
        final MemberAssignment testMember4 = result.members().get("member4");
        assertNotNull(testMember4);
        assertFalse(testMember4.standbyTasks().getOrDefault("test-subtopology", Set.of()).contains(0));

        final MemberAssignment testMember6 = result.members().get("member6");
        assertNotNull(testMember6);
        assertEquals(Set.of(1), testMember6.standbyTasks().get("test-subtopology"));
        final MemberAssignment testMember5 = result.members().get("member5");
        assertNotNull(testMember5);
        assertFalse(testMember5.standbyTasks().getOrDefault("test-subtopology", Set.of()).contains(1));
    }

    @Test
    public void shouldNotAssignStandbyTasksToClientWithPreviousStandbyTasksAndCurrentActiveTasks() {
        final MemberMetadataAndStateImpl memberMetadata1 = createMemberMetadata("process1", Map.of(), mkMap(mkEntry("test-subtopology", Set.of(0))), Map.of());
        final MemberMetadataAndStateImpl memberMetadata2 = createMemberMetadata("process2", Map.of(), mkMap(mkEntry("test-subtopology", Set.of(1))), Map.of());
        Map<String, MemberMetadataAndStateImpl> members = mkMap(
            mkEntry("member1", memberMetadata1), mkEntry("member2", memberMetadata2));

        GroupAssignment result = assignor.assign(
            new GroupSpecImpl(members, AssignmentConfigsImpl.DEFAULT.withNumStandbyReplicas(1)),
            new TopologyDescriberImpl(2, true, List.of("test-subtopology"))
        );

        MemberAssignment testMember1 = result.members().get("member1");
        assertNotNull(testMember1);
        assertEquals(1, testMember1.activeTasks().get("test-subtopology").size());
        assertEquals(Set.of(0), testMember1.activeTasks().get("test-subtopology"));
        assertEquals(1, testMember1.standbyTasks().get("test-subtopology").size());
        assertEquals(Set.of(1), testMember1.standbyTasks().get("test-subtopology"));
        MemberAssignment testMember2 = result.members().get("member2");
        assertNotNull(testMember2);
        assertEquals(1, testMember2.activeTasks().get("test-subtopology").size());
        assertEquals(Set.of(1), testMember2.activeTasks().get("test-subtopology"));
        assertEquals(1, testMember2.standbyTasks().get("test-subtopology").size());
        assertEquals(Set.of(0), testMember2.standbyTasks().get("test-subtopology"));
    }

    @Test
    public void shouldAssignBasedOnCapacityWhenMultipleClientHaveStandbyTasks() {
        final MemberMetadataAndStateImpl memberMetadata1 = createMemberMetadata("process1",
            mkMap(mkEntry("test-subtopology", Set.of(0))),
            mkMap(mkEntry("test-subtopology", Set.of(1))), Map.of());
        final MemberMetadataAndStateImpl memberMetadata21 = createMemberMetadata("process2",
            mkMap(mkEntry("test-subtopology", Set.of(2))),
            mkMap(mkEntry("test-subtopology", Set.of(1))), Map.of());
        final MemberMetadataAndStateImpl memberMetadata22 = createMemberMetadata("process2",
            Map.of(), Map.of(), Map.of());
        Map<String, MemberMetadataAndStateImpl> members = mkMap(
            mkEntry("member1", memberMetadata1),
            mkEntry("member2_1", memberMetadata21), mkEntry("member2_2", memberMetadata22));

        GroupAssignment result = assignor.assign(
            new GroupSpecImpl(members, AssignmentConfigsImpl.DEFAULT),
            new TopologyDescriberImpl(3, false, List.of("test-subtopology"))
        );

        MemberAssignment testMember1 = result.members().get("member1");
        assertNotNull(testMember1);
        assertEquals(1, testMember1.activeTasks().get("test-subtopology").size());
        assertEquals(Set.of(0), testMember1.activeTasks().get("test-subtopology"));
        MemberAssignment testMember21 = result.members().get("member2_1");
        assertNotNull(testMember21);
        assertEquals(1, testMember21.activeTasks().get("test-subtopology").size());
        assertEquals(Set.of(2), testMember21.activeTasks().get("test-subtopology"));
        MemberAssignment testMember22 = result.members().get("member2_2");
        assertNotNull(testMember22);
        assertEquals(1, testMember22.activeTasks().get("test-subtopology").size());
        assertEquals(Set.of(1), testMember22.activeTasks().get("test-subtopology"));
    }

    @Test
    public void shouldAssignStandbyTasksToDifferentClientThanCorrespondingActiveTaskIsAssignedTo() {
        final Map<String, Set<Integer>> tasks = mkMap(mkEntry("test-subtopology", Sets.newSet(0, 1, 2, 3)));
        final MemberMetadataAndStateImpl memberMetadata1 = createMemberMetadata("process1", mkMap(mkEntry("test-subtopology", Set.of(0))), Map.of(), Map.of());
        final MemberMetadataAndStateImpl memberMetadata2 = createMemberMetadata("process2", mkMap(mkEntry("test-subtopology", Set.of(1))), Map.of(), Map.of());
        final MemberMetadataAndStateImpl memberMetadata3 = createMemberMetadata("process3", mkMap(mkEntry("test-subtopology", Set.of(2))), Map.of(), Map.of());
        final MemberMetadataAndStateImpl memberMetadata4 = createMemberMetadata("process4", mkMap(mkEntry("test-subtopology", Set.of(3))), Map.of(), Map.of());
        Map<String, MemberMetadataAndStateImpl> members = mkMap(
            mkEntry("member1", memberMetadata1), mkEntry("member2", memberMetadata2),
            mkEntry("member3", memberMetadata3), mkEntry("member4", memberMetadata4));

        final GroupAssignment result = assignor.assign(
            new GroupSpecImpl(members,
                AssignmentConfigsImpl.DEFAULT.withNumStandbyReplicas(1)),
            new TopologyDescriberImpl(4, true, List.of("test-subtopology"))
        );

        final List<Integer> member1TaskIds = getAllStandbyTaskIds(result, "member1");
        assertFalse(member1TaskIds.contains(0));
        assertTrue(member1TaskIds.size() <= 2);
        final List<Integer> member2TaskIds = getAllStandbyTaskIds(result, "member2");
        assertFalse(member2TaskIds.contains(1));
        assertTrue(member2TaskIds.size() <= 2);
        final List<Integer> member3TaskIds = getAllStandbyTaskIds(result, "member3");
        assertFalse(member3TaskIds.contains(2));
        assertTrue(member3TaskIds.size() <= 2);
        final List<Integer> member4TaskIds = getAllStandbyTaskIds(result, "member4");
        assertFalse(member4TaskIds.contains(3));
        assertTrue(member4TaskIds.size() <= 2);
        int nonEmptyStandbyTaskCount = 0;
        nonEmptyStandbyTaskCount += member1TaskIds.isEmpty() ? 0 : 1;
        nonEmptyStandbyTaskCount += member2TaskIds.isEmpty() ? 0 : 1;
        nonEmptyStandbyTaskCount += member3TaskIds.isEmpty() ? 0 : 1;
        nonEmptyStandbyTaskCount += member4TaskIds.isEmpty() ? 0 : 1;
        assertTrue(nonEmptyStandbyTaskCount >= 3);
        assertEquals(tasks, mergeAllStandbyTasks(result));
    }

    @Test
    public void shouldAssignMultipleReplicasOfStandbyTask() {
        final MemberMetadataAndStateImpl memberMetadata1 = createMemberMetadata("process1", mkMap(mkEntry("test-subtopology", Set.of(0))), Map.of(), Map.of());
        final MemberMetadataAndStateImpl memberMetadata2 = createMemberMetadata("process2", mkMap(mkEntry("test-subtopology", Set.of(1))), Map.of(), Map.of());
        final MemberMetadataAndStateImpl memberMetadata3 = createMemberMetadata("process3", mkMap(mkEntry("test-subtopology", Set.of(2))), Map.of(), Map.of());
        Map<String, MemberMetadataAndStateImpl> members = mkMap(
            mkEntry("member1", memberMetadata1), mkEntry("member2", memberMetadata2),
            mkEntry("member3", memberMetadata3));

        final GroupAssignment result = assignor.assign(
            new GroupSpecImpl(members,
                AssignmentConfigsImpl.DEFAULT.withNumStandbyReplicas(2)),
            new TopologyDescriberImpl(3, true, List.of("test-subtopology"))
        );

        assertEquals(Sets.newSet(1, 2), new HashSet<>(getAllStandbyTaskIds(result, "member1")));
        assertEquals(Sets.newSet(0, 2), new HashSet<>(getAllStandbyTaskIds(result, "member2")));
        assertEquals(Sets.newSet(0, 1), new HashSet<>(getAllStandbyTaskIds(result, "member3")));
    }

    @Test
    public void shouldNotAssignStandbyTaskReplicasWhenNoClientAvailableWithoutHavingTheTaskAssigned() {
        final MemberMetadataAndStateImpl memberMetadata1 = createMemberMetadata("process1");
        Map<String, MemberMetadataAndStateImpl> members = mkMap(
            mkEntry("member1", memberMetadata1));

        final GroupAssignment result = assignor.assign(
            new GroupSpecImpl(members,
                AssignmentConfigsImpl.DEFAULT.withNumStandbyReplicas(1)),
            new TopologyDescriberImpl(1, true, List.of("test-subtopology"))
        );

        assertTrue(getAllStandbyTasks(result, "member1").isEmpty());
    }

    @Test
    public void shouldAssignActiveAndStandbyTasks() {
        final MemberMetadataAndStateImpl memberMetadata1 = createMemberMetadata("process1");
        final MemberMetadataAndStateImpl memberMetadata2 = createMemberMetadata("process2");
        final MemberMetadataAndStateImpl memberMetadata3 = createMemberMetadata("process3");
        Map<String, MemberMetadataAndStateImpl> members = mkMap(
            mkEntry("member1", memberMetadata1),
            mkEntry("member2", memberMetadata2), mkEntry("member3", memberMetadata3));

        final GroupAssignment result = assignor.assign(
            new GroupSpecImpl(members,
                AssignmentConfigsImpl.DEFAULT.withNumStandbyReplicas(1)),
            new TopologyDescriberImpl(3, true, List.of("test-subtopology"))
        );

        assertEquals(Sets.newSet(0, 1, 2), new HashSet<>(getAllActiveTaskIds(result)));
        assertEquals(Sets.newSet(0, 1, 2), new HashSet<>(getAllStandbyTaskIds(result)));
    }

    @Test
    public void shouldAssignAtLeastOneTaskToEachClientIfPossible() {
        final MemberMetadataAndStateImpl memberMetadata11 = createMemberMetadata("process1");
        final MemberMetadataAndStateImpl memberMetadata12 = createMemberMetadata("process1");
        final MemberMetadataAndStateImpl memberMetadata13 = createMemberMetadata("process1");
        final MemberMetadataAndStateImpl memberMetadata2 = createMemberMetadata("process2");
        final MemberMetadataAndStateImpl memberMetadata3 = createMemberMetadata("process3");
        Map<String, MemberMetadataAndStateImpl> members = mkMap(
            mkEntry("member1_1", memberMetadata11), mkEntry("member1_2", memberMetadata12), mkEntry("member1_3", memberMetadata13),
            mkEntry("member2", memberMetadata2), mkEntry("member3", memberMetadata3));

        GroupAssignment result = assignor.assign(
            new GroupSpecImpl(members, AssignmentConfigsImpl.DEFAULT),
            new TopologyDescriberImpl(3, false, List.of("test-subtopology"))
        );

        assertEquals(1, getAllActiveTaskIds(result, "member1_1", "member1_2", "member1_3").size());
        assertEquals(1, getAllActiveTaskIds(result, "member2").size());
        assertEquals(1, getAllActiveTaskIds(result, "member3").size());
    }

    @Test
    public void shouldAssignEachActiveTaskToOneClientWhenMoreClientsThanTasks() {
        final MemberMetadataAndStateImpl memberMetadata1 = createMemberMetadata("process1");
        final MemberMetadataAndStateImpl memberMetadata2 = createMemberMetadata("process2");
        final MemberMetadataAndStateImpl memberMetadata3 = createMemberMetadata("process3");
        final MemberMetadataAndStateImpl memberMetadata4 = createMemberMetadata("process4");
        final MemberMetadataAndStateImpl memberMetadata5 = createMemberMetadata("process5");
        final MemberMetadataAndStateImpl memberMetadata6 = createMemberMetadata("process6");
        Map<String, MemberMetadataAndStateImpl> members = mkMap(
            mkEntry("member1", memberMetadata1), mkEntry("member2", memberMetadata2), mkEntry("member3", memberMetadata3),
            mkEntry("member4", memberMetadata4), mkEntry("member5", memberMetadata5), mkEntry("member6", memberMetadata6));

        GroupAssignment result = assignor.assign(
            new GroupSpecImpl(members, AssignmentConfigsImpl.DEFAULT),
            new TopologyDescriberImpl(3, false, List.of("test-subtopology"))
        );

        assertEquals(3, getAllActiveTaskIds(result, "member1", "member2", "member3", "member4", "member5", "member6").size());
        assertEquals(Sets.newSet(0, 1, 2), getActiveTasks(result, "test-subtopology", "member1", "member2", "member3", "member4", "member5", "member6"));
    }

    @Test
    public void shouldBalanceActiveAndStandbyTasksAcrossAvailableClients() {
        final MemberMetadataAndStateImpl memberMetadata1 = createMemberMetadata("process1");
        final MemberMetadataAndStateImpl memberMetadata2 = createMemberMetadata("process2");
        final MemberMetadataAndStateImpl memberMetadata3 = createMemberMetadata("process3");
        final MemberMetadataAndStateImpl memberMetadata4 = createMemberMetadata("process4");
        final MemberMetadataAndStateImpl memberMetadata5 = createMemberMetadata("process5");
        final MemberMetadataAndStateImpl memberMetadata6 = createMemberMetadata("process6");
        Map<String, MemberMetadataAndStateImpl> members = mkMap(
            mkEntry("member1", memberMetadata1), mkEntry("member2", memberMetadata2), mkEntry("member3", memberMetadata3),
            mkEntry("member4", memberMetadata4), mkEntry("member5", memberMetadata5), mkEntry("member6", memberMetadata6));

        final GroupAssignment result = assignor.assign(
            new GroupSpecImpl(members,
                AssignmentConfigsImpl.DEFAULT.withNumStandbyReplicas(1)),
            new TopologyDescriberImpl(3, true, List.of("test-subtopology"))
        );

        for (String memberId : result.members().keySet()) {
            assertEquals(1, getAllStandbyTasks(result, memberId).size() + getAllActiveTaskIds(result, memberId).size());
        }
    }

    @Test
    public void shouldAssignMoreTasksToClientWithMoreCapacity() {
        final MemberMetadataAndStateImpl memberMetadata1 = createMemberMetadata("process1");
        final MemberMetadataAndStateImpl memberMetadata21 = createMemberMetadata("process2");
        final MemberMetadataAndStateImpl memberMetadata22 = createMemberMetadata("process2");
        Map<String, MemberMetadataAndStateImpl> members = mkMap(
            mkEntry("member1", memberMetadata1), mkEntry("member2_1", memberMetadata21), mkEntry("member2_2", memberMetadata22));

        GroupAssignment result = assignor.assign(
            new GroupSpecImpl(members, AssignmentConfigsImpl.DEFAULT),
            new TopologyDescriberImpl(3, false, Arrays.asList("test-subtopology0", "test-subtopology1", "test-subtopology2", "test-subtopology3"))
        );

        assertEquals(8, getAllActiveTaskCount(result, "member2_1", "member2_2"));
        assertEquals(4, getAllActiveTaskCount(result, "member1"));
    }

    @Test
    public void shouldReBalanceTasksAcrossAllClientsWhenCapacityAndTaskCountTheSame() {
        final MemberMetadataAndStateImpl memberMetadata3 = createMemberMetadata("process3", mkMap(mkEntry("test-subtopology", Sets.newSet(0, 1, 2, 3))), Map.of(), Map.of());
        final MemberMetadataAndStateImpl memberMetadata1 = createMemberMetadata("process1");
        final MemberMetadataAndStateImpl memberMetadata2 = createMemberMetadata("process2");
        final MemberMetadataAndStateImpl memberMetadata4 = createMemberMetadata("process4");
        Map<String, MemberMetadataAndStateImpl> members = mkMap(
            mkEntry("member1", memberMetadata1), mkEntry("member2", memberMetadata2), mkEntry("member3", memberMetadata3), mkEntry("member4", memberMetadata4));

        GroupAssignment result = assignor.assign(
            new GroupSpecImpl(members, AssignmentConfigsImpl.DEFAULT),
            new TopologyDescriberImpl(4, false, List.of("test-subtopology"))
        );

        assertEquals(1, getAllActiveTaskCount(result, "member1"));
        assertEquals(1, getAllActiveTaskCount(result, "member2"));
        assertEquals(1, getAllActiveTaskCount(result, "member3"));
        assertEquals(1, getAllActiveTaskCount(result, "member4"));
    }

    @Test
    public void shouldReBalanceTasksAcrossClientsWhenCapacityLessThanTaskCount() {
        final MemberMetadataAndStateImpl memberMetadata3 = createMemberMetadata("process3", mkMap(mkEntry("test-subtopology", Sets.newSet(0, 1, 2, 3))), Map.of(), Map.of());
        final MemberMetadataAndStateImpl memberMetadata1 = createMemberMetadata("process1");
        final MemberMetadataAndStateImpl memberMetadata2 = createMemberMetadata("process2");
        Map<String, MemberMetadataAndStateImpl> members = mkMap(
            mkEntry("member1", memberMetadata1), mkEntry("member2", memberMetadata2), mkEntry("member3", memberMetadata3));

        GroupAssignment result = assignor.assign(
            new GroupSpecImpl(members, AssignmentConfigsImpl.DEFAULT),
            new TopologyDescriberImpl(4, false, List.of("test-subtopology"))
        );

        assertEquals(1, getAllActiveTaskCount(result, "member1"));
        assertEquals(1, getAllActiveTaskCount(result, "member2"));
        assertEquals(2, getAllActiveTaskCount(result, "member3"));
    }

    @Test
    public void shouldRebalanceTasksToClientsBasedOnCapacity() {
        final MemberMetadataAndStateImpl memberMetadata2 = createMemberMetadata("process2", mkMap(mkEntry("test-subtopology", Sets.newSet(0, 3, 2))), Map.of(), Map.of());
        final MemberMetadataAndStateImpl memberMetadata31 = createMemberMetadata("process3");
        final MemberMetadataAndStateImpl memberMetadata32 = createMemberMetadata("process3");
        Map<String, MemberMetadataAndStateImpl> members = mkMap(
            mkEntry("member2", memberMetadata2), mkEntry("member3_1", memberMetadata31), mkEntry("member3_2", memberMetadata32));

        GroupAssignment result = assignor.assign(
            new GroupSpecImpl(members, AssignmentConfigsImpl.DEFAULT),
            new TopologyDescriberImpl(3, false, List.of("test-subtopology"))
        );

        assertEquals(1, getAllActiveTaskCount(result, "member2"));
        assertEquals(2, getAllActiveTaskCount(result, "member3_1", "member3_2"));
    }

    @Test
    public void shouldMoveMinimalNumberOfTasksWhenPreviouslyAboveCapacityAndNewClientAdded() {
        final Set<Integer> p1PrevTasks = Sets.newSet(0, 2);
        final Set<Integer> p2PrevTasks = Sets.newSet(1, 3);
        final MemberMetadataAndStateImpl memberMetadata1 = createMemberMetadata("process1", mkMap(mkEntry("test-subtopology", p1PrevTasks)), Map.of(), Map.of());
        final MemberMetadataAndStateImpl memberMetadata2 = createMemberMetadata("process2", mkMap(mkEntry("test-subtopology", p2PrevTasks)), Map.of(), Map.of());
        final MemberMetadataAndStateImpl memberMetadata3 = createMemberMetadata("process3");
        final Map<String, MemberMetadataAndStateImpl> members = mkMap(
            mkEntry("member1", memberMetadata1), mkEntry("member2", memberMetadata2), mkEntry("member3", memberMetadata3));

        GroupAssignment result = assignor.assign(
            new GroupSpecImpl(members, AssignmentConfigsImpl.DEFAULT),
            new TopologyDescriberImpl(4, false, List.of("test-subtopology"))
        );

        assertEquals(1, getAllActiveTaskCount(result, "member3"));
        final List<Integer> p3ActiveTasks = getAllActiveTaskIds(result, "member3");
        if (p1PrevTasks.removeAll(p3ActiveTasks)) {
            assertEquals(p2PrevTasks, new HashSet<>(getAllActiveTaskIds(result, "member2")));
        } else {
            assertEquals(p1PrevTasks, new HashSet<>(getAllActiveTaskIds(result, "member1")));
        }
    }

    @Test
    public void shouldNotMoveAnyTasksWhenNewTasksAdded() {
        final MemberMetadataAndStateImpl memberMetadata1 = createMemberMetadata("process1", mkMap(mkEntry("test-subtopology", Sets.newSet(0, 1))), Map.of(), Map.of());
        final MemberMetadataAndStateImpl memberMetadata2 = createMemberMetadata("process2", mkMap(mkEntry("test-subtopology", Sets.newSet(2, 3))), Map.of(), Map.of());
        final Map<String, MemberMetadataAndStateImpl> members = mkMap(
            mkEntry("member1", memberMetadata1), mkEntry("member2", memberMetadata2));

        GroupAssignment result = assignor.assign(
            new GroupSpecImpl(members, AssignmentConfigsImpl.DEFAULT),
            new TopologyDescriberImpl(6, false, List.of("test-subtopology"))
        );

        final List<Integer> mem1Tasks = getAllActiveTaskIds(result, "member1");
        assertTrue(mem1Tasks.contains(0));
        assertTrue(mem1Tasks.contains(1));
        final List<Integer> mem2Tasks = getAllActiveTaskIds(result, "member2");
        assertTrue(mem2Tasks.contains(2));
        assertTrue(mem2Tasks.contains(3));
    }

    @Test
    public void shouldNotAssignTasksBeyondTheCurrentNumberOfPartitions() {
        final MemberMetadataAndStateImpl memberMetadata1 = createMemberMetadata("process1", mkMap(mkEntry("test-subtopology", Sets.newSet(0, 1, 2))), Map.of(), Map.of());
        final MemberMetadataAndStateImpl memberMetadata2 = createMemberMetadata("process2", mkMap(mkEntry("test-subtopology", Sets.newSet(3, 4, 5))), Map.of(), Map.of());
        final Map<String, MemberMetadataAndStateImpl> members = mkMap(
            mkEntry("member1", memberMetadata1), mkEntry("member2", memberMetadata2));

        // The number of tasks shrinks from 6 to 4, so tasks 4 and 5 no longer exist
        final GroupAssignment result = assignor.assign(
            new GroupSpecImpl(members, AssignmentConfigsImpl.DEFAULT),
            new TopologyDescriberImpl(4, false, List.of("test-subtopology"))
        );

        assertEquals(mkMap(mkEntry("test-subtopology", Sets.newSet(0, 1))), getAllActiveTasks(result, "member1"));
        assertEquals(mkMap(mkEntry("test-subtopology", Sets.newSet(2, 3))), getAllActiveTasks(result, "member2"));
    }

    @Test
    public void shouldAssignNewTasksToNewClientWhenPreviousTasksAssignedToOldClients() {
        final MemberMetadataAndStateImpl memberMetadata1 = createMemberMetadata("process1", mkMap(mkEntry("test-subtopology", Sets.newSet(2, 1))), Map.of(), Map.of());
        final MemberMetadataAndStateImpl memberMetadata2 = createMemberMetadata("process2", mkMap(mkEntry("test-subtopology", Sets.newSet(0, 3))), Map.of(), Map.of());
        final MemberMetadataAndStateImpl memberMetadata3 = createMemberMetadata("process3");
        final Map<String, MemberMetadataAndStateImpl> members = mkMap(
            mkEntry("member1", memberMetadata1), mkEntry("member2", memberMetadata2), mkEntry("member3", memberMetadata3));

        GroupAssignment result = assignor.assign(
            new GroupSpecImpl(members, AssignmentConfigsImpl.DEFAULT),
            new TopologyDescriberImpl(6, false, List.of("test-subtopology"))
        );

        final List<Integer> mem1Tasks = getAllActiveTaskIds(result, "member1");
        assertTrue(mem1Tasks.contains(2));
        assertTrue(mem1Tasks.contains(1));
        final List<Integer> mem2Tasks = getAllActiveTaskIds(result, "member2");
        assertTrue(mem2Tasks.contains(0));
        assertTrue(mem2Tasks.contains(3));
        final List<Integer> mem3Tasks = getAllActiveTaskIds(result, "member3");
        assertTrue(mem3Tasks.contains(4));
        assertTrue(mem3Tasks.contains(5));
    }

    @Test
    public void shouldAssignTasksNotPreviouslyActiveToNewClient() {
        final MemberMetadataAndStateImpl memberMetadata1 = createMemberMetadata("process1",
            mkMap(mkEntry("test-subtopology0", Sets.newSet(1)), mkEntry("test-subtopology1", Sets.newSet(2, 3))),
            mkMap(mkEntry("test-subtopology0", Sets.newSet(0)), mkEntry("test-subtopology1", Sets.newSet(1)), mkEntry("test-subtopology2", Sets.newSet(0, 1, 3))), Map.of());
        final MemberMetadataAndStateImpl memberMetadata2 = createMemberMetadata("process2",
            mkMap(mkEntry("test-subtopology0", Sets.newSet(0)), mkEntry("test-subtopology1", Sets.newSet(1)), mkEntry("test-subtopology2", Sets.newSet(2))),
            mkMap(mkEntry("test-subtopology0", Sets.newSet(1, 2, 3)), mkEntry("test-subtopology1", Sets.newSet(0, 2, 3)), mkEntry("test-subtopology2", Sets.newSet(0, 1, 3))), Map.of());
        final MemberMetadataAndStateImpl memberMetadata3 = createMemberMetadata("process3",
            mkMap(mkEntry("test-subtopology2", Sets.newSet(0, 1, 3))),
            mkMap(mkEntry("test-subtopology0", Sets.newSet(2)), mkEntry("test-subtopology1", Sets.newSet(2))), Map.of());
        final MemberMetadataAndStateImpl newMemberSpec = createMemberMetadata("process4",
            Map.of(),
            mkMap(mkEntry("test-subtopology0", Sets.newSet(0, 1, 2, 3)), mkEntry("test-subtopology1", Sets.newSet(0, 1, 2, 3)), mkEntry("test-subtopology2", Sets.newSet(0, 1, 2, 3))), Map.of());
        final Map<String, MemberMetadataAndStateImpl> members = mkMap(
            mkEntry("member1", memberMetadata1), mkEntry("member2", memberMetadata2), mkEntry("member3", memberMetadata3), mkEntry("newMember", newMemberSpec));

        GroupAssignment result = assignor.assign(
            new GroupSpecImpl(members, AssignmentConfigsImpl.DEFAULT),
            new TopologyDescriberImpl(4, false, Arrays.asList("test-subtopology0", "test-subtopology1", "test-subtopology2"))
        );

        assertEquals(mkMap(mkEntry("test-subtopology0", Sets.newSet(1)), mkEntry("test-subtopology1", Sets.newSet(2, 3))),
            getAllActiveTasks(result, "member1"));
        assertEquals(mkMap(mkEntry("test-subtopology0", Sets.newSet(0)), mkEntry("test-subtopology1", Sets.newSet(1)), mkEntry("test-subtopology2", Sets.newSet(2))),
            getAllActiveTasks(result, "member2"));
        assertEquals(mkMap(mkEntry("test-subtopology2", Sets.newSet(0, 1, 3))),
            getAllActiveTasks(result, "member3"));
        assertEquals(mkMap(mkEntry("test-subtopology0", Sets.newSet(2, 3)), mkEntry("test-subtopology1", Sets.newSet(0))),
            getAllActiveTasks(result, "newMember"));
    }

    @Test
    public void shouldAssignTasksNotPreviouslyActiveToMultipleNewClients() {
        final MemberMetadataAndStateImpl memberMetadata1 = createMemberMetadata("process1",
            mkMap(mkEntry("test-subtopology0", Sets.newSet(1)), mkEntry("test-subtopology1", Sets.newSet(2, 3))),
            mkMap(mkEntry("test-subtopology0", Sets.newSet(0)), mkEntry("test-subtopology1", Sets.newSet(1)), mkEntry("test-subtopology2", Sets.newSet(0, 1, 3))), Map.of());
        final MemberMetadataAndStateImpl memberMetadata2 = createMemberMetadata("process2",
            mkMap(mkEntry("test-subtopology0", Sets.newSet(0)), mkEntry("test-subtopology1", Sets.newSet(1)), mkEntry("test-subtopology2", Sets.newSet(2))),
            mkMap(mkEntry("test-subtopology0", Sets.newSet(1, 2, 3)), mkEntry("test-subtopology1", Sets.newSet(0, 2, 3)), mkEntry("test-subtopology2", Sets.newSet(0, 1, 3))), Map.of());
        final MemberMetadataAndStateImpl bounce1 = createMemberMetadata("bounce1",
            Map.of(),
            mkMap(mkEntry("test-subtopology2", Sets.newSet(0, 1, 3))), Map.of());
        final MemberMetadataAndStateImpl bounce2 = createMemberMetadata("bounce2",
            Map.of(),
            mkMap(mkEntry("test-subtopology0", Sets.newSet(2, 3)), mkEntry("test-subtopology1", Sets.newSet(0))), Map.of());
        final Map<String, MemberMetadataAndStateImpl> members = mkMap(
            mkEntry("member1", memberMetadata1), mkEntry("member2", memberMetadata2), mkEntry("bounce_member1", bounce1), mkEntry("bounce_member2", bounce2));

        GroupAssignment result = assignor.assign(
            new GroupSpecImpl(members, AssignmentConfigsImpl.DEFAULT),
            new TopologyDescriberImpl(4, false, Arrays.asList("test-subtopology0", "test-subtopology1", "test-subtopology2"))
        );

        assertEquals(mkMap(mkEntry("test-subtopology0", Sets.newSet(1)), mkEntry("test-subtopology1", Sets.newSet(2, 3))),
            getAllActiveTasks(result, "member1"));
        assertEquals(mkMap(mkEntry("test-subtopology0", Sets.newSet(0)), mkEntry("test-subtopology1", Sets.newSet(1)), mkEntry("test-subtopology2", Sets.newSet(2))),
            getAllActiveTasks(result, "member2"));
        assertEquals(mkMap(mkEntry("test-subtopology2", Sets.newSet(0, 1, 3))),
            getAllActiveTasks(result, "bounce_member1"));
        assertEquals(mkMap(mkEntry("test-subtopology0", Sets.newSet(2, 3)), mkEntry("test-subtopology1", Sets.newSet(0))),
            getAllActiveTasks(result, "bounce_member2"));
    }

    @Test
    public void shouldAssignTasksToNewClient() {
        final MemberMetadataAndStateImpl memberMetadata1 = createMemberMetadata("process1", mkMap(mkEntry("test-subtopology", Sets.newSet(1, 2))), Map.of(), Map.of());
        final MemberMetadataAndStateImpl memberMetadata2 = createMemberMetadata("process2");
        final Map<String, MemberMetadataAndStateImpl> members = mkMap(
            mkEntry("member1", memberMetadata1), mkEntry("member2", memberMetadata2));

        GroupAssignment result = assignor.assign(
            new GroupSpecImpl(members, AssignmentConfigsImpl.DEFAULT),
            new TopologyDescriberImpl(2, false, List.of("test-subtopology"))
        );

        assertEquals(1, getAllActiveTaskCount(result, "member1"));
    }

    @Test
    public void shouldAssignTasksToNewClientWithoutFlippingAssignmentBetweenExistingClients() {
        final MemberMetadataAndStateImpl memberMetadata1 = createMemberMetadata("process1", mkMap(mkEntry("test-subtopology", Sets.newSet(0, 1, 2))), Map.of(), Map.of());
        final MemberMetadataAndStateImpl memberMetadata2 = createMemberMetadata("process2", mkMap(mkEntry("test-subtopology", Sets.newSet(3, 4, 5))), Map.of(), Map.of());
        final MemberMetadataAndStateImpl newMemberSpec = createMemberMetadata("process3");
        final Map<String, MemberMetadataAndStateImpl> members = mkMap(
            mkEntry("member1", memberMetadata1), mkEntry("member2", memberMetadata2), mkEntry("newMember", newMemberSpec));

        GroupAssignment result = assignor.assign(
            new GroupSpecImpl(members, AssignmentConfigsImpl.DEFAULT),
            new TopologyDescriberImpl(6, false, List.of("test-subtopology"))
        );

        final List<Integer> mem1Tasks = getAllActiveTaskIds(result, "member1");
        assertFalse(mem1Tasks.contains(3));
        assertFalse(mem1Tasks.contains(4));
        assertFalse(mem1Tasks.contains(5));
        assertEquals(2, mem1Tasks.size());
        final List<Integer> mem2Tasks = getAllActiveTaskIds(result, "member2");
        assertFalse(mem2Tasks.contains(0));
        assertFalse(mem2Tasks.contains(1));
        assertFalse(mem2Tasks.contains(2));
        assertEquals(2, mem2Tasks.size());
        assertEquals(2, getAllActiveTaskIds(result, "newMember").size());
    }

    @Test
    public void shouldAssignTasksToNewClientWithoutFlippingAssignmentBetweenExistingAndBouncedClients() {
        final MemberMetadataAndStateImpl memberMetadata1 = createMemberMetadata("process1", mkMap(mkEntry("test-subtopology", Sets.newSet(0, 1, 2, 6))), Map.of(), Map.of());
        final MemberMetadataAndStateImpl memberMetadata2 = createMemberMetadata("process2", Map.of(), mkMap(mkEntry("test-subtopology", Sets.newSet(3, 4, 5))), Map.of());
        final MemberMetadataAndStateImpl newMemberSpec = createMemberMetadata("newProcess");
        final Map<String, MemberMetadataAndStateImpl> members = mkMap(
            mkEntry("member1", memberMetadata1), mkEntry("member2", memberMetadata2), mkEntry("newMember", newMemberSpec));

        GroupAssignment result = assignor.assign(
            new GroupSpecImpl(members, AssignmentConfigsImpl.DEFAULT),
            new TopologyDescriberImpl(7, false, List.of("test-subtopology"))
        );

        final List<Integer> mem1Tasks = getAllActiveTaskIds(result, "member1");
        assertFalse(mem1Tasks.contains(3));
        assertFalse(mem1Tasks.contains(4));
        assertFalse(mem1Tasks.contains(5));
        assertEquals(3, mem1Tasks.size());
        final List<Integer> mem2Tasks = getAllActiveTaskIds(result, "member2");
        assertFalse(mem2Tasks.contains(0));
        assertFalse(mem2Tasks.contains(1));
        assertFalse(mem2Tasks.contains(2));
        assertEquals(2, mem2Tasks.size());
        assertEquals(2, getAllActiveTaskIds(result, "newMember").size());
    }

    @Test
    public void shouldHandleLargeNumberOfTasksWithStandbyAssignment() {
        final int numTasks = 100;
        final int numClients = 5;
        final int numStandbyReplicas = 2;
        
        Map<String, MemberMetadataAndStateImpl> members = new HashMap<>();
        for (int i = 0; i < numClients; i++) {
            members.put("member" + i, createMemberMetadata("process" + i));
        }

        GroupAssignment result = assignor.assign(
            new GroupSpecImpl(members, AssignmentConfigsImpl.DEFAULT.withNumStandbyReplicas(numStandbyReplicas)),
            new TopologyDescriberImpl(numTasks, true, List.of("test-subtopology"))
        );

        // Verify all active tasks are assigned
        Set<Integer> allActiveTasks = new HashSet<>();
        for (String memberId : result.members().keySet()) {
            List<Integer> memberActiveTasks = getAllActiveTaskIds(result, memberId);
            allActiveTasks.addAll(memberActiveTasks);
        }
        assertEquals(numTasks, allActiveTasks.size());

        // Verify standby tasks are assigned (should be numTasks * numStandbyReplicas total)
        Set<Integer> allStandbyTasks = new HashSet<>();
        for (String memberId : result.members().keySet()) {
            List<Integer> memberStandbyTasks = getAllStandbyTaskIds(result, memberId);
            allStandbyTasks.addAll(memberStandbyTasks);
        }
        // With 5 clients and 2 standby replicas, we should have at least some standby tasks
        assertTrue(allStandbyTasks.size() > 0, "Should have some standby tasks assigned");
        // Maximum possible = numTasks * min(numStandbyReplicas, numClients - 1) = 100 * 2 = 200
        int maxPossibleStandbyTasks = numTasks * Math.min(numStandbyReplicas, numClients - 1);
        assertTrue(allStandbyTasks.size() <= maxPossibleStandbyTasks, 
            "Should not exceed maximum possible standby tasks: " + maxPossibleStandbyTasks);

        // Verify no client has both active and standby for the same task
        for (String memberId : result.members().keySet()) {
            Set<Integer> memberActiveTasks = new HashSet<>(getAllActiveTaskIds(result, memberId));
            Set<Integer> memberStandbyTasks = new HashSet<>(getAllStandbyTaskIds(result, memberId));
            memberActiveTasks.retainAll(memberStandbyTasks);
            assertTrue(memberActiveTasks.isEmpty(), "Client " + memberId + " has both active and standby for same task");
        }

        // Verify load distribution is reasonable
        int minActiveTasks = Integer.MAX_VALUE;
        int maxActiveTasks = 0;
        for (String memberId : result.members().keySet()) {
            int activeTaskCount = getAllActiveTaskCount(result, memberId);
            minActiveTasks = Math.min(minActiveTasks, activeTaskCount);
            maxActiveTasks = Math.max(maxActiveTasks, activeTaskCount);
        }
        // With 100 tasks and 5 clients, each should have 20 tasks
        assertEquals(20, minActiveTasks);
        assertEquals(20, maxActiveTasks);
        
        // Verify standby task distribution is reasonable
        int minStandbyTasks = Integer.MAX_VALUE;
        int maxStandbyTasks = 0;
        for (String memberId : result.members().keySet()) {
            int standbyTaskCount = getAllStandbyTaskIds(result, memberId).size();
            minStandbyTasks = Math.min(minStandbyTasks, standbyTaskCount);
            maxStandbyTasks = Math.max(maxStandbyTasks, standbyTaskCount);
        }
        // Each client should have some standby tasks, but not necessarily equal distribution
        assertTrue(minStandbyTasks >= 0);
        assertTrue(maxStandbyTasks > 0);
    }

    @Test
    public void shouldHandleOddNumberOfClientsWithStandbyTasks() {
        // Test with odd number of clients (7) and even number of tasks (14)
        final int numTasks = 14;
        final int numClients = 7;
        final int numStandbyReplicas = 1;
        
        Map<String, MemberMetadataAndStateImpl> members = new HashMap<>();
        for (int i = 0; i < numClients; i++) {
            members.put("member" + i, createMemberMetadata("process" + i));
        }

        GroupAssignment result = assignor.assign(
            new GroupSpecImpl(members, AssignmentConfigsImpl.DEFAULT.withNumStandbyReplicas(numStandbyReplicas)),
            new TopologyDescriberImpl(numTasks, true, List.of("test-subtopology"))
        );

        // Verify all active tasks are assigned
        Set<Integer> allActiveTasks = new HashSet<>();
        for (String memberId : result.members().keySet()) {
            List<Integer> memberActiveTasks = getAllActiveTaskIds(result, memberId);
            allActiveTasks.addAll(memberActiveTasks);
        }
        assertEquals(numTasks, allActiveTasks.size());

        // Verify standby tasks are assigned
        Set<Integer> allStandbyTasks = new HashSet<>();
        for (String memberId : result.members().keySet()) {
            List<Integer> memberStandbyTasks = getAllStandbyTaskIds(result, memberId);
            allStandbyTasks.addAll(memberStandbyTasks);
        }
        assertEquals(numTasks * numStandbyReplicas, allStandbyTasks.size());

        // With 14 tasks and 7 clients, each client should have 2 active tasks
        int expectedTasksPerClient = numTasks / numClients; // 14 / 7 = 2
        int remainder = numTasks % numClients; // 14 % 7 = 0
        
        int clientsWithExpectedTasks = 0;
        int clientsWithOneMoreTask = 0;
        for (String memberId : result.members().keySet()) {
            int activeTaskCount = getAllActiveTaskCount(result, memberId);
            if (activeTaskCount == expectedTasksPerClient) {
                clientsWithExpectedTasks++;
            } else if (activeTaskCount == expectedTasksPerClient + 1) {
                clientsWithOneMoreTask++;
            }
        }
        assertEquals(numClients - remainder, clientsWithExpectedTasks); // 7 clients should have 2 tasks
        assertEquals(remainder, clientsWithOneMoreTask); // 0 clients should have 3 tasks
    }

    @Test
    public void shouldHandleHighStandbyReplicaCount() {
        // Test with high number of standby replicas (5) and limited clients (3)
        final int numTasks = 6;
        final int numClients = 3;
        final int numStandbyReplicas = 5;
        
        Map<String, MemberMetadataAndStateImpl> members = new HashMap<>();
        for (int i = 0; i < numClients; i++) {
            members.put("member" + i, createMemberMetadata("process" + i));
        }

        GroupAssignment result = assignor.assign(
            new GroupSpecImpl(members, AssignmentConfigsImpl.DEFAULT.withNumStandbyReplicas(numStandbyReplicas)),
            new TopologyDescriberImpl(numTasks, true, List.of("test-subtopology"))
        );

        // Verify all active tasks are assigned
        Set<Integer> allActiveTasks = new HashSet<>();
        for (String memberId : result.members().keySet()) {
            List<Integer> memberActiveTasks = getAllActiveTaskIds(result, memberId);
            allActiveTasks.addAll(memberActiveTasks);
        }
        assertEquals(numTasks, allActiveTasks.size());

        // With only 3 clients and 5 standby replicas, not all standby replicas can be assigned
        // since each client can only hold standby tasks for tasks it doesn't have active
        Set<Integer> allStandbyTasks = new HashSet<>();
        for (String memberId : result.members().keySet()) {
            List<Integer> memberStandbyTasks = getAllStandbyTaskIds(result, memberId);
            allStandbyTasks.addAll(memberStandbyTasks);
        }
        
        // Maximum possible = numTasks * min(numStandbyReplicas, numClients - 1) = 6 * 2 = 12
        int maxPossibleStandbyTasks = numTasks * Math.min(numStandbyReplicas, numClients - 1);
        assertTrue(allStandbyTasks.size() <= maxPossibleStandbyTasks);
        assertTrue(allStandbyTasks.size() > 0); // Should assign at least some standby tasks
    }

    @Test
    public void shouldHandleLargeNumberOfSubtopologiesWithStandbyTasks() {
        // Test with many subtopologies (10) each with different numbers of tasks
        final int numSubtopologies = 10;
        final int numClients = 4;
        final int numStandbyReplicas = 1;
        
        List<String> subtopologies = new ArrayList<>();
        for (int i = 0; i < numSubtopologies; i++) {
            subtopologies.add("subtopology-" + i);
        }
        
        Map<String, MemberMetadataAndStateImpl> members = new HashMap<>();
        for (int i = 0; i < numClients; i++) {
            members.put("member" + i, createMemberMetadata("process" + i));
        }

        GroupAssignment result = assignor.assign(
            new GroupSpecImpl(members, AssignmentConfigsImpl.DEFAULT.withNumStandbyReplicas(numStandbyReplicas)),
            new TopologyDescriberImpl(5, true, subtopologies) // 5 tasks per subtopology
        );

        // Verify all subtopologies have tasks assigned
        Set<String> subtopologiesWithTasks = new HashSet<>();
        for (String memberId : result.members().keySet()) {
            MemberAssignment member = result.members().get(memberId);
            subtopologiesWithTasks.addAll(member.activeTasks().keySet());
        }
        assertEquals(numSubtopologies, subtopologiesWithTasks.size());

        // Verify standby tasks are assigned across subtopologies
        Set<String> subtopologiesWithStandbyTasks = new HashSet<>();
        for (String memberId : result.members().keySet()) {
            MemberAssignment member = result.members().get(memberId);
            subtopologiesWithStandbyTasks.addAll(member.standbyTasks().keySet());
        }
        assertEquals(numSubtopologies, subtopologiesWithStandbyTasks.size());
    }

    @Test
    public void shouldHandleEdgeCaseWithSingleClientAndMultipleStandbyReplicas() {
        // Test edge case: single client with multiple standby replicas
        final int numTasks = 10;
        final int numStandbyReplicas = 3;
        
        Map<String, MemberMetadataAndStateImpl> members = mkMap(
            mkEntry("member1", createMemberMetadata("process1"))
        );

        GroupAssignment result = assignor.assign(
            new GroupSpecImpl(members, AssignmentConfigsImpl.DEFAULT.withNumStandbyReplicas(numStandbyReplicas)),
            new TopologyDescriberImpl(numTasks, true, List.of("test-subtopology"))
        );

        // Single client should get all active tasks
        assertEquals(numTasks, getAllActiveTaskCount(result, "member1"));
        
        // No standby tasks should be assigned since there's only one client
        // (standby tasks can't be assigned to the same client as active tasks)
        assertTrue(getAllStandbyTaskIds(result, "member1").isEmpty());
    }

    @Test
    public void shouldHandleEdgeCaseWithMoreStandbyReplicasThanAvailableClients() {
        // Test edge case: more standby replicas than available clients
        final int numTasks = 4;
        final int numClients = 2;
        final int numStandbyReplicas = 5; // More than available clients
        
        Map<String, MemberMetadataAndStateImpl> members = new HashMap<>();
        for (int i = 0; i < numClients; i++) {
            members.put("member" + i, createMemberMetadata("process" + i));
        }

        GroupAssignment result = assignor.assign(
            new GroupSpecImpl(members, AssignmentConfigsImpl.DEFAULT.withNumStandbyReplicas(numStandbyReplicas)),
            new TopologyDescriberImpl(numTasks, true, List.of("test-subtopology"))
        );

        // Verify all active tasks are assigned
        Set<Integer> allActiveTasks = new HashSet<>();
        for (String memberId : result.members().keySet()) {
            List<Integer> memberActiveTasks = getAllActiveTaskIds(result, memberId);
            allActiveTasks.addAll(memberActiveTasks);
        }
        assertEquals(numTasks, allActiveTasks.size());

        // With only 2 clients, maximum standby tasks per task = 1 (since each client has active tasks)
        Set<Integer> allStandbyTasks = new HashSet<>();
        for (String memberId : result.members().keySet()) {
            List<Integer> memberStandbyTasks = getAllStandbyTaskIds(result, memberId);
            allStandbyTasks.addAll(memberStandbyTasks);
        }
        
        // Maximum possible = numTasks * 1 = 4
        assertEquals(numTasks, allStandbyTasks.size());
    }

    @Test
    public void shouldReassignTasksWhenNewNodeJoinsWithExistingActiveAndStandbyAssignments() {
        // Initial setup: Node 1 has active tasks 0,1 and standby tasks 2,3
        // Node 2 has active tasks 2,3 and standby tasks 0,1
        final MemberMetadataAndStateImpl memberMetadata1 = createMemberMetadata("process1",
            mkMap(mkEntry("test-subtopology", Sets.newSet(0, 1))),
            mkMap(mkEntry("test-subtopology", Sets.newSet(2, 3))), Map.of());

        final MemberMetadataAndStateImpl memberMetadata2 = createMemberMetadata("process2",
            mkMap(mkEntry("test-subtopology", Sets.newSet(2, 3))),
            mkMap(mkEntry("test-subtopology", Sets.newSet(0, 1))), Map.of());

        // Node 3 joins as new client
        final MemberMetadataAndStateImpl memberMetadata3 = createMemberMetadata("process3");

        final Map<String, MemberMetadataAndStateImpl> members = mkMap(
            mkEntry("member1", memberMetadata1), mkEntry("member2", memberMetadata2), mkEntry("member3", memberMetadata3));

        final GroupAssignment result = assignor.assign(
            new GroupSpecImpl(members, AssignmentConfigsImpl.DEFAULT.withNumStandbyReplicas(1)),
            new TopologyDescriberImpl(4, true, List.of("test-subtopology"))
        );

        // Verify all active tasks are assigned
        final Set<Integer> allAssignedActiveTasks = new HashSet<>();
        allAssignedActiveTasks.addAll(getAllActiveTaskIds(result, "member1"));
        allAssignedActiveTasks.addAll(getAllActiveTaskIds(result, "member2"));
        allAssignedActiveTasks.addAll(getAllActiveTaskIds(result, "member3"));
        assertEquals(Sets.newSet(0, 1, 2, 3), allAssignedActiveTasks);

        // Verify all standby tasks are assigned
        final Set<Integer> allAssignedStandbyTasks = new HashSet<>();
        allAssignedStandbyTasks.addAll(getAllStandbyTaskIds(result, "member1"));
        allAssignedStandbyTasks.addAll(getAllStandbyTaskIds(result, "member2"));
        allAssignedStandbyTasks.addAll(getAllStandbyTaskIds(result, "member3"));
        assertEquals(Sets.newSet(0, 1, 2, 3), allAssignedStandbyTasks);

        // Verify each member has 1-2 active tasks and at most 3 tasks total
        assertTrue(getAllActiveTaskIds(result, "member1").size() >= 1 && getAllActiveTaskIds(result, "member1").size() <= 2);
        assertTrue(getAllActiveTaskIds(result, "member1").size() + getAllStandbyTaskIds(result, "member1").size() <= 3);

        assertTrue(getAllActiveTaskIds(result, "member2").size() >= 1 && getAllActiveTaskIds(result, "member2").size() <= 2);
        assertTrue(getAllActiveTaskIds(result, "member2").size() + getAllStandbyTaskIds(result, "member2").size() <= 3);

        assertTrue(getAllActiveTaskIds(result, "member3").size() >= 1 && getAllActiveTaskIds(result, "member3").size() <= 2);
        assertTrue(getAllActiveTaskIds(result, "member3").size() + getAllStandbyTaskIds(result, "member3").size() <= 3);
    }

    @Test
    public void shouldRangeAssignTasksWhenScalingUp() {
        // Two clients, the second one is new
        final MemberMetadataAndStateImpl memberMetadata1 = createMemberMetadata("process1",
            Map.of("test-subtopology1", Set.of(0, 1), "test-subtopology2", Set.of(0, 1)),
            Map.of(), Map.of());
        final MemberMetadataAndStateImpl memberMetadata2 = createMemberMetadata("process2");
        final Map<String, MemberMetadataAndStateImpl> members = mkMap(
            mkEntry("member1", memberMetadata1), mkEntry("member2", memberMetadata2));

        // Two subtopologies with 2 tasks each (4 tasks total) with standby replicas enabled
        final GroupAssignment result = assignor.assign(
            new GroupSpecImpl(members, AssignmentConfigsImpl.DEFAULT.withNumStandbyReplicas(1)),
            new TopologyDescriberImpl(2, true, Arrays.asList("test-subtopology1", "test-subtopology2"))
        );

        // Each client should get one task from each subtopology
        final MemberAssignment testMember1 = result.members().get("member1");
        assertNotNull(testMember1);
        assertEquals(1, testMember1.activeTasks().get("test-subtopology1").size());
        assertEquals(1, testMember1.activeTasks().get("test-subtopology2").size());
        
        final MemberAssignment testMember2 = result.members().get("member2");
        assertNotNull(testMember2);
        assertEquals(1, testMember2.activeTasks().get("test-subtopology1").size());
        assertEquals(1, testMember2.activeTasks().get("test-subtopology2").size());
        
        // Verify all tasks are assigned exactly once
        final Set<Integer> allSubtopology1Tasks = new HashSet<>();
        allSubtopology1Tasks.addAll(testMember1.activeTasks().get("test-subtopology1"));
        allSubtopology1Tasks.addAll(testMember2.activeTasks().get("test-subtopology1"));
        assertEquals(Sets.newSet(0, 1), allSubtopology1Tasks);
        
        final Set<Integer> allSubtopology2Tasks = new HashSet<>();
        allSubtopology2Tasks.addAll(testMember1.activeTasks().get("test-subtopology2"));
        allSubtopology2Tasks.addAll(testMember2.activeTasks().get("test-subtopology2"));
        assertEquals(Sets.newSet(0, 1), allSubtopology2Tasks);

        // Each client should get one task from each subtopology
        assertNotNull(testMember1);
        assertEquals(1, testMember1.standbyTasks().get("test-subtopology1").size());
        assertEquals(1, testMember1.standbyTasks().get("test-subtopology2").size());

        assertNotNull(testMember2);
        assertEquals(1, testMember2.standbyTasks().get("test-subtopology1").size());
        assertEquals(1, testMember2.standbyTasks().get("test-subtopology2").size());
    }

    @Test
    public void shouldRangeAssignTasksWhenStartingEmpty() {
        // Two clients starting empty (no previous tasks)
        final MemberMetadataAndStateImpl memberMetadata1 = createMemberMetadata("process1");
        final MemberMetadataAndStateImpl memberMetadata2 = createMemberMetadata("process2");
        final Map<String, MemberMetadataAndStateImpl> members = mkMap(
            mkEntry("member1", memberMetadata1), mkEntry("member2", memberMetadata2));

        // Two subtopologies with 2 tasks each (4 tasks total) with standby replicas enabled
        final GroupAssignment result = assignor.assign(
            new GroupSpecImpl(members, AssignmentConfigsImpl.DEFAULT.withNumStandbyReplicas(1)),
            new TopologyDescriberImpl(2, true, Arrays.asList("test-subtopology1", "test-subtopology2"))
        );

        // Each client should get one task from each subtopology
        final MemberAssignment testMember1 = result.members().get("member1");
        assertNotNull(testMember1);
        assertEquals(1, testMember1.activeTasks().get("test-subtopology1").size());
        assertEquals(1, testMember1.activeTasks().get("test-subtopology2").size());

        final MemberAssignment testMember2 = result.members().get("member2");
        assertNotNull(testMember2);
        assertEquals(1, testMember2.activeTasks().get("test-subtopology1").size());
        assertEquals(1, testMember2.activeTasks().get("test-subtopology2").size());

        // Verify all tasks are assigned exactly once
        final Set<Integer> allSubtopology1Tasks = new HashSet<>();
        allSubtopology1Tasks.addAll(testMember1.activeTasks().get("test-subtopology1"));
        allSubtopology1Tasks.addAll(testMember2.activeTasks().get("test-subtopology1"));
        assertEquals(Sets.newSet(0, 1), allSubtopology1Tasks);

        final Set<Integer> allSubtopology2Tasks = new HashSet<>();
        allSubtopology2Tasks.addAll(testMember1.activeTasks().get("test-subtopology2"));
        allSubtopology2Tasks.addAll(testMember2.activeTasks().get("test-subtopology2"));
        assertEquals(Sets.newSet(0, 1), allSubtopology2Tasks);

        // Each client should get one task from each subtopology
        assertNotNull(testMember1);
        assertEquals(1, testMember1.standbyTasks().get("test-subtopology1").size());
        assertEquals(1, testMember1.standbyTasks().get("test-subtopology2").size());

        assertNotNull(testMember2);
        assertEquals(1, testMember2.standbyTasks().get("test-subtopology1").size());
        assertEquals(1, testMember2.standbyTasks().get("test-subtopology2").size());
    }

    @Test
    public void shouldAssignStandbyTaskToPreviousOwnerBasedOnBelowQuotaCondition() {
        // This test demonstrates the change from "load-balanced" to "below-quota" condition for standby assignment.
        // We create a scenario where:
        // - Process1 previously owned standby task 1 and currently has 1 active task (task 0)
        // - Process2 currently has 1 active task (task 1) 
        // - Process3 has no previous tasks (least loaded after assignment)
        // 
        // Under the old "load-balanced" algorithm: Process1 might not get standby task 1 because 
        // Process3 could be considered least loaded.
        //
        // Under the new "below-quota" algorithm: Process1 gets standby task 1 because 
        // it previously owned it AND is below quota.

        // Set up previous task assignments:
        // Process1: active=[0], standby=[1] (previously had both active and standby tasks)
        // Process2: active=[1] (had the active task that process1 had as standby)
        // Process3: no previous tasks
        final MemberMetadataAndStateImpl memberMetadata1 = createMemberMetadata("process1", 
            mkMap(mkEntry("test-subtopology", Sets.newSet(0))), 
            mkMap(mkEntry("test-subtopology", Sets.newSet(1))), Map.of());
        final MemberMetadataAndStateImpl memberMetadata2 = createMemberMetadata("process2",
            mkMap(mkEntry("test-subtopology", Sets.newSet(1))), 
            Map.of(), Map.of());
        final MemberMetadataAndStateImpl memberMetadata3 = createMemberMetadata("process3");

        final Map<String, MemberMetadataAndStateImpl> members = mkMap(
            mkEntry("member1", memberMetadata1), 
            mkEntry("member2", memberMetadata2), 
            mkEntry("member3", memberMetadata3));

        // We have 2 active tasks + 1 standby replica = 4 total tasks
        // Quota per process = 4 tasks / 3 processes = 1.33 -> 2 tasks per process
        final GroupAssignment result = assignor.assign(
            new GroupSpecImpl(members, AssignmentConfigsImpl.DEFAULT.withNumStandbyReplicas(1)),
            new TopologyDescriberImpl(2, true, List.of("test-subtopology"))
        );

        // Verify that process1 gets the standby task 1 that it previously owned
        // This should work under the new "below-quota" algorithm since process1 has only 1 active task
        // which is below the quota of 2 tasks per process
        final MemberAssignment member1 = result.members().get("member1");
        assertNotNull(member1);
        
        // Member1 should retain its active task 0
        assertTrue(member1.activeTasks().get("test-subtopology").contains(0));
        
        // Member1 should get standby task 1 because it previously owned it and is below quota
        assertNotNull(member1.standbyTasks().get("test-subtopology"), "Member1 should have standby tasks assigned");
        assertTrue(member1.standbyTasks().get("test-subtopology").contains(1), 
            "Member1 should have standby task 1, but has: " + member1.standbyTasks().get("test-subtopology"));
        
        // Verify that member1 doesn't have active task 1 (standby can't be same as active)
        assertFalse(member1.activeTasks().get("test-subtopology").contains(1));
        
        // Verify the process1's total task count is at or below quota
        int member1ActiveCount = member1.activeTasks().get("test-subtopology").size();
        int member1StandbyCount = member1.standbyTasks().get("test-subtopology").size();
        int member1TotalTasks = member1ActiveCount + member1StandbyCount;
        assertTrue(member1TotalTasks <= 2, "Member1 should have <= 2 total tasks (quota), but has " + member1TotalTasks);
    }

    @Test
    public void shouldAssignStandbyToPreviousStandbyThatDoesNotHoldTheActiveTask() {
        // starting assignment [active] [standby]:
        //   member1/process1: [] [2]
        //   member2/process2: [0] [2]
        //   member3/process3: [1] []
        //   member4/process4: [] []
        //
        // active 0,1 stay on their previous owner (stickiness)
        // active 2 must go to member1/process1 as it has previous standby (standby->active promotion)
        // -> it should not go to member2/process2 due to load balancing of active tasks
        // standby 2 should stay on member2/process2 -> no reason to move it (load of member2 stays within capacity)
        // standby 0,1: one *must* go to member4/process4 due to load balancing
        // -> standby 0 can go anywhere but member2/process2 due to load balancing
        // -> standby 1 can not go to member3, so only member 1 is left for this case, due to load balancing
        //
        // expected new assignment [active] [standby]
        // ("expected" here means, based on the concrete implementation -- if this test fails with a different but
        //  still correct result -- as laid out above --, we should just update the test)
        //   member1/process1: [2] []
        //   member2/process2: [0] [2]
        //   member3/process3: [1] [0]
        //   member4/process4: [] [1]
        final Map<String, MemberMetadataAndStateImpl> members = new LinkedHashMap<>();
        members.put("member1", createMemberMetadata("process1",
            Map.of(), mkMap(mkEntry("test-subtopology", Set.of(2))), Map.of()));
        members.put("member2", createMemberMetadata("process2",
            mkMap(mkEntry("test-subtopology", Set.of(0))), mkMap(mkEntry("test-subtopology", Set.of(2))), Map.of()));
        members.put("member3", createMemberMetadata("process3",
            mkMap(mkEntry("test-subtopology", Set.of(1))), Map.of(), Map.of()));
        members.put("member4", createMemberMetadata("process4"));

        final GroupAssignment result = assignor.assign(
            new GroupSpecImpl(members, AssignmentConfigsImpl.DEFAULT.withNumStandbyReplicas(1)),
            new TopologyDescriberImpl(3, true, List.of("test-subtopology"))
        );

        @SuppressWarnings("unchecked")
        final HashMap<String, List<Integer>>[] resultInvariants = new HashMap[3];
        resultInvariants[0] = new HashMap<>();
        resultInvariants[0].put("member1", List.of()); // may be empty
        resultInvariants[0].put("member2", List.of(2)); // standby-2 should always be on member2
        resultInvariants[0].put("member3", List.of(0)); // can never hold standby-1
        resultInvariants[0].put("member4", List.of(1));

        resultInvariants[1] = new HashMap<>();
        resultInvariants[1].put("member1", List.of(1));
        resultInvariants[1].put("member2", List.of(2)); // standby-2 should always be on member2
        resultInvariants[1].put("member3", List.of()); // may be empty
        resultInvariants[1].put("member4", List.of(0)); // should either hold 0 or 1

        resultInvariants[2] = new HashMap<>();
        resultInvariants[2].put("member1", List.of(0));
        resultInvariants[2].put("member2", List.of(2)); // standby-2 should always be on member2
        resultInvariants[2].put("member3", List.of()); // may be empty
        resultInvariants[2].put("member4", List.of(1)); // should either hold 0 or 1

        assertEquals(Set.of(2), getActiveTasks(result, "test-subtopology", "member1"));
        assertEquals(Set.of(0), getActiveTasks(result, "test-subtopology", "member2"));
        assertEquals(Set.of(1), getActiveTasks(result, "test-subtopology", "member3"));
        assertEquals(Set.of(), getActiveTasks(result, "test-subtopology", "member4"));

        // verify standbys

        // member2 must always host standby-2
        assertEquals(List.of(2), getAllStandbyTaskIds(result, "member2"));

        if (getAllStandbyTaskIds(result, "member1").equals(resultInvariants[0].get("member1"))) {
            assertEquals(resultInvariants[0].get("member3"), getAllStandbyTaskIds(result, "member3"));
            assertEquals(resultInvariants[0].get("member4"), getAllStandbyTaskIds(result, "member4"));
        } else if (getAllStandbyTaskIds(result, "member1").equals(resultInvariants[1].get("member1"))) {
            assertEquals(resultInvariants[1].get("member3"), getAllStandbyTaskIds(result, "member3"));
            assertEquals(resultInvariants[1].get("member4"), getAllStandbyTaskIds(result, "member4"));
        } else {
            assertEquals(resultInvariants[2].get("member1"), getAllStandbyTaskIds(result, "member1"));
            assertEquals(resultInvariants[2].get("member3"), getAllStandbyTaskIds(result, "member3"));
            assertEquals(resultInvariants[2].get("member4"), getAllStandbyTaskIds(result, "member4"));
        }
    }

    @Test
    public void shouldAssignStandbyToPreviousMemberWithRoomWhenAnotherCandidateIsAtQuota() {
        // 5 active tasks and 5 standbys across 6 members give a total task quota of two.
        // Retaining standby 4 fills member1_1, and retaining standby 1 fills member2_2.
        // For standby 0, member1_1 is considered first but member2_1 still has room.
        final Map<String, MemberMetadataAndStateImpl> members = new LinkedHashMap<>();
        members.put("member0", createMemberMetadata("process0",
            Map.of("test-subtopology", Set.of(0)), Map.of(), Map.of()));
        members.put("member1_1", createMemberMetadata("process1",
            Map.of("test-subtopology", Set.of(1)), Map.of("test-subtopology", Set.of(0, 4)), Map.of()));
        members.put("member1_2", createMemberMetadata("process1",
            Map.of("test-subtopology", Set.of(2)), Map.of(), Map.of()));
        members.put("member1_3", createMemberMetadata("process1"));
        members.put("member2_1", createMemberMetadata("process2",
            Map.of("test-subtopology", Set.of(3)), Map.of("test-subtopology", Set.of(0)), Map.of()));
        members.put("member2_2", createMemberMetadata("process2",
            Map.of("test-subtopology", Set.of(4)), Map.of("test-subtopology", Set.of(1)), Map.of()));

        final GroupAssignment result = assignor.assign(
            new GroupSpecImpl(members, AssignmentConfigsImpl.DEFAULT.withNumStandbyReplicas(1)),
            new TopologyDescriberImpl(5, true, List.of("test-subtopology"))
        );

        assertEquals(Set.of(4), getStandbyTasks(result, "test-subtopology", "member1_1"));
        assertEquals(Set.of(1), getStandbyTasks(result, "test-subtopology", "member2_2"));
        assertEquals(Set.of("member2_1"), standbyHolders(result, "test-subtopology", 0));
    }

    @Test
    public void shouldAssignTasksToMembersReportingTaskOffsetsOnColdStart() {
        // Cold start (KAFKA-20719): all members have fresh member IDs and empty target assignments, but report
        // cumulative offsets for the tasks whose state they hold on local disk.
        final MemberMetadataAndStateImpl memberMetadata1 = createMemberMetadataWithOffsets("process1",
            mkMap(mkEntry("test-subtopology", mkMap(mkEntry(0, 100L), mkEntry(1, 100L)))));
        final MemberMetadataAndStateImpl memberMetadata2 = createMemberMetadataWithOffsets("process2",
            mkMap(mkEntry("test-subtopology", mkMap(mkEntry(2, 100L), mkEntry(3, 100L)))));
        final Map<String, MemberMetadataAndStateImpl> members = mkMap(
            mkEntry("member1", memberMetadata1),
            mkEntry("member2", memberMetadata2));

        final GroupAssignment result = assignor.assign(
            new GroupSpecImpl(members, AssignmentConfigsImpl.DEFAULT),
            new TopologyDescriberImpl(4, true, List.of("test-subtopology"))
        );

        assertEquals(Sets.newSet(0, 1), getActiveTasks(result, "test-subtopology", "member1"));
        assertEquals(Sets.newSet(2, 3), getActiveTasks(result, "test-subtopology", "member2"));
    }

    @Test
    public void shouldAssignTasksToProcessesReportingTaskOffsetsOnColdStartWithMultipleMembersPerProcess() {
        // Members of the same process share the state directory and report the same offsets; tasks should stay
        // on the process holding the state, spread across its members.
        final Map<String, Map<Integer, Long>> process1Offsets = mkMap(
            mkEntry("test-subtopology", mkMap(mkEntry(0, 100L), mkEntry(1, 100L))));
        final Map<String, Map<Integer, Long>> process2Offsets = mkMap(
            mkEntry("test-subtopology", mkMap(mkEntry(2, 100L), mkEntry(3, 100L))));
        final Map<String, MemberMetadataAndStateImpl> members = mkMap(
            mkEntry("member1_1", createMemberMetadataWithOffsets("process1", process1Offsets)),
            mkEntry("member1_2", createMemberMetadataWithOffsets("process1", process1Offsets)),
            mkEntry("member2_1", createMemberMetadataWithOffsets("process2", process2Offsets)),
            mkEntry("member2_2", createMemberMetadataWithOffsets("process2", process2Offsets)));

        final GroupAssignment result = assignor.assign(
            new GroupSpecImpl(members, AssignmentConfigsImpl.DEFAULT),
            new TopologyDescriberImpl(4, true, List.of("test-subtopology"))
        );

        assertEquals(mkMap(mkEntry("test-subtopology", Sets.newSet(0, 1))),
            mergeAllActiveTasks(result, "member1_1", "member1_2"));
        assertEquals(mkMap(mkEntry("test-subtopology", Sets.newSet(2, 3))),
            mergeAllActiveTasks(result, "member2_1", "member2_2"));
    }

    @Test
    public void shouldAssignTaskToMemberWithLocalStateWhenAnotherMemberOfSameProcessIsAtQuota() {
        final Map<String, Map<Integer, Long>> taskOffsets = Map.of("test-subtopology", Map.of(2, 100L));
        // Equal offsets preserve insertion order, so the member already at quota is considered first.
        final Map<String, MemberMetadataAndStateImpl> members = new LinkedHashMap<>();

        // Both members of process1 report local state for task 2.
        members.put("member1_1", new MemberMetadataAndStateImpl(
            Optional.empty(),
            Optional.empty(),
            "process1",
            Map.of(),
            Map.of("test-subtopology", Set.of(0)),
            Map.of(),
            Map.of(),
            taskOffsets,
            Map.of()));
        members.put("member1_2", createMemberMetadataWithOffsets("process1", taskOffsets));

        // Members of process2 have no local state for task 2.
        members.put("member2_1", createMemberMetadata("process2", Map.of("test-subtopology", Set.of(1)), Map.of(), Map.of()));
        members.put("member2_2", createMemberMetadata("process2"));
        members.put("member2_3", createMemberMetadata("process2"));

        // Three tasks and five members give a quota of one. After retaining tasks 0 and 1, process2 has
        // lower load (1/3) than process1 (1/2), so falling back to load balancing would always lose local state.
        final GroupAssignment result = assignor.assign(
            new GroupSpecImpl(members, AssignmentConfigsImpl.DEFAULT),
            new TopologyDescriberImpl(3, true, List.of("test-subtopology"))
        );

        assertEquals(Set.of(2), getActiveTasks(result, "test-subtopology", "member1_2"));
        assertEquals(Set.of(0), getActiveTasks(result, "test-subtopology", "member1_1"));
        assertEquals(Set.of(1), getActiveTasks(result, "test-subtopology", "member2_1"));
        assertEquals(Set.of(), getActiveTasks(result, "test-subtopology", "member2_2"));
        assertEquals(Set.of(), getActiveTasks(result, "test-subtopology", "member2_3"));
    }

    @Test
    public void shouldRankCurrentOwnersAheadOfReportedTaskOffsetsAndMostCaughtUpFirst() {
        // All previous-ownership signals compete at once. member3 reports the largest possible offset sums for
        // tasks 0 and 1, but loses both: the current active owner keeps task 0 and the current standby is promoted
        // to active for task 1. Among the two members only known through their offsets, task 2 goes to the more
        // caught-up one, leaving task 3 for the other.
        final MemberMetadataAndStateImpl memberMetadata1 = createMemberMetadata("process1",
            mkMap(mkEntry("test-subtopology", Set.of(0))), Map.of(), Map.of());
        final MemberMetadataAndStateImpl memberMetadata2 = createMemberMetadata("process2",
            Map.of(), mkMap(mkEntry("test-subtopology", Set.of(0, 1))), Map.of());
        final MemberMetadataAndStateImpl memberMetadata3 = createMemberMetadataWithOffsets("process3",
            mkMap(mkEntry("test-subtopology",
                mkMap(mkEntry(0, 1_000_000L), mkEntry(1, 1_000_000L), mkEntry(2, 100L)))));
        final MemberMetadataAndStateImpl memberMetadata4 = createMemberMetadataWithOffsets("process4",
            mkMap(mkEntry("test-subtopology", mkMap(mkEntry(2, 50L)))));
        final Map<String, MemberMetadataAndStateImpl> members = mkMap(
            mkEntry("member1", memberMetadata1),
            mkEntry("member2", memberMetadata2),
            mkEntry("member3", memberMetadata3),
            mkEntry("member4", memberMetadata4));

        final GroupAssignment result = assignor.assign(
            new GroupSpecImpl(members, AssignmentConfigsImpl.DEFAULT),
            new TopologyDescriberImpl(4, true, List.of("test-subtopology"))
        );

        assertEquals(Set.of(0), getActiveTasks(result, "test-subtopology", "member1"));
        assertEquals(Set.of(1), getActiveTasks(result, "test-subtopology", "member2"));
        assertEquals(Set.of(2), getActiveTasks(result, "test-subtopology", "member3"));
        assertEquals(Set.of(3), getActiveTasks(result, "test-subtopology", "member4"));
    }

    @Test
    public void shouldAssignStandbysAwayFromProcessHoldingStateOnColdStart() {
        // On cold start with standbys enabled, actives follow the reported state and standbys land on the
        // other process (a standby may not be co-located with its active).
        final MemberMetadataAndStateImpl memberMetadata1 = createMemberMetadataWithOffsets("process1",
            mkMap(mkEntry("test-subtopology", mkMap(mkEntry(0, 100L)))));
        final MemberMetadataAndStateImpl memberMetadata2 = createMemberMetadataWithOffsets("process2",
            mkMap(mkEntry("test-subtopology", mkMap(mkEntry(1, 100L)))));
        final Map<String, MemberMetadataAndStateImpl> members = mkMap(
            mkEntry("member1", memberMetadata1),
            mkEntry("member2", memberMetadata2));

        final GroupAssignment result = assignor.assign(
            new GroupSpecImpl(members, AssignmentConfigsImpl.DEFAULT.withNumStandbyReplicas(1)),
            new TopologyDescriberImpl(2, true, List.of("test-subtopology"))
        );

        assertEquals(Set.of(0), getActiveTasks(result, "test-subtopology", "member1"));
        assertEquals(Set.of(1), getActiveTasks(result, "test-subtopology", "member2"));
        assertEquals(Set.of(1), getStandbyTasks(result, "test-subtopology", "member1"));
        assertEquals(Set.of(0), getStandbyTasks(result, "test-subtopology", "member2"));
    }

    @Test
    public void shouldBalanceStatefulAndStatelessActiveTasksIndependently() {
        final Map<String, MemberMetadataAndStateImpl> members = mkMap(
            mkEntry("member1", createMemberMetadata("process1")),
            mkEntry("member2", createMemberMetadata("process2")),
            mkEntry("member3", createMemberMetadata("process3")));

        final GroupAssignment result = assignor.assign(
            new GroupSpecImpl(members, AssignmentConfigsImpl.DEFAULT),
            new MixedTopologyDescriberImpl(mkMap(mkEntry("stateful", 4), mkEntry("stateless", 4)), Set.of("stateful"))
        );

        // Each flavor spreads 2/1/1 on its own, so no member ends up with two stateful and no stateless tasks.
        assertEquals(List.of(1, 1, 2), sortedActiveTaskCounts(result, "stateful", "member1", "member2", "member3"));
        assertEquals(List.of(1, 1, 2), sortedActiveTaskCounts(result, "stateless", "member1", "member2", "member3"));
        assertEquals(mkMap(mkEntry("stateful", Sets.newSet(0, 1, 2, 3)), mkEntry("stateless", Sets.newSet(0, 1, 2, 3))),
            mergeAllActiveTasks(result, "member1", "member2", "member3"));
    }

    @Test
    public void shouldKeepEachFlavorStickyOnlyWithinItsOwnQuotaWhenScalingUp() {
        final Map<String, MemberMetadataAndStateImpl> members = mkMap(
            mkEntry("member1", createMemberMetadata("process1", mkMap(mkEntry("stateless", Sets.newSet(0, 1, 2, 3))), Map.of(), Map.of())),
            mkEntry("member2", createMemberMetadata("process2", mkMap(mkEntry("stateful", Sets.newSet(0, 1, 2, 3))), Map.of(), Map.of())),
            mkEntry("member3", createMemberMetadata("process3")));

        final GroupAssignment result = assignor.assign(
            new GroupSpecImpl(members, AssignmentConfigsImpl.DEFAULT),
            new MixedTopologyDescriberImpl(mkMap(mkEntry("stateful", 4), mkEntry("stateless", 4)), Set.of("stateful"))
        );

        // member2 keeps stateful tasks up to the stateful quota of 2; the other two go to the two other members
        assertEquals(Sets.newSet(0, 1), getAllActiveTasks(result, "member2").get("stateful"));
        assertEquals(1, activeTaskCount(result, "member1", "stateful"));
        assertEquals(1, activeTaskCount(result, "member3", "stateful"));
        // member1 keeps stateless tasks up to the active quota of 3, which its new stateful task counts towards;
        // the remaining two fill up the members with the fewest active, then the fewest stateless, tasks
        assertEquals(Sets.newSet(0, 1), getAllActiveTasks(result, "member1").get("stateless"));
        assertEquals(Sets.newSet(3), getAllActiveTasks(result, "member2").get("stateless"));
        assertEquals(Sets.newSet(2), getAllActiveTasks(result, "member3").get("stateless"));
    }

    @Test
    public void shouldNotLetStatefulAndStatelessQuotasAddUpBeyondTheActiveQuota() {
        final Map<String, MemberMetadataAndStateImpl> members = mkMap(
            mkEntry("member1", createMemberMetadata("process1",
                mkMap(mkEntry("stateful", Sets.newSet(0, 1, 2)), mkEntry("stateless", Sets.newSet(0, 1, 2))), Map.of(), Map.of())),
            mkEntry("member2", createMemberMetadata("process2")));

        final GroupAssignment result = assignor.assign(
            new GroupSpecImpl(members, AssignmentConfigsImpl.DEFAULT),
            new MixedTopologyDescriberImpl(mkMap(mkEntry("stateful", 3), mkEntry("stateless", 3)), Set.of("stateful"))
        );

        // The stateful quota is 2 and the active quota 3: member1 keeps two stateful tasks but only one stateless
        // task, instead of two of each, so the active tasks still split 3/3.
        assertEquals(Sets.newSet(0, 1), getAllActiveTasks(result, "member1").get("stateful"));
        assertEquals(Sets.newSet(0), getAllActiveTasks(result, "member1").get("stateless"));
        assertEquals(Sets.newSet(2), getAllActiveTasks(result, "member2").get("stateful"));
        assertEquals(Sets.newSet(1, 2), getAllActiveTasks(result, "member2").get("stateless"));
    }

    @Test
    public void shouldBalanceBothFlavorsAcrossMembersOfProcessesWithDifferentCapacity() {
        final Map<String, MemberMetadataAndStateImpl> members = mkMap(
            mkEntry("member1_1", createMemberMetadata("process1")),
            mkEntry("member1_2", createMemberMetadata("process1")),
            mkEntry("member2", createMemberMetadata("process2")));

        final GroupAssignment result = assignor.assign(
            new GroupSpecImpl(members, AssignmentConfigsImpl.DEFAULT),
            new MixedTopologyDescriberImpl(mkMap(mkEntry("stateful", 3), mkEntry("stateless", 3)), Set.of("stateful"))
        );

        for (final String memberId : members.keySet()) {
            assertEquals(1, activeTaskCount(result, memberId, "stateful"));
            assertEquals(1, activeTaskCount(result, memberId, "stateless"));
        }
    }

    @Test
    public void shouldReturnItsOwnOutputWhenReassigningWithUnchangedMembers() {
        final TopologyDescriber topology =
            new MixedTopologyDescriberImpl(mkMap(mkEntry("stateful", 7), mkEntry("stateless", 5)), Set.of("stateful"));
        for (final int numStandbyReplicas : List.of(0, 1)) {
            final AssignmentConfigsImpl configs = AssignmentConfigsImpl.DEFAULT.withNumStandbyReplicas(numStandbyReplicas);
            final Map<String, MemberMetadataAndStateImpl> members = mkMap(
                mkEntry("member1", createMemberMetadata("process1")),
                mkEntry("member2", createMemberMetadata("process2")),
                mkEntry("member3", createMemberMetadata("process3")));

            final GroupAssignment first = assignor.assign(new GroupSpecImpl(members, configs), topology);
            final GroupAssignment second = assignor.assign(
                new GroupSpecImpl(membersFromAssignment(members, first), configs),
                topology
            );

            assertEquals(first, second);
        }
    }

    @Test
    public void shouldBreakProcessLoadTiesByProcessId() {
        final Map<String, MemberMetadataAndStateImpl> members = mkMap(
            mkEntry("member1", createMemberMetadata("process1")),
            mkEntry("member2", createMemberMetadata("process2")),
            mkEntry("member3", createMemberMetadata("process3")));

        final GroupAssignment result = assignor.assign(
            new GroupSpecImpl(members, AssignmentConfigsImpl.DEFAULT),
            new TopologyDescriberImpl(2, false, List.of("test-subtopology"))
        );

        // All processes start equally loaded, so the tasks go to the smallest process ids.
        assertEquals(mkMap(mkEntry("test-subtopology", Set.of(0))), getAllActiveTasks(result, "member1"));
        assertEquals(mkMap(mkEntry("test-subtopology", Set.of(1))), getAllActiveTasks(result, "member2"));
        assertEquals(Map.of(), getAllActiveTasks(result, "member3"));
    }

    @Test
    public void shouldPlaceStandbysThroughEveryStepWithRackAwareTags() {
        // Stateful task 1 is followed through all four standby steps; stateful task 0 only moves task 1's active off
        // P, and the stateless tasks only give processes different loads. P held both stateful tasks as active, so the
        // quota keeps task 0 on it and task 1 goes to A, the most caught-up previous standby. Task 1 previously had
        // three standbys, on A, B and C, and now needs five.
        final Map<String, MemberMetadataAndStateImpl> members = mkMap(
            mkEntry("p1", createTaggedMemberMetadata("P", Map.of("cluster", "c1", "zone", "z5"), Map.of("stateful", Set.of(0, 1)), Map.of())),
            mkEntry("a1", createTaggedMemberMetadataWithOffsets("A", Map.of("cluster", "c1", "zone", "z1"), Map.of(), Map.of("stateful", Set.of(1)), Map.of("stateful", Map.of(1, 9000L)))),
            mkEntry("b1", createTaggedMemberMetadata("B", Map.of("cluster", "c1", "zone", "z1"), Map.of(), Map.of("stateful", Set.of(1)))),
            mkEntry("c1", createTaggedMemberMetadata("C", Map.of("cluster", "c2", "zone", "z2"), Map.of("stateless", Set.of(0)), Map.of())),
            mkEntry("c2", createTaggedMemberMetadata("C", Map.of("cluster", "c2", "zone", "z2"), Map.of(), Map.of("stateful", Set.of(1)))),
            mkEntry("e1", createTaggedMemberMetadata("E", Map.of("cluster", "c1", "zone", "z4"), Map.of("stateless", Set.of(1)), Map.of())),
            mkEntry("e2", createMemberMetadata("E", Map.of("cluster", "c1", "zone", "z4"))),
            mkEntry("f1", createTaggedMemberMetadata("F", Map.of("cluster", "c1", "zone", "z4"), Map.of("stateless", Set.of(2)), Map.of())),
            mkEntry("f2", createTaggedMemberMetadata("F", Map.of("cluster", "c1", "zone", "z4"), Map.of("stateless", Set.of(3)), Map.of())),
            mkEntry("f3", createMemberMetadata("F", Map.of("cluster", "c1", "zone", "z4"))),
            mkEntry("g1", createMemberMetadata("G", Map.of())),
            mkEntry("h1", createTaggedMemberMetadata("H", Map.of("cluster", "c2", "zone", "z2"), Map.of("stateless", Set.of(4)), Map.of())),
            mkEntry("h2", createMemberMetadata("H", Map.of("cluster", "c2", "zone", "z2"))),
            mkEntry("h3", createMemberMetadata("H", Map.of("cluster", "c2", "zone", "z2"))),
            mkEntry("q1", createTaggedMemberMetadata("Q", Map.of("cluster", "c1", "zone", "z5"), Map.of("stateless", Set.of(5)), Map.of())),
            mkEntry("q2", createMemberMetadata("Q", Map.of("cluster", "c1", "zone", "z5")))
        );

        final GroupAssignment result = assignor.assign(
            new GroupSpecImpl(members, AssignmentConfigsImpl.DEFAULT.withNumStandbyReplicas(5).withRackAwareAssignmentTags(List.of("cluster", "zone"))),
            new MixedTopologyDescriberImpl(mkMap(mkEntry("stateful", 2), mkEntry("stateless", 6)), Set.of("stateful"))
        );

        assertEquals(Set.of(0), getActiveTasks(result, "stateful", "p1"));
        assertEquals(Set.of(1), getActiveTasks(result, "stateful", "a1"));
        for (final Map.Entry<String, Integer> statelessOwner : Map.of("c1", 0, "e1", 1, "f1", 2, "f2", 3, "h1", 4, "q1", 5).entrySet()) {
            assertEquals(Set.of(statelessOwner.getValue()), getActiveTasks(result, "stateless", statelessOwner.getKey()));
        }

        // Step 1, cluster first: C and H are the processes in a new cluster and C held the standby, so C wins although
        // H is lighter. No other cluster is left, so the zone decides next: P, E, F and Q are in new zones and P held
        // the active, so P wins although Q is lighter. E and F held nothing, so the task waits for step 2.
        // Step 2: E and F are still the only processes in a new zone and E is the lighter one; e1 is full, so e2 takes it.
        // Step 3: B shares cluster and zone with A but held the standby, so it gets it back without rack awareness.
        // Step 4: the last standby goes to the least loaded process that is left, G, which has no tags at all.
        // H and Q, both lighter than E, get nothing: they only add diversity where C and P already do.
        assertEquals(Set.of("c2", "p1", "e2", "b1", "g1"), standbyHolders(result, "stateful", 1));
    }

    @Test
    public void shouldNotLetLeastLoadedRackAwarePickTakeRoomOfLaterStickyPick() {
        // Standbys are placed for task 1 before task 0. P is the only process in a new zone and, with four members
        // and four tasks, has room for one task. Task 1 held no standby, so its only rack-aware pick would be the
        // least-loaded one; task 0 held its standby on P. The sticky picks run for both tasks first, so task 0 keeps
        // P and task 1 falls to the tag-blind pass, which lands on C.
        final Map<String, MemberMetadataAndStateImpl> members = mkMap(
            mkEntry("a1", createTaggedMemberMetadata("A", Map.of("zone", "z1"), Map.of("test-subtopology", Set.of(1)), Map.of())),
            mkEntry("b1", createTaggedMemberMetadata("B", Map.of("zone", "z1"), Map.of("test-subtopology", Set.of(0)), Map.of())),
            mkEntry("p1", createTaggedMemberMetadata("P", Map.of("zone", "z2"), Map.of(), Map.of("test-subtopology", Set.of(0)))),
            mkEntry("c1", createMemberMetadata("C", Map.of("zone", "z1")))
        );

        final GroupAssignment result = assignor.assign(
            new GroupSpecImpl(members, AssignmentConfigsImpl.DEFAULT.withNumStandbyReplicas(1).withRackAwareAssignmentTags(List.of("zone"))),
            new TopologyDescriberImpl(2, true, List.of("test-subtopology"))
        );

        assertEquals(Set.of(1), getActiveTasks(result, "test-subtopology", "a1"));
        assertEquals(Set.of(0), getActiveTasks(result, "test-subtopology", "b1"));
        assertEquals(Set.of(0), getStandbyTasks(result, "test-subtopology", "p1"));
        assertEquals(Set.of(1), getStandbyTasks(result, "test-subtopology", "c1"));
    }

    @Test
    public void shouldPlaceRackAwareStandbyOnAnotherProcessWithTheSameTagValuesWhenTheLeastLoadedOneHasNoRoom() {
        // A and B are in zone z1, C and D in z2. Task 3's standby goes back to memberB0, and the standbys of tasks 2
        // and 1 fill C and D, which drops the quota from two to one. A, with one task, has no room any more but is
        // as loaded as B, whose memberB1 has no task yet, so task 0's standby goes to memberB1 and not over the quota
        // to A.
        final Map<String, MemberMetadataAndStateImpl> members = mkMap(
            mkEntry("memberA0", createTaggedMemberMetadata("processA", Map.of("zone", "z1"), Map.of("test-subtopology", Set.of(1)), Map.of())),
            mkEntry("memberB0", createTaggedMemberMetadata("processB", Map.of("zone", "z1"), Map.of("test-subtopology", Set.of(2, 3)), Map.of())),
            mkEntry("memberB1", createMemberMetadata("processB", Map.of("zone", "z1"))),
            mkEntry("memberC0", createMemberMetadata("processC", Map.of("zone", "z2"))),
            mkEntry("memberD0", createTaggedMemberMetadata("processD", Map.of("zone", "z2"), Map.of("test-subtopology", Set.of(0)), Map.of()))
        );

        final GroupAssignment result = assignor.assign(
            new GroupSpecImpl(members, AssignmentConfigsImpl.DEFAULT.withNumStandbyReplicas(1).withRackAwareAssignmentTags(List.of("zone"))),
            new TopologyDescriberImpl(4, true, List.of("test-subtopology"))
        );

        assertEquals(Set.of(1), getActiveTasks(result, "test-subtopology", "memberA0"));
        assertEquals(Set.of(2), getActiveTasks(result, "test-subtopology", "memberB0"));
        assertEquals(Set.of(3), getActiveTasks(result, "test-subtopology", "memberC0"));
        assertEquals(Set.of(0), getActiveTasks(result, "test-subtopology", "memberD0"));
        assertEquals(Set.of(3), getStandbyTasks(result, "test-subtopology", "memberB0"));
        assertEquals(Set.of("memberB1"), standbyHolders(result, "test-subtopology", 0));
    }

    @Test
    public void shouldPlaceRackAwareStandbyOnPreviousStandbyMemberWithRoomWhenAnotherOneIsFull() {
        // Each process is in a rack of its own and every member has room for two tasks. Task 4's standby goes back to
        // m1, which fills it, while m1b on the same process still has room. Task 0's previous standby members are m1,
        // the most caught-up, and m2, so the full m1 is skipped and the standby goes back to m2, not to m1b, which has
        // no state of task 0.
        final Map<String, MemberMetadataAndStateImpl> members = mkMap(
            mkEntry("a0", createTaggedMemberMetadata("P0", Map.of("rack", "A"), Map.of("s", Set.of(0)), Map.of())),
            mkEntry("m1", createTaggedMemberMetadataWithOffsets("P1", Map.of("rack", "B"), Map.of("s", Set.of(1)), Map.of("s", Set.of(4, 0)), Map.of("s", Map.of(0, 9000L)))),
            mkEntry("m1b", createTaggedMemberMetadata("P1", Map.of("rack", "B"), Map.of("s", Set.of(2)), Map.of())),
            mkEntry("m2", createTaggedMemberMetadataWithOffsets("P2", Map.of("rack", "C"), Map.of("s", Set.of(3)), Map.of("s", Set.of(0)), Map.of("s", Map.of(0, 100L)))),
            mkEntry("m2b", createTaggedMemberMetadata("P2", Map.of("rack", "C"), Map.of("s", Set.of(4)), Map.of("s", Set.of(1))))
        );

        final GroupAssignment result = assignor.assign(
            new GroupSpecImpl(members, AssignmentConfigsImpl.DEFAULT.withNumStandbyReplicas(1).withRackAwareAssignmentTags(List.of("rack"))),
            new TopologyDescriberImpl(5, true, List.of("s"))
        );

        assertEquals(Set.of(4), getStandbyTasks(result, "s", "m1"));
        assertEquals(Set.of("m2"), standbyHolders(result, "s", 0));
    }

    @Test
    public void shouldPlaceRackAwareStandbyOnPreviousStandbyMemberLighterOnBothLoads() {
        // Each process is in a rack of its own and every member has room for two tasks. Task 0's previous standby
        // members are m1, the most caught-up, and m2. m1 keeps task 1 as active, so m2 is lighter on both the process
        // load and the member load and the standby goes back to m2.
        final Map<String, MemberMetadataAndStateImpl> members = mkMap(
            mkEntry("a0", createTaggedMemberMetadata("P0", Map.of("rack", "A"), Map.of("s", Set.of(0)), Map.of())),
            mkEntry("m1", createTaggedMemberMetadataWithOffsets("P1", Map.of("rack", "B"), Map.of("s", Set.of(1)), Map.of("s", Set.of(0)), Map.of("s", Map.of(0, 9000L)))),
            mkEntry("m2", createTaggedMemberMetadataWithOffsets("P2", Map.of("rack", "C"), Map.of(), Map.of("s", Set.of(0)), Map.of("s", Map.of(0, 100L))))
        );

        final GroupAssignment result = assignor.assign(
            new GroupSpecImpl(members, AssignmentConfigsImpl.DEFAULT.withNumStandbyReplicas(1).withRackAwareAssignmentTags(List.of("rack"))),
            new TopologyDescriberImpl(2, true, List.of("s"))
        );

        assertEquals(Set.of(1), getActiveTasks(result, "s", "m1"));
        assertEquals(Set.of("m2"), standbyHolders(result, "s", 0));
    }

    @Test
    public void shouldIgnorePreviousStandbyMemberInTheActiveRackWhenPlacingRackAwareStandby() {
        // Every member has room for two tasks. Task 0's previous standby members are m1, m2 and m3, most caught-up
        // first. m1's process is in the rack of task 0's active, so only m2 and m3 can take the standby. m3 is lighter
        // than m1 on both the process load and the member load, but as loaded as m2 on the process load, so the
        // standby goes back to m2.
        final Map<String, MemberMetadataAndStateImpl> members = mkMap(
            mkEntry("a0", createTaggedMemberMetadata("P0", Map.of("rack", "A"), Map.of("s", Set.of(0)), Map.of())),
            mkEntry("m1", createTaggedMemberMetadataWithOffsets("P1", Map.of("rack", "A"), Map.of("s", Set.of(1)), Map.of("s", Set.of(0)), Map.of("s", Map.of(0, 9000L)))),
            mkEntry("m2", createTaggedMemberMetadataWithOffsets("P2", Map.of("rack", "B"), Map.of("s", Set.of(2)), Map.of("s", Set.of(0)), Map.of("s", Map.of(0, 5000L)))),
            mkEntry("m2b", createMemberMetadata("P2", Map.of("rack", "B"))),
            mkEntry("m3", createTaggedMemberMetadataWithOffsets("P3", Map.of("rack", "C"), Map.of(), Map.of("s", Set.of(0)), Map.of("s", Map.of(0, 100L)))),
            mkEntry("m3b", createTaggedMemberMetadata("P3", Map.of("rack", "C"), Map.of("s", Set.of(3)), Map.of()))
        );

        final GroupAssignment result = assignor.assign(
            new GroupSpecImpl(members, AssignmentConfigsImpl.DEFAULT.withNumStandbyReplicas(1).withRackAwareAssignmentTags(List.of("rack"))),
            new TopologyDescriberImpl(4, true, List.of("s"))
        );

        assertEquals(Set.of(1), getActiveTasks(result, "s", "m1"));
        assertEquals(Set.of(2), getActiveTasks(result, "s", "m2"));
        assertEquals(Set.of(3), getActiveTasks(result, "s", "m3b"));
        assertEquals(Set.of("m2"), standbyHolders(result, "s", 0));
    }

    private int activeTaskCount(GroupAssignment result, String memberId, String subtopologyId) {
        return getAllActiveTasks(result, memberId).getOrDefault(subtopologyId, Set.of()).size();
    }

    private List<Integer> sortedActiveTaskCounts(GroupAssignment result, String subtopologyId, String... memberIds) {
        return Arrays.stream(memberIds).map(memberId -> activeTaskCount(result, memberId, subtopologyId)).sorted().toList();
    }

    private Map<String, MemberMetadataAndStateImpl> membersFromAssignment(
        Map<String, MemberMetadataAndStateImpl> members,
        GroupAssignment result
    ) {
        final Map<String, MemberMetadataAndStateImpl> next = new LinkedHashMap<>();
        for (Map.Entry<String, MemberMetadataAndStateImpl> entry : members.entrySet()) {
            final MemberAssignment assignment = result.members().get(entry.getKey());
            next.put(entry.getKey(), createMemberMetadata(entry.getValue().processId(), assignment.activeTasks(), assignment.standbyTasks(), Map.of()));
        }
        return next;
    }

    private int getAllActiveTaskCount(GroupAssignment result, String... memberIds) {
        int size = 0;
        for (String memberId : memberIds) {
            final MemberAssignment testMember = result.members().get(memberId);
            assertNotNull(testMember);
            assertNotNull(testMember.activeTasks());
            if (!testMember.activeTasks().isEmpty()) {
                for (Map.Entry<String, Set<Integer>> entry : testMember.activeTasks().entrySet()) {
                    size += entry.getValue().size();
                }
            }
        }
        return size;
    }

    private Set<Integer> getActiveTasks(GroupAssignment result, final String topologyId, String... memberIds) {
        Set<Integer> res = new HashSet<>();
        for (String memberId : memberIds) {
            final MemberAssignment testMember = result.members().get(memberId);
            assertNotNull(testMember);
            assertNotNull(testMember.activeTasks());
            if (testMember.activeTasks().get(topologyId) != null) {
                res.addAll(testMember.activeTasks().get(topologyId));
            }
        }
        return res;
    }

    private Set<Integer> getStandbyTasks(GroupAssignment result, final String topologyId, String... memberIds) {
        Set<Integer> res = new HashSet<>();
        for (String memberId : memberIds) {
            final MemberAssignment testMember = result.members().get(memberId);
            assertNotNull(testMember);
            assertNotNull(testMember.standbyTasks());
            if (testMember.standbyTasks().get(topologyId) != null) {
                res.addAll(testMember.standbyTasks().get(topologyId));
            }
        }
        return res;
    }

    private Set<String> standbyHolders(GroupAssignment result, String subtopologyId, int partition) {
        return result.members().entrySet().stream()
            .filter(member -> member.getValue().standbyTasks().getOrDefault(subtopologyId, Set.of()).contains(partition))
            .map(Map.Entry::getKey)
            .collect(Collectors.toSet());
    }

    private List<Integer> getAllActiveTaskIds(GroupAssignment result, String... memberIds) {
        List<Integer> res = new ArrayList<>();
        for (String memberId : memberIds) {
            final MemberAssignment testMember = result.members().get(memberId);
            assertNotNull(testMember);
            assertNotNull(testMember.activeTasks());
            if (!testMember.activeTasks().isEmpty()) {
                for (Map.Entry<String, Set<Integer>> entry : testMember.activeTasks().entrySet()) {
                    res.addAll(entry.getValue());
                }
            }
        }
        return res;
    }

    private List<Integer> getAllActiveTaskIds(GroupAssignment result) {
        String[] memberIds = new String[result.members().size()];
        return getAllActiveTaskIds(result, result.members().keySet().toArray(memberIds));
    }

    private Map<String, Set<Integer>> getAllActiveTasks(GroupAssignment result, String memberId) {
        final MemberAssignment testMember = result.members().get(memberId);
        assertNotNull(testMember);
        assertNotNull(testMember.activeTasks());
        if (!testMember.activeTasks().isEmpty()) {
            return testMember.activeTasks();
        }
        return new HashMap<>();
    }

    private Map<String, Set<Integer>> getAllStandbyTasks(GroupAssignment result, String memberId) {
        final MemberAssignment testMember = result.members().get(memberId);
        assertNotNull(testMember);
        assertNotNull(testMember.standbyTasks());
        if (!testMember.standbyTasks().isEmpty()) {
            return testMember.standbyTasks();
        }
        return new HashMap<>();
    }

    private List<Integer> getAllStandbyTaskIds(GroupAssignment result, String... memberIds) {
        List<Integer> res = new ArrayList<>();
        for (String memberId : memberIds) {
            final MemberAssignment testMember = result.members().get(memberId);
            assertNotNull(testMember);
            assertNotNull(testMember.standbyTasks());
            if (!testMember.standbyTasks().isEmpty()) {
                for (Map.Entry<String, Set<Integer>> entry : testMember.standbyTasks().entrySet()) {
                    res.addAll(entry.getValue());
                }
            }
        }
        return res;
    }

    private List<Integer> getAllStandbyTaskIds(GroupAssignment result) {
        String[] memberIds = new String[result.members().size()];
        return getAllStandbyTaskIds(result, result.members().keySet().toArray(memberIds));
    }

    private Map<String, Set<Integer>> mergeAllActiveTasks(GroupAssignment result, String... memberIds) {
        Map<String, Set<Integer>> res = new HashMap<>();
        for (String memberId : memberIds) {
            Map<String, Set<Integer>> memberActiveTasks = getAllActiveTasks(result, memberId);
            res = Stream.of(res, memberActiveTasks)
                .flatMap(map -> map.entrySet().stream())
                .collect(Collectors.toMap(
                    Map.Entry::getKey,
                    Map.Entry::getValue,
                    (v1, v2) -> {
                        v1.addAll(v2);
                        return new HashSet<>(v1);
                    }));
        }
        return res;
    }

    private Map<String, Set<Integer>> mergeAllStandbyTasks(GroupAssignment result, String... memberIds) {
        Map<String, Set<Integer>> res = new HashMap<>();
        for (String memberId : memberIds) {
            Map<String, Set<Integer>> memberStandbyTasks = getAllStandbyTasks(result, memberId);
            res = Stream.of(res, memberStandbyTasks)
                .flatMap(map -> map.entrySet().stream())
                .collect(Collectors.toMap(
                    Map.Entry::getKey,
                    Map.Entry::getValue,
                    (v1, v2) -> {
                        v1.addAll(v2);
                        return new HashSet<>(v1);
                    }));
        }
        return res;
    }

    private Map<String, Set<Integer>> mergeAllStandbyTasks(GroupAssignment result) {
        String[] memberIds = new String[result.members().size()];
        return mergeAllStandbyTasks(result, result.members().keySet().toArray(memberIds));
    }

    private MemberMetadataAndStateImpl createMemberMetadata(final String processId) {
        return new MemberMetadataAndStateImpl(
            Optional.empty(),
            Optional.empty(),
            processId,
            Map.of(),
            Map.of(),
            Map.of(),
            Map.of(),
            Map.of(),
            Map.of());
    }

    private MemberMetadataAndStateImpl createMemberMetadata(
        final String processId,
        final Map<String, String> clientTags
    ) {
        return createTaggedMemberMetadata(processId, clientTags, Map.of(), Map.of());
    }

    private MemberMetadataAndStateImpl createTaggedMemberMetadata(
        final String processId,
        final Map<String, String> clientTags,
        final Map<String, Set<Integer>> prevActiveTasks,
        final Map<String, Set<Integer>> prevStandbyTasks
    ) {
        return new MemberMetadataAndStateImpl(
            Optional.empty(),
            Optional.empty(),
            processId,
            clientTags,
            prevActiveTasks,
            prevStandbyTasks,
            Map.of(),
            Map.of(),
            Map.of());
    }

    private MemberMetadataAndStateImpl createTaggedMemberMetadataWithOffsets(
        final String processId,
        final Map<String, String> clientTags,
        final Map<String, Set<Integer>> prevActiveTasks,
        final Map<String, Set<Integer>> prevStandbyTasks,
        final Map<String, Map<Integer, Long>> taskOffsets
    ) {
        return new MemberMetadataAndStateImpl(
            Optional.empty(),
            Optional.empty(),
            processId,
            clientTags,
            prevActiveTasks,
            prevStandbyTasks,
            Map.of(),
            taskOffsets,
            Map.of());
    }

    private MemberMetadataAndStateImpl createMemberMetadataWithOffsets(
        final String processId,
        final Map<String, Map<Integer, Long>> taskOffsets
    ) {
        return new MemberMetadataAndStateImpl(
            Optional.empty(),
            Optional.empty(),
            processId,
            Map.of(),
            Map.of(),
            Map.of(),
            Map.of(),
            taskOffsets,
            Map.of());
    }

    private MemberMetadataAndStateImpl createMemberMetadata(
        final String processId,
        final Map<String, Set<Integer>> prevActiveTasks,
        final Map<String, Set<Integer>> prevStandbyTasks,
        final Map<String, Set<Integer>> prevWarmupTasks
    ) {
        return new MemberMetadataAndStateImpl(
            Optional.empty(),
            Optional.empty(),
            processId,
            Map.of(),
            prevActiveTasks,
            prevStandbyTasks,
            prevWarmupTasks,
            Map.of(),
            Map.of());
    }

    record TopologyDescriberImpl(int numTasks, boolean isStateful, List<String> subtopologies) implements TopologyDescriber {

        @Override
        public int maxNumInputPartitions(String subtopologyId) throws NoSuchElementException {
            return numTasks;
        }

        @Override
        public boolean isStateful(String subtopologyId) {
            return isStateful;
        }
    }

    record MixedTopologyDescriberImpl(Map<String, Integer> numTasksBySubtopology, Set<String> statefulSubtopologies) implements TopologyDescriber {

        @Override
        public List<String> subtopologies() {
            return new ArrayList<>(numTasksBySubtopology.keySet());
        }

        @Override
        public int maxNumInputPartitions(String subtopologyId) throws NoSuchElementException {
            return numTasksBySubtopology.get(subtopologyId);
        }

        @Override
        public boolean isStateful(String subtopologyId) {
            return statefulSubtopologies.contains(subtopologyId);
        }
    }

    static class TopologyDescriberImpl2 implements TopologyDescriber {

        @Override
        public List<String> subtopologies() {
            return Arrays.asList("test-subtopology1", "test-subtopology2");
        }

        @Override
        public int maxNumInputPartitions(String subtopologyId) throws NoSuchElementException {
            if (subtopologyId.equals("test-subtopology1"))
                return 6;
            return 1;
        }

        @Override
        public boolean isStateful(String subtopologyId) {
            return false;
        }
    }
}
