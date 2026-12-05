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
package org.apache.kafka.clients.consumer.internals;

import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.message.StreamsGroupTopologyDescriptionUpdateRequestData;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class StreamsRebalanceDataTest {

    @Test
    public void testTaskIdEqualsAndHashCode() {
        final StreamsRebalanceData.TaskId task = new StreamsRebalanceData.TaskId("subtopologyId1", 1);
        final StreamsRebalanceData.TaskId taskEqual = new StreamsRebalanceData.TaskId(task.subtopologyId(), task.partitionId());
        final StreamsRebalanceData.TaskId taskUnequalSubtopology = new StreamsRebalanceData.TaskId(task.subtopologyId() + "1", task.partitionId());
        final StreamsRebalanceData.TaskId taskUnequalPartition = new StreamsRebalanceData.TaskId(task.subtopologyId(), task.partitionId() + 1);

        assertEquals(task, taskEqual);
        assertEquals(task.hashCode(), taskEqual.hashCode());
        assertNotEquals(task, taskUnequalSubtopology);
        assertNotEquals(task.hashCode(), taskUnequalSubtopology.hashCode());
        assertNotEquals(task, taskUnequalPartition);
        assertNotEquals(task.hashCode(), taskUnequalSubtopology.hashCode());
    }

    @Test
    public void taskIdShouldNotAcceptNulls() {
        final Exception exception = assertThrows(NullPointerException.class, () -> new StreamsRebalanceData.TaskId(null, 1));
        assertEquals("Subtopology ID cannot be null", exception.getMessage());
    }

    @Test
    public void testTaskIdCompareTo() {
        final StreamsRebalanceData.TaskId task = new StreamsRebalanceData.TaskId("subtopologyId1", 1);

        assertEquals(0, task.compareTo(new StreamsRebalanceData.TaskId(task.subtopologyId(), task.partitionId())));
        assertTrue(task.compareTo(new StreamsRebalanceData.TaskId(task.subtopologyId() + "1", task.partitionId())) < 0);
        assertTrue(task.compareTo(new StreamsRebalanceData.TaskId(task.subtopologyId(), task.partitionId() + 1)) < 0);
        assertTrue(new StreamsRebalanceData.TaskId(task.subtopologyId() + "1", task.partitionId()).compareTo(task) > 0);
        assertTrue(new StreamsRebalanceData.TaskId(task.subtopologyId(), task.partitionId() + 1).compareTo(task) > 0);
    }

    @Test
    public void emptyAssignmentShouldNotBeModifiable() {
        final StreamsRebalanceData.Assignment emptyAssignment = StreamsRebalanceData.Assignment.EMPTY;

        assertThrows(
            UnsupportedOperationException.class,
            () -> emptyAssignment.activeTasks().add(new StreamsRebalanceData.TaskId("subtopologyId1", 1))
        );
        assertThrows(
            UnsupportedOperationException.class,
            () -> emptyAssignment.standbyTasks().add(new StreamsRebalanceData.TaskId("subtopologyId1", 1))
        );
        assertThrows(
            UnsupportedOperationException.class,
            () -> emptyAssignment.warmupTasks().add(new StreamsRebalanceData.TaskId("subtopologyId1", 1))
        );
    }

    @Test
    public void assignmentShouldNotBeModifiable() {
        final StreamsRebalanceData.Assignment assignment = new StreamsRebalanceData.Assignment(
            Set.of(new StreamsRebalanceData.TaskId("subtopologyId1", 1)),
            Set.of(new StreamsRebalanceData.TaskId("subtopologyId1", 2)),
            Set.of(new StreamsRebalanceData.TaskId("subtopologyId1", 3)),
            Set.of(new StreamsRebalanceData.TaskId("subtopologyId1", 1)),
            Set.of(new StreamsRebalanceData.TaskId("subtopologyId1", 2)),
            Set.of(new StreamsRebalanceData.TaskId("subtopologyId1", 3)),
            Set.of(new TopicPartition("topic", 1)),
            Set.of(new TopicPartition("standby-topic", 1)),
            Set.of(new TopicPartition("warmup-topic", 1)),
            1L,
            true
        );

        assertThrows(
            UnsupportedOperationException.class,
            () -> assignment.activeTasks().add(new StreamsRebalanceData.TaskId("subtopologyId2", 1))
        );
        assertThrows(
            UnsupportedOperationException.class,
            () -> assignment.standbyTasks().add(new StreamsRebalanceData.TaskId("subtopologyId2", 2))
        );
        assertThrows(
            UnsupportedOperationException.class,
            () -> assignment.warmupTasks().add(new StreamsRebalanceData.TaskId("subtopologyId2", 3))
        );
        assertThrows(
            UnsupportedOperationException.class,
            () -> assignment.assignedActivePartitions().add(new TopicPartition("topic", 2))
        );
        assertThrows(
            UnsupportedOperationException.class,
            () -> assignment.assignedStandbyPartitions().add(new TopicPartition("standby-topic", 2))
        );
        assertThrows(
            UnsupportedOperationException.class,
            () -> assignment.assignedWarmupPartitions().add(new TopicPartition("warmup-topic", 2))
        );
    }

    @Test
    public void assignmentShouldNotAcceptNulls() {
        final Exception exception1 = assertThrows(NullPointerException.class, () -> new StreamsRebalanceData.Assignment(null, Set.of(), Set.of(), Set.of(), Set.of(), Set.of(), Set.of(), Set.of(), Set.of(), 1L, true));
        assertEquals("Owned active tasks cannot be null", exception1.getMessage());
        final Exception exception2 = assertThrows(NullPointerException.class, () -> new StreamsRebalanceData.Assignment(Set.of(), null, Set.of(), Set.of(), Set.of(), Set.of(), Set.of(), Set.of(), Set.of(), 1L, true));
        assertEquals("Owned standby tasks cannot be null", exception2.getMessage());
        final Exception exception3 = assertThrows(NullPointerException.class, () -> new StreamsRebalanceData.Assignment(Set.of(), Set.of(), null, Set.of(), Set.of(), Set.of(), Set.of(), Set.of(), Set.of(), 1L, true));
        assertEquals("Owned warmup tasks cannot be null", exception3.getMessage());
        final Exception exception4 = assertThrows(NullPointerException.class, () -> new StreamsRebalanceData.Assignment(Set.of(), Set.of(), Set.of(), null, Set.of(), Set.of(), Set.of(), Set.of(), Set.of(), 1L, true));
        assertEquals("Active tasks cannot be null", exception4.getMessage());
        final Exception exception5 = assertThrows(NullPointerException.class, () -> new StreamsRebalanceData.Assignment(Set.of(), Set.of(), Set.of(), Set.of(), null, Set.of(), Set.of(), Set.of(), Set.of(), 1L, true));
        assertEquals("Standby tasks cannot be null", exception5.getMessage());
        final Exception exception6 = assertThrows(NullPointerException.class, () -> new StreamsRebalanceData.Assignment(Set.of(), Set.of(), Set.of(), Set.of(), Set.of(), null, Set.of(), Set.of(), Set.of(), 1L, true));
        assertEquals("Warmup tasks cannot be null", exception6.getMessage());
        final Exception exception7 = assertThrows(NullPointerException.class, () -> new StreamsRebalanceData.Assignment(Set.of(), Set.of(), Set.of(), Set.of(), Set.of(), Set.of(), null, Set.of(), Set.of(), 1L, true));
        assertEquals("assigned active partitions cannot be null", exception7.getMessage());
        final Exception exception8 = assertThrows(NullPointerException.class, () -> new StreamsRebalanceData.Assignment(Set.of(), Set.of(), Set.of(), Set.of(), Set.of(), Set.of(), Set.of(), null, Set.of(), 1L, true));
        assertEquals("assigned standby partitions cannot be null", exception8.getMessage());
        final Exception exception9 = assertThrows(NullPointerException.class, () -> new StreamsRebalanceData.Assignment(Set.of(), Set.of(), Set.of(), Set.of(), Set.of(), Set.of(), Set.of(), Set.of(), null, 1L, true));
        assertEquals("assigned warmup partitions cannot be null", exception9.getMessage());
    }

    @Test
    public void testAssignmentEqualsAndHashCode() {
        final StreamsRebalanceData.TaskId additionalTask = new StreamsRebalanceData.TaskId("subtopologyId2", 1);
        final StreamsRebalanceData.Assignment assignment = new StreamsRebalanceData.Assignment(
            Set.of(new StreamsRebalanceData.TaskId("subtopologyId1", 1)),
            Set.of(new StreamsRebalanceData.TaskId("subtopologyId1", 2)),
            Set.of(new StreamsRebalanceData.TaskId("subtopologyId1", 3)),
            Set.of(new StreamsRebalanceData.TaskId("subtopologyId1", 1)),
            Set.of(new StreamsRebalanceData.TaskId("subtopologyId1", 2)),
            Set.of(new StreamsRebalanceData.TaskId("subtopologyId1", 3)),
            Set.of(new TopicPartition("topic", 1)),
            Set.of(new TopicPartition("standby-topic", 1)),
            Set.of(new TopicPartition("warmup-topic", 1)),
            1L,
            true
        );
        final StreamsRebalanceData.Assignment assignmentEqual = new StreamsRebalanceData.Assignment(
            assignment.ownedActiveTasks(),
            assignment.ownedStandbyTasks(),
            assignment.ownedWarmupTasks(),
            assignment.activeTasks(),
            assignment.standbyTasks(),
            assignment.warmupTasks(),
            assignment.assignedActivePartitions(),
            assignment.assignedStandbyPartitions(),
            assignment.assignedWarmupPartitions(),
            assignment.localEpoch(),
            assignment.isGroupReady()
        );
        Set<StreamsRebalanceData.TaskId> unequalActiveTasks = new HashSet<>(assignment.activeTasks());
        unequalActiveTasks.add(additionalTask);
        final StreamsRebalanceData.Assignment assignmentUnequalActiveTasks = new StreamsRebalanceData.Assignment(
            assignment.ownedActiveTasks(),
            assignment.ownedStandbyTasks(),
            assignment.ownedWarmupTasks(),
            unequalActiveTasks,
            assignment.standbyTasks(),
            assignment.warmupTasks(),
            assignment.assignedActivePartitions(),
            assignment.assignedStandbyPartitions(),
            assignment.assignedWarmupPartitions(),
            assignment.localEpoch(),
            assignment.isGroupReady()
        );
        Set<StreamsRebalanceData.TaskId> unequalStandbyTasks = new HashSet<>(assignment.standbyTasks());
        unequalStandbyTasks.add(additionalTask);
        final StreamsRebalanceData.Assignment assignmentUnequalStandbyTasks = new StreamsRebalanceData.Assignment(
            assignment.ownedActiveTasks(),
            assignment.ownedStandbyTasks(),
            assignment.ownedWarmupTasks(),
            assignment.activeTasks(),
            unequalStandbyTasks,
            assignment.warmupTasks(),
            assignment.assignedActivePartitions(),
            assignment.assignedStandbyPartitions(),
            assignment.assignedWarmupPartitions(),
            assignment.localEpoch(),
            assignment.isGroupReady()
        );
        Set<StreamsRebalanceData.TaskId> unequalWarmupTasks = new HashSet<>(assignment.warmupTasks());
        unequalWarmupTasks.add(additionalTask);
        final StreamsRebalanceData.Assignment assignmentUnequalWarmupTasks = new StreamsRebalanceData.Assignment(
            assignment.ownedActiveTasks(),
            assignment.ownedStandbyTasks(),
            assignment.ownedWarmupTasks(),
            assignment.activeTasks(),
            assignment.standbyTasks(),
            unequalWarmupTasks,
            assignment.assignedActivePartitions(),
            assignment.assignedStandbyPartitions(),
            assignment.assignedWarmupPartitions(),
            assignment.localEpoch(),
            assignment.isGroupReady()
        );

        Set<TopicPartition> unequalAssignedActivePartitions = new HashSet<>(assignment.assignedActivePartitions());
        unequalAssignedActivePartitions.add(new TopicPartition("topic", 2));
        final StreamsRebalanceData.Assignment assignmentUnequalAssignedActivePartitions = new StreamsRebalanceData.Assignment(
            assignment.ownedActiveTasks(),
            assignment.ownedStandbyTasks(),
            assignment.ownedWarmupTasks(),
            assignment.activeTasks(),
            assignment.standbyTasks(),
            assignment.warmupTasks(),
            unequalAssignedActivePartitions,
            assignment.assignedStandbyPartitions(),
            assignment.assignedWarmupPartitions(),
            assignment.localEpoch(),
            assignment.isGroupReady()
        );
        Set<TopicPartition> unequalAssignedStandbyPartitions = new HashSet<>(assignment.assignedStandbyPartitions());
        unequalAssignedStandbyPartitions.add(new TopicPartition("topic", 2));
        final StreamsRebalanceData.Assignment assignmentUnequalAssignedStandbyPartitions = new StreamsRebalanceData.Assignment(
            assignment.ownedActiveTasks(),
            assignment.ownedStandbyTasks(),
            assignment.ownedWarmupTasks(),
            assignment.activeTasks(),
            assignment.standbyTasks(),
            assignment.warmupTasks(),
            assignment.assignedActivePartitions(),
            unequalAssignedStandbyPartitions,
            assignment.assignedWarmupPartitions(),
            assignment.localEpoch(),
            assignment.isGroupReady()
        );
        Set<TopicPartition> unequalAssignedWarmupPartitions = new HashSet<>(assignment.assignedWarmupPartitions());
        unequalAssignedWarmupPartitions.add(new TopicPartition("topic", 2));
        final StreamsRebalanceData.Assignment assignmentUnequalAssignedWarmupPartitions = new StreamsRebalanceData.Assignment(
            assignment.ownedActiveTasks(),
            assignment.ownedStandbyTasks(),
            assignment.ownedWarmupTasks(),
            assignment.activeTasks(),
            assignment.standbyTasks(),
            assignment.warmupTasks(),
            assignment.assignedActivePartitions(),
            assignment.assignedStandbyPartitions(),
            unequalAssignedWarmupPartitions,
            assignment.localEpoch(),
            assignment.isGroupReady()
        );
        final StreamsRebalanceData.Assignment assignmentUnequalLocalEpoch = new StreamsRebalanceData.Assignment(
            assignment.ownedActiveTasks(),
            assignment.ownedStandbyTasks(),
            assignment.ownedWarmupTasks(),
            assignment.activeTasks(),
            assignment.standbyTasks(),
            assignment.warmupTasks(),
            assignment.assignedActivePartitions(),
            assignment.assignedStandbyPartitions(),
            assignment.assignedWarmupPartitions(),
            2L,
            assignment.isGroupReady()
        );
        final StreamsRebalanceData.Assignment assignmentUnequalIsGroupReady = new StreamsRebalanceData.Assignment(
            assignment.ownedActiveTasks(),
            assignment.ownedStandbyTasks(),
            assignment.ownedWarmupTasks(),
            assignment.activeTasks(),
            assignment.standbyTasks(),
            assignment.warmupTasks(),
            assignment.assignedActivePartitions(),
            assignment.assignedStandbyPartitions(),
            assignment.assignedWarmupPartitions(),
            assignment.localEpoch(),
            !assignment.isGroupReady()
        );

        assertEquals(assignment, assignmentEqual);
        assertNotEquals(assignment, assignmentUnequalActiveTasks);
        assertNotEquals(assignment, assignmentUnequalStandbyTasks);
        assertNotEquals(assignment, assignmentUnequalWarmupTasks);
        assertNotEquals(assignment, assignmentUnequalAssignedActivePartitions);
        assertNotEquals(assignment, assignmentUnequalAssignedStandbyPartitions);
        assertNotEquals(assignment, assignmentUnequalAssignedWarmupPartitions);
        assertNotEquals(assignment, assignmentUnequalLocalEpoch);
        assertNotEquals(assignment, assignmentUnequalIsGroupReady);
        assertEquals(assignment.hashCode(), assignmentEqual.hashCode());
        assertNotEquals(assignment.hashCode(), assignmentUnequalActiveTasks.hashCode());
        assertNotEquals(assignment.hashCode(), assignmentUnequalStandbyTasks.hashCode());
        assertNotEquals(assignment.hashCode(), assignmentUnequalWarmupTasks.hashCode());
        assertNotEquals(assignment.hashCode(), assignmentUnequalAssignedActivePartitions.hashCode());
        assertNotEquals(assignment.hashCode(), assignmentUnequalAssignedStandbyPartitions.hashCode());
        assertNotEquals(assignment.hashCode(), assignmentUnequalAssignedWarmupPartitions.hashCode());
        assertNotEquals(assignment.hashCode(), assignmentUnequalLocalEpoch.hashCode());
        assertNotEquals(assignment.hashCode(), assignmentUnequalIsGroupReady.hashCode());
    }

    @Test
    public void testAssignmentEqualsAndHashCodeForOwnedTasks() {
        final StreamsRebalanceData.TaskId additionalTask = new StreamsRebalanceData.TaskId("subtopologyId2", 1);
        final StreamsRebalanceData.Assignment assignment = new StreamsRebalanceData.Assignment(
            Set.of(new StreamsRebalanceData.TaskId("subtopologyId1", 1)),
            Set.of(new StreamsRebalanceData.TaskId("subtopologyId1", 2)),
            Set.of(new StreamsRebalanceData.TaskId("subtopologyId1", 3)),
            Set.of(new StreamsRebalanceData.TaskId("subtopologyId1", 1)),
            Set.of(new StreamsRebalanceData.TaskId("subtopologyId1", 2)),
            Set.of(new StreamsRebalanceData.TaskId("subtopologyId1", 3)),
            Set.of(new TopicPartition("topic", 1)),
            Set.of(new TopicPartition("standby-topic", 1)),
            Set.of(new TopicPartition("warmup-topic", 1)),
            1L,
            true
        );
        final StreamsRebalanceData.Assignment assignmentEqual = new StreamsRebalanceData.Assignment(
            assignment.ownedActiveTasks(),
            assignment.ownedStandbyTasks(),
            assignment.ownedWarmupTasks(),
            assignment.activeTasks(),
            assignment.standbyTasks(),
            assignment.warmupTasks(),
            assignment.assignedActivePartitions(),
            assignment.assignedStandbyPartitions(),
            assignment.assignedWarmupPartitions(),
            assignment.localEpoch(),
            assignment.isGroupReady()
        );
        Set<StreamsRebalanceData.TaskId> unequalActiveTasks = new HashSet<>(assignment.activeTasks());
        unequalActiveTasks.add(additionalTask);
        final StreamsRebalanceData.Assignment assignmentUnequalOwnedActiveTasks = new StreamsRebalanceData.Assignment(
            unequalActiveTasks,
            assignment.ownedStandbyTasks(),
            assignment.ownedWarmupTasks(),
            assignment.activeTasks(),
            assignment.standbyTasks(),
            assignment.warmupTasks(),
            assignment.assignedActivePartitions(),
            assignment.assignedStandbyPartitions(),
            assignment.assignedWarmupPartitions(),
            assignment.localEpoch(),
            assignment.isGroupReady()
        );
        Set<StreamsRebalanceData.TaskId> unequalStandbyTasks = new HashSet<>(assignment.standbyTasks());
        unequalStandbyTasks.add(additionalTask);
        final StreamsRebalanceData.Assignment assignmentUnequalOwnedStandbyTasks = new StreamsRebalanceData.Assignment(
            assignment.ownedActiveTasks(),
            unequalStandbyTasks,
            assignment.ownedWarmupTasks(),
            assignment.activeTasks(),
            assignment.standbyTasks(),
            assignment.warmupTasks(),
            assignment.assignedActivePartitions(),
            assignment.assignedStandbyPartitions(),
            assignment.assignedWarmupPartitions(),
            assignment.localEpoch(),
            assignment.isGroupReady()
        );
        Set<StreamsRebalanceData.TaskId> unequalWarmupTasks = new HashSet<>(assignment.warmupTasks());
        unequalWarmupTasks.add(additionalTask);
        final StreamsRebalanceData.Assignment assignmentUnequalOwnedWarmupTasks = new StreamsRebalanceData.Assignment(
            assignment.ownedActiveTasks(),
            assignment.ownedStandbyTasks(),
            unequalWarmupTasks,
            assignment.activeTasks(),
            assignment.standbyTasks(),
            assignment.warmupTasks(),
            assignment.assignedActivePartitions(),
            assignment.assignedStandbyPartitions(),
            assignment.assignedWarmupPartitions(),
            assignment.localEpoch(),
            assignment.isGroupReady()
        );
        assertEquals(assignment, assignmentEqual);
        assertNotEquals(assignment, assignmentUnequalOwnedActiveTasks);
        assertNotEquals(assignment, assignmentUnequalOwnedStandbyTasks);
        assertNotEquals(assignment, assignmentUnequalOwnedWarmupTasks);
        assertNotEquals(assignment.hashCode(), assignmentUnequalOwnedActiveTasks.hashCode());
        assertNotEquals(assignment.hashCode(), assignmentUnequalOwnedStandbyTasks.hashCode());
        assertNotEquals(assignment.hashCode(), assignmentUnequalOwnedWarmupTasks.hashCode());
    }

    @Test
    public void shouldCopyAssignment() {
        final StreamsRebalanceData.Assignment assignment = new StreamsRebalanceData.Assignment(
            Set.of(new StreamsRebalanceData.TaskId("subtopologyId1", 1)),
            Set.of(new StreamsRebalanceData.TaskId("subtopologyId1", 2)),
            Set.of(new StreamsRebalanceData.TaskId("subtopologyId1", 3)),
            Set.of(new StreamsRebalanceData.TaskId("subtopologyId1", 1)),
            Set.of(new StreamsRebalanceData.TaskId("subtopologyId1", 2)),
            Set.of(new StreamsRebalanceData.TaskId("subtopologyId1", 3)),
            Set.of(new TopicPartition("topic", 1)),
            Set.of(new TopicPartition("standby-topic", 1)),
            Set.of(new TopicPartition("warmup-topic", 1)),
            1L,
            true
        );

        final StreamsRebalanceData.Assignment copy = assignment.copy();

        assertEquals(assignment, copy);
        assertNotSame(assignment, copy);
    }

    @Test
    public void shouldCopyEmptyAssignment() {
        final StreamsRebalanceData.Assignment emptyAssignment = StreamsRebalanceData.Assignment.EMPTY;

        final StreamsRebalanceData.Assignment copy = emptyAssignment.copy();

        assertEquals(emptyAssignment, copy);
        assertNotSame(emptyAssignment, copy);
    }

    @Test
    public void endpointPartitionsShouldNotAcceptNulls() {
        final Exception exception1 = assertThrows(
            NullPointerException.class,
            () -> new StreamsRebalanceData.EndpointPartitions(null, List.of())
        );
        assertEquals("Active partitions cannot be null", exception1.getMessage());
        final Exception exception2 = assertThrows(
            NullPointerException.class,
            () -> new StreamsRebalanceData.EndpointPartitions(List.of(), null)
        );
        assertEquals("Standby partitions cannot be null", exception2.getMessage());
    }

    @Test
    public void endpointPartitionsShouldNotBeModifiable() {
        final StreamsRebalanceData.EndpointPartitions endpointPartitions = new StreamsRebalanceData.EndpointPartitions(
            List.of(new TopicPartition("topic", 0)),
            List.of(new TopicPartition("topic", 1))
        );

        assertThrows(
            UnsupportedOperationException.class,
            () -> endpointPartitions.activePartitions().add(new TopicPartition("topic", 2))
        );
        assertThrows(
            UnsupportedOperationException.class,
            () -> endpointPartitions.standbyPartitions().add(new TopicPartition("topic", 3))
        );
    }

    @Test
    public void endpointPartitionsShouldCopyPartitionsPassedToConstructor() {
        final List<TopicPartition> activePartitions = new ArrayList<>(List.of(new TopicPartition("topic", 0)));
        final List<TopicPartition> standbyPartitions = new ArrayList<>(List.of(new TopicPartition("topic", 1)));
        final StreamsRebalanceData.EndpointPartitions endpointPartitions =
            new StreamsRebalanceData.EndpointPartitions(activePartitions, standbyPartitions);

        activePartitions.add(new TopicPartition("topic", 2));
        standbyPartitions.add(new TopicPartition("topic", 3));

        assertEquals(List.of(new TopicPartition("topic", 0)), endpointPartitions.activePartitions());
        assertEquals(List.of(new TopicPartition("topic", 1)), endpointPartitions.standbyPartitions());
    }

    @Test
    public void testEndpointPartitionsEqualsAndHashCode() {
        final StreamsRebalanceData.EndpointPartitions endpointPartitions = new StreamsRebalanceData.EndpointPartitions(
            List.of(new TopicPartition("topic", 0)),
            List.of(new TopicPartition("topic", 1))
        );
        final StreamsRebalanceData.EndpointPartitions endpointPartitionsEqual = new StreamsRebalanceData.EndpointPartitions(
            endpointPartitions.activePartitions(),
            endpointPartitions.standbyPartitions()
        );
        final StreamsRebalanceData.EndpointPartitions unequalActivePartitions = new StreamsRebalanceData.EndpointPartitions(
            List.of(new TopicPartition("topic", 2)),
            endpointPartitions.standbyPartitions()
        );
        final StreamsRebalanceData.EndpointPartitions unequalStandbyPartitions = new StreamsRebalanceData.EndpointPartitions(
            endpointPartitions.activePartitions(),
            List.of(new TopicPartition("topic", 3))
        );

        assertEquals(endpointPartitions, endpointPartitionsEqual);
        assertNotEquals(endpointPartitions, unequalActivePartitions);
        assertNotEquals(endpointPartitions, unequalStandbyPartitions);
        assertEquals(endpointPartitions.hashCode(), endpointPartitionsEqual.hashCode());
        assertNotEquals(endpointPartitions.hashCode(), unequalActivePartitions.hashCode());
        assertNotEquals(endpointPartitions.hashCode(), unequalStandbyPartitions.hashCode());
    }

    @Test
    public void subtopologyShouldNotAcceptNulls() {
        final Exception exception1 = assertThrows(
            NullPointerException.class,
            () -> new StreamsRebalanceData.Subtopology(null, Set.of(), Map.of(), Map.of(), List.of())
        );
        assertEquals("Subtopology ID cannot be null", exception1.getMessage());
        final Exception exception2 = assertThrows(
            NullPointerException.class,
            () -> new StreamsRebalanceData.Subtopology(Set.of(), null, Map.of(), Map.of(), List.of())
        );
        assertEquals("Repartition sink topics cannot be null", exception2.getMessage());
        final Exception exception3 = assertThrows(
            NullPointerException.class,
            () -> new StreamsRebalanceData.Subtopology(Set.of(), Set.of(), null, Map.of(), List.of())
        );
        assertEquals("Repartition source topics cannot be null", exception3.getMessage());
        final Exception exception4 = assertThrows(
            NullPointerException.class,
            () -> new StreamsRebalanceData.Subtopology(Set.of(), Set.of(), Map.of(), null, List.of())
        );
        assertEquals("State changelog topics cannot be null", exception4.getMessage());
        final Exception exception5 = assertThrows(
            NullPointerException.class,
            () -> new StreamsRebalanceData.Subtopology(Set.of(), Set.of(), Map.of(), Map.of(), null)
        );
        assertEquals("Co-partition groups cannot be null", exception5.getMessage());
    }

    @Test
    public void subtopologyShouldNotBeModifiable() {
        final StreamsRebalanceData.Subtopology subtopology = new StreamsRebalanceData.Subtopology(
            Set.of("sourceTopic1"),
            Set.of("repartitionSinkTopic1"),
            Map.of("repartitionSourceTopic1", new StreamsRebalanceData.TopicInfo(Optional.of(1), Optional.of((short) 1), Map.of()))
                .entrySet().stream()
                .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue)),
            Map.of("stateChangelogTopic1", new StreamsRebalanceData.TopicInfo(Optional.of(0), Optional.of((short) 1), Map.of()))
                .entrySet().stream()
                .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue)),
            new ArrayList<>(List.of(Set.of("sourceTopic1")))
        );

        assertThrows(
            UnsupportedOperationException.class,
            () -> subtopology.sourceTopics().add("sourceTopic2")
        );
        assertThrows(
            UnsupportedOperationException.class,
            () -> subtopology.repartitionSinkTopics().add("repartitionSinkTopic2")
        );
        assertThrows(
            UnsupportedOperationException.class,
            () -> subtopology.repartitionSourceTopics().put("repartitionSourceTopic2", new StreamsRebalanceData.TopicInfo(Optional.of(1), Optional.of((short) 1), Map.of()))
        );
        assertThrows(
            UnsupportedOperationException.class,
            () -> subtopology.stateChangelogTopics().put("stateChangelogTopic2", new StreamsRebalanceData.TopicInfo(Optional.of(0), Optional.of((short) 1), Map.of()))
        );
        assertThrows(
            UnsupportedOperationException.class,
            () -> subtopology.copartitionGroups().add(Set.of("sourceTopic2"))
        );
    }

    @Test
    public void topicInfoShouldNotAcceptNulls() {
        final Exception exception1 = assertThrows(
            NullPointerException.class,
            () -> new StreamsRebalanceData.TopicInfo(null, Optional.of((short) 1), Map.of())
        );
        assertEquals("Number of partitions cannot be null", exception1.getMessage());
        final Exception exception2 = assertThrows(
            NullPointerException.class,
            () -> new StreamsRebalanceData.TopicInfo(Optional.of(1), null, Map.of())
        );
        assertEquals("Replication factor cannot be null", exception2.getMessage());
        final Exception exception3 = assertThrows(
            NullPointerException.class,
            () -> new StreamsRebalanceData.TopicInfo(Optional.of(1), Optional.of((short) 1), null)
        );
        assertEquals("Additional topic configs cannot be null", exception3.getMessage());
    }

    @Test
    public void streamsRebalanceDataShouldNotHaveModifiableSubtopologiesClientTags() {
        final UUID processId = UUID.randomUUID();
        final Optional<StreamsRebalanceData.HostInfo> endpoint = Optional.of(new StreamsRebalanceData.HostInfo("localhost", 9090));
        final Map<String, StreamsRebalanceData.Subtopology> subtopologies = new HashMap<>();
        final Map<String, String> clientTags = Map.of("clientTag1", "clientTagValue1");
        final StreamsRebalanceData streamsRebalanceData = new StreamsRebalanceData(
            processId,
            endpoint,
            Optional.empty(),
            subtopologies,
            clientTags,
            Map::of,
            Map::of
        );

        assertThrows(
            UnsupportedOperationException.class,
            () -> streamsRebalanceData.subtopologies().put("subtopologyId2", new StreamsRebalanceData.Subtopology(
                Set.of(),
                Set.of(),
                Map.of(),
                Map.of(),
                List.of()
            ))
        );
        assertThrows(
            UnsupportedOperationException.class,
            () -> streamsRebalanceData.clientTags().put("clientTag1", "clientTagValue2")
        );
    }

    @Test
    public void streamsRebalanceDataShouldNotAcceptNullProcessId() {
        final Optional<StreamsRebalanceData.HostInfo> endpoint = Optional.of(new StreamsRebalanceData.HostInfo("localhost", 9090));
        final Map<String, StreamsRebalanceData.Subtopology> subtopologies = new HashMap<>();
        final Map<String, String> clientTags = Map.of("clientTag1", "clientTagValue1");

        final Exception exception = assertThrows(
            NullPointerException.class,
            () -> new StreamsRebalanceData(
                null,
                endpoint,
                Optional.empty(),
                subtopologies,
                clientTags,
                Map::of,
                Map::of
            )
        );
        assertEquals("Process ID cannot be null", exception.getMessage());
    }

    @Test
    public void streamsRebalanceDataShouldNotAcceptNullHostInfo() {
        final UUID processId = UUID.randomUUID();
        final Map<String, StreamsRebalanceData.Subtopology> subtopologies = new HashMap<>();
        final Map<String, String> clientTags = Map.of("clientTag1", "clientTagValue1");

        final Exception exception = assertThrows(
            NullPointerException.class,
            () -> new StreamsRebalanceData(
                processId,
                null,
                Optional.empty(),
                subtopologies,
                clientTags,
                Map::of,
                Map::of
            )
        );
        assertEquals("Endpoint cannot be null", exception.getMessage());
    }

    @Test
    public void streamsRebalanceDataShouldNotAcceptNullSubtopologies() {
        final UUID processId = UUID.randomUUID();
        final Optional<StreamsRebalanceData.HostInfo> endpoint = Optional.of(new StreamsRebalanceData.HostInfo("localhost", 9090));
        final Map<String, String> clientTags = Map.of("clientTag1", "clientTagValue1");

        final Exception exception = assertThrows(
            NullPointerException.class,
            () -> new StreamsRebalanceData(
                processId,
                endpoint,
                Optional.empty(),
                null,
                clientTags,
                Map::of,
                Map::of
            )
        );
        assertEquals("Subtopologies cannot be null", exception.getMessage());
    }

    @Test
    public void streamsRebalanceDataShouldNotAcceptNullRackId() {
        final UUID processId = UUID.randomUUID();
        final Optional<StreamsRebalanceData.HostInfo> endpoint = Optional.of(new StreamsRebalanceData.HostInfo("localhost", 9090));
        final Map<String, StreamsRebalanceData.Subtopology> subtopologies = new HashMap<>();
        final Map<String, String> clientTags = Map.of("clientTag1", "clientTagValue1");

        final Exception exception = assertThrows(
            NullPointerException.class,
            () -> new StreamsRebalanceData(
                processId,
                endpoint,
                null,
                subtopologies,
                clientTags,
                Map::of,
                Map::of
            )
        );
        assertEquals("Rack ID cannot be null", exception.getMessage());
    }

    @Test
    public void streamsRebalanceDataShouldNotAcceptNullClientTags() {
        final UUID processId = UUID.randomUUID();
        final Optional<StreamsRebalanceData.HostInfo> endpoint = Optional.of(new StreamsRebalanceData.HostInfo("localhost", 9090));
        final Map<String, StreamsRebalanceData.Subtopology> subtopologies = new HashMap<>();

        final Exception exception = assertThrows(
            NullPointerException.class,
            () -> new StreamsRebalanceData(
                processId,
                endpoint,
                Optional.empty(),
                subtopologies,
                null,
                Map::of,
                Map::of
            )
        );
        assertEquals("Client tags cannot be null", exception.getMessage());
    }

    @Test
    public void streamsRebalanceDataShouldBeConstructedWithEmptyAssignment() {
        final UUID processId = UUID.randomUUID();
        final Optional<StreamsRebalanceData.HostInfo> endpoint = Optional.of(new StreamsRebalanceData.HostInfo("localhost", 9090));
        final Map<String, StreamsRebalanceData.Subtopology> subtopologies = new HashMap<>();
        final Map<String, String> clientTags = Map.of("clientTag1", "clientTagValue1");
        final StreamsRebalanceData streamsRebalanceData = new StreamsRebalanceData(
            processId,
            endpoint,
            Optional.empty(),
            subtopologies,
            clientTags,
            Map::of,
            Map::of
        );

        assertEquals(StreamsRebalanceData.Assignment.EMPTY, streamsRebalanceData.reconciledAssignment());
    }

    @Test
    public void streamsRebalanceDataShouldBeConstructedWithEmptyPartitionsByHost() {
        final UUID processId = UUID.randomUUID();
        final Optional<StreamsRebalanceData.HostInfo> endpoint = Optional.of(new StreamsRebalanceData.HostInfo("localhost", 9090));
        final Map<String, StreamsRebalanceData.Subtopology> subtopologies = new HashMap<>();
        final Map<String, String> clientTags = Map.of("clientTag1", "clientTagValue1");
        final StreamsRebalanceData streamsRebalanceData = new StreamsRebalanceData(
            processId,
            endpoint,
            Optional.empty(),
            subtopologies,
            clientTags,
            Map::of,
            Map::of
        );

        assertTrue(streamsRebalanceData.partitionsByHost().isEmpty());
    }

    @Test
    public void streamsRebalanceDataShouldBeConstructedWithShutDownRequestedSetFalse() {
        final UUID processId = UUID.randomUUID();
        final Optional<StreamsRebalanceData.HostInfo> endpoint = Optional.of(new StreamsRebalanceData.HostInfo("localhost", 9090));
        final Map<String, StreamsRebalanceData.Subtopology> subtopologies = new HashMap<>();
        final Map<String, String> clientTags = Map.of("clientTag1", "clientTagValue1");
        final StreamsRebalanceData streamsRebalanceData = new StreamsRebalanceData(
            processId,
            endpoint,
            Optional.empty(),
            subtopologies,
            clientTags,
            Map::of,
            Map::of
        );

        assertFalse(streamsRebalanceData.shutdownRequested());
    }

    @Test
    public void streamsRebalanceDataShouldBeConstructedWithEmptyStatuses() {
        final UUID processId = UUID.randomUUID();
        final Optional<StreamsRebalanceData.HostInfo> endpoint = Optional.of(new StreamsRebalanceData.HostInfo("localhost", 9090));
        final Map<String, StreamsRebalanceData.Subtopology> subtopologies = Map.of();
        final Map<String, String> clientTags = Map.of("clientTag1", "clientTagValue1");
        final StreamsRebalanceData streamsRebalanceData = new StreamsRebalanceData(
            processId,
            endpoint,
            Optional.empty(),
            subtopologies,
            clientTags,
            Map::of,
            Map::of
        );

        assertTrue(streamsRebalanceData.statuses().isEmpty());
    }

    @Test
    public void streamsRebalanceDataShouldBeConstructedWithHeartbeatIntervalMsSetToMinusOne() {
        final UUID processId = UUID.randomUUID();
        final Optional<StreamsRebalanceData.HostInfo> endpoint = Optional.of(new
                StreamsRebalanceData.HostInfo("localhost", 9090));
        final Map<String, StreamsRebalanceData.Subtopology> subtopologies = Map.of();
        final Map<String, String> clientTags = Map.of("clientTag1",
                "clientTagValue1");
        final StreamsRebalanceData streamsRebalanceData = new StreamsRebalanceData(
            processId,
            endpoint,
            Optional.empty(),
            subtopologies,
            clientTags,
            Map::of,
            Map::of
        );

        assertEquals(-1, streamsRebalanceData.heartbeatIntervalMs());
    }

    @Test
    public void streamsRebalanceDataShouldBeAbleToUpdateHeartbeatIntervalMs() {
        final UUID processId = UUID.randomUUID();
        final Optional<StreamsRebalanceData.HostInfo> endpoint = Optional.of(new
                StreamsRebalanceData.HostInfo("localhost", 9090));
        final Map<String, StreamsRebalanceData.Subtopology> subtopologies = Map.of();
        final Map<String, String> clientTags = Map.of("clientTag1",
                "clientTagValue1");
        final StreamsRebalanceData streamsRebalanceData = new StreamsRebalanceData(
            processId,
            endpoint,
            Optional.empty(),
            subtopologies,
            clientTags,
            Map::of,
            Map::of
        );

        streamsRebalanceData.setHeartbeatIntervalMs(1000);
        assertEquals(1000, streamsRebalanceData.heartbeatIntervalMs());
    }

    @Test
    public void streamsRebalanceDataShouldDefaultAndUpdateTopologyPushFields() {
        final StreamsRebalanceData streamsRebalanceData = new StreamsRebalanceData(
            UUID.randomUUID(),
            Optional.of(new StreamsRebalanceData.HostInfo("localhost", 9090)),
            Optional.empty(),
            Map.of(),
            Map.of("clientTag1", "clientTagValue1"),
            Map::of,
            Map::of
        );

        assertNull(streamsRebalanceData.wireTopologyDescription());
        assertFalse(streamsRebalanceData.topologyPushRequired());

        final StreamsGroupTopologyDescriptionUpdateRequestData.TopologyDescription wire =
                new StreamsGroupTopologyDescriptionUpdateRequestData.TopologyDescription();
        streamsRebalanceData.setWireTopologyDescription(wire);
        streamsRebalanceData.setTopologyPushRequired(true);

        assertSame(wire, streamsRebalanceData.wireTopologyDescription());
        assertTrue(streamsRebalanceData.topologyPushRequired());
    }

}
