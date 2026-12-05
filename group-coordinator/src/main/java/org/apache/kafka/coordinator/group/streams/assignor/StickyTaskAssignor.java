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

import org.apache.kafka.coordinator.group.Utils;
import org.apache.kafka.coordinator.group.api.streams.assignor.GroupAssignment;
import org.apache.kafka.coordinator.group.api.streams.assignor.GroupSpec;
import org.apache.kafka.coordinator.group.api.streams.assignor.MemberAssignment;
import org.apache.kafka.coordinator.group.api.streams.assignor.MemberAssignmentMetadata;
import org.apache.kafka.coordinator.group.api.streams.assignor.MemberAssignmentState;
import org.apache.kafka.coordinator.group.api.streams.assignor.TaskAssignor;
import org.apache.kafka.coordinator.group.api.streams.assignor.TaskAssignorException;
import org.apache.kafka.coordinator.group.api.streams.assignor.TopologyDescriber;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.PriorityQueue;
import java.util.Set;
import java.util.function.Predicate;
import java.util.stream.Collectors;

public class StickyTaskAssignor implements TaskAssignor {

    private static final String STICKY_ASSIGNOR_NAME = "sticky";
    private static final Logger log = LoggerFactory.getLogger(StickyTaskAssignor.class);

    /**
     * Members that currently hold the task as a standby or warm-up rank ahead of members only known to hold state
     * through their reported offsets; within each group, the most caught-up state comes first.
     */
    private static final Comparator<StandbyCandidate> STANDBY_CANDIDATE_ORDER =
        Comparator.comparingInt((StandbyCandidate candidate) -> candidate.isPrevStandby() ? 0 : 1)
            .thenComparing(Comparator.comparingLong(StandbyCandidate::offsetSum).reversed());

    /**
     * Least loaded process first; among equally loaded processes, the one with the fewest stateless active tasks, so
     * that a stateless task fills up a process heavy on stateful ones. Written as one lambda to keep heap operations cheap.
     */
    private static final Comparator<ProcessState> PROCESS_BY_LOAD = (process1, process2) -> {
        final int byLoad = Double.compare(process1.load(), process2.load());
        return byLoad != 0 ? byLoad : Double.compare(process1.statelessActiveLoad(), process2.statelessActiveLoad());
    };

    @Override
    public String name() {
        return STICKY_ASSIGNOR_NAME;
    }

    @Override
    public String toString() {
        return name();
    }

    @Override
    public GroupAssignment assign(final GroupSpec groupSpec, final TopologyDescriber topologyDescriber) throws TaskAssignorException {
        return doAssign(
            initialize(groupSpec, topologyDescriber),
            groupSpec
        );
    }

    private static GroupAssignment doAssign(
        final LocalState localState,
        final GroupSpec groupSpec
    ) {
        // Stateful and stateless active tasks are balanced independently: the stateful ones are placed first, then
        // the stateless ones fill up the remaining active capacity. The stateful pass must run before anything else
        // is assigned, because the stateful quota check reads a member's task count as its stateful active task count.
        // assignActive consumes its list, so the stateful tasks are copied for it and the original goes to assignStandby.
        assignActive(localState, new LinkedList<>(localState.statefulActiveTaskIds), true);
        assignActive(localState, localState.statelessActiveTaskIds, false);

        if (localState.numStandbyReplicas > 0) {
            if (!localState.rackAwareAssignmentTags.isEmpty()) {
                initializeRackAwareState(localState, groupSpec);
            }
            assignStandby(localState, localState.statefulActiveTaskIds);
        }

        return buildGroupAssignment(localState, groupSpec.memberIds());
    }

    private static LocalState initialize(final GroupSpec groupSpec, final TopologyDescriber topologyDescriber) {
        final LocalState localState = new LocalState();
        localState.numStandbyReplicas = groupSpec.configs().numStandbyReplicas();
        localState.rackAwareAssignmentTags = groupSpec.configs().rackAwareAssignmentTags();

        // Helpers for computing stateful active tasks per member, active tasks per member, and tasks per member
        localState.totalStatefulActiveTasks = 0;
        localState.totalActiveTasks = 0;
        localState.totalTasks = 0;
        localState.statefulActiveTaskIds = new LinkedList<>();
        localState.statelessActiveTaskIds = new LinkedList<>();
        for (final String subtopology : topologyDescriber.subtopologies()) {
            final int numberOfPartitions = topologyDescriber.maxNumInputPartitions(subtopology);
            final boolean stateful = topologyDescriber.isStateful(subtopology);
            final LinkedList<TaskId> taskIds = stateful ? localState.statefulActiveTaskIds : localState.statelessActiveTaskIds;
            for (int i = 0; i < numberOfPartitions; i++) {
                taskIds.add(new TaskId(subtopology, i));
            }
            localState.totalTasks += numberOfPartitions;
            localState.totalActiveTasks += numberOfPartitions;
            if (stateful) {
                localState.totalStatefulActiveTasks += numberOfPartitions;
                localState.totalTasks += numberOfPartitions * localState.numStandbyReplicas;
            }
        }
        localState.totalMembersWithStatefulActiveTaskCapacity = groupSpec.memberIds().size();
        localState.totalMembersWithActiveTaskCapacity = groupSpec.memberIds().size();
        localState.totalMembersWithTaskCapacity = groupSpec.memberIds().size();
        localState.statefulActiveTasksPerMember = computeTasksPerMember(localState.totalStatefulActiveTasks, localState.totalMembersWithStatefulActiveTaskCapacity);
        localState.activeTasksPerMember = computeTasksPerMember(localState.totalActiveTasks, localState.totalMembersWithActiveTaskCapacity);
        localState.totalTasksPerMember = computeTasksPerMember(localState.totalTasks, localState.totalMembersWithTaskCapacity);

        localState.processIdToState = Utils.newHashMap(localState.totalMembersWithActiveTaskCapacity);
        localState.activeTaskToPrevMember = Utils.newHashMap(localState.totalActiveTasks);

        // Standby-strength candidates per task, gathered in a single pass over the members and ranked below.
        final Map<TaskId, ArrayList<StandbyCandidate>> standbyCandidates = new HashMap<>();
        for (final String memberId : groupSpec.memberIds()) {
            final MemberAssignmentState memberAssignmentState = groupSpec.memberAssignmentState(memberId);
            final MemberAssignmentMetadata memberMetadata = groupSpec.memberMetadata(memberId);
            final String processId = memberMetadata.processId();
            final Member member = new Member(processId, memberId);

            localState.processIdToState.computeIfAbsent(processId, ProcessState::new)
                .addMember(memberId);

            // prev active tasks
            for (final Map.Entry<String, Set<Integer>> entry : memberAssignmentState.activeTasks().entrySet()) {
                final Set<Integer> partitionNoSet = entry.getValue();
                for (final int partitionNo : partitionNoSet) {
                    localState.activeTaskToPrevMember.put(new TaskId(entry.getKey(), partitionNo), member);
                }
            }

            collectStandbyCandidates(standbyCandidates, memberAssignmentState, member);
        }

        localState.standbyTaskToPrevMember = rankStandbyCandidates(standbyCandidates);
        return localState;
    }

    /** Fills the client tags and active task processes, which only the rack-aware standby assignment reads. */
    private static void initializeRackAwareState(final LocalState localState, final GroupSpec groupSpec) {
        localState.processIdToClientTags = Utils.newHashMap(localState.processIdToState.size());
        localState.activeTaskToProcess = new HashMap<>();

        // Assumes every member of a process reports the same client tags; if not (e.g. old members still
        // in the group with their old tags after an unclean restart), the first member seen wins.
        for (final String memberId : groupSpec.memberIds()) {
            final MemberAssignmentMetadata memberMetadata = groupSpec.memberMetadata(memberId);
            localState.processIdToClientTags.putIfAbsent(memberMetadata.processId(), memberMetadata.clientTags());
        }

        for (final ProcessState process : localState.processIdToState.values()) {
            for (final Set<TaskId> activeTasks : process.assignedActiveTasksByMember().values()) {
                for (final TaskId task : activeTasks) {
                    localState.activeTaskToProcess.put(task, process);
                }
            }
        }
    }

    private static void collectStandbyCandidates(final Map<TaskId, ArrayList<StandbyCandidate>> standbyCandidates,
                                                 final MemberAssignmentState memberAssignmentState,
                                                 final Member member) {
        // prev standby tasks, carrying any reported offset sum so the most caught-up standby ranks first
        for (final Map.Entry<String, Set<Integer>> entry : memberAssignmentState.standbyTasks().entrySet()) {
            final String subtopologyId = entry.getKey();
            final Set<Integer> partitionNoSet = entry.getValue();
            for (final int partitionNo : partitionNoSet) {
                standbyCandidates
                    .computeIfAbsent(new TaskId(subtopologyId, partitionNo), task -> new ArrayList<>())
                    .add(new StandbyCandidate(member, true, reportedOffsetSum(memberAssignmentState, subtopologyId, partitionNo)));
            }
        }

        // prev warm-up tasks: a warm-up task is a member restoring the state of a task whose active task is being
        // migrated to it, so for stickiness it counts as a prev standby -- the member that has already restored the
        // state gets the task, instead of the restore work being thrown away. Its reported offset sum ranks it among
        // the standbys, most caught-up first.
        for (final Map.Entry<String, Set<Integer>> entry : memberAssignmentState.warmupTasks().entrySet()) {
            final String subtopologyId = entry.getKey();
            final Set<Integer> partitionNoSet = entry.getValue();
            for (final int partitionNo : partitionNoSet) {
                standbyCandidates
                    .computeIfAbsent(new TaskId(subtopologyId, partitionNo), task -> new ArrayList<>())
                    .add(new StandbyCandidate(member, true, reportedOffsetSum(memberAssignmentState, subtopologyId, partitionNo)));
            }
        }

        // A member that rejoins after a restart gets a fresh member ID and an empty target assignment, so the maps
        // above cannot capture what it owned before. Offsets reported for tasks with state on local disk make it a
        // weaker standby candidate, so stickiness can still hand those tasks back to the local state.
        for (final Map.Entry<String, Map<Integer, Long>> entry : memberAssignmentState.taskOffsets().entrySet()) {
            final String subtopologyId = entry.getKey();
            for (final Map.Entry<Integer, Long> partitionOffset : entry.getValue().entrySet()) {
                final int partitionNo = partitionOffset.getKey();
                if (isCurrentlyAssignedStandbyOrWarmupTask(memberAssignmentState, subtopologyId, partitionNo)) {
                    continue;
                }
                standbyCandidates
                    .computeIfAbsent(new TaskId(subtopologyId, partitionNo), task -> new ArrayList<>())
                    .add(new StandbyCandidate(member, false, partitionOffset.getValue()));
            }
        }
    }

    private static Map<TaskId, ArrayList<Member>> rankStandbyCandidates(final Map<TaskId, ArrayList<StandbyCandidate>> standbyCandidates) {
        final Map<TaskId, ArrayList<Member>> standbyTaskToPrevMember = Utils.newHashMap(standbyCandidates.size());
        standbyCandidates.forEach((taskId, candidates) -> {
            candidates.sort(STANDBY_CANDIDATE_ORDER);
            final ArrayList<Member> prevMembers = new ArrayList<>(candidates.size());
            for (final StandbyCandidate candidate : candidates) {
                prevMembers.add(candidate.member());
            }
            standbyTaskToPrevMember.put(taskId, prevMembers);
        });
        return standbyTaskToPrevMember;
    }

    /** Falls back to {@code 0} when no offset is reported, the conservative bound implying maximum lag. */
    private static long reportedOffsetSum(final MemberAssignmentState memberAssignmentState,
                                          final String subtopologyId,
                                          final int partitionNo) {
        return memberAssignmentState.taskOffsets()
            .getOrDefault(subtopologyId, Map.of())
            .getOrDefault(partitionNo, 0L);
    }

    private static boolean isCurrentlyAssignedStandbyOrWarmupTask(
        final MemberAssignmentState memberAssignmentState,
        final String subtopologyId,
        final int partitionNo
    ) {
        final Set<Integer> standbyPartitionNoSet = memberAssignmentState.standbyTasks().get(subtopologyId);
        if (standbyPartitionNoSet != null && standbyPartitionNoSet.contains(partitionNo)) {
            return true;
        }
        final Set<Integer> warmupPartitionNoSet = memberAssignmentState.warmupTasks().get(subtopologyId);
        return warmupPartitionNoSet != null && warmupPartitionNoSet.contains(partitionNo);
    }

    private static GroupAssignment buildGroupAssignment(final LocalState localState, final Collection<String> members) {
        final Map<String, MemberAssignment> memberAssignments = new HashMap<>();

        final Map<String, Set<TaskId>> activeTasksAssignments = localState.processIdToState.entrySet().stream()
            .flatMap(entry -> entry.getValue().assignedActiveTasksByMember().entrySet().stream())
            .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue, (set1, set2) -> {
                set1.addAll(set2);
                return set1;
            }));

        final Map<String, Set<TaskId>> standbyTasksAssignments = localState.processIdToState.entrySet().stream()
            .flatMap(entry -> entry.getValue().assignedStandbyTasksByMember().entrySet().stream())
            .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue, (set1, set2) -> {
                set1.addAll(set2);
                return set1;
            }));

        for (final String memberId : members) {
            final Map<String, Set<Integer>> activeTasks = new HashMap<>();
            if (activeTasksAssignments.containsKey(memberId)) {
                activeTasks.putAll(toCompactedTaskIds(activeTasksAssignments.get(memberId)));
            }
            final Map<String, Set<Integer>> standByTasks = new HashMap<>();

            if (standbyTasksAssignments.containsKey(memberId)) {
                standByTasks.putAll(toCompactedTaskIds(standbyTasksAssignments.get(memberId)));
            }
            memberAssignments.put(memberId, new MemberAssignment(activeTasks, standByTasks));
        }

        return new GroupAssignment(memberAssignments);
    }

    private static Map<String, Set<Integer>> toCompactedTaskIds(final Set<TaskId> taskIds) {
        final Map<String, Set<Integer>> ret = new HashMap<>();
        for (final TaskId taskId : taskIds) {
            ret.computeIfAbsent(taskId.subtopologyId(), subtopologyId -> new HashSet<>())
                .add(taskId.partition());
        }
        return ret;
    }

    /**
     * Assigns active tasks that are either all stateful or all stateless, as told by {@code stateful}; a previous
     * owner stays sticky only while it is below the quota of that flavor, so that each flavor spreads evenly on its own.
     * The stateful pass must run before anything else is assigned: it reads a member's task count as its stateful
     * active task count.
     */
    private static void assignActive(final LocalState localState, final LinkedList<TaskId> activeTasks, final boolean stateful) {

        // Assuming our current assignment pairs same partitions (range-based), we want to sort by partition first
        activeTasks.sort(Comparator.comparing(TaskId::partition).thenComparing(TaskId::subtopologyId));

        // 1. re-assigning existing active tasks to clients that previously had the same active tasks
        for (final Iterator<TaskId> it = activeTasks.iterator(); it.hasNext();) {
            final TaskId task = it.next();
            final Member prevMember = localState.activeTaskToPrevMember.get(task);
            if (prevMember != null) {
                final ProcessState processState = localState.processIdToState.get(prevMember.processId);
                if (hasUnfulfilledActiveTaskQuota(localState, processState, prevMember, stateful)) {
                    addActiveTask(localState, processState, prevMember, task, stateful);
                    it.remove();
                }
            }
        }

        // 2. re-assigning tasks to clients that previously have seen the same task (as standby task)
        for (final Iterator<TaskId> it = activeTasks.iterator(); it.hasNext();) {
            final TaskId task = it.next();
            final ArrayList<Member> prevMembers = localState.standbyTaskToPrevMember.get(task);
            final Member prevMember = findPrevMemberWithLeastLoad(localState, prevMembers, Optional.empty(), member -> true);
            if (prevMember != null) {
                final ProcessState processState = localState.processIdToState.get(prevMember.processId);
                if (hasUnfulfilledActiveTaskQuota(localState, processState, prevMember, stateful)) {
                    addActiveTask(localState, processState, prevMember, task, stateful);
                    it.remove();
                }
            }
        }

        // To achieve an initially range-based assignment, sort by subtopology
        activeTasks.sort(Comparator.comparing(TaskId::subtopologyId).thenComparing(TaskId::partition));

        // 3. assign any remaining unassigned tasks
        final PriorityQueue<ProcessState> processByLoad = new PriorityQueue<>(PROCESS_BY_LOAD);
        processByLoad.addAll(localState.processIdToState.values());
        for (final TaskId task: activeTasks) {
            final ProcessState processWithLeastLoad = processByLoad.poll();
            if (processWithLeastLoad == null) {
                throw new TaskAssignorException(String.format("No process available to assign active task %s.", task));
            }
            final int newTaskCount = processWithLeastLoad.addTaskToLeastLoadedMember(task, true, stateful);
            if (newTaskCount != -1) {
                // The stateful active task quota is only checked in steps 1 and 2, so it needs no update here.
                maybeUpdateActiveTasksPerMember(localState, newTaskCount);
                maybeUpdateTotalTasksPerMember(localState, newTaskCount);
            } else {
                throw new TaskAssignorException(String.format("No member available to assign active task %s.", task));
            }
            processByLoad.add(processWithLeastLoad); // Add it back to the queue after updating its state
        }
    }

    /** Assigns an active task to the given member and updates every quota the task counts towards. */
    private static void addActiveTask(
        final LocalState localState,
        final ProcessState processState,
        final Member member,
        final TaskId task,
        final boolean stateful
    ) {
        final int newTaskCount = processState.addTask(member.memberId, task, true, stateful);
        if (stateful) {
            // Nothing else is assigned yet, so the member's task count is its stateful active task count.
            maybeUpdateStatefulActiveTasksPerMember(localState, newTaskCount);
        }
        maybeUpdateActiveTasksPerMember(localState, newTaskCount);
        maybeUpdateTotalTasksPerMember(localState, newTaskCount);
    }

    private static void maybeUpdateStatefulActiveTasksPerMember(final LocalState localState, final int statefulActiveTasksNo) {
        if (statefulActiveTasksNo == localState.statefulActiveTasksPerMember) {
            localState.totalMembersWithStatefulActiveTaskCapacity--;
            localState.totalStatefulActiveTasks -= statefulActiveTasksNo;
            localState.statefulActiveTasksPerMember = computeTasksPerMember(localState.totalStatefulActiveTasks, localState.totalMembersWithStatefulActiveTaskCapacity);
        }
    }

    private static void maybeUpdateActiveTasksPerMember(final LocalState localState, final int activeTasksNo) {
        if (activeTasksNo == localState.activeTasksPerMember) {
            localState.totalMembersWithActiveTaskCapacity--;
            localState.totalActiveTasks -= activeTasksNo;
            localState.activeTasksPerMember = computeTasksPerMember(localState.totalActiveTasks, localState.totalMembersWithActiveTaskCapacity);
        }
    }

    private static void maybeUpdateTotalTasksPerMember(final LocalState localState, final int taskNo) {
        if (taskNo == localState.totalTasksPerMember) {
            localState.totalMembersWithTaskCapacity--;
            localState.totalTasks -= taskNo;
            localState.totalTasksPerMember = computeTasksPerMember(localState.totalTasks, localState.totalMembersWithTaskCapacity);
        }
    }

    private static boolean assignStandbyToMemberWithLeastLoad(
        final LocalState localState,
        final PriorityQueue<ProcessState> queue,
        final TaskId taskId
    ) {
        final ProcessState processWithLeastLoad = queue.poll();
        if (processWithLeastLoad == null) {
            return false;
        }
        boolean found = false;
        if (!processWithLeastLoad.hasTask(taskId)) {
            final int newTaskCount = processWithLeastLoad.addTaskToLeastLoadedMember(taskId, false, true);
            if (newTaskCount != -1) {
                found = true;
                maybeUpdateTotalTasksPerMember(localState, newTaskCount);
            }
        } else if (!queue.isEmpty()) {
            found = assignStandbyToMemberWithLeastLoad(localState, queue, taskId);
        }
        queue.add(processWithLeastLoad); // Add it back to the queue after updating its state
        return found;
    }

    /**
     * Finds the previous member with the least load for a given task.
     *
     * @param localState
     *        The state of the assignment in progress.
     * @param members
     *        The list of previous members owning the task.
     * @param standbyTaskId
     *        The taskId, to check if the previous member already has the task.
     * @param eligible
     *        The condition for a previous member to be eligible to be picked.
     *
     * @return Previous member with the least load that does not have the task and is {@code eligible},
     *         or null if no such member exists.
     */
    private static Member findPrevMemberWithLeastLoad(
        final LocalState localState,
        final ArrayList<Member> members,
        final Optional<TaskId> standbyTaskId,
        final Predicate<Member> eligible
    ) {
        if (members == null || members.isEmpty()) {
            return null;
        }

        Member candidate = null;
        double candidateProcessLoad = Double.MAX_VALUE;
        double candidateMemberLoad = Double.MAX_VALUE;
        for (final Member member : members) {
            final ProcessState processState = localState.processIdToState.get(member.processId);
            // A process that already owns a standby task (either as active or standby) cannot take it again
            if (standbyTaskId.isPresent() && processState.hasTask(standbyTaskId.get())) {
                continue;
            }
            if (!eligible.test(member)) {
                continue;
            }

            final double newProcessLoad = processState.load();
            final double newMemberLoad = processState.memberToTaskCounts().get(member.memberId);
            if (candidate == null || (newProcessLoad < candidateProcessLoad && newMemberLoad < candidateMemberLoad)) {
                candidateProcessLoad = newProcessLoad;
                candidateMemberLoad = newMemberLoad;
                candidate = member;
            }
        }

        return candidate;
    }

    private static boolean hasUnfulfilledActiveTaskQuota(
        final LocalState localState,
        final ProcessState process,
        final Member member,
        final boolean stateful
    ) {
        // During the stateful pass nothing else is assigned yet, so the member's task count is its stateful active task count.
        final int quota = stateful ? localState.statefulActiveTasksPerMember : localState.activeTasksPerMember;
        return process.memberToTaskCounts().get(member.memberId) < quota;
    }

    private static boolean hasUnfulfilledTaskQuota(
        final LocalState localState,
        final ProcessState process,
        final Member member
    ) {
        return process.memberToTaskCounts().get(member.memberId) < localState.totalTasksPerMember;
    }

    /**
     * The previous member to take a standby of {@code task}: the previous active member, else the least-loaded previous
     * standby member, each only while {@code eligible} and below the quota. Null if neither.
     */
    private static Member findPrevMemberForStandby(
        final LocalState localState,
        final TaskId task,
        final Predicate<Member> eligible
    ) {
        // prev active task
        final Member prevActiveMember = localState.activeTaskToPrevMember.get(task);
        if (prevActiveMember != null) {
            final ProcessState prevActiveMemberProcessState = localState.processIdToState.get(prevActiveMember.processId);
            if (eligible.test(prevActiveMember) && !prevActiveMemberProcessState.hasTask(task) && hasUnfulfilledTaskQuota(localState, prevActiveMemberProcessState, prevActiveMember)) {
                return prevActiveMember;
            }
        }

        // prev standby tasks
        final Member prevStandbyMember = findPrevMemberWithLeastLoad(localState, localState.standbyTaskToPrevMember.get(task), Optional.of(task), eligible);
        if (prevStandbyMember != null && hasUnfulfilledTaskQuota(localState, localState.processIdToState.get(prevStandbyMember.processId), prevStandbyMember)) {
            return prevStandbyMember;
        }
        return null;
    }

    /**
     * The previous members to take a rack-aware standby of {@code task}, most preferred first: the previous active
     * member, then the previous standby members in the order {@link #findPrevMemberWithLeastLoad} finds them, each
     * only while below the quota and on a process without the task.
     */
    private static List<Member> prevMembersForRackAwareStandby(final LocalState localState, final TaskId task) {
        final List<Member> prevMembers = new ArrayList<>();
        // prev active task
        final Member prevActiveMember = localState.activeTaskToPrevMember.get(task);
        if (prevActiveMember != null) {
            final ProcessState process = localState.processIdToState.get(prevActiveMember.processId);
            if (!process.hasTask(task) && hasUnfulfilledTaskQuota(localState, process, prevActiveMember)) {
                prevMembers.add(prevActiveMember);
            }
        }

        // prev standby tasks; the quota is checked before they are ordered, so that a full prev member does not hide
        // one with room
        final ArrayList<Member> prevStandbyMembers = localState.standbyTaskToPrevMember.get(task);
        if (prevStandbyMembers != null) {
            final ArrayList<Member> remaining = new ArrayList<>(prevStandbyMembers.size());
            for (final Member prevStandbyMember : prevStandbyMembers) {
                final ProcessState process = localState.processIdToState.get(prevStandbyMember.processId);
                if (!process.hasTask(task) && hasUnfulfilledTaskQuota(localState, process, prevStandbyMember)) {
                    remaining.add(prevStandbyMember);
                }
            }
            // the same choice as for a tag-blind standby, repeated over the members that are left
            while (!remaining.isEmpty()) {
                final Member next = findPrevMemberWithLeastLoad(localState, remaining, Optional.empty(), member -> true);
                prevMembers.add(next);
                remaining.remove(next);
            }
        }
        return prevMembers;
    }

    /**
     * Assigns the standby tasks. Rack diversity ranks above stickiness: when {@code rack.aware.assignment.tags} is
     * set, steps 1 and 2 place every standby that still makes its task more rack-diverse, using stickiness only to
     * break ties among the most diverse processes; steps 3 and 4 are the tag-blind assignment of the rest. Each pair
     * runs its sticky step for all tasks before its least-loaded step, so that a pick that leaves its previous members
     * cannot take the room a later task needs to stay with one of its own. Steps 3 and 4 run after step 2, so a
     * rack-aware pick may still take the room a tag-blind sticky pick needs.
     */
    private static void assignStandby(final LocalState localState, final LinkedList<TaskId> standbyTasks) {
        // Assuming our current assignment is range-based, we want to sort by partition first.
        standbyTasks.sort(Comparator.comparing(TaskId::partition).thenComparing(TaskId::subtopologyId).reversed());

        // 1. and 2. assigning the standby tasks that make their task more rack-diverse
        final Map<TaskId, List<ProcessState>> rackAwareStandbys = localState.rackAwareAssignmentTags.isEmpty()
            ? Map.of()
            : assignRackAwareStandbys(localState, standbyTasks);

        // 3. re-assigning remaining standby tasks to clients that previously had the same task (as active or standby)
        final ArrayList<StandbyToAssign> toLeastLoaded = new ArrayList<>(standbyTasks.size() * localState.numStandbyReplicas);
        for (final TaskId task : standbyTasks) {
            for (int i = rackAwareStandbys.getOrDefault(task, List.of()).size(); i < localState.numStandbyReplicas; i++) {
                final Member prevMember = findPrevMemberForStandby(localState, task, member -> true);
                if (prevMember != null) {
                    int newTaskCount = localState.processIdToState.get(prevMember.processId).addTask(prevMember.memberId, task, false, true);
                    maybeUpdateTotalTasksPerMember(localState, newTaskCount);
                    continue;
                }

                toLeastLoaded.add(new StandbyToAssign(task, localState.numStandbyReplicas - i));
                break;
            }
        }

        // To achieve a range-based assignment, sort by subtopology
        toLeastLoaded.sort(Comparator.<StandbyToAssign, String>comparing(x -> x.taskId.subtopologyId())
            .thenComparing(x -> x.taskId.partition()).reversed());

        // 4. assigning any remaining standby tasks to the least loaded client
        final PriorityQueue<ProcessState> processByLoad = new PriorityQueue<>(Comparator.comparingDouble(ProcessState::load));
        processByLoad.addAll(localState.processIdToState.values());
        for (final StandbyToAssign toAssign : toLeastLoaded) {
            for (int i = 0; i < toAssign.remainingReplicas; i++) {
                if (!assignStandbyToMemberWithLeastLoad(localState, processByLoad, toAssign.taskId)) {
                    log.warn("{} There is not enough available capacity. " +
                            "You should increase the number of threads and/or application instances to maintain the requested number of standby replicas.",
                        errorMessage(localState.numStandbyReplicas, i, toAssign.taskId));
                    break;
                }
            }
        }
    }

    /**
     * Steps 1 and 2 of {@link #assignStandby}: places the standbys that make their task more rack-diverse and returns
     * the processes they went to per task.
     */
    private static Map<TaskId, List<ProcessState>> assignRackAwareStandbys(final LocalState localState, final List<TaskId> standbyTasks) {
        // A process has room while one of its members is below the per-member quota. Loads and room change only when a
        // standby is added below, and each change is reported to the picker.
        final RackAwareStandbyPicker<ProcessState> picker = new RackAwareStandbyPicker<>(
            localState.rackAwareAssignmentTags,
            localState.processIdToState.values(),
            process -> localState.processIdToClientTags.get(process.processId()),
            ProcessState::load,
            process -> hasRoom(localState, process)
        );
        final Map<TaskId, List<ProcessState>> rackAwareStandbys = new HashMap<>();

        // 1. re-assigning standby tasks in a new rack to clients that previously had the same task (as active or standby)
        for (final TaskId task : standbyTasks) {
            final List<ProcessState> standbys = new ArrayList<>();
            rackAwareStandbys.put(task, standbys);
            placeRackAwareStandbys(localState, picker, task, standbys, true);
        }

        // 2. assigning remaining standby tasks in a new rack to the least loaded client
        for (final TaskId task : standbyTasks) {
            placeRackAwareStandbys(localState, picker, task, rackAwareStandbys.get(task), false);
        }
        return rackAwareStandbys;
    }

    /**
     * Places standbys of {@code task} while they make it more rack-diverse and adds their processes to {@code standbys},
     * which holds those placed by an earlier call. Among the candidates of a pick, a standby goes to the previous active
     * member, else the least-loaded previous standby member, each while below the quota, else to the least-loaded
     * candidate. With {@code stickyOnly}, stops at the first standby with no previous member to go to.
     */
    private static void placeRackAwareStandbys(
        final LocalState localState,
        final RackAwareStandbyPicker<ProcessState> picker,
        final TaskId task,
        final List<ProcessState> standbys,
        final boolean stickyOnly
    ) {
        final List<ProcessState> holders = new ArrayList<>(1 + localState.numStandbyReplicas);
        holders.add(localState.activeTaskToProcess.get(task));
        holders.addAll(standbys);

        while (standbys.size() < localState.numStandbyReplicas) {
            // prev active or standby member below the quota on a candidate process, else the least-loaded candidate
            final List<Member> prevMembers = prevMembersForRackAwareStandby(localState, task);
            final List<ProcessState> preferred = new ArrayList<>(prevMembers.size());
            for (final Member prevMember : prevMembers) {
                preferred.add(localState.processIdToState.get(prevMember.processId));
            }
            final ProcessState process = picker.pick(holders, preferred, stickyOnly);
            if (process == null) {
                return;
            }
            final int prevMemberIndex = preferred.indexOf(process);
            final int newTaskCount = prevMemberIndex >= 0
                ? process.addTask(prevMembers.get(prevMemberIndex).memberId, task, false, true)
                : process.addTaskToLeastLoadedMember(task, false, true);

            final int totalTasksPerMember = localState.totalTasksPerMember;
            maybeUpdateTotalTasksPerMember(localState, newTaskCount);
            if (localState.totalTasksPerMember < totalTasksPerMember) {
                // A lower quota can take the room of any process.
                picker.updatedAll();
            } else {
                picker.updated(process);
            }
            standbys.add(process);
            holders.add(process);
        }
    }

    /**
     * Whether one of the members of {@code process} is below the per-member quota on active plus standby tasks, so the
     * process has room for another standby; its least-loaded member is then one of them.
     */
    private static boolean hasRoom(final LocalState localState, final ProcessState process) {
        for (final int taskCount : process.memberToTaskCounts().values()) {
            if (taskCount < localState.totalTasksPerMember) {
                return true;
            }
        }
        return false;
    }

    private static String errorMessage(final int numStandbyReplicas, final int i, final TaskId task) {
        return "Unable to assign " + (numStandbyReplicas - i) +
            " of " + numStandbyReplicas + " standby tasks for task [" + task + "].";
    }

    private static int computeTasksPerMember(final int numberOfTasks, final int numberOfMembers) {
        if (numberOfMembers == 0) {
            return 0;
        }
        int tasksPerMember = numberOfTasks / numberOfMembers;
        if (numberOfTasks % numberOfMembers > 0) {
            tasksPerMember++;
        }
        return tasksPerMember;
    }

    static class StandbyToAssign {
        private final TaskId taskId;
        private final int remainingReplicas;

        public StandbyToAssign(final TaskId taskId, final int remainingReplicas) {
            this.taskId = taskId;
            this.remainingReplicas = remainingReplicas;
        }
    }

    static class Member {
        private final String processId;
        private final String memberId;

        public Member(final String processId, final String memberId) {
            this.processId = processId;
            this.memberId = memberId;
        }
    }

    private record StandbyCandidate(Member member, boolean isPrevStandby, long offsetSum) {
    }

    private static class LocalState {
        // helper data structures:
        Map<TaskId, Member> activeTaskToPrevMember;
        Map<TaskId, ArrayList<Member>> standbyTaskToPrevMember;
        Map<String, ProcessState> processIdToState;
        LinkedList<TaskId> statefulActiveTaskIds;
        LinkedList<TaskId> statelessActiveTaskIds;
        // Only filled for rack-aware standby assignment: the client tags of each process, and the process that owns
        // each active task in this assignment, the sole holder when its standbys are placed.
        Map<String, Map<String, String>> processIdToClientTags;
        Map<TaskId, ProcessState> activeTaskToProcess;

        int numStandbyReplicas;
        List<String> rackAwareAssignmentTags;
        int totalStatefulActiveTasks;
        int totalActiveTasks;
        int totalTasks;
        int totalMembersWithStatefulActiveTaskCapacity;
        int totalMembersWithActiveTaskCapacity;
        int totalMembersWithTaskCapacity;
        int statefulActiveTasksPerMember;
        int activeTasksPerMember;
        int totalTasksPerMember;
    }
}
