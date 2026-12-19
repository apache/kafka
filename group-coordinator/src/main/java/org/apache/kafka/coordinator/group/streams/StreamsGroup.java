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
package org.apache.kafka.coordinator.group.streams;

import org.apache.kafka.common.errors.ApiException;
import org.apache.kafka.common.errors.StaleMemberEpochException;
import org.apache.kafka.common.errors.UnknownMemberIdException;
import org.apache.kafka.common.errors.UnsupportedVersionException;
import org.apache.kafka.common.message.ListGroupsResponseData;
import org.apache.kafka.common.message.StreamsGroupDescribeResponseData;
import org.apache.kafka.common.message.StreamsGroupHeartbeatResponseData;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.requests.JoinGroupRequest;
import org.apache.kafka.common.utils.internals.LogContext;
import org.apache.kafka.coordinator.common.runtime.CoordinatorMetadataImage;
import org.apache.kafka.coordinator.common.runtime.CoordinatorRecord;
import org.apache.kafka.coordinator.common.runtime.CoordinatorTimer;
import org.apache.kafka.coordinator.group.CommitPartitionValidator;
import org.apache.kafka.coordinator.group.Group;
import org.apache.kafka.coordinator.group.GroupCoordinatorConfig;
import org.apache.kafka.coordinator.group.OffsetExpirationCondition;
import org.apache.kafka.coordinator.group.OffsetExpirationConditionImpl;
import org.apache.kafka.coordinator.group.TargetAssignmentMetadata;
import org.apache.kafka.coordinator.group.Utils;
import org.apache.kafka.coordinator.group.generated.StreamsGroupTopologyValue;
import org.apache.kafka.coordinator.group.streams.assignor.AssignmentConfigsImpl;
import org.apache.kafka.coordinator.group.streams.topics.ConfiguredTopology;
import org.apache.kafka.coordinator.group.streams.topics.EndpointToPartitionsManager;
import org.apache.kafka.timeline.SnapshotRegistry;
import org.apache.kafka.timeline.TimelineHashMap;
import org.apache.kafka.timeline.TimelineHashSet;
import org.apache.kafka.timeline.TimelineInteger;
import org.apache.kafka.timeline.TimelineLong;
import org.apache.kafka.timeline.TimelineObject;

import org.slf4j.Logger;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

import static org.apache.kafka.coordinator.group.streams.StreamsGroup.StreamsGroupState.ASSIGNING;
import static org.apache.kafka.coordinator.group.streams.StreamsGroup.StreamsGroupState.DEAD;
import static org.apache.kafka.coordinator.group.streams.StreamsGroup.StreamsGroupState.EMPTY;
import static org.apache.kafka.coordinator.group.streams.StreamsGroup.StreamsGroupState.NOT_READY;
import static org.apache.kafka.coordinator.group.streams.StreamsGroup.StreamsGroupState.RECONCILING;
import static org.apache.kafka.coordinator.group.streams.StreamsGroup.StreamsGroupState.STABLE;

/**
 * A Streams Group. All the metadata in this class are backed by records in the __consumer_offsets partitions.
 */
public class StreamsGroup implements Group {

    /**
     * The protocol type for streams groups. There is only one protocol type, "streams".
     */
    private static final String PROTOCOL_TYPE = "streams";

    /** Stored topology epoch meaning the plugin holds no topology for this group. */
    public static final int STORED_TOPOLOGY_EPOCH_NONE = -1;
    /**
     * Stored topology epoch meaning we don't know whether the plugin holds a topology. It is
     * written before any plugin call that changes the group's topology, and it stays if that
     * call fails or the broker crashes. The group is then treated both ways:
     * <ul>
     *   <li>like {@link #STORED_TOPOLOGY_EPOCH_NONE}: the heartbeat asks the client to send its
     *       topology again (TopologyDescriptionRequired=true).</li>
     *   <li>like a real epoch: the plugin entry can still be deleted.</li>
     * </ul>
     */
    public static final int STORED_TOPOLOGY_EPOCH_UNCERTAIN = -2;

    /**
     * @return true if {@code storedEpoch} is a real topology epoch ({@code >= 0}), meaning the
     *         plugin holds exactly that topology. All sentinel values, such as
     *         {@link #STORED_TOPOLOGY_EPOCH_NONE} and {@link #STORED_TOPOLOGY_EPOCH_UNCERTAIN},
     *         are negative.
     */
    public static boolean isReliablyStoredTopologyEpoch(int storedEpoch) {
        return storedEpoch >= 0;
    }

    public enum StreamsGroupState {
        EMPTY("Empty"),
        NOT_READY("NotReady"),
        ASSIGNING("Assigning"),
        RECONCILING("Reconciling"),
        STABLE("Stable"),
        DEAD("Dead");

        private final String name;

        private final String lowerCaseName;

        StreamsGroupState(String name) {
            this.name = name;
            if (Objects.equals(name, "NotReady")) {
                this.lowerCaseName = "not_ready";
            } else {
                this.lowerCaseName = name.toLowerCase(Locale.ROOT);
            }
        }

        @Override
        public String toString() {
            return name;
        }

        public String toLowerCaseString() {
            return lowerCaseName;
        }
    }

    public static class DeadlineAndEpoch {

        static final DeadlineAndEpoch EMPTY = new DeadlineAndEpoch(0L, 0);

        public final long deadlineMs;
        public final int epoch;

        DeadlineAndEpoch(long deadlineMs, int epoch) {
            this.deadlineMs = deadlineMs;
            this.epoch = epoch;
        }
    }

    private final Logger log;

    /**
     * The snapshot registry.
     */
    private final SnapshotRegistry snapshotRegistry;

    /**
     * The group ID.
     */
    private final String groupId;

    /**
     * The group state.
     */
    private final TimelineObject<StreamsGroupState> state;

    /**
     * The group epoch. The epoch is incremented whenever the topology, topic metadata or the set of members changes and it will trigger
     * the computation of a new assignment for the group.
     */
    private final TimelineInteger groupEpoch;

    /**
     * The group members.
     */
    private final TimelineHashMap<String, StreamsGroupMember> members;

    /**
     * The number of stable members at each member epoch.
     */
    private final TimelineHashMap<Integer, Integer> numStableMembersByEpoch;

    /**
     * The IDs of the members who reached their target assignment.
     */
    private final TimelineHashSet<String> membersOnTargetAssignment;

    /**
     * The static group members.
     */
    private final TimelineHashMap<String, String> staticMembers;

    /**
     * The topology epoch for which the subscribed topics identified by metadataHash are validated.
     */
    private final TimelineInteger validatedTopologyEpoch;

    /**
     * The topology the group's plugin entry holds, as recorded by the broker (KIP-1331):
     * <ul>
     *   <li>{@code >= 0}: the plugin holds this topology epoch.</li>
     *   <li>{@link #STORED_TOPOLOGY_EPOCH_NONE}: the plugin holds no topology.</li>
     *   <li>{@link #STORED_TOPOLOGY_EPOCH_UNCERTAIN}: unknown, because a plugin operation may not have completed.</li>
     * </ul>
     * This value decides whether the heartbeat sets TopologyDescriptionRequired=true, and
     * whether the plugin entry can be deleted.
     */
    private final TimelineInteger storedDescriptionTopologyEpoch;

    /**
     * The topology epoch for which the topology description plugin most recently returned a permanent failure
     * (KIP-1331). -1 if none. Used to suppress re-soliciting a push at the same epoch.
     */
    private final TimelineInteger failedDescriptionTopologyEpoch;

    /**
     * The metadata hash which is computed based on all the subscribed topics.
     */
    protected final TimelineLong metadataHash;

    /**
     * The target assignment metadata.
     */
    private final TimelineObject<TargetAssignmentMetadata> targetAssignmentMetadata;

    /**
     * The target assignment per member ID.
     */
    private final TimelineHashMap<String, TasksTuple> targetAssignment;

    /**
     * These maps map each active/standby/warmup task to the process ID(s) of their current owner.
     * The mapping is of the form <code>subtopology -> partition -> memberId</code>.
     * When a member revokes a partition, it removes its process ID from this map.
     * When a member gets a partition, it adds its process ID to this map.
     */
    private final TimelineHashMap<String, TimelineHashMap<Integer, String>> currentActiveTaskToProcessId;
    private final TimelineHashMap<String, TimelineHashMap<Integer, Set<String>>> currentStandbyTaskToProcessIds;
    private final TimelineHashMap<String, TimelineHashMap<Integer, Set<String>>> currentWarmupTaskToProcessIds;

    /**
     * The latest per-task changelog offsets and end-offsets reported by each member, keyed by member ID.
     * This is transient telemetry that the assignor uses to estimate task lag for warm-up promotion. Per KIP-1071
     * it is not persisted to the {@code __consumer_offsets} topic; it is held in memory and re-reported by members
     * on the task-offset interval (and is therefore lost on coordinator failover until re-reported).
     */
    private final Map<String, MemberTaskOffsets> taskOffsets = new HashMap<>();

    /**
     * The version of the latest streams group heartbeat of each member, keyed by member ID. A member that is missing
     * has not heartbeated since the coordinator loaded the group. Like {@link #taskOffsets}, it is transient: written
     * in the heartbeat path, dropped when the member is removed and lost on coordinator failover. It is not persisted,
     * so that it can never outlive the client that sent it.
     */
    private final Map<String, Integer> heartbeatVersions = new HashMap<>();

    /**
     * The assignment epoch of the group when the coordinator loaded it, or -1 if the group was created after the load.
     * The intermediate assignments of this epoch and of earlier ones were derived by a previous coordinator and are lost.
     * Members may already have reconciled to such an epoch, and a member that has is not asked to release any task
     * until the next epoch. So when the coordinator derives the intermediate assignment of such an epoch again, it must
     * not move an active task from one member to another.
     */
    private int assignmentEpochAtLoad = -1;

    /**
     * The intermediate assignment the members are reconciled toward, as derived by the {@link AssignmentRefiner} from
     * the target assignment, together with the assignment epoch and the {@link RefinerInputs} it was derived for. Like
     * {@link #taskOffsets}, this is held in memory only and never persisted; it is derived again from the persisted
     * assignments after a coordinator failover.
     * <p>
     * Every refinement step is an assignment epoch of its own, so the intermediate assignment is derived once per
     * epoch, when that epoch is minted, and stays fixed while the members reconcile toward it. It is therefore cached
     * together with the epoch it belongs to, and a cached value from another epoch is never used.
     * <p>
     * Unlike {@link #taskOffsets} it is kept in a timeline container, because it is derived from state that a failed
     * write rolls back. Rolling back restores an earlier assignment epoch, which the next epoch to be minted then
     * reuses -- with a target assignment that may differ from the one this was derived from. Left outside the rollback,
     * the cache would be hit for that epoch and reconcile the members toward an intermediate assignment of an
     * assignment that no longer exists. The epoch, the refiner inputs and the assignment share one container so that
     * a rollback can never restore one without the others.
     */
    private final TimelineObject<RefinedAssignment> refinedAssignment;

    /**
     * An intermediate assignment together with the assignment epoch and the refiner inputs it was derived for.
     *
     * @param assignmentEpoch       The assignment epoch, or {@code -1} if nothing was derived yet.
     * @param inputs                The refiner inputs the intermediate assignment was derived from.
     * @param matchesAssignedTasks  Whether the intermediate assignment is known to match the assigned tasks of every
     *                              member.
     * @param assignment            The intermediate assignment keyed by member ID, empty if {@code isTargetAssignment}.
     * @param isTargetAssignment    Whether the intermediate assignment is the target assignment of the epoch.
     */
    private record RefinedAssignment(
        int assignmentEpoch,
        RefinerInputs inputs,
        boolean matchesAssignedTasks,
        Map<String, TasksTuple> assignment,
        boolean isTargetAssignment
    ) {
        private static final RefinedAssignment NONE = new RefinedAssignment(
            -1,
            new RefinerInputs(-1L, false, -1, -1L),
            false,
            Map.of(),
            false
        );
    }

    /**
     * The number of changes to the inputs of the {@link AssignmentRefiner} that the group holds: the members, the
     * target assignment, the configured topology, the task offsets and the heartbeat versions. A change to the
     * task offsets counts only if it can change the intermediate assignment.
     * <p>
     * Unlike {@link #refinedAssignment} it is not kept in a timeline container. The task offsets and the heartbeat
     * versions are not rolled back when a write fails, so a number that was rolled back could match an intermediate
     * assignment that was derived before they changed.
     */
    private long refinerInputsVersion = 0L;

    /**
     * Identifies the inputs from which the {@link AssignmentRefiner} derives an intermediate assignment.
     *
     * @param version               The number of changes to the members, the target assignment, the configured
     *                              topology, the task offsets and the heartbeat versions.
     * @param keepActiveTasks       Whether every active task has to stay with the member that holds it.
     * @param numWarmupReplicas     The group's {@code num.warmup.replicas}.
     * @param acceptableRecoveryLag The group's {@code acceptable.recovery.lag}.
     */
    public record RefinerInputs(
        long version,
        boolean keepActiveTasks,
        int numWarmupReplicas,
        long acceptableRecoveryLag
    ) {

        /**
         * Returns these refiner inputs with the given value for {@code keepActiveTasks}.
         */
        public RefinerInputs withKeepActiveTasks(boolean keepActiveTasks) {
            return new RefinerInputs(version, keepActiveTasks, numWarmupReplicas, acceptableRecoveryLag);
        }
    }

    /**
     * The Streams topology.
     */
    private final TimelineObject<Optional<StreamsTopology>> topology;

    /**
     * The configured topology including resolved regular expressions.
     */
    private final TimelineObject<Optional<ConfiguredTopology>> configuredTopology;

    /**
     * The last used assignment configurations for this streams group, or {@link AssignmentConfigsImpl#DEFAULT} if the
     * group metadata record has none.
     * This is used to determine when assignment configuration changes should trigger a rebalance.
     */
    private final TimelineObject<AssignmentConfigsImpl> lastAssignmentConfigs;

    /**
     * The metadata refresh deadline. It consists of a timestamp in milliseconds together with the group epoch at the time of setting it.
     * The metadata refresh time is considered as a soft state (read that it is not stored in a timeline data structure). It is like this
     * because it is not persisted to the log. The group epoch is here to ensure that the metadata refresh deadline is invalidated if the
     * group epoch does not correspond to the current group epoch. This can happen if the metadata refresh deadline is updated after having
     * refreshed the metadata but the write operation failed. In this case, the time is not automatically rolled back.
     */
    private DeadlineAndEpoch metadataRefreshDeadline = DeadlineAndEpoch.EMPTY;

    /**
     * Keeps a member ID that requested a shutdown for this group.
     * This has no direct effect inside the group coordinator, but is propagated to old and new members of the group.
     * It is cleared once the group is empty.
     * This is not persisted in the log, as the shutdown request is best-effort.
     */
    private Optional<String> shutdownRequestMemberId = Optional.empty();

    /**
     * The current epoch for endpoint information, this is used to determine when to send
     * updated endpoint information to members of the group.
     */
    private int endpointInformationEpoch = 0;

    /**
     * Cache for endpoint-to-partitions mappings, keyed by member ID.
     * Entries are explicitly invalidated when a member's tasks change, the member is removed,
     * or the topology changes.
     */
    private final Map<String, StreamsGroupHeartbeatResponseData.EndpointToPartitions> endpointToPartitionsCache = new HashMap<>();

    public StreamsGroup(
        LogContext logContext,
        SnapshotRegistry snapshotRegistry,
        String groupId
    ) {
        this.log = logContext.logger(StreamsGroup.class);
        this.snapshotRegistry = Objects.requireNonNull(snapshotRegistry);
        this.groupId = Objects.requireNonNull(groupId);
        this.state = new TimelineObject<>(snapshotRegistry, EMPTY);
        this.groupEpoch = new TimelineInteger(snapshotRegistry);
        this.groupEpoch.set(1);
        this.members = new TimelineHashMap<>(snapshotRegistry, 0);
        this.numStableMembersByEpoch = new TimelineHashMap<>(snapshotRegistry, 0);
        this.membersOnTargetAssignment = new TimelineHashSet<>(snapshotRegistry, 0);
        this.staticMembers = new TimelineHashMap<>(snapshotRegistry, 0);
        this.validatedTopologyEpoch = new TimelineInteger(snapshotRegistry);
        // Match the schema default (-1) so a freshly-created in-memory group is indistinguishable
        // from a replayed one; otherwise the heartbeat's `validatedTopologyEpoch !=
        // group.validatedTopologyEpoch()` comparison reads 0 here vs. -1 after replay.
        this.validatedTopologyEpoch.set(-1);
        this.storedDescriptionTopologyEpoch = new TimelineInteger(snapshotRegistry);
        this.storedDescriptionTopologyEpoch.set(STORED_TOPOLOGY_EPOCH_NONE);
        this.failedDescriptionTopologyEpoch = new TimelineInteger(snapshotRegistry);
        this.failedDescriptionTopologyEpoch.set(-1);
        this.metadataHash = new TimelineLong(snapshotRegistry);
        this.targetAssignmentMetadata = new TimelineObject<>(snapshotRegistry, TargetAssignmentMetadata.INITIAL);
        this.targetAssignment = new TimelineHashMap<>(snapshotRegistry, 0);
        this.currentActiveTaskToProcessId = new TimelineHashMap<>(snapshotRegistry, 0);
        this.currentStandbyTaskToProcessIds = new TimelineHashMap<>(snapshotRegistry, 0);
        this.currentWarmupTaskToProcessIds = new TimelineHashMap<>(snapshotRegistry, 0);
        this.refinedAssignment = new TimelineObject<>(snapshotRegistry, RefinedAssignment.NONE);
        this.topology = new TimelineObject<>(snapshotRegistry, Optional.empty());
        this.configuredTopology = new TimelineObject<>(snapshotRegistry, Optional.empty());
        this.lastAssignmentConfigs = new TimelineObject<>(snapshotRegistry, AssignmentConfigsImpl.DEFAULT);
    }

    /**
     * @return The group type (Streams).
     */
    @Override
    public GroupType type() {
        return GroupType.STREAMS;
    }

    /**
     * @return The current state as a String.
     */
    @Override
    public String stateAsString() {
        return state.get().toString();
    }

    /**
     * @return The current state as a String with given committedOffset.
     */
    @Override
    public String stateAsString(long committedOffset) {
        return state.get(committedOffset).toString();
    }

    /**
     * @return the group formatted as a list group response based on the committed offset.
     */
    @Override
    public ListGroupsResponseData.ListedGroup asListedGroup(long committedOffset) {
        return new ListGroupsResponseData.ListedGroup()
            .setGroupId(groupId)
            .setProtocolType(PROTOCOL_TYPE)
            .setGroupState(state.get(committedOffset).toString())
            .setGroupType(type().toString());
    }

    public Optional<ConfiguredTopology> configuredTopology() {
        return configuredTopology.get();
    }

    public Optional<StreamsTopology> topology() {
        return topology.get();
    }

    public void setTopology(StreamsTopology topology) {
        this.topology.set(Optional.ofNullable(topology));
        maybeUpdateGroupState();
    }

    public void setConfiguredTopology(ConfiguredTopology configuredTopology) {
        this.configuredTopology.set(Optional.ofNullable(configuredTopology));
        // Clear endpoint cache since subtopology source topics may have changed
        endpointToPartitionsCache.clear();
        refinerInputsVersion++;
    }

    /**
     * @return The group ID.
     */
    @Override
    public String groupId() {
        return groupId;
    }

    /**
     * @return The current state.
     */
    public StreamsGroupState state() {
        return state.get();
    }

    /**
     * @return The group epoch.
     */
    public int groupEpoch() {
        return groupEpoch.get();
    }

    /**
     * Sets the group epoch.
     *
     * @param groupEpoch The new group epoch.
     */
    public void setGroupEpoch(int groupEpoch) {
        this.groupEpoch.set(groupEpoch);
        maybeUpdateGroupState();
    }

    /**
     * @return The target assignment epoch.
     */
    public int assignmentEpoch() {
        return targetAssignmentMetadata.get().assignmentEpoch();
    }

    /**
     * @return The time at which the target assignment calculation finished.
     */
    public long assignmentTimestamp() {
        return targetAssignmentMetadata.get().assignmentTimestamp();
    }

    /**
     * Sets the assignment metadata.
     *
     * @param targetAssignmentEpoch The new assignment epoch.
     * @param targetAssignmentTimestamp The time at which the assignment calculation finished.
     */
    public void setTargetAssignmentMetadata(int targetAssignmentEpoch, long targetAssignmentTimestamp) {
        this.targetAssignmentMetadata.set(new TargetAssignmentMetadata(targetAssignmentEpoch, targetAssignmentTimestamp));
        maybeUpdateGroupState();
    }

    /**
     * Get member ID of a static member that matches the given group instance ID.
     *
     * @param groupInstanceId The group instance ID.
     * @return The member ID corresponding to the given instance ID or null if it does not exist
     */
    public String staticMemberId(String groupInstanceId) {
        return staticMembers.get(groupInstanceId);
    }

    /**
     * Gets a new member or throws an exception, if the member does not exist.
     *
     * @param memberId The member ID.
     * @throws UnknownMemberIdException If the member is not found.
     * @return A StreamsGroupMember.
     */
    public StreamsGroupMember getMemberOrThrow(
        String memberId
    ) throws UnknownMemberIdException {
        StreamsGroupMember member = members.get(memberId);
        if (member != null) {
            return member;
        }

        throw new UnknownMemberIdException(
            String.format("Member %s is not a member of group %s.", memberId, groupId)
        );
    }

    /**
     * Gets a member at the snapshot identified by {@code committedOffset} or throws if not present.
     *
     * @param memberId        The member ID.
     * @param committedOffset A committed offset corresponding to the desired snapshot.
     * @throws UnknownMemberIdException If the member is not found at the given snapshot.
     * @return A StreamsGroupMember.
     */
    public StreamsGroupMember getMemberOrThrow(
        String memberId,
        long committedOffset
    ) throws UnknownMemberIdException {
        StreamsGroupMember member = members.get(memberId, committedOffset);
        if (member != null) {
            return member;
        }

        throw new UnknownMemberIdException(
            String.format("Member %s is not a member of group %s.", memberId, groupId)
        );
    }

    /**
     * Gets or creates a new member, but keeping its fields uninitialized. This is used on the replay-path.
     * The member is not added to the group, adding a member is done via the
     * {@link StreamsGroup#updateMember(StreamsGroupMember)} method.
     *
     * @param memberId          The member ID.
     * @return A StreamsGroupMember.
     */
    public StreamsGroupMember getOrCreateUninitializedMember(
        String memberId
    ) throws UnknownMemberIdException {
        StreamsGroupMember member = members.get(memberId);
        if (member != null) {
            return member;
        }

        return new StreamsGroupMember.Builder(memberId).build();
    }

    /**
     * Gets or creates a new member, setting default values on the fields. This is used on the replay-path.
     * The member is not added to the group, adding a member is done via the
     * {@link StreamsGroup#updateMember(StreamsGroupMember)} method.
     *
     * @param memberId          The member ID.
     * @return A StreamsGroupMember.
     */
    public StreamsGroupMember getOrCreateDefaultMember(
        String memberId
    ) throws UnknownMemberIdException {
        StreamsGroupMember member = members.get(memberId);
        if (member != null) {
            return member;
        }

        return StreamsGroupMember.Builder.withDefaults(memberId).build();
    }

    /**
     * Gets a static member.
     *
     * @param instanceId The group instance ID.
     * @return The member corresponding to the given instance ID or null if it does not exist
     */
    public StreamsGroupMember staticMember(String instanceId) {
        String existingMemberId = staticMemberId(instanceId);
        return existingMemberId == null ? null : getMemberOrThrow(existingMemberId);
    }

    /**
     * Adds or updates the member.
     *
     * @param newMember The new member state.
     */
    public void updateMember(StreamsGroupMember newMember) {
        if (newMember == null) {
            throw new IllegalArgumentException("newMember cannot be null.");
        }
        StreamsGroupMember oldMember = members.put(newMember.memberId(), newMember);
        maybeUpdateTaskProcessId(oldMember, newMember);
        updateStaticMember(oldMember, newMember);
        maybeUpdateNumStableMembers(oldMember, newMember);
        if (oldMember == null || oldMember.assignedTasks() != newMember.assignedTasks()) {
            updateMembersOnTargetAssignment(newMember, targetAssignment.get(newMember.memberId()));
        }
        maybeUpdateGroupState();
        endpointToPartitionsCache.remove(newMember.memberId());
        refinerInputsVersion++;
    }

    /**
     * Updates the member ID stored against the instance ID if the member is a static member.
     *
     * @param oldMember The old member state.
     * @param newMember The new member state.
     */
    private void updateStaticMember(StreamsGroupMember oldMember, StreamsGroupMember newMember) {
        if (oldMember != null && oldMember.instanceId() != null &&
            oldMember.instanceId().isPresent()) {
            staticMembers.remove(oldMember.instanceId().get());
        }
        if (newMember.instanceId() != null && newMember.instanceId().isPresent()) {
            staticMembers.put(newMember.instanceId().get(), newMember.memberId());
        }
    }

    /**
     * Remove the member from the group.
     *
     * @param memberId The member ID to remove.
     */
    public void removeMember(String memberId) {
        StreamsGroupMember oldMember = members.remove(memberId);
        membersOnTargetAssignment.remove(memberId);

        // Compaction can remove the target assignment tombstone of the member and keep its member
        // metadata tombstone, so the member metadata tombstone is treated as authoritative and
        // the member's target assignment is removed with the member.
        removeTargetAssignment(memberId);

        // A member that rejoins with the same member ID within the assignment epoch is a new member, so it must not get
        // the intermediate assignment derived for the removed one.
        removeFromRefinedAssignment(memberId);

        maybeRemoveTaskProcessId(oldMember);
        removeStaticMember(oldMember);
        maybeUpdateNumStableMembers(oldMember, null);
        maybeUpdateGroupState();
        endpointToPartitionsCache.remove(memberId);
        taskOffsets.remove(memberId);
        heartbeatVersions.remove(memberId);
        refinerInputsVersion++;
    }

    /**
     * Updates the latest per-task changelog offsets reported by a member. These are transient and not persisted.
     *
     * @param memberId           The member ID.
     * @param memberOffsets      The reported task offsets and end-offsets.
     * @param affectsRefinement  Whether the reported task offsets can change the intermediate assignment that the
     *                           {@link AssignmentRefiner} derives.
     */
    public void updateTaskOffsets(String memberId, MemberTaskOffsets memberOffsets, boolean affectsRefinement) {
        taskOffsets.put(memberId, memberOffsets);
        if (affectsRefinement) {
            refinerInputsVersion++;
        }
    }

    /**
     * Records the version of the latest streams group heartbeat of a member.
     */
    public void updateHeartbeatVersion(String memberId, int heartbeatVersion) {
        final Integer previousHeartbeatVersion = heartbeatVersions.put(memberId, heartbeatVersion);
        if (previousHeartbeatVersion == null || previousHeartbeatVersion != heartbeatVersion) {
            refinerInputsVersion++;
        }
    }

    /**
     * Records the current assignment epoch as the one at which the coordinator loaded the group.
     */
    public void recordAssignmentEpochAtLoad() {
        assignmentEpochAtLoad = assignmentEpoch();
    }

    /**
     * @return Whether the intermediate assignment of the given assignment epoch was derived by a previous coordinator,
     *         which is the case for any epoch up to the one at which the coordinator loaded the group.
     */
    public boolean isAssignmentEpochFromBeforeLoad(int assignmentEpoch) {
        return assignmentEpoch <= assignmentEpochAtLoad;
    }

    /**
     * @return An immutable view of the latest heartbeat version of each member, keyed by member ID.
     */
    public Map<String, Integer> heartbeatVersions() {
        return Collections.unmodifiableMap(heartbeatVersions);
    }

    /**
     * @return The latest per-task changelog offsets reported by the given member, or
     *         {@link MemberTaskOffsets#EMPTY} if the member has not reported any.
     */
    public MemberTaskOffsets taskOffsets(String memberId) {
        return taskOffsets.getOrDefault(memberId, MemberTaskOffsets.EMPTY);
    }

    /**
     * @return An immutable map of the latest per-task changelog offsets reported by each member, keyed by member ID.
     */
    public Map<String, MemberTaskOffsets> taskOffsets() {
        return Collections.unmodifiableMap(taskOffsets);
    }

    /**
     * Returns the intermediate assignment that was derived for the given assignment epoch, if any. A value derived for
     * an earlier epoch is not returned: the intermediate assignment of an epoch is fixed, but a new epoch means a new
     * refinement step, which has to be derived anew. If the intermediate assignment of that epoch is the target
     * assignment, the given target assignment is returned, which may include changes whose records are not replayed
     * yet, such as a static member replacing another.
     *
     * @param assignmentEpoch  The assignment epoch to return the intermediate assignment for.
     * @param targetAssignment All members' target assignments of that epoch.
     *
     * @return The intermediate assignment keyed by member ID, or {@code null} if it was not derived for that epoch.
     */
    public Map<String, TasksTuple> refinedAssignment(int assignmentEpoch, Map<String, TasksTuple> targetAssignment) {
        final RefinedAssignment cached = refinedAssignment.get();
        if (cached.assignmentEpoch() != assignmentEpoch) {
            return null;
        }
        return cached.isTargetAssignment() ? targetAssignment : cached.assignment();
    }

    /**
     * Returns the cached intermediate assignment if it was derived for the given assignment epoch from the given
     * refiner inputs and was cached as matching the assigned tasks of every member. If that intermediate assignment is
     * the target assignment, the given target assignment is returned.
     *
     * @param assignmentEpoch  The assignment epoch to return the intermediate assignment for.
     * @param inputs           The current refiner inputs.
     * @param targetAssignment All members' target assignments of that epoch.
     *
     * @return The intermediate assignment keyed by member ID, or {@code null} if the cached intermediate assignment
     *         does not meet these conditions.
     */
    public Map<String, TasksTuple> refinedAssignmentIfInputsUnchanged(
        int assignmentEpoch,
        RefinerInputs inputs,
        Map<String, TasksTuple> targetAssignment
    ) {
        final RefinedAssignment cached = refinedAssignment.get();
        if (cached.assignmentEpoch() == assignmentEpoch
            && cached.inputs().equals(inputs)
            && cached.matchesAssignedTasks()) {
            return cached.isTargetAssignment() ? targetAssignment : cached.assignment();
        }
        return null;
    }

    /**
     * Returns the current refiner inputs of the group, with {@code keepActiveTasks} set to {@code false}.
     *
     * @param numWarmupReplicas     The group's {@code num.warmup.replicas}.
     * @param acceptableRecoveryLag The group's {@code acceptable.recovery.lag}.
     */
    public RefinerInputs refinerInputs(int numWarmupReplicas, long acceptableRecoveryLag) {
        return new RefinerInputs(refinerInputsVersion, false, numWarmupReplicas, acceptableRecoveryLag);
    }

    /**
     * Caches the intermediate assignment derived for the given assignment epoch from the given refiner inputs. This
     * is transient state, so only the heartbeat path sets it; replaying records only removes the entry of a removed
     * member, see {@link #removeMember}.
     * <p>
     * The given map is copied, so that the cached assignment is genuinely fixed for its epoch rather than tracking
     * whatever the caller hands over. An intermediate assignment that is the target assignment itself is cached with
     * {@link #setRefinedAssignmentToTargetAssignment} instead, which does not copy it. Only the map itself is copied --
     * a {@link TasksTuple} already owns its task sets, so there is nothing else that could change underneath.
     *
     * @param assignmentEpoch       The assignment epoch the intermediate assignment was derived for.
     * @param inputs                The refiner inputs the intermediate assignment was derived from.
     * @param matchesAssignedTasks  Whether the intermediate assignment is known to match the assigned tasks of every
     *                              member.
     * @param refinedAssignment     The intermediate assignment keyed by member ID.
     */
    public void setRefinedAssignment(
        int assignmentEpoch,
        RefinerInputs inputs,
        boolean matchesAssignedTasks,
        Map<String, TasksTuple> refinedAssignment
    ) {
        this.refinedAssignment.set(new RefinedAssignment(
            assignmentEpoch,
            Objects.requireNonNull(inputs),
            matchesAssignedTasks,
            Map.copyOf(Objects.requireNonNull(refinedAssignment)),
            false
        ));
    }

    /**
     * Caches that the intermediate assignment of the given assignment epoch is its target assignment, without copying
     * the target assignment. This is transient state; it must be set from the heartbeat path only, never while
     * replaying records.
     * <p>
     * Within an assignment epoch, the target assignment only changes when a static member replaces another, which
     * relabels the replaced member's target assignment the same way {@link #relabelRefinedAssignment} relabels a cached
     * copy, and when a member is removed, which {@link #removeMember} removes from the target assignment and from a
     * cached copy alike. A member that rejoins with the removed member's ID within the epoch therefore gets an empty
     * intermediate assignment either way.
     *
     * @param assignmentEpoch       The assignment epoch whose intermediate assignment is its target assignment.
     * @param inputs                The refiner inputs the intermediate assignment was derived from.
     * @param matchesAssignedTasks  Whether the intermediate assignment is known to match the assigned tasks of every
     *                              member.
     */
    public void setRefinedAssignmentToTargetAssignment(
        int assignmentEpoch,
        RefinerInputs inputs,
        boolean matchesAssignedTasks
    ) {
        final RefinedAssignment cached = refinedAssignment.get();
        if (cached.isTargetAssignment()
            && cached.assignmentEpoch() == assignmentEpoch
            && cached.inputs().equals(inputs)
            && cached.matchesAssignedTasks() == matchesAssignedTasks) {
            return;
        }
        this.refinedAssignment.set(new RefinedAssignment(
            assignmentEpoch,
            Objects.requireNonNull(inputs),
            matchesAssignedTasks,
            Map.of(),
            true
        ));
    }

    /**
     * Re-keys the cached intermediate assignment from an old to a new member ID.
     * <p>
     * Replacing a static member relabels its target assignment the same way, without advancing the assignment epoch.
     * The cached intermediate assignment is therefore still the one the other members are reconciling towards; only its
     * key for the replaced member went stale. Re-keying it keeps the decisions of the epoch fixed, whereas dropping it
     * would derive a new one mid-epoch, which could revise the slice of a member that already reconciled and is
     * therefore not reconciled again within this epoch.
     *
     * @param oldMemberId The member ID the intermediate assignment was derived for.
     * @param newMemberId The member ID replacing it.
     */
    public void relabelRefinedAssignment(String oldMemberId, String newMemberId) {
        final RefinedAssignment cached = refinedAssignment.get();
        final TasksTuple refinedTasks = cached.assignment().get(oldMemberId);
        if (refinedTasks == null) {
            // Either nothing was derived for the replaced member, or the cached assignment belongs to another epoch --
            // in which case refinedAssignment() does not hand it out anyway -- or the intermediate assignment is
            // the target assignment, which the records of the replacement relabel.
            return;
        }
        final Map<String, TasksTuple> relabeled = new HashMap<>(cached.assignment());
        relabeled.remove(oldMemberId);
        relabeled.put(newMemberId, refinedTasks);
        // The re-keyed intermediate assignment has not been compared with the assigned tasks of the new member.
        this.refinedAssignment.set(new RefinedAssignment(
            cached.assignmentEpoch(),
            cached.inputs(),
            false,
            Collections.unmodifiableMap(relabeled),
            false
        ));
    }

    /**
     * Removes the member from the cached intermediate assignment, leaving every other member's entry and the epoch as
     * derived. A static member that is replaced has already been re-keyed by {@link #relabelRefinedAssignment}, so its
     * old member ID has no entry left to remove.
     *
     * @param memberId The member ID to remove.
     */
    private void removeFromRefinedAssignment(String memberId) {
        final RefinedAssignment cached = refinedAssignment.get();
        if (!cached.assignment().containsKey(memberId)) {
            return;
        }
        final Map<String, TasksTuple> remaining = new HashMap<>(cached.assignment());
        remaining.remove(memberId);
        this.refinedAssignment.set(new RefinedAssignment(
            cached.assignmentEpoch(),
            cached.inputs(),
            cached.matchesAssignedTasks(),
            Collections.unmodifiableMap(remaining),
            cached.isTargetAssignment()
        ));
    }

    /**
     * Remove the static member mapping if the removed member is static.
     *
     * @param oldMember The member to remove.
     */
    private void removeStaticMember(StreamsGroupMember oldMember) {
        if (oldMember.instanceId() != null && oldMember.instanceId().isPresent()) {
            staticMembers.remove(oldMember.instanceId().get());
        }
    }

    /**
     * Returns true if the member exists.
     *
     * @param memberId The member ID.
     * @return A boolean indicating whether the member exists or not.
     */
    @Override
    public boolean hasMember(String memberId) {
        return members.containsKey(memberId);
    }

    /**
     * @return The number of members.
     */
    @Override
    public int numMembers() {
        return members.size();
    }

    /**
     * @return An immutable map containing all the members keyed by their ID.
     */
    public Map<String, StreamsGroupMember> members() {
        return Collections.unmodifiableMap(members);
    }

    /**
     * @return An immutable map containing all the static members keyed by instance ID.
     */
    public Map<String, String> staticMembers() {
        return Collections.unmodifiableMap(staticMembers);
    }

    /**
     * Returns true if the static member exists.
     *
     * @param instanceId The instance id.
     *
     * @return A boolean indicating whether the member exists or not.
     */
    public boolean hasStaticMember(String instanceId) {
        if (instanceId == null) return false;
        return staticMembers.containsKey(instanceId);
    }
    
    /**
     * Returns the target assignment of the member.
     * <p>
     * If {@code instanceId} is empty, the assignment is looked up by {@code memberId}.
     * If {@code instanceId} is present, the assignment is looked up by the member ID
     * associated with that static member instance ID.
     *
     * @param memberId The member id.
     * @param instanceId The instance id.
     *
     * @return The target assignment for the resolved member ID, or {@link TasksTuple#EMPTY}
     *         if no assignment exists or no static member exists for {@code instanceId}.
     */
    public TasksTuple targetAssignment(String memberId, Optional<String> instanceId) {
        if (instanceId.isEmpty()) {
            return targetAssignment.getOrDefault(memberId, TasksTuple.EMPTY);
        } else {
            StreamsGroupMember previousMember = staticMember(instanceId.get());
            if (previousMember != null) {
                return targetAssignment.getOrDefault(previousMember.memberId(), TasksTuple.EMPTY);
            }
        }
        return TasksTuple.EMPTY;
    }

    /**
     * Updates the target assignment of a member.
     *
     * @param memberId            The member ID.
     * @param newTargetAssignment The new target assignment.
     */
    public void updateTargetAssignment(String memberId, TasksTuple newTargetAssignment) {
        targetAssignment.put(memberId, newTargetAssignment);
        StreamsGroupMember member = members.get(memberId);
        if (member != null) {
            updateMembersOnTargetAssignment(member, newTargetAssignment);
        }
        refinerInputsVersion++;
    }

    /**
     * Removes the target assignment of a member.
     *
     * @param memberId The member id.
     */
    public void removeTargetAssignment(String memberId) {
        targetAssignment.remove(memberId);
        StreamsGroupMember member = members.get(memberId);
        if (member != null) {
            updateMembersOnTargetAssignment(member, null);
        }
        refinerInputsVersion++;
    }

    /**
     * Removes the target assignment of every member.
     */
    public void clearTargetAssignment() {
        targetAssignment.clear();
        for (StreamsGroupMember member : members.values()) {
            updateMembersOnTargetAssignment(member, null);
        }
        refinerInputsVersion++;
    }

    /**
     * @return Whether the assigned tasks of every member are its target assignment.
     */
    public boolean allMembersOnTargetAssignment() {
        return membersOnTargetAssignment.size() == members.size();
    }

    /**
     * @return An immutable map containing all the target assignment keyed by member ID.
     */
    public Map<String, TasksTuple> targetAssignment() {
        return Collections.unmodifiableMap(targetAssignment);
    }

    /**
     * Returns the current process ID of a task or null if the task does not have one.
     *
     * @param subtopologyId  The subtopology ID.
     * @param taskId         The task ID.
     * @return The process ID or null.
     */
    public String currentActiveTaskProcessId(
        String subtopologyId, int taskId
    ) {
        Map<Integer, String> tasks = currentActiveTaskToProcessId.get(subtopologyId);
        if (tasks == null) {
            return null;
        } else {
            return tasks.getOrDefault(taskId, null);
        }
    }

    /**
     * Returns the current process IDs of a task or empty set if the task does not have one.
     *
     * @param subtopologyId The subtopology ID.
     * @param taskId        The task ID.
     * @return The process IDs or empty set.
     */
    public Set<String> currentStandbyTaskProcessIds(
        String subtopologyId, int taskId
    ) {
        Map<Integer, Set<String>> tasks = currentStandbyTaskToProcessIds.get(subtopologyId);
        if (tasks == null) {
            return Set.of();
        } else {
            return tasks.getOrDefault(taskId, Set.of());
        }
    }

    /**
     * Returns the current process IDs of a task or empty set if the task does not have one.
     *
     * @param subtopologyId The subtopology ID.
     * @param taskId        The task ID.
     * @return The process IDs or empty set.
     */
    public Set<String> currentWarmupTaskProcessIds(
        String subtopologyId, int taskId
    ) {
        Map<Integer, Set<String>> tasks = currentWarmupTaskToProcessIds.get(subtopologyId);
        if (tasks == null) {
            return Set.of();
        } else {
            return tasks.getOrDefault(taskId, Set.of());
        }
    }

    /**
     * @return The metadata hash.
     */
    public long metadataHash() {
        return metadataHash.get();
    }

    /**
     * Updates the metadata hash.
     *
     * @param metadataHash The new metadata hash.
     */
    public void setMetadataHash(long metadataHash) {
        this.metadataHash.set(metadataHash);
    }

    /**
     * @return The validated topology epoch.
     */
    public int validatedTopologyEpoch() {
        return validatedTopologyEpoch.get();
    }

    /**
     * Updates the validated topology epoch.
     *
     * @param validatedTopologyEpoch The validated topology epoch
     */
    public void setValidatedTopologyEpoch(int validatedTopologyEpoch) {
        this.validatedTopologyEpoch.set(validatedTopologyEpoch);
        maybeUpdateGroupState();
    }

    /**
     * @return The stored topology epoch: a real epoch ({@code >= 0}), {@link #STORED_TOPOLOGY_EPOCH_NONE},
     *         or {@link #STORED_TOPOLOGY_EPOCH_UNCERTAIN}.
     */
    public int storedDescriptionTopologyEpoch() {
        return storedDescriptionTopologyEpoch.get();
    }

    /**
     * @return True if the topology description plugin may hold a topology for this group, i.e. the
     *         stored epoch is a real epoch or {@link #STORED_TOPOLOGY_EPOCH_UNCERTAIN}.
     */
    public boolean mayHaveTopologyDescription() {
        return storedDescriptionTopologyEpoch() != STORED_TOPOLOGY_EPOCH_NONE;
    }

    /**
     * @param committedOffset The offset at which to read the stored epoch.
     * @return True if the topology description plugin may hold a topology for this group as of
     *         the given offset. See {@link #mayHaveTopologyDescription()}.
     */
    public boolean mayHaveTopologyDescription(long committedOffset) {
        return storedDescriptionTopologyEpoch(committedOffset) != STORED_TOPOLOGY_EPOCH_NONE;
    }

    /**
     * Delays tombstoning an empty streams group until the topology-description cleanup cycle
     * has cleared its plugin data. This applies when a plugin is configured and
     * {@code StoredDescriptionTopologyEpoch} is anything other than {@link #STORED_TOPOLOGY_EPOCH_NONE}:
     * <ul>
     *   <li>a real epoch: the plugin holds data to delete.</li>
     *   <li>{@link #STORED_TOPOLOGY_EPOCH_UNCERTAIN}: the plugin may hold data, so the cycle must still be able to clean it up.</li>
     * </ul>
     * The cycle calls {@code plugin.deleteTopology} and clears the stored epoch. The next sweep
     * then tombstones the group. When no plugin is configured, tombstoning is never delayed.
     *
     * <p>Following the {@link Group#shouldExpire(GroupCoordinatorConfig)} contract, this only
     * delays the group-metadata tombstone. The sweep still expires committed offsets, and the
     * cleanup cycle relies on that when it checks which groups are eligible.
     */
    @Override
    public boolean shouldExpire(GroupCoordinatorConfig config) {
        return !(config.isStreamsGroupTopologyDescriptionPluginConfigured()
            && mayHaveTopologyDescription());
    }

    /**
     * @param committedOffset A committed offset corresponding to the desired snapshot.
     * @return The stored topology epoch at the given committed offset: a real epoch ({@code >= 0}),
     *         {@link #STORED_TOPOLOGY_EPOCH_NONE}, or {@link #STORED_TOPOLOGY_EPOCH_UNCERTAIN}.
     */
    public int storedDescriptionTopologyEpoch(long committedOffset) {
        return storedDescriptionTopologyEpoch.get(committedOffset);
    }

    /**
     * Updates the stored topology epoch.
     *
     * @param storedDescriptionTopologyEpoch The epoch most recently successfully stored by the topology description plugin.
     */
    public void setStoredDescriptionTopologyEpoch(int storedDescriptionTopologyEpoch) {
        this.storedDescriptionTopologyEpoch.set(storedDescriptionTopologyEpoch);
    }

    /**
     * @return The topology epoch most recently rejected by the topology description plugin with a permanent
     *         failure, or -1 if none.
     */
    public int failedDescriptionTopologyEpoch() {
        return failedDescriptionTopologyEpoch.get();
    }

    /**
     * Updates the last-failed topology epoch.
     *
     * @param failedDescriptionTopologyEpoch The epoch the plugin most recently rejected with a permanent failure.
     */
    public void setFailedDescriptionTopologyEpoch(int failedDescriptionTopologyEpoch) {
        this.failedDescriptionTopologyEpoch.set(failedDescriptionTopologyEpoch);
    }

    /**
     * @return The current topology epoch as reported by the latest pushed topology, or -1 if no topology
     *         has been received from any member yet.
     */
    public int currentTopologyEpoch() {
        return topology.get().map(StreamsTopology::topologyEpoch).orElse(-1);
    }

    /**
     * Computes the metadata hash based on the current topology and the current metadata image.
     *
     * @param metadataImage  The current metadata image.
     * @param topicHashCache The cache for the topic hashes.
     * @param topology       The current metadata for the Streams topology
     * @return The metadata hash.
     */
    public long computeMetadataHash(
        CoordinatorMetadataImage metadataImage,
        Map<String, Long> topicHashCache,
        StreamsTopology topology
    ) {
        Set<String> requiredTopicNames = topology.requiredTopics();

        Map<String, Long> topicHash = Utils.newHashMap(requiredTopicNames.size());
        requiredTopicNames.forEach(topicName -> {
            metadataImage.topicMetadata(topicName).ifPresent(__ ->
                topicHash.put(
                    topicName,
                    topicHashCache.computeIfAbsent(topicName, k -> Utils.computeTopicHash(topicName, metadataImage))
                ));
        });
        return Utils.computeGroupHash(topicHash);
    }

    /**
     * Updates the metadata refresh deadline.
     *
     * @param deadlineMs The deadline in milliseconds.
     * @param groupEpoch The associated group epoch.
     */
    public void setMetadataRefreshDeadline(
        long deadlineMs,
        int groupEpoch
    ) {
        this.metadataRefreshDeadline = new DeadlineAndEpoch(deadlineMs, groupEpoch);
    }

    /**
     * Requests a metadata refresh.
     */
    @Override
    public void requestMetadataRefresh() {
        this.metadataRefreshDeadline = DeadlineAndEpoch.EMPTY;
    }

    /**
     * Checks if a metadata refresh is required. A refresh is required in two cases: 1) The deadline is smaller or equal to the current
     * time; 2) The group epoch associated with the deadline is larger than the current group epoch. This means that the operations which
     * updated the deadline failed.
     *
     * @param currentTimeMs The current time in milliseconds.
     * @return A boolean indicating whether a refresh is required or not.
     */
    public boolean hasMetadataExpired(long currentTimeMs) {
        return currentTimeMs >= metadataRefreshDeadline.deadlineMs || groupEpoch() < metadataRefreshDeadline.epoch;
    }

    /**
     * @return The metadata refresh deadline.
     */
    public DeadlineAndEpoch metadataRefreshDeadline() {
        return metadataRefreshDeadline;
    }

    /**
     * Validates the OffsetCommit request.
     *
     * @param memberId          The member ID.
     * @param groupInstanceId   The group instance ID.
     * @param memberEpoch       The member epoch.
     * @param isTransactional   Whether the offset commit is transactional or not.
     * @param apiVersion        The api version.
     * @return A validator for per-partition validation.
     * @throws UnknownMemberIdException  If the member is not found.
     * @throws StaleMemberEpochException If the provided member epoch doesn't match the actual member epoch.
     */
    @Override
    public CommitPartitionValidator validateOffsetCommit(
        String memberId,
        String groupInstanceId,
        int memberEpoch,
        boolean isTransactional,
        int apiVersion
    ) throws UnknownMemberIdException, StaleMemberEpochException {
        // When the member epoch is -1, the request comes from either the admin client
        // or a consumer which does not use the group management facility. In this case,
        // the request can commit offsets if the group is empty.
        if (memberEpoch < 0 && members().isEmpty()) return CommitPartitionValidator.NO_OP;

        // The TxnOffsetCommit API does not require the member ID, the generation ID and the group instance ID fields.
        // Hence, they are only validated if any of them is provided
        if (isTransactional && memberEpoch == JoinGroupRequest.UNKNOWN_GENERATION_ID &&
            memberId.equals(JoinGroupRequest.UNKNOWN_MEMBER_ID) && groupInstanceId == null)
            return CommitPartitionValidator.NO_OP;

        final StreamsGroupMember member = getMemberOrThrow(memberId);

        // If the commit is not transactional and the member uses the new streams protocol (KIP-1071),
        // the member should be using the OffsetCommit API version >= 9.
        if (!isTransactional && apiVersion < 9) {
            throw new UnsupportedVersionException("OffsetCommit version 9 or above must be used " +
                "by members using the streams group protocol");
        }

        if (memberEpoch == member.memberEpoch()) {
            return CommitPartitionValidator.NO_OP;
        }

        if (memberEpoch > member.memberEpoch()) {
            throw new StaleMemberEpochException(String.format("Received member epoch %d is newer than " +
                "current member epoch %d.", memberEpoch, member.memberEpoch()));
        }

        // Member epoch is older; validate against per-partition assignment epochs.
        return createAssignmentEpochValidator(member, memberEpoch);
    }

    /**
     * Validates the OffsetFetch request.
     *
     * @param memberId            The member ID for streams groups.
     * @param memberEpoch         The member epoch for streams groups.
     * @param lastCommittedOffset The last committed offsets in the timeline.
     */
    @Override
    public void validateOffsetFetch(
        String memberId,
        int memberEpoch,
        long lastCommittedOffset
    ) throws UnknownMemberIdException, StaleMemberEpochException {
        // When the member ID is null and the member epoch is -1, the request either comes
        // from the admin client or from a client which does not provide them. In this case,
        // the fetch request is accepted.
        if (memberId == null && memberEpoch < 0) {
            return;
        }

        final StreamsGroupMember member = members.get(memberId, lastCommittedOffset);
        if (member == null) {
            throw new UnknownMemberIdException(String.format("Member %s is not a member of group %s.",
                memberId, groupId));
        }
        validateMemberEpoch(memberEpoch, member.memberEpoch());
    }

    /**
     * Validates the OffsetDelete request.
     */
    @Override
    public void validateOffsetDelete() {
    }

    /**
     * Validates the DeleteGroups request.
     */
    @Override
    public void validateDeleteGroup() throws ApiException {
        if (state() != StreamsGroupState.EMPTY) {
            throw Errors.NON_EMPTY_GROUP.exception();
        }
    }

    @Override
    public boolean isSubscribedToTopic(String topic) {
        if (state.get() == EMPTY || state.get() == DEAD) {
            // No topic subscriptions if the group is empty.
            // This allows offsets to expire for empty groups.
            return false;
        }
        Optional<StreamsTopology> maybeTopology = topology.get();
        if (maybeTopology.isEmpty()) {
            return false;
        }
        return maybeTopology.get().sourceTopicMap().containsKey(topic);
    }

    /**
     * Populates the list of records with tombstone(s) for deleting the group.
     *
     * @param records The list of records.
     */
    @Override
    public void createGroupTombstoneRecords(List<CoordinatorRecord> records) {
        members().forEach((memberId, member) ->
            records.add(StreamsCoordinatorRecordHelpers.newStreamsGroupCurrentAssignmentTombstoneRecord(groupId(), memberId))
        );

        members().forEach((memberId, member) ->
            records.add(StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentTombstoneRecord(groupId(), memberId))
        );
        records.add(StreamsCoordinatorRecordHelpers.newStreamsGroupTargetAssignmentMetadataTombstoneRecord(groupId()));

        members().forEach((memberId, member) ->
            records.add(StreamsCoordinatorRecordHelpers.newStreamsGroupMemberTombstoneRecord(groupId(), memberId))
        );

        // The topology tombstone must precede the group epoch tombstone: replaying it unsubscribes
        // the group from its topics, which is only possible while the group still exists.
        records.add(StreamsCoordinatorRecordHelpers.newStreamsGroupTopologyRecordTombstone(groupId()));
        records.add(StreamsCoordinatorRecordHelpers.newStreamsGroupEpochTombstoneRecord(groupId()));
    }

    /**
     * Generate an initial rebalance key for the timer.
     *
     * @param groupId The group id.
     * @return The initial rebalance key.
     */
    public static String initialRebalanceTimeoutKey(String groupId) {
        return "initial-rebalance-timeout-" + groupId;
    }

    @Override
    public void cancelTimers(CoordinatorTimer<CoordinatorRecord> timer) {
        timer.cancel(initialRebalanceTimeoutKey(groupId));
    }

    @Override
    public boolean isEmpty() {
        return state() == StreamsGroupState.EMPTY;
    }

    /**
     * Snapshot-aware counterpart to {@link #isEmpty()}: returns whether the group was in the
     * {@code EMPTY} state at {@code committedOffset}. Used by read operations (e.g. the
     * topology-description cleanup eligibility scan) that must observe committed state only —
     * a member-join write that has been committed but not yet applied to the live state, or
     * vice versa, would otherwise widen the scan-vs-clear race window beyond what the runtime
     * contract allows.
     */
    public boolean isEmpty(long committedOffset) {
        return state.get(committedOffset) == StreamsGroupState.EMPTY;
    }

    /**
     * See {@link org.apache.kafka.coordinator.group.OffsetExpirationCondition}
     *
     * @return The offset expiration condition for the group or Empty if no such condition exists.
     */
    @Override
    public Optional<OffsetExpirationCondition> offsetExpirationCondition() {
        return Optional.of(new OffsetExpirationConditionImpl(offsetAndMetadata -> offsetAndMetadata.commitTimestampMs));
    }

    @Override
    public boolean isInStates(Set<String> statesFilter, long committedOffset) {
        return statesFilter.contains(state.get(committedOffset).toLowerCaseString());
    }

    /**
     * Throws a StaleMemberEpochException if the received member epoch does not match the expected member epoch.
     */
    private void validateMemberEpoch(
        int receivedMemberEpoch,
        int expectedMemberEpoch
    ) throws StaleMemberEpochException {
        if (receivedMemberEpoch != expectedMemberEpoch) {
            throw new StaleMemberEpochException(String.format("The received member epoch %d does not match "
                + "the expected member epoch %d.", receivedMemberEpoch, expectedMemberEpoch));
        }
    }

    /**
     * Updates the current state of the group.
     */
    private void maybeUpdateGroupState() {
        StreamsGroupState newState = STABLE;
        if (members.isEmpty()) {
            newState = EMPTY;
            clearShutdownRequestMemberId();
        } else if (topology().filter(t -> t.topologyEpoch() == validatedTopologyEpoch.get()).isEmpty()) {
            newState = NOT_READY;
        } else if (groupEpoch.get() > assignmentEpoch()) {
            newState = ASSIGNING;
        } else {
            Integer numStableMembers = numStableMembersByEpoch.get(assignmentEpoch());
            if (numStableMembers == null || numStableMembers < members.size()) {
                newState = RECONCILING;
            }
        }

        state.set(newState);
    }

    /**
     * Updates the number of stable members at each member epoch.
     *
     * @param oldMember The old member.
     * @param newMember The new member.
     */
    private void maybeUpdateNumStableMembers(
        StreamsGroupMember oldMember,
        StreamsGroupMember newMember
    ) {
        boolean oldStable = oldMember != null && oldMember.state() == MemberState.STABLE;
        boolean newStable = newMember != null && newMember.state() == MemberState.STABLE;

        if (oldStable && newStable && oldMember.memberEpoch().equals(newMember.memberEpoch())) {
            // The member is stable at the same member epoch before and after
            // the update, so the counts do not change.
            return;
        }

        if (oldStable) {
            // The old member is no longer counted at its member epoch. The
            // entry is removed when its count drops to zero.
            numStableMembersByEpoch.compute(oldMember.memberEpoch(), Utils::decValue);
        }

        if (newStable) {
            // The new member is counted at its member epoch.
            numStableMembersByEpoch.compute(newMember.memberEpoch(), Utils::incValue);
        }
    }

    /**
     * Adds the member to {@link #membersOnTargetAssignment} if its assigned tasks are the given target assignment, and
     * removes it otherwise. Tasks are compared, not the assignment epochs of active tasks, and missing assigned tasks
     * or a missing target assignment count as empty. Each update compares the member's current assigned tasks with its
     * current target assignment, so the result is the same in whichever order member and target assignment records
     * are replayed.
     *
     * @param member           The member.
     * @param targetAssignment The member's target assignment, or null if it has none.
     */
    private void updateMembersOnTargetAssignment(StreamsGroupMember member, TasksTuple targetAssignment) {
        TasksTupleWithEpochs assignedTasks =
            member.assignedTasks() == null ? TasksTupleWithEpochs.EMPTY : member.assignedTasks();
        if ((targetAssignment == null ? TasksTuple.EMPTY : targetAssignment).sameTasks(assignedTasks)) {
            membersOnTargetAssignment.add(member.memberId());
        } else {
            membersOnTargetAssignment.remove(member.memberId());
        }
    }

    /**
     * Updates the tasks process IDs based on the old and the new member.
     *
     * @param oldMember The old member.
     * @param newMember The new member.
     */
    private void maybeUpdateTaskProcessId(
        StreamsGroupMember oldMember,
        StreamsGroupMember newMember
    ) {
        maybeRemoveTaskProcessId(oldMember);
        addTaskProcessId(
            newMember.assignedTasks(),
            newMember.processId()
        );
        addTaskProcessId(
            newMember.tasksPendingRevocation(),
            newMember.processId()
        );
    }

    /**
     * Removes the task process IDs for the provided member.
     *
     * @param oldMember The old member.
     */
    private void maybeRemoveTaskProcessId(
        StreamsGroupMember oldMember
    ) {
        if (oldMember != null) {
            removeTaskProcessIds(oldMember.assignedTasks(), oldMember.processId());
            removeTaskProcessIds(oldMember.tasksPendingRevocation(), oldMember.processId());
        }
    }

    void removeTaskProcessIds(
        TasksTupleWithEpochs tasks,
        String processId
    ) {
        if (tasks != null) {
            removeTaskProcessIds(tasks.activeTasksWithEpochs(), currentActiveTaskToProcessId, processId);
            removeTaskProcessIdsFromSet(tasks.standbyTasks(), currentStandbyTaskToProcessIds, processId);
            removeTaskProcessIdsFromSet(tasks.warmupTasks(), currentWarmupTaskToProcessIds, processId);
        }
    }

    /**
     * Removes the task process IDs based on the provided assignment.
     *
     * @param assignment            The assignment.
     * @param currentTasksProcessId The current process ID of each task, which is updated.
     * @param expectedProcessId     The expected process ID.
     */
    private void removeTaskProcessIds(
        Map<String, Map<Integer, Integer>> assignment,
        TimelineHashMap<String, TimelineHashMap<Integer, String>> currentTasksProcessId,
        String expectedProcessId
    ) {
        assignment.forEach((subtopologyId, assignedPartitions) -> {
            currentTasksProcessId.compute(subtopologyId, (__, partitionsOrNull) -> {
                if (partitionsOrNull != null) {
                    assignedPartitions.keySet().forEach(partitionId -> {
                        String prevValue = partitionsOrNull.get(partitionId);
                        if (Objects.equals(prevValue, expectedProcessId)) {
                            partitionsOrNull.remove(partitionId);
                        } else {
                            log.debug("[GroupId {}] Cannot remove the process ID {} from task {}_{} because the partition is " +
                                    "still owned at a different process ID {}", groupId, expectedProcessId, subtopologyId, partitionId, prevValue);
                        }
                    });
                    if (partitionsOrNull.isEmpty()) {
                        return null;
                    } else {
                        return partitionsOrNull;
                    }
                } else {
                    log.debug("[GroupId {}] Cannot remove the process ID {} from {} because it does not have any processId",
                            groupId, expectedProcessId, subtopologyId);
                    return partitionsOrNull;
                }
            });
        });
    }

    /**
     * Removes the task process IDs based on the provided assignment.
     *
     * @param assignment            The assignment.
     * @param currentTasksProcessId The current process IDs of each task, which is updated.
     * @param processIdToRemove     The process ID to remove.
     */
    private void removeTaskProcessIdsFromSet(
        Map<String, Set<Integer>> assignment,
        TimelineHashMap<String, TimelineHashMap<Integer, Set<String>>> currentTasksProcessId,
        String processIdToRemove
    ) {
        assignment.forEach((subtopologyId, assignedPartitions) -> {
            currentTasksProcessId.compute(subtopologyId, (__, partitionsOrNull) -> {
                if (partitionsOrNull != null) {
                    assignedPartitions.forEach(partitionId -> {
                        if (partitionsOrNull.containsKey(partitionId) && partitionsOrNull.get(partitionId).contains(processIdToRemove)) {
                            // The sets stored in these maps must not be mutated in place:
                            // snapshot rollback restores map entries, not changes to the sets themselves.
                            // To update a set, create a copy and replace the map entry.
                            Set<String> updated = new HashSet<>(partitionsOrNull.get(partitionId));
                            updated.remove(processIdToRemove);
                            if (updated.isEmpty()) {
                                partitionsOrNull.remove(partitionId);
                            } else {
                                partitionsOrNull.put(partitionId, updated);
                            }
                        } else {
                            log.debug("[GroupId {}] Cannot remove the process ID {} from task {}_{} because the task is " +
                                "not owned by this process ID", groupId, processIdToRemove, subtopologyId, partitionId);
                        }
                    });
                    if (partitionsOrNull.isEmpty()) {
                        return null;
                    } else {
                        return partitionsOrNull;
                    }
                } else {
                    log.debug("[GroupId {}] Cannot remove the process ID {} from {} because it does not have any process ID",
                            groupId, processIdToRemove, subtopologyId);
                    return partitionsOrNull;
                }
            });
        });
    }

    /**
     * Adds the process ID of the tasks based on the provided assignment.
     *
     * @param tasks     The assigned tasks.
     * @param processId The process ID.
     * package-private for testing.
     */
    void addTaskProcessId(
        TasksTupleWithEpochs tasks,
        String processId
    ) {
        if (tasks != null && processId != null) {
            addTaskProcessIdFromActiveTasksWithEpochs(tasks.activeTasksWithEpochs(), processId, currentActiveTaskToProcessId);
            addTaskProcessIdToSet(tasks.standbyTasks(), processId, currentStandbyTaskToProcessIds);
            addTaskProcessIdToSet(tasks.warmupTasks(), processId, currentWarmupTaskToProcessIds);
        }
    }

    private void addTaskProcessIdFromActiveTasksWithEpochs(
        Map<String, Map<Integer, Integer>> tasksWithEpochs,
        String processId,
        TimelineHashMap<String, TimelineHashMap<Integer, String>> currentTaskProcessId
    ) {
        tasksWithEpochs.forEach((subtopologyId, assignedTaskPartitionsWithEpochs) -> {
            currentTaskProcessId.compute(subtopologyId, (__, partitionsOrNull) -> {
                if (partitionsOrNull == null) {
                    partitionsOrNull = new TimelineHashMap<>(snapshotRegistry, assignedTaskPartitionsWithEpochs.size());
                }
                for (Integer partitionId : assignedTaskPartitionsWithEpochs.keySet()) {
                    String prevValue = partitionsOrNull.put(partitionId, processId);
                    if (prevValue != null) {
                        log.debug("[GroupId {}] Setting the process ID of {}-{} to {} even though the partition is " +
                            "still owned by process ID {}", groupId, subtopologyId, partitionId, processId, prevValue);
                    }
                }
                return partitionsOrNull;
            });
        });
    }

    private void addTaskProcessIdToSet(
        Map<String, Set<Integer>> tasks,
        String processId,
        TimelineHashMap<String, TimelineHashMap<Integer, Set<String>>> currentTaskProcessId
    ) {
        tasks.forEach((subtopologyId, assignedTaskPartitions) -> {
            currentTaskProcessId.compute(subtopologyId, (__, partitionsOrNull) -> {
                if (partitionsOrNull == null) {
                    partitionsOrNull = new TimelineHashMap<>(snapshotRegistry, assignedTaskPartitions.size());
                }
                for (Integer partitionId : assignedTaskPartitions) {
                    Set<String> processIds = partitionsOrNull.getOrDefault(partitionId, Set.of());
                    if (!processIds.contains(processId)) {
                        Set<String> updated = new HashSet<>(processIds);
                        updated.add(processId);
                        partitionsOrNull.put(partitionId, updated);
                    }
                }
                return partitionsOrNull;
            });
        });
    }

    /**
     * @param committedOffset The last committed offset of this shard.
     * @param assignorName    The name of the assignor that the coordinator will use for the next assignment
     *                        computation, already resolved against the assignors registered on this broker.
     */
    public StreamsGroupDescribeResponseData.DescribedGroup asDescribedGroup(
        long committedOffset,
        String assignorName
    ) {
        StreamsGroupDescribeResponseData.DescribedGroup describedGroup = new StreamsGroupDescribeResponseData.DescribedGroup()
            .setGroupId(groupId)
            .setGroupEpoch(groupEpoch.get(committedOffset))
            .setGroupState(state.get(committedOffset).toString())
            .setAssignmentEpoch(targetAssignmentMetadata.get(committedOffset).assignmentEpoch())
            .setAssignorName(assignorName)
            .setTopology(
                configuredTopology.get(committedOffset)
                    .filter(ConfiguredTopology::isReady)
                    .map(ConfiguredTopology::asStreamsGroupDescribeTopology)
                    .orElseGet(
                        () -> topology.get(committedOffset)
                            .map(StreamsTopology::asStreamsGroupDescribeTopology)
                            .orElseThrow(() -> new IllegalStateException("There should always be a topology for a streams group."))
                    )
            );
        members.entrySet(committedOffset).forEach(
            entry -> describedGroup.members().add(
                entry.getValue().asStreamsGroupDescribeMember(
                    targetAssignment.get(entry.getValue().memberId(), committedOffset),
                    taskOffsets(entry.getValue().memberId())
                )
            )
        );
        return describedGroup;
    }

    public void setShutdownRequestMemberId(final String memberId) {
        if (shutdownRequestMemberId.isEmpty()) {
            log.info("[GroupId {}][MemberId {}] Shutdown requested for the streams application.", groupId, memberId);
            shutdownRequestMemberId = Optional.of(memberId);
        }
    }

    public Optional<String> getShutdownRequestMemberId() {
        return shutdownRequestMemberId;
    }

    private void clearShutdownRequestMemberId() {
        if (shutdownRequestMemberId.isPresent()) {
            log.info("[GroupId {}] Clearing shutdown requested for the streams application.", groupId);
            shutdownRequestMemberId = Optional.empty();
        }
    }

    public int endpointInformationEpoch() {
        return endpointInformationEpoch;
    }

    public void setEndpointInformationEpoch(int endpointInformationEpoch) {
        this.endpointInformationEpoch = endpointInformationEpoch;
    }

    // Visible for testing
    Optional<StreamsGroupHeartbeatResponseData.EndpointToPartitions> cachedEndpointToPartitions(
        String memberId
    ) {
        return Optional.ofNullable(endpointToPartitionsCache.get(memberId));
    }

    // Visible for testing
    void cacheEndpointToPartitions(
        String memberId,
        StreamsGroupHeartbeatResponseData.EndpointToPartitions endpointToPartitions
    ) {
        endpointToPartitionsCache.put(memberId, endpointToPartitions);
    }

    /**
     * Invalidates the cached endpoint-to-partitions entry for the given member.
     * This should be called when a member's assigned tasks change during reconciliation,
     * before record replay has had a chance to call updateMember().
     *
     * @param memberId The member ID whose cache entry should be invalidated.
     */
    public void invalidateCachedEndpointToPartitions(String memberId) {
        endpointToPartitionsCache.remove(memberId);
    }

    /**
     * Builds the endpoint-to-partitions list for all members, using the cache where possible.
     *
     * @param updatedMember The member that was just updated (may have a stale entry in the members map).
     * @param metadataImage The current metadata image for resolving topic partitions.
     * @param maybeReplacedStaticMember The replaced static member. it can be null.
     * @return The list of endpoint-to-partitions mappings for all members with endpoints, or an empty list if the group's
     *         topology is not configured or not ready, for example because source or internal topics are missing.
     */
    public List<StreamsGroupHeartbeatResponseData.EndpointToPartitions> buildEndpointToPartitions(
        StreamsGroupMember updatedMember,
        CoordinatorMetadataImage metadataImage,
        StreamsGroupMember maybeReplacedStaticMember
    ) {
        List<StreamsGroupHeartbeatResponseData.EndpointToPartitions> endpointToPartitionsList = new ArrayList<>();
        if (updatedMember == null) {
            log.error("[GroupId {}] updatedMember is unexpectedly null in buildEndpointToPartitions. " +
                "This is a bug, please file a JIRA ticket.", groupId);
            return endpointToPartitionsList;
        }
        if (configuredTopology().filter(ConfiguredTopology::isReady).isEmpty()) {
            return endpointToPartitionsList;
        }
        for (Map.Entry<String, StreamsGroupMember> entry : members.entrySet()) {
            if (entry.getKey().equals(updatedMember.memberId())) {
                continue;
            }
            if (maybeReplacedStaticMember != null && entry.getKey().equals(maybeReplacedStaticMember.memberId())) {
                continue;
            }
            getOrComputeEndpointToPartitions(entry.getValue(), metadataImage)
                .ifPresent(endpointToPartitionsList::add);
        }
        getOrComputeEndpointToPartitions(updatedMember, metadataImage)
            .ifPresent(endpointToPartitionsList::add);
        return endpointToPartitionsList;
    }

    private Optional<StreamsGroupHeartbeatResponseData.EndpointToPartitions> getOrComputeEndpointToPartitions(
        StreamsGroupMember member,
        CoordinatorMetadataImage metadataImage
    ) {
        if (member.userEndpoint().isEmpty()) {
            return Optional.empty();
        }

        String memberId = member.memberId();

        StreamsGroupHeartbeatResponseData.EndpointToPartitions cached = endpointToPartitionsCache.get(memberId);
        if (cached != null) {
            return Optional.of(cached);
        }

        Optional<StreamsGroupHeartbeatResponseData.EndpointToPartitions> computed =
            EndpointToPartitionsManager.maybeEndpointToPartitions(member, this, metadataImage);
        computed.ifPresent(endpointToPartitions ->
            endpointToPartitionsCache.put(memberId, endpointToPartitions));
        return computed;
    }

    /**
     * @return The last used assignment configurations for this streams group, or {@link AssignmentConfigsImpl#DEFAULT}
     *         if the group metadata record has none.
     */
    public AssignmentConfigsImpl lastAssignmentConfigs() {
        return lastAssignmentConfigs.get();
    }

    /**
     * Sets last assignment configurations.
     *
     * @param lastAssignmentConfigs The last assignment configurations to set.
     */
    public void setLastAssignmentConfigs(AssignmentConfigsImpl lastAssignmentConfigs) {
        this.lastAssignmentConfigs.set(Objects.requireNonNull(lastAssignmentConfigs));
    }

    /**
     * Creates a validator that checks if the received member epoch is valid for each partition's assignment epoch.
     *
     * @param member The member whose assignments are being validated.
     * @param receivedMemberEpoch The received member epoch.
     * @return A validator for per-partition validation.
     */
    private CommitPartitionValidator createAssignmentEpochValidator(
        final StreamsGroupMember member,
        int receivedMemberEpoch
    ) {
        // Retrieve topology once for all partitions - not per partition!
        final StreamsTopology streamsTopology = topology.get().orElseThrow(() ->
            new StaleMemberEpochException("Topology is not available for offset commit validation."));
        
        final TasksTupleWithEpochs assignedTasks = member.assignedTasks();
        final TasksTupleWithEpochs tasksPendingRevocation = member.tasksPendingRevocation();

        return (topicName, topicId, partitionId) -> {
            final StreamsGroupTopologyValue.Subtopology subtopology = streamsTopology.sourceTopicMap().get(topicName);
            if (subtopology == null) {
                throw new StaleMemberEpochException("Topic " + topicName + " is not in the topology.");
            }

            final String subtopologyId = subtopology.subtopologyId();

            // Search for the partition in assigned tasks, then in tasks pending revocation
            Integer assignmentEpoch = assignedTasks.activeTasksWithEpochs()
                .getOrDefault(subtopologyId, Map.of())
                .get(partitionId);
            if (assignmentEpoch == null) {
                assignmentEpoch = tasksPendingRevocation.activeTasksWithEpochs()
                    .getOrDefault(subtopologyId, Map.of())
                    .get(partitionId);
            }

            if (assignmentEpoch == null) {
                throw new StaleMemberEpochException(String.format(
                    "Task %s-%d is not assigned or pending revocation for member.",
                    subtopologyId, partitionId));
            }

            if (receivedMemberEpoch < assignmentEpoch) {
                throw new StaleMemberEpochException(String.format(
                    "Received member epoch %d is older than assignment epoch %d for task %s-%d.",
                    receivedMemberEpoch, assignmentEpoch, subtopologyId, partitionId));
            }
        };
    }
}
