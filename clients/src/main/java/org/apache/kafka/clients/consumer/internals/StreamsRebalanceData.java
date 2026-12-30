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
import org.apache.kafka.common.message.StreamsGroupHeartbeatResponseData;
import org.apache.kafka.common.message.StreamsGroupTopologyDescriptionUpdateRequestData;

import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * This class holds the data that is needed to participate in the Streams rebalance protocol.
 */
public class StreamsRebalanceData {

    public static class TaskId implements Comparable<TaskId> {

        private final String subtopologyId;
        private final int partitionId;

        public TaskId(final String subtopologyId, final int partitionId) {
            this.subtopologyId = Objects.requireNonNull(subtopologyId, "Subtopology ID cannot be null");
            this.partitionId = partitionId;
        }

        public int partitionId() {
            return partitionId;
        }

        public String subtopologyId() {
            return subtopologyId;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (o == null || getClass() != o.getClass()) return false;
            TaskId taskId = (TaskId) o;
            return partitionId == taskId.partitionId && Objects.equals(subtopologyId, taskId.subtopologyId);
        }

        @Override
        public int hashCode() {
            return Objects.hash(subtopologyId, partitionId);
        }

        @Override
        public int compareTo(TaskId taskId) {
            Objects.requireNonNull(taskId, "taskId cannot be null");
            return Comparator.comparing(TaskId::subtopologyId)
                .thenComparingInt(TaskId::partitionId).compare(this, taskId);
        }

        @Override
        public String toString() {
            return subtopologyId + "_" + partitionId;
        }
    }

    public static class HostInfo {

        private final String host;
        private final int port;

        public HostInfo(final String host, final int port) {
            this.host = Objects.requireNonNull(host);
            this.port = port;
        }

        public String host() {
            return host;
        }

        public int port() {
            return port;
        }

        @Override
        public boolean equals(Object o) {
            if (o == null || getClass() != o.getClass()) return false;
            HostInfo hostInfo = (HostInfo) o;
            return port == hostInfo.port && Objects.equals(host, hostInfo.host);
        }

        @Override
        public int hashCode() {
            return Objects.hash(host, port);
        }

        @Override
        public String toString() {
            return "HostInfo{" +
                "host='" + host + '\'' +
                ", port=" + port +
                '}';
        }

    }

    public static class EndpointPartitions {
        private final List<TopicPartition> activePartitions;
        private final List<TopicPartition> standbyPartitions;

        public EndpointPartitions(final List<TopicPartition> activePartitions,
                                  final List<TopicPartition> standbyPartitions) {
            this.activePartitions = List.copyOf(Objects.requireNonNull(activePartitions, "Active partitions cannot be null"));
            this.standbyPartitions = List.copyOf(Objects.requireNonNull(standbyPartitions, "Standby partitions cannot be null"));
        }

        public List<TopicPartition> activePartitions() {
            return activePartitions;
        }

        public List<TopicPartition> standbyPartitions() {
            return standbyPartitions;
        }

        @Override
        public boolean equals(final Object o) {
            if (this == o) {
                return true;
            }
            if (o == null || getClass() != o.getClass()) {
                return false;
            }
            final EndpointPartitions that = (EndpointPartitions) o;
            return Objects.equals(activePartitions, that.activePartitions)
                && Objects.equals(standbyPartitions, that.standbyPartitions);
        }

        @Override
        public int hashCode() {
            return Objects.hash(activePartitions, standbyPartitions);
        }

        @Override
        public String toString() {
            return "EndpointPartitions {"
                    + "activePartitions=" + activePartitions
                    + ", standbyPartitions=" + standbyPartitions
                    + '}';
        }
    }

    /**
     * The per-task changelog offset sums and end-offset sums of a member.
     */
    public static class TaskOffsetSums {

        public static final TaskOffsetSums EMPTY = new TaskOffsetSums(Map.of(), Map.of());

        private final Map<TaskId, Long> taskOffsetSum;
        private final Map<TaskId, Long> taskEndOffsetSum;

        /**
         * Wraps the given maps in unmodifiable views without copying them, so the maps must not be modified afterwards.
         */
        public TaskOffsetSums(final Map<TaskId, Long> taskOffsetSum,
                              final Map<TaskId, Long> taskEndOffsetSum) {
            this.taskOffsetSum = Collections.unmodifiableMap(Objects.requireNonNull(taskOffsetSum, "Task offset sum cannot be null"));
            this.taskEndOffsetSum = Collections.unmodifiableMap(Objects.requireNonNull(taskEndOffsetSum, "Task end offset sum cannot be null"));
        }

        public Map<TaskId, Long> taskOffsetSum() {
            return taskOffsetSum;
        }

        public Map<TaskId, Long> taskEndOffsetSum() {
            return taskEndOffsetSum;
        }

        @Override
        public boolean equals(final Object o) {
            if (this == o) {
                return true;
            }
            if (o == null || getClass() != o.getClass()) {
                return false;
            }
            final TaskOffsetSums that = (TaskOffsetSums) o;
            return taskOffsetSum.equals(that.taskOffsetSum)
                && taskEndOffsetSum.equals(that.taskEndOffsetSum);
        }

        @Override
        public int hashCode() {
            return Objects.hash(taskOffsetSum, taskEndOffsetSum);
        }

        @Override
        public String toString() {
            return "TaskOffsetSums {"
                + "taskOffsetSum=" + taskOffsetSum
                + ", taskEndOffsetSum=" + taskEndOffsetSum
                + '}';
        }
    }

    public static class Assignment {

        public static final Assignment EMPTY = new Assignment();

        private final Set<TaskId> activeTasks;

        private final Set<TaskId> standbyTasks;

        private final Set<TaskId> warmupTasks;

        private final Set<TopicPartition> assignedActivePartitions;

        private final Set<TopicPartition> assignedStandbyPartitions;

        private final Set<TopicPartition> assignedWarmupPartitions;

        private final boolean isGroupReady;

        private final boolean isAllTasksResolved;

        private final long localEpoch;

        private Assignment() {
            this.activeTasks = Set.of();
            this.standbyTasks = Set.of();
            this.warmupTasks = Set.of();
            this.assignedActivePartitions = Set.of();
            this.assignedStandbyPartitions = Set.of();
            this.assignedWarmupPartitions = Set.of();
            this.localEpoch = -1L;
            this.isGroupReady = false;
            this.isAllTasksResolved = false;
        }

        public Assignment(final Set<TaskId> activeTasks,
                          final Set<TaskId> standbyTasks,
                          final Set<TaskId> warmupTasks,
                          final Set<TopicPartition> assignedActivePartitions,
                          final Set<TopicPartition> assignedStandbyPartitions,
                          final Set<TopicPartition> assignedWarmupPartitions,
                          final long localEpoch,
                          final boolean isGroupReady,
                          final boolean isAllTasksResolved) {
            this.activeTasks = Set.copyOf(Objects.requireNonNull(activeTasks, "Active tasks cannot be null"));
            this.standbyTasks = Set.copyOf(Objects.requireNonNull(standbyTasks, "Standby tasks cannot be null"));
            this.warmupTasks = Set.copyOf(Objects.requireNonNull(warmupTasks, "Warmup tasks cannot be null"));
            this.assignedActivePartitions = Set.copyOf(Objects.requireNonNull(assignedActivePartitions, "assigned active partitions cannot be null"));
            this.assignedStandbyPartitions = Set.copyOf(Objects.requireNonNull(assignedStandbyPartitions, "assigned standby partitions cannot be null"));
            this.assignedWarmupPartitions = Set.copyOf(Objects.requireNonNull(assignedWarmupPartitions, "assigned warmup partitions cannot be null"));
            this.localEpoch = localEpoch;
            this.isGroupReady = isGroupReady;
            this.isAllTasksResolved = isAllTasksResolved;
        }

        /**
         * Active tasks whose input partitions have been resolved from local metadata
         * for assignment to the Streams runtime.
         */
        public Set<TaskId> activeTasks() {
            return activeTasks;
        }

        /**
         * Standby tasks whose input partitions have been resolved from local metadata
         * for assignment to the Streams runtime.
         */
        public Set<TaskId> standbyTasks() {
            return standbyTasks;
        }

        /**
         * Warm-up tasks whose input partitions have been resolved from local metadata
         * for assignment to the Streams runtime.
         */
        public Set<TaskId> warmupTasks() {
            return warmupTasks;
        }

        /**
         * Input partitions resolved for the active task assignment, captured from
         * local metadata when this assignment was resolved.
         * These partitions are assigned to the main consumer.
         */
        public Set<TopicPartition> assignedActivePartitions() {
            return assignedActivePartitions;
        }

        /**
         * Input partitions resolved for the standby task assignment, captured from
         * local metadata when this assignment was resolved.
         * These are input partitions of the tasks, not their changelog partitions.
         */
        public Set<TopicPartition> assignedStandbyPartitions() {
            return assignedStandbyPartitions;
        }

        /**
         * Input partitions resolved for the warm-up task assignment, captured from
         * local metadata when this assignment was resolved.
         * These are input partitions of the tasks, not their changelog partitions.
         */
        public Set<TopicPartition> assignedWarmupPartitions() {
            return assignedWarmupPartitions;
        }

        /**
         * True if the group is ready for processing, as determined from coordinator heartbeat statuses.
         */
        public boolean isGroupReady() {
            return isGroupReady;
        }

        /**
         * True if this assignment contains every task of the target assignment,
         * i.e. no assigned task is waiting for input topic metadata.
         */
        public boolean isAllTasksResolved() {
            return isAllTasksResolved;
        }

        /**
         * Locally generated version of the target assignment, incremented when its tasks or group readiness change.
         * Partial resolutions of the same target assignment share this epoch.
         */
        public long localEpoch() {
            return localEpoch;
        }

        @Override
        public boolean equals(final Object o) {
            if (this == o) {
                return true;
            }
            if (o == null || getClass() != o.getClass()) {
                return false;
            }
            final Assignment that = (Assignment) o;
            return Objects.equals(activeTasks, that.activeTasks)
                && Objects.equals(standbyTasks, that.standbyTasks)
                && Objects.equals(warmupTasks, that.warmupTasks)
                && Objects.equals(assignedActivePartitions, that.assignedActivePartitions)
                && Objects.equals(assignedStandbyPartitions, that.assignedStandbyPartitions)
                && Objects.equals(assignedWarmupPartitions, that.assignedWarmupPartitions)
                && localEpoch == that.localEpoch
                && isGroupReady == that.isGroupReady
                && isAllTasksResolved == that.isAllTasksResolved;
        }

        @Override
        public int hashCode() {
            return Objects.hash(activeTasks, standbyTasks, warmupTasks, assignedActivePartitions, assignedStandbyPartitions, assignedWarmupPartitions, localEpoch, isGroupReady, isAllTasksResolved);
        }

        public Assignment copy() {
            return new Assignment(activeTasks, standbyTasks, warmupTasks, assignedActivePartitions, assignedStandbyPartitions, assignedWarmupPartitions, localEpoch, isGroupReady, isAllTasksResolved);
        }

        public boolean hasSameTaskAssignment(final Assignment that) {
            // Even if additional assigned partitions are resolved, this is not relevant to the coordinator.
            // Since the coordinator is only concerned with task assignments,
            // we use this method to avoid resending unchanged task lists in heartbeats.
            return that != null
                && Objects.equals(activeTasks, that.activeTasks)
                && Objects.equals(standbyTasks, that.standbyTasks)
                && Objects.equals(warmupTasks, that.warmupTasks)
                && localEpoch == that.localEpoch
                && isGroupReady == that.isGroupReady;
        }

        @Override
        public String toString() {
            return "Assignment{" +
                "activeTasks=" + activeTasks +
                ", standbyTasks=" + standbyTasks +
                ", warmupTasks=" + warmupTasks +
                ", assignedActivePartitions=" + assignedActivePartitions +
                ", assignedStandbyPartitions=" + assignedStandbyPartitions +
                ", assignedWarmupPartitions=" + assignedWarmupPartitions +
                ", localEpoch=" + localEpoch +
                ", isGroupReady=" + isGroupReady +
                ", isAllTasksResolved=" + isAllTasksResolved +
                '}';
        }
    }

    public static class Subtopology {

        private final Set<String> sourceTopics;
        private final Set<String> repartitionSinkTopics;
        private final Map<String, TopicInfo> stateChangelogTopics;
        private final Map<String, TopicInfo> repartitionSourceTopics;
        private final Collection<Set<String>> copartitionGroups;
        private final Set<String> inputTopics;

        public Subtopology(final Set<String> sourceTopics,
                           final Set<String> repartitionSinkTopics,
                           final Map<String, TopicInfo> repartitionSourceTopics,
                           final Map<String, TopicInfo> stateChangelogTopics,
                           final Collection<Set<String>> copartitionGroups
        ) {
            this.sourceTopics = Set.copyOf(Objects.requireNonNull(sourceTopics, "Subtopology ID cannot be null"));
            this.repartitionSinkTopics =
                Set.copyOf(Objects.requireNonNull(repartitionSinkTopics, "Repartition sink topics cannot be null"));
            this.repartitionSourceTopics =
                Map.copyOf(Objects.requireNonNull(repartitionSourceTopics, "Repartition source topics cannot be null"));
            this.stateChangelogTopics =
                Map.copyOf(Objects.requireNonNull(stateChangelogTopics, "State changelog topics cannot be null"));
            this.copartitionGroups =
                Collections.unmodifiableCollection(Objects.requireNonNull(
                    copartitionGroups,
                    "Co-partition groups cannot be null"
                    )
                );
            this.inputTopics = Stream.concat(
                this.sourceTopics.stream(),
                this.repartitionSourceTopics.keySet().stream()
            ).collect(Collectors.toUnmodifiableSet());
        }

        public Set<String> sourceTopics() {
            return sourceTopics;
        }

        public Set<String> repartitionSinkTopics() {
            return repartitionSinkTopics;
        }

        public Map<String, TopicInfo> stateChangelogTopics() {
            return stateChangelogTopics;
        }

        public Map<String, TopicInfo> repartitionSourceTopics() {
            return repartitionSourceTopics;
        }

        public Collection<Set<String>> copartitionGroups() {
            return copartitionGroups;
        }

        public Set<String> inputTopics() {
            return inputTopics;
        }

        @Override
        public String toString() {
            return "Subtopology{" +
                "sourceTopics=" + sourceTopics +
                ", repartitionSinkTopics=" + repartitionSinkTopics +
                ", stateChangelogTopics=" + stateChangelogTopics +
                ", repartitionSourceTopics=" + repartitionSourceTopics +
                ", copartitionGroups=" + copartitionGroups +
                '}';
        }
    }

    public static class TopicInfo {

        private final Optional<Integer> numPartitions;
        private final Optional<Short> replicationFactor;
        private final Map<String, String> topicConfigs;

        public TopicInfo(final Optional<Integer> numPartitions,
                         final Optional<Short> replicationFactor,
                         final Map<String, String> topicConfigs) {
            this.numPartitions = Objects.requireNonNull(numPartitions, "Number of partitions cannot be null");
            this.replicationFactor = Objects.requireNonNull(replicationFactor, "Replication factor cannot be null");
            this.topicConfigs =
                Map.copyOf(Objects.requireNonNull(topicConfigs, "Additional topic configs cannot be null"));
        }

        public Optional<Integer> numPartitions() {
            return numPartitions;
        }

        public Optional<Short> replicationFactor() {
            return replicationFactor;
        }

        public Map<String, String> topicConfigs() {
            return topicConfigs;
        }

        @Override
        public String toString() {
            return "TopicInfo{" +
                "numPartitions=" + numPartitions +
                ", replicationFactor=" + replicationFactor +
                ", topicConfigs=" + topicConfigs +
                '}';
        }
    }

    private final UUID processId;

    private final Optional<HostInfo> endpoint;

    private final Optional<String> rackId;

    private final Map<String, String> clientTags;

    private final Map<String, Subtopology> subtopologies;

    private final Supplier<TaskOffsetSums> taskOffsetSums;

    private final AtomicReference<Assignment> reconciledAssignment = new AtomicReference<>(Assignment.EMPTY);

    private final AtomicReference<Map<HostInfo, EndpointPartitions>> partitionsByHost = new AtomicReference<>(Collections.emptyMap());

    private final AtomicBoolean shutdownRequested = new AtomicBoolean(false);

    private final AtomicReference<List<StreamsGroupHeartbeatResponseData.Status>> statuses = new AtomicReference<>(List.of());

    private final AtomicInteger heartbeatIntervalMs = new AtomicInteger(-1);

    private final AtomicInteger taskOffsetIntervalMs = new AtomicInteger(-1);

    private final AtomicLong acceptableRecoveryLag = new AtomicLong(-1);

    private final AtomicReference<StreamsGroupTopologyDescriptionUpdateRequestData.TopologyDescription> wireTopologyDescription = new AtomicReference<>(null);

    private final AtomicBoolean topologyPushRequired = new AtomicBoolean(false);

    public StreamsRebalanceData(final UUID processId,
                                final Optional<HostInfo> endpoint,
                                final Optional<String> rackId,
                                final Map<String, Subtopology> subtopologies,
                                final Map<String, String> clientTags,
                                final Supplier<TaskOffsetSums> taskOffsetSums) {
        this.processId = Objects.requireNonNull(processId, "Process ID cannot be null");
        this.endpoint = Objects.requireNonNull(endpoint, "Endpoint cannot be null");
        this.rackId = Objects.requireNonNull(rackId, "Rack ID cannot be null");
        this.subtopologies = Map.copyOf(Objects.requireNonNull(subtopologies, "Subtopologies cannot be null"));
        this.clientTags = Map.copyOf(Objects.requireNonNull(clientTags, "Client tags cannot be null"));
        this.taskOffsetSums = Objects.requireNonNull(taskOffsetSums, "Task offset sums supplier cannot be null");
    }

    public UUID processId() {
        return processId;
    }

    public Optional<HostInfo> endpoint() {
        return endpoint;
    }

    public Optional<String> rackId() {
        return rackId;
    }

    public Map<String, String> clientTags() {
        return clientTags;
    }

    public Map<String, Subtopology> subtopologies() {
        return subtopologies;
    }

    public TaskOffsetSums taskOffsetSums() {
        return taskOffsetSums.get();
    }

    public int topologyEpoch() {
        return 0;
    }

    public void setReconciledAssignment(final Assignment assignment) {
        reconciledAssignment.set(assignment);
    }

    public Assignment reconciledAssignment() {
        return reconciledAssignment.get();
    }

    public void setPartitionsByHost(final Map<HostInfo, EndpointPartitions> partitionsByHost) {
        this.partitionsByHost.set(partitionsByHost);
    }

    public Map<HostInfo, EndpointPartitions> partitionsByHost() {
        return partitionsByHost.get();
    }

    /** For the current stream thread to request a shutdown of all Streams clients belonging to the same application. */
    public void requestShutdown() {
        shutdownRequested.set(true);
    }

    /** True if the current stream thread requested a shutdown of all Streams clients belonging to the same application. */
    public boolean shutdownRequested() {
        return shutdownRequested.get();
    }

    /** Updated whenever the status of the streams group is updated. */
    public void setStatuses(final List<StreamsGroupHeartbeatResponseData.Status> s) {
        statuses.set(s);
    }

    /** For communicating the current status of the group to the stream thread */
    public List<StreamsGroupHeartbeatResponseData.Status> statuses() {
        return statuses.get();
    }

    /** Updated whenever a heartbeat response is received from the broker. */
    public void setHeartbeatIntervalMs(final int heartbeatIntervalMs) {
        this.heartbeatIntervalMs.set(heartbeatIntervalMs);
    }

    /** Returns the heartbeat interval in milliseconds, or -1 if not yet set. */
    public int heartbeatIntervalMs() {
        return heartbeatIntervalMs.get();
    }

    /** Updated whenever a heartbeat response is received from the broker. */
    public void setTaskOffsetIntervalMs(final int taskOffsetIntervalMs) {
        this.taskOffsetIntervalMs.set(taskOffsetIntervalMs);
    }

    /** Returns the task offset interval in milliseconds, or -1 if not yet set. */
    public int taskOffsetIntervalMs() {
        return taskOffsetIntervalMs.get();
    }

    /**
     * Updated whenever a heartbeat response is received from the broker.
     *
     * <p>If the broker does not support warmup tasks, this field should be set to {@code -1}.
     * For this case, the Kafka Streams client is not required to populate {@code TaskOffsets} or
     * {@code TaskEndOffsets} fields in {@link org.apache.kafka.common.requests.StreamsGroupHeartbeatRequest}.
     */
    public void setAcceptableRecoveryLag(final long acceptableRecoveryLag) {
        this.acceptableRecoveryLag.set(acceptableRecoveryLag);
    }

    /**
     * Returns the acceptable recovery lag.
     *
     * <p>If acceptable recovery lag is set to {@code -1}, it means the broker doesn't support warmup tasks,
     * and the Kafka Streams client is not required to populate {@code TaskOffsets} or {@code TaskEndOffsets} fields
     * in {@link org.apache.kafka.common.requests.StreamsGroupHeartbeatRequest}.
     */
    public long acceptableRecoveryLag() {
        return acceptableRecoveryLag.get();
    }

    public void setWireTopologyDescription(final StreamsGroupTopologyDescriptionUpdateRequestData.TopologyDescription wireDescription) {
        wireTopologyDescription.set(wireDescription);
    }

    public StreamsGroupTopologyDescriptionUpdateRequestData.TopologyDescription wireTopologyDescription() {
        return wireTopologyDescription.get();
    }

    public void setTopologyPushRequired(final boolean topologyPushRequired) {
        this.topologyPushRequired.set(topologyPushRequired);
    }

    public boolean topologyPushRequired() {
        return topologyPushRequired.get();
    }
}
