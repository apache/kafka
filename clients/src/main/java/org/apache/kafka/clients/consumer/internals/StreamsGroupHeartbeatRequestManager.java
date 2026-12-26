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

import org.apache.kafka.clients.ClientResponse;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.internals.events.AsyncPollEvent;
import org.apache.kafka.clients.consumer.internals.events.BackgroundEventHandler;
import org.apache.kafka.clients.consumer.internals.events.ErrorEvent;
import org.apache.kafka.clients.consumer.internals.metrics.HeartbeatMetricsManager;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.GroupAuthorizationException;
import org.apache.kafka.common.errors.RetriableException;
import org.apache.kafka.common.errors.UnsupportedVersionException;
import org.apache.kafka.common.message.StreamsGroupHeartbeatRequestData;
import org.apache.kafka.common.message.StreamsGroupHeartbeatResponseData;
import org.apache.kafka.common.metrics.Metrics;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.requests.StreamsGroupHeartbeatRequest;
import org.apache.kafka.common.requests.StreamsGroupHeartbeatResponse;
import org.apache.kafka.common.utils.Time;
import org.apache.kafka.common.utils.Timer;
import org.apache.kafka.common.utils.internals.LogContext;

import org.slf4j.Logger;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.apache.kafka.clients.consumer.internals.NetworkClientDelegate.PollResult.EMPTY;
import static org.apache.kafka.clients.consumer.internals.RequestState.RETRY_BACKOFF_JITTER;

/**
 * <p>Manages the request creation and response handling for the streams group heartbeat. The class creates a
 * heartbeat request using the state stored in the membership manager. The requests can be retrieved
 * by calling {@link StreamsGroupHeartbeatRequestManager#poll(long)}. Once the response is received, it updates the
 * state in the membership manager and handles any errors.
 *
 * <p>The heartbeat manager generates heartbeat requests based on the member state. It's also responsible
 * for the timing of the heartbeat requests to ensure they are sent according to the heartbeat interval
 * (while the member state is stable) or on demand (while the member is acknowledging an assignment or
 * leaving the group).
 */
public class StreamsGroupHeartbeatRequestManager implements RequestManager {

    private static final String UNSUPPORTED_VERSION_ERROR_MESSAGE = "The cluster does not support the STREAMS group " +
        "protocol or does not support the versions of the STREAMS group protocol used by this client " +
        "(used versions: " + StreamsGroupHeartbeatRequestData.LOWEST_SUPPORTED_VERSION + " to " +
        StreamsGroupHeartbeatRequestData.HIGHEST_SUPPORTED_VERSION + ").";

    static class HeartbeatState {

        // Fields of StreamsGroupHeartbeatRequest sent in the most recent request
        static class LastSentFields {

            private StreamsRebalanceData.Assignment assignment = null;
            private Map<StreamsRebalanceData.TaskId, Long> taskOffsets = null;
            private Map<StreamsRebalanceData.TaskId, Long> taskEndOffsets = null;

            LastSentFields() {
            }

            void reset() {
                assignment = null;
                taskOffsets = null;
                taskEndOffsets = null;
            }
        }

        private final StreamsMembershipManager membershipManager;
        private final int rebalanceTimeoutMs;
        private final StreamsRebalanceData streamsRebalanceData;
        private final Time time;
        private final LastSentFields lastSentFields = new LastSentFields();
        private int endpointInformationEpoch = -1;
        private long lastTaskOffsetIntervalTs = -1;

        public HeartbeatState(final StreamsRebalanceData streamsRebalanceData,
                              final StreamsMembershipManager membershipManager,
                              final int rebalanceTimeoutMs,
                              final Time time) {
            this.membershipManager = membershipManager;
            this.streamsRebalanceData = streamsRebalanceData;
            this.rebalanceTimeoutMs = rebalanceTimeoutMs;
            this.time = time;
        }

        public void reset() {
            lastSentFields.reset();
            lastTaskOffsetIntervalTs = -1L;
        }

        public int endpointInformationEpoch() {
            return endpointInformationEpoch;
        }

        public void setEndpointInformationEpoch(int endpointInformationEpoch) {
            this.endpointInformationEpoch = endpointInformationEpoch;
        }

        public StreamsGroupHeartbeatRequestData buildRequestData() {
            StreamsGroupHeartbeatRequestData data = new StreamsGroupHeartbeatRequestData();
            data.setGroupId(membershipManager.groupId());
            data.setMemberId(membershipManager.memberId());
            data.setMemberEpoch(membershipManager.memberEpoch());
            data.setEndpointInformationEpoch(endpointInformationEpoch);
            membershipManager.groupInstanceId().ifPresent(data::setInstanceId);

            boolean joining = membershipManager.state() == MemberState.JOINING;

            if (joining) {
                StreamsGroupHeartbeatRequestData.Topology topology = new StreamsGroupHeartbeatRequestData.Topology();
                topology.setSubtopologies(fromStreamsToHeartbeatRequest(streamsRebalanceData.subtopologies()));
                topology.setEpoch(streamsRebalanceData.topologyEpoch());
                data.setTopology(topology);
                data.setRebalanceTimeoutMs(rebalanceTimeoutMs);
                data.setProcessId(streamsRebalanceData.processId().toString());
                streamsRebalanceData.endpoint().ifPresent(userEndpoint -> {
                    data.setUserEndpoint(new StreamsGroupHeartbeatRequestData.Endpoint()
                        .setHost(userEndpoint.host())
                        .setPort(userEndpoint.port())
                    );
                });
                streamsRebalanceData.rackId().ifPresent(data::setRackId);
                data.setClientTags(streamsRebalanceData.clientTags().entrySet().stream()
                    .map(entry -> new StreamsGroupHeartbeatRequestData.KeyValue()
                        .setKey(entry.getKey())
                        .setValue(entry.getValue())
                    )
                    .collect(Collectors.toList()));
                data.setActiveTasks(fromStreamsToHeartbeatRequest(Set.of()));
                data.setStandbyTasks(fromStreamsToHeartbeatRequest(Set.of()));
                data.setWarmupTasks(fromStreamsToHeartbeatRequest(Set.of()));
                // call only once, as it invokes an expensive `supplier`
                final StreamsRebalanceData.TaskOffsetSums taskOffsetSums = streamsRebalanceData.taskOffsetSums();
                final Map<StreamsRebalanceData.TaskId, Long> taskOffsetSum = taskOffsetSums.taskOffsetSum();
                final Map<StreamsRebalanceData.TaskId, Long> taskEndOffsetSum = taskOffsetSums.taskEndOffsetSum();
                data.setTaskOffsets(convertToList(taskOffsetSum));
                data.setTaskEndOffsets(convertToList(taskEndOffsetSum));
                // Record what we sent so the first non-joining heartbeat does not redundantly resend unchanged offsets.
                lastSentFields.taskOffsets = taskOffsetSum;
                lastSentFields.taskEndOffsets = taskEndOffsetSum;
                lastTaskOffsetIntervalTs = time.milliseconds();
            } else {
                final StreamsRebalanceData.Assignment reconciledAssignment = streamsRebalanceData.reconciledAssignment();
                final boolean assignmentChanged = !reconciledAssignment.hasSameTaskAssignment(lastSentFields.assignment);

                if (assignmentChanged) {
                    data.setActiveTasks(fromStreamsToHeartbeatRequest(reconciledAssignment.activeTasks()));
                    data.setStandbyTasks(fromStreamsToHeartbeatRequest(reconciledAssignment.standbyTasks()));
                    data.setWarmupTasks(fromStreamsToHeartbeatRequest(reconciledAssignment.warmupTasks()));
                    lastSentFields.assignment = reconciledAssignment;
                }

                // call only once, as it invokes an expensive `supplier`
                final StreamsRebalanceData.TaskOffsetSums taskOffsetSums = streamsRebalanceData.taskOffsetSums();
                final Map<StreamsRebalanceData.TaskId, Long> taskOffsetSum = taskOffsetSums.taskOffsetSum();
                final Map<StreamsRebalanceData.TaskId, Long> taskEndOffsetSum = taskOffsetSums.taskEndOffsetSum();

                final long now = time.milliseconds();
                if (assignmentChanged
                    || taskOffsetIntervalPassed(now)
                    || hasAtLeastOneHotWarmupTask(reconciledAssignment.warmupTasks(), taskOffsetSum, taskEndOffsetSum)
                    || hasAtLeastOneHotRestoringActiveTask(reconciledAssignment.activeTasks(), taskOffsetSum, taskEndOffsetSum)
                    || hasAtLeastOneActiveTaskStartedOrFinishedRestoring(reconciledAssignment.activeTasks(), taskOffsetSum)
                ) {
                    // Task offsets and end-offsets are reported independently. A null field means "unchanged since the
                    // last heartbeat", so we send each one only when its value actually changed and leave it null
                    // otherwise. The broker pairs a sent field with the field it holds from an earlier heartbeat, which
                    // is consistent because both maps come from one snapshot. reset() clears the snapshot on any
                    // error/disconnect, forcing a full resend afterward.
                    if (!taskOffsetSum.equals(lastSentFields.taskOffsets)) {
                        data.setTaskOffsets(convertToList(taskOffsetSum));
                        lastSentFields.taskOffsets = taskOffsetSum;
                        lastTaskOffsetIntervalTs = now;
                    }
                    if (!taskEndOffsetSum.equals(lastSentFields.taskEndOffsets)) {
                        data.setTaskEndOffsets(convertToList(taskEndOffsetSum));
                        lastSentFields.taskEndOffsets = taskEndOffsetSum;
                        lastTaskOffsetIntervalTs = now;
                    }
                }
            }
            data.setShutdownApplication(streamsRebalanceData.shutdownRequested());
            return data;
        }

        private static List<StreamsGroupHeartbeatRequestData.TaskOffset> convertToList(Map<StreamsRebalanceData.TaskId, Long> offsetsMap) {
            return offsetsMap.entrySet().stream().map(
                    entry -> new StreamsGroupHeartbeatRequestData.TaskOffset()
                        .setSubtopologyId(entry.getKey().subtopologyId())
                        .setPartition(entry.getKey().partitionId())
                        .setOffset(entry.getValue()))
                .collect(Collectors.toList());
        }

        private boolean taskOffsetIntervalPassed(final long now) {
            return lastTaskOffsetIntervalTs + streamsRebalanceData.taskOffsetIntervalMs() <= now;
        }

        private boolean hasAtLeastOneHotWarmupTask(
            final Set<StreamsRebalanceData.TaskId> warmupTasks,
            final Map<StreamsRebalanceData.TaskId, Long> taskOffsetSum,
            final Map<StreamsRebalanceData.TaskId, Long> taskEndOffsetSum
        ) {
            return warmupTasks.stream().anyMatch(taskId -> isHot(taskId, taskOffsetSum, taskEndOffsetSum));
        }

        /**
         * Whether an active task is restoring with a lag within the acceptable recovery lag: a client reports the
         * offsets of an active task only while restoring it, so a running active task is never hot here.
         */
        private boolean hasAtLeastOneHotRestoringActiveTask(
            final Set<StreamsRebalanceData.TaskId> activeTasks,
            final Map<StreamsRebalanceData.TaskId, Long> taskOffsetSum,
            final Map<StreamsRebalanceData.TaskId, Long> taskEndOffsetSum
        ) {
            return activeTasks.stream().anyMatch(taskId -> isHot(taskId, taskOffsetSum, taskEndOffsetSum));
        }

        private boolean isHot(
            final StreamsRebalanceData.TaskId taskId,
            final Map<StreamsRebalanceData.TaskId, Long> taskOffsetSum,
            final Map<StreamsRebalanceData.TaskId, Long> taskEndOffsetSum
        ) {
            final long acceptableRecoveryLag = streamsRebalanceData.acceptableRecoveryLag();

            final Long offset = taskOffsetSum.get(taskId);
            final Long endOffset = taskEndOffsetSum.get(taskId);

            // offset and endOffset might not be known,
            // or be capped at MAX_VALUE due to overflow
            if (offset == null || offset == Long.MAX_VALUE
                || endOffset == null || endOffset == Long.MAX_VALUE) {
                return false;
            }

            return endOffset - offset <= acceptableRecoveryLag;
        }

        /**
         * Whether an active task is in exactly one of the last sent task offsets and the current ones: a client reports
         * the offsets of an active task only while restoring it, so the task finished restoring, or started restoring
         * again without an assignment change, as after a {@code TaskCorruptedException}.
         */
        private boolean hasAtLeastOneActiveTaskStartedOrFinishedRestoring(
            final Set<StreamsRebalanceData.TaskId> activeTasks,
            final Map<StreamsRebalanceData.TaskId, Long> taskOffsetSum
        ) {
            final Map<StreamsRebalanceData.TaskId, Long> lastSentTaskOffsets = lastSentFields.taskOffsets;
            if (lastSentTaskOffsets == null) {
                return false;
            }

            return activeTasks.stream()
                .anyMatch(taskId -> lastSentTaskOffsets.containsKey(taskId) != taskOffsetSum.containsKey(taskId));
        }

        private static List<StreamsGroupHeartbeatRequestData.TaskIds> fromStreamsToHeartbeatRequest(final Set<StreamsRebalanceData.TaskId> tasks) {
            return tasks.stream()
                .collect(
                    Collectors.groupingBy(StreamsRebalanceData.TaskId::subtopologyId,
                        Collectors.mapping(StreamsRebalanceData.TaskId::partitionId, Collectors.toList()))
                )
                .entrySet()
                .stream()
                .map(entry -> {
                    return new StreamsGroupHeartbeatRequestData.TaskIds()
                        .setSubtopologyId(entry.getKey())
                        .setPartitions(entry.getValue());
                })
                .collect(Collectors.toList());
        }

        private static List<StreamsGroupHeartbeatRequestData.Subtopology> fromStreamsToHeartbeatRequest(final Map<String, StreamsRebalanceData.Subtopology> subtopologies) {
            final List<StreamsGroupHeartbeatRequestData.Subtopology> subtopologiesForRequest = new ArrayList<>(subtopologies.size());
            for (final Map.Entry<String, StreamsRebalanceData.Subtopology> subtopology : subtopologies.entrySet()) {
                subtopologiesForRequest.add(fromStreamsToHeartbeatRequest(subtopology.getKey(), subtopology.getValue()));
            }
            subtopologiesForRequest.sort(Comparator.comparing(StreamsGroupHeartbeatRequestData.Subtopology::subtopologyId));
            return subtopologiesForRequest;
        }

        private static StreamsGroupHeartbeatRequestData.Subtopology fromStreamsToHeartbeatRequest(final String subtopologyId,
                                                                                                  final StreamsRebalanceData.Subtopology subtopology) {
            final StreamsGroupHeartbeatRequestData.Subtopology subtopologyData = new StreamsGroupHeartbeatRequestData.Subtopology();
            subtopologyData.setSubtopologyId(subtopologyId);
            ArrayList<String> sortedSourceTopics = new ArrayList<>(subtopology.sourceTopics());
            Collections.sort(sortedSourceTopics);
            subtopologyData.setSourceTopics(sortedSourceTopics);
            ArrayList<String> sortedSinkTopics = new ArrayList<>(subtopology.repartitionSinkTopics());
            Collections.sort(sortedSinkTopics);
            subtopologyData.setRepartitionSinkTopics(sortedSinkTopics);
            subtopologyData.setRepartitionSourceTopics(getRepartitionTopicsInfoFromStreams(subtopology));
            subtopologyData.setStateChangelogTopics(getChangelogTopicsInfoFromStreams(subtopology));
            subtopologyData.setCopartitionGroups(
                getCopartitionGroupsFromStreams(subtopology.copartitionGroups(), subtopologyData));
            return subtopologyData;
        }

        private static List<StreamsGroupHeartbeatRequestData.CopartitionGroup> getCopartitionGroupsFromStreams(final Collection<Set<String>> copartitionGroups,
                                                                                                               final StreamsGroupHeartbeatRequestData.Subtopology subtopologyData) {
            final Map<String, Short> sourceTopicsMap =
                IntStream.range(0, subtopologyData.sourceTopics().size())
                    .boxed()
                    .collect(Collectors.toMap(subtopologyData.sourceTopics()::get, Integer::shortValue));

            final Map<String, Short> repartitionSourceTopics =
                IntStream.range(0, subtopologyData.repartitionSourceTopics().size())
                    .boxed()
                    .collect(
                        Collectors.toMap(x -> subtopologyData.repartitionSourceTopics().get(x).name(),
                            Integer::shortValue));

            return copartitionGroups.stream()
                .map(x -> getCopartitionGroupFromStreams(x, sourceTopicsMap, repartitionSourceTopics))
                .collect(Collectors.toList());
        }

        private static StreamsGroupHeartbeatRequestData.CopartitionGroup getCopartitionGroupFromStreams(final Set<String> topicNames,
                                                                                                        final Map<String, Short> sourceTopicsMap,
                                                                                                        final Map<String, Short> repartitionSourceTopics) {
            StreamsGroupHeartbeatRequestData.CopartitionGroup copartitionGroup = new StreamsGroupHeartbeatRequestData.CopartitionGroup();

            topicNames.forEach(topicName -> {
                if (sourceTopicsMap.containsKey(topicName)) {
                    copartitionGroup.sourceTopics().add(sourceTopicsMap.get(topicName));
                } else if (repartitionSourceTopics.containsKey(topicName)) {
                    copartitionGroup.repartitionSourceTopics()
                        .add(repartitionSourceTopics.get(topicName));
                } else {
                    throw new IllegalStateException(
                        "Source topic not found in subtopology: " + topicName);
                }
            });

            return copartitionGroup;
        }

        private static List<StreamsGroupHeartbeatRequestData.TopicInfo> getRepartitionTopicsInfoFromStreams(final StreamsRebalanceData.Subtopology subtopologyDataFromStreams) {
            final List<StreamsGroupHeartbeatRequestData.TopicInfo> repartitionTopicsInfo = new ArrayList<>();
            for (final Map.Entry<String, StreamsRebalanceData.TopicInfo> repartitionTopic : subtopologyDataFromStreams.repartitionSourceTopics().entrySet()) {
                final StreamsGroupHeartbeatRequestData.TopicInfo repartitionTopicInfo = new StreamsGroupHeartbeatRequestData.TopicInfo();
                repartitionTopicInfo.setName(repartitionTopic.getKey());
                repartitionTopic.getValue().numPartitions().ifPresent(repartitionTopicInfo::setPartitions);
                repartitionTopic.getValue().replicationFactor().ifPresent(repartitionTopicInfo::setReplicationFactor);
                repartitionTopic.getValue().topicConfigs().forEach((k, v) ->
                    repartitionTopicInfo.topicConfigs().add(new StreamsGroupHeartbeatRequestData.KeyValue().setKey(k).setValue(v))
                );
                repartitionTopicsInfo.add(repartitionTopicInfo);
                repartitionTopicInfo.topicConfigs().sort(Comparator.comparing(StreamsGroupHeartbeatRequestData.KeyValue::key));
            }
            repartitionTopicsInfo.sort(Comparator.comparing(StreamsGroupHeartbeatRequestData.TopicInfo::name));
            return repartitionTopicsInfo;
        }

        private static List<StreamsGroupHeartbeatRequestData.TopicInfo> getChangelogTopicsInfoFromStreams(final StreamsRebalanceData.Subtopology subtopologyDataFromStreams) {
            final List<StreamsGroupHeartbeatRequestData.TopicInfo> changelogTopicsInfo = new ArrayList<>();
            for (final Map.Entry<String, StreamsRebalanceData.TopicInfo> changelogTopic : subtopologyDataFromStreams.stateChangelogTopics().entrySet()) {
                final StreamsGroupHeartbeatRequestData.TopicInfo changelogTopicInfo = new StreamsGroupHeartbeatRequestData.TopicInfo();
                changelogTopicInfo.setName(changelogTopic.getKey());
                changelogTopic.getValue().replicationFactor().ifPresent(changelogTopicInfo::setReplicationFactor);
                changelogTopic.getValue().topicConfigs().forEach((k, v) ->
                    changelogTopicInfo.topicConfigs().add(new StreamsGroupHeartbeatRequestData.KeyValue().setKey(k).setValue(v))
                );
                changelogTopicInfo.topicConfigs().sort(Comparator.comparing(StreamsGroupHeartbeatRequestData.KeyValue::key));
                changelogTopicsInfo.add(changelogTopicInfo);
            }
            changelogTopicsInfo.sort(Comparator.comparing(StreamsGroupHeartbeatRequestData.TopicInfo::name));
            return changelogTopicsInfo;
        }
    }

    private final Logger logger;

    private final int maxPollIntervalMs;

    private final CoordinatorRequestManager coordinatorRequestManager;

    private final HeartbeatRequestState heartbeatRequestState;

    private final HeartbeatState heartbeatState;

    private final StreamsMembershipManager membershipManager;

    private final BackgroundEventHandler backgroundEventHandler;

    private final HeartbeatMetricsManager metricsManager;

    private final StreamsRebalanceData streamsRebalanceData;

    private String lastMissingClientTagsDetail = null;

    // The heartbeat request state and the heartbeat state track only this request.
    private NetworkClientDelegate.UnsentRequest latestRequest = null;

    /**
     * Timer for tracking the time since the last consumer poll.  If the timer expires, the consumer will stop
     * sending heartbeat until the next poll.
     */
    private final Timer pollTimer;

    public StreamsGroupHeartbeatRequestManager(final LogContext logContext,
                                               final Time time,
                                               final ConsumerConfig config,
                                               final CoordinatorRequestManager coordinatorRequestManager,
                                               final StreamsMembershipManager membershipManager,
                                               final BackgroundEventHandler backgroundEventHandler,
                                               final Metrics metrics,
                                               final StreamsRebalanceData streamsRebalanceData) {
        this.logger = logContext.logger(getClass());
        this.coordinatorRequestManager = Objects.requireNonNull(
            coordinatorRequestManager,
            "Coordinator request manager cannot be null"
        );
        this.membershipManager = Objects.requireNonNull(
            membershipManager,
            "Streams membership manager cannot be null"
        );
        this.backgroundEventHandler = Objects.requireNonNull(
            backgroundEventHandler,
            "Background event handler cannot be null"
        );
        this.metricsManager = new HeartbeatMetricsManager(
            Objects.requireNonNull(metrics, "Metrics cannot be null")
        );
        this.streamsRebalanceData = Objects.requireNonNull(streamsRebalanceData, "Streams rebalance data cannot be null");
        this.maxPollIntervalMs = config.getInt(CommonClientConfigs.MAX_POLL_INTERVAL_MS_CONFIG);
        long retryBackoffMs = config.getLong(ConsumerConfig.RETRY_BACKOFF_MS_CONFIG);
        long retryBackoffMaxMs = config.getLong(ConsumerConfig.RETRY_BACKOFF_MAX_MS_CONFIG);
        this.heartbeatState = new HeartbeatState(streamsRebalanceData, membershipManager, maxPollIntervalMs, time);
        int requestTimeout = config.getInt(ConsumerConfig.REQUEST_TIMEOUT_MS_CONFIG);
        this.heartbeatRequestState = new HeartbeatRequestState(
            logContext,
            time,
            requestTimeout,
            retryBackoffMs,
            retryBackoffMaxMs,
            RETRY_BACKOFF_JITTER
        );
        this.pollTimer = time.timer(maxPollIntervalMs);
    }

    /**
     * This will build a heartbeat request if one must be sent, determined based on the member
     * state. A heartbeat is sent when all of the following applies:
     * <ol>
     *     <li>Member is part of the consumer group or wants to join it.</li>
     *     <li>The heartbeat interval has expired, or the member is in a state that indicates
     *     that it should heartbeat without waiting for the interval.</li>
     * </ol>
     * This will also determine the maximum wait time until the next poll based on the member's
     * state.
     * <ol>
     *     <li>If the member is without a coordinator or is in a failed state, the timer is set
     *     to Long.MAX_VALUE, as there's no need to send a heartbeat.</li>
     *     <li>If the member cannot send a heartbeat due to either exponential backoff, it will
     *     return the remaining time left on the backoff timer.</li>
     *     <li>If a heartbeat request is in flight and the heartbeat timer has expired, it will
     *     return the retry backoff.</li>
     *     <li>If the member's heartbeat timer has not expired, It will return the remaining time
     *     left on the heartbeat timer.</li>
     *     <li>If the member can send a heartbeat, the timer is set to the current heartbeat interval.</li>
     * </ol>
     *
     * @return {@link org.apache.kafka.clients.consumer.internals.NetworkClientDelegate.PollResult} that includes a
     *         heartbeat request if one must be sent, and the time to wait until the next poll.
     */
    @Override
    public NetworkClientDelegate.PollResult poll(long currentTimeMs) {
        if (coordinatorRequestManager.coordinator().isEmpty() || membershipManager.shouldSkipHeartbeat()) {
            membershipManager.onHeartbeatRequestSkipped();
            maybePropagateCoordinatorFatalErrorEvent();
            return NetworkClientDelegate.PollResult.EMPTY;
        }
        pollTimer.update(currentTimeMs);
        if (pollTimer.isExpired() && !membershipManager.isLeavingGroup()) {
            logger.warn("Consumer poll timeout has expired. This means the time between " +
                "subsequent calls to poll() was longer than the configured max.poll.interval.ms, " +
                "which typically implies that the poll loop is spending too much time processing " +
                "messages. You can address this either by increasing max.poll.interval.ms or by " +
                "reducing the maximum size of batches returned in poll() with max.poll.records.");

            membershipManager.onPollTimerExpired();
            NetworkClientDelegate.UnsentRequest leaveHeartbeat = makeHeartbeatRequestAndLogResponse(currentTimeMs);

            // We can ignore the leave response because we can join before or after receiving the response.
            heartbeatRequestState.reset();
            heartbeatState.reset();
            return new NetworkClientDelegate.PollResult(heartbeatRequestState.heartbeatIntervalMs(), Collections.singletonList(leaveHeartbeat));
        }

        boolean isMemberInLeaving = membershipManager.state() == MemberState.LEAVING;
        if (isMemberInLeaving && membershipManager.shouldSkipLeaveHeartbeat()) {
            logOnSkipLeaveHeartbeat();
            membershipManager.onHeartbeatRequestSkipped();
            return EMPTY;
        }

        // Case 1: The member state is LEAVING.
        boolean heartbeatNow = isMemberInLeaving ||
            // Case 2: The member state indicates it should send a heartbeat without waiting for the interval,
            // and there is no heartbeat request currently in-flight
            membershipManager.shouldHeartbeatNow() && !heartbeatRequestState.requestInFlight();

        if (heartbeatNow || heartbeatRequestState.canSendRequest(currentTimeMs)) {
            NetworkClientDelegate.UnsentRequest request = makeHeartbeatRequestAndHandleResponse(currentTimeMs);
            return new NetworkClientDelegate.PollResult(heartbeatRequestState.heartbeatIntervalMs(), Collections.singletonList(request));
        } else {
            return new NetworkClientDelegate.PollResult(heartbeatRequestState.timeToNextHeartbeatMs(currentTimeMs));
        }
    }

    /**
     * Generate a heartbeat request to leave the group if the state is still LEAVING when this is
     * called to close the consumer.
     * <p/>
     * Note that when closing the consumer, even though an event to Unsubscribe is generated
     * (triggers callbacks and sends leave group), it could be the case that the Unsubscribe event
     * processing does not complete in time and moves on to close the managers (ex. calls to
     * close with zero timeout). So we could end up on this pollOnClose with the member in
     * {@link MemberState#PREPARE_LEAVING} (ex. app thread did not have the time to process the
     * event to execute callbacks), or {@link MemberState#LEAVING} (ex. the leave request could
     * not be sent due to coordinator not available at that time). In all cases, the pollOnClose
     * will be triggered right before sending the final requests, so we ensure that we generate
     * the request to leave if needed.
     *
     * @param currentTimeMs The current system time in milliseconds at which the method was called
     * @return PollResult containing the request to send
     */
    @Override
    public NetworkClientDelegate.PollResult pollOnClose(long currentTimeMs) {
        if (membershipManager.isLeavingGroup()) {
            if (!membershipManager.shouldSkipLeaveHeartbeat()) {
                NetworkClientDelegate.UnsentRequest request = makeHeartbeatRequestAndLogResponse(currentTimeMs);
                return new NetworkClientDelegate.PollResult(heartbeatRequestState.heartbeatIntervalMs(), List.of(request));
            }
            logOnSkipLeaveHeartbeat();
            return EMPTY;
        }
        return EMPTY;
    }

    public StreamsMembershipManager membershipManager() {
        return membershipManager;
    }

    /**
     * Returns the delay for which the application thread can safely wait before it should be responsive
     * to results from the request managers. For example, the subscription state can change when heartbeats
     * are sent, so blocking for longer than the heartbeat interval might mean the application thread is not
     * responsive to changes.
     *
     * <p>Similarly, we may have to unblock the application thread to send a {@link AsyncPollEvent} to make sure
     * our poll timer will not expire while we are polling.
     *
     * <p>When the member is {@link MemberState#UNSUBSCRIBED} or {@link MemberState#FATAL}, no heartbeat will be
     * sent, so this returns {@code Long.MAX_VALUE} and does not bound the application thread's wait. Otherwise, if
     * the poll timer has expired this returns 0. If the coordinator is unknown or heartbeats are skipped (e.g.
     * {@link MemberState#FENCED} or {@link MemberState#STALE}), this returns the retry backoff so the application
     * thread stays responsive without busy-spinning.
     */
    @Override
    public long maximumTimeToWait(long currentTimeMs) {
        pollTimer.update(currentTimeMs);
        MemberState state = membershipManager.state();
        // No heartbeat can be sent in these states: UNSUBSCRIBED has nothing to heartbeat for,
        // and FATAL is terminal. handleFatalFailure() enqueues the fatal error but does not wake the
        // application thread, so if the error is enqueued after the application thread has drained
        // the background events, it is surfaced on the next poll, consistent with
        // AbstractHeartbeatRequestManager.
        if (state == MemberState.UNSUBSCRIBED || state == MemberState.FATAL) {
            return Long.MAX_VALUE;
        }
        if (pollTimer.isExpired()) {
            return 0L;
        }
        // A heartbeat is only sent when the coordinator is known; poll() returns EMPTY otherwise
        // (see the guard at the top of poll()). If the coordinator is unavailable (for example,
        // while bootstrap DNS resolution is still in progress), the
        // shouldNotWaitForHeartbeatInterval() check would return 0 whenever the member wants to
        // (re)join. Because no heartbeat can be sent until the coordinator is discovered, the
        // condition remains true and both the application and network threads end up busy-spinning.
        // Wait a retry backoff to keep the application thread responsive without busy-spinning.
        if (coordinatorRequestManager.coordinator().isEmpty() || membershipManager.shouldSkipHeartbeat()) {
            return heartbeatRequestState.retryBackoffMs();
        }
        if (membershipManager.shouldNotWaitForHeartbeatInterval() && !heartbeatRequestState.requestInFlight()) {
            return 0L;
        }
        return Math.min(pollTimer.remainingMs() / 2, heartbeatRequestState.timeToNextHeartbeatMs(currentTimeMs));
    }

    public void resetPollTimer(final long pollMs) {
        pollTimer.update(pollMs);
        if (pollTimer.isExpired()) {
            logger.warn("Time between subsequent calls to poll() was longer than the configured " +
                    "max.poll.interval.ms, exceeded approximately by {} ms. Member {} will rejoin the group now.",
                pollTimer.isExpiredBy(), membershipManager.memberId());
            membershipManager.maybeRejoinStaleMember();
        }
        pollTimer.reset(maxPollIntervalMs);
    }

    private void maybePropagateCoordinatorFatalErrorEvent() {
        coordinatorRequestManager.getAndClearFatalError()
            .ifPresent(fatalError -> backgroundEventHandler.add(new ErrorEvent(fatalError)));
    }

    private NetworkClientDelegate.UnsentRequest makeHeartbeatRequestAndLogResponse(final long currentTimeMs) {
        return makeHeartbeatRequest(currentTimeMs).whenComplete((response, exception) -> {
            if (response != null) {
                metricsManager.recordRequestLatency(response.requestLatencyMs());
                Errors error = Errors.forCode(((StreamsGroupHeartbeatResponse) response.responseBody()).data().errorCode());
                if (error == Errors.NONE)
                    logger.debug("StreamsGroupHeartbeatRequest responded successfully: {}", response);
                else
                    logger.error("StreamsGroupHeartbeatRequest failed because of {}: {}", error, response);
            } else {
                logger.error("StreamsGroupHeartbeatRequest failed because of unexpected exception.", exception);
            }
        });
    }

    private NetworkClientDelegate.UnsentRequest makeHeartbeatRequestAndHandleResponse(final long currentTimeMs) {
        // The member epoch is set to the leave epoch before the heartbeat to leave is built.
        final boolean isLeaveRequest = membershipManager.memberEpoch() < 0;
        NetworkClientDelegate.UnsentRequest request = makeHeartbeatRequest(currentTimeMs);
        return request.whenComplete((response, exception) -> {
            // Handle unexpected errors when processing a HB response, so that
            // the member moves to a fatal state and the error reaches the application.
            final long completionTimeMs = request.handler().completionTimeMs();
            try {
                if (isLeaveRequest && request != latestRequest) {
                    onLeaveResultAfterNewerRequest(response, exception);
                } else if (response != null) {
                    metricsManager.recordRequestLatency(response.requestLatencyMs());
                    onResponse((StreamsGroupHeartbeatResponse) response.responseBody(), completionTimeMs, isLeaveRequest);
                } else {
                    onFailure(exception, completionTimeMs, isLeaveRequest);
                }
            } catch (Throwable t) {
                onUnexpectedResponseHandlingError(t, completionTimeMs);
            }
        });
    }

    /**
     * Handle an unexpected error thrown while handling a heartbeat response or a heartbeat request
     * failure. This would be the case of a bug on the client or an unexpected/buggy response from the broker.
     * The member transitions to {@link MemberState#FATAL} and the error is propagated to the application
     * (just like any other fatal heartbeat error).
     */
    private void onUnexpectedResponseHandlingError(final Throwable error, final long currentTimeMs) {
        final String errorMessage = "Unexpected error while handling StreamsGroupHeartbeatRequest";
        logger.error(errorMessage, error);
        try {
            // Record the attempt as failed only if handling did not get to record it, so that the
            // request is not left in flight.
            if (heartbeatRequestState.requestInFlight()) {
                heartbeatRequestState.onFailedAttempt(currentTimeMs);
            }
            heartbeatState.reset();
            handleFatalFailure(new KafkaException(errorMessage, error));
            membershipManager.onFatalHeartbeatFailure(false);
        } catch (final Throwable t) {
            logger.error("Unexpected error while failing the member after an unexpected error handling "
                + "StreamsGroupHeartbeatRequest", t);
        }
    }

    private NetworkClientDelegate.UnsentRequest makeHeartbeatRequest(final long currentTimeMs) {
        NetworkClientDelegate.UnsentRequest request = new NetworkClientDelegate.UnsentRequest(
            new StreamsGroupHeartbeatRequest.Builder(this.heartbeatState.buildRequestData()),
            coordinatorRequestManager.coordinator()
        );
        latestRequest = request;
        heartbeatRequestState.onSendAttempt(currentTimeMs);
        membershipManager.onHeartbeatRequestGenerated();
        metricsManager.recordHeartbeatSentMs(currentTimeMs);
        heartbeatRequestState.resetTimer();
        return request;
    }

    private void onResponse(final StreamsGroupHeartbeatResponse response, long currentTimeMs, final boolean isLeaveRequest) {
        if (Errors.forCode(response.data().errorCode()) == Errors.NONE) {
            onSuccessResponse(response, currentTimeMs);
        } else if (isLeaveRequest) {
            onLeaveErrorResponse(response, currentTimeMs);
        } else {
            onErrorResponse(response, currentTimeMs);
        }
    }

    private void onLeaveResultAfterNewerRequest(final ClientResponse response, final Throwable exception) {
        // The member subscribed again and sent a newer heartbeat before the leave completed. The request
        // tracking and the heartbeat state belong to the newer heartbeat, so the result of the leave is ignored.
        final Object result = response != null
            ? Errors.forCode(((StreamsGroupHeartbeatResponse) response.responseBody()).data().errorCode())
            : exception;
        logger.info("Ignoring result {} of the StreamsGroupHeartbeatRequest to leave the group {} because a newer " +
            "heartbeat was sent", result, membershipManager.groupId());
    }

    private void onLeaveErrorResponse(final StreamsGroupHeartbeatResponse response, final long currentTimeMs) {
        heartbeatState.reset();
        heartbeatRequestState.onFailedAttempt(currentTimeMs);
        // The member may have subscribed again before this response arrives, so errors in
        // the response to the leave must not affect the current membership.
        logger.info("StreamsGroupHeartbeatRequest to leave the group {} failed due to {}: {}",
            membershipManager.groupId(), Errors.forCode(response.data().errorCode()), response.data().errorMessage());
        membershipManager.onFatalHeartbeatFailure(true);
    }

    private void onSuccessResponse(final StreamsGroupHeartbeatResponse response, final long currentTimeMs) {
        final StreamsGroupHeartbeatResponseData data = response.data();

        final List<String> unknownStatuses = unknownStatuses(data.status());
        if (!unknownStatuses.isEmpty()) {
            final String errorMessage = String.format(
                "The group coordinator returned status %s in the Streams group heartbeat response, which this client "
                    + "cannot interpret; it knows the status codes %s. A status code must not be sent to a client that "
                    + "cannot interpret it, so this is a bug on the group coordinator.",
                unknownStatuses,
                StreamsGroupHeartbeatResponse.Status.knownCodes()
            );
            logger.error(errorMessage);
            heartbeatRequestState.onFailedAttempt(currentTimeMs);
            heartbeatState.reset();
            handleFatalFailure(new KafkaException(errorMessage));
            membershipManager.onFatalHeartbeatFailure(false);
            return;
        }

        heartbeatRequestState.updateHeartbeatIntervalMs(data.heartbeatIntervalMs());
        heartbeatRequestState.onSuccessfulAttempt(currentTimeMs);
        heartbeatState.setEndpointInformationEpoch(data.endpointInformationEpoch());
        // A leaving member's response carries no group configuration (the fields hold protocol defaults), so do not
        // log or store it while shutting down. Normal responses have memberEpoch >= 0; leave responses use the
        // negative leave sentinels (fenced members take the error path instead). Log only when a value changes, to
        // avoid repeating it on every heartbeat: this fires on first receipt (values start unset) and on any later change.
        if (data.memberEpoch() >= 0) {
            if (data.heartbeatIntervalMs() != streamsRebalanceData.heartbeatIntervalMs()
                    || data.taskOffsetIntervalMs() != streamsRebalanceData.taskOffsetIntervalMs()
                    || data.acceptableRecoveryLag() != streamsRebalanceData.acceptableRecoveryLag()) {
                logger.info("Received Streams group configuration from the group coordinator: "
                        + "heartbeatIntervalMs={}, taskOffsetIntervalMs={}, acceptableRecoveryLag={}",
                    describeConfig(data.heartbeatIntervalMs(), 1),
                    describeConfig(data.taskOffsetIntervalMs(), 1),
                    describeConfig(data.acceptableRecoveryLag(), 0));
            }
            streamsRebalanceData.setHeartbeatIntervalMs(data.heartbeatIntervalMs());
            streamsRebalanceData.setTaskOffsetIntervalMs(data.taskOffsetIntervalMs());
            streamsRebalanceData.setAcceptableRecoveryLag(data.acceptableRecoveryLag());
        }

        if (data.topologyDescriptionRequired() && streamsRebalanceData.wireTopologyDescription() != null) {
            logger.info("Broker requested topology description push");
            streamsRebalanceData.setTopologyPushRequired(true);
        }

        if (data.partitionsByUserEndpoint() != null) {
            streamsRebalanceData.setPartitionsByHost(convertHostInfoMap(data));
        }

        maybeLogStatuses(data.status());

        membershipManager.onHeartbeatSuccess(response);
    }

    private static List<String> unknownStatuses(final List<StreamsGroupHeartbeatResponseData.Status> statuses) {
        if (statuses == null) {
            return List.of();
        }
        return statuses.stream()
            .filter(status -> !StreamsGroupHeartbeatResponse.Status.isKnownCode(status.statusCode()))
            .sorted(Comparator.comparing(StreamsGroupHeartbeatResponseData.Status::statusCode))
            .map(status -> "(" + status.statusCode() + ") " + status.statusDetail())
            .collect(Collectors.toList());
    }

    private void maybeLogStatuses(final List<StreamsGroupHeartbeatResponseData.Status> statuses) {
        if (statuses == null) {
            return;
        }
        streamsRebalanceData.setStatuses(statuses);
        // The broker recomputes and returns the full set of statuses on every heartbeat, so a response without a
        // MISSING_CLIENT_TAGS status means the condition no longer holds.
        boolean hasMissingClientTagsStatus = false;
        List<String> statusesToLog = new ArrayList<>();
        for (StreamsGroupHeartbeatResponseData.Status status : statuses) {
            if (status.statusCode() == StreamsGroupHeartbeatResponse.Status.MISSING_CLIENT_TAGS.code()) {
                hasMissingClientTagsStatus = true;
                if (!status.statusDetail().equals(lastMissingClientTagsDetail)) {
                    lastMissingClientTagsDetail = status.statusDetail();
                    statusesToLog.add("(" + status.statusCode() + ") " + status.statusDetail());
                }
            } else {
                statusesToLog.add("(" + status.statusCode() + ") " + status.statusDetail());
            }
        }
        // Reset the de-duplication marker once the MISSING_CLIENT_TAGS status clears, so that a later recurrence
        // (even with the same detail) is logged again rather than silently suppressed.
        if (!hasMissingClientTagsStatus) {
            lastMissingClientTagsDetail = null;
        }
        if (!statusesToLog.isEmpty()) {
            logger.warn("Membership is in the following statuses: {}", String.join(", ", statusesToLog));
        }
    }

    // Renders a coordinator-provided config value for logging, or a note when the broker did not provide it. An older
    // broker leaves these at their protocol defaults (intervals 0, acceptableRecoveryLag -1); a value below minValid
    // means "not provided".
    private static String describeConfig(final long value, final long minValid) {
        return value < minValid ? "not provided (older broker)" : Long.toString(value);
    }

    private void onErrorResponse(final StreamsGroupHeartbeatResponse response, final long currentTimeMs) {
        final Errors error = Errors.forCode(response.data().errorCode());
        final String errorMessage = response.data().errorMessage();

        heartbeatState.reset();
        this.heartbeatRequestState.onFailedAttempt(currentTimeMs);

        switch (error) {
            case NOT_COORDINATOR:
                logInfo(
                    String.format("StreamsGroupHeartbeatRequest failed because the group coordinator %s is incorrect. " +
                        "Will attempt to find the coordinator again and retry", coordinatorRequestManager.coordinator()),
                    response,
                    currentTimeMs
                );
                coordinatorRequestManager.markCoordinatorUnknown(errorMessage, currentTimeMs);
                // Skip backoff so that the next HB is sent as soon as the new coordinator is discovered
                heartbeatRequestState.reset();
                break;

            case COORDINATOR_NOT_AVAILABLE:
                logInfo(
                    String.format("StreamsGroupHeartbeatRequest failed because the group coordinator %s is not available. " +
                        "Will attempt to find the coordinator again and retry", coordinatorRequestManager.coordinator()),
                    response,
                    currentTimeMs
                );
                coordinatorRequestManager.markCoordinatorUnknown(errorMessage, currentTimeMs);
                // Skip backoff so that the next HB is sent as soon as the new coordinator is discovered
                heartbeatRequestState.reset();
                break;

            case COORDINATOR_LOAD_IN_PROGRESS:
                logInfo(
                    String.format("StreamsGroupHeartbeatRequest failed because the group coordinator %s is still loading. " +
                    "Will retry", coordinatorRequestManager.coordinator()),
                    response,
                    currentTimeMs
                );
                break;

            case GROUP_AUTHORIZATION_FAILED:
                GroupAuthorizationException exception =
                    GroupAuthorizationException.forGroupId(membershipManager.groupId());
                logger.error("StreamsGroupHeartbeatRequest failed due to group authorization failure: {}",
                    exception.getMessage());
                handleFatalFailure(error.exception(exception.getMessage()));
                break;

            case TOPIC_AUTHORIZATION_FAILED:
                logger.error("StreamsGroupHeartbeatRequest failed for member {} with state {} due to {}: {}",
                    membershipManager.memberId(), membershipManager.state(), error, errorMessage);
                // Propagate auth error received in HB so that it's returned on poll.
                // Member should stay in its current state so it can recover if ever the missing ACLs are added.
                backgroundEventHandler.add(new ErrorEvent(error.exception()));
                break;

            case INVALID_REQUEST:
            case GROUP_MAX_SIZE_REACHED:
            case STREAMS_INVALID_TOPOLOGY:
            case STREAMS_INVALID_TOPOLOGY_EPOCH:
            case STREAMS_TOPOLOGY_FENCED:
            case UNRELEASED_INSTANCE_ID:
                logger.error("StreamsGroupHeartbeatRequest failed due to {}: {}", error, errorMessage);
                handleFatalFailure(error.exception(errorMessage));
                break;

            case FENCED_INSTANCE_ID:
                logger.error("StreamsGroupHeartbeatRequest failed because instance id {} is fenced: {}. " +
                        "Check for another Streams instance using the same group instance id.",
                    membershipManager.groupInstanceId().get(), errorMessage);
                handleFatalFailure(error.exception(errorMessage));
                break;

            case FENCED_MEMBER_EPOCH:
                logInfo(
                    String.format("StreamsGroupHeartbeatRequest failed for member %s because epoch %s is fenced.",
                        membershipManager.memberId(), membershipManager.memberEpoch()),
                    response,
                    currentTimeMs
                );
                membershipManager.onFenced();
                // Skip backoff so that a next HB to rejoin is sent as soon as the fenced member releases its assignment
                heartbeatRequestState.reset();
                streamsRebalanceData.setTopologyPushRequired(false);
                break;

            case UNKNOWN_MEMBER_ID:
                logInfo(
                    String.format("StreamsGroupHeartbeatRequest failed because member %s is unknown.",
                        membershipManager.memberId()),
                    response,
                    currentTimeMs
                );
                membershipManager.onFenced();
                // Skip backoff so that a next HB to rejoin is sent as soon as the fenced member releases its assignment
                heartbeatRequestState.reset();
                streamsRebalanceData.setTopologyPushRequired(false);
                break;

            case UNSUPPORTED_VERSION:
                logger.error("StreamsGroupHeartbeatRequest failed due to {}: {}", error, UNSUPPORTED_VERSION_ERROR_MESSAGE);
                handleFatalFailure(error.exception(UNSUPPORTED_VERSION_ERROR_MESSAGE));
                break;

            default:
                logger.error("StreamsGroupHeartbeatRequest failed due to unexpected error {}: {}", error, errorMessage);
                handleFatalFailure(error.exception(errorMessage));
        }
        membershipManager.onFatalHeartbeatFailure(false);
    }

    private void logInfo(final String message,
                         final StreamsGroupHeartbeatResponse response,
                         final long currentTimeMs) {
        logger.info("{} in {}ms: {}",
            message,
            heartbeatRequestState.remainingBackoffMs(currentTimeMs),
            response.data().errorMessage());
    }

    private void onFailure(final Throwable exception, final long responseTimeMs, final boolean isLeaveRequest) {
        heartbeatRequestState.onFailedAttempt(responseTimeMs);
        heartbeatState.reset();
        if (exception instanceof RetriableException) {
            coordinatorRequestManager.handleCoordinatorDisconnect(exception, responseTimeMs);
            String message = String.format("StreamsGroupHeartbeatRequest failed because of a retriable exception. Will retry in %s ms: %s",
                heartbeatRequestState.remainingBackoffMs(responseTimeMs),
                exception.getMessage());
            logger.debug(message);
            membershipManager.onRetriableHeartbeatFailure(isLeaveRequest);
        } else {
            if (exception instanceof UnsupportedVersionException) {
                logger.error("StreamsGroupHeartbeatRequest failed because of an unsupported version exception: {}",
                    exception.getMessage());
                handleFatalFailure(new UnsupportedVersionException(UNSUPPORTED_VERSION_ERROR_MESSAGE));
            } else {
                logger.error("StreamsGroupHeartbeatRequest failed because of a fatal exception while sending request: {}",
                    exception.getMessage());
                handleFatalFailure(exception);
            }
            membershipManager.onFatalHeartbeatFailure(isLeaveRequest);
        }
    }

    private void handleFatalFailure(Throwable error) {
        backgroundEventHandler.add(new ErrorEvent(error));
        membershipManager.transitionToFatal();
    }

    private static Map<StreamsRebalanceData.HostInfo, StreamsRebalanceData.EndpointPartitions> convertHostInfoMap(
            final StreamsGroupHeartbeatResponseData data) {
        Map<StreamsRebalanceData.HostInfo, StreamsRebalanceData.EndpointPartitions> partitionsByHost = new HashMap<>();
        data.partitionsByUserEndpoint().forEach(endpoint -> {
            List<TopicPartition> activeTopicPartitions = getTopicPartitionList(endpoint.activePartitions());
            List<TopicPartition> standbyTopicPartitions = getTopicPartitionList(endpoint.standbyPartitions());
            StreamsGroupHeartbeatResponseData.Endpoint userEndpoint = endpoint.userEndpoint();
            StreamsRebalanceData.HostInfo hostInfo = new StreamsRebalanceData.HostInfo(userEndpoint.host(), userEndpoint.port());
            partitionsByHost.merge(
                hostInfo,
                new StreamsRebalanceData.EndpointPartitions(activeTopicPartitions, standbyTopicPartitions),
                (existing, newPartitions) -> {
                    List<TopicPartition> mergedActive = new ArrayList<>(existing.activePartitions());
                    mergedActive.addAll(newPartitions.activePartitions());
                    List<TopicPartition> mergedStandby = new ArrayList<>(existing.standbyPartitions());
                    mergedStandby.addAll(newPartitions.standbyPartitions());
                    return new StreamsRebalanceData.EndpointPartitions(mergedActive, mergedStandby);
                }
            );
        });
        return partitionsByHost;
    }

    private void logOnSkipLeaveHeartbeat() {
        logger.info("Dynamic member {} skipping leave heartbeat (operation=REMAIN_IN_GROUP). " +
                "The broker will remove the member from the group via session timeout.",
            membershipManager.memberId());
    }

    static List<TopicPartition> getTopicPartitionList(List<StreamsGroupHeartbeatResponseData.TopicPartition> topicPartitions) {
        return topicPartitions.stream()
                .flatMap(partition ->
                        partition.partitions().stream().map(partitionId -> new TopicPartition(partition.topic(), partitionId)))
                // toUnmodifiableList rather than toList, so that List.copyOf in EndpointPartitions is a no-op
                .collect(Collectors.toUnmodifiableList());
    }

}
