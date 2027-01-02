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
package kafka.server.share;

import kafka.server.ReplicaManager;

import org.apache.kafka.clients.consumer.AcknowledgeType;
import org.apache.kafka.common.TopicIdPartition;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.FencedStateEpochException;
import org.apache.kafka.common.errors.GroupIdNotFoundException;
import org.apache.kafka.common.errors.LeaderNotAvailableException;
import org.apache.kafka.common.errors.NotLeaderOrFollowerException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.apache.kafka.common.message.ShareAcknowledgeResponseData;
import org.apache.kafka.common.message.ShareFetchResponseData.PartitionData;
import org.apache.kafka.common.message.TxnShareAcknowledgeRequestData.AcknowledgementBatch;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.requests.ShareRequestMetadata;
import org.apache.kafka.common.utils.Time;
import org.apache.kafka.common.utils.internals.ImplicitLinkedHashCollection;
import org.apache.kafka.coordinator.group.modern.share.ShareGroupConfigProvider;
import org.apache.kafka.server.common.ShareVersion;
import org.apache.kafka.server.partition.PartitionListener;
import org.apache.kafka.server.share.CachedSharePartition;
import org.apache.kafka.server.share.LogReader;
import org.apache.kafka.server.share.PartitionMetadataProvider;
import org.apache.kafka.server.share.ShareGroupListener;
import org.apache.kafka.server.share.SharePartitionKey;
import org.apache.kafka.server.share.acknowledge.ShareAcknowledgementBatch;
import org.apache.kafka.server.share.context.FinalContext;
import org.apache.kafka.server.share.context.ShareFetchContext;
import org.apache.kafka.server.share.context.ShareSessionContext;
import org.apache.kafka.server.share.dlq.ShareGroupDLQManager;
import org.apache.kafka.server.share.fetch.DelayedShareFetchGroupKey;
import org.apache.kafka.server.share.fetch.DelayedShareFetchKey;
import org.apache.kafka.server.share.fetch.DelayedShareFetchPartitionKey;
import org.apache.kafka.server.share.fetch.ShareFetch;
import org.apache.kafka.server.share.metrics.ShareGroupMetrics;
import org.apache.kafka.server.share.persister.Persister;
import org.apache.kafka.server.share.session.ShareSession;
import org.apache.kafka.server.share.session.ShareSessionCache;
import org.apache.kafka.server.share.session.ShareSessionKey;
import org.apache.kafka.server.storage.log.FetchParams;
import org.apache.kafka.server.util.timer.SystemTimer;
import org.apache.kafka.server.util.timer.SystemTimerReaper;
import org.apache.kafka.server.util.timer.Timer;
import org.apache.kafka.server.util.timer.TimerTask;
import org.apache.kafka.storage.log.metrics.BrokerTopicStats;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.function.BiConsumer;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Supplier;

/**
 * The SharePartitionManager is responsible for managing the SharePartitions and ShareSessions.
 * It is responsible for fetching messages from the log and acknowledging the messages.
 */
public class SharePartitionManager implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(SharePartitionManager.class);

    /**
     * The partition cache is used to store the SharePartition objects for each share group topic-partition.
     */
    private final SharePartitionCache partitionCache;

    /**
     * The acknowledge type of offsets which have no record.
     */
    private static final byte GAP = 0;

    /**
     * The replica manager is used to fetch messages from the log.
     */
    private final ReplicaManager replicaManager;

    /**
     * The log reader is used to read records from the log.
     */
    private final LogReader logReader;

    /**
     * The metadata provider is used to resolve metadata for partition.
     */
    private final PartitionMetadataProvider metadataProvider;

    /**
     * The delayed request notifier is used to complete delayed share fetch requests.
     */
    private final Consumer<DelayedShareFetchKey> delayedRequestNotifier;

    /**
     * The time instance is used to get the current time.
     */
    private final Time time;

    /**
     * The share session cache stores the share sessions.
     */
    private final ShareSessionCache cache;

    /**
     * The provider used to retrieve share group dynamic configuration values.
     */
    private final ShareGroupConfigProvider configProvider;

    /**
     * The default record lock duration is the time in milliseconds that a record lock is held for.
     * This default value can be overridden by a group-specific configuration.
     */
    private final int defaultRecordLockDurationMs;

    /**
     * The timer is used to schedule the records lock timeout.
     */
    private final Timer timer;

    /**
     * The max in flight records is the maximum number of records that can be in flight at any one time per share-partition.
     */
    private final int maxInFlightRecords;

    /**
     * The max delivery count is the maximum number of times a message can be delivered before it is considered to be archived.
     */
    private final int maxDeliveryCount;
    /**
     * The max wait time for a share fetch request having remote storage fetch.
     */
    private final long remoteFetchMaxWaitMs;

    /**
     * The persister is used to persist the share partition state.
     */
    private final Persister persister;

    /**
     * Class with methods to record share group metrics.
     */
    private final ShareGroupMetrics shareGroupMetrics;

    /**
     * The broker topic stats is used to record the broker topic metrics for share group.
     */
    private final BrokerTopicStats brokerTopicStats;

    /**
     * Supplier indicating whether DLQ support is enabled.
     */
    private final Supplier<Boolean> shareGroupDlqEnableSupplier;

    /**
     * Reference to the DLQ manager implementation.
     */
    private final ShareGroupDLQManager shareGroupDLQManager;
    private final BooleanSupplier transactionalAcksEnabled;
    private boolean transactionalAcksActive;

    @SuppressWarnings("ParameterNumber")
    public SharePartitionManager(
        ReplicaManager replicaManager,
        LogReader logReader,
        PartitionMetadataProvider metadataProvider,
        Consumer<DelayedShareFetchKey> delayedRequestNotifier,
        Time time,
        ShareSessionCache cache,
        int defaultRecordLockDurationMs,
        int maxDeliveryCount,
        int maxInFlightRecords,
        long remoteFetchMaxWaitMs,
        Persister persister,
        ShareGroupConfigProvider configProvider,
        ShareGroupMetrics shareGroupMetrics,
        BrokerTopicStats brokerTopicStats,
        Supplier<Boolean> shareGroupDlqEnableSupplier,
        ShareGroupDLQManager shareGroupDLQManager,
        BooleanSupplier transactionalAcksEnabled
    ) {
        this(replicaManager,
            logReader,
            metadataProvider,
            delayedRequestNotifier,
            time,
            cache,
            new SharePartitionCache(),
            defaultRecordLockDurationMs,
            maxDeliveryCount,
            maxInFlightRecords,
            remoteFetchMaxWaitMs,
            persister,
            configProvider,
            shareGroupMetrics,
            brokerTopicStats,
            shareGroupDlqEnableSupplier,
            shareGroupDLQManager,
            transactionalAcksEnabled
        );
    }

    @SuppressWarnings("ParameterNumber")
    private SharePartitionManager(
        ReplicaManager replicaManager,
        LogReader logReader,
        PartitionMetadataProvider metadataProvider,
        Consumer<DelayedShareFetchKey> delayedRequestNotifier,
        Time time,
        ShareSessionCache cache,
        SharePartitionCache partitionCache,
        int defaultRecordLockDurationMs,
        int maxDeliveryCount,
        int maxInFlightRecords,
        long remoteFetchMaxWaitMs,
        Persister persister,
        ShareGroupConfigProvider configProvider,
        ShareGroupMetrics shareGroupMetrics,
        BrokerTopicStats brokerTopicStats,
        Supplier<Boolean> shareGroupDlqEnableSupplier,
        ShareGroupDLQManager shareGroupDLQManager,
        BooleanSupplier transactionalAcksEnabled
    ) {
        this(replicaManager,
            logReader,
            metadataProvider,
            delayedRequestNotifier,
            time,
            cache,
            partitionCache,
            defaultRecordLockDurationMs,
            new SystemTimerReaper("share-group-lock-timeout-reaper",
                new SystemTimer("share-group-lock-timeout")),
            maxDeliveryCount,
            maxInFlightRecords,
            remoteFetchMaxWaitMs,
            persister,
            configProvider,
            shareGroupMetrics,
            brokerTopicStats,
            shareGroupDlqEnableSupplier,
            shareGroupDLQManager,
            transactionalAcksEnabled
        );
    }

    // Visible for testing.
    @SuppressWarnings("ParameterNumber")
    SharePartitionManager(
            ReplicaManager replicaManager,
            LogReader logReader,
            PartitionMetadataProvider metadataProvider,
            Consumer<DelayedShareFetchKey> delayedRequestNotifier,
            Time time,
            ShareSessionCache cache,
            SharePartitionCache partitionCache,
            int defaultRecordLockDurationMs,
            Timer timer,
            int maxDeliveryCount,
            int maxInFlightRecords,
            long remoteFetchMaxWaitMs,
            Persister persister,
            ShareGroupConfigProvider configProvider,
            ShareGroupMetrics shareGroupMetrics,
            BrokerTopicStats brokerTopicStats,
            Supplier<Boolean> shareGroupDlqEnableSupplier,
            ShareGroupDLQManager shareGroupDLQManager
    ) {
        this(replicaManager, logReader, metadataProvider, delayedRequestNotifier, time, cache, partitionCache,
            defaultRecordLockDurationMs, timer, maxDeliveryCount, maxInFlightRecords, remoteFetchMaxWaitMs,
            persister, configProvider, shareGroupMetrics, brokerTopicStats, shareGroupDlqEnableSupplier,
            shareGroupDLQManager, () -> false);
    }

    @SuppressWarnings("ParameterNumber")
    private SharePartitionManager(
            ReplicaManager replicaManager,
            LogReader logReader,
            PartitionMetadataProvider metadataProvider,
            Consumer<DelayedShareFetchKey> delayedRequestNotifier,
            Time time,
            ShareSessionCache cache,
            SharePartitionCache partitionCache,
            int defaultRecordLockDurationMs,
            Timer timer,
            int maxDeliveryCount,
            int maxInFlightRecords,
            long remoteFetchMaxWaitMs,
            Persister persister,
            ShareGroupConfigProvider configProvider,
            ShareGroupMetrics shareGroupMetrics,
            BrokerTopicStats brokerTopicStats,
            Supplier<Boolean> shareGroupDlqEnableSupplier,
            ShareGroupDLQManager shareGroupDLQManager,
            BooleanSupplier transactionalAcksEnabled
    ) {
        this.replicaManager = replicaManager;
        this.logReader = logReader;
        this.metadataProvider = metadataProvider;
        this.delayedRequestNotifier = delayedRequestNotifier;
        this.time = time;
        this.cache = cache;
        this.partitionCache = partitionCache;
        this.defaultRecordLockDurationMs = defaultRecordLockDurationMs;
        this.timer = timer;
        this.maxDeliveryCount = maxDeliveryCount;
        this.maxInFlightRecords = maxInFlightRecords;
        this.remoteFetchMaxWaitMs = remoteFetchMaxWaitMs;
        this.persister = persister;
        this.configProvider = configProvider;
        this.shareGroupMetrics = shareGroupMetrics;
        this.brokerTopicStats = brokerTopicStats;
        this.cache.registerShareGroupListener(new ShareGroupListenerImpl());
        this.shareGroupDlqEnableSupplier = shareGroupDlqEnableSupplier;
        this.shareGroupDLQManager = shareGroupDLQManager;
        this.transactionalAcksEnabled = transactionalAcksEnabled;
    }

    /**
     * The fetch messages method is used to fetch messages from the log for the specified topic-partitions.
     * The method returns a future that will be completed with the fetched messages.
     *
     * @param groupId The group id, this is used to identify the share group.
     * @param memberId The member id, generated by the group-coordinator, this is used to identify the client.
     * @param shareAcquireMode The share acquire mode from the share fetch request.
     * @param fetchParams The fetch parameters from the share fetch request.
     * @param maxFetchRecords The maximum number of records to fetch.
     * @param batchSize The number of records per acquired records batch.
     * @param topicIdPartitions The topic partitions to fetch for.
     *
     * @return A future that will be completed with the fetched messages.
     */
    public CompletableFuture<Map<TopicIdPartition, PartitionData>> fetchMessages(
        String groupId,
        String memberId,
        FetchParams fetchParams,
        byte shareAcquireMode,
        int maxFetchRecords,
        int batchSize,
        List<TopicIdPartition> topicIdPartitions
    ) {
        log.trace("Fetch request for topicIdPartitions: {} with groupId: {} fetch params: {}",
            topicIdPartitions, groupId, fetchParams);

        CompletableFuture<Map<TopicIdPartition, PartitionData>> future = new CompletableFuture<>();
        processShareFetch(new ShareFetch(fetchParams, groupId, memberId, future, topicIdPartitions, shareAcquireMode, batchSize, maxFetchRecords, brokerTopicStats));

        return future;
    }

    /**
     * The acknowledge method is used to acknowledge the messages that have been fetched.
     * The method returns a future that will be completed with the acknowledge response.
     *
     * @param memberId The member id, generated by the group-coordinator, this is used to identify the client.
     * @param groupId The group id, this is used to identify the share group.
     * @param acknowledgeTopics The acknowledge topics and their corresponding acknowledge batches.
     *
     * @return A future that will be completed with the acknowledge response.
     */
    public CompletableFuture<Map<TopicIdPartition, ShareAcknowledgeResponseData.PartitionData>> acknowledge(
        String memberId,
        String groupId,
        Map<TopicIdPartition, List<ShareAcknowledgementBatch>> acknowledgeTopics
    ) {
        log.trace("Acknowledge request for topicIdPartitions: {} with groupId: {}",
            acknowledgeTopics.keySet(), groupId);
        Map<TopicIdPartition, CompletableFuture<Throwable>> futures = new HashMap<>();
        // Track the topics for which we have received an acknowledgement for metrics.
        Set<String> topics = new HashSet<>();
        acknowledgeTopics.forEach((topicIdPartition, acknowledgePartitionBatches) -> {
            topics.add(topicIdPartition.topic());
            SharePartitionKey sharePartitionKey = sharePartitionKey(groupId, topicIdPartition);
            SharePartition sharePartition = partitionCache.get(sharePartitionKey);
            if (sharePartition != null) {
                CompletableFuture<Throwable> future = new CompletableFuture<>();
                sharePartition.acknowledge(memberId, acknowledgePartitionBatches).whenComplete((result, throwable) -> {
                    if (throwable != null) {
                        removeFencedSharePartition(sharePartitionKey, sharePartition, throwable);
                        future.complete(throwable);
                        return;
                    }
                    acknowledgePartitionBatches.forEach(batch ->
                        recordAcknowledgements(batch.acknowledgeTypes(), batch.lastOffset() - batch.firstOffset() + 1));
                    future.complete(null);
                });

                // If we have an acknowledgement completed for a topic-partition, then we should check if
                // there is a pending share fetch request for the topic-partition and complete it.
                DelayedShareFetchKey delayedShareFetchKey = new DelayedShareFetchGroupKey(groupId, topicIdPartition.topicId(), topicIdPartition.partition());
                delayedRequestNotifier.accept(delayedShareFetchKey);

                futures.put(topicIdPartition, future);
            } else {
                futures.put(topicIdPartition, CompletableFuture.completedFuture(Errors.UNKNOWN_TOPIC_OR_PARTITION.exception()));
            }
        });

        recordAcknowledgementRequest(topics);

        return mapAcknowledgementFutures(futures, Optional.of(failedShareAcknowledgeMetricsHandler()));
    }

    /**
     * Update the metrics for the topics for which we have received an acknowledgement.
     */
    private void recordAcknowledgementRequest(Set<String> topics) {
        topics.forEach(topic -> {
            brokerTopicStats.allTopicsStats().totalShareAcknowledgementRequestRate().mark();
            brokerTopicStats.topicStats(topic).totalShareAcknowledgementRequestRate().mark();
        });
    }

    private void recordAcknowledgements(List<Byte> acknowledgeTypes, long numOffsets) {
        // Client can either send a single entry in acknowledgeTypes which represents
        // the state of the complete batch or can send individual offsets state.
        if (acknowledgeTypes.size() == 1) {
            shareGroupMetrics.recordAcknowledgement(acknowledgeTypes.get(0), numOffsets);
            return;
        }
        // Tally the acknowledge types so that each meter is marked once per batch
        // rather than once per offset. Index 0 is the gap type, which is not recorded.
        long[] counts = new long[AcknowledgeType.values().length + 1];
        for (byte ackType : acknowledgeTypes) {
            counts[ackType]++;
        }
        for (byte ackType = 1; ackType < counts.length; ackType++) {
            if (counts[ackType] > 0) {
                shareGroupMetrics.recordAcknowledgement(ackType, counts[ackType]);
            }
        }
    }

    /**
     * Stages acknowledgements in the transaction of a producer. They take effect when the transaction commits.
     *
     * @param groupId The group id, this is used to identify the share group.
     * @param memberId The member id, generated by the group-coordinator, this is used to identify the client.
     * @param transactionalId The transactional id of the producer.
     * @param producerId The producer id.
     * @param producerEpoch The producer epoch.
     * @param acknowledgeTopics The acknowledge topics and their corresponding acknowledge batches.
     *
     * @return A future that will be completed with the result of each partition once the acknowledgements are durable.
     */
    public CompletableFuture<Map<TopicIdPartition, ShareAcknowledgeResponseData.PartitionData>> acknowledgeTransactional(
        String groupId,
        String memberId,
        String transactionalId,
        long producerId,
        short producerEpoch,
        Map<TopicIdPartition, List<AcknowledgementBatch>> acknowledgeTopics
    ) {
        Map<TopicIdPartition, CompletableFuture<Throwable>> futures = new HashMap<>();
        Set<String> topics = new HashSet<>();
        acknowledgeTopics.forEach((topicIdPartition, batches) -> {
            topics.add(topicIdPartition.topic());
            futures.put(topicIdPartition, acknowledgeTransactional(groupId, memberId, topicIdPartition, transactionalId,
                producerId, producerEpoch, batches)
                .handle((ignored, failure) -> failure == null ? null : Errors.maybeUnwrapException(failure)));
        });
        recordAcknowledgementRequest(topics);
        return mapAcknowledgementFutures(futures, Optional.of(failedShareAcknowledgeMetricsHandler()));
    }

    @SuppressWarnings("ParameterNumber")
    private CompletableFuture<Void> acknowledgeTransactional(
        String groupId,
        String memberId,
        TopicIdPartition topicIdPartition,
        String transactionalId,
        long producerId,
        short producerEpoch,
        List<AcknowledgementBatch> batches
    ) {
        SharePartitionKey key = sharePartitionKey(groupId, topicIdPartition);
        SharePartition sharePartition = partitionCache.get(key);
        if (sharePartition == null) {
            return CompletableFuture.failedFuture(Errors.NOT_LEADER_OR_FOLLOWER.exception());
        }
        List<ShareAcknowledgementBatch> gaps = new ArrayList<>();
        List<AcknowledgementBatch> records = new ArrayList<>();
        batches.forEach(batch -> splitGaps(batch, gaps, records));
        if (!gaps.isEmpty()) {
            // Gaps have no records, so they are not part of the transaction and do not decide its result.
            CompletableFuture<Void> acknowledgedGaps = sharePartition.acknowledge(memberId, gaps);
            acknowledgedGaps.whenComplete((ignored, throwable) -> {
                if (throwable != null) {
                    log.debug("Failed to acknowledge gaps for share partition with key {}", key, throwable);
                    removeFencedSharePartition(key, sharePartition, throwable);
                }
            });
            if (records.isEmpty()) {
                return acknowledgedGaps;
            }
        }
        return sharePartition.acknowledgeTransactional(memberId, transactionalId, producerId, producerEpoch, records)
            .thenRun(() -> records.forEach(batch ->
                recordAcknowledgements(batch.acknowledgeTypes(), batch.lastOffset() - batch.firstOffset() + 1)));
    }

    private static void splitGaps(AcknowledgementBatch batch, List<ShareAcknowledgementBatch> gaps, List<AcknowledgementBatch> records) {
        List<Byte> types = batch.acknowledgeTypes();
        long offsets = batch.lastOffset() - batch.firstOffset() + 1;
        // A malformed batch is refused together with the records.
        if (!types.contains(GAP) || offsets < 1 || (types.size() != 1 && types.size() != offsets)) {
            records.add(batch);
            return;
        }
        if (types.size() == 1) {
            gaps.add(new ShareAcknowledgementBatch(batch.firstOffset(), batch.lastOffset(), types));
            return;
        }
        int start = 0;
        for (int end = 1; end <= types.size(); end++) {
            boolean isGap = types.get(start) == GAP;
            if (end < types.size() && isGap == (types.get(end) == GAP)) continue;
            long firstOffset = batch.firstOffset() + start;
            long lastOffset = batch.firstOffset() + end - 1;
            if (isGap) {
                gaps.add(new ShareAcknowledgementBatch(firstOffset, lastOffset, List.of(GAP)));
            } else {
                records.add(batch.duplicate().setFirstOffset(firstOffset).setLastOffset(lastOffset)
                    .setAcknowledgeTypes(types.subList(start, end)));
            }
            start = end;
        }
    }

    /**
     * Handles the hint that transactions completed on the share coordinator.
     *
     * @param completedProducerIds The producer ids of the completed transactions.
     */
    public void reconcileTransactionalAcknowledgements(Set<Long> completedProducerIds) {
        partitionCache.cachedSharePartitionKeys().forEach(key -> {
            SharePartition partition = partitionCache.get(key);
            if (partition != null) {
                partition.reconcileTransactionalAcknowledgements(completedProducerIds);
            }
        });
    }

    /**
     * The release session method is used to release the session for the memberId of respective group,
     * if the session was created by the given client connection.
     * The method post removing session also releases acquired records for the respective member.
     * The method returns a future that will be completed with the release response.
     *
     * @param groupId The group id, this is used to identify the share group.
     * @param memberId The member id is used to identify the client.
     * @param clientConnectionId The client connection id.
     *
     * @return A future that will be completed with the release response.
     */
    public CompletableFuture<Map<TopicIdPartition, ShareAcknowledgeResponseData.PartitionData>> releaseSession(
        String groupId,
        String memberId,
        String clientConnectionId
    ) {
        log.trace("Release session request for groupId: {}, memberId: {}", groupId, memberId);
        ShareSessionKey key = shareSessionKey(groupId, memberId);
        ShareSession removedSession = cache.removeIfConnectionMatches(key, clientConnectionId);
        if (removedSession == null) {
            log.debug("Share session error for {}: no such share session found for connection {}", key, clientConnectionId);
            return CompletableFuture.failedFuture(Errors.SHARE_SESSION_NOT_FOUND.exception());
        }
        log.debug("Removed share session with key {}", key);
        return releaseAcquiredRecordsForSession(groupId, memberId, topicIdPartitions(removedSession));
    }

    /**
     * Called on a member-leave notification from the share session cache, triggered when a client
     * connection is detected as disconnected. Unlike {@link #releaseSession(String, String, String)}, the
     * session (and its acquired records) is only released if the session currently cached for
     * {@code groupId}/{@code memberId} still belongs to {@code connectionId}. If the member has
     * already reconnected and established a new session on a different connection, that new session
     * is left untouched, and nothing is released: the member has not actually left the group.
     *
     * @param groupId      The group id, this is used to identify the share group.
     * @param memberId     The member id is used to identify the client.
     * @param connectionId The connection id of the disconnected connection that triggered this call.
     */
    private void releaseSessionOnMemberLeave(String groupId, String memberId, String connectionId) {
        ShareSessionKey key = shareSessionKey(groupId, memberId);
        ShareSession removedSession = cache.removeIfConnectionMatches(key, connectionId);
        if (removedSession == null) {
            log.debug("Skipping release for {} on disconnect of connection {} as the session was " +
                "already replaced or removed, likely due to a reconnect", key, connectionId);
            return;
        }
        log.debug("Removed share session with key {} on disconnect of connection {}", key, connectionId);
        releaseAcquiredRecordsForSession(groupId, memberId, topicIdPartitions(removedSession));
    }

    private CompletableFuture<Map<TopicIdPartition, ShareAcknowledgeResponseData.PartitionData>> releaseAcquiredRecordsForSession(
        String groupId,
        String memberId,
        List<TopicIdPartition> topicIdPartitions
    ) {
        // Additionally release the acquired records for the respective member.
        if (topicIdPartitions.isEmpty()) {
            return CompletableFuture.completedFuture(Map.of());
        }

        Map<TopicIdPartition, CompletableFuture<Throwable>> futuresMap = new HashMap<>();
        topicIdPartitions.forEach(topicIdPartition -> {
            SharePartitionKey sharePartitionKey = sharePartitionKey(groupId, topicIdPartition);
            SharePartition sharePartition = partitionCache.get(sharePartitionKey);
            if (sharePartition == null) {
                log.error("No share partition found for groupId {} topicPartition {} while releasing acquired topic partitions", groupId, topicIdPartition);
                futuresMap.put(topicIdPartition, CompletableFuture.completedFuture(Errors.UNKNOWN_TOPIC_OR_PARTITION.exception()));
            } else {
                CompletableFuture<Throwable> future = new CompletableFuture<>();
                sharePartition.releaseAcquiredRecords(memberId).whenComplete((result, throwable) -> {
                    if (throwable != null) {
                        removeFencedSharePartition(sharePartitionKey, sharePartition, throwable);
                        future.complete(throwable);
                        return;
                    }
                    future.complete(null);
                });
                // If we have a release acquired request completed for a topic-partition, then we should check if
                // there is a pending share fetch request for the topic-partition and complete it.
                DelayedShareFetchKey delayedShareFetchKey = new DelayedShareFetchGroupKey(groupId, topicIdPartition.topicId(), topicIdPartition.partition());
                delayedRequestNotifier.accept(delayedShareFetchKey);

                futuresMap.put(topicIdPartition, future);
            }
        });

        return mapAcknowledgementFutures(futuresMap, Optional.empty());
    }

    /**
     * The method creates a timer task to delay the share fetch request for maxWaitMs duration.
     * A future is created and returned which will be completed when the timer task is completed.
     *
     * @param maxWaitMs The duration after which the timer task will be completed.
     *
     * @return A future that will be completed when the timer task is completed.
     */
    public CompletableFuture<Void> createIdleShareFetchTimerTask(long maxWaitMs) {
        CompletableFuture<Void> future = new CompletableFuture<>();
        TimerTask idleShareFetchTimerTask = new IdleShareFetchTimerTask(maxWaitMs, future);
        replicaManager.addShareFetchTimerRequest(idleShareFetchTimerTask);
        return future;
    }

    private CompletableFuture<Map<TopicIdPartition, ShareAcknowledgeResponseData.PartitionData>> mapAcknowledgementFutures(
        Map<TopicIdPartition, CompletableFuture<Throwable>> futuresMap,
        Optional<Consumer<Set<String>>> failedMetricsHandler
    ) {
        CompletableFuture<Void> allFutures = CompletableFuture.allOf(
            futuresMap.values().toArray(new CompletableFuture<?>[0]));
        return allFutures.thenApply(v -> {
            Map<TopicIdPartition, ShareAcknowledgeResponseData.PartitionData> result = new HashMap<>();
            // Keep the set as same topic might appear multiple times. Multiple partitions can fail for same topic.
            Set<String> failedTopics = new HashSet<>();
            futuresMap.forEach((topicIdPartition, future) -> {
                ShareAcknowledgeResponseData.PartitionData partitionData = new ShareAcknowledgeResponseData.PartitionData()
                    .setPartitionIndex(topicIdPartition.partition());
                Throwable t = future.join();
                if (t != null) {
                    partitionData.setErrorCode(Errors.forException(t).code())
                        .setErrorMessage(t.getMessage());
                    failedTopics.add(topicIdPartition.topic());
                }
                result.put(topicIdPartition, partitionData);
            });
            failedMetricsHandler.ifPresent(handler -> handler.accept(failedTopics));
            return result;
        });
    }

    /**
     * The newContext method is used to create a new share fetch context for every share fetch request.
     * @param groupId The group id in the share fetch request.
     * @param shareFetchData The topic-partitions in the share fetch request.
     * @param toForget The topic-partitions to forget present in the share fetch request.
     * @param memberId The member id in the share fetch request.
     * @param shareSessionEpoch The epoch of share session utilized in the share fetch request.
     * @param isAcknowledgeDataPresent This tells whether the fetch request received includes piggybacked acknowledgements or not.
     * @param clientConnectionId The client connection id.
     * @return The new share fetch context object
     */
    public ShareFetchContext newContext(
        String groupId,
        List<TopicIdPartition> shareFetchData,
        List<TopicIdPartition> toForget,
        String memberId,
        int shareSessionEpoch,
        Boolean isAcknowledgeDataPresent,
        String clientConnectionId
    ) {
        ShareFetchContext context;
        // If the request's epoch is FINAL_EPOCH or INITIAL_EPOCH, we should remove the existing sessions. Also, start a
        // new session in case it is INITIAL_EPOCH. Hence, we need to treat them as special cases.
        if (isFull(shareSessionEpoch)) {
            ShareSessionKey key = shareSessionKey(groupId, memberId);
            if (shareSessionEpoch == ShareRequestMetadata.FINAL_EPOCH) {
                ShareSession shareSession = cache.get(key);
                if (shareSession == null) {
                    log.info("Share session error for {}: no such share session found", key);
                    throw Errors.SHARE_SESSION_NOT_FOUND.exception();
                }
                throwIfSessionNotOwnedByConnection(shareSession, clientConnectionId);
                context = new FinalContext();
            } else {
                if (isAcknowledgeDataPresent) {
                    log.info("Acknowledge data present in Initial Fetch Request for group {} member {}", groupId, memberId);
                    throw Errors.INVALID_REQUEST.exception();
                }
                ImplicitLinkedHashCollection<CachedSharePartition> cachedSharePartitions = new
                        ImplicitLinkedHashCollection<>(shareFetchData.size());
                shareFetchData.forEach(topicIdPartition ->
                    cachedSharePartitions.mustAdd(new CachedSharePartition(topicIdPartition, false)));
                // The remove and the subsequent create must happen atomically under the cache's lock.
                ShareSessionKey responseShareSessionKey;
                synchronized (cache) {
                    maybeThrowIfConnectionUsedByAnotherSession(key, clientConnectionId);
                    if (cache.remove(key) != null) {
                        log.debug("Removed share session with key {}", key);
                    }
                    responseShareSessionKey = cache.maybeCreateSession(groupId, memberId,
                        cachedSharePartitions, clientConnectionId);
                }
                if (responseShareSessionKey == null) {
                    log.error("Could not create a share session for group {} member {}", groupId, memberId);
                    throw Errors.SHARE_SESSION_LIMIT_REACHED.exception();
                }

                context = new ShareSessionContext(shareSessionEpoch, shareFetchData);
                log.debug("Created a new ShareSessionContext with key {} isSubsequent {} returning {}. A new share " +
                        "session will be started.", responseShareSessionKey, false,
                        partitionsToLogString(shareFetchData));
            }
        } else {
            // We update the already existing share session.
            synchronized (cache) {
                ShareSessionKey key = shareSessionKey(groupId, memberId);
                ShareSession shareSession = cache.get(key);
                if (shareSession == null) {
                    log.info("Share session error for {}: no such share session found", key);
                    throw Errors.SHARE_SESSION_NOT_FOUND.exception();
                }
                throwIfSessionNotOwnedByConnection(shareSession, clientConnectionId);
                if (shareSession.epoch != shareSessionEpoch) {
                    log.debug("Share session error for {}: expected epoch {}, but got {} instead", key,
                            shareSession.epoch, shareSessionEpoch);
                    throw Errors.INVALID_SHARE_SESSION_EPOCH.exception();
                }
                Map<ShareSession.ModifiedTopicIdPartitionType, List<TopicIdPartition>> modifiedTopicIdPartitions = shareSession.update(
                    shareFetchData, toForget);
                cache.updateNumPartitions(shareSession);
                shareSession.epoch = ShareRequestMetadata.nextEpoch(shareSession.epoch);
                log.debug("Created a new ShareSessionContext for session key {}, epoch {}: " +
                                "added {}, updated {}, removed {}", shareSession.key(), shareSession.epoch,
                        partitionsToLogString(modifiedTopicIdPartitions.get(
                                ShareSession.ModifiedTopicIdPartitionType.ADDED)),
                        partitionsToLogString(modifiedTopicIdPartitions.get(ShareSession.ModifiedTopicIdPartitionType.UPDATED)),
                        partitionsToLogString(modifiedTopicIdPartitions.get(ShareSession.ModifiedTopicIdPartitionType.REMOVED))
                );
                context = new ShareSessionContext(shareSessionEpoch, shareSession);
            }
        }
        return context;
    }

    /**
     * The acknowledgeSessionUpdate method is used to update the request epoch and lastUsed time of the share session.
     * @param groupId The group id in the share fetch request.
     * @param memberId The member id in the share fetch request.
     * @param shareSessionEpoch The epoch of share session utilized in the share fetch request.
     * @param clientConnectionId The client connection id.
     */
    public void acknowledgeSessionUpdate(String groupId, String memberId, int shareSessionEpoch, String clientConnectionId) {
        if (shareSessionEpoch == ShareRequestMetadata.INITIAL_EPOCH) {
            // ShareAcknowledge Request cannot have epoch as INITIAL_EPOCH (0)
            throw Errors.INVALID_SHARE_SESSION_EPOCH.exception();
        } else {
            synchronized (cache) {
                ShareSessionKey key = shareSessionKey(groupId, memberId);
                ShareSession shareSession = cache.get(key);
                if (shareSession == null) {
                    log.info("Share session error for {}: no such share session found", key);
                    throw Errors.SHARE_SESSION_NOT_FOUND.exception();
                }
                throwIfSessionNotOwnedByConnection(shareSession, clientConnectionId);

                if (shareSessionEpoch == ShareRequestMetadata.FINAL_EPOCH) {
                    // If the epoch is FINAL_EPOCH, then return. Do not update the cache.
                    return;
                } else if (shareSession.epoch != shareSessionEpoch) {
                    log.debug("Share session error for {}: expected epoch {}, but got {} instead", key,
                            shareSession.epoch, shareSessionEpoch);
                    throw Errors.INVALID_SHARE_SESSION_EPOCH.exception();
                }
                cache.updateNumPartitions(shareSession);
                shareSession.epoch = ShareRequestMetadata.nextEpoch(shareSession.epoch);
            }
        }
    }

    private void throwIfSessionNotOwnedByConnection(ShareSession shareSession, String clientConnectionId) {
        if (!shareSession.connectionId().equals(clientConnectionId)) {
            log.debug("Share session error for {}: the share session belongs to connection {}, but the request came from connection {}",
                shareSession.key(), shareSession.connectionId(), clientConnectionId);
            throw Errors.SHARE_SESSION_NOT_FOUND.exception();
        }
    }

    private void maybeThrowIfConnectionUsedByAnotherSession(ShareSessionKey key, String clientConnectionId) {
        ShareSessionKey connectionKey = cache.connectionShareSessionKey(clientConnectionId);
        if (connectionKey != null && !connectionKey.equals(key)) {
            log.debug("Share session error for {}: the connection {} is used by share session {}", key, clientConnectionId, connectionKey);
            throw Errors.SHARE_SESSION_NOT_FOUND.exception();
        }
    }

    /**
     * The handler for share version feature metadata changes.
     * @param shareVersion the new share version feature
     */
    public void onShareVersionToggle(ShareVersion shareVersion) {
        boolean transactionalAcks = shareVersion.supportsTransactionalAcknowledgements();
        if (!shareVersion.supportsShareGroups() || transactionalAcks != transactionalAcksActive) {
            cache.removeAllSessions();
            Set<SharePartitionKey> sharePartitionKeys = partitionCache.cachedSharePartitionKeys();
            // Remove all share partitions from partition cache.
            sharePartitionKeys.forEach(sharePartitionKey ->
                removeSharePartitionFromCache(sharePartitionKey, partitionCache, metadataProvider, delayedRequestNotifier)
            );
        }
        transactionalAcksActive = transactionalAcks;
    }

    // Visible for testing.
    public ShareSessionCache shareSessionCache() {
        return cache;
    }

    private static List<TopicIdPartition> topicIdPartitions(ShareSession shareSession) {
        List<TopicIdPartition> cachedTopicIdPartitions = new ArrayList<>();
        // The partition map may be concurrently modified by a share fetch request for the same session,
        // hence hold the session lock while iterating, as done by every other reader of the partition map.
        synchronized (shareSession) {
            shareSession.partitionMap().forEach(cachedSharePartition -> cachedTopicIdPartitions.add(
                new TopicIdPartition(cachedSharePartition.topicId(), new TopicPartition(cachedSharePartition.topic(), cachedSharePartition.partition()
                ))));
        }
        return cachedTopicIdPartitions;
    }

    // Add the share fetch request to the delayed share fetch purgatory to process the fetch request if it can be
    // completed else watch until it can be completed/timeout.
    private void addDelayedShareFetch(DelayedShareFetch delayedShareFetch, List<DelayedShareFetchKey> keys) {
        replicaManager.addDelayedShareFetchRequest(delayedShareFetch, keys);
    }

    @Override
    public void close() throws Exception {
        this.timer.close();
    }

    private ShareSessionKey shareSessionKey(String groupId, String memberId) {
        return new ShareSessionKey(groupId, memberId);
    }

    private static String partitionsToLogString(Collection<TopicIdPartition> partitions) {
        return ShareSession.partitionsToLogString(partitions, log.isTraceEnabled());
    }

    // Visible for testing.
    void processShareFetch(ShareFetch shareFetch) {
        if (shareFetch.topicIdPartitions().isEmpty() || shareFetch.maxFetchRecords() == 0 || shareFetch.fetchParams().maxBytes == 0) {
            // If there are no partitions or no data requested to fetch then complete the future with an empty map.
            shareFetch.maybeComplete(Map.of());
            return;
        }

        List<DelayedShareFetchKey> delayedShareFetchWatchKeys = new ArrayList<>();
        LinkedHashMap<TopicIdPartition, SharePartition> sharePartitions = new LinkedHashMap<>();
        // Track the topics for which we have received a share fetch request for metrics.
        Set<String> topics = new HashSet<>();
        for (TopicIdPartition topicIdPartition : shareFetch.topicIdPartitions()) {
            topics.add(topicIdPartition.topic());
            SharePartitionKey sharePartitionKey = sharePartitionKey(
                shareFetch.groupId(),
                topicIdPartition
            );

            SharePartition sharePartition;
            try {
                sharePartition = getOrCreateSharePartition(sharePartitionKey);
            } catch (Exception e) {
                log.debug("Error processing share fetch request", e);
                shareFetch.addErroneous(topicIdPartition, e);
                // Continue iteration for other partitions in the request.
                continue;
            }

            // We add a key corresponding to each share partition in the request in the group so that when there are
            // acknowledgements/acquisition lock timeout etc., we have a way to perform checkAndComplete for all
            // such requests which are delayed because of lack of data to acquire for the share partition.
            DelayedShareFetchKey delayedShareFetchKey = new DelayedShareFetchGroupKey(shareFetch.groupId(),
                topicIdPartition.topicId(), topicIdPartition.partition());
            delayedShareFetchWatchKeys.add(delayedShareFetchKey);
            // We add a key corresponding to each topic partition in the request so that when the HWM is updated
            // for any topic partition, we have a way to perform checkAndComplete for all such requests which are
            // delayed because of lack of data to acquire for the topic partition.
            delayedShareFetchWatchKeys.add(new DelayedShareFetchPartitionKey(topicIdPartition.topicId(), topicIdPartition.partition()));

            CompletableFuture<Void> initializationFuture = sharePartition.maybeInitialize();
            final boolean initialized = initializationFuture.isDone();
            initializationFuture.whenComplete((result, throwable) -> {
                if (throwable != null) {
                    handleInitializationException(sharePartitionKey, sharePartition, shareFetch, throwable);
                }
                // Though the share partition is initialized asynchronously, but if already initialized or
                // errored then future should be completed immediately. If the initialization is not completed
                // immediately then the requests might be waiting in purgatory until the share partition
                // is initialized. Hence, trigger the completion of all pending delayed share fetch requests
                // for the share partition.
                if (!initialized) {
                    shareGroupMetrics.partitionLoadTime(sharePartition.loadStartTimeMs());
                    delayedRequestNotifier.accept(delayedShareFetchKey);
                }
            });
            sharePartitions.put(topicIdPartition, sharePartition);
        }

        // Update the metrics for the topics for which we have received a share fetch request.
        topics.forEach(topic -> {
            brokerTopicStats.allTopicsStats().totalShareFetchRequestRate().mark();
            brokerTopicStats.topicStats(topic).totalShareFetchRequestRate().mark();
        });

        // If all the partitions in the request errored out, then complete the fetch request with an exception.
        if (shareFetch.errorInAllPartitions()) {
            shareFetch.maybeComplete(Map.of());
            // Do not proceed with share fetch processing as all the partitions errored out.
            return;
        }

        // Add the share fetch to the delayed share fetch purgatory to process the fetch request.
        // The request will be added irrespective of whether the share partition is initialized or not.
        // Once the share partition is initialized, the delayed share fetch will be completed.
        addDelayedShareFetch(new DelayedShareFetch(shareFetch, replicaManager, logReader, metadataProvider, fencedSharePartitionHandler(), sharePartitions, shareGroupMetrics, time, remoteFetchMaxWaitMs), delayedShareFetchWatchKeys);
    }

    private SharePartition getOrCreateSharePartition(SharePartitionKey sharePartitionKey) {
        return partitionCache.computeIfAbsent(sharePartitionKey,
                k -> {
                    int leaderEpoch = metadataProvider.leaderEpoch(sharePartitionKey.topicIdPartition());
                    // Attach listener to Partition which shall invoke partition change handlers.
                    // However, as there could be multiple share partitions (per group name) for a single topic-partition,
                    // hence create separate listeners per share partition which holds the share partition key
                    // to identify the respective share partition.
                    SharePartitionListener listener = new SharePartitionListener(sharePartitionKey, metadataProvider, delayedRequestNotifier, partitionCache);
                    metadataProvider.addPartitionListener(sharePartitionKey.topicIdPartition(), listener);
                    return new SharePartition(
                            sharePartitionKey.groupId(),
                            sharePartitionKey.topicIdPartition(),
                            leaderEpoch,
                            maxInFlightRecords,
                            maxDeliveryCount,
                            defaultRecordLockDurationMs,
                            timer,
                            time,
                            persister,
                            metadataProvider,
                            delayedRequestNotifier,
                            configProvider,
                            listener,
                            shareGroupDlqEnableSupplier,
                            shareGroupDLQManager,
                            transactionalAcksEnabled
                    );
                });
    }

    private void handleInitializationException(
            SharePartitionKey sharePartitionKey,
            SharePartition sharePartition,
            ShareFetch shareFetch,
            Throwable throwable) {
        if (throwable instanceof LeaderNotAvailableException) {
            log.debug("The share partition with key {} is not initialized yet", sharePartitionKey);
            // Skip any handling for this error as the share partition is still loading. The request
            // to fetch will be added in purgatory and will be completed once either timed out
            // or the share partition initialization completes.
            return;
        }

        // Remove the partition from the cache as it's failed to initialize. The cache can already hold a newer instance.
        closeRemovedSharePartition(sharePartitionKey, partitionCache.remove(sharePartitionKey, sharePartition),
            metadataProvider, delayedRequestNotifier);
        // The partition initialization failed, so add the partition to the erroneous partitions.
        log.debug("Error initializing share partition with key {}", sharePartitionKey, throwable);
        shareFetch.addErroneous(sharePartitionKey.topicIdPartition(), throwable);
    }

    /**
     * The method returns a BiConsumer that handles share partition exceptions. The BiConsumer accepts
     * a share partition key and a throwable which specifies the exception.
     *
     * @return A BiConsumer that handles share partition exceptions.
     */
    private BiConsumer<SharePartitionKey, Throwable> fencedSharePartitionHandler() {
        return (sharePartitionKey, throwable) -> {
            if (isFenced(throwable)) {
                log.info("The share partition with key {} is fenced: {}", sharePartitionKey, throwable.getMessage());
                // The share partition is fenced hence remove the partition from map and let the client retry.
                // But surface the error to the client so client might take some action i.e. re-fetch
                // the metadata and retry the fetch on new leader.
                removeSharePartitionFromCache(sharePartitionKey, partitionCache, metadataProvider, delayedRequestNotifier);
            }
        };
    }

    /**
     * Handles the failure of a state write. The write can outlive its share partition, so a newer instance for the
     * same key is left in the cache.
     */
    private void removeFencedSharePartition(SharePartitionKey sharePartitionKey, SharePartition sharePartition, Throwable throwable) {
        if (isFenced(throwable)) {
            log.info("The share partition with key {} is fenced: {}", sharePartitionKey, throwable.getMessage());
            closeRemovedSharePartition(sharePartitionKey, partitionCache.remove(sharePartitionKey, sharePartition),
                metadataProvider, delayedRequestNotifier);
        }
    }

    private static boolean isFenced(Throwable throwable) {
        return throwable instanceof NotLeaderOrFollowerException || throwable instanceof FencedStateEpochException ||
            throwable instanceof GroupIdNotFoundException || throwable instanceof UnknownTopicOrPartitionException;
    }

    private SharePartitionKey sharePartitionKey(String groupId, TopicIdPartition topicIdPartition) {
        return new SharePartitionKey(groupId, topicIdPartition);
    }

    /**
     * Returns true if this is a full share fetch request.
     */
    private boolean isFull(int epoch) {
        return (epoch == ShareRequestMetadata.INITIAL_EPOCH) || (epoch == ShareRequestMetadata.FINAL_EPOCH);
    }

    private static void removeSharePartitionFromCache(
        SharePartitionKey sharePartitionKey,
        SharePartitionCache partitionCache,
        PartitionMetadataProvider metadataProvider,
        Consumer<DelayedShareFetchKey> delayedRequestNotifier
    ) {
        closeRemovedSharePartition(sharePartitionKey, partitionCache.remove(sharePartitionKey), metadataProvider, delayedRequestNotifier);
    }

    private static void closeRemovedSharePartition(
        SharePartitionKey sharePartitionKey,
        SharePartition sharePartition,
        PartitionMetadataProvider metadataProvider,
        Consumer<DelayedShareFetchKey> delayedRequestNotifier
    ) {
        if (sharePartition != null) {
            sharePartition.markFenced();
            metadataProvider.removePartitionListener(sharePartitionKey.topicIdPartition(), sharePartition.listener());
            delayedRequestNotifier.accept(new DelayedShareFetchGroupKey(sharePartitionKey.groupId(), sharePartitionKey.topicIdPartition()));
            // Close the share partition to release any resources held by it.
            sharePartition.close();
        }
    }

    /**
     * The handler to update the failed share acknowledge request metrics.
     *
     * @return A Consumer that updates the failed share acknowledge request metrics.
     */
    private Consumer<Set<String>> failedShareAcknowledgeMetricsHandler() {
        return failedTopics -> {
            // Update failed share acknowledge request metric.
            failedTopics.forEach(topic -> {
                brokerTopicStats.allTopicsStats().failedShareAcknowledgementRequestRate().mark();
                brokerTopicStats.topicStats(topic).failedShareAcknowledgementRequestRate().mark();
            });
        };
    }

    /**
     * The SharePartitionListener is used to listen for partition events. The share partition is associated with
     * the topic-partition, we need to handle the partition events for the share partition.
     * <p>
     * The partition cache map stores share partitions against share partition key which comprises
     * group and topic-partition. Instead of maintaining a separate map for topic-partition to share partitions,
     * we can maintain the share partition key in the listener and create a new listener for each share partition.
     */
    static class SharePartitionListener implements PartitionListener {

        private final SharePartitionKey sharePartitionKey;
        private final PartitionMetadataProvider metadataProvider;
        private final Consumer<DelayedShareFetchKey> delayedRequestNotifier;
        private final SharePartitionCache partitionCache;

        SharePartitionListener(
            SharePartitionKey sharePartitionKey,
            PartitionMetadataProvider metadataProvider,
            Consumer<DelayedShareFetchKey> delayedRequestNotifier,
            SharePartitionCache partitionCache
        ) {
            this.sharePartitionKey = sharePartitionKey;
            this.metadataProvider = metadataProvider;
            this.delayedRequestNotifier = delayedRequestNotifier;
            this.partitionCache = partitionCache;
        }

        @Override
        public void onFailed(TopicPartition topicPartition) {
            log.debug("The share partition failed listener is invoked for the topic-partition: {}, share-partition: {}",
                topicPartition, sharePartitionKey);
            onUpdate(topicPartition);
        }

        @Override
        public void onDeleted(TopicPartition topicPartition) {
            log.debug("The share partition delete listener is invoked for the topic-partition: {}, share-partition: {}",
                topicPartition, sharePartitionKey);
            onUpdate(topicPartition);
        }

        @Override
        public void onBecomingFollower(TopicPartition topicPartition) {
            log.debug("The share partition becoming follower listener is invoked for the topic-partition: {}, share-partition: {}",
                topicPartition, sharePartitionKey);
            onUpdate(topicPartition);
        }

        /**
         * Invoked when the share partition fenced itself. A newer instance for the same key is left in the cache.
         */
        void onFenced(SharePartition sharePartition) {
            log.info("The share partition with key {} fenced itself", sharePartitionKey);
            closeRemovedSharePartition(sharePartitionKey, partitionCache.remove(sharePartitionKey, sharePartition),
                metadataProvider, delayedRequestNotifier);
        }

        private void onUpdate(TopicPartition topicPartition) {
            if (!sharePartitionKey.topicIdPartition().topicPartition().equals(topicPartition)) {
                log.error("The share partition listener is invoked for the wrong topic-partition: {}, share-partition: {}",
                    topicPartition, sharePartitionKey);
                return;
            }
            removeSharePartitionFromCache(sharePartitionKey, partitionCache, metadataProvider, delayedRequestNotifier);
        }
    }

    /**
     * The ShareGroupListenerImpl is used to listen for group events. The share group is associated
     * with the group id, need to handle the group events for the share group.
     */
    private class ShareGroupListenerImpl implements ShareGroupListener {

        @Override
        public void onMemberLeave(String groupId, String memberId, String connectionId) {
            releaseSessionOnMemberLeave(groupId, memberId, connectionId);
        }

        @Override
        public void onGroupEmpty(String groupId) {
            // Remove all share partitions from the cache. Instead of defining an API in SharePartitionCache
            // for removing all share partitions for a group, share partitions are removed after fetching
            // associated topic-partitions from the cache. This is done to mark the share partitions fenced
            // and remove the listeners from the replica manager.
            Set<TopicIdPartition> topicIdPartitions = partitionCache.topicIdPartitionsForGroup(groupId);
            if (topicIdPartitions != null) {
                // Remove all share partitions from partition cache.
                topicIdPartitions.forEach(topicIdPartition ->
                    removeSharePartitionFromCache(new SharePartitionKey(groupId, topicIdPartition), partitionCache, metadataProvider, delayedRequestNotifier)
                );
            }
        }
    }

    /**
     * The IdleShareFetchTimerTask creates a timer task for a share fetch request which tries to initialize a new share
     * session when the share session cache is full. Such a request is delayed for maxWaitMs by passing the corresponding
     * IdleShareFetchTimerTask to {@link ReplicaManager#delayedShareFetchTimer}.
     */
    private static class IdleShareFetchTimerTask extends TimerTask {

        /**
         * This future is used to complete the share fetch request when the timer task is completed.
         */
        private final CompletableFuture<Void> future;

        public IdleShareFetchTimerTask(
            long delayMs,
            CompletableFuture<Void> future
        ) {
            super(delayMs);
            this.future = future;
        }

        /**
         * The run method which is executed when the timer task expires. This completes the future indicating that the
         * delay for the corresponding share fetch request is over.
         */
        @Override
        public void run() {
            future.complete(null);
        }
    }

}
