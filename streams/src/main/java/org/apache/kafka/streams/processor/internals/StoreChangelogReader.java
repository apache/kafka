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
package org.apache.kafka.streams.processor.internals;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.ListConsumerGroupOffsetsOptions;
import org.apache.kafka.clients.admin.ListConsumerGroupOffsetsSpec;
import org.apache.kafka.clients.admin.ListOffsetsOptions;
import org.apache.kafka.clients.admin.ListOffsetsResult.ListOffsetsResultInfo;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.InvalidOffsetException;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.consumer.OffsetAndTimestamp;
import org.apache.kafka.common.IsolationLevel;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.InterruptException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.utils.Time;
import org.apache.kafka.common.utils.internals.LogContext;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.errors.StreamsException;
import org.apache.kafka.streams.errors.TaskCorruptedException;
import org.apache.kafka.streams.processor.StandbyUpdateListener;
import org.apache.kafka.streams.processor.StateRestoreListener;
import org.apache.kafka.streams.processor.StateStore;
import org.apache.kafka.streams.processor.TaskId;
import org.apache.kafka.streams.processor.internals.ProcessorStateManager.StateStoreMetadata;
import org.apache.kafka.streams.processor.internals.Task.TaskType;
import org.apache.kafka.streams.state.SessionStore;
import org.apache.kafka.streams.state.WindowStore;
import org.apache.kafka.streams.state.internals.MeteredStateStore;

import org.slf4j.Logger;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.function.Function;
import java.util.function.IntSupplier;
import java.util.stream.Collectors;

/**
 * ChangelogReader is created and maintained by the stream thread and used for both updating standby tasks and
 * restoring active tasks. It manages the restore consumer, including its assigned partitions, when to pause / resume
 * these partitions, etc.
 * <p>
 * The reader also maintains the source of truth for restoration state: only active tasks restoring changelog could
 * be completed, while standby tasks updating changelog would always be in restoring state after being initialized.
 */
public class StoreChangelogReader implements ChangelogReader {
    private static final long RESTORE_LOG_INTERVAL_MS = 10_000L;
    private long lastRestoreLogTime = 0L;

    enum ChangelogState {
        // registered but need to be initialized (i.e. set its starting, end, limit offsets)
        REGISTERED("REGISTERED"),

        // initialized and restoring
        RESTORING("RESTORING", 0),

        // completed restoring (only for active restoring task, standby task should never be completed)
        COMPLETED("COMPLETED", 1);

        public final String name;
        private final List<Integer> prevStates;

        ChangelogState(final String name, final Integer... prevStates) {
            this.name = name;
            this.prevStates = Arrays.asList(prevStates);
        }
    }

    // NOTE we assume that the changelog reader is used only for either
    //   1) restoring active task or
    //   2) updating standby task at a given time,
    // but never doing both
    // A changelog reader with no tasks at all is in state ACTIVE_RESTORING
    enum ChangelogReaderState {
        ACTIVE_RESTORING("ACTIVE_RESTORING"),

        STANDBY_UPDATING("STANDBY_UPDATING");

        public final String name;

        ChangelogReaderState(final String name) {
            this.name = name;
        }
    }

    static class ChangelogMetadata {

        private final StateStoreMetadata storeMetadata;

        private final ProcessorStateManager stateManager;

        private ChangelogState changelogState;

        private long totalRestored;

        // the end offset beyond which records should not be applied (yet) to restore the states
        //
        // for both active restoring tasks and standby updating tasks, it is defined as:
        //    * log-end-offset if the changelog is not piggy-backed with source topic
        //    * min(log-end-offset, committed-offset) if the changelog is piggy-backed with source topic
        //
        // the log-end-offset only needs to be updated once and only need to be for active tasks since for standby
        // tasks it would never "complete" based on the end-offset;
        //
        // the committed-offset needs to be updated periodically for those standby tasks
        //
        // NOTE we do not book keep the current offset since we leverage state manager as its source of truth
        private Long restoreEndOffset;

        // buffer records polled by the restore consumer;
        private final List<ConsumerRecord<byte[], byte[]>> bufferedRecords;

        // the limit index (exclusive) inside the buffered records beyond which should not be used to restore
        // either due to limit offset (standby) or committed end offset (active)
        private int bufferedLimitIndex;

        private long restoreStartTimeNs;

        // the consumer position at which restoration started, so progress can be measured in offset slots
        private long restoreStartOffset;

        private ChangelogMetadata(final StateStoreMetadata storeMetadata, final ProcessorStateManager stateManager) {
            this.changelogState = ChangelogState.REGISTERED;
            this.storeMetadata = storeMetadata;
            this.stateManager = stateManager;
            this.restoreEndOffset = null;
            this.totalRestored = 0L;

            this.bufferedRecords = new ArrayList<>();
            this.bufferedLimitIndex = 0;
        }

        private void clear() {
            this.bufferedRecords.clear();
        }

        // buffered records at or after bufferedLimitIndex are beyond the limit and cannot be applied yet
        private boolean hasBufferedRecordsBeyondLimit() {
            return bufferedRecords.size() > bufferedLimitIndex;
        }

        private void transitTo(final ChangelogState newState) {
            if (newState.prevStates.contains(changelogState.ordinal())) {
                changelogState = newState;
            } else {
                throw new IllegalStateException("Invalid transition from " + changelogState + " to " + newState);
            }
        }

        @Override
        public String toString() {
            final Long storeOffset = storeMetadata.offset();
            return changelogState + " " + stateManager.taskType() +
                " (storeOffset " + storeOffset + ", endOffset " + restoreEndOffset + ")";
        }

        // for testing only below
        ChangelogState state() {
            return changelogState;
        }

        long totalRestored() {
            return totalRestored;
        }

        Long endOffset() {
            return restoreEndOffset;
        }

        List<ConsumerRecord<byte[], byte[]>> bufferedRecords() {
            return bufferedRecords;
        }

        int bufferedLimitIndex() {
            return bufferedLimitIndex;
        }

        long calculateRestoreTime(final long restoreEndTimeNs) {
            return restoreEndTimeNs - restoreStartTimeNs;
        }
    }

    private static final long DEFAULT_OFFSET_UPDATE_MS = Duration.ofMinutes(5L).toMillis();

    // Windows the probe reads back from each partition's end. Not 1: under EOS the last offset is
    // usually a transaction control record, never delivered to a consumer, so probing there is a
    // guaranteed empty poll.
    private static final long[] PROBE_WINDOWS = {128L, 512L, 2048L};

    // One empty poll proves nothing: poll() returns as soon as any fetch lands, so a partition can
    // come back empty because another was served first.
    private static final int PROBE_IDLE_POLLS = 3;

    // Floor on the waiting a window is owed before it may be called empty: polls that return
    // immediately have not waited on a fetch, and the floor has to cover a widening, whose re-seek
    // discards the in-flight fetch and queues behind it -- one fetch in flight per broker.
    private static final int PROBE_MIN_WAIT_POLLS = 10;

    // Ceiling per window, so polls that return without waiting cannot spin the probe.
    private static final int PROBE_MAX_POLLS = 30;

    // How long a partition whose probe fell back is left alone, so a task corrupted, wiped and
    // re-registered in a loop cannot probe on every iteration. Only a failed probe arms it, so a
    // probe that is working is never suppressed.
    private static final Duration PROBE_RETRY_BACKOFF = Duration.ofSeconds(60);

    // Smallest stored-offset gap worth a probe: below it, replaying the gap costs about what the probe
    // spends, and the probe pauses every restoring partition while it runs. Tied to the widest probe
    // window so the relationship survives retuning.
    // The 8x is a conservative margin over the probe's cost as measured in load testing.
    private static final long PROBE_MIN_OFFSET_GAP = 8 * PROBE_WINDOWS[PROBE_WINDOWS.length - 1];

    private ChangelogReaderState state;

    // deliberately outlives unregister: a changelog that is corrupted and re-registered in a loop
    // must not forget that probing it has just failed
    private final Map<TopicPartition, Long> probeFailedAtMs = new HashMap<>();

    private final Time time;
    private final Logger log;
    private final Duration pollTime;
    private final long updateOffsetIntervalMs;

    // 1) we keep adding partitions to restore consumer whenever new tasks are registered with the state manager;
    // 2) we do not unassign partitions when we switch between standbys and actives, we just pause / resume them;
    // 3) we only remove an assigned partition when the corresponding task is being removed from the thread.
    private final Consumer<byte[], byte[]> restoreConsumer;
    private final StateRestoreListener stateRestoreListener;

    // source of the truth of the current registered changelogs;
    // NOTE a changelog would only be removed when its corresponding task
    // is being removed from the thread; otherwise it would stay in this map even after completed
    private final Map<TopicPartition, ChangelogMetadata> changelogs;

    // groupId is needed for the admin client to retrieve committed offsets
    private final String groupId;

    // the changelog reader needs the admin client to list end offsets and committed offsets
    private final Admin adminClient;

    private long lastUpdateOffsetTime;
    private final StandbyUpdateListener standbyUpdateListener;

    // The interval in which the streams-protocol heartbeat reports the end offsets of the standby changelogs,
    // or -1 if there is none
    private IntSupplier taskOffsetIntervalMs = () -> -1;
    // The isolation level of the restore consumer, whose fetches update the end offsets otherwise.
    private final IsolationLevel standbyEndOffsetIsolationLevel;
    private long lastStandbyEndOffsetRefreshMs;
    private StandbyEndOffsetRefresh pendingStandbyEndOffsetRefresh;

    /**
     * The admin requests of one refresh of the logical end offsets of standby changelogs: the end offsets of the
     * dedicated changelogs and the committed offsets of the source changelogs.
     */
    private static final class StandbyEndOffsetRefresh {
        private final Map<TopicPartition, ChangelogMetadata> changelogs;
        private final KafkaFuture<Map<TopicPartition, ListOffsetsResultInfo>> endOffsets;
        private final KafkaFuture<Map<TopicPartition, OffsetAndMetadata>> committedOffsets;

        private StandbyEndOffsetRefresh(
            final Map<TopicPartition, ChangelogMetadata> changelogs,
            final KafkaFuture<Map<TopicPartition, ListOffsetsResultInfo>> endOffsets,
            final KafkaFuture<Map<TopicPartition, OffsetAndMetadata>> committedOffsets
        ) {
            this.changelogs = changelogs;
            this.endOffsets = endOffsets;
            this.committedOffsets = committedOffsets;
        }

        private boolean isDone() {
            return endOffsets.isDone() && committedOffsets.isDone();
        }
    }

    public StoreChangelogReader(final Time time,
                                final StreamsConfig config,
                                final LogContext logContext,
                                final Admin adminClient,
                                final Consumer<byte[], byte[]> restoreConsumer,
                                final Map<String, Object> restoreConsumerConfigs,
                                final StateRestoreListener stateRestoreListener,
                                final StandbyUpdateListener standbyUpdateListener) {
        this.time = time;
        this.log = logContext.logger(StoreChangelogReader.class);
        this.state = ChangelogReaderState.ACTIVE_RESTORING;
        this.adminClient = adminClient;
        this.restoreConsumer = restoreConsumer;
        this.stateRestoreListener = stateRestoreListener;
        this.standbyUpdateListener = standbyUpdateListener;

        this.groupId = config.getString(StreamsConfig.APPLICATION_ID_CONFIG);
        this.pollTime = Duration.ofMillis(config.getLong(StreamsConfig.POLL_MS_CONFIG));
        this.updateOffsetIntervalMs = config.getLong(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG) == Long.MAX_VALUE ?
            DEFAULT_OFFSET_UPDATE_MS : config.getLong(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG);
        this.lastUpdateOffsetTime = 0L;
        this.standbyEndOffsetIsolationLevel = IsolationLevel.valueOf(
            String.valueOf(
                restoreConsumerConfigs.getOrDefault(ConsumerConfig.ISOLATION_LEVEL_CONFIG, ConsumerConfig.DEFAULT_ISOLATION_LEVEL)
            ).toUpperCase(Locale.ROOT)
        );
        this.lastStandbyEndOffsetRefreshMs = time.milliseconds();

        this.changelogs = new HashMap<>();
    }

    void setTaskOffsetIntervalMs(final IntSupplier taskOffsetIntervalMs) {
        this.taskOffsetIntervalMs = taskOffsetIntervalMs;
    }

    private static String recordEndOffset(final Long endOffset) {
        return endOffset == null ? "UNKNOWN (since it is for standby task)" : endOffset.toString();
    }

    private boolean hasRestoredToEnd(final ChangelogMetadata metadata) {
        final Long endOffset = metadata.restoreEndOffset;
        if (endOffset == null) {
            // end offset is not initialized meaning that it is from a standby task,
            // this should never happen since we only call this function for active task in restoring phase
            throw new IllegalStateException("End offset for changelog " + metadata + " is unknown when deciding " +
                "if it has completed restoration, this should never happen.");
        } else if (endOffset == 0) {
            // this is a special case, meaning there's nothing to be restored since the changelog has no data
            // OR the changelog is a source topic and there's no committed offset
            return true;
        } else if (metadata.bufferedRecords.isEmpty()) {
            // NOTE there are several corner cases that we need to consider:
            //  1) the end / committed offset returned from the consumer is the last offset + 1
            //  2) there could be txn markers as the last record if EOS is enabled at the producer
            //
            // It is possible that: the last record's offset == last txn marker offset - 1 == end / committed offset - 2
            //
            // So we make the following decision:
            //  1) if all the buffered records have been applied, then we compare the end offset with the
            //     current consumer's position, which is the "next" record to fetch, bypassing the txn marker already
            //  2) if not all the buffered records have been applied, then it means we are restricted by the end offset,
            //     and the consumer's position is likely already ahead of that end offset. Then we just need to check
            //     the first record in the remaining buffer and see if that record is no smaller than the end offset.
            final TopicPartition partition = metadata.storeMetadata.changelogPartition();
            try {
                return restoreConsumer.position(partition) >= endOffset;
            } catch (final TimeoutException timeoutException) {
                // re-throw to trigger `task.timeout.ms`
                throw timeoutException;
            } catch (final KafkaException e) {
                // this also includes InvalidOffsetException, which should not happen under normal
                // execution, hence it is also okay to wrap it as fatal StreamsException
                throw new StreamsException("Restore consumer get unexpected error trying to get the position " +
                    " of " + partition, e);
            }
        } else {
            return metadata.bufferedRecords.get(0).offset() >= endOffset;
        }
    }

    // Once some new tasks are created, we transit to restore them and pause on the existing standby tasks. It is
    // possible that when newly created tasks are created the changelog reader are still restoring existing
    // active tasks, and hence this function is idempotent and can be called multiple times.
    //
    // NOTE: even if the newly created tasks do not need any restoring, we still first transit to this state and then
    // immediately transit back -- there's no overhead of transiting back and forth but simplifies the logic a lot.
    @Override
    public void enforceRestoreActive() {
        if (state != ChangelogReaderState.ACTIVE_RESTORING) {
            log.debug("Transiting to restore active tasks: {}", changelogs);
            lastRestoreLogTime = 0L;

            // pause all partitions that are for standby tasks from the restore consumer
            pauseChangelogsFromRestoreConsumer(standbyRestoringChangelogs());

            state = ChangelogReaderState.ACTIVE_RESTORING;
        }
    }

    // Only after we've completed restoring all active tasks we'll then move back to resume updating standby tasks.
    // This function is NOT idempotent: if it is already in updating standby tasks mode, we should not call it again.
    //
    // NOTE: we do not clear completed active restoring changelogs or remove partitions from restore consumer either
    // upon completing them but only pause the corresponding partitions; the changelog metadata / partitions would only
    // be cleared when the corresponding task is being removed from the thread. In other words, the restore consumer
    // should contain all changelogs that are RESTORING or COMPLETED
    @Override
    public void transitToUpdateStandby() {
        if (state != ChangelogReaderState.ACTIVE_RESTORING) {
            throw new IllegalStateException(
                "The changelog reader is not restoring active tasks (is " + state + ") while trying to " +
                    "transit to update standby tasks: " + changelogs
            );
        }

        log.debug("Transiting to update standby tasks: {}", changelogs);

        // resume all standby restoring changelogs from the restore consumer
        resumeChangelogsFromRestoreConsumer(standbyRestoringChangelogs());
        // the restore consumer fetches the standby changelogs again, which makes a pending refresh obsolete
        pendingStandbyEndOffsetRefresh = null;

        state = ChangelogReaderState.STANDBY_UPDATING;
    }

    @Override
    public boolean isRestoringActive() {
        return state == ChangelogReaderState.ACTIVE_RESTORING;
    }

    /**
     * Since it is shared for multiple tasks and hence multiple state managers, the registration would take its
     * corresponding state manager as well for restoring.
     */
    @Override
    public void register(final TopicPartition partition, final ProcessorStateManager stateManager) {
        final StateStoreMetadata storeMetadata = stateManager.storeMetadata(partition);
        if (storeMetadata == null) {
            throw new IllegalStateException("Cannot find the corresponding state store metadata for changelog " +
                partition);
        }

        final ChangelogMetadata changelogMetadata = new ChangelogMetadata(storeMetadata, stateManager);

        // initializing limit offset to 0L for standby changelog to effectively disable any restoration until it is updated
        if (stateManager.taskType() == Task.TaskType.STANDBY && stateManager.changelogAsSource(partition)) {
            changelogMetadata.restoreEndOffset = 0L;
        }

        if (changelogs.putIfAbsent(partition, changelogMetadata) != null) {
            throw new IllegalStateException("There is already a changelog registered for " + partition +
                ", this should not happen: " + changelogs);
        }
    }

    @Override
    public void register(final Set<TopicPartition> changelogPartitions, final ProcessorStateManager stateManager) {
        for (final TopicPartition changelogPartition : changelogPartitions) {
            register(changelogPartition, stateManager);
        }
    }

    private ChangelogMetadata restoringChangelogByPartition(final TopicPartition partition) {
        final ChangelogMetadata changelogMetadata = changelogs.get(partition);
        if (changelogMetadata == null) {
            throw new IllegalStateException("The corresponding changelog restorer for " + partition +
                " does not exist, this should not happen.");
        }
        if (changelogMetadata.changelogState != ChangelogState.RESTORING) {
            throw new IllegalStateException("The corresponding changelog restorer for " + partition +
                " has already transited to completed state, this should not happen.");
        }

        return changelogMetadata;
    }

    private Set<ChangelogMetadata> registeredChangelogs() {
        return changelogs.values().stream()
            .filter(metadata -> metadata.changelogState == ChangelogState.REGISTERED)
            .collect(Collectors.toSet());
    }

    private Set<TopicPartition> restoringChangelogs() {
        return changelogs.values().stream()
            .filter(metadata -> metadata.changelogState == ChangelogState.RESTORING)
            .map(metadata -> metadata.storeMetadata.changelogPartition())
            .collect(Collectors.toSet());
    }

    private Set<TopicPartition> activeRestoringChangelogs() {
        return changelogs.values().stream()
            .filter(metadata -> metadata.changelogState == ChangelogState.RESTORING &&
                metadata.stateManager.taskType() == Task.TaskType.ACTIVE)
            .map(metadata -> metadata.storeMetadata.changelogPartition())
            .collect(Collectors.toSet());
    }

    private Set<TopicPartition> activeRestoringChangelogsOf(final Map<TaskId, Task> tasks) {
        return changelogs.values().stream()
            .filter(metadata -> metadata.changelogState == ChangelogState.RESTORING &&
                metadata.stateManager.taskType() == Task.TaskType.ACTIVE &&
                tasks.containsKey(metadata.stateManager.taskId()))
            .map(metadata -> metadata.storeMetadata.changelogPartition())
            .collect(Collectors.toSet());
    }

    private Set<TopicPartition> standbyRestoringChangelogs() {
        return changelogs.values().stream()
            .filter(metadata -> metadata.changelogState == ChangelogState.RESTORING &&
                metadata.stateManager.taskType() == Task.TaskType.STANDBY)
            .map(metadata -> metadata.storeMetadata.changelogPartition())
            .collect(Collectors.toSet());
    }

    @Override
    public boolean allChangelogsCompleted() {
        return changelogs.values().stream()
            .allMatch(metadata -> metadata.changelogState == ChangelogState.COMPLETED);
    }

    @Override
    public Set<TopicPartition> completedChangelogs() {
        return changelogs.values().stream()
            .filter(metadata -> metadata.changelogState == ChangelogState.COMPLETED)
            .map(metadata -> metadata.storeMetadata.changelogPartition())
            .collect(Collectors.toSet());
    }

    // the restore end offset if known: for an active task the end offset of the partition, capped at the committed
    // offset of the source topic for a source-topic changelog, and for a standby task on a source-topic changelog the
    // committed offset; otherwise one past the store's last changelog offset;
    // unknown for a registered standby changelog on a source topic, whose restore end offset is still the 0L from register()
    @Override
    public Map<TopicPartition, Long> logicalChangelogEndOffsets() {
        final Map<TopicPartition, Long> endOffsets = new HashMap<>(changelogs.size());
        for (final Map.Entry<TopicPartition, ChangelogMetadata> entry : changelogs.entrySet()) {
            final ChangelogMetadata metadata = entry.getValue();
            Long endOffset = metadata.restoreEndOffset;
            if (metadata.changelogState == ChangelogState.REGISTERED &&
                metadata.stateManager.taskType() == Task.TaskType.STANDBY &&
                metadata.stateManager.changelogAsSource(entry.getKey())) {
                endOffset = null;
            } else if (endOffset == null && metadata.storeMetadata.lastChangelogOffset() != null) {
                endOffset = metadata.storeMetadata.lastChangelogOffset() + 1L;
            }
            endOffsets.put(entry.getKey(), endOffset);
        }
        return endOffsets;
    }

    // 1. if there are any registered changelogs that needs initialization, try to initialize them first;
    // 2. if all changelogs have finished, return early;
    // 3. if there are any restoring changelogs, try to read from the restore consumer and process them.
    @Override
    public long restore(final Map<TaskId, Task> tasks, final long now) {
        initializeChangelogs(tasks, registeredChangelogs());

        if (state == ChangelogReaderState.STANDBY_UPDATING && !activeRestoringChangelogsOf(tasks).isEmpty()) {
            throw new IllegalStateException("Should not be in standby updating state if there are still un-completed " +
                "active changelogs of updating tasks");
        }

        if (allChangelogsCompleted()) {
            log.debug("Finished restoring all changelogs {}", changelogs.keySet());
            return 0L;
        }

        final Set<TopicPartition> restoringChangelogs = restoringChangelogs();
        if (restoringChangelogs.isEmpty()) {
            return 0L;
        }

        final Set<TopicPartition> fetchableChangelogs = fetchableChangelogs(tasks, restoringChangelogs);
        final ConsumerRecords<byte[], byte[]> polledRecords =
            pollRecordsFromRestoreConsumer(restoringChangelogs, fetchableChangelogs);

        for (final TopicPartition partition : polledRecords.partitions()) {
            bufferChangelogRecords(restoringChangelogByPartition(partition), polledRecords.records(partition));
        }

        long totalRestored = 0L;
        for (final TopicPartition partition : fetchableChangelogs) {
            // even if some partition do not have any accumulated data, we still trigger
            // restoring since some changelog may not need to restore any at all, and the
            // restore to end check needs to be executed still.
            // TODO: we always try to restore as a batch when some records are accumulated, which may result in
            //       small batches; this can be optimized in the future, e.g. wait longer for larger batches.
            final Task task = tasks.get(changelogs.get(partition).stateManager.taskId());

            try {
                final ChangelogMetadata changelogMetadata = changelogs.get(partition);
                totalRestored += restoreChangelog(task, changelogMetadata);
            } catch (final TimeoutException timeoutException) {
                task.maybeInitTaskTimeoutOrThrow(
                    time.milliseconds(),
                    timeoutException
                );
            } catch (final StreamsException streamsException) {
                // attach the failing task so the state updater reports only that task, not every restoring one
                if (streamsException.taskId().isEmpty()) {
                    streamsException.setTaskId(changelogs.get(partition).stateManager.taskId());
                }
                throw streamsException;
            }
        }

        maybeUpdateLimitOffsetsForStandbyChangelogs(tasks);
        maybeRefreshUnfetchedStandbyEndOffsets(tasks, now);

        maybeLogRestorationProgress();

        return totalRestored;
    }

    private ConsumerRecords<byte[], byte[]> pollRecordsFromRestoreConsumer(
        final Set<TopicPartition> restoringChangelogs,
        final Set<TopicPartition> fetchableChangelogs
    ) {
        final ConsumerRecords<byte[], byte[]> polledRecords;

        try {
            pauseResumePartitions(restoringChangelogs, fetchableChangelogs);

            polledRecords = restoreConsumer.poll(pollTime);

            // TODO (?) If we cannot fetch records during restore, should we trigger `task.timeout.ms` ?
            // TODO (?) If we cannot fetch records for standby task, should we trigger `task.timeout.ms` ?
        } catch (final InvalidOffsetException e) {
            log.warn("Encountered " + e.getClass().getName() +
                " fetching records from restore consumer for partitions " + e.partitions() + ", it is likely that " +
                "the consumer's position has fallen out of the topic partition offset range because the topic was " +
                "truncated or compacted on the broker, marking the corresponding tasks as corrupted and re-initializing " +
                "it later.", e);

            final Set<TaskId> corruptedTasks = new HashSet<>();
            e.partitions().forEach(partition -> corruptedTasks.add(changelogs.get(partition).stateManager.taskId()));
            throw new TaskCorruptedException(corruptedTasks, e);
        } catch (final InterruptException interruptException) {
            throw interruptException;
        } catch (final KafkaException e) {
            throw new StreamsException("Restore consumer get unexpected error polling records.", e);
        }

        return polledRecords;
    }

    private void pauseResumePartitions(
        final Set<TopicPartition> restoringChangelogs,
        final Set<TopicPartition> fetchableChangelogs
    ) {
        // fetching more for a partition whose buffer holds records beyond the limit would only grow the buffer,
        // so it is paused but stays in fetchableChangelogs: restore still applies its buffered records up to the limit.
        // This is evaluated before every poll, so it also re-pauses partitions resumed by transitToUpdateStandby()
        final Set<TopicPartition> toResume = fetchableChangelogs.stream()
            .filter(partition -> !changelogs.get(partition).hasBufferedRecordsBeyondLimit())
            .collect(Collectors.toSet());
        final Set<TopicPartition> toPause = new HashSet<>(restoringChangelogs);
        toPause.removeAll(toResume);
        restoreConsumer.resume(toResume);
        restoreConsumer.pause(toPause);
    }

    /**
     * The restoring changelogs the restore consumer fetches from in this state: those of active tasks while
     * {@link ChangelogReaderState#ACTIVE_RESTORING}, those of standby tasks while
     * {@link ChangelogReaderState#STANDBY_UPDATING}, and in both cases only for tasks in {@code tasks}, which
     * excludes paused tasks.
     */
    private Set<TopicPartition> fetchableChangelogs(
        final Map<TaskId, Task> tasks,
        final Set<TopicPartition> restoringChangelogs
    ) {
        final TaskType fetchedTaskType = state == ChangelogReaderState.ACTIVE_RESTORING ? TaskType.ACTIVE : TaskType.STANDBY;
        return restoringChangelogs.stream()
            .filter(partition -> {
                final ProcessorStateManager manager = changelogs.get(partition).stateManager;
                return manager.taskType() == fetchedTaskType && tasks.containsKey(manager.taskId());
            })
            .collect(Collectors.toSet());
    }

    private void maybeLogRestorationProgress() {
        if (state == ChangelogReaderState.ACTIVE_RESTORING) {
            if (time.milliseconds() - lastRestoreLogTime > RESTORE_LOG_INTERVAL_MS) {
                final Set<TopicPartition> topicPartitions = activeRestoringChangelogs();
                if (!topicPartitions.isEmpty()) {
                    final StringBuilder builder = new StringBuilder().append("Restoration in progress for ")
                                                                     .append(topicPartitions.size())
                                                                     .append(" partitions.");
                    for (final TopicPartition partition : topicPartitions) {
                        final ChangelogMetadata changelogMetadata = restoringChangelogByPartition(partition);
                        builder.append(" {")
                               .append(partition)
                               .append(": ")
                               .append("position=")
                               .append(getPositionString(partition, changelogMetadata))
                               .append(", end=")
                               .append(changelogMetadata.restoreEndOffset)
                               .append(", totalRestored=")
                               .append(changelogMetadata.totalRestored)
                               .append("}");
                    }
                    log.info(builder.toString());
                    lastRestoreLogTime = time.milliseconds();
                }
            }
        } else {
            lastRestoreLogTime = 0L;
        }
    }

    private static String getPositionString(final TopicPartition partition,
                                            final ChangelogMetadata changelogMetadata) {
        final ProcessorStateManager stateManager = changelogMetadata.stateManager;
        final Long offsets = stateManager.changelogOffsets().get(partition);
        return offsets == null ? "unknown" : String.valueOf(offsets);
    }

    private void maybeUpdateLimitOffsetsForStandbyChangelogs(final Map<TaskId, Task> tasks) {
        // we only consider updating the limit offset for standbys if we are not restoring active tasks
        if (state == ChangelogReaderState.STANDBY_UPDATING &&
            updateOffsetIntervalMs < time.milliseconds() - lastUpdateOffsetTime) {

            // when the interval has elapsed we should try to update the limit offset for standbys reading from
            // a source changelog with the new committed offset, unless there are no buffered records since
            // we only need the limit when processing new records
            // for other changelog partitions we do not need to update limit offset at all since we never need to
            // check when it completes based on limit offset anyways: the end offset would keep increasing and the
            // standby never need to stop
            // changelogs of paused tasks, which are not in tasks, are skipped: they are not restored until resumed, so
            // their limit offsets are not needed, and their tasks shouldn't have their task timeout started when the
            // lookup of committed offsets fails
            //
            // A partition paused for buffered records beyond the limit resumes only once its limit offset is raised:
            // by this update, or by maybeRefreshUnfetchedStandbyEndOffsets() while active tasks restore.
            // Such a partition always has buffered records, so the check below never skips the update for it.
            final Set<TopicPartition> changelogsWithLimitOffsets = changelogs.entrySet().stream()
                .filter(entry -> entry.getValue().stateManager.taskType() == Task.TaskType.STANDBY &&
                    entry.getValue().stateManager.changelogAsSource(entry.getKey()) &&
                    tasks.containsKey(entry.getValue().stateManager.taskId()))
                .map(Map.Entry::getKey).collect(Collectors.toSet());

            if (changelogsWithLimitOffsets.stream().anyMatch(partition -> !changelogs.get(partition).bufferedRecords().isEmpty())) {
                updateLimitOffsetsForStandbyChangelogs(committedOffsetForChangelogs(tasks, changelogsWithLimitOffsets));
                lastUpdateOffsetTime = time.milliseconds();
            }
        }
    }

    /**
     * Refreshes the logical end offsets of the standby changelogs that the restore consumer does not fetch from while
     * {@link ChangelogReaderState#ACTIVE_RESTORING}. Applies the result of the previous refresh once it is complete,
     * and requests a new one at most once per task offset interval. The requests go through the admin client without
     * waiting for the result, so they never block the restoration of the active tasks.
     */
    private void maybeRefreshUnfetchedStandbyEndOffsets(final Map<TaskId, Task> tasks, final long now) {
        if (state != ChangelogReaderState.ACTIVE_RESTORING) {
            return;
        }
        final int intervalMs = taskOffsetIntervalMs.getAsInt();
        if (intervalMs < 0) {
            return;
        }
        if (pendingStandbyEndOffsetRefresh != null) {
            if (!pendingStandbyEndOffsetRefresh.isDone()) {
                return;
            }
            applyStandbyEndOffsetRefresh(pendingStandbyEndOffsetRefresh);
            pendingStandbyEndOffsetRefresh = null;
        }
        if (now - lastStandbyEndOffsetRefreshMs < intervalMs) {
            return;
        }
        final Map<TopicPartition, ChangelogMetadata> unfetchedChangelogs = unfetchedStandbyChangelogs(tasks);
        if (unfetchedChangelogs.isEmpty()) {
            return;
        }
        lastStandbyEndOffsetRefreshMs = now;
        pendingStandbyEndOffsetRefresh = requestStandbyEndOffsets(unfetchedChangelogs);
    }

    /**
     * The restoring changelogs of the standby tasks in {@code tasks}, which the restore consumer does not fetch from
     * while {@link ChangelogReaderState#ACTIVE_RESTORING}.
     */
    private Map<TopicPartition, ChangelogMetadata> unfetchedStandbyChangelogs(final Map<TaskId, Task> tasks) {
        final Map<TopicPartition, ChangelogMetadata> unfetchedChangelogs = new HashMap<>();
        for (final ChangelogMetadata metadata : changelogs.values()) {
            final ProcessorStateManager stateManager = metadata.stateManager;
            if (metadata.changelogState == ChangelogState.RESTORING
                && stateManager.taskType() == TaskType.STANDBY
                && tasks.containsKey(stateManager.taskId())) {
                unfetchedChangelogs.put(metadata.storeMetadata.changelogPartition(), metadata);
            }
        }
        return unfetchedChangelogs;
    }

    private StandbyEndOffsetRefresh requestStandbyEndOffsets(final Map<TopicPartition, ChangelogMetadata> unfetchedChangelogs) {
        final Set<TopicPartition> dedicatedChangelogs = new HashSet<>();
        final Set<TopicPartition> sourceChangelogs = new HashSet<>();
        for (final Map.Entry<TopicPartition, ChangelogMetadata> entry : unfetchedChangelogs.entrySet()) {
            if (entry.getValue().stateManager.changelogAsSource(entry.getKey())) {
                sourceChangelogs.add(entry.getKey());
            } else {
                dedicatedChangelogs.add(entry.getKey());
            }
        }

        final KafkaFuture<Map<TopicPartition, ListOffsetsResultInfo>> endOffsets = dedicatedChangelogs.isEmpty() ?
            KafkaFuture.completedFuture(Map.of()) :
            adminClient.listOffsets(
                dedicatedChangelogs.stream().collect(Collectors.toMap(Function.identity(), tp -> OffsetSpec.latest())),
                new ListOffsetsOptions(standbyEndOffsetIsolationLevel)
            ).all();
        final KafkaFuture<Map<TopicPartition, OffsetAndMetadata>> committedOffsets = sourceChangelogs.isEmpty() ?
            KafkaFuture.completedFuture(Map.of()) :
            adminClient.listConsumerGroupOffsets(
                Map.of(groupId, new ListConsumerGroupOffsetsSpec().topicPartitions(sourceChangelogs)),
                new ListConsumerGroupOffsetsOptions().requireStable(true)
            ).partitionsToOffsetAndMetadata(groupId);
        return new StandbyEndOffsetRefresh(unfetchedChangelogs, endOffsets, committedOffsets);
    }

    /**
     * Raises the last changelog offset of each refreshed dedicated changelog to one below its end offset, and the limit
     * offset of each refreshed source changelog to its committed offset. Skips a changelog that was unregistered or
     * registered again since the request, and a request that failed.
     */
    private void applyStandbyEndOffsetRefresh(final StandbyEndOffsetRefresh refresh) {
        final Map<TopicPartition, ListOffsetsResultInfo> endOffsets = refreshResult(refresh.endOffsets, refresh);
        final Map<TopicPartition, OffsetAndMetadata> committedOffsets = refreshResult(refresh.committedOffsets, refresh);
        for (final Map.Entry<TopicPartition, ChangelogMetadata> entry : refresh.changelogs.entrySet()) {
            final TopicPartition partition = entry.getKey();
            final ChangelogMetadata metadata = entry.getValue();
            if (changelogs.get(partition) != metadata) {
                continue;
            }
            final ListOffsetsResultInfo endOffset = endOffsets.get(partition);
            if (endOffset != null) {
                final Long lastChangelogOffset = metadata.storeMetadata.lastChangelogOffset();
                if (lastChangelogOffset == null || endOffset.offset() - 1L > lastChangelogOffset) {
                    metadata.storeMetadata.setLastChangelogOffset(endOffset.offset() - 1L);
                }
            }
            final OffsetAndMetadata committedOffset = committedOffsets.get(partition);
            if (committedOffset != null
                && (metadata.restoreEndOffset == null || committedOffset.offset() > metadata.restoreEndOffset)) {
                setStandbyLimitOffset(metadata, committedOffset.offset());
            }
        }
    }

    /**
     * The result of {@code future}, or an empty map if the request failed, which keeps the logical end offsets at their
     * last values. A stale end offset under-reports the lag, which at worst costs a catch-up restore once the task
     * becomes active; an unknown one would make the broker count the task as not caught up until a refresh succeeds.
     */
    private <V> Map<TopicPartition, V> refreshResult(
        final KafkaFuture<Map<TopicPartition, V>> future,
        final StandbyEndOffsetRefresh refresh
    ) {
        try {
            return future.get();
        } catch (final ExecutionException e) {
            log.debug(
                String.format(
                    "Could not refresh the end offsets of the standby changelogs %s, will retry after the task offset interval",
                    refresh.changelogs.keySet()
                ),
                e
            );
            return Map.of();
        } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
            return Map.of();
        }
    }

    private void bufferChangelogRecords(final ChangelogMetadata changelogMetadata, final List<ConsumerRecord<byte[], byte[]>> records) {
        // update the buffered records and limit index with the fetched records
        for (final ConsumerRecord<byte[], byte[]> record : records) {
            // filter polled records for null-keys and also possibly update buffer limit index
            if (record.key() == null) {
                log.warn("Read changelog record with null key from changelog {} at offset {}, " +
                    "skipping it for restoration", changelogMetadata.storeMetadata.changelogPartition(), record.offset());
            } else {
                changelogMetadata.bufferedRecords.add(record);
                final long offset = record.offset();
                if (changelogMetadata.restoreEndOffset == null || offset < changelogMetadata.restoreEndOffset) {
                    changelogMetadata.bufferedLimitIndex = changelogMetadata.bufferedRecords.size();
                }
            }
        }
    }

    /**
     * restore a changelog with its buffered records if there's any; for active changelogs also check if
     * it has completed the restoration and can transit to COMPLETED state and trigger restore callbacks
     *
     * @return number of records restored
     */
    private int restoreChangelog(final Task task, final ChangelogMetadata changelogMetadata) {
        final ProcessorStateManager stateManager = changelogMetadata.stateManager;
        final StateStoreMetadata storeMetadata = changelogMetadata.storeMetadata;
        final TopicPartition partition = storeMetadata.changelogPartition();
        final String storeName = storeMetadata.store().name();
        final int numRecords = changelogMetadata.bufferedLimitIndex;

        if (numRecords != 0) {
            final List<ConsumerRecord<byte[], byte[]>> records = changelogMetadata.bufferedRecords.subList(0, numRecords);
            // null while unknown
            final Long storeOffsetBeforeRestore = storeMetadata.offset();
            final OptionalLong optionalLag = restoreConsumer.currentLag(partition);
            stateManager.restore(storeMetadata, records, optionalLag);

            // NOTE here we use removeRange of ArrayList in order to achieve efficiency with range shifting,
            // otherwise one-at-a-time removal or addition would be very costly; if all records are restored
            // then we can further optimize to save the array-shift but just set array elements to null
            if (numRecords < changelogMetadata.bufferedRecords.size()) {
                records.clear();
            } else {
                changelogMetadata.bufferedRecords.clear();
            }

            final long lastRestoredOffset = storeMetadata.offset();
            recordRestorationProgress(task, changelogMetadata, numRecords, storeOffsetBeforeRestore, lastRestoredOffset + 1);

            log.trace("Restored {} records from changelog {} to store {}, end offset is {}, last restored offset is {}",
                numRecords, partition, storeName, recordEndOffset(changelogMetadata.restoreEndOffset), lastRestoredOffset);

            changelogMetadata.bufferedLimitIndex = 0;
            changelogMetadata.totalRestored += numRecords;

            // do not trigger restore listener if we are processing standby tasks
            if (changelogMetadata.stateManager.taskType() == Task.TaskType.ACTIVE) {
                try {
                    stateRestoreListener.onBatchRestored(partition, storeName, lastRestoredOffset, numRecords);
                } catch (final Exception e) {
                    throw new StreamsException("State restore listener failed on batch restored", e);
                }
            } else if (changelogMetadata.stateManager.taskType() == TaskType.STANDBY) {
                try {
                    standbyUpdateListener.onBatchLoaded(partition, storeName, stateManager.taskId(), lastRestoredOffset, numRecords, storeMetadata.lastChangelogOffset());
                } catch (final Exception e) {
                    throw new StreamsException("Standby updater listener failed on batch loaded", e);
                }
            }
        }

        // we should check even if there's nothing restored, but do not check completed if we are processing standby tasks
        if (changelogMetadata.stateManager.taskType() == Task.TaskType.ACTIVE && hasRestoredToEnd(changelogMetadata)) {
            log.info("Finished restoring changelog {} to store {} with a total number of {} records",
                partition, storeName, changelogMetadata.totalRestored);

            // account for any offset slots past the last restored record (e.g. trailing transaction
            // markers) so the remaining-records metric reaches exactly zero on completion
            recordRestorationProgress(task, changelogMetadata, 0, storeMetadata.offset(), changelogMetadata.restoreEndOffset);

            // restoration reached the end offset: advance to restoreEndOffset, not the consumer position,
            // which may already be past buffered records that were never applied
            stateManager.advanceRestoredOffsetTo(storeMetadata, changelogMetadata.restoreEndOffset);

            changelogMetadata.transitTo(ChangelogState.COMPLETED);
            pauseChangelogsFromRestoreConsumer(Set.of(partition));
            if (storeMetadata.store() instanceof MeteredStateStore) {
                ((MeteredStateStore) storeMetadata.store()).recordRestoreTime(changelogMetadata.calculateRestoreTime(time.nanoseconds()));
            }

            try {
                stateRestoreListener.onRestoreEnd(partition, storeName, changelogMetadata.totalRestored);
            } catch (final Exception e) {
                throw new StreamsException("State restore listener failed on restore completed", e);
            }
        } else if (changelogMetadata.stateManager.taskType() == TaskType.STANDBY) {
            maybeAdvanceStandbyRestoredOffset(stateManager, changelogMetadata, storeMetadata, partition);
        }

        if (numRecords > 0 || changelogMetadata.state().equals(ChangelogState.COMPLETED)) {
            task.clearTaskTimeout();
        }

        return numRecords;
    }

    /**
     * Advance a standby store's restored offset only once restoration has actually reached the end
     * offset — the limit offset for changelogs piggy-backed on a source topic. A zero-record poll is
     * not sufficient: retention seeks, source buffering, and incomplete fetches can leave the consumer
     * at a non-zero position while records remain to apply. A dedicated changelog that has reached its end also
     * records its last changelog offset.
     */
    private void maybeAdvanceStandbyRestoredOffset(final ProcessorStateManager stateManager,
                                                   final ChangelogMetadata changelogMetadata,
                                                   final StateStoreMetadata storeMetadata,
                                                   final TopicPartition partition) {
        if (!changelogMetadata.bufferedRecords().isEmpty()) {
            return;
        }
        // position() uses a zero timeout: this runs on every restore loop for every standby changelog being
        // updated, so it must never block on an unresolved position
        try {
            final Long restoreEndOffset = changelogMetadata.restoreEndOffset;
            if (restoreEndOffset == null) {
                // dedicated changelog (no restoreEndOffset): lag == 0 with an empty buffer means the
                // consumer is at the log-end offset with every fetched record applied; position() is
                // the next offset to fetch, not last-applied
                final OptionalLong lag = restoreConsumer.currentLag(partition);
                if (lag.isPresent() && lag.getAsLong() == 0L) {
                    final long position = restoreConsumer.position(partition, Duration.ZERO);
                    stateManager.advanceRestoredOffsetTo(storeMetadata, position);
                    // the last changelog offset is otherwise only learned from a restored batch, which never comes
                    // when there is nothing to restore; -1 for an empty changelog
                    storeMetadata.setLastChangelogOffset(position - 1L);
                }
            } else if (restoreEndOffset > 0L) {
                // source changelog: restoreEndOffset is the committed-offset limit; advance only up to
                // that limit, never the live position past unapplied/uncommitted records
                final long position = restoreConsumer.position(partition, Duration.ZERO);
                if (position >= restoreEndOffset) {
                    stateManager.advanceRestoredOffsetTo(storeMetadata, restoreEndOffset);
                }
            }
        } catch (final TimeoutException timeoutException) {
            // Leave the offset unchanged; the next restore loop retries.
            log.debug("Position of standby changelog partition {} is not yet known, not advancing its restored offset", partition);
        }
    }

    /**
     * Record restoration progress: restore-total/restore-rate advance by the records restored
     * ({@code numRecords}), while the remaining-records metric is decremented by the offset slots
     * between {@code storeOffsetBeforeRestore} (or {@code restoreStartOffset} if null) and {@code restoredToOffset}.
     * Measuring the latter in offset slots accounts for offsets the restore consumer never returns
     * (transaction markers, compacted records) so it reaches exactly zero on completion.
     */
    private void recordRestorationProgress(final Task task,
                                           final ChangelogMetadata changelogMetadata,
                                           final long numRecords,
                                           final Long storeOffsetBeforeRestore,
                                           final long restoredToOffset) {
        // clamp to the position restoration started from: after skipping past the store offset, the first
        // batch's storeOffsetBeforeRestore is behind restoreStartOffset; measuring from it would decrement
        // the remaining-records metric by the whole skipped gap
        final long restoredFromOffset = storeOffsetBeforeRestore == null
            ? changelogMetadata.restoreStartOffset
            : Math.max(changelogMetadata.restoreStartOffset, storeOffsetBeforeRestore + 1);
        final long numOffsets = Math.max(restoredToOffset - restoredFromOffset, 0L);
        task.recordRestoration(time, numRecords, numOffsets, false);
    }

    private Set<Task> getTasksFromPartitions(final Map<TaskId, Task> tasks,
                                             final Set<TopicPartition> partitions) {
        final Set<Task> result = new HashSet<>();
        for (final TopicPartition partition : partitions) {
            result.add(tasks.get(changelogs.get(partition).stateManager.taskId()));
        }
        return result;
    }

    private void clearTaskTimeout(final Set<Task> tasks) {
        tasks.forEach(Task::clearTaskTimeout);
    }

    private void maybeInitTaskTimeoutOrThrow(final Set<Task> tasks,
                                             final Exception cause) {
        final long now = time.milliseconds();
        tasks.forEach(t -> t.maybeInitTaskTimeoutOrThrow(now, cause));
    }

    private Map<TopicPartition, Long> committedOffsetForChangelogs(final Map<TaskId, Task> tasks, final Set<TopicPartition> partitions) {
        if (partitions.isEmpty()) {
            return Map.of();
        }

        try {
            // those which do not have a committed offset would default to 0
            final ListConsumerGroupOffsetsOptions options = new ListConsumerGroupOffsetsOptions()
                .requireStable(true);
            final ListConsumerGroupOffsetsSpec spec = new ListConsumerGroupOffsetsSpec()
                .topicPartitions(new ArrayList<>(partitions));
            final Map<TopicPartition, Long> committedOffsets =
                adminClient.listConsumerGroupOffsets(
                        Map.of(groupId, spec),
                        options
                    )
                    .partitionsToOffsetAndMetadata(groupId).get().entrySet()
                    .stream()
                    .collect(Collectors.toMap(Map.Entry::getKey, e -> e.getValue() == null ? 0L : e.getValue().offset()));

            clearTaskTimeout(getTasksFromPartitions(tasks, partitions));
            return committedOffsets;
        } catch (final TimeoutException | InterruptedException | ExecutionException retriableException) {
            log.debug("Could not retrieve the committed offsets for partitions {} due to {}, will retry in the next run loop",
                partitions, retriableException.toString());
            maybeInitTaskTimeoutOrThrow(getTasksFromPartitions(tasks, partitions), retriableException);
            return Map.of();
        } catch (final KafkaException e) {
            throw new StreamsException(String.format("Failed to retrieve committed offsets for %s", partitions), e);
        }
    }

    private void filterNewPartitionsToRestore(final Map<TaskId, Task> tasks, final Set<ChangelogMetadata> newPartitionsToRestore) {
        newPartitionsToRestore.removeIf(changelogMetadata ->
            !tasks.containsKey(changelogs.get(changelogMetadata.storeMetadata.changelogPartition()).stateManager.taskId()));
    }

    private Map<TopicPartition, Long> endOffsetForChangelogs(final Map<TaskId, Task> tasks, final Set<TopicPartition> partitions) {
        if (partitions.isEmpty()) {
            return Map.of();
        }

        try {
            // we always use read_uncommitted to get log end offset since the last committed txn may have not advanced the LSO for EOS,
            // see KAFKA-10167 for more details
            final ListOffsetsOptions options = new ListOffsetsOptions(IsolationLevel.READ_UNCOMMITTED);
            final Map<TopicPartition, OffsetSpec> offsetSpecs =
                partitions.stream().collect(Collectors.toMap(Function.identity(), tp -> OffsetSpec.latest()));
            final Map<TopicPartition, Long> logEndOffsets = adminClient.listOffsets(offsetSpecs, options)
                .all().get().entrySet()
                .stream().collect(Collectors.toMap(Map.Entry::getKey, entry -> entry.getValue().offset()));

            clearTaskTimeout(getTasksFromPartitions(tasks, partitions));
            return logEndOffsets;
        } catch (final TimeoutException | InterruptedException | ExecutionException retriableException) {
            log.debug("Could not fetch all end offsets for {} due to {}, will retry in the next run loop",
                partitions, retriableException.toString());
            maybeInitTaskTimeoutOrThrow(getTasksFromPartitions(tasks, partitions), retriableException);
            return Map.of();
        } catch (final KafkaException e) {
            throw new StreamsException(String.format("Failed to retrieve end offsets for %s", partitions), e);
        }
    }

    private void updateLimitOffsetsForStandbyChangelogs(final Map<TopicPartition, Long> committedOffsets) {
        for (final ChangelogMetadata metadata : changelogs.values()) {
            final TopicPartition partition = metadata.storeMetadata.changelogPartition();
            if (metadata.stateManager.taskType() == Task.TaskType.STANDBY &&
                metadata.stateManager.changelogAsSource(partition) &&
                committedOffsets.containsKey(partition)) {

                final Long newLimit = committedOffsets.get(partition);
                final Long previousLimit = metadata.restoreEndOffset;

                if (previousLimit != null && previousLimit > newLimit) {
                    throw new IllegalStateException("Offset limit should monotonically increase, but was reduced for partition " +
                        partition + ". New limit: " + newLimit + ". Previous limit: " + previousLimit);
                }

                setStandbyLimitOffset(metadata, newLimit);
            }
        }
    }

    private static void setStandbyLimitOffset(final ChangelogMetadata metadata, final long limitOffset) {
        metadata.restoreEndOffset = limitOffset;

        // update the limit index for buffered records
        while (metadata.bufferedLimitIndex < metadata.bufferedRecords.size() &&
            metadata.bufferedRecords.get(metadata.bufferedLimitIndex).offset() < metadata.restoreEndOffset)
            metadata.bufferedLimitIndex++;
    }

    /**
     * Removes the standby changelogs whose committed offset was not found from {@code newPartitionsToRestore}, so they
     * stay registered and the next loop retries the lookup, like for an active changelog without an end offset.
     */
    private void removeStandbyChangelogsWithoutCommittedOffset(
        final Set<ChangelogMetadata> newPartitionsToRestore,
        final Set<TopicPartition> partitionsToFindCommittedOffset,
        final Map<TopicPartition, Long> committedOffsets
    ) {
        for (final TopicPartition partition : partitionsToFindCommittedOffset) {
            final ChangelogMetadata changelogMetadata = changelogs.get(partition);
            if (changelogMetadata.stateManager.taskType() == Task.TaskType.STANDBY && !committedOffsets.containsKey(partition)) {
                newPartitionsToRestore.remove(changelogMetadata);

                log.debug("Committed offset for changelog {} cannot be found; will retry in the next time.", partition);
            }
        }
    }

    private void initializeChangelogs(final Map<TaskId, Task> tasks,
                                      final Set<ChangelogMetadata> newPartitionsToRestore) {
        // for those changelog partitions whose tasks are not included, in means those tasks
        // are paused at the moment, and hence we should not try to initialize those
        // changelogs yet
        filterNewPartitionsToRestore(tasks, newPartitionsToRestore);

        if (newPartitionsToRestore.isEmpty()) {
            return;
        }

        // for active changelogs, we need to find their end offset before transit to restoring
        // if the changelog is on source topic, then its end offset should be the minimum of
        // its committed offset and its end offset; for standby tasks that use source topics
        // as changelogs, we want to initialize their limit offsets as committed offsets as well
        final Set<TopicPartition> newPartitionsToFindEndOffset = new HashSet<>();
        final Set<TopicPartition> newPartitionsToFindCommittedOffset = new HashSet<>();

        for (final ChangelogMetadata metadata : newPartitionsToRestore) {
            final TopicPartition partition = metadata.storeMetadata.changelogPartition();

            // TODO K9113: when TaskType.GLOBAL is added we need to modify this
            if (metadata.stateManager.taskType() == Task.TaskType.ACTIVE) {
                newPartitionsToFindEndOffset.add(partition);
            }

            if (metadata.stateManager.changelogAsSource(partition)) {
                newPartitionsToFindCommittedOffset.add(partition);
            }
        }

        // NOTE we assume that all requested partitions will be included in the returned map for both end/committed
        // offsets, i.e., it would not return partial result and would timeout if some of the results cannot be found
        final Map<TopicPartition, Long> endOffsets = endOffsetForChangelogs(tasks, newPartitionsToFindEndOffset);
        final Map<TopicPartition, Long> committedOffsets = committedOffsetForChangelogs(tasks, newPartitionsToFindCommittedOffset);

        for (final TopicPartition partition : newPartitionsToFindEndOffset) {
            final ChangelogMetadata changelogMetadata = changelogs.get(partition);
            final Long endOffset = endOffsets.get(partition);
            final Long committedOffset = newPartitionsToFindCommittedOffset.contains(partition) ?
                committedOffsets.get(partition) : Long.valueOf(Long.MAX_VALUE);

            if (endOffset != null && committedOffset != null) {
                if (changelogMetadata.restoreEndOffset != null) {
                    throw new IllegalStateException("End offset for " + partition +
                        " should only be initialized once. Existing value: " + changelogMetadata.restoreEndOffset +
                        ", new value: (" + endOffset + ", " + committedOffset + ")");
                }

                changelogMetadata.restoreEndOffset = Math.min(endOffset, committedOffset);

                log.info("End offset for changelog {} initialized as {}.", partition, changelogMetadata.restoreEndOffset);
            } else {
                if (!newPartitionsToRestore.remove(changelogMetadata)) {
                    throw new IllegalStateException("New changelogs to restore " + newPartitionsToRestore +
                        " does not contain the one looking for end offset: " + partition + ", this should not happen.");
                }

                log.info("End offset for changelog {} cannot be found; will retry in the next time.", partition);
            }
        }

        removeStandbyChangelogsWithoutCommittedOffset(newPartitionsToRestore, newPartitionsToFindCommittedOffset, committedOffsets);

        // try initializing limit offsets for standby tasks for the first time
        if (!committedOffsets.isEmpty()) {
            updateLimitOffsetsForStandbyChangelogs(committedOffsets);
        }

        // add new partitions to the restore consumer and transit them to restoring state
        addChangelogsToRestoreConsumer(newPartitionsToRestore.stream().map(metadata -> metadata.storeMetadata.changelogPartition())
            .collect(Collectors.toSet()));

        newPartitionsToRestore.forEach(metadata -> metadata.transitTo(ChangelogState.RESTORING));

        // if it is in the active restoring mode, we immediately pause those standby changelogs
        // here we just blindly pause all (including the existing and newly added)
        if (state == ChangelogReaderState.ACTIVE_RESTORING) {
            pauseChangelogsFromRestoreConsumer(standbyRestoringChangelogs());
        }

        // prepare newly added partitions of the restore consumer by setting their starting position
        prepareChangelogs(tasks, newPartitionsToRestore);
    }

    private void addChangelogsToRestoreConsumer(final Set<TopicPartition> partitions) {
        if (partitions.isEmpty())
            return;

        final Set<TopicPartition> assignment = new HashSet<>(restoreConsumer.assignment());

        // the current assignment should not contain any of the new partitions
        if (assignment.removeAll(partitions)) {
            throw new IllegalStateException("The current assignment " + restoreConsumer.assignment() + " " +
                "already contains some of the new partitions " + partitions);
        }
        assignment.addAll(partitions);
        restoreConsumer.assign(assignment);

        log.debug("Added partitions {} to the restore consumer, current assignment is {}", partitions, assignment);
    }

    private void pauseChangelogsFromRestoreConsumer(final Collection<TopicPartition> partitions) {
        final Set<TopicPartition> assignment = new HashSet<>(restoreConsumer.assignment());

        // the current assignment should contain all the partitions to pause
        if (!assignment.containsAll(partitions)) {
            throw new IllegalStateException("The current assignment " + assignment + " " +
                "does not contain some of the partitions " + partitions + " for pausing.");
        }
        restoreConsumer.pause(partitions);

        log.debug("Paused partitions {} from the restore consumer", partitions);
    }

    private void removeChangelogsFromRestoreConsumer(final Collection<TopicPartition> partitions) {
        if (partitions.isEmpty()) {
            return;
        }

        final Set<TopicPartition> assignment = new HashSet<>(restoreConsumer.assignment());

        // the current assignment should contain all the partitions to remove
        if (!assignment.containsAll(partitions)) {
            throw new IllegalStateException("The current assignment " + assignment + " " +
                "does not contain some of the partitions " + partitions + " for removing.");
        }
        assignment.removeAll(partitions);
        restoreConsumer.assign(assignment);
    }

    private void resumeChangelogsFromRestoreConsumer(final Collection<TopicPartition> partitions) {
        final Set<TopicPartition> assignment = new HashSet<>(restoreConsumer.assignment());

        // the current assignment should contain all the partitions to resume
        if (!assignment.containsAll(partitions)) {
            throw new IllegalStateException("The current assignment " + assignment + " " +
                "does not contain some of the partitions " + partitions + " for resuming.");
        }
        restoreConsumer.resume(partitions);

        log.debug("Resumed partitions {} from the restore consumer", partitions);
    }

    private void prepareChangelogs(final Map<TaskId, Task> tasks,
                                   final Set<ChangelogMetadata> newPartitionsToRestore) {
        // separate those who do not have the current offset loaded from the store
        final Set<TopicPartition> newSeekToBeginningPartitions = new HashSet<>();
        final Map<TopicPartition, Long> newWindowedPartitionsRetention = new HashMap<>();
        // for a partition with a stored offset routed through the probe, the stored offset + 1 it may never seek below
        final Map<TopicPartition, Long> newPartitionsFloor = new HashMap<>();

        for (final ChangelogMetadata changelogMetadata : newPartitionsToRestore) {
            final StateStoreMetadata storeMetadata = changelogMetadata.storeMetadata;
            final TopicPartition partition = storeMetadata.changelogPartition();
            final Long storeOffset = storeMetadata.offset();
            final Long endOffset = changelogs.get(partition).restoreEndOffset;

            if (storeOffset != null) {
                // the store offset is the offset of the last restored record, so the "next" record to fetch is
                // that offset + 1; it is also the floor the probe may never seek below, since doing so
                // would re-apply applied records and rewind the stored offset
                final long floor = storeOffset + 1;
                if (shouldProbePastStoredOffset(changelogMetadata, partition, floor, endOffset)) {
                    newWindowedPartitionsRetention.put(partition, storeMetadata.retentionPeriod());
                    newPartitionsFloor.put(partition, floor);

                    log.debug("Start restoring windowed changelog partition {} by probing to skip expired data " +
                        "past stored offset {} to end offset {}.", partition, storeOffset, recordEndOffset(endOffset));
                } else {
                    // seek is not a blocking call so there's nothing to capture
                    restoreConsumer.seek(partition, floor);

                    log.debug("Start restoring changelog partition {} past stored offset {} to end offset {}.",
                        partition, storeOffset, recordEndOffset(endOffset));
                }
            } else {
                final long retentionPeriod = storeMetadata.retentionPeriod();
                if (retentionPeriod > 0 && retentionPeriod != Long.MAX_VALUE) {
                    if (probeIsDue(partition)) {
                        newWindowedPartitionsRetention.put(partition, retentionPeriod);
                    } else {
                        log.debug("Start restoring changelog partition {} from the beginning offset to end offset {} " +
                            "since its last attempt to seek past expired data failed.", partition, recordEndOffset(endOffset));
                        newSeekToBeginningPartitions.add(partition);
                    }
                } else {
                    final StateStore store = storeMetadata.store();
                    if (store instanceof WindowStore || store instanceof SessionStore) {
                        log.warn("Windowed store {} reported no usable retention period ({}), so changelog " +
                            "partition {} is restored in full rather than skipping expired data.",
                            store.name(), retentionPeriod, partition);
                    }
                    log.debug("Start restoring changelog partition {} from the beginning offset to end offset {} " +
                        "since we cannot find current offset.", partition, recordEndOffset(endOffset));
                    newSeekToBeginningPartitions.add(partition);
                }
            }
        }

        seekNewPartitions(newWindowedPartitionsRetention, newSeekToBeginningPartitions, newPartitionsFloor);

        for (final ChangelogMetadata changelogMetadata : newPartitionsToRestore) {
            final StateStoreMetadata storeMetadata = changelogMetadata.storeMetadata;
            final TopicPartition partition = storeMetadata.changelogPartition();
            final String storeName = storeMetadata.store().name();
            long startOffset = 0L;
            try {
                startOffset = restoreConsumer.position(partition);
            } catch (final TimeoutException swallow) {
                // if we cannot find the starting position at the beginning, just use the default 0L
            } catch (final KafkaException e) {
                // this also includes InvalidOffsetException, which should not happen under normal
                // execution, hence it is also okay to wrap it as fatal StreamsException
                throw new StreamsException("Restore consumer get unexpected error trying to get the position " +
                        " of " + partition, e);
            }
            // remember where restoration began so progress can be measured in offset slots
            changelogMetadata.restoreStartOffset = startOffset;
            if (changelogMetadata.stateManager.taskType() == Task.TaskType.ACTIVE) {
                try {
                    stateRestoreListener.onRestoreStart(partition, storeName, startOffset, changelogMetadata.restoreEndOffset);
                } catch (final Exception e) {
                    throw new StreamsException("State restore listener failed on restore start", e);
                }

                final TaskId taskId = changelogMetadata.stateManager.taskId();
                final Task task = tasks.get(taskId);
                // if the log is truncated between when we get the log end offset and when we get the
                // consumer position, then it's possible that the difference become negative and there's actually
                // no records to restore; in this case we just initialize the sensor to zero
                final long offsetsToRestore = Math.max(changelogMetadata.restoreEndOffset - startOffset, 0L);
                task.recordRestoration(time, 0, offsetsToRestore, true);
                changelogMetadata.restoreStartTimeNs = time.nanoseconds();
            }  else if (changelogMetadata.stateManager.taskType() == TaskType.STANDBY) {
                try {
                    standbyUpdateListener.onUpdateStart(partition, storeName, startOffset);
                } catch (final Exception e) {
                    throw new StreamsException("Standby updater listener failed on update start");
                }
            }
        }
    }

    /**
     * Whether an active windowed changelog with a stored offset should probe to skip expired data instead
     * of replaying from that offset; the guards below exclude standbys, stores without usable
     * retention, backed-off partitions, and gaps too small to be worth a probe.
     */
    private boolean shouldProbePastStoredOffset(final ChangelogMetadata changelogMetadata,
                                                final TopicPartition partition,
                                                final long floor,
                                                final Long endOffset) {
        if (changelogMetadata.stateManager.taskType() != TaskType.ACTIVE) {
            return false;
        }
        final long retentionPeriod = changelogMetadata.storeMetadata.retentionPeriod();
        if (retentionPeriod <= 0 || retentionPeriod == Long.MAX_VALUE) {
            return false;
        }
        if (!probeIsDue(partition)) {
            return false;
        }
        return endOffset != null && endOffset - floor >= PROBE_MIN_OFFSET_GAP;
    }

    private void seekNewPartitions(final Map<TopicPartition, Long> windowedPartitionsRetention,
                                    final Set<TopicPartition> seekToBeginningPartitions,
                                    final Map<TopicPartition, Long> newPartitionsFloor) {
        // Seek non-windowed partitions to beginning.
        if (!seekToBeginningPartitions.isEmpty()) {
            restoreConsumer.seekToBeginning(seekToBeginningPartitions);
        }

        // Partitions with a stored offset routed through the probe that fall back are sent to their floor
        // (stored offset + 1), never to the beginning; collected here and seeked at the end.
        final Set<TopicPartition> floorFallbackPartitions = new HashSet<>();

        // Try to optimize windowed partitions by seeking past expired data.
        if (!windowedPartitionsRetention.isEmpty()) {
            final Set<TopicPartition> allAssigned = restoreConsumer.assignment();
            final Set<TopicPartition> previouslyPaused = new HashSet<>(restoreConsumer.paused());

            try {
                restoreConsumer.pause(allAssigned);
                restoreConsumer.resume(windowedPartitionsRetention.keySet());

                final Map<TopicPartition, Long> endOffsets =
                    restoreConsumer.endOffsets(windowedPartitionsRetention.keySet());
                final Map<TopicPartition, Long> beginningOffsets =
                    restoreConsumer.beginningOffsets(windowedPartitionsRetention.keySet());

                // A stored offset below the log start (truncated head) or on an empty/shrunk log cannot be
                // certified by the skip. Seek it to its floor, pause it, and drop it from the probe, so
                // the next restore poll -- not the probe's -- takes the InvalidOffsetException ->
                // TaskCorrupted wipe path a plain seek(stored offset + 1) would; probe from scratch afterward.
                final Set<TopicPartition> demotedToFloor = new HashSet<>();
                for (final TopicPartition partition : windowedPartitionsRetention.keySet()) {
                    final Long floor = newPartitionsFloor.get(partition);
                    final Long endOffset = endOffsets.get(partition);
                    if (floor != null &&
                        (floor < beginningOffsets.getOrDefault(partition, 0L) || endOffset == null || endOffset <= 0)) {
                        restoreConsumer.seek(partition, floor);
                        restoreConsumer.pause(Set.of(partition));
                        demotedToFloor.add(partition);
                    }
                }
                windowedPartitionsRetention.keySet().removeAll(demotedToFloor);

                // partitions with no stored offset on an empty/unreadable log seek to the beginning
                for (final TopicPartition partition : windowedPartitionsRetention.keySet()) {
                    final Long endOffset = endOffsets.get(partition);
                    if (endOffset == null || endOffset <= 0) {
                        restoreConsumer.seekToBeginning(Set.of(partition));
                        seekToBeginningPartitions.add(partition);
                    }
                }
                windowedPartitionsRetention.keySet().removeAll(seekToBeginningPartitions);

                // probe back from the head for the newest data record: under EOS endOffset-1 is
                // usually a control record, and the optimisation would degrade to seekToBeginning
                final Map<TopicPartition, Long> latestTimestamps = new HashMap<>();
                final Set<TopicPartition> unresolved = new HashSet<>(windowedPartitionsRetention.keySet());
                runBackwardProbe(unresolved, latestTimestamps, beginningOffsets, endOffsets);

                seekByRetention(latestTimestamps, windowedPartitionsRetention, seekToBeginningPartitions,
                    newPartitionsFloor, floorFallbackPartitions);
            } catch (final TimeoutException e) {
                log.debug("Could not seek by timestamp for changelog partitions {}, falling back to seek-to-beginning",
                    windowedPartitionsRetention.keySet(), e);
                addProbeFallback(windowedPartitionsRetention.keySet(), newPartitionsFloor,
                    seekToBeginningPartitions, floorFallbackPartitions);
            } catch (final KafkaException e) {
                log.warn("Failed to seek by timestamp for changelog partitions {}, falling back to seek-to-beginning",
                    windowedPartitionsRetention.keySet(), e);
                addProbeFallback(windowedPartitionsRetention.keySet(), newPartitionsFloor,
                    seekToBeginningPartitions, floorFallbackPartitions);
            } finally {
                // in the finally, not after the probe: a lookup that times out leaves through a
                // catch, and a probe that fails that way must arm the backoff like any other
                recordProbeOutcomes(windowedPartitionsRetention, seekToBeginningPartitions, floorFallbackPartitions);
                restoreConsumer.pause(allAssigned);
                final Set<TopicPartition> toResume = new HashSet<>(allAssigned);
                toResume.removeAll(previouslyPaused);
                if (!toResume.isEmpty()) {
                    restoreConsumer.resume(toResume);
                }
            }
        }

        // Seek any windowed partitions that failed during the optimization back to the beginning.
        // Their position was moved by seek+poll above.
        if (!seekToBeginningPartitions.isEmpty()) {
            restoreConsumer.seekToBeginning(seekToBeginningPartitions);
        }
        // Partitions with a stored offset that fell back seek to their floor, never to the beginning.
        for (final TopicPartition partition : floorFallbackPartitions) {
            restoreConsumer.seek(partition, newPartitionsFloor.get(partition));
        }
    }

    /** A partition the probe could not place goes to its floor if it has a stored offset, else to the beginning. */
    private static void addProbeFallback(final Collection<TopicPartition> partitions,
                                         final Map<TopicPartition, Long> newPartitionsFloor,
                                         final Set<TopicPartition> seekToBeginningPartitions,
                                         final Set<TopicPartition> floorFallbackPartitions) {
        for (final TopicPartition partition : partitions) {
            if (newPartitionsFloor.containsKey(partition)) {
                floorFallbackPartitions.add(partition);
            } else {
                seekToBeginningPartitions.add(partition);
            }
        }
    }

    /**
     * Reads back from each partition's end for the newest timestamp, to drive the retention-based
     * seek. A window that cannot answer is widened; what the widest cannot answer for goes to log start.
     */
    private void runBackwardProbe(final Set<TopicPartition> unresolved,
                                  final Map<TopicPartition, Long> latestTimestamps,
                                  final Map<TopicPartition, Long> beginningOffsets,
                                  final Map<TopicPartition, Long> endOffsets) {
        long previousBack = 0L;
        for (final long back : PROBE_WINDOWS) {
            if (unresolved.isEmpty()) {
                return;
            }
            seekProbePositions(unresolved, back, previousBack, beginningOffsets, endOffsets);
            pollProbeWindow(unresolved, latestTimestamps);
            previousBack = back;
        }
    }

    /** Seeks each unresolved partition back by {@code back} offsets from its end. */
    private void seekProbePositions(final Set<TopicPartition> unresolved,
                                    final long back,
                                    final long previousBack,
                                    final Map<TopicPartition, Long> beginningOffsets,
                                    final Map<TopicPartition, Long> endOffsets) {
        // poll() updates fetch positions for the whole assignment and the restore consumer has
        // auto.offset.reset=none, so every partition needs a position before the first poll
        for (final TopicPartition partition : unresolved) {
            final long begin = beginningOffsets.getOrDefault(partition, 0L);
            final long end = endOffsets.get(partition);
            final long target = Math.max(begin, end - back);
            // a partition whose narrower window already reached log start has nothing further to
            // show; re-seeking it would only discard the fetch that is about to answer
            if (previousBack > 0L && target == Math.max(begin, end - previousBack)) {
                continue;
            }
            restoreConsumer.seek(partition, target);
        }
    }

    /** Polls the current window until it stops answering and has been given its dues. */
    private void pollProbeWindow(final Set<TopicPartition> unresolved,
                                 final Map<TopicPartition, Long> latestTimestamps) {
        // a poll returns at most max.poll.records across all partitions, so one window can take
        // several polls to reach them all; a fixed count abandons partitions still being served
        final long startNs = time.nanoseconds();
        final long minWaitNs = pollTime.toNanos() * PROBE_MIN_WAIT_POLLS;
        int idlePolls = 0;
        int polls = 0;
        while (!unresolved.isEmpty() && polls < PROBE_MAX_POLLS
            && (idlePolls < PROBE_IDLE_POLLS || time.nanoseconds() - startNs < minWaitNs)) {
            final int remaining = unresolved.size();
            collectProbed(restoreConsumer.poll(pollTime), unresolved, latestTimestamps);
            polls++;
            idlePolls = unresolved.size() < remaining ? 0 : idlePolls + 1;
        }
    }

    /**
     * Resolves any partition the poll answered for, taking the newest timestamp in the window: it
     * estimates observed stream time, and a timestamp the log holds cannot overshoot it.
     */
    private void collectProbed(final ConsumerRecords<byte[], byte[]> probed,
                               final Set<TopicPartition> unresolved,
                               final Map<TopicPartition, Long> latestTimestamps) {
        final Set<TopicPartition> resolved = new HashSet<>();
        final Iterator<TopicPartition> iterator = unresolved.iterator();
        while (iterator.hasNext()) {
            final TopicPartition partition = iterator.next();
            final List<ConsumerRecord<byte[], byte[]>> records = probed.records(partition);
            if (records.isEmpty()) {
                continue;
            }
            long latest = Long.MIN_VALUE;
            for (final ConsumerRecord<byte[], byte[]> record : records) {
                latest = Math.max(latest, record.timestamp());
            }
            latestTimestamps.put(partition, latest);
            resolved.add(partition);
            iterator.remove();
        }
        if (!resolved.isEmpty()) {
            // stop resolved partitions competing for the next poll's max.poll.records budget
            restoreConsumer.pause(resolved);
        }
    }

    private void seekByRetention(final Map<TopicPartition, Long> latestTimestamps,
                                 final Map<TopicPartition, Long> windowedPartitionsRetention,
                                 final Set<TopicPartition> seekToBeginningPartitions,
                                 final Map<TopicPartition, Long> newPartitionsFloor,
                                 final Set<TopicPartition> floorFallbackPartitions) {
        final Map<TopicPartition, Long> seekTimestamps = new HashMap<>();
        for (final Map.Entry<TopicPartition, Long> entry : windowedPartitionsRetention.entrySet()) {
            final TopicPartition partition = entry.getKey();
            final long retentionPeriod = entry.getValue();
            final Long latestTimestamp = latestTimestamps.get(partition);
            if (latestTimestamp != null) {
                final long seekTimestamp = latestTimestamp - retentionPeriod;
                if (seekTimestamp > 0) {
                    seekTimestamps.put(partition, seekTimestamp);
                    log.debug("Start restoring windowed changelog partition {} from stream-time-based timestamp {} " +
                        "(maxStreamTime={}, retention={}).", partition, seekTimestamp, latestTimestamp, retentionPeriod);
                    continue;
                }
            }
            log.debug("Start restoring changelog partition {} from its fallback position.", partition);
            addProbeFallback(Set.of(partition), newPartitionsFloor, seekToBeginningPartitions, floorFallbackPartitions);
        }

        if (!seekTimestamps.isEmpty()) {
            final Map<TopicPartition, OffsetAndTimestamp> offsetsByTimestamp =
                restoreConsumer.offsetsForTimes(seekTimestamps);
            offsetsByTimestamp.forEach((partition, offsetAndTimestamp) -> {
                final Long floor = newPartitionsFloor.get(partition);
                if (offsetAndTimestamp != null && (floor == null || offsetAndTimestamp.offset() > floor)) {
                    // a genuine skip past expired data; floor is null with no stored offset, so any
                    // resolved offset is honoured as before
                    restoreConsumer.seek(partition, offsetAndTimestamp.offset());
                } else {
                    // no benefit: offsetsForTimes could not resolve, or resolved at or below the
                    // stored-offset floor so the probe would skip nothing. Fall back to the floor (or the
                    // beginning) and arm the backoff so a re-registration does not re-pay for the probe.
                    addProbeFallback(Set.of(partition), newPartitionsFloor, seekToBeginningPartitions, floorFallbackPartitions);
                }
            });
        }
    }

    /** Arms the backoff for partitions the probe could not place, and clears it for those it did. */
    private void recordProbeOutcomes(final Map<TopicPartition, Long> windowedPartitionsRetention,
                                     final Set<TopicPartition> seekToBeginningPartitions,
                                     final Set<TopicPartition> floorFallbackPartitions) {
        for (final TopicPartition partition : windowedPartitionsRetention.keySet()) {
            if (seekToBeginningPartitions.contains(partition) || floorFallbackPartitions.contains(partition)) {
                probeFailedAtMs.put(partition, time.milliseconds());
            } else {
                probeFailedAtMs.remove(partition);
            }
        }
    }

    /** A partition whose probe just fell back is left alone until the backoff expires. */
    private boolean probeIsDue(final TopicPartition partition) {
        final Long failedAt = probeFailedAtMs.get(partition);
        return failedAt == null || time.milliseconds() - failedAt >= PROBE_RETRY_BACKOFF.toMillis();
    }

    @Override
    public void unregister(final Collection<TopicPartition> revokedChangelogs) {
        unregister(revokedChangelogs, StandbyUpdateListener.SuspendReason.MIGRATED);
    }

    @Override
    public void unregister(final Collection<TopicPartition> revokedChangelogs,
                           final StandbyUpdateListener.SuspendReason reason) {
        // Only changelogs that are initialized have been added to the restore consumer's assignment
        final List<TopicPartition> revokedInitializedChangelogs = new ArrayList<>();

        for (final TopicPartition partition : revokedChangelogs) {
            final ChangelogMetadata changelogMetadata = changelogs.remove(partition);
            if (changelogMetadata != null) {
                // if the changelog is still in REGISTERED, it means it has not initialized and started
                // restoring yet, and hence we should not try to remove the changelog partition
                if (!changelogMetadata.state().equals(ChangelogState.REGISTERED)) {
                    revokedInitializedChangelogs.add(partition);

                    // if the changelog is not in RESTORING, it means
                    // the corresponding onRestoreStart was not called; in this case
                    // we should not call onRestoreSuspended either
                    if (changelogMetadata.state().equals(ChangelogState.RESTORING)) {
                        final String storeName = changelogMetadata.storeMetadata.store().name();
                        if (changelogMetadata.stateManager.taskType() == Task.TaskType.ACTIVE) {
                            try {
                                stateRestoreListener.onRestoreSuspended(partition, storeName, changelogMetadata.totalRestored);
                            } catch (final Exception e) {
                                throw new StreamsException("State restore listener failed on restore paused", e);
                            }
                        } else if (changelogMetadata.stateManager.taskType() == TaskType.STANDBY) {
                            final StateStoreMetadata storeMetadata = changelogMetadata.stateManager.storeMetadata(partition);
                            // storeOffset and lastChangelogOffset may be unknown at this point
                            final long storeOffset = storeMetadata.offset() != null ? storeMetadata.offset() : -1;
                            final long lastChangelogOffset = storeMetadata.lastChangelogOffset() != null ? storeMetadata.lastChangelogOffset() : -1;
                            try {
                                standbyUpdateListener.onUpdateSuspended(partition, storeName, storeOffset, lastChangelogOffset, reason);
                            } catch (final Exception e) {
                                throw new StreamsException("Standby updater listener failed on update suspended", e);
                            }
                        }
                    }
                }

                changelogMetadata.clear();
            } else {
                log.debug("Changelog partition {} could not be found," +
                    " it could be already cleaned up during the handling" +
                    " of task corruption and never restore again", partition);
            }
        }

        removeChangelogsFromRestoreConsumer(revokedInitializedChangelogs);

        if (changelogs.isEmpty()) {
            state = ChangelogReaderState.ACTIVE_RESTORING;
        }
    }

    @Override
    public void clear() {
        for (final ChangelogMetadata changelogMetadata : changelogs.values()) {
            changelogMetadata.clear();
        }
        changelogs.clear();

        state = ChangelogReaderState.ACTIVE_RESTORING;

        try {
            restoreConsumer.unsubscribe();
        } catch (final KafkaException e) {
            throw new StreamsException("Restore consumer get unexpected error unsubscribing", e);
        }
    }

    @Override
    public boolean isEmpty() {
        return changelogs.isEmpty();
    }

    @Override
    public String toString() {
        return "StoreChangelogReader: " + changelogs + "\n";
    }

    // for testing only
    ChangelogMetadata changelogMetadata(final TopicPartition partition) {
        return changelogs.get(partition);
    }

    ChangelogReaderState state() {
        return state;
    }
}
