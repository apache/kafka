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

import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.utils.Utils;
import org.apache.kafka.streams.errors.LockException;
import org.apache.kafka.streams.errors.ProcessorStateException;
import org.apache.kafka.streams.errors.StreamsException;
import org.apache.kafka.streams.errors.TaskCorruptedException;
import org.apache.kafka.streams.errors.TaskIdFormatException;
import org.apache.kafka.streams.processor.StateStore;
import org.apache.kafka.streams.processor.TaskId;
import org.apache.kafka.streams.processor.internals.Task.TaskType;
import org.apache.kafka.streams.state.SessionStore;
import org.apache.kafka.streams.state.internals.KeyValueToTimestampedKeyValueByteStoreAdapter;
import org.apache.kafka.streams.state.internals.PlainToHeadersStoreAdapter;
import org.apache.kafka.streams.state.internals.PlainToHeadersWindowStoreAdapter;
import org.apache.kafka.streams.state.internals.RecordConverter;
import org.apache.kafka.streams.state.internals.SessionToHeadersStoreAdapter;
import org.apache.kafka.streams.state.internals.TimestampedToHeadersStoreAdapter;
import org.apache.kafka.streams.state.internals.TimestampedToHeadersWindowStoreAdapter;
import org.apache.kafka.streams.state.internals.WindowToTimestampedWindowByteStoreAdapter;
import org.apache.kafka.streams.state.internals.WrappedStateStore;

import org.slf4j.Logger;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import static org.apache.kafka.streams.state.internals.RecordConverters.identity;
import static org.apache.kafka.streams.state.internals.RecordConverters.rawValueToHeadersValue;
import static org.apache.kafka.streams.state.internals.RecordConverters.rawValueToSessionHeadersValue;
import static org.apache.kafka.streams.state.internals.RecordConverters.rawValueToTimestampedValue;
import static org.apache.kafka.streams.state.internals.RecordConverters.rawValueToVersionedHeadersValue;
import static org.apache.kafka.streams.state.internals.WrappedStateStore.isHeadersAware;
import static org.apache.kafka.streams.state.internals.WrappedStateStore.isTimestamped;
import static org.apache.kafka.streams.state.internals.WrappedStateStore.isVersioned;

/**
 * Shared functions to handle state store registration and cleanup between
 * active and standby tasks.
 */
final class StateManagerUtil {
    static final String CHECKPOINT_FILE_NAME = ".checkpoint";
    static final String WIPE_PENDING_FILE_NAME = "wipe-pending";
    static final long OFFSET_DELTA_THRESHOLD_FOR_CHECKPOINT = 10_000L;

    private StateManagerUtil() {}

    static RecordConverter converterForStore(final StateStore store) {
        // Restore bypasses adapters and writes directly into the inner store, so the converter must
        // match the inner store's binary format, not the format the adapter advertises to the outer
        // store chain. Thus, check for adapters first.
        //
        // This loop enumerates the byte-translating adapters and maps each to its INNER store's
        // format. Wrappers that merely advertise a format without translating bytes (e.g. the
        // in-memory timestamped markers) are intentionally NOT listed here — they are resolved by
        // the isTimestamped()/isHeadersAware() fallback below. Note that
        // WindowToTimestampedWindowByteStoreAdapter deliberately does not implement
        // TimestampedBytesStore: marking it without also converting in its query() would break the
        // IQ read path.
        StateStore current = store;
        while (current != null) {
            if (current instanceof TimestampedToHeadersStoreAdapter || current instanceof TimestampedToHeadersWindowStoreAdapter) {
                // Adapter wraps a timestamped store, so restore in timestamped format
                return rawValueToTimestampedValue();
            } else if (current instanceof PlainToHeadersStoreAdapter
                || current instanceof PlainToHeadersWindowStoreAdapter
                || current instanceof SessionToHeadersStoreAdapter
                || current instanceof KeyValueToTimestampedKeyValueByteStoreAdapter
                || current instanceof WindowToTimestampedWindowByteStoreAdapter) {
                // Adapter wraps a plain store, so restore in plain format
                return identity();
            }

            // If not a WrappedStateStore, we've reached the innermost store
            if (!(current instanceof WrappedStateStore)) {
                break;
            }

            // Unwrap one more level
            current = ((WrappedStateStore<?, ?, ?>) current).wrapped();
        }

        // No adapter found: the inner store's binary format is whatever the store chain advertises
        if (isHeadersAware(store)) {
            if (store instanceof SessionStore) {
                return rawValueToSessionHeadersValue();
            }
            if (isVersioned(store)) {
                return rawValueToVersionedHeadersValue();
            }
            return rawValueToHeadersValue();
        } else if (isTimestamped(store) && !isVersioned(store)) {
            // should not prepend timestamp when restoring records for versioned store, as
            // timestamp is used separately during put() process for restore of versioned stores
            return rawValueToTimestampedValue();
        }

        // Default to identity if no special handling needed
        return identity();
    }

    static boolean checkpointNeeded(final boolean enforceCheckpoint,
                                    final Map<TopicPartition, Long> oldOffsetSnapshot,
                                    final Map<TopicPartition, Long> newOffsetSnapshot) {
        // we should always have the old snapshot post completing the register state stores;
        // if it is null it means the registration is not done and hence we should not overwrite the checkpoint
        if (oldOffsetSnapshot == null) {
            return false;
        }

        if (enforceCheckpoint)
            return true;

        // we can checkpoint if the difference between the current and the previous snapshot is large enough
        long totalOffsetDelta = 0L;
        for (final Map.Entry<TopicPartition, Long> entry : newOffsetSnapshot.entrySet()) {
            totalOffsetDelta += entry.getValue() - oldOffsetSnapshot.getOrDefault(entry.getKey(), 0L);
        }

        // when enforcing checkpoint is required, we should overwrite the checkpoint if it is different from the old one;
        // otherwise, we only overwrite the checkpoint if it is largely different from the old one
        return totalOffsetDelta > OFFSET_DELTA_THRESHOLD_FOR_CHECKPOINT;
    }

    /**
     * @throws TaskCorruptedException if the state cannot be reused (with EOS) and needs to be reset
     * @throws StreamsException If the store's changelog does not contain the partition
     */
    static void registerStateStores(final Logger log,
                                    final String logPrefix,
                                    final ProcessorTopology topology,
                                    final ProcessorStateManager stateMgr,
                                    final StateDirectory stateDirectory,
                                    final InternalProcessorContext<?, ?> processorContext) {
        if (topology.stateStores().isEmpty()) {
            return;
        }

        final TaskId id = stateMgr.taskId();
        if (!stateDirectory.lock(id)) {
            throw new LockException(String.format("%sFailed to lock the state directory for task %s", logPrefix, id));
        }
        log.debug("Acquired state directory lock");

        final File taskDir = stateDirectory.getOrCreateDirectoryForTask(id);
        if (new File(taskDir, WIPE_PENDING_FILE_NAME).exists()) {
            log.warn("{}Wiping state stores for task {} since they were closed unclean and not wiped completely", logPrefix, id);
            try {
                wipeTaskDirectory(taskDir);
            } catch (final IOException e) {
                throw new ProcessorStateException(String.format("%sFailed to wipe state stores for task %s", logPrefix, id), e);
            }
        }

        final boolean storeDirsEmpty = stateDirectory.directoryForTaskIsEmpty(id);

        stateMgr.registerStateStores(topology.stateStores(), processorContext);
        log.debug("Registered state stores");

        // We should only load checkpoint AFTER the corresponding state directory lock has been acquired and
        // the state stores have been registered; we should not try to load at the state manager construction time.
        // See https://issues.apache.org/jira/browse/KAFKA-8574
        stateMgr.initializeStoreOffsets(storeDirsEmpty);
        log.debug("Initialized state stores");
    }

    private static void markWipePending(final Logger log, final String logPrefix, final TaskId id, final File taskDir) {
        if (taskDir.exists()) {
            try {
                Files.write(taskDir.toPath().resolve(WIPE_PENDING_FILE_NAME), new byte[0]);
            } catch (final IOException e) {
                log.warn("{}Failed to mark the state stores of task {} to be wiped", logPrefix, id, e);
            }
        }
    }

    private static void wipeTaskDirectory(final File taskDir) throws IOException {
        final File[] files = taskDir.listFiles((dir, name) -> !name.equals(WIPE_PENDING_FILE_NAME));
        if (files != null) {
            for (final File file : files) {
                Utils.delete(file);
            }
        }
        Utils.delete(taskDir);
    }

    /**
     * @throws ProcessorStateException if there is an error while closing the state manager
     */
    static void closeStateManager(final Logger log,
                                  final String logPrefix,
                                  final boolean closeClean,
                                  final boolean eosEnabled,
                                  final boolean transactionalStateStoresEnabled,
                                  final ProcessorStateManager stateMgr,
                                  final StateDirectory stateDirectory,
                                  final TaskType taskType) {
        // if EOS is enabled, wipe out the whole state store for unclean close since it is now invalid.
        // With transactional state stores, uncommitted data is never written to the base store,
        // so wiping is only needed when stores have been marked as corrupted (e.g. InvalidOffsetException).
        final boolean wipeStateStore = !closeClean && eosEnabled
            && (!transactionalStateStoresEnabled || stateMgr.hasCorruptedStores());

        final TaskId id = stateMgr.taskId();
        log.trace("Closing state manager for {} task {}", taskType, id);

        final AtomicReference<ProcessorStateException> firstException = new AtomicReference<>(null);
        try {
            if (stateDirectory.lock(id)) {
                try {
                    if (wipeStateStore) {
                        markWipePending(log, logPrefix, id, stateMgr.baseDir());
                    }
                    stateMgr.close();
                } catch (final ProcessorStateException e) {
                    firstException.compareAndSet(null, e);
                } finally {
                    try {
                        if (wipeStateStore) {
                            log.debug("Wiping state stores for {} task {}", taskType, id);
                            stateDirectory.removeTaskOffsets(id);
                            // we can just delete the whole dir of the task, including the state store images and the checkpoint files,
                            // and then we write an empty checkpoint file indicating that the previous close is graceful and we just
                            // need to re-bootstrap the restoration from the beginning
                            wipeTaskDirectory(stateMgr.baseDir());
                        }
                    } finally {
                        stateDirectory.unlock(id);
                    }
                }
            } else {
                // lock() fails only when another thread is recorded as owner. A live owner is the
                // expected in-process hand-off (state updater / other stream thread). lockOwner()
                // may then be null if that owner unlocked between the two calls — still the
                // hand-off, just completed. WARN only when the recorded owner has already
                // terminated without unlocking; a hung-but-still-alive owner is indistinguishable
                // from a live hand-off here and is reported at StateDirectory.close() instead.
                final Thread lockOwner = stateDirectory.lockOwner(id);
                if (lockOwner != null && !lockOwner.isAlive()) {
                    log.warn("Unable to acquire lock while closing the state store for {} task {}; " +
                            "held by terminated thread {}",
                        taskType, id, lockOwner.getName());
                } else if (lockOwner != null) {
                    log.debug("Unable to acquire lock while closing the state store for {} task {}; held by {}",
                        taskType, id, lockOwner.getName());
                } else {
                    log.debug("Unable to acquire lock while closing the state store for {} task {}", taskType, id);
                }
            }
        } catch (final IOException e) {
            final ProcessorStateException exception = new ProcessorStateException(
                String.format("%sFatal error while trying to close the state manager for task %s", logPrefix, id), e
            );
            firstException.compareAndSet(null, exception);
        }

        final ProcessorStateException exception = firstException.get();
        if (exception != null) {
            throw exception;
        }
    }

    /**
     *  Parse the task directory name (of the form topicGroupId_partition) and construct the TaskId
     *
     *  @throws TaskIdFormatException if the taskIdStr is not a valid {@link TaskId}
     */
    static TaskId parseTaskDirectoryName(final String taskIdStr) {
        final int index = taskIdStr.indexOf('_');
        if (index <= 0 || index + 1 >= taskIdStr.length()) {
            throw new TaskIdFormatException(taskIdStr);
        }

        try {
            final int topicGroupId = Integer.parseInt(taskIdStr.substring(0, index));
            final int partition = Integer.parseInt(taskIdStr.substring(index + 1));

            return new TaskId(topicGroupId, partition);
        } catch (final Exception e) {
            throw new TaskIdFormatException(taskIdStr, e);
        }
    }

    /**
     * @return The string representation of the subtopology and partition metadata, ie the task id string without
     *         the named topology, which defines the innermost task directory name of this task's state
     */
    static String toTaskDirString(final TaskId taskId) {
        return taskId.subtopology() + "_" + taskId.partition();
    }
}
