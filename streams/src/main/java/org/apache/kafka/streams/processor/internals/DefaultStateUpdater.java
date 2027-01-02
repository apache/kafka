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

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.internals.StreamsRebalanceData;
import org.apache.kafka.common.MetricName;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.internals.KafkaFutureImpl;
import org.apache.kafka.common.metrics.MetricConfig;
import org.apache.kafka.common.metrics.Metrics;
import org.apache.kafka.common.metrics.Sensor;
import org.apache.kafka.common.metrics.Sensor.RecordingLevel;
import org.apache.kafka.common.metrics.stats.Rate;
import org.apache.kafka.common.metrics.stats.Value;
import org.apache.kafka.common.metrics.stats.WindowedCount;
import org.apache.kafka.common.metrics.stats.WindowedSum;
import org.apache.kafka.common.utils.Time;
import org.apache.kafka.common.utils.internals.LogContext;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.errors.StreamsException;
import org.apache.kafka.streams.errors.TaskCorruptedException;
import org.apache.kafka.streams.processor.StandbyUpdateListener;
import org.apache.kafka.streams.processor.TaskId;
import org.apache.kafka.streams.processor.internals.Task.State;
import org.apache.kafka.streams.processor.internals.TaskAndAction.Action;
import org.apache.kafka.streams.processor.internals.metrics.StreamsMetricsImpl;

import org.slf4j.Logger;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.apache.kafka.streams.processor.internals.metrics.StreamsMetricsImpl.RATE_DESCRIPTION;
import static org.apache.kafka.streams.processor.internals.metrics.StreamsMetricsImpl.THREAD_ID_TAG;
import static org.apache.kafka.streams.processor.internals.metrics.StreamsMetricsImpl.THREAD_TIME_UNIT_DESCRIPTION;
import static org.apache.kafka.streams.processor.internals.metrics.StreamsMetricsImpl.WINDOWED_RATIO_DESCRIPTION_PREFIX;

public class DefaultStateUpdater implements StateUpdater {

    private static final String NOT_RUNNING_ERROR_MESSAGE = "The state updater is not running.";
    private static final String BUG_ERROR_MESSAGE = "This indicates a bug. " +
        "Please report at https://issues.apache.org/jira/projects/KAFKA/issues or to the dev-mailing list (https://kafka.apache.org/contact).";

    private class StateUpdaterThread extends Thread {

        private final ChangelogReader changelogReader;
        private final StateUpdaterMetrics updaterMetrics;
        private final AtomicBoolean isRunning = new AtomicBoolean(true);
        private final AtomicBoolean isIdle = new AtomicBoolean(false);
        private final Map<TaskId, Task> updatingTasks = new ConcurrentHashMap<>();
        private final Map<TaskId, Task> pausedTasks = new ConcurrentHashMap<>();

        private final WindowedSum idleTimeWindowedSum = new WindowedSum();
        private final WindowedSum checkpointTimeWindowedSum = new WindowedSum();
        private final WindowedSum activeRestoreTimeWindowedSum = new WindowedSum();
        private final WindowedSum standbyRestoreTimeWindowedSum = new WindowedSum();
        private final WindowedSum runOnceLatencyWindowedSum = new WindowedSum();
        private final MetricConfig metricsConfig;

        private boolean timeWindowInitialized = false;

        private long totalCheckpointLatency = 0L;

        private volatile long fetchDeadlineClientInstanceId = -1L;
        private volatile KafkaFutureImpl<Uuid> clientInstanceIdFuture = new KafkaFutureImpl<>();

        public StateUpdaterThread(final String name,
                                  final StreamsMetricsImpl metrics,
                                  final ChangelogReader changelogReader) {
            super(name);
            // daemon: internal helper thread must not block JVM shutdown on its own
            setDaemon(true);
            this.changelogReader = changelogReader;
            this.updaterMetrics = new StateUpdaterMetrics(metrics, name);
            this.metricsConfig = metrics.metricsRegistry().config();
        }

        public Collection<Task> updatingTasks() {
            return updatingTasks.values();
        }

        public Collection<StandbyTask> updatingStandbyTasks() {
            return updatingTasks.values().stream()
                .filter(t -> !t.isActive())
                .map(t -> (StandbyTask) t)
                .collect(Collectors.toList());
        }

        private boolean onlyStandbyTasksUpdating() {
            return !updatingTasks.isEmpty() && updatingTasks.values().stream().noneMatch(Task::isActive);
        }

        public Collection<Task> pausedTasks() {
            return pausedTasks.values();
        }

        public long numUpdatingStandbyTasks() {
            return updatingTasks.values().stream()
                .filter(t -> !t.isActive())
                .count();
        }

        public long numRestoringActiveTasks() {
            return updatingTasks.values().stream()
                .filter(Task::isActive)
                .count();
        }

        public long numPausedStandbyTasks() {
            return pausedTasks.values().stream()
                .filter(t -> !t.isActive())
                .count();
        }

        public long numPausedActiveTasks() {
            return pausedTasks.values().stream()
                .filter(Task::isActive)
                .count();
        }

        @Override
        public void run() {
            log.info("State updater thread started");
            try {
                initTimeWindowIfNeeded(time.milliseconds());
                while (isRunning.get()) {
                    runOnce();
                }
            } catch (final Throwable anyOtherThrowable) {
                handleFatalThrowable(anyOtherThrowable);
            } finally {
                // report the tasks before the pending actions, so that a task is already reported as failed when the
                // caller of a failed action looks for it
                failRemainingTasks();
                failPendingActions();
                updaterMetrics.clear();
                log.info("State updater thread stopped");
            }
        }

        // Once this thread stopped, nobody will ever perform the actions that are still in the input queue. Hence, we
        // report them as failed instead of silently dropping them, so that the stream thread does not wait for a
        // result that will never come and does not lose track of the tasks in the input queue.
        private void failPendingActions() {
            tasksAndActionsLock.lock();
            try {
                // The flag is published under the lock that guards the input queue. This ensures that an action that is
                // added concurrently is either failed here or immediately failed by add() or remove().
                threadStopped.set(true);
                for (final TaskAndAction taskAndAction : tasksAndActions) {
                    failAction(taskAndAction);
                }
                tasksAndActions.clear();
            } finally {
                tasksAndActionsLock.unlock();
            }
        }

        // In each iteration:
        //   1) check if updating tasks need to be paused
        //   2) check if paused tasks need to be resumed
        //   3) restore those updating tasks
        //   4) checkpoint those updating task states
        //   5) idle waiting if there is no more tasks to be restored
        //
        //   Note that, 1-3) are measured as restoring time, while 4) and 5) measured separately
        //   as checkpointing time and idle time
        private void runOnce() {
            final long totalStartTimeMs = time.milliseconds();
            performActionsOnTasks();

            resumeTasks();
            pauseTasks();
            restoreTasks(totalStartTimeMs);

            maybeGetClientInstanceIds();

            final long checkpointStartTimeMs = time.milliseconds();
            maybeCheckpointTasks(checkpointStartTimeMs);

            updateTaskOffsetSumsSnapshot();

            final long waitStartTimeMs = time.milliseconds();
            waitIfAllChangelogsCompletelyRead();

            final long endTimeMs = time.milliseconds();
            final long totalWaitTime = Math.max(0L, endTimeMs - waitStartTimeMs);
            final long totalTime = Math.max(0L, endTimeMs - totalStartTimeMs);

            recordMetrics(endTimeMs, totalTime, totalWaitTime);
        }

        private void performActionsOnTasks() {
            tasksAndActionsLock.lock();
            try {
                while (!tasksAndActions.isEmpty()) {
                    final TaskAndAction taskAndAction = tasksAndActions.peek();
                    final Action action = taskAndAction.action();
                    switch (action) {
                        case ADD:
                            addTask(taskAndAction.task());
                            break;
                        case REMOVE:
                            removeTask(taskAndAction.taskId(), taskAndAction.futureForRemove(), taskAndAction.suspendReason());
                            break;
                        default:
                            throw new IllegalStateException("Unknown action type " + action);
                    }
                    tasksAndActions.poll();
                }
            } finally {
                tasksAndActionsLock.unlock();
            }
        }

        private void resumeTasks() {
            if (isTopologyResumed.compareAndSet(true, false) && !topologyMetadata.isPaused()) {
                for (final Task task : pausedTasks.values()) {
                    resumeTask(task);
                }
            }
        }

        private void pauseTasks() {
            if (topologyMetadata.isPaused()) {
                for (final Task task : updatingTasks.values()) {
                    pauseTask(task);
                }
            }
        }

        private void restoreTasks(final long now) {
            try {
                final long restored = changelogReader.restore(updatingTasks, now);
                updaterMetrics.restoreSensor.record(restored, now);
            } catch (final TaskCorruptedException taskCorruptedException) {
                handleTaskCorruptedException(taskCorruptedException);
            } catch (final StreamsException streamsException) {
                handleStreamsException(streamsException);
            }
            final Set<TopicPartition> completedChangelogs = changelogReader.completedChangelogs();
            final List<Task> activeTasks = updatingTasks.values().stream().filter(Task::isActive).collect(Collectors.toList());
            for (final Task task : activeTasks) {
                maybeCompleteRestoration((StreamTask) task, completedChangelogs);
            }
        }

        @SuppressWarnings("removal")
        private void maybeGetClientInstanceIds() {
            if (fetchDeadlineClientInstanceId != -1) {
                if (!clientInstanceIdFuture.isDone()) {
                    if (fetchDeadlineClientInstanceId >= time.milliseconds()) {
                        try {
                            // if the state-updated thread has active work:
                            //    we pass in a timeout of zero into each `clientInstanceId()` call
                            //    to just trigger the "get instance id" background RPC;
                            //    we don't want to block the state updater thread that can do useful work in the meantime
                            // otherwise, we pass in 100ms to avoid busy waiting
                            clientInstanceIdFuture.complete(
                                restoreConsumer.clientInstanceId(
                                    allWorkDone() ? Duration.ofMillis(100L) : Duration.ZERO
                                )
                            );
                            fetchDeadlineClientInstanceId = -1L;
                        } catch (final IllegalStateException disabledError) {
                            // if telemetry is disabled on a client, we swallow the error,
                            // to allow returning a partial result for all other clients
                            clientInstanceIdFuture.complete(null);
                            fetchDeadlineClientInstanceId = -1L;
                        } catch (final TimeoutException swallow) {
                            // swallow
                        } catch (final Exception error) {
                            clientInstanceIdFuture.completeExceptionally(error);
                            fetchDeadlineClientInstanceId = -1L;
                        }
                    } else {
                        clientInstanceIdFuture.completeExceptionally(
                            new TimeoutException("Could not retrieve restore consumer client instance id.")
                        );
                        fetchDeadlineClientInstanceId = -1L;
                    }
                }
            }
        }

        private KafkaFutureImpl<Uuid> restoreConsumerInstanceId(final Duration timeout) {
            boolean setDeadline = false;

            if (clientInstanceIdFuture.isDone()) {
                if (clientInstanceIdFuture.isCompletedExceptionally()) {
                    clientInstanceIdFuture = new KafkaFutureImpl<>();
                    setDeadline = true;
                }
            } else {
                setDeadline = true;
            }

            if (setDeadline) {
                fetchDeadlineClientInstanceId = time.milliseconds() + timeout.toMillis();
                tasksAndActionsLock.lock();
                try {
                    tasksAndActionsCondition.signalAll();
                } finally {
                    tasksAndActionsLock.unlock();
                }
            }

            return clientInstanceIdFuture;
        }


        // Any throwable that escapes the update loop stops this thread. Even for a throwable that is not recoverable,
        // like an error, we report the tasks of this thread as failed, so that the stream thread notices that this
        // thread is gone instead of silently losing its tasks.
        private void handleFatalThrowable(final Throwable throwable) {
            log.error("An unexpected error occurred within the state updater thread.", throwable);
            final RuntimeException exception = throwable instanceof RuntimeException
                ? (RuntimeException) throwable
                : new StreamsException("The state updater thread failed with a fatal error.", throwable);
            // publish the exception before reporting the tasks as failed, so that the stream thread never sees a task
            // that failed because this thread died without also seeing why this thread died
            fatalException.set(exception);
            addToExceptionsAndFailedTasksThenClearUpdatingAndPausedTasks(exception);
            isRunning.set(false);
        }

        private void handleTaskCorruptedException(final TaskCorruptedException taskCorruptedException) {
            log.info("Encountered task corrupted exception: ", taskCorruptedException);
            final Set<TaskId> corruptedTaskIds = taskCorruptedException.corruptedTasks();
            final Set<Task> corruptedUpdatingTasks = new HashSet<>();
            final Set<Task> corruptedPausedTasks = new HashSet<>();
            final Set<TopicPartition> changelogsOfCorruptedTasks = new HashSet<>();
            for (final TaskId taskId : corruptedTaskIds) {
                final Task corruptedTask;
                if (updatingTasks.containsKey(taskId)) {
                    corruptedTask = updatingTasks.get(taskId);
                    corruptedUpdatingTasks.add(corruptedTask);
                } else if (pausedTasks.containsKey(taskId)) {
                    // The changelogs of a paused task stay assigned to the restore consumer and are only paused on it,
                    // so no new fetch is sent for them. However, a fetch that was sent before the task was paused
                    // can still return OFFSET_OUT_OF_RANGE, and the restore consumer raises that error on the
                    // next poll even though the partition is paused by then.
                    corruptedTask = pausedTasks.get(taskId);
                    corruptedPausedTasks.add(corruptedTask);
                } else {
                    throw new IllegalStateException("Task " + taskId + " is corrupted but is not updating or paused. " + BUG_ERROR_MESSAGE);
                }
                removeCheckpointForCorruptedTask(corruptedTask);
                changelogsOfCorruptedTasks.addAll(corruptedTask.changelogPartitions());
            }
            changelogReader.unregister(changelogsOfCorruptedTasks);
            corruptedUpdatingTasks.forEach(
                task -> addToExceptionsAndFailedTasksThenRemoveFromUpdatingTasks(new ExceptionAndTask(taskCorruptedException, task))
            );
            corruptedPausedTasks.forEach(
                task -> addToExceptionsAndFailedTasksThenRemoveFromPausedTasks(new ExceptionAndTask(taskCorruptedException, task))
            );
        }

        // TODO: we can let the exception encode the actual corrupted changelog partitions and only
        //       mark those instead of marking all changelogs
        private void removeCheckpointForCorruptedTask(final Task task) {
            try {
                task.markChangelogAsCorrupted(task.changelogPartitions());

                // we need to enforce a checkpoint that removes the corrupted partitions
                measureCheckpointLatency(() -> task.maybeCheckpoint());
            } catch (final StreamsException swallow) {
                log.warn("Checkpoint failed for corrupted task {}", task.id(), swallow);
            }
        }

        private void handleStreamsException(final StreamsException streamsException) {
            log.info("Encountered streams exception: ", streamsException);
            if (streamsException.taskId().isPresent()) {
                handleStreamsExceptionWithTask(streamsException, streamsException.taskId().get());
            } else {
                handleStreamsExceptionWithoutTask(streamsException);
            }
        }

        private void handleStreamsExceptionWithTask(final StreamsException streamsException, final TaskId failedTaskId) {
            if (updatingTasks.containsKey(failedTaskId)) {
                addToExceptionsAndFailedTasksThenRemoveFromUpdatingTasks(
                    new ExceptionAndTask(streamsException, updatingTasks.get(failedTaskId))
                );
            } else if (pausedTasks.containsKey(failedTaskId)) {
                addToExceptionsAndFailedTasksThenRemoveFromPausedTasks(
                    new ExceptionAndTask(streamsException, pausedTasks.get(failedTaskId))
                );
            } else {
                throw new IllegalStateException("Task " + failedTaskId + " failed but is not updating or paused. " + BUG_ERROR_MESSAGE);
            }
        }

        private void handleStreamsExceptionWithoutTask(final StreamsException streamsException) {
            addToExceptionsAndFailedTasksThenClearUpdatingAndPausedTasks(streamsException);
        }

        // It is important to remove the corrupted tasks from the updating tasks after they were added to the
        // failed tasks.
        // This ensures that all tasks are found in DefaultStateUpdater#getTasks().
        private void addToExceptionsAndFailedTasksThenRemoveFromUpdatingTasks(final ExceptionAndTask exceptionAndTask) {
            exceptionsAndFailedTasksLock.lock();
            try {
                exceptionsAndFailedTasks.add(exceptionAndTask);
                updatingTasks.remove(exceptionAndTask.task().id());
                maybeTransitionChangelogReader();
            } finally {
                exceptionsAndFailedTasksLock.unlock();
            }
        }

        private void addToExceptionsAndFailedTasksThenRemoveFromPausedTasks(final ExceptionAndTask exceptionAndTask) {
            exceptionsAndFailedTasksLock.lock();
            try {
                exceptionsAndFailedTasks.add(exceptionAndTask);
                pausedTasks.remove(exceptionAndTask.task().id());
            } finally {
                exceptionsAndFailedTasksLock.unlock();
            }
        }

        private void addToExceptionsAndFailedTasksThenClearUpdatingAndPausedTasks(final RuntimeException runtimeException) {
            exceptionsAndFailedTasksLock.lock();
            try {
                updatingTasks.values().forEach(
                    task -> exceptionsAndFailedTasks.add(new ExceptionAndTask(runtimeException, task))
                );
                updatingTasks.clear();
                pausedTasks.values().forEach(
                    task -> exceptionsAndFailedTasks.add(new ExceptionAndTask(runtimeException, task))
                );
                pausedTasks.clear();
                maybeTransitionChangelogReader();
            } finally {
                exceptionsAndFailedTasksLock.unlock();
            }
        }

        // Publishes the offset sums and the end-offset sums as one snapshot, so that a task being restored or updated
        // enters and leaves both together. A paused task gets an offset sum only.
        private void updateTaskOffsetSumsSnapshot() {
            final Map<TopicPartition, Long> changelogEndOffsets;
            if (!updatingTasks.isEmpty()) {
                changelogEndOffsets = changelogReader.logicalChangelogEndOffsets();
            } else {
                changelogEndOffsets = Map.of();
            }

            final Map<StreamsRebalanceData.TaskId, Long> offsetSnapshot = new HashMap<>(updatingTasks.size() + pausedTasks.size());
            final Map<StreamsRebalanceData.TaskId, Long> endOffsetSnapshot = new HashMap<>(updatingTasks.size());

            for (final Task task : updatingTasks.values()) {
                putOffsetSum(offsetSnapshot, task);
                long endSum = 0L; // ok to init with zero, as we have at least one changelog topic partition
                for (final TopicPartition partition : task.changelogPartitions()) {
                    final Long endOffset = changelogEndOffsets.get(partition);
                    if (endOffset == null) {
                        endSum = Long.MAX_VALUE;
                        break;
                    }
                    if (endSum > Long.MAX_VALUE - endOffset) {
                        endSum = Long.MAX_VALUE;
                        break;
                    }
                    endSum += endOffset;
                }

                endOffsetSnapshot.put(rebalanceTaskId(task.id()), endSum);
            }
            for (final Task task : pausedTasks.values()) {
                putOffsetSum(offsetSnapshot, task);
            }

            taskOffsetSumsSnapshot.set(new StreamsRebalanceData.TaskOffsetSums(offsetSnapshot, endOffsetSnapshot));
        }

        private void putOffsetSum(final Map<StreamsRebalanceData.TaskId, Long> offsetSnapshot, final Task task) {
            final Map<TopicPartition, Long> changelogOffsets = task.changelogOffsets();
            if (!changelogOffsets.isEmpty()) {
                offsetSnapshot.put(rebalanceTaskId(task.id()), StateDirectory.sumOfChangelogOffsets(task.id(), changelogOffsets));
            }
        }

        private StreamsRebalanceData.TaskId rebalanceTaskId(final TaskId taskId) {
            return new StreamsRebalanceData.TaskId(String.valueOf(taskId.subtopology()), taskId.partition());
        }

        private void waitIfAllChangelogsCompletelyRead() {
            tasksAndActionsLock.lock();
            try {
                while (allWorkDone() && fetchDeadlineClientInstanceId == -1L) {
                    isIdle.set(true);
                    tasksAndActionsCondition.await();
                }
            } catch (final InterruptedException ignored) {
                Thread.currentThread().interrupt();
                log.warn("State updater thread was interrupted while waiting for changelogs");
            } finally {
                tasksAndActionsLock.unlock();
                isIdle.set(false);
            }
        }

        private boolean allWorkDone() {
            final boolean noTasksToUpdate = changelogReader.allChangelogsCompleted() || updatingTasks.isEmpty();

            return isRunning.get() &&
                noTasksToUpdate &&
                tasksAndActions.isEmpty() &&
                !isTopologyResumed.get();
        }

        // Once this thread stopped, it cannot update or hand over any of the tasks it still owns. Hence, we report all
        // of them as failed instead of silently dropping them, so that the stream thread closes them
        private void failRemainingTasks() {
            if (!updatingTasks.isEmpty() || !pausedTasks.isEmpty()) {
                addToExceptionsAndFailedTasksThenClearUpdatingAndPausedTasks(
                    new StreamsException(NOT_RUNNING_ERROR_MESSAGE)
                );
            }
            restoredActiveTasksLock.lock();
            try {
                exceptionsAndFailedTasksLock.lock();
                try {
                    for (final StreamTask restoredTask : restoredActiveTasks) {
                        log.warn("Restored task {} was not handed over to the stream thread before the state updater "
                            + "stopped. The task is reported as failed.", restoredTask.id());
                        exceptionsAndFailedTasks.add(new ExceptionAndTask(
                            new StreamsException(NOT_RUNNING_ERROR_MESSAGE, restoredTask.id()),
                            restoredTask
                        ));
                    }
                } finally {
                    exceptionsAndFailedTasksLock.unlock();
                }
                restoredActiveTasks.clear();
            } finally {
                restoredActiveTasksLock.unlock();
            }
            changelogReader.clear();
        }

        private void addTask(final Task task) {
            final TaskId taskId = task.id();

            Task existingTask = pausedTasks.get(taskId);
            if (existingTask != null) {
                throw new IllegalStateException(
                    (existingTask.isActive() ? "Active" : "Standby") + " task " + taskId + " already exist in paused tasks, " +
                        "should not try to add another " + (task.isActive() ? "active" : "standby") + " task with the same id. "
                        + BUG_ERROR_MESSAGE);
            }
            existingTask = updatingTasks.get(taskId);
            if (existingTask != null) {
                throw new IllegalStateException(
                    (existingTask.isActive() ? "Active" : "Standby") + " task " + taskId + " already exist in updating tasks, " +
                        "should not try to add another " + (task.isActive() ? "active" : "standby") + " task with the same id. "
                        + BUG_ERROR_MESSAGE);
            }

            if (isStateless(task)) {
                addToRestoredTasks((StreamTask) task);
                log.info("Stateless active task " + taskId + " was added to the restored tasks of the state updater");
            } else if (topologyMetadata.isPaused()) {
                pausedTasks.put(taskId, task);
                changelogReader.register(task.changelogPartitions(), task.stateManager());
                log.debug((task.isActive() ? "Active" : "Standby")
                    + " task " + taskId + " was directly added to the paused tasks.");
            } else {
                updatingTasks.put(taskId, task);
                changelogReader.register(task.changelogPartitions(), task.stateManager());
                if (task.isActive()) {
                    log.info("Stateful active task " + taskId + " was added to the state updater");
                    changelogReader.enforceRestoreActive();
                } else {
                    log.info("Standby task " + taskId + " was added to the state updater");
                    maybeTransitionChangelogReader();
                }
            }
        }

        private void removeTask(final TaskId taskId,
                                final CompletableFuture<RemovedTaskResult> future,
                                final StandbyUpdateListener.SuspendReason suspendReason) {
            try {
                if (!removeUpdatingTask(taskId, future, suspendReason)
                    && !removePausedTask(taskId, future, suspendReason)
                    && !removeRestoredTask(taskId, future)
                    && !removeFailedTask(taskId, future)) {

                    future.complete(null);
                    log.warn("Task {} could not be removed from the state updater because the state updater does not"
                        + " own this task.", taskId);
                }
            } catch (final StreamsException streamsException) {
                handleStreamsExceptionWithTask(streamsException, taskId);
                future.completeExceptionally(streamsException);
            }
        }

        private boolean removeUpdatingTask(final TaskId taskId,
                                           final CompletableFuture<RemovedTaskResult> future,
                                           final StandbyUpdateListener.SuspendReason suspendReason) {
            if (!updatingTasks.containsKey(taskId)) {
                return false;
            }
            final Task task = updatingTasks.get(taskId);
            prepareUpdatingTaskForRemoval(task, suspendReason);
            updatingTasks.remove(taskId);
            maybeTransitionChangelogReader();
            log.info((task.isActive() ? "Active" : "Standby")
                + " task " + task.id() + " was removed from the updating tasks.");
            future.complete(new RemovedTaskResult(task));
            return true;
        }

        private void prepareUpdatingTaskForRemoval(final Task task,
                                                   final StandbyUpdateListener.SuspendReason suspendReason) {
            measureCheckpointLatency(() -> task.maybeCheckpoint());
            final Collection<TopicPartition> changelogPartitions = task.changelogPartitions();
            changelogReader.unregister(changelogPartitions, suspendReason);
        }

        private boolean removePausedTask(final TaskId taskId,
                                         final CompletableFuture<RemovedTaskResult> future,
                                         final StandbyUpdateListener.SuspendReason suspendReason) {
            if (!pausedTasks.containsKey(taskId)) {
                return false;
            }
            final Task task = pausedTasks.get(taskId);
            preparePausedTaskForRemoval(task, suspendReason);
            pausedTasks.remove(taskId);
            log.info((task.isActive() ? "Active" : "Standby")
                + " task " + task.id() + " was removed from the paused tasks.");
            future.complete(new RemovedTaskResult(task));
            return true;
        }

        private void preparePausedTaskForRemoval(final Task task,
                                                 final StandbyUpdateListener.SuspendReason suspendReason) {
            final Collection<TopicPartition> changelogPartitions = task.changelogPartitions();
            changelogReader.unregister(changelogPartitions, suspendReason);
        }

        private boolean removeRestoredTask(final TaskId taskId, final CompletableFuture<RemovedTaskResult> future) {
            restoredActiveTasksLock.lock();
            try {
                final Iterator<StreamTask> iterator = restoredActiveTasks.iterator();
                while (iterator.hasNext()) {
                    final StreamTask restoredTask = iterator.next();
                    if (restoredTask.id().equals(taskId)) {
                        iterator.remove();
                        log.info((restoredTask.isActive() ? "Active" : "Standby")
                            + " task " + restoredTask.id() + " was removed from the restored tasks.");
                        future.complete(new RemovedTaskResult(restoredTask));
                        return true;
                    }
                }
                return false;
            } finally {
                restoredActiveTasksLock.unlock();
            }
        }

        private boolean removeFailedTask(final TaskId taskId, final CompletableFuture<RemovedTaskResult> future) {
            exceptionsAndFailedTasksLock.lock();
            try {
                final Iterator<ExceptionAndTask> iterator = exceptionsAndFailedTasks.iterator();
                while (iterator.hasNext()) {
                    final ExceptionAndTask exceptionAndTask = iterator.next();
                    final Task failedTask = exceptionAndTask.task();
                    if (failedTask.id().equals(taskId)) {
                        iterator.remove();
                        log.info((failedTask.isActive() ? "Active" : "Standby")
                            + " task " + failedTask.id() + " was removed from the failed tasks.");
                        future.complete(new RemovedTaskResult(failedTask, exceptionAndTask.exception()));
                        return true;
                    }
                }
                return false;
            } finally {
                exceptionsAndFailedTasksLock.unlock();
            }
        }

        private void pauseTask(final Task task) {
            final TaskId taskId = task.id();
            // do not need to unregister changelog partitions for paused tasks
            try {
                measureCheckpointLatency(() -> task.maybeCheckpoint());
                tasksAndActionsLock.lock();
                try {
                    pausedTasks.put(taskId, task);
                    updatingTasks.remove(taskId);
                } finally {
                    tasksAndActionsLock.unlock();
                }
                maybeTransitionChangelogReader();
                log.info((task.isActive() ? "Active" : "Standby")
                    + " task " + task.id() + " was paused from the updating tasks and added to the paused tasks.");

            } catch (final StreamsException streamsException) {
                handleStreamsExceptionWithTask(streamsException, taskId);
            }
        }

        private void resumeTask(final Task task) {
            final TaskId taskId = task.id();
            tasksAndActionsLock.lock();
            try {
                updatingTasks.put(taskId, task);
                pausedTasks.remove(taskId);
            } finally {
                tasksAndActionsLock.unlock();
            }

            if (task.isActive()) {
                log.info("Stateful active task " + task.id() + " was resumed to the updating tasks of the state updater");
                changelogReader.enforceRestoreActive();
            } else {
                log.info("Standby task " + task.id() + " was resumed to the updating tasks of the state updater");
                maybeTransitionChangelogReader();
            }
        }

        private boolean isStateless(final Task task) {
            return task.changelogPartitions().isEmpty() && task.isActive();
        }

        private void maybeCompleteRestoration(final StreamTask task,
                                              final Set<TopicPartition> restoredChangelogs) {
            final Collection<TopicPartition> changelogPartitions = task.changelogPartitions();
            if (restoredChangelogs.containsAll(changelogPartitions)) {
                try {
                    measureCheckpointLatency(() -> task.maybeCheckpoint());
                    changelogReader.unregister(changelogPartitions);
                    addToRestoredTasks(task);
                    log.info("Stateful active task " + task.id() + " completed restoration");
                    maybeTransitionChangelogReader();
                } catch (final StreamsException streamsException) {
                    handleStreamsExceptionWithTask(streamsException, task.id());
                }
            }
        }

        private void maybeTransitionChangelogReader() {
            if (updatingTasks.isEmpty() && !changelogReader.isRestoringActive()) {
                changelogReader.enforceRestoreActive();
            } else if (changelogReader.isRestoringActive() && onlyStandbyTasksUpdating()) {
                changelogReader.transitToUpdateStandby();
            }
        }

        private void addToRestoredTasks(final StreamTask task) {
            restoredActiveTasksLock.lock();
            try {
                restoredActiveTasks.add(task);
                updatingTasks.remove(task.id());
                log.debug("Active task " + task.id() + " was added to the restored tasks");
                restoredActiveTasksCondition.signalAll();
            } finally {
                restoredActiveTasksLock.unlock();
            }
        }

        private void maybeCheckpointTasks(final long now) {
            final long elapsedMsSinceLastCommit = now - lastCommitMs;
            if (elapsedMsSinceLastCommit > commitIntervalMs) {
                if (log.isDebugEnabled()) {
                    log.debug("Checkpointing state of all restoring tasks since {}ms has elapsed (commit interval is {}ms)",
                        elapsedMsSinceLastCommit, commitIntervalMs);
                }

                measureCheckpointLatency(() -> {
                    for (final Task task : updatingTasks.values()) {
                        try {
                            // do not enforce checkpointing during restoration if its position has not advanced much
                            task.maybeCheckpoint();
                        } catch (final StreamsException streamsException) {
                            handleStreamsExceptionWithTask(streamsException, task.id());
                        }
                    }
                });

                lastCommitMs = now;
            }
        }

        private void measureCheckpointLatency(final Runnable actionToMeasure) {
            final long startMs = time.milliseconds();
            try {
                actionToMeasure.run();
            } finally {
                totalCheckpointLatency += Math.max(0L, time.milliseconds() - startMs);
            }
        }

        private void recordMetrics(final long now, final long totalLatency, final long totalWaitLatency) {
            final long totalRestoreLatency = Math.max(0L, totalLatency - totalWaitLatency - totalCheckpointLatency);

            recordWindowedSum(
                now,
                totalWaitLatency,
                totalCheckpointLatency,
                totalRestoreLatency * (changelogReader.isRestoringActive() ? 1.0d : 0.0d),
                totalRestoreLatency * (changelogReader.isRestoringActive() ? 0.0d : 1.0d),
                totalLatency
            );

            recordRatios(now);

            totalCheckpointLatency = 0L;
        }

        private void initTimeWindowIfNeeded(final long now) {
            if (!timeWindowInitialized) {
                idleTimeWindowedSum.record(metricsConfig, 0.0, now);
                checkpointTimeWindowedSum.record(metricsConfig, 0.0, now);
                activeRestoreTimeWindowedSum.record(metricsConfig, 0.0, now);
                standbyRestoreTimeWindowedSum.record(metricsConfig, 0.0, now);
                runOnceLatencyWindowedSum.record(metricsConfig, 0.0, now);
                timeWindowInitialized = true;
            }
        }

        private void recordWindowedSum(final long now,
                                       final double idleTime,
                                       final double checkpointTime,
                                       final double activeRestoreTime,
                                       final double standbyRestoreTime,
                                       final double totalLatency) {
            idleTimeWindowedSum.record(metricsConfig, idleTime, now);
            checkpointTimeWindowedSum.record(metricsConfig, checkpointTime, now);
            activeRestoreTimeWindowedSum.record(metricsConfig, activeRestoreTime, now);
            standbyRestoreTimeWindowedSum.record(metricsConfig, standbyRestoreTime, now);
            runOnceLatencyWindowedSum.record(metricsConfig, totalLatency, now);
        }

        private void recordRatios(final long now) {
            final double runOnceLatencyWindow = runOnceLatencyWindowedSum.measure(metricsConfig, now);

            recordRatio(now, runOnceLatencyWindow, idleTimeWindowedSum, updaterMetrics.idleRatioSensor);
            recordRatio(now, runOnceLatencyWindow, checkpointTimeWindowedSum, updaterMetrics.checkpointRatioSensor);
            recordRatio(now, runOnceLatencyWindow, activeRestoreTimeWindowedSum, updaterMetrics.activeRestoreRatioSensor);
            recordRatio(now, runOnceLatencyWindow, standbyRestoreTimeWindowedSum, updaterMetrics.standbyRestoreRatioSensor);
        }

        private void recordRatio(final long now,
                                 final double runOnceLatencyWindow,
                                 final WindowedSum windowedSum,
                                 final Sensor ratioSensor) {
            if (runOnceLatencyWindow > 0.0) {
                final double elapsedTime = windowedSum.measure(metricsConfig, now);
                ratioSensor.record(elapsedTime / runOnceLatencyWindow, now);
            } else {
                ratioSensor.record(0.0, now);
            }
        }

    }

    private final Time time;
    private final Logger log;
    private final String name;
    private final StreamsMetricsImpl metrics;
    private final Consumer<byte[], byte[]> restoreConsumer;
    private final ChangelogReader changelogReader;
    private final TopologyMetadata topologyMetadata;
    private final Queue<TaskAndAction> tasksAndActions = new LinkedList<>();
    private final Lock tasksAndActionsLock = new ReentrantLock();
    private final Condition tasksAndActionsCondition = tasksAndActionsLock.newCondition();
    private final Queue<StreamTask> restoredActiveTasks = new LinkedList<>();
    private final Lock restoredActiveTasksLock = new ReentrantLock();
    private final Condition restoredActiveTasksCondition = restoredActiveTasksLock.newCondition();
    private final Lock exceptionsAndFailedTasksLock = new ReentrantLock();
    private final Queue<ExceptionAndTask> exceptionsAndFailedTasks = new LinkedList<>();
    private final AtomicBoolean isTopologyResumed = new AtomicBoolean(false);

    private final long commitIntervalMs;
    private long lastCommitMs;

    private final AtomicReference<StreamsRebalanceData.TaskOffsetSums> taskOffsetSumsSnapshot =
        new AtomicReference<>(StreamsRebalanceData.TaskOffsetSums.EMPTY);

    private StateUpdaterThread stateUpdaterThread = null;

    private final AtomicBoolean threadStopped = new AtomicBoolean(false);
    private final AtomicReference<RuntimeException> fatalException = new AtomicReference<>();

    public DefaultStateUpdater(final String name,
                               final StreamsMetricsImpl metrics,
                               final StreamsConfig config,
                               final Consumer<byte[], byte[]> restoreConsumer,
                               final ChangelogReader changelogReader,
                               final TopologyMetadata topologyMetadata,
                               final Time time) {
        this.time = time;
        this.name = name;
        this.metrics = metrics;
        this.restoreConsumer = restoreConsumer;
        this.changelogReader = changelogReader;
        this.topologyMetadata = topologyMetadata;
        this.commitIntervalMs = config.getLong(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG);

        final String logPrefix = String.format("state-updater [%s] ", name);
        final LogContext logContext = new LogContext(logPrefix);
        this.log = logContext.logger(DefaultStateUpdater.class);
    }

    public void start() {
        if (stateUpdaterThread == null) {
            if (!restoredActiveTasks.isEmpty() || !exceptionsAndFailedTasks.isEmpty()) {
                throw new IllegalStateException("State updater started with non-empty output queues. "
                    + BUG_ERROR_MESSAGE);
            }
            if (threadStopped.get()) {
                throw new IllegalStateException("State updater cannot be started again after it was shut down. "
                    + BUG_ERROR_MESSAGE);
            }
            stateUpdaterThread = new StateUpdaterThread(name, metrics, changelogReader);
            stateUpdaterThread.start();

            // initialize the last commit as of now to prevent first commit happens immediately
            this.lastCommitMs = time.milliseconds();
        }
    }

    @Override
    public void shutdown(final Duration timeout) {
        if (stateUpdaterThread != null) {
            log.info("Shutting down state updater thread");

            // first set the running flag and then
            // notify the condition in case the thread is waiting on it;
            // note this ordering should not be changed
            stateUpdaterThread.isRunning.set(false);

            tasksAndActionsLock.lock();
            try {
                tasksAndActionsCondition.signalAll();
            } finally {
                tasksAndActionsLock.unlock();
            }

            awaitStateUpdaterThreadShutdown(timeout);
            if (stateUpdaterThread.isAlive()) {
                throw new StreamsException("State updater thread did not shutdown within the timeout");
            }
            stateUpdaterThread = null;
        }
    }

    /**
     * Waits for the state updater thread to stop, retrying within the given budget if the calling
     * thread is interrupted. An interrupt must not cut this wait short: the caller closes the tasks
     * left behind by the updater once this returns, and doing that while the thread is still running
     * would race with it. The interrupt status is restored before returning.
     */
    private void awaitStateUpdaterThreadShutdown(final Duration timeout) {
        final long startNs = System.nanoTime();
        final long timeoutMs = timeout.toMillis();
        boolean interrupted = false;
        try {
            while (true) {
                final long remainingMs = timeoutMs - TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNs);
                if (remainingMs <= 0) {
                    return;
                }
                try {
                    stateUpdaterThread.join(remainingMs);
                    return;
                } catch (final InterruptedException retryWithRemainingBudget) {
                    interrupted = true;
                }
            }
        } finally {
            if (interrupted) {
                log.warn("Interrupted while waiting for the state updater thread to shut down. "
                    + "The wait was retried so that the remaining tasks can be closed safely.");
                Thread.currentThread().interrupt();
            }
        }
    }

    @Override
    public void add(final Task task) {
        verifyStateFor(task);

        submit(TaskAndAction.createAddTask(task));
    }

    private void verifyStateFor(final Task task) {
        if (task.isActive() && task.state() != State.RESTORING) {
            throw new IllegalStateException("Active task " + task.id() + " is not in state RESTORING. " + BUG_ERROR_MESSAGE);
        }
        if (!task.isActive() && task.state() != State.RUNNING) {
            throw new IllegalStateException("Standby task " + task.id() + " is not in state RUNNING. " + BUG_ERROR_MESSAGE);
        }
    }

    @Override
    public CompletableFuture<RemovedTaskResult> remove(final TaskId taskId,
                                                       final StandbyUpdateListener.SuspendReason suspendReason) {
        final CompletableFuture<RemovedTaskResult> future = new CompletableFuture<>();
        submit(TaskAndAction.createRemoveTask(taskId, future, suspendReason));
        return future;
    }

    private void submit(final TaskAndAction taskAndAction) {
        tasksAndActionsLock.lock();
        try {
            if (threadStopped.get()) {
                // The state updater thread will never pick up this action, so we fail it right away instead of
                // letting the caller wait for a result that will never come.
                failAction(taskAndAction);
            } else {
                tasksAndActions.add(taskAndAction);
                tasksAndActionsCondition.signalAll();
            }
        } finally {
            tasksAndActionsLock.unlock();
        }
    }

    private void failAction(final TaskAndAction taskAndAction) {
        final StreamsException exception = new StreamsException(NOT_RUNNING_ERROR_MESSAGE);
        if (taskAndAction.action() == Action.REMOVE) {
            log.warn("Task {} cannot be removed because the state updater thread is not running.",
                taskAndAction.taskId());
            taskAndAction.futureForRemove().completeExceptionally(exception);
        } else {
            final Task task = taskAndAction.task();
            log.warn("Task {} cannot be updated because the state updater thread is not running. The task is "
                + "reported as failed.", task.id());
            final ExceptionAndTask exceptionAndTask = new ExceptionAndTask(exception, task);
            exceptionsAndFailedTasksLock.lock();
            try {
                exceptionsAndFailedTasks.add(exceptionAndTask);
            } finally {
                exceptionsAndFailedTasksLock.unlock();
            }
        }
    }

    @Override
    public void signalResume() {
        tasksAndActionsLock.lock();
        try {
            isTopologyResumed.set(true);
            tasksAndActionsCondition.signalAll();
        } finally {
            tasksAndActionsLock.unlock();
        }
    }

    @Override
    public Set<StreamTask> drainRestoredActiveTasks(final Duration timeout) {
        final long timeoutMs = timeout.toMillis();
        final long startTime = time.milliseconds();
        final long deadline = startTime + timeoutMs;
        long now = startTime;
        final Set<StreamTask> result = new HashSet<>();
        try {
            while (now <= deadline && result.isEmpty()) {
                restoredActiveTasksLock.lock();
                try {
                    while (restoredActiveTasks.isEmpty() && now <= deadline) {
                        // We can ignore whether the deadline expired during await, as the while loop condition will
                        // check again for deadline expiration.
                        @SuppressWarnings("UnusedLocalVariable")
                        final boolean ignored = restoredActiveTasksCondition.await(deadline - now, TimeUnit.MILLISECONDS);
                        now = time.milliseconds();
                    }
                    result.addAll(restoredActiveTasks);
                    restoredActiveTasks.clear();
                } finally {
                    restoredActiveTasksLock.unlock();
                }
                now = time.milliseconds();
            }
            return result;
        } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
            log.warn("StateUpdaterThread was interrupted while waiting", e);
        }
        return result;
    }

    @Override
    public List<ExceptionAndTask> drainExceptionsAndFailedTasks() {
        final List<ExceptionAndTask> result = new ArrayList<>();
        exceptionsAndFailedTasksLock.lock();
        try {
            result.addAll(exceptionsAndFailedTasks);
            exceptionsAndFailedTasks.clear();
        } finally {
            exceptionsAndFailedTasksLock.unlock();
        }
        return result;
    }

    @Override
    public boolean hasExceptionsAndFailedTasks() {
        exceptionsAndFailedTasksLock.lock();
        try {
            return !exceptionsAndFailedTasks.isEmpty();
        } finally {
            exceptionsAndFailedTasksLock.unlock();
        }
    }

    @Override
    public Optional<RuntimeException> fatalException() {
        return Optional.ofNullable(fatalException.get());
    }

    public Set<StandbyTask> updatingStandbyTasks() {
        return stateUpdaterThread != null
            ? Set.copyOf(stateUpdaterThread.updatingStandbyTasks())
            : Set.of();
    }

    @Override
    public Set<Task> updatingTasks() {
        return stateUpdaterThread != null
            ? Set.copyOf(stateUpdaterThread.updatingTasks())
            : Set.of();
    }

    public Set<StreamTask> restoredActiveTasks() {
        restoredActiveTasksLock.lock();
        try {
            return Set.copyOf(restoredActiveTasks);
        } finally {
            restoredActiveTasksLock.unlock();
        }
    }

    public List<ExceptionAndTask> exceptionsAndFailedTasks() {
        exceptionsAndFailedTasksLock.lock();
        try {
            return List.copyOf(exceptionsAndFailedTasks);
        } finally {
            exceptionsAndFailedTasksLock.unlock();
        }
    }

    public Set<Task> pausedTasks() {
        return stateUpdaterThread != null
            ? Set.copyOf(stateUpdaterThread.pausedTasks())
            : Set.of();
    }

    @Override
    public Set<Task> tasks() {
        return executeWithQueuesLocked(() -> streamOfTasks().map(ReadOnlyTask::new).collect(Collectors.toSet()));
    }

    @Override
    public Set<Task> drainQueuedTasks() {
        final Set<Task> result = new HashSet<>();
        tasksAndActionsLock.lock();
        try {
            final Iterator<TaskAndAction> iterator = tasksAndActions.iterator();
            while (iterator.hasNext()) {
                final TaskAndAction taskAndAction = iterator.next();
                if (taskAndAction.action() == Action.ADD) {
                    result.add(taskAndAction.task());
                    iterator.remove();
                }
            }
        } finally {
            tasksAndActionsLock.unlock();
        }
        restoredActiveTasksLock.lock();
        try {
            result.addAll(restoredActiveTasks);
            restoredActiveTasks.clear();
        } finally {
            restoredActiveTasksLock.unlock();
        }
        drainExceptionsAndFailedTasks().forEach(exceptionAndTask -> result.add(exceptionAndTask.task()));
        return result;
    }

    @Override
    public boolean restoresActiveTasks() {
        return !executeWithQueuesLocked(
            () -> streamOfTasks().filter(Task::isActive).collect(Collectors.toSet())
        ).isEmpty();
    }

    public Set<StreamTask> activeTasks() {
        return executeWithQueuesLocked(
            () -> streamOfTasks().filter(Task::isActive).map(t -> (StreamTask) t).collect(Collectors.toSet())
        );
    }

    @Override
    public Set<StandbyTask> standbyTasks() {
        return executeWithQueuesLocked(
            () -> streamOfTasks().filter(t -> !t.isActive()).map(t -> (StandbyTask) t).collect(Collectors.toSet())
        );
    }

    @Override
    public KafkaFutureImpl<Uuid> restoreConsumerInstanceId(final Duration timeout) {
        return stateUpdaterThread.restoreConsumerInstanceId(timeout);
    }

    @Override
    public StreamsRebalanceData.TaskOffsetSums taskOffsetSumsSnapshot() {
        return taskOffsetSumsSnapshot.get();
    }

    public boolean isRunning() {
        return stateUpdaterThread != null && stateUpdaterThread.isRunning.get();
    }

    // used for testing
    boolean isIdle() {
        if (stateUpdaterThread != null) {
            return stateUpdaterThread.isIdle.get();
        }
        return false;
    }

    private <T> Set<T> executeWithQueuesLocked(final Supplier<Set<T>> action) {
        tasksAndActionsLock.lock();
        restoredActiveTasksLock.lock();
        exceptionsAndFailedTasksLock.lock();
        try {
            return action.get();
        } finally {
            exceptionsAndFailedTasksLock.unlock();
            restoredActiveTasksLock.unlock();
            tasksAndActionsLock.unlock();
        }
    }

    private Stream<Task> streamOfTasks() {
        return
            Stream.concat(
                streamOfNonPausedTasks(),
                pausedTasks().stream()
            );
    }

    private Stream<Task> streamOfNonPausedTasks() {
        return
            Stream.concat(
                tasksAndActions.stream()
                    .filter(taskAndAction -> taskAndAction.action() == Action.ADD)
                    .map(TaskAndAction::task),
                Stream.concat(
                    updatingTasks().stream(),
                    Stream.concat(
                        restoredActiveTasks.stream(),
                        exceptionsAndFailedTasks.stream().map(ExceptionAndTask::task))));
    }

    private class StateUpdaterMetrics {
        private static final String STATE_LEVEL_GROUP = "stream-state-updater-metrics";

        private static final String IDLE_RATIO_DESCRIPTION = WINDOWED_RATIO_DESCRIPTION_PREFIX + THREAD_TIME_UNIT_DESCRIPTION + "being idle";
        private static final String RESTORE_RATIO_DESCRIPTION = WINDOWED_RATIO_DESCRIPTION_PREFIX + THREAD_TIME_UNIT_DESCRIPTION + "restoring active tasks";
        private static final String UPDATE_RATIO_DESCRIPTION = WINDOWED_RATIO_DESCRIPTION_PREFIX + THREAD_TIME_UNIT_DESCRIPTION + "updating standby tasks";
        private static final String CHECKPOINT_RATIO_DESCRIPTION = WINDOWED_RATIO_DESCRIPTION_PREFIX + THREAD_TIME_UNIT_DESCRIPTION + "checkpointing tasks restored progress";
        private static final String RESTORE_RECORDS_RATE_DESCRIPTION = RATE_DESCRIPTION + "records restored";
        private static final String RESTORE_RATE_DESCRIPTION = RATE_DESCRIPTION + "restore calls triggered";

        private final Sensor restoreSensor;
        private final Sensor idleRatioSensor;
        private final Sensor activeRestoreRatioSensor;
        private final Sensor standbyRestoreRatioSensor;
        private final Sensor checkpointRatioSensor;

        private final Deque<Sensor> allSensors = new LinkedList<>();
        private final Deque<MetricName> allMetricNames = new LinkedList<>();

        private StateUpdaterMetrics(final StreamsMetricsImpl metrics, final String threadId) {
            final Map<String, String> threadLevelTags = new LinkedHashMap<>();
            threadLevelTags.put(THREAD_ID_TAG, threadId);
            final Metrics metricsRegistry = metrics.metricsRegistry();

            MetricName metricName = metricsRegistry.metricName("active-restoring-tasks",
                STATE_LEVEL_GROUP,
                "The number of active tasks currently undergoing restoration",
                threadLevelTags);
            metricsRegistry.addMetric(metricName, (config, now) -> stateUpdaterThread != null ?
                stateUpdaterThread.numRestoringActiveTasks() : 0);
            allMetricNames.push(metricName);

            metricName = metricsRegistry.metricName("standby-updating-tasks",
                STATE_LEVEL_GROUP,
                "The number of standby tasks currently undergoing state update",
                threadLevelTags);
            metricsRegistry.addMetric(metricName, (config, now) -> stateUpdaterThread != null ?
                stateUpdaterThread.numUpdatingStandbyTasks() : 0);
            allMetricNames.push(metricName);

            metricName = metricsRegistry.metricName("active-paused-tasks",
                STATE_LEVEL_GROUP,
                "The number of active tasks paused restoring",
                threadLevelTags);
            metricsRegistry.addMetric(metricName, (config, now) -> stateUpdaterThread != null ?
                stateUpdaterThread.numPausedActiveTasks() : 0);
            allMetricNames.push(metricName);

            metricName = metricsRegistry.metricName("standby-paused-tasks",
                STATE_LEVEL_GROUP,
                "The number of standby tasks paused state update",
                threadLevelTags);
            metricsRegistry.addMetric(metricName, (config, now) -> stateUpdaterThread != null ?
                stateUpdaterThread.numPausedStandbyTasks() : 0);
            allMetricNames.push(metricName);

            this.idleRatioSensor = metrics.threadLevelSensor(threadId, "idle-ratio", RecordingLevel.INFO);
            this.idleRatioSensor.add(new MetricName("idle-ratio", STATE_LEVEL_GROUP, IDLE_RATIO_DESCRIPTION, threadLevelTags), new Value());
            allSensors.add(this.idleRatioSensor);

            this.activeRestoreRatioSensor = metrics.threadLevelSensor(threadId, "active-restore-ratio", RecordingLevel.INFO);
            this.activeRestoreRatioSensor.add(new MetricName("active-restore-ratio", STATE_LEVEL_GROUP, RESTORE_RATIO_DESCRIPTION, threadLevelTags), new Value());
            allSensors.add(this.activeRestoreRatioSensor);

            this.standbyRestoreRatioSensor = metrics.threadLevelSensor(threadId, "standby-update-ratio", RecordingLevel.INFO);
            this.standbyRestoreRatioSensor.add(new MetricName("standby-update-ratio", STATE_LEVEL_GROUP, UPDATE_RATIO_DESCRIPTION, threadLevelTags), new Value());
            allSensors.add(this.standbyRestoreRatioSensor);

            this.checkpointRatioSensor = metrics.threadLevelSensor(threadId, "checkpoint-ratio", RecordingLevel.INFO);
            this.checkpointRatioSensor.add(new MetricName("checkpoint-ratio", STATE_LEVEL_GROUP, CHECKPOINT_RATIO_DESCRIPTION, threadLevelTags), new Value());
            allSensors.add(this.checkpointRatioSensor);

            this.restoreSensor = metrics.threadLevelSensor(threadId, "restore-records", RecordingLevel.INFO);
            this.restoreSensor.add(new MetricName("restore-records-rate", STATE_LEVEL_GROUP, RESTORE_RECORDS_RATE_DESCRIPTION, threadLevelTags), new Rate());
            this.restoreSensor.add(new MetricName("restore-call-rate", STATE_LEVEL_GROUP, RESTORE_RATE_DESCRIPTION, threadLevelTags), new Rate(new WindowedCount()));
            allSensors.add(this.restoreSensor);
        }

        void clear() {
            while (!allSensors.isEmpty()) {
                metrics.removeSensor(allSensors.pop());
            }

            while (!allMetricNames.isEmpty()) {
                metrics.removeMetric(allMetricNames.pop());
            }
        }
    }
}
