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
import org.apache.kafka.clients.admin.DeleteRecordsResult;
import org.apache.kafka.clients.admin.RecordsToDelete;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerGroupMetadata;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.consumer.internals.StreamsRebalanceData;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.Metric;
import org.apache.kafka.common.MetricName;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.utils.Time;
import org.apache.kafka.common.utils.internals.ExponentialBackoff;
import org.apache.kafka.common.utils.internals.LogContext;
import org.apache.kafka.streams.errors.LockException;
import org.apache.kafka.streams.errors.StreamsException;
import org.apache.kafka.streams.errors.TaskCorruptedException;
import org.apache.kafka.streams.errors.TaskIdFormatException;
import org.apache.kafka.streams.errors.TaskMigratedException;
import org.apache.kafka.streams.internals.StreamsConfigUtils.ProcessingMode;
import org.apache.kafka.streams.processor.StandbyUpdateListener;
import org.apache.kafka.streams.processor.TaskId;
import org.apache.kafka.streams.processor.assignment.ProcessId;
import org.apache.kafka.streams.processor.internals.Task.State;
import org.apache.kafka.streams.processor.internals.tasks.DefaultTaskManager;

import org.slf4j.Logger;

import java.io.File;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.apache.kafka.common.utils.Utils.intersection;
import static org.apache.kafka.common.utils.Utils.union;
import static org.apache.kafka.streams.internals.StreamsConfigUtils.ProcessingMode.EXACTLY_ONCE_V2;
import static org.apache.kafka.streams.processor.internals.StateManagerUtil.parseTaskDirectoryName;

public class TaskManager {

    private static final String BUG_ERROR_MESSAGE = "This indicates a bug. " +
        "Please report at https://issues.apache.org/jira/projects/KAFKA/issues or to the dev-mailing list (https://kafka.apache.org/contact).";
    private static final String INTERRUPTED_ERROR_MESSAGE = "Thread got interrupted. " + BUG_ERROR_MESSAGE;
    private static final long REMOVAL_LOG_INTERVAL_MINUTES = 1L;

    // initialize the task list
    // activeTasks needs to be concurrent as it can be accessed
    // by QueryableState
    private final Logger log;
    private final Time time;
    private final TasksRegistry tasks;
    private final ProcessId processId;
    private final String logPrefix;
    private final Admin adminClient;
    private final StateDirectory stateDirectory;
    private final ProcessingMode processingMode;
    private final boolean streamsProtocolEnabled;
    private final ChangelogReader changelogReader;
    private final TopologyMetadata topologyMetadata;

    private final TaskExecutor taskExecutor;

    private Consumer<byte[], byte[]> mainConsumer;

    private DeleteRecordsResult deleteRecordsResult;

    private boolean rebalanceInProgress = false;  // if we are in the middle of a rebalance, it is not safe to commit

    // includes assigned & initialized tasks and unassigned tasks we locked temporarily during rebalance
    private final Set<TaskId> lockedTaskDirectories = new HashSet<>();

    private final Map<TaskId, BackoffRecord> taskIdToBackoffRecord = new HashMap<>();

    private final Map<TaskId, Set<TopicPartition>> pendingOffsetsResets = new HashMap<>();
    
    // Written by the stream thread in maybeUpdateTaskOffsetSumSnapshot() and read lock-free by the streams-protocol
    // heartbeat thread in taskOffsetSumsSnapshot(). Holds the offset sums of the tasks with state on disk and of the
    // tasks this thread owns, except this thread's running active tasks and the tasks the state updater holds.
    private final AtomicReference<Map<StreamsRebalanceData.TaskId, Long>> taskOffsetSumSnapshot = new AtomicReference<>(Map.of());

    private final ActiveTaskCreator activeTaskCreator;
    private final StandbyTaskCreator standbyTaskCreator;
    private final StateUpdater stateUpdater;
    private final DefaultTaskManager schedulingTaskManager;
    TaskManager(final Time time,
                final ChangelogReader changelogReader,
                final ProcessId processId,
                final String logPrefix,
                final ActiveTaskCreator activeTaskCreator,
                final StandbyTaskCreator standbyTaskCreator,
                final TasksRegistry tasks,
                final TopologyMetadata topologyMetadata,
                final Admin adminClient,
                final StateDirectory stateDirectory,
                final StateUpdater stateUpdater,
                final DefaultTaskManager schedulingTaskManager
                ) {
        this.time = time;
        this.processId = processId;
        this.logPrefix = logPrefix;
        this.adminClient = adminClient;
        this.stateDirectory = stateDirectory;
        this.changelogReader = changelogReader;
        this.topologyMetadata = topologyMetadata;
        this.activeTaskCreator = activeTaskCreator;
        this.standbyTaskCreator = standbyTaskCreator;
        this.processingMode = topologyMetadata.processingMode();
        this.streamsProtocolEnabled = topologyMetadata.streamsProtocolEnabled();

        final LogContext logContext = new LogContext(logPrefix);
        this.log = logContext.logger(getClass());

        this.stateUpdater = stateUpdater;
        this.schedulingTaskManager = schedulingTaskManager;
        this.tasks = tasks;
        this.taskExecutor = new TaskExecutor(
            this.tasks,
            this,
            topologyMetadata.taskExecutionMetadata(),
            logContext
        );
    }

    void init() {
        this.stateUpdater.start();
    }
    void setMainConsumer(final Consumer<byte[], byte[]> mainConsumer) {
        this.mainConsumer = mainConsumer;
    }

    public double totalProducerBlockedTime() {
        return activeTaskCreator.totalProducerBlockedTime();
    }

    public ProcessId processId() {
        return processId;
    }

    public TopologyMetadata topologyMetadata() {
        return topologyMetadata;
    }

    ConsumerGroupMetadata consumerGroupMetadata() {
        return mainConsumer.groupMetadata();
    }

    void consumerCommitSync(final Map<TopicPartition, OffsetAndMetadata> offsets) {
        mainConsumer.commitSync(offsets);
    }

    StreamsProducer streamsProducer() {
        return activeTaskCreator.streamsProducer();
    }

    boolean rebalanceInProgress() {
        return rebalanceInProgress;
    }

    void handleRebalanceStart(final Set<String> subscribedTopics) {
        topologyMetadata.addSubscribedTopicsFromMetadata(subscribedTopics, logPrefix);

        tryToLockAllNonEmptyTaskDirectories();

        rebalanceInProgress = true;
    }

    void handleRebalanceComplete() {
        // we should pause consumer only within the listener since
        // before then the assignment has not been updated yet.
        // All tasks that are owned by the task manager are ready and do not need to be paused
        final Set<TopicPartition> partitionsNotToPause = tasks.allNonFailedInitializedTasks()
            .stream()
            .flatMap(task -> task.inputPartitions().stream())
            .collect(Collectors.toSet());
        final Set<TopicPartition> partitionsToPause = new HashSet<>(mainConsumer.assignment());
        partitionsToPause.removeAll(partitionsNotToPause);
        mainConsumer.pause(partitionsToPause);

        releaseLockedUnassignedTaskDirectories();

        rebalanceInProgress = false;
    }

    /**
     * @throws TaskMigratedException
     */
    boolean handleCorruption(final Set<TaskId> corruptedTasks) {
        final Set<TaskId> activeTasks = new HashSet<>(tasks.activeInitializedTaskIds());

        // We need to stop all processing, since we need to commit non-corrupted tasks as well.
        maybeLockTasks(activeTasks);

        final Set<Task> corruptedActiveTasks = new TreeSet<>(Comparator.comparing(Task::id));
        final Set<Task> corruptedStandbyTasks = new TreeSet<>(Comparator.comparing(Task::id));

        for (final TaskId taskId : corruptedTasks) {
            final Task task = tasks.initializedTask(taskId);
            if (task.isActive()) {
                corruptedActiveTasks.add(task);
            } else {
                corruptedStandbyTasks.add(task);
            }
        }

        // Make sure to clean up any corrupted standby tasks in their entirety before committing
        // since TaskMigrated can be thrown and the resulting handleLostAll will only clean up active tasks
        closeDirtyAndRevive(corruptedStandbyTasks, true);

        // We need to commit before closing the corrupted active tasks since this will force the ongoing txn to abort
        try {
            final Collection<Task> tasksToCommit = tasks.allInitializedTasksPerId()
                .values()
                .stream()
                .filter(t -> t.state() == Task.State.RUNNING)
                .filter(t -> !corruptedTasks.contains(t.id()))
                .collect(Collectors.toSet());
            final int committed = commitTasksAndMaybeUpdateCommittableOffsets(tasksToCommit, new HashMap<>());
            if (committed == -1 && processingMode == EXACTLY_ONCE_V2 && !corruptedActiveTasks.isEmpty()) {
                final Set<Task> uncommittedActiveTasks = tasksToCommit.stream()
                    .filter(Task::isActive)
                    .filter(Task::commitNeeded)
                    .collect(Collectors.toSet());
                if (!uncommittedActiveTasks.isEmpty()) {
                    log.warn("Could not commit tasks {} during rebalance before aborting the transaction, these will be closed and revived",
                        uncommittedActiveTasks.stream().map(Task::id).collect(Collectors.toSet()));
                    closeDirtyAndRevive(uncommittedActiveTasks, false);
                }
            }
        } catch (final TaskCorruptedException e) {
            log.info("Some additional tasks were found corrupted while trying to commit, these will be added to the " +
                         "tasks to clean and revive: {}", e.corruptedTasks());
            corruptedActiveTasks.addAll(tasks.initializedTasks(e.corruptedTasks()));
        } catch (final TimeoutException e) {
            log.info("Hit TimeoutException when committing all non-corrupted tasks, these will be closed and revived");
            final Collection<Task> uncorruptedTasks = new HashSet<>(tasks.activeInitializedTasks());
            uncorruptedTasks.removeAll(corruptedActiveTasks);
            // Those tasks which just timed out can just be closed dirty without marking changelogs as corrupted
            closeDirtyAndRevive(uncorruptedTasks, false);
        }

        closeDirtyAndRevive(corruptedActiveTasks, true);

        maybeUnlockTasks(activeTasks);

        return !corruptedActiveTasks.isEmpty();
    }

    private void closeDirtyAndRevive(final Collection<Task> taskWithChangelogs, final boolean markAsCorrupted) {
        for (final Task task : taskWithChangelogs) {
            if (task.state() != State.CLOSED) {
                try {
                    // we do not need to take the returned offsets since we are not going to commit anyways;
                    // this call is only used for active tasks to flush the cache before suspending and
                    // closing the topology
                    task.prepareCommit(false);
                } catch (final RuntimeException swallow) {
                    log.warn("Error flushing cache for corrupted task {}. " +
                        "Since the task is closing dirty, the following exception is swallowed: {}",
                        task.id(), swallow.getMessage());
                }

                try {
                    task.suspend();

                    // we need to enforce a checkpoint that removes the corrupted partitions
                    if (markAsCorrupted) {
                        task.markChangelogAsCorrupted(task.changelogPartitions());
                        task.postCommit(true);
                    }
                } catch (final RuntimeException swallow) {
                    log.warn("Error suspending corrupted task {}. " +
                        "Since the task is closing dirty, the following exception is swallowed: {}",
                        task.id(), swallow.getMessage());
                }
                task.closeDirty();
            }
            // For active tasks pause their input partitions so we won't poll any more records
            // for this task until it has been re-initialized;
            // Note, closeDirty already clears the partition-group for the task.
            if (task.isActive()) {
                final Set<TopicPartition> currentAssignment = mainConsumer.assignment();
                final Set<TopicPartition> taskInputPartitions = task.inputPartitions();
                final Set<TopicPartition> assignedToPauseAndReset =
                    intersection(HashSet::new, currentAssignment, taskInputPartitions);
                if (!assignedToPauseAndReset.equals(taskInputPartitions)) {
                    log.warn(
                        "Expected the current consumer assignment {} to contain the input partitions {}. " +
                            "Will proceed to recover.",
                        currentAssignment,
                        taskInputPartitions
                    );
                }

                task.addPartitionsForOffsetReset(assignedToPauseAndReset);
            }

            tasks.removeTask(task);
            task.revive();
            tasks.addPendingTasksToInit(Collections.singleton(task));
        }
    }

    private Collection<? extends Task> assignActiveTaskFromStartupState(final Map<TaskId, Set<TopicPartition>> tasksToAssign) {
        if (stateDirectory.hasStartupTasks()) {
            final Map<TaskId, Set<TopicPartition>> assignedTasks = new HashMap<>(tasksToAssign.size());
            for (final Map.Entry<TaskId, Set<TopicPartition>> entry : tasksToAssign.entrySet()) {
                final TaskId taskId = entry.getKey();
                if (stateDirectory.removeStartupState(taskId)) {
                    assignedTasks.put(taskId, entry.getValue());
                }
            }
            return activeTaskCreator.createTasks(mainConsumer, assignedTasks);
        } else {
            return Collections.emptySet();
        }
    }

    private Collection<? extends Task> assignStartupTasks(final Map<TaskId, Set<TopicPartition>> tasksToAssign) {
        if (stateDirectory.hasStartupTasks()) {
            final Map<TaskId, Set<TopicPartition>> assignedTasks = new HashMap<>(tasksToAssign.size());
            for (final Map.Entry<TaskId, Set<TopicPartition>> entry : tasksToAssign.entrySet()) {
                final TaskId taskId = entry.getKey();
                if (stateDirectory.removeStartupState(taskId)) {
                    final Set<TopicPartition> inputPartitions = entry.getValue();
                    assignedTasks.put(taskId, inputPartitions);
                }
            }
            return standbyTaskCreator.createTasks(assignedTasks);
        } else {
            return Collections.emptySet();
        }
    }

    /**
     * @throws TaskMigratedException if the task producer got fenced (EOS only)
     * @throws StreamsException fatal error while creating / initializing the task
     *
     * public for upgrade testing only
     */
    public void handleAssignment(final Map<TaskId, Set<TopicPartition>> activeTasks,
                                 final Map<TaskId, Set<TopicPartition>> standbyTasks) {
        log.info("Handle new assignment with:\n" +
                     "\tNew active tasks: {}\n" +
                     "\tNew standby tasks: {}\n" +
                     "\tExisting active tasks: {}\n" +
                     "\tExisting standby tasks: {}",
                 activeTasks.keySet(), standbyTasks.keySet(), activeTaskIds(), standbyTaskIds());

        topologyMetadata.addSubscribedTopicsFromAssignment(
            activeTasks.values().stream().flatMap(Collection::stream).collect(Collectors.toSet()),
            logPrefix
        );

        // Before create new active task instances, we should keep the previous offset reset events. 
        // Otherwise, some records can be skipped. 
        updatePendingOffsetResets(activeTasks);
        
        final Map<TaskId, Set<TopicPartition>> activeTasksToCreate = new HashMap<>(activeTasks);
        final Map<TaskId, Set<TopicPartition>> standbyTasksToCreate = new HashMap<>(standbyTasks);
        final Map<Task, Set<TopicPartition>> tasksToRecycle = new HashMap<>();
        final Set<Task> tasksToCloseClean = new TreeSet<>(Comparator.comparing(Task::id));

        final Set<TaskId> tasksToLock =
            tasks.allInitializedTaskIds().stream()
                .filter(x -> activeTasksToCreate.containsKey(x) || standbyTasksToCreate.containsKey(x))
                .collect(Collectors.toSet());

        maybeLockTasks(tasksToLock);

        // first put aside those unrecognized tasks because of unknown named-topologies
        tasks.clearPendingTasksToCreate();
        tasks.addPendingActiveTasksToCreate(pendingTasksToCreate(activeTasksToCreate));
        tasks.addPendingStandbyTasksToCreate(pendingTasksToCreate(standbyTasksToCreate));
        
        // first rectify all existing tasks:
        // 1. for tasks that are already owned, just update input partitions / resume and skip re-creating them
        // 2. for tasks that have changed active/standby status, just recycle and skip re-creating them
        // 3. otherwise, close them since they are no longer owned
        final Map<TaskId, RuntimeException> failedTasks = new LinkedHashMap<>();
        handleTasks(
            activeTasksToCreate,
            standbyTasksToCreate,
            tasksToRecycle,
            tasksToCloseClean,
            failedTasks
        );
        failedTasks.putAll(collectExceptionsAndFailedTasksFromStateUpdater());

        final Map<TaskId, RuntimeException> taskCloseExceptions = closeAndRecycleTasks(tasksToRecycle, tasksToCloseClean);

        maybeUnlockTasks(tasksToLock);

        failedTasks.putAll(taskCloseExceptions);
        maybeThrowTaskExceptions(failedTasks);

        createNewTasks(activeTasksToCreate, standbyTasksToCreate);
    }

    // Wrap and throw the exception in the following order
    // if at least one of the exception is a non-streams exception, then wrap and throw since it should be handled by thread's handler
    // if at least one of the exception is a streams exception, then directly throw since it should be handled by thread's handler
    // if at least one of the exception is a task-migrated exception, then directly throw since it indicates all tasks are lost
    // otherwise, all the exceptions are task-corrupted, then merge their tasks and throw a single one
    // TODO: move task-corrupted and task-migrated out of the public errors package since they are internal errors and always be
    //       handled by Streams library itself
    private void maybeThrowTaskExceptions(final Map<TaskId, RuntimeException> taskExceptions) {
        if (!taskExceptions.isEmpty()) {
            log.error("Get exceptions for the following tasks: {}", taskExceptions);

            final Set<TaskId> aggregatedCorruptedTaskIds = new HashSet<>();
            StreamsException lastFatal = null;
            TaskMigratedException lastTaskMigrated = null;
            for (final Map.Entry<TaskId, RuntimeException> entry : taskExceptions.entrySet()) {
                final TaskId taskId = entry.getKey();
                final RuntimeException exception = entry.getValue();

                if (exception instanceof StreamsException) {
                    if (exception instanceof TaskMigratedException) {
                        lastTaskMigrated = (TaskMigratedException) exception;
                    } else if (exception instanceof TaskCorruptedException) {
                        log.warn("Encounter corrupted task {}, will group it with other corrupted tasks " +
                            "and handle together", taskId, exception);
                        aggregatedCorruptedTaskIds.add(taskId);
                    } else {
                        ((StreamsException) exception).setTaskId(taskId);
                        lastFatal = (StreamsException) exception;
                    }
                } else if (exception instanceof KafkaException) {
                    lastFatal = new StreamsException(exception, taskId);
                } else {
                    lastFatal = new StreamsException("Encounter unexpected fatal error for task " + taskId, exception, taskId);
                }
            }

            if (lastFatal != null) {
                throw lastFatal;
            } else if (lastTaskMigrated != null) {
                throw lastTaskMigrated;
            } else {
                throw new TaskCorruptedException(aggregatedCorruptedTaskIds);
            }
        }
    }

    private void createNewTasks(final Map<TaskId, Set<TopicPartition>> activeTasksToCreate,
                                final Map<TaskId, Set<TopicPartition>> standbyTasksToCreate) {
        // A task that failed to initialize is left owned (registered and flagged failed) for the corruption/
        // failed-task path to reconcile, and the rectify pass above skips failed tasks -- so without this guard
        // the assignment would build a second representation here and trip the single-owner invariant in Tasks.
        activeTasksToCreate.keySet().removeIf(tasks::containsInitialized);
        standbyTasksToCreate.keySet().removeIf(tasks::containsInitialized);

        final Collection<StreamTask> newActiveTasks = activeTaskCreator.createTasks(mainConsumer, activeTasksToCreate);
        final Collection<StandbyTask> newStandbyTasks = standbyTaskCreator.createTasks(standbyTasksToCreate);

        tasks.addPendingTasksToInit(newActiveTasks);
        tasks.addPendingTasksToInit(newStandbyTasks);
    }

    private void updateInputPartitionsOfStandbyTaskIfTheyChanged(final Task task,
                                                                 final Set<TopicPartition> inputPartitions) {
        /*
        We should only update input partitions of a standby task if the input partitions really changed. Updating the
        input partitions of tasks also updates the mapping from source nodes to input topics in the processor topology
        within the task. The mapping is updated with the topics from the topology metadata. The topology metadata does
        not prefix intermediate internal topics with the application ID. Thus, if a standby task has input partitions
        from an intermediate internal topic the update of the mapping in the processor topology leads to an invalid
        topology exception during recycling of a standby task to an active task when the input queues are created. This
        is because the input topics in the processor topology and the input partitions of the task do not match because
        the former miss the application ID prefix.
        For standby task that have only input partitions from intermediate internal topics this check avoids the invalid
        topology exception. Unfortunately, a subtopology might have input partitions subscribed to with a regex
        additionally intermediate internal topics which might still lead to an invalid topology exception during recycling
        irrespectively of this check here. Thus, there is still a bug to fix here.
         */
        if (!task.inputPartitions().equals(inputPartitions)) {
            task.updateInputPartitions(inputPartitions, topologyMetadata.nodeToSourceTopics(task.id()));
        }
    }

    private void handleTasks(final Map<TaskId, Set<TopicPartition>> activeTasksToCreate,
                             final Map<TaskId, Set<TopicPartition>> standbyTasksToCreate,
                             final Map<Task, Set<TopicPartition>> tasksToRecycle,
                             final Set<Task> tasksToCloseClean,
                             final Map<TaskId, RuntimeException> failedTasks) {
        handleTasksPendingInitialization();
        handleExistingStateForTasks(activeTasksToCreate, standbyTasksToCreate);
        handleRestoringAndUpdatingTasks(activeTasksToCreate, standbyTasksToCreate, failedTasks);
        handleRunningAndSuspendedTasks(activeTasksToCreate, standbyTasksToCreate, tasksToRecycle, tasksToCloseClean);
    }

    private void handleTasksPendingInitialization() {
        // All tasks pending initialization are not part of the usual bookkeeping

        final Set<Task> tasksToCloseDirty = new TreeSet<>(Comparator.comparing(Task::id));

        for (final Task task : tasks.drainPendingTasksToInit()) {
            closeTaskClean(task, tasksToCloseDirty, new HashMap<>());
        }
        for (final Task task : tasksToCloseDirty) {
            closeTaskDirty(task, false);
        }
    }

    private void handleExistingStateForTasks(final Map<TaskId, Set<TopicPartition>> activeTasksToCreate,
                                             final Map<TaskId, Set<TopicPartition>> standbyTasksToCreate) {
        final Collection<? extends Task> activeTasks = assignActiveTaskFromStartupState(activeTasksToCreate);
        for (final Task activeTask : activeTasks) {
            activeTasksToCreate.remove(activeTask.id());
        }
        final Collection<? extends Task> standbyTasks = assignStartupTasks(standbyTasksToCreate);
        for (final Task standbyTask : standbyTasks) {
            standbyTasksToCreate.remove(standbyTask.id());
        }
        if (!activeTasks.isEmpty()) {
            tasks.addPendingTasksToInit(activeTasks);
        }
        if (!standbyTasks.isEmpty()) {
            tasks.addPendingTasksToInit(standbyTasks);
        }
    }

    private void handleRunningAndSuspendedTasks(final Map<TaskId, Set<TopicPartition>> activeTasksToCreate,
                                                final Map<TaskId, Set<TopicPartition>> standbyTasksToCreate,
                                                final Map<Task, Set<TopicPartition>> tasksToRecycle,
                                                final Set<Task> tasksToCloseClean) {
        for (final Task task : tasks.allNonFailedInitializedTasks()) {
            if (!task.isActive()) {
                throw new IllegalStateException("Standby tasks should only be managed by the state updater, " +
                    "but standby task " + task.id() + " is managed by the stream thread");
            }
            final TaskId taskId = task.id();
            if (activeTasksToCreate.containsKey(taskId)) {
                handleReassignedActiveTask((StreamTask) task, activeTasksToCreate.get(taskId));
                activeTasksToCreate.remove(taskId);
            } else if (standbyTasksToCreate.containsKey(taskId)) {
                tasksToRecycle.put(task, standbyTasksToCreate.get(taskId));
                standbyTasksToCreate.remove(taskId);
            } else {
                tasksToCloseClean.add(task);
            }
        }
    }

    private void handleReassignedActiveTask(final StreamTask task,
                                            final Set<TopicPartition> inputPartitions) {
        if (tasks.updateActiveTaskInputPartitions(task, inputPartitions)) {
            task.updateInputPartitions(inputPartitions, topologyMetadata.nodeToSourceTopics(task.id()));
        }
        if (task.state() == State.SUSPENDED) {
            tasks.removeTask(task);
            task.resume();
            stateUpdater.add(task);
        }
    }

    private void handleRestoringAndUpdatingTasks(final Map<TaskId, Set<TopicPartition>> activeTasksToCreate,
                                                 final Map<TaskId, Set<TopicPartition>> standbyTasksToCreate,
                                                 final Map<TaskId, RuntimeException> failedTasks) {
        final Map<Task, Set<TopicPartition>> tasksToRecycleFromStateUpdater = new HashMap<>();
        final Set<Task> tasksToCloseCleanFromStateUpdater = new TreeSet<>(Comparator.comparing(Task::id));
        final Set<Task> tasksToCloseDirtyFromStateUpdater = new TreeSet<>(Comparator.comparing(Task::id));
        handleTasksInStateUpdater(
            activeTasksToCreate,
            standbyTasksToCreate,
            tasksToRecycleFromStateUpdater,
            tasksToCloseCleanFromStateUpdater,
            tasksToCloseDirtyFromStateUpdater,
            failedTasks
        );
        tasksToRecycleFromStateUpdater.forEach((task, inputPartitions) ->
            recycleTaskFromStateUpdater(
                task,
                inputPartitions,
                tasksToCloseDirtyFromStateUpdater,
                failedTasks
            )
        );
        tasksToCloseCleanFromStateUpdater.forEach(task ->
            closeTaskClean(task, tasksToCloseDirtyFromStateUpdater, failedTasks)
        );
        tasksToCloseDirtyFromStateUpdater.forEach(task ->
            closeTaskDirty(task, false)
        );
    }

    private void handleTasksInStateUpdater(final Map<TaskId, Set<TopicPartition>> activeTasksToCreate,
                                           final Map<TaskId, Set<TopicPartition>> standbyTasksToCreate,
                                           final Map<Task, Set<TopicPartition>> tasksToRecycle,
                                           final Set<Task> tasksToCloseCleanFromStateUpdater,
                                           final Set<Task> tasksToCloseDirtyFromStateUpdater,
                                           final Map<TaskId, RuntimeException> failedTasks) {
        final Map<TaskId, Set<TopicPartition>> newInputPartitions = new HashMap<>();
        final Map<TaskId, Set<TopicPartition>> standbyInputPartitions = new HashMap<>();
        final Map<TaskId, Set<TopicPartition>> activeInputPartitions = new HashMap<>();
        final Map<TaskId, CompletableFuture<StateUpdater.RemovedTaskResult>> futuresForUpdatingInputPartitions = new LinkedHashMap<>();
        final Map<TaskId, CompletableFuture<StateUpdater.RemovedTaskResult>> futuresForActiveTasksToRecycle = new LinkedHashMap<>();
        final Map<TaskId, CompletableFuture<StateUpdater.RemovedTaskResult>> futuresForStandbyTasksToRecycle = new LinkedHashMap<>();
        final Map<TaskId, CompletableFuture<StateUpdater.RemovedTaskResult>> futuresForTasksToClose = new LinkedHashMap<>();
        for (final Task task : stateUpdater.tasks()) {
            final TaskId taskId = task.id();
            if (activeTasksToCreate.containsKey(taskId)) {
                if (task.isActive()) {
                    if (!task.inputPartitions().equals(activeTasksToCreate.get(taskId))) {
                        final CompletableFuture<StateUpdater.RemovedTaskResult> future =
                            stateUpdater.remove(taskId, StandbyUpdateListener.SuspendReason.MIGRATED);
                        futuresForUpdatingInputPartitions.put(taskId, future);
                        newInputPartitions.put(taskId, activeTasksToCreate.get(taskId));
                    }
                } else {
                    final CompletableFuture<StateUpdater.RemovedTaskResult> future =
                        stateUpdater.remove(taskId, StandbyUpdateListener.SuspendReason.PROMOTED);
                    futuresForStandbyTasksToRecycle.put(taskId, future);
                    activeInputPartitions.put(taskId, activeTasksToCreate.get(taskId));
                }
                activeTasksToCreate.remove(taskId);
            } else if (standbyTasksToCreate.containsKey(taskId)) {
                if (task.isActive()) {
                    final CompletableFuture<StateUpdater.RemovedTaskResult> future =
                        stateUpdater.remove(taskId, StandbyUpdateListener.SuspendReason.MIGRATED);
                    futuresForActiveTasksToRecycle.put(taskId, future);
                    standbyInputPartitions.put(taskId, standbyTasksToCreate.get(taskId));
                }
                standbyTasksToCreate.remove(taskId);
            } else {
                final CompletableFuture<StateUpdater.RemovedTaskResult> future =
                    stateUpdater.remove(taskId, StandbyUpdateListener.SuspendReason.MIGRATED);
                futuresForTasksToClose.put(taskId, future);
            }
        }
        updateInputPartitions(futuresForUpdatingInputPartitions, newInputPartitions, failedTasks);
        addToActiveTasksToRecycle(futuresForActiveTasksToRecycle, standbyInputPartitions, tasksToRecycle, failedTasks);
        addToStandbyTasksToRecycle(futuresForStandbyTasksToRecycle, activeInputPartitions, tasksToRecycle, failedTasks);
        addToTasksToClose(futuresForTasksToClose, tasksToCloseCleanFromStateUpdater, tasksToCloseDirtyFromStateUpdater, false);
    }

    private void updateInputPartitions(final Map<TaskId, CompletableFuture<StateUpdater.RemovedTaskResult>> futures,
                                       final Map<TaskId, Set<TopicPartition>> newInputPartitions,
                                       final Map<TaskId, RuntimeException> failedTasks) {
        getNonFailedTasks(futures, failedTasks).forEach(task -> {
            task.updateInputPartitions(
                newInputPartitions.get(task.id()),
                topologyMetadata.nodeToSourceTopics(task.id())
            );
            stateUpdater.add(task);
        });
    }

    private void addToActiveTasksToRecycle(final Map<TaskId, CompletableFuture<StateUpdater.RemovedTaskResult>> futures,
                                           final Map<TaskId, Set<TopicPartition>> standbyInputPartitions,
                                           final Map<Task, Set<TopicPartition>> tasksToRecycle,
                                           final Map<TaskId, RuntimeException> failedTasks) {
        getNonFailedTasks(futures, failedTasks).forEach(task -> tasksToRecycle.put(task, standbyInputPartitions.get(task.id())));
    }

    private void addToStandbyTasksToRecycle(final Map<TaskId, CompletableFuture<StateUpdater.RemovedTaskResult>> futures,
                                            final Map<TaskId, Set<TopicPartition>> activeInputPartitions,
                                            final Map<Task, Set<TopicPartition>> tasksToRecycle,
                                            final Map<TaskId, RuntimeException> failedTasks) {
        getNonFailedTasks(futures, failedTasks).forEach(task -> tasksToRecycle.put(task, activeInputPartitions.get(task.id())));
    }

    private Stream<Task> getNonFailedTasks(final Map<TaskId, CompletableFuture<StateUpdater.RemovedTaskResult>> futures,
                                           final Map<TaskId, RuntimeException> failedTasks) {
        return futures.entrySet().stream()
            .map(entry -> waitForFuture(entry.getKey(), entry.getValue(), false))
            .filter(Objects::nonNull)
            .map(removedTaskResult -> checkIfTaskFailed(removedTaskResult, failedTasks))
            .filter(Objects::nonNull);
    }


    private void addToTasksToClose(final Map<TaskId, CompletableFuture<StateUpdater.RemovedTaskResult>> futures,
                                   final Set<Task> tasksToCloseCleanFromStateUpdater,
                                   final Set<Task> tasksToCloseDirtyFromStateUpdater,
                                   final boolean interruptExpected) {
        futures.entrySet().stream()
            .map(entry -> waitForFuture(entry.getKey(), entry.getValue(), interruptExpected))
            .filter(Objects::nonNull)
            .forEach(removedTaskResult -> {
                if (removedTaskResult.exception().isPresent()) {
                    tasksToCloseDirtyFromStateUpdater.add(removedTaskResult.task());
                } else {
                    tasksToCloseCleanFromStateUpdater.add(removedTaskResult.task());
                }
            });
    }

    private Task checkIfTaskFailed(final StateUpdater.RemovedTaskResult removedTaskResult,
                                   final Map<TaskId, RuntimeException> failedTasks) {
        final Task task = removedTaskResult.task();
        if (removedTaskResult.exception().isPresent()) {
            failedTasks.put(task.id(), removedTaskResult.exception().get());
            tasks.addFailedTask(task);
            return null;
        }
        return task;
    }

    /**
     * Waits for the removal of a task from the state updater.
     *
     * @param interruptExpected whether the caller handles an interrupt of the wait. If {@code false}, an
     *                          interrupt is logged as an error that indicates a bug.
     * @return the removal result, or {@code null} if the removal failed and the task was added to the
     *         failed tasks of the state updater
     * @throws IllegalStateException with an {@link InterruptedException} as cause if the wait is interrupted;
     *                               the interrupt status is restored before throwing
     */
    private StateUpdater.RemovedTaskResult waitForFuture(final TaskId taskId,
                                                         final CompletableFuture<StateUpdater.RemovedTaskResult> future,
                                                         final boolean interruptExpected) {
        try {
            long minutesWaited = 0L;
            while (true) {
                try {
                    final StateUpdater.RemovedTaskResult removedTaskResult =
                        future.get(REMOVAL_LOG_INTERVAL_MINUTES, TimeUnit.MINUTES);
                    if (removedTaskResult == null) {
                        throw new IllegalStateException("Task " + taskId + " was not found in the state updater. "
                            + BUG_ERROR_MESSAGE);
                    }
                    return removedTaskResult;
                } catch (final java.util.concurrent.TimeoutException retryTimeout) {
                    minutesWaited += REMOVAL_LOG_INTERVAL_MINUTES;
                    log.warn("Waiting for the removal of task {} from the state updater for {} minute(s).", taskId, minutesWaited);
                }
            }
        } catch (final ExecutionException executionException) {
            log.warn("An exception happened when removing task {} from the state updater. The task was added to the " +
                    "failed task in the state updater: ",
                taskId, executionException);
            return null;
        } catch (final InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            if (interruptExpected) {
                throw new IllegalStateException("Interrupted while waiting for the removal of task " + taskId
                    + " from the state updater.", interrupted);
            }
            log.error(INTERRUPTED_ERROR_MESSAGE, interrupted);
            throw new IllegalStateException(INTERRUPTED_ERROR_MESSAGE, interrupted);
        }
    }

    private Map<TaskId, Set<TopicPartition>> pendingTasksToCreate(final Map<TaskId, Set<TopicPartition>> tasksToCreate) {
        final Map<TaskId, Set<TopicPartition>> pendingTasks = new HashMap<>();
        final Iterator<Map.Entry<TaskId, Set<TopicPartition>>> iter = tasksToCreate.entrySet().iterator();
        while (iter.hasNext()) {
            final Map.Entry<TaskId, Set<TopicPartition>> entry = iter.next();
            final TaskId taskId = entry.getKey();
            final boolean taskIsOwned = tasks.allInitializedTaskIds().contains(taskId)
                || (stateUpdater.tasks().stream().anyMatch(task -> task.id().equals(taskId)));
            if (taskId.topologyName() != null && !taskIsOwned && !topologyMetadata.namedTopologiesView().contains(taskId.topologyName())) {
                log.info("Cannot create the assigned task {} since it's topology name cannot be recognized, will put it " +
                        "aside as pending for now and create later when topology metadata gets refreshed", taskId);
                pendingTasks.put(taskId, entry.getValue());
                iter.remove();
            }
        }
        return pendingTasks;
    }

    private Map<TaskId, RuntimeException> closeAndRecycleTasks(final Map<Task, Set<TopicPartition>> tasksToRecycle,
                                                               final Set<Task> tasksToCloseClean) {
        final Map<TaskId, RuntimeException> taskCloseExceptions = new LinkedHashMap<>();
        final Set<Task> tasksToCloseDirty = new TreeSet<>(Comparator.comparing(Task::id));

        // for all tasks to close or recycle, we should first write a checkpoint as in post-commit
        final List<Task> tasksToCheckpoint = new ArrayList<>(tasksToCloseClean);
        tasksToCheckpoint.addAll(tasksToRecycle.keySet());
        for (final Task task : tasksToCheckpoint) {
            try {
                // Note that we are not actually committing here but just check if we need to write checkpoint file:
                // 1) for active tasks prepareCommit should return empty if it has committed during suspension successfully,
                //    and their changelog positions should not change at all postCommit would not write the checkpoint again.
                // 2) for standby tasks prepareCommit should always return empty, and then in postCommit we would probably
                //    write the checkpoint file.
                final Map<TopicPartition, OffsetAndMetadata> offsets = task.prepareCommit(true);
                if (!offsets.isEmpty()) {
                    log.error("Task {} should have been committed when it was suspended, but it reports non-empty " +
                                    "offsets {} to commit; this means it failed during last commit and hence should be closed dirty",
                            task.id(), offsets);

                    tasksToCloseDirty.add(task);
                } else if (!task.isActive()) {
                    // For standby tasks, always try to first suspend before committing (checkpointing) it;
                    // Since standby tasks do not actually need to commit offsets but only need to
                    // flush / checkpoint state stores, so we only need to call postCommit here.
                    task.suspend();

                    task.postCommit(true);
                }
            } catch (final RuntimeException e) {
                final String uncleanMessage = String.format(
                        "Failed to checkpoint task %s. Attempting to close remaining tasks before re-throwing:",
                        task.id());
                log.error(uncleanMessage, e);
                taskCloseExceptions.putIfAbsent(task.id(), e);
                // We've already recorded the exception (which is the point of clean).
                // Now, we should go ahead and complete the close because a half-closed task is no good to anyone.
                tasksToCloseDirty.add(task);
            }
        }

        tasksToCloseClean.removeAll(tasksToCloseDirty);
        for (final Task task : tasksToCloseClean) {
            try {
                closeTaskClean(task);
            } catch (final RuntimeException closeTaskException) {
                final String uncleanMessage = String.format(
                    "Failed to close task %s cleanly. Attempting to close remaining tasks before re-throwing:",
                    task.id());
                log.error(uncleanMessage, closeTaskException);

                if (task.state() != State.CLOSED) {
                    tasksToCloseDirty.add(task);
                }

                taskCloseExceptions.putIfAbsent(task.id(), closeTaskException);
            }
        }

        tasksToRecycle.keySet().removeAll(tasksToCloseDirty);
        for (final Map.Entry<Task, Set<TopicPartition>> entry : tasksToRecycle.entrySet()) {
            final Task oldTask = entry.getKey();
            final Set<TopicPartition> inputPartitions = entry.getValue();
            try {
                if (oldTask.isActive()) {
                    final StandbyTask standbyTask = convertActiveToStandby((StreamTask) oldTask, inputPartitions);
                    tasks.removeTask(oldTask);
                    tasks.addPendingTasksToInit(Collections.singleton(standbyTask));
                } else {
                    final StreamTask activeTask = convertStandbyToActive((StandbyTask) oldTask, inputPartitions);
                    tasks.replaceStandbyWithActive(activeTask);
                }
            } catch (final RuntimeException e) {
                final String uncleanMessage = String.format("Failed to recycle task %s cleanly. " +
                    "Attempting to close remaining tasks before re-throwing:", oldTask.id());
                log.error(uncleanMessage, e);
                taskCloseExceptions.putIfAbsent(oldTask.id(), e);
                tasksToCloseDirty.add(oldTask);
            }
        }

        // for tasks that cannot be cleanly closed or recycled, close them dirty
        for (final Task task : tasksToCloseDirty) {
            closeTaskDirty(task, true);
        }

        return taskCloseExceptions;
    }

    private StandbyTask convertActiveToStandby(final StreamTask activeTask, final Set<TopicPartition> partitions) {
        return standbyTaskCreator.createStandbyTaskFromActive(activeTask, partitions);
    }

    private StreamTask convertStandbyToActive(final StandbyTask standbyTask, final Set<TopicPartition> partitions) {
        return activeTaskCreator.createActiveTaskFromStandby(standbyTask, partitions, mainConsumer);
    }

    public boolean checkStateUpdater(final long now,
                                     final java.util.function.Consumer<Set<TopicPartition>> offsetResetter) {
        maybeThrowFatalExceptionFromStateUpdater();
        addTasksToStateUpdater();
        if (stateUpdater.hasExceptionsAndFailedTasks()) {
            handleExceptionsFromStateUpdater();
        }
        if (stateUpdater.restoresActiveTasks()) {
            handleRestoredTasksFromStateUpdater(now, offsetResetter);
        }
        return !stateUpdater.restoresActiveTasks()
            && !tasks.hasPendingTasksToInit();
    }

    private void recycleTaskFromStateUpdater(final Task task,
                                             final Set<TopicPartition> inputPartitions,
                                             final Set<Task> tasksToCloseDirty,
                                             final Map<TaskId, RuntimeException> taskExceptions) {
        Task newTask = null;
        try {
            task.suspend();
            newTask = task.isActive() ?
                convertActiveToStandby((StreamTask) task, inputPartitions) :
                convertStandbyToActive((StandbyTask) task, inputPartitions);
            tasks.addPendingTasksToInit(Collections.singleton(newTask));
        } catch (final RuntimeException e) {
            final TaskId taskId = task.id();
            final String uncleanMessage = String.format("Failed to recycle task %s cleanly. " +
                "Attempting to close remaining tasks before re-throwing:", taskId);
            log.error(uncleanMessage, e);

            if (task.state() != State.CLOSED) {
                tasksToCloseDirty.add(task);
            }
            if (newTask != null && newTask.state() != State.CLOSED) {
                tasksToCloseDirty.add(newTask);
            }

            taskExceptions.putIfAbsent(taskId, e);
        }
    }

    private void closeTaskClean(final Task task,
                                final Set<Task> tasksToCloseDirty,
                                final Map<TaskId, RuntimeException> taskExceptions) {
        try {
            task.suspend();
            task.closeClean();
        } catch (final RuntimeException e) {
            final String uncleanMessage = String.format("Failed to close task %s cleanly. " +
                "Attempting to close remaining tasks before re-throwing:", task.id());
            log.error(uncleanMessage, e);

            if (task.state() != State.CLOSED) {
                tasksToCloseDirty.add(task);
            }

            taskExceptions.putIfAbsent(task.id(), e);
        }
    }

    /**
     * @throws StreamsException if fetching committed offsets timed out often enough to exceed task timeout
     */
    private void transitRestoredTaskToRunning(final StreamTask task,
                                              final long now,
                                              final java.util.function.Consumer<Set<TopicPartition>> offsetResetter) throws StreamsException {
        try {
            task.completeRestoration(offsetResetter);
            tasks.addActiveTask(task);
            mainConsumer.resume(task.inputPartitions());
            task.clearTaskTimeout();
        } catch (final TimeoutException timeoutException) {
            task.maybeInitTaskTimeoutOrThrow(now, timeoutException);
            stateUpdater.add(task);
            log.debug(
                String.format(
                    "Could not complete restoration for %s due to the following exception; adding the task " +
                        "back to the state updater and will retry",
                    task.id()),
                timeoutException
            );
        }
    }

    private void addTasksToStateUpdater() {
        final Map<TaskId, RuntimeException> taskExceptions = new LinkedHashMap<>();
        boolean addedTask = false;
        for (final Task task : tasks.drainPendingTasksToInit()) {
            try {
                addedTask |= addTaskToStateUpdater(task);
            } catch (final RuntimeException e) {
                // need to add task back to the bookkeeping to be handled by the stream thread
                tasks.addFailedTask(task);
                taskExceptions.put(task.id(), e);
            }
        }

        // The stream thread's snapshot still holds the offset sums of the added tasks from the state directory. The
        // state updater can restore these tasks and drop them from its own snapshot before the stream thread's next
        // iteration, so the heartbeat would pair a stale offset sum with no end-offset sum.
        if (addedTask) {
            maybeUpdateTaskOffsetSumSnapshot();
        }

        maybeThrowTaskExceptions(taskExceptions);
    }

    /**
     * @return {@code true} if the task was added to the state updater, {@code false} if it was put back into the
     *         pending tasks to init
     */
    private boolean addTaskToStateUpdater(final Task task) {
        final long nowMs = time.milliseconds();
        try {
            if (canTryInitializeTask(task.id(), nowMs)) {
                final Set<TopicPartition> resets = pendingOffsetsResets.get(task.id());
                if (resets != null) {
                    log.info("Task {} was replaced. The new instance inherited pending offset resets for partitions {}", task.id(), resets);
                    task.addPartitionsForOffsetReset(resets);
                    pendingOffsetsResets.remove(task.id());
                }

                task.initializeIfNeeded();
                task.clearTaskTimeout();
                taskIdToBackoffRecord.remove(task.id());
                stateUpdater.add(task);
                return true;
            } else {
                log.trace("Task {} is still not allowed to retry acquiring the state directory lock", task.id());
                tasks.addPendingTasksToInit(Collections.singleton(task));
            }
        } catch (final LockException lockException) {
            // The state directory may still be locked by another thread, when the rebalance just happened.
            // Retry in the next iteration.
            log.info("Encountered lock exception. Reattempting locking the state in the next iteration. Error message was: {}",
                     lockException.getMessage());
            tasks.addPendingTasksToInit(Collections.singleton(task));
            updateOrCreateBackoffRecord(task.id(), nowMs);
        } catch (final TimeoutException timeoutException) {
            // A timeout can occur either during producer initialization OR while fetching committed offsets.
            // Retry in the next iteration.
            task.maybeInitTaskTimeoutOrThrow(nowMs, timeoutException);
            tasks.addPendingTasksToInit(Collections.singleton(task));
            updateOrCreateBackoffRecord(task.id(), nowMs);
            log.info("Encountered timeout exception. Reattempting initialization in the next iteration. Error message was: {}",
                     timeoutException.getMessage());
        }
        return false;
    }

    private void maybeThrowFatalExceptionFromStateUpdater() {
        final Optional<RuntimeException> fatalException = stateUpdater.fatalException();
        if (fatalException.isPresent()) {
            throw new StreamsException("The state updater died and cannot update tasks anymore.", fatalException.get());
        }
    }

    public void handleExceptionsFromStateUpdater() {
        final Map<TaskId, RuntimeException> taskExceptions = collectExceptionsAndFailedTasksFromStateUpdater();
        maybeThrowTaskExceptions(taskExceptions);
    }

    public Map<TaskId, RuntimeException> collectExceptionsAndFailedTasksFromStateUpdater() {
        final Map<TaskId, RuntimeException> taskExceptions = new LinkedHashMap<>();

        for (final StateUpdater.ExceptionAndTask exceptionAndTask : stateUpdater.drainExceptionsAndFailedTasks()) {
            final RuntimeException exception = exceptionAndTask.exception();
            final Task failedTask = exceptionAndTask.task();
            // need to add task back to the bookkeeping to be handled by the stream thread
            tasks.addFailedTask(failedTask);
            taskExceptions.put(failedTask.id(), exception);
        }

        return taskExceptions;
    }

    private void handleRestoredTasksFromStateUpdater(final long now,
                                                     final java.util.function.Consumer<Set<TopicPartition>> offsetResetter) {
        final Duration timeout = Duration.ZERO;
        // Create a mutable copy to support iterator.remove()
        final Set<StreamTask> restoredTasks = new LinkedHashSet<>(stateUpdater.drainRestoredActiveTasks(timeout));
        final Iterator<StreamTask> iterator = restoredTasks.iterator();

        try {
            while (iterator.hasNext()) {
                final StreamTask task = iterator.next();
                transitRestoredTaskToRunning(task, now, offsetResetter);
                iterator.remove(); // Remove successfully transitioned tasks
            }
        } finally {
            // Add back any tasks that we drained but didn't successfully transition
            // from the state updater, so that they are closed during shutdown.
            for (final Task task : restoredTasks) {
                stateUpdater.add(task);
            }
        }
    }

    /**
     * Handle the revoked partitions and prepare for closing the associated tasks in {@link #handleAssignment(Map, Map)}
     * We should commit the revoking tasks first before suspending them as we will not officially own them anymore when
     * {@link #handleAssignment(Map, Map)} is called. Note that only active task partitions are passed in from the
     * rebalance listener, so we only need to consider/commit active tasks here
     *
     * If eos-v2 is used, we must commit ALL tasks. Otherwise, we can just commit those (active) tasks which are revoked
     *
     * @throws TaskMigratedException if the task producer got fenced (EOS only)
     */
    void handleRevocation(final Collection<TopicPartition> revokedPartitions) {
        final Set<TopicPartition> remainingRevokedPartitions = new HashSet<>(revokedPartitions);

        final Set<StreamTask> revokedActiveTasks = new TreeSet<>(Comparator.comparing(Task::id));
        final Set<StreamTask> commitNeededActiveTasks = new TreeSet<>(Comparator.comparing(Task::id));
        final Map<Task, Map<TopicPartition, OffsetAndMetadata>> consumedOffsetsPerTask = new HashMap<>();
        final AtomicReference<RuntimeException> firstException = new AtomicReference<>(null);

        final Set<TaskId> lockedTaskIds = activeRunningTaskIterable().stream().map(Task::id).collect(Collectors.toSet());
        maybeLockTasks(lockedTaskIds);

        // After locking, everything must be inside try-finally to guarantee suspend and unlock.
        final Set<Task> dirtyTasks = new TreeSet<>(Comparator.comparing(Task::id));
        final Set<Task> tasksToSkipPostCommit = new TreeSet<>(Comparator.comparing(Task::id));
        boolean revokedTasksNeedCommit = false;
        boolean prepareCommitSucceeded = false;
        try {
            for (final StreamTask task : activeRunningTaskIterable()) {
                if (remainingRevokedPartitions.containsAll(task.inputPartitions())) {
                    // when the task input partitions are included in the revoked list,
                    // this is an active task and should be revoked

                    revokedActiveTasks.add(task);
                    remainingRevokedPartitions.removeAll(task.inputPartitions());

                    revokedTasksNeedCommit |= task.commitNeeded();
                } else if (task.commitNeeded()) {
                    commitNeededActiveTasks.add(task);
                }
            }

            revokeTasksInStateUpdater(remainingRevokedPartitions);

            if (!remainingRevokedPartitions.isEmpty()) {
                log.debug("The following revoked partitions {} are missing from the current task partitions. It could "
                              + "potentially be due to race condition of consumer detecting the heartbeat failure, or the tasks " +
                             "have been cleaned up by the handleAssignment callback.", remainingRevokedPartitions);
            }

            if (revokedTasksNeedCommit) {
                try {
                    prepareCommitAndAddOffsetsToMap(revokedActiveTasks, consumedOffsetsPerTask);
                    // if we need to commit any revoking task then we just commit all of those needed committing together
                    prepareCommitAndAddOffsetsToMap(commitNeededActiveTasks, consumedOffsetsPerTask);
                    prepareCommitSucceeded = true;
                } catch (final RuntimeException e) {
                    log.error("Exception caught while preparing to commit revoked tasks {} and commit-needed tasks {}", revokedActiveTasks, commitNeededActiveTasks, e);
                    maybeSetFirstException(false, e, firstException);
                    tasksToSkipPostCommit.addAll(revokedActiveTasks);
                    tasksToSkipPostCommit.addAll(commitNeededActiveTasks);
                }
            }

            try {
                if (revokedTasksNeedCommit && prepareCommitSucceeded) {
                    // in handleRevocation we must call commitOffsetsOrTransaction() directly rather than
                    // commitAndFillInConsumedOffsetsAndMetadataPerTaskMap() to make sure we don't skip the
                    // offset commit because we are in a rebalance
                    taskExecutor.commitOffsetsOrTransaction(consumedOffsetsPerTask);
                }
            } catch (final TaskCorruptedException e) {
                log.warn("Some tasks were corrupted when trying to commit offsets, these will be cleaned and revived: {}",
                         e.corruptedTasks());

                // If we hit a TaskCorruptedException it must be EOS, just handle the cleanup for those corrupted tasks right here
                dirtyTasks.addAll(tasks.initializedTasks(e.corruptedTasks()));
                closeDirtyAndRevive(dirtyTasks, true);
            } catch (final TimeoutException e) {
                log.warn("Timed out while trying to commit all tasks during revocation, these will be cleaned and revived");

                // If we hit a TimeoutException it must be ALOS, just close dirty and revive without wiping the state
                dirtyTasks.addAll(consumedOffsetsPerTask.keySet());
                closeDirtyAndRevive(dirtyTasks, false);
            } catch (final RuntimeException e) {
                log.error("Exception caught while committing those revoked tasks {}", revokedActiveTasks, e);
                maybeSetFirstException(false, e, firstException);
                dirtyTasks.addAll(consumedOffsetsPerTask.keySet());
            }

            // we enforce checkpointing upon suspending a task: if it is resumed later we just proceed normally, if it is
            // going to be closed we would checkpoint by then
            for (final Task task : revokedActiveTasks) {
                if (!dirtyTasks.contains(task) && !tasksToSkipPostCommit.contains(task)) {
                    try {
                        task.postCommit(true);
                    } catch (final RuntimeException e) {
                        log.error("Exception caught while post-committing task {}", task.id(), e);
                        maybeSetFirstException(false, maybeWrapTaskException(e, task.id()), firstException);
                    }
                }
            }

            if (revokedTasksNeedCommit) {
                for (final Task task : commitNeededActiveTasks) {
                    if (!dirtyTasks.contains(task) && !tasksToSkipPostCommit.contains(task)) {
                        try {
                            // for non-revoking active tasks, we should not enforce checkpoint
                            // since if it is EOS enabled, no checkpoint should be written while
                            // the task is in RUNNING state
                            task.postCommit(false);
                        } catch (final RuntimeException e) {
                            log.error("Exception caught while post-committing task {}", task.id(), e);
                            maybeSetFirstException(false, maybeWrapTaskException(e, task.id()), firstException);
                        }
                    }
                }
            }
        } finally {
            for (final Task task : revokedActiveTasks) {
                try {
                    task.suspend();
                } catch (final RuntimeException e) {
                    log.error("Caught the following exception while trying to suspend revoked task {}", task.id(), e);
                    maybeSetFirstException(false, maybeWrapTaskException(e, task.id()), firstException);
                }
            }

            try {
                maybeUnlockTasks(lockedTaskIds);
            } catch (final RuntimeException e) {
                log.error("Exception caught while unlocking tasks {}", lockedTaskIds, e);
                maybeSetFirstException(false, e, firstException);
            }
        }

        if (firstException.get() != null) {
            throw firstException.get();
        }
    }

    private void revokeTasksInStateUpdater(final Set<TopicPartition> remainingRevokedPartitions) {
        final Map<TaskId, CompletableFuture<StateUpdater.RemovedTaskResult>> futures = new LinkedHashMap<>();
        final Map<TaskId, RuntimeException> failedTasksFromStateUpdater = new HashMap<>();
        for (final Task restoringTask : stateUpdater.tasks()) {
            if (restoringTask.isActive()) {
                if (remainingRevokedPartitions.containsAll(restoringTask.inputPartitions())) {
                    futures.put(restoringTask.id(), stateUpdater.remove(restoringTask.id(), StandbyUpdateListener.SuspendReason.MIGRATED));
                    remainingRevokedPartitions.removeAll(restoringTask.inputPartitions());
                }
            }
        }
        getNonFailedTasks(futures, failedTasksFromStateUpdater).forEach(task -> {
            task.suspend();
            tasks.addActiveTask((StreamTask) task);
        });

        maybeThrowTaskExceptions(failedTasksFromStateUpdater);
    }

    private void prepareCommitAndAddOffsetsToMap(final Set<StreamTask> tasksToPrepare,
                                                 final Map<Task, Map<TopicPartition, OffsetAndMetadata>> consumedOffsetsPerTask) {
        for (final StreamTask task : tasksToPrepare) {
            try {
                final Map<TopicPartition, OffsetAndMetadata> committableOffsets = task.prepareCommit(true);
                if (!committableOffsets.isEmpty()) {
                    consumedOffsetsPerTask.put(task, committableOffsets);
                }
            } catch (final StreamsException e) {
                e.setTaskId(task.id());
                throw e;
            } catch (final Exception e) {
                throw new StreamsException(e, task.id());
            }
        }
    }

    /**
     * Closes active tasks as zombies, as these partitions have been lost and are no longer owned.
     * NOTE this method assumes that when it is called, EVERY task/partition has been lost and must
     * be closed as a zombie.
     *
     * @throws TaskMigratedException if the task producer got fenced (EOS only)
     */
    void handleLostAll() {
        log.debug("Closing lost active tasks as zombies.");

        pendingOffsetsResets.clear();
        closeRunningTasksDirty();
        removeLostActiveTasksFromStateUpdaterAndPendingTasksToInit();

        if (processingMode == EXACTLY_ONCE_V2) {
            activeTaskCreator.reInitializeProducer();
        }
    }

    private void closeRunningTasksDirty() {
        final Set<Task> allTask = tasks.allInitializedTasks();
        final Set<TaskId> allTaskIds = tasks.allInitializedTaskIds();
        maybeLockTasks(allTaskIds);
        for (final Task task : allTask) {
            // Even though we've apparently dropped out of the group, we can continue safely to maintain our
            // standby tasks while we rejoin.
            if (task.isActive()) {
                closeTaskDirty(task, true);
            }
        }
        maybeUnlockTasks(allTaskIds);
    }

    private void removeLostActiveTasksFromStateUpdaterAndPendingTasksToInit() {
        final Map<TaskId, CompletableFuture<StateUpdater.RemovedTaskResult>> futures = new LinkedHashMap<>();
        final Set<Task> tasksToCloseClean = new TreeSet<>(Comparator.comparing(Task::id));
        tasksToCloseClean.addAll(tasks.drainPendingActiveTasksToInit());
        final Set<Task> tasksToCloseDirty = new TreeSet<>(Comparator.comparing(Task::id));
        for (final Task restoringTask : stateUpdater.tasks()) {
            if (restoringTask.isActive()) {
                futures.put(restoringTask.id(), stateUpdater.remove(restoringTask.id(), StandbyUpdateListener.SuspendReason.MIGRATED));
            }
        }

        addToTasksToClose(futures, tasksToCloseClean, tasksToCloseDirty, false);
        for (final Task task : tasksToCloseClean) {
            closeTaskClean(task, tasksToCloseDirty, new HashMap<>());
        }
        for (final Task task : tasksToCloseDirty) {
            closeTaskDirty(task, false);
        }
    }

    public void signalResume() {
        stateUpdater.signalResume();
        if (schedulingTaskManager != null) {
            schedulingTaskManager.signalTaskExecutors();
        }
    }

    /**
     * Returns the per-task changelog offset-sum and end-offset-sum snapshot for the streams-protocol rebalance: the
     * state updater's {@link StateUpdater#taskOffsetSumsSnapshot()}, with the offset sums of
     * {@link #maybeUpdateTaskOffsetSumSnapshot()} added. Safe to invoke from any thread.
     */
    public StreamsRebalanceData.TaskOffsetSums taskOffsetSumsSnapshot() {
        final StreamsRebalanceData.TaskOffsetSums stateUpdaterSnapshot = stateUpdater.taskOffsetSumsSnapshot();
        final Map<StreamsRebalanceData.TaskId, Long> streamThreadOffsetSums = taskOffsetSumSnapshot.get();
        if (streamThreadOffsetSums.isEmpty()) {
            return stateUpdaterSnapshot;
        }
        final Map<StreamsRebalanceData.TaskId, Long> stateUpdaterOffsetSums = stateUpdaterSnapshot.taskOffsetSum();
        final Map<StreamsRebalanceData.TaskId, Long> offsetSums;
        if (stateUpdaterOffsetSums.isEmpty()) {
            offsetSums = streamThreadOffsetSums;
        } else {
            offsetSums = new HashMap<>(streamThreadOffsetSums);
            offsetSums.putAll(stateUpdaterOffsetSums);
        }
        return new StreamsRebalanceData.TaskOffsetSums(offsetSums, stateUpdaterSnapshot.taskEndOffsetSum());
    }

    /**
     * Recomputes the offset-sum snapshot reported to the streams-group coordinator. The {@link StateDirectory} sums
     * cover every task with state on disk, including tasks owned by a sibling stream thread and dormant ones.
     * We include these, because we could take over such a task re-using the local state on disk.
     * Running-active tasks are excluded: their assignment is not offset-driven and they are caught up by definition.
     * Tasks the state updater holds are excluded too: {@link #taskOffsetSumsSnapshot()} takes their offset sums from
     * the state updater's snapshot, which also holds their end-offset sums, while this snapshot is only as recent as
     * the last iteration of the stream thread.
     * For all other assigned tasks this thread owns, we overwrite the (potentially stale) offset-sum from the
     * state directory with the latest changelog offset information. This step also adds offset-sums for in-memory
     * state stores.
     *
     * <p>No-op under the classic protocol, which reports offset sums through {@link #taskOffsetSums()} instead and
     * never reads this snapshot.
     */
    public void maybeUpdateTaskOffsetSumSnapshot() {
        if (!streamsProtocolEnabled) {
            return;
        }

        final Map<TaskId, Long> offsetSums = new HashMap<>(stateDirectory.taskOffsetSums());
        for (final Task task : stateUpdater.tasks()) {
            offsetSums.remove(task.id());
        }
        for (final Task task : tasks.allInitializedTasksPerId().values()) {
            if (task.isActive() && task.state() == State.RUNNING) {
                offsetSums.remove(task.id());
            } else if (task.state() != State.CREATED && task.state() != State.CLOSED) {
                final Map<TopicPartition, Long> changelogOffsets = task.changelogOffsets();
                if (!changelogOffsets.isEmpty()) {
                    offsetSums.put(task.id(), StateDirectory.sumOfChangelogOffsets(task.id(), changelogOffsets));
                }
            }
        }

        final Map<StreamsRebalanceData.TaskId, Long> snapshot = new HashMap<>(offsetSums.size());
        for (final Map.Entry<TaskId, Long> entry : offsetSums.entrySet()) {
            final TaskId taskId = entry.getKey();
            snapshot.put(
                new StreamsRebalanceData.TaskId(String.valueOf(taskId.subtopology()), taskId.partition()),
                entry.getValue()
            );
        }

        taskOffsetSumSnapshot.set(Collections.unmodifiableMap(snapshot));
    }

    /**
     * Compute the offset total summed across all stores in a task. Includes offset sum for any tasks we own the
     * lock for, which includes assigned and unassigned tasks we locked in {@link #tryToLockAllNonEmptyTaskDirectories()}.
     * Does not include stateless or non-logged tasks.
     */
    public Map<TaskId, Long> taskOffsetSums() {

        // Not all tasks will create directories, and there may be directories for tasks we don't currently own,
        // so we consider all tasks that are either owned or on disk. This includes stateless tasks, which should
        // just have an empty changelogOffsets map.
        final Map<TaskId, Task> tasks = allTasks();
        final Set<TaskId> lockedTaskDirectoriesOfNonOwnedTasksAndClosedAndCreatedTasks =
            union(HashSet::new, lockedTaskDirectories, tasks.keySet());

        final Map<TaskId, Long> taskOffsetSums = stateDirectory.taskOffsetSums(lockedTaskDirectoriesOfNonOwnedTasksAndClosedAndCreatedTasks);

        // Overlay latest offsets from assigned tasks.
        // `stateDirectory.taskOffsetSums` above only cover what is recoverable from disk (potentially stale),
        // including offsets from persistent stores which tasks are owned by sibling thread, as well as dormant tasks;
        // We update this (potentially state) information with latest changelog offset inforamtion for all other
        // tasks assigned to this thread; this step also adds offset-sum information for in-memory state stores
        for (final Task task : tasks.values()) {
            // exclude stateless and non-logged tasks
            if (task.isActive() && task.state() == State.RUNNING && !task.changelogPartitions().isEmpty()) {
                taskOffsetSums.put(task.id(), Task.LATEST_OFFSET);
            } else if (task.state() != State.CREATED && task.state() != State.CLOSED) {
                final Map<TopicPartition, Long> changelogOffsets = task.changelogOffsets();
                if (!changelogOffsets.isEmpty()) {
                    taskOffsetSums.put(task.id(), StateDirectory.sumOfChangelogOffsets(task.id(), changelogOffsets));
                }
            }
        }

        return taskOffsetSums;
    }

    /**
     * Makes a weak attempt to lock all non-empty task directories in the state dir. We are responsible for computing and
     * reporting the offset sum for any unassigned tasks we obtain the lock for in the upcoming rebalance. Tasks
     * that we locked but didn't own will be released at the end of the rebalance (unless of course we were
     * assigned the task as a result of the rebalance). This method should be idempotent.
     */
    private void tryToLockAllNonEmptyTaskDirectories() {
        // Always clear the set at the beginning as we're always dealing with the
        // current set of actually-locked tasks.
        lockedTaskDirectories.clear();

        final Map<TaskId, Task> allTasks = allTasks();
        for (final StateDirectory.TaskDirectory taskDir : stateDirectory.listNonEmptyTaskDirectories()) {
            final File dir = taskDir.file();
            final String namedTopology = taskDir.namedTopology();
            try {
                final TaskId id = parseTaskDirectoryName(dir.getName(), namedTopology);
                if (stateDirectory.lock(id)) {
                    // Check again in case the cleaner thread ran and emptied the directory
                    if (stateDirectory.directoryForTaskIsEmpty(id)) {
                        log.debug("Releasing lock on empty directory for task {}", id);
                        stateDirectory.unlock(id);
                    } else {
                        lockedTaskDirectories.add(id);
                        if (!allTasks.containsKey(id)) {
                            log.debug("Temporarily locked unassigned task {} for the upcoming rebalance", id);
                        }
                    }
                }
            } catch (final TaskIdFormatException e) {
                // ignore any unknown files that sit in the same directory
            }
        }
    }

    /**
     * Clean up after closed or removed tasks by making sure to unlock any remaining locked directories for them, for
     * example unassigned tasks or those in the CREATED state when closed, since Task#close will not unlock them
     */
    private void releaseLockedDirectoriesForTasks(final Set<TaskId> tasksToUnlock) {
        final Iterator<TaskId> taskIdIterator = lockedTaskDirectories.iterator();
        while (taskIdIterator.hasNext()) {
            final TaskId id = taskIdIterator.next();
            if (tasksToUnlock.contains(id)) {
                stateDirectory.unlock(id);
                taskIdIterator.remove();
            }
        }
    }

    /**
     * We must release the lock for any unassigned tasks that we temporarily locked in preparation for a
     * rebalance in {@link #tryToLockAllNonEmptyTaskDirectories()}.
     */
    private void releaseLockedUnassignedTaskDirectories() {
        final Iterator<TaskId> taskIdIterator = lockedTaskDirectories.iterator();
        final Map<TaskId, Task> allTasks = allTasks();
        while (taskIdIterator.hasNext()) {
            final TaskId id = taskIdIterator.next();
            if (!allTasks.containsKey(id)) {
                stateDirectory.unlock(id);
                taskIdIterator.remove();
            }
        }
    }

    private void closeTaskDirty(final Task task, final boolean removeFromTasksRegistry) {
        try {
            // we call this function only to flush the case if necessary
            // before suspending and closing the topology
            task.prepareCommit(false);
        } catch (final RuntimeException swallow) {
            log.warn("Error flushing cache of dirty task {}. " +
                "Since the task is closing dirty, the following exception is swallowed: {}",
                task.id(), swallow.getMessage());
        }

        try {
            task.suspend();
        } catch (final RuntimeException swallow) {
            log.warn("Error suspending dirty task {}. " +
                "Since the task is closing dirty, the following exception is swallowed: {}",
                task.id(), swallow.getMessage());
        }

        task.closeDirty();

        try {
            if (removeFromTasksRegistry) {
                tasks.removeTask(task);
            }
        } catch (final RuntimeException swallow) {
            log.warn("Error removing dirty task {}. " +
                "Since the task is closing dirty, the following exception is swallowed: {}",
                task.id(), swallow);
        }
    }

    private void closeTaskClean(final Task task) {
        task.closeClean();
        tasks.removeTask(task);
    }

    void shutdown(final boolean clean) {
        // An interrupt must not cut the shutdown short, and it must not stay set while the remaining
        // steps run either: thread joins would give up immediately and closing the producer would fail.
        // The interrupt status is left untouched during removal waits, since it is the only way to stop
        // waiting for a removal that never completes. Once an interruption is observed, it is recorded
        // and cleared so that the clean-up can continue, and it is restored when the shutdown exits,
        // including when the clean-up throws.
        final AtomicBoolean interrupted = new AtomicBoolean(false);
        try {
            shutdownStateUpdater(interrupted);
            // also covers an interrupt that did not cut any wait short, e.g. one set before the shutdown started
            clearInterruptStatus(interrupted);
            shutdownSchedulingTaskManager();

            final AtomicReference<RuntimeException> firstException = new AtomicReference<>(null);

            final Set<StreamTask> activeTasks = new TreeSet<>(Comparator.comparing(Task::id));
            activeTasks.addAll(tasks.activeInitializedTasks());
            final Set<StandbyTask> standbyTasks = new TreeSet<>(Comparator.comparing(Task::id));
            standbyTasks.addAll(tasks.standbyInitializedTasks());

            final Set<StreamTask> pendingActiveTasks = tasks.drainPendingActiveTasksToInit();
            activeTasks.addAll(pendingActiveTasks);
            tasks.addPendingTasksToClose(pendingActiveTasks);
            final Set<StandbyTask> pendingStandbyTasks = tasks.drainPendingStandbyTasksToInit();
            standbyTasks.addAll(pendingStandbyTasks);
            tasks.addPendingTasksToClose(pendingStandbyTasks);

            executeAndMaybeSwallow(
                clean,
                () -> closeAndCleanUpTasks(activeTasks, standbyTasks, clean),
                e -> maybeSetFirstException(false, e, firstException),
                e -> log.warn("Ignoring an exception while unlocking remaining task directories.", e)
            );

            executeAndMaybeSwallow(
                clean,
                activeTaskCreator::close,
                e -> maybeSetFirstException(false, e, firstException),
                e -> log.warn("Ignoring an exception while closing thread producer.", e)
            );

            tasks.clear();

            // this should be called after closing all tasks and clearing them from `tasks` to make sure we unlock the dir
            // for any tasks that may have still been in CREATED at the time of shutdown, since Task#close will not do so
            executeAndMaybeSwallow(
                clean,
                this::releaseLockedUnassignedTaskDirectories,
                e -> maybeSetFirstException(false, e, firstException),
                e -> log.warn("Ignoring an exception while unlocking remaining task directories.", e)
            );

            final RuntimeException fatalException = firstException.get();
            if (fatalException != null) {
                throw fatalException;
            }

            log.info("Shutdown complete");
        } finally {
            if (interrupted.get()) {
                Thread.currentThread().interrupt();
            }
        }
    }

    /**
     * Clears the interrupt status of the calling thread and records it in {@code interrupted} if it was set.
     */
    private static void clearInterruptStatus(final AtomicBoolean interrupted) {
        if (Thread.interrupted()) {
            interrupted.set(true);
        }
    }

    /**
     * @param interrupted set to {@code true} as soon as an interruption is observed and cleared, so that the
     *                    caller can restore it even if this method throws afterwards
     */
    private void shutdownStateUpdater(final AtomicBoolean interrupted) {
        // If there are failed tasks handling them first
        for (final StateUpdater.ExceptionAndTask exceptionAndTask : stateUpdater.drainExceptionsAndFailedTasks()) {
            final Task failedTask = exceptionAndTask.task();
            closeTaskDirty(failedTask, false);
        }

        final Map<TaskId, CompletableFuture<StateUpdater.RemovedTaskResult>> futures = new LinkedHashMap<>();
        for (final Task task : stateUpdater.tasks()) {
            final CompletableFuture<StateUpdater.RemovedTaskResult> future = stateUpdater.remove(task.id(), StandbyUpdateListener.SuspendReason.MIGRATED);
            futures.put(task.id(), future);
        }
        final Set<Task> tasksToCloseClean = new TreeSet<>(Comparator.comparing(Task::id));
        final Set<Task> tasksToCloseDirty = new TreeSet<>(Comparator.comparing(Task::id));
        try {
            addToTasksToClose(futures, tasksToCloseClean, tasksToCloseDirty, true);
        } catch (final IllegalStateException interruptedDuringRemoval) {
            if (!(interruptedDuringRemoval.getCause() instanceof InterruptedException)) {
                // waitForFuture throws this without a cause when a task is not found in the state
                // updater, which is a bug and must not be swallowed
                throw interruptedDuringRemoval;
            }
            // The wait for the removals was cut short by an interrupt. Returning here would skip
            // the rest of the clean-up, so continue instead: the tasks the updater still owns are
            // moved to its failed queue by failRemainingTasks() during shutdown() below, and are
            // collected from there by drainQueuedTasks().
            log.warn("Interrupted while removing tasks from the state updater during shutdown. "
                + "Continuing to close the remaining tasks.", interruptedDuringRemoval);
            // waitForFuture() restored the interrupt status; clear it until the shutdown is complete
            clearInterruptStatus(interrupted);
        }
        // at this point all tasks have been removed, or the removals were interrupted and the
        // tasks are recovered below, so the shutdown should not take a lot of time
        stateUpdater.shutdown(Duration.ofMinutes(1L));
        // the state updater restores the interrupt status if it was interrupted while waiting for its thread
        clearInterruptStatus(interrupted);

        // The wait above can be cut short by an interrupt, leaving some removal futures
        // unconsumed. A task whose removal completed after that point is no longer owned by
        // the state updater, so neither failRemainingTasks() nor drainQueuedTasks() can
        // recover it. Collect those results now that the updater thread has stopped.
        for (final CompletableFuture<StateUpdater.RemovedTaskResult> future : futures.values()) {
            if (!future.isDone() || future.isCompletedExceptionally()) {
                continue;
            }
            final StateUpdater.RemovedTaskResult removedTaskResult = future.getNow(null);
            if (removedTaskResult == null) {
                continue;
            }
            final Task task = removedTaskResult.task();
            if (tasksToCloseClean.contains(task) || tasksToCloseDirty.contains(task)) {
                continue;
            }
            if (removedTaskResult.exception().isPresent()) {
                tasksToCloseDirty.add(task);
            } else {
                tasksToCloseClean.add(task);
            }
        }

        for (final Task task : tasksToCloseClean) {
            tasks.addTask(task);
        }
        for (final Task task : tasksToCloseDirty) {
            closeTaskDirty(task, false);
        }
        // Closing everything that is still left in the queues of the state updater, i.e., tasks that failed during
        // the removals above and tasks that the state updater never got to hand over or pick up
        for (final Task task : stateUpdater.drainQueuedTasks()) {
            closeTaskDirty(task, false);
        }
    }

    private void shutdownSchedulingTaskManager() {
        if (schedulingTaskManager != null) {
            schedulingTaskManager.shutdown(Duration.ofMinutes(5L));
        }
    }

    /**
     * Closes and cleans up after the provided tasks, including closing their corresponding task producers
     */
    void closeAndCleanUpTasks(final Collection<StreamTask> activeTasks, final Collection<StandbyTask> standbyTasks, final boolean clean) {
        final AtomicReference<RuntimeException> firstException = new AtomicReference<>(null);

        final Set<TaskId> ids =
            activeTasks.stream()
                .map(Task::id)
                .collect(Collectors.toSet());
        maybeLockTasks(ids);

        final Set<Task> tasksToCloseDirty = new TreeSet<>(Comparator.comparing(Task::id));
        tasksToCloseDirty.addAll(tryCloseCleanActiveTasks(activeTasks, clean, firstException));
        tasksToCloseDirty.addAll(tryCloseCleanStandbyTasks(standbyTasks, clean, firstException));

        for (final Task task : tasksToCloseDirty) {
            closeTaskDirty(task, true);
        }

        maybeUnlockTasks(ids);

        final RuntimeException exception = firstException.get();
        if (exception != null) {
            throw exception;
        }
    }

    // Returns the set of active tasks that must be closed dirty
    private Collection<StreamTask> tryCloseCleanActiveTasks(final Collection<StreamTask> activeTasksToClose,
                                                            final boolean clean,
                                                            final AtomicReference<RuntimeException> firstException) {
        if (!clean) {
            return activeTasksToClose;
        }
        final Comparator<StreamTask> byId = Comparator.comparing(Task::id);
        final Set<StreamTask> tasksToCommit = new TreeSet<>(byId);
        final Set<StreamTask> tasksToCloseDirty = new TreeSet<>(byId);
        final Set<StreamTask> tasksToCloseClean = new TreeSet<>(byId);
        final Map<Task, Map<TopicPartition, OffsetAndMetadata>> consumedOffsetsAndMetadataPerTask = new HashMap<>();

        // first committing all tasks and then suspend and close them clean
        for (final StreamTask task : activeTasksToClose) {
            try {
                final Map<TopicPartition, OffsetAndMetadata> committableOffsets = task.prepareCommit(true);
                tasksToCommit.add(task);
                if (!committableOffsets.isEmpty()) {
                    consumedOffsetsAndMetadataPerTask.put(task, committableOffsets);
                }
                tasksToCloseClean.add(task);
            } catch (final TaskMigratedException e) {
                // just ignore the exception as it doesn't matter during shutdown
                tasksToCloseDirty.add(task);
            } catch (final StreamsException e) {
                e.setTaskId(task.id());
                maybeSetFirstException(false, e, firstException);
                tasksToCloseDirty.add(task);
            } catch (final RuntimeException e) {
                maybeSetFirstException(false, new StreamsException(e, task.id()), firstException);
                tasksToCloseDirty.add(task);
            }
        }

        // If any active tasks can't be committed, none of them can be, and all that need a commit must be closed dirty
        if (processingMode == EXACTLY_ONCE_V2 && !tasksToCloseDirty.isEmpty()) {
            tasksToCloseClean.removeAll(tasksToCommit);
            tasksToCloseDirty.addAll(tasksToCommit);
        } else {
            try {
                taskExecutor.commitOffsetsOrTransaction(consumedOffsetsAndMetadataPerTask);
            } catch (final RuntimeException e) {
                log.error("Exception caught while committing tasks {}", consumedOffsetsAndMetadataPerTask.keySet(), e);
                // TODO: should record the task ids when handling this exception
                maybeSetFirstException(false, e, firstException);

                if (e instanceof TaskCorruptedException) {
                    final TaskCorruptedException taskCorruptedException = (TaskCorruptedException) e;
                    final Set<TaskId> corruptedTaskIds = taskCorruptedException.corruptedTasks();
                    final Set<StreamTask> corruptedTasks = tasksToCommit
                        .stream()
                        .filter(task -> corruptedTaskIds.contains(task.id()))
                        .collect(Collectors.toSet());
                    tasksToCloseClean.removeAll(corruptedTasks);
                    tasksToCloseDirty.addAll(corruptedTasks);
                } else {
                    // If the commit fails, everyone who participated in it must be closed dirty
                    tasksToCloseClean.removeAll(tasksToCommit);
                    tasksToCloseDirty.addAll(tasksToCommit);
                }
            }

            for (final StreamTask task : activeTasksToClose) {
                try {
                    task.postCommit(true);
                } catch (final RuntimeException e) {
                    log.error("Exception caught while post-committing task {}", task.id(), e);
                    maybeSetFirstException(false, maybeWrapTaskException(e, task.id()), firstException);
                    tasksToCloseDirty.add(task);
                    tasksToCloseClean.remove(task);
                }
            }
        }

        for (final StreamTask task : tasksToCloseClean) {
            try {
                task.suspend();
                closeTaskClean(task);
            } catch (final RuntimeException e) {
                log.error("Exception caught while clean-closing active task {}: {}", task.id(), e.getMessage());

                if (task.state() != State.CLOSED) {
                    tasksToCloseDirty.add(task);
                }
                // ignore task migrated exception as it doesn't matter during shutdown
                maybeSetFirstException(true, maybeWrapTaskException(e, task.id()), firstException);
            }
        }

        return tasksToCloseDirty;
    }

    // Returns the set of standby tasks that must be closed dirty
    private Collection<StandbyTask> tryCloseCleanStandbyTasks(final Collection<StandbyTask> standbyTasksToClose,
                                                              final boolean clean,
                                                              final AtomicReference<RuntimeException> firstException) {
        if (!clean) {
            return standbyTasksToClose;
        }
        final Set<StandbyTask> tasksToCloseDirty = new TreeSet<>(Comparator.comparing(Task::id));

        // first committing and then suspend / close clean
        for (final StandbyTask task : standbyTasksToClose) {
            try {
                task.prepareCommit(true);
                task.postCommit(true);
                task.suspend();
                closeTaskClean(task);
            } catch (final RuntimeException e) {
                log.error("Exception caught while clean-closing standby task {}: {}", task.id(), e.getMessage());

                if (task.state() != State.CLOSED) {
                    tasksToCloseDirty.add(task);
                }
                // ignore task migrated exception as it doesn't matter during shutdown
                maybeSetFirstException(true, maybeWrapTaskException(e, task.id()), firstException);
            }
        }
        return tasksToCloseDirty;
    }

    Set<TaskId> activeTaskIds() {
        return activeTaskStream()
            .map(Task::id)
            .collect(Collectors.toSet());
    }

    Set<TaskId> activeRunningTaskIds() {
        return activeRunningTaskStream()
            .map(Task::id)
            .collect(Collectors.toSet());
    }

    Set<TaskId> standbyTaskIds() {
        return standbyTaskStream().map(Task::id).collect(Collectors.toSet());
    }

    Map<TaskId, Task> allTasks() {
        // not bothering with an unmodifiable map, since the tasks themselves are mutable, but
        // if any outside code modifies the map or the tasks, it would be a severe transgression.
        final Map<TaskId, Task> ret = stateUpdater.tasks().stream().collect(Collectors.toMap(Task::id, x -> x));
        ret.putAll(tasks.allInitializedTasksPerId());
        ret.putAll(tasks.pendingTasksToInit().stream().collect(Collectors.toMap(Task::id, x -> x)));
        return ret;
    }

    // VisibleForTesting
    boolean hasAnyTaskForTopology(final String topologyName) {
        return allTasks().keySet().stream().anyMatch(taskId -> topologyName.equals(taskId.topologyName()));
    }

    /**
     * Returns {@code true} if every task for the given topology is initialized and in
     * {@link State#RUNNING}.
     *
     * <p>If there are no tasks for the given topology, this method returns {@code true}.
     *
     * @param topologyName the topology name
     * @return {@code true} if all matching tasks are initialized and in {@link State#RUNNING},
     *         or if there are no matching tasks; {@code false} otherwise
     */
    // VisibleForTesting
    boolean areAllTasksRunningForTopology(final String topologyName) {
        final Map<TaskId, Task> allTasks = allTasks();
        final Set<TaskId> initializedTaskIds = tasks.allInitializedTaskIds();

        for (final Map.Entry<TaskId, Task> entry : allTasks.entrySet()) {
            final TaskId taskId = entry.getKey();
            if (topologyName.equals(taskId.topologyName())) {
                if (!initializedTaskIds.contains(taskId) || entry.getValue().state() != State.RUNNING) {
                    return false;
                }
            }
        }

        return true;
    }
    
    /**
     * Returns tasks owned by the stream thread.
     * This does not return any tasks currently owned by the state updater.
     *
     */
    Map<TaskId, Task> allRunningTasks() {
        // not bothering with an unmodifiable map, since the tasks themselves are mutable, but
        // if any outside code modifies the map or the tasks, it would be a severe transgression.
        return tasks.allInitializedTasksPerId();
    }

    long totalUncommittedBytes() {
        long total = 0;
        for (final Task task : allRunningTasks().values()) {
            total += task.approximateNumUncommittedBytes();
        }
        return total;
    }

    long maxStoreUncommittedBytes() {
        long max = 0;
        for (final Task task : allRunningTasks().values()) {
            max = Math.max(max, task.maxStoreUncommittedBytes());
        }
        return max;
    }

    Set<Task> readOnlyAllTasks() {
        // not bothering with an unmodifiable map, since the tasks themselves are mutable, but
        // if any outside code modifies the map or the tasks, it would be a severe transgression.
        final HashSet<Task> ret = new HashSet<>(stateUpdater.tasks());
        ret.addAll(tasks.allInitializedTasks());
        return Collections.unmodifiableSet(ret);
    }

    Map<TaskId, Task> notPausedTasks() {
        return Collections.unmodifiableMap(tasks.allInitializedTasks()
            .stream()
            .filter(t -> !topologyMetadata.isPaused(t.id().topologyName()))
            .collect(Collectors.toMap(Task::id, v -> v)));
    }

    Map<TaskId, Task> activeTaskMap() {
        return activeTaskStream().collect(Collectors.toMap(Task::id, t -> t));
    }

    List<Task> activeTaskIterable() {
        return activeTaskStream().collect(Collectors.toList());
    }

    List<StreamTask> activeRunningTaskIterable() {
        return activeRunningTaskStream().collect(Collectors.toList());
    }

    private Stream<Task> activeTaskStream() {
        return Stream.concat(
            activeRunningTaskStream(),
            stateUpdater.tasks().stream().filter(Task::isActive)
        );
    }

    private Stream<StreamTask> activeRunningTaskStream() {
        return tasks.allInitializedTasks().stream().filter(Task::isActive).map(StreamTask.class::cast);
    }

    Map<TaskId, StandbyTask> standbyTaskMap() {
        return standbyTaskStream().collect(Collectors.toMap(Task::id, t -> t));
    }

    private List<StandbyTask> standbyTaskIterable() {
        return standbyTaskStream().collect(Collectors.toList());
    }

    private Stream<StandbyTask> standbyTaskStream() {
        final Stream<StandbyTask> standbyTasksInTaskRegistry = tasks.allInitializedTasks().stream().filter(t -> !t.isActive())
                .map(StandbyTask.class::cast);
        return Stream.concat(
            stateUpdater.standbyTasks().stream(),
            standbyTasksInTaskRegistry
        );
    }
    // For testing only.
    int commitAll() {
        return commit(tasks.allInitializedTasks());
    }

    /**
     * Resumes polling in the main consumer for all partitions for which
     * the corresponding record queues have capacity (again).
     */
    public void resumePollingForPartitionsWithAvailableSpace() {
        for (final StreamTask t: tasks.activeInitializedTasks()) {
            t.resumePollingForPartitionsWithAvailableSpace();
        }
    }

    /**
     * Fetches up-to-date lag information from the consumer.
     */
    public void updateLags() {
        for (final StreamTask t: tasks.activeInitializedTasks()) {
            t.updateLags();
        }
    }

    /**
     * Wake-up any sleeping processing threads.
     */
    public void signalTaskExecutors() {
        if (schedulingTaskManager != null) {
            // Wake up sleeping task executors after every poll, in case there is processing or punctuation to-do.
            schedulingTaskManager.signalTaskExecutors();
        }
    }

    /**
     * Pause or resume processing and punctuation on the processing threads, if they are enabled.
     */
    void setProcessingThreadsPaused(final boolean paused) {
        if (schedulingTaskManager != null) {
            schedulingTaskManager.setProcessingPaused(paused);
        }
    }

    /**
     * Take records and add them to each respective task
     *
     * @param records Records, can be null
     */
    void addRecordsToTasks(final ConsumerRecords<byte[], byte[]> records) {
        for (final TopicPartition partition : records.partitions()) {
            final Task activeTask = getActiveTask(partition);
            activeTask.addRecords(partition, records.records(partition));
        }
    }

    /**
     * Update the next offsets for each task
     *
     * @param nextOffsets A map of offsets keyed by partition
     */
    void updateNextOffsets(final Map<TopicPartition, OffsetAndMetadata> nextOffsets) {
        for (final Map.Entry<TopicPartition, OffsetAndMetadata> entry : nextOffsets.entrySet()) {
            final Task activeTask = getActiveTask(entry.getKey());
            activeTask.updateNextOffsets(entry.getKey(), entry.getValue());
        }
    }

    void maybeInitTaskTimeoutsOrThrow(
        final Collection<TopicPartition> partitions,
        final TimeoutException timeoutException,
        final long nowMs
    ) {
        for (final TopicPartition partition : partitions) {
            getActiveTask(partition).maybeInitTaskTimeoutOrThrow(nowMs, timeoutException);
        }
    }

    private Task getActiveTask(final TopicPartition partition) {
        final Task activeTask = tasks.activeInitializedTasksForInputPartition(partition);

        if (activeTask == null) {
            log.error("Unable to locate active task for received-record partition {}. Current tasks: {}",
                partition, toString(">"));
            throw new NullPointerException("Task was unexpectedly missing for partition " + partition);
        }
        return activeTask;
    }

    private void maybeLockTasks(final Set<TaskId> ids) {
        if (schedulingTaskManager != null && !ids.isEmpty()) {
            if (log.isDebugEnabled()) {
                log.debug("Locking tasks {}", ids.stream().map(TaskId::toString).collect(Collectors.joining(", ")));
            }
            boolean locked = false;
            while (!locked) {
                try {
                    schedulingTaskManager.lockTasks(ids).get();
                    locked = true;
                } catch (final InterruptedException e) {
                    log.warn("Interrupted while waiting for tasks {} to be locked",
                        ids.stream().map(TaskId::toString).collect(Collectors.joining(",")));
                } catch (final ExecutionException e) {
                    log.info("Failed to lock tasks");
                    throw new RuntimeException(e);
                }
            }
        }
    }

    private void maybeUnlockTasks(final Set<TaskId> ids) {
        if (schedulingTaskManager != null && !ids.isEmpty()) {
            if (log.isDebugEnabled()) {
                log.debug("Unlocking tasks {}", ids.stream().map(TaskId::toString).collect(Collectors.joining(", ")));
            }
            schedulingTaskManager.unlockTasks(ids);
        }
    }

    public void maybeThrowTaskExceptionsFromProcessingThreads() {
        if (schedulingTaskManager != null) {
            maybeThrowTaskExceptions(schedulingTaskManager.drainUncaughtExceptions());
        }
    }

    /**
     * @throws TaskMigratedException if committing offsets failed (non-EOS)
     *                               or if the task producer got fenced (EOS)
     * @throws TimeoutException if task.timeout.ms has been exceeded (non-EOS)
     * @throws TaskCorruptedException if committing offsets failed due to TimeoutException (EOS)
     * @return number of committed offsets, or -1 if we are in the middle of a rebalance and cannot commit
     */
    int commit(final Collection<? extends Task> tasksToCommit) {
        int committed = 0;
        final Set<TaskId> ids =
            tasksToCommit.stream()
                .map(Task::id)
                .collect(Collectors.toSet());
        maybeLockTasks(ids);

        // We have to throw the first uncaught exception after locking the tasks, to not attempt to commit failure records.
        maybeThrowTaskExceptionsFromProcessingThreads();

        final Map<Task, Map<TopicPartition, OffsetAndMetadata>> consumedOffsetsAndMetadataPerTask = new HashMap<>();
        try {
            committed = commitTasksAndMaybeUpdateCommittableOffsets(tasksToCommit, consumedOffsetsAndMetadataPerTask);
        } catch (final TimeoutException timeoutException) {
            consumedOffsetsAndMetadataPerTask
                .keySet()
                .forEach(t -> t.maybeInitTaskTimeoutOrThrow(time.milliseconds(), timeoutException));
        }

        maybeUnlockTasks(ids);
        return committed;
    }

    /**
     * @throws TaskMigratedException if committing offsets failed (non-EOS)
     *                               or if the task producer got fenced (EOS)
     */
    int maybeCommitActiveTasksPerUserRequested() {
        if (rebalanceInProgress) {
            return -1;
        } else {
            for (final StreamTask task : activeRunningTaskIterable()) {
                if (task.commitRequested() && task.commitNeeded()) {
                    return commit(activeRunningTaskIterable());
                }
            }
            return 0;
        }
    }

    private int commitTasksAndMaybeUpdateCommittableOffsets(final Collection<? extends Task> tasksToCommit,
                                                            final Map<Task, Map<TopicPartition, OffsetAndMetadata>> consumedOffsetsAndMetadata) {
        if (rebalanceInProgress) {
            return -1;
        } else {
            return taskExecutor.commitTasksAndMaybeUpdateCommittableOffsets(tasksToCommit, consumedOffsetsAndMetadata);
        }
    }

    public void updateTaskEndMetadata(final TopicPartition topicPartition, final Long offset) {
        for (final StreamTask task : tasks.activeInitializedTasks()) {
            if (task.inputPartitions().contains(topicPartition)) {
                task.updateEndOffsets(topicPartition, offset);
            }
        }
    }

    /**
     * Handle any added or removed NamedTopologies. Check if any uncreated assigned tasks belong to a newly
     * added NamedTopology and create them if so, then close any tasks whose named topology no longer exists
     */
    void handleTopologyUpdates() {
        topologyMetadata.executeTopologyUpdatesAndBumpThreadVersion(
            this::createPendingTasks,
            this::maybeCloseTasksFromRemovedTopologies
        );

        if (topologyMetadata.isEmpty()) {
            log.info("Proactively unsubscribing from all topics due to empty topology");
            mainConsumer.unsubscribe();
        }

        topologyMetadata.maybeNotifyTopologyVersionListeners();
    }

    void maybeCloseTasksFromRemovedTopologies(final Set<String> currentNamedTopologies) {
        try {
            final Set<StreamTask> activeTasksToRemove = new TreeSet<>(Comparator.comparing(Task::id));
            final Set<StandbyTask> standbyTasksToRemove = new TreeSet<>(Comparator.comparing(Task::id));
            for (final Task task : tasks.allInitializedTasks()) {
                if (!currentNamedTopologies.contains(task.id().topologyName())) {
                    if (task.isActive()) {
                        activeTasksToRemove.add((StreamTask) task);
                    } else {
                        standbyTasksToRemove.add((StandbyTask) task);
                    }
                }
            }

            final Set<TaskId> allTaskIdsToRemove = Stream.concat(activeTasksToRemove.stream(), standbyTasksToRemove.stream()).map(Task::id).collect(Collectors.toSet());
            closeAndCleanUpTasks(activeTasksToRemove, standbyTasksToRemove, true);
            releaseLockedDirectoriesForTasks(allTaskIdsToRemove);
        } catch (final Exception e) {
            // TODO KAFKA-12648: for now just swallow the exception to avoid interfering with the other topologies
            //  that are running alongside, but eventually we should be able to rethrow up to the handler to inform
            //  the user of an error in this named topology without killing the thread and delaying the others
            log.error("Caught the following exception while closing tasks from a removed topology:", e);
        }
    }

    void createPendingTasks(final Set<String> currentNamedTopologies) {
        final Map<TaskId, Set<TopicPartition>> activeTasksToCreate = tasks.drainPendingActiveTasksForTopologies(currentNamedTopologies);
        final Map<TaskId, Set<TopicPartition>> standbyTasksToCreate = tasks.drainPendingStandbyTasksForTopologies(currentNamedTopologies);

        createNewTasks(activeTasksToCreate, standbyTasksToCreate);
    }

    /**
     * @throws TaskMigratedException if the task producer got fenced (EOS only)
     * @throws StreamsException      if any task threw an exception while processing
     */
    int process(final int maxNumRecords, final Time time) {
        return taskExecutor.process(maxNumRecords, time);
    }

    void recordTaskProcessRatio(final long totalProcessLatencyMs, final long now) {
        for (final StreamTask task : activeRunningTaskIterable()) {
            task.recordProcessTimeRatioAndBufferSize(totalProcessLatencyMs, now);
        }
    }

    /**
     * @throws TaskMigratedException if the task producer got fenced (EOS only)
     */
    int punctuate() {
        return  taskExecutor.punctuate();
    }

    void maybePurgeCommittedRecords() {
        // we do not check any possible exceptions since none of them are fatal
        // that should cause the application to fail, and we will try delete with
        // newer offsets anyways.
        if (deleteRecordsResult == null || deleteRecordsResult.all().isDone()) {

            if (deleteRecordsResult != null && deleteRecordsResult.all().isCompletedExceptionally()) {
                log.debug("Previous delete-records request has failed: {}. Try sending the new request now",
                          deleteRecordsResult.lowWatermarks());
            }

            final Map<TopicPartition, RecordsToDelete> recordsToDelete = new HashMap<>();
            for (final StreamTask task : activeRunningTaskIterable()) {
                for (final Map.Entry<TopicPartition, Long> entry : task.purgeableOffsets().entrySet()) {
                    recordsToDelete.put(entry.getKey(), RecordsToDelete.beforeOffset(entry.getValue()));
                }
            }
            if (!recordsToDelete.isEmpty()) {
                deleteRecordsResult = adminClient.deleteRecords(recordsToDelete);
                log.trace("Sent delete-records request: {}", recordsToDelete);
            }
        }
    }

    /**
     * Produces a string representation containing useful information about the TaskManager.
     * This is useful in debugging scenarios.
     *
     * @return A string representation of the TaskManager instance.
     */
    @Override
    public String toString() {
        return toString("");
    }

    public String toString(final String indent) {
        final StringBuilder stringBuilder = new StringBuilder();
        stringBuilder.append("TaskManager\n");
        stringBuilder.append(indent).append("\tMetadataState:\n");
        stringBuilder.append(indent).append("\tTasks:\n");
        for (final Task task : tasks.allInitializedTasks()) {
            stringBuilder.append(indent)
                         .append("\t\t")
                         .append(task.id())
                         .append(" ")
                         .append(task.state())
                         .append(" ")
                         .append(task.getClass().getSimpleName())
                         .append('(').append(task.isActive() ? "active" : "standby").append(')');
        }
        return stringBuilder.toString();
    }

    Map<MetricName, Metric> producerMetrics() {
        return activeTaskCreator.producerMetrics();
    }

    String producerClientIds() {
        return activeTaskCreator.producerClientIds();
    }

    Set<TaskId> lockedTaskDirectories() {
        return Collections.unmodifiableSet(lockedTaskDirectories);
    }

    private void maybeSetFirstException(final boolean ignoreTaskMigrated,
                                        final RuntimeException exception,
                                        final AtomicReference<RuntimeException> firstException) {
        if (!ignoreTaskMigrated || !(exception instanceof TaskMigratedException)) {
            if (!firstException.compareAndSet(null, exception)) {
                if (exception != firstException.get()) {
                    firstException.get().addSuppressed(exception);
                }
            }
        }
    }

    private StreamsException maybeWrapTaskException(final RuntimeException exception, final TaskId taskId) {
        if (exception instanceof StreamsException) {
            final StreamsException streamsException = (StreamsException) exception;
            streamsException.setTaskId(taskId);
            return streamsException;
        } else {
            return new StreamsException(exception, taskId);
        }
    }

    public static void executeAndMaybeSwallow(final boolean clean,
                                              final Runnable runnable,
                                              final java.util.function.Consumer<RuntimeException> actionIfClean,
                                              final java.util.function.Consumer<RuntimeException> actionIfNotClean) {
        try {
            runnable.run();
        } catch (final RuntimeException e) {
            if (clean) {
                actionIfClean.accept(e);
            } else {
                actionIfNotClean.accept(e);
            }
        }
    }

    public static void executeAndMaybeSwallow(final boolean clean,
                                              final Runnable runnable,
                                              final String name,
                                              final Logger log) {
        executeAndMaybeSwallow(
            clean,
            runnable,
            e -> {
                throw e;
            },
            e -> log.warn("Ignoring error in unclean {}", name, e));
    }

    private boolean canTryInitializeTask(final TaskId taskId, final long nowMs) {
        return !taskIdToBackoffRecord.containsKey(taskId) || taskIdToBackoffRecord.get(taskId).canAttempt(nowMs);
    }

    private void updateOrCreateBackoffRecord(final TaskId taskId, final long nowMs) {
        if (taskIdToBackoffRecord.containsKey(taskId)) {
            taskIdToBackoffRecord.get(taskId).recordAttempt(nowMs);
        } else {
            taskIdToBackoffRecord.put(taskId, new BackoffRecord(nowMs));
        }
    }

    private void updatePendingOffsetResets(final Map<TaskId, Set<TopicPartition>> activeAssignment) {
        for (final Task task : tasks.pendingTasksToInit()) {
            final Set<TopicPartition> resets = task.partitionsForOffsetReset();
            if (!resets.isEmpty()) {
                pendingOffsetsResets
                    .computeIfAbsent(task.id(), ignored -> new HashSet<>())
                    .addAll(resets);
            }
        }

        pendingOffsetsResets.entrySet().removeIf(entry -> {
            final Set<TopicPartition> assignedPartitions = activeAssignment.getOrDefault(entry.getKey(), Collections.emptySet());
            entry.getValue().retainAll(assignedPartitions);
            return entry.getValue().isEmpty();
        });
    }

    //Visible for testing
    Map<TaskId, Set<TopicPartition>> pendingOffsetsResets() {
        return pendingOffsetsResets;
    }

    public static class BackoffRecord {
        private long attempts;
        private long lastAttemptMs;
        private static final ExponentialBackoff EXPONENTIAL_BACKOFF = new ExponentialBackoff(1000, 2, 10000, 0.5);


        public BackoffRecord(final long nowMs) {
            this.attempts = 1;
            this.lastAttemptMs = nowMs;
        }

        public void recordAttempt(final long nowMs) {
            this.attempts++;
            this.lastAttemptMs = nowMs;
        }

        public boolean canAttempt(final long nowMs) {
            return nowMs - lastAttemptMs >= EXPONENTIAL_BACKOFF.backoff(attempts);
        }
    }
}
