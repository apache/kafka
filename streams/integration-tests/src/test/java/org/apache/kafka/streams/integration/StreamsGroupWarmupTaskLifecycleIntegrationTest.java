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
package org.apache.kafka.streams.integration;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.ListTopicsOptions;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.StreamsGroupDescription;
import org.apache.kafka.clients.admin.StreamsGroupMemberAssignment;
import org.apache.kafka.clients.admin.StreamsGroupMemberDescription;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.common.GroupState;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.internals.Topic;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.common.utils.Utils;
import org.apache.kafka.coordinator.group.GroupCoordinatorConfig;
import org.apache.kafka.coordinator.group.streams.AssignmentRefinerImpl;
import org.apache.kafka.coordinator.transaction.TransactionLogConfig;
import org.apache.kafka.streams.GroupProtocol;
import org.apache.kafka.streams.KafkaClientSupplier;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.KeyValueTimestamp;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.integration.utils.EmbeddedKafkaCluster;
import org.apache.kafka.streams.integration.utils.IntegrationTestUtils;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.processor.StandbyUpdateListener;
import org.apache.kafka.streams.processor.StateRestoreListener;
import org.apache.kafka.streams.processor.StateStore;
import org.apache.kafka.streams.processor.StateStoreContext;
import org.apache.kafka.streams.processor.TaskId;
import org.apache.kafka.streams.processor.internals.DefaultKafkaClientSupplier;
import org.apache.kafka.streams.state.KeyValueBytesStoreSupplier;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.streams.state.internals.InMemoryKeyValueStore;
import org.apache.kafka.test.TestUtils;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.apache.kafka.common.utils.Utils.mkEntry;
import static org.apache.kafka.common.utils.Utils.mkMap;
import static org.apache.kafka.common.utils.Utils.mkObjectProperties;
import static org.apache.kafka.common.utils.Utils.mkProperties;
import static org.apache.kafka.streams.utils.TestUtils.safeUniqueTestName;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Covers the warm-up task lifecycle under the streams group protocol (KIP-1071) end to end, with real Kafka Streams
 * clients against the broker-side {@link AssignmentRefinerImpl}: the warm-up budget, a warm-up task given up because
 * the target assignment no longer wants it, the offset reporting that drives promotion, the promotion gate on
 * {@code acceptable.recovery.lag}, warm-up tasks being disabled, a warm-up task with nothing to restore, the migration
 * of an active task whose owner finished restoring it while its stream thread is busy, a warm-up task surviving a
 * coordinator failover, a lagging warm-up task taking over when the active owner leaves, and members with
 * several stream threads. The scale-out case itself is covered by {@link StreamsGroupWarmupTaskIntegrationTest}.
 *
 * <p>All stores are in memory, so a task that is closed rather than recycled has to restore its changelog from
 * scratch, which the restore listeners record. Where a test has to hold a warm-up task behind, a {@link RestoreGate}
 * withholds the records of the instance's restore consumer. A gate that is closed from the start would leave the
 * warm-up task's end offset unknown: a standby task learns it from a restored batch, or once its restore consumer has
 * reached the end of the changelog, and a closed gate prevents both. An unknown lag is never within
 * {@code acceptable.recovery.lag}, whatever the threshold. So a gate first lets a small budget of records through, which
 * gives the warm-up task a known lag.
 */
@Timeout(600)
@Tag("integration")
public class StreamsGroupWarmupTaskLifecycleIntegrationTest {
    private static final Properties BROKER_CONFIG = mkProperties(mkMap(
        mkEntry(GroupCoordinatorConfig.STREAMS_GROUP_ASSIGNMENT_REFINER_CLASS_CONFIG, AssignmentRefinerImpl.class.getName()),
        mkEntry(GroupCoordinatorConfig.STREAMS_GROUP_ACCEPTABLE_RECOVERY_LAG_CONFIG, "0"),
        // Replicated, so that the group coordinator can fail over to another broker.
        mkEntry(GroupCoordinatorConfig.OFFSETS_TOPIC_REPLICATION_FACTOR_CONFIG, "3"),
        mkEntry(TransactionLogConfig.TRANSACTIONS_TOPIC_REPLICATION_FACTOR_CONFIG, "3")
    ));

    private static final int NUM_BROKERS = 3;
    public static final EmbeddedKafkaCluster CLUSTER = new EmbeddedKafkaCluster(NUM_BROKERS, BROKER_CONFIG);

    private static final String SUBTOPOLOGY_ID = "0";
    private static final int HEARTBEAT_INTERVAL_MS = 500;
    private static final long WAIT_MS = 60_000L;
    private static final int RECORDS_PER_PARTITION = 200;
    private static final int RESTORE_BUDGET = 20;

    private static Admin admin;

    private final List<Instance> instances = new ArrayList<>();
    private String appId;
    private String inputTopic;
    private String storeName;
    private String changelogTopic;
    private int numPartitions;

    @BeforeAll
    public static void startCluster() throws IOException {
        CLUSTER.start();
        admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, CLUSTER.bootstrapServers()));
    }

    @AfterAll
    public static void closeCluster() {
        admin.close();
        CLUSTER.stop();
    }

    @AfterEach
    public void tearDown() {
        for (final Instance instance : instances) {
            instance.gate.open();
            instance.stall.release();
            instance.streams.close(Duration.ofSeconds(30));
        }
        instances.clear();
    }

    @Test
    public void shouldReportTheOffsetsOfAWarmupTaskAsSoonAsItIsCaughtUp(final TestInfo testInfo) throws Exception {
        setUp(testInfo, 2);
        final Instance a = startOwnerOfAllTasks();
        // Far longer than the test waits, so the interval never elapses and cannot be what reports the offsets.
        CLUSTER.setGroupTaskOffsetInterval(appId, 300_000);

        final Instance b = startInstance("b", RESTORE_BUDGET);
        final int task = awaitStagedMigration(a, b);

        // The warm-up task catches up only now, long after the offsets it reported when it was assigned. Only the
        // client reporting a caught-up warm-up task on the next heartbeat lets the broker promote it in time.
        b.gate.open();
        waitForGroup("the warm-up task " + task + " to be promoted to active on b", group ->
            activeTasks(group, b).equals(Set.of(task)) && warmupTasks(group, b).isEmpty());
    }

    @Test
    public void shouldReportThatAnActiveTaskFinishedRestoringOnTheNextHeartbeat(final TestInfo testInfo) throws Exception {
        setUp(testInfo, 2);
        final Instance a = startOwnerOfAllTasks();
        instances.remove(a);
        a.streams.close(Duration.ofSeconds(30));

        // b takes over both tasks cold, and its gate holds both restores behind.
        final Instance b = startInstance("b", RESTORE_BUDGET);
        waitForGroup("the broker to learn that b is restoring an active task", group -> {
            final StreamsGroupMemberDescription member = member(group, b);
            if (member == null) {
                return false;
            }
            final Set<Integer> reported = member.taskOffsets().stream()
                .map(StreamsGroupMemberDescription.TaskOffset::partition)
                .collect(Collectors.toSet());
            reported.retainAll(partitions(member.assignment().activeTasks()));
            return !reported.isEmpty();
        });

        // Far longer than the test waits, so the interval never elapses and cannot be what reports the finished
        // restores. Only the client reporting a finished restore on the next heartbeat lets the broker learn of it.
        CLUSTER.setGroupTaskOffsetInterval(appId, 300_000);
        b.gate.open();
        awaitRestoreEnd(b, 0, 1);
        awaitRestoreEnd(b, 1, 1);
        awaitNoActiveTaskReportedAsRestoring();
    }

    @Test
    public void shouldGateWarmupPromotionOnAcceptableRecoveryLag(final TestInfo testInfo) throws Exception {
        setUp(testInfo, 2);
        final long acceptableRecoveryLag = RESTORE_BUDGET / 4;
        CLUSTER.setGroupAcceptableRecoveryLag(appId, acceptableRecoveryLag);
        final Instance a = startOwnerOfAllTasks();

        final Instance b = startInstance("b", RESTORE_BUDGET);
        final int task = awaitStagedMigration(a, b);
        // A warm-up task reports its end offset as Long.MAX_VALUE until it has restored its first batch, and the broker
        // treats that as an unknown lag. The task would be withheld for that reason alone, so wait until the reported
        // offset covers the restore budget and the end offset is known.
        waitForGroup("the broker to learn how far behind the warm-up task " + task + " is", group -> {
            final StreamsGroupMemberDescription member = member(group, b);
            if (member == null) {
                return false;
            }
            final long offset = reportedOffset(member.taskOffsets(), task);
            final long endOffset = reportedOffset(member.taskEndOffsets(), task);
            return offset >= RESTORE_BUDGET
                && endOffset != -1L && endOffset != Long.MAX_VALUE
                && endOffset - offset > acceptableRecoveryLag;
        });

        // The lag is known and above the threshold, so the task stays where it is.
        assertHolds("the warm-up task " + task + " to be withheld from b", Duration.ofSeconds(5), group ->
            warmupTasks(group, b).equals(Set.of(task)) && activeTasks(group, a).contains(task));

        // The gate still holds the warm-up task at the same lag, so it is only the raised threshold that promotes it.
        CLUSTER.setGroupAcceptableRecoveryLag(appId, 1_000_000L);
        waitForGroup("the warm-up task " + task + " to be promoted to active on b", group ->
            activeTasks(group, b).equals(Set.of(task)) && !activeTasks(group, a).contains(task));
    }

    @Test
    public void shouldWarmUpOneMigrationAtATimeWhenTwoMembersJoinAtOnce(final TestInfo testInfo) throws Exception {
        setUp(testInfo, 3);
        CLUSTER.setGroupNumWarmupReplicas(appId, 1);
        final Instance a = startOwnerOfAllTasks();

        final Instance b = startInstance("b", RESTORE_BUDGET);
        final Instance c = startInstance("c", RESTORE_BUDGET);
        // Both joiners are to take over a task, but with a budget of one warm-up task only one of the migrations is
        // warmed up, and the other waits with its task still running on a.
        waitForGroup("one of the two migrations to be warmed up, and the other to wait", group -> isStable(group, 3)
            && targetActiveTasks(group, b).size() == 1
            && targetActiveTasks(group, c).size() == 1
            && activeTasks(group, a).size() == 3
            && totalWarmupTasks(group) == 1);
        assertHolds("the waiting migration not to be warmed up while the budget is spent", Duration.ofSeconds(5), group ->
            totalWarmupTasks(group) == 1 && activeTasks(group, a).size() == 3);

        b.gate.open();
        c.gate.open();
        final AtomicInteger maxWarmupTasksWhenStable = new AtomicInteger();
        waitForGroup("both migrations to complete", group -> {
            if (isStable(group, 3)) {
                maxWarmupTasksWhenStable.accumulateAndGet(totalWarmupTasks(group), Math::max);
            }
            return isStable(group, 3)
                && activeTasks(group, a).size() == 1
                && activeTasks(group, b).equals(targetActiveTasks(group, b))
                && activeTasks(group, c).equals(targetActiveTasks(group, c))
                && totalWarmupTasks(group) == 0;
        });
        assertTrue(maxWarmupTasksWhenStable.get() <= 1, "the group ran " + maxWarmupTasksWhenStable.get() + " warm-up tasks at once");
        // Both joiners took over a warmed-up task: the waiting migration was warmed up once the first one freed the
        // budget, rather than moving cold.
        final StreamsGroupDescription converged = describeGroup();
        assertTookOverWarmedUpTask(b, single(activeTasks(converged, b)));
        assertTookOverWarmedUpTask(c, single(activeTasks(converged, c)));
    }

    @Test
    public void shouldGiveUpAWarmupTaskTheTargetAssignmentNoLongerWantsOnScaleIn(final TestInfo testInfo) throws Exception {
        setUp(testInfo, 4);
        final Instance a = startInstance("a");
        final Instance b = startInstance("b");
        waitForGroup("each instance to own two active tasks", group -> isStable(group, 2)
            && activeTasks(group, a).size() == 2 && activeTasks(group, b).size() == 2 && totalWarmupTasks(group) == 0);
        produceAndAwaitChangelog();
        awaitNoActiveTaskReportedAsRestoring();

        final Instance c = startInstance("c", RESTORE_BUDGET);
        final AtomicReference<Integer> warmupTask = new AtomicReference<>();
        waitForGroup("c to warm up one task", group -> {
            if (!isStable(group, 3) || !activeTasks(group, c).isEmpty() || warmupTasks(group, c).size() != 1) {
                return false;
            }
            warmupTask.set(single(warmupTasks(group, c)));
            return true;
        });
        final int task = warmupTask.get();
        final StreamsGroupDescription beforeScaleIn = describeGroup();
        final Instance owner = activeTasks(beforeScaleIn, a).contains(task) ? a : b;
        final Instance leaver = owner == a ? b : a;
        final Set<Integer> tasksOfOwner = activeTasks(beforeScaleIn, owner);
        final Set<Integer> tasksOfLeaver = activeTasks(beforeScaleIn, leaver);
        final int restoresByOwner = owner.restoreEnds(task);

        // With the leaver gone, the owner is no longer over its share and keeps the task it was to hand to c, while c
        // takes over the leaver's tasks instead. So the warm-up task on c is given up rather than promoted.
        leaver.streams.close(Duration.ofSeconds(30));
        instances.remove(leaver);
        waitForGroup("c to give up the warm-up task " + task + " and take over the leaver's tasks", group -> isStable(group, 2)
            && targetActiveTasks(group, c).equals(tasksOfLeaver)
            && activeTasks(group, c).equals(tasksOfLeaver)
            && activeTasks(group, owner).equals(tasksOfOwner)
            && totalWarmupTasks(group) == 0);
        TestUtils.waitForCondition(
            () -> c.standbySuspensionsByTask.containsKey(task),
            WAIT_MS,
            () -> "c never closed the warm-up task " + task
        );
        assertEquals(StandbyUpdateListener.SuspendReason.MIGRATED, c.standbySuspensionsByTask.get(task),
            "c should have given up the warm-up task " + task + " rather than promoted it");
        assertEquals(restoresByOwner, owner.restoreEnds(task), "the owner should have kept running " + task + " throughout");
    }

    @Test
    public void shouldMoveTasksColdWhenWarmupTasksAreDisabled(final TestInfo testInfo) throws Exception {
        setUp(testInfo, 2);
        CLUSTER.setGroupNumWarmupReplicas(appId, 0);
        final Instance a = startOwnerOfAllTasks();

        final Instance b = startInstance("b");
        final AtomicBoolean sawWarmupTask = new AtomicBoolean();
        waitForGroup("b to take over a task", group -> {
            sawWarmupTask.compareAndSet(false, totalWarmupTasks(group) > 0);
            return isStable(group, 2) && activeTasks(group, a).size() == 1 && activeTasks(group, b).size() == 1;
        });

        assertFalse(sawWarmupTask.get(), "no warm-up task should be assigned with warm-up tasks disabled");
        final int movedTask = single(activeTasks(describeGroup(), b));
        awaitRestoreEnd(b, movedTask, 1);
        assertEquals(changelogSizes().get(movedTask), b.totalRestoredByTask.get(movedTask),
            "b should have taken over " + movedTask + " cold, restoring all of it from the changelog");
    }

    @Test
    public void shouldPromoteAWarmupTaskThatHasNothingToRestore(final TestInfo testInfo) throws Exception {
        setUp(testInfo, 2);
        final Instance a = startInstance("a");
        waitForGroup("a to own all tasks", group -> isStable(group, 1) && activeTasks(group, a).size() == numPartitions);
        awaitNoActiveTaskReportedAsRestoring();

        // Nothing is produced, so the changelog is empty, and the warm-up task restores no batch to learn its end
        // offset from. It is caught up once its restore consumer has reached the end of the empty changelog.
        final Instance b = startInstance("b");
        waitForGroup("b to take over a task", group -> isStable(group, 2)
            && activeTasks(group, a).size() == 1
            && activeTasks(group, b).size() == 1
            && totalWarmupTasks(group) == 0);
        final int movedTask = single(activeTasks(describeGroup(), b));
        assertEquals(1, b.standbyUpdateStarts(movedTask), "b should have warmed up " + movedTask + " before taking it over");
        TestUtils.waitForCondition(
            () -> b.standbySuspensionsByTask.containsKey(movedTask),
            WAIT_MS,
            () -> "b's warm-up task " + movedTask + " was never suspended"
        );
        assertEquals(StandbyUpdateListener.SuspendReason.PROMOTED, b.standbySuspensionsByTask.get(movedTask),
            "b should have turned its warm-up task " + movedTask + " into the active task in place");
    }

    @Test
    public void shouldWarmUpATaskWhoseOwnerFinishedRestoringItWhileItsStreamThreadIsBusy(final TestInfo testInfo) throws Exception {
        setUp(testInfo, 2);
        // Only task 1 has state. The task assignor keeps task 0 on its owner and moves task 1 to a joining member.
        final int runningTask = 0;
        final int restoringTask = 1;
        fillChangelog(restoringTask);

        final Instance a = startInstance("a", RESTORE_BUDGET);
        waitForGroup("the broker to learn that a is restoring " + restoringTask + " behind its gate", group ->
            isBehind(member(group, a), restoringTask));

        // a runs task 0, which has nothing to restore. A record of task 0 blocks a's stream thread in the store, as a
        // record that takes long to process would.
        a.stall.arm(runningTask);
        produceToPartition(runningTask, RECORDS_PER_PARTITION);
        a.stall.awaitStalled();

        a.gate.open();
        awaitRestoreEnd(a, restoringTask, 1);
        waitForGroup("the broker to learn that a's restore of " + restoringTask + " is no longer behind", group ->
            !isBehind(member(group, a), restoringTask));

        // a has restored task 1 completely, so its migration to b has to be warmed up on b.
        final Instance b = startInstance("b");
        waitForGroup("the refiner to move " + restoringTask + " to b", group -> member(group, b) != null
            && (warmupTasks(group, b).contains(restoringTask) || !activeTasks(group, a).contains(restoringTask)));
        a.stall.release();

        waitForGroup("b to take over " + restoringTask, group -> isStable(group, 2)
            && activeTasks(group, a).equals(Set.of(runningTask))
            && activeTasks(group, b).equals(Set.of(restoringTask))
            && totalWarmupTasks(group) == 0);
        assertEquals(1, b.standbyUpdateStarts(restoringTask),
            "b should have warmed up " + restoringTask + ", which a had restored, before taking it over");
    }

    @Test
    public void shouldKeepAWarmupTaskThroughACoordinatorFailover(final TestInfo testInfo) throws Exception {
        setUp(testInfo, 2, appIdWithCoordinatorOffTheControllers(testInfo));
        final Instance a = startOwnerOfAllTasks();

        final Instance b = startInstance("b", RESTORE_BUDGET);
        final int task = awaitStagedMigration(a, b);

        // The coordinator holds the intermediate assignment and the reported offsets in memory only, so the new
        // coordinator derives the intermediate assignment again from the members' persisted current assignments, and
        // knows no lag until the members report their offsets to it. b has to keep its warm-up task through that.
        final int coordinator = describeGroup().coordinator().id();
        assertFalse(CLUSTER.controllerNodeIds().contains(coordinator), "the group coordinator is on a controller node");
        CLUSTER.restartBroker(coordinator);
        waitForGroup("the group to fail over with the warm-up task " + task + " still on b", group -> isStable(group, 2)
            && group.coordinator().id() != coordinator
            && warmupTasks(group, b).equals(Set.of(task))
            && activeTasks(group, a).contains(task));

        b.gate.open();
        waitForGroup("the warm-up task " + task + " to be promoted to active on b", group -> isStable(group, 2)
            && activeTasks(group, b).equals(Set.of(task))
            && !activeTasks(group, a).contains(task)
            && totalWarmupTasks(group) == 0);
        assertTookOverWarmedUpTask(b, task);
        assertEquals(1, b.standbyUpdateStarts(task), "b should have kept its warm-up task open across the failover");
    }

    @Test
    public void shouldContinueRestoringFromAWarmupTaskWhenTheActiveOwnerLeaves(final TestInfo testInfo) throws Exception {
        setUp(testInfo, 2);
        final Instance a = startOwnerOfAllTasks();

        final Instance b = startInstance("b", RESTORE_BUDGET);
        final int task = awaitStagedMigration(a, b);
        final int otherTask = task == 0 ? 1 : 0;
        final long restoredByWarmup = b.gate.delivered.get();

        // With its owner gone, the task runs nowhere, and no caught-up copy of it exists, so the refiner grants the task
        // to b right away, and b turns its warm-up task into the active task in place.
        instances.remove(a);
        a.streams.close(Duration.ofSeconds(30));
        waitForGroup("b to take over both tasks", group -> isStable(group, 1)
            && activeTasks(group, b).equals(Set.of(0, 1))
            && totalWarmupTasks(group) == 0);

        // Only open the gate once b restores the task as an active task. Until b has turned the warm-up task into the
        // active task, an open gate would let the warm-up task itself catch up.
        TestUtils.waitForCondition(
            () -> b.restoreStartingOffsetByTask.containsKey(task),
            WAIT_MS,
            () -> "b never started restoring " + task + " as an active task"
        );
        assertEquals(StandbyUpdateListener.SuspendReason.PROMOTED, b.standbySuspensionsByTask.get(task),
            "b should have turned its warm-up task " + task + " into the active task in place");
        b.gate.open();
        final Map<Integer, Long> changelogSizes = changelogSizes();
        // The active task continues from where the warm-up task stopped, rather than restoring from the start.
        assertEquals(restoredByWarmup, b.restoreStartingOffsetByTask.get(task),
            "b should have continued restoring " + task + " from where its warm-up task stopped");
        awaitRestoreEnd(b, task, 1);
        assertEquals(changelogSizes.get(task) - restoredByWarmup, b.totalRestoredByTask.get(task),
            "b should have restored only what its warm-up task " + task + " had not");
        // The other task had no copy anywhere, so b restores all of it.
        awaitRestoreEnd(b, otherTask, 1);
        assertEquals(changelogSizes.get(otherTask), b.totalRestoredByTask.get(otherTask),
            "b should have restored all of " + otherTask);
    }

    @Test
    public void shouldNeverRunATaskTwiceWithMembersOfSeveralStreamThreads(final TestInfo testInfo) throws Exception {
        setUp(testInfo, 4);
        final Instance a = startOwnerOfAllTasks();

        final Instance b = startInstance("b", RESTORE_BUDGET, 2);
        // Each of b's two stream threads is a separate group member, and each is to take over one of a's tasks.
        waitForGroup("each of b's threads to warm up one task", group -> isStable(group, 3)
            && members(group, b).stream().allMatch(member -> partitions(member.assignment().warmupTasks()).size() == 1)
            && warmupTasks(group, b).size() == 2
            && activeTasks(group, a).size() == 4);

        b.gate.open();
        waitForGroup("b's threads to take over their tasks", group -> isStable(group, 3)
            && members(group, b).stream().allMatch(member -> partitions(member.assignment().activeTasks()).size() == 1)
            && activeTasks(group, a).size() == 2
            && totalWarmupTasks(group) == 0);
        final Set<Integer> tasksOfB = activeTasks(describeGroup(), b);
        for (final int task : tasksOfB) {
            assertTookOverWarmedUpTask(b, task);
        }

        // The remaining thread takes over the removed thread's task. Its process ran the task, but the state lived
        // in the removed thread's in-memory store, so the remaining thread restores it from scratch. Handing that
        // state over between the threads of a process is KAFKA-21090.
        final Map<Integer, String> storeHoldersBeforeRemoval = new HashMap<>(b.storeHolders);
        final String removedThread = b.streams.removeStreamThread().orElseThrow();
        final int movedTask = single(storeHoldersBeforeRemoval.entrySet().stream()
            .filter(holder -> holder.getValue().equals(removedThread))
            .map(Map.Entry::getKey)
            .collect(Collectors.toSet()));
        waitForGroup("b's remaining thread to take over both of b's tasks", group -> isStable(group, 2)
            && members(group, b).size() == 1
            && activeTasks(group, b).equals(tasksOfB));
        awaitRestoreEnd(b, movedTask, 2);
        assertEquals(changelogSizes().get(movedTask), b.totalRestoredByTask.get(movedTask),
            "b's remaining thread should have restored all of " + movedTask);
        assertNull(b.storeOpenedTwice.get(), "b should never have run a task on two threads at once");
    }

    /**
     * Waits until the broker no longer takes any active task to be restoring. A client reports the changelog offsets of
     * an active task while it restores it, and reports that the restore has finished on its next heartbeat. Until then
     * the refiner sees no caught-up state on the owner to protect and moves the task without warming it up.
     */
    private void awaitNoActiveTaskReportedAsRestoring() throws InterruptedException {
        waitForGroup("the broker to learn that all active tasks are running", group -> group.members().stream()
            .allMatch(member -> {
                final Set<Integer> reported = member.taskOffsets().stream()
                    .map(StreamsGroupMemberDescription.TaskOffset::partition)
                    .collect(Collectors.toSet());
                reported.retainAll(partitions(member.assignment().activeTasks()));
                return reported.isEmpty();
            }));
    }

    /**
     * Waits for the refiner to stage the migration of one of the owner's tasks to the joiner behind a warm-up task, and
     * for the joiner's gate to hold the warm-up task behind, and returns that task.
     */
    private int awaitStagedMigration(final Instance owner, final Instance joiner) throws InterruptedException {
        final AtomicReference<Integer> warmupTask = new AtomicReference<>();
        waitForGroup("a warm-up task to be assigned to " + joiner.name, group -> {
            if (!isStable(group, 2) || !activeTasks(group, joiner).isEmpty() || warmupTasks(group, joiner).size() != 1) {
                return false;
            }
            warmupTask.set(single(warmupTasks(group, joiner)));
            return activeTasks(group, owner).contains(warmupTask.get());
        });
        TestUtils.waitForCondition(
            () -> joiner.gate.delivered.get() >= RESTORE_BUDGET,
            WAIT_MS,
            () -> joiner.name + " restored only " + joiner.gate.delivered.get() + " records before the gate closed"
        );
        return warmupTask.get();
    }

    /**
     * Asserts that the instance took over the active task from a warm-up task, ie, that its first restore of the task
     * ended with nothing restored. The broker shows the instance owning the task before that restore ends, so this
     * waits for the end first; Kafka Streams ends the restore of a recycled task with nothing to restore too, so the
     * wait always ends.
     */
    private static void assertTookOverWarmedUpTask(final Instance instance, final int task) throws InterruptedException {
        awaitRestoreEnd(instance, task, 1);
        assertEquals(0L, instance.totalRestoredByTask.get(task), instance.name + " should have taken over a warmed-up task " + task);
    }

    /**
     * Waits until the instance's restores of the active task have ended the given number of times.
     */
    private static void awaitRestoreEnd(final Instance instance, final int task, final int restoreEnds) throws InterruptedException {
        TestUtils.waitForCondition(
            () -> instance.restoreEnds(task) >= restoreEnds,
            WAIT_MS,
            () -> instance.name + " finished restoring its active task " + task + " only " + instance.restoreEnds(task)
                + " times, expected " + restoreEnds
        );
    }

    /**
     * Starts the instance "a", waits until it owns all tasks, and fills the changelog. Waits also until the broker no
     * longer takes any of the tasks to be restoring, so that a later migration of them is staged behind a warm-up task.
     */
    private Instance startOwnerOfAllTasks() throws Exception {
        final Instance a = startInstance("a");
        waitForGroup("a to own all tasks", group -> isStable(group, 1) && activeTasks(group, a).size() == numPartitions);
        produceAndAwaitChangelog();
        awaitNoActiveTaskReportedAsRestoring();
        return a;
    }

    private void setUp(final TestInfo testInfo, final int numPartitions) throws InterruptedException {
        setUp(testInfo, numPartitions, "appId_" + System.currentTimeMillis() + "_" + safeUniqueTestName(testInfo));
    }

    private void setUp(final TestInfo testInfo, final int numPartitions, final String appId) throws InterruptedException {
        final String testId = safeUniqueTestName(testInfo);
        this.numPartitions = numPartitions;
        this.appId = appId;
        inputTopic = "input" + testId;
        storeName = "store" + testId;
        changelogTopic = appId + "-" + storeName + "-changelog";

        CLUSTER.createTopic(inputTopic, numPartitions, NUM_BROKERS);
        CLUSTER.createTopic(changelogTopic, numPartitions, NUM_BROKERS, Map.of(TopicConfig.CLEANUP_POLICY_CONFIG, TopicConfig.CLEANUP_POLICY_COMPACT));
        // Refinement steps only advance on heartbeats, so short heartbeats keep the tests fast.
        CLUSTER.setGroupHeartbeatInterval(appId, HEARTBEAT_INTERVAL_MS);
        // The shortest interval allowed, so that the broker learns quickly how far a restore that a gate holds behind
        // has come, which only the periodic report delivers.
        CLUSTER.setGroupTaskOffsetInterval(appId, GroupCoordinatorConfig.STREAMS_GROUP_MIN_TASK_OFFSET_INTERVAL_MS_DEFAULT);
        CLUSTER.setGroupStreamsInitialRebalanceDelay(appId, 0);
    }

    private Instance startInstance(final String name) {
        return startInstance(name, Long.MAX_VALUE);
    }

    private Instance startInstance(final String name, final long restoreBudget) {
        return startInstance(name, restoreBudget, 1);
    }

    private Instance startInstance(final String name, final long restoreBudget, final int numThreads) {
        final Instance instance = new Instance(name, restoreBudget, numThreads);
        instances.add(instance);
        instance.streams.start();
        return instance;
    }

    private Properties streamsProperties(final String name, final int numThreads) {
        return mkObjectProperties(
            mkMap(
                mkEntry(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, CLUSTER.bootstrapServers()),
                mkEntry(StreamsConfig.APPLICATION_ID_CONFIG, appId),
                mkEntry(StreamsConfig.CLIENT_ID_CONFIG, clientIdPrefix(name)),
                mkEntry(StreamsConfig.STATE_DIR_CONFIG, TestUtils.tempDirectory().getPath()),
                mkEntry(StreamsConfig.GROUP_PROTOCOL_CONFIG, GroupProtocol.STREAMS.name().toLowerCase(Locale.getDefault())),
                mkEntry(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, 100L),
                mkEntry(StreamsConfig.NUM_STREAM_THREADS_CONFIG, numThreads),
                mkEntry(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.StringSerde.class.getName()),
                mkEntry(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.StringSerde.class.getName())
            )
        );
    }

    private String clientIdPrefix(final String name) {
        return appId + "-" + name;
    }

    private void produceAndAwaitChangelog() throws Exception {
        final int numRecords = numPartitions * RECORDS_PER_PARTITION;
        final List<KeyValue<String, String>> records = IntStream.range(0, numRecords)
            .mapToObj(i -> KeyValue.pair(String.valueOf(i), "value" + i))
            .collect(Collectors.toList());
        IntegrationTestUtils.produceKeyValuesSynchronously(
            inputTopic,
            records,
            TestUtils.producerConfig(CLUSTER.bootstrapServers(), StringSerializer.class, StringSerializer.class),
            CLUSTER.time
        );

        final Map<TopicPartition, OffsetSpec> latest = IntStream.range(0, numPartitions).boxed()
            .collect(Collectors.toMap(p -> new TopicPartition(changelogTopic, p), p -> OffsetSpec.latest()));
        final AtomicLong changelogSize = new AtomicLong();
        TestUtils.waitForCondition(
            () -> {
                changelogSize.set(admin.listOffsets(latest).all().get().values().stream()
                    .mapToLong(info -> info.offset())
                    .sum());
                return changelogSize.get() == numRecords;
            },
            WAIT_MS,
            () -> "The changelog holds " + changelogSize.get() + " of " + numRecords + " records"
        );
    }

    /**
     * Fills the changelog of the task, and no other, through an instance that owns all tasks and is closed afterwards.
     */
    private void fillChangelog(final int task) throws Exception {
        final Instance filler = startInstance("filler");
        waitForGroup("filler to own all tasks", group -> isStable(group, 1) && activeTasks(group, filler).size() == numPartitions);
        produceToPartition(task, RECORDS_PER_PARTITION);
        TestUtils.waitForCondition(
            () -> changelogSizes().get(task) == RECORDS_PER_PARTITION,
            WAIT_MS,
            () -> "The changelog of " + task + " never filled up"
        );
        instances.remove(filler);
        filler.streams.close(Duration.ofSeconds(30));
    }

    private void produceToPartition(final int partition, final int numRecords) {
        final List<KeyValueTimestamp<String, String>> records = IntStream.range(0, numRecords)
            .mapToObj(i -> new KeyValueTimestamp<>(partition + "-" + i, "value" + i, CLUSTER.time.milliseconds()))
            .collect(Collectors.toList());
        IntegrationTestUtils.produceSynchronously(
            TestUtils.producerConfig(CLUSTER.bootstrapServers(), StringSerializer.class, StringSerializer.class),
            false,
            inputTopic,
            Optional.of(partition),
            records
        );
    }

    /**
     * Whether the broker takes the member to be restoring the task with a known lag above zero.
     */
    private static boolean isBehind(final StreamsGroupMemberDescription member, final int task) {
        if (member == null) {
            return false;
        }
        final long offset = reportedOffset(member.taskOffsets(), task);
        final long endOffset = reportedOffset(member.taskEndOffsets(), task);
        return offset != -1L && endOffset != -1L && endOffset != Long.MAX_VALUE && endOffset > offset;
    }

    /**
     * The number of records in each partition of the changelog, by task.
     */
    private Map<Integer, Long> changelogSizes() throws Exception {
        final Map<TopicPartition, OffsetSpec> latest = IntStream.range(0, numPartitions).boxed()
            .collect(Collectors.toMap(p -> new TopicPartition(changelogTopic, p), p -> OffsetSpec.latest()));
        return admin.listOffsets(latest).all().get().entrySet().stream()
            .collect(Collectors.toMap(entry -> entry.getKey().partition(), entry -> entry.getValue().offset()));
    }

    /**
     * An application ID whose group coordinator is on a broker that does not also run the cluster's controller, so
     * that the coordinator can be failed over by restarting that broker without taking the metadata quorum down.
     */
    private String appIdWithCoordinatorOffTheControllers(final TestInfo testInfo) throws Exception {
        // Looking the coordinator up creates the offsets topic if it does not exist yet.
        TestUtils.waitForCondition(
            () -> {
                try {
                    admin.describeStreamsGroups(List.of("coordinator-lookup")).all().get();
                } catch (final ExecutionException expected) {
                    // The group does not exist, which is fine: only the lookup of its coordinator matters.
                }
                return admin.listTopics(new ListTopicsOptions().listInternal(true)).names().get().contains(Topic.GROUP_METADATA_TOPIC_NAME);
            },
            WAIT_MS,
            "the offsets topic was never created"
        );
        final List<TopicPartitionInfo> offsetsPartitions = admin.describeTopics(List.of(Topic.GROUP_METADATA_TOPIC_NAME))
            .allTopicNames().get().get(Topic.GROUP_METADATA_TOPIC_NAME).partitions();
        final Set<Integer> controllers = CLUSTER.controllerNodeIds();
        final String base = "appId_" + System.currentTimeMillis() + "_" + safeUniqueTestName(testInfo);
        for (int attempt = 0; attempt < 100; attempt++) {
            final String candidate = base + "_" + attempt;
            // Assumes the group coordinator's mapping of a group to its offsets partition
            // (GroupCoordinatorService#partitionFor), and that the partition's current leader is the coordinator.
            final int partitionId = Utils.abs(candidate.hashCode()) % offsetsPartitions.size();
            final TopicPartitionInfo partition = offsetsPartitions.stream()
                .filter(info -> info.partition() == partitionId)
                .findFirst()
                .orElseThrow();
            if (partition.leader() != null && !controllers.contains(partition.leader().id())) {
                return candidate;
            }
        }
        throw new AssertionError("No application ID maps to a group coordinator off the controllers " + controllers);
    }

    private StreamsGroupDescription describeGroup() throws InterruptedException {
        try {
            return admin.describeStreamsGroups(List.of(appId)).describedGroups().get(appId).get();
        } catch (final ExecutionException e) {
            throw new RuntimeException(e);
        }
    }

    private void waitForGroup(final String description, final Predicate<StreamsGroupDescription> condition) throws InterruptedException {
        final AtomicReference<StreamsGroupDescription> lastDescribed = new AtomicReference<>();
        TestUtils.waitForCondition(
            () -> {
                final StreamsGroupDescription group = describeGroup();
                lastDescribed.set(group);
                return condition.test(group);
            },
            WAIT_MS,
            () -> "Timed out waiting for " + description + ". Last described group: " + lastDescribed.get()
        );
    }

    private void assertHolds(final String description,
                             final Duration duration,
                             final Predicate<StreamsGroupDescription> condition) throws InterruptedException {
        final long deadline = System.currentTimeMillis() + duration.toMillis();
        while (System.currentTimeMillis() < deadline) {
            final StreamsGroupDescription group = describeGroup();
            assertTrue(condition.test(group), "Expected " + description + ", but the group is " + group);
            Utils.sleep(HEARTBEAT_INTERVAL_MS / 2);
        }
    }

    private static boolean isStable(final StreamsGroupDescription group, final int numMembers) {
        return group.groupState() == GroupState.STABLE && group.members().size() == numMembers;
    }

    private StreamsGroupMemberDescription member(final StreamsGroupDescription group, final Instance instance) {
        final String prefix = clientIdPrefix(instance.name) + "-";
        return group.members().stream()
            .filter(member -> member.clientId().startsWith(prefix))
            .findFirst()
            .orElse(null);
    }

    /**
     * The members of the instance, one per stream thread.
     */
    private List<StreamsGroupMemberDescription> members(final StreamsGroupDescription group, final Instance instance) {
        final String prefix = clientIdPrefix(instance.name) + "-";
        return group.members().stream()
            .filter(member -> member.clientId().startsWith(prefix))
            .collect(Collectors.toList());
    }

    private Set<Integer> activeTasks(final StreamsGroupDescription group, final Instance instance) {
        return tasks(group, instance, member -> member.assignment().activeTasks());
    }

    private Set<Integer> warmupTasks(final StreamsGroupDescription group, final Instance instance) {
        return tasks(group, instance, member -> member.assignment().warmupTasks());
    }

    private Set<Integer> targetActiveTasks(final StreamsGroupDescription group, final Instance instance) {
        return tasks(group, instance, member -> member.targetAssignment().activeTasks());
    }

    private Set<Integer> tasks(final StreamsGroupDescription group,
                               final Instance instance,
                               final Function<StreamsGroupMemberDescription, List<StreamsGroupMemberAssignment.TaskIds>> tasksOfMember) {
        final Set<Integer> tasks = new HashSet<>();
        members(group, instance).forEach(member -> tasks.addAll(partitions(tasksOfMember.apply(member))));
        return tasks;
    }

    private static int totalWarmupTasks(final StreamsGroupDescription group) {
        return group.members().stream()
            .mapToInt(member -> partitions(member.assignment().warmupTasks()).size())
            .sum();
    }

    private static Set<Integer> partitions(final List<StreamsGroupMemberAssignment.TaskIds> taskIds) {
        final Set<Integer> partitions = new HashSet<>();
        for (final StreamsGroupMemberAssignment.TaskIds ids : taskIds) {
            assertEquals(SUBTOPOLOGY_ID, ids.subtopologyId());
            partitions.addAll(ids.partitions());
        }
        return partitions;
    }

    private static long reportedOffset(final List<StreamsGroupMemberDescription.TaskOffset> offsets, final int task) {
        return offsets.stream()
            .filter(offset -> offset.subtopologyId().equals(SUBTOPOLOGY_ID) && offset.partition() == task)
            .mapToLong(StreamsGroupMemberDescription.TaskOffset::offset)
            .findFirst()
            .orElse(-1L);
    }

    private static int single(final Set<Integer> tasks) {
        assertEquals(1, tasks.size(), "Expected exactly one task, got " + tasks);
        return tasks.iterator().next();
    }

    private final class Instance {
        private final String name;
        private final KafkaStreams streams;
        private final RestoreGate gate;
        private final ProcessingStall stall = new ProcessingStall();
        // The total an active task's restore ended with, by task. A task's changelog partition is the task's partition.
        private final Map<Integer, Long> totalRestoredByTask = new ConcurrentHashMap<>();
        // The offset the latest restore of an active task started from, by task.
        private final Map<Integer, Long> restoreStartingOffsetByTask = new ConcurrentHashMap<>();
        // How many restores of an active task have ended, by task.
        private final Map<Integer, AtomicInteger> restoreEndsByTask = new ConcurrentHashMap<>();
        // Why a standby or warm-up task last stopped being updated, by task.
        private final Map<Integer, StandbyUpdateListener.SuspendReason> standbySuspensionsByTask = new ConcurrentHashMap<>();
        // How often a standby or warm-up task started updating, by task.
        private final Map<Integer, AtomicInteger> standbyUpdateStartsByTask = new ConcurrentHashMap<>();

        // The stream thread holding each task's open store, by task.
        private final Map<Integer, String> storeHolders = new ConcurrentHashMap<>();
        private final AtomicReference<String> storeOpenedTwice = new AtomicReference<>();

        private Instance(final String name, final long restoreBudget, final int numThreads) {
            this.name = name;
            this.gate = new RestoreGate(restoreBudget);
            final StreamsBuilder builder = new StreamsBuilder();
            builder.table(inputTopic, Materialized.as(new TrackingStoreSupplier(storeName, this)));
            this.streams = new KafkaStreams(builder.build(), streamsProperties(name, numThreads), new GatedRestoreClientSupplier(gate));
            streams.setGlobalStateRestoreListener(new StateRestoreListener() {
                @Override
                public void onRestoreStart(final TopicPartition topicPartition,
                                           final String storeName,
                                           final long startingOffset,
                                           final long endingOffset) {
                    restoreStartingOffsetByTask.put(topicPartition.partition(), startingOffset);
                }

                @Override
                public void onBatchRestored(final TopicPartition topicPartition,
                                            final String storeName,
                                            final long lastBatchOffset,
                                            final long numRestored) {
                }

                @Override
                public void onRestoreEnd(final TopicPartition topicPartition,
                                         final String storeName,
                                         final long totalRestored) {
                    totalRestoredByTask.put(topicPartition.partition(), totalRestored);
                    restoreEndsByTask.computeIfAbsent(topicPartition.partition(), __ -> new AtomicInteger()).incrementAndGet();
                }
            });
            streams.setStandbyUpdateListener(new StandbyUpdateListener() {
                @Override
                public void onUpdateStart(final TopicPartition topicPartition,
                                          final String storeName,
                                          final long startingOffset) {
                    standbyUpdateStartsByTask.computeIfAbsent(topicPartition.partition(), __ -> new AtomicInteger()).incrementAndGet();
                }

                @Override
                public void onBatchLoaded(final TopicPartition topicPartition,
                                          final String storeName,
                                          final TaskId taskId,
                                          final long lastBatchOffset,
                                          final long batchSize,
                                          final long lastChangelogOffset) {
                }

                @Override
                public void onUpdateSuspended(final TopicPartition topicPartition,
                                              final String storeName,
                                              final long storeOffset,
                                              final long lastChangelogOffset,
                                              final SuspendReason reason) {
                    standbySuspensionsByTask.put(topicPartition.partition(), reason);
                }
            });
        }

        /**
         * Records that the calling stream thread opened the task's store. A process must never hold a task twice, so
         * the task's store must not be open already, on this thread or another.
         */
        private void storeOpened(final int task) {
            final String thread = Thread.currentThread().getName();
            final String holder = storeHolders.putIfAbsent(task, thread);
            if (holder != null) {
                storeOpenedTwice.compareAndSet(null, "task " + task + " was opened by " + thread + " while open on " + holder);
            }
        }

        private void storeClosed(final int task) {
            storeHolders.remove(task);
        }

        private int restoreEnds(final int task) {
            return restoreEndsByTask.getOrDefault(task, new AtomicInteger()).get();
        }

        private int standbyUpdateStarts(final int task) {
            return standbyUpdateStartsByTask.getOrDefault(task, new AtomicInteger()).get();
        }
    }

    /**
     * Supplies in-memory stores that report to their instance when a task's store is opened and closed, which happens
     * in step with the task's lifecycle. A stream thread's published task metadata does not: the thread refreshes it
     * only once all its active tasks are restored. A standby or warm-up task recycled into an active task keeps its
     * store open.
     */
    private static final class TrackingStoreSupplier implements KeyValueBytesStoreSupplier {
        private final String name;
        private final Instance instance;

        private TrackingStoreSupplier(final String name, final Instance instance) {
            this.name = name;
            this.instance = instance;
        }

        @Override
        public String name() {
            return name;
        }

        @Override
        public KeyValueStore<Bytes, byte[]> get() {
            return new InMemoryKeyValueStore(name) {
                private int task = -1;

                @Override
                public void init(final StateStoreContext stateStoreContext, final StateStore root) {
                    task = stateStoreContext.taskId().partition();
                    instance.storeOpened(task);
                    super.init(stateStoreContext, root);
                }

                @Override
                public void put(final Bytes key, final byte[] value) {
                    instance.stall.maybeBlock(task);
                    super.put(key, value);
                }

                @Override
                public void close() {
                    super.close();
                    if (task != -1) {
                        instance.storeClosed(task);
                    }
                }
            };
        }

        @Override
        public String metricsScope() {
            return "in-memory";
        }
    }

    /**
     * Blocks the stream thread that writes a record of the armed task to its store, until released. A restore writes
     * to the store without {@code put()}, so it never blocks.
     */
    private static final class ProcessingStall {
        private final AtomicInteger task = new AtomicInteger(-1);
        private final CountDownLatch stalled = new CountDownLatch(1);
        private final CountDownLatch released = new CountDownLatch(1);

        private void arm(final int task) {
            this.task.set(task);
        }

        private void maybeBlock(final int task) {
            if (this.task.get() != task) {
                return;
            }
            stalled.countDown();
            try {
                released.await();
            } catch (final InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RuntimeException(e);
            }
        }

        private void awaitStalled() throws InterruptedException {
            assertTrue(stalled.await(WAIT_MS, TimeUnit.MILLISECONDS), "the stream thread never wrote a record of task " + task.get());
        }

        private void release() {
            released.countDown();
        }
    }

    /**
     * Lets a budget of records through an instance's restore consumer and withholds the rest until opened.
     */
    private static final class RestoreGate {
        private final AtomicLong remaining;
        private final AtomicLong delivered = new AtomicLong();

        private RestoreGate(final long budget) {
            this.remaining = new AtomicLong(budget);
        }

        private void open() {
            remaining.set(Long.MAX_VALUE);
        }
    }

    /**
     * Supplies a restore consumer that honours the instance's {@link RestoreGate}. The restore consumer, unlike the
     * main consumer under the streams group protocol, is taken from the client supplier.
     */
    private static final class GatedRestoreClientSupplier implements KafkaClientSupplier {
        private final KafkaClientSupplier delegate = new DefaultKafkaClientSupplier();
        private final RestoreGate gate;

        private GatedRestoreClientSupplier(final RestoreGate gate) {
            this.gate = gate;
        }

        @Override
        public Admin getAdmin(final Map<String, Object> config) {
            return delegate.getAdmin(config);
        }

        @Override
        public Producer<byte[], byte[]> getProducer(final Map<String, Object> config) {
            return delegate.getProducer(config);
        }

        @Override
        public Consumer<byte[], byte[]> getConsumer(final Map<String, Object> config) {
            return delegate.getConsumer(config);
        }

        @Override
        public Consumer<byte[], byte[]> getRestoreConsumer(final Map<String, Object> config) {
            final Map<String, Object> gatedConfig = new HashMap<>(config);
            // One record per poll, so that a poll never overshoots the gate's budget.
            gatedConfig.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 1);
            return new GatedRestoreConsumer(gatedConfig, gate);
        }

        @Override
        public Consumer<byte[], byte[]> getGlobalConsumer(final Map<String, Object> config) {
            return delegate.getGlobalConsumer(config);
        }
    }

    /**
     * Withholds records by not polling at all, rather than by pausing partitions, which the changelog reader resumes on
     * its own.
     */
    private static final class GatedRestoreConsumer extends KafkaConsumer<byte[], byte[]> {
        private final RestoreGate gate;

        private GatedRestoreConsumer(final Map<String, Object> config, final RestoreGate gate) {
            super(config, new ByteArrayDeserializer(), new ByteArrayDeserializer());
            this.gate = gate;
        }

        @Override
        public ConsumerRecords<byte[], byte[]> poll(final Duration timeout) {
            if (gate.remaining.get() <= 0) {
                Utils.sleep(Math.min(timeout.toMillis(), 10L));
                return ConsumerRecords.empty();
            }
            final ConsumerRecords<byte[], byte[]> records = super.poll(timeout);
            gate.remaining.addAndGet(-records.count());
            gate.delivered.addAndGet(records.count());
            return records;
        }
    }
}
