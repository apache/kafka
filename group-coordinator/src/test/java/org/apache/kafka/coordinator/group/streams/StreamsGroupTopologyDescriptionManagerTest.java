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

import org.apache.kafka.common.errors.GroupIdNotFoundException;
import org.apache.kafka.common.errors.NotCoordinatorException;
import org.apache.kafka.common.message.CreateTopicsRequestData.CreatableTopic;
import org.apache.kafka.common.message.StreamsGroupDescribeResponseData;
import org.apache.kafka.common.message.StreamsGroupHeartbeatResponseData;
import org.apache.kafka.common.message.StreamsGroupTopologyDescriptionUpdateRequestData;
import org.apache.kafka.common.message.StreamsGroupTopologyDescriptionUpdateResponseData;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.requests.ApiError;
import org.apache.kafka.common.utils.MockTime;
import org.apache.kafka.common.utils.internals.LogContext;
import org.apache.kafka.coordinator.group.api.streams.StreamsGroupTopologyDescription;
import org.apache.kafka.coordinator.group.api.streams.StreamsGroupTopologyDescriptionPlugin;
import org.apache.kafka.coordinator.group.api.streams.StreamsTopologyDescriptionPermanentFailureException;
import org.apache.kafka.coordinator.group.metrics.GroupCoordinatorMetrics;
import org.apache.kafka.server.util.timer.MockTimer;
import org.apache.kafka.server.util.timer.TimerTask;

import org.junit.jupiter.api.Test;
import org.mockito.InOrder;
import org.mockito.MockedStatic;

import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

import static org.apache.kafka.common.requests.StreamsGroupDescribeResponse.TOPOLOGY_DESCRIPTION_STATUS_ERROR;
import static org.apache.kafka.common.requests.StreamsGroupDescribeResponse.TOPOLOGY_DESCRIPTION_STATUS_NOT_REQUESTED;
import static org.apache.kafka.common.requests.StreamsGroupDescribeResponse.TOPOLOGY_DESCRIPTION_STATUS_NOT_STORED;
import static org.apache.kafka.common.requests.StreamsGroupHeartbeatResponse.Status;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyDouble;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Exercises the manager's own push / cleanup-cycle / delete-groups orchestration
 * (see {@link StreamsGroupTopologyDescriptionManager#pushTopology},
 * {@link StreamsGroupTopologyDescriptionManager#runCleanupCycle} and
 * {@link StreamsGroupTopologyDescriptionManager#deleteTopologiesForDeleteGroups}) against a
 * controllable {@link TopologyDescriptionRuntime}, independent of any particular runtime
 * implementation.
 */
public class StreamsGroupTopologyDescriptionManagerTest {

    /**
     * Controllable {@link TopologyDescriptionRuntime}. Each method returns whatever future the
     * test pre-set on the matching field, defaulting to an immediately-successful no-op result,
     * and the batch methods record the group ids they were called with so tests can assert on
     * them.
     */
    private static final class MockTopologyDescriptionRuntime implements TopologyDescriptionRuntime {
        CompletableFuture<Void> validateSetTopologyResult = CompletableFuture.completedFuture(null);
        CompletableFuture<Boolean> markTopologyUncertainResult = CompletableFuture.completedFuture(true);
        CompletableFuture<Void> setStoredTopologyEpochResult = CompletableFuture.completedFuture(null);
        CompletableFuture<Void> setFailedTopologyEpochResult = CompletableFuture.completedFuture(null);
        List<CompletableFuture<Set<String>>> listGroupsNeedingCleanupBatchesResult = List.of();
        CompletableFuture<Set<String>> markTopologyUncertainBatchResult;
        CompletableFuture<Void> finalizeAfterDeleteBatchResult = CompletableFuture.completedFuture(null);
        CompletableFuture<Set<String>> groupsWithStoredTopologyDescriptionResult;

        boolean setStoredTopologyEpochCalled;
        boolean setFailedTopologyEpochCalled;
        boolean listGroupsNeedingCleanupBatchesCalled;
        Set<String> markTopologyUncertainBatchGroupIds;
        Set<String> finalizeAfterDeleteBatchGroupIds;

        @Override
        public CompletableFuture<Void> validateSetTopology(String groupId, String memberId, int topologyEpoch) {
            return validateSetTopologyResult;
        }

        @Override
        public CompletableFuture<Boolean> markTopologyUncertain(String groupId, boolean markWhenNone) {
            return markTopologyUncertainResult;
        }

        @Override
        public CompletableFuture<Void> setStoredTopologyEpoch(String groupId, int topologyEpoch) {
            setStoredTopologyEpochCalled = true;
            return setStoredTopologyEpochResult;
        }

        @Override
        public CompletableFuture<Void> setFailedTopologyEpoch(String groupId, int topologyEpoch) {
            setFailedTopologyEpochCalled = true;
            return setFailedTopologyEpochResult;
        }

        @Override
        public List<CompletableFuture<Set<String>>> listGroupsNeedingCleanupBatches() {
            listGroupsNeedingCleanupBatchesCalled = true;
            return listGroupsNeedingCleanupBatchesResult;
        }

        @Override
        public CompletableFuture<Set<String>> markTopologyUncertainBatch(Set<String> groupIds) {
            markTopologyUncertainBatchGroupIds = groupIds;
            return markTopologyUncertainBatchResult != null
                ? markTopologyUncertainBatchResult
                : CompletableFuture.completedFuture(groupIds);
        }

        @Override
        public CompletableFuture<Void> finalizeAfterDeleteBatch(Set<String> groupIds) {
            finalizeAfterDeleteBatchGroupIds = groupIds;
            return finalizeAfterDeleteBatchResult;
        }

        @Override
        public CompletableFuture<Set<String>> groupsWithStoredTopologyDescription(List<String> groupIds) {
            return groupsWithStoredTopologyDescriptionResult != null
                ? groupsWithStoredTopologyDescriptionResult
                : CompletableFuture.completedFuture(Set.copyOf(groupIds));
        }
    }

    /** Plugin whose {@code setTopology} calls all return the given result. */
    private static final class MockSetTopologyPlugin implements StreamsGroupTopologyDescriptionPlugin {
        private final CompletableFuture<Void> result;

        private MockSetTopologyPlugin(CompletableFuture<Void> result) {
            this.result = result;
        }

        @Override
        public void configure(Map<String, ?> configs) { }

        @Override
        public CompletableFuture<Void> setTopology(
            String groupId, int topologyEpoch, StreamsGroupTopologyDescription description
        ) {
            return result;
        }

        @Override
        public CompletableFuture<Void> deleteTopology(String groupId) {
            throw new UnsupportedOperationException();
        }

        @Override
        public CompletableFuture<StreamsGroupTopologyDescription> getTopology(String groupId, int topologyEpoch) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void close() { }
    }

    /** Plugin whose {@code deleteTopology} fails for exactly the given group ids, and succeeds for every other. */
    private static final class MockDeleteTopologyPlugin implements StreamsGroupTopologyDescriptionPlugin {
        private final Set<String> failingGroupIds;
        private final Set<String> deletedGroupIds = new HashSet<>();

        private MockDeleteTopologyPlugin(Set<String> failingGroupIds) {
            this.failingGroupIds = failingGroupIds;
        }

        @Override
        public void configure(Map<String, ?> configs) { }

        @Override
        public CompletableFuture<Void> setTopology(
            String groupId, int topologyEpoch, StreamsGroupTopologyDescription description
        ) {
            throw new UnsupportedOperationException();
        }

        @Override
        public CompletableFuture<Void> deleteTopology(String groupId) {
            deletedGroupIds.add(groupId);
            return failingGroupIds.contains(groupId)
                ? CompletableFuture.failedFuture(new RuntimeException("plugin delete failed"))
                : CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletableFuture<StreamsGroupTopologyDescription> getTopology(String groupId, int topologyEpoch) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void close() { }
    }

    /** Plugin that fails the test if {@code setTopology} or {@code deleteTopology} is invoked at all. */
    private static final class MockUnreachablePlugin implements StreamsGroupTopologyDescriptionPlugin {
        int closeCount;

        @Override
        public void configure(Map<String, ?> configs) { }

        @Override
        public CompletableFuture<Void> setTopology(
            String groupId, int topologyEpoch, StreamsGroupTopologyDescription description
        ) {
            throw new AssertionError("plugin.setTopology should not be called");
        }

        @Override
        public CompletableFuture<Void> deleteTopology(String groupId) {
            throw new AssertionError("plugin.deleteTopology should not be called");
        }

        @Override
        public CompletableFuture<StreamsGroupTopologyDescription> getTopology(String groupId, int topologyEpoch) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void close() {
            closeCount++;
        }
    }

    @Test
    public void testPushTopologySuccessSetsStoredEpoch() {
        MockTopologyDescriptionRuntime runtime = new MockTopologyDescriptionRuntime();
        StreamsGroupTopologyDescriptionManager manager = new StreamsGroupTopologyDescriptionManager(
            new LogContext(), Optional.of(new MockSetTopologyPlugin(CompletableFuture.completedFuture(null))),
            new MockTime(), new GroupCoordinatorMetrics(), runtime);

        StreamsGroupTopologyDescriptionUpdateResponseData response = manager.pushTopology(
            "group", "member", 5, new StreamsGroupTopologyDescriptionUpdateRequestData.TopologyDescription()
        ).join();

        assertEquals(Errors.NONE.code(), response.errorCode());
        assertTrue(runtime.setStoredTopologyEpochCalled);
        assertFalse(runtime.setFailedTopologyEpochCalled);
    }

    @Test
    public void testPushTopologyPermanentPluginFailureSetsFailedEpoch() {
        MockTopologyDescriptionRuntime runtime = new MockTopologyDescriptionRuntime();
        StreamsGroupTopologyDescriptionPlugin plugin = new MockSetTopologyPlugin(
            CompletableFuture.failedFuture(new StreamsTopologyDescriptionPermanentFailureException("rejected: too large")));
        StreamsGroupTopologyDescriptionManager manager = new StreamsGroupTopologyDescriptionManager(
            new LogContext(), Optional.of(plugin), new MockTime(), new GroupCoordinatorMetrics(), runtime);

        StreamsGroupTopologyDescriptionUpdateResponseData response = manager.pushTopology(
            "group", "member", 5, new StreamsGroupTopologyDescriptionUpdateRequestData.TopologyDescription()
        ).join();

        assertEquals(Errors.STREAMS_TOPOLOGY_DESCRIPTION_UPDATE_FAILED.code(), response.errorCode());
        assertEquals("rejected: too large", response.errorMessage());
        assertTrue(runtime.setFailedTopologyEpochCalled);
        assertFalse(runtime.setStoredTopologyEpochCalled);
    }

    @Test
    public void testPushTopologyTransientPluginFailureArmsBackoffWithoutEpochWrite() {
        MockTopologyDescriptionRuntime runtime = new MockTopologyDescriptionRuntime();
        StreamsGroupTopologyDescriptionPlugin plugin = new MockSetTopologyPlugin(
            CompletableFuture.failedFuture(new RuntimeException("transient boom")));
        StreamsGroupTopologyDescriptionManager manager = new StreamsGroupTopologyDescriptionManager(
            new LogContext(), Optional.of(plugin), new MockTime(), new GroupCoordinatorMetrics(), runtime);

        StreamsGroupTopologyDescriptionUpdateResponseData response = manager.pushTopology(
            "group", "member", 5, new StreamsGroupTopologyDescriptionUpdateRequestData.TopologyDescription()
        ).join();

        assertEquals(Errors.STREAMS_TOPOLOGY_DESCRIPTION_UPDATE_FAILED.code(), response.errorCode());
        assertEquals("transient boom", response.errorMessage());
        assertFalse(runtime.setStoredTopologyEpochCalled);
        assertFalse(runtime.setFailedTopologyEpochCalled);
        assertTrue(manager.backoff().isActive("group", 5));
    }

    @Test
    public void testPushTopologyFailsWithGroupIdNotFoundWhenMarkUncertainReturnsFalse() {
        MockTopologyDescriptionRuntime runtime = new MockTopologyDescriptionRuntime();
        runtime.markTopologyUncertainResult = CompletableFuture.completedFuture(false);
        StreamsGroupTopologyDescriptionManager manager = new StreamsGroupTopologyDescriptionManager(
            new LogContext(), Optional.of(new MockUnreachablePlugin()), new MockTime(), new GroupCoordinatorMetrics(), runtime);

        CompletableFuture<StreamsGroupTopologyDescriptionUpdateResponseData> result = manager.pushTopology(
            "group", "member", 5, new StreamsGroupTopologyDescriptionUpdateRequestData.TopologyDescription());

        CompletionException thrown = assertThrows(CompletionException.class, result::join);
        assertInstanceOf(GroupIdNotFoundException.class, thrown.getCause());
        assertFalse(runtime.setStoredTopologyEpochCalled);
    }

    @Test
    public void testPushTopologyValidateFailureShortCircuitsBeforePluginCall() {
        MockTopologyDescriptionRuntime runtime = new MockTopologyDescriptionRuntime();
        runtime.validateSetTopologyResult = CompletableFuture.failedFuture(new GroupIdNotFoundException("no such group"));
        StreamsGroupTopologyDescriptionManager manager = new StreamsGroupTopologyDescriptionManager(
            new LogContext(), Optional.of(new MockUnreachablePlugin()), new MockTime(), new GroupCoordinatorMetrics(), runtime);

        CompletableFuture<StreamsGroupTopologyDescriptionUpdateResponseData> result = manager.pushTopology(
            "group", "member", 5, new StreamsGroupTopologyDescriptionUpdateRequestData.TopologyDescription());

        CompletionException thrown = assertThrows(CompletionException.class, result::join);
        assertInstanceOf(GroupIdNotFoundException.class, thrown.getCause());
        assertFalse(manager.backoff().isActive("group", 5));
    }

    @Test
    public void testRunCleanupCycleNoOpWhenNoPluginConfigured() {
        MockTopologyDescriptionRuntime runtime = new MockTopologyDescriptionRuntime();
        StreamsGroupTopologyDescriptionManager manager = new StreamsGroupTopologyDescriptionManager(
            new LogContext(), Optional.empty(), new MockTime(), new GroupCoordinatorMetrics(), runtime);

        assertTrue(manager.runCleanupCycle().isDone());
        assertFalse(runtime.listGroupsNeedingCleanupBatchesCalled);
    }

    @Test
    public void testRunCleanupCycleMarksDeletesAndFinalizesEligibleGroup() {
        MockTopologyDescriptionRuntime runtime = new MockTopologyDescriptionRuntime();
        runtime.listGroupsNeedingCleanupBatchesResult = List.of(CompletableFuture.completedFuture(Set.of("g1")));
        MockDeleteTopologyPlugin plugin = new MockDeleteTopologyPlugin(Set.of());
        StreamsGroupTopologyDescriptionManager manager = new StreamsGroupTopologyDescriptionManager(
            new LogContext(), Optional.of(plugin),
            new MockTime(), new GroupCoordinatorMetrics(), runtime);
        // Only startCleanupCycle's running flag matters here; the timer never advances so the
        // task it schedules never fires, and this test drives runCleanupCycle directly instead.
        manager.startCleanupCycle(new MockTimer(), 1000L, manager::runCleanupCycle);

        manager.runCleanupCycle().join();

        assertEquals(Set.of("g1"), runtime.markTopologyUncertainBatchGroupIds);
        assertEquals(Set.of("g1"), plugin.deletedGroupIds);
        assertEquals(Set.of("g1"), runtime.finalizeAfterDeleteBatchGroupIds);
    }

    @Test
    public void testDeleteTopologiesForDeleteGroupsSkipsMarkWhenNoGroupsHaveStoredTopology() {
        MockTopologyDescriptionRuntime runtime = new MockTopologyDescriptionRuntime();
        runtime.groupsWithStoredTopologyDescriptionResult = CompletableFuture.completedFuture(Set.of());
        StreamsGroupTopologyDescriptionManager manager = new StreamsGroupTopologyDescriptionManager(
            new LogContext(), Optional.of(new MockUnreachablePlugin()), new MockTime(), new GroupCoordinatorMetrics(), runtime);

        Map<String, ApiError> result = manager.deleteTopologiesForDeleteGroups(List.of("g1")).join();

        assertEquals(Map.of(), result);
        assertNull(runtime.markTopologyUncertainBatchGroupIds);
    }

    @Test
    public void testDeleteTopologiesForDeleteGroupsFinalizesOnlySucceededDeletes() {
        MockTopologyDescriptionRuntime runtime = new MockTopologyDescriptionRuntime();
        runtime.groupsWithStoredTopologyDescriptionResult = CompletableFuture.completedFuture(Set.of("g1", "g2"));
        runtime.markTopologyUncertainBatchResult = CompletableFuture.completedFuture(Set.of("g1", "g2"));
        StreamsGroupTopologyDescriptionManager manager = new StreamsGroupTopologyDescriptionManager(
            new LogContext(), Optional.of(new MockDeleteTopologyPlugin(Set.of("g2"))),
            new MockTime(), new GroupCoordinatorMetrics(), runtime);

        Map<String, ApiError> result = manager.deleteTopologiesForDeleteGroups(List.of("g1", "g2")).join();

        assertTrue(result.containsKey("g2"));
        assertFalse(result.containsKey("g1"));
        assertEquals(Set.of("g1"), runtime.finalizeAfterDeleteBatchGroupIds);
    }

    @Test
    public void testDecorateHeartbeatResultNoOpWhenNoPluginConfigured() {
        MockTopologyDescriptionRuntime runtime = new MockTopologyDescriptionRuntime();
        StreamsGroupTopologyDescriptionManager manager = new StreamsGroupTopologyDescriptionManager(
            new LogContext(), Optional.empty(), new MockTime(), new GroupCoordinatorMetrics(), runtime);
        CompletableFuture<StreamsGroupHeartbeatResult> heartbeat = CompletableFuture.completedFuture(
            heartbeatResultAtEpoch(5));

        assertSame(heartbeat, manager.decorateHeartbeatResult(heartbeat, "group", 1, 0));
    }

    @Test
    public void testDecorateHeartbeatResultSetsTopologyDescriptionRequired() {
        MockTopologyDescriptionRuntime runtime = new MockTopologyDescriptionRuntime();
        StreamsGroupTopologyDescriptionManager manager = new StreamsGroupTopologyDescriptionManager(
            new LogContext(), Optional.of(new MockUnreachablePlugin()), new MockTime(), new GroupCoordinatorMetrics(), runtime);
        CompletableFuture<StreamsGroupHeartbeatResult> heartbeat = CompletableFuture.completedFuture(
            heartbeatResultAtEpoch(5));

        StreamsGroupHeartbeatResult decorated = manager.decorateHeartbeatResult(heartbeat, "group", 1, 0).join();

        assertTrue(decorated.data().topologyDescriptionRequired());
    }

    private static StreamsGroupHeartbeatResult heartbeatResultAtEpoch(int currentTopologyEpoch) {
        return new StreamsGroupHeartbeatResult(
            new StreamsGroupHeartbeatResponseData(),
            Map.<String, CreatableTopic>of(),
            currentTopologyEpoch,
            -1,
            -1);
    }

    @Test
    public void testCloseInvokesPluginCloseOnlyOnce() throws Exception {
        MockUnreachablePlugin plugin = new MockUnreachablePlugin();
        StreamsGroupTopologyDescriptionManager manager = new StreamsGroupTopologyDescriptionManager(
            new LogContext(), Optional.of(plugin), new MockTime(), new GroupCoordinatorMetrics(), new MockTopologyDescriptionRuntime());

        manager.close();
        manager.close();

        assertEquals(1, plugin.closeCount);
    }

    @Test
    public void testStopCleanupCycleNoOpWhenNotRunning() {
        StreamsGroupTopologyDescriptionManager manager = new StreamsGroupTopologyDescriptionManager(
            new LogContext(), Optional.of(new MockUnreachablePlugin()), new MockTime(), new GroupCoordinatorMetrics(),
            new MockTopologyDescriptionRuntime());

        manager.stopCleanupCycle();

        assertFalse(manager.isRunning());
        assertNull(manager.scheduledCleanupTask());
    }

    @Test
    public void testStopCleanupCycleCancelsScheduledTask() {
        StreamsGroupTopologyDescriptionManager manager = new StreamsGroupTopologyDescriptionManager(
            new LogContext(), Optional.of(new MockUnreachablePlugin()), new MockTime(), new GroupCoordinatorMetrics(),
            new MockTopologyDescriptionRuntime());
        manager.startCleanupCycle(new MockTimer(), 1000L, manager::runCleanupCycle);
        assertTrue(manager.isRunning());
        assertFalse(manager.scheduledCleanupTask().isCancelled());

        manager.stopCleanupCycle();

        assertFalse(manager.isRunning());
        assertTrue(manager.scheduledCleanupTask().isCancelled());
    }

    @Test
    public void testStartCleanupCycleRunsCycleOnTickAndReschedules() throws InterruptedException {
        var timer = new MockTimer();
        MockTopologyDescriptionRuntime runtime = spy(new MockTopologyDescriptionRuntime());
        StreamsGroupTopologyDescriptionManager manager = newManager(
            Optional.of(mock(StreamsGroupTopologyDescriptionPlugin.class)), runtime);

        manager.startCleanupCycle(timer, 1000L, manager::runCleanupCycle);
        verify(runtime, never()).listGroupsNeedingCleanupBatches();

        timer.advanceClock(1001L);
        verify(runtime, times(1)).listGroupsNeedingCleanupBatches();
        assertEquals(1, timer.size());

        timer.advanceClock(1001L);
        verify(runtime, times(2)).listGroupsNeedingCleanupBatches();
    }

    @Test
    public void testStartCleanupCycleIgnoresSecondStart() {
        var timer = new MockTimer();
        StreamsGroupTopologyDescriptionManager manager = newManager(
            Optional.of(mock(StreamsGroupTopologyDescriptionPlugin.class)), new MockTopologyDescriptionRuntime());
        manager.startCleanupCycle(timer, 1000L, manager::runCleanupCycle);
        TimerTask firstTask = manager.scheduledCleanupTask();

        manager.startCleanupCycle(timer, 1000L, manager::runCleanupCycle);

        assertSame(firstTask, manager.scheduledCleanupTask());
        assertEquals(1, timer.size());
    }

    @Test
    public void testStartCleanupCycleNoOpWhenNoPluginConfigured() {
        var timer = new MockTimer();
        StreamsGroupTopologyDescriptionManager manager = newManager(Optional.empty(), new MockTopologyDescriptionRuntime());

        manager.startCleanupCycle(timer, 1000L, manager::runCleanupCycle);

        assertFalse(manager.isRunning());
        assertNull(manager.scheduledCleanupTask());
        assertEquals(0, timer.size());
    }

    @Test
    public void testPushTopologyMarksUncertainBeforePluginSetThenSetsStoredEpoch() {
        MockTopologyDescriptionRuntime runtime = spy(new MockTopologyDescriptionRuntime());
        StreamsGroupTopologyDescriptionPlugin plugin = mock(StreamsGroupTopologyDescriptionPlugin.class);
        when(plugin.setTopology(eq("foo"), eq(3), any())).thenReturn(CompletableFuture.completedFuture(null));
        StreamsGroupTopologyDescriptionManager manager = newManager(Optional.of(plugin), runtime);

        manager.pushTopology("foo", "member", 3, new StreamsGroupTopologyDescriptionUpdateRequestData.TopologyDescription()).join();

        InOrder inOrder = inOrder(runtime, plugin);
        inOrder.verify(runtime).markTopologyUncertain("foo", true);
        inOrder.verify(plugin).setTopology(eq("foo"), eq(3), any());
        inOrder.verify(runtime).setStoredTopologyEpoch("foo", 3);
    }

    @Test
    public void testPushTopologyPluginFutureWithNullCauseIsTreatedAsTransient() {
        // CompletionException / ExecutionException can legally carry a null cause. If a
        // plugin completes its future with one of those (rare but legal), the handle()
        // callback must not NPE on cause.getMessage() — that would lose the
        // transient/permanent classification and surface UNKNOWN_SERVER_ERROR. The null
        // cause is treated as a transient failure with a generic message.
        MockTopologyDescriptionRuntime runtime = new MockTopologyDescriptionRuntime();
        StreamsGroupTopologyDescriptionPlugin plugin = mock(StreamsGroupTopologyDescriptionPlugin.class);
        when(plugin.setTopology(anyString(), anyInt(), any()))
            .thenReturn(CompletableFuture.failedFuture(new CompletionException(null)));
        StreamsGroupTopologyDescriptionManager manager = newManager(Optional.of(plugin), runtime);

        StreamsGroupTopologyDescriptionUpdateResponseData response = manager.pushTopology(
            "foo", "member", 3, new StreamsGroupTopologyDescriptionUpdateRequestData.TopologyDescription()
        ).join();

        assertEquals(Errors.STREAMS_TOPOLOGY_DESCRIPTION_UPDATE_FAILED.code(), response.errorCode());
        assertNotNull(response.errorMessage());
        assertFalse(runtime.setStoredTopologyEpochCalled);
        assertFalse(runtime.setFailedTopologyEpochCalled);
        assertTrue(manager.backoff().isActive("foo", 3));
    }

    @Test
    public void testPushTopologyPluginReturnsNullFutureIsTreatedAsPermanentFailure() {
        MockTopologyDescriptionRuntime runtime = new MockTopologyDescriptionRuntime();
        StreamsGroupTopologyDescriptionPlugin plugin = mock(StreamsGroupTopologyDescriptionPlugin.class);
        when(plugin.setTopology(anyString(), anyInt(), any())).thenReturn(null);
        StreamsGroupTopologyDescriptionManager manager = newManager(Optional.of(plugin), runtime);

        StreamsGroupTopologyDescriptionUpdateResponseData response = manager.pushTopology(
            "foo", "member", 3, new StreamsGroupTopologyDescriptionUpdateRequestData.TopologyDescription()
        ).join();

        assertEquals(Errors.STREAMS_TOPOLOGY_DESCRIPTION_UPDATE_FAILED.code(), response.errorCode());
        assertEquals("Topology description plugin failed.", response.errorMessage());
        assertTrue(runtime.setFailedTopologyEpochCalled);
        assertFalse(runtime.setStoredTopologyEpochCalled);
    }

    @Test
    public void testPushTopologyArmsBackoffWhenStoredEpochWriteFailsAfterPluginSuccess() {
        MockTopologyDescriptionRuntime runtime = new MockTopologyDescriptionRuntime();
        runtime.setStoredTopologyEpochResult = CompletableFuture.failedFuture(new RuntimeException("write failed"));
        StreamsGroupTopologyDescriptionPlugin plugin = mock(StreamsGroupTopologyDescriptionPlugin.class);
        when(plugin.setTopology(anyString(), anyInt(), any())).thenReturn(CompletableFuture.completedFuture(null));
        StreamsGroupTopologyDescriptionManager manager = newManager(Optional.of(plugin), runtime);

        CompletableFuture<StreamsGroupTopologyDescriptionUpdateResponseData> result = manager.pushTopology(
            "foo", "member", 3, new StreamsGroupTopologyDescriptionUpdateRequestData.TopologyDescription());

        CompletionException thrown = assertThrows(CompletionException.class, result::join);
        assertEquals("write failed", thrown.getCause().getMessage());
        verify(plugin, times(1)).setTopology(eq("foo"), eq(3), any());
        assertTrue(manager.backoff().isActive("foo", 3));
    }

    @Test
    public void testPushTopologyCoordinatorMovedDuringEpochWriteLeavesBackoffUntouched() {
        // The plugin succeeds, but between the plugin call and the bookkeeping write this
        // broker stops being the coordinator (NotCoordinatorException surfaces from the
        // write). The client will retry against the new coordinator, which holds no
        // back-off entry of its own; arming a broker-wide entry on this broker would leak
        // until expiry and could later suppress a legitimate solicitation if the group
        // migrates back. CoordinatorLoadInProgressException and CoordinatorNotAvailableException
        // travel the same NOOP branch — covered by one representative case to avoid
        // parameterized-test scaffolding.
        MockTopologyDescriptionRuntime runtime = new MockTopologyDescriptionRuntime();
        runtime.setStoredTopologyEpochResult = CompletableFuture.failedFuture(
            new NotCoordinatorException("Lost coordinator status between plugin success and bookkeeping write."));
        StreamsGroupTopologyDescriptionPlugin plugin = mock(StreamsGroupTopologyDescriptionPlugin.class);
        when(plugin.setTopology(anyString(), anyInt(), any())).thenReturn(CompletableFuture.completedFuture(null));
        StreamsGroupTopologyDescriptionManager manager = newManager(Optional.of(plugin), runtime);
        manager.armBackoff("foo", 3);
        StreamsGroupTopologyDescriptionBackoff.Entry entryBeforePush = manager.backoff().entry("foo");

        CompletableFuture<StreamsGroupTopologyDescriptionUpdateResponseData> result = manager.pushTopology(
            "foo", "member", 3, new StreamsGroupTopologyDescriptionUpdateRequestData.TopologyDescription());

        CompletionException thrown = assertThrows(CompletionException.class, result::join);
        assertInstanceOf(NotCoordinatorException.class, thrown.getCause());
        verify(plugin, times(1)).setTopology(eq("foo"), eq(3), any());
        assertSame(entryBeforePush, manager.backoff().entry("foo"));
    }

    @Test
    public void testPushTopologyGroupDeletedDuringEpochWriteDropsBackoffEntry() {
        // KIP-1331 race: the plugin succeeds, then the group is deleted, then the bookkeeping
        // write for StoredDescriptionTopologyEpoch fails with GroupIdNotFoundException. The
        // push has already taken effect at the plugin and the group is gone, so the back-off
        // must be dropped rather than re-armed for a now-orphan group.
        MockTopologyDescriptionRuntime runtime = new MockTopologyDescriptionRuntime();
        runtime.setStoredTopologyEpochResult = CompletableFuture.failedFuture(
            new GroupIdNotFoundException("Group deleted between plugin success and bookkeeping write."));
        StreamsGroupTopologyDescriptionPlugin plugin = mock(StreamsGroupTopologyDescriptionPlugin.class);
        when(plugin.setTopology(anyString(), anyInt(), any())).thenReturn(CompletableFuture.completedFuture(null));
        StreamsGroupTopologyDescriptionManager manager = newManager(Optional.of(plugin), runtime);
        manager.armBackoff("foo", 3);

        CompletableFuture<StreamsGroupTopologyDescriptionUpdateResponseData> result = manager.pushTopology(
            "foo", "member", 3, new StreamsGroupTopologyDescriptionUpdateRequestData.TopologyDescription());

        CompletionException thrown = assertThrows(CompletionException.class, result::join);
        assertInstanceOf(GroupIdNotFoundException.class, thrown.getCause());
        verify(plugin, times(1)).setTopology(eq("foo"), eq(3), any());
        assertNull(manager.backoff().entry("foo"));
    }

    @Test
    public void testPushTopologySuccessRecordsSetSuccessSensor() {
        StreamsGroupTopologyDescriptionPlugin plugin = mock(StreamsGroupTopologyDescriptionPlugin.class);
        when(plugin.setTopology(anyString(), anyInt(), any())).thenReturn(CompletableFuture.completedFuture(null));
        GroupCoordinatorMetrics metrics = mock(GroupCoordinatorMetrics.class);
        StreamsGroupTopologyDescriptionManager manager = newManager(
            Optional.of(plugin), new MockTopologyDescriptionRuntime(), metrics);

        manager.pushTopology("foo", "member", 3, new StreamsGroupTopologyDescriptionUpdateRequestData.TopologyDescription()).join();

        verify(metrics).recordSensor(GroupCoordinatorMetrics.STREAMS_GROUP_TOPOLOGY_DESCRIPTION_SET_SUCCESS_SENSOR_NAME);
        verify(metrics, never()).recordSensor(GroupCoordinatorMetrics.STREAMS_GROUP_TOPOLOGY_DESCRIPTION_SET_ERROR_SENSOR_NAME);
    }

    @Test
    public void testPushTopologyPermanentFailureRecordsSetErrorSensor() {
        StreamsGroupTopologyDescriptionPlugin plugin = mock(StreamsGroupTopologyDescriptionPlugin.class);
        when(plugin.setTopology(anyString(), anyInt(), any()))
            .thenReturn(CompletableFuture.failedFuture(new StreamsTopologyDescriptionPermanentFailureException("too large")));
        GroupCoordinatorMetrics metrics = mock(GroupCoordinatorMetrics.class);
        StreamsGroupTopologyDescriptionManager manager = newManager(
            Optional.of(plugin), new MockTopologyDescriptionRuntime(), metrics);

        manager.pushTopology("foo", "member", 3, new StreamsGroupTopologyDescriptionUpdateRequestData.TopologyDescription()).join();

        verify(metrics).recordSensor(GroupCoordinatorMetrics.STREAMS_GROUP_TOPOLOGY_DESCRIPTION_SET_ERROR_SENSOR_NAME);
        verify(metrics, never()).recordSensor(GroupCoordinatorMetrics.STREAMS_GROUP_TOPOLOGY_DESCRIPTION_SET_SUCCESS_SENSOR_NAME);
    }

    @Test
    public void testPushTopologyTransientFailureRecordsSetErrorSensor() {
        StreamsGroupTopologyDescriptionPlugin plugin = mock(StreamsGroupTopologyDescriptionPlugin.class);
        when(plugin.setTopology(anyString(), anyInt(), any()))
            .thenReturn(CompletableFuture.failedFuture(new RuntimeException("backend offline")));
        GroupCoordinatorMetrics metrics = mock(GroupCoordinatorMetrics.class);
        StreamsGroupTopologyDescriptionManager manager = newManager(
            Optional.of(plugin), new MockTopologyDescriptionRuntime(), metrics);

        manager.pushTopology("foo", "member", 3, new StreamsGroupTopologyDescriptionUpdateRequestData.TopologyDescription()).join();

        // A transient failure is still a failed plugin.setTopology call: it folds into set-error,
        // not a separate sensor.
        verify(metrics).recordSensor(GroupCoordinatorMetrics.STREAMS_GROUP_TOPOLOGY_DESCRIPTION_SET_ERROR_SENSOR_NAME);
        verify(metrics, never()).recordSensor(GroupCoordinatorMetrics.STREAMS_GROUP_TOPOLOGY_DESCRIPTION_SET_SUCCESS_SENSOR_NAME);
    }

    @Test
    public void testDecorateHeartbeatResultSkipsFlagForDepartingMember() {
        // A leave heartbeat carries a negative member epoch. Even though the result shows the
        // stored epoch lagging (which would otherwise solicit a push), the gate must not arm
        // the back-off or set the flag for a member on its way out.
        StreamsGroupTopologyDescriptionManager manager = newManager(
            Optional.of(mock(StreamsGroupTopologyDescriptionPlugin.class)), new MockTopologyDescriptionRuntime());

        StreamsGroupHeartbeatResult decorated = manager.decorateHeartbeatResult(
            CompletableFuture.completedFuture(heartbeatResultAtEpoch(5)), "foo", 1, -1).join();

        assertFalse(decorated.data().topologyDescriptionRequired());
        assertFalse(manager.backoff().isActive("foo", 5));
    }

    @Test
    public void testDecorateHeartbeatResultArmSuppressReSolicitCycle() {
        MockTime time = new MockTime();
        StreamsGroupTopologyDescriptionManager manager = new StreamsGroupTopologyDescriptionManager(
            new LogContext(), Optional.of(mock(StreamsGroupTopologyDescriptionPlugin.class)), time,
            new GroupCoordinatorMetrics(), new MockTopologyDescriptionRuntime());

        // 1. First heartbeat — back-off idle. Manager arms it and sets the flag.
        assertTrue(manager.decorateHeartbeatResult(
            CompletableFuture.completedFuture(heartbeatResultAtEpoch(5)), "foo", 1, 0).join()
            .data().topologyDescriptionRequired());

        // 2. Second heartbeat — back-off window still active. Manager suppresses the flag.
        assertFalse(manager.decorateHeartbeatResult(
            CompletableFuture.completedFuture(heartbeatResultAtEpoch(5)), "foo", 1, 0).join()
            .data().topologyDescriptionRequired());

        // 3. Advance MockTime past the back-off window. INITIAL_DELAY_MS is 30s — the
        // value lives in StreamsGroupTopologyDescriptionBackoff as a package-private
        // constant; sleeping a comfortable margin past it keeps this test independent
        // of the exact delay while still asserting "past the initial window".
        time.sleep(60_000L);

        // 4. Third heartbeat — window expired. Manager re-arms and sets the flag again.
        assertTrue(manager.decorateHeartbeatResult(
            CompletableFuture.completedFuture(heartbeatResultAtEpoch(5)), "foo", 1, 0).join()
            .data().topologyDescriptionRequired());
    }

    @Test
    public void testDecorateHeartbeatResultSkipsFlagWhenStoredMatchesCurrent() {
        StreamsGroupTopologyDescriptionManager manager = newManager(
            Optional.of(mock(StreamsGroupTopologyDescriptionPlugin.class)), new MockTopologyDescriptionRuntime());

        StreamsGroupHeartbeatResult decorated = manager.decorateHeartbeatResult(
            CompletableFuture.completedFuture(heartbeatResult(new StreamsGroupHeartbeatResponseData(), 5, 5, -1)),
            "foo", 1, 0).join();

        assertFalse(decorated.data().topologyDescriptionRequired());
    }

    @Test
    public void testDecorateHeartbeatResultSkipsFlagWhenFailedAtCurrentEpoch() {
        StreamsGroupTopologyDescriptionManager manager = newManager(
            Optional.of(mock(StreamsGroupTopologyDescriptionPlugin.class)), new MockTopologyDescriptionRuntime());

        StreamsGroupHeartbeatResult decorated = manager.decorateHeartbeatResult(
            CompletableFuture.completedFuture(heartbeatResult(new StreamsGroupHeartbeatResponseData(), 5, -1, 5)),
            "foo", 1, 0).join();

        assertFalse(decorated.data().topologyDescriptionRequired());
    }

    @Test
    public void testDecorateHeartbeatResultSkipsFlagWhenStaleTopologyStatusPresent() {
        StreamsGroupTopologyDescriptionManager manager = newManager(
            Optional.of(mock(StreamsGroupTopologyDescriptionPlugin.class)), new MockTopologyDescriptionRuntime());
        StreamsGroupHeartbeatResponseData responseData = new StreamsGroupHeartbeatResponseData()
            .setStatus(List.of(new StreamsGroupHeartbeatResponseData.Status()
                .setStatusCode(Status.STALE_TOPOLOGY.code())
                .setStatusDetail("behind")));

        StreamsGroupHeartbeatResult decorated = manager.decorateHeartbeatResult(
            CompletableFuture.completedFuture(heartbeatResult(responseData, 5, -1, -1)), "foo", 1, 0).join();

        assertFalse(decorated.data().topologyDescriptionRequired());
    }

    @Test
    public void testDecorateHeartbeatResultDecorationFailurePreservesCommittedResponse() {
        // If maybeSetTopologyDescriptionRequired throws while decorating an
        // already-committed successful heartbeat (for example, because the response carries
        // an unexpected shape such as a null Status element), the manager must NOT translate
        // that into an error response — the broker-side state change has already happened,
        // so we return the committed result as-is and let the next heartbeat retry.
        StreamsGroupTopologyDescriptionManager manager = newManager(
            Optional.of(mock(StreamsGroupTopologyDescriptionPlugin.class)), new MockTopologyDescriptionRuntime());
        StreamsGroupHeartbeatResponseData responseData = new StreamsGroupHeartbeatResponseData()
            .setStatus(Collections.singletonList(null));

        StreamsGroupHeartbeatResult decorated = manager.decorateHeartbeatResult(
            CompletableFuture.completedFuture(heartbeatResult(responseData, 5, -1, -1)), "foo", 1, 0).join();

        assertEquals(Errors.NONE.code(), decorated.data().errorCode());
        assertFalse(decorated.data().topologyDescriptionRequired());
    }

    @Test
    public void testDecorateHeartbeatResultSkipsFlagOnV0Request() {
        StreamsGroupTopologyDescriptionManager manager = newManager(
            Optional.of(mock(StreamsGroupTopologyDescriptionPlugin.class)), new MockTopologyDescriptionRuntime());

        StreamsGroupHeartbeatResult decorated = manager.decorateHeartbeatResult(
            CompletableFuture.completedFuture(heartbeatResultAtEpoch(5)), "foo", 0, 0).join();

        assertFalse(decorated.data().topologyDescriptionRequired());
    }

    @Test
    public void testDecorateHeartbeatResultSetsFlagWhenStoredEpochIsUncertain() {
        // Regression (loss direction): a group whose storedEpoch is UNCERTAIN (-2) — left by a
        // delete that wrote -2 but whose finalize write then failed — must still solicit a push on
        // the next heartbeat. UNCERTAIN != currentEpoch, so the back-off gate does not suppress
        // solicitation and TopologyDescriptionRequired is set.
        StreamsGroupTopologyDescriptionManager manager = newManager(
            Optional.of(mock(StreamsGroupTopologyDescriptionPlugin.class)), new MockTopologyDescriptionRuntime());

        StreamsGroupHeartbeatResult decorated = manager.decorateHeartbeatResult(
            CompletableFuture.completedFuture(heartbeatResult(
                new StreamsGroupHeartbeatResponseData(), 3, StreamsGroup.STORED_TOPOLOGY_EPOCH_UNCERTAIN, -1)),
            "foo", 1, 0).join();

        assertTrue(decorated.data().topologyDescriptionRequired());
    }

    @Test
    public void testDecorateHeartbeatResultSkipsFlagWhenResponseHasError() {
        StreamsGroupTopologyDescriptionManager manager = newManager(
            Optional.of(mock(StreamsGroupTopologyDescriptionPlugin.class)), new MockTopologyDescriptionRuntime());
        StreamsGroupHeartbeatResponseData responseData = new StreamsGroupHeartbeatResponseData()
            .setErrorCode(Errors.FENCED_MEMBER_EPOCH.code());

        StreamsGroupHeartbeatResult decorated = manager.decorateHeartbeatResult(
            CompletableFuture.completedFuture(heartbeatResult(responseData, 5, -1, -1)), "foo", 1, 0).join();

        assertFalse(decorated.data().topologyDescriptionRequired());
        assertFalse(manager.backoff().isActive("foo", 5));
    }

    @Test
    public void testDeleteTopologiesForDeleteGroupsPreservesBackoffOnPluginFailure() {
        // Symmetric with the cleanup cycle (testRunCleanupCyclePreservesBackoffOnPluginFailure): a
        // failed plugin.deleteTopology in DeleteGroups leaves the group at UNCERTAIN(-2) — not
        // tombstoned — which re-solicits a push on the next heartbeat. The back-off entry must
        // survive so a rejoining member does not immediately re-attack the still-broken plugin.
        StreamsGroupTopologyDescriptionPlugin plugin = mock(StreamsGroupTopologyDescriptionPlugin.class);
        when(plugin.deleteTopology("foo")).thenReturn(CompletableFuture.failedFuture(new RuntimeException("plugin offline")));
        StreamsGroupTopologyDescriptionManager manager = newManager(Optional.of(plugin), new MockTopologyDescriptionRuntime());
        manager.armBackoff("foo", 4);

        manager.deleteTopologiesForDeleteGroups(List.of("foo")).join();

        verify(plugin, times(1)).deleteTopology("foo");
        assertTrue(manager.backoff().isActive("foo", 4));
    }

    @Test
    public void testDeleteTopologiesForDeleteGroupsClearsBackoffOnPluginSuccess() {
        // Counterpart: a successful plugin.deleteTopology means the group is on its way to
        // tombstone, so its back-off entry is no longer load-bearing and is cleared.
        StreamsGroupTopologyDescriptionPlugin plugin = mock(StreamsGroupTopologyDescriptionPlugin.class);
        when(plugin.deleteTopology("foo")).thenReturn(CompletableFuture.completedFuture(null));
        StreamsGroupTopologyDescriptionManager manager = newManager(Optional.of(plugin), new MockTopologyDescriptionRuntime());
        manager.armBackoff("foo", 4);

        manager.deleteTopologiesForDeleteGroups(List.of("foo")).join();

        assertFalse(manager.backoff().isActive("foo", 4));
    }

    @Test
    public void testDeleteTopologiesForDeleteGroupsSkipsPluginDeleteForRevivedGroup() {
        // The pre-delete read finds "g" with a stored topology, but the mark batch returns an
        // empty subset: "g" was revived between the committed read and the barrier write. The
        // plugin delete must be skipped (no barrier was written) and no plugin failure recorded
        // for it.
        MockTopologyDescriptionRuntime runtime = new MockTopologyDescriptionRuntime();
        runtime.markTopologyUncertainBatchResult = CompletableFuture.completedFuture(Set.of());
        StreamsGroupTopologyDescriptionPlugin plugin = mock(StreamsGroupTopologyDescriptionPlugin.class);
        StreamsGroupTopologyDescriptionManager manager = newManager(Optional.of(plugin), runtime);

        Map<String, ApiError> result = manager.deleteTopologiesForDeleteGroups(List.of("g")).join();

        assertEquals(Map.of(), result);
        verify(plugin, never()).deleteTopology(anyString());
        // No plugin delete ran, so there is nothing to smart-finalize either.
        assertNull(runtime.finalizeAfterDeleteBatchGroupIds);
    }

    @Test
    public void testDeleteTopologiesForDeleteGroupsSkipsRuntimeWhenNoPluginConfigured() {
        MockTopologyDescriptionRuntime runtime = spy(new MockTopologyDescriptionRuntime());
        StreamsGroupTopologyDescriptionManager manager = newManager(Optional.empty(), runtime);

        Map<String, ApiError> result = manager.deleteTopologiesForDeleteGroups(List.of("foo")).join();

        assertEquals(Map.of(), result);
        verify(runtime, never()).groupsWithStoredTopologyDescription(any());
    }

    @Test
    public void testDeleteTopologiesForDeleteGroupsSkipsRuntimeForEmptyGroupList() {
        MockTopologyDescriptionRuntime runtime = spy(new MockTopologyDescriptionRuntime());
        StreamsGroupTopologyDescriptionPlugin plugin = mock(StreamsGroupTopologyDescriptionPlugin.class);
        StreamsGroupTopologyDescriptionManager manager = newManager(Optional.of(plugin), runtime);

        Map<String, ApiError> result = manager.deleteTopologiesForDeleteGroups(List.of()).join();

        assertEquals(Map.of(), result);
        verify(runtime, never()).groupsWithStoredTopologyDescription(any());
        verify(plugin, never()).deleteTopology(anyString());
    }

    @Test
    public void testDeleteTopologiesForDeleteGroupsRecordsDeleteSensorsPerOutcome() {
        StreamsGroupTopologyDescriptionPlugin plugin = mock(StreamsGroupTopologyDescriptionPlugin.class);
        when(plugin.deleteTopology("foo")).thenReturn(CompletableFuture.completedFuture(null));
        when(plugin.deleteTopology("bar")).thenReturn(CompletableFuture.failedFuture(new RuntimeException("plugin offline")));
        GroupCoordinatorMetrics metrics = mock(GroupCoordinatorMetrics.class);
        StreamsGroupTopologyDescriptionManager manager = newManager(Optional.of(plugin), new MockTopologyDescriptionRuntime(), metrics);

        manager.deleteTopologiesForDeleteGroups(List.of("foo", "bar")).join();

        verify(metrics).recordSensor(GroupCoordinatorMetrics.STREAMS_GROUP_TOPOLOGY_DESCRIPTION_DELETE_SUCCESS_SENSOR_NAME, 1);
        verify(metrics).recordSensor(GroupCoordinatorMetrics.STREAMS_GROUP_TOPOLOGY_DESCRIPTION_DELETE_ERROR_SENSOR_NAME, 1);
    }

    @Test
    public void testRunCleanupCycleSkipsDeleteForRevivedGroup() {
        // The mark batch returns an empty subset: "foo" was revived (or converted) between the
        // committed scan and the mark write. The cycle must not delete it nor finalize.
        MockTopologyDescriptionRuntime runtime = new MockTopologyDescriptionRuntime();
        runtime.listGroupsNeedingCleanupBatchesResult = List.of(CompletableFuture.completedFuture(Set.of("foo")));
        runtime.markTopologyUncertainBatchResult = CompletableFuture.completedFuture(Set.of());
        StreamsGroupTopologyDescriptionPlugin plugin = mock(StreamsGroupTopologyDescriptionPlugin.class);
        StreamsGroupTopologyDescriptionManager manager = newStartedManager(plugin, runtime);

        manager.runCleanupCycle().join();

        verify(plugin, never()).deleteTopology(any());
        assertNull(runtime.finalizeAfterDeleteBatchGroupIds);
    }

    @Test
    public void testRunCleanupCycleSwallowsMarkWriteFailure() {
        // A routine write failure (e.g. NOT_COORDINATOR during a shard move) on the UNCERTAIN
        // mark must not fail the whole cycle's allOf: the partition is skipped with a targeted
        // warn and the next cycle retries. No plugin delete and no finalize may run for it.
        MockTopologyDescriptionRuntime runtime = new MockTopologyDescriptionRuntime();
        runtime.listGroupsNeedingCleanupBatchesResult = List.of(CompletableFuture.completedFuture(Set.of("foo")));
        runtime.markTopologyUncertainBatchResult = CompletableFuture.failedFuture(Errors.NOT_COORDINATOR.exception());
        StreamsGroupTopologyDescriptionPlugin plugin = mock(StreamsGroupTopologyDescriptionPlugin.class);
        StreamsGroupTopologyDescriptionManager manager = newStartedManager(plugin, runtime);

        manager.runCleanupCycle().join();

        verify(plugin, never()).deleteTopology(any());
        assertNull(runtime.finalizeAfterDeleteBatchGroupIds);
    }

    @Test
    public void testRunCleanupCycleFinalizesAllGroupsOfABatchInOneWrite() {
        // Two eligible groups land on the same partition's eligibility read — they must trigger
        // exactly one finalize write carrying both groups, not one write per group.
        MockTopologyDescriptionRuntime runtime = spy(new MockTopologyDescriptionRuntime());
        runtime.listGroupsNeedingCleanupBatchesResult = List.of(
            CompletableFuture.completedFuture(new LinkedHashSet<>(List.of("foo", "bar"))));
        StreamsGroupTopologyDescriptionPlugin plugin = mock(StreamsGroupTopologyDescriptionPlugin.class);
        when(plugin.deleteTopology("foo")).thenReturn(CompletableFuture.completedFuture(null));
        when(plugin.deleteTopology("bar")).thenReturn(CompletableFuture.completedFuture(null));
        StreamsGroupTopologyDescriptionManager manager = newStartedManager(plugin, runtime);

        manager.runCleanupCycle().join();

        verify(plugin, times(1)).deleteTopology("foo");
        verify(plugin, times(1)).deleteTopology("bar");
        verify(runtime, times(1)).finalizeAfterDeleteBatch(any());
        assertEquals(Set.of("foo", "bar"), runtime.finalizeAfterDeleteBatchGroupIds);
    }

    @Test
    public void testRunCleanupCycleSkipsFinalizeOnPluginFailure() {
        // Plugin delete fails -> the cycle must NOT finalize; the group is left at -2 so it stays
        // delete-eligible and re-soliciting, and the next cycle retries the plugin call.
        MockTopologyDescriptionRuntime runtime = new MockTopologyDescriptionRuntime();
        runtime.listGroupsNeedingCleanupBatchesResult = List.of(CompletableFuture.completedFuture(Set.of("foo")));
        StreamsGroupTopologyDescriptionPlugin plugin = mock(StreamsGroupTopologyDescriptionPlugin.class);
        when(plugin.deleteTopology("foo")).thenReturn(CompletableFuture.failedFuture(new RuntimeException("plugin offline")));
        StreamsGroupTopologyDescriptionManager manager = newStartedManager(plugin, runtime);

        manager.runCleanupCycle().join();

        verify(plugin, times(1)).deleteTopology("foo");
        assertNull(runtime.finalizeAfterDeleteBatchGroupIds);
    }

    @Test
    public void testRunCleanupCyclePreservesBackoffOnPluginFailure() {
        // Unconditionally clearing the broker-wide back-off entry on
        // a failed plugin.deleteTopology bypasses push-path ratchet for any group
        // the cycle touches. If a member rejoins between the failing scan and the next cycle,
        // the push-path back-off check finds no entry and re-attacks the broken plugin at
        // attempts=0 every join. The cycle must leave the entry in place so the existing
        // exponential window still throttles concurrent set-topology pushes.
        MockTopologyDescriptionRuntime runtime = new MockTopologyDescriptionRuntime();
        runtime.listGroupsNeedingCleanupBatchesResult = List.of(CompletableFuture.completedFuture(Set.of("foo")));
        StreamsGroupTopologyDescriptionPlugin plugin = mock(StreamsGroupTopologyDescriptionPlugin.class);
        when(plugin.deleteTopology("foo")).thenReturn(CompletableFuture.failedFuture(new RuntimeException("plugin offline")));
        StreamsGroupTopologyDescriptionManager manager = newStartedManager(plugin, runtime);
        manager.armBackoff("foo", 4);

        manager.runCleanupCycle().join();

        verify(plugin, times(1)).deleteTopology("foo");
        assertTrue(manager.backoff().isActive("foo", 4));
    }

    @Test
    public void testRunCleanupCycleClearsBackoffOnPluginSuccess() {
        // Symmetric counterpart: a successful plugin.deleteTopology means the group is on its
        // way to tombstone — the back-off entry is no longer load-bearing for any future state
        // of this groupId. The cycle clears it; a subsequent re-creation of the same id is a
        // fresh lifecycle and arms a fresh chain.
        MockTopologyDescriptionRuntime runtime = new MockTopologyDescriptionRuntime();
        runtime.listGroupsNeedingCleanupBatchesResult = List.of(CompletableFuture.completedFuture(Set.of("foo")));
        StreamsGroupTopologyDescriptionPlugin plugin = mock(StreamsGroupTopologyDescriptionPlugin.class);
        when(plugin.deleteTopology("foo")).thenReturn(CompletableFuture.completedFuture(null));
        StreamsGroupTopologyDescriptionManager manager = newStartedManager(plugin, runtime);
        manager.armBackoff("foo", 4);

        manager.runCleanupCycle().join();

        assertFalse(manager.backoff().isActive("foo", 4));
    }

    @Test
    public void testRunCleanupCycleEmptyEligibilitySkipsMark() {
        // No groups eligible -> the mark batch is not scheduled and the plugin is not called.
        MockTopologyDescriptionRuntime runtime = new MockTopologyDescriptionRuntime();
        runtime.listGroupsNeedingCleanupBatchesResult = List.of(CompletableFuture.completedFuture(Set.of()));
        StreamsGroupTopologyDescriptionPlugin plugin = mock(StreamsGroupTopologyDescriptionPlugin.class);
        StreamsGroupTopologyDescriptionManager manager = newStartedManager(plugin, runtime);

        manager.runCleanupCycle().join();

        verify(plugin, never()).deleteTopology(anyString());
        assertNull(runtime.markTopologyUncertainBatchGroupIds);
    }

    @Test
    public void testRunCleanupCycleSkipsFollowUpWorkAfterStop() {
        // TimerTask.cancel() does not await an in-flight cycle, so a cycle that has already
        // passed the CAS when shutdown fires would otherwise run plugin.deleteTopology and
        // follow-up writes against a manager and runtime that are about to close. The
        // per-partition handle inside the manager's cycle checks the manager's running flag
        // before dispatching the plugin call; this locks that behavior.
        MockTopologyDescriptionRuntime runtime = new MockTopologyDescriptionRuntime();
        CompletableFuture<Set<String>> parkedRead = new CompletableFuture<>();
        runtime.listGroupsNeedingCleanupBatchesResult = List.of(parkedRead);
        StreamsGroupTopologyDescriptionPlugin plugin = mock(StreamsGroupTopologyDescriptionPlugin.class);
        StreamsGroupTopologyDescriptionManager manager = newStartedManager(plugin, runtime);

        manager.runCleanupCycle();
        manager.stopCleanupCycle();
        parkedRead.complete(Set.of("foo"));

        verify(plugin, never()).deleteTopology(anyString());
        assertNull(runtime.markTopologyUncertainBatchGroupIds);
    }

    @Test
    public void testRunCleanupCycleSkipsOnlyTheBatchWhoseReadFailed() {
        MockTopologyDescriptionRuntime runtime = new MockTopologyDescriptionRuntime();
        runtime.listGroupsNeedingCleanupBatchesResult = List.of(
            CompletableFuture.failedFuture(new RuntimeException("read failed")),
            CompletableFuture.completedFuture(Set.of("foo")));
        StreamsGroupTopologyDescriptionPlugin plugin = mock(StreamsGroupTopologyDescriptionPlugin.class);
        when(plugin.deleteTopology("foo")).thenReturn(CompletableFuture.completedFuture(null));
        StreamsGroupTopologyDescriptionManager manager = newStartedManager(plugin, runtime);

        manager.runCleanupCycle().join();

        verify(plugin, times(1)).deleteTopology("foo");
        assertEquals(Set.of("foo"), runtime.finalizeAfterDeleteBatchGroupIds);
    }

    @Test
    public void testRunCleanupCycleRecordsCycleAndDeleteSensors() {
        MockTopologyDescriptionRuntime runtime = new MockTopologyDescriptionRuntime();
        runtime.listGroupsNeedingCleanupBatchesResult = List.of(CompletableFuture.completedFuture(Set.of("foo", "bar")));
        StreamsGroupTopologyDescriptionPlugin plugin = mock(StreamsGroupTopologyDescriptionPlugin.class);
        when(plugin.deleteTopology(anyString())).thenReturn(CompletableFuture.completedFuture(null));
        GroupCoordinatorMetrics metrics = mock(GroupCoordinatorMetrics.class);
        StreamsGroupTopologyDescriptionManager manager = newManager(Optional.of(plugin), runtime, metrics);
        manager.startCleanupCycle(new MockTimer(), 1000L, manager::runCleanupCycle);

        manager.runCleanupCycle().join();

        verify(metrics).recordSensor(GroupCoordinatorMetrics.STREAMS_GROUP_TOPOLOGY_DESCRIPTION_CLEANUP_CYCLE_RUNS_SENSOR_NAME);
        verify(metrics).recordSensor(GroupCoordinatorMetrics.STREAMS_GROUP_TOPOLOGY_DESCRIPTION_CLEANUP_ELIGIBLE_GROUPS_SENSOR_NAME, 2);
        verify(metrics).recordSensor(GroupCoordinatorMetrics.STREAMS_GROUP_TOPOLOGY_DESCRIPTION_DELETE_SUCCESS_SENSOR_NAME, 2);
        verify(metrics, never()).recordSensor(eq(GroupCoordinatorMetrics.STREAMS_GROUP_TOPOLOGY_DESCRIPTION_DELETE_ERROR_SENSOR_NAME), anyDouble());
    }

    @Test
    public void testRunOnceSkipsCycleWhilePreviousCycleInFlight() {
        // The first cycle's per-partition read is parked on an unresolved future. A second
        // call must observe the in-flight flag and skip without scheduling another read.
        MockTopologyDescriptionRuntime runtime = spy(new MockTopologyDescriptionRuntime());
        runtime.listGroupsNeedingCleanupBatchesResult = List.of(new CompletableFuture<>());
        StreamsGroupTopologyDescriptionManager manager = newStartedManager(
            mock(StreamsGroupTopologyDescriptionPlugin.class), runtime);

        manager.runOnce(manager::runCleanupCycle);
        manager.runOnce(manager::runCleanupCycle);

        verify(runtime, times(1)).listGroupsNeedingCleanupBatches();
    }

    @Test
    public void testRunOnceHoldsFlagUntilFinalizeWriteSettles() {
        // invokeDeleteTopologies's plugin call completes synchronously, but the smart-finalize
        // write is parked on an unresolved future. Until that write settles, the in-flight flag
        // must remain held — a fresh cycle scheduled by the timer would otherwise re-scan the
        // same eligible group (storedEpoch still != -1 because the finalize has not landed) and
        // double-fire plugin.deleteTopology. After the parked write completes the flag is
        // released and a subsequent cycle observes a fresh read.
        MockTopologyDescriptionRuntime runtime = spy(new MockTopologyDescriptionRuntime());
        runtime.listGroupsNeedingCleanupBatchesResult = List.of(CompletableFuture.completedFuture(Set.of("foo")));
        CompletableFuture<Void> parkedFinalizeWrite = new CompletableFuture<>();
        runtime.finalizeAfterDeleteBatchResult = parkedFinalizeWrite;
        StreamsGroupTopologyDescriptionPlugin plugin = mock(StreamsGroupTopologyDescriptionPlugin.class);
        when(plugin.deleteTopology("foo")).thenReturn(CompletableFuture.completedFuture(null));
        StreamsGroupTopologyDescriptionManager manager = newStartedManager(plugin, runtime);

        manager.runOnce(manager::runCleanupCycle);
        manager.runOnce(manager::runCleanupCycle);
        verify(runtime, times(1)).listGroupsNeedingCleanupBatches();

        parkedFinalizeWrite.complete(null);
        manager.runOnce(manager::runCleanupCycle);
        verify(runtime, times(2)).listGroupsNeedingCleanupBatches();
    }

    @Test
    public void testRunOnceReleasesFlagOnSynchronousThrowDuringChainConstruction() {
        MockTopologyDescriptionRuntime runtime = spy(new MockTopologyDescriptionRuntime());
        doThrow(new RuntimeException("synthetic runtime failure during chain construction"))
            .doCallRealMethod()
            .when(runtime).listGroupsNeedingCleanupBatches();
        StreamsGroupTopologyDescriptionManager manager = newStartedManager(
            mock(StreamsGroupTopologyDescriptionPlugin.class), runtime);

        // First tick throws — the cycle must still release the flag so a subsequent tick runs.
        assertThrows(RuntimeException.class, () -> manager.runOnce(manager::runCleanupCycle));
        // Second tick must reach the runtime read, confirming the flag was released.
        manager.runOnce(manager::runCleanupCycle);

        verify(runtime, times(2)).listGroupsNeedingCleanupBatches();
    }

    @Test
    public void testRunOnceReleasesFlagAfterCycleCompletes() {
        // The skip case alone does not prove the flag is ever released: a buggy whenComplete
        // would leave it set forever and silently disable every subsequent cycle. Drive a full
        // cycle to completion (read resolves, plugin delete settles, smart finalize write
        // settles), then issue a second cycle and verify it observes the released flag by
        // scheduling a fresh read.
        MockTopologyDescriptionRuntime runtime = spy(new MockTopologyDescriptionRuntime());
        runtime.listGroupsNeedingCleanupBatchesResult = List.of(CompletableFuture.completedFuture(Set.of("foo")));
        StreamsGroupTopologyDescriptionPlugin plugin = mock(StreamsGroupTopologyDescriptionPlugin.class);
        when(plugin.deleteTopology("foo")).thenReturn(CompletableFuture.completedFuture(null));
        StreamsGroupTopologyDescriptionManager manager = newStartedManager(plugin, runtime);

        manager.runOnce(manager::runCleanupCycle);
        manager.runOnce(manager::runCleanupCycle);

        verify(runtime, times(2)).listGroupsNeedingCleanupBatches();
    }

    @Test
    public void testRunOnceReleasesFlagOnEmptyBatchList() {
        // Pathological boundary: zero hosted partitions (e.g. broker just started, nothing
        // loaded yet). The batch list is empty -> allOf(empty) -> immediate completion ->
        // whenComplete still fires and releases the flag. A subsequent cycle must run.
        MockTopologyDescriptionRuntime runtime = spy(new MockTopologyDescriptionRuntime());
        StreamsGroupTopologyDescriptionManager manager = newStartedManager(
            mock(StreamsGroupTopologyDescriptionPlugin.class), runtime);

        manager.runOnce(manager::runCleanupCycle);
        manager.runOnce(manager::runCleanupCycle);

        verify(runtime, times(2)).listGroupsNeedingCleanupBatches();
    }

    @Test
    public void testAttachTopologyDescriptionsSetsNotStoredWhenNoPluginConfigured() {
        // No plugin on this broker: every successful group becomes NOT_STORED (the broker has
        // nothing to serve). The errored group keeps its default 0 status because the client
        // should consult the group's errorCode first.
        StreamsGroupTopologyDescriptionManager manager = newManager(Optional.empty(), new MockTopologyDescriptionRuntime());
        StreamsGroupDescribeResponseData.DescribedGroup goodGroup = describedGroupWithTopology("good", 5);
        StreamsGroupDescribeResponseData.DescribedGroup errorGroup = new StreamsGroupDescribeResponseData.DescribedGroup()
            .setGroupId("error")
            .setErrorCode(Errors.GROUP_ID_NOT_FOUND.code());

        manager.attachTopologyDescriptions(
            new StreamsGroupDescribeResult(List.of(goodGroup, errorGroup), Map.of("good", 5))).join();

        assertEquals(TOPOLOGY_DESCRIPTION_STATUS_NOT_STORED, goodGroup.topologyDescriptionStatus());
        assertEquals(TOPOLOGY_DESCRIPTION_STATUS_NOT_REQUESTED, errorGroup.topologyDescriptionStatus());
    }

    @Test
    public void testAttachTopologyDescriptionsFiltersNonEligibleGroupsToNotStored() {
        // One test covers the three synchronous "no plugin call" branches: topology() == null,
        // storedEpoch missing from the result map, storedEpoch mismatched. All three must
        // resolve to NOT_STORED without invoking the plugin.
        StreamsGroupTopologyDescriptionPlugin plugin = mock(StreamsGroupTopologyDescriptionPlugin.class);
        StreamsGroupTopologyDescriptionManager manager = newManager(Optional.of(plugin), new MockTopologyDescriptionRuntime());
        StreamsGroupDescribeResponseData.DescribedGroup noTopology = new StreamsGroupDescribeResponseData.DescribedGroup()
            .setGroupId("no-topology");
        StreamsGroupDescribeResponseData.DescribedGroup epochMissing = describedGroupWithTopology("epoch-missing", 4);
        StreamsGroupDescribeResponseData.DescribedGroup epochMismatch = describedGroupWithTopology("epoch-mismatch", 4);

        List<StreamsGroupDescribeResponseData.DescribedGroup> result = manager.attachTopologyDescriptions(
            new StreamsGroupDescribeResult(List.of(noTopology, epochMissing, epochMismatch), Map.of("epoch-mismatch", 7))
        ).join();

        for (StreamsGroupDescribeResponseData.DescribedGroup group : result) {
            assertEquals(TOPOLOGY_DESCRIPTION_STATUS_NOT_STORED, group.topologyDescriptionStatus(), "group " + group.groupId());
        }
        verify(plugin, never()).getTopology(anyString(), anyInt());
    }

    @Test
    public void testAttachTopologyDescriptionsMarksErrorWhenPluginFails() {
        StreamsGroupTopologyDescriptionPlugin plugin = mock(StreamsGroupTopologyDescriptionPlugin.class);
        when(plugin.getTopology("foo", 5)).thenReturn(CompletableFuture.failedFuture(new RuntimeException("plugin offline")));
        StreamsGroupTopologyDescriptionManager manager = newManager(Optional.of(plugin), new MockTopologyDescriptionRuntime());
        StreamsGroupDescribeResponseData.DescribedGroup group = describedGroupWithTopology("foo", 5);

        manager.attachTopologyDescriptions(new StreamsGroupDescribeResult(List.of(group), Map.of("foo", 5))).join();

        assertEquals(TOPOLOGY_DESCRIPTION_STATUS_ERROR, group.topologyDescriptionStatus());
        assertNull(group.topologyDescription());
    }

    @Test
    public void testAttachTopologyDescriptionsMarksErrorWhenPluginThrowsSynchronously() {
        StreamsGroupTopologyDescriptionPlugin plugin = mock(StreamsGroupTopologyDescriptionPlugin.class);
        when(plugin.getTopology("foo", 5)).thenThrow(new RuntimeException("synthetic sync throw"));
        StreamsGroupTopologyDescriptionManager manager = newManager(Optional.of(plugin), new MockTopologyDescriptionRuntime());
        StreamsGroupDescribeResponseData.DescribedGroup group = describedGroupWithTopology("foo", 5);

        manager.attachTopologyDescriptions(new StreamsGroupDescribeResult(List.of(group), Map.of("foo", 5))).join();

        assertEquals(TOPOLOGY_DESCRIPTION_STATUS_ERROR, group.topologyDescriptionStatus());
    }

    @Test
    public void testAttachTopologyDescriptionsMarksNotStoredWhenPluginReturnsNullDescription() {
        // Plugin's future completes with null -> the plugin no longer holds the data
        // (e.g. backend wipe). Treat as NOT_STORED, not ERROR — the broker successfully
        // queried the plugin and learned there is nothing to return.
        StreamsGroupTopologyDescriptionPlugin plugin = mock(StreamsGroupTopologyDescriptionPlugin.class);
        when(plugin.getTopology("foo", 5)).thenReturn(CompletableFuture.completedFuture(null));
        StreamsGroupTopologyDescriptionManager manager = newManager(Optional.of(plugin), new MockTopologyDescriptionRuntime());
        StreamsGroupDescribeResponseData.DescribedGroup group = describedGroupWithTopology("foo", 5);

        manager.attachTopologyDescriptions(new StreamsGroupDescribeResult(List.of(group), Map.of("foo", 5))).join();

        assertEquals(TOPOLOGY_DESCRIPTION_STATUS_NOT_STORED, group.topologyDescriptionStatus());
        assertNull(group.topologyDescription());
    }

    @Test
    public void testAttachTopologyDescriptionsLeavesErroredGroupsAlone() {
        // Groups with non-NONE errorCode are not eligible for topology attach; status stays
        // at the default 0 (NOT_REQUESTED). The plugin must not be called for them.
        StreamsGroupTopologyDescriptionPlugin plugin = mock(StreamsGroupTopologyDescriptionPlugin.class);
        StreamsGroupTopologyDescriptionManager manager = newManager(Optional.of(plugin), new MockTopologyDescriptionRuntime());
        StreamsGroupDescribeResponseData.DescribedGroup errorGroup = new StreamsGroupDescribeResponseData.DescribedGroup()
            .setGroupId("err")
            .setErrorCode(Errors.GROUP_ID_NOT_FOUND.code());

        manager.attachTopologyDescriptions(new StreamsGroupDescribeResult(List.of(errorGroup), Map.of())).join();

        assertEquals(TOPOLOGY_DESCRIPTION_STATUS_NOT_REQUESTED, errorGroup.topologyDescriptionStatus());
        verify(plugin, never()).getTopology(anyString(), anyInt());
    }

    @Test
    public void testAttachTopologyDescriptionsYieldsNotStoredAtUncertainEpoch() {
        // Regression (loss direction): a group at storedEpoch == UNCERTAIN (-2) must be described
        // as NOT_STORED because the broker cannot confirm the plugin holds a valid copy.
        StreamsGroupTopologyDescriptionPlugin plugin = mock(StreamsGroupTopologyDescriptionPlugin.class);
        StreamsGroupTopologyDescriptionManager manager = newManager(Optional.of(plugin), new MockTopologyDescriptionRuntime());
        StreamsGroupDescribeResponseData.DescribedGroup group = describedGroupWithTopology("g", 3);

        manager.attachTopologyDescriptions(new StreamsGroupDescribeResult(
            List.of(group), Map.of("g", StreamsGroup.STORED_TOPOLOGY_EPOCH_UNCERTAIN))).join();

        assertEquals(TOPOLOGY_DESCRIPTION_STATUS_NOT_STORED, group.topologyDescriptionStatus());
        assertNull(group.topologyDescription());
        verify(plugin, never()).getTopology(anyString(), anyInt());
    }

    @Test
    public void testAttachTopologyDescriptionsAvailableRecordsGetSuccessSensor() {
        StreamsGroupTopologyDescriptionPlugin plugin = mock(StreamsGroupTopologyDescriptionPlugin.class);
        when(plugin.getTopology("foo", 5)).thenReturn(CompletableFuture.completedFuture(sampleTopology()));
        GroupCoordinatorMetrics metrics = mock(GroupCoordinatorMetrics.class);
        StreamsGroupTopologyDescriptionManager manager = newManager(Optional.of(plugin), new MockTopologyDescriptionRuntime(), metrics);

        manager.attachTopologyDescriptions(
            new StreamsGroupDescribeResult(List.of(describedGroupWithTopology("foo", 5)), Map.of("foo", 5))).join();

        verify(metrics).recordSensor(GroupCoordinatorMetrics.STREAMS_GROUP_TOPOLOGY_DESCRIPTION_GET_SUCCESS_SENSOR_NAME);
        verify(metrics, never()).recordSensor(GroupCoordinatorMetrics.STREAMS_GROUP_TOPOLOGY_DESCRIPTION_GET_ERROR_SENSOR_NAME);
    }

    @Test
    public void testAttachTopologyDescriptionsNullReturnRecordsGetSuccessSensor() {
        // A getTopology returning null is a successful plugin call that found no data
        // (surfaces as NOT_STORED) and must count as get-success, not get-error.
        StreamsGroupTopologyDescriptionPlugin plugin = mock(StreamsGroupTopologyDescriptionPlugin.class);
        when(plugin.getTopology("foo", 5)).thenReturn(CompletableFuture.completedFuture(null));
        GroupCoordinatorMetrics metrics = mock(GroupCoordinatorMetrics.class);
        StreamsGroupTopologyDescriptionManager manager = newManager(Optional.of(plugin), new MockTopologyDescriptionRuntime(), metrics);

        manager.attachTopologyDescriptions(
            new StreamsGroupDescribeResult(List.of(describedGroupWithTopology("foo", 5)), Map.of("foo", 5))).join();

        verify(metrics).recordSensor(GroupCoordinatorMetrics.STREAMS_GROUP_TOPOLOGY_DESCRIPTION_GET_SUCCESS_SENSOR_NAME);
        verify(metrics, never()).recordSensor(GroupCoordinatorMetrics.STREAMS_GROUP_TOPOLOGY_DESCRIPTION_GET_ERROR_SENSOR_NAME);
    }

    @Test
    public void testAttachTopologyDescriptionsErrorRecordsGetErrorSensor() {
        StreamsGroupTopologyDescriptionPlugin plugin = mock(StreamsGroupTopologyDescriptionPlugin.class);
        when(plugin.getTopology("foo", 5)).thenReturn(CompletableFuture.failedFuture(new RuntimeException("plugin offline")));
        GroupCoordinatorMetrics metrics = mock(GroupCoordinatorMetrics.class);
        StreamsGroupTopologyDescriptionManager manager = newManager(Optional.of(plugin), new MockTopologyDescriptionRuntime(), metrics);

        manager.attachTopologyDescriptions(
            new StreamsGroupDescribeResult(List.of(describedGroupWithTopology("foo", 5)), Map.of("foo", 5))).join();

        verify(metrics).recordSensor(GroupCoordinatorMetrics.STREAMS_GROUP_TOPOLOGY_DESCRIPTION_GET_ERROR_SENSOR_NAME);
        verify(metrics, never()).recordSensor(GroupCoordinatorMetrics.STREAMS_GROUP_TOPOLOGY_DESCRIPTION_GET_SUCCESS_SENSOR_NAME);
    }

    @Test
    public void testAttachTopologyDescriptionsSynchronousThrowRecordsGetErrorSensor() {
        // A getTopology that throws synchronously violates the SPI contract and surfaces as
        // ERROR; it must count as get-error.
        StreamsGroupTopologyDescriptionPlugin plugin = mock(StreamsGroupTopologyDescriptionPlugin.class);
        when(plugin.getTopology("foo", 5)).thenThrow(new RuntimeException("plugin blew up"));
        GroupCoordinatorMetrics metrics = mock(GroupCoordinatorMetrics.class);
        StreamsGroupTopologyDescriptionManager manager = newManager(Optional.of(plugin), new MockTopologyDescriptionRuntime(), metrics);

        manager.attachTopologyDescriptions(
            new StreamsGroupDescribeResult(List.of(describedGroupWithTopology("foo", 5)), Map.of("foo", 5))).join();

        verify(metrics).recordSensor(GroupCoordinatorMetrics.STREAMS_GROUP_TOPOLOGY_DESCRIPTION_GET_ERROR_SENSOR_NAME);
        verify(metrics, never()).recordSensor(GroupCoordinatorMetrics.STREAMS_GROUP_TOPOLOGY_DESCRIPTION_GET_SUCCESS_SENSOR_NAME);
    }

    @Test
    public void testAttachTopologyDescriptionsNullFutureRecordsGetErrorSensor() {
        // A getTopology that returns a null future violates the SPI contract and surfaces as
        // ERROR; it must count as get-error.
        StreamsGroupTopologyDescriptionPlugin plugin = mock(StreamsGroupTopologyDescriptionPlugin.class);
        when(plugin.getTopology("foo", 5)).thenReturn(null);
        GroupCoordinatorMetrics metrics = mock(GroupCoordinatorMetrics.class);
        StreamsGroupTopologyDescriptionManager manager = newManager(Optional.of(plugin), new MockTopologyDescriptionRuntime(), metrics);
        StreamsGroupDescribeResponseData.DescribedGroup group = describedGroupWithTopology("foo", 5);

        manager.attachTopologyDescriptions(new StreamsGroupDescribeResult(List.of(group), Map.of("foo", 5))).join();

        assertEquals(TOPOLOGY_DESCRIPTION_STATUS_ERROR, group.topologyDescriptionStatus());
        verify(metrics).recordSensor(GroupCoordinatorMetrics.STREAMS_GROUP_TOPOLOGY_DESCRIPTION_GET_ERROR_SENSOR_NAME);
        verify(metrics, never()).recordSensor(GroupCoordinatorMetrics.STREAMS_GROUP_TOPOLOGY_DESCRIPTION_GET_SUCCESS_SENSOR_NAME);
    }

    @Test
    public void testAttachTopologyDescriptionsConversionErrorRecordsGetErrorSensor() {
        // The plugin returns a valid topology, but converting it to the wire response throws.
        // That defensive catch in applyGetTopologyOutcome is otherwise unreachable (the Node type
        // is sealed to Source/Processor/Sink, so a well-formed topology always converts), so we
        // force toDescribeResponse to throw to exercise it. The outcome surfaces as ERROR to the
        // client and must count as get-error, not get-success.
        StreamsGroupTopologyDescriptionPlugin plugin = mock(StreamsGroupTopologyDescriptionPlugin.class);
        when(plugin.getTopology("foo", 5)).thenReturn(CompletableFuture.completedFuture(sampleTopology()));
        GroupCoordinatorMetrics metrics = mock(GroupCoordinatorMetrics.class);
        StreamsGroupTopologyDescriptionManager manager = newManager(Optional.of(plugin), new MockTopologyDescriptionRuntime(), metrics);
        StreamsGroupDescribeResponseData.DescribedGroup group = describedGroupWithTopology("foo", 5);

        // CALLS_REAL_METHODS so only toDescribeResponse is overridden; any other converter call
        // (none on this path) keeps its real behavior.
        try (MockedStatic<StreamsGroupTopologyDescriptionConverter> converter =
                 mockStatic(StreamsGroupTopologyDescriptionConverter.class, CALLS_REAL_METHODS)) {
            converter.when(() -> StreamsGroupTopologyDescriptionConverter.toDescribeResponse(any()))
                .thenThrow(new RuntimeException("conversion failed"));

            manager.attachTopologyDescriptions(new StreamsGroupDescribeResult(List.of(group), Map.of("foo", 5))).join();
        }

        assertEquals(TOPOLOGY_DESCRIPTION_STATUS_ERROR, group.topologyDescriptionStatus());
        assertNull(group.topologyDescription());
        verify(metrics).recordSensor(GroupCoordinatorMetrics.STREAMS_GROUP_TOPOLOGY_DESCRIPTION_GET_ERROR_SENSOR_NAME);
        verify(metrics, never()).recordSensor(GroupCoordinatorMetrics.STREAMS_GROUP_TOPOLOGY_DESCRIPTION_GET_SUCCESS_SENSOR_NAME);
    }

    @Test
    public void testCleanupTopologyBeforeConversionThrottlesPluginDeleteAfterFailure() {
        // First conversion: the delete fails and the throttle is armed. The classic client
        // retries the join immediately (RebalanceInProgressException skips its retry back-off),
        // so the retry must fail fast without re-invoking the plugin or re-scheduling the mark
        // write while the throttle window is in effect.
        MockTopologyDescriptionRuntime runtime = spy(new MockTopologyDescriptionRuntime());
        StreamsGroupTopologyDescriptionPlugin plugin = mock(StreamsGroupTopologyDescriptionPlugin.class);
        when(plugin.deleteTopology("g")).thenReturn(CompletableFuture.failedFuture(new RuntimeException("boom")));
        StreamsGroupTopologyDescriptionManager manager = newManager(Optional.of(plugin), runtime);

        assertFalse(manager.cleanupTopologyBeforeConversion("g").join());
        assertFalse(manager.cleanupTopologyBeforeConversion("g").join());

        verify(plugin, times(1)).deleteTopology("g");
        verify(runtime, times(1)).markTopologyUncertain("g", false);
    }

    @Test
    public void testCleanupTopologyBeforeConversionSkipsPluginDeleteWhenBarrierWriteFindsGroupChanged() {
        // The barrier write returns false when the group changed underneath the join (revived,
        // converted, or removed) between the cleanup check and the mark: no barrier exists, so the
        // plugin delete must be skipped — it could wipe a live group's topology.
        MockTopologyDescriptionRuntime runtime = new MockTopologyDescriptionRuntime();
        runtime.markTopologyUncertainResult = CompletableFuture.completedFuture(false);
        StreamsGroupTopologyDescriptionPlugin plugin = mock(StreamsGroupTopologyDescriptionPlugin.class);
        StreamsGroupTopologyDescriptionManager manager = newManager(Optional.of(plugin), runtime);

        assertFalse(manager.cleanupTopologyBeforeConversion("g").join());

        verify(plugin, never()).deleteTopology(any());
    }

    @Test
    public void testCleanupTopologyBeforeConversionRecordsDeleteErrorSensor() {
        StreamsGroupTopologyDescriptionPlugin plugin = mock(StreamsGroupTopologyDescriptionPlugin.class);
        when(plugin.deleteTopology("g")).thenReturn(CompletableFuture.failedFuture(new RuntimeException("boom")));
        GroupCoordinatorMetrics metrics = mock(GroupCoordinatorMetrics.class);
        StreamsGroupTopologyDescriptionManager manager = newManager(Optional.of(plugin), new MockTopologyDescriptionRuntime(), metrics);

        manager.cleanupTopologyBeforeConversion("g").join();

        verify(metrics).recordSensor(GroupCoordinatorMetrics.STREAMS_GROUP_TOPOLOGY_DESCRIPTION_DELETE_ERROR_SENSOR_NAME, 1);
        verify(metrics, never()).recordSensor(eq(GroupCoordinatorMetrics.STREAMS_GROUP_TOPOLOGY_DESCRIPTION_DELETE_SUCCESS_SENSOR_NAME), anyDouble());
    }

    @Test
    public void testFinalizeAfterDeleteWritesSingleGroupBatch() {
        MockTopologyDescriptionRuntime runtime = new MockTopologyDescriptionRuntime();
        StreamsGroupTopologyDescriptionManager manager = newManager(
            Optional.of(mock(StreamsGroupTopologyDescriptionPlugin.class)), runtime);

        manager.finalizeAfterDelete("g").join();

        assertEquals(Set.of("g"), runtime.finalizeAfterDeleteBatchGroupIds);
    }

    @Test
    public void testFinalizeAfterDeleteSwallowsWriteFailure() {
        MockTopologyDescriptionRuntime runtime = new MockTopologyDescriptionRuntime();
        runtime.finalizeAfterDeleteBatchResult = CompletableFuture.failedFuture(Errors.NOT_COORDINATOR.exception());
        StreamsGroupTopologyDescriptionManager manager = newManager(
            Optional.of(mock(StreamsGroupTopologyDescriptionPlugin.class)), runtime);

        CompletableFuture<Void> result = manager.finalizeAfterDelete("g");

        assertNull(result.join());
        assertFalse(result.isCompletedExceptionally());
    }

    private static StreamsGroupTopologyDescriptionManager newManager(
        Optional<StreamsGroupTopologyDescriptionPlugin> plugin,
        TopologyDescriptionRuntime runtime
    ) {
        return newManager(plugin, runtime, new GroupCoordinatorMetrics());
    }

    private static StreamsGroupTopologyDescriptionManager newManager(
        Optional<StreamsGroupTopologyDescriptionPlugin> plugin,
        TopologyDescriptionRuntime runtime,
        GroupCoordinatorMetrics metrics
    ) {
        return new StreamsGroupTopologyDescriptionManager(new LogContext(), plugin, new MockTime(), metrics, runtime);
    }

    private static StreamsGroupTopologyDescriptionManager newStartedManager(
        StreamsGroupTopologyDescriptionPlugin plugin,
        TopologyDescriptionRuntime runtime
    ) {
        StreamsGroupTopologyDescriptionManager manager = newManager(Optional.of(plugin), runtime);
        manager.startCleanupCycle(new MockTimer(), 1000L, manager::runCleanupCycle);
        return manager;
    }

    private static StreamsGroupHeartbeatResult heartbeatResult(
        StreamsGroupHeartbeatResponseData data,
        int currentTopologyEpoch,
        int storedTopologyEpoch,
        int failedTopologyEpoch
    ) {
        return new StreamsGroupHeartbeatResult(
            data, Map.<String, CreatableTopic>of(), currentTopologyEpoch, storedTopologyEpoch, failedTopologyEpoch);
    }

    private static StreamsGroupDescribeResponseData.DescribedGroup describedGroupWithTopology(
        String groupId, int topologyEpoch
    ) {
        return new StreamsGroupDescribeResponseData.DescribedGroup()
            .setGroupId(groupId)
            .setErrorCode(Errors.NONE.code())
            .setTopology(new StreamsGroupDescribeResponseData.Topology().setEpoch(topologyEpoch));
    }

    private static StreamsGroupTopologyDescription sampleTopology() {
        return new StreamsGroupTopologyDescription(
            List.of(new StreamsGroupTopologyDescription.Subtopology("sub-0", List.of(
                new StreamsGroupTopologyDescription.Source("src", Set.of("input"), Set.of())))),
            List.of()
        );
    }
}
