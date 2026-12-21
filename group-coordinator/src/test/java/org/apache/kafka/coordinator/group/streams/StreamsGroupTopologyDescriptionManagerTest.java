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
import org.apache.kafka.common.errors.UnknownMemberIdException;
import org.apache.kafka.common.message.CreateTopicsRequestData.CreatableTopic;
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

import org.junit.jupiter.api.Test;
import org.mockito.InOrder;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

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
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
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
        runtime.validateSetTopologyResult = CompletableFuture.failedFuture(new UnknownMemberIdException("Member fenced from the group."));
        StreamsGroupTopologyDescriptionManager manager = new StreamsGroupTopologyDescriptionManager(
            new LogContext(), Optional.of(new MockUnreachablePlugin()), new MockTime(), new GroupCoordinatorMetrics(), runtime);
        manager.armBackoff("group", 5);
        StreamsGroupTopologyDescriptionBackoff.Entry entryBeforePush = manager.backoff().entry("group");

        CompletableFuture<StreamsGroupTopologyDescriptionUpdateResponseData> result = manager.pushTopology(
            "group", "member", 5, new StreamsGroupTopologyDescriptionUpdateRequestData.TopologyDescription());

        CompletionException thrown = assertThrows(CompletionException.class, result::join);
        assertInstanceOf(UnknownMemberIdException.class, thrown.getCause());
        assertSame(entryBeforePush, manager.backoff().entry("group"));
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
        StreamsGroupTopologyDescriptionManager manager = new StreamsGroupTopologyDescriptionManager(
            new LogContext(), Optional.of(new MockDeleteTopologyPlugin(Set.of())),
            new MockTime(), new GroupCoordinatorMetrics(), runtime);
        // Only startCleanupCycle's running flag matters here; the timer never advances so the
        // task it schedules never fires, and this test drives runCleanupCycle directly instead.
        manager.startCleanupCycle(new MockTimer(), 1000L, manager::runCleanupCycle);

        manager.runCleanupCycle().join();

        assertEquals(Set.of("g1"), runtime.markTopologyUncertainBatchGroupIds);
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

    private static StreamsGroupHeartbeatResult heartbeatResult(
        StreamsGroupHeartbeatResponseData data,
        int currentTopologyEpoch,
        int storedTopologyEpoch,
        int failedTopologyEpoch
    ) {
        return new StreamsGroupHeartbeatResult(
            data, Map.<String, CreatableTopic>of(), currentTopologyEpoch, storedTopologyEpoch, failedTopologyEpoch);
    }
}
