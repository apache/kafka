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
package org.apache.kafka.coordinator.group;

import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.errors.UnknownMemberIdException;
import org.apache.kafka.common.internals.Topic;
import org.apache.kafka.common.message.DeleteGroupsResponseData;
import org.apache.kafka.common.message.JoinGroupRequestData;
import org.apache.kafka.common.message.JoinGroupResponseData;
import org.apache.kafka.common.message.StreamsGroupDescribeResponseData;
import org.apache.kafka.common.message.StreamsGroupHeartbeatRequestData;
import org.apache.kafka.common.message.StreamsGroupHeartbeatResponseData;
import org.apache.kafka.common.message.StreamsGroupTopologyDescriptionUpdateRequestData;
import org.apache.kafka.common.message.StreamsGroupTopologyDescriptionUpdateResponseData;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.requests.StreamsGroupDescribeResponse;
import org.apache.kafka.common.utils.MockTime;
import org.apache.kafka.common.utils.internals.BufferSupplier;
import org.apache.kafka.common.utils.internals.LogContext;
import org.apache.kafka.coordinator.common.runtime.CoordinatorRecord;
import org.apache.kafka.coordinator.common.runtime.CoordinatorRuntime;
import org.apache.kafka.coordinator.group.api.streams.StreamsGroupTopologyDescription;
import org.apache.kafka.coordinator.group.api.streams.StreamsGroupTopologyDescriptionPlugin;
import org.apache.kafka.coordinator.group.api.streams.StreamsTopologyDescriptionPermanentFailureException;
import org.apache.kafka.coordinator.group.metrics.GroupCoordinatorMetrics;
import org.apache.kafka.coordinator.group.streams.StreamsGroupDescribeResult;
import org.apache.kafka.coordinator.group.streams.StreamsGroupHeartbeatResult;
import org.apache.kafka.server.share.persister.NoOpStatePersister;
import org.apache.kafka.server.util.timer.MockTimer;

import org.junit.jupiter.api.Test;
import org.mockito.InOrder;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.apache.kafka.coordinator.common.runtime.TestUtil.requestContext;
import static org.apache.kafka.coordinator.group.GroupConfigManagerTest.createConfigManager;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Tests for the topology-description plugin paths added to {@link GroupCoordinatorService}:
 * the new {@code streamsGroupTopologyDescriptionUpdate} RPC, the heartbeat post-processing
 * that sets {@code TopologyDescriptionRequired}, and the back-off interaction.
 */
public class GroupCoordinatorServiceTopologyDescriptionTest {

    private static final TopicPartition GROUP_TP = new TopicPartition(Topic.GROUP_METADATA_TOPIC_NAME, 0);

    @SuppressWarnings("unchecked")
    private static CoordinatorRuntime<GroupCoordinatorShard, CoordinatorRecord> mockRuntime() {
        return (CoordinatorRuntime<GroupCoordinatorShard, CoordinatorRecord>) mock(CoordinatorRuntime.class);
    }

    private static GroupCoordinatorService buildService(
        CoordinatorRuntime<GroupCoordinatorShard, CoordinatorRecord> runtime,
        Optional<StreamsGroupTopologyDescriptionPlugin> plugin,
        boolean startup
    ) {
        return buildService(runtime, plugin, startup, new MockTimer());
    }

    private static GroupCoordinatorService buildService(
        CoordinatorRuntime<GroupCoordinatorShard, CoordinatorRecord> runtime,
        Optional<StreamsGroupTopologyDescriptionPlugin> plugin,
        boolean startup,
        MockTimer timer
    ) {
        return buildService(runtime, plugin, startup, timer, mock(GroupCoordinatorMetrics.class));
    }

    private static GroupCoordinatorService buildService(
        CoordinatorRuntime<GroupCoordinatorShard, CoordinatorRecord> runtime,
        Optional<StreamsGroupTopologyDescriptionPlugin> plugin,
        boolean startup,
        MockTimer timer,
        GroupCoordinatorMetrics metrics
    ) {
        MockTime time = timer.time();
        GroupCoordinatorService service = new GroupCoordinatorService(
            new LogContext(),
            GroupCoordinatorConfigTest.createGroupCoordinatorConfig(4096, 600000L, 24),
            runtime,
            metrics,
            createConfigManager(),
            new NoOpStatePersister(),
            timer,
            null,
            plugin,
            time
        );
        if (startup) {
            service.startup(() -> 1);
        }
        return service;
    }

    @Test
    public void testUpdateRejectedWhenCoordinatorNotActive() throws Exception {
        GroupCoordinatorService service = buildService(mockRuntime(), Optional.empty(), false);

        StreamsGroupTopologyDescriptionUpdateResponseData response = service.streamsGroupTopologyDescriptionUpdate(
            requestContext(ApiKeys.STREAMS_GROUP_TOPOLOGY_DESCRIPTION_UPDATE),
            validUpdateRequest()
        ).get(5, TimeUnit.SECONDS);

        assertEquals(Errors.COORDINATOR_NOT_AVAILABLE.code(), response.errorCode());
    }

    @Test
    public void testUpdateReturnsUnsupportedVersionWhenNoPlugin() throws Exception {
        GroupCoordinatorService service = buildService(mockRuntime(), Optional.empty(), true);

        StreamsGroupTopologyDescriptionUpdateResponseData response = service.streamsGroupTopologyDescriptionUpdate(
            requestContext(ApiKeys.STREAMS_GROUP_TOPOLOGY_DESCRIPTION_UPDATE),
            validUpdateRequest()
        ).get(5, TimeUnit.SECONDS);

        assertEquals(Errors.UNSUPPORTED_VERSION.code(), response.errorCode());
        assertNotNull(response.errorMessage());
    }

    @Test
    public void testUpdateRejectsEmptyMemberId() throws Exception {
        StreamsGroupTopologyDescriptionPlugin plugin = mock(StreamsGroupTopologyDescriptionPlugin.class);
        GroupCoordinatorService service = buildService(mockRuntime(), Optional.of(plugin), true);

        StreamsGroupTopologyDescriptionUpdateResponseData response = service.streamsGroupTopologyDescriptionUpdate(
            requestContext(ApiKeys.STREAMS_GROUP_TOPOLOGY_DESCRIPTION_UPDATE),
            validUpdateRequest().setMemberId("")
        ).get(5, TimeUnit.SECONDS);

        assertEquals(Errors.INVALID_REQUEST.code(), response.errorCode());
        assertEquals("MemberId can't be empty.", response.errorMessage());
    }

    @Test
    public void testUpdateRejectsEmptyGroupId() throws Exception {
        StreamsGroupTopologyDescriptionPlugin plugin = mock(StreamsGroupTopologyDescriptionPlugin.class);
        GroupCoordinatorService service = buildService(mockRuntime(), Optional.of(plugin), true);

        StreamsGroupTopologyDescriptionUpdateResponseData response = service.streamsGroupTopologyDescriptionUpdate(
            requestContext(ApiKeys.STREAMS_GROUP_TOPOLOGY_DESCRIPTION_UPDATE),
            validUpdateRequest().setGroupId("")
        ).get(5, TimeUnit.SECONDS);

        assertEquals(Errors.INVALID_REQUEST.code(), response.errorCode());
    }

    @Test
    public void testUpdateSuccessPersistsStoredEpoch() throws Exception {
        CoordinatorRuntime<GroupCoordinatorShard, CoordinatorRecord> runtime = mockRuntime();
        StreamsGroupTopologyDescriptionPlugin plugin = mock(StreamsGroupTopologyDescriptionPlugin.class);
        when(plugin.setTopology(anyString(), anyInt(), any()))
            .thenReturn(CompletableFuture.completedFuture(null));
        when(runtime.scheduleReadOperation(
            eq("streams-group-topology-description-validate"),
            eq(GROUP_TP),
            any()
        )).thenReturn(CompletableFuture.completedFuture(null));
        when(runtime.scheduleWriteOperation(
            eq("mark-topology-uncertain"),
            any(),
            any()
        )).thenReturn(CompletableFuture.completedFuture(Boolean.TRUE));
        when(runtime.scheduleWriteOperation(
            eq("streams-group-set-stored-topology-epoch"),
            eq(GROUP_TP),
            any()
        )).thenReturn(CompletableFuture.completedFuture(null));

        GroupCoordinatorService service = buildService(runtime, Optional.of(plugin), true);

        StreamsGroupTopologyDescriptionUpdateResponseData response = service.streamsGroupTopologyDescriptionUpdate(
            requestContext(ApiKeys.STREAMS_GROUP_TOPOLOGY_DESCRIPTION_UPDATE),
            validUpdateRequest()
        ).get(5, TimeUnit.SECONDS);

        assertEquals(Errors.NONE.code(), response.errorCode());
        verify(plugin, times(1)).setTopology(eq("foo"), eq(3), any());
        verify(runtime, times(1)).scheduleWriteOperation(
            eq("streams-group-set-stored-topology-epoch"), eq(GROUP_TP), any());

        // Back-off must be cleared on success: a subsequent heartbeat at the same epoch
        // (stored still lags in this mock-only world because the metadata-record write
        // is captured but not replayed) should set the flag again.
        assertTrue(heartbeatTopologyDescriptionRequired(runtime, service, 3, -1, -1));
    }

    @Test
    public void testUpdatePermanentFailurePersistsFailedEpoch() throws Exception {
        CoordinatorRuntime<GroupCoordinatorShard, CoordinatorRecord> runtime = mockRuntime();
        StreamsGroupTopologyDescriptionPlugin plugin = mock(StreamsGroupTopologyDescriptionPlugin.class);
        when(plugin.setTopology(anyString(), anyInt(), any()))
            .thenReturn(CompletableFuture.failedFuture(
                new StreamsTopologyDescriptionPermanentFailureException("too large")));
        when(runtime.scheduleReadOperation(
            eq("streams-group-topology-description-validate"),
            eq(GROUP_TP),
            any()
        )).thenReturn(CompletableFuture.completedFuture(null));
        when(runtime.scheduleWriteOperation(
            eq("mark-topology-uncertain"),
            any(),
            any()
        )).thenReturn(CompletableFuture.completedFuture(Boolean.TRUE));
        when(runtime.scheduleWriteOperation(
            eq("streams-group-set-failed-topology-epoch"),
            eq(GROUP_TP),
            any()
        )).thenReturn(CompletableFuture.completedFuture(null));

        GroupCoordinatorService service = buildService(runtime, Optional.of(plugin), true);

        StreamsGroupTopologyDescriptionUpdateResponseData response = service.streamsGroupTopologyDescriptionUpdate(
            requestContext(ApiKeys.STREAMS_GROUP_TOPOLOGY_DESCRIPTION_UPDATE),
            validUpdateRequest()
        ).get(5, TimeUnit.SECONDS);

        assertEquals(Errors.STREAMS_TOPOLOGY_DESCRIPTION_UPDATE_FAILED.code(), response.errorCode());
        assertEquals("too large", response.errorMessage());
        verify(runtime, times(1)).scheduleWriteOperation(
            eq("streams-group-set-failed-topology-epoch"), eq(GROUP_TP), any());
    }

    @Test
    public void testUpdatePreValidationFailureDoesNotArmBackoff() throws Exception {
        // A fenced/stale member (or, once routing lands, an unauthorized caller) whose
        // validateStreamsGroupMember check fails must not arm the per-group back-off:
        // legitimate members of the same group must still get TopologyDescriptionRequired
        // on their next heartbeat at the same epoch.
        CoordinatorRuntime<GroupCoordinatorShard, CoordinatorRecord> runtime = mockRuntime();
        StreamsGroupTopologyDescriptionPlugin plugin = mock(StreamsGroupTopologyDescriptionPlugin.class);
        when(runtime.scheduleReadOperation(
            eq("streams-group-topology-description-validate"),
            eq(GROUP_TP),
            any()
        )).thenReturn(CompletableFuture.failedFuture(
            new UnknownMemberIdException("Member fenced from the group.")));

        GroupCoordinatorService service = buildService(runtime, Optional.of(plugin), true);

        StreamsGroupTopologyDescriptionUpdateResponseData response = service.streamsGroupTopologyDescriptionUpdate(
            requestContext(ApiKeys.STREAMS_GROUP_TOPOLOGY_DESCRIPTION_UPDATE),
            validUpdateRequest()
        ).get(5, TimeUnit.SECONDS);

        assertEquals(Errors.UNKNOWN_MEMBER_ID.code(), response.errorCode());
        verify(plugin, never()).setTopology(anyString(), anyInt(), any());

        // Pre-plugin failure must leave the back-off untouched. A legitimate heartbeat at
        // the same epoch must still get the flag — otherwise a fenced/unauthorized caller
        // could grief the entire group's re-solicitation until the back-off window expires.
        assertTrue(heartbeatTopologyDescriptionRequired(runtime, service, 3, -1, -1));
    }

    @Test
    public void testHeartbeatSetsTopologyDescriptionRequiredWhenStoredLags() throws Exception {
        CoordinatorRuntime<GroupCoordinatorShard, CoordinatorRecord> runtime = mockRuntime();
        StreamsGroupTopologyDescriptionPlugin plugin = mock(StreamsGroupTopologyDescriptionPlugin.class);
        when(runtime.scheduleWriteOperation(
            eq("streams-group-heartbeat"),
            eq(GROUP_TP),
            any()
        )).thenReturn(CompletableFuture.completedFuture(
            new StreamsGroupHeartbeatResult(new StreamsGroupHeartbeatResponseData(), Map.of(), 5, -1, -1)));

        GroupCoordinatorService service = buildService(runtime, Optional.of(plugin), true);
        StreamsGroupHeartbeatResult result = service.streamsGroupHeartbeat(
            requestContext(ApiKeys.STREAMS_GROUP_HEARTBEAT), validHeartbeatRequest()
        ).get(5, TimeUnit.SECONDS);

        assertTrue(result.data().topologyDescriptionRequired());
    }

    @Test
    public void testHeartbeatSkipsFlagForDepartingMember() throws Exception {
        // A leave heartbeat carries a negative member epoch. Even though the result shows the
        // stored epoch lagging (which would otherwise solicit a push), the gate must not arm
        // the back-off or set the flag for a member on its way out.
        CoordinatorRuntime<GroupCoordinatorShard, CoordinatorRecord> runtime = mockRuntime();
        StreamsGroupTopologyDescriptionPlugin plugin = mock(StreamsGroupTopologyDescriptionPlugin.class);
        when(runtime.scheduleWriteOperation(
            eq("streams-group-heartbeat"),
            eq(GROUP_TP),
            any()
        )).thenReturn(CompletableFuture.completedFuture(
            new StreamsGroupHeartbeatResult(new StreamsGroupHeartbeatResponseData(), Map.of(), 5, -1, -1)));

        GroupCoordinatorService service = buildService(runtime, Optional.of(plugin), true);
        StreamsGroupHeartbeatResult result = service.streamsGroupHeartbeat(
            requestContext(ApiKeys.STREAMS_GROUP_HEARTBEAT),
            validHeartbeatRequest().setMemberEpoch(-1).setTopology(null)
        ).get(5, TimeUnit.SECONDS);

        assertEquals(Errors.NONE.code(), result.data().errorCode());
        assertFalse(result.data().topologyDescriptionRequired());
    }

    @Test
    public void testHeartbeatSkipsFlagOnV0Request() throws Exception {
        CoordinatorRuntime<GroupCoordinatorShard, CoordinatorRecord> runtime = mockRuntime();
        StreamsGroupTopologyDescriptionPlugin plugin = mock(StreamsGroupTopologyDescriptionPlugin.class);
        when(runtime.scheduleWriteOperation(
            eq("streams-group-heartbeat"),
            eq(GROUP_TP),
            any()
        )).thenReturn(CompletableFuture.completedFuture(
            new StreamsGroupHeartbeatResult(new StreamsGroupHeartbeatResponseData(), Map.of(), 5, -1, -1)));

        GroupCoordinatorService service = buildService(runtime, Optional.of(plugin), true);
        StreamsGroupHeartbeatResult result = service.streamsGroupHeartbeat(
            requestContext(ApiKeys.STREAMS_GROUP_HEARTBEAT, (short) 0), validHeartbeatRequest()
        ).get(5, TimeUnit.SECONDS);

        assertFalse(result.data().topologyDescriptionRequired());
    }

    @Test
    public void testShutdownClosesPlugin() throws Exception {
        StreamsGroupTopologyDescriptionPlugin plugin = mock(StreamsGroupTopologyDescriptionPlugin.class);
        GroupCoordinatorService service = buildService(mockRuntime(), Optional.of(plugin), true);
        service.shutdown();
        verify(plugin, times(1)).close();
    }

    @Test
    public void testDeleteGroupsPluginFailureReturnsGroupDeletionFailed() throws Exception {
        CoordinatorRuntime<GroupCoordinatorShard, CoordinatorRecord> runtime = mockRuntime();
        StreamsGroupTopologyDescriptionPlugin plugin = mock(StreamsGroupTopologyDescriptionPlugin.class);
        when(plugin.deleteTopology("foo"))
            .thenReturn(CompletableFuture.failedFuture(new RuntimeException("plugin offline")));

        when(runtime.scheduleWriteOperation(
            eq("delete-share-groups"),
            any(),
            any()
        )).thenReturn(CompletableFuture.completedFuture(Map.of()));
        when(runtime.scheduleReadOperation(
            eq("streams-group-topology-pre-delete"),
            eq(GROUP_TP),
            any()
        )).thenReturn(CompletableFuture.completedFuture(Set.of("foo")));
        when(runtime.scheduleWriteOperation(
            eq("mark-topology-uncertain-batch"),
            any(),
            any()
        )).thenReturn(CompletableFuture.completedFuture(Set.of("foo")));

        GroupCoordinatorService service = buildService(runtime, Optional.of(plugin), true);

        DeleteGroupsResponseData.DeletableGroupResultCollection results =
            service.deleteGroups(
                requestContext(ApiKeys.DELETE_GROUPS),
                List.of("foo"),
                BufferSupplier.NO_CACHING
            ).get(5, TimeUnit.SECONDS);

        DeleteGroupsResponseData.DeletableGroupResult result = results.find("foo");
        assertNotNull(result);
        assertEquals(Errors.GROUP_DELETION_FAILED.code(), result.errorCode());
        // The raw plugin message ("plugin offline") must not be forwarded to the client.
        assertEquals("Topology description plugin failed to delete the topology.", result.errorMessage());
        verify(runtime, never()).scheduleWriteOperation(
            eq("delete-groups"), any(), any());
    }

    @Test
    public void testDeleteGroupsPluginSuccessProceedsToTombstone() throws Exception {
        CoordinatorRuntime<GroupCoordinatorShard, CoordinatorRecord> runtime = mockRuntime();
        StreamsGroupTopologyDescriptionPlugin plugin = mock(StreamsGroupTopologyDescriptionPlugin.class);
        when(plugin.deleteTopology("foo"))
            .thenReturn(CompletableFuture.completedFuture(null));

        when(runtime.scheduleWriteOperation(
            eq("delete-share-groups"),
            any(),
            any()
        )).thenReturn(CompletableFuture.completedFuture(Map.of()));
        when(runtime.scheduleReadOperation(
            eq("streams-group-topology-pre-delete"),
            eq(GROUP_TP),
            any()
        )).thenReturn(CompletableFuture.completedFuture(Set.of("foo")));
        when(runtime.scheduleWriteOperation(
            eq("mark-topology-uncertain-batch"),
            any(),
            any()
        )).thenReturn(CompletableFuture.completedFuture(Set.of("foo")));
        when(runtime.scheduleWriteOperation(
            eq("finalize-stored-topology-epoch-after-delete-batch"),
            eq(GROUP_TP),
            any()
        )).thenReturn(CompletableFuture.completedFuture(null));

        DeleteGroupsResponseData.DeletableGroupResultCollection tombstoneResult =
            new DeleteGroupsResponseData.DeletableGroupResultCollection();
        tombstoneResult.add(new DeleteGroupsResponseData.DeletableGroupResult().setGroupId("foo"));
        when(runtime.scheduleWriteOperation(
            eq("delete-groups"),
            eq(GROUP_TP),
            any()
        )).thenReturn(CompletableFuture.completedFuture(tombstoneResult));

        GroupCoordinatorService service = buildService(runtime, Optional.of(plugin), true);

        DeleteGroupsResponseData.DeletableGroupResultCollection results =
            service.deleteGroups(
                requestContext(ApiKeys.DELETE_GROUPS),
                List.of("foo"),
                BufferSupplier.NO_CACHING
            ).get(5, TimeUnit.SECONDS);

        DeleteGroupsResponseData.DeletableGroupResult result = results.find("foo");
        assertNotNull(result);
        assertEquals(Errors.NONE.code(), result.errorCode());
        assertNull(result.errorMessage());
        verify(plugin, times(1)).deleteTopology("foo");
        // The successful plugin delete is smart-finalized before the tombstone, so a group that
        // was revived past the tombstone cannot keep a raced push's epoch over the emptied plugin.
        verify(runtime, times(1)).scheduleWriteOperation(
            eq("finalize-stored-topology-epoch-after-delete-batch"), eq(GROUP_TP), any());
        verify(runtime, times(1)).scheduleWriteOperation(
            eq("delete-groups"), eq(GROUP_TP), any());
    }

    @Test
    public void testDeleteGroupsWithoutPluginSkipsPluginCall() throws Exception {
        CoordinatorRuntime<GroupCoordinatorShard, CoordinatorRecord> runtime = mockRuntime();
        when(runtime.scheduleWriteOperation(
            eq("delete-share-groups"),
            any(),
            any()
        )).thenReturn(CompletableFuture.completedFuture(Map.of()));

        DeleteGroupsResponseData.DeletableGroupResultCollection tombstoneResult =
            new DeleteGroupsResponseData.DeletableGroupResultCollection();
        tombstoneResult.add(new DeleteGroupsResponseData.DeletableGroupResult().setGroupId("foo"));
        when(runtime.scheduleWriteOperation(
            eq("delete-groups"),
            eq(GROUP_TP),
            any()
        )).thenReturn(CompletableFuture.completedFuture(tombstoneResult));

        GroupCoordinatorService service = buildService(runtime, Optional.empty(), true);

        DeleteGroupsResponseData.DeletableGroupResultCollection results =
            service.deleteGroups(
                requestContext(ApiKeys.DELETE_GROUPS),
                List.of("foo"),
                BufferSupplier.NO_CACHING
            ).get(5, TimeUnit.SECONDS);

        DeleteGroupsResponseData.DeletableGroupResult result = results.find("foo");
        assertNotNull(result);
        assertEquals(Errors.NONE.code(), result.errorCode());
        verify(runtime, never()).scheduleReadOperation(
            eq("streams-group-topology-pre-delete"), any(), any());
        verify(runtime, times(1)).scheduleWriteOperation(
            eq("delete-groups"), eq(GROUP_TP), any());
    }

    @Test
    public void testDeleteGroupsMixedPluginOutcome() throws Exception {
        // Two streams groups on the same partition; plugin succeeds for "good", fails for "bad".
        // Only "good" should reach the underlying delete-groups write; "bad" surfaces as
        // GROUP_DELETION_FAILED in the response.
        CoordinatorRuntime<GroupCoordinatorShard, CoordinatorRecord> runtime = mockRuntime();
        StreamsGroupTopologyDescriptionPlugin plugin = mock(StreamsGroupTopologyDescriptionPlugin.class);
        when(plugin.deleteTopology("good"))
            .thenReturn(CompletableFuture.completedFuture(null));
        when(plugin.deleteTopology("bad"))
            .thenReturn(CompletableFuture.failedFuture(new RuntimeException("rejected")));

        when(runtime.scheduleWriteOperation(
            eq("delete-share-groups"),
            any(),
            any()
        )).thenReturn(CompletableFuture.completedFuture(Map.of()));
        when(runtime.scheduleReadOperation(
            eq("streams-group-topology-pre-delete"),
            eq(GROUP_TP),
            any()
        )).thenReturn(CompletableFuture.completedFuture(Set.of("good", "bad")));
        when(runtime.scheduleWriteOperation(
            eq("mark-topology-uncertain-batch"),
            any(),
            any()
        )).thenReturn(CompletableFuture.completedFuture(Set.of("good", "bad")));
        when(runtime.scheduleWriteOperation(
            eq("finalize-stored-topology-epoch-after-delete-batch"),
            any(),
            any()
        )).thenReturn(CompletableFuture.completedFuture(null));

        DeleteGroupsResponseData.DeletableGroupResultCollection tombstoneResult =
            new DeleteGroupsResponseData.DeletableGroupResultCollection();
        tombstoneResult.add(new DeleteGroupsResponseData.DeletableGroupResult().setGroupId("good"));
        when(runtime.scheduleWriteOperation(
            eq("delete-groups"),
            eq(GROUP_TP),
            any()
        )).thenReturn(CompletableFuture.completedFuture(tombstoneResult));

        GroupCoordinatorService service = buildService(runtime, Optional.of(plugin), true);

        DeleteGroupsResponseData.DeletableGroupResultCollection results =
            service.deleteGroups(
                requestContext(ApiKeys.DELETE_GROUPS),
                List.of("good", "bad"),
                BufferSupplier.NO_CACHING
            ).get(5, TimeUnit.SECONDS);

        DeleteGroupsResponseData.DeletableGroupResult goodResult = results.find("good");
        assertNotNull(goodResult);
        assertEquals(Errors.NONE.code(), goodResult.errorCode());

        DeleteGroupsResponseData.DeletableGroupResult badResult = results.find("bad");
        assertNotNull(badResult);
        assertEquals(Errors.GROUP_DELETION_FAILED.code(), badResult.errorCode());
        assertEquals("Topology description plugin failed to delete the topology.", badResult.errorMessage());
    }

    @Test
    public void testDeleteGroupsMarksUncertainBeforePluginDelete() throws Exception {
        CoordinatorRuntime<GroupCoordinatorShard, CoordinatorRecord> runtime = mockRuntime();
        StreamsGroupTopologyDescriptionPlugin plugin = mock(StreamsGroupTopologyDescriptionPlugin.class);
        when(plugin.deleteTopology("g")).thenReturn(CompletableFuture.completedFuture(null));

        when(runtime.scheduleWriteOperation(eq("delete-share-groups"), any(), any()))
            .thenReturn(CompletableFuture.completedFuture(Map.of()));
        when(runtime.scheduleReadOperation(eq("streams-group-topology-pre-delete"), any(), any()))
            .thenReturn(CompletableFuture.completedFuture(Set.of("g")));
        when(runtime.scheduleWriteOperation(eq("mark-topology-uncertain-batch"), any(), any()))
            .thenReturn(CompletableFuture.completedFuture(Set.of("g")));
        when(runtime.scheduleWriteOperation(eq("finalize-stored-topology-epoch-after-delete-batch"), any(), any()))
            .thenReturn(CompletableFuture.completedFuture(null));

        DeleteGroupsResponseData.DeletableGroupResultCollection tombstoneResult =
            new DeleteGroupsResponseData.DeletableGroupResultCollection();
        tombstoneResult.add(new DeleteGroupsResponseData.DeletableGroupResult().setGroupId("g"));
        when(runtime.scheduleWriteOperation(eq("delete-groups"), eq(GROUP_TP), any()))
            .thenReturn(CompletableFuture.completedFuture(tombstoneResult));

        GroupCoordinatorService service = buildService(runtime, Optional.of(plugin), true);
        service.deleteGroups(
            requestContext(ApiKeys.DELETE_GROUPS),
            List.of("g"),
            BufferSupplier.NO_CACHING
        ).get(5, TimeUnit.SECONDS);

        InOrder inOrder = inOrder(runtime, plugin);
        inOrder.verify(runtime).scheduleWriteOperation(eq("mark-topology-uncertain-batch"), any(), any());
        inOrder.verify(plugin).deleteTopology("g");
        inOrder.verify(runtime).scheduleWriteOperation(eq("finalize-stored-topology-epoch-after-delete-batch"), any(), any());
        inOrder.verify(runtime).scheduleWriteOperation(eq("delete-groups"), any(), any());
    }

    @Test
    public void testCleanupCycleMarksUncertainThenDeletesThenFinalizes() {
        // The cycle must write the UNCERTAIN barrier batch before the plugin delete and run the
        // smart finalize after it, in that order.
        CoordinatorRuntime<GroupCoordinatorShard, CoordinatorRecord> runtime = mockRuntime();
        StreamsGroupTopologyDescriptionPlugin plugin = mock(StreamsGroupTopologyDescriptionPlugin.class);
        when(plugin.deleteTopology("foo")).thenReturn(CompletableFuture.completedFuture(null));

        Set<String> eligible = Set.of("foo");
        when(runtime.scheduleReadAllOperation(eq("list-streams-groups-needing-topology-cleanup"), any()))
            .thenReturn(List.of(CompletableFuture.completedFuture(eligible)));
        when(runtime.scheduleWriteOperation(eq("mark-topology-uncertain-batch"), any(), any()))
            .thenReturn(CompletableFuture.completedFuture(Set.of("foo")));
        when(runtime.scheduleWriteOperation(eq("finalize-stored-topology-epoch-after-delete-batch"), any(), any()))
            .thenReturn(CompletableFuture.completedFuture(null));

        GroupCoordinatorService service = buildService(runtime, Optional.of(plugin), true);
        service.streamsGroupTopologyDescriptionManager().runCleanupCycle();

        InOrder inOrder = inOrder(runtime, plugin);
        inOrder.verify(runtime).scheduleWriteOperation(eq("mark-topology-uncertain-batch"), any(), any());
        inOrder.verify(plugin).deleteTopology("foo");
        inOrder.verify(runtime).scheduleWriteOperation(eq("finalize-stored-topology-epoch-after-delete-batch"), any(), any());
    }

    @Test
    public void testShutdownCancelsScheduledCleanupTask() throws Exception {
        // startup() with a plugin configured arms the manager's periodic cleanup tick;
        // shutdown() must close the manager so the timer queue does not retain a
        // self-rescheduling task referencing a torn-down runtime. MockTimer.size() filters
        // cancelled entries, so observing 1 → 0 confirms manager.close()'s cancel() landed;
        // advancing the clock past the interval afterwards must not fire the task — both
        // the queue-skip on cancellation and the TimerTask body's running==false defensive
        // return guard against it.
        CoordinatorRuntime<GroupCoordinatorShard, CoordinatorRecord> runtime = mockRuntime();
        StreamsGroupTopologyDescriptionPlugin plugin = mock(StreamsGroupTopologyDescriptionPlugin.class);
        MockTimer timer = new MockTimer();
        GroupCoordinatorService service = buildService(runtime, Optional.of(plugin), true, timer);

        assertEquals(1, timer.size());

        service.shutdown();

        assertEquals(0, timer.size());
        // No cycle should fire even with the clock advanced well past the cleanup interval.
        timer.advanceClock(Duration.ofHours(2).toMillis());
        verify(runtime, never()).scheduleReadAllOperation(
            eq("list-streams-groups-needing-topology-cleanup"), any());
    }

    @Test
    public void testShutdownSafeWhenNoCleanupTaskScheduled() {
        // Plugin absent => manager.startCleanupCycle short-circuits before scheduling a tick,
        // so the scheduledTask field stays null. shutdown() must tolerate the null snapshot
        // without throwing — broker close paths must not propagate.
        CoordinatorRuntime<GroupCoordinatorShard, CoordinatorRecord> runtime = mockRuntime();
        MockTimer timer = new MockTimer();
        GroupCoordinatorService service = buildService(runtime, Optional.empty(), true, timer);

        assertEquals(0, timer.size());
        service.shutdown();
        assertEquals(0, timer.size());
    }

    @Test
    public void testDescribeWithIncludeFlagDisabledLeavesStatusDefault() throws Exception {
        // includeTopologyDescription=false -> plugin is not consulted regardless of whether
        // the group would otherwise be eligible. TopologyDescriptionStatus stays at the
        // default 0 (NOT_REQUESTED) and the response carries no topologyDescription.
        CoordinatorRuntime<GroupCoordinatorShard, CoordinatorRecord> runtime = mockRuntime();
        StreamsGroupTopologyDescriptionPlugin plugin = mock(StreamsGroupTopologyDescriptionPlugin.class);

        StreamsGroupDescribeResponseData.DescribedGroup describedGroup = describedGroupWithTopology("foo", 5);
        when(runtime.scheduleReadOperation(eq("streams-group-describe"), eq(GROUP_TP), any()))
            .thenReturn(CompletableFuture.completedFuture(
                new StreamsGroupDescribeResult(List.of(describedGroup), Map.of("foo", 5))));

        GroupCoordinatorService service = buildService(runtime, Optional.of(plugin), true);
        List<StreamsGroupDescribeResponseData.DescribedGroup> result = service.streamsGroupDescribe(
            requestContext(ApiKeys.STREAMS_GROUP_DESCRIBE), List.of("foo"), false
        ).get(5, TimeUnit.SECONDS);

        assertEquals(1, result.size());
        assertEquals(StreamsGroupDescribeResponse.TOPOLOGY_DESCRIPTION_STATUS_NOT_REQUESTED, result.get(0).topologyDescriptionStatus());
        assertNull(result.get(0).topologyDescription());
        verify(plugin, never()).getTopology(anyString(), anyInt());
    }

    @Test
    public void testDescribeAttachesAvailableWhenPluginReturnsTopology() throws Exception {
        // Happy path: storedEpoch == currentEpoch, plugin returns a non-null topology, the
        // wire-schema topology is attached and the status becomes AVAILABLE.
        CoordinatorRuntime<GroupCoordinatorShard, CoordinatorRecord> runtime = mockRuntime();
        StreamsGroupTopologyDescriptionPlugin plugin = mock(StreamsGroupTopologyDescriptionPlugin.class);

        StreamsGroupTopologyDescription pojo = new StreamsGroupTopologyDescription(
            List.of(new StreamsGroupTopologyDescription.Subtopology("sub-0", List.of(
                new StreamsGroupTopologyDescription.Source("src", Set.of("input"), Set.of())))),
            List.of()
        );
        when(plugin.getTopology("foo", 5)).thenReturn(CompletableFuture.completedFuture(pojo));

        StreamsGroupDescribeResponseData.DescribedGroup describedGroup = describedGroupWithTopology("foo", 5);
        when(runtime.scheduleReadOperation(eq("streams-group-describe"), eq(GROUP_TP), any()))
            .thenReturn(CompletableFuture.completedFuture(
                new StreamsGroupDescribeResult(List.of(describedGroup), Map.of("foo", 5))));

        GroupCoordinatorService service = buildService(runtime, Optional.of(plugin), true);
        List<StreamsGroupDescribeResponseData.DescribedGroup> result = service.streamsGroupDescribe(
            requestContext(ApiKeys.STREAMS_GROUP_DESCRIBE), List.of("foo"), true
        ).get(5, TimeUnit.SECONDS);

        StreamsGroupDescribeResponseData.DescribedGroup g = result.get(0);
        assertEquals(StreamsGroupDescribeResponse.TOPOLOGY_DESCRIPTION_STATUS_AVAILABLE, g.topologyDescriptionStatus());
        assertNotNull(g.topologyDescription());
        assertEquals(1, g.topologyDescription().subtopologies().size());
        assertEquals("sub-0", g.topologyDescription().subtopologies().get(0).subtopologyId());
    }

    private static StreamsGroupDescribeResponseData.DescribedGroup describedGroupWithTopology(
        String groupId, int topologyEpoch
    ) {
        return new StreamsGroupDescribeResponseData.DescribedGroup()
            .setGroupId(groupId)
            .setErrorCode(Errors.NONE.code())
            .setTopology(new StreamsGroupDescribeResponseData.Topology().setEpoch(topologyEpoch));
    }

    private static StreamsGroupTopologyDescriptionUpdateRequestData validUpdateRequest() {
        return new StreamsGroupTopologyDescriptionUpdateRequestData()
            .setGroupId("foo")
            .setMemberId(Uuid.randomUuid().toString())
            .setTopologyEpoch(3)
            .setTopologyDescription(
                new StreamsGroupTopologyDescriptionUpdateRequestData.TopologyDescription()
                    .setSubtopologies(List.of())
                    .setGlobalStores(List.of()));
    }

    private static StreamsGroupHeartbeatRequestData validHeartbeatRequest() {
        return new StreamsGroupHeartbeatRequestData()
            .setGroupId("foo")
            .setMemberId(Uuid.randomUuid().toString())
            .setMemberEpoch(0)
            .setRebalanceTimeoutMs(1500)
            .setActiveTasks(List.of())
            .setStandbyTasks(List.of())
            .setWarmupTasks(List.of())
            .setTopology(new StreamsGroupHeartbeatRequestData.Topology());
    }

    /**
     * Drive a heartbeat through the service after an update test and report whether the
     * topology-description-required flag was set on the response. Used to observe the
     * back-off state behaviourally: the flag is set iff the back-off window is not in
     * effect for the given epoch, so the assertion stands in for "back-off cleared" vs
     * "back-off armed".
     */
    private static boolean heartbeatTopologyDescriptionRequired(
        CoordinatorRuntime<GroupCoordinatorShard, CoordinatorRecord> runtime,
        GroupCoordinatorService service,
        int currentEpoch,
        int storedEpoch,
        int failedEpoch
    ) throws Exception {
        when(runtime.scheduleWriteOperation(
            eq("streams-group-heartbeat"),
            eq(GROUP_TP),
            any()
        )).thenReturn(CompletableFuture.completedFuture(new StreamsGroupHeartbeatResult(
            new StreamsGroupHeartbeatResponseData(),
            Map.of(),
            currentEpoch,
            storedEpoch,
            failedEpoch
        )));
        StreamsGroupHeartbeatResult result = service.streamsGroupHeartbeat(
            requestContext(ApiKeys.STREAMS_GROUP_HEARTBEAT), validHeartbeatRequest()
        ).get(5, TimeUnit.SECONDS);
        return result.data().topologyDescriptionRequired();
    }

    private static JoinGroupRequestData classicJoinRequest(String groupId) {
        return new JoinGroupRequestData()
            .setGroupId(groupId)
            .setSessionTimeoutMs(30000);
    }

    @Test
    public void testClassicJoinDeletesTopologyBeforeConvertingEmptyStreamsGroup() throws Exception {
        CoordinatorRuntime<GroupCoordinatorShard, CoordinatorRecord> runtime = mockRuntime();
        StreamsGroupTopologyDescriptionPlugin plugin = mock(StreamsGroupTopologyDescriptionPlugin.class);
        when(plugin.deleteTopology("g")).thenReturn(CompletableFuture.completedFuture(null));
        when(runtime.scheduleWriteOperation(eq("mark-topology-uncertain"), any(), any()))
            .thenReturn(CompletableFuture.completedFuture(Boolean.TRUE));
        when(runtime.scheduleWriteOperation(eq("finalize-stored-topology-epoch-after-delete-batch"), any(), any()))
            .thenReturn(CompletableFuture.completedFuture(null));
        // The first classic-group-join detects the empty streams group with a stored topology and
        // returns true (cleanup needed, no conversion); the second runs after cleanup and converts,
        // returning false.
        when(runtime.scheduleWriteOperation(eq("classic-group-join"), any(), any()))
            .thenReturn(CompletableFuture.completedFuture(Boolean.TRUE))
            .thenReturn(CompletableFuture.completedFuture(Boolean.FALSE));

        GroupCoordinatorService service = buildService(runtime, Optional.of(plugin), true);
        // classicGroupJoin completes responseFuture internally; with a mock runtime that operation
        // never runs, so we await the scheduling of the join writes rather than the response.
        service.joinGroup(requestContext(ApiKeys.JOIN_GROUP), classicJoinRequest("g"), BufferSupplier.NO_CACHING);

        verify(runtime, timeout(5000).times(2)).scheduleWriteOperation(eq("classic-group-join"), any(), any());
        // The successful conversion delete is smart-finalized after the re-join: a no-op for the
        // converted group, but it heals a raced push if the group was revived in between.
        verify(runtime, timeout(5000).times(1)).scheduleWriteOperation(
            eq("finalize-stored-topology-epoch-after-delete-batch"), any(), any());
        InOrder inOrder = inOrder(runtime, plugin);
        inOrder.verify(runtime).scheduleWriteOperation(eq("classic-group-join"), any(), any());
        inOrder.verify(runtime).scheduleWriteOperation(eq("mark-topology-uncertain"), any(), any());
        inOrder.verify(plugin).deleteTopology("g");
        inOrder.verify(runtime).scheduleWriteOperation(eq("classic-group-join"), any(), any());
        inOrder.verify(runtime).scheduleWriteOperation(eq("finalize-stored-topology-epoch-after-delete-batch"), any(), any());
    }

    @Test
    public void testClassicJoinFailsWhenPluginDeleteFailsAndDoesNotConvert() throws Exception {
        CoordinatorRuntime<GroupCoordinatorShard, CoordinatorRecord> runtime = mockRuntime();
        StreamsGroupTopologyDescriptionPlugin plugin = mock(StreamsGroupTopologyDescriptionPlugin.class);
        when(plugin.deleteTopology("g"))
            .thenReturn(CompletableFuture.failedFuture(new RuntimeException("boom")));
        when(runtime.scheduleWriteOperation(eq("mark-topology-uncertain"), any(), any()))
            .thenReturn(CompletableFuture.completedFuture(Boolean.TRUE));
        // The single classic-group-join detects the empty streams group and returns true; the
        // post-cleanup conversion never runs because the plugin delete fails.
        when(runtime.scheduleWriteOperation(eq("classic-group-join"), any(), any()))
            .thenReturn(CompletableFuture.completedFuture(Boolean.TRUE));

        GroupCoordinatorService service = buildService(runtime, Optional.of(plugin), true);
        JoinGroupResponseData resp = service.joinGroup(
            requestContext(ApiKeys.JOIN_GROUP), classicJoinRequest("g"), BufferSupplier.NO_CACHING)
            .get(5, TimeUnit.SECONDS);

        assertEquals(Errors.REBALANCE_IN_PROGRESS.code(), resp.errorCode());
        verify(runtime, times(1)).scheduleWriteOperation(eq("classic-group-join"), any(), any());
    }

    @Test
    public void testClassicJoinSkipsPluginDeleteWhenGroupAlreadyClassic() throws Exception {
        CoordinatorRuntime<GroupCoordinatorShard, CoordinatorRecord> runtime = mockRuntime();
        StreamsGroupTopologyDescriptionPlugin plugin = mock(StreamsGroupTopologyDescriptionPlugin.class);
        // The single classic-group-join finds an already-classic group, completes the response and
        // returns false (no cleanup needed).
        when(runtime.scheduleWriteOperation(eq("classic-group-join"), any(), any()))
            .thenReturn(CompletableFuture.completedFuture(Boolean.FALSE));

        GroupCoordinatorService service = buildService(runtime, Optional.of(plugin), true);
        service.joinGroup(requestContext(ApiKeys.JOIN_GROUP), classicJoinRequest("g"), BufferSupplier.NO_CACHING);

        verify(runtime, timeout(5000)).scheduleWriteOperation(eq("classic-group-join"), any(), any());
        verify(runtime, times(1)).scheduleWriteOperation(eq("classic-group-join"), any(), any());
        verify(runtime, never()).scheduleWriteOperation(eq("mark-topology-uncertain"), any(), any());
        verify(plugin, never()).deleteTopology(any());
    }
}
