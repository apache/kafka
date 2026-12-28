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

import org.apache.kafka.clients.consumer.CloseOptions;
import org.apache.kafka.clients.consumer.internals.events.BackgroundEvent;
import org.apache.kafka.clients.consumer.internals.events.BackgroundEventHandler;
import org.apache.kafka.clients.consumer.internals.events.ErrorEvent;
import org.apache.kafka.clients.consumer.internals.events.StreamsOnAllTasksLostCallbackCompletedEvent;
import org.apache.kafka.clients.consumer.internals.events.StreamsOnAllTasksLostCallbackNeededEvent;
import org.apache.kafka.clients.consumer.internals.events.StreamsOnTasksAssignedCallbackCompletedEvent;
import org.apache.kafka.clients.consumer.internals.events.StreamsOnTasksRevokedCallbackCompletedEvent;
import org.apache.kafka.clients.consumer.internals.events.StreamsOnTasksRevokedCallbackNeededEvent;
import org.apache.kafka.clients.consumer.internals.events.StreamsTasksAssignedEvent;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.MetricName;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.message.StreamsGroupHeartbeatResponseData;
import org.apache.kafka.common.metrics.Metrics;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.requests.StreamsGroupHeartbeatRequest;
import org.apache.kafka.common.requests.StreamsGroupHeartbeatResponse;
import org.apache.kafka.common.utils.MockTime;
import org.apache.kafka.common.utils.Time;
import org.apache.kafka.common.utils.internals.LogContext;
import org.apache.kafka.test.TestUtils;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Captor;
import org.mockito.InOrder;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.mockito.junit.jupiter.MockitoExtension;

import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.SortedSet;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.apache.kafka.clients.consumer.internals.ConsumerUtils.CONSUMER_METRIC_GROUP_PREFIX;
import static org.apache.kafka.clients.consumer.internals.ConsumerUtils.COORDINATOR_METRICS_SUFFIX;
import static org.apache.kafka.common.requests.ShareGroupHeartbeatRequest.LEAVE_GROUP_MEMBER_EPOCH;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
public class StreamsMembershipManagerTest {

    private static final String GROUP_ID = "test-group";
    private static final String INSTANCE_ID = "instance-1";
    private static final int MEMBER_EPOCH = 1;

    private static final String SUBTOPOLOGY_ID_0 = "subtopology-0";
    private static final String SUBTOPOLOGY_ID_1 = "subtopology-1";
    private static final String UNKNOWN_SUBTOPOLOGY_ID = "subtopology-not-in-this-topology";

    private static final String TOPIC_0 = "topic-0";
    private static final String TOPIC_1 = "topic-1";

    private static final int PARTITION_0 = 0;
    private static final int PARTITION_1 = 1;
    private static final int PARTITION_2 = 2;

    private final Time time = new MockTime(0);
    private final Metrics metrics = new Metrics(time);

    private StreamsMembershipManager membershipManager;

    private ConsumerMetadata metadata;

    @Mock
    private ConsumerSubscriptionState subscriptionState;

    @Mock
    private BackgroundEventHandler backgroundEventHandler;

    @Mock
    private StreamsRebalanceData streamsRebalanceData;

    @Mock
    private MemberStateListener memberStateListener;

    @Captor
    private ArgumentCaptor<StreamsTasksAssignedEvent> tasksAssignedEventCaptor;
    private int tasksAssignedAddCount = 0;

    @Captor
    private ArgumentCaptor<StreamsOnTasksRevokedCallbackNeededEvent> onTasksRevokedCallbackNeededEventCaptor;

    @Captor
    private ArgumentCaptor<StreamsOnAllTasksLostCallbackNeededEvent> onAllTasksLostCallbackNeededEventCaptor;

    @BeforeEach
    public void setup() {
        metadata = mock(ConsumerMetadata.class);
        membershipManager = new StreamsMembershipManager(
            GROUP_ID,
            Optional.empty(),
            streamsRebalanceData, subscriptionState, backgroundEventHandler,
            new LogContext("test"),
            time,
            metrics,
            metadata
        );
        membershipManager.registerStateListener(memberStateListener);
        verifyInStateUnsubscribed(membershipManager);
    }

    @Test
    public void testAssignedPartitionCountMetricRegistered() {
        MetricName metricName = metrics.metricName(
                "assigned-partitions",
                CONSUMER_METRIC_GROUP_PREFIX + COORDINATOR_METRICS_SUFFIX
        );
        assertNotNull(metrics.metric(metricName), "Metric assigned-partitions should have been registered");
    }

    @Test
    public void testUnexpectedErrorInHeartbeatResponse() {
        final String errorMessage = "Nobody expects the Spanish Inquisition!";
        final StreamsGroupHeartbeatResponseData responseData = new StreamsGroupHeartbeatResponseData()
            .setErrorCode(Errors.GROUP_AUTHORIZATION_FAILED.code())
            .setErrorMessage(errorMessage);
        final StreamsGroupHeartbeatResponse response = new StreamsGroupHeartbeatResponse(responseData);

        final IllegalArgumentException exception = assertThrows(
            IllegalArgumentException.class,
            () -> membershipManager.onHeartbeatSuccess(response)
        );

        assertEquals(
            "Unexpected error in Heartbeat response. Expected no error, but received: "
                + Errors.GROUP_AUTHORIZATION_FAILED.name()
                + " with message: '" + errorMessage + "'",
            exception.getMessage()
        );
    }

    @Test
    public void testActiveTasksAreNullInHeartbeatResponse() {
        testTasksAreNullInHeartbeatResponse(null, List.of(), List.of());
    }

    @Test
    public void testStandbyTasksAreNullInHeartbeatResponse() {
        testTasksAreNullInHeartbeatResponse(List.of(), null, List.of());
    }

    @Test
    public void testWarmupTasksAreNullInHeartbeatResponse() {
        testTasksAreNullInHeartbeatResponse(List.of(), List.of(), null);
    }

    private void testTasksAreNullInHeartbeatResponse(final List<StreamsGroupHeartbeatResponseData.TaskIds> activeTasks,
                                                     final List<StreamsGroupHeartbeatResponseData.TaskIds> standbyTasks,
                                                     final List<StreamsGroupHeartbeatResponseData.TaskIds> warmupTasks) {
        joining();
        final StreamsGroupHeartbeatResponse response = makeHeartbeatResponse(activeTasks, standbyTasks, warmupTasks);

        final IllegalStateException exception = assertThrows(
            IllegalStateException.class,
            () -> membershipManager.onHeartbeatSuccess(response)
        );

        assertEquals(
            "Invalid response data, task collections must be all null or all non-null: " + response.data(),
            exception.getMessage()
        );
    }

    @Test
    public void testActiveTaskOfUnknownSubtopologyInHeartbeatResponseFailsMember() {
        testTasksOfUnknownSubtopologyInHeartbeatResponseFailMember(
            List.of(taskIds(UNKNOWN_SUBTOPOLOGY_ID, List.of(PARTITION_0))),
            List.of(),
            List.of()
        );
    }

    @Test
    public void testStandbyTaskOfUnknownSubtopologyInHeartbeatResponseFailsMember() {
        testTasksOfUnknownSubtopologyInHeartbeatResponseFailMember(
            List.of(),
            List.of(taskIds(UNKNOWN_SUBTOPOLOGY_ID, List.of(PARTITION_0))),
            List.of()
        );
    }

    @Test
    public void testWarmupTaskOfUnknownSubtopologyInHeartbeatResponseFailsMember() {
        testTasksOfUnknownSubtopologyInHeartbeatResponseFailMember(
            List.of(),
            List.of(),
            List.of(taskIds(UNKNOWN_SUBTOPOLOGY_ID, List.of(PARTITION_0)))
        );
    }

    @Test
    public void testKnownTasksAlongsideUnknownSubtopologyInHeartbeatResponseFailMember() {
        // The known part of the assignment is not applied either: a task of an unknown subtopology cannot be resolved
        // to topic partitions, so there is no correct subset of the assignment to run.
        testTasksOfUnknownSubtopologyInHeartbeatResponseFailMember(
            List.of(
                taskIds(SUBTOPOLOGY_ID_0, List.of(PARTITION_0)),
                taskIds(UNKNOWN_SUBTOPOLOGY_ID, List.of(PARTITION_0))
            ),
            List.of(),
            List.of()
        );
    }

    private void testTasksOfUnknownSubtopologyInHeartbeatResponseFailMember(
        final List<StreamsGroupHeartbeatResponseData.TaskIds> activeTasks,
        final List<StreamsGroupHeartbeatResponseData.TaskIds> standbyTasks,
        final List<StreamsGroupHeartbeatResponseData.TaskIds> warmupTasks
    ) {
        setupStreamsRebalanceDataWithOneSubtopologyOneSourceTopic(SUBTOPOLOGY_ID_0, TOPIC_0);
        joining();

        // Must not throw: the exception would be swallowed by the heartbeat response callback, leaving the member
        // unable to ever reconcile again.
        assertDoesNotThrow(() -> membershipManager.onHeartbeatSuccess(
            makeHeartbeatResponse(activeTasks, standbyTasks, warmupTasks)));

        verifyInStateFatal(membershipManager);
        final ArgumentCaptor<BackgroundEvent> eventCaptor = ArgumentCaptor.forClass(BackgroundEvent.class);
        verify(backgroundEventHandler, atLeastOnce()).add(eventCaptor.capture());
        final ErrorEvent errorEvent = eventCaptor.getAllValues().stream()
            .filter(event -> event instanceof ErrorEvent)
            .map(event -> (ErrorEvent) event)
            .findFirst()
            .orElseThrow(() -> new AssertionError("No ErrorEvent was passed to the background event handler"));
        assertInstanceOf(KafkaException.class, errorEvent.error());
        final String message = errorEvent.error().getMessage();
        assertTrue(message.contains(UNKNOWN_SUBTOPOLOGY_ID), "The unknown subtopology should be named: " + message);
        assertTrue(message.contains(SUBTOPOLOGY_ID_0), "The client's own subtopologies should be named: " + message);
        assertTrue(message.contains(GROUP_ID), "The group should be named: " + message);

        // No part of the assignment is applied: the member must not start the tasks it does understand, because the
        // assignment as a whole cannot be reconciled.
        assertTrue(
            eventCaptor.getAllValues().stream().noneMatch(event -> event instanceof StreamsTasksAssignedEvent),
            "No tasks should have been handed to the application: " + eventCaptor.getAllValues()
        );
        verify(subscriptionState, never()).assignFromSubscribedAwaitingCallback(any(), any());
    }

    @Test
    public void testJoining() {
        joining();

        verifyInStateJoining(membershipManager);
        assertEquals(StreamsGroupHeartbeatRequest.JOIN_GROUP_MEMBER_EPOCH, membershipManager.memberEpoch());
    }

    @Test
    public void testReconcilingEmptyToSingleActiveTask() {
        setupStreamsRebalanceDataWithOneSubtopologyOneSourceTopic(SUBTOPOLOGY_ID_0, TOPIC_0);
        when(metadata.fetch()).thenReturn(
            TestUtils.clusterWith(1, Map.of(TOPIC_0, 1))
        );
        final Set<StreamsRebalanceData.TaskId> activeTasks =
            Set.of(new StreamsRebalanceData.TaskId(SUBTOPOLOGY_ID_0, PARTITION_0));
        joining();

        reconcile(makeHeartbeatResponseWithActiveTasks(SUBTOPOLOGY_ID_0, List.of(PARTITION_0)));

        final Set<TopicPartition> expectedFullPartitionsToAssign = Set.of(new TopicPartition(TOPIC_0, PARTITION_0));
        final Set<TopicPartition> expectedNewPartitionsToAssign = expectedFullPartitionsToAssign;
        final StreamsTasksAssignedEvent onTasksAssignedCallbackExecuted =
            verifyOnTasksAssignedCallbackNeededEventAddedToBackgroundEventHandler(
                activeTasks, Set.of(), Set.of(),
                expectedFullPartitionsToAssign, Set.of(), Set.of(),
                0L, true
            );
        verifyInStateReconcilingBeforeOnTaskAssignedCallbackExecuted(expectedFullPartitionsToAssign, expectedNewPartitionsToAssign);
        completeAssignment(onTasksAssignedCallbackExecuted);
        verifyInStateAcknowledgingAfterOnTaskAssignedCallbackExecuted(expectedFullPartitionsToAssign);
        verifyThatNoTasksHaveBeenRevoked();
    }

    @Test
    public void testReconcilingActiveTaskToDifferentActiveTask() {
        setupStreamsRebalanceDataWithOneSubtopologyOneSourceTopic(SUBTOPOLOGY_ID_0, TOPIC_0);
        when(metadata.fetch()).thenReturn(
            TestUtils.clusterWith(1, Map.of(TOPIC_0, 2))
        );
        final Set<StreamsRebalanceData.TaskId> activeTasksSetup = Set.of(
            new StreamsRebalanceData.TaskId(SUBTOPOLOGY_ID_0, PARTITION_0)
        );
        final Set<StreamsRebalanceData.TaskId> activeTasks = Set.of(
            new StreamsRebalanceData.TaskId(SUBTOPOLOGY_ID_0, PARTITION_1)
        );
        when(subscriptionState.assignedPartitions())
            .thenReturn(Set.of())
            .thenReturn(Set.of(new TopicPartition(TOPIC_0, PARTITION_0)));
        joining();
        reconcile(makeHeartbeatResponseWithActiveTasks(SUBTOPOLOGY_ID_0, List.of(PARTITION_0)));

        final Set<TopicPartition> topicPartitions = Set.of(new TopicPartition(TOPIC_0, PARTITION_0));
        final StreamsTasksAssignedEvent onTasksAssignedCallbackExecutedSetup =
            verifyOnTasksAssignedCallbackNeededEventAddedToBackgroundEventHandler(
                activeTasksSetup, Set.of(), Set.of(),
                topicPartitions, Set.of(), Set.of(),
                0L, true
            );
        acknowledging(onTasksAssignedCallbackExecutedSetup);

        reconcile(makeHeartbeatResponseWithActiveTasks(SUBTOPOLOGY_ID_0, List.of(PARTITION_1)));

        final CompletableFuture<Void> onTasksRevokedCallbackExecuted =
            verifyOnTasksRevokedCallbackNeededEventAddedToBackgroundEventHandler(activeTasksSetup);
        final Set<TopicPartition> expectedPartitionsToRevoke = Set.of(new TopicPartition(TOPIC_0, PARTITION_0));
        final Set<TopicPartition> expectedFullPartitionsToAssign = Set.of(new TopicPartition(TOPIC_0, PARTITION_1));
        final Set<TopicPartition> expectedNewPartitionsToAssign = expectedFullPartitionsToAssign;
        verifyInStateReconcilingBeforeOnTaskRevokedCallbackExecuted(
            expectedPartitionsToRevoke,
            expectedFullPartitionsToAssign,
            expectedNewPartitionsToAssign
        );
        onTasksRevokedCallbackExecuted.complete(null);
        final StreamsTasksAssignedEvent onTasksAssignedCallbackExecuted =
            verifyOnTasksAssignedCallbackNeededEventAddedToBackgroundEventHandler(
                activeTasks, Set.of(), Set.of(),
                expectedFullPartitionsToAssign, Set.of(), Set.of(),
                1L, true
            );
        verifyInStateReconcilingBeforeOnTaskAssignedCallbackExecuted(expectedFullPartitionsToAssign, expectedNewPartitionsToAssign);
        completeAssignment(onTasksAssignedCallbackExecuted);
        verifyInStateAcknowledgingAfterOnTaskAssignedCallbackExecuted(expectedFullPartitionsToAssign);
    }

    @Test
    public void testReconcilingSingleActiveTaskToAdditionalActiveTask() {
        setupStreamsRebalanceDataWithOneSubtopologyOneSourceTopic(SUBTOPOLOGY_ID_0, TOPIC_0);
        when(metadata.fetch()).thenReturn(
            TestUtils.clusterWith(1, Map.of(TOPIC_0, 2))
        );
        final Set<StreamsRebalanceData.TaskId> activeTasksSetup = Set.of(
            new StreamsRebalanceData.TaskId(SUBTOPOLOGY_ID_0, PARTITION_0)
        );
        final Set<StreamsRebalanceData.TaskId> activeTasks = Set.of(
            new StreamsRebalanceData.TaskId(SUBTOPOLOGY_ID_0, PARTITION_0),
            new StreamsRebalanceData.TaskId(SUBTOPOLOGY_ID_0, PARTITION_1)
        );
        when(subscriptionState.assignedPartitions())
            .thenReturn(Set.of())
            .thenReturn(Set.of(new TopicPartition(TOPIC_0, PARTITION_0)));
        joining();
        reconcile(makeHeartbeatResponseWithActiveTasks(SUBTOPOLOGY_ID_0, List.of(PARTITION_0)));
        final StreamsTasksAssignedEvent onTasksAssignedCallbackExecutedSetup =
            verifyOnTasksAssignedCallbackNeededEventAddedToBackgroundEventHandler(
                activeTasksSetup, Set.of(), Set.of(),
                Set.of(new TopicPartition(TOPIC_0, PARTITION_0)), Set.of(), Set.of(),
                0L, true
            );
        acknowledging(onTasksAssignedCallbackExecutedSetup);

        reconcile(makeHeartbeatResponseWithActiveTasks(SUBTOPOLOGY_ID_0, List.of(PARTITION_0, PARTITION_1)));

        final Set<TopicPartition> expectedFullPartitionsToAssign = Set.of(
            new TopicPartition(TOPIC_0, PARTITION_0),
            new TopicPartition(TOPIC_0, PARTITION_1)
        );
        final StreamsTasksAssignedEvent onTasksAssignedCallbackExecuted =
            verifyOnTasksAssignedCallbackNeededEventAddedToBackgroundEventHandler(
                activeTasks, Set.of(), Set.of(),
                expectedFullPartitionsToAssign, Set.of(), Set.of(),
                1L, true
            );
        final Set<TopicPartition> expectedNewPartitionsToAssign = Set.of(new TopicPartition(TOPIC_0, PARTITION_1));
        verifyInStateReconcilingBeforeOnTaskAssignedCallbackExecuted(expectedFullPartitionsToAssign, expectedNewPartitionsToAssign);
        completeAssignment(onTasksAssignedCallbackExecuted);
        verifyInStateAcknowledgingAfterOnTaskAssignedCallbackExecuted(expectedFullPartitionsToAssign);
        verifyThatNoTasksHaveBeenRevoked();
    }

    @Test
    public void testReconcilingMultipleActiveTaskToSingleActiveTask() {
        setupStreamsRebalanceDataWithOneSubtopologyOneSourceTopic(SUBTOPOLOGY_ID_0, TOPIC_0);
        when(metadata.fetch()).thenReturn(
            TestUtils.clusterWith(1, Map.of(TOPIC_0, 2))
        );
        final Set<StreamsRebalanceData.TaskId> activeTasksSetup = Set.of(
            new StreamsRebalanceData.TaskId(SUBTOPOLOGY_ID_0, PARTITION_0),
            new StreamsRebalanceData.TaskId(SUBTOPOLOGY_ID_0, PARTITION_1)
        );
        final Set<StreamsRebalanceData.TaskId> activeTasksToRevoke = Set.of(
            new StreamsRebalanceData.TaskId(SUBTOPOLOGY_ID_0, PARTITION_0)
        );
        final Set<StreamsRebalanceData.TaskId> activeTasks = Set.of(
            new StreamsRebalanceData.TaskId(SUBTOPOLOGY_ID_0, PARTITION_1)
        );
        when(subscriptionState.assignedPartitions())
            .thenReturn(Set.of())
            .thenReturn(Set.of(new TopicPartition(TOPIC_0, PARTITION_0), new TopicPartition(TOPIC_0, PARTITION_1)));
        joining();
        reconcile(makeHeartbeatResponseWithActiveTasks(SUBTOPOLOGY_ID_0, List.of(PARTITION_0, PARTITION_1)));
        final StreamsTasksAssignedEvent onTasksAssignedCallbackExecutedSetup =
            verifyOnTasksAssignedCallbackNeededEventAddedToBackgroundEventHandler(
                activeTasksSetup, Set.of(), Set.of(),
                Set.of(new TopicPartition(TOPIC_0, PARTITION_0), new TopicPartition(TOPIC_0, PARTITION_1)),
                Set.of(), Set.of(),
                0L, true
            );
        acknowledging(onTasksAssignedCallbackExecutedSetup);

        reconcile(makeHeartbeatResponseWithActiveTasks(SUBTOPOLOGY_ID_0, List.of(PARTITION_1)));

        final CompletableFuture<Void> onTasksRevokedCallbackExecuted =
            verifyOnTasksRevokedCallbackNeededEventAddedToBackgroundEventHandler(activeTasksToRevoke);
        final Set<TopicPartition> expectedPartitionsToRevoke = Set.of(new TopicPartition(TOPIC_0, PARTITION_0));
        final Set<TopicPartition> expectedFullPartitionsToAssign = Set.of(new TopicPartition(TOPIC_0, PARTITION_1));
        final Set<TopicPartition> expectedNewPartitionsToAssign = Set.of();
        verifyInStateReconcilingBeforeOnTaskRevokedCallbackExecuted(
            expectedPartitionsToRevoke,
            expectedFullPartitionsToAssign,
            expectedNewPartitionsToAssign
        );
        onTasksRevokedCallbackExecuted.complete(null);
        verifyInStateReconcilingBeforeOnTaskAssignedCallbackExecuted(expectedFullPartitionsToAssign, expectedNewPartitionsToAssign);
        final StreamsTasksAssignedEvent onTasksAssignedCallbackExecuted =
            verifyOnTasksAssignedCallbackNeededEventAddedToBackgroundEventHandler(
                activeTasks, Set.of(), Set.of(),
                expectedFullPartitionsToAssign, Set.of(), Set.of(),
                1L, true
            );
        completeAssignment(onTasksAssignedCallbackExecuted);
        verifyInStateAcknowledgingAfterOnTaskAssignedCallbackExecuted(expectedFullPartitionsToAssign);
    }

    @Test
    public void testReconcilingEmptyToMultipleActiveTaskOfDifferentSubtopologies() {
        setupStreamsReabalanceDataWithTwoSubtopologies(
            SUBTOPOLOGY_ID_0, TOPIC_0,
            SUBTOPOLOGY_ID_1, TOPIC_1
        );
        when(metadata.fetch()).thenReturn(
            TestUtils.clusterWith(1, Map.of(TOPIC_0, 1, TOPIC_1, 1))
        );
        final Set<StreamsRebalanceData.TaskId> activeTasks = Set.of(
            new StreamsRebalanceData.TaskId(SUBTOPOLOGY_ID_0, PARTITION_0),
            new StreamsRebalanceData.TaskId(SUBTOPOLOGY_ID_1, PARTITION_0)
        );
        joining();

        reconcile(makeHeartbeatResponseWithActiveTasks(
            SUBTOPOLOGY_ID_0, List.of(PARTITION_0),
            SUBTOPOLOGY_ID_1, List.of(PARTITION_0))
        );

        final Set<TopicPartition> expectedFullPartitionsToAssign = Set.of(
            new TopicPartition(TOPIC_0, PARTITION_0),
            new TopicPartition(TOPIC_1, PARTITION_0)
        );
        final StreamsTasksAssignedEvent onTasksAssignedCallbackExecuted =
            verifyOnTasksAssignedCallbackNeededEventAddedToBackgroundEventHandler(
                activeTasks, Set.of(), Set.of(),
                expectedFullPartitionsToAssign, Set.of(), Set.of(),
                0L, true
            );
        final Set<TopicPartition> expectedNewPartitionsToAssign = expectedFullPartitionsToAssign;
        verifyInStateReconcilingBeforeOnTaskAssignedCallbackExecuted(expectedFullPartitionsToAssign, expectedNewPartitionsToAssign);
        completeAssignment(onTasksAssignedCallbackExecuted);
        verifyInStateAcknowledgingAfterOnTaskAssignedCallbackExecuted(expectedFullPartitionsToAssign);
        verifyThatNoTasksHaveBeenRevoked();
    }

    @Test
    public void testReconcilingActiveTaskToStandbyTask() {
        setupStreamsRebalanceDataWithOneSubtopologyOneSourceTopic(SUBTOPOLOGY_ID_0, TOPIC_0);
        when(metadata.fetch()).thenReturn(
            TestUtils.clusterWith(1, Map.of(TOPIC_0, 2))
        );
        final Set<StreamsRebalanceData.TaskId> activeTasksSetup = Set.of(
            new StreamsRebalanceData.TaskId(SUBTOPOLOGY_ID_0, PARTITION_0)
        );
        final Set<StreamsRebalanceData.TaskId> standbyTasks = Set.of(
            new StreamsRebalanceData.TaskId(SUBTOPOLOGY_ID_0, PARTITION_1)
        );
        when(subscriptionState.assignedPartitions())
            .thenReturn(Set.of())
            .thenReturn(Set.of(new TopicPartition(TOPIC_0, PARTITION_0)))
            .thenReturn(Set.of());
        joining();
        reconcile(makeHeartbeatResponseWithActiveTasks(SUBTOPOLOGY_ID_0, List.of(PARTITION_0)));
        final StreamsTasksAssignedEvent onTasksAssignedCallbackExecutedSetup =
            verifyOnTasksAssignedCallbackNeededEventAddedToBackgroundEventHandler(
                activeTasksSetup,
                Set.of(),
                Set.of(),
                Set.of(new TopicPartition(TOPIC_0, PARTITION_0)),
                Set.of(),
                Set.of(),
                0L, true
            );
        acknowledging(onTasksAssignedCallbackExecutedSetup);

        reconcile(makeHeartbeatResponseWithStandbyTasks(SUBTOPOLOGY_ID_0, List.of(PARTITION_1)));

        final CompletableFuture<Void> onTasksRevokedCallbackExecuted =
            verifyOnTasksRevokedCallbackNeededEventAddedToBackgroundEventHandler(activeTasksSetup);
        final Set<TopicPartition> expectedPartitionsToRevoke = Set.of(new TopicPartition(TOPIC_0, PARTITION_0));
        final Set<TopicPartition> expectedFullPartitionsToAssign = Set.of();
        final Set<TopicPartition> expectedNewPartitionsToAssign = expectedFullPartitionsToAssign;
        verifyInStateReconcilingBeforeOnTaskRevokedCallbackExecuted(
            expectedPartitionsToRevoke,
            expectedFullPartitionsToAssign,
            expectedNewPartitionsToAssign
        );
        onTasksRevokedCallbackExecuted.complete(null);
        verifyInStateReconcilingBeforeOnTaskAssignedCallbackExecuted(expectedFullPartitionsToAssign, expectedNewPartitionsToAssign);
        final StreamsTasksAssignedEvent onTasksAssignedCallbackExecuted =
            verifyOnTasksAssignedCallbackNeededEventAddedToBackgroundEventHandler(
                Set.of(),
                standbyTasks,
                Set.of(),
                Set.of(),
                Set.of(new TopicPartition(TOPIC_0, PARTITION_1)),
                Set.of(),
                1L, true
            );
        completeAssignment(onTasksAssignedCallbackExecuted);
        verifyInStateAcknowledgingAfterOnTaskAssignedCallbackExecuted(expectedFullPartitionsToAssign);
    }

    @Test
    public void testReconcilingActiveTaskToWarmupTask() {
        setupStreamsRebalanceDataWithOneSubtopologyOneSourceTopic(SUBTOPOLOGY_ID_0, TOPIC_0);
        when(metadata.fetch()).thenReturn(
            TestUtils.clusterWith(1, Map.of(TOPIC_0, 2))
        );
        final Set<StreamsRebalanceData.TaskId> activeTasksSetup = Set.of(
            new StreamsRebalanceData.TaskId(SUBTOPOLOGY_ID_0, PARTITION_0)
        );
        final Set<StreamsRebalanceData.TaskId> warmupTasks = Set.of(
            new StreamsRebalanceData.TaskId(SUBTOPOLOGY_ID_0, PARTITION_1)
        );
        when(subscriptionState.assignedPartitions())
            .thenReturn(Set.of())
            .thenReturn(Set.of(new TopicPartition(TOPIC_0, PARTITION_0)))
            .thenReturn(Set.of());
        joining();
        reconcile(makeHeartbeatResponseWithActiveTasks(SUBTOPOLOGY_ID_0, List.of(PARTITION_0)));
        final StreamsTasksAssignedEvent onTasksAssignedCallbackExecutedSetup =
            verifyOnTasksAssignedCallbackNeededEventAddedToBackgroundEventHandler(
                activeTasksSetup,
                Set.of(),
                Set.of(),
                Set.of(new TopicPartition(TOPIC_0, PARTITION_0)),
                Set.of(),
                Set.of(),
                0L, true
            );
        acknowledging(onTasksAssignedCallbackExecutedSetup);

        reconcile(makeHeartbeatResponseWithWarmupTasks(SUBTOPOLOGY_ID_0, List.of(PARTITION_1)));

        final CompletableFuture<Void> onTasksRevokedCallbackExecuted =
            verifyOnTasksRevokedCallbackNeededEventAddedToBackgroundEventHandler(activeTasksSetup);
        final Set<TopicPartition> expectedPartitionsToRevoke = Set.of(new TopicPartition(TOPIC_0, PARTITION_0));
        final Set<TopicPartition> expectedFullPartitionsToAssign = Set.of();
        final Set<TopicPartition> expectedNewPartitionsToAssign = expectedFullPartitionsToAssign;
        verifyInStateReconcilingBeforeOnTaskRevokedCallbackExecuted(
            expectedPartitionsToRevoke,
            expectedFullPartitionsToAssign,
            expectedNewPartitionsToAssign
        );
        onTasksRevokedCallbackExecuted.complete(null);
        verifyInStateReconcilingBeforeOnTaskAssignedCallbackExecuted(expectedFullPartitionsToAssign, expectedNewPartitionsToAssign);
        final StreamsTasksAssignedEvent onTasksAssignedCallbackExecuted =
            verifyOnTasksAssignedCallbackNeededEventAddedToBackgroundEventHandler(
                Set.of(),
                Set.of(),
                warmupTasks,
                Set.of(),
                Set.of(),
                Set.of(new TopicPartition(TOPIC_0, PARTITION_1)),
                1L, true
            );
        completeAssignment(onTasksAssignedCallbackExecuted);
        verifyInStateAcknowledgingAfterOnTaskAssignedCallbackExecuted(expectedFullPartitionsToAssign);
    }

    @Test
    public void testReconcilingEmptyToSingleStandbyTask() {
        setupStreamsRebalanceDataWithOneSubtopologyOneSourceTopic(SUBTOPOLOGY_ID_0, TOPIC_0);
        when(metadata.fetch()).thenReturn(TestUtils.clusterWith(1, Map.of(TOPIC_0, 2)));
        final Set<StreamsRebalanceData.TaskId> standbyTasks =
            Set.of(new StreamsRebalanceData.TaskId(SUBTOPOLOGY_ID_0, PARTITION_0));
        joining();

        reconcile(makeHeartbeatResponseWithStandbyTasks(SUBTOPOLOGY_ID_0, List.of(PARTITION_0)));

        final StreamsTasksAssignedEvent onTasksAssignedCallbackExecuted =
            verifyOnTasksAssignedCallbackNeededEventAddedToBackgroundEventHandler(
                Set.of(),
                standbyTasks,
                Set.of(),
                Set.of(),
                Set.of(new TopicPartition(TOPIC_0, PARTITION_0)),
                Set.of(),
                0L, true
            );
        final Set<TopicPartition> expectedFullPartitionsToAssign = Set.of();
        final Set<TopicPartition> expectedNewPartitionsToAssign = expectedFullPartitionsToAssign;
        verifyInStateReconcilingBeforeOnTaskAssignedCallbackExecuted(expectedFullPartitionsToAssign, expectedNewPartitionsToAssign);
        completeAssignment(onTasksAssignedCallbackExecuted);
        verifyInStateAcknowledgingAfterOnTaskAssignedCallbackExecuted(expectedFullPartitionsToAssign);
        verifyThatNoTasksHaveBeenRevoked();
    }

    @Test
    public void testReconcilingStandbyTaskToDifferentStandbyTask() {
        setupStreamsRebalanceDataWithOneSubtopologyOneSourceTopic(SUBTOPOLOGY_ID_0, TOPIC_0);
        when(metadata.fetch()).thenReturn(TestUtils.clusterWith(1, Map.of(TOPIC_0, 2)));
        final Set<StreamsRebalanceData.TaskId> standbyTasksSetup = Set.of(
            new StreamsRebalanceData.TaskId(SUBTOPOLOGY_ID_0, PARTITION_0)
        );
        final Set<StreamsRebalanceData.TaskId> standbyTasks = Set.of(
            new StreamsRebalanceData.TaskId(SUBTOPOLOGY_ID_0, PARTITION_1)
        );
        joining();
        reconcile(makeHeartbeatResponseWithStandbyTasks(SUBTOPOLOGY_ID_0, List.of(PARTITION_0)));
        final StreamsTasksAssignedEvent onTasksAssignedCallbackExecutedSetup =
            verifyOnTasksAssignedCallbackNeededEventAddedToBackgroundEventHandler(
                Set.of(),
                standbyTasksSetup,
                Set.of(),
                Set.of(),
                Set.of(new TopicPartition(TOPIC_0, PARTITION_0)),
                Set.of(),
                0L, true
            );
        acknowledging(onTasksAssignedCallbackExecutedSetup);
        Mockito.reset(subscriptionState);
        Mockito.reset(memberStateListener);

        reconcile(makeHeartbeatResponseWithStandbyTasks(SUBTOPOLOGY_ID_0, List.of(PARTITION_1)));

        final StreamsTasksAssignedEvent onTasksAssignedCallbackExecuted =
            verifyOnTasksAssignedCallbackNeededEventAddedToBackgroundEventHandler(
                Set.of(),
                standbyTasks,
                Set.of(),
                Set.of(),
                Set.of(new TopicPartition(TOPIC_0, PARTITION_1)),
                Set.of(),
                1L, true
            );
        final Set<TopicPartition> expectedFullPartitionsToAssign = Set.of();
        final Set<TopicPartition> expectedNewPartitionsToAssign = expectedFullPartitionsToAssign;
        verifyInStateReconcilingBeforeOnTaskAssignedCallbackExecuted(expectedFullPartitionsToAssign, expectedNewPartitionsToAssign);
        completeAssignment(onTasksAssignedCallbackExecuted);
        verifyInStateAcknowledgingAfterOnTaskAssignedCallbackExecuted(expectedFullPartitionsToAssign);
        verifyThatNoTasksHaveBeenRevoked();
    }

    @Test
    public void testReconcilingSingleStandbyTaskToAdditionalStandbyTask() {
        setupStreamsRebalanceDataWithOneSubtopologyOneSourceTopic(SUBTOPOLOGY_ID_0, TOPIC_0);
        when(metadata.fetch()).thenReturn(TestUtils.clusterWith(1, Map.of(TOPIC_0, 2)));
        final Set<StreamsRebalanceData.TaskId> standbyTasksSetup = Set.of(
            new StreamsRebalanceData.TaskId(SUBTOPOLOGY_ID_0, PARTITION_0)
        );
        final Set<StreamsRebalanceData.TaskId> standbyTasks = Set.of(
            new StreamsRebalanceData.TaskId(SUBTOPOLOGY_ID_0, PARTITION_0),
            new StreamsRebalanceData.TaskId(SUBTOPOLOGY_ID_0, PARTITION_1)
        );
        joining();
        reconcile(makeHeartbeatResponseWithStandbyTasks(SUBTOPOLOGY_ID_0, List.of(PARTITION_0)));
        final StreamsTasksAssignedEvent onTasksAssignedCallbackExecutedSetup =
            verifyOnTasksAssignedCallbackNeededEventAddedToBackgroundEventHandler(
                Set.of(),
                standbyTasksSetup,
                Set.of(),
                Set.of(),
                Set.of(new TopicPartition(TOPIC_0, PARTITION_0)),
                Set.of(),
                0L, true
            );
        acknowledging(onTasksAssignedCallbackExecutedSetup);
        Mockito.reset(subscriptionState);
        Mockito.reset(memberStateListener);

        reconcile(makeHeartbeatResponseWithStandbyTasks(SUBTOPOLOGY_ID_0, List.of(PARTITION_0, PARTITION_1)));

        final Set<TopicPartition> expectedFullPartitionsToAssign = Set.of();
        final Set<TopicPartition> expectedNewPartitionsToAssign = expectedFullPartitionsToAssign;
        verifyInStateReconcilingBeforeOnTaskAssignedCallbackExecuted(expectedFullPartitionsToAssign, expectedNewPartitionsToAssign);
        final StreamsTasksAssignedEvent onTasksAssignedCallbackExecuted =
            verifyOnTasksAssignedCallbackNeededEventAddedToBackgroundEventHandler(
                Set.of(),
                standbyTasks,
                Set.of(),
                Set.of(),
                Set.of(new TopicPartition(TOPIC_0, PARTITION_0), new TopicPartition(TOPIC_0, PARTITION_1)),
                Set.of(),
                1L, true
            );
        completeAssignment(onTasksAssignedCallbackExecuted);
        verifyInStateAcknowledgingAfterOnTaskAssignedCallbackExecuted(expectedFullPartitionsToAssign);
        verifyThatNoTasksHaveBeenRevoked();
    }

    @Test
    public void testReconcilingMultipleStandbyTaskToSingleStandbyTask() {
        setupStreamsRebalanceDataWithOneSubtopologyOneSourceTopic(SUBTOPOLOGY_ID_0, TOPIC_0);
        when(metadata.fetch()).thenReturn(TestUtils.clusterWith(1, Map.of(TOPIC_0, 2)));
        final Set<StreamsRebalanceData.TaskId> standbyTasksSetup = Set.of(
            new StreamsRebalanceData.TaskId(SUBTOPOLOGY_ID_0, PARTITION_0),
            new StreamsRebalanceData.TaskId(SUBTOPOLOGY_ID_0, PARTITION_1)
        );
        final Set<StreamsRebalanceData.TaskId> standbyTasks = Set.of(
            new StreamsRebalanceData.TaskId(SUBTOPOLOGY_ID_0, PARTITION_1)
        );
        joining();
        reconcile(makeHeartbeatResponseWithStandbyTasks(SUBTOPOLOGY_ID_0, List.of(PARTITION_0, PARTITION_1)));
        final StreamsTasksAssignedEvent onTasksAssignedCallbackExecutedSetup =
            verifyOnTasksAssignedCallbackNeededEventAddedToBackgroundEventHandler(
                Set.of(),
                standbyTasksSetup,
                Set.of(),
                Set.of(),
                Set.of(new TopicPartition(TOPIC_0, PARTITION_0), new TopicPartition(TOPIC_0, PARTITION_1)),
                Set.of(),
                0L, true
            );
        acknowledging(onTasksAssignedCallbackExecutedSetup);
        Mockito.reset(subscriptionState);
        Mockito.reset(memberStateListener);

        reconcile(makeHeartbeatResponseWithStandbyTasks(SUBTOPOLOGY_ID_0, List.of(PARTITION_1)));

        final Set<TopicPartition> expectedFullPartitionsToAssign = Set.of();
        final Set<TopicPartition> expectedNewPartitionsToAssign = expectedFullPartitionsToAssign;
        verifyInStateReconcilingBeforeOnTaskAssignedCallbackExecuted(expectedFullPartitionsToAssign, expectedNewPartitionsToAssign);
        final StreamsTasksAssignedEvent onTasksAssignedCallbackExecuted =
            verifyOnTasksAssignedCallbackNeededEventAddedToBackgroundEventHandler(
                Set.of(),
                standbyTasks,
                Set.of(),
                Set.of(),
                Set.of(new TopicPartition(TOPIC_0, PARTITION_1)),
                Set.of(),
                1L, true
            );
        completeAssignment(onTasksAssignedCallbackExecuted);
        verifyInStateAcknowledgingAfterOnTaskAssignedCallbackExecuted(expectedFullPartitionsToAssign);
        verifyThatNoTasksHaveBeenRevoked();
    }

    @Test
    public void testReconcilingStandbyTaskToActiveTask() {
        setupStreamsRebalanceDataWithOneSubtopologyOneSourceTopic(SUBTOPOLOGY_ID_0, TOPIC_0);
        when(metadata.fetch()).thenReturn(
            TestUtils.clusterWith(1, Map.of(TOPIC_0, 2))
        );
        final Set<StreamsRebalanceData.TaskId> standbyTasksSetup = Set.of(
            new StreamsRebalanceData.TaskId(SUBTOPOLOGY_ID_0, PARTITION_0)
        );
        final Set<StreamsRebalanceData.TaskId> activeTasks = Set.of(
            new StreamsRebalanceData.TaskId(SUBTOPOLOGY_ID_0, PARTITION_1)
        );
        when(subscriptionState.assignedPartitions())
            .thenReturn(Set.of())
            .thenReturn(Set.of())
            .thenReturn(Set.of(new TopicPartition(TOPIC_0, PARTITION_0)));
        joining();
        reconcile(makeHeartbeatResponseWithStandbyTasks(SUBTOPOLOGY_ID_0, List.of(PARTITION_0)));
        final StreamsTasksAssignedEvent onTasksAssignedCallbackExecutedSetup =
            verifyOnTasksAssignedCallbackNeededEventAddedToBackgroundEventHandler(
                Set.of(),
                standbyTasksSetup,
                Set.of(),
                Set.of(),
                Set.of(new TopicPartition(TOPIC_0, PARTITION_0)),
                Set.of(),
                0L, true
            );
        acknowledging(onTasksAssignedCallbackExecutedSetup);

        reconcile(makeHeartbeatResponseWithActiveTasks(SUBTOPOLOGY_ID_0, List.of(PARTITION_1)));

        final Set<TopicPartition> expectedFullPartitionsToAssign = Set.of(new TopicPartition(TOPIC_0, PARTITION_1));
        final Set<TopicPartition> expectedNewPartitionsToAssign = expectedFullPartitionsToAssign;
        verifyInStateReconcilingBeforeOnTaskAssignedCallbackExecuted(expectedFullPartitionsToAssign, expectedNewPartitionsToAssign);
        final StreamsTasksAssignedEvent onTasksAssignedCallbackExecuted =
            verifyOnTasksAssignedCallbackNeededEventAddedToBackgroundEventHandler(
                activeTasks, Set.of(), Set.of(),
                expectedFullPartitionsToAssign, Set.of(), Set.of(),
                1L, true
            );
        completeAssignment(onTasksAssignedCallbackExecuted);
        verifyInStateAcknowledgingAfterOnTaskAssignedCallbackExecuted(expectedFullPartitionsToAssign);
        verifyThatNoTasksHaveBeenRevoked();
    }

    @Test
    public void testReconcilingStandbyTaskToWarmupTask() {
        setupStreamsRebalanceDataWithOneSubtopologyOneSourceTopic(SUBTOPOLOGY_ID_0, TOPIC_0);
        when(metadata.fetch()).thenReturn(TestUtils.clusterWith(1, Map.of(TOPIC_0, 2)));
        final Set<StreamsRebalanceData.TaskId> standbyTasksSetup = Set.of(
            new StreamsRebalanceData.TaskId(SUBTOPOLOGY_ID_0, PARTITION_0)
        );
        final Set<StreamsRebalanceData.TaskId> warmupTasks = Set.of(
            new StreamsRebalanceData.TaskId(SUBTOPOLOGY_ID_0, PARTITION_1)
        );
        joining();
        reconcile(makeHeartbeatResponseWithStandbyTasks(SUBTOPOLOGY_ID_0, List.of(PARTITION_0)));
        final StreamsTasksAssignedEvent onTasksAssignedCallbackExecutedSetup =
            verifyOnTasksAssignedCallbackNeededEventAddedToBackgroundEventHandler(
                Set.of(),
                standbyTasksSetup,
                Set.of(),
                Set.of(),
                Set.of(new TopicPartition(TOPIC_0, PARTITION_0)),
                Set.of(),
                0L, true
            );
        acknowledging(onTasksAssignedCallbackExecutedSetup);
        Mockito.reset(subscriptionState);
        Mockito.reset(memberStateListener);

        reconcile(makeHeartbeatResponseWithWarmupTasks(SUBTOPOLOGY_ID_0, List.of(PARTITION_1)));

        final StreamsTasksAssignedEvent onTasksAssignedCallbackExecuted =
            verifyOnTasksAssignedCallbackNeededEventAddedToBackgroundEventHandler(
                Set.of(),
                Set.of(),
                warmupTasks,
                Set.of(),
                Set.of(),
                Set.of(new TopicPartition(TOPIC_0, PARTITION_1)),
                1L, true
            );
        final Set<TopicPartition> expectedFullPartitionsToAssign = Set.of();
        final Set<TopicPartition> expectedNewPartitionsToAssign = expectedFullPartitionsToAssign;
        verifyInStateReconcilingBeforeOnTaskAssignedCallbackExecuted(expectedFullPartitionsToAssign, expectedNewPartitionsToAssign);
        completeAssignment(onTasksAssignedCallbackExecuted);
        verifyInStateAcknowledgingAfterOnTaskAssignedCallbackExecuted(expectedFullPartitionsToAssign);
        verifyThatNoTasksHaveBeenRevoked();
    }

    @Test
    public void testReconcilingEmptyToSingleWarmupTask() {
        setupStreamsRebalanceDataWithOneSubtopologyOneSourceTopic(SUBTOPOLOGY_ID_0, TOPIC_0);
        when(metadata.fetch()).thenReturn(TestUtils.clusterWith(1, Map.of(TOPIC_0, 2)));
        final Set<StreamsRebalanceData.TaskId> warmupTasks =
            Set.of(new StreamsRebalanceData.TaskId(SUBTOPOLOGY_ID_0, PARTITION_0));
        joining();

        reconcile(makeHeartbeatResponseWithWarmupTasks(SUBTOPOLOGY_ID_0, List.of(PARTITION_0)));

        final StreamsTasksAssignedEvent onTasksAssignedCallbackExecuted =
            verifyOnTasksAssignedCallbackNeededEventAddedToBackgroundEventHandler(
                Set.of(),
                Set.of(),
                warmupTasks,
                Set.of(),
                Set.of(),
                Set.of(new TopicPartition(TOPIC_0, PARTITION_0)),
                0L, true
            );
        final Set<TopicPartition> expectedFullPartitionsToAssign = Set.of();
        final Set<TopicPartition> expectedNewPartitionsToAssign = expectedFullPartitionsToAssign;
        verifyInStateReconcilingBeforeOnTaskAssignedCallbackExecuted(expectedFullPartitionsToAssign, expectedNewPartitionsToAssign);
        completeAssignment(onTasksAssignedCallbackExecuted);
        verifyInStateAcknowledgingAfterOnTaskAssignedCallbackExecuted(expectedFullPartitionsToAssign);
        verifyThatNoTasksHaveBeenRevoked();
    }

    @Test
    public void testReconcilingWarmupTaskToDifferentWarmupTask() {
        setupStreamsRebalanceDataWithOneSubtopologyOneSourceTopic(SUBTOPOLOGY_ID_0, TOPIC_0);
        when(metadata.fetch()).thenReturn(TestUtils.clusterWith(1, Map.of(TOPIC_0, 2)));
        final Set<StreamsRebalanceData.TaskId> warmupTasksSetup = Set.of(
            new StreamsRebalanceData.TaskId(SUBTOPOLOGY_ID_0, PARTITION_0)
        );
        final Set<StreamsRebalanceData.TaskId> warmupTasks = Set.of(
            new StreamsRebalanceData.TaskId(SUBTOPOLOGY_ID_0, PARTITION_1)
        );
        joining();
        reconcile(makeHeartbeatResponseWithWarmupTasks(SUBTOPOLOGY_ID_0, List.of(PARTITION_0)));
        final StreamsTasksAssignedEvent onTasksAssignedCallbackExecutedSetup =
            verifyOnTasksAssignedCallbackNeededEventAddedToBackgroundEventHandler(
                Set.of(),
                Set.of(),
                warmupTasksSetup,
                Set.of(),
                Set.of(),
                Set.of(new TopicPartition(TOPIC_0, PARTITION_0)),
                0L, true
            );
        acknowledging(onTasksAssignedCallbackExecutedSetup);
        Mockito.reset(subscriptionState);
        Mockito.reset(memberStateListener);

        reconcile(makeHeartbeatResponseWithWarmupTasks(SUBTOPOLOGY_ID_0, List.of(PARTITION_1)));

        final StreamsTasksAssignedEvent onTasksAssignedCallbackExecuted =
            verifyOnTasksAssignedCallbackNeededEventAddedToBackgroundEventHandler(
                Set.of(),
                Set.of(),
                warmupTasks,
                Set.of(),
                Set.of(),
                Set.of(new TopicPartition(TOPIC_0, PARTITION_1)),
                1L, true
            );
        final Set<TopicPartition> expectedFullPartitionsToAssign = Set.of();
        final Set<TopicPartition> expectedNewPartitionsToAssign = expectedFullPartitionsToAssign;
        verifyInStateReconcilingBeforeOnTaskAssignedCallbackExecuted(expectedFullPartitionsToAssign, expectedNewPartitionsToAssign);
        completeAssignment(onTasksAssignedCallbackExecuted);
        verifyInStateAcknowledgingAfterOnTaskAssignedCallbackExecuted(expectedFullPartitionsToAssign);
        verifyThatNoTasksHaveBeenRevoked();
    }

    @Test
    public void testReconcilingSingleWarmupTaskToAdditionalWarmupTask() {
        setupStreamsRebalanceDataWithOneSubtopologyOneSourceTopic(SUBTOPOLOGY_ID_0, TOPIC_0);
        when(metadata.fetch()).thenReturn(TestUtils.clusterWith(1, Map.of(TOPIC_0, 2)));
        final Set<StreamsRebalanceData.TaskId> warmupTasksSetup = Set.of(
            new StreamsRebalanceData.TaskId(SUBTOPOLOGY_ID_0, PARTITION_0)
        );
        final Set<StreamsRebalanceData.TaskId> warmupTasks = Set.of(
            new StreamsRebalanceData.TaskId(SUBTOPOLOGY_ID_0, PARTITION_0),
            new StreamsRebalanceData.TaskId(SUBTOPOLOGY_ID_0, PARTITION_1)
        );
        joining();
        reconcile(makeHeartbeatResponseWithWarmupTasks(SUBTOPOLOGY_ID_0, List.of(PARTITION_0)));
        final StreamsTasksAssignedEvent onTasksAssignedCallbackExecutedSetup =
            verifyOnTasksAssignedCallbackNeededEventAddedToBackgroundEventHandler(
                Set.of(),
                Set.of(),
                warmupTasksSetup,
                Set.of(),
                Set.of(),
                Set.of(new TopicPartition(TOPIC_0, PARTITION_0)),
                0L, true
            );
        acknowledging(onTasksAssignedCallbackExecutedSetup);
        Mockito.reset(subscriptionState);
        Mockito.reset(memberStateListener);

        reconcile(makeHeartbeatResponseWithWarmupTasks(SUBTOPOLOGY_ID_0, List.of(PARTITION_0, PARTITION_1)));

        final StreamsTasksAssignedEvent onTasksAssignedCallbackExecuted =
            verifyOnTasksAssignedCallbackNeededEventAddedToBackgroundEventHandler(
                Set.of(),
                Set.of(),
                warmupTasks,
                Set.of(),
                Set.of(),
                Set.of(new TopicPartition(TOPIC_0, PARTITION_0), new TopicPartition(TOPIC_0, PARTITION_1)),
                1L, true
            );
        final Set<TopicPartition> expectedFullPartitionsToAssign = Set.of();
        final Set<TopicPartition> expectedNewPartitionsToAssign = expectedFullPartitionsToAssign;
        verifyInStateReconcilingBeforeOnTaskAssignedCallbackExecuted(expectedFullPartitionsToAssign, expectedNewPartitionsToAssign);
        completeAssignment(onTasksAssignedCallbackExecuted);
        verifyInStateAcknowledgingAfterOnTaskAssignedCallbackExecuted(expectedFullPartitionsToAssign);
        verifyThatNoTasksHaveBeenRevoked();
    }

    @Test
    public void testReconcilingMultipleWarmupTaskToSingleWarmupTask() {
        setupStreamsRebalanceDataWithOneSubtopologyOneSourceTopic(SUBTOPOLOGY_ID_0, TOPIC_0);
        when(metadata.fetch()).thenReturn(TestUtils.clusterWith(1, Map.of(TOPIC_0, 2)));
        final Set<StreamsRebalanceData.TaskId> warmupTasksSetup = Set.of(
            new StreamsRebalanceData.TaskId(SUBTOPOLOGY_ID_0, PARTITION_0),
            new StreamsRebalanceData.TaskId(SUBTOPOLOGY_ID_0, PARTITION_1)
        );
        final Set<StreamsRebalanceData.TaskId> warmupTasks = Set.of(
            new StreamsRebalanceData.TaskId(SUBTOPOLOGY_ID_0, PARTITION_1)
        );
        joining();
        reconcile(makeHeartbeatResponseWithWarmupTasks(SUBTOPOLOGY_ID_0, List.of(PARTITION_0, PARTITION_1)));
        final StreamsTasksAssignedEvent onTasksAssignedCallbackExecutedSetup =
            verifyOnTasksAssignedCallbackNeededEventAddedToBackgroundEventHandler(
                Set.of(),
                Set.of(),
                warmupTasksSetup,
                Set.of(),
                Set.of(),
                Set.of(new TopicPartition(TOPIC_0, PARTITION_0), new TopicPartition(TOPIC_0, PARTITION_1)),
                0L, true
            );
        acknowledging(onTasksAssignedCallbackExecutedSetup);
        Mockito.reset(subscriptionState);
        Mockito.reset(memberStateListener);

        reconcile(makeHeartbeatResponseWithWarmupTasks(SUBTOPOLOGY_ID_0, List.of(PARTITION_1)));

        final StreamsTasksAssignedEvent onTasksAssignedCallbackExecuted =
            verifyOnTasksAssignedCallbackNeededEventAddedToBackgroundEventHandler(
                Set.of(),
                Set.of(),
                warmupTasks,
                Set.of(),
                Set.of(),
                Set.of(new TopicPartition(TOPIC_0, PARTITION_1)),
                1L, true
            );
        final Set<TopicPartition> expectedFullPartitionsToAssign = Set.of();
        final Set<TopicPartition> expectedNewPartitionsToAssign = expectedFullPartitionsToAssign;
        verifyInStateReconcilingBeforeOnTaskAssignedCallbackExecuted(expectedFullPartitionsToAssign, expectedNewPartitionsToAssign);
        completeAssignment(onTasksAssignedCallbackExecuted);
        verifyInStateAcknowledgingAfterOnTaskAssignedCallbackExecuted(expectedFullPartitionsToAssign);
        verifyThatNoTasksHaveBeenRevoked();
    }

    @Test
    public void testReconcilingWarmupTaskToActiveTask() {
        setupStreamsRebalanceDataWithOneSubtopologyOneSourceTopic(SUBTOPOLOGY_ID_0, TOPIC_0);
        when(metadata.fetch()).thenReturn(
            TestUtils.clusterWith(1, Map.of(TOPIC_0, 2))
        );
        final Set<StreamsRebalanceData.TaskId> warmupTasksSetup = Set.of(
            new StreamsRebalanceData.TaskId(SUBTOPOLOGY_ID_0, PARTITION_0)
        );
        final Set<StreamsRebalanceData.TaskId> activeTasks = Set.of(
            new StreamsRebalanceData.TaskId(SUBTOPOLOGY_ID_0, PARTITION_1)
        );
        when(subscriptionState.assignedPartitions())
            .thenReturn(Set.of())
            .thenReturn(Set.of())
            .thenReturn(Set.of(new TopicPartition(TOPIC_0, PARTITION_1)));
        joining();
        reconcile(makeHeartbeatResponseWithWarmupTasks(SUBTOPOLOGY_ID_0, List.of(PARTITION_0)));
        final StreamsTasksAssignedEvent onTasksAssignedCallbackExecutedSetup =
            verifyOnTasksAssignedCallbackNeededEventAddedToBackgroundEventHandler(
                Set.of(),
                Set.of(),
                warmupTasksSetup,
                Set.of(),
                Set.of(),
                Set.of(new TopicPartition(TOPIC_0, PARTITION_0)),
                0L, true
            );
        acknowledging(onTasksAssignedCallbackExecutedSetup);

        reconcile(makeHeartbeatResponseWithActiveTasks(SUBTOPOLOGY_ID_0, List.of(PARTITION_1)));

        final Set<TopicPartition> expectedFullPartitionsToAssign = Set.of(new TopicPartition(TOPIC_0, PARTITION_1));
        final StreamsTasksAssignedEvent onTasksAssignedCallbackExecuted =
            verifyOnTasksAssignedCallbackNeededEventAddedToBackgroundEventHandler(
                activeTasks,
                Set.of(),
                Set.of(),
                expectedFullPartitionsToAssign,
                Set.of(),
                Set.of(),
                1L, true
            );
        final Set<TopicPartition> expectedNewPartitionsToAssign = expectedFullPartitionsToAssign;
        verifyInStateReconcilingBeforeOnTaskAssignedCallbackExecuted(expectedFullPartitionsToAssign, expectedNewPartitionsToAssign);
        completeAssignment(onTasksAssignedCallbackExecuted);
        verifyInStateAcknowledgingAfterOnTaskAssignedCallbackExecuted(expectedFullPartitionsToAssign);
        verifyThatNoTasksHaveBeenRevoked();
    }

    @Test
    public void testReconcilingWarmupTaskToStandbyTask() {
        setupStreamsRebalanceDataWithOneSubtopologyOneSourceTopic(SUBTOPOLOGY_ID_0, TOPIC_0);
        when(metadata.fetch()).thenReturn(TestUtils.clusterWith(1, Map.of(TOPIC_0, 2)));
        final Set<StreamsRebalanceData.TaskId> warmupTasksSetup = Set.of(
            new StreamsRebalanceData.TaskId(SUBTOPOLOGY_ID_0, PARTITION_0)
        );
        final Set<StreamsRebalanceData.TaskId> standbyTasks = Set.of(
            new StreamsRebalanceData.TaskId(SUBTOPOLOGY_ID_0, PARTITION_1)
        );
        joining();
        reconcile(makeHeartbeatResponseWithWarmupTasks(SUBTOPOLOGY_ID_0, List.of(PARTITION_0)));
        final StreamsTasksAssignedEvent onTasksAssignedCallbackExecutedSetup =
            verifyOnTasksAssignedCallbackNeededEventAddedToBackgroundEventHandler(
                Set.of(),
                Set.of(),
                warmupTasksSetup,
                Set.of(),
                Set.of(),
                Set.of(new TopicPartition(TOPIC_0, PARTITION_0)),
                0L, true
            );
        acknowledging(onTasksAssignedCallbackExecutedSetup);
        Mockito.reset(subscriptionState);
        Mockito.reset(memberStateListener);

        reconcile(makeHeartbeatResponseWithStandbyTasks(SUBTOPOLOGY_ID_0, List.of(PARTITION_1)));

        final StreamsTasksAssignedEvent onTasksAssignedCallbackExecuted =
            verifyOnTasksAssignedCallbackNeededEventAddedToBackgroundEventHandler(
                Set.of(),
                standbyTasks,
                Set.of(),
                Set.of(),
                Set.of(new TopicPartition(TOPIC_0, PARTITION_1)),
                Set.of(),
                1L, true
            );
        final Set<TopicPartition> expectedFullPartitionsToAssign = Set.of();
        final Set<TopicPartition> expectedNewPartitionsToAssign = expectedFullPartitionsToAssign;
        verifyInStateReconcilingBeforeOnTaskAssignedCallbackExecuted(expectedFullPartitionsToAssign, expectedNewPartitionsToAssign);
        completeAssignment(onTasksAssignedCallbackExecuted);
        verifyInStateAcknowledgingAfterOnTaskAssignedCallbackExecuted(expectedFullPartitionsToAssign);
        verifyThatNoTasksHaveBeenRevoked();
    }

    @Test
    public void testReconcilingAndAssignmentCallbackFails() {
        setupStreamsRebalanceDataWithOneSubtopologyOneSourceTopic(SUBTOPOLOGY_ID_0, TOPIC_0);
        when(metadata.fetch()).thenReturn(
            TestUtils.clusterWith(1, Map.of(TOPIC_0, 1))
        );
        final Set<StreamsRebalanceData.TaskId> activeTasks =
            Set.of(new StreamsRebalanceData.TaskId(SUBTOPOLOGY_ID_0, PARTITION_0));
        joining();

        reconcile(makeHeartbeatResponseWithActiveTasks(SUBTOPOLOGY_ID_0, List.of(PARTITION_0)));

        final Set<TopicPartition> expectedFullPartitionsToAssign = Set.of(new TopicPartition(TOPIC_0, PARTITION_0));
        final StreamsTasksAssignedEvent onTasksAssignedCallbackExecuted =
            verifyOnTasksAssignedCallbackNeededEventAddedToBackgroundEventHandler(
                activeTasks,
                Set.of(),
                Set.of(),
                expectedFullPartitionsToAssign,
                Set.of(),
                Set.of(),
                0L, true
            );
        final Set<TopicPartition> expectedNewPartitionsToAssign = expectedFullPartitionsToAssign;
        verifyInStateReconcilingBeforeOnTaskAssignedCallbackExecuted(expectedFullPartitionsToAssign, expectedNewPartitionsToAssign);

        // Assignment is applied before callback is invoked, then callback fails
        membershipManager.applyAssignment(
            onTasksAssignedCallbackExecuted.assignedPartitions(),
            onTasksAssignedCallbackExecuted.addedPartitions()
        );
        onTasksAssignedCallbackExecuted.future().completeExceptionally(new RuntimeException("KABOOM!"));

        verifyInStateReconciling(membershipManager);
        verify(subscriptionState, never()).enablePartitionsAwaitingCallback(any());
    }

    @Test
    public void testReconcilingAndRevocationCallbackFails() {
        setupStreamsRebalanceDataWithOneSubtopologyOneSourceTopic(SUBTOPOLOGY_ID_0, TOPIC_0);
        when(metadata.fetch()).thenReturn(
            TestUtils.clusterWith(1, Map.of(TOPIC_0, 2))
        );
        final Set<StreamsRebalanceData.TaskId> activeTasksSetup = Set.of(
            new StreamsRebalanceData.TaskId(SUBTOPOLOGY_ID_0, PARTITION_0)
        );
        final Set<StreamsRebalanceData.TaskId> activeTasks = Set.of(
            new StreamsRebalanceData.TaskId(SUBTOPOLOGY_ID_0, PARTITION_1)
        );
        when(subscriptionState.assignedPartitions())
            .thenReturn(Set.of())
            .thenReturn(Set.of(new TopicPartition(TOPIC_0, PARTITION_0)));
        joining();
        reconcile(makeHeartbeatResponseWithActiveTasks(SUBTOPOLOGY_ID_0, List.of(PARTITION_0)));
        final StreamsTasksAssignedEvent onTasksAssignedCallbackExecutedSetup =
            verifyOnTasksAssignedCallbackNeededEventAddedToBackgroundEventHandler(
                activeTasksSetup,
                Set.of(),
                Set.of(),
                Set.of(new TopicPartition(TOPIC_0, PARTITION_0)),
                Set.of(),
                Set.of(),
                0L, true
            );
        acknowledging(onTasksAssignedCallbackExecutedSetup);

        reconcile(makeHeartbeatResponseWithActiveTasks(SUBTOPOLOGY_ID_0, List.of(PARTITION_1)));

        final CompletableFuture<Void> onTasksRevokedCallbackExecuted =
            verifyOnTasksRevokedCallbackNeededEventAddedToBackgroundEventHandler(activeTasksSetup);
        final Set<TopicPartition> partitionsToAssignAtSetup = Set.of(new TopicPartition(TOPIC_0, PARTITION_0));
        final Set<TopicPartition> expectedPartitionsToRevoke = partitionsToAssignAtSetup;
        final Set<TopicPartition> expectedFullPartitionsToAssign = Set.of(new TopicPartition(TOPIC_0, PARTITION_1));
        final Set<TopicPartition> expectedNewPartitionsToAssign = expectedFullPartitionsToAssign;
        verifyInStateReconcilingBeforeOnTaskRevokedCallbackExecuted(
            expectedPartitionsToRevoke,
            expectedFullPartitionsToAssign,
            expectedNewPartitionsToAssign
        );

        onTasksRevokedCallbackExecuted.completeExceptionally(new RuntimeException("KABOOM!"));

        verify(subscriptionState).markPendingRevocation(expectedPartitionsToRevoke);
        verify(subscriptionState, never()).assignFromSubscribedAwaitingCallback(expectedFullPartitionsToAssign, expectedNewPartitionsToAssign);
        verify(memberStateListener, never()).onGroupAssignmentUpdated(expectedFullPartitionsToAssign);
        verify(subscriptionState, never())
            .enablePartitionsAwaitingCallback(argThat(a -> !a.equals(partitionsToAssignAtSetup)));
        verifyInStateReconciling(membershipManager);
        verifyActiveTasksNotAssigned(activeTasks, expectedFullPartitionsToAssign, 1L, true);
        verifyNoAdditionalTasksAssigned();
        verifyInStateReconciling(membershipManager);
    }

    @Test
    public void testReconcilingWhenReconciliationAbortedBeforeAssignmentDueToRejoin() {
        setupStreamsRebalanceDataWithOneSubtopologyOneSourceTopic(SUBTOPOLOGY_ID_0, TOPIC_0);
        when(metadata.fetch()).thenReturn(
            TestUtils.clusterWith(1, Map.of(TOPIC_0, 2))
        );
        final Set<StreamsRebalanceData.TaskId> activeTasksSetup = Set.of(
            new StreamsRebalanceData.TaskId(SUBTOPOLOGY_ID_0, PARTITION_0)
        );
        final Set<StreamsRebalanceData.TaskId> activeTasks = Set.of(
            new StreamsRebalanceData.TaskId(SUBTOPOLOGY_ID_0, PARTITION_1)
        );
        when(subscriptionState.assignedPartitions())
            .thenReturn(Set.of())
            .thenReturn(Set.of(new TopicPartition(TOPIC_0, PARTITION_0)));
        joining();
        reconcile(makeHeartbeatResponseWithActiveTasks(SUBTOPOLOGY_ID_0, List.of(PARTITION_0)));
        final StreamsTasksAssignedEvent onTasksAssignedCallbackExecutedSetup =
            verifyOnTasksAssignedCallbackNeededEventAddedToBackgroundEventHandler(
                activeTasksSetup,
                Set.of(),
                Set.of(),
                Set.of(new TopicPartition(TOPIC_0, PARTITION_0)),
                Set.of(),
                Set.of(),
                0L, true
            );
        acknowledging(onTasksAssignedCallbackExecutedSetup);
        reconcile(makeHeartbeatResponseWithActiveTasks(SUBTOPOLOGY_ID_0, List.of(PARTITION_1)));
        final CompletableFuture<Void> onTasksRevokedCallbackExecuted =
            verifyOnTasksRevokedCallbackNeededEventAddedToBackgroundEventHandler(activeTasksSetup);
        final Set<TopicPartition> partitionsToAssignAtSetup = Set.of(new TopicPartition(TOPIC_0, PARTITION_0));
        final Set<TopicPartition> expectedPartitionsToRevoke = partitionsToAssignAtSetup;
        final Set<TopicPartition> expectedFullPartitionsToAssign = Set.of(new TopicPartition(TOPIC_0, PARTITION_1));
        final Set<TopicPartition> expectedNewPartitionsToAssign = expectedFullPartitionsToAssign;
        verifyInStateReconcilingBeforeOnTaskRevokedCallbackExecuted(
            expectedPartitionsToRevoke,
            expectedFullPartitionsToAssign,
            expectedNewPartitionsToAssign
        );

        membershipManager.onPollTimerExpired();
        membershipManager.onHeartbeatRequestGenerated();
        final CompletableFuture<Void> onAllTasksLostCallbackExecuted =
            verifyOnAllTasksLostCallbackNeededEventAddedToBackgroundEventHandler();
        onAllTasksLostCallbackExecuted.complete(null);
        membershipManager.maybeRejoinStaleMember();

        onTasksRevokedCallbackExecuted.complete(null);

        verify(subscriptionState, never()).assignFromSubscribedAwaitingCallback(expectedFullPartitionsToAssign, expectedNewPartitionsToAssign);
        verify(memberStateListener, never()).onGroupAssignmentUpdated(expectedFullPartitionsToAssign);
        verify(subscriptionState, never())
            .enablePartitionsAwaitingCallback(argThat(a -> !a.equals(partitionsToAssignAtSetup)));
        verifyActiveTasksNotAssigned(activeTasks, expectedFullPartitionsToAssign, 1L, true);
        verifyNoAdditionalTasksAssigned();
        verifyInStateJoining(membershipManager);
    }

    @Test
    public void testReconcilingWhenReconciliationAbortedBeforeAssignmentDueToNotInReconciling() {
        setupStreamsRebalanceDataWithOneSubtopologyOneSourceTopic(SUBTOPOLOGY_ID_0, TOPIC_0);
        when(metadata.fetch()).thenReturn(
            TestUtils.clusterWith(1, Map.of(TOPIC_0, 2))
        );
        final Set<StreamsRebalanceData.TaskId> activeTasksSetup = Set.of(
            new StreamsRebalanceData.TaskId(SUBTOPOLOGY_ID_0, PARTITION_0)
        );
        final Set<StreamsRebalanceData.TaskId> activeTasks = Set.of(
            new StreamsRebalanceData.TaskId(SUBTOPOLOGY_ID_0, PARTITION_1)
        );
        when(subscriptionState.assignedPartitions())
            .thenReturn(Set.of())
            .thenReturn(Set.of(new TopicPartition(TOPIC_0, PARTITION_0)));
        joining();
        reconcile(makeHeartbeatResponseWithActiveTasks(SUBTOPOLOGY_ID_0, List.of(PARTITION_0)));
        final StreamsTasksAssignedEvent onTasksAssignedCallbackExecutedSetup =
            verifyOnTasksAssignedCallbackNeededEventAddedToBackgroundEventHandler(
                activeTasksSetup,
                Set.of(),
                Set.of(),
                Set.of(new TopicPartition(TOPIC_0, PARTITION_0)),
                Set.of(),
                Set.of(),
                0L, true
            );
        acknowledging(onTasksAssignedCallbackExecutedSetup);
        reconcile(makeHeartbeatResponseWithActiveTasks(SUBTOPOLOGY_ID_0, List.of(PARTITION_1)));
        final CompletableFuture<Void> onTasksRevokedCallbackExecuted =
            verifyOnTasksRevokedCallbackNeededEventAddedToBackgroundEventHandler(activeTasksSetup);
        final Set<TopicPartition> partitionsToAssignAtSetup = Set.of(new TopicPartition(TOPIC_0, PARTITION_0));
        final Set<TopicPartition> expectedPartitionsToRevoke = partitionsToAssignAtSetup;
        final Set<TopicPartition> expectedFullPartitionsToAssign = Set.of(new TopicPartition(TOPIC_0, PARTITION_1));
        final Set<TopicPartition> expectedNewPartitionsToAssign = expectedFullPartitionsToAssign;
        verifyInStateReconcilingBeforeOnTaskRevokedCallbackExecuted(
            expectedPartitionsToRevoke,
            expectedFullPartitionsToAssign,
            expectedNewPartitionsToAssign
        );
        membershipManager.transitionToFatal();
        final CompletableFuture<Void> onAllTasksLostCallbackExecuted =
            verifyOnAllTasksLostCallbackNeededEventAddedToBackgroundEventHandler();
        onAllTasksLostCallbackExecuted.complete(null);

        onTasksRevokedCallbackExecuted.complete(null);

        verify(subscriptionState, never()).assignFromSubscribedAwaitingCallback(expectedFullPartitionsToAssign, expectedNewPartitionsToAssign);
        verify(memberStateListener, never()).onGroupAssignmentUpdated(expectedFullPartitionsToAssign);
        verify(subscriptionState, never())
            .enablePartitionsAwaitingCallback(argThat(a -> !a.equals(partitionsToAssignAtSetup)));
        verifyActiveTasksNotAssigned(activeTasks, expectedFullPartitionsToAssign, 1L, true);
        verifyNoAdditionalTasksAssigned();
        verifyInStateFatal(membershipManager);
    }

    @Test
    public void testReconcilingWhenReconciliationAbortedAfterAssignmentDueToRejoin() {
        setupStreamsRebalanceDataWithOneSubtopologyOneSourceTopic(SUBTOPOLOGY_ID_0, TOPIC_0);
        when(metadata.fetch()).thenReturn(
            TestUtils.clusterWith(1, Map.of(TOPIC_0, 2))
        );
        final Set<StreamsRebalanceData.TaskId> activeTasksSetup = Set.of(
            new StreamsRebalanceData.TaskId(SUBTOPOLOGY_ID_0, PARTITION_0)
        );
        final Set<StreamsRebalanceData.TaskId> activeTasks = Set.of(
            new StreamsRebalanceData.TaskId(SUBTOPOLOGY_ID_0, PARTITION_1)
        );
        when(subscriptionState.assignedPartitions())
            .thenReturn(Set.of())
            .thenReturn(Set.of(new TopicPartition(TOPIC_0, PARTITION_0)));
        joining();
        reconcile(makeHeartbeatResponseWithActiveTasks(SUBTOPOLOGY_ID_0, List.of(PARTITION_0)));
        final StreamsTasksAssignedEvent onTasksAssignedCallbackExecutedSetup =
            verifyOnTasksAssignedCallbackNeededEventAddedToBackgroundEventHandler(
                activeTasksSetup,
                Set.of(),
                Set.of(),
                Set.of(new TopicPartition(TOPIC_0, PARTITION_0)),
                Set.of(),
                Set.of(),
                0L, true
            );
        acknowledging(onTasksAssignedCallbackExecutedSetup);
        reconcile(makeHeartbeatResponseWithActiveTasks(SUBTOPOLOGY_ID_0, List.of(PARTITION_1)));
        final CompletableFuture<Void> onTasksRevokedCallbackExecuted =
            verifyOnTasksRevokedCallbackNeededEventAddedToBackgroundEventHandler(activeTasksSetup);
        final Set<TopicPartition> partitionsToAssignAtSetup = Set.of(new TopicPartition(TOPIC_0, PARTITION_0));
        final Set<TopicPartition> expectedPartitionsToRevoke = partitionsToAssignAtSetup;
        final Set<TopicPartition> expectedFullPartitionsToAssign = Set.of(new TopicPartition(TOPIC_0, PARTITION_1));
        final Set<TopicPartition> expectedNewPartitionsToAssign = expectedFullPartitionsToAssign;
        verifyInStateReconcilingBeforeOnTaskRevokedCallbackExecuted(
            expectedPartitionsToRevoke,
            expectedFullPartitionsToAssign,
            expectedNewPartitionsToAssign
        );
        onTasksRevokedCallbackExecuted.complete(null);
        membershipManager.onPollTimerExpired();
        membershipManager.onHeartbeatRequestGenerated();
        final CompletableFuture<Void> onAllTasksLostCallbackExecuted =
            verifyOnAllTasksLostCallbackNeededEventAddedToBackgroundEventHandler();
        onAllTasksLostCallbackExecuted.complete(null);
        membershipManager.maybeRejoinStaleMember();
        final StreamsTasksAssignedEvent onTasksAssignedCallbackExecuted =
            verifyOnTasksAssignedCallbackNeededEventAddedToBackgroundEventHandler(
                activeTasks,
                Set.of(),
                Set.of(),
                expectedFullPartitionsToAssign,
                Set.of(),
                Set.of(),
                1L, true
            );

        completeAssignment(onTasksAssignedCallbackExecuted);

        assertNotEquals(MemberState.ACKNOWLEDGING, membershipManager.state());
    }

    @Test
    public void testReconcilingWhenReconciliationAbortedAfterAssignmentDueToNotInReconciling() {
        setupStreamsRebalanceDataWithOneSubtopologyOneSourceTopic(SUBTOPOLOGY_ID_0, TOPIC_0);
        when(metadata.fetch()).thenReturn(
            TestUtils.clusterWith(1, Map.of(TOPIC_0, 2))
        );
        final Set<StreamsRebalanceData.TaskId> activeTasksSetup = Set.of(
            new StreamsRebalanceData.TaskId(SUBTOPOLOGY_ID_0, PARTITION_0)
        );
        final Set<StreamsRebalanceData.TaskId> activeTasks = Set.of(
            new StreamsRebalanceData.TaskId(SUBTOPOLOGY_ID_0, PARTITION_1)
        );
        when(subscriptionState.assignedPartitions())
            .thenReturn(Set.of())
            .thenReturn(Set.of(new TopicPartition(TOPIC_0, PARTITION_0)));
        joining();
        reconcile(makeHeartbeatResponseWithActiveTasks(SUBTOPOLOGY_ID_0, List.of(PARTITION_0)));
        final StreamsTasksAssignedEvent onTasksAssignedCallbackExecutedSetup =
            verifyOnTasksAssignedCallbackNeededEventAddedToBackgroundEventHandler(
                activeTasksSetup,
                Set.of(),
                Set.of(),
                Set.of(new TopicPartition(TOPIC_0, PARTITION_0)),
                Set.of(),
                Set.of(),
                0L, true
            );
        acknowledging(onTasksAssignedCallbackExecutedSetup);
        reconcile(makeHeartbeatResponseWithActiveTasks(SUBTOPOLOGY_ID_0, List.of(PARTITION_1)));
        final CompletableFuture<Void> onTasksRevokedCallbackExecuted =
            verifyOnTasksRevokedCallbackNeededEventAddedToBackgroundEventHandler(activeTasksSetup);
        final Set<TopicPartition> partitionsToAssignAtSetup = Set.of(new TopicPartition(TOPIC_0, PARTITION_0));
        final Set<TopicPartition> expectedPartitionsToRevoke = partitionsToAssignAtSetup;
        final Set<TopicPartition> expectedFullPartitionsToAssign = Set.of(new TopicPartition(TOPIC_0, PARTITION_1));
        final Set<TopicPartition> expectedNewPartitionsToAssign = expectedFullPartitionsToAssign;
        verifyInStateReconcilingBeforeOnTaskRevokedCallbackExecuted(
            expectedPartitionsToRevoke,
            expectedFullPartitionsToAssign,
            expectedNewPartitionsToAssign
        );
        onTasksRevokedCallbackExecuted.complete(null);
        membershipManager.transitionToFatal();
        final CompletableFuture<Void> onAllTasksLostCallbackExecuted =
            verifyOnAllTasksLostCallbackNeededEventAddedToBackgroundEventHandler();

        onAllTasksLostCallbackExecuted.complete(null);

        final StreamsTasksAssignedEvent onTasksAssignedCallbackExecuted =
            verifyOnTasksAssignedCallbackNeededEventAddedToBackgroundEventHandler(
                activeTasks,
                Set.of(),
                Set.of(),
                expectedFullPartitionsToAssign,
                Set.of(),
                Set.of(),
                1L, true
            );
        completeAssignment(onTasksAssignedCallbackExecuted);

        assertNotEquals(MemberState.ACKNOWLEDGING, membershipManager.state());
    }

    @Test
    public void testLeaveGroupWhenNotInGroup() {
        testLeaveGroupWhenNotInGroup(membershipManager::leaveGroup);
    }

    @Test
    public void testLeaveGroupOnCloseWhenNotInGroup() {
        testLeaveGroupWhenNotInGroup(() -> membershipManager.leaveGroupOnClose(CloseOptions.GroupMembershipOperation.DEFAULT));
    }

    @Test
    public void testIgnoreLeaveResponseWhenNotLeavingGroup() {
        setupStreamsRebalanceDataWithOneSubtopologyOneSourceTopic(SUBTOPOLOGY_ID_0, TOPIC_0);
        when(metadata.fetch()).thenReturn(
            TestUtils.clusterWith(1, Map.of(TOPIC_0, 1))
        );
        final Set<StreamsRebalanceData.TaskId> activeTasks =
            Set.of(new StreamsRebalanceData.TaskId(SUBTOPOLOGY_ID_0, PARTITION_0));
        joining();
        reconcile(makeHeartbeatResponseWithActiveTasks(SUBTOPOLOGY_ID_0, List.of(PARTITION_0)));
        final StreamsTasksAssignedEvent onTasksAssignedCallbackExecutedSetup =
            verifyOnTasksAssignedCallbackNeededEventAddedToBackgroundEventHandler(
                activeTasks, Set.of(), Set.of(),
                Set.of(new TopicPartition(TOPIC_0, PARTITION_0)), Set.of(), Set.of(),
                0L, true
            );
        acknowledging(onTasksAssignedCallbackExecutedSetup);
        stable();

        CompletableFuture<Void> leaveResult = membershipManager.leaveGroup();
        final CompletableFuture<Void> onTasksRevokedCallbackExecutedSetup =
            verifyOnTasksRevokedCallbackNeededEventAddedToBackgroundEventHandler(activeTasks);
        onTasksRevokedCallbackExecutedSetup.complete(null);

        // Send leave request, transitioning to UNSUBSCRIBED state
        membershipManager.onHeartbeatRequestGenerated();
        assertEquals(MemberState.UNSUBSCRIBED, membershipManager.state());

        // Receive a previous heartbeat response, which should be ignored
        membershipManager.onHeartbeatSuccess(new StreamsGroupHeartbeatResponse(
            new StreamsGroupHeartbeatResponseData()
                .setErrorCode(Errors.NONE.code())
                .setMemberId(membershipManager.memberId())
                .setMemberEpoch(MEMBER_EPOCH)
        ));
        assertFalse(leaveResult.isDone());

        // Receive a leave heartbeat response, which should unblock the consumer
        membershipManager.onHeartbeatSuccess(new StreamsGroupHeartbeatResponse(
            new StreamsGroupHeartbeatResponseData()
                .setErrorCode(Errors.NONE.code())
                .setMemberId(membershipManager.memberId())
                .setMemberEpoch(LEAVE_GROUP_MEMBER_EPOCH)
        ));
        assertTrue(leaveResult.isDone());

        // Consumer unblocks and updates subscription
        membershipManager.onSubscriptionUpdated();
        membershipManager.onConsumerPoll();

        membershipManager.onHeartbeatSuccess(new StreamsGroupHeartbeatResponse(
            new StreamsGroupHeartbeatResponseData()
                .setErrorCode(Errors.NONE.code())
                .setMemberId(membershipManager.memberId())
                .setMemberEpoch(LEAVE_GROUP_MEMBER_EPOCH)
        ));

        assertEquals(MemberState.JOINING, membershipManager.state());
        assertEquals(0, membershipManager.memberEpoch());
    }

    private void testLeaveGroupWhenNotInGroup(final Supplier<CompletableFuture<Void>> leaveGroup) {
        final CompletableFuture<Void> future = leaveGroup.get();

        assertFalse(membershipManager.isLeavingGroup());
        assertTrue(future.isDone());
        assertFalse(future.isCancelled());
        assertFalse(future.isCompletedExceptionally());
        verify(subscriptionState).unsubscribe();
        verify(memberStateListener).onGroupAssignmentUpdated(Set.of());
        verifyInStateUnsubscribed(membershipManager);
    }

    @Test
    public void testLeaveGroupWhenNotInGroupAndFenced() {
        testLeaveGroupOnCloseWhenNotInGroupAndFenced(membershipManager::leaveGroup);
    }

    @Test
    public void testLeaveGroupOnCloseWhenNotInGroupAndFenced() {
        testLeaveGroupOnCloseWhenNotInGroupAndFenced(() -> membershipManager.leaveGroupOnClose(CloseOptions.GroupMembershipOperation.DEFAULT));
    }

    private void testLeaveGroupOnCloseWhenNotInGroupAndFenced(final Supplier<CompletableFuture<Void>> leaveGroup) {
        joining();
        fenced();
        verifyOnAllTasksLostCallbackNeededEventAddedToBackgroundEventHandler();
        final CompletableFuture<Void> future = leaveGroup.get();

        assertFalse(membershipManager.isLeavingGroup());
        assertTrue(future.isDone());
        assertFalse(future.isCancelled());
        assertFalse(future.isCompletedExceptionally());
        verify(subscriptionState).unsubscribe();
        verify(subscriptionState).assignFromSubscribed(Set.of());
        verify(memberStateListener, times(2)).onGroupAssignmentUpdated(Set.of());
        verifyInStateUnsubscribed(membershipManager);
    }

    @Test
    public void testLeaveGroupWhenInGroupWithAssignment() {
        setupStreamsRebalanceDataWithOneSubtopologyOneSourceTopic(SUBTOPOLOGY_ID_0, TOPIC_0);
        when(metadata.fetch()).thenReturn(
            TestUtils.clusterWith(1, Map.of(TOPIC_0, 1))
        );
        final Set<StreamsRebalanceData.TaskId> activeTasks =
            Set.of(new StreamsRebalanceData.TaskId(SUBTOPOLOGY_ID_0, PARTITION_0));
        joining();
        reconcile(makeHeartbeatResponseWithActiveTasks(SUBTOPOLOGY_ID_0, List.of(PARTITION_0)));
        final StreamsTasksAssignedEvent onTasksAssignedCallbackExecutedSetup =
            verifyOnTasksAssignedCallbackNeededEventAddedToBackgroundEventHandler(
                activeTasks,
                Set.of(),
                Set.of(),
                Set.of(new TopicPartition(TOPIC_0, PARTITION_0)),
                Set.of(),
                Set.of(),
                0L, true
            );
        acknowledging(onTasksAssignedCallbackExecutedSetup);

        final CompletableFuture<Void> onGroupLeft = membershipManager.leaveGroup();

        final CompletableFuture<Void> onTasksRevokedCallbackExecuted =
            verifyOnTasksRevokedCallbackNeededEventAddedToBackgroundEventHandler(activeTasks);
        assertFalse(onGroupLeft.isDone());
        verify(subscriptionState, never()).unsubscribe();
        verifyInStatePrepareLeaving(membershipManager);
        final CompletableFuture<Void> onGroupLeftBeforeRevocationCallback = membershipManager.leaveGroup();
        assertEquals(onGroupLeft, onGroupLeftBeforeRevocationCallback);
        final CompletableFuture<Void> onGroupLeftOnCloseBeforeRevocationCallback = 
                membershipManager.leaveGroupOnClose(CloseOptions.GroupMembershipOperation.DEFAULT);
        assertEquals(onGroupLeft, onGroupLeftOnCloseBeforeRevocationCallback);
        onTasksRevokedCallbackExecuted.complete(null);
        verify(memberStateListener).onGroupAssignmentUpdated(Set.of());
        verify(subscriptionState).unsubscribe();
        assertFalse(onGroupLeft.isDone());
        verifyInStateLeaving(membershipManager);
        final CompletableFuture<Void> onGroupLeftAfterRevocationCallback = membershipManager.leaveGroup();
        assertEquals(onGroupLeft, onGroupLeftAfterRevocationCallback);
        membershipManager.onHeartbeatRequestGenerated();
        verifyInStateUnsubscribed(membershipManager);

        // Don't unblock unsubscribe if this is not a leave group response
        membershipManager.onHeartbeatSuccess(makeHeartbeatResponseWithActiveTasks(SUBTOPOLOGY_ID_0, List.of(PARTITION_0), MEMBER_EPOCH + 1));

        assertFalse(onGroupLeft.isDone());
        verify(memberStateListener, never()).onMemberEpochUpdated(Optional.of(MEMBER_EPOCH + 1), membershipManager.memberId());

        // Unblock unsubscribe when this is not a leave group response
        membershipManager.onHeartbeatSuccess(makeHeartbeatResponse(List.of(), List.of(), List.of(), LEAVE_GROUP_MEMBER_EPOCH));

        assertTrue(onGroupLeft.isDone());
        assertFalse(onGroupLeft.isCompletedExceptionally());
    }

    @Test
    public void testLeaveGroupOnCloseWhenInGroupWithAssignment() {
        setupStreamsRebalanceDataWithOneSubtopologyOneSourceTopic(SUBTOPOLOGY_ID_0, TOPIC_0);
        when(metadata.fetch()).thenReturn(
            TestUtils.clusterWith(1, Map.of(TOPIC_0, 1))
        );
        final Set<StreamsRebalanceData.TaskId> activeTasks =
            Set.of(new StreamsRebalanceData.TaskId(SUBTOPOLOGY_ID_0, PARTITION_0));
        joining();
        reconcile(makeHeartbeatResponseWithActiveTasks(SUBTOPOLOGY_ID_0, List.of(PARTITION_0)));
        final StreamsTasksAssignedEvent onTasksAssignedCallbackExecutedSetup =
            verifyOnTasksAssignedCallbackNeededEventAddedToBackgroundEventHandler(
                activeTasks,
                Set.of(),
                Set.of(),
                Set.of(new TopicPartition(TOPIC_0, PARTITION_0)),
                Set.of(),
                Set.of(),
                0L, true
            );

        acknowledging(onTasksAssignedCallbackExecutedSetup);

        final CompletableFuture<Void> onGroupLeft = 
                membershipManager.leaveGroupOnClose(CloseOptions.GroupMembershipOperation.DEFAULT);

        assertFalse(onGroupLeft.isDone());
        verifyInStateLeaving(membershipManager);
        verify(subscriptionState).unsubscribe();
        verify(memberStateListener).onGroupAssignmentUpdated(Set.of());
        verify(backgroundEventHandler, never()).add(any(StreamsOnTasksRevokedCallbackNeededEvent.class));
        final CompletableFuture<Void> onGroupLeftBeforeHeartbeatRequestGenerated = membershipManager.leaveGroup();
        assertEquals(onGroupLeft, onGroupLeftBeforeHeartbeatRequestGenerated);
        final CompletableFuture<Void> onGroupLeftOnCloseBeforeHeartbeatRequestGenerated = 
                membershipManager.leaveGroupOnClose(CloseOptions.GroupMembershipOperation.DEFAULT);
        assertEquals(onGroupLeft, onGroupLeftOnCloseBeforeHeartbeatRequestGenerated);
        assertFalse(onGroupLeft.isDone());
        membershipManager.onHeartbeatRequestGenerated();
        verifyInStateUnsubscribed(membershipManager);

        // Don't unblock unsubscribe if this is not a leave group response
        membershipManager.onHeartbeatSuccess(makeHeartbeatResponseWithActiveTasks(SUBTOPOLOGY_ID_0, List.of(PARTITION_0), MEMBER_EPOCH + 1));

        assertFalse(onGroupLeft.isDone());
        verify(memberStateListener, never()).onMemberEpochUpdated(Optional.of(MEMBER_EPOCH + 1), membershipManager.memberId());

        // Unblock unsubscribe when this is not a leave group response
        membershipManager.onHeartbeatSuccess(makeHeartbeatResponse(List.of(), List.of(), List.of(), LEAVE_GROUP_MEMBER_EPOCH));

        assertTrue(onGroupLeft.isDone());
        assertFalse(onGroupLeft.isCompletedExceptionally());
    }

    /**
     * Test that when unsubscribe/leaveGroup is called during an ongoing reconciliation and the pending
     * assignment event is completed exceptionally, the member can still rejoin and start
     * a new reconciliation.
     */
    @Test
    public void testLeaveGroupDuringReconciliationThenRejoin() {
        setupStreamsRebalanceDataWithOneSubtopologyOneSourceTopic(SUBTOPOLOGY_ID_0, TOPIC_0);
        when(metadata.fetch()).thenReturn(
            TestUtils.clusterWith(1, Map.of(TOPIC_0, 1))
        );
        final Set<StreamsRebalanceData.TaskId> activeTasks =
            Set.of(new StreamsRebalanceData.TaskId(SUBTOPOLOGY_ID_0, PARTITION_0));
        when(subscriptionState.assignedPartitions()).thenReturn(Set.of());
        joining();

        // Start reconciliation - assignment event is pending
        reconcile(makeHeartbeatResponseWithActiveTasks(SUBTOPOLOGY_ID_0, List.of(PARTITION_0)));
        final StreamsTasksAssignedEvent pendingAssignmentEvent =
            verifyOnTasksAssignedCallbackNeededEventAddedToBackgroundEventHandler(
                activeTasks, Set.of(), Set.of(),
                Set.of(new TopicPartition(TOPIC_0, PARTITION_0)), Set.of(), Set.of(),
                0L, true
            );

        // Call leaveGroup while reconciliation is in progress
        membershipManager.leaveGroup();

        // Complete the pending assignment event exceptionally (simulating unsubscribe skipping it)
        pendingAssignmentEvent.future().completeExceptionally(
            new KafkaException("Assignment event skipped because consumer is unsubscribing"));

        // Complete leave and rejoin
        membershipManager.onHeartbeatRequestGenerated();
        Mockito.clearInvocations(backgroundEventHandler);
        tasksAssignedAddCount = 0;
        joining();

        // Receive assignment - verify new reconciliation starts
        reconcile(makeHeartbeatResponseWithActiveTasks(SUBTOPOLOGY_ID_0, List.of(PARTITION_0)));
        verifyOnTasksAssignedCallbackNeededEventAddedToBackgroundEventHandler(
            activeTasks, Set.of(), Set.of(),
            Set.of(new TopicPartition(TOPIC_0, PARTITION_0)), Set.of(), Set.of(),
            0L, true
        );
    }

    @Test
    public void testLeaveGroupOnCloseWithRemainInGroupSkipsLeaveHeartbeat() {
        setupStreamsRebalanceDataWithOneSubtopologyOneSourceTopic(SUBTOPOLOGY_ID_0, TOPIC_0);
        when(metadata.fetch()).thenReturn(
            TestUtils.clusterWith(1, Map.of(TOPIC_0, 1))
        );
        final Set<StreamsRebalanceData.TaskId> activeTasks =
            Set.of(new StreamsRebalanceData.TaskId(SUBTOPOLOGY_ID_0, PARTITION_0));
        joining();
        reconcile(makeHeartbeatResponseWithActiveTasks(SUBTOPOLOGY_ID_0, List.of(PARTITION_0)));
        final StreamsTasksAssignedEvent onTasksAssignedCallbackExecuted =
            verifyOnTasksAssignedCallbackNeededEventAddedToBackgroundEventHandler(
                activeTasks, Set.of(), Set.of(),
                Set.of(new TopicPartition(TOPIC_0, PARTITION_0)), Set.of(), Set.of(),
                0L, true
            );
        acknowledging(onTasksAssignedCallbackExecuted);

        final CompletableFuture<Void> onGroupLeft =
            membershipManager.leaveGroupOnClose(CloseOptions.GroupMembershipOperation.REMAIN_IN_GROUP);

        assertFalse(onGroupLeft.isDone());
        assertEquals(MemberState.LEAVING, membershipManager.state());
        assertEquals(CloseOptions.GroupMembershipOperation.REMAIN_IN_GROUP, membershipManager.leaveGroupOperation());
        verify(backgroundEventHandler, never()).add(any(StreamsOnTasksRevokedCallbackNeededEvent.class));

        membershipManager.onHeartbeatRequestSkipped();

        assertTrue(onGroupLeft.isDone());
        assertFalse(onGroupLeft.isCompletedExceptionally());
        verifyInStateUnsubscribed(membershipManager);
        verify(subscriptionState).unsubscribe();
    }

    @Test
    public void testLeaveGroupOnCloseWithRemainInGroupWhenNotInGroup() {
        setupStreamsRebalanceDataWithOneSubtopologyOneSourceTopic(SUBTOPOLOGY_ID_0, TOPIC_0);

        final CompletableFuture<Void> onGroupLeft =
            membershipManager.leaveGroupOnClose(CloseOptions.GroupMembershipOperation.REMAIN_IN_GROUP);

        assertTrue(onGroupLeft.isDone());
        assertFalse(onGroupLeft.isCompletedExceptionally());
    }

    @Test
    public void testOnHeartbeatRequestSkippedWhenInLeaving() {
        setupStreamsRebalanceDataWithOneSubtopologyOneSourceTopic(SUBTOPOLOGY_ID_0, "topic");
        when(metadata.fetch()).thenReturn(
            TestUtils.clusterWith(1, Map.of("topic", 1))
        );
        final Set<StreamsRebalanceData.TaskId> activeTasksSetup = Set.of(
            new StreamsRebalanceData.TaskId(SUBTOPOLOGY_ID_0, PARTITION_0)
        );
        joining();
        reconcile(makeHeartbeatResponseWithActiveTasks(SUBTOPOLOGY_ID_0, List.of(PARTITION_0)));
        final StreamsTasksAssignedEvent onTasksAssignedCallbackExecutedSetup =
            verifyOnTasksAssignedCallbackNeededEventAddedToBackgroundEventHandler(
                activeTasksSetup,
                Set.of(),
                Set.of(),
                Set.of(new TopicPartition("topic", PARTITION_0)),
                Set.of(),
                Set.of(),
                0L, true
            );
        acknowledging(onTasksAssignedCallbackExecutedSetup);
        CompletableFuture<Void> future = leaving();

        membershipManager.onHeartbeatRequestSkipped();

        verifyInStateUnsubscribed(membershipManager);
        assertTrue(future.isDone());
        assertFalse(future.isCancelled());
        assertFalse(future.isCompletedExceptionally());
    }

    @Test
    public void testLeaveGroupEpochIsStaticMemberEpochForStaticMember() {
        try (final Metrics localMetrics = new Metrics(time)) {
            final StreamsMembershipManager staticMember = new StreamsMembershipManager(
                GROUP_ID,
                Optional.of(INSTANCE_ID),
                streamsRebalanceData, subscriptionState, backgroundEventHandler,
                new LogContext("test"), time, localMetrics, metadata
            );
            assertEquals(StreamsGroupHeartbeatRequest.LEAVE_GROUP_STATIC_MEMBER_EPOCH, staticMember.leaveGroupEpoch());
        }
    }

    @Test
    public void testIsLeavingGroupReturnsTrueForStaticMemberWithRemainInGroupOperation() {
        setupStreamsRebalanceDataWithOneSubtopologyOneSourceTopic(SUBTOPOLOGY_ID_0, "topic");
        try (final Metrics localMetrics = new Metrics(time)) {
            final StreamsMembershipManager staticMember = new StreamsMembershipManager(
                GROUP_ID,
                Optional.of(INSTANCE_ID),
                streamsRebalanceData, subscriptionState, backgroundEventHandler,
                new LogContext("test"), time, localMetrics,
                metadata
            );
            staticMember.registerStateListener(memberStateListener);
            staticMember.onSubscriptionUpdated();
            staticMember.onConsumerPoll();
            assertEquals(MemberState.JOINING, staticMember.state());
            staticMember.leaveGroupOnClose(CloseOptions.GroupMembershipOperation.REMAIN_IN_GROUP);
            assertEquals(MemberState.LEAVING, staticMember.state());
            assertTrue(staticMember.isLeavingGroup());
        }
    }

    @Test
    public void testIsLeavingGroupReturnsTrueForDynamicMemberWithRemainInGroupOperation() {
        setupStreamsRebalanceDataWithOneSubtopologyOneSourceTopic(SUBTOPOLOGY_ID_0, "topic");
        joining();
        membershipManager.leaveGroupOnClose(CloseOptions.GroupMembershipOperation.REMAIN_IN_GROUP);
        assertEquals(MemberState.LEAVING, membershipManager.state());
        assertTrue(membershipManager.isLeavingGroup());
    }

    @Test
    public void testOnHeartbeatSuccessWhenInLeaving() {
        setupStreamsRebalanceDataWithOneSubtopologyOneSourceTopic(SUBTOPOLOGY_ID_0, "topic");
        when(metadata.fetch()).thenReturn(
            TestUtils.clusterWith(1, Map.of("topic", 1))
        );
        final Set<StreamsRebalanceData.TaskId> activeTasksSetup = Set.of(
            new StreamsRebalanceData.TaskId(SUBTOPOLOGY_ID_0, PARTITION_0)
        );
        joining();
        reconcile(makeHeartbeatResponseWithActiveTasks(SUBTOPOLOGY_ID_0, List.of(PARTITION_0)));
        final StreamsTasksAssignedEvent onTasksAssignedCallbackExecutedSetup =
            verifyOnTasksAssignedCallbackNeededEventAddedToBackgroundEventHandler(
                activeTasksSetup,
                Set.of(),
                Set.of(),
                Set.of(new TopicPartition("topic", PARTITION_0)),
                Set.of(),
                Set.of(),
                0L, true
            );

        acknowledging(onTasksAssignedCallbackExecutedSetup);
        CompletableFuture<Void> future = leaving();

        membershipManager.onHeartbeatSuccess(makeHeartbeatResponseWithActiveTasks(
            SUBTOPOLOGY_ID_0, List.of(PARTITION_0),
            membershipManager.memberEpoch() + 1
        ));

        verifyInStateLeaving(membershipManager);
        assertFalse(future.isDone());
        assertFalse(future.isCancelled());
        assertFalse(future.isCompletedExceptionally());
        verify(memberStateListener, never()).onMemberEpochUpdated(Optional.of(MEMBER_EPOCH + 1), membershipManager.memberId());
    }

    @ParameterizedTest
    @MethodSource("staticMemberLeaveOnCloseOperations")
    public void testStaticMemberUsesExpectedLeaveEpochOnClose(
        final CloseOptions.GroupMembershipOperation operation,
        final int expectedEpoch
    ) {
        try (final Metrics localMetrics = new Metrics(time)) {
            StreamsMembershipManager membershipManagerWithStaticMember = new StreamsMembershipManager(
                GROUP_ID,
                Optional.of(INSTANCE_ID),
                streamsRebalanceData,
                subscriptionState,
                backgroundEventHandler,
                new LogContext("test"),
                time,
                localMetrics,
                metadata
            );
            membershipManagerWithStaticMember.registerStateListener(memberStateListener);
            joining(membershipManagerWithStaticMember);

            CompletableFuture<Void> onGroupLeft = membershipManagerWithStaticMember.leaveGroupOnClose(operation);

            assertEquals(MemberState.LEAVING, membershipManagerWithStaticMember.state());
            assertEquals(expectedEpoch, membershipManagerWithStaticMember.memberEpoch());
            assertFalse(onGroupLeft.isDone());
        }
    }

    private static Stream<Arguments> staticMemberLeaveOnCloseOperations() {
        return Stream.of(
            Arguments.of(
                CloseOptions.GroupMembershipOperation.REMAIN_IN_GROUP,
                StreamsGroupHeartbeatRequest.LEAVE_GROUP_STATIC_MEMBER_EPOCH
            ),
            Arguments.of(
                CloseOptions.GroupMembershipOperation.DEFAULT,
                StreamsGroupHeartbeatRequest.LEAVE_GROUP_STATIC_MEMBER_EPOCH
            ),
            Arguments.of(
                CloseOptions.GroupMembershipOperation.LEAVE_GROUP,
                StreamsGroupHeartbeatRequest.LEAVE_GROUP_MEMBER_EPOCH
            )
        );
    }

    @Test
    public void testOnHeartbeatSuccessWhenInUnsubscribeLeaveNotInProgress() {
        membershipManager.onHeartbeatSuccess(makeHeartbeatResponseWithActiveTasks(
            SUBTOPOLOGY_ID_0, List.of(PARTITION_0),
            MEMBER_EPOCH
        ));

        verify(memberStateListener, never()).onMemberEpochUpdated(Optional.of(MEMBER_EPOCH), membershipManager.memberId());
    }

    @Test
    public void testOnHeartbeatSuccessWhenInFenced() {
        joining();
        fenced();

        membershipManager.onHeartbeatSuccess(makeHeartbeatResponseWithActiveTasks(
            SUBTOPOLOGY_ID_0, List.of(PARTITION_0),
            MEMBER_EPOCH
        ));

        verify(memberStateListener, never()).onMemberEpochUpdated(Optional.of(MEMBER_EPOCH), membershipManager.memberId());
    }

    @Test
    public void testOnHeartbeatSuccessWhenInFatal() {
        membershipManager.transitionToFatal();

        membershipManager.onHeartbeatSuccess(makeHeartbeatResponseWithActiveTasks(
            SUBTOPOLOGY_ID_0, List.of(PARTITION_0),
            MEMBER_EPOCH
        ));

        verify(memberStateListener, never()).onMemberEpochUpdated(Optional.of(MEMBER_EPOCH), membershipManager.memberId());
    }

    @Test
    public void testOnHeartbeatSuccessWhenInStale() {
        joining();
        membershipManager.onPollTimerExpired();
        membershipManager.onHeartbeatRequestGenerated();

        membershipManager.onHeartbeatSuccess(makeHeartbeatResponseWithActiveTasks(SUBTOPOLOGY_ID_0, List.of(PARTITION_0), MEMBER_EPOCH + 1));

        verify(memberStateListener, never()).onMemberEpochUpdated(Optional.of(MEMBER_EPOCH + 1), membershipManager.memberId());
    }

    @Test
    public void testOnHeartbeatSuccessWhenInReconciling() {
        joining();
        reconcile(makeHeartbeatResponseWithActiveTasks(List.of(), MEMBER_EPOCH));
        final StreamsTasksAssignedEvent onTasksAssignedCallbackExecuted =
            verifyOnTasksAssignedCallbackNeededEventAddedToBackgroundEventHandler(
                Set.of(), Set.of(), Set.of(),
                Set.of(), Set.of(), Set.of(),
                0L, true
            );
        completeAssignment(onTasksAssignedCallbackExecuted);
        membershipManager.onHeartbeatRequestGenerated();

        membershipManager.onHeartbeatSuccess(makeHeartbeatResponseWithActiveTasks(List.of(), MEMBER_EPOCH));

        verify(memberStateListener).onMemberEpochUpdated(Optional.of(MEMBER_EPOCH), membershipManager.memberId());
        verifyInStateStable(membershipManager);
    }

    @Test
    public void testOnPollTimerExpired() {
        setupStreamsRebalanceDataWithOneSubtopologyOneSourceTopic(SUBTOPOLOGY_ID_0, TOPIC_0);
        when(metadata.fetch()).thenReturn(
            TestUtils.clusterWith(1, Map.of(TOPIC_0, 1))
        );
        final Set<StreamsRebalanceData.TaskId> activeTasks =
            Set.of(new StreamsRebalanceData.TaskId(SUBTOPOLOGY_ID_0, PARTITION_0));
        joining();
        reconcile(makeHeartbeatResponseWithActiveTasks(SUBTOPOLOGY_ID_0, List.of(PARTITION_0)));
        final StreamsTasksAssignedEvent onTasksAssignedCallbackExecutedSetup =
            verifyOnTasksAssignedCallbackNeededEventAddedToBackgroundEventHandler(
                activeTasks, Set.of(), Set.of(),
                Set.of(new TopicPartition(TOPIC_0, PARTITION_0)), Set.of(), Set.of(),
                0L, true
            );
        acknowledging(onTasksAssignedCallbackExecutedSetup);

        membershipManager.onPollTimerExpired();

        verifyInStateLeaving(membershipManager);
        assertEquals(StreamsGroupHeartbeatRequest.LEAVE_GROUP_MEMBER_EPOCH, membershipManager.memberEpoch());
    }

    @Test
    public void testOnPollTimerExpiredWhenInFatal() {
        membershipManager.transitionToFatal();

        membershipManager.onPollTimerExpired();

        verifyInStateFatal(membershipManager);
    }

    @Test
    public void testOnPollTimerExpiredWhenInUnsubscribe() {
        membershipManager.onPollTimerExpired();

        verifyInStateUnsubscribed(membershipManager);
    }

    @Test
    public void testOnHeartbeatRequestGeneratedWhenInAcknowleding() {
        setupStreamsRebalanceDataWithOneSubtopologyOneSourceTopic(SUBTOPOLOGY_ID_0, TOPIC_0);
        when(metadata.fetch()).thenReturn(
            TestUtils.clusterWith(1, Map.of(TOPIC_0, 1))
        );
        final Set<StreamsRebalanceData.TaskId> activeTasks =
            Set.of(new StreamsRebalanceData.TaskId(SUBTOPOLOGY_ID_0, PARTITION_0));
        joining();
        reconcile(makeHeartbeatResponseWithActiveTasks(SUBTOPOLOGY_ID_0, List.of(PARTITION_0)));
        final StreamsTasksAssignedEvent onTasksAssignedCallbackExecutedSetup =
            verifyOnTasksAssignedCallbackNeededEventAddedToBackgroundEventHandler(
                activeTasks, Set.of(), Set.of(),
                Set.of(new TopicPartition(TOPIC_0, PARTITION_0)), Set.of(), Set.of(),
                0L, true
            );
        acknowledging(onTasksAssignedCallbackExecutedSetup);

        membershipManager.onHeartbeatRequestGenerated();

        verifyInStateStable(membershipManager);
    }

    @Test
    public void testOnHeartbeatRequestGeneratedWhenInAcknowledgingAndNewTargetAssignment() {
        setupStreamsRebalanceDataWithOneSubtopologyOneSourceTopic(SUBTOPOLOGY_ID_0, TOPIC_0);
        when(metadata.fetch()).thenReturn(
            TestUtils.clusterWith(1, Map.of(TOPIC_0, 1))
        );
        final Set<StreamsRebalanceData.TaskId> activeTasks =
            Set.of(new StreamsRebalanceData.TaskId(SUBTOPOLOGY_ID_0, PARTITION_0));
        joining();
        reconcile(makeHeartbeatResponseWithActiveTasks(SUBTOPOLOGY_ID_0, List.of(PARTITION_0)));
        final StreamsTasksAssignedEvent onTasksAssignedCallbackExecutedSetup =
            verifyOnTasksAssignedCallbackNeededEventAddedToBackgroundEventHandler(
                activeTasks, Set.of(), Set.of(),
                Set.of(new TopicPartition(TOPIC_0, PARTITION_0)), Set.of(), Set.of(),
                0L, true
            );
        reconcile(makeHeartbeatResponseWithActiveTasks(SUBTOPOLOGY_ID_0, List.of(PARTITION_1)));
        acknowledging(onTasksAssignedCallbackExecutedSetup);

        membershipManager.onHeartbeatRequestGenerated();

        verifyInStateReconciling(membershipManager);
    }

    @Test
    public void testOnHeartbeatRequestGeneratedWhenInLeaving() {
        joining();
        leavingAtMemberEpochZero();

        membershipManager.onHeartbeatRequestGenerated();

        verifyInStateUnsubscribed(membershipManager);
    }

    @Test
    public void testOnHeartbeatRequestGeneratedWhenInLeavingAndPollTimerExpired() {
        joining();
        membershipManager.onPollTimerExpired();

        membershipManager.onHeartbeatRequestGenerated();

        final CompletableFuture<Void> onAllTasksLostCallbackExecuted =
            verifyOnAllTasksLostCallbackNeededEventAddedToBackgroundEventHandler();
        verifyInStateStale(membershipManager);
        verify(subscriptionState, never()).assignFromSubscribed(Set.of());
        onAllTasksLostCallbackExecuted.complete(null);
        verify(subscriptionState).assignFromSubscribed(Set.of());
        verify(memberStateListener).onGroupAssignmentUpdated(Set.of());
    }

    @Test
    public void testOnHeartbeatFailureAfterLeaveRequestGenerated() {
        joining();
        final CompletableFuture<Void> groupLeft = leavingAtMemberEpochZero();
        membershipManager.onHeartbeatRequestGenerated();
        assertFalse(groupLeft.isDone());

        membershipManager.onRetriableHeartbeatFailure();

        assertTrue(groupLeft.isDone());
    }

    @Test
    public void testTransitionToFatalAfterLeaveRequestGenerated() {
        joining();
        final CompletableFuture<Void> groupLeft = leavingAtMemberEpochZero();
        membershipManager.onHeartbeatRequestGenerated();
        assertFalse(groupLeft.isDone());

        membershipManager.transitionToFatal();

        assertTrue(groupLeft.isDone());
        assertEquals(MemberState.FATAL, membershipManager.state());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testOnHeartbeatFailure(boolean retriable) {
        final MetricName failedRebalanceTotalMetricName = metrics.metricName(
            "failed-rebalance-total",
            CONSUMER_METRIC_GROUP_PREFIX + COORDINATOR_METRICS_SUFFIX
        );
        setupStreamsRebalanceDataWithOneSubtopologyOneSourceTopic(SUBTOPOLOGY_ID_0, TOPIC_0);
        when(metadata.fetch()).thenReturn(
            TestUtils.clusterWith(1, Map.of(TOPIC_0, 1))
        );
        joining();
        time.sleep(1);
        reconcile(makeHeartbeatResponseWithActiveTasks(SUBTOPOLOGY_ID_0, List.of(PARTITION_0)));
        final double failedRebalancesTotalBefore = (double) metrics.metric(failedRebalanceTotalMetricName).metricValue();
        assertEquals(0L, failedRebalancesTotalBefore);

        if (retriable) {
            membershipManager.onRetriableHeartbeatFailure();
        } else {
            membershipManager.onFatalHeartbeatFailure();
        }

        final double failedRebalancesTotalAfter = (double) metrics.metric(failedRebalanceTotalMetricName).metricValue();
        assertEquals(retriable ? 0L : 1L, failedRebalancesTotalAfter);
    }

    @Test
    public void testOnFencedWhenInJoining() {
        joining();

        testOnFencedWhenInJoiningOrReconcilingOrAcknowledgingOrStable();
    }

    @Test
    public void testOnFencedWhenInReconciling() {
        setupStreamsRebalanceDataWithOneSubtopologyOneSourceTopic(SUBTOPOLOGY_ID_0, TOPIC_0);
        when(metadata.fetch()).thenReturn(
            TestUtils.clusterWith(1, Map.of(TOPIC_0, 1))
        );
        joining();
        reconcile(makeHeartbeatResponseWithActiveTasks(SUBTOPOLOGY_ID_0, List.of(PARTITION_0)));

        testOnFencedWhenInJoiningOrReconcilingOrAcknowledgingOrStable();
    }

    @Test
    public void testOnFencedWhenInAcknowledging() {
        setupStreamsRebalanceDataWithOneSubtopologyOneSourceTopic(SUBTOPOLOGY_ID_0, TOPIC_0);
        when(metadata.fetch()).thenReturn(
            TestUtils.clusterWith(1, Map.of(TOPIC_0, 1))
        );
        final Set<StreamsRebalanceData.TaskId> activeTasks =
            Set.of(new StreamsRebalanceData.TaskId(SUBTOPOLOGY_ID_0, PARTITION_0));
        joining();
        reconcile(makeHeartbeatResponseWithActiveTasks(SUBTOPOLOGY_ID_0, List.of(PARTITION_0)));
        final StreamsTasksAssignedEvent onTasksAssignedCallbackExecutedSetup =
            verifyOnTasksAssignedCallbackNeededEventAddedToBackgroundEventHandler(
                activeTasks, Set.of(), Set.of(),
                Set.of(new TopicPartition(TOPIC_0, PARTITION_0)), Set.of(), Set.of(),
                0L, true
            );
        acknowledging(onTasksAssignedCallbackExecutedSetup);

        testOnFencedWhenInJoiningOrReconcilingOrAcknowledgingOrStable();
    }

    @Test
    public void testOnFencedWhenInStable() {
        setupStreamsRebalanceDataWithOneSubtopologyOneSourceTopic(SUBTOPOLOGY_ID_0, TOPIC_0);
        when(metadata.fetch()).thenReturn(
            TestUtils.clusterWith(1, Map.of(TOPIC_0, 1))
        );
        final Set<StreamsRebalanceData.TaskId> activeTasks =
            Set.of(new StreamsRebalanceData.TaskId(SUBTOPOLOGY_ID_0, PARTITION_0));
        joining();
        reconcile(makeHeartbeatResponseWithActiveTasks(SUBTOPOLOGY_ID_0, List.of(PARTITION_0)));
        final StreamsTasksAssignedEvent onTasksAssignedCallbackExecutedSetup =
            verifyOnTasksAssignedCallbackNeededEventAddedToBackgroundEventHandler(
                activeTasks, Set.of(), Set.of(),
                Set.of(new TopicPartition(TOPIC_0, PARTITION_0)), Set.of(), Set.of(),
                0L, true
            );
        acknowledging(onTasksAssignedCallbackExecutedSetup);
        stable();

        testOnFencedWhenInJoiningOrReconcilingOrAcknowledgingOrStable();
    }

    private void testOnFencedWhenInJoiningOrReconcilingOrAcknowledgingOrStable() {
        membershipManager.onFenced();

        final CompletableFuture<Void> onAllTasksLostCallbackExecuted =
            verifyOnAllTasksLostCallbackNeededEventAddedToBackgroundEventHandler();

        verifyInStateFenced(membershipManager);
        assertEquals(StreamsGroupHeartbeatRequest.JOIN_GROUP_MEMBER_EPOCH, membershipManager.memberEpoch());
        verify(subscriptionState, never()).assignFromSubscribed(Set.of());
        onAllTasksLostCallbackExecuted.complete(null);
        verify(subscriptionState).assignFromSubscribed(Set.of());
        verify(memberStateListener).onGroupAssignmentUpdated(Set.of());
        verifyInStateJoining(membershipManager);
    }

    @Test
    public void testOnFencedWhenInPrepareLeaving() {
        joining();

        final CompletableFuture<Void> onGroupLeft = prepareLeaving();
        verify(backgroundEventHandler).add(onAllTasksLostCallbackNeededEventCaptor.capture());

        membershipManager.onFenced();

        verifyInStateUnsubscribed(membershipManager);
        assertEquals(StreamsGroupHeartbeatRequest.LEAVE_GROUP_MEMBER_EPOCH, membershipManager.memberEpoch());
        assertFalse(onGroupLeft.isDone());
        verify(subscriptionState, never()).unsubscribe();

        onAllTasksLostCallbackNeededEventCaptor.getValue().future().complete(null);
        assertTrue(onGroupLeft.isDone());
        assertFalse(onGroupLeft.isCancelled());
        assertFalse(onGroupLeft.isCompletedExceptionally());
        verify(subscriptionState).unsubscribe();
        verifyInStateUnsubscribed(membershipManager);
    }

    @Test
    public void testOnFencedWhenInLeaving() {
        joining();

        testOnFencedWhenInPrepareLeavingOrLeaving(leavingAtMemberEpochZero());
    }

    private void testOnFencedWhenInPrepareLeavingOrLeaving(final CompletableFuture<Void> onGroupLeft) {
        membershipManager.onFenced();

        verifyInStateUnsubscribed(membershipManager);
        assertEquals(StreamsGroupHeartbeatRequest.LEAVE_GROUP_MEMBER_EPOCH, membershipManager.memberEpoch());
        assertTrue(onGroupLeft.isDone());
        assertFalse(onGroupLeft.isCancelled());
        assertFalse(onGroupLeft.isCompletedExceptionally());
    }

    private Set<StreamsRebalanceData.TaskId> stableWithActiveTask() {
        setupStreamsRebalanceDataWithOneSubtopologyOneSourceTopic(SUBTOPOLOGY_ID_0, TOPIC_0);
        when(metadata.fetch()).thenReturn(
            TestUtils.clusterWith(1, Map.of(TOPIC_0, 1))
        );
        final Set<StreamsRebalanceData.TaskId> activeTasks =
            Set.of(new StreamsRebalanceData.TaskId(SUBTOPOLOGY_ID_0, PARTITION_0));
        joining();
        reconcile(makeHeartbeatResponseWithActiveTasks(SUBTOPOLOGY_ID_0, List.of(PARTITION_0)));
        final StreamsTasksAssignedEvent onTasksAssignedCallbackExecutedSetup =
            verifyOnTasksAssignedCallbackNeededEventAddedToBackgroundEventHandler(
                activeTasks, Set.of(), Set.of(),
                Set.of(new TopicPartition(TOPIC_0, PARTITION_0)), Set.of(), Set.of(),
                0L, true
            );
        acknowledging(onTasksAssignedCallbackExecutedSetup);
        stable();
        return activeTasks;
    }

    @Test
    public void testFencedDuringPrepareLeavingKeepsLeavePendingUntilCallbackCompletes() {
        final Set<StreamsRebalanceData.TaskId> activeTasks = stableWithActiveTask();

        final CompletableFuture<Void> onGroupLeft = membershipManager.leaveGroup();
        verifyInStatePrepareLeaving(membershipManager);
        final CompletableFuture<Void> onTasksRevokedCallbackExecuted =
            verifyOnTasksRevokedCallbackNeededEventAddedToBackgroundEventHandler(activeTasks);

        membershipManager.onFenced();
        verifyInStateUnsubscribed(membershipManager);
        assertEquals(StreamsGroupHeartbeatRequest.LEAVE_GROUP_MEMBER_EPOCH, membershipManager.memberEpoch());
        assertFalse(onGroupLeft.isDone());
        verify(subscriptionState, never()).unsubscribe();

        onTasksRevokedCallbackExecuted.complete(null);
        assertTrue(onGroupLeft.isDone());
        assertFalse(onGroupLeft.isCancelled());
        assertFalse(onGroupLeft.isCompletedExceptionally());
        verify(subscriptionState).unsubscribe();
        verifyInStateUnsubscribed(membershipManager);
    }

    @Test
    public void testFencedDuringPrepareLeavingDoesNotClearLaterSubscriptionIfRejoinedBeforeCallbackCompletes() {
        final Set<StreamsRebalanceData.TaskId> activeTasks = stableWithActiveTask();

        membershipManager.leaveGroup();
        verifyInStatePrepareLeaving(membershipManager);
        final CompletableFuture<Void> onTasksRevokedCallbackExecuted =
            verifyOnTasksRevokedCallbackNeededEventAddedToBackgroundEventHandler(activeTasks);

        membershipManager.onFenced();
        verifyInStateUnsubscribed(membershipManager);

        // Simulate unsubscribe() timing out and the stream thread subscribing and polling again
        // before the queued revocation callback executes.
        membershipManager.onSubscriptionUpdated();
        membershipManager.onConsumerPoll();
        verifyInStateJoining(membershipManager);

        onTasksRevokedCallbackExecuted.complete(null);
        verify(subscriptionState, never()).unsubscribe();
        verifyInStateJoining(membershipManager);
    }

    @Test
    public void testHeartbeatFailureWhileWaitingForLeaveCallbackAfterFenceDoesNotCompleteLeavePrematurely() {
        final Set<StreamsRebalanceData.TaskId> activeTasks = stableWithActiveTask();

        final CompletableFuture<Void> onGroupLeft = membershipManager.leaveGroup();
        verifyInStatePrepareLeaving(membershipManager);
        final CompletableFuture<Void> onTasksRevokedCallbackExecuted =
            verifyOnTasksRevokedCallbackNeededEventAddedToBackgroundEventHandler(activeTasks);

        membershipManager.onFenced();
        verifyInStateUnsubscribed(membershipManager);

        membershipManager.onRetriableHeartbeatFailure();
        assertFalse(onGroupLeft.isDone());
        verify(subscriptionState, never()).unsubscribe();

        onTasksRevokedCallbackExecuted.complete(null);
        assertTrue(onGroupLeft.isDone());
        verify(subscriptionState).unsubscribe();
        verifyInStateUnsubscribed(membershipManager);
    }

    @Test
    public void testTransitionToFatalWhenInPrepareLeaving() {
        joining();

        final CompletableFuture<Void> onGroupLeft = prepareLeaving();
        verify(backgroundEventHandler).add(onAllTasksLostCallbackNeededEventCaptor.capture());

        membershipManager.transitionToFatal();

        verifyInStateFatal(membershipManager);
        assertFalse(onGroupLeft.isDone());
        verify(subscriptionState, never()).unsubscribe();

        onAllTasksLostCallbackNeededEventCaptor.getValue().future().complete(null);
        assertTrue(onGroupLeft.isDone());
        assertFalse(onGroupLeft.isCancelled());
        assertFalse(onGroupLeft.isCompletedExceptionally());
        verify(subscriptionState).unsubscribe();
        verifyInStateFatal(membershipManager);
        verify(memberStateListener).onMemberEpochUpdated(Optional.empty(), membershipManager.memberId());
    }

    @Test
    public void testTransitionToFatalWhenInLeaving() {
        joining();

        testTransitionToFatalWhenInPrepareLeavingOrLeaving(leavingAtMemberEpochZero());
        verify(memberStateListener, times(2)).onMemberEpochUpdated(Optional.empty(), membershipManager.memberId());
    }

    private void testTransitionToFatalWhenInPrepareLeavingOrLeaving(final CompletableFuture<Void> onGroupLeft) {
        membershipManager.transitionToFatal();

        verifyInStateFatal(membershipManager);
        assertTrue(onGroupLeft.isDone());
        assertFalse(onGroupLeft.isCancelled());
        assertFalse(onGroupLeft.isCompletedExceptionally());
    }

    @Test
    public void testTransitionToFatalWhenInJoining() {
        joining();

        testTransitionToFatalWhenInJoiningOrReconcilingOrAcknowledgingOrStable();
    }

    @Test
    public void testTransitionToFatalWhenInReconciling() {
        setupStreamsRebalanceDataWithOneSubtopologyOneSourceTopic(SUBTOPOLOGY_ID_0, TOPIC_0);
        when(metadata.fetch()).thenReturn(
            TestUtils.clusterWith(1, Map.of(TOPIC_0, 1))
        );
        final Set<StreamsRebalanceData.TaskId> activeTasksSetup = Set.of(
            new StreamsRebalanceData.TaskId(SUBTOPOLOGY_ID_0, PARTITION_0)
        );
        joining();
        reconcile(makeHeartbeatResponseWithActiveTasks(SUBTOPOLOGY_ID_0, List.of(PARTITION_0)));
        final StreamsTasksAssignedEvent onTasksAssignedCallbackExecutedSetup =
            verifyOnTasksAssignedCallbackNeededEventAddedToBackgroundEventHandler(
                activeTasksSetup, Set.of(), Set.of(),
                Set.of(new TopicPartition(TOPIC_0, PARTITION_0)), Set.of(), Set.of(),
                0L, true
            );
        acknowledging(onTasksAssignedCallbackExecutedSetup);
        stable();

        testTransitionToFatalWhenInJoiningOrReconcilingOrAcknowledgingOrStable();
    }

    @Test
    public void testTransitionToFatalWhenInAcknowledging() {
        setupStreamsRebalanceDataWithOneSubtopologyOneSourceTopic(SUBTOPOLOGY_ID_0, TOPIC_0);
        when(metadata.fetch()).thenReturn(
            TestUtils.clusterWith(1, Map.of(TOPIC_0, 1))
        );
        final Set<StreamsRebalanceData.TaskId> activeTasksSetup = Set.of(
            new StreamsRebalanceData.TaskId(SUBTOPOLOGY_ID_0, PARTITION_0)
        );
        joining();
        reconcile(makeHeartbeatResponseWithActiveTasks(SUBTOPOLOGY_ID_0, List.of(PARTITION_0)));
        final StreamsTasksAssignedEvent onTasksAssignedCallbackExecutedSetup =
            verifyOnTasksAssignedCallbackNeededEventAddedToBackgroundEventHandler(
                activeTasksSetup, Set.of(), Set.of(),
                Set.of(new TopicPartition(TOPIC_0, PARTITION_0)), Set.of(), Set.of(),
                0L, true
            );
        acknowledging(onTasksAssignedCallbackExecutedSetup);

        testTransitionToFatalWhenInJoiningOrReconcilingOrAcknowledgingOrStable();
    }

    @Test
    public void testTransitionToFatalWhenInStable() {
        setupStreamsRebalanceDataWithOneSubtopologyOneSourceTopic(SUBTOPOLOGY_ID_0, TOPIC_0);
        when(metadata.fetch()).thenReturn(
            TestUtils.clusterWith(1, Map.of(TOPIC_0, 1))
        );
        final Set<StreamsRebalanceData.TaskId> activeTasksSetup = Set.of(
            new StreamsRebalanceData.TaskId(SUBTOPOLOGY_ID_0, PARTITION_0)
        );
        joining();
        reconcile(makeHeartbeatResponseWithActiveTasks(SUBTOPOLOGY_ID_0, List.of(PARTITION_0)));
        final StreamsTasksAssignedEvent onTasksAssignedCallbackExecutedSetup =
            verifyOnTasksAssignedCallbackNeededEventAddedToBackgroundEventHandler(
                activeTasksSetup, Set.of(), Set.of(),
                Set.of(new TopicPartition(TOPIC_0, PARTITION_0)), Set.of(), Set.of(),
                0L, true
            );
        acknowledging(onTasksAssignedCallbackExecutedSetup);
        stable();

        testTransitionToFatalWhenInJoiningOrReconcilingOrAcknowledgingOrStable();
    }

    private void testTransitionToFatalWhenInJoiningOrReconcilingOrAcknowledgingOrStable() {
        membershipManager.transitionToFatal();

        final CompletableFuture<Void> onAllTasksLostCallbackExecuted =
            verifyOnAllTasksLostCallbackNeededEventAddedToBackgroundEventHandler();

        verify(subscriptionState, never()).assignFromSubscribed(Set.of());
        onAllTasksLostCallbackExecuted.complete(null);
        verify(subscriptionState).assignFromSubscribed(Set.of());
        verifyInStateFatal(membershipManager);
        verify(memberStateListener).onMemberEpochUpdated(Optional.empty(), membershipManager.memberId());
        verify(memberStateListener).onGroupAssignmentUpdated(Set.of());
    }

    @Test
    public void testTransitionToFatalWhenInUnsubscribe() {
        membershipManager.transitionToFatal();

        verifyInStateFatal(membershipManager);
        verify(memberStateListener).onMemberEpochUpdated(Optional.empty(), membershipManager.memberId());
        verify(backgroundEventHandler, never()).add(any(StreamsOnAllTasksLostCallbackNeededEvent.class));
        verify(subscriptionState, never()).assignFromSubscribed(Set.of());
    }

    @Test
    public void testOnFencedMarksPendingRevocationBeforeCallback() {
        TopicPartition ownedPartition = new TopicPartition(TOPIC_0, PARTITION_0);
        Set<TopicPartition> ownedPartitions = Collections.singleton(ownedPartition);
        when(subscriptionState.assignedPartitions()).thenReturn(ownedPartitions);
        joining();

        membershipManager.onFenced();

        // Verify markPendingRevocation is called before the callback event is enqueued
        InOrder inOrder = inOrder(subscriptionState, backgroundEventHandler);
        inOrder.verify(subscriptionState).markPendingRevocation(ownedPartitions);
        inOrder.verify(backgroundEventHandler).add(any(StreamsOnAllTasksLostCallbackNeededEvent.class));
    }

    @Test
    public void testTransitionToFatalMarksPendingRevocationBeforeCallback() {
        TopicPartition ownedPartition = new TopicPartition(TOPIC_0, PARTITION_0);
        Set<TopicPartition> ownedPartitions = Collections.singleton(ownedPartition);
        when(subscriptionState.assignedPartitions()).thenReturn(ownedPartitions);
        joining();

        membershipManager.transitionToFatal();

        // Verify markPendingRevocation is called before the callback event is enqueued
        InOrder inOrder = inOrder(subscriptionState, backgroundEventHandler);
        inOrder.verify(subscriptionState).markPendingRevocation(ownedPartitions);
        inOrder.verify(backgroundEventHandler).add(any(StreamsOnAllTasksLostCallbackNeededEvent.class));
    }

    @Test
    public void testTransitionToStaleMarksPendingRevocationBeforeCallback() {
        TopicPartition ownedPartition = new TopicPartition(TOPIC_0, PARTITION_0);
        Set<TopicPartition> ownedPartitions = Collections.singleton(ownedPartition);
        when(subscriptionState.assignedPartitions()).thenReturn(ownedPartitions);
        joining();

        // Trigger poll timer expiry to transition to LEAVING, then STALE on heartbeat generated
        membershipManager.onPollTimerExpired();
        membershipManager.onHeartbeatRequestGenerated();

        // Verify markPendingRevocation is called before the callback event is enqueued
        InOrder inOrder = inOrder(subscriptionState, backgroundEventHandler);
        inOrder.verify(subscriptionState).markPendingRevocation(ownedPartitions);
        inOrder.verify(backgroundEventHandler).add(any(StreamsOnAllTasksLostCallbackNeededEvent.class));
    }

    @Test
    public void testOnTasksAssignedCallbackCompleted() {
        final CompletableFuture<Void> future = new CompletableFuture<>();
        final StreamsOnTasksAssignedCallbackCompletedEvent event = new StreamsOnTasksAssignedCallbackCompletedEvent(
            future,
            Optional.empty()
        );

        membershipManager.onTasksAssignedCallbackCompleted(event);

        assertTrue(future.isDone());
        assertFalse(future.isCancelled());
        assertFalse(future.isCompletedExceptionally());
    }

    @Test
    public void testOnTasksAssignedCallbackCompletedWhenCallbackFails() {
        final String errorMessage = "KABOOM!";
        final CompletableFuture<Void> future = new CompletableFuture<>();
        final StreamsOnTasksAssignedCallbackCompletedEvent event = new StreamsOnTasksAssignedCallbackCompletedEvent(
            future,
            Optional.of(new KafkaException(errorMessage))
        );

        membershipManager.onTasksAssignedCallbackCompleted(event);

        assertTrue(future.isDone());
        assertFalse(future.isCancelled());
        assertTrue(future.isCompletedExceptionally());
        final ExecutionException executionException = assertThrows(ExecutionException.class, future::get);
        assertInstanceOf(KafkaException.class, executionException.getCause());
        assertEquals(errorMessage, executionException.getCause().getMessage());

        final SortedSet<StreamsRebalanceData.TaskId> activeTasksToAssign = new TreeSet<>();
        activeTasksToAssign.add(new StreamsRebalanceData.TaskId(SUBTOPOLOGY_ID_0, PARTITION_0));
        System.out.println(activeTasksToAssign.stream()
            .map(StreamsRebalanceData.TaskId::toString)
            .collect(Collectors.joining(", ")));
    }

    @Test
    public void testOnTasksRevokedCallbackCompleted() {
        final CompletableFuture<Void> future = new CompletableFuture<>();
        final StreamsOnTasksRevokedCallbackCompletedEvent event = new StreamsOnTasksRevokedCallbackCompletedEvent(
            future,
            Optional.empty()
        );

        membershipManager.onTasksRevokedCallbackCompleted(event);

        assertTrue(future.isDone());
        assertFalse(future.isCancelled());
        assertFalse(future.isCompletedExceptionally());
    }

    @Test
    public void testOnTasksRevokedCallbackCompletedWhenCallbackFails() {
        final String errorMessage = "KABOOM!";
        final CompletableFuture<Void> future = new CompletableFuture<>();
        final StreamsOnTasksRevokedCallbackCompletedEvent event = new StreamsOnTasksRevokedCallbackCompletedEvent(
            future,
            Optional.of(new KafkaException(errorMessage))
        );

        membershipManager.onTasksRevokedCallbackCompleted(event);

        assertTrue(future.isDone());
        assertFalse(future.isCancelled());
        assertTrue(future.isCompletedExceptionally());
        final ExecutionException executionException = assertThrows(ExecutionException.class, future::get);
        assertInstanceOf(KafkaException.class, executionException.getCause());
        assertEquals(errorMessage, executionException.getCause().getMessage());
    }

    @Test
    public void testOnAllTasksLostCallbackCompleted() {
        final CompletableFuture<Void> future = new CompletableFuture<>();
        final StreamsOnAllTasksLostCallbackCompletedEvent event = new StreamsOnAllTasksLostCallbackCompletedEvent(
            future,
            Optional.empty()
        );

        membershipManager.onAllTasksLostCallbackCompleted(event);

        assertTrue(future.isDone());
        assertFalse(future.isCancelled());
        assertFalse(future.isCompletedExceptionally());
    }

    @Test
    public void testOnAllTasksLostCallbackCompletedWhenCallbackFails() {
        final String errorMessage = "KABOOM!";
        final CompletableFuture<Void> future = new CompletableFuture<>();
        final StreamsOnAllTasksLostCallbackCompletedEvent event = new StreamsOnAllTasksLostCallbackCompletedEvent(
            future,
            Optional.of(new KafkaException(errorMessage))
        );

        membershipManager.onAllTasksLostCallbackCompleted(event);

        assertTrue(future.isDone());
        assertFalse(future.isCancelled());
        assertTrue(future.isCompletedExceptionally());
        final ExecutionException executionException = assertThrows(ExecutionException.class, future::get);
        assertInstanceOf(KafkaException.class, executionException.getCause());
        assertEquals(errorMessage, executionException.getCause().getMessage());
    }

    @Test
    public void testMaybeRejoinStaleMember() {
        joining();
        membershipManager.onPollTimerExpired();
        membershipManager.onHeartbeatRequestGenerated();
        final CompletableFuture<Void> onAllTasksLostCallbackExecuted =
            verifyOnAllTasksLostCallbackNeededEventAddedToBackgroundEventHandler();
        verifyInStateStale(membershipManager);

        membershipManager.maybeRejoinStaleMember();

        verifyInStateStale(membershipManager);
        onAllTasksLostCallbackExecuted.complete(null);
        verifyInStateJoining(membershipManager);
        assertEquals(StreamsGroupHeartbeatRequest.JOIN_GROUP_MEMBER_EPOCH, membershipManager.memberEpoch());
    }

    @Test
    public void testForDuplicateRegistrationOfSameStateListener() {
        final MemberStateListener listener1 = new MemberStateListener() {

            @Override
            public void onMemberEpochUpdated(Optional<Integer> memberEpoch, String memberId) {
            }
        };
        final MemberStateListener listener2 = new MemberStateListener() {

            @Override
            public void onMemberEpochUpdated(Optional<Integer> memberEpoch, String memberId) {
            }
        };

        membershipManager.registerStateListener(listener1);
        membershipManager.registerStateListener(listener2);
        final Exception exception =
            assertThrows(IllegalArgumentException.class, () -> membershipManager.registerStateListener(listener1));
        assertEquals("Listener is already registered.", exception.getMessage());
    }

    @Test
    public void testConsumerPollWhenNotJoining() {
        setupStreamsRebalanceDataWithOneSubtopologyOneSourceTopic(SUBTOPOLOGY_ID_0, TOPIC_0);
        when(metadata.fetch()).thenReturn(
            TestUtils.clusterWith(1, Map.of(TOPIC_0, 1))
        );
        joining();
        reconcile(makeHeartbeatResponseWithActiveTasks(SUBTOPOLOGY_ID_0, List.of(PARTITION_0)));
        membershipManager.onSubscriptionUpdated();

        membershipManager.onConsumerPoll();

        verifyInStateReconciling(membershipManager);
    }

    @Test
    public void testConsumerPollWhenSubscriptionNotUpdated() {
        membershipManager.onConsumerPoll();

        verifyInStateUnsubscribed(membershipManager);
    }

    @Test
    public void testIsGroupReadyWithMissingSourceTopicsStatus() {
        setupStreamsRebalanceDataWithOneSubtopologyOneSourceTopic(SUBTOPOLOGY_ID_0, TOPIC_0);
        joining();

        final List<StreamsGroupHeartbeatResponseData.Status> statuses = List.of(
            new StreamsGroupHeartbeatResponseData.Status()
                .setStatusCode(StreamsGroupHeartbeatResponse.Status.MISSING_SOURCE_TOPICS.code())
                .setStatusDetail("One or more source topics are missing.")
        );

        final StreamsGroupHeartbeatResponse response = makeHeartbeatResponse(
            List.of(),
            List.of(),
            List.of(),
            MEMBER_EPOCH,
            statuses
        );

        membershipManager.onHeartbeatSuccess(response);
        membershipManager.poll(time.milliseconds());

        final StreamsTasksAssignedEvent tasksAssignedEvent = verifyOnTasksAssignedCallbackNeededEventAddedToBackgroundEventHandler(
            Set.of(),
            Set.of(),
            Set.of(),
            Collections.emptySortedSet(),
            Set.of(),
            Set.of(),
            0L,
            false, true
        );

        completeAssignment(tasksAssignedEvent);
    }

    @Test
    public void testIsGroupReadyWithMissingInternalTopicsStatus() {
        setupStreamsRebalanceDataWithOneSubtopologyOneSourceTopic(SUBTOPOLOGY_ID_0, TOPIC_0);
        joining();

        final List<StreamsGroupHeartbeatResponseData.Status> statuses = List.of(
            new StreamsGroupHeartbeatResponseData.Status()
                .setStatusCode(StreamsGroupHeartbeatResponse.Status.MISSING_INTERNAL_TOPICS.code())
                .setStatusDetail("One or more internal topics are missing.")
        );

        final StreamsGroupHeartbeatResponse response = makeHeartbeatResponse(
            List.of(),
            List.of(),
            List.of(),
            MEMBER_EPOCH,
            statuses
        );

        membershipManager.onHeartbeatSuccess(response);
        membershipManager.poll(time.milliseconds());

        final StreamsTasksAssignedEvent tasksAssignedEvent = verifyOnTasksAssignedCallbackNeededEventAddedToBackgroundEventHandler(
            Set.of(),
            Set.of(),
            Set.of(),
            Collections.emptySortedSet(),
            Set.of(),
            Set.of(),
            0L,
            false, true
        );

        completeAssignment(tasksAssignedEvent);
    }

    @Test
    public void testIsGroupReadyWithIncorrectlyPartitionedTopicsStatus() {
        setupStreamsRebalanceDataWithOneSubtopologyOneSourceTopic(SUBTOPOLOGY_ID_0, TOPIC_0);
        joining();

        final List<StreamsGroupHeartbeatResponseData.Status> statuses = List.of(
            new StreamsGroupHeartbeatResponseData.Status()
                .setStatusCode(StreamsGroupHeartbeatResponse.Status.INCORRECTLY_PARTITIONED_TOPICS.code())
                .setStatusDetail("One or more topics expected to be copartitioned are not copartitioned.")
        );

        final StreamsGroupHeartbeatResponse response = makeHeartbeatResponse(
            List.of(),
            List.of(),
            List.of(),
            MEMBER_EPOCH,
            statuses
        );

        membershipManager.onHeartbeatSuccess(response);
        membershipManager.poll(time.milliseconds());

        final StreamsTasksAssignedEvent tasksAssignedEvent = verifyOnTasksAssignedCallbackNeededEventAddedToBackgroundEventHandler(
            Set.of(),
            Set.of(),
            Set.of(),
            Collections.emptySortedSet(),
            Set.of(),
            Set.of(),
            0L,
            false, true
        );

        completeAssignment(tasksAssignedEvent);
    }

    @Test
    public void testIsGroupReadyWithAssignmentDelayedStatus() {
        setupStreamsRebalanceDataWithOneSubtopologyOneSourceTopic(SUBTOPOLOGY_ID_0, TOPIC_0);
        joining();

        final List<StreamsGroupHeartbeatResponseData.Status> statuses = List.of(
            new StreamsGroupHeartbeatResponseData.Status()
                .setStatusCode(StreamsGroupHeartbeatResponse.Status.ASSIGNMENT_DELAYED.code())
                .setStatusDetail("Assignment delayed due to the configured initial rebalance delay.")
        );

        final StreamsGroupHeartbeatResponse response = makeHeartbeatResponse(
            List.of(),
            List.of(),
            List.of(),
            MEMBER_EPOCH,
            statuses
        );

        membershipManager.onHeartbeatSuccess(response);
        membershipManager.poll(time.milliseconds());

        final StreamsTasksAssignedEvent tasksAssignedEvent = verifyOnTasksAssignedCallbackNeededEventAddedToBackgroundEventHandler(
            Set.of(),
            Set.of(),
            Set.of(),
            Collections.emptySortedSet(),
            Set.of(),
            Set.of(),
            0L,
            false, true
        );

        completeAssignment(tasksAssignedEvent);
    }

    @Test
    public void testIsGroupReadyWithNoStatuses() {
        setupStreamsRebalanceDataWithOneSubtopologyOneSourceTopic(SUBTOPOLOGY_ID_0, TOPIC_0);
        joining();

        final StreamsGroupHeartbeatResponse response = makeHeartbeatResponse(
            List.of(),
            List.of(),
            List.of(),
            MEMBER_EPOCH,
            null
        );

        membershipManager.onHeartbeatSuccess(response);
        membershipManager.poll(time.milliseconds());

        final StreamsTasksAssignedEvent tasksAssignedEvent = verifyOnTasksAssignedCallbackNeededEventAddedToBackgroundEventHandler(
            Set.of(),
            Set.of(),
            Set.of(),
            Collections.emptySortedSet(),
            Set.of(),
            Set.of(),
            0L,
            true, true
        );

        completeAssignment(tasksAssignedEvent);
    }

    @Test
    public void testIsGroupReadyWithOtherStatuses() {
        setupStreamsRebalanceDataWithOneSubtopologyOneSourceTopic(SUBTOPOLOGY_ID_0, TOPIC_0);
        joining();

        final List<StreamsGroupHeartbeatResponseData.Status> statuses = List.of(
            new StreamsGroupHeartbeatResponseData.Status()
                .setStatusCode(StreamsGroupHeartbeatResponse.Status.STALE_TOPOLOGY.code())
                .setStatusDetail("The topology epoch supplied is inconsistent with the topology for this streams group.")
        );

        final StreamsGroupHeartbeatResponse response = makeHeartbeatResponse(
            List.of(),
            List.of(),
            List.of(),
            MEMBER_EPOCH,
            statuses
        );

        membershipManager.onHeartbeatSuccess(response);
        membershipManager.poll(time.milliseconds());

        final StreamsTasksAssignedEvent tasksAssignedEvent = verifyOnTasksAssignedCallbackNeededEventAddedToBackgroundEventHandler(
            Set.of(),
            Set.of(),
            Set.of(),
            Collections.emptySortedSet(),
            Set.of(),
            Set.of(),
            0L,
            true, true
        );

        completeAssignment(tasksAssignedEvent);
    }

    @Test
    public void testIsGroupReadyChangeWhenTasksAreNull() {
        setupStreamsRebalanceDataWithOneSubtopologyOneSourceTopic(SUBTOPOLOGY_ID_0, TOPIC_0);
        joining();

        final StreamsGroupHeartbeatResponse responseWithTasks = makeHeartbeatResponse(
            List.of(),
            List.of(),
            List.of(),
            MEMBER_EPOCH,
            null
        );

        membershipManager.onHeartbeatSuccess(responseWithTasks);
        membershipManager.poll(time.milliseconds());

        final StreamsTasksAssignedEvent tasksAssignedEvent1 = verifyOnTasksAssignedCallbackNeededEventAddedToBackgroundEventHandler(
            Set.of(),
            Set.of(),
            Set.of(),
            Collections.emptySortedSet(),
            Set.of(),
            Set.of(),
            0L,
            true, true
        );
        completeAssignment(tasksAssignedEvent1);

        final List<StreamsGroupHeartbeatResponseData.Status> statuses = List.of(
            new StreamsGroupHeartbeatResponseData.Status()
                .setStatusCode(StreamsGroupHeartbeatResponse.Status.MISSING_SOURCE_TOPICS.code())
                .setStatusDetail("Source topics are missing.")
        );

        final StreamsGroupHeartbeatResponse responseWithoutTasks = makeHeartbeatResponse(
            null,
            null,
            null,
            MEMBER_EPOCH,
            statuses
        );

        membershipManager.onHeartbeatSuccess(responseWithoutTasks);
        membershipManager.poll(time.milliseconds());

        final StreamsTasksAssignedEvent tasksAssignedEvent2 = verifyOnTasksAssignedCallbackNeededEventAddedToBackgroundEventHandler(
            Set.of(),
            Set.of(),
            Set.of(),
            Collections.emptySortedSet(),
            Set.of(),
            Set.of(),
            1L,
            false, true
        );
        completeAssignment(tasksAssignedEvent2);
    }

    @Test
    public void testAssignmentDelayedKeepsReadyGroupReady() {
        setupStreamsRebalanceDataWithOneSubtopologyOneSourceTopic(SUBTOPOLOGY_ID_0, TOPIC_0);
        when(metadata.fetch()).thenReturn(
            TestUtils.clusterWith(1, Map.of(TOPIC_0, 1))
        );
        final Set<StreamsRebalanceData.TaskId> activeTasks =
            Set.of(new StreamsRebalanceData.TaskId(SUBTOPOLOGY_ID_0, PARTITION_0));
        when(subscriptionState.assignedPartitions())
            .thenReturn(Set.of())
            .thenReturn(Set.of(new TopicPartition(TOPIC_0, PARTITION_0)));
        joining();
        reconcile(makeHeartbeatResponseWithActiveTasks(SUBTOPOLOGY_ID_0, List.of(PARTITION_0)));
        acknowledging(verifyOnTasksAssignedCallbackNeededEventAddedToBackgroundEventHandler(
            activeTasks, Set.of(), Set.of(),
            Set.of(new TopicPartition(TOPIC_0, PARTITION_0)), Set.of(), Set.of(),
            0L, true, true
        ));

        final StreamsGroupHeartbeatResponse delayedResponse = makeHeartbeatResponse(
            null,
            null,
            null,
            MEMBER_EPOCH,
            List.of(
                new StreamsGroupHeartbeatResponseData.Status()
                    .setStatusCode(StreamsGroupHeartbeatResponse.Status.ASSIGNMENT_DELAYED.code())
                    .setStatusDetail("Assignment delayed due to the configured assignment interval.")
            )
        );
        membershipManager.onHeartbeatSuccess(delayedResponse);
        membershipManager.poll(time.milliseconds());

        verify(backgroundEventHandler, times(tasksAssignedAddCount)).add(any(StreamsTasksAssignedEvent.class));
        verifyInStateAcknowledging(membershipManager);
    }

    @Test
    public void testAssignmentDelayedWithMissingTopicsMakesReadyGroupNotReady() {
        setupStreamsRebalanceDataWithOneSubtopologyOneSourceTopic(SUBTOPOLOGY_ID_0, TOPIC_0);
        when(metadata.fetch()).thenReturn(
            TestUtils.clusterWith(1, Map.of(TOPIC_0, 1))
        );
        final Set<StreamsRebalanceData.TaskId> activeTasks =
            Set.of(new StreamsRebalanceData.TaskId(SUBTOPOLOGY_ID_0, PARTITION_0));
        when(subscriptionState.assignedPartitions())
            .thenReturn(Set.of())
            .thenReturn(Set.of(new TopicPartition(TOPIC_0, PARTITION_0)));
        joining();
        reconcile(makeHeartbeatResponseWithActiveTasks(SUBTOPOLOGY_ID_0, List.of(PARTITION_0)));
        acknowledging(verifyOnTasksAssignedCallbackNeededEventAddedToBackgroundEventHandler(
            activeTasks, Set.of(), Set.of(),
            Set.of(new TopicPartition(TOPIC_0, PARTITION_0)), Set.of(), Set.of(),
            0L, true, true
        ));

        final StreamsGroupHeartbeatResponse delayedResponse = makeHeartbeatResponse(
            null,
            null,
            null,
            MEMBER_EPOCH,
            List.of(
                new StreamsGroupHeartbeatResponseData.Status()
                    .setStatusCode(StreamsGroupHeartbeatResponse.Status.ASSIGNMENT_DELAYED.code())
                    .setStatusDetail("Assignment delayed due to the configured assignment interval."),
                new StreamsGroupHeartbeatResponseData.Status()
                    .setStatusCode(StreamsGroupHeartbeatResponse.Status.MISSING_INTERNAL_TOPICS.code())
                    .setStatusDetail("One or more internal topics are missing.")
            )
        );
        membershipManager.onHeartbeatSuccess(delayedResponse);
        membershipManager.poll(time.milliseconds());

        verifyOnTasksAssignedCallbackNeededEventAddedToBackgroundEventHandler(
            activeTasks, Set.of(), Set.of(),
            Set.of(new TopicPartition(TOPIC_0, PARTITION_0)), Set.of(), Set.of(),
            1L, false, true
        );
    }

    @Test
    public void testAssignmentDelayedWhileReconcilingKeepsTargetReady() {
        setupStreamsRebalanceDataWithOneSubtopologyOneSourceTopic(SUBTOPOLOGY_ID_0, TOPIC_0);
        when(metadata.fetch()).thenReturn(
            TestUtils.clusterWith(1, Map.of(TOPIC_0, 1))
        );
        final Set<StreamsRebalanceData.TaskId> activeTasks =
            Set.of(new StreamsRebalanceData.TaskId(SUBTOPOLOGY_ID_0, PARTITION_0));
        joining();
        // The target assignment is ready, while the current assignment is not ready until the callback completes.
        reconcile(makeHeartbeatResponseWithActiveTasks(SUBTOPOLOGY_ID_0, List.of(PARTITION_0)));
        final StreamsTasksAssignedEvent tasksAssignedEvent =
            verifyOnTasksAssignedCallbackNeededEventAddedToBackgroundEventHandler(
                activeTasks, Set.of(), Set.of(),
                Set.of(new TopicPartition(TOPIC_0, PARTITION_0)), Set.of(), Set.of(),
                0L, true, true
            );

        membershipManager.onHeartbeatSuccess(makeHeartbeatResponse(null, null, null, MEMBER_EPOCH, List.of(assignmentDelayedStatus())));
        membershipManager.poll(time.milliseconds());
        acknowledging(tasksAssignedEvent);
        membershipManager.onHeartbeatRequestGenerated();
        membershipManager.poll(time.milliseconds());

        verify(backgroundEventHandler, times(tasksAssignedAddCount)).add(any(StreamsTasksAssignedEvent.class));
        verifyInStateStable(membershipManager);
    }

    @Test
    public void testAssignmentDelayedWhileReconcilingKeepsTargetNotReady() {
        setupStreamsRebalanceDataWithOneSubtopologyOneSourceTopic(SUBTOPOLOGY_ID_0, TOPIC_0);
        when(metadata.fetch()).thenReturn(
            TestUtils.clusterWith(1, Map.of(TOPIC_0, 1))
        );
        final Set<StreamsRebalanceData.TaskId> activeTasks =
            Set.of(new StreamsRebalanceData.TaskId(SUBTOPOLOGY_ID_0, PARTITION_0));
        when(subscriptionState.assignedPartitions())
            .thenReturn(Set.of())
            .thenReturn(Set.of(new TopicPartition(TOPIC_0, PARTITION_0)));
        joining();
        reconcile(makeHeartbeatResponseWithActiveTasks(SUBTOPOLOGY_ID_0, List.of(PARTITION_0)));
        acknowledging(verifyOnTasksAssignedCallbackNeededEventAddedToBackgroundEventHandler(
            activeTasks, Set.of(), Set.of(),
            Set.of(new TopicPartition(TOPIC_0, PARTITION_0)), Set.of(), Set.of(),
            0L, true, true
        ));
        // The target assignment is not ready, while the current assignment stays ready until the callback completes.
        reconcile(makeHeartbeatResponse(
            List.of(taskIds(SUBTOPOLOGY_ID_0, List.of(PARTITION_0))),
            List.of(),
            List.of(),
            MEMBER_EPOCH,
            List.of(missingInternalTopicsStatus())
        ));
        final StreamsTasksAssignedEvent tasksAssignedEvent =
            verifyOnTasksAssignedCallbackNeededEventAddedToBackgroundEventHandler(
                activeTasks, Set.of(), Set.of(),
                Set.of(new TopicPartition(TOPIC_0, PARTITION_0)), Set.of(), Set.of(),
                1L, false, true
            );

        membershipManager.onHeartbeatSuccess(makeHeartbeatResponse(null, null, null, MEMBER_EPOCH, List.of(assignmentDelayedStatus())));
        membershipManager.poll(time.milliseconds());
        acknowledging(tasksAssignedEvent);
        membershipManager.onHeartbeatRequestGenerated();
        membershipManager.poll(time.milliseconds());

        verify(backgroundEventHandler, times(tasksAssignedAddCount)).add(any(StreamsTasksAssignedEvent.class));
        verifyInStateStable(membershipManager);
    }

    @Test
    public void testAssignmentDelayedWithUnchangedAssignmentKeepsStableMemberReady() {
        setupStreamsRebalanceDataWithOneSubtopologyOneSourceTopic(SUBTOPOLOGY_ID_0, TOPIC_0);
        when(metadata.fetch()).thenReturn(
            TestUtils.clusterWith(1, Map.of(TOPIC_0, 1))
        );
        final Set<StreamsRebalanceData.TaskId> activeTasks =
            Set.of(new StreamsRebalanceData.TaskId(SUBTOPOLOGY_ID_0, PARTITION_0));
        when(subscriptionState.assignedPartitions())
            .thenReturn(Set.of())
            .thenReturn(Set.of(new TopicPartition(TOPIC_0, PARTITION_0)));
        joining();
        reconcile(makeHeartbeatResponseWithActiveTasks(SUBTOPOLOGY_ID_0, List.of(PARTITION_0)));
        acknowledging(verifyOnTasksAssignedCallbackNeededEventAddedToBackgroundEventHandler(
            activeTasks, Set.of(), Set.of(),
            Set.of(new TopicPartition(TOPIC_0, PARTITION_0)), Set.of(), Set.of(),
            0L, true, true
        ));
        membershipManager.onHeartbeatRequestGenerated();
        verifyInStateStable(membershipManager);

        membershipManager.onHeartbeatSuccess(makeHeartbeatResponse(
            List.of(taskIds(SUBTOPOLOGY_ID_0, List.of(PARTITION_0))),
            List.of(),
            List.of(),
            MEMBER_EPOCH,
            List.of(assignmentDelayedStatus())
        ));
        membershipManager.poll(time.milliseconds());

        verify(backgroundEventHandler, times(tasksAssignedAddCount)).add(any(StreamsTasksAssignedEvent.class));
        verifyInStateStable(membershipManager);
    }

    private static StreamsGroupHeartbeatResponseData.Status assignmentDelayedStatus() {
        return new StreamsGroupHeartbeatResponseData.Status()
            .setStatusCode(StreamsGroupHeartbeatResponse.Status.ASSIGNMENT_DELAYED.code())
            .setStatusDetail("Assignment delayed due to the configured assignment interval.");
    }

    private static StreamsGroupHeartbeatResponseData.Status missingInternalTopicsStatus() {
        return new StreamsGroupHeartbeatResponseData.Status()
            .setStatusCode(StreamsGroupHeartbeatResponse.Status.MISSING_INTERNAL_TOPICS.code())
            .setStatusDetail("One or more internal topics are missing.");
    }

    private void verifyThatNoTasksHaveBeenRevoked() {
        verify(backgroundEventHandler, never()).add(any(StreamsOnTasksRevokedCallbackNeededEvent.class));
        verify(subscriptionState, never()).markPendingRevocation(any());
    }

    private void verifyInStateReconcilingBeforeOnTaskRevokedCallbackExecuted(Set<TopicPartition> expectedPartitionsToRevoke,
                                                                             Set<TopicPartition> expectedAllPartitionsToAssign,
                                                                             Set<TopicPartition> expectedNewPartitionsToAssign) {
        verify(subscriptionState).markPendingRevocation(expectedPartitionsToRevoke);
        verify(subscriptionState, never()).assignFromSubscribedAwaitingCallback(expectedAllPartitionsToAssign, expectedNewPartitionsToAssign);
        verifyInStateReconciling(membershipManager);
    }

    private void verifyInStateReconcilingBeforeOnTaskAssignedCallbackExecuted(Set<TopicPartition> expectedAllPartitionsToAssign,
                                                                              Set<TopicPartition> expectedNewPartitionsToAssign) {
        // Assignment is now deferred to app thread via StreamsTasksAssignedEvent,
        // so assignFromSubscribedAwaitingCallback should NOT be called directly from background thread
        verify(subscriptionState, never()).assignFromSubscribedAwaitingCallback(expectedAllPartitionsToAssign, expectedNewPartitionsToAssign);
        verify(memberStateListener, never()).onGroupAssignmentUpdated(expectedAllPartitionsToAssign);
        verify(subscriptionState, never()).enablePartitionsAwaitingCallback(expectedNewPartitionsToAssign);
        verifyInStateReconciling(membershipManager);
    }

    private void verifyInStateAcknowledgingAfterOnTaskAssignedCallbackExecuted(Collection<TopicPartition> expectedNewPartitionsToAssign) {
        verify(subscriptionState).enablePartitionsAwaitingCallback(expectedNewPartitionsToAssign);
        verifyInStateAcknowledging(membershipManager);
    }

    private static void verifyInStateReconciling(final StreamsMembershipManager membershipManager) {
        assertEquals(MemberState.RECONCILING, membershipManager.state());
        assertFalse(membershipManager.shouldNotWaitForHeartbeatInterval());
        assertFalse(membershipManager.shouldSkipHeartbeat());
        assertFalse(membershipManager.isLeavingGroup());
    }

    private static void verifyInStateAcknowledging(final StreamsMembershipManager membershipManager) {
        assertEquals(MemberState.ACKNOWLEDGING, membershipManager.state());
        assertTrue(membershipManager.shouldNotWaitForHeartbeatInterval());
        assertFalse(membershipManager.shouldSkipHeartbeat());
        assertFalse(membershipManager.isLeavingGroup());
    }

    private static void verifyInStateLeaving(final StreamsMembershipManager membershipManager) {
        assertEquals(MemberState.LEAVING, membershipManager.state());
        assertTrue(membershipManager.shouldNotWaitForHeartbeatInterval());
        assertFalse(membershipManager.shouldSkipHeartbeat());
        assertTrue(membershipManager.isLeavingGroup());
    }

    private static void verifyInStatePrepareLeaving(final StreamsMembershipManager membershipManager) {
        assertEquals(MemberState.PREPARE_LEAVING, membershipManager.state());
        assertFalse(membershipManager.shouldNotWaitForHeartbeatInterval());
        assertFalse(membershipManager.shouldSkipHeartbeat());
        assertTrue(membershipManager.isLeavingGroup());
    }

    private static void verifyInStateUnsubscribed(final StreamsMembershipManager membershipManager) {
        assertEquals(MemberState.UNSUBSCRIBED, membershipManager.state());
        assertFalse(membershipManager.shouldNotWaitForHeartbeatInterval());
        assertTrue(membershipManager.shouldSkipHeartbeat());
        assertFalse(membershipManager.isLeavingGroup());
    }

    private static void verifyInStateJoining(final StreamsMembershipManager membershipManager) {
        assertEquals(MemberState.JOINING, membershipManager.state());
        assertTrue(membershipManager.shouldNotWaitForHeartbeatInterval());
        assertFalse(membershipManager.shouldSkipHeartbeat());
        assertFalse(membershipManager.isLeavingGroup());
    }

    private static void verifyInStateStable(final StreamsMembershipManager membershipManager) {
        assertEquals(MemberState.STABLE, membershipManager.state());
        assertFalse(membershipManager.shouldNotWaitForHeartbeatInterval());
        assertFalse(membershipManager.shouldSkipHeartbeat());
        assertFalse(membershipManager.isLeavingGroup());
    }

    private static void verifyInStateFenced(final StreamsMembershipManager membershipManager) {
        assertEquals(MemberState.FENCED, membershipManager.state());
        assertFalse(membershipManager.shouldNotWaitForHeartbeatInterval());
        assertTrue(membershipManager.shouldSkipHeartbeat());
        assertFalse(membershipManager.isLeavingGroup());
    }

    private static void verifyInStateFatal(final StreamsMembershipManager membershipManager) {
        assertEquals(MemberState.FATAL, membershipManager.state());
        assertFalse(membershipManager.shouldNotWaitForHeartbeatInterval());
        assertTrue(membershipManager.shouldSkipHeartbeat());
        assertFalse(membershipManager.isLeavingGroup());
    }

    private static void verifyInStateStale(final StreamsMembershipManager membershipManager) {
        assertEquals(MemberState.STALE, membershipManager.state());
        assertFalse(membershipManager.shouldNotWaitForHeartbeatInterval());
        assertTrue(membershipManager.shouldSkipHeartbeat());
        assertFalse(membershipManager.isLeavingGroup());
    }

    private StreamsTasksAssignedEvent verifyOnTasksAssignedCallbackNeededEventAddedToBackgroundEventHandler(final Set<StreamsRebalanceData.TaskId> activeTasks,
                                                                                                            final Set<StreamsRebalanceData.TaskId> standbyTasks,
                                                                                                            final Set<StreamsRebalanceData.TaskId> warmupTasks,
                                                                                                            final Set<TopicPartition> assignedActivePartitions,
                                                                                                            final Set<TopicPartition> assignedStandbyPartitions,
                                                                                                            final Set<TopicPartition> assignedWarmupPartitions,
                                                                                                            final long localEpoch,
                                                                                                            final boolean isAllTasksResolved) {
        return verifyOnTasksAssignedCallbackNeededEventAddedToBackgroundEventHandler(
            activeTasks, standbyTasks, warmupTasks,
            assignedActivePartitions, assignedStandbyPartitions, assignedWarmupPartitions,
            localEpoch, true, isAllTasksResolved
        );
    }

    private StreamsTasksAssignedEvent verifyOnTasksAssignedCallbackNeededEventAddedToBackgroundEventHandler(final Set<StreamsRebalanceData.TaskId> activeTasks,
                                                                                                            final Set<StreamsRebalanceData.TaskId> standbyTasks,
                                                                                                            final Set<StreamsRebalanceData.TaskId> warmupTasks,
                                                                                                            final Set<TopicPartition> assignedActivePartitions,
                                                                                                            final Set<TopicPartition> assignedStandbyPartitions,
                                                                                                            final Set<TopicPartition> assignedWarmupPartitions,
                                                                                                            final long localEpoch,
                                                                                                            final boolean isGroupReady,
                                                                                                            final boolean isAllTasksResolved) {
        verify(backgroundEventHandler, times(++tasksAssignedAddCount)).add(tasksAssignedEventCaptor.capture());
        final StreamsTasksAssignedEvent streamsTasksAssignedEvent = tasksAssignedEventCaptor.getValue();
        final StreamsRebalanceData.Assignment expectedAssignment = new StreamsRebalanceData.Assignment(
            activeTasks, standbyTasks, warmupTasks,
            assignedActivePartitions, assignedStandbyPartitions, assignedWarmupPartitions,
            localEpoch, isGroupReady, isAllTasksResolved
        );
        assertEquals(expectedAssignment, streamsTasksAssignedEvent.assignment());
        return streamsTasksAssignedEvent;
    }

    /**
     * Simulate the application thread processing the StreamsTasksAssignedEvent:
     * 1. Apply the assignment (via ApplyAssignmentEvent to background thread)
     * 2. Complete the callback future
     */
    private void completeAssignment(final StreamsTasksAssignedEvent event) {
        membershipManager.applyAssignment(event.assignedPartitions(), event.addedPartitions());
        event.future().complete(null);
    }

    private CompletableFuture<Void> verifyOnTasksRevokedCallbackNeededEventAddedToBackgroundEventHandler(final Set<StreamsRebalanceData.TaskId> activeTasksToRevoke) {
        verify(backgroundEventHandler).add(onTasksRevokedCallbackNeededEventCaptor.capture());
        final StreamsOnTasksRevokedCallbackNeededEvent onTasksRevokedCallbackNeededEvent = onTasksRevokedCallbackNeededEventCaptor.getValue();
        assertEquals(
            activeTasksToRevoke,
            onTasksRevokedCallbackNeededEvent.activeTasksToRevoke()
        );
        return onTasksRevokedCallbackNeededEvent.future();
    }

    private CompletableFuture<Void> verifyOnAllTasksLostCallbackNeededEventAddedToBackgroundEventHandler() {
        verify(backgroundEventHandler).add(onAllTasksLostCallbackNeededEventCaptor.capture());
        final StreamsOnAllTasksLostCallbackNeededEvent onAllTasksLostCallbackNeededEvent = onAllTasksLostCallbackNeededEventCaptor.getValue();
        return onAllTasksLostCallbackNeededEvent.future();
    }

    private void verifyActiveTasksNotAssigned(final Set<StreamsRebalanceData.TaskId> activeTasks,
                                              final Set<TopicPartition> activePartitions,
                                              final long localEpoch,
                                              final boolean isAllTasksResolved) {
        final StreamsRebalanceData.Assignment expectedAssignment = new StreamsRebalanceData.Assignment(
            activeTasks, Set.of(), Set.of(),
            activePartitions, Set.of(), Set.of(),
            localEpoch, true, isAllTasksResolved
        );
        verify(backgroundEventHandler, never()).add(argThat(event -> event instanceof StreamsTasksAssignedEvent
            && expectedAssignment.equals(((StreamsTasksAssignedEvent) event).assignment())));
    }

    private void verifyNoAdditionalTasksAssigned() {
        verify(backgroundEventHandler, times(tasksAssignedAddCount))
            .add(any(StreamsTasksAssignedEvent.class));
    }

    private void setupStreamsRebalanceDataWithOneSubtopologyOneSourceTopic(final String subtopologyId,
                                                                           final String topicName) {
        lenient().when(streamsRebalanceData.subtopologies()).thenReturn(
            Map.of(
                subtopologyId,
                new StreamsRebalanceData.Subtopology(
                    Set.of(topicName),
                    Set.of(),
                    Map.of(),
                    Map.of(),
                    List.of()
                )
            )
        );
    }

    private void setupStreamsReabalanceDataWithTwoSubtopologies(final String subtopologyId1,
                                                                final String topicName1,
                                                                final String subtopologyId2,
                                                                final String topicName2) {
        lenient().when(streamsRebalanceData.subtopologies()).thenReturn(
            Map.of(
                subtopologyId1,
                new StreamsRebalanceData.Subtopology(
                    Set.of(topicName1),
                    Set.of(),
                    Map.of(),
                    Map.of(),
                    List.of()
                ),
                subtopologyId2,
                new StreamsRebalanceData.Subtopology(
                    Set.of(topicName2),
                    Set.of(),
                    Map.of(),
                    Map.of(),
                    List.of()
                )
            )
        );
    }

    private static StreamsGroupHeartbeatResponseData.TaskIds taskIds(
        final String subtopologyId,
        final List<Integer> partitions
    ) {
        return new StreamsGroupHeartbeatResponseData.TaskIds()
            .setSubtopologyId(subtopologyId)
            .setPartitions(partitions);
    }

    private StreamsGroupHeartbeatResponse makeHeartbeatResponseWithActiveTasks(final String subtopologyId,
                                                                               final List<Integer> partitions) {
        return makeHeartbeatResponseWithActiveTasks(List.of(
            new StreamsGroupHeartbeatResponseData.TaskIds()
                .setSubtopologyId(subtopologyId)
                .setPartitions(partitions)
            ),
            MEMBER_EPOCH
        );
    }

    private StreamsGroupHeartbeatResponse makeHeartbeatResponseWithActiveTasks(final String subtopologyId,
                                                                               final List<Integer> partitions,
                                                                               final int memberEpoch) {
        return makeHeartbeatResponseWithActiveTasks(List.of(
            new StreamsGroupHeartbeatResponseData.TaskIds()
                .setSubtopologyId(subtopologyId)
                .setPartitions(partitions)
            ),
            memberEpoch
        );
    }

    private StreamsGroupHeartbeatResponse makeHeartbeatResponseWithStandbyTasks(final String subtopologyId,
                                                                                final List<Integer> partitions) {
        return makeHeartbeatResponse(
            List.of(),
            List.of(
                new StreamsGroupHeartbeatResponseData.TaskIds()
                    .setSubtopologyId(subtopologyId)
                    .setPartitions(partitions)
            ),
            List.of(),
            MEMBER_EPOCH
        );
    }

    private StreamsGroupHeartbeatResponse makeHeartbeatResponseWithWarmupTasks(final String subtopologyId,
                                                                               final List<Integer> partitions) {
        return makeHeartbeatResponse(
            List.of(),
            List.of(),
            List.of(
                new StreamsGroupHeartbeatResponseData.TaskIds()
                    .setSubtopologyId(subtopologyId)
                    .setPartitions(partitions)
            ),
            MEMBER_EPOCH
        );
    }

    private StreamsGroupHeartbeatResponse makeHeartbeatResponseWithActiveTasks(final String subtopologyId0,
                                                                               final List<Integer> partitions0,
                                                                               final String subtopologyId1,
                                                                               final List<Integer> partitions1) {
        return makeHeartbeatResponseWithActiveTasks(List.of(
            new StreamsGroupHeartbeatResponseData.TaskIds()
                .setSubtopologyId(subtopologyId0)
                .setPartitions(partitions0),
            new StreamsGroupHeartbeatResponseData.TaskIds()
                .setSubtopologyId(subtopologyId1)
                .setPartitions(partitions1)),
            MEMBER_EPOCH
        );
    }

    private StreamsGroupHeartbeatResponse makeHeartbeatResponseWithActiveTasks(final List<StreamsGroupHeartbeatResponseData.TaskIds> activeTasks,
                                                                               final int memberEpoch) {
        return makeHeartbeatResponse(activeTasks, List.of(), List.of(), memberEpoch);
    }

    private StreamsGroupHeartbeatResponse makeHeartbeatResponse(final List<StreamsGroupHeartbeatResponseData.TaskIds> activeTasks,
                                                                final List<StreamsGroupHeartbeatResponseData.TaskIds> standbyTasks,
                                                                final List<StreamsGroupHeartbeatResponseData.TaskIds> warmupTasks) {
        return makeHeartbeatResponse(activeTasks, standbyTasks, warmupTasks, MEMBER_EPOCH);
    }

    private StreamsGroupHeartbeatResponse makeHeartbeatResponse(final List<StreamsGroupHeartbeatResponseData.TaskIds> activeTasks,
                                                                final List<StreamsGroupHeartbeatResponseData.TaskIds> standbyTasks,
                                                                final List<StreamsGroupHeartbeatResponseData.TaskIds> warmupTasks,
                                                                final int memberEpoch) {
        return makeHeartbeatResponse(activeTasks, standbyTasks, warmupTasks, memberEpoch, null);
    }

    private StreamsGroupHeartbeatResponse makeHeartbeatResponse(final List<StreamsGroupHeartbeatResponseData.TaskIds> activeTasks,
                                                                final List<StreamsGroupHeartbeatResponseData.TaskIds> standbyTasks,
                                                                final List<StreamsGroupHeartbeatResponseData.TaskIds> warmupTasks,
                                                                final int memberEpoch,
                                                                final List<StreamsGroupHeartbeatResponseData.Status> statuses) {
        final StreamsGroupHeartbeatResponseData responseData = new StreamsGroupHeartbeatResponseData()
            .setErrorCode(Errors.NONE.code())
            .setMemberId(membershipManager.memberId())
            .setMemberEpoch(memberEpoch)
            .setActiveTasks(activeTasks)
            .setStandbyTasks(standbyTasks)
            .setWarmupTasks(warmupTasks);
        if (statuses != null) {
            responseData.setStatus(statuses);
        }
        return new StreamsGroupHeartbeatResponse(responseData);
    }

    private void joining() {
        membershipManager.onSubscriptionUpdated();
        membershipManager.onConsumerPoll();
        verifyInStateJoining(membershipManager);
    }

    private void joining(StreamsMembershipManager givenMembershipManager) {
        givenMembershipManager.onSubscriptionUpdated();
        givenMembershipManager.onConsumerPoll();
        verifyInStateJoining(givenMembershipManager);
    }

    private void reconcile(final StreamsGroupHeartbeatResponse response) {
        membershipManager.onHeartbeatSuccess(response);
        membershipManager.poll(time.milliseconds());
        verifyInStateReconciling(membershipManager);
    }

    private void acknowledging(final StreamsTasksAssignedEvent event) {
        completeAssignment(event);
        verifyInStateAcknowledging(membershipManager);
    }

    private CompletableFuture<Void> prepareLeaving() {
        final CompletableFuture<Void> onGroupLeft = membershipManager.leaveGroup();
        verifyInStatePrepareLeaving(membershipManager);
        return onGroupLeft;
    }

    private CompletableFuture<Void> leaving() {
        final CompletableFuture<Void> future = prepareLeaving();
        verify(backgroundEventHandler).add(onTasksRevokedCallbackNeededEventCaptor.capture());
        final StreamsOnTasksRevokedCallbackNeededEvent onTasksRevokedCallbackNeededEvent = onTasksRevokedCallbackNeededEventCaptor.getValue();
        onTasksRevokedCallbackNeededEvent.future().complete(null);
        verifyInStateLeaving(membershipManager);
        return future;
    }

    private CompletableFuture<Void> leavingAtMemberEpochZero() {
        final CompletableFuture<Void> future = prepareLeaving();
        verify(backgroundEventHandler).add(onAllTasksLostCallbackNeededEventCaptor.capture());
        final StreamsOnAllTasksLostCallbackNeededEvent onAllTasksLostCallbackNeededEvent = onAllTasksLostCallbackNeededEventCaptor.getValue();
        onAllTasksLostCallbackNeededEvent.future().complete(null);
        verifyInStateLeaving(membershipManager);
        return future;
    }

    private void stable() {
        membershipManager.onHeartbeatRequestGenerated();
    }

    private void fenced() {
        membershipManager.onFenced();
    }

}
