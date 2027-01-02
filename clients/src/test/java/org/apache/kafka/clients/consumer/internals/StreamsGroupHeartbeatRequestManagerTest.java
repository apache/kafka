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

import org.apache.kafka.clients.ClientResponse;
import org.apache.kafka.clients.consumer.CloseOptions;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.internals.events.BackgroundEvent;
import org.apache.kafka.clients.consumer.internals.events.BackgroundEventHandler;
import org.apache.kafka.clients.consumer.internals.events.ErrorEvent;
import org.apache.kafka.clients.consumer.internals.events.StreamsOnTasksRevokedCallbackNeededEvent;
import org.apache.kafka.clients.consumer.internals.events.StreamsTasksAssignedEvent;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.DisconnectException;
import org.apache.kafka.common.errors.GroupAuthorizationException;
import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.apache.kafka.common.errors.UnsupportedVersionException;
import org.apache.kafka.common.message.StreamsGroupHeartbeatRequestData;
import org.apache.kafka.common.message.StreamsGroupHeartbeatResponseData;
import org.apache.kafka.common.message.StreamsGroupTopologyDescriptionUpdateRequestData;
import org.apache.kafka.common.metrics.Metrics;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.requests.RequestHeader;
import org.apache.kafka.common.requests.StreamsGroupHeartbeatRequest;
import org.apache.kafka.common.requests.StreamsGroupHeartbeatResponse;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.utils.LogCaptureAppender;
import org.apache.kafka.common.utils.MockTime;
import org.apache.kafka.common.utils.Time;
import org.apache.kafka.common.utils.Timer;
import org.apache.kafka.common.utils.internals.LogContext;
import org.apache.kafka.test.TestUtils;

import org.apache.logging.log4j.Level;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.MockedConstruction;
import org.mockito.junit.jupiter.MockitoExtension;

import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.apache.kafka.common.requests.StreamsGroupHeartbeatRequest.LEAVE_GROUP_MEMBER_EPOCH;
import static org.apache.kafka.common.requests.StreamsGroupHeartbeatRequest.LEAVE_GROUP_STATIC_MEMBER_EPOCH;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class StreamsGroupHeartbeatRequestManagerTest {

    private static final LogContext LOG_CONTEXT = new LogContext("test");
    private static final long RECEIVED_HEARTBEAT_INTERVAL_MS = 1200;
    private static final int RECEIVED_TASK_OFFSET_INTERVAL_MS = 7000;
    private static final long RECEIVED_ACCEPTABLE_RECOVERY_LAG = 4242;
    private static final int DEFAULT_MAX_POLL_INTERVAL_MS = 10000;
    private static final String GROUP_ID = "group-id";
    private static final String MEMBER_ID = "member-id";
    private static final int MEMBER_EPOCH = 1;
    private static final String INSTANCE_ID = "instance-id";
    private static final UUID PROCESS_ID = UUID.randomUUID();
    private static final String RACK_ID = "datacenter-1";
    private static final StreamsRebalanceData.HostInfo ENDPOINT = new StreamsRebalanceData.HostInfo("localhost", 8080);
    private static final String SOURCE_TOPIC_1 = "sourceTopic1";
    private static final String SOURCE_TOPIC_2 = "sourceTopic2";
    private static final Set<String> SOURCE_TOPICS = Set.of(SOURCE_TOPIC_1, SOURCE_TOPIC_2);
    private static final String REPARTITION_SINK_TOPIC_1 = "repartitionSinkTopic1";
    private static final String REPARTITION_SINK_TOPIC_2 = "repartitionSinkTopic2";
    private static final String REPARTITION_SINK_TOPIC_3 = "repartitionSinkTopic3";
    private static final Set<String> REPARTITION_SINK_TOPICS = Set.of(
        REPARTITION_SINK_TOPIC_1,
        REPARTITION_SINK_TOPIC_2,
        REPARTITION_SINK_TOPIC_3
    );
    private static final String REPARTITION_SOURCE_TOPIC_1 = "repartitionSourceTopic1";
    private static final String REPARTITION_SOURCE_TOPIC_2 = "repartitionSourceTopic2";
    private static final Map<String, StreamsRebalanceData.TopicInfo> REPARTITION_SOURCE_TOPICS = Map.of(
        REPARTITION_SOURCE_TOPIC_1, new StreamsRebalanceData.TopicInfo(Optional.of(2), Optional.of((short) 1), Map.of("config3", "value3", "config1", "value1")),
        REPARTITION_SOURCE_TOPIC_2, new StreamsRebalanceData.TopicInfo(Optional.of(3), Optional.of((short) 3), Collections.emptyMap())
    );
    private static final String CHANGELOG_TOPIC_1 = "changelogTopic1";
    private static final String CHANGELOG_TOPIC_2 = "changelogTopic2";
    private static final String CHANGELOG_TOPIC_3 = "changelogTopic3";
    private static final Map<String, StreamsRebalanceData.TopicInfo> CHANGELOG_TOPICS = Map.of(
        CHANGELOG_TOPIC_1, new StreamsRebalanceData.TopicInfo(Optional.empty(), Optional.of((short) 1), Map.of()),
        CHANGELOG_TOPIC_2, new StreamsRebalanceData.TopicInfo(Optional.empty(), Optional.of((short) 2), Map.of()),
        CHANGELOG_TOPIC_3, new StreamsRebalanceData.TopicInfo(Optional.empty(), Optional.of((short) 3), Map.of("config4", "value4", "config2", "value2"))
    );
    private static final Collection<Set<String>> COPARTITION_GROUP = Set.of(
        Set.of(SOURCE_TOPIC_1, REPARTITION_SOURCE_TOPIC_2),
        Set.of(SOURCE_TOPIC_2, REPARTITION_SOURCE_TOPIC_1)
    );
    private static final String SUBTOPOLOGY_NAME_1 = "subtopology1";
    private static final StreamsRebalanceData.Subtopology SUBTOPOLOGY_1 = new StreamsRebalanceData.Subtopology(
        SOURCE_TOPICS,
        REPARTITION_SINK_TOPICS,
        REPARTITION_SOURCE_TOPICS,
        CHANGELOG_TOPICS,
        COPARTITION_GROUP
    );
    private static final String SUBTOPOLOGY_NAME_2 = "subtopology2";
    private static final String SOURCE_TOPIC_3 = "sourceTopic3";
    private static final String CHANGELOG_TOPIC_4 = "changelogTopic4";
    private static final StreamsRebalanceData.Subtopology SUBTOPOLOGY_2 = new StreamsRebalanceData.Subtopology(
        Set.of(SOURCE_TOPIC_3),
        Set.of(),
        Map.of(),
        Map.of(CHANGELOG_TOPIC_4, new StreamsRebalanceData.TopicInfo(Optional.empty(), Optional.of((short) 1), Map.of())),
        Collections.emptyList()
    );
    private static final Map<String, StreamsRebalanceData.Subtopology> SUBTOPOLOGIES =
        Map.of(
            SUBTOPOLOGY_NAME_1, SUBTOPOLOGY_1,
            SUBTOPOLOGY_NAME_2, SUBTOPOLOGY_2
        );
    private static final String CLIENT_TAG_1 = "client-tag1";
    private static final String VALUE_1 = "value1";
    private static final Map<String, String> CLIENT_TAGS = Map.of(CLIENT_TAG_1, VALUE_1);
    private static final List<StreamsGroupHeartbeatResponseData.EndpointToPartitions> ENDPOINT_TO_PARTITIONS =
        List.of(
            new StreamsGroupHeartbeatResponseData.EndpointToPartitions()
                .setUserEndpoint(new StreamsGroupHeartbeatResponseData.Endpoint().setHost("localhost").setPort(8080))
                .setActivePartitions(List.of(
                    new StreamsGroupHeartbeatResponseData.TopicPartition().setTopic("topic").setPartitions(List.of(0)))
                )
        );

    private final StreamsRebalanceData streamsRebalanceData = new StreamsRebalanceData(
        PROCESS_ID,
        Optional.of(ENDPOINT),
        Optional.of(RACK_ID),
        SUBTOPOLOGIES,
        CLIENT_TAGS,
        () -> StreamsRebalanceData.TaskOffsetSums.EMPTY
    );

    private final Time time = new MockTime();

    private final ConsumerConfig config = config();

    @Mock
    private CoordinatorRequestManager coordinatorRequestManager;

    @Mock
    private StreamsMembershipManager membershipManager;

    @Mock
    private BackgroundEventHandler backgroundEventHandler;

    private final Metrics metrics = new Metrics(time);

    private final Node coordinatorNode = new Node(1, "localhost", 9092);

    @Test
    public void testConstructWithNullCoordinatorRequestManager() {
        final Exception exception = assertThrows(NullPointerException.class, () -> new StreamsGroupHeartbeatRequestManager(
            new LogContext("test"),
            time,
            config,
            null,
            membershipManager,
            backgroundEventHandler,
            metrics,
            streamsRebalanceData
        ));
        assertEquals("Coordinator request manager cannot be null", exception.getMessage());
    }

    @Test
    public void testConstructWithNullMembershipManager() {
        final Exception exception = assertThrows(NullPointerException.class, () -> new StreamsGroupHeartbeatRequestManager(
            new LogContext("test"),
            time,
            config,
            coordinatorRequestManager,
            null,
            backgroundEventHandler,
            metrics,
            streamsRebalanceData
        ));
        assertEquals("Streams membership manager cannot be null", exception.getMessage());
    }

    @Test
    public void testConstructWithNullBackgroundEventHandler() {
        final Exception exception = assertThrows(NullPointerException.class, () -> new StreamsGroupHeartbeatRequestManager(
            new LogContext("test"),
            time,
            config,
            coordinatorRequestManager,
            membershipManager,
            null,
            metrics,
            streamsRebalanceData
        ));
        assertEquals("Background event handler cannot be null", exception.getMessage());
    }

    @Test
    public void testConstructWithNullMetrics() {
        final Exception exception = assertThrows(NullPointerException.class, () -> new StreamsGroupHeartbeatRequestManager(
            new LogContext("test"),
            time,
            config,
            coordinatorRequestManager,
            membershipManager,
            backgroundEventHandler,
            null,
            streamsRebalanceData
        ));
        assertEquals("Metrics cannot be null", exception.getMessage());
    }

    @Test
    public void testConstructWithNullStreamsRebalanceData() {
        final Exception exception = assertThrows(NullPointerException.class, () -> new StreamsGroupHeartbeatRequestManager(
            new LogContext("test"),
            time,
            config,
            coordinatorRequestManager,
            membershipManager,
            backgroundEventHandler,
            metrics,
            null
        ));
        assertEquals("Streams rebalance data cannot be null", exception.getMessage());
    }

    @Test
    public void testInitialHeartbeatIntervalUsesRequestTimeout() {
        int requestTimeoutMs = 1000;
        when(coordinatorRequestManager.coordinator()).thenReturn(Optional.of(coordinatorNode));
        when(membershipManager.state()).thenReturn(MemberState.JOINING);
        when(membershipManager.shouldNotWaitForHeartbeatInterval()).thenReturn(true);
        when(membershipManager.shouldHeartbeatNow()).thenCallRealMethod();

        ConsumerConfig testConfig =
            new ConsumerConfig(config.originals(Map.of(ConsumerConfig.REQUEST_TIMEOUT_MS_CONFIG, requestTimeoutMs)));
        StreamsGroupHeartbeatRequestManager heartbeatRequestManager = createStreamsGroupHeartbeatRequestManager(testConfig, membershipManager);

        assertEquals(0, heartbeatRequestManager.maximumTimeToWait(time.milliseconds()));
        NetworkClientDelegate.PollResult result = heartbeatRequestManager.poll(time.milliseconds());
        assertEquals(1, result.unsentRequests.size());
        assertEquals(requestTimeoutMs, result.timeUntilNextPollMs);

        // Keep the first heartbeat in flight; neither polling path should busy-spin or generate another request.
        result = heartbeatRequestManager.poll(time.milliseconds());
        assertTrue(result.unsentRequests.isEmpty());
        assertEquals(requestTimeoutMs, result.timeUntilNextPollMs);
        assertTrue(heartbeatRequestManager.maximumTimeToWait(time.milliseconds()) > 0,
            "Should wait while the first heartbeat is in flight");

        long elapsedMs = requestTimeoutMs / 2;
        time.sleep(elapsedMs);
        result = heartbeatRequestManager.poll(time.milliseconds());
        assertTrue(result.unsentRequests.isEmpty());
        assertEquals(requestTimeoutMs - elapsedMs, result.timeUntilNextPollMs);
        assertTrue(heartbeatRequestManager.maximumTimeToWait(time.milliseconds()) > 0,
            "Should wait while the first heartbeat is in flight");
    }

    @Test
    public void testNoHeartbeatIfCoordinatorUnknown() {
        try (final MockedConstruction<Timer> pollTimerMockedConstruction = mockConstruction(Timer.class)) {
            final StreamsGroupHeartbeatRequestManager heartbeatRequestManager = createStreamsGroupHeartbeatRequestManager();
            final Timer pollTimer = pollTimerMockedConstruction.constructed().get(0);
            when(coordinatorRequestManager.coordinator()).thenReturn(Optional.empty());

            final NetworkClientDelegate.PollResult result = heartbeatRequestManager.poll(time.milliseconds());

            assertEquals(0, result.unsentRequests.size());
            verify(membershipManager).onHeartbeatRequestSkipped();
            verify(pollTimer, never()).update();
        }
    }

    @Test
    public void testNoHeartbeatIfHeartbeatSkipped() {
        try (final MockedConstruction<Timer> pollTimerMockedConstruction = mockConstruction(Timer.class)) {
            final StreamsGroupHeartbeatRequestManager heartbeatRequestManager = createStreamsGroupHeartbeatRequestManager();
            final Timer pollTimer = pollTimerMockedConstruction.constructed().get(0);
            when(coordinatorRequestManager.coordinator()).thenReturn(Optional.of(coordinatorNode));
            when(membershipManager.shouldSkipHeartbeat()).thenReturn(true);

            final NetworkClientDelegate.PollResult result = heartbeatRequestManager.poll(time.milliseconds());

            assertEquals(0, result.unsentRequests.size());
            verify(membershipManager).onHeartbeatRequestSkipped();
            verify(pollTimer, never()).update();
        }
    }

    @Test
    public void testPropagateCoordinatorFatalErrorToApplicationThread() {
        final StreamsGroupHeartbeatRequestManager heartbeatRequestManager = createStreamsGroupHeartbeatRequestManager();
        when(coordinatorRequestManager.coordinator()).thenReturn(Optional.empty());
        final Throwable fatalError = new RuntimeException("KABOOM");
        when(coordinatorRequestManager.getAndClearFatalError()).thenReturn(Optional.of(fatalError));

        final NetworkClientDelegate.PollResult result = heartbeatRequestManager.poll(time.milliseconds());

        assertEquals(0, result.unsentRequests.size());
        verify(membershipManager).onHeartbeatRequestSkipped();
        verify(backgroundEventHandler).add(argThat(
            errorEvent -> errorEvent instanceof ErrorEvent && ((ErrorEvent) errorEvent).error() == fatalError));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testSendingHeartbeatIfMemberIsLeaving(final boolean requestInFlight) {
        final long heartbeatIntervalMs = 1234;
        try (
            final MockedConstruction<HeartbeatRequestState> heartbeatRequestStateMockedConstruction = mockConstruction(
                HeartbeatRequestState.class,
                (mock, context) -> {
                    when(mock.canSendRequest(time.milliseconds())).thenReturn(false);
                    when(mock.heartbeatIntervalMs()).thenReturn(heartbeatIntervalMs);
                    when(mock.requestInFlight()).thenReturn(requestInFlight);
                });
             final MockedConstruction<Timer> pollTimerMockedConstruction = mockConstruction(Timer.class)
        ) {
            final StreamsGroupHeartbeatRequestManager heartbeatRequestManager = createStreamsGroupHeartbeatRequestManager();
            final Timer pollTimer = pollTimerMockedConstruction.constructed().get(0);
            when(coordinatorRequestManager.coordinator()).thenReturn(Optional.of(coordinatorNode));
            when(membershipManager.state()).thenReturn(MemberState.LEAVING);

            final NetworkClientDelegate.PollResult result = heartbeatRequestManager.poll(time.milliseconds());

            assertEquals(1, result.unsentRequests.size());
            assertEquals(heartbeatIntervalMs, result.timeUntilNextPollMs);
            verify(pollTimer).update(time.milliseconds());
        }
    }

    @Nested
    class RemainInGroupClose {
        private StreamsMembershipManager membershipManager;
        private StreamsGroupHeartbeatRequestManager heartbeatManager;
        private ConsumerSubscriptionState subscriptions;

        @BeforeEach
        void setup() {
            subscriptions = mock(ConsumerSubscriptionState.class);
            final ConsumerMetadata metadata = mock(ConsumerMetadata.class);
            when(metadata.fetch()).thenReturn(TestUtils.clusterWith(1, Map.of(SOURCE_TOPIC_3, 1)));
            membershipManager = new StreamsMembershipManager(
                GROUP_ID, Optional.empty(), streamsRebalanceData, subscriptions,
                backgroundEventHandler, LOG_CONTEXT, time, metrics, metadata);
            membershipManager.onSubscriptionUpdated();
            membershipManager.onConsumerPoll();
            membershipManager.onHeartbeatSuccess(new StreamsGroupHeartbeatResponse(
                new StreamsGroupHeartbeatResponseData()
                    .setMemberId(membershipManager.memberId())
                    .setMemberEpoch(MEMBER_EPOCH)
                    .setActiveTasks(List.of(new StreamsGroupHeartbeatResponseData.TaskIds()
                        .setSubtopologyId(SUBTOPOLOGY_NAME_2).setPartitions(List.of(0))))
                    .setStandbyTasks(List.of())
                    .setWarmupTasks(List.of())));
            membershipManager.poll(time.milliseconds());
            final ArgumentCaptor<StreamsTasksAssignedEvent> assignedEventCaptor =
                ArgumentCaptor.forClass(StreamsTasksAssignedEvent.class);
            verify(backgroundEventHandler).add(assignedEventCaptor.capture());
            final StreamsTasksAssignedEvent assignedEvent = assignedEventCaptor.getValue();
            membershipManager.applyAssignment(assignedEvent.assignedPartitions(), assignedEvent.addedPartitions());
            streamsRebalanceData.setReconciledAssignment(assignedEvent.assignment());
            assignedEvent.future().complete(null);
            membershipManager.onHeartbeatRequestGenerated();
            assertEquals(MemberState.STABLE, membershipManager.state());

            heartbeatManager = createStreamsGroupHeartbeatRequestManager(config, membershipManager);
            when(coordinatorRequestManager.coordinator()).thenReturn(Optional.of(coordinatorNode));
        }

        @ParameterizedTest
        @ValueSource(booleans = {false, true})
        void testDynamicMemberRemainInGroupCompletesWithoutHeartbeat(final boolean pollTimerExpired) {
            if (pollTimerExpired) {
                time.sleep(DEFAULT_MAX_POLL_INTERVAL_MS + 1);
            }

            final CompletableFuture<Void> leaveFuture =
                membershipManager.leaveGroupOnClose(CloseOptions.GroupMembershipOperation.REMAIN_IN_GROUP);
            assertEquals(MemberState.LEAVING, membershipManager.state());
            assertFalse(leaveFuture.isDone());

            // Close-time cleanup must also respect the option now that isLeavingGroup() returns true.
            assertTrue(heartbeatManager.pollOnClose(time.milliseconds()).unsentRequests.isEmpty());
            assertFalse(leaveFuture.isDone());

            assertTrue(heartbeatManager.poll(time.milliseconds()).unsentRequests.isEmpty());
            assertTrue(leaveFuture.isDone());
            assertFalse(leaveFuture.isCompletedExceptionally());
            assertEquals(MemberState.UNSUBSCRIBED, membershipManager.state());
            verify(subscriptions).unsubscribe();
        }

        @Test
        void testRemainInGroupWhilePreparingToLeaveDespitePollTimeout() {
            // Closing can reuse a leave operation that is still waiting for the revocation callback.
            // For PREPARE_LEAVING.
            final CompletableFuture<Void> leaveFuture = membershipManager.leaveGroup();
            final ArgumentCaptor<StreamsOnTasksRevokedCallbackNeededEvent> revokedEventCaptor =
                ArgumentCaptor.forClass(StreamsOnTasksRevokedCallbackNeededEvent.class);
            verify(backgroundEventHandler).add(revokedEventCaptor.capture());
            assertSame(leaveFuture, membershipManager.leaveGroupOnClose(CloseOptions.GroupMembershipOperation.REMAIN_IN_GROUP));
            assertEquals(MemberState.PREPARE_LEAVING, membershipManager.state());

            // Make a regular heartbeat due after the poll timeout while revocation is pending.
            final int initialHeartbeatIntervalMs = config.getInt(ConsumerConfig.REQUEST_TIMEOUT_MS_CONFIG);
            time.sleep(Math.max(DEFAULT_MAX_POLL_INTERVAL_MS, initialHeartbeatIntervalMs) + 1L);

            final NetworkClientDelegate.PollResult result = heartbeatManager.poll(time.milliseconds());
            assertEquals(1, result.unsentRequests.size());
            final StreamsGroupHeartbeatRequest heartbeat =
                (StreamsGroupHeartbeatRequest) result.unsentRequests.get(0).requestBuilder().build();
            assertEquals(MEMBER_EPOCH, heartbeat.data().memberEpoch());
            assertEquals(MemberState.PREPARE_LEAVING, membershipManager.state());
            assertFalse(leaveFuture.isDone());

            revokedEventCaptor.getValue().future().complete(null);
            assertEquals(MemberState.LEAVING, membershipManager.state());
            assertTrue(heartbeatManager.poll(time.milliseconds()).unsentRequests.isEmpty());
            assertTrue(leaveFuture.isDone());
            assertFalse(leaveFuture.isCompletedExceptionally());
            assertEquals(MemberState.UNSUBSCRIBED, membershipManager.state());
        }
    }

    @Test
    public void testSkipLeaveHeartbeatForRemainInGroupWithDynamicMember() {
        final StreamsGroupHeartbeatRequestManager heartbeatRequestManager = createStreamsGroupHeartbeatRequestManager();
        when(coordinatorRequestManager.coordinator()).thenReturn(Optional.of(coordinatorNode));
        when(membershipManager.state()).thenReturn(MemberState.LEAVING);
        when(membershipManager.leaveGroupOperation()).thenReturn(CloseOptions.GroupMembershipOperation.REMAIN_IN_GROUP);
        when(membershipManager.groupInstanceId()).thenReturn(Optional.empty());
        when(membershipManager.shouldSkipLeaveHeartbeat()).thenCallRealMethod();

        final NetworkClientDelegate.PollResult result = heartbeatRequestManager.poll(time.milliseconds());

        assertEquals(0, result.unsentRequests.size());
        verify(membershipManager).onHeartbeatRequestSkipped();
    }

    @ParameterizedTest
    @EnumSource(value = CloseOptions.GroupMembershipOperation.class, names = {"DEFAULT", "REMAIN_IN_GROUP"})
    public void testSendLeaveHeartbeatForStaticMember(final CloseOptions.GroupMembershipOperation operation) {
        // Static members always send a leave heartbeat (with epoch -2) so the broker can hold the
        // assignment until session timeout, regardless of the close operation.
        final long heartbeatIntervalMs = 1234;
        try (
            final MockedConstruction<HeartbeatRequestState> ignored = mockConstruction(
                HeartbeatRequestState.class,
                (mock, context) -> {
                    when(mock.canSendRequest(time.milliseconds())).thenReturn(false);
                    when(mock.heartbeatIntervalMs()).thenReturn(heartbeatIntervalMs);
                    when(mock.requestInFlight()).thenReturn(false);
                })
        ) {
            final StreamsGroupHeartbeatRequestManager heartbeatRequestManager = createStreamsGroupHeartbeatRequestManager();
            when(coordinatorRequestManager.coordinator()).thenReturn(Optional.of(coordinatorNode));
            when(membershipManager.state()).thenReturn(MemberState.LEAVING);
            when(membershipManager.leaveGroupOperation()).thenReturn(operation);
            when(membershipManager.groupInstanceId()).thenReturn(Optional.of(INSTANCE_ID));
            when(membershipManager.shouldSkipLeaveHeartbeat()).thenCallRealMethod();
            when(membershipManager.memberEpoch()).thenReturn(LEAVE_GROUP_STATIC_MEMBER_EPOCH);
            when(membershipManager.groupId()).thenReturn(GROUP_ID);
            when(membershipManager.memberId()).thenReturn(MEMBER_ID);

            final NetworkClientDelegate.PollResult result = heartbeatRequestManager.poll(time.milliseconds());

            assertEquals(1, result.unsentRequests.size());
            verify(membershipManager, never()).onHeartbeatRequestSkipped();
            final StreamsGroupHeartbeatRequest req =
                (StreamsGroupHeartbeatRequest) result.unsentRequests.get(0).requestBuilder().build();
            assertEquals(LEAVE_GROUP_STATIC_MEMBER_EPOCH, req.data().memberEpoch());
            assertEquals(INSTANCE_ID, req.data().instanceId());
        }
    }

    @ParameterizedTest
    @EnumSource(value = MemberState.class, names = {"JOINING", "ACKNOWLEDGING"})
    public void testSendingHeartbeatIfMemberIsJoiningOrAcknowledging(final MemberState memberState) {
        final long heartbeatIntervalMs = 1234;
        try (
            final MockedConstruction<HeartbeatRequestState> heartbeatRequestStateMockedConstruction = mockConstruction(
                HeartbeatRequestState.class,
                (mock, context) -> {
                    when(mock.canSendRequest(time.milliseconds())).thenReturn(false);
                    when(mock.heartbeatIntervalMs()).thenReturn(heartbeatIntervalMs);
                });
             final MockedConstruction<Timer> pollTimerMockedConstruction = mockConstruction(Timer.class)
        ) {
            final StreamsGroupHeartbeatRequestManager heartbeatRequestManager = createStreamsGroupHeartbeatRequestManager();
            final Timer pollTimer = pollTimerMockedConstruction.constructed().get(0);
            when(coordinatorRequestManager.coordinator()).thenReturn(Optional.of(coordinatorNode));
            when(membershipManager.state()).thenReturn(memberState);
            when(membershipManager.shouldHeartbeatNow()).thenCallRealMethod();
            when(membershipManager.shouldNotWaitForHeartbeatInterval()).thenCallRealMethod();

            final NetworkClientDelegate.PollResult result = heartbeatRequestManager.poll(time.milliseconds());

            assertEquals(1, result.unsentRequests.size());
            assertEquals(heartbeatIntervalMs, result.timeUntilNextPollMs);
            verify(pollTimer).update(time.milliseconds());
        }
    }

    @ParameterizedTest
    @EnumSource(value = MemberState.class, names = {"JOINING", "ACKNOWLEDGING"})
    public void testNotSendingHeartbeatIfMemberIsJoiningOrAcknowledgingWhenHeartbeatInFlight(final MemberState memberState) {
        final long timeToNextHeartbeatMs = 1234;
        try (
            final MockedConstruction<HeartbeatRequestState> heartbeatRequestStateMockedConstruction = mockConstruction(
                HeartbeatRequestState.class,
                (mock, context) -> {
                    when(mock.canSendRequest(time.milliseconds())).thenReturn(false);
                    when(mock.timeToNextHeartbeatMs(time.milliseconds())).thenReturn(timeToNextHeartbeatMs);
                    when(mock.requestInFlight()).thenReturn(true);
                });
            final MockedConstruction<Timer> pollTimerMockedConstruction = mockConstruction(Timer.class)
        ) {
            final StreamsGroupHeartbeatRequestManager heartbeatRequestManager = createStreamsGroupHeartbeatRequestManager();
            final Timer pollTimer = pollTimerMockedConstruction.constructed().get(0);
            when(coordinatorRequestManager.coordinator()).thenReturn(Optional.of(coordinatorNode));
            when(membershipManager.state()).thenReturn(memberState);

            final NetworkClientDelegate.PollResult result = heartbeatRequestManager.poll(time.milliseconds());

            assertEquals(0, result.unsentRequests.size());
            assertEquals(timeToNextHeartbeatMs, result.timeUntilNextPollMs);
            verify(pollTimer).update(time.milliseconds());
        }
    }

    @Test
    public void testSendingHeartbeatIfHeartbeatCanBeSent() {
        final long heartbeatIntervalMs = 1234;
        try (
            final MockedConstruction<HeartbeatRequestState> heartbeatRequestStateMockedConstruction = mockConstruction(
                HeartbeatRequestState.class,
                (mock, context) -> {
                    when(mock.canSendRequest(time.milliseconds())).thenReturn(true);
                    when(mock.heartbeatIntervalMs()).thenReturn(heartbeatIntervalMs);

                });
            final MockedConstruction<Timer> pollTimerMockedConstruction = mockConstruction(Timer.class)
        ) {
            final StreamsGroupHeartbeatRequestManager heartbeatRequestManager = createStreamsGroupHeartbeatRequestManager();
            final Timer pollTimer = pollTimerMockedConstruction.constructed().get(0);
            when(coordinatorRequestManager.coordinator()).thenReturn(Optional.of(coordinatorNode));
            when(membershipManager.state()).thenReturn(MemberState.STABLE);

            final NetworkClientDelegate.PollResult result = heartbeatRequestManager.poll(time.milliseconds());

            assertEquals(1, result.unsentRequests.size());
            assertEquals(heartbeatIntervalMs, result.timeUntilNextPollMs);
            verify(pollTimer).update(time.milliseconds());
        }
    }

    @Test
    public void testNotSendingHeartbeatIfHeartbeatCannotBeSent() {
        final long timeToNextHeartbeatMs = 1234;
        try (
            final MockedConstruction<HeartbeatRequestState> heartbeatRequestStateMockedConstruction = mockConstruction(
                HeartbeatRequestState.class,
                (mock, context) -> {
                    when(mock.canSendRequest(time.milliseconds())).thenReturn(false);
                    when(mock.timeToNextHeartbeatMs(time.milliseconds())).thenReturn(timeToNextHeartbeatMs);
                });
            final MockedConstruction<Timer> pollTimerMockedConstruction = mockConstruction(Timer.class)
        ) {
            final StreamsGroupHeartbeatRequestManager heartbeatRequestManager = createStreamsGroupHeartbeatRequestManager();
            final Timer pollTimer = pollTimerMockedConstruction.constructed().get(0);
            when(coordinatorRequestManager.coordinator()).thenReturn(Optional.of(coordinatorNode));

            final NetworkClientDelegate.PollResult result = heartbeatRequestManager.poll(time.milliseconds());

            assertEquals(0, result.unsentRequests.size());
            assertEquals(timeToNextHeartbeatMs, result.timeUntilNextPollMs);
            verify(pollTimer).update(time.milliseconds());
        }
    }

    @Test
    public void testSendingLeaveHeartbeatIfPollTimerExpired() {
        final long heartbeatIntervalMs = 1234;
        try (
            final MockedConstruction<HeartbeatRequestState> heartbeatRequestStateMockedConstruction = mockConstruction(
                HeartbeatRequestState.class,
                (mock, context) -> when(mock.heartbeatIntervalMs()).thenReturn(heartbeatIntervalMs));
            final MockedConstruction<Timer> pollTimerMockedConstruction = mockConstruction(
                Timer.class,
                (mock, context) -> when(mock.isExpired()).thenReturn(true));
            final MockedConstruction<StreamsGroupHeartbeatRequestManager.HeartbeatState> heartbeatStateMockedConstruction = mockConstruction(
                StreamsGroupHeartbeatRequestManager.HeartbeatState.class)
        ) {
            final StreamsGroupHeartbeatRequestManager heartbeatRequestManager = createStreamsGroupHeartbeatRequestManager();
            final HeartbeatRequestState heartbeatRequestState = heartbeatRequestStateMockedConstruction.constructed().get(0);
            final StreamsGroupHeartbeatRequestManager.HeartbeatState heartbeatState = heartbeatStateMockedConstruction.constructed().get(0);
            final Timer pollTimer = pollTimerMockedConstruction.constructed().get(0);
            when(coordinatorRequestManager.coordinator()).thenReturn(Optional.of(coordinatorNode));

            final NetworkClientDelegate.PollResult result = heartbeatRequestManager.poll(time.milliseconds());

            assertEquals(1, result.unsentRequests.size());
            assertEquals(heartbeatIntervalMs, result.timeUntilNextPollMs);
            verify(pollTimer).update(time.milliseconds());
            verify(membershipManager).onPollTimerExpired();
            verify(heartbeatRequestState).reset();
            verify(heartbeatState).reset();
        }
    }

    @Test
    public void testNotSendingLeaveHeartbeatIfPollTimerExpiredAndMemberIsLeaving() {
        final long timeToNextHeartbeatMs = 1234;
        try (
            final MockedConstruction<HeartbeatRequestState> heartbeatRequestStateMockedConstruction = mockConstruction(
                HeartbeatRequestState.class,
                (mock, context) -> when(mock.timeToNextHeartbeatMs(time.milliseconds())).thenReturn(timeToNextHeartbeatMs));
            final MockedConstruction<Timer> pollTimerMockedConstruction = mockConstruction(
                Timer.class,
                (mock, context) -> when(mock.isExpired()).thenReturn(true));
            final MockedConstruction<StreamsGroupHeartbeatRequestManager.HeartbeatState> heartbeatStateMockedConstruction = mockConstruction(
                StreamsGroupHeartbeatRequestManager.HeartbeatState.class)
        ) {
            final StreamsGroupHeartbeatRequestManager heartbeatRequestManager = createStreamsGroupHeartbeatRequestManager();
            final HeartbeatRequestState heartbeatRequestState = heartbeatRequestStateMockedConstruction.constructed().get(0);
            final StreamsGroupHeartbeatRequestManager.HeartbeatState heartbeatState = heartbeatStateMockedConstruction.constructed().get(0);
            final Timer pollTimer = pollTimerMockedConstruction.constructed().get(0);
            when(coordinatorRequestManager.coordinator()).thenReturn(Optional.of(coordinatorNode));
            when(membershipManager.isLeavingGroup()).thenReturn(true);
            when(membershipManager.state()).thenReturn(MemberState.PREPARE_LEAVING);

            final NetworkClientDelegate.PollResult result = heartbeatRequestManager.poll(time.milliseconds());

            assertEquals(0, result.unsentRequests.size());
            assertEquals(timeToNextHeartbeatMs, result.timeUntilNextPollMs);
            verify(pollTimer).update(time.milliseconds());
            verify(membershipManager, never()).onPollTimerExpired();
            verify(heartbeatRequestState, never()).reset();
            verify(heartbeatState, never()).reset();
        }
    }

    @Test
    public void testSendingLeaveHeartbeatRequestWhenPollTimerExpired() {
        try (
            final MockedConstruction<HeartbeatRequestState> heartbeatRequestStateMockedConstruction = mockConstruction(
                HeartbeatRequestState.class,
                (mock, context) -> when(mock.canSendRequest(time.milliseconds())).thenReturn(true));
            final MockedConstruction<Timer> pollTimerMockedConstruction = mockConstruction(
                Timer.class,
                (mock, context) -> when(mock.isExpired()).thenReturn(true))
        ) {
            final StreamsGroupHeartbeatRequestManager heartbeatRequestManager = createStreamsGroupHeartbeatRequestManager();
            final HeartbeatRequestState heartbeatRequestState = heartbeatRequestStateMockedConstruction.constructed().get(0);
            when(coordinatorRequestManager.coordinator()).thenReturn(Optional.of(coordinatorNode));
            when(membershipManager.groupId()).thenReturn(GROUP_ID);
            when(membershipManager.memberId()).thenReturn(MEMBER_ID);
            when(membershipManager.memberEpoch()).thenReturn(LEAVE_GROUP_MEMBER_EPOCH);
            when(membershipManager.groupInstanceId()).thenReturn(Optional.of(INSTANCE_ID));

            final NetworkClientDelegate.PollResult result = heartbeatRequestManager.poll(time.milliseconds());

            assertEquals(0, result.timeUntilNextPollMs);
            assertEquals(1, result.unsentRequests.size());
            assertEquals(Optional.of(coordinatorNode), result.unsentRequests.get(0).node());
            NetworkClientDelegate.UnsentRequest networkRequest = result.unsentRequests.get(0);
            StreamsGroupHeartbeatRequest streamsRequest = (StreamsGroupHeartbeatRequest) networkRequest.requestBuilder().build();
            assertEquals(GROUP_ID, streamsRequest.data().groupId());
            assertEquals(MEMBER_ID, streamsRequest.data().memberId());
            assertEquals(LEAVE_GROUP_MEMBER_EPOCH, streamsRequest.data().memberEpoch());
            assertEquals(INSTANCE_ID, streamsRequest.data().instanceId());
            verify(heartbeatRequestState).onSendAttempt(time.milliseconds());
            verify(membershipManager).onHeartbeatRequestGenerated();
            final ClientResponse response = buildClientResponse();
            networkRequest.handler().onComplete(response);
            verify(heartbeatRequestState, never()).updateHeartbeatIntervalMs(anyLong());
            verify(heartbeatRequestState, never()).onSuccessfulAttempt(anyLong());
            verify(membershipManager, never()).onHeartbeatSuccess(any());
        }
    }

    @Test
    public void testSendingHeartbeatRequest() {
        try (
            final MockedConstruction<HeartbeatRequestState> heartbeatRequestStateMockedConstruction = mockConstruction(
                HeartbeatRequestState.class,
                (mock, context) -> when(mock.canSendRequest(time.milliseconds())).thenReturn(true))
        ) {
            final StreamsGroupHeartbeatRequestManager heartbeatRequestManager = createStreamsGroupHeartbeatRequestManager();
            final HeartbeatRequestState heartbeatRequestState = heartbeatRequestStateMockedConstruction.constructed().get(0);
            when(coordinatorRequestManager.coordinator()).thenReturn(Optional.of(coordinatorNode));
            when(membershipManager.groupId()).thenReturn(GROUP_ID);
            when(membershipManager.memberId()).thenReturn(MEMBER_ID);
            when(membershipManager.memberEpoch()).thenReturn(MEMBER_EPOCH);
            when(membershipManager.groupInstanceId()).thenReturn(Optional.of(INSTANCE_ID));

            final NetworkClientDelegate.PollResult result = heartbeatRequestManager.poll(time.milliseconds());

            assertEquals(0, result.timeUntilNextPollMs);
            assertEquals(1, result.unsentRequests.size());
            assertEquals(Optional.of(coordinatorNode), result.unsentRequests.get(0).node());
            NetworkClientDelegate.UnsentRequest networkRequest = result.unsentRequests.get(0);
            StreamsGroupHeartbeatRequest streamsRequest = (StreamsGroupHeartbeatRequest) networkRequest.requestBuilder().build();
            assertEquals(GROUP_ID, streamsRequest.data().groupId());
            assertEquals(MEMBER_ID, streamsRequest.data().memberId());
            assertEquals(MEMBER_EPOCH, streamsRequest.data().memberEpoch());
            assertEquals(INSTANCE_ID, streamsRequest.data().instanceId());
            verify(heartbeatRequestState).onSendAttempt(time.milliseconds());
            verify(membershipManager).onHeartbeatRequestGenerated();
            time.sleep(2000);
            assertEquals(
                2.0,
                metrics.metric(metrics.metricName("last-heartbeat-seconds-ago", "consumer-coordinator-metrics")).metricValue()
            );
            final ClientResponse response = buildClientResponse();
            networkRequest.handler().onComplete(response);
            verify(membershipManager).onHeartbeatSuccess((StreamsGroupHeartbeatResponse) response.responseBody());
            verify(heartbeatRequestState).updateHeartbeatIntervalMs(RECEIVED_HEARTBEAT_INTERVAL_MS);
            verify(heartbeatRequestState).onSuccessfulAttempt(networkRequest.handler().completionTimeMs());
            verify(heartbeatRequestState).resetTimer();
            final List<TopicPartition> topicPartitions = streamsRebalanceData.partitionsByHost()
                .get(new StreamsRebalanceData.HostInfo(
                    ENDPOINT_TO_PARTITIONS.get(0).userEndpoint().host(),
                    ENDPOINT_TO_PARTITIONS.get(0).userEndpoint().port())
                ).activePartitions();
            assertEquals(ENDPOINT_TO_PARTITIONS.get(0).activePartitions().get(0).topic(), topicPartitions.get(0).topic());
            assertEquals(ENDPOINT_TO_PARTITIONS.get(0).activePartitions().get(0).partitions().get(0), topicPartitions.get(0).partition());
            assertEquals(
                1.0,
                metrics.metric(metrics.metricName("heartbeat-total", "consumer-coordinator-metrics")).metricValue()
            );
        }
    }

    @Test
    public void testLogsReceivedGroupConfigWhenAnyValueChanges() {
        try (
            final MockedConstruction<HeartbeatRequestState> heartbeatRequestStateMockedConstruction = mockConstruction(
                HeartbeatRequestState.class,
                (mock, context) -> when(mock.canSendRequest(time.milliseconds())).thenReturn(true));
            final LogCaptureAppender logAppender = LogCaptureAppender.createAndRegister(StreamsGroupHeartbeatRequestManager.class)
        ) {
            logAppender.setClassLogger(StreamsGroupHeartbeatRequestManager.class, Level.INFO);
            final StreamsGroupHeartbeatRequestManager heartbeatRequestManager = createStreamsGroupHeartbeatRequestManager();
            when(coordinatorRequestManager.coordinator()).thenReturn(Optional.of(coordinatorNode));
            when(membershipManager.groupId()).thenReturn(GROUP_ID);
            when(membershipManager.memberId()).thenReturn(MEMBER_ID);
            when(membershipManager.memberEpoch()).thenReturn(MEMBER_EPOCH);
            when(membershipManager.groupInstanceId()).thenReturn(Optional.of(INSTANCE_ID));

            final int heartbeatIntervalMs = (int) RECEIVED_HEARTBEAT_INTERVAL_MS;
            final int taskOffsetIntervalMs = RECEIVED_TASK_OFFSET_INTERVAL_MS;
            final long acceptableRecoveryLag = RECEIVED_ACCEPTABLE_RECOVERY_LAG;

            // First response: all three values change from their initial unset (-1) state, so they are logged.
            completeSuccessfulHeartbeat(heartbeatRequestManager,
                buildClientResponseWithConfig(heartbeatIntervalMs, taskOffsetIntervalMs, acceptableRecoveryLag));
            assertEquals(1, countConfigLogs(logAppender), "Config should be logged on first receipt.");
            assertTrue(logAppender.getMessages().stream().anyMatch(m -> m.contains(
                    "heartbeatIntervalMs=" + heartbeatIntervalMs
                        + ", taskOffsetIntervalMs=" + taskOffsetIntervalMs
                        + ", acceptableRecoveryLag=" + acceptableRecoveryLag)),
                "The logged message should contain the received config values.");

            // Identical values: nothing changed, so it is NOT logged again.
            completeSuccessfulHeartbeat(heartbeatRequestManager,
                buildClientResponseWithConfig(heartbeatIntervalMs, taskOffsetIntervalMs, acceptableRecoveryLag));
            assertEquals(1, countConfigLogs(logAppender), "Unchanged config must not be logged again.");

            // Only heartbeatIntervalMs changes -> logged.
            completeSuccessfulHeartbeat(heartbeatRequestManager,
                buildClientResponseWithConfig(heartbeatIntervalMs + 1, taskOffsetIntervalMs, acceptableRecoveryLag));
            assertEquals(2, countConfigLogs(logAppender), "A change to heartbeatIntervalMs must be logged.");
            // Same values again -> not logged.
            completeSuccessfulHeartbeat(heartbeatRequestManager,
                buildClientResponseWithConfig(heartbeatIntervalMs + 1, taskOffsetIntervalMs, acceptableRecoveryLag));
            assertEquals(2, countConfigLogs(logAppender));

            // Only taskOffsetIntervalMs changes -> logged.
            completeSuccessfulHeartbeat(heartbeatRequestManager,
                buildClientResponseWithConfig(heartbeatIntervalMs + 1, taskOffsetIntervalMs + 1, acceptableRecoveryLag));
            assertEquals(3, countConfigLogs(logAppender), "A change to taskOffsetIntervalMs must be logged.");

            // Only acceptableRecoveryLag changes -> logged.
            completeSuccessfulHeartbeat(heartbeatRequestManager,
                buildClientResponseWithConfig(heartbeatIntervalMs + 1, taskOffsetIntervalMs + 1, acceptableRecoveryLag + 1));
            assertEquals(4, countConfigLogs(logAppender), "A change to acceptableRecoveryLag must be logged.");
        }
    }

    @Test
    public void testLogsNotProvidedWhenOlderBrokerOmitsConfig() {
        try (
            final MockedConstruction<HeartbeatRequestState> heartbeatRequestStateMockedConstruction = mockConstruction(
                HeartbeatRequestState.class,
                (mock, context) -> when(mock.canSendRequest(time.milliseconds())).thenReturn(true));
            final LogCaptureAppender logAppender = LogCaptureAppender.createAndRegister(StreamsGroupHeartbeatRequestManager.class)
        ) {
            logAppender.setClassLogger(StreamsGroupHeartbeatRequestManager.class, Level.INFO);
            final StreamsGroupHeartbeatRequestManager heartbeatRequestManager = createStreamsGroupHeartbeatRequestManager();
            when(coordinatorRequestManager.coordinator()).thenReturn(Optional.of(coordinatorNode));
            when(membershipManager.groupId()).thenReturn(GROUP_ID);
            when(membershipManager.memberId()).thenReturn(MEMBER_ID);
            when(membershipManager.memberEpoch()).thenReturn(MEMBER_EPOCH);
            when(membershipManager.groupInstanceId()).thenReturn(Optional.of(INSTANCE_ID));

            // An older broker sets only heartbeatIntervalMs; taskOffsetIntervalMs arrives as 0 and acceptableRecoveryLag
            // as -1. Those must be rendered as "not provided (older broker)" rather than the raw defaults.
            completeSuccessfulHeartbeat(heartbeatRequestManager, buildClientResponseWithConfig(5000, 0, -1L));
            assertTrue(logAppender.getMessages().stream().anyMatch(m -> m.contains(
                    "heartbeatIntervalMs=5000, "
                        + "taskOffsetIntervalMs=not provided (older broker), "
                        + "acceptableRecoveryLag=not provided (older broker)")),
                "An older broker's unset config should be logged as 'not provided (older broker)'.");
        }
    }

    @Test
    public void testDoesNotLogOrUpdateGroupConfigOnLeaveResponse() {
        try (
            final MockedConstruction<HeartbeatRequestState> heartbeatRequestStateMockedConstruction = mockConstruction(
                HeartbeatRequestState.class,
                (mock, context) -> when(mock.canSendRequest(time.milliseconds())).thenReturn(true));
            final LogCaptureAppender logAppender = LogCaptureAppender.createAndRegister(StreamsGroupHeartbeatRequestManager.class)
        ) {
            logAppender.setClassLogger(StreamsGroupHeartbeatRequestManager.class, Level.INFO);
            final StreamsGroupHeartbeatRequestManager heartbeatRequestManager = createStreamsGroupHeartbeatRequestManager();
            when(coordinatorRequestManager.coordinator()).thenReturn(Optional.of(coordinatorNode));
            when(membershipManager.groupId()).thenReturn(GROUP_ID);
            when(membershipManager.memberId()).thenReturn(MEMBER_ID);
            when(membershipManager.memberEpoch()).thenReturn(MEMBER_EPOCH);
            when(membershipManager.groupInstanceId()).thenReturn(Optional.of(INSTANCE_ID));

            // A normal response applies and logs the config once.
            completeSuccessfulHeartbeat(heartbeatRequestManager, buildClientResponse());
            assertEquals(1, countConfigLogs(logAppender));
            assertEquals(RECEIVED_HEARTBEAT_INTERVAL_MS, streamsRebalanceData.heartbeatIntervalMs());
            assertEquals(RECEIVED_TASK_OFFSET_INTERVAL_MS, streamsRebalanceData.taskOffsetIntervalMs());
            assertEquals(RECEIVED_ACCEPTABLE_RECOVERY_LAG, streamsRebalanceData.acceptableRecoveryLag());

            // A leave response (memberEpoch < 0) carries no real config; it must neither be logged again nor
            // overwrite the stored config with the response's protocol defaults.
            completeSuccessfulHeartbeat(heartbeatRequestManager, buildClientLeaveResponse());
            assertEquals(1, countConfigLogs(logAppender), "A leave response must not log group config.");
            assertEquals(RECEIVED_HEARTBEAT_INTERVAL_MS, streamsRebalanceData.heartbeatIntervalMs());
            assertEquals(RECEIVED_TASK_OFFSET_INTERVAL_MS, streamsRebalanceData.taskOffsetIntervalMs());
            assertEquals(RECEIVED_ACCEPTABLE_RECOVERY_LAG, streamsRebalanceData.acceptableRecoveryLag());
        }
    }

    private static long countConfigLogs(final LogCaptureAppender logAppender) {
        return logAppender.getMessages().stream()
            .filter(m -> m.contains("Received Streams group configuration from the group coordinator:"))
            .count();
    }

    private void completeSuccessfulHeartbeat(final StreamsGroupHeartbeatRequestManager heartbeatRequestManager,
                                             final ClientResponse response) {
        final NetworkClientDelegate.PollResult result = heartbeatRequestManager.poll(time.milliseconds());
        assertEquals(1, result.unsentRequests.size());
        result.unsentRequests.get(0).handler().onComplete(response);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testBuildingHeartbeatRequestFieldsThatAreAlwaysSent(final boolean instanceIdPresent) {
        when(membershipManager.groupId()).thenReturn(GROUP_ID);
        when(membershipManager.memberId()).thenReturn(MEMBER_ID);
        when(membershipManager.memberEpoch()).thenReturn(MEMBER_EPOCH);
        when(membershipManager.groupInstanceId()).thenReturn(instanceIdPresent ? Optional.of(INSTANCE_ID) : Optional.empty());
        final StreamsGroupHeartbeatRequestManager.HeartbeatState heartbeatState =
            new StreamsGroupHeartbeatRequestManager.HeartbeatState(
                streamsRebalanceData,
                membershipManager,
                1000,
                time
            );

        StreamsGroupHeartbeatRequestData requestData1 = heartbeatState.buildRequestData();

        assertEquals(GROUP_ID, requestData1.groupId());
        assertEquals(MEMBER_ID, requestData1.memberId());
        assertEquals(MEMBER_EPOCH, requestData1.memberEpoch());
        if (instanceIdPresent) {
            assertEquals(INSTANCE_ID, requestData1.instanceId());
        } else {
            assertNull(requestData1.instanceId());
        }

        StreamsGroupHeartbeatRequestData requestData2 = heartbeatState.buildRequestData();

        assertEquals(GROUP_ID, requestData2.groupId());
        assertEquals(MEMBER_ID, requestData2.memberId());
        assertEquals(MEMBER_EPOCH, requestData2.memberEpoch());
        if (instanceIdPresent) {
            assertEquals(INSTANCE_ID, requestData2.instanceId());
        } else {
            assertNull(requestData2.instanceId());
        }
    }

    @ParameterizedTest
    @MethodSource("provideNonJoiningStates")
    public void testBuildingHeartbeatRequestRackIdSentWhenJoining(final MemberState memberState) {
        final StreamsGroupHeartbeatRequestManager.HeartbeatState heartbeatState =
            new StreamsGroupHeartbeatRequestManager.HeartbeatState(
                streamsRebalanceData,
                membershipManager,
                1234,
                time
            );
        when(membershipManager.state()).thenReturn(MemberState.JOINING);

        StreamsGroupHeartbeatRequestData requestData1 = heartbeatState.buildRequestData();

        assertEquals(RACK_ID, requestData1.rackId());

        when(membershipManager.state()).thenReturn(memberState);

        StreamsGroupHeartbeatRequestData nonJoiningRequestData = heartbeatState.buildRequestData();

        assertNull(nonJoiningRequestData.rackId());
    }

    @ParameterizedTest
    @MethodSource("provideNonJoiningStates")
    public void testBuildingHeartbeatRequestClientTagSentWhenJoining(final MemberState memberState) {
        final StreamsGroupHeartbeatRequestManager.HeartbeatState heartbeatState =
            new StreamsGroupHeartbeatRequestManager.HeartbeatState(
                streamsRebalanceData,
                membershipManager,
                1234,
                time
            );
        when(membershipManager.state()).thenReturn(MemberState.JOINING);

        StreamsGroupHeartbeatRequestData requestData1 = heartbeatState.buildRequestData();

        assertEquals(CLIENT_TAGS.entrySet().stream()
            .map(entry -> {
                StreamsGroupHeartbeatRequestData.KeyValue kv = new StreamsGroupHeartbeatRequestData.KeyValue();
                kv.setKey(entry.getKey());
                kv.setValue(entry.getValue());
                return kv;
            }).collect(Collectors.toList()), requestData1.clientTags());

        when(membershipManager.state()).thenReturn(memberState);

        StreamsGroupHeartbeatRequestData nonJoiningRequestData = heartbeatState.buildRequestData();

        assertNull(nonJoiningRequestData.clientTags());
    }

    @ParameterizedTest
    @MethodSource("provideNonJoiningStates")
    public void testBuildingHeartbeatRequestTopologySentWhenJoining(final MemberState memberState) {
        final StreamsGroupHeartbeatRequestManager.HeartbeatState heartbeatState =
            new StreamsGroupHeartbeatRequestManager.HeartbeatState(
                streamsRebalanceData,
                membershipManager,
                1000,
                time
            );
        when(membershipManager.state()).thenReturn(MemberState.JOINING);

        StreamsGroupHeartbeatRequestData requestData1 = heartbeatState.buildRequestData();

        assertEquals(streamsRebalanceData.topologyEpoch(), requestData1.topology().epoch());
        final List<StreamsGroupHeartbeatRequestData.Subtopology> subtopologies = requestData1.topology().subtopologies();
        assertEquals(2, subtopologies.size());
        final StreamsGroupHeartbeatRequestData.Subtopology subtopology1 = subtopologies.get(0);
        assertEquals(SUBTOPOLOGY_NAME_1, subtopology1.subtopologyId());
        assertEquals(List.of(SOURCE_TOPIC_1, SOURCE_TOPIC_2), subtopology1.sourceTopics());
        assertEquals(List.of(REPARTITION_SINK_TOPIC_1, REPARTITION_SINK_TOPIC_2, REPARTITION_SINK_TOPIC_3), subtopology1.repartitionSinkTopics());
        assertEquals(REPARTITION_SOURCE_TOPICS.size(), subtopology1.repartitionSourceTopics().size());
        subtopology1.repartitionSourceTopics().forEach(topicInfo -> {
            final StreamsRebalanceData.TopicInfo repartitionTopic = REPARTITION_SOURCE_TOPICS.get(topicInfo.name());
            assertEquals(repartitionTopic.numPartitions().get(), topicInfo.partitions());
            assertEquals(repartitionTopic.replicationFactor().get(), topicInfo.replicationFactor());
            assertEquals(repartitionTopic.topicConfigs().size(), topicInfo.topicConfigs().size());
            assertTrue(isSorted(topicInfo.topicConfigs(), Comparator.comparing(StreamsGroupHeartbeatRequestData.KeyValue::key)));
        });
        assertEquals(CHANGELOG_TOPICS.size(), subtopology1.stateChangelogTopics().size());
        subtopology1.stateChangelogTopics().forEach(topicInfo -> {
            assertTrue(CHANGELOG_TOPICS.containsKey(topicInfo.name()));
            assertEquals(0, topicInfo.partitions());
            final StreamsRebalanceData.TopicInfo changelogTopic = CHANGELOG_TOPICS.get(topicInfo.name());
            assertEquals(changelogTopic.replicationFactor().get(), topicInfo.replicationFactor());
            assertEquals(changelogTopic.topicConfigs().size(), topicInfo.topicConfigs().size());
            assertTrue(isSorted(topicInfo.topicConfigs(), Comparator.comparing(StreamsGroupHeartbeatRequestData.KeyValue::key)));
        });
        assertEquals(2, subtopology1.copartitionGroups().size());
        final StreamsGroupHeartbeatRequestData.CopartitionGroup expectedCopartitionGroupData1 =
            new StreamsGroupHeartbeatRequestData.CopartitionGroup()
                .setRepartitionSourceTopics(Collections.singletonList((short) 0))
                .setSourceTopics(Collections.singletonList((short) 1));
        final StreamsGroupHeartbeatRequestData.CopartitionGroup expectedCopartitionGroupData2 =
            new StreamsGroupHeartbeatRequestData.CopartitionGroup()
                .setRepartitionSourceTopics(Collections.singletonList((short) 1))
                .setSourceTopics(Collections.singletonList((short) 0));
        assertTrue(subtopology1.copartitionGroups().contains(expectedCopartitionGroupData1));
        assertTrue(subtopology1.copartitionGroups().contains(expectedCopartitionGroupData2));
        final StreamsGroupHeartbeatRequestData.Subtopology subtopology2 = subtopologies.get(1);
        assertEquals(SUBTOPOLOGY_NAME_2, subtopology2.subtopologyId());
        assertEquals(List.of(SOURCE_TOPIC_3), subtopology2.sourceTopics());
        assertEquals(Collections.emptyList(), subtopology2.repartitionSinkTopics());
        assertEquals(Collections.emptyList(), subtopology2.repartitionSourceTopics());
        assertEquals(1, subtopology2.stateChangelogTopics().size());
        assertEquals(CHANGELOG_TOPIC_4, subtopology2.stateChangelogTopics().get(0).name());
        assertEquals(0, subtopology2.stateChangelogTopics().get(0).partitions());
        assertEquals(1, subtopology2.stateChangelogTopics().get(0).replicationFactor());
        assertEquals(0, subtopology2.stateChangelogTopics().get(0).topicConfigs().size());

        when(membershipManager.state()).thenReturn(memberState);

        StreamsGroupHeartbeatRequestData nonJoiningRequestData = heartbeatState.buildRequestData();
        assertNull(nonJoiningRequestData.topology());
    }

    @Test
    public void testHotWarmupTaskDisabledWhenAcceptableRecoveryLagIsNegative() {
        // A v0 broker (or a yet-unreachable coordinator) leaves acceptableRecoveryLag at its
        // -1 default. In that case `hasHotWarmupTask` must always return `false`
        //
        // Note: for v0 broker case, we would actually never expect to get warmup task assigned,
        // so the test code below does not fully mimic reality, but rather test a corner case
        // which should never hit in reality
        final StreamsRebalanceData.TaskId warmupTaskId = new StreamsRebalanceData.TaskId(SUBTOPOLOGY_NAME_1, 0);
        final Map<StreamsRebalanceData.TaskId, Long> warmupOffsets = Map.of(
            new StreamsRebalanceData.TaskId(SUBTOPOLOGY_NAME_1, 0), 42L
        );
        final StreamsRebalanceData rebalanceData = new StreamsRebalanceData(
            PROCESS_ID,
            Optional.of(ENDPOINT),
            Optional.of(RACK_ID),
            SUBTOPOLOGIES,
            CLIENT_TAGS,
            () -> new StreamsRebalanceData.TaskOffsetSums(warmupOffsets, Map.of())
        );
        rebalanceData.setReconciledAssignment(new StreamsRebalanceData.Assignment(
            Set.of(),
            Set.of(),
            Set.of(warmupTaskId), // this is technically incorrect, but ensures that `acceptable.recovery.lag == -1` is tested correctly
            Set.of(),
            Set.of(),
            Set.of(new TopicPartition(SOURCE_TOPIC_1, warmupTaskId.partitionId())),
            1L,
            true,
            true
        ));
        rebalanceData.setTaskOffsetIntervalMs(1000);
        rebalanceData.setAcceptableRecoveryLag(-1L);

        final StreamsGroupHeartbeatRequestManager.HeartbeatState heartbeatState =
            new StreamsGroupHeartbeatRequestManager.HeartbeatState(
                rebalanceData,
                membershipManager,
                1234,
                time
            );
        when(membershipManager.state()).thenReturn(MemberState.STABLE);

        // first HB always sends the offset
        final StreamsGroupHeartbeatRequestData first = heartbeatState.buildRequestData();
        assertEquals(42L, first.taskOffsets().get(0).offset());

        // Second STABLE build:
        //  - assignmentChanged is false
        //  - task.offset.interval.ms did not pass, as we did not advance time
        // the only remaining candidate trigger is hasHotWarmupTask — and with acceptableRecoveryLag == -1 it must return false.
        // The result is that no TaskOffsets field is set on the request.
        final StreamsGroupHeartbeatRequestData second = heartbeatState.buildRequestData();
        assertNull(second.taskOffsets());
    }

    @Test
    public void testHotWarmupTaskTriggersSendWhenLagAtOrBelowThreshold() {
        // A v1+ broker provides a positive acceptableRecoveryLag. When a warmup's lag
        // (endOffset - offset) is at or below the threshold, hasHotWarmupTask triggers
        // an early send (before the task-offset interval elapses) so the broker can promote
        // the warmup promptly. The send still happens only when the offset actually changed.
        final StreamsRebalanceData.TaskId warmupTaskId = new StreamsRebalanceData.TaskId(SUBTOPOLOGY_NAME_1, 0);
        final AtomicReference<Map<StreamsRebalanceData.TaskId, Long>> offsets =
            new AtomicReference<>(Map.of(warmupTaskId, 900L)); // lag = 1000 - 900 = 100 → hot
        final StreamsRebalanceData rebalanceData = new StreamsRebalanceData(
            PROCESS_ID,
            Optional.of(ENDPOINT),
            Optional.of(RACK_ID),
            SUBTOPOLOGIES,
            CLIENT_TAGS,
            () -> new StreamsRebalanceData.TaskOffsetSums(offsets.get(), Map.of(warmupTaskId, 1000L))
        );
        rebalanceData.setReconciledAssignment(new StreamsRebalanceData.Assignment(
            Set.of(),
            Set.of(),
            Set.of(warmupTaskId),
            Set.of(),
            Set.of(),
            Set.of(new TopicPartition(SOURCE_TOPIC_1, warmupTaskId.partitionId())),
            1L,
            true,
            true
        ));
        rebalanceData.setTaskOffsetIntervalMs(1000);
        rebalanceData.setAcceptableRecoveryLag(100L);

        final StreamsGroupHeartbeatRequestManager.HeartbeatState heartbeatState =
            new StreamsGroupHeartbeatRequestManager.HeartbeatState(
                rebalanceData,
                membershipManager,
                1234,
                time
            );
        when(membershipManager.state()).thenReturn(MemberState.STABLE);

        // first HB always sends the offset
        final StreamsGroupHeartbeatRequestData first = heartbeatState.buildRequestData();
        assertEquals(900L, first.taskOffsets().get(0).offset());

        // Second STABLE build without advancing time and with an unchanged offset:
        //  - assignmentChanged is false, the interval did not pass, the warmup is still hot
        // but since the offset did not change since the last heartbeat, nothing is resent.
        final StreamsGroupHeartbeatRequestData second = heartbeatState.buildRequestData();
        assertNull(second.taskOffsets());

        // The warmup makes progress (still hot). The hot-warmup trigger lets us report the new
        // offset promptly, before the task-offset interval elapses.
        offsets.set(Map.of(warmupTaskId, 950L)); // lag = 1000 - 950 = 50 → still hot
        final StreamsGroupHeartbeatRequestData third = heartbeatState.buildRequestData();
        assertEquals(950L, third.taskOffsets().get(0).offset());
    }

    @Test
    public void testHotWarmupTaskDisabledWhenLagAboveThreshold() {
        // Warmup whose lag exceeds acceptableRecoveryLag must NOT trigger an early send.
        final StreamsRebalanceData.TaskId warmupTaskId = new StreamsRebalanceData.TaskId(SUBTOPOLOGY_NAME_1, 0);
        final StreamsRebalanceData rebalanceData = newRebalanceDataWithWarmup(
            warmupTaskId,
            500L,  // offset
            1000L, // endOffset → lag = 500
            100L   // acceptableRecoveryLag (lag 500 > 100)
        );

        final StreamsGroupHeartbeatRequestManager.HeartbeatState heartbeatState =
            new StreamsGroupHeartbeatRequestManager.HeartbeatState(
                rebalanceData,
                membershipManager,
                1234,
                time
            );
        when(membershipManager.state()).thenReturn(MemberState.STABLE);

        // first HB always sends the offset
        final StreamsGroupHeartbeatRequestData first = heartbeatState.buildRequestData();
        assertEquals(500L, first.taskOffsets().get(0).offset());

        // high lag -- don't send
        final StreamsGroupHeartbeatRequestData second = heartbeatState.buildRequestData();
        assertNull(second.taskOffsets());
    }

    @Test
    public void testTaskOffsetsForAllWarmupsAreReportedWhenAtLeastOneIsHot() {
        // Two warmup tasks: the first is hot (lag below threshold), the second is cold
        // (lag above threshold). hasAtLeastOneHotWarmupTask returns true because the first
        // is hot — and the resulting heartbeat must carry the taskOffsets for BOTH warmups,
        // not just the hot one. The broker needs the complete picture to drive its own
        // lag-based promotion logic across the whole assignment.
        final StreamsRebalanceData.TaskId hotWarmup = new StreamsRebalanceData.TaskId(SUBTOPOLOGY_NAME_1, 0);
        final StreamsRebalanceData.TaskId coldWarmup = new StreamsRebalanceData.TaskId(SUBTOPOLOGY_NAME_2, 0);

        final AtomicReference<Map<StreamsRebalanceData.TaskId, Long>> offsets = new AtomicReference<>(Map.of(
            hotWarmup, 900L,   // lag = 1000 - 900 = 100 → hot
            coldWarmup, 500L   // lag = 1000 - 500 = 500 → cold
        ));
        final Map<StreamsRebalanceData.TaskId, Long> endOffsets = Map.of(
            hotWarmup, 1000L,
            coldWarmup, 1000L
        );
        final StreamsRebalanceData rebalanceData = new StreamsRebalanceData(
            PROCESS_ID,
            Optional.of(ENDPOINT),
            Optional.of(RACK_ID),
            SUBTOPOLOGIES,
            CLIENT_TAGS,
            () -> new StreamsRebalanceData.TaskOffsetSums(offsets.get(), endOffsets)
        );
        rebalanceData.setReconciledAssignment(new StreamsRebalanceData.Assignment(
            Set.of(),
            Set.of(),
            Set.of(hotWarmup, coldWarmup),
            Set.of(),
            Set.of(),
            Set.of(new TopicPartition(SOURCE_TOPIC_1, hotWarmup.partitionId()), new TopicPartition(SOURCE_TOPIC_3, coldWarmup.partitionId())),
            1L,
            true,
            true
        ));
        rebalanceData.setTaskOffsetIntervalMs(1000);
        rebalanceData.setAcceptableRecoveryLag(100L);

        final StreamsGroupHeartbeatRequestManager.HeartbeatState heartbeatState =
            new StreamsGroupHeartbeatRequestManager.HeartbeatState(
                rebalanceData,
                membershipManager,
                1234,
                time
            );
        when(membershipManager.state()).thenReturn(MemberState.STABLE);

        // First HB: assignment-changed trigger always sends offsets for both warmups.
        final StreamsGroupHeartbeatRequestData first = heartbeatState.buildRequestData();
        assertNotNull(first.taskOffsets());
        assertEquals(2, first.taskOffsets().size());

        // The hot warmup makes progress (the offset map changes). Without advancing time:
        // assignmentChanged=false, taskOffsetIntervalPassed=false, but the hot warmup makes
        // hasAtLeastOneHotWarmupTask return true, triggering the send. Because the map changed,
        // the offsets for BOTH warmups must appear (the broker needs the complete picture).
        offsets.set(Map.of(
            hotWarmup, 950L,   // lag = 1000 - 950 = 50 → still hot
            coldWarmup, 500L
        ));
        final StreamsGroupHeartbeatRequestData second = heartbeatState.buildRequestData();
        assertNotNull(second.taskOffsets());
        assertEquals(2, second.taskOffsets().size());

        final Map<StreamsRebalanceData.TaskId, Long> reportedOffsets = second.taskOffsets().stream()
            .collect(Collectors.toMap(
                t -> new StreamsRebalanceData.TaskId(t.subtopologyId(), t.partition()),
                StreamsGroupHeartbeatRequestData.TaskOffset::offset
            ));
        assertEquals(950L, reportedOffsets.get(hotWarmup));
        assertEquals(500L, reportedOffsets.get(coldWarmup));
    }

    @Test
    public void testTaskOffsetsReportedForStandbyAndWarmupTasks() {
        // Per KIP-1071, a member reports cumulative changelog offsets for all of its tasks with local state.
        // Running active tasks are intentionally excluded (trivially caught up), but standby and warm-up tasks
        // both carry local state, so a single heartbeat must report offsets for BOTH, not just the warm-up.
        final StreamsRebalanceData.TaskId standbyTask = new StreamsRebalanceData.TaskId(SUBTOPOLOGY_NAME_1, 0);
        final StreamsRebalanceData.TaskId warmupTask = new StreamsRebalanceData.TaskId(SUBTOPOLOGY_NAME_2, 0);

        final Map<StreamsRebalanceData.TaskId, Long> offsets = Map.of(
            standbyTask, 300L,
            warmupTask, 950L
        );
        final Map<StreamsRebalanceData.TaskId, Long> endOffsets = Map.of(
            standbyTask, 400L,
            warmupTask, 1000L
        );
        final StreamsRebalanceData rebalanceData = new StreamsRebalanceData(
            PROCESS_ID,
            Optional.of(ENDPOINT),
            Optional.of(RACK_ID),
            SUBTOPOLOGIES,
            CLIENT_TAGS,
            () -> new StreamsRebalanceData.TaskOffsetSums(offsets, endOffsets)
        );
        rebalanceData.setReconciledAssignment(new StreamsRebalanceData.Assignment(
            Set.of(),
            Set.of(standbyTask),
            Set.of(warmupTask),
            Set.of(),
            Set.of(new TopicPartition(SOURCE_TOPIC_1, standbyTask.partitionId())),
            Set.of(new TopicPartition(SOURCE_TOPIC_3, warmupTask.partitionId())),
            1L,
            true,
            true
        ));
        rebalanceData.setTaskOffsetIntervalMs(1000);
        rebalanceData.setAcceptableRecoveryLag(100L);

        final StreamsGroupHeartbeatRequestManager.HeartbeatState heartbeatState =
            new StreamsGroupHeartbeatRequestManager.HeartbeatState(
                rebalanceData,
                membershipManager,
                1234,
                time
            );
        when(membershipManager.state()).thenReturn(MemberState.STABLE);

        // First STABLE heartbeat: the assignment-changed trigger reports offsets for all reported tasks.
        final StreamsGroupHeartbeatRequestData request = heartbeatState.buildRequestData();

        final Map<StreamsRebalanceData.TaskId, Long> reportedOffsets = request.taskOffsets().stream()
            .collect(Collectors.toMap(
                t -> new StreamsRebalanceData.TaskId(t.subtopologyId(), t.partition()),
                StreamsGroupHeartbeatRequestData.TaskOffset::offset
            ));
        assertEquals(300L, reportedOffsets.get(standbyTask));
        assertEquals(950L, reportedOffsets.get(warmupTask));

        final Map<StreamsRebalanceData.TaskId, Long> reportedEndOffsets = request.taskEndOffsets().stream()
            .collect(Collectors.toMap(
                t -> new StreamsRebalanceData.TaskId(t.subtopologyId(), t.partition()),
                StreamsGroupHeartbeatRequestData.TaskOffset::offset
            ));
        assertEquals(400L, reportedEndOffsets.get(standbyTask));
        assertEquals(1000L, reportedEndOffsets.get(warmupTask));
    }

    @ParameterizedTest
    @EnumSource(value = MemberState.class, names = {"JOINING", "STABLE"})
    public void testTaskOffsetsAndTaskEndOffsetsAreReportedFromOneSnapshot(final MemberState memberState) {
        final StreamsRebalanceData.TaskId warmupTask = new StreamsRebalanceData.TaskId(SUBTOPOLOGY_NAME_1, 0);
        // The member publishes a snapshot while restoring the warm-up task and a newer one right after it.
        final StreamsRebalanceData.TaskOffsetSums snapshot =
            new StreamsRebalanceData.TaskOffsetSums(Map.of(warmupTask, 500L), Map.of(warmupTask, 1000L));
        final StreamsRebalanceData.TaskOffsetSums newerSnapshot =
            new StreamsRebalanceData.TaskOffsetSums(Map.of(warmupTask, 600L), Map.of(warmupTask, 2000L));
        final AtomicReference<StreamsRebalanceData.TaskOffsetSums> published = new AtomicReference<>(snapshot);
        final StreamsRebalanceData rebalanceData = new StreamsRebalanceData(
            PROCESS_ID,
            Optional.of(ENDPOINT),
            Optional.of(RACK_ID),
            SUBTOPOLOGIES,
            CLIENT_TAGS,
            () -> published.getAndSet(newerSnapshot)
        );
        rebalanceData.setReconciledAssignment(new StreamsRebalanceData.Assignment(
            Set.of(),
            Set.of(),
            Set.of(warmupTask),
            Set.of(),
            Set.of(),
            Set.of(new TopicPartition(SOURCE_TOPIC_1, warmupTask.partitionId())),
            1L,
            true,
            true
        ));
        rebalanceData.setTaskOffsetIntervalMs(1000);
        rebalanceData.setAcceptableRecoveryLag(100L);

        final StreamsGroupHeartbeatRequestManager.HeartbeatState heartbeatState =
            new StreamsGroupHeartbeatRequestManager.HeartbeatState(
                rebalanceData,
                membershipManager,
                1234,
                time
            );
        when(membershipManager.state()).thenReturn(memberState);

        final StreamsGroupHeartbeatRequestData request = heartbeatState.buildRequestData();

        final StreamsRebalanceData.TaskOffsetSums reported = new StreamsRebalanceData.TaskOffsetSums(
            request.taskOffsets().stream().collect(Collectors.toMap(
                t -> new StreamsRebalanceData.TaskId(t.subtopologyId(), t.partition()),
                StreamsGroupHeartbeatRequestData.TaskOffset::offset
            )),
            request.taskEndOffsets().stream().collect(Collectors.toMap(
                t -> new StreamsRebalanceData.TaskId(t.subtopologyId(), t.partition()),
                StreamsGroupHeartbeatRequestData.TaskOffset::offset
            ))
        );
        assertEquals(snapshot, reported, "the heartbeat must report the task offsets and the task end-offsets of one snapshot");
    }

    @Test
    public void testHotWarmupTaskDisabledWhenEndOffsetMissing() {
        // Without an end-offset entry for the warmup task, lag cannot be computed.
        // hasHotWarmupTask must return false (safe fallback) — the broker will still
        // receive whatever partial information arrives via the normal interval-driven path.
        final StreamsRebalanceData.TaskId warmupTaskId = new StreamsRebalanceData.TaskId(SUBTOPOLOGY_NAME_1, 0);
        final Map<StreamsRebalanceData.TaskId, Long> offsets = Map.of(
            new StreamsRebalanceData.TaskId(SUBTOPOLOGY_NAME_1, 0), 900L
        );
        final StreamsRebalanceData rebalanceData = new StreamsRebalanceData(
            PROCESS_ID,
            Optional.of(ENDPOINT),
            Optional.of(RACK_ID),
            SUBTOPOLOGIES,
            CLIENT_TAGS,
            () -> new StreamsRebalanceData.TaskOffsetSums(
                offsets,
                Map.of() // no end-offsets
            )
        );
        rebalanceData.setReconciledAssignment(new StreamsRebalanceData.Assignment(
            Set.of(),
            Set.of(),
            Set.of(warmupTaskId),
            Set.of(),
            Set.of(),
            Set.of(new TopicPartition(SOURCE_TOPIC_1, warmupTaskId.partitionId())),
            1L,
            true,
            true
        ));
        rebalanceData.setTaskOffsetIntervalMs(1000);
        rebalanceData.setAcceptableRecoveryLag(100L);

        final StreamsGroupHeartbeatRequestManager.HeartbeatState heartbeatState =
            new StreamsGroupHeartbeatRequestManager.HeartbeatState(
                rebalanceData,
                membershipManager,
                1234,
                time
            );
        when(membershipManager.state()).thenReturn(MemberState.STABLE);

        // first HB always sends the offset
        final StreamsGroupHeartbeatRequestData first = heartbeatState.buildRequestData();
        assertEquals(900L, first.taskOffsets().get(0).offset());

        final StreamsGroupHeartbeatRequestData second = heartbeatState.buildRequestData();
        assertNull(second.taskOffsets());
    }

    @Test
    public void testHotWarmupTaskDisabledWhenOffsetMissing() {
        // Symmetric to the end-offset-missing case: if the warmup has an end-offset entry but
        // its offset entry is absent from `taskOffsetSum`, lag cannot be computed.
        final StreamsRebalanceData.TaskId warmupTaskId = new StreamsRebalanceData.TaskId(SUBTOPOLOGY_NAME_1, 0);
        final Map<StreamsRebalanceData.TaskId, Long> endOffsets = Map.of(
            new StreamsRebalanceData.TaskId(SUBTOPOLOGY_NAME_1, 0), 1000L
        );
        final StreamsRebalanceData rebalanceData = new StreamsRebalanceData(
            PROCESS_ID,
            Optional.of(ENDPOINT),
            Optional.of(RACK_ID),
            SUBTOPOLOGIES,
            CLIENT_TAGS,
            () -> new StreamsRebalanceData.TaskOffsetSums(
                Map.of(), // no offsets
                endOffsets
            )
        );
        rebalanceData.setReconciledAssignment(new StreamsRebalanceData.Assignment(
            Set.of(),
            Set.of(),
            Set.of(warmupTaskId),
            Set.of(),
            Set.of(),
            Set.of(new TopicPartition(SOURCE_TOPIC_1, warmupTaskId.partitionId())),
            1L,
            true,
            true
        ));
        rebalanceData.setTaskOffsetIntervalMs(1000);
        rebalanceData.setAcceptableRecoveryLag(100L);

        final StreamsGroupHeartbeatRequestManager.HeartbeatState heartbeatState =
            new StreamsGroupHeartbeatRequestManager.HeartbeatState(
                rebalanceData,
                membershipManager,
                1234,
                time
            );
        when(membershipManager.state()).thenReturn(MemberState.STABLE);

        // first HB always sends the offset
        final StreamsGroupHeartbeatRequestData first = heartbeatState.buildRequestData();
        assertNotNull(first.taskOffsets());

        final StreamsGroupHeartbeatRequestData second = heartbeatState.buildRequestData();
        assertNull(second.taskOffsets());
    }

    @Test
    public void testHotWarmupTaskDisabledWhenOffsetOrEndOffsetOverflowed() {
        // Either side may be pinned to Long.MAX_VALUE on overflow during cross-store summing
        // (see StreamsPartitionAssignor.computeEndOffsetSumsByTask). The arithmetic
        // endOffset - offset would otherwise produce a misleading result, so the predicate
        // must conservatively return false.
        final StreamsRebalanceData.TaskId warmupTaskId = new StreamsRebalanceData.TaskId(SUBTOPOLOGY_NAME_1, 0);

        // offset = MAX_VALUE → not hot.
        StreamsRebalanceData rebalanceData = newRebalanceDataWithWarmup(warmupTaskId, Long.MAX_VALUE, 1000L, 100L);
        StreamsGroupHeartbeatRequestManager.HeartbeatState heartbeatState =
            new StreamsGroupHeartbeatRequestManager.HeartbeatState(rebalanceData, membershipManager, 1234, time);
        when(membershipManager.state()).thenReturn(MemberState.STABLE);
        assertNotNull(heartbeatState.buildRequestData().taskOffsets()); // first call: assignmentChanged trigger
        assertNull(heartbeatState.buildRequestData().taskOffsets());    // second: hasAtLeastOneHotWarmupTask must bail

        // endOffset = MAX_VALUE → not hot.
        rebalanceData = newRebalanceDataWithWarmup(warmupTaskId, 900L, Long.MAX_VALUE, 100L);
        heartbeatState = new StreamsGroupHeartbeatRequestManager.HeartbeatState(rebalanceData, membershipManager, 1234, time);
        assertNotNull(heartbeatState.buildRequestData().taskOffsets());
        assertNull(heartbeatState.buildRequestData().taskOffsets());
    }

    @Test
    public void testActiveTaskFinishedRestoringTriggersSend() {
        // A client reports the offsets of an active task only while restoring it. Once the restore finishes, the task
        // drops out of the offsets, and the next heartbeat reports that before the task-offset interval elapses, so the
        // broker stops taking the owner to be restoring the task.
        final StreamsRebalanceData.TaskId activeTaskId = new StreamsRebalanceData.TaskId(SUBTOPOLOGY_NAME_1, 0);
        final AtomicReference<Map<StreamsRebalanceData.TaskId, Long>> offsets =
            new AtomicReference<>(Map.of(activeTaskId, 500L));
        final AtomicReference<Map<StreamsRebalanceData.TaskId, Long>> endOffsets =
            new AtomicReference<>(Map.of(activeTaskId, 1000L));
        final StreamsRebalanceData rebalanceData = new StreamsRebalanceData(
            PROCESS_ID,
            Optional.of(ENDPOINT),
            Optional.of(RACK_ID),
            SUBTOPOLOGIES,
            CLIENT_TAGS,
            () -> new StreamsRebalanceData.TaskOffsetSums(offsets.get(), endOffsets.get())
        );
        rebalanceData.setReconciledAssignment(new StreamsRebalanceData.Assignment(
            Set.of(activeTaskId),
            Set.of(),
            Set.of(),
            Set.of(
                new TopicPartition(SOURCE_TOPIC_1, activeTaskId.partitionId()),
                new TopicPartition(SOURCE_TOPIC_2, activeTaskId.partitionId()),
                new TopicPartition(REPARTITION_SOURCE_TOPIC_1, activeTaskId.partitionId()),
                new TopicPartition(REPARTITION_SOURCE_TOPIC_2, activeTaskId.partitionId())
            ),
            Set.of(),
            Set.of(),
            1L,
            true,
            true
        ));
        rebalanceData.setTaskOffsetIntervalMs(1000);

        final StreamsGroupHeartbeatRequestManager.HeartbeatState heartbeatState =
            new StreamsGroupHeartbeatRequestManager.HeartbeatState(rebalanceData, membershipManager, 1234, time);
        when(membershipManager.state()).thenReturn(MemberState.STABLE);

        final StreamsGroupHeartbeatRequestData first = heartbeatState.buildRequestData();
        assertEquals(500L, first.taskOffsets().get(0).offset());

        // Still restoring, and the interval did not pass: nothing is sent.
        offsets.set(Map.of(activeTaskId, 600L));
        assertNull(heartbeatState.buildRequestData().taskOffsets());

        // The restore finished, so the task is no longer in the offsets, and that is sent without advancing time.
        offsets.set(Map.of());
        endOffsets.set(Map.of());
        final StreamsGroupHeartbeatRequestData third = heartbeatState.buildRequestData();
        assertEquals(List.of(), third.taskOffsets());
        assertEquals(List.of(), third.taskEndOffsets());

        // Reported once: the task is no longer in the last sent offsets either.
        assertNull(heartbeatState.buildRequestData().taskOffsets());
    }

    @Test
    public void testActiveTaskStartedRestoringTriggersSend() {
        // An active task can restore again under the same assignment, as after a TaskCorruptedException. Its offsets
        // reappear, and the next heartbeat reports that before the task-offset interval elapses, so the broker stops
        // taking the owner to be processing the task.
        final StreamsRebalanceData.TaskId activeTaskId = new StreamsRebalanceData.TaskId(SUBTOPOLOGY_NAME_1, 0);
        final AtomicReference<Map<StreamsRebalanceData.TaskId, Long>> offsets = new AtomicReference<>(Map.of());
        final AtomicReference<Map<StreamsRebalanceData.TaskId, Long>> endOffsets = new AtomicReference<>(Map.of());
        final StreamsRebalanceData rebalanceData = new StreamsRebalanceData(
            PROCESS_ID,
            Optional.of(ENDPOINT),
            Optional.of(RACK_ID),
            SUBTOPOLOGIES,
            CLIENT_TAGS,
            () -> new StreamsRebalanceData.TaskOffsetSums(offsets.get(), endOffsets.get())
        );
        rebalanceData.setReconciledAssignment(new StreamsRebalanceData.Assignment(
            Set.of(activeTaskId),
            Set.of(),
            Set.of(),
            Set.of(
                new TopicPartition(SOURCE_TOPIC_1, activeTaskId.partitionId()),
                new TopicPartition(SOURCE_TOPIC_2, activeTaskId.partitionId()),
                new TopicPartition(REPARTITION_SOURCE_TOPIC_1, activeTaskId.partitionId()),
                new TopicPartition(REPARTITION_SOURCE_TOPIC_2, activeTaskId.partitionId())
            ),
            Set.of(),
            Set.of(),
            1L,
            true,
            true
        ));
        rebalanceData.setTaskOffsetIntervalMs(1000);
        rebalanceData.setAcceptableRecoveryLag(100L);

        final StreamsGroupHeartbeatRequestManager.HeartbeatState heartbeatState =
            new StreamsGroupHeartbeatRequestManager.HeartbeatState(rebalanceData, membershipManager, 1234, time);
        when(membershipManager.state()).thenReturn(MemberState.STABLE);

        assertEquals(List.of(), heartbeatState.buildRequestData().taskOffsets());

        // The task restores again, and that is sent without advancing time. The lag is above the threshold, so the
        // send is not triggered by the task being hot.
        offsets.set(Map.of(activeTaskId, 500L));
        endOffsets.set(Map.of(activeTaskId, 1000L));
        final StreamsGroupHeartbeatRequestData second = heartbeatState.buildRequestData();
        assertEquals(500L, second.taskOffsets().get(0).offset());
        assertEquals(1000L, second.taskEndOffsets().get(0).offset());

        // Reported once: the task is in the last sent offsets too, so progress waits for the interval.
        offsets.set(Map.of(activeTaskId, 600L));
        assertNull(heartbeatState.buildRequestData().taskOffsets());
    }

    @Test
    public void testHotRestoringActiveTaskTriggersSend() {
        // An active task restoring with a lag at or below the threshold has its progress reported before the
        // task-offset interval elapses, so the broker learns early that the owner is close to running the task.
        final StreamsRebalanceData.TaskId activeTaskId = new StreamsRebalanceData.TaskId(SUBTOPOLOGY_NAME_1, 0);
        final AtomicReference<Map<StreamsRebalanceData.TaskId, Long>> offsets =
            new AtomicReference<>(Map.of(activeTaskId, 800L)); // lag = 1000 - 800 = 200 → not hot
        final StreamsGroupHeartbeatRequestManager.HeartbeatState heartbeatState =
            newHeartbeatStateWithActiveTask(activeTaskId, offsets, Map.of(activeTaskId, 1000L), 100L);

        assertEquals(800L, heartbeatState.buildRequestData().taskOffsets().get(0).offset());

        // Progress above the threshold is not reported before the interval elapses.
        offsets.set(Map.of(activeTaskId, 850L)); // lag = 150 → not hot
        assertNull(heartbeatState.buildRequestData().taskOffsets());

        // Once within the threshold, it is.
        offsets.set(Map.of(activeTaskId, 950L)); // lag = 50 → hot
        assertEquals(950L, heartbeatState.buildRequestData().taskOffsets().get(0).offset());

        // While hot, unchanged offsets are still not resent.
        assertNull(heartbeatState.buildRequestData().taskOffsets());
    }

    @Test
    public void testActiveTaskNotInLastSentOffsetsDoesNotTriggerSend() {
        // An active task that was never reported as restoring (it was processing all along) gives the broker nothing
        // stale to correct, so it must not trigger a send when another task's offsets change.
        final StreamsRebalanceData.TaskId activeTaskId = new StreamsRebalanceData.TaskId(SUBTOPOLOGY_NAME_1, 0);
        final StreamsRebalanceData.TaskId standbyTaskId = new StreamsRebalanceData.TaskId(SUBTOPOLOGY_NAME_1, 1);
        final AtomicReference<Map<StreamsRebalanceData.TaskId, Long>> offsets =
            new AtomicReference<>(Map.of(standbyTaskId, 500L));
        final StreamsRebalanceData rebalanceData = new StreamsRebalanceData(
            PROCESS_ID,
            Optional.of(ENDPOINT),
            Optional.of(RACK_ID),
            SUBTOPOLOGIES,
            CLIENT_TAGS,
            () -> new StreamsRebalanceData.TaskOffsetSums(offsets.get(), Map.of(standbyTaskId, 1000L))
        );
        rebalanceData.setReconciledAssignment(new StreamsRebalanceData.Assignment(
            Set.of(activeTaskId),
            Set.of(standbyTaskId),
            Set.of(),
            Set.of(
                new TopicPartition(SOURCE_TOPIC_1, activeTaskId.partitionId()),
                new TopicPartition(SOURCE_TOPIC_2, activeTaskId.partitionId()),
                new TopicPartition(REPARTITION_SOURCE_TOPIC_1, activeTaskId.partitionId()),
                new TopicPartition(REPARTITION_SOURCE_TOPIC_2, activeTaskId.partitionId())
            ),
            Set.of(new TopicPartition(SOURCE_TOPIC_1, standbyTaskId.partitionId())),
            Set.of(),
            1L,
            true,
            true
        ));
        rebalanceData.setTaskOffsetIntervalMs(1000);

        final StreamsGroupHeartbeatRequestManager.HeartbeatState heartbeatState =
            new StreamsGroupHeartbeatRequestManager.HeartbeatState(rebalanceData, membershipManager, 1234, time);
        when(membershipManager.state()).thenReturn(MemberState.STABLE);

        assertNotNull(heartbeatState.buildRequestData().taskOffsets());

        offsets.set(Map.of(standbyTaskId, 600L));
        assertNull(heartbeatState.buildRequestData().taskOffsets());
    }

    @Test
    public void testTaskOffsetsNotResentWhenUnchangedAcrossInterval() {
        // The periodic task-offset interval trigger fires, but when neither the offsets nor the
        // end-offsets changed since the last heartbeat, both fields are left null ("unchanged").
        final StreamsRebalanceData.TaskId task = new StreamsRebalanceData.TaskId(SUBTOPOLOGY_NAME_1, 0);
        final StreamsRebalanceData rebalanceData = newRebalanceDataWithStandbyOffsets(
            task,
            new AtomicReference<>(Map.of(task, 100L)),
            new AtomicReference<>(Map.of(task, 200L))
        );

        final StreamsGroupHeartbeatRequestManager.HeartbeatState heartbeatState =
            new StreamsGroupHeartbeatRequestManager.HeartbeatState(rebalanceData, membershipManager, 1234, time);
        when(membershipManager.state()).thenReturn(MemberState.STABLE);

        // First STABLE build: the assignment-changed trigger sends both fields.
        final StreamsGroupHeartbeatRequestData first = heartbeatState.buildRequestData();
        assertNotNull(first.taskOffsets());
        assertNotNull(first.taskEndOffsets());

        // Advance past the interval. The interval trigger fires, but the values are unchanged.
        time.sleep(1000);
        final StreamsGroupHeartbeatRequestData second = heartbeatState.buildRequestData();
        assertNull(second.taskOffsets());
        assertNull(second.taskEndOffsets());
    }

    @Test
    public void testTaskOffsetsResentWhenChangedAcrossInterval() {
        final StreamsRebalanceData.TaskId task = new StreamsRebalanceData.TaskId(SUBTOPOLOGY_NAME_1, 0);
        final AtomicReference<Map<StreamsRebalanceData.TaskId, Long>> offsets =
            new AtomicReference<>(Map.of(task, 100L));
        final StreamsRebalanceData rebalanceData = newRebalanceDataWithStandbyOffsets(
            task,
            offsets,
            new AtomicReference<>(Map.of(task, 200L))
        );

        final StreamsGroupHeartbeatRequestManager.HeartbeatState heartbeatState =
            new StreamsGroupHeartbeatRequestManager.HeartbeatState(rebalanceData, membershipManager, 1234, time);
        when(membershipManager.state()).thenReturn(MemberState.STABLE);

        assertEquals(100L, heartbeatState.buildRequestData().taskOffsets().get(0).offset());

        // The offset advanced; the next interval-triggered heartbeat resends it.
        offsets.set(Map.of(task, 150L));
        time.sleep(1000);
        assertEquals(150L, heartbeatState.buildRequestData().taskOffsets().get(0).offset());
    }

    @Test
    public void testTaskOffsetIntervalNotAdvancedWhenNothingSent() {
        // Entering the offset-send block via a non-interval trigger (here an assignment change)
        // while the offsets are unchanged must NOT advance the task-offset-interval timer, because
        // nothing was actually sent. If it did, the next interval-triggered resend of *changed*
        // offsets would be withheld until a full interval after the spurious bump instead of a full
        // interval after the last actual send.
        final StreamsRebalanceData.TaskId task = new StreamsRebalanceData.TaskId(SUBTOPOLOGY_NAME_1, 0);
        final AtomicReference<Map<StreamsRebalanceData.TaskId, Long>> offsets =
            new AtomicReference<>(Map.of(task, 100L));
        final StreamsRebalanceData rebalanceData = newRebalanceDataWithStandbyOffsets(
            task,
            offsets,
            new AtomicReference<>(Map.of(task, 200L))
        );

        final StreamsGroupHeartbeatRequestManager.HeartbeatState heartbeatState =
            new StreamsGroupHeartbeatRequestManager.HeartbeatState(rebalanceData, membershipManager, 1234, time);
        when(membershipManager.state()).thenReturn(MemberState.STABLE);

        // T=0: first build sends the offsets (assignment-changed trigger); the interval timer starts at 0.
        final StreamsGroupHeartbeatRequestData first = heartbeatState.buildRequestData();
        assertEquals(100L, first.taskOffsets().get(0).offset());

        // T=500 (mid-interval): a new assignment change re-enters the send block, but the offsets are
        // unchanged, so nothing is sent. The interval timer must stay at 0 (not advance to 500).
        time.sleep(500);
        rebalanceData.setReconciledAssignment(new StreamsRebalanceData.Assignment(
            Set.of(task), // moved from standby to active so the assignment differs -> assignmentChanged
            Set.of(),
            Set.of(),     // no warmups, so hasAtLeastOneHotWarmupTask cannot be a trigger later
            Set.of(
                new TopicPartition(SOURCE_TOPIC_1, 0),
                new TopicPartition(SOURCE_TOPIC_2, 0),
                new TopicPartition(REPARTITION_SOURCE_TOPIC_1, 0),
                new TopicPartition(REPARTITION_SOURCE_TOPIC_2, 0)
            ),
            Set.of(),
            Set.of(),
            1L,
            true,
            true
        ));
        final StreamsGroupHeartbeatRequestData second = heartbeatState.buildRequestData();
        assertNull(second.taskOffsets());

        // T=1000: the offset changed and exactly one interval has elapsed since the last actual send
        // (T=0). With the timer correctly still at 0, the interval trigger fires and the new offset is
        // sent. With the bug (timer advanced to 500 at T=500), the interval would not be considered
        // elapsed until T=1500 and the changed offset would be withheld.
        time.sleep(500);
        offsets.set(Map.of(task, 150L));
        final StreamsGroupHeartbeatRequestData third = heartbeatState.buildRequestData();
        assertNotNull(third.taskOffsets());
        assertEquals(150L, third.taskOffsets().get(0).offset());
    }

    @Test
    public void testTaskOffsetsAndEndOffsetsReportedIndependently() {
        // A null field means "unchanged", and the two fields are independent: one may be sent
        // while the other stays null.
        final StreamsRebalanceData.TaskId task = new StreamsRebalanceData.TaskId(SUBTOPOLOGY_NAME_1, 0);
        final AtomicReference<Map<StreamsRebalanceData.TaskId, Long>> offsets =
            new AtomicReference<>(Map.of(task, 100L));
        final AtomicReference<Map<StreamsRebalanceData.TaskId, Long>> endOffsets =
            new AtomicReference<>(Map.of(task, 200L));
        final StreamsRebalanceData rebalanceData = newRebalanceDataWithStandbyOffsets(
            task,
            offsets,
            endOffsets
        );

        final StreamsGroupHeartbeatRequestManager.HeartbeatState heartbeatState =
            new StreamsGroupHeartbeatRequestManager.HeartbeatState(rebalanceData, membershipManager, 1234, time);
        when(membershipManager.state()).thenReturn(MemberState.STABLE);

        // First build sends both.
        final StreamsGroupHeartbeatRequestData first = heartbeatState.buildRequestData();
        assertNotNull(first.taskOffsets());
        assertNotNull(first.taskEndOffsets());

        // Only the offsets change → only taskOffsets is sent; taskEndOffsets stays null.
        offsets.set(Map.of(task, 120L));
        time.sleep(1000);
        final StreamsGroupHeartbeatRequestData second = heartbeatState.buildRequestData();
        assertEquals(120L, second.taskOffsets().get(0).offset());
        assertNull(second.taskEndOffsets());

        // Only the end-offsets change → only taskEndOffsets is sent; taskOffsets stays null.
        endOffsets.set(Map.of(task, 220L));
        time.sleep(1000);
        final StreamsGroupHeartbeatRequestData third = heartbeatState.buildRequestData();
        assertNull(third.taskOffsets());
        assertEquals(220L, third.taskEndOffsets().get(0).offset());
    }

    @Test
    public void testTaskOffsetsResentAfterReset() {
        // reset() (called on every error/disconnect) clears the last-sent snapshot, so the next
        // heartbeat resends the full offset state even if the values did not change. This is what
        // makes "send only if changed" safe across coordinator failover (offsets are not persisted).
        final StreamsRebalanceData.TaskId task = new StreamsRebalanceData.TaskId(SUBTOPOLOGY_NAME_1, 0);
        final StreamsRebalanceData rebalanceData = newRebalanceDataWithStandbyOffsets(
            task,
            new AtomicReference<>(Map.of(task, 100L)),
            new AtomicReference<>(Map.of(task, 200L))
        );

        final StreamsGroupHeartbeatRequestManager.HeartbeatState heartbeatState =
            new StreamsGroupHeartbeatRequestManager.HeartbeatState(rebalanceData, membershipManager, 1234, time);
        when(membershipManager.state()).thenReturn(MemberState.STABLE);

        assertNotNull(heartbeatState.buildRequestData().taskOffsets());

        // Without a reset, the unchanged offsets would not be resent.
        time.sleep(1000);
        assertNull(heartbeatState.buildRequestData().taskOffsets());

        // After a reset, the unchanged offsets are resent.
        heartbeatState.reset();
        final StreamsGroupHeartbeatRequestData afterReset = heartbeatState.buildRequestData();
        assertEquals(100L, afterReset.taskOffsets().get(0).offset());
        assertEquals(200L, afterReset.taskEndOffsets().get(0).offset());
    }

    @Test
    public void testJoiningRecordsSentOffsetsSoFollowUpHeartbeatSkipsUnchanged() {
        final StreamsRebalanceData.TaskId task = new StreamsRebalanceData.TaskId(SUBTOPOLOGY_NAME_1, 0);
        final StreamsRebalanceData rebalanceData = newRebalanceDataWithStandbyOffsets(
            task,
            new AtomicReference<>(Map.of(task, 100L)),
            new AtomicReference<>(Map.of(task, 200L))
        );

        final StreamsGroupHeartbeatRequestManager.HeartbeatState heartbeatState =
            new StreamsGroupHeartbeatRequestManager.HeartbeatState(rebalanceData, membershipManager, 1234, time);

        // Joining sends both fields and records them as last-sent.
        when(membershipManager.state()).thenReturn(MemberState.JOINING);
        final StreamsGroupHeartbeatRequestData joining = heartbeatState.buildRequestData();
        assertNotNull(joining.taskOffsets());
        assertNotNull(joining.taskEndOffsets());

        // The immediately following non-joining heartbeat does not redundantly resend the
        // unchanged offsets.
        when(membershipManager.state()).thenReturn(MemberState.STABLE);
        final StreamsGroupHeartbeatRequestData followUp = heartbeatState.buildRequestData();
        assertNull(followUp.taskOffsets());
        assertNull(followUp.taskEndOffsets());
    }

    @Test
    public void testTaskOffsetReportingCadenceConditionsInterplay() {
        // Stages the three task-offset reporting conditions in one sequence to validate their interplay
        // (not just in isolation):
        //   (1) report only if the offsets changed since the last heartbeat;
        //   (2) when NOT "hot" (warm-up lag above acceptable.recovery.lag), report only when
        //       task.offset.interval.ms has elapsed (not on every heartbeat);
        //   (3) when "hot" (warm-up lag at/below acceptable.recovery.lag), report on every heartbeat,
        //       without waiting for the interval -- but condition (1) still applies (unchanged => not sent).
        final StreamsRebalanceData.TaskId warmup = new StreamsRebalanceData.TaskId(SUBTOPOLOGY_NAME_1, 0);
        final AtomicReference<Map<StreamsRebalanceData.TaskId, Long>> offsets =
            new AtomicReference<>(Map.of(warmup, 500L)); // lag = 1000 - 500 = 500 > 100 -> not hot
        final Map<StreamsRebalanceData.TaskId, Long> endOffsets = Map.of(warmup, 1000L);
        final StreamsRebalanceData rebalanceData = new StreamsRebalanceData(
            PROCESS_ID,
            Optional.of(ENDPOINT),
            Optional.of(RACK_ID),
            SUBTOPOLOGIES,
            CLIENT_TAGS,
            () -> new StreamsRebalanceData.TaskOffsetSums(offsets.get(), endOffsets)
        );
        rebalanceData.setReconciledAssignment(new StreamsRebalanceData.Assignment(
            Set.of(),
            Set.of(),
            Set.of(warmup),
            Set.of(),
            Set.of(),
            Set.of(new TopicPartition(SOURCE_TOPIC_1, warmup.partitionId())),
            1L,
            true,
            true
        ));
        rebalanceData.setTaskOffsetIntervalMs(1000);
        rebalanceData.setAcceptableRecoveryLag(100L);

        final StreamsGroupHeartbeatRequestManager.HeartbeatState heartbeatState =
            new StreamsGroupHeartbeatRequestManager.HeartbeatState(rebalanceData, membershipManager, 1234, time);
        when(membershipManager.state()).thenReturn(MemberState.STABLE);

        // Baseline: first STABLE heartbeat sends offsets via the assignment-changed trigger.
        assertEquals(500L, heartbeatState.buildRequestData().taskOffsets().get(0).offset());

        // (1) not hot, unchanged, interval not elapsed -> not sent.
        assertNull(heartbeatState.buildRequestData().taskOffsets());

        // (2) negative: not hot, CHANGED, but interval not elapsed -> still not sent.
        offsets.set(Map.of(warmup, 550L)); // lag = 450 > 100 -> not hot
        time.sleep(500); // < task.offset.interval.ms (1000)
        assertNull(heartbeatState.buildRequestData().taskOffsets());

        // (2) positive: not hot, changed, interval now elapsed -> sent.
        time.sleep(500); // total 1000 since last send -> interval passed
        assertEquals(550L, heartbeatState.buildRequestData().taskOffsets().get(0).offset());

        // (3) hot, changed, interval NOT elapsed -> sent immediately (hot trigger).
        offsets.set(Map.of(warmup, 950L)); // lag = 50 <= 100 -> hot
        assertEquals(950L, heartbeatState.buildRequestData().taskOffsets().get(0).offset());

        // (3) + (1): hot but unchanged, interval not elapsed -> not sent (changed-gate still applies).
        assertNull(heartbeatState.buildRequestData().taskOffsets());

        // (3) again: hot and changed, interval not elapsed -> sent again (every heartbeat while hot and progressing).
        offsets.set(Map.of(warmup, 980L)); // lag = 20 <= 100 -> still hot
        assertEquals(980L, heartbeatState.buildRequestData().taskOffsets().get(0).offset());
    }

    private StreamsRebalanceData newRebalanceDataWithStandbyOffsets(
            final StreamsRebalanceData.TaskId standbyTaskId,
            final AtomicReference<Map<StreamsRebalanceData.TaskId, Long>> taskOffsetSum,
            final AtomicReference<Map<StreamsRebalanceData.TaskId, Long>> taskEndOffsetSum) {
        final StreamsRebalanceData rebalanceData = new StreamsRebalanceData(
            PROCESS_ID,
            Optional.of(ENDPOINT),
            Optional.of(RACK_ID),
            SUBTOPOLOGIES,
            CLIENT_TAGS,
            () -> new StreamsRebalanceData.TaskOffsetSums(taskOffsetSum.get(), taskEndOffsetSum.get())
        );
        rebalanceData.setReconciledAssignment(new StreamsRebalanceData.Assignment(
            Set.of(),
            Set.of(standbyTaskId),
            Set.of(),
            Set.of(),
            Set.of(new TopicPartition(SOURCE_TOPIC_1, standbyTaskId.partitionId())),
            Set.of(),
            1L,
            true,
            true
        ));
        rebalanceData.setTaskOffsetIntervalMs(1000);
        rebalanceData.setAcceptableRecoveryLag(100L);
        return rebalanceData;
    }

    private StreamsRebalanceData newRebalanceDataWithWarmup(final StreamsRebalanceData.TaskId warmupTaskId,
                                                            final long offset,
                                                            final long endOffset,
                                                            final long acceptableRecoveryLag) {
        final Map<StreamsRebalanceData.TaskId, Long> offsets = Map.of(
            new StreamsRebalanceData.TaskId(warmupTaskId.subtopologyId(), warmupTaskId.partitionId()), offset
        );
        final Map<StreamsRebalanceData.TaskId, Long> endOffsets = Map.of(
                new StreamsRebalanceData.TaskId(warmupTaskId.subtopologyId(), warmupTaskId.partitionId()), endOffset
        );
        final StreamsRebalanceData rebalanceData = new StreamsRebalanceData(
            PROCESS_ID,
            Optional.of(ENDPOINT),
            Optional.of(RACK_ID),
            SUBTOPOLOGIES,
            CLIENT_TAGS,
            () -> new StreamsRebalanceData.TaskOffsetSums(offsets, endOffsets)
        );
        rebalanceData.setReconciledAssignment(new StreamsRebalanceData.Assignment(
            Set.of(),
            Set.of(),
            Set.of(warmupTaskId),
            Set.of(),
            Set.of(),
            Set.of(new TopicPartition(SOURCE_TOPIC_1, warmupTaskId.partitionId())),
            1L,
            true,
            true
        ));
        rebalanceData.setTaskOffsetIntervalMs(1000);
        rebalanceData.setAcceptableRecoveryLag(acceptableRecoveryLag);
        return rebalanceData;
    }

    private StreamsGroupHeartbeatRequestManager.HeartbeatState newHeartbeatStateWithActiveTask(
        final StreamsRebalanceData.TaskId activeTaskId,
        final AtomicReference<Map<StreamsRebalanceData.TaskId, Long>> offsets,
        final Map<StreamsRebalanceData.TaskId, Long> endOffsets,
        final long acceptableRecoveryLag
    ) {
        final StreamsRebalanceData rebalanceData = new StreamsRebalanceData(
            PROCESS_ID,
            Optional.of(ENDPOINT),
            Optional.of(RACK_ID),
            SUBTOPOLOGIES,
            CLIENT_TAGS,
            () -> new StreamsRebalanceData.TaskOffsetSums(offsets.get(), endOffsets)
        );
        rebalanceData.setReconciledAssignment(new StreamsRebalanceData.Assignment(
            Set.of(activeTaskId),
            Set.of(),
            Set.of(),
            Set.of(
                new TopicPartition(SOURCE_TOPIC_1, activeTaskId.partitionId()),
                new TopicPartition(SOURCE_TOPIC_2, activeTaskId.partitionId()),
                new TopicPartition(REPARTITION_SOURCE_TOPIC_1, activeTaskId.partitionId()),
                new TopicPartition(REPARTITION_SOURCE_TOPIC_2, activeTaskId.partitionId())
            ),
            Set.of(),
            Set.of(),
            1L,
            true,
            true
        ));
        rebalanceData.setTaskOffsetIntervalMs(1000);
        rebalanceData.setAcceptableRecoveryLag(acceptableRecoveryLag);
        when(membershipManager.state()).thenReturn(MemberState.STABLE);
        return new StreamsGroupHeartbeatRequestManager.HeartbeatState(rebalanceData, membershipManager, 1234, time);
    }

    private <V> boolean isSorted(List<V> collection, Comparator<V> comparator) {
        for (int i = 1; i < collection.size(); i++) {
            if (comparator.compare(collection.get(i - 1), collection.get(i)) > 0) {
                return false;
            }
        }
        return true;
    }

    @ParameterizedTest
    @MethodSource("provideNonJoiningStates")
    public void testBuildingHeartbeatRequestRebalanceTimeoutSentWhenJoining(final MemberState memberState) {
        final int rebalanceTimeoutMs = 1234;
        final StreamsGroupHeartbeatRequestManager.HeartbeatState heartbeatState =
            new StreamsGroupHeartbeatRequestManager.HeartbeatState(
                streamsRebalanceData,
                membershipManager,
                rebalanceTimeoutMs,
                time
            );
        when(membershipManager.state()).thenReturn(MemberState.JOINING);

        StreamsGroupHeartbeatRequestData requestData1 = heartbeatState.buildRequestData();

        assertEquals(rebalanceTimeoutMs, requestData1.rebalanceTimeoutMs());

        when(membershipManager.state()).thenReturn(memberState);

        StreamsGroupHeartbeatRequestData nonJoiningRequestData = heartbeatState.buildRequestData();

        assertEquals(-1, nonJoiningRequestData.rebalanceTimeoutMs());
    }

    @ParameterizedTest
    @MethodSource("provideNonJoiningStates")
    public void testBuildingHeartbeatProcessIdSentWhenJoining(final MemberState memberState) {
        final StreamsGroupHeartbeatRequestManager.HeartbeatState heartbeatState =
            new StreamsGroupHeartbeatRequestManager.HeartbeatState(
                streamsRebalanceData,
                membershipManager,
                1234,
                time
            );
        when(membershipManager.state()).thenReturn(MemberState.JOINING);

        StreamsGroupHeartbeatRequestData requestData1 = heartbeatState.buildRequestData();

        assertEquals(PROCESS_ID.toString(), requestData1.processId());

        when(membershipManager.state()).thenReturn(memberState);

        StreamsGroupHeartbeatRequestData nonJoiningRequestData = heartbeatState.buildRequestData();

        assertNull(nonJoiningRequestData.processId());
    }

    @ParameterizedTest
    @MethodSource("provideNonJoiningStates")
    public void testBuildingHeartbeatEndpointSentWhenJoining(final MemberState memberState) {
        final StreamsGroupHeartbeatRequestManager.HeartbeatState heartbeatState =
            new StreamsGroupHeartbeatRequestManager.HeartbeatState(
                streamsRebalanceData,
                membershipManager,
                1234,
                time
            );
        when(membershipManager.state()).thenReturn(MemberState.JOINING);

        StreamsGroupHeartbeatRequestData joiningRequestData = heartbeatState.buildRequestData();

        assertEquals(ENDPOINT.host(), joiningRequestData.userEndpoint().host());
        assertEquals(ENDPOINT.port(), joiningRequestData.userEndpoint().port());

        when(membershipManager.state()).thenReturn(memberState);

        StreamsGroupHeartbeatRequestData nonJoiningRequestData = heartbeatState.buildRequestData();

        assertNull(nonJoiningRequestData.userEndpoint());
    }

    @ParameterizedTest
    @MethodSource("provideNonJoiningStates")
    public void testBuildingHeartbeatClientTagsSentWhenJoining(final MemberState memberState) {
        final StreamsGroupHeartbeatRequestManager.HeartbeatState heartbeatState =
            new StreamsGroupHeartbeatRequestManager.HeartbeatState(
                streamsRebalanceData,
                membershipManager,
                1234,
                time
            );
        when(membershipManager.state()).thenReturn(MemberState.JOINING);

        StreamsGroupHeartbeatRequestData joiningRequestData = heartbeatState.buildRequestData();

        assertEquals(CLIENT_TAG_1, joiningRequestData.clientTags().get(0).key());
        assertEquals(VALUE_1, joiningRequestData.clientTags().get(0).value());

        when(membershipManager.state()).thenReturn(memberState);

        StreamsGroupHeartbeatRequestData nonJoiningRequestData = heartbeatState.buildRequestData();

        assertNull(nonJoiningRequestData.clientTags());
    }

    @ParameterizedTest
    @MethodSource("provideNonJoiningStates")
    public void testBuildingHeartbeatAssignmentSentWhenChanged(final MemberState memberState) {
        final StreamsGroupHeartbeatRequestManager.HeartbeatState heartbeatState =
            new StreamsGroupHeartbeatRequestManager.HeartbeatState(
                streamsRebalanceData,
                membershipManager,
                1234,
                time
            );
        when(membershipManager.state()).thenReturn(MemberState.JOINING);

        StreamsGroupHeartbeatRequestData joiningRequestData = heartbeatState.buildRequestData();

        assertEquals(List.of(), joiningRequestData.activeTasks());
        assertEquals(List.of(), joiningRequestData.standbyTasks());
        assertEquals(List.of(), joiningRequestData.warmupTasks());

        when(membershipManager.state()).thenReturn(memberState);
        streamsRebalanceData.setReconciledAssignment(
            new StreamsRebalanceData.Assignment(
                Set.of(
                    new StreamsRebalanceData.TaskId(SUBTOPOLOGY_NAME_1, 0),
                    new StreamsRebalanceData.TaskId(SUBTOPOLOGY_NAME_1, 1),
                    new StreamsRebalanceData.TaskId(SUBTOPOLOGY_NAME_2, 2)
                ),
                Set.of(
                    new StreamsRebalanceData.TaskId(SUBTOPOLOGY_NAME_1, 2)
                ),
                Set.of(
                    new StreamsRebalanceData.TaskId(SUBTOPOLOGY_NAME_1, 3),
                    new StreamsRebalanceData.TaskId(SUBTOPOLOGY_NAME_1, 4),
                    new StreamsRebalanceData.TaskId(SUBTOPOLOGY_NAME_1, 5)
                ),
                Set.of(
                    new TopicPartition(SOURCE_TOPIC_1, 0),
                    new TopicPartition(SOURCE_TOPIC_1, 1),
                    new TopicPartition(SOURCE_TOPIC_2, 0),
                    new TopicPartition(SOURCE_TOPIC_2, 1),
                    new TopicPartition(REPARTITION_SOURCE_TOPIC_1, 0),
                    new TopicPartition(REPARTITION_SOURCE_TOPIC_1, 1),
                    new TopicPartition(REPARTITION_SOURCE_TOPIC_2, 0),
                    new TopicPartition(REPARTITION_SOURCE_TOPIC_2, 1),
                    new TopicPartition(SOURCE_TOPIC_3, 2)
                ),
                Set.of(new TopicPartition(SOURCE_TOPIC_1, 2)),
                Set.of(new TopicPartition(SOURCE_TOPIC_1, 3), new TopicPartition(SOURCE_TOPIC_1, 4), new TopicPartition(SOURCE_TOPIC_1, 5)),
                1L,
                true,
                true
            )
        );

        StreamsGroupHeartbeatRequestData firstNonJoiningRequestData = heartbeatState.buildRequestData();

        assertTaskIdsEquals(
            List.of(
                new StreamsGroupHeartbeatRequestData.TaskIds()
                    .setSubtopologyId(SUBTOPOLOGY_NAME_1)
                    .setPartitions(List.of(0, 1)),
                new StreamsGroupHeartbeatRequestData.TaskIds()
                    .setSubtopologyId(SUBTOPOLOGY_NAME_2)
                    .setPartitions(List.of(2))
            ),
            firstNonJoiningRequestData.activeTasks()
        );
        assertTaskIdsEquals(
            List.of(
                new StreamsGroupHeartbeatRequestData.TaskIds()
                    .setSubtopologyId(SUBTOPOLOGY_NAME_1)
                    .setPartitions(List.of(2))
            ),
            firstNonJoiningRequestData.standbyTasks()
        );
        assertTaskIdsEquals(
            List.of(
                new StreamsGroupHeartbeatRequestData.TaskIds()
                    .setSubtopologyId(SUBTOPOLOGY_NAME_1)
                    .setPartitions(List.of(3, 4, 5))
            ),
            firstNonJoiningRequestData.warmupTasks()
        );

        StreamsGroupHeartbeatRequestData nonJoiningRequestDataWithoutChanges = heartbeatState.buildRequestData();

        assertNull(nonJoiningRequestDataWithoutChanges.activeTasks());
        assertNull(nonJoiningRequestDataWithoutChanges.standbyTasks());
        assertNull(nonJoiningRequestDataWithoutChanges.warmupTasks());

        streamsRebalanceData.setReconciledAssignment(
            new StreamsRebalanceData.Assignment(
                Set.of(
                    new StreamsRebalanceData.TaskId(SUBTOPOLOGY_NAME_1, 0)
                ),
                Set.of(
                    new StreamsRebalanceData.TaskId(SUBTOPOLOGY_NAME_1, 2)
                ),
                Set.of(
                ),
                Set.of(
                    new TopicPartition(SOURCE_TOPIC_1, 0),
                    new TopicPartition(SOURCE_TOPIC_2, 0),
                    new TopicPartition(REPARTITION_SOURCE_TOPIC_1, 0),
                    new TopicPartition(REPARTITION_SOURCE_TOPIC_2, 0)
                ),
                Set.of(new TopicPartition(SOURCE_TOPIC_1, 2)),
                Set.of(),
                1L,
                true,
                true
            )
        );

        StreamsGroupHeartbeatRequestData nonJoiningRequestDataWithChanges = heartbeatState.buildRequestData();

        assertTaskIdsEquals(
            List.of(
                new StreamsGroupHeartbeatRequestData.TaskIds()
                    .setSubtopologyId(SUBTOPOLOGY_NAME_1)
                    .setPartitions(List.of(0))
            ),
            nonJoiningRequestDataWithChanges.activeTasks()
        );
        assertTaskIdsEquals(
            List.of(
                new StreamsGroupHeartbeatRequestData.TaskIds()
                    .setSubtopologyId(SUBTOPOLOGY_NAME_1)
                    .setPartitions(List.of(2))
            ),
            nonJoiningRequestDataWithChanges.standbyTasks()
        );
        assertEquals(List.of(), nonJoiningRequestDataWithChanges.warmupTasks());

        final StreamsRebalanceData.Assignment assignment = streamsRebalanceData.reconciledAssignment();
        streamsRebalanceData.setReconciledAssignment(assignment.copy());
        final StreamsGroupHeartbeatRequestData requestWithoutChanges = heartbeatState.buildRequestData();
        assertNull(requestWithoutChanges.activeTasks());
        assertNull(requestWithoutChanges.standbyTasks());
        assertNull(requestWithoutChanges.warmupTasks());

        // A new local epoch must resend all owned tasks even when the assignment contents are unchanged.
        final StreamsRebalanceData.Assignment assignmentWithNewEpoch = new StreamsRebalanceData.Assignment(
            assignment.activeTasks(),
            assignment.standbyTasks(),
            assignment.warmupTasks(),
            assignment.assignedActivePartitions(),
            assignment.assignedStandbyPartitions(),
            assignment.assignedWarmupPartitions(),
            2L,
            assignment.isGroupReady(),
            assignment.isAllTasksResolved()
        );
        streamsRebalanceData.setReconciledAssignment(assignmentWithNewEpoch);

        assertOwnedTasksFullyReported(assignmentWithNewEpoch, heartbeatState.buildRequestData());

        final StreamsGroupHeartbeatRequestData requestAfterResend = heartbeatState.buildRequestData();
        assertNull(requestAfterResend.activeTasks());
        assertNull(requestAfterResend.standbyTasks());
        assertNull(requestAfterResend.warmupTasks());
    }

    private enum OwnedTaskRole { ACTIVE, STANDBY, WARMUP }

    @ParameterizedTest
    @EnumSource(OwnedTaskRole.class)
    public void testBuildingHeartbeatAllOwnedTaskListsSentWhenOnlyOneRoleChanges(final OwnedTaskRole changingRole) {
        // The broker reads the owned-task lists as a report of what the member holds only when all three of them are
        // non-null; if any is null it cannot tell that a task was released, and the member effectively fails to
        // acknowledges the revocation. So a change confined to a single role has to resend the other two lists as well,
        // even though they did not change.
        final StreamsGroupHeartbeatRequestManager.HeartbeatState heartbeatState =
            new StreamsGroupHeartbeatRequestManager.HeartbeatState(
                streamsRebalanceData,
                membershipManager,
                1234,
                time
            );
        when(membershipManager.state()).thenReturn(MemberState.JOINING);
        heartbeatState.buildRequestData();
        when(membershipManager.state()).thenReturn(MemberState.STABLE);

        final Set<StreamsRebalanceData.TaskId> otherActiveTasks =
            Set.of(new StreamsRebalanceData.TaskId(SUBTOPOLOGY_NAME_1, 0));
        final Set<TopicPartition> otherActivePartitions = Set.of(
            new TopicPartition(SOURCE_TOPIC_1, 0),
            new TopicPartition(SOURCE_TOPIC_2, 0),
            new TopicPartition(REPARTITION_SOURCE_TOPIC_1, 0),
            new TopicPartition(REPARTITION_SOURCE_TOPIC_2, 0)
        );
        final Set<StreamsRebalanceData.TaskId> otherStandbyTasks =
            Set.of(new StreamsRebalanceData.TaskId(SUBTOPOLOGY_NAME_1, 1));
        final Set<StreamsRebalanceData.TaskId> otherWarmupTasks =
            Set.of(new StreamsRebalanceData.TaskId(SUBTOPOLOGY_NAME_2, 2));
        final Set<TopicPartition> otherStandbyPartitions = Set.of(new TopicPartition(SOURCE_TOPIC_1, 1));
        final Set<TopicPartition> otherWarmupPartitions = Set.of(new TopicPartition(SOURCE_TOPIC_3, 2));
        final Set<StreamsRebalanceData.TaskId> changingTask =
            Set.of(new StreamsRebalanceData.TaskId(SUBTOPOLOGY_NAME_2, 3));

        final Function<Set<StreamsRebalanceData.TaskId>, StreamsRebalanceData.Assignment> assignmentWhereRoleHolds =
            tasksOfChangingRole -> {
                final Set<TopicPartition> changingPartitions = tasksOfChangingRole.stream()
                    .map(task -> new TopicPartition(SOURCE_TOPIC_3, task.partitionId()))
                    .collect(Collectors.toSet());
                switch (changingRole) {
                    case ACTIVE:
                        return new StreamsRebalanceData.Assignment(
                            tasksOfChangingRole, otherStandbyTasks, otherWarmupTasks,
                            changingPartitions, otherStandbyPartitions, otherWarmupPartitions,
                            1L, true, true);
                    case STANDBY:
                        return new StreamsRebalanceData.Assignment(
                            otherActiveTasks, tasksOfChangingRole, otherWarmupTasks,
                            otherActivePartitions, changingPartitions, otherWarmupPartitions,
                            1L, true, true);
                    default:
                        return new StreamsRebalanceData.Assignment(
                            otherActiveTasks, otherStandbyTasks, tasksOfChangingRole,
                            otherActivePartitions, otherStandbyPartitions, changingPartitions,
                            1L, true, true);
                }
            };
        final StreamsRebalanceData.Assignment withoutTheTask = assignmentWhereRoleHolds.apply(Set.of());
        final StreamsRebalanceData.Assignment withTheTask = assignmentWhereRoleHolds.apply(changingTask);

        streamsRebalanceData.setReconciledAssignment(withoutTheTask);
        heartbeatState.buildRequestData();
        assertNull(heartbeatState.buildRequestData().activeTasks());

        // The role gains a task; the other two roles are untouched.
        streamsRebalanceData.setReconciledAssignment(withTheTask);
        assertOwnedTasksFullyReported(withTheTask, heartbeatState.buildRequestData());
        assertNull(heartbeatState.buildRequestData().activeTasks());

        // The role loses it again; the other two roles are untouched. Its own list has to go out as an empty list
        // rather than null, since that is what tells the broker the task was released.
        streamsRebalanceData.setReconciledAssignment(withoutTheTask);
        assertOwnedTasksFullyReported(withoutTheTask, heartbeatState.buildRequestData());
    }

    private static void assertOwnedTasksFullyReported(
        final StreamsRebalanceData.Assignment expected,
        final StreamsGroupHeartbeatRequestData actual
    ) {
        assertNotNull(actual.activeTasks(), "active tasks were not reported");
        assertNotNull(actual.standbyTasks(), "standby tasks were not reported");
        assertNotNull(actual.warmupTasks(), "warm-up tasks were not reported");
        assertTaskIdsEquals(toTaskIds(expected.activeTasks()), actual.activeTasks());
        assertTaskIdsEquals(toTaskIds(expected.standbyTasks()), actual.standbyTasks());
        assertTaskIdsEquals(toTaskIds(expected.warmupTasks()), actual.warmupTasks());
    }

    private static List<StreamsGroupHeartbeatRequestData.TaskIds> toTaskIds(
        final Set<StreamsRebalanceData.TaskId> tasks
    ) {
        return tasks.stream()
            .collect(Collectors.groupingBy(
                StreamsRebalanceData.TaskId::subtopologyId,
                Collectors.mapping(StreamsRebalanceData.TaskId::partitionId, Collectors.toList())))
            .entrySet().stream()
            .map(entry -> new StreamsGroupHeartbeatRequestData.TaskIds()
                .setSubtopologyId(entry.getKey())
                .setPartitions(entry.getValue()))
            .collect(Collectors.toList());
    }

    @ParameterizedTest
    @MethodSource("provideNonJoiningStates")
    public void testResettingHeartbeatState(final MemberState memberState) {
        when(membershipManager.groupId()).thenReturn(GROUP_ID);
        when(membershipManager.memberId()).thenReturn(MEMBER_ID);
        when(membershipManager.memberEpoch()).thenReturn(MEMBER_EPOCH);
        when(membershipManager.groupInstanceId()).thenReturn(Optional.of(INSTANCE_ID));
        final StreamsGroupHeartbeatRequestManager.HeartbeatState heartbeatState =
            new StreamsGroupHeartbeatRequestManager.HeartbeatState(
                streamsRebalanceData,
                membershipManager,
                1234,
                time
            );
        when(membershipManager.state()).thenReturn(memberState);
        streamsRebalanceData.setReconciledAssignment(
            new StreamsRebalanceData.Assignment(
                Set.of(
                    new StreamsRebalanceData.TaskId(SUBTOPOLOGY_NAME_1, 0),
                    new StreamsRebalanceData.TaskId(SUBTOPOLOGY_NAME_1, 1),
                    new StreamsRebalanceData.TaskId(SUBTOPOLOGY_NAME_2, 2)
                ),
                Set.of(
                    new StreamsRebalanceData.TaskId(SUBTOPOLOGY_NAME_1, 2)
                ),
                Set.of(
                    new StreamsRebalanceData.TaskId(SUBTOPOLOGY_NAME_1, 3),
                    new StreamsRebalanceData.TaskId(SUBTOPOLOGY_NAME_1, 4),
                    new StreamsRebalanceData.TaskId(SUBTOPOLOGY_NAME_1, 5)
                ),
                Set.of(
                    new TopicPartition(SOURCE_TOPIC_1, 0),
                    new TopicPartition(SOURCE_TOPIC_1, 1),
                    new TopicPartition(SOURCE_TOPIC_2, 0),
                    new TopicPartition(SOURCE_TOPIC_2, 1),
                    new TopicPartition(REPARTITION_SOURCE_TOPIC_1, 0),
                    new TopicPartition(REPARTITION_SOURCE_TOPIC_1, 1),
                    new TopicPartition(REPARTITION_SOURCE_TOPIC_2, 0),
                    new TopicPartition(REPARTITION_SOURCE_TOPIC_2, 1),
                    new TopicPartition(SOURCE_TOPIC_3, 2)
                ),
                Set.of(new TopicPartition(SOURCE_TOPIC_1, 2)),
                Set.of(new TopicPartition(SOURCE_TOPIC_1, 3), new TopicPartition(SOURCE_TOPIC_1, 4), new TopicPartition(SOURCE_TOPIC_1, 5)),
                1L, true, true
            )
        );
        StreamsGroupHeartbeatRequestData requestDataBeforeReset = heartbeatState.buildRequestData();
        assertEquals(GROUP_ID, requestDataBeforeReset.groupId());
        assertEquals(MEMBER_ID, requestDataBeforeReset.memberId());
        assertEquals(MEMBER_EPOCH, requestDataBeforeReset.memberEpoch());
        assertEquals(INSTANCE_ID, requestDataBeforeReset.instanceId());
        assertFalse(requestDataBeforeReset.activeTasks().isEmpty());
        assertFalse(requestDataBeforeReset.standbyTasks().isEmpty());
        assertFalse(requestDataBeforeReset.warmupTasks().isEmpty());

        heartbeatState.reset();

        StreamsGroupHeartbeatRequestData requestDataAfterReset = heartbeatState.buildRequestData();
        assertEquals(GROUP_ID, requestDataAfterReset.groupId());
        assertEquals(MEMBER_ID, requestDataAfterReset.memberId());
        assertEquals(MEMBER_EPOCH, requestDataAfterReset.memberEpoch());
        assertEquals(INSTANCE_ID, requestDataAfterReset.instanceId());
        assertEquals(requestDataBeforeReset.activeTasks(), requestDataAfterReset.activeTasks());
        assertEquals(requestDataBeforeReset.standbyTasks(), requestDataAfterReset.standbyTasks());
        assertEquals(requestDataBeforeReset.warmupTasks(), requestDataAfterReset.warmupTasks());
    }

    private static Stream<Arguments> provideNonJoiningStates() {
        return Stream.of(
            Arguments.of(MemberState.ACKNOWLEDGING),
            Arguments.of(MemberState.RECONCILING),
            Arguments.of(MemberState.STABLE),
            Arguments.of(MemberState.PREPARE_LEAVING),
            Arguments.of(MemberState.LEAVING)
        );
    }

    @ParameterizedTest
    @EnumSource(
        value = MemberState.class,
        names = {"JOINING", "ACKNOWLEDGING", "RECONCILING", "STABLE", "PREPARE_LEAVING", "LEAVING"}
    )
    public void testBuildingHeartbeatShutdownRequested(final MemberState memberState) {
        final StreamsGroupHeartbeatRequestManager.HeartbeatState heartbeatState =
            new StreamsGroupHeartbeatRequestManager.HeartbeatState(
                streamsRebalanceData,
                membershipManager,
                1234,
                time
            );
        when(membershipManager.state()).thenReturn(memberState);

        StreamsGroupHeartbeatRequestData requestDataWithoutShutdownRequest = heartbeatState.buildRequestData();

        assertFalse(requestDataWithoutShutdownRequest.shutdownApplication());

        streamsRebalanceData.requestShutdown();

        StreamsGroupHeartbeatRequestData requestDataWithShutdownRequest = heartbeatState.buildRequestData();

        assertTrue(requestDataWithShutdownRequest.shutdownApplication());
    }

    @Test
    public void testCoordinatorDisconnectFailureWhileSending() {
        try (
            final MockedConstruction<HeartbeatRequestState> heartbeatRequestStateMockedConstruction = mockConstruction(
                HeartbeatRequestState.class,
                (mock, context) -> when(mock.canSendRequest(time.milliseconds())).thenReturn(true));
            final MockedConstruction<StreamsGroupHeartbeatRequestManager.HeartbeatState> heartbeatStateMockedConstruction = mockConstruction(
                StreamsGroupHeartbeatRequestManager.HeartbeatState.class)
        ) {
            final StreamsGroupHeartbeatRequestManager heartbeatRequestManager = createStreamsGroupHeartbeatRequestManager();
            final StreamsGroupHeartbeatRequestManager.HeartbeatState heartbeatState = heartbeatStateMockedConstruction.constructed().get(0);
            when(coordinatorRequestManager.coordinator()).thenReturn(Optional.of(coordinatorNode));

            final NetworkClientDelegate.PollResult result = heartbeatRequestManager.poll(time.milliseconds());

            assertEquals(1, result.unsentRequests.size());
            final NetworkClientDelegate.UnsentRequest networkRequest = result.unsentRequests.get(0);
            time.sleep(1234);
            final long completionTimeMs = time.milliseconds();
            final DisconnectException disconnectException = DisconnectException.INSTANCE;
            networkRequest.handler().onFailure(completionTimeMs, disconnectException);
            final HeartbeatRequestState heartbeatRequestState = heartbeatRequestStateMockedConstruction.constructed().get(0);
            verify(heartbeatRequestState).onFailedAttempt(completionTimeMs);
            verify(heartbeatState).reset();
            verify(coordinatorRequestManager).handleCoordinatorDisconnect(disconnectException, completionTimeMs);
            verify(membershipManager).onRetriableHeartbeatFailure(false);
        }
    }

    @Test
    public void testUnsupportedVersionFailureWhileSending() {
        try (
            final MockedConstruction<HeartbeatRequestState> heartbeatRequestStateMockedConstruction = mockConstruction(
                HeartbeatRequestState.class,
                (mock, context) -> when(mock.canSendRequest(time.milliseconds())).thenReturn(true));
            final MockedConstruction<StreamsGroupHeartbeatRequestManager.HeartbeatState> heartbeatStateMockedConstruction = mockConstruction(
                StreamsGroupHeartbeatRequestManager.HeartbeatState.class)
        ) {
            final StreamsGroupHeartbeatRequestManager heartbeatRequestManager = createStreamsGroupHeartbeatRequestManager();
            final StreamsGroupHeartbeatRequestManager.HeartbeatState heartbeatState = heartbeatStateMockedConstruction.constructed().get(0);
            when(coordinatorRequestManager.coordinator()).thenReturn(Optional.of(coordinatorNode));

            final NetworkClientDelegate.PollResult result = heartbeatRequestManager.poll(time.milliseconds());

            assertEquals(1, result.unsentRequests.size());
            final NetworkClientDelegate.UnsentRequest networkRequest = result.unsentRequests.get(0);
            time.sleep(1234);
            final long completionTimeMs = time.milliseconds();
            final UnsupportedVersionException unsupportedVersionException = new UnsupportedVersionException("message");
            networkRequest.handler().onFailure(completionTimeMs, unsupportedVersionException);
            final HeartbeatRequestState heartbeatRequestState = heartbeatRequestStateMockedConstruction.constructed().get(0);
            verify(heartbeatRequestState).onFailedAttempt(completionTimeMs);
            verify(heartbeatState).reset();
            verify(membershipManager).onFatalHeartbeatFailure(false);
            ArgumentCaptor<ErrorEvent> errorEvent = ArgumentCaptor.forClass(ErrorEvent.class);
            verify(backgroundEventHandler).add(errorEvent.capture());
            assertEquals(
                "The cluster does not support the STREAMS group " +
                    "protocol or does not support the versions of the STREAMS group protocol used by this client " +
                    "(used versions: " + StreamsGroupHeartbeatRequestData.LOWEST_SUPPORTED_VERSION + " to " +
                    StreamsGroupHeartbeatRequestData.HIGHEST_SUPPORTED_VERSION + ").",
                errorEvent.getValue().error().getMessage()
            );
            assertInstanceOf(UnsupportedVersionException.class, errorEvent.getValue().error());
            verify(membershipManager).transitionToFatal();
        }
    }

    @Test
    public void testFatalFailureWhileSending() {
        try (
            final MockedConstruction<HeartbeatRequestState> heartbeatRequestStateMockedConstruction = mockConstruction(
                HeartbeatRequestState.class,
                (mock, context) -> when(mock.canSendRequest(time.milliseconds())).thenReturn(true));
            final MockedConstruction<StreamsGroupHeartbeatRequestManager.HeartbeatState> heartbeatStateMockedConstruction = mockConstruction(
                StreamsGroupHeartbeatRequestManager.HeartbeatState.class)
        ) {
            final StreamsGroupHeartbeatRequestManager heartbeatRequestManager = createStreamsGroupHeartbeatRequestManager();
            final StreamsGroupHeartbeatRequestManager.HeartbeatState heartbeatState = heartbeatStateMockedConstruction.constructed().get(0);
            when(coordinatorRequestManager.coordinator()).thenReturn(Optional.of(coordinatorNode));

            final NetworkClientDelegate.PollResult result = heartbeatRequestManager.poll(time.milliseconds());

            assertEquals(1, result.unsentRequests.size());
            final NetworkClientDelegate.UnsentRequest networkRequest = result.unsentRequests.get(0);
            time.sleep(1234);
            final long completionTimeMs = time.milliseconds();
            final RuntimeException fatalException = new RuntimeException();
            networkRequest.handler().onFailure(completionTimeMs, fatalException);
            final HeartbeatRequestState heartbeatRequestState = heartbeatRequestStateMockedConstruction.constructed().get(0);
            verify(heartbeatRequestState).onFailedAttempt(completionTimeMs);
            verify(heartbeatState).reset();
            verify(membershipManager).onFatalHeartbeatFailure(false);
            ArgumentCaptor<ErrorEvent> errorEvent = ArgumentCaptor.forClass(ErrorEvent.class);
            verify(backgroundEventHandler).add(errorEvent.capture());
            assertEquals(fatalException, errorEvent.getValue().error());
            verify(membershipManager).transitionToFatal();
        }
    }

    @ParameterizedTest
    @EnumSource(
        value = Errors.class,
        names = {"NOT_COORDINATOR", "COORDINATOR_NOT_AVAILABLE"}
    )
    public void testNotCoordinatorAndCoordinatorNotAvailableErrorResponse(final Errors error) {
        try (
            final MockedConstruction<HeartbeatRequestState> heartbeatRequestStateMockedConstruction = mockConstruction(
                HeartbeatRequestState.class,
                (mock, context) -> when(mock.canSendRequest(time.milliseconds())).thenReturn(true));
            final MockedConstruction<StreamsGroupHeartbeatRequestManager.HeartbeatState> heartbeatStateMockedConstruction = mockConstruction(
                StreamsGroupHeartbeatRequestManager.HeartbeatState.class)
        ) {
            final StreamsGroupHeartbeatRequestManager heartbeatRequestManager = createStreamsGroupHeartbeatRequestManager();
            final StreamsGroupHeartbeatRequestManager.HeartbeatState heartbeatState = heartbeatStateMockedConstruction.constructed().get(0);
            final HeartbeatRequestState heartbeatRequestState = heartbeatRequestStateMockedConstruction.constructed().get(0);
            when(coordinatorRequestManager.coordinator()).thenReturn(Optional.of(coordinatorNode));

            final NetworkClientDelegate.PollResult result = heartbeatRequestManager.poll(time.milliseconds());

            assertEquals(1, result.unsentRequests.size());
            final NetworkClientDelegate.UnsentRequest networkRequest = result.unsentRequests.get(0);
            time.sleep(1234);
            final long completionTimeMs = time.milliseconds();
            final ClientResponse response = buildClientErrorResponse(error, "error message");
            networkRequest.handler().onComplete(response);
            verify(coordinatorRequestManager).markCoordinatorUnknown(
                ((StreamsGroupHeartbeatResponse) response.responseBody()).data().errorMessage(),
                completionTimeMs
            );
            verify(heartbeatState).reset();
            verify(heartbeatRequestState).reset();
            verify(membershipManager).onFatalHeartbeatFailure(false);
        }
    }

    @Test
    public void testCoordinatorLoadInProgressErrorResponse() {
        try (
            final MockedConstruction<HeartbeatRequestState> heartbeatRequestStateMockedConstruction = mockConstruction(
                HeartbeatRequestState.class,
                (mock, context) -> when(mock.canSendRequest(time.milliseconds())).thenReturn(true));
            final MockedConstruction<StreamsGroupHeartbeatRequestManager.HeartbeatState> heartbeatStateMockedConstruction = mockConstruction(
                StreamsGroupHeartbeatRequestManager.HeartbeatState.class)
        ) {
            final StreamsGroupHeartbeatRequestManager heartbeatRequestManager = createStreamsGroupHeartbeatRequestManager();
            final StreamsGroupHeartbeatRequestManager.HeartbeatState heartbeatState = heartbeatStateMockedConstruction.constructed().get(0);
            final HeartbeatRequestState heartbeatRequestState = heartbeatRequestStateMockedConstruction.constructed().get(0);
            when(coordinatorRequestManager.coordinator()).thenReturn(Optional.of(coordinatorNode));

            final NetworkClientDelegate.PollResult result = heartbeatRequestManager.poll(time.milliseconds());

            assertEquals(1, result.unsentRequests.size());
            final NetworkClientDelegate.UnsentRequest networkRequest = result.unsentRequests.get(0);
            final ClientResponse response = buildClientErrorResponse(Errors.COORDINATOR_LOAD_IN_PROGRESS, "message");
            networkRequest.handler().onComplete(response);
            verify(heartbeatState).reset();
            verify(membershipManager).onFatalHeartbeatFailure(false);
            verify(heartbeatRequestState, never()).reset();
        }
    }

    /**
     * An unexpected exception thrown while handling a heartbeat response (successful) or a heartbeat
     * request failure must not be lost (the callback runs on a future stage nobody observes). In both
     * cases it must be logged, reach the application as an error event and fail the member.
     */
    @ParameterizedTest(name = "successfulResponse={0}, handlingError={1}")
    @MethodSource("provideResponseAndErrors")
    public void testUnexpectedErrorHandlingHeartbeatIsFatal(final boolean successfulResponse, final Throwable handlingError) {
        try (
            final MockedConstruction<HeartbeatRequestState> heartbeatRequestStateMockedConstruction = mockConstruction(
                HeartbeatRequestState.class,
                (mock, context) -> when(mock.canSendRequest(time.milliseconds())).thenReturn(true));
            final MockedConstruction<StreamsGroupHeartbeatRequestManager.HeartbeatState> heartbeatStateMockedConstruction = mockConstruction(
                StreamsGroupHeartbeatRequestManager.HeartbeatState.class);
            final LogCaptureAppender logAppender = LogCaptureAppender.createAndRegister(StreamsGroupHeartbeatRequestManager.class)
        ) {
            final StreamsGroupHeartbeatRequestManager heartbeatRequestManager = createStreamsGroupHeartbeatRequestManager();
            final StreamsGroupHeartbeatRequestManager.HeartbeatState heartbeatState = heartbeatStateMockedConstruction.constructed().get(0);

            completeHeartbeatThrowingWhileHandling(heartbeatRequestManager, successfulResponse, handlingError);

            assertErrorLogged(logAppender, "Unexpected error while handling StreamsGroupHeartbeatRequest");
            assertErrorEventCause(handlingError);
            verify(membershipManager).transitionToFatal();
            verify(membershipManager).onFatalHeartbeatFailure(false);
            // The unexpected error resets the heartbeat state. On a request failure, onFailure has
            // already reset it before throwing.
            verify(heartbeatState, times(successfulResponse ? 1 : 2)).reset();
        }
    }

    /**
     * If failing the member throws too (e.g. the member cannot transition to FATAL from its current
     * state), the original error must still reach the application, and the second error must be logged.
     */
    @Test
    public void testUnexpectedErrorWhileFailingMemberIsLogged() {
        try (
            final MockedConstruction<HeartbeatRequestState> heartbeatRequestStateMockedConstruction = mockConstruction(
                HeartbeatRequestState.class,
                (mock, context) -> when(mock.canSendRequest(time.milliseconds())).thenReturn(true));
            final MockedConstruction<StreamsGroupHeartbeatRequestManager.HeartbeatState> heartbeatStateMockedConstruction = mockConstruction(
                StreamsGroupHeartbeatRequestManager.HeartbeatState.class);
            final LogCaptureAppender logAppender = LogCaptureAppender.createAndRegister(StreamsGroupHeartbeatRequestManager.class)
        ) {
            final StreamsGroupHeartbeatRequestManager heartbeatRequestManager = createStreamsGroupHeartbeatRequestManager();
            final IllegalStateException handlingError = new IllegalStateException("error handling heartbeat");
            doThrow(new IllegalStateException("Invalid state transition from FENCED to FATAL"))
                .when(membershipManager).transitionToFatal();

            completeHeartbeatThrowingWhileHandling(heartbeatRequestManager, true, handlingError);

            assertErrorLogged(logAppender, "Unexpected error while handling StreamsGroupHeartbeatRequest");
            assertErrorLogged(logAppender, "Unexpected error while failing the member");
            assertErrorEventCause(handlingError);
            verify(membershipManager).transitionToFatal();
            verify(membershipManager, never()).onFatalHeartbeatFailure(false);
        }
    }

    private static Stream<Arguments> provideResponseAndErrors() {
        return Stream.of(
            Arguments.of(true, new IllegalStateException("error handling heartbeat")),
            Arguments.of(false, new IllegalStateException("error handling heartbeat")),
            Arguments.of(true, new StackOverflowError("error handling heartbeat")),
            Arguments.of(false, new StackOverflowError("error handling heartbeat")));
    }

    private static void assertErrorLogged(final LogCaptureAppender logAppender, final String expectedMessage) {
        assertTrue(logAppender.getMessages(Level.ERROR).stream().anyMatch(m -> m.contains(expectedMessage)),
            "Missing expected ERROR log containing: " + expectedMessage);
    }

    /**
     * Verifies that a single error event was propagated to the application, wrapping the given cause.
     */
    private void assertErrorEventCause(final Throwable expectedCause) {
        final ArgumentCaptor<ErrorEvent> errorEvent = ArgumentCaptor.forClass(ErrorEvent.class);
        verify(backgroundEventHandler).add(errorEvent.capture());
        assertInstanceOf(KafkaException.class, errorEvent.getValue().error());
        assertSame(expectedCause, errorEvent.getValue().error().getCause());
    }

    /**
     * Sends a heartbeat and completes it with a successful response, or with a request failure, making
     * the handling of it throw the given error.
     */
    private void completeHeartbeatThrowingWhileHandling(final StreamsGroupHeartbeatRequestManager heartbeatRequestManager,
                                                        final boolean successfulResponse,
                                                        final Throwable error) {
        when(coordinatorRequestManager.coordinator()).thenReturn(Optional.of(coordinatorNode));
        // Simulate an unexpected error: make the membership manager throw while handling
        // the successful response or the request failure.
        if (successfulResponse) {
            doThrow(error).when(membershipManager).onHeartbeatSuccess(any());
        } else {
            doThrow(error).when(membershipManager).onRetriableHeartbeatFailure(false);
        }

        final NetworkClientDelegate.PollResult result = heartbeatRequestManager.poll(time.milliseconds());
        assertEquals(1, result.unsentRequests.size());
        final NetworkClientDelegate.UnsentRequest request = result.unsentRequests.get(0);
        if (successfulResponse) {
            request.handler().onComplete(buildClientResponse());
        } else {
            request.handler().onFailure(time.milliseconds(), DisconnectException.INSTANCE);
        }
    }

    @Test
    public void testGroupAuthorizationFailedErrorResponse() {
        try (
            final MockedConstruction<HeartbeatRequestState> heartbeatRequestStateMockedConstruction = mockConstruction(
                HeartbeatRequestState.class,
                (mock, context) -> when(mock.canSendRequest(time.milliseconds())).thenReturn(true));
            final MockedConstruction<StreamsGroupHeartbeatRequestManager.HeartbeatState> heartbeatStateMockedConstruction = mockConstruction(
                StreamsGroupHeartbeatRequestManager.HeartbeatState.class);
            final LogCaptureAppender logAppender = LogCaptureAppender.createAndRegister(StreamsGroupHeartbeatRequestManager.class)
        ) {
            final StreamsGroupHeartbeatRequestManager heartbeatRequestManager = createStreamsGroupHeartbeatRequestManager();
            final StreamsGroupHeartbeatRequestManager.HeartbeatState heartbeatState = heartbeatStateMockedConstruction.constructed().get(0);
            when(coordinatorRequestManager.coordinator()).thenReturn(Optional.of(coordinatorNode));
            when(membershipManager.groupId()).thenReturn(GROUP_ID);

            final NetworkClientDelegate.PollResult result = heartbeatRequestManager.poll(time.milliseconds());

            assertEquals(1, result.unsentRequests.size());
            final NetworkClientDelegate.UnsentRequest networkRequest = result.unsentRequests.get(0);
            final ClientResponse response = buildClientErrorResponse(Errors.GROUP_AUTHORIZATION_FAILED, "message");
            networkRequest.handler().onComplete(response);
            assertTrue(logAppender.getMessages(Level.ERROR).stream()
                .anyMatch(m -> m.contains("StreamsGroupHeartbeatRequest failed due to group authorization failure: " +
                    "Not authorized to access group: " + GROUP_ID)));
            verify(heartbeatState).reset();
            ArgumentCaptor<ErrorEvent> errorEvent = ArgumentCaptor.forClass(ErrorEvent.class);
            verify(backgroundEventHandler).add(errorEvent.capture());
            assertEquals(
                GroupAuthorizationException.forGroupId(GROUP_ID).getMessage(),
                errorEvent.getValue().error().getMessage()
            );
            assertInstanceOf(GroupAuthorizationException.class, errorEvent.getValue().error());
            verify(membershipManager).transitionToFatal();
            verify(membershipManager).onFatalHeartbeatFailure(false);
        }
    }

    @Test
    public void testTopicAuthorizationFailedErrorResponse() {
        try (
            final MockedConstruction<HeartbeatRequestState> heartbeatRequestStateMockedConstruction = mockConstruction(
                HeartbeatRequestState.class,
                (mock, context) -> when(mock.canSendRequest(time.milliseconds())).thenReturn(true));
            final MockedConstruction<StreamsGroupHeartbeatRequestManager.HeartbeatState> heartbeatStateMockedConstruction = mockConstruction(
                StreamsGroupHeartbeatRequestManager.HeartbeatState.class);
            final LogCaptureAppender logAppender = LogCaptureAppender.createAndRegister(StreamsGroupHeartbeatRequestManager.class)
        ) {
            final StreamsGroupHeartbeatRequestManager heartbeatRequestManager = createStreamsGroupHeartbeatRequestManager();
            final StreamsGroupHeartbeatRequestManager.HeartbeatState heartbeatState = heartbeatStateMockedConstruction.constructed().get(0);
            when(coordinatorRequestManager.coordinator()).thenReturn(Optional.of(coordinatorNode));
            when(membershipManager.state()).thenReturn(MemberState.STABLE);
            when(membershipManager.memberId()).thenReturn(MEMBER_ID);

            final NetworkClientDelegate.PollResult result = heartbeatRequestManager.poll(time.milliseconds());

            assertEquals(1, result.unsentRequests.size());
            final NetworkClientDelegate.UnsentRequest networkRequest = result.unsentRequests.get(0);
            final String errorMessage = "message";
            final ClientResponse response = buildClientErrorResponse(Errors.TOPIC_AUTHORIZATION_FAILED, errorMessage);
            networkRequest.handler().onComplete(response);
            assertTrue(logAppender.getMessages(Level.ERROR).stream()
                .anyMatch(m -> m.contains("StreamsGroupHeartbeatRequest failed for member " + MEMBER_ID +
                    " with state " + MemberState.STABLE + " due to " + Errors.TOPIC_AUTHORIZATION_FAILED + ": " +
                    errorMessage)));
            verify(heartbeatState).reset();
            ArgumentCaptor<ErrorEvent> errorEvent = ArgumentCaptor.forClass(ErrorEvent.class);
            verify(backgroundEventHandler).add(errorEvent.capture());
            assertEquals(Errors.TOPIC_AUTHORIZATION_FAILED.message(), errorEvent.getValue().error().getMessage());
            assertInstanceOf(TopicAuthorizationException.class, errorEvent.getValue().error());
            verify(membershipManager).onFatalHeartbeatFailure(false);
        }
    }

    @ParameterizedTest
    @EnumSource(
        value = Errors.class,
        names = {
            "INVALID_REQUEST",
            "GROUP_MAX_SIZE_REACHED",
            "UNRELEASED_INSTANCE_ID",
            "UNSUPPORTED_VERSION",
            "STREAMS_INVALID_TOPOLOGY",
            "STREAMS_INVALID_TOPOLOGY_EPOCH",
            "STREAMS_TOPOLOGY_FENCED"
        }
    )
    public void testKnownFatalErrorResponse(final Errors error) {
        try (
            final MockedConstruction<HeartbeatRequestState> heartbeatRequestStateMockedConstruction = mockConstruction(
                HeartbeatRequestState.class,
                (mock, context) -> when(mock.canSendRequest(time.milliseconds())).thenReturn(true));
            final MockedConstruction<StreamsGroupHeartbeatRequestManager.HeartbeatState> heartbeatStateMockedConstruction = mockConstruction(
                StreamsGroupHeartbeatRequestManager.HeartbeatState.class);
            final LogCaptureAppender logAppender = LogCaptureAppender.createAndRegister(StreamsGroupHeartbeatRequestManager.class)
        ) {
            final StreamsGroupHeartbeatRequestManager heartbeatRequestManager = createStreamsGroupHeartbeatRequestManager();
            final StreamsGroupHeartbeatRequestManager.HeartbeatState heartbeatState = heartbeatStateMockedConstruction.constructed().get(0);
            when(coordinatorRequestManager.coordinator()).thenReturn(Optional.of(coordinatorNode));

            final NetworkClientDelegate.PollResult result = heartbeatRequestManager.poll(time.milliseconds());

            assertEquals(1, result.unsentRequests.size());
            final NetworkClientDelegate.UnsentRequest networkRequest = result.unsentRequests.get(0);
            final String errorMessageInResponse = "message";
            final ClientResponse response = buildClientErrorResponse(error, errorMessageInResponse);
            networkRequest.handler().onComplete(response);
            verify(heartbeatState).reset();
            ArgumentCaptor<ErrorEvent> errorEvent = ArgumentCaptor.forClass(ErrorEvent.class);
            verify(backgroundEventHandler).add(errorEvent.capture());
            if (error == Errors.UNSUPPORTED_VERSION) {
                final String errorMessage = "The cluster does not support the STREAMS group " +
                    "protocol or does not support the versions of the STREAMS group protocol used by this client " +
                    "(used versions: " + StreamsGroupHeartbeatRequestData.LOWEST_SUPPORTED_VERSION + " to " +
                    StreamsGroupHeartbeatRequestData.HIGHEST_SUPPORTED_VERSION + ").";
                assertTrue(logAppender.getMessages(Level.ERROR).stream()
                    .anyMatch(m -> m.contains("StreamsGroupHeartbeatRequest failed due to " +
                        error + ": " + errorMessage)));
                assertEquals(errorMessage, errorEvent.getValue().error().getMessage());
            } else {
                assertTrue(logAppender.getMessages(Level.ERROR).stream()
                    .anyMatch(m -> m.contains("StreamsGroupHeartbeatRequest failed due to " +
                        error + ": " + errorMessageInResponse)));
                assertEquals(errorMessageInResponse, errorEvent.getValue().error().getMessage());
            }
            assertInstanceOf(error.exception().getClass(), errorEvent.getValue().error());
            verify(membershipManager).transitionToFatal();
            verify(membershipManager).onFatalHeartbeatFailure(false);
        }
    }

    @Test
    public void testFencedInstanceIdErrorResponse() {
        try (
            final MockedConstruction<HeartbeatRequestState> heartbeatRequestStateMockedConstruction = mockConstruction(
                HeartbeatRequestState.class,
                (mock, context) -> when(mock.canSendRequest(time.milliseconds())).thenReturn(true));
            final MockedConstruction<StreamsGroupHeartbeatRequestManager.HeartbeatState> heartbeatStateMockedConstruction =
                mockConstruction(StreamsGroupHeartbeatRequestManager.HeartbeatState.class);
            final LogCaptureAppender logAppender = LogCaptureAppender.createAndRegister(StreamsGroupHeartbeatRequestManager.class)
        ) {
            final StreamsGroupHeartbeatRequestManager heartbeatRequestManager = createStreamsGroupHeartbeatRequestManager();
            final StreamsGroupHeartbeatRequestManager.HeartbeatState heartbeatState =
                heartbeatStateMockedConstruction.constructed().get(0);
            when(coordinatorRequestManager.coordinator()).thenReturn(Optional.of(coordinatorNode));
            when(membershipManager.groupInstanceId()).thenReturn(Optional.of(INSTANCE_ID));

            final NetworkClientDelegate.PollResult result = heartbeatRequestManager.poll(time.milliseconds());

            assertEquals(1, result.unsentRequests.size());
            final NetworkClientDelegate.UnsentRequest networkRequest = result.unsentRequests.get(0);
            final String errorMessage = "message";
            final ClientResponse response = buildClientErrorResponse(Errors.FENCED_INSTANCE_ID, errorMessage);

            networkRequest.handler().onComplete(response);

            assertTrue(logAppender.getMessages(Level.ERROR).stream()
                .anyMatch(m -> m.contains("StreamsGroupHeartbeatRequest failed because instance id " +
                    INSTANCE_ID + " is fenced: " + errorMessage + ". Check for another Streams instance using " +
                    "the same group instance id.")));
            verify(heartbeatState).reset();

            ArgumentCaptor<ErrorEvent> errorEvent = ArgumentCaptor.forClass(ErrorEvent.class);
            verify(backgroundEventHandler).add(errorEvent.capture());
            assertEquals(errorMessage, errorEvent.getValue().error().getMessage());
            assertInstanceOf(Errors.FENCED_INSTANCE_ID.exception().getClass(), errorEvent.getValue().error());

            verify(membershipManager).transitionToFatal();
            verify(membershipManager).onFatalHeartbeatFailure(false);
        }
    }

    @ParameterizedTest
    @EnumSource(
        value = Errors.class,
        names = {"FENCED_MEMBER_EPOCH", "UNKNOWN_MEMBER_ID"}
    )
    public void testFencedMemberOrUnknownMemberIdErrorResponse(final Errors error) {
        try (
            final MockedConstruction<HeartbeatRequestState> heartbeatRequestStateMockedConstruction = mockConstruction(
                HeartbeatRequestState.class,
                (mock, context) -> when(mock.canSendRequest(time.milliseconds())).thenReturn(true));
            final MockedConstruction<StreamsGroupHeartbeatRequestManager.HeartbeatState> heartbeatStateMockedConstruction = mockConstruction(
                StreamsGroupHeartbeatRequestManager.HeartbeatState.class)
        ) {
            final StreamsGroupHeartbeatRequestManager heartbeatRequestManager = createStreamsGroupHeartbeatRequestManager();
            final StreamsGroupHeartbeatRequestManager.HeartbeatState heartbeatState = heartbeatStateMockedConstruction.constructed().get(0);
            final HeartbeatRequestState heartbeatRequestState = heartbeatRequestStateMockedConstruction.constructed().get(0);
            when(coordinatorRequestManager.coordinator()).thenReturn(Optional.of(coordinatorNode));

            final NetworkClientDelegate.PollResult result = heartbeatRequestManager.poll(time.milliseconds());

            assertEquals(1, result.unsentRequests.size());
            final NetworkClientDelegate.UnsentRequest networkRequest = result.unsentRequests.get(0);
            final String errorMessage = "message";
            final ClientResponse response = buildClientErrorResponse(error, errorMessage);
            networkRequest.handler().onComplete(response);
            verify(heartbeatState).reset();
            verify(heartbeatRequestState).reset();
            verify(membershipManager).onFenced();
            verify(membershipManager).onFatalHeartbeatFailure(false);
        }
    }

    @ParameterizedTest
    @MethodSource("provideOtherErrors")
    public void testOtherErrorResponse(final Errors error) {
        try (
            final MockedConstruction<HeartbeatRequestState> heartbeatRequestStateMockedConstruction = mockConstruction(
                HeartbeatRequestState.class,
                (mock, context) -> when(mock.canSendRequest(time.milliseconds())).thenReturn(true));
            final MockedConstruction<StreamsGroupHeartbeatRequestManager.HeartbeatState> heartbeatStateMockedConstruction = mockConstruction(
                StreamsGroupHeartbeatRequestManager.HeartbeatState.class);
            final LogCaptureAppender logAppender = LogCaptureAppender.createAndRegister(StreamsGroupHeartbeatRequestManager.class)
        ) {
            final StreamsGroupHeartbeatRequestManager heartbeatRequestManager = createStreamsGroupHeartbeatRequestManager();
            final StreamsGroupHeartbeatRequestManager.HeartbeatState heartbeatState = heartbeatStateMockedConstruction.constructed().get(0);
            when(coordinatorRequestManager.coordinator()).thenReturn(Optional.of(coordinatorNode));

            final NetworkClientDelegate.PollResult result = heartbeatRequestManager.poll(time.milliseconds());

            assertEquals(1, result.unsentRequests.size());
            final NetworkClientDelegate.UnsentRequest networkRequest = result.unsentRequests.get(0);
            final String errorMessage = "message";
            final ClientResponse response = buildClientErrorResponse(error, errorMessage);
            networkRequest.handler().onComplete(response);
            assertTrue(logAppender.getMessages(Level.ERROR).stream()
                .anyMatch(m -> m.contains("StreamsGroupHeartbeatRequest failed due to unexpected error")));
            verify(heartbeatState).reset();
            ArgumentCaptor<ErrorEvent> errorEvent = ArgumentCaptor.forClass(ErrorEvent.class);
            verify(backgroundEventHandler).add(errorEvent.capture());
            assertEquals(errorMessage, errorEvent.getValue().error().getMessage());
            assertInstanceOf(error.exception().getClass(), errorEvent.getValue().error());
            verify(membershipManager).transitionToFatal();
            verify(membershipManager).onFatalHeartbeatFailure(false);
        }
    }

    @ParameterizedTest
    @EnumSource(
        value = Errors.class,
        names = {"UNKNOWN_MEMBER_ID", "FENCED_MEMBER_EPOCH", "GROUP_ID_NOT_FOUND", "GROUP_AUTHORIZATION_FAILED",
            "NOT_COORDINATOR", "UNSUPPORTED_VERSION"}
    )
    public void testErrorInLeaveResponseDoesNotAffectCurrentMembership(final Errors error) {
        final StreamsGroupHeartbeatRequestManager heartbeatRequestManager = createStreamsGroupHeartbeatRequestManager();
        when(coordinatorRequestManager.coordinator()).thenReturn(Optional.of(coordinatorNode));
        when(membershipManager.state()).thenReturn(MemberState.LEAVING);
        when(membershipManager.memberEpoch()).thenReturn(LEAVE_GROUP_MEMBER_EPOCH);
        final NetworkClientDelegate.UnsentRequest leaveRequest =
            heartbeatRequestManager.poll(time.milliseconds()).unsentRequests.get(0);

        // The member subscribes again before the response to the leave arrives.
        when(membershipManager.state()).thenReturn(MemberState.JOINING);
        when(membershipManager.memberEpoch()).thenReturn(0);
        when(membershipManager.shouldHeartbeatNow()).thenReturn(true);
        leaveRequest.handler().onComplete(buildClientErrorResponse(error, "message"));

        verify(membershipManager).onFatalHeartbeatFailure(true);
        verify(membershipManager, never()).onFenced();
        verify(membershipManager, never()).transitionToFatal();
        verify(backgroundEventHandler, never()).add(any());
        verify(coordinatorRequestManager, never()).markCoordinatorUnknown(any(), anyLong());
        // The leave is no longer in flight, so the member can send its join.
        assertEquals(1, heartbeatRequestManager.poll(time.milliseconds()).unsentRequests.size());
    }

    @ParameterizedTest
    @EnumSource(
        value = Errors.class,
        names = {"NONE", "UNKNOWN_MEMBER_ID", "GROUP_ID_NOT_FOUND", "NOT_COORDINATOR"}
    )
    public void testLeaveResponseAfterJoinIsSentDoesNotAffectJoin(final Errors error) {
        final StreamsGroupHeartbeatRequestManager heartbeatRequestManager = createStreamsGroupHeartbeatRequestManager();
        when(coordinatorRequestManager.coordinator()).thenReturn(Optional.of(coordinatorNode));
        when(membershipManager.state()).thenReturn(MemberState.LEAVING);
        when(membershipManager.memberEpoch()).thenReturn(LEAVE_GROUP_MEMBER_EPOCH);
        final NetworkClientDelegate.UnsentRequest leaveRequest =
            heartbeatRequestManager.poll(time.milliseconds()).unsentRequests.get(0);

        // The first unsubscribe times out. The member subscribes and unsubscribes
        // again while the first leave request is still in flight.
        final NetworkClientDelegate.UnsentRequest latestLeaveRequest =
            heartbeatRequestManager.poll(time.milliseconds()).unsentRequests.get(0);
        latestLeaveRequest.handler().onComplete(buildClientLeaveResponse());

        when(membershipManager.state()).thenReturn(MemberState.JOINING);
        when(membershipManager.memberEpoch()).thenReturn(0);
        when(membershipManager.shouldHeartbeatNow()).thenReturn(true);
        assertEquals(1, heartbeatRequestManager.poll(time.milliseconds()).unsentRequests.size());

        leaveRequest.handler().onComplete(error == Errors.NONE
            ? buildClientLeaveResponse()
            : buildClientErrorResponse(error, "message"));

        assertEquals(0, heartbeatRequestManager.poll(time.milliseconds()).unsentRequests.size());
        verify(membershipManager).onHeartbeatSuccess(any());
        verify(membershipManager, never()).onFenced();
        verify(membershipManager, never()).transitionToFatal();
        verify(membershipManager, never()).onFatalHeartbeatFailure(anyBoolean());
        verify(backgroundEventHandler, never()).add(any());
    }

    @ParameterizedTest
    @CsvSource({
        "NONE, false",
        "GROUP_ID_NOT_FOUND, false",
        "UNKNOWN_MEMBER_ID, false",
        "NONE, true",
        "GROUP_ID_NOT_FOUND, true",
        "UNKNOWN_MEMBER_ID, true"
    })
    public void testSupersededHeartbeatResponseDoesNotAffectMembership(final Errors error, final boolean joinSent) {
        final StreamsGroupHeartbeatRequestManager heartbeatRequestManager = createStreamsGroupHeartbeatRequestManager();
        when(coordinatorRequestManager.coordinator()).thenReturn(Optional.of(coordinatorNode));
        when(membershipManager.state()).thenReturn(MemberState.STABLE);
        when(membershipManager.memberEpoch()).thenReturn(MEMBER_EPOCH);
        when(membershipManager.shouldHeartbeatNow()).thenReturn(true);
        final NetworkClientDelegate.UnsentRequest heartbeatRequest =
            heartbeatRequestManager.poll(time.milliseconds()).unsentRequests.get(0);

        when(membershipManager.state()).thenReturn(MemberState.LEAVING);
        when(membershipManager.memberEpoch()).thenReturn(LEAVE_GROUP_MEMBER_EPOCH);
        final NetworkClientDelegate.UnsentRequest leaveRequest =
            heartbeatRequestManager.poll(time.milliseconds()).unsentRequests.get(0);
        if (joinSent) {
            leaveRequest.handler().onComplete(buildClientLeaveResponse());
            when(membershipManager.state()).thenReturn(MemberState.JOINING);
            when(membershipManager.memberEpoch()).thenReturn(0);
            assertEquals(1, heartbeatRequestManager.poll(time.milliseconds()).unsentRequests.size());
        } else {
            when(membershipManager.state()).thenReturn(MemberState.UNSUBSCRIBED);
        }

        heartbeatRequest.handler().onComplete(error == Errors.NONE
            ? buildClientResponse()
            : buildClientErrorResponse(error, "message"));

        // When joinSent is true, the only success callback comes from the leave response.
        verify(membershipManager, times(joinSent ? 1 : 0)).onHeartbeatSuccess(any());
        verify(membershipManager, never()).onFenced();
        verify(membershipManager, never()).transitionToFatal();
        verify(membershipManager, never()).onFatalHeartbeatFailure(anyBoolean());
        verify(backgroundEventHandler, never()).add(any());
        verify(coordinatorRequestManager, never()).markCoordinatorUnknown(any(), anyLong());

        // The newer leave or join remains in flight after the old heartbeat completes.
        if (!joinSent) {
            when(membershipManager.state()).thenReturn(MemberState.JOINING);
            when(membershipManager.memberEpoch()).thenReturn(0);
        }
        assertEquals(0, heartbeatRequestManager.poll(time.milliseconds()).unsentRequests.size());
        if (!joinSent) {
            leaveRequest.handler().onComplete(buildClientLeaveResponse());
            assertEquals(1, heartbeatRequestManager.poll(time.milliseconds()).unsentRequests.size());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testSupersededHeartbeatFailureDoesNotAffectLeave(final boolean olderRequestIsLeave) {
        final StreamsGroupHeartbeatRequestManager heartbeatRequestManager = createStreamsGroupHeartbeatRequestManager();
        when(coordinatorRequestManager.coordinator()).thenReturn(Optional.of(coordinatorNode));
        when(membershipManager.state()).thenReturn(olderRequestIsLeave ? MemberState.LEAVING : MemberState.STABLE);
        when(membershipManager.memberEpoch()).thenReturn(olderRequestIsLeave ? LEAVE_GROUP_MEMBER_EPOCH : MEMBER_EPOCH);
        when(membershipManager.shouldHeartbeatNow()).thenReturn(true);
        final NetworkClientDelegate.UnsentRequest olderRequest =
            heartbeatRequestManager.poll(time.milliseconds()).unsentRequests.get(0);

        when(membershipManager.state()).thenReturn(MemberState.LEAVING);
        when(membershipManager.memberEpoch()).thenReturn(LEAVE_GROUP_MEMBER_EPOCH);
        final NetworkClientDelegate.UnsentRequest leaveRequest =
            heartbeatRequestManager.poll(time.milliseconds()).unsentRequests.get(0);
        when(membershipManager.state()).thenReturn(MemberState.JOINING);
        when(membershipManager.memberEpoch()).thenReturn(0);
        olderRequest.handler().onFailure(time.milliseconds(), DisconnectException.INSTANCE);

        verify(membershipManager, never()).onRetriableHeartbeatFailure(anyBoolean());
        verify(membershipManager, never()).onFatalHeartbeatFailure(anyBoolean());
        verify(membershipManager, never()).transitionToFatal();
        verify(backgroundEventHandler, never()).add(any());
        verify(coordinatorRequestManager, never()).markCoordinatorUnknown(any(), anyLong());
        assertEquals(0, heartbeatRequestManager.poll(time.milliseconds()).unsentRequests.size());

        leaveRequest.handler().onComplete(buildClientLeaveResponse());
        assertEquals(1, heartbeatRequestManager.poll(time.milliseconds()).unsentRequests.size());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testFailureOfHeartbeatSentBeforeLeaveIsNotTreatedAsLeaveFailure(final boolean disconnected) {
        try (
            final MockedConstruction<HeartbeatRequestState> ignored = mockConstruction(
                HeartbeatRequestState.class,
                (mock, context) -> when(mock.canSendRequest(time.milliseconds())).thenReturn(true))
        ) {
            final StreamsGroupHeartbeatRequestManager heartbeatRequestManager = createStreamsGroupHeartbeatRequestManager();
            when(coordinatorRequestManager.coordinator()).thenReturn(Optional.of(coordinatorNode));
            when(membershipManager.memberEpoch()).thenReturn(MEMBER_EPOCH);

            final NetworkClientDelegate.PollResult result = heartbeatRequestManager.poll(time.milliseconds());
            assertEquals(1, result.unsentRequests.size());
            final NetworkClientDelegate.UnsentRequest heartbeatRequest = result.unsentRequests.get(0);

            // The leave epoch is set, but the leave request has not been sent yet.
            lenient().when(membershipManager.memberEpoch()).thenReturn(LEAVE_GROUP_MEMBER_EPOCH);
            if (disconnected) {
                heartbeatRequest.handler().onFailure(time.milliseconds(), DisconnectException.INSTANCE);
                verify(membershipManager).onRetriableHeartbeatFailure(false);
            } else {
                heartbeatRequest.handler().onComplete(buildClientErrorResponse(Errors.UNKNOWN_MEMBER_ID, "message"));
                verify(membershipManager).onFenced();
                verify(membershipManager).onFatalHeartbeatFailure(false);
            }
            verify(membershipManager, never()).onRetriableHeartbeatFailure(true);
            verify(membershipManager, never()).onFatalHeartbeatFailure(true);
        }
    }

    private static Stream<Arguments> provideOtherErrors() {
        final Set<Errors> consideredErrors = Set.of(
            Errors.NONE,
            Errors.NOT_COORDINATOR,
            Errors.COORDINATOR_NOT_AVAILABLE,
            Errors.COORDINATOR_LOAD_IN_PROGRESS,
            Errors.GROUP_AUTHORIZATION_FAILED,
            Errors.TOPIC_AUTHORIZATION_FAILED,
            Errors.INVALID_REQUEST,
            Errors.GROUP_MAX_SIZE_REACHED,
            Errors.FENCED_MEMBER_EPOCH,
            Errors.FENCED_INSTANCE_ID,
            Errors.UNKNOWN_MEMBER_ID,
            Errors.UNRELEASED_INSTANCE_ID,
            Errors.UNSUPPORTED_VERSION,
            Errors.STREAMS_INVALID_TOPOLOGY,
            Errors.STREAMS_INVALID_TOPOLOGY_EPOCH,
            Errors.STREAMS_TOPOLOGY_FENCED);
        return Arrays.stream(Errors.values())
            .filter(error -> !consideredErrors.contains(error))
            .map(Arguments::of);
    }

    @Test
    public void testPollOnCloseWhenIsNotLeaving() {
        final StreamsGroupHeartbeatRequestManager heartbeatRequestManager = createStreamsGroupHeartbeatRequestManager();

        NetworkClientDelegate.PollResult result = heartbeatRequestManager.pollOnClose(time.milliseconds());

        assertEquals(NetworkClientDelegate.PollResult.EMPTY, result);
    }

    @Test
    public void testPollOnCloseWhenIsLeaving() {
        final StreamsGroupHeartbeatRequestManager heartbeatRequestManager = createStreamsGroupHeartbeatRequestManager();
        when(membershipManager.isLeavingGroup()).thenReturn(true);
        when(membershipManager.groupId()).thenReturn(GROUP_ID);
        when(membershipManager.memberId()).thenReturn(MEMBER_ID);
        when(membershipManager.memberEpoch()).thenReturn(LEAVE_GROUP_MEMBER_EPOCH);

        NetworkClientDelegate.PollResult result = heartbeatRequestManager.pollOnClose(time.milliseconds());

        assertEquals(1, result.unsentRequests.size());
        final NetworkClientDelegate.UnsentRequest networkRequest = result.unsentRequests.get(0);
        StreamsGroupHeartbeatRequest streamsRequest = (StreamsGroupHeartbeatRequest) networkRequest.requestBuilder().build();
        assertEquals(GROUP_ID, streamsRequest.data().groupId());
        assertEquals(MEMBER_ID, streamsRequest.data().memberId());
        assertEquals(LEAVE_GROUP_MEMBER_EPOCH, streamsRequest.data().memberEpoch());
    }

    @ParameterizedTest
    @EnumSource(value = CloseOptions.GroupMembershipOperation.class, names = {"DEFAULT", "REMAIN_IN_GROUP"})
    public void testPollOnCloseWhenStaticMemberIsLeaving(final CloseOptions.GroupMembershipOperation operation) {
        final StreamsGroupHeartbeatRequestManager heartbeatRequestManager = createStreamsGroupHeartbeatRequestManager();
        when(membershipManager.isLeavingGroup()).thenReturn(true);
        when(membershipManager.leaveGroupOperation()).thenReturn(operation);
        when(membershipManager.groupId()).thenReturn(GROUP_ID);
        when(membershipManager.groupInstanceId()).thenReturn(Optional.of(INSTANCE_ID));
        when(membershipManager.shouldSkipLeaveHeartbeat()).thenCallRealMethod();
        when(membershipManager.memberId()).thenReturn(MEMBER_ID);
        when(membershipManager.memberEpoch()).thenReturn(LEAVE_GROUP_STATIC_MEMBER_EPOCH);

        NetworkClientDelegate.PollResult result = heartbeatRequestManager.pollOnClose(time.milliseconds());

        assertEquals(1, result.unsentRequests.size());
        final NetworkClientDelegate.UnsentRequest networkRequest = result.unsentRequests.get(0);
        StreamsGroupHeartbeatRequest streamsRequest =
            (StreamsGroupHeartbeatRequest) networkRequest.requestBuilder().build();

        assertEquals(GROUP_ID, streamsRequest.data().groupId());
        assertEquals(MEMBER_ID, streamsRequest.data().memberId());
        assertEquals(LEAVE_GROUP_STATIC_MEMBER_EPOCH, streamsRequest.data().memberEpoch());
        assertEquals(INSTANCE_ID, streamsRequest.data().instanceId());
    }

    @Test
    public void testMaximumTimeToWaitPollTimerExpired() {
        try (
            final MockedConstruction<Timer> timerMockedConstruction =
                mockConstruction(Timer.class, (mock, context) -> when(mock.isExpired()).thenReturn(true));
            final MockedConstruction<HeartbeatRequestState> heartbeatRequestStateMockedConstruction = mockConstruction(
                HeartbeatRequestState.class,
                (mock, context) -> when(mock.requestInFlight()).thenReturn(false))
        ) {
            final StreamsGroupHeartbeatRequestManager heartbeatRequestManager = createStreamsGroupHeartbeatRequestManager();
            final Timer pollTimer = timerMockedConstruction.constructed().get(0);
            time.sleep(1234);

            final long maximumTimeToWait = heartbeatRequestManager.maximumTimeToWait(time.milliseconds());

            assertEquals(0, maximumTimeToWait);
            verify(pollTimer).update(time.milliseconds());
        }
    }

    @Test
    public void testMaximumTimeToWaitWhenHeartbeatShouldBeSentImmediately() {
        try (
            final MockedConstruction<Timer> timerMockedConstruction = mockConstruction(Timer.class);
            final MockedConstruction<HeartbeatRequestState> heartbeatRequestStateMockedConstruction = mockConstruction(
                HeartbeatRequestState.class,
                (mock, context) -> when(mock.requestInFlight()).thenReturn(false))
        ) {
            final StreamsGroupHeartbeatRequestManager heartbeatRequestManager = createStreamsGroupHeartbeatRequestManager();
            final Timer pollTimer = timerMockedConstruction.constructed().get(0);
            when(coordinatorRequestManager.coordinator()).thenReturn(Optional.of(coordinatorNode));
            when(membershipManager.shouldNotWaitForHeartbeatInterval()).thenReturn(true);
            time.sleep(1234);

            final long maximumTimeToWait = heartbeatRequestManager.maximumTimeToWait(time.milliseconds());

            assertEquals(0, maximumTimeToWait);
            verify(pollTimer).update(time.milliseconds());
        }
    }

    @ParameterizedTest
    @CsvSource({"true, false", "false, false", "true, true"})
    public void testMaximumTimeToWaitWhenHeartbeatShouldBeNotSentImmediately(final boolean isRequestInFlight,
                                                                             final boolean shouldNotWaitForHeartbeatInterval) {
        final long remainingMs = 12L;
        final long timeToNextHeartbeatMs = 6L;
        try (
            final MockedConstruction<Timer> timerMockedConstruction =
                mockConstruction(Timer.class, (mock, context) -> when(mock.remainingMs()).thenReturn(remainingMs));
            final MockedConstruction<HeartbeatRequestState> heartbeatRequestStateMockedConstruction = mockConstruction(
                HeartbeatRequestState.class,
                (mock, context) -> {
                    when(mock.requestInFlight()).thenReturn(isRequestInFlight);
                    when(mock.timeToNextHeartbeatMs(anyLong())).thenReturn(timeToNextHeartbeatMs);
                })
        ) {
            final StreamsGroupHeartbeatRequestManager heartbeatRequestManager = createStreamsGroupHeartbeatRequestManager();
            final Timer pollTimer = timerMockedConstruction.constructed().get(0);
            when(coordinatorRequestManager.coordinator()).thenReturn(Optional.of(coordinatorNode));
            when(membershipManager.shouldNotWaitForHeartbeatInterval()).thenReturn(shouldNotWaitForHeartbeatInterval);
            time.sleep(1234);

            final long maximumTimeToWait = heartbeatRequestManager.maximumTimeToWait(time.milliseconds());

            assertEquals(timeToNextHeartbeatMs, maximumTimeToWait);
            verify(pollTimer).update(time.milliseconds());
        }
    }

    @ParameterizedTest
    @CsvSource({"12, 5", "10, 6"})
    public void testMaximumTimeToWaitSelectingMinimumWaitTime(final long remainingMs,
                                                              final long timeToNextHeartbeatMs) {
        try (
            final MockedConstruction<Timer> timerMockedConstruction =
                mockConstruction(Timer.class, (mock, context) -> when(mock.remainingMs()).thenReturn(remainingMs));
            final MockedConstruction<HeartbeatRequestState> heartbeatRequestStateMockedConstruction = mockConstruction(
                HeartbeatRequestState.class,
                (mock, context) -> when(mock.timeToNextHeartbeatMs(anyLong())).thenReturn(timeToNextHeartbeatMs))
        ) {
            final StreamsGroupHeartbeatRequestManager heartbeatRequestManager = createStreamsGroupHeartbeatRequestManager();
            final Timer pollTimer = timerMockedConstruction.constructed().get(0);
            when(coordinatorRequestManager.coordinator()).thenReturn(Optional.of(coordinatorNode));
            time.sleep(1234);

            final long maximumTimeToWait = heartbeatRequestManager.maximumTimeToWait(time.milliseconds());

            assertEquals(5, maximumTimeToWait);
            verify(pollTimer).update(time.milliseconds());
        }
    }

    @Test
    public void testMaximumTimeToWaitWhenCoordinatorUnknownDoesNotSpin() {
        final long retryBackoffMs = 100L;
        try (
            final MockedConstruction<Timer> timerMockedConstruction = mockConstruction(Timer.class);
            final MockedConstruction<HeartbeatRequestState> heartbeatRequestStateMockedConstruction = mockConstruction(
                HeartbeatRequestState.class,
                (mock, context) -> {
                    when(mock.heartbeatIntervalMs()).thenReturn(0L);
                    when(mock.retryBackoffMs()).thenReturn(retryBackoffMs);
                })
        ) {
            final StreamsGroupHeartbeatRequestManager heartbeatRequestManager = createStreamsGroupHeartbeatRequestManager();
            when(coordinatorRequestManager.coordinator()).thenReturn(Optional.empty());
            time.sleep(1234);

            final long maximumTimeToWait = heartbeatRequestManager.maximumTimeToWait(time.milliseconds());

            assertEquals(retryBackoffMs, maximumTimeToWait);
        }
    }

    @ParameterizedTest
    @CsvSource({"UNSUBSCRIBED, false", "UNSUBSCRIBED, true", "FATAL, false", "FATAL, true"})
    public void testMaximumTimeToWaitWhenNoHeartbeatCanBeSent(final MemberState state,
                                                              final boolean isPollTimerExpired) {
        final StreamsGroupHeartbeatRequestManager heartbeatRequestManager = createStreamsGroupHeartbeatRequestManager();
        when(membershipManager.state()).thenReturn(state);
        time.sleep(isPollTimerExpired ? DEFAULT_MAX_POLL_INTERVAL_MS + 1 : 0);

        assertEquals(Long.MAX_VALUE, heartbeatRequestManager.maximumTimeToWait(time.milliseconds()));
    }

    @ParameterizedTest
    @EnumSource(value = MemberState.class, names = {"FENCED", "STALE"})
    public void testMaximumTimeToWaitWhenHeartbeatIsSkippedDoesNotSpin(final MemberState state) {
        final long retryBackoffMs = 100L;
        try (
            final MockedConstruction<HeartbeatRequestState> heartbeatRequestStateMockedConstruction = mockConstruction(
                HeartbeatRequestState.class,
                (mock, context) -> when(mock.retryBackoffMs()).thenReturn(retryBackoffMs))
        ) {
            final StreamsGroupHeartbeatRequestManager heartbeatRequestManager = createStreamsGroupHeartbeatRequestManager();
            when(membershipManager.state()).thenReturn(state);
            when(coordinatorRequestManager.coordinator()).thenReturn(Optional.of(coordinatorNode));
            when(membershipManager.shouldSkipHeartbeat()).thenReturn(true);

            assertEquals(retryBackoffMs, heartbeatRequestManager.maximumTimeToWait(time.milliseconds()));
        }
    }

    @Test
    public void testResetPollTimer() {
        try (final MockedConstruction<Timer> pollTimerMockedConstruction = mockConstruction(Timer.class)) {
            final StreamsGroupHeartbeatRequestManager heartbeatRequestManager = createStreamsGroupHeartbeatRequestManager();
            final Timer pollTimer = pollTimerMockedConstruction.constructed().get(1);

            heartbeatRequestManager.resetPollTimer(time.milliseconds());
            verify(pollTimer).update(time.milliseconds());
            verify(pollTimer).isExpired();
            verify(pollTimer).reset(DEFAULT_MAX_POLL_INTERVAL_MS);
        }
    }

    @Test
    public void testResetPollTimerWhenExpired() {
        try (final MockedConstruction<Timer> pollTimerMockedConstruction = mockConstruction(Timer.class)) {
            final StreamsGroupHeartbeatRequestManager heartbeatRequestManager = createStreamsGroupHeartbeatRequestManager();
            final Timer pollTimer = pollTimerMockedConstruction.constructed().get(1);

            when(pollTimer.isExpired()).thenReturn(true);
            heartbeatRequestManager.resetPollTimer(time.milliseconds());
            verify(pollTimer).update(time.milliseconds());
            verify(pollTimer).isExpired();
            verify(pollTimer).isExpiredBy();
            verify(membershipManager).memberId();
            verify(membershipManager).maybeRejoinStaleMember();
            verify(pollTimer).reset(DEFAULT_MAX_POLL_INTERVAL_MS);
        }
    }

    @Test
    public void testStreamsRebalanceDataUpdatedOnSuccess() {
        try (
                final MockedConstruction<HeartbeatRequestState> ignored = mockConstruction(
                        HeartbeatRequestState.class,
                        (mock, context) -> when(mock.canSendRequest(time.milliseconds())).thenReturn(true))
        ) {
            final StreamsGroupHeartbeatRequestManager heartbeatRequestManager = createStreamsGroupHeartbeatRequestManager();
            when(coordinatorRequestManager.coordinator()).thenReturn(Optional.of(coordinatorNode));
            when(membershipManager.groupId()).thenReturn(GROUP_ID);
            when(membershipManager.memberId()).thenReturn(MEMBER_ID);
            when(membershipManager.memberEpoch()).thenReturn(MEMBER_EPOCH);
            when(membershipManager.groupInstanceId()).thenReturn(Optional.of(INSTANCE_ID));

            // Initially, heartbeatIntervalMs should be -1
            assertEquals(-1, streamsRebalanceData.heartbeatIntervalMs());
            // The broker returns task.offset.interval.ms and acceptable.recovery.lag (KAFKA-18652)
            // so the client knows how often to report task changelog offsets;
            // the client must store it in StreamsRebalanceData.
            assertEquals(-1, streamsRebalanceData.taskOffsetIntervalMs());
            assertEquals(-1, streamsRebalanceData.acceptableRecoveryLag());

            final NetworkClientDelegate.PollResult result = heartbeatRequestManager.poll(time.milliseconds());
            assertEquals(1, result.unsentRequests.size());

            final NetworkClientDelegate.UnsentRequest networkRequest = result.unsentRequests.get(0);
            final ClientResponse response = buildClientResponse();
            networkRequest.handler().onComplete(response);

            // After successful response, heartbeatIntervalMs should be updated
            assertEquals(RECEIVED_HEARTBEAT_INTERVAL_MS, streamsRebalanceData.heartbeatIntervalMs());
            assertEquals(RECEIVED_TASK_OFFSET_INTERVAL_MS, streamsRebalanceData.taskOffsetIntervalMs());
            assertEquals(RECEIVED_ACCEPTABLE_RECOVERY_LAG, streamsRebalanceData.acceptableRecoveryLag());
        }
    }

    @Test
    public void testStreamsRebalanceDataTopologyPushRequiredSetOnRequiredTrue() {
        try (
            final MockedConstruction<HeartbeatRequestState> ignored = mockConstruction(
                HeartbeatRequestState.class,
                (mock, context) -> when(mock.canSendRequest(time.milliseconds())).thenReturn(true))
        ) {
            final StreamsGroupHeartbeatRequestManager heartbeatRequestManager = createStreamsGroupHeartbeatRequestManager();
            when(coordinatorRequestManager.coordinator()).thenReturn(Optional.of(coordinatorNode));
            when(membershipManager.groupId()).thenReturn(GROUP_ID);
            when(membershipManager.memberId()).thenReturn(MEMBER_ID);
            when(membershipManager.memberEpoch()).thenReturn(MEMBER_EPOCH);
            when(membershipManager.groupInstanceId()).thenReturn(Optional.of(INSTANCE_ID));

            // Push is enabled (wire description present) so the broker's required=true flips the flag.
            streamsRebalanceData.setWireTopologyDescription(
                new StreamsGroupTopologyDescriptionUpdateRequestData.TopologyDescription());
            assertFalse(streamsRebalanceData.topologyPushRequired());

            final NetworkClientDelegate.PollResult result = heartbeatRequestManager.poll(time.milliseconds());
            assertEquals(1, result.unsentRequests.size());

            final NetworkClientDelegate.UnsentRequest networkRequest = result.unsentRequests.get(0);
            networkRequest.handler().onComplete(buildClientResponseWithTopologyRequired(true));

            assertTrue(streamsRebalanceData.topologyPushRequired());
        }
    }

    @Test
    public void testStreamsRebalanceDataTopologyPushRequiredNotClearedOnRequiredFalse() {
        try (
            final MockedConstruction<HeartbeatRequestState> ignored = mockConstruction(
                HeartbeatRequestState.class,
                (mock, context) -> when(mock.canSendRequest(time.milliseconds())).thenReturn(true))
        ) {
            final StreamsGroupHeartbeatRequestManager heartbeatRequestManager = createStreamsGroupHeartbeatRequestManager();
            when(coordinatorRequestManager.coordinator()).thenReturn(Optional.of(coordinatorNode));
            when(membershipManager.groupId()).thenReturn(GROUP_ID);
            when(membershipManager.memberId()).thenReturn(MEMBER_ID);
            when(membershipManager.memberEpoch()).thenReturn(MEMBER_EPOCH);
            when(membershipManager.groupInstanceId()).thenReturn(Optional.of(INSTANCE_ID));

            // Pre-set the flag to true to verify it survives a response that doesn't ask for push
            streamsRebalanceData.setTopologyPushRequired(true);

            final NetworkClientDelegate.PollResult result = heartbeatRequestManager.poll(time.milliseconds());
            assertEquals(1, result.unsentRequests.size());

            final NetworkClientDelegate.UnsentRequest networkRequest = result.unsentRequests.get(0);
            networkRequest.handler().onComplete(buildClientResponseWithTopologyRequired(false));

            assertTrue(streamsRebalanceData.topologyPushRequired());
        }
    }

    private static ConsumerConfig config() {
        return new ConsumerConfig(Map.of(
            ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
            ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
            ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, String.valueOf(DEFAULT_MAX_POLL_INTERVAL_MS),
            ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092"
        ));
    }

    private StreamsGroupHeartbeatRequestManager createStreamsGroupHeartbeatRequestManager() {
        return createStreamsGroupHeartbeatRequestManager(config, membershipManager);
    }

    private StreamsGroupHeartbeatRequestManager createStreamsGroupHeartbeatRequestManager(
        final ConsumerConfig config,
        final StreamsMembershipManager membershipManager
    ) {
        return new StreamsGroupHeartbeatRequestManager(
            LOG_CONTEXT,
            time,
            config,
            coordinatorRequestManager,
            membershipManager,
            backgroundEventHandler,
            metrics,
            streamsRebalanceData
        );
    }

    private ClientResponse buildClientResponse() {
        return new ClientResponse(
            new RequestHeader(ApiKeys.STREAMS_GROUP_HEARTBEAT, (short) 1, "", 1),
            null,
            "-1",
            time.milliseconds(),
            time.milliseconds(),
            false,
            null,
            null,
            new StreamsGroupHeartbeatResponse(
                new StreamsGroupHeartbeatResponseData()
                    .setPartitionsByUserEndpoint(ENDPOINT_TO_PARTITIONS)
                    .setHeartbeatIntervalMs((int) RECEIVED_HEARTBEAT_INTERVAL_MS)
                    .setTaskOffsetIntervalMs(RECEIVED_TASK_OFFSET_INTERVAL_MS)
                    .setAcceptableRecoveryLag(RECEIVED_ACCEPTABLE_RECOVERY_LAG)
            )
        );
    }

    // A successful (non-leave) response carrying specific group-config values.
    private ClientResponse buildClientResponseWithConfig(final int heartbeatIntervalMs,
                                                         final int taskOffsetIntervalMs,
                                                         final long acceptableRecoveryLag) {
        return new ClientResponse(
            new RequestHeader(ApiKeys.STREAMS_GROUP_HEARTBEAT, (short) 1, "", 1),
            null,
            "-1",
            time.milliseconds(),
            time.milliseconds(),
            false,
            null,
            null,
            new StreamsGroupHeartbeatResponse(
                new StreamsGroupHeartbeatResponseData()
                    .setHeartbeatIntervalMs(heartbeatIntervalMs)
                    .setTaskOffsetIntervalMs(taskOffsetIntervalMs)
                    .setAcceptableRecoveryLag(acceptableRecoveryLag)
            )
        );
    }

    // A successful response to a leaving member: memberEpoch is negative and no group configuration is set, so the
    // config fields carry their protocol defaults (as the coordinator sends for a leave).
    private ClientResponse buildClientLeaveResponse() {
        return new ClientResponse(
            new RequestHeader(ApiKeys.STREAMS_GROUP_HEARTBEAT, (short) 1, "", 1),
            null,
            "-1",
            time.milliseconds(),
            time.milliseconds(),
            false,
            null,
            null,
            new StreamsGroupHeartbeatResponse(
                new StreamsGroupHeartbeatResponseData()
                    .setMemberEpoch(-1)
            )
        );
    }

    private ClientResponse buildClientErrorResponse(final Errors error, final String errorMessage) {
        return new ClientResponse(
            new RequestHeader(ApiKeys.STREAMS_GROUP_HEARTBEAT, (short) 1, "", 1),
            null,
            "-1",
            time.milliseconds(),
            time.milliseconds(),
            false,
            null,
            null,
            new StreamsGroupHeartbeatResponse(
                new StreamsGroupHeartbeatResponseData()
                    .setErrorCode(error.code())
                    .setErrorMessage(errorMessage)
            )
        );
    }

    @Test
    public void testUnknownStatusCodeFailsMemberFatally() {
        try (
            final MockedConstruction<HeartbeatRequestState> heartbeatRequestStateMockedConstruction = mockConstruction(
                HeartbeatRequestState.class,
                (mock, context) -> when(mock.canSendRequest(time.milliseconds())).thenReturn(true))
        ) {
            final StreamsGroupHeartbeatRequestManager heartbeatRequestManager = createStreamsGroupHeartbeatRequestManager();
            when(coordinatorRequestManager.coordinator()).thenReturn(Optional.of(coordinatorNode));
            when(membershipManager.groupId()).thenReturn(GROUP_ID);
            when(membershipManager.memberId()).thenReturn(MEMBER_ID);
            when(membershipManager.memberEpoch()).thenReturn(MEMBER_EPOCH);
            when(membershipManager.groupInstanceId()).thenReturn(Optional.of(INSTANCE_ID));

            final byte unknownStatusCode = (byte) (StreamsGroupHeartbeatResponse.Status.knownCodes().last() + 1);
            final NetworkClientDelegate.PollResult result = heartbeatRequestManager.poll(time.milliseconds());
            assertEquals(1, result.unsentRequests.size());

            result.unsentRequests.get(0).handler().onComplete(new ClientResponse(
                new RequestHeader(ApiKeys.STREAMS_GROUP_HEARTBEAT, (short) 1, "", 1),
                null, "-1", time.milliseconds(), time.milliseconds(), false, null, null,
                new StreamsGroupHeartbeatResponse(
                    new StreamsGroupHeartbeatResponseData()
                        .setHeartbeatIntervalMs((int) RECEIVED_HEARTBEAT_INTERVAL_MS)
                        .setStatus(List.of(new StreamsGroupHeartbeatResponseData.Status()
                            .setStatusCode(unknownStatusCode)
                            .setStatusDetail("a condition this client has never heard of")))
                )
            ));

            // Fatal, not swallowed: the member must be told, and the error must reach the application.
            verify(membershipManager).transitionToFatal();
            verify(membershipManager).onFatalHeartbeatFailure(false);
            final ArgumentCaptor<BackgroundEvent> eventCaptor = ArgumentCaptor.forClass(BackgroundEvent.class);
            verify(backgroundEventHandler).add(eventCaptor.capture());
            final ErrorEvent errorEvent = assertInstanceOf(ErrorEvent.class, eventCaptor.getValue());
            assertInstanceOf(KafkaException.class, errorEvent.error());
            final String message = errorEvent.error().getMessage();
            assertTrue(message.contains("(" + unknownStatusCode + ") a condition this client has never heard of"),
                "The unknown status should be named with its detail: " + message);
            assertTrue(message.contains(StreamsGroupHeartbeatResponse.Status.knownCodes().toString()),
                "The known status codes should be listed: " + message);

            // Nothing from the rejected response is applied: the member epoch is not advanced, the assignment is not
            // processed, and neither the statuses nor the group configuration carried by the response are stored.
            verify(membershipManager, never()).onHeartbeatSuccess(any());
            assertEquals(List.of(), streamsRebalanceData.statuses());
            assertEquals(-1, streamsRebalanceData.heartbeatIntervalMs());

            // The request is recorded as a failed attempt, as on the other fatal paths.
            final HeartbeatRequestState heartbeatRequestState = heartbeatRequestStateMockedConstruction.constructed().get(0);
            verify(heartbeatRequestState).onFailedAttempt(time.milliseconds());
            verify(heartbeatRequestState, never()).onSuccessfulAttempt(anyLong());
        }
    }

    @Test
    public void testMissingClientTagsStatusLogsWarningOnlyOnce() {
        try (
            final MockedConstruction<HeartbeatRequestState> ignored = mockConstruction(
                HeartbeatRequestState.class,
                (mock, context) -> when(mock.canSendRequest(time.milliseconds())).thenReturn(true));
            final LogCaptureAppender logAppender = LogCaptureAppender.createAndRegister(StreamsGroupHeartbeatRequestManager.class)
        ) {
            logAppender.setClassLogger(StreamsGroupHeartbeatRequestManager.class, Level.WARN);
            final StreamsGroupHeartbeatRequestManager heartbeatRequestManager = createStreamsGroupHeartbeatRequestManager();
            when(coordinatorRequestManager.coordinator()).thenReturn(Optional.of(coordinatorNode));
            when(membershipManager.groupId()).thenReturn(GROUP_ID);
            when(membershipManager.memberId()).thenReturn(MEMBER_ID);
            when(membershipManager.memberEpoch()).thenReturn(MEMBER_EPOCH);
            when(membershipManager.groupInstanceId()).thenReturn(Optional.of(INSTANCE_ID));

            final String statusDetail = "Missing required client tags for rack-aware standby assignment: [zone, cluster]";

            // First heartbeat with MISSING_CLIENT_TAGS status
            final NetworkClientDelegate.PollResult result1 = heartbeatRequestManager.poll(time.milliseconds());
            assertEquals(1, result1.unsentRequests.size());

            final ClientResponse response1 = new ClientResponse(
                new RequestHeader(ApiKeys.STREAMS_GROUP_HEARTBEAT, (short) 1, "", 1),
                null, "-1", time.milliseconds(), time.milliseconds(), false, null, null,
                new StreamsGroupHeartbeatResponse(
                    new StreamsGroupHeartbeatResponseData()
                        .setHeartbeatIntervalMs((int) RECEIVED_HEARTBEAT_INTERVAL_MS)
                        .setStatus(List.of(new StreamsGroupHeartbeatResponseData.Status()
                            .setStatusCode(StreamsGroupHeartbeatResponse.Status.MISSING_CLIENT_TAGS.code())
                            .setStatusDetail(statusDetail)))
                )
            );
            result1.unsentRequests.get(0).handler().onComplete(response1);

            long firstWarnCount = logAppender.getMessages(Level.WARN).stream()
                .filter(m -> m.contains("Missing required client tags"))
                .count();
            assertEquals(1, firstWarnCount);
            assertTrue(logAppender.getMessages(Level.WARN).stream().anyMatch(m -> m.contains("[zone, cluster]")),
                "The logged warning should contain the missing client tags detail [zone, cluster]");

            // Second heartbeat with the same status — should NOT log again
            final NetworkClientDelegate.PollResult result2 = heartbeatRequestManager.poll(time.milliseconds());
            assertEquals(1, result2.unsentRequests.size());

            final ClientResponse response2 = new ClientResponse(
                new RequestHeader(ApiKeys.STREAMS_GROUP_HEARTBEAT, (short) 1, "", 1),
                null, "-1", time.milliseconds(), time.milliseconds(), false, null, null,
                new StreamsGroupHeartbeatResponse(
                    new StreamsGroupHeartbeatResponseData()
                        .setHeartbeatIntervalMs((int) RECEIVED_HEARTBEAT_INTERVAL_MS)
                        .setStatus(List.of(new StreamsGroupHeartbeatResponseData.Status()
                            .setStatusCode(StreamsGroupHeartbeatResponse.Status.MISSING_CLIENT_TAGS.code())
                            .setStatusDetail(statusDetail)))
                )
            );
            result2.unsentRequests.get(0).handler().onComplete(response2);

            long secondWarnCount = logAppender.getMessages(Level.WARN).stream()
                .filter(m -> m.contains("Missing required client tags"))
                .count();
            assertEquals(1, secondWarnCount, "MISSING_CLIENT_TAGS warning should not be logged again for the same detail");

            // Third heartbeat with a DIFFERENT status detail — should log again
            final String changedStatusDetail = "Missing required client tags for rack-aware standby assignment: [zone]";

            final NetworkClientDelegate.PollResult result3 = heartbeatRequestManager.poll(time.milliseconds());
            assertEquals(1, result3.unsentRequests.size());

            final ClientResponse response3 = new ClientResponse(
                new RequestHeader(ApiKeys.STREAMS_GROUP_HEARTBEAT, (short) 1, "", 1),
                null, "-1", time.milliseconds(), time.milliseconds(), false, null, null,
                new StreamsGroupHeartbeatResponse(
                    new StreamsGroupHeartbeatResponseData()
                        .setHeartbeatIntervalMs((int) RECEIVED_HEARTBEAT_INTERVAL_MS)
                        .setStatus(List.of(new StreamsGroupHeartbeatResponseData.Status()
                            .setStatusCode(StreamsGroupHeartbeatResponse.Status.MISSING_CLIENT_TAGS.code())
                            .setStatusDetail(changedStatusDetail)))
                )
            );
            result3.unsentRequests.get(0).handler().onComplete(response3);

            List<String> missingTagWarnings = logAppender.getMessages(Level.WARN).stream()
                .filter(m -> m.contains("Missing required client tags"))
                .collect(Collectors.toList());
            assertEquals(2, missingTagWarnings.size(),
                "MISSING_CLIENT_TAGS warning should be logged again when the detail changes");
            // The second log line must reflect only the new detail: it contains [zone] and must no
            // longer report the previous [zone, cluster] detail.
            String secondWarning = missingTagWarnings.get(1);
            assertTrue(secondWarning.contains("[zone]"),
                "The second logged warning should contain the changed missing client tags detail [zone]");
            assertFalse(secondWarning.contains("[zone, cluster]"),
                "The second logged warning should not contain the stale detail [zone, cluster]");

            // Fourth heartbeat with the status cleared (e.g. broker reverted its required tags) — nothing to log,
            // but the de-duplication marker should be reset.
            final NetworkClientDelegate.PollResult result4 = heartbeatRequestManager.poll(time.milliseconds());
            assertEquals(1, result4.unsentRequests.size());

            final ClientResponse response4 = new ClientResponse(
                new RequestHeader(ApiKeys.STREAMS_GROUP_HEARTBEAT, (short) 1, "", 1),
                null, "-1", time.milliseconds(), time.milliseconds(), false, null, null,
                new StreamsGroupHeartbeatResponse(
                    new StreamsGroupHeartbeatResponseData()
                        .setHeartbeatIntervalMs((int) RECEIVED_HEARTBEAT_INTERVAL_MS)
                        .setStatus(List.of())
                )
            );
            result4.unsentRequests.get(0).handler().onComplete(response4);

            long fourthWarnCount = logAppender.getMessages(Level.WARN).stream()
                .filter(m -> m.contains("Missing required client tags"))
                .count();
            assertEquals(2, fourthWarnCount, "Clearing the status should not log a new warning");

            // Fifth heartbeat with the status recurring with the previously-seen detail — should log again because
            // the marker was reset when the status cleared.
            final NetworkClientDelegate.PollResult result5 = heartbeatRequestManager.poll(time.milliseconds());
            assertEquals(1, result5.unsentRequests.size());

            final ClientResponse response5 = new ClientResponse(
                new RequestHeader(ApiKeys.STREAMS_GROUP_HEARTBEAT, (short) 1, "", 1),
                null, "-1", time.milliseconds(), time.milliseconds(), false, null, null,
                new StreamsGroupHeartbeatResponse(
                    new StreamsGroupHeartbeatResponseData()
                        .setHeartbeatIntervalMs((int) RECEIVED_HEARTBEAT_INTERVAL_MS)
                        .setStatus(List.of(new StreamsGroupHeartbeatResponseData.Status()
                            .setStatusCode(StreamsGroupHeartbeatResponse.Status.MISSING_CLIENT_TAGS.code())
                            .setStatusDetail(changedStatusDetail)))
                )
            );
            result5.unsentRequests.get(0).handler().onComplete(response5);

            long fifthWarnCount = logAppender.getMessages(Level.WARN).stream()
                .filter(m -> m.contains("Missing required client tags"))
                .count();
            assertEquals(3, fifthWarnCount, "MISSING_CLIENT_TAGS warning should be logged again after the status cleared and recurred");
        }
    }

    @Test
    public void testNoWarningWhenClientTagsPresent() {
        try (
            final MockedConstruction<HeartbeatRequestState> ignored = mockConstruction(
                HeartbeatRequestState.class,
                (mock, context) -> when(mock.canSendRequest(time.milliseconds())).thenReturn(true));
            final LogCaptureAppender logAppender = LogCaptureAppender.createAndRegister(StreamsGroupHeartbeatRequestManager.class)
        ) {
            logAppender.setClassLogger(StreamsGroupHeartbeatRequestManager.class, Level.WARN);
            final StreamsGroupHeartbeatRequestManager heartbeatRequestManager = createStreamsGroupHeartbeatRequestManager();
            when(coordinatorRequestManager.coordinator()).thenReturn(Optional.of(coordinatorNode));
            when(membershipManager.groupId()).thenReturn(GROUP_ID);
            when(membershipManager.memberId()).thenReturn(MEMBER_ID);
            when(membershipManager.memberEpoch()).thenReturn(MEMBER_EPOCH);
            when(membershipManager.groupInstanceId()).thenReturn(Optional.of(INSTANCE_ID));

            // The client supplies all required rack-aware tags (e.g. zone and cluster), so the broker returns a
            // heartbeat with no MISSING_CLIENT_TAGS status and nothing should be logged.
            final NetworkClientDelegate.PollResult result = heartbeatRequestManager.poll(time.milliseconds());
            assertEquals(1, result.unsentRequests.size());

            final ClientResponse response = new ClientResponse(
                new RequestHeader(ApiKeys.STREAMS_GROUP_HEARTBEAT, (short) 1, "", 1),
                null, "-1", time.milliseconds(), time.milliseconds(), false, null, null,
                new StreamsGroupHeartbeatResponse(
                    new StreamsGroupHeartbeatResponseData()
                        .setHeartbeatIntervalMs((int) RECEIVED_HEARTBEAT_INTERVAL_MS)
                        .setStatus(List.of())
                )
            );
            result.unsentRequests.get(0).handler().onComplete(response);

            assertTrue(logAppender.getMessages(Level.WARN).stream()
                    .noneMatch(m -> m.contains("Missing required client tags")),
                "No MISSING_CLIENT_TAGS warning should be logged when the client provides the required tags");
        }
    }

    private static void assertTaskIdsEquals(final List<StreamsGroupHeartbeatRequestData.TaskIds> expected,
                                            final List<StreamsGroupHeartbeatRequestData.TaskIds> actual) {
        List<StreamsGroupHeartbeatRequestData.TaskIds> sortedExpected = expected.stream()
            .map(taskIds -> new StreamsGroupHeartbeatRequestData.TaskIds()
                .setSubtopologyId(taskIds.subtopologyId())
                .setPartitions(taskIds.partitions().stream().sorted().collect(Collectors.toList())))
            .sorted(Comparator.comparing(StreamsGroupHeartbeatRequestData.TaskIds::subtopologyId))
            .collect(Collectors.toList());
        List<StreamsGroupHeartbeatRequestData.TaskIds> sortedActual = actual.stream()
            .map(taskIds -> new StreamsGroupHeartbeatRequestData.TaskIds()
                .setSubtopologyId(taskIds.subtopologyId())
                .setPartitions(taskIds.partitions().stream().sorted().collect(Collectors.toList())))
            .sorted(Comparator.comparing(StreamsGroupHeartbeatRequestData.TaskIds::subtopologyId))
            .collect(Collectors.toList());
        assertEquals(sortedExpected, sortedActual);
    }

    private ClientResponse buildClientResponseWithTopologyRequired(final boolean topologyRequired) {
        return new ClientResponse(
            new RequestHeader(ApiKeys.STREAMS_GROUP_HEARTBEAT, (short) 1, "", 1),
            null,
            "-1",
            time.milliseconds(),
            time.milliseconds(),
            false,
            null,
            null,
            new StreamsGroupHeartbeatResponse(
                new StreamsGroupHeartbeatResponseData()
                    .setPartitionsByUserEndpoint(ENDPOINT_TO_PARTITIONS)
                    .setHeartbeatIntervalMs((int) RECEIVED_HEARTBEAT_INTERVAL_MS)
                    .setTopologyDescriptionRequired(topologyRequired)
            )
        );
    }

    @Test
    public void testPartitionsByUserEndpointMergedForDuplicateUserEndpoints() {
        try (
            final MockedConstruction<HeartbeatRequestState> ignored = mockConstruction(
                HeartbeatRequestState.class,
                (mock, context) -> when(mock.canSendRequest(time.milliseconds())).thenReturn(true))
        ) {
            final StreamsGroupHeartbeatRequestManager heartbeatRequestManager = createStreamsGroupHeartbeatRequestManager();
            when(coordinatorRequestManager.coordinator()).thenReturn(Optional.of(coordinatorNode));
            when(membershipManager.groupId()).thenReturn(GROUP_ID);
            when(membershipManager.memberId()).thenReturn(MEMBER_ID);
            when(membershipManager.memberEpoch()).thenReturn(MEMBER_EPOCH);
            when(membershipManager.groupInstanceId()).thenReturn(Optional.of(INSTANCE_ID));

            final List<StreamsGroupHeartbeatResponseData.EndpointToPartitions> duplicateEndpoints = List.of(
                new StreamsGroupHeartbeatResponseData.EndpointToPartitions()
                    .setUserEndpoint(new StreamsGroupHeartbeatResponseData.Endpoint().setHost("localhost").setPort(8080))
                    .setActivePartitions(List.of(new StreamsGroupHeartbeatResponseData.TopicPartition().setTopic("topicA").setPartitions(List.of(0))))
                    .setStandbyPartitions(List.of(new StreamsGroupHeartbeatResponseData.TopicPartition().setTopic("topicB").setPartitions(List.of(0)))),
                new StreamsGroupHeartbeatResponseData.EndpointToPartitions()
                    .setUserEndpoint(new StreamsGroupHeartbeatResponseData.Endpoint().setHost("localhost").setPort(8080))
                    .setActivePartitions(List.of(new StreamsGroupHeartbeatResponseData.TopicPartition().setTopic("topicA").setPartitions(List.of(1))))
                    .setStandbyPartitions(List.of(new StreamsGroupHeartbeatResponseData.TopicPartition().setTopic("topicB").setPartitions(List.of(1))))
            );

            final ClientResponse response = new ClientResponse(
                new RequestHeader(ApiKeys.STREAMS_GROUP_HEARTBEAT, (short) 1, "", 1),
                null,
                "-1",
                time.milliseconds(),
                time.milliseconds(),
                false,
                null,
                null,
                new StreamsGroupHeartbeatResponse(
                    new StreamsGroupHeartbeatResponseData()
                        .setPartitionsByUserEndpoint(duplicateEndpoints)
                        .setHeartbeatIntervalMs((int) RECEIVED_HEARTBEAT_INTERVAL_MS)
                )
            );

            completeSuccessfulHeartbeat(heartbeatRequestManager, response);

            final StreamsRebalanceData.EndpointPartitions endpointPartitions = streamsRebalanceData.partitionsByHost()
                .get(new StreamsRebalanceData.HostInfo("localhost", 8080));

            assertNotNull(endpointPartitions);
            assertEquals(2, endpointPartitions.activePartitions().size());
            assertEquals("topicA", endpointPartitions.activePartitions().get(0).topic());
            assertEquals(0, endpointPartitions.activePartitions().get(0).partition());
            assertEquals("topicA", endpointPartitions.activePartitions().get(1).topic());
            assertEquals(1, endpointPartitions.activePartitions().get(1).partition());

            assertEquals(2, endpointPartitions.standbyPartitions().size());
            assertEquals("topicB", endpointPartitions.standbyPartitions().get(0).topic());
            assertEquals(0, endpointPartitions.standbyPartitions().get(0).partition());
            assertEquals("topicB", endpointPartitions.standbyPartitions().get(1).topic());
            assertEquals(1, endpointPartitions.standbyPartitions().get(1).partition());
        }
    }
}
