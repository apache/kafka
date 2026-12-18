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

import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.consumer.internals.events.ApplicationEvent;
import org.apache.kafka.clients.consumer.internals.events.ApplicationEventProcessor;
import org.apache.kafka.clients.consumer.internals.events.AsyncPollEvent;
import org.apache.kafka.clients.consumer.internals.events.CompletableEvent;
import org.apache.kafka.clients.consumer.internals.events.CompletableEventReaper;
import org.apache.kafka.clients.consumer.internals.events.FetchCommittedOffsetsEvent;
import org.apache.kafka.clients.consumer.internals.events.PausePartitionsEvent;
import org.apache.kafka.clients.consumer.internals.events.SyncCommitEvent;
import org.apache.kafka.clients.consumer.internals.metrics.AsyncConsumerMetrics;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.metrics.Metrics;
import org.apache.kafka.common.utils.MockTime;
import org.apache.kafka.common.utils.Time;
import org.apache.kafka.common.utils.internals.LogContext;
import org.apache.kafka.test.TestCondition;
import org.apache.kafka.test.TestUtils;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.util.Collections;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.function.Supplier;

import static org.apache.kafka.clients.consumer.internals.events.CompletableEvent.calculateDeadlineMs;
import static org.apache.kafka.test.TestUtils.DEFAULT_MAX_WAIT_MS;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class ConsumerNetworkThreadTest {
    private final Time time;
    private final BlockingQueue<ApplicationEvent> applicationEventQueue;
    private final ApplicationEventProcessor applicationEventProcessor;
    private final OffsetsRequestManager offsetsRequestManager;
    private final ConsumerHeartbeatRequestManager heartbeatRequestManager;
    private final CoordinatorRequestManager coordinatorRequestManager;
    private final ConsumerNetworkThread consumerNetworkThread;
    private final NetworkClientDelegate networkClientDelegate;
    private final RequestManagers requestManagers;
    private final CompletableEventReaper applicationEventReaper;
    private final AsyncConsumerMetrics asyncConsumerMetrics;

    ConsumerNetworkThreadTest() {
        this.networkClientDelegate = mock(NetworkClientDelegate.class);
        this.requestManagers = mock(RequestManagers.class);
        this.offsetsRequestManager = mock(OffsetsRequestManager.class);
        this.heartbeatRequestManager = mock(ConsumerHeartbeatRequestManager.class);
        this.coordinatorRequestManager = mock(CoordinatorRequestManager.class);
        this.applicationEventProcessor = mock(ApplicationEventProcessor.class);
        this.applicationEventReaper = mock(CompletableEventReaper.class);
        this.time = new MockTime();
        this.applicationEventQueue = new LinkedBlockingQueue<>();
        this.asyncConsumerMetrics = mock(AsyncConsumerMetrics.class);
        LogContext logContext = new LogContext();

        this.consumerNetworkThread = new ConsumerNetworkThread(
                logContext,
                time,
                applicationEventQueue,
                applicationEventReaper,
                () -> applicationEventProcessor,
                () -> networkClientDelegate,
                () -> requestManagers,
                asyncConsumerMetrics
        );
    }

    @BeforeEach
    public void setup() {
        // The mock reaper tracks no events, so it never constrains how long the network thread may poll.
        when(applicationEventReaper.timeUntilNextExpirationMs(anyLong())).thenReturn(Long.MAX_VALUE);
        consumerNetworkThread.initializeResources();
    }

    @AfterEach
    public void tearDown() {
        if (consumerNetworkThread != null)
            consumerNetworkThread.close();
    }

    @Test
    public void testEnsureCloseStopsRunningThread() {
        assertTrue(consumerNetworkThread.isRunning(),
            "ConsumerNetworkThread should start running when created");

        consumerNetworkThread.close();
        assertFalse(consumerNetworkThread.isRunning(),
            "close() should make consumerNetworkThread.running false by calling closeInternal(Duration timeout)");
    }

    @ParameterizedTest
    @ValueSource(longs = {ConsumerNetworkThread.MAX_POLL_TIMEOUT_MS - 1, ConsumerNetworkThread.MAX_POLL_TIMEOUT_MS, ConsumerNetworkThread.MAX_POLL_TIMEOUT_MS + 1})
    public void testConsumerNetworkThreadPollTimeComputations(long exampleTime) {
        List<RequestManager> list = List.of(coordinatorRequestManager, heartbeatRequestManager);
        when(requestManagers.entries()).thenReturn(list);

        NetworkClientDelegate.PollResult pollResult = new NetworkClientDelegate.PollResult(exampleTime);
        NetworkClientDelegate.PollResult pollResult1 = new NetworkClientDelegate.PollResult(exampleTime + 100);

        long t = time.milliseconds();
        when(coordinatorRequestManager.poll(t)).thenReturn(pollResult);
        when(coordinatorRequestManager.maximumTimeToWait(t)).thenReturn(exampleTime);
        when(heartbeatRequestManager.poll(t)).thenReturn(pollResult1);
        when(heartbeatRequestManager.maximumTimeToWait(t)).thenReturn(exampleTime + 100);
        when(networkClientDelegate.addAll(pollResult)).thenReturn(pollResult.timeUntilNextPollMs);
        when(networkClientDelegate.addAll(pollResult1)).thenReturn(pollResult1.timeUntilNextPollMs);
        consumerNetworkThread.runOnce();

        verify(networkClientDelegate).poll(Math.min(exampleTime, ConsumerNetworkThread.MAX_POLL_TIMEOUT_MS), time.milliseconds());
        assertEquals(consumerNetworkThread.maximumTimeToWait(), exampleTime);
    }

    @Test
    public void testStartupAndTearDown() throws InterruptedException {
        consumerNetworkThread.start();
        TestCondition isStarted = consumerNetworkThread::isRunning;
        TestCondition isClosed = () -> !(consumerNetworkThread.isRunning() || consumerNetworkThread.isAlive());

        // There's a nonzero amount of time between starting the thread and having it
        // begin to execute our code. Wait for a bit before checking...
        TestUtils.waitForCondition(isStarted,
                "The consumer network thread did not start within " + DEFAULT_MAX_WAIT_MS + " ms");

        consumerNetworkThread.close(Duration.ofMillis(DEFAULT_MAX_WAIT_MS));

        TestUtils.waitForCondition(isClosed,
                "The consumer network thread did not stop within " + DEFAULT_MAX_WAIT_MS + " ms");
    }

    @Test
    public void testRequestsTransferFromManagersToClientOnThreadRun() {
        List<RequestManager> list = List.of(coordinatorRequestManager, heartbeatRequestManager, offsetsRequestManager);

        when(requestManagers.entries()).thenReturn(list);
        when(coordinatorRequestManager.poll(anyLong())).thenReturn(mock(NetworkClientDelegate.PollResult.class));
        consumerNetworkThread.runOnce();
        requestManagers.entries().forEach(rm -> verify(rm).poll(anyLong()));
        requestManagers.entries().forEach(rm -> verify(rm).maximumTimeToWait(anyLong()));
        verify(networkClientDelegate).addAll(any(NetworkClientDelegate.PollResult.class));
        verify(networkClientDelegate).poll(anyLong(), anyLong());
    }

    @Test
    public void testMaximumTimeToWait() {
        final long heartbeatMaximumTimeToWaitMs = 1000;
        // Initial value before runOnce has been called
        assertEquals(ConsumerNetworkThread.MAX_POLL_TIMEOUT_MS, consumerNetworkThread.maximumTimeToWait());

        when(requestManagers.entries()).thenReturn(List.of(heartbeatRequestManager));
        when(heartbeatRequestManager.maximumTimeToWait(time.milliseconds())).thenReturn(heartbeatMaximumTimeToWaitMs);

        consumerNetworkThread.runOnce();
        // After polling, the network thread uses the heartbeat manager's maximum wait.
        assertEquals(heartbeatMaximumTimeToWaitMs, consumerNetworkThread.maximumTimeToWait());
    }

    @Test
    public void testCleanupInvokesReaper() {
        LinkedList<NetworkClientDelegate.UnsentRequest> queue = new LinkedList<>();
        when(networkClientDelegate.unsentRequests()).thenReturn(queue);
        when(applicationEventReaper.reap(applicationEventQueue)).thenReturn(1L);
        consumerNetworkThread.cleanup();
        verify(applicationEventReaper).reap(applicationEventQueue);
        verify(asyncConsumerMetrics).recordApplicationEventExpiredSize(1L);
    }

    @Test
    public void testRunOnceInvokesReaper() {
        when(applicationEventReaper.reap(any(Long.class))).thenReturn(1L);
        consumerNetworkThread.runOnce();
        verify(applicationEventReaper).reap(any(Long.class));
        verify(asyncConsumerMetrics).recordApplicationEventExpiredSize(1L);
    }

    @Test
    public void testSendUnsentRequests() {
        when(networkClientDelegate.hasAnyPendingRequests()).thenReturn(true).thenReturn(true).thenReturn(false);
        consumerNetworkThread.cleanup();
        verify(networkClientDelegate, times(2)).poll(anyLong(), anyLong(), eq(true));
    }

    @ParameterizedTest
    @MethodSource("org.apache.kafka.clients.consumer.internals.metrics.AsyncConsumerMetricsTest#groupNameProvider")
    public void testRunOnceRecordTimeBetweenNetworkThreadPoll(String groupName) {
        try (Metrics metrics = new Metrics();
             AsyncConsumerMetrics asyncConsumerMetrics = new AsyncConsumerMetrics(metrics, groupName);
             ConsumerNetworkThread consumerNetworkThread = new ConsumerNetworkThread(
                     new LogContext(),
                     time,
                     applicationEventQueue,
                     applicationEventReaper,
                     () -> applicationEventProcessor,
                     () -> networkClientDelegate,
                     () -> requestManagers,
                     asyncConsumerMetrics
             )) {
            consumerNetworkThread.initializeResources();

            consumerNetworkThread.runOnce();
            time.sleep(10);
            consumerNetworkThread.runOnce();
            assertEquals(
                10,
                (double) metrics.metric(
                    metrics.metricName("time-between-network-thread-poll-avg", groupName)
                ).metricValue()
            );
            assertEquals(
                10,
                (double) metrics.metric(
                    metrics.metricName("time-between-network-thread-poll-max", groupName)
                ).metricValue()
            );
        }
    }

    @ParameterizedTest
    @MethodSource("org.apache.kafka.clients.consumer.internals.metrics.AsyncConsumerMetricsTest#groupNameProvider")
    public void testRunOnceRecordApplicationEventQueueSizeAndApplicationEventQueueTime(String groupName) {
        try (Metrics metrics = new Metrics();
             AsyncConsumerMetrics asyncConsumerMetrics = new AsyncConsumerMetrics(metrics, groupName);
             ConsumerNetworkThread consumerNetworkThread = new ConsumerNetworkThread(
                     new LogContext(),
                     time,
                     applicationEventQueue,
                     applicationEventReaper,
                     () -> applicationEventProcessor,
                     () -> networkClientDelegate,
                     () -> requestManagers,
                     asyncConsumerMetrics
             )) {
            consumerNetworkThread.initializeResources();

            AsyncPollEvent event = new AsyncPollEvent(10, 0);
            event.setEnqueuedMs(time.milliseconds());
            applicationEventQueue.add(event);
            asyncConsumerMetrics.recordApplicationEventQueueSize(1);

            time.sleep(10);
            consumerNetworkThread.runOnce();
            assertEquals(
                0,
                (double) metrics.metric(
                    metrics.metricName("application-event-queue-size", groupName)
                ).metricValue()
            );
            assertEquals(
                10,
                (double) metrics.metric(
                    metrics.metricName("application-event-queue-time-avg", groupName)
                ).metricValue()
            );
            assertEquals(
                10,
                (double) metrics.metric(
                    metrics.metricName("application-event-queue-time-max", groupName)
                ).metricValue()
            );
        }
    }

    @Test
    public void testNetworkClientDelegateInitializeResourcesError() {
        Supplier<NetworkClientDelegate> networkClientDelegateSupplier = () -> {
            throw new KafkaException("Injecting NetworkClientDelegate initialization failure");
        };
        Supplier<RequestManagers> requestManagersSupplier = () -> requestManagers;
        testInitializeResourcesError(networkClientDelegateSupplier, requestManagersSupplier);
    }

    @Test
    public void testRequestManagersInitializeResourcesError() {
        Supplier<NetworkClientDelegate> networkClientDelegateSupplier = () -> networkClientDelegate;
        Supplier<RequestManagers> requestManagersSupplier = () -> {
            throw new KafkaException("Injecting RequestManagers initialization failure");
        };
        testInitializeResourcesError(networkClientDelegateSupplier, requestManagersSupplier);
    }

    @Test
    public void testNetworkClientDelegateAndRequestManagersInitializeResourcesError() {
        Supplier<NetworkClientDelegate> networkClientDelegateSupplier = () -> {
            throw new KafkaException("Injecting NetworkClientDelegate initialization failure");
        };
        Supplier<RequestManagers> requestManagersSupplier = () -> {
            throw new KafkaException("Injecting RequestManagers initialization failure");
        };
        testInitializeResourcesError(networkClientDelegateSupplier, requestManagersSupplier);
    }

    @Test
    public void testProcessEventFailureCompletesFutureExceptionally() {
        RuntimeException processingError = new RuntimeException("Simulated processing failure");
        doThrow(processingError).when(applicationEventProcessor).process(any(ApplicationEvent.class));

        PausePartitionsEvent event = new PausePartitionsEvent(Collections.emptyList(), time.milliseconds() + 1000);
        event.setEnqueuedMs(time.milliseconds());
        applicationEventQueue.add(event);

        consumerNetworkThread.runOnce();

        assertTrue(event.future().isDone(), "Event future should be completed after processing failure");
        assertTrue(event.future().isCompletedExceptionally(), "Event future should be completed exceptionally");

        KafkaException thrown = assertThrows(KafkaException.class, () -> ConsumerUtils.getResult(event.future()));
        assertEquals(processingError, thrown.getCause());
    }

    /**
     * Builds a thread backed by a real {@link CompletableEventReaper}, which the KAFKA-21829 tests need because
     * they assert on when events are actually expired.
     */
    private ConsumerNetworkThread newThreadWithReaper(CompletableEventReaper reaper) {
        ConsumerNetworkThread thread = new ConsumerNetworkThread(
            new LogContext(),
            time,
            applicationEventQueue,
            reaper,
            () -> applicationEventProcessor,
            () -> networkClientDelegate,
            () -> requestManagers,
            asyncConsumerMetrics
        );
        thread.initializeResources();
        return thread;
    }

    /**
     * Stubs the request managers as having nothing to do, so each defers its next poll for as long as allowed,
     * and makes the network poll block for the whole duration it is given. Together these reproduce a consumer
     * whose requests are in flight to a coordinator that never answers.
     */
    private void givenIdleManagersAndUnresponsiveNetwork() {
        NetworkClientDelegate.PollResult idle = new NetworkClientDelegate.PollResult(ConsumerNetworkThread.MAX_POLL_TIMEOUT_MS);
        when(requestManagers.entries()).thenReturn(List.of(coordinatorRequestManager, heartbeatRequestManager));
        when(coordinatorRequestManager.poll(anyLong())).thenReturn(idle);
        when(heartbeatRequestManager.poll(anyLong())).thenReturn(idle);
        when(networkClientDelegate.addAll(idle)).thenReturn(idle.timeUntilNextPollMs);
        doAnswer(invocation -> {
            time.sleep(invocation.<Long>getArgument(0));
            return null;
        }).when(networkClientDelegate).poll(anyLong(), anyLong());
    }

    /**
     * Runs the loop until the event completes. The iteration cap keeps a regression from spinning forever; the
     * event processor is a mock in these tests, so only the reaper can ever complete the event.
     */
    private void runUntilDone(ConsumerNetworkThread thread, CompletableEvent<?> event) {
        for (int i = 0; i < 10 && !event.future().isDone(); i++)
            thread.runOnce();
    }

    private FetchCommittedOffsetsEvent enqueueCommittedOffsetsEvent(long timeoutMs) {
        FetchCommittedOffsetsEvent event = new FetchCommittedOffsetsEvent(
            Set.of(new TopicPartition("topic", 0)),
            calculateDeadlineMs(time, timeoutMs));
        event.setEnqueuedMs(time.milliseconds());
        applicationEventQueue.add(event);
        return event;
    }

    /**
     * The application thread's wait in {@code ApplicationEventHandler.addAndGet()} is unbounded, so the
     * user-provided timeout of APIs such as {@link AsyncKafkaConsumer#committed(Set, Duration)} is enforced solely
     * by this thread expiring the event via {@link CompletableEventReaper#reap(long)}. The reaper only runs once
     * per {@link ConsumerNetworkThread#runOnce()}, after the network poll, so the poll must not be allowed to
     * block past the deadline of a pending event. See KAFKA-21829.
     */
    @Test
    public void testPollWaitTimeDoesNotExceedPendingApplicationEventDeadline() {
        CompletableEventReaper reaper = new CompletableEventReaper(new LogContext());

        try (ConsumerNetworkThread thread = newThreadWithReaper(reaper)) {
            givenIdleManagersAndUnresponsiveNetwork();

            long timeoutMs = 2000;
            long startMs = time.milliseconds();
            FetchCommittedOffsetsEvent event = enqueueCommittedOffsetsEvent(timeoutMs);

            runUntilDone(thread, event);

            assertTrue(event.future().isDone(), "The reaper should have expired the event");
            assertThrows(TimeoutException.class, () -> ConsumerUtils.getResult(event.future()));
            assertEquals(timeoutMs, time.milliseconds() - startMs,
                "The event was expired " + (time.milliseconds() - startMs - timeoutMs) + " ms past its " +
                    timeoutMs + " ms timeout because the network poll blocked past the event's deadline");
        }
    }

    /**
     * Verifies how a pending event's deadline is folded into the duration of the network poll. The poll may only be
     * shortened, never lengthened, and it must not be shortened at all when nothing is waiting to be expired.
     */
    @Test
    public void testPollWaitTimeIsBoundedByTheEarliestEventDeadline() {
        CompletableEventReaper reaper = new CompletableEventReaper(new LogContext());

        try (ConsumerNetworkThread thread = newThreadWithReaper(reaper)) {
            NetworkClientDelegate.PollResult idle = new NetworkClientDelegate.PollResult(ConsumerNetworkThread.MAX_POLL_TIMEOUT_MS);
            when(requestManagers.entries()).thenReturn(List.of(heartbeatRequestManager));
            when(heartbeatRequestManager.poll(anyLong())).thenReturn(idle);
            when(networkClientDelegate.addAll(idle)).thenReturn(idle.timeUntilNextPollMs);

            // With no events pending, the poll is not shortened. This is the guard against busy polling.
            thread.runOnce();
            verify(networkClientDelegate).poll(ConsumerNetworkThread.MAX_POLL_TIMEOUT_MS, time.milliseconds());

            // Two events with different deadlines: the earlier of the two bounds the poll.
            long startMs = time.milliseconds();
            PausePartitionsEvent earlier = new PausePartitionsEvent(Collections.emptyList(), calculateDeadlineMs(time, 1000));
            PausePartitionsEvent later = new PausePartitionsEvent(Collections.emptyList(), calculateDeadlineMs(time, 4000));
            reaper.add(earlier);
            reaper.add(later);
            thread.runOnce();
            verify(networkClientDelegate).poll(1000, startMs);

            // A request manager that needs to be serviced sooner still wins, so the fix can only shorten the poll.
            NetworkClientDelegate.PollResult soon = new NetworkClientDelegate.PollResult(250);
            when(heartbeatRequestManager.poll(anyLong())).thenReturn(soon);
            when(networkClientDelegate.addAll(soon)).thenReturn(soon.timeUntilNextPollMs);
            thread.runOnce();
            verify(networkClientDelegate).poll(250, startMs);

            // Once the earlier event completes, the remaining event's deadline takes over.
            earlier.future().complete(null);
            when(heartbeatRequestManager.poll(anyLong())).thenReturn(idle);
            thread.runOnce();
            verify(networkClientDelegate).poll(4000, startMs);
        }
    }

    /**
     * A response that arrives after the reaper has already expired an event must not change what the application
     * thread sees. The reaper removes the event once expired, and {@link java.util.concurrent.CompletableFuture}
     * completion is write-once, so the late result is discarded rather than resurrecting a timed-out call.
     */
    @Test
    public void testLateResponseDoesNotOverrideExpiredEventOutcome() {
        CompletableEventReaper reaper = new CompletableEventReaper(new LogContext());

        try (ConsumerNetworkThread thread = newThreadWithReaper(reaper)) {
            givenIdleManagersAndUnresponsiveNetwork();

            FetchCommittedOffsetsEvent event = enqueueCommittedOffsetsEvent(2000);
            runUntilDone(thread, event);
            assertThrows(TimeoutException.class, () -> ConsumerUtils.getResult(event.future()));

            // The event is no longer tracked, so nothing is leaked by the expiry.
            assertEquals(0, reaper.size(), "An expired event must not stay tracked");

            // The coordinator finally answers, long after the deadline.
            Map<TopicPartition, OffsetAndMetadata> lateResult =
                Map.of(new TopicPartition("topic", 0), new OffsetAndMetadata(42L));
            assertFalse(event.future().complete(lateResult),
                "Completing an already-expired future must be rejected");
            assertThrows(TimeoutException.class, () -> ConsumerUtils.getResult(event.future()),
                "The application thread must still observe the timeout, not the late result");

            // A further loop iteration must not resurrect or re-expire anything.
            assertDoesNotThrow(thread::runOnce);
            assertEquals(0, reaper.size());
        }
    }

    /**
     * Reproduces the second scenario reported in KAFKA-21829: a {@code committed()} call issued straight after a
     * {@code commitSync()} that already timed out. Each event must expire on its own deadline; the earlier
     * expiry must not leave the later event waiting for the {@link ConsumerNetworkThread#MAX_POLL_TIMEOUT_MS} cap.
     */
    @Test
    public void testEventsSubmittedSequentiallyEachExpireOnTheirOwnDeadline() {
        CompletableEventReaper reaper = new CompletableEventReaper(new LogContext());

        try (ConsumerNetworkThread thread = newThreadWithReaper(reaper)) {
            givenIdleManagersAndUnresponsiveNetwork();

            long commitTimeoutMs = 2000;
            long commitStartMs = time.milliseconds();
            SyncCommitEvent commit = new SyncCommitEvent(Optional.empty(), calculateDeadlineMs(time, commitTimeoutMs));
            commit.setEnqueuedMs(commitStartMs);
            applicationEventQueue.add(commit);

            runUntilDone(thread, commit);
            assertThrows(TimeoutException.class, () -> ConsumerUtils.getResult(commit.future()));
            assertEquals(commitTimeoutMs, time.milliseconds() - commitStartMs,
                "commitSync should have expired on its own deadline");

            // Now the committed() call, submitted once commitSync has given up.
            long committedTimeoutMs = 2000;
            long committedStartMs = time.milliseconds();
            FetchCommittedOffsetsEvent committed = enqueueCommittedOffsetsEvent(committedTimeoutMs);

            runUntilDone(thread, committed);
            assertThrows(TimeoutException.class, () -> ConsumerUtils.getResult(committed.future()));
            assertEquals(committedTimeoutMs, time.milliseconds() - committedStartMs,
                "committed() should have expired on its own deadline rather than waiting for the poll cap");
            assertEquals(0, reaper.size());
        }
    }

    /**
     * The poll duration is derived from the timestamp sampled at the top of {@link ConsumerNetworkThread#runOnce()},
     * so time consumed by the request-manager pass is not subtracted from it. {@link RequestManager#poll(long)} is
     * contractually non-blocking and quick, so the residual overshoot is bounded by that pass rather than by the
     * {@link ConsumerNetworkThread#MAX_POLL_TIMEOUT_MS} cap. This test pins that bound.
     */
    @Test
    public void testRequestManagerProcessingTimeOnlyBoundsOvershootByItsOwnDuration() {
        CompletableEventReaper reaper = new CompletableEventReaper(new LogContext());
        long rmPassMs = 50;

        try (ConsumerNetworkThread thread = newThreadWithReaper(reaper)) {
            NetworkClientDelegate.PollResult idle = new NetworkClientDelegate.PollResult(ConsumerNetworkThread.MAX_POLL_TIMEOUT_MS);
            when(requestManagers.entries()).thenReturn(List.of(heartbeatRequestManager));
            // A request manager that burns part of the remaining deadline before the poll even starts.
            when(heartbeatRequestManager.poll(anyLong())).thenAnswer(invocation -> {
                time.sleep(rmPassMs);
                return idle;
            });
            when(networkClientDelegate.addAll(idle)).thenReturn(idle.timeUntilNextPollMs);
            doAnswer(invocation -> {
                time.sleep(invocation.<Long>getArgument(0));
                return null;
            }).when(networkClientDelegate).poll(anyLong(), anyLong());

            long timeoutMs = 2000;
            long startMs = time.milliseconds();
            FetchCommittedOffsetsEvent event = enqueueCommittedOffsetsEvent(timeoutMs);

            runUntilDone(thread, event);

            long elapsedMs = time.milliseconds() - startMs;
            assertThrows(TimeoutException.class, () -> ConsumerUtils.getResult(event.future()));
            assertTrue(elapsedMs < timeoutMs + ConsumerNetworkThread.MAX_POLL_TIMEOUT_MS,
                "The event must not wait for the poll cap; expired after " + elapsedMs + " ms");
            assertEquals(timeoutMs + 2 * rmPassMs, elapsedMs,
                "Overshoot should be bounded by the request-manager pass, which ran twice");
        }
    }

    /**
     * Tests that when an error occurs during {@link ConsumerNetworkThread#initializeResources()} that the
     * logic in {@link ConsumerNetworkThread#cleanup()} will not throw errors when closing.
     */
    private void testInitializeResourcesError(Supplier<NetworkClientDelegate> networkClientDelegateSupplier,
                                              Supplier<RequestManagers> requestManagersSupplier) {
        // A new ConsumerNetworkThread is created because the shared one doesn't have any issues initializing its
        // resources. However, most of the mocks can be reused, so this is mostly boilerplate except for the error
        // when a supplier is invoked.
        try (ConsumerNetworkThread thread = new ConsumerNetworkThread(
            new LogContext(),
            time,
            applicationEventQueue,
            applicationEventReaper,
            () -> applicationEventProcessor,
            networkClientDelegateSupplier,
            requestManagersSupplier,
            asyncConsumerMetrics
        )) {
            assertThrows(KafkaException.class, thread::initializeResources, "initializeResources should fail because one or more Supplier throws an error on get()");
            assertDoesNotThrow(thread::cleanup, "cleanup() should not cause an error because all references are checked before use");
        }
    }
}
