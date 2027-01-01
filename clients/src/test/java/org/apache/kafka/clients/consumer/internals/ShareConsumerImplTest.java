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

import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.NetworkClient;
import org.apache.kafka.clients.consumer.AcknowledgeType;
import org.apache.kafka.clients.consumer.AcknowledgementCommitCallback;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaShareConsumer;
import org.apache.kafka.clients.consumer.ShareConsumer;
import org.apache.kafka.clients.consumer.internals.events.ApplicationEventHandler;
import org.apache.kafka.clients.consumer.internals.events.BackgroundEvent;
import org.apache.kafka.clients.consumer.internals.events.CompletableEventReaper;
import org.apache.kafka.clients.consumer.internals.events.ErrorEvent;
import org.apache.kafka.clients.consumer.internals.events.ShareAcknowledgeAsyncEvent;
import org.apache.kafka.clients.consumer.internals.events.ShareAcknowledgeOnCloseEvent;
import org.apache.kafka.clients.consumer.internals.events.ShareAcknowledgeTransactionalEvent;
import org.apache.kafka.clients.consumer.internals.events.ShareAcknowledgementCommitCallbackRegistrationEvent;
import org.apache.kafka.clients.consumer.internals.events.ShareAcknowledgementEvent;
import org.apache.kafka.clients.consumer.internals.events.ShareFetchEvent;
import org.apache.kafka.clients.consumer.internals.events.SharePollEvent;
import org.apache.kafka.clients.consumer.internals.events.ShareSubscriptionChangeEvent;
import org.apache.kafka.clients.consumer.internals.events.ShareUnsubscribeEvent;
import org.apache.kafka.clients.consumer.internals.events.StopFindCoordinatorOnCloseEvent;
import org.apache.kafka.clients.consumer.internals.metrics.AsyncConsumerMetrics;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.internals.ShareTransactionParticipant;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.Metric;
import org.apache.kafka.common.MetricName;
import org.apache.kafka.common.TopicIdPartition;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.config.SaslConfigs;
import org.apache.kafka.common.errors.InvalidGroupIdException;
import org.apache.kafka.common.errors.InvalidRecordStateException;
import org.apache.kafka.common.errors.InvalidTopicException;
import org.apache.kafka.common.errors.ProducerFencedException;
import org.apache.kafka.common.errors.RecordDeserializationException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.metrics.Metrics;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.common.security.auth.SecurityProtocol;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.telemetry.internals.ClientTelemetryReporter;
import org.apache.kafka.common.utils.LogCaptureAppender;
import org.apache.kafka.common.utils.MockTime;
import org.apache.kafka.common.utils.Time;
import org.apache.kafka.common.utils.Timer;
import org.apache.kafka.common.utils.internals.LogContext;
import org.apache.kafka.test.MockConsumerInterceptor;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.ArgumentCaptor;
import org.mockito.ArgumentMatchers;
import org.mockito.InOrder;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.mockito.internal.stubbing.answers.CallsRealMethods;

import java.time.Duration;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;
import java.util.stream.Collectors;

import javax.security.auth.login.LoginException;

import static org.apache.kafka.clients.consumer.internals.ConsumerUtils.CONSUMER_SHARE_METRIC_GROUP;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isA;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@SuppressWarnings({"ClassFanOutComplexity", "unchecked"})
public class ShareConsumerImplTest {

    private static final Optional<Integer> DEFAULT_ACQUISITION_LOCK_TIMEOUT_MS = Optional.of(30000);
    private ShareConsumerImpl<String, String> consumer = null;

    private final Time time = new MockTime(1);
    private final ShareFetchCollector<String, String> fetchCollector = mock(ShareFetchCollector.class);
    private final ShareFetchMetricsManager shareFetchMetricsManager = mock(ShareFetchMetricsManager.class);
    private final ShareConsumerMetadata metadata = mock(ShareConsumerMetadata.class);
    private final ApplicationEventHandler applicationEventHandler = mock(ApplicationEventHandler.class);
    private final LinkedBlockingQueue<ShareAcknowledgementEvent> acknowledgementEventQueue = new LinkedBlockingQueue<>();
    private final LinkedBlockingQueue<BackgroundEvent> backgroundEventQueue = new LinkedBlockingQueue<>();
    private final CompletableEventReaper backgroundEventReaper = mock(CompletableEventReaper.class);

    @AfterEach
    public void resetAll() {
        backgroundEventQueue.clear();
        if (consumer != null) {
            consumer.close(Duration.ZERO);
        }
        consumer = null;
        Mockito.framework().clearInlineMocks();
        MockConsumerInterceptor.resetCounters();
    }

    private ShareConsumerImpl<String, String> newConsumer() {
        final Properties props = requiredConsumerProperties();
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "group-id");
        return newConsumer(props);
    }

    @SuppressWarnings("UnusedReturnValue")
    private ShareConsumerImpl<String, String> newConsumerWithEmptyGroupId() {
        final Properties props = requiredConsumerPropertiesAndGroupId("");
        return newConsumer(props);
    }

    private ShareConsumerImpl<String, String> newConsumer(Properties props) {
        final ConsumerConfig config = new ConsumerConfig(props);
        return newConsumer(config);
    }

    private ShareConsumerImpl<String, String> newConsumer(ConsumerConfig config) {
        return new ShareConsumerImpl<>(
                config,
                new StringDeserializer(),
                new StringDeserializer(),
                time,
                (a, b, c, d, e, f, g, h, i) -> applicationEventHandler,
                a -> backgroundEventReaper,
                (a, b, c, d) -> fetchCollector,
                acknowledgementEventQueue,
                backgroundEventQueue
        );
    }

    private ShareConsumerImpl<String, String> newConsumer(
        ShareSubscriptionState subscriptions
    ) {
        return newConsumer(
                mock(ShareFetchBuffer.class),
                subscriptions,
                "group-id",
                "client-id",
                "implicit");
    }

    private ShareConsumerImpl<String, String> newConsumer(
            ShareFetchBuffer fetchBuffer,
            ShareSubscriptionState subscriptions,
            String groupId,
            String clientId,
            String acknowledgementMode
    ) {
        final int defaultApiTimeoutMs = 1000;
        final int requestTimeoutMs = 30000;

        return new ShareConsumerImpl<>(
                new LogContext(),
                clientId,
                new StringDeserializer(),
                new StringDeserializer(),
                fetchBuffer,
                fetchCollector,
                shareFetchMetricsManager,
                time,
                applicationEventHandler,
                acknowledgementEventQueue,
                backgroundEventQueue,
                backgroundEventReaper,
                new Metrics(),
                subscriptions,
                metadata,
                requestTimeoutMs,
                defaultApiTimeoutMs,
                groupId,
                acknowledgementMode
        );
    }

    @Test
    public void testSuccessfulStartupShutdown() {
        ShareSubscriptionState subscriptions = new ShareSubscriptionState(new LogContext());
        consumer = newConsumer(subscriptions);

        completeShareAcknowledgeOnCloseApplicationEventSuccessfully();
        completeShareUnsubscribeApplicationEventSuccessfully(subscriptions);
        assertDoesNotThrow(() -> consumer.close());
    }

    @Test
    public void testInvalidGroupId() {
        KafkaException e = assertThrows(KafkaException.class, this::newConsumerWithEmptyGroupId);
        assertInstanceOf(InvalidGroupIdException.class, e.getCause());
    }

    @Test
    public void testFailConstructor() {
        final Properties props = requiredConsumerProperties();
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "group-id");
        props.put(ConsumerConfig.METRIC_REPORTER_CLASSES_CONFIG, "an.invalid.class");
        final ConsumerConfig config = new ConsumerConfig(props);

        try (LogCaptureAppender appender = LogCaptureAppender.createAndRegister()) {
            KafkaException ce = assertThrows(
                KafkaException.class,
                () -> newConsumer(config));
            assertTrue(ce.getMessage().contains("Failed to construct Kafka share consumer"), "Unexpected exception message: " + ce.getMessage());
            assertTrue(ce.getCause().getMessage().contains("Class an.invalid.class cannot be found"), "Unexpected cause: " + ce.getCause());

            boolean npeLogged = appender.getEvents().stream()
                .flatMap(event -> event.getThrowableInfo().stream())
                .anyMatch(str -> str.contains("NullPointerException"));

            assertFalse(npeLogged, "Unexpected NullPointerException during consumer construction");
        }
    }

    @Test
    public void testWakeupBeforeCallingPoll() {
        ShareSubscriptionState subscriptions = new ShareSubscriptionState(new LogContext());
        consumer = newConsumer(subscriptions);

        final String topicName = "foo";
        doReturn(ShareFetch.empty()).when(fetchCollector).collect(any(ShareFetchBuffer.class));

        final List<String> subscriptionTopic = List.of(topicName);
        completeShareSubscriptionChangeApplicationEventSuccessfully(subscriptions, subscriptionTopic);
        consumer.subscribe(subscriptionTopic);

        consumer.wakeup();

        assertThrows(WakeupException.class, () -> consumer.poll(Duration.ZERO));
        assertDoesNotThrow(() -> consumer.poll(Duration.ZERO));
    }

    @Test
    public void testControlRecordsOnEmptyFetch() {
        ShareSubscriptionState subscriptions = new ShareSubscriptionState(new LogContext());
        consumer = newConsumer(subscriptions);

        // Set up subscription
        final String topicName = "foo";
        final List<String> subscriptionTopic = List.of(topicName);
        completeShareSubscriptionChangeApplicationEventSuccessfully(subscriptions, subscriptionTopic);
        consumer.subscribe(subscriptionTopic);

        // Create a fetch with only GAP (no records)
        final TopicIdPartition tip = new TopicIdPartition(Uuid.randomUuid(), 0, topicName);
        final ShareInFlightBatch<String, String> batch = new ShareInFlightBatch<>(0, tip, DEFAULT_ACQUISITION_LOCK_TIMEOUT_MS);
        // Add GAP without adding any records
        batch.addGap(1);
        
        final ShareFetch<String, String> fetchWithOnlyGap = ShareFetch.empty();
        fetchWithOnlyGap.add(tip, batch);
        doReturn(fetchWithOnlyGap).when(fetchCollector).collect(any(ShareFetchBuffer.class));

        consumer.poll(Duration.ZERO);

        // Verify that a ShareAcknowledgeAsyncEvent was sent with the acknowledgement GAP for offset 1
        verify(applicationEventHandler).add(argThat(event -> {
            if (!(event instanceof ShareAcknowledgeAsyncEvent)) {
                return false;
            }
            ShareAcknowledgeAsyncEvent shareAcknowledgeAsyncEvent = (ShareAcknowledgeAsyncEvent) event;
            
            // Acknowledgements map should contain the GAP for offset 1
            Map<TopicIdPartition, NodeAcknowledgements> controlRecordAcks = shareAcknowledgeAsyncEvent.acknowledgementsMap();
            return controlRecordAcks.containsKey(tip) &&
                   controlRecordAcks.get(tip).acknowledgements().get(1L) == null; // Null indicates GAP
        }));
    }

    @Test
    public void testWakeupAfterEmptyFetch() {
        ShareSubscriptionState subscriptions = new ShareSubscriptionState(new LogContext());
        consumer = newConsumer(subscriptions);

        final String topicName = "foo";
        doAnswer(invocation -> {
            consumer.wakeup();
            return ShareFetch.empty();
        }).doAnswer(invocation -> ShareFetch.empty()).when(fetchCollector).collect(any(ShareFetchBuffer.class));

        final List<String> subscriptionTopic = List.of(topicName);
        completeShareSubscriptionChangeApplicationEventSuccessfully(subscriptions, subscriptionTopic);
        consumer.subscribe(subscriptionTopic);

        assertThrows(WakeupException.class, () -> consumer.poll(Duration.ofMinutes(1)));
        assertDoesNotThrow(() -> consumer.poll(Duration.ZERO));
    }

    @Test
    public void testWakeupAfterNonEmptyFetch() {
        ShareSubscriptionState subscriptions = new ShareSubscriptionState(new LogContext());
        consumer = newConsumer(subscriptions);

        final String topicName = "foo";
        final int partition = 3;
        final TopicIdPartition tip = new TopicIdPartition(Uuid.randomUuid(), partition, topicName);
        final ShareInFlightBatch<String, String> batch = new ShareInFlightBatch<>(0, tip, DEFAULT_ACQUISITION_LOCK_TIMEOUT_MS);
        batch.addRecord(new ConsumerRecord<>(topicName, partition, 2, "key1", "value1"));
        doAnswer(invocation -> {
            consumer.wakeup();
            final ShareFetch<String, String> fetch = ShareFetch.empty();
            fetch.add(tip, batch);
            return fetch;
        }).when(fetchCollector).collect(Mockito.any(ShareFetchBuffer.class));

        final List<String> subscriptionTopic = List.of(topicName);
        completeShareSubscriptionChangeApplicationEventSuccessfully(subscriptions, subscriptionTopic);
        consumer.subscribe(subscriptionTopic);

        // since wakeup() is called when the non-empty fetch is returned the wakeup should be ignored
        assertDoesNotThrow(() -> consumer.poll(Duration.ofMinutes(1)));
        // the previously ignored wake-up should not be ignored in the next call
        assertThrows(WakeupException.class, () -> consumer.poll(Duration.ZERO));
    }

    @Test
    public void testFailOnClosedConsumer() {
        ShareSubscriptionState subscriptions = new ShareSubscriptionState(new LogContext());
        consumer = newConsumer(subscriptions);

        completeShareAcknowledgeOnCloseApplicationEventSuccessfully();
        completeShareUnsubscribeApplicationEventSuccessfully(subscriptions);
        consumer.close();
        final IllegalStateException res = assertThrows(IllegalStateException.class, consumer::subscription);
        assertEquals("This consumer has already been closed.", res.getMessage());
        final IllegalStateException res2 = assertThrows(IllegalStateException.class, consumer::acquisitionLockTimeoutMs);
        assertEquals("This consumer has already been closed.", res2.getMessage());
    }

    @Test
    public void testShouldSendOneShareFetchEventPerPoll() {
        ShareSubscriptionState subscriptions = new ShareSubscriptionState(new LogContext());
        consumer = newConsumer(subscriptions);

        // Set up test data
        String topic = "test-topic";
        // Set up an empty fetch.
        ShareFetch<String, String> firstFetch = ShareFetch.empty();

        doReturn(firstFetch)
                .doReturn(ShareFetch.empty())
                .when(fetchCollector)
                .collect(any(ShareFetchBuffer.class));

        // Set up subscription
        List<String> topics = List.of(topic);
        completeShareSubscriptionChangeApplicationEventSuccessfully(subscriptions, topics);
        consumer.subscribe(topics);

        doReturn(0L).when(applicationEventHandler).maximumTimeToWait();
        // Check that only 1 ShareFetchEvent is sent per poll
        consumer.poll(Duration.ofMillis(100));
        verify(applicationEventHandler, times(1)).add(argThat(event -> event instanceof ShareFetchEvent));
    }

    @Test
    public void testAcknowledgementsSentWhenFetchCollectorThrows() {
        ShareSubscriptionState subscriptions = new ShareSubscriptionState(new LogContext());
        consumer = newConsumer(subscriptions);

        String topic = "test-topic";
        TopicIdPartition tip = new TopicIdPartition(Uuid.randomUuid(), 0, topic);
        ShareInFlightBatch<String, String> batch = new ShareInFlightBatch<>(0, tip, DEFAULT_ACQUISITION_LOCK_TIMEOUT_MS);
        batch.addRecord(new ConsumerRecord<>(topic, 0, 0, "key1", "value1"));
        batch.addRecord(new ConsumerRecord<>(topic, 0, 1, "key2", "value2"));

        // The first fetch returns records, and the second fetch throws an error which was buffered behind them
        ShareFetch<String, String> firstFetch = ShareFetch.empty();
        firstFetch.add(tip, batch);
        doReturn(firstFetch)
            .doThrow(new TopicAuthorizationException(Set.of("other-topic")))
            .when(fetchCollector)
            .collect(any(ShareFetchBuffer.class));

        List<String> topics = List.of(topic);
        completeShareSubscriptionChangeApplicationEventSuccessfully(subscriptions, topics);
        consumer.subscribe(topics);

        assertEquals(2, consumer.poll(Duration.ofMillis(100)).count());

        // The second poll implicitly acknowledges the records and then throws. The acknowledgments must still be sent.
        assertThrows(TopicAuthorizationException.class, () -> consumer.poll(Duration.ofMillis(100)));
        verify(applicationEventHandler, times(1)).add(argThat(event ->
            event instanceof ShareAcknowledgeAsyncEvent &&
                ((ShareAcknowledgeAsyncEvent) event).acknowledgementsMap().get(tip) != null &&
                ((ShareAcknowledgeAsyncEvent) event).acknowledgementsMap().get(tip).acknowledgements().size() == 2));
        verify(applicationEventHandler, never()).add(argThat(event -> event instanceof ShareFetchEvent));
    }

    @Test
    public void testUnsubscribeWithTopicAuthorizationException() {
        ShareSubscriptionState subscriptions = new ShareSubscriptionState(new LogContext());
        consumer = newConsumer(subscriptions);

        backgroundEventQueue.add(new ErrorEvent(new TopicAuthorizationException(Set.of("test-topic"))));
        completeShareUnsubscribeApplicationEventSuccessfully(subscriptions);
        assertDoesNotThrow(() -> consumer.unsubscribe());
        assertDoesNotThrow(() -> consumer.close());
    }

    @Test
    public void testCloseWithInvalidTopicException() {
        ShareSubscriptionState subscriptions = new ShareSubscriptionState(new LogContext());
        consumer = newConsumer(subscriptions);

        backgroundEventQueue.add(new ErrorEvent(new InvalidTopicException(Set.of("!test-topic"))));
        completeShareUnsubscribeApplicationEventSuccessfully(subscriptions);
        assertDoesNotThrow(() -> consumer.close());
    }

    @Test
    public void testTransactionalModeRequiresProviderAndProducerOwnsCommit() {
        consumer = newConsumer(mock(ShareFetchBuffer.class), new ShareSubscriptionState(new LogContext()), "group-id", "client-id", "transactional");
        assertThrows(IllegalStateException.class, () -> consumer.poll(Duration.ZERO));
        assertThrows(IllegalStateException.class, consumer::commitAsync);
        assertThrows(IllegalStateException.class, consumer::commitSync);
    }

    @Test
    public void testTransactionalModeReservesExactRecordAndBlocksNextPollUntilFinalOutcome() {
        ShareSubscriptionState subscriptions = new ShareSubscriptionState(new LogContext());
        consumer = newConsumer(mock(ShareFetchBuffer.class), subscriptions, "group-id", "client-id", "transactional");
        KafkaProducer<?, ?> producer = mock(KafkaProducer.class);
        ShareTransactionParticipant.Registration registration = mock(ShareTransactionParticipant.Registration.class);
        ShareTransactionParticipant.Reservation reservation = mock(ShareTransactionParticipant.Reservation.class);
        ShareTransactionParticipant.TransactionContext transaction = mock(ShareTransactionParticipant.TransactionContext.class);
        AtomicReference<ShareTransactionParticipant> participant = new AtomicReference<>();
        doAnswer(invocation -> {
            participant.set(invocation.getArgument(0));
            return registration;
        }).when(producer).registerShareTransactionParticipant(any());
        doReturn(reservation).when(registration).reserve();
        doReturn(transaction).when(reservation).transaction();
        consumer.setTransactionContextProvider(producer);
        String topic = "transactional-input";
        TopicIdPartition partition = new TopicIdPartition(Uuid.randomUuid(), 0, topic);
        ShareInFlightBatch<String, String> batch = new ShareInFlightBatch<>(0, partition, Optional.empty(), Uuid.randomUuid());
        ConsumerRecord<String, String> record = new ConsumerRecord<>(topic, 0, 0L, "key", "value");
        batch.addRecord(record, Uuid.randomUuid());
        ShareFetch<String, String> fetch = ShareFetch.empty();
        fetch.add(partition, batch);
        doReturn(fetch).doReturn(ShareFetch.empty()).when(fetchCollector).collect(any(ShareFetchBuffer.class));
        completeShareSubscriptionChangeApplicationEventSuccessfully(subscriptions, List.of(topic));
        consumer.subscribe(List.of(topic));
        assertEquals(1, consumer.poll(Duration.ofMillis(100)).count());
        assertThrows(IllegalArgumentException.class, () -> consumer.acknowledge(record, AcknowledgeType.RELEASE));
        assertThrows(IllegalStateException.class, () -> consumer.acknowledge(new ConsumerRecord<>(topic, 0, 0L, "key", "value")));
        consumer.acknowledge(record);
        verify(reservation).complete();
        assertTrue(fetch.takeAcknowledgedRecords().isEmpty());
        assertThrows(IllegalStateException.class, () -> consumer.poll(Duration.ZERO));
        CompletableFuture<Void> stage = participant.get().stage(transaction);
        verify(applicationEventHandler).add(argThat(event -> event instanceof ShareAcknowledgeTransactionalEvent));
        assertFalse(stage.isDone());
        assertThrows(IllegalStateException.class, () -> consumer.poll(Duration.ZERO));
        participant.get().complete(transaction, ShareTransactionParticipant.Outcome.COMMITTED, null);
        assertFalse(batch.hasTransactionalAcknowledgements());
        assertDoesNotThrow(() -> consumer.poll(Duration.ZERO));
    }

    @Test
    public void testTransactionalModeRequiresRecordLimitAcquisition() {
        Properties properties = requiredConsumerPropertiesAndGroupId("group-id");
        properties.put(ConsumerConfig.SHARE_ACKNOWLEDGEMENT_MODE_CONFIG, "transactional");
        properties.put(ConsumerConfig.SHARE_ACQUIRE_MODE_CONFIG, "batch_optimized");
        KafkaException e = assertThrows(KafkaException.class, () -> newConsumer(shareConsumerConfig(properties)));
        assertInstanceOf(IllegalArgumentException.class, e.getCause());
        properties.put(ConsumerConfig.SHARE_ACQUIRE_MODE_CONFIG, "RECORD_LIMIT");
        consumer = assertDoesNotThrow(() -> newConsumer(shareConsumerConfig(properties)));
    }

    private static ConsumerConfig shareConsumerConfig(Properties properties) {
        return new ConsumerConfig(properties) {
            @Override
            protected void checkUnsupportedConfigsPostProcess() {
            }
        };
    }

    @Test
    public void testTransactionalModeContinuesAfterRecordDeserializationException() {
        TopicIdPartition partition = new TopicIdPartition(Uuid.randomUuid(), 0, "transactional-input");
        TransactionBinding binding = newTransactionalConsumer(partition);
        ShareInFlightBatch<String, String> batch = new ShareInFlightBatch<>(0, partition, Optional.empty(), Uuid.randomUuid());
        batch.addAcknowledgement(0L, AcknowledgeType.RELEASE);
        ShareFetch<String, String> failedFetch = ShareFetch.empty();
        failedFetch.add(partition, batch);
        doThrow(new ShareFetchException(failedFetch, new RecordDeserializationException(
            RecordDeserializationException.DeserializationExceptionOrigin.VALUE, partition.topicPartition(), 0L, 0L,
            TimestampType.CREATE_TIME, null, null, null, "poison", null)))
            .doReturn(ShareFetch.empty()).when(fetchCollector).collect(any(ShareFetchBuffer.class));

        assertThrows(RecordDeserializationException.class, () -> consumer.poll(Duration.ZERO));
        assertEquals(0, consumer.poll(Duration.ZERO).count());
        verify(applicationEventHandler).add(argThat(event -> event instanceof ShareFetchEvent &&
            ((ShareFetchEvent) event).acknowledgementsMap().get(partition).acknowledgements().get(0L) == AcknowledgeType.RELEASE));
        verify(binding.registration, never()).reserve();
    }

    @Test
    public void testTransactionalPollUnitCanUseSeveralTransactions() {
        TopicIdPartition partition = new TopicIdPartition(Uuid.randomUuid(), 0, "transactional-input");
        TransactionBinding binding = newTransactionalConsumer(partition);
        List<ConsumerRecord<String, String>> records = returnRecordsFromNextPoll(partition, 2);
        assertEquals(2, consumer.poll(Duration.ofMillis(100)).count());

        consumer.acknowledge(records.get(0));
        assertFalse(binding.participant.stage(binding.transaction).isDone());
        binding.participant.complete(binding.transaction, ShareTransactionParticipant.Outcome.COMMITTED, null);
        assertThrows(IllegalStateException.class, () -> consumer.poll(Duration.ZERO));

        binding.beginTransaction(2);
        consumer.acknowledge(records.get(1), AcknowledgeType.REJECT);
        assertFalse(binding.participant.stage(binding.transaction).isDone());
        binding.participant.complete(binding.transaction, ShareTransactionParticipant.Outcome.COMMITTED, null);
        assertDoesNotThrow(() -> consumer.poll(Duration.ZERO));
        verify(applicationEventHandler, times(2)).add(isA(ShareAcknowledgeTransactionalEvent.class));
    }

    @Test
    public void testTransactionalAbortReportsOneFailureAndReleasesRecords() {
        TopicIdPartition partition = new TopicIdPartition(Uuid.randomUuid(), 0, "transactional-input");
        TransactionBinding binding = newTransactionalConsumer(partition);
        AcknowledgementCommitCallback callback = mock(AcknowledgementCommitCallback.class);
        consumer.setAcknowledgementCommitCallback(callback);
        List<ConsumerRecord<String, String>> records = returnRecordsFromNextPoll(partition, 1);
        assertEquals(1, consumer.poll(Duration.ofMillis(100)).count());

        consumer.acknowledge(records.get(0));
        binding.participant.complete(binding.transaction, ShareTransactionParticipant.Outcome.ABORTED, null);
        verify(applicationEventHandler).add(argThat(event -> event instanceof ShareAcknowledgeAsyncEvent &&
            ((ShareAcknowledgeAsyncEvent) event).acknowledgementsMap().get(partition).acknowledgements().get(0L) == AcknowledgeType.RELEASE));
        consumer.poll(Duration.ZERO);
        verify(callback).onComplete(eq(Map.of(partition, Set.of(0L))), isA(KafkaException.class));

        consumer.setAcknowledgementCommitCallback(null);
        verify(applicationEventHandler, never()).add(isA(ShareAcknowledgementCommitCallbackRegistrationEvent.class));
    }

    @Test
    public void testTransactionContextProviderCanBeReplacedWhenNoTransactionIsPending() {
        TopicIdPartition partition = new TopicIdPartition(Uuid.randomUuid(), 0, "transactional-input");
        TransactionBinding first = newTransactionalConsumer(partition);
        List<ConsumerRecord<String, String>> records = returnRecordsFromNextPoll(partition, 2);
        assertEquals(2, consumer.poll(Duration.ofMillis(100)).count());
        consumer.acknowledge(records.get(0));

        TransactionBinding second = new TransactionBinding();
        assertThrows(IllegalStateException.class, () -> consumer.setTransactionContextProvider(second.producer));
        verify(second.producer, never()).registerShareTransactionParticipant(any());
        first.participant.complete(first.transaction, ShareTransactionParticipant.Outcome.UNKNOWN, new ProducerFencedException("fenced"));

        TransactionBinding refused = new TransactionBinding();
        doThrow(new IllegalStateException("already bound")).when(refused.producer).registerShareTransactionParticipant(any());
        assertThrows(IllegalStateException.class, () -> consumer.setTransactionContextProvider(refused.producer));
        verify(first.registration, never()).close();

        consumer.setTransactionContextProvider(second.producer);
        verify(first.registration).close();
        consumer.acknowledge(records.get(1));
        verify(second.reservation).complete();
        assertFalse(second.participant.stage(second.transaction).isDone());
    }

    @Test
    public void testTransactionalCloseSendsInternalAcknowledgements() {
        TopicIdPartition partition = new TopicIdPartition(Uuid.randomUuid(), 0, "transactional-input");
        newTransactionalConsumer(partition);
        ShareInFlightBatch<String, String> batch = new ShareInFlightBatch<>(0, partition, Optional.empty(), Uuid.randomUuid());
        batch.addRecord(new ConsumerRecord<>(partition.topic(), 0, 1L, "key", "value"), Uuid.randomUuid());
        batch.addGap(0L);
        ShareFetch<String, String> fetch = ShareFetch.empty();
        fetch.add(partition, batch);
        doReturn(fetch).when(fetchCollector).collect(any(ShareFetchBuffer.class));
        assertEquals(1, consumer.poll(Duration.ofMillis(100)).count());

        consumer.close(Duration.ZERO);
        ArgumentCaptor<ShareAcknowledgeOnCloseEvent> event = ArgumentCaptor.forClass(ShareAcknowledgeOnCloseEvent.class);
        verify(applicationEventHandler).addAndGet(event.capture());
        assertEquals(Set.of(0L), event.getValue().acknowledgementsMap().get(partition).acknowledgements().getAcknowledgementsTypeMap().keySet());
    }

    private TransactionBinding newTransactionalConsumer(TopicIdPartition partition) {
        ShareSubscriptionState subscriptions = new ShareSubscriptionState(new LogContext());
        consumer = newConsumer(mock(ShareFetchBuffer.class), subscriptions, "group-id", "client-id", "transactional");
        TransactionBinding binding = new TransactionBinding();
        consumer.setTransactionContextProvider(binding.producer);
        completeShareSubscriptionChangeApplicationEventSuccessfully(subscriptions, List.of(partition.topic()));
        consumer.subscribe(List.of(partition.topic()));
        return binding;
    }

    private List<ConsumerRecord<String, String>> returnRecordsFromNextPoll(TopicIdPartition partition, int count) {
        ShareInFlightBatch<String, String> batch = new ShareInFlightBatch<>(0, partition, Optional.empty(), Uuid.randomUuid());
        for (int offset = 0; offset < count; offset++) {
            batch.addRecord(new ConsumerRecord<>(partition.topic(), partition.partition(), offset, "key", "value"), Uuid.randomUuid());
        }
        ShareFetch<String, String> fetch = ShareFetch.empty();
        fetch.add(partition, batch);
        doReturn(fetch).doReturn(ShareFetch.empty()).when(fetchCollector).collect(any(ShareFetchBuffer.class));
        return batch.getInFlightRecords();
    }

    private static final class TransactionBinding {
        private final KafkaProducer<?, ?> producer = mock(KafkaProducer.class);
        private final ShareTransactionParticipant.Registration registration = mock(ShareTransactionParticipant.Registration.class);
        private final ShareTransactionParticipant.Reservation reservation = mock(ShareTransactionParticipant.Reservation.class);
        private ShareTransactionParticipant.TransactionContext transaction;
        private ShareTransactionParticipant participant;

        private TransactionBinding() {
            doAnswer(invocation -> {
                participant = invocation.getArgument(0);
                return registration;
            }).when(producer).registerShareTransactionParticipant(any());
            doReturn(reservation).when(registration).reserve();
            beginTransaction(1);
        }

        private void beginTransaction(long sequence) {
            transaction = mock(ShareTransactionParticipant.TransactionContext.class);
            doReturn(sequence).when(transaction).sequence();
            doReturn(transaction).when(reservation).transaction();
        }
    }

    @Test
    public void testExplicitModeUnacknowledgedRecords() {
        // Set up consumer with explicit acknowledgement mode
        ShareSubscriptionState subscriptions = new ShareSubscriptionState(new LogContext());
        consumer = newConsumer(
                mock(ShareFetchBuffer.class),
                subscriptions,
                "group-id",
                "client-id",
                "explicit");

        // Set up test data
        String topic = "test-topic";
        int partition = 0;
        TopicIdPartition tip = new TopicIdPartition(Uuid.randomUuid(), partition, topic);
        ShareInFlightBatch<String, String> batch = new ShareInFlightBatch<>(0, tip, DEFAULT_ACQUISITION_LOCK_TIMEOUT_MS);
        batch.addRecord(new ConsumerRecord<>(topic, partition, 0, "key1", "value1"));
        batch.addRecord(new ConsumerRecord<>(topic, partition, 1, "key2", "value2"));

        // Set up first fetch to return records
        ShareFetch<String, String> firstFetch = ShareFetch.empty();
        firstFetch.add(tip, batch);
        doReturn(firstFetch)
            .doReturn(ShareFetch.empty())
            .when(fetchCollector)
            .collect(any(ShareFetchBuffer.class));

        // Set up subscription
        List<String> topics = List.of(topic);
        completeShareSubscriptionChangeApplicationEventSuccessfully(subscriptions, topics);
        consumer.subscribe(topics);
        assertEquals(Optional.empty(), consumer.acquisitionLockTimeoutMs());

        // First poll should succeed and return records
        ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));
        assertEquals(2, records.count(), "Should have received 2 records");
        assertEquals(DEFAULT_ACQUISITION_LOCK_TIMEOUT_MS, consumer.acquisitionLockTimeoutMs());

        // Second poll should fail because records weren't acknowledged
        IllegalStateException exception = assertThrows(
            IllegalStateException.class,
            () -> consumer.poll(Duration.ofMillis(100))
        );
        assertTrue(
            exception.getMessage().contains("All records must be acknowledged in explicit acknowledgement mode."),
            "Unexpected error message: " + exception.getMessage()
        );
        assertEquals(DEFAULT_ACQUISITION_LOCK_TIMEOUT_MS, consumer.acquisitionLockTimeoutMs());

        // Verify that acknowledging one record but not all still throws exception
        Iterator<ConsumerRecord<String, String>> iterator = records.iterator();
        consumer.acknowledge(iterator.next());
        exception = assertThrows(
            IllegalStateException.class,
            () -> consumer.poll(Duration.ofMillis(100))
        );
        assertTrue(
            exception.getMessage().contains("All records must be acknowledged in explicit acknowledgement mode."),
            "Unexpected error message: " + exception.getMessage()
        );

        // Verify that after acknowledging all records, poll succeeds
        consumer.acknowledge(iterator.next());
        
        // Set up second fetch to return new records
        ShareFetch<String, String> secondFetch = ShareFetch.empty();
        ShareInFlightBatch<String, String> newBatch = new ShareInFlightBatch<>(2, tip, DEFAULT_ACQUISITION_LOCK_TIMEOUT_MS);
        newBatch.addRecord(new ConsumerRecord<>(topic, partition, 2, "key3", "value3"));
        newBatch.addRecord(new ConsumerRecord<>(topic, partition, 3, "key4", "value4"));
        secondFetch.add(tip, newBatch);
        
        // Reset mock to return new records
        doReturn(secondFetch)
            .when(fetchCollector)
            .collect(any(ShareFetchBuffer.class));

        // Verify that poll succeeds and returns new records
        ConsumerRecords<String, String> newRecords = consumer.poll(Duration.ofMillis(100));
        assertEquals(2, newRecords.count(), "Should have received 2 new records");
    }

    @Test
    public void testExplicitModeRenewAndAcknowledgeOnPoll() {
        // Set up consumer with explicit acknowledgement mode
        ShareSubscriptionState subscriptions = new ShareSubscriptionState(new LogContext());
        consumer = newConsumer(
            mock(ShareFetchBuffer.class),
            subscriptions,
            "group-id",
            "client-id",
            "explicit");

        // Set up test data
        String topic = "test-topic";
        int partition = 0;
        TopicIdPartition tip = new TopicIdPartition(Uuid.randomUuid(), partition, topic);
        ShareInFlightBatch<String, String> batch = new ShareInFlightBatch<>(0, tip, DEFAULT_ACQUISITION_LOCK_TIMEOUT_MS);
        batch.addRecord(new ConsumerRecord<>(topic, partition, 0, "key1", "value1"));
        batch.addRecord(new ConsumerRecord<>(topic, partition, 1, "key2", "value2"));

        // Set up first fetch to return records
        ShareFetch<String, String> firstFetch = ShareFetch.empty();
        firstFetch.add(tip, batch);
        doReturn(firstFetch)
            .when(fetchCollector)
            .collect(any(ShareFetchBuffer.class));

        // Set up subscription
        List<String> topics = List.of(topic);
        completeShareSubscriptionChangeApplicationEventSuccessfully(subscriptions, topics);
        consumer.subscribe(topics);

        // First poll should succeed and return records
        ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));
        assertEquals(2, records.count(), "Should have received 2 records");
        assertEquals(DEFAULT_ACQUISITION_LOCK_TIMEOUT_MS, consumer.acquisitionLockTimeoutMs());

        // Renew the first record and accept the second
        Iterator<ConsumerRecord<String, String>> iterator = records.iterator();
        consumer.acknowledge(iterator.next(), AcknowledgeType.RENEW);
        consumer.acknowledge(iterator.next(), AcknowledgeType.ACCEPT);

        // Second poll should succeed and return the renewed record again
        records = consumer.poll(Duration.ofMillis(100));
        assertEquals(0, records.count(), "Should have received 1 record");
        assertTrue(firstFetch.hasRenewals());
        assertEquals(DEFAULT_ACQUISITION_LOCK_TIMEOUT_MS, consumer.acquisitionLockTimeoutMs());

        Acknowledgements acks = Acknowledgements.empty();
        acks.add(0, AcknowledgeType.RENEW);
        acks.complete(null);
        ShareAcknowledgementEvent e = new ShareAcknowledgementEvent(Map.of(tip, acks), true, Optional.empty());
        acknowledgementEventQueue.add(e);

        records = consumer.poll(Duration.ofMillis(100));
        assertEquals(1, records.count(), "Should have received 1 record");
        assertFalse(firstFetch.hasRenewals());
        iterator = records.iterator();
        ConsumerRecord<String, String> renewedRecord = iterator.next();
        assertEquals(0, renewedRecord.offset());
        consumer.acknowledge(renewedRecord);
        assertEquals(DEFAULT_ACQUISITION_LOCK_TIMEOUT_MS, consumer.acquisitionLockTimeoutMs());

        // Set up next fetch to return no records
        doReturn(ShareFetch.empty())
            .when(fetchCollector)
            .collect(any(ShareFetchBuffer.class));

        // Third poll should return no records
        records = consumer.poll(Duration.ofMillis(100));
        assertTrue(records.isEmpty());

        // Set up next fetch to return new records
        ShareFetch<String, String> thirdFetch = ShareFetch.empty();
        ShareInFlightBatch<String, String> newBatch = new ShareInFlightBatch<>(2, tip, DEFAULT_ACQUISITION_LOCK_TIMEOUT_MS);
        newBatch.addRecord(new ConsumerRecord<>(topic, partition, 2, "key3", "value3"));
        newBatch.addRecord(new ConsumerRecord<>(topic, partition, 3, "key4", "value4"));
        thirdFetch.add(tip, newBatch);

        // Reset mock to return new records
        doReturn(thirdFetch)
            .when(fetchCollector)
            .collect(any(ShareFetchBuffer.class));

        // Verify that poll succeeds and returns new records
        ConsumerRecords<String, String> newRecords = consumer.poll(Duration.ofMillis(100));
        assertEquals(2, newRecords.count(), "Should have received 2 new records");
        assertEquals(DEFAULT_ACQUISITION_LOCK_TIMEOUT_MS, consumer.acquisitionLockTimeoutMs());
    }

    @Test
    public void testCloseWithTopicAuthorizationException() {
        ShareSubscriptionState subscriptions = new ShareSubscriptionState(new LogContext());
        consumer = newConsumer(subscriptions);

        completeShareUnsubscribeApplicationEventSuccessfully(subscriptions);
        assertDoesNotThrow(() -> consumer.close());
    }

    @Test
    public void testStopFindCoordinatorOnClose() {
        ShareSubscriptionState subscriptions = new ShareSubscriptionState(new LogContext());
        consumer = newConsumer(subscriptions);

        // Set up the expected successful completion of close events
        completeShareAcknowledgeOnCloseApplicationEventSuccessfully();
        completeShareUnsubscribeApplicationEventSuccessfully(subscriptions);

        // Close the consumer
        consumer.close();

        // Verify events are sent in correct order using InOrder
        InOrder inOrder = inOrder(applicationEventHandler);
        inOrder.verify(applicationEventHandler).addAndGet(any(ShareAcknowledgeOnCloseEvent.class));
        inOrder.verify(applicationEventHandler).add(any(ShareUnsubscribeEvent.class));
        inOrder.verify(applicationEventHandler).add(any(StopFindCoordinatorOnCloseEvent.class));
    }

    @Test
    public void testVerifyApplicationEventOnShutdown() {
        ShareSubscriptionState subscriptions = new ShareSubscriptionState(new LogContext());
        consumer = newConsumer(subscriptions);

        completeShareAcknowledgeOnCloseApplicationEventSuccessfully();
        completeShareUnsubscribeApplicationEventSuccessfully(subscriptions);
        consumer.close();
        verify(applicationEventHandler).addAndGet(any(ShareAcknowledgeOnCloseEvent.class));
        verify(applicationEventHandler).add(any(ShareUnsubscribeEvent.class));
    }

    @Test
    public void testAcknowledgementCommitCallbackRegistrationEvent() {
        consumer = newConsumer();
        AcknowledgementCommitCallback callback = mock(AcknowledgementCommitCallback.class);

        consumer.setAcknowledgementCommitCallback(callback);
        verify(applicationEventHandler).add(argThat(event ->
            event instanceof ShareAcknowledgementCommitCallbackRegistrationEvent &&
            ((ShareAcknowledgementCommitCallbackRegistrationEvent) event).isCallbackRegistered()
        ));

        consumer.setAcknowledgementCommitCallback(callback);
        // As we have already set the callback, we should not add another event. We only add when we initially register.
        verify(applicationEventHandler, times(1)).add(any(ShareAcknowledgementCommitCallbackRegistrationEvent.class));
    }

    @Test
    public void testAcknowledgementCommitCallbackRegistrationEvent_Null() {
        consumer = newConsumer();
        AcknowledgementCommitCallback callback = mock(AcknowledgementCommitCallback.class);

        consumer.setAcknowledgementCommitCallback(null);
        // Initially callback is set to null, setting again to null should not add an event.
        verify(applicationEventHandler, times(0)).add(any(ShareAcknowledgementCommitCallbackRegistrationEvent.class));

        consumer.setAcknowledgementCommitCallback(callback);
        verify(applicationEventHandler, times(1)).add(any(ShareAcknowledgementCommitCallbackRegistrationEvent.class));

        // Now we are changing from a non-null callback to null, this should add an event.
        consumer.setAcknowledgementCommitCallback(null);
        verify(applicationEventHandler).add(argThat(event ->
                event instanceof ShareAcknowledgementCommitCallbackRegistrationEvent &&
                !((ShareAcknowledgementCommitCallbackRegistrationEvent) event).isCallbackRegistered()));
    }

    @Test
    public void testCompleteQuietly() {
        AtomicReference<Throwable> exception = new AtomicReference<>();
        CompletableFuture<Object> future = CompletableFuture.completedFuture(null);
        consumer = newConsumer();
        assertDoesNotThrow(() -> consumer.completeQuietly(() ->
                future.get(0, TimeUnit.MILLISECONDS), "test", exception));
        assertNull(exception.get());

        assertDoesNotThrow(() -> consumer.completeQuietly(() -> {
            throw new KafkaException("Test exception");
        }, "test", exception));
        assertInstanceOf(KafkaException.class, exception.get());
    }

    @Test
    public void testSubscribeGeneratesEvent() {
        ShareSubscriptionState subscriptions = new ShareSubscriptionState(new LogContext());
        consumer = newConsumer(subscriptions);

        String topic = "topic1";
        final List<String> subscriptionTopic = List.of(topic);
        completeShareSubscriptionChangeApplicationEventSuccessfully(subscriptions, subscriptionTopic);
        consumer.subscribe(subscriptionTopic);
        assertEquals(Set.of(topic), consumer.subscription());
        verify(applicationEventHandler).addAndGet(ArgumentMatchers.isA(ShareSubscriptionChangeEvent.class));
    }

    @Test
    public void testUnsubscribeGeneratesUnsubscribeEvent() {
        ShareSubscriptionState subscriptions = new ShareSubscriptionState(new LogContext());
        consumer = newConsumer(subscriptions);

        completeShareUnsubscribeApplicationEventSuccessfully(subscriptions);

        consumer.unsubscribe();

        verify(applicationEventHandler).addAndGet(ArgumentMatchers.isA(ShareUnsubscribeEvent.class));
    }

    @Test
    public void testSubscribeToEmptyListActsAsUnsubscribe() {
        ShareSubscriptionState subscriptions = new ShareSubscriptionState(new LogContext());
        consumer = newConsumer(subscriptions);

        completeShareUnsubscribeApplicationEventSuccessfully(subscriptions);

        consumer.subscribe(List.of());

        verify(applicationEventHandler).addAndGet(ArgumentMatchers.isA(ShareUnsubscribeEvent.class));
    }

    @Test
    public void testSubscribeToNullTopicCollection() {
        consumer = newConsumer();
        assertThrows(IllegalArgumentException.class, () -> consumer.subscribe(null));
    }

    @Test
    public void testSubscriptionOnNullTopic() {
        consumer = newConsumer();
        assertThrows(IllegalArgumentException.class, () -> consumer.subscribe(Collections.singletonList(null)));
    }

    @Test
    public void testSubscriptionOnEmptyTopic() {
        consumer = newConsumer();
        String emptyTopic = "  ";
        assertThrows(IllegalArgumentException.class, () -> consumer.subscribe(Collections.singletonList(emptyTopic)));
    }

    @Test
    public void testBackgroundError() {
        final String groupId = "shareGroupA";
        final ConsumerConfig config = new ConsumerConfig(requiredConsumerPropertiesAndGroupId(groupId));
        consumer = newConsumer(config);

        final KafkaException expectedException = new KafkaException("Nobody expects the Spanish Inquisition");
        final ErrorEvent errorBackgroundEvent = new ErrorEvent(expectedException);
        backgroundEventQueue.add(errorBackgroundEvent);
        consumer.subscribe(List.of("t1"));
        final KafkaException exception = assertThrows(KafkaException.class, () -> consumer.poll(Duration.ZERO));

        assertEquals(expectedException.getMessage(), exception.getMessage());
    }

    @Test
    public void testMultipleBackgroundErrors() {
        final String groupId = "shareGroupA";
        final ConsumerConfig config = new ConsumerConfig(requiredConsumerPropertiesAndGroupId(groupId));
        consumer = newConsumer(config);

        final KafkaException expectedException1 = new KafkaException("Nobody expects the Spanish Inquisition");
        final ErrorEvent errorBackgroundEvent1 = new ErrorEvent(expectedException1);
        backgroundEventQueue.add(errorBackgroundEvent1);
        final KafkaException expectedException2 = new KafkaException("Spam, Spam, Spam");
        final ErrorEvent errorBackgroundEvent2 = new ErrorEvent(expectedException2);
        backgroundEventQueue.add(errorBackgroundEvent2);
        consumer.subscribe(List.of("t1"));
        final KafkaException exception = assertThrows(KafkaException.class, () -> consumer.poll(Duration.ZERO));

        assertEquals(expectedException1.getMessage(), exception.getMessage());
        assertTrue(backgroundEventQueue.isEmpty());
    }

    @Test
    public void testGroupIdNull() {
        final Properties props = requiredConsumerProperties();
        final ConsumerConfig config = new ConsumerConfig(props);

        final Exception exception = assertThrows(
                KafkaException.class,
                () -> consumer = newConsumer(config)
        );

        assertEquals("Failed to construct Kafka share consumer", exception.getMessage());
    }

    @Test
    public void testGroupIdEmpty() {
        testInvalidGroupId("");
    }

    @Test
    public void testGroupIdOnlyWhitespaces() {
        testInvalidGroupId("       ");
    }

    private void testInvalidGroupId(final String groupId) {
        final Properties props = requiredConsumerPropertiesAndGroupId(groupId);
        final ConsumerConfig config = new ConsumerConfig(props);

        final Exception exception = assertThrows(
                KafkaException.class,
                () -> consumer = newConsumer(config)
        );

        assertEquals("Failed to construct Kafka share consumer", exception.getMessage());
    }

    @Test
    public void testEnsurePollEventSentOnConsumerPoll() {
        ShareSubscriptionState subscriptions = new ShareSubscriptionState(new LogContext());
        consumer = newConsumer(subscriptions);

        final TopicPartition tp = new TopicPartition("topic", 0);
        final TopicIdPartition tip = new TopicIdPartition(Uuid.randomUuid(), tp);
        final ShareInFlightBatch<String, String> batch = new ShareInFlightBatch<>(0, tip, DEFAULT_ACQUISITION_LOCK_TIMEOUT_MS);
        batch.addRecord(new ConsumerRecord<>("topic", 0, 2, "key1", "value1"));
        final ShareFetch<String, String> fetch = ShareFetch.empty();
        fetch.add(tip, batch);
        doAnswer(invocation -> fetch)
                .when(fetchCollector)
                .collect(Mockito.any(ShareFetchBuffer.class));

        final List<String> subscriptionTopic = List.of("topic");
        completeShareSubscriptionChangeApplicationEventSuccessfully(subscriptions, subscriptionTopic);
        consumer.subscribe(subscriptionTopic);

        consumer.poll(Duration.ofMillis(100));
        verify(applicationEventHandler).add(any(SharePollEvent.class));
        verify(applicationEventHandler).addAndGet(any(ShareSubscriptionChangeEvent.class));

        completeShareAcknowledgeOnCloseApplicationEventSuccessfully();
        completeShareUnsubscribeApplicationEventSuccessfully(subscriptions);
        consumer.close();
        verify(applicationEventHandler).addAndGet(any(ShareAcknowledgeOnCloseEvent.class));
    }

    @Test
    public void testPollDoesNotAddNewSharePollEventWhenOneIsAlreadyInFlight() {
        ShareFetchBuffer fetchBuffer = mock(ShareFetchBuffer.class);
        ShareSubscriptionState subscriptions = new ShareSubscriptionState(new LogContext());
        consumer = newConsumer(fetchBuffer, subscriptions, "group-id", "client-id", "implicit");

        TopicPartition tp = new TopicPartition("topic1", 0);
        subscriptions.subscribe(Collections.singleton(tp.topic()));
        subscriptions.assignFromSubscribed(Collections.singleton(tp));

        // Keep pollForFetches from spinning by making it "wait" and advance MockTime.
        doReturn(100L).when(applicationEventHandler).maximumTimeToWait();
        doAnswer(invocation -> {
            Timer pollTimer = invocation.getArgument(0, Timer.class);
            time.sleep(pollTimer.remainingMs());
            return null;
        }).when(fetchBuffer).awaitNotEmpty(any(Timer.class));

        // Always empty fetch: forces multiple loop iterations until the overall poll timeout expires.
        doReturn(ShareFetch.empty()).when(fetchCollector).collect(any(ShareFetchBuffer.class));

        ConsumerRecords<?, ?> result = consumer.poll(Duration.ofMillis(450));
        assertTrue(result.isEmpty());

        // Ensure we actually exercised the "wait for fetches" path (i.e., more than a trivial single pass).
        verify(fetchBuffer, atLeastOnce()).awaitNotEmpty(any(Timer.class));

        // Only one SharePollEvent must have been added despite multiple poll loop iterations.
        verify(applicationEventHandler, times(1)).add(any(SharePollEvent.class));
    }

    @ParameterizedTest
    @EnumSource(value = Errors.class, names = {"TOPIC_AUTHORIZATION_FAILED", "GROUP_AUTHORIZATION_FAILED", "INVALID_TOPIC_EXCEPTION"})
    public void testCloseWithBackgroundQueueErrorsAfterUnsubscribe(Errors error) {
        ShareSubscriptionState subscriptions = new ShareSubscriptionState(new LogContext());
        consumer = newConsumer(subscriptions);

        // Complete the acknowledge on close event successfully
        completeShareAcknowledgeOnCloseApplicationEventSuccessfully();
        
        // Complete the unsubscribe event successfully
        completeShareUnsubscribeApplicationEventSuccessfully(subscriptions);

        // Mock the applicationEventHandler to add errors to the queue after unsubscribe
        doAnswer(invocation -> {
            // Add errors to the queue after unsubscribe event is processed
            backgroundEventQueue.add(new ErrorEvent(error.exception()));
            return null;
        }).when(applicationEventHandler).add(any(StopFindCoordinatorOnCloseEvent.class));

        // Close should complete successfully despite the errors in the background queue
        assertDoesNotThrow(() -> consumer.close());

        // Verify that the background queue was processed
        assertTrue(backgroundEventQueue.isEmpty(), "Background queue should be empty after close");
    }

    @Test
    public void testClientInstanceId() {
        final Properties props = requiredConsumerPropertiesAndGroupId("group-id");

        ClientTelemetryReporter clientTelemetryReporter = mock(ClientTelemetryReporter.class);
        clientTelemetryReporter.configure(any());

        try (MockedStatic<CommonClientConfigs> mockedCommonClientConfigs = mockStatic(CommonClientConfigs.class, new CallsRealMethods())) {
            mockedCommonClientConfigs.when(() -> CommonClientConfigs.telemetryReporter(anyString(), any(), any())).thenReturn(Optional.of(clientTelemetryReporter));

            Uuid expectedUuid = Uuid.randomUuid();
            when(clientTelemetryReporter.clientInstanceId()).thenReturn(expectedUuid);

            consumer = newConsumer(props);
            assertEquals(expectedUuid, consumer.clientInstanceId());
        }
    }

    @Test
    @SuppressWarnings("removal")
    public void testClientInstanceIdDeprecated() {
        final Properties props = requiredConsumerPropertiesAndGroupId("group-id");

        ClientTelemetryReporter clientTelemetryReporter = mock(ClientTelemetryReporter.class);
        clientTelemetryReporter.configure(any());

        try (MockedStatic<CommonClientConfigs> mockedCommonClientConfigs = mockStatic(CommonClientConfigs.class, new CallsRealMethods())) {
            mockedCommonClientConfigs.when(() -> CommonClientConfigs.telemetryReporter(anyString(), any(), any())).thenReturn(Optional.of(clientTelemetryReporter));

            Uuid expectedUuid = Uuid.randomUuid();
            when(clientTelemetryReporter.clientInstanceId()).thenReturn(expectedUuid);

            consumer = newConsumer(props);
            assertEquals(expectedUuid, consumer.clientInstanceId(Duration.ofMillis(0)));
        }
    }

    @Test
    @SuppressWarnings("removal")
    public void testClientInstanceIdInvalidTimeout() {
        consumer = newConsumer();

        Exception exception = assertThrows(IllegalArgumentException.class, () -> consumer.clientInstanceId(Duration.ofMillis(-1)));
        assertEquals("The timeout cannot be negative.", exception.getMessage());
    }

    @Test
    @SuppressWarnings("removal")
    public void testClientInstanceIdTelemetryDisabled() {
        final Properties props = requiredConsumerPropertiesAndGroupId("group-id");
        props.put(ConsumerConfig.ENABLE_METRICS_PUSH_CONFIG, "false");
        consumer = newConsumer(props);

        String expectedMessage = "Telemetry is not enabled. Set config `" + ConsumerConfig.ENABLE_METRICS_PUSH_CONFIG + "` to `true`.";
        Exception exception = assertThrows(IllegalStateException.class, () -> consumer.clientInstanceId());
        assertEquals(expectedMessage, exception.getMessage());
        exception = assertThrows(IllegalStateException.class, () -> consumer.clientInstanceId(Duration.ofMillis(0)));
        assertEquals(expectedMessage, exception.getMessage());
    }

    private Properties requiredConsumerPropertiesAndGroupId(final String groupId) {
        final Properties props = requiredConsumerProperties();
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        return props;
    }

    private Properties requiredConsumerProperties() {
        final Properties props = new Properties();
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9091");
        return props;
    }

    /**
     * Tests {@link ShareConsumerImpl#processBackgroundEvents(Future, Timer, Predicate) processBackgroundEvents}
     * handles the case where the {@link Future} takes a bit of time to complete, but does within the timeout.
     */
    @Test
    public void testProcessBackgroundEventsWithInitialDelay() throws Exception {
        consumer = newConsumer();
        Time time = new MockTime();
        Timer timer = time.timer(1000);
        CompletableFuture<?> future = mock(CompletableFuture.class);
        CountDownLatch latch = new CountDownLatch(3);

        // Mock our call to Future.get(timeout) so that it mimics a delay of 200 milliseconds. Keep in mind that
        // the incremental timeout inside processBackgroundEvents is 100 milliseconds for each pass. Our first two passes
        // will exceed the incremental timeout, but the third will return.
        doAnswer(invocation -> {
            latch.countDown();

            if (latch.getCount() > 0) {
                long timeout = invocation.getArgument(0, Long.class);
                timer.sleep(timeout);
                throw new java.util.concurrent.TimeoutException("Intentional timeout");
            }

            future.complete(null);
            return null;
        }).when(future).get(any(Long.class), any(TimeUnit.class));

        consumer.processBackgroundEvents(future, timer, e -> false);

        // 800 is the 1000 ms timeout (above) minus the 200 ms delay for the two incremental timeouts/retries.
        assertEquals(800, timer.remainingMs());
    }

    /**
     * Tests {@link ShareConsumerImpl#processBackgroundEvents(Future, Timer, Predicate) processBackgroundEvents}
     * handles the case where the {@link Future} is already complete when invoked, so it doesn't have to wait.
     */
    @Test
    public void testProcessBackgroundEventsWithoutDelay() {
        consumer = newConsumer();
        Time time = new MockTime();
        Timer timer = time.timer(1000);

        // Create a future that is already completed.
        CompletableFuture<?> future = CompletableFuture.completedFuture(null);

        consumer.processBackgroundEvents(future, timer, e -> false);

        // Because we didn't need to perform a timed get, we should still have every last millisecond
        // of our initial timeout.
        assertEquals(1000, timer.remainingMs());
    }

    @Test
    public void testRecordBackgroundEventQueueSize() {
        consumer = newConsumer();
        Metrics metrics = consumer.metricsRegistry();
        AsyncConsumerMetrics asyncConsumerMetrics = consumer.asyncConsumerMetrics();

        ErrorEvent event = new ErrorEvent(new InvalidRecordStateException("The record is in the wrong state"));
        backgroundEventQueue.add(event);
        asyncConsumerMetrics.recordBackgroundEventQueueSize(1);

        assertEquals(1, (double) metrics.metric(metrics.metricName("background-event-queue-size", CONSUMER_SHARE_METRIC_GROUP)).metricValue());

        assertThrows(InvalidRecordStateException.class, () -> consumer.processBackgroundEvents());
        assertEquals(0, (double) metrics.metric(metrics.metricName("background-event-queue-size", CONSUMER_SHARE_METRIC_GROUP)).metricValue());
    }

    /**
     * Tests {@link ShareConsumerImpl#processBackgroundEvents(Future, Timer, Predicate) processBackgroundEvents}
     * handles the case where the {@link Future} does not complete within the timeout.
     */
    @Test
    public void testProcessBackgroundEventsTimesOut() throws Exception {
        consumer = newConsumer();
        Time time = new MockTime();
        Timer timer = time.timer(1000);
        CompletableFuture<?> future = mock(CompletableFuture.class);

        doAnswer(invocation -> {
            long timeout = invocation.getArgument(0, Long.class);
            timer.sleep(timeout);
            throw new java.util.concurrent.TimeoutException("Intentional timeout");
        }).when(future).get(any(Long.class), any(TimeUnit.class));

        assertThrows(TimeoutException.class, () -> consumer.processBackgroundEvents(future, timer, e -> false));

        // Because we forced our mocked future to continuously time out, we should have no time remaining.
        assertEquals(0, timer.remainingMs());
    }

    @Test
    public void testMetricsRemovedOnClose() {
        consumer = newConsumer();
        assertMetricsMap(true);
        consumer.close(Duration.ZERO);
        assertMetricsMap(false);
    }

    private void assertMetricsMap(boolean metricsShouldBePresent) {
        // Copy the map because we're going to modify it.
        Map<MetricName, ? extends Metric> metrics = new HashMap<>(consumer.metrics());

        // There's a meta-metric named "count" that is automatically added to the metrics map.
        Optional<MetricName> countMetricNameOpt = metrics.keySet().stream()
            .filter(metricName -> metricName.name().equals("count") && metricName.group().equals("kafka-metrics-count"))
            .findAny();

        // Make sure the meta-metric is present and has an entry.
        assertTrue(
            countMetricNameOpt.isPresent(),
            "The \"count\" meta-metric was unexpectedly missing from the Consumer metrics"
        );
        MetricName countMetricName = countMetricNameOpt.get();
        assertNotNull(
            metrics.remove(countMetricName),
            "The \"count\" meta-metric key was removed from the Consumer metrics map, but it unexpectedly had no entry"
        );

        if (metricsShouldBePresent) {
            assertFalse(
                metrics.isEmpty(),
                "The consumer should have created metrics, but they are unexpectedly empty"
            );
        } else {
            List<String> expected = List.of();
            List<String> actual = metrics.keySet().stream()
                .map(metricName -> metricName.group() + ":" + metricName.name())
                .sorted()
                .collect(Collectors.toList());
            assertEquals(
                expected,
                actual,
                "The consumer should have removed its metrics on close(), but there are metrics remaining"
            );
        }
    }

    /**
     * This test ensures that the {@link ShareConsumer} implementation fails on creation when the underlying
     * {@link NetworkClient} fails creation.
     * <p>
     * The logic to check for this case is admittedly a bit awkward because the constructor can fail for all
     * manner of reasons. So a failure case is created by specifying an invalid
     * {@link javax.security.auth.spi.LoginModule} class name, which in turn causes the {@link NetworkClient}
     * to fail.
     */
    @Test
    public void testConstructorFailsOnNetworkClientConstructorFailure() {
        Map<String, Object> configs = Map.of(
            ConsumerConfig.GROUP_ID_CONFIG, "invalid-login-test-group",
            ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName(),
            ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName(),
            CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, "localhost:9999",
            CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, SecurityProtocol.SASL_PLAINTEXT.name,
            SaslConfigs.SASL_MECHANISM, "PLAIN",
            SaslConfigs.SASL_JAAS_CONFIG, "org.example.InvalidLoginModule required ;"
        );

        KafkaException e = assertThrows(KafkaException.class, () -> {
            try (ShareConsumer<String, String> ignored = new KafkaShareConsumer<>(configs)) {
                fail("Should not be able to create the consumer");
            }
        });

        assertEquals("Failed to construct Kafka share consumer", e.getMessage());

        // The root cause is multiple exceptions deep. This code is more concise and should hopefully be trivial
        // to update should the underlying implementation change.
        Throwable cause = e.getCause();
        assertNotNull(cause);
        assertInstanceOf(KafkaException.class, cause);
        assertEquals("Failed to create new NetworkClient", cause.getMessage());

        cause = cause.getCause();
        assertNotNull(cause);
        assertInstanceOf(KafkaException.class, cause);
        assertEquals(LoginException.class.getName() + ": No LoginModule found for org.example.InvalidLoginModule", cause.getMessage());

        cause = cause.getCause();
        assertNotNull(cause);
        assertInstanceOf(LoginException.class, cause);
        assertEquals("No LoginModule found for org.example.InvalidLoginModule", cause.getMessage());
    }

    private void completeShareSubscriptionChangeApplicationEventSuccessfully(ShareSubscriptionState subscriptions, List<String> topics) {
        doAnswer(invocation -> {
            ShareSubscriptionChangeEvent event = invocation.getArgument(0);
            subscriptions.subscribe(new HashSet<>(topics));
            event.future().complete(null);
            return null;
        }).when(applicationEventHandler).addAndGet(ArgumentMatchers.isA(ShareSubscriptionChangeEvent.class));
    }

    private void completeShareUnsubscribeApplicationEventSuccessfully(ShareSubscriptionState subscriptions) {
        doAnswer(invocation -> {
            ShareUnsubscribeEvent event = invocation.getArgument(0);
            subscriptions.unsubscribe();
            event.future().complete(null);
            return null;
        }).when(applicationEventHandler).add(ArgumentMatchers.isA(ShareUnsubscribeEvent.class));
    }

    private void completeShareAcknowledgeOnCloseApplicationEventSuccessfully() {
        doAnswer(invocation -> {
            ShareAcknowledgeOnCloseEvent event = invocation.getArgument(0);
            event.future().complete(null);
            return null;
        }).when(applicationEventHandler).addAndGet(ArgumentMatchers.isA(ShareAcknowledgeOnCloseEvent.class));
    }
}
