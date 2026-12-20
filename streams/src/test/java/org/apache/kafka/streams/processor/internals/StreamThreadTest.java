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

import org.apache.kafka.clients.admin.MockAdminClient;
import org.apache.kafka.clients.consumer.CloseOptions.GroupMembershipOperation;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerGroupMetadata;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.InvalidOffsetException;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.consumer.RebalanceConsumer;
import org.apache.kafka.clients.consumer.RebalanceListener;
import org.apache.kafka.clients.consumer.internals.AsyncKafkaConsumer;
import org.apache.kafka.clients.consumer.internals.AutoOffsetResetStrategy;
import org.apache.kafka.clients.consumer.internals.StreamsRebalanceData;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.common.Cluster;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.Metric;
import org.apache.kafka.common.MetricName;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.errors.InterruptException;
import org.apache.kafka.common.errors.InvalidPidMappingException;
import org.apache.kafka.common.errors.ProducerFencedException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.internals.KafkaFutureImpl;
import org.apache.kafka.common.message.StreamsGroupHeartbeatResponseData;
import org.apache.kafka.common.metrics.JmxReporter;
import org.apache.kafka.common.metrics.KafkaMetric;
import org.apache.kafka.common.metrics.KafkaMetricsContext;
import org.apache.kafka.common.metrics.Measurable;
import org.apache.kafka.common.metrics.Metrics;
import org.apache.kafka.common.metrics.MetricsContext;
import org.apache.kafka.common.metrics.MetricsReporter;
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.common.requests.StreamsGroupHeartbeatResponse;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.LogCaptureAppender;
import org.apache.kafka.common.utils.MockTime;
import org.apache.kafka.common.utils.Time;
import org.apache.kafka.common.utils.internals.LogContext;
import org.apache.kafka.streams.CloseOptions;
import org.apache.kafka.streams.GroupProtocol;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.StreamsConfig.InternalConfig;
import org.apache.kafka.streams.TaskMetadata;
import org.apache.kafka.streams.ThreadMetadata;
import org.apache.kafka.streams.errors.LogAndContinueExceptionHandler;
import org.apache.kafka.streams.errors.MissingSourceTopicException;
import org.apache.kafka.streams.errors.StreamsException;
import org.apache.kafka.streams.errors.TaskCorruptedException;
import org.apache.kafka.streams.errors.TaskMigratedException;
import org.apache.kafka.streams.errors.TopologyException;
import org.apache.kafka.streams.internals.metrics.StreamsThreadMetricsDelegatingReporter;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.internals.ConsumedInternal;
import org.apache.kafka.streams.kstream.internals.InternalStreamsBuilder;
import org.apache.kafka.streams.processor.LogAndSkipOnInvalidTimestamp;
import org.apache.kafka.streams.processor.PunctuationType;
import org.apache.kafka.streams.processor.Punctuator;
import org.apache.kafka.streams.processor.TaskId;
import org.apache.kafka.streams.processor.api.ContextualProcessor;
import org.apache.kafka.streams.processor.api.Processor;
import org.apache.kafka.streams.processor.api.ProcessorContext;
import org.apache.kafka.streams.processor.api.ProcessorSupplier;
import org.apache.kafka.streams.processor.api.Record;
import org.apache.kafka.streams.processor.internals.StreamThread.State;
import org.apache.kafka.streams.processor.internals.assignment.ReferenceContainer;
import org.apache.kafka.streams.processor.internals.metrics.StreamsMetricsImpl;
import org.apache.kafka.streams.processor.internals.tasks.DefaultTaskManager;
import org.apache.kafka.streams.state.HostInfo;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.streams.state.StoreBuilder;
import org.apache.kafka.streams.state.Stores;
import org.apache.kafka.test.MockApiProcessor;
import org.apache.kafka.test.MockClientSupplier;
import org.apache.kafka.test.MockKeyValueStoreBuilder;
import org.apache.kafka.test.MockStandbyUpdateListener;
import org.apache.kafka.test.MockStateRestoreListener;
import org.apache.kafka.test.MockTimestampExtractor;
import org.apache.kafka.test.StreamsTestUtils;
import org.apache.kafka.test.TestCondition;
import org.apache.kafka.test.TestUtils;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.AdditionalAnswers;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.mockito.Mock;
import org.mockito.MockedConstruction;
import org.mockito.Mockito;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import static java.util.Collections.emptyMap;
import static java.util.Collections.emptySet;
import static java.util.Collections.singleton;
import static java.util.Collections.singletonMap;
import static org.apache.kafka.common.utils.Utils.mkEntry;
import static org.apache.kafka.common.utils.Utils.mkMap;
import static org.apache.kafka.common.utils.Utils.mkProperties;
import static org.apache.kafka.streams.processor.internals.ClientUtils.adminClientId;
import static org.apache.kafka.test.StreamsTestUtils.TaskBuilder.statelessTask;
import static org.apache.kafka.test.TestUtils.DEFAULT_MAX_WAIT_MS;
import static org.apache.kafka.test.TestUtils.waitForCondition;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.atMostOnce;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.STRICT_STUBS)
public class StreamThreadTest {

    private static final String APPLICATION_ID = "stream-thread-test";
    private static final UUID PROCESS_ID = UUID.fromString("87bf53a8-54f2-485f-a4b6-acdbec0a8b3d");
    private static final String CLIENT_ID = APPLICATION_ID + "-" + PROCESS_ID;
    public static final String STREAM_THREAD_TEST_COUNT_ONE_CHANGELOG = "stream-thread-test-count-one-changelog";

    private final int threadIdx = 1;
    private final Metrics metrics = new Metrics();
    private final MockTime mockTime = new MockTime();
    private final String stateDir = TestUtils.tempDirectory().getPath();
    private final MockClientSupplier clientSupplier = new MockClientSupplier();
    private final ConsumedInternal<Object, Object> consumed = new ConsumedInternal<>(Consumed.with(null, null));
    private final ChangelogReader changelogReader = new MockChangelogReader();
    private StateDirectory stateDirectory = null;
    private final InternalTopologyBuilder internalTopologyBuilder = new InternalTopologyBuilder();
    private final InternalStreamsBuilder internalStreamsBuilder = new InternalStreamsBuilder(internalTopologyBuilder, false);

    private StreamThread thread = null;

    @SuppressWarnings("unchecked")
    private final Consumer<byte[], byte[]> mainConsumer = (Consumer<byte[], byte[]>) Mockito.mock(Consumer.class);

    @Mock
    private Consumer<byte[], byte[]> consumer;

    @Mock
    private RebalanceConsumer rebalanceConsumer;

    private static final java.util.function.Consumer<Throwable> HANDLER = e -> {
        if (e instanceof RuntimeException) {
            throw (RuntimeException) e;
        } else if (e instanceof Error) {
            throw (Error) e;
        } else {
            throw new RuntimeException("Unexpected checked exception caught in the uncaught exception handler", e);
        }
    };

    @BeforeEach
    public void setUp() {
        Thread.currentThread().setName(CLIENT_ID + "-StreamThread-" + threadIdx);
        internalTopologyBuilder.setApplicationId(APPLICATION_ID);
    }

    @AfterEach
    public void tearDown() {
        if (thread != null) {
            // KAFKA-17122 manually stop taskManager if `thread` is not in CREATED state.
            if (thread.state() != State.CREATED) {
                thread.taskManager().shutdown(false);
            }
            thread.shutdown(CloseOptions.GroupMembershipOperation.LEAVE_GROUP);
            thread = null;
        }
        final Set<Thread> t = Collections.unmodifiableSet(Thread.getAllStackTraces().keySet());
        assertTrue(t.stream().noneMatch(thread -> thread.getName().contains("TaskExecutor")));
        assertTrue(t.stream().noneMatch(thread -> thread.getName().contains("StateUpdater")));
        verifyNoInteractions(rebalanceConsumer);
        stateDirectory = null;
    }

    private final String topic1 = "topic1";
    private final String topic2 = "topic2";

    private final TopicPartition t1p1 = new TopicPartition(topic1, 1);
    private final TopicPartition t1p2 = new TopicPartition(topic1, 2);
    private final TopicPartition t2p1 = new TopicPartition(topic2, 1);

    // task0 is unused
    private final TaskId task1 = new TaskId(0, 1);
    private final TaskId task2 = new TaskId(0, 2);

    @SuppressWarnings("deprecation")
    private Properties configProps(final boolean enableEoS, final boolean processingThreadsEnabled) {
        return mkProperties(mkMap(
            mkEntry(StreamsConfig.APPLICATION_ID_CONFIG, APPLICATION_ID),
            mkEntry(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:2171"),
            mkEntry(StreamsConfig.BUFFERED_RECORDS_PER_PARTITION_CONFIG, "3"),
            mkEntry(StreamsConfig.DEFAULT_TIMESTAMP_EXTRACTOR_CLASS_CONFIG, MockTimestampExtractor.class.getName()),
            mkEntry(StreamsConfig.STATE_DIR_CONFIG, TestUtils.tempDirectory().getAbsolutePath()),
            mkEntry(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, enableEoS ? StreamsConfig.EXACTLY_ONCE_V2 : StreamsConfig.AT_LEAST_ONCE),
            mkEntry(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.ByteArraySerde.class.getName()),
            mkEntry(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.ByteArraySerde.class.getName()),
            mkEntry(InternalConfig.PROCESSING_THREADS_ENABLED, Boolean.toString(processingThreadsEnabled)),
            mkEntry(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, "1")
        ));
    }

    private Cluster createCluster() {
        final Node node = new Node(-1, "localhost", 8121);
        return new Cluster(
            "mockClusterId",
            Collections.singletonList(node),
            Collections.emptySet(),
            Collections.emptySet(),
            Collections.emptySet(),
            node
        );
    }

    private StreamThread createStreamThread(@SuppressWarnings("SameParameterValue") final String clientId, final boolean processingThreadsEnabled) {
        return createStreamThread(clientId, mockTime, processingThreadsEnabled);
    }

    private StreamThread createStreamThread(@SuppressWarnings("SameParameterValue") final String clientId,
                                            final Time time, final boolean processingThreadsEnabled) {
        final StreamsConfig config = new StreamsConfig(configProps(false, processingThreadsEnabled));
        return createStreamThread(clientId, config, time);
    }

    private StreamThread createStreamThread(@SuppressWarnings("SameParameterValue") final String clientId,
                                            final StreamsConfig config) {
        return createStreamThread(clientId, config, mockTime);
    }

    private StreamThread createStreamThread(@SuppressWarnings("SameParameterValue") final String clientId,
                                            final StreamsConfig config,
                                            final Time time) {
        if (!StreamsConfig.AT_LEAST_ONCE.equals(config.getString(StreamsConfig.PROCESSING_GUARANTEE_CONFIG))) {
            clientSupplier.setApplicationIdForProducer(APPLICATION_ID);
        }

        clientSupplier.setCluster(createCluster());

        final StreamsMetricsImpl streamsMetrics = new StreamsMetricsImpl(
            metrics,
            APPLICATION_ID,
            time
        );

        final TopologyMetadata topologyMetadata = new TopologyMetadata(internalTopologyBuilder, config);
        topologyMetadata.buildAndRewriteTopology();

        stateDirectory = new StateDirectory(config, mockTime, true);
        final StreamsMetadataState streamsMetadataState = new StreamsMetadataState(
            new TopologyMetadata(internalTopologyBuilder, config),
            StreamsMetadataState.UNKNOWN_HOST,
            new LogContext(String.format("stream-client [%s] ", CLIENT_ID))
        );
        return StreamThread.create(
            topologyMetadata,
            config,
            clientSupplier,
            clientSupplier.getAdmin(config.getAdminConfigs(clientId)),
            PROCESS_ID,
            clientId,
            streamsMetrics,
            time,
            streamsMetadataState,
            0,
            -1L,
            Long.MAX_VALUE,
            stateDirectory,
            new MockStateRestoreListener(),
            new MockStandbyUpdateListener(),
            threadIdx,
            null,
            HANDLER
        );
    }

    private static class StateListenerStub implements StreamThread.StateListener {
        int numChanges = 0;
        ThreadStateTransitionValidator oldState = null;
        ThreadStateTransitionValidator newState = null;

        @Override
        public void onChange(final Thread thread,
                             final ThreadStateTransitionValidator newState,
                             final ThreadStateTransitionValidator oldState) {
            ++numChanges;
            if (this.newState != null) {
                if (!this.newState.equals(oldState)) {
                    throw new RuntimeException("State mismatch " + oldState + " different from " + this.newState);
                }
            }
            this.oldState = oldState;
            this.newState = newState;
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void shouldChangeStateInRebalanceListener(final boolean processingThreadsEnabled) {
        thread = createStreamThread(CLIENT_ID, processingThreadsEnabled);

        final StateListenerStub stateListener = new StateListenerStub();
        thread.setStateListener(stateListener);
        assertEquals(StreamThread.State.CREATED, thread.state());

        final RebalanceListener rebalanceListener = thread.rebalanceListener();

        final List<TopicPartition> revokedPartitions;
        final List<TopicPartition> assignedPartitions;

        // revoke nothing
        thread.setState(StreamThread.State.STARTING);
        revokedPartitions = Collections.emptyList();
        rebalanceListener.onPartitionsRevoked(revokedPartitions, rebalanceConsumer);

        assertEquals(StreamThread.State.PARTITIONS_REVOKED, thread.state());

        // assign single partition
        assignedPartitions = Collections.singletonList(t1p1);

        final MockConsumer<byte[], byte[]> mockConsumer = (MockConsumer<byte[], byte[]>) thread.mainConsumer();
        mockConsumer.assign(assignedPartitions);
        mockConsumer.updateBeginningOffsets(Collections.singletonMap(t1p1, 0L));
        rebalanceListener.onPartitionsAssigned(assignedPartitions, rebalanceConsumer);
        runOnce(processingThreadsEnabled);
        assertEquals(StreamThread.State.RUNNING, thread.state());
        assertEquals(4, stateListener.numChanges);
        assertEquals(StreamThread.State.PARTITIONS_ASSIGNED, stateListener.oldState);

        thread.shutdown(CloseOptions.GroupMembershipOperation.LEAVE_GROUP);
        assertSame(StreamThread.State.PENDING_SHUTDOWN, thread.state());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void shouldChangeStateAtStartClose(final boolean processingThreadsEnabled) throws Exception {
        thread = createStreamThread(CLIENT_ID, new MockTime(1), processingThreadsEnabled);

        final StateListenerStub stateListener = new StateListenerStub();
        thread.setStateListener(stateListener);

        thread.start();
        TestUtils.waitForCondition(
            () -> thread.state() == StreamThread.State.STARTING,
            10 * 1000,
            "Thread never started.");

        thread.shutdown(CloseOptions.GroupMembershipOperation.LEAVE_GROUP);
        TestUtils.waitForCondition(
            () -> thread.state() == StreamThread.State.DEAD,
            10 * 1000,
            "Thread never shut down.");

        thread.shutdown(CloseOptions.GroupMembershipOperation.LEAVE_GROUP);
        assertEquals(StreamThread.State.DEAD, thread.state());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void shouldCreateMetricsAtStartup(final boolean processingThreadsEnabled) {
        thread = createStreamThread(CLIENT_ID, new MockTime(1), processingThreadsEnabled);
        final String defaultGroupName = "stream-thread-metrics";
        final Map<String, String> defaultTags = Collections.singletonMap(
            "thread-id",
            thread.getName()
        );
        final String descriptionIsNotVerified = "";

        assertNotNull(metrics.metrics().get(metrics.metricName(
            "commit-latency-avg", defaultGroupName, descriptionIsNotVerified, defaultTags)));
        assertNotNull(metrics.metrics().get(metrics.metricName(
            "commit-latency-max", defaultGroupName, descriptionIsNotVerified, defaultTags)));
        assertNotNull(metrics.metrics().get(metrics.metricName(
            "commit-rate", defaultGroupName, descriptionIsNotVerified, defaultTags)));
        assertNotNull(metrics.metrics().get(metrics.metricName(
            "commit-total", defaultGroupName, descriptionIsNotVerified, defaultTags)));
        assertNotNull(metrics.metrics().get(metrics.metricName(
            "commit-ratio", defaultGroupName, descriptionIsNotVerified, defaultTags)));
        assertNotNull(metrics.metrics().get(metrics.metricName(
            "poll-latency-avg", defaultGroupName, descriptionIsNotVerified, defaultTags)));
        assertNotNull(metrics.metrics().get(metrics.metricName(
            "poll-latency-max", defaultGroupName, descriptionIsNotVerified, defaultTags)));
        assertNotNull(metrics.metrics().get(metrics.metricName(
            "poll-rate", defaultGroupName, descriptionIsNotVerified, defaultTags)));
        assertNotNull(metrics.metrics().get(metrics.metricName(
            "poll-total", defaultGroupName, descriptionIsNotVerified, defaultTags)));
        assertNotNull(metrics.metrics().get(metrics.metricName(
            "poll-ratio", defaultGroupName, descriptionIsNotVerified, defaultTags)));
        assertNotNull(metrics.metrics().get(metrics.metricName(
            "poll-records-avg", defaultGroupName, descriptionIsNotVerified, defaultTags)));
        assertNotNull(metrics.metrics().get(metrics.metricName(
            "poll-records-max", defaultGroupName, descriptionIsNotVerified, defaultTags)));
        assertNotNull(metrics.metrics().get(metrics.metricName(
            "process-latency-avg", defaultGroupName, descriptionIsNotVerified, defaultTags)));
        assertNotNull(metrics.metrics().get(metrics.metricName(
            "process-latency-max", defaultGroupName, descriptionIsNotVerified, defaultTags)));
        assertNotNull(metrics.metrics().get(metrics.metricName(
            "process-rate", defaultGroupName, descriptionIsNotVerified, defaultTags)));
        assertNotNull(metrics.metrics().get(metrics.metricName(
            "process-total", defaultGroupName, descriptionIsNotVerified, defaultTags)));
        assertNotNull(metrics.metrics().get(metrics.metricName(
            "process-ratio", defaultGroupName, descriptionIsNotVerified, defaultTags)));
        assertNotNull(metrics.metrics().get(metrics.metricName(
            "process-records-avg", defaultGroupName, descriptionIsNotVerified, defaultTags)));
        assertNotNull(metrics.metrics().get(metrics.metricName(
            "process-records-max", defaultGroupName, descriptionIsNotVerified, defaultTags)));
        assertNotNull(metrics.metrics().get(metrics.metricName(
            "punctuate-latency-avg", defaultGroupName, descriptionIsNotVerified, defaultTags)));
        assertNotNull(metrics.metrics().get(metrics.metricName(
            "punctuate-latency-max", defaultGroupName, descriptionIsNotVerified, defaultTags)));
        assertNotNull(metrics.metrics().get(metrics.metricName(
            "punctuate-rate", defaultGroupName, descriptionIsNotVerified, defaultTags)));
        assertNotNull(metrics.metrics().get(metrics.metricName(
            "punctuate-total", defaultGroupName, descriptionIsNotVerified, defaultTags)));
        assertNotNull(metrics.metrics().get(metrics.metricName(
            "punctuate-ratio", defaultGroupName, descriptionIsNotVerified, defaultTags)));
        assertNotNull(metrics.metrics().get(metrics.metricName(
            "task-created-rate", defaultGroupName, descriptionIsNotVerified, defaultTags)));
        assertNotNull(metrics.metrics().get(metrics.metricName(
            "task-created-total", defaultGroupName, descriptionIsNotVerified, defaultTags)));
        assertNotNull(metrics.metrics().get(metrics.metricName(
            "task-closed-rate", defaultGroupName, descriptionIsNotVerified, defaultTags)));
        assertNotNull(metrics.metrics().get(metrics.metricName(
            "task-closed-total", defaultGroupName, descriptionIsNotVerified, defaultTags)));

        assertNull(metrics.metrics().get(metrics.metricName(
            "skipped-records-rate", defaultGroupName, descriptionIsNotVerified, defaultTags)));
        assertNull(metrics.metrics().get(metrics.metricName(
            "skipped-records-total", defaultGroupName, descriptionIsNotVerified, defaultTags)));

        final String taskGroupName = "stream-task-metrics";
        final Map<String, String> taskTags =
            mkMap(mkEntry("task-id", "all"), mkEntry("thread-id", thread.getName()));
        assertNull(metrics.metrics().get(metrics.metricName(
            "commit-latency-avg", taskGroupName, descriptionIsNotVerified, taskTags)));
        assertNull(metrics.metrics().get(metrics.metricName(
            "commit-latency-max", taskGroupName, descriptionIsNotVerified, taskTags)));
        assertNull(metrics.metrics().get(metrics.metricName(
            "commit-rate", taskGroupName, descriptionIsNotVerified, taskTags)));

        final JmxReporter reporter = new JmxReporter();
        final MetricsContext metricsContext = new KafkaMetricsContext("kafka.streams");
        reporter.contextChange(metricsContext);

        metrics.addReporter(reporter);
        assertEquals(CLIENT_ID + "-StreamThread-1", thread.getName());
        assertTrue(reporter.containsMbean(String.format("kafka.streams:type=%s,%s=%s",
                                                        defaultGroupName,
                                                        "thread-id",
                                                        thread.getName())
        ));
        assertFalse(reporter.containsMbean(String.format(
            "kafka.streams:type=stream-task-metrics,%s=%s,task-id=all",
            "thread-id",
            thread.getName())));
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void shouldNotCommitBeforeTheCommitInterval(final boolean processingThreadsEnabled) {
        final long commitInterval = 1000L;
        final Properties props = configProps(false, processingThreadsEnabled);
        props.setProperty(StreamsConfig.STATE_DIR_CONFIG, stateDir);
        props.setProperty(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, Long.toString(commitInterval));

        final StreamsConfig config = new StreamsConfig(props);
        final ConsumerGroupMetadata consumerGroupMetadata = mock(ConsumerGroupMetadata.class);
        when(consumer.groupMetadata()).thenReturn(consumerGroupMetadata);
        when(consumerGroupMetadata.groupInstanceId()).thenReturn(Optional.empty());
        final Task runningTask = mock(Task.class);
        final TaskManager taskManager = mockTaskManagerCommit(runningTask, 1);

        final TopologyMetadata topologyMetadata = new TopologyMetadata(internalTopologyBuilder, config);
        topologyMetadata.buildAndRewriteTopology();
        thread = buildStreamThread(consumer, taskManager, config, topologyMetadata);
        thread.setNow(mockTime.milliseconds());
        thread.maybeCommit();
        mockTime.sleep(commitInterval - 10L);
        thread.setNow(mockTime.milliseconds());
        thread.maybeCommit();

        verify(taskManager).commit(Set.of(runningTask));
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void shouldNotPurgeBeforeThePurgeInterval(final boolean processingThreadsEnabled) {
        final long commitInterval = 1000L;
        final long purgeInterval = 2000L;
        final Properties props = configProps(false, processingThreadsEnabled);
        props.setProperty(StreamsConfig.STATE_DIR_CONFIG, stateDir);
        props.setProperty(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, Long.toString(commitInterval));
        props.setProperty(StreamsConfig.REPARTITION_PURGE_INTERVAL_MS_CONFIG, Long.toString(purgeInterval));

        final StreamsConfig config = new StreamsConfig(props);
        final ConsumerGroupMetadata consumerGroupMetadata = mock(ConsumerGroupMetadata.class);
        when(consumer.groupMetadata()).thenReturn(consumerGroupMetadata);
        when(consumerGroupMetadata.groupInstanceId()).thenReturn(Optional.empty());
        final TaskManager taskManager = mockTaskManagerPurge();

        final TopologyMetadata topologyMetadata = new TopologyMetadata(internalTopologyBuilder, config);
        topologyMetadata.buildAndRewriteTopology();
        thread = buildStreamThread(consumer, taskManager, config, topologyMetadata);
        thread.setNow(mockTime.milliseconds());
        thread.maybeCommit();
        mockTime.sleep(purgeInterval - 10L);
        thread.setNow(mockTime.milliseconds());
        thread.maybeCommit();

        verify(taskManager).maybePurgeCommittedRecords();
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void shouldAlsoPurgeWhenNothingGetsCommitted(final boolean processingThreadsEnabled) {
        final long purgeInterval = 1000L;
        final Properties props = configProps(false, processingThreadsEnabled);
        props.setProperty(StreamsConfig.STATE_DIR_CONFIG, stateDir);
        props.setProperty(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, Long.toString(purgeInterval));
        props.setProperty(StreamsConfig.REPARTITION_PURGE_INTERVAL_MS_CONFIG, Long.toString(purgeInterval));

        final StreamsConfig config = new StreamsConfig(props);
        @SuppressWarnings("unchecked")
        final Consumer<byte[], byte[]> consumer = mock(Consumer.class);
        final ConsumerGroupMetadata consumerGroupMetadata = mock(ConsumerGroupMetadata.class);
        when(consumer.groupMetadata()).thenReturn(consumerGroupMetadata);
        when(consumerGroupMetadata.groupInstanceId()).thenReturn(Optional.empty());
        final TaskId taskId = new TaskId(0, 0);
        final Task runningTask = statelessTask(taskId)
            .inState(Task.State.RUNNING).build();
        final TaskManager taskManager = mockTaskManager();
        when(taskManager.allRunningTasks()).thenReturn(Collections.singletonMap(taskId, runningTask));
        when(taskManager.commit(Collections.singleton(runningTask))).thenReturn(0);

        final TopologyMetadata topologyMetadata = new TopologyMetadata(internalTopologyBuilder, config);
        topologyMetadata.buildAndRewriteTopology();
        thread = buildStreamThread(consumer, taskManager, config, topologyMetadata);
        thread.setNow(mockTime.milliseconds());
        mockTime.sleep(purgeInterval + 10L);
        thread.maybeCommit();

        verify(taskManager).maybePurgeCommittedRecords();
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void shouldAlsoPurgeBeforeTheCommitInterval(final boolean processingThreadsEnabled) {
        final long purgeInterval = 1000L;
        final long commitInterval = Long.MAX_VALUE;
        final Properties props = configProps(false, processingThreadsEnabled);
        props.setProperty(StreamsConfig.STATE_DIR_CONFIG, stateDir);
        props.setProperty(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, Long.toString(commitInterval));
        props.setProperty(StreamsConfig.REPARTITION_PURGE_INTERVAL_MS_CONFIG, Long.toString(purgeInterval));

        final StreamsConfig config = new StreamsConfig(props);
        @SuppressWarnings("unchecked")
        final Consumer<byte[], byte[]> consumer = mock(Consumer.class);
        final ConsumerGroupMetadata consumerGroupMetadata = mock(ConsumerGroupMetadata.class);
        when(consumer.groupMetadata()).thenReturn(consumerGroupMetadata);
        when(consumerGroupMetadata.groupInstanceId()).thenReturn(Optional.empty());
        final TaskManager taskManager = mockTaskManager();

        final TopologyMetadata topologyMetadata = new TopologyMetadata(internalTopologyBuilder, config);
        topologyMetadata.buildAndRewriteTopology();
        thread = buildStreamThread(consumer, taskManager, config, topologyMetadata);

        thread.setNow(mockTime.milliseconds());
        thread.maybeCommit();

        mockTime.sleep(purgeInterval + 1);

        thread.setNow(mockTime.milliseconds());
        thread.maybeCommit();

        verify(taskManager, times(2)).maybePurgeCommittedRecords();
    }

    @ParameterizedTest
    @CsvSource({"true, true", "true, false", "false, true", "false, false"})
    public void shouldPublishTaskOffsetSumSnapshotOnEveryIteration(final boolean processingThreadsEnabled,
                                                                   final boolean streamsGroupReady) {
        // The group coordinator places tasks based on the offsets reported to it, so they have to be published on every
        // iteration, including the ones that return early because the group is not ready -- which is exactly when a
        // task may still be restoring.
        final StreamsConfig config = new StreamsConfig(configProps(false, processingThreadsEnabled));
        final TaskManager taskManager = mockTaskManager();
        when(mainConsumer.poll(Mockito.any())).thenReturn(ConsumerRecords.empty());
        final ConsumerGroupMetadata consumerGroupMetadata = mock(ConsumerGroupMetadata.class);
        when(mainConsumer.groupMetadata()).thenReturn(consumerGroupMetadata);
        when(consumerGroupMetadata.groupInstanceId()).thenReturn(Optional.empty());

        final StreamsRebalanceData streamsRebalanceData = new StreamsRebalanceData(
            UUID.randomUUID(), Optional.empty(), Optional.empty(), Map.of(), Map.of(), () -> StreamsRebalanceData.TaskOffsetSums.EMPTY);
        final TopologyMetadata topologyMetadata = new TopologyMetadata(internalTopologyBuilder, config);
        topologyMetadata.buildAndRewriteTopology();
        thread = new StreamThread(
            mockTime, config, null,
            mainConsumer, consumer,
            changelogReader, null, taskManager, null,
            new StreamsMetricsImpl(metrics, CLIENT_ID, mockTime),
            topologyMetadata,
            PROCESS_ID, CLIENT_ID, new LogContext(""),
            new AtomicInteger(), new AtomicLong(Long.MAX_VALUE),
            null, HANDLER, null, Long.MAX_VALUE,
            Optional.of(streamsRebalanceData), mock(StreamsMetadataState.class), null, -1L
        ).updateThreadMetadata(adminClientId(CLIENT_ID));
        thread.setState(State.STARTING);
        thread.setState(State.PARTITIONS_ASSIGNED);

        thread.setStreamsGroupReady(streamsGroupReady);
        if (processingThreadsEnabled) {
            thread.runOnceWithProcessingThreads();
        } else {
            thread.runOnceWithoutProcessingThreads();
        }

        verify(taskManager).maybeUpdateTaskOffsetSumSnapshot();
    }

    @Test
    public void shouldNotProcessOrPunctuateWhileUncommittedBytesExceedLimit() {
        final long maxUncommittedBytesPerThread = 1024L;
        final StreamsConfig config = new StreamsConfig(configProps(false, false));
        when(mainConsumer.poll(Mockito.any())).thenReturn(ConsumerRecords.empty());
        final ConsumerGroupMetadata consumerGroupMetadata = mock(ConsumerGroupMetadata.class);
        when(mainConsumer.groupMetadata()).thenReturn(consumerGroupMetadata);
        when(consumerGroupMetadata.groupInstanceId()).thenReturn(Optional.empty());
        final TaskManager taskManager = mockTaskManager();
        when(taskManager.totalUncommittedBytes()).thenReturn(maxUncommittedBytesPerThread + 1);
        // a rebalance is in progress, so the commit is skipped
        when(taskManager.commit(Mockito.any())).thenReturn(-1);

        final TopologyMetadata topologyMetadata = new TopologyMetadata(internalTopologyBuilder, config);
        topologyMetadata.buildAndRewriteTopology();
        thread = buildStreamThread(mainConsumer, taskManager, config, topologyMetadata, maxUncommittedBytesPerThread);
        thread.setState(State.STARTING);
        thread.setState(State.PARTITIONS_ASSIGNED);
        thread.runOnceWithoutProcessingThreads();

        verify(mainConsumer).poll(Mockito.any());
        verify(taskManager).commit(Mockito.any());
        verify(taskManager, never()).process(Mockito.anyInt(), Mockito.any());
        verify(taskManager, never()).punctuate(any());
    }

    @Test
    public void shouldResumeProcessingOnceUncommittedBytesAreCommitted() {
        final long maxUncommittedBytesPerThread = 1024L;
        final StreamsConfig config = new StreamsConfig(configProps(false, false));
        when(mainConsumer.poll(Mockito.any())).thenReturn(ConsumerRecords.empty());
        final ConsumerGroupMetadata consumerGroupMetadata = mock(ConsumerGroupMetadata.class);
        when(mainConsumer.groupMetadata()).thenReturn(consumerGroupMetadata);
        when(consumerGroupMetadata.groupInstanceId()).thenReturn(Optional.empty());
        final AtomicLong uncommittedBytes = new AtomicLong(maxUncommittedBytesPerThread + 1);
        final AtomicBoolean rebalanceInProgress = new AtomicBoolean(true);
        final TaskManager taskManager = mockTaskManager();
        when(taskManager.totalUncommittedBytes()).thenAnswer(invocation -> uncommittedBytes.get());
        when(taskManager.commit(Mockito.any())).thenAnswer(invocation -> {
            if (rebalanceInProgress.get()) {
                return -1;
            }
            uncommittedBytes.set(0L);
            return 1;
        });

        final TopologyMetadata topologyMetadata = new TopologyMetadata(internalTopologyBuilder, config);
        topologyMetadata.buildAndRewriteTopology();
        thread = buildStreamThread(mainConsumer, taskManager, config, topologyMetadata, maxUncommittedBytesPerThread);
        thread.setState(State.STARTING);
        thread.setState(State.PARTITIONS_ASSIGNED);

        thread.runOnceWithoutProcessingThreads();
        verify(taskManager, never()).process(Mockito.anyInt(), Mockito.any());

        // the rebalance completes: processing stays paused until the commit at the end of this iteration succeeds
        rebalanceInProgress.set(false);
        thread.runOnceWithoutProcessingThreads();
        verify(taskManager, never()).process(Mockito.anyInt(), Mockito.any());
        verify(taskManager, never()).punctuate(any());

        thread.runOnceWithoutProcessingThreads();
        verify(taskManager).process(Mockito.anyInt(), Mockito.any());
        verify(taskManager).punctuate(any());
    }

    @Test
    public void shouldPauseProcessingThreadsWhileUncommittedBytesExceedLimit() {
        final long maxUncommittedBytesPerThread = 1024L;
        final StreamsConfig config = new StreamsConfig(configProps(false, true));
        when(mainConsumer.poll(Mockito.any())).thenReturn(ConsumerRecords.empty());
        final ConsumerGroupMetadata consumerGroupMetadata = mock(ConsumerGroupMetadata.class);
        when(mainConsumer.groupMetadata()).thenReturn(consumerGroupMetadata);
        when(consumerGroupMetadata.groupInstanceId()).thenReturn(Optional.empty());
        final AtomicLong uncommittedBytes = new AtomicLong(maxUncommittedBytesPerThread + 1);
        final AtomicBoolean rebalanceInProgress = new AtomicBoolean(true);
        final TaskManager taskManager = mockTaskManager();
        when(taskManager.totalUncommittedBytes()).thenAnswer(invocation -> uncommittedBytes.get());
        when(taskManager.commit(Mockito.any())).thenAnswer(invocation -> {
            if (rebalanceInProgress.get()) {
                return -1;
            }
            uncommittedBytes.set(0L);
            return 1;
        });

        final TopologyMetadata topologyMetadata = new TopologyMetadata(internalTopologyBuilder, config);
        topologyMetadata.buildAndRewriteTopology();
        thread = buildStreamThread(mainConsumer, taskManager, config, topologyMetadata, maxUncommittedBytesPerThread);
        thread.setState(State.STARTING);
        thread.setState(State.PARTITIONS_ASSIGNED);

        thread.runOnceWithProcessingThreads();
        verify(taskManager).commit(Mockito.any());
        verify(taskManager).setProcessingThreadsPaused(true);
        verify(taskManager, never()).setProcessingThreadsPaused(false);

        // still paused: the commit is skipped again, and processing threads are not paused a second time
        thread.runOnceWithProcessingThreads();
        verify(taskManager).setProcessingThreadsPaused(true);
        verify(taskManager, never()).setProcessingThreadsPaused(false);

        rebalanceInProgress.set(false);
        thread.runOnceWithProcessingThreads();
        verify(taskManager).setProcessingThreadsPaused(false);
    }

    @Test
    public void shouldPauseProcessingThreadsWhileUncommittedBytesExceedLimitAndStreamsGroupNotReady() {
        final long maxUncommittedBytesPerThread = 1024L;
        final StreamsConfig config = new StreamsConfig(configProps(false, true));
        when(mainConsumer.poll(Mockito.any())).thenReturn(ConsumerRecords.empty());
        final ConsumerGroupMetadata consumerGroupMetadata = mock(ConsumerGroupMetadata.class);
        when(mainConsumer.groupMetadata()).thenReturn(consumerGroupMetadata);
        when(consumerGroupMetadata.groupInstanceId()).thenReturn(Optional.empty());
        final AtomicLong uncommittedBytes = new AtomicLong(0L);
        final TaskManager taskManager = mockTaskManager();
        when(taskManager.totalUncommittedBytes()).thenAnswer(invocation -> uncommittedBytes.get());
        when(taskManager.commit(Mockito.any())).thenAnswer(invocation -> {
            uncommittedBytes.set(0L);
            return 1;
        });

        final StreamsRebalanceData streamsRebalanceData = new StreamsRebalanceData(
            UUID.randomUUID(), Optional.empty(), Optional.empty(), Map.of(), Map.of(), () -> StreamsRebalanceData.TaskOffsetSums.EMPTY);
        final TopologyMetadata topologyMetadata = new TopologyMetadata(internalTopologyBuilder, config);
        topologyMetadata.buildAndRewriteTopology();
        thread = new StreamThread(
            mockTime, config, null,
            mainConsumer, consumer,
            changelogReader, null, taskManager, null,
            new StreamsMetricsImpl(metrics, CLIENT_ID, mockTime),
            topologyMetadata,
            PROCESS_ID, CLIENT_ID, new LogContext(""),
            new AtomicInteger(), new AtomicLong(Long.MAX_VALUE),
            null, HANDLER, null, Long.MAX_VALUE,
            Optional.of(streamsRebalanceData), mock(StreamsMetadataState.class), null, maxUncommittedBytesPerThread
        ).updateThreadMetadata(adminClientId(CLIENT_ID));
        thread.setState(State.STARTING);
        thread.setState(State.PARTITIONS_ASSIGNED);

        thread.setStreamsGroupReady(true);
        thread.runOnceWithProcessingThreads();
        verify(taskManager, never()).setProcessingThreadsPaused(true);

        // the group is no longer ready, but this thread keeps its tasks, so the task executors keep writing to them
        thread.setStreamsGroupReady(false);
        uncommittedBytes.set(maxUncommittedBytesPerThread + 1);
        thread.runOnceWithProcessingThreads();
        verify(taskManager).setProcessingThreadsPaused(true);
        verify(taskManager, never()).setProcessingThreadsPaused(false);

        thread.setStreamsGroupReady(true);
        thread.runOnceWithProcessingThreads();
        verify(taskManager).setProcessingThreadsPaused(false);
    }

    @Test
    public void shouldNotProcessWhenUncommittedBytesPlusLargestStoreExceedLimit() {
        final long maxUncommittedBytesPerThread = 1024L;
        final StreamsConfig config = new StreamsConfig(configProps(false, false));
        when(mainConsumer.poll(Mockito.any())).thenReturn(ConsumerRecords.empty());
        final ConsumerGroupMetadata consumerGroupMetadata = mock(ConsumerGroupMetadata.class);
        when(mainConsumer.groupMetadata()).thenReturn(consumerGroupMetadata);
        when(consumerGroupMetadata.groupInstanceId()).thenReturn(Optional.empty());
        final TaskManager taskManager = mockTaskManager();
        when(taskManager.totalUncommittedBytes()).thenReturn(maxUncommittedBytesPerThread - 10);
        when(taskManager.maxStoreUncommittedBytes()).thenReturn(20L);
        // a rebalance is in progress, so the commit is skipped
        when(taskManager.commit(Mockito.any())).thenReturn(-1);

        final TopologyMetadata topologyMetadata = new TopologyMetadata(internalTopologyBuilder, config);
        topologyMetadata.buildAndRewriteTopology();
        thread = buildStreamThread(mainConsumer, taskManager, config, topologyMetadata, maxUncommittedBytesPerThread);
        thread.setState(State.STARTING);
        thread.setState(State.PARTITIONS_ASSIGNED);
        thread.runOnceWithoutProcessingThreads();

        verify(mainConsumer).poll(Mockito.any());
        verify(taskManager).commit(Mockito.any());
        verify(taskManager, never()).process(Mockito.anyInt(), Mockito.any());
        verify(taskManager, never()).punctuate(any());
    }

    @Test
    public void shouldProcessWhenUncommittedBytesPlusLargestStoreAreWithinLimit() {
        final long maxUncommittedBytesPerThread = 1024L;
        final StreamsConfig config = new StreamsConfig(configProps(false, false));
        when(mainConsumer.poll(Mockito.any())).thenReturn(ConsumerRecords.empty());
        final ConsumerGroupMetadata consumerGroupMetadata = mock(ConsumerGroupMetadata.class);
        when(mainConsumer.groupMetadata()).thenReturn(consumerGroupMetadata);
        when(consumerGroupMetadata.groupInstanceId()).thenReturn(Optional.empty());
        final TaskManager taskManager = mockTaskManager();
        when(taskManager.totalUncommittedBytes()).thenReturn(maxUncommittedBytesPerThread - 30);
        when(taskManager.maxStoreUncommittedBytes()).thenReturn(20L);

        final TopologyMetadata topologyMetadata = new TopologyMetadata(internalTopologyBuilder, config);
        topologyMetadata.buildAndRewriteTopology();
        thread = buildStreamThread(mainConsumer, taskManager, config, topologyMetadata, maxUncommittedBytesPerThread);
        thread.setState(State.STARTING);
        thread.setState(State.PARTITIONS_ASSIGNED);
        thread.runOnceWithoutProcessingThreads();

        verify(taskManager).process(Mockito.anyInt(), Mockito.any());
        verify(taskManager).punctuate(any());
    }

    @Test
    public void shouldNotProcessWhenPartitionRevoked() {
        final Properties props = configProps(false, false);

        final StreamsConfig config = new StreamsConfig(props);
        when(mainConsumer.poll(Mockito.any())).thenReturn(ConsumerRecords.empty());
        final ConsumerGroupMetadata consumerGroupMetadata = Mockito.mock(ConsumerGroupMetadata.class);
        when(mainConsumer.groupMetadata()).thenReturn(consumerGroupMetadata);
        when(consumerGroupMetadata.groupInstanceId()).thenReturn(Optional.empty());
        final TaskManager taskManager = mockTaskManager();

        final TopologyMetadata topologyMetadata = new TopologyMetadata(internalTopologyBuilder, config);
        topologyMetadata.buildAndRewriteTopology();
        thread = buildStreamThread(mainConsumer, taskManager, config, topologyMetadata);
        thread.setState(State.STARTING);
        thread.setState(State.PARTITIONS_REVOKED);
        thread.runOnceWithoutProcessingThreads();

        Mockito.verify(taskManager, never()).process(Mockito.anyInt(), Mockito.any());
    }

    @Test
    public void shouldProcessWhenRunning() {
        final Properties props = configProps(false, false);

        final StreamsConfig config = new StreamsConfig(props);
        when(mainConsumer.poll(Mockito.any())).thenReturn(ConsumerRecords.empty());
        final ConsumerGroupMetadata consumerGroupMetadata = Mockito.mock(ConsumerGroupMetadata.class);
        when(mainConsumer.groupMetadata()).thenReturn(consumerGroupMetadata);
        when(consumerGroupMetadata.groupInstanceId()).thenReturn(Optional.empty());
        final TaskManager taskManager = mockTaskManager();

        final TopologyMetadata topologyMetadata = new TopologyMetadata(internalTopologyBuilder, config);
        topologyMetadata.buildAndRewriteTopology();
        thread = buildStreamThread(mainConsumer, taskManager, config, topologyMetadata);
        thread.updateThreadMetadata("admin");
        thread.setState(State.STARTING);
        thread.setState(State.PARTITIONS_ASSIGNED);
        thread.setState(State.RUNNING);
        runOnce(false);

        Mockito.verify(taskManager).process(Mockito.anyInt(), Mockito.any());
    }

    @Test
    public void shouldPauseNonEmptyPartitionsWhenInputBufferBytesAboveThreshold() {
        final Properties props = configProps(false, false);
        final StreamsConfig config = new StreamsConfig(props);
        when(mainConsumer.poll(Mockito.any())).thenReturn(ConsumerRecords.empty());
        final ConsumerGroupMetadata consumerGroupMetadata = Mockito.mock(ConsumerGroupMetadata.class);
        when(mainConsumer.groupMetadata()).thenReturn(consumerGroupMetadata);
        when(consumerGroupMetadata.groupInstanceId()).thenReturn(Optional.empty());
        final TaskManager taskManager = mockTaskManager();
        final TopicPartition tp = new TopicPartition("topic", 0);
        when(taskManager.getInputBufferSizeInBytes()).thenReturn(2_000L);
        when(taskManager.nonEmptyPartitions()).thenReturn(Set.of(tp));
        when(mainConsumer.assignment()).thenReturn(Set.of(tp));

        final TopologyMetadata topologyMetadata = new TopologyMetadata(internalTopologyBuilder, config);
        topologyMetadata.buildAndRewriteTopology();
        thread = buildStreamThreadWithBufferCap(mainConsumer, taskManager, config, topologyMetadata, 1_000L);
        thread.updateThreadMetadata("admin");
        thread.setState(State.STARTING);
        thread.setState(State.PARTITIONS_ASSIGNED);
        thread.setState(State.RUNNING);
        runOnce(false);

        Mockito.verify(mainConsumer).pause(Set.of(tp));
    }

    @Test
    public void shouldResumeOnlyPartitionsWePausedWhenBytesDropBelowThreshold() {
        // resume must not undo pauses from rebalance settle / offset reset.
        final Properties props = configProps(false, false);
        final StreamsConfig config = new StreamsConfig(props);
        when(mainConsumer.poll(Mockito.any())).thenReturn(ConsumerRecords.empty());
        final ConsumerGroupMetadata consumerGroupMetadata = Mockito.mock(ConsumerGroupMetadata.class);
        when(mainConsumer.groupMetadata()).thenReturn(consumerGroupMetadata);
        when(consumerGroupMetadata.groupInstanceId()).thenReturn(Optional.empty());
        final TaskManager taskManager = mockTaskManager();
        final TopicPartition pausedByBytes = new TopicPartition("topic", 0);
        // runOnce 1 stays above the cap (pause fires); runOnce 2 drops below it (resume fires).
        // The trailing 100L covers any extra reads from the top-of-loop resume check.
        when(taskManager.getInputBufferSizeInBytes()).thenReturn(2_000L, 2_000L, 100L, 100L, 100L);
        when(taskManager.nonEmptyPartitions()).thenReturn(Set.of(pausedByBytes));
        when(taskManager.activeInitializedInputPartitions()).thenReturn(Set.of(pausedByBytes));
        when(mainConsumer.assignment()).thenReturn(Set.of(pausedByBytes));

        final TopologyMetadata topologyMetadata = new TopologyMetadata(internalTopologyBuilder, config);
        topologyMetadata.buildAndRewriteTopology();
        thread = buildStreamThreadWithBufferCap(mainConsumer, taskManager, config, topologyMetadata, 1_000L);
        thread.updateThreadMetadata("admin");
        thread.setState(State.STARTING);
        thread.setState(State.PARTITIONS_ASSIGNED);
        thread.setState(State.RUNNING);
        runOnce(false);
        Mockito.verify(mainConsumer).pause(Set.of(pausedByBytes));
        runOnce(false);
        Mockito.verify(mainConsumer).resume(Set.of(pausedByBytes));
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void shouldNotResumeUnassignedPartitionsAfterRebalance(final boolean stillAboveBound) {
        final Properties props = configProps(false, false);
        final StreamsConfig config = new StreamsConfig(props);
        when(mainConsumer.poll(Mockito.any())).thenReturn(ConsumerRecords.empty());
        final ConsumerGroupMetadata consumerGroupMetadata = Mockito.mock(ConsumerGroupMetadata.class);
        when(mainConsumer.groupMetadata()).thenReturn(consumerGroupMetadata);
        when(consumerGroupMetadata.groupInstanceId()).thenReturn(Optional.empty());
        final TaskManager taskManager = mockTaskManager();
        final TopicPartition stillOwned = new TopicPartition("topic", 0);
        final TopicPartition revoked = new TopicPartition("topic", 1);
        // runOnce 1 stays above the cap (pause both, both still assigned); in runOnce 2 the buffer drops below it, or
        // stays above it with both partitions drained and blocking their task, but `revoked` has since left the
        // assignment, so only `stillOwned` is resumed.
        stubBufferForResume(taskManager, stillAboveBound, Set.of(stillOwned, revoked));
        when(taskManager.nonEmptyPartitions()).thenReturn(Set.of(stillOwned, revoked), Set.of());
        when(taskManager.activeInitializedInputPartitions()).thenReturn(Set.of(stillOwned, revoked));
        // both assigned while pausing; `revoked` gone by the time we resume.
        when(mainConsumer.assignment()).thenReturn(Set.of(stillOwned, revoked), Set.of(stillOwned));

        final TopologyMetadata topologyMetadata = new TopologyMetadata(internalTopologyBuilder, config);
        topologyMetadata.buildAndRewriteTopology();
        thread = buildStreamThreadWithBufferCap(mainConsumer, taskManager, config, topologyMetadata, 1_000L);
        thread.updateThreadMetadata("admin");
        thread.setState(State.STARTING);
        thread.setState(State.PARTITIONS_ASSIGNED);
        thread.setState(State.RUNNING);
        runOnce(false);
        Mockito.verify(mainConsumer).pause(Set.of(stillOwned, revoked));
        runOnce(false);
        Mockito.verify(mainConsumer).resume(Set.of(stillOwned));
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void shouldNotResumePartitionsPrunedFromBufferOverflowTrackingOnRevoke(final boolean stillAboveBound) {
        final Properties props = configProps(false, false);
        final StreamsConfig config = new StreamsConfig(props);
        when(mainConsumer.poll(Mockito.any())).thenReturn(ConsumerRecords.empty());
        final ConsumerGroupMetadata consumerGroupMetadata = Mockito.mock(ConsumerGroupMetadata.class);
        when(mainConsumer.groupMetadata()).thenReturn(consumerGroupMetadata);
        when(consumerGroupMetadata.groupInstanceId()).thenReturn(Optional.empty());
        final TaskManager taskManager = mockTaskManager();
        final TopicPartition pausedByBytes = new TopicPartition("topic", 0);
        if (stillAboveBound) {
            when(taskManager.getInputBufferSizeInBytes()).thenReturn(2_000L);
            // lenient: only read if the tracking set wrongly still holds the partition
            lenient().when(taskManager.emptyPartitionsBlockingProcessing()).thenReturn(Set.of(), Set.of(pausedByBytes));
        } else {
            when(taskManager.getInputBufferSizeInBytes()).thenReturn(2_000L, 2_000L, 100L, 100L, 100L);
        }
        when(taskManager.nonEmptyPartitions()).thenReturn(Set.of(pausedByBytes), Set.of());
        // lenient: only read if the tracking set wrongly still holds the partition, which then resumes it
        lenient().when(taskManager.activeInitializedInputPartitions()).thenReturn(Set.of(pausedByBytes));
        when(mainConsumer.assignment()).thenReturn(Set.of(pausedByBytes));

        final TopologyMetadata topologyMetadata = new TopologyMetadata(internalTopologyBuilder, config);
        topologyMetadata.buildAndRewriteTopology();
        thread = buildStreamThreadWithBufferCap(mainConsumer, taskManager, config, topologyMetadata, 1_000L);
        thread.updateThreadMetadata("admin");
        thread.setState(State.STARTING);
        thread.setState(State.PARTITIONS_ASSIGNED);
        thread.setState(State.RUNNING);
        runOnce(false);
        Mockito.verify(mainConsumer).pause(Set.of(pausedByBytes));

        // partition is revoked before the buffer drains — prune it from tracking.
        thread.removePartitionsFromBufferOverflowTracking(Set.of(pausedByBytes));

        // buffer now drains below the cap (or the drained partition blocks its task), but the bytes guard must not
        // resume the revoked partition.
        runOnce(false);
        Mockito.verify(mainConsumer, Mockito.never()).resume(Set.of(pausedByBytes));
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void shouldNotResumePartitionsWithoutActiveInitializedTask(final boolean stillAboveBound) {
        final Properties props = configProps(false, false);
        final StreamsConfig config = new StreamsConfig(props);
        when(mainConsumer.poll(Mockito.any())).thenReturn(ConsumerRecords.empty());
        final ConsumerGroupMetadata consumerGroupMetadata = Mockito.mock(ConsumerGroupMetadata.class);
        when(mainConsumer.groupMetadata()).thenReturn(consumerGroupMetadata);
        when(consumerGroupMetadata.groupInstanceId()).thenReturn(Optional.empty());
        final TaskManager taskManager = mockTaskManager();
        final TopicPartition stillActive = new TopicPartition("topic", 0);
        final TopicPartition revived = new TopicPartition("topic", 1);
        stubBufferForResume(taskManager, stillAboveBound, Set.of(stillActive, revived));
        when(taskManager.nonEmptyPartitions()).thenReturn(Set.of(stillActive, revived), Set.of());
        // closeDirtyAndRevive keeps `revived` assigned but removes its task and pauses it for offset reset.
        when(mainConsumer.assignment()).thenReturn(Set.of(stillActive, revived));
        when(taskManager.activeInitializedInputPartitions()).thenReturn(Set.of(stillActive));

        final TopologyMetadata topologyMetadata = new TopologyMetadata(internalTopologyBuilder, config);
        topologyMetadata.buildAndRewriteTopology();
        thread = buildStreamThreadWithBufferCap(mainConsumer, taskManager, config, topologyMetadata, 1_000L);
        thread.updateThreadMetadata("admin");
        thread.setState(State.STARTING);
        thread.setState(State.PARTITIONS_ASSIGNED);
        thread.setState(State.RUNNING);
        runOnce(false);
        Mockito.verify(mainConsumer).pause(Set.of(stillActive, revived));
        runOnce(false);
        // resuming `revived` would undo the offset-reset pause and poll records no task can receive
        Mockito.verify(mainConsumer).resume(Set.of(stillActive));
    }

    @Test
    public void shouldExcludePartitionsPausedByBytesGuardFromLegacyResume() {
        final Properties props = configProps(false, false);
        final StreamsConfig config = new StreamsConfig(props);
        when(mainConsumer.poll(Mockito.any())).thenReturn(ConsumerRecords.empty());
        final ConsumerGroupMetadata consumerGroupMetadata = Mockito.mock(ConsumerGroupMetadata.class);
        when(mainConsumer.groupMetadata()).thenReturn(consumerGroupMetadata);
        when(consumerGroupMetadata.groupInstanceId()).thenReturn(Optional.empty());
        final TaskManager taskManager = mockTaskManager();
        final TopicPartition pausedByBytes = new TopicPartition("topic", 0);
        // stays above the cap, so the bytes guard keeps the partition paused across both iterations
        when(taskManager.getInputBufferSizeInBytes()).thenReturn(2_000L);
        when(taskManager.nonEmptyPartitions()).thenReturn(Set.of(pausedByBytes));
        when(mainConsumer.assignment()).thenReturn(Set.of(pausedByBytes));
        // the thread passes its live tracking set, so snapshot it at call time
        final List<Set<TopicPartition>> excludedPerCall = new ArrayList<>();
        doAnswer(invocation -> {
            excludedPerCall.add(new HashSet<>(invocation.<Set<TopicPartition>>getArgument(0)));
            return null;
        }).when(taskManager).resumePollingForPartitionsWithAvailableSpace(Mockito.any());

        final TopologyMetadata topologyMetadata = new TopologyMetadata(internalTopologyBuilder, config);
        topologyMetadata.buildAndRewriteTopology();
        thread = buildStreamThreadWithBufferCap(mainConsumer, taskManager, config, topologyMetadata, 1_000L);
        thread.updateThreadMetadata("admin");
        thread.setState(State.STARTING);
        thread.setState(State.PARTITIONS_ASSIGNED);
        thread.setState(State.RUNNING);
        runOnce(false);
        runOnce(false);

        assertEquals(List.of(Set.of(), Set.of(pausedByBytes)), excludedPerCall);
    }

    @Test
    public void shouldNotResumePartitionsAfterBufferOverflowTrackingIsCleared() {
        final Properties props = configProps(false, false);
        final StreamsConfig config = new StreamsConfig(props);
        when(mainConsumer.poll(Mockito.any())).thenReturn(ConsumerRecords.empty());
        final ConsumerGroupMetadata consumerGroupMetadata = Mockito.mock(ConsumerGroupMetadata.class);
        when(mainConsumer.groupMetadata()).thenReturn(consumerGroupMetadata);
        when(consumerGroupMetadata.groupInstanceId()).thenReturn(Optional.empty());
        final TaskManager taskManager = mockTaskManager();
        final TopicPartition pausedByBytes = new TopicPartition("topic", 0);
        when(taskManager.getInputBufferSizeInBytes()).thenReturn(2_000L, 2_000L, 100L, 100L, 100L);
        when(taskManager.nonEmptyPartitions()).thenReturn(Set.of(pausedByBytes));
        // lenient: only read if the tracking set wrongly still holds the partition, which then resumes it
        lenient().when(taskManager.activeInitializedInputPartitions()).thenReturn(Set.of(pausedByBytes));
        when(mainConsumer.assignment()).thenReturn(Set.of(pausedByBytes));

        final TopologyMetadata topologyMetadata = new TopologyMetadata(internalTopologyBuilder, config);
        topologyMetadata.buildAndRewriteTopology();
        thread = buildStreamThreadWithBufferCap(mainConsumer, taskManager, config, topologyMetadata, 1_000L);
        thread.updateThreadMetadata("admin");
        thread.setState(State.STARTING);
        thread.setState(State.PARTITIONS_ASSIGNED);
        thread.setState(State.RUNNING);
        runOnce(false);
        Mockito.verify(mainConsumer).pause(Set.of(pausedByBytes));

        // all tasks lost (streams protocol) before the buffer drains
        thread.clearBufferOverflowTracking();

        runOnce(false);
        Mockito.verify(mainConsumer, Mockito.never()).resume(Set.of(pausedByBytes));
    }

    @Test
    public void shouldProcessWhenPartitionAssigned() {
        final Properties props = configProps(false, false);

        final StreamsConfig config = new StreamsConfig(props);
        when(mainConsumer.poll(Mockito.any())).thenReturn(ConsumerRecords.empty());
        final ConsumerGroupMetadata consumerGroupMetadata = Mockito.mock(ConsumerGroupMetadata.class);
        when(mainConsumer.groupMetadata()).thenReturn(consumerGroupMetadata);
        when(consumerGroupMetadata.groupInstanceId()).thenReturn(Optional.empty());
        final TaskManager taskManager = mockTaskManager();

        final TopologyMetadata topologyMetadata = new TopologyMetadata(internalTopologyBuilder, config);
        topologyMetadata.buildAndRewriteTopology();
        thread = buildStreamThread(mainConsumer, taskManager, config, topologyMetadata);
        thread.updateThreadMetadata("admin");
        thread.setState(State.STARTING);
        thread.setState(State.PARTITIONS_ASSIGNED);
        runOnce(false);

        Mockito.verify(taskManager).process(Mockito.anyInt(), Mockito.any());
    }

    @Test
    public void shouldProcessWhenStarting() {
        final Properties props = configProps(false, false);

        final StreamsConfig config = new StreamsConfig(props);
        when(mainConsumer.poll(Mockito.any())).thenReturn(ConsumerRecords.empty());
        final ConsumerGroupMetadata consumerGroupMetadata = Mockito.mock(ConsumerGroupMetadata.class);
        when(mainConsumer.groupMetadata()).thenReturn(consumerGroupMetadata);
        when(consumerGroupMetadata.groupInstanceId()).thenReturn(Optional.empty());
        final TaskManager taskManager = mockTaskManager();

        final TopologyMetadata topologyMetadata = new TopologyMetadata(internalTopologyBuilder, config);
        topologyMetadata.buildAndRewriteTopology();
        thread = buildStreamThread(mainConsumer, taskManager, config, topologyMetadata);
        thread.updateThreadMetadata("admin");
        thread.setState(State.STARTING);
        runOnce(false);

        Mockito.verify(taskManager).process(Mockito.anyInt(), Mockito.any());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void shouldEnforceRebalanceWhenScheduledAndNotCurrentlyRebalancing(final boolean processingThreadsEnabled) throws InterruptedException {
        final Time mockTime = new MockTime(1);
        final StreamsConfig config = new StreamsConfig(configProps(false, processingThreadsEnabled));
        final StreamsMetricsImpl streamsMetrics = new StreamsMetricsImpl(
            metrics,
            APPLICATION_ID,
            mockTime
        );

        final ConsumerGroupMetadata consumerGroupMetadata = mock(ConsumerGroupMetadata.class);
        lenient().when(consumer.poll(any())).thenReturn(ConsumerRecords.empty());
        when(consumer.groupMetadata()).thenReturn(consumerGroupMetadata);
        when(consumerGroupMetadata.groupInstanceId()).thenReturn(Optional.empty());
        final MockConsumerClientSupplier mockClientSupplier = new MockConsumerClientSupplier(consumer);
        mockClientSupplier.setCluster(createCluster());

        final TopologyMetadata topologyMetadata = new TopologyMetadata(internalTopologyBuilder, config);
        topologyMetadata.buildAndRewriteTopology();
        stateDirectory = new StateDirectory(config, mockTime, true);
        final StreamsMetadataState streamsMetadataState = new StreamsMetadataState(
            new TopologyMetadata(internalTopologyBuilder, config),
            StreamsMetadataState.UNKNOWN_HOST,
            new LogContext(String.format("stream-client [%s] ", CLIENT_ID))
        );
        @SuppressWarnings("unchecked")
        final java.util.function.Consumer<Throwable> mockExceptionHandler = mock(java.util.function.Consumer.class);
        thread = StreamThread.create(
            topologyMetadata,
            config,
            mockClientSupplier,
            mockClientSupplier.getAdmin(config.getAdminConfigs(CLIENT_ID)),
            PROCESS_ID,
            CLIENT_ID,
            streamsMetrics,
            mockTime,
            streamsMetadataState,
            0,
            -1L,
            Long.MAX_VALUE,
            stateDirectory,
            new MockStateRestoreListener(),
            new MockStandbyUpdateListener(),
            threadIdx,
            null,
            mockExceptionHandler
        );

        mockClientSupplier.nextRebalanceMs().set(mockTime.milliseconds() - 1L);

        thread.start();
        TestUtils.waitForCondition(
            () -> thread.state() == StreamThread.State.STARTING,
            10 * 1000,
            "Thread never started.");

        thread.shutdown(CloseOptions.GroupMembershipOperation.LEAVE_GROUP);
        TestUtils.waitForCondition(
            () -> thread.state() == StreamThread.State.DEAD,
            10 * 1000,
            "Thread never shut down.");

        verify(consumer, atMostOnce()).enforceRebalance(anyString());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void shouldNotEnforceRebalanceWhenCurrentlyRebalancing(final boolean processingThreadsEnabled) throws InterruptedException {
        final Time mockTime = new MockTime(1);
        final StreamsConfig config = new StreamsConfig(configProps(false, processingThreadsEnabled));
        final StreamsMetricsImpl streamsMetrics = new StreamsMetricsImpl(
            metrics,
            APPLICATION_ID,
            mockTime
        );

        lenient().when(consumer.poll(any())).thenReturn(ConsumerRecords.empty());
        final ConsumerGroupMetadata consumerGroupMetadata = mock(ConsumerGroupMetadata.class);
        when(consumer.groupMetadata()).thenReturn(consumerGroupMetadata);
        when(consumerGroupMetadata.groupInstanceId()).thenReturn(Optional.empty());
        final MockConsumerClientSupplier mockClientSupplier = new MockConsumerClientSupplier(consumer);
        mockClientSupplier.setCluster(createCluster());

        final TopologyMetadata topologyMetadata = new TopologyMetadata(internalTopologyBuilder, config);
        topologyMetadata.buildAndRewriteTopology();
        stateDirectory = new StateDirectory(config, mockTime, true);
        final StreamsMetadataState streamsMetadataState = new StreamsMetadataState(
            new TopologyMetadata(internalTopologyBuilder, config),
            StreamsMetadataState.UNKNOWN_HOST,
            new LogContext(String.format("stream-client [%s] ", CLIENT_ID))
        );
        thread = StreamThread.create(
            topologyMetadata,
            config,
            mockClientSupplier,
            mockClientSupplier.getAdmin(config.getAdminConfigs(CLIENT_ID)),
            PROCESS_ID,
            CLIENT_ID,
            streamsMetrics,
            mockTime,
            streamsMetadataState,
            0,
            -1L,
            Long.MAX_VALUE,
            stateDirectory,
            new MockStateRestoreListener(),
            new MockStandbyUpdateListener(),
            threadIdx,
            null,
            null
        );

        mockClientSupplier.nextRebalanceMs().set(mockTime.milliseconds() - 1L);
        thread.taskManager().handleRebalanceStart(emptySet());

        thread.start();
        TestUtils.waitForCondition(
            () -> thread.state() == StreamThread.State.STARTING,
            10 * 1000,
            "Thread never started.");

        TestUtils.retryOnExceptionWithTimeout(
            () -> { }
        );

        thread.shutdown(CloseOptions.GroupMembershipOperation.LEAVE_GROUP);

        // Validate that the scheduled rebalance wasn't reset then set to MAX_VALUE so we
        // don't trigger one before we can shut down, since the rebalance must be ended
        // for the thread to fully shut down
        assertNotEquals(0L, mockClientSupplier.nextRebalanceMs().get());

        thread.taskManager().handleRebalanceComplete();

        TestUtils.waitForCondition(
            () -> thread.state() == StreamThread.State.DEAD,
            10 * 1000,
            "Thread never shut down.");

    }

    private static class MockConsumerClientSupplier extends MockClientSupplier {
        final Consumer<byte[], byte[]> mockConsumer;
        final Map<String, Object> consumerConfigs = new HashMap<>();

        MockConsumerClientSupplier(final Consumer<byte[], byte[]> mockConsumer) {
            this.mockConsumer = mockConsumer;
        }

        @Override
        public Consumer<byte[], byte[]> getConsumer(final Map<String, Object> config) {
            consumerConfigs.putAll(config);
            return mockConsumer;
        }

        AtomicLong nextRebalanceMs() {
            return ((ReferenceContainer) consumerConfigs.get(
                    StreamsConfig.InternalConfig.REFERENCE_CONTAINER_PARTITION_ASSIGNOR)
                ).nextScheduledRebalanceMs;
        }
    }

    @Test
    public void shouldRespectNumIterationsInMainLoopWithoutProcessingThreads() {
        // With processing threads, there is no guarantee how many iterations will be performed

        final List<MockApiProcessor<byte[], byte[], Object, Object>> mockProcessors = new LinkedList<>();
        internalTopologyBuilder.addSource(null, "source1", null, null, null, topic1);
        internalTopologyBuilder.addProcessor(
            "processor1",
            (ProcessorSupplier<byte[], byte[], ?, ?>) () -> {
                final MockApiProcessor<byte[], byte[], Object, Object> processor = new MockApiProcessor<>(PunctuationType.WALL_CLOCK_TIME, 10L);
                mockProcessors.add(processor);
                return processor;
            },
            "source1"
        );
        internalTopologyBuilder.addProcessor(
            "processor2",
            (ProcessorSupplier<byte[], byte[], ?, ?>) () -> new MockApiProcessor<>(PunctuationType.STREAM_TIME, 10L),
            "source1"
        );

        final Properties properties = new Properties();
        properties.put(InternalConfig.PROCESSING_THREADS_ENABLED, false);
        properties.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, 100L);
        final StreamsConfig config = new StreamsConfig(StreamsTestUtils.getStreamsConfig(APPLICATION_ID,
                                                                                         "localhost:2171",
                                                                                         Serdes.ByteArraySerde.class.getName(),
                                                                                         Serdes.ByteArraySerde.class.getName(),
                                                                                         properties));
        thread = createStreamThread(CLIENT_ID, config);

        thread.setState(StreamThread.State.STARTING);
        thread.taskManager().init();
        thread.setState(StreamThread.State.PARTITIONS_REVOKED);

        final TaskId task1 = new TaskId(0, t1p1.partition());
        final Set<TopicPartition> assignedPartitions = Collections.singleton(t1p1);

        thread.taskManager().handleAssignment(Collections.singletonMap(task1, assignedPartitions), emptyMap());

        final MockConsumer<byte[], byte[]> mockConsumer = (MockConsumer<byte[], byte[]>) thread.mainConsumer();
        mockConsumer.assign(Collections.singleton(t1p1));
        mockConsumer.updateBeginningOffsets(Collections.singletonMap(t1p1, 0L));
        thread.rebalanceListener().onPartitionsAssigned(assignedPartitions, rebalanceConsumer);
        runOnce(false);

        // processed one record, punctuated after the first record, and hence num.iterations is still 1
        long offset = -1;
        addRecord(mockConsumer, ++offset, 0L);
        runOnce(false);

        assertEquals(1, thread.currentNumIterations());

        // processed one more record without punctuation, and bump num.iterations to 2
        addRecord(mockConsumer, ++offset, 1L);
        runOnce(false);

        assertEquals(2, thread.currentNumIterations());

        // processed zero records, early exit and iterations stays as 2
        runOnce(false);
        assertEquals(2, thread.currentNumIterations());

        // system time based punctuation without processing any record, iteration stays as 2
        mockTime.sleep(11L);

        runOnce(false);
        assertEquals(2, thread.currentNumIterations());

        // system time based punctuation after processing a record, half iteration to 1
        mockTime.sleep(11L);
        addRecord(mockConsumer, ++offset, 5L);

        runOnce(false);
        assertEquals(1, thread.currentNumIterations());

        // processed two records, bumping up iterations to 3 (1 + 2)
        addRecord(mockConsumer, ++offset, 5L);
        addRecord(mockConsumer, ++offset, 6L);
        runOnce(false);

        assertEquals(3, thread.currentNumIterations());

        // stream time based punctuation halves to 1
        addRecord(mockConsumer, ++offset, 11L);
        runOnce(false);

        assertEquals(1, thread.currentNumIterations());

        // processed three records, bumping up iterations to 3 (1 + 2)
        addRecord(mockConsumer, ++offset, 12L);
        addRecord(mockConsumer, ++offset, 13L);
        addRecord(mockConsumer, ++offset, 14L);
        runOnce(false);

        assertEquals(3, thread.currentNumIterations());

        mockProcessors.forEach(MockApiProcessor::requestCommit);
        addRecord(mockConsumer, ++offset, 15L);
        runOnce(false);

        // user requested commit should half iteration to 1
        assertEquals(1, thread.currentNumIterations());

        // processed three records, bumping up iterations to 3 (1 + 2)
        addRecord(mockConsumer, ++offset, 15L);
        addRecord(mockConsumer, ++offset, 16L);
        addRecord(mockConsumer, ++offset, 17L);
        runOnce(false);

        assertEquals(3, thread.currentNumIterations());

        // time based commit without processing, should keep the iteration as 3
        mockTime.sleep(90L);
        runOnce(false);

        assertEquals(3, thread.currentNumIterations());

        // time based commit without processing, should half the iteration to 1
        mockTime.sleep(90L);
        addRecord(mockConsumer, ++offset, 18L);
        runOnce(false);

        assertEquals(1, thread.currentNumIterations());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void shouldNotCauseExceptionIfNothingCommitted(final boolean processingThreadsEnabled) {
        final long commitInterval = 1000L;
        final Properties props = configProps(false, processingThreadsEnabled);
        props.setProperty(StreamsConfig.STATE_DIR_CONFIG, stateDir);
        props.setProperty(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, Long.toString(commitInterval));

        final StreamsConfig config = new StreamsConfig(props);
        final ConsumerGroupMetadata consumerGroupMetadata = mock(ConsumerGroupMetadata.class);
        when(consumer.groupMetadata()).thenReturn(consumerGroupMetadata);
        when(consumerGroupMetadata.groupInstanceId()).thenReturn(Optional.empty());

        final Task runningTask = mock(Task.class);
        final TaskManager taskManager = mockTaskManagerCommit(runningTask, 0);

        final TopologyMetadata topologyMetadata = new TopologyMetadata(internalTopologyBuilder, config);
        topologyMetadata.buildAndRewriteTopology();

        thread = buildStreamThread(consumer, taskManager, config, topologyMetadata);
        thread.setNow(mockTime.milliseconds());
        thread.maybeCommit();
        mockTime.sleep(commitInterval - 10L);
        thread.setNow(mockTime.milliseconds());
        thread.maybeCommit();

        verify(taskManager).commit(Set.of(runningTask));
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void shouldCommitAfterCommitInterval(final boolean processingThreadsEnabled) {
        final long commitInterval = 100L;
        final long commitLatency = 10L;

        final Properties props = configProps(false, processingThreadsEnabled);
        props.setProperty(StreamsConfig.STATE_DIR_CONFIG, stateDir);
        props.setProperty(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, Long.toString(commitInterval));

        final StreamsConfig config = new StreamsConfig(props);
        final ConsumerGroupMetadata consumerGroupMetadata = mock(ConsumerGroupMetadata.class);
        when(consumer.groupMetadata()).thenReturn(consumerGroupMetadata);
        when(consumerGroupMetadata.groupInstanceId()).thenReturn(Optional.empty());

        final AtomicBoolean committed = new AtomicBoolean(false);
        final TopologyMetadata topologyMetadata = new TopologyMetadata(internalTopologyBuilder, config);
        final TaskManager taskManager = new TaskManager(
            null,
            null,
            null,
            null,
            null,
            null,
            new Tasks(new LogContext()),
            topologyMetadata,
            null,
            null,
            null,
            null
        ) {
            @Override
            int commit(final Collection<? extends Task> tasksToCommit) {
                committed.set(true);
                // we advance time to make sure the commit delay is considered when computing the next commit timestamp
                mockTime.sleep(commitLatency);
                return 1;
            }
        };
        topologyMetadata.buildAndRewriteTopology();
        thread = buildStreamThread(consumer, taskManager, config, topologyMetadata);

        thread.setNow(mockTime.milliseconds());
        thread.maybeCommit();
        assertTrue(committed.get());

        mockTime.sleep(commitInterval);

        committed.set(false);
        thread.setNow(mockTime.milliseconds());
        thread.maybeCommit();
        assertFalse(committed.get());

        mockTime.sleep(1);

        committed.set(false);
        thread.setNow(mockTime.milliseconds());
        thread.maybeCommit();
        assertTrue(committed.get());
    }

    @Test
    public void shouldCommitBetweenPunctuationsAfterCommitIntervalWithEos() {
        final long commitInterval = 100L;

        assertEquals(
            List.of("punctuate", "commit", "punctuate", "commit", "purge"),
            runIterationWithTwoPunctuations(mockTaskManager(), true, commitInterval, 0L, commitInterval + 1, commitInterval + 1)
        );
    }

    @Test
    public void shouldNotCommitBetweenPunctuationsBeforeCommitIntervalWithEos() {
        final long commitInterval = 100L;

        // the first punctuation stays uncommitted for the commit interval plus the second punctuation
        assertEquals(
            List.of("punctuate", "punctuate", "commit", "purge"),
            runIterationWithTwoPunctuations(mockTaskManager(), true, commitInterval, 0L, commitInterval, 10 * commitInterval)
        );
    }

    @Test
    public void shouldNotCommitBetweenPunctuationsWithAlos() {
        final long commitInterval = 100L;

        assertEquals(
            List.of("punctuate", "punctuate", "commit", "purge"),
            runIterationWithTwoPunctuations(mockTaskManager(), false, commitInterval, 0L, commitInterval + 1, commitInterval + 1)
        );
    }

    @Test
    public void shouldNotCommitBetweenPunctuationsWhileRebalanceInProgress() {
        final long commitInterval = 100L;
        final TaskManager taskManager = mockTaskManager();
        when(taskManager.rebalanceInProgress()).thenReturn(true);

        assertEquals(
            List.of("punctuate", "punctuate", "commit", "purge"),
            runIterationWithTwoPunctuations(taskManager, true, commitInterval, 0L, commitInterval + 1, commitInterval + 1)
        );
    }

    @Test
    public void shouldRecordCommitsBetweenPunctuationsAsCommitLatency() {
        final long commitInterval = 100L;
        final long commitLatency = 10L;
        final long punctuationLatency = commitInterval + 1;

        runIterationWithTwoPunctuations(mockTaskManager(), true, commitInterval, commitLatency, punctuationLatency, punctuationLatency);

        final Map<String, String> threadTags = Map.of("thread-id", CLIENT_ID);
        assertEquals(
            (double) punctuationLatency,
            metrics.metrics().get(new MetricName("punctuate-latency-avg", "stream-thread-metrics", "", threadTags)).metricValue()
        );
        assertEquals(
            (double) commitLatency,
            metrics.metrics().get(new MetricName("commit-latency-avg", "stream-thread-metrics", "", threadTags)).metricValue()
        );
    }

    /**
     * Runs one iteration in which two punctuators run one after the other. A commit and a purge of the repartition
     * topics are due after the same interval.
     *
     * @return the punctuations, the calls of {@link TaskManager#commit(Collection)} and the purges in the order they happened
     */
    private List<String> runIterationWithTwoPunctuations(final TaskManager taskManager,
                                                             final boolean eosEnabled,
                                                             final long commitIntervalMs,
                                                             final long commitLatencyMs,
                                                             final long firstPunctuationMs,
                                                             final long secondPunctuationMs) {
        final Properties props = configProps(eosEnabled, false);
        props.setProperty(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, Long.toString(commitIntervalMs));
        props.setProperty(StreamsConfig.REPARTITION_PURGE_INTERVAL_MS_CONFIG, Long.toString(commitIntervalMs));
        final StreamsConfig config = new StreamsConfig(props);
        when(mainConsumer.poll(Mockito.any())).thenReturn(ConsumerRecords.empty());
        final ConsumerGroupMetadata consumerGroupMetadata = mock(ConsumerGroupMetadata.class);
        when(mainConsumer.groupMetadata()).thenReturn(consumerGroupMetadata);
        when(consumerGroupMetadata.groupInstanceId()).thenReturn(Optional.empty());

        final List<String> events = new ArrayList<>();
        when(taskManager.commit(Mockito.any())).thenAnswer(invocation -> {
            events.add("commit");
            mockTime.sleep(commitLatencyMs);
            return 1;
        });
        doAnswer(invocation -> {
            events.add("purge");
            return null;
        }).when(taskManager).maybePurgeCommittedRecords();
        when(taskManager.punctuate(any())).thenAnswer(invocation -> {
            final Runnable afterPunctuation = invocation.getArgument(0);
            for (final long punctuationMs : List.of(firstPunctuationMs, secondPunctuationMs)) {
                mockTime.sleep(punctuationMs);
                events.add("punctuate");
                afterPunctuation.run();
            }
            return 2;
        });

        final TopologyMetadata topologyMetadata = new TopologyMetadata(internalTopologyBuilder, config);
        topologyMetadata.buildAndRewriteTopology();
        thread = buildStreamThread(mainConsumer, taskManager, config, topologyMetadata);
        thread.setState(State.STARTING);
        thread.setState(State.PARTITIONS_ASSIGNED);
        // start the commit interval and the purge interval now
        thread.setNow(mockTime.milliseconds());
        thread.maybeCommit();
        events.clear();

        thread.runOnceWithoutProcessingThreads();

        return events;
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void shouldCommitWhenUncommittedBytesExceedLimit(final boolean processingThreadsEnabled) {
        final long commitInterval = Duration.ofMinutes(1).toMillis();
        final long maxUncommittedBytesPerThread = 1024L;

        final Properties props = configProps(false, processingThreadsEnabled);
        props.setProperty(StreamsConfig.STATE_DIR_CONFIG, stateDir);
        props.setProperty(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, Long.toString(commitInterval));

        final StreamsConfig config = new StreamsConfig(props);
        final ConsumerGroupMetadata consumerGroupMetadata = mock(ConsumerGroupMetadata.class);
        when(consumer.groupMetadata()).thenReturn(consumerGroupMetadata);
        when(consumerGroupMetadata.groupInstanceId()).thenReturn(Optional.empty());

        final AtomicBoolean committed = new AtomicBoolean(false);
        final AtomicLong uncommittedBytes = new AtomicLong(0L);
        final TopologyMetadata topologyMetadata = new TopologyMetadata(internalTopologyBuilder, config);
        final TaskManager taskManager = new TaskManager(
            null, null, null, null, null, null,
            new Tasks(new LogContext()),
            topologyMetadata,
            null, null, null, null
        ) {
            @Override
            int commit(final Collection<? extends Task> tasksToCommit) {
                committed.set(true);
                return 1;
            }

            @Override
            long totalUncommittedBytes() {
                return uncommittedBytes.get();
            }
        };
        topologyMetadata.buildAndRewriteTopology();
        thread = buildStreamThread(consumer, taskManager, config, topologyMetadata, maxUncommittedBytesPerThread);

        // prime lastCommitMs so the interval-based trigger does not fire
        thread.setNow(mockTime.milliseconds());
        thread.maybeCommit();
        committed.set(false);

        // below the limit: no commit
        uncommittedBytes.set(maxUncommittedBytesPerThread);
        thread.setNow(mockTime.milliseconds());
        thread.maybeCommit();
        assertFalse(committed.get());

        // exceeding the limit triggers an early commit regardless of commit interval
        uncommittedBytes.set(maxUncommittedBytesPerThread + 1);
        thread.setNow(mockTime.milliseconds());
        thread.maybeCommit();
        assertTrue(committed.get());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void shouldNotCommitOnUncommittedBytesWhenLimitIsDisabled(final boolean processingThreadsEnabled) {
        final long commitInterval = Duration.ofMinutes(1).toMillis();

        final Properties props = configProps(false, processingThreadsEnabled);
        props.setProperty(StreamsConfig.STATE_DIR_CONFIG, stateDir);
        props.setProperty(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, Long.toString(commitInterval));

        final StreamsConfig config = new StreamsConfig(props);
        final ConsumerGroupMetadata consumerGroupMetadata = mock(ConsumerGroupMetadata.class);
        when(consumer.groupMetadata()).thenReturn(consumerGroupMetadata);
        when(consumerGroupMetadata.groupInstanceId()).thenReturn(Optional.empty());

        final AtomicBoolean committed = new AtomicBoolean(false);
        final TopologyMetadata topologyMetadata = new TopologyMetadata(internalTopologyBuilder, config);
        final TaskManager taskManager = new TaskManager(
            null, null, null, null, null, null,
            new Tasks(new LogContext()),
            topologyMetadata,
            null, null, null, null
        ) {
            @Override
            int commit(final Collection<? extends Task> tasksToCommit) {
                committed.set(true);
                return 1;
            }

            @Override
            long totalUncommittedBytes() {
                return Long.MAX_VALUE;
            }
        };
        topologyMetadata.buildAndRewriteTopology();
        thread = buildStreamThread(consumer, taskManager, config, topologyMetadata, -1L);

        // prime lastCommitMs so the interval-based trigger does not fire
        thread.setNow(mockTime.milliseconds());
        thread.maybeCommit();
        committed.set(false);

        thread.setNow(mockTime.milliseconds());
        thread.maybeCommit();
        assertFalse(committed.get());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void shouldResizeMaxUncommittedBytes(final boolean processingThreadsEnabled) {
        final long commitInterval = Duration.ofMinutes(1).toMillis();
        final long initialLimit = 1024L;
        final long resizedLimit = 4096L;

        final Properties props = configProps(false, processingThreadsEnabled);
        props.setProperty(StreamsConfig.STATE_DIR_CONFIG, stateDir);
        props.setProperty(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, Long.toString(commitInterval));

        final StreamsConfig config = new StreamsConfig(props);
        final ConsumerGroupMetadata consumerGroupMetadata = mock(ConsumerGroupMetadata.class);
        when(consumer.groupMetadata()).thenReturn(consumerGroupMetadata);
        when(consumerGroupMetadata.groupInstanceId()).thenReturn(Optional.empty());

        final AtomicBoolean committed = new AtomicBoolean(false);
        final AtomicLong uncommittedBytes = new AtomicLong(0L);
        final TopologyMetadata topologyMetadata = new TopologyMetadata(internalTopologyBuilder, config);
        final TaskManager taskManager = new TaskManager(
            null, null, null, null, null, null,
            new Tasks(new LogContext()),
            topologyMetadata,
            null, null, null, null
        ) {
            @Override
            int commit(final Collection<? extends Task> tasksToCommit) {
                committed.set(true);
                return 1;
            }

            @Override
            long totalUncommittedBytes() {
                return uncommittedBytes.get();
            }
        };
        topologyMetadata.buildAndRewriteTopology();
        thread = buildStreamThread(consumer, taskManager, config, topologyMetadata, initialLimit);

        // prime lastCommitMs so the interval-based trigger does not fire
        thread.setNow(mockTime.milliseconds());
        thread.maybeCommit();
        committed.set(false);

        // usage between initial and resized limit: commits under initial limit, but
        // should no longer commit once the limit is raised above the usage
        uncommittedBytes.set(initialLimit + 1);
        thread.setNow(mockTime.milliseconds());
        thread.maybeCommit();
        assertTrue(committed.get());

        thread.resizeMaxUncommittedBytes(resizedLimit);
        committed.set(false);
        thread.setNow(mockTime.milliseconds());
        thread.maybeCommit();
        assertFalse(committed.get());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void shouldPurgeAfterPurgeInterval(final boolean processingThreadsEnabled) {
        final long commitInterval = 100L;
        final long purgeInterval = 200L;

        final Properties props = configProps(false, processingThreadsEnabled);
        props.setProperty(StreamsConfig.STATE_DIR_CONFIG, stateDir);
        props.setProperty(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, Long.toString(commitInterval));
        props.setProperty(StreamsConfig.REPARTITION_PURGE_INTERVAL_MS_CONFIG, Long.toString(purgeInterval));

        final StreamsConfig config = new StreamsConfig(props);
        final ConsumerGroupMetadata consumerGroupMetadata = mock(ConsumerGroupMetadata.class);
        when(consumer.groupMetadata()).thenReturn(consumerGroupMetadata);
        when(consumerGroupMetadata.groupInstanceId()).thenReturn(Optional.empty());

        final TaskManager taskManager = mockTaskManagerPurge();

        final TopologyMetadata topologyMetadata = new TopologyMetadata(internalTopologyBuilder, config);
        topologyMetadata.buildAndRewriteTopology();
        thread = buildStreamThread(consumer, taskManager, config, topologyMetadata);

        thread.setNow(mockTime.milliseconds());
        thread.maybeCommit();

        mockTime.sleep(purgeInterval + 1);

        thread.setNow(mockTime.milliseconds());
        thread.maybeCommit();

        verify(taskManager, times(2)).maybePurgeCommittedRecords();
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void shouldRecordCommitLatency(final boolean processingThreadsEnabled) {
        final ConsumerGroupMetadata consumerGroupMetadata = mock(ConsumerGroupMetadata.class);
        when(consumer.groupMetadata()).thenReturn(consumerGroupMetadata);
        when(consumerGroupMetadata.groupInstanceId()).thenReturn(Optional.empty());
        when(consumer.poll(any())).thenReturn(ConsumerRecords.empty());
        final StreamTask task = mock(StreamTask.class);
        final ActiveTaskCreator activeTaskCreator = mock(ActiveTaskCreator.class);
        when(activeTaskCreator.createTasks(any(), any())).thenReturn(Collections.singleton(task));
        when(activeTaskCreator.producerClientIds()).thenReturn("producerClientId");

        final StandbyTaskCreator standbyTaskCreator = mock(StandbyTaskCreator.class);

        final StateUpdater stateUpdater = Mockito.mock(StateUpdater.class);
        final DefaultTaskManager schedulingTaskManager;
        if (processingThreadsEnabled) {
            schedulingTaskManager = Mockito.mock(DefaultTaskManager.class);
            final KafkaFutureImpl<Void> future = new KafkaFutureImpl<>();
            future.complete(null);
        } else {
            schedulingTaskManager = null;
        }

        final StreamsConfig config = new StreamsConfig(configProps(false, processingThreadsEnabled));
        final StreamsMetricsImpl streamsMetrics =
            new StreamsMetricsImpl(metrics, CLIENT_ID, mockTime);
        final TopologyMetadata topologyMetadata = new TopologyMetadata(internalTopologyBuilder, config);
        topologyMetadata.buildAndRewriteTopology();
        stateDirectory = new StateDirectory(config, mockTime, true);

        final TaskManager taskManager = new TaskManager(
            new MockTime(),
            changelogReader,
            null,
            null,
            activeTaskCreator,
            standbyTaskCreator,
            new Tasks(new LogContext()),
            topologyMetadata,
            null,
            stateDirectory,
            stateUpdater,
            schedulingTaskManager
        ) {
            @Override
            int commit(final Collection<? extends Task> tasksToCommit) {
                mockTime.sleep(10L);
                return 1;
            }
        };
        taskManager.setMainConsumer(consumer);

        thread = buildStreamThread(consumer, taskManager, config, topologyMetadata);
        thread.updateThreadMetadata("adminClientId");
        thread.setState(StreamThread.State.STARTING);

        final Map<TaskId, Set<TopicPartition>> activeTasks = new HashMap<>();
        activeTasks.put(task1, Collections.singleton(t1p1));
        thread.taskManager().handleAssignment(activeTasks, emptyMap());
        thread.rebalanceListener().onPartitionsAssigned(Collections.singleton(t1p1), rebalanceConsumer);

        assertTrue(
            Double.isNaN(
                (Double) streamsMetrics.metrics().get(new MetricName(
                    "commit-latency-max",
                    "stream-thread-metrics",
                    "",
                    Collections.singletonMap("thread-id", CLIENT_ID))
                ).metricValue()
            )
        );
        assertTrue(
            Double.isNaN(
                (Double) streamsMetrics.metrics().get(new MetricName(
                    "commit-latency-avg",
                    "stream-thread-metrics",
                    "",
                    Collections.singletonMap("thread-id", CLIENT_ID))
                ).metricValue()
            )
        );

        runOnce(processingThreadsEnabled);

        assertEquals(
            10.0,
            streamsMetrics.metrics().get(
                new MetricName(
                    "commit-latency-max",
                    "stream-thread-metrics",
                    "",
                    Map.of("thread-id", CLIENT_ID)
                )
            ).metricValue());
        assertEquals(
            10.0,
            streamsMetrics.metrics().get(
                new MetricName(
                    "commit-latency-avg",
                    "stream-thread-metrics",
                    "",
                    Map.of("thread-id", CLIENT_ID)
                )
            ).metricValue());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void shouldInjectSharedProducerForAllTasksUsingClientSupplierOnCreateIfEosDisabled(final boolean processingThreadsEnabled) {
        internalTopologyBuilder.addSource(null, "source1", null, null, null, topic1);
        internalStreamsBuilder.buildAndOptimizeTopology();

        final StreamsConfig config = new StreamsConfig(configProps(false, processingThreadsEnabled));
        thread = createStreamThread(CLIENT_ID, config);

        thread.setState(StreamThread.State.STARTING);
        thread.rebalanceListener().onPartitionsRevoked(Collections.emptyList(), rebalanceConsumer);

        final Map<TaskId, Set<TopicPartition>> activeTasks = new HashMap<>();
        final List<TopicPartition> assignedPartitions = new ArrayList<>();

        // assign single partition
        assignedPartitions.add(t1p1);
        assignedPartitions.add(t1p2);
        activeTasks.put(task1, Collections.singleton(t1p1));
        activeTasks.put(task2, Collections.singleton(t1p2));

        thread.taskManager().handleAssignment(activeTasks, emptyMap());

        final MockConsumer<byte[], byte[]> mockConsumer = (MockConsumer<byte[], byte[]>) thread.mainConsumer();
        mockConsumer.assign(assignedPartitions);
        final Map<TopicPartition, Long> beginOffsets = new HashMap<>();
        beginOffsets.put(t1p1, 0L);
        beginOffsets.put(t1p2, 0L);
        mockConsumer.updateBeginningOffsets(beginOffsets);
        thread.rebalanceListener().onPartitionsAssigned(new HashSet<>(assignedPartitions), rebalanceConsumer);

        assertEquals(1, clientSupplier.producers.size());
        final Producer<byte[], byte[]> globalProducer = clientSupplier.producers.get(0);
        for (final Task task : thread.readOnlyActiveTasks()) {
            assertSame(globalProducer, ((RecordCollectorImpl) ((StreamTask) task).recordCollector()).producer());
        }
        assertSame(clientSupplier.consumer, thread.mainConsumer());
        assertSame(clientSupplier.restoreConsumer, thread.restoreConsumer());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void shouldInjectProducerPerThreadUsingClientSupplierOnCreateIfEosV2Enabled(final boolean processingThreadsEnabled) {
        internalTopologyBuilder.addSource(null, "source1", null, null, null, topic1);

        final Properties props = configProps(true, processingThreadsEnabled);
        thread = createStreamThread(CLIENT_ID, new StreamsConfig(props));

        thread.setState(StreamThread.State.STARTING);
        thread.taskManager().init();
        thread.rebalanceListener().onPartitionsRevoked(Collections.emptyList(), rebalanceConsumer);

        final Map<TaskId, Set<TopicPartition>> activeTasks = new HashMap<>();
        final List<TopicPartition> assignedPartitions = new ArrayList<>();

        // assign single partition
        assignedPartitions.add(t1p1);
        assignedPartitions.add(t1p2);
        activeTasks.put(task1, Collections.singleton(t1p1));
        activeTasks.put(task2, Collections.singleton(t1p2));

        thread.taskManager().handleAssignment(activeTasks, emptyMap());

        final MockConsumer<byte[], byte[]> mockConsumer = (MockConsumer<byte[], byte[]>) thread.mainConsumer();
        mockConsumer.assign(assignedPartitions);
        final Map<TopicPartition, Long> beginOffsets = new HashMap<>();
        beginOffsets.put(t1p1, 0L);
        beginOffsets.put(t1p2, 0L);
        mockConsumer.updateBeginningOffsets(beginOffsets);
        thread.rebalanceListener().onPartitionsAssigned(new HashSet<>(assignedPartitions), rebalanceConsumer);

        runOnce(processingThreadsEnabled);

        assertEquals(1, clientSupplier.producers.size());
        assertSame(clientSupplier.consumer, thread.mainConsumer());
        assertSame(clientSupplier.restoreConsumer, thread.restoreConsumer());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void shouldOnlyCompleteShutdownAfterRebalanceNotInProgress(final boolean processingThreadsEnabled) throws InterruptedException {
        internalTopologyBuilder.addSource(null, "source1", null, null, null, topic1);

        final Properties props = configProps(true, processingThreadsEnabled);
        thread =
            createStreamThread(CLIENT_ID, new StreamsConfig(props), new MockTime(1));

        thread.taskManager().handleRebalanceStart(Collections.singleton(topic1));

        // assign single partition
        final Map<TaskId, Set<TopicPartition>> activeTasks = new HashMap<>();
        final List<TopicPartition> assignedPartitions = new ArrayList<>();
        assignedPartitions.add(t1p1);
        assignedPartitions.add(t1p2);
        activeTasks.put(task1, Collections.singleton(t1p1));
        activeTasks.put(task2, Collections.singleton(t1p2));

        // set up mock consumer
        final MockConsumer<byte[], byte[]> mockConsumer = (MockConsumer<byte[], byte[]>) thread.mainConsumer();
        mockConsumer.subscribe(Collections.singleton(topic1));
        mockConsumer.updateBeginningOffsets(Map.of(t1p1, 0L, t1p2, 0L));

        // assign partitions before starting the thread
        mockConsumer.rebalance(assignedPartitions);

        thread.taskManager().handleAssignment(activeTasks, emptyMap());

        thread.start();
        TestUtils.waitForCondition(
                () -> thread.state() == StreamThread.State.STARTING,
                10 * 1000,
                "Thread never started.");

        thread.shutdown(CloseOptions.GroupMembershipOperation.LEAVE_GROUP);

        // even if thread is no longer running, it should still be polling
        // as long as the rebalance is still ongoing
        assertFalse(thread.isRunning());
        assertTrue(thread.isAlive());

        Thread.sleep(1000);
        assertEquals(Set.of(task1, task2), thread.taskManager().allTasks().keySet());
        assertEquals(StreamThread.State.PENDING_SHUTDOWN, thread.state());

        thread.rebalanceListener().onPartitionsAssigned(assignedPartitions, rebalanceConsumer);

        TestUtils.waitForCondition(
            () -> thread.state() == StreamThread.State.DEAD,
            10 * 1000,
            "Thread never shut down.");
        assertEquals(Collections.emptySet(), thread.taskManager().allTasks().keySet());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void shouldShutdownTaskManagerOnClose(final boolean processingThreadsEnabled) {
        final ConsumerGroupMetadata consumerGroupMetadata = mock(ConsumerGroupMetadata.class);
        when(consumer.groupMetadata()).thenReturn(consumerGroupMetadata);
        when(consumerGroupMetadata.groupInstanceId()).thenReturn(Optional.empty());
        final TaskManager taskManager = mockTaskManager();

        final StreamsConfig config = new StreamsConfig(configProps(false, processingThreadsEnabled));
        final TopologyMetadata topologyMetadata = new TopologyMetadata(internalTopologyBuilder, config);
        topologyMetadata.buildAndRewriteTopology();
        thread = buildStreamThread(consumer, taskManager, config, topologyMetadata)
            .updateThreadMetadata(adminClientId(CLIENT_ID));
        thread.setStateListener(
            (t, newState, oldState) -> {
                if (oldState == StreamThread.State.CREATED && newState == StreamThread.State.STARTING) {
                    thread.shutdown(CloseOptions.GroupMembershipOperation.LEAVE_GROUP);
                }
            });
        thread.run();

        verify(taskManager).shutdown(true);
    }

    @Test
    public void shouldClearInterruptStatusDuringShutdownAndRestoreItAfterwards() {
        final TaskManager taskManager = mockTaskManager();
        final AtomicBoolean interruptedDuringShutdown = new AtomicBoolean(true);
        doAnswer(invocation -> {
            interruptedDuringShutdown.set(Thread.currentThread().isInterrupted());
            return null;
        }).when(taskManager).shutdown(false);
        thread = streamThreadFailingOnInit(taskManager, true, e -> { });

        try {
            thread.run();

            assertFalse(interruptedDuringShutdown.get());
            assertTrue(Thread.currentThread().isInterrupted());
        } finally {
            assertTrue(Thread.interrupted());
        }
    }

    @Test
    public void shouldClearInterruptStatusBeforeInvokingUncaughtExceptionHandler() {
        final AtomicBoolean interruptedInHandler = new AtomicBoolean(true);
        thread = streamThreadFailingOnInit(
            mockTaskManager(),
            true,
            e -> interruptedInHandler.set(Thread.currentThread().isInterrupted())
        );

        try {
            thread.run();

            assertFalse(interruptedInHandler.get());
        } finally {
            assertTrue(Thread.interrupted());
        }
    }

    @Test
    public void shouldClearInterruptStatusSetByUncaughtExceptionHandlerDuringShutdown() {
        final TaskManager taskManager = mockTaskManager();
        final AtomicBoolean interruptedDuringShutdown = new AtomicBoolean(true);
        doAnswer(invocation -> {
            interruptedDuringShutdown.set(Thread.currentThread().isInterrupted());
            return null;
        }).when(taskManager).shutdown(false);
        thread = streamThreadFailingOnInit(taskManager, false, e -> Thread.currentThread().interrupt());

        try {
            thread.run();

            assertFalse(interruptedDuringShutdown.get());
            assertTrue(Thread.currentThread().isInterrupted());
        } finally {
            assertTrue(Thread.interrupted());
        }
    }

    @Test
    public void shouldRestoreInterruptStatusWhenShutdownThrows() {
        thread = streamThreadFailingOnInit(mockTaskManager(), true, e -> { });
        thread.setStateListener((t, newState, oldState) -> {
            if (newState == StreamThread.State.DEAD) {
                throw new IllegalStateException("state listener failed");
            }
        });

        try {
            assertThrows(IllegalStateException.class, thread::run);
        } finally {
            assertTrue(Thread.interrupted());
        }
    }

    /**
     * Builds a thread that fails in {@code TaskManager#init()}, the first call of its run loop, optionally with the
     * {@link InterruptException} that an interrupted blocking call throws, which also sets the interrupt status.
     */
    private StreamThread streamThreadFailingOnInit(final TaskManager taskManager,
                                                   final boolean interrupted,
                                                   final java.util.function.Consumer<Throwable> handler) {
        doAnswer(invocation -> {
            throw interrupted ? new InterruptException("interrupted") : new RuntimeException("run loop failed");
        }).when(taskManager).init();
        final ConsumerGroupMetadata consumerGroupMetadata = mock(ConsumerGroupMetadata.class);
        lenient().when(consumer.groupMetadata()).thenReturn(consumerGroupMetadata);
        lenient().when(consumerGroupMetadata.groupInstanceId()).thenReturn(Optional.empty());

        final StreamsConfig config = new StreamsConfig(configProps(false, false));
        final TopologyMetadata topologyMetadata = new TopologyMetadata(internalTopologyBuilder, config);
        topologyMetadata.buildAndRewriteTopology();
        final StreamThread streamThread = buildStreamThread(consumer, taskManager, config, topologyMetadata)
            .updateThreadMetadata(adminClientId(CLIENT_ID));
        streamThread.setStreamsUncaughtExceptionHandler(handler);
        return streamThread;
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void shouldNotReturnDataAfterTaskMigrated(final boolean processingThreadsEnabled) {
        final TaskManager taskManager = mockTaskManager();
        final InternalTopologyBuilder internalTopologyBuilder = mock(InternalTopologyBuilder.class);
        when(internalTopologyBuilder.fullSourceTopicNames()).thenReturn(Collections.singletonList(topic1));

        final MockConsumer<byte[], byte[]> consumer = new MockConsumer<>(AutoOffsetResetStrategy.LATEST.name());
        final MockConsumer<byte[], byte[]> restoreConsumer = new MockConsumer<>(AutoOffsetResetStrategy.EARLIEST.name());

        consumer.subscribe(Collections.singletonList(topic1));
        consumer.rebalance(Collections.singletonList(t1p1));
        consumer.updateEndOffsets(Collections.singletonMap(t1p1, 10L));
        consumer.seekToEnd(Collections.singletonList(t1p1));

        final TaskMigratedException taskMigratedException = new TaskMigratedException(
            "Changelog restore found task migrated", new RuntimeException("restore task migrated"));
        final ChangelogReader changelogReader = this.changelogReader;
        when(taskManager.checkStateUpdater(anyLong(), any())).thenAnswer(answer -> {
            consumer.addRecord(new ConsumerRecord<>(topic1, 1, 11, new byte[0], new byte[0]));
            consumer.addRecord(new ConsumerRecord<>(topic1, 1, 12, new byte[1], new byte[0]));

            throw taskMigratedException;
        });
        

        final StreamsMetricsImpl streamsMetrics =
            new StreamsMetricsImpl(metrics, CLIENT_ID, mockTime);

        final Properties props = configProps(false, processingThreadsEnabled);
        final StreamsConfig config = new StreamsConfig(props);
        thread = new StreamThread(
            new MockTime(1),
            config,
            null,
            consumer,
            restoreConsumer,
            changelogReader,
            null,
            taskManager,
            null,
            streamsMetrics,
            new TopologyMetadata(internalTopologyBuilder, config),
            PROCESS_ID,
            CLIENT_ID,
            new LogContext(""),
            new AtomicInteger(),
            new AtomicLong(Long.MAX_VALUE),
            null,
            HANDLER,
            null,
            Long.MAX_VALUE,
            Optional.empty(),
            null,
            null,
            -1L
        ).updateThreadMetadata(adminClientId(CLIENT_ID));

        final StreamsException thrown = assertThrows(StreamsException.class, thread::run);

        assertInstanceOf(IllegalStateException.class, thrown.getCause());
        // The Mock consumer shall throw as the assignment has been wiped out, but records are assigned.
        assertEquals("Cannot add records for a partition that is not assigned to the consumer", thrown.getCause().getMessage());
        assertFalse(consumer.shouldRebalance());

        verify(taskManager).handleLostAll();
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void shouldShutdownTaskManagerOnCloseWithoutStart(final boolean processingThreadsEnabled) {
        final ConsumerGroupMetadata consumerGroupMetadata = mock(ConsumerGroupMetadata.class);
        when(consumer.groupMetadata()).thenReturn(consumerGroupMetadata);
        when(consumerGroupMetadata.groupInstanceId()).thenReturn(Optional.empty());
        final TaskManager taskManager = mockTaskManager();

        final StreamsConfig config = new StreamsConfig(configProps(false, processingThreadsEnabled));
        final TopologyMetadata topologyMetadata = new TopologyMetadata(internalTopologyBuilder, config);
        topologyMetadata.buildAndRewriteTopology();
        thread = buildStreamThread(consumer, taskManager, config, topologyMetadata)
            .updateThreadMetadata(adminClientId(CLIENT_ID));
        thread.shutdown(CloseOptions.GroupMembershipOperation.LEAVE_GROUP);

        verify(taskManager).shutdown(true);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void shouldOnlyShutdownOnce(final boolean processingThreadsEnabled) {
        final ConsumerGroupMetadata consumerGroupMetadata = mock(ConsumerGroupMetadata.class);
        when(consumer.groupMetadata()).thenReturn(consumerGroupMetadata);
        when(consumerGroupMetadata.groupInstanceId()).thenReturn(Optional.empty());
        final TaskManager taskManager = mockTaskManager();

        final StreamsConfig config = new StreamsConfig(configProps(false, processingThreadsEnabled));
        final TopologyMetadata topologyMetadata = new TopologyMetadata(internalTopologyBuilder, config);
        topologyMetadata.buildAndRewriteTopology();
        thread = buildStreamThread(consumer, taskManager, config, topologyMetadata)
            .updateThreadMetadata(adminClientId(CLIENT_ID));
        thread.shutdown(CloseOptions.GroupMembershipOperation.LEAVE_GROUP);
        // Execute the run method. Verification of the mock will check that shutdown was only done once
        thread.run();

        verify(taskManager).shutdown(true);
    }

    @Test
    public void shouldRouteDefaultToRemainInGroupForClassicProtocol() {
        // Classic protocol: DEFAULT should map to consumer REMAIN_IN_GROUP
        final TaskManager taskManager = mockTaskManager();
        final StreamsConfig config = new StreamsConfig(configProps(false, false));
        final ConsumerGroupMetadata consumerGroupMetadata = mock(ConsumerGroupMetadata.class);
        when(consumer.groupMetadata()).thenReturn(consumerGroupMetadata);
        when(consumerGroupMetadata.groupInstanceId()).thenReturn(Optional.empty());
        final TopologyMetadata topologyMetadata = new TopologyMetadata(internalTopologyBuilder, config);
        topologyMetadata.buildAndRewriteTopology();
        // buildStreamThread uses Optional.empty() for streamsRebalanceData (Classic protocol)
        thread = buildStreamThread(consumer, taskManager, config, topologyMetadata)
            .updateThreadMetadata(adminClientId(CLIENT_ID));

        thread.shutdown(org.apache.kafka.streams.CloseOptions.GroupMembershipOperation.DEFAULT);

        final ArgumentCaptor<org.apache.kafka.clients.consumer.CloseOptions> captor =
                ArgumentCaptor.forClass(org.apache.kafka.clients.consumer.CloseOptions.class);
        // buildStreamThread passes consumer as mainConsumer, so close() is called on consumer
        verify(consumer).close(captor.capture());
        assertEquals(
                GroupMembershipOperation.REMAIN_IN_GROUP,
                captor.getValue().groupMembershipOperation()
        );
    }

    @Test
    public void shouldRouteDefaultToConsumerDefaultForStreamsProtocol() {
        // Streams protocol: DEFAULT should map to consumer DEFAULT (dynamic member leaves)
        final TaskManager taskManager = mockTaskManager();
        final StreamsConfig config = new StreamsConfig(configProps(false, false));
        final ConsumerGroupMetadata consumerGroupMetadata = mock(ConsumerGroupMetadata.class);
        when(mainConsumer.groupMetadata()).thenReturn(consumerGroupMetadata);
        when(consumerGroupMetadata.groupInstanceId()).thenReturn(Optional.empty());
        final StreamsRebalanceData streamsRebalanceData = new StreamsRebalanceData(
            UUID.randomUUID(), Optional.empty(), Optional.empty(), Map.of(), Map.of(), () -> StreamsRebalanceData.TaskOffsetSums.EMPTY);
        thread = new StreamThread(
            mockTime, config, null,
            mainConsumer, consumer,
            changelogReader, null, taskManager, null,
            new StreamsMetricsImpl(metrics, CLIENT_ID, mockTime),
            new TopologyMetadata(internalTopologyBuilder, config),
            PROCESS_ID, CLIENT_ID, new LogContext(""),
            null, new AtomicLong(Long.MAX_VALUE),
            null, HANDLER, null, Long.MAX_VALUE,
            Optional.of(streamsRebalanceData), null, null, -1L
        ).updateThreadMetadata(adminClientId(CLIENT_ID));

        thread.shutdown(org.apache.kafka.streams.CloseOptions.GroupMembershipOperation.DEFAULT);

        final ArgumentCaptor<org.apache.kafka.clients.consumer.CloseOptions> captor =
                ArgumentCaptor.forClass(org.apache.kafka.clients.consumer.CloseOptions.class);
        verify(mainConsumer).close(captor.capture());
        assertEquals(
                GroupMembershipOperation.DEFAULT,
                captor.getValue().groupMembershipOperation()
        );
    }

    @Test
    public void shouldRouteRemainInGroupToRemainInGroupForStreamsProtocol() {
        // Streams protocol: explicit REMAIN_IN_GROUP must always map to consumer REMAIN_IN_GROUP
        final TaskManager taskManager = mockTaskManager();
        final StreamsConfig config = new StreamsConfig(configProps(false, false));
        final ConsumerGroupMetadata consumerGroupMetadata = mock(ConsumerGroupMetadata.class);
        when(mainConsumer.groupMetadata()).thenReturn(consumerGroupMetadata);
        when(consumerGroupMetadata.groupInstanceId()).thenReturn(Optional.empty());
        final StreamsRebalanceData streamsRebalanceData = new StreamsRebalanceData(
            UUID.randomUUID(), Optional.empty(), Optional.empty(), Map.of(), Map.of(), () -> StreamsRebalanceData.TaskOffsetSums.EMPTY);
        thread = new StreamThread(
            mockTime, config, null,
            mainConsumer, consumer,
            changelogReader, null, taskManager, null,
            new StreamsMetricsImpl(metrics, CLIENT_ID, mockTime),
            new TopologyMetadata(internalTopologyBuilder, config),
            PROCESS_ID, CLIENT_ID, new LogContext(""),
            null, new AtomicLong(Long.MAX_VALUE),
            null, HANDLER, null, Long.MAX_VALUE,
            Optional.of(streamsRebalanceData), null, null, -1L
        ).updateThreadMetadata(adminClientId(CLIENT_ID));

        thread.shutdown(org.apache.kafka.streams.CloseOptions.GroupMembershipOperation.REMAIN_IN_GROUP);

        final ArgumentCaptor<org.apache.kafka.clients.consumer.CloseOptions> captor =
                ArgumentCaptor.forClass(org.apache.kafka.clients.consumer.CloseOptions.class);
        verify(mainConsumer).close(captor.capture());
        assertEquals(
                GroupMembershipOperation.REMAIN_IN_GROUP,
                captor.getValue().groupMembershipOperation()
        );
    }

    /**
     * Starts a real stream thread (classic protocol) whose run loop is parked inside poll, so a
     * test can interleave shutdown calls deterministically before releasing it: the thread cannot
     * consume its group membership operation while parked. On release, poll throws
     * {@code failureOnRelease} if non-null and returns empty records otherwise. The thread is
     * stored in {@code this.thread} for the tear-down.
     *
     * @return the latch releasing the parked poll
     */
    private CountDownLatch startThreadParkedInPoll(final RuntimeException failureOnRelease) throws InterruptedException {
        final Time mockTime = new MockTime(1);
        final StreamsConfig config = new StreamsConfig(configProps(false, false));
        final StreamsMetricsImpl streamsMetrics = new StreamsMetricsImpl(metrics, APPLICATION_ID, mockTime);

        final CountDownLatch pollEntered = new CountDownLatch(1);
        final CountDownLatch releasePoll = new CountDownLatch(1);
        final ConsumerGroupMetadata consumerGroupMetadata = mock(ConsumerGroupMetadata.class);
        when(consumer.groupMetadata()).thenReturn(consumerGroupMetadata);
        when(consumerGroupMetadata.groupInstanceId()).thenReturn(Optional.empty());
        when(consumer.poll(any())).thenAnswer(invocation -> {
            pollEntered.countDown();
            releasePoll.await(30, TimeUnit.SECONDS);
            if (failureOnRelease != null) {
                throw failureOnRelease;
            }
            return ConsumerRecords.empty();
        });
        final MockConsumerClientSupplier mockClientSupplier = new MockConsumerClientSupplier(consumer);
        mockClientSupplier.setCluster(createCluster());

        final TopologyMetadata topologyMetadata = new TopologyMetadata(internalTopologyBuilder, config);
        topologyMetadata.buildAndRewriteTopology();
        stateDirectory = new StateDirectory(config, mockTime, true);
        final StreamsMetadataState streamsMetadataState = new StreamsMetadataState(
            new TopologyMetadata(internalTopologyBuilder, config),
            StreamsMetadataState.UNKNOWN_HOST,
            new LogContext(String.format("stream-client [%s] ", CLIENT_ID))
        );
        @SuppressWarnings("unchecked")
        final java.util.function.Consumer<Throwable> mockExceptionHandler = mock(java.util.function.Consumer.class);
        thread = StreamThread.create(
            topologyMetadata,
            config,
            mockClientSupplier,
            mockClientSupplier.getAdmin(config.getAdminConfigs(CLIENT_ID)),
            PROCESS_ID,
            CLIENT_ID,
            streamsMetrics,
            mockTime,
            streamsMetadataState,
            0,
            -1L,
            Long.MAX_VALUE,
            stateDirectory,
            new MockStateRestoreListener(),
            new MockStandbyUpdateListener(),
            threadIdx,
            null,
            mockExceptionHandler
        );

        thread.start();
        assertTrue(pollEntered.await(10, TimeUnit.SECONDS), "StreamThread never reached poll");
        return releasePoll;
    }

    private void awaitThreadDead() throws InterruptedException {
        TestUtils.waitForCondition(
            () -> thread.state() == StreamThread.State.DEAD,
            10 * 1000,
            "Thread never shut down.");
    }

    private void verifyConsumerClosedWith(final GroupMembershipOperation expectedOperation) {
        final ArgumentCaptor<org.apache.kafka.clients.consumer.CloseOptions> captor =
            ArgumentCaptor.forClass(org.apache.kafka.clients.consumer.CloseOptions.class);
        verify(consumer).close(captor.capture());
        assertEquals(expectedOperation, captor.getValue().groupMembershipOperation());
    }

    @Test
    public void shouldNotOverrideShutdownOperationWhenThreadFailsAfterShutdownWasInitiated() throws InterruptedException {
        // A thread that dies with an uncaught exception requests LEAVE_GROUP as the failure
        // default, but that default must not override the operation of a caller that already
        // initiated the thread's shutdown, such as a close with an explicit REMAIN_IN_GROUP.
        final CountDownLatch releasePoll = startThreadParkedInPoll(new RuntimeException("stream thread failure"));

        assertTrue(thread.shutdown(org.apache.kafka.streams.CloseOptions.GroupMembershipOperation.REMAIN_IN_GROUP));

        releasePoll.countDown();
        awaitThreadDead();

        verifyConsumerClosedWith(GroupMembershipOperation.REMAIN_IN_GROUP);
    }

    @Test
    public void shouldKeepGroupMembershipOperationOfTheCallerThatInitiatedShutdown() throws InterruptedException {
        // The caller that initiates the shutdown decides the group membership operation: a later
        // shutdown request (e.g., a client close racing a removal or replacement) loses and must
        // not change the operation the thread shuts down with.
        final CountDownLatch releasePoll = startThreadParkedInPoll(null);

        assertTrue(thread.shutdown(org.apache.kafka.streams.CloseOptions.GroupMembershipOperation.REMAIN_IN_GROUP));
        assertFalse(thread.shutdown(org.apache.kafka.streams.CloseOptions.GroupMembershipOperation.LEAVE_GROUP));

        releasePoll.countDown();
        awaitThreadDead();

        verifyConsumerClosedWith(GroupMembershipOperation.REMAIN_IN_GROUP);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void shouldNotThrowWhenStandbyTasksAssignedAndNoStateStoresForTopology(final boolean processingThreadsEnabled) {
        internalTopologyBuilder.addSource(null, "name", null, null, null, "topic");
        internalTopologyBuilder.addSink("out", "output", null, null, null, "name");

        final StreamsConfig config = new StreamsConfig(configProps(false, processingThreadsEnabled));
        thread = createStreamThread(CLIENT_ID, config);

        thread.setState(StreamThread.State.STARTING);
        thread.rebalanceListener().onPartitionsRevoked(Collections.emptyList(), rebalanceConsumer);

        final Map<TaskId, Set<TopicPartition>> standbyTasks = new HashMap<>();

        // assign single partition
        standbyTasks.put(task1, Collections.singleton(t1p1));

        thread.taskManager().handleAssignment(emptyMap(), standbyTasks);

        thread.rebalanceListener().onPartitionsAssigned(Collections.emptyList(), rebalanceConsumer);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void shouldNotCloseTaskAndRemoveFromTaskManagerIfProducerWasFencedWhileProcessing(final boolean processingThreadsEnabled) throws Exception {
        internalTopologyBuilder.addSource(null, "source", null, null, null, topic1);
        internalTopologyBuilder.addSink("sink", "dummyTopic", null, null, null, "source");

        final StreamsConfig config = new StreamsConfig(configProps(true, processingThreadsEnabled));
        thread = createStreamThread(CLIENT_ID, config);

        final MockConsumer<byte[], byte[]> consumer = clientSupplier.consumer;

        consumer.updatePartitions(topic1, Collections.singletonList(new PartitionInfo(topic1, 1, null, null, null)));

        thread.setState(StreamThread.State.STARTING);
        thread.taskManager().init();
        thread.rebalanceListener().onPartitionsRevoked(Collections.emptySet(), rebalanceConsumer);

        final Map<TaskId, Set<TopicPartition>> activeTasks = new HashMap<>();
        final List<TopicPartition> assignedPartitions = new ArrayList<>();

        // assign single partition
        assignedPartitions.add(t1p1);
        activeTasks.put(task1, Collections.singleton(t1p1));

        thread.taskManager().handleAssignment(activeTasks, emptyMap());

        final MockConsumer<byte[], byte[]> mockConsumer = (MockConsumer<byte[], byte[]>) thread.mainConsumer();
        mockConsumer.assign(assignedPartitions);
        mockConsumer.updateBeginningOffsets(Collections.singletonMap(t1p1, 0L));
        thread.rebalanceListener().onPartitionsAssigned(assignedPartitions, rebalanceConsumer);

        runOnce(processingThreadsEnabled);
        assertEquals(1, thread.readOnlyActiveTasks().size());
        final MockProducer<byte[], byte[]> producer = clientSupplier.producers.get(0);

        // change consumer subscription from "pattern" to "manual" to be able to call .addRecords()
        consumer.updateBeginningOffsets(Collections.singletonMap(assignedPartitions.iterator().next(), 0L));
        consumer.unsubscribe();
        consumer.assign(new HashSet<>(assignedPartitions));

        consumer.addRecord(new ConsumerRecord<>(topic1, 1, 0, new byte[0], new byte[0]));
        if (processingThreadsEnabled) {
            assertTrue(runUntilTimeoutOrCondition(() -> runOnce(processingThreadsEnabled), () -> !producer.history().isEmpty()));
        } else {
            mockTime.sleep(config.getLong(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG) + 1L);
            runOnce(processingThreadsEnabled);
            assertEquals(1, producer.history().size());
        }

        mockTime.sleep(config.getLong(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG) + 1L);
        TestUtils.waitForCondition(
            () -> producer.commitCount() == 1,
            "StreamsThread did not commit transaction.");

        producer.fenceProducer();
        mockTime.sleep(config.getLong(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG) + 1L);
        consumer.addRecord(new ConsumerRecord<>(topic1, 1, 1, new byte[0], new byte[0]));

        assertThrows(TaskMigratedException.class,
            () -> {
                if (processingThreadsEnabled) {
                    runUntilTimeoutOrException(() -> runOnce(processingThreadsEnabled));
                } else {
                    runOnce(processingThreadsEnabled);
                }
            });
        assertTrue(thread.readOnlyActiveTasks().stream().anyMatch(task -> task.id().equals(task1)),
            "StreamsThread removed the fenced zombie task already, should wait for rebalance to close all zombies together.");

        assertEquals(1L, producer.commitCount());
    }

    private void testThrowingDuringCommitTransactionException(final RuntimeException e, final boolean processingThreadsEnabled) throws InterruptedException {
        final StreamsConfig config = new StreamsConfig(configProps(true, processingThreadsEnabled));
        thread = createStreamThread(CLIENT_ID, config);

        internalTopologyBuilder.addSource(null, "name", null, null, null, topic1);
        internalTopologyBuilder.addSink("out", "output", null, null, null, "name");

        thread.setState(StreamThread.State.STARTING);
        thread.taskManager().init();
        thread.rebalanceListener().onPartitionsRevoked(Collections.emptySet(), rebalanceConsumer);

        final Map<TaskId, Set<TopicPartition>> activeTasks = new HashMap<>();
        final List<TopicPartition> assignedPartitions = new ArrayList<>();

        // assign single partition
        assignedPartitions.add(t1p1);
        activeTasks.put(task1, Collections.singleton(t1p1));

        thread.taskManager().handleAssignment(activeTasks, emptyMap());

        final MockConsumer<byte[], byte[]> mockConsumer = (MockConsumer<byte[], byte[]>) thread.mainConsumer();
        mockConsumer.assign(assignedPartitions);
        mockConsumer.updateBeginningOffsets(Collections.singletonMap(t1p1, 0L));
        thread.rebalanceListener().onPartitionsAssigned(assignedPartitions, rebalanceConsumer);

        runOnce(processingThreadsEnabled);

        assertEquals(1, thread.readOnlyActiveTasks().size());

        // need to process a record to enable committing
        addRecord(mockConsumer, 0L);
        final MockProducer<byte[], byte[]> producer = clientSupplier.producers.get(0);
        runOnce(processingThreadsEnabled);
        if (processingThreadsEnabled) {
            TestUtils.waitForCondition(() -> !producer.uncommittedRecords().isEmpty(), "Processing threads to process record");
        }

        producer.commitTransactionException = e;
        assertThrows(TaskMigratedException.class, () -> thread.rebalanceListener().onPartitionsRevoked(assignedPartitions, rebalanceConsumer));
        assertFalse(producer.transactionCommitted());
        assertFalse(producer.closed());
        assertEquals(1, thread.readOnlyActiveTasks().size());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void shouldNotCloseTaskAndRemoveFromTaskManagerIfProducerGotFencedInCommitTransactionWhenSuspendingTasks(final boolean processingThreadsEnabled) throws Exception {
        testThrowingDuringCommitTransactionException(new ProducerFencedException("Producer is fenced"), processingThreadsEnabled);
    }
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void shouldNotCloseTaskAndRemoveFromTaskManagerIfInvalidPidMappingOccurredInCommitTransactionWhenSuspendingTasks(final boolean processingThreadsEnabled) throws Exception {
        testThrowingDuringCommitTransactionException(new InvalidPidMappingException("PidMapping is invalid"), processingThreadsEnabled);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void shouldReinitializeRevivedTasksInAnyState(final boolean processingThreadsEnabled) throws Exception {
        final StreamsConfig config = new StreamsConfig(configProps(false, processingThreadsEnabled));
        thread = createStreamThread(CLIENT_ID, config, new MockTime(1));

        final String storeName = "store";
        final String storeChangelog = "stream-thread-test-store-changelog";
        final TopicPartition storeChangelogTopicPartition = new TopicPartition(storeChangelog, 1);

        internalTopologyBuilder.addSource(null, "name", null, null, null, topic1);
        final AtomicBoolean shouldThrow = new AtomicBoolean(false);
        final AtomicBoolean processed = new AtomicBoolean(false);
        // TODO check if needs to be extended
        internalTopologyBuilder.addProcessor(
            "proc",
            (ProcessorSupplier<Object, Object, Object, Object>) () -> record -> {
                if (shouldThrow.get()) {
                    throw new TaskCorruptedException(singleton(task1));
                } else {
                    processed.set(true);
                }
            },
            "name"
        );
        internalTopologyBuilder.addStateStore(
                Stores.keyValueStoreBuilder(
                        Stores.persistentKeyValueStore(storeName),
                        Serdes.String(),
                        Serdes.String()
                ),
                "proc"
        );
        internalTopologyBuilder.buildTopology();

        thread.setState(StreamThread.State.STARTING);
        thread.taskManager().init();
        thread.rebalanceListener().onPartitionsRevoked(Collections.emptySet(), rebalanceConsumer);

        final Map<TaskId, Set<TopicPartition>> activeTasks = new HashMap<>();
        final List<TopicPartition> assignedPartitions = new ArrayList<>();

        // assign single partition
        assignedPartitions.add(t1p1);
        activeTasks.put(task1, Collections.singleton(t1p1));

        thread.taskManager().handleAssignment(activeTasks, emptyMap());

        final MockConsumer<byte[], byte[]> mockConsumer = (MockConsumer<byte[], byte[]>) thread.mainConsumer();
        mockConsumer.assign(assignedPartitions);
        mockConsumer.updateBeginningOffsets(mkMap(
                mkEntry(t1p1, 0L)
        ));

        final MockConsumer<byte[], byte[]> restoreConsumer = (MockConsumer<byte[], byte[]>) thread.restoreConsumer();
        restoreConsumer.updateBeginningOffsets(mkMap(
                mkEntry(storeChangelogTopicPartition, 0L)
        ));
        final MockAdminClient admin = (MockAdminClient) thread.adminClient();
        admin.updateEndOffsets(singletonMap(storeChangelogTopicPartition, 0L));

        thread.rebalanceListener().onPartitionsAssigned(assignedPartitions, rebalanceConsumer);


        // the first iteration completes the restoration
        runOnce(processingThreadsEnabled);
        assertEquals(1, thread.readOnlyActiveTasks().size());

        // the second transits to running and unpause the input
        runOnce(processingThreadsEnabled);

        // the third actually polls, processes the record, and throws the corruption exception
        TestUtils.waitForCondition(
            () -> thread.taskManager().checkStateUpdater(
                mockTime.milliseconds(),
                topicPartitions -> mockConsumer.seekToBeginning(singleton(t1p1))
            ),
            10 * 1000,
            "State updater never returned tasks.");
        addRecord(mockConsumer, 0L);
        shouldThrow.set(true);
        final TaskCorruptedException taskCorruptedException;
        if (processingThreadsEnabled) {
            taskCorruptedException = assertThrows(TaskCorruptedException.class, () -> runUntilTimeoutOrException(() -> runOnce(processingThreadsEnabled)));
        } else {
            taskCorruptedException = assertThrows(TaskCorruptedException.class, () -> runOnce(processingThreadsEnabled));
        }

        // Now, we can handle the corruption
        thread.taskManager().handleCorruption(taskCorruptedException.corruptedTasks());
        TestUtils.waitForCondition(
            () -> thread.taskManager().checkStateUpdater(
                mockTime.milliseconds(),
                topicPartitions -> mockConsumer.seekToBeginning(singleton(t1p1))
            ),
            10 * 1000,
            "State updater never returned tasks.");
        // again, complete the restoration
        runOnce(processingThreadsEnabled);
        // transit to running and unpause
        runOnce(processingThreadsEnabled);
        // process the record
        addRecord(mockConsumer, 0L);
        shouldThrow.set(false);
        assertFalse(processed.get());
        if (processingThreadsEnabled) {
            assertTrue(runUntilTimeoutOrCondition(() -> runOnce(processingThreadsEnabled), processed::get));
        } else {
            runOnce(processingThreadsEnabled);
            runOnce(processingThreadsEnabled);
            assertTrue(processed.get());
        }
    }

    private void testNotCloseTaskAndRemoveFromTaskManagerInCommitTransactionWhenCommitting(final RuntimeException e, final boolean processingThreadsEnabled) {
        // only have source but no sink so that we would not get fenced in producer.send
        internalTopologyBuilder.addSource(null, "source", null, null, null, topic1);

        final StreamsConfig config = new StreamsConfig(configProps(true, processingThreadsEnabled));
        thread = createStreamThread(CLIENT_ID, config);

        final MockConsumer<byte[], byte[]> consumer = clientSupplier.consumer;

        consumer.updatePartitions(topic1, Collections.singletonList(new PartitionInfo(topic1, 1, null, null, null)));

        thread.setState(StreamThread.State.STARTING);
        thread.taskManager().init();
        thread.rebalanceListener().onPartitionsRevoked(Collections.emptySet(), rebalanceConsumer);

        final Map<TaskId, Set<TopicPartition>> activeTasks = new HashMap<>();
        final List<TopicPartition> assignedPartitions = new ArrayList<>();

        // assign single partition
        assignedPartitions.add(t1p1);
        activeTasks.put(task1, Collections.singleton(t1p1));

        thread.taskManager().handleAssignment(activeTasks, emptyMap());

        final MockConsumer<byte[], byte[]> mockConsumer = (MockConsumer<byte[], byte[]>) thread.mainConsumer();
        mockConsumer.assign(assignedPartitions);
        mockConsumer.updateBeginningOffsets(Collections.singletonMap(t1p1, 0L));
        thread.rebalanceListener().onPartitionsAssigned(assignedPartitions, rebalanceConsumer);

        runOnce(processingThreadsEnabled);
        assertEquals(1, thread.readOnlyActiveTasks().size());
        final MockProducer<byte[], byte[]> producer = clientSupplier.producers.get(0);

        producer.commitTransactionException = e;
        mockTime.sleep(config.getLong(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG) + 1L);
        consumer.addRecord(new ConsumerRecord<>(topic1, 1, 1, new byte[0], new byte[0]));
        assertThrows(TaskMigratedException.class,
            () -> {
                if (processingThreadsEnabled) {
                    runUntilTimeoutOrException(() -> runOnce(processingThreadsEnabled));
                } else {
                    runOnce(processingThreadsEnabled);
                }
            });
        assertTrue(thread.readOnlyActiveTasks().stream().anyMatch(task -> task.id().equals(task1)),
            "StreamsThread removed the fenced zombie task already, should wait for rebalance to close all zombies together.");

        assertEquals(0L, producer.commitCount());

        assertTrue(clientSupplier.producers.get(0).transactionInFlight());
        assertFalse(clientSupplier.producers.get(0).transactionCommitted());
        assertFalse(clientSupplier.producers.get(0).closed());
        assertEquals(1, thread.readOnlyActiveTasks().size());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void shouldNotCloseTaskAndRemoveFromTaskManagerIfProducerGotFencedInCommitTransactionWhenCommitting(final boolean processingThreadsEnabled) {
        testNotCloseTaskAndRemoveFromTaskManagerInCommitTransactionWhenCommitting(new ProducerFencedException("Producer is fenced"), processingThreadsEnabled);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void shouldNotCloseTaskAndRemoveFromTaskManagerIfPidMappingIsInvalidInCommitTransactionWhenCommitting(final boolean processingThreadsEnabled) {
        testNotCloseTaskAndRemoveFromTaskManagerInCommitTransactionWhenCommitting(new InvalidPidMappingException("PID Mapping is invalid"), processingThreadsEnabled);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void shouldNotCloseTaskProducerWhenSuspending(final boolean processingThreadsEnabled) throws Exception {
        final StreamsConfig config = new StreamsConfig(configProps(true, processingThreadsEnabled));
        thread = createStreamThread(CLIENT_ID, config);

        internalTopologyBuilder.addSource(null, "name", null, null, null, topic1);
        internalTopologyBuilder.addSink("out", "output", null, null, null, "name");

        thread.setState(StreamThread.State.STARTING);
        thread.taskManager().init();
        thread.rebalanceListener().onPartitionsRevoked(Collections.emptySet(), rebalanceConsumer);

        final Map<TaskId, Set<TopicPartition>> activeTasks = new HashMap<>();
        final List<TopicPartition> assignedPartitions = new ArrayList<>();

        // assign single partition
        assignedPartitions.add(t1p1);
        activeTasks.put(task1, Collections.singleton(t1p1));

        thread.taskManager().handleAssignment(activeTasks, emptyMap());

        final MockConsumer<byte[], byte[]> mockConsumer = (MockConsumer<byte[], byte[]>) thread.mainConsumer();
        mockConsumer.assign(assignedPartitions);
        mockConsumer.updateBeginningOffsets(Collections.singletonMap(t1p1, 0L));
        thread.rebalanceListener().onPartitionsAssigned(assignedPartitions, rebalanceConsumer);

        runOnce(processingThreadsEnabled);

        assertEquals(1, thread.readOnlyActiveTasks().size());

        // need to process a record to enable committing
        addRecord(mockConsumer, 0L);
        final MockProducer<byte[], byte[]> producer = clientSupplier.producers.get(0);

        if (processingThreadsEnabled) {
            assertTrue(runUntilTimeoutOrCondition(() -> runOnce(processingThreadsEnabled), () -> !producer.history().isEmpty()));
        } else {
            runOnce(processingThreadsEnabled);
        }

        thread.rebalanceListener().onPartitionsRevoked(assignedPartitions, rebalanceConsumer);
        assertTrue(producer.transactionCommitted());
        assertTrue(producer.transactionCommitted());
        assertFalse(producer.closed());
        assertEquals(1, thread.readOnlyActiveTasks().size());
    }

    @Test
    public void shouldReportEndOffsetOfPartitionInsteadOfLastPolledOffset() {
        internalTopologyBuilder.addSource(null, "source1", null, null, null, topic1);
        thread = createStreamThread(CLIENT_ID, false);

        thread.setState(StreamThread.State.STARTING);
        thread.taskManager().init();
        thread.setState(StreamThread.State.PARTITIONS_REVOKED);

        final Set<TopicPartition> assignedPartitions = Collections.singleton(t1p1);
        thread.taskManager().handleAssignment(Collections.singletonMap(task1, assignedPartitions), emptyMap());

        final MockConsumer<byte[], byte[]> mockConsumer = (MockConsumer<byte[], byte[]>) thread.mainConsumer();
        mockConsumer.assign(assignedPartitions);
        mockConsumer.updateBeginningOffsets(Collections.singletonMap(t1p1, 0L));
        mockConsumer.updateEndOffsets(Collections.singletonMap(t1p1, 10L));
        thread.rebalanceListener().onPartitionsAssigned(assignedPartitions, rebalanceConsumer);
        runOnce(false);

        // the poll returns the record at offset 0 only, so the consumer position is 1 and its lag is 9
        addRecord(mockConsumer, 0L);
        runOnce(false);

        final TaskMetadata taskMetadata = thread.threadMetadata().activeTasks().stream()
            .filter(metadata -> metadata.taskId().equals(task1))
            .findFirst()
            .orElseThrow();
        assertEquals(10L, taskMetadata.endOffsets().get(t1p1));
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void shouldReturnActiveTaskMetadataWhileRunningState(final boolean processingThreadsEnabled) {
        final StreamsConfig config = new StreamsConfig(configProps(false, processingThreadsEnabled));
        internalTopologyBuilder.addSource(null, "source", null, null, null, topic1);

        clientSupplier.setCluster(createCluster());

        final StreamsMetricsImpl streamsMetrics = new StreamsMetricsImpl(
            metrics,
            APPLICATION_ID,
            mockTime
        );

        final TopologyMetadata topologyMetadata = new TopologyMetadata(internalTopologyBuilder, config);
        topologyMetadata.buildAndRewriteTopology();

        stateDirectory = new StateDirectory(config, mockTime, true);
        final StreamsMetadataState streamsMetadataState = new StreamsMetadataState(
            new TopologyMetadata(internalTopologyBuilder, config),
            StreamsMetadataState.UNKNOWN_HOST,
            new LogContext(String.format("stream-client [%s] ", CLIENT_ID))
        );
        thread = StreamThread.create(
            topologyMetadata,
            config,
            clientSupplier,
            clientSupplier.getAdmin(config.getAdminConfigs(CLIENT_ID)),
            PROCESS_ID,
            CLIENT_ID,
            streamsMetrics,
            mockTime,
            streamsMetadataState,
            0,
            -1L,
            Long.MAX_VALUE,
            stateDirectory,
            new MockStateRestoreListener(),
            new MockStandbyUpdateListener(),
            threadIdx,
            null,
            HANDLER
        );

        thread.setState(StreamThread.State.STARTING);
        thread.taskManager().init();
        thread.rebalanceListener().onPartitionsRevoked(Collections.emptySet(), rebalanceConsumer);

        final Map<TaskId, Set<TopicPartition>> activeTasks = new HashMap<>();
        final List<TopicPartition> assignedPartitions = new ArrayList<>();

        // assign single partition
        assignedPartitions.add(t1p1);
        activeTasks.put(task1, Collections.singleton(t1p1));

        thread.taskManager().handleAssignment(activeTasks, emptyMap());

        final MockConsumer<byte[], byte[]> mockConsumer = (MockConsumer<byte[], byte[]>) thread.mainConsumer();
        mockConsumer.assign(assignedPartitions);
        mockConsumer.updateBeginningOffsets(Collections.singletonMap(t1p1, 0L));
        thread.rebalanceListener().onPartitionsAssigned(assignedPartitions, rebalanceConsumer);

        runOnce(processingThreadsEnabled);

        final ThreadMetadata metadata = thread.threadMetadata();
        assertEquals(StreamThread.State.RUNNING.name(), metadata.threadState());
        assertTrue(metadata.activeTasks().contains(new TaskMetadataImpl(task1, Set.of(t1p1), new HashMap<>(), new HashMap<>(), Optional.empty())));
        assertTrue(metadata.standbyTasks().isEmpty());

        assertTrue(Arrays.asList("RUNNING", "STARTING", "PARTITIONS_REVOKED", "PARTITIONS_ASSIGNED", "CREATED").contains(metadata.threadState()),
            "#threadState() was: " + metadata.threadState() + "; expected either RUNNING, STARTING, PARTITIONS_REVOKED, PARTITIONS_ASSIGNED, or CREATED");
        final String threadName = metadata.threadName();
        assertTrue(threadName.startsWith(CLIENT_ID + "-StreamThread-" + threadIdx));
        assertEquals(threadName + "-consumer", metadata.consumerClientId());
        assertEquals(threadName + "-restore-consumer", metadata.restoreConsumerClientId());
        assertEquals(Collections.singleton(threadName + "-producer"), metadata.producerClientIds());
        assertEquals(CLIENT_ID + "-admin", metadata.adminClientId());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void shouldReturnStandbyTaskMetadataWhileRunningState(final boolean processingThreadsEnabled) {
        final StreamsConfig config = new StreamsConfig(configProps(false, processingThreadsEnabled));
        internalStreamsBuilder.stream(Collections.singleton(topic1), consumed)
                              .groupByKey().count(Materialized.as("count-one"));

        internalStreamsBuilder.buildAndOptimizeTopology();
        thread = createStreamThread(CLIENT_ID, config, new MockTime(1));
        final MockConsumer<byte[], byte[]> restoreConsumer = clientSupplier.restoreConsumer;
        restoreConsumer.updatePartitions(
            STREAM_THREAD_TEST_COUNT_ONE_CHANGELOG,
            Collections.singletonList(
                new PartitionInfo(STREAM_THREAD_TEST_COUNT_ONE_CHANGELOG,
                                  0,
                                  null,
                                  new Node[0],
                                  new Node[0])
            )
        );

        final HashMap<TopicPartition, Long> offsets = new HashMap<>();
        offsets.put(new TopicPartition(STREAM_THREAD_TEST_COUNT_ONE_CHANGELOG, 1), 0L);
        restoreConsumer.updateEndOffsets(offsets);
        restoreConsumer.updateBeginningOffsets(offsets);

        thread.setState(StreamThread.State.STARTING);
        thread.taskManager().init();
        thread.rebalanceListener().onPartitionsRevoked(Collections.emptySet(), rebalanceConsumer);

        final Map<TaskId, Set<TopicPartition>> standbyTasks = new HashMap<>();

        // assign single partition
        standbyTasks.put(task1, Collections.singleton(t1p1));

        thread.taskManager().handleAssignment(emptyMap(), standbyTasks);

        thread.rebalanceListener().onPartitionsAssigned(Collections.emptyList(), rebalanceConsumer);

        runOnce(processingThreadsEnabled);

        final ThreadMetadata threadMetadata = thread.threadMetadata();
        assertEquals(StreamThread.State.RUNNING.name(), threadMetadata.threadState());
        assertTrue(threadMetadata.standbyTasks().contains(new TaskMetadataImpl(task1, Set.of(t1p1), new HashMap<>(), new HashMap<>(), Optional.empty())));
        assertTrue(threadMetadata.activeTasks().isEmpty());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void shouldCreateStandbyTask(final boolean processingThreadsEnabled) {
        final StreamsConfig config = new StreamsConfig(configProps(false, processingThreadsEnabled));
        setupInternalTopologyWithoutState(config);
        internalTopologyBuilder.addStateStore(new MockKeyValueStoreBuilder("myStore", true), "processor1");

        assertFalse(createStandbyTask(config).isEmpty());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void shouldNotCreateStandbyTaskWithoutStateStores(final boolean processingThreadsEnabled) {
        final StreamsConfig config = new StreamsConfig(configProps(false, processingThreadsEnabled));
        setupInternalTopologyWithoutState(config);

        assertTrue(createStandbyTask(config).isEmpty());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void shouldNotCreateStandbyTaskIfStateStoresHaveLoggingDisabled(final boolean processingThreadsEnabled) {
        final StreamsConfig config = new StreamsConfig(configProps(false, processingThreadsEnabled));
        setupInternalTopologyWithoutState(config);
        final StoreBuilder<KeyValueStore<Object, Object>> storeBuilder =
            new MockKeyValueStoreBuilder("myStore", true);
        storeBuilder.withLoggingDisabled();
        internalTopologyBuilder.addStateStore(storeBuilder, "processor1");

        assertTrue(createStandbyTask(config).isEmpty());
    }

    @Test
    public void shouldPunctuateActiveTask() {
        final List<Long> punctuatedStreamTime = new ArrayList<>();
        final List<Long> punctuatedWallClockTime = new ArrayList<>();
        final ProcessorSupplier<Object, Object, Void, Void> punctuateProcessor =
            () -> new ContextualProcessor<>() {
                @Override
                public void init(final ProcessorContext<Void, Void> context) {
                    context.schedule(Duration.ofMillis(100L), PunctuationType.STREAM_TIME, punctuatedStreamTime::add);
                    context.schedule(Duration.ofMillis(100L), PunctuationType.WALL_CLOCK_TIME, punctuatedWallClockTime::add);
                }

                @Override
                public void process(final Record<Object, Object> record) {}
            };

        internalStreamsBuilder.stream(Collections.singleton(topic1), consumed).process(punctuateProcessor);
        internalStreamsBuilder.buildAndOptimizeTopology();

        final StreamsConfig config = new StreamsConfig(configProps(false, false));
        thread = createStreamThread(CLIENT_ID, config);

        thread.setState(StreamThread.State.STARTING);
        thread.taskManager().init();
        thread.rebalanceListener().onPartitionsRevoked(Collections.emptySet(), rebalanceConsumer);
        final List<TopicPartition> assignedPartitions = new ArrayList<>();

        final Map<TaskId, Set<TopicPartition>> activeTasks = new HashMap<>();

        // assign single partition
        assignedPartitions.add(t1p1);
        activeTasks.put(task1, Collections.singleton(t1p1));

        thread.taskManager().handleAssignment(activeTasks, emptyMap());

        clientSupplier.consumer.assign(assignedPartitions);
        clientSupplier.consumer.updateBeginningOffsets(Collections.singletonMap(t1p1, 0L));
        thread.rebalanceListener().onPartitionsAssigned(assignedPartitions, rebalanceConsumer);

        runOnce(false);

        assertEquals(0, punctuatedStreamTime.size());
        assertEquals(0, punctuatedWallClockTime.size());

        mockTime.sleep(100L);
        clientSupplier.consumer.addRecord(new ConsumerRecord<>(
            topic1,
            1,
            100L,
            100L,
            TimestampType.CREATE_TIME,
            "K".getBytes().length,
            "V".getBytes().length,
            "K".getBytes(),
            "V".getBytes(),
            new RecordHeaders(),
            Optional.empty()));

        runOnce(false);

        assertEquals(1, punctuatedStreamTime.size());
        assertEquals(1, punctuatedWallClockTime.size());

        mockTime.sleep(100L);

        runOnce(false);

        // we should skip stream time punctuation, only trigger wall-clock time punctuation
        assertEquals(1, punctuatedStreamTime.size());
        assertEquals(2, punctuatedWallClockTime.size());
    }

    @Test
    public void shouldPunctuateWithTimestampPreservedInProcessorContext() {

        final ProcessorSupplier<Object, Object, Object, Object> punctuateProcessor = () -> new Processor<>() {
            @Override
            public void init(final ProcessorContext<Object, Object> context) {
                final Duration duration = Duration.ofMillis(100L);
                final Punctuator punctuator = timestamp -> context.forward(new Record<>("key", "value", timestamp));
                context.schedule(duration, PunctuationType.WALL_CLOCK_TIME, punctuator);
                context.schedule(duration, PunctuationType.STREAM_TIME, punctuator);
            }

            @Override
            public void process(final Record<Object, Object> record) {}
        };

        final List<Long> peekedContextTime = new ArrayList<>();
        final ProcessorSupplier<Object, Object, Void, Void> peekProcessor =
            () -> (Processor<Object, Object, Void, Void>) record -> peekedContextTime.add(record.timestamp());

        internalStreamsBuilder.stream(Collections.singleton(topic1), consumed)
            .process(punctuateProcessor)
            .process(peekProcessor);
        internalStreamsBuilder.buildAndOptimizeTopology();

        final long currTime = mockTime.milliseconds();
        thread = createStreamThread(CLIENT_ID, false);

        thread.setState(StreamThread.State.STARTING);
        thread.taskManager().init();
        thread.rebalanceListener().onPartitionsRevoked(Collections.emptySet(), rebalanceConsumer);
        final List<TopicPartition> assignedPartitions = new ArrayList<>();

        final Map<TaskId, Set<TopicPartition>> activeTasks = new HashMap<>();

        // assign single partition
        assignedPartitions.add(t1p1);
        activeTasks.put(task1, Collections.singleton(t1p1));

        thread.taskManager().handleAssignment(activeTasks, emptyMap());

        clientSupplier.consumer.assign(assignedPartitions);
        clientSupplier.consumer.updateBeginningOffsets(Collections.singletonMap(t1p1, 0L));
        thread.rebalanceListener().onPartitionsAssigned(assignedPartitions, rebalanceConsumer);

        runOnce(false);
        assertEquals(0, peekedContextTime.size());

        mockTime.sleep(100L);
        runOnce(false);

        assertEquals(1, peekedContextTime.size());
        assertEquals(currTime + 100L, peekedContextTime.get(0).longValue());

        clientSupplier.consumer.addRecord(new ConsumerRecord<>(
            topic1,
            1,
            110L,
            110L,
            TimestampType.CREATE_TIME,
            "K".getBytes().length,
            "V".getBytes().length,
            "K".getBytes(),
            "V".getBytes(),
            new RecordHeaders(),
            Optional.empty()));

        runOnce(false);

        assertEquals(2, peekedContextTime.size());
        assertEquals(110L, peekedContextTime.get(1).longValue());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void shouldAlwaysUpdateTasksMetadataAfterChangingState(final boolean processingThreadsEnabled) {
        final StreamsConfig config = new StreamsConfig(configProps(false, processingThreadsEnabled));
        thread = createStreamThread(CLIENT_ID, config);
        ThreadMetadata metadata = thread.threadMetadata();
        assertEquals(StreamThread.State.CREATED.name(), metadata.threadState());

        thread.setState(StreamThread.State.STARTING);
        thread.setState(StreamThread.State.PARTITIONS_REVOKED);
        thread.setState(StreamThread.State.PARTITIONS_ASSIGNED);
        thread.setState(StreamThread.State.RUNNING);
        metadata = thread.threadMetadata();
        assertEquals(StreamThread.State.RUNNING.name(), metadata.threadState());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void shouldRecoverFromInvalidOffsetExceptionOnRestoreAndFinishRestore(final boolean processingThreadsEnabled) throws Exception {
        internalStreamsBuilder.stream(Collections.singleton("topic"), consumed)
            .groupByKey()
            .count(Materialized.as("count"));
        internalStreamsBuilder.buildAndOptimizeTopology();

        thread = createStreamThread("clientId", new MockTime(1), processingThreadsEnabled);
        final MockConsumer<byte[], byte[]> mockConsumer = (MockConsumer<byte[], byte[]>) thread.mainConsumer();
        final MockConsumer<byte[], byte[]> mockRestoreConsumer = (MockConsumer<byte[], byte[]>) thread.restoreConsumer();
        final MockAdminClient mockAdminClient = (MockAdminClient) thread.adminClient();

        final TopicPartition topicPartition = new TopicPartition("topic", 0);
        final Set<TopicPartition> topicPartitionSet = Collections.singleton(topicPartition);

        final Map<TaskId, Set<TopicPartition>> activeTasks = new HashMap<>();
        final TaskId task0 = new TaskId(0, 0);
        activeTasks.put(task0, topicPartitionSet);

        thread.taskManager().handleAssignment(activeTasks, emptyMap());

        mockConsumer.updatePartitions(
            "topic",
            Collections.singletonList(
                new PartitionInfo(
                    "topic",
                    0,
                    null,
                    new Node[0],
                    new Node[0]
                )
            )
        );
        mockConsumer.updateBeginningOffsets(Collections.singletonMap(topicPartition, 0L));
        mockConsumer.subscribe(Set.of(topicPartition.topic()));
        mockConsumer.rebalance(Collections.singleton(topicPartition));

        mockRestoreConsumer.updatePartitions(
            "stream-thread-test-count-changelog",
            Collections.singletonList(
                new PartitionInfo(
                    "stream-thread-test-count-changelog",
                    0,
                    null,
                    new Node[0],
                    new Node[0]
                )
            )
        );

        final TopicPartition changelogPartition = new TopicPartition("stream-thread-test-count-changelog", 0);
        final Set<TopicPartition> changelogPartitionSet = Collections.singleton(changelogPartition);
        mockRestoreConsumer.updateBeginningOffsets(Collections.singletonMap(changelogPartition, 0L));
        mockAdminClient.updateEndOffsets(Collections.singletonMap(changelogPartition, 2L));

        mockConsumer.schedulePollTask(() -> {
            thread.setState(StreamThread.State.PARTITIONS_REVOKED);
            thread.rebalanceListener().onPartitionsAssigned(topicPartitionSet, rebalanceConsumer);
        });

        thread.start();

        TestUtils.waitForCondition(
            () -> mockRestoreConsumer.assignment().size() == 1,
            "Never got the assignment");

        mockRestoreConsumer.addRecord(new ConsumerRecord<>(
            "stream-thread-test-count-changelog",
            0,
            0L,
            "K1".getBytes(),
            "V1".getBytes()));

        TestUtils.waitForCondition(
            () -> mockRestoreConsumer.position(changelogPartition) == 1L,
            "Never restore first record");

        mockRestoreConsumer.setPollException(new InvalidOffsetException("Try Again!") {
            @Override
            public Set<TopicPartition> partitions() {
                return changelogPartitionSet;
            }
        });

        // after handling the exception and reviving the task, with the state updater the changelog topic is
        // registered again with the changelog reader
        TestUtils.waitForCondition(
            () -> mockRestoreConsumer.assignment().size() == 1,
            "Never got the assignment");

        // after handling the exception and reviving the task, the position
        // should be reset to the beginning.
        TestUtils.waitForCondition(
            () -> mockRestoreConsumer.position(changelogPartition) == 0L,
            "Never restore first record");

        mockRestoreConsumer.addRecord(new ConsumerRecord<>(
            "stream-thread-test-count-changelog",
            0,
            0L,
            "K1".getBytes(),
            "V1".getBytes()));
        mockRestoreConsumer.addRecord(new ConsumerRecord<>(
            "stream-thread-test-count-changelog",
            0,
            1L,
            "K2".getBytes(),
            "V2".getBytes()));

        TestUtils.waitForCondition(
            () -> mockRestoreConsumer.assignment().isEmpty(),
            "Never got the assignment");
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void shouldLogAndRecordSkippedMetricForDeserializationException(final boolean processingThreadsEnabled) {
        internalTopologyBuilder.addSource(null, "source1", null, null, null, topic1);

        final Properties properties = configProps(false, processingThreadsEnabled);
        properties.setProperty(
            StreamsConfig.DESERIALIZATION_EXCEPTION_HANDLER_CLASS_CONFIG,
            LogAndContinueExceptionHandler.class.getName()
        );
        properties.setProperty(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.Integer().getClass().getName());
        thread = createStreamThread(CLIENT_ID, new StreamsConfig(properties));

        thread.setState(StreamThread.State.STARTING);
        thread.taskManager().init();
        thread.setState(StreamThread.State.PARTITIONS_REVOKED);

        final TaskId task1 = new TaskId(0, t1p1.partition());
        final Set<TopicPartition> assignedPartitions = Collections.singleton(t1p1);
        thread.taskManager().handleAssignment(
            Collections.singletonMap(task1, assignedPartitions),
            emptyMap());

        final MockConsumer<byte[], byte[]> mockConsumer = (MockConsumer<byte[], byte[]>) thread.mainConsumer();
        mockConsumer.assign(Collections.singleton(t1p1));
        mockConsumer.updateBeginningOffsets(Collections.singletonMap(t1p1, 0L));
        thread.rebalanceListener().onPartitionsAssigned(assignedPartitions, rebalanceConsumer);
        runOnce(processingThreadsEnabled);

        long offset = -1;
        mockConsumer.addRecord(new ConsumerRecord<>(
            t1p1.topic(),
            t1p1.partition(),
            ++offset,
            -1,
            TimestampType.CREATE_TIME,
            -1,
            -1,
            new byte[0],
            "I am not an integer.".getBytes(),
            new RecordHeaders(),
            Optional.empty()));
        mockConsumer.addRecord(new ConsumerRecord<>(
            t1p1.topic(),
            t1p1.partition(),
            ++offset,
            -1,
            TimestampType.CREATE_TIME,
            -1,
            -1,
            new byte[0],
            "I am not an integer.".getBytes(),
            new RecordHeaders(),
            Optional.empty()));

        try (final LogCaptureAppender appender = LogCaptureAppender.createAndRegister(RecordDeserializer.class)) {
            runOnce(processingThreadsEnabled);

            final List<String> strings = appender.getMessages();
            assertTrue(strings.contains("stream-thread [" + Thread.currentThread().getName() + "] task [0_1]" +
                " Skipping record due to deserialization error. topic=[topic1] partition=[1] offset=[0]"));
            assertTrue(strings.contains("stream-thread [" + Thread.currentThread().getName() + "] task [0_1]" +
                " Skipping record due to deserialization error. topic=[topic1] partition=[1] offset=[1]"));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void shouldThrowTaskMigratedExceptionHandlingTaskLost(final boolean processingThreadsEnabled) {
        final StreamsConfig config = new StreamsConfig(configProps(false, processingThreadsEnabled));
        final Set<TopicPartition> assignedPartitions = Collections.singleton(t1p1);

        final TaskManager taskManager = mockTaskManager();
        final MockConsumer<byte[], byte[]> consumer = new MockConsumer<>(AutoOffsetResetStrategy.LATEST.name());
        consumer.assign(assignedPartitions);
        consumer.updateBeginningOffsets(Collections.singletonMap(t1p1, 0L));
        consumer.updateEndOffsets(Collections.singletonMap(t1p1, 10L));

        doThrow(new TaskMigratedException("Task lost exception", new RuntimeException())).when(taskManager).handleLostAll();

        final TopologyMetadata topologyMetadata = new TopologyMetadata(internalTopologyBuilder, config);
        topologyMetadata.buildAndRewriteTopology();
        thread = buildStreamThread(consumer, taskManager, config, topologyMetadata)
            .updateThreadMetadata(adminClientId(CLIENT_ID));

        consumer.schedulePollTask(() -> {
            thread.setState(StreamThread.State.PARTITIONS_REVOKED);
            thread.rebalanceListener().onPartitionsLost(assignedPartitions, rebalanceConsumer);
        });

        thread.setState(StreamThread.State.STARTING);
        assertThrows(TaskMigratedException.class, () -> runOnce(processingThreadsEnabled));
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void shouldThrowTaskMigratedExceptionHandlingRevocation(final boolean processingThreadsEnabled) {
        final StreamsConfig config = new StreamsConfig(configProps(false, processingThreadsEnabled));
        final Set<TopicPartition> assignedPartitions = Collections.singleton(t1p1);

        final TaskManager taskManager = mockTaskManager();
        final MockConsumer<byte[], byte[]> consumer = new MockConsumer<>(AutoOffsetResetStrategy.LATEST.name());
        consumer.assign(assignedPartitions);
        consumer.updateBeginningOffsets(Collections.singletonMap(t1p1, 0L));
        consumer.updateEndOffsets(Collections.singletonMap(t1p1, 10L));

        doThrow(new TaskMigratedException("Revocation non fatal exception", new RuntimeException())).when(taskManager).handleRevocation(assignedPartitions);

        final TopologyMetadata topologyMetadata = new TopologyMetadata(internalTopologyBuilder, config);
        topologyMetadata.buildAndRewriteTopology();
        thread = buildStreamThread(consumer, taskManager, config, topologyMetadata)
            .updateThreadMetadata(adminClientId(CLIENT_ID));

        consumer.schedulePollTask(() -> {
            thread.setState(StreamThread.State.PARTITIONS_REVOKED);
            thread.rebalanceListener().onPartitionsRevoked(assignedPartitions, rebalanceConsumer);
        });

        thread.setState(StreamThread.State.STARTING);
        assertThrows(TaskMigratedException.class, () -> runOnce(processingThreadsEnabled));
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    @SuppressWarnings("unchecked")
    public void shouldCatchHandleCorruptionOnTaskCorruptedExceptionPath(final boolean processingThreadsEnabled) {
        final StreamsConfig config = new StreamsConfig(configProps(false, processingThreadsEnabled));
        final TaskManager taskManager = mockTaskManager();
        final Consumer<byte[], byte[]> consumer = mock(Consumer.class);
        final ConsumerGroupMetadata consumerGroupMetadata = mock(ConsumerGroupMetadata.class);
        when(consumer.groupMetadata()).thenReturn(consumerGroupMetadata);
        when(consumerGroupMetadata.groupInstanceId()).thenReturn(Optional.empty());
        final TaskId taskId1 = new TaskId(0, 0);

        final Set<TaskId> corruptedTasks = singleton(taskId1);

        when(taskManager.handleCorruption(corruptedTasks)).thenReturn(true);

        final StreamsMetricsImpl streamsMetrics =
            new StreamsMetricsImpl(metrics, CLIENT_ID, mockTime);
        final TopologyMetadata topologyMetadata = new TopologyMetadata(internalTopologyBuilder, config);
        topologyMetadata.buildAndRewriteTopology();
        thread = new StreamThread(
            mockTime,
            config,
            null,
            consumer,
            consumer,
            changelogReader,
            null,
            taskManager,
            null,
            streamsMetrics,
            topologyMetadata,
            PROCESS_ID,
            CLIENT_ID,
            new LogContext(""),
            new AtomicInteger(),
            new AtomicLong(Long.MAX_VALUE),
            null,
            HANDLER,
            null,
            Long.MAX_VALUE,
            Optional.empty(),
            null,
            null,
            -1L
        ) {
            @Override
            void runOnceWithProcessingThreads() {
                setState(State.PENDING_SHUTDOWN);
                throw new TaskCorruptedException(corruptedTasks);
            }
            @Override
            void runOnceWithoutProcessingThreads() {
                setState(State.PENDING_SHUTDOWN);
                throw new TaskCorruptedException(corruptedTasks);
            }
        }.updateThreadMetadata(adminClientId(CLIENT_ID));

        thread.run();

        verify(consumer).setRebalanceListener(any());
        verify(consumer).subscribe((Collection<String>) any());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    @SuppressWarnings("unchecked")
    public void shouldCatchTimeoutExceptionFromHandleCorruptionAndInvokeExceptionHandler(final boolean processingThreadsEnabled) {
        final StreamsConfig config = new StreamsConfig(configProps(false, processingThreadsEnabled));
        final TaskManager taskManager = mockTaskManager();
        final Consumer<byte[], byte[]> consumer = mock(Consumer.class);
        final ConsumerGroupMetadata consumerGroupMetadata = mock(ConsumerGroupMetadata.class);
        when(consumer.groupMetadata()).thenReturn(consumerGroupMetadata);
        when(consumerGroupMetadata.groupInstanceId()).thenReturn(Optional.empty());
        final TaskId taskId1 = new TaskId(0, 0);

        final Set<TaskId> corruptedTasks = singleton(taskId1);

        doThrow(new TimeoutException()).when(taskManager).handleCorruption(corruptedTasks);

        final StreamsMetricsImpl streamsMetrics =
            new StreamsMetricsImpl(metrics, CLIENT_ID, mockTime);
        final TopologyMetadata topologyMetadata = new TopologyMetadata(internalTopologyBuilder, config);
        topologyMetadata.buildAndRewriteTopology();
        thread = new StreamThread(
            mockTime,
            config,
            null,
            consumer,
            consumer,
            changelogReader,
            null,
            taskManager,
            null,
            streamsMetrics,
            topologyMetadata,
            PROCESS_ID,
            CLIENT_ID,
            new LogContext(""),
            new AtomicInteger(),
            new AtomicLong(Long.MAX_VALUE),
            null,
            HANDLER,
            null,
            Long.MAX_VALUE,
            Optional.empty(),
            null,
            null,
            -1L
        ) {
            @Override
            void runOnceWithProcessingThreads() {
                setState(State.PENDING_SHUTDOWN);
                throw new TaskCorruptedException(corruptedTasks);
            }
            @Override
            void runOnceWithoutProcessingThreads() {
                setState(State.PENDING_SHUTDOWN);
                throw new TaskCorruptedException(corruptedTasks);
            }
        }.updateThreadMetadata(adminClientId(CLIENT_ID));

        final AtomicBoolean exceptionHandlerInvoked = new AtomicBoolean(false);

        thread.setStreamsUncaughtExceptionHandler(e -> exceptionHandlerInvoked.set(true));
        thread.run();

        assertTrue(exceptionHandlerInvoked.get());

        verify(consumer).setRebalanceListener(any());
        verify(consumer).subscribe((Collection<String>) any());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    @SuppressWarnings("unchecked")
    public void shouldCatchTaskMigratedExceptionOnOnTaskCorruptedExceptionPath(final boolean processingThreadsEnabled) {
        final StreamsConfig config = new StreamsConfig(configProps(false, processingThreadsEnabled));
        final TaskManager taskManager = mockTaskManager();
        final Consumer<byte[], byte[]> consumer = mock(Consumer.class);
        final ConsumerGroupMetadata consumerGroupMetadata = mock(ConsumerGroupMetadata.class);
        when(consumer.groupMetadata()).thenReturn(consumerGroupMetadata);
        when(consumerGroupMetadata.groupInstanceId()).thenReturn(Optional.empty());
        final TaskId taskId1 = new TaskId(0, 0);

        final Set<TaskId> corruptedTasks = singleton(taskId1);

        doThrow(new TaskMigratedException("Task migrated",
                new RuntimeException("non-corrupted task migrated"))).when(taskManager).handleCorruption(corruptedTasks);

        doNothing().when(taskManager).handleLostAll();

        final StreamsMetricsImpl streamsMetrics =
            new StreamsMetricsImpl(metrics, CLIENT_ID, mockTime);
        final TopologyMetadata topologyMetadata = new TopologyMetadata(internalTopologyBuilder, config);
        topologyMetadata.buildAndRewriteTopology();
        thread = new StreamThread(
            mockTime,
            config,
            null,
            consumer,
            consumer,
            changelogReader,
            null,
            taskManager,
            null,
            streamsMetrics,
            topologyMetadata,
            PROCESS_ID,
            CLIENT_ID,
            new LogContext(""),
            new AtomicInteger(),
            new AtomicLong(Long.MAX_VALUE),
            null,
            HANDLER,
            null,
            Long.MAX_VALUE,
            Optional.empty(),
            null,
            null,
            -1L
        ) {
            @Override
            void runOnceWithProcessingThreads() {
                setState(State.PENDING_SHUTDOWN);
                throw new TaskCorruptedException(corruptedTasks);
            }
            @Override
            void runOnceWithoutProcessingThreads() {
                setState(State.PENDING_SHUTDOWN);
                throw new TaskCorruptedException(corruptedTasks);
            }
        }.updateThreadMetadata(adminClientId(CLIENT_ID));

        thread.setState(StreamThread.State.STARTING);
        thread.runLoop();

        verify(consumer, times(2)).setRebalanceListener(any());
        verify(consumer, times(2)).subscribe((Collection<String>) any());
        verify(consumer).unsubscribe();
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    @SuppressWarnings("unchecked")
    public void shouldEnforceRebalanceWhenTaskCorruptedExceptionIsThrownForAnActiveTask(final boolean processingThreadsEnabled) {
        final StreamsConfig config = new StreamsConfig(configProps(true, processingThreadsEnabled));
        final TaskManager taskManager = mockTaskManager();
        final Consumer<byte[], byte[]> consumer = mock(Consumer.class);
        final ConsumerGroupMetadata consumerGroupMetadata = mock(ConsumerGroupMetadata.class);
        when(consumer.groupMetadata()).thenReturn(consumerGroupMetadata);
        when(consumerGroupMetadata.groupInstanceId()).thenReturn(Optional.empty());

        final TaskId taskId1 = new TaskId(0, 0);

        final Set<TaskId> corruptedTasks = singleton(taskId1);

        when(taskManager.handleCorruption(corruptedTasks)).thenReturn(true);

        doNothing().when(consumer).enforceRebalance("Active tasks corrupted");

        final StreamsMetricsImpl streamsMetrics =
            new StreamsMetricsImpl(metrics, CLIENT_ID, mockTime);
        final TopologyMetadata topologyMetadata = new TopologyMetadata(internalTopologyBuilder, config);
        topologyMetadata.buildAndRewriteTopology();
        thread = new StreamThread(
            mockTime,
            config,
            null,
            consumer,
            consumer,
            changelogReader,
            null,
            taskManager,
            null,
            streamsMetrics,
            topologyMetadata,
            PROCESS_ID,
            CLIENT_ID,
            new LogContext(""),
            new AtomicInteger(),
            new AtomicLong(Long.MAX_VALUE),
            null,
            HANDLER,
            null,
            Long.MAX_VALUE,
            Optional.empty(),
            null,
            null,
            -1L
        ) {
            @Override
            void runOnceWithProcessingThreads() {
                setState(State.PENDING_SHUTDOWN);
                throw new TaskCorruptedException(corruptedTasks);
            }
            @Override
            void runOnceWithoutProcessingThreads() {
                setState(State.PENDING_SHUTDOWN);
                throw new TaskCorruptedException(corruptedTasks);
            }
        }.updateThreadMetadata(adminClientId(CLIENT_ID));

        thread.setState(StreamThread.State.STARTING);
        thread.runLoop();

        verify(consumer).setRebalanceListener(any());
        verify(consumer).subscribe((Collection<String>) any());
        verify(consumer).enforceRebalance("Active tasks corrupted");
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    @SuppressWarnings("unchecked")
    public void shouldNotEnforceRebalanceOnTaskCorruptedExceptionUnderStreamsProtocol(final boolean processingThreadsEnabled) {
        final StreamsConfig config = new StreamsConfig(configProps(true, processingThreadsEnabled));
        final TaskManager taskManager = mockTaskManager();
        // The Streams group protocol requires the main consumer to be an AsyncKafkaConsumer (see subscribeConsumer).
        final Consumer<byte[], byte[]> consumer = mock(AsyncKafkaConsumer.class);
        final ConsumerGroupMetadata consumerGroupMetadata = mock(ConsumerGroupMetadata.class);
        when(consumer.groupMetadata()).thenReturn(consumerGroupMetadata);
        when(consumerGroupMetadata.groupInstanceId()).thenReturn(Optional.empty());

        final TaskId taskId1 = new TaskId(0, 0);
        final Set<TaskId> corruptedTasks = singleton(taskId1);
        when(taskManager.handleCorruption(corruptedTasks)).thenReturn(true);

        final StreamsRebalanceData streamsRebalanceData = new StreamsRebalanceData(
            UUID.randomUUID(),
            Optional.empty(),
            Optional.empty(),
            Map.of(),
            Map.of(),
            () -> StreamsRebalanceData.TaskOffsetSums.EMPTY
        );

        final StreamsMetricsImpl streamsMetrics =
            new StreamsMetricsImpl(metrics, CLIENT_ID, mockTime);
        final TopologyMetadata topologyMetadata = new TopologyMetadata(internalTopologyBuilder, config);
        topologyMetadata.buildAndRewriteTopology();
        thread = new StreamThread(
            mockTime,
            config,
            null,
            consumer,
            consumer,
            changelogReader,
            null,
            taskManager,
            null,
            streamsMetrics,
            topologyMetadata,
            PROCESS_ID,
            CLIENT_ID,
            new LogContext(""),
            new AtomicInteger(),
            new AtomicLong(Long.MAX_VALUE),
            null,
            HANDLER,
            null,
            Long.MAX_VALUE,
            Optional.of(streamsRebalanceData),
            null,
            null,
            -1L
        ) {
            @Override
            void runOnceWithProcessingThreads() {
                setState(State.PENDING_SHUTDOWN);
                throw new TaskCorruptedException(corruptedTasks);
            }
            @Override
            void runOnceWithoutProcessingThreads() {
                setState(State.PENDING_SHUTDOWN);
                throw new TaskCorruptedException(corruptedTasks);
            }
        }.updateThreadMetadata(adminClientId(CLIENT_ID));

        thread.setState(StreamThread.State.STARTING);
        thread.runLoop();

        // Under the Streams group protocol the corrupted task is recovered locally and any HA failover
        // is driven by the broker, so the client must not enforce a rebalance (it is unsupported).
        verify(taskManager).handleCorruption(corruptedTasks);
        verify(consumer, never()).enforceRebalance(anyString());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    @SuppressWarnings("unchecked")
    public void shouldNotEnforceRebalanceWhenTaskCorruptedExceptionIsThrownForAnInactiveTask(final boolean processingThreadsEnabled) {
        final StreamsConfig config = new StreamsConfig(configProps(true, processingThreadsEnabled));
        final TaskManager taskManager = mockTaskManager();
        final Consumer<byte[], byte[]> consumer = mock(Consumer.class);
        final ConsumerGroupMetadata consumerGroupMetadata = mock(ConsumerGroupMetadata.class);
        when(consumer.groupMetadata()).thenReturn(consumerGroupMetadata);
        when(consumerGroupMetadata.groupInstanceId()).thenReturn(Optional.empty());

        final TaskId taskId1 = new TaskId(0, 0);

        final Set<TaskId> corruptedTasks = singleton(taskId1);

        when(taskManager.handleCorruption(corruptedTasks)).thenReturn(false);

        final StreamsMetricsImpl streamsMetrics =
            new StreamsMetricsImpl(metrics, CLIENT_ID, mockTime);
        final TopologyMetadata topologyMetadata = new TopologyMetadata(internalTopologyBuilder, config);
        topologyMetadata.buildAndRewriteTopology();
        thread = new StreamThread(
            mockTime,
            config,
            null,
            consumer,
            consumer,
            changelogReader,
            null,
            taskManager,
            null,
            streamsMetrics,
            topologyMetadata,
            PROCESS_ID,
            CLIENT_ID,
            new LogContext(""),
            new AtomicInteger(),
            new AtomicLong(Long.MAX_VALUE),
            null,
            HANDLER,
            null,
            Long.MAX_VALUE,
            Optional.empty(),
            null,
            null,
            -1L
        ) {
            @Override
            void runOnceWithProcessingThreads() {
                setState(State.PENDING_SHUTDOWN);
                throw new TaskCorruptedException(corruptedTasks);
            }
            @Override
            void runOnceWithoutProcessingThreads() {
                setState(State.PENDING_SHUTDOWN);
                throw new TaskCorruptedException(corruptedTasks);
            }
        }.updateThreadMetadata(adminClientId(CLIENT_ID));

        thread.setState(StreamThread.State.STARTING);
        thread.runLoop();

        verify(consumer).setRebalanceListener(any());
        verify(consumer).subscribe((Collection<String>) any());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void shouldNotCommitNonRunningNonRestoringTasks(final boolean processingThreadsEnabled) {
        final StreamsConfig config = new StreamsConfig(configProps(false, processingThreadsEnabled));
        final TaskManager taskManager = mockTaskManager();
        final ConsumerGroupMetadata consumerGroupMetadata = mock(ConsumerGroupMetadata.class);
        when(consumer.groupMetadata()).thenReturn(consumerGroupMetadata);
        when(consumerGroupMetadata.groupInstanceId()).thenReturn(Optional.empty());
        final Task task1 = mock(Task.class);
        final Task task2 = mock(Task.class);
        final Task task3 = mock(Task.class);

        final TaskId taskId1 = new TaskId(0, 1);
        final TaskId taskId2 = new TaskId(0, 2);
        final TaskId taskId3 = new TaskId(0, 3);

        when(task1.state()).thenReturn(Task.State.RUNNING);
        when(task2.state()).thenReturn(Task.State.RESTORING);
        when(task3.state()).thenReturn(Task.State.CREATED);

        when(taskManager.allRunningTasks()).thenReturn(mkMap(
            mkEntry(taskId1, task1),
            mkEntry(taskId2, task2),
            mkEntry(taskId3, task3)
        ));

        // expect not to try and commit task3, because it's not running.
        when(taskManager.commit(Set.of(task1, task2))).thenReturn(2);

        final TopologyMetadata topologyMetadata = new TopologyMetadata(internalTopologyBuilder, config);
        topologyMetadata.buildAndRewriteTopology();
        thread = buildStreamThread(consumer, taskManager, config, topologyMetadata);

        thread.setNow(mockTime.milliseconds());
        thread.maybeCommit();

        verify(taskManager).commit(Set.of(task1, task2));
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void shouldLogAndRecordSkippedRecordsForInvalidTimestamps(final boolean processingThreadsEnabled) throws Exception {

        internalTopologyBuilder.addSource(null, "source1", null, null, null, topic1);

        final Properties properties = configProps(false, processingThreadsEnabled);
        properties.setProperty(
            StreamsConfig.DEFAULT_TIMESTAMP_EXTRACTOR_CLASS_CONFIG,
            LogAndSkipOnInvalidTimestamp.class.getName()
        );
        final StreamsConfig config = new StreamsConfig(properties);
        thread = createStreamThread(CLIENT_ID, config);

        thread.setState(StreamThread.State.STARTING);
        thread.taskManager().init();
        thread.setState(StreamThread.State.PARTITIONS_REVOKED);

        final TaskId task1 = new TaskId(0, t1p1.partition());
        final Set<TopicPartition> assignedPartitions = Collections.singleton(t1p1);
        thread.taskManager().handleAssignment(
            Collections.singletonMap(
                task1,
                assignedPartitions),
            emptyMap());

        final MockConsumer<byte[], byte[]> mockConsumer = (MockConsumer<byte[], byte[]>) thread.mainConsumer();
        mockConsumer.assign(Collections.singleton(t1p1));
        mockConsumer.updateBeginningOffsets(Collections.singletonMap(t1p1, 0L));
        thread.rebalanceListener().onPartitionsAssigned(assignedPartitions, rebalanceConsumer);
        runOnce(processingThreadsEnabled);

        try (final LogCaptureAppender appender = LogCaptureAppender.createAndRegister(RecordQueue.class)) {
            long offset = -1;
            addRecord(mockConsumer, ++offset);
            addRecord(mockConsumer, ++offset);
            runOnce(processingThreadsEnabled);

            if (processingThreadsEnabled) {
                waitForCommit(mockConsumer, offset + 1);
            }

            addRecord(mockConsumer, ++offset);
            addRecord(mockConsumer, ++offset);
            addRecord(mockConsumer, ++offset);
            addRecord(mockConsumer, ++offset);
            runOnce(processingThreadsEnabled);

            if (processingThreadsEnabled) {
                waitForCommit(mockConsumer, offset + 1);
            }

            addRecord(mockConsumer, ++offset, 1L);
            addRecord(mockConsumer, ++offset, 1L);
            runOnce(processingThreadsEnabled);

            final List<String> strings = appender.getMessages();

            final String threadTaskPrefix = "stream-thread [" + Thread.currentThread().getName() + "] task [0_1] ";
            assertTrue(strings.contains(
                threadTaskPrefix + "Skipping record due to negative extracted timestamp. " +
                    "topic=[topic1] partition=[1] offset=[0] extractedTimestamp=[-1] " +
                    "extractor=[org.apache.kafka.streams.processor.LogAndSkipOnInvalidTimestamp]"
            ));
            assertTrue(strings.contains(
                threadTaskPrefix + "Skipping record due to negative extracted timestamp. " +
                    "topic=[topic1] partition=[1] offset=[1] extractedTimestamp=[-1] " +
                    "extractor=[org.apache.kafka.streams.processor.LogAndSkipOnInvalidTimestamp]"
            ));
            assertTrue(strings.contains(
                threadTaskPrefix + "Skipping record due to negative extracted timestamp. " +
                    "topic=[topic1] partition=[1] offset=[2] extractedTimestamp=[-1] " +
                    "extractor=[org.apache.kafka.streams.processor.LogAndSkipOnInvalidTimestamp]"
            ));
            assertTrue(strings.contains(
                threadTaskPrefix + "Skipping record due to negative extracted timestamp. " +
                    "topic=[topic1] partition=[1] offset=[3] extractedTimestamp=[-1] " +
                    "extractor=[org.apache.kafka.streams.processor.LogAndSkipOnInvalidTimestamp]"
            ));
            assertTrue(strings.contains(
                threadTaskPrefix + "Skipping record due to negative extracted timestamp. " +
                    "topic=[topic1] partition=[1] offset=[4] extractedTimestamp=[-1] " +
                    "extractor=[org.apache.kafka.streams.processor.LogAndSkipOnInvalidTimestamp]"
            ));
            assertTrue(strings.contains(
                threadTaskPrefix + "Skipping record due to negative extracted timestamp. " +
                    "topic=[topic1] partition=[1] offset=[5] extractedTimestamp=[-1] " +
                    "extractor=[org.apache.kafka.streams.processor.LogAndSkipOnInvalidTimestamp]"
            ));
        }
    }

    private void waitForCommit(final MockConsumer<byte[], byte[]> mockConsumer, final long expectedOffset) throws Exception {
        waitForCondition(() -> {
                mockTime.sleep(10L);
                runOnce(true);
                final Map<TopicPartition, OffsetAndMetadata> committed = mockConsumer.committed(Collections.singleton(t1p1));
                return !committed.isEmpty() && committed.get(t1p1).offset() == expectedOffset;
            },
            "Never committed offset " + expectedOffset
        );

    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void shouldTransmitTaskManagerMetrics(final boolean processingThreadsEnabled) {
        final StreamsConfig config = new StreamsConfig(configProps(false, processingThreadsEnabled));
        final ConsumerGroupMetadata consumerGroupMetadata = mock(ConsumerGroupMetadata.class);
        when(consumer.groupMetadata()).thenReturn(consumerGroupMetadata);
        when(consumerGroupMetadata.groupInstanceId()).thenReturn(Optional.empty());
        final TaskManager taskManager = mockTaskManager();

        final MetricName testMetricName = new MetricName("test_metric", "", "", new HashMap<>());
        final Metric testMetric = new KafkaMetric(
            new Object(),
            testMetricName,
            (Measurable) (c, now) -> 0,
            null,
            new MockTime());
        final Map<MetricName, Metric> dummyProducerMetrics = singletonMap(testMetricName, testMetric);

        when(taskManager.producerMetrics()).thenReturn(dummyProducerMetrics);

        final TopologyMetadata topologyMetadata = new TopologyMetadata(internalTopologyBuilder, config);
        topologyMetadata.buildAndRewriteTopology();
        thread = buildStreamThread(consumer, taskManager, config, topologyMetadata);

        assertEquals(dummyProducerMetrics, thread.producerMetrics());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void shouldConstructAdminMetrics(final boolean processingThreadsEnabled) {
        final StreamsConfig config = new StreamsConfig(configProps(false, processingThreadsEnabled));
        final Node broker1 = new Node(0, "dummyHost-1", 1234);
        final Node broker2 = new Node(1, "dummyHost-2", 1234);
        final List<Node> cluster = Arrays.asList(broker1, broker2);

        final MockAdminClient adminClient = new MockAdminClient.Builder().
            brokers(cluster).clusterId(null).build();

        final ConsumerGroupMetadata consumerGroupMetadata = mock(ConsumerGroupMetadata.class);
        when(consumer.groupMetadata()).thenReturn(consumerGroupMetadata);
        when(consumerGroupMetadata.groupInstanceId()).thenReturn(Optional.empty());
        final TaskManager taskManager = mockTaskManager();

        final StreamsMetricsImpl streamsMetrics =
            new StreamsMetricsImpl(metrics, CLIENT_ID, mockTime);
        final TopologyMetadata topologyMetadata = new TopologyMetadata(internalTopologyBuilder, config);
        topologyMetadata.buildAndRewriteTopology();
        thread = new StreamThread(
            mockTime,
            config,
            adminClient,
            consumer,
            consumer,
            changelogReader,
            null,
            taskManager,
            null,
            streamsMetrics,
            topologyMetadata,
            PROCESS_ID,
            CLIENT_ID,
            new LogContext(""),
            new AtomicInteger(),
            new AtomicLong(Long.MAX_VALUE),
            null,
            HANDLER,
            null,
            Long.MAX_VALUE,
            Optional.empty(),
            null,
            null,
            -1L
        );
        final MetricName testMetricName = new MetricName("test_metric", "", "", new HashMap<>());
        final Metric testMetric = new KafkaMetric(
            new Object(),
            testMetricName,
            (Measurable) (c, now) -> 0,
            null,
            new MockTime());

        adminClient.setMockMetrics(testMetricName, testMetric);
        final Map<MetricName, Metric> adminClientMetrics = thread.adminClientMetrics();
        assertEquals(testMetricName, adminClientMetrics.get(testMetricName).metricName());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void shouldNotRecordFailedStreamThread(final boolean processingThreadsEnabled) {
        runAndVerifyFailedStreamThreadRecording(false, processingThreadsEnabled);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void shouldRecordFailedStreamThread(final boolean processingThreadsEnabled) {
        runAndVerifyFailedStreamThreadRecording(true, processingThreadsEnabled);
    }

    public void runAndVerifyFailedStreamThreadRecording(final boolean shouldFail, final boolean processingThreadsEnabled) {
        final StreamsConfig config = new StreamsConfig(configProps(false, processingThreadsEnabled));
        final ConsumerGroupMetadata consumerGroupMetadata = mock(ConsumerGroupMetadata.class);
        when(consumer.groupMetadata()).thenReturn(consumerGroupMetadata);
        when(consumerGroupMetadata.groupInstanceId()).thenReturn(Optional.empty());
        final TaskManager taskManager = mockTaskManager();
        final StreamsMetricsImpl streamsMetrics =
            new StreamsMetricsImpl(metrics, CLIENT_ID, mockTime);
        final TopologyMetadata topologyMetadata = new TopologyMetadata(internalTopologyBuilder, config);
        topologyMetadata.buildAndRewriteTopology();
        thread = new StreamThread(
            mockTime,
            config,
            null,
            consumer,
            consumer,
            changelogReader,
            null,
            taskManager,
            null,
            streamsMetrics,
            topologyMetadata,
            PROCESS_ID,
            CLIENT_ID,
            new LogContext(""),
            new AtomicInteger(),
            new AtomicLong(Long.MAX_VALUE),
            null,
            e -> { },
            null,
            Long.MAX_VALUE,
            Optional.empty(),
            null,
            null,
            -1L
        ) {
            @Override
            void runOnceWithProcessingThreads() {
                setState(StreamThread.State.PENDING_SHUTDOWN);
                if (shouldFail) {
                    throw new StreamsException(Thread.currentThread().getName());
                }
            }
            @Override
            void runOnceWithoutProcessingThreads() {
                setState(StreamThread.State.PENDING_SHUTDOWN);
                if (shouldFail) {
                    throw new StreamsException(Thread.currentThread().getName());
                }
            }
        };
        thread.updateThreadMetadata("metadata");

        thread.run();

        final Metric failedThreads = StreamsTestUtils.getMetricByName(metrics.metrics(), "failed-stream-threads", "stream-metrics");
        assertEquals(shouldFail ? 1.0 : 0.0, failedThreads.metricValue());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void shouldCheckStateUpdater(final boolean processingThreadsEnabled) {
        final Properties streamsConfigProps = configProps(false, processingThreadsEnabled);
        thread = setUpThread(streamsConfigProps);
        final TaskManager taskManager = thread.taskManager();
        thread.setState(State.STARTING);

        runOnce(processingThreadsEnabled);

        Mockito.verify(taskManager).checkStateUpdater(anyLong(), Mockito.any());

        if (!processingThreadsEnabled) {
            Mockito.verify(taskManager).process(Mockito.anyInt(), Mockito.any());
        }
    }

    @Test
    public void shouldProcessWhileWaitingForAllTasksToResolve() {
        thread = setUpThread(configProps(false, false));
        final TaskManager taskManager = thread.taskManager();
        thread.setState(State.STARTING);
        thread.setState(State.PARTITIONS_ASSIGNED);
        thread.updateThreadMetadata("metadata");
        thread.setAllTasksResolved(false);
        when(taskManager.checkStateUpdater(anyLong(), Mockito.any())).thenReturn(true);

        runOnce(false);

        assertEquals(State.PARTITIONS_ASSIGNED, thread.state());
        verify(taskManager).checkStateUpdater(anyLong(), Mockito.any());
        verify(taskManager).process(Mockito.anyInt(), Mockito.any());

        thread.setAllTasksResolved(true);
        runOnce(false);

        assertEquals(State.RUNNING, thread.state());
    }

    @Test
    public void shouldCheckStateUpdaterInBetweenProcessCalls() {
        final Properties streamsConfigProps = configProps(false, false);
        thread = setUpThread(streamsConfigProps);
        final TaskManager taskManager = thread.taskManager();
        thread.setState(State.STARTING);
        // non-zero return of process will cause a second call to process
        when(taskManager.process(Mockito.anyInt(), Mockito.any())).thenReturn(1).thenReturn(0);

        runOnce(false);

        Mockito.verify(taskManager, times(2)).checkStateUpdater(anyLong(), Mockito.any());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void shouldUpdateLagsAfterPolling(final boolean processingThreadsEnabled) {
        final Properties streamsConfigProps = configProps(false, processingThreadsEnabled);
        thread = setUpThread(streamsConfigProps);
        thread.setState(State.STARTING);
        thread.setState(State.PARTITIONS_ASSIGNED);
        thread.updateThreadMetadata("metadata");
        thread.setState(State.RUNNING);

        runOnce(processingThreadsEnabled);

        final InOrder inOrder = Mockito.inOrder(mainConsumer, thread.taskManager());
        inOrder.verify(mainConsumer).poll(Mockito.any());
        inOrder.verify(thread.taskManager()).updateLags();
        // The offset-sum snapshot is only read by the streams-protocol heartbeat thread, so under the classic protocol
        // it is not published at all.
        verify(thread.taskManager(), never()).maybeUpdateTaskOffsetSumSnapshot();
    }


    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void shouldResumePollingForPartitionsWithAvailableSpaceBeforePolling(final boolean processingThreadsEnabled) {
        final Properties streamsConfigProps = configProps(false, processingThreadsEnabled);
        thread = setUpThread(streamsConfigProps);
        thread.setState(State.STARTING);
        thread.setState(State.PARTITIONS_ASSIGNED);

        runOnce(processingThreadsEnabled);

        final InOrder inOrder = Mockito.inOrder(thread.taskManager(), mainConsumer);
        inOrder.verify(thread.taskManager()).resumePollingForPartitionsWithAvailableSpace(Mockito.any());
        inOrder.verify(mainConsumer).poll(Mockito.any());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void shouldRespectPollTimeInPartitionsAssignedStateWithStateUpdater(final boolean processingThreadsEnabled) {
        final Properties streamsConfigProps = configProps(false, processingThreadsEnabled);
        final StreamsConfig config = new StreamsConfig(streamsConfigProps);
        final Duration pollTime = Duration.ofMillis(config.getLong(StreamsConfig.POLL_MS_CONFIG));
        thread = setUpThread(streamsConfigProps);
        thread.setState(State.STARTING);
        thread.setState(State.PARTITIONS_ASSIGNED);

        runOnce(processingThreadsEnabled);

        Mockito.verify(mainConsumer).poll(pollTime);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void shouldGetMainAndRestoreConsumerInstanceId(final boolean processingThreadsEnabled) throws Exception {
        getClientInstanceId(false, processingThreadsEnabled);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void shouldGetMainAndRestoreConsumerInstanceIdWithInternalTimeout(final boolean processingThreadsEnabled) throws Exception {
        getClientInstanceId(true, processingThreadsEnabled);
    }

    private void getClientInstanceId(final boolean injectTimeException, final boolean processingThreadsEnabled) throws Exception {
        final Uuid consumerInstanceId = Uuid.randomUuid();
        clientSupplier.consumer.setClientInstanceId(consumerInstanceId);
        if (injectTimeException) {
            clientSupplier.consumer.injectTimeoutException(1);
        }
        final Uuid restoreInstanceId = Uuid.randomUuid();
        clientSupplier.restoreConsumer.setClientInstanceId(restoreInstanceId);
        if (injectTimeException) {
            clientSupplier.restoreConsumer.injectTimeoutException(1);
        }
        final Uuid producerInstanceId = Uuid.randomUuid();
        final MockProducer<byte[], byte[]> producer = new MockProducer<>();
        producer.setClientInstanceId(producerInstanceId);
        if (injectTimeException) {
            producer.injectTimeoutException(1);
        }
        clientSupplier.prepareProducer(producer);

        thread = createStreamThread("clientId", processingThreadsEnabled);
        thread.setState(State.STARTING);
        thread.taskManager().init();

        final Map<String, KafkaFuture<Uuid>> clientInstanceIdFutures = thread.clientInstanceIds(Duration.ZERO);

        thread.maybeGetClientInstanceIds(); // triggers internal timeout; should not crash
        thread.maybeGetClientInstanceIds();

        final KafkaFuture<Uuid> mainConsumerFuture = clientInstanceIdFutures.get("clientId-StreamThread-1-consumer");
        final Uuid mainConsumerUuid = mainConsumerFuture.get();
        assertEquals(consumerInstanceId, mainConsumerUuid);

        final KafkaFuture<Uuid> restoreConsumerFuture = clientInstanceIdFutures.get("clientId-StreamThread-1-restore-consumer");
        final Uuid restoreConsumerUuid = restoreConsumerFuture.get();
        assertEquals(restoreInstanceId, restoreConsumerUuid);

        final KafkaFuture<Uuid> producerFuture = clientInstanceIdFutures.get("clientId-StreamThread-1-producer");
        final Uuid producerUuid = producerFuture.get();
        assertEquals(producerInstanceId, producerUuid);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void shouldReturnErrorIfMainConsumerInstanceIdNotInitialized(final boolean processingThreadsEnabled) {
        thread = createStreamThread("clientId", processingThreadsEnabled);
        thread.setState(State.STARTING);
        thread.taskManager().init();

        final Map<String, KafkaFuture<Uuid>> consumerFutures = thread.clientInstanceIds(Duration.ZERO);

        thread.maybeGetClientInstanceIds();

        final KafkaFuture<Uuid> future = consumerFutures.get("clientId-StreamThread-1-consumer");
        final ExecutionException error = assertThrows(ExecutionException.class, future::get);
        assertInstanceOf(UnsupportedOperationException.class, error.getCause());
        assertEquals("clientInstanceId not set", error.getCause().getMessage());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void shouldReturnErrorIfRestoreConsumerInstanceIdNotInitialized(final boolean processingThreadsEnabled) {
        thread = createStreamThread("clientId", processingThreadsEnabled);
        thread.setState(State.STARTING);
        thread.taskManager().init();

        final Map<String, KafkaFuture<Uuid>> consumerFutures = thread.clientInstanceIds(Duration.ZERO);

        thread.maybeGetClientInstanceIds();

        final KafkaFuture<Uuid> future = consumerFutures.get("clientId-StreamThread-1-restore-consumer");
        final ExecutionException error = assertThrows(ExecutionException.class, future::get);
        assertInstanceOf(UnsupportedOperationException.class, error.getCause());
        assertEquals("clientInstanceId not set", error.getCause().getMessage());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void shouldReturnErrorIfProducerInstanceIdNotInitialized(final boolean processingThreadsEnabled) {
        thread = createStreamThread("clientId", processingThreadsEnabled);
        thread.setState(State.STARTING);
        thread.taskManager().init();

        final Map<String, KafkaFuture<Uuid>> producerFutures = thread.clientInstanceIds(Duration.ZERO);

        thread.maybeGetClientInstanceIds();

        final KafkaFuture<Uuid> future = producerFutures.get("clientId-StreamThread-1-producer");
        final ExecutionException error = assertThrows(ExecutionException.class, future::get);
        assertInstanceOf(UnsupportedOperationException.class, error.getCause());
        assertEquals("clientInstanceId not set", error.getCause().getMessage());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void shouldReturnNullIfMainConsumerTelemetryDisabled(final boolean processingThreadsEnabled) throws Exception {
        clientSupplier.consumer.disableTelemetry();
        thread = createStreamThread("clientId", processingThreadsEnabled);
        thread.setState(State.STARTING);
        thread.taskManager().init();

        final Map<String, KafkaFuture<Uuid>> consumerFutures = thread.clientInstanceIds(Duration.ZERO);

        thread.maybeGetClientInstanceIds();

        final KafkaFuture<Uuid> future = consumerFutures.get("clientId-StreamThread-1-consumer");
        final Uuid clientInstanceId = future.get();
        assertNull(clientInstanceId);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void shouldReturnNullIfRestoreConsumerTelemetryDisabled(final boolean processingThreadsEnabled) throws Exception {
        clientSupplier.restoreConsumer.disableTelemetry();

        thread = createStreamThread("clientId", processingThreadsEnabled);
        thread.setState(State.STARTING);
        thread.taskManager().init();

        final Map<String, KafkaFuture<Uuid>> consumerFutures = thread.clientInstanceIds(Duration.ZERO);

        thread.maybeGetClientInstanceIds();

        final KafkaFuture<Uuid> future = consumerFutures.get("clientId-StreamThread-1-restore-consumer");
        final Uuid clientInstanceId = future.get();
        assertNull(clientInstanceId);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void shouldReturnNullIfProducerTelemetryDisabled(final boolean processingThreadsEnabled) throws Exception {
        final MockProducer<byte[], byte[]> producer = new MockProducer<>();
        producer.disableTelemetry();
        clientSupplier.prepareProducer(producer);

        thread = createStreamThread("clientId", processingThreadsEnabled);
        thread.setState(State.STARTING);
        thread.taskManager().init();

        final Map<String, KafkaFuture<Uuid>> producerFutures = thread.clientInstanceIds(Duration.ZERO);

        thread.maybeGetClientInstanceIds();

        final KafkaFuture<Uuid> future = producerFutures.get("clientId-StreamThread-1-producer");
        final Uuid clientInstanceId = future.get();
        assertNull(clientInstanceId);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void shouldTimeOutOnMainConsumerInstanceId(final boolean processingThreadsEnabled) {
        clientSupplier.consumer.setClientInstanceId(Uuid.randomUuid());
        clientSupplier.consumer.injectTimeoutException(-1);
        thread = createStreamThread("clientId", processingThreadsEnabled);
        thread.setState(State.STARTING);
        thread.taskManager().init();

        final Map<String, KafkaFuture<Uuid>> consumerFutures = thread.clientInstanceIds(Duration.ZERO);

        mockTime.sleep(1L);

        thread.maybeGetClientInstanceIds();

        final KafkaFuture<Uuid> future = consumerFutures.get("clientId-StreamThread-1-consumer");
        final ExecutionException error = assertThrows(ExecutionException.class, future::get);
        assertInstanceOf(TimeoutException.class, error.getCause());
        assertEquals("Could not retrieve main consumer client instance id.", error.getCause().getMessage());
    }


    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void shouldTimeOutOnRestoreConsumerInstanceId(final boolean processingThreadsEnabled) {
        clientSupplier.restoreConsumer.setClientInstanceId(Uuid.randomUuid());
        clientSupplier.restoreConsumer.injectTimeoutException(-1);
        thread = createStreamThread("clientId", processingThreadsEnabled);
        thread.setState(State.STARTING);
        thread.taskManager().init();

        final Map<String, KafkaFuture<Uuid>> consumerFutures = thread.clientInstanceIds(Duration.ZERO);

        mockTime.sleep(1L);

        thread.maybeGetClientInstanceIds();

        final KafkaFuture<Uuid> future = consumerFutures.get("clientId-StreamThread-1-restore-consumer");

        final ExecutionException error = assertThrows(ExecutionException.class, future::get);
        assertInstanceOf(TimeoutException.class, error.getCause());
        assertEquals("Could not retrieve restore consumer client instance id.", error.getCause().getMessage());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void shouldTimeOutOnProducerInstanceId(final boolean processingThreadsEnabled) {
        final MockProducer<byte[], byte[]> producer = new MockProducer<>();
        producer.setClientInstanceId(Uuid.randomUuid());
        producer.injectTimeoutException(-1);
        clientSupplier.prepareProducer(producer);

        thread = createStreamThread("clientId", processingThreadsEnabled);
        thread.setState(State.STARTING);
        thread.taskManager().init();

        final Map<String, KafkaFuture<Uuid>> producerFutures = thread.clientInstanceIds(Duration.ZERO);

        mockTime.sleep(1L);

        thread.maybeGetClientInstanceIds();

        final KafkaFuture<Uuid> future = producerFutures.get("clientId-StreamThread-1-producer");
        final ExecutionException error = assertThrows(ExecutionException.class, future::get);
        assertInstanceOf(TimeoutException.class, error.getCause());
        assertEquals("Could not retrieve thread producer client instance id.", error.getCause().getMessage());
    }

    @Test
    public void testStreamsRebalanceDataWithClassicProtocol() {
        final Properties props = configProps(false, false);
        props.setProperty(StreamsConfig.GROUP_PROTOCOL_CONFIG, GroupProtocol.CLASSIC.toString());
        thread = createStreamThread(CLIENT_ID, new StreamsConfig(props));
        assertTrue(thread.streamsRebalanceData().isEmpty());
    }

    @Test
    public void testStreamsRebalanceDataWithExtraCopartition() {
        final Properties props = configProps(false, false);
        props.setProperty(StreamsConfig.GROUP_PROTOCOL_CONFIG, GroupProtocol.STREAMS.toString());

        internalTopologyBuilder.addSource(null, "source1", null, null, null, topic1);

        final StreamsConfig config = new StreamsConfig(props);
        final InternalTopologyBuilder topologyBuilder = mock(InternalTopologyBuilder.class);
        when(topologyBuilder.subtopologyToTopicsInfo()).thenReturn(Map.of());
        when(topologyBuilder.copartitionGroups()).thenReturn(Set.of(Set.of("source1")));

        final StreamsMetricsImpl streamsMetrics = new StreamsMetricsImpl(
            metrics,
            APPLICATION_ID,
            mockTime
        );

        final TopologyMetadata topologyMetadata = new TopologyMetadata(topologyBuilder, config);
        topologyMetadata.buildAndRewriteTopology();

        stateDirectory = new StateDirectory(config, mockTime, true);
        final StreamsMetadataState streamsMetadataState = new StreamsMetadataState(
            new TopologyMetadata(internalTopologyBuilder, config),
            StreamsMetadataState.UNKNOWN_HOST,
            new LogContext(String.format("stream-client [%s] ", CLIENT_ID))
        );
        final IllegalStateException exception = assertThrows(IllegalStateException.class, () ->
            StreamThread.create(
                topologyMetadata,
                config,
                clientSupplier,
                clientSupplier.getAdmin(config.getAdminConfigs(CLIENT_ID)),
                PROCESS_ID,
                CLIENT_ID,
                streamsMetrics,
                mockTime,
                streamsMetadataState,
                0,
                -1L,
                Long.MAX_VALUE,
                stateDirectory,
                new MockStateRestoreListener(),
                new MockStandbyUpdateListener(),
                threadIdx,
                null,
                HANDLER
            )
        );
        assertEquals("Not all copartition groups were converted to broker topology", exception.getMessage());
    }

    @Test
    public void testStreamsRebalanceDataWithStreamsProtocol() {
        final Properties props = configProps(false, false);
        props.setProperty(StreamsConfig.GROUP_PROTOCOL_CONFIG, GroupProtocol.STREAMS.toString());
        props.setProperty(StreamsConfig.APPLICATION_SERVER_CONFIG, "localhost:1234");
        props.setProperty(StreamsConfig.REPLICATION_FACTOR_CONFIG, "1");

        internalTopologyBuilder.addSource(null, "source1", null, null, null, topic1);

        final StreamsConfig config = new StreamsConfig(props);
        final InternalTopologyBuilder topologyBuilder = mock(InternalTopologyBuilder.class);
        when(topologyBuilder.subtopologyToTopicsInfo()).thenReturn(Map.of(
            new TopologyMetadata.Subtopology(1),
            new InternalTopologyBuilder.TopicsInfo(
                Set.of("repartitionSource1"),
                Set.of("source1"),
                Map.of(
                    "repartitionSource1",
                    new RepartitionTopicConfig("repartitionSource1", Map.of(), 1, false)
                ),
                Map.of(
                    "stateChangeTopic1",
                    new RepartitionTopicConfig("stateChangeTopic1", Map.of(), 1, false)
                )
            )
        ));
        when(topologyBuilder.copartitionGroups()).thenReturn(Set.of(Set.of("source1")));
        final InternalTopologyBuilder.TopologyDescription mockDescription = mock(InternalTopologyBuilder.TopologyDescription.class);
        when(mockDescription.subtopologies()).thenReturn(Collections.emptySet());
        when(mockDescription.globalStores()).thenReturn(Collections.emptySet());
        when(topologyBuilder.describe()).thenReturn(mockDescription);

        final StreamsMetricsImpl streamsMetrics = new StreamsMetricsImpl(
            metrics,
            APPLICATION_ID,
            mockTime
        );

        final TopologyMetadata topologyMetadata = new TopologyMetadata(topologyBuilder, config);
        topologyMetadata.buildAndRewriteTopology();

        stateDirectory = new StateDirectory(config, mockTime, true);
        final StreamsMetadataState streamsMetadataState = new StreamsMetadataState(
            new TopologyMetadata(internalTopologyBuilder, config),
            StreamsMetadataState.UNKNOWN_HOST,
            new LogContext(String.format("stream-client [%s] ", CLIENT_ID))
        );
        thread = StreamThread.create(
            topologyMetadata,
            config,
            clientSupplier,
            clientSupplier.getAdmin(config.getAdminConfigs(CLIENT_ID)),
            PROCESS_ID,
            CLIENT_ID,
            streamsMetrics,
            mockTime,
            streamsMetadataState,
            0,
            -1L,
            Long.MAX_VALUE,
            stateDirectory,
            new MockStateRestoreListener(),
            new MockStandbyUpdateListener(),
            threadIdx,
            null,
            HANDLER
        );

        assertInstanceOf(AsyncKafkaConsumer.class, thread.mainConsumer());
        assertTrue(thread.streamsRebalanceData().isPresent());
        assertEquals(PROCESS_ID, thread.streamsRebalanceData().get().processId());
        assertTrue(thread.streamsRebalanceData().get().endpoint().isPresent());
        assertEquals(new StreamsRebalanceData.HostInfo("localhost", 1234),
            thread.streamsRebalanceData().get().endpoint().get());

        final Map<String, String> topicConfigs = Map.of(
            TopicConfig.SEGMENT_BYTES_CONFIG, "52428800",
            TopicConfig.MESSAGE_TIMESTAMP_TYPE_CONFIG, TimestampType.CREATE_TIME.name,
            TopicConfig.RETENTION_MS_CONFIG, "-1",
            TopicConfig.CLEANUP_POLICY_CONFIG, TopicConfig.CLEANUP_POLICY_DELETE
        );
        assertEquals(1, thread.streamsRebalanceData().get().subtopologies().size());
        final StreamsRebalanceData.Subtopology subtopology = thread.streamsRebalanceData().get().subtopologies().get("1");

        assertEquals(Set.of("source1"), subtopology.sourceTopics());
        assertEquals(Set.of("repartitionSource1"), subtopology.repartitionSinkTopics());

        assertEquals(1, subtopology.repartitionSourceTopics().size());
        assertEquals(Optional.of(1), subtopology.repartitionSourceTopics().get("repartitionSource1").numPartitions());
        assertEquals(Optional.of((short) 1), subtopology.repartitionSourceTopics().get("repartitionSource1").replicationFactor());
        assertEquals(topicConfigs, subtopology.repartitionSourceTopics().get("repartitionSource1").topicConfigs());

        assertEquals(1, subtopology.stateChangelogTopics().size());
        assertEquals(Optional.of(1), subtopology.stateChangelogTopics().get("stateChangeTopic1").numPartitions());
        assertEquals(Optional.of((short) 1), subtopology.stateChangelogTopics().get("stateChangeTopic1").replicationFactor());
        assertEquals(topicConfigs, subtopology.stateChangelogTopics().get("stateChangeTopic1").topicConfigs());

        assertEquals(1, subtopology.copartitionGroups().size());
        assertEquals(Set.of("source1"), subtopology.copartitionGroups().stream().findFirst().get());
    }

    @Test
    public void testStreamsProtocolRunOnceWithoutProcessingThreads() {
        final ConsumerGroupMetadata consumerGroupMetadata = Mockito.mock(ConsumerGroupMetadata.class);
        when(consumerGroupMetadata.groupInstanceId()).thenReturn(Optional.empty());
        when(mainConsumer.poll(Mockito.any(Duration.class))).thenReturn(new ConsumerRecords<>(Map.of(), Map.of()));
        when(mainConsumer.groupMetadata()).thenReturn(consumerGroupMetadata);
        final StreamsRebalanceData streamsRebalanceData = new StreamsRebalanceData(
            UUID.randomUUID(),
            Optional.empty(),
            Optional.empty(),
            Map.of(),
            Map.of(),
            () -> StreamsRebalanceData.TaskOffsetSums.EMPTY
        );
        final Runnable shutdownErrorHook = mock(Runnable.class);

        final Properties props = configProps(false, false);
        final StreamsMetadataState streamsMetadataState = new StreamsMetadataState(
                new TopologyMetadata(internalTopologyBuilder, new StreamsConfig(props)),
                StreamsMetadataState.UNKNOWN_HOST,
                new LogContext(String.format("stream-client [%s] ", CLIENT_ID))
        );
        final StreamsConfig config = new StreamsConfig(props);
        thread = new StreamThread(
            new MockTime(1),
            config,
            null,
            mainConsumer,
            consumer,
            changelogReader,
            null,
            mockTaskManager(),
            null,
            new StreamsMetricsImpl(metrics, CLIENT_ID, mockTime),
            new TopologyMetadata(internalTopologyBuilder, config),
            PROCESS_ID,
            CLIENT_ID,
            new LogContext(""),
            null,
            new AtomicLong(Long.MAX_VALUE),
            shutdownErrorHook,
            HANDLER,
            null,
            Long.MAX_VALUE,
            Optional.of(streamsRebalanceData),
            streamsMetadataState,
            null,
            -1L
        ).updateThreadMetadata(adminClientId(CLIENT_ID));

        thread.setState(State.STARTING);
        thread.runOnceWithoutProcessingThreads();
        verify(shutdownErrorHook, never()).run();

        streamsRebalanceData.setStatuses(List.of(
            new StreamsGroupHeartbeatResponseData.Status()
                .setStatusCode(StreamsGroupHeartbeatResponse.Status.SHUTDOWN_APPLICATION.code())
                .setStatusDetail("Shutdown requested")
        ));
        thread.runOnceWithoutProcessingThreads();
        verify(shutdownErrorHook).run();
    }

    @Test
    public void shouldNotEnforceRebalanceOnShutdownRequestUnderStreamsProtocol() {
        final ConsumerGroupMetadata consumerGroupMetadata = Mockito.mock(ConsumerGroupMetadata.class);
        when(consumerGroupMetadata.groupInstanceId()).thenReturn(Optional.empty());
        when(mainConsumer.groupMetadata()).thenReturn(consumerGroupMetadata);
        final StreamsRebalanceData streamsRebalanceData = new StreamsRebalanceData(
            UUID.randomUUID(),
            Optional.empty(),
            Optional.empty(),
            Map.of(),
            Map.of(),
            () -> StreamsRebalanceData.TaskOffsetSums.EMPTY
        );

        final Properties props = configProps(false, false);
        final StreamsMetadataState streamsMetadataState = new StreamsMetadataState(
            new TopologyMetadata(internalTopologyBuilder, new StreamsConfig(props)),
            StreamsMetadataState.UNKNOWN_HOST,
            new LogContext(String.format("stream-client [%s] ", CLIENT_ID))
        );
        final StreamsConfig config = new StreamsConfig(props);
        thread = new StreamThread(
            new MockTime(1),
            config,
            null,
            mainConsumer,
            consumer,
            changelogReader,
            null,
            mockTaskManager(),
            null,
            new StreamsMetricsImpl(metrics, CLIENT_ID, mockTime),
            new TopologyMetadata(internalTopologyBuilder, config),
            PROCESS_ID,
            CLIENT_ID,
            new LogContext(""),
            new AtomicInteger(),
            new AtomicLong(Long.MAX_VALUE),
            mock(Runnable.class),
            HANDLER,
            null,
            Long.MAX_VALUE,
            Optional.of(streamsRebalanceData),
            streamsMetadataState,
            null,
            -1L
        ).updateThreadMetadata(adminClientId(CLIENT_ID));

        thread.sendShutdownRequest();
        thread.maybeSendShutdown();

        // Under the Streams group protocol the shutdown request is propagated through the group
        // heartbeat, not via a client-enforced rebalance (which the consumer does not support).
        assertTrue(streamsRebalanceData.shutdownRequested());
        verify(mainConsumer, never()).enforceRebalance(anyString());
    }

    @Test
    public void shouldEnforceRebalanceOnShutdownRequestUnderClassicProtocol() {
        final ConsumerGroupMetadata consumerGroupMetadata = Mockito.mock(ConsumerGroupMetadata.class);
        when(consumerGroupMetadata.groupInstanceId()).thenReturn(Optional.empty());
        when(mainConsumer.groupMetadata()).thenReturn(consumerGroupMetadata);
        final Properties props = configProps(false, false);
        final StreamsMetadataState streamsMetadataState = new StreamsMetadataState(
            new TopologyMetadata(internalTopologyBuilder, new StreamsConfig(props)),
            StreamsMetadataState.UNKNOWN_HOST,
            new LogContext(String.format("stream-client [%s] ", CLIENT_ID))
        );
        final StreamsConfig config = new StreamsConfig(props);
        thread = new StreamThread(
            new MockTime(1),
            config,
            null,
            mainConsumer,
            consumer,
            changelogReader,
            null,
            mockTaskManager(),
            null,
            new StreamsMetricsImpl(metrics, CLIENT_ID, mockTime),
            new TopologyMetadata(internalTopologyBuilder, config),
            PROCESS_ID,
            CLIENT_ID,
            new LogContext(""),
            new AtomicInteger(),
            new AtomicLong(Long.MAX_VALUE),
            mock(Runnable.class),
            HANDLER,
            null,
            Long.MAX_VALUE,
            Optional.empty(),
            streamsMetadataState,
            null,
            -1L
        ).updateThreadMetadata(adminClientId(CLIENT_ID));

        thread.sendShutdownRequest();
        thread.maybeSendShutdown();

        verify(mainConsumer).enforceRebalance("Shutdown requested");
    }

    @Test
    public void shouldThrottleEnforceRebalanceOnRepeatedShutdownRequestsUnderClassicProtocol() {
        final MockTime shutdownTime = new MockTime(0, 100_000L, 0L);
        final ConsumerGroupMetadata consumerGroupMetadata = Mockito.mock(ConsumerGroupMetadata.class);
        when(consumerGroupMetadata.groupInstanceId()).thenReturn(Optional.empty());
        when(mainConsumer.groupMetadata()).thenReturn(consumerGroupMetadata);
        final Properties props = configProps(false, false);
        final StreamsMetadataState streamsMetadataState = new StreamsMetadataState(
            new TopologyMetadata(internalTopologyBuilder, new StreamsConfig(props)),
            StreamsMetadataState.UNKNOWN_HOST,
            new LogContext(String.format("stream-client [%s] ", CLIENT_ID))
        );
        final StreamsConfig config = new StreamsConfig(props);
        thread = new StreamThread(
            shutdownTime,
            config,
            null,
            mainConsumer,
            consumer,
            changelogReader,
            null,
            mockTaskManager(),
            null,
            new StreamsMetricsImpl(metrics, CLIENT_ID, mockTime),
            new TopologyMetadata(internalTopologyBuilder, config),
            PROCESS_ID,
            CLIENT_ID,
            new LogContext(""),
            new AtomicInteger(),
            new AtomicLong(Long.MAX_VALUE),
            mock(Runnable.class),
            HANDLER,
            null,
            Long.MAX_VALUE,
            Optional.empty(),
            streamsMetadataState,
            null,
            -1L
        ).updateThreadMetadata(adminClientId(CLIENT_ID));

        thread.sendShutdownRequest();

        for (int i = 0; i < 1_000; i++) {
            thread.maybeSendShutdown();
        }
        verify(mainConsumer, times(1)).enforceRebalance("Shutdown requested");

        shutdownTime.sleep(10_000L);
        thread.maybeSendShutdown();
        verify(mainConsumer, times(2)).enforceRebalance("Shutdown requested");
    }

    @Test
    public void testStreamsProtocolRunOnceWithoutProcessingThreadsMissingSourceTopic() {
        final ConsumerGroupMetadata consumerGroupMetadata = Mockito.mock(ConsumerGroupMetadata.class);
        when(consumerGroupMetadata.groupInstanceId()).thenReturn(Optional.empty());
        when(mainConsumer.poll(Mockito.any(Duration.class))).thenReturn(new ConsumerRecords<>(Map.of(), Map.of()));
        when(mainConsumer.groupMetadata()).thenReturn(consumerGroupMetadata);
        final StreamsRebalanceData streamsRebalanceData = new StreamsRebalanceData(
            UUID.randomUUID(),
            Optional.empty(),
            Optional.empty(),
            Map.of(),
            Map.of(),
            () -> StreamsRebalanceData.TaskOffsetSums.EMPTY
        );
        final Runnable shutdownErrorHook = mock(Runnable.class);

        final Properties props = configProps(false, false);
        final StreamsMetadataState streamsMetadataState = new StreamsMetadataState(
                new TopologyMetadata(internalTopologyBuilder, new StreamsConfig(props)),
                StreamsMetadataState.UNKNOWN_HOST,
                new LogContext(String.format("stream-client [%s] ", CLIENT_ID))
        );
        final StreamsConfig config = new StreamsConfig(props);
        final MockTime mockTime = new MockTime(1);
        thread = new StreamThread(
                mockTime,
                config,
                null,
                mainConsumer,
                consumer,
                changelogReader,
                null,
                mockTaskManager(),
                null,
                new StreamsMetricsImpl(metrics, CLIENT_ID, mockTime),
                new TopologyMetadata(internalTopologyBuilder, config),
                PROCESS_ID,
                CLIENT_ID,
                new LogContext(""),
                null,
                new AtomicLong(Long.MAX_VALUE),
                shutdownErrorHook,
                HANDLER,
                null,
                Long.MAX_VALUE,
                Optional.of(streamsRebalanceData),
                streamsMetadataState,
                null,
            -1L
        ).updateThreadMetadata(adminClientId(CLIENT_ID));

        thread.setState(State.STARTING);
        thread.runOnceWithoutProcessingThreads();

        streamsRebalanceData.setStatuses(List.of(
                new StreamsGroupHeartbeatResponseData.Status()
                        .setStatusCode(StreamsGroupHeartbeatResponse.Status.MISSING_SOURCE_TOPICS.code())
                        .setStatusDetail("Missing source topics")
        ));

        streamsRebalanceData.setHeartbeatIntervalMs(5000);

        // First call should not throw exception (within timeout)
        thread.runOnceWithoutProcessingThreads();

        // Advance time beyond max.poll.interval.ms (default is 300000ms) to trigger timeout
        mockTime.sleep(10001);

        final MissingSourceTopicException exception = assertThrows(MissingSourceTopicException.class, () -> thread.runOnceWithoutProcessingThreads());
        assertTrue(exception.getMessage().contains("Missing source topics"));
        assertTrue(exception.getMessage().contains("Timeout exceeded"));
    }

    @Test
    public void testStreamsProtocolIncorrectlyPartitionedTopics() {
        final ConsumerGroupMetadata consumerGroupMetadata = Mockito.mock(ConsumerGroupMetadata.class);
        when(consumerGroupMetadata.groupInstanceId()).thenReturn(Optional.empty());
        when(mainConsumer.poll(Mockito.any(Duration.class))).thenReturn(new ConsumerRecords<>(Map.of(), Map.of()));
        when(mainConsumer.groupMetadata()).thenReturn(consumerGroupMetadata);
        final StreamsRebalanceData streamsRebalanceData = new StreamsRebalanceData(
            UUID.randomUUID(),
            Optional.empty(),
            Optional.empty(),
            Map.of(),
            Map.of(),
            () -> StreamsRebalanceData.TaskOffsetSums.EMPTY
        );
        final Runnable shutdownErrorHook = mock(Runnable.class);

        final Properties props = configProps(false, false);
        final StreamsMetadataState streamsMetadataState = new StreamsMetadataState(
                new TopologyMetadata(internalTopologyBuilder, new StreamsConfig(props)),
                StreamsMetadataState.UNKNOWN_HOST,
                new LogContext(String.format("stream-client [%s] ", CLIENT_ID))
        );
        final StreamsConfig config = new StreamsConfig(props);
        final MockTime mockTime = new MockTime(1);
        thread = new StreamThread(
                mockTime,
                config,
                null,
                mainConsumer,
                consumer,
                changelogReader,
                null,
                mockTaskManager(),
                null,
                new StreamsMetricsImpl(metrics, CLIENT_ID, mockTime),
                new TopologyMetadata(internalTopologyBuilder, config),
                PROCESS_ID,
                CLIENT_ID,
                new LogContext(""),
                null,
                new AtomicLong(Long.MAX_VALUE),
                shutdownErrorHook,
                HANDLER,
                null,
                Long.MAX_VALUE,
                Optional.of(streamsRebalanceData),
                streamsMetadataState,
                null,
            -1L
        ).updateThreadMetadata(adminClientId(CLIENT_ID));

        thread.setState(State.STARTING);

        streamsRebalanceData.setStatuses(List.of(
                new StreamsGroupHeartbeatResponseData.Status()
                        .setStatusCode(StreamsGroupHeartbeatResponse.Status.INCORRECTLY_PARTITIONED_TOPICS.code())
                        .setStatusDetail("Topics are incorrectly partitioned")
        ));

        // Should immediately throw TopologyException (no timeout like MISSING_SOURCE_TOPICS)
        final TopologyException exception = assertThrows(TopologyException.class,
            () -> thread.runOnceWithoutProcessingThreads());
        assertTrue(exception.getMessage().contains("Topics are incorrectly partitioned"));
    }

    @Test
    public void testStreamsProtocolRunOnceWithProcessingThreads() {
        final ConsumerGroupMetadata consumerGroupMetadata = Mockito.mock(ConsumerGroupMetadata.class);
        when(consumerGroupMetadata.groupInstanceId()).thenReturn(Optional.empty());
        when(mainConsumer.poll(Mockito.any(Duration.class))).thenReturn(new ConsumerRecords<>(Map.of(), Map.of()));
        when(mainConsumer.groupMetadata()).thenReturn(consumerGroupMetadata);
        final StreamsRebalanceData streamsRebalanceData = new StreamsRebalanceData(
            UUID.randomUUID(),
            Optional.empty(),
            Optional.empty(),
            Map.of(),
            Map.of(),
            () -> StreamsRebalanceData.TaskOffsetSums.EMPTY
        );

        final Properties props = configProps(false, false);
        final Runnable shutdownErrorHook = mock(Runnable.class);
        final StreamsConfig config = new StreamsConfig(props);
        final StreamsMetadataState streamsMetadataState = new StreamsMetadataState(
                new TopologyMetadata(internalTopologyBuilder, config),
                StreamsMetadataState.UNKNOWN_HOST,
                new LogContext(String.format("stream-client [%s] ", CLIENT_ID))
        );
        thread = new StreamThread(
            new MockTime(1),
            config,
            null,
            mainConsumer,
            consumer,
            changelogReader,
            null,
            mockTaskManager(),
            null,
            new StreamsMetricsImpl(metrics, CLIENT_ID, mockTime),
            new TopologyMetadata(internalTopologyBuilder, config),
            PROCESS_ID,
            CLIENT_ID,
            new LogContext(""),
            null,
            new AtomicLong(Long.MAX_VALUE),
            shutdownErrorHook,
            HANDLER,
            null,
            Long.MAX_VALUE,
            Optional.of(streamsRebalanceData),
            streamsMetadataState,
            null,
            -1L
        ).updateThreadMetadata(adminClientId(CLIENT_ID));

        thread.setState(State.STARTING);
        thread.runOnceWithProcessingThreads();
        verify(shutdownErrorHook, never()).run();

        streamsRebalanceData.setStatuses(List.of(
            new StreamsGroupHeartbeatResponseData.Status()
                .setStatusCode(StreamsGroupHeartbeatResponse.Status.SHUTDOWN_APPLICATION.code())
                .setStatusDetail("Shutdown requested")
        ));
        thread.runOnceWithProcessingThreads();
        verify(shutdownErrorHook).run();
    }

    @Test
    public void testStreamsProtocolRunOnceWithProcessingThreadsMissingSourceTopic() {
        final ConsumerGroupMetadata consumerGroupMetadata = Mockito.mock(ConsumerGroupMetadata.class);
        when(consumerGroupMetadata.groupInstanceId()).thenReturn(Optional.empty());
        when(mainConsumer.poll(Mockito.any(Duration.class))).thenReturn(new ConsumerRecords<>(Map.of(), Map.of()));
        when(mainConsumer.groupMetadata()).thenReturn(consumerGroupMetadata);
        final StreamsRebalanceData streamsRebalanceData = new StreamsRebalanceData(
            UUID.randomUUID(),
            Optional.empty(),
            Optional.empty(),
            Map.of(),
            Map.of(),
            () -> StreamsRebalanceData.TaskOffsetSums.EMPTY
        );

        final Properties props = configProps(false, false);
        final Runnable shutdownErrorHook = mock(Runnable.class);
        final StreamsConfig config = new StreamsConfig(props);
        final StreamsMetadataState streamsMetadataState = new StreamsMetadataState(
                new TopologyMetadata(internalTopologyBuilder, config),
                StreamsMetadataState.UNKNOWN_HOST,
                new LogContext(String.format("stream-client [%s] ", CLIENT_ID))
        );
        final MockTime mockTime = new MockTime(1);
        thread = new StreamThread(
                mockTime,
                config,
                null,
                mainConsumer,
                consumer,
                changelogReader,
                null,
                mockTaskManager(),
                null,
                new StreamsMetricsImpl(metrics, CLIENT_ID, mockTime),
                new TopologyMetadata(internalTopologyBuilder, config),
                PROCESS_ID,
                CLIENT_ID,
                new LogContext(""),
                null,
                new AtomicLong(Long.MAX_VALUE),
                shutdownErrorHook,
                HANDLER,
                null,
                Long.MAX_VALUE,
                Optional.of(streamsRebalanceData),
                streamsMetadataState,
                null,
            -1L
        ).updateThreadMetadata(adminClientId(CLIENT_ID));

        thread.setState(State.STARTING);
        thread.runOnceWithProcessingThreads();

        streamsRebalanceData.setStatuses(List.of(
                new StreamsGroupHeartbeatResponseData.Status()
                        .setStatusCode(StreamsGroupHeartbeatResponse.Status.MISSING_SOURCE_TOPICS.code())
                        .setStatusDetail("Missing source topics")
        ));

        streamsRebalanceData.setHeartbeatIntervalMs(5000);

        // First call should not throw exception (within timeout)
        thread.runOnceWithProcessingThreads();

        // Advance time beyond 2 * heartbeatIntervalMs (default is 5000ms) to trigger timeout
        mockTime.sleep(10001);

        final MissingSourceTopicException exception = assertThrows(MissingSourceTopicException.class, () -> thread.runOnceWithProcessingThreads());
        assertTrue(exception.getMessage().contains("Missing source topics"));
        assertTrue(exception.getMessage().contains("Timeout exceeded"));
    }

    @Test
    public void testStreamsProtocolMissingSourceTopicRecovery() {
        final ConsumerGroupMetadata consumerGroupMetadata = Mockito.mock(ConsumerGroupMetadata.class);
        when(consumerGroupMetadata.groupInstanceId()).thenReturn(Optional.empty());
        when(mainConsumer.poll(Mockito.any(Duration.class))).thenReturn(new ConsumerRecords<>(Map.of(), Map.of()));
        when(mainConsumer.groupMetadata()).thenReturn(consumerGroupMetadata);
        final StreamsRebalanceData streamsRebalanceData = new StreamsRebalanceData(
            UUID.randomUUID(),
            Optional.empty(),
            Optional.empty(),
            Map.of(),
            Map.of(),
            () -> StreamsRebalanceData.TaskOffsetSums.EMPTY
        );

        final Properties props = configProps(false, false);
        final Runnable shutdownErrorHook = mock(Runnable.class);
        final StreamsConfig config = new StreamsConfig(props);
        final StreamsMetadataState streamsMetadataState = new StreamsMetadataState(
                new TopologyMetadata(internalTopologyBuilder, config),
                StreamsMetadataState.UNKNOWN_HOST,
                new LogContext(String.format("stream-client [%s] ", CLIENT_ID))
        );
        final MockTime mockTime = new MockTime(1);
        thread = new StreamThread(
                mockTime,
                config,
                null,
                mainConsumer,
                consumer,
                changelogReader,
                null,
                mockTaskManager(),
                null,
                new StreamsMetricsImpl(metrics, CLIENT_ID, mockTime),
                new TopologyMetadata(internalTopologyBuilder, config),
                PROCESS_ID,
                CLIENT_ID,
                new LogContext(""),
                null,
                new AtomicLong(Long.MAX_VALUE),
                shutdownErrorHook,
                HANDLER,
                null,
                Long.MAX_VALUE,
                Optional.of(streamsRebalanceData),
                streamsMetadataState,
                null,
            -1L
        ).updateThreadMetadata(adminClientId(CLIENT_ID));

        thread.setState(State.STARTING);
        thread.runOnceWithoutProcessingThreads();

        // Set missing source topics status
        streamsRebalanceData.setStatuses(List.of(
                new StreamsGroupHeartbeatResponseData.Status()
                        .setStatusCode(StreamsGroupHeartbeatResponse.Status.MISSING_SOURCE_TOPICS.code())
                        .setStatusDetail("Missing source topics")
        ));

        streamsRebalanceData.setHeartbeatIntervalMs(5000);

        // First call should not throw exception (within timeout)
        thread.runOnceWithoutProcessingThreads();

        // Advance time but not beyond timeout
        mockTime.sleep(5000); // Half of max.poll.interval.ms

        // Should still not throw exception
        thread.runOnceWithoutProcessingThreads();

        // Clear the missing source topics (simulate recovery)
        streamsRebalanceData.setStatuses(List.of());

        // Should complete without exception (recovery successful)
        assertDoesNotThrow(() -> thread.runOnceWithoutProcessingThreads());

        // Set missing topics again - should reset the timeout
        streamsRebalanceData.setStatuses(List.of(
                new StreamsGroupHeartbeatResponseData.Status()
                        .setStatusCode(StreamsGroupHeartbeatResponse.Status.MISSING_SOURCE_TOPICS.code())
                        .setStatusDetail("Different missing topics")
        ));

        // Advance time by 6 seconds to test if timer was reset
        // Total time from beginning: 5000 + 6000 = 11000ms (11s)
        // If timer was NOT reset: elapsed time = 11s > 10s → should throw
        // If timer WAS reset: elapsed time = 6s < 10s → should NOT throw
        mockTime.sleep(6000); // Advance by 6 seconds

        // Should not throw because timer was reset - only 6s elapsed from reset point
        assertDoesNotThrow(() -> thread.runOnceWithoutProcessingThreads());
    }

    @Test
    public void testGetTopicPartitionInfo() {
        assertEquals(
            Map.of(
                t1p1, new PartitionInfo(t1p1.topic(), t1p1.partition(), null, new Node[0], new Node[0]),
                t1p2, new PartitionInfo(t1p2.topic(), t1p2.partition(), null, new Node[0], new Node[0]),
                t2p1, new PartitionInfo(t2p1.topic(), t2p1.partition(), null, new Node[0], new Node[0])
            ),
            StreamThread.getTopicPartitionInfo(
                Map.of(
                    new HostInfo("localhost", 9092), Set.of(t1p1, t2p1),
                    new HostInfo("localhost", 9094), Set.of(t1p2)
                )
            )
        );
    }

    @Test
    public void shouldRemoveMetricsDelegatingReporterOnShutdown() throws InterruptedException {
        thread = createStreamThread(CLIENT_ID, false);

        final List<MetricsReporter> reportersAfterCreate = thread.streamsMetrics().metricsRegistry().reporters();
        assertEquals(
            1L,
            reportersAfterCreate.stream()
                .filter(r -> r instanceof StreamsThreadMetricsDelegatingReporter)
                .count());

        thread.shutdown(CloseOptions.GroupMembershipOperation.LEAVE_GROUP);
        TestUtils.waitForCondition(
                () -> thread.state() == StreamThread.State.DEAD,
                10 * 1000,
                "Thread never shut down."
        );

        final List<MetricsReporter> reportersAfterShutdown = thread.streamsMetrics().metricsRegistry().reporters();
        assertEquals(
            0L,
            reportersAfterShutdown.stream()
                .filter(r -> r instanceof StreamsThreadMetricsDelegatingReporter)
                .count());
    }

    @Test
    public void shouldPopulateWireTopologyDescriptionWhenPushEnabled() {
        internalTopologyBuilder.addSource(null, "source1", null, null, null, "input-topic");
        internalTopologyBuilder.addSink("sink1", "output-topic", null, null, null, "source1");

        final StreamsConfig config = new StreamsConfig(configProps(false, false));
        final TopologyMetadata topologyMetadata = new TopologyMetadata(internalTopologyBuilder, config);

        final StreamsRebalanceData rebalanceData = StreamThread.initStreamsRebalanceData(
            UUID.randomUUID(),
            config,
            Optional.empty(),
            Optional.empty(),
            topologyMetadata,
            () -> StreamsRebalanceData.TaskOffsetSums.EMPTY
        );

        assertNotNull(rebalanceData.wireTopologyDescription());
        assertFalse(rebalanceData.wireTopologyDescription().subtopologies().isEmpty());
    }

    @Test
    public void shouldNotPopulateWireTopologyDescriptionWhenPushDisabled() {
        internalTopologyBuilder.addSource(null, "source1", null, null, null, "input-topic");
        internalTopologyBuilder.addSink("sink1", "output-topic", null, null, null, "source1");

        final Properties props = configProps(false, false);
        props.setProperty(StreamsConfig.TOPOLOGY_DESCRIPTION_PUSH_ENABLED_CONFIG, "false");
        final StreamsConfig config = new StreamsConfig(props);
        final TopologyMetadata topologyMetadata = new TopologyMetadata(internalTopologyBuilder, config);

        final StreamsRebalanceData rebalanceData = StreamThread.initStreamsRebalanceData(
            UUID.randomUUID(),
            config,
            Optional.empty(),
            Optional.empty(),
            topologyMetadata,
            () -> StreamsRebalanceData.TaskOffsetSums.EMPTY
        );

        assertNull(rebalanceData.wireTopologyDescription());
    }


    private StreamThread setUpThread(final Properties streamsConfigProps) {
        final StreamsConfig config = new StreamsConfig(streamsConfigProps);
        final ConsumerGroupMetadata consumerGroupMetadata = Mockito.mock(ConsumerGroupMetadata.class);
        when(consumerGroupMetadata.groupInstanceId()).thenReturn(Optional.empty());
        when(mainConsumer.poll(Mockito.any(Duration.class))).thenReturn(new ConsumerRecords<>(Map.of(), Map.of()));
        when(mainConsumer.groupMetadata()).thenReturn(consumerGroupMetadata);
        final TaskManager taskManager = mockTaskManager();
        final TopologyMetadata topologyMetadata = new TopologyMetadata(internalTopologyBuilder, config);
        topologyMetadata.buildAndRewriteTopology();
        return new StreamThread(
            mockTime,
            new StreamsConfig(streamsConfigProps.entrySet().stream()
                .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue))),
            null,
            mainConsumer,
            null,
            changelogReader,
            "",
            taskManager,
            null,
            new StreamsMetricsImpl(metrics, CLIENT_ID, mockTime),
            topologyMetadata,
            PROCESS_ID,
            "thread-id",
            new LogContext(),
            null,
            null,
            null,
            null,
            null,
            Long.MAX_VALUE,
            Optional.empty(),
            null,
            null,
            -1L
        );
    }

    // ThreadMetadataImpl wraps producerClientIds() in Set.of(...), so every TaskManager mock
    // has to return a non-null value for it.
    private TaskManager mockTaskManager() {
        final TaskManager taskManager = mock(TaskManager.class);
        lenient().when(taskManager.producerClientIds()).thenReturn(CLIENT_ID + "-producer");
        return taskManager;
    }

    private TaskManager mockTaskManager(final Task runningTask) {
        final TaskManager taskManager = mockTaskManager();
        final TaskId taskId = new TaskId(0, 0);

        when(runningTask.state()).thenReturn(Task.State.RUNNING);
        when(taskManager.allRunningTasks()).thenReturn(Collections.singletonMap(taskId, runningTask));
        return taskManager;
    }

    private TaskManager mockTaskManagerPurge() {
        final Task runningTask = mock(Task.class);
        return mockTaskManager(runningTask);
    }

    private TaskManager mockTaskManagerCommit(final Task runningTask, final int commits) {
        final TaskManager taskManager = mockTaskManager(runningTask);

        when(taskManager.commit(Set.of(runningTask))).thenReturn(commits);
        return taskManager;
    }

    private void setupInternalTopologyWithoutState(final StreamsConfig config) {
        stateDirectory = new StateDirectory(config, mockTime, true);
        internalTopologyBuilder.addSource(null, "source1", null, null, null, topic1);
        internalTopologyBuilder.addProcessor(
            "processor1",
            (ProcessorSupplier<byte[], byte[], ?, ?>) MockApiProcessor::new,
            "source1"
        );
        internalTopologyBuilder.setStreamsConfig(config);
    }

    private Collection<StandbyTask> createStandbyTask(final StreamsConfig config) {
        final LogContext logContext = new LogContext("test");
        final StreamsMetricsImpl streamsMetrics =
            new StreamsMetricsImpl(metrics, CLIENT_ID, mockTime);
        final StandbyTaskCreator standbyTaskCreator = new StandbyTaskCreator(
            new TopologyMetadata(internalTopologyBuilder, config),
            config,
            streamsMetrics,
            stateDirectory,
            mockTime,
            CLIENT_ID,
            logContext);
        return standbyTaskCreator.createTasks(singletonMap(new TaskId(1, 2), emptySet()));
    }

    private void addRecord(final MockConsumer<byte[], byte[]> mockConsumer,
                           final long offset) {
        addRecord(mockConsumer, offset, -1L);
    }

    private void addRecord(final MockConsumer<byte[], byte[]> mockConsumer,
                           final long offset,
                           final long timestamp) {
        mockConsumer.addRecord(new ConsumerRecord<>(
            t1p1.topic(),
            t1p1.partition(),
            offset,
            timestamp,
            TimestampType.CREATE_TIME,
            -1,
            -1,
            new byte[0],
            new byte[0],
            new RecordHeaders(),
            Optional.empty()));
    }

    private StreamThread buildStreamThread(final Consumer<byte[], byte[]> consumer,
                                           final TaskManager taskManager,
                                           final StreamsConfig config,
                                           final TopologyMetadata topologyMetadata) {
        return buildStreamThread(consumer, taskManager, config, topologyMetadata, -1L);
    }

    // trunk overload: 5th arg is the per-thread uncommitted-bytes limit (statestore.uncommitted.max.bytes)
    private StreamThread buildStreamThread(final Consumer<byte[], byte[]> consumer,
                                           final TaskManager taskManager,
                                           final StreamsConfig config,
                                           final TopologyMetadata topologyMetadata,
                                           final long maxUncommittedBytesPerThread) {
        return buildStreamThreadWithBufferCap(consumer, taskManager, config, topologyMetadata, Long.MAX_VALUE, maxUncommittedBytesPerThread);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void shouldResumeOnlyDrainedPartitionBlockingItsTaskWhileStillAboveBufferBound(final boolean processingThreadsEnabled) {
        final Properties props = configProps(false, processingThreadsEnabled);
        final StreamsConfig config = new StreamsConfig(props);
        final ConsumerGroupMetadata consumerGroupMetadata = Mockito.mock(ConsumerGroupMetadata.class);
        when(mainConsumer.groupMetadata()).thenReturn(consumerGroupMetadata);
        when(consumerGroupMetadata.groupInstanceId()).thenReturn(Optional.empty());
        final TaskManager taskManager = mockTaskManager();
        // one multi-input task: `drained` empties first and the task waits on it, `holding` keeps its bytes
        final TopicPartition drained = new TopicPartition("left", 0);
        final TopicPartition holding = new TopicPartition("right", 0);
        final AtomicReference<Set<TopicPartition>> nonEmpty = new AtomicReference<>(Set.of(drained, holding));
        final AtomicReference<Set<TopicPartition>> blocking = new AtomicReference<>(Set.of());
        // the poll after the resume fetches `drained` again, so the task is no longer blocked
        final ConsumerRecords<byte[], byte[]> drainedRecords = new ConsumerRecords<>(
            Map.of(drained, List.of(new ConsumerRecord<>("left", 0, 0L, new byte[0], new byte[0]))), Map.of());
        when(mainConsumer.poll(Mockito.any()))
            .thenReturn(ConsumerRecords.empty())
            .thenAnswer(invocation -> {
                nonEmpty.set(Set.of(drained, holding));
                blocking.set(Set.of());
                return drainedRecords;
            })
            .thenReturn(ConsumerRecords.empty());
        when(taskManager.getInputBufferSizeInBytes()).thenReturn(2_000L);
        when(taskManager.nonEmptyPartitions()).thenAnswer(invocation -> nonEmpty.get());
        when(taskManager.emptyPartitionsBlockingProcessing()).thenAnswer(invocation -> blocking.get());
        when(taskManager.activeInitializedInputPartitions()).thenReturn(Set.of(drained, holding));
        when(mainConsumer.assignment()).thenReturn(Set.of(drained, holding));

        final TopologyMetadata topologyMetadata = new TopologyMetadata(internalTopologyBuilder, config);
        topologyMetadata.buildAndRewriteTopology();
        thread = buildStreamThreadWithBufferCap(mainConsumer, taskManager, config, topologyMetadata, 1_000L);
        thread.updateThreadMetadata("admin");
        thread.setState(State.STARTING);
        thread.setState(State.PARTITIONS_ASSIGNED);
        thread.setState(State.RUNNING);
        runOnce(processingThreadsEnabled);
        Mockito.verify(mainConsumer).pause(Set.of(drained, holding));
        Mockito.verify(mainConsumer, never()).resume(Mockito.any());

        nonEmpty.set(Set.of(holding));
        blocking.set(Set.of(drained));
        runOnce(processingThreadsEnabled);
        Mockito.verify(mainConsumer, times(1)).resume(Mockito.any());
        Mockito.verify(mainConsumer).resume(Set.of(drained));
        // `drained` got records and is non-empty again while still above the bound, so it is paused again
        Mockito.verify(mainConsumer, times(2)).pause(Set.of(drained, holding));

        // both partitions hold records again, so neither is resumed while the thread stays above the bound
        runOnce(processingThreadsEnabled);
        Mockito.verify(mainConsumer, times(1)).resume(Mockito.any());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void shouldNotResumeDrainedPartitionWhileStillAboveBufferBoundIfItsTaskIsNotBlocked(final boolean processingThreadsEnabled) {
        final Properties props = configProps(false, processingThreadsEnabled);
        final StreamsConfig config = new StreamsConfig(props);
        when(mainConsumer.poll(Mockito.any())).thenReturn(ConsumerRecords.empty());
        final ConsumerGroupMetadata consumerGroupMetadata = Mockito.mock(ConsumerGroupMetadata.class);
        when(mainConsumer.groupMetadata()).thenReturn(consumerGroupMetadata);
        when(consumerGroupMetadata.groupInstanceId()).thenReturn(Optional.empty());
        final TaskManager taskManager = mockTaskManager();
        // single-input task drains while other tasks keep the thread above the bound: no resume until below it
        final TopicPartition singleInput = new TopicPartition("topic", 0);
        final AtomicReference<Set<TopicPartition>> nonEmpty = new AtomicReference<>(Set.of(singleInput));
        when(taskManager.getInputBufferSizeInBytes()).thenReturn(2_000L);
        when(taskManager.nonEmptyPartitions()).thenAnswer(invocation -> nonEmpty.get());
        // emptyPartitionsBlockingProcessing() is left unstubbed: the mock returns an empty set
        when(mainConsumer.assignment()).thenReturn(Set.of(singleInput));

        final TopologyMetadata topologyMetadata = new TopologyMetadata(internalTopologyBuilder, config);
        topologyMetadata.buildAndRewriteTopology();
        thread = buildStreamThreadWithBufferCap(mainConsumer, taskManager, config, topologyMetadata, 1_000L);
        thread.updateThreadMetadata("admin");
        thread.setState(State.STARTING);
        thread.setState(State.PARTITIONS_ASSIGNED);
        thread.setState(State.RUNNING);
        runOnce(processingThreadsEnabled);
        Mockito.verify(mainConsumer).pause(Set.of(singleInput));

        nonEmpty.set(Set.of());
        runOnce(processingThreadsEnabled);
        runOnce(processingThreadsEnabled);
        Mockito.verify(mainConsumer, never()).resume(Mockito.any());
    }

    // runOnce 1 stays above the cap; runOnce 2 either drops below it or stays above it with `blocking` drained and
    // blocking their task, so both resume branches apply the same assignment and active-task filters.
    private static void stubBufferForResume(final TaskManager taskManager,
                                            final boolean stillAboveBound,
                                            final Set<TopicPartition> blocking) {
        if (stillAboveBound) {
            when(taskManager.getInputBufferSizeInBytes()).thenReturn(2_000L);
            // nothing blocks while runOnce 1 pauses the non-empty partitions
            when(taskManager.emptyPartitionsBlockingProcessing()).thenReturn(Set.of(), blocking);
        } else {
            when(taskManager.getInputBufferSizeInBytes()).thenReturn(2_000L, 2_000L, 100L, 100L, 100L);
        }
    }

    // our overload: 5th arg is the per-thread input buffer cap (input.buffer.max.bytes)
    private StreamThread buildStreamThreadWithBufferCap(final Consumer<byte[], byte[]> consumer,
                                                        final TaskManager taskManager,
                                                        final StreamsConfig config,
                                                        final TopologyMetadata topologyMetadata,
                                                        final long maxBufferSizeInBytes) {
        return buildStreamThreadWithBufferCap(consumer, taskManager, config, topologyMetadata, maxBufferSizeInBytes, -1L);
    }

    private StreamThread buildStreamThreadWithBufferCap(final Consumer<byte[], byte[]> consumer,
                                                        final TaskManager taskManager,
                                                        final StreamsConfig config,
                                                        final TopologyMetadata topologyMetadata,
                                                        final long maxBufferSizeInBytes,
                                                        final long maxUncommittedBytesPerThread) {
        final StreamsMetricsImpl streamsMetrics =
            new StreamsMetricsImpl(metrics, CLIENT_ID, mockTime);

        return new StreamThread(
            mockTime,
            config,
            null,
            consumer,
            consumer,
            changelogReader,
            null,
            taskManager,
            null,
            streamsMetrics,
            topologyMetadata,
            PROCESS_ID,
            CLIENT_ID,
            new LogContext(""),
            new AtomicInteger(),
            new AtomicLong(Long.MAX_VALUE),
            null,
            HANDLER,
            null,
            maxBufferSizeInBytes,
            Optional.empty(),
            null,
            null,
            maxUncommittedBytesPerThread
        );
    }

    @ParameterizedTest(name = "commitTimeout={0}")
    @ValueSource(booleans = {true, false})
    public void shouldPreserveRecordsForRetainedTaskAfterPartialRevocation(final boolean commitTimeout) throws Exception {
        internalTopologyBuilder.addSource(null, "source", null, null, null, topic1);
        internalTopologyBuilder.addSink("sink", "output", null, null, null, "source");
        final Properties props = configProps(true, false);
        props.setProperty(StreamsConfig.GROUP_PROTOCOL_CONFIG, GroupProtocol.STREAMS.toString());
        props.setProperty(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, "10000");
        // The streams protocol constructs its consumer directly instead of using KafkaClientSupplier.
        try (MockedConstruction<?> construction = Mockito.mockConstruction(AsyncKafkaConsumer.class,
            Mockito.withSettings().defaultAnswer(AdditionalAnswers.delegatesTo(clientSupplier.consumer)))) {
            thread = createStreamThread(CLIENT_ID, new StreamsConfig(props));
            assertEquals(1, construction.constructed().size());
        }
        final MockConsumer<byte[], byte[]> consumer = clientSupplier.consumer;
        final MockProducer<byte[], byte[]> producer = clientSupplier.producers.get(0);
        final DefaultStreamsRebalanceListener listener = new DefaultStreamsRebalanceListener(
            new LogContext().logger(DefaultStreamsRebalanceListener.class), mockTime,
            thread.streamsRebalanceData().orElseThrow(), thread, thread.taskManager(),
            thread.streamsMetrics(), thread.getName());
        final StreamsRebalanceData.TaskId revokedId = new StreamsRebalanceData.TaskId("0", 1);
        final StreamsRebalanceData.TaskId retainedId = new StreamsRebalanceData.TaskId("0", 2);

        thread.setState(State.STARTING);
        thread.taskManager().init();
        consumer.assign(Set.of(t1p1, t1p2));
        consumer.updateBeginningOffsets(Map.of(t1p1, 0L, t1p2, 0L));
        consumer.seek(t1p1, 99L);
        consumer.seek(t1p2, 99L);
        listener.onTasksAssigned(new StreamsRebalanceData.Assignment(
            Set.of(revokedId, retainedId), emptySet(), emptySet(),
            Set.of(t1p1, t1p2), emptySet(), emptySet(),
            0L, true, true));
        assertTrue(runUntilTimeoutOrCondition(() -> runOnce(false), () -> thread.state() == State.RUNNING));

        // Establish a successful transaction with committed next offset 100 for both tasks.
        for (final TopicPartition partition : Set.of(t1p1, t1p2)) {
            consumer.addRecord(new ConsumerRecord<>(topic1, partition.partition(), 99L,
                new byte[] {(byte) partition.partition()}, new byte[] {99}));
        }
        assertTrue(runUntilTimeoutOrCondition(() -> runOnce(false), () -> producer.uncommittedRecords().size() == 2));
        assertEquals(2, thread.taskManager().commitAll());
        // MockProducer and MockConsumer have no shared broker: publish only successful transaction offsets.
        consumer.commitSync(producer.consumerGroupOffsetsHistory().get(0).get(consumer.groupMetadata().groupId()));
        assertEquals(100L, consumer.committed(Set.of(t1p2)).get(t1p2).offset());
        final Task retainedBefore = thread.taskManager().activeTaskMap().get(task2);

        for (long offset = 100L; offset < 110L; offset++) {
            for (final TopicPartition partition : Set.of(t1p1, t1p2)) {
                consumer.addRecord(new ConsumerRecord<>(topic1, partition.partition(), offset,
                    new byte[] {(byte) partition.partition()}, new byte[] {(byte) offset}));
            }
        }
        assertTrue(runUntilTimeoutOrCondition(() -> runOnce(false), () -> producer.uncommittedRecords().size() == 20));
        assertEquals(110L, consumer.position(t1p2));
        assertTrue(retainedBefore.commitNeeded());
        if (commitTimeout) {
            producer.sendOffsetsToTransactionException = new TimeoutException("injected sendOffsetsToTransaction timeout");
        }
        listener.onTasksRevoked(Set.of(revokedId));
        assertEquals(State.PARTITIONS_REVOKED, thread.state());
        producer.sendOffsetsToTransactionException = null;
        assertTrue(producer.uncommittedRecords().isEmpty());
        if (commitTimeout) {
            assertTrue(producer.transactionAborted());
            assertEquals(1L, producer.commitCount());
            assertEquals(Task.State.CREATED, retainedBefore.state());
            assertEquals(100L, consumer.committed(Set.of(t1p2)).get(t1p2).offset());
        } else {
            consumer.commitSync(producer.consumerGroupOffsetsHistory().get(1).get(consumer.groupMetadata().groupId()));
        }

        // A separate poll in PARTITIONS_REVOKED must not initialize the revived task early.
        runOnce(false);
        assertEquals(State.PARTITIONS_REVOKED, thread.state());
        assertEquals(110L, consumer.position(t1p2));
        // MockConsumer.assign clears its local committed map; a real broker retains these offsets.
        final Map<TopicPartition, OffsetAndMetadata> brokerOffsets = consumer.committed(Set.of(t1p2));
        consumer.assign(Set.of(t1p2));
        consumer.commitSync(brokerOffsets);
        assertEquals(commitTimeout ? 100L : 110L, consumer.committed(Set.of(t1p2)).get(t1p2).offset());
        assertEquals(110L, consumer.position(t1p2));
        listener.onTasksAssigned(new StreamsRebalanceData.Assignment(
            Set.of(retainedId), emptySet(), emptySet(),
            Set.of(t1p2), emptySet(), emptySet(),
            1L, true, true));
        assertTrue(runUntilTimeoutOrCondition(() -> runOnce(false), () -> thread.state() == State.RUNNING));
        final Task retainedAfter = thread.taskManager().activeTaskMap().get(task2);
        assertEquals(Task.State.RUNNING, retainedAfter.state());
        // Aborted input must be replayed; a successful commit must retain the current position.
        assertEquals(commitTimeout ? 100L : 110L, consumer.position(t1p2));
        assertFalse(consumer.paused().contains(t1p2));

        verifyRetainedTaskOutputAfterRevocation(consumer, producer, commitTimeout);
    }

    private void verifyRetainedTaskOutputAfterRevocation(final MockConsumer<byte[], byte[]> consumer,
                                                        final MockProducer<byte[], byte[]> producer,
                                                        final boolean commitTimeout) throws Exception {
        // Offer the full broker range again. MockConsumer filters records below its current position.
        for (long offset = 100L; offset <= 110L; offset++) {
            consumer.addRecord(new ConsumerRecord<>(topic1, 2, offset, new byte[] {2}, new byte[] {(byte) offset}));
        }
        final int expectedNewRecords = commitTimeout ? 11 : 1;
        assertTrue(runUntilTimeoutOrCondition(() -> runOnce(false),
            () -> producer.uncommittedRecords().size() == expectedNewRecords));
        assertEquals(1, thread.taskManager().commitAll());
        final int lastCommit = producer.consumerGroupOffsetsHistory().size() - 1;
        consumer.commitSync(producer.consumerGroupOffsetsHistory().get(lastCommit).get(consumer.groupMetadata().groupId()));
        assertEquals(111L, consumer.committed(Set.of(t1p2)).get(t1p2).offset());
        final List<Integer> retainedOutput = producer.history().stream()
            .filter(record -> record.key()[0] == 2)
            .map(record -> (int) record.value()[0])
            .collect(Collectors.toList());
        assertEquals(List.of(99, 100, 101, 102, 103, 104, 105, 106, 107, 108, 109, 110), retainedOutput);
    }

    private void runOnce(final boolean processingThreadsEnabled) {
        if (processingThreadsEnabled) {
            thread.runOnceWithProcessingThreads();
        } else {
            thread.runOnceWithoutProcessingThreads();
        }
    }

    private void runUntilTimeoutOrException(final Runnable action) {
        final long expectedEnd = System.currentTimeMillis() + DEFAULT_MAX_WAIT_MS;
        while (System.currentTimeMillis() < expectedEnd) {
            action.run();
            mockTime.sleep(10);
        }
    }

    private boolean runUntilTimeoutOrCondition(final Runnable action, final TestCondition testCondition) throws Exception {
        final long expectedEnd = System.currentTimeMillis() + DEFAULT_MAX_WAIT_MS;
        while (System.currentTimeMillis() < expectedEnd) {
            action.run();
            if (testCondition.conditionMet()) {
                return true;
            }
            mockTime.sleep(10);
        }
        return false;
    }

}
