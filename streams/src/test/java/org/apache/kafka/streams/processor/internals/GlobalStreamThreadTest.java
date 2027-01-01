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

import org.apache.kafka.clients.consumer.InvalidOffsetException;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.internals.AutoOffsetResetStrategy;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.errors.InterruptException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.metrics.Metrics;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.common.utils.MockTime;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.errors.StreamsException;
import org.apache.kafka.streams.errors.TaskCorruptedException;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.internals.InternalNameProvider;
import org.apache.kafka.streams.kstream.internals.KeyValueStoreMaterializer;
import org.apache.kafka.streams.kstream.internals.MaterializedInternal;
import org.apache.kafka.streams.processor.StateStore;
import org.apache.kafka.streams.processor.TaskId;
import org.apache.kafka.streams.processor.api.ContextualProcessor;
import org.apache.kafka.streams.processor.api.ProcessorSupplier;
import org.apache.kafka.streams.processor.api.Record;
import org.apache.kafka.streams.processor.internals.metrics.StreamsMetricsImpl;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.streams.state.StoreBuilder;
import org.apache.kafka.test.MockStateRestoreListener;
import org.apache.kafka.test.TestUtils;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.File;
import java.time.Duration;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.apache.kafka.streams.processor.internals.GlobalStreamThread.State.DEAD;
import static org.apache.kafka.streams.processor.internals.GlobalStreamThread.State.RUNNING;
import static org.apache.kafka.streams.processor.internals.testutil.ConsumerRecordUtil.record;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class GlobalStreamThreadTest {
    private final InternalTopologyBuilder builder = new InternalTopologyBuilder();
    private final MockConsumer<byte[], byte[]> mockConsumer = new MockConsumer<>(AutoOffsetResetStrategy.NONE.name());
    private final MockTime time = new MockTime();
    private final MockStateRestoreListener stateRestoreListener = new MockStateRestoreListener();
    private GlobalStreamThread globalStreamThread;
    private StreamsConfig config;
    private String baseDirectoryName;

    private static final String GLOBAL_STORE_TOPIC_NAME = "foo";
    private static final String GLOBAL_STORE_NAME = "bar";
    private final TopicPartition topicPartition = new TopicPartition(GLOBAL_STORE_TOPIC_NAME, 0);

    @BeforeEach
    public void before() {
        final MaterializedInternal<Object, Object, KeyValueStore<Bytes, byte[]>> materialized =
            new MaterializedInternal<>(Materialized.with(null, null),
                new InternalNameProvider() {
                    @Override
                    public String newProcessorName(final String prefix) {
                        return "processorName";
                    }

                    @Override
                    public String newStoreName(final String prefix) {
                        return GLOBAL_STORE_NAME;
                    }
                },
                "store-"
            );

        final ProcessorSupplier<Object, Object, Void, Void> processorSupplier = () ->
            new ContextualProcessor<>() {
                @Override
                public void process(final Record<Object, Object> record) {
                }
            };

        final StoreFactory storeFactory =
                new KeyValueStoreMaterializer<>(materialized).withLoggingDisabled();
        final StoreBuilder<?> storeBuilder = new StoreFactory.FactoryWrappingStoreBuilder<>(storeFactory);
        builder.addGlobalStore(
            "sourceName",
            null,
            null,
            null,
            GLOBAL_STORE_TOPIC_NAME,
            "processorName",
            new StoreDelegatingProcessorSupplier<>(processorSupplier, Set.of(storeBuilder)),
            false
        );

        baseDirectoryName = TestUtils.tempDirectory().getAbsolutePath();
        final HashMap<String, Object> properties = getStreamProperties();
        config = new StreamsConfig(properties);
        globalStreamThread = new GlobalStreamThread(
            builder.rewriteTopology(config).buildGlobalStateTopology(),
            config,
            mockConsumer,
            new StateDirectory(config, time, true),
            0,
            -1L,
            new StreamsMetricsImpl(new Metrics(), "test-client", time),
            time,
            "clientId",
            stateRestoreListener,
            e -> { }
        );
    }

    @AfterEach
    public void clearInterruptStatus() {
        // some tests call run() on the test thread, which JUnit may reuse
        Thread.interrupted();
    }

    @Test
    public void shouldThrowStreamsExceptionOnStartupIfThereIsAStreamsException() throws Exception {
        // should throw as the MockConsumer hasn't been configured and there are no
        // partitions available
        final StateStore globalStore = builder.globalStateStores().get(GLOBAL_STORE_NAME);
        assertThrows(StreamsException.class,
            () -> globalStreamThread.start(),
            "Should have thrown StreamsException if start up failed.");

        globalStreamThread.join();
        assertFalse(globalStore.isOpen());
        assertFalse(globalStreamThread.stillRunning());
    }

    @Test
    public void shouldThrowStreamsExceptionOnStartupIfExceptionOccurred() throws Exception {
        final MockConsumer<byte[], byte[]> mockConsumer = new MockConsumer<>(AutoOffsetResetStrategy.EARLIEST.name()) {
            @Override
            public List<PartitionInfo> partitionsFor(final String topic) {
                throw new RuntimeException("KABOOM!");
            }
        };
        final StateStore globalStore = builder.globalStateStores().get(GLOBAL_STORE_NAME);
        globalStreamThread = new GlobalStreamThread(
            builder.buildGlobalStateTopology(),
            config,
            mockConsumer,
            new StateDirectory(config, time, true),
            0,
            -1L,
            new StreamsMetricsImpl(new Metrics(), "test-client", time),
            time,
            "clientId",
            stateRestoreListener,
            e -> { }
        );

        final StreamsException exception = assertThrows(
            StreamsException.class,
            globalStreamThread::start,
            "Should have thrown StreamsException if start up failed");
        assertInstanceOf(RuntimeException.class, exception.getCause());
        assertEquals("KABOOM!", exception.getCause().getMessage());
        globalStreamThread.join();
        assertFalse(globalStore.isOpen());
        assertFalse(globalStreamThread.stillRunning());
    }

    @Test
    public void shouldAllowResizingMaxUncommittedBytesBeforeStart() {
        // Invoking the resize should be safe before the thread has started.
        globalStreamThread.resizeMaxUncommittedBytes(4096L);
    }

    @Test
    public void shouldAllowResizingMaxUncommittedBytesWhileRunning() throws Exception {
        initializeConsumer();
        startAndSwallowError();

        TestUtils.waitForCondition(
            () -> globalStreamThread.state() == RUNNING,
            10 * 1000,
            "Thread never started.");

        globalStreamThread.resizeMaxUncommittedBytes(4096L);
        assertTrue(globalStreamThread.stillRunning());

        globalStreamThread.shutdown();
        globalStreamThread.join();
    }

    @Test
    public void shouldBeRunningAfterSuccessfulStart() throws Exception {
        initializeConsumer();
        startAndSwallowError();
        assertTrue(globalStreamThread.stillRunning());

        globalStreamThread.shutdown();
        globalStreamThread.join();
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS)
    public void shouldStopRunningWhenClosedByUser() throws Exception {
        initializeConsumer();
        startAndSwallowError();
        globalStreamThread.shutdown();
        globalStreamThread.join();
        assertEquals(GlobalStreamThread.State.DEAD, globalStreamThread.state());
    }

    @Test
    public void shouldCloseStateStoresOnClose() throws Exception {
        initializeConsumer();
        startAndSwallowError();
        final StateStore globalStore = builder.globalStateStores().get(GLOBAL_STORE_NAME);
        assertTrue(globalStore.isOpen());
        globalStreamThread.shutdown();
        globalStreamThread.join();
        assertFalse(globalStore.isOpen());
    }

    @Test
    public void shouldStayDeadAfterTwoCloses() throws Exception {
        initializeConsumer();
        startAndSwallowError();
        globalStreamThread.shutdown();
        globalStreamThread.join();
        globalStreamThread.shutdown();

        assertEquals(GlobalStreamThread.State.DEAD, globalStreamThread.state());
    }

    @Test
    public void shouldTransitionToRunningOnStart() throws Exception {
        initializeConsumer();
        startAndSwallowError();

        TestUtils.waitForCondition(
            () -> globalStreamThread.state() == RUNNING,
            10 * 1000,
            "Thread never started.");

        globalStreamThread.shutdown();
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS)
    public void shouldShutdownDuringBootstrap() throws Exception {
        initializeConsumer();
        mockConsumer.updateEndOffsets(Collections.singletonMap(topicPartition, 1_000_000L));

        final ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            final Future<?> shutdownFuture = executor.submit(() -> {
                try {
                    TestUtils.waitForCondition(
                        () -> stateRestoreListener.storeNameCalledStates.containsKey(MockStateRestoreListener.RESTORE_START),
                        10 * 1000L,
                        "Bootstrap restore never started.");
                } catch (final Exception e) {
                    throw new RuntimeException(e);
                }
                globalStreamThread.shutdown();
            });

            startAndSwallowError();
            shutdownFuture.get(30, TimeUnit.SECONDS);
            globalStreamThread.join();
        } finally {
            executor.shutdownNow();
            executor.awaitTermination(10, TimeUnit.SECONDS);
        }

        assertEquals(DEAD, globalStreamThread.state());
    }

    @Test
    public void shouldThrowStreamsExceptionOnStartupIfWakeupOccursWithoutShutdown() throws Exception {
        final MockConsumer<byte[], byte[]> wakeupOnPartitionsFor = new MockConsumer<>(AutoOffsetResetStrategy.NONE.name()) {
            @Override
            public List<PartitionInfo> partitionsFor(final String topic) {
                throw new WakeupException();
            }
        };
        globalStreamThread = new GlobalStreamThread(
            builder.rewriteTopology(config).buildGlobalStateTopology(),
            config,
            wakeupOnPartitionsFor,
            new StateDirectory(config, time, true),
            0,
            -1L,
            new StreamsMetricsImpl(new Metrics(), "test-client", time),
            time,
            "clientId",
            stateRestoreListener,
            e -> { }
        );

        final StreamsException e = assertThrows(StreamsException.class, () -> globalStreamThread.start());
        assertInstanceOf(WakeupException.class, e.getCause());

        globalStreamThread.join();
        assertFalse(globalStreamThread.stillRunning());
    }

    @Test
    public void shouldDieOnInvalidOffsetExceptionDuringStartup() throws Exception {
        final StateStore globalStore = builder.globalStateStores().get(GLOBAL_STORE_NAME);
        initializeConsumer();
        // raise the end offset so that restoration polls during initialization and hits the exception there
        mockConsumer.updateEndOffsets(Collections.singletonMap(topicPartition, 1L));
        mockConsumer.setPollException(invalidOffsetException());

        try {
            final StreamsException e = assertThrows(StreamsException.class,
                () -> globalStreamThread.start(),
                "Should have thrown StreamsException if start up failed.");
            assertInstanceOf(InvalidOffsetException.class, e.getCause());

            TestUtils.waitForCondition(
                () -> globalStreamThread.state() == DEAD,
                10 * 1000,
                "GlobalStreamThread should have died."
            );
        } finally {
            globalStreamThread.shutdown();
            globalStreamThread.join(10 * 1000);
        }

        assertFalse(globalStreamThread.isAlive());
        assertFalse(globalStore.isOpen());
        assertFalse(new File(baseDirectoryName + File.separator + "testAppId" + File.separator + "global").exists());
    }

    @Test
    public void shouldWipeGlobalStateDirectoryOnTaskCorruptedExceptionDuringStartup() throws Exception {
        final InternalTopologyBuilder builderWithCorruptedStore = new InternalTopologyBuilder();

        final ProcessorSupplier<Object, Object, Void, Void> processorSupplier = () ->
            new ContextualProcessor<>() {
                @Override
                public void process(final Record<Object, Object> record) {
                }
            };

        final StateStore corruptedStore = mock(StateStore.class);
        doThrow(new TaskCorruptedException(Set.of(new TaskId(-1, -1)))).when(corruptedStore).init(any(), any());

        @SuppressWarnings("unchecked")
        final StoreBuilder<StateStore> corruptedStoreBuilder = mock(StoreBuilder.class);
        when(corruptedStoreBuilder.build()).thenReturn(corruptedStore);

        builderWithCorruptedStore.addGlobalStore(
            "sourceName",
            null,
            null,
            null,
            GLOBAL_STORE_TOPIC_NAME,
            "processorName",
            new StoreDelegatingProcessorSupplier<>(
                processorSupplier,
                Set.of(corruptedStoreBuilder)
            ),
            false
        );

        globalStreamThread = new GlobalStreamThread(
            builderWithCorruptedStore.rewriteTopology(config).buildGlobalStateTopology(),
            config,
            mockConsumer,
            new StateDirectory(config, time, true, false),
            0,
            -1L,
            new StreamsMetricsImpl(new Metrics(), "test-client", time),
            time,
            "clientId",
            stateRestoreListener,
            e -> { }
        );

        final File globalStateDir = new File(baseDirectoryName + File.separator + "testAppId" + File.separator + "global");

        initializeConsumer();

        final StreamsException e = assertThrows(StreamsException.class,
            () -> globalStreamThread.start(),
            "Should have thrown StreamsException if start up failed.");
        assertInstanceOf(TaskCorruptedException.class, e.getCause());

        globalStreamThread.join();

        assertFalse(globalStateDir.exists());
    }

    @Test
    public void shouldWipeGlobalStateDirectoryOnTaskCorruptedExceptionWithAlreadyRegisteredStore() throws Exception {
        final String corruptedStoreTopic = "corrupted-topic";
        final String corruptedStoreName = "corrupted-store";

        final ProcessorSupplier<Object, Object, Void, Void> processorSupplier = () ->
            new ContextualProcessor<>() {
                @Override
                public void process(final Record<Object, Object> record) {
                }
            };

        // name() is stubbed because two global stores must be distinguishable by name
        final StateStore corruptedStore = mock(StateStore.class);
        when(corruptedStore.name()).thenReturn(corruptedStoreName);
        doThrow(new TaskCorruptedException(Set.of(new TaskId(-1, -1)))).when(corruptedStore).init(any(), any());

        @SuppressWarnings("unchecked")
        final StoreBuilder<StateStore> corruptedStoreBuilder = mock(StoreBuilder.class);
        when(corruptedStoreBuilder.name()).thenReturn(corruptedStoreName);
        when(corruptedStoreBuilder.build()).thenReturn(corruptedStore);

        // the healthy store added in before() is registered first, then this store fails to initialize
        builder.addGlobalStore(
            "corruptedSourceName",
            null,
            null,
            null,
            corruptedStoreTopic,
            "corruptedProcessorName",
            new StoreDelegatingProcessorSupplier<>(processorSupplier, Set.of(corruptedStoreBuilder)),
            false
        );

        globalStreamThread = new GlobalStreamThread(
            builder.rewriteTopology(config).buildGlobalStateTopology(),
            config,
            mockConsumer,
            new StateDirectory(config, time, true, false),
            0,
            -1L,
            new StreamsMetricsImpl(new Metrics(), "test-client", time),
            time,
            "clientId",
            stateRestoreListener,
            e -> { }
        );

        final StateStore globalStore = builder.globalStateStores().get(GLOBAL_STORE_NAME);
        final File globalStateDir = new File(baseDirectoryName + File.separator + "testAppId" + File.separator + "global");

        initializeConsumer();
        mockConsumer.updatePartitions(
            corruptedStoreTopic,
            Collections.singletonList(new PartitionInfo(corruptedStoreTopic, 0, null, new Node[0], new Node[0]))
        );

        try {
            final StreamsException e = assertThrows(StreamsException.class,
                () -> globalStreamThread.start(),
                "Should have thrown StreamsException if start up failed.");
            assertInstanceOf(TaskCorruptedException.class, e.getCause());

            TestUtils.waitForCondition(
                () -> globalStreamThread.state() == DEAD,
                10 * 1000,
                "GlobalStreamThread should have died."
            );
        } finally {
            globalStreamThread.shutdown();
            globalStreamThread.join(10 * 1000);
        }

        assertFalse(globalStreamThread.isAlive());
        assertFalse(globalStore.isOpen());
        assertFalse(globalStateDir.exists());
    }

    @Test
    public void shouldDieOnInvalidOffsetExceptionWhileRunning() throws Exception {
        final StateStore globalStore = builder.globalStateStores().get(GLOBAL_STORE_NAME);
        initializeConsumer();
        startAndSwallowError();

        TestUtils.waitForCondition(
            () -> globalStreamThread.state() == RUNNING,
            10 * 1000,
            "Thread never started.");

        mockConsumer.updateEndOffsets(Collections.singletonMap(topicPartition, 1L));
        mockConsumer.addRecord(record(GLOBAL_STORE_TOPIC_NAME, 0, 0L, "K1".getBytes(), "V1".getBytes()));

        TestUtils.waitForCondition(
            () -> mockConsumer.position(topicPartition) == 1L,
            10 * 1000,
            "Input record never consumed");

        mockConsumer.setPollException(invalidOffsetException());

        TestUtils.waitForCondition(
            () -> globalStreamThread.state() == DEAD,
            10 * 1000,
            "GlobalStreamThread should have died."
        );
        globalStreamThread.join();

        assertFalse(globalStore.isOpen());
        assertFalse(new File(baseDirectoryName + File.separator + "testAppId" + File.separator + "global").exists());
    }

    @Test
    public void shouldClearInterruptStatusBeforeInvokingUncaughtExceptionHandler() {
        final AtomicBoolean interruptedInHandler = new AtomicBoolean(true);
        initializeConsumer();
        interruptOnNextPoll(mockConsumer);
        globalStreamThread.setUncaughtExceptionHandler(
            e -> interruptedInHandler.set(Thread.currentThread().isInterrupted())
        );

        globalStreamThread.run();

        assertFalse(interruptedInHandler.get());
    }

    @Test
    public void shouldClearInterruptStatusBeforeInvokingUncaughtExceptionHandlerOnInvalidOffsetException() {
        final AtomicBoolean interruptedInHandler = new AtomicBoolean(true);
        initializeConsumer();
        mockConsumer.schedulePollTask(() -> {
            Thread.currentThread().interrupt();
            throw invalidOffsetException();
        });
        globalStreamThread.setUncaughtExceptionHandler(
            e -> interruptedInHandler.set(Thread.currentThread().isInterrupted())
        );

        globalStreamThread.run();

        assertFalse(interruptedInHandler.get());
        assertFalse(new File(baseDirectoryName + File.separator + "testAppId" + File.separator + "global").exists());
    }

    @Test
    public void shouldClearInterruptStatusBeforeClosingGlobalConsumer() {
        final AtomicBoolean interruptedOnClose = new AtomicBoolean(true);
        final MockConsumer<byte[], byte[]> consumer = consumerRecordingInterruptStatusOnClose(interruptedOnClose);
        interruptOnNextPoll(consumer);
        globalStreamThread = newGlobalStreamThread(consumer);

        globalStreamThread.run();

        assertFalse(interruptedOnClose.get());
        assertEquals(DEAD, globalStreamThread.state());
    }

    @Test
    public void shouldClearInterruptStatusSetByUncaughtExceptionHandlerDuringShutdown() {
        final AtomicBoolean interruptedOnClose = new AtomicBoolean(true);
        final MockConsumer<byte[], byte[]> consumer = consumerRecordingInterruptStatusOnClose(interruptedOnClose);
        // fail without an interrupt, so that the only interrupt is the one set by the handler
        consumer.setPollException(new KafkaException("KABOOM!"));
        globalStreamThread = newGlobalStreamThread(consumer);
        globalStreamThread.setUncaughtExceptionHandler(e -> Thread.currentThread().interrupt());

        globalStreamThread.run();

        assertFalse(interruptedOnClose.get());
    }

    @Test
    public void shouldClearInterruptStatusBeforeClosingGlobalConsumerWhenUncaughtExceptionHandlerThrows() {
        final AtomicBoolean interruptedOnClose = new AtomicBoolean(true);
        final MockConsumer<byte[], byte[]> consumer = consumerRecordingInterruptStatusOnClose(interruptedOnClose);
        consumer.setPollException(new KafkaException("KABOOM!"));
        globalStreamThread = newGlobalStreamThread(consumer);
        globalStreamThread.setUncaughtExceptionHandler(e -> {
            Thread.currentThread().interrupt();
            throw new RuntimeException("handler failed");
        });

        assertThrows(RuntimeException.class, globalStreamThread::run);

        assertFalse(interruptedOnClose.get());
        assertEquals(DEAD, globalStreamThread.state());
    }

    @Test
    public void shouldClearInterruptStatusBeforeClosingGlobalConsumerWhenInitializationFails() {
        final AtomicBoolean interruptedOnClose = new AtomicBoolean(true);
        final MockConsumer<byte[], byte[]> consumer = consumerRecordingInterruptStatusOnClose(interruptedOnClose);
        // the end offset must be ahead of the start offset, otherwise the restoration does not poll
        consumer.updateEndOffsets(Collections.singletonMap(topicPartition, 1L));
        interruptOnNextPoll(consumer);
        globalStreamThread = newGlobalStreamThread(consumer);

        globalStreamThread.run();

        assertFalse(interruptedOnClose.get());
        assertEquals(DEAD, globalStreamThread.state());
    }

    @Test
    public void shouldGetGlobalConsumerClientInstanceId() throws Exception {
        initializeConsumer();
        startAndSwallowError();

        final Uuid instanceId = Uuid.randomUuid();
        mockConsumer.setClientInstanceId(instanceId);

        try {
            final KafkaFuture<Uuid> future = globalStreamThread.globalConsumerInstanceId(Duration.ZERO);
            final Uuid result = future.get();

            assertEquals(instanceId, result);
        } finally {
            globalStreamThread.shutdown();
            globalStreamThread.join();
        }
    }

    @Test
    public void shouldGetGlobalConsumerClientInstanceIdWithInternalTimeoutException() throws Exception {
        initializeConsumer();
        startAndSwallowError();

        final Uuid instanceId = Uuid.randomUuid();
        mockConsumer.setClientInstanceId(instanceId);
        mockConsumer.injectTimeoutException(5);

        try {
            final KafkaFuture<Uuid> future = globalStreamThread.globalConsumerInstanceId(Duration.ZERO);
            final Uuid result = future.get();

            assertEquals(instanceId, result);
        } finally {
            globalStreamThread.shutdown();
            globalStreamThread.join();
        }
    }

    @Test
    public void shouldReturnNullIfTelemetryDisabled() throws Exception {
        initializeConsumer();
        mockConsumer.disableTelemetry();
        startAndSwallowError();

        try {
            final KafkaFuture<Uuid> future = globalStreamThread.globalConsumerInstanceId(Duration.ZERO);
            final Uuid result = future.get();

            assertNull(result);
        } finally {
            globalStreamThread.shutdown();
            globalStreamThread.join();
        }
    }

    @Test
    public void shouldReturnErrorIfInstanceIdNotInitialized() throws Exception {
        initializeConsumer();
        startAndSwallowError();

        try {
            final KafkaFuture<Uuid> future = globalStreamThread.globalConsumerInstanceId(Duration.ZERO);

            final ExecutionException error = assertThrows(ExecutionException.class, future::get);
            assertInstanceOf(UnsupportedOperationException.class, error.getCause());
            assertEquals("clientInstanceId not set", error.getCause().getMessage());
        } finally {
            globalStreamThread.shutdown();
            globalStreamThread.join();
        }
    }

    @Test
    public void shouldTimeOutOnGlobalConsumerInstanceId() throws Exception {
        initializeConsumer();
        startAndSwallowError();

        final Uuid instanceId = Uuid.randomUuid();
        mockConsumer.setClientInstanceId(instanceId);
        mockConsumer.injectTimeoutException(-1);

        try {
            final KafkaFuture<Uuid> future = globalStreamThread.globalConsumerInstanceId(Duration.ZERO);
            time.sleep(1L);

            final ExecutionException error = assertThrows(ExecutionException.class, future::get);
            assertInstanceOf(TimeoutException.class, error.getCause());
            assertEquals("Could not retrieve global consumer client instance id.", error.getCause().getMessage());
        } finally {
            globalStreamThread.shutdown();
            globalStreamThread.join();
        }
    }

    @Test
    public void shouldThrowStreamsExceptionOnStartupIfThrowableOccurred() throws Exception {
        final String exceptionMessage = "Throwable occurred!";
        final MockConsumer<byte[], byte[]> consumer = new MockConsumer<>(AutoOffsetResetStrategy.EARLIEST.name()) {
            @Override
            public List<PartitionInfo> partitionsFor(final String topic) {
                throw new ExceptionInInitializerError(exceptionMessage);
            }
        };
        final StateStore globalStore = builder.globalStateStores().get(GLOBAL_STORE_NAME);
        globalStreamThread = new GlobalStreamThread(
                builder.buildGlobalStateTopology(),
                config,
                consumer,
                new StateDirectory(config, time, true),
                0,
                -1L,
                new StreamsMetricsImpl(new Metrics(), "test-client", time),
                time,
                "clientId",
                stateRestoreListener,
                e -> { }
        );

        final StreamsException exception = assertThrows(
            StreamsException.class,
            globalStreamThread::start,
            "Should have thrown StreamsException if start up failed");
        assertInstanceOf(Throwable.class, exception.getCause());
        assertEquals(exceptionMessage, exception.getCause().getMessage());
        globalStreamThread.join();
        assertFalse(globalStore.isOpen());
        assertFalse(globalStreamThread.stillRunning());
    }

    private HashMap<String, Object> getStreamProperties() {
        final HashMap<String, Object> properties = new HashMap<>();
        properties.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "blah");
        properties.put(StreamsConfig.APPLICATION_ID_CONFIG, "testAppId");
        properties.put(StreamsConfig.STATE_DIR_CONFIG, baseDirectoryName);
        properties.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.ByteArraySerde.class.getName());
        properties.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.ByteArraySerde.class.getName());
        return properties;
    }

    private void initializeConsumer() {
        initializeConsumer(mockConsumer);
    }

    private void initializeConsumer(final MockConsumer<byte[], byte[]> consumer) {
        consumer.updatePartitions(
            GLOBAL_STORE_TOPIC_NAME,
            Collections.singletonList(new PartitionInfo(
                GLOBAL_STORE_TOPIC_NAME,
                0,
                null,
                new Node[0],
                new Node[0])));
        consumer.updateBeginningOffsets(Collections.singletonMap(topicPartition, 0L));
        consumer.updateEndOffsets(Collections.singletonMap(topicPartition, 0L));
        consumer.assign(Collections.singleton(topicPartition));
    }

    private InvalidOffsetException invalidOffsetException() {
        return new InvalidOffsetException("Try Again!") {
            @Override
            public Set<TopicPartition> partitions() {
                return Collections.singleton(topicPartition);
            }
        };
    }

    private static void interruptOnNextPoll(final MockConsumer<byte[], byte[]> consumer) {
        // the exception is created on the polling thread, since its constructor sets the interrupt status
        consumer.schedulePollTask(() -> {
            throw new InterruptException(new InterruptedException());
        });
    }

    private MockConsumer<byte[], byte[]> consumerRecordingInterruptStatusOnClose(final AtomicBoolean interruptedOnClose) {
        final MockConsumer<byte[], byte[]> consumer = new MockConsumer<>(AutoOffsetResetStrategy.NONE.name()) {
            @Override
            public void close() {
                interruptedOnClose.set(Thread.currentThread().isInterrupted());
                super.close();
            }
        };
        initializeConsumer(consumer);
        return consumer;
    }

    private GlobalStreamThread newGlobalStreamThread(final MockConsumer<byte[], byte[]> consumer) {
        return new GlobalStreamThread(
            builder.buildGlobalStateTopology(),
            config,
            consumer,
            new StateDirectory(config, time, true),
            0,
            -1L,
            new StreamsMetricsImpl(new Metrics(), "test-client", time),
            time,
            "clientId",
            stateRestoreListener,
            e -> { }
        );
    }

    private void startAndSwallowError() {
        try {
            globalStreamThread.start();
        } catch (final IllegalStateException ignored) {
        }
    }
}
