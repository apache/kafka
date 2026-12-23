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
package org.apache.kafka.streams;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.DoubleDeserializer;
import org.apache.kafka.common.serialization.DoubleSerializer;
import org.apache.kafka.common.serialization.IntegerDeserializer;
import org.apache.kafka.common.serialization.IntegerSerializer;
import org.apache.kafka.common.serialization.LongDeserializer;
import org.apache.kafka.common.serialization.LongSerializer;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.serialization.Serializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.common.utils.Time;
import org.apache.kafka.streams.errors.DeserializationExceptionHandler;
import org.apache.kafka.streams.errors.ErrorHandlerContext;
import org.apache.kafka.streams.errors.LogAndContinueExceptionHandler;
import org.apache.kafka.streams.errors.LogAndFailExceptionHandler;
import org.apache.kafka.streams.errors.ProcessorStateException;
import org.apache.kafka.streams.errors.StreamsException;
import org.apache.kafka.streams.errors.TopologyException;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KTable;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.TableJoined;
import org.apache.kafka.streams.processor.PunctuationType;
import org.apache.kafka.streams.processor.Punctuator;
import org.apache.kafka.streams.processor.StateStore;
import org.apache.kafka.streams.processor.StateStoreContext;
import org.apache.kafka.streams.processor.TaskId;
import org.apache.kafka.streams.processor.api.Processor;
import org.apache.kafka.streams.processor.api.ProcessorContext;
import org.apache.kafka.streams.processor.api.ProcessorSupplier;
import org.apache.kafka.streams.processor.api.Record;
import org.apache.kafka.streams.processor.api.RecordMetadata;
import org.apache.kafka.streams.state.KeyValueBytesStoreSupplier;
import org.apache.kafka.streams.state.KeyValueIterator;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.streams.state.Stores;
import org.apache.kafka.streams.state.internals.InMemoryKeyValueStore;
import org.apache.kafka.streams.state.internals.KeyValueStoreBuilder;
import org.apache.kafka.streams.test.TestRecord;
import org.apache.kafka.test.TestUtils;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.File;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import java.util.regex.Pattern;

import static org.apache.kafka.common.utils.Utils.mkEntry;
import static org.apache.kafka.common.utils.Utils.mkMap;
import static org.apache.kafka.common.utils.Utils.mkProperties;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public abstract class TopologyTestDriverTest {

    TopologyTestDriverTest(final Map<String, String> overrides) {
        config = mkProperties(mkMap(
                mkEntry(StreamsConfig.APPLICATION_ID_CONFIG, "test-TopologyTestDriver"),
                mkEntry(StreamsConfig.STATE_DIR_CONFIG, TestUtils.tempDirectory().getAbsolutePath())
        ));
        config.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.ByteArraySerde.class);
        config.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.ByteArraySerde.class);
        config.putAll(overrides);
    }

    private static final String SOURCE_TOPIC_1 = "source-topic-1";
    private static final String SOURCE_TOPIC_2 = "source-topic-2";
    private static final String SINK_TOPIC_1 = "sink-topic-1";
    private static final String SINK_TOPIC_2 = "sink-topic-2";

    private final Headers headers = new RecordHeaders(new Header[]{new RecordHeader("key", "value".getBytes())});

    private final byte[] key1 = new byte[0];
    private final byte[] value1 = new byte[0];
    private final long timestamp1 = 42L;
    private final TestRecord<byte[], byte[]> testRecord1 = new TestRecord<>(key1, value1, headers, timestamp1);

    private final byte[] key2 = new byte[0];
    private final byte[] value2 = new byte[0];
    private final long timestamp2 = 43L;

    private TopologyTestDriver testDriver;
    private final Properties config;
    private KeyValueStore<String, Long> store;

    private final StringDeserializer stringDeserializer = new StringDeserializer();
    private final LongDeserializer longDeserializer = new LongDeserializer();

    private static final class TTDTestRecord {
        private final Object key;
        private final Object value;
        private final long timestamp;
        private final long offset;
        private final String topic;
        private final Headers headers;

        TTDTestRecord(final String newTopic,
                      final TestRecord<byte[], byte[]> consumerRecord,
                      final long newOffset) {
            key = consumerRecord.key();
            value = consumerRecord.value();
            timestamp = consumerRecord.timestamp();
            offset = newOffset;
            topic = newTopic;
            headers = consumerRecord.headers();
        }

        TTDTestRecord(final Object key,
                      final Object value,
                      final Headers headers,
                      final long timestamp,
                      final long offset,
                      final String topic) {
            this.key = key;
            this.value = value;
            this.headers = headers;
            this.timestamp = timestamp;
            this.offset = offset;
            this.topic = topic;
        }

        @Override
        public String toString() {
            return "key: " + key +
                   ", value: " + value +
                   ", timestamp: " + timestamp +
                   ", offset: " + offset +
                   ", topic: " + topic +
                   ", num.headers: " + (headers == null ? "null" : headers.toArray().length);
        }

        @Override
        public boolean equals(final Object o) {
            if (this == o) {
                return true;
            }
            if (o == null || getClass() != o.getClass()) {
                return false;
            }
            final TTDTestRecord record = (TTDTestRecord) o;
            return timestamp == record.timestamp &&
                offset == record.offset &&
                Objects.equals(key, record.key) &&
                Objects.equals(value, record.value) &&
                Objects.equals(topic, record.topic) &&
                Objects.equals(headers, record.headers);
        }

        @Override
        public int hashCode() {
            return Objects.hash(key, value, headers, timestamp, offset, topic);
        }
    }

    private static final class Punctuation {
        private final long intervalMs;
        private final PunctuationType punctuationType;
        private final Punctuator callback;

        Punctuation(final long intervalMs,
                    final PunctuationType punctuationType,
                    final Punctuator callback) {
            this.intervalMs = intervalMs;
            this.punctuationType = punctuationType;
            this.callback = callback;
        }
    }

    private static final class MockPunctuator implements Punctuator {
        private final List<Long> punctuatedAt = new LinkedList<>();

        @Override
        public void punctuate(final long timestamp) {
            punctuatedAt.add(timestamp);
        }
    }

    private static final class MockProcessor implements Processor<Object, Object, Object, Object> {
        private final Collection<Punctuation> punctuations;
        private ProcessorContext<Object, Object> context;

        private boolean initialized = false;
        private boolean closed = false;
        private final List<TTDTestRecord> processedRecords = new ArrayList<>();

        MockProcessor(final Collection<Punctuation> punctuations) {
            this.punctuations = punctuations;
        }

        @Override
        public void init(final ProcessorContext<Object, Object> context) {
            initialized = true;
            this.context = context;
            for (final Punctuation punctuation : punctuations) {
                this.context.schedule(Duration.ofMillis(punctuation.intervalMs), punctuation.punctuationType, punctuation.callback);
            }
        }

        @Override
        public void process(final Record<Object, Object> record) {
            processedRecords.add(new TTDTestRecord(
                record.key(),
                record.value(),
                record.headers(),
                record.timestamp(),
                context.recordMetadata().map(RecordMetadata::offset).orElse(-1L),
                context.recordMetadata().map(RecordMetadata::topic).orElse(null)
            ));
            context.forward(record);
        }

        @Override
        public void close() {
            closed = true;
        }
    }

    private final List<MockProcessor> mockProcessors = new ArrayList<>();

    private final class MockProcessorSupplier implements ProcessorSupplier<Object, Object, Object, Object> {
        private final Collection<Punctuation> punctuations;

        private MockProcessorSupplier() {
            this(Collections.emptySet());
        }

        private MockProcessorSupplier(final Collection<Punctuation> punctuations) {
            this.punctuations = punctuations;
        }

        @Override
        public Processor<Object, Object, Object, Object> get() {
            final MockProcessor mockProcessor = new MockProcessor(punctuations);

            // to keep tests simple, ignore calls from ApiUtils.checkSupplier
            if (!isCheckSupplierCall()) {
                mockProcessors.add(mockProcessor);
            }

            return mockProcessor;
        }

        /**
         * Used to keep tests simple, and ignore calls from {@link org.apache.kafka.streams.internals.ApiUtils#checkSupplier(Supplier)} )}.
         * @return true if the stack context is within a {@link org.apache.kafka.streams.internals.ApiUtils#checkSupplier(Supplier)} )} call
         */
        public boolean isCheckSupplierCall() {
            return Arrays.stream(Thread.currentThread().getStackTrace())
                    .anyMatch(caller -> "org.apache.kafka.streams.internals.ApiUtils".equals(caller.getClassName()) && "checkSupplier".equals(caller.getMethodName()));
        }
    }

    @AfterEach
    public void tearDown() {
        if (testDriver != null) {
            testDriver.close();
        }
    }

    private Topology setupSourceSinkTopology() {
        final Topology topology = new Topology();

        final String sourceName = "source";

        topology.addSource(sourceName, SOURCE_TOPIC_1);
        topology.addSink("sink", SINK_TOPIC_1, sourceName);

        return topology;
    }

    private Topology setupTopologyWithTwoSubtopologies() {
        final Topology topology = new Topology();

        final String sourceName1 = "source-1";
        final String sourceName2 = "source-2";

        topology.addSource(sourceName1, SOURCE_TOPIC_1);
        topology.addSink("sink-1", SINK_TOPIC_1, sourceName1);
        topology.addSource(sourceName2, SINK_TOPIC_1);
        topology.addSink("sink-2", SINK_TOPIC_2, sourceName2);

        return topology;
    }


    private Topology setupSingleProcessorTopology() {
        return setupSingleProcessorTopology(-1, null, null);
    }

    private Topology setupSingleProcessorTopology(final long punctuationIntervalMs,
                                                  final PunctuationType punctuationType,
                                                  final Punctuator callback) {
        final Collection<Punctuation> punctuations;
        if (punctuationIntervalMs > 0 && punctuationType != null && callback != null) {
            punctuations = Collections.singleton(new Punctuation(punctuationIntervalMs, punctuationType, callback));
        } else {
            punctuations = Collections.emptySet();
        }

        final Topology topology = new Topology();

        final String sourceName = "source";

        topology.addSource(sourceName, SOURCE_TOPIC_1);
        topology.addProcessor("processor", new MockProcessorSupplier(punctuations), sourceName);

        return topology;
    }

    private Topology setupMultipleSourceTopology(final String... sourceTopicNames) {
        final Topology topology = new Topology();

        final String[] processorNames = new String[sourceTopicNames.length];
        int i = 0;
        for (final String sourceTopicName : sourceTopicNames) {
            final String sourceName = sourceTopicName + "-source";
            final String processorName = sourceTopicName + "-processor";
            topology.addSource(sourceName, sourceTopicName);
            processorNames[i++] = processorName;
            topology.addProcessor(processorName, new MockProcessorSupplier(), sourceName);
        }
        topology.addSink("sink-topic", SINK_TOPIC_1, processorNames);

        return topology;
    }

    private Topology setupGlobalStoreTopology(final String... sourceTopicNames) {
        if (sourceTopicNames.length == 0) {
            throw new IllegalArgumentException("sourceTopicNames cannot be empty");
        }
        final Topology topology = new Topology();

        for (final String sourceTopicName : sourceTopicNames) {
            topology.addGlobalStore(
                Stores.keyValueStoreBuilder(
                    Stores.inMemoryKeyValueStore(
                        sourceTopicName + "-globalStore"),
                    null,
                    null)
                    .withLoggingDisabled(),
                sourceTopicName,
                null,
                null,
                sourceTopicName,
                sourceTopicName + "-processor",
                () -> new Processor<Object, Object, Void, Void>() {
                    KeyValueStore<Object, Object> store;

                    @Override
                    public void init(final ProcessorContext<Void, Void> context) {
                        store = context.getStateStore(sourceTopicName + "-globalStore");
                    }

                    @Override
                    public void process(final Record<Object, Object> record) {
                        store.put(record.key(), record.value());
                    }
                }
            );
        }

        return topology;
    }

    private Topology setupTopologyWithInternalTopic(final String firstTableName,
                                                    final String secondTableName,
                                                    final String joinName) {
        final StreamsBuilder builder = new StreamsBuilder();

        final KTable<Object, Long> t1 = builder.stream(SOURCE_TOPIC_1)
            .selectKey((k, v) -> v)
            .groupByKey()
            .count(Materialized.as(firstTableName));

        builder.table(SOURCE_TOPIC_2, Materialized.as(secondTableName))
            .join(t1, v -> v, (v1, v2) -> v2, TableJoined.as(joinName));

        return builder.build(config);
    }

    @Test
    public void shouldNotRequireParameters() {
        new TopologyTestDriverBuilder(setupSingleProcessorTopology())
            .withConfig(config)
            .build();
    }

    @Test
    public void shouldThrowWhenConfigIsNull() {
        final NullPointerException exception = assertThrows(
                NullPointerException.class,
                () -> new TopologyTestDriverBuilder(setupSingleProcessorTopology())
                    .withConfig(null));
        assertEquals("config cannot be null", exception.getMessage());
    }

    @Test
    public void shouldAllowUnusedNonStringDefaultConfig() {
        final Properties defaults = new Properties();
        defaults.put("unused.property", new Object());
        final Properties driverConfig = new Properties(defaults);
        driverConfig.putAll(config);

        try (final TopologyTestDriver driver = new TopologyTestDriverBuilder(setupSourceSinkTopology()).withConfig(driverConfig).build()) {
            driver.createInputTopic(SOURCE_TOPIC_1, new ByteArraySerializer(), new ByteArraySerializer())
                .pipeInput(new byte[]{1}, new byte[]{2});
            assertArrayEquals(new byte[]{2}, driver.createOutputTopic(SINK_TOPIC_1, new ByteArrayDeserializer(), new ByteArrayDeserializer()).readValue());
        }
    }

    @Test
    public void shouldPreserveInheritedAndExplicitSerdeConfig() {
        final Properties defaults = new Properties();
        defaults.setProperty(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.StringSerde.class.getName());
        defaults.setProperty(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.StringSerde.class.getName());
        final Properties driverConfig = new Properties(defaults);
        driverConfig.putAll(config);
        driverConfig.remove(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG);
        driverConfig.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.LongSerde.class);

        try (final TopologyTestDriver driver = new TopologyTestDriverBuilder(setupSourceSinkTopology()).withConfig(driverConfig).build()) {
            driver.createInputTopic(SOURCE_TOPIC_1, new StringSerializer(), new LongSerializer()).pipeInput("key", -1L);
            assertEquals(KeyValue.pair("key", -1L), driver.createOutputTopic(SINK_TOPIC_1, new StringDeserializer(), new LongDeserializer()).readKeyValue());
        }

        assertFalse(driverConfig.containsKey(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG));
        assertEquals(Serdes.LongSerde.class, driverConfig.get(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG));
    }

    @Test
    public void shouldInitProcessor() {
        testDriver = new TopologyTestDriverBuilder(setupSingleProcessorTopology())
            .withConfig(config)
            .build();
        assertTrue(mockProcessors.get(0).initialized);
    }

    @Test
    public void shouldCloseProcessor() {
        testDriver = new TopologyTestDriverBuilder(setupSingleProcessorTopology())
            .withConfig(config)
            .build();
        testDriver.close();
        assertTrue(mockProcessors.get(0).closed);
        // As testDriver is already closed, bypassing @AfterEach tearDown testDriver.close().
        testDriver = null;
    }

    @Test
    public void shouldCloseStateStoreAndKeepTaskDirectoryWhenProcessorFailsToInitialize() {
        final Topology topology = new Topology();
        topology.addSource("source", SOURCE_TOPIC_1);
        topology.addProcessor("processor", failingProcessorSupplier("store"), "source");
        topology.addStateStore(
            Stores.keyValueStoreBuilder(Stores.persistentKeyValueStore("store"), Serdes.String(), Serdes.Long()),
            "processor");

        assertThrows(StreamsException.class, () -> new TopologyTestDriverBuilder(topology).withConfig(config).build());

        assertFalse(store.isOpen());
        assertTrue(taskDirectory().exists());
    }

    @Test
    public void shouldCloseStateStoreWhenAnotherStateStoreFailsToInitialize() {
        final Topology topology = new Topology();
        topology.addSource("source", SOURCE_TOPIC_1);
        topology.addProcessor("processor", new MockProcessorSupplier(), "source");
        topology.addStateStore(
            // under exactly-once, a store with a changelog and without a committed offset makes the task corrupted
            Stores.keyValueStoreBuilder(Stores.persistentKeyValueStore("store"), Serdes.String(), Serdes.Long())
                .withLoggingDisabled(),
            "processor");
        final Topology failingTopology = new Topology();
        failingTopology.addSource("source", SOURCE_TOPIC_1);
        failingTopology.addProcessor("processor", new MockProcessorSupplier(), "source");
        failingTopology.addStateStore(
            Stores.keyValueStoreBuilder(Stores.persistentKeyValueStore("store"), Serdes.String(), Serdes.Long())
                .withLoggingDisabled(),
            "processor");
        // the store of a later processor is initialized later, here after the first store has been opened
        failingTopology.addProcessor("failingProcessor", new MockProcessorSupplier(), "source");
        failingTopology.addStateStore(
            Stores.keyValueStoreBuilder(
                storeSupplier(() -> new InMemoryKeyValueStore("failingStore") {
                    @Override
                    public void init(final StateStoreContext stateStoreContext, final StateStore root) {
                        throw new ProcessorStateException("failed to initialize");
                    }
                }),
                Serdes.String(),
                Serdes.Long()),
            "failingProcessor");

        assertThrows(
            ProcessorStateException.class,
            () -> new TopologyTestDriverBuilder(failingTopology).withConfig(config).build());

        assertTrue(storeDirectory("store").exists());
        // RocksDB lets a store be opened again only once it has been closed
        testDriver = new TopologyTestDriverBuilder(topology).withConfig(config).build();
    }

    @Test
    public void shouldKeepStateOfOpenDriverWhenConstructionOfAnotherDriverFails() {
        final Topology topology = new Topology();
        topology.addSource("source", SOURCE_TOPIC_1);
        topology.addProcessor("processor", new MockProcessorSupplier(), "source");
        topology.addStateStore(
            Stores.keyValueStoreBuilder(Stores.persistentKeyValueStore("store"), Serdes.String(), Serdes.Long()),
            "processor");
        testDriver = new TopologyTestDriverBuilder(topology).withConfig(config).build();

        // the store of the open driver holds the lock of RocksDB
        assertThrows(ProcessorStateException.class, () -> new TopologyTestDriverBuilder(topology).withConfig(config).build());

        assertTrue(storeDirectory("store").exists());
    }

    @Test
    public void shouldCloseGlobalStateStoreWhenProcessorFailsToInitializeOnRestore() {
        final Topology topology = new Topology();
        topology.addGlobalStore(
            Stores.keyValueStoreBuilder(Stores.persistentKeyValueStore("globalStore"), Serdes.String(), Serdes.Long())
                .withLoggingDisabled(),
            "source",
            new StringDeserializer(),
            new LongDeserializer(),
            SOURCE_TOPIC_1,
            "processor",
            failingProcessorSupplier("globalStore"));

        assertThrows(IllegalStateException.class, () -> new TopologyTestDriverBuilder(topology).withConfig(config).build());

        assertFalse(store.isOpen());
    }

    @Test
    public void shouldCloseGlobalStateStoreWhenStateStoreFailsToClose() {
        final AtomicReference<StateStore> globalStore = new AtomicReference<>();
        final Topology topology = new Topology();
        topology.addGlobalStore(
            Stores.keyValueStoreBuilder(Stores.persistentKeyValueStore("globalStore"), Serdes.String(), Serdes.Long())
                .withLoggingDisabled(),
            "globalSource",
            new StringDeserializer(),
            new LongDeserializer(),
            SOURCE_TOPIC_2,
            "globalProcessor",
            () -> new Processor<String, Long, Void, Void>() {
                @Override
                public void init(final ProcessorContext<Void, Void> context) {
                    globalStore.set(context.getStateStore("globalStore"));
                }

                @Override
                public void process(final Record<String, Long> record) {
                }
            });
        topology.addSource("source", SOURCE_TOPIC_1);
        topology.addProcessor("processor", failingProcessorSupplier("store"), "source");
        topology.addStateStore(
            Stores.keyValueStoreBuilder(
                storeSupplier(() -> new InMemoryKeyValueStore("store") {
                    @Override
                    public void close() {
                        throw new ProcessorStateException("failed to close");
                    }
                }),
                Serdes.String(),
                Serdes.Long()),
            "processor");

        final StreamsException exception = assertThrows(
            StreamsException.class,
            () -> new TopologyTestDriverBuilder(topology).withConfig(config).build());

        assertInstanceOf(IllegalStateException.class, exception.getCause());
        assertEquals(1, exception.getSuppressed().length);
        assertInstanceOf(ProcessorStateException.class, exception.getSuppressed()[0]);
        assertFalse(globalStore.get().isOpen());
    }

    // the only task of the TopologyTestDriver is 0_0
    private File taskDirectory() {
        final File applicationDirectory = new File(
            config.getProperty(StreamsConfig.STATE_DIR_CONFIG),
            config.getProperty(StreamsConfig.APPLICATION_ID_CONFIG));
        return new File(applicationDirectory, "0_0");
    }

    private File storeDirectory(final String storeName) {
        return new File(taskDirectory(), "rocksdb" + File.separator + storeName);
    }

    private static KeyValueBytesStoreSupplier storeSupplier(final Supplier<KeyValueStore<Bytes, byte[]>> store) {
        return new KeyValueBytesStoreSupplier() {
            @Override
            public String name() {
                return store.get().name();
            }

            @Override
            public KeyValueStore<Bytes, byte[]> get() {
                return store.get();
            }

            @Override
            public String metricsScope() {
                return "in-memory";
            }
        };
    }

    // the processor keeps the store it is connected to, as its failure leaves the test without a driver to get it from
    private ProcessorSupplier<String, Long, Void, Void> failingProcessorSupplier(final String storeName) {
        return () -> new Processor<>() {
            @Override
            public void init(final ProcessorContext<Void, Void> context) {
                store = context.getStateStore(storeName);
                throw new IllegalStateException("failed to initialize");
            }

            @Override
            public void process(final Record<String, Long> record) {
            }
        };
    }

    @Test
    public void shouldThrowForUnknownTopic() {
        testDriver = new TopologyTestDriverBuilder(new Topology()).build();
        assertThrows(
            IllegalArgumentException.class,
            () -> testDriver.pipeRecord(
                "unknownTopic",
                new TestRecord<>((byte[]) null),
                new ByteArraySerializer(),
                new ByteArraySerializer(),
                Instant.now())
        );
    }

    @Test
    public void shouldThrowForMissingTime() {
        testDriver = new TopologyTestDriverBuilder(new Topology()).build();
        assertThrows(
            IllegalStateException.class,
            () -> testDriver.pipeRecord(
                SINK_TOPIC_1,
                new TestRecord<>("value"),
                new StringSerializer(),
                new StringSerializer(),
                null));
    }

    @Test
    public void shouldThrowNoSuchElementExceptionForUnusedOutputTopicWithDynamicRouting() {
        testDriver = new TopologyTestDriverBuilder(setupSourceSinkTopology())
            .withConfig(config)
            .build();
        final TestOutputTopic<String, String> outputTopic = new TestOutputTopic<>(
            testDriver,
            "unused-topic",
            new StringDeserializer(),
            new StringDeserializer()
        );

        assertTrue(outputTopic.isEmpty());
        assertThrows(NoSuchElementException.class, outputTopic::readRecord);
    }

    @Test
    public void shouldCaptureSinkTopicNamesIfWrittenInto() {
        testDriver = new TopologyTestDriverBuilder(setupSourceSinkTopology())
            .withConfig(config)
            .build();

        assertEquals(Collections.emptySet(), testDriver.producedTopicNames());

        pipeRecord(SOURCE_TOPIC_1, testRecord1);
        assertTrue(testDriver.producedTopicNames().contains(SINK_TOPIC_1));
    }

    @Test
    public void shouldCaptureInternalTopicNamesIfWrittenInto() {
        testDriver = new TopologyTestDriverBuilder(
            setupTopologyWithInternalTopic("table1", "table2", "join"))
                .withConfig(config)
                .build();


        assertEquals(Collections.emptySet(), testDriver.producedTopicNames());

        pipeRecord(SOURCE_TOPIC_1, testRecord1);
        assertEquals(
            Set.of(
                config.getProperty(StreamsConfig.APPLICATION_ID_CONFIG) + "-table1-repartition",
                config.getProperty(StreamsConfig.APPLICATION_ID_CONFIG) + "-table1-changelog"
            ),
            testDriver.producedTopicNames()
        );

        pipeRecord(SOURCE_TOPIC_2, testRecord1);
        assertEquals(
            Set.of(
                config.getProperty(StreamsConfig.APPLICATION_ID_CONFIG) + "-table1-repartition",
                config.getProperty(StreamsConfig.APPLICATION_ID_CONFIG) + "-table1-changelog",
                config.getProperty(StreamsConfig.APPLICATION_ID_CONFIG) + "-table2-changelog",
                config.getProperty(StreamsConfig.APPLICATION_ID_CONFIG) + "-join-subscription-registration-topic",
                config.getProperty(StreamsConfig.APPLICATION_ID_CONFIG) + "-join-subscription-store-changelog",
                config.getProperty(StreamsConfig.APPLICATION_ID_CONFIG) + "-join-subscription-response-topic"
            ),
            testDriver.producedTopicNames()
        );
    }

    @Test
    public void shouldCaptureGlobalTopicNameIfWrittenInto() {
        final StreamsBuilder builder = new StreamsBuilder();
        builder.globalTable(SOURCE_TOPIC_1, Materialized.as("globalTable"));
        builder.stream(SOURCE_TOPIC_2).to(SOURCE_TOPIC_1);

        testDriver = new TopologyTestDriverBuilder(builder.build())
            .withConfig(config)
            .build();

        assertEquals(Collections.emptySet(), testDriver.producedTopicNames());

        pipeRecord(SOURCE_TOPIC_2, testRecord1);
        assertEquals(
            Collections.singleton(SOURCE_TOPIC_1),
            testDriver.producedTopicNames()
        );
    }

    @Test
    public void shouldProcessRecordForTopic() {
        testDriver = new TopologyTestDriverBuilder(setupSourceSinkTopology())
            .withConfig(config)
            .build();

        pipeRecord(SOURCE_TOPIC_1, testRecord1);
        final ProducerRecord<byte[], byte[]> outputRecord = testDriver.readRecord(SINK_TOPIC_1);

        assertArrayEquals(key1, outputRecord.key());
        assertArrayEquals(value1, outputRecord.value());
        assertEquals(SINK_TOPIC_1, outputRecord.topic());
    }

    @Test
    public void shouldSetRecordMetadata() {
        testDriver = new TopologyTestDriverBuilder(setupSingleProcessorTopology())
            .withConfig(config)
            .build();

        pipeRecord(SOURCE_TOPIC_1, testRecord1);

        final List<TTDTestRecord> processedRecords = mockProcessors.get(0).processedRecords;
        assertEquals(1, processedRecords.size());

        final TTDTestRecord record = processedRecords.get(0);
        final TTDTestRecord expectedResult = new TTDTestRecord(SOURCE_TOPIC_1, testRecord1, 0L);

        assertEquals(expectedResult, record);
    }

    private void pipeRecord(final String topic, final TestRecord<byte[], byte[]> record) {
        testDriver.pipeRecord(topic, record, new ByteArraySerializer(), new ByteArraySerializer(), null);
    }


    @Test
    public void shouldSendRecordViaCorrectSourceTopic() {
        testDriver = new TopologyTestDriverBuilder(setupMultipleSourceTopology(SOURCE_TOPIC_1, SOURCE_TOPIC_2))
            .withConfig(config)
            .build();

        final List<TTDTestRecord> processedRecords1 = mockProcessors.get(0).processedRecords;
        final List<TTDTestRecord> processedRecords2 = mockProcessors.get(1).processedRecords;

        final TestInputTopic<byte[], byte[]> inputTopic1 = testDriver.createInputTopic(SOURCE_TOPIC_1,
                new ByteArraySerializer(), new ByteArraySerializer());
        final TestInputTopic<byte[], byte[]> inputTopic2 = testDriver.createInputTopic(SOURCE_TOPIC_2,
                new ByteArraySerializer(), new ByteArraySerializer());

        inputTopic1.pipeInput(new TestRecord<>(key1, value1, headers, timestamp1));

        assertEquals(1, processedRecords1.size());
        assertEquals(0, processedRecords2.size());

        TTDTestRecord record = processedRecords1.get(0);
        TTDTestRecord expectedResult = new TTDTestRecord(key1, value1, headers, timestamp1, 0L, SOURCE_TOPIC_1);
        assertEquals(expectedResult, record);

        inputTopic2.pipeInput(new TestRecord<>(key2, value2, Instant.ofEpochMilli(timestamp2)));

        assertEquals(1, processedRecords1.size());
        assertEquals(1, processedRecords2.size());

        record = processedRecords2.get(0);
        expectedResult = new TTDTestRecord(key2, value2, new RecordHeaders((Iterable<Header>) null), timestamp2, 0L, SOURCE_TOPIC_2);
        assertEquals(expectedResult, record);
    }

    @SuppressWarnings("resource")
    @Test
    public void shouldUseSourceSpecificDeserializers() {
        final Topology topology = new Topology();

        final String sourceName1 = "source-1";
        final String sourceName2 = "source-2";
        final String processor = "processor";

        topology.addSource(sourceName1, new LongDeserializer(), new StringDeserializer(), SOURCE_TOPIC_1);
        topology.addSource(sourceName2, new IntegerDeserializer(), new DoubleDeserializer(), SOURCE_TOPIC_2);
        topology.addProcessor(processor, new MockProcessorSupplier(), sourceName1, sourceName2);
        topology.addSink(
            "sink",
            SINK_TOPIC_1,
            (topic, data) -> {
                if (data instanceof Long) {
                    return new LongSerializer().serialize(topic, (Long) data);
                }
                return new IntegerSerializer().serialize(topic, (Integer) data);
            },
            (topic, data) -> {
                if (data instanceof String) {
                    return new StringSerializer().serialize(topic, (String) data);
                }
                return new DoubleSerializer().serialize(topic, (Double) data);
            },
            processor);

        testDriver = new TopologyTestDriverBuilder(topology).build();

        final Long source1Key = 42L;
        final String source1Value = "anyString";
        final Integer source2Key = 73;
        final Double source2Value = 3.14;

        final TestRecord<Long, String> consumerRecord1 = new TestRecord<>(source1Key, source1Value);
        final TestRecord<Integer, Double> consumerRecord2 = new TestRecord<>(source2Key, source2Value);

        testDriver.pipeRecord(SOURCE_TOPIC_1,
                consumerRecord1,
                new LongSerializer(),
                new StringSerializer(),
                Instant.now());
        final TestRecord<Long, String> result1 =
            testDriver.readRecord(SINK_TOPIC_1, new LongDeserializer(), new StringDeserializer());
        assertEquals(source1Key, result1.getKey());
        assertEquals(source1Value, result1.getValue());

        testDriver.pipeRecord(SOURCE_TOPIC_2,
                consumerRecord2,
                new IntegerSerializer(),
                new DoubleSerializer(),
                Instant.now());
        final TestRecord<Integer, Double> result2 =
            testDriver.readRecord(SINK_TOPIC_1, new IntegerDeserializer(), new DoubleDeserializer());
        assertEquals(source2Key, result2.getKey());
        assertEquals(source2Value, result2.getValue());
    }

    @Test
    public void shouldPassRecordHeadersIntoSerializersAndDeserializers() {
        testDriver = new TopologyTestDriverBuilder(setupSourceSinkTopology())
            .withConfig(config)
            .build();

        final AtomicBoolean passedHeadersToKeySerializer = new AtomicBoolean(false);
        final AtomicBoolean passedHeadersToValueSerializer = new AtomicBoolean(false);
        final AtomicBoolean passedHeadersToKeyDeserializer = new AtomicBoolean(false);
        final AtomicBoolean passedHeadersToValueDeserializer = new AtomicBoolean(false);

        final Serializer<byte[]> keySerializer = new ByteArraySerializer() {
            @Override
            public byte[] serialize(final String topic, final Headers headers, final byte[] data) {
                passedHeadersToKeySerializer.set(true);
                return serialize(topic, data);
            }
        };
        final Serializer<byte[]> valueSerializer = new ByteArraySerializer() {
            @Override
            public byte[] serialize(final String topic, final Headers headers, final byte[] data) {
                passedHeadersToValueSerializer.set(true);
                return serialize(topic, data);
            }
        };

        final Deserializer<byte[]> keyDeserializer = new ByteArrayDeserializer() {
            @Override
            public byte[] deserialize(final String topic, final Headers headers, final byte[] data) {
                passedHeadersToKeyDeserializer.set(true);
                return deserialize(topic, data);
            }
        };
        final Deserializer<byte[]> valueDeserializer = new ByteArrayDeserializer() {
            @Override
            public byte[] deserialize(final String topic, final Headers headers, final byte[] data) {
                passedHeadersToValueDeserializer.set(true);
                return deserialize(topic, data);
            }
        };

        final TestInputTopic<byte[], byte[]> inputTopic = testDriver.createInputTopic(SOURCE_TOPIC_1, keySerializer, valueSerializer);
        final TestOutputTopic<byte[], byte[]> outputTopic = testDriver.createOutputTopic(SINK_TOPIC_1, keyDeserializer, valueDeserializer);
        inputTopic.pipeInput(testRecord1);
        outputTopic.readRecord();

        assertTrue(passedHeadersToKeySerializer.get());
        assertTrue(passedHeadersToValueSerializer.get());
        assertTrue(passedHeadersToKeyDeserializer.get());
        assertTrue(passedHeadersToValueDeserializer.get());
    }

    @Test
    public void shouldUseSinkSpecificSerializers() {
        final Topology topology = new Topology();

        final String sourceName1 = "source-1";
        final String sourceName2 = "source-2";

        topology.addSource(sourceName1, new LongDeserializer(), new StringDeserializer(), SOURCE_TOPIC_1);
        topology.addSource(sourceName2, new IntegerDeserializer(), new DoubleDeserializer(), SOURCE_TOPIC_2);
        topology.addSink("sink-1", SINK_TOPIC_1, new LongSerializer(), new StringSerializer(), sourceName1);
        topology.addSink("sink-2", SINK_TOPIC_2, new IntegerSerializer(), new DoubleSerializer(), sourceName2);

        testDriver = new TopologyTestDriverBuilder(topology).build();

        final Long source1Key = 42L;
        final String source1Value = "anyString";
        final Integer source2Key = 73;
        final Double source2Value = 3.14;

        final TestRecord<Long, String> consumerRecord1 = new TestRecord<>(source1Key, source1Value);
        final TestRecord<Integer, Double> consumerRecord2 = new TestRecord<>(source2Key, source2Value);

        testDriver.pipeRecord(SOURCE_TOPIC_1,
                consumerRecord1,
                new LongSerializer(),
                new StringSerializer(),
                Instant.now());
        final TestRecord<Long, String> result1 =
                testDriver.readRecord(SINK_TOPIC_1, new LongDeserializer(), new StringDeserializer());
        assertEquals(source1Key, result1.getKey());
        assertEquals(source1Value, result1.getValue());

        testDriver.pipeRecord(SOURCE_TOPIC_2,
                consumerRecord2,
                new IntegerSerializer(),
                new DoubleSerializer(),
                Instant.now());
        final TestRecord<Integer, Double> result2 =
                testDriver.readRecord(SINK_TOPIC_2, new IntegerDeserializer(), new DoubleDeserializer());
        assertEquals(source2Key, result2.getKey());
        assertEquals(source2Value, result2.getValue());
    }

    @Test
    public void shouldForwardRecordsFromSubtopologyToSubtopology() {
        testDriver = new TopologyTestDriverBuilder(setupTopologyWithTwoSubtopologies())
            .withConfig(config)
            .build();

        pipeRecord(SOURCE_TOPIC_1, testRecord1);

        ProducerRecord<byte[], byte[]> outputRecord = testDriver.readRecord(SINK_TOPIC_1);
        assertArrayEquals(key1, outputRecord.key());
        assertArrayEquals(value1, outputRecord.value());
        assertEquals(SINK_TOPIC_1, outputRecord.topic());

        outputRecord = testDriver.readRecord(SINK_TOPIC_2);
        assertArrayEquals(key1, outputRecord.key());
        assertArrayEquals(value1, outputRecord.value());
        assertEquals(SINK_TOPIC_2, outputRecord.topic());
    }

    @Test
    public void shouldPopulateGlobalStore() {
        testDriver = new TopologyTestDriverBuilder(setupGlobalStoreTopology(SOURCE_TOPIC_1)).withConfig(config).build();

        final KeyValueStore<byte[], byte[]> globalStore = testDriver.getKeyValueStore(SOURCE_TOPIC_1 + "-globalStore");
        assertNotNull(globalStore);
        assertNotNull(testDriver.getAllStateStores().get(SOURCE_TOPIC_1 + "-globalStore"));

        pipeRecord(SOURCE_TOPIC_1, testRecord1);

        assertEquals(testRecord1.value(), globalStore.get(testRecord1.key()));
    }

    @Test
    public void shouldPunctuateOnStreamsTime() {
        final MockPunctuator mockPunctuator = new MockPunctuator();
        testDriver = new TopologyTestDriverBuilder(
            setupSingleProcessorTopology(10L, PunctuationType.STREAM_TIME, mockPunctuator))
                .withConfig(config)
                .build();

        final List<Long> expectedPunctuations = new LinkedList<>();

        expectedPunctuations.add(42L);
        pipeRecord(SOURCE_TOPIC_1, new TestRecord<>(key1, value1, null, 42L));
        assertEquals(expectedPunctuations, mockPunctuator.punctuatedAt);

        pipeRecord(SOURCE_TOPIC_1, new TestRecord<>(key1, value1, null, 42L));
        assertEquals(expectedPunctuations, mockPunctuator.punctuatedAt);

        expectedPunctuations.add(51L);
        pipeRecord(SOURCE_TOPIC_1, new TestRecord<>(key1, value1, null, 51L));
        assertEquals(expectedPunctuations, mockPunctuator.punctuatedAt);

        pipeRecord(SOURCE_TOPIC_1, new TestRecord<>(key1, value1, null, 52L));
        assertEquals(expectedPunctuations, mockPunctuator.punctuatedAt);

        expectedPunctuations.add(61L);
        pipeRecord(SOURCE_TOPIC_1, new TestRecord<>(key1, value1, null, 61L));
        assertEquals(expectedPunctuations, mockPunctuator.punctuatedAt);

        pipeRecord(SOURCE_TOPIC_1, new TestRecord<>(key1, value1, null, 65L));
        assertEquals(expectedPunctuations, mockPunctuator.punctuatedAt);

        expectedPunctuations.add(71L);
        pipeRecord(SOURCE_TOPIC_1, new TestRecord<>(key1, value1, null, 71L));
        assertEquals(expectedPunctuations, mockPunctuator.punctuatedAt);

        pipeRecord(SOURCE_TOPIC_1, new TestRecord<>(key1, value1, null, 72L));
        assertEquals(expectedPunctuations, mockPunctuator.punctuatedAt);

        expectedPunctuations.add(95L);
        pipeRecord(SOURCE_TOPIC_1, new TestRecord<>(key1, value1, null, 95L));
        assertEquals(expectedPunctuations, mockPunctuator.punctuatedAt);

        expectedPunctuations.add(101L);
        pipeRecord(SOURCE_TOPIC_1, new TestRecord<>(key1, value1, null, 101L));
        assertEquals(expectedPunctuations, mockPunctuator.punctuatedAt);

        pipeRecord(SOURCE_TOPIC_1, new TestRecord<>(key1, value1, null, 102L));
        assertEquals(expectedPunctuations, mockPunctuator.punctuatedAt);
    }

    @Test
    public void shouldPunctuateOnWallClockTime() {
        final MockPunctuator mockPunctuator = new MockPunctuator();
        testDriver = new TopologyTestDriverBuilder(
            setupSingleProcessorTopology(10L, PunctuationType.WALL_CLOCK_TIME, mockPunctuator))
                .withConfig(config)
                .withInitialWallClockTime(Instant.ofEpochMilli(0L))
                .build();

        final List<Long> expectedPunctuations = new LinkedList<>();

        testDriver.advanceWallClockTime(Duration.ofMillis(5L));
        assertEquals(expectedPunctuations, mockPunctuator.punctuatedAt);

        expectedPunctuations.add(14L);
        testDriver.advanceWallClockTime(Duration.ofMillis(9L));
        assertEquals(expectedPunctuations, mockPunctuator.punctuatedAt);

        testDriver.advanceWallClockTime(Duration.ofMillis(1L));
        assertEquals(expectedPunctuations, mockPunctuator.punctuatedAt);

        expectedPunctuations.add(35L);
        testDriver.advanceWallClockTime(Duration.ofMillis(20L));
        assertEquals(expectedPunctuations, mockPunctuator.punctuatedAt);

        expectedPunctuations.add(40L);
        testDriver.advanceWallClockTime(Duration.ofMillis(5L));
        assertEquals(expectedPunctuations, mockPunctuator.punctuatedAt);
    }

    @Test
    public void shouldReturnAllStores() {
        final Topology topology = setupSourceSinkTopology();
        topology.addProcessor("processor", new MockProcessorSupplier(), "source");
        topology.addStateStore(
            new KeyValueStoreBuilder<>(
                Stores.inMemoryKeyValueStore("store"),
                Serdes.ByteArray(),
                Serdes.ByteArray(),
                Time.SYSTEM),
            "processor");
        topology.addGlobalStore(
            new KeyValueStoreBuilder<>(
                Stores.inMemoryKeyValueStore("globalStore"),
                Serdes.ByteArray(),
                Serdes.ByteArray(),
                Time.SYSTEM).withLoggingDisabled(),
            "sourceProcessorName",
            new ByteArrayDeserializer(),
            new ByteArrayDeserializer(),
            "globalTopicName",
            "globalProcessorName",
            voidProcessorSupplier);

        testDriver = new TopologyTestDriverBuilder(topology).withConfig(config).build();

        final Set<String> expectedStoreNames = new HashSet<>();
        expectedStoreNames.add("store");
        expectedStoreNames.add("globalStore");
        final Map<String, StateStore> allStores = testDriver.getAllStateStores();
        assertEquals(expectedStoreNames, allStores.keySet());
        for (final StateStore store : allStores.values()) {
            assertNotNull(store);
        }
    }

    @Test
    public void shouldReturnCorrectPersistentStoreTypeOnly() {
        shouldReturnCorrectStoreTypeOnly(true);
    }

    @Test
    public void shouldReturnCorrectInMemoryStoreTypeOnly() {
        shouldReturnCorrectStoreTypeOnly(false);
    }

    private void shouldReturnCorrectStoreTypeOnly(final boolean persistent) {
        final String keyValueStoreName = "keyValueStore";
        final String timestampedKeyValueStoreName = "keyValueTimestampStore";
        final String timestampedKeyValueStoreWithHeadersName = "keyValueTimestampStoreWithHeaders";
        final String versionedKeyValueStoreName = "keyValueVersionedStore";
        final String windowStoreName = "windowStore";
        final String timestampedWindowStoreName = "windowTimestampStore";
        final String timestampedWindowStoreWithHeadersName = "windowTimestampStoreWithHeaders";
        final String sessionStoreName = "sessionStore";
        final String sessionStoreWithHeadersName = "sessionStoreWithHeaders";
        final String globalKeyValueStoreName = "globalKeyValueStore";
        final String globalTimestampedKeyValueStoreName = "globalKeyValueTimestampStore";
        final String globalTimestampedKeyValueStoreWithHeadersName = "globalKeyValueTimestampStoreWithHeaders";
        final String globalVersionedKeyValueStoreName = "globalKeyValueVersionedStore";

        final Topology topology = setupSingleProcessorTopology();
        addStoresToTopology(
            topology,
            persistent,
            keyValueStoreName,
            timestampedKeyValueStoreName,
            timestampedKeyValueStoreWithHeadersName,
            versionedKeyValueStoreName,
            windowStoreName,
            timestampedWindowStoreName,
            timestampedWindowStoreWithHeadersName,
            sessionStoreName,
            sessionStoreWithHeadersName,
            globalKeyValueStoreName,
            globalTimestampedKeyValueStoreName,
            globalTimestampedKeyValueStoreWithHeadersName,
            globalVersionedKeyValueStoreName);


        testDriver = new TopologyTestDriverBuilder(topology).withConfig(config).build();

        // verify state stores
        assertNotNull(testDriver.getKeyValueStore(keyValueStoreName));
        assertNull(testDriver.getTimestampedKeyValueStore(keyValueStoreName));
        assertNull(testDriver.getTimestampedKeyValueStoreWithHeaders(keyValueStoreName));
        assertNull(testDriver.getVersionedKeyValueStore(keyValueStoreName));
        assertNull(testDriver.getWindowStore(keyValueStoreName));
        assertNull(testDriver.getTimestampedWindowStore(keyValueStoreName));
        assertNull(testDriver.getTimestampedWindowStoreWithHeaders(keyValueStoreName));
        assertNull(testDriver.getSessionStore(keyValueStoreName));
        assertNull(testDriver.getSessionStoreWithHeaders(keyValueStoreName));

        assertNotNull(testDriver.getKeyValueStore(timestampedKeyValueStoreName));
        assertNotNull(testDriver.getTimestampedKeyValueStore(timestampedKeyValueStoreName));
        assertNull(testDriver.getTimestampedKeyValueStoreWithHeaders(timestampedKeyValueStoreName));
        assertNull(testDriver.getVersionedKeyValueStore(timestampedKeyValueStoreName));
        assertNull(testDriver.getWindowStore(timestampedKeyValueStoreName));
        assertNull(testDriver.getTimestampedWindowStore(timestampedKeyValueStoreName));
        assertNull(testDriver.getTimestampedWindowStoreWithHeaders(timestampedKeyValueStoreName));
        assertNull(testDriver.getSessionStore(timestampedKeyValueStoreName));
        assertNull(testDriver.getSessionStoreWithHeaders(timestampedKeyValueStoreName));

        if (persistent) { // versioned stores do not offer an in-memory version yet, so nothing to test/verify unless persistent
            assertNull(testDriver.getKeyValueStore(versionedKeyValueStoreName));
            assertNull(testDriver.getTimestampedKeyValueStore(versionedKeyValueStoreName));
            assertNull(testDriver.getTimestampedKeyValueStoreWithHeaders(versionedKeyValueStoreName));
            assertNotNull(testDriver.getVersionedKeyValueStore(versionedKeyValueStoreName));
            assertNull(testDriver.getWindowStore(versionedKeyValueStoreName));
            assertNull(testDriver.getTimestampedWindowStore(versionedKeyValueStoreName));
            assertNull(testDriver.getTimestampedWindowStoreWithHeaders(versionedKeyValueStoreName));
            assertNull(testDriver.getSessionStore(versionedKeyValueStoreName));
            assertNull(testDriver.getSessionStoreWithHeaders(versionedKeyValueStoreName));
        }

        assertNotNull(testDriver.getKeyValueStore(timestampedKeyValueStoreWithHeadersName));
        assertNotNull(testDriver.getTimestampedKeyValueStore(timestampedKeyValueStoreWithHeadersName));
        assertNotNull(testDriver.getTimestampedKeyValueStoreWithHeaders(timestampedKeyValueStoreWithHeadersName));
        assertNull(testDriver.getVersionedKeyValueStore(timestampedKeyValueStoreWithHeadersName));
        assertNull(testDriver.getWindowStore(timestampedKeyValueStoreWithHeadersName));
        assertNull(testDriver.getTimestampedWindowStore(timestampedKeyValueStoreWithHeadersName));
        assertNull(testDriver.getTimestampedWindowStoreWithHeaders(timestampedKeyValueStoreWithHeadersName));
        assertNull(testDriver.getSessionStore(timestampedKeyValueStoreWithHeadersName));
        assertNull(testDriver.getSessionStoreWithHeaders(timestampedKeyValueStoreWithHeadersName));

        assertNull(testDriver.getKeyValueStore(windowStoreName));
        assertNull(testDriver.getTimestampedKeyValueStore(windowStoreName));
        assertNull(testDriver.getTimestampedKeyValueStoreWithHeaders(windowStoreName));
        assertNull(testDriver.getVersionedKeyValueStore(windowStoreName));
        assertNotNull(testDriver.getWindowStore(windowStoreName));
        assertNull(testDriver.getTimestampedWindowStore(windowStoreName));
        assertNull(testDriver.getTimestampedWindowStoreWithHeaders(windowStoreName));
        assertNull(testDriver.getSessionStore(windowStoreName));
        assertNull(testDriver.getSessionStoreWithHeaders(windowStoreName));

        assertNull(testDriver.getKeyValueStore(timestampedWindowStoreName));
        assertNull(testDriver.getTimestampedKeyValueStore(timestampedWindowStoreName));
        assertNull(testDriver.getTimestampedKeyValueStoreWithHeaders(timestampedWindowStoreName));
        assertNull(testDriver.getVersionedKeyValueStore(timestampedWindowStoreName));
        assertNotNull(testDriver.getWindowStore(timestampedWindowStoreName));
        assertNotNull(testDriver.getTimestampedWindowStore(timestampedWindowStoreName));
        assertNull(testDriver.getTimestampedWindowStoreWithHeaders(timestampedWindowStoreName));
        assertNull(testDriver.getSessionStore(timestampedWindowStoreName));
        assertNull(testDriver.getSessionStoreWithHeaders(timestampedWindowStoreName));

        assertNull(testDriver.getKeyValueStore(timestampedWindowStoreWithHeadersName));
        assertNull(testDriver.getTimestampedKeyValueStore(timestampedWindowStoreWithHeadersName));
        assertNull(testDriver.getTimestampedKeyValueStoreWithHeaders(timestampedWindowStoreWithHeadersName));
        assertNull(testDriver.getVersionedKeyValueStore(timestampedWindowStoreWithHeadersName));
        assertNotNull(testDriver.getWindowStore(timestampedWindowStoreWithHeadersName));
        assertNotNull(testDriver.getTimestampedWindowStore(timestampedWindowStoreWithHeadersName));
        assertNotNull(testDriver.getTimestampedWindowStoreWithHeaders(timestampedWindowStoreWithHeadersName));
        assertNull(testDriver.getSessionStore(timestampedWindowStoreWithHeadersName));
        assertNull(testDriver.getSessionStoreWithHeaders(timestampedWindowStoreWithHeadersName));

        assertNull(testDriver.getKeyValueStore(sessionStoreName));
        assertNull(testDriver.getTimestampedKeyValueStore(sessionStoreName));
        assertNull(testDriver.getTimestampedKeyValueStoreWithHeaders(sessionStoreName));
        assertNull(testDriver.getVersionedKeyValueStore(sessionStoreName));
        assertNull(testDriver.getWindowStore(sessionStoreName));
        assertNull(testDriver.getTimestampedWindowStore(sessionStoreName));
        assertNull(testDriver.getTimestampedWindowStoreWithHeaders(sessionStoreName));
        assertNotNull(testDriver.getSessionStore(sessionStoreName));
        assertNull(testDriver.getSessionStoreWithHeaders(sessionStoreName));

        assertNull(testDriver.getKeyValueStore(sessionStoreWithHeadersName));
        assertNull(testDriver.getTimestampedKeyValueStore(sessionStoreWithHeadersName));
        assertNull(testDriver.getTimestampedKeyValueStoreWithHeaders(sessionStoreWithHeadersName));
        assertNull(testDriver.getVersionedKeyValueStore(sessionStoreWithHeadersName));
        assertNull(testDriver.getWindowStore(sessionStoreWithHeadersName));
        assertNull(testDriver.getTimestampedWindowStore(sessionStoreWithHeadersName));
        assertNull(testDriver.getTimestampedWindowStoreWithHeaders(sessionStoreWithHeadersName));
        assertNotNull(testDriver.getSessionStore(sessionStoreWithHeadersName));
        assertNotNull(testDriver.getSessionStoreWithHeaders(sessionStoreWithHeadersName));

        // verify global stores
        assertNotNull(testDriver.getKeyValueStore(globalKeyValueStoreName));
        assertNull(testDriver.getTimestampedKeyValueStore(globalKeyValueStoreName));
        assertNull(testDriver.getTimestampedKeyValueStoreWithHeaders(globalKeyValueStoreName));
        assertNull(testDriver.getVersionedKeyValueStore(globalKeyValueStoreName));
        assertNull(testDriver.getWindowStore(globalKeyValueStoreName));
        assertNull(testDriver.getTimestampedWindowStore(globalKeyValueStoreName));
        assertNull(testDriver.getTimestampedWindowStoreWithHeaders(globalKeyValueStoreName));
        assertNull(testDriver.getSessionStore(globalKeyValueStoreName));
        assertNull(testDriver.getSessionStoreWithHeaders(globalKeyValueStoreName));

        assertNotNull(testDriver.getKeyValueStore(globalTimestampedKeyValueStoreName));
        assertNotNull(testDriver.getTimestampedKeyValueStore(globalTimestampedKeyValueStoreName));
        assertNull(testDriver.getTimestampedKeyValueStoreWithHeaders(globalTimestampedKeyValueStoreName));
        assertNull(testDriver.getVersionedKeyValueStore(globalTimestampedKeyValueStoreName));
        assertNull(testDriver.getWindowStore(globalTimestampedKeyValueStoreName));
        assertNull(testDriver.getTimestampedWindowStore(globalTimestampedKeyValueStoreName));
        assertNull(testDriver.getTimestampedWindowStoreWithHeaders(globalTimestampedKeyValueStoreName));
        assertNull(testDriver.getSessionStore(globalTimestampedKeyValueStoreName));
        assertNull(testDriver.getSessionStoreWithHeaders(globalTimestampedKeyValueStoreName));

        assertNotNull(testDriver.getKeyValueStore(globalTimestampedKeyValueStoreWithHeadersName));
        assertNotNull(testDriver.getTimestampedKeyValueStore(globalTimestampedKeyValueStoreWithHeadersName));
        assertNotNull(testDriver.getTimestampedKeyValueStoreWithHeaders(globalTimestampedKeyValueStoreWithHeadersName));
        assertNull(testDriver.getVersionedKeyValueStore(globalTimestampedKeyValueStoreWithHeadersName));
        assertNull(testDriver.getWindowStore(globalTimestampedKeyValueStoreWithHeadersName));
        assertNull(testDriver.getTimestampedWindowStore(globalTimestampedKeyValueStoreWithHeadersName));
        assertNull(testDriver.getTimestampedWindowStoreWithHeaders(globalTimestampedKeyValueStoreWithHeadersName));
        assertNull(testDriver.getSessionStore(globalTimestampedKeyValueStoreWithHeadersName));
        assertNull(testDriver.getSessionStoreWithHeaders(globalTimestampedKeyValueStoreWithHeadersName));

        if (persistent) { // versioned stores do not offer an in-memory version yet, so nothing to test/verify unless persistent
            assertNull(testDriver.getKeyValueStore(globalVersionedKeyValueStoreName));
            assertNull(testDriver.getTimestampedKeyValueStore(globalVersionedKeyValueStoreName));
            assertNull(testDriver.getTimestampedKeyValueStoreWithHeaders(globalVersionedKeyValueStoreName));
            assertNotNull(testDriver.getVersionedKeyValueStore(globalVersionedKeyValueStoreName));
            assertNull(testDriver.getWindowStore(globalVersionedKeyValueStoreName));
            assertNull(testDriver.getTimestampedWindowStore(globalVersionedKeyValueStoreName));
            assertNull(testDriver.getTimestampedWindowStoreWithHeaders(globalVersionedKeyValueStoreName));
            assertNull(testDriver.getSessionStore(globalVersionedKeyValueStoreName));
            assertNull(testDriver.getSessionStoreWithHeaders(globalVersionedKeyValueStoreName));
        }
    }

    @Test
    public void shouldThrowIfInMemoryBuiltInStoreIsAccessedWithUntypedMethod() {
        shouldThrowIfBuiltInStoreIsAccessedWithUntypedMethod(false);
    }

    @Test
    public void shouldThrowIfPersistentBuiltInStoreIsAccessedWithUntypedMethod() {
        shouldThrowIfBuiltInStoreIsAccessedWithUntypedMethod(true);
    }

    private void shouldThrowIfBuiltInStoreIsAccessedWithUntypedMethod(final boolean persistent) {
        final String keyValueStoreName = "keyValueStore";
        final String timestampedKeyValueStoreName = "keyValueTimestampStore";
        final String timestampedKeyValueStoreWithHeadersName = "keyValueTimestampStoreWithHeaders";
        final String versionedKeyValueStoreName = "keyValueVersionedStore";
        final String windowStoreName = "windowStore";
        final String timestampedWindowStoreName = "windowTimestampStore";
        final String timestampedWindowStoreWithHeadersName = "windowTimestampStoreWithHeaders";
        final String sessionStoreName = "sessionStore";
        final String sessionStoreWithHeadersName = "sessionStoreWithHeaders";
        final String globalKeyValueStoreName = "globalKeyValueStore";
        final String globalTimestampedKeyValueStoreName = "globalKeyValueTimestampStore";
        final String globalTimestampedKeyValueStoreWithHeadersName = "globalKeyValueTimestampStoreWithHeaders";
        final String globalVersionedKeyValueStoreName = "globalKeyValueVersionedStore";

        final Topology topology = setupSingleProcessorTopology();
        addStoresToTopology(
            topology,
            persistent,
            keyValueStoreName,
            timestampedKeyValueStoreName,
            timestampedKeyValueStoreWithHeadersName,
            versionedKeyValueStoreName,
            windowStoreName,
            timestampedWindowStoreName,
            timestampedWindowStoreWithHeadersName,
            sessionStoreName,
            sessionStoreWithHeadersName,
            globalKeyValueStoreName,
            globalTimestampedKeyValueStoreName,
            globalTimestampedKeyValueStoreWithHeadersName,
            globalVersionedKeyValueStoreName);


        testDriver = new TopologyTestDriverBuilder(topology).withConfig(config).build();

        {
            final IllegalArgumentException e = assertThrows(
                IllegalArgumentException.class,
                () -> testDriver.getStateStore(keyValueStoreName));
            assertEquals("Store " + keyValueStoreName
                    + " is a key-value store and should be accessed via `getKeyValueStore()`",
                e.getMessage());
        }
        {
            final IllegalArgumentException e = assertThrows(
                IllegalArgumentException.class,
                () -> testDriver.getStateStore(timestampedKeyValueStoreName));
            assertEquals("Store " + timestampedKeyValueStoreName
                    + " is a timestamped key-value store and should be accessed via `getTimestampedKeyValueStore()`",
                e.getMessage());
        }
        if (persistent) { // versioned stores do not offer an in-memory version yet, so nothing to test/verify unless persistent
            final IllegalArgumentException e = assertThrows(
                IllegalArgumentException.class,
                () -> testDriver.getStateStore(versionedKeyValueStoreName));
            assertEquals("Store " + versionedKeyValueStoreName
                    + " is a versioned key-value store and should be accessed via `getVersionedKeyValueStore()`",
                e.getMessage());
        }
        {
            final IllegalArgumentException e = assertThrows(
                IllegalArgumentException.class,
                () -> testDriver.getStateStore(windowStoreName));
            assertEquals("Store " + windowStoreName
                    + " is a window store and should be accessed via `getWindowStore()`",
                e.getMessage());
        }
        {
            final IllegalArgumentException e = assertThrows(
                IllegalArgumentException.class,
                () -> testDriver.getStateStore(timestampedWindowStoreName));
            assertEquals("Store " + timestampedWindowStoreName
                    + " is a timestamped window store and should be accessed via `getTimestampedWindowStore()`",
                e.getMessage());
        }
        {
            final IllegalArgumentException e = assertThrows(
                IllegalArgumentException.class,
                () -> testDriver.getStateStore(sessionStoreName));
            assertEquals("Store " + sessionStoreName
                    + " is a session store and should be accessed via `getSessionStore()`",
                e.getMessage());
        }
        {
            final IllegalArgumentException e = assertThrows(
                IllegalArgumentException.class,
                () -> testDriver.getStateStore(globalKeyValueStoreName));
            assertEquals("Store " + globalKeyValueStoreName
                    + " is a key-value store and should be accessed via `getKeyValueStore()`",
                e.getMessage());
        }
        {
            final IllegalArgumentException e = assertThrows(
                IllegalArgumentException.class,
                () -> testDriver.getStateStore(globalTimestampedKeyValueStoreName));
            assertEquals("Store " + globalTimestampedKeyValueStoreName
                    + " is a timestamped key-value store and should be accessed via `getTimestampedKeyValueStore()`",
                e.getMessage());
        }
        if (persistent) { // versioned stores do not offer an in-memory version yet, so nothing to test/verify unless persistent
            final IllegalArgumentException e = assertThrows(
                IllegalArgumentException.class,
                () -> testDriver.getStateStore(globalVersionedKeyValueStoreName));
            assertEquals("Store " + globalVersionedKeyValueStoreName
                    + " is a versioned key-value store and should be accessed via `getVersionedKeyValueStore()`",
                e.getMessage());
        }
    }

    // CAUTION: Do not replace with Lambda; Needs to return a new Processor instance each time
    final ProcessorSupplier<byte[], byte[], Void, Void> voidProcessorSupplier = () -> new Processor<byte[], byte[], Void, Void>() {
        @Override
        public void process(final Record<byte[], byte[]> record) {
        }
    };

    private void addStoresToTopology(final Topology topology,
                                     final boolean persistent,
                                     final String keyValueStoreName,
                                     final String timestampedKeyValueStoreName,
                                     final String timestampedKeyValueStoreWithHeadersName,
                                     final String versionedKeyValueStoreName,
                                     final String windowStoreName,
                                     final String timestampedWindowStoreName,
                                     final String timestampedWindowStoreWithHeadersName,
                                     final String sessionStoreName,
                                     final String sessionStoreWithHeadersName,
                                     final String globalKeyValueStoreName,
                                     final String globalTimestampedKeyValueStoreName,
                                     final String globalTimestampedKeyValueStoreWithHeadersName,
                                     final String globalVersionedKeyValueStoreName) {

        // add state stores
        topology.addStateStore(
            Stores.keyValueStoreBuilder(
                persistent
                    ? Stores.persistentKeyValueStore(keyValueStoreName)
                    : Stores.inMemoryKeyValueStore(keyValueStoreName),
                Serdes.ByteArray(),
                Serdes.ByteArray()
            ),
            "processor");
        topology.addStateStore(
            Stores.timestampedKeyValueStoreBuilder(
                persistent
                    ? Stores.persistentTimestampedKeyValueStore(timestampedKeyValueStoreName)
                    : Stores.inMemoryKeyValueStore(timestampedKeyValueStoreName),
                Serdes.ByteArray(),
                Serdes.ByteArray()
            ),
            "processor");
        topology.addStateStore(
            Stores.timestampedKeyValueStoreWithHeadersBuilder(
                persistent
                    ? Stores.persistentTimestampedKeyValueStoreWithHeaders(timestampedKeyValueStoreWithHeadersName)
                    : Stores.inMemoryKeyValueStore(timestampedKeyValueStoreWithHeadersName),
                Serdes.ByteArray(),
                Serdes.ByteArray()
            ),
            "processor");
        if (persistent) { // versioned stores do not offer an in-memory version yet
            topology.addStateStore(
                Stores.versionedKeyValueStoreBuilder(
                    Stores.persistentVersionedKeyValueStore(versionedKeyValueStoreName, Duration.ofMillis(1000L)),
                    Serdes.ByteArray(),
                    Serdes.ByteArray()
                ),
                "processor");
        }
        topology.addStateStore(
            Stores.windowStoreBuilder(
                persistent
                    ? Stores.persistentWindowStore(windowStoreName, Duration.ofMillis(1000L), Duration.ofMillis(100L), false)
                    : Stores.inMemoryWindowStore(windowStoreName, Duration.ofMillis(1000L), Duration.ofMillis(100L), false),
                Serdes.ByteArray(),
                Serdes.ByteArray()
            ),
            "processor");
        topology.addStateStore(
            Stores.timestampedWindowStoreBuilder(
                persistent
                    ? Stores.persistentTimestampedWindowStore(timestampedWindowStoreName, Duration.ofMillis(1000L), Duration.ofMillis(100L), false)
                    : Stores.inMemoryWindowStore(timestampedWindowStoreName, Duration.ofMillis(1000L), Duration.ofMillis(100L), false),
                Serdes.ByteArray(),
                Serdes.ByteArray()
            ),
            "processor");
        topology.addStateStore(
            Stores.timestampedWindowStoreWithHeadersBuilder(
                persistent
                    ? Stores.persistentTimestampedWindowStoreWithHeaders(timestampedWindowStoreWithHeadersName, Duration.ofMillis(1000L), Duration.ofMillis(100L), false)
                    : Stores.inMemoryWindowStore(timestampedWindowStoreWithHeadersName, Duration.ofMillis(1000L), Duration.ofMillis(100L), false),
                Serdes.ByteArray(),
                Serdes.ByteArray()
            ),
            "processor");
        topology.addStateStore(
            Stores.sessionStoreBuilder(
                persistent
                    ? Stores.persistentSessionStore(sessionStoreName, Duration.ofMillis(1000L))
                    : Stores.inMemorySessionStore(sessionStoreName, Duration.ofMillis(1000L)),
                Serdes.ByteArray(),
                Serdes.ByteArray()
            ),
            "processor");
        topology.addStateStore(
            Stores.sessionStoreWithHeadersBuilder(
                persistent
                    ? Stores.persistentSessionStoreWithHeaders(sessionStoreWithHeadersName, Duration.ofMillis(1000L))
                    : Stores.inMemorySessionStore(sessionStoreWithHeadersName, Duration.ofMillis(1000L)),
                Serdes.ByteArray(),
                Serdes.ByteArray()
            ),
            "processor");
        // add global stores
        topology.addGlobalStore(
            Stores.keyValueStoreBuilder(
                persistent
                    ? Stores.persistentKeyValueStore(globalKeyValueStoreName)
                    : Stores.inMemoryKeyValueStore(globalKeyValueStoreName),
                Serdes.ByteArray(),
                Serdes.ByteArray()
            ).withLoggingDisabled(),
            "sourceDummy1",
            new ByteArrayDeserializer(),
            new ByteArrayDeserializer(),
            "topicDummy1",
            "processorDummy1",
            voidProcessorSupplier);
        topology.addGlobalStore(
            Stores.timestampedKeyValueStoreBuilder(
                persistent
                    ? Stores.persistentTimestampedKeyValueStore(globalTimestampedKeyValueStoreName)
                    : Stores.inMemoryKeyValueStore(globalTimestampedKeyValueStoreName),
                Serdes.ByteArray(),
                Serdes.ByteArray()
            ).withLoggingDisabled(),
            "sourceDummy2",
            new ByteArrayDeserializer(),
            new ByteArrayDeserializer(),
            "topicDummy2",
            "processorDummy2",
            voidProcessorSupplier);
        topology.addGlobalStore(
            Stores.timestampedKeyValueStoreWithHeadersBuilder(
                persistent
                    ? Stores.persistentTimestampedKeyValueStoreWithHeaders(globalTimestampedKeyValueStoreWithHeadersName)
                    : Stores.inMemoryKeyValueStore(globalTimestampedKeyValueStoreWithHeadersName),
                Serdes.ByteArray(),
                Serdes.ByteArray()
            ).withLoggingDisabled(),
            "sourceDummy3",
            new ByteArrayDeserializer(),
            new ByteArrayDeserializer(),
            "topicDummy3",
            "processorDummy3",
            voidProcessorSupplier);
        if (persistent) { // versioned stores do not offer an in-memory version yet
            topology.addGlobalStore(
                Stores.versionedKeyValueStoreBuilder(
                    Stores.persistentVersionedKeyValueStore(globalVersionedKeyValueStoreName, Duration.ofMillis(1000L)),
                    Serdes.ByteArray(),
                    Serdes.ByteArray()
                ).withLoggingDisabled(),
                "sourceDummy4",
                new ByteArrayDeserializer(),
                new ByteArrayDeserializer(),
                "topicDummy4",
                "processorDummy4",
                voidProcessorSupplier);
        }
    }

    @Test
    public void shouldReturnAllStoresNames() {
        final Topology topology = setupSourceSinkTopology();
        topology.addStateStore(
            new KeyValueStoreBuilder<>(
                Stores.inMemoryKeyValueStore("store"),
                Serdes.ByteArray(),
                Serdes.ByteArray(),
                Time.SYSTEM));
        topology.addGlobalStore(
            new KeyValueStoreBuilder<>(
                Stores.inMemoryKeyValueStore("globalStore"),
                Serdes.ByteArray(),
                Serdes.ByteArray(),
                Time.SYSTEM).withLoggingDisabled(),
            "sourceProcessorName",
            new ByteArrayDeserializer(),
            new ByteArrayDeserializer(),
            "globalTopicName",
            "globalProcessorName",
            voidProcessorSupplier);

        testDriver = new TopologyTestDriverBuilder(topology).withConfig(config).build();

        final Set<String> expectedStoreNames = new HashSet<>();
        expectedStoreNames.add("store");
        expectedStoreNames.add("globalStore");
        assertEquals(expectedStoreNames, testDriver.getAllStateStores().keySet());
    }

    private void setup() {
        setup(Stores.inMemoryKeyValueStore("aggStore"));
    }

    private void setup(final KeyValueBytesStoreSupplier storeSupplier) {
        final Topology topology = new Topology();
        topology.addSource("sourceProcessor", "input-topic");
        topology.addProcessor("aggregator", new CustomMaxAggregatorSupplier(), "sourceProcessor");
        topology.addStateStore(Stores.keyValueStoreBuilder(
                storeSupplier,
                Serdes.String(),
                Serdes.Long()),
                "aggregator");
        topology.addSink("sinkProcessor", "result-topic", "aggregator");

        config.setProperty(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.StringSerde.class.getName());
        config.setProperty(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.LongSerde.class.getName());
        testDriver = new TopologyTestDriverBuilder(topology).withConfig(config).build();

        store = testDriver.getKeyValueStore("aggStore");
        store.put("a", 21L);
    }

    private void pipeInput(final String topic, final String key, final Long value, final Long time) {
        testDriver.pipeRecord(topic, new TestRecord<>(key, value, null, time),
                new StringSerializer(), new LongSerializer(), null);
    }

    private void compareKeyValue(final TestRecord<String, Long> record, final String key, final Long value) {
        assertEquals(key, record.getKey());
        assertEquals(value, record.getValue());
    }

    @Test
    public void shouldFlushStoreForFirstInput() {
        setup();
        pipeInput("input-topic", "a", 1L, 9999L);
        compareKeyValue(testDriver.readRecord("result-topic", stringDeserializer, longDeserializer), "a", 21L);
        assertTrue(testDriver.isEmpty("result-topic"));
    }

    @Test
    public void shouldNotUpdateStoreForSmallerValue() {
        setup();
        pipeInput("input-topic", "a", 1L, 9999L);
        assertEquals(21L, store.get("a"));
        compareKeyValue(testDriver.readRecord("result-topic", stringDeserializer, longDeserializer), "a", 21L);
        assertTrue(testDriver.isEmpty("result-topic"));
    }

    @Test
    public void shouldNotUpdateStoreForLargerValue() {
        setup();
        pipeInput("input-topic", "a", 42L, 9999L);
        assertEquals(42L, store.get("a"));
        compareKeyValue(testDriver.readRecord("result-topic", stringDeserializer, longDeserializer), "a", 42L);
        assertTrue(testDriver.isEmpty("result-topic"));
    }

    @Test
    public void shouldUpdateStoreForNewKey() {
        setup();
        pipeInput("input-topic", "b", 21L, 9999L);
        assertEquals(21L, store.get("b"));
        compareKeyValue(testDriver.readRecord("result-topic", stringDeserializer, longDeserializer), "a", 21L);
        compareKeyValue(testDriver.readRecord("result-topic", stringDeserializer, longDeserializer), "b", 21L);
        assertTrue(testDriver.isEmpty("result-topic"));
    }

    @Test
    public void shouldPunctuateIfEvenTimeAdvances() {
        setup();
        pipeInput("input-topic", "a", 1L, 9999L);
        compareKeyValue(testDriver.readRecord("result-topic", stringDeserializer, longDeserializer), "a", 21L);

        pipeInput("input-topic", "a", 1L, 9999L);
        assertTrue(testDriver.isEmpty("result-topic"));

        pipeInput("input-topic", "a", 1L, 10000L);
        compareKeyValue(testDriver.readRecord("result-topic", stringDeserializer, longDeserializer), "a", 21L);
        assertTrue(testDriver.isEmpty("result-topic"));
    }

    @Test
    public void shouldPunctuateIfWallClockTimeAdvances() {
        setup();
        testDriver.advanceWallClockTime(Duration.ofMillis(60000));
        compareKeyValue(testDriver.readRecord("result-topic", stringDeserializer, longDeserializer), "a", 21L);
        assertTrue(testDriver.isEmpty("result-topic"));
    }

    @Test
    public void shouldNotResetRecordContextWhenAccessingStateStore() {
        final String storeName = "recordContextStore";
        final Topology topology = new Topology();
        topology.addSource("source", "input-topic");
        topology.addProcessor("writer", () -> new StoreWriter(storeName), "source");
        topology.addStateStore(
                Stores.keyValueStoreBuilder(Stores.inMemoryKeyValueStore(storeName), Serdes.String(), Serdes.Long()),
                "writer");

        config.setProperty(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.StringSerde.class.getName());
        config.setProperty(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.LongSerde.class.getName());
        testDriver = new TopologyTestDriverBuilder(topology).withConfig(config).build();

        final TestInputTopic<String, Long> input =
                testDriver.createInputTopic("input-topic", new StringSerializer(), new LongSerializer());
        final TestOutputTopic<String, Long> changelog = testDriver.createOutputTopic(
                config.getProperty(StreamsConfig.APPLICATION_ID_CONFIG) + "-" + storeName + "-changelog",
                stringDeserializer, longDeserializer);

        // a record processed at stream-time 5000 anchors the task's record context there
        input.pipeInput("processed", 1L, 5000L);
        changelog.readRecordsToList();

        // grabbing the store handle and writing to it must not reset the live record context:
        // the direct write should be logged at the live stream-time (5000), not epoch 0
        final KeyValueStore<String, Long> handle = testDriver.getKeyValueStore(storeName);
        handle.put("seeded", 2L);
        // Force a commit + output capture so the change-logged put() above is flushed to the
        // changelog topic for readRecordsToList(). ZERO is deliberate: we only need the flush,
        // not to advance time or disturb the live record context.
        testDriver.advanceWallClockTime(Duration.ZERO);

        final TestRecord<String, Long> seeded = changelog.readRecordsToList().stream()
                .filter(record -> record.key().equals("seeded"))
                .findFirst()
                .orElseThrow(() -> new AssertionError("seeded entry was not logged to the changelog"));
        assertEquals(5000L, seeded.timestamp(),
                "getStateStore reset the live record context, so the direct write was logged at epoch 0");
    }

    private static final class StoreWriter implements Processor<String, Long, Void, Void> {
        private final String storeName;
        private KeyValueStore<String, Long> store;

        StoreWriter(final String storeName) {
            this.storeName = storeName;
        }

        @Override
        public void init(final ProcessorContext<Void, Void> context) {
            this.store = context.getStateStore(storeName);
        }

        @Override
        public void process(final Record<String, Long> record) {
            store.put(record.key(), record.value());
        }
    }

    private static class CustomMaxAggregatorSupplier implements ProcessorSupplier<String, Long, String, Long> {
        @Override
        public Processor<String, Long, String, Long> get() {
            return new CustomMaxAggregator();
        }
    }

    private static class CustomMaxAggregator implements Processor<String, Long, String, Long> {
        ProcessorContext<String, Long> context;
        private KeyValueStore<String, Long> store;

        @Override
        public void init(final ProcessorContext<String, Long> context) {
            this.context = context;
            context.schedule(Duration.ofMinutes(1), PunctuationType.WALL_CLOCK_TIME, this::flushStore);
            context.schedule(Duration.ofSeconds(10), PunctuationType.STREAM_TIME, this::flushStore);
            store = context.getStateStore("aggStore");
        }

        @Override
        public void process(final Record<String, Long> record) {
            final Long oldValue = store.get(record.key());
            if (oldValue == null || record.value() > oldValue) {
                store.put(record.key(), record.value());
            }
        }

        private void flushStore(final long timestamp) {
            try (final KeyValueIterator<String, Long> it = store.all()) {
                while (it.hasNext()) {
                    final KeyValue<String, Long> next = it.next();
                    context.forward(new Record<>(next.key, next.value, timestamp));
                }
            }
        }
    }

    @Test
    public void shouldAllowPrePopulatingStatesStoresWithCachingEnabled() {
        final Topology topology = new Topology();
        topology.addSource("sourceProcessor", "input-topic");
        topology.addProcessor("aggregator", new CustomMaxAggregatorSupplier(), "sourceProcessor");
        topology.addStateStore(Stores.keyValueStoreBuilder(
            Stores.inMemoryKeyValueStore("aggStore"),
            Serdes.String(),
            Serdes.Long()).withCachingEnabled(), // intentionally turn on caching to achieve better test coverage
            "aggregator");

        testDriver = new TopologyTestDriverBuilder(topology).withConfig(config).build();

        store = testDriver.getKeyValueStore("aggStore");
        store.put("a", 21L);
    }

    @Test
    public void shouldCleanUpPersistentStateStoresOnClose() {
        final Topology topology = new Topology();
        topology.addSource("sourceProcessor", "input-topic");
        topology.addProcessor(
            "storeProcessor",
            new ProcessorSupplier<String, Long, Void, Void>() {
                @Override
                public Processor<String, Long, Void, Void> get() {
                    return new Processor<>() {
                        private KeyValueStore<String, Long> store;

                        @Override
                        public void init(final ProcessorContext<Void, Void> context) {
                            this.store = context.getStateStore("storeProcessorStore");
                        }

                        @Override
                        public void process(final Record<String, Long> record) {
                            store.put(record.key(), record.value());
                        }
                    };
                }
            },
            "sourceProcessor"
        );
        topology.addStateStore(Stores.keyValueStoreBuilder(
            Stores.persistentKeyValueStore("storeProcessorStore"), Serdes.String(), Serdes.Long()),
            "storeProcessor");

        final Properties config = new Properties();
        config.put(StreamsConfig.APPLICATION_ID_CONFIG, "test-TopologyTestDriver-cleanup");
        config.put(StreamsConfig.STATE_DIR_CONFIG, TestUtils.tempDirectory().getAbsolutePath());
        config.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.StringSerde.class.getName());
        config.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.LongSerde.class.getName());

        try (final TopologyTestDriver testDriver = new TopologyTestDriverBuilder(topology).withConfig(config).build()) {
            assertNull(testDriver.getKeyValueStore("storeProcessorStore").get("a"));
            testDriver.pipeRecord("input-topic", new TestRecord<>("a", 1L),
                    new StringSerializer(), new LongSerializer(), Instant.now());
            assertEquals(1L, testDriver.getKeyValueStore("storeProcessorStore").get("a"));
        }


        try (final TopologyTestDriver testDriver = new TopologyTestDriverBuilder(topology).withConfig(config).build()) {
            assertNull(testDriver.getKeyValueStore("storeProcessorStore").get("a"),
                    "Closing the prior test driver should have cleaned up this store and value.");
        }

    }

    @Test
    public void shouldFeedStoreFromGlobalKTable() {
        final StreamsBuilder builder = new StreamsBuilder();
        builder.globalTable("topic",
            Consumed.with(Serdes.String(), Serdes.String()),
            Materialized.as("globalStore"));
        try (final TopologyTestDriver testDriver = new TopologyTestDriverBuilder(builder.build()).withConfig(config).build()) {
            final KeyValueStore<String, String> globalStore = testDriver.getKeyValueStore("globalStore");
            assertNotNull(globalStore);
            assertNotNull(testDriver.getAllStateStores().get("globalStore"));
            testDriver.pipeRecord(
                "topic",
                new TestRecord<>("k1", "value1"),
                new StringSerializer(),
                new StringSerializer(),
                Instant.now());
            // we expect to have both in the global store, the one from pipeInput and the one from the producer
            assertEquals("value1", globalStore.get("k1"));
        }
    }

    @ParameterizedTest
    @CsvSource({"false, false", "false, true", "true, false", "true, true"})
    public void shouldFailOnGlobalTableDeserializationError(final boolean configureHandler,
                                                            final boolean invalidKey) {
        if (configureHandler) {
            config.put(StreamsConfig.DESERIALIZATION_EXCEPTION_HANDLER_CLASS_CONFIG, LogAndFailExceptionHandler.class);
        }
        try (final TopologyTestDriver driver = new TopologyTestDriverBuilder(globalTableTopology()).withConfig(config).build()) {
            final TestInputTopic<byte[], byte[]> input = driver.createInputTopic("global-topic", new ByteArraySerializer(), new ByteArraySerializer());
            final byte[] valid = new LongSerializer().serialize("global-topic", 1L);
            input.pipeInput(valid, valid);

            final StreamsException exception = assertThrows(StreamsException.class,
                () -> input.pipeInput(invalidKey ? new byte[0] : valid, invalidKey ? valid : new byte[0]));

            assertInstanceOf(SerializationException.class, exception.getCause());
            assertTrue(exception.getMessage().startsWith("Deserialization exception handler is set to fail"));
            assertEquals(1L, driver.getKeyValueStore("global-store").get(1L));
        }
    }

    @ParameterizedTest
    @CsvSource({"false, false", "false, true", "true, false", "true, true"})
    public void shouldContinueAfterGlobalTableDeserializationError(final boolean invalidKey,
                                                                 final boolean inheritHandler) {
        final Properties handlerConfig = new Properties();
        handlerConfig.setProperty(StreamsConfig.DESERIALIZATION_EXCEPTION_HANDLER_CLASS_CONFIG, LogAndContinueExceptionHandler.class.getName());
        final Properties driverConfig = inheritHandler ? new Properties(handlerConfig) : handlerConfig;
        driverConfig.putAll(config);
        try (final TopologyTestDriver driver = new TopologyTestDriverBuilder(globalTableTopology()).withConfig(driverConfig).build()) {
            final TestInputTopic<byte[], byte[]> input = driver.createInputTopic("global-topic", new ByteArraySerializer(), new ByteArraySerializer());
            final byte[] valid = new LongSerializer().serialize("global-topic", 1L);
            input.pipeInput(valid, valid);
            input.pipeInput(invalidKey ? new byte[0] : valid, invalidKey ? valid : new byte[0]);
            assertEquals(1L, driver.getKeyValueStore("global-store").get(1L));

            input.pipeInput(valid, new LongSerializer().serialize("global-topic", 2L));
            assertEquals(2L, driver.getKeyValueStore("global-store").get(1L));
        }
    }

    @ParameterizedTest
    @CsvSource({
        "deserialization.exception.handler, false",
        "deserialization.exception.handler, true",
        "default.deserialization.exception.handler, false",
        "default.deserialization.exception.handler, true"
    })
    public void shouldInvokeConfiguredGlobalTableDeserializationHandler(final String handlerConfig,
                                                                      final boolean inheritHandler) {
        final List<ConsumerRecord<byte[], byte[]>> failedRecords = new ArrayList<>();
        final Properties handlerDefaults = new Properties();
        handlerDefaults.setProperty(handlerConfig, TrackingDeserializationExceptionHandler.class.getName());
        final Properties driverConfig = inheritHandler ? new Properties(handlerDefaults) : handlerDefaults;
        driverConfig.putAll(config);
        driverConfig.put("test.failed.records", failedRecords);
        try (final TopologyTestDriver driver = new TopologyTestDriverBuilder(globalTableTopology()).withConfig(driverConfig).build()) {
            final TestInputTopic<Long, byte[]> input = driver.createInputTopic("global-topic", new LongSerializer(), new ByteArraySerializer());
            final byte[] valid = new LongSerializer().serialize("global-topic", 1L);
            input.pipeInput(1L, valid);
            input.pipeInput(new TestRecord<>(1L, new byte[0], headers, timestamp1));

            assertEquals(1, failedRecords.size());
            final ConsumerRecord<byte[], byte[]> failedRecord = failedRecords.get(0);
            assertEquals("global-topic", failedRecord.topic());
            assertEquals(0, failedRecord.partition());
            assertEquals(1L, failedRecord.offset());
            assertEquals(timestamp1, failedRecord.timestamp());
            assertEquals(headers, failedRecord.headers());
            assertArrayEquals(valid, failedRecord.key());
            assertArrayEquals(new byte[0], failedRecord.value());
            assertEquals(1L, driver.getKeyValueStore("global-store").get(1L));

            input.pipeInput(2L, valid);
            assertEquals(1L, driver.getKeyValueStore("global-store").get(2L));
            assertEquals(1, failedRecords.size());
        }
    }

    private Topology globalTableTopology() {
        final StreamsBuilder builder = new StreamsBuilder();
        builder.globalTable("global-topic",
            Consumed.with(Serdes.Long(), Serdes.Long()),
            Materialized.as(Stores.inMemoryKeyValueStore("global-store")));
        return builder.build();
    }

    public static class TrackingDeserializationExceptionHandler implements DeserializationExceptionHandler {
        private List<ConsumerRecord<byte[], byte[]>> failedRecords;

        @SuppressWarnings("unchecked")
        @Override
        public void configure(final Map<String, ?> configs) {
            failedRecords = (List<ConsumerRecord<byte[], byte[]>>) configs.get("test.failed.records");
        }

        @Override
        public Response handleError(final ErrorHandlerContext context,
                                    final ConsumerRecord<byte[], byte[]> record,
                                    final Exception exception) {
            assertInstanceOf(SerializationException.class, exception);
            assertEquals(record.topic(), context.topic());
            assertEquals(record.partition(), context.partition());
            assertEquals(record.offset(), context.offset());
            assertEquals(record.timestamp(), context.timestamp());
            assertEquals(record.headers(), context.headers());
            assertArrayEquals(record.key(), context.sourceRawKey());
            assertArrayEquals(record.value(), context.sourceRawValue());
            failedRecords.add(record);
            return Response.resume();
        }
    }

    private Topology setupMultipleSourcesPatternTopology(final Pattern... sourceTopicPatternNames) {
        final Topology topology = new Topology();

        final String[] processorNames = new String[sourceTopicPatternNames.length];
        int i = 0;
        for (final Pattern sourceTopicPatternName : sourceTopicPatternNames) {
            final String sourceName = sourceTopicPatternName + "-source";
            final String processorName = sourceTopicPatternName + "-processor";
            topology.addSource(sourceName, sourceTopicPatternName);
            processorNames[i++] = processorName;
            topology.addProcessor(processorName, new MockProcessorSupplier(), sourceName);
        }
        topology.addSink("sink-topic", SINK_TOPIC_1, processorNames);
        return topology;
    }

    @Test
    public void shouldProcessFromSourcesThatMatchMultiplePattern() {

        final  Pattern pattern2Source1 = Pattern.compile("source-topic-\\d");
        final  Pattern pattern2Source2 = Pattern.compile("source-topic-[A-Z]");
        final  String consumerTopic2 = "source-topic-Z";

        final TestRecord<byte[], byte[]> consumerRecord2 = new TestRecord<>(key2, value2, null, timestamp2);

        testDriver = new TopologyTestDriverBuilder(setupMultipleSourcesPatternTopology(pattern2Source1, pattern2Source2)).withConfig(config).build();

        final List<TTDTestRecord> processedRecords1 = mockProcessors.get(0).processedRecords;
        final List<TTDTestRecord> processedRecords2 = mockProcessors.get(1).processedRecords;

        pipeRecord(SOURCE_TOPIC_1, testRecord1);

        assertEquals(1, processedRecords1.size());
        assertEquals(0, processedRecords2.size());

        final TTDTestRecord record1 = processedRecords1.get(0);
        final TTDTestRecord expectedResult1 = new TTDTestRecord(SOURCE_TOPIC_1, testRecord1, 0L);
        assertEquals(expectedResult1, record1);

        pipeRecord(consumerTopic2, consumerRecord2);

        assertEquals(1, processedRecords1.size());
        assertEquals(1, processedRecords2.size());

        final TTDTestRecord record2 = processedRecords2.get(0);
        final TTDTestRecord expectedResult2 = new TTDTestRecord(consumerTopic2, consumerRecord2, 0L);
        assertEquals(expectedResult2, record2);
    }

    @Test
    public void shouldProcessFromSourceThatMatchPattern() {
        final String sourceName = "source";
        final Pattern pattern2Source1 = Pattern.compile("source-topic-\\d");

        final Topology topology = new Topology();

        topology.addSource(sourceName, pattern2Source1);
        topology.addSink("sink", SINK_TOPIC_1, sourceName);

        testDriver = new TopologyTestDriverBuilder(topology).withConfig(config).build();
        pipeRecord(SOURCE_TOPIC_1, testRecord1);

        final ProducerRecord<byte[], byte[]> outputRecord = testDriver.readRecord(SINK_TOPIC_1);
        assertArrayEquals(key1, outputRecord.key());
        assertArrayEquals(value1, outputRecord.value());
        assertEquals(SINK_TOPIC_1, outputRecord.topic());
    }

    @Test
    public void shouldThrowPatternNotValidForTopicNameException() {
        final String sourceName = "source";
        final String pattern2Source1 = "source-topic-\\d";

        final Topology topology = new Topology();

        topology.addSource(sourceName, pattern2Source1);
        topology.addSink("sink", SINK_TOPIC_1, sourceName);

        testDriver = new TopologyTestDriverBuilder(topology).withConfig(config).build();
        final TopologyException exception =
                assertThrows(TopologyException.class, () -> pipeRecord(SOURCE_TOPIC_1, testRecord1));
        final String str =
                String.format(
                        "Invalid topology: Topology add source of type String for topic: %s cannot contain regex pattern for " +
                                "input record topic: %s and hence cannot process the message.",
                        pattern2Source1,
                        SOURCE_TOPIC_1);
        assertEquals(str, exception.getMessage());
    }

    @Test
    public void shouldNotCreateStateDirectoryForStatelessTopology() {
        setup();
        final String stateDir = config.getProperty(StreamsConfig.STATE_DIR_CONFIG);
        final File appDir = new File(stateDir, config.getProperty(StreamsConfig.APPLICATION_ID_CONFIG));
        assertFalse(appDir.exists());
    }

    @Test
    public void shouldCreateStateDirectoryForStatefulTopology() {
        setup(Stores.persistentKeyValueStore("aggStore"));
        final String stateDir = config.getProperty(StreamsConfig.STATE_DIR_CONFIG);
        final File appDir = new File(stateDir, config.getProperty(StreamsConfig.APPLICATION_ID_CONFIG));

        assertTrue(appDir.exists());
        assertTrue(appDir.isDirectory());

        final TaskId taskId = new TaskId(0, 0);
        assertTrue(new File(appDir, taskId.toString()).exists());
    }

    @Test
    public void shouldEnqueueLaterOutputsAfterEarlierOnes() {
        final Topology topology = new Topology();
        topology.addSource("source", new StringDeserializer(), new StringDeserializer(), "input");
        topology.addProcessor(
            "recursiveProcessor",
            () -> new Processor<String, String, String, String>() {
                private ProcessorContext<String, String> context;

                @Override
                public void init(final ProcessorContext<String, String> context) {
                    this.context = context;
                }

                @Override
                public void process(final Record<String, String> record) {
                    final String value = record.value();
                    if (!value.startsWith("recurse-")) {
                        context.forward(record.withValue("recurse-" + value), "recursiveSink");
                    }
                    context.forward(record, "sink");
                }
            },
            "source"
        );
        topology.addSink("recursiveSink", "input", new StringSerializer(), new StringSerializer(), "recursiveProcessor");
        topology.addSink("sink", "output", new StringSerializer(), new StringSerializer(), "recursiveProcessor");

        try (final TopologyTestDriver topologyTestDriver = new TopologyTestDriverBuilder(topology).build()) {
            final TestInputTopic<String, String> in = topologyTestDriver.createInputTopic("input", new StringSerializer(), new StringSerializer());
            final TestOutputTopic<String, String> out = topologyTestDriver.createOutputTopic("output", new StringDeserializer(), new StringDeserializer());

            // given the topology above, we expect to see the output _first_ echo the input
            // and _then_ print it with "recurse-" prepended.

            in.pipeInput("B", "beta");
            final List<KeyValue<String, String>> events = out.readKeyValuesToList();
            assertEquals(
                Arrays.asList(
                    new KeyValue<>("B", "beta"),
                    new KeyValue<>("B", "recurse-beta")
                ),
                events
            );

        }
    }

    @Test
    public void shouldApplyGlobalUpdatesCorrectlyInRecursiveTopologies() {
        final Topology topology = new Topology();
        topology.addSource("source", new StringDeserializer(), new StringDeserializer(), "input");
        topology.addGlobalStore(
            Stores.keyValueStoreBuilder(Stores.inMemoryKeyValueStore("global-store"), Serdes.String(), Serdes.String()).withLoggingDisabled(),
            "globalSource",
            new StringDeserializer(),
            new StringDeserializer(),
            "global-topic",
            "globalProcessor",
            () -> new Processor<>() {
                private KeyValueStore<String, String> stateStore;

                @Override
                public void init(final ProcessorContext<Void, Void> context) {
                    stateStore = context.getStateStore("global-store");
                }

                @Override
                public void process(final Record<String, String> record) {
                    stateStore.put(record.key(), record.value());
                }
            }
        );
        topology.addProcessor(
            "recursiveProcessor",
            () -> new Processor<String, String, String, String>() {
                private ProcessorContext<String, String> context;

                @Override
                public void init(final ProcessorContext<String, String> context) {
                    this.context = context;
                }

                @Override
                public void process(final Record<String, String> record) {
                    final String value = record.value();
                    if (!value.startsWith("recurse-")) {
                        context.forward(record.withValue("recurse-" + value), "recursiveSink");
                    }
                    context.forward(record, "sink");
                    context.forward(record, "globalSink");
                }
            },
            "source"
        );
        topology.addSink("recursiveSink", "input", new StringSerializer(), new StringSerializer(), "recursiveProcessor");
        topology.addSink("sink", "output", new StringSerializer(), new StringSerializer(), "recursiveProcessor");
        topology.addSink("globalSink", "global-topic", new StringSerializer(), new StringSerializer(), "recursiveProcessor");

        try (final TopologyTestDriver topologyTestDriver = new TopologyTestDriverBuilder(topology).build()) {
            final TestInputTopic<String, String> in = topologyTestDriver.createInputTopic("input", new StringSerializer(), new StringSerializer());
            final TestOutputTopic<String, String> globalTopic = topologyTestDriver.createOutputTopic("global-topic", new StringDeserializer(), new StringDeserializer());

            in.pipeInput("A", "alpha");

            // expect the global store to correctly reflect the last update
            final KeyValueStore<String, String> keyValueStore = topologyTestDriver.getKeyValueStore("global-store");
            assertNotNull(keyValueStore);
            assertEquals("recurse-alpha", keyValueStore.get("A"));

            // and also just make sure the test really sent both events to the topic.
            final List<KeyValue<String, String>> events = globalTopic.readKeyValuesToList();
            assertEquals(
                Arrays.asList(
                    new KeyValue<>("A", "alpha"),
                    new KeyValue<>("A", "recurse-alpha")
                ),
                events
            );
        }
    }

    @Test
    public void shouldRespectTaskIdling() {
        final Properties properties = new Properties();
        // This is the key to this test. Wall-clock time doesn't advance automatically in TopologyTestDriver,
        // so with an idle time specified, TTD can't just expect all enqueued records to be processable.
        properties.setProperty(StreamsConfig.MAX_TASK_IDLE_MS_CONFIG, "1000");

        final Topology topology = new Topology();
        topology.addSource("source1", new StringDeserializer(), new StringDeserializer(), "input1");
        topology.addSource("source2", new StringDeserializer(), new StringDeserializer(), "input2");
        topology.addSink("sink", "output", new StringSerializer(), new StringSerializer(), "source1", "source2");

        try (final TopologyTestDriver topologyTestDriver = new TopologyTestDriverBuilder(topology).withConfig(properties).build()) {
            final TestInputTopic<String, String> in1 = topologyTestDriver.createInputTopic("input1", new StringSerializer(), new StringSerializer());
            final TestInputTopic<String, String> in2 = topologyTestDriver.createInputTopic("input2", new StringSerializer(), new StringSerializer());
            final TestOutputTopic<String, String> out = topologyTestDriver.createOutputTopic("output", new StringDeserializer(), new StringDeserializer());

            in1.pipeInput("A", "alpha");
            topologyTestDriver.advanceWallClockTime(Duration.ofMillis(1));

            // only one input has records, and it's only been one ms
            assertEquals(Collections.emptyList(), out.readKeyValuesToList());

            in2.pipeInput("B", "beta");

            // because both topics have records, we can process (even though it's only been one ms)
            // but after processing A (the earlier record), we now only have one input queued, so
            // task idling takes effect again
            assertEquals(
                Collections.singletonList(
                    new KeyValue<>("A", "alpha")
                ),
                out.readKeyValuesToList()
            );

            topologyTestDriver.advanceWallClockTime(Duration.ofSeconds(1));

            // now that one second has elapsed, the idle time has expired, and we can process B
            assertEquals(
                Collections.singletonList(
                    new KeyValue<>("B", "beta")
                ),
                out.readKeyValuesToList()
            );
        }
    }
}
