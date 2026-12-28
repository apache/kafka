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
package org.apache.kafka.streams.state.internals;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.IsolationLevel;
import org.apache.kafka.common.Metric;
import org.apache.kafka.common.MetricName;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.metrics.MetricConfig;
import org.apache.kafka.common.metrics.Metrics;
import org.apache.kafka.common.metrics.Sensor.RecordingLevel;
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.common.record.internal.RecordBatch;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.LongSerializer;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.serialization.Serializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.common.serialization.UUIDSerializer;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.common.utils.MockTime;
import org.apache.kafka.common.utils.Time;
import org.apache.kafka.common.utils.Utils;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.StreamsConfig.InternalConfig;
import org.apache.kafka.streams.errors.InvalidStateStoreException;
import org.apache.kafka.streams.errors.ProcessorStateException;
import org.apache.kafka.streams.errors.TaskCorruptedException;
import org.apache.kafka.streams.processor.StateStoreContext;
import org.apache.kafka.streams.processor.TaskId;
import org.apache.kafka.streams.processor.internals.ChangelogRecordDeserializationHelper;
import org.apache.kafka.streams.processor.internals.ProcessorRecordContext;
import org.apache.kafka.streams.processor.internals.metrics.StreamsMetricsImpl;
import org.apache.kafka.streams.query.Position;
import org.apache.kafka.streams.query.PositionBound;
import org.apache.kafka.streams.query.QueryConfig;
import org.apache.kafka.streams.query.QueryResult;
import org.apache.kafka.streams.query.RangeQuery;
import org.apache.kafka.streams.state.KeyValueIterator;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.streams.state.ReadOnlyKeyValueStore;
import org.apache.kafka.streams.state.RocksDBConfigSetter;
import org.apache.kafka.streams.state.StoreBuilder;
import org.apache.kafka.streams.state.Stores;
import org.apache.kafka.streams.state.internals.metrics.RocksDBMetricsRecorder;
import org.apache.kafka.test.InternalMockProcessorContext;
import org.apache.kafka.test.MockRocksDbConfigSetter;
import org.apache.kafka.test.StreamsTestUtils;
import org.apache.kafka.test.TestUtils;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;
import org.rocksdb.BlockBasedTableConfig;
import org.rocksdb.BloomFilter;
import org.rocksdb.Cache;
import org.rocksdb.ColumnFamilyDescriptor;
import org.rocksdb.ColumnFamilyHandle;
import org.rocksdb.ColumnFamilyOptions;
import org.rocksdb.DBOptions;
import org.rocksdb.Filter;
import org.rocksdb.LRUCache;
import org.rocksdb.Options;
import org.rocksdb.PlainTableConfig;
import org.rocksdb.RocksDB;
import org.rocksdb.Statistics;

import java.io.File;
import java.lang.reflect.Field;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.apache.kafka.common.utils.Utils.mkEntry;
import static org.apache.kafka.common.utils.Utils.mkMap;
import static org.apache.kafka.streams.state.internals.RocksDBStore.DB_FILE_DIR;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.ArgumentMatchers.notNull;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@SuppressWarnings("unchecked")
@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.STRICT_STUBS)
public class RocksDBStoreTest extends AbstractKeyValueStoreTest {
    private static boolean enableBloomFilters = false;
    static final String DB_NAME = "db-name";
    static final String METRICS_SCOPE = "metrics-scope";

    private File dir;
    private final Time time = new MockTime();
    private final Serializer<String> stringSerializer = new StringSerializer();
    private final Deserializer<String> stringDeserializer = new StringDeserializer();
    private final Serializer<Long> longSerializer = new LongSerializer();

    @Mock
    private RocksDBMetricsRecorder metricsRecorder;

    InternalMockProcessorContext<?, ?> context;
    RocksDBStore rocksDBStore;

    @BeforeEach
    public void setUp() {
        final Properties props = StreamsTestUtils.getStreamsConfig();
        props.put(StreamsConfig.ROCKSDB_CONFIG_SETTER_CLASS_CONFIG, MockRocksDbConfigSetter.class);
        dir = TestUtils.tempDirectory();
        context = new InternalMockProcessorContext<>(
                dir,
                Serdes.String(),
                Serdes.String(),
                new StreamsConfig(props)
        );
        rocksDBStore = getRocksDBStore();
    }

    @AfterEach
    public void tearDown() {
        rocksDBStore.close();
    }

    @Override
    protected <K, V> KeyValueStore<K, V> createKeyValueStore(final StateStoreContext context) {
        final StoreBuilder<KeyValueStore<K, V>> storeBuilder = Stores.keyValueStoreBuilder(
                Stores.persistentKeyValueStore("my-store"),
                (Serde<K>) context.keySerde(),
                (Serde<V>) context.valueSerde());

        final KeyValueStore<K, V> store = storeBuilder.build();
        store.init(context, store);
        return store;
    }

    RocksDBStore getRocksDBStore() {
        return new RocksDBStore(DB_NAME, METRICS_SCOPE);
    }

    private RocksDBStore getRocksDBStoreWithRocksDBMetricsRecorder() {
        return new RocksDBStore(DB_NAME, DB_FILE_DIR, metricsRecorder);
    }

    private RocksDBStore getRocksDBStoreWithCustomManagedIterators() {
        return new RocksDBStore(DB_NAME, DB_FILE_DIR, metricsRecorder, false);
    }

    private InternalMockProcessorContext<?, ?> getProcessorContext(final File stateDir, final Properties streamsProps) {
        return new InternalMockProcessorContext<>(
                stateDir,
            new StreamsConfig(streamsProps)
        );
    }

    private InternalMockProcessorContext<?, ?> getProcessorContext(final Properties streamsProps) {
        return getProcessorContext(TestUtils.tempDirectory(), streamsProps);
    }

    private InternalMockProcessorContext<?, ?> getProcessorContext(
        final RecordingLevel recordingLevel,
        final Class<? extends RocksDBConfigSetter> rocksDBConfigSetterClass) {

        final Properties streamsProps = StreamsTestUtils.getStreamsConfig();
        streamsProps.setProperty(StreamsConfig.METRICS_RECORDING_LEVEL_CONFIG, recordingLevel.name());
        streamsProps.put(StreamsConfig.ROCKSDB_CONFIG_SETTER_CLASS_CONFIG, rocksDBConfigSetterClass);
        return getProcessorContext(streamsProps);
    }

    private InternalMockProcessorContext<?, ?> getProcessorContext(final RecordingLevel recordingLevel) {
        final Properties streamsProps = StreamsTestUtils.getStreamsConfig();
        streamsProps.setProperty(StreamsConfig.METRICS_RECORDING_LEVEL_CONFIG, recordingLevel.name());
        return getProcessorContext(streamsProps);
    }

    private InternalMockProcessorContext<?, ?> getEOSProcessorContext(final File stateDir) {
        final Properties streamsProps = StreamsTestUtils.getStreamsConfig();
        streamsProps.setProperty(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, StreamsConfig.EXACTLY_ONCE_V2);
        return getProcessorContext(stateDir, streamsProps);
    }

    private InternalMockProcessorContext<?, ?> getTransactionalEOSProcessorContext(final File stateDir) {
        final Properties streamsProps = StreamsTestUtils.getStreamsConfig();
        streamsProps.setProperty(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, StreamsConfig.EXACTLY_ONCE_V2);
        streamsProps.setProperty(StreamsConfig.TRANSACTIONAL_STATE_STORES_CONFIG, "true");
        return getProcessorContext(stateDir, streamsProps);
    }

    @Test
    public void shouldInheritDefaultMaxWriteBufferNumberForOffsetsColumnFamily() throws Exception {
        context = getProcessorContext(RecordingLevel.INFO);
        rocksDBStore.init(context, rocksDBStore);

        assertEquals(
            rocksDBStore.db.getOptions(rocksDBStore.cfAccessor.dataColumnFamily()).maxWriteBufferNumber(),
            rocksDBStore.db.getOptions(rocksDBStore.cfAccessor.offsetsColumnFamily()).maxWriteBufferNumber()
        );
    }

    @Test
    public void shouldInheritConfiguredMaxWriteBufferNumberForOffsetsColumnFamily() throws Exception {
        context = getProcessorContext(RecordingLevel.INFO, RocksDBConfigSetterWithCustomMaxWriteBufferNumber.class);
        rocksDBStore.init(context, rocksDBStore);

        assertEquals(10, rocksDBStore.db.getOptions(rocksDBStore.cfAccessor.dataColumnFamily()).maxWriteBufferNumber());
        assertEquals(10, rocksDBStore.db.getOptions(rocksDBStore.cfAccessor.offsetsColumnFamily()).maxWriteBufferNumber());
    }

    public static class RocksDBConfigSetterWithCustomMaxWriteBufferNumber implements RocksDBConfigSetter {
        @Override
        public void setConfig(final String storeName, final Options options, final Map<String, Object> configs) {
            options.setMaxWriteBufferNumber(10);
        }

        @Override
        public void close(final String storeName, final Options options) {
        }
    }

    @Test
    public void shouldAddValueProvidersWithoutStatisticsToInjectedMetricsRecorderWhenRecordingLevelInfo() {
        rocksDBStore = getRocksDBStoreWithRocksDBMetricsRecorder();
        context = getProcessorContext(RecordingLevel.INFO);

        rocksDBStore.openDB(context.appConfigs(), context.stateDir());

        verify(metricsRecorder).addValueProviders(eq(DB_NAME), notNull(), notNull(), isNull());
    }

    @Test
    public void shouldAddValueProvidersWithStatisticsToInjectedMetricsRecorderWhenRecordingLevelDebug() {
        rocksDBStore = getRocksDBStoreWithRocksDBMetricsRecorder();
        context = getProcessorContext(RecordingLevel.DEBUG);

        rocksDBStore.openDB(context.appConfigs(), context.stateDir());

        verify(metricsRecorder).addValueProviders(eq(DB_NAME), notNull(), notNull(), notNull());
    }

    @Test
    public void shouldRestoreCommittedOffsetsAfterUncleanShutdownWhenEOSDisabled() throws Exception {
        final TopicPartition tp0 = new TopicPartition("topic-0", 0);
        final TopicPartition tp1 = new TopicPartition("topic-1", 0);
        final Map<TopicPartition, Long> offsetsToCommit = Map.of(tp0, 100L, tp1, 200L);
        rocksDBStore = getRocksDBStore();
        rocksDBStore.init(context, rocksDBStore);
        rocksDBStore.commit(offsetsToCommit);
        rocksDBStore.close();

        // Open clean
        rocksDBStore.init(context, rocksDBStore);
        assertEquals(100L, rocksDBStore.committedOffset(tp0));
        assertEquals(200L, rocksDBStore.committedOffset(tp1));
        rocksDBStore.close();

        // Simulate open invalid status
        overwritePersistedStoreStatusToOpen();
        rocksDBStore.init(context, rocksDBStore);
        assertEquals(100L, rocksDBStore.committedOffset(tp0));
        assertEquals(200L, rocksDBStore.committedOffset(tp1));
        rocksDBStore.close();

    }

    @Test
    public void shouldThrowOnInitWhenEOSEnabledAndPersistedStoreStatusIsInvalid() throws Exception {
        final InternalMockProcessorContext<?, ?> eosContext = getEOSProcessorContext(context.stateDir());
        rocksDBStore = getRocksDBStore();
        rocksDBStore.init(eosContext, rocksDBStore);
        rocksDBStore.close();

        overwritePersistedStoreStatusToOpen();

        final TaskCorruptedException stateException = assertThrows(TaskCorruptedException.class, () -> rocksDBStore.init(eosContext, rocksDBStore));
        assertEquals("Tasks [0_0] are corrupted and hence need to be re-initialized", stateException.getMessage());
        assertEquals("State store " + DB_NAME + " didn't find a valid state, since under EOS it has the risk of getting uncommitted data in stores", stateException.getCause().getMessage());
        rocksDBStore.close();
    }

    @Test
    public void shouldRemoveValueProvidersFromInjectedMetricsRecorderOnClose() {
        rocksDBStore = getRocksDBStoreWithRocksDBMetricsRecorder();
        try {
            context = getProcessorContext(RecordingLevel.DEBUG);
            rocksDBStore.openDB(context.appConfigs(), context.stateDir());
        } finally {
            rocksDBStore.close();
        }

        verify(metricsRecorder).removeValueProviders(DB_NAME);
    }

    public static class RocksDBConfigSetterWithUserProvidedStatistics implements RocksDBConfigSetter {
        public RocksDBConfigSetterWithUserProvidedStatistics() {}

        public void setConfig(final String storeName, final Options options, final Map<String, Object> configs) {
            lastStatistics = new Statistics();
            options.setStatistics(lastStatistics);
        }

        public void close(final String storeName, final Options options) {
            // We want to be in charge of closing our statistics ourselves.
            assertTrue(lastStatistics.isOwningHandle());
            lastStatistics.close();
            lastStatistics = null;
        }

        protected static Statistics lastStatistics = null;
    }

    @Test
    public void shouldNotSetStatisticsInValueProvidersWhenUserProvidesStatistics() {
        rocksDBStore = getRocksDBStoreWithRocksDBMetricsRecorder();
        context = getProcessorContext(RecordingLevel.DEBUG, RocksDBConfigSetterWithUserProvidedStatistics.class);

        rocksDBStore.openDB(context.appConfigs(), context.stateDir());

        verify(metricsRecorder).addValueProviders(eq(DB_NAME), notNull(), notNull(), isNull());
    }


    @Test
    public void shouldCloseStatisticsWhenUserProvidesStatistics() throws Exception {
        rocksDBStore = getRocksDBStoreWithRocksDBMetricsRecorder();
        context = getProcessorContext(RecordingLevel.DEBUG, RocksDBConfigSetterWithUserProvidedStatistics.class);

        rocksDBStore.openDB(context.appConfigs(), context.stateDir());
        final Statistics userStatistics = RocksDBConfigSetterWithUserProvidedStatistics.lastStatistics;
        final Statistics statisticsHandle = getStatistics(rocksDBStore);
        rocksDBStore.close();

        // Both statistics handles must be closed now.
        assertFalse(userStatistics.isOwningHandle());
        assertFalse(statisticsHandle.isOwningHandle());
        assertNull(getStatistics(rocksDBStore));
        assertNull(RocksDBConfigSetterWithUserProvidedStatistics.lastStatistics);
    }

    @Test
    public void shouldSetStatisticsInValueProvidersWhenUserProvidesNoStatistics() throws Exception {
        rocksDBStore = getRocksDBStoreWithRocksDBMetricsRecorder();
        context = getProcessorContext(RecordingLevel.DEBUG);

        rocksDBStore.openDB(context.appConfigs(), context.stateDir());

        verify(metricsRecorder).addValueProviders(eq(DB_NAME), notNull(), notNull(), eq(getStatistics(rocksDBStore)));
    }

    @Test
    public void shouldCloseStatisticsWhenUserProvidesNoStatistics() throws Exception {
        rocksDBStore = getRocksDBStoreWithRocksDBMetricsRecorder();
        context = getProcessorContext(RecordingLevel.DEBUG);

        rocksDBStore.openDB(context.appConfigs(), context.stateDir());
        final Statistics statisticsHandle = getStatistics(rocksDBStore);
        rocksDBStore.close();

        // Statistics handles must be closed now.
        assertFalse(statisticsHandle.isOwningHandle());
        assertNull(getStatistics(rocksDBStore));
    }


    public static class RocksDBConfigSetterWithUserProvidedNewBlockBasedTableFormatConfig implements RocksDBConfigSetter {
        public RocksDBConfigSetterWithUserProvidedNewBlockBasedTableFormatConfig() {}

        public void setConfig(final String storeName, final Options options, final Map<String, Object> configs) {
            options.setTableFormatConfig(new BlockBasedTableConfig());
        }

        public void close(final String storeName, final Options options) {
            options.statistics().close();
        }
    }

    @Test
    public void shouldThrowWhenUserProvidesNewBlockBasedTableFormatConfig() {
        rocksDBStore = getRocksDBStoreWithRocksDBMetricsRecorder();
        context = getProcessorContext(
            RecordingLevel.DEBUG,
            RocksDBConfigSetterWithUserProvidedNewBlockBasedTableFormatConfig.class
        );
        assertThrows(
            ProcessorStateException.class,
            () -> rocksDBStore.openDB(context.appConfigs(), context.stateDir()),
            "The used block-based table format configuration does not expose the " +
                    "block cache. Use the BlockBasedTableConfig instance provided by Options#tableFormatConfig() to configure " +
                    "the block-based table format of RocksDB. Do not provide a new instance of BlockBasedTableConfig to " +
                    "the RocksDB options."
        );
    }

    public static class RocksDBConfigSetterWithUserProvidedNewPlainTableFormatConfig implements RocksDBConfigSetter {
        public RocksDBConfigSetterWithUserProvidedNewPlainTableFormatConfig() {}

        public void setConfig(final String storeName, final Options options, final Map<String, Object> configs) {
            options.setTableFormatConfig(new PlainTableConfig());
        }

        public void close(final String storeName, final Options options) {
            options.statistics().close();
        }
    }

    @Test
    public void shouldNotSetCacheInValueProvidersWhenUserProvidesPlainTableFormatConfig() {
        rocksDBStore = getRocksDBStoreWithRocksDBMetricsRecorder();
        context = getProcessorContext(
            RecordingLevel.DEBUG,
            RocksDBConfigSetterWithUserProvidedNewPlainTableFormatConfig.class
        );

        rocksDBStore.openDB(context.appConfigs(), context.stateDir());

        verify(metricsRecorder).addValueProviders(eq(DB_NAME), notNull(), isNull(), notNull());
    }

    @Test
    public void shouldNotThrowExceptionOnRestoreWhenThereIsPreExistingRocksDbFiles() {
        rocksDBStore.init(context, rocksDBStore);
        rocksDBStore.put(new Bytes("existingKey".getBytes(UTF_8)), "existingValue".getBytes(UTF_8));
        rocksDBStore.commit(Map.of());

        final List<KeyValue<byte[], byte[]>> restoreBytes = new ArrayList<>();

        final byte[] restoredKey = "restoredKey".getBytes(UTF_8);
        final byte[] restoredValue = "restoredValue".getBytes(UTF_8);
        restoreBytes.add(KeyValue.pair(restoredKey, restoredValue));

        context.restore(DB_NAME, restoreBytes);

        assertEquals(
            "restoredValue",
            stringDeserializer.deserialize(
                null,
                rocksDBStore.get(new Bytes(stringSerializer.serialize(null, "restoredKey")))));
    }

    @Test
    public void shouldCallRocksDbConfigSetter() {
        MockRocksDbConfigSetter.called = false;

        final Properties props = StreamsTestUtils.getStreamsConfig();
        props.put(StreamsConfig.ROCKSDB_CONFIG_SETTER_CLASS_CONFIG, MockRocksDbConfigSetter.class);
        final Object param = new Object();
        props.put("abc.def", param);
        final InternalMockProcessorContext<String, String> context = new InternalMockProcessorContext<>(
            dir,
            Serdes.String(),
            Serdes.String(),
            new StreamsConfig(props)
        );

        rocksDBStore.init(context, rocksDBStore);

        assertTrue(MockRocksDbConfigSetter.called);
        assertEquals(param, MockRocksDbConfigSetter.configMap.get("abc.def"));
    }

    @Test
    public void shouldThrowProcessorStateExceptionOnOpeningReadOnlyDir() {
        final File tmpDir = TestUtils.tempDirectory();
        final InternalMockProcessorContext<?, ?> tmpContext = new InternalMockProcessorContext<>(tmpDir, new StreamsConfig(StreamsTestUtils.getStreamsConfig()));

        assertTrue(tmpDir.setReadOnly());

        assertThrows(ProcessorStateException.class, () -> rocksDBStore.openDB(tmpContext.appConfigs(), tmpContext.stateDir()));
    }

    @Test
    public void shouldPutAll() {
        final List<KeyValue<Bytes, byte[]>> entries = new ArrayList<>();
        entries.add(new KeyValue<>(
            new Bytes(stringSerializer.serialize(null, "1")),
            stringSerializer.serialize(null, "a")));
        entries.add(new KeyValue<>(
            new Bytes(stringSerializer.serialize(null, "2")),
            stringSerializer.serialize(null, "b")));
        entries.add(new KeyValue<>(
            new Bytes(stringSerializer.serialize(null, "3")),
            stringSerializer.serialize(null, "c")));

        rocksDBStore.init(context, rocksDBStore);
        rocksDBStore.putAll(entries);
        rocksDBStore.commit(Map.of());

        assertEquals(
            "a",
            stringDeserializer.deserialize(
                null,
                rocksDBStore.get(new Bytes(stringSerializer.serialize(null, "1")))));
        assertEquals(
            "b",
            stringDeserializer.deserialize(
                null,
                rocksDBStore.get(new Bytes(stringSerializer.serialize(null, "2")))));
        assertEquals(
            "c",
            stringDeserializer.deserialize(
                null,
                rocksDBStore.get(new Bytes(stringSerializer.serialize(null, "3")))));
    }

    @Test
    public void shouldMatchPositionAfterPut() {
        rocksDBStore.init(context, rocksDBStore);

        context.setRecordContext(new ProcessorRecordContext(0, 1, 0, "", new RecordHeaders()));
        rocksDBStore.put(new Bytes(stringSerializer.serialize(null, "one")), stringSerializer.serialize(null, "A"));
        context.setRecordContext(new ProcessorRecordContext(0, 2, 0, "", new RecordHeaders()));
        rocksDBStore.put(new Bytes(stringSerializer.serialize(null, "two")), stringSerializer.serialize(null, "B"));
        context.setRecordContext(new ProcessorRecordContext(0, 3, 0, "", new RecordHeaders()));
        rocksDBStore.put(new Bytes(stringSerializer.serialize(null, "three")), stringSerializer.serialize(null, "C"));

        final Position expected = Position.fromMap(mkMap(mkEntry("", mkMap(mkEntry(0, 3L)))));
        final Position actual = rocksDBStore.getPosition();
        assertEquals(expected, actual);
    }

    @Test
    public void shouldMatchPositionAfterPutAll() {
        rocksDBStore.init(context, rocksDBStore);

        // Every entry in one putAll is processed under the same record context, so the per-entry
        // updatePosition calls are idempotent: the position lands exactly where a single update at
        // that offset would leave it, regardless of the batch size.
        context.setRecordContext(new ProcessorRecordContext(0, 5, 0, "", new RecordHeaders()));
        rocksDBStore.putAll(List.of(
            KeyValue.pair(new Bytes(stringSerializer.serialize(null, "one")), stringSerializer.serialize(null, "A")),
            KeyValue.pair(new Bytes(stringSerializer.serialize(null, "two")), stringSerializer.serialize(null, "B")),
            KeyValue.pair(new Bytes(stringSerializer.serialize(null, "three")), stringSerializer.serialize(null, "C"))));

        final Position expected = Position.fromMap(mkMap(mkEntry("", mkMap(mkEntry(0, 5L)))));
        assertEquals(expected, rocksDBStore.getPosition());
    }

    @Test
    public void shouldReturnKeysWithGivenPrefix() {
        final List<KeyValue<Bytes, byte[]>> entries = new ArrayList<>();
        entries.add(new KeyValue<>(
            new Bytes(stringSerializer.serialize(null, "k1")),
            stringSerializer.serialize(null, "a")));
        entries.add(new KeyValue<>(
            new Bytes(stringSerializer.serialize(null, "prefix_3")),
            stringSerializer.serialize(null, "b")));
        entries.add(new KeyValue<>(
            new Bytes(stringSerializer.serialize(null, "k2")),
            stringSerializer.serialize(null, "c")));
        entries.add(new KeyValue<>(
            new Bytes(stringSerializer.serialize(null, "prefix_2")),
            stringSerializer.serialize(null, "d")));
        entries.add(new KeyValue<>(
            new Bytes(stringSerializer.serialize(null, "k3")),
            stringSerializer.serialize(null, "e")));
        entries.add(new KeyValue<>(
            new Bytes(stringSerializer.serialize(null, "prefix_1")),
            stringSerializer.serialize(null, "f")));

        rocksDBStore.init(context, rocksDBStore);
        rocksDBStore.putAll(entries);
        rocksDBStore.commit(Map.of());

        try (final KeyValueIterator<Bytes, byte[]> keysWithPrefix = rocksDBStore.prefixScan("prefix", stringSerializer)) {
            final List<String> valuesWithPrefix = new ArrayList<>();
            int numberOfKeysReturned = 0;

            while (keysWithPrefix.hasNext()) {
                final KeyValue<Bytes, byte[]> next = keysWithPrefix.next();
                valuesWithPrefix.add(new String(next.value));
                numberOfKeysReturned++;
            }
            assertEquals(3, numberOfKeysReturned);
            assertEquals("f", valuesWithPrefix.get(0));
            assertEquals("d", valuesWithPrefix.get(1));
            assertEquals("b", valuesWithPrefix.get(2));
        }
    }

    @Test
    public void shouldReturnKeysWithGivenPrefixExcludingNextKeyLargestKey() {
        final List<KeyValue<Bytes, byte[]>> entries = new ArrayList<>();
        entries.add(new KeyValue<>(
            new Bytes(stringSerializer.serialize(null, "abc")),
            stringSerializer.serialize(null, "f")));

        entries.add(new KeyValue<>(
            new Bytes(stringSerializer.serialize(null, "abcd")),
            stringSerializer.serialize(null, "f")));

        entries.add(new KeyValue<>(
            new Bytes(stringSerializer.serialize(null, "abce")),
            stringSerializer.serialize(null, "f")));

        rocksDBStore.init(context, rocksDBStore);
        rocksDBStore.putAll(entries);
        rocksDBStore.commit(Map.of());

        try (final KeyValueIterator<Bytes, byte[]> keysWithPrefixAsabcd = rocksDBStore.prefixScan("abcd", stringSerializer)) {
            int numberOfKeysReturned = 0;

            while (keysWithPrefixAsabcd.hasNext()) {
                keysWithPrefixAsabcd.next().key.get();
                numberOfKeysReturned++;
            }

            assertEquals(1, numberOfKeysReturned);
        }
    }

    @Test
    public void shouldAllowCustomManagedIterators() {
        rocksDBStore = getRocksDBStoreWithCustomManagedIterators();
        rocksDBStore.init(context, rocksDBStore);
        final Set<KeyValueIterator<Bytes, byte[]>> openIterators = new HashSet<>();

        final KeyValueIterator<Bytes, byte[]> prefixScanIterator = rocksDBStore.prefixScan("abcd", stringSerializer, openIterators);
        assertEquals(1, openIterators.size());
        prefixScanIterator.close();
        assertEquals(0, openIterators.size());

        final KeyValueIterator<Bytes, byte[]> rangeIterator = rocksDBStore.range(null, new Bytes(stringSerializer.serialize(null, "1")), openIterators);
        assertEquals(1, openIterators.size());
        rangeIterator.close();
        assertEquals(0, openIterators.size());

        final KeyValueIterator<Bytes, byte[]> reverseRangeIterator = rocksDBStore.reverseRange(null, new Bytes(stringSerializer.serialize(null, "1")), openIterators);
        assertEquals(1, openIterators.size());
        reverseRangeIterator.close();
        assertEquals(0, openIterators.size());

        final KeyValueIterator<Bytes, byte[]> allIterator = rocksDBStore.all(openIterators);
        assertEquals(1, openIterators.size());
        allIterator.close();
        assertEquals(0, openIterators.size());

        final KeyValueIterator<Bytes, byte[]> reverseAllIterator = rocksDBStore.reverseAll(openIterators);
        assertEquals(1, openIterators.size());
        reverseAllIterator.close();
        assertEquals(0, openIterators.size());
    }

    @SuppressWarnings("resource")
    @Test
    public void shouldRequireOpenIteratorsWhenUsingCustomManagedIterators() {
        rocksDBStore = getRocksDBStoreWithCustomManagedIterators();
        rocksDBStore.init(context, rocksDBStore);

        assertThrows(IllegalStateException.class,
            () -> rocksDBStore.prefixScan("abcd", stringSerializer));
        assertThrows(IllegalStateException.class,
            () -> rocksDBStore.range(null, new Bytes(stringSerializer.serialize(null, "1"))));
        assertThrows(IllegalStateException.class,
            () -> rocksDBStore.reverseRange(null, new Bytes(stringSerializer.serialize(null, "1"))));
        assertThrows(IllegalStateException.class, () -> rocksDBStore.all());
        assertThrows(IllegalStateException.class, () -> rocksDBStore.reverseAll());
    }

    @SuppressWarnings("resource")
    @Test
    public void shouldNotAllowOpenIteratorsWhenUsingAutoManagedIterators() {
        rocksDBStore = getRocksDBStore();
        rocksDBStore.init(context, rocksDBStore);
        final Set<KeyValueIterator<Bytes, byte[]>> openIterators = new HashSet<>();

        assertThrows(IllegalStateException.class,
            () -> rocksDBStore.prefixScan("abcd", stringSerializer, openIterators));
        assertThrows(IllegalStateException.class,
            () -> rocksDBStore.range(null, new Bytes(stringSerializer.serialize(null, "1")), openIterators));
        assertThrows(IllegalStateException.class,
            () -> rocksDBStore.reverseRange(null, new Bytes(stringSerializer.serialize(null, "1")), openIterators));
        assertThrows(IllegalStateException.class, () -> rocksDBStore.all(openIterators));
        assertThrows(IllegalStateException.class, () -> rocksDBStore.reverseAll(openIterators));
    }

    @SuppressWarnings("resource")
    @Test
    public void shouldReturnUUIDsWithStringPrefix() {
        final List<KeyValue<Bytes, byte[]>> entries = new ArrayList<>();
        final UUIDSerializer uuidSerializer = new UUIDSerializer();
        final UUID uuid1 = UUID.randomUUID();
        final UUID uuid2 = UUID.randomUUID();
        final String prefix = uuid1.toString().substring(0, 4);
        final int numMatches = uuid2.toString().substring(0, 4).equals(prefix) ? 2 : 1;

        entries.add(new KeyValue<>(
            new Bytes(uuidSerializer.serialize(null, uuid1)),
            stringSerializer.serialize(null, "a")));
        entries.add(new KeyValue<>(
            new Bytes(uuidSerializer.serialize(null, uuid2)),
            stringSerializer.serialize(null, "b")));

        rocksDBStore.init(context, rocksDBStore);
        rocksDBStore.putAll(entries);
        rocksDBStore.commit(Map.of());

        try (final KeyValueIterator<Bytes, byte[]> keysWithPrefix = rocksDBStore.prefixScan(prefix, stringSerializer)) {
            final List<String> valuesWithPrefix = new ArrayList<>();
            int numberOfKeysReturned = 0;

            while (keysWithPrefix.hasNext()) {
                final KeyValue<Bytes, byte[]> next = keysWithPrefix.next();
                valuesWithPrefix.add(new String(next.value));
                numberOfKeysReturned++;
            }

            assertEquals(numMatches, numberOfKeysReturned);
            if (numMatches == 2) {
                assertTrue("a".equals(valuesWithPrefix.get(0)) || "b".equals(valuesWithPrefix.get(0)));
            } else {
                assertEquals("a", valuesWithPrefix.get(0));
            }
        }
    }

    @Test
    public void shouldReturnNoKeys() {
        final List<KeyValue<Bytes, byte[]>> entries = new ArrayList<>();
        entries.add(new KeyValue<>(
            new Bytes(stringSerializer.serialize(null, "a")),
            stringSerializer.serialize(null, "a")));
        entries.add(new KeyValue<>(
            new Bytes(stringSerializer.serialize(null, "b")),
            stringSerializer.serialize(null, "c")));
        entries.add(new KeyValue<>(
            new Bytes(stringSerializer.serialize(null, "c")),
            stringSerializer.serialize(null, "e")));
        rocksDBStore.init(context, rocksDBStore);
        rocksDBStore.putAll(entries);
        rocksDBStore.commit(Map.of());

        try (final KeyValueIterator<Bytes, byte[]> keysWithPrefix = rocksDBStore.prefixScan("d", stringSerializer)) {
            int numberOfKeysReturned = 0;

            while (keysWithPrefix.hasNext()) {
                keysWithPrefix.next();
                numberOfKeysReturned++;
            }
            assertEquals(0, numberOfKeysReturned);
        }
    }

    @Test
    public void shouldRestoreAll() {
        final List<KeyValue<byte[], byte[]>> entries = getKeyValueEntries();

        rocksDBStore.init(context, rocksDBStore);
        context.restore(rocksDBStore.name(), entries);

        assertEquals(
            "a",
            stringDeserializer.deserialize(
                null,
                rocksDBStore.get(new Bytes(stringSerializer.serialize(null, "1")))));
        assertEquals(
            "b",
            stringDeserializer.deserialize(
                null,
                rocksDBStore.get(new Bytes(stringSerializer.serialize(null, "2")))));
        assertEquals(
            "c",
            stringDeserializer.deserialize(
                null,
                rocksDBStore.get(new Bytes(stringSerializer.serialize(null, "3")))));
    }

    @Test
    public void shouldPutOnlyIfAbsentValue() {
        rocksDBStore.init(context, rocksDBStore);
        final Bytes keyBytes = new Bytes(stringSerializer.serialize(null, "one"));
        final byte[] valueBytes = stringSerializer.serialize(null, "A");
        final byte[] valueBytesUpdate = stringSerializer.serialize(null, "B");

        rocksDBStore.putIfAbsent(keyBytes, valueBytes);
        rocksDBStore.putIfAbsent(keyBytes, valueBytesUpdate);

        final String retrievedValue = stringDeserializer.deserialize(null, rocksDBStore.get(keyBytes));
        assertEquals("A", retrievedValue);
    }

    @Test
    public void shouldHandleDeletesOnRestoreAll() {
        final List<KeyValue<byte[], byte[]>> entries = getKeyValueEntries();
        entries.add(new KeyValue<>("1".getBytes(UTF_8), null));

        rocksDBStore.init(context, rocksDBStore);
        context.restore(rocksDBStore.name(), entries);

        try (final KeyValueIterator<Bytes, byte[]> iterator = rocksDBStore.all()) {
            final Set<String> keys = new HashSet<>();

            while (iterator.hasNext()) {
                keys.add(stringDeserializer.deserialize(null, iterator.next().key.get()));
            }

            assertEquals(Set.of("2", "3"), keys);
        }
    }

    @Test
    public void shouldHandleDeletesAndPutBackOnRestoreAll() {
        final List<KeyValue<byte[], byte[]>> entries = new ArrayList<>();
        entries.add(new KeyValue<>("1".getBytes(UTF_8), "a".getBytes(UTF_8)));
        entries.add(new KeyValue<>("2".getBytes(UTF_8), "b".getBytes(UTF_8)));
        // this will be deleted
        entries.add(new KeyValue<>("1".getBytes(UTF_8), null));
        entries.add(new KeyValue<>("3".getBytes(UTF_8), "c".getBytes(UTF_8)));
        // this will restore key "1" as WriteBatch applies updates in order
        entries.add(new KeyValue<>("1".getBytes(UTF_8), "restored".getBytes(UTF_8)));

        rocksDBStore.init(context, rocksDBStore);
        context.restore(rocksDBStore.name(), entries);

        try (final KeyValueIterator<Bytes, byte[]> iterator = rocksDBStore.all()) {
            final Set<String> keys = new HashSet<>();

            while (iterator.hasNext()) {
                keys.add(stringDeserializer.deserialize(null, iterator.next().key.get()));
            }

            assertEquals(Set.of("1", "2", "3"), keys);

            assertEquals(
                "restored",
                stringDeserializer.deserialize(
                    null,
                    rocksDBStore.get(new Bytes(stringSerializer.serialize(null, "1")))));
            assertEquals(
                "b",
                stringDeserializer.deserialize(
                    null,
                    rocksDBStore.get(new Bytes(stringSerializer.serialize(null, "2")))));
            assertEquals(
                "c",
                stringDeserializer.deserialize(
                    null,
                    rocksDBStore.get(new Bytes(stringSerializer.serialize(null, "3")))));
        }
    }

    @Test
    public void shouldRestoreThenDeleteOnRestoreAll() {
        final List<KeyValue<byte[], byte[]>> entries = getKeyValueEntries();

        rocksDBStore.init(context, rocksDBStore);

        context.restore(rocksDBStore.name(), entries);

        assertEquals(
            "a",
            stringDeserializer.deserialize(
                null,
                rocksDBStore.get(new Bytes(stringSerializer.serialize(null, "1")))));
        assertEquals(
            "b",
            stringDeserializer.deserialize(
                null,
                rocksDBStore.get(new Bytes(stringSerializer.serialize(null, "2")))));
        assertEquals(
            "c",
            stringDeserializer.deserialize(
                null,
                rocksDBStore.get(new Bytes(stringSerializer.serialize(null, "3")))));

        entries.clear();

        entries.add(new KeyValue<>("2".getBytes(UTF_8), "b".getBytes(UTF_8)));
        entries.add(new KeyValue<>("3".getBytes(UTF_8), "c".getBytes(UTF_8)));
        entries.add(new KeyValue<>("1".getBytes(UTF_8), null));

        context.restore(rocksDBStore.name(), entries);

        try (final KeyValueIterator<Bytes, byte[]> iterator = rocksDBStore.all()) {
            final Set<String> keys = new HashSet<>();

            while (iterator.hasNext()) {
                keys.add(stringDeserializer.deserialize(null, iterator.next().key.get()));
            }

            assertEquals(Set.of("2", "3"), keys);
        }
    }

    @Test
    public void shouldThrowNullPointerExceptionOnNullPut() {
        rocksDBStore.init(context, rocksDBStore);
        assertThrows(
            NullPointerException.class,
            () -> rocksDBStore.put(null, stringSerializer.serialize(null, "someVal")));
    }

    @Test
    public void shouldThrowNullPointerExceptionOnNullPutAll() {
        rocksDBStore.init(context, rocksDBStore);
        assertThrows(
            NullPointerException.class,
            () -> rocksDBStore.put(null, stringSerializer.serialize(null, "someVal")));
    }

    @Test
    public void shouldThrowNullPointerExceptionOnNullGet() {
        rocksDBStore.init(context, rocksDBStore);
        assertThrows(
            NullPointerException.class,
            () -> rocksDBStore.get(null));
    }

    @Test
    public void shouldThrowNullPointerExceptionOnDelete() {
        rocksDBStore.init(context, rocksDBStore);
        assertThrows(
            NullPointerException.class,
            () -> rocksDBStore.delete(null));
    }

    @Test
    public void shouldReturnValueOnRange() {
        rocksDBStore.init(context, rocksDBStore);

        final KeyValue<String, String> kv0 = new KeyValue<>("0", "zero");
        final KeyValue<String, String> kv1 = new KeyValue<>("1", "one");
        final KeyValue<String, String> kv2 = new KeyValue<>("2", "two");

        rocksDBStore.put(new Bytes(kv0.key.getBytes(UTF_8)), kv0.value.getBytes(UTF_8));
        rocksDBStore.put(new Bytes(kv1.key.getBytes(UTF_8)), kv1.value.getBytes(UTF_8));
        rocksDBStore.put(new Bytes(kv2.key.getBytes(UTF_8)), kv2.value.getBytes(UTF_8));

        final LinkedList<KeyValue<String, String>> expectedContents = new LinkedList<>();
        expectedContents.add(kv0);
        expectedContents.add(kv1);

        try (final KeyValueIterator<Bytes, byte[]> iterator = rocksDBStore.range(null, new Bytes(stringSerializer.serialize(null, "1")))) {
            assertEquals(expectedContents, getDeserializedList(iterator));
        }
    }

    @Test
    public void shouldHandleToggleOfEnablingBloomFilters() {
        final Properties props = StreamsTestUtils.getStreamsConfig();
        props.put(StreamsConfig.ROCKSDB_CONFIG_SETTER_CLASS_CONFIG, TestingBloomFilterRocksDBConfigSetter.class);
        dir = TestUtils.tempDirectory();
        context = new InternalMockProcessorContext<>(dir,
            Serdes.String(),
            Serdes.String(),
            new StreamsConfig(props));

        enableBloomFilters = false;
        rocksDBStore.init(context, rocksDBStore);

        final List<String> expectedValues = new ArrayList<>();
        expectedValues.add("a");
        expectedValues.add("b");
        expectedValues.add("c");

        final List<KeyValue<byte[], byte[]>> keyValues = getKeyValueEntries();
        for (final KeyValue<byte[], byte[]> keyValue : keyValues) {
            rocksDBStore.put(new Bytes(keyValue.key), keyValue.value);
        }

        int expectedIndex = 0;
        for (final KeyValue<byte[], byte[]> keyValue : keyValues) {
            final byte[] valBytes = rocksDBStore.get(new Bytes(keyValue.key));
            assertEquals(expectedValues.get(expectedIndex++), new String(valBytes, UTF_8));
        }
        assertFalse(TestingBloomFilterRocksDBConfigSetter.bloomFiltersSet);

        rocksDBStore.close();
        expectedIndex = 0;

        // reopen with Bloom Filters enabled
        // should open fine without errors
        enableBloomFilters = true;
        rocksDBStore.init(context, rocksDBStore);

        for (final KeyValue<byte[], byte[]> keyValue : keyValues) {
            final byte[] valBytes = rocksDBStore.get(new Bytes(keyValue.key));
            assertEquals(expectedValues.get(expectedIndex++), new String(valBytes, UTF_8));
        }

        assertTrue(TestingBloomFilterRocksDBConfigSetter.bloomFiltersSet);
    }

    @Test
    public void shouldVerifyThatMetricsRecordedFromStatisticsGetMeasurementsFromRocksDB() {
        final TaskId taskId = new TaskId(0, 0);

        final Metrics metrics = new Metrics(new MetricConfig().recordLevel(RecordingLevel.DEBUG));
        final StreamsMetricsImpl streamsMetrics =
            new StreamsMetricsImpl(metrics, "test-application", time);

        context = mock(InternalMockProcessorContext.class);
        when(context.metrics()).thenReturn(streamsMetrics);
        when(context.taskId()).thenReturn(taskId);
        when(context.appConfigs())
            .thenReturn(new StreamsConfig(StreamsTestUtils.getStreamsConfig()).originals());
        when(context.stateDir()).thenReturn(dir);
        final MonotonicProcessorRecordContext processorRecordContext = new MonotonicProcessorRecordContext("test", 0);
        when(context.recordMetadata()).thenReturn(Optional.of(processorRecordContext));

        rocksDBStore.init(context, rocksDBStore);
        final byte[] key = "hello".getBytes();
        final byte[] value = "world".getBytes();
        rocksDBStore.put(Bytes.wrap(key), value);

        streamsMetrics.rocksDBMetricsRecordingTrigger().run();

        final Metric bytesWrittenTotal = metrics.metric(new MetricName(
            "bytes-written-total",
            StreamsMetricsImpl.STATE_STORE_LEVEL_GROUP,
            "description is not verified",
            streamsMetrics.storeLevelTagMap(taskId.toString(), METRICS_SCOPE, DB_NAME)
        ));
        assertTrue(Double.compare((double) bytesWrittenTotal.metricValue(), 0d) > 0);
    }

    @Test
    public void shouldNotRegisterStatisticsBasedMetricsWhenUserProvidesStatistics() {
        // KAFKA-10397: when the user supplies their own Statistics object via RocksDBConfigSetter,
        // Streams must not read it (that would reset the user's counters), so the statistics-based
        // metrics can never be recorded. They must therefore not be exposed at all, even at
        // metrics.recording.level=DEBUG. The property-based gauges, which read the RocksDB instance
        // directly, must still be exposed.
        final TaskId taskId = new TaskId(0, 0);

        final Metrics metrics = new Metrics(new MetricConfig().recordLevel(RecordingLevel.DEBUG));
        final StreamsMetricsImpl streamsMetrics =
            new StreamsMetricsImpl(metrics, "test-application", time);

        final Properties props = StreamsTestUtils.getStreamsConfig();
        props.put(StreamsConfig.ROCKSDB_CONFIG_SETTER_CLASS_CONFIG, RocksDBConfigSetterWithUserProvidedStatistics.class);

        context = mock(InternalMockProcessorContext.class);
        when(context.metrics()).thenReturn(streamsMetrics);
        when(context.taskId()).thenReturn(taskId);
        when(context.appConfigs()).thenReturn(new StreamsConfig(props).originals());
        when(context.stateDir()).thenReturn(dir);
        final MonotonicProcessorRecordContext processorRecordContext = new MonotonicProcessorRecordContext("test", 0);
        when(context.recordMetadata()).thenReturn(Optional.of(processorRecordContext));

        rocksDBStore.init(context, rocksDBStore);
        rocksDBStore.put(Bytes.wrap("hello".getBytes()), "world".getBytes());

        streamsMetrics.rocksDBMetricsRecordingTrigger().run();

        // A statistics-based metric must NOT be registered ...
        final Metric bytesWrittenTotal = metrics.metric(new MetricName(
            "bytes-written-total",
            StreamsMetricsImpl.STATE_STORE_LEVEL_GROUP,
            "description is not verified",
            streamsMetrics.storeLevelTagMap(taskId.toString(), METRICS_SCOPE, DB_NAME)
        ));
        assertNull(bytesWrittenTotal);

        // ... but a property-based gauge must still be registered.
        final Metric numberOfEntriesActiveMemTable = metrics.metric(new MetricName(
            "num-entries-active-mem-table",
            StreamsMetricsImpl.STATE_STORE_LEVEL_GROUP,
            "description is not verified",
            streamsMetrics.storeLevelTagMap(taskId.toString(), METRICS_SCOPE, DB_NAME)
        ));
        assertThat(numberOfEntriesActiveMemTable, notNullValue());
    }

    @Test
    public void shouldVerifyThatMetricsRecordedFromPropertiesGetMeasurementsFromRocksDB() {
        final TaskId taskId = new TaskId(0, 0);

        final Metrics metrics = new Metrics(new MetricConfig().recordLevel(RecordingLevel.INFO));
        final StreamsMetricsImpl streamsMetrics =
            new StreamsMetricsImpl(metrics, "test-application", time);

        context = mock(InternalMockProcessorContext.class);
        when(context.metrics()).thenReturn(streamsMetrics);
        when(context.taskId()).thenReturn(taskId);
        when(context.appConfigs())
                .thenReturn(new StreamsConfig(StreamsTestUtils.getStreamsConfig()).originals());
        when(context.stateDir()).thenReturn(dir);
        final MonotonicProcessorRecordContext processorRecordContext = new MonotonicProcessorRecordContext("test", 0);
        when(context.recordMetadata()).thenReturn(Optional.of(processorRecordContext));

        rocksDBStore.init(context, rocksDBStore);
        final byte[] key = "hello".getBytes();
        final byte[] value = "world".getBytes();
        rocksDBStore.put(Bytes.wrap(key), value);

        final Metric numberOfEntriesActiveMemTable = metrics.metric(new MetricName(
            "num-entries-active-mem-table",
            StreamsMetricsImpl.STATE_STORE_LEVEL_GROUP,
            "description is not verified",
            streamsMetrics.storeLevelTagMap(taskId.toString(), METRICS_SCOPE, DB_NAME)
        ));
        assertNotNull(numberOfEntriesActiveMemTable);
        assertTrue(((BigInteger) numberOfEntriesActiveMemTable.metricValue()).compareTo(BigInteger.valueOf(0)) > 0);
    }

    @Test
    public void shouldVerifyThatPropertyBasedMetricsUseValidPropertyName() {
        final TaskId taskId = new TaskId(0, 0);

        final Metrics metrics = new Metrics(new MetricConfig().recordLevel(RecordingLevel.INFO));
        final StreamsMetricsImpl streamsMetrics =
            new StreamsMetricsImpl(metrics, "test-application", time);

        final Properties props = StreamsTestUtils.getStreamsConfig();
        context = mock(InternalMockProcessorContext.class);
        when(context.metrics()).thenReturn(streamsMetrics);
        when(context.taskId()).thenReturn(taskId);
        when(context.appConfigs()).thenReturn(new StreamsConfig(props).originals());
        when(context.stateDir()).thenReturn(dir);

        rocksDBStore.init(context, rocksDBStore);

        final List<String> propertyNames = Arrays.asList(
            "num-entries-active-mem-table",
            "num-deletes-active-mem-table",
            "num-entries-imm-mem-tables",
            "num-deletes-imm-mem-tables",
            "num-immutable-mem-table",
            "cur-size-active-mem-table",
            "cur-size-all-mem-tables",
            "size-all-mem-tables",
            "mem-table-flush-pending",
            "num-running-flushes",
            "compaction-pending",
            "num-running-compactions",
            "estimate-pending-compaction-bytes",
            "total-sst-files-size",
            "live-sst-files-size",
            "num-live-versions",
            "block-cache-capacity",
            "block-cache-usage",
            "block-cache-pinned-usage",
            "estimate-num-keys",
            "estimate-table-readers-mem",
            "background-errors"
        );
        for (final String propertyname : propertyNames) {
            final Metric metric = metrics.metric(new MetricName(
                propertyname,
                StreamsMetricsImpl.STATE_STORE_LEVEL_GROUP,
                "description is not verified",
                streamsMetrics.storeLevelTagMap(taskId.toString(), METRICS_SCOPE, DB_NAME)
            ));
            assertNotNull(metric, "Metric " + propertyname + " not found!");
            metric.metricValue();
        }
    }

    @Test
    public void shouldPerformRangeQueriesWithCachingDisabled() {
        context.setTime(1L);
        store.put(1, "hi");
        store.put(2, "goodbye");
        try (final KeyValueIterator<Integer, String> range = store.range(1, 2)) {
            assertEquals("hi", range.next().value);
            assertEquals("goodbye", range.next().value);
            assertFalse(range.hasNext());
        }
    }

    @Test
    public void shouldPerformAllQueriesWithCachingDisabled() {
        context.setTime(1L);
        store.put(1, "hi");
        store.put(2, "goodbye");
        try (final KeyValueIterator<Integer, String> range = store.all()) {
            assertEquals("hi", range.next().value);
            assertEquals("goodbye", range.next().value);
            assertFalse(range.hasNext());
        }
    }

    @Test
    public void shouldCloseOpenRangeIteratorsWhenStoreClosedAndThrowInvalidStateStoreOnHasNextAndNext() {
        context.setTime(1L);
        store.put(1, "hi");
        store.put(2, "goodbye");
        try (final KeyValueIterator<Integer, String> iteratorOne = store.range(1, 5);
             final KeyValueIterator<Integer, String> iteratorTwo = store.range(1, 4)) {

            assertTrue(iteratorOne.hasNext());
            assertTrue(iteratorTwo.hasNext());

            store.close();

            assertThrows(InvalidStateStoreException.class, iteratorOne::hasNext);
            assertThrows(InvalidStateStoreException.class, iteratorOne::next);
            assertThrows(InvalidStateStoreException.class, iteratorTwo::hasNext);
            assertThrows(InvalidStateStoreException.class, iteratorTwo::next);
        }
    }

    @Test
    public void shouldRestoreRecordsAndConsistencyVectorSingleTopic() {
        final List<ConsumerRecord<byte[], byte[]>> entries = getChangelogRecords();
        final Properties props = StreamsTestUtils.getStreamsConfig();
        props.put(StreamsConfig.ROCKSDB_CONFIG_SETTER_CLASS_CONFIG, MockRocksDbConfigSetter.class);
        props.put(InternalConfig.IQ_CONSISTENCY_OFFSET_VECTOR_ENABLED, true);
        dir = TestUtils.tempDirectory();
        context = new InternalMockProcessorContext<>(
                dir,
                Serdes.String(),
                Serdes.String(),
                new StreamsConfig(props)
        );
        rocksDBStore.init(context, rocksDBStore);
        context.restoreWithHeaders(rocksDBStore.name(), entries);

        assertEquals(
                "a",
                stringDeserializer.deserialize(
                        null,
                        rocksDBStore.get(new Bytes(stringSerializer.serialize(null, "1")))));
        assertEquals(
                "b",
                stringDeserializer.deserialize(
                        null,
                        rocksDBStore.get(new Bytes(stringSerializer.serialize(null, "2")))));
        assertEquals(
                "c",
                stringDeserializer.deserialize(
                        null,
                        rocksDBStore.get(new Bytes(stringSerializer.serialize(null, "3")))));

        assertNotNull(rocksDBStore.getPosition());
        assertNotNull(rocksDBStore.getPosition().getPartitionPositions(""));
        assertEquals(3L, rocksDBStore.getPosition().getPartitionPositions("").get(0));
    }

    @Test
    public void shouldRestoreRecordsAndConsistencyVectorMultipleTopics() {
        final List<ConsumerRecord<byte[], byte[]>> entries = getChangelogRecordsMultipleTopics();
        final Properties props = StreamsTestUtils.getStreamsConfig();
        props.put(StreamsConfig.ROCKSDB_CONFIG_SETTER_CLASS_CONFIG, MockRocksDbConfigSetter.class);
        props.put(InternalConfig.IQ_CONSISTENCY_OFFSET_VECTOR_ENABLED, true);
        dir = TestUtils.tempDirectory();
        context = new InternalMockProcessorContext<>(
                dir,
                Serdes.String(),
                Serdes.String(),
                new StreamsConfig(props)
        );
        rocksDBStore.init(context, rocksDBStore);
        context.restoreWithHeaders(rocksDBStore.name(), entries);

        assertEquals(
                "a",
                stringDeserializer.deserialize(
                        null,
                        rocksDBStore.get(new Bytes(stringSerializer.serialize(null, "1")))));
        assertEquals(
                "b",
                stringDeserializer.deserialize(
                        null,
                        rocksDBStore.get(new Bytes(stringSerializer.serialize(null, "2")))));
        assertEquals(
                "c",
                stringDeserializer.deserialize(
                        null,
                        rocksDBStore.get(new Bytes(stringSerializer.serialize(null, "3")))));

        assertNotNull(rocksDBStore.getPosition());
        assertNotNull(rocksDBStore.getPosition().getPartitionPositions("A"));
        assertEquals(3L, rocksDBStore.getPosition().getPartitionPositions("A").get(0));
        assertNotNull(rocksDBStore.getPosition().getPartitionPositions("B"));
        assertEquals(2L, rocksDBStore.getPosition().getPartitionPositions("B").get(0));
    }

    @Test
    public void shouldHandleTombstoneRecords() {
        final List<ConsumerRecord<byte[], byte[]>> entries = getChangelogRecordsWithTombstones();
        final Properties props = StreamsTestUtils.getStreamsConfig();
        props.put(StreamsConfig.ROCKSDB_CONFIG_SETTER_CLASS_CONFIG, MockRocksDbConfigSetter.class);
        props.put(InternalConfig.IQ_CONSISTENCY_OFFSET_VECTOR_ENABLED, true);
        dir = TestUtils.tempDirectory();
        context = new InternalMockProcessorContext<>(
                dir,
                Serdes.String(),
                Serdes.String(),
                new StreamsConfig(props)
        );
        rocksDBStore.init(context, rocksDBStore);
        context.restoreWithHeaders(rocksDBStore.name(), entries);

        assertNull(stringDeserializer.deserialize(
                null,
                rocksDBStore.get(new Bytes(stringSerializer.serialize(null, "1")))));

        assertNotNull(rocksDBStore.getPosition());
        assertEquals(2L, rocksDBStore.getPosition().getPartitionPositions("A").get(0));
    }

    @Test
    public void shouldNotThrowWhenRestoringOnMissingHeaders() {
        final List<KeyValue<byte[], byte[]>> entries = getChangelogRecordsWithoutHeaders();
        final Properties props = StreamsTestUtils.getStreamsConfig();
        props.put(StreamsConfig.ROCKSDB_CONFIG_SETTER_CLASS_CONFIG, MockRocksDbConfigSetter.class);
        props.put(InternalConfig.IQ_CONSISTENCY_OFFSET_VECTOR_ENABLED, true);
        dir = TestUtils.tempDirectory();
        context = new InternalMockProcessorContext<>(
                dir,
                Serdes.String(),
                Serdes.String(),
                new StreamsConfig(props)
        );
        rocksDBStore.init(context, rocksDBStore);
        context.restore(rocksDBStore.name(), entries);
        assertEquals(Position.emptyPosition(), rocksDBStore.getPosition());
    }

    @Test
    public void shouldMigrateExistingPositionFromFile() {
        final Position position = Position.fromMap(mkMap(mkEntry("topic", mkMap(mkEntry(0, 1L)))));
        final OffsetCheckpoint positionCheckpoint = new OffsetCheckpoint(new File(context.stateDir(), rocksDBStore.name + ".position"));
        StoreQueryUtils.checkpointPosition(positionCheckpoint, position);

        rocksDBStore.init(context, rocksDBStore);
        assertEquals(position, rocksDBStore.getPosition());
    }

    private List<ConsumerRecord<byte[], byte[]>> getChangelogRecords() {
        final List<ConsumerRecord<byte[], byte[]>> entries = new ArrayList<>();
        entries.add(createChangelogRecord("1".getBytes(UTF_8), "a".getBytes(UTF_8), "", 0, 1));
        entries.add(createChangelogRecord("2".getBytes(UTF_8), "b".getBytes(UTF_8), "", 0, 2));
        entries.add(createChangelogRecord("3".getBytes(UTF_8), "c".getBytes(UTF_8), "", 0, 3));
        return entries;
    }

    private List<ConsumerRecord<byte[], byte[]>> getChangelogRecordsMultipleTopics() {
        final List<ConsumerRecord<byte[], byte[]>> entries = new ArrayList<>();
        entries.add(createChangelogRecord("1".getBytes(UTF_8), "a".getBytes(UTF_8), "A", 0, 1));
        entries.add(createChangelogRecord("2".getBytes(UTF_8), "b".getBytes(UTF_8), "B", 0, 2));
        entries.add(createChangelogRecord("3".getBytes(UTF_8), "c".getBytes(UTF_8), "A", 0, 3));
        return entries;
    }

    private List<ConsumerRecord<byte[], byte[]>> getChangelogRecordsWithTombstones() {
        final List<ConsumerRecord<byte[], byte[]>> entries = new ArrayList<>();
        entries.add(createChangelogRecord("1".getBytes(UTF_8), "a".getBytes(UTF_8), "A", 0, 1));
        entries.add(createChangelogRecord("1".getBytes(UTF_8), null, "A", 0, 2));
        return entries;
    }

    private List<KeyValue<byte[], byte[]>> getChangelogRecordsWithoutHeaders() {
        final List<KeyValue<byte[], byte[]>> entries = new ArrayList<>();
        entries.add(new KeyValue<>("1".getBytes(UTF_8), "a".getBytes(UTF_8)));
        entries.add(new KeyValue<>("2".getBytes(UTF_8), "b".getBytes(UTF_8)));
        entries.add(new KeyValue<>("3".getBytes(UTF_8), "c".getBytes(UTF_8)));
        return entries;
    }

    private ConsumerRecord<byte[], byte[]> createChangelogRecord(
            final byte[] key, final byte[] value, final String topic, final int partition, final long offset) {
        final Headers headers = new RecordHeaders();
        Position position = Position.emptyPosition();
        position = position.withComponent(topic, partition, offset);
        headers.add(ChangelogRecordDeserializationHelper.CHANGELOG_VERSION_HEADER_RECORD_CONSISTENCY);
        headers.add(new RecordHeader(
                ChangelogRecordDeserializationHelper.CHANGELOG_POSITION_HEADER_KEY,
                PositionSerde.serialize(position).array()));
        return new ConsumerRecord<>("", 0, 0L,  RecordBatch.NO_TIMESTAMP, TimestampType.NO_TIMESTAMP_TYPE, -1, -1,
                key, value, headers, Optional.empty());
    }

    private void overwritePersistedStoreStatusToOpen() throws Exception {
        final DBOptions dbOptions = new DBOptions();
        final ColumnFamilyOptions columnFamilyOptions = new ColumnFamilyOptions();
        final Long openState = 1L;


        final String dbPath = new File(new File(context.stateDir(), "rocksdb"), DB_NAME).getAbsolutePath();
        final List<ColumnFamilyDescriptor> existingColumnFamilies = RocksDB.listColumnFamilies(new Options(), dbPath).stream()
                .map(b -> new ColumnFamilyDescriptor(b, columnFamilyOptions))
                .collect(Collectors.toList());
        final List<ColumnFamilyHandle> columnFamilies = new ArrayList<>(existingColumnFamilies.size());
        RocksDB db = null;
        ColumnFamilyHandle offsetsColumnFamily = null;
        try {
            db = RocksDB.open(
                    dbOptions,
                    new File(new File(context.stateDir(), "rocksdb"), DB_NAME).getAbsolutePath(),
                    existingColumnFamilies,
                    columnFamilies);
            final byte[] statusKey = stringSerializer.serialize(null, "status");

            offsetsColumnFamily = columnFamilies.get(columnFamilies.size() - 1);
            db.put(offsetsColumnFamily, statusKey, longSerializer.serialize(null, openState));
        } finally {
            if (db != null) {
                db.close();
            }
            for (final ColumnFamilyHandle columnFamily : columnFamilies) {
                columnFamily.close();
            }
            dbOptions.close();
            columnFamilyOptions.close();
        }
    }

    @Test
    public void readOnlyCommittedShouldHideStagedPutWhileUncommittedExposesIt() {
        rocksDBStore.close();
        final InternalMockProcessorContext<?, ?> eosContext = getTransactionalEOSProcessorContext(dir);
        rocksDBStore = getRocksDBStore();
        rocksDBStore.init(eosContext, rocksDBStore);

        final Bytes key = new Bytes(stringSerializer.serialize(null, "k"));
        rocksDBStore.put(key, stringSerializer.serialize(null, "committed"));
        rocksDBStore.commit(Map.of());

        rocksDBStore.put(key, stringSerializer.serialize(null, "staged"));

        final ReadOnlyKeyValueStore<Bytes, byte[]> uncommitted = rocksDBStore.readOnly(IsolationLevel.READ_UNCOMMITTED);
        final ReadOnlyKeyValueStore<Bytes, byte[]> committed = rocksDBStore.readOnly(IsolationLevel.READ_COMMITTED);

        assertEquals("staged", stringDeserializer.deserialize(null, uncommitted.get(key)));
        assertEquals("committed", stringDeserializer.deserialize(null, committed.get(key)));
    }

    @Test
    public void readOnlyCommittedShouldNotSeeStagedDelete() {
        rocksDBStore.close();
        final InternalMockProcessorContext<?, ?> eosContext = getTransactionalEOSProcessorContext(dir);
        rocksDBStore = getRocksDBStore();
        rocksDBStore.init(eosContext, rocksDBStore);

        final Bytes key = new Bytes(stringSerializer.serialize(null, "k"));
        rocksDBStore.put(key, stringSerializer.serialize(null, "v"));
        rocksDBStore.commit(Map.of());

        rocksDBStore.delete(key);

        assertNull(rocksDBStore.readOnly(IsolationLevel.READ_UNCOMMITTED).get(key));
        assertEquals("v", stringDeserializer.deserialize(null,
            rocksDBStore.readOnly(IsolationLevel.READ_COMMITTED).get(key)));
    }

    @Test
    public void shouldNotStageRestoredRecordsInTransactionBuffer() {
        rocksDBStore.close();
        final InternalMockProcessorContext<?, ?> eosContext = getTransactionalEOSProcessorContext(dir);
        rocksDBStore = getRocksDBStore();
        rocksDBStore.init(eosContext, rocksDBStore);

        // An empty buffer reports zero uncommitted bytes.
        final long emptyBufferBytes = rocksDBStore.approximateNumUncommittedBytes();

        final List<KeyValue<byte[], byte[]>> entries = new ArrayList<>();
        entries.add(new KeyValue<>("k1".getBytes(UTF_8), "v1".getBytes(UTF_8)));
        entries.add(new KeyValue<>("k2".getBytes(UTF_8), "v2".getBytes(UTF_8)));
        eosContext.restore(rocksDBStore.name(), entries);

        assertEquals(emptyBufferBytes, rocksDBStore.approximateNumUncommittedBytes());
        assertEquals("v1", stringDeserializer.deserialize(null, rocksDBStore.get(new Bytes("k1".getBytes(UTF_8)))));

        rocksDBStore.put(new Bytes("k3".getBytes(UTF_8)), "v3".getBytes(UTF_8));
        assertTrue(rocksDBStore.approximateNumUncommittedBytes() > emptyBufferBytes);
    }

    @Test
    public void readOnlyRangeAndAllShouldRespectIsolationLevel() {
        rocksDBStore.close();
        final InternalMockProcessorContext<?, ?> eosContext = getTransactionalEOSProcessorContext(dir);
        rocksDBStore = getRocksDBStore();
        rocksDBStore.init(eosContext, rocksDBStore);

        final Bytes k1 = new Bytes(stringSerializer.serialize(null, "k1"));
        final Bytes k2 = new Bytes(stringSerializer.serialize(null, "k2"));
        final Bytes k3 = new Bytes(stringSerializer.serialize(null, "k3"));
        rocksDBStore.put(k1, stringSerializer.serialize(null, "a"));
        rocksDBStore.put(k2, stringSerializer.serialize(null, "b"));
        rocksDBStore.commit(Map.of());

        rocksDBStore.put(k3, stringSerializer.serialize(null, "c"));
        rocksDBStore.put(k1, stringSerializer.serialize(null, "a2"));

        final ReadOnlyKeyValueStore<Bytes, byte[]> uncommitted = rocksDBStore.readOnly(IsolationLevel.READ_UNCOMMITTED);
        final ReadOnlyKeyValueStore<Bytes, byte[]> committed = rocksDBStore.readOnly(IsolationLevel.READ_COMMITTED);

        final List<KeyValue<String, String>> uncommittedAll;
        try (KeyValueIterator<Bytes, byte[]> it = uncommitted.all()) {
            uncommittedAll = getDeserializedList(it);
        }
        final List<KeyValue<String, String>> committedAll;
        try (KeyValueIterator<Bytes, byte[]> it = committed.all()) {
            committedAll = getDeserializedList(it);
        }
        assertEquals(List.of(KeyValue.pair("k1", "a2"), KeyValue.pair("k2", "b"), KeyValue.pair("k3", "c")), uncommittedAll);
        assertEquals(List.of(KeyValue.pair("k1", "a"), KeyValue.pair("k2", "b")), committedAll);

        final List<KeyValue<String, String>> uncommittedRange;
        try (KeyValueIterator<Bytes, byte[]> it = uncommitted.range(k1, k3)) {
            uncommittedRange = getDeserializedList(it);
        }
        final List<KeyValue<String, String>> committedRange;
        try (KeyValueIterator<Bytes, byte[]> it = committed.range(k1, k3)) {
            committedRange = getDeserializedList(it);
        }
        assertEquals(List.of(KeyValue.pair("k1", "a2"), KeyValue.pair("k2", "b"), KeyValue.pair("k3", "c")), uncommittedRange);
        assertEquals(List.of(KeyValue.pair("k1", "a"), KeyValue.pair("k2", "b")), committedRange);
    }

    @Test
    public void readOnlyReverseRangeAndReverseAllShouldRespectIsolationLevel() {
        rocksDBStore.close();
        final InternalMockProcessorContext<?, ?> eosContext = getTransactionalEOSProcessorContext(dir);
        rocksDBStore = getRocksDBStore();
        rocksDBStore.init(eosContext, rocksDBStore);

        final Bytes k1 = new Bytes(stringSerializer.serialize(null, "k1"));
        final Bytes k2 = new Bytes(stringSerializer.serialize(null, "k2"));
        final Bytes k3 = new Bytes(stringSerializer.serialize(null, "k3"));
        rocksDBStore.put(k1, stringSerializer.serialize(null, "a"));
        rocksDBStore.put(k2, stringSerializer.serialize(null, "b"));
        rocksDBStore.commit(Map.of());

        rocksDBStore.put(k3, stringSerializer.serialize(null, "c"));
        rocksDBStore.put(k1, stringSerializer.serialize(null, "a2"));

        final ReadOnlyKeyValueStore<Bytes, byte[]> uncommitted = rocksDBStore.readOnly(IsolationLevel.READ_UNCOMMITTED);
        final ReadOnlyKeyValueStore<Bytes, byte[]> committed = rocksDBStore.readOnly(IsolationLevel.READ_COMMITTED);

        final List<KeyValue<String, String>> uncommittedReverseAll;
        try (KeyValueIterator<Bytes, byte[]> it = uncommitted.reverseAll()) {
            uncommittedReverseAll = getDeserializedList(it);
        }
        final List<KeyValue<String, String>> committedReverseAll;
        try (KeyValueIterator<Bytes, byte[]> it = committed.reverseAll()) {
            committedReverseAll = getDeserializedList(it);
        }
        assertEquals(List.of(KeyValue.pair("k3", "c"), KeyValue.pair("k2", "b"), KeyValue.pair("k1", "a2")), uncommittedReverseAll);
        assertEquals(List.of(KeyValue.pair("k2", "b"), KeyValue.pair("k1", "a")), committedReverseAll);

        final List<KeyValue<String, String>> uncommittedReverseRange;
        try (KeyValueIterator<Bytes, byte[]> it = uncommitted.reverseRange(k1, k3)) {
            uncommittedReverseRange = getDeserializedList(it);
        }
        final List<KeyValue<String, String>> committedReverseRange;
        try (KeyValueIterator<Bytes, byte[]> it = committed.reverseRange(k1, k3)) {
            committedReverseRange = getDeserializedList(it);
        }
        assertEquals(List.of(KeyValue.pair("k3", "c"), KeyValue.pair("k2", "b"), KeyValue.pair("k1", "a2")), uncommittedReverseRange);
        assertEquals(List.of(KeyValue.pair("k2", "b"), KeyValue.pair("k1", "a")), committedReverseRange);
    }

    @Test
    public void readOnlyReverseRangeShouldReturnEmptyIteratorWhenFromIsGreaterThanTo() {
        rocksDBStore.init(context, rocksDBStore);
        final Bytes k1 = new Bytes(stringSerializer.serialize(null, "k1"));
        final Bytes k2 = new Bytes(stringSerializer.serialize(null, "k2"));
        rocksDBStore.put(k1, stringSerializer.serialize(null, "a"));
        rocksDBStore.put(k2, stringSerializer.serialize(null, "b"));

        try (KeyValueIterator<Bytes, byte[]> it =
                 rocksDBStore.readOnly(IsolationLevel.READ_UNCOMMITTED).reverseRange(k2, k1)) {
            assertFalse(it.hasNext());
        }
    }

    @Test
    public void readOnlyPrefixScanShouldRespectIsolationLevel() {
        rocksDBStore.close();
        final InternalMockProcessorContext<?, ?> eosContext = getTransactionalEOSProcessorContext(dir);
        rocksDBStore = getRocksDBStore();
        rocksDBStore.init(eosContext, rocksDBStore);

        rocksDBStore.put(new Bytes(stringSerializer.serialize(null, "p-1")), stringSerializer.serialize(null, "a"));
        rocksDBStore.commit(Map.of());
        rocksDBStore.put(new Bytes(stringSerializer.serialize(null, "p-2")), stringSerializer.serialize(null, "b"));
        rocksDBStore.put(new Bytes(stringSerializer.serialize(null, "q-1")), stringSerializer.serialize(null, "z"));

        final List<KeyValue<String, String>> uncommittedPrefix;
        try (KeyValueIterator<Bytes, byte[]> it = rocksDBStore.readOnly(IsolationLevel.READ_UNCOMMITTED)
                .prefixScan("p-", stringSerializer)) {
            uncommittedPrefix = getDeserializedList(it);
        }
        final List<KeyValue<String, String>> committedPrefix;
        try (KeyValueIterator<Bytes, byte[]> it = rocksDBStore.readOnly(IsolationLevel.READ_COMMITTED)
                .prefixScan("p-", stringSerializer)) {
            committedPrefix = getDeserializedList(it);
        }
        assertEquals(List.of(KeyValue.pair("p-1", "a"), KeyValue.pair("p-2", "b")), uncommittedPrefix);
        assertEquals(List.of(KeyValue.pair("p-1", "a")), committedPrefix);
    }

    @Test
    public void readOnlyOnNonTransactionalStoreShouldBehaveIdenticallyAcrossLevels() {
        rocksDBStore.init(context, rocksDBStore);
        final Bytes key = new Bytes(stringSerializer.serialize(null, "k"));
        rocksDBStore.put(key, stringSerializer.serialize(null, "v"));

        assertEquals("v", stringDeserializer.deserialize(null,
            rocksDBStore.readOnly(IsolationLevel.READ_UNCOMMITTED).get(key)));
        assertEquals("v", stringDeserializer.deserialize(null,
            rocksDBStore.readOnly(IsolationLevel.READ_COMMITTED).get(key)));
    }

    @Test
    public void committedPositionShouldExcludeStagedWritesUntilCommit() {
        rocksDBStore.close();
        final InternalMockProcessorContext<?, ?> eosContext = getTransactionalEOSProcessorContext(dir);
        rocksDBStore = getRocksDBStore();
        rocksDBStore.init(eosContext, rocksDBStore);

        eosContext.setRecordContext(new ProcessorRecordContext(0, 1L, 0, "input", new RecordHeaders()));
        rocksDBStore.put(new Bytes(stringSerializer.serialize(null, "k1")), stringSerializer.serialize(null, "v1"));
        rocksDBStore.commit(Map.of());

        eosContext.setRecordContext(new ProcessorRecordContext(0, 5L, 0, "input", new RecordHeaders()));
        rocksDBStore.put(new Bytes(stringSerializer.serialize(null, "k2")), stringSerializer.serialize(null, "v2"));

        assertEquals(Map.of(0, 1L), rocksDBStore.position.getPartitionPositions("input"));
        assertEquals(Map.of(0, 5L), rocksDBStore.dbAccessor.uncommittedPositionDeltas().getPartitionPositions("input"));
        assertEquals(Map.of(0, 5L), rocksDBStore.getPosition().getPartitionPositions("input"));
    }

    @Test
    public void commitShouldMergePendingIntoCommittedPosition() {
        rocksDBStore.close();
        final InternalMockProcessorContext<?, ?> eosContext = getTransactionalEOSProcessorContext(dir);
        rocksDBStore = getRocksDBStore();
        rocksDBStore.init(eosContext, rocksDBStore);

        eosContext.setRecordContext(new ProcessorRecordContext(0, 1L, 0, "input", new RecordHeaders()));
        rocksDBStore.put(new Bytes(stringSerializer.serialize(null, "k1")), stringSerializer.serialize(null, "v1"));
        rocksDBStore.commit(Map.of());

        eosContext.setRecordContext(new ProcessorRecordContext(0, 9L, 0, "input", new RecordHeaders()));
        rocksDBStore.put(new Bytes(stringSerializer.serialize(null, "k2")), stringSerializer.serialize(null, "v2"));
        rocksDBStore.commit(Map.of());

        assertEquals(Map.of(0, 9L), rocksDBStore.position.getPartitionPositions("input"));
        assertTrue(rocksDBStore.dbAccessor.uncommittedPositionDeltas().getTopics().isEmpty());
    }

    @Test
    public void nonTransactionalStoreShouldUpdateCommittedPositionDirectly() {
        rocksDBStore.init(context, rocksDBStore);

        context.setRecordContext(new ProcessorRecordContext(0, 7L, 0, "input", new RecordHeaders()));
        rocksDBStore.put(new Bytes(stringSerializer.serialize(null, "k")), stringSerializer.serialize(null, "v"));

        assertEquals(Map.of(0, 7L), rocksDBStore.position.getPartitionPositions("input"));
        assertTrue(rocksDBStore.dbAccessor.uncommittedPositionDeltas().getTopics().isEmpty());
    }

    @Test
    public void rollbackShouldDiscardPendingPositionDeltas() {
        rocksDBStore.close();
        final InternalMockProcessorContext<?, ?> eosContext = getTransactionalEOSProcessorContext(dir);
        rocksDBStore = getRocksDBStore();
        rocksDBStore.init(eosContext, rocksDBStore);

        eosContext.setRecordContext(new ProcessorRecordContext(0, 1L, 0, "input", new RecordHeaders()));
        rocksDBStore.put(new Bytes(stringSerializer.serialize(null, "k1")), stringSerializer.serialize(null, "v1"));
        rocksDBStore.commit(Map.of());

        eosContext.setRecordContext(new ProcessorRecordContext(0, 5L, 0, "input", new RecordHeaders()));
        rocksDBStore.put(new Bytes(stringSerializer.serialize(null, "k2")), stringSerializer.serialize(null, "v2"));

        // sanity: the staged write advanced the pending position past the committed one
        assertEquals(Map.of(0, 5L), rocksDBStore.dbAccessor.uncommittedPositionDeltas().getPartitionPositions("input"));

        rocksDBStore.dbAccessor.rollbackStagedWrites();

        // committed position is untouched; the pending delta is discarded
        assertEquals(Map.of(0, 1L), rocksDBStore.position.getPartitionPositions("input"));
        assertTrue(rocksDBStore.dbAccessor.uncommittedPositionDeltas().getTopics().isEmpty());
        assertEquals(Map.of(0, 1L), rocksDBStore.getPosition().getPartitionPositions("input"));
    }

    @Test
    public void rollbackShouldDiscardStagedWritesAndPendingPositionWithoutPriorCommit() {
        rocksDBStore.close();
        final InternalMockProcessorContext<?, ?> eosContext = getTransactionalEOSProcessorContext(dir);
        rocksDBStore = getRocksDBStore();
        rocksDBStore.init(eosContext, rocksDBStore);

        final Bytes key = new Bytes(stringSerializer.serialize(null, "k"));
        eosContext.setRecordContext(new ProcessorRecordContext(0, 3L, 0, "input", new RecordHeaders()));
        rocksDBStore.put(key, stringSerializer.serialize(null, "v"));

        // sanity: nothing committed yet; the write is only staged
        assertEquals(Map.of(0, 3L), rocksDBStore.dbAccessor.uncommittedPositionDeltas().getPartitionPositions("input"));

        rocksDBStore.dbAccessor.rollbackStagedWrites();

        // the staged write and its pending position delta are both gone
        assertNull(rocksDBStore.get(key));
        assertTrue(rocksDBStore.position.getTopics().isEmpty());
        assertTrue(rocksDBStore.dbAccessor.uncommittedPositionDeltas().getTopics().isEmpty());
        assertTrue(rocksDBStore.getPosition().getTopics().isEmpty());
    }

    @Test
    public void offsetColumnFamilyWritesShouldNotLeakIntoDataIteration() {
        // Regression test for the transactional-store outer-join bug - KAFKA-20749
        rocksDBStore.close();
        final InternalMockProcessorContext<?, ?> eosContext = getTransactionalEOSProcessorContext(dir);
        rocksDBStore = getRocksDBStore();
        rocksDBStore.init(eosContext, rocksDBStore);

        eosContext.setRecordContext(new ProcessorRecordContext(0, 1L, 0, "input", new RecordHeaders()));
        rocksDBStore.put(new Bytes(stringSerializer.serialize(null, "k1")), stringSerializer.serialize(null, "v1"));

        // Persist the Position into the offsets column family; this stays staged in the buffer (not committed).
        rocksDBStore.writePosition();

        // Data-CF scans must surface only the data key, never the offsets-CF "position" entry.
        try (KeyValueIterator<Bytes, byte[]> it = rocksDBStore.all()) {
            assertEquals(List.of("k1"), keysOf(it));
        }
        try (KeyValueIterator<Bytes, byte[]> it = rocksDBStore.range(null, null)) {
            assertEquals(List.of("k1"), keysOf(it));
        }
        try (KeyValueIterator<Bytes, byte[]> it = rocksDBStore.prefixScan("k", stringSerializer)) {
            assertEquals(List.of("k1"), keysOf(it));
        }
    }

    @Test
    public void putAllShouldStageWritesUntilCommitWhenTransactional() {
        rocksDBStore.close();
        final InternalMockProcessorContext<?, ?> eosContext = getTransactionalEOSProcessorContext(dir);
        rocksDBStore = getRocksDBStore();
        rocksDBStore.init(eosContext, rocksDBStore);

        // An empty buffer reports zero uncommitted bytes.
        final long emptyBufferBytes = rocksDBStore.approximateNumUncommittedBytes();

        final Bytes k1 = new Bytes(stringSerializer.serialize(null, "k1"));
        final Bytes k2 = new Bytes(stringSerializer.serialize(null, "k2"));
        rocksDBStore.putAll(List.of(
            KeyValue.pair(k1, stringSerializer.serialize(null, "v1")),
            KeyValue.pair(k2, stringSerializer.serialize(null, "v2"))));

        final ReadOnlyKeyValueStore<Bytes, byte[]> uncommitted = rocksDBStore.readOnly(IsolationLevel.READ_UNCOMMITTED);
        final ReadOnlyKeyValueStore<Bytes, byte[]> committed = rocksDBStore.readOnly(IsolationLevel.READ_COMMITTED);

        // the batch is staged rather than written: it counts towards the uncommitted byte total ...
        assertTrue(rocksDBStore.approximateNumUncommittedBytes() > emptyBufferBytes);
        // ... is visible to the owner and at READ_UNCOMMITTED ...
        assertEquals("v1", stringDeserializer.deserialize(null, rocksDBStore.get(k1)));
        assertEquals("v2", stringDeserializer.deserialize(null, uncommitted.get(k2)));
        // ... and stays hidden at READ_COMMITTED until the store commits.
        assertNull(committed.get(k1));
        assertNull(committed.get(k2));

        rocksDBStore.commit(Map.of());

        assertEquals("v1", stringDeserializer.deserialize(null, committed.get(k1)));
        assertEquals("v2", stringDeserializer.deserialize(null, committed.get(k2)));
    }

    @Test
    public void putAllShouldBeDiscardedOnRollbackWhenTransactional() {
        rocksDBStore.close();
        final InternalMockProcessorContext<?, ?> eosContext = getTransactionalEOSProcessorContext(dir);
        rocksDBStore = getRocksDBStore();
        rocksDBStore.init(eosContext, rocksDBStore);

        final Bytes k1 = new Bytes(stringSerializer.serialize(null, "k1"));
        final Bytes k2 = new Bytes(stringSerializer.serialize(null, "k2"));
        rocksDBStore.put(k1, stringSerializer.serialize(null, "committed"));
        rocksDBStore.commit(Map.of());

        rocksDBStore.putAll(List.of(
            KeyValue.pair(k1, stringSerializer.serialize(null, "k1-new-staged")),
            KeyValue.pair(k2, stringSerializer.serialize(null, "k2-staged"))));

        final ReadOnlyKeyValueStore<Bytes, byte[]> readUncommittedView =
            rocksDBStore.readOnly(IsolationLevel.READ_UNCOMMITTED);
        assertEquals("k1-new-staged", stringDeserializer.deserialize(null, readUncommittedView.get(k1)));
        assertEquals("k2-staged", stringDeserializer.deserialize(null, readUncommittedView.get(k2)));

        rocksDBStore.dbAccessor.rollbackStagedWrites();

        assertEquals("committed", stringDeserializer.deserialize(null, rocksDBStore.get(k1)));
        assertNull(rocksDBStore.get(k2));
    }

    @Test
    public void putAllShouldStageTombstonesWhenTransactional() {
        rocksDBStore.close();
        final InternalMockProcessorContext<?, ?> eosContext = getTransactionalEOSProcessorContext(dir);
        rocksDBStore = getRocksDBStore();
        rocksDBStore.init(eosContext, rocksDBStore);

        final Bytes k1 = new Bytes(stringSerializer.serialize(null, "k1"));
        final Bytes k2 = new Bytes(stringSerializer.serialize(null, "k2"));
        rocksDBStore.put(k1, stringSerializer.serialize(null, "v1"));
        rocksDBStore.put(k2, stringSerializer.serialize(null, "v2"));
        rocksDBStore.commit(Map.of());

        // a null value in the batch is a delete, and must be staged like any other write
        rocksDBStore.putAll(Arrays.asList(
            KeyValue.pair(k1, null),
            KeyValue.pair(k2, stringSerializer.serialize(null, "v2-updated"))));

        final ReadOnlyKeyValueStore<Bytes, byte[]> committed = rocksDBStore.readOnly(IsolationLevel.READ_COMMITTED);
        final ReadOnlyKeyValueStore<Bytes, byte[]> uncommitted = rocksDBStore.readOnly(IsolationLevel.READ_UNCOMMITTED);
        assertNull(uncommitted.get(k1));
        assertEquals("v1", stringDeserializer.deserialize(null, committed.get(k1)));
        assertEquals("v2-updated", stringDeserializer.deserialize(null, uncommitted.get(k2)));
        assertEquals("v2", stringDeserializer.deserialize(null, committed.get(k2)));

        rocksDBStore.commit(Map.of());

        assertNull(committed.get(k1));
        assertEquals("v2-updated", stringDeserializer.deserialize(null, committed.get(k2)));
    }

    @Test
    public void putAllShouldRejectNullKeyWithoutStagingAnyEntryWhenTransactional() {
        rocksDBStore.close();
        final InternalMockProcessorContext<?, ?> eosContext = getTransactionalEOSProcessorContext(dir);
        rocksDBStore = getRocksDBStore();
        rocksDBStore.init(eosContext, rocksDBStore);

        final long emptyBufferBytes = rocksDBStore.approximateNumUncommittedBytes();
        final Bytes k1 = new Bytes(stringSerializer.serialize(null, "k1"));

        assertThrows(NullPointerException.class, () -> rocksDBStore.putAll(Arrays.asList(
            KeyValue.pair(k1, stringSerializer.serialize(null, "v1")),
            KeyValue.pair(null, stringSerializer.serialize(null, "v2")))));

        // the batch is rejected whole: the valid entry ahead of the null key was never staged
        assertEquals(emptyBufferBytes, rocksDBStore.approximateNumUncommittedBytes());
        assertNull(rocksDBStore.get(k1));
    }

    @Test
    public void putAllShouldThrowOnClosedStore() {
        rocksDBStore.init(context, rocksDBStore);
        rocksDBStore.close();

        assertThrows(InvalidStateStoreException.class, () -> rocksDBStore.putAll(List.of(
            KeyValue.pair(new Bytes(stringSerializer.serialize(null, "k1")),
                stringSerializer.serialize(null, "v1")))));
    }

    @Test
    public void shouldNotDeadlockOnConcurrentPutAndQuery() throws Exception {
        // KAFKA-19629: put() takes the store monitor and then the position lock, so IQ queries
        // must take the two locks in the same order.
        rocksDBStore.init(context, rocksDBStore);

        final int iterations = 5000;
        final AtomicReference<Throwable> failure = new AtomicReference<>();

        final Thread writer = new Thread(() -> {
            try {
                for (int i = 0; i < iterations; i++) {
                    rocksDBStore.put(
                        new Bytes(stringSerializer.serialize(null, "key" + (i % 100))),
                        stringSerializer.serialize(null, "value" + i));
                }
            } catch (final Throwable t) {
                failure.set(t);
            }
        }, "writer");

        final Thread reader = new Thread(() -> {
            try {
                for (int i = 0; i < iterations; i++) {
                    final QueryResult<KeyValueIterator<Bytes, byte[]>> result = rocksDBStore.query(
                        RangeQuery.withNoBounds(),
                        PositionBound.unbounded(),
                        new QueryConfig(false));
                    result.getResult().close();
                }
            } catch (final Throwable t) {
                failure.set(t);
            }
        }, "iq-reader");

        writer.setDaemon(true);
        reader.setDaemon(true);
        writer.start();
        reader.start();
        final long deadlineMs = System.currentTimeMillis() + TimeUnit.SECONDS.toMillis(60);
        writer.join(Math.max(1, deadlineMs - System.currentTimeMillis()));
        reader.join(Math.max(1, deadlineMs - System.currentTimeMillis()));

        if (failure.get() != null) {
            throw new AssertionError(failure.get());
        }
        final boolean deadlocked = writer.isAlive() || reader.isAlive();
        if (deadlocked) {
            // leak the deadlocked store: tearDown's synchronized close() would block forever
            rocksDBStore = getRocksDBStore();
        }
        assertFalse(deadlocked, "deadlock between concurrent put and IQ query");
    }

    private List<String> keysOf(final KeyValueIterator<Bytes, byte[]> it) {
        final List<String> keys = new ArrayList<>();
        while (it.hasNext()) {
            keys.add(stringDeserializer.deserialize(null, it.next().key.get()));
        }
        return keys;
    }

    public static class TestingBloomFilterRocksDBConfigSetter implements RocksDBConfigSetter {

        static boolean bloomFiltersSet;
        static Filter filter;
        static Cache cache;

        @Override
        public void setConfig(final String storeName, final Options options, final Map<String, Object> configs) {
            final BlockBasedTableConfig tableConfig = (BlockBasedTableConfig) options.tableFormatConfig();
            cache = new LRUCache(50 * 1024 * 1024L);
            tableConfig.setBlockCache(cache);
            tableConfig.setBlockSize(4096L);
            if (enableBloomFilters) {
                filter = new BloomFilter();
                tableConfig.setFilterPolicy(filter);
                options.setOptimizeFiltersForHits(true);
                bloomFiltersSet = true;
            } else {
                options.setOptimizeFiltersForHits(false);
                bloomFiltersSet = false;
            }

            options.setTableFormatConfig(tableConfig);
        }

        @Override
        public void close(final String storeName, final Options options) {
            if (filter != null) {
                filter.close();
            }
            cache.close();
        }
    }

    private List<KeyValue<byte[], byte[]>> getKeyValueEntries() {
        final List<KeyValue<byte[], byte[]>> entries = new ArrayList<>();
        entries.add(new KeyValue<>("1".getBytes(UTF_8), "a".getBytes(UTF_8)));
        entries.add(new KeyValue<>("2".getBytes(UTF_8), "b".getBytes(UTF_8)));
        entries.add(new KeyValue<>("3".getBytes(UTF_8), "c".getBytes(UTF_8)));
        return entries;
    }

    private List<KeyValue<String, String>> getDeserializedList(final KeyValueIterator<Bytes, byte[]> iter) {
        final List<KeyValue<Bytes, byte[]>> bytes = Utils.toList(iter);
        return bytes.stream().map(kv -> new KeyValue<>(kv.key.toString(), stringDeserializer.deserialize(null, kv.value))).collect(Collectors.toList());
    }

    private Statistics getStatistics(final RocksDBStore rocksDBStore) throws Exception {
        final Field statisticsField = rocksDBStore.getClass().getDeclaredField("statistics");
        statisticsField.setAccessible(true);
        final Statistics statistics = (Statistics) statisticsField.get(rocksDBStore);
        statisticsField.setAccessible(false);
        return statistics;
    }

    @Test
    public void shouldRegisterStoreBeforeMarkingItOpen() {
        assertFalse(StateStoreInitTestUtils.isOpenWhenRegistered(rocksDBStore, context));
        assertTrue(rocksDBStore.isOpen());
    }

    @Test
    public void shouldReleaseDatabaseOnCloseIfRegistrationFails() {
        final StateStoreContext failingContext = spy(context);
        doThrow(new IllegalStateException("registration failed"))
            .when(failingContext).register(any(), any(), any());

        assertThrows(IllegalStateException.class, () -> rocksDBStore.init(failingContext, rocksDBStore));
        assertFalse(rocksDBStore.isOpen());
        rocksDBStore.close();

        // opening the same database again only works if close() released the first instance
        final RocksDBStore reopenedStore = getRocksDBStore();
        try {
            reopenedStore.init(context, reopenedStore);
            assertTrue(reopenedStore.isOpen());
        } finally {
            reopenedStore.close();
        }
    }
}
