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

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.internals.AutoOffsetResetStrategy;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.utils.LogCaptureAppender;
import org.apache.kafka.common.utils.MockTime;
import org.apache.kafka.common.utils.internals.LogContext;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.errors.LogAndContinueExceptionHandler;
import org.apache.kafka.streams.errors.ProcessorStateException;
import org.apache.kafka.streams.errors.StreamsException;
import org.apache.kafka.streams.internals.UpgradeFromValues;
import org.apache.kafka.streams.processor.StateRestoreCallback;
import org.apache.kafka.streams.processor.StateStore;
import org.apache.kafka.streams.processor.api.Processor;
import org.apache.kafka.streams.processor.api.ProcessorSupplier;
import org.apache.kafka.streams.state.TimestampedBytesStore;
import org.apache.kafka.streams.state.internals.LegacyCheckpointingStateStore;
import org.apache.kafka.streams.state.internals.OffsetCheckpoint;
import org.apache.kafka.test.InternalMockProcessorContext;
import org.apache.kafka.test.MockStateRestoreListener;
import org.apache.kafka.test.NoOpReadOnlyStore;
import org.apache.kafka.test.TestUtils;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.file.Files;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static java.util.Arrays.asList;
import static org.apache.kafka.common.utils.Utils.mkEntry;
import static org.apache.kafka.common.utils.Utils.mkMap;
import static org.apache.kafka.test.MockStateRestoreListener.RESTORE_BATCH;
import static org.apache.kafka.test.MockStateRestoreListener.RESTORE_END;
import static org.apache.kafka.test.MockStateRestoreListener.RESTORE_START;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class GlobalStateManagerImplTest {


    private final MockTime time = new MockTime();
    private final TheStateRestoreCallback stateRestoreCallback = new TheStateRestoreCallback();
    private final MockStateRestoreListener stateRestoreListener = new MockStateRestoreListener();
    private final String storeName1 = "t1-store";
    private final String storeName2 = "t2-store";
    private final String storeName3 = "t3-store";
    private final String storeName4 = "t4-store";
    private final String storeName5 = "t5-store";
    private static final byte[] KEY = "key".getBytes();
    private final TopicPartition t1 = new TopicPartition("t1", 1);
    private final TopicPartition t2 = new TopicPartition("t2", 1);
    private final TopicPartition t3 = new TopicPartition("t3", 1);
    private final TopicPartition t4 = new TopicPartition("t4", 1);
    private final TopicPartition t5 = new TopicPartition("t5", 1);
    private GlobalStateManagerImpl stateManager;
    private StateDirectory stateDirectory;
    private StreamsConfig streamsConfig;
    private NoOpReadOnlyStore<Object, Object> store1, store2, store3, store4, store5;
    private MockConsumer<byte[], byte[]> consumer;
    private File checkpointFile;
    private ProcessorTopology topology;
    private InternalMockProcessorContext processorContext;
    private Optional<InternalTopologyBuilder.ReprocessFactory<?, ?, ?, ?>> optionalMockReprocessFactory;

    static ProcessorTopology withGlobalStores(final List<StateStore> stateStores,
                                              final Map<String, String> storeToChangelogTopic,
                                              final Map<String, Optional<InternalTopologyBuilder.ReprocessFactory<?, ?, ?, ?>>> reprocessFactoryMap) {
        return new ProcessorTopology(Collections.emptyList(),
                                     Collections.emptyMap(),
                                     Collections.emptyMap(),
                                     Collections.emptyList(),
                                     stateStores,
                                     storeToChangelogTopic,
                                     Collections.emptySet(),
                                     reprocessFactoryMap);
    }

    @SuppressWarnings("unchecked")
    @BeforeEach
    public void before() {
        final Map<String, String> storeToTopic = new HashMap<>();

        storeToTopic.put(storeName1, t1.topic());
        storeToTopic.put(storeName2, t2.topic());
        storeToTopic.put(storeName3, t3.topic());
        storeToTopic.put(storeName4, t4.topic());
        storeToTopic.put(storeName5, t5.topic());

        store1 = new NoOpReadOnlyStore<>(storeName1, true, stateRestoreCallback);
        store2 = new ConverterStore<>(storeName2, true, stateRestoreCallback);
        store3 = new NoOpReadOnlyStore<>(storeName3);
        store4 = new NoOpReadOnlyStore<>(storeName4);
        store5 = new NoOpReadOnlyStore<>(storeName5);

        optionalMockReprocessFactory = mock(Optional.class);
        when(optionalMockReprocessFactory.isPresent()).thenReturn(false);
        topology = withGlobalStores(asList(store1, store2, store3, store4, store5), storeToTopic,
            mkMap(
                mkEntry(storeName1, Optional.empty()),
                mkEntry(storeName2, Optional.empty()),
                mkEntry(storeName3, Optional.empty()),
                mkEntry(storeName4, Optional.empty()),
                mkEntry(storeName5, optionalMockReprocessFactory)
            )
        );
        streamsConfig = new StreamsConfig(new Properties() {
            {
                put(StreamsConfig.APPLICATION_ID_CONFIG, "appId");
                put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:1234");
                put(StreamsConfig.STATE_DIR_CONFIG, TestUtils.tempDirectory().getPath());
            }
        });
        stateDirectory = new StateDirectory(streamsConfig, time, true);
        consumer = new MockConsumer<>(AutoOffsetResetStrategy.NONE.name());
        stateManager = new GlobalStateManagerImpl(
            new LogContext("test"),
            time,
            topology,
            consumer,
            stateDirectory,
            stateRestoreListener,
            streamsConfig,
            () -> false
        );
        processorContext = new InternalMockProcessorContext(stateDirectory.globalStateDir(), streamsConfig);
        stateManager.setGlobalProcessorContext(processorContext);
        checkpointFile = new File(stateManager.baseDir(), StateManagerUtil.CHECKPOINT_FILE_NAME);
    }

    @Test
    public void shouldReadCheckpointOffsets() throws IOException {
        writeCheckpoint();

        initializeConsumer(0, 0, t1, t2, t3, t4, t5);
        processorContext.setStateManger(stateManager);
        stateManager.initialize();
        final Map<TopicPartition, Long> offsets = stateManager.changelogOffsets();
        assertEquals(mkMap(
                mkEntry(t1, 1L),
                mkEntry(t2, 0L),
                mkEntry(t3, 0L),
                mkEntry(t4, 0L),
                mkEntry(t5, 0L)
        ), offsets);
    }

    @Test
    public void shouldLogWarningMessageWhenIOExceptionInCheckPoint() throws IOException {
        final Map<TopicPartition, Long> offsets = Collections.singletonMap(t1, 25_000L);
        initializeConsumer(0, 0, t1, t2, t3, t4, t5);
        processorContext.setStateManger(stateManager);
        stateManager.setGlobalProcessorContext(processorContext);
        stateManager.initialize();
        stateManager.updateChangelogOffsets(offsets);

        final File storeCheckpointFile = new File(stateDirectory.globalStateDir(), StateManagerUtil.CHECKPOINT_FILE_NAME + "_" + storeName1);

        // set readonly to the CHECKPOINT_FILE_NAME.tmp file because we will write data to the .tmp file first
        // and then swap to CHECKPOINT_FILE_NAME by replacing it
        final File file = new File(stateDirectory.globalStateDir(), StateManagerUtil.CHECKPOINT_FILE_NAME + "_" + storeName1 + ".tmp");
        Files.createFile(file.toPath());
        file.setWritable(false);

        try (final LogCaptureAppender appender = LogCaptureAppender.createAndRegister(LegacyCheckpointingStateStore.class)) {
            stateManager.commit();
            assertTrue(appender.getMessages().stream().anyMatch(message -> message.contains(
                "Failed to write offset checkpoint file to [" + storeCheckpointFile.getPath() + "]. " +
                "This may occur if OS cleaned the state.dir in case when it located in ${java.io.tmpdir} directory. " +
                "This may also occur due to running multiple instances on the same machine using the same state dir. " +
                "Changing the location of state.dir may resolve the problem.")));
        }
    }

    @Test
    public void shouldThrowStreamsExceptionIfFailedToReadCheckpointedOffsets() throws IOException {
        initializeConsumer(0, 0, t1, t2, t3, t4, t5);
        writeCorruptCheckpoint();
        assertThrows(StreamsException.class, stateManager::initialize);
    }

    @Test
    public void shouldInitializeStateStores() {
        initializeConsumer(0, 0, t1, t2, t3, t4, t5);
        stateManager.initialize();
        assertTrue(store1.initialized);
        assertTrue(store2.initialized);
    }

    @Test
    public void shouldReturnInitializedStoreNames() {
        initializeConsumer(0, 0, t1, t2, t3, t4, t5);
        final Optional<Set<String>> storeNames = stateManager.initialize();
        assertEquals(Optional.of(Set.of(storeName1, storeName2, storeName3, storeName4, storeName5)), storeNames);
    }

    @Test
    public void shouldThrowIllegalArgumentIfTryingToRegisterStoreThatIsNotGlobal() {
        initializeConsumer(0, 0, t1, t2, t3, t4, t5);
        stateManager.initialize();

        assertThrows(IllegalArgumentException.class,
            () -> stateManager.registerStore(new NoOpReadOnlyStore<>("not-in-topology"), stateRestoreCallback, null),
            "should have raised an illegal argument exception as store is not in the topology");
    }

    @Test
    public void shouldThrowIllegalArgumentExceptionIfAttemptingToRegisterStoreTwice() {
        initializeConsumer(0, 0, t1, t2, t3, t4, t5);
        stateManager.initialize();
        initializeConsumer(2, 0, t1);
        stateManager.registerStore(store1, stateRestoreCallback, null);
        assertThrows(IllegalArgumentException.class, () -> stateManager.registerStore(store1, stateRestoreCallback, null),
            "should have raised an illegal argument exception as store has already been registered");
    }

    @Test
    public void shouldThrowStreamsExceptionIfNoPartitionsFoundForStore() {
        assertThrows(StreamsException.class, () -> {
            stateManager.initialize();
            stateManager.registerStore(store1, stateRestoreCallback, null);
        }, "Should have raised a StreamsException as there are no partition for the store");
    }

    @Test
    public void shouldNotConvertValuesIfStoreDoesNotImplementTimestampedBytesStore() {
        initializeConsumer(0, 0, t2, t3, t4, t5);
        initializeConsumer(1, 0, t1);
        processorContext.setStateManger(stateManager);

        stateManager.initialize();

        final KeyValue<byte[], byte[]> restoredRecord = stateRestoreCallback.restored.get(0);
        assertEquals(3, restoredRecord.key.length);
        assertEquals(5, restoredRecord.value.length);
    }

    @Test
    public void shouldNotConvertValuesIfInnerStoreDoesNotImplementTimestampedBytesStore() {
        initializeConsumer(0, 0, t2, t3, t4, t5);
        initializeConsumer(1, 0, t1);
        processorContext.setStateManger(stateManager);

        stateManager.initialize();

        final KeyValue<byte[], byte[]> restoredRecord = stateRestoreCallback.restored.get(0);
        assertEquals(3, restoredRecord.key.length);
        assertEquals(5, restoredRecord.value.length);
    }

    @Test
    public void shouldConvertValuesIfStoreImplementsTimestampedBytesStore() {
        initializeConsumer(0, 0, t1, t3, t4, t5);
        initializeConsumer(1, 0, t2);
        processorContext.setStateManger(stateManager);

        stateManager.initialize();

        final KeyValue<byte[], byte[]> restoredRecord = stateRestoreCallback.restored.get(0);
        assertEquals(3, restoredRecord.key.length);
        assertEquals(13, restoredRecord.value.length);
    }

    @Test
    public void shouldConvertValuesIfInnerStoreImplementsTimestampedBytesStore() {
        initializeConsumer(0, 0, t1, t3, t4, t5);
        initializeConsumer(1, 0, t2);
        processorContext.setStateManger(stateManager);

        stateManager.initialize();

        final KeyValue<byte[], byte[]> restoredRecord = stateRestoreCallback.restored.get(0);
        assertEquals(3, restoredRecord.key.length);
        assertEquals(13, restoredRecord.value.length);
    }

    @Test
    public void shouldRestoreRecordsUpToHighwatermark() {
        initializeConsumer(0, 0, t2, t3, t4, t5);
        initializeConsumer(2, 0, t1);
        processorContext.setStateManger(stateManager);

        stateManager.initialize();

        assertEquals(2, stateRestoreCallback.restored.size());
    }

    @Test
    public void shouldListenForRestoreEvents() {
        initializeConsumer(0, 0, t2, t3, t4, t5);
        initializeConsumer(6, 1, t1);
        processorContext.setStateManger(stateManager);
        consumer.setMaxPollRecords(2L);

        stateManager.initialize();

        assertEquals(2L, stateRestoreListener.numBatchRestored);
        assertEquals(List.of(2L, 4L, 6L), stateRestoreListener.lastBatchOffsets);
        assertEquals(1L, stateRestoreListener.restoreStartOffset);
        assertEquals(7L, stateRestoreListener.restoreEndOffset);
        assertEquals(6L, stateRestoreListener.totalNumRestored);


        assertEquals(store1.name(), stateRestoreListener.storeNameCalledStates.get(RESTORE_START));
        assertEquals(store1.name(), stateRestoreListener.storeNameCalledStates.get(RESTORE_BATCH));
        assertEquals(store1.name(), stateRestoreListener.storeNameCalledStates.get(RESTORE_END));
    }

    @Test
    public void shouldPassLastRestoredRecordOffsetAsLastBatchOffset() {
        initializeConsumer(0, 0, t2, t3, t4, t5);
        // offset 3 is missing (e.g. a transaction marker) and offset 5 has a null key, so it is polled
        // but not restored: after the second batch the consumer position (6) is two past the last
        // restored record (4)
        initializeConsumerWithRecords(t1, 1L, 6L,
            record(t1, 1L, KEY),
            record(t1, 2L, KEY),
            record(t1, 4L, KEY),
            record(t1, 5L, null));
        processorContext.setStateManger(stateManager);
        consumer.setMaxPollRecords(2L);

        stateManager.initialize();

        assertEquals(List.of(2L, 4L), stateRestoreListener.lastBatchOffsets);
        assertEquals(3L, stateRestoreListener.totalNumRestored);
    }

    @Test
    public void shouldNotCallOnBatchRestoredForEmptyPoll() {
        initializeConsumer(0, 0, t2, t3, t4, t5);
        initializeConsumerWithRecords(t1, 1L, 3L);
        // the first poll returns nothing; the records only become available for the second poll
        consumer.scheduleNopPollTask();
        consumer.schedulePollTask(() -> {
            consumer.addRecord(record(t1, 1L, KEY));
            consumer.addRecord(record(t1, 2L, KEY));
        });
        processorContext.setStateManger(stateManager);

        stateManager.initialize();

        assertEquals(List.of(2L), stateRestoreListener.lastBatchOffsets);
        assertEquals(2L, stateRestoreListener.numBatchRestored);
        assertEquals(2L, stateRestoreListener.totalNumRestored);
    }

    @Test
    public void shouldListenForRestoreEventsWhenReprocessing() {
        setUpReprocessing(new ByteArrayDeserializer(), new ByteArrayDeserializer());
        initializeConsumer(0, 0, t1, t2, t3, t4);
        initializeConsumerWithRecords(t5, 1L, 7L,
            record(t5, 1L, KEY),
            record(t5, 2L, KEY),
            record(t5, 3L, KEY),
            record(t5, 4L, KEY),
            record(t5, 5L, KEY),
            record(t5, 6L, KEY));
        processorContext.setStateManger(stateManager);
        consumer.setMaxPollRecords(2L);

        stateManager.initialize();

        assertEquals(List.of(2L, 4L, 6L), stateRestoreListener.lastBatchOffsets);
        assertEquals(2L, stateRestoreListener.numBatchRestored);
        assertEquals(store5.name(), stateRestoreListener.storeNameCalledStates.get(RESTORE_BATCH));
    }

    @Test
    public void shouldPassLastRestoredRecordOffsetAsLastBatchOffsetWhenReprocessing() {
        setUpReprocessing(new ByteArrayDeserializer(), new ByteArrayDeserializer());
        initializeConsumer(0, 0, t1, t2, t3, t4);
        // offset 3 is missing (e.g. a transaction marker) and offset 5 has a null key, so it is polled
        // but not reprocessed: after the second batch the consumer position (6) is two past the last
        // reprocessed record (4)
        initializeConsumerWithRecords(t5, 1L, 6L,
            record(t5, 1L, KEY),
            record(t5, 2L, KEY),
            record(t5, 4L, KEY),
            record(t5, 5L, null));
        processorContext.setStateManger(stateManager);
        consumer.setMaxPollRecords(2L);

        stateManager.initialize();

        assertEquals(List.of(2L, 4L), stateRestoreListener.lastBatchOffsets);
        assertEquals(1L, stateRestoreListener.numBatchRestored);
        assertEquals(store5.name(), stateRestoreListener.storeNameCalledStates.get(RESTORE_BATCH));
    }

    @Test
    public void shouldPassLastRestoredRecordOffsetAsLastBatchOffsetWhenLastRecordFailsDeserializationWhenReprocessing() {
        stateManager.setDeserializationExceptionHandler(new LogAndContinueExceptionHandler());
        final byte[] badKey = "bad-key".getBytes();
        final Deserializer<byte[]> keyDeserializer = (topic, data) -> {
            if (Arrays.equals(data, badKey)) {
                throw new SerializationException("cannot deserialize key");
            }
            return data;
        };
        setUpReprocessing(keyDeserializer, new ByteArrayDeserializer());
        initializeConsumer(0, 0, t1, t2, t3, t4);
        initializeConsumerWithRecords(t5, 1L, 3L,
            record(t5, 1L, KEY),
            record(t5, 2L, badKey));
        processorContext.setStateManger(stateManager);

        stateManager.initialize();

        assertEquals(List.of(1L), stateRestoreListener.lastBatchOffsets);
        assertEquals(1L, stateRestoreListener.numBatchRestored);
        assertEquals(store5.name(), stateRestoreListener.storeNameCalledStates.get(RESTORE_BATCH));
    }

    @Test
    public void shouldNotCallOnBatchRestoredForEmptyPollWhenReprocessing() {
        setUpReprocessing(new ByteArrayDeserializer(), new ByteArrayDeserializer());
        initializeConsumer(0, 0, t1, t2, t3, t4);
        initializeConsumerWithRecords(t5, 1L, 3L);
        // the first poll returns nothing; the records only become available for the second poll
        consumer.scheduleNopPollTask();
        consumer.schedulePollTask(() -> {
            consumer.addRecord(record(t5, 1L, KEY));
            consumer.addRecord(record(t5, 2L, KEY));
        });
        processorContext.setStateManger(stateManager);

        stateManager.initialize();

        assertEquals(List.of(2L), stateRestoreListener.lastBatchOffsets);
        assertEquals(2L, stateRestoreListener.numBatchRestored);
        assertEquals(store5.name(), stateRestoreListener.storeNameCalledStates.get(RESTORE_BATCH));
    }

    @Test
    public void shouldRestoreRecordsFromCheckpointToHighWatermark() throws IOException {
        initializeConsumer(0, 0, t2, t3, t4, t5);
        initializeConsumer(5, 5, t1);
        processorContext.setStateManger(stateManager);

        final OffsetCheckpoint offsetCheckpoint = new OffsetCheckpoint(new File(stateManager.baseDir(),
                                                                                StateManagerUtil.CHECKPOINT_FILE_NAME));
        offsetCheckpoint.write(Collections.singletonMap(t1, 5L));

        stateManager.initialize();
        assertEquals(5, stateRestoreCallback.restored.size());
    }


    @Test
    public void shouldRestoreFromBeginningWhenStoreReportsUnknownCommittedOffset() {
        final NoOpReadOnlyStore<Object, Object> store = new NoOpReadOnlyStore<>(storeName1, true, stateRestoreCallback) {
            // otherwise the store is wrapped and its offset is read from the legacy checkpoint file
            @Deprecated
            @Override
            public boolean managesOffsets() {
                return true;
            }

            @Override
            public Long committedOffset(final TopicPartition partition) {
                return OffsetCheckpoint.OFFSET_UNKNOWN;
            }
        };
        stateManager = new GlobalStateManagerImpl(
            new LogContext("test"),
            time,
            withGlobalStores(List.of(store), Map.of(storeName1, t1.topic()), Map.of(storeName1, Optional.empty())),
            consumer,
            stateDirectory,
            stateRestoreListener,
            streamsConfig,
            () -> false
        );
        stateManager.setGlobalProcessorContext(processorContext);
        processorContext.setStateManger(stateManager);
        initializeConsumer(2, 5, t1);

        stateManager.initialize();

        // a real consumer refuses to seek to the negative sentinel
        assertEquals(5L, stateRestoreListener.restoreStartOffset);
        assertEquals(2, stateRestoreCallback.restored.size());
    }

    @Test
    public void shouldReportZeroApproximateNumUncommittedBytesBeforeStoresAreRegistered() {
        initializeConsumer(0, 0, t1, t2, t3, t4, t5);
        stateManager.initialize();
        assertEquals(0L, stateManager.approximateNumUncommittedBytes());
    }

    @Test
    public void shouldAggregateApproximateNumUncommittedBytesAcrossRegisteredStores() {
        initializeConsumer(0, 0, t1, t2, t3, t4, t5);
        stateManager.initialize();
        initializeConsumer(1, 0, t1);
        stateManager.registerStore(new NoOpReadOnlyStore<>(store1.name()) {
            @Override
            public long approximateNumUncommittedBytes() {
                return 100L;
            }
        }, stateRestoreCallback, null);
        initializeConsumer(1, 0, t2);
        stateManager.registerStore(new NoOpReadOnlyStore<>(store2.name()) {
            @Override
            public long approximateNumUncommittedBytes() {
                return 250L;
            }
        }, stateRestoreCallback, null);
        assertEquals(350L, stateManager.approximateNumUncommittedBytes());
    }

    @Test
    public void shouldReportZeroMaxStoreUncommittedBytesBeforeStoresAreRegistered() {
        initializeConsumer(0, 0, t1, t2, t3, t4, t5);
        stateManager.initialize();
        assertEquals(0L, stateManager.maxStoreUncommittedBytes());
    }

    @Test
    public void shouldReportLargestStoreUncommittedBytes() {
        initializeConsumer(0, 0, t1, t2, t3, t4, t5);
        stateManager.initialize();
        initializeConsumer(1, 0, t1);
        stateManager.registerStore(new NoOpReadOnlyStore<>(store1.name()) {
            @Override
            public long approximateNumUncommittedBytes() {
                return 100L;
            }
        }, stateRestoreCallback, null);
        initializeConsumer(1, 0, t2);
        stateManager.registerStore(new NoOpReadOnlyStore<>(store2.name()) {
            @Override
            public long approximateNumUncommittedBytes() {
                return 250L;
            }
        }, stateRestoreCallback, null);
        assertEquals(250L, stateManager.maxStoreUncommittedBytes());
    }

    @Test
    public void shouldCommitStateStores() {
        initializeConsumer(0, 0, t1, t2, t3, t4, t5);
        stateManager.initialize();
        // register the stores
        initializeConsumer(1, 0, t1);
        stateManager.registerStore(store1, stateRestoreCallback, null);
        initializeConsumer(1, 0, t2);
        stateManager.registerStore(store2, stateRestoreCallback, null);

        stateManager.commit();
        assertTrue(store1.committed);
        assertTrue(store2.committed);
    }

    @Test
    public void shouldThrowProcessorStateStoreExceptionIfStoreCommitFailed() {
        initializeConsumer(0, 0, t1, t2, t3, t4, t5);
        stateManager.initialize();
        // register the stores
        initializeConsumer(1, 0, t1);
        stateManager.registerStore(new NoOpReadOnlyStore<>(store1.name()) {
            @Override
            public void commit(final Map<TopicPartition, Long> changelogOffsets) {
                throw new RuntimeException("KABOOM!");
            }
        }, stateRestoreCallback, null);
        assertThrows(StreamsException.class, stateManager::commit);
    }

    @Test
    public void shouldCloseStateStores() {
        initializeConsumer(0, 0, t1, t2, t3, t4, t5);
        stateManager.initialize();
        // register the stores
        initializeConsumer(1, 0, t1);
        stateManager.registerStore(store1, stateRestoreCallback, null);
        initializeConsumer(1, 0, t2);
        stateManager.registerStore(store2, stateRestoreCallback, null);

        stateManager.close();
        assertFalse(store1.isOpen());
        assertFalse(store2.isOpen());
    }

    @Test
    public void shouldThrowProcessorStateStoreExceptionIfStoreCloseFailed() {
        initializeConsumer(0, 0, t1, t2, t3, t4, t5);
        stateManager.initialize();
        initializeConsumer(1, 0, t1);
        stateManager.registerStore(new NoOpReadOnlyStore<>(store1.name()) {
            @Override
            public void close() {
                throw new RuntimeException("KABOOM!");
            }
        }, stateRestoreCallback, null);

        assertThrows(ProcessorStateException.class, stateManager::close);
    }

    @Test
    public void shouldThrowIllegalArgumentExceptionIfCallbackIsNull() {
        initializeConsumer(0, 0, t1, t2, t3, t4, t5);
        stateManager.initialize();
        assertThrows(IllegalArgumentException.class, () -> stateManager.registerStore(store1, null, null),
            "should have thrown due to null callback");
    }

    @Test
    public void shouldNotCloseStoresIfCloseAlreadyCalled() {
        initializeConsumer(0, 0, t1, t2, t3, t4, t5);
        stateManager.initialize();
        initializeConsumer(1, 0, t1);
        stateManager.registerStore(new NoOpReadOnlyStore<>("t1-store") {
            @Override
            public void close() {
                if (!isOpen()) {
                    throw new RuntimeException("store already closed");
                }
                super.close();
            }
        }, stateRestoreCallback, null);
        stateManager.close();

        stateManager.close();
    }

    @Test
    public void shouldAttemptToCloseAllStoresEvenWhenSomeException() {
        initializeConsumer(0, 0, t1, t2, t3, t4, t5);
        stateManager.initialize();
        final NoOpReadOnlyStore<Object, Object> store = new NoOpReadOnlyStore<>("t1-store") {
            @Override
            public void close() {
                super.close();
                throw new RuntimeException("KABOOM!");
            }
        };
        initializeConsumer(1, 0, t1);
        stateManager.registerStore(store, stateRestoreCallback, null);

        initializeConsumer(1, 0, t2);
        stateManager.registerStore(store2, stateRestoreCallback, null);

        try {
            stateManager.close();
        } catch (final ProcessorStateException e) {
            // expected
        }
        assertFalse(store.isOpen());
        assertFalse(store2.isOpen());
    }

    @Test
    public void shouldCheckpointOffsets() throws IOException {
        initializeConsumer(0, 0, t1, t2, t3, t4, t5);
        stateManager.setGlobalProcessorContext(processorContext);
        processorContext.setStateManger(stateManager);
        final Map<TopicPartition, Long> offsets = Collections.singletonMap(t1, 25_000L);
        stateManager.initialize();

        stateManager.updateChangelogOffsets(offsets);
        stateManager.commit();

        assertEquals(offsets, readOffsetsCheckpoint(storeName1));
        assertEquals(
            Map.of(
                t1, 25_000L,
                t2, 0L,
                t3, 0L,
                t4, 0L,
                t5, 0L
            ),
            stateManager.changelogOffsets()
        );
    }

    @Test
    public void shouldNotRemoveOffsetsOfUnUpdatedTablesDuringCheckpoint() {
        initializeConsumer(0, 0, t1, t2, t3, t4, t5);
        stateManager.initialize();
        initializeConsumer(10, 0, t1);
        stateManager.registerStore(store1, stateRestoreCallback, null);
        initializeConsumer(20, 0, t2);
        stateManager.registerStore(store2, stateRestoreCallback, null);

        final Map<TopicPartition, Long> initialCheckpoint = stateManager.changelogOffsets();
        stateManager.updateChangelogOffsets(Collections.singletonMap(t1, 101L));
        stateManager.commit();

        final Map<TopicPartition, Long> updatedCheckpoint = stateManager.changelogOffsets();
        assertEquals(initialCheckpoint.get(t2), updatedCheckpoint.get(t2));
        assertEquals(101L, updatedCheckpoint.get(t1));
    }

    @Test
    public void shouldAddNewPartitionsAndCheckpointTheirOffsets() throws IOException {
        final TopicPartition newPartition = new TopicPartition(t1.topic(), 2);
        initializeConsumer(0, 0, t1, t2, t3, t4, t5);
        processorContext.setStateManger(stateManager);
        stateManager.initialize();
        assertEquals(Set.of(), stateManager.addNewPartitions());

        consumer.updatePartitions(t1.topic(), List.of(
            new PartitionInfo(t1.topic(), t1.partition(), null, null, null),
            new PartitionInfo(newPartition.topic(), newPartition.partition(), null, null, null)
        ));
        assertEquals(Set.of(newPartition), stateManager.addNewPartitions());
        assertEquals(Set.of(), stateManager.addNewPartitions());

        stateManager.updateChangelogOffsets(Map.of(t1, 10L, newPartition, 25L));
        stateManager.commit();
        stateManager.close();

        assertEquals(Map.of(t1, 10L, newPartition, 25L), readOffsetsCheckpoint(storeName1));
    }

    @Test
    public void shouldNotAddNewPartitionsIfMetadataIsNotAvailable() {
        final AtomicBoolean unavailable = new AtomicBoolean();
        consumer = new MockConsumer<>(AutoOffsetResetStrategy.NONE.name()) {
            @Override
            public synchronized List<PartitionInfo> partitionsFor(final String topic) {
                if (unavailable.get()) {
                    throw new TimeoutException("KABOOM!");
                }
                return super.partitionsFor(topic);
            }
        };
        stateManager = new GlobalStateManagerImpl(
            new LogContext("test"),
            time,
            topology,
            consumer,
            stateDirectory,
            stateRestoreListener,
            streamsConfig,
            () -> false
        );
        stateManager.setGlobalProcessorContext(processorContext);
        processorContext.setStateManger(stateManager);
        initializeConsumer(0, 0, t1, t2, t3, t4, t5);
        stateManager.initialize();

        unavailable.set(true);
        assertEquals(Set.of(), stateManager.addNewPartitions());

        unavailable.set(false);
        consumer.updatePartitions(t1.topic(), List.of());
        assertEquals(Set.of(), stateManager.addNewPartitions());
    }

    @Test
    public void shouldSkipNullKeysWhenRestoring() {
        initializeConsumer(0, 0, t2, t3, t4, t5);
        processorContext.setStateManger(stateManager);
        final HashMap<TopicPartition, Long> startOffsets = new HashMap<>();
        startOffsets.put(t1, 1L);
        final HashMap<TopicPartition, Long> endOffsets = new HashMap<>();
        endOffsets.put(t1, 3L);
        consumer.updatePartitions(t1.topic(), Collections.singletonList(new PartitionInfo(t1.topic(), t1.partition(), null, null, null)));
        consumer.assign(Collections.singletonList(t1));
        consumer.updateEndOffsets(endOffsets);
        consumer.updateBeginningOffsets(startOffsets);
        consumer.addRecord(new ConsumerRecord<>(t1.topic(), t1.partition(), 1, null, "null".getBytes()));
        final byte[] expectedKey = "key".getBytes();
        final byte[] expectedValue = "value".getBytes();
        consumer.addRecord(new ConsumerRecord<>(t1.topic(), t1.partition(), 2, expectedKey, expectedValue));

        stateManager.initialize();
        final KeyValue<byte[], byte[]> restoredKv = stateRestoreCallback.restored.get(0);
        assertEquals(List.of(KeyValue.pair(restoredKv.key, restoredKv.value)), stateRestoreCallback.restored);
    }

    @Test
    public void shouldCheckpointRestoredOffsetsToFile() throws IOException {
        initializeConsumer(0, 0, t2, t3, t4, t5);
        processorContext.setStateManger(stateManager);
        stateManager.setGlobalProcessorContext(processorContext);

        initializeConsumer(10, 0, t1);
        stateManager.initialize();
        stateManager.commit();
        stateManager.close();

        final Map<TopicPartition, Long> checkpointMap = stateManager.changelogOffsets();
        // changelogOffsets() returns offsets for *all* stores
        assertEquals(
            Map.of(
                t1, 10L,
                t2, 0L,
                t3, 0L,
                t4, 0L,
                t5, 0L
            ),
            checkpointMap
        );

        assertEquals(Map.of(t1, 10L), readOffsetsCheckpoint(storeName1));
        assertEquals(Map.of(t2, 0L), readOffsetsCheckpoint(storeName2));
    }

    @Test
    public void shouldSkipGlobalInMemoryStoreOffsetsToFile() throws IOException {
        initializeConsumer(0, 0, t1, t2, t4, t5);
        initializeConsumer(10, 0, t3);
        stateManager.initialize();
        stateManager.close();

        assertTrue(readOffsetsCheckpoint(storeName3).isEmpty());
    }

    private Map<TopicPartition, Long> readOffsetsCheckpoint(final String storeName) throws IOException {
        final OffsetCheckpoint offsetCheckpoint = new OffsetCheckpoint(new File(stateManager.baseDir(),
                StateManagerUtil.CHECKPOINT_FILE_NAME + "_" + storeName));
        return offsetCheckpoint.read();
    }

    @Test
    public void shouldNotRetryWhenEndOffsetsThrowsTimeoutExceptionAndTaskTimeoutIsZero() {
        final AtomicInteger numberOfCalls = new AtomicInteger(0);
        consumer = new MockConsumer<>(AutoOffsetResetStrategy.EARLIEST.name()) {
            @Override
            public synchronized Map<TopicPartition, Long> endOffsets(final Collection<TopicPartition> partitions) {
                numberOfCalls.incrementAndGet();
                throw new TimeoutException("KABOOM!");
            }
        };
        initializeConsumer(0, 0, t1, t2, t3, t4);

        streamsConfig = new StreamsConfig(mkMap(
            mkEntry(StreamsConfig.APPLICATION_ID_CONFIG, "appId"),
            mkEntry(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:1234"),
            mkEntry(StreamsConfig.STATE_DIR_CONFIG, TestUtils.tempDirectory().getPath()),
            mkEntry(StreamsConfig.TASK_TIMEOUT_MS_CONFIG, 0L)
        ));

        stateManager = new GlobalStateManagerImpl(
            new LogContext("mock"),
            time,
            topology,
            consumer,
            stateDirectory,
            stateRestoreListener,
            streamsConfig,
            () -> false
        );
        processorContext.setStateManger(stateManager);
        stateManager.setGlobalProcessorContext(processorContext);

        final StreamsException expected = assertThrows(
            StreamsException.class,
            () -> stateManager.initialize()
        );
        final Throwable cause = expected.getCause();
        assertInstanceOf(TimeoutException.class, cause);
        assertEquals("KABOOM!", cause.getMessage());

        assertEquals(1, numberOfCalls.get());
    }

    @Test
    public void shouldRetryAtLeastOnceWhenEndOffsetsThrowsTimeoutException() {
        final AtomicInteger numberOfCalls = new AtomicInteger(0);
        consumer = new MockConsumer<>(AutoOffsetResetStrategy.EARLIEST.name()) {
            @Override
            public synchronized Map<TopicPartition, Long> endOffsets(final Collection<TopicPartition> partitions) {
                time.sleep(100L);
                numberOfCalls.incrementAndGet();
                throw new TimeoutException("KABOOM!");
            }
        };
        initializeConsumer(0, 0, t1, t2, t3, t4);

        streamsConfig = new StreamsConfig(mkMap(
            mkEntry(StreamsConfig.APPLICATION_ID_CONFIG, "appId"),
            mkEntry(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:1234"),
            mkEntry(StreamsConfig.STATE_DIR_CONFIG, TestUtils.tempDirectory().getPath()),
            mkEntry(StreamsConfig.TASK_TIMEOUT_MS_CONFIG, 1L)
        ));

        stateManager = new GlobalStateManagerImpl(
            new LogContext("mock"),
            time,
            topology,
            consumer,
            stateDirectory,
            stateRestoreListener,
            streamsConfig,
            () -> false
        );
        processorContext.setStateManger(stateManager);
        stateManager.setGlobalProcessorContext(processorContext);

        final TimeoutException expected = assertThrows(
            TimeoutException.class,
            () -> stateManager.initialize()
        );
        assertEquals("Global task did not make progress to restore state within 100 ms. Adjust `task.timeout.ms` if needed.", expected.getMessage());

        assertEquals(2, numberOfCalls.get());
    }

    @Test
    public void shouldRetryWhenEndOffsetsThrowsTimeoutExceptionUntilTaskTimeoutExpired() {
        final AtomicInteger numberOfCalls = new AtomicInteger(0);
        consumer = new MockConsumer<>(AutoOffsetResetStrategy.EARLIEST.name()) {
            @Override
            public synchronized Map<TopicPartition, Long> endOffsets(final Collection<TopicPartition> partitions) {
                time.sleep(100L);
                numberOfCalls.incrementAndGet();
                throw new TimeoutException("KABOOM!");
            }
        };
        initializeConsumer(0, 0, t1, t2, t3, t4);

        streamsConfig = new StreamsConfig(mkMap(
            mkEntry(StreamsConfig.APPLICATION_ID_CONFIG, "appId"),
            mkEntry(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:1234"),
            mkEntry(StreamsConfig.STATE_DIR_CONFIG, TestUtils.tempDirectory().getPath()),
            mkEntry(StreamsConfig.TASK_TIMEOUT_MS_CONFIG, 1000L)
        ));

        stateManager = new GlobalStateManagerImpl(
            new LogContext("mock"),
            time,
            topology,
            consumer,
            stateDirectory,
            stateRestoreListener,
            streamsConfig,
            () -> false
        );
        processorContext.setStateManger(stateManager);
        stateManager.setGlobalProcessorContext(processorContext);

        final TimeoutException expected = assertThrows(
            TimeoutException.class,
            () -> stateManager.initialize()
        );
        assertEquals("Global task did not make progress to restore state within 1000 ms. Adjust `task.timeout.ms` if needed.", expected.getMessage());

        assertEquals(11, numberOfCalls.get());
    }

    @Test
    public void shouldNotFailOnSlowProgressWhenEndOffsetsThrowsTimeoutException() {
        final AtomicInteger numberOfCalls = new AtomicInteger(0);
        consumer = new MockConsumer<>(AutoOffsetResetStrategy.EARLIEST.name()) {
            @Override
            public synchronized Map<TopicPartition, Long> endOffsets(final Collection<TopicPartition> partitions) {
                time.sleep(1L);
                if (numberOfCalls.incrementAndGet() % 3 == 0) {
                    return super.endOffsets(partitions);
                }
                throw new TimeoutException("KABOOM!");
            }

            @Override
            public synchronized long position(final TopicPartition partition) {
                return numberOfCalls.incrementAndGet();
            }
        };
        initializeConsumer(0, 0, t1, t2, t3, t4, t5);

        streamsConfig = new StreamsConfig(mkMap(
            mkEntry(StreamsConfig.APPLICATION_ID_CONFIG, "appId"),
            mkEntry(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:1234"),
            mkEntry(StreamsConfig.STATE_DIR_CONFIG, TestUtils.tempDirectory().getPath()),
            mkEntry(StreamsConfig.TASK_TIMEOUT_MS_CONFIG, 10L)
        ));

        stateManager = new GlobalStateManagerImpl(
            new LogContext("mock"),
            time,
            topology,
            consumer,
            stateDirectory,
            stateRestoreListener,
            streamsConfig,
            () -> false
        );
        processorContext.setStateManger(stateManager);
        stateManager.setGlobalProcessorContext(processorContext);

        stateManager.initialize();
    }

    @Test
    public void shouldNotRetryWhenPartitionsForThrowsTimeoutExceptionAndTaskTimeoutIsZero() {
        final AtomicInteger numberOfCalls = new AtomicInteger(0);
        consumer = new MockConsumer<>(AutoOffsetResetStrategy.EARLIEST.name()) {
            @Override
            public List<PartitionInfo> partitionsFor(final String topic) {
                numberOfCalls.incrementAndGet();
                throw new TimeoutException("KABOOM!");
            }
        };
        initializeConsumer(0, 0, t1, t2, t3, t4);

        streamsConfig = new StreamsConfig(mkMap(
            mkEntry(StreamsConfig.APPLICATION_ID_CONFIG, "appId"),
            mkEntry(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:1234"),
            mkEntry(StreamsConfig.STATE_DIR_CONFIG, TestUtils.tempDirectory().getPath()),
            mkEntry(StreamsConfig.TASK_TIMEOUT_MS_CONFIG, 0L)
        ));

        stateManager = new GlobalStateManagerImpl(
            new LogContext("mock"),
            time,
            topology,
            consumer,
            stateDirectory,
            stateRestoreListener,
            streamsConfig,
            () -> false
        );
        processorContext.setStateManger(stateManager);
        stateManager.setGlobalProcessorContext(processorContext);

        final StreamsException expected = assertThrows(
            StreamsException.class,
            () -> stateManager.initialize()
        );
        final Throwable cause = expected.getCause();
        assertInstanceOf(TimeoutException.class, cause);
        assertEquals("KABOOM!", cause.getMessage());

        assertEquals(1, numberOfCalls.get());
    }

    @Test
    public void shouldRetryAtLeastOnceWhenPartitionsForThrowsTimeoutException() {
        final AtomicInteger numberOfCalls = new AtomicInteger(0);
        consumer = new MockConsumer<>(AutoOffsetResetStrategy.EARLIEST.name()) {
            @Override
            public List<PartitionInfo> partitionsFor(final String topic) {
                time.sleep(100L);
                numberOfCalls.incrementAndGet();
                throw new TimeoutException("KABOOM!");
            }
        };
        initializeConsumer(0, 0, t1, t2, t3, t4);

        streamsConfig = new StreamsConfig(mkMap(
            mkEntry(StreamsConfig.APPLICATION_ID_CONFIG, "appId"),
            mkEntry(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:1234"),
            mkEntry(StreamsConfig.STATE_DIR_CONFIG, TestUtils.tempDirectory().getPath()),
            mkEntry(StreamsConfig.TASK_TIMEOUT_MS_CONFIG, 1L)
        ));

        stateManager = new GlobalStateManagerImpl(
            new LogContext("mock"),
            time,
            topology,
            consumer,
            stateDirectory,
            stateRestoreListener,
            streamsConfig,
            () -> false
        );
        processorContext.setStateManger(stateManager);
        stateManager.setGlobalProcessorContext(processorContext);

        final TimeoutException expected = assertThrows(
            TimeoutException.class,
            () -> stateManager.initialize()
        );
        assertEquals("Global task did not make progress to restore state within 100 ms. Adjust `task.timeout.ms` if needed.", expected.getMessage());

        assertEquals(2, numberOfCalls.get());
    }

    @Test
    public void shouldRetryWhenPartitionsForThrowsTimeoutExceptionUntilTaskTimeoutExpires() {
        final AtomicInteger numberOfCalls = new AtomicInteger(0);
        consumer = new MockConsumer<>(AutoOffsetResetStrategy.EARLIEST.name()) {
            @Override
            public List<PartitionInfo> partitionsFor(final String topic) {
                time.sleep(100L);
                numberOfCalls.incrementAndGet();
                throw new TimeoutException("KABOOM!");
            }
        };
        initializeConsumer(0, 0, t1, t2, t3, t4);

        streamsConfig = new StreamsConfig(mkMap(
            mkEntry(StreamsConfig.APPLICATION_ID_CONFIG, "appId"),
            mkEntry(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:1234"),
            mkEntry(StreamsConfig.STATE_DIR_CONFIG, TestUtils.tempDirectory().getPath()),
            mkEntry(StreamsConfig.TASK_TIMEOUT_MS_CONFIG, 1000L)
        ));

        stateManager = new GlobalStateManagerImpl(
            new LogContext("mock"),
            time,
            topology,
            consumer,
            stateDirectory,
            stateRestoreListener,
            streamsConfig,
            () -> false
        );
        processorContext.setStateManger(stateManager);
        stateManager.setGlobalProcessorContext(processorContext);

        final TimeoutException expected = assertThrows(
            TimeoutException.class,
            () -> stateManager.initialize()
        );
        assertEquals("Global task did not make progress to restore state within 1000 ms. Adjust `task.timeout.ms` if needed.", expected.getMessage());

        assertEquals(11, numberOfCalls.get());
    }

    @Test
    public void shouldNotFailOnSlowProgressWhenPartitionForThrowsTimeoutException() {
        final AtomicInteger numberOfCalls = new AtomicInteger(0);
        consumer = new MockConsumer<>(AutoOffsetResetStrategy.EARLIEST.name()) {
            @Override
            public List<PartitionInfo> partitionsFor(final String topic) {
                time.sleep(1L);
                if (numberOfCalls.incrementAndGet() % 3 == 0) {
                    return super.partitionsFor(topic);
                }
                throw new TimeoutException("KABOOM!");
            }

            @Override
            public synchronized long position(final TopicPartition partition) {
                return numberOfCalls.incrementAndGet();
            }
        };
        initializeConsumer(0, 0, t1, t2, t3, t4, t5);

        streamsConfig = new StreamsConfig(mkMap(
            mkEntry(StreamsConfig.APPLICATION_ID_CONFIG, "appId"),
            mkEntry(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:1234"),
            mkEntry(StreamsConfig.STATE_DIR_CONFIG, TestUtils.tempDirectory().getPath()),
            mkEntry(StreamsConfig.TASK_TIMEOUT_MS_CONFIG, 10L)
        ));

        stateManager = new GlobalStateManagerImpl(
            new LogContext("mock"),
            time,
            topology,
            consumer,
            stateDirectory,
            stateRestoreListener,
            streamsConfig,
            () -> false
        );
        processorContext.setStateManger(stateManager);
        stateManager.setGlobalProcessorContext(processorContext);

        stateManager.initialize();
    }

    @Test
    public void shouldNotRetryWhenPositionThrowsTimeoutExceptionAndTaskTimeoutIsZero() {
        final AtomicInteger numberOfCalls = new AtomicInteger(0);
        consumer = new MockConsumer<>(AutoOffsetResetStrategy.EARLIEST.name()) {
            @Override
            public synchronized long position(final TopicPartition partition) {
                numberOfCalls.incrementAndGet();
                throw new TimeoutException("KABOOM!");
            }
        };
        initializeConsumer(0, 0, t1, t2, t3, t4, t5);

        streamsConfig = new StreamsConfig(mkMap(
            mkEntry(StreamsConfig.APPLICATION_ID_CONFIG, "appId"),
            mkEntry(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:1234"),
            mkEntry(StreamsConfig.STATE_DIR_CONFIG, TestUtils.tempDirectory().getPath()),
            mkEntry(StreamsConfig.TASK_TIMEOUT_MS_CONFIG, 0L)
        ));

        stateManager = new GlobalStateManagerImpl(
            new LogContext("mock"),
            time,
            topology,
            consumer,
            stateDirectory,
            stateRestoreListener,
            streamsConfig,
            () -> false
        );
        processorContext.setStateManger(stateManager);
        stateManager.setGlobalProcessorContext(processorContext);

        final StreamsException expected = assertThrows(
            StreamsException.class,
            () -> stateManager.initialize()
        );
        final Throwable cause = expected.getCause();
        assertInstanceOf(TimeoutException.class, cause);
        assertEquals("KABOOM!", cause.getMessage());

        assertEquals(1, numberOfCalls.get());
    }

    @Test
    public void shouldRetryAtLeastOnceWhenPositionThrowsTimeoutException() {
        final AtomicInteger numberOfCalls = new AtomicInteger(0);
        consumer = new MockConsumer<>(AutoOffsetResetStrategy.EARLIEST.name()) {
            @Override
            public synchronized long position(final TopicPartition partition) {
                time.sleep(100L);
                numberOfCalls.incrementAndGet();
                throw new TimeoutException("KABOOM!");
            }
        };
        initializeConsumer(0, 0, t1, t2, t3, t4, t5);

        streamsConfig = new StreamsConfig(mkMap(
            mkEntry(StreamsConfig.APPLICATION_ID_CONFIG, "appId"),
            mkEntry(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:1234"),
            mkEntry(StreamsConfig.STATE_DIR_CONFIG, TestUtils.tempDirectory().getPath()),
            mkEntry(StreamsConfig.TASK_TIMEOUT_MS_CONFIG, 1L)
        ));

        stateManager = new GlobalStateManagerImpl(
            new LogContext("mock"),
            time,
            topology,
            consumer,
            stateDirectory,
            stateRestoreListener,
            streamsConfig,
            () -> false
        );
        processorContext.setStateManger(stateManager);
        stateManager.setGlobalProcessorContext(processorContext);

        final TimeoutException expected = assertThrows(
            TimeoutException.class,
            () -> stateManager.initialize()
        );
        assertEquals("Global task did not make progress to restore state within 100 ms. Adjust `task.timeout.ms` if needed.", expected.getMessage());

        assertEquals(2, numberOfCalls.get());
    }

    @Test
    public void shouldRetryWhenPositionThrowsTimeoutExceptionUntilTaskTimeoutExpired() {
        final AtomicInteger numberOfCalls = new AtomicInteger(0);
        consumer = new MockConsumer<>(AutoOffsetResetStrategy.EARLIEST.name()) {
            @Override
            public synchronized long position(final TopicPartition partition) {
                time.sleep(100L);
                numberOfCalls.incrementAndGet();
                throw new TimeoutException("KABOOM!");
            }
        };
        initializeConsumer(0, 0, t1, t2, t3, t4, t5);

        streamsConfig = new StreamsConfig(mkMap(
            mkEntry(StreamsConfig.APPLICATION_ID_CONFIG, "appId"),
            mkEntry(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:1234"),
            mkEntry(StreamsConfig.STATE_DIR_CONFIG, TestUtils.tempDirectory().getPath()),
            mkEntry(StreamsConfig.TASK_TIMEOUT_MS_CONFIG, 1000L)
        ));

        stateManager = new GlobalStateManagerImpl(
            new LogContext("mock"),
            time,
            topology,
            consumer,
            stateDirectory,
            stateRestoreListener,
            streamsConfig,
            () -> false
        );
        processorContext.setStateManger(stateManager);
        stateManager.setGlobalProcessorContext(processorContext);

        final TimeoutException expected = assertThrows(
            TimeoutException.class,
            () -> stateManager.initialize()
        );
        assertEquals("Global task did not make progress to restore state within 1000 ms. Adjust `task.timeout.ms` if needed.", expected.getMessage());

        assertEquals(11, numberOfCalls.get());
    }

    @Test
    public void shouldNotFailOnSlowProgressWhenPositionThrowsTimeoutException() {
        final AtomicInteger numberOfCalls = new AtomicInteger(0);
        consumer = new MockConsumer<>(AutoOffsetResetStrategy.EARLIEST.name()) {
            @Override
            public synchronized long position(final TopicPartition partition) {
                time.sleep(1L);
                if (numberOfCalls.incrementAndGet() % 3 == 0) {
                    return numberOfCalls.incrementAndGet();
                }
                throw new TimeoutException("KABOOM!");
            }
        };
        initializeConsumer(0, 0, t1, t2, t3, t4, t5);

        streamsConfig = new StreamsConfig(mkMap(
            mkEntry(StreamsConfig.APPLICATION_ID_CONFIG, "appId"),
            mkEntry(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:1234"),
            mkEntry(StreamsConfig.STATE_DIR_CONFIG, TestUtils.tempDirectory().getPath()),
            mkEntry(StreamsConfig.TASK_TIMEOUT_MS_CONFIG, 10L)
        ));

        stateManager = new GlobalStateManagerImpl(
            new LogContext("mock"),
            time,
            topology,
            consumer,
            stateDirectory,
            stateRestoreListener,
            streamsConfig,
            () -> false
        );
        processorContext.setStateManger(stateManager);
        stateManager.setGlobalProcessorContext(processorContext);

        stateManager.initialize();
    }

    @Test
    public void shouldUsePollMsPlusRequestTimeoutInPollDuringRestoreAndTimeoutWhenNoProgressDuringRestore() {
        consumer = new MockConsumer<>(AutoOffsetResetStrategy.EARLIEST.name()) {
            @Override
            public synchronized ConsumerRecords<byte[], byte[]> poll(final Duration timeout) {
                time.sleep(timeout.toMillis());
                return super.poll(timeout);
            }
        };
        initializeConsumer(0, 0, t2, t3, t4, t5);

        final HashMap<TopicPartition, Long> startOffsets = new HashMap<>();
        startOffsets.put(t1, 1L);
        final HashMap<TopicPartition, Long> endOffsets = new HashMap<>();
        endOffsets.put(t1, 3L);
        consumer.updatePartitions(t1.topic(), Collections.singletonList(new PartitionInfo(t1.topic(), t1.partition(), null, null, null)));
        consumer.assign(Collections.singletonList(t1));
        consumer.updateBeginningOffsets(startOffsets);
        consumer.updateEndOffsets(endOffsets);

        streamsConfig = new StreamsConfig(mkMap(
            mkEntry(StreamsConfig.APPLICATION_ID_CONFIG, "appId"),
            mkEntry(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:1234"),
            mkEntry(StreamsConfig.STATE_DIR_CONFIG, TestUtils.tempDirectory().getPath())
        ));

        stateManager = new GlobalStateManagerImpl(
            new LogContext("mock"),
            time,
            topology,
            consumer,
            stateDirectory,
            stateRestoreListener,
            streamsConfig,
            () -> false
        );
        processorContext.setStateManger(stateManager);
        stateManager.setGlobalProcessorContext(processorContext);

        final long startTime = time.milliseconds();

        final TimeoutException exception = assertThrows(
            TimeoutException.class,
            () -> stateManager.initialize()
        );
        assertEquals("Global task did not make progress to restore state within 301000 ms. Adjust `task.timeout.ms` if needed.", exception.getMessage());
        assertEquals(331_100L, time.milliseconds() - startTime);
    }

    @SuppressWarnings("unchecked")
    private void setUpReprocessing() {
        final Deserializer deserializer = mock(Deserializer.class);
        when(deserializer.deserialize(any(), any())).thenThrow(new StreamsException("fail"));
        setUpReprocessing(deserializer, deserializer);
    }

    @SuppressWarnings({"rawtypes", "unchecked"})
    private void setUpReprocessing(final Deserializer<?> keyDeserializer, final Deserializer<?> valueDeserializer) {
        final InternalTopologyBuilder.ReprocessFactory reprocessFactory = mock(InternalTopologyBuilder.ReprocessFactory.class);
        final ProcessorSupplier processorSupplier = mock(ProcessorSupplier.class);
        final Processor processor = mock(Processor.class);

        when(optionalMockReprocessFactory.isPresent()).thenReturn(true);
        when(optionalMockReprocessFactory.get()).thenReturn(reprocessFactory);
        when(reprocessFactory.processorSupplier()).thenReturn(processorSupplier);
        when(processorSupplier.get()).thenReturn(processor);
        when(reprocessFactory.keyDeserializer()).thenReturn(keyDeserializer);
        when(reprocessFactory.valueDeserializer()).thenReturn(valueDeserializer);
        when(reprocessFactory.processorName()).thenReturn("test-processor");
    }

    @Test
    public void shouldFailOnDeserializationErrorsWhenReprocessing() {
        initializeConsumer(0, 0, t1, t2, t3, t4, t5);
        setUpReprocessing();
        initializeConsumer(0, 0, t1, t2, t3, t4);
        initializeConsumer(2, 0, t5);
        processorContext.setStateManger(stateManager);

        assertThrows(StreamsException.class, () -> stateManager.initialize());
    }

    @Test
    public void shouldSkipOnDeserializationErrorsWhenReprocessing() {
        stateManager.setDeserializationExceptionHandler(new LogAndContinueExceptionHandler());
        setUpReprocessing();
        initializeConsumer(0, 0, t1, t2, t3, t4, t5);
        initializeConsumer(2, 0, t5);

        stateManager.initialize();

        stateManager.registerStore(store5, stateRestoreCallback, null);
        assertEquals(0, stateRestoreCallback.restored.size());
    }

    @Test
    public void shouldWriteDowngradeCheckpointOnCloseWhenUpgradeFromIsPre43() throws IOException {
        final Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "appId");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:1234");
        props.put(StreamsConfig.STATE_DIR_CONFIG, TestUtils.tempDirectory().getPath());
        props.put(StreamsConfig.UPGRADE_FROM_CONFIG, UpgradeFromValues.UPGRADE_FROM_42.toString());
        final StreamsConfig downgradeConfig = new StreamsConfig(props);
        final StateDirectory downgradeStateDir = new StateDirectory(downgradeConfig, time, true);
        final GlobalStateManagerImpl downgradeManager = new GlobalStateManagerImpl(
            new LogContext("test"),
            time,
            topology,
            consumer,
            downgradeStateDir,
            stateRestoreListener,
            downgradeConfig,
            () -> false
        );

        final InternalMockProcessorContext downgradeContext =
            new InternalMockProcessorContext(downgradeStateDir.globalStateDir(), downgradeConfig);
        downgradeManager.setGlobalProcessorContext(downgradeContext);
        downgradeContext.setStateManger(downgradeManager);

        initializeConsumer(0, 0, t1, t2, t3, t4, t5);
        downgradeManager.initialize();

        // simulate some offsets being tracked
        downgradeManager.updateChangelogOffsets(Collections.singletonMap(t1, 500L));

        downgradeManager.close();

        // verify the legacy global checkpoint was written
        final File legacyGlobalFile = new File(downgradeStateDir.globalStateDir(),
            LegacyCheckpointingStateStore.CHECKPOINT_FILE_NAME);
        assertTrue(legacyGlobalFile.exists());
        final Map<TopicPartition, Long> written = new OffsetCheckpoint(legacyGlobalFile).read();
        assertEquals(500L, written.get(t1));
    }

    @Test
    public void shouldNotWriteDowngradeCheckpointOnCloseWhenUpgradeFromIsNull() {
        initializeConsumer(0, 0, t1, t2, t3, t4, t5);
        processorContext.setStateManger(stateManager);
        stateManager.initialize();

        stateManager.updateChangelogOffsets(Collections.singletonMap(t1, 500L));
        stateManager.close();

        final File legacyGlobalFile = new File(stateDirectory.globalStateDir(),
            LegacyCheckpointingStateStore.CHECKPOINT_FILE_NAME);
        assertFalse(legacyGlobalFile.exists());
    }

    @Test
    public void shouldAbortRestoreWhenSupplierFlipsToShutdown() {
        final AtomicBoolean inErrorState = new AtomicBoolean(false);
        stateManager = new GlobalStateManagerImpl(
            new LogContext("test"),
            time,
            topology,
            consumer,
            stateDirectory,
            stateRestoreListener,
            streamsConfig,
            inErrorState::get
        );
        processorContext.setStateManger(stateManager);
        stateManager.setGlobalProcessorContext(processorContext);

        initializeConsumer(6, 1, t1);
        initializeConsumer(0, 0, t2, t3, t4, t5);

        inErrorState.set(true);

        stateManager.initialize();

        // Nothing should have been restored
        assertEquals(0L, stateRestoreListener.totalNumRestored);
    }

    @Test
    public void shouldExitCleanlyOnWakeupDuringBootstrapWhenShuttingDown() {
        final AtomicBoolean inErrorState = new AtomicBoolean(false);
        final AtomicInteger pollCount = new AtomicInteger(0);
        consumer = new MockConsumer<>(AutoOffsetResetStrategy.NONE.name()) {
            @Override
            public ConsumerRecords<byte[], byte[]> poll(final Duration timeout) {
                pollCount.incrementAndGet();
                inErrorState.set(true);
                throw new WakeupException();
            }
        };
        initializeConsumer(6, 1, t1);
        initializeConsumer(0, 0, t2, t3, t4, t5);

        stateManager = new GlobalStateManagerImpl(
            new LogContext("test"),
            time,
            topology,
            consumer,
            stateDirectory,
            stateRestoreListener,
            streamsConfig,
            inErrorState::get
        );
        processorContext.setStateManger(stateManager);
        stateManager.setGlobalProcessorContext(processorContext);

        assertEquals(Optional.empty(), stateManager.initialize());

        assertEquals(1, pollCount.get());
        assertTrue(inErrorState.get());
    }

    @Test
    public void shouldPropagateWakeupDuringBootstrapWhenNotShuttingDown() {
        final AtomicBoolean inErrorState = new AtomicBoolean(false);
        consumer = new MockConsumer<>(AutoOffsetResetStrategy.NONE.name()) {
            @Override
            public ConsumerRecords<byte[], byte[]> poll(final Duration timeout) {
                throw new WakeupException();
            }
        };
        initializeConsumer(6, 1, t1);
        initializeConsumer(0, 0, t2, t3, t4, t5);

        stateManager = new GlobalStateManagerImpl(
            new LogContext("test"),
            time,
            topology,
            consumer,
            stateDirectory,
            stateRestoreListener,
            streamsConfig,
            inErrorState::get
        );
        processorContext.setStateManger(stateManager);
        stateManager.setGlobalProcessorContext(processorContext);

        assertThrows(WakeupException.class, () -> stateManager.initialize());
    }

    @Test
    public void shouldExitCleanlyOnWakeupDuringReprocessingWhenShuttingDown() {
        setUpReprocessing();

        final AtomicBoolean inErrorState = new AtomicBoolean(false);
        final AtomicInteger pollCount = new AtomicInteger(0);
        consumer = new MockConsumer<>(AutoOffsetResetStrategy.NONE.name()) {
            @Override
            public ConsumerRecords<byte[], byte[]> poll(final Duration timeout) {
                pollCount.incrementAndGet();
                inErrorState.set(true);
                throw new WakeupException();
            }
        };
        initializeConsumer(0, 0, t1, t2, t3, t4);
        initializeConsumer(6, 1, t5);

        stateManager = new GlobalStateManagerImpl(
            new LogContext("test"),
            time,
            topology,
            consumer,
            stateDirectory,
            stateRestoreListener,
            streamsConfig,
            inErrorState::get
        );
        processorContext.setStateManger(stateManager);
        stateManager.setGlobalProcessorContext(processorContext);

        assertEquals(Optional.empty(), stateManager.initialize());

        assertEquals(1, pollCount.get());
        assertTrue(inErrorState.get());
    }

    @Test
    public void shouldSkipCommitForRegisteredStoreWithoutMetadataAfterWakeupDuringRegistration() {
        consumer = new MockConsumer<>(AutoOffsetResetStrategy.NONE.name()) {
            @Override
            public synchronized Map<TopicPartition, Long> endOffsets(final Collection<TopicPartition> partitions) {
                throw new WakeupException();
            }
        };
        initializeConsumer(0, 0, t1, t2, t3, t4, t5);

        stateManager = new GlobalStateManagerImpl(
            new LogContext("test"),
            time,
            topology,
            consumer,
            stateDirectory,
            stateRestoreListener,
            streamsConfig,
            () -> false
        );
        processorContext.setStateManger(stateManager);
        stateManager.setGlobalProcessorContext(processorContext);

        // store1 is added to globalStores before endOffsets() throws, so it never gets an entry in storeMetadata
        assertThrows(WakeupException.class, () -> stateManager.initialize());

        // commit() must skip a registered store without metadata instead of throwing a NullPointerException
        stateManager.commit();
        assertFalse(store1.committed);
    }

    private void writeCorruptCheckpoint() throws IOException {
        final File checkpointFile = new File(stateManager.baseDir(), StateManagerUtil.CHECKPOINT_FILE_NAME);
        try (final OutputStream stream = Files.newOutputStream(checkpointFile.toPath())) {
            stream.write("0\n1\nfoo".getBytes());
        }
    }

    private void initializeConsumer(final long numRecords, final long startOffset, final TopicPartition... topicPartitions) {
        consumer.assign(Arrays.asList(topicPartitions));

        final Map<TopicPartition, Long> startOffsets = new HashMap<>();
        final Map<TopicPartition, Long> endOffsets = new HashMap<>();
        for (final TopicPartition topicPartition : topicPartitions) {
            startOffsets.put(topicPartition, startOffset);
            endOffsets.put(topicPartition, startOffset + numRecords);
            consumer.updatePartitions(topicPartition.topic(), Collections.singletonList(new PartitionInfo(topicPartition.topic(), topicPartition.partition(), null, null, null)));
            for (int i = 0; i < numRecords; i++) {
                consumer.addRecord(new ConsumerRecord<>(topicPartition.topic(), topicPartition.partition(), startOffset + i, "key".getBytes(), "value".getBytes()));
            }
        }
        consumer.updateEndOffsets(endOffsets);
        consumer.updateBeginningOffsets(startOffsets);
    }

    @SafeVarargs
    private void initializeConsumerWithRecords(
        final TopicPartition topicPartition,
        final long startOffset,
        final long endOffset,
        final ConsumerRecord<byte[], byte[]>... records
    ) {
        consumer.assign(Collections.singletonList(topicPartition));
        consumer.updatePartitions(topicPartition.topic(), Collections.singletonList(new PartitionInfo(topicPartition.topic(), topicPartition.partition(), null, null, null)));
        for (final ConsumerRecord<byte[], byte[]> record : records) {
            consumer.addRecord(record);
        }
        consumer.updateEndOffsets(Collections.singletonMap(topicPartition, endOffset));
        consumer.updateBeginningOffsets(Collections.singletonMap(topicPartition, startOffset));
    }

    // reprocessing requires a valid (non-negative) record timestamp
    private static ConsumerRecord<byte[], byte[]> record(final TopicPartition topicPartition, final long offset, final byte[] key) {
        return new ConsumerRecord<>(
            topicPartition.topic(),
            topicPartition.partition(),
            offset,
            0L,
            TimestampType.CREATE_TIME,
            -1,
            -1,
            key,
            "value".getBytes(),
            new RecordHeaders(),
            Optional.empty()
        );
    }

    private Map<TopicPartition, Long> writeCheckpoint() throws IOException {
        final OffsetCheckpoint checkpoint = new OffsetCheckpoint(checkpointFile);
        final Map<TopicPartition, Long> expected = Collections.singletonMap(t1, 1L);
        checkpoint.write(expected);
        return expected;
    }

    private static class TheStateRestoreCallback implements StateRestoreCallback {
        private final List<KeyValue<byte[], byte[]>> restored = new ArrayList<>();

        @Override
        public void restore(final byte[] key, final byte[] value) {
            restored.add(KeyValue.pair(key, value));
        }
    }

    private static class ConverterStore<K, V> extends NoOpReadOnlyStore<K, V> implements TimestampedBytesStore {
        ConverterStore(final String name,
                       final boolean rocksdbStore,
                       final StateRestoreCallback stateRestoreCallback) {
            super(name, rocksdbStore, stateRestoreCallback);
        }
    }

}
