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

import org.apache.kafka.clients.admin.ListConsumerGroupOffsetsOptions;
import org.apache.kafka.clients.admin.ListConsumerGroupOffsetsResult;
import org.apache.kafka.clients.admin.ListConsumerGroupOffsetsSpec;
import org.apache.kafka.clients.admin.ListOffsetsOptions;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.ListOffsetsResult.ListOffsetsResultInfo;
import org.apache.kafka.clients.admin.MockAdminClient;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.consumer.internals.AutoOffsetResetStrategy;
import org.apache.kafka.common.IsolationLevel;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.internals.KafkaFutureImpl;
import org.apache.kafka.common.utils.MockTime;
import org.apache.kafka.common.utils.Utils;
import org.apache.kafka.common.utils.internals.LogContext;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.processor.TaskId;
import org.apache.kafka.streams.processor.internals.assignment.ClientState;
import org.apache.kafka.test.MockKeyValueStore;
import org.apache.kafka.test.MockStandbyUpdateListener;
import org.apache.kafka.test.MockStateRestoreListener;
import org.apache.kafka.test.StreamsTestUtils;
import org.apache.kafka.test.TestUtils;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.ArgumentCaptor;

import java.io.File;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import static org.apache.kafka.common.utils.Utils.mkEntry;
import static org.apache.kafka.common.utils.Utils.mkMap;
import static org.apache.kafka.streams.processor.internals.Task.TaskType.ACTIVE;
import static org.apache.kafka.streams.processor.internals.Task.TaskType.STANDBY;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class StoreChangelogReaderCaughtUpOffsetTest {

    private final String storeName = "store";
    private final String topicName = "topic";
    private final LogContext logContext = new LogContext("test-reader ");
    private final TopicPartition tp = new TopicPartition(topicName, 0);
    private final TopicPartition standbyTp = new TopicPartition(topicName, 1);
    private final StreamsConfig config = new StreamsConfig(StreamsTestUtils.getStreamsConfig("test-reader"));
    private final MockTime time = new MockTime();
    private final MockStateRestoreListener callback = new MockStateRestoreListener();
    private final MockStandbyUpdateListener standbyListener = new MockStandbyUpdateListener();
    private final MockConsumer<byte[], byte[]> consumer = new MockConsumer<>(AutoOffsetResetStrategy.EARLIEST.name());
    private final MockAdminClient adminClient = new MockAdminClient();

    private static final byte[] KEY_BYTES = new byte[] {0x0, 0x0, 0x0, 0x1};
    private static final int TASK_OFFSET_INTERVAL_MS = 30_000;
    private final AtomicInteger taskOffsetIntervalMs = new AtomicInteger(TASK_OFFSET_INTERVAL_MS);

    @Test
    public void shouldAdvertiseZeroAfterActiveRestoreOfEmptyChangelogWithZeroEndOffset() throws IOException {
        final File stateDir = TestUtils.tempDirectory();
        final ProcessorStateManager stateManager = newRealStateManager(ACTIVE, stateDir, false);
        final MockKeyValueStore kvStore = new MockKeyValueStore(storeName, true);
        try {
            stateManager.registerStore(kvStore, kvStore.stateRestoreCallback, null);
            stateManager.initializeStoreOffsets(true);

            consumer.updateBeginningOffsets(Collections.singletonMap(tp, 0L));
            consumer.updateEndOffsets(Collections.singletonMap(tp, 0L));
            adminClient.updateEndOffsets(Collections.singletonMap(tp, 0L));

            final StoreChangelogReader reader =
                new StoreChangelogReader(time, config, logContext, adminClient, consumer, Map.of(), callback, standbyListener);
            reader.register(tp, stateManager);
            reader.restore(Collections.singletonMap(new TaskId(0, 0), mock(Task.class)), time.milliseconds());

            assertEquals(StoreChangelogReader.ChangelogState.COMPLETED, reader.changelogMetadata(tp).state());
            assertNull(stateManager.storeMetadata(tp).offset());
            assertEquals(Collections.singletonMap(tp, 0L), stateManager.changelogOffsets());
        } finally {
            stateManager.close();
            Utils.delete(stateDir);
        }
    }

    @Test
    public void shouldNotAdvanceActiveOffsetOnEmptyPollWhileStillBehindEndOffset() throws IOException {
        final File stateDir = TestUtils.tempDirectory();
        final ProcessorStateManager stateManager = newRealStateManager(ACTIVE, stateDir, false);
        final MockKeyValueStore kvStore = new MockKeyValueStore(storeName, true);
        try {
            stateManager.registerStore(kvStore, kvStore.stateRestoreCallback, null);
            stateManager.initializeStoreOffsets(true);

            consumer.updateBeginningOffsets(Collections.singletonMap(tp, 0L));
            consumer.updateEndOffsets(Collections.singletonMap(tp, 20_000L));
            adminClient.updateEndOffsets(Collections.singletonMap(tp, 20_000L));

            final StoreChangelogReader reader =
                new StoreChangelogReader(time, config, logContext, adminClient, consumer, Map.of(), callback, standbyListener);
            reader.register(tp, stateManager);
            reader.restore(Collections.singletonMap(new TaskId(0, 0), mock(Task.class)), time.milliseconds());

            assertEquals(StoreChangelogReader.ChangelogState.RESTORING, reader.changelogMetadata(tp).state());
            assertNull(stateManager.storeMetadata(tp).offset());
            assertEquals(Collections.singletonMap(tp, 0L), stateManager.changelogOffsets());
        } finally {
            stateManager.close();
            Utils.delete(stateDir);
        }
    }

    @Test
    public void shouldAdvertiseRestoreEndOffsetNotLivePositionWhenActiveCompletesPastEnd() throws IOException {
        final File stateDir = TestUtils.tempDirectory();
        final ProcessorStateManager stateManager = newRealStateManager(ACTIVE, stateDir, false);
        final MockKeyValueStore kvStore = new MockKeyValueStore(storeName, true);
        try {
            stateManager.registerStore(kvStore, kvStore.stateRestoreCallback, null);
            stateManager.initializeStoreOffsets(true);

            // Compacted log start is beyond the restore snapshot; live position is 15_000, restore end is 10_000.
            consumer.updateBeginningOffsets(Collections.singletonMap(tp, 15_000L));
            consumer.updateEndOffsets(Collections.singletonMap(tp, 15_000L));
            adminClient.updateEndOffsets(Collections.singletonMap(tp, 10_000L));

            final StoreChangelogReader reader =
                new StoreChangelogReader(time, config, logContext, adminClient, consumer, Map.of(), callback, standbyListener);
            reader.register(tp, stateManager);
            reader.restore(Collections.singletonMap(new TaskId(0, 0), mock(Task.class)), time.milliseconds());

            assertEquals(StoreChangelogReader.ChangelogState.COMPLETED, reader.changelogMetadata(tp).state());
            assertEquals(15_000L, consumer.position(tp));
            assertEquals(Collections.singletonMap(tp, 10_000L), stateManager.changelogOffsets());
            assertEquals(9_999L, stateManager.storeMetadata(tp).offset());
        } finally {
            stateManager.close();
            Utils.delete(stateDir);
        }
    }

    @Test
    public void shouldNotAdvanceActiveOffsetWhenPositionIsBehindRestoreEndOffset() throws IOException {
        final File stateDir = TestUtils.tempDirectory();
        final ProcessorStateManager stateManager = newRealStateManager(ACTIVE, stateDir, false);
        final MockKeyValueStore kvStore = new MockKeyValueStore(storeName, true);
        try {
            stateManager.registerStore(kvStore, kvStore.stateRestoreCallback, null);
            stateManager.initializeStoreOffsets(true);

            consumer.updateBeginningOffsets(Collections.singletonMap(tp, 15_000L));
            consumer.updateEndOffsets(Collections.singletonMap(tp, 20_000L));
            adminClient.updateEndOffsets(Collections.singletonMap(tp, 20_000L));

            final StoreChangelogReader reader =
                new StoreChangelogReader(time, config, logContext, adminClient, consumer, Map.of(), callback, standbyListener);
            reader.register(tp, stateManager);
            reader.restore(Collections.singletonMap(new TaskId(0, 0), mock(Task.class)), time.milliseconds());

            assertEquals(StoreChangelogReader.ChangelogState.RESTORING, reader.changelogMetadata(tp).state());
            assertEquals(15_000L, consumer.position(tp));
            assertNull(stateManager.storeMetadata(tp).offset());
            assertEquals(Collections.singletonMap(tp, 0L), stateManager.changelogOffsets());
        } finally {
            stateManager.close();
            Utils.delete(stateDir);
        }
    }

    @Test
    public void shouldNotAdvanceStandbyOffsetOnEmptyPollWhileLagIsPositive() throws IOException {
        final File stateDir = TestUtils.tempDirectory();
        final ProcessorStateManager stateManager = newRealStateManager(STANDBY, stateDir, false);
        final MockKeyValueStore kvStore = new MockKeyValueStore(storeName, true);
        try {
            stateManager.registerStore(kvStore, kvStore.stateRestoreCallback, null);
            stateManager.initializeStoreOffsets(true);

            consumer.updateBeginningOffsets(Collections.singletonMap(tp, 0L));
            consumer.updateEndOffsets(Collections.singletonMap(tp, 20_000L));
            adminClient.updateEndOffsets(Collections.singletonMap(tp, 20_000L));

            final StoreChangelogReader reader =
                new StoreChangelogReader(time, config, logContext, adminClient, consumer, Map.of(), callback, standbyListener);
            reader.register(tp, stateManager);
            reader.transitToUpdateStandby();
            reader.restore(Collections.singletonMap(new TaskId(0, 0), mock(Task.class)), time.milliseconds());

            assertEquals(StoreChangelogReader.ChangelogState.RESTORING, reader.changelogMetadata(tp).state());
            assertNull(stateManager.storeMetadata(tp).offset());
            assertEquals(Collections.singletonMap(tp, 0L), stateManager.changelogOffsets());
            assertNull(reader.logicalChangelogEndOffsets().get(tp));
        } finally {
            stateManager.close();
            Utils.delete(stateDir);
        }
    }

    @Test
    public void shouldReportEndOffsetOfStandbyWithNothingToRestore() throws IOException {
        final long changelogEndOffset = 20_000L;
        final File stateDir = TestUtils.tempDirectory();
        final ProcessorStateManager stateManager = newRealStateManager(STANDBY, stateDir, false);
        final MockKeyValueStore kvStore = new MockKeyValueStore(storeName, true);
        try {
            stateManager.registerStore(kvStore, kvStore.stateRestoreCallback, null);
            stateManager.initializeStoreOffsets(true);

            consumer.updateBeginningOffsets(Collections.singletonMap(tp, changelogEndOffset));
            consumer.updateEndOffsets(Collections.singletonMap(tp, changelogEndOffset));

            final StoreChangelogReader reader = new StoreChangelogReader(
                time,
                config,
                logContext,
                adminClient,
                consumer,
                Map.of(),
                callback,
                standbyListener
            );
            reader.register(tp, stateManager);
            reader.transitToUpdateStandby();
            reader.restore(Collections.singletonMap(new TaskId(0, 0), mock(Task.class)), time.milliseconds());

            assertEquals(changelogEndOffset - 1L, stateManager.storeMetadata(tp).lastChangelogOffset());
            assertEquals(Collections.singletonMap(tp, changelogEndOffset), reader.logicalChangelogEndOffsets());
            assertEquals(Collections.singletonMap(tp, changelogEndOffset), stateManager.changelogOffsets());
        } finally {
            stateManager.close();
            Utils.delete(stateDir);
        }
    }

    @Test
    public void shouldReportEndOffsetOfStandbyCheckpointedAtChangelogEnd() throws IOException {
        final long changelogEndOffset = 20_000L;
        final File stateDir = TestUtils.tempDirectory();
        final ProcessorStateManager stateManager = newRealStateManager(STANDBY, stateDir, false);
        final OffsetTrackingStore kvStore = new OffsetTrackingStore(storeName);
        kvStore.commit(Collections.singletonMap(tp, changelogEndOffset - 1L));
        try {
            stateManager.registerStore(kvStore, kvStore.stateRestoreCallback, null);
            stateManager.initializeStoreOffsets(false);

            consumer.updateBeginningOffsets(Collections.singletonMap(tp, 0L));
            consumer.updateEndOffsets(Collections.singletonMap(tp, changelogEndOffset));

            final StoreChangelogReader reader = new StoreChangelogReader(
                time,
                config,
                logContext,
                adminClient,
                consumer,
                Map.of(),
                callback,
                standbyListener
            );
            reader.register(tp, stateManager);
            reader.transitToUpdateStandby();
            reader.restore(Collections.singletonMap(new TaskId(0, 0), mock(Task.class)), time.milliseconds());

            assertEquals(changelogEndOffset, consumer.position(tp));
            assertEquals(changelogEndOffset - 1L, stateManager.storeMetadata(tp).lastChangelogOffset());
            assertEquals(Collections.singletonMap(tp, changelogEndOffset), reader.logicalChangelogEndOffsets());
            assertEquals(Collections.singletonMap(tp, changelogEndOffset), stateManager.changelogOffsets());
        } finally {
            stateManager.close();
            Utils.delete(stateDir);
        }
    }

    @Test
    public void shouldReportEndOffsetOfStandbyOnEmptyChangelog() throws IOException {
        final File stateDir = TestUtils.tempDirectory();
        final ProcessorStateManager stateManager = newRealStateManager(STANDBY, stateDir, false);
        final MockKeyValueStore kvStore = new MockKeyValueStore(storeName, true);
        try {
            stateManager.registerStore(kvStore, kvStore.stateRestoreCallback, null);
            stateManager.initializeStoreOffsets(true);

            consumer.updateBeginningOffsets(Collections.singletonMap(tp, 0L));
            consumer.updateEndOffsets(Collections.singletonMap(tp, 0L));

            final StoreChangelogReader reader = new StoreChangelogReader(
                time,
                config,
                logContext,
                adminClient,
                consumer,
                Map.of(),
                callback,
                standbyListener
            );
            reader.register(tp, stateManager);
            reader.transitToUpdateStandby();
            reader.restore(Collections.singletonMap(new TaskId(0, 0), mock(Task.class)), time.milliseconds());

            assertEquals(-1L, stateManager.storeMetadata(tp).lastChangelogOffset());
            assertEquals(Collections.singletonMap(tp, 0L), reader.logicalChangelogEndOffsets());
            assertEquals(Collections.singletonMap(tp, 0L), stateManager.changelogOffsets());
        } finally {
            stateManager.close();
            Utils.delete(stateDir);
        }
    }

    @Test
    public void shouldNotReportEndOffsetOfStandbyRegisteredWhileActiveRestores() throws IOException {
        final TaskId activeTaskId = new TaskId(0, 0);
        final TaskId standbyTaskId = new TaskId(0, 1);
        final TopicPartition standbyTp = new TopicPartition(topicName, standbyTaskId.partition());
        final File activeStateDir = TestUtils.tempDirectory();
        final File standbyStateDir = TestUtils.tempDirectory();
        final ProcessorStateManager activeStateManager = newRealStateManager(ACTIVE, activeStateDir, false, activeTaskId);
        final ProcessorStateManager standbyStateManager = newRealStateManager(STANDBY, standbyStateDir, false, standbyTaskId);
        final MockKeyValueStore activeStore = new MockKeyValueStore(storeName, true);
        final MockKeyValueStore standbyStore = new MockKeyValueStore(storeName, true);
        try {
            activeStateManager.registerStore(activeStore, activeStore.stateRestoreCallback, null);
            activeStateManager.initializeStoreOffsets(true);
            standbyStateManager.registerStore(standbyStore, standbyStore.stateRestoreCallback, null);
            standbyStateManager.initializeStoreOffsets(true);

            consumer.updateBeginningOffsets(mkMap(mkEntry(tp, 0L), mkEntry(standbyTp, 0L)));
            consumer.updateEndOffsets(mkMap(mkEntry(tp, 1L), mkEntry(standbyTp, 0L)));
            adminClient.updateEndOffsets(Collections.singletonMap(tp, 1L));

            final StoreChangelogReader reader = new StoreChangelogReader(
                time,
                config,
                logContext,
                adminClient,
                consumer,
                Map.of(),
                callback,
                standbyListener
            );
            final Map<TaskId, Task> tasks = mkMap(
                mkEntry(activeTaskId, mock(Task.class)),
                mkEntry(standbyTaskId, mock(Task.class))
            );
            reader.register(tp, activeStateManager);
            reader.register(standbyTp, standbyStateManager);
            reader.enforceRestoreActive();

            // the standby changelog is empty and the active task's single record is not fetched yet
            reader.restore(tasks, time.milliseconds());
            assertEquals(StoreChangelogReader.ChangelogState.RESTORING, reader.changelogMetadata(tp).state());

            // the active owner of the standby task writes to its changelog, which is paused while the active restores
            final byte[] keyBytes = new byte[] {0x0, 0x0, 0x0, 0x1};
            for (long offset = 0L; offset < 3L; offset++) {
                consumer.addRecord(new ConsumerRecord<>(topicName, standbyTp.partition(), offset, keyBytes, "value".getBytes()));
            }
            consumer.updateEndOffsets(Collections.singletonMap(standbyTp, 3L));
            reader.restore(tasks, time.milliseconds());

            assertNull(reader.logicalChangelogEndOffsets().get(standbyTp));

            consumer.addRecord(new ConsumerRecord<>(topicName, tp.partition(), 0L, keyBytes, "value".getBytes()));
            reader.restore(tasks, time.milliseconds());
            assertEquals(StoreChangelogReader.ChangelogState.COMPLETED, reader.changelogMetadata(tp).state());

            reader.transitToUpdateStandby();
            reader.restore(tasks, time.milliseconds());

            assertEquals(3L, reader.logicalChangelogEndOffsets().get(standbyTp));
            assertEquals(Collections.singletonMap(standbyTp, 3L), standbyStateManager.changelogOffsets());
        } finally {
            activeStateManager.close();
            standbyStateManager.close();
            Utils.delete(activeStateDir);
            Utils.delete(standbyStateDir);
        }
    }

    @Test
    public void shouldNotAdvertiseBufferedSourceChangelogRecordsBeyondCommittedLimit() throws IOException {
        final File stateDir = TestUtils.tempDirectory();
        final ProcessorStateManager stateManager = newRealStateManager(STANDBY, stateDir, true);
        final MockKeyValueStore kvStore = new MockKeyValueStore(storeName, true);
        try {
            stateManager.registerStore(kvStore, kvStore.stateRestoreCallback, null);
            stateManager.initializeStoreOffsets(true);

            consumer.updateBeginningOffsets(Collections.singletonMap(tp, 0L));
            consumer.updateEndOffsets(Collections.singletonMap(tp, 12L));
            adminClient.updateEndOffsets(Collections.singletonMap(tp, 12L));
            adminClient.updateConsumerGroupOffsets(Collections.singletonMap(tp, 7L));

            final StoreChangelogReader reader =
                new StoreChangelogReader(time, config, logContext, adminClient, consumer, Map.of(), callback, standbyListener);
            reader.transitToUpdateStandby();
            reader.register(tp, stateManager);
            reader.restore(Collections.singletonMap(new TaskId(0, 0), mock(Task.class)), time.milliseconds());

            // position 0 is behind the committed limit 7 with nothing applied yet: advertising the
            // limit now would let a commit skip [0, 7) for good
            assertNull(stateManager.storeMetadata(tp).offset());
            assertEquals(Collections.singletonMap(tp, 0L), stateManager.changelogOffsets());

            final byte[] keyBytes = new byte[] {0x0, 0x0, 0x0, 0x1};
            for (long offset = 5L; offset <= 11L; offset++) {
                consumer.addRecord(new ConsumerRecord<>(topicName, 0, offset, keyBytes, "value".getBytes()));
            }
            reader.restore(Collections.singletonMap(new TaskId(0, 0), mock(Task.class)), time.milliseconds());

            assertTrue(reader.changelogMetadata(tp).bufferedRecords().size() > 0);
            assertEquals(7L, (long) reader.changelogMetadata(tp).endOffset());
            // Applied offsets 5 and 6 (strictly below the committed limit); do not advertise buffered 7+.
            assertEquals(Collections.singletonMap(tp, 7L), stateManager.changelogOffsets());
        } finally {
            stateManager.close();
            Utils.delete(stateDir);
        }
    }

    @Test
    public void shouldAdvanceStandbySourceChangelogOffsetWhenPositionReachesRestoreEndOffset() throws IOException {
        final File stateDir = TestUtils.tempDirectory();
        final ProcessorStateManager stateManager = newRealStateManager(STANDBY, stateDir, true);
        final MockKeyValueStore kvStore = new MockKeyValueStore(storeName, true);
        try {
            stateManager.registerStore(kvStore, kvStore.stateRestoreCallback, null);
            stateManager.initializeStoreOffsets(true);

            // Compacted log start is past the committed restore limit; live LEO is higher still.
            consumer.updateBeginningOffsets(Collections.singletonMap(tp, 15_000L));
            consumer.updateEndOffsets(Collections.singletonMap(tp, 20_000L));
            adminClient.updateEndOffsets(Collections.singletonMap(tp, 20_000L));
            adminClient.updateConsumerGroupOffsets(Collections.singletonMap(tp, 10_000L));

            final StoreChangelogReader reader =
                new StoreChangelogReader(time, config, logContext, adminClient, consumer, Map.of(), callback, standbyListener);
            reader.transitToUpdateStandby();
            reader.register(tp, stateManager);
            reader.restore(Collections.singletonMap(new TaskId(0, 0), mock(Task.class)), time.milliseconds());

            assertEquals(StoreChangelogReader.ChangelogState.RESTORING, reader.changelogMetadata(tp).state());
            assertTrue(reader.changelogMetadata(tp).bufferedRecords().isEmpty());
            assertTrue(consumer.position(tp) >= 10_000L);
            assertEquals(9_999L, stateManager.storeMetadata(tp).offset());
            assertEquals(Collections.singletonMap(tp, 10_000L), stateManager.changelogOffsets());
        } finally {
            stateManager.close();
            Utils.delete(stateDir);
        }
    }

    @Test
    public void shouldNotAdvanceStandbyOffsetWhenPositionTimesOut() throws IOException {
        final File stateDir = TestUtils.tempDirectory();
        final ProcessorStateManager stateManager = newRealStateManager(STANDBY, stateDir, false);
        final MockKeyValueStore kvStore = new MockKeyValueStore(storeName, true);
        final AtomicInteger timedOutPositionCalls = new AtomicInteger();
        final MockConsumer<byte[], byte[]> timeoutConsumer = newPositionTimeoutConsumer(timedOutPositionCalls);
        final Task task = mock(Task.class);
        try {
            stateManager.registerStore(kvStore, kvStore.stateRestoreCallback, null);
            stateManager.initializeStoreOffsets(true);

            // the log is empty from 20_000 on, so the lag is 0 and only the position lookup fails
            timeoutConsumer.updateBeginningOffsets(Collections.singletonMap(tp, 20_000L));
            timeoutConsumer.updateEndOffsets(Collections.singletonMap(tp, 20_000L));
            adminClient.updateEndOffsets(Collections.singletonMap(tp, 20_000L));

            final StoreChangelogReader reader =
                new StoreChangelogReader(time, config, logContext, adminClient, timeoutConsumer, Map.of(), callback, standbyListener);
            reader.register(tp, stateManager);
            reader.transitToUpdateStandby();
            reader.restore(Collections.singletonMap(new TaskId(0, 0), task), time.milliseconds());

            assertEquals(1, timedOutPositionCalls.get());
            assertNull(stateManager.storeMetadata(tp).offset());
            assertNull(stateManager.storeMetadata(tp).lastChangelogOffset());
            assertEquals(Collections.singletonMap(tp, 0L), stateManager.changelogOffsets());
            verify(task, never()).maybeInitTaskTimeoutOrThrow(anyLong(), any());
        } finally {
            stateManager.close();
            Utils.delete(stateDir);
        }
    }

    @Test
    public void shouldNotAdvanceStandbySourceChangelogOffsetWhenPositionTimesOut() throws IOException {
        final File stateDir = TestUtils.tempDirectory();
        final ProcessorStateManager stateManager = newRealStateManager(STANDBY, stateDir, true);
        final MockKeyValueStore kvStore = new MockKeyValueStore(storeName, true);
        final AtomicInteger timedOutPositionCalls = new AtomicInteger();
        final MockConsumer<byte[], byte[]> timeoutConsumer = newPositionTimeoutConsumer(timedOutPositionCalls);
        final Task task = mock(Task.class);
        try {
            stateManager.registerStore(kvStore, kvStore.stateRestoreCallback, null);
            stateManager.initializeStoreOffsets(true);

            // a resolved position (20_000) would reach the committed limit and advance the offset
            timeoutConsumer.updateBeginningOffsets(Collections.singletonMap(tp, 20_000L));
            timeoutConsumer.updateEndOffsets(Collections.singletonMap(tp, 20_000L));
            adminClient.updateEndOffsets(Collections.singletonMap(tp, 20_000L));
            adminClient.updateConsumerGroupOffsets(Collections.singletonMap(tp, 10_000L));

            final StoreChangelogReader reader =
                new StoreChangelogReader(time, config, logContext, adminClient, timeoutConsumer, Map.of(), callback, standbyListener);
            reader.transitToUpdateStandby();
            reader.register(tp, stateManager);
            reader.restore(Collections.singletonMap(new TaskId(0, 0), task), time.milliseconds());

            assertEquals(10_000L, (long) reader.changelogMetadata(tp).endOffset());
            assertEquals(1, timedOutPositionCalls.get());
            assertNull(stateManager.storeMetadata(tp).offset());
            assertEquals(Collections.singletonMap(tp, 0L), stateManager.changelogOffsets());
            verify(task, never()).maybeInitTaskTimeoutOrThrow(anyLong(), any());
        } finally {
            stateManager.close();
            Utils.delete(stateDir);
        }
    }

    @Test
    public void shouldReportZeroTaskLagAfterEmptyHighEndOffsetRestore() throws IOException {
        final long changelogEndOffset = 20_000L;
        final long acceptableRecoveryLag = 10_000L;
        final TaskId taskId = new TaskId(0, 0);
        final File stateDir = TestUtils.tempDirectory();
        final ProcessorStateManager stateManager = newRealStateManager(STANDBY, stateDir, false);
        final MockKeyValueStore kvStore = new MockKeyValueStore(storeName, true);
        try {
            stateManager.registerStore(kvStore, kvStore.stateRestoreCallback, null);
            stateManager.initializeStoreOffsets(true);

            consumer.updateBeginningOffsets(Collections.singletonMap(tp, changelogEndOffset));
            consumer.updateEndOffsets(Collections.singletonMap(tp, changelogEndOffset));
            adminClient.updateEndOffsets(Collections.singletonMap(tp, changelogEndOffset));

            final StoreChangelogReader reader =
                new StoreChangelogReader(time, config, logContext, adminClient, consumer, Map.of(), callback, standbyListener);
            reader.register(tp, stateManager);
            reader.transitToUpdateStandby();
            reader.restore(Collections.singletonMap(taskId, mock(Task.class)), time.milliseconds());

            assertEquals(changelogEndOffset - 1L, stateManager.storeMetadata(tp).offset());
            assertEquals(Collections.singletonMap(tp, changelogEndOffset), stateManager.changelogOffsets());

            final long taskOffsetSum = StateDirectory.sumOfChangelogOffsets(taskId, stateManager.changelogOffsets());
            assertEquals(changelogEndOffset, taskOffsetSum);

            final ClientState restored = new ClientState();
            restored.addPreviousTasksAndOffsetSums("c1", Collections.singletonMap(taskId, taskOffsetSum));
            restored.computeTaskLags(null, Collections.singletonMap(taskId, changelogEndOffset));
            assertEquals(0L, restored.lagFor(taskId));
            assertTrue(restored.lagFor(taskId) <= acceptableRecoveryLag);

            final ClientState unrestored = new ClientState();
            unrestored.addPreviousTasksAndOffsetSums("c1", Collections.singletonMap(taskId, 0L));
            unrestored.computeTaskLags(null, Collections.singletonMap(taskId, changelogEndOffset));
            assertEquals(changelogEndOffset, unrestored.lagFor(taskId));
            assertTrue(unrestored.lagFor(taskId) > acceptableRecoveryLag);
        } finally {
            stateManager.close();
            Utils.delete(stateDir);
        }
    }

    @Test
    public void shouldKeepLastAppliedOffsetAfterNonEmptyActiveRestore() throws IOException {
        final File stateDir = TestUtils.tempDirectory();
        final ProcessorStateManager stateManager = newRealStateManager(ACTIVE, stateDir, false);
        final MockKeyValueStore kvStore = new MockKeyValueStore(storeName, true);
        try {
            stateManager.registerStore(kvStore, kvStore.stateRestoreCallback, null);
            stateManager.initializeStoreOffsets(true);

            consumer.updateBeginningOffsets(Collections.singletonMap(tp, 0L));
            consumer.updateEndOffsets(Collections.singletonMap(tp, 8L));
            adminClient.updateEndOffsets(Collections.singletonMap(tp, 8L));

            final StoreChangelogReader reader =
                new StoreChangelogReader(time, config, logContext, adminClient, consumer, Map.of(), callback, standbyListener);
            reader.register(tp, stateManager);
            reader.restore(Collections.singletonMap(new TaskId(0, 0), mock(Task.class)), time.milliseconds());

            final byte[] keyBytes = new byte[] {0x0, 0x0, 0x0, 0x1};
            for (long offset = 0L; offset < 8L; offset++) {
                consumer.addRecord(new ConsumerRecord<>(topicName, 0, offset, keyBytes, "value".getBytes()));
            }
            reader.restore(Collections.singletonMap(new TaskId(0, 0), mock(Task.class)), time.milliseconds());

            assertEquals(StoreChangelogReader.ChangelogState.COMPLETED, reader.changelogMetadata(tp).state());
            assertEquals(7L, stateManager.storeMetadata(tp).offset());
            assertEquals(Collections.singletonMap(tp, 8L), stateManager.changelogOffsets());
        } finally {
            stateManager.close();
            Utils.delete(stateDir);
        }
    }

    @Test
    public void shouldAccountForTrailingOffsetHolesBeforeAdvancingCaughtUpOffset() throws IOException {
        // end offset is 10 but only records 0..7 are restored; 8 and 9 are trailing holes the restore
        // consumer never returns. remaining-records must decrement from the pre-advance last-applied
        // offset (7), then the catch-up helper may set last-applied to 9 so changelogOffsets() == 10.
        final File stateDir = TestUtils.tempDirectory();
        final ProcessorStateManager stateManager = newRealStateManager(ACTIVE, stateDir, false);
        final MockKeyValueStore kvStore = new MockKeyValueStore(storeName, true);
        final Task mockTask = mock(Task.class);
        try {
            stateManager.registerStore(kvStore, kvStore.stateRestoreCallback, null);
            stateManager.initializeStoreOffsets(true);

            consumer.updateBeginningOffsets(Collections.singletonMap(tp, 0L));
            consumer.updateEndOffsets(Collections.singletonMap(tp, 10L));
            adminClient.updateEndOffsets(Collections.singletonMap(tp, 10L));

            final StoreChangelogReader reader =
                new StoreChangelogReader(time, config, logContext, adminClient, consumer, Map.of(), callback, standbyListener);
            reader.register(tp, stateManager);

            reader.restore(Collections.singletonMap(new TaskId(0, 0), mockTask), time.milliseconds());
            assertEquals(StoreChangelogReader.ChangelogState.RESTORING, reader.changelogMetadata(tp).state());

            final byte[] keyBytes = new byte[] {0x0, 0x0, 0x0, 0x1};
            for (long offset = 0L; offset < 8L; offset++) {
                consumer.addRecord(new ConsumerRecord<>(topicName, 0, offset, keyBytes, "value".getBytes()));
            }
            reader.restore(Collections.singletonMap(new TaskId(0, 0), mockTask), time.milliseconds());
            assertEquals(8L, reader.changelogMetadata(tp).totalRestored());
            assertEquals(7L, stateManager.storeMetadata(tp).offset());
            assertEquals(StoreChangelogReader.ChangelogState.RESTORING, reader.changelogMetadata(tp).state());

            consumer.seek(tp, 10L);
            reader.restore(Collections.singletonMap(new TaskId(0, 0), mockTask), time.milliseconds());

            assertEquals(StoreChangelogReader.ChangelogState.COMPLETED, reader.changelogMetadata(tp).state());
            assertEquals(8L, reader.changelogMetadata(tp).totalRestored());
            assertEquals(9L, stateManager.storeMetadata(tp).offset());
            assertEquals(Collections.singletonMap(tp, 10L), stateManager.changelogOffsets());

            final ArgumentCaptor<Long> numRecordsCaptor = ArgumentCaptor.forClass(Long.class);
            final ArgumentCaptor<Long> numOffsetsCaptor = ArgumentCaptor.forClass(Long.class);
            final ArgumentCaptor<Boolean> initCaptor = ArgumentCaptor.forClass(Boolean.class);
            verify(mockTask, atLeastOnce())
                .recordRestoration(any(), numRecordsCaptor.capture(), numOffsetsCaptor.capture(), initCaptor.capture());

            long initialRemaining = 0L;
            long decrementedRemaining = 0L;
            long totalRecords = 0L;
            for (int i = 0; i < initCaptor.getAllValues().size(); i++) {
                if (initCaptor.getAllValues().get(i)) {
                    initialRemaining += numOffsetsCaptor.getAllValues().get(i);
                } else {
                    decrementedRemaining += numOffsetsCaptor.getAllValues().get(i);
                    totalRecords += numRecordsCaptor.getAllValues().get(i);
                }
            }

            assertEquals(10L, initialRemaining, "remaining-records metric should be initialized from the offset range");
            assertEquals(initialRemaining, decrementedRemaining, "remaining-records metric should decrement to exactly zero");
            assertEquals(8L, totalRecords, "restore-total should count the records actually restored");
        } finally {
            stateManager.close();
            Utils.delete(stateDir);
        }
    }

    @Test
    public void shouldResumeAtLogEndOffsetAfterCheckpointingEmptyHighEndOffsetRestore() throws IOException {
        final File stateDir = TestUtils.tempDirectory();
        final long changelogEndOffset = 20_000L;
        final OffsetTrackingStore kvStore = new OffsetTrackingStore(storeName);
        ProcessorStateManager stateManager = newRealStateManager(ACTIVE, stateDir, false);
        try {
            stateManager.registerStore(kvStore, kvStore.stateRestoreCallback, null);
            stateManager.initializeStoreOffsets(true);

            consumer.updateBeginningOffsets(Collections.singletonMap(tp, changelogEndOffset));
            consumer.updateEndOffsets(Collections.singletonMap(tp, changelogEndOffset));
            adminClient.updateEndOffsets(Collections.singletonMap(tp, changelogEndOffset));

            final StoreChangelogReader reader =
                new StoreChangelogReader(time, config, logContext, adminClient, consumer, Map.of(), callback, standbyListener);
            reader.register(tp, stateManager);
            reader.restore(Collections.singletonMap(new TaskId(0, 0), mock(Task.class)), time.milliseconds());
            assertEquals(Collections.singletonMap(tp, changelogEndOffset), stateManager.changelogOffsets());

            stateManager.commit();
            stateManager.close();

            stateManager = newRealStateManager(ACTIVE, stateDir, false);
            stateManager.registerStore(kvStore, kvStore.stateRestoreCallback, null);
            stateManager.initializeStoreOffsets(true);
            assertEquals(
                Collections.singletonMap(tp, changelogEndOffset),
                stateManager.changelogOffsets(),
                "re-init from checkpoint must resume at LEO, not 0"
            );
        } finally {
            stateManager.close();
            Utils.delete(stateDir);
        }
    }

    @Test
    public void shouldRefreshEndOffsetOfStandbyChangelogWhileActiveRestores() throws Exception {
        final RefreshRecordingAdminClient admin = new RefreshRecordingAdminClient(standbyTp);
        // the active owner of the standby task wrote three records to the changelog
        admin.updateEndOffsets(Collections.singletonMap(standbyTp, 3L));
        try (final ActiveRestoringWithStandby fixture = new ActiveRestoringWithStandby(config, admin, false)) {
            time.sleep(TASK_OFFSET_INTERVAL_MS - 1L);
            fixture.restoreTwice();
            assertNull(fixture.reportedEndOffset());
            assertEquals(0, admin.endOffsetRefreshes.size());

            time.sleep(1L);
            fixture.restoreTwice();
            assertEquals(3L, fixture.reportedEndOffset());

            admin.updateEndOffsets(Collections.singletonMap(standbyTp, 5L));
            time.sleep(TASK_OFFSET_INTERVAL_MS);
            fixture.restoreTwice();
            assertEquals(5L, fixture.reportedEndOffset());
            assertEquals(2, admin.endOffsetRefreshes.size());
        }
    }

    @Test
    public void shouldRefreshCommittedOffsetOfStandbySourceChangelogWhileActiveRestores() throws Exception {
        final RefreshRecordingAdminClient admin = new RefreshRecordingAdminClient(standbyTp);
        admin.updateConsumerGroupOffsets(Collections.singletonMap(standbyTp, 7L));
        try (final ActiveRestoringWithStandby fixture = new ActiveRestoringWithStandby(config, admin, true)) {
            assertEquals(7L, fixture.reportedEndOffset());

            // the active owner of the standby task committed further on the source topic
            admin.updateConsumerGroupOffsets(Collections.singletonMap(standbyTp, 10L));
            time.sleep(TASK_OFFSET_INTERVAL_MS);
            fixture.restoreTwice();
            assertEquals(10L, fixture.reportedEndOffset());
        }
    }

    @Test
    public void shouldNotLowerCommittedOffsetOfStandbySourceChangelogWhileActiveRestores() throws Exception {
        final RefreshRecordingAdminClient admin = new RefreshRecordingAdminClient(standbyTp);
        admin.updateConsumerGroupOffsets(Collections.singletonMap(standbyTp, 7L));
        try (final ActiveRestoringWithStandby fixture = new ActiveRestoringWithStandby(config, admin, true)) {
            admin.updateConsumerGroupOffsets(Collections.singletonMap(standbyTp, 5L));
            time.sleep(TASK_OFFSET_INTERVAL_MS);
            fixture.restoreTwice();
            assertEquals(7L, fixture.reportedEndOffset());
        }
    }

    @Test
    public void shouldNotLowerEndOffsetOfStandbyChangelogWhileActiveRestores() throws Exception {
        final RefreshRecordingAdminClient admin = new RefreshRecordingAdminClient(standbyTp);
        admin.updateEndOffsets(Collections.singletonMap(standbyTp, 5L));
        try (final ActiveRestoringWithStandby fixture = new ActiveRestoringWithStandby(config, admin, false)) {
            time.sleep(TASK_OFFSET_INTERVAL_MS);
            fixture.restoreTwice();
            assertEquals(5L, fixture.reportedEndOffset());

            admin.updateEndOffsets(Collections.singletonMap(standbyTp, 3L));
            time.sleep(TASK_OFFSET_INTERVAL_MS);
            fixture.restoreTwice();
            assertEquals(5L, fixture.reportedEndOffset());
        }
    }

    @Test
    public void shouldRefreshEndOffsetOfUnfetchedStandbyChangelogOnceTheChangedTaskOffsetIntervalPassed() throws Exception {
        final RefreshRecordingAdminClient admin = new RefreshRecordingAdminClient(standbyTp);
        admin.updateEndOffsets(Collections.singletonMap(standbyTp, 3L));
        try (final ActiveRestoringWithStandby fixture = new ActiveRestoringWithStandby(config, admin, false)) {
            taskOffsetIntervalMs.set(TASK_OFFSET_INTERVAL_MS / 2);
            time.sleep(TASK_OFFSET_INTERVAL_MS / 2);
            fixture.restoreTwice();
            assertEquals(3L, fixture.reportedEndOffset());
            assertEquals(1, admin.endOffsetRefreshes.size());
        }
    }

    @Test
    public void shouldNotRefreshEndOffsetOfUnfetchedStandbyChangelogWithoutTaskOffsetInterval() throws Exception {
        final RefreshRecordingAdminClient admin = new RefreshRecordingAdminClient(standbyTp);
        admin.updateEndOffsets(Collections.singletonMap(standbyTp, 3L));
        try (final ActiveRestoringWithStandby fixture = new ActiveRestoringWithStandby(config, admin, false)) {
            taskOffsetIntervalMs.set(-1);
            time.sleep(TASK_OFFSET_INTERVAL_MS);
            fixture.restoreTwice();
            assertNull(fixture.reportedEndOffset());
            assertEquals(0, admin.endOffsetRefreshes.size());
        }
    }

    @Test
    public void shouldNotRefreshEndOffsetsOfStandbyChangelogsWhileUpdatingStandbys() throws Exception {
        final RefreshRecordingAdminClient admin = new RefreshRecordingAdminClient(standbyTp);
        admin.updateEndOffsets(Collections.singletonMap(standbyTp, 3L));
        try (final ActiveRestoringWithStandby fixture = new ActiveRestoringWithStandby(config, admin, false)) {
            consumer.addRecord(new ConsumerRecord<>(topicName, tp.partition(), 0L, KEY_BYTES, "value".getBytes()));
            fixture.reader.restore(fixture.tasks, time.milliseconds());
            assertEquals(StoreChangelogReader.ChangelogState.COMPLETED, fixture.reader.changelogMetadata(tp).state());
            fixture.reader.transitToUpdateStandby();

            time.sleep(TASK_OFFSET_INTERVAL_MS);
            fixture.restoreTwice();
            assertEquals(0, admin.endOffsetRefreshes.size());
        }
    }

    @Test
    public void shouldNotRefreshEndOffsetOfStandbyChangelogWhileAllTasksArePaused() throws Exception {
        final RefreshRecordingAdminClient admin = new RefreshRecordingAdminClient(standbyTp);
        admin.updateEndOffsets(Collections.singletonMap(standbyTp, 3L));
        try (final ActiveRestoringWithStandby fixture = new ActiveRestoringWithStandby(config, admin, false)) {
            // pausing moves all tasks out of the updating tasks, keeps their changelogs registered, and leaves the
            // changelog reader in ACTIVE_RESTORING
            time.sleep(TASK_OFFSET_INTERVAL_MS);
            fixture.reader.restore(Map.of(), time.milliseconds());
            fixture.reader.restore(Map.of(), time.milliseconds());
            assertEquals(StoreChangelogReader.ChangelogState.RESTORING, fixture.reader.changelogMetadata(standbyTp).state());
            assertEquals(0, admin.endOffsetRefreshes.size());
        }
    }

    @ParameterizedTest
    @CsvSource({
        "at_least_once, , READ_UNCOMMITTED",
        "at_least_once, read_committed, READ_COMMITTED",
        "exactly_once_v2, , READ_COMMITTED"
    })
    public void shouldRefreshEndOffsetOfUnfetchedStandbyChangelogWithTheIsolationLevelOfTheRestoreConsumer(
        final String processingGuarantee,
        final String restoreConsumerIsolationLevel,
        final IsolationLevel isolationLevel
    ) throws Exception {
        final Properties props = StreamsTestUtils.getStreamsConfig("test-reader");
        props.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, processingGuarantee);
        if (restoreConsumerIsolationLevel != null) {
            props.put(StreamsConfig.restoreConsumerPrefix(ConsumerConfig.ISOLATION_LEVEL_CONFIG), restoreConsumerIsolationLevel);
        }
        final RefreshRecordingAdminClient admin = new RefreshRecordingAdminClient(standbyTp);
        admin.updateEndOffsets(Collections.singletonMap(standbyTp, 3L));
        try (final ActiveRestoringWithStandby fixture = new ActiveRestoringWithStandby(new StreamsConfig(props), admin, false)) {
            time.sleep(TASK_OFFSET_INTERVAL_MS);
            fixture.restoreTwice();
            assertEquals(1, admin.endOffsetRefreshes.size());
            assertEquals(isolationLevel, admin.endOffsetRefreshes.get(0).isolationLevel());
        }
    }

    @Test
    public void shouldRetryRefreshOfEndOffsetOfUnfetchedStandbyChangelogAfterItFailed() throws Exception {
        final RefreshRecordingAdminClient admin = new RefreshRecordingAdminClient(standbyTp);
        admin.updateEndOffsets(Collections.singletonMap(standbyTp, 3L));
        final KafkaFutureImpl<ListOffsetsResultInfo> failedRefresh = new KafkaFutureImpl<>();
        failedRefresh.completeExceptionally(new TimeoutException("KABOOM!"));
        admin.scriptedEndOffsetRefreshes.add(failedRefresh);
        try (final ActiveRestoringWithStandby fixture = new ActiveRestoringWithStandby(config, admin, false)) {
            time.sleep(TASK_OFFSET_INTERVAL_MS);
            fixture.restoreTwice();
            assertNull(fixture.reportedEndOffset());

            time.sleep(TASK_OFFSET_INTERVAL_MS);
            fixture.restoreTwice();
            assertEquals(3L, fixture.reportedEndOffset());
            assertEquals(2, admin.endOffsetRefreshes.size());
        }
    }

    @Test
    public void shouldKeepLastEndOffsetOfUnfetchedStandbyChangelogWhenRefreshFails() throws Exception {
        final RefreshRecordingAdminClient admin = new RefreshRecordingAdminClient(standbyTp);
        admin.updateEndOffsets(Collections.singletonMap(standbyTp, 3L));
        try (final ActiveRestoringWithStandby fixture = new ActiveRestoringWithStandby(config, admin, false)) {
            time.sleep(TASK_OFFSET_INTERVAL_MS);
            fixture.restoreTwice();
            assertEquals(3L, fixture.reportedEndOffset());

            final KafkaFutureImpl<ListOffsetsResultInfo> failedRefresh = new KafkaFutureImpl<>();
            failedRefresh.completeExceptionally(new TimeoutException("KABOOM!"));
            admin.scriptedEndOffsetRefreshes.add(failedRefresh);
            admin.updateEndOffsets(Collections.singletonMap(standbyTp, 5L));
            time.sleep(TASK_OFFSET_INTERVAL_MS);
            fixture.restoreTwice();
            assertEquals(2, admin.endOffsetRefreshes.size());
            assertEquals(3L, fixture.reportedEndOffset());
        }
    }

    @Test
    public void shouldKeepLastCommittedOffsetOfUnfetchedStandbySourceChangelogWhenRefreshFails() throws Exception {
        final RefreshRecordingAdminClient admin = new RefreshRecordingAdminClient(standbyTp);
        admin.updateConsumerGroupOffsets(Collections.singletonMap(standbyTp, 7L));
        try (final ActiveRestoringWithStandby fixture = new ActiveRestoringWithStandby(config, admin, true)) {
            assertEquals(7L, fixture.reportedEndOffset());

            final KafkaFutureImpl<Map<TopicPartition, OffsetAndMetadata>> failedRefresh = new KafkaFutureImpl<>();
            failedRefresh.completeExceptionally(new TimeoutException("KABOOM!"));
            admin.scriptedCommittedOffsetRefreshes.add(failedRefresh);
            admin.updateConsumerGroupOffsets(Collections.singletonMap(standbyTp, 10L));
            time.sleep(TASK_OFFSET_INTERVAL_MS);
            fixture.restoreTwice();
            assertTrue(admin.scriptedCommittedOffsetRefreshes.isEmpty());
            assertEquals(7L, fixture.reportedEndOffset());
        }
    }

    @Test
    public void shouldNotRequestAnotherRefreshOfEndOffsetOfUnfetchedStandbyChangelogWhileOneIsPending() throws Exception {
        final RefreshRecordingAdminClient admin = new RefreshRecordingAdminClient(standbyTp);
        admin.updateEndOffsets(Collections.singletonMap(standbyTp, 4L));
        final KafkaFutureImpl<ListOffsetsResultInfo> pendingRefresh = new KafkaFutureImpl<>();
        admin.scriptedEndOffsetRefreshes.add(pendingRefresh);
        try (final ActiveRestoringWithStandby fixture = new ActiveRestoringWithStandby(config, admin, false)) {
            time.sleep(TASK_OFFSET_INTERVAL_MS);
            fixture.restoreTwice();
            time.sleep(TASK_OFFSET_INTERVAL_MS);
            fixture.restoreTwice();
            assertEquals(1, admin.endOffsetRefreshes.size());

            pendingRefresh.complete(new ListOffsetsResultInfo(3L, -1L, Optional.empty()));
            fixture.reader.restore(fixture.tasks, time.milliseconds());
            assertEquals(3L, fixture.reportedEndOffset());
        }
    }

    @Test
    public void shouldDropPendingRefreshOfEndOffsetOfStandbyChangelogWhenTransitingToUpdateStandbys() throws Exception {
        final RefreshRecordingAdminClient admin = new RefreshRecordingAdminClient(standbyTp);
        admin.updateEndOffsets(Collections.singletonMap(standbyTp, 3L));
        final KafkaFutureImpl<ListOffsetsResultInfo> pendingRefresh = new KafkaFutureImpl<>();
        admin.scriptedEndOffsetRefreshes.add(pendingRefresh);
        try (final ActiveRestoringWithStandby fixture = new ActiveRestoringWithStandby(config, admin, false)) {
            time.sleep(TASK_OFFSET_INTERVAL_MS);
            fixture.reader.restore(fixture.tasks, time.milliseconds());
            assertEquals(1, admin.endOffsetRefreshes.size());

            consumer.addRecord(new ConsumerRecord<>(topicName, tp.partition(), 0L, KEY_BYTES, "value".getBytes()));
            fixture.reader.restore(fixture.tasks, time.milliseconds());
            assertEquals(StoreChangelogReader.ChangelogState.COMPLETED, fixture.reader.changelogMetadata(tp).state());
            fixture.reader.transitToUpdateStandby();
            fixture.reader.enforceRestoreActive();

            time.sleep(TASK_OFFSET_INTERVAL_MS);
            fixture.restoreTwice();
            assertEquals(2, admin.endOffsetRefreshes.size(), "the pending refresh blocked a new one");
            assertEquals(3L, fixture.reportedEndOffset());
        }
    }

    @Test
    public void shouldNotApplyRefreshOfEndOffsetToChangelogRegisteredAgainSinceTheRequest() throws Exception {
        final RefreshRecordingAdminClient admin = new RefreshRecordingAdminClient(standbyTp);
        final KafkaFutureImpl<ListOffsetsResultInfo> pendingRefresh = new KafkaFutureImpl<>();
        admin.scriptedEndOffsetRefreshes.add(pendingRefresh);
        try (final ActiveRestoringWithStandby fixture = new ActiveRestoringWithStandby(config, admin, false)) {
            time.sleep(TASK_OFFSET_INTERVAL_MS);
            fixture.reader.restore(fixture.tasks, time.milliseconds());
            assertEquals(1, admin.endOffsetRefreshes.size());

            fixture.reader.unregister(Collections.singleton(standbyTp));
            fixture.reader.register(standbyTp, fixture.standbyStateManager);
            fixture.reader.restore(fixture.tasks, time.milliseconds());

            pendingRefresh.complete(new ListOffsetsResultInfo(3L, -1L, Optional.empty()));
            fixture.reader.restore(fixture.tasks, time.milliseconds());
            assertNull(fixture.reportedEndOffset());
        }
    }

    // only the timed position() lookup times out; the untimed one used elsewhere by the reader and by
    // MockConsumer.currentLag() still resolves, so the failure is isolated to the standby advance
    private MockConsumer<byte[], byte[]> newPositionTimeoutConsumer(final AtomicInteger timedOutPositionCalls) {
        return new MockConsumer<>(AutoOffsetResetStrategy.EARLIEST.name()) {
            @Override
            public synchronized long position(final TopicPartition partition, final Duration timeout) {
                timedOutPositionCalls.incrementAndGet();
                throw new TimeoutException("KABOOM!");
            }
        };
    }

    private ProcessorStateManager newRealStateManager(final Task.TaskType type,
                                                      final File stateDir,
                                                      final boolean sourceChangelog) {
        return newRealStateManager(type, stateDir, sourceChangelog, new TaskId(0, 0));
    }

    private ProcessorStateManager newRealStateManager(
        final Task.TaskType type,
        final File stateDir,
        final boolean sourceChangelog,
        final TaskId taskId
    ) {
        final StateDirectory stateDirectory = new StateDirectory(
            new StreamsConfig(new Properties() {
                {
                    put(StreamsConfig.APPLICATION_ID_CONFIG, "test-reader");
                    put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:1234");
                    put(StreamsConfig.STATE_DIR_CONFIG, stateDir.getPath());
                }
            }),
            time,
            true
        );
        return new ProcessorStateManager(
            taskId,
            type,
            false,
            false,
            logContext,
            stateDirectory,
            time,
            mkMap(mkEntry(storeName, topicName)),
            sourceChangelog ? Set.of(new TopicPartition(topicName, taskId.partition())) : Collections.emptySet()
        );
    }

    /**
     * A changelog reader in {@link StoreChangelogReader.ChangelogReaderState#ACTIVE_RESTORING} with an active task that
     * keeps restoring, since its changelog record is never fetched, and a standby task whose changelog the restore consumer does not fetch from.
     */
    private final class ActiveRestoringWithStandby implements AutoCloseable {
        private final TaskId activeTaskId = new TaskId(0, 0);
        private final TaskId standbyTaskId = new TaskId(0, 1);
        private final File activeStateDir = TestUtils.tempDirectory();
        private final File standbyStateDir = TestUtils.tempDirectory();
        private final ProcessorStateManager activeStateManager;
        private final ProcessorStateManager standbyStateManager;
        private final StoreChangelogReader reader;
        private final Map<TaskId, Task> tasks;

        private ActiveRestoringWithStandby(
            final StreamsConfig readerConfig,
            final MockAdminClient admin,
            final boolean standbySourceChangelog
        ) {
            activeStateManager = newRealStateManager(ACTIVE, activeStateDir, false, activeTaskId);
            standbyStateManager = newRealStateManager(STANDBY, standbyStateDir, standbySourceChangelog, standbyTaskId);
            final MockKeyValueStore activeStore = new MockKeyValueStore(storeName, true);
            final MockKeyValueStore standbyStore = new MockKeyValueStore(storeName, true);
            activeStateManager.registerStore(activeStore, activeStore.stateRestoreCallback, null);
            activeStateManager.initializeStoreOffsets(true);
            standbyStateManager.registerStore(standbyStore, standbyStore.stateRestoreCallback, null);
            standbyStateManager.initializeStoreOffsets(true);

            consumer.updateBeginningOffsets(mkMap(mkEntry(tp, 0L), mkEntry(standbyTp, 0L)));
            consumer.updateEndOffsets(mkMap(mkEntry(tp, 1L), mkEntry(standbyTp, 0L)));
            admin.updateEndOffsets(Collections.singletonMap(tp, 1L));

            reader = new StoreChangelogReader(
                time,
                readerConfig,
                logContext,
                admin,
                consumer,
                readerConfig.getRestoreConsumerConfigs("restore-consumer"),
                callback,
                standbyListener
            );
            reader.setTaskOffsetIntervalMs(taskOffsetIntervalMs::get);
            tasks = mkMap(
                mkEntry(activeTaskId, mock(Task.class)),
                mkEntry(standbyTaskId, mock(Task.class))
            );
            reader.register(tp, activeStateManager);
            reader.register(standbyTp, standbyStateManager);
            reader.restore(tasks, time.milliseconds());
            assertEquals(StoreChangelogReader.ChangelogState.RESTORING, reader.changelogMetadata(tp).state());
        }

        // the first restore requests a refresh that is due, and the second applies its result
        private void restoreTwice() {
            reader.restore(tasks, time.milliseconds());
            reader.restore(tasks, time.milliseconds());
        }

        private Long reportedEndOffset() {
            return reader.logicalChangelogEndOffsets().get(standbyTp);
        }

        @Override
        public void close() throws IOException {
            activeStateManager.close();
            standbyStateManager.close();
            Utils.delete(activeStateDir);
            Utils.delete(standbyStateDir);
        }
    }

    /**
     * Records the requests for the end offset of the given partition, which the changelog reader only makes to
     * refresh it, and answers them with the scripted results while there are any. Answers the requests for committed
     * offsets with the scripted results while there are any.
     */
    private static final class RefreshRecordingAdminClient extends MockAdminClient {
        private final TopicPartition refreshedPartition;
        private final List<ListOffsetsOptions> endOffsetRefreshes = new ArrayList<>();
        private final Deque<KafkaFutureImpl<ListOffsetsResultInfo>> scriptedEndOffsetRefreshes = new ArrayDeque<>();
        private final Deque<KafkaFutureImpl<Map<TopicPartition, OffsetAndMetadata>>> scriptedCommittedOffsetRefreshes =
            new ArrayDeque<>();

        private RefreshRecordingAdminClient(final TopicPartition refreshedPartition) {
            this.refreshedPartition = refreshedPartition;
        }

        @Override
        public synchronized ListOffsetsResult listOffsets(
            final Map<TopicPartition, OffsetSpec> topicPartitionOffsets,
            final ListOffsetsOptions options
        ) {
            if (!topicPartitionOffsets.containsKey(refreshedPartition)) {
                return super.listOffsets(topicPartitionOffsets, options);
            }
            endOffsetRefreshes.add(options);
            final KafkaFutureImpl<ListOffsetsResultInfo> scripted = scriptedEndOffsetRefreshes.poll();
            return scripted == null ?
                super.listOffsets(topicPartitionOffsets, options) :
                new ListOffsetsResult(Collections.singletonMap(refreshedPartition, scripted));
        }

        @Override
        public synchronized ListConsumerGroupOffsetsResult listConsumerGroupOffsets(
            final Map<String, ListConsumerGroupOffsetsSpec> groupSpecs,
            final ListConsumerGroupOffsetsOptions options
        ) {
            final KafkaFutureImpl<Map<TopicPartition, OffsetAndMetadata>> scripted = scriptedCommittedOffsetRefreshes.poll();
            if (scripted == null) {
                return super.listConsumerGroupOffsets(groupSpecs, options);
            }
            // the result's constructor is not public
            final ListConsumerGroupOffsetsResult result = mock(ListConsumerGroupOffsetsResult.class);
            when(result.partitionsToOffsetAndMetadata(groupSpecs.keySet().iterator().next())).thenReturn(scripted);
            return result;
        }
    }

    private static final class OffsetTrackingStore extends MockKeyValueStore {
        private final Map<TopicPartition, Long> committed = new HashMap<>();

        OffsetTrackingStore(final String name) {
            super(name, true);
        }

        @Override
        @SuppressWarnings("deprecation")
        public boolean managesOffsets() {
            return true;
        }

        @Override
        public void commit(final Map<TopicPartition, Long> changelogOffsets) {
            super.commit(changelogOffsets);
            committed.clear();
            committed.putAll(changelogOffsets);
        }

        @Override
        public Long committedOffset(final TopicPartition partition) {
            return committed.get(partition);
        }
    }
}
