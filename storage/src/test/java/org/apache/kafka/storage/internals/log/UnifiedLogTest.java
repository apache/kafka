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
package org.apache.kafka.storage.internals.log;

import org.apache.kafka.common.InvalidRecordException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.compress.Compression;
import org.apache.kafka.common.config.AbstractConfig;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.errors.CorruptRecordException;
import org.apache.kafka.common.errors.InconsistentTopicIdException;
import org.apache.kafka.common.errors.InvalidProducerEpochException;
import org.apache.kafka.common.errors.InvalidTxnStateException;
import org.apache.kafka.common.errors.KafkaStorageException;
import org.apache.kafka.common.errors.OffsetOutOfRangeException;
import org.apache.kafka.common.errors.OutOfOrderSequenceException;
import org.apache.kafka.common.errors.RecordBatchTooLargeException;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.apache.kafka.common.errors.TransactionCoordinatorFencedException;
import org.apache.kafka.common.internals.Topic;
import org.apache.kafka.common.message.AbortedTxn;
import org.apache.kafka.common.message.DescribeProducersResponseData;
import org.apache.kafka.common.message.FetchResponseData;
import org.apache.kafka.common.message.MirrorPidResetRecord;
import org.apache.kafka.common.metrics.Metrics;
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.common.record.internal.CompressionType;
import org.apache.kafka.common.record.internal.ControlRecordType;
import org.apache.kafka.common.record.internal.ControlRecordUtils;
import org.apache.kafka.common.record.internal.DefaultRecordBatch;
import org.apache.kafka.common.record.internal.EndTransactionMarker;
import org.apache.kafka.common.record.internal.FileRecords;
import org.apache.kafka.common.record.internal.InvalidMemoryRecordsProvider;
import org.apache.kafka.common.record.internal.MemoryRecords;
import org.apache.kafka.common.record.internal.MemoryRecordsBuilder;
import org.apache.kafka.common.record.internal.Record;
import org.apache.kafka.common.record.internal.RecordBatch;
import org.apache.kafka.common.record.internal.RecordVersion;
import org.apache.kafka.common.record.internal.Records;
import org.apache.kafka.common.record.internal.SimpleRecord;
import org.apache.kafka.common.requests.ListOffsetsRequest;
import org.apache.kafka.common.requests.ListOffsetsResponse;
import org.apache.kafka.common.utils.LogCaptureAppender;
import org.apache.kafka.common.utils.Utils;
import org.apache.kafka.common.utils.internals.BufferSupplier;
import org.apache.kafka.coordinator.transaction.TransactionLogConfig;
import org.apache.kafka.server.common.RequestLocal;
import org.apache.kafka.server.common.TransactionVersion;
import org.apache.kafka.server.log.remote.metadata.storage.TopicBasedRemoteLogMetadataManagerConfig;
import org.apache.kafka.server.log.remote.storage.NoOpRemoteLogMetadataManager;
import org.apache.kafka.server.log.remote.storage.NoOpRemoteStorageManager;
import org.apache.kafka.server.log.remote.storage.RemoteLogManager;
import org.apache.kafka.server.log.remote.storage.RemoteLogManagerConfig;
import org.apache.kafka.server.metrics.KafkaYammerMetrics;
import org.apache.kafka.server.purgatory.DelayedOperationPurgatory;
import org.apache.kafka.server.purgatory.DelayedRemoteListOffsets;
import org.apache.kafka.server.storage.log.FetchIsolation;
import org.apache.kafka.server.storage.log.UnexpectedAppendOffsetException;
import org.apache.kafka.server.util.KafkaScheduler;
import org.apache.kafka.server.util.MockTime;
import org.apache.kafka.server.util.Scheduler;
import org.apache.kafka.storage.internals.checkpoint.LeaderEpochCheckpointFile;
import org.apache.kafka.storage.internals.checkpoint.PartitionMetadataFile;
import org.apache.kafka.storage.internals.epoch.LeaderEpochFileCache;
import org.apache.kafka.storage.internals.utils.Throttler;
import org.apache.kafka.storage.log.metrics.BrokerTopicMetrics;
import org.apache.kafka.storage.log.metrics.BrokerTopicStats;
import org.apache.kafka.test.TestUtils;

import com.yammer.metrics.core.Meter;

import org.apache.logging.log4j.Level;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.ArgumentsSource;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.DigestException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Properties;
import java.util.Random;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static org.apache.kafka.server.util.ServerTestUtils.yammerMetricValue;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.spy;

public class UnifiedLogTest {

    private static final int ONE_MB = 1024 * 1024;
    private static final int TEN_KB = 2048 * 5;
    private static final long ONE_HOUR = 60 * 60L;

    private final File tmpDir = TestUtils.tempDirectory();
    private final File logDir = TestUtils.randomPartitionLogDir(tmpDir);
    private final BrokerTopicStats brokerTopicStats = new BrokerTopicStats(false);
    private final MockTime mockTime = new MockTime();
    private final int maxTransactionTimeoutMs = 60 * 60 * 1000;
    private final ProducerStateManagerConfig producerStateManagerConfig = new ProducerStateManagerConfig(maxTransactionTimeoutMs, false);
    private final List<UnifiedLog> logsToClose = new ArrayList<>();
    private RemoteLogManager remoteLogManager;
    private UnifiedLog log;
    private List<TimestampAndEpoch> timestampAndEpochs;

    @AfterEach
    public void tearDown() throws IOException {
        brokerTopicStats.close();
        for (UnifiedLog log : logsToClose) {
            Utils.closeQuietly(log, "UnifiedLog");
        }
        Utils.delete(tmpDir);
    }

    @Test
    public void testOffsetFromProducerSnapshotFile() {
        long offset = 23423423L;
        File snapshotFile = LogFileUtils.producerSnapshotFile(tmpDir, offset);
        assertEquals(offset, UnifiedLog.offsetFromFile(snapshotFile));
    }

    @Test
    public void shouldApplyEpochToMessageOnAppendIfLeader() throws IOException {
        SimpleRecord[] records = IntStream.range(0, 50)
            .mapToObj(id -> new SimpleRecord(String.valueOf(id).getBytes()))
            .toArray(SimpleRecord[]::new);

        // Given this partition is on leader epoch 72
        int epoch = 72;
        try (UnifiedLog log = createLog(logDir, new LogConfig(new Properties()))) {
            log.assignEpochStartOffset(epoch, records.length);

            // When appending messages as a leader (i.e. assignOffsets = true)
            for (SimpleRecord record : records) {
                log.appendAsLeader(MemoryRecords.withRecords(Compression.NONE, record), epoch);
            }

            // Then leader epoch should be set on messages
            for (int i = 0; i < records.length; i++) {
                FetchDataInfo read = log.read(i, 1, FetchIsolation.LOG_END, true);
                RecordBatch batch = read.records.batches().iterator().next();
                assertEquals(epoch, batch.partitionLeaderEpoch(), "Should have set leader epoch");
            }
        }
    }

    @Test
    public void followerShouldSaveEpochInformationFromReplicatedMessagesToTheEpochCache() throws IOException {
        int[] messageIds = IntStream.range(0, 50).toArray();
        SimpleRecord[] records = Arrays.stream(messageIds)
            .mapToObj(id -> new SimpleRecord(String.valueOf(id).getBytes()))
            .toArray(SimpleRecord[]::new);

        //Given each message has an offset & epoch, as msgs from leader would
        Function<Integer, MemoryRecords> recordsForEpoch = i -> {
            MemoryRecords recs = MemoryRecords.withRecords(messageIds[i], Compression.NONE, records[i]);
            recs.batches().forEach(record -> {
                record.setPartitionLeaderEpoch(42);
                record.setLastOffset(i);
            });
            return recs;
        };

        try (UnifiedLog log = createLog(logDir, new LogConfig(new Properties()))) {
            // Given each message has an offset & epoch, as msgs from leader would
            for (int i = 0; i < records.length; i++) {
                log.appendAsFollower(recordsForEpoch.apply(i), i);
            }

            assertEquals(Optional.of(42), log.latestEpoch());
        }
    }

    @Test
    public void shouldTruncateLeaderEpochsWhenDeletingSegments() throws IOException {
        Supplier<MemoryRecords>  records = () -> singletonRecords("test".getBytes());
        LogConfig config = new LogTestUtils.LogConfigBuilder()
                .segmentBytes(records.get().sizeInBytes() * 5)
                .retentionBytes(records.get().sizeInBytes() * 10L)
                .build();

        log = createLog(logDir, config);
        LeaderEpochFileCache cache = epochCache(log);

        // Given three segments of 5 messages each
        for (int i = 0; i < 15; i++) {
            log.appendAsLeader(records.get(), 0);
        }

        // Given epochs
        cache.assign(0, 0);
        cache.assign(1, 5);
        cache.assign(2, 10);

        // When first segment is removed
        log.updateHighWatermark(log.logEndOffset());
        assertTrue(log.deleteOldSegments() > 0, "At least one segment should be deleted");

        //The oldest epoch entry should have been removed
        assertEquals(List.of(new EpochEntry(1, 5), new EpochEntry(2, 10)), cache.epochEntries());
    }

    @Test
    public void shouldUpdateOffsetForLeaderEpochsWhenDeletingSegments() throws IOException {
        Supplier<MemoryRecords> records = () -> singletonRecords("test".getBytes());
        LogConfig config = new LogTestUtils.LogConfigBuilder()
                .segmentBytes(records.get().sizeInBytes() * 5)
                .retentionBytes(records.get().sizeInBytes() * 10L)
                .build();

        log = createLog(logDir, config);
        LeaderEpochFileCache cache = epochCache(log);

        // Given three segments of 5 messages each
        for (int i = 0; i < 15; i++) {
            log.appendAsLeader(records.get(), 0);
        }

        // Given epochs
        cache.assign(0, 0);
        cache.assign(1, 7);
        cache.assign(2, 10);

        // When first segment removed (up to offset 5)
        log.updateHighWatermark(log.logEndOffset());
        assertTrue(log.deleteOldSegments() > 0, "At least one segment should be deleted");

        //The first entry should have gone from (0,0) => (0,5)
        assertEquals(List.of(new EpochEntry(0, 5), new EpochEntry(1, 7), new EpochEntry(2, 10)), cache.epochEntries());
    }

    @Test
    public void shouldTruncateLeaderEpochCheckpointFileWhenTruncatingLog() throws IOException {
        Supplier<MemoryRecords> records = () -> records(List.of(new SimpleRecord("value".getBytes())), 0, 0);
        LogConfig config = new LogTestUtils.LogConfigBuilder()
                .segmentBytes(10 * records.get().sizeInBytes())
                .build();
        log = createLog(logDir, config);
        LeaderEpochFileCache cache = epochCache(log);

        //Given 2 segments, 10 messages per segment
        append(0, 0, 10);
        append(1, 10, 6);
        append(2, 16, 4);

        assertEquals(2, log.numberOfSegments());
        assertEquals(20, log.logEndOffset());

        // When truncate to LEO (no op)
        log.truncateTo(log.logEndOffset());
        // Then no change
        assertEquals(3, cache.epochEntries().size());

        // When truncate
        log.truncateTo(11);
        // Then no change
        assertEquals(2, cache.epochEntries().size());

        // When truncate
        log.truncateTo(10);
        assertEquals(1, cache.epochEntries().size());

        // When truncate all
        log.truncateTo(0);
        assertEquals(0, cache.epochEntries().size());
    }

    @Test
    public void shouldDeleteSizeBasedSegments() throws IOException {
        Supplier<MemoryRecords> records = () -> singletonRecords("test".getBytes());
        LogConfig config = new LogTestUtils.LogConfigBuilder()
                .segmentBytes(records.get().sizeInBytes() * 5)
                .retentionBytes(records.get().sizeInBytes() * 10L)
                .build();
        log = createLog(logDir, config);

        // append some messages to create some segments
        for (int i = 0; i < 15; i++) {
            log.appendAsLeader(records.get(), 0);
        }

        log.updateHighWatermark(log.logEndOffset());
        assertTrue(log.deleteOldSegments() > 0, "At least one segment should be deleted");
        assertEquals(2, log.numberOfSegments(), "should have 2 segments");
    }

    @Test
    public void shouldNotDeleteSizeBasedSegmentsWhenUnderRetentionSize() throws IOException {
        Supplier<MemoryRecords> records = () -> singletonRecords("test".getBytes());
        LogConfig config = new LogTestUtils.LogConfigBuilder()
                .segmentBytes(records.get().sizeInBytes() * 5)
                .retentionBytes(records.get().sizeInBytes() * 15L)
                .build();

        log = createLog(logDir, config);

        // append some messages to create some segments
        for (int i = 0; i < 15; i++) {
            log.appendAsLeader(records.get(), 0);
        }

        log.updateHighWatermark(log.logEndOffset());
        assertEquals(0, log.deleteOldSegments());
        assertEquals(3, log.numberOfSegments(), "should have 3 segments");
    }

    @Test
    public void shouldDeleteTimeBasedSegmentsReadyToBeDeleted() throws IOException {
        Supplier<MemoryRecords> records = () -> singletonRecords("test".getBytes(), 10L);
        LogConfig config = new LogTestUtils.LogConfigBuilder()
                .segmentBytes(records.get().sizeInBytes() * 15)
                .retentionMs(10000L)
                .build();
        log = createLog(logDir, config);

        // append some messages to create some segments
        for (int i = 0; i < 15; i++) {
            log.appendAsLeader(records.get(), 0);
        }

        log.updateHighWatermark(log.logEndOffset());
        assertTrue(log.deleteOldSegments() > 0, "At least one segment should be deleted");
        assertEquals(1, log.numberOfSegments(), "There should be 1 segment remaining");
    }

    @Test
    public void shouldNotDeleteTimeBasedSegmentsWhenNoneReadyToBeDeleted() throws IOException {
        Supplier<MemoryRecords> records = () -> singletonRecords("test".getBytes(), mockTime.milliseconds());
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder()
                .segmentBytes(records.get().sizeInBytes() * 5)
                .retentionMs(10000000)
                .build();
        log = createLog(logDir, logConfig);

        // append some messages to create some segments
        for (int i = 0; i < 15; i++) {
            log.appendAsLeader(records.get(), 0);
        }

        log.updateHighWatermark(log.logEndOffset());
        assertEquals(0, log.deleteOldSegments());
        assertEquals(3, log.numberOfSegments(), "There should be 3 segments remaining");
    }

    @Test
    public void shouldNotDeleteSegmentsWhenPolicyDoesNotIncludeDelete() throws IOException {
        Supplier<MemoryRecords> records = () -> singletonRecords("test".getBytes(), "test".getBytes(), 10L);
        LogConfig config = new LogTestUtils.LogConfigBuilder()
                .segmentBytes(records.get().sizeInBytes() * 5)
                .retentionMs(10000)
                .cleanupPolicy("compact")
                .build();
        log = createLog(logDir, config);

        // append some messages to create some segments
        for (int i = 0; i < 15; i++) {
            log.appendAsLeader(records.get(), 0);
        }

        // mark the oldest segment as older the retention.ms
        log.logSegments().iterator().next().setLastModified(mockTime.milliseconds() - 20000);

        int segments = log.numberOfSegments();
        log.updateHighWatermark(log.logEndOffset());
        assertEquals(0, log.deleteOldSegments());
        assertEquals(segments, log.numberOfSegments(), "There should be 3 segments remaining");
    }

    @Test
    public void shouldDeleteSegmentsReadyToBeDeletedWhenCleanupPolicyIsCompactAndDelete() throws IOException {
        Supplier<MemoryRecords> records = () -> singletonRecords("test".getBytes(), "test".getBytes(), 10L);
        LogConfig config = new LogTestUtils.LogConfigBuilder()
                .segmentBytes(records.get().sizeInBytes() * 5)
                .retentionBytes(records.get().sizeInBytes() * 10L)
                .cleanupPolicy("compact, delete")
                .build();

        log = createLog(logDir, config);

        // append some messages to create some segments
        for (int i = 0; i < 15; i++) {
            log.appendAsLeader(records.get(), 0);
        }

        log.updateHighWatermark(log.logEndOffset());
        assertTrue(log.deleteOldSegments() > 0, "At least one segment should be deleted");
        assertEquals(1, log.numberOfSegments(), "There should be 1 segment remaining");
    }

    @Test
    public void shouldDeleteLocalLogSegmentsWhenPolicyIsEmptyWithSizeRetention() throws IOException {
        Supplier<MemoryRecords> records = () -> singletonRecords("test".getBytes(), "test".getBytes(), 10L);
        int recordSize = records.get().sizeInBytes();
        LogConfig config = new LogTestUtils.LogConfigBuilder()
                .segmentBytes(recordSize * 2)
                .retentionBytes(recordSize / 2)
                .cleanupPolicy("")
                .remoteLogStorageEnable(true)
                .build();
        log = createLog(logDir, config, true);

        for (int i = 0; i < 10; i++) {
            log.appendAsLeader(records.get(), 0);
        }

        int segmentsBefore = log.numberOfSegments();
        log.updateHighWatermark(log.logEndOffset());
        log.updateHighestOffsetInRemoteStorage(log.logEndOffset() - 1);
        int deletedSegments = log.deleteOldSegments();

        assertTrue(log.numberOfSegments() < segmentsBefore, "Some segments should be deleted due to size retention");
        assertTrue(deletedSegments > 0, "At least one segment should be deleted");
    }

    @Test
    public void onlyLocalLogSegmentsExcludeCopiedBoundarySegment() throws IOException {
        Supplier<MemoryRecords> records = () -> singletonRecords("test".getBytes(), "test".getBytes(), mockTime.milliseconds());
        LogConfig config = new LogTestUtils.LogConfigBuilder()
                .remoteLogStorageEnable(true)
                .build();
        log = createLog(logDir, config, true);

        // Build single-record segments: closed segments at base-offsets 0, 1 and 2 (each with
        // end-offset == base-offset), plus an empty active segment at base-offset 3.
        for (int i = 0; i < 3; i++) {
            log.appendAsLeader(records.get(), 0);
            log.roll();
        }
        assertEquals(3L, log.logEndOffset());
        assertEquals(4, log.numberOfSegments());

        // Nothing copied yet (highestOffsetInRemoteStorage == -1): every segment is local-only.
        assertEquals(4L, log.onlyLocalLogSegmentsCount());

        // Segments up to offset 1 copied. The closed single-record segment at base-offset 2 is
        // genuinely uncopied, so it is counted alongside the active segment => lag 1.
        log.updateHighestOffsetInRemoteStorage(1L);
        assertEquals(2L, log.onlyLocalLogSegmentsCount());

        // Every closed segment is now copied; highestOffsetInRemoteStorage == base-offset of the last
        // (single-record) segment. Only the empty active segment remains local-only => lag must be 0.
        // With the previous ">=" comparison the copied boundary segment was still counted, giving 1.
        log.updateHighestOffsetInRemoteStorage(2L);
        assertEquals(1L, log.onlyLocalLogSegmentsCount());
        assertEquals(log.activeSegment().size(), log.onlyLocalLogSegmentsSize());

        // Two closed segments of two records each plus an empty active segment
        for (int seg = 0; seg < 2; seg++) {
            log.appendAsLeader(records.get(), 0);
            log.appendAsLeader(records.get(), 0);
            log.roll();
        }
        assertEquals(7L, log.logEndOffset());
        // segments 0 - 2 contain 1 record each and seg 3 - 4 contain 2 records each, and the active segment is empty.
        assertEquals(6, log.numberOfSegments());

        log.updateHighestOffsetInRemoteStorage(4L);
        assertEquals(2L, log.onlyLocalLogSegmentsCount());

        // Both closed segments copied: only the active segment is local-only => lag 0.
        log.updateHighestOffsetInRemoteStorage(6L);
        assertEquals(1L, log.onlyLocalLogSegmentsCount());
    }

    @Test
    public void shouldDeleteLocalLogSegmentsWhenPolicyIsEmptyWithMsRetention() throws IOException {
        long oldTimestamp = mockTime.milliseconds() - 20000;
        Supplier<MemoryRecords> oldRecords = () -> singletonRecords("test".getBytes(), "test".getBytes(), oldTimestamp);
        int recordSize = oldRecords.get().sizeInBytes();
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder()
                .segmentBytes(recordSize * 2)
                .localRetentionMs(5000)
                .cleanupPolicy("")
                .remoteLogStorageEnable(true)
                .build();
        log = createLog(logDir, logConfig, true);

        for (int i = 0; i < 10; i++) {
            log.appendAsLeader(oldRecords.get(), 0);
        }

        Supplier<MemoryRecords> newRecords = () -> singletonRecords("test".getBytes(), "test".getBytes(), mockTime.milliseconds());
        for (int i = 0; i < 5; i++) {
            log.appendAsLeader(newRecords.get(), 0);
        }

        int segmentsBefore = log.numberOfSegments();

        log.updateHighWatermark(log.logEndOffset());
        log.updateHighestOffsetInRemoteStorage(log.logEndOffset() - 1);
        int deletedSegments = log.deleteOldSegments();

        assertTrue(log.numberOfSegments() < segmentsBefore, "Some segments should be deleted due to time retention");
        assertTrue(deletedSegments > 0, "At least one segment should be deleted");
    }

    @Test
    public void shouldDeleteLocalLogSegmentsWithFutureTimestampBasedOnLastModifiedTime() throws IOException {
        long futureTimestamp = mockTime.milliseconds() + 60_000;
        Supplier<MemoryRecords> futureRecords = () -> singletonRecords("test".getBytes(), "test".getBytes(), futureTimestamp);
        int recordSize = futureRecords.get().sizeInBytes();
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder()
                .segmentBytes(recordSize * 2)
                .localRetentionMs(5000)
                .cleanupPolicy("")
                .remoteLogStorageEnable(true)
                .build();
        log = createLog(logDir, logConfig, true);

        for (int i = 0; i < 10; i++) {
            log.appendAsLeader(futureRecords.get(), 0);
        }

        // Age the segments' lastModified time past the local retention so they become eligible for deletion,
        // even though their record timestamps are in the future.
        for (LogSegment segment : log.logSegments()) {
            segment.setLastModified(mockTime.milliseconds() - 20000);
        }

        int segmentsBefore = log.numberOfSegments();
        log.updateHighWatermark(log.logEndOffset());
        log.updateHighestOffsetInRemoteStorage(log.logEndOffset() - 1);
        int deletedSegments = log.deleteOldSegments();

        assertTrue(log.numberOfSegments() < segmentsBefore, "Segments with future timestamps should be deleted based on lastModified time");
        assertTrue(deletedSegments > 0, "At least one segment should be deleted");
    }

    @Test
    public void shouldNotDeleteLocalLogSegmentsWithFutureTimestampWhenLastModifiedWithinRetention() throws IOException {
        long futureTimestamp = mockTime.milliseconds() + 60_000;
        Supplier<MemoryRecords> futureRecords = () -> singletonRecords("test".getBytes(), "test".getBytes(), futureTimestamp);
        int recordSize = futureRecords.get().sizeInBytes();
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder()
                .segmentBytes(recordSize * 2)
                .localRetentionMs(5000)
                .cleanupPolicy("")
                .remoteLogStorageEnable(true)
                .build();
        log = createLog(logDir, logConfig, true);

        for (int i = 0; i < 10; i++) {
            log.appendAsLeader(futureRecords.get(), 0);
        }

        int segmentsBefore = log.numberOfSegments();
        log.updateHighWatermark(log.logEndOffset());
        log.updateHighestOffsetInRemoteStorage(log.logEndOffset() - 1);

        assertEquals(0, log.deleteOldSegments(), "Segments should be retained when lastModified time is within local retention");
        assertEquals(segmentsBefore, log.numberOfSegments());
    }

    @Test
    public void testLogDeletionAfterDeleteRecords() throws IOException {
        Supplier<MemoryRecords> records = () -> singletonRecords("test".getBytes());
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder()
                .segmentBytes(records.get().sizeInBytes() * 5)
                .build();
        log = createLog(logDir, logConfig);

        for (int i = 0; i < 15; i++) {
            log.appendAsLeader(records.get(), 0);
        }
        assertEquals(3, log.numberOfSegments());
        assertEquals(0, log.logStartOffset());
        log.updateHighWatermark(log.logEndOffset());

        // The logStartOffset at the first segment so we did not delete it.
        log.maybeIncrementLogStartOffset(1, LogStartOffsetIncrementReason.ClientRecordDeletion);
        assertEquals(0, log.deleteOldSegments());
        assertEquals(3, log.numberOfSegments());
        assertEquals(1, log.logStartOffset());

        log.maybeIncrementLogStartOffset(6, LogStartOffsetIncrementReason.ClientRecordDeletion);
        assertTrue(log.deleteOldSegments() > 0, "At least one segment should be deleted");
        assertEquals(2, log.numberOfSegments());
        assertEquals(6, log.logStartOffset());

        log.maybeIncrementLogStartOffset(15, LogStartOffsetIncrementReason.ClientRecordDeletion);
        assertTrue(log.deleteOldSegments() > 0, "At least one segment should be deleted");
        assertEquals(1, log.numberOfSegments());
        assertEquals(15, log.logStartOffset());
    }

    @Test
    public void testLogDeletionAfterClose() throws IOException {
        Supplier<MemoryRecords> records = () -> singletonRecords("test".getBytes(), mockTime.milliseconds() - 1000);
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder()
                .segmentBytes(records.get().sizeInBytes() * 5)
                .segmentIndexBytes(1000)
                .retentionMs(999)
                .build();
        log = createLog(logDir, logConfig);
        // avoid close after test because it is closed in this test
        logsToClose.remove(log);

        // append some messages to create some segments
        log.appendAsLeader(records.get(), 0);

        assertEquals(1, log.numberOfSegments(), "The deleted segments should be gone.");
        assertEquals(1, epochCache(log).epochEntries().size(), "Epoch entries should have gone.");

        log.close();
        log.delete();
        assertEquals(0, log.numberOfSegments());
        assertEquals(0, epochCache(log).epochEntries().size(), "Epoch entries should have gone.");
    }

    @Test
    public void testDeleteOldSegments() throws IOException {
        Supplier<MemoryRecords> records = () -> singletonRecords("test".getBytes(), mockTime.milliseconds() - 1000);
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder()
                .segmentBytes(records.get().sizeInBytes() * 5)
                .segmentIndexBytes(1000)
                .retentionMs(999)
                .build();
        log = createLog(logDir, logConfig);
        // avoid close after test because it is closed in this test
        logsToClose.remove(log);

        // append some messages to create some segments
        for (int i = 0; i < 100; i++) {
            log.appendAsLeader(records.get(), 0);
        }

        log.assignEpochStartOffset(0, 40);
        log.assignEpochStartOffset(1, 90);

        // segments are not eligible for deletion if no high watermark has been set
        int numSegments = log.numberOfSegments();
        assertEquals(0, log.deleteOldSegments());
        assertEquals(numSegments, log.numberOfSegments());
        assertEquals(0L, log.logStartOffset());

        // only segments with offset before the current high watermark are eligible for deletion
        for (long hw = 25; hw <= 30; hw++) {
            log.updateHighWatermark(hw);
            log.deleteOldSegments();
            assertTrue(log.logStartOffset() <= hw);
            long finalHw = hw;
            log.logSegments().forEach(segment -> {
                FetchDataInfo segmentFetchInfo;
                try {
                    segmentFetchInfo = segment.read(segment.baseOffset(), Integer.MAX_VALUE);
                } catch (IOException e) {
                    throw new RuntimeException(e);
                }
                Optional<RecordBatch> lastBatch = Optional.empty();
                for (RecordBatch batch : segmentFetchInfo.records.batches()) {
                    lastBatch = Optional.of(batch);
                }
                lastBatch.ifPresent(batch -> assertTrue(batch.lastOffset() >= finalHw));
            });
        }

        log.updateHighWatermark(log.logEndOffset());
        assertTrue(log.deleteOldSegments() > 0, "At least one segment should be deleted");
        assertEquals(1, log.numberOfSegments(), "The deleted segments should be gone.");
        assertEquals(1, epochCache(log).epochEntries().size(), "Epoch entries should have gone.");
        assertEquals(new EpochEntry(1, 100), epochCache(log).epochEntries().get(0), "Epoch entry should be the latest epoch and the leo.");

        for (int i = 0; i < 100; i++) {
            log.appendAsLeader(records.get(), 0);
        }

        log.delete();
        assertEquals(0, log.numberOfSegments(), "The number of segments should be 0");
        assertEquals(0, log.deleteOldSegments(), "The number of deleted segments should be zero.");
        assertEquals(0, epochCache(log).epochEntries().size(), "Epoch entries should have gone.");
    }

    @Test
    public void shouldDeleteStartOffsetBreachedSegmentsWhenPolicyDoesNotIncludeDelete() throws IOException {
        Supplier<MemoryRecords> records = () -> singletonRecords("test".getBytes(), "test".getBytes(), 10L);
        int recordsPerSegment = 5;
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder()
                .segmentBytes(records.get().sizeInBytes() * recordsPerSegment)
                .segmentIndexBytes(1000)
                .cleanupPolicy("compact")
                .build();
        log = createLog(logDir, logConfig);

        // append some messages to create some segments
        for (int i = 0; i < 15; i++) {
            log.appendAsLeader(records.get(), 0);
        }

        assertEquals(3, log.numberOfSegments());
        log.updateHighWatermark(log.logEndOffset());
        log.maybeIncrementLogStartOffset(recordsPerSegment, LogStartOffsetIncrementReason.ClientRecordDeletion);

        // The first segment, which is entirely before the log start offset, should be deleted
        // Of the remaining the segments, the first can overlap the log start offset and the rest must have a base offset
        // greater than the start offset.
        log.updateHighWatermark(log.logEndOffset());
        assertTrue(log.deleteOldSegments() > 0, "At least one segment should be deleted");
        assertEquals(2, log.numberOfSegments(), "There should be 2 segments remaining");
        assertTrue(log.logSegments().iterator().next().baseOffset() <= log.logStartOffset());
        log.logSegments().forEach(segment -> {
            if (log.logSegments().iterator().next() != segment) {
                assertTrue(segment.baseOffset() > log.logStartOffset());
            }
        });
    }

    @Test
    public void testFirstUnstableOffsetNoTransactionalData() throws IOException {
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder()
                .segmentBytes(5 * ONE_MB)
                .build();
        log = createLog(logDir, logConfig);

        MemoryRecords records = MemoryRecords.withRecords(Compression.NONE,
            new SimpleRecord("foo".getBytes()),
            new SimpleRecord("bar".getBytes()),
            new SimpleRecord("baz".getBytes()));

        log.appendAsLeader(records, 0);
        assertEquals(Optional.empty(), log.firstUnstableOffset());
    }

    @Test
    public void testFirstUnstableOffsetWithTransactionalData() throws IOException {
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder()
                .segmentBytes(5 * ONE_MB)
                .build();
        log = createLog(logDir, logConfig);

        long pid = 137L;
        short epoch = 5;
        int seq = 0;

        // add some transactional records
        MemoryRecords records = MemoryRecords.withTransactionalRecords(
                Compression.NONE, pid, epoch, seq,
                new SimpleRecord("foo".getBytes()),
                new SimpleRecord("bar".getBytes()),
                new SimpleRecord("baz".getBytes()));

        LogAppendInfo firstAppendInfo = log.appendAsLeader(records, 0);
        assertEquals(Optional.of(firstAppendInfo.firstOffset()), log.firstUnstableOffset());

        // add more transactional records
        seq += 3;
        log.appendAsLeader(MemoryRecords.withTransactionalRecords(Compression.NONE, pid, epoch, seq,
            new SimpleRecord("blah".getBytes())), 0);
        assertEquals(Optional.of(firstAppendInfo.firstOffset()), log.firstUnstableOffset());

        // now transaction is committed
        LogAppendInfo commitAppendInfo = LogTestUtils.appendEndTxnMarkerAsLeader(log, pid, epoch,
                ControlRecordType.COMMIT, mockTime.milliseconds(), 0, 0, TransactionVersion.TV_0.featureLevel());

        // first unstable offset is not updated until the high watermark is advanced
        assertEquals(Optional.of(firstAppendInfo.firstOffset()), log.firstUnstableOffset());
        log.updateHighWatermark(commitAppendInfo.lastOffset() + 1);

        // now there should be no first unstable offset
        assertEquals(Optional.empty(), log.firstUnstableOffset());
    }

    @Test
    public void testHighWatermarkMetadataUpdatedAfterSegmentRoll() throws IOException {
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder().segmentBytes(ONE_MB).build();
        UnifiedLog log = createLog(logDir, logConfig);

        MemoryRecords records = LogTestUtils.records(List.of(
                new SimpleRecord(mockTime.milliseconds(), "a".getBytes(), "value".getBytes()),
                new SimpleRecord(mockTime.milliseconds(), "b".getBytes(), "value".getBytes()),
                new SimpleRecord(mockTime.milliseconds(), "c".getBytes(), "value".getBytes())
        ));

        log.appendAsLeader(records, 0);
        assertFetchSizeAndOffsets(log, 0L, 0, List.of());

        log.maybeIncrementHighWatermark(log.logEndOffsetMetadata());
        assertFetchSizeAndOffsets(log, 0L, records.sizeInBytes(), List.of(0L, 1L, 2L));

        log.roll();
        assertFetchSizeAndOffsets(log, 0L, records.sizeInBytes(), List.of(0L, 1L, 2L));

        log.appendAsLeader(records, 0);
        assertFetchSizeAndOffsets(log, 3L, 0, List.of());
    }

    private void assertFetchSizeAndOffsets(UnifiedLog log, long fetchOffset, int expectedSize, List<Long> expectedOffsets) throws IOException {
        FetchDataInfo readInfo = log.read(
                fetchOffset,
                2048,
                FetchIsolation.HIGH_WATERMARK,
                false);
        assertEquals(expectedSize, readInfo.records.sizeInBytes());
        List<Long> actualOffsets = new ArrayList<>();
        TestUtils.records(readInfo.records).forEach(record -> actualOffsets.add(record.offset()));
        assertEquals(expectedOffsets, actualOffsets);
    }

    @Test
    public void testAppendAsLeaderWithRaftLeader() throws IOException {
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder().segmentBytes(ONE_MB).build();
        UnifiedLog log = createLog(logDir, logConfig);
        int leaderEpoch = 0;

        Function<Long, MemoryRecords> records = offset -> LogTestUtils.records(List.of(
                new SimpleRecord(mockTime.milliseconds(), "a".getBytes(), "value".getBytes()),
                new SimpleRecord(mockTime.milliseconds(), "b".getBytes(), "value".getBytes()),
                new SimpleRecord(mockTime.milliseconds(), "c".getBytes(), "value".getBytes())
        ), RecordBatch.CURRENT_MAGIC_VALUE, Compression.NONE, RecordBatch.NO_PRODUCER_ID, RecordBatch.NO_PRODUCER_EPOCH, RecordBatch.NO_SEQUENCE, offset, leaderEpoch);

        log.appendAsLeader(records.apply(0L), leaderEpoch, AppendOrigin.RAFT_LEADER);
        assertEquals(0, log.logStartOffset());
        assertEquals(3L, log.logEndOffset());

        // Since raft leader is responsible for assigning offsets, and the LogValidator is bypassed from the performance perspective,
        // so the first offset of the MemoryRecords to be appended should equal to the next offset in the log
        assertThrows(UnexpectedAppendOffsetException.class, () -> log.appendAsLeader(records.apply(1L), leaderEpoch, AppendOrigin.RAFT_LEADER));

        // When the first offset of the MemoryRecords to be appended equals to the next offset in the log, append will succeed
        log.appendAsLeader(records.apply(3L), leaderEpoch, AppendOrigin.RAFT_LEADER);
        assertEquals(6, log.logEndOffset());
    }

    @Test
    public void testAppendInfoFirstOffset() throws IOException {
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder().segmentBytes(ONE_MB).build();
        UnifiedLog log = createLog(logDir, logConfig);

        List<SimpleRecord> simpleRecords = List.of(
                new SimpleRecord(mockTime.milliseconds(), "a".getBytes(), "value".getBytes()),
                new SimpleRecord(mockTime.milliseconds(), "b".getBytes(), "value".getBytes()),
                new SimpleRecord(mockTime.milliseconds(), "c".getBytes(), "value".getBytes())
        );

        MemoryRecords records = LogTestUtils.records(simpleRecords);

        LogAppendInfo firstAppendInfo = log.appendAsLeader(records, 0);
        assertEquals(0, firstAppendInfo.firstOffset());

        LogAppendInfo secondAppendInfo = log.appendAsLeader(
                LogTestUtils.records(simpleRecords),
                0
        );
        assertEquals(simpleRecords.size(), secondAppendInfo.firstOffset());

        log.roll();
        LogAppendInfo afterRollAppendInfo =  log.appendAsLeader(LogTestUtils.records(simpleRecords), 0);
        assertEquals(simpleRecords.size() * 2, afterRollAppendInfo.firstOffset());
    }

    @Test
    public void testTruncateBelowFirstUnstableOffset() throws IOException {
        testTruncateBelowFirstUnstableOffset(UnifiedLog::truncateTo);
    }

    @Test
    public void testTruncateFullyAndStartBelowFirstUnstableOffset() throws IOException {
        testTruncateBelowFirstUnstableOffset((log, targetOffset) -> log.truncateFullyAndStartAt(targetOffset, Optional.empty()));
    }

    @Test
    public void testTruncateFullyAndStart() throws IOException {
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder().segmentBytes(ONE_MB).build();
        UnifiedLog log = createLog(logDir, logConfig);
        long producerId = 17L;
        short producerEpoch = 10;
        int sequence = 0;

        log.appendAsLeader(LogTestUtils.records(List.of(
                new SimpleRecord("0".getBytes()),
                new SimpleRecord("1".getBytes()),
                new SimpleRecord("2".getBytes())
        )), 0);
        log.appendAsLeader(MemoryRecords.withTransactionalRecords(
                Compression.NONE,
                producerId,
                producerEpoch,
                sequence,
                new SimpleRecord("3".getBytes()),
                new SimpleRecord("4".getBytes())
        ), 0);
        assertEquals(Optional.of(3L), log.firstUnstableOffset());

        // We close and reopen the log to ensure that the first unstable offset segment
        // position will be undefined when we truncate the log.
        log.close();

        UnifiedLog reopened = createLog(logDir, logConfig);
        assertEquals(Optional.of(new LogOffsetMetadata(3L)), reopened.producerStateManager().firstUnstableOffset());

        reopened.truncateFullyAndStartAt(2L, Optional.of(1L));
        assertEquals(Optional.empty(), reopened.firstUnstableOffset());
        assertEquals(Map.of(), reopened.producerStateManager().activeProducers());
        assertEquals(1L, reopened.logStartOffset());
        assertEquals(2L, reopened.logEndOffset());
    }

    private void testTruncateBelowFirstUnstableOffset(BiConsumer<UnifiedLog, Long> truncateFunc) throws IOException {
        // Verify that truncation below the first unstable offset correctly
        // resets the producer state. Specifically we are testing the case when
        // the segment position of the first unstable offset is unknown.
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder().segmentBytes(ONE_MB).build();
        UnifiedLog log = createLog(logDir, logConfig);
        long producerId = 17L;
        short producerEpoch = 10;
        int sequence = 0;

        log.appendAsLeader(LogTestUtils.records(List.of(
                new SimpleRecord("0".getBytes()),
                new SimpleRecord("1".getBytes()),
                new SimpleRecord("2".getBytes())
        )), 0);
        log.appendAsLeader(MemoryRecords.withTransactionalRecords(
                Compression.NONE,
                producerId,
                producerEpoch,
                sequence,
                new SimpleRecord("3".getBytes()),
                new SimpleRecord("4".getBytes())
        ), 0);
        assertEquals(Optional.of(3L), log.firstUnstableOffset());

        // We close and reopen the log to ensure that the first unstable offset segment
        // position will be undefined when we truncate the log.
        log.close();

        UnifiedLog reopened = createLog(logDir, logConfig);
        assertEquals(Optional.of(new LogOffsetMetadata(3L)), reopened.producerStateManager().firstUnstableOffset());

        truncateFunc.accept(reopened, 0L);
        assertEquals(Optional.empty(), reopened.firstUnstableOffset());
        assertEquals(Map.of(), reopened.producerStateManager().activeProducers());
    }

    @Test
    public void testHighWatermarkMaintenance() throws IOException {
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder().segmentBytes(ONE_MB).build();
        UnifiedLog log = createLog(logDir, logConfig);
        int leaderEpoch = 0;

        Function<Long, MemoryRecords> records = offset -> LogTestUtils.records(List.of(
                new SimpleRecord(mockTime.milliseconds(), "a".getBytes(), "value".getBytes()),
                new SimpleRecord(mockTime.milliseconds(), "b".getBytes(), "value".getBytes()),
                new SimpleRecord(mockTime.milliseconds(), "c".getBytes(), "value".getBytes())
        ), RecordBatch.CURRENT_MAGIC_VALUE, Compression.NONE, RecordBatch.NO_PRODUCER_ID, RecordBatch.NO_PRODUCER_EPOCH, RecordBatch.NO_SEQUENCE, offset, leaderEpoch);

        // High watermark initialized to 0
        assertHighWatermark(log, 0L);

        // High watermark not changed by append
        log.appendAsLeader(records.apply(0L), leaderEpoch);
        assertHighWatermark(log, 0L);

        // Update high watermark as leader
        log.maybeIncrementHighWatermark(new LogOffsetMetadata(1L));
        assertHighWatermark(log, 1L);

        // Cannot update past the log end offset
        log.updateHighWatermark(5L);
        assertHighWatermark(log, 3L);

        // Update high watermark as follower
        log.appendAsFollower(records.apply(3L), leaderEpoch);
        log.updateHighWatermark(6L);
        assertHighWatermark(log, 6L);

        // High watermark should be adjusted by truncation
        log.truncateTo(3L);
        assertHighWatermark(log, 3L);

        log.appendAsLeader(records.apply(0L), 0);
        assertHighWatermark(log, 3L);
        assertEquals(6L, log.logEndOffset());
        assertEquals(0L, log.logStartOffset());

        // Full truncation should also reset high watermark
        log.truncateFullyAndStartAt(4L, Optional.empty());
        assertEquals(4L, log.logEndOffset());
        assertEquals(4L, log.logStartOffset());
        assertHighWatermark(log, 4L);
    }

    private void assertHighWatermark(UnifiedLog log, long offset) throws IOException {
        assertEquals(offset, log.highWatermark());
        assertValidLogOffsetMetadata(log, log.fetchOffsetSnapshot().highWatermark());
    }

    private void assertNonEmptyFetch(UnifiedLog log, long offset, FetchIsolation isolation, long batchBaseOffset) throws IOException {
        FetchDataInfo readInfo = log.read(offset, Integer.MAX_VALUE, isolation, true);

        assertFalse(readInfo.firstEntryIncomplete);
        assertTrue(readInfo.records.sizeInBytes() > 0);

        long upperBoundOffset = switch (isolation) {
            case LOG_END -> log.logEndOffset();
            case HIGH_WATERMARK -> log.highWatermark();
            case TXN_COMMITTED -> log.lastStableOffset();
        };

        for (Record record : TestUtils.records(readInfo.records))
            assertTrue(record.offset() < upperBoundOffset);

        assertEquals(batchBaseOffset, readInfo.fetchOffsetMetadata.messageOffset);
        assertValidLogOffsetMetadata(log, readInfo.fetchOffsetMetadata);
    }

    private void assertEmptyFetch(UnifiedLog log, long offset, FetchIsolation isolation, long batchBaseOffset) throws IOException {
        FetchDataInfo readInfo = log.read(offset, Integer.MAX_VALUE, isolation, true);
        assertFalse(readInfo.firstEntryIncomplete);
        assertEquals(0, readInfo.records.sizeInBytes());
        assertEquals(batchBaseOffset, readInfo.fetchOffsetMetadata.messageOffset);
        assertValidLogOffsetMetadata(log, readInfo.fetchOffsetMetadata);
    }

    @Test
    public void testFetchUpToLogEndOffset() throws IOException {
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder().segmentBytes(ONE_MB).build();
        UnifiedLog log = createLog(logDir, logConfig);

        log.appendAsLeader(LogTestUtils.records(List.of(
                new SimpleRecord("0".getBytes()),
                new SimpleRecord("1".getBytes()),
                new SimpleRecord("2".getBytes())
        )), 0);
        log.appendAsLeader(LogTestUtils.records(List.of(
                new SimpleRecord("3".getBytes()),
                new SimpleRecord("4".getBytes())
        )), 0);
        TreeSet<Long> batchBaseOffsets = new TreeSet<>(List.of(0L, 3L, 5L));

        for (long offset = log.logStartOffset(); offset < log.logEndOffset(); offset++) {
            Long batchBaseOffset = batchBaseOffsets.floor(offset);
            assertNotNull(batchBaseOffset);
            assertNonEmptyFetch(log, offset, FetchIsolation.LOG_END, batchBaseOffset);
        }
    }

    @Test
    public void testFetchUpToHighWatermark() throws IOException {
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder().segmentBytes(ONE_MB).build();
        UnifiedLog log = createLog(logDir, logConfig);

        log.appendAsLeader(LogTestUtils.records(List.of(
                new SimpleRecord("0".getBytes()),
                new SimpleRecord("1".getBytes()),
                new SimpleRecord("2".getBytes())
        )), 0);
        log.appendAsLeader(LogTestUtils.records(List.of(
                new SimpleRecord("3".getBytes()),
                new SimpleRecord("4".getBytes())
        )), 0);
        TreeSet<Long> batchBaseOffsets = new TreeSet<>(List.of(0L, 3L, 5L));

        assertHighWatermarkBoundedFetches(log, batchBaseOffsets);

        log.updateHighWatermark(3L);
        assertHighWatermarkBoundedFetches(log, batchBaseOffsets);

        log.updateHighWatermark(5L);
        assertHighWatermarkBoundedFetches(log, batchBaseOffsets);
    }

    private void assertHighWatermarkBoundedFetches(UnifiedLog log, TreeSet<Long> batchBaseOffsets) throws IOException {
        for (long offset = log.logStartOffset(); offset < log.highWatermark(); offset++) {
            Long batchBaseOffset = batchBaseOffsets.floor(offset);
            assertNotNull(batchBaseOffset);
            assertNonEmptyFetch(log, offset, FetchIsolation.HIGH_WATERMARK, batchBaseOffset);
        }

        for (long offset = log.highWatermark(); offset <= log.logEndOffset(); offset++) {
            Long batchBaseOffset = batchBaseOffsets.floor(offset);
            assertNotNull(batchBaseOffset);
            assertEmptyFetch(log, offset, FetchIsolation.HIGH_WATERMARK, batchBaseOffset);
        }
    }

    @Test
    public void testActiveProducers() throws IOException {
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder().segmentBytes(ONE_MB).build();
        UnifiedLog log = createLog(logDir, logConfig);

        // Test transactional producer state (open transaction)
        short producer1Epoch = 5;
        long producerId1 = 1L;
        LogTestUtils.appendTransactionalAsLeader(log, producerId1, producer1Epoch, mockTime).accept(5);
        assertProducerState(
                log,
                producerId1,
                producer1Epoch,
                4,
                Optional.of(0L),
                Optional.empty()
        );

        // Test transactional producer state (closed transaction)
        int coordinatorEpoch = 15;
        LogTestUtils.appendEndTxnMarkerAsLeader(log, producerId1, producer1Epoch, ControlRecordType.COMMIT,
                mockTime.milliseconds(), coordinatorEpoch, 0, TransactionVersion.TV_0.featureLevel());
        assertProducerState(
                log,
                producerId1,
                producer1Epoch,
                4,
                Optional.empty(),
                Optional.of(coordinatorEpoch)
        );

        // Test idempotent producer state
        short producer2Epoch = 5;
        long producerId2 = 2L;
        LogTestUtils.appendIdempotentAsLeader(log, producerId2, producer2Epoch, mockTime, false).accept(3);
        assertProducerState(
                log,
                producerId2,
                producer2Epoch,
                2,
                Optional.empty(),
                Optional.empty()
        );
    }

    private void assertProducerState(
            UnifiedLog log,
            long producerId,
            short producerEpoch,
            int lastSequence,
            Optional<Long> currentTxnStartOffset,
            Optional<Integer> coordinatorEpoch
    ) {
        Optional<DescribeProducersResponseData.ProducerState> producerStateOpt = log.activeProducers().stream().filter(p -> p.producerId() == producerId).findFirst();
        assertTrue(producerStateOpt.isPresent());

        DescribeProducersResponseData.ProducerState producerState = producerStateOpt.get();
        assertEquals(producerEpoch, producerState.producerEpoch());
        assertEquals(lastSequence, producerState.lastSequence());
        assertEquals(currentTxnStartOffset.orElse(-1L), producerState.currentTxnStartOffset());
        assertEquals(coordinatorEpoch.orElse(-1), producerState.coordinatorEpoch());
    }

    @Test
    public void testFetchUpToLastStableOffset() throws IOException {
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder().segmentBytes(ONE_MB).build();
        UnifiedLog log = createLog(logDir, logConfig);
        short epoch = 0;

        long producerId1 = 1L;
        long producerId2 = 2L;

        Consumer<Integer> appendProducer1 = LogTestUtils.appendTransactionalAsLeader(log, producerId1, epoch, mockTime);
        Consumer<Integer> appendProducer2 = LogTestUtils.appendTransactionalAsLeader(log, producerId2, epoch, mockTime);

        appendProducer1.accept(5);
        LogTestUtils.appendNonTransactionalAsLeader(log, 3);
        appendProducer2.accept(2);
        appendProducer1.accept(4);
        LogTestUtils.appendNonTransactionalAsLeader(log, 2);
        appendProducer1.accept(10);

        TreeSet<Long> batchBaseOffsets = new TreeSet<>(List.of(0L, 5L, 8L, 10L, 14L, 16L, 26L, 27L, 28L));

        assertLsoBoundedFetches(log, batchBaseOffsets);

        log.updateHighWatermark(log.logEndOffset());
        assertLsoBoundedFetches(log, batchBaseOffsets);

        LogTestUtils.appendEndTxnMarkerAsLeader(log, producerId1, epoch, ControlRecordType.COMMIT, mockTime.milliseconds(),
                0, 0, TransactionVersion.TV_0.featureLevel());
        assertEquals(0L, log.lastStableOffset());

        log.updateHighWatermark(log.logEndOffset());
        assertEquals(8L, log.lastStableOffset());
        assertLsoBoundedFetches(log, batchBaseOffsets);

        LogTestUtils.appendEndTxnMarkerAsLeader(log, producerId2, epoch, ControlRecordType.ABORT, mockTime.milliseconds(),
                0, 0, TransactionVersion.TV_0.featureLevel());
        assertEquals(8L, log.lastStableOffset());

        log.updateHighWatermark(log.logEndOffset());
        assertEquals(log.logEndOffset(), log.lastStableOffset());
        assertLsoBoundedFetches(log, batchBaseOffsets);
    }

    private void assertLsoBoundedFetches(UnifiedLog log, TreeSet<Long> batchBaseOffsets) throws IOException {
        for (long offset = log.logStartOffset(); offset < log.lastStableOffset(); offset++) {
            Long batchBaseOffset = batchBaseOffsets.floor(offset);
            assertNotNull(batchBaseOffset);
            assertNonEmptyFetch(log, offset, FetchIsolation.TXN_COMMITTED, batchBaseOffset);
        }

        for (long offset = log.lastStableOffset(); offset <= log.logEndOffset(); offset++) {
            Long batchBaseOffset = batchBaseOffsets.floor(offset);
            assertNotNull(batchBaseOffset);
            assertEmptyFetch(log, offset, FetchIsolation.TXN_COMMITTED, batchBaseOffset);
        }
    }

    /**
     * Tests for time based log roll. This test appends messages then changes the time
     * using the mock clock to force the log to roll and checks the number of segments.
     */
    @Test
    public void testTimeBasedLogRollDuringAppend() throws IOException {
        Supplier<MemoryRecords> createRecords = () -> LogTestUtils.records(List.of(new SimpleRecord("test".getBytes())));
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder().segmentMs(ONE_HOUR).build();

        // create a log
        UnifiedLog log = createLog(logDir, logConfig, 0L, 0L, brokerTopicStats, mockTime.scheduler, mockTime,
                new ProducerStateManagerConfig(24 * 60, false), true, Optional.empty(), false);
        assertEquals(1, log.numberOfSegments(), "Log begins with a single empty segment.");
        // Test the segment rolling behavior when messages do not have a timestamp.
        mockTime.sleep(log.config().segmentMs + 1);
        log.appendAsLeader(createRecords.get(), 0);
        assertEquals(1, log.numberOfSegments(), "Log doesn't roll if doing so creates an empty segment.");

        log.appendAsLeader(createRecords.get(), 0);
        assertEquals(2, log.numberOfSegments(), "Log rolls on this append since time has expired.");

        for (int numSegments = 3; numSegments < 5; numSegments++) {
            mockTime.sleep(log.config().segmentMs + 1);
            log.appendAsLeader(createRecords.get(), 0);
            assertEquals(numSegments, log.numberOfSegments(), "Changing time beyond rollMs and appending should create a new segment.");
        }

        // Append a message with timestamp to a segment whose first message do not have a timestamp.
        long timestamp = mockTime.milliseconds() + log.config().segmentMs + 1;
        Supplier<MemoryRecords> recordWithTimestamp = () -> LogTestUtils.records(List.of(new SimpleRecord(timestamp, "test".getBytes())));
        log.appendAsLeader(recordWithTimestamp.get(), 0);
        assertEquals(4, log.numberOfSegments(), "Segment should not have been rolled out because the log rolling should be based on wall clock.");

        // Test the segment rolling behavior when messages have timestamps.
        mockTime.sleep(log.config().segmentMs + 1);
        log.appendAsLeader(recordWithTimestamp.get(), 0);
        assertEquals(5, log.numberOfSegments(), "A new segment should have been rolled out");

        // move the wall clock beyond log rolling time
        mockTime.sleep(log.config().segmentMs + 1);
        log.appendAsLeader(recordWithTimestamp.get(), 0);
        assertEquals(5, log.numberOfSegments(), "Log should not roll because the roll should depend on timestamp of the first message.");

        Supplier<MemoryRecords> recordWithExpiredTimestamp = () -> LogTestUtils.records(List.of(new SimpleRecord(mockTime.milliseconds(), "test".getBytes())));
        log.appendAsLeader(recordWithExpiredTimestamp.get(), 0);
        assertEquals(6, log.numberOfSegments(), "Log should roll because the timestamp in the message should make the log segment expire.");

        int numSegments = log.numberOfSegments();
        mockTime.sleep(log.config().segmentMs + 1);
        log.appendAsLeader(MemoryRecords.withRecords(Compression.NONE), 0);
        assertEquals(numSegments, log.numberOfSegments(), "Appending an empty message set should not roll log even if sufficient time has passed.");
    }

    @Test
    public void testRollSegmentThatAlreadyExists() throws IOException {
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder().segmentMs(ONE_HOUR).build();
        int partitionLeaderEpoch = 0;

        // create a log
        UnifiedLog log = createLog(logDir, logConfig);
        assertEquals(1, log.numberOfSegments(), "Log begins with a single empty segment.");

        // roll active segment with the same base offset of size zero should recreate the segment
        log.roll(Optional.of(0L));
        assertEquals(1, log.numberOfSegments(), "Expect 1 segment after roll() empty segment with base offset.");

        // should be able to append records to active segment
        MemoryRecords records = LogTestUtils.records(
                List.of(new SimpleRecord(mockTime.milliseconds(), "k1".getBytes(), "v1".getBytes())),
                0L, partitionLeaderEpoch);
        log.appendAsFollower(records, partitionLeaderEpoch);
        assertEquals(1, log.numberOfSegments(), "Expect one segment.");
        assertEquals(0L, log.activeSegment().baseOffset());

        // make sure we can append more records
        MemoryRecords records2 = LogTestUtils.records(
                List.of(new SimpleRecord(mockTime.milliseconds() + 10, "k2".getBytes(), "v2".getBytes())),
                1L, partitionLeaderEpoch);
        log.appendAsFollower(records2, partitionLeaderEpoch);

        assertEquals(2, log.logEndOffset(), "Expect two records in the log");
        assertEquals(0, log.read(0, 1, FetchIsolation.LOG_END, true).records.batches().iterator().next().lastOffset());
        assertEquals(1, log.read(1, 1, FetchIsolation.LOG_END, true).records.batches().iterator().next().lastOffset());

        // roll so that active segment is empty
        log.roll();
        assertEquals(2L, log.activeSegment().baseOffset(), "Expect base offset of active segment to be LEO");
        assertEquals(2, log.numberOfSegments(), "Expect two segments.");

        // manually resize offset index to force roll of an empty active segment on next append
        log.activeSegment().offsetIndex().resize(0);
        MemoryRecords records3 = LogTestUtils.records(
                List.of(new SimpleRecord(mockTime.milliseconds() + 12, "k3".getBytes(), "v3".getBytes())),
                2L, partitionLeaderEpoch);
        log.appendAsFollower(records3, partitionLeaderEpoch);
        assertTrue(log.activeSegment().offsetIndex().maxEntries() > 1);
        assertEquals(2, log.read(2, 1, FetchIsolation.LOG_END, true).records.batches().iterator().next().lastOffset());
        assertEquals(2, log.numberOfSegments(), "Expect two segments.");
    }

    @Test
    public void testNonSequentialAppend() throws IOException {
        // create a log
        UnifiedLog log = createLog(logDir, new LogConfig(new Properties()));
        long pid = 1L;
        short epoch = 0;

        MemoryRecords records = LogTestUtils.records(
                List.of(new SimpleRecord(mockTime.milliseconds(), "key".getBytes(), "value".getBytes())),
                pid, epoch, 0, 0L);
        log.appendAsLeader(records, 0);

        MemoryRecords nextRecords = LogTestUtils.records(
                List.of(new SimpleRecord(mockTime.milliseconds(), "key".getBytes(), "value".getBytes())),
                pid, epoch, 2, 0L);
        assertThrows(OutOfOrderSequenceException.class, () -> log.appendAsLeader(nextRecords, 0));
    }

    @Test
    public void testRejectOutOfOrderFirstRequestOnNewlyCreatedLog() throws IOException {
        // KAFKA-15591: A producer with multiple in-flight produce requests on a newly created partition sends
        // request A (sequences 0-3) and request B (sequences 4-5). Because topic creation occurs asynchronously,
        // request A can fail with NOT_LEADER_OR_FOLLOWER briefly because the broker has not yet completed
        // the topic creation, so request B is the first to reach the log. If B were accepted, every retry of A
        // would fail with OUT_OF_ORDER_SEQUENCE_NUMBER until it expires, losing its records.
        UnifiedLog log = createLog(logDir, new LogConfig(new Properties()));
        long pid = 1L;
        short epoch = 0;

        MemoryRecords requestB = LogTestUtils.records(
            List.of(new SimpleRecord("a".getBytes(), "b".getBytes()),
                    new SimpleRecord("a".getBytes(), "b".getBytes())),
            pid, epoch, 4, 0L);
        assertThrows(OutOfOrderSequenceException.class, () -> log.appendAsLeader(requestB, 0));

        MemoryRecords requestA = LogTestUtils.records(
            List.of(new SimpleRecord("a".getBytes(), "b".getBytes()),
                    new SimpleRecord("a".getBytes(), "b".getBytes()),
                    new SimpleRecord("a".getBytes(), "b".getBytes()),
                    new SimpleRecord("a".getBytes(), "b".getBytes())),
            pid, epoch, 0, 0L);
        log.appendAsLeader(requestA, 0);

        log.appendAsLeader(requestB, 0);
        assertEquals(6L, log.logEndOffset());
    }

    @Test
    public void testNonZeroFirstSequenceAcceptedAfterProducerStateExpiration() throws IOException {
        // KAFKA-15591: Once records exist in the log, a producer with no state may start at a non-zero sequence.
        // Its state may have legitimately been lost, such as through producer expiration.
        int producerIdExpirationCheckIntervalMs = 100;
        int producerIdExpirationMs = 200;
        ProducerStateManagerConfig customPSMConfig = new ProducerStateManagerConfig(producerIdExpirationMs, false);

        LogConfig logConfig = new LogTestUtils.LogConfigBuilder().segmentBytes(TEN_KB).build();
        UnifiedLog log = createLog(logDir, logConfig, 0L, 0L, brokerTopicStats,
            mockTime.scheduler, mockTime, customPSMConfig, true, Optional.empty(), false,
            producerIdExpirationCheckIntervalMs);
        long pid = 1L;
        short epoch = 0;

        log.appendAsLeader(LogTestUtils.records(List.of(new SimpleRecord("foo".getBytes())),
            pid, epoch, 0, 0L), 0);
        assertEquals(Set.of(pid), log.activeProducersWithLastSequence().keySet());

        mockTime.sleep(producerIdExpirationMs);
        assertEquals(Set.of(), log.activeProducersWithLastSequence().keySet());

        // The producer continues from sequence 1 with no state, which is accepted because the log is not empty
        log.appendAsLeader(LogTestUtils.records(List.of(new SimpleRecord("foo".getBytes())),
            pid, epoch, 1, 0L), 0);
        assertEquals(2L, log.logEndOffset());
    }

    @Test
    public void testTruncateToEndOffsetClearsEpochCache() throws IOException {
        UnifiedLog log = createLog(logDir, new LogConfig(new Properties()));

        // Seed some initial data in the log
        MemoryRecords records = LogTestUtils.records(List.of(new SimpleRecord("a".getBytes()), new SimpleRecord("b".getBytes())),
                27, RecordBatch.NO_PARTITION_LEADER_EPOCH);
        appendAsFollower(log, records, 19);
        assertEquals(Optional.of(new EpochEntry(19, 27)), log.leaderEpochCache().latestEntry());
        assertEquals(29, log.logEndOffset());

        // Truncations greater than or equal to the log end offset should
        // clear the epoch cache
        verifyTruncationClearsEpochCache(log, 20, log.logEndOffset());
        verifyTruncationClearsEpochCache(log, 24, log.logEndOffset() + 1);
    }

    private void verifyTruncationClearsEpochCache(UnifiedLog log, int epoch, long truncationOffset) {
        // Simulate becoming a leader
        log.assignEpochStartOffset(epoch, log.logEndOffset());
        assertEquals(Optional.of(new EpochEntry(epoch, 29)), log.leaderEpochCache().latestEntry());
        assertEquals(29, log.logEndOffset());

        // Now we become the follower and truncate to an offset greater
        // than or equal to the log end offset. The trivial epoch entry
        // at the end of the log should be gone
        log.truncateTo(truncationOffset);
        assertEquals(Optional.of(new EpochEntry(19, 27)), log.leaderEpochCache().latestEntry());
        assertEquals(29, log.logEndOffset());
    }

    /**
     * Test the values returned by the logSegments call
     */
    @Test
    public void testLogSegmentsCallCorrect() throws IOException {
        // Create 3 segments and make sure we get the right values from various logSegments calls.
        Supplier<MemoryRecords> createRecords = () -> LogTestUtils.records(List.of(new SimpleRecord("test".getBytes())), mockTime.milliseconds());

        int setSize = createRecords.get().sizeInBytes();
        int msgPerSeg = 10;
        int segmentSize = msgPerSeg * setSize;  // each segment will be 10 messages
        // create a log
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder().segmentBytes(segmentSize).build();
        UnifiedLog log = createLog(logDir, logConfig);
        assertEquals(1, log.numberOfSegments(), "There should be exactly 1 segment.");

        // segments expire in size
        for (int i = 1; i <= (2 * msgPerSeg + 2); i++) {
            log.appendAsLeader(createRecords.get(), 0);
        }
        assertEquals(3, log.numberOfSegments(), "There should be exactly 3 segments.");

        // from == to should always be null
        assertEquals(List.of(), getSegmentOffsets(log, 10, 10));
        assertEquals(List.of(), getSegmentOffsets(log, 15, 15));

        assertEquals(List.of(0L, 10L, 20L), getSegmentOffsets(log, 0, 21));

        assertEquals(List.of(0L), getSegmentOffsets(log, 1, 5));
        assertEquals(List.of(10L, 20L), getSegmentOffsets(log, 13, 21));
        assertEquals(List.of(10L), getSegmentOffsets(log, 13, 17));

        // from > to is bad
        assertThrows(IllegalArgumentException.class, () -> log.logSegments(10, 0));
    }

    private List<Long> getSegmentOffsets(UnifiedLog log, long from, long to) {
        return log.logSegments(from, to).stream().map(LogSegment::baseOffset).toList();
    }

    @Test
    public void testInitializationOfProducerSnapshotsUpgradePath() throws IOException {
        // simulate the upgrade path by creating a new log with several segments, deleting the
        // snapshot files, and then reloading the log
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder().segmentBytes(64 * 10).build();
        UnifiedLog log = createLog(logDir, logConfig);
        assertEquals(OptionalLong.empty(), log.oldestProducerSnapshotOffset());

        for (int i = 0; i <= 100; i++) {
            SimpleRecord record = new SimpleRecord(mockTime.milliseconds(), String.valueOf(i).getBytes());
            log.appendAsLeader(LogTestUtils.records(List.of(record)), 0);
        }
        assertTrue(log.logSegments().size() >= 2);
        long logEndOffset = log.logEndOffset();
        log.close();

        LogTestUtils.deleteProducerSnapshotFiles(logDir);

        // Reload after clean shutdown
        log = createLog(logDir, logConfig, 0L, logEndOffset, brokerTopicStats, mockTime.scheduler, mockTime,
                producerStateManagerConfig, true, Optional.empty(), false);
        List<Long> segmentOffsets = log.logSegments().stream()
                .map(LogSegment::baseOffset)
                .toList();
        int size = segmentOffsets.size();
        List<Long> expectedSnapshotOffsets = new ArrayList<>(size >= 2 ? segmentOffsets.subList(size - 2, size) : segmentOffsets);
        expectedSnapshotOffsets.add(log.logEndOffset());
        assertEquals(expectedSnapshotOffsets, LogTestUtils.listProducerSnapshotOffsets(logDir));
        log.close();

        LogTestUtils.deleteProducerSnapshotFiles(logDir);

        // Reload after unclean shutdown with recoveryPoint set to log end offset
        log = createLog(logDir, logConfig, 0L, logEndOffset, brokerTopicStats, mockTime.scheduler, mockTime,
                producerStateManagerConfig, false, Optional.empty(), false);
        assertEquals(expectedSnapshotOffsets, LogTestUtils.listProducerSnapshotOffsets(logDir));
        log.close();

        LogTestUtils.deleteProducerSnapshotFiles(logDir);

        // Reload after unclean shutdown with recoveryPoint set to 0
        log = createLog(logDir, logConfig, 0L, 0L, brokerTopicStats, mockTime.scheduler, mockTime,
                producerStateManagerConfig, false, Optional.empty(), false);
        // We progressively create a snapshot for each segment after the recovery point
        segmentOffsets = log.logSegments().stream()
                .map(LogSegment::baseOffset)
                .toList();
        expectedSnapshotOffsets = new ArrayList<>(segmentOffsets.subList(1, segmentOffsets.size()));
        expectedSnapshotOffsets.add(log.logEndOffset());
        assertEquals(expectedSnapshotOffsets, LogTestUtils.listProducerSnapshotOffsets(logDir));
        log.close();
    }

    @Test
    public void testLogReinitializeAfterManualDelete() throws IOException {
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder().build();
        // simulate a case where log data does not exist but the start offset is non-zero
        UnifiedLog log = createLog(logDir, logConfig, 500L, 0L, brokerTopicStats, mockTime.scheduler, mockTime,
                producerStateManagerConfig, true, Optional.empty(), false);
        assertEquals(500, log.logStartOffset());
        assertEquals(500, log.logEndOffset());
    }

    /**
     * Test that "PeriodicProducerExpirationCheck" scheduled task gets canceled after log
     * is deleted.
     */
    @Test
    public void testProducerExpireCheckAfterDelete() throws Exception {
        KafkaScheduler scheduler = new KafkaScheduler(1);
        try {
            scheduler.startup();
            LogConfig logConfig = new LogTestUtils.LogConfigBuilder().build();
            UnifiedLog log = createLog(logDir, logConfig, 0L, 0L, brokerTopicStats, scheduler, mockTime,
                    producerStateManagerConfig, true, Optional.empty(), false);

            ScheduledFuture<?> producerExpireCheck = log.producerExpireCheck();
            assertTrue(scheduler.taskRunning(producerExpireCheck), "producerExpireCheck isn't as part of scheduled tasks");

            log.delete();
            assertFalse(scheduler.taskRunning(producerExpireCheck),
                    "producerExpireCheck is part of scheduled tasks even after log deletion");
        } finally {
            scheduler.shutdown();
        }
    }

    @Test
    public void testProducerIdMapOffsetUpdatedForNonIdempotentData() throws IOException {
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder().segmentBytes(TEN_KB).build();
        UnifiedLog log = createLog(logDir, logConfig);
        MemoryRecords records = LogTestUtils.records(List.of(new SimpleRecord(mockTime.milliseconds(), "key".getBytes(), "value".getBytes())));
        log.appendAsLeader(records, 0);
        log.takeProducerSnapshot();
        assertEquals(OptionalLong.of(1), log.latestProducerSnapshotOffset());
    }

    @Test
    public void testRebuildProducerIdMapWithCompactedData() throws IOException {
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder().segmentBytes(TEN_KB).build();
        UnifiedLog log = createLog(logDir, logConfig);
        long pid = 1L;
        short producerEpoch = 0;
        int partitionLeaderEpoch = 0;
        int seq = 0;
        long baseOffset = 23L;

        // create a batch with a couple gaps to simulate compaction
        MemoryRecords records = LogTestUtils.records(
                List.of(
                        new SimpleRecord(mockTime.milliseconds(), "a".getBytes()),
                        new SimpleRecord(mockTime.milliseconds(), "key".getBytes(), "b".getBytes()),
                        new SimpleRecord(mockTime.milliseconds(), "c".getBytes()),
                        new SimpleRecord(mockTime.milliseconds(), "key".getBytes(), "d".getBytes())
                ),
                pid, producerEpoch, seq, baseOffset
        );
        records.batches().forEach(b -> b.setPartitionLeaderEpoch(partitionLeaderEpoch));

        ByteBuffer filtered = ByteBuffer.allocate(2048);
        records.filterTo(new MemoryRecords.RecordFilter(0, 0) {
            @Override
            public MemoryRecords.RecordFilter.BatchRetentionResult checkBatchRetention(RecordBatch batch) {
                return new MemoryRecords.RecordFilter.BatchRetentionResult(MemoryRecords.RecordFilter.BatchRetention.DELETE_EMPTY, false);
            }
            @Override
            public boolean shouldRetainRecord(RecordBatch recordBatch, Record record) {
                return !record.hasKey();
            }
        }, filtered, BufferSupplier.NO_CACHING, Records.SOFT_MAX_ARRAY_LENGTH);
        filtered.flip();
        MemoryRecords filteredRecords = MemoryRecords.readableRecords(filtered);

        log.appendAsFollower(filteredRecords, partitionLeaderEpoch);

        // append some more data and then truncate to force rebuilding of the PID map
        MemoryRecords moreRecords = LogTestUtils.records(
                List.of(
                        new SimpleRecord(mockTime.milliseconds(), "e".getBytes()),
                        new SimpleRecord(mockTime.milliseconds(), "f".getBytes())),
                baseOffset + 4, RecordBatch.NO_PARTITION_LEADER_EPOCH
        );
        appendAsFollower(log, moreRecords, partitionLeaderEpoch);

        log.truncateTo(baseOffset + 4);

        Map<Long, Integer> activeProducers = log.activeProducersWithLastSequence();
        assertTrue(activeProducers.containsKey(pid));

        int lastSeq = activeProducers.get(pid);
        assertEquals(3, lastSeq);
    }

    @Test
    public void testRebuildProducerStateWithEmptyCompactedBatch() throws IOException {
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder().segmentBytes(TEN_KB).build();
        UnifiedLog log = createLog(logDir, logConfig);
        long pid = 1L;
        short producerEpoch = 0;
        int partitionLeaderEpoch = 0;
        int seq = 0;
        long baseOffset = 23L;

        // create an empty batch
        MemoryRecords records = LogTestUtils.records(
                List.of(
                        new SimpleRecord(mockTime.milliseconds(), "key".getBytes(), "a".getBytes()),
                        new SimpleRecord(mockTime.milliseconds(), "key".getBytes(), "b".getBytes())),
                pid, producerEpoch, seq, baseOffset
        );
        records.batches().forEach(b -> b.setPartitionLeaderEpoch(partitionLeaderEpoch));

        ByteBuffer filtered = ByteBuffer.allocate(2048);
        records.filterTo(new MemoryRecords.RecordFilter(0, 0) {
            @Override
            public MemoryRecords.RecordFilter.BatchRetentionResult checkBatchRetention(RecordBatch batch) {
                return new MemoryRecords.RecordFilter.BatchRetentionResult(MemoryRecords.RecordFilter.BatchRetention.RETAIN_EMPTY, true);
            }
            @Override public boolean shouldRetainRecord(RecordBatch recordBatch, Record record) {
                return false;
            }
        }, filtered, BufferSupplier.NO_CACHING, Records.SOFT_MAX_ARRAY_LENGTH);
        filtered.flip();
        MemoryRecords filteredRecords = MemoryRecords.readableRecords(filtered);

        log.appendAsFollower(filteredRecords, partitionLeaderEpoch);

        // append some more data and then truncate to force rebuilding of the PID map
        MemoryRecords moreRecords = LogTestUtils.records(
                List.of(
                        new SimpleRecord(mockTime.milliseconds(), "e".getBytes()),
                        new SimpleRecord(mockTime.milliseconds(), "f".getBytes())),
                baseOffset + 2, RecordBatch.NO_PARTITION_LEADER_EPOCH
        );
        appendAsFollower(log, moreRecords, partitionLeaderEpoch);

        log.truncateTo(baseOffset + 2);

        Map<Long, Integer> activeProducers = log.activeProducersWithLastSequence();
        assertTrue(activeProducers.containsKey(pid));

        int lastSeq = activeProducers.get(pid);
        assertEquals(1, lastSeq);
    }

    @Test
    public void testUpdateProducerIdMapWithCompactedData() throws IOException {
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder().segmentBytes(TEN_KB).build();
        UnifiedLog log = createLog(logDir, logConfig);
        long pid = 1L;
        short producerEpoch = 0;
        int partitionLeaderEpoch = 0;
        int seq = 0;
        long baseOffset = 23L;

        // create a batch with a couple gaps to simulate compaction
        MemoryRecords records = LogTestUtils.records(
                List.of(
                        new SimpleRecord(mockTime.milliseconds(), "a".getBytes()),
                        new SimpleRecord(mockTime.milliseconds(), "key".getBytes(), "b".getBytes()),
                        new SimpleRecord(mockTime.milliseconds(), "c".getBytes()),
                        new SimpleRecord(mockTime.milliseconds(), "key".getBytes(), "d".getBytes())),
                pid, producerEpoch, seq, baseOffset
        );
        records.batches().forEach(b -> b.setPartitionLeaderEpoch(partitionLeaderEpoch));

        ByteBuffer filtered = ByteBuffer.allocate(2048);
        records.filterTo(new MemoryRecords.RecordFilter(0, 0) {
            @Override public MemoryRecords.RecordFilter.BatchRetentionResult checkBatchRetention(RecordBatch batch) {
                return new MemoryRecords.RecordFilter.BatchRetentionResult(MemoryRecords.RecordFilter.BatchRetention.DELETE_EMPTY, false);
            }
            @Override public boolean shouldRetainRecord(RecordBatch recordBatch, Record record) {
                return !record.hasKey();
            }
        }, filtered, BufferSupplier.NO_CACHING, Records.SOFT_MAX_ARRAY_LENGTH);
        filtered.flip();
        MemoryRecords filteredRecords = MemoryRecords.readableRecords(filtered);

        log.appendAsFollower(filteredRecords, partitionLeaderEpoch);
        Map<Long, Integer> activeProducers = log.activeProducersWithLastSequence();
        assertTrue(activeProducers.containsKey(pid));

        int lastSeq = activeProducers.get(pid);
        assertEquals(3, lastSeq);
    }

    @Test
    public void testProducerIdMapTruncateTo() throws IOException {
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder().segmentBytes(TEN_KB).build();
        UnifiedLog log = createLog(logDir, logConfig);
        log.appendAsLeader(LogTestUtils.records(List.of(new SimpleRecord("a".getBytes()))), 0);
        log.appendAsLeader(LogTestUtils.records(List.of(new SimpleRecord("b".getBytes()))), 0);
        log.takeProducerSnapshot();

        log.appendAsLeader(LogTestUtils.records(List.of(new SimpleRecord("c".getBytes()))), 0);
        log.takeProducerSnapshot();

        log.truncateTo(2);
        assertEquals(OptionalLong.of(2), log.latestProducerSnapshotOffset());
        assertEquals(2, log.latestProducerStateEndOffset());

        log.truncateTo(1);
        assertEquals(OptionalLong.of(1), log.latestProducerSnapshotOffset());
        assertEquals(1, log.latestProducerStateEndOffset());

        log.truncateTo(0);
        assertEquals(OptionalLong.empty(), log.latestProducerSnapshotOffset());
        assertEquals(0, log.latestProducerStateEndOffset());
    }

    @Test
    public void testProducerIdMapTruncateToWithNoSnapshots() throws IOException {
        // This ensures that the upgrade optimization path cannot be hit after initial loading
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder().segmentBytes(TEN_KB).build();
        UnifiedLog log = createLog(logDir, logConfig);
        long pid = 1L;
        short epoch = 0;

        log.appendAsLeader(LogTestUtils.records(
                List.of(new SimpleRecord("a".getBytes())),
                pid, epoch, 0, 0L), 0);
        log.appendAsLeader(LogTestUtils.records(
                List.of(new SimpleRecord("b".getBytes())),
                pid, epoch, 1, 0L), 0);

        LogTestUtils.deleteProducerSnapshotFiles(logDir);

        log.truncateTo(1L);
        assertEquals(1, log.activeProducersWithLastSequence().size());

        int lastSeq = log.activeProducersWithLastSequence().get(pid);
        assertEquals(0, lastSeq);
    }

    @ParameterizedTest(name = "testRetentionDeletesProducerStateSnapshots with createEmptyActiveSegment: {0}")
    @ValueSource(booleans = {true, false})
    public void testRetentionDeletesProducerStateSnapshots(boolean createEmptyActiveSegment) throws IOException {
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder()
                .segmentBytes(TEN_KB)
                .retentionBytes(0)
                .retentionMs(1000 * 60)
                .fileDeleteDelayMs(0)
                .build();
        UnifiedLog log = createLog(logDir, logConfig);
        long pid1 = 1L;
        short epoch = 0;

        log.appendAsLeader(LogTestUtils.records(
                List.of(new SimpleRecord("a".getBytes())),
                pid1, epoch, 0, 0L), 0);
        log.roll();
        log.appendAsLeader(LogTestUtils.records(
                List.of(new SimpleRecord("b".getBytes())),
                pid1, epoch, 1, 0L), 0);
        log.roll();
        log.appendAsLeader(LogTestUtils.records(
                List.of(new SimpleRecord("c".getBytes())),
                pid1, epoch, 2, 0L), 0);
        if (createEmptyActiveSegment) {
            log.roll();
        }

        log.updateHighWatermark(log.logEndOffset());

        int numProducerSnapshots = createEmptyActiveSegment ? 3 : 2;
        assertEquals(numProducerSnapshots, ProducerStateManager.listSnapshotFiles(logDir).size());
        // Sleep to breach the retention period
        mockTime.sleep(1000 * 60 + 1);
        assertTrue(log.deleteOldSegments() > 0, "At least one segment should be deleted");
        // Sleep to breach the file delete delay and run scheduled file deletion tasks
        mockTime.sleep(1);
        assertEquals(1, ProducerStateManager.listSnapshotFiles(logDir).size(),
                "expect a single producer state snapshot remaining");
        assertEquals(3, log.logStartOffset());
    }

    @Test
    public void testRetentionIdempotency() throws IOException {
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder()
                .segmentBytes(TEN_KB)
                .retentionBytes(-1)
                .retentionMs(900)
                .fileDeleteDelayMs(0)
                .build();
        UnifiedLog log = createLog(logDir, logConfig);

        log.appendAsLeader(LogTestUtils.records(List.of(new SimpleRecord(mockTime.milliseconds() + 100, "a".getBytes()))), 0);
        log.roll();
        log.appendAsLeader(LogTestUtils.records(List.of(new SimpleRecord(mockTime.milliseconds(), "b".getBytes()))), 0);
        log.roll();
        log.appendAsLeader(LogTestUtils.records(List.of(new SimpleRecord(mockTime.milliseconds() + 100, "c".getBytes()))), 0);

        mockTime.sleep(901);

        log.updateHighWatermark(log.logEndOffset());
        log.maybeIncrementLogStartOffset(1L, LogStartOffsetIncrementReason.ClientRecordDeletion);
        assertEquals(
                2,
                log.deleteOldSegments(),
                "Expecting two segment deletions as log start offset retention should unblock time based retention"
        );
        assertEquals(0, log.deleteOldSegments());
    }

    @Test
    public void testLogStartOffsetMovementDeletesSnapshots() throws IOException {
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder()
                .segmentBytes(TEN_KB)
                .retentionBytes(-1)
                .fileDeleteDelayMs(0)
                .build();
        UnifiedLog log = createLog(logDir, logConfig);
        long pid1 = 1L;
        short epoch = 0;

        log.appendAsLeader(LogTestUtils.records(List.of(new SimpleRecord("a".getBytes())), pid1, epoch, 0, 0L), 0);
        log.roll();
        log.appendAsLeader(LogTestUtils.records(List.of(new SimpleRecord("b".getBytes())), pid1, epoch, 1, 0L), 0);
        log.roll();
        log.appendAsLeader(LogTestUtils.records(List.of(new SimpleRecord("c".getBytes())), pid1, epoch, 2, 0L), 0);
        log.updateHighWatermark(log.logEndOffset());
        assertEquals(2, ProducerStateManager.listSnapshotFiles(logDir).size());

        // Increment the log start offset to exclude the first two segments.
        log.maybeIncrementLogStartOffset(log.logEndOffset() - 1, LogStartOffsetIncrementReason.ClientRecordDeletion);
        assertTrue(log.deleteOldSegments() > 0, "At least one segment should be deleted");
        // Sleep to breach the file delete delay and run scheduled file deletion tasks
        mockTime.sleep(1);
        assertEquals(1, ProducerStateManager.listSnapshotFiles(logDir).size(),
                "expect a single producer state snapshot remaining");
    }

    @Test
    public void testCompactionDeletesProducerStateSnapshots() throws IOException, DigestException {
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder()
                .segmentBytes(TEN_KB)
                .cleanupPolicy(TopicConfig.CLEANUP_POLICY_COMPACT)
                .fileDeleteDelayMs(0)
                .build();
        UnifiedLog log = createLog(logDir, logConfig);
        long pid1 = 1L;
        short epoch = 0;

        OffsetMap fakeOffsetMap = new LogTestUtils.FakeOffsetMap();

        Cleaner cleaner = new Cleaner(0, fakeOffsetMap, 64 * 1024, 64 * 1024, 0.75,
                new Throttler(Double.MAX_VALUE, Long.MAX_VALUE, "throttler", "entries", mockTime),
                mockTime, tp -> { });

        log.appendAsLeader(LogTestUtils.records(List.of(new SimpleRecord("a".getBytes(), "a".getBytes())), pid1, epoch, 0, 0L), 0);
        log.roll();
        log.appendAsLeader(LogTestUtils.records(List.of(new SimpleRecord("a".getBytes(), "b".getBytes())), pid1, epoch, 1, 0L), 0);
        log.roll();
        log.appendAsLeader(LogTestUtils.records(List.of(new SimpleRecord("a".getBytes(), "c".getBytes())), pid1, epoch, 2, 0L), 0);
        log.updateHighWatermark(log.logEndOffset());

        List<Long> expectedSnapshotOffsets = log.logSegments()
                .stream()
                .map(LogSegment::baseOffset)
                .sorted()
                .skip(1)
                .collect(Collectors.toList());
        List<Long> snapshotOffsets = ProducerStateManager.listSnapshotFiles(logDir)
                .stream()
                .map(f -> f.offset)
                .sorted()
                .collect(Collectors.toList());
        assertEquals(
                expectedSnapshotOffsets,
                snapshotOffsets,
                "expected a snapshot file per segment base offset, except the first segment"
        );
        assertEquals(2, ProducerStateManager.listSnapshotFiles(logDir).size());

        // Clean segments, this should delete everything except the active segment since there only
        // exists the key "a".
        cleaner.clean(new LogToClean(log, 0, log.logEndOffset(), false));
        // There is no other key so we don't delete anything
        assertEquals(0, log.deleteOldSegments());
        // Sleep to breach the file delete delay and run scheduled file deletion tasks
        mockTime.sleep(1);

        List<Long> expectedSnapshotOffsets2 = log.logSegments().stream()
                .map(LogSegment::baseOffset).sorted().skip(1).collect(Collectors.toList());
        List<Long> snapshotOffsets2 = ProducerStateManager.listSnapshotFiles(logDir).stream()
                .map(f -> f.offset).sorted().collect(Collectors.toList());
        assertEquals(expectedSnapshotOffsets2, snapshotOffsets2,
                "expected a snapshot file per segment base offset, excluding the first");
    }

    /**
     * After loading the log, producer state is truncated such that there are no producer state snapshot files which
     * exceed the log end offset. This test verifies that these are removed.
     */
    @Test
    public void testLoadingLogDeletesProducerStateSnapshotsPastLogEndOffset() throws IOException {
        Files.createFile(LogFileUtils.producerSnapshotFile(logDir, 42).toPath());
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder()
                .segmentBytes(TEN_KB)
                .retentionBytes(-1)
                .fileDeleteDelayMs(0)
                .build();
        createLog(logDir, logConfig);
        assertEquals(0, ProducerStateManager.listSnapshotFiles(logDir).size(),
                "expected producer state snapshots greater than the log end offset to be cleaned up");
    }

    @Test
    public void testProducerIdMapTruncateFullyAndStartAt() throws IOException {
        MemoryRecords records = singletonRecords("foo".getBytes());
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder()
                .segmentBytes(records.sizeInBytes())
                .retentionBytes((long) records.sizeInBytes() * 2)
                .build();
        UnifiedLog log = createLog(logDir, logConfig);
        log.appendAsLeader(records, 0);
        log.takeProducerSnapshot();

        log.appendAsLeader(singletonRecords("bar".getBytes()), 0);
        log.appendAsLeader(singletonRecords("baz".getBytes()), 0);
        log.takeProducerSnapshot();

        assertEquals(3, log.logSegments().size());
        assertEquals(3, log.latestProducerStateEndOffset());
        assertEquals(OptionalLong.of(3), log.latestProducerSnapshotOffset());

        log.truncateFullyAndStartAt(29, Optional.empty());
        assertEquals(1, log.logSegments().size());
        assertEquals(OptionalLong.empty(), log.latestProducerSnapshotOffset());
        assertEquals(29, log.latestProducerStateEndOffset());
    }

    @Test
    public void testProducerIdExpirationOnSegmentDeletion() throws IOException {
        long pid1 = 1L;
        short epoch = 0;
        MemoryRecords records = LogTestUtils.records(List.of(new SimpleRecord("foo".getBytes())), pid1, epoch, 0, 0L);
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder()
                .segmentBytes(records.sizeInBytes())
                .retentionBytes((long) records.sizeInBytes() * 2)
                .build();
        UnifiedLog log = createLog(logDir, logConfig);
        log.appendAsLeader(records, 0);
        log.takeProducerSnapshot();

        long pid2 = 2L;
        log.appendAsLeader(LogTestUtils.records(List.of(new SimpleRecord("bar".getBytes())), pid2, epoch, 0, 0L), 0);
        log.appendAsLeader(LogTestUtils.records(List.of(new SimpleRecord("baz".getBytes())), pid2, epoch, 1, 0L), 0);
        log.takeProducerSnapshot();

        assertEquals(3, log.logSegments().size());
        assertEquals(Set.of(pid1, pid2), log.activeProducersWithLastSequence().keySet());

        log.updateHighWatermark(log.logEndOffset());
        assertTrue(log.deleteOldSegments() > 0, "At least one segment should be deleted");

        // Producer state should not be removed when deleting log segment
        assertEquals(2, log.logSegments().size());
        assertEquals(Set.of(pid1, pid2), log.activeProducersWithLastSequence().keySet());
    }

    @Test
    public void testTakeSnapshotOnRollAndDeleteSnapshotOnRecoveryPointCheckpoint() throws IOException {
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder().segmentBytes(TEN_KB).build();
        UnifiedLog log = createLog(logDir, logConfig);
        log.appendAsLeader(singletonRecords("a".getBytes()), 0);
        log.roll(Optional.of(1L));
        assertEquals(OptionalLong.of(1L), log.latestProducerSnapshotOffset());
        assertEquals(OptionalLong.of(1L), log.oldestProducerSnapshotOffset());

        log.appendAsLeader(singletonRecords("b".getBytes()), 0);
        log.roll(Optional.of(2L));
        assertEquals(OptionalLong.of(2L), log.latestProducerSnapshotOffset());
        assertEquals(OptionalLong.of(1L), log.oldestProducerSnapshotOffset());

        log.appendAsLeader(singletonRecords("c".getBytes()), 0);
        log.roll(Optional.of(3L));
        assertEquals(OptionalLong.of(3L), log.latestProducerSnapshotOffset());

        // roll triggers a flush at the starting offset of the new segment, we should retain all snapshots
        assertEquals(OptionalLong.of(1L), log.oldestProducerSnapshotOffset());

        // even if we flush within the active segment, the snapshot should remain
        log.appendAsLeader(singletonRecords("baz".getBytes()), 0);
        log.flushUptoOffsetExclusive(4L);
        assertEquals(OptionalLong.of(3L), log.latestProducerSnapshotOffset());
    }

    @Test
    public void testProducerSnapshotAfterSegmentRollOnAppend() throws IOException {
        long producerId = 1L;
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder().segmentBytes(1024).build();
        UnifiedLog log = createLog(logDir, logConfig);

        log.appendAsLeader(LogTestUtils.records(
                List.of(new SimpleRecord(mockTime.milliseconds(), new byte[512])),
                producerId, (short) 0, 0, 0L), 0);

        // The next append should overflow the segment and cause it to roll
        log.appendAsLeader(LogTestUtils.records(
                List.of(new SimpleRecord(mockTime.milliseconds(), new byte[512])),
                producerId, (short) 0, 1, 0L), 0);

        assertEquals(2, log.logSegments().size());
        assertEquals(1L, log.activeSegment().baseOffset());
        assertEquals(OptionalLong.of(1L), log.latestProducerSnapshotOffset());

        // Force a reload from the snapshot to check its consistency
        log.truncateTo(1L);

        assertEquals(2, log.logSegments().size());
        assertEquals(1L, log.activeSegment().baseOffset());
        assertFalse(log.activeSegment().log().batches().iterator().hasNext());
        assertEquals(OptionalLong.of(1L), log.latestProducerSnapshotOffset());

        ProducerStateEntry lastEntry = log.producerStateManager().lastEntry(producerId).orElse(null);
        assertNotNull(lastEntry);
        assertEquals(0L, lastEntry.firstDataOffset());
        assertEquals(0L, lastEntry.lastDataOffset());
    }

    @Test
    public void testRebuildTransactionalState() throws IOException {
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder().segmentBytes(1024 * 1024 * 5).build();
        UnifiedLog log = createLog(logDir, logConfig);

        long pid = 137L;
        short epoch = 5;
        int seq = 0;

        // add some transactional records
        MemoryRecords txnRecords = MemoryRecords.withTransactionalRecords(Compression.NONE, pid, epoch, seq,
                new SimpleRecord("foo".getBytes()),
                new SimpleRecord("bar".getBytes()),
                new SimpleRecord("baz".getBytes()));
        log.appendAsLeader(txnRecords, 0);
        LogAppendInfo abortAppendInfo = LogTestUtils.appendEndTxnMarkerAsLeader(log, pid, epoch,
                ControlRecordType.ABORT, mockTime.milliseconds(), 0, 0,
                TransactionVersion.TV_0.featureLevel());
        log.updateHighWatermark(abortAppendInfo.lastOffset() + 1);

        // now there should be no first unstable offset
        assertEquals(Optional.empty(), log.firstUnstableOffset());

        log.close();

        UnifiedLog reopenedLog = createLog(logDir, logConfig, 0L, 0L, brokerTopicStats,
                mockTime.scheduler, mockTime, producerStateManagerConfig, false,
                Optional.empty(), false);
        reopenedLog.updateHighWatermark(abortAppendInfo.lastOffset() + 1);
        assertEquals(Optional.empty(), reopenedLog.firstUnstableOffset());
    }

    @Test
    public void testPeriodicProducerIdExpiration() throws IOException {
        ProducerStateManagerConfig customConfig = new ProducerStateManagerConfig(200, false);
        int producerIdExpirationCheckIntervalMs = 100;

        long pid = 23L;
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder().segmentBytes(TEN_KB).build();
        UnifiedLog log = createLog(logDir, logConfig, 0L, 0L, brokerTopicStats,
                mockTime.scheduler, mockTime, customConfig, true, Optional.empty(), false,
                producerIdExpirationCheckIntervalMs);
        log.appendAsLeader(LogTestUtils.records(
                List.of(new SimpleRecord(mockTime.milliseconds(), "foo".getBytes())),
                pid, (short) 0, 0, 0L), 0);

        assertEquals(Set.of(pid), log.activeProducersWithLastSequence().keySet());

        mockTime.sleep(producerIdExpirationCheckIntervalMs);
        assertEquals(Set.of(pid), log.activeProducersWithLastSequence().keySet());

        mockTime.sleep(producerIdExpirationCheckIntervalMs);
        assertEquals(Set.of(), log.activeProducersWithLastSequence().keySet());
    }

    @Test
    public void testDuplicateAppends() throws IOException {
        UnifiedLog log = createLog(logDir, new LogTestUtils.LogConfigBuilder().build());
        long pid = 1L;
        short epoch = 0;

        AtomicInteger seq = new AtomicInteger(0);
        // Pad the beginning of the log.
        for (int i = 0; i <= 5; i++) {
            MemoryRecords record = LogTestUtils.records(
                    List.of(new SimpleRecord(mockTime.milliseconds(), "key".getBytes(), "value".getBytes())),
                    pid, epoch, seq.get(), 0L);
            log.appendAsLeader(record, 0);
            seq.incrementAndGet();
        }
        // Append an entry with multiple log records.
        Supplier<MemoryRecords> createRecords = () -> LogTestUtils.records(List.of(
                new SimpleRecord(mockTime.milliseconds(), ("key-" + seq.get()).getBytes(), ("value-" + seq.get()).getBytes()),
                new SimpleRecord(mockTime.milliseconds(), ("key-" + seq.get()).getBytes(), ("value-" + seq.get()).getBytes()),
                new SimpleRecord(mockTime.milliseconds(), ("key-" + seq.get()).getBytes(), ("value-" + seq.get()).getBytes())
        ), pid, epoch, seq.get(), 0L);
        LogAppendInfo multiEntryAppendInfo = log.appendAsLeader(createRecords.get(), 0);
        assertEquals(3, multiEntryAppendInfo.lastOffset() - multiEntryAppendInfo.firstOffset() + 1,
                "should have appended 3 entries");

        // Append a Duplicate of the tail, when the entry at the tail has multiple records.
        LogAppendInfo dupMultiEntryAppendInfo = log.appendAsLeader(createRecords.get(), 0);
        assertEquals(multiEntryAppendInfo.firstOffset(), dupMultiEntryAppendInfo.firstOffset(),
                "Somehow appended a duplicate entry with multiple log records to the tail");
        assertEquals(multiEntryAppendInfo.lastOffset(), dupMultiEntryAppendInfo.lastOffset(),
                "Somehow appended a duplicate entry with multiple log records to the tail");

        seq.addAndGet(3);

        // Append a partial duplicate of the tail. This is not allowed.
        MemoryRecords partialDup = LogTestUtils.records(List.of(
                new SimpleRecord(mockTime.milliseconds(), ("key-" + seq.get()).getBytes(), ("value-" + seq.get()).getBytes()),
                new SimpleRecord(mockTime.milliseconds(), ("key-" + seq.get()).getBytes(), ("value-" + seq.get()).getBytes())
        ), pid, epoch, seq.get() - 2, 0L);
        assertThrows(OutOfOrderSequenceException.class, () -> log.appendAsLeader(partialDup, 0),
                () -> "Should have received an OutOfOrderSequenceException since we attempted to append a duplicate of a records in the middle of the log.");

        // Append a duplicate of the batch which is 4th from the tail. This should succeed without error since we
        // retain the batch metadata of the last 5 batches.
        MemoryRecords duplicateOfFourth = LogTestUtils.records(
                List.of(new SimpleRecord(mockTime.milliseconds(), "key".getBytes(), "value".getBytes())),
                pid, epoch, 2, 0L);
        log.appendAsLeader(duplicateOfFourth, 0);

        // Duplicates at older entries are reported as OutOfOrderSequence errors
        MemoryRecords oldDup = LogTestUtils.records(
                List.of(new SimpleRecord(mockTime.milliseconds(), "key-1".getBytes(), "value-1".getBytes())),
                pid, epoch, 1, 0L);
        assertThrows(OutOfOrderSequenceException.class, () -> log.appendAsLeader(oldDup, 0),
                () -> "Should have received an OutOfOrderSequenceException since we attempted to append a duplicate of a batch which is older than the last 5 appended batches.");

        // Append a duplicate entry with a single records at the tail of the log. This should return the appendInfo of the original entry.
        Supplier<MemoryRecords> createRecordsWithDuplicate = () -> LogTestUtils.records(
                List.of(new SimpleRecord(mockTime.milliseconds(), "key".getBytes(), "value".getBytes())),
                pid, epoch, seq.get(), 0L);
        LogAppendInfo origAppendInfo = log.appendAsLeader(createRecordsWithDuplicate.get(), 0);
        LogAppendInfo newAppendInfo = log.appendAsLeader(createRecordsWithDuplicate.get(), 0);
        assertEquals(origAppendInfo.firstOffset(), newAppendInfo.firstOffset(), "Inserted a duplicate records into the log");
        assertEquals(origAppendInfo.lastOffset(), newAppendInfo.lastOffset(), "Inserted a duplicate records into the log");
    }

    @Test
    public void testMultipleProducerIdsPerMemoryRecord() throws IOException {
        UnifiedLog log = createLog(logDir, new LogTestUtils.LogConfigBuilder().build());

        short producerEpoch = 0;
        int partitionLeaderEpoch = 0;
        ByteBuffer buffer = ByteBuffer.allocate(512);

        MemoryRecordsBuilder builder = MemoryRecords.builder(
                buffer, RecordBatch.MAGIC_VALUE_V2, Compression.NONE,
                TimestampType.LOG_APPEND_TIME, 0L, mockTime.milliseconds(), 1L, producerEpoch, 0, false,
                partitionLeaderEpoch);
        builder.append(new SimpleRecord("key".getBytes(), "value".getBytes()));
        builder.close();

        builder = MemoryRecords.builder(buffer, RecordBatch.MAGIC_VALUE_V2, Compression.NONE,
                TimestampType.LOG_APPEND_TIME, 1L, mockTime.milliseconds(), 2L, producerEpoch, 0, false,
                partitionLeaderEpoch);
        builder.append(new SimpleRecord("key".getBytes(), "value".getBytes()));
        builder.close();

        builder = MemoryRecords.builder(
                buffer, RecordBatch.MAGIC_VALUE_V2, Compression.NONE,
                TimestampType.LOG_APPEND_TIME, 2L, mockTime.milliseconds(), 3L, producerEpoch, 0, false,
                partitionLeaderEpoch);
        builder.append(new SimpleRecord("key".getBytes(), "value".getBytes()));
        builder.close();

        builder = MemoryRecords.builder(
                buffer, RecordBatch.MAGIC_VALUE_V2, Compression.NONE,
                TimestampType.LOG_APPEND_TIME, 3L, mockTime.milliseconds(), 4L, producerEpoch, 0, false,
                partitionLeaderEpoch);
        builder.append(new SimpleRecord("key".getBytes(), "value".getBytes()));
        builder.close();

        buffer.flip();
        MemoryRecords memoryRecords = MemoryRecords.readableRecords(buffer);

        log.appendAsFollower(memoryRecords, partitionLeaderEpoch);
        log.flush(false);

        FetchDataInfo fetchedData = log.read(0, Integer.MAX_VALUE, FetchIsolation.LOG_END, true);

        Iterator<? extends RecordBatch> origIterator = memoryRecords.batches().iterator();
        for (RecordBatch batch : fetchedData.records.batches()) {
            assertTrue(origIterator.hasNext());
            RecordBatch origEntry = origIterator.next();
            assertEquals(origEntry.producerId(), batch.producerId());
            assertEquals(origEntry.baseOffset(), batch.baseOffset());
            assertEquals(origEntry.baseSequence(), batch.baseSequence());
        }
    }

    @Test
    public void testDuplicateAppendToFollower() throws IOException {
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder().segmentBytes(1024 * 1024 * 5).build();
        UnifiedLog log = createLog(logDir, logConfig);
        short producerEpoch = 0;
        long pid = 1L;
        int baseSequence = 0;
        int partitionLeaderEpoch = 0;
        // The point of this test is to ensure that validation isn't performed on the follower.
        // this is a bit contrived. to trigger the duplicate case for a follower append, we have to append
        // a batch with matching sequence numbers, but valid increasing offsets
        assertEquals(0L, log.logEndOffset());
        log.appendAsFollower(
                MemoryRecords.withIdempotentRecords(0L, Compression.NONE, pid, producerEpoch, baseSequence,
                        partitionLeaderEpoch, new SimpleRecord("a".getBytes()), new SimpleRecord("b".getBytes())),
                partitionLeaderEpoch);
        log.appendAsFollower(
                MemoryRecords.withIdempotentRecords(2L, Compression.NONE, pid, producerEpoch, baseSequence,
                        partitionLeaderEpoch, new SimpleRecord("a".getBytes()), new SimpleRecord("b".getBytes())),
                partitionLeaderEpoch);

        // Ensure that even the duplicate sequences are accepted on the follower.
        assertEquals(4L, log.logEndOffset());
    }

    @Test
    public void testMultipleProducersWithDuplicatesInSingleAppend() throws IOException {
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder().segmentBytes(1024 * 1024 * 5).build();
        UnifiedLog log = createLog(logDir, logConfig);

        long pid1 = 1L;
        long pid2 = 2L;
        short producerEpoch = 0;

        ByteBuffer buffer = ByteBuffer.allocate(512);

        // pid1 seq = 0
        MemoryRecordsBuilder builder = MemoryRecords.builder(buffer, RecordBatch.CURRENT_MAGIC_VALUE, Compression.NONE,
                TimestampType.LOG_APPEND_TIME, 0L, mockTime.milliseconds(), pid1, producerEpoch, 0);
        builder.append(new SimpleRecord("key".getBytes(), "value".getBytes()));
        builder.close();

        // pid2 seq = 0
        builder = MemoryRecords.builder(buffer, RecordBatch.CURRENT_MAGIC_VALUE, Compression.NONE,
                TimestampType.LOG_APPEND_TIME, 1L, mockTime.milliseconds(), pid2, producerEpoch, 0);
        builder.append(new SimpleRecord("key".getBytes(), "value".getBytes()));
        builder.close();

        // pid1 seq = 1
        builder = MemoryRecords.builder(buffer, RecordBatch.CURRENT_MAGIC_VALUE, Compression.NONE,
                TimestampType.LOG_APPEND_TIME, 2L, mockTime.milliseconds(), pid1, producerEpoch, 1);
        builder.append(new SimpleRecord("key".getBytes(), "value".getBytes()));
        builder.close();

        // pid2 seq = 1
        builder = MemoryRecords.builder(buffer, RecordBatch.CURRENT_MAGIC_VALUE, Compression.NONE,
                TimestampType.LOG_APPEND_TIME, 3L, mockTime.milliseconds(), pid2, producerEpoch, 1);
        builder.append(new SimpleRecord("key".getBytes(), "value".getBytes()));
        builder.close();

        // pid1 seq = 1 (duplicate)
        builder = MemoryRecords.builder(buffer, RecordBatch.CURRENT_MAGIC_VALUE, Compression.NONE,
                TimestampType.LOG_APPEND_TIME, 4L, mockTime.milliseconds(), pid1, producerEpoch, 1);
        builder.append(new SimpleRecord("key".getBytes(), "value".getBytes()));
        builder.close();

        buffer.flip();

        int epoch = 0;
        MemoryRecords records = MemoryRecords.readableRecords(buffer);
        records.batches().forEach(b -> b.setPartitionLeaderEpoch(epoch));

        // Ensure that batches with duplicates are accepted on the follower.
        assertEquals(0L, log.logEndOffset());
        log.appendAsFollower(records, epoch);
        assertEquals(5L, log.logEndOffset());
    }

    @Test
    public void testOldProducerEpoch() throws IOException {
        UnifiedLog log = createLog(logDir, new LogTestUtils.LogConfigBuilder().build());
        long pid = 1L;
        short newEpoch = 1;
        short oldEpoch = 0;

        MemoryRecords records = LogTestUtils.records(
                List.of(new SimpleRecord(mockTime.milliseconds(), "key".getBytes(), "value".getBytes())),
                pid, newEpoch, 0, 0L);
        log.appendAsLeader(records, 0);

        MemoryRecords nextRecords = LogTestUtils.records(
                List.of(new SimpleRecord(mockTime.milliseconds(), "key".getBytes(), "value".getBytes())),
                pid, oldEpoch, 0, 0L);
        assertThrows(InvalidProducerEpochException.class, () -> log.appendAsLeader(nextRecords, 0));
    }

    @Test
    public void testDeleteSnapshotsOnIncrementLogStartOffset() throws IOException {
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder().segmentBytes(TEN_KB).build();
        UnifiedLog log = createLog(logDir, logConfig);
        long pid1 = 1L;
        long pid2 = 2L;
        short epoch = 0;

        log.appendAsLeader(LogTestUtils.records(List.of(new SimpleRecord(mockTime.milliseconds(), "a".getBytes())), pid1, epoch, 0, 0L), 0);
        log.roll();
        log.appendAsLeader(LogTestUtils.records(List.of(new SimpleRecord(mockTime.milliseconds(), "b".getBytes())), pid2, epoch, 0, 0L), 0);
        log.roll();

        assertEquals(2, log.activeProducersWithLastSequence().size());
        assertEquals(2, ProducerStateManager.listSnapshotFiles(log.dir()).size());

        log.updateHighWatermark(log.logEndOffset());
        log.maybeIncrementLogStartOffset(2L, LogStartOffsetIncrementReason.ClientRecordDeletion);
        assertTrue(log.deleteOldSegments() > 0, "At least one segment should be deleted");
        // force retention to kick in so that the snapshot files are cleaned up.
        mockTime.sleep(logConfig.fileDeleteDelayMs + 1000); // advance the clock so file deletion takes place

        // Deleting records should not remove producer state but should delete snapshots after the file deletion delay.
        assertEquals(2, log.activeProducersWithLastSequence().size());
        assertEquals(1, ProducerStateManager.listSnapshotFiles(log.dir()).size());
        int retainedLastSeq = log.activeProducersWithLastSequence().get(pid2);
        assertEquals(0, retainedLastSeq);
    }

    /**
     * Test for jitter for time based log roll. This test appends messages then changes the time
     * using the mock clock to force the log to roll and checks the number of segments.
     */
    @Test
    public void testTimeBasedLogRollJitter() throws IOException {
        MemoryRecords set = singletonRecords("test".getBytes(), mockTime.milliseconds());
        long maxJitter = 20 * 60L;
        // create a log
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder()
                .segmentMs(ONE_HOUR)
                .segmentJitterMs(maxJitter)
                .build();
        UnifiedLog log = createLog(logDir, logConfig);
        assertEquals(1, log.numberOfSegments(), "Log begins with a single empty segment.");
        log.appendAsLeader(set, 0);

        mockTime.sleep(log.config().segmentMs - maxJitter);
        set = singletonRecords("test".getBytes(), mockTime.milliseconds());
        log.appendAsLeader(set, 0);
        assertEquals(1, log.numberOfSegments(),
                "Log does not roll on this append because it occurs earlier than max jitter");
        mockTime.sleep(maxJitter - log.activeSegment().rollJitterMs() + 1);
        set = singletonRecords("test".getBytes(), mockTime.milliseconds());
        log.appendAsLeader(set, 0);
        assertEquals(2, log.numberOfSegments(),
                "Log should roll after segmentMs adjusted by random jitter");
    }

    /**
     * Test that appending more than the maximum segment size rolls the log
     */
    @Test
    public void testSizeBasedLogRoll() throws IOException {
        MemoryRecords createRecords = singletonRecords("test".getBytes(), mockTime.milliseconds());
        int setSize = createRecords.sizeInBytes();
        int msgPerSeg = 10;
        int segmentSize = msgPerSeg * (setSize - 1); // each segment will be 10 messages
        // create a log
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder().segmentBytes(segmentSize).build();
        UnifiedLog log = createLog(logDir, logConfig);
        assertEquals(1, log.numberOfSegments(), "There should be exactly 1 segment.");

        // segments expire in size
        for (int i = 0; i <= msgPerSeg; i++) {
            log.appendAsLeader(singletonRecords("test".getBytes(), mockTime.milliseconds()), 0);
        }
        assertEquals(2, log.numberOfSegments(), "There should be exactly 2 segments.");
    }

    /**
     * Test that we can open and append to an empty log
     */
    @Test
    public void testLoadEmptyLog() throws IOException {
        Files.createFile(LogFileUtils.logFile(logDir, 0).toPath());
        Files.createFile(LogFileUtils.offsetIndexFile(logDir, 0).toPath());
        UnifiedLog log = createLog(logDir, new LogTestUtils.LogConfigBuilder().build());
        log.appendAsLeader(singletonRecords("test".getBytes(), mockTime.milliseconds()), 0);
    }

    /**
     * This test case appends a bunch of messages and checks that we can read them all back using sequential offsets.
     */
    @Test
    public void testAppendAndReadWithSequentialOffsets() throws IOException {
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder().segmentBytes(71).build();
        UnifiedLog log = createLog(logDir, logConfig);
        byte[][] values = IntStream.iterate(0, i -> i + 2).limit(50)
                .mapToObj(id -> String.valueOf(id).getBytes())
                .toArray(byte[][]::new);

        for (byte[] value : values) {
            log.appendAsLeader(singletonRecords(value), 0);
        }

        for (int i = 0; i < values.length; i++) {
            RecordBatch read = log.read(i, 1, FetchIsolation.LOG_END, true).records.batches().iterator().next();
            assertEquals(i, read.lastOffset(), "Offset read should match order appended.");
            Record actual = TestUtils.records(read).get(0);
            assertNull(actual.key(), "Key should be null");
            assertEquals(ByteBuffer.wrap(values[i]), actual.value(), "Values not equal");
        }
        long count = 0;
        for (RecordBatch batch : log.read(values.length, 100, FetchIsolation.LOG_END, true).records.batches()) {
            assertNotNull(batch);
            count++;
        }
        assertEquals(0, count, "Reading beyond the last message returns nothing.");
    }

    /**
     * This test appends a bunch of messages with non-sequential offsets and checks that we can read the correct message
     * from any offset less than the logEndOffset including offsets not appended.
     */
    @Test
    public void testAppendAndReadWithNonSequentialOffsets() throws IOException {
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder().segmentBytes(72).build();
        UnifiedLog log = createLog(logDir, logConfig);
        int[] seqPart = IntStream.range(0, 50).toArray();
        int[] nonSeqPart = IntStream.iterate(50, n -> n + 7).limit(22).toArray(); // 50,57,...,197
        // combined message ids
        int[] messageIds = new int[seqPart.length + nonSeqPart.length];
        System.arraycopy(seqPart, 0, messageIds, 0, seqPart.length);
        System.arraycopy(nonSeqPart, 0, messageIds, seqPart.length, nonSeqPart.length);
        SimpleRecord[] records = Arrays.stream(messageIds)
                .mapToObj(id -> new SimpleRecord(String.valueOf(id).getBytes()))
                .toArray(SimpleRecord[]::new);

        // now test the case that we give the offsets and use non-sequential offsets
        for (int i = 0; i < records.length; i++) {
            log.appendAsFollower(
                    MemoryRecords.withRecords(messageIds[i], Compression.NONE, 0, records[i]),
                    Integer.MAX_VALUE);
        }

        int maxId = Arrays.stream(messageIds).max().getAsInt();
        for (int i = 50; i < maxId; i++) {
            final int offset = i;
            int idx = 0;
            while (idx < messageIds.length && messageIds[idx] < offset) idx++;
            Record read = TestUtils.records(log.read(i, 100, FetchIsolation.LOG_END, true).records).iterator().next();
            assertEquals(messageIds[idx], read.offset(), "Offset read should match message id.");
            assertEquals(records[idx], new SimpleRecord(read), "Message should match appended.");
        }
    }

    /**
     * This test covers an odd case where we have a gap in the offsets that falls at the end of a log segment.
     * Specifically we create a log where the last message in the first segment has offset 0. If we
     * then read offset 1, we should expect this read to come from the second segment, even though the
     * first segment has the greatest lower bound on the offset.
     */
    @Test
    public void testReadAtLogGap() throws IOException {
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder().segmentBytes(300).build();
        UnifiedLog log = createLog(logDir, logConfig);

        // keep appending until we have two segments with only a single message in the second segment
        while (log.numberOfSegments() == 1) {
            log.appendAsLeader(singletonRecords("42".getBytes()), 0);
        }

        // now manually truncate off all but one message from the first segment to create a gap in the messages
        log.logSegments().get(0).truncateTo(1);

        assertEquals(log.logEndOffset() - 1,
                log.read(1, 200, FetchIsolation.LOG_END, true).records.batches().iterator().next().lastOffset(),
                "A read should now return the last message in the log");
    }

    @Test
    public void testLogRollAfterCloseQuietly() throws IOException {
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder().build();
        UnifiedLog log = createLog(logDir, logConfig);
        log.closeQuietly();
        assertThrows(KafkaStorageException.class, () -> log.roll(Optional.of(1L)));
    }

    private void assertValidLogOffsetMetadata(UnifiedLog log, LogOffsetMetadata offsetMetadata) throws IOException {
        assertFalse(offsetMetadata.messageOffsetOnly());

        long segmentBaseOffset = offsetMetadata.segmentBaseOffset;
        List<LogSegment> segments = log.logSegments(segmentBaseOffset, segmentBaseOffset + 1);
        assertFalse(segments.isEmpty());

        LogSegment segment = segments.iterator().next();
        assertEquals(segmentBaseOffset, segment.baseOffset());
        assertTrue(offsetMetadata.relativePositionInSegment <= segment.size());

        FetchDataInfo readInfo = segment.read(offsetMetadata.messageOffset,
                2048,
                Optional.of((long) segment.size()),
                false);

        if (offsetMetadata.relativePositionInSegment < segment.size()) {
            assertEquals(offsetMetadata, readInfo.fetchOffsetMetadata);
        } else {
            assertNull(readInfo);
        }
    }

    private void append(int epoch, long startOffset, int count) {
        Function<Integer, MemoryRecords> records = i ->
                records(List.of(new SimpleRecord("value".getBytes())), startOffset + i, epoch);
        for (int i = 0; i < count; i++) {
            log.appendAsFollower(records.apply(i), epoch);
        }
    }

    @Test
    public void testMirrorPidResetExpiresProducersOnLeaderAppend() throws IOException {
        UnifiedLog log = createLog(logDir, new LogTestUtils.LogConfigBuilder().build());
        long pid1 = 1L;
        long pid2 = 2L;
        short sourceEpoch = 5;

        // Producer state replicated from the source cluster while the partition is a mirror
        appendAsFollower(log, MemoryRecords.withIdempotentRecords(0L, Compression.NONE, pid1, sourceEpoch, 0, 0,
                new SimpleRecord(mockTime.milliseconds(), "a".getBytes()), new SimpleRecord(mockTime.milliseconds(), "b".getBytes())), 0);
        appendAsFollower(log, MemoryRecords.withIdempotentRecords(2L, Compression.NONE, pid2, sourceEpoch, 0, 0,
                new SimpleRecord(mockTime.milliseconds(), "c".getBytes())), 0);
        assertEquals(Set.of(pid1, pid2), log.producerStateManager().activeProducers().keySet());

        log.appendAsLeader(mirrorPidResetRecords(0L, 1), 1, AppendOrigin.COORDINATOR,
                RequestLocal.noCaching(), VerificationGuard.SENTINEL, TransactionVersion.TV_UNKNOWN);
        assertEquals(Map.of(), log.producerStateManager().activeProducers());
        assertEquals(0, log.producerIdCount());

        // A local producer which was assigned an id used in the source cluster starts from scratch
        log.appendAsLeader(MemoryRecords.withIdempotentRecords(Compression.NONE, pid1, (short) 0, 0,
                new SimpleRecord(mockTime.milliseconds(), "d".getBytes())), 1);
        ProducerStateEntry entry = log.producerStateManager().activeProducers().get(pid1);
        assertEquals((short) 0, entry.producerEpoch());
        assertEquals(4L, entry.firstDataOffset());
        assertEquals(Set.of(pid1), log.producerStateManager().activeProducers().keySet());

        // A batch with the producer id, epoch and sequence of a batch from the source cluster is not a duplicate
        LogAppendInfo appendInfo = log.appendAsLeader(MemoryRecords.withIdempotentRecords(Compression.NONE, pid2, sourceEpoch, 0,
                new SimpleRecord(mockTime.milliseconds(), "e".getBytes())), 1);
        assertEquals(5L, appendInfo.firstOffset());
        assertEquals(6L, log.logEndOffset());
    }

    @Test
    public void testMirrorPidResetAppliedInLogOrderWithinSingleAppend() throws IOException {
        UnifiedLog log = createLog(logDir, new LogTestUtils.LogConfigBuilder().build());
        long pid1 = 1L;
        long pid2 = 2L;
        short epoch = 0;

        ByteBuffer buffer = ByteBuffer.allocate(1024);
        buffer.put(MemoryRecords.withIdempotentRecords(0L, Compression.NONE, pid1, epoch, 0, 0,
                new SimpleRecord(mockTime.milliseconds(), "a".getBytes())).buffer());
        buffer.put(mirrorPidResetRecords(1L, 0).buffer());
        buffer.put(MemoryRecords.withIdempotentRecords(2L, Compression.NONE, pid2, epoch, 0, 0,
                new SimpleRecord(mockTime.milliseconds(), "b".getBytes())).buffer());
        buffer.flip();
        appendAsFollower(log, MemoryRecords.readableRecords(buffer), 0);

        assertEquals(Set.of(pid2), log.producerStateManager().activeProducers().keySet());
    }

    /**
     * When no transaction is ongoing at the MIRROR_PID_RESET record, the producer state after the record must
     * depend only on the content of the log, and not on how the batches were grouped into appends or on how
     * the state was rebuilt when the log was loaded.
     * The same producer id is used before and after the reset, as the source and the destination clusters
     * allocate producer ids independently.
     */
    @ParameterizedTest
    @EnumSource(MirrorPidResetReplay.class)
    public void testMirrorPidResetIgnoresStateOfSameProducerIdBeforeReset(MirrorPidResetReplay mode) throws IOException {
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder().build();
        UnifiedLog log = createLog(logDir, logConfig);
        long pid = 5L;
        short sourceEpoch = 5;
        short localEpoch = 0;
        int sourceCoordinatorEpoch = 7;

        // offset 0: a record without a producer id
        MemoryRecords plainData = MemoryRecords.withRecords(0L, Compression.NONE, 0,
                new SimpleRecord(mockTime.milliseconds(), "x".getBytes()));
        // offsets 1-2: an aborted transaction replicated from the source cluster
        MemoryRecords sourceData = MemoryRecords.withTransactionalRecords(1L, Compression.NONE, pid, sourceEpoch, 0, 0,
                new SimpleRecord(mockTime.milliseconds(), "a".getBytes()), new SimpleRecord(mockTime.milliseconds(), "b".getBytes()));
        // offset 3
        ByteBuffer markerBuffer = ByteBuffer.allocate(256);
        MemoryRecords.writeEndTransactionalMarker(markerBuffer, 3L, mockTime.milliseconds(), 0, pid, sourceEpoch,
                new EndTransactionMarker(ControlRecordType.ABORT, sourceCoordinatorEpoch));
        markerBuffer.flip();
        MemoryRecords sourceMarker = MemoryRecords.readableRecords(markerBuffer);
        // offset 4
        MemoryRecords reset = mirrorPidResetRecords(4L, 0);
        // offset 5: a local producer which was assigned the same producer id
        MemoryRecords localData = MemoryRecords.withIdempotentRecords(5L, Compression.NONE, pid, localEpoch, 0, 0,
                new SimpleRecord(mockTime.milliseconds(), "c".getBytes()));

        List<List<MemoryRecords>> appends = switch (mode) {
            case SINGLE_APPEND -> List.of(List.of(plainData, sourceData, sourceMarker, reset, localData));
            case RESET_WITH_FOLLOWING_BATCH -> List.of(List.of(plainData, sourceData, sourceMarker), List.of(reset, localData));
            case RESET_WITH_PRECEDING_BATCHES -> List.of(List.of(plainData, sourceData, sourceMarker, reset), List.of(localData));
            case SEPARATE_APPENDS, UNCLEAN_SHUTDOWN, RELOAD_FROM_SNAPSHOT_BEFORE_SOURCE_DATA, RELOAD_FROM_SNAPSHOT_BEFORE_RESET ->
                List.of(List.of(plainData), List.of(sourceData), List.of(sourceMarker), List.of(reset), List.of(localData));
        };
        try (LogCaptureAppender appender = captureProducerStateManagerErrors()) {
            for (List<MemoryRecords> append : appends) {
                if (append.get(0) == sourceData || append.get(0) == reset) {
                    log.producerStateManager().takeSnapshot();
                }
                ByteBuffer buffer = ByteBuffer.allocate(1024);
                append.forEach(records -> buffer.put(records.buffer().duplicate()));
                buffer.flip();
                appendAsFollower(log, MemoryRecords.readableRecords(buffer), 0);
            }

            switch (mode) {
                case UNCLEAN_SHUTDOWN -> {
                    // the producer state is rebuilt while the segment is recovered
                    log.close();
                    LogTestUtils.deleteProducerSnapshotFiles(logDir);
                    log = createLog(logDir, logConfig, 0L, 0L, brokerTopicStats, mockTime.scheduler, mockTime,
                            producerStateManagerConfig, false, Optional.empty(), false);
                }
                case RELOAD_FROM_SNAPSHOT_BEFORE_SOURCE_DATA, RELOAD_FROM_SNAPSHOT_BEFORE_RESET -> {
                    // the producer state is rebuilt from a snapshot and the records which follow it
                    log.close();
                    long snapshotOffset = mode == MirrorPidResetReplay.RELOAD_FROM_SNAPSHOT_BEFORE_RESET ? 4L : 1L;
                    assertEquals(List.of(1L, 4L, 6L), LogTestUtils.listProducerSnapshotOffsets(logDir));
                    for (long offset : List.of(1L, 4L, 6L)) {
                        if (offset != snapshotOffset)
                            Files.delete(LogFileUtils.producerSnapshotFile(logDir, offset).toPath());
                    }
                    log = createLog(logDir, logConfig);
                }
                default -> { }
            }

            // The transaction is aborted before the reset, however the batches are grouped or replayed
            assertEquals(List.of(), appender.getMessages());
        }

        assertEquals(Set.of(pid), log.producerStateManager().activeProducers().keySet());
        ProducerStateEntry entry = log.producerStateManager().activeProducers().get(pid);
        assertEquals(localEpoch, entry.producerEpoch());
        assertEquals(-1, entry.coordinatorEpoch());
        assertEquals(OptionalLong.empty(), entry.currentTxnFirstOffset());
        assertEquals(0, entry.firstSeq());
        assertEquals(0, entry.lastSeq());
        assertEquals(5L, entry.firstDataOffset());
        assertEquals(5L, entry.lastDataOffset());
        assertEquals(List.of(new AbortedTxn().setProducerId(pid).setFirstOffset(1L).setLastOffset(3L).setLastStableOffset(4L)),
                LogTestUtils.allAbortedTransactions(log));
        log.updateHighWatermark(log.logEndOffset());
        assertEquals(Optional.empty(), log.firstUnstableOffset());
    }

    @Test
    public void testMirrorPidResetKeepsTransactionState() throws IOException {
        UnifiedLog log = createLog(logDir, new LogTestUtils.LogConfigBuilder().build());
        long pid = 5L;
        short epoch = 0;

        // offsets 0-1: a transaction replicated from the source cluster
        appendAsFollower(log, MemoryRecords.withTransactionalRecords(0L, Compression.NONE, pid, epoch, 0, 0,
                new SimpleRecord(mockTime.milliseconds(), "a".getBytes()), new SimpleRecord(mockTime.milliseconds(), "b".getBytes())), 0);
        assertEquals(Optional.of(0L), log.firstUnstableOffset());

        // offset 2: the transaction is aborted and offset 3: the producer state is reset, in the same append
        ByteBuffer buffer = ByteBuffer.allocate(512);
        MemoryRecords.writeEndTransactionalMarker(buffer, 2L, mockTime.milliseconds(), 0, pid, epoch,
                new EndTransactionMarker(ControlRecordType.ABORT, 0));
        buffer.put(mirrorPidResetRecords(3L, 0).buffer());
        buffer.flip();
        try (LogCaptureAppender appender = captureProducerStateManagerErrors()) {
            appendAsFollower(log, MemoryRecords.readableRecords(buffer), 0);
            assertEquals(List.of(), appender.getMessages());
        }

        assertEquals(Map.of(), log.producerStateManager().activeProducers());
        // the aborted transaction is still unreplicated, so the last stable offset must not move past it yet
        assertEquals(Optional.of(0L), log.firstUnstableOffset());
        assertEquals(List.of(new AbortedTxn().setProducerId(pid).setFirstOffset(0L).setLastOffset(2L).setLastStableOffset(3L)),
                LogTestUtils.allAbortedTransactions(log));

        log.updateHighWatermark(log.logEndOffset());
        assertEquals(Optional.empty(), log.firstUnstableOffset());
        assertEquals(4L, log.lastStableOffset());
    }

    @Test
    public void testMirrorPidResetKeepsUnreplicatedTransaction() throws IOException {
        UnifiedLog log = createLog(logDir, new LogTestUtils.LogConfigBuilder().build());
        long pid = 5L;
        short epoch = 0;

        // offsets 0-1: a transaction replicated from the source cluster
        appendAsFollower(log, MemoryRecords.withTransactionalRecords(0L, Compression.NONE, pid, epoch, 0, 0,
                new SimpleRecord(mockTime.milliseconds(), "a".getBytes()), new SimpleRecord(mockTime.milliseconds(), "b".getBytes())), 0);
        // offset 2: the transaction is aborted
        appendAsFollower(log, abortMarker(2L, pid, epoch), 0);
        // offset 3: the producer state is reset before the high watermark reaches the ABORT marker
        appendAsFollower(log, mirrorPidResetRecords(3L, 0), 0);

        assertEquals(Map.of(), log.producerStateManager().activeProducers());
        assertEquals(Optional.of(0L), log.firstUnstableOffset());

        log.updateHighWatermark(log.logEndOffset());
        assertEquals(Optional.empty(), log.firstUnstableOffset());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testMirrorPidResetRejectedWhileTransactionIsOngoing(boolean cleanShutdown) throws IOException {
        long pid = 5L;
        short epoch = 0;
        // offsets 0-1: a transaction which is not aborted
        MemoryRecords transaction = MemoryRecords.withTransactionalRecords(0L, Compression.NONE, pid, epoch, 0, 0,
                new SimpleRecord(mockTime.milliseconds(), "a".getBytes()), new SimpleRecord(mockTime.milliseconds(), "b".getBytes()));
        // The segment is full after the transaction, so that the next append rolls it
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder().segmentBytes(transaction.sizeInBytes() + 1).build();
        UnifiedLog log = createLog(logDir, logConfig);
        appendAsFollower(log, transaction, 0);
        log.updateHighWatermark(log.logEndOffset());

        // offset 2: the reset is rejected and the log is left unchanged
        assertThrows(IllegalStateException.class, () -> appendAsFollower(log, mirrorPidResetRecords(2L, 0), 0));
        assertEquals(2L, log.logEndOffset());
        assertEquals(1, log.numberOfSegments());
        assertEquals(Set.of(pid), log.producerStateManager().activeProducers().keySet());
        assertEquals(Optional.of(0L), log.firstUnstableOffset());

        // The transaction is still ongoing after a restart
        log.close();
        if (!cleanShutdown) {
            LogTestUtils.deleteProducerSnapshotFiles(logDir);
        }
        UnifiedLog reloadedLog = createLog(logDir, logConfig, 0L, 0L, brokerTopicStats, mockTime.scheduler, mockTime,
                producerStateManagerConfig, cleanShutdown, Optional.empty(), false);
        reloadedLog.updateHighWatermark(reloadedLog.logEndOffset());
        assertEquals(Optional.of(0L), reloadedLog.firstUnstableOffset());

        // offset 2: the ABORT marker, offset 3: the reset is now accepted
        appendAsFollower(reloadedLog, abortMarker(2L, pid, epoch), 0);
        appendAsFollower(reloadedLog, mirrorPidResetRecords(3L, 0), 0);
        reloadedLog.updateHighWatermark(reloadedLog.logEndOffset());
        assertEquals(Map.of(), reloadedLog.producerStateManager().activeProducers());
        assertEquals(Optional.empty(), reloadedLog.firstUnstableOffset());
    }

    @Test
    public void testMirrorPidResetRejectedOnLeaderAppendWhileTransactionIsOngoing() throws IOException {
        UnifiedLog log = createLog(logDir, new LogTestUtils.LogConfigBuilder().build());
        long pid = 5L;
        short epoch = 0;

        // offsets 0-1: a transaction which is not aborted
        appendAsFollower(log, MemoryRecords.withTransactionalRecords(0L, Compression.NONE, pid, epoch, 0, 0,
                new SimpleRecord(mockTime.milliseconds(), "a".getBytes()), new SimpleRecord(mockTime.milliseconds(), "b".getBytes())), 0);

        IllegalStateException exception = assertThrows(IllegalStateException.class, () ->
                log.appendAsLeader(mirrorPidResetRecords(0L, 1), 1, AppendOrigin.COORDINATOR,
                        RequestLocal.noCaching(), VerificationGuard.SENTINEL, TransactionVersion.TV_UNKNOWN));
        assertEquals("Cannot append the MIRROR_PID_RESET control record at offset 2 to partition " + log.topicPartition() +
                " while the producers [5] have an ongoing transaction", exception.getMessage());
        assertEquals(2L, log.logEndOffset());
        assertEquals(Set.of(pid), log.producerStateManager().activeProducers().keySet());
    }

    @Test
    public void testEachMirrorPidResetOfAnAppendIsChecked() throws IOException {
        UnifiedLog log = createLog(logDir, new LogTestUtils.LogConfigBuilder().build());
        short epoch = 0;

        // offset 0: a transaction of the producer 5, offset 1: reset, offset 2: the ABORT marker, offset 3: reset
        MemoryRecords ongoingAtFirstReset = concatenate(
                MemoryRecords.withTransactionalRecords(0L, Compression.NONE, 5L, epoch, 0, 0, new SimpleRecord(mockTime.milliseconds(), "a".getBytes())),
                mirrorPidResetRecords(1L, 0),
                abortMarker(2L, 5L, epoch),
                mirrorPidResetRecords(3L, 0));
        IllegalStateException exception = assertThrows(IllegalStateException.class, () -> appendAsFollower(log, ongoingAtFirstReset, 0));
        assertTrue(exception.getMessage().contains("at offset 1 "), exception.getMessage());
        assertEquals(0L, log.logEndOffset());

        // offset 0: reset, offset 1: a transaction of the producer 5, offset 2: reset
        MemoryRecords ongoingAtSecondReset = concatenate(
                mirrorPidResetRecords(0L, 0),
                MemoryRecords.withTransactionalRecords(1L, Compression.NONE, 5L, epoch, 0, 0, new SimpleRecord(mockTime.milliseconds(), "a".getBytes())),
                mirrorPidResetRecords(2L, 0));
        assertThrows(IllegalStateException.class, () -> appendAsFollower(log, ongoingAtSecondReset, 0));
        assertEquals(0L, log.logEndOffset());

        // offsets 0-2: a transaction of the producer 5, its ABORT marker, reset
        // offsets 3-5: a transaction of the producer 6, its ABORT marker, reset
        MemoryRecords abortedBeforeEachReset = concatenate(
                MemoryRecords.withTransactionalRecords(0L, Compression.NONE, 5L, epoch, 0, 0, new SimpleRecord(mockTime.milliseconds(), "a".getBytes())),
                abortMarker(1L, 5L, epoch),
                mirrorPidResetRecords(2L, 0),
                MemoryRecords.withTransactionalRecords(3L, Compression.NONE, 6L, epoch, 0, 0, new SimpleRecord(mockTime.milliseconds(), "b".getBytes())),
                abortMarker(4L, 6L, epoch),
                mirrorPidResetRecords(5L, 0));
        appendAsFollower(log, abortedBeforeEachReset, 0);
        assertEquals(6L, log.logEndOffset());
        assertEquals(Map.of(), log.producerStateManager().activeProducers());
        log.updateHighWatermark(log.logEndOffset());
        assertEquals(Optional.empty(), log.firstUnstableOffset());
    }

    @Test
    public void testMirrorPidResetRejectedWhenAbortMarkerIsMissing() throws IOException {
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder().build();
        UnifiedLog log = createLog(logDir, logConfig);
        long pid = 5L;
        short epoch = 0;

        // offset 0: a transaction replicated in the leader epoch 0, before the leader compacted its log
        appendAsFollower(log, MemoryRecords.withTransactionalRecords(0L, Compression.NONE, pid, epoch, 0, 0,
                new SimpleRecord(mockTime.milliseconds(), "a".getBytes())), 0);
        List<EpochEntry> epochEntries = log.leaderEpochCache().epochEntries();
        List<String> epochCheckpoint = Files.readAllLines(LeaderEpochCheckpointFile.newFile(logDir).toPath());

        // offset 1: the ABORT marker, which the leader removed by compaction before the follower fetched it
        // offset 2: the reset, written in the leader epoch 1, is the next batch which the follower fetches
        assertThrows(IllegalStateException.class, () -> appendAsFollower(log, mirrorPidResetRecords(2L, 1), 1));
        assertEquals(1L, log.logEndOffset());
        assertEquals(epochEntries, log.leaderEpochCache().epochEntries());
        assertEquals(epochCheckpoint, Files.readAllLines(LeaderEpochCheckpointFile.newFile(logDir).toPath()));
        assertEquals(Map.entry(0, 1L), log.leaderEpochCache().endOffsetFor(0, log.logEndOffset()));

        // The aborted record is not returned to a read_committed consumer after a restart
        log.close();
        UnifiedLog reloadedLog = createLog(logDir, logConfig);
        reloadedLog.updateHighWatermark(reloadedLog.logEndOffset());
        assertEmptyFetch(reloadedLog, 0L, FetchIsolation.TXN_COMMITTED, 0L);

        // The append is accepted once the ABORT marker is fetched as well
        appendAsFollower(reloadedLog, abortMarker(1L, pid, epoch), 0);
        appendAsFollower(reloadedLog, mirrorPidResetRecords(2L, 1), 1);
        assertEquals(3L, reloadedLog.logEndOffset());
        assertEquals(List.of(new EpochEntry(0, 0L), new EpochEntry(1, 2L)), reloadedLog.leaderEpochCache().epochEntries());
    }

    @Test
    public void testMirrorPidResetRejectedAfterRetentionDeletedTheTransaction() throws IOException {
        UnifiedLog log = createLog(logDir, new LogTestUtils.LogConfigBuilder().retentionMs(1000).build());
        long pid = 5L;
        short epoch = 0;

        // offset 0: a transaction which is not aborted, and which retention then deletes
        appendAsFollower(log, MemoryRecords.withTransactionalRecords(0L, Compression.NONE, pid, epoch, 0, 0,
                new SimpleRecord(mockTime.milliseconds(), "a".getBytes())), 0);
        log.updateHighWatermark(log.logEndOffset());
        log.roll();
        mockTime.sleep(1001);
        assertTrue(log.deleteOldSegments() > 0);
        assertEquals(1L, log.logStartOffset());

        // offset 1: the reset is rejected, as the producer state still tracks the transaction
        assertThrows(IllegalStateException.class, () -> appendAsFollower(log, mirrorPidResetRecords(1L, 0), 0));
        assertEquals(1L, log.logEndOffset());
    }

    @Test
    public void testTruncateBelowMirrorPidResetRebuildsProducerState() throws IOException {
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder().build();
        UnifiedLog log = createLog(logDir, logConfig);
        long pid = 5L;
        short epoch = 0;

        // offsets 0-1: a transaction, offset 2: its ABORT marker, offset 3: the reset
        appendAsFollower(log, MemoryRecords.withTransactionalRecords(0L, Compression.NONE, pid, epoch, 0, 0,
                new SimpleRecord(mockTime.milliseconds(), "a".getBytes()), new SimpleRecord(mockTime.milliseconds(), "b".getBytes())), 0);
        appendAsFollower(log, abortMarker(2L, pid, epoch), 0);
        appendAsFollower(log, mirrorPidResetRecords(3L, 0), 0);
        log.updateHighWatermark(log.logEndOffset());
        assertTrue(log.producerStateManager().isEmpty());

        // The truncation removes the ABORT marker and the reset, so the transaction is ongoing again
        log.truncateTo(2L);
        assertEquals(Set.of(pid), log.producerStateManager().activeProducers().keySet());
        assertEquals(Optional.of(0L), log.firstUnstableOffset());

        // The producer state must be the same after a clean restart
        log.close();
        log = createLog(logDir, logConfig);
        assertEquals(Set.of(pid), log.producerStateManager().activeProducers().keySet());
        assertEquals(Optional.of(0L), log.firstUnstableOffset());

        // The ABORT marker is replicated again and must be recorded in the transaction index
        appendAsFollower(log, abortMarker(2L, pid, epoch), 0);
        assertEquals(List.of(new AbortedTxn().setProducerId(pid).setFirstOffset(0L).setLastOffset(2L).setLastStableOffset(3L)),
                LogTestUtils.allAbortedTransactions(log));
    }

    @Test
    public void testTruncationDoesNotRestoreExpiredProducer() throws IOException {
        UnifiedLog log = createLog(logDir, new LogTestUtils.LogConfigBuilder().build());
        long pid = 5L;
        short epoch = 0;

        // offset 0: a batch of an idempotent producer, offset 1: a record without a producer id
        log.appendAsLeader(MemoryRecords.withIdempotentRecords(Compression.NONE, pid, epoch, 0,
                new SimpleRecord(mockTime.milliseconds(), "a".getBytes())), 0);
        log.appendAsLeader(MemoryRecords.withRecords(Compression.NONE,
                new SimpleRecord(mockTime.milliseconds(), "b".getBytes())), 0);

        mockTime.sleep(producerStateManagerConfig.producerIdExpirationMs());
        log.removeExpiredProducers(mockTime.milliseconds());
        assertEquals(Map.of(), log.producerStateManager().activeProducers());

        // The batch of the producer is below the truncation offset
        log.truncateTo(1L);
        assertEquals(Map.of(), log.producerStateManager().activeProducers());

        // The sequence 1 is skipped, which is accepted only if the producer is unknown
        LogAppendInfo appendInfo = log.appendAsLeader(MemoryRecords.withIdempotentRecords(Compression.NONE, pid, epoch, 2,
                new SimpleRecord(mockTime.milliseconds(), "c".getBytes())), 0);
        assertEquals(1L, appendInfo.firstOffset());
    }

    private enum MirrorPidResetReplay {
        SEPARATE_APPENDS,
        SINGLE_APPEND,
        RESET_WITH_FOLLOWING_BATCH,
        RESET_WITH_PRECEDING_BATCHES,
        UNCLEAN_SHUTDOWN,
        RELOAD_FROM_SNAPSHOT_BEFORE_SOURCE_DATA,
        RELOAD_FROM_SNAPSHOT_BEFORE_RESET
    }

    private LogCaptureAppender captureProducerStateManagerErrors() {
        LogCaptureAppender appender = LogCaptureAppender.createAndRegister(ProducerStateManager.class);
        appender.setClassLogger(ProducerStateManager.class, Level.ERROR);
        return appender;
    }

    private MemoryRecords concatenate(MemoryRecords... records) {
        ByteBuffer buffer = ByteBuffer.allocate(Arrays.stream(records).mapToInt(MemoryRecords::sizeInBytes).sum());
        Arrays.stream(records).forEach(r -> buffer.put(r.buffer().duplicate()));
        buffer.flip();
        return MemoryRecords.readableRecords(buffer);
    }

    private MemoryRecords abortMarker(long offset, long producerId, short producerEpoch) {
        ByteBuffer buffer = ByteBuffer.allocate(256);
        MemoryRecords.writeEndTransactionalMarker(buffer, offset, mockTime.milliseconds(), 0, producerId, producerEpoch,
                new EndTransactionMarker(ControlRecordType.ABORT, 0));
        buffer.flip();
        return MemoryRecords.readableRecords(buffer);
    }

    private MemoryRecords mirrorPidResetRecords(long offset, int leaderEpoch) {
        return MemoryRecords.withMirrorPidResetRecord(offset, mockTime.milliseconds(), leaderEpoch, ByteBuffer.allocate(256),
                new MirrorPidResetRecord().setVersion(ControlRecordUtils.MIRROR_PID_RESET_CURRENT_VERSION));
    }

    private void appendAsFollower(UnifiedLog log, MemoryRecords records, int leaderEpoch) {
        records.batches().forEach(b -> b.setPartitionLeaderEpoch(leaderEpoch));
        log.appendAsFollower(records, leaderEpoch);
    }

    private LeaderEpochFileCache epochCache(UnifiedLog log) {
        return log.leaderEpochCache();
    }

    private UnifiedLog createLog(File dir, LogConfig config) throws IOException {
        return createLog(dir, config, false);
    }

    private UnifiedLog createLog(File dir, LogConfig config, boolean remoteStorageSystemEnable) throws IOException {
        return createLog(dir, config, 0L, 0L, brokerTopicStats, mockTime.scheduler, mockTime,
                producerStateManagerConfig, true, Optional.empty(), remoteStorageSystemEnable);
    }

    private UnifiedLog createLog(File dir, LogConfig config, long recoveryPoint) throws IOException {
        return createLog(dir, config, 0L, recoveryPoint, brokerTopicStats, mockTime.scheduler, mockTime,
                producerStateManagerConfig, true, Optional.empty(), false);
    }

    private UnifiedLog createLog(File dir, LogConfig config, LogOffsetsListener logOffsetsListener) throws IOException {
        UnifiedLog log = UnifiedLog.create(
                dir, config, 0L, 0L, mockTime.scheduler, brokerTopicStats, mockTime,
                3600000, producerStateManagerConfig,
                TransactionLogConfig.PRODUCER_ID_EXPIRATION_CHECK_INTERVAL_MS_DEFAULT,
                new LogDirFailureChannel(10), true, Optional.empty(), new ConcurrentHashMap<>(),
                false, logOffsetsListener);
        logsToClose.add(log);
        return log;
    }

    private UnifiedLog createLog(File dir, LogConfig config, ProducerStateManagerConfig psmConfig) throws IOException {
        UnifiedLog log = UnifiedLog.create(
                dir, config, 0L, 0L, mockTime.scheduler, brokerTopicStats, mockTime,
                3600000, psmConfig,
                TransactionLogConfig.PRODUCER_ID_EXPIRATION_CHECK_INTERVAL_MS_DEFAULT,
                new LogDirFailureChannel(10), true, Optional.empty(), new ConcurrentHashMap<>(),
                false, LogOffsetsListener.NO_OP_OFFSETS_LISTENER);
        logsToClose.add(log);
        return log;
    }

    private UnifiedLog createLog(
            File dir,
            LogConfig config,
            long logStartOffset,
            long recoveryPoint,
            BrokerTopicStats brokerTopicStats,
            Scheduler scheduler,
            MockTime time,
            ProducerStateManagerConfig producerStateManagerConfig,
            boolean lastShutdownClean,
            Optional<Uuid> topicId,
            boolean remoteStorageSystemEnable) throws IOException {
        return createLog(dir, config, logStartOffset, recoveryPoint, brokerTopicStats, scheduler, time,
                producerStateManagerConfig, lastShutdownClean, topicId, remoteStorageSystemEnable,
                TransactionLogConfig.PRODUCER_ID_EXPIRATION_CHECK_INTERVAL_MS_DEFAULT);
    }

    private UnifiedLog createLog(
            File dir,
            LogConfig config,
            long logStartOffset,
            long recoveryPoint,
            BrokerTopicStats brokerTopicStats,
            Scheduler scheduler,
            MockTime time,
            ProducerStateManagerConfig producerStateManagerConfig,
            boolean lastShutdownClean,
            Optional<Uuid> topicId,
            boolean remoteStorageSystemEnable,
            int producerIdExpirationCheckIntervalMs) throws IOException {

        UnifiedLog log = UnifiedLog.create(
                dir,
                config,
                logStartOffset,
                recoveryPoint,
                scheduler,
                brokerTopicStats,
                time,
                3600000,
                producerStateManagerConfig,
                producerIdExpirationCheckIntervalMs,
                new LogDirFailureChannel(10),
                lastShutdownClean,
                topicId,
                new ConcurrentHashMap<>(),
                remoteStorageSystemEnable,
                LogOffsetsListener.NO_OP_OFFSETS_LISTENER
        );

        logsToClose.add(log);
        return log;
    }

    public static MemoryRecords singletonRecords(byte[] value, long timestamp) {
        return singletonRecords(value, null, Compression.NONE, timestamp, RecordBatch.CURRENT_MAGIC_VALUE);
    }

    public static MemoryRecords singletonRecords(
            byte[] value
    ) {
        return records(List.of(new SimpleRecord(RecordBatch.NO_TIMESTAMP, null, value)),
                RecordBatch.CURRENT_MAGIC_VALUE,
                Compression.NONE,
                RecordBatch.NO_PRODUCER_ID,
                RecordBatch.NO_PRODUCER_EPOCH,
                RecordBatch.NO_SEQUENCE,
                0,
                RecordBatch.NO_PARTITION_LEADER_EPOCH
        );
    }

    public static MemoryRecords singletonRecords(
            byte[] value,
            byte[] key,
            Compression codec,
            long timestamp,
            byte magicValue
    ) {
        return records(List.of(new SimpleRecord(timestamp, key, value)),
                magicValue, codec,
                RecordBatch.NO_PRODUCER_ID,
                RecordBatch.NO_PRODUCER_EPOCH,
                RecordBatch.NO_SEQUENCE,
                0,
                RecordBatch.NO_PARTITION_LEADER_EPOCH
        );
    }

    public static MemoryRecords singletonRecords(byte[] value, byte[] key, long timestamp) {
        return singletonRecords(value, key, Compression.NONE, timestamp, RecordBatch.CURRENT_MAGIC_VALUE);
    }

    public static MemoryRecords records(List<SimpleRecord> records) {
        return records(records, RecordBatch.CURRENT_MAGIC_VALUE, Compression.NONE, RecordBatch.NO_PRODUCER_ID,
                RecordBatch.NO_PRODUCER_EPOCH, RecordBatch.NO_SEQUENCE, 0L, RecordBatch.NO_PARTITION_LEADER_EPOCH);
    }

    public static MemoryRecords records(List<SimpleRecord> records, long baseOffset) {
        return records(records, RecordBatch.CURRENT_MAGIC_VALUE, Compression.NONE, RecordBatch.NO_PRODUCER_ID,
                RecordBatch.NO_PRODUCER_EPOCH, RecordBatch.NO_SEQUENCE, baseOffset, RecordBatch.NO_PARTITION_LEADER_EPOCH);
    }

    public static MemoryRecords records(List<SimpleRecord> records, long baseOffset, int partitionLeaderEpoch) {
        return records(records, RecordBatch.CURRENT_MAGIC_VALUE, Compression.NONE, RecordBatch.NO_PRODUCER_ID,
                RecordBatch.NO_PRODUCER_EPOCH, RecordBatch.NO_SEQUENCE, baseOffset, partitionLeaderEpoch);
    }

    public static MemoryRecords records(List<SimpleRecord> records, byte magicValue, Compression compression) {
        return records(records, magicValue, compression, RecordBatch.NO_PRODUCER_ID,
                RecordBatch.NO_PRODUCER_EPOCH, RecordBatch.NO_SEQUENCE, 0L, RecordBatch.NO_PARTITION_LEADER_EPOCH);
    }

    public static MemoryRecords records(List<SimpleRecord> records,
                                        byte magicValue,
                                        Compression compression,
                                        long producerId,
                                        short producerEpoch,
                                        int sequence,
                                        long baseOffset,
                                        int partitionLeaderEpoch) {
        ByteBuffer buf = ByteBuffer.allocate(DefaultRecordBatch.sizeInBytes(records));
        MemoryRecordsBuilder builder = MemoryRecords.builder(buf, magicValue, compression, TimestampType.CREATE_TIME, baseOffset,
                System.currentTimeMillis(), producerId, producerEpoch, sequence, false, partitionLeaderEpoch);
        for (SimpleRecord record : records) {
            builder.append(record);
        }
        return builder.build();
    }

    /**
     * Test RetentionSizeInPercent metric for regular (non-tiered) topics.
     * The metric should only be reported for non-tiered topics with size-based retention configured.
     *
     * @param remoteLogStorageEnable whether remote log storage is enabled
     * @param remoteLogCopyDisable whether remote log copy is disabled (only relevant when remote storage is enabled)
     * @param expectedSizeInPercent expected percentage value after retention cleanup
     */
    @ParameterizedTest
    @CsvSource({
        // Remote storage enabled with copy enabled: metric handled by RemoteLogManager, returns 0 here
        "true, false, 0",
        // Remote storage enabled but copy disabled: metric should be calculated (100%)
        "true, true, 100",
        // Remote storage disabled: metric should be calculated (100%)
        "false, false, 100",
        // Remote storage disabled (remoteLogCopyDisable is ignored): metric should be calculated (100%)
        "false, true, 100"
    })
    public void testRetentionSizeInPercentMetric(
            boolean remoteLogStorageEnable,
            boolean remoteLogCopyDisable,
            int expectedSizeInPercent
    ) throws IOException {
        Supplier<MemoryRecords> records = () -> singletonRecords("test".getBytes());
        int recordSize = records.get().sizeInBytes();
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder()
                .segmentBytes(recordSize * 5)
                .retentionBytes(recordSize * 10L)
                .remoteLogStorageEnable(remoteLogStorageEnable)
                .remoteLogCopyDisable(remoteLogCopyDisable)
                .build();
        log = createLog(logDir, logConfig, true);

        String metricName = "name=RetentionSizeInPercent,topic=" + log.topicPartition().topic() +
                ",partition=" + log.topicPartition().partition();

        // Append some messages to create 3 segments (15 records / 5 records per segment = 3 segments)
        for (int i = 0; i < 15; i++) {
            log.appendAsLeader(records.get(), 0);
        }

        // Before deletion, calculate what the percentage should be
        // Total size = 15 * recordSize, retention = 10 * recordSize
        // Percentage = (15 * 100) / 10 = 150% (for non-tiered topics)
        if (!remoteLogStorageEnable || remoteLogCopyDisable) {
            assertEquals(150, log.calculateRetentionSizeInPercent());
        }

        log.updateHighWatermark(log.logEndOffset());
        // For tiered storage tests, simulate remote storage having the data
        if (remoteLogStorageEnable) {
            log.updateHighestOffsetInRemoteStorage(9);
        }
        log.deleteOldSegments();

        // After deletion: log size should be ~10 * recordSize (2 segments), retention = 10 * recordSize
        // Percentage = (10 * 100) / 10 = 100% (for non-tiered topics)
        // Verify via Yammer metric (JMX)
        assertEquals(expectedSizeInPercent, yammerMetricValue(metricName));
        assertEquals(2, log.numberOfSegments(), "should have 2 segments after deletion");
    }

    @Test
    public void testRetentionSizeInPercentWithInfiniteRetention() throws IOException {
        Supplier<MemoryRecords> records = () -> singletonRecords("test".getBytes());
        // Create log with no retention configured (retentionBytes = -1 means unlimited)
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder()
                .segmentBytes(records.get().sizeInBytes() * 5)
                .retentionBytes(-1L)
                .build();
        log = createLog(logDir, logConfig, false);

        String metricName = "name=RetentionSizeInPercent,topic=" + log.topicPartition().topic() +
                ",partition=" + log.topicPartition().partition();

        for (int i = 0; i < 10; i++) {
            log.appendAsLeader(records.get(), 0);
        }

        // With unlimited retention, the metric should be 0
        assertEquals(0, log.calculateRetentionSizeInPercent());

        log.updateHighWatermark(log.logEndOffset());
        log.deleteOldSegments();

        // After deleteOldSegments, metric should still be 0
        // Verify via Yammer metric (JMX)
        assertEquals(0, yammerMetricValue(metricName));
    }

    /**
     * Test that verifies the RetentionSizeInPercent metric is always updated in the finally block
     * of deleteOldSegments(), even when an exception is thrown during deletion.
     * This ensures the metric is calculated even when log deletion encounters errors.
     */
    @Test
    public void testRetentionSizeInPercentMetricUpdatedOnDeletionError() throws IOException {
        Supplier<MemoryRecords> records = () -> singletonRecords("test".getBytes());
        int recordSize = records.get().sizeInBytes();

        // Create log with retention smaller than data to force deletion
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder()
                .segmentBytes(recordSize * 5)
                .retentionBytes(recordSize * 10L)
                .build();
        log = createLog(logDir, logConfig, false);

        String metricName = "name=RetentionSizeInPercent,topic=" + log.topicPartition().topic() +
                ",partition=" + log.topicPartition().partition();

        // Append messages to create multiple segments (15 records / 5 per segment = 3 segments)
        for (int i = 0; i < 15; i++) {
            log.appendAsLeader(records.get(), 0);
        }
        assertEquals(3, log.numberOfSegments(), "Should have 3 segments");

        log.updateHighWatermark(log.logEndOffset());

        // First call to initialize the metric normally
        log.deleteOldSegments();
        assertEquals(100, yammerMetricValue(metricName), "Metric should be 100% after initial deletion");

        // Add more data to change the metric value
        for (int i = 0; i < 10; i++) {
            log.appendAsLeader(records.get(), 0);
        }
        log.updateHighWatermark(log.logEndOffset());

        // Create a spy and make config() throw on first call, but work normally on subsequent calls
        // This simulates an error in the try block while allowing the finally block to succeed
        // The config() method is called in both the try block and calculateRetentionSizeInPercent()
        UnifiedLog spyLog = spy(log);
        doThrow(new RuntimeException("Simulated error during deletion"))
                .doCallRealMethod()  // Allow subsequent calls to work (for finally block)
                .when(spyLog).config();

        // Call deleteOldSegments on the spy - it should throw due to config() error
        // But the finally block should still execute and update the metric
        assertThrows(RuntimeException.class, spyLog::deleteOldSegments);

        // Verify the metric was still updated in the finally block despite the exception
        // After adding 10 more records (2 more segments), total = 4 segments = 20 records
        // Percentage = (20 * 100) / 10 = 200%
        assertEquals(200, yammerMetricValue(metricName),
                "Metric should be updated in finally block even when exception occurs");
    }

    @Test
    public void testReadWithMinMessage() throws IOException {
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder()
                .segmentBytes(72)
                .build();
        log = createLog(logDir, logConfig);
        int[] messageIds = IntStream.concat(
                IntStream.range(0, 50),
                IntStream.iterate(50, i -> i < 200, i -> i + 7)
        ).toArray();
        SimpleRecord[] records = Arrays.stream(messageIds)
                .mapToObj(id -> new SimpleRecord(String.valueOf(id).getBytes()))
                .toArray(SimpleRecord[]::new);

        // now test the case that we give the offsets and use non-sequential offsets
        for (int i = 0; i < records.length; i++) {
            log.appendAsFollower(
                    MemoryRecords.withRecords(messageIds[i], Compression.NONE, 0, records[i]),
                    Integer.MAX_VALUE
            );
        }

        int maxMessageId = Arrays.stream(messageIds).max().getAsInt();
        for (int i = 50; i < maxMessageId; i++) {
            int offset = i;
            int idx = IntStream.range(0, messageIds.length)
                    .filter(j -> messageIds[j] >= offset)
                    .findFirst()
                    .getAsInt();

            List<FetchDataInfo> fetchResults = List.of(
                    log.read(i, 1, FetchIsolation.LOG_END, true),
                    log.read(i, 100000, FetchIsolation.LOG_END, true),
                    log.read(i, 100, FetchIsolation.LOG_END, true)
            );
            for (FetchDataInfo fetchDataInfo : fetchResults) {
                Record read = TestUtils.records(fetchDataInfo.records).iterator().next();
                assertEquals(messageIds[idx], read.offset(), "Offset read should match message id.");
                assertEquals(records[idx], new SimpleRecord(read), "Message should match appended.");
            }
        }
    }

    @Test
    public void testReadWithTooSmallMaxLength() throws IOException {
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder()
                .segmentBytes(72)
                .build();
        log = createLog(logDir, logConfig);
        int[] messageIds = IntStream.concat(
                IntStream.range(0, 50),
                IntStream.iterate(50, i -> i < 200, i -> i + 7)
        ).toArray();
        SimpleRecord[] records = Arrays.stream(messageIds)
                .mapToObj(id -> new SimpleRecord(String.valueOf(id).getBytes()))
                .toArray(SimpleRecord[]::new);

        // now test the case that we give the offsets and use non-sequential offsets
        for (int i = 0; i < records.length; i++) {
            log.appendAsFollower(
                    MemoryRecords.withRecords(messageIds[i], Compression.NONE, 0, records[i]),
                    Integer.MAX_VALUE
            );
        }

        int maxMessageId = Arrays.stream(messageIds).max().getAsInt();
        for (int i = 50; i < maxMessageId; i++) {
            assertEquals(MemoryRecords.EMPTY, log.read(i, 0, FetchIsolation.LOG_END, false).records);

            // we return an incomplete message instead of an empty one for the case below
            // we use this mechanism to tell consumers of the fetch request version 2 and below that the message size is
            // larger than the fetch size
            // in fetch request version 3, we no longer need this as we return oversized messages from the first non-empty
            // partition
            FetchDataInfo fetchInfo = log.read(i, 1, FetchIsolation.LOG_END, false);
            assertTrue(fetchInfo.firstEntryIncomplete);
            assertInstanceOf(FileRecords.class, fetchInfo.records);
            assertEquals(1, fetchInfo.records.sizeInBytes());
        }
    }

    /**
     * Test reading at the boundary of the log, specifically
     * - reading from the logEndOffset should give an empty message set
     * - reading from the maxOffset should give an empty message set
     * - reading beyond the log end offset should throw an OffsetOutOfRangeException
     */
    @Test
    public void testReadOutOfRange() throws IOException {
        // create empty log files to simulate a log starting at offset 1024
        Files.createFile(LogFileUtils.logFile(logDir, 1024).toPath());
        Files.createFile(LogFileUtils.offsetIndexFile(logDir, 1024).toPath());

        // set up replica log starting with offset 1024 and with one message (at offset 1024)
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder()
                .segmentBytes(1024)
                .build();
        log = createLog(logDir, logConfig);
        log.appendAsLeader(MemoryRecords.withRecords(Compression.NONE, new SimpleRecord("42".getBytes())), 0);

        assertEquals(
                0,
                log.read(1025, 1000, FetchIsolation.LOG_END, true).records.sizeInBytes(),
                "Reading at the log end offset should produce 0 byte read."
        );

        assertThrows(OffsetOutOfRangeException.class, () -> log.read(0, 1000, FetchIsolation.LOG_END, true));
        assertThrows(OffsetOutOfRangeException.class, () -> log.read(1026, 1000, FetchIsolation.LOG_END, true));
    }

    @Test
    public void testFlushingEmptyActiveSegments() throws IOException {
        log = createLog(logDir, new LogConfig(new Properties()));
        MemoryRecords message = MemoryRecords.withRecords(
                Compression.NONE,
                new SimpleRecord(mockTime.milliseconds(), null, "Test".getBytes())
        );

        log.appendAsLeader(message, 0);
        log.roll();
        assertEquals(2, logDir.listFiles(f -> f.getName().endsWith(".log")).length);
        assertEquals(1, logDir.listFiles(f -> f.getName().endsWith(".index")).length);
        assertEquals(0, log.activeSegment().size());
        log.flush(true);
        assertEquals(2, logDir.listFiles(f -> f.getName().endsWith(".log")).length);
        assertEquals(2, logDir.listFiles(f -> f.getName().endsWith(".index")).length);
    }

    /**
     * Test that covers reads and writes on a multisegment log. This test appends a bunch of messages
     * and then reads them all back and checks that the message read and offset matches what was appended.
     */
    @Test
    public void testLogRolls() throws IOException, InterruptedException {
        // create a multipart log with 100 messages
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder()
                .segmentBytes(100)
                .build();
        log = createLog(logDir, logConfig);
        int numMessages = 100;
        MemoryRecords[] messageSets = IntStream.range(0, numMessages)
                .mapToObj(i -> MemoryRecords.withRecords(
                        Compression.NONE,
                        new SimpleRecord(mockTime.milliseconds(), null, String.valueOf(i).getBytes()))
                ).toArray(MemoryRecords[]::new);
        for (MemoryRecords messageSet : messageSets) {
            log.appendAsLeader(messageSet, 0);
        }
        log.flush(false);

        // do successive reads to ensure all our messages are there
        long offset = 0L;
        for (int i = 0; i < numMessages; i++) {
            Iterable<? extends RecordBatch> batches = log.read(offset, 1024 * 1024, FetchIsolation.LOG_END, true).records.batches();
            RecordBatch head = batches.iterator().next();
            assertEquals(offset, head.lastOffset(), "Offsets not equal");

            Record expected = TestUtils.records(messageSets[i]).iterator().next();
            Record actual = TestUtils.records(head).get(0);
            assertEquals(expected.key(), actual.key(), "Keys not equal at offset " + offset);
            assertEquals(expected.value(), actual.value(), "Values not equal at offset " + offset);
            assertEquals(expected.timestamp(), actual.timestamp(), "Timestamps not equal at offset " + offset);
            offset = head.lastOffset() + 1;
        }
        Records lastRead = log.read(numMessages, 1024 * 1024, FetchIsolation.LOG_END, true).records;
        assertFalse(TestUtils.records(lastRead).iterator().hasNext(), "Should be no more messages");

        // check that rolling the log forced a flush, the flush is async so retry in case of failure
        TestUtils.retryOnExceptionWithTimeout(1000L, () ->
                assertTrue(log.recoveryPoint() >= log.activeSegment().baseOffset(), "Log roll should have forced flush")
        );
    }

    /**
     * Test reads at offsets that fall within compressed message set boundaries.
     */
    @Test
    public void testCompressedMessages() throws IOException {
        // this log should roll after every message set
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder()
                .segmentBytes(110)
                .build();
        log = createLog(logDir, logConfig);

        // append 2 compressed message sets, each with two messages giving offsets 0, 1, 2, 3
        log.appendAsLeader(MemoryRecords.withRecords(Compression.gzip().build(),
                new SimpleRecord("hello".getBytes()), new SimpleRecord("there".getBytes())), 0);
        log.appendAsLeader(MemoryRecords.withRecords(Compression.gzip().build(),
                new SimpleRecord("alpha".getBytes()), new SimpleRecord("beta".getBytes())), 0);

        // we should always get the first message in the compressed set when reading any offset in the set
        assertEquals(0, read(log, 0).iterator().next().offset(), "Read at offset 0 should produce 0");
        assertEquals(0, read(log, 1).iterator().next().offset(), "Read at offset 1 should produce 0");
        assertEquals(2, read(log, 2).iterator().next().offset(), "Read at offset 2 should produce 2");
        assertEquals(2, read(log, 3).iterator().next().offset(), "Read at offset 3 should produce 2");
    }

    private Iterable<Record> read(UnifiedLog log, long offset) throws IOException {
        return TestUtils.records(log.read(offset, 4096, FetchIsolation.LOG_END, true).records);
    }

    /**
     * Test garbage collecting old segments
     */
    @Test
    public void testThatGarbageCollectingSegmentsDoesntChangeOffset() throws IOException {
        for (int messagesToAppend : List.of(0, 1, 25)) {
            logDir.mkdirs();
            // first test a log segment starting at 0
            LogConfig logConfig = new LogTestUtils.LogConfigBuilder()
                    .segmentBytes(100)
                    .retentionMs(0)
                    .build();
            UnifiedLog testLog = createLog(logDir, logConfig);
            for (int i = 0; i < messagesToAppend; i++) {
                testLog.appendAsLeader(MemoryRecords.withRecords(Compression.NONE,
                        new SimpleRecord(mockTime.milliseconds() - 10, null, String.valueOf(i).getBytes())), 0);
            }

            long currOffset = testLog.logEndOffset();
            assertEquals(currOffset, messagesToAppend);

            // time goes by; the log file is deleted
            testLog.updateHighWatermark(currOffset);
            testLog.deleteOldSegments();

            assertEquals(currOffset, testLog.logEndOffset(), "Deleting segments shouldn't have changed the logEndOffset");
            assertEquals(1, testLog.numberOfSegments(), "We should still have one segment left");
            assertEquals(0, testLog.deleteOldSegments(), "Further collection shouldn't delete anything");
            assertEquals(currOffset, testLog.logEndOffset(), "Still no change in the logEndOffset");
            assertEquals(currOffset,
                    testLog.appendAsLeader(MemoryRecords.withRecords(Compression.NONE,
                            new SimpleRecord(mockTime.milliseconds(), null, "hello".getBytes())), 0).firstOffset(),
                    "Should still be able to append and should get the logEndOffset assigned to the new append");

            // cleanup the log
            logsToClose.remove(testLog);
            testLog.delete();
        }
    }

    /**
     * MessageSet size shouldn't exceed the config.segmentSize, check that it is properly enforced by
     * appending a message set larger than the config.segmentSize setting and checking that an exception is thrown.
     */
    @Test
    public void testMessageSetSizeCheck() throws IOException {
        MemoryRecords messageSet = MemoryRecords.withRecords(Compression.NONE,
                new SimpleRecord("You".getBytes()), new SimpleRecord("bethe".getBytes()));
        // append messages to log
        int configSegmentSize = messageSet.sizeInBytes() - 1;
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder()
                .segmentBytes(configSegmentSize)
                .build();
        log = createLog(logDir, logConfig);

        assertThrows(RecordBatchTooLargeException.class, () -> log.appendAsLeader(messageSet, 0));
    }

    @ParameterizedTest
    @EnumSource(value = AppendOrigin.class, names = "REPLICATION", mode = EnumSource.Mode.EXCLUDE)
    public void testSegmentSizeCheckForNonReplicationOrigins(AppendOrigin origin) throws IOException {
        MemoryRecords records = MemoryRecords.withRecords(0, Compression.NONE, 0,
                new SimpleRecord("You".getBytes()), new SimpleRecord("bethe".getBytes()));
        log = createLog(logDir, new LogTestUtils.LogConfigBuilder()
                .segmentBytes(records.sizeInBytes() - 1)
                .maxMessageBytes(records.sizeInBytes())
                .build());

        assertThrows(RecordBatchTooLargeException.class, () -> log.appendAsLeader(records, 0, origin));
    }

    @Test
    public void testSegmentSizeCheckInAppendAsFollower() throws IOException {
        MemoryRecords records = MemoryRecords.withRecords(0, Compression.NONE, 0,
                new SimpleRecord("You".getBytes()), new SimpleRecord("bethe".getBytes()));
        log = createLog(logDir, new LogTestUtils.LogConfigBuilder()
                .segmentBytes(records.sizeInBytes() - 1)
                .maxMessageBytes(records.sizeInBytes())
                .build());

        log.appendAsFollower(records, Integer.MAX_VALUE);

        assertEquals(2L, log.logEndOffset());
        assertEquals(1, log.numberOfSegments());
        assertEquals(records.sizeInBytes(), log.activeSegment().size());
    }

    @Test
    public void testSegmentSizeCheckInAppendAsFollowerWithNonEmptySegment() throws IOException {
        MemoryRecords first = MemoryRecords.withRecords(0, Compression.NONE, 0,
                new SimpleRecord("small".getBytes()));
        MemoryRecords oversized = MemoryRecords.withRecords(1, Compression.NONE, 0,
                new SimpleRecord("This record set is larger than the configured segment size.".getBytes()),
                new SimpleRecord("More padding for the oversized record set.".getBytes()));
        MemoryRecords last = MemoryRecords.withRecords(3, Compression.NONE, 0,
                new SimpleRecord("small".getBytes()));
        log = createLog(logDir, new LogTestUtils.LogConfigBuilder()
                .segmentBytes(oversized.sizeInBytes() - 1)
                .build());

        log.appendAsFollower(first, Integer.MAX_VALUE);
        log.appendAsFollower(oversized, Integer.MAX_VALUE);

        assertEquals(3L, log.logEndOffset());
        assertEquals(2, log.numberOfSegments());
        assertEquals(oversized.sizeInBytes(), log.activeSegment().size());

        log.appendAsFollower(last, Integer.MAX_VALUE);

        assertEquals(4L, log.logEndOffset());
        assertEquals(3, log.numberOfSegments());
        assertEquals(last.sizeInBytes(), log.activeSegment().size());
    }

    @Test
    public void testCompactedTopicConstraints() throws IOException {
        SimpleRecord keyedMessage = new SimpleRecord("and here it is".getBytes(), "this message has a key".getBytes());
        SimpleRecord anotherKeyedMessage = new SimpleRecord("another key".getBytes(), "this message also has a key".getBytes());
        SimpleRecord unkeyedMessage = new SimpleRecord("this message does not have a key".getBytes());

        MemoryRecords messageSetWithUnkeyedMessage = MemoryRecords.withRecords(Compression.NONE, unkeyedMessage, keyedMessage);
        MemoryRecords messageSetWithOneUnkeyedMessage = MemoryRecords.withRecords(Compression.NONE, unkeyedMessage);
        MemoryRecords messageSetWithCompressedKeyedMessage = MemoryRecords.withRecords(Compression.gzip().build(), keyedMessage);
        MemoryRecords messageSetWithCompressedUnkeyedMessage = MemoryRecords.withRecords(Compression.gzip().build(), keyedMessage, unkeyedMessage);
        MemoryRecords messageSetWithKeyedMessage = MemoryRecords.withRecords(Compression.NONE, keyedMessage);
        MemoryRecords messageSetWithKeyedMessages = MemoryRecords.withRecords(Compression.NONE, keyedMessage, anotherKeyedMessage);

        LogConfig logConfig = new LogTestUtils.LogConfigBuilder()
                .cleanupPolicy(TopicConfig.CLEANUP_POLICY_COMPACT)
                .build();
        log = createLog(logDir, logConfig);

        String errorMsgPrefix = "Compacted topic cannot accept message without key";

        RecordValidationException e = assertThrows(RecordValidationException.class,
                () -> log.appendAsLeader(messageSetWithUnkeyedMessage, 0));
        assertInstanceOf(InvalidRecordException.class, e.invalidException());
        assertEquals(1, e.recordErrors().size());
        assertEquals(0, e.recordErrors().get(0).batchIndex);
        assertTrue(e.recordErrors().get(0).message.startsWith(errorMsgPrefix));

        e = assertThrows(RecordValidationException.class,
                () -> log.appendAsLeader(messageSetWithOneUnkeyedMessage, 0));
        assertInstanceOf(InvalidRecordException.class, e.invalidException());
        assertEquals(1, e.recordErrors().size());
        assertEquals(0, e.recordErrors().get(0).batchIndex);
        assertTrue(e.recordErrors().get(0).message.startsWith(errorMsgPrefix));

        e = assertThrows(RecordValidationException.class,
                () -> log.appendAsLeader(messageSetWithCompressedUnkeyedMessage, 0));
        assertInstanceOf(InvalidRecordException.class, e.invalidException());
        assertEquals(1, e.recordErrors().size());
        assertEquals(1, e.recordErrors().get(0).batchIndex);  // batch index is 1
        assertTrue(e.recordErrors().get(0).message.startsWith(errorMsgPrefix));

        // check if metric for NoKeyCompactedTopicRecordsPerSec is logged
        assertEquals(1, KafkaYammerMetrics.defaultRegistry().allMetrics().keySet().stream()
                .filter(k -> k.getMBeanName().endsWith(BrokerTopicMetrics.NO_KEY_COMPACTED_TOPIC_RECORDS_PER_SEC))
                .count());
        assertTrue(meterCount(BrokerTopicMetrics.NO_KEY_COMPACTED_TOPIC_RECORDS_PER_SEC) > 0);

        // the following should succeed without any InvalidMessageException
        log.appendAsLeader(messageSetWithKeyedMessage, 0);
        log.appendAsLeader(messageSetWithKeyedMessages, 0);
        log.appendAsLeader(messageSetWithCompressedKeyedMessage, 0);
    }

    /**
     * End-to-end produce-path enforcement of the per-record decompressed-body-size limit
     * (max.decompressed.message.bytes): a record that is tiny gzip-compressed on the wire (well
     * under max.message.bytes) but whose declared decompressed body exceeds the configured limit is
     * rejected as an invalid record before the body is allocated. A small compressed record and an
     * equally-large uncompressed record are unaffected.
     */
    @Test
    public void testAppendCompressedRecordExceedingMaxDecompressedMessageBytesIsRejected() throws IOException {
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder()
                .maxDecompressedMessageBytes(100)
                .build();
        log = createLog(logDir, logConfig);

        MemoryRecords oversizedCompressed = MemoryRecords.withRecords(Compression.gzip().build(),
                new SimpleRecord("key".getBytes(), new byte[1000]));
        InvalidRecordException e = assertThrows(InvalidRecordException.class,
                () -> log.appendAsLeader(oversizedCompressed, 0));
        assertTrue(e.getMessage().contains("exceeds the configured maximum record size"),
                "expected the configured-maximum guard, got: " + e.getMessage());
        assertEquals(0, log.logEndOffset(), "a rejected record must not be appended");

        // The limit bounds only the decompressed per-record body; uncompressed records are bounded
        // on the wire by max.message.bytes.
        log.appendAsLeader(MemoryRecords.withRecords(Compression.gzip().build(),
                new SimpleRecord("key".getBytes(), new byte[64])), 0);
        log.appendAsLeader(MemoryRecords.withRecords(Compression.NONE,
                new SimpleRecord("key".getBytes(), new byte[1000])), 0);
        assertEquals(2, log.logEndOffset());
    }

    /**
     * We have a max size limit on message appends, check that it is properly enforced by appending a message larger than the
     * setting and checking that an exception is thrown.
     */
    @Test
    public void testMessageSizeCheck() throws IOException {
        MemoryRecords first = MemoryRecords.withRecords(Compression.NONE,
                new SimpleRecord("You".getBytes()), new SimpleRecord("bethe".getBytes()));
        MemoryRecords second = MemoryRecords.withRecords(Compression.NONE,
                new SimpleRecord("change (I need more bytes)... blah blah blah.".getBytes()),
                new SimpleRecord("More padding boo hoo".getBytes()));

        // append messages to log
        int maxMessageSize = second.sizeInBytes() - 1;
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder()
                .maxMessageBytes(maxMessageSize)
                .build();
        log = createLog(logDir, logConfig);

        // should be able to append the small message
        log.appendAsLeader(first, 0);

        assertThrows(
                RecordTooLargeException.class,
                () -> log.appendAsLeader(second, 0),
                "Second message set should throw MessageSizeTooLargeException."
        );
    }

    @Test
    public void testMessageSizeCheckInAppendAsFollower() throws IOException {
        MemoryRecords first = MemoryRecords.withRecords(0, Compression.NONE, 0,
                new SimpleRecord("You".getBytes()), new SimpleRecord("bethe".getBytes()));
        MemoryRecords second = MemoryRecords.withRecords(5, Compression.NONE, 0,
                new SimpleRecord("change (I need more bytes)... blah blah blah.".getBytes()),
                new SimpleRecord("More padding boo hoo".getBytes()));

        log = createLog(logDir, new LogTestUtils.LogConfigBuilder()
                .maxMessageBytes(second.sizeInBytes() - 1)
                .build());

        log.appendAsFollower(first, Integer.MAX_VALUE);
        // the second record is larger than limit but appendAsFollower does not validate the size.
        log.appendAsFollower(second, Integer.MAX_VALUE);
    }

    @ParameterizedTest
    @ArgumentsSource(InvalidMemoryRecordsProvider.class)
    public void testInvalidMemoryRecords(MemoryRecords records, Optional<Class<Exception>> expectedException) throws IOException {
        log = createLog(logDir, new LogConfig(new Properties()));
        long previousEndOffset = log.logEndOffsetMetadata().messageOffset;

        if (expectedException.isPresent()) {
            assertThrows(expectedException.get(), () -> log.appendAsFollower(records, Integer.MAX_VALUE));
        } else {
            log.appendAsFollower(records, Integer.MAX_VALUE);
        }

        assertEquals(previousEndOffset, log.logEndOffsetMetadata().messageOffset);
    }

    @Test
    public void testRandomRecords() throws IOException {
        Random random = new Random();
        for (int i = 0; i < 100; i++) {
            int size = random.nextInt(128) + 1;
            byte[] bytes = new byte[size];
            random.nextBytes(bytes);
            MemoryRecords records = MemoryRecords.readableRecords(ByteBuffer.wrap(bytes));

            File tempDir = TestUtils.tempDirectory();
            File randomLogDir = TestUtils.randomPartitionLogDir(tempDir);
            UnifiedLog testLog = createLog(randomLogDir, new LogConfig(new Properties()));
            try {
                long previousEndOffset = testLog.logEndOffsetMetadata().messageOffset;

                // Depending on the corruption, unified log sometimes throws and sometimes returns an
                // empty set of batches
                assertThrows(CorruptRecordException.class, () -> {
                    LogAppendInfo info = testLog.appendAsFollower(records, Integer.MAX_VALUE);
                    if (info.firstOffset() == UnifiedLog.UNKNOWN_OFFSET) {
                        throw new CorruptRecordException("Unknown offset is test");
                    }
                });

                assertEquals(previousEndOffset, testLog.logEndOffsetMetadata().messageOffset);
            } finally {
                logsToClose.remove(testLog);
                testLog.close();
                Utils.delete(tempDir);
            }
        }
    }

    @Test
    public void testInvalidLeaderEpoch() throws IOException {
        log = createLog(logDir, new LogConfig(new Properties()));
        long previousEndOffset = log.logEndOffsetMetadata().messageOffset;
        int epoch = log.latestEpoch().orElse(0) + 1;
        int numberOfRecords = 10;

        SimpleRecord[] recordsForBatch = IntStream.range(0, numberOfRecords)
                .mapToObj(n -> new SimpleRecord(String.valueOf(n).getBytes()))
                .toArray(SimpleRecord[]::new);

        MemoryRecords batchWithValidEpoch = MemoryRecords.withRecords(
                previousEndOffset, Compression.NONE, epoch, recordsForBatch);

        MemoryRecords batchWithInvalidEpoch = MemoryRecords.withRecords(
                previousEndOffset + numberOfRecords, Compression.NONE, epoch + 1, recordsForBatch);

        ByteBuffer buffer = ByteBuffer.allocate(batchWithValidEpoch.sizeInBytes() + batchWithInvalidEpoch.sizeInBytes());
        buffer.put(batchWithValidEpoch.buffer());
        buffer.put(batchWithInvalidEpoch.buffer());
        buffer.flip();

        MemoryRecords combinedRecords = MemoryRecords.readableRecords(buffer);
        log.appendAsFollower(combinedRecords, epoch);

        // Check that only the first batch was appended
        assertEquals(previousEndOffset + numberOfRecords, log.logEndOffsetMetadata().messageOffset);
        // Check that the last fetched epoch matches the first batch
        assertEquals(epoch, (int) log.latestEpoch().get());
    }

    @Test
    public void testLogFlushesPartitionMetadataOnAppend() throws IOException {
        log = createLog(logDir, new LogConfig(new Properties()));
        MemoryRecords record = MemoryRecords.withRecords(Compression.NONE, new SimpleRecord("simpleValue".getBytes()));

        Uuid topicId = Uuid.randomUuid();
        log.partitionMetadataFile().get().record(topicId);

        // Should trigger a synchronous flush
        log.appendAsLeader(record, 0);
        assertTrue(log.partitionMetadataFile().get().exists());
        assertEquals(topicId, log.partitionMetadataFile().get().read().topicId());
    }

    @Test
    public void testLogFlushesPartitionMetadataOnClose() throws IOException {
        LogConfig logConfig = new LogConfig(new Properties());
        UnifiedLog firstLog = createLog(logDir, logConfig);
        Uuid topicId = Uuid.randomUuid();
        firstLog.partitionMetadataFile().get().record(topicId);

        // Should trigger a synchronous flush
        firstLog.close();

        // We open the log again, and the partition metadata file should exist with the same ID.
        log = createLog(logDir, logConfig);
        assertTrue(log.partitionMetadataFile().get().exists());
        assertEquals(topicId, log.partitionMetadataFile().get().read().topicId());
    }

    @Test
    public void testLogRecoversTopicId() throws IOException {
        LogConfig logConfig = new LogConfig(new Properties());
        UnifiedLog firstLog = createLog(logDir, logConfig);
        Uuid topicId = Uuid.randomUuid();
        firstLog.assignTopicId(topicId);
        firstLog.close();

        // test recovery case
        log = createLog(logDir, logConfig);
        assertTrue(log.topicId().isPresent());
        assertEquals(topicId, log.topicId().get());
    }

    @Test
    public void testLogFailsWhenInconsistentTopicIdSet() throws IOException {
        LogConfig logConfig = new LogConfig(new Properties());
        UnifiedLog firstLog = createLog(logDir, logConfig);
        Uuid topicId = Uuid.randomUuid();
        firstLog.assignTopicId(topicId);
        firstLog.close();

        // test creating a log with a new ID
        assertThrows(InconsistentTopicIdException.class, () ->
                createLog(logDir, logConfig, 0L, 0L, brokerTopicStats, mockTime.scheduler, mockTime,
                        producerStateManagerConfig, false, Optional.of(Uuid.randomUuid()), false));
    }

    /**
     * Test building the time index on the follower by setting assignOffsets to false.
     */
    @Test
    public void testBuildTimeIndexWhenNotAssigningOffsets() throws IOException {
        int numMessages = 100;
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder()
                .segmentBytes(10000)
                .indexIntervalBytes(1)
                .build();
        log = createLog(logDir, logConfig);

        for (int i = 0; i < numMessages; i++) {
            log.appendAsFollower(
                    MemoryRecords.withRecords(100 + i, Compression.NONE, 0,
                            new SimpleRecord(mockTime.milliseconds() + i, String.valueOf(i).getBytes())),
                    Integer.MAX_VALUE);
        }

        int timeIndexEntries = log.logSegments().stream()
                .mapToInt(segment -> {
                    try {
                        return segment.timeIndex().entries();
                    } catch (IOException e) {
                        throw new RuntimeException(e);
                    }
                }).sum();
        assertEquals(numMessages - 1, timeIndexEntries,
                "There should be " + (numMessages - 1) + " time index entries");
        assertEquals(mockTime.milliseconds() + numMessages - 1,
                log.activeSegment().timeIndex().lastEntry().timestamp(),
                "The last time index entry should have timestamp " + (mockTime.milliseconds() + numMessages - 1));
    }

    @Test
    public void testFetchOffsetByTimestampIncludesLeaderEpoch() throws IOException {
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder()
                .segmentBytes(200)
                .indexIntervalBytes(1)
                .build();
        log = createLog(logDir, logConfig);

        assertEquals(new OffsetResultHolder(Optional.empty()),
                log.fetchOffsetByTimestamp(0L, Optional.empty()));

        long firstTimestamp = mockTime.milliseconds();
        int firstLeaderEpoch = 0;
        log.appendAsLeader(singletonRecords(TestUtils.randomBytes(10), firstTimestamp), firstLeaderEpoch);

        long secondTimestamp = firstTimestamp + 1;
        int secondLeaderEpoch = 1;
        log.appendAsLeader(singletonRecords(TestUtils.randomBytes(10), secondTimestamp), secondLeaderEpoch);

        assertEquals(new OffsetResultHolder(new FileRecords.TimestampAndOffset(firstTimestamp, 0L, Optional.of(firstLeaderEpoch))),
                log.fetchOffsetByTimestamp(firstTimestamp, Optional.empty()));
        assertEquals(new OffsetResultHolder(new FileRecords.TimestampAndOffset(secondTimestamp, 1L, Optional.of(secondLeaderEpoch))),
                log.fetchOffsetByTimestamp(secondTimestamp, Optional.empty()));

        assertEquals(new OffsetResultHolder(new FileRecords.TimestampAndOffset(ListOffsetsResponse.UNKNOWN_TIMESTAMP, 0L, Optional.of(firstLeaderEpoch))),
                log.fetchOffsetByTimestamp(ListOffsetsRequest.EARLIEST_TIMESTAMP, Optional.empty()));
        assertEquals(new OffsetResultHolder(new FileRecords.TimestampAndOffset(ListOffsetsResponse.UNKNOWN_TIMESTAMP, 0L, Optional.of(firstLeaderEpoch))),
                log.fetchOffsetByTimestamp(ListOffsetsRequest.EARLIEST_LOCAL_TIMESTAMP, Optional.empty()));
        assertEquals(new OffsetResultHolder(new FileRecords.TimestampAndOffset(ListOffsetsResponse.UNKNOWN_TIMESTAMP, 2L, Optional.of(secondLeaderEpoch))),
                log.fetchOffsetByTimestamp(ListOffsetsRequest.LATEST_TIMESTAMP, Optional.empty()));

        // The cache can be updated directly after a leader change.
        // The new latest offset should reflect the updated epoch.
        log.assignEpochStartOffset(2, 2L);

        assertEquals(new OffsetResultHolder(new FileRecords.TimestampAndOffset(ListOffsetsResponse.UNKNOWN_TIMESTAMP, 2L, Optional.of(2))),
                log.fetchOffsetByTimestamp(ListOffsetsRequest.LATEST_TIMESTAMP, Optional.empty()));
    }

    @Test
    public void testFetchOffsetByTimestampSearchesNextSegmentWhenMatchIsBelowLogStartOffset() throws IOException {
        long targetTimestamp = mockTime.milliseconds();
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder()
                .indexIntervalBytes(1)
                .build();
        log = createLog(logDir, logConfig);

        // DeleteRecords moves the start offset past the matching record, leaving a lower-timestamp record in the segment.
        log.appendAsLeader(singletonRecords("deleted-max".getBytes(), targetTimestamp), 0);
        log.appendAsLeader(singletonRecords("retained-low-timestamp".getBytes(), targetTimestamp - 1), 0);
        log.roll();
        log.appendAsLeader(singletonRecords("valid-later-record".getBytes(), targetTimestamp), 0);

        log.updateHighWatermark(log.logEndOffset());
        log.maybeIncrementLogStartOffset(1L, LogStartOffsetIncrementReason.ClientRecordDeletion);

        assertEquals(2, log.numberOfSegments());
        assertEquals(1L, log.logStartOffset());
        assertEquals(new OffsetResultHolder(new FileRecords.TimestampAndOffset(targetTimestamp, 2L, Optional.of(0))),
                log.fetchOffsetByTimestamp(targetTimestamp, Optional.empty()));
    }

    @Test
    public void testFetchOffsetByTimestampWithMaxTimestampIncludesTimestamp() throws IOException {
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder()
                .segmentBytes(200)
                .indexIntervalBytes(1)
                .build();
        log = createLog(logDir, logConfig);

        assertEquals(new OffsetResultHolder(Optional.empty()),
                log.fetchOffsetByTimestamp(0L, Optional.empty()));

        long firstTimestamp = mockTime.milliseconds();
        int leaderEpoch = 0;
        log.appendAsLeader(singletonRecords(TestUtils.randomBytes(10), firstTimestamp), leaderEpoch);

        long secondTimestamp = firstTimestamp + 1;
        log.appendAsLeader(singletonRecords(TestUtils.randomBytes(10), secondTimestamp), leaderEpoch);
        log.appendAsLeader(singletonRecords(TestUtils.randomBytes(10), firstTimestamp), leaderEpoch);

        assertEquals(new OffsetResultHolder(new FileRecords.TimestampAndOffset(secondTimestamp, 1L, Optional.of(leaderEpoch))),
                log.fetchOffsetByTimestamp(ListOffsetsRequest.MAX_TIMESTAMP, Optional.empty()));
    }

    @Test
    public void testFetchOffsetByTimestampFromRemoteStorage() throws Exception {
        DelayedOperationPurgatory<DelayedRemoteListOffsets> purgatory = new DelayedOperationPurgatory<DelayedRemoteListOffsets>("RemoteListOffsets", 0);
        RemoteLogManager remoteLogManager = spy(new RemoteLogManager(createRemoteLogManagerConfig(),
                0,
                logDir.getAbsolutePath(),
                "clusterId",
                mockTime,
                tp -> Optional.empty(),
                (tp, offset) -> { },
                brokerTopicStats,
                new Metrics(),
                Optional.empty()));
        remoteLogManager.setDelayedOperationPurgatory(purgatory);

        LogConfig logConfig = new LogTestUtils.LogConfigBuilder()
                .segmentBytes(200)
                .indexIntervalBytes(1)
                .remoteLogStorageEnable(true)
                .build();
        log = createLog(logDir, logConfig, true);

        // Note that the log is empty, so remote offset read won't happen
        assertEquals(new OffsetResultHolder(Optional.empty()),
                log.fetchOffsetByTimestamp(0L, Optional.of(remoteLogManager)));

        long firstTimestamp = mockTime.milliseconds();
        int firstLeaderEpoch = 0;
        log.appendAsLeader(singletonRecords(TestUtils.randomBytes(10), firstTimestamp), firstLeaderEpoch);

        long secondTimestamp = firstTimestamp + 1;
        int secondLeaderEpoch = 1;
        log.appendAsLeader(singletonRecords(TestUtils.randomBytes(10), secondTimestamp), secondLeaderEpoch);

        doAnswer(ans -> {
            long timestamp = ans.getArgument(1);
            return Optional.of(timestamp)
                    .filter(t -> t == firstTimestamp)
                    .map(t -> new FileRecords.TimestampAndOffset(t, 0L, Optional.of(firstLeaderEpoch)));
        }).when(remoteLogManager).findOffsetByTimestamp(
                eq(log.topicPartition()), anyLong(), anyLong(), eq(log.leaderEpochCache()));
        log.updateLocalLogStartOffset(1);

        // In the assertions below we test that offset 0 (first timestamp) is in remote and offset 1 (second timestamp) is in local storage.
        assertFetchOffsetByTimestamp(remoteLogManager, new FileRecords.TimestampAndOffset(firstTimestamp, 0L, Optional.of(firstLeaderEpoch)), firstTimestamp, log);
        assertFetchOffsetByTimestamp(remoteLogManager, new FileRecords.TimestampAndOffset(secondTimestamp, 1L, Optional.of(secondLeaderEpoch)), secondTimestamp, log);

        assertEquals(new OffsetResultHolder(new FileRecords.TimestampAndOffset(ListOffsetsResponse.UNKNOWN_TIMESTAMP, 0L, Optional.of(firstLeaderEpoch))),
                log.fetchOffsetByTimestamp(ListOffsetsRequest.EARLIEST_TIMESTAMP, Optional.of(remoteLogManager)));
        assertEquals(new OffsetResultHolder(new FileRecords.TimestampAndOffset(ListOffsetsResponse.UNKNOWN_TIMESTAMP, 1L, Optional.of(secondLeaderEpoch))),
                log.fetchOffsetByTimestamp(ListOffsetsRequest.EARLIEST_LOCAL_TIMESTAMP, Optional.of(remoteLogManager)));
        assertEquals(new OffsetResultHolder(new FileRecords.TimestampAndOffset(ListOffsetsResponse.UNKNOWN_TIMESTAMP, 2L, Optional.of(secondLeaderEpoch))),
                log.fetchOffsetByTimestamp(ListOffsetsRequest.LATEST_TIMESTAMP, Optional.of(remoteLogManager)));

        log.assignEpochStartOffset(2, 2L);
        assertEquals(new OffsetResultHolder(new FileRecords.TimestampAndOffset(ListOffsetsResponse.UNKNOWN_TIMESTAMP, 2L, Optional.of(2))),
                log.fetchOffsetByTimestamp(ListOffsetsRequest.LATEST_TIMESTAMP, Optional.of(remoteLogManager)));
    }

    @Test
    public void testFetchLatestTieredTimestampNoRemoteStorage() throws IOException {
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder()
                .segmentBytes(200)
                .indexIntervalBytes(1)
                .build();
        log = createLog(logDir, logConfig);

        assertEquals(new OffsetResultHolder(new FileRecords.TimestampAndOffset(ListOffsetsResponse.UNKNOWN_TIMESTAMP, -1, Optional.of(-1))),
                log.fetchOffsetByTimestamp(ListOffsetsRequest.LATEST_TIERED_TIMESTAMP, Optional.empty()));

        long firstTimestamp = mockTime.milliseconds();
        int leaderEpoch = 0;
        log.appendAsLeader(singletonRecords(TestUtils.randomBytes(10), firstTimestamp), leaderEpoch);
        log.appendAsLeader(singletonRecords(TestUtils.randomBytes(10), firstTimestamp + 1), leaderEpoch);

        assertEquals(new OffsetResultHolder(new FileRecords.TimestampAndOffset(ListOffsetsResponse.UNKNOWN_TIMESTAMP, -1, Optional.of(-1))),
                log.fetchOffsetByTimestamp(ListOffsetsRequest.LATEST_TIERED_TIMESTAMP, Optional.empty()));
    }

    @Test
    public void testFetchLatestTieredTimestampWithRemoteStorage() throws Exception {
        DelayedOperationPurgatory<DelayedRemoteListOffsets> purgatory = new DelayedOperationPurgatory<DelayedRemoteListOffsets>("RemoteListOffsets", 0);
        RemoteLogManager remoteLogManager = spy(new RemoteLogManager(createRemoteLogManagerConfig(),
                0,
                logDir.getAbsolutePath(),
                "clusterId",
                mockTime,
                tp -> Optional.empty(),
                (tp, offset) -> { },
                brokerTopicStats,
                new Metrics(),
                Optional.empty()));
        remoteLogManager.setDelayedOperationPurgatory(purgatory);

        LogConfig logConfig = new LogTestUtils.LogConfigBuilder()
                .segmentBytes(200)
                .indexIntervalBytes(1)
                .remoteLogStorageEnable(true)
                .build();
        log = createLog(logDir, logConfig, true);

        // Note that the log is empty, so remote offset read won't happen
        assertEquals(new OffsetResultHolder(Optional.empty()),
                log.fetchOffsetByTimestamp(0L, Optional.of(remoteLogManager)));
        assertEquals(new OffsetResultHolder(new FileRecords.TimestampAndOffset(ListOffsetsResponse.UNKNOWN_TIMESTAMP, 0, Optional.empty())),
                log.fetchOffsetByTimestamp(ListOffsetsRequest.EARLIEST_LOCAL_TIMESTAMP, Optional.of(remoteLogManager)));

        long firstTimestamp = mockTime.milliseconds();
        int firstLeaderEpoch = 0;
        log.appendAsLeader(singletonRecords(TestUtils.randomBytes(10), firstTimestamp), firstLeaderEpoch);

        long secondTimestamp = firstTimestamp + 1;
        int secondLeaderEpoch = 1;
        log.appendAsLeader(singletonRecords(TestUtils.randomBytes(10), secondTimestamp), secondLeaderEpoch);

        doAnswer(ans -> {
            long timestamp = ans.getArgument(1);
            return Optional.of(timestamp)
                    .filter(t -> t == firstTimestamp)
                    .map(t -> new FileRecords.TimestampAndOffset(t, 0L, Optional.of(firstLeaderEpoch)));
        }).when(remoteLogManager).findOffsetByTimestamp(
                eq(log.topicPartition()), anyLong(), anyLong(), eq(log.leaderEpochCache()));
        log.updateLocalLogStartOffset(1);
        log.updateHighestOffsetInRemoteStorage(0);

        // In the assertions below we test that offset 0 (first timestamp) is in remote and offset 1 (second timestamp) is in local storage.
        assertFetchOffsetByTimestamp(remoteLogManager, new FileRecords.TimestampAndOffset(firstTimestamp, 0L, Optional.of(firstLeaderEpoch)), firstTimestamp, log);
        assertFetchOffsetByTimestamp(remoteLogManager, new FileRecords.TimestampAndOffset(secondTimestamp, 1L, Optional.of(secondLeaderEpoch)), secondTimestamp, log);

        assertEquals(new OffsetResultHolder(new FileRecords.TimestampAndOffset(ListOffsetsResponse.UNKNOWN_TIMESTAMP, 0L, Optional.of(firstLeaderEpoch))),
                log.fetchOffsetByTimestamp(ListOffsetsRequest.EARLIEST_TIMESTAMP, Optional.of(remoteLogManager)));
        assertEquals(new OffsetResultHolder(new FileRecords.TimestampAndOffset(ListOffsetsResponse.UNKNOWN_TIMESTAMP, 0L, Optional.of(firstLeaderEpoch))),
                log.fetchOffsetByTimestamp(ListOffsetsRequest.LATEST_TIERED_TIMESTAMP, Optional.of(remoteLogManager)));
        assertEquals(new OffsetResultHolder(new FileRecords.TimestampAndOffset(ListOffsetsResponse.UNKNOWN_TIMESTAMP, 1L, Optional.of(secondLeaderEpoch))),
                log.fetchOffsetByTimestamp(ListOffsetsRequest.EARLIEST_LOCAL_TIMESTAMP, Optional.of(remoteLogManager)));
        assertEquals(new OffsetResultHolder(new FileRecords.TimestampAndOffset(ListOffsetsResponse.UNKNOWN_TIMESTAMP, 2L, Optional.of(secondLeaderEpoch))),
                log.fetchOffsetByTimestamp(ListOffsetsRequest.LATEST_TIMESTAMP, Optional.of(remoteLogManager)));

        log.assignEpochStartOffset(2, 2L);
        assertEquals(new OffsetResultHolder(new FileRecords.TimestampAndOffset(ListOffsetsResponse.UNKNOWN_TIMESTAMP, 2L, Optional.of(2))),
                log.fetchOffsetByTimestamp(ListOffsetsRequest.LATEST_TIMESTAMP, Optional.of(remoteLogManager)));
    }

    @Test
    public void testFetchEarliestPendingUploadTimestampNoRemoteStorage() throws IOException {
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder()
                .segmentBytes(200)
                .indexIntervalBytes(1)
                .build();
        UnifiedLog log = createLog(logDir, logConfig);

        // Test initial state before any records
        assertFetchOffsetBySpecialTimestamp(log, Optional.empty(),
            new FileRecords.TimestampAndOffset(ListOffsetsResponse.UNKNOWN_TIMESTAMP, -1, Optional.of(-1)),
            ListOffsetsRequest.EARLIEST_PENDING_UPLOAD_TIMESTAMP);

        // Append records
        prepareLogWithSequentialRecords(log, 2);

        // Test state after records are appended
        assertFetchOffsetBySpecialTimestamp(log, Optional.empty(),
            new FileRecords.TimestampAndOffset(ListOffsetsResponse.UNKNOWN_TIMESTAMP, -1, Optional.of(-1)),
            ListOffsetsRequest.EARLIEST_PENDING_UPLOAD_TIMESTAMP);
    }

    @Test
    public void testFetchEarliestPendingUploadTimestampWithRemoteStorage() throws Exception {
        int logStartOffset = 0;
        prepare(logStartOffset);

        long firstTimestamp = timestampAndEpochs.get(0).timestamp;
        int firstLeaderEpoch = timestampAndEpochs.get(0).leaderEpoch;
        long secondTimestamp = timestampAndEpochs.get(1).timestamp;
        int secondLeaderEpoch = timestampAndEpochs.get(1).leaderEpoch;
        int thirdLeaderEpoch = timestampAndEpochs.get(2).leaderEpoch;

        doAnswer(ans -> {
            long timestamp = ans.getArgument(1);
            if (timestamp == firstTimestamp) {
                return Optional.of(new FileRecords.TimestampAndOffset(timestamp, 0L, Optional.of(firstLeaderEpoch)));
            }
            return Optional.empty();
        }).when(remoteLogManager).findOffsetByTimestamp(
                eq(log.topicPartition()),
                anyLong(),
                anyLong(),
                eq(log.leaderEpochCache()));

        // Offset 0 (first timestamp) is in remote storage and deleted locally. Offset 1 (second timestamp) is in local storage.
        log.updateLocalLogStartOffset(1);
        log.updateHighestOffsetInRemoteStorage(0);

        // In the assertions below we test that offset 0 (first timestamp) is only in remote and offset 1 (second timestamp) is in local storage.
        assertFetchOffsetByTimestamp(log, Optional.of(remoteLogManager),
            Optional.of(new FileRecords.TimestampAndOffset(firstTimestamp, 0L, Optional.of(firstLeaderEpoch))), firstTimestamp);
        assertFetchOffsetByTimestamp(log, Optional.of(remoteLogManager),
            Optional.of(new FileRecords.TimestampAndOffset(secondTimestamp, 1L, Optional.of(secondLeaderEpoch))), secondTimestamp);
        assertFetchOffsetBySpecialTimestamp(log, Optional.of(remoteLogManager),
            new FileRecords.TimestampAndOffset(ListOffsetsResponse.UNKNOWN_TIMESTAMP, 0L, Optional.of(firstLeaderEpoch)),
            ListOffsetsRequest.EARLIEST_TIMESTAMP);
        assertFetchOffsetBySpecialTimestamp(log, Optional.of(remoteLogManager),
            new FileRecords.TimestampAndOffset(ListOffsetsResponse.UNKNOWN_TIMESTAMP, 0L, Optional.of(firstLeaderEpoch)),
            ListOffsetsRequest.LATEST_TIERED_TIMESTAMP);
        assertFetchOffsetBySpecialTimestamp(log, Optional.of(remoteLogManager),
            new FileRecords.TimestampAndOffset(ListOffsetsResponse.UNKNOWN_TIMESTAMP, 1L, Optional.of(secondLeaderEpoch)),
            ListOffsetsRequest.EARLIEST_LOCAL_TIMESTAMP);
        assertFetchOffsetBySpecialTimestamp(log, Optional.of(remoteLogManager),
            new FileRecords.TimestampAndOffset(ListOffsetsResponse.UNKNOWN_TIMESTAMP, 3L, Optional.of(thirdLeaderEpoch)),
            ListOffsetsRequest.LATEST_TIMESTAMP);
        assertFetchOffsetBySpecialTimestamp(log, Optional.of(remoteLogManager),
            new FileRecords.TimestampAndOffset(ListOffsetsResponse.UNKNOWN_TIMESTAMP, 1L, Optional.of(secondLeaderEpoch)),
            ListOffsetsRequest.EARLIEST_PENDING_UPLOAD_TIMESTAMP);
    }

    @Test
    public void testFetchEarliestPendingUploadTimestampWithRemoteStorageNoLocalDeletion() throws Exception {
        int logStartOffset = 0;
        prepare(logStartOffset);

        long firstTimestamp = timestampAndEpochs.get(0).timestamp;
        int firstLeaderEpoch = timestampAndEpochs.get(0).leaderEpoch;
        long secondTimestamp = timestampAndEpochs.get(1).timestamp;
        int secondLeaderEpoch = timestampAndEpochs.get(1).leaderEpoch;
        int thirdLeaderEpoch = timestampAndEpochs.get(2).leaderEpoch;

        // Offsets upto 1 are in remote storage
        doAnswer(ans -> {
            long timestamp = ans.getArgument(1);
            if (timestamp == firstTimestamp) {
                return Optional.of(new FileRecords.TimestampAndOffset(timestamp, 0L, Optional.of(firstLeaderEpoch)));
            } else if (timestamp == secondTimestamp) {
                return Optional.of(new FileRecords.TimestampAndOffset(timestamp, 1L, Optional.of(secondLeaderEpoch)));
            }
            return Optional.empty();
        }).when(remoteLogManager).findOffsetByTimestamp(
                eq(log.topicPartition()),
                anyLong(),
                anyLong(),
                eq(log.leaderEpochCache()));

        // Offsets 0, 1 (first and second timestamps) are in remote storage and not deleted locally.
        log.updateLocalLogStartOffset(0);
        log.updateHighestOffsetInRemoteStorage(1);

        // In the assertions below we test that offset 0 (first timestamp) and offset 1 (second timestamp) are on both remote and local storage
        assertFetchOffsetByTimestamp(log, Optional.of(remoteLogManager),
            Optional.of(new FileRecords.TimestampAndOffset(firstTimestamp, 0L, Optional.of(firstLeaderEpoch))), firstTimestamp);
        assertFetchOffsetByTimestamp(log, Optional.of(remoteLogManager),
            Optional.of(new FileRecords.TimestampAndOffset(secondTimestamp, 1L, Optional.of(secondLeaderEpoch))), secondTimestamp);
        assertFetchOffsetBySpecialTimestamp(log, Optional.of(remoteLogManager),
            new FileRecords.TimestampAndOffset(ListOffsetsResponse.UNKNOWN_TIMESTAMP, 0L, Optional.of(firstLeaderEpoch)),
            ListOffsetsRequest.EARLIEST_TIMESTAMP);
        assertFetchOffsetBySpecialTimestamp(log, Optional.of(remoteLogManager),
            new FileRecords.TimestampAndOffset(ListOffsetsResponse.UNKNOWN_TIMESTAMP, 1L, Optional.of(secondLeaderEpoch)),
            ListOffsetsRequest.LATEST_TIERED_TIMESTAMP);
        assertFetchOffsetBySpecialTimestamp(log, Optional.of(remoteLogManager),
            new FileRecords.TimestampAndOffset(ListOffsetsResponse.UNKNOWN_TIMESTAMP, 0L, Optional.of(firstLeaderEpoch)),
            ListOffsetsRequest.EARLIEST_LOCAL_TIMESTAMP);
        assertFetchOffsetBySpecialTimestamp(log, Optional.of(remoteLogManager),
            new FileRecords.TimestampAndOffset(ListOffsetsResponse.UNKNOWN_TIMESTAMP, 3L, Optional.of(thirdLeaderEpoch)),
            ListOffsetsRequest.LATEST_TIMESTAMP);
        assertFetchOffsetBySpecialTimestamp(log, Optional.of(remoteLogManager),
            new FileRecords.TimestampAndOffset(ListOffsetsResponse.UNKNOWN_TIMESTAMP, 2L, Optional.of(thirdLeaderEpoch)),
            ListOffsetsRequest.EARLIEST_PENDING_UPLOAD_TIMESTAMP);
    }

    @Test
    public void testFetchEarliestPendingUploadTimestampNoSegmentsUploaded() throws Exception {
        int logStartOffset = 0;
        prepare(logStartOffset);

        long firstTimestamp = timestampAndEpochs.get(0).timestamp;
        int firstLeaderEpoch = timestampAndEpochs.get(0).leaderEpoch;
        long secondTimestamp = timestampAndEpochs.get(1).timestamp;
        int secondLeaderEpoch = timestampAndEpochs.get(1).leaderEpoch;
        int thirdLeaderEpoch = timestampAndEpochs.get(2).leaderEpoch;

        // No offsets are in remote storage
        doAnswer(ans -> Optional.empty()).when(remoteLogManager).findOffsetByTimestamp(
                eq(log.topicPartition()),
                anyLong(),
                anyLong(),
                eq(log.leaderEpochCache()));

        // Offsets 0, 1, 2 (first, second and third timestamps) are in local storage only and not uploaded to remote storage.
        log.updateLocalLogStartOffset(0);
        log.updateHighestOffsetInRemoteStorage(-1);

        // In the assertions below we test that offset 0 (first timestamp), offset 1 (second timestamp) and offset 2 (third timestamp) are only on the local storage.
        assertFetchOffsetByTimestamp(log, Optional.of(remoteLogManager),
            Optional.of(new FileRecords.TimestampAndOffset(firstTimestamp, 0L, Optional.of(firstLeaderEpoch))), firstTimestamp);
        assertFetchOffsetByTimestamp(log, Optional.of(remoteLogManager),
            Optional.of(new FileRecords.TimestampAndOffset(secondTimestamp, 1L, Optional.of(secondLeaderEpoch))), secondTimestamp);
        assertFetchOffsetBySpecialTimestamp(log, Optional.of(remoteLogManager),
            new FileRecords.TimestampAndOffset(ListOffsetsResponse.UNKNOWN_TIMESTAMP, 0L, Optional.of(firstLeaderEpoch)),
            ListOffsetsRequest.EARLIEST_TIMESTAMP);
        assertFetchOffsetBySpecialTimestamp(log, Optional.of(remoteLogManager),
            new FileRecords.TimestampAndOffset(ListOffsetsResponse.UNKNOWN_TIMESTAMP, -1L, Optional.of(-1)),
            ListOffsetsRequest.LATEST_TIERED_TIMESTAMP);
        assertFetchOffsetBySpecialTimestamp(log, Optional.of(remoteLogManager),
            new FileRecords.TimestampAndOffset(ListOffsetsResponse.UNKNOWN_TIMESTAMP, 0L, Optional.of(firstLeaderEpoch)),
            ListOffsetsRequest.EARLIEST_LOCAL_TIMESTAMP);
        assertFetchOffsetBySpecialTimestamp(log, Optional.of(remoteLogManager),
            new FileRecords.TimestampAndOffset(ListOffsetsResponse.UNKNOWN_TIMESTAMP, 3L, Optional.of(thirdLeaderEpoch)),
            ListOffsetsRequest.LATEST_TIMESTAMP);
        assertFetchOffsetBySpecialTimestamp(log, Optional.of(remoteLogManager),
            new FileRecords.TimestampAndOffset(ListOffsetsResponse.UNKNOWN_TIMESTAMP, 0L, Optional.of(firstLeaderEpoch)),
            ListOffsetsRequest.EARLIEST_PENDING_UPLOAD_TIMESTAMP);
    }

    @Test
    public void testFetchEarliestPendingUploadTimestampStaleHighestOffsetInRemote() throws Exception {
        int logStartOffset = 100;
        prepare(logStartOffset);

        long firstTimestamp = timestampAndEpochs.get(0).timestamp;
        int firstLeaderEpoch = timestampAndEpochs.get(0).leaderEpoch;
        long secondTimestamp = timestampAndEpochs.get(1).timestamp;
        int secondLeaderEpoch = timestampAndEpochs.get(1).leaderEpoch;
        int thirdLeaderEpoch = timestampAndEpochs.get(2).leaderEpoch;

        // Offsets 100, 101, 102 (first, second and third timestamps) are in local storage and not uploaded to remote storage.
        // Tiered storage copy was disabled and then enabled again, because of which the remote log segments are deleted but
        // the highest offset in remote storage has become stale
        doAnswer(ans -> Optional.empty()).when(remoteLogManager).findOffsetByTimestamp(
                eq(log.topicPartition()),
                anyLong(),
                anyLong(),
                eq(log.leaderEpochCache()));

        log.updateLocalLogStartOffset(100);
        log.updateHighestOffsetInRemoteStorage(50);

        // In the assertions below we test that offset 100 (first timestamp), offset 101 (second timestamp) and offset 102 (third timestamp) are only on the local storage.
        assertFetchOffsetByTimestamp(log, Optional.of(remoteLogManager),
            Optional.of(new FileRecords.TimestampAndOffset(firstTimestamp, 100L, Optional.of(firstLeaderEpoch))), firstTimestamp);
        assertFetchOffsetByTimestamp(log, Optional.of(remoteLogManager),
            Optional.of(new FileRecords.TimestampAndOffset(secondTimestamp, 101L, Optional.of(secondLeaderEpoch))), secondTimestamp);
        assertFetchOffsetBySpecialTimestamp(log, Optional.of(remoteLogManager),
            new FileRecords.TimestampAndOffset(ListOffsetsResponse.UNKNOWN_TIMESTAMP, 100L, Optional.of(firstLeaderEpoch)),
            ListOffsetsRequest.EARLIEST_TIMESTAMP);
        assertFetchOffsetBySpecialTimestamp(log, Optional.of(remoteLogManager),
            new FileRecords.TimestampAndOffset(ListOffsetsResponse.UNKNOWN_TIMESTAMP, 50L, Optional.empty()),
            ListOffsetsRequest.LATEST_TIERED_TIMESTAMP);
        assertFetchOffsetBySpecialTimestamp(log, Optional.of(remoteLogManager),
            new FileRecords.TimestampAndOffset(ListOffsetsResponse.UNKNOWN_TIMESTAMP, 100L, Optional.of(firstLeaderEpoch)),
            ListOffsetsRequest.EARLIEST_LOCAL_TIMESTAMP);
        assertFetchOffsetBySpecialTimestamp(log, Optional.of(remoteLogManager),
            new FileRecords.TimestampAndOffset(ListOffsetsResponse.UNKNOWN_TIMESTAMP, 103L, Optional.of(thirdLeaderEpoch)),
            ListOffsetsRequest.LATEST_TIMESTAMP);
        assertFetchOffsetBySpecialTimestamp(log, Optional.of(remoteLogManager),
            new FileRecords.TimestampAndOffset(ListOffsetsResponse.UNKNOWN_TIMESTAMP, 100L, Optional.of(firstLeaderEpoch)),
            ListOffsetsRequest.EARLIEST_PENDING_UPLOAD_TIMESTAMP);
    }

    /**
     * Test the Log truncate operations
     */
    @Test
    public void testTruncateTo() throws IOException {
        MemoryRecords createRecords = singletonRecords("test".getBytes(), mockTime.milliseconds());
        int setSize = createRecords.sizeInBytes();
        int msgPerSeg = 10;
        int segmentSize = msgPerSeg * setSize; // each segment will be 10 messages

        // create a log
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder().segmentBytes(segmentSize).build();
        UnifiedLog log = createLog(logDir, logConfig);
        assertEquals(1, log.numberOfSegments(), "There should be exactly 1 segment.");

        for (int i = 0; i < msgPerSeg; i++)
            log.appendAsLeader(singletonRecords("test".getBytes(), mockTime.milliseconds()), 0);

        assertEquals(1, log.numberOfSegments(), "There should be exactly 1 segments.");
        assertEquals(msgPerSeg, log.logEndOffset(), "Log end offset should be equal to number of messages");

        long lastOffset = log.logEndOffset();
        long size = log.size();
        log.truncateTo(log.logEndOffset()); // keep the entire log
        assertEquals(lastOffset, log.logEndOffset(), "Should not change offset");
        assertEquals(size, log.size(), "Should not change log size");
        log.truncateTo(log.logEndOffset() + 1); // try to truncate beyond lastOffset
        assertEquals(lastOffset, log.logEndOffset(), "Should not change offset but should log error");
        assertEquals(size, log.size(), "Should not change log size");
        log.truncateTo(msgPerSeg / 2); // truncate somewhere in between
        assertEquals(msgPerSeg / 2, log.logEndOffset(), "Should change offset");
        assertTrue(log.size() < size, "Should change log size");
        log.truncateTo(0); // truncate the entire log
        assertEquals(0, log.logEndOffset(), "Should change offset");
        assertEquals(0, log.size(), "Should change log size");

        for (int i = 0; i < msgPerSeg; i++)
            log.appendAsLeader(singletonRecords("test".getBytes(), mockTime.milliseconds()), 0);

        assertEquals(lastOffset, log.logEndOffset(), "Should be back to original offset");
        assertEquals(size, log.size(), "Should be back to original size");
        log.truncateFullyAndStartAt(log.logEndOffset() - (msgPerSeg - 1), Optional.empty());
        assertEquals(lastOffset - (msgPerSeg - 1), log.logEndOffset(), "Should change offset");
        assertEquals(0, log.size(), "Should change log size");

        for (int i = 0; i < msgPerSeg; i++)
            log.appendAsLeader(singletonRecords("test".getBytes(), mockTime.milliseconds()), 0);

        assertTrue(log.logEndOffset() > msgPerSeg, "Should be ahead of to original offset");
        assertEquals(size, log.size(), "log size should be same as before");
        log.truncateTo(0); // truncate before first start offset in the log
        assertEquals(0, log.logEndOffset(), "Should change offset");
        assertEquals(0, log.size(), "Should change log size");
    }

    /**
     * Verify that when we truncate a log the index of the last segment is resized to the max index size to allow more appends
     */
    @Test
    public void testIndexResizingAtTruncation() throws IOException {
        int setSize = singletonRecords("test".getBytes(), mockTime.milliseconds()).sizeInBytes();
        int msgPerSeg = 10;
        int segmentSize = msgPerSeg * setSize; // each segment will be 10 messages
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder()
                .segmentBytes(segmentSize)
                .indexIntervalBytes(setSize - 1)
                .build();
        UnifiedLog log = createLog(logDir, logConfig);
        assertEquals(1, log.numberOfSegments(), "There should be exactly 1 segment.");

        for (int i = 1; i <= msgPerSeg; i++)
            log.appendAsLeader(singletonRecords("test".getBytes(), mockTime.milliseconds() + i), 0);
        assertEquals(1, log.numberOfSegments(), "There should be exactly 1 segment.");

        mockTime.sleep(msgPerSeg);
        for (int i = 1; i <= msgPerSeg; i++)
            log.appendAsLeader(singletonRecords("test".getBytes(), mockTime.milliseconds() + i), 0);
        assertEquals(2, log.numberOfSegments(), "There should be exactly 2 segment.");
        int expectedEntries = msgPerSeg - 1;

        List<LogSegment> segments = new ArrayList<>(log.logSegments());
        assertEquals(expectedEntries, segments.get(0).offsetIndex().maxEntries(),
            "The index of the first segment should have " + expectedEntries + " entries");
        assertEquals(expectedEntries, segments.get(0).timeIndex().maxEntries(),
            "The time index of the first segment should have " + expectedEntries + " entries");

        log.truncateTo(0);
        assertEquals(1, log.numberOfSegments(), "There should be exactly 1 segment.");
        assertEquals(log.config().maxIndexSize / 8, new ArrayList<>(log.logSegments()).get(0).offsetIndex().maxEntries(),
            "The index of segment 1 should be resized to maxIndexSize");
        assertEquals(log.config().maxIndexSize / 12, new ArrayList<>(log.logSegments()).get(0).timeIndex().maxEntries(),
            "The time index of segment 1 should be resized to maxIndexSize");

        mockTime.sleep(msgPerSeg);
        for (int i = 1; i <= msgPerSeg; i++)
            log.appendAsLeader(singletonRecords("test".getBytes(), mockTime.milliseconds() + i), 0);
        assertEquals(1, log.numberOfSegments(), "There should be exactly 1 segment.");
    }

    /**
     * Test that deleted files are deleted after the appropriate time.
     */
    @Test
    public void testAsyncDelete() throws IOException {
        MemoryRecords createRecords = singletonRecords("test".getBytes(), mockTime.milliseconds() - 1000L);
        int asyncDeleteMs = 1000;
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder()
                .segmentBytes(createRecords.sizeInBytes() * 5)
                .segmentIndexBytes(1000)
                .indexIntervalBytes(10000)
                .retentionMs(999)
                .fileDeleteDelayMs(asyncDeleteMs)
                .build();
        UnifiedLog log = createLog(logDir, logConfig);

        // append some messages to create some segments
        for (int i = 0; i < 100; i++)
            log.appendAsLeader(singletonRecords("test".getBytes(), mockTime.milliseconds() - 1000L), 0);

        // files should be renamed
        List<LogSegment> segments = new ArrayList<>(log.logSegments());
        List<File> oldFiles = new ArrayList<>();
        for (LogSegment segment : segments) {
            oldFiles.add(segment.log().file());
            oldFiles.add(segment.offsetIndexFile());
        }

        log.updateHighWatermark(log.logEndOffset());
        assertTrue(log.deleteOldSegments() > 0, "At least one segment should be deleted");

        assertEquals(1, log.numberOfSegments(), "Only one segment should remain.");
        assertTrue(segments.stream().allMatch(s -> s.log().file().getName().endsWith(LogFileUtils.DELETED_FILE_SUFFIX)) &&
            segments.stream().allMatch(s -> s.offsetIndexFile().getName().endsWith(LogFileUtils.DELETED_FILE_SUFFIX)),
            "All log and index files should end in .deleted");
        assertTrue(segments.stream().allMatch(s -> s.log().file().exists()) &&
            segments.stream().allMatch(s -> s.offsetIndexFile().exists()),
            "The .deleted files should still be there.");
        assertTrue(oldFiles.stream().noneMatch(File::exists), "The original file should be gone.");

        // when enough time passes the files should be deleted
        List<File> deletedFiles = new ArrayList<>();
        for (LogSegment segment : segments) {
            deletedFiles.add(segment.log().file());
            deletedFiles.add(segment.offsetIndexFile());
        }
        mockTime.sleep(asyncDeleteMs + 1);
        assertTrue(deletedFiles.stream().noneMatch(File::exists), "Files should all be gone.");
    }

    @Test
    public void testAppendMessageWithNullPayload() throws IOException {
        UnifiedLog log = createLog(logDir, new LogConfig(new Properties()));
        log.appendAsLeader(MemoryRecords.withRecords(Compression.NONE, new SimpleRecord(null, null)), 0);
        Record head = TestUtils.records(LogTestUtils.readLog(log, 0, 4096).records).iterator().next();
        assertEquals(0, head.offset());
        assertFalse(head.hasValue(), "Message payload should be null.");
    }

    @Test
    public void testAppendWithOutOfOrderOffsetsThrowsException() throws IOException {
        UnifiedLog log = createLog(logDir, new LogConfig(new Properties()));

        int epoch = 0;
        long[] appendOffsets = {0L, 1L, 3L, 2L, 4L};
        ByteBuffer buffer = ByteBuffer.allocate(512);
        for (long offset : appendOffsets) {
            MemoryRecordsBuilder builder = MemoryRecords.builder(buffer, RecordBatch.MAGIC_VALUE_V2, Compression.NONE,
                TimestampType.LOG_APPEND_TIME, offset, mockTime.milliseconds(), 1L, (short) 0, 0, false, epoch);
            builder.append(new SimpleRecord("key".getBytes(), "value".getBytes()));
            builder.close();
        }
        buffer.flip();
        MemoryRecords memoryRecords = MemoryRecords.readableRecords(buffer);

        assertThrows(OffsetsOutOfOrderException.class, () -> log.appendAsFollower(memoryRecords, epoch));
    }

    private static Stream<Arguments> magicAndCompressionTypes() {
        return Stream.of(
            RecordBatch.MAGIC_VALUE_V0,
            RecordBatch.MAGIC_VALUE_V1,
            RecordBatch.MAGIC_VALUE_V2
        ).flatMap(magic -> Stream.of(CompressionType.NONE, CompressionType.LZ4)
            .map(compressionType -> Arguments.of(magic, compressionType)));
    }

    @ParameterizedTest(name = "magic={0}, compressionType={1}")
    @MethodSource("magicAndCompressionTypes")
    public void testAppendBelowExpectedOffsetThrowsException(byte magic, CompressionType compressionType) throws IOException {
        UnifiedLog log = createLog(logDir, new LogConfig(new Properties()));
        for (int id = 0; id < 2; id++)
            log.appendAsLeader(MemoryRecords.withRecords(Compression.NONE, new SimpleRecord(Integer.toString(id).getBytes())), 0);

        Compression compression = Compression.of(compressionType).build();
        MemoryRecords invalidRecord = MemoryRecords.withRecords(magic, compression,
            new SimpleRecord(Integer.toString(1).getBytes()));
        assertThrows(
            UnexpectedAppendOffsetException.class,
            () -> log.appendAsFollower(invalidRecord, Integer.MAX_VALUE)
        );
    }

    @ParameterizedTest(name = "magic={0}, compressionType={1}")
    @MethodSource("magicAndCompressionTypes")
    public void testAppendEmptyLogBelowLogStartOffsetThrowsException(byte magic, CompressionType compressionType) throws IOException {
        createEmptyLogs(logDir, 7);
        UnifiedLog log = createLog(logDir, new LogConfig(new Properties()));
        assertEquals(7L, log.logStartOffset());
        assertEquals(7L, log.logEndOffset());

        long firstOffset = 4L;
        MemoryRecords batch = LogTestUtils.records(
            List.of(new SimpleRecord("k1".getBytes(), "v1".getBytes()),
                    new SimpleRecord("k2".getBytes(), "v2".getBytes()),
                    new SimpleRecord("k3".getBytes(), "v3".getBytes())),
            magic, Compression.of(compressionType).build(),
            RecordBatch.NO_PRODUCER_ID, RecordBatch.NO_PRODUCER_EPOCH, RecordBatch.NO_SEQUENCE,
            firstOffset, RecordBatch.NO_PARTITION_LEADER_EPOCH);
        UnexpectedAppendOffsetException exception = assertThrows(
            UnexpectedAppendOffsetException.class,
            () -> log.appendAsFollower(batch, Integer.MAX_VALUE)
        );
        assertEquals(firstOffset, exception.firstOffset,
            "UnexpectedAppendOffsetException#firstOffset");
        assertEquals(firstOffset + 2, exception.lastOffset,
            "UnexpectedAppendOffsetException#lastOffset");
    }

    @Test
    public void testAppendWithNoTimestamp() throws IOException {
        UnifiedLog log = createLog(logDir, new LogConfig(new Properties()));
        log.appendAsLeader(MemoryRecords.withRecords(Compression.NONE,
            new SimpleRecord(RecordBatch.NO_TIMESTAMP, "key".getBytes(), "value".getBytes())), 0);
    }

    @Test
    public void testAppendToOrReadFromLogInFailedLogDir() throws IOException {
        long pid = 1L;
        short epoch = 0;
        UnifiedLog log = createLog(logDir, new LogConfig(new Properties()));
        log.appendAsLeader(LogTestUtils.singletonRecords(null, null), 0);
        assertEquals(0, TestUtils.records(LogTestUtils.readLog(log, 0, 4096).records).iterator().next().offset());
        Consumer<Integer> append = LogTestUtils.appendTransactionalAsLeader(log, pid, epoch, mockTime);
        append.accept(10);
        // Kind of a hack, but renaming the index to a directory ensures that the append
        // to the index will fail.
        log.activeSegment().txnIndex().renameTo(log.dir());
        assertThrows(KafkaStorageException.class, () -> LogTestUtils.appendEndTxnMarkerAsLeader(log, pid, epoch, ControlRecordType.ABORT,
            mockTime.milliseconds(), 1, 0, TransactionVersion.TV_0.featureLevel()));
        assertThrows(KafkaStorageException.class, () -> log.appendAsLeader(LogTestUtils.singletonRecords(null, null), 0));
        assertThrows(KafkaStorageException.class, () -> TestUtils.records(LogTestUtils.readLog(log, 0, 4096).records).iterator().next().offset());
    }

    @Test
    public void testWriteLeaderEpochCheckpointAfterDirectoryRename() throws IOException {
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder()
                .segmentBytes(1000)
                .indexIntervalBytes(1)
                .maxMessageBytes(64 * 1024)
                .build();
        UnifiedLog log = createLog(logDir, logConfig);
        log.appendAsLeader(LogTestUtils.records(List.of(new SimpleRecord("foo".getBytes()))), 5);
        assertEquals(Optional.of(5), log.latestEpoch());

        // Ensure that after a directory rename, the epoch cache is written to the right location
        TopicPartition tp = UnifiedLog.parseTopicPartitionName(log.dir());
        log.renameDir(UnifiedLog.logDeleteDirName(tp), true);
        log.appendAsLeader(LogTestUtils.records(List.of(new SimpleRecord("foo".getBytes()))), 10);
        assertEquals(Optional.of(10), log.latestEpoch());
        assertTrue(LeaderEpochCheckpointFile.newFile(log.dir()).exists());
        assertFalse(LeaderEpochCheckpointFile.newFile(logDir).exists());
    }

    @Test
    public void testTopicIdTransfersAfterDirectoryRename() throws IOException {
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder()
                .segmentBytes(1000)
                .indexIntervalBytes(1)
                .maxMessageBytes(64 * 1024)
                .build();
        UnifiedLog log = createLog(logDir, logConfig);

        // Write a topic ID to the partition metadata file to ensure it is transferred correctly.
        Uuid topicId = Uuid.randomUuid();
        log.assignTopicId(topicId);

        log.appendAsLeader(LogTestUtils.records(List.of(new SimpleRecord("foo".getBytes()))), 5);
        assertEquals(Optional.of(5), log.latestEpoch());

        // Ensure that after a directory rename, the partition metadata file is written to the right location.
        TopicPartition tp = UnifiedLog.parseTopicPartitionName(log.dir());
        log.renameDir(UnifiedLog.logDeleteDirName(tp), true);
        log.appendAsLeader(LogTestUtils.records(List.of(new SimpleRecord("foo".getBytes()))), 10);
        assertEquals(Optional.of(10), log.latestEpoch());
        assertTrue(PartitionMetadataFile.newFile(log.dir()).exists());
        assertFalse(PartitionMetadataFile.newFile(logDir).exists());

        // Check the topic ID remains in memory and was copied correctly.
        assertTrue(log.topicId().isPresent());
        assertEquals(topicId, log.topicId().get());
        assertEquals(topicId, log.partitionMetadataFile().get().read().topicId());
    }

    @Test
    public void testTopicIdFlushesBeforeDirectoryRename() throws IOException {
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder()
                .segmentBytes(1000)
                .indexIntervalBytes(1)
                .maxMessageBytes(64 * 1024)
                .build();
        UnifiedLog log = createLog(logDir, logConfig);

        // Write a topic ID to the partition metadata file to ensure it is transferred correctly.
        Uuid topicId = Uuid.randomUuid();
        log.partitionMetadataFile().get().record(topicId);

        // Ensure that after a directory rename, the partition metadata file is written to the right location.
        TopicPartition tp = UnifiedLog.parseTopicPartitionName(log.dir());
        log.renameDir(UnifiedLog.logDeleteDirName(tp), true);
        assertTrue(PartitionMetadataFile.newFile(log.dir()).exists());
        assertFalse(PartitionMetadataFile.newFile(logDir).exists());

        // Check the file holds the correct contents.
        assertTrue(log.partitionMetadataFile().get().exists());
        assertEquals(topicId, log.partitionMetadataFile().get().read().topicId());
    }

    @Test
    public void testLeaderEpochCacheClearedAfterDowngradeInAppendedMessages() throws IOException {
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder()
                .segmentBytes(1000)
                .indexIntervalBytes(1)
                .maxMessageBytes(64 * 1024)
                .build();
        UnifiedLog log = createLog(logDir, logConfig);
        log.appendAsLeader(LogTestUtils.records(List.of(new SimpleRecord("foo".getBytes()))), 5);
        assertEquals(Optional.of(5), log.leaderEpochCache().latestEpoch());

        log.appendAsFollower(
            LogTestUtils.records(List.of(new SimpleRecord("foo".getBytes())), RecordVersion.V1.value, 1L),
            5
        );
        assertEquals(Optional.empty(), log.leaderEpochCache().latestEpoch());
    }

    @Test
    public void testLeaderEpochCacheCreatedAfterMessageFormatUpgrade() throws IOException {
        Properties logProps = new Properties();
        logProps.put(LogConfig.INTERNAL_SEGMENT_BYTES_CONFIG, "1000");
        logProps.put(TopicConfig.INDEX_INTERVAL_BYTES_CONFIG, "1");
        logProps.put(TopicConfig.MAX_MESSAGE_BYTES_CONFIG, "65536");
        LogConfig logConfig = new LogConfig(logProps);
        UnifiedLog log = createLog(logDir, logConfig);
        log.appendAsLeaderWithRecordVersion(LogTestUtils.records(List.of(new SimpleRecord("bar".getBytes())),
            RecordBatch.MAGIC_VALUE_V1, 0L), 5, RecordVersion.V1);
        assertTrue(log.latestEpoch().isEmpty());

        log.appendAsLeader(LogTestUtils.records(List.of(new SimpleRecord("foo".getBytes()))), 5);
        assertEquals(5, log.latestEpoch().get());
    }

    @Test
    public void testSplitOnOffsetOverflow() throws IOException {
        // create a log such that one log segment has offsets that overflow, and call the split API on that segment
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder()
                .indexIntervalBytes(1)
                .fileDeleteDelayMs(1000)
                .build();
        LogSegment segmentWithOverflow = createLogWithOverflow(logConfig);
        assertTrue(LogTestUtils.hasOffsetOverflow(log), "At least one segment must have offset overflow");

        List<Record> allRecordsBeforeSplit = allRecords(log);

        // split the segment with overflow
        log.splitOverflowedSegment(segmentWithOverflow);

        // assert we were successfully able to split the segment
        assertEquals(4, log.numberOfSegments());
        verifyRecordsInLog(log, allRecordsBeforeSplit);

        // verify we do not have offset overflow anymore
        assertFalse(LogTestUtils.hasOffsetOverflow(log));
    }

    @Test
    public void testDegenerateSegmentSplit() throws IOException {
        // This tests a scenario where all of the batches appended to a segment have overflowed.
        // When we split the overflowed segment, only one new segment will be created.

        long overflowOffset = (long) Integer.MAX_VALUE + 1;
        MemoryRecords batch1 = MemoryRecords.withRecords(overflowOffset, Compression.NONE, 0,
            new SimpleRecord("a".getBytes()));
        MemoryRecords batch2 = MemoryRecords.withRecords(overflowOffset + 1, Compression.NONE, 0,
            new SimpleRecord("b".getBytes()));

        testDegenerateSplitSegmentWithOverflow(0L, List.of(batch1, batch2));
    }

    @Test
    public void testDegenerateSegmentSplitWithOutOfRangeBatchLastOffset() throws IOException {
        // Degenerate case where the only batch in the segment overflows. In this scenario,
        // the first offset of the batch is valid, but the last overflows.

        long firstBatchBaseOffset = (long) Integer.MAX_VALUE - 1;
        MemoryRecords records = MemoryRecords.withRecords(firstBatchBaseOffset, Compression.NONE, 0,
            new SimpleRecord("a".getBytes()),
            new SimpleRecord("b".getBytes()),
            new SimpleRecord("c".getBytes()));

        testDegenerateSplitSegmentWithOverflow(0L, List.of(records));
    }

    @Test
    public void testReadCommittedWithConcurrentHighWatermarkUpdates() throws Exception {
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder()
                .segmentBytes(1024 * 1024 * 5)
                .build();
        UnifiedLog log = createLog(logDir, logConfig);
        long lastOffset = 50L;

        short producerEpoch = 0;
        long producerId = 15L;
        Consumer<Integer> appendProducer = LogTestUtils.appendTransactionalAsLeader(log, producerId, producerEpoch, mockTime);

        // Thread 1 writes single-record transactions and attempts to read them
        // before they have been aborted, and then aborts them
        Callable<Integer> txnWriteAndReadLoop = () -> {
            int nonEmptyReads = 0;
            while (log.logEndOffset() < lastOffset) {
                long currentLogEndOffset = log.logEndOffset();

                appendProducer.accept(1);

                FetchDataInfo readInfo = log.read(currentLogEndOffset, Integer.MAX_VALUE, FetchIsolation.TXN_COMMITTED, false);

                if (readInfo.records.sizeInBytes() > 0)
                    nonEmptyReads += 1;

                LogTestUtils.appendEndTxnMarkerAsLeader(log, producerId, producerEpoch, ControlRecordType.ABORT,
                    mockTime.milliseconds(), 0, 0, TransactionVersion.TV_0.featureLevel());
            }
            return nonEmptyReads;
        };

        // Thread 2 watches the log and updates the high watermark
        Runnable hwUpdateLoop = () -> assertDoesNotThrow(() -> {
            while (log.logEndOffset() < lastOffset) {
                log.updateHighWatermark(log.logEndOffset());
            }
        });

        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            executor.submit(hwUpdateLoop);

            Future<Integer> future = executor.submit(txnWriteAndReadLoop);
            int nonEmptyReads = future.get();

            assertEquals(0, nonEmptyReads);
        } finally {
            executor.shutdownNow();
            assertDoesNotThrow(() -> executor.awaitTermination(60, TimeUnit.SECONDS));
        }
    }

    @Test
    public void testTransactionIndexUpdated() throws IOException {
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder()
                .segmentBytes(1024 * 1024 * 5)
                .build();
        UnifiedLog log = createLog(logDir, logConfig);
        short epoch = 0;

        long pid1 = 1L;
        long pid2 = 2L;
        long pid3 = 3L;
        long pid4 = 4L;

        Consumer<Integer> appendPid1 = LogTestUtils.appendTransactionalAsLeader(log, pid1, epoch, mockTime);
        Consumer<Integer> appendPid2 = LogTestUtils.appendTransactionalAsLeader(log, pid2, epoch, mockTime);
        Consumer<Integer> appendPid3 = LogTestUtils.appendTransactionalAsLeader(log, pid3, epoch, mockTime);
        Consumer<Integer> appendPid4 = LogTestUtils.appendTransactionalAsLeader(log, pid4, epoch, mockTime);

        // mix transactional and non-transactional data
        appendPid1.accept(5); // nextOffset: 5
        LogTestUtils.appendNonTransactionalAsLeader(log, 3); // 8
        appendPid2.accept(2); // 10
        appendPid1.accept(4); // 14
        appendPid3.accept(3); // 17
        LogTestUtils.appendNonTransactionalAsLeader(log, 2); // 19
        appendPid1.accept(10); // 29
        LogTestUtils.appendEndTxnMarkerAsLeader(log, pid1, epoch, ControlRecordType.ABORT,
            mockTime.milliseconds(), 0, 0, TransactionVersion.TV_0.featureLevel()); // 30
        appendPid2.accept(6); // 36
        appendPid4.accept(3); // 39
        LogTestUtils.appendNonTransactionalAsLeader(log, 10); // 49
        appendPid3.accept(9); // 58
        LogTestUtils.appendEndTxnMarkerAsLeader(log, pid3, epoch, ControlRecordType.COMMIT,
            mockTime.milliseconds(), 0, 0, TransactionVersion.TV_0.featureLevel()); // 59
        appendPid4.accept(8); // 67
        appendPid2.accept(7); // 74
        LogTestUtils.appendEndTxnMarkerAsLeader(log, pid2, epoch, ControlRecordType.ABORT,
            mockTime.milliseconds(), 0, 0, TransactionVersion.TV_0.featureLevel()); // 75
        LogTestUtils.appendNonTransactionalAsLeader(log, 10); // 85
        appendPid4.accept(4); // 89
        LogTestUtils.appendEndTxnMarkerAsLeader(log, pid4, epoch, ControlRecordType.COMMIT,
            mockTime.milliseconds(), 0, 0, TransactionVersion.TV_0.featureLevel()); // 90

        List<AbortedTxn> abortedTransactions = new ArrayList<>();
        for (LogSegment segment : log.logSegments()) {
            abortedTransactions.addAll(segment.txnIndex().allAbortedTxns());
        }
        List<AbortedTxn> expectedTransactions = List.of(
            new AbortedTxn().setProducerId(pid1).setFirstOffset(0L).setLastOffset(29L).setLastStableOffset(8L),
            new AbortedTxn().setProducerId(pid2).setFirstOffset(8L).setLastOffset(74L).setLastStableOffset(36L)
        );
        assertEquals(expectedTransactions, abortedTransactions);

        // Verify caching of the segment position of the first unstable offset
        log.updateHighWatermark(30L);
        assertCachedFirstUnstableOffset(log, 8L);

        log.updateHighWatermark(75L);
        assertCachedFirstUnstableOffset(log, 36L);

        log.updateHighWatermark(log.logEndOffset());
        assertEquals(Optional.empty(), log.firstUnstableOffset());
    }

    @Test
    public void testCollectAbortedTransactionsFromStartOffset() throws IOException {
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder()
                .segmentBytes(1024 * 1024 * 5)
                .build();
        UnifiedLog log = createLog(logDir, logConfig);
        short epoch = 0;
        long pid1 = 1L;
        long pid2 = 2L;
        Consumer<Integer> appendPid1 = LogTestUtils.appendTransactionalAsLeader(log, pid1, epoch, mockTime);
        Consumer<Integer> appendPid2 = LogTestUtils.appendTransactionalAsLeader(log, pid2, epoch, mockTime);

        appendPid1.accept(2); // 0-1
        appendPid2.accept(2); // 2-3
        LogTestUtils.appendEndTxnMarkerAsLeader(log, pid1, epoch, ControlRecordType.ABORT,
            mockTime.milliseconds(), 0, 0, TransactionVersion.TV_0.featureLevel()); // 4
        LogTestUtils.appendNonTransactionalAsLeader(log, 3); // 5-7
        LogTestUtils.appendEndTxnMarkerAsLeader(log, pid2, epoch, ControlRecordType.ABORT,
            mockTime.milliseconds(), 0, 0, TransactionVersion.TV_0.featureLevel()); // 8
        LogTestUtils.appendNonTransactionalAsLeader(log, 3); // 9-11

        AbortedTxn abortedPid1 = new AbortedTxn().setProducerId(pid1).setFirstOffset(0L).setLastOffset(4L).setLastStableOffset(2L);
        AbortedTxn abortedPid2 = new AbortedTxn().setProducerId(pid2).setFirstOffset(2L).setLastOffset(8L).setLastStableOffset(9L);
        assertEquals(List.of(abortedPid1, abortedPid2), log.collectAbortedTransactions(0L, 12L));
        // The transaction of pid1 ended at offset 4, the one of pid2 spans offset 6
        assertEquals(List.of(abortedPid2), log.collectAbortedTransactions(6L, 12L));
        assertEquals(List.of(), log.collectAbortedTransactions(9L, 12L));
    }

    private void createEmptyLogs(File dir, int... offsets) throws IOException {
        for (int offset : offsets) {
            Files.createFile(LogFileUtils.logFile(dir, offset).toPath());
            Files.createFile(LogFileUtils.offsetIndexFile(dir, offset).toPath());
        }
    }

    private static List<Record> allRecords(UnifiedLog log) {
        List<Record> recordsFound = new ArrayList<>();
        for (LogSegment logSegment : log.logSegments()) {
            recordsFound.addAll(TestUtils.records(logSegment.log()));
        }
        return recordsFound;
    }

    private static void verifyRecordsInLog(UnifiedLog log, List<Record> expectedRecords) {
        assertEquals(expectedRecords, allRecords(log));
    }

    private LogSegment createLogWithOverflow(LogConfig logConfig) throws IOException {
        LogTestUtils.initializeLogDirWithOverflowedSegment(logDir);
        log = createLog(logDir, logConfig, Long.MAX_VALUE);
        return LogTestUtils.firstOverflowSegment(log).orElseThrow(
            () -> new AssertionError("Failed to create log with a segment which has overflowed offsets"));
    }

    private void testDegenerateSplitSegmentWithOverflow(long segmentBaseOffset, List<MemoryRecords> records) throws IOException {
        try (FileRecords segment = LogTestUtils.rawSegment(logDir, segmentBaseOffset)) {
            // Need to create the offset files explicitly to avoid triggering segment recovery to truncate segment.
            Files.createFile(LogFileUtils.offsetIndexFile(logDir, segmentBaseOffset).toPath());
            Files.createFile(LogFileUtils.timeIndexFile(logDir, segmentBaseOffset).toPath());
            for (MemoryRecords record : records)
                segment.append(record);
        }

        LogConfig logConfig = new LogTestUtils.LogConfigBuilder()
                .indexIntervalBytes(1)
                .fileDeleteDelayMs(1000)
                .build();
        UnifiedLog log = createLog(logDir, logConfig, Long.MAX_VALUE);

        LogSegment segmentWithOverflow = LogTestUtils.firstOverflowSegment(log).orElseThrow(
            () -> new AssertionError("Failed to create log with a segment which has overflowed offsets"));

        List<Record> allRecordsBeforeSplit = allRecords(log);
        log.splitOverflowedSegment(segmentWithOverflow);

        assertEquals(1, log.numberOfSegments());

        long firstBatchBaseOffset = records.get(0).batches().iterator().next().baseOffset();
        assertEquals(firstBatchBaseOffset, log.activeSegment().baseOffset());
        verifyRecordsInLog(log, allRecordsBeforeSplit);

        assertFalse(LogTestUtils.hasOffsetOverflow(log));
    }

    private record TimestampAndEpoch(long timestamp, int leaderEpoch) { }

    private void prepare(int logStartOffset) throws IOException {
        RemoteLogManagerConfig config = createRemoteLogManagerConfig();
        DelayedOperationPurgatory<DelayedRemoteListOffsets> purgatory =
            new DelayedOperationPurgatory<>("RemoteListOffsets", 0);
        remoteLogManager = spy(new RemoteLogManager(
            config,
            0,
            logDir.getAbsolutePath(),
            "clusterId",
            mockTime,
            tp -> Optional.empty(),
            (tp, l) -> { },
            brokerTopicStats,
            new Metrics(),
            Optional.empty()
        ));
        remoteLogManager.setDelayedOperationPurgatory(purgatory);

        LogConfig logConfig = new LogTestUtils.LogConfigBuilder()
                .segmentBytes(200)
                .indexIntervalBytes(1)
                .remoteLogStorageEnable(true)
                .build();

        log = createLog(logDir, logConfig, logStartOffset, 0L, brokerTopicStats,
                mockTime.scheduler, mockTime, producerStateManagerConfig, true, Optional.empty(), true);

        // Verify earliest pending upload offset for empty log
        assertFetchOffsetBySpecialTimestamp(log, Optional.of(remoteLogManager),
            new FileRecords.TimestampAndOffset(ListOffsetsResponse.UNKNOWN_TIMESTAMP, logStartOffset, Optional.empty()),
            ListOffsetsRequest.EARLIEST_PENDING_UPLOAD_TIMESTAMP);

        timestampAndEpochs = prepareLogWithSequentialRecords(log, 3);
    }

    private List<TimestampAndEpoch> prepareLogWithSequentialRecords(UnifiedLog log, int recordCount) throws IOException {
        long firstTimestamp = mockTime.milliseconds();
        List<TimestampAndEpoch> result = new ArrayList<>();

        for (int i = 0; i < recordCount; i++) {
            TimestampAndEpoch timestampAndEpoch = new TimestampAndEpoch(firstTimestamp + i, i);
            log.appendAsLeader(
                singletonRecords(TestUtils.randomBytes(10), firstTimestamp + i),
                timestampAndEpoch.leaderEpoch
            );
            result.add(timestampAndEpoch);
        }

        return result;
    }

    private void assertFetchOffsetBySpecialTimestamp(UnifiedLog log,
                                                      Optional<RemoteLogManager> remoteLogManagerOpt,
                                                      FileRecords.TimestampAndOffset expected,
                                                      long timestamp) {
        Optional<AsyncOffsetReader> remoteOffsetReader = remoteLogManagerOpt.map(rlm -> rlm);
        OffsetResultHolder offsetResultHolder = log.fetchOffsetByTimestamp(timestamp, remoteOffsetReader);
        assertEquals(new OffsetResultHolder(expected), offsetResultHolder);
    }

    private void assertFetchOffsetByTimestamp(UnifiedLog log,
                                               Optional<RemoteLogManager> remoteLogManagerOpt,
                                               Optional<FileRecords.TimestampAndOffset> expected,
                                               long timestamp) throws Exception {
        Optional<AsyncOffsetReader> remoteOffsetReader = remoteLogManagerOpt.map(rlm -> rlm);
        OffsetResultHolder offsetResultHolder = log.fetchOffsetByTimestamp(timestamp, remoteOffsetReader);
        assertTrue(offsetResultHolder.futureHolderOpt().isPresent());
        offsetResultHolder.futureHolderOpt().get().taskFuture().get(1, TimeUnit.SECONDS);
        assertTrue(offsetResultHolder.futureHolderOpt().get().taskFuture().isDone());
        assertTrue(offsetResultHolder.futureHolderOpt().get().taskFuture().get().hasTimestampAndOffset());
        assertEquals(expected.get(), offsetResultHolder.futureHolderOpt().get().taskFuture().get().timestampAndOffset().orElse(null));
    }

    private void assertCachedFirstUnstableOffset(UnifiedLog log, long expectedOffset) throws IOException {
        assertTrue(log.producerStateManager().firstUnstableOffset().isPresent());
        LogOffsetMetadata firstUnstableOffset = log.producerStateManager().firstUnstableOffset().get();
        assertEquals(expectedOffset, firstUnstableOffset.messageOffset);
        assertFalse(firstUnstableOffset.messageOffsetOnly());
        assertValidLogOffsetMetadata(log, firstUnstableOffset);
    }

    private void assertFetchOffsetByTimestamp(RemoteLogManager remoteLogManager,
                                               FileRecords.TimestampAndOffset expected,
                                               long timestamp,
                                               UnifiedLog testLog) throws Exception {
        OffsetResultHolder offsetResultHolder = testLog.fetchOffsetByTimestamp(timestamp, Optional.of(remoteLogManager));
        assertTrue(offsetResultHolder.futureHolderOpt().isPresent());
        offsetResultHolder.futureHolderOpt().get().taskFuture().get(1, TimeUnit.SECONDS);
        assertTrue(offsetResultHolder.futureHolderOpt().get().taskFuture().isDone());
        assertTrue(offsetResultHolder.futureHolderOpt().get().taskFuture().get().hasTimestampAndOffset());
        assertEquals(expected, offsetResultHolder.futureHolderOpt().get().taskFuture().get().timestampAndOffset().orElse(null));
    }

    private RemoteLogManagerConfig createRemoteLogManagerConfig() {
        Properties props = new Properties();
        props.put(RemoteLogManagerConfig.REMOTE_LOG_STORAGE_SYSTEM_ENABLE_PROP, "true");
        props.put(RemoteLogManagerConfig.REMOTE_STORAGE_MANAGER_CLASS_NAME_PROP, NoOpRemoteStorageManager.class.getName());
        props.put(RemoteLogManagerConfig.REMOTE_LOG_METADATA_MANAGER_CLASS_NAME_PROP, NoOpRemoteLogMetadataManager.class.getName());
        props.put(RemoteLogManagerConfig.REMOTE_LOG_READER_THREADS_PROP, "2");
        return new RemoteLogManagerConfig(new AbstractConfig(RemoteLogManagerConfig.configDef(), props));
    }

    private long meterCount(String metricName) {
        return KafkaYammerMetrics.defaultRegistry().allMetrics().entrySet().stream()
                .filter(e -> e.getKey().getMBeanName().endsWith(metricName))
                .map(e -> ((Meter) e.getValue()).count())
                .findFirst()
                .orElseThrow(() -> new AssertionError("Unable to find metric " + metricName));
    }

    @Test
    public void testTransactionIndexUpdatedThroughReplication() throws IOException {
        short epoch = 0;
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder().segmentBytes(1024 * 1024 * 5).build();
        log = createLog(logDir, logConfig);
        ByteBuffer buffer = ByteBuffer.allocate(2048);

        long pid1 = 1L;
        long pid2 = 2L;
        long pid3 = 3L;
        long pid4 = 4L;

        BiConsumer<Long, Integer> appendPid1 = appendTransactionalToBuffer(buffer, pid1, epoch);
        BiConsumer<Long, Integer> appendPid2 = appendTransactionalToBuffer(buffer, pid2, epoch);
        BiConsumer<Long, Integer> appendPid3 = appendTransactionalToBuffer(buffer, pid3, epoch);
        BiConsumer<Long, Integer> appendPid4 = appendTransactionalToBuffer(buffer, pid4, epoch);

        appendPid1.accept(0L, 5);
        appendNonTransactionalToBuffer(buffer, 5L, 3);
        appendPid2.accept(8L, 2);
        appendPid1.accept(10L, 4);
        appendPid3.accept(14L, 3);
        appendNonTransactionalToBuffer(buffer, 17L, 2);
        appendPid1.accept(19L, 10);
        appendEndTxnMarkerToBuffer(buffer, pid1, epoch, 29L, ControlRecordType.ABORT);
        appendPid2.accept(30L, 6);
        appendPid4.accept(36L, 3);
        appendNonTransactionalToBuffer(buffer, 39L, 10);
        appendPid3.accept(49L, 9);
        appendEndTxnMarkerToBuffer(buffer, pid3, epoch, 58L, ControlRecordType.COMMIT);
        appendPid4.accept(59L, 8);
        appendPid2.accept(67L, 7);
        appendEndTxnMarkerToBuffer(buffer, pid2, epoch, 74L, ControlRecordType.ABORT);
        appendNonTransactionalToBuffer(buffer, 75L, 10);
        appendPid4.accept(85L, 4);
        appendEndTxnMarkerToBuffer(buffer, pid4, epoch, 89L, ControlRecordType.COMMIT);

        buffer.flip();

        appendAsFollower(log, MemoryRecords.readableRecords(buffer), epoch);

        List<AbortedTxn> abortedTransactions = LogTestUtils.allAbortedTransactions(log);
        List<AbortedTxn> expectedTransactions = List.of(
            new AbortedTxn().setProducerId(pid1).setFirstOffset(0L).setLastOffset(29L).setLastStableOffset(8L),
            new AbortedTxn().setProducerId(pid2).setFirstOffset(8L).setLastOffset(74L).setLastStableOffset(36L)
        );

        assertEquals(expectedTransactions, abortedTransactions);

        // Verify caching of the segment position of the first unstable offset
        log.updateHighWatermark(30L);
        assertCachedFirstUnstableOffset(log, 8L);

        log.updateHighWatermark(75L);
        assertCachedFirstUnstableOffset(log, 36L);

        log.updateHighWatermark(log.logEndOffset());
        assertEquals(Optional.empty(), log.firstUnstableOffset());
    }

    @Test
    public void testZombieCoordinatorFenced() throws IOException {
        long pid = 1L;
        short epoch = 0;
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder().segmentBytes(1024 * 1024 * 5).build();
        log = createLog(logDir, logConfig);

        Consumer<Integer> append = LogTestUtils.appendTransactionalAsLeader(log, pid, epoch, mockTime);

        append.accept(10);
        LogTestUtils.appendEndTxnMarkerAsLeader(log, pid, epoch, ControlRecordType.ABORT, mockTime.milliseconds(),
            1, 0, TransactionVersion.TV_0.featureLevel());

        append.accept(5);
        LogTestUtils.appendEndTxnMarkerAsLeader(log, pid, epoch, ControlRecordType.COMMIT, mockTime.milliseconds(),
            2, 0, TransactionVersion.TV_0.featureLevel());

        assertThrows(TransactionCoordinatorFencedException.class,
            () -> LogTestUtils.appendEndTxnMarkerAsLeader(log, pid, epoch, ControlRecordType.ABORT, mockTime.milliseconds(),
                1, 0, TransactionVersion.TV_0.featureLevel()));
    }

    @Test
    public void testZombieCoordinatorFencedEmptyTransaction() throws IOException {
        long pid = 1L;
        short epoch = 0;
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder().segmentBytes(1024 * 1024 * 5).build();
        log = createLog(logDir, logConfig);

        ByteBuffer buffer = ByteBuffer.allocate(256);
        BiConsumer<Long, Integer> append = appendTransactionalToBuffer(buffer, pid, epoch, 1);
        append.accept(0L, 10);
        appendEndTxnMarkerToBuffer(buffer, pid, epoch, 10L, ControlRecordType.COMMIT, 1);

        buffer.flip();
        log.appendAsFollower(MemoryRecords.readableRecords(buffer), epoch);

        LogTestUtils.appendEndTxnMarkerAsLeader(log, pid, epoch, ControlRecordType.ABORT, mockTime.milliseconds(),
                2, 1, TransactionVersion.TV_0.featureLevel());
        LogTestUtils.appendEndTxnMarkerAsLeader(log, pid, epoch, ControlRecordType.ABORT, mockTime.milliseconds(),
            2, 1, TransactionVersion.TV_0.featureLevel());
        assertThrows(TransactionCoordinatorFencedException.class,
            () -> LogTestUtils.appendEndTxnMarkerAsLeader(log, pid, epoch, ControlRecordType.ABORT, mockTime.milliseconds(),
                1, 1, TransactionVersion.TV_0.featureLevel()));
    }

    @ParameterizedTest(name = "testEndTxnWithFencedProducerEpoch with transactionVersion={0}")
    @ValueSource(shorts = {0, 1, 2})
    public void testEndTxnWithFencedProducerEpoch(short transactionVersion) throws IOException {
        long producerId = 1L;
        short epoch = 5;
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder().segmentBytes(1024 * 1024 * 5).build();
        log = createLog(logDir, logConfig);

        // First, write some transactional records to establish the current epoch
        MemoryRecords records = MemoryRecords.withTransactionalRecords(
            Compression.NONE, producerId, epoch, 0,
            new SimpleRecord("key".getBytes(), "value".getBytes())
        );
        log.appendAsLeader(records, 0, AppendOrigin.CLIENT, RequestLocal.noCaching(), VerificationGuard.SENTINEL, transactionVersion);

        // Test 1: Old epoch (epoch - 1) should be rejected for both TV0/TV1 and TV2
        // TV0/TV1: markerEpoch < currentEpoch is rejected
        // TV2: markerEpoch <= currentEpoch is rejected (requires strict >)
        assertThrows(InvalidProducerEpochException.class,
            () -> LogTestUtils.appendEndTxnMarkerAsLeader(log, producerId, (short) (epoch - 1),
                ControlRecordType.ABORT, mockTime.milliseconds(), 1, 0, transactionVersion));

        // Test 2: Same epoch behavior differs between TV0/TV1 and TV2
        // TV0/TV1: same epoch is allowed (markerEpoch >= currentEpoch)
        // TV2: same epoch is rejected (requires strict >, markerEpoch > currentEpoch)
        if (transactionVersion >= 2) {
            // TV2: same epoch should be rejected
            assertThrows(InvalidProducerEpochException.class,
                () -> LogTestUtils.appendEndTxnMarkerAsLeader(log, producerId, epoch,
                    ControlRecordType.ABORT, mockTime.milliseconds(), 1, 0, transactionVersion));
        } else {
            // TV0/TV1: same epoch should be allowed
            assertDoesNotThrow(() -> LogTestUtils.appendEndTxnMarkerAsLeader(log, producerId, epoch,
                ControlRecordType.ABORT, mockTime.milliseconds(), 1, 0, transactionVersion));
        }
    }

    @Test
    public void testTV2MarkerWithBumpedEpochSucceeds() throws IOException {
        // Test that TV2 markers with bumped epochs (epoch + 1) are accepted (positive case)
        // TV2 (KIP-890): Coordinator bumps epoch before writing marker, so markerEpoch = currentEpoch + 1
        short transactionVersion = 2;
        long producerId = 1L;
        short epoch = 5;
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder().segmentBytes(1024 * 1024 * 5).build();
        log = createLog(logDir, logConfig);

        // First, write some transactional records to establish the current epoch
        MemoryRecords records = MemoryRecords.withTransactionalRecords(
            Compression.NONE, producerId, epoch, 0,
            new SimpleRecord("key".getBytes(), "value".getBytes())
        );
        log.appendAsLeader(records, 0, AppendOrigin.CLIENT, RequestLocal.noCaching(), VerificationGuard.SENTINEL, transactionVersion);

        // TV2: Verify that bumped epoch (epoch + 1) is accepted
        short bumpedEpoch = (short) (epoch + 1);
        assertDoesNotThrow(() -> LogTestUtils.appendEndTxnMarkerAsLeader(log, producerId, bumpedEpoch,
            ControlRecordType.COMMIT, mockTime.milliseconds(), 1,
            0, TransactionVersion.TV_2.featureLevel()));

        // Verify the marker was successfully appended by checking producer state
        ProducerStateEntry producerState = log.producerStateManager().activeProducers().get(producerId);
        assertNotNull(producerState);
        // After a commit marker, the producer epoch should be updated to the bumped epoch for TV2
        assertEquals(bumpedEpoch, producerState.producerEpoch());
    }

    @Test
    public void testReplicationWithTVUnknownAllowed() throws IOException {
        // Test that TV_UNKNOWN is allowed for replication (REPLICATION origin) and uses TV_0 validation
        // This simulates the scenario where:
        // 1. Leader receives WriteTxnMarkersRequest with transactionVersion=2 and validates with strict TV2 rules
        // 2. Leader writes MemoryRecords to log (transactionVersion is not stored in MemoryRecords)
        // 3. Follower receives MemoryRecords via replication (without transactionVersion metadata)
        // 4. Follower uses TV_UNKNOWN which defaults to TV_0 validation (more permissive, safe because leader already validated)
        long producerId = 1L;
        short epoch = 5;
        int coordinatorEpoch = 1;
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder().segmentBytes(1024 * 1024 * 5).build();
        log = createLog(logDir, logConfig);

        // Step 1: Write transactional records as leader to establish current epoch
        MemoryRecords transactionalRecords = MemoryRecords.withTransactionalRecords(
            Compression.NONE, producerId, epoch, 0,
            new SimpleRecord("key".getBytes(), "value".getBytes())
        );
        log.appendAsLeader(transactionalRecords, 0, AppendOrigin.CLIENT, RequestLocal.noCaching(), VerificationGuard.SENTINEL, TransactionVersion.TV_2.featureLevel());

        // Step 2: Simulate leader writing TV2 marker with bumped epoch (epoch + 1)
        // This is what happens at the leader when WriteTxnMarkersRequest is received
        short bumpedEpoch = (short) (epoch + 1);
        MemoryRecords leaderMarker = MemoryRecords.withEndTransactionMarker(
            mockTime.milliseconds(),
            producerId,
            bumpedEpoch,
            new EndTransactionMarker(ControlRecordType.COMMIT, coordinatorEpoch)
        );
        // Leader validates with TV2 (strict: markerEpoch > currentEpoch)
        log.appendAsLeader(leaderMarker, 0, AppendOrigin.COORDINATOR, RequestLocal.noCaching(), VerificationGuard.SENTINEL, TransactionVersion.TV_2.featureLevel());

        // Verify leader state
        ProducerStateEntry leaderProducerState = log.producerStateManager().activeProducers().get(producerId);
        assertNotNull(leaderProducerState);
        assertEquals(bumpedEpoch, leaderProducerState.producerEpoch());

        // Step 3: Create a new log to simulate a follower
        File followerLogDir = TestUtils.randomPartitionLogDir(tmpDir);
        UnifiedLog followerLog = createLog(followerLogDir, logConfig);

        // Step 4: Follower replicates transactional records first
        MemoryRecords followerTransactionalRecords = MemoryRecords.withTransactionalRecords(
            0L, Compression.NONE, producerId, epoch, 0, 0,
            new SimpleRecord("key".getBytes(), "value".getBytes())
        );
        followerLog.appendAsFollower(followerTransactionalRecords, 0);

        // Step 5: Follower replicates the marker (appendAsFollower uses TV_UNKNOWN internally)
        // This should succeed because TV_UNKNOWN is allowed for REPLICATION origin
        // and defaults to TV_0 validation (markerEpoch >= currentEpoch), which is more permissive
        // The marker should be at offset 1 (after the transactional record at offset 0)
        MemoryRecords followerMarker = MemoryRecords.withEndTransactionMarker(
            1L, // offset after the transactional record
            mockTime.milliseconds(),
            0, // partition leader epoch
            producerId,
            bumpedEpoch,
            new EndTransactionMarker(ControlRecordType.COMMIT, coordinatorEpoch)
        );

        // This should not throw an exception - TV_UNKNOWN is allowed for replication
        assertDoesNotThrow(() -> followerLog.appendAsFollower(followerMarker, 0));

        // Verify follower state matches leader state
        ProducerStateEntry followerProducerState = followerLog.producerStateManager().activeProducers().get(producerId);
        assertNotNull(followerProducerState);
        assertEquals(bumpedEpoch, followerProducerState.producerEpoch());
        assertEquals(coordinatorEpoch, followerProducerState.coordinatorEpoch());

        // Verify the marker was written to the follower log
        assertEquals(2L, followerLog.logEndOffset()); // 1 transactional record + 1 marker
    }

    @Test
    public void testLeaderRejectsTVUnknownForTransactionMarker() throws IOException {
        // Test that TV_UNKNOWN is rejected for COORDINATOR origin (leader writing transaction markers)
        // TV_UNKNOWN is only allowed for REPLICATION origin (followers)
        long producerId = 1L;
        short epoch = 5;
        int coordinatorEpoch = 1;
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder().segmentBytes(1024 * 1024 * 5).build();
        log = createLog(logDir, logConfig);

        // Write transactional records as leader to establish current epoch
        MemoryRecords transactionalRecords = MemoryRecords.withTransactionalRecords(
            Compression.NONE, producerId, epoch, 0,
            new SimpleRecord("key".getBytes(), "value".getBytes())
        );
        log.appendAsLeader(transactionalRecords, 0, AppendOrigin.CLIENT, RequestLocal.noCaching(), VerificationGuard.SENTINEL, TransactionVersion.TV_2.featureLevel());

        // Attempt to write a transaction marker with TV_UNKNOWN as COORDINATOR (leader)
        // This should throw IllegalArgumentException because TV_UNKNOWN is not allowed for COORDINATOR origin
        MemoryRecords marker = MemoryRecords.withEndTransactionMarker(
            mockTime.milliseconds(),
            producerId,
            (short) (epoch + 1), // bumped epoch for TV2
            new EndTransactionMarker(ControlRecordType.COMMIT, coordinatorEpoch)
        );

        IllegalArgumentException exception = assertThrows(IllegalArgumentException.class, () ->
            log.appendAsLeader(marker, 0, AppendOrigin.COORDINATOR, RequestLocal.noCaching(), VerificationGuard.SENTINEL, TransactionVersion.TV_UNKNOWN));

        assertTrue(exception.getMessage().contains("transactionVersion must be explicitly specified"));
        assertTrue(exception.getMessage().contains("TV_UNKNOWN"));
        assertTrue(exception.getMessage().contains("COORDINATOR"));
    }

    @Test
    public void testLastStableOffsetDoesNotExceedLogStartOffsetMidSegment() throws IOException {
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder().segmentBytes(1024 * 1024 * 5).build();
        log = createLog(logDir, logConfig);
        short epoch = 0;
        long pid = 1L;
        Consumer<Integer> appendPid = LogTestUtils.appendTransactionalAsLeader(log, pid, epoch, mockTime);

        appendPid.accept(5);
        LogTestUtils.appendNonTransactionalAsLeader(log, 3);
        assertEquals(8L, log.logEndOffset());

        log.roll();
        assertEquals(2, log.logSegments().size());
        appendPid.accept(5);

        assertEquals(Optional.of(0L), log.firstUnstableOffset());

        log.updateHighWatermark(log.logEndOffset());
        log.maybeIncrementLogStartOffset(5L, LogStartOffsetIncrementReason.ClientRecordDeletion);

        // the first unstable offset should be lower bounded by the log start offset
        assertEquals(Optional.of(5L), log.firstUnstableOffset());
    }

    @Test
    public void testLastStableOffsetDoesNotExceedLogStartOffsetAfterSegmentDeletion() throws IOException {
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder().segmentBytes(1024 * 1024 * 5).build();
        log = createLog(logDir, logConfig);
        short epoch = 0;
        long pid = 1L;
        Consumer<Integer> appendPid = LogTestUtils.appendTransactionalAsLeader(log, pid, epoch, mockTime);

        appendPid.accept(5);
        LogTestUtils.appendNonTransactionalAsLeader(log, 3);
        assertEquals(8L, log.logEndOffset());

        log.roll();
        assertEquals(2, log.logSegments().size());
        appendPid.accept(5);

        assertEquals(Optional.of(0L), log.firstUnstableOffset());

        log.updateHighWatermark(log.logEndOffset());
        log.maybeIncrementLogStartOffset(8L, LogStartOffsetIncrementReason.ClientRecordDeletion);
        log.updateHighWatermark(log.logEndOffset());
        assertTrue(log.deleteOldSegments() > 0, "At least one segment should be deleted");
        assertEquals(1, log.logSegments().size());

        // the first unstable offset should be lower bounded by the log start offset
        assertEquals(Optional.of(8L), log.firstUnstableOffset());
    }

    @Test
    public void testAppendToTransactionIndexFailure() throws IOException {
        long pid = 1L;
        short epoch = 0;
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder().segmentBytes(1024 * 1024 * 5).build();
        log = createLog(logDir, logConfig);

        Consumer<Integer> append = LogTestUtils.appendTransactionalAsLeader(log, pid, epoch, mockTime);
        append.accept(10);

        // Kind of a hack, but renaming the index to a directory ensures that the append
        // to the index will fail.
        log.activeSegment().txnIndex().renameTo(log.dir());

        // The append will be written to the log successfully, but the write to the index will fail
        assertThrows(KafkaStorageException.class,
            () -> LogTestUtils.appendEndTxnMarkerAsLeader(log, pid, epoch, ControlRecordType.ABORT, mockTime.milliseconds(),
                1, 0, TransactionVersion.TV_0.featureLevel()));
        assertEquals(11L, log.logEndOffset());
        assertEquals(0L, log.lastStableOffset());

        // Try the append a second time. The appended offset in the log should not increase
        // because the log dir is marked as failed.  Nor will there be a write to the transaction
        // index.
        assertThrows(KafkaStorageException.class,
            () -> LogTestUtils.appendEndTxnMarkerAsLeader(log, pid, epoch, ControlRecordType.ABORT, mockTime.milliseconds(),
                1, 0, TransactionVersion.TV_0.featureLevel()));
        assertEquals(11L, log.logEndOffset());
        assertEquals(0L, log.lastStableOffset());

        // Even if the high watermark is updated, the first unstable offset does not move
        log.updateHighWatermark(12L);
        assertEquals(0L, log.lastStableOffset());

        assertThrows(KafkaStorageException.class, () -> log.close());
        UnifiedLog reopenedLog = createLog(logDir, logConfig, 0L, 0L, brokerTopicStats, mockTime.scheduler, mockTime,
            producerStateManagerConfig, false, Optional.empty(), false);
        assertEquals(11L, reopenedLog.logEndOffset());
        assertEquals(1, reopenedLog.activeSegment().txnIndex().allAbortedTxns().size());
        reopenedLog.updateHighWatermark(12L);
        assertEquals(Optional.empty(), reopenedLog.firstUnstableOffset());
    }

    @Test
    public void testOffsetSnapshot() throws IOException {
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder().segmentBytes(1024 * 1024 * 5).build();
        log = createLog(logDir, logConfig);

        // append a few records
        appendAsFollower(
            log,
            MemoryRecords.withRecords(
                Compression.NONE,
                new SimpleRecord("a".getBytes()),
                new SimpleRecord("b".getBytes()),
                new SimpleRecord("c".getBytes())
            ),
            5
        );

        log.updateHighWatermark(3L);
        LogOffsetSnapshot offsets = log.fetchOffsetSnapshot();
        assertEquals(3L, offsets.highWatermark().messageOffset);
        assertFalse(offsets.highWatermark().messageOffsetOnly());

        offsets = log.fetchOffsetSnapshot();
        assertEquals(3L, offsets.highWatermark().messageOffset);
        assertFalse(offsets.highWatermark().messageOffsetOnly());
    }

    @Test
    public void testLastStableOffsetWithMixedProducerData() throws IOException {
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder().segmentBytes(1024 * 1024 * 5).build();
        log = createLog(logDir, logConfig);

        // for convenience, both producers share the same epoch
        short epoch = 5;

        long pid1 = 137L;
        int seq1 = 0;
        long pid2 = 983L;
        int seq2 = 0;

        // add some transactional records
        LogAppendInfo firstAppendInfo = log.appendAsLeader(MemoryRecords.withTransactionalRecords(Compression.NONE, pid1, epoch, seq1,
            new SimpleRecord("a".getBytes()),
            new SimpleRecord("b".getBytes()),
            new SimpleRecord("c".getBytes())), 0);
        assertEquals(Optional.of(firstAppendInfo.firstOffset()), log.firstUnstableOffset());

        // mix in some non-transactional data
        log.appendAsLeader(MemoryRecords.withRecords(Compression.NONE,
            new SimpleRecord("g".getBytes()),
            new SimpleRecord("h".getBytes()),
            new SimpleRecord("i".getBytes())), 0);

        // append data from a second transactional producer
        LogAppendInfo secondAppendInfo = log.appendAsLeader(MemoryRecords.withTransactionalRecords(Compression.NONE, pid2, epoch, seq2,
            new SimpleRecord("d".getBytes()),
            new SimpleRecord("e".getBytes()),
            new SimpleRecord("f".getBytes())), 0);

        // LSO should not have changed
        assertEquals(Optional.of(firstAppendInfo.firstOffset()), log.firstUnstableOffset());

        // now first producer's transaction is aborted
        LogAppendInfo abortAppendInfo = LogTestUtils.appendEndTxnMarkerAsLeader(log, pid1, epoch, ControlRecordType.ABORT,
            mockTime.milliseconds(), 0, 0, TransactionVersion.TV_0.featureLevel());
        log.updateHighWatermark(abortAppendInfo.lastOffset() + 1);

        // LSO should now point to one less than the first offset of the second transaction
        assertEquals(Optional.of(secondAppendInfo.firstOffset()), log.firstUnstableOffset());

        // commit the second transaction
        LogAppendInfo commitAppendInfo = LogTestUtils.appendEndTxnMarkerAsLeader(log, pid2, epoch, ControlRecordType.COMMIT,
            mockTime.milliseconds(), 0, 0, TransactionVersion.TV_0.featureLevel());
        log.updateHighWatermark(commitAppendInfo.lastOffset() + 1);

        // now there should be no first unstable offset
        assertEquals(Optional.empty(), log.firstUnstableOffset());
    }

    @Test
    public void testAbortedTransactionSpanningMultipleSegments() throws IOException {
        long pid = 137L;
        short epoch = 5;
        int seq = 0;

        MemoryRecords records = MemoryRecords.withTransactionalRecords(Compression.NONE, pid, epoch, seq,
            new SimpleRecord("a".getBytes()),
            new SimpleRecord("b".getBytes()),
            new SimpleRecord("c".getBytes()));

        LogConfig logConfig = new LogTestUtils.LogConfigBuilder().segmentBytes(records.sizeInBytes()).build();
        log = createLog(logDir, logConfig);

        LogAppendInfo firstAppendInfo = log.appendAsLeader(records, 0);
        assertEquals(Optional.of(firstAppendInfo.firstOffset()), log.firstUnstableOffset());

        // this write should spill to the second segment
        log.appendAsLeader(MemoryRecords.withTransactionalRecords(Compression.NONE, pid, epoch, 3,
            new SimpleRecord("d".getBytes()),
            new SimpleRecord("e".getBytes()),
            new SimpleRecord("f".getBytes())), 0);
        assertEquals(Optional.of(firstAppendInfo.firstOffset()), log.firstUnstableOffset());
        assertEquals(3L, log.logEndOffsetMetadata().segmentBaseOffset);

        // now abort the transaction
        LogAppendInfo abortAppendInfo = LogTestUtils.appendEndTxnMarkerAsLeader(log, pid, epoch, ControlRecordType.ABORT,
            mockTime.milliseconds(), 0, 0, TransactionVersion.TV_0.featureLevel());
        log.updateHighWatermark(abortAppendInfo.lastOffset() + 1);
        assertEquals(Optional.empty(), log.firstUnstableOffset());

        // now check that a fetch includes the aborted transaction
        FetchDataInfo fetchDataInfo = log.read(0L, 2048, FetchIsolation.TXN_COMMITTED, true);

        assertTrue(fetchDataInfo.abortedTransactions.isPresent());
        assertEquals(1, fetchDataInfo.abortedTransactions.get().size());
        assertEquals(new FetchResponseData.AbortedTransaction().setProducerId(pid).setFirstOffset(0), fetchDataInfo.abortedTransactions.get().get(0));
    }

    @Test
    public void testLoadPartitionDirWithNoSegmentsShouldNotThrow() throws IOException {
        String dirName = UnifiedLog.logDeleteDirName(new TopicPartition("foo", 3));
        File testLogDir = new File(tmpDir, dirName);
        testLogDir.mkdirs();
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder().build();
        UnifiedLog testLog = createLog(testLogDir, logConfig);
        assertEquals(1, testLog.numberOfSegments());
    }

    @Test
    public void testSegmentDeletionWithHighWatermarkInitialization() throws IOException {
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder().segmentBytes(512).segmentIndexBytes(1000).retentionMs(999).build();
        log = createLog(logDir, logConfig);

        long expiredTimestamp = mockTime.milliseconds() - 1000;
        for (int i = 0; i < 100; i++) {
            MemoryRecords records = LogTestUtils.singletonRecords(("test" + i).getBytes(), Compression.NONE, null, expiredTimestamp);
            log.appendAsLeader(records, 0);
        }

        long initialHighWatermark = log.updateHighWatermark(25L);
        assertEquals(25L, initialHighWatermark);

        int initialNumSegments = log.numberOfSegments();
        assertTrue(log.deleteOldSegments() > 0, "At least one segment should be deleted");
        assertTrue(log.numberOfSegments() < initialNumSegments);
        assertTrue(log.logStartOffset() <= initialHighWatermark);
    }

    @Test
    public void testCannotDeleteSegmentsAtOrAboveHighWatermark() throws IOException {
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder().segmentBytes(512).segmentIndexBytes(1000).retentionMs(999).build();
        log = createLog(logDir, logConfig);

        long expiredTimestamp = mockTime.milliseconds() - 1000;
        for (int i = 0; i < 100; i++) {
            MemoryRecords records = LogTestUtils.singletonRecords(("test" + i).getBytes(), Compression.NONE, null, expiredTimestamp);
            log.appendAsLeader(records, 0);
        }

        // ensure we have at least a few segments so the test case is not trivial
        assertTrue(log.numberOfSegments() > 5);
        assertEquals(0L, log.highWatermark());
        assertEquals(0L, log.logStartOffset());
        assertEquals(100L, log.logEndOffset());

        for (int hw = 0; hw <= 100; hw++) {
            log.updateHighWatermark(hw);
            assertEquals(hw, log.highWatermark());
            log.deleteOldSegments();
            assertTrue(log.logStartOffset() <= hw);

            // verify that all segments up to the high watermark have been deleted
            List<LogSegment> segments = log.logSegments();
            if (!segments.isEmpty()) {
                assertTrue(segments.get(0).baseOffset() <= hw);
                assertTrue(segments.get(0).baseOffset() >= log.logStartOffset());
            }
            for (int i = 1; i < segments.size(); i++) {
                assertTrue(segments.get(i).baseOffset() > hw);
                assertTrue(segments.get(i).baseOffset() >= log.logStartOffset());
            }
        }

        assertEquals(100L, log.logStartOffset());
        assertEquals(1, log.numberOfSegments());
        assertEquals(0, log.activeSegment().size());
    }

    @Test
    public void testCannotIncrementLogStartOffsetPastHighWatermark() throws IOException {
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder().segmentBytes(512).segmentIndexBytes(1000).build();
        log = createLog(logDir, logConfig);

        for (int i = 0; i < 100; i++) {
            MemoryRecords records = LogTestUtils.singletonRecords(("test" + i).getBytes(), null);
            log.appendAsLeader(records, 0);
        }

        log.updateHighWatermark(25L);
        assertThrows(OffsetOutOfRangeException.class,
            () -> log.maybeIncrementLogStartOffset(26L, LogStartOffsetIncrementReason.ClientRecordDeletion));
    }

    @Test
    public void testBackgroundDeletionWithIOException() throws IOException {
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder().segmentBytes(1024 * 1024).build();
        log = createLog(logDir, logConfig);
        assertEquals(1, log.numberOfSegments(), "The number of segments should be 1");

        // Delete the underlying directory to trigger a KafkaStorageException
        File dir = log.dir();
        Utils.delete(dir);
        Files.createFile(dir.toPath());

        assertThrows(KafkaStorageException.class, () -> log.delete());
        assertTrue(log.logDirFailureChannel().hasOfflineLogDir(tmpDir.toString()));
    }

    /**
     * test renaming a log's dir without reinitialization, which is the case during topic deletion
     */
    @Test
    public void testRenamingDirWithoutReinitialization() throws IOException {
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder().segmentBytes(1024 * 1024).build();
        log = createLog(logDir, logConfig);
        assertEquals(1, log.numberOfSegments(), "The number of segments should be 1");

        File newDir = TestUtils.randomPartitionLogDir(tmpDir);
        assertTrue(newDir.exists());

        log.renameDir(newDir.getName(), false);
        assertFalse(log.leaderEpochCache().nonEmpty());
        assertTrue(log.partitionMetadataFile().isEmpty());
        assertEquals(0, log.logEndOffset());

        // verify that the background deletion can succeed
        log.delete();
        assertEquals(0, log.numberOfSegments(), "The number of segments should be 0");
        assertFalse(newDir.exists());
    }

    private BiConsumer<Long, Integer> appendTransactionalToBuffer(ByteBuffer buffer, long producerId, short producerEpoch) {
        return appendTransactionalToBuffer(buffer, producerId, producerEpoch, 0);
    }

    private BiConsumer<Long, Integer> appendTransactionalToBuffer(ByteBuffer buffer, long producerId, short producerEpoch, int leaderEpoch) {
        AtomicInteger sequence = new AtomicInteger(0);
        return (offset, numRecords) -> {
            int baseSequence = sequence.get();
            MemoryRecordsBuilder builder = MemoryRecords.builder(buffer, RecordBatch.CURRENT_MAGIC_VALUE, Compression.NONE, TimestampType.CREATE_TIME,
                offset, mockTime.milliseconds(), producerId, producerEpoch, baseSequence, true, leaderEpoch);
            for (int seq = baseSequence; seq < baseSequence + numRecords; seq++) {
                builder.append(new SimpleRecord(String.valueOf(seq).getBytes()));
            }
            sequence.addAndGet(numRecords);
            builder.close();
        };
    }

    private void appendEndTxnMarkerToBuffer(ByteBuffer buffer, long producerId, short producerEpoch,
                                             long offset, ControlRecordType controlType) {
        appendEndTxnMarkerToBuffer(buffer, producerId, producerEpoch, offset, controlType, 0, 0);
    }

    private void appendEndTxnMarkerToBuffer(ByteBuffer buffer, long producerId, short producerEpoch,
                                             long offset, ControlRecordType controlType,
                                             int coordinatorEpoch) {
        appendEndTxnMarkerToBuffer(buffer, producerId, producerEpoch, offset, controlType, coordinatorEpoch, 0);
    }

    private void appendEndTxnMarkerToBuffer(ByteBuffer buffer, long producerId, short producerEpoch,
                                             long offset, ControlRecordType controlType,
                                             int coordinatorEpoch, int leaderEpoch) {
        EndTransactionMarker marker = new EndTransactionMarker(controlType, coordinatorEpoch);
        MemoryRecords.writeEndTransactionalMarker(buffer, offset, mockTime.milliseconds(), leaderEpoch, producerId, producerEpoch, marker);
    }

    private void appendNonTransactionalToBuffer(ByteBuffer buffer, long offset, int numRecords) {
        MemoryRecordsBuilder builder = MemoryRecords.builder(buffer, Compression.NONE, TimestampType.CREATE_TIME, offset);
        for (int seq = 0; seq < numRecords; seq++) {
            builder.append(new SimpleRecord(String.valueOf(seq).getBytes()));
        }
        builder.close();
    }

    @Test
    public void testMaybeUpdateHighWatermarkAsFollower() throws IOException {
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder().build();
        UnifiedLog log = createLog(logDir, logConfig);

        for (int i = 0; i < 100; i++) {
            MemoryRecords records = singletonRecords(("test" + i).getBytes());
            log.appendAsLeader(records, 0);
        }

        assertEquals(Optional.of(99L), log.maybeUpdateHighWatermark(99L));
        assertEquals(Optional.empty(), log.maybeUpdateHighWatermark(99L));

        assertEquals(Optional.of(100L), log.maybeUpdateHighWatermark(100L));
        assertEquals(Optional.empty(), log.maybeUpdateHighWatermark(100L));

        // bound by the log end offset
        assertEquals(Optional.empty(), log.maybeUpdateHighWatermark(101L));
    }

    @Test
    public void testEnableRemoteLogStorageOnCompactedTopics() throws IOException {
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder().build();
        UnifiedLog log = createLog(logDir, logConfig);
        assertFalse(log.remoteLogEnabled());

        log = createLog(logDir, logConfig, true);
        assertFalse(log.remoteLogEnabled());

        logConfig = new LogTestUtils.LogConfigBuilder().remoteLogStorageEnable(true).build();
        log = createLog(logDir, logConfig, true);
        assertTrue(log.remoteLogEnabled());

        logConfig = new LogTestUtils.LogConfigBuilder()
                .cleanupPolicy(TopicConfig.CLEANUP_POLICY_COMPACT)
                .remoteLogStorageEnable(true)
                .build();
        log = createLog(logDir, logConfig, true);
        assertFalse(log.remoteLogEnabled());

        logConfig = new LogTestUtils.LogConfigBuilder()
                .cleanupPolicy(TopicConfig.CLEANUP_POLICY_COMPACT + "," + TopicConfig.CLEANUP_POLICY_DELETE)
                .remoteLogStorageEnable(true)
                .build();
        log = createLog(logDir, logConfig, true);
        assertFalse(log.remoteLogEnabled());
    }

    @Test
    public void testRemoteLogStorageIsDisabledOnInternalAndRemoteLogMetadataTopic() throws IOException {
        List<TopicPartition> partitions = List.of(
                new TopicPartition(TopicBasedRemoteLogMetadataManagerConfig.REMOTE_LOG_METADATA_TOPIC_NAME, 0),
                new TopicPartition(Topic.GROUP_METADATA_TOPIC_NAME, 0),
                new TopicPartition(Topic.TRANSACTION_STATE_TOPIC_NAME, 0),
                new TopicPartition(Topic.SHARE_GROUP_STATE_TOPIC_NAME, 0),
                new TopicPartition(Topic.CLUSTER_METADATA_TOPIC_NAME, 0)
        );
        for (TopicPartition partition : partitions) {
            LogConfig logConfig = new LogTestUtils.LogConfigBuilder().remoteLogStorageEnable(true).build();
            File internalLogDir = new File(TestUtils.tempDirectory(), partition.toString());
            internalLogDir.mkdir();
            UnifiedLog log = createLog(internalLogDir, logConfig, true);
            assertFalse(log.remoteLogEnabled());
        }
    }

    @Test
    public void testNoOpWhenRemoteLogStorageIsDisabled() throws IOException {
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder().build();
        UnifiedLog log = createLog(logDir, logConfig);

        for (int i = 0; i < 100; i++) {
            MemoryRecords records = singletonRecords(("test" + i).getBytes());
            log.appendAsLeader(records, 0);
        }

        log.updateHighWatermark(90L);
        log.maybeIncrementLogStartOffset(20L, LogStartOffsetIncrementReason.SegmentDeletion);
        assertEquals(20, log.logStartOffset());
    }

    @Test
    public void testStartOffsetsRemoteLogStorageIsEnabled() throws IOException {
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder().remoteLogStorageEnable(true).build();
        UnifiedLog log = createLog(logDir, logConfig, true);

        for (int i = 0; i < 100; i++) {
            MemoryRecords records = singletonRecords(("test" + i).getBytes());
            log.appendAsLeader(records, 0);
        }

        log.updateHighWatermark(80L);
        long newLogStartOffset = 40L;
        log.maybeIncrementLogStartOffset(newLogStartOffset, LogStartOffsetIncrementReason.SegmentDeletion);
        assertEquals(newLogStartOffset, log.logStartOffset());
        assertEquals(log.logStartOffset(), log.localLogStartOffset());

        // Truncate the local log and verify that the offsets are updated to expected values
        long newLocalLogStartOffset = 60L;
        log.truncateFullyAndStartAt(newLocalLogStartOffset, Optional.of(newLogStartOffset));
        assertEquals(newLogStartOffset, log.logStartOffset());
        assertEquals(newLocalLogStartOffset, log.localLogStartOffset());
    }

    @Test
    public void testLogOffsetsListener() throws IOException {
        MockLogOffsetsListener listener = new MockLogOffsetsListener();
        listener.verify();

        LogConfig logConfig = new LogTestUtils.LogConfigBuilder().segmentBytes(ONE_MB).build();
        UnifiedLog log = createLog(logDir, logConfig, listener);

        listener.verify(0L);

        log.appendAsLeader(records(List.of(
                new SimpleRecord(mockTime.milliseconds(), "a".getBytes(), "value".getBytes()),
                new SimpleRecord(mockTime.milliseconds(), "b".getBytes(), "value".getBytes()),
                new SimpleRecord(mockTime.milliseconds(), "c".getBytes(), "value".getBytes())
        ), 0L, 0), 0);
        log.appendAsLeader(records(List.of(
                new SimpleRecord(mockTime.milliseconds(), "a".getBytes(), "value".getBytes()),
                new SimpleRecord(mockTime.milliseconds(), "b".getBytes(), "value".getBytes()),
                new SimpleRecord(mockTime.milliseconds(), "c".getBytes(), "value".getBytes())
        ), 0L, 0), 0);

        log.maybeIncrementHighWatermark(new LogOffsetMetadata(4));
        listener.verify(4L);

        log.truncateTo(3);
        listener.verify(3L);

        log.appendAsLeader(records(List.of(
                new SimpleRecord(mockTime.milliseconds(), "a".getBytes(), "value".getBytes()),
                new SimpleRecord(mockTime.milliseconds(), "b".getBytes(), "value".getBytes()),
                new SimpleRecord(mockTime.milliseconds(), "c".getBytes(), "value".getBytes())
        ), 0L, 0), 0);
        log.truncateFullyAndStartAt(4, Optional.empty());
        listener.verify(4L);
    }

    private static class MockLogOffsetsListener implements LogOffsetsListener {
        private long highWatermark = -1L;

        @Override
        public void onHighWatermarkUpdated(long offset) {
            highWatermark = offset;
        }

        /**
         * Verifies the callbacks that have been triggered since the last
         * verification. Values different from {@code -1} are the ones that have
         * been updated.
         */
        public void verify(long expectedHighWatermark) {
            assertEquals(expectedHighWatermark, highWatermark, "Unexpected high watermark");
            highWatermark = -1L;
        }

        public void verify() {
            verify(-1L);
        }
    }

    @Test
    public void testUpdateLogOffsetsListener() throws IOException {
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder().segmentBytes(ONE_MB).build();
        UnifiedLog log = createLog(logDir, logConfig);

        log.appendAsLeader(records(List.of(
                new SimpleRecord(mockTime.milliseconds(), "a".getBytes(), "value".getBytes()),
                new SimpleRecord(mockTime.milliseconds(), "b".getBytes(), "value".getBytes()),
                new SimpleRecord(mockTime.milliseconds(), "c".getBytes(), "value".getBytes())
        ), 0L, 0), 0);
        log.maybeIncrementHighWatermark(new LogOffsetMetadata(2));
        log.maybeIncrementLogStartOffset(1, LogStartOffsetIncrementReason.SegmentDeletion);

        MockLogOffsetsListener listener = new MockLogOffsetsListener();
        listener.verify();

        log.setLogOffsetsListener(listener);
        listener.verify(); // it is still empty because we don't call the listener when it is set.

        log.appendAsLeader(records(List.of(
                new SimpleRecord(mockTime.milliseconds(), "a".getBytes(), "value".getBytes()),
                new SimpleRecord(mockTime.milliseconds(), "b".getBytes(), "value".getBytes()),
                new SimpleRecord(mockTime.milliseconds(), "c".getBytes(), "value".getBytes())
        ), 0L, 0), 0);
        log.maybeIncrementHighWatermark(new LogOffsetMetadata(4));
        listener.verify(4L);
    }

    @ParameterizedTest
    @EnumSource(value = AppendOrigin.class, names = {"CLIENT", "COORDINATOR"})
    public void testTransactionIsOngoingAndVerificationGuardTV2(AppendOrigin appendOrigin) throws IOException {
        ProducerStateManagerConfig psmConfig = new ProducerStateManagerConfig(86400000, true);

        long producerId = 23L;
        short producerEpoch = 1;
        // For TV2, when there's no existing producer state, sequence must be 0 for both CLIENT and COORDINATOR
        int sequence = 0;
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder().segmentBytes(TEN_KB).build();
        UnifiedLog log = createLog(logDir, logConfig, psmConfig);
        assertFalse(log.hasOngoingTransaction(producerId, producerEpoch));
        assertEquals(VerificationGuard.SENTINEL, log.verificationGuard(producerId));
        assertFalse(log.verificationGuard(producerId).verify(VerificationGuard.SENTINEL));

        MemoryRecords idempotentRecords = MemoryRecords.withIdempotentRecords(
                Compression.NONE, producerId, producerEpoch, sequence,
                new SimpleRecord("1".getBytes()), new SimpleRecord("2".getBytes()));

        // Only clients have nonzero sequences
        if (appendOrigin == AppendOrigin.CLIENT)
            sequence += 2;

        MemoryRecords transactionalRecords = MemoryRecords.withTransactionalRecords(
                Compression.NONE, producerId, producerEpoch, sequence,
                new SimpleRecord("1".getBytes()), new SimpleRecord("2".getBytes()));

        VerificationGuard verificationGuard = log.maybeStartTransactionVerification(producerId, sequence, producerEpoch, true);
        assertNotEquals(VerificationGuard.SENTINEL, verificationGuard);

        log.appendAsLeader(idempotentRecords, 0, appendOrigin);
        assertFalse(log.hasOngoingTransaction(producerId, producerEpoch));

        // Since we wrote idempotent records, we keep VerificationGuard.
        assertEquals(verificationGuard, log.verificationGuard(producerId));

        // Now write the transactional records
        assertTrue(log.verificationGuard(producerId).verify(verificationGuard));
        log.appendAsLeader(transactionalRecords, 0, appendOrigin, RequestLocal.noCaching(),
                verificationGuard, TransactionVersion.TV_2.featureLevel());
        assertTrue(log.hasOngoingTransaction(producerId, producerEpoch));
        // VerificationGuard should be cleared now.
        assertEquals(VerificationGuard.SENTINEL, log.verificationGuard(producerId));

        // A subsequent maybeStartTransactionVerification will be empty since we are already verified.
        assertEquals(VerificationGuard.SENTINEL, log.maybeStartTransactionVerification(producerId, sequence, producerEpoch, true));

        // For TV2, the coordinator bumps the epoch before writing the marker (KIP-890)
        short bumpedEpoch = (short) (producerEpoch + 1);
        MemoryRecords endTransactionMarkerRecord = MemoryRecords.withEndTransactionMarker(
                producerId, bumpedEpoch, new EndTransactionMarker(ControlRecordType.COMMIT, 0));

        log.appendAsLeader(endTransactionMarkerRecord, 0, AppendOrigin.COORDINATOR,
                RequestLocal.noCaching(), VerificationGuard.SENTINEL, TransactionVersion.TV_2.featureLevel());
        assertFalse(log.hasOngoingTransaction(producerId, producerEpoch));
        assertEquals(VerificationGuard.SENTINEL, log.verificationGuard(producerId));

        if (appendOrigin == AppendOrigin.CLIENT)
            sequence += 1;

        // A new maybeStartTransactionVerification will not be empty, as we need to verify the next transaction.
        // For TV2, after the marker is written with bumped epoch, the producer state now has the bumped epoch
        VerificationGuard newVerificationGuard = log.maybeStartTransactionVerification(producerId, sequence, bumpedEpoch, true);
        assertNotEquals(VerificationGuard.SENTINEL, newVerificationGuard);
        assertNotEquals(verificationGuard, newVerificationGuard);
        assertFalse(verificationGuard.verify(newVerificationGuard));
    }

    @ParameterizedTest
    @EnumSource(value = AppendOrigin.class, names = {"CLIENT", "COORDINATOR"})
    public void testTransactionIsOngoingAndVerificationGuardTV1(AppendOrigin appendOrigin) throws IOException {
        ProducerStateManagerConfig psmConfig = new ProducerStateManagerConfig(86400000, false);

        long producerId = 23L;
        short producerEpoch = 1;
        int sequence = 0;
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder().segmentBytes(TEN_KB).build();
        UnifiedLog log = createLog(logDir, logConfig, psmConfig);
        assertFalse(log.hasOngoingTransaction(producerId, producerEpoch));
        assertEquals(VerificationGuard.SENTINEL, log.verificationGuard(producerId));
        assertFalse(log.verificationGuard(producerId).verify(VerificationGuard.SENTINEL));

        MemoryRecords idempotentRecords = MemoryRecords.withIdempotentRecords(
                Compression.NONE, producerId, producerEpoch, sequence,
                new SimpleRecord("1".getBytes()), new SimpleRecord("2".getBytes()));

        // Only clients have nonzero sequences
        if (appendOrigin == AppendOrigin.CLIENT)
            sequence += 2;

        MemoryRecords transactionalRecords = MemoryRecords.withTransactionalRecords(
                Compression.NONE, producerId, producerEpoch, sequence,
                new SimpleRecord("1".getBytes()), new SimpleRecord("2".getBytes()));

        // For TV1, create verification guard with supportsEpochBump=false
        VerificationGuard verificationGuard = log.maybeStartTransactionVerification(producerId, sequence, producerEpoch, false);
        assertNotEquals(VerificationGuard.SENTINEL, verificationGuard);

        log.appendAsLeader(idempotentRecords, 0, appendOrigin);
        assertFalse(log.hasOngoingTransaction(producerId, producerEpoch));

        // Since we wrote idempotent records, we keep VerificationGuard.
        assertEquals(verificationGuard, log.verificationGuard(producerId));

        // Now write the transactional records
        assertTrue(log.verificationGuard(producerId).verify(verificationGuard));
        log.appendAsLeader(transactionalRecords, 0, appendOrigin, RequestLocal.noCaching(),
                verificationGuard, TransactionVersion.TV_1.featureLevel());
        assertTrue(log.hasOngoingTransaction(producerId, producerEpoch));
        // VerificationGuard should be cleared now.
        assertEquals(VerificationGuard.SENTINEL, log.verificationGuard(producerId));

        // A subsequent maybeStartTransactionVerification will be empty since we are already verified.
        assertEquals(VerificationGuard.SENTINEL, log.maybeStartTransactionVerification(producerId, sequence, producerEpoch, false));

        MemoryRecords endTransactionMarkerRecord = MemoryRecords.withEndTransactionMarker(
                producerId, producerEpoch, new EndTransactionMarker(ControlRecordType.COMMIT, 0));

        log.appendAsLeader(endTransactionMarkerRecord, 0, AppendOrigin.COORDINATOR,
                RequestLocal.noCaching(), VerificationGuard.SENTINEL, TransactionVersion.TV_1.featureLevel());
        assertFalse(log.hasOngoingTransaction(producerId, producerEpoch));
        assertEquals(VerificationGuard.SENTINEL, log.verificationGuard(producerId));

        if (appendOrigin == AppendOrigin.CLIENT)
            sequence += 1;

        // A new maybeStartTransactionVerification will not be empty, as we need to verify the next transaction.
        VerificationGuard newVerificationGuard = log.maybeStartTransactionVerification(producerId, sequence, producerEpoch, false);
        assertNotEquals(VerificationGuard.SENTINEL, newVerificationGuard);
        assertNotEquals(verificationGuard, newVerificationGuard);
        assertFalse(verificationGuard.verify(newVerificationGuard));
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testEmptyTransactionStillClearsVerificationGuard(boolean supportsEpochBump) throws IOException {
        ProducerStateManagerConfig psmConfig = new ProducerStateManagerConfig(86400000, true);

        long producerId = 23L;
        short producerEpoch = 1;
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder().segmentBytes(TEN_KB).build();
        UnifiedLog log = createLog(logDir, logConfig, psmConfig);

        VerificationGuard verificationGuard = log.maybeStartTransactionVerification(producerId, 0, producerEpoch, supportsEpochBump);
        assertNotEquals(VerificationGuard.SENTINEL, verificationGuard);

        short endMarkerProducerEpoch = supportsEpochBump ? (short) (producerEpoch + 1) : producerEpoch;
        short transactionVersion = supportsEpochBump ? TransactionVersion.TV_2.featureLevel() : TransactionVersion.TV_1.featureLevel();
        MemoryRecords endTransactionMarkerRecord = MemoryRecords.withEndTransactionMarker(
                producerId, endMarkerProducerEpoch, new EndTransactionMarker(ControlRecordType.COMMIT, 0));

        log.appendAsLeader(endTransactionMarkerRecord, 0, AppendOrigin.COORDINATOR,
                RequestLocal.noCaching(), VerificationGuard.SENTINEL, transactionVersion);
        assertFalse(log.hasOngoingTransaction(producerId, producerEpoch));
        assertEquals(VerificationGuard.SENTINEL, log.verificationGuard(producerId));
    }

    @Test
    public void testNextTransactionVerificationGuardNotCleared() throws IOException {
        ProducerStateManagerConfig psmConfig = new ProducerStateManagerConfig(86400000, true);

        long producerId = 23L;
        short producerEpoch = 1;
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder().segmentBytes(TEN_KB).build();
        UnifiedLog log = createLog(logDir, logConfig, psmConfig);

        VerificationGuard verificationGuard = log.maybeStartTransactionVerification(producerId, 0, producerEpoch, true);
        assertNotEquals(VerificationGuard.SENTINEL, verificationGuard);

        // If the producer epoch is the same on the EndTxn marker, the verification must be for the next transaction, so we shouldn't clear it.
        MemoryRecords endTransactionMarkerRecord = MemoryRecords.withEndTransactionMarker(
                producerId, producerEpoch, new EndTransactionMarker(ControlRecordType.COMMIT, 0));

        log.appendAsLeader(endTransactionMarkerRecord, 0, AppendOrigin.COORDINATOR,
                RequestLocal.noCaching(), VerificationGuard.SENTINEL, TransactionVersion.TV_0.featureLevel());
        assertFalse(log.hasOngoingTransaction(producerId, producerEpoch));
        assertEquals(verificationGuard, log.verificationGuard(producerId));
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testDisabledVerificationClearsVerificationGuard(boolean supportsEpochBump) throws IOException {
        ProducerStateManagerConfig psmConfig = new ProducerStateManagerConfig(86400000, true);

        long producerId = 23L;
        short producerEpoch = 1;
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder().segmentBytes(TEN_KB).build();
        UnifiedLog log = createLog(logDir, logConfig, psmConfig);

        VerificationGuard verificationGuard = log.maybeStartTransactionVerification(producerId, 0, producerEpoch, supportsEpochBump);
        assertNotEquals(VerificationGuard.SENTINEL, verificationGuard);

        psmConfig.setTransactionVerificationEnabled(false);

        MemoryRecords transactionalRecords = MemoryRecords.withTransactionalRecords(
                Compression.NONE, producerId, producerEpoch, 0,
                new SimpleRecord("1".getBytes()), new SimpleRecord("2".getBytes()));
        log.appendAsLeader(transactionalRecords, 0);

        assertTrue(log.hasOngoingTransaction(producerId, producerEpoch));
        assertEquals(VerificationGuard.SENTINEL, log.verificationGuard(producerId));
    }

    @Test
    public void testEnablingVerificationWhenRequestIsAtLogLayer() throws IOException {
        ProducerStateManagerConfig psmConfig = new ProducerStateManagerConfig(86400000, false);

        long producerId = 23L;
        short producerEpoch = 1;
        int sequence = 0;
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder().segmentBytes(TEN_KB).build();
        UnifiedLog log = createLog(logDir, logConfig, psmConfig);

        psmConfig.setTransactionVerificationEnabled(true);

        MemoryRecords transactionalRecords = MemoryRecords.withTransactionalRecords(
                Compression.NONE, producerId, producerEpoch, sequence,
                new SimpleRecord("1".getBytes()), new SimpleRecord("2".getBytes()));
        assertThrows(InvalidTxnStateException.class, () -> log.appendAsLeader(transactionalRecords, 0));
        assertFalse(log.hasOngoingTransaction(producerId, producerEpoch));
        assertEquals(VerificationGuard.SENTINEL, log.verificationGuard(producerId));

        VerificationGuard verificationGuard = log.maybeStartTransactionVerification(producerId, sequence, producerEpoch, true);
        assertNotEquals(VerificationGuard.SENTINEL, verificationGuard);

        log.appendAsLeader(transactionalRecords, 0, AppendOrigin.CLIENT, RequestLocal.noCaching(),
                verificationGuard, TransactionVersion.TV_2.featureLevel());
        assertTrue(log.hasOngoingTransaction(producerId, producerEpoch));
        assertEquals(VerificationGuard.SENTINEL, log.verificationGuard(producerId));
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testNonZeroSequenceOnFirstAppendNonZeroEpoch(boolean transactionVerificationEnabled) throws IOException {
        ProducerStateManagerConfig psmConfig = new ProducerStateManagerConfig(86400000, transactionVerificationEnabled);

        long producerId = 23L;
        short producerEpoch = 1;
        int sequence = 3;
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder().segmentBytes(TEN_KB).build();
        UnifiedLog log = createLog(logDir, logConfig, psmConfig);
        assertFalse(log.hasOngoingTransaction(producerId, producerEpoch));
        assertEquals(VerificationGuard.SENTINEL, log.verificationGuard(producerId));

        // Seed the log so that it is non-empty. Producer state can only have been lost on a partition which
        // has had records at some point, and a non-zero first sequence is rejected on an empty log (KAFKA-15591).
        log.appendAsLeader(singletonRecords("seed".getBytes()), 0);

        MemoryRecords transactionalRecords = MemoryRecords.withTransactionalRecords(
                Compression.NONE, producerId, producerEpoch, sequence,
                new SimpleRecord("1".getBytes()), new SimpleRecord("2".getBytes()));

        VerificationGuard verificationGuard = log.maybeStartTransactionVerification(producerId, sequence,
                producerEpoch, transactionVerificationEnabled);
        if (transactionVerificationEnabled) {
            // TV2 behavior: Create verification state that supports epoch bumps
            // Should reject non-zero sequences when there's no existing producer state
            assertThrows(OutOfOrderSequenceException.class, () ->
                    log.appendAsLeader(transactionalRecords, 0, AppendOrigin.CLIENT, RequestLocal.noCaching(),
                            verificationGuard, TransactionVersion.TV_0.featureLevel()));
        } else {
            // TV1 behavior: Create verification state with supportsEpochBump=false
            // Should allow non-zero sequences with non-zero epoch
            log.appendAsLeader(transactionalRecords, 0, AppendOrigin.CLIENT, RequestLocal.noCaching(),
                    verificationGuard, TransactionVersion.TV_0.featureLevel());
            assertTrue(log.hasOngoingTransaction(producerId, producerEpoch));
        }
    }

    @Test
    public void testRecoveryPointNotIncrementedOnProducerStateSnapshotFlushFailure() throws IOException {
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder().build();
        UnifiedLog log = spy(createLog(logDir, logConfig));

        doThrow(new KafkaStorageException("Injected exception")).when(log).flushProducerStateSnapshot(any(Path.class));

        log.appendAsLeader(singletonRecords("a".getBytes()), 0);
        assertThrows(KafkaStorageException.class, () -> log.roll(Optional.of(1L)));

        // check that the recovery point isn't incremented
        assertEquals(0L, log.recoveryPoint());
    }

    @Test
    public void testDeletableSegmentsFilter() throws IOException {
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder().segmentBytes(ONE_MB).build();
        UnifiedLog log = createLog(logDir, logConfig);
        for (int i = 0; i <= 8; i++) {
            MemoryRecords records = records(List.of(new SimpleRecord(mockTime.milliseconds(), "a".getBytes())));
            log.appendAsLeader(records, 0);
            log.roll();
        }
        log.maybeIncrementHighWatermark(log.logEndOffsetMetadata());
        assertEquals(10, log.logSegments().size());

        List<LogSegment> deletable = log.deletableSegments(
                (segment, next) -> segment.baseOffset() <= 5);
        List<LogSegment> expected = log.nonActiveLogSegmentsFrom(0L).stream()
                .filter(segment -> segment.baseOffset() <= 5)
                        .toList();
        assertEquals(6, expected.size());
        assertEquals(expected, deletable);

        List<LogSegment> deletable1 = log.deletableSegments((segment, next) -> true);
        List<LogSegment> expected1 = new ArrayList<>(log.nonActiveLogSegmentsFrom(0L));
        assertEquals(9, expected1.size());
        assertEquals(expected1, deletable1);

        MemoryRecords records = records(List.of(new SimpleRecord(mockTime.milliseconds(), "a".getBytes())));
        log.appendAsLeader(records, 0);
        log.maybeIncrementHighWatermark(log.logEndOffsetMetadata());
        List<LogSegment> deletable2 = log.deletableSegments((segment, next) -> true);
        List<LogSegment> expected2 = new ArrayList<>(log.logSegments());
        assertEquals(10, expected2.size());
        assertEquals(expected2, deletable2);
    }

    @Test
    public void testDeletableSegmentsIteration() throws IOException {
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder().segmentBytes(ONE_MB).build();
        UnifiedLog log = createLog(logDir, logConfig);
        for (int i = 0; i <= 8; i++) {
            MemoryRecords records = records(List.of(new SimpleRecord(mockTime.milliseconds(), "a".getBytes())));
            log.appendAsLeader(records, 0);
            log.roll();
        }
        log.maybeIncrementHighWatermark(log.logEndOffsetMetadata());
        assertEquals(10, log.logSegments().size());

        AtomicInteger offset = new AtomicInteger(0);
        List<LogSegment> deletableSegments = log.deletableSegments((segment, nextSegmentOpt) -> {
            assertEquals(offset.get(), segment.baseOffset());
            LogSegments logSegments = new LogSegments(log.topicPartition());
            log.logSegments().forEach(logSegments::add);
            Optional<LogSegment> floorSegmentOpt = logSegments.floorSegment(offset.get());
            assertTrue(floorSegmentOpt.isPresent());
            assertEquals(floorSegmentOpt.get(), segment);
            if (offset.get() == log.logEndOffset()) {
                assertFalse(nextSegmentOpt.isPresent());
            } else {
                assertTrue(nextSegmentOpt.isPresent());
                Optional<LogSegment> higherSegmentOpt = logSegments.higherSegment(segment.baseOffset());
                assertTrue(higherSegmentOpt.isPresent());
                assertEquals(segment.baseOffset() + 1, higherSegmentOpt.get().baseOffset());
                assertEquals(higherSegmentOpt.get(), nextSegmentOpt.get());
            }
            offset.addAndGet(1);
            return true;
        });
        assertEquals(10L, log.logSegments().size());
        assertEquals(new ArrayList<>(log.nonActiveLogSegmentsFrom(0L)), deletableSegments);
    }

    @Test
    public void testActiveSegmentDeletionDueToRetentionTimeBreachWithRemoteStorage() throws IOException {
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder()
                .indexIntervalBytes(1)
                .segmentIndexBytes(12)
                .retentionMs(3)
                .localRetentionMs(1)
                .fileDeleteDelayMs(0)
                .remoteLogStorageEnable(true)
                .build();
        UnifiedLog log = createLog(logDir, logConfig, true);

        // Append 1 message to the active segment
        log.appendAsLeader(records(List.of(new SimpleRecord(mockTime.milliseconds(), "a".getBytes()))), 0);
        // Update the highWatermark so that these segments will be eligible for deletion.
        log.updateHighWatermark(log.logEndOffset());
        assertEquals(1, log.logSegments().size());
        assertEquals(0, log.activeSegment().baseOffset());

        mockTime.sleep(2);
        // It should have rolled the active segment as they are eligible for deletion
        assertEquals(0, log.deleteOldSegments());
        assertEquals(2, log.logSegments().size());
        AtomicInteger idx = new AtomicInteger(0);
        log.logSegments().forEach(segment -> assertEquals(idx.getAndAdd(1), segment.baseOffset()));

        // Once rolled, the segment should be uploaded to remote storage and eligible for deletion
        log.updateHighestOffsetInRemoteStorage(1);
        assertTrue(log.deleteOldSegments() > 0, "At least one segment should be deleted");
        assertEquals(1, log.logSegments().size());
        assertEquals(1, log.logSegments().iterator().next().baseOffset());
        assertEquals(1, log.localLogStartOffset());
        assertEquals(1, log.logEndOffset());
        assertEquals(0, log.logStartOffset());
    }

    @Test
    public void testSegmentDeletionEnabledBeforeUploadToRemoteTierWhenLogStartOffsetMovedAhead() throws IOException {
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder()
                .retentionBytes(1)
                .fileDeleteDelayMs(0)
                .remoteLogStorageEnable(true)
                .build();
        UnifiedLog log = createLog(logDir, logConfig, true);
        long pid = 1L;
        short epoch = 0;

        assertTrue(log.isEmpty());
        log.appendAsLeader(LogTestUtils.records(List.of(new SimpleRecord("a".getBytes())), pid, epoch, 0, 0L), 0);
        log.appendAsLeader(LogTestUtils.records(List.of(new SimpleRecord("b".getBytes())), pid, epoch, 1, 0L), 0);
        log.appendAsLeader(LogTestUtils.records(List.of(new SimpleRecord("c".getBytes())), pid, epoch, 2, 0L), 0);
        log.appendAsLeader(LogTestUtils.records(List.of(new SimpleRecord("d".getBytes())), pid, epoch, 3, 0L), 1);
        log.roll();
        log.appendAsLeader(LogTestUtils.records(List.of(new SimpleRecord("e".getBytes())), pid, epoch, 4, 0L), 2);
        log.updateHighWatermark(log.logEndOffset());
        assertEquals(2, log.logSegments().size());

        // No segments are uploaded to remote storage, none of the local log segments should be eligible for deletion
        log.updateHighestOffsetInRemoteStorage(-1L);
        assertEquals(0, log.deleteOldSegments());
        mockTime.sleep(1);
        assertEquals(2, log.logSegments().size());
        assertFalse(log.isEmpty());

        // Update the log-start-offset from 0 to 3, then the base segment should not be eligible for deletion
        log.updateLogStartOffsetFromRemoteTier(3L);
        assertEquals(0, log.deleteOldSegments());
        mockTime.sleep(1);
        assertEquals(2, log.logSegments().size());
        assertFalse(log.isEmpty());

        // Update the log-start-offset from 3 to 4, then the base segment should be eligible for deletion now even
        // if it is not uploaded to remote storage
        log.updateLogStartOffsetFromRemoteTier(4L);
        assertTrue(log.deleteOldSegments() > 0, "At least one segment should be deleted");
        mockTime.sleep(1);
        assertEquals(1, log.logSegments().size());
        assertFalse(log.isEmpty());

        log.updateLogStartOffsetFromRemoteTier(5L);
        assertEquals(0, log.deleteOldSegments());
        mockTime.sleep(1);
        assertEquals(1, log.logSegments().size());
        assertTrue(log.isEmpty());
    }

    @Test
    public void testRetentionOnLocalLogDeletionWhenRemoteLogCopyEnabledAndDefaultLocalRetentionBytes() throws IOException {
        MemoryRecords createRecords = records(List.of(new SimpleRecord(mockTime.milliseconds(), "a".getBytes())));
        int segmentBytes = createRecords.sizeInBytes();
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder()
                .segmentBytes(segmentBytes)
                .retentionBytes(1)
                .fileDeleteDelayMs(0)
                .remoteLogStorageEnable(true)
                .build();
        UnifiedLog log = createLog(logDir, logConfig, true);

        // Given 6 segments of 1 message each
        for (int i = 0; i < 6; i++) {
            log.appendAsLeader(records(List.of(new SimpleRecord(mockTime.milliseconds(), "a".getBytes()))), 0);
        }
        assertEquals(6, log.logSegments().size());

        log.updateHighWatermark(log.logEndOffset());
        // simulate calls to upload 2 segments to remote storage
        log.updateHighestOffsetInRemoteStorage(1);
        assertTrue(log.deleteOldSegments() > 0, "At least one segment should be deleted");
        assertEquals(4, log.logSegments().size());
        assertEquals(0, log.logStartOffset());
        assertEquals(2, log.localLogStartOffset());
    }

    @Test
    public void testRetentionOnLocalLogDeletionWhenRemoteLogCopyEnabledAndDefaultLocalRetentionMs() throws IOException {
        MemoryRecords createRecords = records(List.of(new SimpleRecord(mockTime.milliseconds(), "a".getBytes())));
        int segmentBytes = createRecords.sizeInBytes();
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder()
                .segmentBytes(segmentBytes)
                .retentionMs(1000)
                .fileDeleteDelayMs(0)
                .remoteLogStorageEnable(true)
                .build();
        UnifiedLog log = createLog(logDir, logConfig, true);

        // Given 6 segments of 1 message each
        for (int i = 0; i < 6; i++) {
            log.appendAsLeader(records(List.of(new SimpleRecord(mockTime.milliseconds(), "a".getBytes()))), 0);
        }
        assertEquals(6, log.logSegments().size());

        log.updateHighWatermark(log.logEndOffset());
        // simulate calls to upload 2 segments to remote storage
        log.updateHighestOffsetInRemoteStorage(1);

        mockTime.sleep(1001);
        assertTrue(log.deleteOldSegments() > 0, "At least one segment should be deleted");
        assertEquals(4, log.logSegments().size());
        assertEquals(0, log.logStartOffset());
        assertEquals(2, log.localLogStartOffset());
    }

    @Test
    public void testRetentionOnLocalLogDeletionWhenRemoteLogCopyDisabled() throws IOException {
        MemoryRecords createRecords = records(List.of(new SimpleRecord(mockTime.milliseconds(), "a".getBytes())));
        int segmentBytes = createRecords.sizeInBytes();
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder()
                .segmentBytes(segmentBytes)
                .localRetentionBytes(1)
                .retentionBytes((long) segmentBytes * 5)
                .fileDeleteDelayMs(0)
                .remoteLogStorageEnable(true)
                .build();
        UnifiedLog log = createLog(logDir, logConfig, true);

        // Given 6 segments of 1 message each
        for (int i = 0; i < 6; i++) {
            log.appendAsLeader(records(List.of(new SimpleRecord(mockTime.milliseconds(), "a".getBytes()))), 0);
        }
        assertEquals(6, log.logSegments().size());

        log.updateHighWatermark(log.logEndOffset());

        // Should not delete local log because highest remote storage offset is -1 (default value)
        assertEquals(0, log.deleteOldSegments());
        assertEquals(6, log.logSegments().size());
        assertEquals(0, log.logStartOffset());
        assertEquals(0, log.localLogStartOffset());

        // simulate calls to upload 2 segments to remote storage
        log.updateHighestOffsetInRemoteStorage(1);

        assertTrue(log.deleteOldSegments() > 0, "At least one segment should be deleted");
        assertEquals(4, log.logSegments().size());
        assertEquals(0, log.logStartOffset());
        assertEquals(2, log.localLogStartOffset());

        // add remoteCopyDisabled = true
        LogConfig copyDisabledLogConfig = new LogTestUtils.LogConfigBuilder()
                .segmentBytes(segmentBytes)
                .localRetentionBytes(1)
                .retentionBytes((long) segmentBytes * 5)
                .fileDeleteDelayMs(0)
                .remoteLogStorageEnable(true)
                .remoteLogCopyDisable(true)
                .build();
        log.updateConfig(copyDisabledLogConfig);

        // No local logs will be deleted even though local retention bytes is 1 because we'll adopt retention.ms/bytes
        // when remote.log.copy.disable = true
        assertEquals(0, log.deleteOldSegments());
        assertEquals(4, log.logSegments().size());
        assertEquals(0, log.logStartOffset());
        assertEquals(2, log.localLogStartOffset());

        // simulate the remote logs are all deleted due to retention policy
        log.updateLogStartOffsetFromRemoteTier(2);
        assertEquals(4, log.logSegments().size());
        assertEquals(2, log.logStartOffset());
        assertEquals(2, log.localLogStartOffset());

        // produce 3 more segments
        for (int i = 0; i < 3; i++) {
            log.appendAsLeader(records(List.of(new SimpleRecord(mockTime.milliseconds(), "a".getBytes()))), 0);
        }
        assertEquals(7, log.logSegments().size());
        log.updateHighWatermark(log.logEndOffset());

        // try to delete local logs again, 2 segments will be deleted this time because we'll adopt retention.ms/bytes (retention.bytes = 5)
        // when remote.log.copy.disable = true
        assertTrue(log.deleteOldSegments() > 0, "At least one segment should be deleted");
        assertEquals(5, log.logSegments().size());
        assertEquals(4, log.logStartOffset());
        assertEquals(4, log.localLogStartOffset());

        // add localRetentionMs = 1, retentionMs = 1000
        LogConfig retentionMsConfig = new LogTestUtils.LogConfigBuilder()
                .segmentBytes(segmentBytes)
                .localRetentionMs(1)
                .retentionMs(1000)
                .fileDeleteDelayMs(0)
                .remoteLogStorageEnable(true)
                .remoteLogCopyDisable(true)
                .build();
        log.updateConfig(retentionMsConfig);

        // Should not delete any logs because no local logs expired using retention.ms = 1000
        mockTime.sleep(10);
        assertEquals(0, log.deleteOldSegments());
        assertEquals(5, log.logSegments().size());
        assertEquals(4, log.logStartOffset());
        assertEquals(4, log.localLogStartOffset());

        // Should delete all logs because all of them are expired based on retentionMs = 1000
        mockTime.sleep(1000);
        assertTrue(log.deleteOldSegments() > 0, "At least one segment should be deleted");
        assertEquals(1, log.logSegments().size());
        assertEquals(9, log.logStartOffset());
        assertEquals(9, log.localLogStartOffset());
    }

    @Test
    public void testIncrementLocalLogStartOffsetAfterLocalLogDeletion() throws IOException {
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder()
                .localRetentionBytes(1)
                .fileDeleteDelayMs(0)
                .remoteLogStorageEnable(true)
                .build();
        UnifiedLog log = createLog(logDir, logConfig, true);

        long offset;
        for (int i = 0; i < 50; i++) {
            MemoryRecords records = singletonRecords("test".getBytes());
            LogAppendInfo info = log.appendAsLeader(records, 0);
            offset = info.lastOffset();
            if (offset != 0 && offset % 10 == 0)
                log.roll();
        }
        assertEquals(5, log.logSegments().size());
        log.updateHighWatermark(log.logEndOffset());
        // simulate calls to upload 3 segments to remote storage
        log.updateHighestOffsetInRemoteStorage(30);

        assertTrue(log.deleteOldSegments() > 0, "At least one segment should be deleted");
        assertEquals(2, log.logSegments().size());
        assertEquals(0, log.logStartOffset());
        assertEquals(31, log.localLogStartOffset());
    }

    @Test
    public void testConvertToOffsetMetadataDoesNotThrowOffsetOutOfRangeError() throws IOException {
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder()
                .localRetentionBytes(1)
                .fileDeleteDelayMs(0)
                .remoteLogStorageEnable(true)
                .build();
        UnifiedLog log = createLog(logDir, logConfig, true);

        long offset;
        for (int i = 0; i < 50; i++) {
            MemoryRecords records = singletonRecords("test".getBytes());
            LogAppendInfo info = log.appendAsLeader(records, 0);
            offset = info.lastOffset();
            if (offset != 0 && offset % 10 == 0)
                log.roll();
        }
        assertEquals(5, log.logSegments().size());
        log.updateHighWatermark(log.logEndOffset());
        // simulate calls to upload 3 segments to remote storage
        log.updateHighestOffsetInRemoteStorage(30);

        assertTrue(log.deleteOldSegments() > 0, "At least one segment should be deleted");
        assertEquals(2, log.logSegments().size());
        assertEquals(0, log.logStartOffset());
        assertEquals(31, log.localLogStartOffset());

        log.updateLogStartOffsetFromRemoteTier(15);
        assertEquals(15, log.logStartOffset());

        // case-1: offset is higher than the local-log-start-offset.
        // log-start-offset < local-log-start-offset < offset-to-be-converted < log-end-offset
        assertEquals(new LogOffsetMetadata(35, 31, 288), log.maybeConvertToOffsetMetadata(35));
        // case-2: offset is less than the local-log-start-offset
        // log-start-offset < offset-to-be-converted < local-log-start-offset < log-end-offset
        assertEquals(new LogOffsetMetadata(29, -1L, -1), log.maybeConvertToOffsetMetadata(29));
        // case-3: offset is higher than the log-end-offset
        // log-start-offset < local-log-start-offset < log-end-offset < offset-to-be-converted
        assertEquals(new LogOffsetMetadata(log.logEndOffset() + 1, -1L, -1), log.maybeConvertToOffsetMetadata(log.logEndOffset() + 1));
        // case-4: offset is less than the log-start-offset
        // offset-to-be-converted < log-start-offset < local-log-start-offset < log-end-offset
        assertEquals(new LogOffsetMetadata(14, -1L, -1), log.maybeConvertToOffsetMetadata(14));
    }

    @Test
    public void testGetFirstBatchTimestampForSegments() throws IOException {
        UnifiedLog log = createLog(logDir, new LogTestUtils.LogConfigBuilder().build());

        List<LogSegment> segments = new ArrayList<>();
        LogSegment seg1 = LogTestUtils.createSegment(1, logDir, 10, mockTime);
        LogSegment seg2 = LogTestUtils.createSegment(2, logDir, 10, mockTime);
        segments.add(seg1);
        segments.add(seg2);

        List<Long> timestamps = new ArrayList<>(log.getFirstBatchTimestampForSegments(segments));
        assertEquals(List.of(Long.MAX_VALUE, Long.MAX_VALUE), timestamps);

        seg1.append(1, MemoryRecords.withRecords(1, Compression.NONE, new SimpleRecord(1000L, "one".getBytes())));
        seg2.append(2, MemoryRecords.withRecords(2, Compression.NONE, new SimpleRecord(2000L, "two".getBytes())));

        timestamps = new ArrayList<>(log.getFirstBatchTimestampForSegments(segments));
        assertEquals(List.of(1000L, 2000L), timestamps);

        seg1.close();
        seg2.close();
    }

    @Test
    public void testFetchOffsetByTimestampShouldReadOnlyLocalLogWhenLogIsEmpty() throws IOException {
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder().remoteLogStorageEnable(true).build();
        UnifiedLog log = createLog(logDir, logConfig, true);
        OffsetResultHolder result = log.fetchOffsetByTimestamp(mockTime.milliseconds(), Optional.empty());
        assertEquals(new OffsetResultHolder(Optional.empty(), Optional.empty()), result);
    }

    @Test
    public void testStaleProducerEpochReturnsRecoverableErrorForTV1Clients() throws IOException {
        // Producer epoch gets incremented (coordinator fail over, completed transaction, etc.)
        // and client has stale cached epoch. Fix prevents fatal InvalidTxnStateException.

        ProducerStateManagerConfig psmConfig = new ProducerStateManagerConfig(86400000, true);
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder().segmentBytes(TEN_KB).build();
        UnifiedLog log = createLog(logDir, logConfig, psmConfig);

        long producerId = 123L;
        short oldEpoch = 5;
        short newEpoch = 6;

        // Step 1: Simulate a scenario where producer epoch was incremented to fence the producer
        MemoryRecords previousRecords = MemoryRecords.withTransactionalRecords(
                Compression.NONE, producerId, newEpoch, 0,
                new SimpleRecord("previous-key".getBytes(), "previous-value".getBytes()));
        VerificationGuard previousGuard = log.maybeStartTransactionVerification(producerId, 0, newEpoch, false); // TV1 = supportsEpochBump = false
        log.appendAsLeader(previousRecords, 0, AppendOrigin.CLIENT, RequestLocal.noCaching(), previousGuard,
                TransactionVersion.TV_1.featureLevel());

        // Complete the transaction normally (commits do update producer state with current epoch)
        MemoryRecords commitMarker = MemoryRecords.withEndTransactionMarker(
                producerId, newEpoch, new EndTransactionMarker(ControlRecordType.COMMIT, 0));
        log.appendAsLeader(commitMarker, 0, AppendOrigin.COORDINATOR, RequestLocal.noCaching(), VerificationGuard.SENTINEL,
                TransactionVersion.TV_1.featureLevel());

        // Step 2: TV1 client tries to write with stale cached epoch (before learning about epoch increment)
        MemoryRecords staleEpochRecords = MemoryRecords.withTransactionalRecords(
                Compression.NONE, producerId, oldEpoch, 0,
                new SimpleRecord("stale-epoch-key".getBytes(), "stale-epoch-value".getBytes()));

        // Step 3: Verify our fix - should get InvalidProducerEpochException (recoverable), not InvalidTxnStateException (fatal)
        InvalidProducerEpochException exception = assertThrows(InvalidProducerEpochException.class, () -> {
            VerificationGuard staleGuard = log.maybeStartTransactionVerification(producerId, 0, oldEpoch, false);
            log.appendAsLeader(staleEpochRecords, 0, AppendOrigin.CLIENT, RequestLocal.noCaching(), staleGuard,
                    TransactionVersion.TV_1.featureLevel());
        });

        // Verify the error message indicates epoch mismatch
        assertTrue(exception.getMessage().contains("smaller than the last seen epoch"));
        assertTrue(exception.getMessage().contains(String.valueOf(oldEpoch)));
        assertTrue(exception.getMessage().contains(String.valueOf(newEpoch)));
    }

    @Test
    public void testStaleProducerEpochReturnsRecoverableErrorForTV2Clients() throws IOException {
        // Check producer epoch FIRST - if stale, return recoverable error before verification checks.

        ProducerStateManagerConfig psmConfig = new ProducerStateManagerConfig(86400000, true);
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder().segmentBytes(TEN_KB).build();
        UnifiedLog log = createLog(logDir, logConfig, psmConfig);

        long producerId = 456L;
        short originalEpoch = 3;
        short bumpedEpoch = 4;

        // Step 1: Start transaction with epoch 3 (before timeout)
        MemoryRecords initialRecords = MemoryRecords.withTransactionalRecords(
                Compression.NONE, producerId, originalEpoch, 0,
                new SimpleRecord("ks-initial-key".getBytes(), "ks-initial-value".getBytes()));
        VerificationGuard initialGuard = log.maybeStartTransactionVerification(producerId, 0, originalEpoch, true); // TV2 = supportsEpochBump = true
        log.appendAsLeader(initialRecords, 0, AppendOrigin.CLIENT, RequestLocal.noCaching(), initialGuard,
                TransactionVersion.TV_2.featureLevel());

        // Step 2: Coordinator times out and aborts transaction
        // TV2 (KIP-890): Coordinator bumps epoch from 3 -> 4 and sends abort marker with epoch 4
        MemoryRecords abortMarker = MemoryRecords.withEndTransactionMarker(
                producerId, bumpedEpoch, new EndTransactionMarker(ControlRecordType.ABORT, 0));
        log.appendAsLeader(abortMarker, 0, AppendOrigin.COORDINATOR, RequestLocal.noCaching(), VerificationGuard.SENTINEL,
                TransactionVersion.TV_2.featureLevel());

        // Step 3: TV2 transactional producer tries to append with stale epoch (timeout recovery scenario)
        MemoryRecords staleEpochRecords = MemoryRecords.withTransactionalRecords(
                Compression.NONE, producerId, originalEpoch, 0,
                new SimpleRecord("ks-resume-key".getBytes(), "ks-resume-value".getBytes()));

        // Step 4: Verify our fix works for TV2 - should get InvalidProducerEpochException (recoverable), not InvalidTxnStateException (fatal)
        InvalidProducerEpochException exception = assertThrows(InvalidProducerEpochException.class, () -> {
            VerificationGuard staleGuard = log.maybeStartTransactionVerification(producerId, 0, originalEpoch, true); // TV2 = supportsEpochBump = true
            log.appendAsLeader(staleEpochRecords, 0, AppendOrigin.CLIENT, RequestLocal.noCaching(), staleGuard,
                    TransactionVersion.TV_2.featureLevel());
        });

        // Verify the error message indicates epoch mismatch (3 < 4)
        assertTrue(exception.getMessage().contains("smaller than the last seen epoch"));
        assertTrue(exception.getMessage().contains(String.valueOf(originalEpoch)));
        assertTrue(exception.getMessage().contains(String.valueOf(bumpedEpoch)));
    }

    @Test
    public void testFetchOffsetByTimestampRejectsCompressedRecordExceedingMaxDecompressedMessageBytes() throws IOException {
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder()
                .maxDecompressedMessageBytes(100)
                .build();
        log = createLog(logDir, logConfig);
        long firstTimestamp = mockTime.milliseconds();
        long secondTimestamp = firstTimestamp + 1;
        Compression gzip = Compression.gzip().build();
        // appendAsFollower bypasses produce validation, so the oversized record becomes durable
        log.appendAsFollower(MemoryRecords.withRecords(0L, gzip, 0,
                new SimpleRecord(firstTimestamp, "key".getBytes(), new byte[10])), 0);
        log.appendAsFollower(MemoryRecords.withRecords(1L, gzip, 0,
                new SimpleRecord(secondTimestamp, "key".getBytes(), new byte[1000])), 0);

        // A lookup that only decompresses the small record succeeds
        assertEquals(new OffsetResultHolder(new FileRecords.TimestampAndOffset(firstTimestamp, 0L, Optional.of(0))),
                log.fetchOffsetByTimestamp(firstTimestamp, Optional.empty()));
        // A lookup that has to decompress the oversized record is rejected before its body is allocated
        InvalidRecordException e = assertThrows(InvalidRecordException.class,
                () -> log.fetchOffsetByTimestamp(secondTimestamp, Optional.empty()));
        assertTrue(e.getMessage().contains("exceeds the configured maximum record size of 100"), e.getMessage());
    }

    @Test
    public void testFetchOffsetByMaxTimestampRejectsCompressedRecordExceedingMaxDecompressedMessageBytes() throws IOException {
        LogConfig logConfig = new LogTestUtils.LogConfigBuilder()
                .maxDecompressedMessageBytes(100)
                .build();
        log = createLog(logDir, logConfig);
        long firstTimestamp = mockTime.milliseconds();
        Compression gzip = Compression.gzip().build();
        // appendAsFollower bypasses produce validation, so the oversized records become durable
        log.appendAsFollower(MemoryRecords.withRecords(0L, gzip, 0,
                new SimpleRecord(firstTimestamp, "key".getBytes(), new byte[1000])), 0);
        log.appendAsFollower(MemoryRecords.withRecords(1L, gzip, 0,
                new SimpleRecord(firstTimestamp + 1, "key".getBytes(), new byte[10])), 0);
        // Resolving MAX_TIMESTAMP only decompresses the batch holding the max timestamp, here the small one
        assertEquals(new OffsetResultHolder(new FileRecords.TimestampAndOffset(firstTimestamp + 1, 1L, Optional.of(0))),
                log.fetchOffsetByTimestamp(ListOffsetsRequest.MAX_TIMESTAMP, Optional.empty()));
        // Once the oversized batch holds the max timestamp, the lookup is rejected before its body is allocated
        log.appendAsFollower(MemoryRecords.withRecords(2L, gzip, 0,
                new SimpleRecord(firstTimestamp + 2, "key".getBytes(), new byte[1000])), 0);
        InvalidRecordException e = assertThrows(InvalidRecordException.class,
                () -> log.fetchOffsetByTimestamp(ListOffsetsRequest.MAX_TIMESTAMP, Optional.empty()));
        assertTrue(e.getMessage().contains("exceeds the configured maximum record size of 100"), e.getMessage());
    }

    @Test
    public void testPrepareActiveSegmentForCloseAppendsTimeIndexAndTrimsIndexes() throws IOException {
        log = createLog(logDir, new LogConfig(new Properties()));
        log.appendAsLeader(MemoryRecords.withRecords(
                Compression.NONE,
                new SimpleRecord(mockTime.milliseconds(), "key".getBytes(), "value".getBytes())
        ), 0);

        LogSegment activeSegment = log.activeSegment();
        assertTrue(activeSegment.timeIndex().sizeInBytes() < activeSegment.timeIndex().maxIndexSize());

        log.prepareActiveSegmentForClose();

        assertEquals(activeSegment.timeIndex().entrySize(), activeSegment.timeIndex().sizeInBytes());
        assertEquals(activeSegment.timeIndex().sizeInBytes(), activeSegment.timeIndex().length());
    }
}
