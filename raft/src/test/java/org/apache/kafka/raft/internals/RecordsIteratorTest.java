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
package org.apache.kafka.raft.internals;

import org.apache.kafka.common.compress.Compression;
import org.apache.kafka.common.errors.CorruptRecordException;
import org.apache.kafka.common.message.KRaftVersionRecord;
import org.apache.kafka.common.message.LeaderChangeMessage;
import org.apache.kafka.common.message.SnapshotFooterRecord;
import org.apache.kafka.common.message.SnapshotHeaderRecord;
import org.apache.kafka.common.message.VotersRecord;
import org.apache.kafka.common.protocol.ApiMessage;
import org.apache.kafka.common.protocol.Message;
import org.apache.kafka.common.protocol.MessageUtil;
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.common.record.internal.CompressionType;
import org.apache.kafka.common.record.internal.ControlRecordType;
import org.apache.kafka.common.record.internal.ControlRecordUtils;
import org.apache.kafka.common.record.internal.DefaultRecordBatch;
import org.apache.kafka.common.record.internal.FileRecords;
import org.apache.kafka.common.record.internal.MemoryRecords;
import org.apache.kafka.common.record.internal.MemoryRecordsBuilder;
import org.apache.kafka.common.record.internal.MutableRecordBatch;
import org.apache.kafka.common.record.internal.Record;
import org.apache.kafka.common.record.internal.RecordBatch;
import org.apache.kafka.common.record.internal.Records;
import org.apache.kafka.common.utils.MockTime;
import org.apache.kafka.common.utils.internals.BufferSupplier;
import org.apache.kafka.common.utils.internals.CloseableIterator;
import org.apache.kafka.common.utils.internals.LogContext;
import org.apache.kafka.raft.Batch;
import org.apache.kafka.raft.ControlRecord;
import org.apache.kafka.raft.KafkaRaftClient;
import org.apache.kafka.raft.VoterSet;
import org.apache.kafka.raft.VoterSetTest;
import org.apache.kafka.server.common.KRaftVersion;
import org.apache.kafka.server.common.OffsetAndEpoch;
import org.apache.kafka.server.common.serialization.RecordSerde;
import org.apache.kafka.snapshot.MockRawSnapshotWriter;
import org.apache.kafka.snapshot.RecordsSnapshotWriter;
import org.apache.kafka.test.TestUtils;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Optional;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public final class RecordsIteratorTest {
    private static final RecordSerde<String> STRING_SERDE = new StringSerde();

    private static Stream<Arguments> emptyRecords() throws IOException {
        return Stream.of(
            FileRecords.open(TestUtils.tempFile()),
            MemoryRecords.EMPTY
        ).map(Arguments::of);
    }

    @ParameterizedTest
    @MethodSource("emptyRecords")
    void testEmptyRecords(Records records) {
        testIterator(List.of(), records, true);
    }

    private interface CompressionTypeSeed {
        void accept(CompressionType compressionType, long seed) throws IOException;
    }

    private void forCompressionTypeSeed(CompressionTypeSeed compressionTypeSeed) {
        for (CompressionType ct : CompressionType.values()) {
            for (int i = 0; i < 50; i++) {
                long seed = new Random(System.nanoTime() + i).nextLong();
                assertDoesNotThrow(
                    () -> compressionTypeSeed.accept(ct, seed),
                    () -> "Failed with compressionType=" + ct + ", seed=" + seed);
            }
        }
    }

    @Test
    public void testMemoryRecords() {
        forCompressionTypeSeed((compressionType, seed) -> {
            List<TestBatch<String>> batches = createBatches(seed);
            MemoryRecords memRecords = buildRecords(compressionType, batches);
            testIterator(batches, memRecords, true);
        });
    }

    @Test
    public void testFileRecords() {
        forCompressionTypeSeed((compressionType, seed) -> {
            List<TestBatch<String>> batches = createBatches(seed);
            MemoryRecords memRecords = buildRecords(compressionType, batches);
            FileRecords fileRecords = FileRecords.open(TestUtils.tempFile());
            fileRecords.append(memRecords);
            testIterator(batches, fileRecords, true);
            fileRecords.close();
        });
    }

    @ParameterizedTest
    @EnumSource(CompressionType.class)
    void testRecordLargerThanCompressedBatch(CompressionType compressionType) {
        TestBatch<String> batch = new TestBatch<>(0, 1, 0, List.of("a".repeat(10_000)));
        testIterator(List.of(batch), buildBatch(compressionType, batch), true);
    }

    @ParameterizedTest
    @EnumSource(CompressionType.class)
    void testRecordsSpanningDecompressionChunks(CompressionType compressionType) {
        Random random = new Random(1);
        List<String> records = new ArrayList<>();
        for (int i = 0; i < 500; i++) {
            StringBuilder record = new StringBuilder();
            while (record.length() < 1000) {
                record.append("partition-").append(random.nextInt(100)).append('-');
            }
            records.add(record.toString());
        }
        TestBatch<String> batch = new TestBatch<>(0, 1, 0, records);
        testIterator(List.of(batch), buildBatch(compressionType, batch), true);
    }

    @ParameterizedTest
    @EnumSource(value = CompressionType.class, names = "NONE", mode = EnumSource.Mode.EXCLUDE)
    void testRecordLargerThanMaxRecordSize(CompressionType compressionType) {
        int maxRecordSize = 1024;
        TestBatch<String> batch = new TestBatch<>(0, 1, 0, List.of("a".repeat(maxRecordSize + 1)));
        MemoryRecords records = buildBatch(compressionType, batch);
        try (RecordsIterator<String> iterator = createIterator(records, BufferSupplier.NO_CACHING, maxRecordSize, true)) {
            RuntimeException e = assertThrows(RuntimeException.class, iterator::next);
            assertTrue(e.getMessage().contains("is larger than the maximum record size"), e.getMessage());
        }
    }

    @Test
    void testUncompressedRecordLargerThanMaxRecordSize() {
        int maxRecordSize = 1024;
        TestBatch<String> batch = new TestBatch<>(0, 1, 0, List.of("a".repeat(maxRecordSize + 1)));
        MemoryRecords records = buildBatch(CompressionType.NONE, batch);
        try (RecordsIterator<String> iterator = createIterator(records, BufferSupplier.NO_CACHING, maxRecordSize, true)) {
            assertEquals(batch.records, iterator.next().records());
            assertFalse(iterator.hasNext());
        }
    }

    private static MemoryRecords buildBatch(CompressionType compressionType, TestBatch<String> batch) {
        ByteBuffer buffer = ByteBuffer.allocate(1024 * 1024);
        BatchBuilder<String> builder = new BatchBuilder<>(
            buffer,
            STRING_SERDE,
            Compression.of(compressionType).build(),
            batch.baseOffset,
            batch.appendTimestamp,
            batch.epoch,
            buffer.capacity()
        );
        for (String record : batch.records) {
            builder.appendRecord(record, null);
        }
        builder.build();
        buffer.flip();
        return MemoryRecords.readableRecords(buffer);
    }

    @Test
    public void testFileRecordsSliceLargerThanBatchSize() throws IOException {
        // Models KafkaRaftClient reading committed records: the slice ends at the high-watermark
        // and the file has uncommitted batches after the end of the slice.
        List<TestBatch<String>> sliceBatches = List.of(
            new TestBatch<>(0, 1, 0, List.of("a", "b", "c", "d", "e")),
            new TestBatch<>(5, 1, 0, List.of("f", "g", "h", "i", "j"))
        );
        List<TestBatch<String>> batchesAfterSlice = List.of(
            new TestBatch<>(10, 1, 0, List.of("k"))
        );

        try (FileRecords fileRecords = FileRecords.open(TestUtils.tempFile())) {
            fileRecords.append(buildRecords(CompressionType.NONE, sliceBatches));
            int sliceSize = fileRecords.sizeInBytes();
            fileRecords.append(buildRecords(CompressionType.NONE, batchesAfterSlice));
            FileRecords slice = fileRecords.slice(0, sliceSize);

            // A batch size one byte smaller than the slice forces a second read, which has only
            // one byte of the slice left to read, but the buffer can hold `batchesAfterSlice`
            List<TestBatch<String>> actualBatches = new ArrayList<>();
            try (RecordsIterator<String> iterator = createIterator(
                slice,
                BufferSupplier.NO_CACHING,
                sliceSize - 1,
                true
            )) {
                iterator.forEachRemaining(batch -> actualBatches.add(TestBatch.from(batch)));
            }

            assertEquals(sliceBatches, actualBatches);
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {1, Records.HEADER_SIZE_UP_TO_MAGIC - 1, Records.HEADER_SIZE_UP_TO_MAGIC})
    public void testRecordsEndingInPartialBatch(int partialBatchBytes) throws IOException {
        TestBatch<String> firstBatch = new TestBatch<>(0, 1, 0, List.of("a", "b", "c", "d", "e"));
        TestBatch<String> secondBatch = new TestBatch<>(5, 1, 0, Collections.nCopies(10, "f"));
        MemoryRecords records = buildRecords(
            CompressionType.NONE,
            List.of(firstBatch, secondBatch)
        );
        int firstBatchSize = records.firstBatchSize();
        // The records end partialBatchBytes into the second batch
        int partialRecordsSize = firstBatchSize + partialBatchBytes;

        try (FileRecords fileRecords = FileRecords.open(TestUtils.tempFile())) {
            fileRecords.append(records);

            testIterator(List.of(firstBatch), records.slice(0, partialRecordsSize), true);
            testIterator(List.of(firstBatch), fileRecords.slice(0, partialRecordsSize), true);
        }
    }

    @Test
    public void testFileRecordsSliceEndingInPartialBatchAfterGrowingBuffer() throws IOException {
        TestBatch<String> batch = new TestBatch<>(0, 1, 0, Collections.nCopies(10, "a"));

        try (FileRecords fileRecords = FileRecords.open(TestUtils.tempFile())) {
            fileRecords.append(buildRecords(CompressionType.NONE, List.of(batch)));
            int batchSize = fileRecords.sizeInBytes();
            // The slice ends one byte before the end of the batch
            FileRecords slice = fileRecords.slice(0, batchSize - 1);

            Set<ByteBuffer> allocatedBuffers = Collections.newSetFromMap(new IdentityHashMap<>());
            BufferSupplier bufferSupplier = mockBufferSupplier(allocatedBuffers);
            try (RecordsIterator<String> iterator = createIterator(
                slice,
                bufferSupplier,
                Records.HEADER_SIZE_UP_TO_MAGIC,
                true
            )) {
                assertFalse(iterator::hasNext);
                assertThrows(NoSuchElementException.class, iterator::next);
            }

            Mockito.verify(bufferSupplier).get(batchSize);
            assertEquals(Set.of(), allocatedBuffers);
        }
    }

    @Test
    public void testCrcValidation() {
        forCompressionTypeSeed((compressionType, seed) -> {
            List<TestBatch<String>> batches = createBatches(seed);
            MemoryRecords memRecords = buildRecords(compressionType, batches);
            ByteBuffer readBuf = memRecords.buffer();
            readBuf.position(DefaultRecordBatch.CRC_OFFSET);
            int actualCrc = readBuf.getInt();
            memRecords.buffer().putInt(DefaultRecordBatch.CRC_OFFSET, actualCrc + 1);

            assertThrows(CorruptRecordException.class, () -> testIterator(batches, memRecords, true));

            FileRecords fileRecords = FileRecords.open(TestUtils.tempFile());
            fileRecords.append(memRecords);
            assertThrows(CorruptRecordException.class, () -> testIterator(batches, fileRecords, true));

            assertDoesNotThrow(() -> testIterator(batches, memRecords, false));
            assertDoesNotThrow(() -> testIterator(batches, fileRecords, false));

            memRecords.buffer().putInt(DefaultRecordBatch.CRC_OFFSET, actualCrc);

            assertDoesNotThrow(() -> testIterator(batches, memRecords, true));
            FileRecords moreFileRecords = FileRecords.open(TestUtils.tempFile());
            moreFileRecords.append(memRecords);
            assertDoesNotThrow(() -> testIterator(batches, moreFileRecords, true));

            fileRecords.close();
            moreFileRecords.close();
        });
    }

    @ParameterizedTest
    @EnumSource(CompressionType.class)
    public void testControlRecordIterationWithKraftVersion0(CompressionType compressionType) {
        AtomicReference<ByteBuffer> buffer = new AtomicReference<>(null);
        RecordsSnapshotWriter.Builder builder = new RecordsSnapshotWriter.Builder()
            .setTime(new MockTime())
            .setCompression(Compression.of(compressionType).build())
            .setKraftVersion(KRaftVersion.KRAFT_VERSION_0)
            .setVoterSet(Optional.empty())
            .setRawSnapshotWriter(
                new MockRawSnapshotWriter(new OffsetAndEpoch(100, 10), buffer::set)
            );
        try (RecordsSnapshotWriter<String> snapshot = builder.build(STRING_SERDE)) {
            snapshot.append(List.of("a", "b", "c"));
            snapshot.append(List.of("d", "e", "f"));
            snapshot.append(List.of("g", "h", "i"));
            snapshot.freeze();
        }

        try (RecordsIterator<String> iterator = createIterator(
                MemoryRecords.readableRecords(buffer.get()),
                BufferSupplier.NO_CACHING,
                true
            )
        ) {
            // Consume the control record batch
            Batch<String> batch = iterator.next();
            assertEquals(1, batch.controlRecords().size());

            // Check snapshot header control record
            assertEquals(ControlRecordType.SNAPSHOT_HEADER, batch.controlRecords().get(0).type());
            assertEquals(new SnapshotHeaderRecord(), batch.controlRecords().get(0).message());

            // Consume the iterator until we find a control record
            do {
                batch = iterator.next();
            }
            while (batch.controlRecords().isEmpty());

            // Check snapshot footer control record
            assertEquals(1, batch.controlRecords().size());
            assertEquals(ControlRecordType.SNAPSHOT_FOOTER, batch.controlRecords().get(0).type());
            assertEquals(new SnapshotFooterRecord(), batch.controlRecords().get(0).message());

            // Snapshot footer must be last record
            assertFalse(iterator.hasNext());
        }
    }

    @Test
    public void testControlRecordIterationWithKraftVersion1() {
        AtomicReference<ByteBuffer> buffer = new AtomicReference<>(null);
        VoterSet voterSet = VoterSet.fromMap(
            VoterSetTest.voterMap(IntStream.of(1, 2, 3), true)
        );
        RecordsSnapshotWriter.Builder builder = new RecordsSnapshotWriter.Builder()
            .setTime(new MockTime())
            .setKraftVersion(KRaftVersion.KRAFT_VERSION_1)
            .setVoterSet(Optional.of(voterSet))
            .setRawSnapshotWriter(
                new MockRawSnapshotWriter(new OffsetAndEpoch(100, 10), buffer::set)
            );
        try (RecordsSnapshotWriter<String> snapshot = builder.build(STRING_SERDE)) {
            snapshot.append(List.of("a", "b", "c"));
            snapshot.append(List.of("d", "e", "f"));
            snapshot.append(List.of("g", "h", "i"));
            snapshot.freeze();
        }

        try (RecordsIterator<String> iterator = createIterator(
                MemoryRecords.readableRecords(buffer.get()),
                BufferSupplier.NO_CACHING,
                true
            )
        ) {
            // Consume the control record batch
            Batch<String> batch = iterator.next();
            assertEquals(3, batch.controlRecords().size());

            // Check snapshot header control record
            assertEquals(ControlRecordType.SNAPSHOT_HEADER, batch.controlRecords().get(0).type());
            assertEquals(new SnapshotHeaderRecord(), batch.controlRecords().get(0).message());

            // Check kraft version control record
            assertEquals(ControlRecordType.KRAFT_VERSION, batch.controlRecords().get(1).type());
            assertEquals(new KRaftVersionRecord().setKRaftVersion((short) 1), batch.controlRecords().get(1).message());

            // Check the voters control record
            assertEquals(ControlRecordType.KRAFT_VOTERS, batch.controlRecords().get(2).type());
            assertEquals(voterSet.toVotersRecord((short) 0), batch.controlRecords().get(2).message());

            // Consume the iterator until we find a control record
            do {
                batch = iterator.next();
            }
            while (batch.controlRecords().isEmpty());

            // Check snapshot footer control record
            assertEquals(1, batch.controlRecords().size());
            assertEquals(ControlRecordType.SNAPSHOT_FOOTER, batch.controlRecords().get(0).type());
            assertEquals(new SnapshotFooterRecord(), batch.controlRecords().get(0).message());

            // Snapshot footer must be last record
            assertFalse(iterator.hasNext());
        }
    }

    @ParameterizedTest
    @EnumSource(CompressionType.class)
    public void testControlRecordIterationWithLongHostNames(CompressionType compressionType) {
        AtomicReference<ByteBuffer> buffer = new AtomicReference<>(null);
        // With host names as long as the ones of a Kubernetes service, the VotersRecord is larger than its compressed batch
        VoterSet voterSet = VoterSet.fromMap(
            VoterSetTest.voterMap(IntStream.of(1, 2, 3), true, "controller.kafka-controller-headless.kafka-production.svc.cluster.local")
        );
        RecordsSnapshotWriter.Builder builder = new RecordsSnapshotWriter.Builder()
            .setTime(new MockTime())
            .setCompression(Compression.of(compressionType).build())
            .setKraftVersion(KRaftVersion.KRAFT_VERSION_1)
            .setVoterSet(Optional.of(voterSet))
            .setRawSnapshotWriter(
                new MockRawSnapshotWriter(new OffsetAndEpoch(100, 10), buffer::set)
            );
        try (RecordsSnapshotWriter<String> snapshot = builder.build(STRING_SERDE)) {
            snapshot.append(List.of("a", "b", "c"));
            snapshot.freeze();
        }
        assertVotersRecordLargerThanBatch(compressionType != CompressionType.NONE, buffer.get());

        try (RecordsIterator<String> iterator = createIterator(
                MemoryRecords.readableRecords(buffer.get()),
                BufferSupplier.NO_CACHING,
                true
            )
        ) {
            Batch<String> batch = iterator.next();
            assertEquals(ControlRecordType.KRAFT_VOTERS, batch.controlRecords().get(2).type());
            assertEquals(voterSet.toVotersRecord((short) 0), batch.controlRecords().get(2).message());

            assertEquals(List.of("a", "b", "c"), iterator.next().records());

            batch = iterator.next();
            assertEquals(ControlRecordType.SNAPSHOT_FOOTER, batch.controlRecords().get(0).type());
            assertFalse(iterator.hasNext());
        }
    }

    private static void assertVotersRecordLargerThanBatch(boolean expected, ByteBuffer snapshot) {
        MutableRecordBatch headerBatch = MemoryRecords.readableRecords(snapshot.duplicate()).batches().iterator().next();
        int largestRecordSize = 0;
        try (CloseableIterator<Record> records = headerBatch.streamingIterator(BufferSupplier.NO_CACHING)) {
            while (records.hasNext()) {
                largestRecordSize = Math.max(largestRecordSize, records.next().sizeInBytes());
            }
        }
        assertEquals(
            expected,
            largestRecordSize > headerBatch.sizeInBytes(),
            "The largest record is " + largestRecordSize + " bytes and the header batch is " + headerBatch.sizeInBytes() + " bytes"
        );
    }

    @ParameterizedTest
    @EnumSource(
        value = ControlRecordType.class,
        names = {"LEADER_CHANGE", "SNAPSHOT_HEADER", "SNAPSHOT_FOOTER", "KRAFT_VERSION", "KRAFT_VOTERS"}
    )
    void testWithAllSupportedControlRecords(ControlRecordType type) {
        MemoryRecords records = buildControlRecords(type);
        ApiMessage expectedMessage = defaultControlRecord(type);

        try (RecordsIterator<String> iterator = createIterator(records, BufferSupplier.NO_CACHING, true)) {
            assertTrue(iterator.hasNext());
            assertEquals(
                List.of(ControlRecord.of(expectedMessage)),
                iterator.next().controlRecords()
            );
            assertFalse(iterator.hasNext());
        }
    }

    @Test
    void testControlRecordTypeValues() {
        // If this test fails then it means that ControlRecordType was changed. Please review the
        // implementation for RecordsIterator to see if it needs to be updated based on the changes
        // to ControlRecordType.
        assertEquals(8, ControlRecordType.values().length);
    }

    private void testIterator(
        List<TestBatch<String>> expectedBatches,
        Records records,
        boolean validateCrc
    ) {
        Set<ByteBuffer> allocatedBuffers = Collections.newSetFromMap(new IdentityHashMap<>());

        try (RecordsIterator<String> iterator = createIterator(
                records,
                mockBufferSupplier(allocatedBuffers),
                validateCrc
            )
        ) {
            for (TestBatch<String> batch : expectedBatches) {
                assertTrue(iterator.hasNext());
                assertEquals(batch, TestBatch.from(iterator.next()));
            }

            assertFalse(iterator.hasNext());
            assertThrows(NoSuchElementException.class, iterator::next);
        }

        assertEquals(Set.of(), allocatedBuffers);
    }

    static RecordsIterator<String> createIterator(
        Records records,
        BufferSupplier bufferSupplier,
        boolean validateCrc
    ) {
        return createIterator(records, bufferSupplier, KafkaRaftClient.MAX_BATCH_SIZE_BYTES, validateCrc);
    }

    static RecordsIterator<String> createIterator(
        Records records,
        BufferSupplier bufferSupplier,
        int batchSize,
        boolean validateCrc
    ) {
        return new RecordsIterator<>(
            records,
            RecordsDecodingStrategy.dataAndControl(STRING_SERDE),
            bufferSupplier,
            batchSize,
            validateCrc,
            new LogContext()
        );
    }

    static BufferSupplier mockBufferSupplier(Set<ByteBuffer> buffers) {
        BufferSupplier bufferSupplier = Mockito.mock(BufferSupplier.class);

        Mockito.when(bufferSupplier.get(Mockito.anyInt())).thenAnswer(invocation -> {
            int size = invocation.getArgument(0);
            ByteBuffer buffer = ByteBuffer.allocate(size);
            buffers.add(buffer);
            return buffer;
        });

        Mockito.doAnswer(invocation -> {
            ByteBuffer released = invocation.getArgument(0);
            buffers.remove(released);
            return null;
        }).when(bufferSupplier).release(Mockito.any(ByteBuffer.class));

        return bufferSupplier;
    }

    public static List<TestBatch<String>> createBatches(long seed) {
        Random random = new Random(seed);
        long baseOffset = random.nextInt(100);
        int epoch = random.nextInt(3) + 1;
        long appendTimestamp = random.nextInt(1000);

        int numberOfBatches = random.nextInt(100) + 1;
        List<TestBatch<String>> batches = new ArrayList<>(numberOfBatches);
        for (int i = 0; i < numberOfBatches; i++) {
            int numberOfRecords = random.nextInt(100) + 1;
            List<String> records = random
                .ints(numberOfRecords, 0, 10)
                .mapToObj(String::valueOf)
                .collect(Collectors.toList());

            batches.add(new TestBatch<>(baseOffset, epoch, appendTimestamp, records));
            baseOffset += records.size();
            if (i % 5 == 0) {
                epoch += random.nextInt(3);
            }
            appendTimestamp += random.nextInt(1000);
        }

        return batches;
    }

    public static MemoryRecords buildControlRecords(ControlRecordType type) {
        ByteBuffer buffer = ByteBuffer.allocate(128);

        try (MemoryRecordsBuilder builder = new MemoryRecordsBuilder(
                buffer,
                RecordBatch.CURRENT_MAGIC_VALUE,
                Compression.NONE,
                TimestampType.CREATE_TIME,
                0, // initialOffset
                0, // timestamp
                RecordBatch.NO_PRODUCER_ID,
                RecordBatch.NO_PRODUCER_EPOCH,
                RecordBatch.NO_SEQUENCE,
                false,
                true,
                1, // leaderEpoch
                buffer.capacity()
            )
        ) {
            final Message message = defaultControlRecord(type);
            builder.appendControlRecord(
                0,
                type,
                MessageUtil.toByteBufferAccessor(message, defaultControlRecordVersion(type)).buffer()
            );
        }

        buffer.flip();
        return MemoryRecords.readableRecords(buffer);
    }

    public static MemoryRecords buildRecords(
        CompressionType compressionType,
        List<TestBatch<String>> batches
    ) {
        Compression compression = Compression.of(compressionType).build();
        ByteBuffer buffer = ByteBuffer.allocate(102400);

        for (TestBatch<String> batch : batches) {
            BatchBuilder<String> builder = new BatchBuilder<>(
                buffer,
                STRING_SERDE,
                compression,
                batch.baseOffset,
                batch.appendTimestamp,
                batch.epoch,
                1024
            );

            for (String record : batch.records) {
                builder.appendRecord(record, null);
            }

            builder.build();
        }

        buffer.flip();
        return MemoryRecords.readableRecords(buffer);
    }

    public static final class TestBatch<T> {
        final long baseOffset;
        final int epoch;
        final long appendTimestamp;
        final List<T> records;

        TestBatch(long baseOffset, int epoch, long appendTimestamp, List<T> records) {
            this.baseOffset = baseOffset;
            this.epoch = epoch;
            this.appendTimestamp = appendTimestamp;
            this.records = records;
        }

        @Override
        public String toString() {
            return String.format(
                "TestBatch(baseOffset=%s, epoch=%s, records=%s)",
                baseOffset,
                epoch,
                records
            );
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (o == null || getClass() != o.getClass()) return false;
            TestBatch<?> testBatch = (TestBatch<?>) o;
            return baseOffset == testBatch.baseOffset &&
                epoch == testBatch.epoch &&
                Objects.equals(records, testBatch.records);
        }

        @Override
        public int hashCode() {
            return Objects.hash(baseOffset, epoch, records);
        }

        static <T> TestBatch<T> from(Batch<T> batch) {
            return new TestBatch<>(batch.baseOffset(), batch.epoch(), batch.appendTimestamp(), batch.records());
        }
    }

    private static ApiMessage defaultControlRecord(ControlRecordType type) {
        return switch (type) {
            case LEADER_CHANGE -> new LeaderChangeMessage();
            case SNAPSHOT_HEADER -> new SnapshotHeaderRecord();
            case SNAPSHOT_FOOTER -> new SnapshotFooterRecord();
            case KRAFT_VERSION -> new KRaftVersionRecord();
            case KRAFT_VOTERS -> new VotersRecord();
            default -> throw new RuntimeException("Should not happen. Poorly configured test");
        };
    }

    private static short defaultControlRecordVersion(ControlRecordType type) {
        return switch (type) {
            case LEADER_CHANGE -> ControlRecordUtils.LEADER_CHANGE_CURRENT_VERSION;
            case SNAPSHOT_HEADER -> ControlRecordUtils.SNAPSHOT_HEADER_CURRENT_VERSION;
            case SNAPSHOT_FOOTER -> ControlRecordUtils.SNAPSHOT_FOOTER_CURRENT_VERSION;
            case KRAFT_VERSION -> ControlRecordUtils.KRAFT_VERSION_CURRENT_VERSION;
            case KRAFT_VOTERS -> ControlRecordUtils.KRAFT_VOTERS_CURRENT_VERSION;
            default -> throw new RuntimeException("Should not happen. Poorly configured test");
        };
    }
}
