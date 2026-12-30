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

import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.metrics.Metrics;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.common.utils.internals.LogContext;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.processor.internals.MockStreamsMetrics;
import org.apache.kafka.streams.state.RocksDBConfigSetter;
import org.apache.kafka.test.InternalMockProcessorContext;
import org.apache.kafka.test.MockRecordCollector;
import org.apache.kafka.test.StreamsTestUtils;
import org.apache.kafka.test.TestUtils;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.rocksdb.Options;
import org.rocksdb.RocksDBException;

import java.io.File;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.spy;

/**
 * Segments are separate RocksDB instances with the WAL disabled. These tests simulate a crash by closing the
 * segments with {@code avoid_flush_during_shutdown}, which drops every memtable, and an automatic memtable
 * flush by flushing one segment by hand.
 */
public class SegmentsCrashRecoveryTest {

    private static final long SEGMENT_INTERVAL = 100L;
    private static final long RETENTION = 100 * SEGMENT_INTERVAL;
    private static final TopicPartition CHANGELOG = new TopicPartition("changelog", 0);
    private static final byte[] VALUE = {1};

    // segments that are opened with these names close cleanly, to simulate a shutdown interrupted after them
    private static final Set<String> CLOSE_CLEANLY = ConcurrentHashMap.newKeySet();

    public static class DropMemtablesOnClose implements RocksDBConfigSetter {
        @Override
        public void setConfig(final String storeName, final Options options, final Map<String, Object> configs) {
            options.setAvoidFlushDuringShutdown(!CLOSE_CLEANLY.contains(storeName));
        }

        @Override
        public void close(final String storeName, final Options options) { }
    }

    private final File stateDir = TestUtils.tempDirectory();

    @AfterEach
    public void tearDown() {
        CLOSE_CLEANLY.clear();
    }

    private InternalMockProcessorContext<?, ?> context(final boolean crashOnClose, final Properties overrides) {
        final Properties props = StreamsTestUtils.getStreamsConfig();
        props.putAll(overrides);
        if (crashOnClose) {
            props.put(StreamsConfig.ROCKSDB_CONFIG_SETTER_CLASS_CONFIG, DropMemtablesOnClose.class);
        }
        return new InternalMockProcessorContext<>(
            stateDir,
            Serdes.String(),
            Serdes.Long(),
            new MockRecordCollector(),
            new ThreadCache(new LogContext("testCache "), 0, new MockStreamsMetrics(new Metrics())),
            new StreamsConfig(props));
    }

    private static final class Store {
        final InternalMockProcessorContext<?, ?> context;
        final KeyValueSegments segments = new KeyValueSegments("store", "scope", RETENTION, SEGMENT_INTERVAL);

        Store(final InternalMockProcessorContext<?, ?> context) {
            this.context = context;
            segments.openExisting(context, 0L);
        }

        KeyValueSegment segment(final long segmentId) {
            return segments.getOrCreateSegmentIfLive(segmentId, context, segmentId * SEGMENT_INTERVAL);
        }

        void put(final long segmentId, final String key) {
            segment(segmentId).put(Bytes.wrap(key.getBytes()), VALUE);
        }

        byte[] get(final long segmentId, final String key) {
            final KeyValueSegment segment = segments.segments.get(segmentId);
            return segment == null ? null : segment.get(Bytes.wrap(key.getBytes()));
        }

        void commit(final long offset) {
            segments.commit(Map.of(CHANGELOG, offset));
        }

        Long committedOffset() {
            return segments.committedOffset(CHANGELOG);
        }

        // what RocksDB does on its own when a memtable fills up (atomic flush of all column families)
        void automaticFlush(final long segmentId) throws RocksDBException {
            final KeyValueSegment segment = segments.segments.get(segmentId);
            segment.dbAccessor.flush(segment.cfAccessor.dataColumnFamily(), segment.cfAccessor.offsetsColumnFamily());
        }

        void close() {
            segments.close();
        }
    }

    private Store open(final Properties overrides) {
        return new Store(context(true, overrides));
    }

    private Store open() {
        return open(new Properties());
    }

    private static Properties eos(final boolean transactional) {
        final Properties props = new Properties();
        props.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, StreamsConfig.EXACTLY_ONCE_V2);
        props.put(StreamsConfig.TRANSACTIONAL_STATE_STORES_CONFIG, transactional);
        return props;
    }

    private static Long persistedOffset(final Store store, final long segmentId) {
        return store.segments.segments.get(segmentId).committedOffset(CHANGELOG);
    }

    // commits the given offset, but the newest segment fails before writing it, as if the task crashed mid-commit
    private static void commitFailingInNewestSegment(final Store store, final long offset) {
        final long newestId = store.segments.segments.lastKey();
        final KeyValueSegment newest = spy(store.segments.segments.get(newestId));
        store.segments.segments.put(newestId, newest);
        doThrow(new IllegalStateException("crash")).when(newest).commit(Map.of(CHANGELOG, offset));
        store.commit(offset);
    }

    @Test
    public void shouldDropUnflushedWritesOnSimulatedCrash() {
        final Store store = open();
        assertEquals(OffsetCheckpoint.OFFSET_UNKNOWN, store.committedOffset());
        store.put(0, "k");
        store.segments.segments.get(0L).commit(Map.of(CHANGELOG, 1L));
        store.close();

        final Store restarted = open();
        assertNull(restarted.get(0, "k"));
        assertNull(restarted.committedOffset());
        restarted.close();
    }

    private void shouldKeepLateWriteToOlderSegment(final Properties overrides) throws RocksDBException {
        final Store store = open(overrides);
        store.put(0, "a");          // offset 1
        store.commit(1);
        store.put(1, "b");          // offset 2
        store.put(0, "late");       // offset 3: late record for the older segment
        store.commit(3);
        store.automaticFlush(1);    // newest segment's offset 3 reaches disk
        store.close();

        final Store restarted = open(overrides);
        assertEquals(3L, restarted.committedOffset());
        assertArrayEquals(VALUE, restarted.get(0, "late"));
        restarted.close();
    }

    @Test
    public void shouldKeepLateWriteToOlderSegment() throws RocksDBException {
        shouldKeepLateWriteToOlderSegment(new Properties());
    }

    @Test
    public void shouldKeepLateWriteToOlderSegmentWithTransactionalStores() throws RocksDBException {
        shouldKeepLateWriteToOlderSegment(eos(true));
    }

    @Test
    public void shouldFlushNewestSegmentOnItsFirstCommit() {
        final Store store = open();
        store.put(0, "a");          // offset 1
        store.put(1, "b");          // offset 2
        store.commit(3);
        store.close();

        final Store restarted = open();
        assertEquals(3L, restarted.committedOffset());
        assertArrayEquals(VALUE, restarted.get(1, "b"));
        restarted.close();
    }

    @Test
    public void shouldKeepMiddleSegmentWriteWithThreeSegments() throws RocksDBException {
        final Store store = open();
        store.put(0, "a");
        store.put(1, "b");
        store.commit(5);
        store.automaticFlush(1);    // B: offset 5 on disk
        store.put(1, "b-late");     // offset 20
        store.commit(20);
        store.commit(30);
        store.automaticFlush(0);    // A: offset 30 on disk
        store.put(2, "c");
        store.commit(35);
        store.automaticFlush(2);    // C: offset 35 on disk
        store.close();

        final Store restarted = open();
        assertEquals(35L, restarted.committedOffset());
        assertArrayEquals(VALUE, restarted.get(1, "b-late"));
        restarted.close();
    }

    @Test
    public void shouldReportNewestSegmentOffsetWhenOlderSegmentOffsetIsStale() throws RocksDBException {
        // KAFKA-20663: an inactive older segment keeps a stale offset on disk, which must not be reported
        final Store store = open();
        store.put(0, "a");
        store.commit(5);
        store.automaticFlush(0);
        store.put(1, "b");
        store.commit(10);
        store.put(1, "c");
        store.commit(50);
        store.automaticFlush(1);
        store.close();

        final Store restarted = open();
        assertEquals(50L, restarted.committedOffset());
        assertArrayEquals(VALUE, restarted.get(0, "a"));
        assertArrayEquals(VALUE, restarted.get(1, "c"));
        restarted.close();
    }

    @Test
    public void shouldNotTrustOlderSegmentOffsetWhenNewestSegmentCommitFails() {
        final Store store = open();
        store.put(0, "a");
        store.commit(1);
        store.put(1, "b");          // offset 2
        store.put(0, "late");       // offset 3
        assertThrows(IllegalStateException.class, () -> commitFailingInNewestSegment(store, 4));
        store.close();

        // the older segment's offset 4 does not cover the newest segment's lost write
        final Store restarted = open();
        assertEquals(4L, persistedOffset(restarted, 0));
        assertNull(restarted.get(1, "b"));
        assertNull(restarted.committedOffset());
        restarted.close();
    }

    @Test
    public void shouldNotFlushSegmentsWhenCommittingWithoutOffsets() {
        final Store store = open();
        store.put(0, "a");
        store.put(1, "b");
        store.segments.commit(Map.of());    // non-logged or corrupted store
        store.close();

        final Store restarted = open();
        assertNull(restarted.get(0, "a"));
        assertNull(restarted.get(1, "b"));
        restarted.close();
    }

    @Test
    public void shouldFlushNewSegmentOnceAfterRoll() {
        final Store store = open();
        store.put(0, "a");
        store.commit(1);            // segment 0 is the newest and gets flushed
        store.put(1, "b");
        store.commit(2);            // segment 1 is now the newest and gets flushed too
        store.close();

        final Store restarted = open();
        assertEquals(2L, restarted.committedOffset());
        assertArrayEquals(VALUE, restarted.get(1, "b"));
        restarted.close();
    }

    @Test
    public void shouldOnlyFlushOlderSegmentsWithUnflushedWritesAndNewestSegmentOnce() {
        final Store store = open();
        store.put(0, "a");
        store.put(1, "b");
        store.commit(1);
        store.put(1, "c");
        store.commit(2);
        store.put(1, "d");
        store.commit(3);
        store.close();

        final Store restarted = open();
        assertEquals(1L, restarted.committedOffset());
        assertEquals(1L, persistedOffset(restarted, 0));
        assertArrayEquals(VALUE, restarted.get(0, "a"));
        assertArrayEquals(VALUE, restarted.get(1, "b"));
        assertNull(restarted.get(1, "c"));
        restarted.close();
    }

    @Test
    public void shouldNotFlushSegmentsOrTrustOlderSegmentUnderEosWithoutTransactionalStores() {
        // the "open" status marker wipes a flushed segment after a crash, so trunk does not flush here
        final Store first = new Store(context(false, eos(false)));
        first.put(0, "a");
        first.commit(5);
        first.close();              // clean shutdown

        final Store store = open(eos(false));
        store.put(1, "b");
        store.commit(10);
        store.put(0, "late");
        store.commit(15);
        store.close();

        // no open marker reached disk, and the older segment's offset 5 does not cover "b" (offset 10)
        final Store restarted = open(eos(false));
        assertEquals(5L, persistedOffset(restarted, 0));
        assertArrayEquals(VALUE, restarted.get(0, "a"));
        assertNull(restarted.get(0, "late"));
        assertNull(restarted.get(1, "b"));
        assertNull(restarted.committedOffset());
        restarted.close();
    }

    @Test
    public void shouldNotTrustOlderSegmentAfterInterruptedShutdownUnderEos() {
        final Store store = open(eos(false));
        CLOSE_CLEANLY.add(store.segments.segmentName(0));
        store.put(0, "a");
        store.put(1, "b");
        store.commit(10);
        store.segments.segments.get(0L).close();    // the older segment closes cleanly ...
        store.close();                              // ... but the crash drops the newest segment

        final Store restarted = open(eos(false));
        assertEquals(10L, persistedOffset(restarted, 0));
        assertNull(restarted.get(1, "b"));
        assertNull(restarted.committedOffset());
        restarted.close();
    }

    @Test
    public void shouldNotTrustOlderSegmentWhenDisablingTransactionalStoresAfterCrash() {
        final Store store = open(eos(true));
        store.put(0, "a");
        store.commit(1);
        store.put(1, "b");          // offset 2
        store.put(0, "late");       // offset 3
        assertThrows(IllegalStateException.class, () -> commitFailingInNewestSegment(store, 4));
        store.close();

        // transactional stores write no status marker, so the restarted store opens without error
        final Store restarted = open(eos(false));
        assertEquals(4L, persistedOffset(restarted, 0));
        assertNull(restarted.get(1, "b"));
        assertNull(restarted.committedOffset());
        restarted.close();
    }

    @Test
    public void shouldKeepDeleteOfLegacyKeyInOlderUpgradeModeSegment() throws RocksDBException {
        final Bytes legacyKey = WindowKeySchema.toStoreKeyBinary(Bytes.wrap("legacy".getBytes()), 0L, 0);
        final RocksDBSegmentedBytesStore legacy =
            new RocksDBSegmentedBytesStore("store", "scope", RETENTION, SEGMENT_INTERVAL, new WindowKeySchema());
        legacy.init(context(false, new Properties()), legacy);
        legacy.put(legacyKey, VALUE);
        legacy.commit(Map.of(CHANGELOG, 0L));
        legacy.close();

        // reopened with the timestamped format, segment 0 runs in upgrade mode (legacy and new column family)
        final TimestampedSegments segments = new TimestampedSegments("store", "scope", RETENTION, SEGMENT_INTERVAL);
        final AbstractRocksDBSegmentedBytesStore<TimestampedSegment> store =
            new AbstractRocksDBSegmentedBytesStore<>("store", RETENTION, new WindowKeySchema(), segments) { };
        store.init(context(true, new Properties()), store);
        store.put(WindowKeySchema.toStoreKeyBinary(Bytes.wrap("b".getBytes()), SEGMENT_INTERVAL, 0), VALUE);
        store.remove(legacyKey);    // offset 2: tombstones in both column families of segment 0
        store.commit(Map.of(CHANGELOG, 2L));
        final TimestampedSegment newest = segments.segments.get(1L);
        newest.dbAccessor.flush(newest.cfAccessor.dataColumnFamily(), newest.cfAccessor.offsetsColumnFamily());
        store.close();

        final RocksDBTimestampedSegmentedBytesStore restarted = new RocksDBTimestampedSegmentedBytesStore(
            "store", "scope", RETENTION, SEGMENT_INTERVAL, new WindowKeySchema());
        restarted.init(context(true, new Properties()), restarted);
        assertEquals(2L, restarted.committedOffset(CHANGELOG));
        assertNull(restarted.get(legacyKey));
        restarted.close();
    }
}
