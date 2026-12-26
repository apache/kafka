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

import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.metrics.KafkaMetric;
import org.apache.kafka.common.metrics.MetricConfig;
import org.apache.kafka.common.metrics.Metrics;
import org.apache.kafka.common.metrics.Sensor;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.common.utils.internals.LogContext;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.processor.internals.MockStreamsMetrics;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class ThreadCacheTest {
    final String namespace = "0.0-namespace";
    final String namespace1 = "0.1-namespace";
    final String namespace2 = "0.2-namespace";
    private final LogContext logContext = new LogContext("testCache ");
    private final byte[][] bytes = new byte[][]{{0}, {1}, {2}, {3}, {4}, {5}, {6}, {7}, {8}, {9}, {10}};
    private final byte[] rawKey = new byte[]{0};
    private final byte[] rawValue = new byte[]{0};

    @Test
    public void entryEqualityIgnoresRetainedRawRecordCharge() {
        final LRUCacheEntry retained = new LRUCacheEntry(bytes[0], new RecordHeaders(), true, 1L, 1L, 1, "", rawKey, rawValue);
        final LRUCacheEntry released = new LRUCacheEntry(bytes[0], new RecordHeaders(), true, 1L, 1L, 1, "", rawKey, rawValue);

        // The downstream sink cleared the context, but the cache has not yet released its retained charge.
        retained.context().freeRawRecord();
        released.freeRawRecord();

        assertEquals(rawKey.length + rawValue.length, retained.size() - released.size());
        assertEquals(retained, released);
    }

    @Test
    public void basicPutGet() {
        final List<KeyValue<String, String>> toInsert = Arrays.asList(
            new KeyValue<>("K1", "V1"),
            new KeyValue<>("K2", "V2"),
            new KeyValue<>("K3", "V3"),
            new KeyValue<>("K4", "V4"),
            new KeyValue<>("K5", "V5"));
        final KeyValue<String, String> kv = toInsert.get(0);
        final ThreadCache cache = new ThreadCache(logContext,
            toInsert.size() * memoryCacheEntrySize(kv.key.getBytes(), kv.value.getBytes(), "", rawKey.length, rawValue.length),
            new MockStreamsMetrics(new Metrics()));

        for (final KeyValue<String, String> kvToInsert : toInsert) {
            final Bytes key = Bytes.wrap(kvToInsert.key.getBytes());
            final byte[] value = kvToInsert.value.getBytes();
            cache.put(namespace, key, new LRUCacheEntry(value, new RecordHeaders(), true, 1L, 1L, 1, "", rawKey, rawValue));
        }

        for (final KeyValue<String, String> kvToInsert : toInsert) {
            final Bytes key = Bytes.wrap(kvToInsert.key.getBytes());
            final LRUCacheEntry entry = cache.get(namespace, key);
            assertTrue(entry.isDirty());
            assertEquals(new String(entry.value()), kvToInsert.value);
        }
        assertEquals(5, cache.gets());
        assertEquals(5, cache.puts());
        assertEquals(0, cache.evicts());
        assertEquals(0, cache.flushes());
    }

    private void checkOverheads(final double entryFactor,
                                final double systemFactor,
                                final long desiredCacheSize,
                                final int keySizeBytes,
                                final int valueSizeBytes) {
        final Runtime runtime = Runtime.getRuntime();
        final long numElements = desiredCacheSize / memoryCacheEntrySize(new byte[keySizeBytes], new byte[valueSizeBytes], "", rawKey.length, rawValue.length);

        System.gc();
        final long prevRuntimeMemory = runtime.totalMemory() - runtime.freeMemory();

        final ThreadCache cache = new ThreadCache(logContext, desiredCacheSize, new MockStreamsMetrics(new Metrics()));
        final long size = cache.sizeBytes();
        assertEquals(0, size);
        for (int i = 0; i < numElements; i++) {
            final String keyStr = "K" + i;
            final Bytes key = Bytes.wrap(keyStr.getBytes());
            final byte[] value = new byte[valueSizeBytes];
            cache.put(namespace, key, new LRUCacheEntry(value, new RecordHeaders(), true, 1L, 1L, 1, "", rawKey, rawValue));
        }


        System.gc();
        final double ceiling = desiredCacheSize + desiredCacheSize * entryFactor;
        final long usedRuntimeMemory = runtime.totalMemory() - runtime.freeMemory() - prevRuntimeMemory;
        assertTrue((double) cache.sizeBytes() <= ceiling);

        assertTrue(cache.sizeBytes() * systemFactor >= usedRuntimeMemory,
                "Used memory size " + usedRuntimeMemory + " greater than expected " + cache.sizeBytes() * systemFactor);
    }

    @Test
    public void cacheOverheadsSmallValues() {
        final Runtime runtime = Runtime.getRuntime();
        final double factor = 0.05;
        final double systemFactor = 3; // if I ask for a cache size of 10 MB, accept an overhead of 3x, i.e., 30 MBs might be allocated
        final long desiredCacheSize = Math.min(100 * 1024 * 1024L, runtime.maxMemory());
        final int keySizeBytes = 8;
        final int valueSizeBytes = 100;

        checkOverheads(factor, systemFactor, desiredCacheSize, keySizeBytes, valueSizeBytes);
    }

    @Test
    public void cacheOverheadsLargeValues() {
        final Runtime runtime = Runtime.getRuntime();
        final double factor = 0.05;
        final double systemFactor = 2; // if I ask for a cache size of 10 MB, accept an overhead of 2x, i.e., 20 MBs might be allocated
        final long desiredCacheSize = Math.min(100 * 1024 * 1024L, runtime.maxMemory());
        final int keySizeBytes = 8;
        final int valueSizeBytes = 1000;

        checkOverheads(factor, systemFactor, desiredCacheSize, keySizeBytes, valueSizeBytes);
    }


    static long memoryCacheEntrySize(final byte[] key,
                                     final byte[] value,
                                     final String topic,
                                     final int rawKeySize,
                                     final int rawValueSize) {
        return (long) rawKeySize + rawValueSize +
            value.length +
            1 + // isDirty
            8 + // timestamp
            8 + // offset
            4 +
            topic.length() +
            // LRU Node entries
            key.length +
            8 + // entry
            8 + // previous
            8; // next
    }

    @Test
    public void evict() {
        final List<KeyValue<String, String>> received = new ArrayList<>();
        final List<KeyValue<String, String>> expected = Collections.singletonList(
            new KeyValue<>("K1", "V1"));

        final List<KeyValue<String, String>> toInsert = Arrays.asList(
            new KeyValue<>("K1", "V1"),
            new KeyValue<>("K2", "V2"),
            new KeyValue<>("K3", "V3"),
            new KeyValue<>("K4", "V4"),
            new KeyValue<>("K5", "V5"));
        final KeyValue<String, String> kv = toInsert.get(0);
        final ThreadCache cache = new ThreadCache(logContext,
            memoryCacheEntrySize(kv.key.getBytes(), kv.value.getBytes(), "", rawKey.length, rawValue.length),
            new MockStreamsMetrics(new Metrics()));
        cache.addDirtyEntryFlushListener(namespace, dirty -> {
            for (final ThreadCache.DirtyEntry dirtyEntry : dirty) {
                received.add(new KeyValue<>(dirtyEntry.key().toString(), new String(dirtyEntry.newValue())));
            }
        });

        for (final KeyValue<String, String> kvToInsert : toInsert) {
            final Bytes key = Bytes.wrap(kvToInsert.key.getBytes());
            final byte[] value = kvToInsert.value.getBytes();
            cache.put(namespace, key, new LRUCacheEntry(value, new RecordHeaders(), true, 1, 1, 1, "", rawKey, rawValue));
        }

        for (int i = 0; i < expected.size(); i++) {
            final KeyValue<String, String> expectedRecord = expected.get(i);
            final KeyValue<String, String> actualRecord = received.get(i);
            assertEquals(expectedRecord, actualRecord);
        }
        assertEquals(4, cache.evicts());
    }

    @Test
    public void shouldDelete() {
        final ThreadCache cache = new ThreadCache(logContext, 10000L, new MockStreamsMetrics(new Metrics()));
        final Bytes key = Bytes.wrap(new byte[]{0});

        cache.put(namespace, key, dirtyEntry(key.get()));
        assertArrayEquals(key.get(), cache.delete(namespace, key).value());
        assertNull(cache.get(namespace, key));
    }

    @Test
    public void shouldNotFlushAfterDelete() {
        final Bytes key = Bytes.wrap(new byte[]{0});
        final ThreadCache cache = new ThreadCache(logContext, 10000L, new MockStreamsMetrics(new Metrics()));
        final List<ThreadCache.DirtyEntry> received = new ArrayList<>();
        cache.addDirtyEntryFlushListener(namespace, received::addAll);
        cache.put(namespace, key, dirtyEntry(key.get()));
        assertArrayEquals(key.get(), cache.delete(namespace, key).value());

        // flushing should have no further effect
        cache.flush(namespace);
        assertEquals(0, received.size());
        assertEquals(1, cache.flushes());
    }

    @Test
    public void shouldNotBlowUpOnNonExistentKeyWhenDeleting() {
        final Bytes key = Bytes.wrap(new byte[]{0});
        final ThreadCache cache = new ThreadCache(logContext, 10000L, new MockStreamsMetrics(new Metrics()));

        cache.put(namespace, key, dirtyEntry(key.get()));
        assertNull(cache.delete(namespace, Bytes.wrap(new byte[]{1})));
    }

    @Test
    public void shouldNotBlowUpOnNonExistentNamespaceWhenDeleting() {
        final ThreadCache cache = new ThreadCache(logContext, 10000L, new MockStreamsMetrics(new Metrics()));
        assertNull(cache.delete(namespace, Bytes.wrap(new byte[]{1})));
    }

    @Test
    public void shouldNotClashWithOverlappingNames() {
        final ThreadCache cache = new ThreadCache(logContext, 10000L, new MockStreamsMetrics(new Metrics()));
        final Bytes nameByte = Bytes.wrap(new byte[]{0});
        final Bytes name1Byte = Bytes.wrap(new byte[]{1});
        cache.put(namespace1, nameByte, dirtyEntry(nameByte.get()));
        cache.put(namespace2, nameByte, dirtyEntry(name1Byte.get()));

        assertArrayEquals(nameByte.get(), cache.get(namespace1, nameByte).value());
        assertArrayEquals(name1Byte.get(), cache.get(namespace2, nameByte).value());
    }

    private ThreadCache setupThreadCache(final int first, final int last, final long entrySize, final boolean reverse) {
        final ThreadCache cache = new ThreadCache(logContext, entrySize, new MockStreamsMetrics(new Metrics()));
        cache.addDirtyEntryFlushListener(namespace, dirty -> { });
        int index = first;
        while ((!reverse && index < last) || (reverse && index >= last)) {
            cache.put(namespace, Bytes.wrap(bytes[index]), dirtyEntry(bytes[index]));
            if (!reverse)
                index++;
            else
                index--;
        }
        return cache;
    }

    @Test
    public void shouldPeekNextKey() {
        final ThreadCache cache = setupThreadCache(0, 1, 10000L, false);
        final Bytes theByte = Bytes.wrap(new byte[]{0});
        final ThreadCache.MemoryLRUCacheBytesIterator iterator = cache.range(namespace, theByte, Bytes.wrap(new byte[]{1}));
        assertEquals(theByte, iterator.peekNextKey());
        assertEquals(theByte, iterator.peekNextKey());
    }

    @Test
    public void shouldPeekNextKeyReverseRange() {
        final ThreadCache cache = setupThreadCache(1, 1, 10000L, true);
        final Bytes theByte = Bytes.wrap(new byte[]{1});
        final ThreadCache.MemoryLRUCacheBytesIterator iterator = cache.reverseRange(namespace, Bytes.wrap(new byte[]{0}), theByte);
        assertEquals(theByte, iterator.peekNextKey());
        assertEquals(theByte, iterator.peekNextKey());
    }

    @Test
    public void shouldGetSameKeyAsPeekNext() {
        final ThreadCache cache = setupThreadCache(0, 1, 10000L, false);
        final Bytes theByte = Bytes.wrap(new byte[]{0});
        final ThreadCache.MemoryLRUCacheBytesIterator iterator = cache.range(namespace, theByte, Bytes.wrap(new byte[]{1}));
        final Bytes expectedKey = iterator.peekNextKey();
        final Bytes actualKey = iterator.next().key;
        assertEquals(expectedKey, actualKey);
    }

    @Test
    public void shouldGetSameKeyAsPeekNextReverseRange() {
        final ThreadCache cache = setupThreadCache(1, 1, 10000L, true);
        final Bytes theByte = Bytes.wrap(new byte[]{1});
        final ThreadCache.MemoryLRUCacheBytesIterator iterator = cache.reverseRange(namespace, Bytes.wrap(new byte[]{0}), theByte);
        final Bytes expectedKey = iterator.peekNextKey();
        final Bytes actualKey = iterator.next().key;
        assertEquals(expectedKey, actualKey);
    }

    private void shouldThrowIfNoPeekNextKey(final Supplier<ThreadCache.MemoryLRUCacheBytesIterator> methodUnderTest) {
        final ThreadCache.MemoryLRUCacheBytesIterator iterator = methodUnderTest.get();
        assertThrows(NoSuchElementException.class, iterator::peekNextKey);
    }

    @Test
    public void shouldThrowIfNoPeekNextKeyRange() {
        final ThreadCache cache = setupThreadCache(0, 0, 10000L, false);
        shouldThrowIfNoPeekNextKey(() -> cache.range(namespace, Bytes.wrap(new byte[]{0}), Bytes.wrap(new byte[]{1})));
    }

    @Test
    public void shouldThrowIfNoPeekNextKeyReverseRange() {
        final ThreadCache cache = setupThreadCache(-1, 0, 10000L, true);
        shouldThrowIfNoPeekNextKey(() -> cache.reverseRange(namespace, Bytes.wrap(new byte[]{0}), Bytes.wrap(new byte[]{1})));
    }

    @Test
    public void shouldReturnFalseIfNoNextKey() {
        final ThreadCache cache = setupThreadCache(0, 0, 10000L, false);
        final ThreadCache.MemoryLRUCacheBytesIterator iterator = cache.range(namespace, Bytes.wrap(new byte[]{0}), Bytes.wrap(new byte[]{1}));
        assertFalse(iterator.hasNext());
    }

    @Test
    public void shouldReturnFalseIfNoNextKeyReverseRange() {
        final ThreadCache cache = setupThreadCache(-1, 0, 10000L, true);
        final ThreadCache.MemoryLRUCacheBytesIterator iterator = cache.reverseRange(namespace, Bytes.wrap(new byte[]{0}), Bytes.wrap(new byte[]{1}));
        assertFalse(iterator.hasNext());
    }

    @Test
    public void shouldPeekAndIterateOverRange() {
        final ThreadCache cache = setupThreadCache(0, 10, 10000L, false);
        final ThreadCache.MemoryLRUCacheBytesIterator iterator = cache.range(namespace, Bytes.wrap(new byte[]{1}), Bytes.wrap(new byte[]{4}));
        int bytesIndex = 1;
        while (iterator.hasNext()) {
            final Bytes peekedKey = iterator.peekNextKey();
            final KeyValue<Bytes, LRUCacheEntry> next = iterator.next();
            assertArrayEquals(bytes[bytesIndex], peekedKey.get());
            assertArrayEquals(bytes[bytesIndex], next.key.get());
            bytesIndex++;
        }
        assertEquals(5, bytesIndex);
    }

    @Test
    public void shouldSkipToEntryWhenToInclusiveIsFalseInRange() {
        final ThreadCache cache = setupThreadCache(0, 10, 10000L, false);
        final ThreadCache.MemoryLRUCacheBytesIterator iterator = cache.range(namespace, Bytes.wrap(new byte[]{1}), Bytes.wrap(new byte[]{4}), false);
        int bytesIndex = 1;
        while (iterator.hasNext()) {
            final Bytes peekedKey = iterator.peekNextKey();
            final KeyValue<Bytes, LRUCacheEntry> next = iterator.next();
            assertArrayEquals(bytes[bytesIndex], peekedKey.get());
            assertArrayEquals(bytes[bytesIndex], next.key.get());
            bytesIndex++;
        }
        assertEquals(4, bytesIndex);
    }

    @Test
    public void shouldPeekAndIterateOverReverseRange() {
        final ThreadCache cache = setupThreadCache(10, 0, 10000L, true);
        final ThreadCache.MemoryLRUCacheBytesIterator iterator = cache.reverseRange(namespace, Bytes.wrap(new byte[]{1}), Bytes.wrap(new byte[]{4}));
        int bytesIndex = 4;
        while (iterator.hasNext()) {
            final Bytes peekedKey = iterator.peekNextKey();
            final KeyValue<Bytes, LRUCacheEntry> next = iterator.next();
            assertArrayEquals(bytes[bytesIndex], peekedKey.get());
            assertArrayEquals(bytes[bytesIndex], next.key.get());
            bytesIndex--;
        }
        assertEquals(0, bytesIndex);
    }

    @Test
    public void shouldSkipEntriesWhereValueHasBeenEvictedFromCache() {
        final long entrySize = memoryCacheEntrySize(new byte[1], new byte[1], "", rawKey.length, rawValue.length);
        final ThreadCache cache = setupThreadCache(0, 5, entrySize * 5L, false);
        assertEquals(5, cache.size());
        // should evict byte[] {0}
        cache.put(namespace, Bytes.wrap(new byte[]{6}), dirtyEntry(new byte[]{6}));
        final ThreadCache.MemoryLRUCacheBytesIterator range = cache.range(namespace, Bytes.wrap(new byte[]{0}), Bytes.wrap(new byte[]{5}));
        assertEquals(Bytes.wrap(new byte[]{1}), range.peekNextKey());
    }

    @Test
    public void shouldSkipEntriesWhereValueHasBeenEvictedFromCacheReverseRange() {
        final long entrySize = memoryCacheEntrySize(new byte[1], new byte[1], "", rawKey.length, rawValue.length);
        final ThreadCache cache = setupThreadCache(4, 0, entrySize * 5L, true);
        assertEquals(5, cache.size());
        // should evict byte[] {4}
        cache.put(namespace, Bytes.wrap(new byte[]{6}), dirtyEntry(new byte[]{6}));
        final ThreadCache.MemoryLRUCacheBytesIterator range = cache.reverseRange(namespace, Bytes.wrap(new byte[]{0}), Bytes.wrap(new byte[]{5}));
        assertEquals(Bytes.wrap(new byte[]{3}), range.peekNextKey());
    }

    @Test
    public void shouldFetchAllEntriesInCache() {
        final ThreadCache cache = setupThreadCache(0, 11, 10000L, false);
        final ThreadCache.MemoryLRUCacheBytesIterator iterator = cache.all(namespace);
        int bytesIndex = 0;
        while (iterator.hasNext()) {
            final Bytes peekedKey = iterator.peekNextKey();
            final KeyValue<Bytes, LRUCacheEntry> next = iterator.next();
            assertArrayEquals(bytes[bytesIndex], peekedKey.get());
            assertArrayEquals(bytes[bytesIndex], next.key.get());
            bytesIndex++;
        }
        assertEquals(11, bytesIndex);
    }

    @Test
    public void shouldFetchAllEntriesInCacheInReverseOrder() {
        final ThreadCache cache = setupThreadCache(10, 0, 10000L, true);
        final ThreadCache.MemoryLRUCacheBytesIterator iterator = cache.reverseAll(namespace);
        int bytesIndex = 10;
        while (iterator.hasNext()) {
            final Bytes peekedKey = iterator.peekNextKey();
            final KeyValue<Bytes, LRUCacheEntry> next = iterator.next();
            assertArrayEquals(bytes[bytesIndex], peekedKey.get());
            assertArrayEquals(bytes[bytesIndex], next.key.get());
            bytesIndex--;
        }
        assertEquals(-1, bytesIndex);
    }

    @Test
    public void shouldReturnAllUnevictedValuesFromCache() {
        final long entrySize = memoryCacheEntrySize(new byte[1], new byte[1], "", rawKey.length, rawValue.length);
        final ThreadCache cache = setupThreadCache(0, 5, entrySize * 5L, false);
        assertEquals(5, cache.size());
        // should evict byte[] {0}
        cache.put(namespace, Bytes.wrap(new byte[]{6}), dirtyEntry(new byte[]{6}));
        final ThreadCache.MemoryLRUCacheBytesIterator range = cache.all(namespace);
        assertEquals(Bytes.wrap(new byte[]{1}), range.peekNextKey());
    }

    @Test
    public void shouldReturnAllUnevictedValuesFromCacheInReverseOrder() {
        final long entrySize = memoryCacheEntrySize(new byte[1], new byte[1], "", rawKey.length, rawValue.length);
        final ThreadCache cache = setupThreadCache(4, 0, entrySize * 5L, true);
        assertEquals(5, cache.size());
        // should evict byte[] {4}
        cache.put(namespace, Bytes.wrap(new byte[]{6}), dirtyEntry(new byte[]{6}));
        final ThreadCache.MemoryLRUCacheBytesIterator range = cache.reverseAll(namespace);
        assertEquals(Bytes.wrap(new byte[]{6}), range.peekNextKey());
    }

    @Test
    public void shouldFlushDirtyEntriesForNamespace() {
        final ThreadCache cache = new ThreadCache(logContext, 100000, new MockStreamsMetrics(new Metrics()));
        final List<byte[]> received = new ArrayList<>();
        cache.addDirtyEntryFlushListener(namespace1, dirty -> {
            for (final ThreadCache.DirtyEntry dirtyEntry : dirty) {
                received.add(dirtyEntry.key().get());
            }
        });
        final List<byte[]> expected = Arrays.asList(new byte[]{0}, new byte[]{1}, new byte[]{2});
        for (final byte[] bytes : expected) {
            cache.put(namespace1, Bytes.wrap(bytes), dirtyEntry(bytes));
        }
        cache.put(namespace2, Bytes.wrap(new byte[]{4}), dirtyEntry(new byte[]{4}));

        cache.flush(namespace1);
        assertEquals(expected, received);
    }

    @Test
    public void shouldNotFlushCleanEntriesForNamespace() {
        final ThreadCache cache = new ThreadCache(logContext, 100000, new MockStreamsMetrics(new Metrics()));
        final List<byte[]> received = new ArrayList<>();
        cache.addDirtyEntryFlushListener(namespace1, dirty -> {
            for (final ThreadCache.DirtyEntry dirtyEntry : dirty) {
                received.add(dirtyEntry.key().get());
            }
        });
        final List<byte[]> toInsert =  Arrays.asList(new byte[]{0}, new byte[]{1}, new byte[]{2});
        for (final byte[] bytes : toInsert) {
            cache.put(namespace1, Bytes.wrap(bytes), cleanEntry(bytes));
        }
        cache.put(namespace2, Bytes.wrap(new byte[]{4}), cleanEntry(new byte[]{4}));

        cache.flush(namespace1);
        assertEquals(Collections.emptyList(), received);
    }


    private void shouldEvictImmediatelyIfCacheSizeIsZeroOrVerySmall(final ThreadCache cache) {
        final List<ThreadCache.DirtyEntry> received = new ArrayList<>();

        cache.addDirtyEntryFlushListener(namespace, received::addAll);
        cache.put(namespace, Bytes.wrap(new byte[]{0}), dirtyEntry(new byte[]{0}));
        assertEquals(1, received.size());

        // flushing should have no further effect
        cache.flush(namespace);
        assertEquals(1, received.size());
    }

    @Test
    public void shouldEvictImmediatelyIfCacheSizeIsVerySmall() {
        final ThreadCache cache = new ThreadCache(logContext, 1, new MockStreamsMetrics(new Metrics()));
        shouldEvictImmediatelyIfCacheSizeIsZeroOrVerySmall(cache);
    }

    @Test
    public void shouldEvictImmediatelyIfCacheSizeIsZero() {
        final ThreadCache cache = new ThreadCache(logContext, 0, new MockStreamsMetrics(new Metrics()));
        shouldEvictImmediatelyIfCacheSizeIsZeroOrVerySmall(cache);
    }

    @Test
    public void shouldEvictAfterPutAll() {
        final List<ThreadCache.DirtyEntry> received = new ArrayList<>();
        final ThreadCache cache = new ThreadCache(logContext, 1, new MockStreamsMetrics(new Metrics()));
        cache.addDirtyEntryFlushListener(namespace, received::addAll);

        cache.putAll(namespace, Arrays.asList(KeyValue.pair(Bytes.wrap(new byte[]{0}), dirtyEntry(new byte[]{5})),
            KeyValue.pair(Bytes.wrap(new byte[]{1}), dirtyEntry(new byte[]{6}))));

        assertEquals(2, cache.evicts());
        assertEquals(2, received.size());
    }

    @Test
    public void shouldPutAll() {
        final ThreadCache cache = new ThreadCache(logContext, 100000, new MockStreamsMetrics(new Metrics()));

        cache.putAll(namespace, Arrays.asList(KeyValue.pair(Bytes.wrap(new byte[]{0}), dirtyEntry(new byte[]{5})),
            KeyValue.pair(Bytes.wrap(new byte[]{1}), dirtyEntry(new byte[]{6}))));

        assertArrayEquals(new byte[]{5}, cache.get(namespace, Bytes.wrap(new byte[]{0})).value());
        assertArrayEquals(new byte[]{6}, cache.get(namespace, Bytes.wrap(new byte[]{1})).value());
    }

    @Test
    public void shouldNotForwardCleanEntryOnEviction() {
        final ThreadCache cache = new ThreadCache(logContext, 0, new MockStreamsMetrics(new Metrics()));
        final List<ThreadCache.DirtyEntry> received = new ArrayList<>();
        cache.addDirtyEntryFlushListener(namespace, received::addAll);
        cache.put(namespace, Bytes.wrap(new byte[]{1}), cleanEntry(new byte[]{0}));
        assertEquals(0, received.size());
    }
    @Test
    public void shouldPutIfAbsent() {
        final ThreadCache cache = new ThreadCache(logContext, 100000, new MockStreamsMetrics(new Metrics()));
        final Bytes key = Bytes.wrap(new byte[]{10});
        final byte[] value = {30};
        assertNull(cache.putIfAbsent(namespace, key, dirtyEntry(value)));
        assertArrayEquals(value, cache.putIfAbsent(namespace, key, dirtyEntry(new byte[]{8})).value());
        assertArrayEquals(value, cache.get(namespace, key).value());
    }

    @Test
    public void shouldEvictAfterPutIfAbsent() {
        final List<ThreadCache.DirtyEntry> received = new ArrayList<>();
        final ThreadCache cache = new ThreadCache(logContext, 1, new MockStreamsMetrics(new Metrics()));
        cache.addDirtyEntryFlushListener(namespace, received::addAll);

        cache.putIfAbsent(namespace, Bytes.wrap(new byte[]{0}), dirtyEntry(new byte[]{5}));
        cache.putIfAbsent(namespace, Bytes.wrap(new byte[]{1}), dirtyEntry(new byte[]{6}));
        cache.putIfAbsent(namespace, Bytes.wrap(new byte[]{1}), dirtyEntry(new byte[]{6}));

        assertEquals(3, cache.evicts());
        assertEquals(3, received.size());
    }

    @Test
    public void shouldNotLoopForEverWhenEvictingAndCurrentCacheIsEmpty() {
        final int maxCacheSizeInBytes = 100;
        final ThreadCache threadCache = new ThreadCache(logContext, maxCacheSizeInBytes, new MockStreamsMetrics(new Metrics()));
        // trigger a put into another cache on eviction from "name"
        threadCache.addDirtyEntryFlushListener(namespace, dirty -> {
            // put an item into an empty cache when the total cache size
            // is already > than maxCacheSizeBytes
            threadCache.put(namespace1, Bytes.wrap(new byte[]{0}), dirtyEntry(new byte[2]));
        });
        threadCache.addDirtyEntryFlushListener(namespace1, dirty -> { });
        threadCache.addDirtyEntryFlushListener(namespace2, dirty -> { });

        threadCache.put(namespace2, Bytes.wrap(new byte[]{1}), dirtyEntry(new byte[1]));
        threadCache.put(namespace, Bytes.wrap(new byte[]{1}), dirtyEntry(new byte[1]));
        // Put a large item such that when the eldest item is removed
        // cache sizeInBytes() > maxCacheSizeBytes
        final int remaining = (int) (maxCacheSizeInBytes - threadCache.sizeBytes());
        threadCache.put(namespace, Bytes.wrap(new byte[]{2}), dirtyEntry(new byte[remaining + 100]));
    }

    @Test
    public void shouldCleanupNamedCacheOnClose() {
        final ThreadCache cache = new ThreadCache(logContext, 100000, new MockStreamsMetrics(new Metrics()));
        cache.put(namespace1, Bytes.wrap(new byte[]{1}), cleanEntry(new byte[] {1}));
        cache.put(namespace2, Bytes.wrap(new byte[]{1}), cleanEntry(new byte[] {1}));
        assertEquals(2, cache.size());
        cache.close(namespace2);
        assertEquals(1, cache.size());
        assertNull(cache.get(namespace2, Bytes.wrap(new byte[]{1})));
    }

    @Test
    public void shouldReturnNullIfKeyIsNull() {
        final ThreadCache threadCache = new ThreadCache(logContext, 10, new MockStreamsMetrics(new Metrics()));
        threadCache.put(namespace, Bytes.wrap(new byte[]{1}), cleanEntry(new byte[] {1}));
        assertNull(threadCache.get(namespace, null));
    }

    @Test
    public void shouldCalculateSizeInBytes() {
        final ThreadCache cache = new ThreadCache(logContext, 100000, new MockStreamsMetrics(new Metrics()));
        final NamedCache.LRUNode node = new NamedCache.LRUNode(Bytes.wrap(new byte[]{1}), dirtyEntry(new byte[]{0}));
        cache.put(namespace1, Bytes.wrap(new byte[]{1}), cleanEntry(new byte[]{0}));
        assertEquals(cache.sizeBytes() + rawKey.length + rawValue.length, node.size());
    }

    @Test
    public void shouldResizeAndShrink() {
        final ThreadCache cache = new ThreadCache(logContext, 10000, new MockStreamsMetrics(new Metrics()));
        cache.put(namespace, Bytes.wrap(new byte[]{1}), cleanEntry(new byte[]{0}));
        cache.put(namespace, Bytes.wrap(new byte[]{2}), cleanEntry(new byte[]{0}));
        cache.put(namespace, Bytes.wrap(new byte[]{3}), cleanEntry(new byte[]{0}));
        assertEquals(141, cache.sizeBytes());
        cache.resize(100);
        assertEquals(94, cache.sizeBytes());
        cache.put(namespace1, Bytes.wrap(new byte[]{4}), cleanEntry(new byte[]{0}));
        assertEquals(94, cache.sizeBytes());
    }

    @Test
    public void shouldReportTaskTotalCacheSizeAcrossAllStoresOfTask() {
        final Metrics metrics = debugMetrics();
        final ThreadCache cache = new ThreadCache(logContext, 100000, new MockStreamsMetrics(metrics));
        final String task0StoreA = ThreadCache.nameSpaceFromTaskIdAndStore("0_0", "storeA");
        final String task0StoreB = ThreadCache.nameSpaceFromTaskIdAndStore("0_0", "storeB");
        final String task1StoreA = ThreadCache.nameSpaceFromTaskIdAndStore("0_1", "storeA");

        cache.put(task0StoreA, Bytes.wrap(new byte[]{1}), cleanEntry(new byte[]{0}));
        final long entrySize = cache.sizeBytes();
        cache.put(task0StoreA, Bytes.wrap(new byte[]{2}), cleanEntry(new byte[]{0}));
        cache.put(task0StoreA, Bytes.wrap(new byte[]{3}), cleanEntry(new byte[]{0}));
        cache.put(task0StoreB, Bytes.wrap(new byte[]{4}), cleanEntry(new byte[]{0}));
        cache.put(task1StoreA, Bytes.wrap(new byte[]{5}), cleanEntry(new byte[]{0}));

        assertEquals(4 * entrySize, taskCacheSizeBytes(metrics, "0_0"));
        assertEquals(entrySize, taskCacheSizeBytes(metrics, "0_1"));
    }

    @Test
    public void shouldRefundFlushedRawBytesFromOnlyTheOwningTaskTotal() {
        try (final Metrics metrics = debugMetrics()) {
            final ThreadCache cache = new ThreadCache(logContext, 100000, new MockStreamsMetrics(metrics));
            final String storeA = ThreadCache.nameSpaceFromTaskIdAndStore("0_0", "storeA");
            final String storeB = ThreadCache.nameSpaceFromTaskIdAndStore("0_0", "storeB");
            final String other = ThreadCache.nameSpaceFromTaskIdAndStore("0_1", "storeA");
            final Bytes key = Bytes.wrap(new byte[]{1});
            cache.addDirtyEntryFlushListener(storeA, dirty -> { });
            cache.put(storeA, key, dirtyEntry(new byte[]{0}));
            final long entrySize = cache.sizeBytes();
            cache.put(storeB, key, dirtyEntry(new byte[]{0}));
            cache.put(other, key, dirtyEntry(new byte[]{0}));

            cache.flush(storeA);

            final long refund = rawKey.length + rawValue.length;
            assertEquals(2 * entrySize - refund, taskCacheSizeBytes(metrics, "0_0"));
            assertEquals(entrySize, taskCacheSizeBytes(metrics, "0_1"));
            assertEquals(3 * entrySize - refund, cache.sizeBytes());
            cache.close(storeA);
            assertEquals(entrySize, taskCacheSizeBytes(metrics, "0_0"));
        }
    }

    @Test
    public void shouldAccountForEvictionEvenWhenFlushListenerThrows() {
        try (final Metrics metrics = debugMetrics()) {
            final ThreadCache cache = new ThreadCache(logContext, 1L, new MockStreamsMetrics(metrics));
            final String store = ThreadCache.nameSpaceFromTaskIdAndStore("0_0", "storeA");
            final Bytes key = Bytes.wrap(new byte[]{1});
            cache.addDirtyEntryFlushListener(store, dirty -> {
                throw new IllegalStateException("flush failed");
            });

            assertThrows(IllegalStateException.class, () -> cache.put(store, key, dirtyEntry(new byte[]{0})));
            assertNull(cache.get(store, key));
            assertEquals(0L, cache.sizeBytes());
            assertEquals(0L, taskCacheSizeBytes(metrics, "0_0"));
        }
    }

    @Test
    public void shouldUpdateTaskCacheSizeWhenCacheIsCleared() {
        final Metrics metrics = debugMetrics();
        final ThreadCache cache = new ThreadCache(logContext, 100000, new MockStreamsMetrics(metrics));
        final String storeA = ThreadCache.nameSpaceFromTaskIdAndStore("0_0", "storeA");
        final String storeB = ThreadCache.nameSpaceFromTaskIdAndStore("0_0", "storeB");

        cache.put(storeB, Bytes.wrap(new byte[]{1}), cleanEntry(new byte[]{0}));
        final long entrySize = cache.sizeBytes();
        cache.put(storeA, Bytes.wrap(new byte[]{2}), cleanEntry(new byte[]{0}));
        cache.put(storeA, Bytes.wrap(new byte[]{3}), cleanEntry(new byte[]{0}));

        // clear() is the path taken when a task is recycled
        cache.clear(storeA);

        assertEquals(entrySize, taskCacheSizeBytes(metrics, "0_0"));
    }

    @Test
    public void shouldUpdateTaskCacheSizeOnDeleteAndClose() {
        final Metrics metrics = debugMetrics();
        final ThreadCache cache = new ThreadCache(logContext, 100000, new MockStreamsMetrics(metrics));
        final String storeA = ThreadCache.nameSpaceFromTaskIdAndStore("0_0", "storeA");
        final String storeB = ThreadCache.nameSpaceFromTaskIdAndStore("0_0", "storeB");

        cache.put(storeB, Bytes.wrap(new byte[]{1}), cleanEntry(new byte[]{0}));
        final long entrySize = cache.sizeBytes();
        cache.put(storeA, Bytes.wrap(new byte[]{2}), cleanEntry(new byte[]{0}));
        cache.put(storeA, Bytes.wrap(new byte[]{3}), cleanEntry(new byte[]{0}));

        cache.delete(storeA, Bytes.wrap(new byte[]{2}));
        assertEquals(2 * entrySize, taskCacheSizeBytes(metrics, "0_0"));

        cache.close(storeB);
        assertEquals(entrySize, taskCacheSizeBytes(metrics, "0_0"));

        cache.close(storeA);
        assertEquals(0L, taskCacheSizeBytes(metrics, "0_0"));
    }

    @Test
    public void shouldReRegisterTaskCacheSizeMetricAfterTaskRecycle() {
        final Metrics metrics = debugMetrics();
        final MockStreamsMetrics streamsMetrics = new MockStreamsMetrics(metrics);
        final ThreadCache cache = new ThreadCache(logContext, 100000, streamsMetrics);
        final String storeA = ThreadCache.nameSpaceFromTaskIdAndStore("0_0", "storeA");
        final String storeB = ThreadCache.nameSpaceFromTaskIdAndStore("0_0", "storeB");
        cache.addDirtyEntryFlushListener(storeA, dirty -> { });
        cache.addDirtyEntryFlushListener(storeB, dirty -> { });

        cache.put(storeA, Bytes.wrap(new byte[]{1}), dirtyEntry(new byte[]{0}));
        final long entrySize = cache.sizeBytes();
        cache.put(storeB, Bytes.wrap(new byte[]{2}), dirtyEntry(new byte[]{0}));
        assertEquals(2 * entrySize, taskCacheSizeBytes(metrics, "0_0"));

        // task recycle: prepareRecycle() removes the task-level sensors, then the store caches are cleared
        streamsMetrics.removeAllTaskLevelSensors(Thread.currentThread().getName(), "0_0");
        cache.clear(storeA);
        cache.clear(storeB);
        assertEquals(0, cache.size());
        assertNull(cache.get(storeA, Bytes.wrap(new byte[]{1})));
        assertTrue(taskCacheSizeMetric(metrics, "0_0").isEmpty());

        // the recycled task re-registers its flush listeners before using the caches again
        cache.addDirtyEntryFlushListener(storeA, dirty -> { });
        cache.addDirtyEntryFlushListener(storeB, dirty -> { });
        cache.put(storeA, Bytes.wrap(new byte[]{3}), dirtyEntry(new byte[]{0}));
        cache.put(storeB, Bytes.wrap(new byte[]{4}), dirtyEntry(new byte[]{0}));

        assertEquals(2 * entrySize, taskCacheSizeBytes(metrics, "0_0"));
    }

    @Test
    public void shouldNotDoubleCountSizeWhenFlushListenerPutsIntoSameCache() {
        final Metrics metrics = debugMetrics();
        final ThreadCache cache = new ThreadCache(logContext, 100000, new MockStreamsMetrics(metrics));
        final String storeA = ThreadCache.nameSpaceFromTaskIdAndStore("0_0", "storeA");
        final AtomicBoolean listenerPut = new AtomicBoolean();
        cache.addDirtyEntryFlushListener(storeA, dirty -> {
            if (listenerPut.compareAndSet(false, true)) {
                cache.put(storeA, Bytes.wrap(new byte[]{2}), dirtyEntry(new byte[]{0}));
            }
        });

        cache.put(storeA, Bytes.wrap(new byte[]{1}), dirtyEntry(new byte[]{0}));
        final long entrySize = cache.sizeBytes();

        cache.flush(storeA);

        assertTrue(listenerPut.get());
        assertEquals(2, cache.size());
        assertEquals(2 * entrySize - rawKey.length - rawValue.length, cache.sizeBytes());
        assertEquals(2 * entrySize - rawKey.length - rawValue.length, taskCacheSizeBytes(metrics, "0_0"));
    }

    @Test
    public void shouldNotDoubleCountSizeWhenEvictionListenerPutsIntoSameCache() {
        final long entrySize = dirtyEntrySizeBytes();
        final Metrics metrics = debugMetrics();
        // room for two entries, so a third put evicts
        final ThreadCache cache = new ThreadCache(logContext, 2 * entrySize + entrySize / 2, new MockStreamsMetrics(metrics));
        final String storeA = ThreadCache.nameSpaceFromTaskIdAndStore("0_0", "storeA");
        final AtomicBoolean listenerPut = new AtomicBoolean();
        cache.addDirtyEntryFlushListener(storeA, dirty -> {
            if (listenerPut.compareAndSet(false, true)) {
                cache.put(storeA, Bytes.wrap(new byte[]{4}), dirtyEntry(new byte[]{0}));
            }
        });

        cache.put(storeA, Bytes.wrap(new byte[]{1}), dirtyEntry(new byte[]{0}));
        cache.put(storeA, Bytes.wrap(new byte[]{2}), dirtyEntry(new byte[]{0}));
        // evicts dirty key 1, whose flush listener puts key 4, which in turn evicts key 2
        cache.put(storeA, Bytes.wrap(new byte[]{3}), dirtyEntry(new byte[]{0}));

        assertTrue(listenerPut.get());
        assertEquals(2, cache.size());
        assertEquals(2 * entrySize - rawKey.length - rawValue.length, cache.sizeBytes());
        assertEquals(2 * entrySize - rawKey.length - rawValue.length, taskCacheSizeBytes(metrics, "0_0"));
    }

    /**
     * Size of one single-byte-key entry as created by these tests, measured on a cache that never evicts,
     * so tests can size a cache to hold an exact number of entries.
     */
    private long dirtyEntrySizeBytes() {
        final ThreadCache probe = new ThreadCache(logContext, 100000, new MockStreamsMetrics(new Metrics()));
        probe.put("0_0-probe", Bytes.wrap(new byte[]{1}), dirtyEntry(new byte[]{0}));
        return probe.sizeBytes();
    }

    /**
     * {@code cache-size-bytes-total} is a DEBUG-level metric, so caches under test must use metrics
     * recording at DEBUG, otherwise the sensor never records and the metric stays at 0.
     */
    private static Metrics debugMetrics() {
        return new Metrics(new MetricConfig().recordLevel(Sensor.RecordingLevel.DEBUG));
    }

    private static long taskCacheSizeBytes(final Metrics metrics, final String taskId) {
        return ((Double) taskCacheSizeMetric(metrics, taskId).orElseThrow().metricValue()).longValue();
    }

    private static Optional<KafkaMetric> taskCacheSizeMetric(final Metrics metrics, final String taskId) {
        return metrics.metrics().entrySet().stream()
            .filter(e -> e.getKey().name().equals("cache-size-bytes-total"))
            .filter(e -> taskId.equals(e.getKey().tags().get("task-id")))
            .map(Map.Entry::getValue)
            .findFirst();
    }

    private LRUCacheEntry dirtyEntry(final byte[] key) {
        return new LRUCacheEntry(key, new RecordHeaders(), true, -1, -1, -1, "", rawKey, rawValue);
    }

    private LRUCacheEntry cleanEntry(final byte[] key) {
        return new LRUCacheEntry(key);
    }


}
