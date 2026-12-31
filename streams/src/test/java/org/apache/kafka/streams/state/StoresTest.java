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
package org.apache.kafka.streams.state;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.processor.StateStore;
import org.apache.kafka.streams.state.internals.InMemoryKeyValueStore;
import org.apache.kafka.streams.state.internals.MemoryNavigableLRUCache;
import org.apache.kafka.streams.state.internals.MeteredVersionedKeyValueStoreWithHeaders;
import org.apache.kafka.streams.state.internals.RocksDBSegmentedBytesStore;
import org.apache.kafka.streams.state.internals.RocksDBSessionStore;
import org.apache.kafka.streams.state.internals.RocksDBStore;
import org.apache.kafka.streams.state.internals.RocksDBTimestampedSegmentedBytesStore;
import org.apache.kafka.streams.state.internals.RocksDBTimestampedStore;
import org.apache.kafka.streams.state.internals.RocksDBWindowStore;
import org.apache.kafka.streams.state.internals.RocksDbVersionedKeyValueBytesStoreSupplier;
import org.apache.kafka.streams.state.internals.WrappedStateStore;

import org.junit.jupiter.api.Test;

import static java.time.Duration.ZERO;
import static java.time.Duration.ofMillis;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class StoresTest {

    @Test
    public void shouldThrowIfPersistentKeyValueStoreStoreNameIsNull() {
        final Exception e = assertThrows(NullPointerException.class, () -> Stores.persistentKeyValueStore(null));
        assertEquals("name cannot be null", e.getMessage());
    }

    @Test
    public void shouldThrowIfPersistentTimestampedKeyValueStoreStoreNameIsNull() {
        final Exception e = assertThrows(NullPointerException.class, () -> Stores.persistentTimestampedKeyValueStore(null));
        assertEquals("name cannot be null", e.getMessage());
    }

    @Test
    public void shouldThrowIfPersistentVersionedKeyValueStoreStoreNameIsNull() {
        Exception e = assertThrows(NullPointerException.class, () -> Stores.persistentVersionedKeyValueStore(null, ZERO));
        assertEquals("name cannot be null", e.getMessage());

        e = assertThrows(NullPointerException.class, () -> Stores.persistentVersionedKeyValueStore(null, ZERO, ofMillis(1)));
        assertEquals("name cannot be null", e.getMessage());
    }

    @Test
    public void shouldThrowIfPersistentVersionedKeyValueStoreHistoryRetentionIsNegative() {
        Exception e = assertThrows(IllegalArgumentException.class, () -> Stores.persistentVersionedKeyValueStore("anyName", ofMillis(-1)));
        assertEquals("historyRetention cannot be negative", e.getMessage());

        e = assertThrows(IllegalArgumentException.class, () -> Stores.persistentVersionedKeyValueStore("anyName", ofMillis(-1), ofMillis(1)));
        assertEquals("historyRetention cannot be negative", e.getMessage());
    }

    @Test
    public void shouldThrowIfPersistentVersionedKeyValueStoreSegmentIntervalIsZeroOrNegative() {
        Exception e = assertThrows(IllegalArgumentException.class, () -> Stores.persistentVersionedKeyValueStore("anyName", ZERO, ZERO));
        assertEquals("segmentInterval cannot be zero or negative", e.getMessage());

        e = assertThrows(IllegalArgumentException.class, () -> Stores.persistentVersionedKeyValueStore("anyName", ZERO, ofMillis(-1)));
        assertEquals("segmentInterval cannot be zero or negative", e.getMessage());
    }

    @Test
    public void shouldThrowIfIMemoryKeyValueStoreStoreNameIsNull() {
        final Exception e = assertThrows(NullPointerException.class, () -> Stores.inMemoryKeyValueStore(null));
        assertEquals("name cannot be null", e.getMessage());
    }

    @Test
    public void shouldThrowIfILruMapStoreNameIsNull() {
        final Exception e = assertThrows(NullPointerException.class, () -> Stores.lruMap(null, 0));
        assertEquals("name cannot be null", e.getMessage());
    }

    @Test
    public void shouldThrowIfILruMapStoreCapacityIsNegative() {
        final Exception e = assertThrows(IllegalArgumentException.class, () -> Stores.lruMap("anyName", -1));
        assertEquals("maxCacheSize cannot be negative", e.getMessage());
    }

    @Test
    public void shouldThrowIfIPersistentWindowStoreStoreNameIsNull() {
        final Exception e = assertThrows(NullPointerException.class, () -> Stores.persistentWindowStore(null, ZERO, ZERO, false));
        assertEquals("name cannot be null", e.getMessage());
    }

    @Test
    public void shouldThrowIfIPersistentTimestampedWindowStoreStoreNameIsNull() {
        final Exception e = assertThrows(NullPointerException.class, () -> Stores.persistentTimestampedWindowStore(null, ZERO, ZERO, false));
        assertEquals("name cannot be null", e.getMessage());
    }

    @Test
    public void shouldThrowIfIPersistentWindowStoreRetentionPeriodIsNegative() {
        final Exception e = assertThrows(IllegalArgumentException.class, () -> Stores.persistentWindowStore("anyName", ofMillis(-1L), ZERO, false));
        assertEquals("retentionPeriod cannot be negative", e.getMessage());
    }

    @Test
    public void shouldThrowIfIPersistentTimestampedWindowStoreRetentionPeriodIsNegative() {
        final Exception e = assertThrows(IllegalArgumentException.class, () -> Stores.persistentTimestampedWindowStore("anyName", ofMillis(-1L), ZERO, false));
        assertEquals("retentionPeriod cannot be negative", e.getMessage());
    }

    @Test
    public void shouldThrowIfIPersistentWindowStoreIfWindowSizeIsNegative() {
        final Exception e = assertThrows(IllegalArgumentException.class, () -> Stores.persistentWindowStore("anyName", ofMillis(0L), ofMillis(-1L), false));
        assertEquals("windowSize cannot be negative", e.getMessage());
    }

    @Test
    public void shouldThrowIfIPersistentTimestampedWindowStoreIfWindowSizeIsNegative() {
        final Exception e = assertThrows(IllegalArgumentException.class, () -> Stores.persistentTimestampedWindowStore("anyName", ofMillis(0L), ofMillis(-1L), false));
        assertEquals("windowSize cannot be negative", e.getMessage());
    }

    @Test
    public void shouldThrowIfIPersistentSessionStoreStoreNameIsNull() {
        final Exception e = assertThrows(NullPointerException.class, () -> Stores.persistentSessionStore(null, ofMillis(0)));
        assertEquals("name cannot be null", e.getMessage());
    }

    @Test
    public void shouldThrowIfIPersistentSessionStoreRetentionPeriodIsNegative() {
        final Exception e = assertThrows(IllegalArgumentException.class, () -> Stores.persistentSessionStore("anyName", ofMillis(-1)));
        assertEquals("retentionPeriod cannot be negative", e.getMessage());
    }

    @Test
    public void shouldThrowIfSupplierIsNullForWindowStoreBuilder() {
        final Exception e = assertThrows(NullPointerException.class, () -> Stores.windowStoreBuilder(null, Serdes.ByteArray(), Serdes.ByteArray()));
        assertEquals("supplier cannot be null", e.getMessage());
    }

    @Test
    public void shouldThrowIfSupplierIsNullForKeyValueStoreBuilder() {
        final Exception e = assertThrows(NullPointerException.class, () -> Stores.keyValueStoreBuilder(null, Serdes.ByteArray(), Serdes.ByteArray()));
        assertEquals("supplier cannot be null", e.getMessage());
    }

    @Test
    public void shouldThrowIfSupplierIsNullForVersionedKeyValueStoreBuilder() {
        final Exception e = assertThrows(NullPointerException.class, () -> Stores.versionedKeyValueStoreBuilder(null, Serdes.ByteArray(), Serdes.ByteArray()));
        assertEquals("supplier cannot be null", e.getMessage());
    }

    @Test
    public void shouldThrowIfSupplierIsNullForSessionStoreBuilder() {
        final Exception e = assertThrows(NullPointerException.class, () -> Stores.sessionStoreBuilder(null, Serdes.ByteArray(), Serdes.ByteArray()));
        assertEquals("supplier cannot be null", e.getMessage());
    }

    @Test
    public void shouldCreateInMemoryKeyValueStore() {
        assertInstanceOf(InMemoryKeyValueStore.class, Stores.inMemoryKeyValueStore("memory").get());
    }

    @Test
    public void shouldCreateMemoryNavigableCache() {
        assertInstanceOf(MemoryNavigableLRUCache.class, Stores.lruMap("map", 10).get());
    }

    @Test
    public void shouldCreateRocksDbStore() {
        final KeyValueStore<Bytes, byte[]> store = Stores.persistentKeyValueStore("store").get();
        assertInstanceOf(RocksDBStore.class, store);
        assertFalse(store instanceof RocksDBTimestampedStore);
    }

    @Test
    public void shouldCreateRocksDbTimestampedStore() {
        assertInstanceOf(RocksDBTimestampedStore.class, Stores.persistentTimestampedKeyValueStore("store").get());
    }

    @Test
    public void shouldCreateRocksDbVersionedStore() {
        final KeyValueStore<Bytes, byte[]> store = Stores.persistentVersionedKeyValueStore("store", ofMillis(1)).get();
        assertInstanceOf(VersionedBytesStore.class, store);
        assertTrue(store.persistent());
    }

    @Test
    public void shouldCreateRocksDbWindowStore() {
        final WindowStore<Bytes, byte[]> store = Stores.persistentWindowStore("store", ofMillis(1L), ofMillis(1L), false).get();
        final StateStore wrapped = ((WrappedStateStore) store).wrapped();
        assertInstanceOf(RocksDBWindowStore.class, store);
        assertInstanceOf(RocksDBSegmentedBytesStore.class, wrapped);
        assertFalse(wrapped instanceof RocksDBTimestampedSegmentedBytesStore);
    }

    @Test
    public void shouldCreateRocksDbTimestampedWindowStore() {
        final WindowStore<Bytes, byte[]> store = Stores.persistentTimestampedWindowStore("store", ofMillis(1L), ofMillis(1L), false).get();
        final StateStore wrapped = ((WrappedStateStore) store).wrapped();
        assertInstanceOf(RocksDBWindowStore.class, store);
        assertInstanceOf(RocksDBTimestampedSegmentedBytesStore.class, wrapped);
    }

    @Test
    public void shouldCreateRocksDbSessionStore() {
        assertInstanceOf(RocksDBSessionStore.class, Stores.persistentSessionStore("store", ofMillis(1)).get());
    }

    @Test
    public void shouldBuildKeyValueStore() {
        final KeyValueStore<String, String> store = Stores.keyValueStoreBuilder(
            Stores.persistentKeyValueStore("name"),
            Serdes.String(),
            Serdes.String()
        ).build();
        assertNotNull(store);
    }

    @Test
    public void shouldBuildTimestampedKeyValueStore() {
        final TimestampedKeyValueStore<String, String> store = Stores.timestampedKeyValueStoreBuilder(
            Stores.persistentTimestampedKeyValueStore("name"),
            Serdes.String(),
            Serdes.String()
        ).build();
        assertNotNull(store);
    }

    @Test
    public void shouldBuildTimestampedKeyValueStoreThatWrapsKeyValueStore() {
        final TimestampedKeyValueStore<String, String> store = Stores.timestampedKeyValueStoreBuilder(
            Stores.persistentKeyValueStore("name"),
            Serdes.String(),
            Serdes.String()
        ).build();
        assertNotNull(store);
    }

    @Test
    public void shouldBuildTimestampedKeyValueStoreThatWrapsInMemoryKeyValueStore() {
        final TimestampedKeyValueStore<String, String> store = Stores.timestampedKeyValueStoreBuilder(
            Stores.inMemoryKeyValueStore("name"),
            Serdes.String(),
            Serdes.String()
        ).withLoggingDisabled().withCachingDisabled().build();
        assertNotNull(store);
        assertInstanceOf(TimestampedBytesStore.class, ((WrappedStateStore) store).wrapped());
    }

    @Test
    public void shouldBuildVersionedKeyValueStore() {
        final VersionedKeyValueStore<String, String> store = Stores.versionedKeyValueStoreBuilder(
            Stores.persistentVersionedKeyValueStore("name", ofMillis(1)),
            Serdes.String(),
            Serdes.String()
        ).build();
        assertNotNull(store);
    }

    @Test
    public void shouldBuildWindowStore() {
        final WindowStore<String, String> store = Stores.windowStoreBuilder(
            Stores.persistentWindowStore("store", ofMillis(3L), ofMillis(3L), true),
            Serdes.String(),
            Serdes.String()
        ).build();
        assertNotNull(store);
    }

    @Test
    public void shouldBuildTimestampedWindowStore() {
        final TimestampedWindowStore<String, String> store = Stores.timestampedWindowStoreBuilder(
            Stores.persistentTimestampedWindowStore("store", ofMillis(3L), ofMillis(3L), true),
            Serdes.String(),
            Serdes.String()
        ).build();
        assertNotNull(store);
    }

    @Test
    public void shouldBuildTimestampedWindowStoreThatWrapsWindowStore() {
        final TimestampedWindowStore<String, String> store = Stores.timestampedWindowStoreBuilder(
            Stores.persistentWindowStore("store", ofMillis(3L), ofMillis(3L), true),
            Serdes.String(),
            Serdes.String()
        ).build();
        assertNotNull(store);
    }

    @Test
    public void shouldBuildTimestampedWindowStoreThatWrapsInMemoryWindowStore() {
        final TimestampedWindowStore<String, String> store = Stores.timestampedWindowStoreBuilder(
            Stores.inMemoryWindowStore("store", ofMillis(3L), ofMillis(3L), true),
            Serdes.String(),
            Serdes.String()
        ).withLoggingDisabled().withCachingDisabled().build();
        assertNotNull(store);
        assertInstanceOf(TimestampedBytesStore.class, ((WrappedStateStore) store).wrapped());
    }

    @Test
    public void shouldBuildSessionStore() {
        final SessionStore<String, String> store = Stores.sessionStoreBuilder(
            Stores.persistentSessionStore("name", ofMillis(10)),
            Serdes.String(),
            Serdes.String()
        ).build();
        assertNotNull(store);
    }

    @Test
    public void shouldThrowIfPersistentTimestampedKeyValueStoreWithHeadersNameIsNull() {
        final Exception e = assertThrows(NullPointerException.class,
            () -> Stores.persistentTimestampedKeyValueStoreWithHeaders(null));
        assertEquals("name cannot be null", e.getMessage());
    }

    @Test
    public void shouldThrowIfPersistentTimestampedWindowStoreWithHeadersNameIsNull() {
        final Exception e = assertThrows(NullPointerException.class,
            () -> Stores.persistentTimestampedWindowStoreWithHeaders(null, ZERO, ZERO, false));
        assertEquals("name cannot be null", e.getMessage());
    }

    @Test
    public void shouldThrowIfPersistentTimestampedWindowStoreWithHeadersRetentionPeriodIsNegative() {
        final Exception e = assertThrows(IllegalArgumentException.class,
            () -> Stores.persistentTimestampedWindowStoreWithHeaders("anyName", ofMillis(-1L), ZERO, false));
        assertEquals("retentionPeriod cannot be negative", e.getMessage());
    }

    @Test
    public void shouldThrowIfPersistentTimestampedWindowStoreWithHeadersWindowSizeIsNegative() {
        final Exception e = assertThrows(IllegalArgumentException.class,
            () -> Stores.persistentTimestampedWindowStoreWithHeaders("anyName", ofMillis(0L), ofMillis(-1L), false));
        assertEquals("windowSize cannot be negative", e.getMessage());
    }

    @Test
    public void shouldThrowIfPersistentSessionStoreWithHeadersNameIsNull() {
        final Exception e = assertThrows(NullPointerException.class,
            () -> Stores.persistentSessionStoreWithHeaders(null, ofMillis(0)));
        assertEquals("name cannot be null", e.getMessage());
    }

    @Test
    public void shouldThrowIfPersistentSessionStoreWithHeadersRetentionPeriodIsNegative() {
        final Exception e = assertThrows(IllegalArgumentException.class,
            () -> Stores.persistentSessionStoreWithHeaders("anyName", ofMillis(-1)));
        assertEquals("retentionPeriod cannot be negative", e.getMessage());
    }

    @Test
    public void shouldThrowIfSupplierIsNullForTimestampedKeyValueStoreWithHeadersBuilder() {
        final Exception e = assertThrows(NullPointerException.class,
            () -> Stores.timestampedKeyValueStoreWithHeadersBuilder(null, Serdes.String(), Serdes.String()));
        assertEquals("supplier cannot be null", e.getMessage());
    }

    @Test
    public void shouldThrowIfSupplierIsNullForTimestampedWindowStoreWithHeadersBuilder() {
        final Exception e = assertThrows(NullPointerException.class,
            () -> Stores.timestampedWindowStoreWithHeadersBuilder(null, Serdes.String(), Serdes.String()));
        assertEquals("supplier cannot be null", e.getMessage());
    }

    @Test
    public void shouldThrowIfSupplierIsNullForSessionStoreWithHeadersBuilder() {
        final Exception e = assertThrows(NullPointerException.class,
            () -> Stores.sessionStoreWithHeadersBuilder(null, Serdes.String(), Serdes.String()));
        assertEquals("supplier cannot be null", e.getMessage());
    }

    @Test
    public void shouldThrowIfPersistentVersionedKeyValueStoreWithHeadersStoreNameIsNull() {
        Exception e = assertThrows(NullPointerException.class, () -> Stores.persistentVersionedKeyValueStoreWithHeaders(null, ZERO));
        assertEquals("name cannot be null", e.getMessage());

        e = assertThrows(NullPointerException.class, () -> Stores.persistentVersionedKeyValueStoreWithHeaders(null, ZERO, ofMillis(1)));
        assertEquals("name cannot be null", e.getMessage());
    }

    @Test
    public void shouldThrowIfPersistentVersionedKeyValueStoreWithHeadersHistoryRetentionIsNegative() {
        Exception e = assertThrows(IllegalArgumentException.class, () -> Stores.persistentVersionedKeyValueStoreWithHeaders("anyName", ofMillis(-1)));
        assertEquals("historyRetention cannot be negative", e.getMessage());

        e = assertThrows(IllegalArgumentException.class, () -> Stores.persistentVersionedKeyValueStoreWithHeaders("anyName", ofMillis(-1), ofMillis(1)));
        assertEquals("historyRetention cannot be negative", e.getMessage());
    }

    @Test
    public void shouldThrowIfPersistentVersionedKeyValueStoreWithHeadersSegmentIntervalIsZeroOrNegative() {
        Exception e = assertThrows(IllegalArgumentException.class, () -> Stores.persistentVersionedKeyValueStoreWithHeaders("anyName", ZERO, ZERO));
        assertEquals("segmentInterval cannot be zero or negative", e.getMessage());

        e = assertThrows(IllegalArgumentException.class, () -> Stores.persistentVersionedKeyValueStoreWithHeaders("anyName", ZERO, ofMillis(-1)));
        assertEquals("segmentInterval cannot be zero or negative", e.getMessage());
    }

    @Test
    public void shouldThrowIfSupplierIsNullForVersionedKeyValueStoreWithHeadersBuilder() {
        final Exception e = assertThrows(NullPointerException.class,
            () -> Stores.versionedKeyValueStoreWithHeadersBuilder(null, Serdes.String(), Serdes.String()));
        assertEquals("supplier cannot be null", e.getMessage());
    }

    @Test
    public void shouldCreatePersistentVersionedKeyValueStoreWithHeadersSupplier() {
        final VersionedBytesStoreSupplier supplier = Stores.persistentVersionedKeyValueStoreWithHeaders("store", ofMillis(100L));
        assertEquals("store", supplier.name());
        assertEquals("rocksdb", supplier.metricsScope());
        assertEquals(100L, supplier.historyRetentionMs());
        assertInstanceOf(HeadersBytesStoreSupplier.class, supplier);
        final KeyValueStore<Bytes, byte[]> store = supplier.get();
        assertInstanceOf(VersionedBytesStore.class, store);
        assertInstanceOf(HeadersBytesStore.class, store);
        assertTrue(store.persistent());
    }

    @Test
    public void shouldCreatePersistentVersionedKeyValueStoreWithHeadersSupplierWithSegmentInterval() {
        final VersionedBytesStoreSupplier supplier =
            Stores.persistentVersionedKeyValueStoreWithHeaders("store", ofMillis(100L), ofMillis(10L));
        assertEquals(100L, supplier.historyRetentionMs());
        assertEquals(10L, ((RocksDbVersionedKeyValueBytesStoreSupplier) supplier).segmentIntervalMs());
        assertInstanceOf(HeadersBytesStore.class, supplier.get());
    }

    @Test
    public void shouldBuildVersionedKeyValueStoreWithHeaders() {
        final VersionedKeyValueStoreWithHeaders<String, String> store = Stores.versionedKeyValueStoreWithHeadersBuilder(
            Stores.persistentVersionedKeyValueStoreWithHeaders("name", ofMillis(1)),
            Serdes.String(),
            Serdes.String()
        ).build();
        assertInstanceOf(MeteredVersionedKeyValueStoreWithHeaders.class, store);
    }

    @Test
    public void shouldCreatePersistentTimestampedKeyValueStoreWithHeadersSupplier() {
        final KeyValueBytesStoreSupplier supplier = Stores.persistentTimestampedKeyValueStoreWithHeaders("store");
        assertEquals("store", supplier.name());
        assertEquals("rocksdb", supplier.metricsScope());
        assertNotNull(supplier.get());
        assertTrue(supplier.get().persistent());
    }

    @Test
    public void shouldCreatePersistentTimestampedWindowStoreWithHeadersSupplier() {
        final WindowBytesStoreSupplier supplier =
            Stores.persistentTimestampedWindowStoreWithHeaders("store", ofMillis(10L), ofMillis(5L), false);
        assertEquals("store", supplier.name());
        assertEquals(5L, supplier.windowSize());
        assertEquals(10L, supplier.retentionPeriod());
        assertFalse(supplier.retainDuplicates());
        assertNotNull(supplier.get());
        assertTrue(supplier.get().persistent());
    }

    @Test
    public void shouldCreatePersistentSessionStoreWithHeadersSupplier() {
        final SessionBytesStoreSupplier supplier =
            Stores.persistentSessionStoreWithHeaders("store", ofMillis(100L));
        assertEquals("store", supplier.name());
        assertEquals("rocksdb-session", supplier.metricsScope());
        assertEquals(100L, supplier.retentionPeriod());
        assertNotNull(supplier.get());
        assertTrue(supplier.get().persistent());
    }

    @Test
    public void shouldBuildTimestampedKeyValueStoreWithHeaders() {
        final TimestampedKeyValueStoreWithHeaders<String, String> store =
            Stores.timestampedKeyValueStoreWithHeadersBuilder(
                Stores.inMemoryKeyValueStore("name"),
                Serdes.String(),
                Serdes.String()
            ).withLoggingDisabled().build();
        assertNotNull(store);
    }

    @Test
    public void shouldBuildTimestampedWindowStoreWithHeaders() {
        final TimestampedWindowStoreWithHeaders<String, String> store =
            Stores.timestampedWindowStoreWithHeadersBuilder(
                Stores.inMemoryWindowStore("store", ofMillis(10L), ofMillis(5L), false),
                Serdes.String(),
                Serdes.String()
            ).withLoggingDisabled().build();
        assertNotNull(store);
    }

    @Test
    public void shouldBuildSessionStoreWithHeaders() {
        final SessionStoreWithHeaders<String, String> store =
            Stores.sessionStoreWithHeadersBuilder(
                Stores.inMemorySessionStore("name", ofMillis(100L)),
                Serdes.String(),
                Serdes.String()
            ).withLoggingDisabled().build();
        assertNotNull(store);
    }
}
