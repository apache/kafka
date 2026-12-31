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

import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.metrics.Metrics;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.common.utils.MockTime;
import org.apache.kafka.common.utils.internals.LogContext;
import org.apache.kafka.streams.processor.StateStore;
import org.apache.kafka.streams.processor.internals.MockStreamsMetrics;
import org.apache.kafka.streams.processor.internals.ProcessorRecordContext;
import org.apache.kafka.streams.state.HeadersBytesStore;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.streams.state.Stores;
import org.apache.kafka.streams.state.ValueTimestampHeaders;
import org.apache.kafka.streams.state.VersionedBytesStore;
import org.apache.kafka.streams.state.VersionedBytesStoreSupplier;
import org.apache.kafka.streams.state.VersionedKeyValueStoreWithHeaders;
import org.apache.kafka.streams.state.VersionedRecordWithHeaders;
import org.apache.kafka.test.InternalMockProcessorContext;
import org.apache.kafka.test.MockRecordCollector;
import org.apache.kafka.test.TestUtils;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;

@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.STRICT_STUBS)
public class VersionedKeyValueStoreWithHeadersBuilderTest {

    private static final String STORE_NAME = "versioned-store-with-headers";
    private static final String METRICS_SCOPE = "metrics-scope";
    private static final long HISTORY_RETENTION = 1000L;

    @Mock
    private VersionedBytesStoreSupplier supplier;

    private final VersionedBytesStore inner = mock(VersionedBytesStore.class, withSettings().extraInterfaces(HeadersBytesStore.class));

    private VersionedKeyValueStoreWithHeadersBuilder<String, String> builder;

    private void setUpWithoutInner() {
        when(supplier.name()).thenReturn(STORE_NAME);
        when(supplier.metricsScope()).thenReturn(METRICS_SCOPE);

        builder = new VersionedKeyValueStoreWithHeadersBuilder<>(
            supplier,
            Serdes.String(),
            Serdes.String(),
            new MockTime()
        );
    }

    private void setUp() {
        when(supplier.get()).thenReturn(inner);
        setUpWithoutInner();
    }

    @Test
    public void shouldHaveMeteredStoreAsOuterStore() {
        setUp();
        final VersionedKeyValueStoreWithHeaders<String, String> store = builder.build();

        assertInstanceOf(MeteredVersionedKeyValueStoreWithHeaders.class, store);
    }

    @Test
    public void shouldHaveChangeLoggingStoreByDefault() {
        setUp();
        final VersionedKeyValueStoreWithHeaders<String, String> store = builder.build();

        final StateStore next = ((WrappedStateStore<?, ?, ?>) store).wrapped();
        assertInstanceOf(ChangeLoggingVersionedKeyValueBytesStoreWithHeaders.class, next);
        assertEquals(inner, ((WrappedStateStore<?, ?, ?>) next).wrapped());
    }

    @Test
    public void shouldNotHaveChangeLoggingStoreWhenDisabled() {
        setUp();
        final VersionedKeyValueStoreWithHeaders<String, String> store = builder
            .withLoggingDisabled()
            .build();

        assertEquals(inner, ((WrappedStateStore<?, ?, ?>) store).wrapped());
    }

    @Test
    public void shouldHaveChangeLoggingStoreWhenLoggingEnabled() {
        setUp();
        final VersionedKeyValueStoreWithHeaders<String, String> store = builder
            .withLoggingEnabled(Collections.emptyMap())
            .build();

        final StateStore next = ((WrappedStateStore<?, ?, ?>) store).wrapped();
        assertInstanceOf(ChangeLoggingVersionedKeyValueBytesStoreWithHeaders.class, next);
        assertEquals(inner, ((WrappedStateStore<?, ?, ?>) next).wrapped());
    }

    @Test
    public void shouldThrowIfSupplierDoesNotReturnHeadersBytesStore() {
        when(supplier.get()).thenReturn(mock(VersionedBytesStore.class));
        setUpWithoutInner();

        final IllegalStateException e = assertThrows(IllegalStateException.class, () -> builder.build());
        assertEquals(
            "VersionedBytesStoreSupplier.get() must return an instance of HeadersBytesStore to build a"
                + " VersionedKeyValueStoreWithHeaders, e.g., use Stores.persistentVersionedKeyValueStoreWithHeaders()",
            e.getMessage());
    }

    @Test
    public void shouldThrowIfSupplierDoesNotReturnVersionedBytesStore() {
        when(supplier.get()).thenReturn(mock(KeyValueBytesStoreWithHeadersMarker.class));
        setUpWithoutInner();

        assertThrows(IllegalStateException.class, () -> builder.build());
    }

    @Test
    public void shouldThrowWhenCachingEnabled() {
        setUpWithoutInner();
        assertThrows(IllegalStateException.class, () -> builder.withCachingEnabled());
    }

    @Test
    public void shouldReturnHistoryRetention() {
        when(supplier.historyRetentionMs()).thenReturn(HISTORY_RETENTION);
        setUpWithoutInner();

        assertEquals(HISTORY_RETENTION, builder.historyRetention());
    }

    @SuppressWarnings("all")
    @Test
    public void shouldThrowNullPointerIfSupplierIsNull() {
        assertThrows(NullPointerException.class, () -> new VersionedKeyValueStoreWithHeadersBuilder<>(null, Serdes.String(), Serdes.String(), new MockTime()));
    }

    @Test
    public void shouldThrowNullPointerIfTimeIsNull() {
        setUpWithoutInner();
        assertThrows(NullPointerException.class, () -> new VersionedKeyValueStoreWithHeadersBuilder<>(supplier, Serdes.String(), Serdes.String(), null));
    }

    @Test
    public void shouldThrowNullPointerIfNameIsNull() {
        setUpWithoutInner();
        when(supplier.name()).thenReturn(null);

        assertThrows(NullPointerException.class, () -> new VersionedKeyValueStoreWithHeadersBuilder<>(supplier, Serdes.String(), Serdes.String(), new MockTime()));
    }

    @Test
    public void shouldThrowNullPointerIfMetricsScopeIsNull() {
        setUpWithoutInner();
        when(supplier.metricsScope()).thenReturn(null);

        assertThrows(NullPointerException.class, () -> new VersionedKeyValueStoreWithHeadersBuilder<>(supplier, Serdes.String(), Serdes.String(), new MockTime()));
    }

    @Test
    public void shouldPutAndGetValuesWithHeadersAndLogPlainValuesWithHeaders() {
        final MockRecordCollector collector = new MockRecordCollector();
        final VersionedKeyValueStoreWithHeaders<String, String> store = buildAndInit(collector);
        try {
            final Headers headers1 = headers("h", "1");
            final Headers headers2 = headers("h", "2");

            store.put("k", ValueTimestampHeaders.make("v1", 10L, headers1));
            store.put("k", ValueTimestampHeaders.make("v2", 20L, headers2));

            assertRecord(store.get("k"), "v2", 20L, headers2);
            assertRecord(store.get("k", 15L), "v1", 10L, headers1);
            assertNull(store.get("k", 5L));

            final List<ProducerRecord<Object, Object>> logged = collector.collected();
            assertEquals(2, logged.size());
            assertLogged(logged.get(0), "v1", 10L, headers1);
            assertLogged(logged.get(1), "v2", 20L, headers2);
        } finally {
            store.close();
        }
    }

    @Test
    public void shouldDeleteAndReturnValueWithHeaders() {
        final MockRecordCollector collector = new MockRecordCollector();
        final VersionedKeyValueStoreWithHeaders<String, String> store = buildAndInit(collector);
        try {
            final Headers headers = headers("h", "1");
            store.put("k", ValueTimestampHeaders.make("v1", 10L, headers));

            assertRecord(store.delete("k", 20L), "v1", 10L, headers);
            assertNull(store.get("k"));
            assertRecord(store.get("k", 15L), "v1", 10L, headers);

            final ProducerRecord<Object, Object> tombstone = collector.collected().get(1);
            assertNull(tombstone.value());
            assertFalse(tombstone.headers().iterator().hasNext());
        } finally {
            store.close();
        }
    }

    private static VersionedKeyValueStoreWithHeaders<String, String> buildAndInit(final MockRecordCollector collector) {
        final VersionedKeyValueStoreWithHeaders<String, String> store = Stores.versionedKeyValueStoreWithHeadersBuilder(
            Stores.persistentVersionedKeyValueStoreWithHeaders(STORE_NAME, Duration.ofMillis(HISTORY_RETENTION)),
            Serdes.String(),
            Serdes.String()
        ).build();

        final InternalMockProcessorContext<String, String> context = new InternalMockProcessorContext<>(
            TestUtils.tempDirectory(),
            Serdes.String(),
            Serdes.String(),
            collector,
            new ThreadCache(new LogContext("testCache "), 0, new MockStreamsMetrics(new Metrics()))
        );
        context.setTime(0L);
        // the input record's headers must not end up in the store or the changelog
        context.setRecordContext(new ProcessorRecordContext(0L, 0L, 0, "topic", headers("input", "header")));
        store.init(context, store);
        return store;
    }

    private static void assertRecord(final VersionedRecordWithHeaders<String> record,
                                     final String value,
                                     final long timestamp,
                                     final Headers headers) {
        assertEquals(value, record.value());
        assertEquals(timestamp, record.timestamp());
        assertEquals(headers, record.headers());
    }

    private static void assertLogged(final ProducerRecord<Object, Object> logged,
                                     final String value,
                                     final long timestamp,
                                     final Headers headers) {
        assertEquals(Bytes.wrap("k".getBytes(StandardCharsets.UTF_8)), logged.key());
        assertArrayEquals(value.getBytes(StandardCharsets.UTF_8), (byte[]) logged.value());
        assertEquals(timestamp, logged.timestamp());
        assertEquals(headers, logged.headers());
    }

    private static Headers headers(final String key, final String value) {
        return new RecordHeaders().add(key, value.getBytes(StandardCharsets.UTF_8));
    }

    private interface KeyValueBytesStoreWithHeadersMarker
        extends KeyValueStore<Bytes, byte[]>, HeadersBytesStore { }
}
