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
import org.apache.kafka.common.utils.internals.LogContext;
import org.apache.kafka.streams.processor.internals.MockStreamsMetrics;
import org.apache.kafka.streams.processor.internals.ProcessorRecordContext;
import org.apache.kafka.streams.state.VersionedBytesStore;
import org.apache.kafka.test.InternalMockProcessorContext;
import org.apache.kafka.test.MockRecordCollector;
import org.apache.kafka.test.TestUtils;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

import static org.apache.kafka.streams.state.VersionedKeyValueStore.PUT_RETURN_CODE_VALID_TO_UNDEFINED;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;

public class ChangeLoggingVersionedKeyValueBytesStoreWithHeadersTest {

    private static final long HISTORY_RETENTION = 1000L;
    private static final Bytes KEY = Bytes.wrap(bytes("k"));

    private final MockRecordCollector collector = new MockRecordCollector();
    private InternalMockProcessorContext<String, Long> context;
    private VersionedBytesStore inner;
    private ChangeLoggingVersionedKeyValueBytesStoreWithHeaders store;

    @BeforeEach
    public void before() {
        inner = (VersionedBytesStore) new RocksDbVersionedKeyValueBytesStoreSupplier("bytes_store", HISTORY_RETENTION).get();
        store = new ChangeLoggingVersionedKeyValueBytesStoreWithHeaders(inner);

        context = new InternalMockProcessorContext<>(
            TestUtils.tempDirectory(),
            Serdes.String(),
            Serdes.Long(),
            collector,
            new ThreadCache(new LogContext("testCache "), 0, new MockStreamsMetrics(new Metrics()))
        );
        context.setTime(0);
        // the input record's headers must not end up in the changelog
        context.setRecordContext(new ProcessorRecordContext(0L, 0L, 0, "topic", headers("input", "header")));
        store.init(context, store);
    }

    @AfterEach
    public void after() {
        store.close();
    }

    @Test
    public void shouldPutValueWithHeadersAndLogPlainValueWithHeaders() {
        final Headers headers = headers("h", "1");
        final byte[] valueWithHeaders = Utils.rawValueWithHeaders(bytes("v"), headers);
        final long timestamp = 10L;

        final long validTo = store.put(KEY, valueWithHeaders, timestamp);

        assertEquals(PUT_RETURN_CODE_VALID_TO_UNDEFINED, validTo);
        assertArrayEquals(timestampAndValue(timestamp, valueWithHeaders), inner.get(KEY));
        assertEquals(1, collector.collected().size());
        final ProducerRecord<Object, Object> logged = collector.collected().get(0);
        assertEquals(KEY, logged.key());
        assertArrayEquals(bytes("v"), (byte[]) logged.value());
        assertEquals(timestamp, logged.timestamp());
        assertEquals(headers, logged.headers());
    }

    @Test
    public void shouldLogEmptyHeadersForValueWithEmptyHeaders() {
        final byte[] valueWithHeaders = Utils.rawValueWithHeaders(bytes("v"), new RecordHeaders());

        store.put(KEY, valueWithHeaders, 10L);

        final ProducerRecord<Object, Object> logged = collector.collected().get(0);
        assertArrayEquals(bytes("v"), (byte[]) logged.value());
        assertFalse(logged.headers().iterator().hasNext());
    }

    @Test
    public void shouldLogTombstoneWithEmptyHeadersOnPutNull() {
        final long timestamp = 10L;
        inner.put(KEY, Utils.rawValueWithHeaders(bytes("v"), headers("h", "1")), timestamp - 1);

        final long validTo = store.put(KEY, null, timestamp);

        assertEquals(PUT_RETURN_CODE_VALID_TO_UNDEFINED, validTo);
        assertNull(inner.get(KEY));
        assertEquals(1, collector.collected().size());
        final ProducerRecord<Object, Object> logged = collector.collected().get(0);
        assertEquals(KEY, logged.key());
        assertNull(logged.value());
        assertEquals(timestamp, logged.timestamp());
        assertFalse(logged.headers().iterator().hasNext());
    }

    @Test
    public void shouldLogTombstoneWithEmptyHeadersOnDelete() {
        final long timestamp = 10L;
        final byte[] valueWithHeaders = Utils.rawValueWithHeaders(bytes("v"), headers("h", "1"));
        inner.put(KEY, valueWithHeaders, timestamp - 1);

        final byte[] deleted = store.delete(KEY, timestamp);

        assertArrayEquals(timestampAndValue(timestamp - 1, valueWithHeaders), deleted);
        assertNull(inner.get(KEY));
        assertEquals(1, collector.collected().size());
        final ProducerRecord<Object, Object> logged = collector.collected().get(0);
        assertNull(logged.value());
        assertEquals(timestamp, logged.timestamp());
        assertFalse(logged.headers().iterator().hasNext());
    }

    // VersionedKeyValueToBytesStoreAdapter returns [timestamp(8)][value]
    private static byte[] timestampAndValue(final long timestamp, final byte[] value) {
        return ByteBuffer.allocate(8 + value.length).putLong(timestamp).put(value).array();
    }

    private static Headers headers(final String key, final String value) {
        final Headers headers = new RecordHeaders();
        headers.add(key, bytes(value));
        return headers;
    }

    private static byte[] bytes(final String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }
}
