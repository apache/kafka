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
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.query.ResultOrder;
import org.apache.kafka.streams.state.HeadersBytesStore;
import org.apache.kafka.streams.state.VersionedRecord;
import org.apache.kafka.streams.state.VersionedRecordIterator;
import org.apache.kafka.test.InternalMockProcessorContext;
import org.apache.kafka.test.StreamsTestUtils;
import org.apache.kafka.test.TestUtils;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import static org.apache.kafka.streams.state.internals.RecordConverters.rawValueToVersionedHeadersValue;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class RocksDBVersionedStoreWithHeadersTest {

    private static final String STORE_NAME = "myversionedrockswithheaders";
    private static final String METRICS_SCOPE = "versionedrocksdb";
    private static final long HISTORY_RETENTION = 300_000L;
    private static final long SEGMENT_INTERVAL = HISTORY_RETENTION / 3;
    private static final long BASE_TIMESTAMP = 10L;
    private static final Bytes KEY = Bytes.wrap(bytes("k"));

    private RocksDBVersionedStoreWithHeaders store;

    @BeforeEach
    public void before() {
        final InternalMockProcessorContext<String, String> context = new InternalMockProcessorContext<>(
            TestUtils.tempDirectory(),
            Serdes.String(),
            Serdes.String(),
            new StreamsConfig(StreamsTestUtils.getStreamsConfig())
        );
        context.setTime(BASE_TIMESTAMP);

        store = new RocksDBVersionedStoreWithHeaders(STORE_NAME, METRICS_SCOPE, HISTORY_RETENTION, SEGMENT_INTERVAL);
        store.init(context, store);
    }

    @AfterEach
    public void after() {
        store.close();
    }

    @Test
    public void shouldBeHeadersBytesStore() {
        assertInstanceOf(HeadersBytesStore.class, store);
    }

    @Test
    public void shouldStoreAndReturnValueWithHeadersBytesUnchanged() {
        // the older version lands in a segment, the newer one in the latest value store
        final byte[] olderValue = valueWithHeaders("v1", headers("h", "1"));
        final byte[] newerValue = valueWithHeaders("v2", headers("h", "2"));
        store.put(KEY, olderValue, BASE_TIMESTAMP);
        store.put(KEY, newerValue, BASE_TIMESTAMP + SEGMENT_INTERVAL);

        assertArrayEquals(newerValue, store.get(KEY).value());
        assertArrayEquals(olderValue, store.get(KEY, BASE_TIMESTAMP + 1).value());

        try (final VersionedRecordIterator<byte[]> iterator =
                 store.get(KEY, BASE_TIMESTAMP, BASE_TIMESTAMP + SEGMENT_INTERVAL, ResultOrder.ASCENDING)) {
            assertArrayEquals(olderValue, iterator.next().value());
            assertArrayEquals(newerValue, iterator.next().value());
            assertFalse(iterator.hasNext());
        }

        final VersionedRecord<byte[]> deleted = store.delete(KEY, BASE_TIMESTAMP + SEGMENT_INTERVAL + 1);
        assertArrayEquals(newerValue, deleted.value());
        assertNull(store.get(KEY));
    }

    @Test
    public void shouldRestoreHeadersFromChangelogRecordHeaders() {
        final List<ConsumerRecord<byte[], byte[]>> records = new ArrayList<>();
        records.add(changelogRecord("v1", BASE_TIMESTAMP, headers("h", "1")));
        records.add(changelogRecord("v2", BASE_TIMESTAMP + SEGMENT_INTERVAL, headers("h", "2")));
        records.add(changelogRecord("v3", BASE_TIMESTAMP + SEGMENT_INTERVAL + 1, new RecordHeaders()));

        store.restoreBatch(convert(records));

        assertArrayEquals(valueWithHeaders("v3", new RecordHeaders()), store.get(KEY).value());
        assertArrayEquals(valueWithHeaders("v2", headers("h", "2")), store.get(KEY, BASE_TIMESTAMP + SEGMENT_INTERVAL).value());
        assertArrayEquals(valueWithHeaders("v1", headers("h", "1")), store.get(KEY, BASE_TIMESTAMP).value());
    }

    @Test
    public void shouldRestoreTombstone() {
        final List<ConsumerRecord<byte[], byte[]>> records = new ArrayList<>();
        records.add(changelogRecord("v1", BASE_TIMESTAMP, headers("h", "1")));
        records.add(changelogRecord(null, BASE_TIMESTAMP + 1, new RecordHeaders()));

        store.restoreBatch(convert(records));

        assertNull(store.get(KEY));
        assertArrayEquals(valueWithHeaders("v1", headers("h", "1")), store.get(KEY, BASE_TIMESTAMP).value());
        assertTrue(store.get(KEY, BASE_TIMESTAMP).validTo().isPresent());
        assertEquals(BASE_TIMESTAMP + 1, store.get(KEY, BASE_TIMESTAMP).validTo().get());
    }

    private static List<ConsumerRecord<byte[], byte[]>> convert(final List<ConsumerRecord<byte[], byte[]>> records) {
        final List<ConsumerRecord<byte[], byte[]>> converted = new ArrayList<>(records.size());
        for (final ConsumerRecord<byte[], byte[]> record : records) {
            converted.add(rawValueToVersionedHeadersValue().convert(record));
        }
        return converted;
    }

    private static ConsumerRecord<byte[], byte[]> changelogRecord(final String value, final long timestamp, final Headers headers) {
        final byte[] rawValue = bytes(value);
        return new ConsumerRecord<>(
            "",
            0,
            0L,
            timestamp,
            TimestampType.CREATE_TIME,
            KEY.get().length,
            rawValue == null ? 0 : rawValue.length,
            KEY.get(),
            rawValue,
            headers,
            Optional.empty()
        );
    }

    private static byte[] valueWithHeaders(final String value, final Headers headers) {
        return Utils.rawValueWithHeaders(bytes(value), headers);
    }

    private static Headers headers(final String key, final String value) {
        final Headers headers = new RecordHeaders();
        headers.add(key, bytes(value));
        return headers;
    }

    private static byte[] bytes(final String value) {
        return value == null ? null : value.getBytes(StandardCharsets.UTF_8);
    }
}
