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

import org.apache.kafka.common.IsolationLevel;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.state.HeadersBytesStore;
import org.apache.kafka.streams.state.VersionedBytesStore;
import org.apache.kafka.streams.state.VersionedKeyValueStore;
import org.apache.kafka.streams.state.VersionedRecord;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;

import java.nio.charset.StandardCharsets;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.STRICT_STUBS)
public class VersionedKeyValueToHeadersBytesStoreAdapterTest {

    private static final Bytes KEY = Bytes.wrap("k".getBytes(StandardCharsets.UTF_8));
    private static final byte[] VALUE = "v".getBytes(StandardCharsets.UTF_8);
    private static final long TIMESTAMP = 10L;
    private static final Headers HEADERS = new RecordHeaders().add("h", "1".getBytes(StandardCharsets.UTF_8));
    private static final byte[] VALUE_WITH_HEADERS = Utils.rawValueWithHeaders(VALUE, HEADERS);
    private static final byte[] VALUE_TIMESTAMP_HEADERS = Utils.rawValueTimestampHeaders(VALUE, TIMESTAMP, HEADERS);

    @Mock
    private VersionedKeyValueStore<Bytes, byte[]> inner;
    @Mock
    private VersionedKeyValueStore<Bytes, byte[]> readOnlyInner;

    @Test
    public void shouldBeHeadersAwareVersionedBytesStore() {
        final VersionedKeyValueToHeadersBytesStoreAdapter adapter = new VersionedKeyValueToHeadersBytesStoreAdapter(inner);

        assertInstanceOf(HeadersBytesStore.class, adapter);
        assertInstanceOf(VersionedBytesStore.class, adapter);
    }

    @Test
    public void shouldPutValueWithHeadersUnchanged() {
        when(inner.put(KEY, VALUE_WITH_HEADERS, TIMESTAMP)).thenReturn(20L);

        assertEquals(20L, new VersionedKeyValueToHeadersBytesStoreAdapter(inner).put(KEY, VALUE_WITH_HEADERS, TIMESTAMP));
    }

    @Test
    public void shouldReturnLatestAsValueTimestampHeaders() {
        when(inner.get(KEY)).thenReturn(new VersionedRecord<>(VALUE_WITH_HEADERS, TIMESTAMP));

        assertArrayEquals(VALUE_TIMESTAMP_HEADERS, new VersionedKeyValueToHeadersBytesStoreAdapter(inner).get(KEY));
    }

    @Test
    public void shouldReturnAsOfAsValueTimestampHeaders() {
        when(inner.get(KEY, TIMESTAMP + 5)).thenReturn(new VersionedRecord<>(VALUE_WITH_HEADERS, TIMESTAMP, TIMESTAMP + 10));

        assertArrayEquals(VALUE_TIMESTAMP_HEADERS, new VersionedKeyValueToHeadersBytesStoreAdapter(inner).get(KEY, TIMESTAMP + 5));
    }

    @Test
    public void shouldReturnDeletedAsValueTimestampHeaders() {
        when(inner.delete(KEY, TIMESTAMP + 5)).thenReturn(new VersionedRecord<>(VALUE_WITH_HEADERS, TIMESTAMP));

        assertArrayEquals(VALUE_TIMESTAMP_HEADERS, new VersionedKeyValueToHeadersBytesStoreAdapter(inner).delete(KEY, TIMESTAMP + 5));
    }

    @Test
    public void shouldReturnNullIfNoRecordFound() {
        final VersionedKeyValueToHeadersBytesStoreAdapter adapter = new VersionedKeyValueToHeadersBytesStoreAdapter(inner);

        assertNull(adapter.get(KEY));
        assertNull(adapter.get(KEY, TIMESTAMP));
        assertNull(adapter.delete(KEY, TIMESTAMP));
    }

    @Test
    public void shouldReturnHeadersAwareReadOnlyView() {
        when(inner.readOnly(IsolationLevel.READ_COMMITTED)).thenReturn(readOnlyInner);
        when(readOnlyInner.get(KEY)).thenReturn(new VersionedRecord<>(VALUE_WITH_HEADERS, TIMESTAMP));

        final VersionedBytesStore readOnly = new VersionedKeyValueToHeadersBytesStoreAdapter(inner).readOnly(IsolationLevel.READ_COMMITTED);

        assertInstanceOf(VersionedKeyValueToHeadersBytesStoreAdapter.class, readOnly);
        assertArrayEquals(VALUE_TIMESTAMP_HEADERS, readOnly.get(KEY));
        verify(inner).readOnly(IsolationLevel.READ_COMMITTED);
    }
}
