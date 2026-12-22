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
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.state.KeyValueIterator;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.streams.state.ReadOnlyKeyValueStore;

import org.junit.jupiter.api.Named;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.nio.charset.StandardCharsets;
import java.util.stream.Stream;

import static org.apache.kafka.streams.state.TimestampedBytesStore.convertToTimestampedFormat;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
public class KeyValueToTimestampedKeyValueByteStoreAdapterTest {

    private static final Bytes KEY = Bytes.wrap("key".getBytes(StandardCharsets.UTF_8));
    private static final StringSerializer PREFIX_SERIALIZER = new StringSerializer();

    @Mock
    private KeyValueStore<Bytes, byte[]> mockStore;

    @Test
    public void shouldPropagateReadOnlyToInnerStoreWithFormatConversion() {
        when(mockStore.persistent()).thenReturn(true);
        final KeyValueToTimestampedKeyValueByteStoreAdapter adapter =
            new KeyValueToTimestampedKeyValueByteStoreAdapter(mockStore);
        final ReadOnlyKeyValueStore<Bytes, byte[]> innerView = mock(ReadOnlyKeyValueStore.class);
        final Bytes key = new Bytes("k".getBytes(StandardCharsets.UTF_8));
        final byte[] committedPlain = "committed".getBytes(StandardCharsets.UTF_8);

        when(mockStore.readOnly(IsolationLevel.READ_COMMITTED)).thenReturn(innerView);
        when(innerView.get(key)).thenReturn(committedPlain);

        final ReadOnlyKeyValueStore<Bytes, byte[]> view = adapter.readOnly(IsolationLevel.READ_COMMITTED);

        assertNotSame(adapter, view);
        assertArrayEquals(convertToTimestampedFormat(committedPlain), view.get(key));
        verify(mockStore).readOnly(IsolationLevel.READ_COMMITTED);
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("readOnlyViewAccessors")
    public void shouldConvertReadOnlyIteratorValues(final ReadOnlyViewAccessor accessor) {
        when(mockStore.persistent()).thenReturn(true);
        final KeyValueToTimestampedKeyValueByteStoreAdapter adapter =
            new KeyValueToTimestampedKeyValueByteStoreAdapter(mockStore);
        final ReadOnlyKeyValueStore<Bytes, byte[]> innerView = mock(ReadOnlyKeyValueStore.class);
        final KeyValueIterator<Bytes, byte[]> innerIterator = mock(KeyValueIterator.class);
        final byte[] plainValue = "value".getBytes(StandardCharsets.UTF_8);
        when(mockStore.readOnly(IsolationLevel.READ_COMMITTED)).thenReturn(innerView);
        when(accessor.apply(innerView)).thenReturn(innerIterator);
        when(innerIterator.hasNext()).thenReturn(true, true, false);
        when(innerIterator.peekNextKey()).thenReturn(KEY);
        when(innerIterator.next()).thenReturn(KeyValue.pair(KEY, plainValue), KeyValue.pair(KEY, null));

        try (final KeyValueIterator<Bytes, byte[]> iterator = accessor.apply(adapter.readOnly(IsolationLevel.READ_COMMITTED))) {
            assertTrue(iterator.hasNext());
            assertEquals(KEY, iterator.peekNextKey());
            final KeyValue<Bytes, byte[]> entry = iterator.next();
            assertEquals(KEY, entry.key);
            assertArrayEquals(convertToTimestampedFormat(plainValue), entry.value);
            assertTrue(iterator.hasNext());
            assertNull(iterator.next().value);
            assertFalse(iterator.hasNext());
        }
        verify(innerIterator).close();
        verify(mockStore).readOnly(IsolationLevel.READ_COMMITTED);
    }

    private static Stream<Arguments> readOnlyViewAccessors() {
        return Stream.of(
            Arguments.of(Named.of("range", (ReadOnlyViewAccessor) view -> view.range(KEY, KEY))),
            Arguments.of(Named.of("reverseRange", (ReadOnlyViewAccessor) view -> view.reverseRange(KEY, KEY))),
            Arguments.of(Named.of("all", (ReadOnlyViewAccessor) ReadOnlyKeyValueStore::all)),
            Arguments.of(Named.of("reverseAll", (ReadOnlyViewAccessor) ReadOnlyKeyValueStore::reverseAll)),
            Arguments.of(Named.of("prefixScan", (ReadOnlyViewAccessor) view -> view.prefixScan("key", PREFIX_SERIALIZER)))
        );
    }

    @FunctionalInterface
    private interface ReadOnlyViewAccessor {
        KeyValueIterator<Bytes, byte[]> apply(ReadOnlyKeyValueStore<Bytes, byte[]> view);
    }
}
