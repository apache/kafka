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
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.kstream.Windowed;
import org.apache.kafka.streams.kstream.internals.TimeWindow;
import org.apache.kafka.streams.query.FailureReason;
import org.apache.kafka.streams.query.PositionBound;
import org.apache.kafka.streams.query.QueryConfig;
import org.apache.kafka.streams.query.QueryResult;
import org.apache.kafka.streams.query.WindowKeyQuery;
import org.apache.kafka.streams.query.WindowRangeQuery;
import org.apache.kafka.streams.state.KeyValueIterator;
import org.apache.kafka.streams.state.ReadOnlyWindowStore;
import org.apache.kafka.streams.state.WindowStore;
import org.apache.kafka.streams.state.WindowStoreIterator;

import org.junit.jupiter.api.Named;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.function.Function;
import java.util.stream.Stream;

import static org.apache.kafka.streams.state.TimestampedBytesStore.convertToTimestampedFormat;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
public class WindowToTimestampedWindowByteStoreAdapterTest {

    private static final Bytes KEY = Bytes.wrap("key".getBytes(StandardCharsets.UTF_8));
    private static final Instant FROM = Instant.ofEpochMilli(10L);
    private static final Instant TO = Instant.ofEpochMilli(20L);
    private static final byte[] PLAIN_VALUE = "value".getBytes(StandardCharsets.UTF_8);

    @Mock
    private WindowStore<Bytes, byte[]> mockStore;

    @Test
    public void shouldPropagateReadOnlyToInnerStoreWithFormatConversion() {
        when(mockStore.persistent()).thenReturn(true);
        final WindowToTimestampedWindowByteStoreAdapter adapter =
            new WindowToTimestampedWindowByteStoreAdapter(mockStore);
        final ReadOnlyWindowStore<Bytes, byte[]> innerView = mock(ReadOnlyWindowStore.class);
        final Bytes key = new Bytes("k".getBytes(StandardCharsets.UTF_8));
        final byte[] committedPlain = "committed".getBytes(StandardCharsets.UTF_8);

        when(mockStore.readOnly(IsolationLevel.READ_COMMITTED)).thenReturn(innerView);
        when(innerView.fetch(key, 10L)).thenReturn(committedPlain);

        final ReadOnlyWindowStore<Bytes, byte[]> view = adapter.readOnly(IsolationLevel.READ_COMMITTED);

        assertNotSame(adapter, view);
        assertArrayEquals(convertToTimestampedFormat(committedPlain), view.fetch(key, 10L));
        verify(mockStore).readOnly(IsolationLevel.READ_COMMITTED);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void shouldConvertReadOnlyWindowIteratorValues(final boolean backward) {
        when(mockStore.persistent()).thenReturn(true);
        final WindowToTimestampedWindowByteStoreAdapter adapter = new WindowToTimestampedWindowByteStoreAdapter(mockStore);
        final ReadOnlyWindowStore<Bytes, byte[]> innerView = mock(ReadOnlyWindowStore.class);
        final WindowStoreIterator<byte[]> innerIterator = mock(WindowStoreIterator.class);
        final Function<ReadOnlyWindowStore<Bytes, byte[]>, WindowStoreIterator<byte[]>> accessor = backward
            ? view -> view.backwardFetch(KEY, FROM, TO) : view -> view.fetch(KEY, FROM, TO);
        when(mockStore.readOnly(IsolationLevel.READ_COMMITTED)).thenReturn(innerView);
        when(accessor.apply(innerView)).thenReturn(innerIterator);
        when(innerIterator.hasNext()).thenReturn(true, true, false);
        when(innerIterator.peekNextKey()).thenReturn(10L);
        when(innerIterator.next()).thenReturn(KeyValue.pair(10L, PLAIN_VALUE), KeyValue.pair(10L, null));

        assertConvertsIterator(accessor.apply(adapter.readOnly(IsolationLevel.READ_COMMITTED)), 10L);
        verify(innerIterator).close();
        verify(mockStore).readOnly(IsolationLevel.READ_COMMITTED);
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("readOnlyViewAccessors")
    public void shouldConvertReadOnlyKeyValueIteratorValues(final ReadOnlyViewAccessor accessor) {
        when(mockStore.persistent()).thenReturn(true);
        final WindowToTimestampedWindowByteStoreAdapter adapter = new WindowToTimestampedWindowByteStoreAdapter(mockStore);
        final ReadOnlyWindowStore<Bytes, byte[]> innerView = mock(ReadOnlyWindowStore.class);
        final KeyValueIterator<Windowed<Bytes>, byte[]> innerIterator = mock(KeyValueIterator.class);
        final Windowed<Bytes> key = new Windowed<>(KEY, new TimeWindow(10L, 20L));
        when(mockStore.readOnly(IsolationLevel.READ_COMMITTED)).thenReturn(innerView);
        when(accessor.apply(innerView)).thenReturn(innerIterator);
        when(innerIterator.hasNext()).thenReturn(true, true, false);
        when(innerIterator.peekNextKey()).thenReturn(key);
        when(innerIterator.next()).thenReturn(KeyValue.pair(key, PLAIN_VALUE), KeyValue.pair(key, null));

        assertConvertsIterator(accessor.apply(adapter.readOnly(IsolationLevel.READ_COMMITTED)), key);
        verify(innerIterator).close();
        verify(mockStore).readOnly(IsolationLevel.READ_COMMITTED);
    }

    @Test
    @SuppressWarnings("unchecked")
    public void shouldConvertWindowKeyQueryResultToTimestampedFormat() {
        when(mockStore.persistent()).thenReturn(true);

        final WindowToTimestampedWindowByteStoreAdapter adapter =
                new WindowToTimestampedWindowByteStoreAdapter(mockStore);

        final WindowKeyQuery<Bytes, byte[]> query =
                WindowKeyQuery.withKeyAndWindowStartRange(KEY, FROM, TO);

        final PositionBound positionBound = PositionBound.unbounded();
        final QueryConfig config = new QueryConfig(false);

        final WindowStoreIterator<byte[]> innerIterator =
                mock(WindowStoreIterator.class);

        when(innerIterator.hasNext()).thenReturn(true, true, false);
        when(innerIterator.peekNextKey()).thenReturn(10L);
        when(innerIterator.next()).thenReturn(
                KeyValue.pair(10L, PLAIN_VALUE),
                KeyValue.pair(10L, null)
        );

        final QueryResult<WindowStoreIterator<byte[]>> innerResult =
                QueryResult.forResult(innerIterator);

        doReturn(innerResult)
                .when(mockStore)
                .query(query, positionBound, config);

        final QueryResult<WindowStoreIterator<byte[]>> result =
                adapter.query(query, positionBound, config);

        assertTrue(result.isSuccess());

        assertConvertsIterator(result.getResult(), 10L);

        verify(innerIterator).close();
        verify(mockStore).query(query, positionBound, config);
    }

    @Test
    @SuppressWarnings("unchecked")
    public void shouldConvertWindowRangeQueryResultToTimestampedFormat() {
        when(mockStore.persistent()).thenReturn(true);

        final WindowToTimestampedWindowByteStoreAdapter adapter =
                new WindowToTimestampedWindowByteStoreAdapter(mockStore);

        final WindowRangeQuery<Bytes, byte[]> query =
                WindowRangeQuery.withWindowStartRange(FROM, TO);

        final PositionBound positionBound = PositionBound.unbounded();
        final QueryConfig config = new QueryConfig(false);

        final Windowed<Bytes> windowedKey =
                new Windowed<>(KEY, new TimeWindow(10L, 20L));

        final KeyValueIterator<Windowed<Bytes>, byte[]> innerIterator =
                mock(KeyValueIterator.class);

        when(innerIterator.hasNext()).thenReturn(true, true, false);
        when(innerIterator.peekNextKey()).thenReturn(windowedKey);
        when(innerIterator.next()).thenReturn(
                KeyValue.pair(windowedKey, PLAIN_VALUE),
                KeyValue.pair(windowedKey, null)
        );

        final QueryResult<KeyValueIterator<Windowed<Bytes>, byte[]>> innerResult =
                QueryResult.forResult(innerIterator);

        doReturn(innerResult)
                .when(mockStore)
                .query(query, positionBound, config);

        final QueryResult<KeyValueIterator<Windowed<Bytes>, byte[]>> result =
                adapter.query(query, positionBound, config);

        assertTrue(result.isSuccess());

        assertConvertsIterator(result.getResult(), windowedKey);

        verify(innerIterator).close();
        verify(mockStore).query(query, positionBound, config);
    }

    @Test
    public void shouldPreserveFailedWindowQueryResult() {
        when(mockStore.persistent()).thenReturn(true);

        final WindowToTimestampedWindowByteStoreAdapter adapter =
                new WindowToTimestampedWindowByteStoreAdapter(mockStore);

        final WindowKeyQuery<Bytes, byte[]> query =
                WindowKeyQuery.withKeyAndWindowStartRange(KEY, FROM, TO);

        final PositionBound positionBound = PositionBound.unbounded();
        final QueryConfig config = new QueryConfig(false);

        final QueryResult<WindowStoreIterator<byte[]>> innerResult =
                QueryResult.forFailure(
                        FailureReason.UNKNOWN_QUERY_TYPE,
                        "Unsupported query"
                );

        doReturn(innerResult)
                .when(mockStore)
                .query(query, positionBound, config);

        final QueryResult<WindowStoreIterator<byte[]>> result =
                adapter.query(query, positionBound, config);

        assertSame(innerResult, result);
        assertFalse(result.isSuccess());
        assertEquals(
                FailureReason.UNKNOWN_QUERY_TYPE,
                result.getFailureReason()
        );
        assertEquals(
                "Unsupported query",
                result.getFailureMessage()
        );

        verify(mockStore).query(query, positionBound, config);
    }

    private <K> void assertConvertsIterator(final KeyValueIterator<K, byte[]> iterator, final K key) {
        try (iterator) {
            assertTrue(iterator.hasNext());
            assertEquals(key, iterator.peekNextKey());
            final KeyValue<K, byte[]> entry = iterator.next();
            assertEquals(key, entry.key);
            assertArrayEquals(convertToTimestampedFormat(PLAIN_VALUE), entry.value);
            assertTrue(iterator.hasNext());
            assertNull(iterator.next().value);
            assertFalse(iterator.hasNext());
        }
    }

    private static Stream<Arguments> readOnlyViewAccessors() {
        return Stream.of(
            Arguments.of(Named.of("keyRangeFetch", (ReadOnlyViewAccessor) view -> view.fetch(KEY, KEY, FROM, TO))),
            Arguments.of(Named.of("keyRangeBackwardFetch", (ReadOnlyViewAccessor) view -> view.backwardFetch(KEY, KEY, FROM, TO))),
            Arguments.of(Named.of("fetchAll", (ReadOnlyViewAccessor) view -> view.fetchAll(FROM, TO))),
            Arguments.of(Named.of("backwardFetchAll", (ReadOnlyViewAccessor) view -> view.backwardFetchAll(FROM, TO))),
            Arguments.of(Named.of("all", (ReadOnlyViewAccessor) ReadOnlyWindowStore::all)),
            Arguments.of(Named.of("backwardAll", (ReadOnlyViewAccessor) ReadOnlyWindowStore::backwardAll))
        );
    }

    @FunctionalInterface
    private interface ReadOnlyViewAccessor {
        KeyValueIterator<Windowed<Bytes>, byte[]> apply(ReadOnlyWindowStore<Bytes, byte[]> view);
    }
}
