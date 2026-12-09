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
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.kstream.Windowed;
import org.apache.kafka.streams.kstream.internals.SessionWindow;
import org.apache.kafka.streams.processor.StateStore;
import org.apache.kafka.streams.processor.StateStoreContext;
import org.apache.kafka.streams.query.FailureReason;
import org.apache.kafka.streams.query.Position;
import org.apache.kafka.streams.query.PositionBound;
import org.apache.kafka.streams.query.Query;
import org.apache.kafka.streams.query.QueryConfig;
import org.apache.kafka.streams.query.QueryResult;
import org.apache.kafka.streams.query.WindowRangeQuery;
import org.apache.kafka.streams.state.KeyValueIterator;
import org.apache.kafka.streams.state.ReadOnlySessionStore;
import org.apache.kafka.streams.state.SessionStore;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Named;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Map;
import java.util.stream.Stream;

import static org.apache.kafka.streams.state.HeadersBytesStore.convertToHeaderFormat;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;

@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.STRICT_STUBS)
public class SessionToHeadersStoreAdapterTest {

    private static final Bytes KEY = Bytes.wrap("key".getBytes());
    private static final Bytes KEY_FROM = Bytes.wrap("a".getBytes());
    private static final Bytes KEY_TO = Bytes.wrap("z".getBytes());
    private static final byte[] RAW_VALUE = "value".getBytes();
    private static final byte[] VALUE_WITH_EMPTY_HEADERS = convertToHeaderFormat(RAW_VALUE);
    private static final Windowed<Bytes> SESSION_KEY = new Windowed<>(KEY, new SessionWindow(10L, 20L));

    @Mock
    private SessionStore<Bytes, byte[]> innerStore;

    private SessionToHeadersStoreAdapter adapter;

    @BeforeEach
    public void setUp() {
        when(innerStore.persistent()).thenReturn(true);
        adapter = new SessionToHeadersStoreAdapter(innerStore);
    }

    @SuppressWarnings("unchecked")
    private KeyValueIterator<Windowed<Bytes>, byte[]> innerIteratorWithRawValue() {
        final KeyValueIterator<Windowed<Bytes>, byte[]> innerIter = mock(KeyValueIterator.class);
        when(innerIter.hasNext()).thenReturn(true);
        when(innerIter.next()).thenReturn(KeyValue.pair(SESSION_KEY, RAW_VALUE));
        return innerIter;
    }

    private void assertAddsEmptyHeaders(final KeyValueIterator<Windowed<Bytes>, byte[]> result) {
        assertTrue(result.hasNext());
        final KeyValue<Windowed<Bytes>, byte[]> entry = result.next();
        assertEquals(SESSION_KEY, entry.key);
        assertArrayEquals(VALUE_WITH_EMPTY_HEADERS, entry.value);
    }

    @Test
    public void shouldThrowIfStoreIsNotPersistent() {
        final SessionStore<Bytes, byte[]> nonPersistentStore = mock(SessionStore.class);
        when(nonPersistentStore.persistent()).thenReturn(false);
        assertThrows(IllegalArgumentException.class,
            () -> new SessionToHeadersStoreAdapter(nonPersistentStore));
    }

    @Test
    public void shouldPutWithEmptyHeaders() {
        adapter.put(SESSION_KEY, VALUE_WITH_EMPTY_HEADERS);
        verify(innerStore).put(SESSION_KEY, RAW_VALUE);
    }

    @Test
    public void shouldPutNullValue() {
        adapter.put(SESSION_KEY, null);
        verify(innerStore).put(SESSION_KEY, null);
    }

    @Test
    public void shouldFetchSessionAndStripHeaders() {
        when(innerStore.fetchSession(KEY, 10L, 20L)).thenReturn(RAW_VALUE);
        final byte[] result = adapter.fetchSession(KEY, 10L, 20L);
        assertArrayEquals(VALUE_WITH_EMPTY_HEADERS, result);
    }

    @Test
    public void shouldReturnNullForNullFetchSession() {
        when(innerStore.fetchSession(KEY, 10L, 20L)).thenReturn(null);
        assertNull(adapter.fetchSession(KEY, 10L, 20L));
    }

    @Test
    public void shouldWrapFindSessionsIterator() {
        final KeyValueIterator<Windowed<Bytes>, byte[]> innerIter = innerIteratorWithRawValue();
        when(innerStore.findSessions(KEY, 10L, 20L)).thenReturn(innerIter);
        final KeyValueIterator<Windowed<Bytes>, byte[]> result = adapter.findSessions(KEY, 10L, 20L);
        assertAddsEmptyHeaders(result);
    }

    @Test
    public void shouldWrapBackwardFindSessionsIterator() {
        final KeyValueIterator<Windowed<Bytes>, byte[]> innerIter = innerIteratorWithRawValue();
        when(innerStore.backwardFindSessions(KEY, 10L, 20L)).thenReturn(innerIter);
        final KeyValueIterator<Windowed<Bytes>, byte[]> result = adapter.backwardFindSessions(KEY, 10L, 20L);
        assertAddsEmptyHeaders(result);
    }

    @Test
    public void shouldWrapFindSessionsWithKeyRangeIterator() {
        final KeyValueIterator<Windowed<Bytes>, byte[]> innerIter = innerIteratorWithRawValue();
        when(innerStore.findSessions(KEY_FROM, KEY_TO, 10L, 20L)).thenReturn(innerIter);
        final KeyValueIterator<Windowed<Bytes>, byte[]> result =
            adapter.findSessions(KEY_FROM, KEY_TO, 10L, 20L);
        assertAddsEmptyHeaders(result);
    }

    @Test
    public void shouldWrapBackwardFindSessionsWithKeyRangeIterator() {
        final KeyValueIterator<Windowed<Bytes>, byte[]> innerIter = innerIteratorWithRawValue();
        when(innerStore.backwardFindSessions(KEY_FROM, KEY_TO, 10L, 20L)).thenReturn(innerIter);
        final KeyValueIterator<Windowed<Bytes>, byte[]> result =
            adapter.backwardFindSessions(KEY_FROM, KEY_TO, 10L, 20L);
        assertAddsEmptyHeaders(result);
    }

    @Test
    public void shouldWrapFindSessionsWithEndTimeRangeIterator() {
        final KeyValueIterator<Windowed<Bytes>, byte[]> innerIter = innerIteratorWithRawValue();
        when(innerStore.findSessions(10L, 20L)).thenReturn(innerIter);
        final KeyValueIterator<Windowed<Bytes>, byte[]> result = adapter.findSessions(10L, 20L);
        assertAddsEmptyHeaders(result);
    }

    @Test
    public void shouldWrapFetchIterator() {
        final KeyValueIterator<Windowed<Bytes>, byte[]> innerIter = innerIteratorWithRawValue();
        when(innerStore.fetch(KEY)).thenReturn(innerIter);
        final KeyValueIterator<Windowed<Bytes>, byte[]> result = adapter.fetch(KEY);
        assertAddsEmptyHeaders(result);
    }

    @Test
    public void shouldWrapBackwardFetchIterator() {
        final KeyValueIterator<Windowed<Bytes>, byte[]> innerIter = innerIteratorWithRawValue();
        when(innerStore.backwardFetch(KEY)).thenReturn(innerIter);
        final KeyValueIterator<Windowed<Bytes>, byte[]> result = adapter.backwardFetch(KEY);
        assertAddsEmptyHeaders(result);
    }

    @Test
    public void shouldWrapFetchWithKeyRangeIterator() {
        final KeyValueIterator<Windowed<Bytes>, byte[]> innerIter = innerIteratorWithRawValue();
        when(innerStore.fetch(KEY_FROM, KEY_TO)).thenReturn(innerIter);
        final KeyValueIterator<Windowed<Bytes>, byte[]> result = adapter.fetch(KEY_FROM, KEY_TO);
        assertAddsEmptyHeaders(result);
    }

    @Test
    public void shouldWrapBackwardFetchWithKeyRangeIterator() {
        final KeyValueIterator<Windowed<Bytes>, byte[]> innerIter = innerIteratorWithRawValue();
        when(innerStore.backwardFetch(KEY_FROM, KEY_TO)).thenReturn(innerIter);
        final KeyValueIterator<Windowed<Bytes>, byte[]> result = adapter.backwardFetch(KEY_FROM, KEY_TO);
        assertAddsEmptyHeaders(result);
    }

    @Test
    public void shouldDelegateRemove() {
        adapter.remove(SESSION_KEY);
        verify(innerStore).remove(SESSION_KEY);
    }

    @Test
    public void shouldDelegateInit() {
        final StateStoreContext context = mock(StateStoreContext.class);
        final StateStore root = mock(StateStore.class);
        adapter.init(context, root);
        verify(innerStore).init(context, root);
    }

    @Test
    public void shouldDelegateClose() {
        adapter.close();
        verify(innerStore).close();
    }

    @Test
    public void shouldReturnPersistentTrue() {
        assertTrue(adapter.persistent());
    }

    @Test
    public void shouldDelegateIsOpen() {
        when(innerStore.isOpen()).thenReturn(true);
        assertTrue(adapter.isOpen());
    }

    @Test
    public void shouldDelegateName() {
        when(innerStore.name()).thenReturn("test-store");
        assertEquals("test-store", adapter.name());
    }

    @Test
    public void shouldDelegateCommit() {
        final Map<TopicPartition, Long> changelogOffsets = Map.of(new TopicPartition("changelog", 0), 7L);
        adapter.commit(changelogOffsets);
        verify(innerStore).commit(changelogOffsets);
    }

    @SuppressWarnings("deprecation")
    @Test
    public void shouldDelegateManagesOffsets() {
        when(innerStore.managesOffsets()).thenReturn(true);
        assertTrue(adapter.managesOffsets());
    }

    @Test
    public void shouldDelegateCommittedOffset() {
        final TopicPartition partition = new TopicPartition("changelog", 0);
        when(innerStore.committedOffset(partition)).thenReturn(7L);
        assertEquals(7L, adapter.committedOffset(partition));
    }

    @Test
    public void shouldDelegateApproximateNumUncommittedBytes() {
        when(innerStore.approximateNumUncommittedBytes()).thenReturn(123L);
        assertEquals(123L, adapter.approximateNumUncommittedBytes());
    }

    @Test
    public void shouldDelegateGetPosition() {
        final Position position = Position.emptyPosition();
        when(innerStore.getPosition()).thenReturn(position);
        assertSame(position, adapter.getPosition());
    }

    @SuppressWarnings("unchecked")
    @Test
    public void shouldDelegateQueryToInnerStore() {
        final QueryResult<Void> expectedResult = QueryResult.forFailure(
            FailureReason.UNKNOWN_QUERY_TYPE, "unknown");
        when(innerStore.query(any(Query.class), any(PositionBound.class), any(QueryConfig.class)))
            .thenReturn(expectedResult);

        final Query<Void> query = new Query<Void>() { };
        final QueryResult<Void> result = adapter.query(query, PositionBound.unbounded(), new QueryConfig(false));
        assertTrue(result.isFailure());
        assertEquals(FailureReason.UNKNOWN_QUERY_TYPE, result.getFailureReason());
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    @Test
    public void shouldConvertValueOnWindowRangeQuery() {
        final KeyValueIterator<Windowed<Bytes>, byte[]> innerIter = innerIteratorWithRawValue();
        final QueryResult<KeyValueIterator<Windowed<Bytes>, byte[]>> innerResult =
            QueryResult.forResult(innerIter);
        when(innerStore.query(any(WindowRangeQuery.class), any(PositionBound.class), any(QueryConfig.class)))
            .thenReturn((QueryResult) innerResult);

        final WindowRangeQuery<Bytes, byte[]> query = WindowRangeQuery.withKey(KEY);
        final QueryResult<KeyValueIterator<Windowed<Bytes>, byte[]>> result =
            adapter.query(query, PositionBound.unbounded(), new QueryConfig(false));

        assertTrue(result.isSuccess(), "Expected WindowRangeQuery to succeed");
        // Assert on the converted value, not just the iterator type: this proves
        // the timestampedToHeaders conversion (empty headers prepended) is wired here.
        assertAddsEmptyHeaders(result.getResult());
    }

    @SuppressWarnings("unchecked")
    @Test
    public void shouldAddExecutionInfoOnQuery() {
        final QueryResult<Void> expectedResult = QueryResult.forFailure(
            FailureReason.UNKNOWN_QUERY_TYPE, "unknown");
        when(innerStore.query(any(Query.class), any(PositionBound.class), any(QueryConfig.class)))
            .thenReturn(expectedResult);

        final Query<Void> query = new Query<Void>() { };
        final QueryResult<Void> result = adapter.query(query, PositionBound.unbounded(), new QueryConfig(true));
        assertTrue(result.getExecutionInfo().stream()
            .anyMatch(info -> info.contains("SessionToHeadersStoreAdapter")));
    }

    @Test
    public void shouldStripHeadersFromRawAggregationValue() {
        final byte[] result = Utils.rawAggregation(VALUE_WITH_EMPTY_HEADERS);
        assertArrayEquals(RAW_VALUE, result);
    }

    @Test
    public void shouldReturnNullFromRawAggregationValueForNull() {
        assertNull(Utils.rawAggregation(null));
    }

    @Test
    public void shouldReportRetentionPeriodOfUnderlyingStore() {
        final long retentionMs = 60_000L;
        @SuppressWarnings("unchecked")
        final SessionStore<Bytes, byte[]> retentionAwareStore =
            mock(SessionStore.class, withSettings().extraInterfaces(WithRetentionPeriod.class));
        when(retentionAwareStore.persistent()).thenReturn(true);
        when(((WithRetentionPeriod) retentionAwareStore).retentionPeriod()).thenReturn(retentionMs);

        // typed as StateStore so this compiles, and fails, when the adapter does not expose it
        final StateStore store = new SessionToHeadersStoreAdapter(retentionAwareStore);

        assertInstanceOf(WithRetentionPeriod.class, store);
        assertEquals(retentionMs, ((WithRetentionPeriod) store).retentionPeriod());
    }

    @Test
    public void shouldPropagateReadOnlyToInnerStoreWithFormatConversion() {
        final ReadOnlySessionStore<Bytes, byte[]> innerView = mock(ReadOnlySessionStore.class);
        final Bytes key = new Bytes("k".getBytes(StandardCharsets.UTF_8));
        final byte[] committedPlain = "committed".getBytes(StandardCharsets.UTF_8);

        when(innerStore.readOnly(IsolationLevel.READ_COMMITTED)).thenReturn(innerView);
        when(innerView.fetchSession(key, 0L, 10L)).thenReturn(committedPlain);

        final ReadOnlySessionStore<Bytes, byte[]> view = adapter.readOnly(IsolationLevel.READ_COMMITTED);

        assertNotSame(adapter, view);
        assertArrayEquals(convertToHeaderFormat(committedPlain), view.fetchSession(key, 0L, 10L));
        verify(innerStore).readOnly(IsolationLevel.READ_COMMITTED);
    }

    // Instant overloads delegate to the long-based overloads; verify conversion still happens.
    @Test
    public void shouldConvertFetchSessionViaInstantOverload() {
        when(innerStore.fetchSession(KEY, 10L, 20L)).thenReturn(RAW_VALUE);
        final byte[] result = adapter.fetchSession(KEY, Instant.ofEpochMilli(10L), Instant.ofEpochMilli(20L));
        assertArrayEquals(VALUE_WITH_EMPTY_HEADERS, result);
    }

    @Test
    public void shouldWrapFindSessionsViaInstantOverload() {
        final KeyValueIterator<Windowed<Bytes>, byte[]> innerIter = innerIteratorWithRawValue();
        when(innerStore.findSessions(KEY, 10L, 20L)).thenReturn(innerIter);
        final KeyValueIterator<Windowed<Bytes>, byte[]> result =
            adapter.findSessions(KEY, Instant.ofEpochMilli(10L), Instant.ofEpochMilli(20L));
        assertAddsEmptyHeaders(result);
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("readOnlyViewAccessors")
    public void shouldConvertReadOnlyIteratorValues(final ReadOnlyViewAccessor accessor) {
        final ReadOnlySessionStore<Bytes, byte[]> innerView = mock(ReadOnlySessionStore.class);
        final KeyValueIterator<Windowed<Bytes>, byte[]> innerIterator = mock(KeyValueIterator.class);
        when(innerStore.readOnly(IsolationLevel.READ_COMMITTED)).thenReturn(innerView);
        when(accessor.apply(innerView)).thenReturn(innerIterator);
        when(innerIterator.hasNext()).thenReturn(true, true, false);
        when(innerIterator.peekNextKey()).thenReturn(SESSION_KEY);
        when(innerIterator.next()).thenReturn(KeyValue.pair(SESSION_KEY, RAW_VALUE), KeyValue.pair(SESSION_KEY, null));

        try (final KeyValueIterator<Windowed<Bytes>, byte[]> iterator = accessor.apply(adapter.readOnly(IsolationLevel.READ_COMMITTED))) {
            assertEquals(SESSION_KEY, iterator.peekNextKey());
            assertAddsEmptyHeaders(iterator);
            assertTrue(iterator.hasNext());
            assertNull(iterator.next().value);
            assertFalse(iterator.hasNext());
        }
        verify(innerIterator).close();
        verify(innerStore).readOnly(IsolationLevel.READ_COMMITTED);
    }

    private static Stream<Arguments> readOnlyViewAccessors() {
        return Stream.of(
            Arguments.of(Named.of("findSessions", (ReadOnlyViewAccessor) view -> view.findSessions(KEY, 10L, 20L))),
            Arguments.of(Named.of("backwardFindSessions", (ReadOnlyViewAccessor) view -> view.backwardFindSessions(KEY, 10L, 20L))),
            Arguments.of(Named.of("keyRangeFindSessions", (ReadOnlyViewAccessor) view -> view.findSessions(KEY_FROM, KEY_TO, 10L, 20L))),
            Arguments.of(Named.of("keyRangeBackwardFindSessions", (ReadOnlyViewAccessor) view -> view.backwardFindSessions(KEY_FROM, KEY_TO, 10L, 20L))),
            Arguments.of(Named.of("fetch", (ReadOnlyViewAccessor) view -> view.fetch(KEY))),
            Arguments.of(Named.of("backwardFetch", (ReadOnlyViewAccessor) view -> view.backwardFetch(KEY))),
            Arguments.of(Named.of("keyRangeFetch", (ReadOnlyViewAccessor) view -> view.fetch(KEY_FROM, KEY_TO))),
            Arguments.of(Named.of("keyRangeBackwardFetch", (ReadOnlyViewAccessor) view -> view.backwardFetch(KEY_FROM, KEY_TO)))
        );
    }

    @FunctionalInterface
    private interface ReadOnlyViewAccessor {
        KeyValueIterator<Windowed<Bytes>, byte[]> apply(ReadOnlySessionStore<Bytes, byte[]> view);
    }
}
