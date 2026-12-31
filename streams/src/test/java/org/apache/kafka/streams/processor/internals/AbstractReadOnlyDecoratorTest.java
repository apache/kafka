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
package org.apache.kafka.streams.processor.internals;

import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.streams.processor.StateStore;
import org.apache.kafka.streams.processor.internals.AbstractReadOnlyDecorator.KeyValueStoreReadOnlyDecorator;
import org.apache.kafka.streams.processor.internals.AbstractReadOnlyDecorator.SessionStoreReadOnlyDecorator;
import org.apache.kafka.streams.processor.internals.AbstractReadOnlyDecorator.SessionStoreWithHeadersReadOnlyDecorator;
import org.apache.kafka.streams.processor.internals.AbstractReadOnlyDecorator.TimestampedKeyValueStoreReadOnlyDecorator;
import org.apache.kafka.streams.processor.internals.AbstractReadOnlyDecorator.TimestampedKeyValueStoreReadOnlyDecoratorWithHeaders;
import org.apache.kafka.streams.processor.internals.AbstractReadOnlyDecorator.TimestampedWindowStoreReadOnlyDecorator;
import org.apache.kafka.streams.processor.internals.AbstractReadOnlyDecorator.TimestampedWindowStoreWithHeadersReadOnlyDecorator;
import org.apache.kafka.streams.processor.internals.AbstractReadOnlyDecorator.VersionedKeyValueStoreReadOnlyDecorator;
import org.apache.kafka.streams.processor.internals.AbstractReadOnlyDecorator.VersionedKeyValueStoreWithHeadersReadOnlyDecorator;
import org.apache.kafka.streams.processor.internals.AbstractReadOnlyDecorator.WindowStoreReadOnlyDecorator;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.streams.state.SessionStore;
import org.apache.kafka.streams.state.SessionStoreWithHeaders;
import org.apache.kafka.streams.state.TimestampedKeyValueStore;
import org.apache.kafka.streams.state.TimestampedKeyValueStoreWithHeaders;
import org.apache.kafka.streams.state.TimestampedWindowStore;
import org.apache.kafka.streams.state.TimestampedWindowStoreWithHeaders;
import org.apache.kafka.streams.state.ValueTimestampHeaders;
import org.apache.kafka.streams.state.VersionedKeyValueStore;
import org.apache.kafka.streams.state.VersionedKeyValueStoreWithHeaders;
import org.apache.kafka.streams.state.VersionedRecordWithHeaders;
import org.apache.kafka.streams.state.WindowStore;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.stream.Stream;

import static org.apache.kafka.streams.processor.internals.AbstractReadOnlyDecorator.getReadOnlyStore;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class AbstractReadOnlyDecoratorTest {

    // Dispatch tests pin getReadOnlyStore to the exact decorator per store type. Because the
    // *WithHeaders interfaces extend their base store interface, a reordered/removed instanceof check
    // would silently fall through to the base decorator; asserting the exact class catches that.
    // The instance-of check guards the other half: a decorator that stops implementing the store
    // interface it wraps makes callers casting to that interface fail with ClassCastException.
    private static Stream<Arguments> storeTypes() {
        return Stream.of(
            Arguments.of(TimestampedKeyValueStoreWithHeaders.class, TimestampedKeyValueStoreReadOnlyDecoratorWithHeaders.class),
            Arguments.of(TimestampedKeyValueStore.class, TimestampedKeyValueStoreReadOnlyDecorator.class),
            Arguments.of(VersionedKeyValueStoreWithHeaders.class, VersionedKeyValueStoreWithHeadersReadOnlyDecorator.class),
            Arguments.of(VersionedKeyValueStore.class, VersionedKeyValueStoreReadOnlyDecorator.class),
            Arguments.of(KeyValueStore.class, KeyValueStoreReadOnlyDecorator.class),
            Arguments.of(TimestampedWindowStoreWithHeaders.class, TimestampedWindowStoreWithHeadersReadOnlyDecorator.class),
            Arguments.of(TimestampedWindowStore.class, TimestampedWindowStoreReadOnlyDecorator.class),
            Arguments.of(WindowStore.class, WindowStoreReadOnlyDecorator.class),
            Arguments.of(SessionStoreWithHeaders.class, SessionStoreWithHeadersReadOnlyDecorator.class),
            Arguments.of(SessionStore.class, SessionStoreReadOnlyDecorator.class)
        );
    }

    @ParameterizedTest(name = "{0} -> {1}")
    @MethodSource("storeTypes")
    public void shouldWrapWithMatchingDecorator(final Class<? extends StateStore> storeType,
                                                final Class<? extends StateStore> expectedDecorator) {
        final StateStore decorated = getReadOnlyStore(mock(storeType));
        assertEquals(expectedDecorator, decorated.getClass());
        assertInstanceOf(storeType, decorated);
    }

    @Test
    public void shouldReturnUnknownStoreTypeUnwrapped() {
        final StateStore store = mock(StateStore.class);
        assertSame(store, getReadOnlyStore(store));
    }

    @SuppressWarnings("unchecked")
    @Test
    public void shouldOnlyAllowReadsOnVersionedKeyValueStoreWithHeaders() {
        final VersionedKeyValueStoreWithHeaders<String, String> inner = mock(VersionedKeyValueStoreWithHeaders.class);
        final VersionedRecordWithHeaders<String> record = new VersionedRecordWithHeaders<>("v", 10L, new RecordHeaders());
        when(inner.get("k")).thenReturn(record);
        when(inner.get("k", 15L)).thenReturn(record);

        final VersionedKeyValueStoreWithHeaders<String, String> store =
            (VersionedKeyValueStoreWithHeaders<String, String>) getReadOnlyStore(inner);

        assertSame(record, store.get("k"));
        assertSame(record, store.get("k", 15L));
        assertThrows(UnsupportedOperationException.class,
            () -> store.put("k", ValueTimestampHeaders.make("v", 10L, new RecordHeaders())));
        assertThrows(UnsupportedOperationException.class, () -> store.delete("k", 30L));
    }

    // flush/init/close and the KeyValueStore writes are covered by ProcessorContextImplTest's
    // global*StoreShouldBeReadOnly tests; commit is not, and is shared by every decorator.
    @Test
    public void shouldThrowOnCommit() {
        final StateStore store = getReadOnlyStore(mock(KeyValueStore.class));
        final UnsupportedOperationException e = assertThrows(UnsupportedOperationException.class,
            () -> store.commit(null));
        assertEquals(AbstractReadOnlyDecorator.ERROR_MESSAGE, e.getMessage());
    }
}
