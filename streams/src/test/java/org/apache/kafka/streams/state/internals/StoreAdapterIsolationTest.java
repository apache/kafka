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
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.StoreQueryParameters;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.kstream.Windowed;
import org.apache.kafka.streams.kstream.internals.SessionWindow;
import org.apache.kafka.streams.processor.internals.StreamThread;
import org.apache.kafka.streams.processor.internals.Task;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.streams.state.QueryableStoreTypes;
import org.apache.kafka.streams.state.ReadOnlyKeyValueStore;
import org.apache.kafka.streams.state.ReadOnlySessionStore;
import org.apache.kafka.streams.state.ReadOnlyWindowStore;
import org.apache.kafka.streams.state.Stores;
import org.apache.kafka.streams.state.TimestampedKeyValueStoreWithHeaders;
import org.apache.kafka.streams.state.ValueTimestampHeaders;
import org.apache.kafka.test.InternalMockProcessorContext;
import org.apache.kafka.test.StreamsTestUtils;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.time.Duration;
import java.util.Map;
import java.util.Properties;
import java.util.Set;

import static org.apache.kafka.common.IsolationLevel.READ_COMMITTED;
import static org.apache.kafka.common.IsolationLevel.READ_UNCOMMITTED;
import static org.apache.kafka.streams.state.HeadersBytesStore.convertFromPlainToHeaderFormat;
import static org.apache.kafka.streams.state.HeadersBytesStore.convertToHeaderFormat;
import static org.apache.kafka.streams.state.TimestampedBytesStore.convertToTimestampedFormat;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class StoreAdapterIsolationTest {
    private static final Bytes KEY = Bytes.wrap(new byte[] {1});
    private static final byte[] VALUE = {2, 3};

    private InternalMockProcessorContext<?, ?> context;

    @BeforeEach
    public void setUp(@TempDir final File stateDir) {
        final Properties props = StreamsTestUtils.getStreamsConfig();
        props.setProperty(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, StreamsConfig.EXACTLY_ONCE_V2);
        props.setProperty(StreamsConfig.TRANSACTIONAL_STATE_STORES_CONFIG, "true");
        context = new InternalMockProcessorContext<>(stateDir, new StreamsConfig(props));
    }

    @Test
    public void shouldIsolatePlainToHeadersKeyValueReads() {
        assertKeyValueIsolation(new PlainToHeadersStoreAdapter(Stores.persistentKeyValueStore("kv").get()),
            convertFromPlainToHeaderFormat(VALUE));
    }

    @Test
    public void shouldIsolateTimestampedToHeadersKeyValueReads() {
        assertKeyValueIsolation(new TimestampedToHeadersStoreAdapter(Stores.persistentTimestampedKeyValueStore("kv").get()),
            Utils.rawValueTimestampHeaders(VALUE, 42L));
    }

    @Test
    public void shouldIsolatePlainToTimestampedKeyValueReads() {
        assertKeyValueIsolation(new KeyValueToTimestampedKeyValueByteStoreAdapter(Stores.persistentKeyValueStore("kv").get()),
            convertToTimestampedFormat(VALUE));
    }

    private void assertKeyValueIsolation(final KeyValueStore<Bytes, byte[]> adapter, final byte[] value) {
        adapter.init(context, adapter);
        try {
            adapter.put(KEY, value);
            final ReadOnlyKeyValueStore<Bytes, byte[]> committed = adapter.readOnly(READ_COMMITTED);
            final ReadOnlyKeyValueStore<Bytes, byte[]> uncommitted = adapter.readOnly(READ_UNCOMMITTED);

            assertNull(committed.get(KEY));
            assertArrayEquals(value, uncommitted.get(KEY));

            adapter.commit(Map.of());
            assertArrayEquals(value, committed.get(KEY));
        } finally {
            adapter.close();
        }
    }

    @Test
    public void shouldIsolatePlainToTimestampedWindowReads() {
        final WindowToTimestampedWindowByteStoreAdapter adapter = new WindowToTimestampedWindowByteStoreAdapter(
            Stores.persistentWindowStore("window", Duration.ofMinutes(1), Duration.ofSeconds(10), false).get());
        final byte[] value = convertToTimestampedFormat(VALUE);
        adapter.init(context, adapter);
        try {
            adapter.put(KEY, value, 1000L);
            final ReadOnlyWindowStore<Bytes, byte[]> committed = adapter.readOnly(READ_COMMITTED);
            final ReadOnlyWindowStore<Bytes, byte[]> uncommitted = adapter.readOnly(READ_UNCOMMITTED);

            assertNull(committed.fetch(KEY, 1000L));
            assertArrayEquals(value, uncommitted.fetch(KEY, 1000L));

            adapter.commit(Map.of());
            assertArrayEquals(value, committed.fetch(KEY, 1000L));
        } finally {
            adapter.close();
        }
    }

    @Test
    public void shouldIsolateSessionToHeadersReads() {
        final SessionToHeadersStoreAdapter adapter = new SessionToHeadersStoreAdapter(
            Stores.persistentSessionStore("session", Duration.ofMinutes(1)).get());
        final byte[] value = convertToHeaderFormat(VALUE);
        adapter.init(context, adapter);
        try {
            adapter.put(new Windowed<>(KEY, new SessionWindow(10L, 20L)), value);
            final ReadOnlySessionStore<Bytes, byte[]> committed = adapter.readOnly(READ_COMMITTED);
            final ReadOnlySessionStore<Bytes, byte[]> uncommitted = adapter.readOnly(READ_UNCOMMITTED);

            assertNull(committed.fetchSession(KEY, 10L, 20L));
            assertArrayEquals(value, uncommitted.fetchSession(KEY, 10L, 20L));

            adapter.commit(Map.of());
            assertArrayEquals(value, committed.fetchSession(KEY, 10L, 20L));
        } finally {
            adapter.close();
        }
    }

    @Test
    public void shouldIsolatePlainKeyValueQueriesThroughHeadersFacade() {
        final TimestampedKeyValueStoreWithHeaders<String, String> store = Stores.timestampedKeyValueStoreWithHeadersBuilder(
            Stores.persistentKeyValueStore("kv"), Serdes.String(), Serdes.String())
            .withLoggingDisabled()
            .withCachingDisabled()
            .build();
        store.init(context, store);
        try {
            final Task task = mock(Task.class);
            when(task.store(store.name())).thenReturn(store);
            final StreamThread thread = mock(StreamThread.class);
            when(thread.state()).thenReturn(StreamThread.State.RUNNING);
            when(thread.readOnlyActiveTasks()).thenReturn(Set.of(task));

            final QueryableStoreProvider provider = new QueryableStoreProvider(
                new GlobalStateStoreProvider(Map.of()), () -> READ_UNCOMMITTED);
            provider.addStoreProviderForThread("thread", new StreamThreadStateStoreProvider(thread));
            final ReadOnlyKeyValueStore<String, String> query = provider.store(
                StoreQueryParameters.fromNameAndType(store.name(), QueryableStoreTypes.keyValueStore()));
            final ReadOnlyKeyValueStore<String, String> committed = query.readOnly(READ_COMMITTED);
            final ReadOnlyKeyValueStore<String, String> uncommitted = query.readOnly(READ_UNCOMMITTED);

            store.put("key", ValueTimestampHeaders.make("old", 10L, new RecordHeaders()));
            store.commit(Map.of());
            store.put("key", ValueTimestampHeaders.make("new", 20L, new RecordHeaders()));

            assertEquals("old", committed.get("key"));
            assertEquals("new", uncommitted.get("key"));

            store.commit(Map.of());
            assertEquals("new", committed.get("key"));
        } finally {
            store.close();
        }
    }
}
