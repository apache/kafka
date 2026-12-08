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

import org.apache.kafka.common.MetricName;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.metrics.KafkaMetric;
import org.apache.kafka.common.metrics.Metrics;
import org.apache.kafka.common.metrics.Sensor;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.serialization.Serdes.StringSerde;
import org.apache.kafka.common.serialization.Serializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.common.utils.MockTime;
import org.apache.kafka.common.utils.Time;
import org.apache.kafka.streams.processor.TaskId;
import org.apache.kafka.streams.processor.internals.InternalProcessorContext;
import org.apache.kafka.streams.processor.internals.ProcessorStateManager;
import org.apache.kafka.streams.processor.internals.metrics.StreamsMetricsImpl;
import org.apache.kafka.streams.query.FailureReason;
import org.apache.kafka.streams.query.Position;
import org.apache.kafka.streams.query.QueryResult;
import org.apache.kafka.streams.query.VersionedKeyQuery;
import org.apache.kafka.streams.state.ValueTimestampHeaders;
import org.apache.kafka.streams.state.VersionedBytesStore;
import org.apache.kafka.streams.state.VersionedRecordWithHeaders;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.apache.kafka.common.utils.Utils.mkEntry;
import static org.apache.kafka.common.utils.Utils.mkMap;
import static org.apache.kafka.streams.state.VersionedKeyValueStore.PUT_RETURN_CODE_VALID_TO_UNDEFINED;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.STRICT_STUBS)
public class MeteredVersionedKeyValueStoreWithHeadersTest {

    private static final String STORE_NAME = "versioned_store_with_headers";
    private static final Serde<String> STRING_SERDE = new StringSerde();
    private static final String METRICS_SCOPE = "scope";
    private static final String STORE_LEVEL_GROUP = "stream-state-metrics";
    private static final String APPLICATION_ID = "test-app";
    private static final TaskId TASK_ID = new TaskId(0, 0, "My-Topology");

    private static final String KEY = "k";
    private static final String VALUE = "v";
    private static final long TIMESTAMP = 10L;
    private static final Bytes RAW_KEY = new Bytes(STRING_SERDE.serializer().serialize(null, KEY));
    private static final byte[] RAW_VALUE = STRING_SERDE.serializer().serialize(null, VALUE);

    private final VersionedBytesStore inner = mock(VersionedBytesStore.class);
    private final Metrics metrics = new Metrics();
    private final Time mockTime = new MockTime();
    private final String threadId = Thread.currentThread().getName();
    private final InternalProcessorContext<?, ?> context = mock(InternalProcessorContext.class);
    private Map<String, String> tags;

    private MeteredVersionedKeyValueStoreWithHeaders<String, String> store;

    @BeforeEach
    public void setUp() {
        when(inner.name()).thenReturn(STORE_NAME);
        when(context.metrics()).thenReturn(new StreamsMetricsImpl(metrics, "test", mockTime));
        when(context.applicationId()).thenReturn(APPLICATION_ID);
        when(context.taskId()).thenReturn(TASK_ID);

        metrics.config().recordLevel(Sensor.RecordingLevel.DEBUG);
        tags = mkMap(
            mkEntry("thread-id", threadId),
            mkEntry("task-id", TASK_ID.toString()),
            mkEntry(METRICS_SCOPE + "-state-id", STORE_NAME)
        );

        store = newMeteredStore(STRING_SERDE, STRING_SERDE);
    }

    private MeteredVersionedKeyValueStoreWithHeaders<String, String> newMeteredStore(final Serde<String> keySerde,
                                                                                    final Serde<String> valueSerde) {
        final MeteredVersionedKeyValueStoreWithHeaders<String, String> meteredStore =
            new MeteredVersionedKeyValueStoreWithHeaders<>(inner, METRICS_SCOPE, mockTime, keySerde, valueSerde);
        meteredStore.init(context, meteredStore);
        return meteredStore;
    }

    private static Headers headers(final String key, final String value) {
        final Headers headers = new RecordHeaders();
        headers.add(key, value.getBytes(StandardCharsets.UTF_8));
        return headers;
    }

    @Test
    public void shouldDelegateInit() {
        verify(inner).init(context, store);
    }

    @Test
    public void shouldDelegateAndRecordMetricsOnPutWithHeaders() {
        final Headers headers = headers("h", "1");
        when(inner.put(RAW_KEY, Utils.rawValueWithHeaders(RAW_VALUE, headers), TIMESTAMP))
            .thenReturn(PUT_RETURN_CODE_VALID_TO_UNDEFINED);

        final long validTo = store.put(KEY, ValueTimestampHeaders.make(VALUE, TIMESTAMP, headers));

        assertEquals(PUT_RETURN_CODE_VALID_TO_UNDEFINED, validTo);
        assertTrue((Double) getMetric("put-rate").metricValue() > 0);
    }

    @Test
    public void shouldPutWithEmptyHeaders() {
        when(inner.put(RAW_KEY, Utils.rawValueWithHeaders(RAW_VALUE, new RecordHeaders()), TIMESTAMP))
            .thenReturn(PUT_RETURN_CODE_VALID_TO_UNDEFINED);

        final long validTo = store.put(KEY, ValueTimestampHeaders.make(VALUE, TIMESTAMP, null));

        assertEquals(PUT_RETURN_CODE_VALID_TO_UNDEFINED, validTo);
    }

    @Test
    public void shouldDelegatePutWithNullValueAsDelete() {
        when(inner.put(eq(RAW_KEY), isNull(), eq(TIMESTAMP))).thenReturn(PUT_RETURN_CODE_VALID_TO_UNDEFINED);

        final long validTo = store.put(KEY, ValueTimestampHeaders.makeAllowNullable(null, TIMESTAMP, headers("h", "1")));

        assertEquals(PUT_RETURN_CODE_VALID_TO_UNDEFINED, validTo);
    }

    @Test
    public void shouldStoreHeadersAddedByValueSerializer() {
        store.close();
        store = newMeteredStore(STRING_SERDE, headerAddingSerde("added-by-value-serializer"));

        final Headers storedHeaders = putAndCaptureStoredHeaders();

        assertArrayEquals("1".getBytes(StandardCharsets.UTF_8), storedHeaders.lastHeader("h").value());
        assertArrayEquals(new byte[] {1}, storedHeaders.lastHeader("added-by-value-serializer").value());
    }

    @Test
    public void shouldStoreHeadersAddedByKeySerializer() {
        store.close();
        store = newMeteredStore(headerAddingSerde("added-by-key-serializer"), STRING_SERDE);

        final Headers storedHeaders = putAndCaptureStoredHeaders();

        assertArrayEquals("1".getBytes(StandardCharsets.UTF_8), storedHeaders.lastHeader("h").value());
        assertArrayEquals(new byte[] {1}, storedHeaders.lastHeader("added-by-key-serializer").value());
    }

    private Headers putAndCaptureStoredHeaders() {
        final ArgumentCaptor<byte[]> rawValue = ArgumentCaptor.forClass(byte[].class);
        when(inner.put(eq(RAW_KEY), rawValue.capture(), eq(TIMESTAMP))).thenReturn(PUT_RETURN_CODE_VALID_TO_UNDEFINED);

        store.put(KEY, ValueTimestampHeaders.make(VALUE, TIMESTAMP, headers("h", "1")));

        return Utils.headers(rawValue.getValue());
    }

    private static Serde<String> headerAddingSerde(final String headerKey) {
        return Serdes.serdeFrom(
            new StringSerializer() {
                @Override
                public byte[] serialize(final String topic, final Headers headers, final String data) {
                    headers.add(headerKey, new byte[] {1});
                    return super.serialize(topic, headers, data);
                }
            },
            new StringDeserializer()
        );
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void shouldDelegateAndRecordMetricsOnGet(final boolean withTimestamp) {
        final Headers headers = headers("h", "1");
        final byte[] rawValueTimestampHeaders = Utils.rawValueTimestampHeaders(RAW_VALUE, TIMESTAMP, headers);

        final VersionedRecordWithHeaders<String> result;
        if (withTimestamp) {
            when(inner.get(RAW_KEY, TIMESTAMP)).thenReturn(rawValueTimestampHeaders);
            result = store.get(KEY, TIMESTAMP);
        } else {
            when(inner.get(RAW_KEY)).thenReturn(rawValueTimestampHeaders);
            result = store.get(KEY);
        }

        assertEquals(new VersionedRecordWithHeaders<>(VALUE, TIMESTAMP, headers), result);
        assertTrue((Double) getMetric("get-rate").metricValue() > 0);
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    @Test
    public void shouldNotThrowExceptionIfSerdesCorrectlySetFromProcessorContext() {
        when(context.keySerde()).thenReturn((Serde) Serdes.String());
        when(context.valueSerde()).thenReturn((Serde) Serdes.Long());
        store.close();
        final MeteredVersionedKeyValueStoreWithHeaders<String, Long> storeWithContextSerdes =
            new MeteredVersionedKeyValueStoreWithHeaders<>(inner, METRICS_SCOPE, mockTime, null, null);
        storeWithContextSerdes.init(context, storeWithContextSerdes);
        final Headers headers = headers("h", "1");
        final byte[] rawLong = Serdes.Long().serializer().serialize(null, 42L);
        when(inner.get(RAW_KEY)).thenReturn(Utils.rawValueTimestampHeaders(rawLong, TIMESTAMP, headers));

        storeWithContextSerdes.put(KEY, ValueTimestampHeaders.make(42L, TIMESTAMP, headers));

        verify(inner).put(RAW_KEY, Utils.rawValueWithHeaders(rawLong, headers), TIMESTAMP);
        assertEquals(new VersionedRecordWithHeaders<>(42L, TIMESTAMP, headers), storeWithContextSerdes.get(KEY));
    }

    @Test
    public void shouldPassChangelogTopicNameToStateStoreSerde() {
        final String changelogTopicName = "changelog-topic";
        when(context.changelogFor(STORE_NAME)).thenReturn(changelogTopicName);
        doShouldPassChangelogTopicNameToStateStoreSerde(changelogTopicName);
    }

    @Test
    public void shouldPassDefaultChangelogTopicNameToStateStoreSerdeIfLoggingDisabled() {
        final String defaultChangelogTopicName =
            ProcessorStateManager.storeChangelogTopic(APPLICATION_ID, STORE_NAME, TASK_ID.topologyName());
        when(context.changelogFor(STORE_NAME)).thenReturn(null);
        doShouldPassChangelogTopicNameToStateStoreSerde(defaultChangelogTopicName);
    }

    @SuppressWarnings("unchecked")
    private void doShouldPassChangelogTopicNameToStateStoreSerde(final String changelogTopicName) {
        // recreate store with mock serdes
        final Serde<String> keySerde = mock(Serde.class);
        final Serializer<String> keySerializer = mock(Serializer.class);
        final Serde<String> valueSerde = mock(Serde.class);
        final Serializer<String> valueSerializer = mock(Serializer.class);
        final Deserializer<String> valueDeserializer = mock(Deserializer.class);
        when(keySerde.serializer()).thenReturn(keySerializer);
        when(valueSerde.serializer()).thenReturn(valueSerializer);
        when(valueSerde.deserializer()).thenReturn(valueDeserializer);
        store.close();
        store = newMeteredStore(keySerde, valueSerde);
        final Headers headers = headers("h", "1");

        store.put(KEY, ValueTimestampHeaders.make(VALUE, TIMESTAMP, headers));

        verify(keySerializer).serialize(changelogTopicName, headers, KEY);
        verify(valueSerializer).serialize(changelogTopicName, headers, VALUE);
        verify(keySerializer, never()).serialize(changelogTopicName, KEY);
        verify(valueSerializer, never()).serialize(changelogTopicName, VALUE);
    }

    @Test
    public void shouldDelegateAndRecordMetricsOnDelete() {
        final Headers headers = headers("h", "1");
        when(inner.delete(RAW_KEY, TIMESTAMP)).thenReturn(Utils.rawValueTimestampHeaders(RAW_VALUE, TIMESTAMP, headers));

        final VersionedRecordWithHeaders<String> result = store.delete(KEY, TIMESTAMP);

        assertEquals(new VersionedRecordWithHeaders<>(VALUE, TIMESTAMP, headers), result);
        assertTrue((Double) getMetric("delete-rate").metricValue() > 0);
    }

    @Test
    public void shouldReturnNullIfInnerReturnsNull() {
        when(inner.get(RAW_KEY)).thenReturn(null);
        when(inner.get(RAW_KEY, TIMESTAMP)).thenReturn(null);
        when(inner.delete(RAW_KEY, TIMESTAMP)).thenReturn(null);

        assertNull(store.get(KEY));
        assertNull(store.get(KEY, TIMESTAMP));
        assertNull(store.delete(KEY, TIMESTAMP));
    }

    @Test
    public void shouldNotModifyInputRecordHeadersOnDelete() {
        store.close();
        store = newMeteredStore(headerAddingSerde("added-by-key-serializer"), STRING_SERDE);
        final Headers inputHeaders = headers("h", "1");
        when(context.headers()).thenReturn(inputHeaders);

        store.delete(KEY, TIMESTAMP);

        assertEquals(headers("h", "1"), inputHeaders);
    }

    @Test
    public void shouldNotModifyInputHeadersOnPutWithNullValue() {
        store.close();
        store = newMeteredStore(headerAddingSerde("added-by-key-serializer"), STRING_SERDE);
        final Headers inputHeaders = headers("h", "1");

        store.put(KEY, ValueTimestampHeaders.makeAllowNullable(null, TIMESTAMP, inputHeaders));

        assertEquals(headers("h", "1"), inputHeaders);
    }

    @Test
    public void shouldThrowNullPointerOnPutIfKeyIsNull() {
        assertThrows(NullPointerException.class, () -> store.put(null, ValueTimestampHeaders.make(VALUE, TIMESTAMP, null)));
    }

    @Test
    public void shouldThrowNullPointerOnPutIfValueIsNull() {
        assertThrows(NullPointerException.class, () -> store.put(KEY, null));
    }

    @Test
    public void shouldThrowNullPointerOnDeleteIfKeyIsNull() {
        assertThrows(NullPointerException.class, () -> store.delete(null, TIMESTAMP));
    }

    @Test
    public void shouldThrowNullPointerOnGetIfKeyIsNull() {
        assertThrows(NullPointerException.class, () -> store.get(null));
    }

    @Test
    public void shouldThrowNullPointerOnGetWithTimestampIfKeyIsNull() {
        assertThrows(NullPointerException.class, () -> store.get(null, TIMESTAMP));
    }

    @Test
    public void shouldReturnUnknownQueryTypeForIQv2Queries() {
        final QueryResult<?> result = store.query(VersionedKeyQuery.withKey(KEY), null, null);

        assertFalse(result.isSuccess());
        assertEquals(FailureReason.UNKNOWN_QUERY_TYPE, result.getFailureReason());
    }

    @Test
    public void shouldDelegateAndRecordMetricsOnCommit() {
        store.commit(Map.of());

        verify(inner).commit(Map.of());
        assertTrue((Double) getMetric("commit-rate").metricValue() > 0);
    }

    @Test
    public void shouldDelegateAndRemoveMetricsOnClose() {
        assertFalse(storeMetrics().isEmpty());

        store.close();

        verify(inner).close();
        assertTrue(storeMetrics().isEmpty());
    }

    @Test
    public void shouldRemoveMetricsOnCloseEvenIfInnerThrows() {
        doThrow(new RuntimeException("uh oh")).when(inner).close();
        assertFalse(storeMetrics().isEmpty());

        assertThrows(RuntimeException.class, () -> store.close());

        assertTrue(storeMetrics().isEmpty());
    }

    @Test
    public void shouldNotSetFlushListenerIfInnerIsNotCaching() {
        assertFalse(store.setFlushListener(null, false));
    }

    @Test
    public void shouldDelegateName() {
        when(inner.name()).thenReturn(STORE_NAME);

        assertEquals(STORE_NAME, store.name());
    }

    @Test
    public void shouldDelegatePersistent() {
        // `persistent = true` case
        when(inner.persistent()).thenReturn(true);
        assertTrue(store.persistent());

        // `persistent = false` case
        when(inner.persistent()).thenReturn(false);
        assertFalse(store.persistent());
    }

    @Test
    public void shouldDelegateIsOpen() {
        // `isOpen = true` case
        when(inner.isOpen()).thenReturn(true);
        assertTrue(store.isOpen());

        // `isOpen = false` case
        when(inner.isOpen()).thenReturn(false);
        assertFalse(store.isOpen());
    }

    @Test
    public void shouldDelegateGetPosition() {
        final Position position = mock(Position.class);
        when(inner.getPosition()).thenReturn(position);

        assertEquals(position, store.getPosition());
    }

    private KafkaMetric getMetric(final String name) {
        return metrics.metric(new MetricName(name, STORE_LEVEL_GROUP, "", tags));
    }

    private List<MetricName> storeMetrics() {
        return metrics.metrics()
            .keySet()
            .stream()
            .filter(name -> name.group().equals(STORE_LEVEL_GROUP) && name.tags().equals(tags))
            .collect(Collectors.toList());
    }
}
