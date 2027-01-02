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
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.serialization.Serializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.common.utils.Utils;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.kstream.internals.Change;
import org.apache.kafka.streams.processor.TaskId;
import org.apache.kafka.streams.processor.api.Record;
import org.apache.kafka.streams.processor.internals.ProcessorRecordContext;
import org.apache.kafka.streams.processor.internals.RecordBatchingStateRestoreCallback;
import org.apache.kafka.streams.processor.internals.RecordQueue;
import org.apache.kafka.streams.state.ValueTimestampHeaders;
import org.apache.kafka.streams.state.internals.TimeOrderedKeyValueBuffer.Eviction;
import org.apache.kafka.test.InternalMockProcessorContext;
import org.apache.kafka.test.MockInternalProcessorContext;
import org.apache.kafka.test.MockRecordCollector;
import org.apache.kafka.test.StreamsTestUtils;
import org.apache.kafka.test.TestUtils;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.Random;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Arrays.asList;
import static java.util.Collections.singletonList;
import static org.apache.kafka.streams.state.internals.InMemoryTimeOrderedKeyValueChangeBuffer.CHANGELOG_HEADERS;
import static org.apache.kafka.streams.state.internals.InMemoryTimeOrderedKeyValueChangeBuffer.OLD_VALUE_HEADERS_KEY;
import static org.apache.kafka.streams.state.internals.InMemoryTimeOrderedKeyValueChangeBuffer.PRIOR_VALUE_HEADERS_KEY;
import static org.apache.kafka.streams.state.internals.Utils.rawValueTimestampHeaders;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

public class TimeOrderedKeyValueBufferTest<B extends TimeOrderedKeyValueBuffer<String, String, Change<String>>> {

    private static final String APP_ID = "test-app";
    /** Store name for the tests that build a buffer directly rather than through {@link #parameters()}. */
    private static final String STORE_NAME = "test-buffer";
    private Function<String, B> bufferSupplier;
    private String testName;

    public static final class NullRejectingStringSerializer extends StringSerializer {
        @Override
        public byte[] serialize(final String topic, final String data) {
            if (data == null) {
                throw new IllegalArgumentException("null data not allowed");
            }
            return super.serialize(topic, data);
        }
    }

    // As we add more buffer implementations/configurations, we can add them here
    public static Stream<Arguments> parameters() {
        return Stream.of(
                Arguments.of("in-memory buffer",
                (Function<String, InMemoryTimeOrderedKeyValueChangeBuffer<String, String, Change<String>>>) name ->
                    new InMemoryTimeOrderedKeyValueChangeBuffer
                        .Builder<>(name, Serdes.String(), Serdes.serdeFrom(new NullRejectingStringSerializer(), new StringDeserializer()))
                        .build())
        );
    }

    private void setup(final String testName, final Function<String, B> bufferSupplier) {
        this.testName = testName + "_" + new Random().nextInt(Integer.MAX_VALUE);
        this.bufferSupplier = bufferSupplier;
    }

    private static MockInternalProcessorContext<?, ?> makeContext() {
        return makeContext(false, null);
    }

    private static MockInternalProcessorContext<?, ?> makeContext(final boolean headersEnabled) {
        return makeContext(headersEnabled, null);
    }

    private static MockInternalProcessorContext<?, ?> makeContext(final boolean headersEnabled, final String deadLetterQueueTopic) {
        final Properties properties = new Properties();
        properties.setProperty(StreamsConfig.APPLICATION_ID_CONFIG, APP_ID);
        properties.setProperty(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "mock:localhost:9092");
        if (headersEnabled) {
            properties.setProperty(StreamsConfig.DSL_STORE_FORMAT_CONFIG, StreamsConfig.DSL_STORE_FORMAT_HEADERS);
        }
        if (deadLetterQueueTopic != null) {
            properties.setProperty(StreamsConfig.ERRORS_DEAD_LETTER_QUEUE_TOPIC_NAME_CONFIG, deadLetterQueueTopic);
        }

        final TaskId taskId = new TaskId(0, 0);

        final MockInternalProcessorContext<?, ?> context = new MockInternalProcessorContext<>(properties, taskId, TestUtils.tempDirectory());
        context.setRecordCollector(new MockRecordCollector());

        return context;
    }


    /** Replays everything the source context's collector captured into the restore context's callback. */
    private static void restoreInto(final MockInternalProcessorContext<?, ?> restoreContext,
                                    final MockInternalProcessorContext<?, ?> sourceContext,
                                    final String storeName) {
        final List<ConsumerRecord<byte[], byte[]>> toRestore = new LinkedList<>();
        for (final ProducerRecord<Object, Object> pr : ((MockRecordCollector) sourceContext.recordCollector()).collected()) {
            toRestore.add(new ConsumerRecord<>(
                "changelog-topic", 0, 0, 999, TimestampType.CREATE_TIME, -1, -1,
                ((Bytes) pr.key()).get(), (byte[]) pr.value(), pr.headers(), Optional.empty()));
        }
        ((RecordBatchingStateRestoreCallback) restoreContext.stateRestoreCallback(storeName)).restoreBatch(toRestore);
    }

    private static void cleanup(final MockInternalProcessorContext<?, ?> context, final TimeOrderedKeyValueBuffer<String, String, Change<String>> buffer) {
        try {
            buffer.close();
            Utils.delete(context.stateDir());
        } catch (final IOException e) {
            throw new RuntimeException(e);
        }
    }

    @ParameterizedTest
    @MethodSource("parameters")
    public void shouldInit(final String testName, final Function<String, B> bufferSupplier) {
        setup(testName, bufferSupplier);
        final TimeOrderedKeyValueBuffer<String, String, Change<String>> buffer = bufferSupplier.apply(testName);
        final MockInternalProcessorContext<?, ?> context = makeContext();
        buffer.init(context, buffer);
        cleanup(context, buffer);
    }

    @ParameterizedTest
    @MethodSource("parameters")
    public void shouldAcceptData(final String testName, final Function<String, B> bufferSupplier) {
        setup(testName, bufferSupplier);
        final TimeOrderedKeyValueBuffer<String, String, Change<String>> buffer = bufferSupplier.apply(testName);
        final MockInternalProcessorContext<?, ?> context = makeContext();
        buffer.init(context, buffer);
        putRecord(buffer, context, 0L, 0L, "asdf", "2p93nf");
        cleanup(context, buffer);
    }

    @ParameterizedTest
    @MethodSource("parameters")
    public void shouldRejectNullValues(final String testName, final Function<String, B> bufferSupplier) {
        setup(testName, bufferSupplier);
        final TimeOrderedKeyValueBuffer<String, String, Change<String>> buffer = bufferSupplier.apply(testName);
        final MockInternalProcessorContext<?, ?> context = makeContext();
        buffer.init(context, buffer);
        assertThrows(
            NullPointerException.class,
            () -> buffer.put(0, new Record<>("asdf", null, 0L), getContext(0)),
            "should not buffer a record with a null value"
        );
        cleanup(context, buffer);
    }

    @ParameterizedTest
    @MethodSource("parameters")
    public void shouldRemoveData(final String testName, final Function<String, B> bufferSupplier) {
        setup(testName, bufferSupplier);
        final TimeOrderedKeyValueBuffer<String, String, Change<String>> buffer = bufferSupplier.apply(testName);
        final MockInternalProcessorContext<?, ?> context = makeContext();
        buffer.init(context, buffer);
        putRecord(buffer, context, 0L, 0L, "asdf", "qwer");
        assertEquals(1, buffer.numRecords());
        buffer.evictWhile(() -> true, kv -> { });
        assertEquals(0, buffer.numRecords());
        cleanup(context, buffer);
    }

    @ParameterizedTest
    @MethodSource("parameters")
    public void shouldRespectEvictionPredicate(final String testName, final Function<String, B> bufferSupplier) {
        setup(testName, bufferSupplier);
        final TimeOrderedKeyValueBuffer<String, String, Change<String>> buffer = bufferSupplier.apply(testName);
        final MockInternalProcessorContext<?, ?> context = makeContext();
        buffer.init(context, buffer);
        putRecord(buffer, context, 0L, 0L, "asdf", "eyt");
        putRecord(buffer, context, 1L, 0L, "zxcv", "rtg");
        assertEquals(2, buffer.numRecords());
        final List<Eviction<String, Change<String>>> evicted = new LinkedList<>();
        buffer.evictWhile(() -> buffer.numRecords() > 1, evicted::add);
        assertEquals(1, buffer.numRecords());
        assertEquals(List.of(new Eviction<>("asdf", new Change<>("eyt", null), getContext(0L))), evicted);
        cleanup(context, buffer);
    }

    @ParameterizedTest
    @MethodSource("parameters")
    public void shouldTrackCount(final String testName, final Function<String, B> bufferSupplier) {
        setup(testName, bufferSupplier);
        final TimeOrderedKeyValueBuffer<String, String, Change<String>> buffer = bufferSupplier.apply(testName);
        final MockInternalProcessorContext<?, ?> context = makeContext();
        buffer.init(context, buffer);
        putRecord(buffer, context, 0L, 0L, "asdf", "oin");
        assertEquals(1, buffer.numRecords());
        putRecord(buffer, context, 1L, 0L, "asdf", "wekjn");
        assertEquals(1, buffer.numRecords());
        putRecord(buffer, context, 0L, 0L, "zxcv", "24inf");
        assertEquals(2, buffer.numRecords());
        cleanup(context, buffer);
    }

    @ParameterizedTest
    @MethodSource("parameters")
    public void shouldTrackSize(final String testName, final Function<String, B> bufferSupplier) {
        setup(testName, bufferSupplier);
        final TimeOrderedKeyValueBuffer<String, String, Change<String>> buffer = bufferSupplier.apply(testName);
        final MockInternalProcessorContext<?, ?> context = makeContext();
        buffer.init(context, buffer);
        putRecord(buffer, context, 0L, 0L, "asdf", "23roni");
        assertEquals(43L, buffer.bufferSize());
        putRecord(buffer, context, 1L, 0L, "asdf", "3l");
        assertEquals(39L, buffer.bufferSize());
        putRecord(buffer, context, 0L, 0L, "zxcv", "qfowin");
        assertEquals(82L, buffer.bufferSize());
        cleanup(context, buffer);
    }

    // the size of the "asdf" -> "23roni" record in shouldTrackSize
    private static final long SIZE_WITHOUT_SOURCE_RAW_RECORD = 43L;
    private static final byte[] SOURCE_RAW_KEY = new byte[] {1, 2, 3, 4};
    private static final byte[] SOURCE_RAW_VALUE = new byte[40_000];

    @ParameterizedTest
    @MethodSource("parameters")
    public void shouldNotKeepSourceRawRecordWithoutDeadLetterQueue(final String testName, final Function<String, B> bufferSupplier) {
        setup(testName, bufferSupplier);
        final TimeOrderedKeyValueBuffer<String, String, Change<String>> buffer = bufferSupplier.apply(testName);
        final MockInternalProcessorContext<?, ?> context = makeContext();
        buffer.init(context, buffer);

        putRecordWithSourceRawRecord(buffer, context);

        // nothing can read the source raw record, so the buffer neither keeps nor counts it
        assertEquals(SIZE_WITHOUT_SOURCE_RAW_RECORD, buffer.bufferSize());
        final List<Eviction<String, Change<String>>> evicted = new LinkedList<>();
        buffer.evictWhile(() -> true, evicted::add);
        assertNull(evicted.get(0).recordContext().sourceRawKey());
        assertNull(evicted.get(0).recordContext().sourceRawValue());
        assertEquals(0L, buffer.bufferSize());
        cleanup(context, buffer);
    }

    @ParameterizedTest
    @MethodSource("parameters")
    public void shouldKeepAndCountSourceRawRecordWithDeadLetterQueue(final String testName, final Function<String, B> bufferSupplier) {
        setup(testName, bufferSupplier);
        final TimeOrderedKeyValueBuffer<String, String, Change<String>> buffer = bufferSupplier.apply(testName);
        final MockInternalProcessorContext<?, ?> context = makeContext(false, "dlq");
        buffer.init(context, buffer);

        putRecordWithSourceRawRecord(buffer, context);

        assertEquals(SIZE_WITHOUT_SOURCE_RAW_RECORD + SOURCE_RAW_KEY.length + SOURCE_RAW_VALUE.length, buffer.bufferSize());
        final List<Eviction<String, Change<String>>> evicted = new LinkedList<>();
        buffer.evictWhile(() -> true, evicted::add);
        assertArrayEquals(SOURCE_RAW_KEY, evicted.get(0).recordContext().sourceRawKey());
        assertArrayEquals(SOURCE_RAW_VALUE, evicted.get(0).recordContext().sourceRawValue());
        assertEquals(0L, buffer.bufferSize());
        cleanup(context, buffer);
    }

    @ParameterizedTest
    @MethodSource("parameters")
    public void shouldNotDriftWhenSourceRawRecordIsFreedWhileBuffered(final String testName, final Function<String, B> bufferSupplier) {
        setup(testName, bufferSupplier);
        final TimeOrderedKeyValueBuffer<String, String, Change<String>> buffer = bufferSupplier.apply(testName);
        final MockInternalProcessorContext<?, ?> context = makeContext(false, "dlq");
        buffer.init(context, buffer);

        final ProcessorRecordContext recordContext = putRecordWithSourceRawRecord(buffer, context);
        recordContext.freeRawRecord();
        buffer.evictWhile(() -> true, kv -> { });

        assertEquals(0L, buffer.bufferSize());
        cleanup(context, buffer);
    }

    private static ProcessorRecordContext putRecordWithSourceRawRecord(final TimeOrderedKeyValueBuffer<String, String, Change<String>> buffer,
                                                                       final MockInternalProcessorContext<?, ?> context) {
        final ProcessorRecordContext recordContext =
            new ProcessorRecordContext(0L, 0, 0, "topic", new RecordHeaders(), SOURCE_RAW_KEY, SOURCE_RAW_VALUE);
        context.setRecordContext(recordContext);
        buffer.put(0L, new Record<>("asdf", new Change<>("23roni", null), 0L), recordContext);
        return recordContext;
    }

    @ParameterizedTest
    @MethodSource("parameters")
    public void shouldTrackMinTimestamp(final String testName, final Function<String, B> bufferSupplier) {
        setup(testName, bufferSupplier);
        final TimeOrderedKeyValueBuffer<String, String, Change<String>> buffer = bufferSupplier.apply(testName);
        final MockInternalProcessorContext<?, ?> context = makeContext();
        buffer.init(context, buffer);
        putRecord(buffer, context, 1L, 0L, "asdf", "2093j");
        assertEquals(1L, buffer.minTimestamp());
        putRecord(buffer, context, 0L, 0L, "zxcv", "3gon4i");
        assertEquals(0L, buffer.minTimestamp());
        cleanup(context, buffer);
    }

    @ParameterizedTest
    @MethodSource("parameters")
    public void shouldEvictOldestAndUpdateSizeAndCountAndMinTimestamp(final String testName, final Function<String, B> bufferSupplier) {
        setup(testName, bufferSupplier);
        final TimeOrderedKeyValueBuffer<String, String, Change<String>> buffer = bufferSupplier.apply(testName);
        final MockInternalProcessorContext<?, ?> context = makeContext();
        buffer.init(context, buffer);

        putRecord(buffer, context, 1L, 0L, "zxcv", "o23i4");
        assertEquals(1, buffer.numRecords());
        assertEquals(42L, buffer.bufferSize());
        assertEquals(1L, buffer.minTimestamp());

        putRecord(buffer, context, 0L, 0L, "asdf", "3ng");
        assertEquals(2, buffer.numRecords());
        assertEquals(82L, buffer.bufferSize());
        assertEquals(0L, buffer.minTimestamp());

        // each entry is removed before its callback is invoked
        final AtomicInteger callbackCount = new AtomicInteger(0);
        buffer.evictWhile(() -> true, kv -> {
            switch (callbackCount.incrementAndGet()) {
                case 1: {
                    assertEquals("asdf", kv.key());
                    assertEquals(1, buffer.numRecords());
                    assertEquals(42L, buffer.bufferSize());
                    assertEquals(1L, buffer.minTimestamp());
                    break;
                }
                case 2: {
                    assertEquals("zxcv", kv.key());
                    assertEquals(0, buffer.numRecords());
                    assertEquals(0L, buffer.bufferSize());
                    assertEquals(Long.MAX_VALUE, buffer.minTimestamp());
                    break;
                }
                default: {
                    fail("too many invocations");
                    break;
                }
            }
        });
        assertEquals(2, callbackCount.get());
        assertEquals(0, buffer.numRecords());
        assertEquals(0L, buffer.bufferSize());
        assertEquals(Long.MAX_VALUE, buffer.minTimestamp());
        cleanup(context, buffer);
    }

    @ParameterizedTest
    @MethodSource("parameters")
    public void shouldReturnUndefinedOnPriorValueForNotBufferedKey(final String testName, final Function<String, B> bufferSupplier) {
        setup(testName, bufferSupplier);
        final TimeOrderedKeyValueBuffer<String, String, Change<String>> buffer = bufferSupplier.apply(testName);
        final MockInternalProcessorContext<?, ?> context = makeContext();
        buffer.init(context, buffer);

        assertEquals(Maybe.undefined(), buffer.priorValueForBuffered("ASDF"));
    }

    @ParameterizedTest
    @MethodSource("parameters")
    public void shouldReturnPriorValueForBufferedKey(final String testName, final Function<String, B> bufferSupplier) {
        setup(testName, bufferSupplier);
        final TimeOrderedKeyValueBuffer<String, String, Change<String>> buffer = bufferSupplier.apply(testName);
        final MockInternalProcessorContext<?, ?> context = makeContext();
        buffer.init(context, buffer);

        final ProcessorRecordContext recordContext = getContext(0L);
        context.setRecordContext(recordContext);
        buffer.put(1L, new Record<>("A", new Change<>("new-value", "old-value"), 0L), recordContext);
        buffer.put(1L, new Record<>("B", new Change<>("new-value", null), 0L), recordContext);
        assertEquals(Maybe.defined(ValueTimestampHeaders.make("old-value", -1, new RecordHeaders())), buffer.priorValueForBuffered("A"));
        assertEquals(Maybe.defined(null), buffer.priorValueForBuffered("B"));
    }

    @ParameterizedTest
    @MethodSource("parameters")
    public void shouldPropagateHeadersThroughEviction(final String testName, final Function<String, B> bufferSupplier) {
        setup(testName, bufferSupplier);
        final TimeOrderedKeyValueBuffer<String, String, Change<String>> buffer = bufferSupplier.apply(testName);
        final MockInternalProcessorContext<?, ?> context = makeContext();
        buffer.init(context, buffer);

        final RecordHeaders headers = new RecordHeaders(new Header[]{new RecordHeader("h1", "v1".getBytes(UTF_8))});
        // The framework keeps the record context in sync with the record being processed
        // (StreamTask#doProcess, ProcessorContextImpl#forward), so both carry the same headers here.
        final ProcessorRecordContext recordContext = new ProcessorRecordContext(0L, 0, 0, "topic", headers);
        context.setRecordContext(recordContext);
        buffer.put(0L, new Record<>("k", new Change<>("v", null), 0L, headers), recordContext);

        final List<Eviction<String, Change<String>>> evicted = new LinkedList<>();
        buffer.evictWhile(() -> true, evicted::add);

        assertEquals(1, evicted.size());
        assertEquals(headers, evicted.get(0).recordContext().headers());
        cleanup(context, buffer);
    }

    @Test
    public void shouldDeserializeEachValuePartWithItsOwnHeadersWhenHeadersEnabled() {
        // In headers mode the old and the new value of a buffered row originate from two different
        // input records, so each must be handed the headers of the record it came from. A
        // header-dependent deserializer (as e.g. Schema Registry serdes are, and String serdes are
        // not) records which headers it actually sees.
        final List<String> headerSeenByDeserializer = new ArrayList<>();
        final Deserializer<String> recordingDeserializer = new Deserializer<>() {
            @Override
            public String deserialize(final String topic, final byte[] data) {
                return data == null ? null : new String(data, UTF_8);
            }

            @Override
            public String deserialize(final String topic, final Headers headers, final byte[] data) {
                final Header header = headers.lastHeader("h");
                headerSeenByDeserializer.add(header == null ? "none" : new String(header.value(), UTF_8));
                return deserialize(topic, data);
            }
        };

        final InMemoryTimeOrderedKeyValueChangeBuffer<String, String, Change<String>> buffer =
            new InMemoryTimeOrderedKeyValueChangeBuffer.Builder<>(
                "test-buffer", Serdes.String(), Serdes.serdeFrom(new StringSerializer(), recordingDeserializer)).build();
        final MockInternalProcessorContext<?, ?> context = makeContext(true);
        buffer.init(context, buffer);

        final RecordHeaders headersA = new RecordHeaders(new Header[]{new RecordHeader("h", "A".getBytes(UTF_8))});
        final RecordHeaders headersB = new RecordHeaders(new Header[]{new RecordHeader("h", "B".getBytes(UTF_8))});

        // Record 1 (headers A) first buffers "k"="v1".
        final ProcessorRecordContext contextA = new ProcessorRecordContext(10L, 0, 0, "topic", headersA);
        context.setRecordContext(contextA);
        buffer.put(0L, new Record<>("k", new Change<>("v1", null), 10L, headersA), contextA);

        // Record 2 (headers B) updates "k" in place, so "v1" becomes the old value of the row while
        // the new value "v2" belongs to record 2.
        final ProcessorRecordContext contextB = new ProcessorRecordContext(20L, 1, 0, "topic", headersB);
        context.setRecordContext(contextB);
        buffer.put(0L, new Record<>("k", new Change<>("v2", "v1"), 20L, headersB), contextB);

        // The second put reads back the previous new value to recover the old value's headers; only
        // the eviction is under test here.
        headerSeenByDeserializer.clear();

        final List<Eviction<String, Change<String>>> evicted = new LinkedList<>();
        buffer.evictWhile(() -> true, evicted::add);

        assertEquals(1, evicted.size());
        assertEquals(new Change<>("v2", "v1"), evicted.get(0).value());
        // New value first with its own headers (B), then the old value with the headers of the record
        // it originally arrived on (A) -- not with B, and not with whatever triggered the eviction.
        assertEquals(List.of("B", "A"), headerSeenByDeserializer);
        // The emitted record carries the new value's headers.
        assertEquals(headersB, evicted.get(0).recordContext().headers());
        cleanup(context, buffer);
    }

    @Test
    public void shouldDeserializeEvictedValueWithBufferedHeadersNotEvictionTriggerHeaders() {
        // A header-dependent value deserializer (as e.g. Schema Registry serdes are, and String
        // serdes are not) records which headers it is handed. This lets us prove that on eviction the
        // buffered value is deserialized with the headers it was buffered with, and not with the
        // headers of whatever record happened to trigger the eviction.
        final List<String> headerSeenByDeserializer = new ArrayList<>();
        final Deserializer<String> recordingDeserializer = new Deserializer<>() {
            @Override
            public String deserialize(final String topic, final byte[] data) {
                return data == null ? null : new String(data, UTF_8);
            }

            @Override
            public String deserialize(final String topic, final Headers headers, final byte[] data) {
                final Header header = headers.lastHeader("h");
                headerSeenByDeserializer.add(header == null ? "none" : new String(header.value(), UTF_8));
                return deserialize(topic, data);
            }
        };
        final Serde<String> valueSerde = Serdes.serdeFrom(new StringSerializer(), recordingDeserializer);

        final InMemoryTimeOrderedKeyValueChangeBuffer<String, String, Change<String>> buffer =
            new InMemoryTimeOrderedKeyValueChangeBuffer.Builder<>("test-buffer", Serdes.String(), valueSerde).build();
        final MockInternalProcessorContext<?, ?> context = makeContext();
        buffer.init(context, buffer);

        // Buffer key "k" while the processing context carries header h=A.
        final RecordHeaders bufferedHeaders = new RecordHeaders(new Header[]{new RecordHeader("h", "A".getBytes(UTF_8))});
        final ProcessorRecordContext bufferedContext = new ProcessorRecordContext(0L, 0, 0, "topic", bufferedHeaders);
        context.setRecordContext(bufferedContext);
        buffer.put(0L, new Record<>("k", new Change<>("v", null), 0L, bufferedHeaders), bufferedContext);

        // Eviction happens later, while a DIFFERENT record (header h=B) is being processed.
        context.setRecordContext(new ProcessorRecordContext(1L, 1, 0, "topic",
            new RecordHeaders(new Header[]{new RecordHeader("h", "B".getBytes(UTF_8))})));

        final List<Eviction<String, Change<String>>> evicted = new LinkedList<>();
        buffer.evictWhile(() -> true, evicted::add);

        assertEquals(1, evicted.size());
        // The buffered value must be deserialized with its own headers ("A"), not the headers of the
        // record that triggered the eviction ("B").
        assertEquals(List.of("A"), headerSeenByDeserializer);
        cleanup(context, buffer);
    }

    @Test
    public void shouldSerializeNewValueLastSoItsHeadersWin() {
        // A serializer may write into the headers it is handed (Schema Registry serdes record the
        // schema id there). In plain mode both value parts are serialized against the same live record
        // headers, so the part serialized LAST determines what the emitted record carries -- and that
        // has to be the new value. This is why FullChangeSerde#serializeParts serializes old before new.
        final Serializer<String> headerWritingSerializer = new Serializer<>() {
            @Override
            public byte[] serialize(final String topic, final String data) {
                return data == null ? null : data.getBytes(UTF_8);
            }

            @Override
            public byte[] serialize(final String topic, final Headers headers, final String data) {
                headers.add(new RecordHeader("serialized", data.getBytes(UTF_8)));
                return serialize(topic, data);
            }
        };
        final Serde<String> valueSerde = Serdes.serdeFrom(headerWritingSerializer, new StringDeserializer());

        final InMemoryTimeOrderedKeyValueChangeBuffer<String, String, Change<String>> buffer =
            new InMemoryTimeOrderedKeyValueChangeBuffer.Builder<>("test-buffer", Serdes.String(), valueSerde).build();
        final MockInternalProcessorContext<?, ?> context = makeContext();
        buffer.init(context, buffer);

        // Record's constructor copies the headers it is given, so build the context from the record's
        // own headers object -- that is the object the framework ends up sharing between the two
        // (ProcessorContextImpl#forward re-points the context at record.headers()), and the one that
        // gets forwarded downstream.
        final Record<String, Change<String>> record =
            new Record<>("k", new Change<>("new", "old"), 0L, new RecordHeaders());
        final ProcessorRecordContext recordContext = new ProcessorRecordContext(0L, 0, 0, "topic", record.headers());
        context.setRecordContext(recordContext);
        buffer.put(0L, record, recordContext);

        assertEquals("new", new String(record.headers().lastHeader("serialized").value(), UTF_8));

        // A tombstone has no new value to serialize, so the old value's header is the one that stands.
        final Record<String, Change<String>> tombstone =
            new Record<>("k2", new Change<>(null, "old"), 1L, new RecordHeaders());
        final ProcessorRecordContext tombstoneContext = new ProcessorRecordContext(1L, 1, 0, "topic", tombstone.headers());
        context.setRecordContext(tombstoneContext);
        buffer.put(0L, tombstone, tombstoneContext);

        assertEquals("old", new String(tombstone.headers().lastHeader("serialized").value(), UTF_8));
        cleanup(context, buffer);
    }

    @Test
    public void shouldStorePerValueHeadersInChangelogWhenHeadersEnabled() {
        // With dsl.store.format=HEADERS the old and new value parts each carry their OWN headers and
        // timestamp. Those must NOT go into the changelog value -- that has to stay in the V3 format
        // older versions can restore -- so they travel in the changelog record's Kafka headers.
        final InMemoryTimeOrderedKeyValueChangeBuffer<String, String, Change<String>> buffer =
            new InMemoryTimeOrderedKeyValueChangeBuffer.Builder<>("test-buffer", Serdes.String(), Serdes.String()).build();
        final MockInternalProcessorContext<?, ?> context = makeContext(true);
        buffer.init(context, buffer);

        final RecordHeaders headersA = new RecordHeaders(new Header[]{new RecordHeader("h", "A".getBytes(UTF_8))});
        final RecordHeaders headersB = new RecordHeaders(new Header[]{new RecordHeader("h", "B".getBytes(UTF_8))});

        // First buffer "k" (value "v1") with headers A at record timestamp 10.
        final ProcessorRecordContext contextA = new ProcessorRecordContext(10L, 0, 0, "topic", headersA);
        context.setRecordContext(contextA);
        buffer.put(0L, new Record<>("k", new Change<>("v1", null), 10L, headersA), contextA);

        // In-place update (value "v2", old "v1") with headers B at record timestamp 20. The old value
        // ("v1") should keep the first record's headers/timestamp (A / 10) via carry-forward.
        final ProcessorRecordContext contextB = new ProcessorRecordContext(20L, 1, 0, "topic", headersB);
        context.setRecordContext(contextB);
        buffer.put(0L, new Record<>("k", new Change<>("v2", "v1"), 20L, headersB), contextB);

        buffer.commit(Map.of());

        final List<ProducerRecord<Object, Object>> collected = ((MockRecordCollector) context.recordCollector()).collected();
        assertEquals(1, collected.size());
        final ProducerRecord<Object, Object> changelogRecord = collected.get(0);

        // The version marker stays at V3, so an older version restores this record fine...
        assertArrayEquals(new byte[] {(byte) 3}, changelogRecord.headers().lastHeader("v").value());

        // ...because the value bytes are plain values, exactly as the V3 format prescribes.
        final BufferValue bufferValue = BufferValue.deserialize(ByteBuffer.wrap((byte[]) changelogRecord.value()));
        final StringDeserializer plainDeserializer = new StringDeserializer();
        assertEquals("v2", plainDeserializer.deserialize("topic", bufferValue.newValue()));
        assertEquals("v1", plainDeserializer.deserialize("topic", bufferValue.oldValue()));

        // The new value's headers and timestamp need no Kafka header of their own: the record context
        // encoded in the V3 value already describes that part, since it is the context of the very
        // record the new value came from.
        assertEquals(headersB, bufferValue.context().headers());
        assertEquals(20L, bufferValue.context().timestamp());

        // The prior and old parts have no such carrier, so their headers and timestamps ride in the
        // record's Kafka headers, and recombine with the plain value bytes into the in-memory encoding.
        final ValueTimestampHeadersDeserializer<String> deserializer =
            new ValueTimestampHeadersDeserializer<>(new StringDeserializer());

        final ValueTimestampHeaders<String> oldValue = deserializer.deserialize("topic",
            rawValueTimestampHeaders(changelogRecord.headers().lastHeader(OLD_VALUE_HEADERS_KEY).value(), bufferValue.oldValue()));
        assertEquals("v1", oldValue.value());
        assertEquals(10L, oldValue.timestamp());     // carried forward from the first record
        assertEquals(headersA, oldValue.headers());  // carried forward from the first record

        cleanup(context, buffer);
    }

    @Test
    public void shouldNotWritePriorValueHeadersWhenPriorAndOldValueShareAnArray() {
        // On the first buffering of a key the prior value IS the old value: BufferValue collapses them
        // onto one array and the V3 serialization writes those bytes only once. The per-part headers
        // must not undo that saving by writing the same prefix under a second key.
        final InMemoryTimeOrderedKeyValueChangeBuffer<String, String, Change<String>> buffer =
            new InMemoryTimeOrderedKeyValueChangeBuffer.Builder<>(STORE_NAME, Serdes.String(), Serdes.String()).build();
        final MockInternalProcessorContext<?, ?> context = makeContext(true);
        buffer.init(context, buffer);

        final RecordHeaders headers = new RecordHeaders(new Header[]{new RecordHeader("h", "A".getBytes(UTF_8))});
        final ProcessorRecordContext recordContext = new ProcessorRecordContext(10L, 0, 0, "topic", headers);
        context.setRecordContext(recordContext);
        buffer.put(0L, new Record<>("k", new Change<>("v1", "p"), 10L, headers), recordContext);
        buffer.commit(Map.of());

        final ProducerRecord<Object, Object> changelogRecord =
            ((MockRecordCollector) context.recordCollector()).collected().get(0);
        assertNotNull(changelogRecord.headers().lastHeader(OLD_VALUE_HEADERS_KEY));
        assertNull(changelogRecord.headers().lastHeader(PRIOR_VALUE_HEADERS_KEY));

        // The prior value must still come back, recovered from the old part rather than from the
        // header the writer deliberately left out.
        final InMemoryTimeOrderedKeyValueChangeBuffer<String, String, Change<String>> restored =
            new InMemoryTimeOrderedKeyValueChangeBuffer.Builder<>(STORE_NAME, Serdes.String(), Serdes.String()).build();
        final MockInternalProcessorContext<?, ?> restoreContext = makeContext(true);
        restored.init(restoreContext, restored);
        restoreInto(restoreContext, context, STORE_NAME);

        assertEquals(
            Maybe.defined(ValueTimestampHeaders.make("p", RecordQueue.UNKNOWN, new RecordHeaders())),
            restored.priorValueForBuffered("k"));
        cleanup(restoreContext, restored);
        cleanup(context, buffer);
    }

    @Test
    public void shouldKeepPriorValueHeadersWhenOnlyThePlainBytesOfPriorAndOldValueMatch() {
        // The counter-case that makes the dedup above non-trivial: the changelog value dedups on the
        // PLAIN bytes, so a row can come back from the changelog sharing an array even though its prior
        // and old parts carried different headers and timestamps. Here the old value is written a second
        // time with the same value bytes ("p") but picks up the first record's headers by carry-forward,
        // while the prior value keeps the unknown/empty origin it was first buffered with.
        final InMemoryTimeOrderedKeyValueChangeBuffer<String, String, Change<String>> buffer =
            new InMemoryTimeOrderedKeyValueChangeBuffer.Builder<>(STORE_NAME, Serdes.String(), Serdes.String()).build();
        final MockInternalProcessorContext<?, ?> context = makeContext(true);
        buffer.init(context, buffer);

        final RecordHeaders headersA = new RecordHeaders(new Header[]{new RecordHeader("h", "A".getBytes(UTF_8))});
        final RecordHeaders headersB = new RecordHeaders(new Header[]{new RecordHeader("h", "B".getBytes(UTF_8))});

        final ProcessorRecordContext contextA = new ProcessorRecordContext(10L, 0, 0, "topic", headersA);
        context.setRecordContext(contextA);
        buffer.put(0L, new Record<>("k", new Change<>("v1", "p"), 10L, headersA), contextA);

        final ProcessorRecordContext contextB = new ProcessorRecordContext(20L, 1, 0, "topic", headersB);
        context.setRecordContext(contextB);
        buffer.put(0L, new Record<>("k", new Change<>("v2", "p"), 20L, headersB), contextB);

        buffer.commit(Map.of());

        // The parts differ, so this time the prefix must be written under its own key.
        final ProducerRecord<Object, Object> changelogRecord =
            ((MockRecordCollector) context.recordCollector()).collected().get(0);
        assertNotNull(changelogRecord.headers().lastHeader(PRIOR_VALUE_HEADERS_KEY));

        final InMemoryTimeOrderedKeyValueChangeBuffer<String, String, Change<String>> restored =
            new InMemoryTimeOrderedKeyValueChangeBuffer.Builder<>(STORE_NAME, Serdes.String(), Serdes.String()).build();
        final MockInternalProcessorContext<?, ?> restoreContext = makeContext(true);
        restored.init(restoreContext, restored);
        restoreInto(restoreContext, context, STORE_NAME);

        // Not (p, 10, A) -- that is the OLD part, and taking it here would be the dedup misfiring.
        assertEquals(
            Maybe.defined(ValueTimestampHeaders.make("p", RecordQueue.UNKNOWN, new RecordHeaders())),
            restored.priorValueForBuffered("k"));
        cleanup(restoreContext, restored);
        cleanup(context, buffer);
    }

    @ParameterizedTest
    @MethodSource("parameters")
    public void shouldPreservePriorValueTimestampAndHeadersWhenHeadersEnabled(final String testName, final Function<String, B> bufferSupplier) {
        setup(testName, bufferSupplier);
        final TimeOrderedKeyValueBuffer<String, String, Change<String>> buffer = bufferSupplier.apply(testName);
        final MockInternalProcessorContext<?, ?> context = makeContext(true);
        buffer.init(context, buffer);

        final RecordHeaders headers = new RecordHeaders(new Header[]{new RecordHeader("h1", "v1".getBytes(UTF_8))});
        final ProcessorRecordContext recordContext = getContext(0L);
        context.setRecordContext(recordContext);
        buffer.put(1L, new Record<>("A", new Change<>("new-value", "old-value"), 0L, headers), recordContext);
        buffer.put(1L, new Record<>("B", new Change<>("new-value", null), 0L, headers), recordContext);

        // The prior value's original timestamp/headers are unknown when a key is first buffered, so
        // they round-trip through the ValueTimestampHeaders encoding as UNKNOWN/empty.
        assertEquals(Maybe.defined(ValueTimestampHeaders.make("old-value", -1, new RecordHeaders())), buffer.priorValueForBuffered("A"));
        assertEquals(Maybe.defined(null), buffer.priorValueForBuffered("B"));
        cleanup(context, buffer);
    }

    @ParameterizedTest
    @MethodSource("parameters")
    public void shouldRoundTripHeadersThroughCommitAndRestoreWhenHeadersEnabled(final String testName, final Function<String, B> bufferSupplier) {
        setup(testName, bufferSupplier);

        // Buffer a record (with headers and a record timestamp distinct from the buffer time) and
        // commit it to the changelog.
        final TimeOrderedKeyValueBuffer<String, String, Change<String>> buffer = bufferSupplier.apply(testName);
        final MockInternalProcessorContext<?, ?> context = makeContext(true);
        buffer.init(context, buffer);

        final RecordHeaders headers = new RecordHeaders(new Header[]{new RecordHeader("h1", "v1".getBytes(UTF_8))});
        context.setRecordContext(new ProcessorRecordContext(5L, 0, 0, "topic", headers));
        buffer.put(0L, new Record<>("k", new Change<>("new", "old"), 5L, headers), context.recordContext());
        buffer.commit(Map.of());

        final List<ProducerRecord<Object, Object>> collected = ((MockRecordCollector) context.recordCollector()).collected();
        assertEquals(1, collected.size());

        // Restore the changelog into a fresh buffer and confirm the value, record timestamp and
        // headers all survived the serialization round-trip.
        final TimeOrderedKeyValueBuffer<String, String, Change<String>> restored = bufferSupplier.apply(testName);
        final MockInternalProcessorContext<?, ?> restoreContext = makeContext(true);
        restored.init(restoreContext, restored);
        final RecordBatchingStateRestoreCallback stateRestoreCallback =
            (RecordBatchingStateRestoreCallback) restoreContext.stateRestoreCallback(testName);

        final List<ConsumerRecord<byte[], byte[]>> toRestore = new LinkedList<>();
        for (final ProducerRecord<Object, Object> pr : collected) {
            toRestore.add(new ConsumerRecord<>(
                "changelog-topic", 0, 0, 999, TimestampType.CREATE_TIME, -1, -1,
                ((Bytes) pr.key()).get(), (byte[]) pr.value(), pr.headers(), Optional.empty()));
        }
        stateRestoreCallback.restoreBatch(toRestore);

        final List<Eviction<String, Change<String>>> evicted = new LinkedList<>();
        restored.evictWhile(() -> true, evicted::add);

        assertEquals(1, evicted.size());
        assertEquals("k", evicted.get(0).key());
        assertEquals(new Change<>("new", "old"), evicted.get(0).value());
        assertEquals(5L, evicted.get(0).recordContext().timestamp());
        assertEquals(headers, evicted.get(0).recordContext().headers());
        cleanup(restoreContext, restored);
        cleanup(context, buffer);
    }

    @Test
    public void shouldRoundTripDistinctPerValuePartHeadersThroughCommitAndRestore() {
        // The point of the per-part changelog headers: a row whose old and new value come from
        // different records must come back from the changelog with BOTH origins intact, not just one.
        // A recording deserializer shows what each part is actually handed after the restore.
        final List<String> headerSeenByDeserializer = new ArrayList<>();
        final Deserializer<String> recordingDeserializer = new Deserializer<>() {
            @Override
            public String deserialize(final String topic, final byte[] data) {
                return data == null ? null : new String(data, UTF_8);
            }

            @Override
            public String deserialize(final String topic, final Headers headers, final byte[] data) {
                final Header header = headers.lastHeader("h");
                headerSeenByDeserializer.add(header == null ? "none" : new String(header.value(), UTF_8));
                return deserialize(topic, data);
            }
        };
        final Serde<String> valueSerde = Serdes.serdeFrom(new StringSerializer(), recordingDeserializer);

        final InMemoryTimeOrderedKeyValueChangeBuffer<String, String, Change<String>> buffer =
            new InMemoryTimeOrderedKeyValueChangeBuffer.Builder<>(STORE_NAME, Serdes.String(), valueSerde).build();
        final MockInternalProcessorContext<?, ?> context = makeContext(true);
        buffer.init(context, buffer);

        final RecordHeaders headersA = new RecordHeaders(new Header[]{new RecordHeader("h", "A".getBytes(UTF_8))});
        final RecordHeaders headersB = new RecordHeaders(new Header[]{new RecordHeader("h", "B".getBytes(UTF_8))});

        final ProcessorRecordContext contextA = new ProcessorRecordContext(10L, 0, 0, "topic", headersA);
        context.setRecordContext(contextA);
        buffer.put(0L, new Record<>("k", new Change<>("v1", null), 10L, headersA), contextA);

        final ProcessorRecordContext contextB = new ProcessorRecordContext(20L, 1, 0, "topic", headersB);
        context.setRecordContext(contextB);
        buffer.put(0L, new Record<>("k", new Change<>("v2", "v1"), 20L, headersB), contextB);

        buffer.commit(Map.of());

        final InMemoryTimeOrderedKeyValueChangeBuffer<String, String, Change<String>> restored =
            new InMemoryTimeOrderedKeyValueChangeBuffer.Builder<>(STORE_NAME, Serdes.String(), valueSerde).build();
        final MockInternalProcessorContext<?, ?> restoreContext = makeContext(true);
        restored.init(restoreContext, restored);
        restoreInto(restoreContext, context, STORE_NAME);

        // Only the eviction of the restored buffer is under test.
        headerSeenByDeserializer.clear();

        final List<Eviction<String, Change<String>>> evicted = new LinkedList<>();
        restored.evictWhile(() -> true, evicted::add);

        assertEquals(1, evicted.size());
        assertEquals(new Change<>("v2", "v1"), evicted.get(0).value());
        // New value with its own headers (B), then the old value with the headers of the record it
        // originally arrived on (A) -- both recovered from the changelog, not just the latest one.
        assertEquals(List.of("B", "A"), headerSeenByDeserializer);
        assertEquals(headersB, evicted.get(0).recordContext().headers());
        cleanup(restoreContext, restored);
        cleanup(context, buffer);
    }

    @ParameterizedTest
    @MethodSource("parameters")
    public void shouldRestoreChangelogWrittenWithoutHeadersIntoBufferWithHeaders(final String testName, final Function<String, B> bufferSupplier) {
        setup(testName, bufferSupplier);

        // The upgrade path, and the mirror of the downgrade test below: a changelog written before
        // this feature (or by a run without dsl.store.format=HEADERS) carries no per-part headers.
        // The new value still recovers its own headers and timestamp from the encoded record context,
        // but the prior and old originals are genuinely unknown and fall back to empty headers with
        // the record-context timestamp. The values themselves must still restore intact.
        final TimeOrderedKeyValueBuffer<String, String, Change<String>> buffer = bufferSupplier.apply(testName);
        final MockInternalProcessorContext<?, ?> context = makeContext(false);
        buffer.init(context, buffer);

        final RecordHeaders headers = new RecordHeaders(new Header[]{new RecordHeader("h1", "v1".getBytes(UTF_8))});
        context.setRecordContext(new ProcessorRecordContext(5L, 0, 0, "topic", headers));
        buffer.put(0L, new Record<>("k", new Change<>("new", "old"), 5L, headers), context.recordContext());
        buffer.commit(Map.of());

        final TimeOrderedKeyValueBuffer<String, String, Change<String>> restored = bufferSupplier.apply(testName);
        final MockInternalProcessorContext<?, ?> restoreContext = makeContext(true);
        restored.init(restoreContext, restored);
        restoreInto(restoreContext, context, testName);

        // The prior value has no per-part headers to recover, so it falls back to empty headers and
        // the record-context timestamp rather than the UNKNOWN it would carry in a headers changelog.
        assertEquals(Maybe.defined(ValueTimestampHeaders.make("old", 5L, new RecordHeaders())), restored.priorValueForBuffered("k"));

        final List<Eviction<String, Change<String>>> evicted = new LinkedList<>();
        restored.evictWhile(() -> true, evicted::add);

        assertEquals(1, evicted.size());
        assertEquals("k", evicted.get(0).key());
        assertEquals(new Change<>("new", "old"), evicted.get(0).value());
        assertEquals(5L, evicted.get(0).recordContext().timestamp());
        cleanup(restoreContext, restored);
        cleanup(context, buffer);
    }

    @ParameterizedTest
    @MethodSource("parameters")
    public void shouldPreservePriorValueTimestampAndHeadersAcrossRestoreWhenHeadersEnabled(final String testName, final Function<String, B> bufferSupplier) {
        setup(testName, bufferSupplier);

        // vh.prior exists so the prior value's headers and timestamp survive the changelog; that value
        // is surfaced to downstream value getters, so it has to come back exactly as it went in. On a
        // first insert they are genuinely unknown, which must round-trip as UNKNOWN/empty rather than
        // silently becoming the record-context timestamp.
        final TimeOrderedKeyValueBuffer<String, String, Change<String>> buffer = bufferSupplier.apply(testName);
        final MockInternalProcessorContext<?, ?> context = makeContext(true);
        buffer.init(context, buffer);

        final RecordHeaders headers = new RecordHeaders(new Header[]{new RecordHeader("h1", "v1".getBytes(UTF_8))});
        context.setRecordContext(new ProcessorRecordContext(5L, 0, 0, "topic", headers));
        buffer.put(0L, new Record<>("k", new Change<>("new", "old"), 5L, headers), context.recordContext());
        buffer.commit(Map.of());

        assertEquals(
            Maybe.defined(ValueTimestampHeaders.make("old", RecordQueue.UNKNOWN, new RecordHeaders())),
            buffer.priorValueForBuffered("k"));

        final TimeOrderedKeyValueBuffer<String, String, Change<String>> restored = bufferSupplier.apply(testName);
        final MockInternalProcessorContext<?, ?> restoreContext = makeContext(true);
        restored.init(restoreContext, restored);
        restoreInto(restoreContext, context, testName);

        assertEquals(
            Maybe.defined(ValueTimestampHeaders.make("old", RecordQueue.UNKNOWN, new RecordHeaders())),
            restored.priorValueForBuffered("k"));
        cleanup(restoreContext, restored);
        cleanup(context, buffer);
    }

    @ParameterizedTest
    @MethodSource("parameters")
    public void shouldRestoreChangelogWrittenWithHeadersIntoBufferWithoutHeaders(final String testName, final Function<String, B> bufferSupplier) {
        setup(testName, bufferSupplier);

        // Offline downgrade: a changelog written by a run with dsl.store.format=HEADERS must remain
        // readable by a run without it (and, by the same token, by an older version that knows
        // nothing about the per-value-part record headers). This works because the value bytes are
        // plain V3 and the extra headers are simply ignored.
        final TimeOrderedKeyValueBuffer<String, String, Change<String>> buffer = bufferSupplier.apply(testName);
        final MockInternalProcessorContext<?, ?> context = makeContext(true);
        buffer.init(context, buffer);

        final RecordHeaders headers = new RecordHeaders(new Header[]{new RecordHeader("h1", "v1".getBytes(UTF_8))});
        context.setRecordContext(new ProcessorRecordContext(5L, 0, 0, "topic", headers));
        buffer.put(0L, new Record<>("k", new Change<>("new", "old"), 5L, headers), context.recordContext());
        buffer.commit(Map.of());

        final List<ProducerRecord<Object, Object>> collected = ((MockRecordCollector) context.recordCollector()).collected();
        assertEquals(1, collected.size());

        // Restore into a buffer configured WITHOUT header stores.
        final TimeOrderedKeyValueBuffer<String, String, Change<String>> restored = bufferSupplier.apply(testName);
        final MockInternalProcessorContext<?, ?> restoreContext = makeContext(false);
        restored.init(restoreContext, restored);
        final RecordBatchingStateRestoreCallback stateRestoreCallback =
            (RecordBatchingStateRestoreCallback) restoreContext.stateRestoreCallback(testName);

        final List<ConsumerRecord<byte[], byte[]>> toRestore = new LinkedList<>();
        for (final ProducerRecord<Object, Object> pr : collected) {
            toRestore.add(new ConsumerRecord<>(
                "changelog-topic", 0, 0, 999, TimestampType.CREATE_TIME, -1, -1,
                ((Bytes) pr.key()).get(), (byte[]) pr.value(), pr.headers(), Optional.empty()));
        }
        stateRestoreCallback.restoreBatch(toRestore);

        final List<Eviction<String, Change<String>>> evicted = new LinkedList<>();
        restored.evictWhile(() -> true, evicted::add);

        // The values come back intact; only the per-part headers are absent, which is exactly what
        // running without a headers store format means.
        assertEquals(1, evicted.size());
        assertEquals("k", evicted.get(0).key());
        assertEquals(new Change<>("new", "old"), evicted.get(0).value());
        assertEquals(5L, evicted.get(0).recordContext().timestamp());
        cleanup(restoreContext, restored);
        cleanup(context, buffer);
    }

    @ParameterizedTest
    @MethodSource("parameters")
    public void shouldCommit(final String testName, final Function<String, B> bufferSupplier) {
        setup(testName, bufferSupplier);
        final TimeOrderedKeyValueBuffer<String, String, Change<String>> buffer = bufferSupplier.apply(testName);
        final MockInternalProcessorContext<?, ?> context = makeContext();
        buffer.init(context, buffer);
        putRecord(buffer, context, 2L, 0L, "asdf", "2093j");
        putRecord(buffer, context, 1L, 1L, "zxcv", "3gon4i");
        putRecord(buffer, context, 0L, 2L, "deleteme", "deadbeef");

        // replace "deleteme" with a tombstone
        buffer.evictWhile(() -> buffer.minTimestamp() < 1, kv -> { });

        // commit everything to the changelog
        buffer.commit(Map.of());

        // the buffer should serialize the buffer time and the value as byte[],
        // which we can't compare for equality using ProducerRecord.
        // As a workaround, I'm deserializing them and shoving them in a KeyValue, just for ease of testing.

        final List<ProducerRecord<String, KeyValue<Long, BufferValue>>> collected =
            ((MockRecordCollector) context.recordCollector())
                .collected()
                .stream()
                .map(pr -> {
                    final KeyValue<Long, BufferValue> niceValue;
                    if (pr.value() == null) {
                        niceValue = null;
                    } else {
                        final byte[] serializedValue = (byte[]) pr.value();
                        final ByteBuffer valueBuffer = ByteBuffer.wrap(serializedValue);
                        final BufferValue contextualRecord = BufferValue.deserialize(valueBuffer);
                        final long timestamp = valueBuffer.getLong();
                        niceValue = new KeyValue<>(timestamp, contextualRecord);
                    }

                    return new ProducerRecord<>(pr.topic(),
                                                pr.partition(),
                                                pr.timestamp(),
                                                pr.key().toString(),
                                                niceValue,
                                                pr.headers());
                })
                .collect(Collectors.toList());

        assertEquals(
            List.of(
                new ProducerRecord<>(APP_ID + "-" + testName + "-changelog",
                                     0,   // Producer will assign
                                     null,
                                     "deleteme",
                                     null,
                                     new RecordHeaders()),
                new ProducerRecord<>(APP_ID + "-" + testName + "-changelog",
                                     0,
                                     null,
                                     "zxcv",
                                     new KeyValue<>(1L, getBufferValue("3gon4i", 1)),
                                     CHANGELOG_HEADERS),
                new ProducerRecord<>(APP_ID + "-" + testName + "-changelog",
                                     0,
                                     null,
                                     "asdf",
                                     new KeyValue<>(2L, getBufferValue("2093j", 0)),
                                     CHANGELOG_HEADERS)),
            collected);

        cleanup(context, buffer);
    }

    @ParameterizedTest
    @MethodSource("parameters")
    public void shouldRestoreOldUnversionedFormat(final String testName, final Function<String, B> bufferSupplier) {
        setup(testName, bufferSupplier);
        final TimeOrderedKeyValueBuffer<String, String, Change<String>> buffer = bufferSupplier.apply(testName);
        final MockInternalProcessorContext<?, ?> context = makeContext();
        buffer.init(context, buffer);

        final RecordBatchingStateRestoreCallback stateRestoreCallback =
            (RecordBatchingStateRestoreCallback) context.stateRestoreCallback(testName);

        context.setRecordContext(new ProcessorRecordContext(0, 0, 0, "", new RecordHeaders()));

        // These serialized formats were captured by running version 2.1 code.
        // They verify that an upgrade from 2.1 will work.
        // Do not change them.
        final String toDeleteBinaryValue = "0000000000000000FFFFFFFF00000006646F6F6D6564";
        final String asdfBinaryValue = "0000000000000002FFFFFFFF0000000471776572";
        final String zxcvBinaryValue1 = "00000000000000010000000870726576696F757300000005656F34696D";
        final String zxcvBinaryValue2 = "000000000000000100000005656F34696D000000046E657874";

        stateRestoreCallback.restoreBatch(asList(
            new ConsumerRecord<>("changelog-topic",
                                 0,
                                 0,
                                 0,
                                 TimestampType.CREATE_TIME,
                                 -1,
                                 -1,
                                 "todelete".getBytes(UTF_8),
                                 hexStringToByteArray(toDeleteBinaryValue),
                                 new RecordHeaders(),
                                 Optional.empty()),
            new ConsumerRecord<>("changelog-topic",
                                 0,
                                 1,
                                 1,
                                 TimestampType.CREATE_TIME,
                                 -1,
                                 -1,
                                 "asdf".getBytes(UTF_8),
                                 hexStringToByteArray(asdfBinaryValue),
                                 new RecordHeaders(),
                                 Optional.empty()),
            new ConsumerRecord<>("changelog-topic",
                                 0,
                                 2,
                                 2,
                                 TimestampType.CREATE_TIME,
                                 -1,
                                 -1,
                                 "zxcv".getBytes(UTF_8),
                                 hexStringToByteArray(zxcvBinaryValue1),
                                 new RecordHeaders(),
                                 Optional.empty()),
            new ConsumerRecord<>("changelog-topic",
                                 0,
                                 3,
                                 3,
                                 TimestampType.CREATE_TIME,
                                 -1,
                                 -1,
                                 "zxcv".getBytes(UTF_8),
                                 hexStringToByteArray(zxcvBinaryValue2),
                                 new RecordHeaders(),
                                 Optional.empty())
        ));

        assertEquals(3, buffer.numRecords());
        assertEquals(0L, buffer.minTimestamp());
        assertEquals(172L, buffer.bufferSize());

        stateRestoreCallback.restoreBatch(singletonList(
            new ConsumerRecord<>("changelog-topic",
                                 0,
                                 3,
                                 3,
                                 TimestampType.CREATE_TIME,
                                 -1,
                                 -1,
                                 "todelete".getBytes(UTF_8),
                                 null,
                                 new RecordHeaders(),
                                 Optional.empty())
        ));

        assertEquals(2, buffer.numRecords());
        assertEquals(1L, buffer.minTimestamp());
        assertEquals(115L, buffer.bufferSize());

        assertEquals(Maybe.undefined(), buffer.priorValueForBuffered("todelete"));
        assertEquals(Maybe.defined(null), buffer.priorValueForBuffered("asdf"));
        assertEquals(Maybe.defined(ValueTimestampHeaders.make("previous", -1, new RecordHeaders())), buffer.priorValueForBuffered("zxcv"));

        // flush the buffer into a list in buffer order so we can make assertions about the contents.

        final List<Eviction<String, Change<String>>> evicted = new LinkedList<>();
        buffer.evictWhile(() -> true, evicted::add);

        // Several things to note:
        // * The buffered records are ordered according to their buffer time (serialized in the value of the changelog)
        // * The record timestamps are properly restored, and not conflated with the record's buffer time.
        // * The keys and values are properly restored
        // * The record topic is set to the changelog topic. This was an oversight in the original implementation,
        //   which is fixed in changelog format v1. But upgraded applications still need to be able to handle the
        //   original format.

        assertEquals(
            List.of(
                new Eviction<>(
                    "zxcv",
                    new Change<>("next", "eo4im"),
                    new ProcessorRecordContext(3L, 3, 0, "changelog-topic", new RecordHeaders())),
                new Eviction<>(
                    "asdf",
                    new Change<>("qwer", null),
                    new ProcessorRecordContext(1L, 1, 0, "changelog-topic", new RecordHeaders()))),
            evicted);

        cleanup(context, buffer);
    }

    @ParameterizedTest
    @MethodSource("parameters")
    public void shouldRestoreV1Format(final String testName, final Function<String, B> bufferSupplier) {
        setup(testName, bufferSupplier);
        final TimeOrderedKeyValueBuffer<String, String, Change<String>> buffer = bufferSupplier.apply(testName);
        final MockInternalProcessorContext<?, ?> context = makeContext();
        buffer.init(context, buffer);

        final RecordBatchingStateRestoreCallback stateRestoreCallback =
            (RecordBatchingStateRestoreCallback) context.stateRestoreCallback(testName);

        context.setRecordContext(new ProcessorRecordContext(0, 0, 0, "", new RecordHeaders()));

        final RecordHeaders v1FlagHeaders = new RecordHeaders(new Header[] {new RecordHeader("v", new byte[] {(byte) 1})});

        // These serialized formats were captured by running version 2.2 code.
        // They verify that an upgrade from 2.2 will work.
        // Do not change them.
        final String toDeleteBinary = "00000000000000000000000000000000000000000000000000000005746F70696300000000FFFFFFFF0000000EFFFFFFFF00000006646F6F6D6564";
        final String asdfBinary = "00000000000000020000000000000001000000000000000000000005746F70696300000000FFFFFFFF0000000CFFFFFFFF0000000471776572";
        final String zxcvBinary1 = "00000000000000010000000000000002000000000000000000000005746F70696300000000FFFFFFFF000000150000000870726576696F757300000005336F34696D";
        final String zxcvBinary2 = "00000000000000010000000000000003000000000000000000000005746F70696300000000FFFFFFFF0000001100000005336F34696D000000046E657874";

        stateRestoreCallback.restoreBatch(asList(
            new ConsumerRecord<>("changelog-topic",
                                 0,
                                 0,
                                 999,
                                 TimestampType.CREATE_TIME,
                                 -1,
                                 -1,
                                 "todelete".getBytes(UTF_8),
                                 hexStringToByteArray(toDeleteBinary),
                                 v1FlagHeaders,
                                 Optional.empty()),
            new ConsumerRecord<>("changelog-topic",
                                 0,
                                 1,
                                 9999,
                                 TimestampType.CREATE_TIME,
                                 -1,
                                 -1,
                                 "asdf".getBytes(UTF_8),
                                 hexStringToByteArray(asdfBinary),
                                 v1FlagHeaders,
                                 Optional.empty()),
            new ConsumerRecord<>("changelog-topic",
                                 0,
                                 2,
                                 99,
                                 TimestampType.CREATE_TIME,
                                 -1,
                                 -1,
                                 "zxcv".getBytes(UTF_8),
                                 hexStringToByteArray(zxcvBinary1),
                                 v1FlagHeaders,
                                 Optional.empty()),
            new ConsumerRecord<>("changelog-topic",
                                 0,
                                 3,
                                 100,
                                 TimestampType.CREATE_TIME,
                                 -1,
                                 -1,
                                 "zxcv".getBytes(UTF_8),
                                 hexStringToByteArray(zxcvBinary2),
                                 v1FlagHeaders,
                                 Optional.empty())
        ));

        assertEquals(3, buffer.numRecords());
        assertEquals(0L, buffer.minTimestamp());
        assertEquals(142L, buffer.bufferSize());

        stateRestoreCallback.restoreBatch(singletonList(
            new ConsumerRecord<>("changelog-topic",
                                 0,
                                 3,
                                 3,
                                 TimestampType.CREATE_TIME,
                                 -1,
                                 -1,
                                 "todelete".getBytes(UTF_8),
                                 null,
                                 new RecordHeaders(),
                                 Optional.empty())
        ));

        assertEquals(2, buffer.numRecords());
        assertEquals(1L, buffer.minTimestamp());
        assertEquals(95L, buffer.bufferSize());

        assertEquals(Maybe.undefined(), buffer.priorValueForBuffered("todelete"));
        assertEquals(Maybe.defined(null), buffer.priorValueForBuffered("asdf"));
        assertEquals(Maybe.defined(ValueTimestampHeaders.make("previous", -1, new RecordHeaders())), buffer.priorValueForBuffered("zxcv"));

        // flush the buffer into a list in buffer order so we can make assertions about the contents.

        final List<Eviction<String, Change<String>>> evicted = new LinkedList<>();
        buffer.evictWhile(() -> true, evicted::add);

        // Several things to note:
        // * The buffered records are ordered according to their buffer time (serialized in the value of the changelog)
        // * The record timestamps are properly restored, and not conflated with the record's buffer time.
        // * The keys and values are properly restored
        // * The record topic is set to the original input topic, *not* the changelog topic
        // * The record offset preserves the original input record's offset, *not* the offset of the changelog record


        assertEquals(
            List.of(
                new Eviction<>(
                    "zxcv",
                    new Change<>("next", "3o4im"),
                    getContext(3L)),
                new Eviction<>(
                    "asdf",
                    new Change<>("qwer", null),
                    getContext(1L))),
            evicted);

        cleanup(context, buffer);
    }


    @ParameterizedTest
    @MethodSource("parameters")
    public void shouldRestoreV2Format(final String testName, final Function<String, B> bufferSupplier) {
        setup(testName, bufferSupplier);
        final TimeOrderedKeyValueBuffer<String, String, Change<String>> buffer = bufferSupplier.apply(testName);
        final MockInternalProcessorContext<?, ?> context = makeContext();
        buffer.init(context, buffer);

        final RecordBatchingStateRestoreCallback stateRestoreCallback =
            (RecordBatchingStateRestoreCallback) context.stateRestoreCallback(testName);

        context.setRecordContext(new ProcessorRecordContext(0, 0, 0, "", new RecordHeaders()));

        final RecordHeaders v2FlagHeaders = new RecordHeaders(new Header[] {new RecordHeader("v", new byte[] {(byte) 2})});

        // These serialized formats were captured by running version 2.3 code.
        // They verify that an upgrade from 2.3 will work.
        // Do not change them.
        final String toDeleteBinary = "0000000000000000000000000000000000000005746F70696300000000FFFFFFFF0000000EFFFFFFFF00000006646F6F6D6564FFFFFFFF0000000000000000";
        final String asdfBinary = "0000000000000001000000000000000000000005746F70696300000000FFFFFFFF0000000CFFFFFFFF0000000471776572FFFFFFFF0000000000000002";
        final String zxcvBinary1 = "0000000000000002000000000000000000000005746F70696300000000FFFFFFFF000000140000000749474E4F52454400000005336F34696D0000000870726576696F75730000000000000001";
        final String zxcvBinary2 = "0000000000000003000000000000000000000005746F70696300000000FFFFFFFF0000001100000005336F34696D000000046E6578740000000870726576696F75730000000000000001";

        stateRestoreCallback.restoreBatch(asList(
            new ConsumerRecord<>("changelog-topic",
                                 0,
                                 0,
                                 999,
                                 TimestampType.CREATE_TIME,
                                 -1,
                                 -1,
                                 "todelete".getBytes(UTF_8),
                                 hexStringToByteArray(toDeleteBinary),
                                 v2FlagHeaders,
                                 Optional.empty()),
            new ConsumerRecord<>("changelog-topic",
                                 0,
                                 1,
                                 9999,
                                 TimestampType.CREATE_TIME,
                                 -1,
                                 -1,
                                 "asdf".getBytes(UTF_8),
                                 hexStringToByteArray(asdfBinary),
                                 v2FlagHeaders,
                                 Optional.empty()),
            new ConsumerRecord<>("changelog-topic",
                                 0,
                                 2,
                                 99,
                                 TimestampType.CREATE_TIME,
                                 -1,
                                 -1,
                                 "zxcv".getBytes(UTF_8),
                                 hexStringToByteArray(zxcvBinary1),
                                 v2FlagHeaders,
                                 Optional.empty()),
            new ConsumerRecord<>("changelog-topic",
                                 0,
                                 2,
                                 100,
                                 TimestampType.CREATE_TIME,
                                 -1,
                                 -1,
                                 "zxcv".getBytes(UTF_8),
                                 hexStringToByteArray(zxcvBinary2),
                                 v2FlagHeaders,
                                 Optional.empty())
        ));

        assertEquals(3, buffer.numRecords());
        assertEquals(0L, buffer.minTimestamp());
        assertEquals(142L, buffer.bufferSize());

        stateRestoreCallback.restoreBatch(singletonList(
            new ConsumerRecord<>("changelog-topic",
                                 0,
                                 3,
                                 3,
                                 TimestampType.CREATE_TIME,
                                 -1,
                                 -1,
                                 "todelete".getBytes(UTF_8),
                                 null,
                                 new RecordHeaders(),
                                 Optional.empty())
        ));

        assertEquals(2, buffer.numRecords());
        assertEquals(1L, buffer.minTimestamp());
        assertEquals(95L, buffer.bufferSize());

        assertEquals(Maybe.undefined(), buffer.priorValueForBuffered("todelete"));
        assertEquals(Maybe.defined(null), buffer.priorValueForBuffered("asdf"));
        assertEquals(Maybe.defined(ValueTimestampHeaders.make("previous", -1, new RecordHeaders())), buffer.priorValueForBuffered("zxcv"));

        // flush the buffer into a list in buffer order so we can make assertions about the contents.

        final List<Eviction<String, Change<String>>> evicted = new LinkedList<>();
        buffer.evictWhile(() -> true, evicted::add);

        // Several things to note:
        // * The buffered records are ordered according to their buffer time (serialized in the value of the changelog)
        // * The record timestamps are properly restored, and not conflated with the record's buffer time.
        // * The keys and values are properly restored
        // * The record topic is set to the original input topic, *not* the changelog topic
        // * The record offset preserves the original input record's offset, *not* the offset of the changelog record


        assertEquals(
            List.of(
                new Eviction<>(
                    "zxcv",
                    new Change<>("next", "3o4im"),
                    getContext(3L)),
                new Eviction<>(
                    "asdf",
                    new Change<>("qwer", null),
                    getContext(1L))),
            evicted);

        cleanup(context, buffer);
    }

    @ParameterizedTest
    @MethodSource("parameters")
    public void shouldRestoreV3FormatWithV2Header(final String testName, final Function<String, B> bufferSupplier) {
        setup(testName, bufferSupplier);
        // versions 2.4.0, 2.4.1, and 2.5.0 would have erroneously encoded a V3 record with the
        // V2 header, so we need to be sure to handle this case as well.
        // Note the data is the same as the V3 test.
        final TimeOrderedKeyValueBuffer<String, String, Change<String>> buffer = bufferSupplier.apply(testName);
        final MockInternalProcessorContext<?, ?> context = makeContext();
        buffer.init(context, buffer);

        final RecordBatchingStateRestoreCallback stateRestoreCallback =
            (RecordBatchingStateRestoreCallback) context.stateRestoreCallback(testName);

        context.setRecordContext(new ProcessorRecordContext(0, 0, 0, "", new RecordHeaders()));

        final RecordHeaders headers = new RecordHeaders(new Header[] {new RecordHeader("v", new byte[] {(byte) 2})});

        // These serialized formats were captured by running version 2.4 code.
        // They verify that an upgrade from 2.4 will work.
        // Do not change them.
        final String toDeleteBinary = "0000000000000000000000000000000000000005746F70696300000000FFFFFFFFFFFFFFFFFFFFFFFF00000006646F6F6D65640000000000000000";
        final String asdfBinary = "0000000000000001000000000000000000000005746F70696300000000FFFFFFFFFFFFFFFFFFFFFFFF00000004717765720000000000000002";
        final String zxcvBinary1 = "0000000000000002000000000000000000000005746F70696300000000FFFFFFFF0000000870726576696F75730000000749474E4F52454400000005336F34696D0000000000000001";
        final String zxcvBinary2 = "0000000000000003000000000000000000000005746F70696300000000FFFFFFFF0000000870726576696F757300000005336F34696D000000046E6578740000000000000001";

        stateRestoreCallback.restoreBatch(asList(
            new ConsumerRecord<>("changelog-topic",
                                 0,
                                 0,
                                 999,
                                 TimestampType.CREATE_TIME,
                                 -1,
                                 -1,
                                 "todelete".getBytes(UTF_8),
                                 hexStringToByteArray(toDeleteBinary),
                                 headers,
                                 Optional.empty()),
            new ConsumerRecord<>("changelog-topic",
                                 0,
                                 1,
                                 9999,
                                 TimestampType.CREATE_TIME,
                                 -1,
                                 -1,
                                 "asdf".getBytes(UTF_8),
                                 hexStringToByteArray(asdfBinary),
                                 headers,
                                 Optional.empty()),
            new ConsumerRecord<>("changelog-topic",
                                 0,
                                 2,
                                 99,
                                 TimestampType.CREATE_TIME,
                                 -1,
                                 -1,
                                 "zxcv".getBytes(UTF_8),
                                 hexStringToByteArray(zxcvBinary1),
                                 headers,
                                 Optional.empty()),
            new ConsumerRecord<>("changelog-topic",
                                 0,
                                 2,
                                 100,
                                 TimestampType.CREATE_TIME,
                                 -1,
                                 -1,
                                 "zxcv".getBytes(UTF_8),
                                 hexStringToByteArray(zxcvBinary2),
                                 headers,
                                 Optional.empty())
        ));

        assertEquals(3, buffer.numRecords());
        assertEquals(0L, buffer.minTimestamp());
        assertEquals(142L, buffer.bufferSize());

        stateRestoreCallback.restoreBatch(singletonList(
            new ConsumerRecord<>("changelog-topic",
                                 0,
                                 3,
                                 3,
                                 TimestampType.CREATE_TIME,
                                 -1,
                                 -1,
                                 "todelete".getBytes(UTF_8),
                                 null,
                                 new RecordHeaders(),
                                 Optional.empty())
        ));

        assertEquals(2, buffer.numRecords());
        assertEquals(1L, buffer.minTimestamp());
        assertEquals(95L, buffer.bufferSize());

        assertEquals(Maybe.undefined(), buffer.priorValueForBuffered("todelete"));
        assertEquals(Maybe.defined(null), buffer.priorValueForBuffered("asdf"));
        assertEquals(Maybe.defined(ValueTimestampHeaders.make("previous", -1, new RecordHeaders())), buffer.priorValueForBuffered("zxcv"));

        // flush the buffer into a list in buffer order so we can make assertions about the contents.

        final List<Eviction<String, Change<String>>> evicted = new LinkedList<>();
        buffer.evictWhile(() -> true, evicted::add);

        // Several things to note:
        // * The buffered records are ordered according to their buffer time (serialized in the value of the changelog)
        // * The record timestamps are properly restored, and not conflated with the record's buffer time.
        // * The keys and values are properly restored
        // * The record topic is set to the original input topic, *not* the changelog topic
        // * The record offset preserves the original input record's offset, *not* the offset of the changelog record


        assertEquals(
            List.of(
                new Eviction<>(
                    "zxcv",
                    new Change<>("next", "3o4im"),
                    getContext(3L)),
                new Eviction<>(
                    "asdf",
                    new Change<>("qwer", null),
                    getContext(1L))),
            evicted);

        cleanup(context, buffer);
    }

    @ParameterizedTest
    @MethodSource("parameters")
    public void shouldRestoreV3Format(final String testName, final Function<String, B> bufferSupplier) {
        setup(testName, bufferSupplier);
        final TimeOrderedKeyValueBuffer<String, String, Change<String>> buffer = bufferSupplier.apply(testName);
        final MockInternalProcessorContext<?, ?> context = makeContext();
        buffer.init(context, buffer);

        final RecordBatchingStateRestoreCallback stateRestoreCallback =
            (RecordBatchingStateRestoreCallback) context.stateRestoreCallback(testName);

        context.setRecordContext(new ProcessorRecordContext(0, 0, 0, "", new RecordHeaders()));

        final RecordHeaders headers = new RecordHeaders(new Header[] {new RecordHeader("v", new byte[] {(byte) 3})});

        // These serialized formats were captured by running version 2.4 code.
        // They verify that an upgrade from 2.4 will work.
        // Do not change them.
        final String toDeleteBinary = "0000000000000000000000000000000000000005746F70696300000000FFFFFFFFFFFFFFFFFFFFFFFF00000006646F6F6D65640000000000000000";
        final String asdfBinary = "0000000000000001000000000000000000000005746F70696300000000FFFFFFFFFFFFFFFFFFFFFFFF00000004717765720000000000000002";
        final String zxcvBinary1 = "0000000000000002000000000000000000000005746F70696300000000FFFFFFFF0000000870726576696F75730000000749474E4F52454400000005336F34696D0000000000000001";
        final String zxcvBinary2 = "0000000000000003000000000000000000000005746F70696300000000FFFFFFFF0000000870726576696F757300000005336F34696D000000046E6578740000000000000001";

        stateRestoreCallback.restoreBatch(asList(
            new ConsumerRecord<>("changelog-topic",
                                 0,
                                 0,
                                 999,
                                 TimestampType.CREATE_TIME,
                                 -1,
                                 -1,
                                 "todelete".getBytes(UTF_8),
                                 hexStringToByteArray(toDeleteBinary),
                                 headers,
                                 Optional.empty()),
            new ConsumerRecord<>("changelog-topic",
                                 0,
                                 1,
                                 9999,
                                 TimestampType.CREATE_TIME,
                                 -1,
                                 -1,
                                 "asdf".getBytes(UTF_8),
                                 hexStringToByteArray(asdfBinary),
                                 headers,
                                 Optional.empty()),
            new ConsumerRecord<>("changelog-topic",
                                 0,
                                 2,
                                 99,
                                 TimestampType.CREATE_TIME,
                                 -1,
                                 -1,
                                 "zxcv".getBytes(UTF_8),
                                 hexStringToByteArray(zxcvBinary1),
                                 headers,
                                 Optional.empty()),
            new ConsumerRecord<>("changelog-topic",
                                 0,
                                 2,
                                 100,
                                 TimestampType.CREATE_TIME,
                                 -1,
                                 -1,
                                 "zxcv".getBytes(UTF_8),
                                 hexStringToByteArray(zxcvBinary2),
                                 headers,
                                 Optional.empty())
        ));

        assertEquals(3, buffer.numRecords());
        assertEquals(0L, buffer.minTimestamp());
        assertEquals(142L, buffer.bufferSize());

        stateRestoreCallback.restoreBatch(singletonList(
            new ConsumerRecord<>("changelog-topic",
                                 0,
                                 3,
                                 3,
                                 TimestampType.CREATE_TIME,
                                 -1,
                                 -1,
                                 "todelete".getBytes(UTF_8),
                                 null,
                                 new RecordHeaders(),
                                 Optional.empty())
        ));

        assertEquals(2, buffer.numRecords());
        assertEquals(1L, buffer.minTimestamp());
        assertEquals(95L, buffer.bufferSize());

        assertEquals(Maybe.undefined(), buffer.priorValueForBuffered("todelete"));
        assertEquals(Maybe.defined(null), buffer.priorValueForBuffered("asdf"));
        assertEquals(Maybe.defined(ValueTimestampHeaders.make("previous", -1, new RecordHeaders())), buffer.priorValueForBuffered("zxcv"));

        // flush the buffer into a list in buffer order so we can make assertions about the contents.

        final List<Eviction<String, Change<String>>> evicted = new LinkedList<>();
        buffer.evictWhile(() -> true, evicted::add);

        // Several things to note:
        // * The buffered records are ordered according to their buffer time (serialized in the value of the changelog)
        // * The record timestamps are properly restored, and not conflated with the record's buffer time.
        // * The keys and values are properly restored
        // * The record topic is set to the original input topic, *not* the changelog topic
        // * The record offset preserves the original input record's offset, *not* the offset of the changelog record


        assertEquals(
            List.of(
                new Eviction<>(
                    "zxcv",
                    new Change<>("next", "3o4im"),
                    getContext(3L)),
                new Eviction<>(
                    "asdf",
                    new Change<>("qwer", null),
                    getContext(1L))),
            evicted);

        cleanup(context, buffer);
    }

    @ParameterizedTest
    @MethodSource("parameters")
    public void shouldNotRestoreUnrecognizedVersionRecord(final String testName, final Function<String, B> bufferSupplier) {
        setup(testName, bufferSupplier);
        final TimeOrderedKeyValueBuffer<String, String, Change<String>> buffer = bufferSupplier.apply(testName);
        final MockInternalProcessorContext<?, ?> context = makeContext();
        buffer.init(context, buffer);

        final RecordBatchingStateRestoreCallback stateRestoreCallback =
            (RecordBatchingStateRestoreCallback) context.stateRestoreCallback(testName);

        context.setRecordContext(new ProcessorRecordContext(0, 0, 0, "", new RecordHeaders()));

        final RecordHeaders unknownFlagHeaders = new RecordHeaders(new Header[] {new RecordHeader("v", new byte[] {(byte) -1})});

        final byte[] todeleteValue = getBufferValue("doomed", 0).serialize(0).array();
        try {
            assertThrows(
                IllegalArgumentException.class,
                () -> stateRestoreCallback.restoreBatch(singletonList(
                    new ConsumerRecord<>("changelog-topic",
                                         0,
                                         0,
                                         999,
                                         TimestampType.CREATE_TIME,
                                         -1,
                                         -1,
                                         "todelete".getBytes(UTF_8),
                                         ByteBuffer.allocate(Long.BYTES + todeleteValue.length).putLong(0L).put(todeleteValue).array(),
                                         unknownFlagHeaders,
                                         Optional.empty())
                )),
                "should not restore a record with an unrecognized version header"
            );
        } finally {
            cleanup(context, buffer);
        }
    }

    @ParameterizedTest
    @MethodSource("parameters")
    public void shouldAllowPutFromEvictionCallback(final String testName, final Function<String, B> bufferSupplier) {
        setup(testName, bufferSupplier);
        final TimeOrderedKeyValueBuffer<String, String, Change<String>> buffer = bufferSupplier.apply(testName);
        final MockInternalProcessorContext<?, ?> context = makeContext();
        buffer.init(context, buffer);

        putRecord(buffer, context, 0L, 0L, "a", "1");
        putRecord(buffer, context, 1L, 1L, "b", "2");

        final List<String> evictedKeys = new ArrayList<>();
        // modifying the buffer from within the callback used to throw a ConcurrentModificationException
        buffer.evictWhile(() -> buffer.numRecords() > 0 && buffer.minTimestamp() < 2L, kv -> {
            evictedKeys.add(kv.key());
            if (evictedKeys.size() == 1) {
                putRecord(buffer, context, 5L, 2L, "c", "3");
            }
        });

        assertEquals(List.of("a", "b"), evictedKeys);
        assertEquals(1, buffer.numRecords());
        assertEquals(5L, buffer.minTimestamp());
        cleanup(context, buffer);
    }

    @ParameterizedTest
    @MethodSource("parameters")
    public void shouldNotEmitStaleValueWhenCallbackUpdatesNotYetEvictedKey(final String testName, final Function<String, B> bufferSupplier) {
        setup(testName, bufferSupplier);
        final TimeOrderedKeyValueBuffer<String, String, Change<String>> buffer = bufferSupplier.apply(testName);
        final MockInternalProcessorContext<?, ?> context = makeContext();
        buffer.init(context, buffer);

        putRecord(buffer, context, 0L, 0L, "a", "1");
        putRecord(buffer, context, 1L, 1L, "b", "1");

        final List<String> emitted = new ArrayList<>();
        buffer.evictWhile(() -> buffer.numRecords() > 0, kv -> {
            emitted.add(kv.key() + "=" + kv.value().newValue);
            if ("a".equals(kv.key())) {
                // update a key that was not evicted yet
                putRecord(buffer, context, 1L, 2L, "b", "99");
            }
        });

        assertEquals(List.of("a=1", "b=99"), emitted);
        assertEquals(0, buffer.numRecords());
        cleanup(context, buffer);
    }

    private static void putRecord(final TimeOrderedKeyValueBuffer<String, String, Change<String>> buffer,
                                  final MockInternalProcessorContext<?, ?> context,
                                  final long streamTime,
                                  final long recordTimestamp,
                                  final String key,
                                  final String value) {
        final ProcessorRecordContext recordContext = getContext(recordTimestamp);
        context.setRecordContext(recordContext);
        buffer.put(streamTime, new Record<>(key, new Change<>(value, null), 0L), recordContext);
    }

    @SuppressWarnings("resource")
    private static BufferValue getBufferValue(final String value, final long timestamp) {
        return new BufferValue(
            null,
            null,
            new StringSerializer().serialize(null, value),
            getContext(timestamp)
        );
    }

    private static ProcessorRecordContext getContext(final long recordTimestamp) {
        return new ProcessorRecordContext(recordTimestamp, 0, 0, "topic", new RecordHeaders());
    }


    // to be used to generate future hex-encoded values
//    private static final char[] HEX_ARRAY = "0123456789ABCDEF".toCharArray();
//    private static String bytesToHex(final byte[] bytes) {
//        final char[] hexChars = new char[bytes.length * 2];
//        for (int j = 0; j < bytes.length; j++) {
//            final int v = bytes[j] & 0xFF;
//            hexChars[j * 2] = HEX_ARRAY[v >>> 4];
//            hexChars[j * 2 + 1] = HEX_ARRAY[v & 0x0F];
//        }
//        return new String(hexChars);
//    }

    private static byte[] hexStringToByteArray(final String hexString) {
        final int len = hexString.length();
        final byte[] data = new byte[len / 2];
        for (int i = 0; i < len; i += 2) {
            data[i / 2] = (byte) ((Character.digit(hexString.charAt(i), 16) << 4)
                + Character.digit(hexString.charAt(i + 1), 16));
        }
        return data;
    }

    @ParameterizedTest
    @MethodSource("parameters")
    public void shouldRegisterStoreBeforeMarkingItOpen(final String testName, final Function<String, B> bufferSupplier) {
        setup(testName, bufferSupplier);
        final TimeOrderedKeyValueBuffer<String, String, Change<String>> buffer = bufferSupplier.apply(testName);
        final InternalMockProcessorContext<?, ?> context = new InternalMockProcessorContext<>(
            TestUtils.tempDirectory(),
            Serdes.String(),
            Serdes.String(),
            new StreamsConfig(StreamsTestUtils.getStreamsConfig()));
        try {
            assertFalse(StateStoreInitTestUtils.isOpenWhenRegistered(buffer, context));
            assertTrue(buffer.isOpen());
        } finally {
            buffer.close();
        }
    }
}
