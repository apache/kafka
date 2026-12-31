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

import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.common.utils.internals.ByteUtils;
import org.apache.kafka.streams.state.StateSerdes;
import org.apache.kafka.streams.state.ValueAndTimestamp;
import org.apache.kafka.streams.state.ValueTimestampHeaders;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.stream.Stream;

import static org.apache.kafka.streams.state.internals.Utils.hasEmptyHeaders;
import static org.apache.kafka.streams.state.internals.Utils.rawHeadersTimestampPrefix;
import static org.apache.kafka.streams.state.internals.Utils.rawPlainValue;
import static org.apache.kafka.streams.state.internals.Utils.rawTimestampedValue;
import static org.apache.kafka.streams.state.internals.Utils.rawValueTimestampHeaders;
import static org.apache.kafka.streams.state.internals.Utils.rawValueTimestampHeadersFromValueWithHeaders;
import static org.apache.kafka.streams.state.internals.Utils.rawValueWithHeaders;
import static org.apache.kafka.streams.state.internals.Utils.readBytes;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class UtilsTest {
    private static final String TOPIC = "test-topic";
    private static final String VALUE_STR = "test-value";
    private static final byte[] VALUE = VALUE_STR.getBytes(StandardCharsets.UTF_8);
    private static final long TIMESTAMP = 123456789L;
    private static final byte[] HEADERS = "test-headers".getBytes(StandardCharsets.UTF_8);
    // Header size's varint encoding cannot exceed 5 bytes (see @{link ByteUtils#readVarint(ByteBuffer)})
    private static final int MAX_VARINT_SIZE = 5;
    private static final int OVERFLOW_HEADERS_SIZE = (1 + MAX_VARINT_SIZE) + HEADERS.length + StateSerdes.TIMESTAMP_SIZE + VALUE.length;
    // 1 byte header size, 0 byte empty headers, and timestamp
    private static final int MIN_SIZE = 1 + 0 + StateSerdes.TIMESTAMP_SIZE;

    @Test
    public void shouldExtractRawPlainValue() {
        // Format: [headersSize(varint)][headers][timestamp(8)][value]
        // Create a value with headers size=0, timestamp=-1, value="test"
        final byte[] value = "test".getBytes();
        final ByteBuffer buffer = ByteBuffer.allocate(1 + 8 + value.length);
        buffer.put((byte) 0x00); // headers size = 0
        buffer.putLong(-1L); // timestamp = -1
        buffer.put(value);

        final byte[] result = rawPlainValue(buffer.array());

        assertArrayEquals(value, result);
    }

    @Test
    public void shouldBuildRawValueWithHeaders() {
        final Headers headers = new RecordHeaders().add("h", new byte[] {1});

        final byte[] res = rawValueWithHeaders(VALUE, headers);

        assertEquals(headers, Utils.headers(res));
        assertArrayEquals(VALUE, Utils.rawAggregation(res));
    }

    @Test
    public void shouldBuildRawValueWithEmptyHeaders() {
        final byte[] res = rawValueWithHeaders(VALUE, null);

        assertTrue(hasEmptyHeaders(res));
        assertArrayEquals(VALUE, Utils.rawAggregation(res));
    }

    @Test
    public void shouldReturnNullForNullRawValueWithHeaders() {
        assertNull(rawValueWithHeaders(null, new RecordHeaders()));
    }

    @Test
    public void shouldReturnNullForNullRawPlainValue() {
        assertNull(rawPlainValue(null));
    }

    @Test
    public void shouldReturnNullForNullRawTimestampedValue() {
        assertNull(rawTimestampedValue(null));
    }

    @Test
    public void shouldExtractRawValueWithEmptyHeaders() {
        final byte[] res = rawPlainValue(timestampedValueWithEmptyHeaders(VALUE));
        assertArrayEquals(VALUE, res);
    }

    @ParameterizedTest
    @ValueSource(strings = { VALUE_STR, "" })
    public void testRawTimestampedValue(final String valueStr) {
        final byte[] value = valueStr.getBytes(StandardCharsets.UTF_8);
        final byte[] headers = headersOf(HEADERS);

        final byte[] inputBytes = headersTimestampValueOf(headers, value);
        final byte[] outputBytes = rawTimestampedValue(inputBytes);

        assertArrayEquals(timestampedValueOf(value), outputBytes);
    }

    @Test
    public void testRawTimestampedValueWithEmptyHeaders() {
        final byte[] input = timestampedValueWithEmptyHeaders(VALUE);
        final byte[] res = rawTimestampedValue(input);
        final ByteBuffer buf = ByteBuffer.wrap(res);
        assertEquals(TIMESTAMP, buf.getLong());

        assertEquals(VALUE.length, buf.remaining());
        final byte[] resValue = new byte[buf.remaining()];
        buf.get(resValue);
        assertArrayEquals(VALUE, resValue);
    }

    @ParameterizedTest
    @MethodSource("invalidHeaderSizes")
    public void testRawTimestampedValueWithInvalidHeadersSize(final int invalidHeaderSize) {
        final byte[] invalidHeaders = headersOf(HEADERS, invalidHeaderSize);
        final byte[] inputBytes = headersTimestampValueOf(invalidHeaders, VALUE);
        assertThrows(SerializationException.class, () -> rawTimestampedValue(inputBytes));
    }

    @Test
    public void testRawTimestampedValueWithoutTimestamp() {
        assertThrows(SerializationException.class, () -> rawTimestampedValue(VALUE));
    }

    @Test
    public void testRawTimestampedValueWithSerdes() {
        final Headers headers = new RecordHeaders().add("key1", "value1".getBytes(StandardCharsets.UTF_8));
        final ValueTimestampHeaders<String> input = ValueTimestampHeaders.make(VALUE_STR, TIMESTAMP, headers);
        try (
            final ValueTimestampHeadersSerializer<String> serializer = new ValueTimestampHeadersSerializer<>(new StringSerializer());
            final ValueAndTimestampSerde<String> stringSerde = new ValueAndTimestampSerde<>(Serdes.String())
        ) {
            final byte[] inputBytes = serializer.serialize(TOPIC, input);
            final byte[] outputBytes = rawTimestampedValue(inputBytes);
            final ValueAndTimestamp<String> output = stringSerde.deserializer().deserialize(TOPIC, outputBytes);

            assertEquals(TIMESTAMP, output.timestamp());
            assertEquals(VALUE_STR, output.value());
        }
    }

    @Test
    public void testEmptyHeadersAndTimestamp() {
        final byte[] empty = new byte[MIN_SIZE];
        empty[0] = (byte) 0x00; // header size
        assertTrue(hasEmptyHeaders(empty));

        final byte[] nonEmpty = new byte[MIN_SIZE];
        nonEmpty[0] = (byte) 0x01; // header size
        assertFalse(hasEmptyHeaders(nonEmpty));
    }

    @ParameterizedTest
    @ValueSource(bytes = { 0x10, 0x11 })
    public void testEmptyHeadersAndTimestampWithInvalidHeaderSizes(final byte invalidSize) {
        final byte[] invalid = new byte[MIN_SIZE];
        invalid[0] = invalidSize; // header size
        assertFalse(hasEmptyHeaders(invalid));
    }

    @Test
    public void testReadBytes() {
        final ByteBuffer buf = ByteBuffer.wrap(VALUE);

        assertThrows(SerializationException.class, () -> readBytes(buf, -1));
        assertThrows(SerializationException.class, () -> readBytes(buf, VALUE.length + 1));
        
        assertEquals('t', readBytes(buf, 1)[0]);
        assertEquals('e', readBytes(buf, 1)[0]);

        final byte[] nextTwo = readBytes(buf, 2);
        assertEquals(2, nextTwo.length);
        assertEquals('s', nextTwo[0]);
        assertEquals('t', nextTwo[1]);

        final byte[] tail = readBytes(buf, buf.remaining());
        assertEquals(6, tail.length);
        assertArrayEquals("-value".getBytes(StandardCharsets.UTF_8), tail);

        assertThrows(SerializationException.class, () -> readBytes(buf, 1));
    }

    @Test
    public void shouldExtractHeadersTimestampPrefixWithHeaders() {
        final byte[] headers = headersOf(HEADERS);
        final byte[] input = headersTimestampValueOf(headers, VALUE);

        // The prefix is everything rawPlainValue() strips: [headersSize(varint)][headers][timestamp].
        final byte[] expected = new byte[headers.length + StateSerdes.TIMESTAMP_SIZE];
        ByteBuffer.wrap(expected).put(headers).putLong(TIMESTAMP);

        assertArrayEquals(expected, rawHeadersTimestampPrefix(input));
    }

    @Test
    public void shouldExtractHeadersTimestampPrefixWithEmptyHeaders() {
        // Empty headers encode as a single-byte varint, so the prefix is 1 + 8 bytes.
        final byte[] prefix = rawHeadersTimestampPrefix(timestampedValueWithEmptyHeaders(VALUE));

        assertEquals(MIN_SIZE, prefix.length);
        assertEquals((byte) 0x00, prefix[0]);
        assertEquals(TIMESTAMP, ByteBuffer.wrap(prefix, 1, StateSerdes.TIMESTAMP_SIZE).getLong());
    }

    @Test
    public void shouldReturnNullForNullRawHeadersTimestampPrefix() {
        assertNull(rawHeadersTimestampPrefix(null));
    }

    @Test
    public void shouldRebuildValueTimestampHeadersFromPrefixAndPlainValue() {
        final byte[] input = headersTimestampValueOf(headersOf(HEADERS), VALUE);

        // Splitting and rejoining must be lossless, for headers and for the empty-headers case.
        assertArrayEquals(input, rawValueTimestampHeaders(rawHeadersTimestampPrefix(input), rawPlainValue(input)));

        final byte[] empty = timestampedValueWithEmptyHeaders(VALUE);
        assertArrayEquals(empty, rawValueTimestampHeaders(rawHeadersTimestampPrefix(empty), rawPlainValue(empty)));
    }

    @Test
    public void shouldReturnNullWhenRebuildingFromNullPlainValue() {
        assertNull(rawValueTimestampHeaders(rawHeadersTimestampPrefix(timestampedValueWithEmptyHeaders(VALUE)), null));
    }

    @Test
    public void shouldBuildValueTimestampHeadersFromPlainValueTimestampAndHeaders() {
        final Headers headers = new RecordHeaders(new Header[]{new RecordHeader("h", "hv".getBytes(StandardCharsets.UTF_8))});
        final byte[] built = rawValueTimestampHeaders(VALUE, TIMESTAMP, headers);

        // Building must be the exact inverse of the extracting helpers.
        assertArrayEquals(VALUE, rawPlainValue(built));
        assertEquals(TIMESTAMP, Utils.timestamp(built));
        assertEquals(headers, Utils.headers(built));
    }

    @Test
    public void shouldBuildValueTimestampHeadersWithEmptyHeadersLikeTheTimestampOnlyOverload() {
        // Empty and null headers must both encode as headersSize=0, i.e. exactly what the overload
        // without headers produces -- otherwise the two writers would disagree on the wire format.
        final byte[] expected = timestampedValueWithEmptyHeaders(VALUE);

        assertArrayEquals(expected, rawValueTimestampHeaders(VALUE, TIMESTAMP));
        assertArrayEquals(expected, rawValueTimestampHeaders(VALUE, TIMESTAMP, new RecordHeaders()));
        assertArrayEquals(expected, rawValueTimestampHeaders(VALUE, TIMESTAMP, null));
    }

    @Test
    public void shouldReturnNullWhenBuildingFromNullPlainValueWithHeaders() {
        assertNull(rawValueTimestampHeaders(null, TIMESTAMP, new RecordHeaders()));
    }

    @Test
    public void shouldInsertTimestampIntoValueWithHeaders() {
        final Headers headers = new RecordHeaders(new Header[]{new RecordHeader("h", "hv".getBytes(StandardCharsets.UTF_8))});

        assertArrayEquals(
            rawValueTimestampHeaders(VALUE, TIMESTAMP, headers),
            rawValueTimestampHeadersFromValueWithHeaders(rawValueWithHeaders(VALUE, headers), TIMESTAMP));
        assertArrayEquals(
            timestampedValueWithEmptyHeaders(VALUE),
            rawValueTimestampHeadersFromValueWithHeaders(rawValueWithHeaders(VALUE, new RecordHeaders()), TIMESTAMP));
    }

    @Test
    public void shouldInsertTimestampIntoValueWithHeadersAndEmptyValue() {
        final byte[] empty = new byte[0];

        assertArrayEquals(
            rawValueTimestampHeaders(empty, TIMESTAMP),
            rawValueTimestampHeadersFromValueWithHeaders(rawValueWithHeaders(empty, null), TIMESTAMP));
    }

    @Test
    public void shouldReturnNullWhenInsertingTimestampIntoNullValueWithHeaders() {
        assertNull(rawValueTimestampHeadersFromValueWithHeaders(null, TIMESTAMP));
    }

    @Test
    public void shouldThrowWhenInsertingTimestampIntoValueWithHeadersWithInvalidHeadersSize() {
        // headers size says 10 bytes, but only 2 bytes follow
        final ByteBuffer buffer = ByteBuffer.allocate(ByteUtils.sizeOfVarint(10) + 2);
        ByteUtils.writeVarint(10, buffer);
        buffer.put(new byte[2]);

        assertThrows(SerializationException.class, () -> rawValueTimestampHeadersFromValueWithHeaders(buffer.array(), TIMESTAMP));
    }

    private static byte[] timestampedValueWithEmptyHeaders(final byte[] value) {
        // header size: 1 byte, empty headers: 0 byte, timestamp: 8 bytes, plain value length
        final byte[] res = new byte[1 + 0 + StateSerdes.TIMESTAMP_SIZE + value.length];
        final ByteBuffer buf = ByteBuffer.wrap(res);
        buf.put((byte) 0x00); // header size
        buf.putLong(TIMESTAMP);
        buf.put(value);
        return res;
    }

    private static byte[] timestampedValueWithEmptyHeadersInvalidTimestamp() {
        // header size: 1 byte, empty headers: 0 bytes, invalid timestamp: 1 byte, value: 1 byte
        final byte[] invalid = new byte[1 + 0 + 1 + 1];
        final ByteBuffer buf = ByteBuffer.wrap(invalid);
        buf.put((byte) 0x00); // header size
        buf.put((byte) 0x01); // invalid timestamp, should be StateSerde.TIMESTAMP_SIZE
        buf.put((byte) 0x02); // plain value, small enough for the whole data to go under the min data size
        return invalid;
    }

    private static Stream<Arguments> invalidHeaderSizes() {
        return Stream.of(-1, Integer.MAX_VALUE, Integer.MIN_VALUE, OVERFLOW_HEADERS_SIZE).map(Arguments::of);
    }

    private static byte[] headersOf(final byte[] headersBytes) {
        return headersOf(headersBytes, headersBytes.length);
    }

    private static byte[] headersOf(final byte[] headerBytes, final int injectedHeadersSize) {
        final ByteBuffer buf = ByteBuffer.allocate(MAX_VARINT_SIZE + headerBytes.length);
        ByteUtils.writeVarint(injectedHeadersSize, buf);
        buf.put(headerBytes);
        buf.flip();
        final byte[] res = new byte[buf.limit()];
        buf.get(res);
        return res;
    }

    private static byte[] headersTimestampValueOf(final byte[] headers, final byte[] value) {
        final byte[] res = new byte[headers.length + StateSerdes.TIMESTAMP_SIZE + value.length];
        final ByteBuffer buf = ByteBuffer.wrap(res);
        buf.put(headers);
        buf.putLong(TIMESTAMP);
        buf.put(value);
        return res;
    }

    private static byte[] timestampedValueOf(final byte[] value) {
        final byte[] res = new byte[StateSerdes.TIMESTAMP_SIZE + value.length];
        final ByteBuffer buf = ByteBuffer.wrap(res);
        buf.putLong(TIMESTAMP);
        buf.put(value);
        return res;
    }
}
