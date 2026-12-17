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
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.serialization.LongDeserializer;
import org.apache.kafka.common.utils.internals.ByteUtils;
import org.apache.kafka.streams.state.StateSerdes;

import java.nio.ByteBuffer;

public class Utils {
    private static final LongDeserializer LONG_DESERIALIZER = new LongDeserializer();

    /**
     * Check if the input value (with timestamp or not) contains headers size equal to zero
     */
    public static boolean hasEmptyHeaders(final byte[] rawValueHeaders) {
        return rawValueHeaders.length > 0 && rawValueHeaders[0] == 0x00;
    }

    /**
     * Extract headers from serialized value (with timestamp or not) with headers
     */
    public static Headers headers(final byte[] valueWithHeaders) {
        if (valueWithHeaders == null) {
            return null;
        }

        // If the header is empty, simply return it
        if (hasEmptyHeaders(valueWithHeaders)) {
            return new RecordHeaders();
        }

        final ByteBuffer buffer = ByteBuffer.wrap(valueWithHeaders);
        return readHeaders(buffer);
    }

    /**
     * Extract the raw aggregation bytes from serialized AggregationWithHeaders,
     * stripping the headers prefix.
     */
    public static byte[] rawAggregation(final byte[] aggregationWithHeaders) {
        if (aggregationWithHeaders == null) {
            return null;
        }

        // If the header is empty, then copy the value bytes directly
        if (hasEmptyHeaders(aggregationWithHeaders)) {
            // Strip header size's varint byte, and empty headers consume no bytes
            final byte[] aggregation = new byte[aggregationWithHeaders.length - 1]; 
            System.arraycopy(aggregationWithHeaders, 1, aggregation, 0, aggregation.length);
            return aggregation;
        }

        final ByteBuffer buffer = ByteBuffer.wrap(aggregationWithHeaders);
        // Skip the headers bytes without deserializing or copying
        final int headersSize = ByteUtils.readVarint(buffer);
        buffer.position(buffer.position() + headersSize); 
        return readBytes(buffer, buffer.remaining());
    }

    /**
     * Extract raw plain value from serialized ValueTimestampHeaders.
     * This strips both the headers and timestamp portions.
     *
     * Format conversion:
     * Input:  [headersSize(varint)][headers][timestamp(8)][value]
     * Output: [value]
     */
    public static byte[] rawPlainValue(final byte[] rawValueTimestampHeaders) {
        if (rawValueTimestampHeaders == null) {
            return null;
        }

        // If the header is empty, then copy the value bytes directly
        if (hasEmptyHeaders(rawValueTimestampHeaders)) {
            // Strip header size (varint 1 byte), empty headers (no bytes), and timestamp
            final byte[] rawValue = new byte[rawValueTimestampHeaders.length - 1 - StateSerdes.TIMESTAMP_SIZE]; 
            System.arraycopy(rawValueTimestampHeaders, 1 + StateSerdes.TIMESTAMP_SIZE, rawValue, 0, rawValue.length);
            return rawValue;
        }

        final ByteBuffer buffer = ByteBuffer.wrap(rawValueTimestampHeaders);
        final int headersSize = ByteUtils.readVarint(buffer);
        // Skip headers and timestamp (8 bytes)
        buffer.position(buffer.position() + headersSize + 8);

        final byte[] result = new byte[buffer.remaining()];
        buffer.get(result);
        return result;
    }

    /**
     * Build a serialized ValueTimestampHeaders with empty headers from a plain value and a timestamp.
     * This is the inverse of {@link #rawPlainValue(byte[])} for the empty-headers case.
     *
     * Format conversion:
     * Input:  [value], timestamp
     * Output: [headersSize(varint)=0][timestamp(8)][value]
     */
    public static byte[] rawValueTimestampHeaders(final byte[] rawPlainValue, final long timestamp) {
        return rawValueTimestampHeaders(rawPlainValue, timestamp, null);
    }

    /**
     * Build a serialized ValueTimestampHeaders from a plain value, a timestamp and headers.
     * This is the inverse of {@link #rawPlainValue(byte[])}.
     *
     * Format conversion:
     * Input:  [value], timestamp, headers
     * Output: [headersSize(varint)][headers][timestamp(8)][value]
     */
    public static byte[] rawValueTimestampHeaders(final byte[] rawPlainValue,
                                                  final long timestamp,
                                                  final Headers headers) {
        if (rawPlainValue == null) {
            return null;
        }

        final HeadersSerializer.PreSerializedHeaders preSerializedHeaders = HeadersSerializer.prepareSerialization(headers);
        final ByteBuffer buffer = ByteBuffer.allocate(
            ByteUtils.sizeOfVarint(preSerializedHeaders.requiredBufferSizeForHeaders)
                + preSerializedHeaders.requiredBufferSizeForHeaders
                + StateSerdes.TIMESTAMP_SIZE
                + rawPlainValue.length);
        ByteUtils.writeVarint(preSerializedHeaders.requiredBufferSizeForHeaders, buffer);
        return HeadersSerializer.serialize(preSerializedHeaders, buffer)
            .putLong(timestamp)
            .put(rawPlainValue)
            .array();
    }

    /**
     * Build a serialized value-with-headers from a plain value and headers (no timestamp).
     * {@code null} headers are treated as empty headers; the given headers are not modified.
     *
     * Format conversion:
     * Input:  [value], headers
     * Output: [headersSize(varint)][headers][value]
     */
    public static byte[] rawValueWithHeaders(final byte[] rawPlainValue, final Headers headers) {
        if (rawPlainValue == null) {
            return null;
        }

        final HeadersSerializer.PreSerializedHeaders preSerializedHeaders = HeadersSerializer.prepareSerialization(headers);
        final ByteBuffer buffer = ByteBuffer.allocate(
            ByteUtils.sizeOfVarint(preSerializedHeaders.requiredBufferSizeForHeaders)
                + preSerializedHeaders.requiredBufferSizeForHeaders
                + rawPlainValue.length);
        ByteUtils.writeVarint(preSerializedHeaders.requiredBufferSizeForHeaders, buffer);
        return HeadersSerializer.serialize(preSerializedHeaders, buffer)
            .put(rawPlainValue)
            .array();
    }

    /**
     * Build a serialized ValueTimestampHeaders from a serialized value-with-headers and a timestamp,
     * by inserting the timestamp between the headers and the value. The headers are not deserialized.
     *
     * Format conversion:
     * Input:  [headersSize(varint)][headers][value], timestamp
     * Output: [headersSize(varint)][headers][timestamp(8)][value]
     */
    public static byte[] rawValueTimestampHeadersFromValueWithHeaders(final byte[] rawValueWithHeaders,
                                                                      final long timestamp) {
        if (rawValueWithHeaders == null) {
            return null;
        }

        final ByteBuffer input = ByteBuffer.wrap(rawValueWithHeaders);
        final int headersSize = ByteUtils.readVarint(input);
        if (headersSize < 0 || headersSize > input.remaining()) {
            throw new SerializationException(
                "Invalid format: headers size " + headersSize + ", but buffer size " + input.remaining()
            );
        }
        final int prefixLength = input.position() + headersSize;

        return ByteBuffer.allocate(rawValueWithHeaders.length + StateSerdes.TIMESTAMP_SIZE)
            .put(rawValueWithHeaders, 0, prefixLength)
            .putLong(timestamp)
            .put(rawValueWithHeaders, prefixLength, rawValueWithHeaders.length - prefixLength)
            .array();
    }

    /**
     * Extract the headers-and-timestamp prefix of a serialized ValueTimestampHeaders, i.e. exactly
     * the part that {@link #rawPlainValue(byte[])} strips off. Splitting a value this way lets the
     * plain value bytes and their headers/timestamp be stored or transmitted separately and then
     * recombined with {@link #rawValueTimestampHeaders(byte[], byte[])}.
     *
     * Format conversion:
     * Input:  [headersSize(varint)][headers][timestamp(8)][value]
     * Output: [headersSize(varint)][headers][timestamp(8)]
     */
    public static byte[] rawHeadersTimestampPrefix(final byte[] rawValueTimestampHeaders) {
        if (rawValueTimestampHeaders == null) {
            return null;
        }

        final ByteBuffer buffer = ByteBuffer.wrap(rawValueTimestampHeaders);
        final int headersSize = ByteUtils.readVarint(buffer);
        final int prefixLength = buffer.position() + headersSize + StateSerdes.TIMESTAMP_SIZE;

        final byte[] prefix = new byte[prefixLength];
        System.arraycopy(rawValueTimestampHeaders, 0, prefix, 0, prefixLength);
        return prefix;
    }

    /**
     * Rebuild a serialized ValueTimestampHeaders from a prefix produced by
     * {@link #rawHeadersTimestampPrefix(byte[])} and the plain value bytes it was split from.
     *
     * Format conversion:
     * Input:  [headersSize(varint)][headers][timestamp(8)], [value]
     * Output: [headersSize(varint)][headers][timestamp(8)][value]
     */
    public static byte[] rawValueTimestampHeaders(final byte[] rawHeadersTimestampPrefix, final byte[] rawPlainValue) {
        if (rawPlainValue == null) {
            return null;
        }

        final byte[] result = new byte[rawHeadersTimestampPrefix.length + rawPlainValue.length];
        System.arraycopy(rawHeadersTimestampPrefix, 0, result, 0, rawHeadersTimestampPrefix.length);
        System.arraycopy(rawPlainValue, 0, result, rawHeadersTimestampPrefix.length, rawPlainValue.length);
        return result;
    }

    /**
     * Extract raw timestamped value (timestamp + value) from serialized ValueTimestampHeaders.
     * This strips the headers portion but keeps timestamp and value intact.
     *
     * Format conversion:
     * Input:  [headersSize(varint)][headers][timestamp(8)][value]
     * Output: [timestamp(8)][value]
     */
    public static byte[] rawTimestampedValue(final byte[] rawValueTimestampHeaders) {
        if (rawValueTimestampHeaders == null) {
            return null;
        }

        // If the header is empty, then copy the value and timestamp bytes directly
        if (hasEmptyHeaders(rawValueTimestampHeaders)) {
            // Strip header size (varint 1 byte), empty headers (no bytes)
            final byte[] rawValueAndTimestamp = new byte[rawValueTimestampHeaders.length - 1]; 
            System.arraycopy(rawValueTimestampHeaders, 1, rawValueAndTimestamp, 0, rawValueAndTimestamp.length);
            return rawValueAndTimestamp;
        }

        final ByteBuffer buffer = ByteBuffer.wrap(rawValueTimestampHeaders);
        final int headersSize = ByteUtils.readVarint(buffer);
        // Skip headers, keep timestamp + value
        if (headersSize < 0 || headersSize > buffer.remaining() || buffer.remaining() - headersSize < StateSerdes.TIMESTAMP_SIZE) {
            throw new SerializationException(
                "Invalid format: headers size " + headersSize + 
                ", timestamp expected size " + StateSerdes.TIMESTAMP_SIZE + 
                ", but buffer size " + buffer.remaining()
            );
        }
        buffer.position(buffer.position() + headersSize);

        final byte[] result = new byte[buffer.remaining()];
        buffer.get(result);
        return result;
    }

    /**
     * Reads the next specified number of bytes from the buffer's current position with validation.
     *
     * @param buffer the ByteBuffer to read from
     * @param length the number of bytes to read
     * @return the byte array containing the read bytes
     * @throws SerializationException if buffer doesn't have enough bytes or length is negative
     */
    public static byte[] readBytes(final ByteBuffer buffer, final int length) {
        if (length < 0) {
            throw new SerializationException(
                "Invalid format: negative length " + length
            );
        }
        if (buffer.remaining() < length) {
            throw new SerializationException(
                "Invalid format: expected " + length +
                    " bytes but only " + buffer.remaining() + " bytes remaining"
            );
        }
        final byte[] bytes = new byte[length];
        buffer.get(bytes);
        return bytes;
    }

    public static Headers readHeaders(final ByteBuffer buffer) {
        final int headersSize = ByteUtils.readVarint(buffer);
        final byte[] rawHeaders = readBytes(buffer, headersSize);
        return HeadersDeserializer.deserialize(rawHeaders);
    }

    /**
     * Extract timestamp from serialized ValueTimestampHeaders.
     */
    public static long timestamp(final byte[] rawValueTimestampHeaders) {
        // If the headers is empty, then do not need to skip the headers
        if (hasEmptyHeaders(rawValueTimestampHeaders)) {
            final byte[] rawTimestamp = new byte[StateSerdes.TIMESTAMP_SIZE];
            System.arraycopy(rawValueTimestampHeaders, 1, rawTimestamp, 0, StateSerdes.TIMESTAMP_SIZE);
            return LONG_DESERIALIZER.deserialize("", rawTimestamp);
        }

        final ByteBuffer buffer = ByteBuffer.wrap(rawValueTimestampHeaders);
        final int headersSize = ByteUtils.readVarint(buffer);
        buffer.position(buffer.position() + headersSize);

        final byte[] rawTimestamp = readBytes(buffer, Long.BYTES);
        return LONG_DESERIALIZER.deserialize("", rawTimestamp);
    }

}
