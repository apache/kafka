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
package org.apache.kafka.tools.consumer;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.MessageFormatter;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.IntegerDeserializer;
import org.apache.kafka.common.serialization.LongDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

public class DefaultMessageFormatterTest {

    @Test
    public void testDefaultMessageFormatter() {
        ConsumerRecord<byte[], byte[]> record = new ConsumerRecord<>("topic", 0, 123, "key".getBytes(), "value".getBytes());
        MessageFormatter formatter = new DefaultMessageFormatter();
        Map<String, String> configs = new HashMap<>();

        formatter.configure(configs);
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        formatter.writeTo(record, new PrintStream(out));
        assertEquals("value\n", out.toString());

        configs.put("print.key", "true");
        formatter.configure(configs);
        out = new ByteArrayOutputStream();
        formatter.writeTo(record, new PrintStream(out));
        assertEquals("key\tvalue\n", out.toString());

        configs.put("print.partition", "true");
        formatter.configure(configs);
        out = new ByteArrayOutputStream();
        formatter.writeTo(record, new PrintStream(out));
        assertEquals("Partition:0\tkey\tvalue\n", out.toString());

        configs.put("print.timestamp", "true");
        formatter.configure(configs);
        out = new ByteArrayOutputStream();
        formatter.writeTo(record, new PrintStream(out));
        assertEquals("NO_TIMESTAMP\tPartition:0\tkey\tvalue\n", out.toString());

        configs.put("print.offset", "true");
        formatter.configure(configs);
        out = new ByteArrayOutputStream();
        formatter.writeTo(record, new PrintStream(out));
        assertEquals("NO_TIMESTAMP\tPartition:0\tOffset:123\tkey\tvalue\n", out.toString());

        configs.put("print.headers", "true");
        formatter.configure(configs);
        out = new ByteArrayOutputStream();
        formatter.writeTo(record, new PrintStream(out));
        assertEquals("NO_TIMESTAMP\tPartition:0\tOffset:123\tNO_HEADERS\tkey\tvalue\n", out.toString());

        configs.put("print.delivery", "true");
        formatter.configure(configs);
        out = new ByteArrayOutputStream();
        formatter.writeTo(record, new PrintStream(out));
        assertEquals("NO_TIMESTAMP\tPartition:0\tOffset:123\tDelivery:NOT_PRESENT\tNO_HEADERS\tkey\tvalue\n", out.toString());

        configs.put("print.epoch", "true");
        formatter.configure(configs);
        out = new ByteArrayOutputStream();
        formatter.writeTo(record, new PrintStream(out));
        assertEquals("NO_TIMESTAMP\tPartition:0\tOffset:123\tDelivery:NOT_PRESENT\tEpoch:NOT_PRESENT\tNO_HEADERS\tkey\tvalue\n", out.toString());

        RecordHeaders headers = new RecordHeaders();
        headers.add("h1", "v1".getBytes());
        headers.add("h2", "v2".getBytes());
        record = new ConsumerRecord<>("topic", 0, 123, 123L, TimestampType.CREATE_TIME, -1, -1, "key".getBytes(), "value".getBytes(),
                headers, Optional.of(58), Optional.of((short) 1));
        out = new ByteArrayOutputStream();
        formatter.writeTo(record, new PrintStream(out));
        assertEquals("CreateTime:123\tPartition:0\tOffset:123\tDelivery:1\tEpoch:58\th1:v1,h2:v2\tkey\tvalue\n", out.toString());

        configs.put("print.value", "false");
        formatter.configure(configs);
        out = new ByteArrayOutputStream();
        formatter.writeTo(record, new PrintStream(out));
        assertEquals("CreateTime:123\tPartition:0\tOffset:123\tDelivery:1\tEpoch:58\th1:v1,h2:v2\tkey\n", out.toString());

        configs.put("key.separator", "<sep>");
        formatter.configure(configs);
        out = new ByteArrayOutputStream();
        formatter.writeTo(record, new PrintStream(out));
        assertEquals("CreateTime:123<sep>Partition:0<sep>Offset:123<sep>Delivery:1<sep>Epoch:58<sep>h1:v1,h2:v2<sep>key\n", out.toString());

        configs.put("print.delivery", "false");
        formatter.configure(configs);
        out = new ByteArrayOutputStream();
        formatter.writeTo(record, new PrintStream(out));
        assertEquals("CreateTime:123<sep>Partition:0<sep>Offset:123<sep>Epoch:58<sep>h1:v1,h2:v2<sep>key\n", out.toString());

        configs.put("print.epoch", "false");
        formatter.configure(configs);
        out = new ByteArrayOutputStream();
        formatter.writeTo(record, new PrintStream(out));
        assertEquals("CreateTime:123<sep>Partition:0<sep>Offset:123<sep>h1:v1,h2:v2<sep>key\n", out.toString());

        configs.put("line.separator", "<end>");
        formatter.configure(configs);
        out = new ByteArrayOutputStream();
        formatter.writeTo(record, new PrintStream(out));
        assertEquals("CreateTime:123<sep>Partition:0<sep>Offset:123<sep>h1:v1,h2:v2<sep>key<end>", out.toString());

        configs.put("headers.separator", "|");
        formatter.configure(configs);
        out = new ByteArrayOutputStream();
        formatter.writeTo(record, new PrintStream(out));
        assertEquals("CreateTime:123<sep>Partition:0<sep>Offset:123<sep>h1:v1|h2:v2<sep>key<end>", out.toString());

        record = new ConsumerRecord<>("topic", 0, 123, 123L, TimestampType.CREATE_TIME, -1, -1, "key".getBytes(), "value".getBytes(),
                headers, Optional.empty());

        configs.put("key.deserializer", UpperCaseDeserializer.class.getName());
        formatter.configure(configs);
        out = new ByteArrayOutputStream();
        formatter.writeTo(record, new PrintStream(out));
        assertEquals("CreateTime:123<sep>Partition:0<sep>Offset:123<sep>h1:v1|h2:v2<sep>KEY<end>", out.toString());

        configs.put("headers.deserializer", UpperCaseDeserializer.class.getName());
        formatter.configure(configs);
        out = new ByteArrayOutputStream();
        formatter.writeTo(record, new PrintStream(out));
        assertEquals("CreateTime:123<sep>Partition:0<sep>Offset:123<sep>h1:V1|h2:V2<sep>KEY<end>", out.toString());

        record = new ConsumerRecord<>("topic", 0, 123, 123L, TimestampType.CREATE_TIME, -1, -1, "key".getBytes(), null,
                headers, Optional.empty());

        configs.put("print.value", "true");
        configs.put("null.literal", "<null>");
        formatter.configure(configs);
        out = new ByteArrayOutputStream();
        formatter.writeTo(record, new PrintStream(out));
        assertEquals("CreateTime:123<sep>Partition:0<sep>Offset:123<sep>h1:V1|h2:V2<sep>KEY<sep><null><end>", out.toString());
        formatter.close();
    }

    @ParameterizedTest
    @MethodSource("nullFieldsWithDeserializers")
    public void testNullFieldsWithDeserializers(Class<? extends Deserializer<?>> deserializer, String nullLiteral) {
        Map<String, String> configs = new HashMap<>(deserializerConfig(deserializer));
        if (!nullLiteral.equals("null")) {
            configs.put("null.literal", nullLiteral);
        }
        ConsumerRecord<byte[], byte[]> record = new ConsumerRecord<>("topic", 0, 0, 123L, TimestampType.CREATE_TIME,
            -1, -1, null, null, new RecordHeaders().add("header", null), Optional.empty());

        assertEquals("header:" + nullLiteral + "\t" + nullLiteral + "\t" + nullLiteral + "\n", formatRecord(record, configs));
    }

    private static Stream<Arguments> nullFieldsWithDeserializers() {
        return Stream.of(IntegerDeserializer.class, LongDeserializer.class)
            .flatMap(deserializer -> Stream.of("null", "<null>", "").map(nullLiteral -> Arguments.of(deserializer, nullLiteral)));
    }

    @ParameterizedTest
    @MethodSource("nonNullFieldsWithDeserializers")
    public void testNonNullFieldsWithDeserializers(Class<? extends Deserializer<?>> deserializer, byte[] data, String expected) {
        ConsumerRecord<byte[], byte[]> record = new ConsumerRecord<>("topic", 0, 0, 123L, TimestampType.CREATE_TIME,
            -1, -1, data, data, new RecordHeaders().add("header", data), Optional.empty());

        assertEquals("header:" + expected + "\t" + expected + "\t" + expected + "\n", formatRecord(record, deserializerConfig(deserializer)));
    }

    private static Stream<Arguments> nonNullFieldsWithDeserializers() {
        return Stream.of(
            Arguments.of(IntegerDeserializer.class, ByteBuffer.allocate(Integer.BYTES).putInt(42).array(), "42"),
            Arguments.of(LongDeserializer.class, ByteBuffer.allocate(Long.BYTES).putLong(7).array(), "7")
        );
    }

    @ParameterizedTest
    @MethodSource("nonNullLiteralsWithDeserializers")
    public void testNonNullLiteralWithDeserializer(Class<? extends Deserializer<?>> deserializer, String expected) {
        byte[] data = "null".getBytes(StandardCharsets.UTF_8);
        ConsumerRecord<byte[], byte[]> record = new ConsumerRecord<>("topic", 0, 0, 123L, TimestampType.CREATE_TIME,
            -1, -1, data, data, new RecordHeaders().add("header", data), Optional.empty());
        Map<String, String> configs = new HashMap<>(deserializerConfig(deserializer));
        configs.put("null.literal", "<null>");

        assertEquals("header:" + expected + "\t" + expected + "\t" + expected + "\n", formatRecord(record, configs));
    }

    private static Stream<Arguments> nonNullLiteralsWithDeserializers() {
        return Stream.of(Arguments.of(StringDeserializer.class, "null"), Arguments.of(IntegerDeserializer.class, "1853189228"));
    }

    @ParameterizedTest
    @ValueSource(classes = {IntegerDeserializer.class, LongDeserializer.class})
    public void testInvalidNonNullDataIsNotReplacedWithNullLiteral(Class<? extends Deserializer<?>> deserializer) {
        ConsumerRecord<byte[], byte[]> record = new ConsumerRecord<>("topic", 0, 0, null, new byte[]{1});

        assertThrows(SerializationException.class, () -> formatRecord(record, Map.of("value.deserializer", deserializer.getName())));
    }

    private Map<String, String> deserializerConfig(Class<? extends Deserializer<?>> deserializer) {
        return Map.of(
            "print.key", "true",
            "print.headers", "true",
            "key.deserializer", deserializer.getName(),
            "value.deserializer", deserializer.getName(),
            "headers.deserializer", deserializer.getName()
        );
    }

    private String formatRecord(ConsumerRecord<byte[], byte[]> record, Map<String, String> configs) {
        try (MessageFormatter formatter = new DefaultMessageFormatter()) {
            formatter.configure(configs);
            ByteArrayOutputStream output = new ByteArrayOutputStream();
            try (PrintStream stream = new PrintStream(output, true, StandardCharsets.UTF_8)) {
                formatter.writeTo(record, stream);
            }
            return output.toString(StandardCharsets.UTF_8);
        }
    }

    static class UpperCaseDeserializer implements Deserializer<String> {

        @Override
        public String deserialize(String topic, byte[] data) {
            return new String(data, StandardCharsets.UTF_8).toUpperCase(Locale.ROOT);
        }
    }
}
