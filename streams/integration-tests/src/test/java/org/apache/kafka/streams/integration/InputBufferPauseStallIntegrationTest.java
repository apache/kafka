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
package org.apache.kafka.streams.integration;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.integration.utils.EmbeddedKafkaCluster;
import org.apache.kafka.streams.integration.utils.IntegrationTestUtils;
import org.apache.kafka.test.TestUtils;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.stream.Collectors;

import static org.apache.kafka.streams.integration.utils.IntegrationTestUtils.startApplicationAndWaitUntilRunning;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * A task with two input partitions must keep making progress once the thread input buffer
 * ({@code input.buffer.max.bytes}) overflows, with default {@code max.task.idle.ms=0}.
 */
@Tag("integration")
@Timeout(180)
public class InputBufferPauseStallIntegrationTest {
    private static final EmbeddedKafkaCluster CLUSTER = new EmbeddedKafkaCluster(1);
    private static final int RECORDS_PER_TOPIC = 2000;

    @BeforeAll
    public static void startCluster() {
        CLUSTER.start();
    }

    @AfterAll
    public static void closeCluster() {
        CLUSTER.stop();
    }

    // 0 = keep the default input.buffer.max.bytes (control); 65536 = a buffer one poll of the large topic overflows
    @ParameterizedTest
    @ValueSource(longs = {0L, 65536L})
    public void shouldProcessAllRecordsOfMultiInputTaskAfterBufferOverflow(final long inputBufferMaxBytes) throws Exception {
        final String small = "small-" + inputBufferMaxBytes;
        final String large = "large-" + inputBufferMaxBytes;
        final String output = "out-" + inputBufferMaxBytes;
        CLUSTER.createTopic(small, 1, 1);
        CLUSTER.createTopic(large, 1, 1);
        CLUSTER.createTopic(output, 1, 1);

        final String bigValue = "x".repeat(1024);
        final long base = System.currentTimeMillis() - 3_600_000L;
        final Properties producerConfig = TestUtils.producerConfig(
            CLUSTER.bootstrapServers(), StringSerializer.class, StringSerializer.class);
        try (final KafkaProducer<String, String> producer = new KafkaProducer<>(producerConfig)) {
            for (int i = 0; i < RECORDS_PER_TOPIC; i++) {
                producer.send(new ProducerRecord<>(small, 0, base + i, "s" + i, "v"));
                producer.send(new ProducerRecord<>(large, 0, base + 100_000L + i, "l" + i, bigValue));
            }
            producer.flush();
        }

        final StreamsBuilder builder = new StreamsBuilder();
        builder.<String, String>stream(List.of(small, large)).to(output);

        final Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "input-buffer-stall-" + inputBufferMaxBytes);
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, CLUSTER.bootstrapServers());
        props.put(StreamsConfig.STATE_DIR_CONFIG, TestUtils.tempDirectory().getPath());
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.StringSerde.class);
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.StringSerde.class);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(StreamsConfig.mainConsumerPrefix(ConsumerConfig.MAX_POLL_RECORDS_CONFIG), 100);
        if (inputBufferMaxBytes > 0) {
            props.put(StreamsConfig.INPUT_BUFFER_MAX_BYTES_CONFIG, inputBufferMaxBytes);
        }

        try (final KafkaStreams streams = new KafkaStreams(builder.build(), props)) {
            startApplicationAndWaitUntilRunning(streams);
            final List<KeyValue<String, String>> received = IntegrationTestUtils.waitUntilMinKeyValueRecordsReceived(
                TestUtils.consumerConfig(CLUSTER.bootstrapServers(), StringDeserializer.class, StringDeserializer.class),
                output,
                2 * RECORDS_PER_TOPIC,
                60_000L);
            // all small records have earlier timestamps than the large ones, so timestamp order is all s* then all l*
            final List<String> expectedKeys = new ArrayList<>();
            for (int i = 0; i < RECORDS_PER_TOPIC; i++) {
                expectedKeys.add("s" + i);
            }
            for (int i = 0; i < RECORDS_PER_TOPIC; i++) {
                expectedKeys.add("l" + i);
            }
            assertEquals(expectedKeys, received.stream().map(kv -> kv.key).collect(Collectors.toList()));
        }
    }
}
