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
package org.apache.kafka.streams;

import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.internals.AppInfoParser;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.processor.internals.ClientUtils;
import org.apache.kafka.test.MockClientSupplier;
import org.apache.kafka.test.TestUtils;

import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class KafkaStreamsClientFrameworkTest {

    private static final String APPLICATION_ID = "client-framework-test";

    private static class CapturingClientSupplier extends MockClientSupplier {
        private final Map<String, Map<String, Object>> capturedConfigs = new HashMap<>();

        @Override
        public Admin getAdmin(final Map<String, Object> config) {
            capturedConfigs.put("admin", new HashMap<>(config));
            return super.getAdmin(config);
        }

        @Override
        public Producer<byte[], byte[]> getProducer(final Map<String, Object> config) {
            capturedConfigs.put("producer", new HashMap<>(config));
            return super.getProducer(config);
        }

        @Override
        public Consumer<byte[], byte[]> getConsumer(final Map<String, Object> config) {
            capturedConfigs.put("main consumer", new HashMap<>(config));
            return super.getConsumer(config);
        }

        @Override
        public Consumer<byte[], byte[]> getRestoreConsumer(final Map<String, Object> config) {
            capturedConfigs.put("restore consumer", new HashMap<>(config));
            return super.getRestoreConsumer(config);
        }

        @Override
        public Consumer<byte[], byte[]> getGlobalConsumer(final Map<String, Object> config) {
            capturedConfigs.put("global consumer", new HashMap<>(config));
            return super.getGlobalConsumer(config);
        }
    }

    @Test
    public void testSetsClientFrameworkInformationForAllClients() {
        final Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, APPLICATION_ID);
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(StreamsConfig.STATE_DIR_CONFIG, TestUtils.tempDirectory().getPath());
        props.put(StreamsConfig.NUM_STREAM_THREADS_CONFIG, 1);

        final StreamsBuilder builder = new StreamsBuilder();
        builder.stream("input", Consumed.with(Serdes.String(), Serdes.String()))
            .to("output", Produced.with(Serdes.String(), Serdes.String()));
        builder.globalTable("global", Consumed.with(Serdes.String(), Serdes.String()), Materialized.as("global-store"));

        final CapturingClientSupplier clientSupplier = new CapturingClientSupplier();
        try (KafkaStreams ignored = new KafkaStreams(builder.build(), props, clientSupplier)) {
            assertEquals(
                Set.of("admin", "producer", "main consumer", "restore consumer", "global consumer"),
                clientSupplier.capturedConfigs.keySet()
            );

            final String processId = (String) clientSupplier.capturedConfigs.get("admin").get(CommonClientConfigs.CLIENT_FRAMEWORK_ID_CONFIG);
            // The client framework ID is the process ID of the Kafka Streams instance, which is also part of the client IDs
            assertDoesNotThrow(() -> UUID.fromString(processId));
            assertEquals(
                ClientUtils.adminClientId(APPLICATION_ID + "-" + processId),
                clientSupplier.capturedConfigs.get("admin").get(CommonClientConfigs.CLIENT_ID_CONFIG)
            );

            clientSupplier.capturedConfigs.forEach((client, config) -> {
                assertEquals("org.apache.kafka.streams", config.get(CommonClientConfigs.CLIENT_FRAMEWORK_NAME_CONFIG), client);
                assertEquals(AppInfoParser.getVersion(), config.get(CommonClientConfigs.CLIENT_FRAMEWORK_VERSION_CONFIG), client);
                assertEquals(processId, config.get(CommonClientConfigs.CLIENT_FRAMEWORK_ID_CONFIG), client);
                assertTrue(((String) config.get(CommonClientConfigs.CLIENT_ID_CONFIG)).contains(processId), client);
            });
        }
    }
}
