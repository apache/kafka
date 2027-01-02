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
package org.apache.kafka.clients.admin;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.GroupProtocol;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.test.ClusterInstance;
import org.apache.kafka.common.test.api.ClusterConfigProperty;
import org.apache.kafka.common.test.api.ClusterTest;
import org.apache.kafka.common.test.api.ClusterTests;
import org.apache.kafka.common.test.api.Type;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

public class ListOffsetsTopicIdIntegrationTest {
    private static final String TOPIC = "topic";
    private static final TopicPartition TP = new TopicPartition(TOPIC, 0);

    /**
     * The brokers support the ListOffsets version which uses topic IDs only if they enable unstable API versions.
     * Both the admin and the consumers must list the offsets of the recreated topic, whose topic ID changed
     * while they kept the old one in their metadata.
     */
    @ClusterTests({
        @ClusterTest(types = {Type.KRAFT}, brokers = 3, serverProperties = {
            @ClusterConfigProperty(key = "unstable.api.versions.enable", value = "true")
        }),
        @ClusterTest(types = {Type.KRAFT}, brokers = 3, serverProperties = {
            @ClusterConfigProperty(key = "unstable.api.versions.enable", value = "false")
        })
    })
    public void testListOffsetsAfterTopicRecreation(ClusterInstance clusterInstance) throws Exception {
        clusterInstance.createTopic(TOPIC, 1, (short) 3);
        produce(clusterInstance, 5);

        try (Admin admin = clusterInstance.admin();
             Consumer<byte[], byte[]> classicConsumer = consumer(clusterInstance, GroupProtocol.CLASSIC);
             Consumer<byte[], byte[]> asyncConsumer = consumer(clusterInstance, GroupProtocol.CONSUMER)) {
            assertOffsets(admin, List.of(classicConsumer, asyncConsumer), 5);

            clusterInstance.deleteTopic(TOPIC);
            clusterInstance.createTopic(TOPIC, 1, (short) 3);
            produce(clusterInstance, 2);

            assertOffsets(admin, List.of(classicConsumer, asyncConsumer), 2);
        }
    }

    private static Consumer<byte[], byte[]> consumer(ClusterInstance clusterInstance, GroupProtocol groupProtocol) {
        Consumer<byte[], byte[]> consumer = clusterInstance.consumer(Map.of(
            ConsumerConfig.GROUP_PROTOCOL_CONFIG, groupProtocol.name));
        consumer.assign(List.of(TP));
        return consumer;
    }

    private static void produce(ClusterInstance clusterInstance, int numRecords) throws Exception {
        try (Producer<byte[], byte[]> producer = clusterInstance.producer()) {
            for (int i = 0; i < numRecords; i++) {
                producer.send(new ProducerRecord<>(TOPIC, 0, null, new byte[]{(byte) i})).get();
            }
        }
    }

    private static void assertOffsets(Admin admin, List<Consumer<byte[], byte[]>> consumers, long endOffset) throws Exception {
        assertEquals(0L, admin.listOffsets(Map.of(TP, OffsetSpec.earliest())).partitionResult(TP).get().offset());
        assertEquals(endOffset, admin.listOffsets(Map.of(TP, OffsetSpec.latest())).partitionResult(TP).get().offset());
        for (Consumer<byte[], byte[]> consumer : consumers) {
            assertEquals(Map.of(TP, 0L), consumer.beginningOffsets(List.of(TP)));
            assertEquals(Map.of(TP, endOffset), consumer.endOffsets(List.of(TP)));
        }
    }
}
