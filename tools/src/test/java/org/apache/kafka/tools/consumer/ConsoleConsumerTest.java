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

import org.apache.kafka.clients.admin.AlterConfigOp;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.MockAdminClient;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.GroupProtocol;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.internals.AutoOffsetResetStrategy;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.MessageFormatter;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.internals.Topic;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.test.ClusterInstance;
import org.apache.kafka.common.test.api.ClusterConfigProperty;
import org.apache.kafka.common.test.api.ClusterTest;
import org.apache.kafka.common.test.api.ClusterTestDefaults;
import org.apache.kafka.common.test.api.Type;
import org.apache.kafka.common.utils.Time;
import org.apache.kafka.coordinator.group.generated.ConsumerGroupMemberMetadataKey;
import org.apache.kafka.coordinator.group.generated.ConsumerGroupMemberMetadataKeyJsonConverter;
import org.apache.kafka.coordinator.group.generated.ConsumerGroupMemberMetadataValue;
import org.apache.kafka.coordinator.group.generated.ConsumerGroupMemberMetadataValueJsonConverter;
import org.apache.kafka.coordinator.group.generated.CoordinatorRecordType;
import org.apache.kafka.coordinator.group.generated.GroupMetadataKey;
import org.apache.kafka.coordinator.group.generated.GroupMetadataKeyJsonConverter;
import org.apache.kafka.coordinator.group.generated.GroupMetadataValue;
import org.apache.kafka.coordinator.group.generated.GroupMetadataValueJsonConverter;
import org.apache.kafka.coordinator.group.generated.OffsetCommitKey;
import org.apache.kafka.coordinator.group.generated.OffsetCommitKeyJsonConverter;
import org.apache.kafka.coordinator.group.generated.OffsetCommitValue;
import org.apache.kafka.coordinator.group.generated.OffsetCommitValueJsonConverter;
import org.apache.kafka.coordinator.transaction.TransactionState;
import org.apache.kafka.coordinator.transaction.generated.TransactionLogKey;
import org.apache.kafka.coordinator.transaction.generated.TransactionLogKeyJsonConverter;
import org.apache.kafka.server.util.MockTime;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ExecutionException;
import java.util.regex.Pattern;

import static org.apache.kafka.clients.CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.AUTO_OFFSET_RESET_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.EXCLUDE_INTERNAL_TOPICS_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.GROUP_ID_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.GROUP_PROTOCOL_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.ISOLATION_LEVEL_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG;
import static org.apache.kafka.clients.producer.ProducerConfig.ACKS_CONFIG;
import static org.apache.kafka.clients.producer.ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG;
import static org.apache.kafka.clients.producer.ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG;
import static org.apache.kafka.clients.producer.ProducerConfig.TRANSACTIONAL_ID_CONFIG;
import static org.apache.kafka.clients.producer.ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG;
import static org.apache.kafka.coordinator.group.GroupCoordinatorConfig.OFFSETS_TOPIC_PARTITIONS_CONFIG;
import static org.apache.kafka.coordinator.group.GroupCoordinatorConfig.OFFSETS_TOPIC_REPLICATION_FACTOR_CONFIG;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ClusterTestDefaults(types = {Type.KRAFT})
public class ConsoleConsumerTest {

    private final String topic = "test-topic";
    private final String groupId = "test-group";
    private final String transactionId = "transactional-id";
    private final ObjectMapper objectMapper = new ObjectMapper();

    @BeforeEach
    public void setup() {
        ConsoleConsumer.messageCount = 0;
    }

    @Test
    public void warnsWhenReplicationFactorExceedsBrokerCount() throws Exception {
        try (MockAdminClient admin = singleBrokerMockAdminClient()) {
            setOffsetsTopicReplicationFactor(admin, admin.brokers().get(0).id(), (short) 3);

            String stderr = captureStderr(() ->
                ConsoleConsumer.warnIfOffsetsTopicReplicationFactorUnsatisfiable(admin));

            assertTrue(stderr.contains("offsets.topic.replication.factor=3"),
                "Expected a warning naming the misconfigured value, got: " + stderr);
            assertTrue(stderr.contains("1 broker"),
                "Expected the warning to state the actual broker count, got: " + stderr);
        }
    }

    @Test
    public void staysSilentWhenReplicationFactorFitsBrokerCount() throws Exception {
        try (MockAdminClient admin = singleBrokerMockAdminClient()) {
            setOffsetsTopicReplicationFactor(admin, admin.brokers().get(0).id(), (short) 1);

            String stderr = captureStderr(() ->
                ConsoleConsumer.warnIfOffsetsTopicReplicationFactorUnsatisfiable(admin));

            assertEquals("", stderr, "A correctly-sized cluster must not print any warning");
        }
    }

    @Test
    public void staysSilentOnMultiBrokerClusterWithDefaultReplicationFactor() throws Exception {
        List<Node> nodes = List.of(
            new Node(0, "localhost", 9092),
            new Node(1, "localhost", 9093),
            new Node(2, "localhost", 9094));
        try (MockAdminClient admin = new MockAdminClient(nodes, nodes.get(0))) {
            setOffsetsTopicReplicationFactor(admin, 0, (short) 3);

            String stderr = captureStderr(() ->
                ConsoleConsumer.warnIfOffsetsTopicReplicationFactorUnsatisfiable(admin));

            assertEquals("", stderr, "A healthy 3-broker cluster with RF=3 must not print any warning");
        }
    }

    @Test
    public void staysSilentDuringRollingRestartWhenOffsetsTopicAlreadyExists() throws Exception {
        try (MockAdminClient admin = singleBrokerMockAdminClient()) {
            Node onlyVisibleNode = admin.brokers().get(0);
            admin.addTopic(true, Topic.GROUP_METADATA_TOPIC_NAME,
                List.of(new TopicPartitionInfo(0, onlyVisibleNode, List.of(onlyVisibleNode), List.of(onlyVisibleNode))),
                Map.of());
            setOffsetsTopicReplicationFactor(admin, onlyVisibleNode.id(), (short) 3);

            String stderr = captureStderr(() ->
                ConsoleConsumer.warnIfOffsetsTopicReplicationFactorUnsatisfiable(admin));

            assertEquals("", stderr,
                "An already-created offsets topic must not trigger a warning, even if the "
                    + "currently visible broker count is below the configured replication factor");
        }
    }

    @Test
    public void staysSilentWhenReplicationFactorConfigIsUnavailable() throws Exception {
        try (MockAdminClient admin = singleBrokerMockAdminClient()) {
            String stderr = captureStderr(() ->
                ConsoleConsumer.warnIfOffsetsTopicReplicationFactorUnsatisfiable(admin));

            assertEquals("", stderr, "A missing config reading must not be treated as a hard failure");
        }
    }

    @Test
    public void propagatesTimeoutFromDescribeClusterToCaller() {
        try (MockAdminClient admin = singleBrokerMockAdminClient()) {
            admin.timeoutNextRequest(1);

            ExecutionException e = assertThrows(ExecutionException.class, () ->
                ConsoleConsumer.warnIfOffsetsTopicReplicationFactorUnsatisfiable(admin));
            assertTrue(e.getCause() instanceof TimeoutException,
                "Expected the cause to be a Kafka TimeoutException, got: " + e.getCause());
        }
    }

    @Test
    public void adminOverloadRejectsNullAdmin() {
        assertThrows(NullPointerException.class, () ->
            ConsoleConsumer.warnIfOffsetsTopicReplicationFactorUnsatisfiable((org.apache.kafka.clients.admin.Admin) null));
    }

    @Test
    public void propertiesOverloadRejectsNullProps() {
        assertThrows(NullPointerException.class, () ->
            ConsoleConsumer.warnIfOffsetsTopicReplicationFactorUnsatisfiable((Properties) null));
    }

    @Test
    public void propertiesOverloadNeverThrowsWhenClusterIsUnreachable() {
        Properties props = new Properties();
        props.put(BOOTSTRAP_SERVERS_CONFIG, "localhost:0");
        props.put(ConsumerConfig.REQUEST_TIMEOUT_MS_CONFIG, "1000");

        assertDoesNotThrow(() ->
            ConsoleConsumer.warnIfOffsetsTopicReplicationFactorUnsatisfiable(props));
    }

    private MockAdminClient singleBrokerMockAdminClient() {
        Node node = new Node(0, "localhost", 9092);
        return new MockAdminClient(List.of(node), node);
    }

    private void setOffsetsTopicReplicationFactor(MockAdminClient admin, int brokerId, short replicationFactor)
            throws Exception {
        ConfigResource brokerResource = new ConfigResource(ConfigResource.Type.BROKER, String.valueOf(brokerId));
        AlterConfigOp op = new AlterConfigOp(
            new ConfigEntry(OFFSETS_TOPIC_REPLICATION_FACTOR_CONFIG, String.valueOf(replicationFactor)),
            AlterConfigOp.OpType.SET);
        admin.incrementalAlterConfigs(Map.of(brokerResource, Collections.singleton(op))).all().get();
    }

    private interface ThrowingRunnable {
        void run() throws Exception;
    }

    private String captureStderr(ThrowingRunnable runnable) throws Exception {
        PrintStream originalErr = System.err;
        ByteArrayOutputStream captured = new ByteArrayOutputStream();
        System.setErr(new PrintStream(captured, true, StandardCharsets.UTF_8));
        try {
            runnable.run();
        } finally {
            System.setErr(originalErr);
        }
        return captured.toString(StandardCharsets.UTF_8);
    }

    // timeoutMs is 1000:
    // 501:  poll returns early
    // 1000: poll blocks for the full timeout
    @ParameterizedTest
    @ValueSource(ints = {501, 1000})
    public void shouldThrowTimeoutExceptionWhenTimeoutIsReached(int pollDurationMs) throws IOException {
        final Time time = new MockTime();
        final int timeoutMs = 1000;

        @SuppressWarnings("unchecked")
        Consumer<byte[], byte[]> mockConsumer = mock(Consumer.class);

        when(mockConsumer.poll(any(Duration.class))).thenAnswer(invocation -> {
            Duration pollTimeout = invocation.getArgument(0);
            // a poll never blocks longer than its timeout
            time.sleep(Math.min(pollDurationMs, pollTimeout.toMillis()));
            return ConsumerRecords.EMPTY;
        });

        String[] args = new String[]{
            "--bootstrap-server", "localhost:9092",
            "--topic", "test",
            "--timeout-ms", String.valueOf(timeoutMs)
        };

        ConsoleConsumer.ConsumerWrapper consumer = new ConsoleConsumer.ConsumerWrapper(
            new ConsoleConsumerOptions(args),
            mockConsumer,
            time
        );

        long startMs = time.milliseconds();
        assertThrows(TimeoutException.class, consumer::receive);
        assertEquals(timeoutMs, time.milliseconds() - startMs);
    }

    @Test
    public void shouldResetUnConsumedOffsetsBeforeExit() throws IOException {
        String topic = "test";
        int maxMessages = 123;
        int totalMessages = 700;
        long startOffset = 0L;

        MockConsumer<byte[], byte[]> mockConsumer = new MockConsumer<>(AutoOffsetResetStrategy.EARLIEST.name());
        TopicPartition tp1 = new TopicPartition(topic, 0);
        TopicPartition tp2 = new TopicPartition(topic, 1);

        String[] args = new String[]{
            "--bootstrap-server", "localhost:9092",
            "--topic", topic,
            "--timeout-ms", "1000"
        };

        ConsoleConsumer.ConsumerWrapper consumer = new ConsoleConsumer.ConsumerWrapper(
            new ConsoleConsumerOptions(args),
            mockConsumer
        );

        mockConsumer.rebalance(List.of(tp1, tp2));
        Map<TopicPartition, Long> offsets = new HashMap<>();
        offsets.put(tp1, startOffset);
        offsets.put(tp2, startOffset);
        mockConsumer.updateBeginningOffsets(offsets);

        for (int i = 0; i < totalMessages; i++) {
            // add all records, each partition should have half of `totalMessages`
            mockConsumer.addRecord(new ConsumerRecord<>(topic, i % 2, i / 2, "key".getBytes(), "value".getBytes()));
        }

        MessageFormatter formatter = mock(MessageFormatter.class);

        ConsoleConsumer.process(maxMessages, formatter, consumer, System.out, false);
        assertEquals(totalMessages, mockConsumer.position(tp1) + mockConsumer.position(tp2));

        consumer.resetUnconsumedOffsets();
        assertEquals(maxMessages, mockConsumer.position(tp1) + mockConsumer.position(tp2));

        verify(formatter, times(maxMessages)).writeTo(any(), any());
        consumer.cleanup();
    }

    @Test
    public void shouldLimitReadsToMaxMessageLimit() {
        ConsoleConsumer.ConsumerWrapper consumer = mock(ConsoleConsumer.ConsumerWrapper.class);
        MessageFormatter formatter = mock(MessageFormatter.class);
        ConsumerRecord<byte[], byte[]> record = new ConsumerRecord<>("foo", 1, 1, new byte[0], new byte[0]);

        int messageLimit = 10;
        when(consumer.receive()).thenReturn(record);

        ConsoleConsumer.process(messageLimit, formatter, consumer, System.out, true);

        verify(consumer, times(messageLimit)).receive();
        verify(formatter, times(messageLimit)).writeTo(any(), any());

        consumer.cleanup();
    }

    @Test
    public void shouldStopWhenOutputCheckErrorFails() {
        ConsoleConsumer.ConsumerWrapper consumer = mock(ConsoleConsumer.ConsumerWrapper.class);
        MessageFormatter formatter = mock(MessageFormatter.class);
        PrintStream printStream = mock(PrintStream.class);

        ConsumerRecord<byte[], byte[]> record = new ConsumerRecord<>("foo", 1, 1, new byte[0], new byte[0]);

        when(consumer.receive()).thenReturn(record);
        //Simulate an error on System.out after the first record has been printed
        when(printStream.checkError()).thenReturn(true);

        ConsoleConsumer.process(-1, formatter, consumer, printStream, true);

        verify(formatter).writeTo(any(), eq(printStream));
        verify(consumer).receive();
        verify(printStream).checkError();

        consumer.cleanup();
    }

    @Test
    @SuppressWarnings("unchecked")
    public void shouldSeekWhenOffsetIsSet() throws IOException {
        Consumer<byte[], byte[]> mockConsumer = mock(Consumer.class);
        TopicPartition tp0 = new TopicPartition("test", 0);

        String[] args = new String[]{
            "--bootstrap-server", "localhost:9092",
            "--topic", tp0.topic(),
            "--partition", String.valueOf(tp0.partition())
            //"--timeout-ms", "1000"
        };

        ConsoleConsumer.ConsumerWrapper consumer = new ConsoleConsumer.ConsumerWrapper(
            new ConsoleConsumerOptions(args),
            mockConsumer
        );

        verify(mockConsumer).assign(eq(List.of(tp0)));
        verify(mockConsumer).seekToEnd(eq(List.of(tp0)));
        consumer.cleanup();
        reset(mockConsumer);

        args = new String[]{
            "--bootstrap-server", "localhost:9092",
            "--topic", tp0.topic(),
            "--partition", String.valueOf(tp0.partition()),
            "--offset", "123",
            "--timeout-ms", "1000"
        };

        consumer = new ConsoleConsumer.ConsumerWrapper(new ConsoleConsumerOptions(args), mockConsumer);

        verify(mockConsumer).assign(eq(List.of(tp0)));
        verify(mockConsumer).seek(eq(tp0), eq(123L));
        consumer.cleanup();
        reset(mockConsumer);

        args = new String[]{
            "--bootstrap-server", "localhost:9092",
            "--topic", tp0.topic(),
            "--partition", String.valueOf(tp0.partition()),
            "--offset", "earliest",
            "--timeout-ms", "1000"
        };

        consumer = new ConsoleConsumer.ConsumerWrapper(new ConsoleConsumerOptions(args), mockConsumer);

        verify(mockConsumer).assign(eq(List.of(tp0)));
        verify(mockConsumer).seekToBeginning(eq(List.of(tp0)));
        consumer.cleanup();
        reset(mockConsumer);
    }

    @Test
    @SuppressWarnings("unchecked")
    public void shouldWorkWithoutTopicOption() throws IOException {
        Consumer<byte[], byte[]> mockConsumer = mock(Consumer.class);

        String[] args = new String[]{
            "--bootstrap-server", "localhost:9092",
            "--include", "includeTest*",
            "--from-beginning"
        };

        ConsoleConsumer.ConsumerWrapper consumer = new ConsoleConsumer.ConsumerWrapper(
            new ConsoleConsumerOptions(args),
            mockConsumer
        );

        verify(mockConsumer).subscribe(any(Pattern.class));
        consumer.cleanup();
    }

    @ClusterTest(brokers = 3)
    public void testTransactionLogMessageFormatter(ClusterInstance cluster) throws Exception {
        cluster.createTopic(topic, 1, (short) 1);
        produceMessagesWithTxn(cluster);

        String[] transactionLogMessageFormatter = createConsoleConsumerArgs(cluster,
                Topic.TRANSACTION_STATE_TOPIC_NAME, 
                "org.apache.kafka.tools.consumer.TransactionLogMessageFormatter");

        ConsoleConsumerOptions options = new ConsoleConsumerOptions(transactionLogMessageFormatter);
        ConsoleConsumer.ConsumerWrapper consumerWrapper = new ConsoleConsumer.ConsumerWrapper(options, createTxnConsumer(cluster));
        
        try (ByteArrayOutputStream out = new ByteArrayOutputStream();
             PrintStream output = new PrintStream(out)) {
            ConsoleConsumer.process(1, options.formatter(), consumerWrapper, output, true);
            
            JsonNode jsonNode = objectMapper.reader().readTree(out.toByteArray());
            JsonNode keyNode = jsonNode.get("key");

            TransactionLogKey logKey =
                    TransactionLogKeyJsonConverter.read(keyNode.get("data"), TransactionLogKey.HIGHEST_SUPPORTED_VERSION);
            assertNotNull(logKey);
            assertEquals(transactionId, logKey.transactionalId());

            JsonNode valueData = jsonNode.get("value").get("data");
            assertNotNull(valueData);
            assertEquals(0, valueData.get("producerId").asInt());
            assertEquals(TransactionState.EMPTY.stateName(), valueData.get("transactionStatus").asText());
        } finally {
            consumerWrapper.cleanup();
        }
    }

    @ClusterTest(brokers = 3)
    public void testOffsetsMessageFormatter(ClusterInstance cluster) throws Exception {
        cluster.createTopic(topic, 1, (short) 1);
        produceMessages(cluster);

        String[] offsetsMessageFormatter = createConsoleConsumerArgs(cluster, 
                Topic.GROUP_METADATA_TOPIC_NAME, 
                "org.apache.kafka.tools.consumer.OffsetsMessageFormatter");

        ConsoleConsumerOptions options = new ConsoleConsumerOptions(offsetsMessageFormatter);
        ConsoleConsumer.ConsumerWrapper consumerWrapper = new ConsoleConsumer.ConsumerWrapper(options, createOffsetConsumer(cluster));

        try (ByteArrayOutputStream out = new ByteArrayOutputStream(); 
             PrintStream output = new PrintStream(out)) {
            ConsoleConsumer.process(1, options.formatter(), consumerWrapper, output, true);

            JsonNode jsonNode = objectMapper.reader().readTree(out.toByteArray());
            JsonNode keyNode = jsonNode.get("key");

            OffsetCommitKey offsetCommitKey =
                    OffsetCommitKeyJsonConverter.read(keyNode.get("data"), OffsetCommitKey.HIGHEST_SUPPORTED_VERSION);
            assertNotNull(offsetCommitKey);
            assertEquals(Topic.GROUP_METADATA_TOPIC_NAME, offsetCommitKey.topic());
            assertEquals(groupId, offsetCommitKey.group());

            JsonNode valueNode = jsonNode.get("value");
            OffsetCommitValue offsetCommitValue =
                    OffsetCommitValueJsonConverter.read(valueNode.get("data"), OffsetCommitValue.HIGHEST_SUPPORTED_VERSION);
            assertNotNull(offsetCommitValue);
            assertEquals(0, offsetCommitValue.offset());
            assertEquals(-1, offsetCommitValue.leaderEpoch());
            assertNotNull(offsetCommitValue.metadata());
            assertEquals(-1, offsetCommitValue.expireTimestamp());
        } finally {
            consumerWrapper.cleanup();
        }
    }

    @ClusterTest(serverProperties = {
        @ClusterConfigProperty(key = OFFSETS_TOPIC_PARTITIONS_CONFIG, value = "1"),
        @ClusterConfigProperty(key = OFFSETS_TOPIC_REPLICATION_FACTOR_CONFIG, value = "1")
    })
    public void testGroupMetadataMessageFormatterWithClassicGroupProtocol(ClusterInstance cluster) throws Exception {
        cluster.createTopic(topic, 1, (short) 1);
        produceMessages(cluster);

        String[] groupMetadataMessageFormatter = createConsoleConsumerArgs(cluster, 
                Topic.GROUP_METADATA_TOPIC_NAME, 
                "org.apache.kafka.tools.consumer.GroupMetadataMessageFormatter");

        ConsoleConsumerOptions options = new ConsoleConsumerOptions(groupMetadataMessageFormatter);
        ConsoleConsumer.ConsumerWrapper consumerWrapper = 
                new ConsoleConsumer.ConsumerWrapper(options, createGroupMetadataConsumer(cluster, GroupProtocol.CLASSIC));

        try (ByteArrayOutputStream out = new ByteArrayOutputStream();
             PrintStream output = new PrintStream(out)) {
            ConsoleConsumer.process(1, options.formatter(), consumerWrapper, output, true);

            JsonNode jsonNode = objectMapper.reader().readTree(out.toByteArray());

            // The group coordinator writes an empty group metadata record when the group is created for the first time
            JsonNode keyNode = jsonNode.get("key");
            GroupMetadataKey groupMetadataKey =
                GroupMetadataKeyJsonConverter.read(keyNode.get("data"), GroupMetadataKey.HIGHEST_SUPPORTED_VERSION);
            assertNotNull(groupMetadataKey);
            assertEquals(groupId, groupMetadataKey.group());

            JsonNode valueNode = jsonNode.get("value");
            GroupMetadataValue groupMetadataValue =
                GroupMetadataValueJsonConverter.read(valueNode.get("data"), GroupMetadataValue.HIGHEST_SUPPORTED_VERSION);
            assertNotNull(groupMetadataValue);
            assertEquals("", groupMetadataValue.protocolType());
            assertEquals(0, groupMetadataValue.generation());
            assertNull(groupMetadataValue.protocol());
            assertNull(groupMetadataValue.leader());
            assertEquals(0, groupMetadataValue.members().size());
        } finally {
            consumerWrapper.cleanup();
        }
    }

    @ClusterTest(serverProperties = {
        @ClusterConfigProperty(key = OFFSETS_TOPIC_PARTITIONS_CONFIG, value = "1"),
        @ClusterConfigProperty(key = OFFSETS_TOPIC_REPLICATION_FACTOR_CONFIG, value = "1")
    })
    public void testGroupMetadataMessageFormatterWithConsumerGroupProtocol(ClusterInstance cluster) throws Exception {
        cluster.createTopic(topic, 1, (short) 1);
        produceMessages(cluster);

        String[] groupMetadataMessageFormatter = createConsoleConsumerArgs(cluster,
            Topic.GROUP_METADATA_TOPIC_NAME,
            "org.apache.kafka.tools.consumer.GroupMetadataMessageFormatter");

        ConsoleConsumerOptions options = new ConsoleConsumerOptions(groupMetadataMessageFormatter);
        ConsoleConsumer.ConsumerWrapper consumerWrapper =
            new ConsoleConsumer.ConsumerWrapper(options, createGroupMetadataConsumer(cluster, GroupProtocol.CONSUMER));

        try (ByteArrayOutputStream out = new ByteArrayOutputStream();
             PrintStream output = new PrintStream(out)) {
            ConsoleConsumer.process(1, options.formatter(), consumerWrapper, output, true);

            JsonNode jsonNode = objectMapper.reader().readTree(out.toByteArray());
            // GroupMetadataMessageFormatter only formats GROUP_METADATA records, but the CONSUMER protocol writes
            // CONSUMER_GROUP_* records (e.g. CONSUMER_GROUP_METADATA) instead, so the output is empty.
            assertTrue(jsonNode.isEmpty());
        } finally {
            consumerWrapper.cleanup();
        }
    }

    @ClusterTest(serverProperties = {
        @ClusterConfigProperty(key = OFFSETS_TOPIC_PARTITIONS_CONFIG, value = "1"),
        @ClusterConfigProperty(key = OFFSETS_TOPIC_REPLICATION_FACTOR_CONFIG, value = "1")
    })
    public void testConsumerGroupMessageFormatter(ClusterInstance cluster) throws Exception {
        cluster.createTopic(topic, 1, (short) 1);
        produceMessages(cluster);

        String[] consumerGroupMessageFormatter = createConsoleConsumerArgs(cluster,
            Topic.GROUP_METADATA_TOPIC_NAME,
            "org.apache.kafka.tools.consumer.ConsumerGroupMessageFormatter");

        ConsoleConsumerOptions options = new ConsoleConsumerOptions(consumerGroupMessageFormatter);
        ConsoleConsumer.ConsumerWrapper consumerWrapper =
            new ConsoleConsumer.ConsumerWrapper(options, createGroupMetadataConsumer(cluster, GroupProtocol.CONSUMER));

        try (ByteArrayOutputStream out = new ByteArrayOutputStream();
             PrintStream output = new PrintStream(out)) {
            ConsoleConsumer.process(1, options.formatter(), consumerWrapper, output, true);

            JsonNode jsonNode = objectMapper.reader().readTree(out.toByteArray());

            // The group coordinator writes a member metadata record first when the consumer joins the group
            JsonNode keyNode = jsonNode.get("key");
            assertEquals(CoordinatorRecordType.CONSUMER_GROUP_MEMBER_METADATA.id(), keyNode.get("type").shortValue());
            ConsumerGroupMemberMetadataKey memberMetadataKey = ConsumerGroupMemberMetadataKeyJsonConverter.read(
                keyNode.get("data"), ConsumerGroupMemberMetadataKey.HIGHEST_SUPPORTED_VERSION);
            assertEquals(groupId, memberMetadataKey.groupId());
            assertFalse(memberMetadataKey.memberId().isEmpty());

            JsonNode valueNode = jsonNode.get("value");
            ConsumerGroupMemberMetadataValue memberMetadataValue = ConsumerGroupMemberMetadataValueJsonConverter.read(
                valueNode.get("data"), ConsumerGroupMemberMetadataValue.HIGHEST_SUPPORTED_VERSION);
            assertEquals(List.of(Topic.GROUP_METADATA_TOPIC_NAME), memberMetadataValue.subscribedTopicNames());
            assertNull(memberMetadataValue.classicMemberMetadata());
        } finally {
            consumerWrapper.cleanup();
        }
    }

    private void produceMessagesWithTxn(ClusterInstance cluster) {
        try (Producer<byte[], byte[]> producer = createTxnProducer(cluster)) {
            producer.initTransactions();
            producer.beginTransaction();
            producer.send(new ProducerRecord<>(topic, new byte[1_000 * 100]));
            producer.commitTransaction();
        }
    }

    private void produceMessages(ClusterInstance cluster) {
        try (Producer<byte[], byte[]> producer = new KafkaProducer<>(producerProps(cluster))) {
            producer.send(new ProducerRecord<>(topic, new byte[1_000 * 100]));
        }
    }
    
    private String[] createConsoleConsumerArgs(ClusterInstance cluster, String topic, String formatter) {
        return new String[]{
            "--bootstrap-server", cluster.bootstrapServers(),
            "--topic", topic,
            "--formatter", formatter
        };
    }

    private Producer<byte[], byte[]> createTxnProducer(ClusterInstance cluster) {
        Properties props = producerProps(cluster);
        props.put(ENABLE_IDEMPOTENCE_CONFIG, "true");
        props.put(ACKS_CONFIG, "all");
        props.put(TRANSACTIONAL_ID_CONFIG, transactionId);
        return new KafkaProducer<>(props);
    }

    private Consumer<byte[], byte[]> createTxnConsumer(ClusterInstance cluster) {
        Properties props = consumerProps(cluster);
        props.put(ISOLATION_LEVEL_CONFIG, "read_committed");
        props.put(AUTO_OFFSET_RESET_CONFIG, "earliest");
        return new KafkaConsumer<>(props);
    }

    private Consumer<byte[], byte[]> createOffsetConsumer(ClusterInstance cluster) {
        Properties props = consumerProps(cluster);
        props.put(EXCLUDE_INTERNAL_TOPICS_CONFIG, "false");
        return new KafkaConsumer<>(props);
    }

    private Consumer<byte[], byte[]> createGroupMetadataConsumer(ClusterInstance cluster, GroupProtocol groupProtocol) {
        Properties props = consumerProps(cluster);
        props.put(AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(GROUP_PROTOCOL_CONFIG, groupProtocol.name());
        return new KafkaConsumer<>(props);
    }
    
    private Properties producerProps(ClusterInstance cluster) {
        Properties props = new Properties();
        props.put(BOOTSTRAP_SERVERS_CONFIG, cluster.bootstrapServers());
        props.put(KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        props.put(VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        return props;
    }
    
    private Properties consumerProps(ClusterInstance cluster) {
        Properties props = new Properties();
        props.put(BOOTSTRAP_SERVERS_CONFIG, cluster.bootstrapServers());
        props.put(KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        props.put(VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        props.put(GROUP_ID_CONFIG, groupId);
        return props;
    }
}
