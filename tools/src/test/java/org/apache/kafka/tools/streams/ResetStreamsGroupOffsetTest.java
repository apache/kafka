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
package org.apache.kafka.tools.streams;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.ListStreamsGroupOffsetsSpec;
import org.apache.kafka.clients.admin.NewPartitions;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.GroupState;
import org.apache.kafka.common.GroupType;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.test.ClusterInstance;
import org.apache.kafka.common.test.api.ClusterConfigProperty;
import org.apache.kafka.common.test.api.ClusterTest;
import org.apache.kafka.common.test.api.ClusterTestDefaults;
import org.apache.kafka.common.test.api.Type;
import org.apache.kafka.common.utils.internals.Exit;
import org.apache.kafka.streams.GroupProtocol;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.KeyValueTimestamp;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.KTable;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.test.TestUtils;
import org.apache.kafka.tools.ToolsTestUtils;
import org.apache.kafka.tools.consumer.group.ConsumerGroupCommand;

import org.junit.jupiter.api.Test;

import java.io.BufferedWriter;
import java.io.File;
import java.io.FileWriter;
import java.io.IOException;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import joptsimple.OptionException;

import static java.time.LocalDateTime.now;
import static java.util.stream.Collectors.toMap;
import static org.apache.kafka.coordinator.group.GroupCoordinatorConfig.GROUP_INITIAL_REBALANCE_DELAY_MS_CONFIG;
import static org.apache.kafka.coordinator.group.GroupCoordinatorConfig.OFFSETS_TOPIC_PARTITIONS_CONFIG;
import static org.apache.kafka.coordinator.group.GroupCoordinatorConfig.OFFSETS_TOPIC_REPLICATION_FACTOR_CONFIG;
import static org.apache.kafka.coordinator.group.GroupCoordinatorConfig.STREAMS_GROUP_MIN_HEARTBEAT_INTERVAL_MS_CONFIG;
import static org.apache.kafka.coordinator.group.GroupCoordinatorConfig.STREAMS_GROUP_MIN_SESSION_TIMEOUT_MS_CONFIG;
import static org.apache.kafka.coordinator.transaction.TransactionLogConfig.TRANSACTIONS_TOPIC_MIN_ISR_CONFIG;
import static org.apache.kafka.coordinator.transaction.TransactionLogConfig.TRANSACTIONS_TOPIC_PARTITIONS_CONFIG;
import static org.apache.kafka.coordinator.transaction.TransactionLogConfig.TRANSACTIONS_TOPIC_REPLICATION_FACTOR_CONFIG;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@ClusterTestDefaults(
    types = {Type.CO_KRAFT},
    brokers = 2,
    serverProperties = {
        @ClusterConfigProperty(key = OFFSETS_TOPIC_PARTITIONS_CONFIG, value = "1"),
        @ClusterConfigProperty(key = OFFSETS_TOPIC_REPLICATION_FACTOR_CONFIG, value = "1"),
        @ClusterConfigProperty(key = TRANSACTIONS_TOPIC_PARTITIONS_CONFIG, value = "1"),
        @ClusterConfigProperty(key = TRANSACTIONS_TOPIC_REPLICATION_FACTOR_CONFIG, value = "1"),
        @ClusterConfigProperty(key = TRANSACTIONS_TOPIC_MIN_ISR_CONFIG, value = "1"),
        @ClusterConfigProperty(key = GROUP_INITIAL_REBALANCE_DELAY_MS_CONFIG, value = "0"),
        @ClusterConfigProperty(key = STREAMS_GROUP_MIN_SESSION_TIMEOUT_MS_CONFIG, value = "100"),
        @ClusterConfigProperty(key = STREAMS_GROUP_MIN_HEARTBEAT_INTERVAL_MS_CONFIG, value = "100"),
    }
)
public class ResetStreamsGroupOffsetTest {
    private static final String TOPIC_PREFIX = "foo-";
    private static final String APP_ID_PREFIX = "streams-group-command-test";
    private static final int RECORD_TOTAL = 10;

    private static Properties createStreamsConfig(String bootstrapServers, String appId) {
        final Properties streamsConfig = new Properties();
        streamsConfig.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        streamsConfig.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        streamsConfig.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.StringSerde.class);
        streamsConfig.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.StringSerde.class);
        streamsConfig.put(StreamsConfig.GROUP_PROTOCOL_CONFIG, GroupProtocol.STREAMS.name().toLowerCase(Locale.getDefault()));
        streamsConfig.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, StreamsConfig.EXACTLY_ONCE_V2);
        // Use a unique state directory per instance. TestUtils.randomString uses a fixed seed, so app ids are
        // identical across parallel test JVMs; without this, concurrent forks would share the default
        // ${java.io.tmpdir}/kafka-streams/<application.id> directory and fail to acquire the state lock.
        streamsConfig.put(StreamsConfig.STATE_DIR_CONFIG, TestUtils.tempDirectory().getPath());
        streamsConfig.put(StreamsConfig.APPLICATION_ID_CONFIG, appId);
        return streamsConfig;
    }

    @Test
    public void testResetWithUnrecognizedOption() {
        String[] args = new String[]{"--unrecognized-option", "--bootstrap-server", "localhost:9092", "--reset-offsets", "--all-groups", "--all-input-topics", "--to-offset", "5"};
        assertThrows(OptionException.class, () -> getStreamsGroupService(args));
    }

    @Test
    public void testResetOffsetsWithoutGroupOption() {
        final String[] args = new String[]{"--bootstrap-server", "localhost:9092", "--reset-offsets", "--dry-run", "--to-offset", "5"};
        AtomicBoolean exited = new AtomicBoolean(false);
        Exit.setExitProcedure(((statusCode, message) -> {
            assertNotEquals(0, statusCode);
            assertTrue(message.contains("Option [reset-offsets] takes one of these options: [all-groups], [group]"));
            exited.set(true);
        }));
        try (StreamsGroupCommand.StreamsGroupService ignored = getStreamsGroupService(args)) {
            assertTrue(exited.get());
        } finally {
            Exit.resetExitProcedure();
        }
    }

    @ClusterTest
    public void testConsumerGroupCommandRejectsEmptyStreamsGroup(ClusterInstance cluster) throws Exception {
        String appId = generateRandomAppId();
        String topic = generateRandomTopic();
        String otherTopic = generateRandomTopic();
        TopicPartition partition = new TopicPartition(topic, 0);
        Map<String, ListStreamsGroupOffsetsSpec> specs =
                Map.of(appId, new ListStreamsGroupOffsetsSpec().topicPartitions(List.of(partition)));

        // Two topics, two partitions per topic, RECORD_TOTAL records per partition.
        produceConsumeShutdown(cluster, appId, topic, otherTopic, RECORD_TOTAL * 4L);

        try (Admin admin = cluster.admin()) {
            TestUtils.waitForCondition(
                    () -> admin.describeStreamsGroups(List.of(appId))
                            .describedGroups().get(appId).get().groupState() == GroupState.EMPTY,
                    "Expected the Streams group to be empty after shutdown"
            );

            long originalOffset = admin.listStreamsGroupOffsets(specs)
                    .partitionsToOffsetAndMetadata(appId).get().get(partition).offset();
            assertEquals(RECORD_TOTAL, originalOffset);

            for (String mode : List.of("--execute", "--dry-run")) {
                String[] args = {
                    "--bootstrap-server", cluster.bootstrapServers(),
                    "--group", appId,
                    "--reset-offsets",
                    "--topic", topic + ":0",
                    "--to-offset", "5",
                    mode
                };

                String output = ToolsTestUtils.grabConsoleOutput(() -> ConsumerGroupCommand.main(args));

                long currentOffset = admin.listStreamsGroupOffsets(specs)
                        .partitionsToOffsetAndMetadata(appId).get().get(partition).offset();
                assertEquals(originalOffset, currentOffset, mode + " changed the Streams group offset");
                assertTrue(output.contains("Group '" + appId + "' is a streams group"), output);
                assertTrue(output.contains("kafka-streams-groups.sh"), output);
            }
        }
    }

    @Test
    public void testResetOffsetsWithoutDryRunOrExecuteOption() {
        final String[] args = new String[]{"--bootstrap-server", "localhost:9092", "--reset-offsets", "--all-groups", "--all-input-topics", "--to-offset", "5"};
        AtomicBoolean exited = new AtomicBoolean(false);
        Exit.setExitProcedure(((statusCode, message) -> {
            assertNotEquals(0, statusCode);
            assertTrue(message.contains("Option [reset-offsets] takes the option: [execute] or [dry-run]"));
            exited.set(true);
        }));
        try (StreamsGroupCommand.StreamsGroupService ignored = getStreamsGroupService(args)) {
            assertTrue(exited.get());
        } finally {
            Exit.resetExitProcedure();
        }
    }

    @Test
    public void testResetOffsetsWithDeleteInternalTopicsOption() {
        final String[] args = new String[]{"--bootstrap-server", "localhost:9092", "--reset-offsets", "--dry-run", "--all-groups", "--all-input-topics", "--to-offset", "5", "--delete-all-internal-topics"};
        AtomicBoolean exited = new AtomicBoolean(false);
        Exit.setExitProcedure(((statusCode, message) -> {
            assertNotEquals(0, statusCode);
            assertTrue(message.contains("Option [delete-all-internal-topics] takes [execute] when [reset-offsets] is used"));
            exited.set(true);
        }));
        try (StreamsGroupCommand.StreamsGroupService ignored = getStreamsGroupService(args)) {
            assertTrue(exited.get());
        } finally {
            Exit.resetExitProcedure();
        }
    }

    @Test
    public void testResetOffsetsWithDeleteInternalTopicRequiresExecute() {
        final String[] args = new String[]{"--bootstrap-server", "localhost:9092", "--reset-offsets", "--dry-run", "--all-groups", "--all-input-topics", "--to-offset", "5", "--delete-internal-topic", "foo"};
        AtomicBoolean exited = new AtomicBoolean(false);
        Exit.setExitProcedure(((statusCode, message) -> {
            assertNotEquals(0, statusCode);
            assertTrue(message.contains("Option [delete-internal-topic] takes [reset-offsets] when [execute] is used."));
            exited.set(true);
        }));
        try (StreamsGroupCommand.StreamsGroupService ignored = getStreamsGroupService(args)) {
            assertTrue(exited.get());
        } finally {
            Exit.resetExitProcedure();
        }
    }

    @ClusterTest
    public void testResetInputTopicWithNewPartition(ClusterInstance cluster) throws Exception {
        String appId = generateRandomAppId();
        String topic = generateRandomTopic();
        produceConsumeShutdown(cluster, appId, topic, generateRandomTopic(), RECORD_TOTAL * 4);

        TopicPartition newPartition = new TopicPartition(topic, 2);
        String[] args = {
            "--bootstrap-server", cluster.bootstrapServers(), "--reset-offsets", "--group", appId,
            "--input-topic", topic, "--to-earliest"
        };
        try (Admin admin = cluster.admin()) {
            admin.createPartitions(Map.of(topic, NewPartitions.increaseTo(3))).all().get();
            cluster.waitTopicCreation(topic, 3);
            Map<TopicPartition, Long> originalOffsets = Map.of(
                new TopicPartition(topic, 0), (long) RECORD_TOTAL,
                new TopicPartition(topic, 1), (long) RECORD_TOTAL
            );
            assertEquals(originalOffsets, committedOffsets(admin, List.of(topic), appId));

            Map<TopicPartition, Long> resetOffsets = Map.of(
                new TopicPartition(topic, 0), 0L, new TopicPartition(topic, 1), 0L, newPartition, 0L
            );
            StreamsGroupCommandTestUtils.produce(cluster, topic, Optional.of(2),
                List.of(new KeyValueTimestamp<>("key", "unprocessed", 0)));
            String[] currentArgs = {"--bootstrap-server", cluster.bootstrapServers(), "--reset-offsets", "--group", appId,
                "--input-topic", topic, "--to-current"};
            resetOffsetsAndAssert(admin, addTo(currentArgs, "--dry-run"), appId, List.of(topic), originalOffsets, originalOffsets);
            String error = ToolsTestUtils.grabConsoleError(() ->
                assertEquals(0, StreamsGroupCommand.execute(addTo(currentArgs, "--execute"))));
            assertTrue(error.contains("Skipping partition " + newPartition), error);
            assertEquals(originalOffsets, committedOffsets(admin, List.of(topic), appId));

            resetOffsetsAndAssert(admin, addTo(args, "--dry-run"), appId, List.of(topic), resetOffsets, originalOffsets);
            resetOffsetsAndAssert(admin, addTo(args, "--execute"), appId, List.of(topic), resetOffsets, resetOffsets);
        }
    }

    @ClusterTest
    public void testResetRejectsUnrelatedInputTopic(ClusterInstance cluster) throws Exception {
        String appId = generateRandomAppId();
        String topic = generateRandomTopic();
        produceConsumeShutdown(cluster, appId, topic, generateRandomTopic(), RECORD_TOTAL * 4);
        try (Admin admin = cluster.admin()) {
            Map<TopicPartition, Long> originalOffsets = committedOffsets(admin, List.of(topic), appId);
            String unrelatedTopic = generateRandomTopic();
            cluster.createTopic(unrelatedTopic, 1, (short) 1);
            Set<String> internalTopics = getInternalTopics(admin, appId);
            assertFalse(internalTopics.isEmpty());
            String[] invalidArgs = {
                "--bootstrap-server", cluster.bootstrapServers(), "--reset-offsets", "--group", appId,
                "--input-topic", topic, "--input-topic", unrelatedTopic, "--to-earliest",
                "--execute", "--delete-all-internal-topics"
            };
            assertEquals(1, StreamsGroupCommand.execute(invalidArgs));
            assertEquals(originalOffsets, committedOffsets(admin, List.of(topic, unrelatedTopic), appId));
            assertEquals(internalTopics, getInternalTopics(admin, appId));
        }
    }

    @ClusterTest
    public void testResetAllInputTopicsWithNewPartition(ClusterInstance cluster) throws Exception {
        String appId = generateRandomAppId();
        String topic = generateRandomTopic();
        String otherInput = generateRandomTopic();
        List<String> inputTopics = List.of(topic, otherInput);
        produceConsumeShutdown(cluster, appId, topic, otherInput, RECORD_TOTAL * 4);

        String[] args = {
            "--bootstrap-server", cluster.bootstrapServers(), "--reset-offsets", "--group", appId,
            "--all-input-topics"
        };
        try (Admin admin = cluster.admin()) {
            admin.createPartitions(Map.of(topic, NewPartitions.increaseTo(3))).all().get();
            cluster.waitTopicCreation(topic, 3);
            Map<TopicPartition, Long> originalOffsets = Map.of(
                new TopicPartition(topic, 0), (long) RECORD_TOTAL,
                new TopicPartition(topic, 1), (long) RECORD_TOTAL,
                new TopicPartition(otherInput, 0), (long) RECORD_TOTAL,
                new TopicPartition(otherInput, 1), (long) RECORD_TOTAL
            );
            assertEquals(originalOffsets, committedOffsets(admin, inputTopics, appId));

            StreamsGroupCommandTestUtils.produce(cluster, topic, Optional.of(2),
                List.of(new KeyValueTimestamp<>("new", "unprocessed", 0)));
            for (String mode : List.of("--dry-run", "--execute")) {
                resetOffsetsAndAssert(admin, addTo(args, "--to-current", mode),
                    appId, inputTopics, originalOffsets, originalOffsets);
            }

            Map<TopicPartition, Long> resetOffsets = Map.of(
                new TopicPartition(topic, 0), 0L, new TopicPartition(topic, 1), 0L, new TopicPartition(topic, 2), 0L,
                new TopicPartition(otherInput, 0), 0L, new TopicPartition(otherInput, 1), 0L
            );
            Map<TopicPartition, Long> shiftedOffsets = originalOffsets.keySet().stream()
                .collect(Collectors.toMap(partition -> partition, partition -> RECORD_TOTAL - 1L));
            resetOffsetsAndAssert(admin, addTo(args, "--shift-by", "-1", "--dry-run"),
                appId, inputTopics, shiftedOffsets, originalOffsets);

            resetOffsetsAndAssert(admin, addTo(args, "--to-earliest", "--dry-run"),
                appId, inputTopics, resetOffsets, originalOffsets);
            resetOffsetsAndAssert(admin, addTo(args, "--to-earliest", "--execute"),
                appId, inputTopics, resetOffsets, resetOffsets);
        }
    }

    @ClusterTest
    public void testResetAllInputTopicsWithDeletedSourceTopic(ClusterInstance cluster) throws Exception {
        String appId = generateRandomAppId();
        String topic = generateRandomTopic();
        String deletedTopic = generateRandomTopic();
        produceConsumeShutdown(cluster, appId, topic, deletedTopic, RECORD_TOTAL * 4);

        String[] args = {
            "--bootstrap-server", cluster.bootstrapServers(), "--reset-offsets", "--group", appId,
            "--all-input-topics", "--dry-run"
        };
        TopicPartition firstPartition = new TopicPartition(topic, 0);
        TopicPartition secondPartition = new TopicPartition(topic, 1);
        File file = TestUtils.tempFile("reset-existing-source", ".csv");
        writeContentToFile(file, topic + ",0,5\n");

        try (Admin admin = cluster.admin()) {
            admin.deleteTopics(List.of(deletedTopic)).all().get();
            cluster.waitTopicDeletion(deletedTopic);
            TestUtils.waitForCondition(() -> committedOffsets(admin, List.of(deletedTopic), appId).isEmpty(),
                "Offsets for the deleted topic should be removed");

            Map<TopicPartition, Long> originalOffsets = Map.of(
                firstPartition, (long) RECORD_TOTAL, secondPartition, (long) RECORD_TOTAL
            );
            resetOffsetsAndAssert(admin, addTo(args, "--to-earliest"), appId, List.of(topic),
                Map.of(firstPartition, 0L, secondPartition, 0L), originalOffsets);
            resetOffsetsAndAssert(admin, addTo(args, "--from-file", file.getCanonicalPath()), appId, List.of(topic),
                Map.of(firstPartition, 5L), originalOffsets);
            resetOffsetsAndAssert(admin, addTo(args, "--shift-by", "-1"), appId, List.of(topic),
                Map.of(firstPartition, RECORD_TOTAL - 1L, secondPartition, RECORD_TOTAL - 1L), originalOffsets);
        }
    }

    @ClusterTest
    public void testShiftSkipsUncommittedInputPartitions(ClusterInstance cluster) throws Exception {
        String appId = generateRandomAppId();
        String topic = generateRandomTopic();
        String otherTopic = generateRandomTopic();
        produceConsumeShutdown(cluster, appId, topic, otherTopic, RECORD_TOTAL * 4);
        TopicPartition uncommitted = new TopicPartition(topic, 2);

        try (Admin admin = cluster.admin()) {
            admin.createPartitions(Map.of(topic, NewPartitions.increaseTo(3))).all().get();
            cluster.waitTopicCreation(topic, 3);
            assertFalse(committedOffsets(admin, List.of(topic), appId).containsKey(uncommitted));
            Map<TopicPartition, Long> expected = Map.of(
                new TopicPartition(topic, 0), RECORD_TOTAL - 1L,
                new TopicPartition(topic, 1), RECORD_TOTAL - 1L
            );
            for (String[] scope : List.of(new String[]{"--input-topic", topic}, new String[]{"--all-input-topics"})) {
                resetForNextTest(admin, appId, RECORD_TOTAL, topic, otherTopic);
                String[] args = {"--bootstrap-server", cluster.bootstrapServers(), "--reset-offsets", "--group", appId,
                    "--shift-by", "-1", "--execute"};
                String error = ToolsTestUtils.grabConsoleError(() ->
                    assertEquals(0, StreamsGroupCommand.execute(addTo(args, scope))));
                boolean explicitTopic = scope[0].equals("--input-topic");
                if (explicitTopic) {
                    assertTrue(error.contains("Skipping partition " + uncommitted), error);
                }
                assertEquals(expected, committedOffsets(admin, List.of(topic), appId));
                long otherOffset = explicitTopic ? RECORD_TOTAL : RECORD_TOTAL - 1L;
                assertEquals(Map.of(new TopicPartition(otherTopic, 0), otherOffset, new TopicPartition(otherTopic, 1), otherOffset),
                    committedOffsets(admin, List.of(otherTopic), appId));
            }
        }
    }

    @ClusterTest
    public void testRepeatResetBeforeFirstStart(ClusterInstance cluster) throws Exception {
        String appId = generateRandomAppId();
        String topic = generateRandomTopic();
        cluster.createTopic(topic, 1, (short) 1);
        StreamsGroupCommandTestUtils.produce(cluster, topic, Optional.of(0),
            List.of(new KeyValueTimestamp<>("key", "before", 0)));
        String[] args = {"--bootstrap-server", cluster.bootstrapServers(), "--reset-offsets",
            "--group", appId, "--input-topic", topic};
        TopicPartition partition = new TopicPartition(topic, 0);
        try (Admin admin = cluster.admin()) {
            assertEquals(0, StreamsGroupCommand.execute(addTo(args, "--to-latest", "--execute")));
            assertEquals(Map.of(partition, 1L), committedOffsets(admin, List.of(topic), appId));
            assertEquals(GroupType.CLASSIC, admin.describeConsumerGroups(List.of(appId))
                .all().get().get(appId).type());
            for (String mode : List.of("--dry-run", "--execute")) {
                Map.Entry<String, String> output = ToolsTestUtils.grabConsoleOutputAndError(() ->
                    assertEquals(1, StreamsGroupCommand.execute(addTo(args, "--to-earliest", mode))));
                assertTrue(output.getValue().contains("If you initialized offsets with --execute, start and stop the application with group.protocol=streams before resetting again."));
            }
            assertEquals(Map.of(partition, 1L), committedOffsets(admin, List.of(topic), appId));

            StreamsBuilder builder = new StreamsBuilder();
            List<String> processed = new CopyOnWriteArrayList<>();
            builder.<String, String>stream(topic).foreach((key, value) -> processed.add(value));
            try (KafkaStreams streams = StreamsGroupCommandTestUtils.getStartedStreams(
                createStreamsConfig(cluster.bootstrapServers(), appId), builder, true)) {
                StreamsGroupCommandTestUtils.produce(cluster, topic, Optional.of(0),
                    List.of(new KeyValueTimestamp<>("key", "after", 1)));
                TestUtils.waitForCondition(() -> processed.contains("after"), "Waiting for the first Streams application to process a record");
                assertEquals(KafkaStreams.State.RUNNING, streams.state());
                assertEquals(List.of("after"), processed);
            }
            TestUtils.waitForCondition(
                () -> admin.describeStreamsGroups(List.of(appId)).describedGroups().get(appId).get().groupState() == GroupState.EMPTY,
                "Expected the Streams group to be empty after shutdown");
            assertTrue(committedOffsets(admin, List.of(topic), appId).get(partition) > 0);
            assertEquals(0, StreamsGroupCommand.execute(addTo(args, "--to-earliest", "--execute")));
            assertEquals(Map.of(partition, 0L), committedOffsets(admin, List.of(topic), appId));
        }
    }

    @ClusterTest
    public void testResetInputTopicBeforeGroupStarts(ClusterInstance cluster) throws Exception {
        assertResetBeforeGroupStarts(cluster, new String[]{"--to-earliest"}, 0, 0L);
    }

    @ClusterTest
    public void testResetInputTopicToCurrentBeforeGroupStarts(ClusterInstance cluster) throws Exception {
        assertResetBeforeGroupStarts(cluster, new String[]{"--to-current"}, 1, null);
    }

    @ClusterTest
    public void testShiftInputTopicBeforeGroupStarts(ClusterInstance cluster) throws Exception {
        assertResetBeforeGroupStarts(cluster, new String[]{"--shift-by", "1"}, 1, null);
    }

    @ClusterTest
    public void testImportOffsetsBeforeGroupStarts(ClusterInstance cluster) throws Exception {
        String appId = generateRandomAppId();
        String topic = generateRandomTopic();
        cluster.createTopic(topic, 1, (short) 1);
        StreamsGroupCommandTestUtils.produce(cluster, topic, Optional.of(0),
            List.of(new KeyValueTimestamp<>("key", "first", 0), new KeyValueTimestamp<>("key", "second", 1)));
        File plan = TestUtils.tempFile();
        writeContentToFile(plan, topic + ",0,1\n");
        String[] args = {"--bootstrap-server", cluster.bootstrapServers(), "--reset-offsets", "--group", appId,
            "--from-file", plan.getCanonicalPath()};
        try (Admin admin = cluster.admin()) {
            String planned = ToolsTestUtils.captureStandardOut(() ->
                assertEquals(0, StreamsGroupCommand.execute(addTo(args, "--dry-run", "--export"))));
            assertEquals(topic + ",0,1", planned.strip());
            assertEquals(Map.of(), committedOffsets(admin, List.of(topic), appId));
            assertEquals(0, StreamsGroupCommand.execute(addTo(args, "--execute")));
            assertEquals(Map.of(new TopicPartition(topic, 0), 1L), committedOffsets(admin, List.of(topic), appId));
        }
    }

    private void assertResetBeforeGroupStarts(ClusterInstance cluster, String[] resetOption, int exitCode, Long expectedOffset) throws Exception {
        String appId = generateRandomAppId();
        String topic = generateRandomTopic();
        cluster.createTopic(topic, 1, (short) 1);
        StreamsGroupCommandTestUtils.produce(cluster, topic, Optional.of(0),
            List.of(new KeyValueTimestamp<>("key", "value", 0)));
        String[] args = {
            "--bootstrap-server", cluster.bootstrapServers(), "--reset-offsets", "--group", appId,
            "--input-topic", topic, "--execute"
        };
        String error = ToolsTestUtils.grabConsoleError(() ->
            assertEquals(exitCode, StreamsGroupCommand.execute(addTo(args, resetOption))));
        if (expectedOffset == null) {
            assertTrue(error.contains("Skipping partition " + new TopicPartition(topic, 0) + " for group '" + appId
                + "' because it has no current committed offset."), error);
        }
        try (Admin admin = cluster.admin()) {
            Map<TopicPartition, Long> expected = expectedOffset == null ? Map.of() : Map.of(new TopicPartition(topic, 0), expectedOffset);
            assertEquals(expected, committedOffsets(admin, List.of(topic), appId));
        }
    }

    @ClusterTest
    public void testInternalTopicDeletionBeforeFirstStart(ClusterInstance cluster) throws Exception {
        String appId = generateRandomAppId();
        String source = generateRandomTopic();
        cluster.createTopic(source, 1, (short) 1);
        String[] args = {"--bootstrap-server", cluster.bootstrapServers(), "--reset-offsets", "--group", appId,
            "--input-topic", source, "--to-earliest", "--execute"};
        try (Admin admin = cluster.admin()) {
            assertEquals(1, StreamsGroupCommand.execute(addTo(args, "--delete-internal-topic", appId + "-missing-changelog")));
            assertEquals(Map.of(), committedOffsets(admin, List.of(source), appId));
            assertEquals(1, StreamsGroupCommand.execute(addTo(args, "--delete-all-internal-topics")));
            assertEquals(Map.of(), committedOffsets(admin, List.of(source), appId));
        }
    }

    @ClusterTest
    public void testImportRejectsConsumerGroup(ClusterInstance cluster) throws Exception {
        String groupId = generateRandomAppId();
        String topic = generateRandomTopic();
        cluster.createTopic(topic, 1, (short) 1);
        TopicPartition partition = new TopicPartition(topic, 0);
        File file = TestUtils.tempFile("reset-consumer", ".csv");
        writeContentToFile(file, topic + ",0,0\n");
        try (Admin admin = cluster.admin()) {
            admin.alterConsumerGroupOffsets(groupId, Map.of(partition, new OffsetAndMetadata(1))).all().get();
            String[] args = {
                "--bootstrap-server", cluster.bootstrapServers(), "--reset-offsets", "--group", groupId,
                "--from-file", file.getCanonicalPath(), "--execute"
            };
            assertEquals(1, StreamsGroupCommand.execute(args));
            assertEquals(Map.of(partition, 1L), committedOffsets(admin, List.of(topic), groupId));
        }
    }

    @ClusterTest
    public void testResetRejectsActiveGroup(ClusterInstance cluster) throws Exception {
        String appId = generateRandomAppId();
        String topic = generateRandomTopic();
        cluster.createTopic(topic, 1, (short) 1);
        StreamsGroupCommandTestUtils.produce(cluster, topic, Optional.of(0),
            List.of(new KeyValueTimestamp<>("key", "value", 0)));

        StreamsBuilder builder = new StreamsBuilder();
        builder.stream(topic).foreach((key, value) -> { });
        TopicPartition partition = new TopicPartition(topic, 0);
        try (Admin admin = cluster.admin();
             KafkaStreams streams = StreamsGroupCommandTestUtils.getStartedStreams(createStreamsConfig(cluster.bootstrapServers(), appId), builder, true)) {
            TestUtils.waitForCondition(() -> streams.state() == KafkaStreams.State.RUNNING
                    && Long.valueOf(1L).equals(committedOffsets(admin, List.of(topic), appId).get(partition)),
                "Waiting for the Streams group to run and commit its input offset");
            assertEquals(GroupState.STABLE, admin.describeStreamsGroups(List.of(appId)).all().get().get(appId).groupState());
            String[] args = {"--bootstrap-server", cluster.bootstrapServers(), "--reset-offsets", "--group", appId,
                "--input-topic", topic, "--to-earliest"};
            String newAppId = generateRandomAppId();
            for (String mode : List.of("--dry-run", "--execute")) {
                assertEquals(1, StreamsGroupCommand.execute(addTo(args, mode)));
                String output = ToolsTestUtils.captureStandardOut(() ->
                    assertEquals(0, StreamsGroupCommand.execute(addTo(args, "--group", newAppId, mode))));
                assertEquals(List.of(newAppId + " " + topic + " 0 0"), output.lines()
                    .filter(line -> line.startsWith(newAppId) || line.startsWith(appId))
                    .map(line -> line.strip().replaceAll("\\s+", " "))
                    .toList());
                assertTrue(output.contains("group '" + appId + "' is inactive, but the current state is " + GroupState.STABLE), output);
                Map<TopicPartition, Long> expected = mode.equals("--execute") ? Map.of(partition, 0L) : Map.of();
                assertEquals(expected, committedOffsets(admin, List.of(topic), newAppId));
                assertEquals(Map.of(partition, 1L), committedOffsets(admin, List.of(topic), appId));
            }
        }
    }

    @ClusterTest
    public void testResetInputTopicRejectsConsumerGroup(ClusterInstance cluster) throws Exception {
        String groupId = generateRandomAppId();
        String topic = generateRandomTopic();
        cluster.createTopic(topic, 1, (short) 1);
        StreamsGroupCommandTestUtils.produce(cluster, topic, Optional.of(0),
            List.of(new KeyValueTimestamp<>("key", "value", 0)));

        TopicPartition partition = new TopicPartition(topic, 0);
        try (Admin admin = cluster.admin()) {
            admin.alterConsumerGroupOffsets(groupId, Map.of(partition, new OffsetAndMetadata(1))).all().get();

            String[] args = {
                "--bootstrap-server", cluster.bootstrapServers(), "--reset-offsets", "--group", groupId,
                "--input-topic", topic, "--to-earliest", "--execute"
            };
            assertEquals(1, StreamsGroupCommand.execute(args));
            assertEquals(Map.of(partition, 1L), committedOffsets(admin, List.of(topic), groupId));
        }
    }

    @ClusterTest
    public void testResetExplicitRepartitionTopic(ClusterInstance cluster) throws Exception {
        String appId = generateRandomAppId();
        produceConsumeShutdown(cluster, appId, generateRandomTopic(), generateRandomTopic(), RECORD_TOTAL * 4L);

        try (Admin admin = cluster.admin()) {
            String topic = getInternalTopics(admin, appId).stream()
                .filter(name -> name.endsWith("-repartition"))
                .findFirst().orElseThrow();
            Map<TopicPartition, Long> original = committedOffsets(admin, List.of(topic), appId);
            TopicPartition partition = original.keySet().iterator().next();
            // Leave room to shift forward without reaching the log end, even if Streams purged the consumed records.
            StreamsGroupCommandTestUtils.produce(cluster, topic, Optional.of(partition.partition()),
                List.of(new KeyValueTimestamp<>("key", "first", 0), new KeyValueTimestamp<>("key", "second", 1)));

            String[] args = {"--bootstrap-server", cluster.bootstrapServers(), "--reset-offsets", "--group", appId, "--input-topic"};
            String selectedPartition = topic + ":" + partition.partition();
            Map<TopicPartition, Long> expected = new HashMap<>(original);
            expected.put(partition, original.get(partition) + 1);
            assertEquals(0, StreamsGroupCommand.execute(addTo(args, selectedPartition, "--shift-by", "1", "--execute")));
            assertEquals(expected, committedOffsets(admin, List.of(topic), appId));
            resetOffsetsAndAssert(admin, addTo(args, topic, "--to-current", "--dry-run"),
                appId, List.of(topic), expected, expected);

            admin.deleteStreamsGroupOffsets(appId, Set.of(partition)).all().get();
            long target = expected.remove(partition);
            resetOffsetsAndAssert(admin, addTo(args, selectedPartition, "--to-offset", Long.toString(target), "--dry-run"),
                appId, List.of(topic), Map.of(partition, target), expected);
        }
    }

    @ClusterTest
    public void testResetOffset(ClusterInstance cluster) throws Exception {
        final String appId = generateRandomAppId();
        final String topic1 = generateRandomTopic();
        final String topic2 = generateRandomTopic();
        final int  numOfPartitions = 2;
        String[] args;
        try (Admin adminClient = cluster.admin()) {
            produceConsumeShutdown(cluster, appId, topic1, topic2, RECORD_TOTAL * numOfPartitions * 2);
            produceMessagesOnTwoPartitions(cluster, RECORD_TOTAL, topic1);
            produceMessagesOnTwoPartitions(cluster, RECORD_TOTAL, topic2);
            /////////////////////////////////////////////// Specific topic (--topic topic1) ////////////////////////////////////////////////
            // reset to specific offset, offset already on 10
            args = new String[]{"--bootstrap-server", cluster.bootstrapServers(), "--reset-offsets", "--group", appId, "--input-topic", topic1, "--to-offset", "5"};
            resetOffsetsAndAssertForDryRunAndExecute(adminClient, args, appId, topic1, 5L, 10L, 0, 1);

            resetForNextTest(adminClient, appId, 10L, topic1);

            // reset to specific offset when after end offset, offset already on 10
            args = new String[]{"--bootstrap-server", cluster.bootstrapServers(), "--reset-offsets", "--group", appId, "--input-topic", topic1, "--to-offset", "30"};
            resetOffsetsAndAssertForDryRunAndExecute(adminClient, args, appId, topic1, 20L, 10L, 0, 1);

            // reset to specific offset when before begin offset, offset already on 20
            args = new String[]{"--bootstrap-server", cluster.bootstrapServers(), "--reset-offsets", "--group", appId, "--input-topic", topic1, "--to-offset", "-30"};
            resetOffsetsAndAssertForDryRunAndExecute(adminClient, args, appId, topic1, 0L, 20L, 0, 1);

            resetForNextTest(adminClient, appId, 10L, topic1);

            // reset to specific date time
            DateTimeFormatter format = DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSS");
            LocalDateTime dateTime = now().minusDays(1);
            args = new String[]{"--bootstrap-server", cluster.bootstrapServers(), "--reset-offsets", "--group", appId, "--input-topic", topic1, "--to-datetime", format.format(dateTime)};
            resetOffsetsAndAssertForDryRunAndExecute(adminClient, args, appId, topic1, 0L, 10L, 0, 1);

            resetForNextTest(adminClient, appId, 10L, topic1);

            // reset by duration to earliest
            args = new String[]{"--bootstrap-server", cluster.bootstrapServers(), "--reset-offsets", "--group", appId, "--input-topic", topic1, "--by-duration", "PT5M"};
            resetOffsetsAndAssertForDryRunAndExecute(adminClient, args, appId, topic1, 0L, 10L, 0, 1);

            resetForNextTest(adminClient, appId, 10L, topic1);

            // reset to earliest
            args = new String[]{"--bootstrap-server", cluster.bootstrapServers(), "--reset-offsets", "--group", appId, "--input-topic", topic1, "--to-earliest"};
            resetOffsetsAndAssertForDryRunAndExecute(adminClient, args, appId, topic1, 0L, 10L, 0, 1);

            resetForNextTest(adminClient, appId, 10L, topic1);

            // reset to latest
            args = new String[]{"--bootstrap-server", cluster.bootstrapServers(), "--reset-offsets", "--group", appId, "--input-topic", topic1, "--to-latest"};
            resetOffsetsAndAssertForDryRunAndExecute(adminClient, args, appId, topic1, 20L, 10L, 0, 1);

            resetForNextTest(adminClient, appId, 5L, topic1);

            // reset to current
            args = new String[]{"--bootstrap-server", cluster.bootstrapServers(), "--reset-offsets", "--group", appId, "--input-topic", topic1, "--to-current"};
            resetOffsetsAndAssertForDryRunAndExecute(adminClient, args, appId, topic1, 5L, 5L, 0, 1);

            // reset offset shift+. The current offset is 5, as of the prev test is executed (by --execute)
            args = new String[]{"--bootstrap-server", cluster.bootstrapServers(), "--reset-offsets", "--group", appId, "--input-topic", topic1, "--shift-by", "3"};
            resetOffsetsAndAssertForDryRunAndExecute(adminClient, args, appId, topic1, 8L, 5L, 0, 1);

            // reset offset shift-. The current offset is 8, as of the prev test is executed (by --execute)
            args = new String[]{"--bootstrap-server", cluster.bootstrapServers(), "--reset-offsets", "--group", appId, "--input-topic", topic1, "--shift-by", "-3"};
            resetOffsetsAndAssertForDryRunAndExecute(adminClient, args, appId, topic1, 5L, 8L, 0, 1);

            // reset offset shift by lower than earliest. The current offset is 5, as of the prev test is executed (by --execute)
            args = new String[]{"--bootstrap-server", cluster.bootstrapServers(), "--reset-offsets", "--group", appId, "--input-topic", topic1, "--shift-by", "-150"};
            resetOffsetsAndAssertForDryRunAndExecute(adminClient, args, appId, topic1, 0L, 5L, 0, 1);

            // reset offset shift by higher than latest. The current offset is 0, as of the prev test is executed (by --execute)
            args = new String[]{"--bootstrap-server", cluster.bootstrapServers(), "--reset-offsets", "--group", appId, "--input-topic", topic1, "--shift-by", "150"};
            resetOffsetsAndAssertForDryRunAndExecute(adminClient, args, appId, topic1, 20L, 0L, 0, 1);

            // export to file
            args = new String[]{"--bootstrap-server", cluster.bootstrapServers(), "--reset-offsets", "--dry-run", "--group", appId, "--input-topic", topic1, "--to-offset", "5", "--export"};
            File file = TestUtils.tempFile("reset", ".csv");
            Map<TopicPartition, Long> exp = Map.of(new TopicPartition(topic1, 0), 5L, new TopicPartition(topic1, 1), 5L);
            try (StreamsGroupCommand.StreamsGroupService service = getStreamsGroupService(args)) {
                Map<String, Map<TopicPartition, OffsetAndMetadata>> exportedOffsets = service.resetOffsets();
                writeContentToFile(file, service.exportOffsetsToCsv(exportedOffsets));

                assertEquals(exp, toOffsetMap(exportedOffsets.get(appId)));
            }
            args = new String[]{"--bootstrap-server", cluster.bootstrapServers(), "--reset-offsets", "--dry-run", "--group", appId, "--input-topic", topic1, "--from-file", file.getCanonicalPath()};
            try (StreamsGroupCommand.StreamsGroupService service = getStreamsGroupService(args)) {
                Map<String, Map<TopicPartition, OffsetAndMetadata>> importedOffsets = service.resetOffsets();
                assertEquals(exp, toOffsetMap(importedOffsets.get(appId)));
            }

            ///////////////////////////////////////// Specific topic and partition (--topic topic1, --topic topic2) /////////////////////////////////////////
            resetForNextTest(adminClient, appId, 10L, topic1);

            // reset to specific offset
            args = new String[]{"--bootstrap-server", cluster.bootstrapServers(), "--reset-offsets", "--group", appId, "--input-topic", topic1 + ":1", "--to-offset", "5"};
            resetOffsetsAndAssertForDryRunAndExecute(adminClient, args, appId, topic1, 5L, 10L, 1);

            resetForNextTest(adminClient, appId, 10L, topic1);

            // reset both partitions of topic1 and topic2:1 to specific offset
            args = new String[]{"--bootstrap-server", cluster.bootstrapServers(), "--reset-offsets", "--group", appId,
                "--input-topic", topic1,  "--input-topic", topic2 + ":1", "--to-offset", "5"};
            final Map<TopicPartition, Long> expectedOffsets = Map.of(
                new TopicPartition(topic1, 0), 5L,
                new TopicPartition(topic1, 1), 5L,
                new TopicPartition(topic2, 1), 5L);

            resetOffsetsAndAssert(adminClient, addTo(args, "--dry-run"), appId, List.of(topic1, topic2), expectedOffsets,
                Map.of(
                    new TopicPartition(topic1, 0), 10L,
                    new TopicPartition(topic1, 1), 10L,
                    new TopicPartition(topic2, 0), 10L,
                    new TopicPartition(topic2, 1), 10L));
            resetOffsetsAndAssert(adminClient, addTo(args, "--execute"), appId, List.of(topic1, topic2), expectedOffsets,
                Map.of(new TopicPartition(topic1, 0), 5L,
                    new TopicPartition(topic1, 1), 5L,
                    new TopicPartition(topic2, 0), 10L,
                    new TopicPartition(topic2, 1), 5L));

            ///////////////////////////////////////// All topics (--all-input-topics) /////////////////////////////////////////
            resetForNextTest(adminClient, appId, 10L, topic1, topic2);

            // reset to specific offset
            args = new String[]{"--bootstrap-server", cluster.bootstrapServers(), "--reset-offsets", "--group", appId, "--all-input-topics", "--to-offset", "5"};
            resetOffsetsAndAssertForDryRunAndExecute(adminClient, args, appId, topic1, topic2, 5L, 10L);

            resetForNextTest(adminClient, appId, 10L, topic1, topic2);

            // reset to specific offset with two --topic options
            args = new String[]{"--bootstrap-server", cluster.bootstrapServers(), "--reset-offsets", "--group", appId, "--input-topic", topic1, "--input-topic", topic2, "--to-offset", "5"};
            resetOffsetsAndAssertForDryRunAndExecute(adminClient, args, appId, topic1, topic2, 5L, 10L);

            resetForNextTest(adminClient, appId, 10L, topic1, topic2);

            // export to file
            args = new String[]{"--bootstrap-server", cluster.bootstrapServers(), "--reset-offsets", "--dry-run", "--group", appId, "--all-input-topics", "--to-offset", "5", "--export"};
            file = TestUtils.tempFile("reset-all", ".csv");
            exp = Map.of(new TopicPartition(topic1, 0), 5L,
                new TopicPartition(topic1, 1), 5L,
                new TopicPartition(topic2, 0), 5L,
                new TopicPartition(topic2, 1), 5L);
            try (StreamsGroupCommand.StreamsGroupService service = getStreamsGroupService(args)) {
                Map<String, Map<TopicPartition, OffsetAndMetadata>> exportedOffsets = service.resetOffsets();
                writeContentToFile(file, service.exportOffsetsToCsv(exportedOffsets));

                assertEquals(exp, toOffsetMap(exportedOffsets.get(appId)));
            }
            args = new String[]{"--bootstrap-server", cluster.bootstrapServers(), "--reset-offsets", "--dry-run", "--group", appId, "--input-topic", topic1, "--from-file", file.getCanonicalPath()};
            try (StreamsGroupCommand.StreamsGroupService service = getStreamsGroupService(args)) {
                Map<String, Map<TopicPartition, OffsetAndMetadata>> importedOffsets = service.resetOffsets();

                assertEquals(exp, toOffsetMap(importedOffsets.get(appId)));
            }

            // assert that the internal topics are not deleted
            assertEquals(2, getInternalTopics(adminClient, appId).size());
        }
    }

    @ClusterTest
    public void testResetOffsetsWithDeleteSpecifiedInternalTopics(ClusterInstance cluster) throws Exception {
        final String appId = generateRandomAppId();
        final String internalTopic = appId + "-aggregated_value-changelog";
        final String topic1 = generateRandomTopic();
        final String topic2 = generateRandomTopic();
        final int numOfPartitions = 2;
        String[] args;
        try (Admin adminClient = cluster.admin()) {
            produceConsumeShutdown(cluster, appId, topic1, topic2, RECORD_TOTAL * numOfPartitions * 2);
            produceMessagesOnTwoPartitions(cluster, RECORD_TOTAL, topic1);
            produceMessagesOnTwoPartitions(cluster, RECORD_TOTAL, topic2);

            args = new String[]{"--bootstrap-server", cluster.bootstrapServers(), "--reset-offsets", "--group", appId, "--all-input-topics", "--execute", "--to-offset", "5",
                "--delete-internal-topic", internalTopic
            };

            resetOffsetsAndAssertInternalTopicDeletion(adminClient, args, appId, internalTopic);
        }
    }

    @ClusterTest
    public void testResetOffsetsWithDeleteAllInternalTopics(ClusterInstance cluster) throws Exception {
        final String appId = generateRandomAppId();
        final String topic1 = generateRandomTopic();
        final String topic2 = generateRandomTopic();
        final int numOfPartitions = 2;
        String[] args;
        try (Admin adminClient = cluster.admin()) {
            produceConsumeShutdown(cluster, appId, topic1, topic2, RECORD_TOTAL * numOfPartitions * 2);
            produceMessagesOnTwoPartitions(cluster, RECORD_TOTAL, topic1);
            produceMessagesOnTwoPartitions(cluster, RECORD_TOTAL, topic2);

            args = new String[]{"--bootstrap-server", cluster.bootstrapServers(), "--reset-offsets", "--group", appId, "--all-input-topics", "--delete-all-internal-topics", "--execute", "--to-offset", "5"};
            resetOffsetsAndAssertInternalTopicDeletion(adminClient, args, appId);
        }
    }

    private void resetForNextTest(Admin adminClient, String appId, long desiredOffset, String... topics) throws ExecutionException, InterruptedException {
        Map<TopicPartition, OffsetAndMetadata> offsets = new HashMap<>();
        for (String topic : topics) {
            offsets.put(new TopicPartition(topic, 0), new OffsetAndMetadata(desiredOffset));
            offsets.put(new TopicPartition(topic, 1), new OffsetAndMetadata(desiredOffset));
        }
        adminClient.alterStreamsGroupOffsets(appId, offsets).all().get();
        Map<TopicPartition, Long> committedOffsets = committedOffsets(adminClient, List.of(topics), appId);
        for (TopicPartition tp: offsets.keySet()) {
            assertEquals(desiredOffset, committedOffsets.get(tp));
        }
    }

    private void assertCommittedOffsets(Admin adminClient,
                                        String appId,
                                        String topic,
                                        long expectedCommittedOffset,
                                        int... partitions) throws ExecutionException, InterruptedException {
        List<TopicPartition> affectedTPs = Arrays.stream(partitions)
            .mapToObj(partition -> new TopicPartition(topic, partition))
            .toList();
        Map<TopicPartition, Long> committedOffsets = committedOffsets(adminClient, List.of(topic), appId);
        for (TopicPartition tp: affectedTPs) {
            assertEquals(expectedCommittedOffset, committedOffsets.get(tp));
        }
    }

    private void assertCommittedOffsets(Admin adminClient,
                                        String appId,
                                        String topic1,
                                        String topic2,
                                        long expectedCommittedOffset) throws ExecutionException, InterruptedException {
        TopicPartition tp10 = new TopicPartition(topic1, 0);
        TopicPartition tp11 = new TopicPartition(topic2, 0);
        TopicPartition tp20 = new TopicPartition(topic1, 1);
        TopicPartition tp21 = new TopicPartition(topic2, 1);
        Map<TopicPartition, Long> committedOffsets = committedOffsets(adminClient, List.of(topic1, topic2), appId);
        assertEquals(Map.of(
            tp10, expectedCommittedOffset,
            tp20, expectedCommittedOffset,
            tp11, expectedCommittedOffset,
            tp21, expectedCommittedOffset), committedOffsets);
    }

    /**
     * Resets offsets for a specific topic and partition(s) and verifies the results.
     *
     * @param adminClient The admin client used to read committed offsets.
     * @param args The command-line arguments for resetting offsets.
     * @param appId The application ID for the Kafka Streams application.
     * @param topic The topic for which offsets will be reset.
     * @param expectedOffset The expected offset value after the reset.
     * @param expectedCommittedOffset The expected committed offset value after the reset.
     * @param partitions The partitions of the topic to reset offsets for.
     */
    private void resetOffsetsAndAssert(Admin adminClient,
                                       String[] args,
                                       String appId,
                                       String topic,
                                       long expectedOffset,
                                       long expectedCommittedOffset,
                                       int... partitions) throws ExecutionException, InterruptedException {
        Map<String, Map<TopicPartition, Long>> resetOffsetsResultByGroup;
        Map<TopicPartition, Long> expectedOffetMap = Arrays.stream(partitions)
            .boxed()
            .collect(Collectors.toMap(
                partition -> new TopicPartition(topic, partition),
                partition -> expectedOffset
            ));
        Map<String, Map<TopicPartition, Long>> expectedResetResults = Map.of(appId, expectedOffetMap);
        try (StreamsGroupCommand.StreamsGroupService service = getStreamsGroupService(args)) {
            resetOffsetsResultByGroup = convertOffsetsToLong(service.resetOffsets());
        }
        // assert that the reset offsets are as expected
        assertEquals(expectedResetResults, resetOffsetsResultByGroup);
        assertEquals(expectedResetResults.size(), resetOffsetsResultByGroup.size());
        // assert that the committed offsets are as expected
        assertCommittedOffsets(adminClient, appId, topic, expectedCommittedOffset, partitions);
    }

    private void resetOffsetsAndAssertInternalTopicDeletion(Admin adminClient, String[] args, String appId, String... specifiedInternalTopics) throws InterruptedException {
        List<String> specifiedInternalTopicsList = List.of(specifiedInternalTopics);
        Set<String> allInternalTopics = getInternalTopics(adminClient, appId);
        specifiedInternalTopicsList.forEach(allInternalTopics::remove);

        try (StreamsGroupCommand.StreamsGroupService service = getStreamsGroupService(args)) {
            service.resetOffsets();
        }

        // assert that the internal topics are deleted
        if (specifiedInternalTopics.length > 0) {
            TestUtils.waitForCondition(
                () -> getInternalTopics(adminClient, appId).size() == allInternalTopics.size(),
                30_000, "Internal topics were not deleted as expected after reset"
            );
            // verify that the specified internal topics were deleted
            Set<String> internalTopicsAfterReset = getInternalTopics(adminClient, appId);
            specifiedInternalTopicsList.forEach(topic ->
                assertFalse(internalTopicsAfterReset.contains(topic),
                    "Internal topic '" + topic + "' was not deleted as expected after reset")
            );

        } else {
            TestUtils.waitForCondition(() -> {
                Set<String> internalTopicsAfterReset = getInternalTopics(adminClient, appId);
                return internalTopicsAfterReset.isEmpty();
            }, 30_000, "Internal topics were not deleted after reset");
        }
    }

    private Set<String> getInternalTopics(Admin adminClient, String appId) {
        try {
            Set<String> topics = adminClient.listTopics().names().get();
            return topics.stream()
                .filter(topic -> topic.startsWith(appId + "-"))
                .filter(topic -> topic.endsWith("-changelog") || topic.endsWith("-repartition"))
                .collect(Collectors.toSet());
        } catch (InterruptedException | ExecutionException e) {
            throw new RuntimeException(e);
        }
    }

    /**
     * Resets offsets for two topics and verifies the results.
     *
     * @param adminClient The admin client used to read committed offsets.
     * @param args The command-line arguments for resetting offsets.
     * @param appId The application ID for the Kafka Streams application.
     * @param topic1 The first topic for which offsets will be reset.
     * @param topic2 The second topic for which offsets will be reset.
     * @param expectedOffset The expected offset value after the reset.
     * @param expectedCommittedOffset The expected committed offset value after the reset.
     */
    private void resetOffsetsAndAssert(Admin adminClient,
                                       String[] args,
                                       String appId,
                                       String topic1,
                                       String topic2,
                                       long expectedOffset,
                                       long expectedCommittedOffset) throws ExecutionException, InterruptedException {
        Map<String, Map<TopicPartition, Long>> resetOffsetsResultByGroup;
        Map<String, Map<TopicPartition, Long>> expectedResetResults = Map.of(
            appId, Map.of(
                new TopicPartition(topic1, 0), expectedOffset,
                new TopicPartition(topic2, 0), expectedOffset,
                new TopicPartition(topic1, 1), expectedOffset,
                new TopicPartition(topic2, 1), expectedOffset
            )
        );

        try (StreamsGroupCommand.StreamsGroupService service = getStreamsGroupService(args)) {
            resetOffsetsResultByGroup = convertOffsetsToLong(service.resetOffsets());
        }
        // assert that the reset offsets are as expected
        assertEquals(expectedResetResults, resetOffsetsResultByGroup);
        assertEquals(expectedResetResults.size(), resetOffsetsResultByGroup.size());
        // assert that the committed offsets are as expected
        assertCommittedOffsets(adminClient, appId, topic1, topic2, expectedCommittedOffset);
    }

    /**
     * Resets offsets for the specified topics and verifies the results.
     *
     * @param adminClient The admin client used to read committed offsets.
     * @param args The command-line arguments for resetting offsets.
     * @param appId The application ID for the Kafka Streams application.
     * @param topics The list of topics for which offsets will be reset.
     * @param expectedOffsets A map of expected offsets for each topic partition after the reset.
     * @param expectedCommittedOffsets A map of expected committed offsets for each topic partition after the reset.
     */
    private void resetOffsetsAndAssert(Admin adminClient,
                                       String[] args,
                                       String appId,
                                       List<String> topics,
                                       Map<TopicPartition, Long> expectedOffsets,
                                       Map<TopicPartition, Long> expectedCommittedOffsets) throws ExecutionException, InterruptedException {
        Map<TopicPartition, Long> resetOffsetsResult;

        try (StreamsGroupCommand.StreamsGroupService service = getStreamsGroupService(args)) {
            resetOffsetsResult = convertOffsetsToLong(service.resetOffsets()).get(appId);
        }
        // assert that the reset offsets are as expected
        assertEquals(expectedOffsets, resetOffsetsResult);
        assertEquals(expectedOffsets.size(), resetOffsetsResult.size());
        // assert that the committed offsets are as expected
        assertEquals(expectedCommittedOffsets, committedOffsets(adminClient, topics, appId));
    }

    private void resetOffsetsAndAssertForDryRunAndExecute(Admin adminClient,
                                                          String[] args,
                                                          String appId,
                                                          String topic,
                                                          long expectedOffset,
                                                          long expectedCommittedOffset,
                                                          int... partitions) throws ExecutionException, InterruptedException {
        resetOffsetsAndAssert(adminClient, addTo(args, "--dry-run"), appId, topic,  expectedOffset, expectedCommittedOffset, partitions);
        resetOffsetsAndAssert(adminClient, addTo(args, "--execute"), appId, topic, expectedOffset, expectedOffset, partitions);
    }

    private void resetOffsetsAndAssertForDryRunAndExecute(Admin adminClient,
                                       String[] args,
                                       String appId,
                                       String topic1,
                                       String topic2,
                                       long expectedOffset,
                                       long expectedCommittedOffset) throws ExecutionException, InterruptedException {
        resetOffsetsAndAssert(adminClient, addTo(args, "--dry-run"), appId, topic1, topic2, expectedOffset, expectedCommittedOffset);
        resetOffsetsAndAssert(adminClient, addTo(args, "--execute"), appId, topic1, topic2, expectedOffset, expectedOffset);
    }

    private Map<TopicPartition, Long> committedOffsets(Admin adminClient,
                                                       List<String> topics,
                                                       String group) throws ExecutionException, InterruptedException {
        return adminClient.listConsumerGroupOffsets(group)
            .all().get()
            .get(group).entrySet()
            .stream()
            .filter(e -> topics.contains(e.getKey().topic()))
            .collect(toMap(Map.Entry::getKey, e -> e.getValue().offset()));
    }

    private static Map<String, Map<TopicPartition, Long>> convertOffsetsToLong(Map<String, Map<TopicPartition, OffsetAndMetadata>> map) {
        return map.entrySet()
            .stream()
            .collect(toMap(Map.Entry::getKey, e -> e.getValue().entrySet()
                .stream()
                .collect(toMap(Map.Entry::getKey, e1 -> e1.getValue().offset()))));
    }

    private Map<TopicPartition, Long> toOffsetMap(Map<TopicPartition, OffsetAndMetadata> map) {
        return map.entrySet()
            .stream()
            .collect(toMap(Map.Entry::getKey, e -> e.getValue().offset()));
    }

    private StreamsGroupCommand.StreamsGroupService getStreamsGroupService(String[] args) {
        StreamsGroupCommandOptions opts = StreamsGroupCommandOptions.fromArgs(args);
        return new StreamsGroupCommand.StreamsGroupService(
            opts,
            Map.of(AdminClientConfig.RETRIES_CONFIG, Integer.toString(Integer.MAX_VALUE))
        );
    }

    private void writeContentToFile(File file, String content) throws IOException {
        try (BufferedWriter bw = new BufferedWriter(new FileWriter(file))) {
            bw.write(content);
        }
    }

    private String[] addTo(String[] args, String... extra) {
        List<String> res = new ArrayList<>(List.of(args));
        res.addAll(List.of(extra));
        return res.toArray(new String[0]);
    }

    private String generateRandomTopic() {
        return TOPIC_PREFIX + TestUtils.randomString(10);
    }

    private String generateRandomAppId() {
        return APP_ID_PREFIX + TestUtils.randomString(10);
    }

    /**
     * Produces messages to two partitions of the specified topics and consumes them.
     *
     * @param cluster The cluster to run against.
     * @param appId The application ID for the Kafka Streams application.
     * @param topic1 The first topic to produce and consume messages from.
     * @param topic2 The second topic to produce and consume messages from.
     * @param numOfCommittedMessages The number of committed messages to process before shutting down.
     */
    private void produceConsumeShutdown(ClusterInstance cluster, String appId, String topic1, String topic2, long numOfCommittedMessages) throws Exception {
        cluster.createTopic(topic1, 2, (short) 1);
        cluster.createTopic(topic2, 2, (short) 1);

        final StreamsBuilder builder = new StreamsBuilder();

        final KStream<String, String> inputStream1 = builder.stream(topic1);
        final KStream<String, String> inputStream2 = builder.stream(topic2);

        final AtomicInteger recordCount = new AtomicInteger(0);

        final KTable<String, String> valueCounts = inputStream1.merge(inputStream2)
            // Explicit repartition step with a custom internal topic name
            .groupBy((key, value) -> key, Grouped.with(Serdes.String(), Serdes.String()))
            .aggregate(
                () -> "()",
                (key, value, aggregate) -> aggregate + ",(" + key + ": " + value + ")",
                Materialized.as("aggregated_value"));

        valueCounts.toStream().peek((key, value) -> {
            if (recordCount.incrementAndGet() > numOfCommittedMessages) {
                throw new IllegalStateException("Crash on the " + numOfCommittedMessages + " record");
            }
        });


        final KafkaStreams streams = StreamsGroupCommandTestUtils.getStartedStreams(createStreamsConfig(cluster.bootstrapServers(), appId), builder, true);

        produceMessagesOnTwoPartitions(cluster, RECORD_TOTAL, topic1);
        produceMessagesOnTwoPartitions(cluster, RECORD_TOTAL, topic2);


        TestUtils.waitForCondition(() -> streams.state().equals(KafkaStreams.State.RUNNING),
                () -> "Expected RUNNING state but streams is on " + streams.state());


        try {
            TestUtils.waitForCondition(() -> recordCount.get() == numOfCommittedMessages,
                    () -> "Expected " + numOfCommittedMessages + " records processed but only got " + recordCount.get());
        } catch (final Exception e) {
            e.printStackTrace();
        } finally {
            assertEquals(numOfCommittedMessages, recordCount.get(), "Expected " + numOfCommittedMessages + " records processed but only got " + recordCount.get());
            streams.close();
        }
    }

    /**
     * Produces messages to two partitions of the specified topic.
     *
     * @param cluster The cluster to run against.
     * @param numOfMessages The number of messages to produce for each partition.
     * @param topic The topic to which the messages will be produced.
     */
    private static void produceMessagesOnTwoPartitions(final ClusterInstance cluster, final int numOfMessages, final String topic) {
        // partition 0
        List<KeyValueTimestamp<String, String>> data = new ArrayList<>(numOfMessages);
        for (long v = 0; v < numOfMessages; ++v) {
            data.add(new KeyValueTimestamp<>(v + "0" + topic, v + "0", System.currentTimeMillis()));
        }

        StreamsGroupCommandTestUtils.produce(cluster, topic, Optional.of(0), data);

        // partition 1
        data = new ArrayList<>(numOfMessages);
        for (long v = 0; v < 10; ++v) {
            data.add(new KeyValueTimestamp<>(v + "1" + topic, v + "1", System.currentTimeMillis()));
        }

        StreamsGroupCommandTestUtils.produce(cluster, topic, Optional.of(1), data);
    }
}
