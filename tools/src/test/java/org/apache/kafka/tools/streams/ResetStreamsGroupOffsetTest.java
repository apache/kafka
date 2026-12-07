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
import org.apache.kafka.clients.admin.DeleteTopicsOptions;
import org.apache.kafka.clients.admin.DeleteTopicsResult;
import org.apache.kafka.clients.admin.DescribeStreamsGroupsOptions;
import org.apache.kafka.clients.admin.ListShareGroupOffsetsSpec;
import org.apache.kafka.clients.admin.ListStreamsGroupOffsetsSpec;
import org.apache.kafka.clients.admin.NewPartitions;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.GroupState;
import org.apache.kafka.common.GroupType;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.apache.kafka.common.internals.KafkaFutureImpl;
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
import org.mockito.MockedStatic;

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
import static org.apache.kafka.coordinator.share.ShareCoordinatorConfig.STATE_TOPIC_MIN_ISR_CONFIG;
import static org.apache.kafka.coordinator.share.ShareCoordinatorConfig.STATE_TOPIC_NUM_PARTITIONS_CONFIG;
import static org.apache.kafka.coordinator.share.ShareCoordinatorConfig.STATE_TOPIC_REPLICATION_FACTOR_CONFIG;
import static org.apache.kafka.coordinator.transaction.TransactionLogConfig.TRANSACTIONS_TOPIC_MIN_ISR_CONFIG;
import static org.apache.kafka.coordinator.transaction.TransactionLogConfig.TRANSACTIONS_TOPIC_PARTITIONS_CONFIG;
import static org.apache.kafka.coordinator.transaction.TransactionLogConfig.TRANSACTIONS_TOPIC_REPLICATION_FACTOR_CONFIG;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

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

    @ClusterTest
    public void testImportBeforeFirstStartChecksSelectedPartitions(ClusterInstance cluster) throws Exception {
        String group = generateRandomAppId();
        String topic = generateRandomTopic();
        cluster.createTopic(topic, 2, (short) 1);
        File file = TestUtils.tempFile("reset-selected-partitions", ".csv");
        writeContentToFile(file, topic + ",0,0\n" + topic + ",1,0\n");
        String[] args = {"--bootstrap-server", cluster.bootstrapServers(), "--reset-offsets", "--group", group,
            "--from-file", file.getCanonicalPath(), "--input-topic", topic + ":0"};
        try (Admin admin = cluster.admin()) {
            for (String mode : List.of("--dry-run", "--execute")) {
                Map.Entry<String, String> output = ToolsTestUtils.grabConsoleOutputAndError(() ->
                    assertEquals(1, StreamsGroupCommand.execute(addTo(args, mode, "--export"))));
                assertTrue(output.getKey().isBlank());
                assertTrue(output.getValue().contains("outside the selected inputs for group '" + group + "'"));
                assertEquals(Map.of(), committedOffsets(admin, List.of(topic), group));
            }
            writeContentToFile(file, topic + ",0,0\n");
            assertEquals(0, StreamsGroupCommand.execute(addTo(args, "--execute")));
            assertEquals(Map.of(new TopicPartition(topic, 0), 0L), committedOffsets(admin, List.of(topic), group));
        }
    }

    @ClusterTest
    public void testMalformedImportBeforeFirstStartDoesNotCommit(ClusterInstance cluster) throws Exception {
        String group = generateRandomAppId() + ",quoted";
        String topic = "123";
        cluster.createTopic(topic, 1, (short) 1);
        File file = TestUtils.tempFile("malformed-reset", ".csv");
        String[] args = {"--bootstrap-server", cluster.bootstrapServers(), "--reset-offsets", "--group", group,
            "--from-file", file.getCanonicalPath(), "--input-topic", topic, "--export"};
        String groupedPrefix = "\"" + group + "\"," + topic;
        try (Admin admin = cluster.admin()) {
            for (String row : List.of(topic + ",0", topic + ",0,", topic + ",,0", topic + ",0,\"\"",
                "\"" + group + "\",input,0", groupedPrefix + ",0,", groupedPrefix + ",,0", groupedPrefix + ",0,\"\"",
                ",0,0", "\"\",0,0")) {
                writeContentToFile(file, row + "\n");
                for (String mode : List.of("--dry-run", "--execute")) {
                    Map.Entry<String, String> output = ToolsTestUtils.grabConsoleOutputAndError(() ->
                        assertEquals(1, StreamsGroupCommand.execute(addTo(args, mode)), row));
                    assertTrue(output.getKey().isBlank());
                    assertTrue(output.getValue().contains("Invalid Streams offset reset CSV at row 1"));
                    assertEquals(Map.of(), committedOffsets(admin, List.of(topic), group));
                }
            }

            for (String row : List.of("\"" + topic + "\",\"0\",\"0\"", groupedPrefix + ",\"0\",\"0\"")) {
                writeContentToFile(file, row + "\n");
                assertEquals(0, StreamsGroupCommand.execute(addTo(args, "--dry-run")), row);
            }
            assertEquals(0, StreamsGroupCommand.execute(addTo(args, "--execute")));
            assertEquals(Map.of(new TopicPartition(topic, 0), 0L), committedOffsets(admin, List.of(topic), group));
        }
    }

    @ClusterTest
    public void testMalformedLaterCsvRowPreventsBatchReset(ClusterInstance cluster) throws Exception {
        String ready = generateRandomAppId();
        String bad = generateRandomAppId();
        String topic = generateRandomTopic();
        cluster.createTopic(topic, 1, (short) 1);
        File file = TestUtils.tempFile("malformed-batch-reset", ".csv");
        String readyRow = ready + "," + topic + ",0,0";
        String badRow = bad + "," + topic + ",0,";
        String[] args = {"--bootstrap-server", cluster.bootstrapServers(), "--reset-offsets", "--group", ready,
            "--group", bad, "--from-file", file.getCanonicalPath(), "--input-topic", topic, "--export", "--execute"};
        try (Admin admin = cluster.admin()) {
            for (String invalidRow : List.of(badRow, badRow + "invalid", readyRow + "\r" + badRow,
                "," + topic + ",0,0", "\"\"," + topic + ",0,0", bad + ",,0,0", bad + ",\"\",0,0")) {
                writeContentToFile(file, readyRow + "\r\n" + invalidRow + "\r\n");
                Map.Entry<String, String> output = ToolsTestUtils.grabConsoleOutputAndError(() ->
                    assertEquals(1, StreamsGroupCommand.execute(args)));
                assertTrue(output.getKey().isBlank());
                assertTrue(output.getValue().contains("Invalid Streams offset reset CSV at row 2"));
                assertEquals(Map.of(), committedOffsets(admin, List.of(topic), ready));
                assertEquals(Map.of(), committedOffsets(admin, List.of(topic), bad));
            }
        }
    }

    @Test
    public void testResetWithUnrecognizedOption() {
        String[] args = new String[]{"--unrecognized-option", "--bootstrap-server", "localhost:9092", "--reset-offsets", "--all-groups", "--all-input-topics", "--to-offset", "5"};
        assertThrows(OptionException.class, () -> getStreamsGroupService(args));
    }

    @Test
    public void testResetOffsetsWithoutGroupOption() {
        final String[] args = new String[]{"--bootstrap-server", "localhost:9092", "--reset-offsets", "--dry-run", "--all-input-topics", "--to-offset", "5"};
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

            File file = TestUtils.tempFile("reset-input", ".csv");
            writeContentToFile(file, topic + ",0,0\n");
            String[] importArgs = {
                "--bootstrap-server", cluster.bootstrapServers(), "--reset-offsets", "--group", appId,
                "--input-topic", unrelatedTopic, "--from-file", file.getCanonicalPath(), "--dry-run"
            };
            assertEquals(1, StreamsGroupCommand.execute(importArgs));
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
            resetOffsetsAndAssert(admin, addTo(args, "--from-file", file.getCanonicalPath()), appId, List.of(topic),
                Map.of(firstPartition, 5L), originalOffsets);
            resetOffsetsAndAssert(admin, addTo(args, "--shift-by", "-1"), appId, List.of(topic),
                Map.of(firstPartition, RECORD_TOTAL - 1L, secondPartition, RECORD_TOTAL - 1L), originalOffsets);
        }
    }

    @ClusterTest
    public void testBatchResetAfterSourceDeletion(ClusterInstance cluster) throws Exception {
        String prefix = generateRandomAppId();
        String ready = prefix + "Aa";
        String affected = prefix + "BB";
        String first = generateRandomTopic();
        String second = generateRandomTopic();
        String remaining = generateRandomTopic();
        String deleted = generateRandomTopic();
        produceConsumeShutdown(cluster, ready, first, second, RECORD_TOTAL * 4);
        produceConsumeShutdown(cluster, affected, remaining, deleted, RECORD_TOTAL * 4);
        try (Admin admin = cluster.admin()) {
            admin.deleteTopics(List.of(deleted)).all().get();
            cluster.waitTopicDeletion(deleted);
            TestUtils.waitForCondition(() -> committedOffsets(admin, List.of(deleted), affected).isEmpty(),
                "Waiting for offsets of the deleted source to be removed");
            for (List<String> groups : List.of(List.of(ready, affected), List.of(affected, ready))) {
                resetForNextTest(admin, ready, RECORD_TOTAL, first, second);
                resetForNextTest(admin, affected, RECORD_TOTAL, remaining);
                for (String mode : List.of("--dry-run", "--execute")) {
                    String[] args = {"--bootstrap-server", cluster.bootstrapServers(), "--reset-offsets", "--group", groups.get(0),
                        "--group", groups.get(1), "--all-input-topics", "--to-earliest", mode};
                    String output = ToolsTestUtils.captureStandardOut(() -> assertEquals(0, StreamsGroupCommand.execute(args)));
                    List<String> rows = output.strip().lines().skip(1).map(line -> line.trim().replaceAll("\\s+", " ")).sorted().toList();
                    List<String> expected = List.of(ready + " " + first, ready + " " + second, affected + " " + remaining).stream()
                        .flatMap(row -> List.of(row + " 0 0", row + " 1 0").stream()).sorted().toList();
                    assertEquals(expected, rows);
                    long offset = mode.equals("--execute") ? 0L : RECORD_TOTAL;
                    assertEquals(Map.of(new TopicPartition(first, 0), offset, new TopicPartition(first, 1), offset,
                        new TopicPartition(second, 0), offset, new TopicPartition(second, 1), offset),
                        committedOffsets(admin, List.of(first, second), ready));
                    assertEquals(Map.of(new TopicPartition(remaining, 0), offset, new TopicPartition(remaining, 1), offset),
                        committedOffsets(admin, List.of(remaining, deleted), affected));
                }
            }
        }
    }

    @ClusterTest
    public void testBatchImportWithMissingPartition(ClusterInstance cluster) throws Exception {
        String prefix = generateRandomAppId();
        String ready = prefix + "Aa";
        String bad = prefix + "BB";
        String topic = generateRandomTopic();
        produceConsumeShutdown(cluster, ready, topic, generateRandomTopic(), RECORD_TOTAL * 4);
        String second = generateRandomTopic();
        produceConsumeShutdown(cluster, bad, second, generateRandomTopic(), RECORD_TOTAL * 4);
        try (Admin admin = cluster.admin()) {
            for (boolean reverse : List.of(false, true)) {
                for (String mode : List.of("--dry-run", "--execute")) {
                    resetForNextTest(admin, ready, RECORD_TOTAL, topic);
                    resetForNextTest(admin, bad, RECORD_TOTAL, second);
                    File file = TestUtils.tempFile("mixed", ".csv");
                    String ok = ready + "," + topic + ",0,5\n";
                    String invalid = bad + "," + second + ",99,5\n";
                    writeContentToFile(file, reverse ? invalid + ok : ok + invalid);
                    File config = TestUtils.tempFile("admin", ".properties");
                    writeContentToFile(config, "default.api.timeout.ms=3000\nrequest.timeout.ms=2000\n");
                    String[] args = {"--bootstrap-server", cluster.bootstrapServers(), "--command-config", config.getCanonicalPath(), "--timeout", "3000", "--reset-offsets", "--group", reverse ? bad : ready,
                        "--group", reverse ? ready : bad, "--from-file", file.getCanonicalPath(), "--export", mode};
                    Map.Entry<String, String> output = ToolsTestUtils.grabConsoleOutputAndError(
                        () -> assertEquals(1, StreamsGroupCommand.execute(args)));
                    assertEquals(List.of("\"" + ready + "\"," + topic + ",0,5"), output.getKey().strip().lines().toList());
                    assertTrue(output.getValue().contains("Cannot reset offsets for group '" + bad + "'"));
                    long expected = mode.equals("--execute") ? 5L : RECORD_TOTAL;
                    assertEquals(Map.of(new TopicPartition(topic, 0), expected, new TopicPartition(topic, 1), (long) RECORD_TOTAL),
                        committedOffsets(admin, List.of(topic), ready));
                    assertEquals(Map.of(new TopicPartition(second, 0), (long) RECORD_TOTAL, new TopicPartition(second, 1), (long) RECORD_TOTAL),
                        committedOffsets(admin, List.of(second), bad));
                }
            }
        }
    }

    @ClusterTest
    public void testExportWhenCsvOmitsGroup(ClusterInstance cluster) throws Exception {
        String group = generateRandomAppId();
        String missing = generateRandomAppId();
        String topic = generateRandomTopic();
        cluster.createTopic(topic, 1, (short) 1);
        File file = TestUtils.tempFile("one-group", ".csv");
        writeContentToFile(file, group + "," + topic + ",0,0\n");
        String[] args = {"--bootstrap-server", cluster.bootstrapServers(), "--reset-offsets", "--group", group,
            "--group", missing, "--from-file", file.getCanonicalPath(), "--dry-run", "--export"};
        Map.Entry<String, String> output = ToolsTestUtils.grabConsoleOutputAndError(() -> assertEquals(1, StreamsGroupCommand.execute(args)));
        assertExportCanBeImported(cluster, group, topic, output.getKey());
        assertTrue(output.getValue().contains("No reset plan for group " + missing));
    }

    @ClusterTest
    public void testExportTimestampForEmptyPartition(ClusterInstance cluster) throws Exception {
        String group = generateRandomAppId();
        String topic = generateRandomTopic();
        cluster.createTopic(topic, 1, (short) 1);
        String[] args = {"--bootstrap-server", cluster.bootstrapServers(), "--reset-offsets", "--group", group,
            "--input-topic", topic, "--to-datetime", "2030-01-01T00:00:00.000", "--dry-run", "--export"};
        Map.Entry<String, String> output = ToolsTestUtils.grabConsoleOutputAndError(() -> assertEquals(0, StreamsGroupCommand.execute(args)));
        assertExportCanBeImported(cluster, group, topic, output.getKey());
        assertTrue(output.getValue().contains("Falling back to latest known offset"));
    }

    private void assertExportCanBeImported(ClusterInstance cluster, String group, String topic, String csv) throws Exception {
        File file = TestUtils.tempFile("exported-offsets", ".csv");
        writeContentToFile(file, csv);
        String[] args = {"--bootstrap-server", cluster.bootstrapServers(), "--reset-offsets", "--group", group,
            "--from-file", file.getCanonicalPath(), "--execute"};
        assertEquals(0, StreamsGroupCommand.execute(args));
        try (Admin admin = cluster.admin()) {
            assertEquals(Map.of(new TopicPartition(topic, 0), 0L), committedOffsets(admin, List.of(topic), group));
        }
    }

    @ClusterTest(serverProperties = {
        @ClusterConfigProperty(key = STATE_TOPIC_REPLICATION_FACTOR_CONFIG, value = "1"),
        @ClusterConfigProperty(key = STATE_TOPIC_MIN_ISR_CONFIG, value = "1"),
        @ClusterConfigProperty(key = STATE_TOPIC_NUM_PARTITIONS_CONFIG, value = "1")
    })
    public void testBatchResetRejectsShareGroup(ClusterInstance cluster) throws Exception {
        String topic = generateRandomTopic();
        cluster.createTopic(topic, 1, (short) 1);
        TopicPartition partition = new TopicPartition(topic, 0);
        try (Admin admin = cluster.admin()) {
            for (boolean shareFirst : List.of(true, false)) {
                String prefix = generateRandomAppId();
                String share = prefix + "Aa";
                String ready = prefix + "BB";
                admin.alterShareGroupOffsets(share, Map.of(partition, 1L)).all().get();
                String[] args = {"--bootstrap-server", cluster.bootstrapServers(), "--reset-offsets", "--group",
                    shareFirst ? share : ready, "--group", shareFirst ? ready : share, "--input-topic", topic, "--to-earliest", "--export"};
                for (String mode : List.of("--dry-run", "--execute")) {
                    Map.Entry<String, String> output = ToolsTestUtils.grabConsoleOutputAndError(() ->
                        assertEquals(1, StreamsGroupCommand.execute(addTo(args, mode))));
                    assertTrue(output.getValue().contains("Group '" + share + "' is not a streams group."), output.getValue());
                    assertEquals(List.of("\"" + ready + "\"," + topic + ",0,0"), output.getKey().strip().lines().toList());
                    assertEquals(mode.equals("--execute") ? Map.of(partition, 0L) : Map.of(), committedOffsets(admin, List.of(topic), ready));
                    assertEquals(1L, admin.listShareGroupOffsets(Map.of(share, new ListShareGroupOffsetsSpec().topicPartitions(List.of(partition))))
                        .partitionsToOffsetInfo(share).get().get(partition).startOffset());
                }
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
            assertEquals(1, StreamsGroupCommand.execute(addTo(args, "--to-earliest", "--dry-run")));
            assertEquals(1, StreamsGroupCommand.execute(addTo(args, "--to-earliest", "--execute")));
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
        }
    }

    @ClusterTest
    public void testCsvPlanRejectsNonSourceTopic(ClusterInstance cluster) throws Exception {
        String appId = generateRandomAppId();
        String source = generateRandomTopic();
        String foreign = generateRandomTopic();
        produceConsumeShutdown(cluster, appId, source, generateRandomTopic(), RECORD_TOTAL * 4);
        cluster.createTopic(foreign, 1, (short) 1);
        File file = TestUtils.tempFile("reset-foreign-source", ".csv");
        writeContentToFile(file, source + ",0,0\n" + foreign + ",0,0\n");
        String[] args = {"--bootstrap-server", cluster.bootstrapServers(), "--reset-offsets",
            "--group", appId, "--from-file", file.getCanonicalPath(), "--dry-run"};
        assertEquals(1, StreamsGroupCommand.execute(addTo(args, "--input-topic", source)));
        assertEquals(1, StreamsGroupCommand.execute(args));
        try (Admin admin = cluster.admin()) {
            List<String> topics = List.of(source, foreign);
            Map<TopicPartition, Long> originalOffsets = committedOffsets(admin, topics, appId);
            Set<String> internalTopics = getInternalTopics(admin, appId);
            assertFalse(internalTopics.isEmpty());
            String[] executeArgs = {"--bootstrap-server", cluster.bootstrapServers(), "--reset-offsets",
                "--group", appId, "--from-file", file.getCanonicalPath(), "--execute", "--delete-all-internal-topics"};
            Admin commandAdmin = spy(cluster.admin());
            try (MockedStatic<Admin> factory = mockStatic(Admin.class)) {
                factory.when(() -> Admin.create(any(Properties.class))).thenReturn(commandAdmin);
                assertEquals(1, StreamsGroupCommand.execute(executeArgs));
                verify(commandAdmin).describeStreamsGroups(eq(List.of(appId)), any(DescribeStreamsGroupsOptions.class));
                verify(commandAdmin, never()).deleteTopics(anyCollection(), any(DeleteTopicsOptions.class));
            }
            assertEquals(originalOffsets, committedOffsets(admin, topics, appId));
            assertEquals(internalTopics, getInternalTopics(admin, appId));
        }
    }

    @ClusterTest
    public void testImportForExistingGroupChecksSelectedPartitions(ClusterInstance cluster) throws Exception {
        String appId = generateRandomAppId();
        String topic = generateRandomTopic();
        produceConsumeShutdown(cluster, appId, topic, generateRandomTopic(), RECORD_TOTAL * 4);
        File file = TestUtils.tempFile("reset-selected-partitions", ".csv");
        String[] args = {"--bootstrap-server", cluster.bootstrapServers(), "--reset-offsets", "--group", appId,
            "--from-file", file.getCanonicalPath(), "--input-topic", topic + ":0"};
        TopicPartition selected = new TopicPartition(topic, 0);
        TopicPartition unselected = new TopicPartition(topic, 1);

        try (Admin admin = cluster.admin()) {
            Map<TopicPartition, Long> originalOffsets = Map.of(selected, (long) RECORD_TOTAL, unselected, (long) RECORD_TOTAL);
            writeContentToFile(file, topic + ",0,0\n" + topic + ",1,0\n");
            for (String mode : List.of("--dry-run", "--execute")) {
                Map.Entry<String, String> output = ToolsTestUtils.grabConsoleOutputAndError(() ->
                    assertEquals(1, StreamsGroupCommand.execute(addTo(args, mode, "--export"))));
                assertTrue(output.getKey().isBlank());
                assertTrue(output.getValue().contains("outside the selected inputs for group '" + appId + "'"));
                assertEquals(originalOffsets, committedOffsets(admin, List.of(topic), appId));
            }
            writeContentToFile(file, topic + ",0,0\n");
            assertEquals(0, StreamsGroupCommand.execute(addTo(args, "--execute")));
            assertEquals(Map.of(selected, 0L, unselected, (long) RECORD_TOTAL), committedOffsets(admin, List.of(topic), appId));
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
    public void testResetReportsInternalTopicDeletionFailure(ClusterInstance cluster) throws Exception {
        String appId = generateRandomAppId();
        String source = generateRandomTopic();
        produceConsumeShutdown(cluster, appId, source, generateRandomTopic(), RECORD_TOTAL * 4);
        String internalTopic = appId + "-aggregated_value-changelog";
        String[] args = {"--bootstrap-server", cluster.bootstrapServers(), "--reset-offsets", "--group", appId,
            "--input-topic", source, "--to-earliest", "--execute", "--delete-internal-topic", internalTopic};
        try (Admin admin = cluster.admin()) {
            assertTrue(getInternalTopics(admin, appId).contains(internalTopic));
            DeleteTopicsResult deletion = mock(DeleteTopicsResult.class);
            KafkaFutureImpl<Void> failedDeletion = new KafkaFutureImpl<>();
            failedDeletion.completeExceptionally(new UnknownTopicOrPartitionException("Topic no longer exists"));
            when(deletion.all()).thenReturn(failedDeletion);

            Admin commandAdmin = spy(cluster.admin());
            doReturn(deletion).when(commandAdmin).deleteTopics(eq(List.of(internalTopic)), any(DeleteTopicsOptions.class));
            Map.Entry<String, String> output;
            try (MockedStatic<Admin> factory = mockStatic(Admin.class)) {
                factory.when(() -> Admin.create(any(Properties.class))).thenReturn(commandAdmin);
                output = ToolsTestUtils.grabConsoleOutputAndError(() ->
                    assertEquals(1, StreamsGroupCommand.execute(addTo(args, "--export"))));
                verify(commandAdmin).deleteTopics(eq(List.of(internalTopic)), any(DeleteTopicsOptions.class));
            }
            Map<TopicPartition, Long> expected = Map.of(new TopicPartition(source, 0), 0L, new TopicPartition(source, 1), 0L);
            assertEquals(expected, committedOffsets(admin, List.of(source), appId));
            assertTrue(output.getValue().contains("failed because the topics do not exist"));
            File file = TestUtils.tempFile("reset-after-deletion-failure", ".csv");
            writeContentToFile(file, output.getKey());
            String[] importArgs = {"--bootstrap-server", cluster.bootstrapServers(), "--reset-offsets", "--group", appId,
                "--from-file", file.getCanonicalPath(), "--dry-run"};
            try (StreamsGroupCommand.StreamsGroupService service = getStreamsGroupService(importArgs)) {
                assertEquals(expected, toOffsetMap(service.resetOffsets().offsets().get(appId)));
            }
        }
    }

    @ClusterTest
    public void testResetInputTopicBeforeGroupStarts(ClusterInstance cluster) throws Exception {
        assertResetBeforeGroupStarts(cluster, new String[]{"--to-earliest"}, 0, 0L);
    }

    @ClusterTest
    public void testResetInputTopicToCurrentBeforeGroupStarts(ClusterInstance cluster) throws Exception {
        assertResetBeforeGroupStarts(cluster, new String[]{"--to-current"}, 0, 1L);
    }

    @ClusterTest
    public void testShiftInputTopicBeforeGroupStarts(ClusterInstance cluster) throws Exception {
        assertResetBeforeGroupStarts(cluster, new String[]{"--shift-by", "1"}, 1, null);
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
        assertEquals(exitCode, StreamsGroupCommand.execute(addTo(args, resetOption)));
        try (Admin admin = cluster.admin()) {
            Map<TopicPartition, Long> expected = expectedOffset == null ? Map.of() : Map.of(new TopicPartition(topic, 0), expectedOffset);
            assertEquals(expected, committedOffsets(admin, List.of(topic), appId));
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
                "--from-file", file.getCanonicalPath(), "--dry-run"
            };
            assertEquals(1, StreamsGroupCommand.execute(args));
            assertEquals(Map.of(partition, 1L), committedOffsets(admin, List.of(topic), groupId));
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
    public void testShiftReportsPartialFailure(ClusterInstance cluster) throws Exception {
        String topic = generateRandomTopic();
        String prefix = generateRandomAppId();
        // Colliding group ID hashes exercise both traversal orders in the Admin result map.
        String missing = prefix + "Aa";
        String ready = prefix + "BB";
        cluster.createTopic(topic, 1, (short) 1);
        for (String group : List.of(missing, ready)) {
            StreamsBuilder builder = new StreamsBuilder();
            builder.stream(topic).foreach((key, value) -> { });
            try (KafkaStreams streams = StreamsGroupCommandTestUtils.getStartedStreams(createStreamsConfig(cluster.bootstrapServers(), group), builder, true)) {
                TestUtils.waitForCondition(() -> streams.state() == KafkaStreams.State.RUNNING, "Waiting for " + group);
            }
        }

        TopicPartition partition = new TopicPartition(topic, 1);
        try (Admin admin = cluster.admin()) {
            admin.createPartitions(Map.of(topic, NewPartitions.increaseTo(2))).all().get();
            cluster.waitTopicCreation(topic, 2);
            StreamsGroupCommandTestUtils.produce(cluster, topic, Optional.of(1),
                List.of(new KeyValueTimestamp<>("a", "a", 0), new KeyValueTimestamp<>("b", "b", 1)));
            for (List<String> order : List.of(List.of(missing, ready), List.of(ready, missing))) {
                for (String mode : List.of("--dry-run", "--execute")) {
                    admin.alterStreamsGroupOffsets(ready, Map.of(partition, new OffsetAndMetadata(2))).all().get();
                    String[] args = {"--bootstrap-server", cluster.bootstrapServers(), "--reset-offsets",
                        "--group", order.get(0), "--group", order.get(1), "--input-topic", topic + ":1", "--shift-by", "-1", mode};
                    Map.Entry<String, String> output = ToolsTestUtils.grabConsoleOutputAndError(() ->
                        assertEquals(1, StreamsGroupCommand.execute(args)));
                    assertTrue(output.getValue().contains(missing) && output.getValue().contains("no current committed offset"), output.getValue());
                    List<String> rows = output.getKey().lines()
                        .filter(line -> line.startsWith(missing) || line.startsWith(ready))
                        .map(line -> line.trim().replaceAll("\\s+", " "))
                        .toList();
                    assertEquals(List.of(ready + " " + topic + " 1 1"), rows);
                    assertEquals(mode.equals("--execute") ? 1L : 2L, committedOffsets(admin, List.of(topic), ready).get(partition));
                    assertFalse(committedOffsets(admin, List.of(topic), missing).containsKey(partition));

                    if (mode.equals("--dry-run")) {
                        String csv = ToolsTestUtils.captureStandardOut(() ->
                            assertEquals(1, StreamsGroupCommand.execute(addTo(args, "--export"))));
                        assertEquals(1, csv.strip().lines().count());
                        File file = TestUtils.tempFile("shift-plan", ".csv");
                        writeContentToFile(file, csv);
                        String[] importArgs = {"--bootstrap-server", cluster.bootstrapServers(), "--reset-offsets",
                            "--group", ready, "--from-file", file.getCanonicalPath(), "--dry-run"};
                        try (StreamsGroupCommand.StreamsGroupService service = getStreamsGroupService(importArgs)) {
                            assertEquals(Map.of(partition, 1L), toOffsetMap(service.resetOffsets().offsets().get(ready)));
                        }
                    }
                }
            }
        }
    }

    @ClusterTest
    public void testShiftAllInputsWithMissingGroup(ClusterInstance cluster) throws Exception {
        String prefix = generateRandomAppId();
        String ready = prefix + "Aa";
        String missing = prefix + "BB";
        String topic = generateRandomTopic();
        cluster.createTopic(topic, 1, (short) 1);
        StreamsBuilder builder = new StreamsBuilder();
        builder.stream(topic).foreach((key, value) -> { });
        try (KafkaStreams streams = StreamsGroupCommandTestUtils.getStartedStreams(createStreamsConfig(cluster.bootstrapServers(), ready), builder, true)) {
            TestUtils.waitForCondition(() -> streams.state() == KafkaStreams.State.RUNNING, "Waiting for " + ready);
        }
        StreamsGroupCommandTestUtils.produce(cluster, topic, Optional.of(0),
            List.of(new KeyValueTimestamp<>("a", "a", 0), new KeyValueTimestamp<>("b", "b", 1)));
        TopicPartition partition = new TopicPartition(topic, 0);
        try (Admin admin = cluster.admin()) {
            for (List<String> order : List.of(List.of(missing, ready), List.of(ready, missing))) {
                for (String mode : List.of("--dry-run", "--execute")) {
                    admin.alterStreamsGroupOffsets(ready, Map.of(partition, new OffsetAndMetadata(2))).all().get();
                    String[] args = {"--bootstrap-server", cluster.bootstrapServers(), "--reset-offsets", "--group",
                        order.get(0), "--group", order.get(1), "--all-input-topics", "--shift-by", "-1", mode};
                    Map.Entry<String, String> output = ToolsTestUtils.grabConsoleOutputAndError(() ->
                        assertEquals(1, StreamsGroupCommand.execute(args)));
                    assertTrue(output.getValue().contains(missing), output.getValue());
                    assertEquals(List.of("GROUP TOPIC PARTITION NEW-OFFSET", ready + " " + topic + " 0 1"),
                        output.getKey().strip().lines().map(line -> line.trim().replaceAll("\\s+", " ")).toList());
                    assertEquals(Map.of(partition, mode.equals("--execute") ? 1L : 2L), committedOffsets(admin, List.of(topic), ready));
                    assertFalse(admin.listGroups().all().get().stream().anyMatch(group -> group.groupId().equals(missing)));
                }
            }
        }
    }

    @ClusterTest
    public void testImportExportAfterConsumerGroupRejection(ClusterInstance cluster) throws Exception {
        String consumer = generateRandomAppId();
        String ready = generateRandomAppId();
        String topic = generateRandomTopic();
        TopicPartition partition = new TopicPartition(topic, 0);
        cluster.createTopic(topic, 1, (short) 1);
        try (Admin admin = cluster.admin()) {
            admin.alterConsumerGroupOffsets(consumer, Map.of(partition, new OffsetAndMetadata(1))).all().get();
            String[] args = {"--bootstrap-server", cluster.bootstrapServers(), "--reset-offsets", "--group",
                consumer, "--group", ready, "--input-topic", topic, "--to-earliest", "--dry-run", "--export"};
            Map.Entry<String, String> output = ToolsTestUtils.grabConsoleOutputAndError(() ->
                assertEquals(1, StreamsGroupCommand.execute(args)));
            File file = TestUtils.tempFile("partial-reset", ".csv");
            writeContentToFile(file, output.getKey());
            String[] importArgs = {"--bootstrap-server", cluster.bootstrapServers(), "--reset-offsets", "--group",
                ready, "--from-file", file.getCanonicalPath(), "--execute"};
            assertEquals(0, StreamsGroupCommand.execute(importArgs));
            assertTrue(output.getValue().contains("Group '" + consumer + "' is not a streams group."), output.getValue());
            assertEquals(1, output.getKey().strip().lines().count());
            assertEquals(Map.of(partition, 0L), committedOffsets(admin, List.of(topic), ready));
            assertEquals(Map.of(partition, 1L), committedOffsets(admin, List.of(topic), consumer));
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
                "--input-topic", topic, "--to-earliest", "--export"};
            for (String mode : List.of("--dry-run", "--execute")) {
                Map.Entry<String, String> output = ToolsTestUtils.grabConsoleOutputAndError(() ->
                    assertEquals(1, StreamsGroupCommand.execute(addTo(args, mode))));
                assertTrue(output.getKey().isBlank());
                assertTrue(output.getValue().contains("group '" + appId + "' is inactive, but the current state is Stable."));
                assertEquals(Map.of(partition, 1L), committedOffsets(admin, List.of(topic), appId));
            }
        }
    }

    @ClusterTest
    public void testResetReportsPartialFailure(ClusterInstance cluster) throws Exception {
        String consumerId = generateRandomAppId();
        String appId = generateRandomAppId();
        String topic = generateRandomTopic();
        cluster.createTopic(topic, 1, (short) 1);
        TopicPartition partition = new TopicPartition(topic, 0);
        try (Admin admin = cluster.admin()) {
            admin.alterConsumerGroupOffsets(consumerId, Map.of(partition, new OffsetAndMetadata(1))).all().get();
            String[] args = {
                "--bootstrap-server", cluster.bootstrapServers(), "--reset-offsets", "--group", consumerId,
                "--group", appId, "--input-topic", topic, "--to-earliest", "--execute"
            };
            assertEquals(1, StreamsGroupCommand.execute(args));
            assertEquals(Map.of(partition, 0L), committedOffsets(admin, List.of(topic), appId));
            assertEquals(Map.of(partition, 1L), committedOffsets(admin, List.of(topic), consumerId));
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
                Map<String, Map<TopicPartition, OffsetAndMetadata>> exportedOffsets = service.resetOffsets().offsets();
                writeContentToFile(file, service.exportOffsetsToCsv(exportedOffsets));

                assertEquals(exp, toOffsetMap(exportedOffsets.get(appId)));
            }
            args = new String[]{"--bootstrap-server", cluster.bootstrapServers(), "--reset-offsets", "--dry-run", "--group", appId, "--input-topic", topic1, "--from-file", file.getCanonicalPath()};
            try (StreamsGroupCommand.StreamsGroupService service = getStreamsGroupService(args)) {
                Map<String, Map<TopicPartition, OffsetAndMetadata>> importedOffsets = service.resetOffsets().offsets();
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
                Map<String, Map<TopicPartition, OffsetAndMetadata>> exportedOffsets = service.resetOffsets().offsets();
                writeContentToFile(file, service.exportOffsetsToCsv(exportedOffsets));

                assertEquals(exp, toOffsetMap(exportedOffsets.get(appId)));
            }
            args = new String[]{"--bootstrap-server", cluster.bootstrapServers(), "--reset-offsets", "--dry-run", "--group", appId, "--from-file", file.getCanonicalPath()};
            try (StreamsGroupCommand.StreamsGroupService service = getStreamsGroupService(args)) {
                Map<String, Map<TopicPartition, OffsetAndMetadata>> importedOffsets = service.resetOffsets().offsets();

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

    @ClusterTest
    public void testBatchImportWithNegativeOffset(ClusterInstance cluster) throws Exception {
        String ready = generateRandomAppId();
        String invalid = generateRandomAppId();
        String topic = generateRandomTopic();
        cluster.createTopic(topic, 1, (short) 1);
        TopicPartition partition = new TopicPartition(topic, 0);
        File file = TestUtils.tempFile("mixed-offsets", ".csv");
        writeContentToFile(file, invalid + "," + topic + ",0,-1\n" + ready + "," + topic + ",0,0\n");
        try (Admin admin = cluster.admin()) {
            for (String mode : List.of("--dry-run", "--execute")) {
                String[] args = {"--bootstrap-server", cluster.bootstrapServers(), "--reset-offsets",
                    "--group", invalid, "--group", ready, "--from-file", file.getCanonicalPath(), "--export", mode};
                Map.Entry<String, String> output = ToolsTestUtils.grabConsoleOutputAndError(() ->
                    assertEquals(1, StreamsGroupCommand.execute(args)));
                assertEquals(List.of("\"" + ready + "\"," + topic + ",0,0"), output.getKey().strip().lines().toList());
                assertTrue(output.getValue().contains("Cannot import offsets for group '" + invalid + "': Invalid negative offset"));
                Set<String> groupIds = admin.listGroups().all().get().stream().map(group -> group.groupId()).collect(Collectors.toSet());
                assertFalse(groupIds.contains(invalid));
                assertEquals(mode.equals("--execute"), groupIds.contains(ready));
            }
            assertEquals(Map.of(partition, 0L), committedOffsets(admin, List.of(topic), ready));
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
            resetOffsetsResultByGroup = convertOffsetsToLong(service.resetOffsets().offsets());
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
            resetOffsetsResultByGroup = convertOffsetsToLong(service.resetOffsets().offsets());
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
            resetOffsetsResult = convertOffsetsToLong(service.resetOffsets().offsets()).get(appId);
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
