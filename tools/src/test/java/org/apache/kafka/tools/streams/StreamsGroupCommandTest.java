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
import org.apache.kafka.clients.admin.AlterStreamsGroupOffsetsOptions;
import org.apache.kafka.clients.admin.AlterStreamsGroupOffsetsResult;
import org.apache.kafka.clients.admin.ConsumerGroupDescription;
import org.apache.kafka.clients.admin.DeleteStreamsGroupsOptions;
import org.apache.kafka.clients.admin.DeleteStreamsGroupsResult;
import org.apache.kafka.clients.admin.DeleteTopicsOptions;
import org.apache.kafka.clients.admin.DeleteTopicsResult;
import org.apache.kafka.clients.admin.DescribeConsumerGroupsOptions;
import org.apache.kafka.clients.admin.DescribeConsumerGroupsResult;
import org.apache.kafka.clients.admin.DescribeShareGroupsOptions;
import org.apache.kafka.clients.admin.DescribeShareGroupsResult;
import org.apache.kafka.clients.admin.DescribeStreamsGroupsOptions;
import org.apache.kafka.clients.admin.DescribeStreamsGroupsResult;
import org.apache.kafka.clients.admin.DescribeTopicsOptions;
import org.apache.kafka.clients.admin.DescribeTopicsResult;
import org.apache.kafka.clients.admin.GroupListing;
import org.apache.kafka.clients.admin.KafkaAdminClient;
import org.apache.kafka.clients.admin.ListGroupsOptions;
import org.apache.kafka.clients.admin.ListGroupsResult;
import org.apache.kafka.clients.admin.ListOffsetsOptions;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.ListStreamsGroupOffsetsOptions;
import org.apache.kafka.clients.admin.ListStreamsGroupOffsetsResult;
import org.apache.kafka.clients.admin.ShareGroupDescription;
import org.apache.kafka.clients.admin.StreamsGroupDescription;
import org.apache.kafka.clients.admin.StreamsGroupMemberAssignment;
import org.apache.kafka.clients.admin.StreamsGroupMemberDescription;
import org.apache.kafka.clients.admin.StreamsGroupSubtopologyDescription;
import org.apache.kafka.clients.admin.StreamsGroupTopologyDescription;
import org.apache.kafka.clients.admin.StreamsGroupTopologyDescriptionStatus;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.GroupState;
import org.apache.kafka.common.GroupType;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.errors.GroupIdNotFoundException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.apache.kafka.common.internals.KafkaFutureImpl;
import org.apache.kafka.common.utils.internals.Exit;
import org.apache.kafka.test.TestUtils;
import org.apache.kafka.tools.ToolsTestUtils;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;

import java.io.File;
import java.io.IOException;
import java.io.StringWriter;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import joptsimple.OptionException;

import static org.apache.kafka.common.KafkaFuture.completedFuture;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class StreamsGroupCommandTest {

    private static final Admin ADMIN_CLIENT = mock(KafkaAdminClient.class);
    private static final String BOOTSTRAP_SERVERS = "localhost:9092";

    @Test
    public void testResetAllGroupsDoesNotInitializeAGroupThatDisappeared() {
        String groupId = "disappeared-group";
        Admin admin = mock(Admin.class);
        ListGroupsResult groups = listGroupResult(groupId);
        when(admin.listGroups(any(ListGroupsOptions.class))).thenReturn(groups);
        KafkaFutureImpl<StreamsGroupDescription> missingGroup = new KafkaFutureImpl<>();
        missingGroup.completeExceptionally(new GroupIdNotFoundException("Group no longer exists"));
        DescribeStreamsGroupsResult descriptions = mock(DescribeStreamsGroupsResult.class);
        when(descriptions.describedGroups()).thenReturn(Map.of(groupId, missingGroup));
        when(admin.describeStreamsGroups(eq(List.of(groupId)), any(DescribeStreamsGroupsOptions.class))).thenReturn(descriptions);

        try (MockedStatic<Admin> factory = mockStatic(Admin.class)) {
            factory.when(() -> Admin.create(any(Properties.class))).thenReturn(admin);
            String[] args = {"--bootstrap-server", BOOTSTRAP_SERVERS, "--reset-offsets", "--all-groups",
                "--input-topic", "input", "--to-earliest", "--execute", "--export"};
            Map.Entry<String, String> output = ToolsTestUtils.grabConsoleOutputAndError(() ->
                assertEquals(1, StreamsGroupCommand.execute(args)));
            assertTrue(output.getKey().isBlank());
            assertTrue(output.getValue().contains("Cannot reset offsets for group '" + groupId + "': Group no longer exists"));
            verify(admin, never()).describeConsumerGroups(anyCollection(), any(DescribeConsumerGroupsOptions.class));
            verify(admin, never()).alterStreamsGroupOffsets(eq(groupId), anyMap(), any(AlterStreamsGroupOffsetsOptions.class));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"--dry-run", "--execute"})
    public void testResetWhenNoStreamsGroupsExist(String mode) throws Exception {
        Admin admin = mock(Admin.class);
        ListGroupsResult groups = mock(ListGroupsResult.class);
        when(groups.all()).thenReturn(completedFuture(List.of()));
        when(admin.listGroups(any(ListGroupsOptions.class))).thenReturn(groups);
        try (MockedStatic<Admin> factory = mockStatic(Admin.class)) {
            factory.when(() -> Admin.create(any(Properties.class))).thenReturn(admin);
            String[] args = {"--bootstrap-server", BOOTSTRAP_SERVERS, "--reset-offsets", "--all-groups",
                "--all-input-topics", "--to-earliest", mode, "--export"};
            String output = ToolsTestUtils.captureStandardOut(() -> assertEquals(1, StreamsGroupCommand.execute(args)));
            assertTrue(output.isBlank());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"--dry-run", "--execute"})
    public void testResetAllInputsBeforeFirstStartIsRejected(String mode) {
        String groupId = "new-application";
        Admin admin = mock(Admin.class);
        GroupIdNotFoundException notFound = new GroupIdNotFoundException("Group does not exist");
        KafkaFutureImpl<StreamsGroupDescription> missing = new KafkaFutureImpl<>();
        missing.completeExceptionally(notFound);
        when(admin.describeStreamsGroups(eq(List.of(groupId)), any(DescribeStreamsGroupsOptions.class)))
            .thenReturn(new DescribeStreamsGroupsResult(Map.of(groupId, missing)));

        KafkaFutureImpl<Map<String, ConsumerGroupDescription>> consumerMissing = new KafkaFutureImpl<>();
        consumerMissing.completeExceptionally(notFound);
        DescribeConsumerGroupsResult consumerGroups = mock(DescribeConsumerGroupsResult.class);
        when(consumerGroups.all()).thenReturn(consumerMissing);
        when(admin.describeConsumerGroups(eq(List.of(groupId)), any(DescribeConsumerGroupsOptions.class))).thenReturn(consumerGroups);

        KafkaFutureImpl<Map<String, ShareGroupDescription>> shareMissing = new KafkaFutureImpl<>();
        shareMissing.completeExceptionally(notFound);
        DescribeShareGroupsResult shareGroups = mock(DescribeShareGroupsResult.class);
        when(shareGroups.all()).thenReturn(shareMissing);
        when(admin.describeShareGroups(eq(List.of(groupId)), any(DescribeShareGroupsOptions.class))).thenReturn(shareGroups);

        try (MockedStatic<Admin> factory = mockStatic(Admin.class)) {
            factory.when(() -> Admin.create(any(Properties.class))).thenReturn(admin);
            String[] args = {"--bootstrap-server", BOOTSTRAP_SERVERS, "--reset-offsets", "--group", groupId,
                "--all-input-topics", "--to-earliest", mode, "--export"};
            Map.Entry<String, String> output = ToolsTestUtils.grabConsoleOutputAndError(() ->
                assertEquals(1, StreamsGroupCommand.execute(args)));
            assertTrue(output.getKey().isBlank());
            assertTrue(output.getValue().contains("Cannot select all input topics for group '" + groupId + "' before its first start."));
            verify(admin, never()).alterStreamsGroupOffsets(anyString(), anyMap(), any(AlterStreamsGroupOffsetsOptions.class));
        }
    }

    @Test
    public void testImportAllInputsDoesNotReadCommittedOffsets() throws IOException {
        String groupId = "streams-group";
        TopicPartition partition = new TopicPartition("input", 0);
        File plan = TestUtils.tempFile();
        Files.writeString(plan.toPath(), "input,0,5\n");
        Admin admin = mock(Admin.class);
        when(admin.describeStreamsGroups(eq(List.of(groupId)), any(DescribeStreamsGroupsOptions.class)))
            .thenReturn(describeStreamsResult(groupId, GroupState.EMPTY, List.of(partition.topic())));
        mockOffsetRange(admin, partition);

        try (MockedStatic<Admin> factory = mockStatic(Admin.class)) {
            factory.when(() -> Admin.create(any(Properties.class))).thenReturn(admin);
            String[] args = {"--bootstrap-server", BOOTSTRAP_SERVERS, "--reset-offsets", "--group", groupId,
                "--all-input-topics", "--from-file", plan.getAbsolutePath(), "--dry-run", "--export"};
            Map.Entry<String, String> output = ToolsTestUtils.grabConsoleOutputAndError(() ->
                assertEquals(0, StreamsGroupCommand.execute(args)));
            assertEquals("input,0,5", output.getKey().strip());
            assertTrue(output.getValue().isBlank());
            verify(admin, never()).listStreamsGroupOffsets(anyMap(), any(ListStreamsGroupOffsetsOptions.class));
        }
    }

    @ParameterizedTest
    @MethodSource("resetUsingCommittedOffsets")
    public void testResetReusesStreamsGroupDescription(List<String> options, long expectedOffset) {
        String groupId = "streams-group";
        TopicPartition partition = new TopicPartition("input", 0);
        Admin admin = mock(Admin.class);
        when(admin.describeStreamsGroups(eq(List.of(groupId)), any(DescribeStreamsGroupsOptions.class)))
            .thenReturn(describeStreamsResult(groupId, GroupState.EMPTY, List.of(partition.topic())));
        ListStreamsGroupOffsetsResult offsets = mock(ListStreamsGroupOffsetsResult.class);
        when(offsets.partitionsToOffsetAndMetadata(groupId)).thenAnswer(ignored ->
            completedFuture(new HashMap<>(Map.of(partition, new OffsetAndMetadata(5)))));
        when(admin.listStreamsGroupOffsets(anyMap(), any(ListStreamsGroupOffsetsOptions.class))).thenReturn(offsets);
        DescribeTopicsResult topics = mock(DescribeTopicsResult.class);
        TopicDescription input = new TopicDescription(partition.topic(), false,
            List.of(new TopicPartitionInfo(0, new Node(0, "localhost", 9092), List.of(), List.of())));
        when(topics.allTopicNames()).thenReturn(completedFuture(Map.of(partition.topic(), input)));
        when(admin.describeTopics(eq(Set.of(partition.topic())), any(DescribeTopicsOptions.class))).thenReturn(topics);
        mockOffsetRange(admin, partition);

        try (MockedStatic<Admin> factory = mockStatic(Admin.class)) {
            factory.when(() -> Admin.create(any(Properties.class))).thenReturn(admin);
            List<String> args = new ArrayList<>(List.of("--bootstrap-server", BOOTSTRAP_SERVERS, "--reset-offsets",
                "--group", groupId, "--dry-run", "--export"));
            args.addAll(options);
            Map.Entry<String, String> output = ToolsTestUtils.grabConsoleOutputAndError(() ->
                assertEquals(0, StreamsGroupCommand.execute(args.toArray(String[]::new))));
            assertEquals("input,0," + expectedOffset, output.getKey().strip());
            assertTrue(output.getValue().isBlank());
            verify(admin).describeStreamsGroups(anyCollection(), any(DescribeStreamsGroupsOptions.class));
        }
    }

    private static Stream<Arguments> resetUsingCommittedOffsets() {
        return Stream.of(
            Arguments.of(List.of("--input-topic", "input:0", "--to-current"), 5L),
            Arguments.of(List.of("--input-topic", "input:0", "--shift-by", "-1"), 4L),
            Arguments.of(List.of("--all-input-topics", "--shift-by", "-1"), 4L)
        );
    }

    private static void mockOffsetRange(Admin admin, TopicPartition partition) {
        ListOffsetsResult start = new ListOffsetsResult(Map.of(partition,
            completedFuture(new ListOffsetsResult.ListOffsetsResultInfo(0, -1, Optional.empty()))));
        ListOffsetsResult end = new ListOffsetsResult(Map.of(partition,
            completedFuture(new ListOffsetsResult.ListOffsetsResultInfo(10, -1, Optional.empty()))));
        when(admin.listOffsets(anyMap(), any(ListOffsetsOptions.class))).thenReturn(start, end);
    }

    @Test
    public void testResetRejectsConflictingInputSelectorsBeforeCreatingAdmin() {
        try (MockedStatic<Exit> exit = mockStatic(Exit.class);
             MockedStatic<Admin> factory = mockStatic(Admin.class)) {
            exit.when(() -> Exit.exit(eq(1), anyString())).thenThrow(new IllegalArgumentException("Invalid option combination"));
            String[] args = {"--bootstrap-server", BOOTSTRAP_SERVERS, "--reset-offsets", "--group", "streams-group",
                "--all-input-topics", "--input-topic", "input:0", "--to-earliest", "--execute", "--export"};
            Map.Entry<String, String> output = ToolsTestUtils.grabConsoleOutputAndError(() ->
                assertEquals(1, StreamsGroupCommand.execute(args)));
            assertTrue(output.getKey().isBlank());
            assertTrue(output.getValue().contains("Option \"[all-input-topics]\" can't be used with option \"[input-topic]\""));
            exit.verify(() -> Exit.exit(eq(1), anyString()));
            factory.verifyNoInteractions();
        }
    }

    @Test
    public void testResetOffsetsHelp() throws IOException {
        var options = new StreamsGroupCommandOptions(new String[]{"--help"});
        var help = new StringWriter();
        options.parser.printHelpOn(help);

        String helpText = help.toString().replaceAll("\\s+", " ");
        assertTrue(helpText.contains("The command exits with status 1 if no group produces a reset plan."));
        assertTrue(helpText.contains("It exits with status 0 if at least one group produces a plan, even if another group is rejected."));
        assertTrue(helpText.contains("Reset to committed offsets. Skip partitions without a committed offset."));
        assertTrue(helpText.contains("Internal topics are deleted only if you specify "
            + "--delete-internal-topic or --delete-all-internal-topics with --execute."));
    }

    @ParameterizedTest
    @ValueSource(strings = {"--dry-run", "--execute"})
    public void testResetAllInputsToCurrentUsesOneCommittedSnapshot(String mode) {
        String groupId = "streams-group";
        TopicPartition partition = new TopicPartition("input", 0);
        Map<TopicPartition, OffsetAndMetadata> expectedOffsets = Map.of(partition, new OffsetAndMetadata(5));
        Admin admin = mock(Admin.class);
        when(admin.describeStreamsGroups(eq(List.of(groupId)), any(DescribeStreamsGroupsOptions.class)))
            .thenReturn(describeStreamsResult(groupId, GroupState.EMPTY, List.of("input")));
        ListStreamsGroupOffsetsResult offsets = mock(ListStreamsGroupOffsetsResult.class);
        when(offsets.partitionsToOffsetAndMetadata(groupId))
            .thenReturn(completedFuture(new HashMap<>(Map.of(
                partition, new OffsetAndMetadata(5), new TopicPartition("repartition", 0), new OffsetAndMetadata(10)))))
            .thenReturn(completedFuture(new HashMap<>()));
        when(admin.listStreamsGroupOffsets(anyMap(), any(ListStreamsGroupOffsetsOptions.class))).thenReturn(offsets);
        when(admin.listOffsets(anyMap(), any(ListOffsetsOptions.class))).thenReturn(new ListOffsetsResult(Map.of(
            partition, completedFuture(new ListOffsetsResult.ListOffsetsResultInfo(100, -1, Optional.empty())))));
        AlterStreamsGroupOffsetsResult altered = mock(AlterStreamsGroupOffsetsResult.class);
        when(altered.all()).thenReturn(completedFuture(null));
        when(admin.alterStreamsGroupOffsets(eq(groupId), anyMap(), any(AlterStreamsGroupOffsetsOptions.class))).thenReturn(altered);

        try (MockedStatic<Admin> factory = mockStatic(Admin.class)) {
            factory.when(() -> Admin.create(any(Properties.class))).thenReturn(admin);
            String[] args = {"--bootstrap-server", BOOTSTRAP_SERVERS, "--reset-offsets", "--group", groupId,
                "--all-input-topics", "--to-current", mode, "--export"};
            Map.Entry<String, String> output = ToolsTestUtils.grabConsoleOutputAndError(() ->
                assertEquals(0, StreamsGroupCommand.execute(args)));
            assertEquals("input,0,5", output.getKey().strip());
            assertTrue(output.getValue().isBlank());
            verify(admin).listStreamsGroupOffsets(anyMap(), any(ListStreamsGroupOffsetsOptions.class));
            if (mode.equals("--execute")) {
                verify(admin).alterStreamsGroupOffsets(eq(groupId), eq(expectedOffsets), any(AlterStreamsGroupOffsetsOptions.class));
            } else {
                verify(admin, never()).alterStreamsGroupOffsets(anyString(), anyMap(), any(AlterStreamsGroupOffsetsOptions.class));
            }
        }
    }

    @ParameterizedTest
    @MethodSource("resetAllInputsWithoutCommittedSourceOffsets")
    public void testResetAllInputsWithoutCommittedSourceOffsets(List<String> scenario, String mode, String expectedError) {
        String groupId = "streams-group";
        Admin admin = mock(Admin.class);
        when(admin.describeStreamsGroups(eq(List.of(groupId)), any(DescribeStreamsGroupsOptions.class)))
            .thenReturn(describeStreamsResult(groupId, GroupState.EMPTY, List.of("input")));

        ListStreamsGroupOffsetsResult offsets = mock(ListStreamsGroupOffsetsResult.class);
        Map<TopicPartition, OffsetAndMetadata> committed = new HashMap<>(Map.of(
            new TopicPartition("repartition", 0), new OffsetAndMetadata(10)));
        when(offsets.partitionsToOffsetAndMetadata(groupId)).thenReturn(completedFuture(committed));
        when(admin.listStreamsGroupOffsets(anyMap(), any(ListStreamsGroupOffsetsOptions.class))).thenReturn(offsets);

        try (MockedStatic<Admin> factory = mockStatic(Admin.class)) {
            factory.when(() -> Admin.create(any(Properties.class))).thenReturn(admin);
            List<String> args = new ArrayList<>(List.of("--bootstrap-server", BOOTSTRAP_SERVERS, "--reset-offsets", "--group",
                groupId, "--all-input-topics", mode, "--export"));
            args.addAll(scenario);
            Map.Entry<String, String> output = ToolsTestUtils.grabConsoleOutputAndError(() ->
                assertEquals(1, StreamsGroupCommand.execute(args.toArray(String[]::new))));
            assertTrue(output.getKey().isBlank());
            assertTrue(output.getValue().contains(expectedError + " for group '" + groupId
                + "': no input partitions have a committed offset."));
            verify(admin).listStreamsGroupOffsets(anyMap(), any(ListStreamsGroupOffsetsOptions.class));
            verify(admin, never()).describeTopics(anyCollection(), any(DescribeTopicsOptions.class));
            verify(admin, never()).listOffsets(anyMap(), any(ListOffsetsOptions.class));
            verify(admin, never()).alterStreamsGroupOffsets(anyString(), anyMap(), any(AlterStreamsGroupOffsetsOptions.class));
        }
    }

    private static Stream<Arguments> resetAllInputsWithoutCommittedSourceOffsets() {
        return Stream.of(
            Arguments.of(List.of("--shift-by", "-1"), "--execute", "Cannot shift offsets"),
            Arguments.of(List.of("--to-current"), "--dry-run", "Cannot reset to current offsets"),
            Arguments.of(List.of("--to-current"), "--execute", "Cannot reset to current offsets")
        );
    }

    @Test
    public void testListStreamsGroups() throws Exception {
        String firstGroup = "first-group";
        String secondGroup = "second-group";

        String[] cgcArgs = new String[]{"--bootstrap-server", BOOTSTRAP_SERVERS, "--list"};
        ListGroupsResult result = mock(ListGroupsResult.class);
        when(result.all()).thenReturn(KafkaFuture.completedFuture(List.of(
            new GroupListing(firstGroup, Optional.of(GroupType.STREAMS), "streams", Optional.of(GroupState.STABLE)),
            new GroupListing(secondGroup, Optional.of(GroupType.STREAMS), "streams", Optional.of(GroupState.EMPTY))
        )));
        when(ADMIN_CLIENT.listGroups(any(ListGroupsOptions.class))).thenReturn(result);
        StreamsGroupCommand.StreamsGroupService service = getStreamsGroupService(cgcArgs);
        Set<String> expectedGroups = Set.of(firstGroup, secondGroup);

        final Set[] foundGroups = new Set[]{Set.of()};
        TestUtils.waitForCondition(() -> {
            foundGroups[0] = new HashSet<>(service.listStreamsGroups());
            return Objects.equals(expectedGroups, foundGroups[0]);
        }, () -> "Expected --list to show groups " + expectedGroups + ", but found " + foundGroups[0] + ".");

        service.close();
    }

    @Test
    public void testListWithUnrecognizedOption() {
        String[] cgcArgs = new String[]{"--frivolous-nonsense", "--bootstrap-server", BOOTSTRAP_SERVERS, "--list"};
        final Exception exception = assertThrows(OptionException.class, () -> getStreamsGroupService(cgcArgs));
        assertEquals("frivolous-nonsense is not a recognized option", exception.getMessage());
    }

    @Test
    public void testListStreamsGroupsWithStates() throws Exception {
        String firstGroup = "first-group";
        String secondGroup = "second-group";

        String[] cgcArgs = new String[]{"--bootstrap-server", BOOTSTRAP_SERVERS, "--list", "--state"};
        ListGroupsResult resultWithAllStates = mock(ListGroupsResult.class);
        when(resultWithAllStates.all()).thenReturn(KafkaFuture.completedFuture(List.of(
            new GroupListing(firstGroup, Optional.of(GroupType.STREAMS), "streams", Optional.of(GroupState.STABLE)),
            new GroupListing(secondGroup, Optional.of(GroupType.STREAMS), "streams", Optional.of(GroupState.EMPTY))
        )));
        when(ADMIN_CLIENT.listGroups(any(ListGroupsOptions.class))).thenReturn(resultWithAllStates);
        StreamsGroupCommand.StreamsGroupService service = getStreamsGroupService(cgcArgs);
        Set<GroupListing> expectedListing = Set.of(
            new GroupListing(firstGroup, Optional.of(GroupType.STREAMS), "streams", Optional.of(GroupState.STABLE)),
            new GroupListing(secondGroup, Optional.of(GroupType.STREAMS), "streams", Optional.of(GroupState.EMPTY)));

        final Set[] foundListing = new Set[]{Set.of()};
        TestUtils.waitForCondition(() -> {
            foundListing[0] = new HashSet<>(service.listStreamsGroupsInStates(Set.of(GroupState.values())));
            return Objects.equals(expectedListing, foundListing[0]);
        }, () -> "Expected to show groups " + expectedListing + ", but found " + foundListing[0]);

        ListGroupsResult resultWithStableState = mock(ListGroupsResult.class);
        when(resultWithStableState.all()).thenReturn(KafkaFuture.completedFuture(List.of(
            new GroupListing(firstGroup, Optional.of(GroupType.STREAMS), "streams", Optional.of(GroupState.STABLE))
        )));
        when(ADMIN_CLIENT.listGroups(any(ListGroupsOptions.class))).thenReturn(resultWithStableState);
        Set<GroupListing> expectedListingStable = Set.of(
            new GroupListing(firstGroup, Optional.of(GroupType.STREAMS), "streams", Optional.of(GroupState.STABLE)));

        foundListing[0] = Set.of();

        TestUtils.waitForCondition(() -> {
            foundListing[0] = new HashSet<>(service.listStreamsGroupsInStates(Set.of(GroupState.STABLE)));
            return Objects.equals(expectedListingStable, foundListing[0]);
        }, () -> "Expected to show groups " + expectedListingStable + ", but found " + foundListing[0]);

        service.close();
    }

    @Test
    public void testDescribeStreamsGroups() throws Exception {
        String firstGroup = "foo-group";
        DescribeStreamsGroupsResult result = mock(DescribeStreamsGroupsResult.class);
        Map<String, StreamsGroupDescription> resultMap = new HashMap<>();
        StreamsGroupDescription exp = new StreamsGroupDescription(
            firstGroup,
            0,
            0,
            0,
            List.of(new StreamsGroupSubtopologyDescription("foo", List.of(), List.of(), Map.of(), Map.of())),
            List.of(),
            GroupState.STABLE,
            new Node(0, "bar", 0),
            null,
            Optional.empty(),
            StreamsGroupTopologyDescriptionStatus.NOT_REQUESTED,
            Optional.empty());
        resultMap.put(firstGroup, exp);
        when(result.all()).thenReturn(KafkaFuture.completedFuture(resultMap));
        when(ADMIN_CLIENT.describeStreamsGroups(anyCollection(),  any(DescribeStreamsGroupsOptions.class))).thenReturn(result);

        StreamsGroupCommandOptions streamsGroupCommandOptions = new StreamsGroupCommandOptions(
            new String[]{"--bootstrap-server", BOOTSTRAP_SERVERS, "--group", firstGroup, "--describe"});
        StreamsGroupCommand.StreamsGroupService service = new StreamsGroupCommand.StreamsGroupService(streamsGroupCommandOptions, ADMIN_CLIENT);

        assertEquals(exp, service.getDescribeGroup(firstGroup));

        service.close();
    }

    @Test
    public void testDescribeStreamsGroupsWithTopologyAvailable() throws Exception {
        String group = "foo-group";
        StreamsGroupTopologyDescription topology = new StreamsGroupTopologyDescription(
            List.of(new StreamsGroupTopologyDescription.Subtopology("0", List.of(
                new StreamsGroupTopologyDescription.Source("source", Set.of("input"), Set.of("sink"), Set.of()),
                new StreamsGroupTopologyDescription.Sink("sink", Optional.of("output"), Set.of(), Set.of("source"))))),
            List.of());
        StreamsGroupDescription exp = new StreamsGroupDescription(
            group, 0, 0, 0, List.of(), List.of(), GroupState.STABLE, new Node(0, "bar", 0), null,
            Optional.of(topology), StreamsGroupTopologyDescriptionStatus.AVAILABLE, Optional.empty());

        Admin admin = mock(KafkaAdminClient.class);
        DescribeStreamsGroupsResult result = mock(DescribeStreamsGroupsResult.class);
        when(result.all()).thenReturn(KafkaFuture.completedFuture(Map.of(group, exp)));
        ArgumentCaptor<DescribeStreamsGroupsOptions> optionsCaptor = ArgumentCaptor.forClass(DescribeStreamsGroupsOptions.class);
        when(admin.describeStreamsGroups(anyCollection(), optionsCaptor.capture())).thenReturn(result);

        StreamsGroupCommandOptions opts = new StreamsGroupCommandOptions(
            new String[]{"--bootstrap-server", BOOTSTRAP_SERVERS, "--group", group, "--describe", "--topology"});
        StreamsGroupCommand.StreamsGroupService service = new StreamsGroupCommand.StreamsGroupService(opts, admin);

        String output = ToolsTestUtils.grabConsoleOutput(() -> {
            try {
                assertEquals(0, service.describeGroups());
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        });

        assertTrue(optionsCaptor.getValue().includeTopologyDescription(), "Topology description should be requested.");
        assertTrue(output.contains("Sub-topology: 0"), "Unexpected output: " + output);
        assertTrue(output.contains("Source: source (topics: [input])"), "Unexpected output: " + output);
        assertTrue(output.contains("Sink: sink (topic: output)"), "Unexpected output: " + output);
        service.close();
    }

    @ParameterizedTest
    @MethodSource("topologyDescriptionStatusErrors")
    public void testDescribeStreamsGroupsWithUnavailableTopology(
        StreamsGroupTopologyDescriptionStatus status,
        String expectedMessage
    ) throws Exception {
        String group = "foo-group";
        StreamsGroupDescription exp = new StreamsGroupDescription(
            group, 0, 0, 0, List.of(), List.of(), GroupState.STABLE, new Node(0, "bar", 0), null,
            Optional.empty(), status, Optional.empty());

        Admin admin = mock(KafkaAdminClient.class);
        DescribeStreamsGroupsResult result = mock(DescribeStreamsGroupsResult.class);
        when(result.all()).thenReturn(KafkaFuture.completedFuture(Map.of(group, exp)));
        when(admin.describeStreamsGroups(anyCollection(), any(DescribeStreamsGroupsOptions.class))).thenReturn(result);

        StreamsGroupCommandOptions opts = new StreamsGroupCommandOptions(
            new String[]{"--bootstrap-server", BOOTSTRAP_SERVERS, "--group", group, "--describe", "--topology"});
        StreamsGroupCommand.StreamsGroupService service = new StreamsGroupCommand.StreamsGroupService(opts, admin);

        String output = ToolsTestUtils.grabConsoleOutput(() -> {
            try {
                // A missing or unavailable topology description must surface a non-zero exit code.
                assertEquals(1, service.describeGroups());
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        });

        assertTrue(output.contains(expectedMessage), "Unexpected output: " + output);
        service.close();
    }

    private static Stream<Arguments> topologyDescriptionStatusErrors() {
        return Stream.of(
            Arguments.of(StreamsGroupTopologyDescriptionStatus.NOT_STORED,
                "No topology description is stored for streams group 'foo-group'."),
            Arguments.of(StreamsGroupTopologyDescriptionStatus.ERROR,
                "The broker failed to fetch the topology description for streams group 'foo-group'. See the broker logs for details.")
        );
    }

    @Test
    public void testDescribeStreamsGroupsGetOffsets() throws Exception {
        String groupId = "group1";

        ListOffsetsResult startOffset = mock(ListOffsetsResult.class);
        Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> startOffsetResultMap = new HashMap<>();
        startOffsetResultMap.put(new TopicPartition("topic1", 0), new ListOffsetsResult.ListOffsetsResultInfo(10, -1, Optional.empty()));

        ListOffsetsResult endOffset = mock(ListOffsetsResult.class);
        Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> endOffsetResultMap = new HashMap<>();
        endOffsetResultMap.put(new TopicPartition("topic1", 0), new ListOffsetsResult.ListOffsetsResultInfo(30, -1, Optional.empty()));

        when(startOffset.all()).thenReturn(KafkaFuture.completedFuture(startOffsetResultMap));
        when(endOffset.all()).thenReturn(KafkaFuture.completedFuture(endOffsetResultMap));

        when(ADMIN_CLIENT.listOffsets(anyMap(), any(ListOffsetsOptions.class))).thenReturn(startOffset, endOffset);

        ListStreamsGroupOffsetsResult result = mock(ListStreamsGroupOffsetsResult.class);
        Map<TopicPartition, OffsetAndMetadata> committedOffsetsMap = new HashMap<>();
        committedOffsetsMap.put(new TopicPartition("topic1", 0), new OffsetAndMetadata(12, Optional.of(0), ""));

        when(ADMIN_CLIENT.listStreamsGroupOffsets(anyMap(), any(ListStreamsGroupOffsetsOptions.class))).thenReturn(result);
        when(result.partitionsToOffsetAndMetadata(anyString())).thenReturn(KafkaFuture.completedFuture(committedOffsetsMap));

        DescribeStreamsGroupsResult describeResult = mock(DescribeStreamsGroupsResult.class);
        StreamsGroupDescription groupDescription = mock(StreamsGroupDescription.class);
        StreamsGroupSubtopologyDescription subtopology = mock(StreamsGroupSubtopologyDescription.class);
        when(ADMIN_CLIENT.describeStreamsGroups(eq(List.of(groupId)), any(DescribeStreamsGroupsOptions.class))).thenReturn(describeResult);
        when(describeResult.all()).thenReturn(KafkaFuture.completedFuture(Map.of(groupId, groupDescription)));
        when(groupDescription.subtopologies()).thenReturn(List.of(subtopology));
        when(subtopology.sourceTopics()).thenReturn(List.of("topic1"));

        StreamsGroupMemberDescription description = new StreamsGroupMemberDescription("foo", 0, Optional.empty(),
            Optional.empty(), "bar", "baz", 0, "qux",
            Optional.empty(), Map.of(), List.of(), List.of(),
            new StreamsGroupMemberAssignment(List.of(new StreamsGroupMemberAssignment.TaskIds("id", List.of(0))), List.of(), List.of()),
            new StreamsGroupMemberAssignment(List.of(), List.of(), List.of()), false);
        StreamsGroupDescription x = new StreamsGroupDescription(
            groupId,
            0,
            0,
            0,
            List.of(new StreamsGroupSubtopologyDescription("id", List.of("topic1"), List.of(), Map.of(), Map.of())),
            List.of(description),
            GroupState.STABLE,
            new Node(0, "host", 0),
            null,
            Optional.empty(),
            StreamsGroupTopologyDescriptionStatus.NOT_REQUESTED,
            Optional.empty());
        StreamsGroupCommandOptions streamsGroupCommandOptions = new StreamsGroupCommandOptions(
            new String[]{"--bootstrap-server", BOOTSTRAP_SERVERS, "--group", groupId, "--describe"});

        StreamsGroupCommand.StreamsGroupService service = new StreamsGroupCommand.StreamsGroupService(streamsGroupCommandOptions, ADMIN_CLIENT);
        Map<TopicPartition, StreamsGroupCommand.OffsetsInfo> lags = service.getOffsets(x);

        assertEquals(1, lags.size());
        assertEquals(new StreamsGroupCommand.OffsetsInfo(Optional.of(12L), Optional.of(0), 30L, Optional.of(18L), Optional.of("foo"), Optional.of("qux"), Optional.of("bar")),
            lags.get(new TopicPartition("topic1", 0)));
        service.close();
    }

    @Test
    public void testDescribeStreamsGroupsGetOffsetsWithoutCommittedOffset() throws Exception {
        String groupId = "group1";

        ListOffsetsResult startOffset = mock(ListOffsetsResult.class);
        Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> startOffsetResultMap = new HashMap<>();
        startOffsetResultMap.put(new TopicPartition("topic1", 0), new ListOffsetsResult.ListOffsetsResultInfo(10, -1, Optional.empty()));

        ListOffsetsResult endOffset = mock(ListOffsetsResult.class);
        Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> endOffsetResultMap = new HashMap<>();
        endOffsetResultMap.put(new TopicPartition("topic1", 0), new ListOffsetsResult.ListOffsetsResultInfo(30, -1, Optional.empty()));

        when(startOffset.all()).thenReturn(KafkaFuture.completedFuture(startOffsetResultMap));
        when(endOffset.all()).thenReturn(KafkaFuture.completedFuture(endOffsetResultMap));

        when(ADMIN_CLIENT.listOffsets(anyMap(), any(ListOffsetsOptions.class))).thenReturn(startOffset, endOffset);

        ListStreamsGroupOffsetsResult result = mock(ListStreamsGroupOffsetsResult.class);
        Map<TopicPartition, OffsetAndMetadata> committedOffsetsMap = new HashMap<>();

        when(ADMIN_CLIENT.listStreamsGroupOffsets(anyMap(), any(ListStreamsGroupOffsetsOptions.class))).thenReturn(result);
        when(result.partitionsToOffsetAndMetadata(anyString())).thenReturn(KafkaFuture.completedFuture(committedOffsetsMap));

        DescribeStreamsGroupsResult describeResult = mock(DescribeStreamsGroupsResult.class);
        StreamsGroupDescription groupDescription = mock(StreamsGroupDescription.class);
        StreamsGroupSubtopologyDescription subtopology = mock(StreamsGroupSubtopologyDescription.class);
        when(ADMIN_CLIENT.describeStreamsGroups(eq(List.of(groupId)), any(DescribeStreamsGroupsOptions.class))).thenReturn(describeResult);
        when(describeResult.all()).thenReturn(KafkaFuture.completedFuture(Map.of(groupId, groupDescription)));
        when(groupDescription.subtopologies()).thenReturn(List.of(subtopology));
        when(subtopology.sourceTopics()).thenReturn(List.of("topic1"));

        StreamsGroupMemberDescription description = new StreamsGroupMemberDescription("foo", 0, Optional.empty(),
            Optional.empty(), "bar", "baz", 0, "qux",
            Optional.empty(), Map.of(), List.of(), List.of(),
            new StreamsGroupMemberAssignment(List.of(new StreamsGroupMemberAssignment.TaskIds("id", List.of(0))), List.of(), List.of()),
            new StreamsGroupMemberAssignment(List.of(), List.of(), List.of()), false);
        StreamsGroupDescription x = new StreamsGroupDescription(
            groupId,
            0,
            0,
            0,
            List.of(new StreamsGroupSubtopologyDescription("id", List.of("topic1"), List.of(), Map.of(), Map.of())),
            List.of(description),
            GroupState.STABLE,
            new Node(0, "host", 0),
            null,
            Optional.empty(),
            StreamsGroupTopologyDescriptionStatus.NOT_REQUESTED,
            Optional.empty());
        StreamsGroupCommandOptions streamsGroupCommandOptions = new StreamsGroupCommandOptions(
            new String[]{"--bootstrap-server", BOOTSTRAP_SERVERS, "--group", groupId, "--describe"});

        StreamsGroupCommand.StreamsGroupService service = new StreamsGroupCommand.StreamsGroupService(streamsGroupCommandOptions, ADMIN_CLIENT);
        Map<TopicPartition, StreamsGroupCommand.OffsetsInfo> lags = service.getOffsets(x);

        assertEquals(1, lags.size());
        assertEquals(new StreamsGroupCommand.OffsetsInfo(Optional.empty(), Optional.empty(), 30L, Optional.empty(), Optional.of("foo"), Optional.of("qux"), Optional.of("bar")),
            lags.get(new TopicPartition("topic1", 0)));

        service.close();
    }

    @Test
    public void testDescribeStreamsGroupsGetOffsetsWithAssignedAndUnassignedPartitions() throws Exception {
        String groupId = "group1";

        TopicPartition tp0 = new TopicPartition("topic1", 0);
        TopicPartition tp1 = new TopicPartition("topic1", 1);
        TopicPartition tp2 = new TopicPartition("topic1", 2);

        ListOffsetsResult startOffset = mock(ListOffsetsResult.class);
        Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> startOffsetResultMap = new HashMap<>();
        startOffsetResultMap.put(tp0, new ListOffsetsResult.ListOffsetsResultInfo(10, -1, Optional.empty()));
        startOffsetResultMap.put(tp1, new ListOffsetsResult.ListOffsetsResultInfo(20, -1, Optional.empty()));
        startOffsetResultMap.put(tp2, new ListOffsetsResult.ListOffsetsResultInfo(30, -1, Optional.empty()));

        ListOffsetsResult endOffset = mock(ListOffsetsResult.class);
        Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> endOffsetResultMap = new HashMap<>();
        endOffsetResultMap.put(tp0, new ListOffsetsResult.ListOffsetsResultInfo(30, -1, Optional.empty()));
        endOffsetResultMap.put(tp1, new ListOffsetsResult.ListOffsetsResultInfo(40, -1, Optional.empty()));
        endOffsetResultMap.put(tp2, new ListOffsetsResult.ListOffsetsResultInfo(50, -1, Optional.empty()));

        when(startOffset.all()).thenReturn(KafkaFuture.completedFuture(startOffsetResultMap));
        when(endOffset.all()).thenReturn(KafkaFuture.completedFuture(endOffsetResultMap));

        when(ADMIN_CLIENT.listOffsets(anyMap(), any(ListOffsetsOptions.class))).thenReturn(startOffset, endOffset);

        ListStreamsGroupOffsetsResult result = mock(ListStreamsGroupOffsetsResult.class);
        Map<TopicPartition, OffsetAndMetadata> committedOffsetsMap = new HashMap<>();
        committedOffsetsMap.put(tp1, new OffsetAndMetadata(12));
        committedOffsetsMap.put(tp2, new OffsetAndMetadata(20));

        when(ADMIN_CLIENT.listStreamsGroupOffsets(anyMap(), any(ListStreamsGroupOffsetsOptions.class))).thenReturn(result);
        when(result.partitionsToOffsetAndMetadata(anyString())).thenReturn(KafkaFuture.completedFuture(committedOffsetsMap));
        DescribeStreamsGroupsResult describeResult = mock(DescribeStreamsGroupsResult.class);
        StreamsGroupDescription groupDescription = mock(StreamsGroupDescription.class);
        StreamsGroupSubtopologyDescription subtopology = mock(StreamsGroupSubtopologyDescription.class);
        when(ADMIN_CLIENT.describeStreamsGroups(eq(List.of(groupId)), any(DescribeStreamsGroupsOptions.class))).thenReturn(describeResult);
        when(describeResult.all()).thenReturn(KafkaFuture.completedFuture(Map.of(groupId, groupDescription)));
        when(groupDescription.subtopologies()).thenReturn(List.of(subtopology));
        when(subtopology.sourceTopics()).thenReturn(List.of("topic1"));
        StreamsGroupMemberDescription member = new StreamsGroupMemberDescription("foo", 0, Optional.empty(),
            Optional.empty(), "bar", "baz", 0, "qux",
            Optional.empty(), Map.of(), List.of(), List.of(),
            new StreamsGroupMemberAssignment(List.of(new StreamsGroupMemberAssignment.TaskIds("id", List.of(0, 1))), List.of(), List.of()),
            new StreamsGroupMemberAssignment(List.of(), List.of(), List.of()), false);

        StreamsGroupDescription description = new StreamsGroupDescription(
            groupId,
            0,
            0,
            0,
            List.of(new StreamsGroupSubtopologyDescription("id", List.of("topic1"), List.of(), Map.of(), Map.of())),
            List.of(member),
            GroupState.STABLE,
            new Node(0, "host", 0),
            null,
            Optional.empty(),
            StreamsGroupTopologyDescriptionStatus.NOT_REQUESTED,
            Optional.empty());

        StreamsGroupCommandOptions options = new StreamsGroupCommandOptions(
            new String[]{"--bootstrap-server", BOOTSTRAP_SERVERS, "--group", groupId, "--describe"});

        StreamsGroupCommand.StreamsGroupService service = new StreamsGroupCommand.StreamsGroupService(options, ADMIN_CLIENT);
        Map<TopicPartition, StreamsGroupCommand.OffsetsInfo> offsets = service.getOffsets(description);

        assertEquals(3, offsets.size());
        assertEquals(new StreamsGroupCommand.OffsetsInfo(Optional.empty(), Optional.empty(), 30L, Optional.empty(), Optional.of("foo"), Optional.of("qux"), Optional.of("bar")),
            offsets.get(tp0));
        assertEquals(new StreamsGroupCommand.OffsetsInfo(Optional.of(12L), Optional.empty(), 40L, Optional.of(28L), Optional.of("foo"), Optional.of("qux"), Optional.of("bar")),
            offsets.get(tp1));
        assertEquals(new StreamsGroupCommand.OffsetsInfo(Optional.of(20L), Optional.empty(), 50L, Optional.of(30L), Optional.empty(), Optional.empty(), Optional.empty()),
            offsets.get(tp2));

        service.close();
    }

    @ParameterizedTest
    @MethodSource("groupStatesWithWarnings")
    public void testDescribeStreamsGroupsWarnings(GroupState state, String expectedWarning) throws Exception {
        String group = "foo-group";
        TopicPartition tp = new TopicPartition("topic1", 0);

        StreamsGroupMemberDescription member = new StreamsGroupMemberDescription(
            "foo", 0, Optional.empty(), Optional.empty(), "bar", "baz", 0, "qux",
            Optional.empty(), Map.of(), List.of(), List.of(),
            new StreamsGroupMemberAssignment(List.of(new StreamsGroupMemberAssignment.TaskIds("id", List.of(0))), List.of(), List.of()),
            new StreamsGroupMemberAssignment(List.of(), List.of(), List.of()), false);

        StreamsGroupDescription description = new StreamsGroupDescription(
            group,
            0,
            0,
            0,
            List.of(new StreamsGroupSubtopologyDescription("id", List.of("topic1"), List.of(), Map.of(), Map.of())),
            List.of(member), state, new Node(0, "host", 0), null,
            Optional.empty(), StreamsGroupTopologyDescriptionStatus.NOT_REQUESTED, Optional.empty());

        Admin admin = mock(KafkaAdminClient.class);
        DescribeStreamsGroupsResult describeResult = mock(DescribeStreamsGroupsResult.class);
        when(admin.describeStreamsGroups(eq(List.of(group)), any(DescribeStreamsGroupsOptions.class)))
            .thenReturn(describeResult);
        when(describeResult.all()).thenReturn(completedFuture(Map.of(group, description)));

        ListOffsetsResult startOffsets = mock(ListOffsetsResult.class);
        ListOffsetsResult endOffsets = mock(ListOffsetsResult.class);

        when(startOffsets.all()).thenReturn(completedFuture(Map.of(tp, new ListOffsetsResult.ListOffsetsResultInfo(10, -1, Optional.empty()))));
        when(endOffsets.all()).thenReturn(completedFuture(Map.of(tp, new ListOffsetsResult.ListOffsetsResultInfo(30, -1, Optional.empty()))));
        when(admin.listOffsets(anyMap(), any(ListOffsetsOptions.class))).thenReturn(startOffsets, endOffsets);

        ListStreamsGroupOffsetsResult committedResult = mock(ListStreamsGroupOffsetsResult.class);
        when(admin.listStreamsGroupOffsets(anyMap(), any(ListStreamsGroupOffsetsOptions.class))).thenReturn(committedResult);
        when(committedResult.partitionsToOffsetAndMetadata(group)).thenReturn(completedFuture(Map.of()));

        StreamsGroupCommandOptions options = new StreamsGroupCommandOptions(
            new String[]{"--bootstrap-server", BOOTSTRAP_SERVERS, "--group", group, "--describe"});
        StreamsGroupCommand.StreamsGroupService service =
            new StreamsGroupCommand.StreamsGroupService(options, admin);

        Map.Entry<String, String> output = ToolsTestUtils.grabConsoleOutputAndError(() -> {
            try {
                assertEquals(0, service.describeGroups());
            } catch (ExecutionException | InterruptedException e) {
                throw new RuntimeException(e);
            }
        });

        assertTrue(output.getValue().contains(expectedWarning), output.getValue());

        service.close();
    }

    private static Stream<Arguments> groupStatesWithWarnings() {
        return Stream.of(Arguments.of(GroupState.ASSIGNING, "is rebalancing"), Arguments.of(GroupState.RECONCILING, "is rebalancing"), Arguments.of(GroupState.NOT_READY, "is not ready"));
    }

    @Test
    public void testDescribeStreamsGroupsPrintOffsets() throws Exception {
        String group = "foo-group";

        TopicPartition tp0 = new TopicPartition("topic1", 0);
        TopicPartition tp1 = new TopicPartition("topic1", 1);
        TopicPartition tp2 = new TopicPartition("topic1", 2);

        StreamsGroupMemberDescription member = new StreamsGroupMemberDescription(
            "foo", 0, Optional.empty(), Optional.empty(), "bar", "baz", 0, "qux",
            Optional.empty(), Map.of(), List.of(), List.of(),
            new StreamsGroupMemberAssignment(List.of(new StreamsGroupMemberAssignment.TaskIds("id", List.of(0, 1))), List.of(), List.of()),
            new StreamsGroupMemberAssignment(List.of(), List.of(), List.of()), false);

        StreamsGroupDescription description = new StreamsGroupDescription(
            group,
            0,
            0,
            0,
            List.of(new StreamsGroupSubtopologyDescription("id", List.of("topic1"), List.of(), Map.of(), Map.of())),
            List.of(member), GroupState.STABLE, new Node(0, "host", 0), null,
            Optional.empty(), StreamsGroupTopologyDescriptionStatus.NOT_REQUESTED, Optional.empty());

        Admin admin = mock(KafkaAdminClient.class);
        DescribeStreamsGroupsResult describeResult = mock(DescribeStreamsGroupsResult.class);
        when(admin.describeStreamsGroups(eq(List.of(group)), any(DescribeStreamsGroupsOptions.class))).thenReturn(describeResult);
        when(describeResult.all()).thenReturn(completedFuture(Map.of(group, description)));

        ListOffsetsResult startOffsets = mock(ListOffsetsResult.class);
        ListOffsetsResult endOffsets = mock(ListOffsetsResult.class);

        Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> startOffsetMap = new LinkedHashMap<>();
        startOffsetMap.put(tp2, new ListOffsetsResult.ListOffsetsResultInfo(30, -1, Optional.empty()));
        startOffsetMap.put(tp1, new ListOffsetsResult.ListOffsetsResultInfo(20, -1, Optional.empty()));
        startOffsetMap.put(tp0, new ListOffsetsResult.ListOffsetsResultInfo(10, -1, Optional.empty()));

        Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> endOffsetMap = new LinkedHashMap<>();
        endOffsetMap.put(tp2, new ListOffsetsResult.ListOffsetsResultInfo(50, -1, Optional.empty()));
        endOffsetMap.put(tp1, new ListOffsetsResult.ListOffsetsResultInfo(40, -1, Optional.empty()));
        endOffsetMap.put(tp0, new ListOffsetsResult.ListOffsetsResultInfo(30, -1, Optional.empty()));

        when(startOffsets.all()).thenReturn(completedFuture(startOffsetMap));
        when(endOffsets.all()).thenReturn(completedFuture(endOffsetMap));
        when(admin.listOffsets(anyMap(), any(ListOffsetsOptions.class))).thenReturn(startOffsets, endOffsets);

        ListStreamsGroupOffsetsResult committedResult = mock(ListStreamsGroupOffsetsResult.class);
        Map<TopicPartition, OffsetAndMetadata> committedOffsets = new HashMap<>();
        committedOffsets.put(tp1, new OffsetAndMetadata(12));
        committedOffsets.put(tp2, new OffsetAndMetadata(20));

        when(admin.listStreamsGroupOffsets(anyMap(), any(ListStreamsGroupOffsetsOptions.class))).thenReturn(committedResult);
        when(committedResult.partitionsToOffsetAndMetadata(group)).thenReturn(completedFuture(committedOffsets));

        StreamsGroupCommandOptions options = new StreamsGroupCommandOptions(
            new String[]{"--bootstrap-server", BOOTSTRAP_SERVERS, "--group", group, "--describe"});
        StreamsGroupCommand.StreamsGroupService service =
            new StreamsGroupCommand.StreamsGroupService(options, admin);

        String output = ToolsTestUtils.grabConsoleOutput(() -> {
            try {
                assertEquals(0, service.describeGroups());
            } catch (ExecutionException | InterruptedException e) {
                throw new RuntimeException(e);
            }
        });

        assertTrue(output.contains("CURRENT-OFFSET"), output);
        assertTrue(output.contains("LOG-END-OFFSET"), output);
        assertTrue(output.contains("OFFSET-LAG"), output);
        assertTrue(output.contains("MEMBER"), output);
        assertTrue(output.contains("PROCESS"), output);
        assertTrue(output.contains("CLIENT-ID"), output);

        List<String> rows = output.lines().filter(line -> line.startsWith(group)).toList();

        assertEquals(3, rows.size());
        assertEquals(Arrays.asList("foo-group", "topic1", "0", "-", "30", "-", "foo", "qux", "bar"), Arrays.asList(rows.get(0).trim().split("\\s+")));
        assertEquals(Arrays.asList("foo-group", "topic1", "1", "12", "40", "28", "foo", "qux", "bar"), Arrays.asList(rows.get(1).trim().split("\\s+")));
        assertEquals(Arrays.asList("foo-group", "topic1", "2", "20", "50", "30", "-", "-", "-"), Arrays.asList(rows.get(2).trim().split("\\s+")));

        service.close();
    }

    @Test
    public void testDescribeEmptyStreamsGroupShowsCommittedOffsets() throws Exception {
        String groupId = "group1";
        TopicPartition tp = new TopicPartition("topic1", 0);
        // Use a dedicated admin mock so the listOffsets verification below only sees this test's calls.
        Admin adminClient = mock(KafkaAdminClient.class);

        ListOffsetsResult startOffset = mock(ListOffsetsResult.class);
        when(startOffset.all()).thenReturn(KafkaFuture.completedFuture(Map.of(tp, new ListOffsetsResult.ListOffsetsResultInfo(10, -1, Optional.empty()))));
        ListOffsetsResult endOffset = mock(ListOffsetsResult.class);
        when(endOffset.all()).thenReturn(KafkaFuture.completedFuture(Map.of(tp, new ListOffsetsResult.ListOffsetsResultInfo(30, -1, Optional.empty()))));
        when(adminClient.listOffsets(anyMap(), any(ListOffsetsOptions.class))).thenReturn(startOffset, endOffset);

        ListStreamsGroupOffsetsResult result = mock(ListStreamsGroupOffsetsResult.class);
        Map<TopicPartition, OffsetAndMetadata> committedOffsetsMap = new HashMap<>();
        committedOffsetsMap.put(tp, new OffsetAndMetadata(12, Optional.of(0), ""));
        when(adminClient.listStreamsGroupOffsets(anyMap(), any(ListStreamsGroupOffsetsOptions.class))).thenReturn(result);
        when(result.partitionsToOffsetAndMetadata(anyString())).thenReturn(KafkaFuture.completedFuture(committedOffsetsMap));

        // An empty group: no members, but the topology and the committed offsets are still there.
        StreamsGroupDescription emptyGroup = new StreamsGroupDescription(
            groupId,
            0,
            0,
            0,
            List.of(new StreamsGroupSubtopologyDescription("id", List.of("topic1"), List.of(), Map.of(), Map.of())),
            List.of(),
            GroupState.EMPTY,
            new Node(0, "host", 0),
            null,
            Optional.empty(),
            StreamsGroupTopologyDescriptionStatus.NOT_REQUESTED,
            Optional.empty());
        DescribeStreamsGroupsResult describeResult = mock(DescribeStreamsGroupsResult.class);
        when(adminClient.describeStreamsGroups(eq(List.of(groupId)), any(DescribeStreamsGroupsOptions.class))).thenReturn(describeResult);
        when(describeResult.all()).thenReturn(KafkaFuture.completedFuture(Map.of(groupId, emptyGroup)));

        StreamsGroupCommandOptions streamsGroupCommandOptions = new StreamsGroupCommandOptions(
            new String[]{"--bootstrap-server", BOOTSTRAP_SERVERS, "--group", groupId, "--describe", "--offsets", "--verbose"});
        StreamsGroupCommand.StreamsGroupService service = new StreamsGroupCommand.StreamsGroupService(streamsGroupCommandOptions, adminClient);

        Map.Entry<String, String> outputAndError = ToolsTestUtils.grabConsoleOutputAndError(() -> {
            try {
                service.describeGroups();
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        });
        String output = outputAndError.getKey();
        String error = outputAndError.getValue();

        // The partition with a committed offset is looked up even though no member is assigned to it.
        verify(adminClient, times(2)).listOffsets(argThat(specs -> specs.keySet().equals(Set.of(tp))), any(ListOffsetsOptions.class));
        assertTrue(error.contains("Streams group '" + groupId + "' has no active members."), error);
        assertFalse(output.contains("has no active members"), output);
        List<List<String>> rows = Arrays.stream(output.split("\n"))
            .map(String::trim)
            .filter(line -> line.startsWith(groupId))
            .map(line -> Arrays.asList(line.split("\\s+")))
            .toList();
        assertEquals(List.of(List.of(groupId, "topic1", "0", "12", "0", "30", "18", "-", "-", "-")), rows);

        service.close();
    }

    @Test
    public void testDescribeStableStreamsGroupIncludesCommittedUnassignedPartitions() throws Exception {
        String groupId = "group1";
        TopicPartition assigned = new TopicPartition("topic1", 0);
        TopicPartition unassigned = new TopicPartition("topic1", 1);
        // Use a dedicated admin mock so the listOffsets verification below only sees this test's calls.
        Admin adminClient = mock(KafkaAdminClient.class);

        ListOffsetsResult startOffset = mock(ListOffsetsResult.class);
        when(startOffset.all()).thenReturn(KafkaFuture.completedFuture(Map.of(
            assigned, new ListOffsetsResult.ListOffsetsResultInfo(0, -1, Optional.empty()),
            unassigned, new ListOffsetsResult.ListOffsetsResultInfo(0, -1, Optional.empty()))));
        ListOffsetsResult endOffset = mock(ListOffsetsResult.class);
        when(endOffset.all()).thenReturn(KafkaFuture.completedFuture(Map.of(
            assigned, new ListOffsetsResult.ListOffsetsResultInfo(20, -1, Optional.empty()),
            unassigned, new ListOffsetsResult.ListOffsetsResultInfo(40, -1, Optional.empty()))));
        when(adminClient.listOffsets(anyMap(), any(ListOffsetsOptions.class))).thenReturn(startOffset, endOffset);

        ListStreamsGroupOffsetsResult result = mock(ListStreamsGroupOffsetsResult.class);
        Map<TopicPartition, OffsetAndMetadata> committedOffsetsMap = new HashMap<>();
        committedOffsetsMap.put(assigned, new OffsetAndMetadata(15, Optional.of(0), ""));
        committedOffsetsMap.put(unassigned, new OffsetAndMetadata(25, Optional.of(0), ""));
        when(adminClient.listStreamsGroupOffsets(anyMap(), any(ListStreamsGroupOffsetsOptions.class))).thenReturn(result);
        when(result.partitionsToOffsetAndMetadata(anyString())).thenReturn(KafkaFuture.completedFuture(committedOffsetsMap));

        // A stable group whose only member owns topic1-0; topic1-1 has a committed offset but no owner.
        StreamsGroupMemberAssignment assignment = new StreamsGroupMemberAssignment(
            List.of(new StreamsGroupMemberAssignment.TaskIds("0", List.of(0))), List.of(), List.of());
        StreamsGroupMemberDescription member = new StreamsGroupMemberDescription("member", 0, Optional.empty(),
            Optional.empty(), "client", "host", 0, "process",
            Optional.empty(), Map.of(), List.of(), List.of(),
            assignment, assignment,
            false);
        StreamsGroupDescription stableGroup = new StreamsGroupDescription(
            groupId,
            0,
            0,
            0,
            List.of(new StreamsGroupSubtopologyDescription("0", List.of("topic1"), List.of(), Map.of(), Map.of())),
            List.of(member),
            GroupState.STABLE,
            new Node(0, "host", 0),
            null,
            Optional.empty(),
            StreamsGroupTopologyDescriptionStatus.NOT_REQUESTED,
            Optional.empty());

        StreamsGroupCommandOptions streamsGroupCommandOptions = new StreamsGroupCommandOptions(
            new String[]{"--bootstrap-server", BOOTSTRAP_SERVERS, "--group", groupId, "--describe"});
        StreamsGroupCommand.StreamsGroupService service = new StreamsGroupCommand.StreamsGroupService(streamsGroupCommandOptions, adminClient);

        Map<TopicPartition, StreamsGroupCommand.OffsetsInfo> offsets = service.getOffsets(stableGroup);

        verify(adminClient, times(2)).listOffsets(argThat(specs -> specs.keySet().equals(Set.of(assigned, unassigned))), any(ListOffsetsOptions.class));
        assertEquals(Map.of(
            assigned, new StreamsGroupCommand.OffsetsInfo(Optional.of(15L), Optional.of(0), 20L, Optional.of(5L), Optional.of("member"), Optional.of("process"), Optional.of("client")),
            unassigned, new StreamsGroupCommand.OffsetsInfo(Optional.of(25L), Optional.of(0), 40L, Optional.of(15L), Optional.empty(), Optional.empty(), Optional.empty())), offsets);

        service.close();
    }

    @Test
    public void testPrintEmptyGroupState() {
        assertFalse(StreamsGroupCommand.StreamsGroupService.isGroupStateValid(GroupState.EMPTY, 0));
        assertFalse(StreamsGroupCommand.StreamsGroupService.isGroupStateValid(GroupState.DEAD, 0));
        assertFalse(StreamsGroupCommand.StreamsGroupService.isGroupStateValid(GroupState.STABLE, 0));
        assertTrue(StreamsGroupCommand.StreamsGroupService.isGroupStateValid(GroupState.STABLE, 1));
        assertTrue(StreamsGroupCommand.StreamsGroupService.isGroupStateValid(GroupState.UNKNOWN, 1));
    }

    @Test
    public void testGroupStatesFromString() {
        Set<GroupState> result = StreamsGroupCommand.groupStatesFromString("empty");
        assertEquals(Set.of(GroupState.EMPTY), result);
        result = StreamsGroupCommand.groupStatesFromString("EMPTY");
        assertEquals(Set.of(GroupState.EMPTY), result);

        result = StreamsGroupCommand.groupStatesFromString("notready");
        assertEquals(Set.of(GroupState.NOT_READY), result);
        result = StreamsGroupCommand.groupStatesFromString("notReady");
        assertEquals(Set.of(GroupState.NOT_READY), result);

        result = StreamsGroupCommand.groupStatesFromString("assigning");
        assertEquals(Set.of(GroupState.ASSIGNING), result);
        result = StreamsGroupCommand.groupStatesFromString("ASSIGNING");
        assertEquals(Set.of(GroupState.ASSIGNING), result);

        result = StreamsGroupCommand.groupStatesFromString("RECONCILING");
        assertEquals(Set.of(GroupState.RECONCILING), result);
        result = StreamsGroupCommand.groupStatesFromString("reconCILING");
        assertEquals(Set.of(GroupState.RECONCILING), result);

        result = StreamsGroupCommand.groupStatesFromString("STABLE");
        assertEquals(Set.of(GroupState.STABLE), result);
        result = StreamsGroupCommand.groupStatesFromString("stable");
        assertEquals(Set.of(GroupState.STABLE), result);

        result = StreamsGroupCommand.groupStatesFromString("DEAD");
        assertEquals(Set.of(GroupState.DEAD), result);
        result = StreamsGroupCommand.groupStatesFromString("dead");
        assertEquals(Set.of(GroupState.DEAD), result);

        assertThrow("preparingRebalance");
        assertThrow("completingRebalance");
        assertThrow("bad, wrong");
        assertThrow("  bad, Stable");
        assertThrow("   ,   ,");
    }

    @Test
    public void testAdminRequestsForResetOffsets() {
        Admin adminClient = mock(KafkaAdminClient.class);
        String topic = "topic1";
        String groupId = "foo-group";
        List<String> args = List.of("--bootstrap-server", "localhost:9092", "--group", groupId, "--reset-offsets", "--input-topic", "topic1", "--to-latest");
        List<String> topics = List.of(topic);

        DescribeTopicsResult describeTopicsResult = mock(DescribeTopicsResult.class);
        when(adminClient.describeStreamsGroups(eq(List.of(groupId)), any(DescribeStreamsGroupsOptions.class)))
            .thenReturn(describeStreamsResult(groupId, GroupState.DEAD, topics));
        Map<String, TopicDescription> descriptions = Map.of(
            topic, new TopicDescription(topic, false, List.of(
                new TopicPartitionInfo(0, new Node(0, "localhost", 9092), List.of(), List.of()))
        ));
        when(adminClient.describeTopics(anyCollection(), any(DescribeTopicsOptions.class)))
            .thenReturn(describeTopicsResult);
        when(describeTopicsResult.allTopicNames()).thenReturn(completedFuture(descriptions));
        when(adminClient.listOffsets(anyMap(), any(ListOffsetsOptions.class)))
            .thenReturn(listOffsetsResult());
        ListGroupsResult listGroupsResult = listGroupResult(groupId);
        when(adminClient.listGroups(any(ListGroupsOptions.class))).thenReturn(listGroupsResult);
        StreamsGroupCommand.StreamsGroupService service = getStreamsGroupService(args.toArray(new String[0]), adminClient);
        Map<String, Map<TopicPartition, OffsetAndMetadata>> resetResult = service.resetOffsets();

        assertEquals(Set.of(groupId), resetResult.keySet());
        assertEquals(Set.of(new TopicPartition(topics.get(0), 0)),
            resetResult.get(groupId).keySet());

        verify(adminClient, times(1)).describeStreamsGroups(eq(List.of(groupId)), any(DescribeStreamsGroupsOptions.class));
        verify(adminClient, times(1)).describeTopics(eq(topics), any(DescribeTopicsOptions.class));
        verify(adminClient, times(1)).listOffsets(anyMap(), any(ListOffsetsOptions.class));
        verify(adminClient, times(0)).listStreamsGroupOffsets(anyMap(), any(ListStreamsGroupOffsetsOptions.class));

        service.close();
    }

    @Test
    public void testRetrieveInternalTopics() {
        String groupId = "foo-group";
        List<String> args = List.of("--bootstrap-server", "localhost:9092", "--group", groupId, "--delete");
        List<String> sourceTopics = List.of("source-topic1", "source-topic2");
        List<String> repartitionSinkTopics = List.of("rep-sink-topic1", "rep-sink-topic2");
        Map<String, StreamsGroupSubtopologyDescription.TopicInfo> stateChangelogTopics = Map.of(
            groupId + "-1-changelog", mock(StreamsGroupSubtopologyDescription.TopicInfo.class),
            "some-pre-fix" + "-changelog", mock(StreamsGroupSubtopologyDescription.TopicInfo.class),
            groupId + "-2-changelog", mock(StreamsGroupSubtopologyDescription.TopicInfo.class));
        Map<String, StreamsGroupSubtopologyDescription.TopicInfo> repartitionSourceTopics = Map.of(
            groupId + "-1-repartition", mock(StreamsGroupSubtopologyDescription.TopicInfo.class),
            groupId + "-some-thing", mock(StreamsGroupSubtopologyDescription.TopicInfo.class),
            groupId + "-2-repartition", mock(StreamsGroupSubtopologyDescription.TopicInfo.class));


        Map<String, StreamsGroupDescription> resultMap = new HashMap<>();
        resultMap.put(groupId, new StreamsGroupDescription(
            groupId,
            0,
            0,
            0,
            List.of(new StreamsGroupSubtopologyDescription("subtopology1", sourceTopics, repartitionSinkTopics, stateChangelogTopics, repartitionSourceTopics)),
            List.of(),
            GroupState.DEAD,
            new Node(0, "localhost", 9092),
            null,
            Optional.empty(),
            StreamsGroupTopologyDescriptionStatus.NOT_REQUESTED,
            Optional.empty()));
        DescribeStreamsGroupsResult result = mock(DescribeStreamsGroupsResult.class);
        when(result.all()).thenReturn(KafkaFuture.completedFuture(resultMap));
        when(ADMIN_CLIENT.describeStreamsGroups(anyCollection(), any(DescribeStreamsGroupsOptions.class))).thenReturn(result);

        StreamsGroupCommand.StreamsGroupService service = getStreamsGroupService(args.toArray(new String[0]));
        Map<String, List<String>> internalTopics = service.retrieveInternalTopics(List.of(groupId));

        assertNotNull(internalTopics.get(groupId));
        assertEquals(4, internalTopics.get(groupId).size());
        assertEquals(Set.of(groupId + "-1-changelog", groupId + "-2-changelog", groupId + "-1-repartition", groupId + "-2-repartition"),
            new HashSet<>(internalTopics.get(groupId)));
        assertFalse(internalTopics.get(groupId).stream().anyMatch(List.of("some-pre-fix-changelog", groupId + "-some-thing")::contains));
        assertFalse(internalTopics.get(groupId).stream().anyMatch(sourceTopics::contains));
        assertFalse(internalTopics.get(groupId).stream().anyMatch(repartitionSinkTopics::contains));

        service.close();
    }

    @Test
    public void testDeleteStreamsGroup() {
        Admin adminClient = mock(KafkaAdminClient.class);
        String groupId = "foo-group";
        List<String> args = List.of("--bootstrap-server", "localhost:9092", "--group", groupId, "--delete", "--delete-all-internal-topics");

        DeleteStreamsGroupsResult deleteStreamsGroupsResult = mock(DeleteStreamsGroupsResult.class);
        when(adminClient.deleteStreamsGroups(eq(List.of(groupId)), any(DeleteStreamsGroupsOptions.class))).thenReturn(deleteStreamsGroupsResult);
        when(deleteStreamsGroupsResult.deletedGroups()).thenReturn(Map.of(groupId, KafkaFuture.completedFuture(null)));
        DeleteTopicsResult deleteTopicsResult = mock(DeleteTopicsResult.class);
        when(deleteTopicsResult.all()).thenReturn(KafkaFuture.completedFuture(null));
        when(adminClient.deleteTopics(anyCollection(), any(DeleteTopicsOptions.class))).thenReturn(deleteTopicsResult);
        DescribeStreamsGroupsResult describeStreamsGroupsResult = mock(DescribeStreamsGroupsResult.class);
        when(describeStreamsGroupsResult.all()).thenReturn(KafkaFuture.completedFuture(Map.of(groupId, mock(StreamsGroupDescription.class))));
        when(adminClient.describeStreamsGroups(any(), any(DescribeStreamsGroupsOptions.class))).thenReturn(describeStreamsGroupsResult);
        ListGroupsResult listGroupsResult = mock(ListGroupsResult.class);
        when(adminClient.listGroups(any())).thenReturn(listGroupsResult);
        when(listGroupsResult.all()).thenReturn(KafkaFuture.completedFuture(List.of(new GroupListing(groupId, Optional.of(GroupType.STREAMS), "streams", Optional.of(GroupState.EMPTY)))));

        StreamsGroupCommand.StreamsGroupService service = getStreamsGroupService(args.toArray(new String[0]), adminClient);
        service.deleteGroups();

        verify(adminClient, times(1)).listGroups(any(ListGroupsOptions.class));
        verify(adminClient, times(1)).deleteStreamsGroups(eq(List.of(groupId)), any(DeleteStreamsGroupsOptions.class));
        verify(adminClient, times(1)).describeStreamsGroups(any(), any(DescribeStreamsGroupsOptions.class));
        // because of having 0 internal topics, we do not expect deleteTopics to be called
        verify(adminClient, times(0)).deleteTopics(anyCollection(), any(DeleteTopicsOptions.class));

        service.close();
    }

    @Test
    public void testDeleteNonStreamsGroup() {
        Admin adminClient = mock(KafkaAdminClient.class);
        String groupId = "foo-group";
        List<String> args = List.of("--bootstrap-server", "localhost:9092", "--group", groupId, "--delete");

        ListGroupsResult listGroupsResult = mock(ListGroupsResult.class);
        when(adminClient.listGroups(any())).thenReturn(listGroupsResult);
        when(listGroupsResult.all()).thenReturn(KafkaFuture.completedFuture(List.of()));

        StreamsGroupCommand.StreamsGroupService service = getStreamsGroupService(args.toArray(new String[0]), adminClient);
        Map<String, Throwable> result = service.deleteGroups();

        assertNotNull(result.get(groupId));
        assertEquals("Group '" + groupId + "' does not exist or is not a streams group.",
            result.get(groupId).getMessage());
        assertInstanceOf(IllegalArgumentException.class, result.get(groupId));
        verify(adminClient, times(1)).listGroups(any(ListGroupsOptions.class));
        // we do not expect any further API to be called
        verify(adminClient, times(0)).deleteStreamsGroups(eq(List.of(groupId)), any(DeleteStreamsGroupsOptions.class));
        verify(adminClient, times(0)).describeStreamsGroups(any(), any(DescribeStreamsGroupsOptions.class));
        verify(adminClient, times(0)).deleteTopics(anyCollection(), any(DeleteTopicsOptions.class));

        service.close();
    }

    @Test
    public void testResetOffsetsWithPartitionNotExist() {
        Admin adminClient = mock(KafkaAdminClient.class);
        String groupId = "foo-group";
        String topic = "topic";
        List<String> args = new ArrayList<>(List.of("--bootstrap-server", "localhost:9092", "--group", groupId, "--reset-offsets", "--input-topic", "topic:3", "--to-latest"));

        when(adminClient.describeStreamsGroups(eq(List.of(groupId)), any(DescribeStreamsGroupsOptions.class)))
            .thenReturn(describeStreamsResult(groupId, GroupState.DEAD, List.of(topic)));
        DescribeTopicsResult describeTopicsResult = mock(DescribeTopicsResult.class);

        Map<String, TopicDescription> descriptions = Map.of(
            topic, new TopicDescription(topic, false, List.of(
                new TopicPartitionInfo(0, new Node(0, "localhost", 9092), List.of(), List.of()))
        ));
        when(adminClient.describeTopics(anyCollection(), any(DescribeTopicsOptions.class)))
            .thenReturn(describeTopicsResult);
        when(describeTopicsResult.allTopicNames()).thenReturn(completedFuture(descriptions));
        StreamsGroupCommand.StreamsGroupService service = getStreamsGroupService(args.toArray(new String[0]), adminClient);
        assertThrows(UnknownTopicOrPartitionException.class, service::resetOffsets);
        service.close();
    }

    @Test
    public void testExitCodeOnInvalidOption() {
        String[] args = new String[]{"--invalid-option"};
        assertEquals(1, StreamsGroupCommand.execute(args));
    }

    @Test
    public void testExitCodeOnIllegalArguments() {
        String[] args = new String[]{"--bootstrap-server", BOOTSTRAP_SERVERS};
        assertEquals(1, StreamsGroupCommand.execute(args));
    }

    @Test
    public void testExitCodeOnExecutionException() {
        try (MockedStatic<StreamsGroupCommand> mockedStreamGroupCommand = mockStatic(StreamsGroupCommand.class)) {
            String[] args = new String[]{"--bootstrap-server", BOOTSTRAP_SERVERS, "--list"};
            mockedStreamGroupCommand.when(() -> StreamsGroupCommand.execute(any(String[].class))).thenCallRealMethod();
            mockedStreamGroupCommand.when(() -> StreamsGroupCommand.run(any(StreamsGroupCommandOptions.class))).thenThrow(new ExecutionException("ExecutionException", new RuntimeException()));

            assertEquals(1, StreamsGroupCommand.execute(args));

            mockedStreamGroupCommand.verify(() -> StreamsGroupCommand.run(any(StreamsGroupCommandOptions.class)));
        }
    }

    @Test
    public void testExitCodeOnInterruptedException() {
        try (MockedStatic<StreamsGroupCommand> mockedStreamGroupCommand = mockStatic(StreamsGroupCommand.class)) {
            String[] args = new String[]{"--bootstrap-server", BOOTSTRAP_SERVERS, "--list"};
            mockedStreamGroupCommand.when(() -> StreamsGroupCommand.execute(any(String[].class))).thenCallRealMethod();
            mockedStreamGroupCommand.when(() -> StreamsGroupCommand.run(any(StreamsGroupCommandOptions.class))).thenThrow(new InterruptedException("InterruptedException"));

            assertEquals(1, StreamsGroupCommand.execute(args));

            mockedStreamGroupCommand.verify(() -> StreamsGroupCommand.run(any(StreamsGroupCommandOptions.class)));
        }
    }

    @Test
    public void testGetCommittedOffsetsIncludesRepartitionTopics() {
        String groupId = "test-group";
        String sourceTopic = "source-topic";
        String repartitionTopic = "repartition-topic";
        String changelogTopic = "changelog-topic";
        String outputTopic = "output-topic";

        // Set up describe streams groups to return both source and repartition topics
        StreamsGroupDescription groupDescription = new StreamsGroupDescription(
            groupId,
            0,
            0,
            0,
            List.of(new StreamsGroupSubtopologyDescription(
                "subtopology-0",
                List.of(sourceTopic),
                List.of(),
                Map.of(changelogTopic, mock(StreamsGroupSubtopologyDescription.TopicInfo.class)),
                Map.of(repartitionTopic, mock(StreamsGroupSubtopologyDescription.TopicInfo.class))
            )),
            List.of(),
            GroupState.STABLE,
            new Node(0, "localhost", 9092),
            null,
            Optional.empty(),
            StreamsGroupTopologyDescriptionStatus.NOT_REQUESTED,
            Optional.empty()
        );

        // Set up list offsets to return offsets for all topics including those that should be filtered
        ListStreamsGroupOffsetsResult offsetsResult = mock(ListStreamsGroupOffsetsResult.class);
        Map<TopicPartition, OffsetAndMetadata> allOffsets = new HashMap<>();
        allOffsets.put(new TopicPartition(sourceTopic, 0), new OffsetAndMetadata(10, Optional.of(0), ""));
        allOffsets.put(new TopicPartition(repartitionTopic, 0), new OffsetAndMetadata(20, Optional.of(1), ""));
        allOffsets.put(new TopicPartition(changelogTopic, 0), new OffsetAndMetadata(30, Optional.of(2), ""));
        allOffsets.put(new TopicPartition(outputTopic, 0), new OffsetAndMetadata(40, Optional.of(3), ""));

        when(offsetsResult.partitionsToOffsetAndMetadata(groupId)).thenReturn(KafkaFuture.completedFuture(allOffsets));
        when(ADMIN_CLIENT.listStreamsGroupOffsets(anyMap(), any(ListStreamsGroupOffsetsOptions.class)))
            .thenReturn(offsetsResult);

        StreamsGroupCommandOptions opts = new StreamsGroupCommandOptions(
            new String[]{"--bootstrap-server", BOOTSTRAP_SERVERS, "--group", groupId, "--describe"});
        StreamsGroupCommand.StreamsGroupService service = new StreamsGroupCommand.StreamsGroupService(opts, ADMIN_CLIENT);

        Map<TopicPartition, OffsetAndMetadata> committedOffsets = service.getCommittedOffsets(groupDescription);

        // Should include source topic and repartition topic, but not changelog or output topics
        assertEquals(2, committedOffsets.size());
        assertTrue(committedOffsets.containsKey(new TopicPartition(sourceTopic, 0)));
        assertTrue(committedOffsets.containsKey(new TopicPartition(repartitionTopic, 0)));
        assertFalse(committedOffsets.containsKey(new TopicPartition(changelogTopic, 0)));
        assertFalse(committedOffsets.containsKey(new TopicPartition(outputTopic, 0)));

        assertEquals(10, committedOffsets.get(new TopicPartition(sourceTopic, 0)).offset());
        assertEquals(20, committedOffsets.get(new TopicPartition(repartitionTopic, 0)).offset());

        service.close();
    }

    @Test
    public void testGetCommittedOffsetsWithMultipleSubtopologies() {
        String groupId = "multi-subtopology-group";
        String source1 = "source-1";
        String source2 = "source-2";
        String repartition1 = "repartition-1";
        String repartition2 = "repartition-2";

        // Set up describe streams groups with multiple subtopologies
        StreamsGroupDescription groupDescription = new StreamsGroupDescription(
            groupId,
            0,
            0,
            0,
            List.of(
                new StreamsGroupSubtopologyDescription(
                    "subtopology-0",
                    List.of(source1),
                    List.of(),
                    Map.of(),
                    Map.of(repartition1, mock(StreamsGroupSubtopologyDescription.TopicInfo.class))
                ),
                new StreamsGroupSubtopologyDescription(
                    "subtopology-1",
                    List.of(source2),
                    List.of(),
                    Map.of(),
                    Map.of(repartition2, mock(StreamsGroupSubtopologyDescription.TopicInfo.class))
                )
            ),
            List.of(),
            GroupState.STABLE,
            new Node(0, "localhost", 9092),
            null,
            Optional.empty(),
            StreamsGroupTopologyDescriptionStatus.NOT_REQUESTED,
            Optional.empty()
        );

        // Set up list offsets to return offsets for all source and repartition topics
        ListStreamsGroupOffsetsResult offsetsResult = mock(ListStreamsGroupOffsetsResult.class);
        Map<TopicPartition, OffsetAndMetadata> allOffsets = new HashMap<>();
        allOffsets.put(new TopicPartition(source1, 0), new OffsetAndMetadata(10, Optional.of(0), ""));
        allOffsets.put(new TopicPartition(source2, 0), new OffsetAndMetadata(20, Optional.of(1), ""));
        allOffsets.put(new TopicPartition(repartition1, 0), new OffsetAndMetadata(30, Optional.of(2), ""));
        allOffsets.put(new TopicPartition(repartition2, 0), new OffsetAndMetadata(40, Optional.of(3), ""));

        when(offsetsResult.partitionsToOffsetAndMetadata(groupId)).thenReturn(KafkaFuture.completedFuture(allOffsets));
        when(ADMIN_CLIENT.listStreamsGroupOffsets(anyMap(), any(ListStreamsGroupOffsetsOptions.class)))
            .thenReturn(offsetsResult);

        StreamsGroupCommandOptions opts = new StreamsGroupCommandOptions(
            new String[]{"--bootstrap-server", BOOTSTRAP_SERVERS, "--group", groupId, "--describe"});
        StreamsGroupCommand.StreamsGroupService service = new StreamsGroupCommand.StreamsGroupService(opts, ADMIN_CLIENT);

        Map<TopicPartition, OffsetAndMetadata> committedOffsets = service.getCommittedOffsets(groupDescription);

        // Should include all source topics and repartition topics from both subtopologies
        assertEquals(4, committedOffsets.size());
        assertTrue(committedOffsets.containsKey(new TopicPartition(source1, 0)));
        assertTrue(committedOffsets.containsKey(new TopicPartition(source2, 0)));
        assertTrue(committedOffsets.containsKey(new TopicPartition(repartition1, 0)));
        assertTrue(committedOffsets.containsKey(new TopicPartition(repartition2, 0)));

        service.close();
    }

    private ListGroupsResult listGroupResult(String groupId) {
        ListGroupsResult listGroupsResult = mock(ListGroupsResult.class);
        when(listGroupsResult.all()).thenReturn(KafkaFuture.completedFuture(List.of(
            new GroupListing(groupId, Optional.of(GroupType.STREAMS), "streams", Optional.of(GroupState.DEAD))
        )));
        return listGroupsResult;
    }

    StreamsGroupCommand.StreamsGroupService getStreamsGroupService(String[] args) {
        StreamsGroupCommandOptions opts = new StreamsGroupCommandOptions(args);
        return new StreamsGroupCommand.StreamsGroupService(opts, ADMIN_CLIENT);
    }

    StreamsGroupCommand.StreamsGroupService getStreamsGroupService(String[] args, Admin adminClient) {
        StreamsGroupCommandOptions opts = new StreamsGroupCommandOptions(args);
        return new StreamsGroupCommand.StreamsGroupService(opts, adminClient);
    }

    private static void assertThrow(final String wrongState) {
        final Set<String> validStates = Set.of("Assigning", "Dead", "Empty", "Reconciling", "Stable", "NotReady");

        final Exception exception = assertThrows(IllegalArgumentException.class, () -> StreamsGroupCommand.groupStatesFromString(wrongState));

        assertTrue(exception.getMessage().contains(" Valid states are: "));

        final String[] exceptionMessage = exception.getMessage().split(" Valid states are: ");
        assertEquals("Invalid state list '" + wrongState + "'.", exceptionMessage[0]);
        assertEquals(validStates, Arrays.stream(exceptionMessage[1].split(","))
            .map(String::trim)
            .collect(Collectors.toSet()));
    }

    private DescribeStreamsGroupsResult describeStreamsResult(String groupId, GroupState groupState, List<String> sourceTopics) {
        StreamsGroupMemberDescription memberDescription = new StreamsGroupMemberDescription("foo", 0, Optional.empty(),
            Optional.empty(), "bar", "baz", 0, "qux",
            Optional.empty(), Map.of(), List.of(), List.of(),
            new StreamsGroupMemberAssignment(List.of(), List.of(), List.of()), new StreamsGroupMemberAssignment(List.of(), List.of(), List.of()),
            false);
        StreamsGroupDescription description = new StreamsGroupDescription(groupId,
            0,
            0,
            0,
            List.of(new StreamsGroupSubtopologyDescription("subtopologyId", sourceTopics, List.of(), Map.of(), Map.of())),
            List.of(memberDescription),
            groupState,
            new Node(1, "localhost", 9092),
            Set.of(),
            Optional.empty(),
            StreamsGroupTopologyDescriptionStatus.NOT_REQUESTED,
            Optional.empty());
        KafkaFutureImpl<StreamsGroupDescription> future = new KafkaFutureImpl<>();
        future.complete(description);
        return new DescribeStreamsGroupsResult(Map.of(groupId, future));
    }

    private ListOffsetsResult listOffsetsResult() {
        List<TopicPartition> topicPartitions = new ArrayList<>();
        topicPartitions.add(new TopicPartition("topic1", 0));
        ListOffsetsResult.ListOffsetsResultInfo resultInfo = new ListOffsetsResult.ListOffsetsResultInfo(100, System.currentTimeMillis(), Optional.of(1));
        Map<TopicPartition, KafkaFuture<ListOffsetsResult.ListOffsetsResultInfo>> futures = topicPartitions.stream().collect(Collectors.toMap(
            Function.identity(),
            __ -> KafkaFuture.completedFuture(resultInfo)));
        return new ListOffsetsResult(futures);
    }
}