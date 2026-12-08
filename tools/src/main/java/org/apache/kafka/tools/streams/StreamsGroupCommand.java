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

import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.admin.AbstractOptions;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AlterStreamsGroupOffsetsOptions;
import org.apache.kafka.clients.admin.DeleteStreamsGroupOffsetsOptions;
import org.apache.kafka.clients.admin.DeleteStreamsGroupOffsetsResult;
import org.apache.kafka.clients.admin.DeleteStreamsGroupsOptions;
import org.apache.kafka.clients.admin.DeleteTopicsOptions;
import org.apache.kafka.clients.admin.DeleteTopicsResult;
import org.apache.kafka.clients.admin.DescribeConsumerGroupsOptions;
import org.apache.kafka.clients.admin.DescribeShareGroupsOptions;
import org.apache.kafka.clients.admin.DescribeStreamsGroupsOptions;
import org.apache.kafka.clients.admin.DescribeStreamsGroupsResult;
import org.apache.kafka.clients.admin.DescribeTopicsOptions;
import org.apache.kafka.clients.admin.DescribeTopicsResult;
import org.apache.kafka.clients.admin.GroupListing;
import org.apache.kafka.clients.admin.ListGroupsOptions;
import org.apache.kafka.clients.admin.ListGroupsResult;
import org.apache.kafka.clients.admin.ListOffsetsOptions;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.ListStreamsGroupOffsetsOptions;
import org.apache.kafka.clients.admin.ListStreamsGroupOffsetsSpec;
import org.apache.kafka.clients.admin.ListTopicsOptions;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.StreamsGroupDescription;
import org.apache.kafka.clients.admin.StreamsGroupMemberAssignment;
import org.apache.kafka.clients.admin.StreamsGroupMemberDescription;
import org.apache.kafka.clients.admin.StreamsGroupSubtopologyDescription;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.GroupState;
import org.apache.kafka.common.GroupType;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.ApiException;
import org.apache.kafka.common.errors.GroupIdNotFoundException;
import org.apache.kafka.common.errors.GroupNotEmptyException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.apache.kafka.common.errors.UnsupportedVersionException;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.utils.Utils;
import org.apache.kafka.common.utils.internals.Exit;
import org.apache.kafka.server.util.CommandLineUtils;
import org.apache.kafka.tools.GroupOffsetsResetter;
import org.apache.kafka.tools.consumer.group.CsvUtils;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectWriter;

import java.io.IOException;
import java.io.PrintStream;
import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import joptsimple.OptionException;


public class StreamsGroupCommand {

    static final String MISSING_COLUMN_VALUE = "-";

    public static void main(String[] args) {
        Exit.exit(execute(args));
    }

    public static int execute(String[] args) {
        StreamsGroupCommandOptions opts = null;
        int exitCode = 0;
        try {
            opts = new StreamsGroupCommandOptions(args);
            opts.checkArgs();
            // should have exactly one action
            long numberOfActions = Stream.of(
                opts.listOpt,
                opts.describeOpt,
                opts.resetOffsetsOpt,
                opts.deleteOpt,
                opts.deleteOffsetsOpt
            ).filter(opts.options::has).count();
            if (numberOfActions != 1)
                throw new IllegalArgumentException("Command must include exactly one action: --list, --describe, --delete, --reset-offsets, or --delete-offsets.");

            exitCode = run(opts);
        } catch (IllegalArgumentException | OptionException e) {
            System.err.println(e.getMessage());
            if (opts != null) {
                try {
                    opts.parser.printHelpOn(System.err);
                } catch (IOException ex) {
                    printError(e.getMessage(), Optional.of(ex));
                }
            }
            exitCode = 1;
        } catch (Throwable e) {
            PrintStream output = opts != null && opts.options.has(opts.resetOffsetsOpt) ? System.err : System.out;
            printError(output, "Executing streams group command failed due to " + e.getMessage(), Optional.of(e));
            exitCode = 1;
        }

        return exitCode;
    }

    public static int run(StreamsGroupCommandOptions opts) throws ExecutionException, InterruptedException {
        try (StreamsGroupService streamsGroupService = new StreamsGroupService(opts, Map.of())) {
            if (opts.options.has(opts.listOpt)) {
                streamsGroupService.listGroups();
            } else if (opts.options.has(opts.describeOpt)) {
                return streamsGroupService.describeGroups();
            } else if (opts.options.has(opts.resetOffsetsOpt)) {
                ResetResult reset = streamsGroupService.resetOffsets();
                Map<String, Map<TopicPartition, OffsetAndMetadata>> offsetsToReset = reset.offsets();
                if (opts.options.has(opts.exportOpt)) {
                    String exported = streamsGroupService.exportOffsetsToCsv(offsetsToReset);
                    System.out.println(exported);
                } else
                    printOffsetsToReset(offsetsToReset);
                return reset.deletionFailed() || offsetsToReset.values().stream().anyMatch(Map::isEmpty) ? 1 : 0;
            } else if (opts.options.has(opts.deleteOpt)) {
                streamsGroupService.deleteGroups();
            } else if (opts.options.has(opts.deleteOffsetsOpt)) {
                streamsGroupService.deleteOffsets();
            } else {
                throw new IllegalArgumentException("Unknown action!");
            }
        }
        return 0;
    }

    static void printOffsetsToReset(Map<String, Map<TopicPartition, OffsetAndMetadata>> groupAssignmentsToReset) {
        String format = "%n%-30s %-30s %-10s %-15s";
        if (!groupAssignmentsToReset.isEmpty()) {
            System.out.printf(format, "GROUP", "TOPIC", "PARTITION", "NEW-OFFSET");
        }

        groupAssignmentsToReset.forEach((groupId, assignment) ->
            assignment.forEach((streamsAssignment, offsetAndMetadata) ->
                System.out.printf(format,
                    groupId,
                    streamsAssignment.topic(),
                    streamsAssignment.partition(),
                    offsetAndMetadata.offset())));
        System.out.println();
    }

    static Set<GroupState> groupStatesFromString(String input) {
        Set<GroupState> parsedStates =
            Arrays.stream(input.split(",")).map(s -> GroupState.parse(s.trim())).collect(Collectors.toSet());
        Set<GroupState> validStates = GroupState.groupStatesForType(GroupType.STREAMS);
        if (!validStates.containsAll(parsedStates)) {
            throw new IllegalArgumentException("Invalid state list '" + input + "'. Valid states are: " +
                validStates.stream().map(GroupState::toString).collect(Collectors.joining(", ")));
        }
        return parsedStates;
    }

    public static void printError(String msg, Optional<Throwable> e) {
        printError(System.out, msg, e);
    }

    private static void printError(PrintStream stream, String msg, Optional<Throwable> e) {
        stream.println("\nError: " + msg);
        e.ifPresent(Throwable::printStackTrace);
    }

    record ResetResult(Map<String, Map<TopicPartition, OffsetAndMetadata>> offsets, boolean deletionFailed) { }

    // Visibility for testing
    static class StreamsGroupService implements AutoCloseable {
        final StreamsGroupCommandOptions opts;
        private final Admin adminClient;
        private final GroupOffsetsResetter groupOffsetsResetter;

        public StreamsGroupService(StreamsGroupCommandOptions opts, Map<String, String> configOverrides) {
            this.opts = opts;
            try {
                this.adminClient = createAdminClient(configOverrides);
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
            this.groupOffsetsResetter = new GroupOffsetsResetter(adminClient, opts.parser, getGroupOffsetsResetterOptions(opts), () -> System.err);
        }

        public StreamsGroupService(StreamsGroupCommandOptions opts, Admin adminClient) {
            this.opts = opts;
            this.adminClient = adminClient;
            this.groupOffsetsResetter = new GroupOffsetsResetter(adminClient, opts.parser, getGroupOffsetsResetterOptions(opts), () -> System.err);
        }

        private GroupOffsetsResetter.GroupOffsetsResetterOptions getGroupOffsetsResetterOptions(StreamsGroupCommandOptions opts) {
            return
                new GroupOffsetsResetter.GroupOffsetsResetterOptions(opts.options.valuesOf(opts.groupOpt),
                    opts.options.valuesOf(opts.resetToOffsetOpt),
                    opts.options.valuesOf(opts.resetFromFileOpt),
                    opts.options.valuesOf(opts.resetToDatetimeOpt),
                    opts.options.valueOf(opts.resetByDurationOpt),
                    opts.options.valueOf(opts.resetShiftByOpt),
                    opts.options.valueOf(opts.timeoutMsOpt));
        }

        public void listGroups() throws ExecutionException, InterruptedException {
            if (opts.options.has(opts.stateOpt)) {
                String stateValue = opts.options.valueOf(opts.stateOpt);
                Set<GroupState> states = (stateValue == null || stateValue.isEmpty())
                    ? Set.of()
                    : groupStatesFromString(stateValue);
                List<GroupListing> listings = listStreamsGroupsInStates(states);
                printGroupInfo(listings);
            } else
                listStreamsGroups().forEach(System.out::println);
        }

        List<String> listStreamsGroups() {
            try {
                ListGroupsResult result = adminClient.listGroups(new ListGroupsOptions()
                    .timeoutMs(opts.options.valueOf(opts.timeoutMsOpt).intValue())
                    .withTypes(Set.of(GroupType.STREAMS)));
                Collection<GroupListing> listings = result.all().get();
                return listings.stream().map(GroupListing::groupId).collect(Collectors.toList());
            } catch (InterruptedException | ExecutionException e) {
                throw new RuntimeException(e);
            }
        }

        List<GroupListing> listStreamsGroupsInStates(Set<GroupState> states) throws ExecutionException, InterruptedException {
            ListGroupsResult result = adminClient.listGroups(new ListGroupsOptions()
                .timeoutMs(opts.options.valueOf(opts.timeoutMsOpt).intValue())
                .withTypes(Set.of(GroupType.STREAMS))
                .inGroupStates(states));
            return new ArrayList<>(result.all().get());
        }

        private void printGroupInfo(List<GroupListing> groups) {
            // find proper columns width
            int maxGroupLen = 15;
            for (GroupListing group : groups) {
                maxGroupLen = Math.max(maxGroupLen, group.groupId().length());
            }
            System.out.printf("%" + (-maxGroupLen) + "s %s\n", "GROUP", "STATE");
            for (GroupListing group : groups) {
                String groupId = group.groupId();
                String state = group.groupState().orElse(GroupState.UNKNOWN).toString();
                System.out.printf("%" + (-maxGroupLen) + "s %s\n", groupId, state);
            }
        }

        public int describeGroups() throws ExecutionException, InterruptedException {
            List<String> groupIds = opts.options.has(opts.allGroupsOpt)
                ? new ArrayList<>(listStreamsGroups())
                : new ArrayList<>(opts.options.valuesOf(opts.groupOpt));
            int exitCode = 0;
            if (!groupIds.isEmpty()) {
                boolean topology = opts.options.has(opts.topologyOpt);
                for (String groupId : groupIds) {
                    StreamsGroupDescription description = getDescribeGroup(groupId, topology);
                    boolean verbose = opts.options.has(opts.verboseOpt);
                    if (topology) {
                        if (!printTopology(description)) {
                            exitCode = 1;
                        }
                    } else if (opts.options.has(opts.membersOpt)) {
                        printMembers(description, verbose);
                    } else if (opts.options.has(opts.stateOpt)) {
                        printStates(description, verbose);
                    } else {
                        printOffsets(description, verbose);
                    }
                }
            }
            return exitCode;
        }

        StreamsGroupDescription getDescribeGroup(String group) throws ExecutionException, InterruptedException {
            return getDescribeGroup(group, false);
        }

        StreamsGroupDescription getDescribeGroup(String group, boolean includeTopologyDescription) throws ExecutionException, InterruptedException {
            DescribeStreamsGroupsResult result = adminClient.describeStreamsGroups(
                List.of(group),
                withTimeoutMs(new DescribeStreamsGroupsOptions().includeTopologyDescription(includeTopologyDescription)));
            Map<String, StreamsGroupDescription> descriptionMap = result.all().get();
            return descriptionMap.get(group);
        }

        /**
         * Prints the topology description for the given group. Returns {@code true} if a description was available and
         * printed, {@code false} otherwise (so the caller can surface a non-zero exit code).
         */
        private boolean printTopology(StreamsGroupDescription description) {
            switch (description.topologyDescriptionStatus()) {
                case AVAILABLE:
                    System.out.println(TopologyDescriptionFormatter.format(description.topologyDescription().orElseThrow()));
                    return true;
                case NOT_STORED:
                    printError("No topology description is stored for streams group '" + description.groupId() + "'.", Optional.empty());
                    return false;
                case ERROR:
                    printError("The broker failed to fetch the topology description for streams group '" + description.groupId()
                        + "'. See the broker logs for details.", Optional.empty());
                    return false;
                default:
                    printError("No topology description is available for streams group '" + description.groupId()
                        + "' (status: " + description.topologyDescriptionStatus() + ").", Optional.empty());
                    return false;
            }
        }

        private void printMembers(StreamsGroupDescription description, boolean verbose) {
            final int groupLen = Math.max(15, description.groupId().length());
            int maxMemberIdLen = 15, maxHostLen = 15, maxClientIdLen = 15;
            Collection<StreamsGroupMemberDescription> members = description.members();
            maybePrintEmptyGroupState(description.groupId(), description.groupState());
            if (isGroupStateValid(description.groupState(), description.members().size())) {
                for (StreamsGroupMemberDescription member : members) {
                    maxMemberIdLen = Math.max(maxMemberIdLen, member.memberId().length());
                    maxHostLen = Math.max(maxHostLen, member.processId().length());
                    maxClientIdLen = Math.max(maxClientIdLen, member.clientId().length());
                }

                if (!verbose) {
                    String fmt = "%" + -groupLen + "s %" + -maxMemberIdLen + "s %" + -maxHostLen + "s %" + -maxClientIdLen + "s %s\n";
                    System.out.printf(fmt, "GROUP", "MEMBER", "PROCESS", "CLIENT-ID", "ASSIGNMENTS");
                    for (StreamsGroupMemberDescription member : members) {
                        System.out.printf(fmt, description.groupId(), member.memberId(), member.processId(), member.clientId(),
                            getTasksForPrinting(member.assignment(), Optional.empty()));
                    }
                } else {
                    final int targetAssignmentEpochLen = 25, topologyEpochLen = 15, memberProtocolLen = 15, memberEpochLen = 15;
                    String fmt = "%" + -groupLen + "s %" + -targetAssignmentEpochLen + "s %" + -topologyEpochLen + "s%" + -maxMemberIdLen
                        + "s %" + -memberProtocolLen + "s %" + -memberEpochLen + "s %" + -maxHostLen + "s %" + -maxClientIdLen + "s %s\n";
                    System.out.printf(fmt, "GROUP", "TARGET-ASSIGNMENT-EPOCH", "TOPOLOGY-EPOCH", "MEMBER", "MEMBER-PROTOCOL", "MEMBER-EPOCH", "PROCESS", "CLIENT-ID", "ASSIGNMENTS");
                    for (StreamsGroupMemberDescription member : members) {
                        System.out.printf(fmt, description.groupId(), description.targetAssignmentEpoch(), description.topologyEpoch(), member.memberId(),
                            member.isClassic() ? "classic" : "streams", member.memberEpoch(), member.processId(), member.clientId(), getTasksForPrinting(member.assignment(), Optional.of(member.targetAssignment())));
                    }
                }
            }
        }

        String exportOffsetsToCsv(Map<String, Map<TopicPartition, OffsetAndMetadata>> assignments) {
            boolean isSingleGroupQuery = opts.options.valuesOf(opts.groupOpt).size() == 1;
            ObjectWriter csvWriter = isSingleGroupQuery
                ? CsvUtils.writerFor(CsvUtils.CsvRecordNoGroup.class)
                : CsvUtils.writerFor(CsvUtils.CsvRecordWithGroup.class);

            return assignments.entrySet().stream().flatMap(e -> {
                String groupId = e.getKey();
                Map<TopicPartition, OffsetAndMetadata> partitionInfo = e.getValue();

                return partitionInfo.entrySet().stream().map(e1 -> {
                    TopicPartition k = e1.getKey();
                    OffsetAndMetadata v = e1.getValue();
                    Object csvRecord = isSingleGroupQuery
                        ? new CsvUtils.CsvRecordNoGroup(k.topic(), k.partition(), v.offset())
                        : new CsvUtils.CsvRecordWithGroup(groupId, k.topic(), k.partition(), v.offset());

                    try {
                        return csvWriter.writeValueAsString(csvRecord);
                    } catch (JsonProcessingException err) {
                        throw new RuntimeException(err);
                    }
                });
            }).collect(Collectors.joining());
        }

        private String prepareTaskType(List<StreamsGroupMemberAssignment.TaskIds> tasks, String taskType) {
            if (tasks.isEmpty()) {
                return "";
            }
            StringBuilder builder = new StringBuilder(taskType).append(": ");
            for (StreamsGroupMemberAssignment.TaskIds taskIds : tasks) {
                builder.append(taskIds.subtopologyId()).append(":[");
                builder.append(taskIds.partitions().stream().map(String::valueOf).collect(Collectors.joining(",")));
                builder.append("]; ");
            }
            return builder.toString();
        }

        private String getTasksForPrinting(StreamsGroupMemberAssignment assignment, Optional<StreamsGroupMemberAssignment> targetAssignment) {
            StringBuilder builder = new StringBuilder();
            builder.append(prepareTaskType(assignment.activeTasks(), "ACTIVE"))
                .append(prepareTaskType(assignment.standbyTasks(), "STANDBY"))
                .append(prepareTaskType(assignment.warmupTasks(), "WARMUP"));
            targetAssignment.ifPresent(target -> builder.append(prepareTaskType(target.activeTasks(), "TARGET-ACTIVE"))
                .append(prepareTaskType(target.standbyTasks(), "TARGET-STANDBY"))
                .append(prepareTaskType(target.warmupTasks(), "TARGET-WARMUP")));
            return builder.toString();
        }

        private void printStates(StreamsGroupDescription description, boolean verbose) {
            maybePrintEmptyGroupState(description.groupId(), description.groupState());

            final int groupLen = Math.max(15, description.groupId().length());
            String coordinator = description.coordinator().host() + ":" + description.coordinator().port() + " (" + description.coordinator().idString() + ")";

            final int coordinatorLen = Math.max(25, coordinator.length());
            final int stateLen = 25;
            String assignor = description.assignorName().orElse("");
            final int assignorLen = Math.max(15, assignor.length());
            if (!verbose) {
                String fmt = "%" + -groupLen + "s %" + -coordinatorLen + "s %" + -assignorLen + "s %" + -stateLen + "s %s\n";
                System.out.printf(fmt, "GROUP", "COORDINATOR (ID)", "ASSIGNOR", "STATE", "#MEMBERS");
                System.out.printf(fmt, description.groupId(), coordinator, assignor, description.groupState().toString(), description.members().size());
            } else {
                final int groupEpochLen = 15, targetAssignmentEpochLen = 25;
                String fmt = "%" + -groupLen + "s %" + -coordinatorLen + "s %" + -assignorLen + "s %" + -stateLen + "s %" + -groupEpochLen + "s %" + -targetAssignmentEpochLen + "s %s\n";
                System.out.printf(fmt, "GROUP", "COORDINATOR (ID)", "ASSIGNOR", "STATE", "GROUP-EPOCH", "TARGET-ASSIGNMENT-EPOCH", "#MEMBERS");
                System.out.printf(fmt, description.groupId(), coordinator, assignor, description.groupState().toString(), description.groupEpoch(), description.targetAssignmentEpoch(), description.members().size());
            }
        }

        private void printOffsets(StreamsGroupDescription description, boolean verbose) throws ExecutionException, InterruptedException {
            Map<TopicPartition, OffsetsInfo> offsets = getOffsets(description);
            maybePrintEmptyGroupState(description.groupId(), description.groupState());
            if (isGroupStateValid(description.groupState(), offsets.size())) {
                final int groupLen = Math.max(15, description.groupId().length());
                int maxTopicLen = 15;
                for (TopicPartition topicPartition : offsets.keySet()) {
                    maxTopicLen = Math.max(maxTopicLen, topicPartition.topic().length());
                }
                final int maxPartitionLen = 10;
                if (!verbose) {
                    String fmt = "%" + -groupLen + "s %" + -maxTopicLen + "s %" + -maxPartitionLen + "s %s\n";
                    System.out.printf(fmt, "GROUP", "TOPIC", "PARTITION", "OFFSET-LAG");
                    for (Map.Entry<TopicPartition, OffsetsInfo> offset : offsets.entrySet()) {
                        System.out.printf(fmt, description.groupId(), offset.getKey().topic(), offset.getKey().partition(), offset.getValue().lag);
                    }
                } else {
                    String fmt = "%" + (-groupLen) + "s %" + (-maxTopicLen) + "s %-10s %-15s %-15s %-15s %-15s%n";
                    System.out.printf(fmt, "GROUP", "TOPIC", "PARTITION", "CURRENT-OFFSET", "LEADER-EPOCH", "LOG-END-OFFSET", "OFFSET-LAG");
                    for (Map.Entry<TopicPartition, OffsetsInfo> offset : offsets.entrySet()) {
                        System.out.printf(fmt, description.groupId(), offset.getKey().topic(), offset.getKey().partition(),
                            offset.getValue().currentOffset.map(Object::toString).orElse("-"), offset.getValue().leaderEpoch.map(Object::toString).orElse("-"),
                            offset.getValue().logEndOffset, offset.getValue().lag);
                    }
                }
            }
        }

        Map<TopicPartition, OffsetsInfo> getOffsets(StreamsGroupDescription description) throws ExecutionException, InterruptedException {
            final Collection<StreamsGroupMemberDescription> members = description.members();
            Set<TopicPartition> allTp = new HashSet<>();
            for (StreamsGroupMemberDescription memberDescription : members) {
                allTp.addAll(getTopicPartitions(memberDescription.assignment().activeTasks(), description));
            }
            // Also include partitions that have committed offsets but are not assigned to any member,
            // e.g., when the group is empty, so that their committed offsets are still shown.
            Map<TopicPartition, OffsetAndMetadata> committedOffsets = getCommittedOffsets(description);
            committedOffsets.forEach((tp, offsetAndMetadata) -> {
                if (offsetAndMetadata != null) {
                    allTp.add(tp);
                }
            });
            // fetch latest and earliest offsets
            Map<TopicPartition, OffsetSpec> earliest = new HashMap<>();
            Map<TopicPartition, OffsetSpec> latest = new HashMap<>();

            for (TopicPartition tp : allTp) {
                earliest.put(tp, OffsetSpec.earliest());
                latest.put(tp, OffsetSpec.latest());
            }
            Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> earliestResult = adminClient.listOffsets(
                earliest,
                withTimeoutMs(new ListOffsetsOptions())
            ).all().get();
            Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> latestResult = adminClient.listOffsets(
                latest,
                withTimeoutMs(new ListOffsetsOptions())
            ).all().get();

            Map<TopicPartition, OffsetsInfo> output = new HashMap<>();
            for (Map.Entry<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> tp : earliestResult.entrySet()) {
                final Optional<OffsetAndMetadata> committed = Optional.ofNullable(committedOffsets.get(tp.getKey()));
                final Optional<Long> currentOffset = committed.map(OffsetAndMetadata::offset);
                final Optional<Integer> leaderEpoch = committed.flatMap(OffsetAndMetadata::leaderEpoch);
                final long lag = currentOffset.map(current -> latestResult.get(tp.getKey()).offset() - current).orElseGet(() -> latestResult.get(tp.getKey()).offset() - earliestResult.get(tp.getKey()).offset());
                output.put(tp.getKey(),
                    new OffsetsInfo(
                        currentOffset,
                        leaderEpoch,
                        latestResult.get(tp.getKey()).offset(),
                        lag));
            }
            return output;
        }

        Map<TopicPartition, OffsetAndMetadata> getCommittedOffsets(String groupId) {
            try {
                return getCommittedOffsets(adminClient.describeStreamsGroups(
                    List.of(groupId),
                    withTimeoutMs(new DescribeStreamsGroupsOptions())
                ).all().get().get(groupId));
            } catch (InterruptedException | ExecutionException e) {
                throw new RuntimeException(e);
            }
        }

        /**
         * Returns the group's committed offsets for the source and repartition source topics of its topology.
         */
        Map<TopicPartition, OffsetAndMetadata> getCommittedOffsets(StreamsGroupDescription description) {
            try {
                var groupId = description.groupId();
                var sourceTopics = description.subtopologies().stream()
                    .flatMap(subtopology -> Stream.concat(
                        subtopology.sourceTopics().stream(),
                        subtopology.repartitionSourceTopics().keySet().stream()))
                    .collect(Collectors.toSet());

                var allTopicPartitions = adminClient.listStreamsGroupOffsets(
                    Map.of(groupId, new ListStreamsGroupOffsetsSpec()),
                    withTimeoutMs(new ListStreamsGroupOffsetsOptions())
                ).partitionsToOffsetAndMetadata(groupId).get();

                allTopicPartitions.keySet().removeIf(tp -> !sourceTopics.contains(tp.topic()));
                return allTopicPartitions;
            } catch (InterruptedException | ExecutionException e) {
                throw new RuntimeException(e);
            }
        }

        Map<TopicPartition, OffsetAndMetadata> getInputTopicOffsets(String groupId) {
            try {
                return getInputTopicOffsets(adminClient.describeStreamsGroups(
                    List.of(groupId),
                    withTimeoutMs(new DescribeStreamsGroupsOptions())
                ).all().get().get(groupId));
            } catch (InterruptedException | ExecutionException e) {
                throw new RuntimeException(e);
            }
        }

        private Map<TopicPartition, OffsetAndMetadata> getInputTopicOffsets(StreamsGroupDescription description)
            throws InterruptedException, ExecutionException {
            Set<String> sourceTopics = inputTopics(description);
            String groupId = description.groupId();
            var allTopicPartitions = adminClient.listStreamsGroupOffsets(
                Map.of(groupId, new ListStreamsGroupOffsetsSpec()),
                withTimeoutMs(new ListStreamsGroupOffsetsOptions())
            ).partitionsToOffsetAndMetadata(groupId).get();

            allTopicPartitions.keySet().removeIf(tp -> !sourceTopics.contains(tp.topic()));
            return allTopicPartitions;
        }

        private static Set<String> inputTopics(StreamsGroupDescription description) {
            return description.subtopologies().stream()
                .flatMap(subtopology -> subtopology.sourceTopics().stream())
                .collect(Collectors.toSet());
        }

        private boolean isNonStreamsGroup(String groupId) throws ExecutionException, InterruptedException {
            try {
                adminClient.describeConsumerGroups(List.of(groupId), withTimeoutMs(new DescribeConsumerGroupsOptions()))
                    .all().get();
                return true;
            } catch (ExecutionException e) {
                // DescribeConsumerGroups rejects classic groups with a non-consumer protocol.
                if (e.getCause() instanceof IllegalArgumentException) {
                    return true;
                }
                if (!(e.getCause() instanceof GroupIdNotFoundException)) {
                    throw e;
                }
            }
            try {
                adminClient.describeShareGroups(List.of(groupId), withTimeoutMs(new DescribeShareGroupsOptions()))
                    .all().get();
                return true;
            } catch (ExecutionException e) {
                if (e.getCause() instanceof GroupIdNotFoundException || e.getCause() instanceof UnsupportedVersionException) {
                    return false;
                }
                throw e;
            }
        }

        ResetResult resetOffsets() {
            // Dry-run is the default behavior if --execute is not specified
            boolean dryRun = opts.options.has(opts.dryRunOpt) || !opts.options.has(opts.executeOpt);
            Optional<String> resetPlanCsv = groupOffsetsResetter.readStreamsResetPlanCsv();
            List<String> groupIds = opts.options.has(opts.allGroupsOpt)
                ? listStreamsGroups()
                : opts.options.valuesOf(opts.groupOpt);
            return resetSelectedGroups(groupIds, resetPlanCsv, dryRun);
        }

        private ResetResult resetSelectedGroups(List<String> groupIds, Optional<String> resetPlanCsv, boolean dryRun) {
            boolean deletionFailed = false;
            Map<String, Map<TopicPartition, OffsetAndMetadata>> result = new HashMap<>();
            boolean deleteAllInternalTopics = opts.options.has(opts.deleteAllInternalTopicsOpt);
            Set<String> explicitTopics = new LinkedHashSet<>(opts.options.valuesOf(opts.deleteInternalTopicOpt));
            boolean deleteInternalTopics = deleteAllInternalTopics || !explicitTopics.isEmpty();
            Map<String, List<String>> groupsByTopic = new LinkedHashMap<>();
            Set<String> selectedInputTopics = new HashSet<>();
            Map<String, Optional<StreamsGroupDescription>> pendingResets = new LinkedHashMap<>();
            List<String> unavailableTopologies = new ArrayList<>();
            if (!groupIds.isEmpty()) {
                Map<String, KafkaFuture<StreamsGroupDescription>> streamsGroups = adminClient.describeStreamsGroups(
                    groupIds,
                    withTimeoutMs(new DescribeStreamsGroupsOptions())
                ).describedGroups();

                for (var group : streamsGroups.entrySet()) {
                    String groupId = group.getKey();
                    Optional<StreamsGroupDescription> description;
                    try {
                        description = Optional.of(group.getValue().get());
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        throw new RuntimeException(ie);
                    } catch (ExecutionException ee) {
                        boolean groupNotFound = ee.getCause() instanceof GroupIdNotFoundException;
                        if (!groupNotFound || !opts.options.has(opts.groupOpt)) {
                            if (deleteInternalTopics && !groupNotFound) {
                                unavailableTopologies.add(groupId);
                            }
                            result.put(groupId, failedReset(groupId, ee));
                            continue;
                        }
                        description = Optional.empty();
                    }
                    if (deleteInternalTopics) {
                        description.ifPresent(groupDescription -> {
                            selectedInputTopics.addAll(inputTopics(groupDescription));
                            topologyInternalTopics(groupDescription)
                                .forEach(topic -> groupsByTopic.computeIfAbsent(topic, key -> new ArrayList<>()).add(groupId));
                        });
                        pendingResets.put(groupId, description);
                    } else {
                        result.put(groupId, resetDescribedGroup(groupId, description, dryRun, resetPlanCsv));
                    }
                }
            }
            if (deleteInternalTopics) {
                // Check every selected topology before changing offsets for any group.
                if (!unavailableTopologies.isEmpty()) {
                    unavailableTopologies.sort(String::compareTo);
                    System.err.println("Cannot delete internal topics because topology is unavailable for group(s): "
                        + String.join(", ", unavailableTopologies));
                    return new ResetResult(result, true);
                }
                pendingResets.forEach((groupId, description) ->
                    result.put(groupId, resetDescribedGroup(groupId, description, dryRun, resetPlanCsv)));
                if (!dryRun) {
                    Set<String> requestedTopics = deleteAllInternalTopics ? groupsByTopic.keySet() : explicitTopics;
                    deletionFailed = !deleteResetInternalTopics(requestedTopics, groupsByTopic, selectedInputTopics, result);
                }
            }
            return new ResetResult(result, deletionFailed);
        }

        private Map<TopicPartition, OffsetAndMetadata> resetDescribedGroup(
            String groupId,
            Optional<StreamsGroupDescription> description,
            boolean dryRun,
            Optional<String> resetPlanCsv
        ) {
            if (description.isPresent()) {
                GroupState state = description.get().groupState();
                if (state != GroupState.EMPTY && state != GroupState.DEAD) {
                    System.err.println("Assignments can only be reset if the group '" + groupId + "' is inactive, but the current state is "
                        + state + ".");
                    return Map.of();
                }
            }
            return resetOffsetsForInactiveGroup(groupId, description, dryRun, resetPlanCsv);
        }

        private boolean deleteResetInternalTopics(
            Set<String> requestedTopics,
            Map<String, List<String>> groupsByTopic,
            Set<String> selectedInputTopics,
            Map<String, Map<TopicPartition, OffsetAndMetadata>> resetOffsets
        ) {
            boolean success = true;
            Map<String, List<String>> topicsByGroup = new HashMap<>();
            for (String topic : requestedTopics) {
                List<String> groups = groupsByTopic.getOrDefault(topic, List.of());
                if (selectedInputTopics.contains(topic)) {
                    System.err.println("Topic '" + topic + "' is an input of a selected Streams group.");
                    success = false;
                } else if (groups.isEmpty()) {
                    System.err.println("Internal topic '" + topic + "' does not belong to any selected Streams group.");
                    success = false;
                } else if (groups.size() > 1) {
                    System.err.println("Internal topic '" + topic + "' matches multiple selected groups.");
                    success = false;
                } else {
                    String groupId = groups.get(0);
                    if (!isInferredInternalTopic(topic, groupId)) {
                        System.err.println("Topic '" + topic + "' does not follow the internal naming convention for group '" + groupId + "'.");
                        success = false;
                    } else if (!resetOffsets.getOrDefault(groupId, Map.of()).isEmpty()) {
                        topicsByGroup.computeIfAbsent(groupId, key -> new ArrayList<>()).add(topic);
                    }
                }
            }
            try {
                for (var group : topicsByGroup.entrySet()) {
                    success &= deleteInternalTopicsAfterReset(group.getKey(), group.getValue());
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RuntimeException(e);
            }
            return success;
        }

        private boolean deleteInternalTopicsAfterReset(String groupId, Collection<String> internalTopics) throws InterruptedException {
            try {
                adminClient.deleteTopics(internalTopics, withTimeoutMs(new DeleteTopicsOptions())).all().get();
                return true;
            } catch (ExecutionException e) {
                if (e.getCause() instanceof UnknownTopicOrPartitionException) {
                    printError(System.err, "Deleting internal topics for group '" + groupId + "' failed because the topics do not exist.", Optional.empty());
                } else if (e.getCause() instanceof UnsupportedVersionException) {
                    printError(System.err, "Deleting internal topics is not supported by the broker version.\n" +
                        "Internal topics: (" + String.join(",", internalTopics) + ").\n" +
                        "Use 'kafka-topics.sh' to delete the group's internal topics.", Optional.of(e.getCause()));
                } else {
                    printError(System.err, "Deleting internal topics for group '" + groupId + "' failed due to " + e.getMessage(), Optional.of(e));
                }
                return false;
            }
        }

        private Map.Entry<Errors, Map<TopicPartition, Throwable>> deleteOffsets(String groupId, List<String> topics) {
            Map<TopicPartition, Throwable> partitionLevelResult = new HashMap<>();
            Set<String> topicWithPartitions = new HashSet<>();
            Set<String> topicWithoutPartitions = new HashSet<>();

            for (String topic : topics) {
                if (topic.contains(":"))
                    topicWithPartitions.add(topic);
                else
                    topicWithoutPartitions.add(topic);
            }

            List<TopicPartition> specifiedPartitions = topicWithPartitions.stream().flatMap(groupOffsetsResetter::parseTopicsWithPartitions).toList();

            // Get the partitions of topics that the user did not explicitly specify the partitions
            DescribeTopicsResult describeTopicsResult = adminClient.describeTopics(
                topicWithoutPartitions,
                withTimeoutMs(new DescribeTopicsOptions()));

            Iterator<TopicPartition> unspecifiedPartitions = describeTopicsResult.topicNameValues().entrySet().stream().flatMap(e -> {
                String topic = e.getKey();
                try {
                    return e.getValue().get().partitions().stream().map(partition ->
                        new TopicPartition(topic, partition.partition()));
                } catch (ExecutionException | InterruptedException err) {
                    partitionLevelResult.put(new TopicPartition(topic, -1), err);
                    return Stream.empty();
                }
            }).iterator();

            Set<TopicPartition> partitions = new HashSet<>(specifiedPartitions);

            unspecifiedPartitions.forEachRemaining(partitions::add);

            return deleteOffsets(groupId, partitions, partitionLevelResult);
        }

        private Map.Entry<Errors, Map<TopicPartition, Throwable>> deleteOffsets(String groupId, Set<TopicPartition> partitions, Map<TopicPartition, Throwable> partitionLevelResult) {

            DeleteStreamsGroupOffsetsResult deleteResult = adminClient.deleteStreamsGroupOffsets(
                groupId,
                partitions,
                withTimeoutMs(new DeleteStreamsGroupOffsetsOptions())
            );

            Errors topLevelException = Errors.NONE;

            try {
                deleteResult.all().get();
            } catch (ExecutionException | InterruptedException e) {
                topLevelException = Errors.forException(e.getCause());
            }

            partitions.forEach(partition -> {
                try {
                    deleteResult.partitionResult(partition).get();
                    partitionLevelResult.put(partition, null);
                } catch (ExecutionException | InterruptedException e) {
                    partitionLevelResult.put(partition, e);
                }
            });

            return new AbstractMap.SimpleImmutableEntry<>(topLevelException, partitionLevelResult);
        }

        Map.Entry<Errors, Map<TopicPartition, Throwable>> deleteOffsets() {
            String groupId = opts.options.valueOf(opts.groupOpt);
            Map.Entry<Errors, Map<TopicPartition, Throwable>> res;
            if (opts.options.has(opts.allInputTopicsOpt)) {
                Set<TopicPartition> partitions = getInputTopicOffsets(groupId).keySet();
                res = deleteOffsets(groupId, partitions, new HashMap<>());
            } else if (opts.options.has(opts.inputTopicOpt)) {
                List<String> topics = opts.options.valuesOf(opts.inputTopicOpt);
                res = deleteOffsets(groupId, topics);
            } else {
                CommandLineUtils.printUsageAndExit(opts.parser, "Option " + opts.deleteOffsetsOpt +
                    " requires either" + opts.allInputTopicsOpt + " or " + opts.inputTopicOpt + " to be specified.");
                return null;
            }


            Errors topLevelResult = res.getKey();
            Map<TopicPartition, Throwable> partitionLevelResult = res.getValue();

            switch (topLevelResult) {
                case NONE:
                    System.out.println("Request succeeded for deleting offsets from group " + groupId + ".");
                    break;
                case INVALID_GROUP_ID:
                case GROUP_ID_NOT_FOUND:
                case GROUP_AUTHORIZATION_FAILED:
                case NON_EMPTY_GROUP:
                    printError(topLevelResult.message(), Optional.empty());
                    break;
                case GROUP_SUBSCRIBED_TO_TOPIC:
                case TOPIC_AUTHORIZATION_FAILED:
                case UNKNOWN_TOPIC_OR_PARTITION:
                    printError("Encountered some partition-level error, see the follow-up details.", Optional.empty());
                    break;
                default:
                    printError("Encountered some unknown error: " + topLevelResult, Optional.empty());
            }

            int maxTopicLen = 15;
            for (TopicPartition tp : partitionLevelResult.keySet()) {
                maxTopicLen = Math.max(maxTopicLen, tp.topic().length());
            }

            String format = "%n%" + (-maxTopicLen) + "s %-10s %-15s";

            System.out.printf(format, "TOPIC", "PARTITION", "STATUS");
            partitionLevelResult.entrySet().stream()
                .sorted(Comparator.comparing(e -> e.getKey().topic() + e.getKey().partition()))
                .forEach(e -> {
                    TopicPartition tp = e.getKey();
                    Throwable error = e.getValue();
                    System.out.printf(format,
                        tp.topic(),
                        tp.partition() >= 0 ? tp.partition() : MISSING_COLUMN_VALUE,
                        error != null ? "Error: " + error.getMessage() : "Successful"
                    );
                });
            System.out.println();
            // testing purpose: return the result of the delete operation
            return res;
        }

        Map<String, Throwable> deleteGroups() {
            List<String> groupIds = opts.options.has(opts.allGroupsOpt)
                ? new ArrayList<>(listStreamsGroups())
                : new ArrayList<>(opts.options.valuesOf(opts.groupOpt));

            // pre admin call checks
            Map<String, Throwable> failed = preAdminCallChecks(groupIds);

            groupIds.removeAll(failed.keySet());
            Map<String, Throwable> success = new HashMap<>();
            Map<String, List<String>> internalTopicsToBeDeleted = new HashMap<>();
            Map<String, Throwable> internalTopicsDeletionFailures = new HashMap<>();
            if (!groupIds.isEmpty()) {
                // if needed, retrieve internal topics before deleting groups
                if (opts.options.has(opts.deleteAllInternalTopicsOpt)) {
                    internalTopicsToBeDeleted = retrieveInternalTopics(groupIds);
                }
                // delete streams groups
                Map<String, KafkaFuture<Void>> groupsToDelete = adminClient.deleteStreamsGroups(
                    groupIds,
                    withTimeoutMs(new DeleteStreamsGroupsOptions())
                ).deletedGroups();

                groupsToDelete.forEach((g, f) -> {
                    try {
                        f.get();
                        success.put(g, null);
                    } catch (InterruptedException ie) {
                        failed.put(g, ie);
                    } catch (ExecutionException e) {
                        failed.put(g, e.getCause());
                    }
                });

                // delete internal topics
                internalTopicsDeletionFailures = maybeDeleteInternalTopics(success, internalTopicsToBeDeleted);
            }

            // display outcome messages based on the results
            if (failed.isEmpty()) {
                System.out.println("Deletion of requested streams groups (" + "'" + success.keySet().stream().map(Object::toString).collect(Collectors.joining("', '")) + "') was successful.");
            } else {
                printError("Deletion of some streams groups failed:", Optional.empty());
                failed.forEach((group, error) -> System.out.println("* Group '" + group + "' could not be deleted due to: " + error));

                if (!success.isEmpty()) {
                    System.out.println("\nThese streams groups were deleted successfully: " + "'" + success.keySet().stream().map(Object::toString).collect(Collectors.joining("', '")) + "'.");
                }
            }
            if (!internalTopicsToBeDeleted.keySet().isEmpty()) {
                printInternalTopicErrors(internalTopicsDeletionFailures, success.keySet(), internalTopicsToBeDeleted.keySet());
            }
            // for testing purpose: return all failures,
            // however we don’t want the operation to fail just because internal topics were not found to be deleted.
            internalTopicsDeletionFailures.forEach((group, error) -> {
                if (!(error instanceof UnknownTopicOrPartitionException)) {
                    failed.put(group, error);
                }
            });
            failed.putAll(success);
            return failed;
        }

        private Map<String, Throwable> maybeDeleteInternalTopics(Map<String, Throwable> success, Map<String, List<String>> internalTopics) {
            Map<String, Throwable> internalTopicsDeletionFailures = new HashMap<>();
            if (!internalTopics.isEmpty() && !success.isEmpty()) {
                for (String groupId : success.keySet()) {
                    List<String> internalTopicsToDelete = internalTopics.get(groupId);
                    if (internalTopicsToDelete != null && !internalTopicsToDelete.isEmpty()) {
                        DeleteTopicsResult deleteTopicsResult = null;
                        try {
                            deleteTopicsResult = adminClient.deleteTopics(
                                internalTopicsToDelete,
                                withTimeoutMs(new DeleteTopicsOptions())
                            );
                            deleteTopicsResult.all().get();
                        } catch (InterruptedException | ExecutionException e) {
                            if (deleteTopicsResult != null) {
                                deleteTopicsResult.topicNameValues().forEach((topic, future) -> {
                                    try {
                                        future.get();
                                    } catch (Exception topicException) {
                                        System.out.println("Failed to delete internal topic: " + topic);
                                    }
                                });
                            }
                            internalTopicsDeletionFailures.put(groupId, e.getCause());
                        }
                    }
                }
            }
            return internalTopicsDeletionFailures;
        }

        private Map<String, Throwable> preAdminCallChecks(List<String> groupIds) {
            List<GroupListing> streamsGroupIds = listDetailedStreamsGroups();
            LinkedHashSet<String> groupIdSet = new LinkedHashSet<>(groupIds);

            Map<String, Throwable> failed = new HashMap<>();

            for (String groupId : groupIdSet) {
                Optional<GroupListing> listing = streamsGroupIds.stream().filter(item -> item.groupId().equals(groupId)).findAny();
                if (listing.isEmpty()) {
                    failed.put(groupId, new IllegalArgumentException("Group '" + groupId + "' does not exist or is not a streams group."));
                } else {
                    Optional<GroupState> groupState = listing.get().groupState();
                    groupState.ifPresent(state -> {
                        if (state == GroupState.DEAD) {
                            failed.put(groupId, new IllegalStateException("Streams group '" + groupId + "' group state is DEAD."));
                        } else if (state != GroupState.EMPTY) {
                            failed.put(groupId, new GroupNotEmptyException("Streams group '" + groupId + "' is not EMPTY."));
                        }
                    });
                }
            }
            return failed;
        }

        List<GroupListing> listDetailedStreamsGroups() {
            try {
                ListGroupsResult result = adminClient.listGroups(new ListGroupsOptions()
                    .timeoutMs(opts.options.valueOf(opts.timeoutMsOpt).intValue())
                    .withTypes(Set.of(GroupType.STREAMS)));
                Collection<GroupListing> listings = result.all().get();
                return listings.stream().toList();
            } catch (InterruptedException | ExecutionException e) {
                throw new RuntimeException(e);
            }
        }

        private void printInternalTopicErrors(Map<String, Throwable> internalTopicsDeletionFailures,
                                              Set<String> deletedGroupIds,
                                              Set<String> groupIdsWithInternalTopics) {
            if (!deletedGroupIds.isEmpty()) {
                if (internalTopicsDeletionFailures.isEmpty()) {
                    List<String> successfulGroups = deletedGroupIds.stream()
                        .filter(groupIdsWithInternalTopics::contains)
                        .collect(Collectors.toList());
                    System.out.println("Deletion of associated internal topics of the streams groups ('" +
                        String.join("', '", successfulGroups) + "') was successful.");
                } else {
                    System.out.println("Deletion of some associated internal topics failed:");
                    internalTopicsDeletionFailures.forEach((group, error) ->
                        System.out.println("* Internal topics of the streams group '" + group + "' could not be deleted due to: " + error));
                }
            }
        }

        // Visibility for testing
        Map<String, List<String>> retrieveInternalTopics(List<String> groupIds) {
            Map<String, List<String>> groupToInternalTopics = new HashMap<>();
            try {
                Map<String, StreamsGroupDescription> descriptionMap = adminClient.describeStreamsGroups(
                    groupIds,
                    withTimeoutMs(new DescribeStreamsGroupsOptions())
                ).all().get();
                for (StreamsGroupDescription description : descriptionMap.values()) {
                    List<String> internalTopics = internalTopics(description);
                    if (!internalTopics.isEmpty()) {
                        groupToInternalTopics.put(description.groupId(), internalTopics);
                    }
                }
            } catch (InterruptedException | ExecutionException e) {
                if (e.getCause() instanceof UnsupportedVersionException) {
                    try {
                        // Retrieve internal topic list if possible, and add the list of topic names to error message
                        Set<String> allTopics = adminClient.listTopics(withTimeoutMs(new ListTopicsOptions())).names().get();
                        List<String> internalTopics = allTopics.stream()
                            .filter(topic -> groupIds.stream().anyMatch(groupId -> isInferredInternalTopic(topic, groupId)))
                            .collect(Collectors.toList());
                        printError("Retrieving internal topics is not supported by the broker version.\n" +
                            "Internal topics: (" + String.join(",", internalTopics) + ").\n" +
                            "Use 'kafka-topics.sh' to delete the group's internal topics.", Optional.of(e.getCause()));
                    } catch (InterruptedException | ExecutionException ex) {
                        printError("Retrieving internal topics is not supported by the broker version. " +
                            "Use 'kafka-topics.sh' to list and delete the group's internal topics.", Optional.of(e.getCause()));
                    }
                } else {
                    printError("Retrieving internal topics failed due to " + e.getMessage(), Optional.of(e));
                }
            }
            return groupToInternalTopics;
        }

        private List<String> internalTopics(StreamsGroupDescription description) {
            return topologyInternalTopics(description).filter(topic -> {
                if (isInferredInternalTopic(topic, description.groupId())) {
                    return true;
                }
                printError("The internal topic '" + topic + "' is not inferred as internal " +
                    "and thus will not be deleted with the group '" + description.groupId() + "'.", Optional.empty());
                return false;
            }).toList();
        }

        private Stream<String> topologyInternalTopics(StreamsGroupDescription description) {
            Set<String> sourceTopics = inputTopics(description);
            return description.subtopologies().stream()
                .flatMap(subtopology -> Stream.concat(
                    subtopology.repartitionSourceTopics().keySet().stream(),
                    subtopology.stateChangelogTopics().keySet().stream()))
                .filter(topic -> !sourceTopics.contains(topic))
                .distinct();
        }

        private boolean canResetBeforeFirstStart(String groupId) throws ExecutionException, InterruptedException {
            // DescribeStreamsGroups also reports GROUP_ID_NOT_FOUND for other group types.
            if (isNonStreamsGroup(groupId)) {
                System.err.println("Group '" + groupId + "' is not a streams group.");
                return false;
            }
            if (opts.options.has(opts.allInputTopicsOpt)) {
                System.err.println("Cannot select all input topics for group '" + groupId + "' before its first start.");
                return false;
            }
            if (opts.options.has(opts.deleteInternalTopicOpt) || opts.options.has(opts.deleteAllInternalTopicsOpt)) {
                System.err.println("Internal topics can only be deleted for an existing Streams group.");
                return false;
            }
            return true;
        }

        private Map<TopicPartition, OffsetAndMetadata> resetOffsetsForInactiveGroup(
            String groupId,
            Optional<StreamsGroupDescription> description,
            boolean dryRun,
            Optional<String> resetPlanCsv
        ) {
            try {
                if (description.isEmpty() && !canResetBeforeFirstStart(groupId)) {
                    return Map.of();
                }
                Map<TopicPartition, OffsetAndMetadata> preparedOffsets = prepareResetPlan(groupId, description, resetPlanCsv);
                if (!dryRun && !preparedOffsets.isEmpty()) {
                    adminClient.alterStreamsGroupOffsets(
                        groupId,
                        preparedOffsets,
                        withTimeoutMs(new AlterStreamsGroupOffsetsOptions())
                    ).all().get();
                }

                return preparedOffsets;
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                throw new RuntimeException(ie);
            } catch (ExecutionException | RuntimeException e) {
                return failedReset(groupId, e);
            }
        }

        private Map<TopicPartition, OffsetAndMetadata> prepareResetPlan(
            String groupId,
            Optional<StreamsGroupDescription> description,
            Optional<String> resetPlanCsv
        ) throws ExecutionException, InterruptedException {
            if (opts.options.has(opts.allInputTopicsOpt) && opts.options.has(opts.resetToCurrentOpt)) {
                // Select and reset from the same snapshot so a missing commit never falls back to the end of the log.
                Map<TopicPartition, OffsetAndMetadata> committedInputs = getInputTopicOffsets(description.orElseThrow());
                if (committedInputs.isEmpty()) {
                    System.err.println("Cannot reset to current offsets for group '" + groupId
                        + "': no input partitions have a committed offset.");
                    return Map.of();
                }
                return groupOffsetsResetter.resetToCurrent(committedInputs.keySet(), committedInputs);
            }

            Collection<TopicPartition> partitionsToReset = getPartitionsToReset(groupId, description);
            if (partitionsToReset.isEmpty() && (opts.options.has(opts.inputTopicOpt) || !opts.options.has(opts.resetFromFileOpt))) {
                return Map.of();
            }
            Map<TopicPartition, OffsetAndMetadata> preparedOffsets =
                prepareOffsetsToReset(groupId, partitionsToReset, description.isPresent(), resetPlanCsv);
            if (opts.options.has(opts.resetFromFileOpt)
                && !isResetFileScopeValid(groupId, description, partitionsToReset, preparedOffsets.keySet())) {
                return Map.of();
            }
            return preparedOffsets;
        }

        private boolean isResetFileScopeValid(
            String groupId,
            Optional<StreamsGroupDescription> description,
            Collection<TopicPartition> selectedPartitions,
            Set<TopicPartition> filePartitions
        ) {
            if (description.isPresent()) {
                Set<String> sources = inputTopics(description.get());
                if (filePartitions.stream().anyMatch(partition -> !sources.contains(partition.topic()))) {
                    System.err.println("The reset file contains a topic outside the inputs of group '" + groupId + "'.");
                    return false;
                }
            }
            if (opts.options.has(opts.inputTopicOpt) && !new HashSet<>(selectedPartitions).containsAll(filePartitions)) {
                System.err.println("The reset file contains a partition outside the selected inputs for group '" + groupId + "'.");
                return false;
            }
            return true;
        }

        private Map<TopicPartition, OffsetAndMetadata> failedReset(String groupId, Exception error) {
            // Some offset helpers wrap the Admin future's ExecutionException in a RuntimeException.
            Throwable cause = error;
            while ((cause instanceof ExecutionException || cause.getClass() == RuntimeException.class) && cause.getCause() != null) {
                cause = cause.getCause();
            }
            if (cause instanceof ApiException) {
                System.err.println("Cannot reset offsets for group '" + groupId + "': " + cause.getMessage());
                return Map.of();
            }
            if (cause instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            throw error instanceof RuntimeException runtime ? runtime : new RuntimeException(error);
        }

        private List<TopicPartition> existingInputPartitions(StreamsGroupDescription description) throws ExecutionException, InterruptedException {
            var topics = adminClient.describeTopics(inputTopics(description), withTimeoutMs(new DescribeTopicsOptions())).topicNameValues();
            List<TopicPartition> partitions = new ArrayList<>();
            for (var topic : topics.entrySet()) {
                try {
                    topic.getValue().get().partitions().forEach(partition -> partitions.add(new TopicPartition(topic.getKey(), partition.partition())));
                } catch (ExecutionException e) {
                    if (!(e.getCause() instanceof UnknownTopicOrPartitionException)) {
                        throw e;
                    }
                    System.err.println("Skipping input topic '" + topic.getKey() + "' because it was not found.");
                }
            }
            return partitions;
        }

        private Collection<TopicPartition> getPartitionsToReset(
            String groupId,
            Optional<StreamsGroupDescription> description
        ) throws ExecutionException, InterruptedException {
            if (opts.options.has(opts.allInputTopicsOpt)) {
                if (opts.options.has(opts.resetShiftByOpt) || opts.options.has(opts.resetFromFileOpt)) {
                    // Preserve the offset lookup for shifts and CSV imports.
                    Set<TopicPartition> partitions = getInputTopicOffsets(groupId).keySet();
                    if (partitions.isEmpty() && opts.options.has(opts.resetShiftByOpt)) {
                        System.err.println("Cannot shift offsets for group '" + groupId + "': no input partitions have a committed offset.");
                    }
                    return partitions;
                }
                return existingInputPartitions(description.get());
            } else if (opts.options.has(opts.inputTopicOpt)) {
                List<String> topics = opts.options.valuesOf(opts.inputTopicOpt);

                List<TopicPartition> partitions = groupOffsetsResetter.parseTopicPartitionsToReset(topics);
                groupOffsetsResetter.checkAllTopicPartitionsValid(partitions);
                if (description.isPresent()) {
                    Set<String> sourceTopics = inputTopics(description.get());
                    if (partitions.stream().anyMatch(partition -> !sourceTopics.contains(partition.topic()))) {
                        System.err.println("One or more topics are not part of the group '" + groupId + "'.");
                        return List.of();
                    }
                }
                return partitions;
            } else {
                if (!opts.options.has(opts.resetFromFileOpt))
                    CommandLineUtils.printUsageAndExit(opts.parser, "One of the reset scopes should be defined: --all-input-topics, --input-topic.");

                return List.of();
            }
        }

        private Map<TopicPartition, OffsetAndMetadata> prepareOffsetsToReset(
            String groupId,
            Collection<TopicPartition> partitionsToReset,
            boolean hasStreamsGroupDescription,
            Optional<String> resetPlanCsv
        ) {
            if (opts.options.has(opts.resetToOffsetOpt)) {
                return groupOffsetsResetter.resetToOffset(partitionsToReset);
            } else if (opts.options.has(opts.resetToEarliestOpt)) {
                return groupOffsetsResetter.resetToEarliest(partitionsToReset);
            } else if (opts.options.has(opts.resetToLatestOpt)) {
                return groupOffsetsResetter.resetToLatest(partitionsToReset);
            } else if (opts.options.has(opts.resetShiftByOpt)) {
                Map<TopicPartition, OffsetAndMetadata> currentCommittedOffsets = hasStreamsGroupDescription ? getCommittedOffsets(groupId) : Map.of();
                List<TopicPartition> committedPartitions = new ArrayList<>();
                for (TopicPartition partition : partitionsToReset) {
                    if (currentCommittedOffsets.get(partition) == null) {
                        System.err.println("Skipping partition " + partition + " for group '" + groupId + "' because it has no current committed offset.");
                    } else {
                        committedPartitions.add(partition);
                    }
                }
                return committedPartitions.isEmpty()
                    ? Map.of() : groupOffsetsResetter.resetByShiftBy(committedPartitions, currentCommittedOffsets);
            } else if (opts.options.has(opts.resetToDatetimeOpt)) {
                return groupOffsetsResetter.resetToDateTime(partitionsToReset);
            } else if (opts.options.has(opts.resetByDurationOpt)) {
                return groupOffsetsResetter.resetByDuration(partitionsToReset);
            } else if (resetPlanCsv.isPresent()) {
                try {
                    return groupOffsetsResetter.resetFromFileForGroup(groupId, resetPlanCsv.get());
                } catch (IllegalArgumentException e) {
                    System.err.println("Cannot import offsets for group '" + groupId + "': " + e.getMessage());
                    return Map.of();
                }
            } else if (opts.options.has(opts.resetToCurrentOpt)) {
                Map<TopicPartition, OffsetAndMetadata> currentCommittedOffsets = hasStreamsGroupDescription ? getCommittedOffsets(groupId) : Map.of();
                return groupOffsetsResetter.resetToCurrent(partitionsToReset, currentCommittedOffsets);
            }

            CommandLineUtils
                .printUsageAndExit(opts.parser, String.format("Option '%s' requires one of the following scenarios: %s", opts.resetOffsetsOpt, opts.allResetOffsetScenarioOpts));
            return null;
        }

        private boolean isInferredInternalTopic(final String topicName, final String applicationId) {
            return topicName.startsWith(applicationId + "-") && matchesInternalTopicFormat(topicName);
        }

        public static boolean matchesInternalTopicFormat(final String topicName) {
            return topicName.endsWith("-changelog") || topicName.endsWith("-repartition")
                || topicName.endsWith("-subscription-registration-topic")
                || topicName.endsWith("-subscription-response-topic")
                || topicName.matches(".+-KTABLE-FK-JOIN-SUBSCRIPTION-REGISTRATION-\\d+-topic")
                || topicName.matches(".+-KTABLE-FK-JOIN-SUBSCRIPTION-RESPONSE-\\d+-topic");
        }

        Collection<StreamsGroupMemberDescription> collectGroupMembers(String groupId) throws Exception {
            return getDescribeGroup(groupId).members();
        }

        GroupState collectGroupState(String groupId) throws Exception {
            return getDescribeGroup(groupId).groupState();
        }

        private <T extends AbstractOptions<T>> T withTimeoutMs(T options) {
            int t = opts.options.valueOf(opts.timeoutMsOpt).intValue();
            return options.timeoutMs(t);
        }

        /**
         * Prints an error message if the group is dead, or a notice on stderr if the group is empty.
         *
         * @param group The ID of the group being checked.
         * @param state The current state of the group, represented as a `GroupState` object.
         *              Possible values include `DEAD` (indicating the group does not exist)
         *              and `EMPTY` (indicating the group has no active members).
         */
        private static void maybePrintEmptyGroupState(String group, GroupState state) {
            if (state == GroupState.DEAD) {
                printError("Streams group '" + group + "' does not exist.", Optional.empty());
            } else if (state == GroupState.EMPTY) {
                System.err.println("\nStreams group '" + group + "' has no active members.");
            }
        }

        /**
         * Checks if the group state is valid based on its state and the number of rows.
         *
         * @param state   The current state of the group, represented as a `GroupState` object.
         * @param numRows The number of rows associated with the group.
         * @return `true` if the group state is not `DEAD` and the number of rows is greater than 0; otherwise, `false`.
         */
        // Visibility for testing
        static boolean isGroupStateValid(GroupState state, int numRows) {
            return !state.equals(GroupState.DEAD) && numRows > 0;
        }

        private static Set<TopicPartition> getTopicPartitions(List<StreamsGroupMemberAssignment.TaskIds> taskIds, StreamsGroupDescription description) {
            Map<String, List<String>> allSourceTopics = new HashMap<>();
            for (StreamsGroupSubtopologyDescription subtopologyDescription : description.subtopologies()) {
                List<String> topics = new ArrayList<>(subtopologyDescription.sourceTopics());
                topics.addAll(subtopologyDescription.repartitionSourceTopics().keySet());
                allSourceTopics.put(subtopologyDescription.subtopologyId(), topics);
            }
            Set<TopicPartition> topicPartitions = new HashSet<>();

            for (StreamsGroupMemberAssignment.TaskIds task : taskIds) {
                List<String> sourceTopics = allSourceTopics.get(task.subtopologyId());
                if (sourceTopics == null) {
                    throw new IllegalArgumentException("Subtopology " + task.subtopologyId() + " not found in group description!");
                }
                for (String topic : sourceTopics) {
                    for (Integer partition : task.partitions()) {
                        topicPartitions.add(new TopicPartition(topic, partition));
                    }
                }
            }
            return topicPartitions;
        }

        public void close() {
            adminClient.close();
        }

        protected Admin createAdminClient(Map<String, String> configOverrides) throws IOException {
            Properties props = opts.options.has(opts.commandConfigOpt) ? Utils.loadProps(opts.options.valueOf(opts.commandConfigOpt)) : new Properties();
            props.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, opts.options.valueOf(opts.bootstrapServerOpt));
            props.putAll(configOverrides);
            return Admin.create(props);
        }
    }

    public record OffsetsInfo(Optional<Long> currentOffset, Optional<Integer> leaderEpoch, Long logEndOffset, Long lag) {
    }
}