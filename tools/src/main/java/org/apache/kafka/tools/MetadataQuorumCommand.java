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
package org.apache.kafka.tools;

import org.apache.kafka.clients.admin.AddRaftVoterOptions;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.QuorumInfo;
import org.apache.kafka.clients.admin.RaftVoterEndpoint;
import org.apache.kafka.clients.admin.RemoveRaftVoterOptions;
import org.apache.kafka.common.Endpoint;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.errors.UnsupportedVersionException;
import org.apache.kafka.common.errors.VoterNotFoundException;
import org.apache.kafka.common.internals.UnsupportedProtocolFieldException;
import org.apache.kafka.common.network.ListenerName;
import org.apache.kafka.common.security.auth.SecurityProtocol;
import org.apache.kafka.common.utils.Utils;
import org.apache.kafka.common.utils.internals.Exit;
import org.apache.kafka.metadata.properties.MetaProperties;
import org.apache.kafka.metadata.properties.MetaPropertiesEnsemble;
import org.apache.kafka.network.SocketServerConfigs;
import org.apache.kafka.raft.KRaftConfigs;
import org.apache.kafka.raft.MetadataLogConfig;
import org.apache.kafka.server.config.ServerLogConfigs;
import org.apache.kafka.server.util.CommandLineUtils;
import org.apache.kafka.server.util.Csv;

import net.sourceforge.argparse4j.ArgumentParsers;
import net.sourceforge.argparse4j.helper.HelpScreenException;
import net.sourceforge.argparse4j.impl.Arguments;
import net.sourceforge.argparse4j.inf.ArgumentGroup;
import net.sourceforge.argparse4j.inf.ArgumentParser;
import net.sourceforge.argparse4j.inf.ArgumentParserException;
import net.sourceforge.argparse4j.inf.MutuallyExclusiveGroup;
import net.sourceforge.argparse4j.inf.Namespace;
import net.sourceforge.argparse4j.inf.Subparser;
import net.sourceforge.argparse4j.inf.Subparsers;

import java.io.File;
import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static java.lang.String.format;
import static java.lang.String.valueOf;

/**
 * A tool for describing quorum status
 */
public class MetadataQuorumCommand {

    public static void main(String... args) {
        Exit.exit(mainNoExit(args));
    }

    static int mainNoExit(String... args) {
        try {
            execute(args);
            return 0;
        } catch (HelpScreenException e) {
            return 0;
        } catch (ArgumentParserException e) {
            e.getParser().handleError(e);
            return 1;
        } catch (TerseException e) {
            System.err.println(e.getMessage());
            return 1;
        } catch (Throwable e) {
            System.err.println(e.getMessage());
            System.err.println(Utils.stackTrace(e));
            return 1;
        }
    }

    static void execute(String... args) throws Exception {
        ArgumentParser parser = ArgumentParsers
            .newFor("kafka-metadata-quorum")
            .build()
            .defaultHelp(true)
            .description("This tool describes kraft metadata quorum status.");
        MutuallyExclusiveGroup connectionOptions = parser.addMutuallyExclusiveGroup().required(true);
        connectionOptions.addArgument("--bootstrap-server")
            .help("A comma-separated list of host:port pairs to use for establishing the connection to the Kafka cluster.");
        connectionOptions.addArgument("--bootstrap-controller")
            .help("A comma-separated list of host:port pairs to use for establishing the connection to the Kafka controllers.");
        parser.addArgument("--command-config")
            .type(Arguments.fileType())
            .help("Property file containing configs to be passed to Admin Client. " +
                "For add-controller, the file is used to specify the controller properties as well, " +
                "unless --controller-id is provided, in which case --controller-id takes precedence " +
                "and the file is only passed to Admin Client.");
        Subparsers subparsers = parser.addSubparsers().dest("command");
        addDescribeSubParser(subparsers);
        addAddControllerSubParser(subparsers);
        addRemoveControllerSubParser(subparsers);

        Admin admin = null;
        try {
            Namespace namespace = parser.parseArgs(args);
            String command = namespace.getString("command");

            File optionalCommandConfig = namespace.get("command_config");
            final Properties props = getProperties(optionalCommandConfig);
            CommandLineUtils.initializeBootstrapProperties(props,
                Optional.ofNullable(namespace.getString("bootstrap_server")),
                Optional.ofNullable(namespace.getString("bootstrap_controller")));
            admin = Admin.create(props);

            switch (command) {
                case "describe" -> {
                    if (namespace.getBoolean("status") && namespace.getBoolean("replication")) {
                        throw new TerseException("Only one of --status or --replication should be specified with describe sub-command");
                    } else if (namespace.getBoolean("replication")) {
                        boolean humanReadable = Optional.of(namespace.getBoolean("human_readable")).orElse(false);
                        handleDescribeReplication(admin, humanReadable);
                    } else if (namespace.getBoolean("status")) {
                        if (namespace.getBoolean("human_readable")) {
                            throw new TerseException("The option --human-readable is only supported along with --replication");
                        }
                        handleDescribeStatus(admin);
                    } else {
                        throw new TerseException("One of --status or --replication must be specified with describe sub-command");
                    }
                }
                case "add-controller" -> {
                    Integer controllerId = namespace.getInt("controller_id");
                    String clusterId = namespace.getString("cluster_id");
                    if (controllerId != null) {
                        handleAddControllerById(admin,
                            namespace.getBoolean("dry_run"),
                            controllerId,
                            clusterId);
                    } else if (optionalCommandConfig != null) {
                        handleAddController(admin,
                            namespace.getBoolean("dry_run"),
                            props,
                            clusterId);
                    } else {
                        throw new TerseException(
                            "You must use --command-config or --controller-id to add a controller.");
                    }
                }
                case "remove-controller" -> handleRemoveController(admin,
                    namespace.getInt("controller_id"),
                    namespace.getString("controller_directory_id"),
                    namespace.getString("cluster_id"),
                    namespace.getBoolean("dry_run"),
                    namespace.getBoolean("unregister"));
                default -> throw new IllegalStateException(format("Unknown command: %s", command));
            }
        } finally {
            if (admin != null)
                admin.close();
        }
    }

    private static Properties getProperties(File optionalCommandConfig) throws TerseException, IOException {
        if (optionalCommandConfig == null) {
            return new Properties();
        } else {
            if (!optionalCommandConfig.exists())
                throw new TerseException("Properties file " + optionalCommandConfig.getPath() + " does not exist.");
            return Utils.loadProps(optionalCommandConfig.getPath());
        }
    }

    private static void addDescribeSubParser(Subparsers subparsers) {
        Subparser describeParser = subparsers
            .addParser("describe")
            .help("Describe the metadata quorum info");

        ArgumentGroup statusArgs = describeParser.addArgumentGroup("Status");
        statusArgs
            .addArgument("--status")
            .help("A short summary of the quorum status and the other provides detailed information about the status of replication.")
            .action(Arguments.storeTrue());

        ArgumentGroup replicationArgs = describeParser.addArgumentGroup("Replication");
        replicationArgs
            .addArgument("--replication")
            .help("Detailed information about the status of replication")
            .action(Arguments.storeTrue());
        replicationArgs
            .addArgument("--human-readable")
            .help("Human-readable output")
            .action(Arguments.storeTrue());
    }

    private static void handleDescribeReplication(Admin admin, boolean humanReadable) throws ExecutionException, InterruptedException {
        QuorumInfo quorumInfo = admin.describeMetadataQuorum().quorumInfo().get();
        int leaderId = quorumInfo.leaderId();
        QuorumInfo.ReplicaState leader = quorumInfo.voters().stream().filter(voter -> voter.replicaId() == leaderId).findFirst().get();

        List<List<String>> rows = new ArrayList<>();
        rows.addAll(quorumInfoToRows(leader, Stream.of(leader), "Leader", humanReadable));
        rows.addAll(quorumInfoToRows(leader, quorumInfo.voters().stream().filter(v -> v.replicaId() != leaderId), "Follower", humanReadable));
        rows.addAll(quorumInfoToRows(leader, quorumInfo.observers().stream(), "Observer", humanReadable));

        ToolsUtils.prettyPrintTable(
            List.of("NodeId", "DirectoryId", "LogEndOffset", "Lag", "LastFetchTimestamp", "LastCaughtUpTimestamp", "Status"),
            rows,
            System.out
        );
    }

    private static List<List<String>> quorumInfoToRows(QuorumInfo.ReplicaState leader,
                                                       Stream<QuorumInfo.ReplicaState> infos,
                                                       String status,
                                                       boolean humanReadable) {
        return infos.map(info -> {
            String lastFetchTimestamp = info.lastFetchTimestamp().isEmpty() ? "-1" :
                humanReadable ? format("%d ms ago", relativeTimeMs(info.lastFetchTimestamp().getAsLong(), "last fetch")) :
                    valueOf(info.lastFetchTimestamp().getAsLong());
            String lastCaughtUpTimestamp = info.lastCaughtUpTimestamp().isEmpty() ? "-1" :
                humanReadable ? format("%d ms ago", relativeTimeMs(info.lastCaughtUpTimestamp().getAsLong(), "last caught up")) :
                    valueOf(info.lastCaughtUpTimestamp().getAsLong());
            return Stream.of(
                info.replicaId(),
                info.replicaDirectoryId(),
                info.logEndOffset(),
                leader.logEndOffset() - info.logEndOffset(),
                lastFetchTimestamp,
                lastCaughtUpTimestamp,
                status
            ).map(Object::toString).collect(Collectors.toList());
        }).collect(Collectors.toList());
    }

    // visible for testing
    static long relativeTimeMs(long timestampMs, String desc) {
        Instant lastTimestamp = Instant.ofEpochMilli(timestampMs);
        Instant now = Instant.now();
        if (!(lastTimestamp.isAfter(Instant.EPOCH) && (lastTimestamp.isBefore(now) || lastTimestamp.equals(now)))) {
            throw new KafkaException(
                format("Error while computing relative time, possible drift in system clock.%n" +
                    "Current timestamp is %d, %s timestamp is %d", now.toEpochMilli(), desc, timestampMs)
            );
        }
        return Duration.between(lastTimestamp, now).toMillis();
    }

    private static void handleDescribeStatus(Admin admin) throws ExecutionException, InterruptedException {
        String clusterId = admin.describeCluster().clusterId().get();
        QuorumInfo quorumInfo = admin.describeMetadataQuorum().quorumInfo().get();
        int leaderId = quorumInfo.leaderId();
        QuorumInfo.ReplicaState leader = quorumInfo.voters().stream().filter(voter -> voter.replicaId() == leaderId).findFirst().get();
        QuorumInfo.ReplicaState maxLagFollower = quorumInfo.voters().stream().min(Comparator.comparingLong(QuorumInfo.ReplicaState::logEndOffset)).get();
        long maxFollowerLag = leader.logEndOffset() - maxLagFollower.logEndOffset();

        long maxFollowerLagTimeMs;
        if (leader == maxLagFollower)
            maxFollowerLagTimeMs = 0;
        else if (leader.lastCaughtUpTimestamp().isPresent() && maxLagFollower.lastCaughtUpTimestamp().isPresent()) {
            maxFollowerLagTimeMs = leader.lastCaughtUpTimestamp().getAsLong() - maxLagFollower.lastCaughtUpTimestamp().getAsLong();
        } else {
            maxFollowerLagTimeMs = -1;
        }

        System.out.println(
            "ClusterId:              " + clusterId +
            "\nLeaderId:               " + quorumInfo.leaderId() +
            "\nLeaderEpoch:            " + quorumInfo.leaderEpoch() +
            "\nHighWatermark:          " + quorumInfo.highWatermark() +
            "\nMaxFollowerLag:         " + maxFollowerLag +
            "\nMaxFollowerLagTimeMs:   " + maxFollowerLagTimeMs +
            "\nCurrentVoters:          " + printVoterState(quorumInfo) +
            "\nCurrentObservers:       " + printObserverState(quorumInfo)
        );
    }

    // Constructs the CurrentVoters string
    // CurrentVoters: [{"id": 0, "directoryId": "UUID1", "endpoints": ["C://controller-0:1234"]}]
    private static String printVoterState(QuorumInfo quorumInfo) {
        return printReplicaState(quorumInfo, quorumInfo.voters());
    }

    // Constructs the CurrentObservers string
    private static String printObserverState(QuorumInfo quorumInfo) {
        return printReplicaState(quorumInfo, quorumInfo.observers());
    }

    private static String printReplicaState(QuorumInfo quorumInfo, List<QuorumInfo.ReplicaState> replicas) {
        List<Node> currentVoterList = replicas.stream().map(voter -> new Node(
            voter.replicaId(),
            voter.replicaDirectoryId(),
            getEndpoints(quorumInfo.nodes().get(voter.replicaId())))).toList();
        return currentVoterList.stream().map(Objects::toString).collect(Collectors.joining(", ", "[", "]"));
    }

    private static List<RaftVoterEndpoint> getEndpoints(QuorumInfo.Node node) {
        return node == null ? new ArrayList<>() : node.endpoints();
    }

    private record Node(int id, Uuid directoryId, List<RaftVoterEndpoint> endpoints) {
        private Node {
            Objects.requireNonNull(directoryId);
            Objects.requireNonNull(endpoints);
        }

        @Override
        public String toString() {
            StringBuilder sb = new StringBuilder();
            sb.append("{");
            sb.append("\"id\": ").append(id);
            if (!directoryId.equals(Uuid.ZERO_UUID)) {
                sb.append(", ").append("\"directoryId\": ").append("\"").append(directoryId).append("\"");
            }
            if (!endpoints.isEmpty()) {
                sb.append(", \"endpoints\": [");
                for (RaftVoterEndpoint endpoint : endpoints) {
                    sb.append("\"");
                    sb.append(endpoint.toString()).append("\", ");
                }
                sb.setLength(sb.length() - 2);  // remove the last comma and space
                sb.append("]");
            }
            sb.append("}");
            return sb.toString();
        }
    }

    private static void addAddControllerSubParser(Subparsers subparsers) {
        Subparser addControllerParser = subparsers
            .addParser("add-controller")
            .help("Add a controller to the KRaft controller cluster");

        addControllerParser
            .addArgument("--controller-id", "-i")
            .help("The node ID of the controller to add. When provided the server derives the " +
                "directory ID and endpoints from its in-memory state, so --command-config is not " +
                "required for controller properties. Note that adding a controller by ID is not " +
                "idempotent: the directory ID is derived from the current state of the active " +
                "controller, so running the same command again may add a different replica with " +
                "the same node ID, e.g. after the controller restarted with a new log directory. " +
                "Requires Kafka 4.5 or later on the brokers or controllers the command connects " +
                "to; otherwise omit --controller-id and pass the configuration file of the " +
                "controller to add with --command-config.")
            .type(Integer.class)
            .action(Arguments.store());

        addControllerParser
            .addArgument("--cluster-id")
            .help("The ID of the cluster to add the controller to. If provided, the command " +
                "fails if it doesn't match the ID of the cluster the command connects to. " +
                "Required with --controller-id, since a node ID alone doesn't identify the " +
                "cluster the controller belongs to.")
            .action(Arguments.store());

        addControllerParser
            .addArgument("--dry-run")
            .help("True if we should print what would be done, but not do it.")
            .action(Arguments.storeTrue());
    }

    static int getControllerId(Properties props) throws TerseException {
        if (!props.containsKey(KRaftConfigs.NODE_ID_CONFIG)) {
            throw new TerseException(KRaftConfigs.NODE_ID_CONFIG + " not found in configuration " +
                "file. Is this a valid controller configuration file?");
        }
        int nodeId = Integer.parseInt(props.getProperty(KRaftConfigs.NODE_ID_CONFIG));
        if (nodeId < 0) {
            throw new TerseException(KRaftConfigs.NODE_ID_CONFIG + " was negative in configuration " +
                "file. Is this a valid controller configuration file?");
        }
        if (!props.getOrDefault(KRaftConfigs.PROCESS_ROLES_CONFIG, "").toString().contains("controller")) {
            throw new TerseException(KRaftConfigs.PROCESS_ROLES_CONFIG + " did not contain 'controller' in " +
                "configuration file. Is this a valid controller configuration file?");
        }
        return nodeId;
    }

    static String getMetadataDirectory(Properties props) throws TerseException {
        if (props.containsKey(MetadataLogConfig.METADATA_LOG_DIR_CONFIG)) {
            return props.getProperty(MetadataLogConfig.METADATA_LOG_DIR_CONFIG);
        }
        if (props.containsKey(ServerLogConfigs.LOG_DIRS_CONFIG)) {
            String[] logDirs = props.getProperty(ServerLogConfigs.LOG_DIRS_CONFIG).trim().split(",");
            if (logDirs.length > 0) {
                return logDirs[0];
            }
        }
        throw new TerseException("Neither " + MetadataLogConfig.METADATA_LOG_DIR_CONFIG + " nor " +
            ServerLogConfigs.LOG_DIRS_CONFIG + " were found. Is this a valid controller " +
            "configuration file?");
    }

    static Uuid getMetadataDirectoryId(String metadataDirectory) throws Exception {
        MetaPropertiesEnsemble ensemble = new MetaPropertiesEnsemble.Loader().
            addLogDirs(List.of(metadataDirectory)).
            addMetadataLogDir(metadataDirectory).
            load();
        MetaProperties metaProperties = ensemble.logDirProps().get(metadataDirectory);
        if (metaProperties == null) {
            throw new TerseException("Unable to read meta.properties from " + metadataDirectory);
        }
        if (metaProperties.directoryId().isEmpty()) {
            throw new TerseException("No directory id found in " + metadataDirectory);
        }
        return metaProperties.directoryId().get();
    }

    static Set<RaftVoterEndpoint> getControllerAdvertisedListeners(
        Properties props
    ) throws Exception {
        Map<String, Endpoint> listeners = new HashMap<>();
        SocketServerConfigs.listenerListToEndPoints(
            Csv.parseCsvList(props.getOrDefault(SocketServerConfigs.LISTENERS_CONFIG, "").toString()),
            __ -> SecurityProtocol.PLAINTEXT).forEach(e -> listeners.put(e.listener(), e));
        SocketServerConfigs.listenerListToEndPoints(
            Csv.parseCsvList(props.getOrDefault(SocketServerConfigs.ADVERTISED_LISTENERS_CONFIG, "").toString()),
            __ -> SecurityProtocol.PLAINTEXT).forEach(e -> listeners.put(e.listener(), e));
        if (!props.containsKey(KRaftConfigs.CONTROLLER_LISTENER_NAMES_CONFIG)) {
            throw new TerseException(KRaftConfigs.CONTROLLER_LISTENER_NAMES_CONFIG +
                " was not found. Is this a valid controller configuration file?");
        }
        LinkedHashSet<RaftVoterEndpoint> results = new LinkedHashSet<>();
        for (String listenerName : props.getProperty(
                KRaftConfigs.CONTROLLER_LISTENER_NAMES_CONFIG).split(",")) {
            listenerName = ListenerName.normalised(listenerName).value();
            Endpoint endpoint = listeners.get(listenerName);
            if (endpoint == null) {
                throw new TerseException("Cannot find information about controller listener name: " +
                    listenerName);
            }
            results.add(new RaftVoterEndpoint(endpoint.listener(),
                    endpoint.host() == null ? "localhost" : endpoint.host(),
                    endpoint.port()));
        }
        return results;
    }

    static void handleAddControllerById(
        Admin admin,
        boolean dryRun,
        int controllerId,
        String clusterId
    ) throws TerseException, ExecutionException, InterruptedException {
        if (controllerId < 0) {
            throw new TerseException("Invalid negative --controller-id: " + controllerId);
        }
        if (clusterId == null) {
            throw new TerseException("--cluster-id is required when adding a controller with --controller-id.");
        }
        if (!dryRun) {
            try {
                admin.addRaftVoter(controllerId,
                    new AddRaftVoterOptions().setClusterId(Optional.ofNullable(clusterId))
                ).all().get();
            } catch (ExecutionException e) {
                if (e.getCause() instanceof UnsupportedProtocolFieldException) {
                    throw new TerseException("Failed to add KRaft controller " + controllerId
                        + ": " + e.getCause().getMessage()
                        + " Retry without --controller-id, and pass the configuration file "
                        + "of the controller you are adding with --command-config.");
                }
                throw e;
            }
        }
        System.out.printf("%s KRaft controller %d%n",
            dryRun ? "DRY RUN of adding" : "Added",
            controllerId);
    }

    static void handleAddController(
        Admin admin,
        boolean dryRun,
        Properties props,
        String clusterId
    ) throws Exception {
        int controllerId = getControllerId(props);
        String metadataDirectory = getMetadataDirectory(props);
        Uuid directoryId = getMetadataDirectoryId(metadataDirectory);
        Set<RaftVoterEndpoint> endpoints = getControllerAdvertisedListeners(props);
        if (!dryRun) {
            admin.addRaftVoter(controllerId, new AddRaftVoterOptions()
                .setClusterId(Optional.ofNullable(clusterId))
                .setVoterDirectoryId(Optional.of(directoryId))
                .setEndpoints(endpoints)).all().get();
        }
        StringBuilder output = new StringBuilder();
        if (dryRun) {
            output.append("DRY RUN of adding");
        } else {
            output.append("Added");
        }
        output.append(" controller ").append(controllerId);
        output.append(" with directory id ").append(directoryId);
        output.append(" and endpoints: ");
        String prefix = "";
        for (RaftVoterEndpoint endpoint : endpoints) {
            output.append(prefix).append(endpoint.listener()).append("://");
            if (endpoint.host().contains(":")) {
                output.append("[");
            }
            output.append(endpoint.host());
            if (endpoint.host().contains(":")) {
                output.append("]");
            }
            output.append(":").append(endpoint.port());
            prefix = ", ";
        }
        System.out.println(output);
    }

    private static void addRemoveControllerSubParser(Subparsers subparsers) {
        Subparser removeControllerParser = subparsers
            .addParser("remove-controller")
            .help("Remove a controller from the KRaft controller cluster");

        removeControllerParser
            .addArgument("--controller-id", "-i")
            .help("The id of the controller to remove.")
            .type(Integer.class)
            .required(true)
            .action(Arguments.store());

        removeControllerParser
            .addArgument("--controller-directory-id", "-d")
            .help("The directory ID of the controller to remove. If not provided the server " +
                "will derive the directory ID from its in-memory state. Note that removing a " +
                "controller without its directory ID is not idempotent: running the same command " +
                "again may remove a different replica with the same node ID, e.g. after the " +
                "controller was added back with a new log directory. Omitting it requires Kafka " +
                "4.5 or later on the brokers or controllers the command connects to.")
            .action(Arguments.store());

        removeControllerParser
            .addArgument("--cluster-id")
            .help("The ID of the cluster to remove the controller from. If provided, the command " +
                "fails if it doesn't match the ID of the cluster the command connects to. " +
                "Required without --controller-directory-id, since a node ID alone doesn't " +
                "identify the cluster the controller belongs to.")
            .action(Arguments.store());

        removeControllerParser
            .addArgument("--dry-run")
            .help("True if we should print what would be done, but not do it.")
            .action(Arguments.storeTrue());

        removeControllerParser
            .addArgument("--unregister")
            .help("If set, also unregister the controller after successfully removing it from the voter set.")
            .action(Arguments.storeTrue());
    }

    static void handleRemoveController(
        Admin admin,
        int controllerId,
        String controllerDirectoryIdString,
        String clusterId,
        boolean dryRun,
        boolean unregister
    ) throws TerseException, ExecutionException, InterruptedException {
        if (controllerId < 0) {
            throw new TerseException("Invalid negative --controller-id: " + controllerId);
        }
        Uuid directoryId = parseControllerDirectoryId(controllerDirectoryIdString);
        if (directoryId.equals(Uuid.ZERO_UUID) && clusterId == null) {
            throw new TerseException("--cluster-id is required when removing a controller without --controller-directory-id.");
        }
        if (!dryRun) {
            removeRaftVoter(admin, controllerId, directoryId, clusterId, unregister);
        }
        System.out.printf("%s KRaft controller %d%s%n",
            dryRun ? "DRY RUN of removing" : "Removed",
            controllerId,
            directoryId.equals(Uuid.ZERO_UUID) ? "" : " with directory id " + directoryId);
        if (unregister) {
            if (!dryRun) {
                unregisterController(admin, controllerId);
            }
            System.out.printf("%sKRaft controller %d%n",
                dryRun ? "DRY RUN of unregistering " : "Unregistered ",
                controllerId);
        }
    }

    private static Uuid parseControllerDirectoryId(String controllerDirectoryIdString) throws TerseException {
        // if controllerDirectoryIdString is null or empty, which means no directory ID provided:
        // send ZERO_UUID to let the server derive it from its in-memory state.
        if (controllerDirectoryIdString == null || controllerDirectoryIdString.isEmpty()) {
            return Uuid.ZERO_UUID;
        }

        try {
            return Uuid.fromString(controllerDirectoryIdString);
        } catch (IllegalArgumentException e) {
            throw new TerseException("Failed to parse --controller-directory-id: " + e.getMessage());
        }
    }

    private static void removeRaftVoter(
        Admin admin,
        int controllerId,
        Uuid directoryId,
        String clusterId,
        boolean unregister
    ) throws TerseException, ExecutionException, InterruptedException {
        try {
            admin.removeRaftVoter(controllerId,
                new RemoveRaftVoterOptions()
                    .setClusterId(Optional.ofNullable(clusterId))
                    .setVoterDirectoryId(Optional.of(directoryId))
            ).all().get();
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            if (directoryId.equals(Uuid.ZERO_UUID) &&
                cause instanceof UnsupportedProtocolFieldException) {
                throw new TerseException("Failed to remove KRaft voter " + controllerId
                    + ": " + cause.getMessage()
                    + " Specify --controller-directory-id and retry.");
            }
            if (unregister && (cause instanceof UnsupportedVersionException ||
                cause instanceof VoterNotFoundException)) {
                throw new TerseException("Failed to remove KRaft voter " + controllerId
                    + ": " + cause.getMessage()
                    + ". To unregister the controller from the cluster, run "
                    + "`kafka-cluster.sh unregister-controller --id "
                    + controllerId + "`.");
            }
            throw e;
        }
    }

    private static void unregisterController(Admin admin, int controllerId)
            throws TerseException, InterruptedException {
        try {
            admin.unregisterController(controllerId).all().get();
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            throw new TerseException("Failed to unregister controller " + controllerId
                + ": " + (cause != null ? cause.getMessage() : e.getMessage())
                + ". To unregister the controller from the cluster, run "
                + "`kafka-cluster.sh unregister-controller --id "
                + controllerId + "`.");
        }
    }
}
