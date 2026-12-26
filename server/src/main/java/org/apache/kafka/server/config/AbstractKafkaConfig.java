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
package org.apache.kafka.server.config;

import org.apache.kafka.common.Endpoint;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.Reconfigurable;
import org.apache.kafka.common.config.AbstractConfig;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.config.internals.BrokerSecurityConfigs;
import org.apache.kafka.common.config.types.Password;
import org.apache.kafka.common.internals.Plugin;
import org.apache.kafka.common.metrics.Metrics;
import org.apache.kafka.common.network.ListenerName;
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.common.security.auth.SecurityProtocol;
import org.apache.kafka.common.utils.Utils;
import org.apache.kafka.coordinator.group.Group.GroupType;
import org.apache.kafka.coordinator.group.GroupConfig;
import org.apache.kafka.coordinator.group.GroupCoordinatorConfig;
import org.apache.kafka.coordinator.group.modern.share.ShareGroupConfig;
import org.apache.kafka.coordinator.mirror.ClusterMirrorBrokerConfig;
import org.apache.kafka.coordinator.share.ShareCoordinatorConfig;
import org.apache.kafka.coordinator.transaction.AddPartitionsToTxnConfig;
import org.apache.kafka.coordinator.transaction.TransactionLogConfig;
import org.apache.kafka.coordinator.transaction.TransactionStateManagerConfig;
import org.apache.kafka.network.SocketServerConfigs;
import org.apache.kafka.raft.KRaftConfigs;
import org.apache.kafka.raft.MetadataLogConfig;
import org.apache.kafka.raft.QuorumConfig;
import org.apache.kafka.security.authorizer.AuthorizerUtils;
import org.apache.kafka.server.ProcessRole;
import org.apache.kafka.server.authorizer.Authorizer;
import org.apache.kafka.server.log.remote.storage.RemoteLogManagerConfig;
import org.apache.kafka.server.metrics.MetricConfigs;
import org.apache.kafka.server.util.Csv;
import org.apache.kafka.storage.internals.log.CleanerConfig;
import org.apache.kafka.storage.internals.log.LogConfig;

import org.apache.commons.validator.routines.InetAddressValidator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

/**
 * During moving {@link kafka.server.KafkaConfig} out of core AbstractKafkaConfig will be the future KafkaConfig
 * so any new getters, or updates to `CONFIG_DEF` will be defined here.
 * Any code depends on kafka.server.KafkaConfig will keep for using kafka.server.KafkaConfig for the time being until we move it out of core
 * For more details check KAFKA-15853
 */
public abstract class AbstractKafkaConfig extends AbstractConfig {

    private static final Logger log = LoggerFactory.getLogger(AbstractKafkaConfig.class);

    private static final InetAddressValidator INET_ADDRESS_VALIDATOR = InetAddressValidator.getInstance();

    public static final ConfigDef CONFIG_DEF = Utils.mergeConfigs(List.of(
        RemoteLogManagerConfig.configDef(),
        ServerConfigs.CONFIG_DEF,
        KRaftConfigs.CONFIG_DEF,
        MetadataLogConfig.CONFIG_DEF,
        SocketServerConfigs.CONFIG_DEF,
        ReplicationConfigs.CONFIG_DEF,
        GroupCoordinatorConfig.CONFIG_DEF,
        CleanerConfig.CONFIG_DEF,
        LogConfig.SERVER_CONFIG_DEF,
        ShareGroupConfig.CONFIG_DEF,
        ShareCoordinatorConfig.CONFIG_DEF,
        TransactionLogConfig.CONFIG_DEF,
        TransactionStateManagerConfig.CONFIG_DEF,
        QuorumConfig.CONFIG_DEF,
        MetricConfigs.CONFIG_DEF,
        QuotaConfig.CONFIG_DEF,
        BrokerSecurityConfigs.CONFIG_DEF,
        DelegationTokenManagerConfigs.CONFIG_DEF,
        AddPartitionsToTxnConfig.CONFIG_DEF,
        ClusterMirrorBrokerConfig.CONFIG_DEF
    ));

    public AbstractKafkaConfig(ConfigDef definition, Map<?, ?> originals, Map<String, ?> configProviderProps, boolean doLog) {
        super(definition, originals, configProviderProps, doLog);
    }

    public RemoteLogManagerConfig remoteLogManagerConfig() {
        return new RemoteLogManagerConfig(this);
    }

    /**
     * Copy the subset of properties that are relevant to Logs. The individual properties
     * are listed here since the names are slightly different in each Config class...
     */
    public Map<String, Object> extractLogConfigMap() {
        Map<String, Object> logProps = new HashMap<>();
        logProps.put(TopicConfig.SEGMENT_BYTES_CONFIG, logSegmentBytes());
        logProps.put(TopicConfig.SEGMENT_MS_CONFIG, logRollTimeMillis());
        logProps.put(TopicConfig.SEGMENT_JITTER_MS_CONFIG, logRollTimeJitterMillis());
        logProps.put(TopicConfig.SEGMENT_INDEX_BYTES_CONFIG, logIndexSizeMaxBytes());
        logProps.put(TopicConfig.FLUSH_MESSAGES_INTERVAL_CONFIG, logFlushIntervalMessages());
        logProps.put(TopicConfig.FLUSH_MS_CONFIG, logFlushIntervalMs());
        logProps.put(TopicConfig.RETENTION_BYTES_CONFIG, logRetentionBytes());
        logProps.put(TopicConfig.RETENTION_MS_CONFIG, logRetentionTimeMillis());
        logProps.put(TopicConfig.MAX_MESSAGE_BYTES_CONFIG, messageMaxBytes());
        logProps.put(TopicConfig.MAX_DECOMPRESSED_MESSAGE_BYTES_CONFIG, maxDecompressedMessageBytes());
        logProps.put(TopicConfig.INDEX_INTERVAL_BYTES_CONFIG, logIndexIntervalBytes());
        logProps.put(TopicConfig.DELETE_RETENTION_MS_CONFIG, logCleanerDeleteRetentionMs());
        logProps.put(TopicConfig.MIN_COMPACTION_LAG_MS_CONFIG, logCleanerMinCompactionLagMs());
        logProps.put(TopicConfig.MAX_COMPACTION_LAG_MS_CONFIG, logCleanerMaxCompactionLagMs());
        logProps.put(TopicConfig.FILE_DELETE_DELAY_MS_CONFIG, logDeleteDelayMs());
        logProps.put(TopicConfig.MIN_CLEANABLE_DIRTY_RATIO_CONFIG, logCleanerMinCleanRatio());
        logProps.put(TopicConfig.CLEANUP_POLICY_CONFIG, logCleanupPolicy());
        logProps.put(TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG, minInSyncReplicas());
        logProps.put(TopicConfig.COMPRESSION_TYPE_CONFIG, compressionType());
        logProps.put(TopicConfig.COMPRESSION_GZIP_LEVEL_CONFIG, gzipCompressionLevel());
        logProps.put(TopicConfig.COMPRESSION_LZ4_LEVEL_CONFIG, lz4CompressionLevel());
        logProps.put(TopicConfig.COMPRESSION_ZSTD_LEVEL_CONFIG, zstdCompressionLevel());
        logProps.put(TopicConfig.UNCLEAN_LEADER_ELECTION_ENABLE_CONFIG, uncleanLeaderElectionEnable());
        logProps.put(TopicConfig.PREALLOCATE_CONFIG, logPreAllocateEnable());
        logProps.put(TopicConfig.MESSAGE_TIMESTAMP_TYPE_CONFIG, logMessageTimestampType().name);
        logProps.put(TopicConfig.MESSAGE_TIMESTAMP_BEFORE_MAX_MS_CONFIG, logMessageTimestampBeforeMaxMs());
        logProps.put(TopicConfig.MESSAGE_TIMESTAMP_AFTER_MAX_MS_CONFIG, logMessageTimestampAfterMaxMs());
        RemoteLogManagerConfig remoteLogManagerConfig = remoteLogManagerConfig();
        logProps.put(TopicConfig.LOCAL_LOG_RETENTION_MS_CONFIG, remoteLogManagerConfig.logLocalRetentionMs());
        logProps.put(TopicConfig.LOCAL_LOG_RETENTION_BYTES_CONFIG, remoteLogManagerConfig.logLocalRetentionBytes());
        logProps.put(TopicConfig.REMOTE_COPY_LAG_MS_CONFIG, remoteLogManagerConfig.logRemoteCopyLagMs());
        logProps.put(TopicConfig.REMOTE_COPY_LAG_BYTES_CONFIG, remoteLogManagerConfig.logRemoteCopyLagBytes());
        return Collections.unmodifiableMap(logProps);
    }

    public List<String> logDirs() {
        return Optional.ofNullable(getList(ServerLogConfigs.LOG_DIRS_CONFIG)).orElse(getList(ServerLogConfigs.LOG_DIR_CONFIG));
    }

    public List<String> absoluteLogDirs() {
        return toAbsolutePaths(logDirs());
    }

    public List<String> cordonedLogDirs() {
        List<String> configuredCordonedLogDirs = getList(ServerLogConfigs.CORDONED_LOG_DIRS_CONFIG);
        if (configuredCordonedLogDirs.contains(ServerLogConfigs.CORDONED_LOG_DIRS_ALL)) {
            return logDirs();
        }
        return configuredCordonedLogDirs;
    }

    public List<String> absoluteCordonedLogDirs() {
        return toAbsolutePaths(cordonedLogDirs());
    }

    private static List<String> toAbsolutePaths(List<String> paths) {
        return paths.stream()
            .map(path -> new File(path).getAbsolutePath())
            .toList();
    }

    public int numIoThreads() {
        return getInt(ServerConfigs.NUM_IO_THREADS_CONFIG);
    }

    public int numReplicaFetchers() {
        return getInt(ReplicationConfigs.NUM_REPLICA_FETCHERS_CONFIG);
    }

    public int controllerSocketTimeoutMs() {
        return getInt(ReplicationConfigs.CONTROLLER_SOCKET_TIMEOUT_MS_CONFIG);
    }

    public int defaultReplicationFactor() {
        return getInt(ReplicationConfigs.DEFAULT_REPLICATION_FACTOR_CONFIG);
    }

    public int numRecoveryThreadsPerDataDir() {
        return getInt(ServerLogConfigs.NUM_RECOVERY_THREADS_PER_DATA_DIR_CONFIG);
    }

    public int backgroundThreads() {
        return getInt(ServerConfigs.BACKGROUND_THREADS_CONFIG);
    }

    @SuppressWarnings("removal") // broker.id is deprecated (KIP-1232), but this method stays and will read node.id in 5.0
    public int brokerId() {
        return getInt(ServerConfigs.BROKER_ID_CONFIG);
    }

    public int requestTimeoutMs() {
        return getInt(ServerConfigs.REQUEST_TIMEOUT_MS_CONFIG);
    }

    public List<String> controllerListenerNames() {
        return getList(KRaftConfigs.CONTROLLER_LISTENER_NAMES_CONFIG);
    }

    /************* Authorizer Configuration ***********/
    public Optional<Plugin<Authorizer>> createNewAuthorizer(Metrics metrics, String role) throws ClassNotFoundException {
        String className = getString(ServerConfigs.AUTHORIZER_CLASS_NAME_CONFIG);
        if (className == null || className.isEmpty())
            return Optional.empty();
        else
            return Optional.of(AuthorizerUtils.createAuthorizer(className, originals(), metrics, ServerConfigs.AUTHORIZER_CLASS_NAME_CONFIG, role));
    }

    public List<Endpoint> listeners() {
        return listenerListToEndPoints(getList(SocketServerConfigs.LISTENERS_CONFIG), effectiveListenerSecurityProtocolMap());
    }

    public List<Endpoint> controllerListeners() {
        return listeners().stream().filter(l -> controllerListenerNames().contains(l.listener())).toList();
    }

    public List<Endpoint> dataPlaneListeners() {
        return listeners().stream().filter(listener -> !controllerListenerNames().contains(listener.listener())).toList();
    }

    public List<Endpoint> effectiveAdvertisedControllerListeners() {
        List<String> advertisedListenersProp = getList(SocketServerConfigs.ADVERTISED_LISTENERS_CONFIG);
        List<Endpoint> controllerAdvertisedListeners = advertisedListenersProp != null
            ? listenerListToEndPoints(advertisedListenersProp, effectiveListenerSecurityProtocolMap(), false).stream()
                .filter(l -> controllerListenerNames().contains(l.listener())).toList()
            : List.of();
        List<Endpoint> controllerListenersValue = controllerListeners();

        List<Endpoint> result = new ArrayList<>();
        List<String> names = controllerListenerNames();
        for (int i = 0; i < names.size(); i++) {
            nameToEndpoint(names.get(i), i == 0, controllerAdvertisedListeners, controllerListenersValue).ifPresent(result::add);
        }
        return Collections.unmodifiableList(result);
    }

    private Optional<Endpoint> nameToEndpoint(String name, boolean isDefault, List<Endpoint> controllerAdvertisedListeners, List<Endpoint> controllerListenersValue) {
        Optional<Endpoint> advertised = controllerAdvertisedListeners.stream()
            .filter(endpoint -> ListenerName.normalised(endpoint.listener()).equals(ListenerName.normalised(name)))
            .findFirst();
        if (advertised.isPresent())
            return advertised;
        return controllerListenersValue.stream()
            .filter(endpoint -> ListenerName.normalised(endpoint.listener()).equals(ListenerName.normalised(name)))
            .findFirst()
            .map(endpoint -> {
                Optional<Endpoint> voterListenerOverride = Optional.empty();
                // the user did not provide an advertised listener for the default controller listener;
                // if controller.quorum.voters defines an endpoint for this node, use that as the advertised listener
                if (isDefault && (endpoint.host() == null || endpoint.host().equals("0.0.0.0"))) {
                    InetSocketAddress socketAddress = QuorumConfig.parseVoterConnections(getList(QuorumConfig.QUORUM_VOTERS_CONFIG)).get(nodeId());
                    if (socketAddress != null)
                        voterListenerOverride = Optional.of(new Endpoint(
                            endpoint.listener(),
                            endpoint.securityProtocol(),
                            socketAddress.getHostString(),
                            socketAddress.getPort()
                        ));
                }
                return voterListenerOverride.orElseGet(() -> {
                    // Removing "0.0.0.0" host to avoid validation errors.
                    // This is to be compatible with the old behavior before 3.9.
                    // The null or "" host does a reverse lookup in ListenerInfo#withWildcardHostnamesResolved.
                    if ("0.0.0.0".equals(endpoint.host())) {
                        return new Endpoint(endpoint.listener(), endpoint.securityProtocol(), null, endpoint.port());
                    } else {
                        return endpoint;
                    }
                });
            });
    }

    public List<Endpoint> effectiveAdvertisedBrokerListeners() {
        // Use advertised listeners if defined, fallback to listeners otherwise
        List<String> advertisedListenersProp = getList(SocketServerConfigs.ADVERTISED_LISTENERS_CONFIG);
        List<Endpoint> advertisedListeners = advertisedListenersProp != null
            ? listenerListToEndPoints(advertisedListenersProp, effectiveListenerSecurityProtocolMap(), false)
            : listeners();
        // Only expose broker listeners
        return advertisedListeners.stream().filter(l -> !controllerListenerNames().contains(l.listener())).toList();
    }

    public ListenerName interBrokerListenerName() {
        return interBrokerListenerNameAndSecurityProtocol().getKey();
    }

    public ListenerName controllerListenerName() {
        return new ListenerName(controllerListenerNames().get(0));
    }

    public SecurityProtocol controllerSecurityProtocol() {
        ListenerName listenerName = controllerListenerName();
        return Optional.ofNullable(effectiveListenerSecurityProtocolMap().get(listenerName))
            .orElseGet(() -> SecurityProtocol.forName(listenerName.value()));
    }

    public SecurityProtocol interBrokerSecurityProtocol() {
        return interBrokerListenerNameAndSecurityProtocol().getValue();
    }

    public ListenerName mirrorAdminListenerName() {
        String mirrorAdminListenerName = getString(ReplicationConfigs.MIRROR_ADMIN_LISTENER_NAME_CONFIG);
        if (mirrorAdminListenerName == null) {
            return interBrokerListenerName();
        }

        ListenerName listenerName = ListenerName.normalised(mirrorAdminListenerName);
        SecurityProtocol securityProtocol = effectiveListenerSecurityProtocolMap().get(listenerName);
        if (securityProtocol == null) {
            throw new ConfigException("Listener with name " + listenerName.value() + " defined in " +
                    ReplicationConfigs.MIRROR_ADMIN_LISTENER_NAME_CONFIG + " not found in " +
                    SocketServerConfigs.LISTENER_SECURITY_PROTOCOL_MAP_CONFIG + ".");
        }
        return listenerName;
    }

    public int initialRegistrationTimeoutMs() {
        return getInt(KRaftConfigs.INITIAL_BROKER_REGISTRATION_TIMEOUT_MS_CONFIG);
    }

    public int brokerHeartbeatIntervalMs() {
        return getInt(KRaftConfigs.BROKER_HEARTBEAT_INTERVAL_MS_CONFIG);
    }

    public Optional<String> rack() {
        return Optional.ofNullable(getString(ServerConfigs.BROKER_RACK_CONFIG));
    }

    public int nodeId() {
        return getInt(KRaftConfigs.NODE_ID_CONFIG);
    }

    public Map<ListenerName, SecurityProtocol> effectiveListenerSecurityProtocolMap() {
        Map<ListenerName, SecurityProtocol> mapValue =
                getMap(SocketServerConfigs.LISTENER_SECURITY_PROTOCOL_MAP_CONFIG,
                        getString(SocketServerConfigs.LISTENER_SECURITY_PROTOCOL_MAP_CONFIG))
                        .entrySet()
                        .stream()
                        .collect(Collectors.toMap(
                                e -> ListenerName.normalised(e.getKey()),
                                e -> securityProtocol(
                                        e.getValue(),
                                        SocketServerConfigs.LISTENER_SECURITY_PROTOCOL_MAP_CONFIG)));

        if (!originals().containsKey(SocketServerConfigs.LISTENER_SECURITY_PROTOCOL_MAP_CONFIG)) {
            // Using the default configuration since listener.security.protocol.map is not explicitly set.
            // Before adding default PLAINTEXT mappings for controller listeners, verify that:
            // 1. No SSL or SASL protocols are used in controller listeners
            // 2. No SSL or SASL protocols are used in regular listeners (Note: controller listeners
            //    are not included in 'listeners' config when process.roles=broker)
            if (controllerListenerNames().stream().anyMatch(AbstractKafkaConfig::isSslOrSasl) ||
                    getList(SocketServerConfigs.LISTENERS_CONFIG).stream()
                            .anyMatch(listenerName -> isSslOrSasl(parseListenerName(listenerName)))) {
                return mapValue;
            } else {
                // Add the PLAINTEXT mappings for all controller listener names that are not explicitly PLAINTEXT
                mapValue.putAll(controllerListenerNames().stream()
                        .filter(listenerName -> !SecurityProtocol.PLAINTEXT.name.equals(listenerName))
                        .collect(Collectors.toMap(ListenerName::new, ignored -> SecurityProtocol.PLAINTEXT)));
                return mapValue;
            }
        } else {
            return mapValue;
        }
    }

    public static Map<String, String> getMap(String propName, String propValue) {
        try {
            return Csv.parseCsvMap(propValue);
        } catch (Exception e) {
            throw new IllegalArgumentException(
                    String.format("Error parsing configuration property '%s': %s", propName, e.getMessage()));
        }
    }

    /**
     * Copy a configuration map, populating some keys that we want to treat as synonyms.
     */
    @SuppressWarnings("removal") // broker.id is deprecated (KIP-1232), but it still works as another name for node.id until 5.0
    public static Map<Object, Object> populateSynonyms(Map<?, ?> input) {
        Map<Object, Object> output = new HashMap<>(input);
        Object brokerId = output.get(ServerConfigs.BROKER_ID_CONFIG);
        Object nodeId = output.get(KRaftConfigs.NODE_ID_CONFIG);
        if (brokerId == null && nodeId != null) {
            output.put(ServerConfigs.BROKER_ID_CONFIG, nodeId);
        } else if (brokerId != null && nodeId == null) {
            output.put(KRaftConfigs.NODE_ID_CONFIG, brokerId);
        }
        return output;
    }

    public static List<Endpoint> listenerListToEndPoints(List<String> listeners, Map<ListenerName, SecurityProtocol> securityProtocolMap) {
        return listenerListToEndPoints(listeners, securityProtocolMap, true);
    }

    public static List<Endpoint> listenerListToEndPoints(List<String> listeners, Map<ListenerName, SecurityProtocol> securityProtocolMap, boolean requireDistinctPorts) {
        try {
            List<Endpoint> endPoints = SocketServerConfigs.listenerListToEndPoints(listeners, securityProtocolMap);
            validate(endPoints, listeners, requireDistinctPorts);
            return endPoints;
        } catch (Exception e) {
            throw new IllegalArgumentException(String.format("Error creating broker listeners from '%s': %s", listeners, e.getMessage()), e);
        }
    }

    private static void validate(List<Endpoint> endPoints, List<String> listeners, boolean requireDistinctPorts) {
        long distinctListenerNames = endPoints.stream().map(Endpoint::listener).distinct().count();
        if (distinctListenerNames != endPoints.size()) {
            throw new IllegalArgumentException("Each listener must have a different name, listeners: " + listeners);
        }

        if (!requireDistinctPorts) return;

        endPoints.stream()
            .filter(ep -> ep.port() != 0) // filter port 0 for unit tests
            .collect(Collectors.groupingBy(Endpoint::port))
            .entrySet().stream()
            .filter(entry -> entry.getValue().size() > 1)
            .forEach(entry -> {
                // Iterate through every grouping of duplicates by port to see if they are valid
                int port = entry.getKey();
                List<Endpoint> eps = entry.getValue();
                // Exception case, let's allow duplicate ports if one host is on IPv4 and the other one is on IPv6
                Map<Boolean, List<Endpoint>> partitionedByValidIp = eps.stream()
                        .collect(Collectors.partitioningBy(ep -> ep.host() != null && INET_ADDRESS_VALIDATOR.isValid(ep.host())));

                List<Endpoint> duplicatesWithIpHosts = partitionedByValidIp.get(true);
                List<Endpoint> duplicatesWithoutIpHosts = partitionedByValidIp.get(false);

                checkDuplicateListenerPorts(duplicatesWithoutIpHosts, listeners);

                if (duplicatesWithIpHosts.isEmpty()) return;
                if (duplicatesWithIpHosts.size() == 2) {
                    String errorMessage = "If you have two listeners on the same port then one needs to be IPv4 and the other IPv6, listeners: " + listeners + ", port: " + port;
                    Endpoint ep1 = duplicatesWithIpHosts.get(0);
                    Endpoint ep2 = duplicatesWithIpHosts.get(1);
                    if (!validateOneIsIpv4AndOtherIpv6(ep1.host(), ep2.host())) {
                        throw new IllegalArgumentException(errorMessage);
                    }

                    // If we reach this point it means that even though duplicatesWithIpHosts in isolation can be valid, if
                    // there happens to be ANOTHER listener on this port without an IP host (such as a null host) then its
                    // not valid.
                    if (!duplicatesWithoutIpHosts.isEmpty()) {
                        throw new IllegalArgumentException(errorMessage);
                    }
                    return;
                }
                // Having more than 2 duplicate endpoints doesn't make sense since we only have 2 IP stacks (one is IPv4
                // and the other is IPv6)
                throw new IllegalArgumentException("Each listener must have a different port unless exactly one listener has an IPv4 address and the other IPv6 address, listeners: " + listeners + ", port: " + port);
            });
    }

    private static boolean validateOneIsIpv4AndOtherIpv6(String first, String second) {
        return (INET_ADDRESS_VALIDATOR.isValidInet4Address(first) && INET_ADDRESS_VALIDATOR.isValidInet6Address(second)) ||
                (INET_ADDRESS_VALIDATOR.isValidInet6Address(first) && INET_ADDRESS_VALIDATOR.isValidInet4Address(second));
    }

    private static void checkDuplicateListenerPorts(List<Endpoint> endpoints, List<String> listeners) {
        Set<Integer> distinctPorts = endpoints.stream().map(Endpoint::port).collect(Collectors.toSet());
        if (endpoints.size() != distinctPorts.size()) {
            throw new IllegalArgumentException("Each listener must have a different port, listeners: " + listeners);
        }
    }

    private static SecurityProtocol securityProtocol(String protocolName, String configName) {
        try {
            return SecurityProtocol.forName(protocolName);
        } catch (IllegalArgumentException e) {
            throw new ConfigException(
                    String.format("Invalid security protocol `%s` defined in %s", protocolName, configName));
        }
    }

    private Map.Entry<ListenerName, SecurityProtocol> interBrokerListenerNameAndSecurityProtocol() {
        String interBrokerListenerName = getString(ReplicationConfigs.INTER_BROKER_LISTENER_NAME_CONFIG);
        if (interBrokerListenerName != null) {
            if (originals().containsKey(ReplicationConfigs.INTER_BROKER_SECURITY_PROTOCOL_CONFIG)) {
                throw new ConfigException(String.format("Only one of %s and %s should be set.",
                        ReplicationConfigs.INTER_BROKER_LISTENER_NAME_CONFIG,
                        ReplicationConfigs.INTER_BROKER_SECURITY_PROTOCOL_CONFIG));
            }
            ListenerName listenerName = ListenerName.normalised(interBrokerListenerName);
            SecurityProtocol securityProtocol = effectiveListenerSecurityProtocolMap().get(listenerName);
            if (securityProtocol == null) {
                throw new ConfigException("Listener with name " + listenerName.value() + " defined in " +
                        ReplicationConfigs.INTER_BROKER_LISTENER_NAME_CONFIG + " not found in " +
                        SocketServerConfigs.LISTENER_SECURITY_PROTOCOL_MAP_CONFIG + ".");
            }
            return Map.entry(listenerName, securityProtocol);
        } else {
            SecurityProtocol securityProtocol = securityProtocol(
                    getString(ReplicationConfigs.INTER_BROKER_SECURITY_PROTOCOL_CONFIG),
                    ReplicationConfigs.INTER_BROKER_SECURITY_PROTOCOL_CONFIG);
            return Map.entry(ListenerName.forSecurityProtocol(securityProtocol), securityProtocol);
        }
    }

    private static boolean isSslOrSasl(String name) {
        return name.equals(SecurityProtocol.SSL.name) || name.equals(SecurityProtocol.SASL_SSL.name) ||
                name.equals(SecurityProtocol.SASL_PLAINTEXT.name);
    }

    private static String parseListenerName(String connectionString) {
        int firstColon = connectionString.indexOf(':');
        if (firstColon < 0) {
            throw new KafkaException("Unable to parse a listener name from " + connectionString);
        }
        return connectionString.substring(0, firstColon).toUpperCase(Locale.ROOT);
    }

    /**
     * Registers a component for dynamic reconfiguration notifications.
     * <p>
     * This method exists to support migration from kafka.server.KafkaConfig (Scala/core) to AbstractKafkaConfig (Java/server).
     * When migrating code, replace KafkaConfig references with AbstractKafkaConfig.
     * Subclasses should override this method to integrate with their dynamic configuration mechanism;
     * the default implementation is a no-op.
     *
     * @param reconfigurable the component to register for configuration updates
     */
    public void addReconfigurable(Reconfigurable reconfigurable) { }

    /**
     * Unregisters a component from dynamic reconfiguration notifications.
     * <p>
     * This method exists to support migration from kafka.server.KafkaConfig (Scala/core) to AbstractKafkaConfig (Java/server).
     * When migrating code, replace KafkaConfig references with AbstractKafkaConfig.
     * Subclasses should override this method to integrate with their dynamic configuration mechanism;
     * the default implementation is a no-op.
     *
     * @param reconfigurable the component to unregister
     */
    public void removeReconfigurable(Reconfigurable reconfigurable) { }

    /**
     * Determines whether a config entry might be sensitive based on its type.
     * If the type cannot be determined, the config is treated as sensitive
     * to be safe.
     *
     * @param configType the config entry type, or empty if unknown
     * @return true if the config might be sensitive
     */
    public static boolean maybeSensitive(Optional<ConfigDef.Type> configType) {
        return configType.isEmpty()
                || configType.get() == ConfigDef.Type.PASSWORD;
    }

    /**
     * Looks up the type for a config key by name directly from
     * {@link #CONFIG_DEF}.
     *
     * @param name the config key name
     * @return the type if found, or empty
     */
    public static Optional<ConfigDef.Type> configDefTypeOf(String name) {
        return Optional.ofNullable(CONFIG_DEF.configKeys().get(name))
                .map(key -> key.type);
    }

    /**
     * Resolves the {@link ConfigDef.Type} for a given config name.
     * First tries an exact match, then falls back to checking broker
     * config synonyms.
     *
     * @param configName the config name to look up
     * @return the type if found, or empty
     */
    public static Optional<ConfigDef.Type> configType(String configName) {
        return configDefTypeOf(configName)
                .or(() -> Optional.ofNullable(DynamicConfig.Broker.configKeys().get(configName))
                        .map(key -> key.type))
                .or(() -> DynamicBrokerConfig.brokerConfigSynonyms(configName, true)
                        .stream()
                        .map(AbstractKafkaConfig::configDefTypeOf)
                        .flatMap(Optional::stream)
                        .findFirst());
    }

    /**
     * Returns the loggable form of a config value. Sensitive values
     * are replaced with {@link Password#HIDDEN}.
     *
     * @param resourceType the config resource type
     * @param name         the config name
     * @param value        the config value
     * @return the value suitable for logging
     */
    public static String loggableValue(ConfigResource.Type resourceType,
                                       String name,
                                       String value) {
        boolean sensitive = switch (resourceType) {
            case BROKER -> maybeSensitive(configType(name));
            case TOPIC -> maybeSensitive(LogConfig.configType(name));
            case GROUP -> maybeSensitive(GroupConfig.configType(name));
            case BROKER_LOGGER, CLIENT_METRICS -> false;
            default -> true;
        };
        return sensitive ? Password.HIDDEN : value;
    }

    // ********* Socket Server Configuration **********

    public int socketSendBufferBytes() {
        return getInt(SocketServerConfigs.SOCKET_SEND_BUFFER_BYTES_CONFIG);
    }

    public int socketReceiveBufferBytes() {
        return getInt(SocketServerConfigs.SOCKET_RECEIVE_BUFFER_BYTES_CONFIG);
    }

    public int socketRequestMaxBytes() {
        return getInt(SocketServerConfigs.SOCKET_REQUEST_MAX_BYTES_CONFIG);
    }

    public int socketListenBacklogSize() {
        return getInt(SocketServerConfigs.SOCKET_LISTEN_BACKLOG_SIZE_CONFIG);
    }

    public int maxConnectionsPerIp() {
        return getInt(SocketServerConfigs.MAX_CONNECTIONS_PER_IP_CONFIG);
    }

    public Map<String, Integer> maxConnectionsPerIpOverrides() {
        return getMap(SocketServerConfigs.MAX_CONNECTIONS_PER_IP_OVERRIDES_CONFIG,
                getString(SocketServerConfigs.MAX_CONNECTIONS_PER_IP_OVERRIDES_CONFIG))
                .entrySet()
                .stream()
                .collect(Collectors.toUnmodifiableMap(Map.Entry::getKey, e -> Integer.parseInt(e.getValue())));
    }

    public int maxConnections() {
        return getInt(SocketServerConfigs.MAX_CONNECTIONS_CONFIG);
    }

    public int maxConnectionCreationRate() {
        return getInt(SocketServerConfigs.MAX_CONNECTION_CREATION_RATE_CONFIG);
    }

    public long connectionsMaxIdleMs() {
        return getLong(SocketServerConfigs.CONNECTIONS_MAX_IDLE_MS_CONFIG);
    }

    public int failedAuthenticationDelayMs() {
        return getInt(SocketServerConfigs.FAILED_AUTHENTICATION_DELAY_MS_CONFIG);
    }

    public int queuedMaxRequests() {
        return getInt(SocketServerConfigs.QUEUED_MAX_REQUESTS_CONFIG);
    }

    public long queuedMaxBytes() {
        return getLong(SocketServerConfigs.QUEUED_MAX_BYTES_CONFIG);
    }

    public int numNetworkThreads() {
        return getInt(SocketServerConfigs.NUM_NETWORK_THREADS_CONFIG);
    }

    public long connectionSetupTimeoutMs() {
        return getLong(ServerConfigs.SOCKET_CONNECTION_SETUP_TIMEOUT_MS_CONFIG);
    }

    public long connectionSetupTimeoutMaxMs() {
        return getLong(ServerConfigs.SOCKET_CONNECTION_SETUP_TIMEOUT_MAX_MS_CONFIG);
    }

    // ********* Log Configuration **********

    public boolean autoCreateTopicsEnable() {
        return getBoolean(ServerLogConfigs.AUTO_CREATE_TOPICS_ENABLE_CONFIG);
    }

    public int numPartitions() {
        return getInt(ServerLogConfigs.NUM_PARTITIONS_CONFIG);
    }

    public Integer logSegmentBytes() {
        return getInt(ServerLogConfigs.LOG_SEGMENT_BYTES_CONFIG);
    }

    public Long logFlushIntervalMessages() {
        return getLong(ServerLogConfigs.LOG_FLUSH_INTERVAL_MESSAGES_CONFIG);
    }

    public int logCleanerThreads() {
        return getInt(CleanerConfig.LOG_CLEANER_THREADS_PROP);
    }

    public long logFlushSchedulerIntervalMs() {
        return getLong(ServerLogConfigs.LOG_FLUSH_SCHEDULER_INTERVAL_MS_CONFIG);
    }

    public long logFlushOffsetCheckpointIntervalMs() {
        return getInt(ServerLogConfigs.LOG_FLUSH_OFFSET_CHECKPOINT_INTERVAL_MS_CONFIG).longValue();
    }

    public long logFlushStartOffsetCheckpointIntervalMs() {
        return getInt(ServerLogConfigs.LOG_FLUSH_START_OFFSET_CHECKPOINT_INTERVAL_MS_CONFIG).longValue();
    }

    public long logCleanupIntervalMs() {
        return getLong(ServerLogConfigs.LOG_CLEANUP_INTERVAL_MS_CONFIG);
    }

    public List<String> logCleanupPolicy() {
        return getList(ServerLogConfigs.LOG_CLEANUP_POLICY_CONFIG);
    }

    public Long logRetentionBytes() {
        return getLong(ServerLogConfigs.LOG_RETENTION_BYTES_CONFIG);
    }

    public long logCleanerDedupeBufferSize() {
        return getLong(CleanerConfig.LOG_CLEANER_DEDUPE_BUFFER_SIZE_PROP);
    }

    public Long logCleanerDeleteRetentionMs() {
        return getLong(CleanerConfig.LOG_CLEANER_DELETE_RETENTION_MS_PROP);
    }

    public Long logCleanerMinCompactionLagMs() {
        return getLong(CleanerConfig.LOG_CLEANER_MIN_COMPACTION_LAG_MS_PROP);
    }

    public Long logCleanerMaxCompactionLagMs() {
        return getLong(CleanerConfig.LOG_CLEANER_MAX_COMPACTION_LAG_MS_PROP);
    }

    public Double logCleanerMinCleanRatio() {
        return getDouble(CleanerConfig.LOG_CLEANER_MIN_CLEAN_RATIO_PROP);
    }

    public Integer logIndexSizeMaxBytes() {
        return getInt(ServerLogConfigs.LOG_INDEX_SIZE_MAX_BYTES_CONFIG);
    }

    public Integer logIndexIntervalBytes() {
        return getInt(ServerLogConfigs.LOG_INDEX_INTERVAL_BYTES_CONFIG);
    }

    public Long logDeleteDelayMs() {
        return getLong(ServerLogConfigs.LOG_DELETE_DELAY_MS_CONFIG);
    }

    public Long logRollTimeMillis() {
        Long millis = getLong(ServerLogConfigs.LOG_ROLL_TIME_MILLIS_CONFIG);
        if (millis != null) return millis;
        return 60L * 60L * 1000L * getInt(ServerLogConfigs.LOG_ROLL_TIME_HOURS_CONFIG);
    }

    public Long logRollTimeJitterMillis() {
        Long millis = getLong(ServerLogConfigs.LOG_ROLL_TIME_JITTER_MILLIS_CONFIG);
        if (millis != null) return millis;
        return TimeUnit.HOURS.toMillis(getInt(ServerLogConfigs.LOG_ROLL_TIME_JITTER_HOURS_CONFIG));
    }

    public Long logFlushIntervalMs() {
        Long millis = getLong(ServerLogConfigs.LOG_FLUSH_INTERVAL_MS_CONFIG);
        if (millis != null) return millis;
        return getLong(ServerLogConfigs.LOG_FLUSH_SCHEDULER_INTERVAL_MS_CONFIG);
    }

    public Integer minInSyncReplicas() {
        return getInt(ServerLogConfigs.MIN_IN_SYNC_REPLICAS_CONFIG);
    }

    public Boolean logPreAllocateEnable() {
        return getBoolean(ServerLogConfigs.LOG_PRE_ALLOCATE_CONFIG);
    }

    public long logInitialTaskDelayMs() {
        Long millis = getLong(ServerLogConfigs.LOG_INITIAL_TASK_DELAY_MS_CONFIG);
        if (millis != null) return millis;
        return ServerLogConfigs.LOG_INITIAL_TASK_DELAY_MS_DEFAULT;
    }

    public TimestampType logMessageTimestampType() {
        return TimestampType.forName(getString(ServerLogConfigs.LOG_MESSAGE_TIMESTAMP_TYPE_CONFIG));
    }

    public long logMessageTimestampBeforeMaxMs() {
        return getLong(ServerLogConfigs.LOG_MESSAGE_TIMESTAMP_BEFORE_MAX_MS_CONFIG);
    }

    public long logMessageTimestampAfterMaxMs() {
        return getLong(ServerLogConfigs.LOG_MESSAGE_TIMESTAMP_AFTER_MAX_MS_CONFIG);
    }

    public long logDirFailureTimeoutMs() {
        return getLong(ServerLogConfigs.LOG_DIR_FAILURE_TIMEOUT_MS_CONFIG);
    }

    public Long logRetentionTimeMillis() {
        Long millis = getLong(ServerLogConfigs.LOG_RETENTION_TIME_MILLIS_CONFIG);
        if (millis == null) {
            Integer mins = getInt(ServerLogConfigs.LOG_RETENTION_TIME_MINUTES_CONFIG);
            if (mins != null) {
                millis = TimeUnit.MINUTES.toMillis(mins);
            } else {
                millis = TimeUnit.HOURS.toMillis(getInt(ServerLogConfigs.LOG_RETENTION_TIME_HOURS_CONFIG));
            }
        }

        return millis < 0 ? Long.valueOf(-1) : millis;
    }

    /**
     * Returns a map of group config names to their broker-level synonym values, used as
     * defaults when building a {@link GroupConfig} for {@code DescribeConfigs}.
     * Internal group configs are excluded unless their broker synonym was explicitly configured.
     *
     * @param groupCoordinatorConfig The group coordinator config, used to resolve defaults that are
     *                               not the plain value of the broker synonym.
     * @return a map of group config names to their corresponding broker-level values
     */
    public Map<String, Object> extractGroupConfigMap(GroupCoordinatorConfig groupCoordinatorConfig) {
        Map<String, Object> defaults = new HashMap<>();
        Map<String, Object> brokerOriginals = originals();
        GroupConfig.configNames().forEach(groupConfigName ->
            GroupConfig.brokerSynonym(groupConfigName).ifPresent(brokerConfigName -> {
                // Skip internal configs unless they are explicitly configured via the broker synonym.
                if (!GroupConfig.isInternal(groupConfigName) || brokerOriginals.containsKey(brokerConfigName)) {
                    defaults.put(groupConfigName, get(brokerConfigName));
                }
            })
        );
        // The group config holds a single assignor name, whereas the broker config is a list that may also
        // use class names, so the default is the name of the first registered assignor.
        defaults.computeIfPresent(
            GroupConfig.STREAMS_ASSIGNOR_NAME_CONFIG,
            (groupConfigName, brokerValue) -> groupCoordinatorConfig.streamsGroupAssignorNames().get(0)
        );
        return defaults;
    }

    // ********* General Configuration **********

    public int brokerSessionTimeoutMs() {
        return getInt(KRaftConfigs.BROKER_SESSION_TIMEOUT_MS_CONFIG);
    }

    public long controllerPerformanceSamplePeriodMs() {
        return getLong(KRaftConfigs.CONTROLLER_PERFORMANCE_SAMPLE_PERIOD_MS);
    }

    public long controllerPerformanceAlwaysLogThresholdMs() {
        return getLong(KRaftConfigs.CONTROLLER_PERFORMANCE_ALWAYS_LOG_THRESHOLD_MS);
    }

    public Set<ProcessRole> processRoles() {
        return getList(KRaftConfigs.PROCESS_ROLES_CONFIG).stream()
            .map(ProcessRole::fromString)
            .collect(Collectors.toUnmodifiableSet());
    }

    public String metadataLogDir() {
        String dir = getString(MetadataLogConfig.METADATA_LOG_DIR_CONFIG);
        return dir != null ? dir : logDirs().get(0);
    }

    public long serverMaxStartupTimeMs() {
        return getLong(KRaftConfigs.SERVER_MAX_STARTUP_TIME_MS_CONFIG);
    }

    public Integer messageMaxBytes() {
        return getInt(ServerConfigs.MESSAGE_MAX_BYTES_CONFIG);
    }

    public Integer maxDecompressedMessageBytes() {
        return getInt(ServerConfigs.MAX_DECOMPRESSED_MESSAGE_BYTES_CONFIG);
    }

    public int getNumReplicaAlterLogDirsThreads() {
        Integer numThreads = getInt(ServerConfigs.NUM_REPLICA_ALTER_LOG_DIRS_THREADS_CONFIG);
        return numThreads != null ? numThreads : logDirs().size();
    }

    // ********* Metadata Configuration **********

    public long metadataSnapshotMaxNewRecordBytes() {
        return getLong(MetadataLogConfig.METADATA_SNAPSHOT_MAX_NEW_RECORD_BYTES_CONFIG);
    }

    public long metadataSnapshotMaxIntervalMs() {
        return getLong(MetadataLogConfig.METADATA_SNAPSHOT_MAX_INTERVAL_MS_CONFIG);
    }

    public OptionalLong metadataMaxIdleIntervalNs() {
        long value = TimeUnit.MILLISECONDS.toNanos(getInt(MetadataLogConfig.METADATA_MAX_IDLE_INTERVAL_MS_CONFIG));
        return value > 0 ? OptionalLong.of(value) : OptionalLong.empty();
    }

    // ********* Rack Configuration **********

    public Optional<String> replicaSelectorClassName() {
        return Optional.ofNullable(getString(ReplicationConfigs.REPLICA_SELECTOR_CLASS_CONFIG));
    }

    // ********* Replication Configuration **********

    public long replicaLagTimeMaxMs() {
        return getLong(ReplicationConfigs.REPLICA_LAG_TIME_MAX_MS_CONFIG);
    }

    public int replicaSocketTimeoutMs() {
        return getInt(ReplicationConfigs.REPLICA_SOCKET_TIMEOUT_MS_CONFIG);
    }

    public int replicaSocketReceiveBufferBytes() {
        return getInt(ReplicationConfigs.REPLICA_SOCKET_RECEIVE_BUFFER_BYTES_CONFIG);
    }

    public int replicaFetchMaxBytes() {
        return getInt(ReplicationConfigs.REPLICA_FETCH_MAX_BYTES_CONFIG);
    }

    public int replicaFetchWaitMaxMs() {
        return getInt(ReplicationConfigs.REPLICA_FETCH_WAIT_MAX_MS_CONFIG);
    }

    public int replicaFetchMinBytes() {
        return getInt(ReplicationConfigs.REPLICA_FETCH_MIN_BYTES_CONFIG);
    }

    public int replicaFetchResponseMaxBytes() {
        return getInt(ReplicationConfigs.REPLICA_FETCH_RESPONSE_MAX_BYTES_CONFIG);
    }

    public int replicaFetchBackoffMs() {
        return getInt(ReplicationConfigs.REPLICA_FETCH_BACKOFF_MS_CONFIG);
    }

    public long replicaHighWatermarkCheckpointIntervalMs() {
        return getLong(ReplicationConfigs.REPLICA_HIGH_WATERMARK_CHECKPOINT_INTERVAL_MS_CONFIG);
    }

    public int fetchPurgatoryPurgeIntervalRequests() {
        return getInt(ReplicationConfigs.FETCH_PURGATORY_PURGE_INTERVAL_REQUESTS_CONFIG);
    }

    public int producerPurgatoryPurgeIntervalRequests() {
        return getInt(ReplicationConfigs.PRODUCER_PURGATORY_PURGE_INTERVAL_REQUESTS_CONFIG);
    }

    public int deleteRecordsPurgatoryPurgeIntervalRequests() {
        return getInt(ReplicationConfigs.DELETE_RECORDS_PURGATORY_PURGE_INTERVAL_REQUESTS_CONFIG);
    }

    public boolean autoLeaderRebalanceEnable() {
        return getBoolean(ReplicationConfigs.AUTO_LEADER_REBALANCE_ENABLE_CONFIG);
    }

    public long leaderImbalanceCheckIntervalSeconds() {
        return getLong(ReplicationConfigs.LEADER_IMBALANCE_CHECK_INTERVAL_SECONDS_CONFIG);
    }

    public long uncleanLeaderElectionCheckIntervalMs() {
        return getLong(ReplicationConfigs.UNCLEAN_LEADER_ELECTION_INTERVAL_MS_CONFIG);
    }

    public Boolean uncleanLeaderElectionEnable() {
        return getBoolean(ReplicationConfigs.UNCLEAN_LEADER_ELECTION_ENABLE_CONFIG);
    }

    public Boolean followerFetchLastTieredOffsetEnable() {
        return getBoolean(ReplicationConfigs.FOLLOWER_FETCH_LAST_TIERED_OFFSET_ENABLE_CONFIG);
    }

    // ********* Controlled Shutdown Configuration **********

    public boolean controlledShutdownEnable() {
        return getBoolean(ServerConfigs.CONTROLLED_SHUTDOWN_ENABLE_CONFIG);
    }

    // ********* Group Coordinator Configuration **********

    @SuppressWarnings("removal")
    public Set<GroupType> groupCoordinatorRebalanceProtocols() {
        return getList(GroupCoordinatorConfig.GROUP_COORDINATOR_REBALANCE_PROTOCOLS_CONFIG)
                .stream()
                .map(s -> GroupType.valueOf(s.toUpperCase(Locale.ROOT)))
                .collect(Collectors.toUnmodifiableSet());
    }

    @SuppressWarnings("removal")
    protected void validateGroupCoordinatorRebalanceProtocols(boolean doLog) {
        Set<GroupType> protocols = groupCoordinatorRebalanceProtocols();

        if (!protocols.contains(GroupType.CLASSIC)) {
            throw new ConfigException("Disabling the '" + GroupType.CLASSIC + "' protocol is not supported.");
        }

        if (doLog && protocols.contains(GroupType.SHARE)) {
            log.warn("'{}' in `{}` is deprecated. " +
                            "Share groups are controlled by the 'share.version' feature. " +
                            "This config will be removed in Kafka 5.0.",
                    GroupType.SHARE,
                    GroupCoordinatorConfig.GROUP_COORDINATOR_REBALANCE_PROTOCOLS_CONFIG);
        }

        if (doLog && originals().containsKey(GroupCoordinatorConfig.GROUP_COORDINATOR_REBALANCE_PROTOCOLS_CONFIG)) {
            Set<GroupType> defaultProtocols = GroupCoordinatorConfig.GROUP_COORDINATOR_REBALANCE_PROTOCOLS_DEFAULT
                    .stream()
                    .map(s -> GroupType.valueOf(s.toUpperCase(Locale.ROOT)))
                    .collect(Collectors.toUnmodifiableSet());

            Set<GroupType> missingProtocols = new HashSet<>(defaultProtocols);
            missingProtocols.removeAll(protocols);

            if (!missingProtocols.isEmpty()) {
                log.warn("The config `{}` is deprecated and will be removed in Kafka 5.0. " +
                                "The following protocol(s) are currently disabled: {}. " +
                                "In Kafka 5.0, all protocols will always be enabled and controlled solely by feature versions " +
                                "(group.version, streams.version, share.version) via kafka-features.sh. " +
                                "Please remove the configuration, which will restore all protocols to the default enabled state, to prepare for the upgrade.",
                        GroupCoordinatorConfig.GROUP_COORDINATOR_REBALANCE_PROTOCOLS_CONFIG,
                        missingProtocols.stream().map(GroupType::toString).collect(Collectors.joining(", ")));
            } else {
                log.warn("The config `{}` is deprecated and will be removed in Kafka 5.0. " +
                                "Please remove the configuration to prepare for the upgrade.",
                        GroupCoordinatorConfig.GROUP_COORDINATOR_REBALANCE_PROTOCOLS_CONFIG);
            }
        }
    }

    // ********* Metric Configuration **********

    public int metricNumSamples() {
        return getInt(MetricConfigs.METRIC_NUM_SAMPLES_CONFIG);
    }

    public long metricSampleWindowMs() {
        return getLong(MetricConfigs.METRIC_SAMPLE_WINDOW_MS_CONFIG);
    }

    public String metricRecordingLevel() {
        return getString(MetricConfigs.METRIC_RECORDING_LEVEL_CONFIG);
    }

    // ********* Kafka Client Telemetry Metrics Configuration **********

    public int clientTelemetryMaxBytes() {
        return getInt(MetricConfigs.CLIENT_TELEMETRY_MAX_BYTES_CONFIG);
    }

    // ********* SSL/SASL Configuration **********
    // Security configs may be overridden for listeners, so it is not safe to use the base values.
    // Hence the base SSL/SASL configs are not fields of KafkaConfig, listener configs should be
    // retrieved using KafkaConfig#valuesWithPrefixOverride

    @SuppressWarnings("unchecked")
    protected Set<String> saslEnabledMechanisms(ListenerName listenerName) {
        Object value = valuesWithPrefixOverride(listenerName.configPrefix())
                .get(BrokerSecurityConfigs.SASL_ENABLED_MECHANISMS_CONFIG);
        if (value != null) {
            return Set.copyOf((List<String>) value);
        }
        return Set.of();
    }

    public String saslMechanismInterBrokerProtocol() {
        return getString(BrokerSecurityConfigs.SASL_MECHANISM_INTER_BROKER_PROTOCOL_CONFIG);
    }

    public String saslMechanismMirrorAdminProtocol() {
        String configured = getString(BrokerSecurityConfigs.SASL_MECHANISM_MIRROR_ADMIN_PROTOCOL_CONFIG);
        return configured != null ? configured : saslMechanismInterBrokerProtocol();
    }

    public String saslMechanismControllerProtocol() {
        return getString(KRaftConfigs.SASL_MECHANISM_CONTROLLER_PROTOCOL_CONFIG);
    }

    // ********* Fetch Configuration **********

    public int maxIncrementalFetchSessionCacheSlots() {
        return getInt(ServerConfigs.MAX_INCREMENTAL_FETCH_SESSION_CACHE_SLOTS_CONFIG);
    }

    public int maxPartitionsPerFetchSession() {
        return getInt(ServerConfigs.MAX_PARTITIONS_PER_FETCH_SESSION_CONFIG);
    }

    public int messageMaxArrayLength() {
        return getInt(ServerConfigs.MESSAGE_MAX_ARRAY_LENGTH_CONFIG);
    }

    public int fetchMaxBytes() {
        return getInt(ServerConfigs.FETCH_MAX_BYTES_CONFIG);
    }

    // ********* Request Limit Configuration **********

    public int maxRequestPartitionSizeLimit() {
        return getInt(ServerConfigs.MAX_REQUEST_PARTITION_SIZE_LIMIT_CONFIG);
    }

    public boolean deleteTopicEnable() {
        return getBoolean(ServerConfigs.DELETE_TOPIC_ENABLE_CONFIG);
    }

    public String compressionType() {
        return getString(ServerConfigs.COMPRESSION_TYPE_CONFIG);
    }

    public Integer gzipCompressionLevel() {
        return getInt(ServerConfigs.COMPRESSION_GZIP_LEVEL_CONFIG);
    }

    public Integer lz4CompressionLevel() {
        return getInt(ServerConfigs.COMPRESSION_LZ4_LEVEL_CONFIG);
    }

    public Integer zstdCompressionLevel() {
        return getInt(ServerConfigs.COMPRESSION_ZSTD_LEVEL_CONFIG);
    }

    // ********* Internal Configurations **********

    public boolean unstableApiVersionsEnabled() {
        return getBoolean(ServerConfigs.UNSTABLE_API_VERSIONS_ENABLE_CONFIG);
    }

    public boolean unstableFeatureVersionsEnabled() {
        return getBoolean(ServerConfigs.UNSTABLE_FEATURE_VERSIONS_ENABLE_CONFIG);
    }

}
