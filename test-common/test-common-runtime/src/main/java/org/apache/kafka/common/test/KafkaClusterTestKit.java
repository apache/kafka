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

package org.apache.kafka.common.test;

import kafka.server.BrokerServer;
import kafka.server.ControllerServer;
import kafka.server.FaultHandlerFactory;
import kafka.server.KafkaConfig;
import kafka.server.KafkaRaftServer;
import kafka.server.SharedServer;

import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.config.SaslConfigs;
import org.apache.kafka.common.config.internals.BrokerSecurityConfigs;
import org.apache.kafka.common.metadata.FeatureLevelRecord;
import org.apache.kafka.common.metadata.UserScramCredentialRecord;
import org.apache.kafka.common.metrics.Metrics;
import org.apache.kafka.common.network.ListenerName;
import org.apache.kafka.common.security.auth.SecurityProtocol;
import org.apache.kafka.common.test.api.TestKitDefaults;
import org.apache.kafka.common.utils.Time;
import org.apache.kafka.common.utils.Utils;
import org.apache.kafka.common.utils.internals.ThreadUtils;
import org.apache.kafka.controller.Controller;
import org.apache.kafka.metadata.authorizer.StandardAuthorizer;
import org.apache.kafka.metadata.properties.MetaPropertiesEnsemble;
import org.apache.kafka.metadata.storage.Formatter;
import org.apache.kafka.network.SocketServerConfigs;
import org.apache.kafka.raft.DynamicVoters;
import org.apache.kafka.raft.KRaftConfigs;
import org.apache.kafka.raft.MetadataLogConfig;
import org.apache.kafka.raft.QuorumConfig;
import org.apache.kafka.server.KafkaRaftManager;
import org.apache.kafka.server.ServerSocketFactory;
import org.apache.kafka.server.common.ApiMessageAndVersion;
import org.apache.kafka.server.common.MetadataVersion;
import org.apache.kafka.server.config.ServerConfigs;
import org.apache.kafka.server.fault.FaultHandler;
import org.apache.kafka.storage.internals.log.CleanerConfig;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.event.Level;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.AbstractMap.SimpleImmutableEntry;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.apache.kafka.server.config.ReplicationConfigs.INTER_BROKER_LISTENER_NAME_CONFIG;
import static org.apache.kafka.server.config.ServerLogConfigs.LOG_DIRS_CONFIG;


/**
 * An in-process Kafka cluster for integration testing.
 *
 * <p>This class starts real {@link BrokerServer} and {@link ControllerServer} instances
 * inside the test JVM (no Docker required), providing fast startup and direct access
 * to server internals. It is the backing implementation for {@code @ClusterTest}.
 *
 * @see org.apache.kafka.common.test.api.ClusterTest
 */
public class KafkaClusterTestKit implements AutoCloseable {
    private static final Logger log = LoggerFactory.getLogger(KafkaClusterTestKit.class);

    static class SimpleFaultHandlerFactory implements FaultHandlerFactory {
        private final MockFaultHandler fatalFaultHandler = new MockFaultHandler("fatalFaultHandler");
        private final MockFaultHandler nonFatalFaultHandler = new MockFaultHandler("nonFatalFaultHandler");

        MockFaultHandler fatalFaultHandler() {
            return fatalFaultHandler;
        }

        MockFaultHandler nonFatalFaultHandler() {
            return nonFatalFaultHandler;
        }

        @Override
        public FaultHandler build(String name, boolean fatal, Runnable action) {
            if (fatal) {
                return fatalFaultHandler;
            } else {
                return nonFatalFaultHandler;
            }
        }
    }

    public static class Builder {
        private final TestKitNodes nodes;
        private final Map<String, Object> configProps = new HashMap<>();
        private final SimpleFaultHandlerFactory faultHandlerFactory = new SimpleFaultHandlerFactory();
        private final PreboundSocketFactoryManager socketFactoryManager = new PreboundSocketFactoryManager();
        private final String brokerListenerName;
        private final String controllerListenerName;
        private final String brokerSecurityProtocol;
        private final String controllerSecurityProtocol;
        private boolean standalone;
        private Optional<Map<Integer, Uuid>> initialVoterSet = Optional.empty();

        public Builder(TestKitNodes nodes) {
            this.nodes = nodes;
            this.brokerListenerName = nodes.brokerListenerName().value();
            this.controllerListenerName = nodes.controllerListenerName().value();
            this.brokerSecurityProtocol = nodes.brokerListenerProtocol().name;
            this.controllerSecurityProtocol = nodes.controllerListenerProtocol().name;
        }

        public Builder setConfigProp(String key, Object value) {
            this.configProps.put(key, value);
            return this;
        }

        public Builder setStandalone(boolean standalone) {
            this.standalone = standalone;
            return this;
        }

        public Builder setInitialVoterSet(Map<Integer, Uuid> initialVoterSet) {
            this.initialVoterSet = Optional.of(initialVoterSet);
            return this;
        }

        private KafkaConfig createNodeConfig(TestKitNode node, Map<String, Object> sslConfig) throws IOException {
            TestKitNode brokerNode = nodes.brokerNodes().get(node.id());
            TestKitNode controllerNode = nodes.controllerNodes().get(node.id());

            Map<String, Object> props = new HashMap<>(configProps);
            props.put(KRaftConfigs.SERVER_MAX_STARTUP_TIME_MS_CONFIG,
                    Long.toString(TimeUnit.MINUTES.toMillis(10)));
            props.put(KRaftConfigs.PROCESS_ROLES_CONFIG, roles(node.id()));
            props.put(KRaftConfigs.NODE_ID_CONFIG, Integer.toString(node.id()));

            // In combined mode, always prefer the metadata log directory of the controller node.
            if (controllerNode != null) {
                props.put(MetadataLogConfig.METADATA_LOG_DIR_CONFIG,
                        controllerNode.metadataDirectory());
                setSecurityProtocolProps(props, controllerSecurityProtocol, sslConfig);
            } else {
                props.put(MetadataLogConfig.METADATA_LOG_DIR_CONFIG,
                        node.metadataDirectory());
            }
            if (brokerNode != null) {
                // Set the log.dirs according to the broker node setting (if there is a broker node)
                props.put(LOG_DIRS_CONFIG,
                        String.join(",", brokerNode.logDataDirectories()));
                setSecurityProtocolProps(props, brokerSecurityProtocol, sslConfig);
            } else {
                // Set log.dirs equal to the metadata directory if there is just a controller.
                props.put(LOG_DIRS_CONFIG,
                    controllerNode.metadataDirectory());
            }

            // We allow configuring the listeners and related properties via Builder::setConfigProp,
            // and they shouldn't be overridden here
            props.putIfAbsent(SocketServerConfigs.LISTENER_SECURITY_PROTOCOL_MAP_CONFIG, String.format("%s:%s,%s:%s",
                    brokerListenerName, brokerSecurityProtocol, controllerListenerName, controllerSecurityProtocol));
            props.putIfAbsent(SocketServerConfigs.LISTENERS_CONFIG, listeners(node.id()));
            props.putIfAbsent(INTER_BROKER_LISTENER_NAME_CONFIG, brokerListenerName);
            props.putIfAbsent(KRaftConfigs.CONTROLLER_LISTENER_NAMES_CONFIG, controllerListenerName);

            if (!standalone && initialVoterSet.isEmpty()) {
                StringBuilder quorumVoterStringBuilder = new StringBuilder();
                String prefix = "";
                for (int nodeId : nodes.controllerNodes().keySet()) {
                    quorumVoterStringBuilder.append(prefix).
                        append(nodeId).
                        append("@").
                        append("localhost").
                        append(":").
                        append(socketFactoryManager.getOrCreatePortForListener(nodeId, controllerListenerName));
                    prefix = ",";
                }
                props.put(QuorumConfig.QUORUM_VOTERS_CONFIG, quorumVoterStringBuilder.toString());
            } else {
                StringBuilder bootstrapServersStringBuilder = new StringBuilder();
                String prefix = "";
                for (int nodeId : nodes.controllerNodes().keySet()) {
                    bootstrapServersStringBuilder.append(prefix).
                        append("localhost").
                        append(":").
                        append(socketFactoryManager.getOrCreatePortForListener(nodeId, controllerListenerName));
                    prefix = ",";
                }
                props.put(QuorumConfig.QUORUM_BOOTSTRAP_SERVERS_CONFIG, bootstrapServersStringBuilder.toString());
            }

            // reduce log cleaner offset map memory usage
            props.putIfAbsent(CleanerConfig.LOG_CLEANER_DEDUPE_BUFFER_SIZE_PROP, "2097152");

            // do not include auto join config in broker nodes
            if (brokerNode != null) {
                props.remove(QuorumConfig.QUORUM_AUTO_JOIN_ENABLE_CONFIG);
            }

            // Add associated broker node property overrides
            if (brokerNode != null) {
                props.putAll(brokerNode.propertyOverrides());
            }
            // Add associated controller node property overrides
            if (controllerNode != null) {
                props.putAll(controllerNode.propertyOverrides());
            }
            props.putIfAbsent(ServerConfigs.UNSTABLE_FEATURE_VERSIONS_ENABLE_CONFIG, "true");
            props.putIfAbsent(ServerConfigs.UNSTABLE_API_VERSIONS_ENABLE_CONFIG, "true");
            return new KafkaConfig(props, false);
        }

        private void setSecurityProtocolProps(
            Map<String, Object> props,
            String securityProtocol,
            Map<String, Object> sslConfig
        ) {
            if (securityProtocol.equals(SecurityProtocol.SASL_PLAINTEXT.name)) {
                props.putIfAbsent(BrokerSecurityConfigs.SASL_ENABLED_MECHANISMS_CONFIG, "PLAIN");
                props.putIfAbsent(BrokerSecurityConfigs.SASL_MECHANISM_INTER_BROKER_PROTOCOL_CONFIG, "PLAIN");
                props.putIfAbsent(KRaftConfigs.SASL_MECHANISM_CONTROLLER_PROTOCOL_CONFIG, "PLAIN");
                maybeSetPlainAuthorizerProps(props);
            } else if (securityProtocol.equals(SecurityProtocol.SASL_SSL.name)) {
                props.putIfAbsent(BrokerSecurityConfigs.SASL_ENABLED_MECHANISMS_CONFIG, "PLAIN");
                props.putIfAbsent(BrokerSecurityConfigs.SASL_MECHANISM_INTER_BROKER_PROTOCOL_CONFIG, "PLAIN");
                props.putIfAbsent(KRaftConfigs.SASL_MECHANISM_CONTROLLER_PROTOCOL_CONFIG, "PLAIN");
                maybeSetPlainAuthorizerProps(props);
                sslConfig.forEach(props::putIfAbsent);
            } else if (securityProtocol.equals(SecurityProtocol.SSL.name)) {
                sslConfig.forEach(props::putIfAbsent);
            }
        }

        private void maybeSetPlainAuthorizerProps(Map<String, Object> props) {
            if (isPlainSaslMechanism(props)) {
                props.putIfAbsent(ServerConfigs.AUTHORIZER_CLASS_NAME_CONFIG, StandardAuthorizer.class.getName());
                props.putIfAbsent(StandardAuthorizer.ALLOW_EVERYONE_IF_NO_ACL_IS_FOUND_CONFIG, "false");
                props.putIfAbsent(StandardAuthorizer.SUPER_USERS_CONFIG, "User:" + JaasUtils.KAFKA_PLAIN_ADMIN);
            }
        }

        private boolean isPlainSaslMechanism(Map<String, Object> props) {
            Object mechanism = props.get(BrokerSecurityConfigs.SASL_ENABLED_MECHANISMS_CONFIG);
            if (mechanism == null) return true;
            for (String m : mechanism.toString().split(",")) {
                if (m.trim().equalsIgnoreCase("PLAIN")) return true;
            }
            return false;
        }

        private Optional<File> maybeSetupJaasFile() throws Exception {
            if ((brokerSecurityProtocol.equals(SecurityProtocol.SASL_PLAINTEXT.name) ||
                    brokerSecurityProtocol.equals(SecurityProtocol.SASL_SSL.name)) &&
                    isPlainSaslMechanism(configProps)) {
                File file = JaasUtils.writeJaasContextsToFile(Set.of(
                    new JaasUtils.JaasSection(JaasUtils.KAFKA_SERVER_CONTEXT_NAME,
                        List.of(
                            JaasUtils.plainLoginModule(
                                JaasUtils.KAFKA_PLAIN_ADMIN,
                                JaasUtils.KAFKA_PLAIN_ADMIN_PASSWORD,
                                true,
                                Map.of(
                                    JaasUtils.KAFKA_PLAIN_USER1, JaasUtils.KAFKA_PLAIN_USER1_PASSWORD,
                                    JaasUtils.KAFKA_PLAIN_ADMIN, JaasUtils.KAFKA_PLAIN_ADMIN_PASSWORD)
                            )
                        )
                    )
                ));
                JaasUtils.refreshJavaLoginConfigParam(file);
                return Optional.of(file);
            }
            return Optional.empty();
        }

        public KafkaClusterTestKit build() throws Exception {
            Map<Integer, ControllerServer> controllers = new HashMap<>();
            Map<Integer, BrokerServer> brokers = new HashMap<>();
            Map<Integer, SharedServer> jointServers = new HashMap<>();
            Optional<File> jaasFile = maybeSetupJaasFile();
            SslManager sslManager = new SslManager();
            Map<String, Object> sslConfig = sslManager.createSslConfig();
            AutoCloseable cleanup = () -> {
                if (jaasFile.isPresent()) {
                    Utils.delete(jaasFile.get());
                }
                sslManager.close();
                nodes.deleteTemporaryBaseDirectory();
            };
            try {
                var baseDirectory = new File(nodes.baseDirectory());
                for (TestKitNode node : nodes.controllerNodes().values()) {
                    socketFactoryManager.getOrCreatePortForListener(node.id(), controllerListenerName);
                }
                for (TestKitNode node : nodes.brokerNodes().values()) {
                    socketFactoryManager.getOrCreatePortForListener(node.id(), brokerListenerName);
                }
                for (TestKitNode node : nodes.controllerNodes().values()) {
                    setupNodeDirectories(baseDirectory, node.metadataDirectory(), List.of());
                    KafkaConfig config = createNodeConfig(node, sslConfig);
                    SharedServer sharedServer = createSharedServer(
                        config,
                        node.initialMetaPropertiesEnsemble(),
                        faultHandlerFactory,
                        socketFactoryManager.getOrCreateSocketFactory(node.id())
                    );
                    ControllerServer controller = null;
                    try {
                        controller = new ControllerServer(
                                sharedServer,
                                KafkaRaftServer.configSchema(),
                                nodes.bootstrapMetadata());
                    } catch (Throwable e) {
                        log.error("Error creating controller {}", node.id(), e);
                        Utils.swallow(log, Level.WARN, "sharedServer.stopForController error", sharedServer::stopForController);
                        throw e;
                    }
                    controllers.put(node.id(), controller);
                    jointServers.put(node.id(), sharedServer);
                }
                for (TestKitNode node : nodes.brokerNodes().values()) {
                    SharedServer sharedServer = jointServers.get(node.id());
                    if (sharedServer == null) {
                        KafkaConfig config = createNodeConfig(node, sslConfig);
                        sharedServer = createSharedServer(
                            config,
                            node.initialMetaPropertiesEnsemble(),
                            faultHandlerFactory,
                            socketFactoryManager.getOrCreateSocketFactory(node.id())
                        );
                        jointServers.put(node.id(), sharedServer);
                    }
                    BrokerServer broker = null;
                    try {
                        broker = new BrokerServer(sharedServer);
                    } catch (Throwable e) {
                        log.error("Error creating broker {}", node.id(), e);
                        Utils.swallow(log, Level.WARN, "sharedServer.stopForBroker error", sharedServer::stopForBroker);
                        throw e;
                    }
                    brokers.put(node.id(), broker);
                }
            } catch (Exception e) {
                for (BrokerServer brokerServer : brokers.values()) {
                    brokerServer.shutdown();
                }
                for (ControllerServer controller : controllers.values()) {
                    controller.shutdown();
                }
                cleanup.close();
                socketFactoryManager.close();
                throw e;
            }
            return new KafkaClusterTestKit(
                    nodes,
                    controllers,
                    brokers,
                    faultHandlerFactory,
                    socketFactoryManager,
                    sslManager,
                    cleanup,
                    standalone,
                    initialVoterSet);
        }

        private String listeners(int node) {
            if (nodes.isCombined(node)) {
                return String.format("%s://localhost:0,%s://localhost:0", brokerListenerName, controllerListenerName);
            }
            if (nodes.controllerNodes().containsKey(node)) {
                return String.format("%s://localhost:0", controllerListenerName);
            }
            return String.format("%s://localhost:0", brokerListenerName);
        }

        private String roles(int node) {
            if (nodes.isCombined(node)) {
                return "broker,controller";
            }
            if (nodes.controllerNodes().containsKey(node)) {
                return "controller";
            }
            return "broker";
        }

        private static void setupNodeDirectories(File baseDirectory,
                                                 String metadataDirectory,
                                                 Collection<String> logDataDirectories) throws Exception {
            Files.createDirectories(new File(baseDirectory, "local").toPath());
            Files.createDirectories(Paths.get(metadataDirectory));
            for (String logDataDirectory : logDataDirectories) {
                Files.createDirectories(Paths.get(logDataDirectory));
            }
        }
    }

    private static final String KAFKA_CLUSTER_THREAD_PREFIX = "kafka-cluster-test-kit-";
    private final ExecutorService executorService;
    private final KafkaClusterThreadFactory threadFactory = new KafkaClusterThreadFactory(KAFKA_CLUSTER_THREAD_PREFIX);
    private final TestKitNodes nodes;
    private final Map<Integer, ControllerServer> controllers;
    private final Map<Integer, BrokerServer> brokers;
    private final SimpleFaultHandlerFactory faultHandlerFactory;
    private final PreboundSocketFactoryManager socketFactoryManager;
    private final String controllerListenerName;
    private final SslManager sslManager;
    private final AutoCloseable cleanup;
    private final boolean standalone;
    private final Optional<Map<Integer, Uuid>> initialVoterSet;

    private KafkaClusterTestKit(
        TestKitNodes nodes,
        Map<Integer, ControllerServer> controllers,
        Map<Integer, BrokerServer> brokers,
        SimpleFaultHandlerFactory faultHandlerFactory,
        PreboundSocketFactoryManager socketFactoryManager,
        SslManager sslManager,
        AutoCloseable cleanup,
        boolean standalone,
        Optional<Map<Integer, Uuid>> initialVoterSet
    ) {
        /*
          Number of threads = Total number of brokers + Total number of controllers + Total number of Raft Managers
                            = Total number of brokers + Total number of controllers * 2
                              (Raft Manager per broker/controller)
        */
        int numOfExecutorThreads = (nodes.brokerNodes().size() + nodes.controllerNodes().size()) * 2;
        this.executorService = Executors.newFixedThreadPool(numOfExecutorThreads, threadFactory);
        this.nodes = nodes;
        this.controllers = new ConcurrentHashMap<>(controllers);
        this.brokers = new ConcurrentHashMap<>(brokers);
        this.faultHandlerFactory = faultHandlerFactory;
        this.socketFactoryManager = socketFactoryManager;
        this.controllerListenerName = nodes.controllerListenerName().value();
        this.sslManager = sslManager;
        this.cleanup = cleanup;
        this.standalone = standalone;
        this.initialVoterSet = initialVoterSet;
    }

    private static SharedServer createSharedServer(
        KafkaConfig config,
        MetaPropertiesEnsemble metaPropsEnsemble,
        FaultHandlerFactory faultHandlerFactory,
        ServerSocketFactory socketFactory
    ) {
        return new SharedServer(
            config,
            metaPropsEnsemble,
            Time.SYSTEM,
            new Metrics(),
            CompletableFuture.completedFuture(QuorumConfig.parseVoterConnections(config.quorumConfig().voters())),
            QuorumConfig.parseBootstrapServers(config.quorumConfig().bootstrapServers()),
            faultHandlerFactory,
            socketFactory
        );
    }

    private SharedServer recreateSharedServer(SharedServer previous, Map<String, Object> propOverrides) {
        var staticProps = new HashMap<Object, Object>(previous.brokerConfig().props());
        staticProps.putAll(propOverrides);
        return createSharedServer(
            new KafkaConfig(staticProps, false),
            previous.metaPropsEnsemble(),
            faultHandlerFactory,
            socketFactoryManager.getOrCreateSocketFactory(previous.nodeId())
        );
    }

    public void format() throws Exception {
        List<Future<?>> futures = new ArrayList<>();
        try {
            for (ControllerServer controller : controllers.values()) {
                futures.add(executorService.submit(() -> formatNode(controller.sharedServer().metaPropsEnsemble())));
            }
            for (Entry<Integer, BrokerServer> entry : brokers.entrySet()) {
                BrokerServer broker = entry.getValue();
                if (!nodes.isCombined(nodes().brokerNodes().get(entry.getKey()).id())) {
                    futures.add(executorService.submit(() -> formatNode(broker.sharedServer().metaPropsEnsemble())));
                }
            }
            for (Future<?> future: futures) {
                future.get();
            }
        } catch (Exception e) {
            for (Future<?> future: futures) {
                future.cancel(true);
            }
            throw e;
        }
    }

    private void formatNode(
        MetaPropertiesEnsemble ensemble
    ) {
        try {
            final var nodeId = ensemble.nodeId().getAsInt();
            Formatter formatter = new Formatter();
            formatter.setNodeId(nodeId);
            formatter.setClusterId(ensemble.clusterId().get());
            formatter.setDirectories(ensemble.logDirProps().keySet());
            if (formatter.directories().isEmpty()) {
                return;
            }
            formatter.setReleaseVersion(nodes.bootstrapMetadata().metadataVersion());
            formatter.setUnstableFeatureVersionsEnabled(true);
            formatter.setIgnoreFormatted(false);
            formatter.setControllerListenerName(controllerListenerName);
            formatter.setMetadataLogDirectory(ensemble.metadataLogDir().get());

            List<ApiMessageAndVersion> additionalRecords = new ArrayList<>();
            for (ApiMessageAndVersion record : nodes.bootstrapMetadata().records()) {
                if (record.message() instanceof FeatureLevelRecord featureRecord) {
                    if (!featureRecord.name().equals(MetadataVersion.FEATURE_NAME)) {
                        formatter.setFeatureLevel(featureRecord.name(), featureRecord.featureLevel());
                    }
                } else if (!(record.message() instanceof UserScramCredentialRecord)) {
                    additionalRecords.add(record);
                } else {
                    throw new IllegalStateException("UserScramCredentialRecord is not supported in " +
                        "bootstrap metadata. Use Formatter.setScramArguments() instead.");
                }
            }
            for (String disabledFeature : nodes.disabledFeatures()) {
                formatter.setFeatureLevel(disabledFeature, (short) 0);
            }
            formatter.setAdditionalBootstrapRecords(additionalRecords);

            StringBuilder dynamicVotersBuilder = new StringBuilder();
            String prefix = "";
            if (standalone) {
                if (nodeId == TestKitDefaults.BROKER_ID_OFFSET + TestKitDefaults.CONTROLLER_ID_OFFSET) {
                    final var controllerNode = nodes.controllerNodes().get(nodeId);
                    dynamicVotersBuilder.append(
                        String.format(
                            "%d@localhost:%d:%s",
                            controllerNode.id(),
                            socketFactoryManager.
                                getOrCreatePortForListener(controllerNode.id(), controllerListenerName),
                            controllerNode.metadataDirectoryId()
                        )
                    );
                    formatter.setInitialControllers(DynamicVoters.parse(dynamicVotersBuilder.toString()));
                }
                // when the nodeId != TestKitDefaults.CONTROLLER_ID_OFFSET, the node is formatting with
                // the --no-initial-controllers flag
                formatter.setHasDynamicQuorum(true);
            } else if (initialVoterSet.isPresent()) {
                for (final var controllerNode : initialVoterSet.get().entrySet()) {
                    final var voterId = controllerNode.getKey();
                    final var voterDirectoryId = controllerNode.getValue();
                    dynamicVotersBuilder.append(prefix);
                    prefix = ",";
                    dynamicVotersBuilder.append(
                        String.format(
                            "%d@localhost:%d:%s",
                            voterId,
                            socketFactoryManager.
                                getOrCreatePortForListener(voterId, controllerListenerName),
                            voterDirectoryId
                        )
                    );
                }
                formatter.setInitialControllers(DynamicVoters.parse(dynamicVotersBuilder.toString()));
                formatter.setHasDynamicQuorum(true);
            }
            formatter.run();
        } catch (Exception e) {
            throw new RuntimeException("Failed to format node " + ensemble.nodeId(), e);
        }
    }

    public void startup() throws ExecutionException, InterruptedException {
        List<Future<?>> controllerFutures = new ArrayList<>();
        List<Future<?>> brokerFutures = new ArrayList<>();
        try {
            // Startup order matches `KafkaRaftServer`: controllers before brokers.
            // Submit all controllers concurrently (avoids deadlocking a multi-controller
            // quorum), then await them before starting brokers so a broker can't fail
            // catching up to a not-yet-ready controller and leak threads (KAFKA-15104).
            for (ControllerServer controller : controllers.values()) {
                controllerFutures.add(executorService.submit(controller::startup));
            }
            for (Future<?> future : controllerFutures) {
                future.get();
            }
            for (BrokerServer broker : brokers.values()) {
                brokerFutures.add(executorService.submit(broker::startup));
            }
            for (Future<?> future : brokerFutures) {
                future.get();
            }
        } catch (Exception e) {
            brokerFutures.forEach(future -> future.cancel(true));
            controllerFutures.forEach(future -> future.cancel(true));
            throw e;
        }
        waitForReadyBrokers();
        waitForRegisteredControllers();
    }

    /**
     * Stops and restarts the brokers with swapped client listener ports. This simulates a network routing
     * anomaly, such as a misconfigured proxy. Clients should rebootstrap, reconnect and continue working.
     *
     * @param nodeId1       The ID of the first broker.
     * @param nodeId2       The ID of the second broker.
     */
    public void restartBrokersWithSwappedClientListenerPorts(int nodeId1, int nodeId2) throws IOException {
        if (nodeId1 == nodeId2) {
            throw new IllegalArgumentException("Broker IDs must not be equal");
        }
        BrokerServer broker1 = brokers.get(nodeId1);
        if (broker1 == null) {
            throw new IllegalArgumentException("Unknown broker ID " + nodeId1);
        }
        BrokerServer broker2 = brokers.get(nodeId2);
        if (broker2 == null) {
            throw new IllegalArgumentException("Unknown broker ID " + nodeId2);
        }

        String brokerListener = nodes.brokerListenerName().value();
        int brokerPort1 = broker1.boundPort(ListenerName.normalised(brokerListener));
        int brokerPort2 = broker2.boundPort(ListenerName.normalised(brokerListener));

        broker1.shutdown();
        broker2.shutdown();

        socketFactoryManager.swapPortsForListener(nodeId1, nodeId2, brokerListener, brokerPort1, brokerPort2);

        SharedServer sharedServer1 = new SharedServer(
            broker1.config(),
            broker1.sharedServer().metaPropsEnsemble(),
            Time.SYSTEM,
            new Metrics(),
            CompletableFuture.completedFuture(
                QuorumConfig.parseVoterConnections(broker1.config().quorumConfig().voters())),
            QuorumConfig.parseBootstrapServers(broker1.config().quorumConfig().bootstrapServers()),
            faultHandlerFactory,
            socketFactoryManager.getOrCreateSocketFactory(nodeId1)
        );
        broker1 = new BrokerServer(sharedServer1);
        brokers.put(nodeId1, broker1);

        SharedServer sharedServer2 = new SharedServer(
            broker2.config(),
            broker2.sharedServer().metaPropsEnsemble(),
            Time.SYSTEM,
            new Metrics(),
            CompletableFuture.completedFuture(
                QuorumConfig.parseVoterConnections(broker2.config().quorumConfig().voters())),
            QuorumConfig.parseBootstrapServers(broker2.config().quorumConfig().bootstrapServers()),
            faultHandlerFactory,
            socketFactoryManager.getOrCreateSocketFactory(nodeId2)
        );
        broker2 = new BrokerServer(sharedServer2);
        brokers.put(nodeId2, broker2);

        broker1.startup();
        broker2.startup();
    }

    /**
     * Shuts down the given broker (if it isn't already) and starts it back up with a possibly
     * modified static configuration. This allows tests to change read-only configs, such as
     * {@code log.dirs}, which can only be applied when the broker process (re)starts.
     * <p>
     * The broker keeps its identity (node ID, cluster metadata, bound ports): a new
     * {@link SharedServer}/{@link BrokerServer} pair is created from the previous broker's
     * {@link MetaPropertiesEnsemble} and socket factory, but with a {@link KafkaConfig} derived
     * from the previous one with {@code propOverrides} applied on top.
     *
     * @param nodeId         The ID of the broker to restart.
     * @param propOverrides  Configs to override in the broker's static configuration.
     * @return A future which completes once the broker has started up and all the live brokers are ready.
     */
    public CompletableFuture<Void> restartBroker(int nodeId, Map<String, Object> propOverrides) {
        var broker = brokers.get(nodeId);
        if (broker == null) {
            throw new IllegalArgumentException("Unknown broker ID " + nodeId);
        }
        return CompletableFuture.runAsync(() -> {
            if (!broker.isShutdown()) {
                broker.shutdown();
            }
            broker.awaitShutdown();
            var newBroker = new BrokerServer(recreateSharedServer(broker.sharedServer(), propOverrides));
            brokers.put(nodeId, newBroker);
            newBroker.startup();
            try {
                waitForReadyBrokers();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new CompletionException(e);
            } catch (ExecutionException e) {
                throw new CompletionException(e.getCause());
            }
        }, executorService);
    }

    /**
     * Shuts down all brokers and controllers and starts them back up with a possibly modified static
     * configuration. Every node is recreated as in {@link #restartBroker(int, Map)} and keeps its data.
     * Nodes that are already shut down are started too.
     *
     * @param perServerConfigOverrides  Configs to override in the static configuration, by node ID.
     *                                  The ID -1 applies to all nodes. If a config is set for both -1
     *                                  and a node ID, the value for the node ID is used.
     * @return A future which completes once all brokers and controllers have started up and are ready.
     * @throws IllegalArgumentException If an ID is not -1 and doesn't belong to any broker or controller.
     */
    public CompletableFuture<Void> restart(Map<Integer, Map<String, Object>> perServerConfigOverrides) {
        for (int id : perServerConfigOverrides.keySet()) {
            if (id != -1 && !brokers.containsKey(id) && !controllers.containsKey(id)) {
                throw new IllegalArgumentException("Unknown server ID " + id);
            }
        }
        return CompletableFuture.runAsync(() -> {
            try {
                shutdownServers();
                var jointServers = new HashMap<Integer, SharedServer>();
                controllers.forEach((id, controller) -> jointServers.put(id, controller.sharedServer()));
                brokers.forEach((id, broker) -> jointServers.put(id, broker.sharedServer()));
                jointServers.replaceAll((id, sharedServer) -> {
                    var propOverrides = new HashMap<>(perServerConfigOverrides.getOrDefault(-1, Map.of()));
                    propOverrides.putAll(perServerConfigOverrides.getOrDefault(id, Map.of()));
                    return recreateSharedServer(sharedServer, propOverrides);
                });
                controllers.replaceAll((id, controller) -> new ControllerServer(
                    jointServers.get(id), KafkaRaftServer.configSchema(), nodes.bootstrapMetadata()));
                brokers.replaceAll((id, broker) -> new BrokerServer(jointServers.get(id)));
                startup();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new CompletionException(e);
            } catch (ExecutionException e) {
                throw new CompletionException(e.getCause());
            }
        }, executorService);
    }

    /**
     * Wait for a controller to mark all the live brokers as ready (registered and unfenced).
     * And also wait for the metadata cache up-to-date in each live broker server.
     */
    private void waitForReadyBrokers() throws ExecutionException, InterruptedException {
        List<BrokerServer> liveBrokers = brokers.values().stream()
            .filter(broker -> !broker.isShutdown())
            .toList();
        if (liveBrokers.isEmpty()) {
            return;
        }

        // We can choose any controller, not just the active controller.
        // If we choose a standby controller, we will wait slightly longer.
        ControllerServer controllerServer = controllers.values().iterator().next();
        Controller controller = controllerServer.controller();
        controller.waitForReadyBrokers(liveBrokers.size()).get();

        // make sure metadata cache in each live broker server is up-to-date
        TestUtils.waitForCondition(() ->
                liveBrokers.stream().map(BrokerServer::metadataCache)
                    .allMatch(cache -> liveBrokers.stream().map(b -> b.config().brokerId()).allMatch(cache::hasAliveBroker)),
            "Failed to wait for publisher to publish the metadata update to each broker.");
    }

    /**
     * Wait until every controller has observed a current registration for all controllers in the
     * quorum. Controllers register themselves asynchronously after startup, so without this wait
     * {@link #startup()} could return before those registrations are committed.
     */
    private void waitForRegisteredControllers() throws InterruptedException {
        TestUtils.waitForCondition(
            () -> controllers.values().stream().allMatch(this::seesAllControllerRegistrations),
            60_000,
            "Failed to wait for all controllers to be registered.");
    }

    private boolean seesAllControllerRegistrations(ControllerServer observer) {
        // Use the finalized metadata.version rather than the bootstrap one, since the latter is
        // ignored when the cluster starts from already formatted directories.
        Optional<MetadataVersion> metadataVersion =
            observer.metadataCache().currentImage().features().metadataVersion();
        if (metadataVersion.isEmpty()) {
            return false;
        }
        if (!metadataVersion.get().isControllerRegistrationSupported()) {
            // Controllers never register themselves with this metadata.version.
            return true;
        }
        var registrations = observer.registrationsPublisher().controllers();
        return controllers.entrySet().stream().allMatch(entry -> {
            // Compare the incarnation id to ignore registrations left by previous incarnations.
            var registration = registrations.get(entry.getKey());
            return registration != null &&
                registration.incarnationId().equals(entry.getValue().incarnationId());
        });
    }

    public Admin admin() {
        return admin(Map.of(), false);
    }

    public Admin admin(Map<String, Object> configs) {
        return admin(configs, false);
    }

    public Admin admin(Map<String, Object> configs, boolean usingBootstrapControllers) {
        Map<String, Object> props = new HashMap<>(configs);
        setBootstrapConfig(props, usingBootstrapControllers);
        setClientSaslConfig(props, usingBootstrapControllers);
        return Admin.create(props);
    }

    private void setBootstrapConfig(Map<String, Object> props, boolean usingBootstrapControllers) {
        if (usingBootstrapControllers) {
            props.putIfAbsent(AdminClientConfig.BOOTSTRAP_CONTROLLERS_CONFIG, bootstrapControllers());
            props.remove(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG);
        } else {
            props.putIfAbsent(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers());
            props.remove(AdminClientConfig.BOOTSTRAP_CONTROLLERS_CONFIG);
        }
    }

    private void setClientSaslConfig(Map<String, Object> props, boolean usingBootstrapControllers) {
        SecurityProtocol protocol = usingBootstrapControllers ?
            nodes.controllerListenerProtocol() : nodes.brokerListenerProtocol();

        props.putIfAbsent(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, protocol.name);

        if (protocol == SecurityProtocol.SASL_PLAINTEXT) {
            props.putIfAbsent(SaslConfigs.SASL_MECHANISM, "PLAIN");
            props.putIfAbsent(
                SaslConfigs.SASL_JAAS_CONFIG,
                String.format(
                    "org.apache.kafka.common.security.plain.PlainLoginModule required username=\"%s\" password=\"%s\";",
                    JaasUtils.KAFKA_PLAIN_ADMIN,
                    JaasUtils.KAFKA_PLAIN_ADMIN_PASSWORD
                )
            );
        }
    }

    public String bootstrapServers() {
        StringBuilder bld = new StringBuilder();
        String prefix = "";
        for (Entry<Integer, BrokerServer> entry : brokers.entrySet()) {
            int brokerId = entry.getKey();
            BrokerServer broker = entry.getValue();
            ListenerName listenerName = nodes.brokerListenerName();
            // The KafkaConfig#listeners method normalizes the listener name.
            // The result from TestKitNodes#brokerListenerName method should be normalized as well,
            // so that it matches the listener name in the KafkaConfig.
            int port = broker.boundPort(ListenerName.normalised(listenerName.value()));
            if (port <= 0) {
                throw new RuntimeException("Broker " + brokerId + " does not yet " +
                    "have a bound port for " + listenerName + ".  Did you start " +
                    "the cluster yet?");
            }
            bld.append(prefix).append("localhost:").append(port);
            prefix = ",";
        }
        return bld.toString();
    }

    public String bootstrapControllers() {
        StringBuilder bld = new StringBuilder();
        String prefix = "";
        for (Entry<Integer, ControllerServer> entry : controllers.entrySet()) {
            int id = entry.getKey();
            ControllerServer controller = entry.getValue();
            ListenerName listenerName = nodes.controllerListenerName();
            // Although the KafkaConfig#listeners method normalizes the listener name,
            // the controller.listener.names configuration does not allow lowercase input,
            // so there is no lowercase controller listener name, and we don't need to normalize it.
            int port = controller.socketServer().boundPort(listenerName);
            if (port <= 0) {
                throw new RuntimeException("Controller " + id + " does not yet " +
                        "have a bound port for " + listenerName + ".  Did you start " +
                        "the cluster yet?");
            }
            bld.append(prefix).append("localhost:").append(port);
            prefix = ",";
        }
        return bld.toString();
    }

    public Map<Integer, ControllerServer> controllers() {
        return controllers;
    }

    public Controller waitForActiveController() throws InterruptedException {
        AtomicReference<Controller> active = new AtomicReference<>(null);
        TestUtils.waitForCondition(() -> {
            for (ControllerServer controllerServer : controllers.values()) {
                if (controllerServer.controller().isActive()) {
                    active.set(controllerServer.controller());
                }
            }
            return active.get() != null;
        }, 60_000, "Controller not active");
        return active.get();
    }

    public Map<Integer, BrokerServer> brokers() {
        return brokers;
    }

    public Map<Integer, KafkaRaftManager<ApiMessageAndVersion>> raftManagers() {
        Map<Integer, KafkaRaftManager<ApiMessageAndVersion>> results = new HashMap<>();
        for (BrokerServer brokerServer : brokers().values()) {
            results.put(brokerServer.config().brokerId(), brokerServer.sharedServer().raftManager());
        }
        for (ControllerServer controllerServer : controllers().values()) {
            if (!results.containsKey(controllerServer.config().nodeId())) {
                results.put(controllerServer.config().nodeId(), controllerServer.sharedServer().raftManager());
            }
        }
        return results;
    }

    public TestKitNodes nodes() {
        return nodes;
    }

    public MockFaultHandler fatalFaultHandler() {
        return faultHandlerFactory.fatalFaultHandler();
    }

    public MockFaultHandler nonFatalFaultHandler() {
        return faultHandlerFactory.nonFatalFaultHandler();
    }

    public SslManager sslManager() {
        return sslManager;
    }

    private void shutdownServers() throws ExecutionException, InterruptedException {
        List<Entry<String, Future<?>>> futureEntries = new ArrayList<>();
        try {
            // Note the shutdown order here is chosen to be consistent with
            // `KafkaRaftServer`. See comments in that class for an explanation.
            for (Entry<Integer, BrokerServer> entry : brokers.entrySet()) {
                int brokerId = entry.getKey();
                BrokerServer broker = entry.getValue();
                futureEntries.add(new SimpleImmutableEntry<>("broker" + brokerId,
                    executorService.submit((Runnable) broker::shutdown)));
            }
            waitForAllFutures(futureEntries);
            futureEntries.clear();
            for (Entry<Integer, ControllerServer> entry : controllers.entrySet()) {
                int controllerId = entry.getKey();
                ControllerServer controller = entry.getValue();
                futureEntries.add(new SimpleImmutableEntry<>("controller" + controllerId,
                    executorService.submit(controller::shutdown)));
            }
            waitForAllFutures(futureEntries);
        } catch (Exception e) {
            for (Entry<String, Future<?>> entry : futureEntries) {
                entry.getValue().cancel(true);
            }
            throw e;
        }
    }

    @Override
    public void close() throws Exception {
        try {
            shutdownServers();
            cleanup.close();
        } finally {
            ThreadUtils.shutdownExecutorServiceQuietly(executorService, 5, TimeUnit.MINUTES);
            socketFactoryManager.close();
        }
        waitForAllThreads();
        faultHandlerFactory.fatalFaultHandler().maybeRethrowFirstException();
        faultHandlerFactory.nonFatalFaultHandler().maybeRethrowFirstException();
    }

    private void waitForAllFutures(List<Entry<String, Future<?>>> futureEntries)
            throws ExecutionException, InterruptedException {
        for (Entry<String, Future<?>> entry : futureEntries) {
            log.debug("waiting for {} to shut down.", entry.getKey());
            entry.getValue().get();
            log.debug("{} successfully shut down.", entry.getKey());
        }
    }

    private void waitForAllThreads() throws InterruptedException {
        TestUtils.waitForCondition(() -> Thread.getAllStackTraces().keySet()
                    .stream().noneMatch(t -> threadFactory.getThreadIds().contains(t.getId())),
                "Failed to wait for all threads to shut down.");
    }
}
