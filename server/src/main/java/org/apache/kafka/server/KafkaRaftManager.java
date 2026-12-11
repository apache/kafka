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
package org.apache.kafka.server;

import org.apache.kafka.clients.ApiVersions;
import org.apache.kafka.clients.BootstrapConfiguration;
import org.apache.kafka.clients.ManualMetadataUpdater;
import org.apache.kafka.clients.MetadataRecoveryStrategy;
import org.apache.kafka.clients.NetworkClient;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.Reconfigurable;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.metrics.Metrics;
import org.apache.kafka.common.network.ChannelBuilder;
import org.apache.kafka.common.network.ChannelBuilders;
import org.apache.kafka.common.network.ListenerName;
import org.apache.kafka.common.network.NetworkReceive;
import org.apache.kafka.common.network.Selectable;
import org.apache.kafka.common.network.Selector;
import org.apache.kafka.common.protocol.ApiMessage;
import org.apache.kafka.common.requests.RequestContext;
import org.apache.kafka.common.requests.RequestHeader;
import org.apache.kafka.common.security.JaasContext;
import org.apache.kafka.common.security.auth.SecurityProtocol;
import org.apache.kafka.common.utils.Time;
import org.apache.kafka.common.utils.Utils;
import org.apache.kafka.common.utils.internals.LogContext;
import org.apache.kafka.raft.Endpoints;
import org.apache.kafka.raft.ExternalKRaftMetrics;
import org.apache.kafka.raft.FileQuorumStateStore;
import org.apache.kafka.raft.KafkaNetworkChannel;
import org.apache.kafka.raft.KafkaRaftClient;
import org.apache.kafka.raft.KafkaRaftClientDriver;
import org.apache.kafka.raft.MetadataLogConfig;
import org.apache.kafka.raft.QuorumConfig;
import org.apache.kafka.raft.RaftLog;
import org.apache.kafka.raft.RaftManager;
import org.apache.kafka.raft.TimingWheelExpirationService;
import org.apache.kafka.raft.internals.KafkaRaftLog;
import org.apache.kafka.server.common.Feature;
import org.apache.kafka.server.common.serialization.RecordSerde;
import org.apache.kafka.server.config.AbstractKafkaConfig;
import org.apache.kafka.server.fault.FaultHandler;
import org.apache.kafka.server.util.FileLock;
import org.apache.kafka.server.util.KafkaScheduler;
import org.apache.kafka.server.util.timer.SystemTimer;
import org.apache.kafka.storage.internals.log.LogManager;
import org.apache.kafka.storage.internals.log.UnifiedLog;

import org.slf4j.Logger;

import java.io.File;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Collection;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;

/**
 * Manages the lifecycle of a Raft client, its network channel, and the
 * metadata log directory used by a broker or controller node.
 */
public class KafkaRaftManager<T> implements RaftManager<T> {

    private final RecordSerde<T> serde;
    private final Metrics metrics;
    private final ExternalKRaftMetrics externalKRaftMetrics;
    private final CompletableFuture<Map<Integer, InetSocketAddress>> controllerQuorumVotersFuture;
    private final Logger log;
    private final KafkaScheduler scheduler;
    private final File dataDir;
    private final FileLock dataDirLock;
    private final RaftLog raftLog;
    private final KafkaNetworkChannel netChannel;
    private final SystemTimer expirationTimer;
    private final TimingWheelExpirationService expirationService;
    private final KafkaRaftClient<T> client;
    private final KafkaRaftClientDriver<T> clientDriver;

    public KafkaRaftManager(
        String clusterId,
        AbstractKafkaConfig config,
        Uuid metadataLogDirUuid,
        RecordSerde<T> serde,
        TopicPartition topicPartition,
        Uuid topicId,
        Time time,
        Metrics metrics,
        ExternalKRaftMetrics externalKRaftMetrics,
        String threadNamePrefix,
        CompletableFuture<Map<Integer, InetSocketAddress>> controllerQuorumVotersFuture,
        Collection<InetSocketAddress> bootstrapServers,
        Endpoints localListeners,
        FaultHandler fatalFaultHandler
    ) throws IOException {
        this.serde = serde;
        this.metrics = metrics;
        this.externalKRaftMetrics = externalKRaftMetrics;
        this.controllerQuorumVotersFuture = controllerQuorumVotersFuture;

        QuorumConfig raftConfig = new QuorumConfig(config);
        LogContext logContext = new LogContext("[RaftManager id=" + config.nodeId() + "] ");
        log = logContext.logger(KafkaRaftManager.class);

        KafkaScheduler scheduler = new KafkaScheduler(1, true, threadNamePrefix + "-scheduler");
        FileLock dataDirLock = null;
        RaftLog raftLog = null;
        KafkaNetworkChannel netChannel = null;
        SystemTimer expirationTimer = null;
        TimingWheelExpirationService expirationService = null;
        try {
            scheduler.startup();
            dataDir = createDataDir(config, topicPartition);
            dataDirLock = createFileLock(config);
            raftLog = buildMetadataLog(config, topicPartition, topicId, dataDir, time, scheduler);
            netChannel = buildNetworkChannel(config, raftConfig, time, metrics, logContext, threadNamePrefix);
            expirationTimer = new SystemTimer("raft-expiration-executor");
            expirationService = new TimingWheelExpirationService(expirationTimer);
            client = new KafkaRaftClient<>(
                OptionalInt.of(config.nodeId()),
                metadataLogDirUuid,
                serde,
                netChannel,
                raftLog,
                time,
                expirationService,
                logContext,
                // Controllers should always flush the log on replication because they may become voters
                config.processRoles().contains(ProcessRole.ControllerRole),
                clusterId,
                bootstrapServers,
                localListeners,
                Feature.KRAFT_VERSION.supportedVersionRange(config.unstableFeatureVersionsEnabled()),
                raftConfig
            );
            clientDriver = new KafkaRaftClientDriver<>(client, threadNamePrefix, fatalFaultHandler, logContext);
        } catch (Throwable t) {
            closeResources(log, expirationService, expirationTimer, null, scheduler, netChannel, raftLog, dataDirLock);
            throw t;
        }
        this.scheduler = scheduler;
        this.dataDirLock = dataDirLock;
        this.raftLog = raftLog;
        this.netChannel = netChannel;
        this.expirationTimer = expirationTimer;
        this.expirationService = expirationService;
    }

    @Override
    public RaftLog raftLog() {
        return raftLog;
    }

    @Override
    public KafkaRaftClient<T> client() {
        return client;
    }

    @Override
    public RecordSerde<T> recordSerde() {
        return serde;
    }

    public void startup() throws ExecutionException, InterruptedException {
        client.initialize(
            controllerQuorumVotersFuture.get(),
            new FileQuorumStateStore(new File(dataDir, FileQuorumStateStore.DEFAULT_FILE_NAME)),
            metrics,
            externalKRaftMetrics
        );
        netChannel.start();
        clientDriver.start();
    }

    public void shutdown() {
        closeResources(log, expirationService, expirationTimer, clientDriver, scheduler, netChannel, raftLog, dataDirLock);
    }

    @Override
    public CompletionStage<ApiMessage> handleRequest(
        RequestContext context,
        RequestHeader header,
        ApiMessage request,
        long createdTimeMs
    ) {
        return clientDriver.handleRequest(context, header, request, createdTimeMs);
    }

    private static void closeResources(
        Logger log,
        TimingWheelExpirationService expirationService,
        SystemTimer expirationTimer,
        KafkaRaftClientDriver<?> clientDriver,
        KafkaScheduler scheduler,
        KafkaNetworkChannel netChannel,
        RaftLog raftLog,
        FileLock dataDirLock
    ) {
        if (expirationService != null) {
            Utils.swallow(log, expirationService::shutdown);
        }
        Utils.closeQuietly(expirationTimer, "expiration timer");
        if (clientDriver != null) {
            Utils.swallow(log, clientDriver::shutdown);
        }
        if (scheduler != null) {
            Utils.swallow(log, scheduler::shutdown);
        }
        Utils.closeQuietly(netChannel, "net channel");
        Utils.closeQuietly(raftLog, "raft log");
        if (dataDirLock != null) {
            Utils.swallow(log, dataDirLock::destroy);
        }
    }

    private static File createLogDirectory(File logDir, String logDirName) throws IOException {
        String logDirPath = logDir.getAbsolutePath();
        File dir = new File(logDirPath, logDirName);
        Files.createDirectories(dir.toPath());
        return dir;
    }

    private static FileLock lockDataDir(File dataDir) throws IOException {
        FileLock lock = new FileLock(new File(dataDir, LogManager.LOCK_FILE_NAME));
        try {
            if (!lock.tryLock()) {
                throw new KafkaException(
                    "Failed to acquire lock on file .lock in " + lock.file().getParent() +
                    ". A Kafka instance in another process or thread is using this directory."
                );
            }
            return lock;
        } catch (Throwable t) {
            // Only close the channel. The lock file must not be deleted as it may be held by another owner.
            Utils.closeQuietly(lock::unlockAndClose, "metadata log dir lock");
            throw t;
        }
    }

    /**
     * Returns true if the configured metadata log dir is not one of the data log dirs.
     */
    private static boolean hasDifferentLogDir(AbstractKafkaConfig config) {
        Path metadataPath = Paths.get(config.metadataLogDir()).toAbsolutePath();
        return config.logDirs().stream()
            .map(d -> Paths.get(d).toAbsolutePath())
            .noneMatch(metadataPath::equals);
    }

    private static File createDataDir(AbstractKafkaConfig config, TopicPartition topicPartition) throws IOException {
        String logDirName = UnifiedLog.logDirName(topicPartition);
        return createLogDirectory(new File(config.metadataLogDir()), logDirName);
    }

    /**
     * Locks the metadata log dir if needed. Returns null if the lock is not required.
     */
    private static FileLock createFileLock(AbstractKafkaConfig config) throws IOException {
        // Acquire the log dir lock if the metadata log dir is different from the log dirs
        boolean differentMetadataLogDir = hasDifferentLogDir(config);
        // Or this node is only a controller
        boolean isOnlyController = config.processRoles().equals(Set.of(ProcessRole.ControllerRole));

        if (differentMetadataLogDir || isOnlyController) {
            return lockDataDir(new File(config.metadataLogDir()));
        }
        return null;
    }

    private static KafkaRaftLog buildMetadataLog(
        AbstractKafkaConfig config,
        TopicPartition topicPartition,
        Uuid topicId,
        File dataDir,
        Time time,
        KafkaScheduler scheduler
    ) throws IOException {
        return KafkaRaftLog.createLog(
            topicPartition,
            topicId,
            dataDir,
            time,
            scheduler,
            new MetadataLogConfig(config),
            config.nodeId()
        );
    }

    private static KafkaNetworkChannel buildNetworkChannel(
        AbstractKafkaConfig config,
        QuorumConfig raftConfig,
        Time time,
        Metrics metrics,
        LogContext logContext,
        String threadNamePrefix
    ) {
        ListenerName listenerName = new ListenerName(config.controllerListenerNames().get(0));
        NetworkClient netClient = buildNetworkClient(config, raftConfig, listenerName, time, metrics, logContext);
        return new KafkaNetworkChannel(time, listenerName, netClient, raftConfig.requestTimeoutMs(), threadNamePrefix);
    }

    private static NetworkClient buildNetworkClient(
        AbstractKafkaConfig config,
        QuorumConfig raftConfig,
        ListenerName controllerListenerName,
        Time time,
        Metrics metrics,
        LogContext logContext
    ) {
        SecurityProtocol controllerSecurityProtocol =
            Optional.ofNullable(config.effectiveListenerSecurityProtocolMap().get(controllerListenerName))
                .orElseGet(() -> SecurityProtocol.forName(controllerListenerName.value()));

        ChannelBuilder channelBuilder = null;
        Selector selector = null;
        try {
            channelBuilder = ChannelBuilders.clientChannelBuilder(
                controllerSecurityProtocol,
                JaasContext.Type.SERVER,
                config,
                controllerListenerName,
                config.saslMechanismControllerProtocol(),
                time,
                logContext);

            if (channelBuilder instanceof Reconfigurable reconfigurable) {
                config.addReconfigurable(reconfigurable);
            }

            String metricGroupPrefix = "raft-channel";
            boolean collectPerConnectionMetrics = false;

            selector = new Selector(
                NetworkReceive.UNLIMITED,
                config.connectionsMaxIdleMs(),
                metrics,
                time,
                metricGroupPrefix,
                Map.of(),
                collectPerConnectionMetrics,
                channelBuilder,
                logContext);

            String clientId = "raft-client-" + config.nodeId();
            int maxInflightRequestsPerConnection = 1;
            int reconnectBackoffMs = 50;
            int reconnectBackoffMaxMs = 500;
            boolean discoverBrokerVersions = true;

            return new NetworkClient(
                selector,
                new ManualMetadataUpdater(),
                clientId,
                maxInflightRequestsPerConnection,
                reconnectBackoffMs,
                reconnectBackoffMaxMs,
                Selectable.USE_DEFAULT_BUFFER_SIZE,
                config.socketReceiveBufferBytes(),
                raftConfig.requestTimeoutMs(),
                config.connectionSetupTimeoutMs(),
                config.connectionSetupTimeoutMaxMs(),
                time,
                discoverBrokerVersions,
                new ApiVersions(),
                logContext,
                MetadataRecoveryStrategy.NONE,
                BootstrapConfiguration.DISABLED,
                false
            );
        } catch (Throwable t) {
            Utils.closeQuietly(selector, "selector");
            Utils.closeQuietly(channelBuilder, "channel builder");
            throw t;
        }
    }
}
