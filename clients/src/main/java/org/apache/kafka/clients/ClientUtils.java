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
package org.apache.kafka.clients;

import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.config.AbstractConfig;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.common.config.SaslConfigs;
import org.apache.kafka.common.internals.ClusterResourceListeners;
import org.apache.kafka.common.metrics.Metrics;
import org.apache.kafka.common.metrics.Sensor;
import org.apache.kafka.common.network.ChannelBuilder;
import org.apache.kafka.common.network.ChannelBuilders;
import org.apache.kafka.common.network.Selector;
import org.apache.kafka.common.security.JaasContext;
import org.apache.kafka.common.security.auth.SecurityProtocol;
import org.apache.kafka.common.telemetry.internals.ClientTelemetrySender;
import org.apache.kafka.common.utils.Time;
import org.apache.kafka.common.utils.internals.LogContext;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.Inet6Address;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;

import static org.apache.kafka.common.utils.Utils.closeQuietly;
import static org.apache.kafka.common.utils.Utils.getHost;
import static org.apache.kafka.common.utils.Utils.getPort;

public final class ClientUtils {
    private static final Logger log = LoggerFactory.getLogger(ClientUtils.class);

    private ClientUtils() {
    }

    /**
     * Resolves a single URL to one or more InetSocketAddress based on the DNS lookup strategy.
     *
     * @param url the original URL string (for logging)
     * @param host the hostname extracted from the URL
     * @param port the port extracted from the URL
     * @param clientDnsLookup the DNS lookup strategy
     * @param hostResolver the resolver used to look up {@code host}
     * @return list of resolved addresses (may be empty if addresses are unresolved)
     * @throws UnknownHostException if DNS resolution fails for the canonical-name lookup strategy
     */
    private static List<InetSocketAddress> resolveAddress(
        String url,
        String host,
        Integer port,
        ClientDnsLookup clientDnsLookup,
        HostResolver hostResolver) throws UnknownHostException {

        List<InetSocketAddress> addresses = new ArrayList<>();

        if (clientDnsLookup == ClientDnsLookup.RESOLVE_CANONICAL_BOOTSTRAP_SERVERS_ONLY) {
            InetAddress[] inetAddresses = hostResolver.resolve(host);
            for (InetAddress inetAddress : inetAddresses) {
                String resolvedCanonicalName = inetAddress.getCanonicalHostName();
                InetSocketAddress address = new InetSocketAddress(resolvedCanonicalName, port);
                if (address.isUnresolved()) {
                    log.warn("Couldn't resolve server {} from {} as DNS resolution of the canonical hostname {} failed for {}",
                            url, CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, resolvedCanonicalName, host);
                } else {
                    addresses.add(address);
                }
            }
        } else {
            // Validate the port before attempting resolution (matching InetSocketAddress(host, port)'s
            // own behavior, which checks the port range unconditionally): otherwise a malformed port on
            // an unresolvable host would be silently skipped below instead of failing validation.
            if (port < 0 || port > 0xFFFF) {
                throw new IllegalArgumentException("port out of range:" + port);
            }
            // Preserve the pre-existing single-address-per-host contract of this lookup mode
            // (equivalent to InetSocketAddress(host, port)'s implicit resolution): take only the
            // first address the resolver returns, rather than all of them like the branch above.
            try {
                InetAddress[] resolved = hostResolver.resolve(host);
                // Re-attach the originally configured hostname to the resolved address (no extra
                // DNS lookup) instead of using the resolver's InetAddress as-is: Cluster.bootstrap()
                // reads getHostString() into Node.host(), and later reconnection logic re-resolves
                // that value through this same HostResolver, so losing the configured hostname here
                // (e.g. an unnamed/IP-literal InetAddress) would key that later lookup differently.
                addresses.add(new InetSocketAddress(withConfiguredHostname(host, resolved[0]), port));
            } catch (UnknownHostException e) {
                log.warn("Couldn't resolve server {} from {} as DNS resolution failed for {}",
                        url, CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, host);
            }
        }

        return addresses;
    }

    /**
     * Returns an InetAddress with the same IP as {@code resolved} but with {@code host} as its
     * hostname, without performing any additional DNS lookup. Preserves the IPv6 scope ID, if any.
     */
    private static InetAddress withConfiguredHostname(String host, InetAddress resolved) throws UnknownHostException {
        if (resolved instanceof Inet6Address) {
            Inet6Address v6 = (Inet6Address) resolved;
            if (v6.getScopeId() != 0) {
                return Inet6Address.getByAddress(host, v6.getAddress(), v6.getScopeId());
            }
        }
        return InetAddress.getByAddress(host, resolved.getAddress());
    }

    public static List<InetSocketAddress> parseAddresses(List<String> urls, ClientDnsLookup clientDnsLookup) {
        return parseAddresses(urls, clientDnsLookup, new DefaultHostResolver());
    }

    public static List<InetSocketAddress> parseAddresses(List<String> urls, ClientDnsLookup clientDnsLookup, HostResolver hostResolver) {
        List<InetSocketAddress> addresses = new ArrayList<>();
        if (urls == null) {
            return addresses;
        }
        for (String url : urls) {
            if (Thread.currentThread().isInterrupted()) {
                break;
            }
            try {
                addresses.addAll(resolveAddress(url, getHost(url), getPort(url), clientDnsLookup, hostResolver));
            } catch (UnknownHostException e) {
                // Silently ignore - this matches the original behavior
            }
        }
        return addresses;
    }

    public static List<InetSocketAddress> parseAndValidateAddresses(List<String> urls, String clientDnsLookupConfig) {
        return parseAndValidateAddresses(urls, ClientDnsLookup.forConfig(clientDnsLookupConfig));
    }

    /**
     * If {@code bootstrap.resolve.timeout.ms=0} (the default), resolves DNS for the given bootstrap
     * servers synchronously and primes {@code metadata} with the resulting cluster. A DNS failure
     * surfaces as {@link ConfigException} and no client instance is created.
     * <p>
     * A positive value opts in to asynchronous bootstrap resolution, in which case this method is
     * a no-op — {@link NetworkClient} will resolve DNS on the first poll and defer failures to
     * subsequent API calls as {@link org.apache.kafka.common.errors.BootstrapResolutionException}.
     */
    public static void maybeBootstrapMetadataSynchronously(AbstractConfig config,
                                                           List<String> bootstrapServers,
                                                           Metadata metadata) {
        if (config.getLong(CommonClientConfigs.BOOTSTRAP_RESOLVE_TIMEOUT_MS_CONFIG) == 0L) {
            metadata.bootstrap(parseAndValidateAddresses(bootstrapServers,
                config.getString(CommonClientConfigs.CLIENT_DNS_LOOKUP_CONFIG)));
        }
    }

    /**
     * Returns {@link BootstrapConfiguration#DISABLED} when {@code bootstrap.resolve.timeout.ms=0}
     * (the caller is expected to have primed metadata synchronously via
     * {@link #maybeBootstrapMetadataSynchronously}), otherwise an enabled configuration that
     * lets {@link NetworkClient} resolve DNS asynchronously up to the configured budget.
     */
    public static BootstrapConfiguration bootstrapConfiguration(AbstractConfig config, List<String> bootstrapServers) {
        long bootstrapResolveTimeoutMs = config.getLong(CommonClientConfigs.BOOTSTRAP_RESOLVE_TIMEOUT_MS_CONFIG);
        if (bootstrapResolveTimeoutMs == 0L) {
            return BootstrapConfiguration.DISABLED;
        }
        log.info(
            "Asynchronous bootstrap DNS resolution is enabled via {}={}. This evolving feature may undergo compatibility-breaking changes in a minor release.", 
            CommonClientConfigs.BOOTSTRAP_RESOLVE_TIMEOUT_MS_CONFIG, 
            bootstrapResolveTimeoutMs
        );
        return BootstrapConfiguration.enabled(
            bootstrapServers,
            ClientDnsLookup.forConfig(config.getString(CommonClientConfigs.CLIENT_DNS_LOOKUP_CONFIG)),
            bootstrapResolveTimeoutMs,
            config.getLong(CommonClientConfigs.RETRY_BACKOFF_MS_CONFIG));
    }

    public static List<InetSocketAddress> parseAndValidateAddresses(List<String> urls, ClientDnsLookup clientDnsLookup) {
        return parseAndValidateAddresses(urls, clientDnsLookup, new DefaultHostResolver());
    }

    public static List<InetSocketAddress> parseAndValidateAddresses(List<String> urls, ClientDnsLookup clientDnsLookup, HostResolver hostResolver) {
        List<InetSocketAddress> addresses = new ArrayList<>();
        for (String url : urls) {
            if (url != null && !url.isEmpty()) {
                try {
                    String host = getHost(url);
                    Integer port = getPort(url);
                    if (host == null || port == null)
                        throw new ConfigException("Invalid url in " + CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG + ": " + url);

                    addresses.addAll(resolveAddress(url, host, port, clientDnsLookup, hostResolver));

                } catch (IllegalArgumentException e) {
                    throw new ConfigException("Invalid port in " + CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG + ": " + url);
                } catch (UnknownHostException e) {
                    throw new ConfigException("Unknown host in " + CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG + ": " + url);
                }
            }
        }
        if (addresses.isEmpty())
            throw new ConfigException("No resolvable bootstrap urls given in " + CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG);
        return addresses;
    }

    /**
     * Create a new channel builder from the provided configuration.
     *
     * @param config client configs
     * @param time the time implementation
     * @param logContext the logging context
     *
     * @return configured ChannelBuilder based on the configs.
     */
    public static ChannelBuilder createChannelBuilder(AbstractConfig config, Time time, LogContext logContext) {
        SecurityProtocol securityProtocol = SecurityProtocol.forName(config.getString(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG));
        String clientSaslMechanism = config.getString(SaslConfigs.SASL_MECHANISM);
        return ChannelBuilders.clientChannelBuilder(securityProtocol, JaasContext.Type.CLIENT, config, null,
                clientSaslMechanism, time, logContext);
    }

    static List<InetAddress> resolve(String host, HostResolver hostResolver) throws UnknownHostException {
        InetAddress[] addresses = hostResolver.resolve(host);
        List<InetAddress> result = filterPreferredAddresses(addresses);
        if (log.isDebugEnabled())
            log.debug("Resolved host {} as {}", host, result.stream().map(InetAddress::getHostAddress).collect(Collectors.joining(",")));
        return result;
    }

    /**
     * Return a list containing the first address in `allAddresses` and subsequent addresses
     * that are a subtype of the first address.
     *
     * The outcome is that all returned addresses are either IPv4 or IPv6 (InetAddress has two
     * subclasses: Inet4Address and Inet6Address).
     */
    static List<InetAddress> filterPreferredAddresses(InetAddress[] allAddresses) {
        List<InetAddress> preferredAddresses = new ArrayList<>();
        Class<? extends InetAddress> clazz = null;
        for (InetAddress address : allAddresses) {
            if (clazz == null) {
                clazz = address.getClass();
            }
            if (clazz.isInstance(address)) {
                preferredAddresses.add(address);
            }
        }
        return preferredAddresses;
    }

    public static NetworkClient createNetworkClient(AbstractConfig config,
                                                    List<String> bootstrapServers,
                                                    Uuid clientInstanceId,
                                                    Metrics metrics,
                                                    String metricsGroupPrefix,
                                                    LogContext logContext,
                                                    ApiVersions apiVersions,
                                                    Time time,
                                                    int maxInFlightRequestsPerConnection,
                                                    Metadata metadata,
                                                    Sensor throttleTimeSensor,
                                                    ClientTelemetrySender clientTelemetrySender) {
        return createNetworkClient(config,
                bootstrapServers,
                config.getString(CommonClientConfigs.CLIENT_ID_CONFIG),
                clientInstanceId,
                metrics,
                metricsGroupPrefix,
                logContext,
                apiVersions,
                time,
                maxInFlightRequestsPerConnection,
                config.getInt(CommonClientConfigs.REQUEST_TIMEOUT_MS_CONFIG),
                metadata,
                null,
                new DefaultHostResolver(),
                throttleTimeSensor,
                clientTelemetrySender);
    }

    public static NetworkClient createNetworkClient(AbstractConfig config,
                                                    List<String> bootstrapServers,
                                                    String clientId,
                                                    Uuid clientInstanceId,
                                                    Metrics metrics,
                                                    String metricsGroupPrefix,
                                                    LogContext logContext,
                                                    ApiVersions apiVersions,
                                                    Time time,
                                                    int maxInFlightRequestsPerConnection,
                                                    int requestTimeoutMs,
                                                    Metadata metadata,
                                                    MetadataUpdater metadataUpdater,
                                                    HostResolver hostResolver,
                                                    Sensor throttleTimeSensor,
                                                    ClientTelemetrySender clientTelemetrySender) {
        ChannelBuilder channelBuilder = null;
        Selector selector = null;

        try {
            channelBuilder = ClientUtils.createChannelBuilder(config, time, logContext);
            selector = new Selector(config.getLong(CommonClientConfigs.CONNECTIONS_MAX_IDLE_MS_CONFIG),
                    metrics,
                    time,
                    metricsGroupPrefix,
                    channelBuilder,
                    logContext);
            BootstrapConfiguration bootstrapConfiguration = bootstrapConfiguration(config, bootstrapServers);

            return new NetworkClient(metadataUpdater,
                    metadata,
                    selector,
                    clientId,
                    clientInstanceId,
                    config.getString(CommonClientConfigs.CLIENT_FRAMEWORK_NAME_CONFIG),
                    config.getString(CommonClientConfigs.CLIENT_FRAMEWORK_VERSION_CONFIG),
                    config.getString(CommonClientConfigs.CLIENT_FRAMEWORK_ID_CONFIG),
                    maxInFlightRequestsPerConnection,
                    config.getLong(CommonClientConfigs.RECONNECT_BACKOFF_MS_CONFIG),
                    config.getLong(CommonClientConfigs.RECONNECT_BACKOFF_MAX_MS_CONFIG),
                    config.getInt(CommonClientConfigs.SEND_BUFFER_CONFIG),
                    config.getInt(CommonClientConfigs.RECEIVE_BUFFER_CONFIG),
                    requestTimeoutMs,
                    config.getLong(CommonClientConfigs.SOCKET_CONNECTION_SETUP_TIMEOUT_MS_CONFIG),
                    config.getLong(CommonClientConfigs.SOCKET_CONNECTION_SETUP_TIMEOUT_MAX_MS_CONFIG),
                    time,
                    true,
                    apiVersions,
                    throttleTimeSensor,
                    logContext,
                    hostResolver,
                    clientTelemetrySender,
                    config.getLong(CommonClientConfigs.METADATA_RECOVERY_REBOOTSTRAP_TRIGGER_MS_CONFIG),
                    MetadataRecoveryStrategy.forName(config.getString(CommonClientConfigs.METADATA_RECOVERY_STRATEGY_CONFIG)),
                    bootstrapConfiguration,
                    config.getBoolean(CommonClientConfigs.METADATA_CLUSTER_CHECK_ENABLE_CONFIG)
            );
        } catch (Throwable t) {
            closeQuietly(selector, "Selector");
            closeQuietly(channelBuilder, "ChannelBuilder");
            throw new KafkaException("Failed to create new NetworkClient", t);
        }
    }

    public static <T> List<?> configuredInterceptors(AbstractConfig config,
                                                    String interceptorClassesConfigName,
                                                    Class<T> clazz) {
        String clientId = config.getString(CommonClientConfigs.CLIENT_ID_CONFIG);
        return config.getConfiguredInstances(
                interceptorClassesConfigName,
                clazz,
                Collections.singletonMap(CommonClientConfigs.CLIENT_ID_CONFIG, clientId));
    }

    public static ClusterResourceListeners configureClusterResourceListeners(List<?>... candidateLists) {
        ClusterResourceListeners clusterResourceListeners = new ClusterResourceListeners();

        for (List<?> candidateList: candidateLists)
            clusterResourceListeners.maybeAddAll(candidateList);

        return clusterResourceListeners;
    }
}
