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

import org.apache.kafka.common.Cluster;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.errors.AuthenticationException;
import org.apache.kafka.common.errors.BootstrapResolutionException;
import org.apache.kafka.common.errors.RebootstrapRequiredException;
import org.apache.kafka.common.internals.ClusterResourceListeners;
import org.apache.kafka.common.internals.UnsupportedProtocolFieldException;
import org.apache.kafka.common.message.ApiMessageType;
import org.apache.kafka.common.message.ApiVersionsResponseData;
import org.apache.kafka.common.message.ApiVersionsResponseData.ApiVersion;
import org.apache.kafka.common.message.ApiVersionsResponseData.ApiVersionCollection;
import org.apache.kafka.common.message.GetTelemetrySubscriptionsRequestData;
import org.apache.kafka.common.message.GetTelemetrySubscriptionsResponseData;
import org.apache.kafka.common.message.OffsetDeleteRequestData;
import org.apache.kafka.common.message.ProduceRequestData;
import org.apache.kafka.common.message.ProduceResponseData;
import org.apache.kafka.common.message.PushTelemetryRequestData;
import org.apache.kafka.common.message.PushTelemetryResponseData;
import org.apache.kafka.common.network.NetworkReceive;
import org.apache.kafka.common.network.Selectable;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.ByteBufferAccessor;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.requests.AbstractResponse;
import org.apache.kafka.common.requests.ApiVersionsRequest;
import org.apache.kafka.common.requests.ApiVersionsResponse;
import org.apache.kafka.common.requests.GetTelemetrySubscriptionsRequest;
import org.apache.kafka.common.requests.GetTelemetrySubscriptionsResponse;
import org.apache.kafka.common.requests.MetadataRequest;
import org.apache.kafka.common.requests.MetadataResponse;
import org.apache.kafka.common.requests.OffsetDeleteRequest;
import org.apache.kafka.common.requests.ProduceRequest;
import org.apache.kafka.common.requests.ProduceResponse;
import org.apache.kafka.common.requests.PushTelemetryRequest;
import org.apache.kafka.common.requests.PushTelemetryResponse;
import org.apache.kafka.common.requests.RequestHeader;
import org.apache.kafka.common.requests.RequestTestUtils;
import org.apache.kafka.common.security.authenticator.SaslClientAuthenticator;
import org.apache.kafka.common.telemetry.internals.ClientTelemetrySender;
import org.apache.kafka.common.utils.MockTime;
import org.apache.kafka.common.utils.internals.LogContext;
import org.apache.kafka.test.DelayedReceive;
import org.apache.kafka.test.MockSelector;
import org.apache.kafka.test.TestUtils;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.InOrder;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.UnknownHostException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.apache.kafka.common.protocol.ApiKeys.PRODUCE;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class NetworkClientTest {
    protected final MockTime time = new MockTime();
    private static final List<String> BOOTSTRAP_ADDRESSES = new ArrayList<>(List.of(
            "127.0.0.1:8000",
            "127.0.0.2:8000"));
    private static List<InetAddress> initialAddresses;
    private static List<InetAddress> newAddresses;

    protected final int defaultRequestTimeoutMs = 1000;
    protected final MockSelector selector = new MockSelector(time);
    protected final Node node = TestUtils.singletonCluster().nodes().iterator().next();
    protected final long reconnectBackoffMsTest = 10 * 1000;
    protected final long reconnectBackoffMaxMsTest = 10 * 10000;
    protected final long connectionSetupTimeoutMsTest = 5 * 1000;
    protected final long connectionSetupTimeoutMaxMsTest = 127 * 1000;
    private final TestMetadataUpdater metadataUpdater = new TestMetadataUpdater(Collections.singletonList(node));
    // Declared before the NetworkClient fields because NetworkClient's constructor now eagerly
    // triggers bootstrap resolution and dereferences bootstrapConfiguration during construction.
    private BootstrapConfiguration bootstrapConfiguration =
        BootstrapConfiguration.enabled(
            BOOTSTRAP_ADDRESSES,
            ClientDnsLookup.USE_ALL_DNS_IPS,
            10 * 1000,
            CommonClientConfigs.DEFAULT_RETRY_BACKOFF_MS);
    private final NetworkClient client = createNetworkClient(reconnectBackoffMaxMsTest);
    private final NetworkClient clientWithNoExponentialBackoff = createNetworkClient(reconnectBackoffMsTest);
    private final NetworkClient clientWithStaticNodes = createNetworkClientWithStaticNodes();
    private final NetworkClient clientWithNoVersionDiscovery = createNetworkClientWithNoVersionDiscovery();

    static {
        try {
            initialAddresses = new ArrayList<>(Arrays.asList(
                    InetAddress.getByName("10.200.20.100"),
                    InetAddress.getByName("10.200.20.101"),
                    InetAddress.getByName("10.200.20.102")
            ));
            newAddresses = new ArrayList<>(Arrays.asList(
                    InetAddress.getByName("10.200.20.103"),
                    InetAddress.getByName("10.200.20.104"),
                    InetAddress.getByName("10.200.20.105")
            ));
        } catch (UnknownHostException e) {
            fail("Attempted to create an invalid InetAddress, this should not happen");
        }
    }

    private NetworkClient createNetworkClient(long reconnectBackoffMaxMs) {
        bootstrapMetadataUpdater(metadataUpdater);
        return new NetworkClient(selector, metadataUpdater, "mock", Integer.MAX_VALUE,
                reconnectBackoffMsTest, reconnectBackoffMaxMs, 64 * 1024, 64 * 1024,
                defaultRequestTimeoutMs, connectionSetupTimeoutMsTest, connectionSetupTimeoutMaxMsTest, time, true, new ApiVersions(), new LogContext(),
                MetadataRecoveryStrategy.NONE, bootstrapConfiguration, false);
    }

    private NetworkClient createNetworkClientWithMaxInFlightRequestsPerConnection(
            int maxInFlightRequestsPerConnection, long reconnectBackoffMaxMs) {
        return new NetworkClient(selector, metadataUpdater, "mock", maxInFlightRequestsPerConnection,
                reconnectBackoffMsTest, reconnectBackoffMaxMs, 64 * 1024, 64 * 1024,
                defaultRequestTimeoutMs, connectionSetupTimeoutMsTest, connectionSetupTimeoutMaxMsTest, time, true, new ApiVersions(), new LogContext(),
                MetadataRecoveryStrategy.NONE,  bootstrapConfiguration, false);
    }

    private NetworkClient createNetworkClientWithMultipleNodes(long reconnectBackoffMaxMs, long connectionSetupTimeoutMsTest, int nodeNumber) {
        List<Node> nodes = TestUtils.clusterWith(nodeNumber).nodes();
        TestMetadataUpdater metadataUpdater = new TestMetadataUpdater(nodes);
        return new NetworkClient(selector, metadataUpdater, "mock", Integer.MAX_VALUE,
                reconnectBackoffMsTest, reconnectBackoffMaxMs, 64 * 1024, 64 * 1024,
                defaultRequestTimeoutMs, connectionSetupTimeoutMsTest, connectionSetupTimeoutMaxMsTest, time, true, new ApiVersions(), new LogContext(),
                MetadataRecoveryStrategy.NONE, bootstrapConfiguration, false);
    }

    private NetworkClient createNetworkClientWithStaticNodes() {
        return new NetworkClient(selector, metadataUpdater,
                "mock-static", Integer.MAX_VALUE, 0, 0, 64 * 1024, 64 * 1024, defaultRequestTimeoutMs,
                connectionSetupTimeoutMsTest, connectionSetupTimeoutMaxMsTest, time, true, new ApiVersions(), new LogContext(),
                MetadataRecoveryStrategy.NONE, bootstrapConfiguration, false);
    }

    private NetworkClient createNetworkClientWithNoVersionDiscovery(Metadata metadata, boolean disableBootstrap) {
        if (disableBootstrap) {
            bootstrapConfiguration = BootstrapConfiguration.DISABLED;
        }
        return new NetworkClient(selector, metadata, "mock", Integer.MAX_VALUE,
                reconnectBackoffMsTest, 0, 64 * 1024, 64 * 1024,
                defaultRequestTimeoutMs, connectionSetupTimeoutMsTest, connectionSetupTimeoutMaxMsTest, time, false, new ApiVersions(), new LogContext(),
                MetadataRecoveryStrategy.NONE, bootstrapConfiguration, false);
    }

    private NetworkClient createNetworkClientWithNoVersionDiscovery() {
        bootstrapMetadataUpdater(metadataUpdater);
        return new NetworkClient(selector, metadataUpdater, "mock", Integer.MAX_VALUE,
                reconnectBackoffMsTest, reconnectBackoffMaxMsTest,
                64 * 1024, 64 * 1024, defaultRequestTimeoutMs,
                connectionSetupTimeoutMsTest, connectionSetupTimeoutMaxMsTest, time, false, new ApiVersions(), new LogContext(),
                MetadataRecoveryStrategy.NONE,  bootstrapConfiguration, false);
    }

    @BeforeEach
    public void setup() {
        selector.reset();
        bootstrapConfiguration = BootstrapConfiguration.enabled(
            BOOTSTRAP_ADDRESSES,
            ClientDnsLookup.USE_ALL_DNS_IPS,
            CommonClientConfigs.DEFAULT_BOOTSTRAP_RESOLVE_TIMEOUT_MS,
            CommonClientConfigs.DEFAULT_RETRY_BACKOFF_MS);
    }

    @Test
    public void testClientInstanceIdIsSentInTheV3RequestHeader() {
        Uuid clientInstanceId = Uuid.randomUuid();
        NetworkClient client = new NetworkClient(metadataUpdater, null, selector, "mock", clientInstanceId, Integer.MAX_VALUE,
                reconnectBackoffMsTest, reconnectBackoffMaxMsTest, 64 * 1024, 64 * 1024,
                defaultRequestTimeoutMs, connectionSetupTimeoutMsTest, connectionSetupTimeoutMaxMsTest,
                time, true, new ApiVersions(), null, new LogContext(), new DefaultHostResolver(), null,
                Long.MAX_VALUE, MetadataRecoveryStrategy.NONE, BootstrapConfiguration.DISABLED, false);
        // OffsetDelete v1 uses the v3 request header, while v0 does not.
        ClientRequest request = client.newClientRequest(node.idString(),
                new OffsetDeleteRequest.Builder(new OffsetDeleteRequestData()), time.milliseconds(), true);
        assertEquals(clientInstanceId, request.makeHeader((short) 1).clientInstanceId());
        assertEquals(Uuid.ZERO_UUID, request.makeHeader((short) 0).clientInstanceId());
    }

    @Test
    public void testClientInstanceIdIsRequired() {
        // Pass a null client instance ID, which the constructor should reject
        assertThrows(NullPointerException.class, () -> new NetworkClient(metadataUpdater, null, selector, "mock", null,
                Integer.MAX_VALUE, reconnectBackoffMsTest, reconnectBackoffMaxMsTest, 64 * 1024, 64 * 1024,
                defaultRequestTimeoutMs, connectionSetupTimeoutMsTest, connectionSetupTimeoutMaxMsTest,
                time, true, new ApiVersions(), null, new LogContext(), new DefaultHostResolver(), null,
                Long.MAX_VALUE, MetadataRecoveryStrategy.NONE, BootstrapConfiguration.DISABLED, false));
    }

    @Test
    public void testShortConstructorsGenerateClientInstanceId() {
        Metadata metadata = new Metadata(50, 50, 5000, new LogContext(), new ClusterResourceListeners());
        assertGeneratedClientInstanceId(new NetworkClient(selector, metadata, "mock", Integer.MAX_VALUE,
                reconnectBackoffMsTest, 0, 64 * 1024, 64 * 1024,
                defaultRequestTimeoutMs, connectionSetupTimeoutMsTest, connectionSetupTimeoutMaxMsTest, time, false, new ApiVersions(), new LogContext(),
                MetadataRecoveryStrategy.NONE, BootstrapConfiguration.DISABLED, false));
        assertGeneratedClientInstanceId(new NetworkClient(selector, metadata, "mock", Integer.MAX_VALUE,
                reconnectBackoffMsTest, 0, 64 * 1024, 64 * 1024,
                defaultRequestTimeoutMs, connectionSetupTimeoutMsTest, connectionSetupTimeoutMaxMsTest, time, false, new ApiVersions(), new LogContext(),
                Long.MAX_VALUE, MetadataRecoveryStrategy.NONE, BootstrapConfiguration.DISABLED, false));
        assertGeneratedClientInstanceId(new NetworkClient(selector, metadata, "mock", Integer.MAX_VALUE,
                reconnectBackoffMsTest, 0, 64 * 1024, 64 * 1024,
                defaultRequestTimeoutMs, connectionSetupTimeoutMsTest, connectionSetupTimeoutMaxMsTest, time, false, new ApiVersions(), null, new LogContext(),
                MetadataRecoveryStrategy.NONE, false));
        assertGeneratedClientInstanceId(new NetworkClient(selector, metadataUpdater, "mock", Integer.MAX_VALUE,
                reconnectBackoffMsTest, 0, 64 * 1024, 64 * 1024,
                defaultRequestTimeoutMs, connectionSetupTimeoutMsTest, connectionSetupTimeoutMaxMsTest, time, false, new ApiVersions(), new LogContext(),
                MetadataRecoveryStrategy.NONE, BootstrapConfiguration.DISABLED, false));
    }

    @Test
    public void testClientInstanceIdIsPassedOnConnect() {
        Uuid clientInstanceId = Uuid.randomUuid();
        NetworkClient client = new NetworkClient(metadataUpdater, null, selector, "mock", clientInstanceId, Integer.MAX_VALUE,
                reconnectBackoffMsTest, reconnectBackoffMaxMsTest, 64 * 1024, 64 * 1024,
                defaultRequestTimeoutMs, connectionSetupTimeoutMsTest, connectionSetupTimeoutMaxMsTest,
                time, true, new ApiVersions(), null, new LogContext(), new DefaultHostResolver(), null,
                Long.MAX_VALUE, MetadataRecoveryStrategy.NONE, BootstrapConfiguration.DISABLED, false);
        client.ready(node, time.milliseconds());
        assertEquals(clientInstanceId, selector.clientInstanceId(node.idString()));
    }

    private static void assertGeneratedClientInstanceId(NetworkClient client) {
        // OffsetDelete v1 uses the v3 request header.
        Uuid clientInstanceId = client.newClientRequest("0", new OffsetDeleteRequest.Builder(new OffsetDeleteRequestData()), 0, true)
                .makeHeader((short) 1).clientInstanceId();
        // KIP-1313 does not permit a reserved UUID; Uuid.randomUuid never returns one.
        assertFalse(Uuid.RESERVED.contains(clientInstanceId));
    }

    @Test
    public void testSendToUnreadyNode() {
        MetadataRequest.Builder builder = new MetadataRequest.Builder(Collections.singletonList("test"), true);
        long now = time.milliseconds();
        ClientRequest request = client.newClientRequest("5", builder, now, false);
        assertThrows(IllegalStateException.class, () -> client.send(request, now));
    }

    @Test
    public void testSimpleRequestResponse() {
        checkSimpleRequestResponse(client);
    }

    @Test
    public void testSimpleRequestResponseWithStaticNodes() {
        checkSimpleRequestResponse(clientWithStaticNodes);
    }

    @Test
    public void testSimpleRequestResponseWithNoBrokerDiscovery() {
        checkSimpleRequestResponse(clientWithNoVersionDiscovery);
    }

    @Test
    public void testDnsLookupFailure() {
        /* Fail cleanly when the node has a bad hostname */
        assertFalse(client.ready(new Node(1234, "badhost", 1234), time.milliseconds()));
    }

    @Test
    public void testClose() {
        client.ready(node, time.milliseconds());
        awaitReady(client, node);
        client.poll(1, time.milliseconds());
        assertTrue(client.isReady(node, time.milliseconds()), "The client should be ready");

        ProduceRequest.Builder builder = ProduceRequest.builder(new ProduceRequestData()
                .setTopicData(new ProduceRequestData.TopicProduceDataCollection())
                .setAcks((short) 1)
                .setTimeoutMs(1000));
        ClientRequest request = client.newClientRequest(node.idString(), builder, time.milliseconds(), true);
        client.send(request, time.milliseconds());
        assertEquals(1, client.inFlightRequestCount(node.idString()),
            "There should be 1 in-flight request after send");
        assertTrue(client.hasInFlightRequests(node.idString()));
        assertTrue(client.hasInFlightRequests());

        client.close(node.idString());
        assertEquals(0, client.inFlightRequestCount(node.idString()), "There should be no in-flight request after close");
        assertFalse(client.hasInFlightRequests(node.idString()));
        assertFalse(client.hasInFlightRequests());
        assertFalse(client.isReady(node, 0), "Connection should not be ready after close");
    }

    @Test
    public void testUnsupportedVersionDuringInternalMetadataRequest() {
        List<String> topics = Collections.singletonList("topic_1");

        // disabling auto topic creation for versions less than 4 is not supported
        MetadataRequest.Builder builder = new MetadataRequest.Builder(topics, false, (short) 3);
        client.sendInternalMetadataRequest(builder, node.idString(), time.milliseconds());
        assertEquals(UnsupportedProtocolFieldException.class, metadataUpdater.getAndClearFailure().getClass());
    }

    @Test
    public void testRebootstrap() {
        long rebootstrapTriggerMs = 1000;
        AtomicInteger rebootstrapCount = new AtomicInteger();
        Metadata metadata = new Metadata(50, 50, 5000, new LogContext(), new ClusterResourceListeners()) {
            @Override
            public synchronized void rebootstrap() {
                super.rebootstrap();
                rebootstrapCount.incrementAndGet();
            }
        };

        NetworkClient client = new NetworkClient(selector, metadata, "mock", Integer.MAX_VALUE,
                reconnectBackoffMsTest, 0, 64 * 1024, 64 * 1024,
                defaultRequestTimeoutMs, connectionSetupTimeoutMsTest, connectionSetupTimeoutMaxMsTest, time, false, new ApiVersions(), new LogContext(),
                rebootstrapTriggerMs,
                MetadataRecoveryStrategy.REBOOTSTRAP, bootstrapConfiguration, true);
        MetadataUpdater metadataUpdater = TestUtils.fieldValue(client, NetworkClient.class, "metadataUpdater");
        metadata.bootstrap(Collections.singletonList(new InetSocketAddress("localhost", 9999)));

        metadata.requestUpdate(true);
        client.poll(0, time.milliseconds());
        time.sleep(rebootstrapTriggerMs + 1);
        client.poll(0, time.milliseconds());
        assertEquals(1, rebootstrapCount.get());
        time.sleep(1);
        client.poll(0, time.milliseconds());
        assertEquals(1, rebootstrapCount.get());

        metadata.requestUpdate(true);
        client.poll(0, time.milliseconds());
        assertEquals(1, rebootstrapCount.get());
        metadataUpdater.handleFailedRequest(time.milliseconds(), Optional.of(new KafkaException()));
        client.poll(0, time.milliseconds());
        assertEquals(1, rebootstrapCount.get());
        time.sleep(rebootstrapTriggerMs);
        client.poll(0, time.milliseconds());
        assertEquals(2, rebootstrapCount.get());

        metadata.requestUpdate(true);
        client.poll(0, time.milliseconds());
        assertEquals(2, rebootstrapCount.get());

        MetadataRequest.Builder builder = new MetadataRequest.Builder(Collections.emptyList(), true);
        ClientRequest request = client.newClientRequest(node.idString(), builder, time.milliseconds(), true);
        MetadataResponse rebootstrapResponse = (MetadataResponse) builder.build().getErrorResponse(0, new RebootstrapRequiredException("rebootstrap"));
        metadataUpdater.handleSuccessfulResponse(request.makeHeader(builder.latestAllowedVersion()), time.milliseconds(), rebootstrapResponse);
        assertEquals(2, rebootstrapCount.get());
        time.sleep(50);
        client.poll(0, time.milliseconds());
        assertEquals(3, rebootstrapCount.get());
    }

    @Test
    public void testMetadataClusterCheckFailureCausesRebootstrap() {
        List<Node> nodes = TestUtils.clusterWith(2).nodes();
        Node node0 = nodes.get(0);
        Node node1 = nodes.get(1);
        TestMetadataUpdater metadataUpdater = new TestMetadataUpdater(nodes);
        NetworkClient client = new NetworkClient(selector, metadataUpdater, "mock", Integer.MAX_VALUE,
            reconnectBackoffMsTest, reconnectBackoffMaxMsTest, 64 * 1024, 64 * 1024,
            defaultRequestTimeoutMs, connectionSetupTimeoutMsTest, connectionSetupTimeoutMaxMsTest, time, true, new ApiVersions(), new LogContext(),
            MetadataRecoveryStrategy.REBOOTSTRAP, BootstrapConfiguration.DISABLED, true);

        // Send the ApiVersionsRequest to the first node
        client.ready(node0, time.milliseconds());
        client.poll(0, time.milliseconds());
        delayedApiVersionsResponse(node0, 0, ApiKeys.API_VERSIONS.latestVersion(),
            TestUtils.defaultApiVersionsResponse(ApiMessageType.ListenerType.BROKER));
        // handle ApiVersionsResponse
        client.poll(0, time.milliseconds());
        // the ApiVersionsRequest is gone
        assertFalse(client.hasInFlightRequests(node0.idString()));
        selector.clear();

        // Send the ApiVersionsRequest to the second node
        client.ready(node1, time.milliseconds());
        assertFalse(client.connectionFailed(node0));
        assertFalse(client.connectionFailed(node1));
        client.poll(0, time.milliseconds());
        delayedApiVersionsResponse(node1, 1, ApiKeys.API_VERSIONS.latestVersion(),
            TestUtils.errorApiVersionsResponse(0, Errors.REBOOTSTRAP_REQUIRED, ApiMessageType.ListenerType.BROKER));
        // handle ApiVersionsResponse
        client.poll(0, time.milliseconds());
        // the ApiVersionsRequest is gone
        assertFalse(client.hasInFlightRequests(node1.idString()));
        assertTrue(client.connectionFailed(node0));
        assertTrue(client.connectionFailed(node1));
        selector.clear();
        assertEquals(1, metadataUpdater.getRebootstrapCount());
    }

    @Test
    public void testRebootstrapRequiredDoesNotBreakOtherReceivesInSamePoll() {
        List<Node> nodes = TestUtils.clusterWith(2).nodes();
        Node node0 = nodes.get(0);
        Node node1 = nodes.get(1);
        TestMetadataUpdater metadataUpdater = new TestMetadataUpdater(nodes);
        NetworkClient client = new NetworkClient(selector, metadataUpdater, "mock", Integer.MAX_VALUE,
            reconnectBackoffMsTest, reconnectBackoffMaxMsTest, 64 * 1024, 64 * 1024,
            defaultRequestTimeoutMs, connectionSetupTimeoutMsTest, connectionSetupTimeoutMaxMsTest, time, true, new ApiVersions(), new LogContext(),
            MetadataRecoveryStrategy.REBOOTSTRAP, BootstrapConfiguration.DISABLED, true);

        // Make the first node ready and leave a produce request in flight on it
        client.ready(node0, time.milliseconds());
        client.poll(0, time.milliseconds());
        delayedApiVersionsResponse(node0, 0, ApiKeys.API_VERSIONS.latestVersion(),
            TestUtils.defaultApiVersionsResponse(ApiMessageType.ListenerType.BROKER));
        client.poll(0, time.milliseconds());
        selector.clear();
        int produceCorrelationId = sendEmptyProduceRequest(client, node0.idString());
        client.poll(0, time.milliseconds());
        selector.clear();
        assertTrue(client.hasInFlightRequests(node0.idString()));

        // Leave an ApiVersionsRequest in flight on the second node
        client.ready(node1, time.milliseconds());
        client.poll(0, time.milliseconds());
        selector.clear();
        assertTrue(client.hasInFlightRequests(node1.idString()));

        // Both responses complete in the same poll, the REBOOTSTRAP_REQUIRED one is handled first
        selector.completeReceive(new NetworkReceive(node1.idString(), RequestTestUtils.serializeResponseWithHeader(
            TestUtils.errorApiVersionsResponse(0, Errors.REBOOTSTRAP_REQUIRED, ApiMessageType.ListenerType.BROKER),
            ApiKeys.API_VERSIONS.latestVersion(), produceCorrelationId + 1)));
        selector.completeReceive(new NetworkReceive(node0.idString(), RequestTestUtils.serializeResponseWithHeader(
            new ProduceResponse(new ProduceResponseData()), PRODUCE.latestVersion(), produceCorrelationId)));
        List<ClientResponse> responses = client.poll(0, time.milliseconds());

        // The queued produce response is still delivered, then every connection is closed
        assertEquals(1, responses.size());
        assertEquals(PRODUCE, responses.get(0).requestHeader().apiKey());
        assertFalse(responses.get(0).wasDisconnected());
        assertEquals(0, client.inFlightRequestCount());
        assertTrue(client.connectionFailed(node0));
        assertTrue(client.connectionFailed(node1));
        assertEquals(1, metadataUpdater.getRebootstrapCount());
    }

    @Test
    public void testInflightRequestsDuringRebootstrap() {
        long refreshBackoffMs = 50;
        long rebootstrapTriggerMs = 1000;
        int defaultRequestTimeoutMs = 5000;
        AtomicInteger rebootstrapCount = new AtomicInteger();
        Metadata metadata = new Metadata(refreshBackoffMs, refreshBackoffMs, 5000, new LogContext(), new ClusterResourceListeners())  {
            @Override
            public synchronized void rebootstrap() {
                super.rebootstrap();
                rebootstrapCount.incrementAndGet();
            }
        };
        metadata.bootstrap(Collections.singletonList(new InetSocketAddress("localhost", 9999)));
        NetworkClient client = new NetworkClient(selector, metadata, "mock", Integer.MAX_VALUE,
                reconnectBackoffMsTest, 0, 64 * 1024, 64 * 1024,
                defaultRequestTimeoutMs, connectionSetupTimeoutMsTest, connectionSetupTimeoutMaxMsTest, time, false, new ApiVersions(), new LogContext(),
                rebootstrapTriggerMs, MetadataRecoveryStrategy.REBOOTSTRAP, bootstrapConfiguration, true);
        client.poll(0, time.milliseconds());

        MetadataResponse metadataResponse = RequestTestUtils.metadataUpdateWith(2, Collections.emptyMap());
        metadata.updateWithCurrentRequestVersion(metadataResponse, false, time.milliseconds());
        List<Node> nodes = metadata.fetch().nodes();
        nodes.forEach(node -> {
            client.ready(node, time.milliseconds());
            awaitReady(client, node);
        });

        // Queue a request
        sendEmptyProduceRequest(client, nodes.get(0).idString());
        List<ClientResponse> responses = client.poll(0, time.milliseconds());
        assertEquals(0, responses.size());
        assertEquals(1, client.inFlightRequestCount());

        // Trigger rebootstrap
        metadata.requestUpdate(true);
        time.sleep(refreshBackoffMs);
        responses = client.poll(0, time.milliseconds());
        assertEquals(0, responses.size());
        assertEquals(2, client.inFlightRequestCount());
        time.sleep(rebootstrapTriggerMs + 1);
        responses = client.poll(0, time.milliseconds());

        // Verify that inflight produce request was aborted with disconnection
        assertEquals(1, responses.size());
        assertEquals(PRODUCE, responses.get(0).requestHeader().apiKey());
        assertTrue(responses.get(0).wasDisconnected());
        assertEquals(0, client.inFlightRequestCount());
        assertEquals(Collections.emptySet(), nodes.stream().filter(node -> !client.connectionFailed(node)).collect(Collectors.toSet()));
    }

    @Test
    public void testRebootstrapDisconnectsConnectionsOutsideMetadata() {
        long refreshBackoffMs = 50;
        // Shorter than the request timeout so that the in-flight request is aborted by the rebootstrap
        long rebootstrapTriggerMs = 100;
        Metadata metadata = new Metadata(refreshBackoffMs, refreshBackoffMs, 5000, new LogContext(), new ClusterResourceListeners());
        metadata.bootstrap(Collections.singletonList(new InetSocketAddress("localhost", 9999)));
        NetworkClient client = new NetworkClient(selector, metadata, "mock", Integer.MAX_VALUE,
                reconnectBackoffMsTest, 0, 64 * 1024, 64 * 1024,
                defaultRequestTimeoutMs, connectionSetupTimeoutMsTest, connectionSetupTimeoutMaxMsTest, time, false, new ApiVersions(), new LogContext(),
                rebootstrapTriggerMs, MetadataRecoveryStrategy.REBOOTSTRAP, bootstrapConfiguration, true);
        client.poll(0, time.milliseconds());

        MetadataResponse metadataResponse = RequestTestUtils.metadataUpdateWith(2, Collections.emptyMap());
        metadata.updateWithCurrentRequestVersion(metadataResponse, false, time.milliseconds());
        Node brokerNode = metadata.fetch().nodes().get(0);
        // The group coordinator connection is keyed by a different id than the broker, so it is not tracked by metadata
        Node coordinatorNode = new Node(brokerNode.id(), brokerNode.host(), brokerNode.port(), null, false, "+" + brokerNode.id()) { };
        awaitReady(client, brokerNode);
        awaitReady(client, coordinatorNode);

        sendEmptyProduceRequest(client, coordinatorNode.idString());
        assertEquals(0, client.poll(0, time.milliseconds()).size());
        assertEquals(1, client.inFlightRequestCount());

        // Trigger rebootstrap
        metadata.requestUpdate(true);
        time.sleep(refreshBackoffMs);
        client.poll(0, time.milliseconds());
        time.sleep(rebootstrapTriggerMs + 1);
        List<ClientResponse> responses = client.poll(0, time.milliseconds());

        // The in-flight request on the coordinator connection is aborted and the connection is closed
        assertEquals(1, responses.size());
        assertEquals(PRODUCE, responses.get(0).requestHeader().apiKey());
        assertTrue(responses.get(0).wasDisconnected());
        assertEquals(0, client.inFlightRequestCount());
        assertTrue(client.connectionFailed(brokerNode));
        assertTrue(client.connectionFailed(coordinatorNode));
    }

    @Test
    public void testRebootstrapWithNoNodeAvailableClosesBootstrapConnections() {
        Metadata metadata = new Metadata(50, 50, 5000, new LogContext(), new ClusterResourceListeners());
        NetworkClient client = new NetworkClient(selector, metadata, "mock", Integer.MAX_VALUE,
                reconnectBackoffMsTest, reconnectBackoffMsTest, 64 * 1024, 64 * 1024,
                defaultRequestTimeoutMs, connectionSetupTimeoutMsTest, connectionSetupTimeoutMaxMsTest, time, false, new ApiVersions(), new LogContext(),
                Long.MAX_VALUE, MetadataRecoveryStrategy.REBOOTSTRAP, bootstrapConfiguration, true);

        // Bootstrap, leaving the bootstrap connection open after metadata with two brokers is received
        metadata.bootstrap(Collections.singletonList(new InetSocketAddress("localhost", 9999)));
        Node bootstrapNode = metadata.fetch().nodes().get(0);
        awaitReady(client, bootstrapNode);
        client.poll(0, time.milliseconds());
        ByteBuffer buffer = RequestTestUtils.serializeResponseWithHeader(
                RequestTestUtils.metadataUpdateWith(2, Collections.emptyMap()), ApiKeys.METADATA.latestVersion(), 0);
        selector.completeReceive(new NetworkReceive(bootstrapNode.idString(), buffer));
        client.poll(0, time.milliseconds());
        selector.clear();
        assertTrue(client.isReady(bootstrapNode, time.milliseconds()));

        for (Node broker : metadata.fetch().nodes()) {
            awaitReady(client, broker);
            client.disconnect(broker.idString());
        }
        metadata.requestUpdate(true);
        time.sleep(100);
        client.poll(0, time.milliseconds());
        assertTrue(metadata.fetch().isBootstrapConfigured());
        assertFalse(client.isReady(bootstrapNode, time.milliseconds()));
    }

    private void checkSimpleRequestResponse(NetworkClient networkClient) {
        awaitReady(networkClient, node); // has to be before creating any request, as it may send ApiVersionsRequest and its response is mocked with correlation id 0
        short requestVersion = PRODUCE.latestVersion();
        ProduceRequest.Builder builder = new ProduceRequest.Builder(
                requestVersion,
                requestVersion,
                new ProduceRequestData()
                    .setAcks((short) 1)
                    .setTimeoutMs(1000));
        TestCallbackHandler handler = new TestCallbackHandler();
        ClientRequest request = networkClient.newClientRequest(node.idString(), builder, time.milliseconds(),
            true, defaultRequestTimeoutMs, handler);
        networkClient.send(request, time.milliseconds());
        networkClient.poll(1, time.milliseconds());
        assertEquals(1, networkClient.inFlightRequestCount());
        ProduceResponse produceResponse = new ProduceResponse(new ProduceResponseData());
        ByteBuffer buffer = RequestTestUtils.serializeResponseWithHeader(produceResponse, requestVersion, request.correlationId());
        selector.completeReceive(new NetworkReceive(node.idString(), buffer));
        List<ClientResponse> responses = networkClient.poll(1, time.milliseconds());
        assertEquals(1, responses.size());
        assertTrue(handler.executed, "The handler should have executed.");
        assertTrue(handler.response.hasResponse(), "Should have a response body.");
        assertEquals(request.correlationId(), handler.response.requestHeader().correlationId(),
            "Should be correlated to the original request");
    }

    private void delayedApiVersionsResponse(int correlationId, short version, ApiVersionsResponse response) {
        delayedApiVersionsResponse(node, correlationId, version, response);
    }

    private void delayedApiVersionsResponse(Node node, int correlationId, short version, ApiVersionsResponse response) {
        ByteBuffer buffer = RequestTestUtils.serializeResponseWithHeader(response, version, correlationId);
        selector.delayedReceive(new DelayedReceive(node.idString(), new NetworkReceive(node.idString(), buffer)));
    }

    private void setExpectedApiVersionsResponse(ApiVersionsResponse response) {
        short apiVersionsResponseVersion = response.apiVersion(ApiKeys.API_VERSIONS.id).maxVersion();
        delayedApiVersionsResponse(0, apiVersionsResponseVersion, response);
    }

    private void awaitReady(NetworkClient client, Node node) {
        if (client.discoverBrokerVersions()) {
            setExpectedApiVersionsResponse(TestUtils.defaultApiVersionsResponse(
                ApiMessageType.ListenerType.BROKER));
        }
        while (!client.ready(node, time.milliseconds()))
            client.poll(1, time.milliseconds());
        selector.clear();
    }

    @Test
    public void testInvalidApiVersionsRequest() {
        // initiate the connection
        client.ready(node, time.milliseconds());

        // handle the connection, send the ApiVersionsRequest
        client.poll(0, time.milliseconds());

        // check that the ApiVersionsRequest has been initiated
        assertTrue(client.hasInFlightRequests(node.idString()));

        // prepare response
        delayedApiVersionsResponse(0, ApiKeys.API_VERSIONS.latestVersion(),
            new ApiVersionsResponse(
                new ApiVersionsResponseData()
                    .setErrorCode(Errors.INVALID_REQUEST.code())
                    .setThrottleTimeMs(0)
            ));

        // handle completed receives
        client.poll(0, time.milliseconds());

        // the ApiVersionsRequest is gone
        assertFalse(client.hasInFlightRequests(node.idString()));

        // various assertions
        assertFalse(client.isReady(node, time.milliseconds()));
    }

    @Test
    public void testApiVersionsRequest() {
        // initiate the connection
        client.ready(node, time.milliseconds());

        // handle the connection, send the ApiVersionsRequest
        client.poll(0, time.milliseconds());

        // check that the ApiVersionsRequest has been initiated
        assertTrue(client.hasInFlightRequests(node.idString()));

        // prepare response
        delayedApiVersionsResponse(0, ApiKeys.API_VERSIONS.latestVersion(), defaultApiVersionsResponse());

        // handle completed receives
        client.poll(0, time.milliseconds());

        // the ApiVersionsRequest is gone
        assertFalse(client.hasInFlightRequests(node.idString()));

        // various assertions
        assertTrue(client.isReady(node, time.milliseconds()));
    }

    @Test
    public void testUnsupportedApiVersionsRequestWithVersionProvidedByTheBroker() {
        // initiate the connection
        client.ready(node, time.milliseconds());

        // handle the connection, initiate first ApiVersionsRequest
        client.poll(0, time.milliseconds());

        // ApiVersionsRequest is in flight but not sent yet
        assertTrue(client.hasInFlightRequests(node.idString()));

        // completes initiated sends
        client.poll(0, time.milliseconds());
        assertEquals(1, selector.completedSends().size());

        ByteBuffer buffer = selector.completedSendBuffers().get(0).buffer();
        RequestHeader header = parseHeader(buffer);
        assertEquals(ApiKeys.API_VERSIONS, header.apiKey());
        assertEquals(6, header.apiVersion());
        assertEquals(3, header.headerVersion());
        assertNotEquals(Uuid.ZERO_UUID, header.clientInstanceId());

        // prepare response
        ApiVersionCollection apiKeys = new ApiVersionCollection();
        apiKeys.add(new ApiVersion()
            .setApiKey(ApiKeys.API_VERSIONS.id)
            .setMinVersion((short) 0)
            .setMaxVersion((short) 2));
        delayedApiVersionsResponse(0, ApiVersionsRequest.FALLBACK_VERSION,
            new ApiVersionsResponse(
                new ApiVersionsResponseData()
                    .setErrorCode(Errors.UNSUPPORTED_VERSION.code())
                    .setApiKeys(apiKeys)
            ));

        // handle ApiVersionResponse, initiate second ApiVersionRequest
        client.poll(0, time.milliseconds());

        // ApiVersionsRequest is in flight but not sent yet
        assertTrue(client.hasInFlightRequests(node.idString()));

        // ApiVersionsResponse has been received
        assertEquals(1, selector.completedReceives().size());

        // clean up the buffers
        selector.completedSends().clear();
        selector.completedSendBuffers().clear();
        selector.completedReceives().clear();

        // completes initiated sends
        client.poll(0, time.milliseconds());

        // ApiVersionsRequest has been sent
        assertEquals(1, selector.completedSends().size());

        buffer = selector.completedSendBuffers().get(0).buffer();
        header = parseHeader(buffer);
        assertEquals(ApiKeys.API_VERSIONS, header.apiKey());
        assertEquals(2, header.apiVersion());

        // prepare response
        delayedApiVersionsResponse(1, (short) 0, defaultApiVersionsResponse());

        // handle completed receives
        client.poll(0, time.milliseconds());

        // the ApiVersionsRequest is gone
        assertFalse(client.hasInFlightRequests(node.idString()));
        assertEquals(1, selector.completedReceives().size());

        // the client is ready
        assertTrue(client.isReady(node, time.milliseconds()));
    }

    @Test
    public void testUnsupportedApiVersionsRequestWithoutVersionProvidedByTheBroker() {
        // initiate the connection
        client.ready(node, time.milliseconds());

        // handle the connection, initiate first ApiVersionsRequest
        client.poll(0, time.milliseconds());

        // ApiVersionsRequest is in flight but not sent yet
        assertTrue(client.hasInFlightRequests(node.idString()));

        // completes initiated sends
        client.poll(0, time.milliseconds());
        assertEquals(1, selector.completedSends().size());

        ByteBuffer buffer = selector.completedSendBuffers().get(0).buffer();
        RequestHeader header = parseHeader(buffer);
        assertEquals(ApiKeys.API_VERSIONS, header.apiKey());
        assertEquals(6, header.apiVersion());

        // prepare response
        delayedApiVersionsResponse(0, ApiVersionsRequest.FALLBACK_VERSION,
            new ApiVersionsResponse(
                new ApiVersionsResponseData()
                    .setErrorCode(Errors.UNSUPPORTED_VERSION.code())
            ));

        // handle ApiVersionResponse, initiate second ApiVersionRequest
        client.poll(0, time.milliseconds());

        // ApiVersionsRequest is in flight but not sent yet
        assertTrue(client.hasInFlightRequests(node.idString()));

        // ApiVersionsResponse has been received
        assertEquals(1, selector.completedReceives().size());

        // clean up the buffers
        selector.completedSends().clear();
        selector.completedSendBuffers().clear();
        selector.completedReceives().clear();

        // completes initiated sends
        client.poll(0, time.milliseconds());

        // ApiVersionsRequest has been sent
        assertEquals(1, selector.completedSends().size());

        buffer = selector.completedSendBuffers().get(0).buffer();
        header = parseHeader(buffer);
        assertEquals(ApiKeys.API_VERSIONS, header.apiKey());
        assertEquals(ApiVersionsRequest.FALLBACK_VERSION, header.apiVersion());

        // prepare response
        delayedApiVersionsResponse(1, ApiVersionsRequest.FALLBACK_VERSION, defaultApiVersionsResponse());

        // handle completed receives
        client.poll(0, time.milliseconds());

        // the ApiVersionsRequest is gone
        assertFalse(client.hasInFlightRequests(node.idString()));
        assertEquals(1, selector.completedReceives().size());

        // the client is ready
        assertTrue(client.isReady(node, time.milliseconds()));
    }

    @Test
    public void testUnsupportedApiVersionsVersionZeroDisconnects() {
        client.ready(node, time.milliseconds());
        client.poll(0, time.milliseconds());
        ApiVersionsResponse unsupported = new ApiVersionsResponse(new ApiVersionsResponseData()
            .setErrorCode(Errors.UNSUPPORTED_VERSION.code()));
        delayedApiVersionsResponse(0, (short) 0, unsupported);
        client.poll(0, time.milliseconds());
        assertEquals(1, client.inFlightRequestCount(node.idString()));
        selector.clear();

        delayedApiVersionsResponse(1, (short) 0, unsupported);
        client.poll(0, time.milliseconds());
        assertFalse(client.hasInFlightRequests(node.idString()));
        assertTrue(client.connectionFailed(node));
    }

    @Test
    public void testApiVersionsRebootstrapRequiredWithRecoveryDisabledDisconnects() {
        client.ready(node, time.milliseconds());
        client.poll(0, time.milliseconds());
        delayedApiVersionsResponse(0, ApiKeys.API_VERSIONS.latestVersion(),
            new ApiVersionsResponse(new ApiVersionsResponseData().setErrorCode(Errors.REBOOTSTRAP_REQUIRED.code())));
        client.poll(0, time.milliseconds());
        assertTrue(client.connectionFailed(node));
        assertFalse(client.hasInFlightRequests(node.idString()));
        assertEquals(0, metadataUpdater.getRebootstrapCount());
    }

    @ParameterizedTest
    @CsvSource(value = {
        "true, REBOOTSTRAP, cluster, 1, true",
        "false, REBOOTSTRAP, cluster, 1, false",
        "true, NONE, cluster, 1, false",
        "true, REBOOTSTRAP, null, 1, false",
        "true, REBOOTSTRAP, cluster, -1, false"
    }, nullValues = "null")
    public void testApiVersionsClusterCheckFields(boolean checkCluster, MetadataRecoveryStrategy recoveryStrategy,
                                                 String clusterId, int nodeId, boolean expectFields) {
        Node target = new Node(nodeId, "127.0.0.1", 9092);
        MetadataUpdater updater = mock(MetadataUpdater.class);
        when(updater.fetchNodes()).thenReturn(List.of(target));
        when(updater.isBootstrapped()).thenReturn(true);
        when(updater.clusterId()).thenReturn(clusterId);
        try (NetworkClient networkClient = new NetworkClient(selector, updater, "mock", 1,
            0, 0, 1024, 1024, defaultRequestTimeoutMs, connectionSetupTimeoutMsTest,
            connectionSetupTimeoutMaxMsTest, time, true, new ApiVersions(), new LogContext(),
            recoveryStrategy, BootstrapConfiguration.DISABLED, checkCluster)) {
            networkClient.ready(target, time.milliseconds());
            networkClient.poll(0, time.milliseconds());
            networkClient.poll(0, time.milliseconds());
            assertEquals(1, selector.completedSendBuffers().size());
            ByteBuffer buffer = selector.completedSendBuffers().get(0).buffer();
            buffer.getInt(); // skip size
            RequestHeader header = RequestHeader.parse(buffer);
            ApiVersionsRequest request = ApiVersionsRequest.parse(new ByteBufferAccessor(buffer), header.apiVersion());
            assertEquals(expectFields ? clusterId : null, request.data().clusterId());
            assertEquals(expectFields ? nodeId : -1, request.data().nodeId());
        }
    }

    @Test
    public void testRequestTimeout() {
        testRequestTimeout(defaultRequestTimeoutMs + 5000);
    }

    @Test
    public void testDefaultRequestTimeout() {
        testRequestTimeout(defaultRequestTimeoutMs);
    }

    /**
     * This is a helper method that will execute two produce calls. The first call is expected to work and the
     * second produce call is intentionally made to emulate a request timeout. In the case that a timeout occurs
     * during a request, we want to ensure that we {@link Metadata#requestUpdate(boolean) request a metadata update} so that
     * on a subsequent invocation of {@link NetworkClient#poll(long, long) poll}, the metadata request will be sent.
     * <p/>
     *
     * The {@link MetadataUpdater} has a specific method to handle
     * {@link DefaultMetadataUpdater#handleServerDisconnect(long, String, Optional) server disconnects}
     * which is where we {@link Metadata#requestUpdate(boolean) request a metadata update}. This test helper method ensures
     * that is invoked by checking {@link Metadata#updateRequested()} after the simulated timeout.
     *
     * @param requestTimeoutMs Timeout in ms
     */
    private void testRequestTimeout(int requestTimeoutMs) {
        Metadata metadata = new Metadata(50, 50, 5000, new LogContext(), new ClusterResourceListeners());
        MetadataResponse metadataResponse = RequestTestUtils.metadataUpdateWith(2, Collections.emptyMap());
        metadata.updateWithCurrentRequestVersion(metadataResponse, false, time.milliseconds());

        NetworkClient client = createNetworkClientWithNoVersionDiscovery(metadata, true);
        client.poll(0, time.milliseconds());

        // Send first produce without any timeout.
        ClientResponse clientResponse = produce(client, requestTimeoutMs, false);
        metadata.updateWithCurrentRequestVersion(metadataResponse, false, time.milliseconds());
        assertEquals(node.idString(), clientResponse.destination());
        assertFalse(clientResponse.wasDisconnected(), "Expected response to succeed and not disconnect");
        assertFalse(clientResponse.wasTimedOut(), "Expected response to succeed and not time out");
        assertFalse(metadata.updateRequested(), "Expected NetworkClient to not need to update metadata");

        // Send second request, but emulate a timeout.
        clientResponse = produce(client, requestTimeoutMs, true);
        assertEquals(node.idString(), clientResponse.destination());
        assertTrue(clientResponse.wasDisconnected(), "Expected response to fail due to disconnection");
        assertTrue(clientResponse.wasTimedOut(), "Expected response to fail due to timeout");
        assertTrue(metadata.updateRequested(), "Expected NetworkClient to have called requestUpdate on metadata on timeout");
    }

    private ClientResponse produce(NetworkClient client, int requestTimeoutMs, boolean shouldEmulateTimeout) {
        awaitReady(client, node); // has to be before creating any request, as it may send ApiVersionsRequest and its response is mocked with correlation id 0
        ProduceRequest.Builder builder = ProduceRequest.builder(new ProduceRequestData()
                .setTopicData(new ProduceRequestData.TopicProduceDataCollection())
                .setAcks((short) 1)
                .setTimeoutMs(1000));
        TestCallbackHandler handler = new TestCallbackHandler();
        ClientRequest request = client.newClientRequest(node.idString(), builder, time.milliseconds(), true,
                requestTimeoutMs, handler);
        client.send(request, time.milliseconds());

        if (shouldEmulateTimeout) {
            // For a delay of slightly more than our timeout threshold to emulate the request timing out.
            time.sleep(requestTimeoutMs + 1);
        } else {
            ProduceResponse produceResponse = new ProduceResponse(new ProduceResponseData());
            ByteBuffer buffer = RequestTestUtils.serializeResponseWithHeader(produceResponse, PRODUCE.latestVersion(), request.correlationId());
            selector.completeReceive(new NetworkReceive(node.idString(), buffer));
        }

        List<ClientResponse> responses = client.poll(0, time.milliseconds());
        assertEquals(1, responses.size());
        return responses.get(0);
    }

    @Test
    public void testConnectionSetupTimeout() {
        // Use two nodes to ensure that the logic iterate over a set of more than one
        // element. ConcurrentModificationException is not triggered otherwise.
        final Cluster cluster = TestUtils.clusterWith(2);
        final Node node0 = cluster.nodeById(0);
        final Node node1 = cluster.nodeById(1);

        client.ready(node0, time.milliseconds());
        selector.serverConnectionBlocked(node0.idString());

        client.ready(node1, time.milliseconds());
        selector.serverConnectionBlocked(node1.idString());

        client.poll(0, time.milliseconds());
        assertFalse(client.connectionFailed(node),
            "The connections should not fail before the socket connection setup timeout elapsed");

        time.sleep((long) (connectionSetupTimeoutMsTest * 1.2) + 1);
        client.poll(0, time.milliseconds());
        assertTrue(client.connectionFailed(node),
            "Expected the connections to fail due to the socket connection setup timeout");
    }

    @Test
    public void testConnectionTimeoutAfterThrottling() {
        awaitReady(client, node);
        short requestVersion = PRODUCE.latestVersion();
        int timeoutMs = 1000;
        ProduceRequest.Builder builder = new ProduceRequest.Builder(
            requestVersion,
            requestVersion,
            new ProduceRequestData()
                .setAcks((short) 1)
                .setTimeoutMs(timeoutMs));
        TestCallbackHandler handler = new TestCallbackHandler();
        ClientRequest r1 = client.newClientRequest(node.idString(), builder, time.milliseconds(), true,
                defaultRequestTimeoutMs, handler);

        client.send(r1, time.milliseconds());
        client.poll(0, time.milliseconds());

        // Throttle long enough to ensure other inFlight requests timeout.
        ProduceResponse pr = new ProduceResponse(new ProduceResponseData().setThrottleTimeMs(timeoutMs));
        ByteBuffer buffer = RequestTestUtils.serializeResponseWithHeader(pr, requestVersion, r1.correlationId());
        selector.delayedReceive(new DelayedReceive(node.idString(), new NetworkReceive(node.idString(), buffer)));
        ClientRequest r2 = client.newClientRequest(node.idString(), builder, time.milliseconds(), true,
                defaultRequestTimeoutMs, handler);
        client.send(r2, time.milliseconds());
        time.sleep(timeoutMs);
        client.poll(0, time.milliseconds());

        assertEquals(1, client.inFlightRequestCount(node.idString()));
        assertFalse(client.connectionFailed(node), "Connection should not have failed due to the extra time spent throttling.");
    }

    @Test
    public void testConnectionThrottling() {
        // Instrument the test to return a response with a 100ms throttle delay.
        awaitReady(client, node);
        short requestVersion = PRODUCE.latestVersion();
        ProduceRequest.Builder builder = new ProduceRequest.Builder(
            requestVersion,
            requestVersion,
            new ProduceRequestData()
                .setAcks((short) 1)
                .setTimeoutMs(1000));
        TestCallbackHandler handler = new TestCallbackHandler();
        ClientRequest request = client.newClientRequest(node.idString(), builder, time.milliseconds(), true,
                defaultRequestTimeoutMs, handler);
        client.send(request, time.milliseconds());
        client.poll(1, time.milliseconds());
        int throttleTime = 100;
        ProduceResponse produceResponse = new ProduceResponse(new ProduceResponseData().setThrottleTimeMs(throttleTime));
        ByteBuffer buffer = RequestTestUtils.serializeResponseWithHeader(produceResponse, requestVersion, request.correlationId());
        selector.completeReceive(new NetworkReceive(node.idString(), buffer));
        client.poll(1, time.milliseconds());

        // The connection is not ready due to throttling.
        assertFalse(client.ready(node, time.milliseconds()));
        assertEquals(100, client.throttleDelayMs(node, time.milliseconds()));

        // After 50ms, the connection is not ready yet.
        time.sleep(50);
        assertFalse(client.ready(node, time.milliseconds()));
        assertEquals(50, client.throttleDelayMs(node, time.milliseconds()));

        // After another 50ms, the throttling is done and the connection becomes ready again.
        time.sleep(50);
        assertTrue(client.ready(node, time.milliseconds()));
        assertEquals(0, client.throttleDelayMs(node, time.milliseconds()));
    }

    private int sendEmptyProduceRequest() {
        return sendEmptyProduceRequest(client, node.idString());
    }

    private int sendEmptyProduceRequest(NetworkClient client, String nodeId) {
        ProduceRequest.Builder builder = ProduceRequest.builder(new ProduceRequestData()
                .setTopicData(new ProduceRequestData.TopicProduceDataCollection())
                .setAcks((short) 1)
                .setTimeoutMs(1000));
        TestCallbackHandler handler = new TestCallbackHandler();
        ClientRequest request = client.newClientRequest(nodeId, builder, time.milliseconds(), true,
                defaultRequestTimeoutMs, handler);
        client.send(request, time.milliseconds());
        return request.correlationId();
    }

    private void sendResponse(AbstractResponse response, short version, int correlationId) {
        ByteBuffer buffer = RequestTestUtils.serializeResponseWithHeader(response, version, correlationId);
        selector.completeReceive(new NetworkReceive(node.idString(), buffer));
    }

    private void sendThrottledProduceResponse(int correlationId, int throttleMs, short version) {
        ProduceResponse response = new ProduceResponse(new ProduceResponseData().setThrottleTimeMs(throttleMs));
        sendResponse(response, version, correlationId);
    }

    @Test
    public void testLeastLoadedNode() {
        client.ready(node, time.milliseconds());
        assertFalse(client.isReady(node, time.milliseconds()));
        LeastLoadedNode leastLoadedNode = client.leastLoadedNode(time.milliseconds());
        assertEquals(node, leastLoadedNode.node());
        assertTrue(leastLoadedNode.hasNodeAvailableOrConnectionReady());

        awaitReady(client, node);
        client.poll(1, time.milliseconds());
        assertTrue(client.isReady(node, time.milliseconds()), "The client should be ready");

        // leastloadednode should be our single node
        leastLoadedNode = client.leastLoadedNode(time.milliseconds());
        assertTrue(leastLoadedNode.hasNodeAvailableOrConnectionReady());
        Node leastNode = leastLoadedNode.node();
        assertEquals(leastNode.id(), node.id(), "There should be one leastloadednode");

        // sleep for longer than reconnect backoff
        time.sleep(reconnectBackoffMsTest);

        // CLOSE node
        selector.serverDisconnect(node.idString());

        client.poll(1, time.milliseconds());
        assertFalse(client.ready(node, time.milliseconds()), "After we forced the disconnection the client is no longer ready.");
        leastLoadedNode = client.leastLoadedNode(time.milliseconds());
        assertFalse(leastLoadedNode.hasNodeAvailableOrConnectionReady());
        assertNull(leastLoadedNode.node(), "There should be NO leastloadednode");
    }

    @Test
    public void testHasNodeAvailableOrConnectionReady() {
        NetworkClient client = createNetworkClientWithMaxInFlightRequestsPerConnection(1, reconnectBackoffMaxMsTest);
        awaitReady(client, node);

        long now = time.milliseconds();
        LeastLoadedNode leastLoadedNode = client.leastLoadedNode(now);
        assertEquals(node, leastLoadedNode.node());
        assertTrue(leastLoadedNode.hasNodeAvailableOrConnectionReady());

        MetadataRequest.Builder builder = new MetadataRequest.Builder(Collections.emptyList(), true);
        ClientRequest request = client.newClientRequest(node.idString(), builder, now, true);
        client.send(request, now);
        client.poll(defaultRequestTimeoutMs, now);

        leastLoadedNode = client.leastLoadedNode(now);
        assertNull(leastLoadedNode.node());
        assertTrue(leastLoadedNode.hasNodeAvailableOrConnectionReady());
    }

    @Test
    public void testLeastLoadedNodeProvideDisconnectedNodesPrioritizedByLastConnectionTimestamp() {
        int nodeNumber = 3;
        NetworkClient client = createNetworkClientWithMultipleNodes(0, connectionSetupTimeoutMsTest, nodeNumber);

        Set<Node> providedNodeIds = new HashSet<>();
        for (int i = 0; i < nodeNumber * 10; i++) {
            Node node = client.leastLoadedNode(time.milliseconds()).node();
            assertNotNull(node, "Should provide a node");
            providedNodeIds.add(node);
            client.ready(node, time.milliseconds());
            client.disconnect(node.idString());
            time.sleep(connectionSetupTimeoutMsTest + 1);
            client.poll(0, time.milliseconds());
            // Define a round as nodeNumber of nodes have been provided
            // In each round every node should be provided exactly once
            if ((i + 1) % nodeNumber == 0) {
                assertEquals(nodeNumber, providedNodeIds.size(), "All the nodes should be provided");
                providedNodeIds.clear();
            }
        }
    }

    @Test
    public void testAuthenticationFailureWithInFlightMetadataRequest() {
        int refreshBackoffMs = 50;

        MetadataResponse metadataResponse = RequestTestUtils.metadataUpdateWith(2, Collections.emptyMap());
        Metadata metadata = new Metadata(refreshBackoffMs, refreshBackoffMs, 5000, new LogContext(), new ClusterResourceListeners());
        metadata.updateWithCurrentRequestVersion(metadataResponse, false, time.milliseconds());

        Cluster cluster = metadata.fetch();
        Node node1 = cluster.nodes().get(0);
        Node node2 = cluster.nodes().get(1);

        NetworkClient client = createNetworkClientWithNoVersionDiscovery(metadata, true);

        awaitReady(client, node1);

        metadata.requestUpdate(true);
        time.sleep(refreshBackoffMs);

        client.poll(0, time.milliseconds());

        Optional<Node> nodeWithPendingMetadataOpt = cluster.nodes().stream()
                .filter(node -> client.hasInFlightRequests(node.idString()))
                .findFirst();
        assertEquals(Optional.of(node1), nodeWithPendingMetadataOpt);

        assertFalse(client.ready(node2, time.milliseconds()));
        selector.serverAuthenticationFailed(node2.idString());
        client.poll(0, time.milliseconds());
        assertNotNull(client.authenticationException(node2));

        ByteBuffer requestBuffer = selector.completedSendBuffers().get(0).buffer();
        RequestHeader header = parseHeader(requestBuffer);
        assertEquals(ApiKeys.METADATA, header.apiKey());

        ByteBuffer responseBuffer = RequestTestUtils.serializeResponseWithHeader(metadataResponse, header.apiVersion(), header.correlationId());
        selector.delayedReceive(new DelayedReceive(node1.idString(), new NetworkReceive(node1.idString(), responseBuffer)));

        int initialUpdateVersion = metadata.updateVersion();
        client.poll(0, time.milliseconds());
        assertEquals(initialUpdateVersion + 1, metadata.updateVersion());
    }

    @Test
    public void testLeastLoadedNodeConsidersThrottledConnections() {
        client.ready(node, time.milliseconds());
        awaitReady(client, node);
        client.poll(1, time.milliseconds());
        assertTrue(client.isReady(node, time.milliseconds()), "The client should be ready");

        int correlationId = sendEmptyProduceRequest();
        client.poll(1, time.milliseconds());

        sendThrottledProduceResponse(correlationId, 100, PRODUCE.latestVersion());
        client.poll(1, time.milliseconds());

        // leastloadednode should return null since the node is throttled
        assertNull(client.leastLoadedNode(time.milliseconds()).node());
    }

    @Test
    public void testConnectionDelayWithNoExponentialBackoff() {
        long now = time.milliseconds();
        long delay = clientWithNoExponentialBackoff.connectionDelay(node, now);

        assertEquals(0, delay);
    }

    @Test
    public void testConnectionDelayConnectedWithNoExponentialBackoff() {
        awaitReady(clientWithNoExponentialBackoff, node);

        long now = time.milliseconds();
        long delay = clientWithNoExponentialBackoff.connectionDelay(node, now);

        assertEquals(Long.MAX_VALUE, delay);
    }

    @Test
    public void testConnectionDelayDisconnectedWithNoExponentialBackoff() {
        awaitReady(clientWithNoExponentialBackoff, node);

        selector.serverDisconnect(node.idString());
        clientWithNoExponentialBackoff.poll(defaultRequestTimeoutMs, time.milliseconds());
        long delay = clientWithNoExponentialBackoff.connectionDelay(node, time.milliseconds());

        assertEquals(reconnectBackoffMsTest, delay);

        // Sleep until there is no connection delay
        time.sleep(delay);
        assertEquals(0, clientWithNoExponentialBackoff.connectionDelay(node, time.milliseconds()));

        // Start connecting and disconnect before the connection is established
        client.ready(node, time.milliseconds());
        selector.serverDisconnect(node.idString());
        client.poll(defaultRequestTimeoutMs, time.milliseconds());

        // Second attempt should have the same behaviour as exponential backoff is disabled
        assertEquals(reconnectBackoffMsTest, delay);
    }

    @Test
    public void testConnectionDelay() {
        long now = time.milliseconds();
        long delay = client.connectionDelay(node, now);

        assertEquals(0, delay);
    }

    @Test
    public void testConnectionDelayConnected() {
        awaitReady(client, node);

        long now = time.milliseconds();
        long delay = client.connectionDelay(node, now);

        assertEquals(Long.MAX_VALUE, delay);
    }

    @Test
    public void testConnectionDelayDisconnected() {
        awaitReady(client, node);

        // First disconnection
        selector.serverDisconnect(node.idString());
        client.poll(defaultRequestTimeoutMs, time.milliseconds());
        long delay = client.connectionDelay(node, time.milliseconds());
        long expectedDelay = reconnectBackoffMsTest;
        double jitter = 0.3;
        assertEquals(expectedDelay, delay, expectedDelay * jitter);

        // Sleep until there is no connection delay
        time.sleep(delay);
        assertEquals(0, client.connectionDelay(node, time.milliseconds()));

        // Start connecting and disconnect before the connection is established
        client.ready(node, time.milliseconds());
        selector.serverDisconnect(node.idString());
        client.poll(defaultRequestTimeoutMs, time.milliseconds());

        // Second attempt should take twice as long with twice the jitter
        expectedDelay = Math.round(delay * 2);
        delay = client.connectionDelay(node, time.milliseconds());
        jitter = 0.6;
        assertEquals(expectedDelay, delay, expectedDelay * jitter);
    }

    @Test
    public void testDisconnectDuringUserMetadataRequest() {
        // this test ensures that the default metadata updater does not intercept a user-initiated
        // metadata request when the remote node disconnects with the request in-flight.
        awaitReady(client, node);

        MetadataRequest.Builder builder = new MetadataRequest.Builder(Collections.emptyList(), true);
        long now = time.milliseconds();
        ClientRequest request = client.newClientRequest(node.idString(), builder, now, true);
        client.send(request, now);
        client.poll(defaultRequestTimeoutMs, now);
        assertEquals(1, client.inFlightRequestCount(node.idString()));
        assertTrue(client.hasInFlightRequests(node.idString()));
        assertTrue(client.hasInFlightRequests());

        selector.close(node.idString());
        List<ClientResponse> responses = client.poll(defaultRequestTimeoutMs, time.milliseconds());
        assertEquals(1, responses.size());
        assertTrue(responses.iterator().next().wasDisconnected());
    }

    @Test
    public void testServerDisconnectAfterInternalApiVersionRequest() throws Exception {
        final long numIterations = 5;
        int reconnectBackoffExpBase = ClusterConnectionStates.RECONNECT_BACKOFF_EXP_BASE;
        double reconnectBackoffMaxExp = Math.log(reconnectBackoffMaxMsTest / (double) Math.max(reconnectBackoffMsTest, 1))
            / Math.log(reconnectBackoffExpBase);
        for (int i = 0; i < numIterations; i++) {
            selector.clear();
            awaitInFlightApiVersionRequest();
            selector.serverDisconnect(node.idString());

            // The failed ApiVersion request should not be forwarded to upper layers
            List<ClientResponse> responses = client.poll(0, time.milliseconds());
            assertFalse(client.hasInFlightRequests(node.idString()));
            assertTrue(responses.isEmpty());

            long expectedBackoff = Math.round(Math.pow(reconnectBackoffExpBase, Math.min(i, reconnectBackoffMaxExp))
                * reconnectBackoffMsTest);
            long delay = client.connectionDelay(node, time.milliseconds());
            double reconnectBackoffJitter = ClusterConnectionStates.RECONNECT_BACKOFF_JITTER;
            assertEquals(expectedBackoff, delay, reconnectBackoffJitter * expectedBackoff);
            if (i == numIterations - 1) {
                break;
            }
            time.sleep(delay + 1);
        }
    }

    @Test
    public void testClientDisconnectAfterInternalApiVersionRequest() throws Exception {
        awaitInFlightApiVersionRequest();
        client.disconnect(node.idString());
        assertFalse(client.hasInFlightRequests(node.idString()));

        // The failed ApiVersion request should not be forwarded to upper layers
        List<ClientResponse> responses = client.poll(0, time.milliseconds());
        assertTrue(responses.isEmpty());
    }

    @Test
    public void testDisconnectWithMultipleInFlights() {
        NetworkClient client = this.clientWithNoVersionDiscovery;
        awaitReady(client, node);
        assertTrue(client.isReady(node, time.milliseconds()),
            "Expected NetworkClient to be ready to send to node " + node.idString());

        MetadataRequest.Builder builder = new MetadataRequest.Builder(Collections.emptyList(), true);
        long now = time.milliseconds();

        final List<ClientResponse> callbackResponses = new ArrayList<>();
        RequestCompletionHandler callback = callbackResponses::add;

        ClientRequest request1 = client.newClientRequest(node.idString(), builder, now, true, defaultRequestTimeoutMs, callback);
        client.send(request1, now);
        client.poll(0, now);

        ClientRequest request2 = client.newClientRequest(node.idString(), builder, now, true, defaultRequestTimeoutMs, callback);
        client.send(request2, now);
        client.poll(0, now);

        assertNotEquals(request1.correlationId(), request2.correlationId());

        assertEquals(2, client.inFlightRequestCount());
        assertEquals(2, client.inFlightRequestCount(node.idString()));

        client.disconnect(node.idString());

        List<ClientResponse> responses = client.poll(0, time.milliseconds());
        assertEquals(2, responses.size());
        assertEquals(responses, callbackResponses);
        assertEquals(0, client.inFlightRequestCount());
        assertEquals(0, client.inFlightRequestCount(node.idString()));

        // Ensure that the responses are returned in the order they were sent
        ClientResponse response1 = responses.get(0);
        assertTrue(response1.wasDisconnected());
        assertEquals(request1.correlationId(), response1.requestHeader().correlationId());

        ClientResponse response2 = responses.get(1);
        assertTrue(response2.wasDisconnected());
        assertEquals(request2.correlationId(), response2.requestHeader().correlationId());
    }

    @Test
    public void testCallDisconnect() {
        awaitReady(client, node);
        assertTrue(client.isReady(node, time.milliseconds()),
            "Expected NetworkClient to be ready to send to node " + node.idString());
        assertFalse(client.connectionFailed(node),
            "Did not expect connection to node " + node.idString() + " to be failed");
        client.disconnect(node.idString());
        assertFalse(client.isReady(node, time.milliseconds()),
            "Expected node " + node.idString() + " to be disconnected.");
        assertTrue(client.connectionFailed(node),
            "Expected connection to node " + node.idString() + " to be failed after disconnect");
        assertFalse(client.canConnect(node, time.milliseconds()));

        // ensure disconnect does not reset backoff period if already disconnected
        time.sleep(reconnectBackoffMaxMsTest);
        assertTrue(client.canConnect(node, time.milliseconds()));
        client.disconnect(node.idString());
        assertTrue(client.canConnect(node, time.milliseconds()));
    }

    @Test
    public void testCorrelationId() {
        int count = 100;
        Set<Integer> ids = IntStream.range(0, count)
            .mapToObj(i -> client.nextCorrelationId())
            .collect(Collectors.toSet());
        assertEquals(count, ids.size());
        ids.forEach(id -> assertTrue(id < SaslClientAuthenticator.MIN_RESERVED_CORRELATION_ID));
    }

    @Test
    public void testReconnectAfterAddressChange() {
        AddressChangeHostResolver mockHostResolver = new AddressChangeHostResolver(
                initialAddresses.toArray(new InetAddress[0]), newAddresses.toArray(new InetAddress[0]));
        AtomicInteger initialAddressConns = new AtomicInteger();
        AtomicInteger newAddressConns = new AtomicInteger();
        MockSelector selector = new MockSelector(time, inetSocketAddress -> {
            InetAddress inetAddress = inetSocketAddress.getAddress();
            if (initialAddresses.contains(inetAddress)) {
                initialAddressConns.incrementAndGet();
            } else if (newAddresses.contains(inetAddress)) {
                newAddressConns.incrementAndGet();
            }
            return (mockHostResolver.useNewAddresses() && newAddresses.contains(inetAddress)) ||
                   (!mockHostResolver.useNewAddresses() && initialAddresses.contains(inetAddress));
        });

        ClientTelemetrySender mockClientTelemetrySender = mock(ClientTelemetrySender.class);
        when(mockClientTelemetrySender.timeToNextUpdate(anyLong())).thenReturn(0L);

        NetworkClient client = new NetworkClient(metadataUpdater, null, selector, "mock", Uuid.randomUuid(), Integer.MAX_VALUE,
                reconnectBackoffMsTest, reconnectBackoffMaxMsTest, 64 * 1024, 64 * 1024,
                defaultRequestTimeoutMs, connectionSetupTimeoutMsTest, connectionSetupTimeoutMaxMsTest,
            time, false, new ApiVersions(), null, new LogContext(), mockHostResolver, mockClientTelemetrySender,
                Long.MAX_VALUE, MetadataRecoveryStrategy.NONE, bootstrapConfiguration, false);

        // Connect to one the initial addresses, then change the addresses and disconnect
        client.ready(node, time.milliseconds());
        time.sleep(connectionSetupTimeoutMaxMsTest);
        client.poll(0, time.milliseconds());
        assertTrue(client.isReady(node, time.milliseconds()));
        // First poll should try to update the node but couldn't because node remains in connecting state
        // i.e. connection handling is completed after telemetry update.
        assertNull(client.telemetryConnectedNode());

        client.poll(0, time.milliseconds());
        assertEquals(node, client.telemetryConnectedNode());

        mockHostResolver.changeAddresses();
        selector.serverDisconnect(node.idString());
        client.poll(0, time.milliseconds());
        assertFalse(client.isReady(node, time.milliseconds()));
        assertNull(client.telemetryConnectedNode());

        time.sleep(reconnectBackoffMaxMsTest);
        client.ready(node, time.milliseconds());
        time.sleep(connectionSetupTimeoutMaxMsTest);
        client.poll(0, time.milliseconds());
        assertTrue(client.isReady(node, time.milliseconds()));
        assertNull(client.telemetryConnectedNode());

        client.poll(0, time.milliseconds());
        assertEquals(node, client.telemetryConnectedNode());

        // We should have tried to connect to one initial address and one new address, and resolved DNS twice
        assertEquals(1, initialAddressConns.get());
        assertEquals(1, newAddressConns.get());
        assertEquals(2, mockHostResolver.resolutionCount());
        verify(mockClientTelemetrySender, times(5)).timeToNextUpdate(anyLong());
    }

    @Test
    public void testFailedConnectionToFirstAddress() {
        AddressChangeHostResolver mockHostResolver = new AddressChangeHostResolver(
                initialAddresses.toArray(new InetAddress[0]), newAddresses.toArray(new InetAddress[0]));
        AtomicInteger initialAddressConns = new AtomicInteger();
        AtomicInteger newAddressConns = new AtomicInteger();
        MockSelector selector = new MockSelector(this.time, inetSocketAddress -> {
            InetAddress inetAddress = inetSocketAddress.getAddress();
            if (initialAddresses.contains(inetAddress)) {
                initialAddressConns.incrementAndGet();
            } else if (newAddresses.contains(inetAddress)) {
                newAddressConns.incrementAndGet();
            }
            // Refuse first connection attempt
            return initialAddressConns.get() > 1;
        });

        ClientTelemetrySender mockClientTelemetrySender = mock(ClientTelemetrySender.class);
        when(mockClientTelemetrySender.timeToNextUpdate(anyLong())).thenReturn(0L);

        NetworkClient client = new NetworkClient(metadataUpdater, null, selector, "mock", Uuid.randomUuid(), Integer.MAX_VALUE,
                reconnectBackoffMsTest, reconnectBackoffMaxMsTest, 64 * 1024, 64 * 1024,
                defaultRequestTimeoutMs, connectionSetupTimeoutMsTest, connectionSetupTimeoutMaxMsTest,
            time, false, new ApiVersions(), null, new LogContext(), mockHostResolver, mockClientTelemetrySender,
                Long.MAX_VALUE, MetadataRecoveryStrategy.NONE, bootstrapConfiguration, false);

        // First connection attempt should fail
        client.ready(node, time.milliseconds());
        time.sleep(connectionSetupTimeoutMaxMsTest);
        client.poll(0, time.milliseconds());
        assertFalse(client.isReady(node, time.milliseconds()));
        assertNull(client.telemetryConnectedNode());

        // Second connection attempt should succeed
        time.sleep(reconnectBackoffMaxMsTest);
        client.ready(node, time.milliseconds());
        time.sleep(connectionSetupTimeoutMaxMsTest);
        client.poll(0, time.milliseconds());
        assertTrue(client.isReady(node, time.milliseconds()));
        assertNull(client.telemetryConnectedNode());

        // Next client poll after handling connection setup should update telemetry node.
        client.poll(0, time.milliseconds());
        assertEquals(node, client.telemetryConnectedNode());

        // We should have tried to connect to two of the initial addresses, none of the new address, and should
        // only have resolved DNS once
        assertEquals(2, initialAddressConns.get());
        assertEquals(0, newAddressConns.get());
        assertEquals(1, mockHostResolver.resolutionCount());
        verify(mockClientTelemetrySender, times(3)).timeToNextUpdate(anyLong());
    }

    @Test
    public void testFailedConnectionToFirstAddressAfterReconnect() {
        AddressChangeHostResolver mockHostResolver = new AddressChangeHostResolver(
                initialAddresses.toArray(new InetAddress[0]), newAddresses.toArray(new InetAddress[0]));
        AtomicInteger initialAddressConns = new AtomicInteger();
        AtomicInteger newAddressConns = new AtomicInteger();
        MockSelector selector = new MockSelector(time, inetSocketAddress -> {
            InetAddress inetAddress = inetSocketAddress.getAddress();
            if (initialAddresses.contains(inetAddress)) {
                initialAddressConns.incrementAndGet();
            } else if (newAddresses.contains(inetAddress)) {
                newAddressConns.incrementAndGet();
            }
            // Refuse first connection attempt to the new addresses
            return initialAddresses.contains(inetAddress) || newAddressConns.get() > 1;
        });

        ClientTelemetrySender mockClientTelemetrySender = mock(ClientTelemetrySender.class);
        when(mockClientTelemetrySender.timeToNextUpdate(anyLong())).thenReturn(0L);

        NetworkClient client = new NetworkClient(metadataUpdater, null, selector, "mock", Uuid.randomUuid(), Integer.MAX_VALUE,
                reconnectBackoffMsTest, reconnectBackoffMaxMsTest, 64 * 1024, 64 * 1024,
                defaultRequestTimeoutMs, connectionSetupTimeoutMsTest, connectionSetupTimeoutMaxMsTest,
            time, false, new ApiVersions(), null, new LogContext(), mockHostResolver, mockClientTelemetrySender,
                Long.MAX_VALUE, MetadataRecoveryStrategy.NONE, bootstrapConfiguration, false);

        // Connect to one the initial addresses, then change the addresses and disconnect
        client.ready(node, time.milliseconds());
        time.sleep(connectionSetupTimeoutMaxMsTest);
        client.poll(0, time.milliseconds());
        assertTrue(client.isReady(node, time.milliseconds()));
        assertNull(client.telemetryConnectedNode());
        // Next client poll after handling connection setup should update telemetry node.
        client.poll(0, time.milliseconds());
        assertEquals(node, client.telemetryConnectedNode());

        mockHostResolver.changeAddresses();
        selector.serverDisconnect(node.idString());
        client.poll(0, time.milliseconds());
        assertFalse(client.isReady(node, time.milliseconds()));
        assertNull(client.telemetryConnectedNode());

        // First connection attempt to new addresses should fail
        time.sleep(reconnectBackoffMaxMsTest);
        client.ready(node, time.milliseconds());
        time.sleep(connectionSetupTimeoutMaxMsTest);
        client.poll(0, time.milliseconds());
        assertFalse(client.isReady(node, time.milliseconds()));
        assertNull(client.telemetryConnectedNode());

        // Second connection attempt to new addresses should succeed
        time.sleep(reconnectBackoffMaxMsTest);
        client.ready(node, time.milliseconds());
        time.sleep(connectionSetupTimeoutMaxMsTest);
        client.poll(0, time.milliseconds());
        assertTrue(client.isReady(node, time.milliseconds()));
        assertNull(client.telemetryConnectedNode());

        // Next client poll after handling connection setup should update telemetry node.
        client.poll(0, time.milliseconds());
        assertEquals(node, client.telemetryConnectedNode());

        // We should have tried to connect to one of the initial addresses and two of the new addresses (the first one
        // failed), and resolved DNS twice, once for each set of addresses
        assertEquals(1, initialAddressConns.get());
        assertEquals(2, newAddressConns.get());
        assertEquals(2, mockHostResolver.resolutionCount());
        verify(mockClientTelemetrySender, times(6)).timeToNextUpdate(anyLong());
    }

    @Test
    public void testCloseConnectingNode() {
        Cluster cluster = TestUtils.clusterWith(2);
        Node node0 = cluster.nodeById(0);
        Node node1 = cluster.nodeById(1);
        client.ready(node0, time.milliseconds());
        selector.serverConnectionBlocked(node0.idString());
        client.poll(1, time.milliseconds());
        client.close(node0.idString());

        // Poll without any connections should return without exceptions
        client.poll(0, time.milliseconds());
        assertFalse(NetworkClientUtils.isReady(client, node0, time.milliseconds()));
        assertFalse(NetworkClientUtils.isReady(client, node1, time.milliseconds()));

        // Connection to new node should work
        client.ready(node1, time.milliseconds());
        ByteBuffer buffer = RequestTestUtils.serializeResponseWithHeader(defaultApiVersionsResponse(), ApiKeys.API_VERSIONS.latestVersion(), 0);
        selector.delayedReceive(new DelayedReceive(node1.idString(), new NetworkReceive(node1.idString(), buffer)));
        while (!client.ready(node1, time.milliseconds()))
            client.poll(1, time.milliseconds());
        assertTrue(client.isReady(node1, time.milliseconds()));
        selector.clear();

        // New connection to node closed earlier should work
        client.ready(node0, time.milliseconds());
        buffer = RequestTestUtils.serializeResponseWithHeader(defaultApiVersionsResponse(), ApiKeys.API_VERSIONS.latestVersion(), 1);
        selector.delayedReceive(new DelayedReceive(node0.idString(), new NetworkReceive(node0.idString(), buffer)));
        while (!client.ready(node0, time.milliseconds()))
            client.poll(1, time.milliseconds());
        assertTrue(client.isReady(node0, time.milliseconds()));
    }

    @Test
    public void testConnectionDoesNotRemainStuckInCheckingApiVersionsStateIfChannelNeverBecomesReady() {
        final Cluster cluster = TestUtils.clusterWith(1);
        final Node node = cluster.nodeById(0);

        // Channel is ready by default so we mark it as not ready.
        client.ready(node, time.milliseconds());
        selector.channelNotReady(node.idString());

        // Channel should not be ready.
        client.poll(0, time.milliseconds());
        assertFalse(NetworkClientUtils.isReady(client, node, time.milliseconds()));

        // Connection should time out if the channel does not become ready within
        // the connection setup timeout. This ensures that the client does not remain
        // stuck in the CHECKING_API_VERSIONS state.
        time.sleep((long) (connectionSetupTimeoutMsTest * 1.2) + 1);
        client.poll(0, time.milliseconds());
        assertTrue(client.connectionFailed(node));
    }

    @Test
    public void testTelemetryRequest() {
        ClientTelemetrySender mockClientTelemetrySender = mock(ClientTelemetrySender.class);
        when(mockClientTelemetrySender.timeToNextUpdate(anyLong())).thenReturn(0L);

        NetworkClient client = new NetworkClient(metadataUpdater, null, selector, "mock", Uuid.randomUuid(), Integer.MAX_VALUE,
            reconnectBackoffMsTest, reconnectBackoffMaxMsTest, 64 * 1024, 64 * 1024,
            defaultRequestTimeoutMs, connectionSetupTimeoutMsTest, connectionSetupTimeoutMaxMsTest,
            time, true, new ApiVersions(), null, new LogContext(), new DefaultHostResolver(), mockClientTelemetrySender,
            Long.MAX_VALUE, MetadataRecoveryStrategy.NONE, bootstrapConfiguration, false);

        // Send the ApiVersionsRequest
        client.ready(node, time.milliseconds());
        client.poll(0, time.milliseconds());
        assertNull(client.telemetryConnectedNode());
        assertTrue(client.hasInFlightRequests(node.idString()));
        delayedApiVersionsResponse(0, ApiKeys.API_VERSIONS.latestVersion(), TestUtils.defaultApiVersionsResponse(
            ApiMessageType.ListenerType.BROKER));
        // handle ApiVersionsResponse
        client.poll(0, time.milliseconds());
        // the ApiVersionsRequest is gone
        assertFalse(client.hasInFlightRequests(node.idString()));
        selector.clear();

        GetTelemetrySubscriptionsRequest.Builder getRequest = new GetTelemetrySubscriptionsRequest.Builder(
            new GetTelemetrySubscriptionsRequestData(), true);
        when(mockClientTelemetrySender.createRequest()).thenReturn(Optional.of(getRequest));

        GetTelemetrySubscriptionsResponse getResponse = new GetTelemetrySubscriptionsResponse(new GetTelemetrySubscriptionsResponseData());
        ByteBuffer buffer = RequestTestUtils.serializeResponseWithHeader(getResponse, ApiKeys.GET_TELEMETRY_SUBSCRIPTIONS.latestVersion(), 1);
        selector.completeReceive(new NetworkReceive(node.idString(), buffer));

        // Initiate poll to send GetTelemetrySubscriptions request
        client.poll(0, time.milliseconds());
        assertTrue(client.isReady(node, time.milliseconds()));
        assertEquals(node, client.telemetryConnectedNode());
        verify(mockClientTelemetrySender, times(1)).handleResponse(any(GetTelemetrySubscriptionsResponse.class));
        selector.clear();

        PushTelemetryRequest.Builder pushRequest = new PushTelemetryRequest.Builder(
            new PushTelemetryRequestData(), true);
        when(mockClientTelemetrySender.createRequest()).thenReturn(Optional.of(pushRequest));

        PushTelemetryResponse pushResponse = new PushTelemetryResponse(new PushTelemetryResponseData());
        ByteBuffer pushBuffer = RequestTestUtils.serializeResponseWithHeader(pushResponse, ApiKeys.PUSH_TELEMETRY.latestVersion(), 2);
        selector.completeReceive(new NetworkReceive(node.idString(), pushBuffer));

        // Initiate poll to send PushTelemetry request
        client.poll(0, time.milliseconds());
        assertTrue(client.isReady(node, time.milliseconds()));
        assertEquals(node, client.telemetryConnectedNode());
        verify(mockClientTelemetrySender, times(1)).handleResponse(any(PushTelemetryResponse.class));
        verify(mockClientTelemetrySender, times(4)).timeToNextUpdate(anyLong());
        verify(mockClientTelemetrySender, times(2)).createRequest();
    }

    private RequestHeader parseHeader(ByteBuffer buffer) {
        buffer.getInt(); // skip size
        return RequestHeader.parse(buffer.slice());
    }

    private void awaitInFlightApiVersionRequest() throws Exception {
        client.ready(node, time.milliseconds());
        TestUtils.waitForCondition(() -> {
            client.poll(0, time.milliseconds());
            return client.hasInFlightRequests(node.idString());
        }, 1000, "");
        assertFalse(client.isReady(node, time.milliseconds()));
    }

    private ApiVersionsResponse defaultApiVersionsResponse() {
        return TestUtils.defaultApiVersionsResponse(ApiMessageType.ListenerType.BROKER);
    }

    private static class TestCallbackHandler implements RequestCompletionHandler {
        public boolean executed = false;
        public ClientResponse response;

        public void onComplete(ClientResponse response) {
            this.executed = true;
            this.response = response;
        }
    }

    @Test
    public void testStickyNodeDoesNotUseStaleIpOnReconnect() throws UnknownHostException {
        String staleIp = "10.200.20.100";
        String freshIp  = "10.200.20.200";
        // Both nodes share the same id to simulate a broker whose IP changed (e.g. pod replacement).
        Node staleNode  = new Node(0, staleIp, 9092);
        Node freshNode  = new Node(0, freshIp, 9092);

        List<InetSocketAddress> connectAttempts = new ArrayList<>();
        // boolean array so the anonymous subclass can mutate it
        boolean[] disconnectDuringPoll = {false};

        // Custom selector that (a) captures every connect address and
        // (b) can inject a server-side disconnect INSIDE selector.poll(), simulating a
        // disconnect detected after telemetrySender.maybeUpdate() already ran with the channel ready.
        MockSelector capturingSelector = new MockSelector(time) {
            @Override
            public void connect(String id, InetSocketAddress address, int sendBufferSize, int receiveBufferSize,
                                Uuid clientInstanceId) throws IOException {
                connectAttempts.add(address);
                super.connect(id, address, sendBufferSize, receiveBufferSize, clientInstanceId);
            }

            @Override
            public void poll(long timeout) throws IOException {
                if (disconnectDuringPoll[0]) {
                    serverDisconnect("0");
                    disconnectDuringPoll[0] = false;
                }
                super.poll(timeout);
            }
        };

        ClientTelemetrySender mockTelemetrySender = mock(ClientTelemetrySender.class);
        when(mockTelemetrySender.timeToNextUpdate(anyLong())).thenReturn(0L);
        when(mockTelemetrySender.createRequest()).thenReturn(Optional.empty());

        ManualMetadataUpdater updater = new ManualMetadataUpdater(Collections.singletonList(staleNode));

        NetworkClient testClient = new NetworkClient(
                updater, null, capturingSelector, "test-client", Uuid.randomUuid(),
                Integer.MAX_VALUE,
                0L, 0L,   // reconnectBackoffMs = 0 for instant reconnect
                64 * 1024, 64 * 1024,
                defaultRequestTimeoutMs,
                connectionSetupTimeoutMsTest, connectionSetupTimeoutMaxMsTest,
                time, false, new ApiVersions(), null,
                new LogContext(), new DefaultHostResolver(),
                mockTelemetrySender, Long.MAX_VALUE,
                MetadataRecoveryStrategy.NONE,
                BootstrapConfiguration.DISABLED,
                false);

        long now = time.milliseconds();

        // Poll 1: stickyNode = null → staleNode; canSendRequest = false (not yet connected);
        //         initiateConnect(staleNode); handleConnections → connectionStates["0"] = READY
        testClient.poll(0, now);
        assertEquals(1, connectAttempts.size());
        assertEquals(InetAddress.getByName(staleIp), connectAttempts.get(0).getAddress());
        connectAttempts.clear();

        // Poll 2: stickyNode = null → staleNode; canSendRequest = TRUE (READY);
        //         createRequest() = empty → stickyNode = staleNode KEPT (not cleared)
        testClient.poll(0, now);
        assertTrue(connectAttempts.isEmpty(), "No new connect expected in poll 2");
        assertEquals(staleNode, testClient.telemetryConnectedNode());

        // Broker replaced: metadata now points to freshNode (new IP)
        updater.setNodes(Collections.singletonList(freshNode));

        // Schedule the disconnect to fire INSIDE selector.poll() on the next NetworkClient.poll().
        // This simulates a disconnect detected after telemetrySender.maybeUpdate() already ran:
        //   - telemetrySender.maybeUpdate() runs first → channel still READY at this moment
        //     → fix detects host mismatch → stickyNode updated to freshNode
        //   - selector.poll() triggers the disconnect
        //   - handleDisconnections() sets connectionStates["0"] = DISCONNECTED
        disconnectDuringPoll[0] = true;

        // Poll 3: fix detects that stickyNode's host differs from metadata → stickyNode = freshNode;
        //         selector.poll() fires serverDisconnect("0");
        //         handleDisconnections → connectionStates["0"] = DISCONNECTED
        testClient.poll(0, now);
        assertTrue(connectAttempts.isEmpty(), "No new connect expected in poll 3");
        assertEquals(freshNode, testClient.telemetryConnectedNode(),
                "fix must update stickyNode to freshNode when host mismatch is detected");

        // Poll 4: stickyNode = freshNode, connectionStates["0"] = DISCONNECTED
        //   canSendRequest = false → stickyNode = null
        //   canConnect = true → initiateConnect with freshNode's IP
        //   FIXED: connects to freshIp (10.200.20.200)
        testClient.poll(0, now);

        assertFalse(connectAttempts.isEmpty(), "Expected a reconnect attempt in poll 4");
        assertEquals(InetAddress.getByName(freshIp), connectAttempts.get(0).getAddress(),
                "Reconnect must use the fresh IP from updated metadata, not the stale IP from stickyNode");
    }

    // ManualMetadataUpdater with ability to keep track of failures
    private static class TestMetadataUpdater extends ManualMetadataUpdater {
        KafkaException failure;
        AtomicInteger rebootstrapCount = new AtomicInteger();

        public TestMetadataUpdater(List<Node> nodes) {
            super(nodes);
        }

        @Override
        public void handleServerDisconnect(long now, String destinationId, Optional<AuthenticationException> maybeAuthException) {
            maybeAuthException.ifPresent(exception ->
                failure = exception
            );
            super.handleServerDisconnect(now, destinationId, maybeAuthException);
        }

        @Override
        public void handleFailedRequest(long now, Optional<KafkaException> maybeFatalException) {
            maybeFatalException.ifPresent(exception ->
                failure = exception
            );
        }

        @Override
        public void rebootstrap(long now) {
            rebootstrapCount.incrementAndGet();
            super.rebootstrap(now);
        }

        public int getRebootstrapCount() {
            return rebootstrapCount.get();
        }

        public KafkaException getAndClearFailure() {
            KafkaException failure = this.failure;
            this.failure = null;
            return failure;
        }
    }

    private void bootstrapMetadataWithNodes(Metadata metadata, List<Node> nodes) {
        List<InetSocketAddress> serverAddresses = new ArrayList<>();
        nodes.forEach(node -> serverAddresses.add(new InetSocketAddress(node.host(), node.port())));
        metadata.bootstrap(serverAddresses);
    }

    private void bootstrapMetadata(Metadata metadata) {
        List<InetSocketAddress> serverAddresses = new ArrayList<>(List.of(
            new InetSocketAddress("localhost0", 8000),
            new InetSocketAddress("localhost1", 8000)
        ));
        metadata.bootstrap(serverAddresses);
    }

    private void bootstrapMetadataUpdater(final MetadataUpdater metadataUpdater) {
        List<InetSocketAddress> serverAddresses = new ArrayList<>(List.of(
            new InetSocketAddress("localhost0", 8000),
            new InetSocketAddress("localhost1", 8000)
        ));
        metadataUpdater.bootstrap(serverAddresses);
    }

    @Test
    public void testEnsureBootstrappedSuccess() {
        Metadata metadata = new Metadata(50, 50, 5000, new LogContext(), new ClusterResourceListeners());
        List<InetSocketAddress> addresses = List.of(new InetSocketAddress(InetAddress.getLoopbackAddress(), 9092));
        try (MockedConstruction<BootstrapResolver> resolvers = mockConstruction(BootstrapResolver.class);
             NetworkClient client = createBootstrapNetworkClient(metadata)) {
            BootstrapResolver resolver = resolvers.constructed().get(0);
            when(resolver.isEnabled()).thenReturn(true);
            when(resolver.poll(anyLong())).thenReturn(Optional.of(BootstrapResolver.Result.resolved(addresses)));

            client.poll(0, time.milliseconds());
            assertEquals(Cluster.bootstrap(addresses).nodes(), metadata.fetch().nodes());
            client.poll(0, time.milliseconds());
            verify(resolver).poll(anyLong());
        }
    }

    @Test
    public void testPendingBootstrapAllowsEmptyNodeList() {
        Metadata metadata = new Metadata(50, 50, 5000, new LogContext(), new ClusterResourceListeners());
        try (MockedConstruction<BootstrapResolver> resolvers = mockConstruction(BootstrapResolver.class);
             NetworkClient client = createBootstrapNetworkClient(metadata)) {
            BootstrapResolver resolver = resolvers.constructed().get(0);
            when(resolver.isEnabled()).thenReturn(true);
            when(resolver.poll(anyLong())).thenReturn(Optional.empty());

            client.poll(0, time.milliseconds());
            assertTrue(metadata.fetch().nodes().isEmpty());
            LeastLoadedNode leastLoadedNode = client.leastLoadedNode(time.milliseconds());
            assertNull(leastLoadedNode.node());
            assertFalse(leastLoadedNode.hasNodeAvailableOrConnectionReady());
        }
    }

    @Test
    public void testBootstrapFailureIsRecordedInMetadata() {
        Metadata metadata = spy(new Metadata(50, 50, 5000, new LogContext(), new ClusterResourceListeners()));
        BootstrapResolutionException exception = new BootstrapResolutionException("DNS resolution timed out");
        try (MockedConstruction<BootstrapResolver> resolvers = mockConstruction(BootstrapResolver.class);
             NetworkClient client = createBootstrapNetworkClient(metadata)) {
            BootstrapResolver resolver = resolvers.constructed().get(0);
            when(resolver.isEnabled()).thenReturn(true);
            when(resolver.poll(anyLong()))
                .thenReturn(Optional.of(BootstrapResolver.Result.failed(exception)))
                .thenReturn(Optional.empty());

            client.poll(0, time.milliseconds());
            assertSame(exception, assertThrows(BootstrapResolutionException.class, metadata::maybeThrowBootstrapFatalException));
            client.poll(0, time.milliseconds());
            assertSame(exception, assertThrows(BootstrapResolutionException.class, metadata::maybeThrowBootstrapFatalException));
            verify(metadata).bootstrapFatalError(exception);
            assertFalse(client.leastLoadedNode(time.milliseconds()).hasNodeAvailableOrConnectionReady());
        }
    }

    @Test
    public void testAlreadyBootstrappedSkipsResolution() {
        Metadata metadata = new Metadata(50, 50, 5000, new LogContext(), new ClusterResourceListeners());
        metadata.bootstrap(List.of(new InetSocketAddress(InetAddress.getLoopbackAddress(), 9092)));
        try (MockedConstruction<BootstrapResolver> resolvers = mockConstruction(BootstrapResolver.class);
             NetworkClient client = createBootstrapNetworkClient(metadata)) {
            BootstrapResolver resolver = resolvers.constructed().get(0);
            when(resolver.isEnabled()).thenReturn(true);
            time.sleep(10_000);
            Thread.currentThread().interrupt();
            try {
                client.ensureBootstrapped(time.milliseconds());
                assertTrue(Thread.currentThread().isInterrupted());
            } finally {
                Thread.interrupted();
            }
            verify(resolver, never()).poll(anyLong());
        }
    }

    @Test
    public void testEmptyNodeListRejectedWhenBootstrapDisabledOrComplete() {
        MetadataUpdater updater = mock(MetadataUpdater.class);
        when(updater.fetchNodes()).thenReturn(List.of());
        try (MockedConstruction<BootstrapResolver> resolvers = mockConstruction(BootstrapResolver.class);
             NetworkClient client = new NetworkClient(selector, updater, "mock", 1,
                 0, 0, 1024, 1024, defaultRequestTimeoutMs, connectionSetupTimeoutMsTest,
                 connectionSetupTimeoutMaxMsTest, time, false, new ApiVersions(), new LogContext(),
                 MetadataRecoveryStrategy.NONE, BootstrapConfiguration.DISABLED, false)) {
            BootstrapResolver resolver = resolvers.constructed().get(0);
            when(resolver.isEnabled()).thenReturn(false);
            client.ensureBootstrapped(time.milliseconds());
            verify(resolver, never()).poll(anyLong());
            assertThrows(IllegalStateException.class, () -> client.leastLoadedNode(time.milliseconds()));

            when(resolver.isEnabled()).thenReturn(true);
            when(updater.isBootstrapped()).thenReturn(true);
            assertThrows(IllegalStateException.class, () -> client.leastLoadedNode(time.milliseconds()));
        }
    }

    @Test
    public void testCloseClosesBootstrapResolverBeforeNetworking() {
        MetadataUpdater updater = mock(MetadataUpdater.class);
        Selectable selector = mock(Selectable.class);
        try (MockedConstruction<BootstrapResolver> resolvers = mockConstruction(BootstrapResolver.class)) {
            NetworkClient client = new NetworkClient(selector, updater, "mock", 1,
                0, 0, 1024, 1024, defaultRequestTimeoutMs, connectionSetupTimeoutMsTest,
                connectionSetupTimeoutMaxMsTest, time, false, new ApiVersions(), new LogContext(),
                MetadataRecoveryStrategy.NONE, bootstrapConfiguration, false);
            BootstrapResolver resolver = resolvers.constructed().get(0);
            client.close();
            client.close();
            InOrder order = inOrder(resolver, selector, updater);
            order.verify(resolver).close();
            order.verify(selector).close();
            order.verify(updater).close();
            verify(resolver).close();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testRealBootstrapResolverDeliversOutcomeToMetadata(boolean succeeds) throws Exception {
        Metadata metadata = new Metadata(50, 50, 5000, new LogContext(), new ClusterResourceListeners());
        List<InetSocketAddress> addresses = List.of(new InetSocketAddress(InetAddress.getLoopbackAddress(), 9092));
        ExecutorService executor = mock(ExecutorService.class);
        when(executor.awaitTermination(1, TimeUnit.SECONDS)).thenReturn(true);
        List<Runnable> tasks = new ArrayList<>();
        doAnswer(invocation -> {
            tasks.add(invocation.getArgument(0));
            return null;
        }).when(executor).execute(any());
        try (MockedStatic<Executors> executors = mockStatic(Executors.class);
             MockedStatic<ClientUtils> clientUtils = mockStatic(ClientUtils.class)) {
            executors.when(() -> Executors.newSingleThreadExecutor(any(ThreadFactory.class))).thenReturn(executor);
            clientUtils.when(() -> ClientUtils.parseAddresses(BOOTSTRAP_ADDRESSES, ClientDnsLookup.USE_ALL_DNS_IPS))
                .thenReturn(addresses);
            clientUtils.when(() -> ClientUtils.resolve(any(), any())).thenReturn(List.of(InetAddress.getLoopbackAddress()));
            try (NetworkClient networkClient = createBootstrapNetworkClient(metadata)) {
                assertEquals(1, tasks.size());
                networkClient.poll(0, time.milliseconds());
                assertTrue(metadata.fetch().nodes().isEmpty());
                time.sleep(5000);
                if (succeeds)
                    tasks.get(0).run();
                networkClient.poll(0, time.milliseconds());
                if (succeeds) {
                    assertEquals(Cluster.bootstrap(addresses).nodes(), metadata.fetch().nodes());
                    clientUtils.verify(() -> ClientUtils.parseAddresses(BOOTSTRAP_ADDRESSES, ClientDnsLookup.USE_ALL_DNS_IPS));
                } else {
                    BootstrapResolutionException exception = assertThrows(BootstrapResolutionException.class,
                        metadata::maybeThrowBootstrapFatalException);
                    tasks.get(0).run();
                    networkClient.poll(0, time.milliseconds());
                    assertSame(exception, assertThrows(BootstrapResolutionException.class, metadata::maybeThrowBootstrapFatalException));
                    assertTrue(metadata.fetch().nodes().isEmpty());
                    clientUtils.verifyNoInteractions();
                }
                assertEquals(1, tasks.size());
            }
        }
        verify(executor).shutdown();
    }

    private NetworkClient createBootstrapNetworkClient(Metadata metadata) {
        BootstrapConfiguration configuration = BootstrapConfiguration.enabled(BOOTSTRAP_ADDRESSES,
            ClientDnsLookup.USE_ALL_DNS_IPS, 5000, CommonClientConfigs.DEFAULT_RETRY_BACKOFF_MS);
        return new NetworkClient(selector, metadata, "mock", Integer.MAX_VALUE,
            reconnectBackoffMsTest, 0, 64 * 1024, 64 * 1024,
            defaultRequestTimeoutMs, connectionSetupTimeoutMsTest, connectionSetupTimeoutMaxMsTest,
            time, false, new ApiVersions(), new LogContext(),
            MetadataRecoveryStrategy.NONE, configuration, false);
    }

}
