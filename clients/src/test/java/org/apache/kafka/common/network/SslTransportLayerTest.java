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
package org.apache.kafka.common.network;

import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.config.SslConfigs;
import org.apache.kafka.common.config.internals.BrokerSecurityConfigs;
import org.apache.kafka.common.config.types.Password;
import org.apache.kafka.common.errors.InvalidConfigurationException;
import org.apache.kafka.common.memory.MemoryPool;
import org.apache.kafka.common.message.ApiMessageType;
import org.apache.kafka.common.metrics.Metrics;
import org.apache.kafka.common.requests.ApiVersionsResponse;
import org.apache.kafka.common.security.TestSecurityConfig;
import org.apache.kafka.common.security.auth.SecurityProtocol;
import org.apache.kafka.common.security.ssl.DefaultSslEngineFactory;
import org.apache.kafka.common.security.ssl.SslFactory;
import org.apache.kafka.common.utils.Time;
import org.apache.kafka.common.utils.Utils;
import org.apache.kafka.common.utils.internals.LogContext;
import org.apache.kafka.test.TestSslUtils;
import org.apache.kafka.test.TestUtils;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.ArgumentsProvider;
import org.junit.jupiter.params.provider.ArgumentsSource;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.InvocationTargetException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.channels.AsynchronousCloseException;
import java.nio.channels.Channels;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.FileChannel;
import java.nio.channels.SelectionKey;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.nio.charset.StandardCharsets;
import java.security.Provider;
import java.security.Security;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.stream.Stream;

import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLEngineResult;
import javax.net.ssl.SSLException;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSession;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.junit.jupiter.api.Assumptions.assumeTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

/**
 * Tests for the SSL transport layer. These use a test harness that runs a simple socket server that echos back responses.
 */
public class SslTransportLayerTest {

    private static final int BUFFER_SIZE = 4 * 1024;
    // The size of SslTransportLayer's file channel buffer
    private static final int TRANSFER_SIZE = 32 * 1024;
    private static final int MAX_RECORD_PLAINTEXT_SIZE = 16384;
    private static final Time TIME = Time.SYSTEM;

    private static class Args {
        private final String tlsProtocol;
        private final boolean useInlinePem;
        private CertStores serverCertStores;
        private CertStores clientCertStores;
        private Map<String, Object> sslClientConfigs;
        private Map<String, Object> sslServerConfigs;
        private final Map<String, Object> sslConfigOverrides;

        public Args(String tlsProtocol, boolean useInlinePem) throws Exception {
            this.tlsProtocol = tlsProtocol;
            this.useInlinePem = useInlinePem;
            sslConfigOverrides = new HashMap<>();
            sslConfigOverrides.put(SslConfigs.SSL_PROTOCOL_CONFIG, tlsProtocol);
            sslConfigOverrides.put(SslConfigs.SSL_ENABLED_PROTOCOLS_CONFIG, List.of(tlsProtocol));
            sslConfigOverrides.put(SslConfigs.SSL_CIPHER_SUITES_CONFIG, List.of());
            init();
        }

        Map<String, Object> getTrustingConfig(CertStores certStores, CertStores peerCertStores) {
            Map<String, Object> configs = certStores.getTrustingConfig(peerCertStores);
            configs.putAll(sslConfigOverrides);
            return configs;
        }

        private void init() throws Exception {
            // Create certificates for use by client and server. Add server cert to client truststore and vice versa.
            serverCertStores = certBuilder(true, "server", useInlinePem).addHostName("localhost").build();
            clientCertStores = certBuilder(false, "client", useInlinePem).addHostName("localhost").build();
            sslServerConfigs = getTrustingConfig(serverCertStores, clientCertStores);
            sslClientConfigs = getTrustingConfig(clientCertStores, serverCertStores);
            sslServerConfigs.put(SslConfigs.SSL_ENGINE_FACTORY_CLASS_CONFIG, DefaultSslEngineFactory.class);
            sslClientConfigs.put(SslConfigs.SSL_ENGINE_FACTORY_CLASS_CONFIG, DefaultSslEngineFactory.class);
        }

        @Override
        public String toString() {
            return "tlsProtocol=" + tlsProtocol +
                    ", useInlinePem=" + useInlinePem;
        }
    }

    private static class SslTransportLayerArgumentsProvider implements ArgumentsProvider {

        @Override
        public Stream<? extends Arguments> provideArguments(ExtensionContext context) throws Exception {
            List<Arguments> parameters = new ArrayList<>();
            parameters.add(Arguments.of(new Args("TLSv1.2", false)));
            parameters.add(Arguments.of(new Args("TLSv1.2", true)));
            parameters.add(Arguments.of(new Args("TLSv1.3", false)));
            return parameters.stream();
        }
    }

    private static class SslTransportLayerArgumentsForTLS2Provider extends SslTransportLayerArgumentsProvider {

        @Override
        public Stream<? extends Arguments> provideArguments(ExtensionContext context) throws Exception {
            return super.provideArguments(context).filter(arg -> ((Args) arg.get()[0]).tlsProtocol.equals("TLSv1.2"));
        }
    }

    private NioEchoServer server;
    private Selector selector;

    @AfterEach
    public void teardown() throws Exception {
        if (selector != null)
            this.selector.close();
        if (server != null)
            this.server.close();
    }

    /**
     * Tests that server certificate with SubjectAltName containing the valid hostname
     * is accepted by a client that connects using the hostname and validates server endpoint.
     */
    @ParameterizedTest
    @ArgumentsSource(SslTransportLayerArgumentsProvider.class)
    public void testValidEndpointIdentificationSanDns(Args args) throws Exception {
        createSelector(args);
        String node = "0";
        server = createEchoServer(args, SecurityProtocol.SSL);
        args.sslClientConfigs.put(SslConfigs.SSL_ENDPOINT_IDENTIFICATION_ALGORITHM_CONFIG, "HTTPS");
        createSelector(args.sslClientConfigs);
        InetSocketAddress addr = new InetSocketAddress("localhost", server.port());
        selector.connect(node, addr, BUFFER_SIZE, BUFFER_SIZE, NetworkTestUtils.CLIENT_INSTANCE_ID);

        NetworkTestUtils.checkClientConnection(selector, node, 100, 10);
        server.verifyAuthenticationMetrics(1, 0);
    }

    /**
     * Tests that server certificate with SubjectAltName containing valid IP address
     * is accepted by a client that connects using IP address and validates server endpoint.
     */
    @ParameterizedTest
    @ArgumentsSource(SslTransportLayerArgumentsProvider.class)
    public void testValidEndpointIdentificationSanIp(Args args) throws Exception {
        String node = "0";
        args.serverCertStores = certBuilder(true, "server", args.useInlinePem).hostAddress(InetAddress.getByName("127.0.0.1")).build();
        args.clientCertStores = certBuilder(false, "client", args.useInlinePem).hostAddress(InetAddress.getByName("127.0.0.1")).build();
        args.sslServerConfigs = args.getTrustingConfig(args.serverCertStores, args.clientCertStores);
        args.sslClientConfigs = args.getTrustingConfig(args.clientCertStores, args.serverCertStores);
        server = createEchoServer(args, SecurityProtocol.SSL);
        args.sslClientConfigs.put(SslConfigs.SSL_ENDPOINT_IDENTIFICATION_ALGORITHM_CONFIG, "HTTPS");
        createSelector(args.sslClientConfigs);
        InetSocketAddress addr = new InetSocketAddress("127.0.0.1", server.port());
        selector.connect(node, addr, BUFFER_SIZE, BUFFER_SIZE, NetworkTestUtils.CLIENT_INSTANCE_ID);

        NetworkTestUtils.checkClientConnection(selector, node, 100, 10);
    }

    /**
     * Tests that server certificate with CN containing valid hostname
     * is accepted by a client that connects using hostname and validates server endpoint.
     */
    @ParameterizedTest
    @ArgumentsSource(SslTransportLayerArgumentsProvider.class)
    public void testValidEndpointIdentificationCN(Args args) throws Exception {
        args.serverCertStores = certBuilder(true, "localhost", args.useInlinePem).build();
        args.clientCertStores = certBuilder(false, "localhost", args.useInlinePem).build();
        args.sslServerConfigs = args.getTrustingConfig(args.serverCertStores, args.clientCertStores);
        args.sslClientConfigs = args.getTrustingConfig(args.clientCertStores, args.serverCertStores);
        args.sslClientConfigs.put(SslConfigs.SSL_ENDPOINT_IDENTIFICATION_ALGORITHM_CONFIG, "HTTPS");
        verifySslConfigs(args);
    }

    /**
     * Tests that hostname verification is performed on the host name or address
     * specified by the client without using reverse DNS lookup. Certificate is
     * created with hostname, client connection uses IP address. Endpoint validation
     * must fail.
     */
    @ParameterizedTest
    @ArgumentsSource(SslTransportLayerArgumentsProvider.class)
    public void testEndpointIdentificationNoReverseLookup(Args args) throws Exception {
        String node = "0";
        server = createEchoServer(args, SecurityProtocol.SSL);
        args.sslClientConfigs.put(SslConfigs.SSL_ENDPOINT_IDENTIFICATION_ALGORITHM_CONFIG, "HTTPS");
        createSelector(args.sslClientConfigs);
        InetSocketAddress addr = new InetSocketAddress("127.0.0.1", server.port());
        selector.connect(node, addr, BUFFER_SIZE, BUFFER_SIZE, NetworkTestUtils.CLIENT_INSTANCE_ID);

        NetworkTestUtils.waitForChannelClose(selector, node, ChannelState.State.AUTHENTICATION_FAILED);
    }

    /**
     * According to RFC 2818:
     * <blockquote>Typically, the server has no external knowledge of what the client's
     * identity ought to be and so checks (other than that the client has a
     * certificate chain rooted in an appropriate CA) are not possible. If a
     * server has such knowledge (typically from some source external to
     * HTTP or TLS) it SHOULD check the identity as described above.</blockquote>
     *
     * However, Java SSL engine does not perform any endpoint validation for client IP address.
     * Hence it is safe to avoid reverse DNS lookup while creating the SSL engine. This test checks
     * that client validation does not fail even if the client certificate has an invalid hostname.
     * This test is to ensure that if client endpoint validation is added to Java in future, we can detect
     * and update Kafka SSL code to enable validation on the server-side and provide hostname if required.
     */
    @ParameterizedTest
    @ArgumentsSource(SslTransportLayerArgumentsProvider.class)
    public void testClientEndpointNotValidated(Args args) throws Exception {
        String node = "0";

        // Create client certificate with an invalid hostname
        args.clientCertStores = certBuilder(false, "non-existent.com", args.useInlinePem).build();
        args.serverCertStores = certBuilder(true, "localhost", args.useInlinePem).build();
        args.sslServerConfigs = args.getTrustingConfig(args.serverCertStores, args.clientCertStores);
        args.sslClientConfigs = args.getTrustingConfig(args.clientCertStores, args.serverCertStores);

        // Create a server with endpoint validation enabled on the server SSL engine
        SslChannelBuilder serverChannelBuilder = new TestSslChannelBuilder(ConnectionMode.SERVER) {
            @Override
            protected TestSslTransportLayer newTransportLayer(String id, SelectionKey key, SSLEngine sslEngine) throws IOException {
                SSLParameters sslParams = sslEngine.getSSLParameters();
                sslParams.setEndpointIdentificationAlgorithm("HTTPS");
                sslEngine.setSSLParameters(sslParams);
                return super.newTransportLayer(id, key, sslEngine);
            }
        };
        serverChannelBuilder.configure(args.sslServerConfigs);
        server = new NioEchoServer(ListenerName.forSecurityProtocol(SecurityProtocol.SSL), SecurityProtocol.SSL,
                new TestSecurityConfig(args.sslServerConfigs), "localhost", serverChannelBuilder, null, TIME);
        server.start();

        createSelector(args.sslClientConfigs);
        InetSocketAddress addr = new InetSocketAddress("localhost", server.port());
        selector.connect(node, addr, BUFFER_SIZE, BUFFER_SIZE, NetworkTestUtils.CLIENT_INSTANCE_ID);

        NetworkTestUtils.checkClientConnection(selector, node, 100, 10);
    }

    /**
     * Tests that server certificate with invalid host name is not accepted by
     * a client that validates server endpoint. Server certificate uses
     * wrong hostname as common name to trigger endpoint validation failure.
     */
    @ParameterizedTest
    @ArgumentsSource(SslTransportLayerArgumentsProvider.class)
    public void testInvalidEndpointIdentification(Args args) throws Exception {
        args.serverCertStores = certBuilder(true, "server", args.useInlinePem).addHostName("notahost").build();
        args.clientCertStores = certBuilder(false, "client", args.useInlinePem).addHostName("localhost").build();
        args.sslServerConfigs = args.getTrustingConfig(args.serverCertStores, args.clientCertStores);
        args.sslClientConfigs = args.getTrustingConfig(args.clientCertStores, args.serverCertStores);
        args.sslClientConfigs.put(SslConfigs.SSL_ENDPOINT_IDENTIFICATION_ALGORITHM_CONFIG, "HTTPS");
        verifySslConfigsWithHandshakeFailure(args);
    }

    /**
     * Tests that server certificate with invalid host name is accepted by
     * a client that has disabled endpoint validation
     */
    @ParameterizedTest
    @ArgumentsSource(SslTransportLayerArgumentsProvider.class)
    public void testEndpointIdentificationDisabled(Args args) throws Exception {
        args.serverCertStores = certBuilder(true, "server", args.useInlinePem).addHostName("notahost").build();
        args.clientCertStores = certBuilder(false, "client", args.useInlinePem).addHostName("localhost").build();
        args.sslServerConfigs = args.getTrustingConfig(args.serverCertStores, args.clientCertStores);
        args.sslClientConfigs = args.getTrustingConfig(args.clientCertStores, args.serverCertStores);

        server = createEchoServer(args, SecurityProtocol.SSL);
        InetSocketAddress addr = new InetSocketAddress("localhost", server.port());

        // Disable endpoint validation, connection should succeed
        String node = "1";
        args.sslClientConfigs.put(SslConfigs.SSL_ENDPOINT_IDENTIFICATION_ALGORITHM_CONFIG, "");
        createSelector(args.sslClientConfigs);
        selector.connect(node, addr, BUFFER_SIZE, BUFFER_SIZE, NetworkTestUtils.CLIENT_INSTANCE_ID);
        NetworkTestUtils.checkClientConnection(selector, node, 100, 10);

        // Disable endpoint validation using null value, connection should succeed
        String node2 = "2";
        args.sslClientConfigs.put(SslConfigs.SSL_ENDPOINT_IDENTIFICATION_ALGORITHM_CONFIG, null);
        createSelector(args.sslClientConfigs);
        selector.connect(node2, addr, BUFFER_SIZE, BUFFER_SIZE, NetworkTestUtils.CLIENT_INSTANCE_ID);
        NetworkTestUtils.checkClientConnection(selector, node2, 100, 10);

        // Connection should fail with endpoint validation enabled
        String node3 = "3";
        args.sslClientConfigs.put(SslConfigs.SSL_ENDPOINT_IDENTIFICATION_ALGORITHM_CONFIG, "HTTPS");
        createSelector(args.sslClientConfigs);
        selector.connect(node3, addr, BUFFER_SIZE, BUFFER_SIZE, NetworkTestUtils.CLIENT_INSTANCE_ID);
        NetworkTestUtils.waitForChannelClose(selector, node3, ChannelState.State.AUTHENTICATION_FAILED);
        selector.close();
    }

    /**
     * Tests that server accepts connections from clients with a trusted certificate
     * when client authentication is required.
     */
    @ParameterizedTest
    @ArgumentsSource(SslTransportLayerArgumentsProvider.class)
    public void testClientAuthenticationRequiredValidProvided(Args args) throws Exception {
        args.sslServerConfigs.put(BrokerSecurityConfigs.SSL_CLIENT_AUTH_CONFIG, "required");
        verifySslConfigs(args);
    }

    /**
     * Tests that disabling client authentication as a listener override has the desired effect.
     */
    @ParameterizedTest
    @ArgumentsSource(SslTransportLayerArgumentsProvider.class)
    public void testListenerConfigOverride(Args args) throws Exception {
        String node = "0";
        ListenerName clientListenerName = new ListenerName("client");
        args.sslServerConfigs.put(BrokerSecurityConfigs.SSL_CLIENT_AUTH_CONFIG, "required");
        args.sslServerConfigs.put(clientListenerName.configPrefix() + BrokerSecurityConfigs.SSL_CLIENT_AUTH_CONFIG, "none");

        // `client` listener is not configured at this point, so client auth should be required
        server = createEchoServer(args, SecurityProtocol.SSL);
        InetSocketAddress addr = new InetSocketAddress("localhost", server.port());

        // Connect with client auth should work fine
        createSelector(args.sslClientConfigs);
        selector.connect(node, addr, BUFFER_SIZE, BUFFER_SIZE, NetworkTestUtils.CLIENT_INSTANCE_ID);
        NetworkTestUtils.checkClientConnection(selector, node, 100, 10);
        selector.close();

        // Remove client auth, so connection should fail
        CertStores.KEYSTORE_PROPS.forEach(args.sslClientConfigs::remove);
        createSelector(args.sslClientConfigs);
        selector.connect(node, addr, BUFFER_SIZE, BUFFER_SIZE, NetworkTestUtils.CLIENT_INSTANCE_ID);
        NetworkTestUtils.waitForChannelClose(selector, node, ChannelState.State.AUTHENTICATION_FAILED);
        selector.close();
        server.close();

        // Listener-specific config should be used and client auth should be disabled
        server = createEchoServer(args, clientListenerName, SecurityProtocol.SSL);
        addr = new InetSocketAddress("localhost", server.port());

        // Connect without client auth should work fine now
        createSelector(args.sslClientConfigs);
        selector.connect(node, addr, BUFFER_SIZE, BUFFER_SIZE, NetworkTestUtils.CLIENT_INSTANCE_ID);
        NetworkTestUtils.checkClientConnection(selector, node, 100, 10);
    }

    /**
     * Tests that server does not accept connections from clients with an untrusted certificate
     * when client authentication is required.
     */
    @ParameterizedTest
    @ArgumentsSource(SslTransportLayerArgumentsProvider.class)
    public void testClientAuthenticationRequiredUntrustedProvided(Args args) throws Exception {
        args.sslServerConfigs = args.serverCertStores.getUntrustingConfig();
        args.sslServerConfigs.putAll(args.sslConfigOverrides);
        args.sslServerConfigs.put(BrokerSecurityConfigs.SSL_CLIENT_AUTH_CONFIG, "required");
        verifySslConfigsWithHandshakeFailure(args);
    }

    /**
     * Tests that server does not accept connections from clients which don't
     * provide a certificate when client authentication is required.
     */
    @ParameterizedTest
    @ArgumentsSource(SslTransportLayerArgumentsProvider.class)
    public void testClientAuthenticationRequiredNotProvided(Args args) throws Exception {
        args.sslServerConfigs.put(BrokerSecurityConfigs.SSL_CLIENT_AUTH_CONFIG, "required");
        CertStores.KEYSTORE_PROPS.forEach(args.sslClientConfigs::remove);
        verifySslConfigsWithHandshakeFailure(args);
    }

    /**
     * Tests that server accepts connections from a client configured
     * with an untrusted certificate if client authentication is disabled
     */
    @ParameterizedTest
    @ArgumentsSource(SslTransportLayerArgumentsProvider.class)
    public void testClientAuthenticationDisabledUntrustedProvided(Args args) throws Exception {
        args.sslServerConfigs = args.serverCertStores.getUntrustingConfig();
        args.sslServerConfigs.putAll(args.sslConfigOverrides);
        args.sslServerConfigs.put(BrokerSecurityConfigs.SSL_CLIENT_AUTH_CONFIG, "none");
        verifySslConfigs(args);
    }

    /**
     * Tests that server accepts connections from a client that does not provide
     * a certificate if client authentication is disabled
     */
    @ParameterizedTest
    @ArgumentsSource(SslTransportLayerArgumentsProvider.class)
    public void testClientAuthenticationDisabledNotProvided(Args args) throws Exception {
        args.sslServerConfigs.put(BrokerSecurityConfigs.SSL_CLIENT_AUTH_CONFIG, "none");

        CertStores.KEYSTORE_PROPS.forEach(args.sslClientConfigs::remove);
        verifySslConfigs(args);
    }

    /**
     * Tests that server accepts connections from a client configured
     * with a valid certificate if client authentication is requested
     */
    @ParameterizedTest
    @ArgumentsSource(SslTransportLayerArgumentsProvider.class)
    public void testClientAuthenticationRequestedValidProvided(Args args) throws Exception {
        args.sslServerConfigs.put(BrokerSecurityConfigs.SSL_CLIENT_AUTH_CONFIG, "requested");
        verifySslConfigs(args);
    }

    /**
     * Tests that server accepts connections from a client that does not provide
     * a certificate if client authentication is requested but not required
     */
    @ParameterizedTest
    @ArgumentsSource(SslTransportLayerArgumentsProvider.class)
    public void testClientAuthenticationRequestedNotProvided(Args args) throws Exception {
        args.sslServerConfigs.put(BrokerSecurityConfigs.SSL_CLIENT_AUTH_CONFIG, "requested");

        CertStores.KEYSTORE_PROPS.forEach(args.sslClientConfigs::remove);
        verifySslConfigs(args);
    }

    /**
     * Tests key-pair created using DSA.
     */
    @ParameterizedTest
    @ArgumentsSource(SslTransportLayerArgumentsForTLS2Provider.class)
    public void testDsaKeyPair(Args args) throws Exception {
        // DSA algorithms are not supported for TLSv1.3.
        // Skip test if DSA is not supported by the JVM
        assumeTrue(isDsaSupported(), "DSA algorithm is not supported by this JVM");
        args.serverCertStores = certBuilder(true, "server", args.useInlinePem).keyAlgorithm("DSA").build();
        args.clientCertStores = certBuilder(false, "client", args.useInlinePem).keyAlgorithm("DSA").build();
        args.sslServerConfigs = args.getTrustingConfig(args.serverCertStores, args.clientCertStores);
        args.sslClientConfigs = args.getTrustingConfig(args.clientCertStores, args.serverCertStores);
        args.sslServerConfigs.put(BrokerSecurityConfigs.SSL_CLIENT_AUTH_CONFIG, "required");
        verifySslConfigs(args);
    }

    /**
     * Tests key-pair created using EC.
     */
    @ParameterizedTest
    @ArgumentsSource(SslTransportLayerArgumentsProvider.class)
    public void testECKeyPair(Args args) throws Exception {
        args.serverCertStores = certBuilder(true, "server", args.useInlinePem).keyAlgorithm("EC").build();
        args.clientCertStores = certBuilder(false, "client", args.useInlinePem).keyAlgorithm("EC").build();
        args.sslServerConfigs = args.getTrustingConfig(args.serverCertStores, args.clientCertStores);
        args.sslClientConfigs = args.getTrustingConfig(args.clientCertStores, args.serverCertStores);
        args.sslServerConfigs.put(BrokerSecurityConfigs.SSL_CLIENT_AUTH_CONFIG, "required");
        verifySslConfigs(args);
    }

    /**
     * Tests PEM key store and trust store files which don't have store passwords.
     */
    @ParameterizedTest
    @ArgumentsSource(SslTransportLayerArgumentsProvider.class)
    public void testPemFiles(Args args) throws Exception {
        TestSslUtils.convertToPem(args.sslServerConfigs, true, true);
        TestSslUtils.convertToPem(args.sslClientConfigs, true, true);
        args.sslServerConfigs.put(BrokerSecurityConfigs.SSL_CLIENT_AUTH_CONFIG, "required");
        verifySslConfigs(args);
    }

    /**
     * Test with PEM key store files without key password for client key store.
     */
    @ParameterizedTest
    @ArgumentsSource(SslTransportLayerArgumentsProvider.class)
    public void testPemFilesWithoutClientKeyPassword(Args args) throws Exception {
        boolean useInlinePem = args.useInlinePem;
        TestSslUtils.convertToPem(args.sslServerConfigs, !useInlinePem, true);
        TestSslUtils.convertToPem(args.sslClientConfigs, !useInlinePem, false);
        args.sslServerConfigs.put(BrokerSecurityConfigs.SSL_CLIENT_AUTH_CONFIG, "required");
        verifySslConfigs(args);
    }

    /**
     * Test with PEM key store files without key password for server key store.We don't allow this
     * with PEM files since unprotected private key on disk is not safe.
     */
    @ParameterizedTest
    @ArgumentsSource(SslTransportLayerArgumentsProvider.class)
    public void testPemFilesWithoutServerKeyPassword(Args args) throws Exception {
        TestSslUtils.convertToPem(args.sslServerConfigs, !args.useInlinePem, false);
        TestSslUtils.convertToPem(args.sslClientConfigs, !args.useInlinePem, true);
        verifySslConfigs(args);
    }

    /**
     * Tests that an invalid SecureRandom implementation cannot be configured
     */
    @ParameterizedTest
    @ArgumentsSource(SslTransportLayerArgumentsProvider.class)
    public void testInvalidSecureRandomImplementation(Args args) {
        try (SslChannelBuilder channelBuilder = newClientChannelBuilder()) {
            args.sslClientConfigs.put(SslConfigs.SSL_SECURE_RANDOM_IMPLEMENTATION_CONFIG, "invalid");
            assertThrows(KafkaException.class, () -> channelBuilder.configure(args.sslClientConfigs));
        }
    }

    /**
     * Tests that channels cannot be created if truststore cannot be loaded
     */
    @ParameterizedTest
    @ArgumentsSource(SslTransportLayerArgumentsProvider.class)
    public void testInvalidTruststorePassword(Args args) {
        try (SslChannelBuilder channelBuilder = newClientChannelBuilder()) {
            args.sslClientConfigs.put(SslConfigs.SSL_TRUSTSTORE_PASSWORD_CONFIG, "invalid");
            assertThrows(KafkaException.class, () -> channelBuilder.configure(args.sslClientConfigs));
        }
    }

    /**
     * Tests that channels cannot be created if keystore cannot be loaded
     */
    @ParameterizedTest
    @ArgumentsSource(SslTransportLayerArgumentsProvider.class)
    public void testInvalidKeystorePassword(Args args) {
        try (SslChannelBuilder channelBuilder = newClientChannelBuilder()) {
            args.sslClientConfigs.put(SslConfigs.SSL_KEYSTORE_PASSWORD_CONFIG, "invalid");
            assertThrows(KafkaException.class, () -> channelBuilder.configure(args.sslClientConfigs));
        }
    }

    /**
     * Tests that client connections can be created to a server
     * if null truststore password is used
     */
    @ParameterizedTest
    @ArgumentsSource(SslTransportLayerArgumentsProvider.class)
    public void testNullTruststorePassword(Args args) throws Exception {
        args.sslClientConfigs.remove(SslConfigs.SSL_TRUSTSTORE_PASSWORD_CONFIG);
        args.sslServerConfigs.remove(SslConfigs.SSL_TRUSTSTORE_PASSWORD_CONFIG);

        verifySslConfigs(args);
    }

    /**
     * Tests that client connections cannot be created to a server
     * if key password is invalid
     */
    @ParameterizedTest
    @ArgumentsSource(SslTransportLayerArgumentsProvider.class)
    public void testInvalidKeyPassword(Args args) throws Exception {
        args.sslServerConfigs.put(SslConfigs.SSL_KEY_PASSWORD_CONFIG, new Password("invalid"));
        if (args.useInlinePem) {
            // We fail fast for PEM
            assertThrows(InvalidConfigurationException.class, () -> createEchoServer(args, SecurityProtocol.SSL));
            return;
        }
        verifySslConfigsWithHandshakeFailure(args);
    }

    /**
     * Tests that connection succeeds with the default TLS version.
     */
    @ParameterizedTest
    @ArgumentsSource(SslTransportLayerArgumentsProvider.class)
    public void testTlsDefaults(Args args) throws Exception {
        args.sslServerConfigs = args.serverCertStores.getTrustingConfig(args.clientCertStores);
        args.sslClientConfigs = args.clientCertStores.getTrustingConfig(args.serverCertStores);
        args.sslClientConfigs.put(SslConfigs.SSL_CIPHER_SUITES_CONFIG, List.of());
        assertEquals(SslConfigs.DEFAULT_SSL_PROTOCOL, args.sslServerConfigs.get(SslConfigs.SSL_PROTOCOL_CONFIG));
        assertEquals(SslConfigs.DEFAULT_SSL_PROTOCOL, args.sslClientConfigs.get(SslConfigs.SSL_PROTOCOL_CONFIG));

        server = createEchoServer(args, SecurityProtocol.SSL);
        createSelector(args.sslClientConfigs);

        InetSocketAddress addr = new InetSocketAddress("localhost", server.port());
        selector.connect("0", addr, BUFFER_SIZE, BUFFER_SIZE, NetworkTestUtils.CLIENT_INSTANCE_ID);

        NetworkTestUtils.checkClientConnection(selector, "0", 10, 100);
        server.verifyAuthenticationMetrics(1, 0);
        selector.close();
    }

    /** Checks connection failed using the specified {@code tlsVersion}. */
    private void checkAuthenticationFailed(Args args, String node, String tlsVersion) throws IOException {
        args.sslClientConfigs.put(SslConfigs.SSL_ENABLED_PROTOCOLS_CONFIG, Collections.singletonList(tlsVersion));
        createSelector(args.sslClientConfigs);
        InetSocketAddress addr = new InetSocketAddress("localhost", server.port());
        selector.connect(node, addr, BUFFER_SIZE, BUFFER_SIZE, NetworkTestUtils.CLIENT_INSTANCE_ID);

        NetworkTestUtils.waitForChannelClose(selector, node, ChannelState.State.AUTHENTICATION_FAILED);

        selector.close();
    }

    /**
     * Tests that connections cannot be made with unsupported TLS cipher suites
     */
    @ParameterizedTest
    @ArgumentsSource(SslTransportLayerArgumentsProvider.class)
    public void testUnsupportedCiphers(Args args) throws Exception {
        SSLContext context = SSLContext.getInstance(args.tlsProtocol);
        context.init(null, null, null);
        String[] cipherSuites = context.getDefaultSSLParameters().getCipherSuites();
        args.sslServerConfigs.put(SslConfigs.SSL_CIPHER_SUITES_CONFIG, Collections.singletonList(cipherSuites[0]));
        server = createEchoServer(args, SecurityProtocol.SSL);

        args.sslClientConfigs.put(SslConfigs.SSL_CIPHER_SUITES_CONFIG, Collections.singletonList(cipherSuites[1]));
        createSelector(args.sslClientConfigs);

        checkAuthenticationFailed(args, "1", args.tlsProtocol);
        server.verifyAuthenticationMetrics(0, 1);
    }

    @ParameterizedTest
    @ArgumentsSource(SslTransportLayerArgumentsProvider.class)
    public void testServerRequestMetrics(Args args) throws Exception {
        String node = "0";
        server = createEchoServer(args, SecurityProtocol.SSL);
        createSelector(args.sslClientConfigs, 16384, 16384, 16384);
        InetSocketAddress addr = new InetSocketAddress("localhost", server.port());
        selector.connect(node, addr, 102400, 102400, NetworkTestUtils.CLIENT_INSTANCE_ID);
        NetworkTestUtils.waitForChannelReady(selector, node);
        int messageSize = 1024 * 1024;
        String message = TestUtils.randomString(messageSize);
        selector.send(new NetworkSend(node, ByteBufferSend.sizePrefixed(ByteBuffer.wrap(message.getBytes()))));
        while (selector.completedReceives().isEmpty()) {
            selector.poll(100L);
        }
        int totalBytes = messageSize + 4; // including 4-byte size
        server.waitForMetric("incoming-byte", totalBytes);
        server.waitForMetric("outgoing-byte", totalBytes);
        server.waitForMetric("request", 1);
        server.waitForMetric("response", 1);
    }

    /**
     * selector.poll() should be able to fetch more data than netReadBuffer from the socket.
     */
    @ParameterizedTest
    @ArgumentsSource(SslTransportLayerArgumentsProvider.class)
    public void testSelectorPollReadSize(Args args) throws Exception {
        String node = "0";
        server = createEchoServer(args, SecurityProtocol.SSL);
        createSelector(args.sslClientConfigs, 16384, 16384, 16384);
        InetSocketAddress addr = new InetSocketAddress("localhost", server.port());
        selector.connect(node, addr, 102400, 102400, NetworkTestUtils.CLIENT_INSTANCE_ID);
        NetworkTestUtils.checkClientConnection(selector, node, 81920, 1);

        // Send a message of 80K. This is 5X as large as the socket buffer. It should take at least three selector.poll()
        // to read this message from socket if the SslTransportLayer.read() does not read all data from socket buffer.
        String message = TestUtils.randomString(81920);
        selector.send(new NetworkSend(node, ByteBufferSend.sizePrefixed(ByteBuffer.wrap(message.getBytes()))));

        // Send the message to echo server
        TestUtils.waitForCondition(() -> {
            try {
                selector.poll(100L);
            } catch (IOException e) {
                return false;
            }
            return !selector.completedSends().isEmpty();
        }, "Timed out waiting for message to be sent");

        // Wait for echo server to send the message back
        TestUtils.waitForCondition(() ->
            server.numSent() >= 2, "Timed out waiting for echo server to send message");

        // Read the message from socket with only one poll()
        selector.poll(1000L);

        Collection<NetworkReceive> receiveList = selector.completedReceives();
        assertEquals(1, receiveList.size());
        assertEquals(message, new String(Utils.toArray(receiveList.iterator().next().payload())));
    }

    /**
     * Tests handling of BUFFER_UNDERFLOW during unwrap when network read buffer is smaller than SSL session packet buffer size.
     */
    @ParameterizedTest
    @ArgumentsSource(SslTransportLayerArgumentsProvider.class)
    public void testNetReadBufferResize(Args args) throws Exception {
        String node = "0";
        server = createEchoServer(args, SecurityProtocol.SSL);
        createSelector(args.sslClientConfigs, 10, null, null);
        InetSocketAddress addr = new InetSocketAddress("localhost", server.port());
        selector.connect(node, addr, BUFFER_SIZE, BUFFER_SIZE, NetworkTestUtils.CLIENT_INSTANCE_ID);

        NetworkTestUtils.checkClientConnection(selector, node, 64000, 10);
    }

    /**
     * Tests handling of BUFFER_OVERFLOW during wrap when network write buffer is smaller than SSL session packet buffer size.
     */
    @ParameterizedTest
    @ArgumentsSource(SslTransportLayerArgumentsProvider.class)
    public void testNetWriteBufferResize(Args args) throws Exception {
        String node = "0";
        server = createEchoServer(args, SecurityProtocol.SSL);
        createSelector(args.sslClientConfigs, null, 10, null);
        InetSocketAddress addr = new InetSocketAddress("localhost", server.port());
        selector.connect(node, addr, BUFFER_SIZE, BUFFER_SIZE, NetworkTestUtils.CLIENT_INSTANCE_ID);

        NetworkTestUtils.checkClientConnection(selector, node, 64000, 10);
    }

    /**
     * Tests handling of BUFFER_OVERFLOW during unwrap when application read buffer is smaller than SSL session application buffer size.
     */
    @ParameterizedTest
    @ArgumentsSource(SslTransportLayerArgumentsProvider.class)
    public void testApplicationBufferResize(Args args) throws Exception {
        String node = "0";
        server = createEchoServer(args, SecurityProtocol.SSL);
        createSelector(args.sslClientConfigs, null, null, 10);
        InetSocketAddress addr = new InetSocketAddress("localhost", server.port());
        selector.connect(node, addr, BUFFER_SIZE, BUFFER_SIZE, NetworkTestUtils.CLIENT_INSTANCE_ID);

        NetworkTestUtils.checkClientConnection(selector, node, 64000, 10);
    }

    /**
     * Tests that time spent on the network thread is accumulated on each channel
     */
    @ParameterizedTest
    @ArgumentsSource(SslTransportLayerArgumentsProvider.class)
    public void testNetworkThreadTimeRecorded(Args args) throws Exception {
        ChannelBuilder channelBuilder = new SslChannelBuilder(ConnectionMode.CLIENT, null, false);
        channelBuilder.configure(args.sslClientConfigs);
        try (Selector selector = new Selector(NetworkReceive.UNLIMITED, Selector.NO_IDLE_TIMEOUT_MS, new Metrics(), Time.SYSTEM,
                "MetricGroup", new HashMap<>(), false, true, channelBuilder, MemoryPool.NONE, new LogContext())) {

            String node = "0";
            server = createEchoServer(args, SecurityProtocol.SSL);
            InetSocketAddress addr = new InetSocketAddress("localhost", server.port());
            selector.connect(node, addr, BUFFER_SIZE, BUFFER_SIZE, NetworkTestUtils.CLIENT_INSTANCE_ID);

            String message = TestUtils.randomString(1024 * 1024);
            NetworkTestUtils.waitForChannelReady(selector, node);
            final KafkaChannel channel = selector.channel(node);
            assertTrue(channel.getAndResetNetworkThreadTimeNanos() > 0, "SSL handshake time not recorded");
            assertEquals(0, channel.getAndResetNetworkThreadTimeNanos(), "Time not reset");

            selector.mute(node);
            selector.send(new NetworkSend(node, ByteBufferSend.sizePrefixed(ByteBuffer.wrap(message.getBytes()))));
            while (selector.completedSends().isEmpty()) {
                selector.poll(100L);
            }
            long sendTimeNanos = channel.getAndResetNetworkThreadTimeNanos();
            assertTrue(sendTimeNanos > 0, "Send time not recorded: " + sendTimeNanos);
            assertEquals(0, channel.getAndResetNetworkThreadTimeNanos(), "Time not reset");
            assertFalse(channel.hasBytesBuffered(), "Unexpected bytes buffered");
            assertEquals(0, selector.completedReceives().size());

            selector.unmute(node);
            // Wait for echo server to send the message back
            TestUtils.waitForCondition(() -> {
                try {
                    selector.poll(100L);
                } catch (IOException e) {
                    return false;
                }
                return !selector.completedReceives().isEmpty();
            }, "Timed out waiting for a message to receive from echo server");

            long receiveTimeNanos = channel.getAndResetNetworkThreadTimeNanos();
            assertTrue(receiveTimeNanos > 0, "Receive time not recorded: " + receiveTimeNanos);
        }
    }

    /**
     * Tests that IOExceptions from read during SSL handshake are not treated as authentication failures.
     */
    @ParameterizedTest
    @ArgumentsSource(SslTransportLayerArgumentsProvider.class)
    public void testIOExceptionsDuringHandshakeRead(Args args) throws Exception {
        server = createEchoServer(args, SecurityProtocol.SSL);
        testIOExceptionsDuringHandshake(args, FailureAction.THROW_IO_EXCEPTION, FailureAction.NO_OP);
    }

    /**
     * Tests that IOExceptions from write during SSL handshake are not treated as authentication failures.
     */
    @ParameterizedTest
    @ArgumentsSource(SslTransportLayerArgumentsProvider.class)
    public void testIOExceptionsDuringHandshakeWrite(Args args) throws Exception {
        server = createEchoServer(args, SecurityProtocol.SSL);
        testIOExceptionsDuringHandshake(args, FailureAction.NO_OP, FailureAction.THROW_IO_EXCEPTION);
    }

    /**
     * Tests that if the remote end closes connection ungracefully  during SSL handshake while reading data,
     * the disconnection is not treated as an authentication failure.
     */
    @ParameterizedTest
    @ArgumentsSource(SslTransportLayerArgumentsProvider.class)
    public void testUngracefulRemoteCloseDuringHandshakeRead(Args args) throws Exception {
        server = createEchoServer(args, SecurityProtocol.SSL);
        testIOExceptionsDuringHandshake(args, server::closeSocketChannels, FailureAction.NO_OP);
    }

    /**
     * Tests that if the remote end closes connection ungracefully during SSL handshake while writing data,
     * the disconnection is not treated as an authentication failure.
     */
    @ParameterizedTest
    @ArgumentsSource(SslTransportLayerArgumentsProvider.class)
    public void testUngracefulRemoteCloseDuringHandshakeWrite(Args args) throws Exception {
        server = createEchoServer(args, SecurityProtocol.SSL);
        testIOExceptionsDuringHandshake(args, FailureAction.NO_OP, server::closeSocketChannels);
    }

    /**
     * Tests that if the remote end closes the connection during SSL handshake while reading data,
     * the disconnection is not treated as an authentication failure.
     */
    @ParameterizedTest
    @ArgumentsSource(SslTransportLayerArgumentsProvider.class)
    public void testGracefulRemoteCloseDuringHandshakeRead(Args args) throws Exception {
        server = createEchoServer(args, SecurityProtocol.SSL);
        testIOExceptionsDuringHandshake(args, FailureAction.NO_OP, server::closeKafkaChannels);
    }

    /**
     * Tests that if the remote end closes the connection during SSL handshake while writing data,
     * the disconnection is not treated as an authentication failure.
     */
    @ParameterizedTest
    @ArgumentsSource(SslTransportLayerArgumentsProvider.class)
    public void testGracefulRemoteCloseDuringHandshakeWrite(Args args) throws Exception {
        server = createEchoServer(args, SecurityProtocol.SSL);
        testIOExceptionsDuringHandshake(args, server::closeKafkaChannels, FailureAction.NO_OP);
    }

    private void testIOExceptionsDuringHandshake(Args args,
                                                 FailureAction readFailureAction,
                                                 FailureAction flushFailureAction) throws Exception {
        TestSslChannelBuilder channelBuilder = new TestSslChannelBuilder(ConnectionMode.CLIENT);
        boolean done = false;
        for (int i = 1; i <= 100; i++) {
            String node = String.valueOf(i);

            channelBuilder.readFailureAction = readFailureAction;
            channelBuilder.flushFailureAction = flushFailureAction;
            channelBuilder.failureIndex = i;
            channelBuilder.configure(args.sslClientConfigs);
            this.selector = new Selector(10000, new Metrics(), TIME, "MetricGroup", channelBuilder, new LogContext());

            InetSocketAddress addr = new InetSocketAddress("localhost", server.port());
            selector.connect(node, addr, BUFFER_SIZE, BUFFER_SIZE, NetworkTestUtils.CLIENT_INSTANCE_ID);
            for (int j = 0; j < 30; j++) {
                selector.poll(1000L);
                KafkaChannel channel = selector.channel(node);
                if (channel != null && channel.ready()) {
                    done = true;
                    break;
                }
                if (selector.disconnected().containsKey(node)) {
                    ChannelState.State state = selector.disconnected().get(node).state();
                    assertTrue(state == ChannelState.State.AUTHENTICATE || state == ChannelState.State.READY,
                        "Unexpected channel state " + state);
                    break;
                }
            }
            KafkaChannel channel = selector.channel(node);
            if (channel != null)
                assertTrue(channel.ready(), "Channel not ready or disconnected:" + channel.state().state());
            selector.close();
        }
        assertTrue(done, "Too many invocations of read/write during SslTransportLayer.handshake()");
    }

    /**
     * Tests that handshake failures are propagated only after writes complete, even when
     * there are delays in writes to ensure that clients see an authentication exception
     * rather than a connection failure.
     */
    @ParameterizedTest
    @ArgumentsSource(SslTransportLayerArgumentsProvider.class)
    public void testPeerNotifiedOfHandshakeFailure(Args args) throws Exception {
        args.sslServerConfigs = args.serverCertStores.getUntrustingConfig();
        args.sslServerConfigs.putAll(args.sslConfigOverrides);
        args.sslServerConfigs.put(BrokerSecurityConfigs.SSL_CLIENT_AUTH_CONFIG, "required");

        // Test without delay and a couple of delay counts to ensure delay applies to handshake failure
        for (int i = 0; i < 3; i++) {
            String node = String.valueOf(i);
            TestSslChannelBuilder serverChannelBuilder = new TestSslChannelBuilder(ConnectionMode.SERVER);
            serverChannelBuilder.configure(args.sslServerConfigs);
            serverChannelBuilder.flushDelayCount = i;
            server = new NioEchoServer(ListenerName.forSecurityProtocol(SecurityProtocol.SSL),
                    SecurityProtocol.SSL, new TestSecurityConfig(args.sslServerConfigs),
                    "localhost", serverChannelBuilder, null, TIME);
            server.start();
            createSelector(args.sslClientConfigs);
            InetSocketAddress addr = new InetSocketAddress("localhost", server.port());
            selector.connect(node, addr, BUFFER_SIZE, BUFFER_SIZE, NetworkTestUtils.CLIENT_INSTANCE_ID);

            NetworkTestUtils.waitForChannelClose(selector, node, ChannelState.State.AUTHENTICATION_FAILED);
            server.close();
            selector.close();
            serverChannelBuilder.close();
        }
    }

    @ParameterizedTest
    @ArgumentsSource(SslTransportLayerArgumentsProvider.class)
    public void testPeerNotifiedOfHandshakeFailureWithClientSideDelay(Args args) throws Exception {
        args.sslServerConfigs.put(BrokerSecurityConfigs.SSL_CLIENT_AUTH_CONFIG, "required");
        CertStores.KEYSTORE_PROPS.forEach(args.sslClientConfigs::remove);
        verifySslConfigsWithHandshakeFailure(args, 1);
    }

    @ParameterizedTest
    @ArgumentsSource(SslTransportLayerArgumentsProvider.class)
    public void testCloseSsl(Args args) throws Exception {
        testClose(args, SecurityProtocol.SSL, newClientChannelBuilder());
    }

    @ParameterizedTest
    @ArgumentsSource(SslTransportLayerArgumentsProvider.class)
    public void testClosePlaintext(Args args) throws Exception {
        testClose(args, SecurityProtocol.PLAINTEXT, new PlaintextChannelBuilder(null));
    }

    private SslChannelBuilder newClientChannelBuilder() {
        return new SslChannelBuilder(ConnectionMode.CLIENT, null, false);
    }

    private void testClose(Args args, SecurityProtocol securityProtocol, ChannelBuilder clientChannelBuilder) throws Exception {
        String node = "0";
        server = createEchoServer(args, securityProtocol);
        clientChannelBuilder.configure(args.sslClientConfigs);
        this.selector = new Selector(5000, new Metrics(), TIME, "MetricGroup", clientChannelBuilder, new LogContext());
        InetSocketAddress addr = new InetSocketAddress("localhost", server.port());
        selector.connect(node, addr, BUFFER_SIZE, BUFFER_SIZE, NetworkTestUtils.CLIENT_INSTANCE_ID);

        NetworkTestUtils.waitForChannelReady(selector, node);
        // `waitForChannelReady` waits for client-side channel to be ready. This is sufficient for other tests
        // operating on the client-side channel. But here, we are muting the server-side channel below, so we
        // need to wait for the server-side channel to be ready as well.
        TestUtils.waitForCondition(() -> server.selector().channels().stream().allMatch(KafkaChannel::ready),
                "Channel not ready");

        final ByteArrayOutputStream bytesOut = new ByteArrayOutputStream();
        server.outputChannel(Channels.newChannel(bytesOut));
        server.selector().muteAll();
        byte[] message = TestUtils.randomString(100).getBytes();
        int count = 20;
        final int totalSendSize = count * (message.length + 4);
        for (int i = 0; i < count; i++) {
            selector.send(new NetworkSend(node, ByteBufferSend.sizePrefixed(ByteBuffer.wrap(message))));
            do {
                selector.poll(0L);
            } while (selector.completedSends().isEmpty());
        }
        server.selector().unmuteAll();
        selector.close(node);
        TestUtils.waitForCondition(() ->
            bytesOut.toByteArray().length == totalSendSize, 5000, "All requests sent were not processed");
    }

    /**
     * Verifies that inter-broker listener with validation of truststore against keystore works
     * with configs including mutual authentication and hostname verification.
     */
    @ParameterizedTest
    @ArgumentsSource(SslTransportLayerArgumentsProvider.class)
    public void testInterBrokerSslConfigValidation(Args args) throws Exception {
        SecurityProtocol securityProtocol = SecurityProtocol.SSL;
        args.sslServerConfigs.put(BrokerSecurityConfigs.SSL_CLIENT_AUTH_CONFIG, "required");
        args.sslServerConfigs.put(SslConfigs.SSL_ENDPOINT_IDENTIFICATION_ALGORITHM_CONFIG, "HTTPS");
        args.sslServerConfigs.putAll(args.serverCertStores.keyStoreProps());
        args.sslServerConfigs.putAll(args.serverCertStores.trustStoreProps());
        args.sslClientConfigs.putAll(args.serverCertStores.keyStoreProps());
        args.sslClientConfigs.putAll(args.serverCertStores.trustStoreProps());
        TestSecurityConfig config = new TestSecurityConfig(args.sslServerConfigs);
        ListenerName listenerName = ListenerName.forSecurityProtocol(securityProtocol);
        ChannelBuilder serverChannelBuilder = ChannelBuilders.serverChannelBuilder(listenerName,
            true, securityProtocol, config, null, null, TIME, new LogContext(),
            defaultApiVersionsSupplier(), true);
        server = new NioEchoServer(listenerName, securityProtocol, config,
                "localhost", serverChannelBuilder, null, TIME);
        server.start();

        this.selector = createSelector(args.sslClientConfigs, null, null, null);
        InetSocketAddress addr = new InetSocketAddress("localhost", server.port());
        selector.connect("0", addr, BUFFER_SIZE, BUFFER_SIZE, NetworkTestUtils.CLIENT_INSTANCE_ID);
        NetworkTestUtils.checkClientConnection(selector, "0", 100, 10);
    }

    /**
     * Verifies that inter-broker listener with validation of truststore against keystore
     * fails if certs from keystore are not trusted.
     */
    @ParameterizedTest
    @ArgumentsSource(SslTransportLayerArgumentsProvider.class)
    public void testInterBrokerSslConfigValidationFailure(Args args) {
        SecurityProtocol securityProtocol = SecurityProtocol.SSL;
        args.sslServerConfigs.put(BrokerSecurityConfigs.SSL_CLIENT_AUTH_CONFIG, "required");
        TestSecurityConfig config = new TestSecurityConfig(args.sslServerConfigs);
        ListenerName listenerName = ListenerName.forSecurityProtocol(securityProtocol);
        assertThrows(KafkaException.class, () -> ChannelBuilders.serverChannelBuilder(
            listenerName, true, securityProtocol, config,
            null, null, TIME, new LogContext(), defaultApiVersionsSupplier(), true));
    }

    /**
     * Tests reconfiguration of server keystore. Verifies that existing connections continue
     * to work with old keystore and new connections work with new keystore.
     */
    @ParameterizedTest
    @ArgumentsSource(SslTransportLayerArgumentsProvider.class)
    public void testServerKeystoreDynamicUpdate(Args args) throws Exception {
        SecurityProtocol securityProtocol = SecurityProtocol.SSL;
        TestSecurityConfig config = new TestSecurityConfig(args.sslServerConfigs);
        ListenerName listenerName = ListenerName.forSecurityProtocol(securityProtocol);
        ChannelBuilder serverChannelBuilder = ChannelBuilders.serverChannelBuilder(listenerName,
            false, securityProtocol, config, null, null, TIME, new LogContext(),
            defaultApiVersionsSupplier(), true);
        server = new NioEchoServer(listenerName, securityProtocol, config,
                "localhost", serverChannelBuilder, null, TIME);
        server.start();
        InetSocketAddress addr = new InetSocketAddress("localhost", server.port());

        // Verify that client with matching truststore can authenticate, send and receive
        String oldNode = "0";
        Selector oldClientSelector = createSelector(args.sslClientConfigs);
        // take responsibility for closing oldClientSelector, so that we can keep it alive concurrent with the new one.
        this.selector = null;
        oldClientSelector.connect(oldNode, addr, BUFFER_SIZE, BUFFER_SIZE, NetworkTestUtils.CLIENT_INSTANCE_ID);
        NetworkTestUtils.checkClientConnection(oldClientSelector, oldNode, 100, 10);

        CertStores newServerCertStores = certBuilder(true, "server", args.useInlinePem).addHostName("localhost").build();
        Map<String, Object> newKeystoreConfigs = newServerCertStores.keyStoreProps();
        assertInstanceOf(ListenerReconfigurable.class, serverChannelBuilder, "SslChannelBuilder not reconfigurable");
        ListenerReconfigurable reconfigurableBuilder = (ListenerReconfigurable) serverChannelBuilder;
        assertEquals(listenerName, reconfigurableBuilder.listenerName());
        reconfigurableBuilder.validateReconfiguration(newKeystoreConfigs);
        reconfigurableBuilder.reconfigure(newKeystoreConfigs);

        // Verify that new client with old truststore fails
        oldClientSelector.connect("1", addr, BUFFER_SIZE, BUFFER_SIZE, NetworkTestUtils.CLIENT_INSTANCE_ID);
        NetworkTestUtils.waitForChannelClose(oldClientSelector, "1", ChannelState.State.AUTHENTICATION_FAILED);

        // Verify that new client with new truststore can authenticate, send and receive
        args.sslClientConfigs = args.getTrustingConfig(args.clientCertStores, newServerCertStores);
        Selector newClientSelector = createSelector(args.sslClientConfigs);
        newClientSelector.connect("2", addr, BUFFER_SIZE, BUFFER_SIZE, NetworkTestUtils.CLIENT_INSTANCE_ID);
        NetworkTestUtils.checkClientConnection(newClientSelector, "2", 100, 10);

        // Verify that old client continues to work
        NetworkTestUtils.checkClientConnection(oldClientSelector, oldNode, 100, 10);

        CertStores invalidCertStores = certBuilder(true, "server", args.useInlinePem).addHostName("127.0.0.1").build();
        Map<String, Object>  invalidConfigs = args.getTrustingConfig(invalidCertStores, args.clientCertStores);
        verifyInvalidReconfigure(reconfigurableBuilder, invalidConfigs);

        Map<String, Object>  missingStoreConfigs = new HashMap<>();
        missingStoreConfigs.put(SslConfigs.SSL_KEYSTORE_TYPE_CONFIG, "PKCS12");
        missingStoreConfigs.put(SslConfigs.SSL_KEYSTORE_LOCATION_CONFIG, "some.keystore.path");
        missingStoreConfigs.put(SslConfigs.SSL_KEYSTORE_PASSWORD_CONFIG, new Password("some.keystore.password"));
        missingStoreConfigs.put(SslConfigs.SSL_KEY_PASSWORD_CONFIG, new Password("some.key.password"));
        verifyInvalidReconfigure(reconfigurableBuilder, missingStoreConfigs);

        // Verify that new connections continue to work with the server with previously configured keystore after failed reconfiguration
        newClientSelector.connect("3", addr, BUFFER_SIZE, BUFFER_SIZE, NetworkTestUtils.CLIENT_INSTANCE_ID);
        NetworkTestUtils.checkClientConnection(newClientSelector, "3", 100, 10);
        // manually stop the oldClientSelector because the test harness doesn't manage it.
        oldClientSelector.close();
    }

    @ParameterizedTest
    @ArgumentsSource(SslTransportLayerArgumentsProvider.class)
    public void testServerKeystoreDynamicUpdateWithNewSubjectAltName(Args args) throws Exception {
        SecurityProtocol securityProtocol = SecurityProtocol.SSL;
        TestSecurityConfig config = new TestSecurityConfig(args.sslServerConfigs);
        ListenerName listenerName = ListenerName.forSecurityProtocol(securityProtocol);
        ChannelBuilder serverChannelBuilder = ChannelBuilders.serverChannelBuilder(listenerName,
            false, securityProtocol, config, null, null, TIME, new LogContext(),
            defaultApiVersionsSupplier(), true);
        server = new NioEchoServer(listenerName, securityProtocol, config,
            "localhost", serverChannelBuilder, null, TIME);
        server.start();
        InetSocketAddress addr = new InetSocketAddress("localhost", server.port());

        Selector selector = createSelector(args.sslClientConfigs);
        String node1 = "1";
        selector.connect(node1, addr, BUFFER_SIZE, BUFFER_SIZE, NetworkTestUtils.CLIENT_INSTANCE_ID);
        NetworkTestUtils.checkClientConnection(selector, node1, 100, 10);
        selector.close();

        TestSslUtils.CertificateBuilder certBuilder = new TestSslUtils.CertificateBuilder().sanDnsNames("localhost", "*.example.com");
        String truststorePath = (String) args.sslClientConfigs.get(SslConfigs.SSL_TRUSTSTORE_LOCATION_CONFIG);
        File truststoreFile = truststorePath != null ? new File(truststorePath) : null;
        TestSslUtils.SslConfigsBuilder builder = new TestSslUtils.SslConfigsBuilder(ConnectionMode.SERVER)
                .useClientCert(false)
                .certAlias("server")
                .cn("server")
                .certBuilder(certBuilder)
                .createNewTrustStore(truststoreFile)
                .usePem(args.useInlinePem);
        Map<String, Object> newConfigs = builder.build();
        Map<String, Object> newKeystoreConfigs = new HashMap<>();
        for (String propName : CertStores.KEYSTORE_PROPS) {
            newKeystoreConfigs.put(propName, newConfigs.get(propName));
        }
        ListenerReconfigurable reconfigurableBuilder = (ListenerReconfigurable) serverChannelBuilder;
        reconfigurableBuilder.validateReconfiguration(newKeystoreConfigs);
        reconfigurableBuilder.reconfigure(newKeystoreConfigs);

        for (String propName : CertStores.TRUSTSTORE_PROPS) {
            args.sslClientConfigs.put(propName, newConfigs.get(propName));
        }
        selector = createSelector(args.sslClientConfigs);
        String node2 = "2";
        selector.connect(node2, addr, BUFFER_SIZE, BUFFER_SIZE, NetworkTestUtils.CLIENT_INSTANCE_ID);
        NetworkTestUtils.checkClientConnection(selector, node2, 100, 10);

        TestSslUtils.CertificateBuilder invalidBuilder = new TestSslUtils.CertificateBuilder().sanDnsNames("localhost");
        if (!args.useInlinePem)
            builder.useExistingTrustStore(truststoreFile);
        Map<String, Object> invalidConfig = builder.certBuilder(invalidBuilder).build();
        Map<String, Object> invalidKeystoreConfigs = new HashMap<>();
        for (String propName : CertStores.KEYSTORE_PROPS) {
            invalidKeystoreConfigs.put(propName, invalidConfig.get(propName));
        }
        verifyInvalidReconfigure(reconfigurableBuilder, invalidKeystoreConfigs);
        String node3 = "3";
        selector.connect(node3, addr, BUFFER_SIZE, BUFFER_SIZE, NetworkTestUtils.CLIENT_INSTANCE_ID);
        NetworkTestUtils.checkClientConnection(selector, node3, 100, 10);
    }

    /**
     * Tests reconfiguration of server truststore. Verifies that existing connections continue
     * to work with old truststore and new connections work with new truststore.
     */
    @ParameterizedTest
    @ArgumentsSource(SslTransportLayerArgumentsProvider.class)
    public void testServerTruststoreDynamicUpdate(Args args) throws Exception {
        SecurityProtocol securityProtocol = SecurityProtocol.SSL;
        args.sslServerConfigs.put(BrokerSecurityConfigs.SSL_CLIENT_AUTH_CONFIG, "required");
        TestSecurityConfig config = new TestSecurityConfig(args.sslServerConfigs);
        ListenerName listenerName = ListenerName.forSecurityProtocol(securityProtocol);
        ChannelBuilder serverChannelBuilder = ChannelBuilders.serverChannelBuilder(listenerName,
            false, securityProtocol, config, null, null, TIME, new LogContext(),
            defaultApiVersionsSupplier(), true);
        server = new NioEchoServer(listenerName, securityProtocol, config,
                "localhost", serverChannelBuilder, null, TIME);
        server.start();
        InetSocketAddress addr = new InetSocketAddress("localhost", server.port());

        // Verify that client with matching keystore can authenticate, send and receive
        String oldNode = "0";
        Selector oldClientSelector = createSelector(args.sslClientConfigs);
        // take responsibility for closing oldClientSelector, so that we can keep it alive concurrent with the new one.
        this.selector = null;
        oldClientSelector.connect(oldNode, addr, BUFFER_SIZE, BUFFER_SIZE, NetworkTestUtils.CLIENT_INSTANCE_ID);
        NetworkTestUtils.checkClientConnection(oldClientSelector, oldNode, 100, 10);

        CertStores newClientCertStores = certBuilder(true, "client", args.useInlinePem).addHostName("localhost").build();
        args.sslClientConfigs = args.getTrustingConfig(newClientCertStores, args.serverCertStores);
        Map<String, Object> newTruststoreConfigs = newClientCertStores.trustStoreProps();
        assertInstanceOf(ListenerReconfigurable.class, serverChannelBuilder, "SslChannelBuilder not reconfigurable");
        ListenerReconfigurable reconfigurableBuilder = (ListenerReconfigurable) serverChannelBuilder;
        assertEquals(listenerName, reconfigurableBuilder.listenerName());
        reconfigurableBuilder.validateReconfiguration(newTruststoreConfigs);
        reconfigurableBuilder.reconfigure(newTruststoreConfigs);

        // Verify that new client with old truststore fails
        oldClientSelector.connect("1", addr, BUFFER_SIZE, BUFFER_SIZE, NetworkTestUtils.CLIENT_INSTANCE_ID);
        NetworkTestUtils.waitForChannelClose(oldClientSelector, "1", ChannelState.State.AUTHENTICATION_FAILED);

        // Verify that new client with new truststore can authenticate, send and receive
        Selector newClientSelector = createSelector(args.sslClientConfigs);
        newClientSelector.connect("2", addr, BUFFER_SIZE, BUFFER_SIZE, NetworkTestUtils.CLIENT_INSTANCE_ID);
        NetworkTestUtils.checkClientConnection(newClientSelector, "2", 100, 10);

        // Verify that old client continues to work
        NetworkTestUtils.checkClientConnection(oldClientSelector, oldNode, 100, 10);

        Map<String, Object>  invalidConfigs = new HashMap<>(newTruststoreConfigs);
        invalidConfigs.put(SslConfigs.SSL_TRUSTSTORE_TYPE_CONFIG, "INVALID_TYPE");
        verifyInvalidReconfigure(reconfigurableBuilder, invalidConfigs);

        Map<String, Object>  missingStoreConfigs = new HashMap<>();
        missingStoreConfigs.put(SslConfigs.SSL_TRUSTSTORE_TYPE_CONFIG, "PKCS12");
        missingStoreConfigs.put(SslConfigs.SSL_TRUSTSTORE_LOCATION_CONFIG, "some.truststore.path");
        missingStoreConfigs.put(SslConfigs.SSL_TRUSTSTORE_PASSWORD_CONFIG, new Password("some.truststore.password"));
        verifyInvalidReconfigure(reconfigurableBuilder, missingStoreConfigs);

        // Verify that new connections continue to work with the server with previously configured keystore after failed reconfiguration
        newClientSelector.connect("3", addr, BUFFER_SIZE, BUFFER_SIZE, NetworkTestUtils.CLIENT_INSTANCE_ID);
        NetworkTestUtils.checkClientConnection(newClientSelector, "3", 100, 10);
        // manually stop the oldClientSelector because the test harness doesn't manage it.
        oldClientSelector.close();
    }

    /**
     * Tests if client can plugin customize ssl.engine.factory
     */
    @ParameterizedTest
    @ArgumentsSource(SslTransportLayerArgumentsProvider.class)
    public void testCustomClientSslEngineFactory(Args args) throws Exception {
        args.sslClientConfigs.put(SslConfigs.SSL_ENGINE_FACTORY_CLASS_CONFIG, TestSslUtils.TestSslEngineFactory.class);
        verifySslConfigs(args);
    }

    /**
     * Tests if server can plugin customize ssl.engine.factory
     */
    @ParameterizedTest
    @ArgumentsSource(SslTransportLayerArgumentsProvider.class)
    public void testCustomServerSslEngineFactory(Args args) throws Exception {
        args.sslServerConfigs.put(SslConfigs.SSL_ENGINE_FACTORY_CLASS_CONFIG, TestSslUtils.TestSslEngineFactory.class);
        verifySslConfigs(args);
    }

    /**
     * Tests if client and server both can plugin customize ssl.engine.factory and talk to each other!
     */
    @ParameterizedTest
    @ArgumentsSource(SslTransportLayerArgumentsProvider.class)
    public void testCustomClientAndServerSslEngineFactory(Args args) throws Exception {
        args.sslClientConfigs.put(SslConfigs.SSL_ENGINE_FACTORY_CLASS_CONFIG, TestSslUtils.TestSslEngineFactory.class);
        args.sslServerConfigs.put(SslConfigs.SSL_ENGINE_FACTORY_CLASS_CONFIG, TestSslUtils.TestSslEngineFactory.class);
        verifySslConfigs(args);
    }

    /**
     * Tests invalid ssl.engine.factory plugin class
     */
    @ParameterizedTest
    @ArgumentsSource(SslTransportLayerArgumentsProvider.class)
    public void testInvalidSslEngineFactory(Args args) {
        args.sslClientConfigs.put(SslConfigs.SSL_ENGINE_FACTORY_CLASS_CONFIG, String.class);
        assertThrows(KafkaException.class, () -> createSelector(args.sslClientConfigs));
    }

    /**
     * A failed read of the file being transferred is thrown as a FileReadException at the position of the read, even
     * after part of the transfer was sent, and must not leave the previous read in the buffer to be sent as the
     * contents of the failed position.
     */
    @ParameterizedTest
    @ArgumentsSource(SslTransportLayerArgumentsProvider.class)
    public void testTransferFromDoesNotSendStaleBytesAfterFailedRead(Args args) throws Exception {
        ByteArrayOutputStream sent = new ByteArrayOutputStream();
        SslTransportLayer layer = connectRecordingWrites(args, sent);
        IOException readFailure = new IOException("Input/output error");
        FileChannel fileChannel = fileChannelReadableUpTo(TRANSFER_SIZE, () -> {
            throw readFailure;
        });

        // The readable part is sent, then the read of the next part fails
        FileReadException thrown = assertThrows(FileReadException.class,
            () -> layer.transferFrom(fileChannel, 0, 3 * TRANSFER_SIZE));
        assertEquals(TRANSFER_SIZE, thrown.position());
        assertSame(readFailure, thrown.getCause());
        assertArrayEquals(fileContents(TRANSFER_SIZE), sent.toByteArray());
        // A transfer from the unreadable position must fail as well instead of sending what was read before
        thrown = assertThrows(FileReadException.class,
            () -> layer.transferFrom(fileChannel, TRANSFER_SIZE, 2 * TRANSFER_SIZE));
        assertEquals(TRANSFER_SIZE, thrown.position());
        assertArrayEquals(fileContents(TRANSFER_SIZE), sent.toByteArray());
    }

    /**
     * Failing to get the size of the file counts as failing to read it.
     */
    @ParameterizedTest
    @ArgumentsSource(SslTransportLayerArgumentsProvider.class)
    public void testTransferFromThrowsFileReadExceptionWhenSizeFails(Args args) throws Exception {
        ByteArrayOutputStream sent = new ByteArrayOutputStream();
        SslTransportLayer layer = connectRecordingWrites(args, sent);
        FileChannel fileChannel = fileChannelReadableUpTo(TRANSFER_SIZE, () -> -1);
        IOException sizeFailure = new IOException("Input/output error");
        when(fileChannel.size()).thenThrow(sizeFailure);

        FileReadException thrown = assertThrows(FileReadException.class,
            () -> layer.transferFrom(fileChannel, TRANSFER_SIZE, TRANSFER_SIZE));
        assertEquals(TRANSFER_SIZE, thrown.position());
        assertSame(sizeFailure, thrown.getCause());
        assertEquals(0, sent.size());
    }

    /**
     * A file channel closed during the transfer, for instance by a deletion, says nothing about the medium, so it is
     * not a failed read.
     */
    @ParameterizedTest
    @ArgumentsSource(SslTransportLayerArgumentsProvider.class)
    public void testTransferFromThrowsClosedFileChannelAsIs(Args args) throws Exception {
        ByteArrayOutputStream sent = new ByteArrayOutputStream();
        SslTransportLayer layer = connectRecordingWrites(args, sent);
        ClosedChannelException closed = new AsynchronousCloseException();
        FileChannel closedBeforeSize = fileChannelReadableUpTo(TRANSFER_SIZE, () -> -1);
        when(closedBeforeSize.size()).thenThrow(closed);
        FileChannel closedDuringRead = fileChannelReadableUpTo(TRANSFER_SIZE, () -> {
            throw closed;
        });

        assertSame(closed, assertThrows(IOException.class,
            () -> layer.transferFrom(closedBeforeSize, 0, TRANSFER_SIZE)));
        assertEquals(0, sent.size());
        assertSame(closed, assertThrows(IOException.class,
            () -> layer.transferFrom(closedDuringRead, 0, 3 * TRANSFER_SIZE)));
        assertArrayEquals(fileContents(TRANSFER_SIZE), sent.toByteArray());
    }

    /**
     * A failed write to the network channel is not a failed read, though it follows a read of the file.
     */
    @ParameterizedTest
    @ArgumentsSource(SslTransportLayerArgumentsProvider.class)
    public void testTransferFromDoesNotReportFailedWriteAsFailedRead(Args args) throws Exception {
        IOException writeFailure = new IOException("Broken pipe");
        SslTransportLayer layer = connectAndThenWrite(args, src -> {
            throw writeFailure;
        });
        FileChannel fileChannel = fileChannelReadableUpTo(TRANSFER_SIZE, () -> -1);

        assertSame(writeFailure, assertThrows(IOException.class,
            () -> layer.transferFrom(fileChannel, 0, TRANSFER_SIZE)));
        verify(fileChannel).read(any(ByteBuffer.class), eq(0L));
    }

    /**
     * Nor must the previous read be sent when the file ends early, for instance because it was truncated during the
     * transfer: that throws nothing.
     */
    @ParameterizedTest
    @ArgumentsSource(SslTransportLayerArgumentsProvider.class)
    public void testTransferFromDoesNotSendStaleBytesAtEndOfFile(Args args) throws Exception {
        ByteArrayOutputStream sent = new ByteArrayOutputStream();
        SslTransportLayer layer = connectRecordingWrites(args, sent);
        FileChannel fileChannel = fileChannelReadableUpTo(TRANSFER_SIZE, () -> -1);

        assertEquals(TRANSFER_SIZE, layer.transferFrom(fileChannel, 0, 3 * TRANSFER_SIZE));
        assertArrayEquals(fileContents(TRANSFER_SIZE), sent.toByteArray());
        assertEquals(0, layer.transferFrom(fileChannel, TRANSFER_SIZE, 2 * TRANSFER_SIZE));
        assertArrayEquals(fileContents(TRANSFER_SIZE), sent.toByteArray());
    }

    /**
     * The parts of a send, buffers and pieces of a file in turn like in a fetch response, are sent in their order,
     * and small ones share one TLS record.
     */
    @ParameterizedTest
    @ArgumentsSource(SslTransportLayerArgumentsProvider.class)
    public void testWriteBatchWithFileParts(Args args) throws Exception {
        String node = "0";
        server = createEchoServer(args, SecurityProtocol.SSL);
        AtomicReference<SSLEngine> engine = new AtomicReference<>();
        AtomicReference<SslTransportLayer> transportLayer = new AtomicReference<>();
        TestSslChannelBuilder channelBuilder = new TestSslChannelBuilder(ConnectionMode.CLIENT) {
            @Override
            protected TestSslTransportLayer newTransportLayer(String id, SelectionKey key, SSLEngine sslEngine) {
                engine.set(spy(sslEngine));
                TestSslTransportLayer layer = new TestSslTransportLayer(id, key, engine.get());
                transportLayer.set(layer);
                return layer;
            }
        };
        channelBuilder.configure(args.sslClientConfigs);
        selector = new Selector(5000, new Metrics(), TIME, "MetricGroup", channelBuilder, new LogContext());
        selector.connect(node, new InetSocketAddress("localhost", server.port()), BUFFER_SIZE, BUFFER_SIZE, NetworkTestUtils.CLIENT_INSTANCE_ID);
        NetworkTestUtils.checkClientConnection(selector, node, 100, 10);
        FileChannel fileChannel = fileChannelReadableUpTo(3 * TRANSFER_SIZE, () -> -1);

        clearInvocations(engine.get());
        assertEchoOfParts(transportLayer.get(), fileChannel, 3, 50, 100);
        verify(engine.get(), times(1)).wrap(any(ByteBuffer[].class), anyInt(), anyInt(), any(ByteBuffer.class));

        // more than the file channel buffer holds, in parts that do not end where a TLS record ends
        assertEchoOfParts(transportLayer.get(), fileChannel, 4, 50, 20000);
    }

    /**
     * Writes parts to the transport layer in write batches, like a channel writes a send, and expects them back from
     * the echo server. A part is a buffer filled with the number of the part and then the next fileSize bytes of the
     * file. The first buffer starts with the size of all parts.
     */
    private void assertEchoOfParts(SslTransportLayer layer, FileChannel fileChannel, int parts, int bufferSize, int fileSize) throws IOException {
        ByteBuffer expected = ByteBuffer.allocate(parts * (bufferSize + fileSize));
        List<ByteBuffer> buffers = new ArrayList<>();
        for (int i = 0; i < parts; i++) {
            ByteBuffer buffer = ByteBuffer.allocate(bufferSize + (i == 0 ? 4 : 0));
            if (i == 0)
                buffer.putInt(expected.capacity());
            while (buffer.hasRemaining()) {
                buffer.put((byte) i);
                expected.put((byte) i);
            }
            buffer.flip();
            buffers.add(buffer);
            expected.put(fileContents((i + 1) * fileSize), i * fileSize, fileSize);
        }

        int part = 0;
        int fileBytesSent = 0;
        while (part < parts || layer.hasPendingWrites()) {
            layer.startWriteBatch();
            while (part < parts) {
                layer.write(buffers.get(part));
                if (buffers.get(part).hasRemaining())
                    break;
                fileBytesSent += (int) layer.transferFrom(fileChannel, (long) part * fileSize + fileBytesSent, fileSize - fileBytesSent);
                if (fileBytesSent < fileSize)
                    break;
                part++;
                fileBytesSent = 0;
            }
            layer.endWriteBatch();
        }

        do {
            selector.poll(100L);
            assertEquals(0, selector.disconnected().size());
        } while (selector.completedReceives().isEmpty());
        assertArrayEquals(expected.array(), Utils.toArray(selector.completedReceives().iterator().next().payload()));
    }

    /**
     * Connects to an echo server and returns the client's transport layer, which from then on records what is
     * written to it instead of sending it.
     */
    private SslTransportLayer connectRecordingWrites(Args args, ByteArrayOutputStream sent) throws Exception {
        return connectAndThenWrite(args, src -> {
            int length = src.remaining();
            byte[] bytes = new byte[length];
            src.get(bytes);
            sent.write(bytes);
            return length;
        });
    }

    // What a write to the transport layer does instead of sending, see connectAndThenWrite
    private interface Write {
        int write(ByteBuffer src) throws IOException;
    }

    /**
     * Connects to an echo server and returns the client's transport layer, whose writes from then on are done by
     * afterConnect instead of being sent. Data is exchanged first, as with TLSv1.3 the transport layer only becomes
     * ready for transferFrom once it has read some.
     */
    private SslTransportLayer connectAndThenWrite(Args args, Write afterConnect) throws Exception {
        String node = "0";
        server = createEchoServer(args, SecurityProtocol.SSL);
        AtomicBoolean record = new AtomicBoolean(false);
        AtomicReference<SslTransportLayer> transportLayer = new AtomicReference<>();
        TestSslChannelBuilder channelBuilder = new TestSslChannelBuilder(ConnectionMode.CLIENT) {
            @Override
            protected TestSslTransportLayer newTransportLayer(String id, SelectionKey key, SSLEngine sslEngine) {
                TestSslTransportLayer layer = new TestSslTransportLayer(id, key, sslEngine) {
                    @Override
                    public int write(ByteBuffer src) throws IOException {
                        if (!record.get())
                            return super.write(src);
                        return afterConnect.write(src);
                    }
                };
                transportLayer.set(layer);
                return layer;
            }
        };
        channelBuilder.configure(args.sslClientConfigs);
        selector = new Selector(5000, new Metrics(), TIME, "MetricGroup", channelBuilder, new LogContext());
        selector.connect(node, new InetSocketAddress("localhost", server.port()), BUFFER_SIZE, BUFFER_SIZE, NetworkTestUtils.CLIENT_INSTANCE_ID);
        NetworkTestUtils.checkClientConnection(selector, node, 100, 10);
        record.set(true);
        return transportLayer.get();
    }

    /**
     * A file channel of three times readableSize bytes whose content is fileContents up to readableSize, and whose
     * reads from there on are answered by beyondReadable.
     */
    private static FileChannel fileChannelReadableUpTo(int readableSize, Callable<Integer> beyondReadable) throws IOException {
        FileChannel fileChannel = mock(FileChannel.class);
        when(fileChannel.size()).thenReturn(3L * readableSize);
        when(fileChannel.read(any(ByteBuffer.class), anyLong())).thenAnswer(invocation -> {
            ByteBuffer buffer = invocation.getArgument(0);
            long position = invocation.getArgument(1);
            if (position >= readableSize)
                return beyondReadable.call();
            int length = (int) Math.min(buffer.remaining(), readableSize - position);
            for (int i = 0; i < length; i++)
                buffer.put((byte) (position + i));
            return length;
        });
        return fileChannel;
    }

    private static byte[] fileContents(int size) {
        byte[] contents = new byte[size];
        for (int i = 0; i < size; i++)
            contents[i] = (byte) i;
        return contents;
    }

    private void verifyInvalidReconfigure(ListenerReconfigurable reconfigurable,
                                          Map<String, Object>  invalidConfigs) {
        assertThrows(KafkaException.class, () -> reconfigurable.validateReconfiguration(invalidConfigs));
        assertThrows(KafkaException.class, () -> reconfigurable.reconfigure(invalidConfigs));
    }

    /**
     * Tests that a client reports the disconnect at once when the peer sends part of a response and a close_notify in
     * one write and no TCP FIN, as a proxy half-closing its TLS side does (RFC 8446 section 6.1).
     */
    @ParameterizedTest
    @ArgumentsSource(SslTransportLayerArgumentsProvider.class)
    public void testCloseNotifyAfterPartialResponseWithoutFinDisconnects(Args args) throws Exception {
        // A response frame announcing 1000 bytes, of which only 100 arrive before the close_notify.
        ByteBuffer partialResponse = ByteBuffer.allocate(104).putInt(1000).put(new byte[100]);
        partialResponse.flip();

        assertEquals(0, receiveFromCloseNotifyPeer(args, partialResponse, false));
    }

    /**
     * Tests that a client delivers a full response that arrives with a close_notify and no TCP FIN, and reports the
     * disconnect at once.
     */
    @ParameterizedTest
    @ArgumentsSource(SslTransportLayerArgumentsProvider.class)
    public void testCloseNotifyAfterFullResponseWithoutFinDeliversResponseAndDisconnects(Args args) throws Exception {
        ByteBuffer fullResponse = ByteBuffer.allocate(14).putInt(10).put(new byte[10]);
        fullResponse.flip();

        assertEquals(1, receiveFromCloseNotifyPeer(args, fullResponse, false));
    }

    /**
     * Tests that a channel muted after receiving a full message that arrives with a close_notify and no TCP FIN, as
     * SocketServer mutes a channel while it handles a request, stays open while muted and reports the disconnect at
     * once when unmuted.
     */
    @ParameterizedTest
    @ArgumentsSource(SslTransportLayerArgumentsProvider.class)
    public void testCloseNotifyAfterFullResponseWithoutFinDisconnectsOnUnmute(Args args) throws Exception {
        ByteBuffer fullResponse = ByteBuffer.allocate(14).putInt(10).put(new byte[10]);
        fullResponse.flip();

        assertEquals(1, receiveFromCloseNotifyPeer(args, fullResponse, true));
    }

    /**
     * Tests that a client delivers a zero-length message that arrives with a close_notify and no TCP FIN, and reports
     * the disconnect at once.
     */
    @ParameterizedTest
    @ArgumentsSource(SslTransportLayerArgumentsProvider.class)
    public void testCloseNotifyAfterZeroLengthResponseWithoutFinDeliversResponseAndDisconnects(Args args) throws Exception {
        ByteBuffer zeroLengthResponse = ByteBuffer.allocate(4).putInt(0);
        zeroLengthResponse.flip();

        assertEquals(1, receiveFromCloseNotifyPeer(args, zeroLengthResponse, false));
    }

    /**
     * Connects a client Selector to a TLS peer that writes {@code response} and a close_notify in a single write and
     * keeps the TCP connection open, and verifies that the client reports the disconnect within 5 seconds. If
     * {@code muteOnReceive} is set, the client mutes the channel for a while after the first completed receive and
     * the disconnect is timed from the unmute.
     *
     * @return the number of receives the client completed
     */
    private int receiveFromCloseNotifyPeer(Args args, ByteBuffer response, boolean muteOnReceive) throws Exception {
        try (TlsServer server = new TlsServer(args.sslClientConfigs, args.sslServerConfigs, BUFFER_SIZE)) {
            String node = server.node;
            // Bypass the server's transport layer so that the response and the close_notify go out in a single write
            // and the TCP connection stays open. The server selector is not polled again.
            SSLEngine engine = server.serverEngine;
            ByteBuffer data = peerWrap(engine, response);
            engine.closeOutbound();
            ByteBuffer closeNotify = peerWrap(engine, ByteBuffer.allocate(0));
            ByteBuffer both = ByteBuffer.allocate(data.remaining() + closeNotify.remaining())
                .put(data)
                .put(closeNotify);
            both.flip();
            peerWrite(server.serverChannel, both);

            int completedReceives = 0;
            long disconnectedAfterMs = -1;
            long start = System.currentTimeMillis();
            while (System.currentTimeMillis() - start < 10_000) {
                selector.poll(50);
                int receives = selector.completedReceives().size();
                completedReceives += receives;
                if (selector.disconnected().containsKey(node)) {
                    disconnectedAfterMs = System.currentTimeMillis() - start;
                    break;
                }
                if (muteOnReceive && receives > 0) {
                    selector.mute(node);
                    long unmuteAt = System.currentTimeMillis() + 500;
                    while (System.currentTimeMillis() < unmuteAt) {
                        selector.poll(50);
                        // A muted channel closed by a read would be tracked as closing rather than disconnected.
                        assertNotNull(selector.channel(node), "Channel closed while muted");
                        assertNull(selector.closingChannel(node), "Channel closed while muted");
                    }
                    selector.unmute(node);
                    start = System.currentTimeMillis();
                }
            }
            assertTrue(disconnectedAfterMs >= 0, "Client did not report the disconnect");
            assertTrue(disconnectedAfterMs < 5_000, "Disconnect took " + disconnectedAfterMs + " ms");
            return completedReceives;
        }
    }

    /**
     * A client Selector, {@link #selector}, connected over TLS to a server whose SSL engine and socket a test drives
     * directly once the handshake is done. The server's own Selector is not polled after the handshake. The client's
     * socket uses the given receive buffer size, or the default with {@link Selectable#USE_DEFAULT_BUFFER_SIZE}.
     */
    private class TlsServer implements AutoCloseable {
        final String node = "0";
        final String serverId = "server";
        final ServerSocketChannel serverSocketChannel;
        final Selector serverSelector;
        final SocketChannel serverChannel;
        final SSLEngine serverEngine;
        final SSLEngine clientEngine;
        final SslTransportLayer clientTransportLayer;

        TlsServer(Map<String, Object> clientConfigs, Map<String, Object> serverConfigs, int receiveBufferSize)
                throws Exception {
            AtomicReference<SSLEngine> serverEngine = new AtomicReference<>();
            TestSslChannelBuilder serverChannelBuilder = new TestSslChannelBuilder(ConnectionMode.SERVER) {
                @Override
                protected TestSslTransportLayer newTransportLayer(String id, SelectionKey key, SSLEngine sslEngine)
                        throws IOException {
                    serverEngine.set(sslEngine);
                    return super.newTransportLayer(id, key, sslEngine);
                }
            };
            serverChannelBuilder.configure(serverConfigs);
            AtomicReference<SSLEngine> clientEngine = new AtomicReference<>();
            AtomicReference<SslTransportLayer> clientTransportLayer = new AtomicReference<>();
            TestSslChannelBuilder clientChannelBuilder = new TestSslChannelBuilder(ConnectionMode.CLIENT) {
                @Override
                protected TestSslTransportLayer newTransportLayer(String id, SelectionKey key, SSLEngine sslEngine)
                        throws IOException {
                    clientEngine.set(sslEngine);
                    TestSslTransportLayer transportLayer = super.newTransportLayer(id, key, sslEngine);
                    clientTransportLayer.set(transportLayer);
                    return transportLayer;
                }
            };
            clientChannelBuilder.configure(clientConfigs);
            selector = new Selector(100 * 5000, new Metrics(), TIME, "MetricGroup", clientChannelBuilder, new LogContext());
            serverSocketChannel = ServerSocketChannel.open();
            serverSelector = new Selector(100 * 5000, new Metrics(), TIME, "ServerMetricGroup", serverChannelBuilder,
                new LogContext());
            try {
                serverSocketChannel.bind(new InetSocketAddress("localhost", 0));
                selector.connect(node, new InetSocketAddress("localhost", serverSocketChannel.socket().getLocalPort()),
                    BUFFER_SIZE, receiveBufferSize, NetworkTestUtils.CLIENT_INSTANCE_ID);
                serverChannel = serverSocketChannel.accept();
                serverChannel.configureBlocking(false);
                serverSelector.register(serverId, serverChannel);
                TestUtils.waitForCondition(() -> {
                    selector.poll(10);
                    serverSelector.poll(10);
                    return selector.isChannelReady(node) && serverSelector.isChannelReady(serverId);
                }, TestUtils.DEFAULT_MAX_WAIT_MS, 1, () -> "TLS handshake did not complete");
            } catch (Throwable e) {
                try {
                    close();
                } catch (Exception closeException) {
                    e.addSuppressed(closeException);
                }
                throw e;
            }
            this.serverEngine = serverEngine.get();
            this.clientEngine = clientEngine.get();
            this.clientTransportLayer = clientTransportLayer.get();
        }

        @Override
        public void close() throws IOException {
            serverSelector.close();
            serverSocketChannel.close();
        }
    }

    /**
     * Reads records written by a real TLS engine of each provider. A read that fills dst at the end of one record goes on
     * to unwrap the next ones: BouncyCastle and Conscrypt report an application buffer size of exactly 16 KiB, so a full
     * record fills appReadBuffer completely, and the read must leave the next record buffered rather than unwrap it into
     * no room. SunJSSE reports a larger application buffer size.
     */
    @ParameterizedTest(name = "{0} {1}")
    @MethodSource("sslProvidersAndProtocols")
    @Timeout(value = 60, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void testReadFullRecordsAfterDstIsFullWithProvider(String sslProvider, String tlsProtocol) throws Exception {
        byte[] small = TestUtils.randomBytes(100);
        byte[] full = TestUtils.randomBytes(16384);
        byte[] last = TestUtils.randomBytes(1);
        withTlsServer(sslProvider, tlsProtocol, server -> {
            SslTransportLayer transportLayer = writeRecordsFromServer(server, false, small, full, last);
            ByteBuffer dst = ByteBuffer.allocate(small.length);
            assertEquals(small.length, transportLayer.read(dst));
            assertArrayEquals(small, dst.array());
            assertTrue(transportLayer.hasBytesBuffered(), "The full and last records should still be buffered");

            ByteBuffer rest = ByteBuffer.allocate(full.length + last.length);
            assertEquals(rest.capacity(), readFully(transportLayer, rest));
            assertArrayEquals(full, Arrays.copyOfRange(rest.array(), 0, full.length));
            assertArrayEquals(last, Arrays.copyOfRange(rest.array(), full.length, rest.capacity()));
        });
    }

    /**
     * Once dst is full, a record that has room in appReadBuffer after the plaintext dst had no room for is unwrapped by
     * the same read, without the engine overflowing.
     */
    @ParameterizedTest(name = "{0} {1}")
    @MethodSource("sslProvidersAndProtocols")
    @Timeout(value = 60, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void testReadRecordWithRoomAfterDstIsFullWithProvider(String sslProvider, String tlsProtocol) throws Exception {
        byte[] full = TestUtils.randomBytes(16384);
        byte[] last = TestUtils.randomBytes(1);
        withTlsServer(sslProvider, tlsProtocol, server -> {
            SslTransportLayer transportLayer = writeRecordsFromServer(server, false, full, last);
            // Leaves 100 bytes of the full record in appReadBuffer, with room for the last record.
            ByteBuffer dst = ByteBuffer.allocate(full.length - 100);
            assertEquals(dst.capacity(), transportLayer.read(dst));
            assertEquals(0, transportLayer.netReadBuffer().position(), "The last record should have been unwrapped");

            ByteBuffer rest = ByteBuffer.allocate(100 + last.length);
            assertEquals(rest.capacity(), transportLayer.read(rest));
            assertArrayEquals(full, concat(dst.array(), Arrays.copyOfRange(rest.array(), 0, 100)));
            assertArrayEquals(last, Arrays.copyOfRange(rest.array(), 100, rest.capacity()));
        });
    }

    /**
     * A close_notify behind a record that does not have room in appReadBuffer once dst is full is read by a later read,
     * which reports the end of the stream once the data before it has been read.
     */
    @ParameterizedTest(name = "{0} {1}")
    @MethodSource("sslProvidersAndProtocols")
    @Timeout(value = 60, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void testReadCloseNotifyAfterRecordWithoutRoomWithProvider(String sslProvider, String tlsProtocol) throws Exception {
        byte[] small = TestUtils.randomBytes(100);
        byte[] full = TestUtils.randomBytes(16384);
        withTlsServer(sslProvider, tlsProtocol, server -> {
            SslTransportLayer transportLayer = writeRecordsFromServer(server, true, small, full);
            ByteBuffer dst = ByteBuffer.allocate(small.length);
            assertEquals(small.length, transportLayer.read(dst));
            assertArrayEquals(small, dst.array());
            assertTrue(transportLayer.hasBytesBuffered(), "The full record should still be buffered");
            if (server.clientEngine.getSession().getApplicationBufferSize() == 16384)
                assertFalse(server.clientEngine.isInboundDone(), "The close_notify should not have been read yet");

            ByteBuffer rest = ByteBuffer.allocate(full.length);
            assertEquals(full.length, readFully(transportLayer, rest));
            assertArrayEquals(full, rest.array());
            assertThrows(EOFException.class, () -> readFully(transportLayer, ByteBuffer.allocate(1)));
        });
    }

    @FunctionalInterface
    private interface TlsServerTest {
        void run(TlsServer server) throws Exception;
    }

    /**
     * Runs the test with a client and a server that use the given SSL provider and protocol.
     */
    private void withTlsServer(String sslProvider, String tlsProtocol, TlsServerTest test) throws Exception {
        List<String> registered = registerSslProvider(sslProvider);
        try {
            Args args = new Args(tlsProtocol, false);
            args.sslServerConfigs.put(SslConfigs.SSL_PROVIDER_CONFIG, sslProvider);
            args.sslClientConfigs.put(SslConfigs.SSL_PROVIDER_CONFIG, sslProvider);
            // The default receive buffer holds all the records a test writes, so its first read gets them all.
            try (TlsServer server = new TlsServer(args.sslClientConfigs, args.sslServerConfigs,
                    Selectable.USE_DEFAULT_BUFFER_SIZE)) {
                test.run(server);
            }
        } finally {
            registered.forEach(Security::removeProvider);
        }
    }

    /**
     * Writes each message as its own records from the server, then a close_notify if closeOutbound is set, and returns the
     * client's transport layer once they have all arrived, so that its first read from the socket gets them all.
     */
    private static SslTransportLayer writeRecordsFromServer(TlsServer server, boolean closeOutbound, byte[]... messages)
            throws Exception {
        SSLEngine serverEngine = server.serverEngine;
        ByteBuffer records = ByteBuffer.allocate((messages.length + 2) * serverEngine.getSession().getPacketBufferSize());
        for (byte[] message : messages) {
            ByteBuffer src = ByteBuffer.wrap(message);
            while (src.hasRemaining())
                assertEquals(SSLEngineResult.Status.OK, serverEngine.wrap(src, records).getStatus());
        }
        if (closeOutbound) {
            serverEngine.closeOutbound();
            while (!serverEngine.isOutboundDone())
                serverEngine.wrap(ByteBuffer.allocate(0), records);
        }
        records.flip();
        int size = records.remaining();
        peerWrite(server.serverChannel, records);

        SslTransportLayer transportLayer = server.clientTransportLayer;
        InputStream clientInput = transportLayer.socketChannel().socket().getInputStream();
        TestUtils.waitForCondition(() -> clientInput.available() >= size, "The records did not arrive");
        return transportLayer;
    }

    private static int readFully(SslTransportLayer transportLayer, ByteBuffer dst) throws IOException {
        int read = 0;
        for (int i = 0; dst.hasRemaining(); i++) {
            assertTrue(i < 100, "Read did not complete");
            read += transportLayer.read(dst);
        }
        return read;
    }

    private static byte[] concat(byte[] first, byte[] second) {
        byte[] result = Arrays.copyOf(first, first.length + second.length);
        System.arraycopy(second, 0, result, first.length, second.length);
        return result;
    }

    private static Stream<Arguments> sslProvidersAndProtocols() {
        return Stream.of("SunJSSE", "BCJSSE", "Conscrypt")
                .flatMap(provider -> Stream.of(Arguments.of(provider, "TLSv1.2"), Arguments.of(provider, "TLSv1.3")));
    }

    /**
     * Registers the provider at the lowest priority, so that it is only used where a test names it, and returns the
     * names of the providers it added, for the test to remove. BouncyCastle and Conscrypt are only runtime dependencies
     * of the tests, so they are loaded reflectively. Conscrypt has no native library for some platforms.
     */
    private static List<String> registerSslProvider(String sslProvider) throws ReflectiveOperationException {
        List<Provider> providers = new ArrayList<>();
        if (sslProvider.equals("BCJSSE")) {
            providers.add(newProvider("org.bouncycastle.jce.provider.BouncyCastleProvider"));
            providers.add(newProvider("org.bouncycastle.jsse.provider.BouncyCastleJsseProvider"));
        } else if (sslProvider.equals("Conscrypt")) {
            Class<?> conscrypt = Class.forName("org.conscrypt.Conscrypt");
            boolean available;
            try {
                available = (Boolean) conscrypt.getMethod("isAvailable").invoke(null);
            } catch (InvocationTargetException e) {
                available = false;
            }
            assumeTrue(available, "Conscrypt has no native library for this platform");
            providers.add((Provider) conscrypt.getMethod("newProvider").invoke(null));
        }
        List<String> added = new ArrayList<>();
        for (Provider provider : providers) {
            if (Security.getProvider(provider.getName()) == null) {
                Security.addProvider(provider);
                added.add(provider.getName());
            }
        }
        return added;
    }

    private static Provider newProvider(String className) throws ReflectiveOperationException {
        return (Provider) Class.forName(className).getConstructor().newInstance();
    }

    /**
     * Some providers (BouncyCastle, Conscrypt) report an application buffer size of exactly 16 KiB, so a full TLS record
     * fills appReadBuffer completely. An engine may still overflow on a record whose header says it fits, if it wants
     * more room than the record's length, as this one wants the whole application buffer size. A read that filled dst
     * must then stop there rather than fail as if appReadBuffer were too small.
     */
    @Test
    public void testReadWithApplicationBufferSizeEqualToMaxRecordSize() throws IOException {
        int appBufferSize = 16384;
        int netRecordSize = 100;
        int records = 3;

        SSLEngine sslEngine = mock(SSLEngine.class);
        // Each record is netRecordSize bytes of ciphertext, its index followed by zeros, so that its header's length is 0 and
        // it fits in any room left in appReadBuffer, and decrypts to appBufferSize bytes of its index.
        when(sslEngine.unwrap(any(ByteBuffer.class), any(ByteBuffer.class))).then(invocation -> {
            ByteBuffer src = invocation.getArgument(0);
            ByteBuffer dst = invocation.getArgument(1);
            if (src.remaining() < netRecordSize)
                return new SSLEngineResult(SSLEngineResult.Status.BUFFER_UNDERFLOW, SSLEngineResult.HandshakeStatus.NOT_HANDSHAKING, 0, 0);
            if (dst.remaining() < appBufferSize)
                return new SSLEngineResult(SSLEngineResult.Status.BUFFER_OVERFLOW, SSLEngineResult.HandshakeStatus.NOT_HANDSHAKING, 0, 0);
            byte index = src.get(src.position());
            src.position(src.position() + netRecordSize);
            for (int i = 0; i < appBufferSize; i++)
                dst.put(index);
            return new SSLEngineResult(SSLEngineResult.Status.OK, SSLEngineResult.HandshakeStatus.NOT_HANDSHAKING, netRecordSize, appBufferSize);
        });
        byte[] netData = new byte[records * netRecordSize];
        for (int record = 0; record < records; record++)
            netData[record * netRecordSize] = (byte) record;
        SslTransportLayer sslTransportLayer = newReadyTransportLayer(sslEngine, appBufferSize, netData);

        // The first record is copied into dst, which it fills exactly, and the second fills appReadBuffer, then the third
        // overflows and stays buffered.
        ByteBuffer dst = ByteBuffer.allocate(appBufferSize);
        assertEquals(appBufferSize, sslTransportLayer.read(dst));
        assertTrue(sslTransportLayer.hasBytesBuffered());

        ByteBuffer rest = ByteBuffer.allocate((records - 1) * appBufferSize);
        assertEquals(rest.capacity(), sslTransportLayer.read(rest));
        assertFalse(sslTransportLayer.hasBytesBuffered());

        for (int i = 0; i < appBufferSize; i++)
            assertEquals(0, dst.get(i));
        for (int i = 0; i < rest.capacity(); i++)
            assertEquals(1 + i / appBufferSize, rest.get(i));
    }

    /**
     * An engine that overflows into an empty application buffer of the session's application buffer size has
     * misreported that size, and unwrapping again can never make progress.
     */
    @Test
    @Timeout(value = 30, threadMode = Timeout.ThreadMode.SEPARATE_THREAD) // fails rather than hangs on a busy loop
    public void testReadFailsWhenEngineOverflowsEmptyApplicationBuffer() throws IOException {
        int appBufferSize = 16384;
        SSLEngine sslEngine = mock(SSLEngine.class);
        // Fails the read if it keeps unwrapping rather than throwing, before the mock's invocations exhaust the heap.
        AtomicInteger unwraps = new AtomicInteger();
        when(sslEngine.unwrap(any(ByteBuffer.class), any(ByteBuffer.class))).then(invocation -> {
            if (unwraps.incrementAndGet() > 1000)
                fail("The read keeps unwrapping into an empty application buffer that overflows");
            return new SSLEngineResult(SSLEngineResult.Status.BUFFER_OVERFLOW, SSLEngineResult.HandshakeStatus.NOT_HANDSHAKING, 0, 0);
        });
        SslTransportLayer sslTransportLayer = newReadyTransportLayer(sslEngine, appBufferSize, new byte[100]);

        IllegalStateException e = assertThrows(IllegalStateException.class,
                () -> sslTransportLayer.read(ByteBuffer.allocate(appBufferSize)));
        assertTrue(e.getMessage().contains("empty application buffer"), e.getMessage());
    }

    /**
     * An engine that overflows into an empty appReadBuffer after the session's application buffer size grew is
     * unwrapped again into appReadBuffer grown to that size.
     */
    @Test
    @Timeout(value = 30, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void testReadRetriesWhenEmptyApplicationBufferGrowsOnOverflow() throws IOException {
        int initialAppBufferSize = 1024;
        int appBufferSize = 16384;
        int netRecordSize = 100;
        SSLEngine sslEngine = mock(SSLEngine.class);
        // The record is netRecordSize bytes of zeros, whose header's length is 0, and decrypts to appBufferSize bytes of 7.
        when(sslEngine.unwrap(any(ByteBuffer.class), any(ByteBuffer.class))).then(invocation -> {
            ByteBuffer src = invocation.getArgument(0);
            ByteBuffer dst = invocation.getArgument(1);
            if (src.remaining() < netRecordSize)
                return new SSLEngineResult(SSLEngineResult.Status.BUFFER_UNDERFLOW, SSLEngineResult.HandshakeStatus.NOT_HANDSHAKING, 0, 0);
            if (dst.remaining() < appBufferSize)
                return new SSLEngineResult(SSLEngineResult.Status.BUFFER_OVERFLOW, SSLEngineResult.HandshakeStatus.NOT_HANDSHAKING, 0, 0);
            src.position(src.position() + netRecordSize);
            for (int i = 0; i < appBufferSize; i++)
                dst.put((byte) 7);
            return new SSLEngineResult(SSLEngineResult.Status.OK, SSLEngineResult.HandshakeStatus.NOT_HANDSHAKING, netRecordSize, appBufferSize);
        });
        SslTransportLayer sslTransportLayer = newReadyTransportLayer(sslEngine, initialAppBufferSize, appBufferSize,
                new byte[netRecordSize]);
        assertEquals(initialAppBufferSize, sslTransportLayer.appReadBuffer().capacity());

        ByteBuffer dst = ByteBuffer.allocate(appBufferSize);
        assertEquals(appBufferSize, sslTransportLayer.read(dst));
        assertEquals(appBufferSize, sslTransportLayer.appReadBuffer().capacity());
        for (int i = 0; i < appBufferSize; i++)
            assertEquals(7, dst.get(i));
    }

    /**
     * Nothing reads appReadBuffer during the handshake, so an engine that overflows it during the handshake without the
     * session's application buffer size growing can never make progress.
     */
    @Test
    @Timeout(value = 30, threadMode = Timeout.ThreadMode.SEPARATE_THREAD) // fails rather than hangs on a busy loop
    public void testHandshakeFailsWhenEngineOverflowsApplicationBuffer() throws IOException {
        int appBufferSize = 16384;
        SSLEngine sslEngine = mock(SSLEngine.class);
        SSLSession sslSession = mock(SSLSession.class);
        when(sslEngine.getSession()).thenReturn(sslSession);
        when(sslSession.getApplicationBufferSize()).thenReturn(appBufferSize);
        when(sslSession.getPacketBufferSize()).thenReturn(appBufferSize + 325);
        when(sslEngine.getHandshakeStatus()).thenReturn(SSLEngineResult.HandshakeStatus.NEED_UNWRAP);
        // Fails the handshake if it keeps unwrapping rather than throwing, before the mock's invocations exhaust the heap.
        AtomicInteger unwraps = new AtomicInteger();
        when(sslEngine.unwrap(any(ByteBuffer.class), any(ByteBuffer.class))).then(invocation -> {
            if (unwraps.incrementAndGet() > 1000)
                fail("The handshake keeps unwrapping into an application buffer that overflows");
            return new SSLEngineResult(SSLEngineResult.Status.BUFFER_OVERFLOW, SSLEngineResult.HandshakeStatus.NEED_UNWRAP, 0, 0);
        });
        SelectionKey selectionKey = mock(SelectionKey.class);
        when(selectionKey.channel()).thenReturn(mock(SocketChannel.class));
        SslTransportLayer sslTransportLayer = new SslTransportLayer("test-channel", selectionKey, sslEngine,
                mock(ChannelMetadataRegistry.class));

        IllegalStateException e = assertThrows(IllegalStateException.class, sslTransportLayer::handshake);
        assertTrue(e.getMessage().contains("Buffer overflow during handshake"), e.getMessage());
    }

    /**
     * Returns a transport layer past its handshake whose session reports the given application buffer size, and whose
     * socket delivers netData on the first read and nothing after.
     */
    private static SslTransportLayer newReadyTransportLayer(SSLEngine sslEngine, int appBufferSize, byte[] netData)
            throws IOException {
        return newReadyTransportLayer(sslEngine, appBufferSize, appBufferSize, netData);
    }

    /**
     * Returns a transport layer past its handshake whose session reported initialAppBufferSize as its application buffer
     * size during the handshake, and appBufferSize after it, and whose socket delivers netData on the first read and
     * nothing after.
     */
    private static SslTransportLayer newReadyTransportLayer(SSLEngine sslEngine, int initialAppBufferSize,
                                                            int appBufferSize, byte[] netData) throws IOException {
        SSLSession sslSession = mock(SSLSession.class);
        when(sslEngine.getSession()).thenReturn(sslSession);
        when(sslSession.getApplicationBufferSize()).thenReturn(initialAppBufferSize, appBufferSize);
        when(sslSession.getPacketBufferSize()).thenReturn(appBufferSize + 325);
        when(sslSession.getProtocol()).thenReturn("TLSv1.3");

        SocketChannel socketChannel = mock(SocketChannel.class);
        SelectionKey selectionKey = mock(SelectionKey.class);
        when(selectionKey.channel()).thenReturn(socketChannel);
        AtomicBoolean delivered = new AtomicBoolean();
        when(socketChannel.read(any(ByteBuffer.class))).then(invocation -> {
            if (delivered.getAndSet(true))
                return 0;
            ((ByteBuffer) invocation.getArgument(0)).put(netData);
            return netData.length;
        });

        SslTransportLayer sslTransportLayer = spy(new SslTransportLayer(
                "test-channel",
                selectionKey,
                sslEngine,
                mock(ChannelMetadataRegistry.class)
        ));
        sslTransportLayer.startHandshake(); // to initialize the buffers
        sslTransportLayer.netReadBuffer().clear();
        doReturn(true).when(sslTransportLayer).ready();
        return sslTransportLayer;
    }

    private static ByteBuffer peerWrap(SSLEngine engine, ByteBuffer src) throws Exception {
        ByteBuffer out = ByteBuffer.allocate(engine.getSession().getPacketBufferSize() * 2);
        engine.wrap(src, out);
        out.flip();
        return out;
    }

    private static void peerWrite(SocketChannel channel, ByteBuffer buffer) throws Exception {
        while (buffer.hasRemaining())
            channel.write(buffer);
    }

    private Selector createSelector(Map<String, Object> sslClientConfigs) {
        return createSelector(sslClientConfigs, null, null, null);
    }

    private Selector createSelector(Map<String, Object> sslClientConfigs, final Integer netReadBufSize,
                                final Integer netWriteBufSize, final Integer appBufSize) {
        TestSslChannelBuilder channelBuilder = new TestSslChannelBuilder(ConnectionMode.CLIENT);
        channelBuilder.configureBufferSizes(netReadBufSize, netWriteBufSize, appBufSize);
        channelBuilder.configure(sslClientConfigs);
        if (this.selector != null) {
            this.selector.close();
        }
        this.selector = new Selector(100 * 5000, new Metrics(), TIME, "MetricGroup", channelBuilder, new LogContext());
        return selector;
    }

    private NioEchoServer createEchoServer(Args args, ListenerName listenerName, SecurityProtocol securityProtocol) throws Exception {
        return NetworkTestUtils.createEchoServer(listenerName, securityProtocol, new TestSecurityConfig(args.sslServerConfigs), null, TIME);
    }

    private NioEchoServer createEchoServer(Args args, SecurityProtocol securityProtocol) throws Exception {
        return createEchoServer(args, ListenerName.forSecurityProtocol(securityProtocol), securityProtocol);
    }

    private Selector createSelector(Args args) {
        ChannelBuilder channelBuilder = new SslChannelBuilder(ConnectionMode.CLIENT, null, false);
        channelBuilder.configure(args.sslClientConfigs);
        selector = new Selector(5000, new Metrics(), TIME, "MetricGroup", channelBuilder, new LogContext());
        return selector;
    }

    private void verifySslConfigs(Args args) throws Exception {
        server = createEchoServer(args, SecurityProtocol.SSL);
        createSelector(args.sslClientConfigs);
        InetSocketAddress addr = new InetSocketAddress("localhost", server.port());
        String node = "0";
        selector.connect(node, addr, BUFFER_SIZE, BUFFER_SIZE, NetworkTestUtils.CLIENT_INSTANCE_ID);
        NetworkTestUtils.checkClientConnection(selector, node, 100, 10);
    }

    private void verifySslConfigsWithHandshakeFailure(Args args) throws Exception {
        verifySslConfigsWithHandshakeFailure(args, 0);
    }

    private void verifySslConfigsWithHandshakeFailure(Args args, int pollDelayMs) throws Exception {
        server = createEchoServer(args, SecurityProtocol.SSL);
        createSelector(args.sslClientConfigs);
        InetSocketAddress addr = new InetSocketAddress("localhost", server.port());
        String node = "0";
        selector.connect(node, addr, BUFFER_SIZE, BUFFER_SIZE, NetworkTestUtils.CLIENT_INSTANCE_ID);
        NetworkTestUtils.waitForChannelClose(selector, node, ChannelState.State.AUTHENTICATION_FAILED, pollDelayMs);
        server.verifyAuthenticationMetrics(0, 1);
    }

    private static CertStores.Builder certBuilder(boolean isServer, String cn, boolean useInlinePem) {
        return new CertStores.Builder(isServer)
                .cn(cn)
                .usePem(useInlinePem);
    }

    /**
     * Check if DSA algorithm is supported by the JVM and if there are compatible cipher suites
     * available for TLSv1.2. This is important because even if DSA KeyPairGenerator is available,
     * the SSL handshake may fail if no DSA-compatible cipher suites are available.
     * @return true if DSA KeyPairGenerator is available and DSA-compatible cipher suites exist, false otherwise
     */
    private static boolean isDsaSupported() {
        // First check if DSA KeyPairGenerator is available
        try {
            java.security.KeyPairGenerator.getInstance("DSA");
        } catch (java.security.NoSuchAlgorithmException e) {
            return false;
        }

        // Check if there are DSA-compatible cipher suites available for TLSv1.2
        // DSA algorithms are not supported for TLSv1.3, so we only check TLSv1.2
        try {
            SSLContext context = SSLContext.getInstance("TLSv1.2");
            context.init(null, null, null);
            SSLParameters params = context.getDefaultSSLParameters();
            String[] cipherSuites = params.getCipherSuites();

            // Check if any cipher suite supports DSA
            // In TLS standards and JVM implementations, DSA signature cipher suites use "_DSS_" naming
            // Common patterns: TLS_DHE_DSS_*, TLS_DH_DSS_*, SSL_DHE_DSS_*, SSL_DH_DSS_*
            return Arrays.stream(cipherSuites)
                    .anyMatch(suite -> suite.contains("_DSS_"));
        } catch (Exception e) {
            // If we can't check cipher suites, assume DSA is not fully supported
            return false;
        }
    }

    @FunctionalInterface
    private interface FailureAction {
        FailureAction NO_OP = () -> { };
        FailureAction THROW_IO_EXCEPTION = () -> {
            throw new IOException("Test IO exception");
        };
        void run() throws IOException;
    }

    private Function<Short, ApiVersionsResponse> defaultApiVersionsSupplier() {
        return version -> TestUtils.defaultApiVersionsResponse(ApiMessageType.ListenerType.BROKER);
    }

    static class TestSslChannelBuilder extends SslChannelBuilder {

        private Integer netReadBufSizeOverride;
        private Integer netWriteBufSizeOverride;
        private Integer appBufSizeOverride;
        private long failureIndex = Long.MAX_VALUE;
        FailureAction readFailureAction = FailureAction.NO_OP;
        FailureAction flushFailureAction = FailureAction.NO_OP;
        int flushDelayCount = 0;

        public TestSslChannelBuilder(ConnectionMode connectionMode) {
            super(connectionMode, null, false);
        }

        public void configureBufferSizes(Integer netReadBufSize, Integer netWriteBufSize, Integer appBufSize) {
            this.netReadBufSizeOverride = netReadBufSize;
            this.netWriteBufSizeOverride = netWriteBufSize;
            this.appBufSizeOverride = appBufSize;
        }

        @Override
        protected SslTransportLayer buildTransportLayer(SslFactory sslFactory, String id, SelectionKey key,
                                                        ChannelMetadataRegistry metadataRegistry) throws IOException {
            SocketChannel socketChannel = (SocketChannel) key.channel();
            SSLEngine sslEngine = sslFactory.createSslEngine(socketChannel.socket());
            return newTransportLayer(id, key, sslEngine);
        }

        protected TestSslTransportLayer newTransportLayer(String id, SelectionKey key, SSLEngine sslEngine) throws IOException {
            return new TestSslTransportLayer(id, key, sslEngine);
        }

        /**
         * SSLTransportLayer with overrides for testing including:
         * <ul>
         * <li>Overrides for packet and application buffer size to test buffer resize code path.
         * The overridden buffer size starts with a small value and increases in size when the buffer size
         * is retrieved to handle overflow/underflow, until the actual session buffer size is reached.</li>
         * <li>IOException injection for reads and writes for testing exception handling during handshakes.</li>
         * <li>Delayed writes to test handshake failure notifications to peer</li>
         * </ul>
         */
        class TestSslTransportLayer extends SslTransportLayer {

            private final ResizeableBufferSize netReadBufSize;
            private final ResizeableBufferSize netWriteBufSize;
            private final ResizeableBufferSize appBufSize;
            private final AtomicLong numReadsRemaining;
            private final AtomicLong numFlushesRemaining;
            private final AtomicInteger numDelayedFlushesRemaining;

            public TestSslTransportLayer(String channelId, SelectionKey key, SSLEngine sslEngine) {
                super(channelId, key, sslEngine, new DefaultChannelMetadataRegistry());
                this.netReadBufSize = new ResizeableBufferSize(netReadBufSizeOverride);
                this.netWriteBufSize = new ResizeableBufferSize(netWriteBufSizeOverride);
                this.appBufSize = new ResizeableBufferSize(appBufSizeOverride);
                numReadsRemaining = new AtomicLong(failureIndex);
                numFlushesRemaining = new AtomicLong(failureIndex);
                numDelayedFlushesRemaining = new AtomicInteger(flushDelayCount);
            }

            @Override
            protected int netReadBufferSize() {
                ByteBuffer netReadBuffer = netReadBuffer();
                // netReadBufferSize() is invoked in SSLTransportLayer.read() prior to the read
                // operation. To avoid the read buffer being expanded too early, increase buffer size
                // only when read buffer is full. This ensures that BUFFER_UNDERFLOW is always
                // triggered in testNetReadBufferResize().
                boolean updateBufSize = netReadBuffer != null && !netReadBuffer().hasRemaining();
                return netReadBufSize.updateAndGet(super.netReadBufferSize(), updateBufSize);
            }

            @Override
            protected int netWriteBufferSize() {
                return netWriteBufSize.updateAndGet(super.netWriteBufferSize(), true);
            }

            @Override
            protected int applicationBufferSize() {
                return appBufSize.updateAndGet(super.applicationBufferSize(), true);
            }

            @Override
            protected int readFromSocketChannel() throws IOException {
                if (numReadsRemaining.decrementAndGet() == 0 && !ready())
                    readFailureAction.run();
                return super.readFromSocketChannel();
            }

            @Override
            protected boolean flush(ByteBuffer buf) throws IOException {
                if (!buf.hasRemaining())
                    return super.flush(buf);
                if (numFlushesRemaining.decrementAndGet() == 0 && !ready())
                    flushFailureAction.run();
                else if (numDelayedFlushesRemaining.getAndDecrement() != 0)
                    return false;
                resetDelayedFlush();
                return super.flush(buf);
            }

            @Override
            protected void startHandshake() throws IOException {
                assertTrue(socketChannel().isConnected(), "SSL handshake initialized too early");
                super.startHandshake();
            }

            private void resetDelayedFlush() {
                numDelayedFlushesRemaining.set(flushDelayCount);
            }
        }

        static class ResizeableBufferSize {
            private Integer bufSizeOverride;
            ResizeableBufferSize(Integer bufSizeOverride) {
                this.bufSizeOverride = bufSizeOverride;
            }
            int updateAndGet(int actualSize, boolean update) {
                int size = actualSize;
                if (bufSizeOverride != null) {
                    if (update)
                        bufSizeOverride = Math.min(bufSizeOverride * 2, size);
                    size = bufSizeOverride;
                }
                return size;
            }
        }
    }

    /**
     * SSLEngine implementations may transition from NEED_UNWRAP to NEED_UNWRAP
     * even after reading all the data from the socket. This test ensures we
     * continue unwrapping and not break early.
     * Please refer <a href="https://issues.apache.org/jira/browse/KAFKA-16305">KAFKA-16305</a>
     * for more information.
     */
    @Test
    public void testHandshakeUnwrapContinuesUnwrappingOnNeedUnwrapAfterAllBytesRead() throws IOException {
        // Given
        byte[] data = "ClientHello?".getBytes(StandardCharsets.UTF_8);

        SSLEngine sslEngine = mock(SSLEngine.class);
        SocketChannel socketChannel = mock(SocketChannel.class);
        SelectionKey selectionKey = mock(SelectionKey.class);
        when(selectionKey.channel()).thenReturn(socketChannel);
        SSLSession sslSession = mock(SSLSession.class);
        SslTransportLayer sslTransportLayer = new SslTransportLayer(
                "test-channel",
                selectionKey,
                sslEngine,
                mock(ChannelMetadataRegistry.class)
        );

        when(sslEngine.getSession()).thenReturn(sslSession);
        when(sslSession.getPacketBufferSize()).thenReturn(data.length * 2);
        sslTransportLayer.startHandshake(); // to initialize the buffers

        ByteBuffer netReadBuffer = sslTransportLayer.netReadBuffer();
        netReadBuffer.clear();
        ByteBuffer appReadBuffer = sslTransportLayer.appReadBuffer();
        when(socketChannel.read(any(ByteBuffer.class))).then(invocation -> {
            ((ByteBuffer) invocation.getArgument(0)).put(data);
            return data.length;
        });

        when(sslEngine.unwrap(netReadBuffer, appReadBuffer))
                .thenAnswer(invocation -> {
                    netReadBuffer.flip();
                    return new SSLEngineResult(SSLEngineResult.Status.OK, SSLEngineResult.HandshakeStatus.NEED_UNWRAP, data.length, 0);
                }).thenReturn(new SSLEngineResult(SSLEngineResult.Status.OK, SSLEngineResult.HandshakeStatus.NEED_WRAP, 0, 0));

        // When
        SSLEngineResult result = sslTransportLayer.handshakeUnwrap(true, false);

        // Then
        verify(sslEngine, times(2)).unwrap(netReadBuffer, appReadBuffer);
        assertEquals(SSLEngineResult.Status.OK, result.getStatus());
        assertEquals(SSLEngineResult.HandshakeStatus.NEED_WRAP, result.getHandshakeStatus());
    }

    @Test
    public void testSSLEngineCloseInboundInvokedOnClose() throws IOException {
        // Given
        SSLEngine sslEngine = mock(SSLEngine.class);
        Socket socket = mock(Socket.class);
        SocketChannel socketChannel = mock(SocketChannel.class);
        SelectionKey selectionKey = mock(SelectionKey.class);
        when(socketChannel.socket()).thenReturn(socket);
        when(selectionKey.channel()).thenReturn(socketChannel);
        doThrow(new SSLException("Mock exception")).when(sslEngine).closeInbound();
        SslTransportLayer sslTransportLayer = new SslTransportLayer(
                "test-channel",
                selectionKey,
                sslEngine,
                mock(ChannelMetadataRegistry.class)
        );

        // When
        sslTransportLayer.close();

        // Then
        verify(sslEngine, times(1)).closeOutbound();
        verify(sslEngine, times(1)).closeInbound();
        verifyNoMoreInteractions(sslEngine);
    }

    @Test
    public void testGatheringWrite() throws IOException {
        SSLEngine sslEngine = mock(SSLEngine.class);
        SocketChannel socketChannel = mock(SocketChannel.class);
        SelectionKey selectionKey = mock(SelectionKey.class);
        when(selectionKey.channel()).thenReturn(socketChannel);
        SSLSession sslSession = mock(SSLSession.class);
        SslTransportLayer sslTransportLayer = spy(new SslTransportLayer(
                "test-channel",
                selectionKey,
                sslEngine,
                mock(ChannelMetadataRegistry.class)
        ));
        when(sslEngine.getSession()).thenReturn(sslSession);
        when(sslSession.getPacketBufferSize()).thenReturn(1024);
        sslTransportLayer.startHandshake(); // to initialize the buffers
        doReturn(true).when(sslTransportLayer).ready();

        when(sslEngine.wrap(any(ByteBuffer[].class), anyInt(), anyInt(), any(ByteBuffer.class))).then(invocation -> {
            ByteBuffer[] bufs = invocation.getArgument(0);
            int offset = invocation.getArgument(1);
            int length = invocation.getArgument(2);
            ByteBuffer dst = invocation.getArgument(3);
            int wrapped = 0;
            for (int i = offset; i < offset + length; i++) {
                wrapped += bufs[i].remaining();
                dst.put(bufs[i]);
            }
            return new SSLEngineResult(SSLEngineResult.Status.OK, SSLEngineResult.HandshakeStatus.NOT_HANDSHAKING, wrapped, wrapped);
        });
        ByteBuffer mockSocket = ByteBuffer.allocate(1024);
        when(socketChannel.write(any(ByteBuffer.class))).then(invocation -> {
            ByteBuffer buf = invocation.getArgument(0);
            int written = buf.remaining();
            mockSocket.put(buf);
            return written;
        });
        ByteBuffer[] srcs = {
                ByteBuffer.wrap("Hello, ".getBytes(StandardCharsets.UTF_8)),
                ByteBuffer.wrap("World".getBytes(StandardCharsets.UTF_8)),
                ByteBuffer.wrap("!".getBytes(StandardCharsets.UTF_8))
        };

        byte[] expected = "World!".getBytes(StandardCharsets.UTF_8);
        assertEquals(expected.length, sslTransportLayer.write(srcs, 1, 2));
        // both buffers go into one TLS record
        verify(sslEngine).wrap(any(ByteBuffer[].class), anyInt(), anyInt(), any(ByteBuffer.class));

        mockSocket.flip();
        byte[] actual = new byte[expected.length];
        mockSocket.get(actual);
        assertArrayEquals(expected, actual);
    }

    @Test
    public void testWriteBatch() throws IOException {
        SSLEngine sslEngine = mock(SSLEngine.class);
        SocketChannel socketChannel = mock(SocketChannel.class);
        SslTransportLayer sslTransportLayer = readyTransportLayer(sslEngine, socketChannel);
        ByteArrayOutputStream socket = new ByteArrayOutputStream();
        when(socketChannel.write(any(ByteBuffer.class))).then(invocation -> {
            ByteBuffer buf = invocation.getArgument(0);
            byte[] bytes = new byte[buf.remaining()];
            buf.get(bytes);
            socket.write(bytes);
            return bytes.length;
        });
        byte[] expected = fileContents(20100);

        // small writes share one TLS record, which is written when the batch ends
        sslTransportLayer.startWriteBatch();
        assertEquals(40, sslTransportLayer.write(ByteBuffer.wrap(expected, 0, 40)));
        assertEquals(60, sslTransportLayer.write(ByteBuffer.wrap(expected, 40, 60)));
        assertFalse(sslTransportLayer.hasPendingWrites());
        verify(sslEngine, times(0)).wrap(any(ByteBuffer[].class), anyInt(), anyInt(), any(ByteBuffer.class));
        sslTransportLayer.endWriteBatch();
        verify(sslEngine, times(1)).wrap(any(ByteBuffer[].class), anyInt(), anyInt(), any(ByteBuffer.class));
        assertEquals(100, socket.size());

        // a full TLS record is written at once, the rest when the batch ends
        sslTransportLayer.startWriteBatch();
        assertEquals(20000, sslTransportLayer.write(ByteBuffer.wrap(expected, 100, 20000)));
        assertEquals(100 + MAX_RECORD_PLAINTEXT_SIZE, socket.size());
        sslTransportLayer.endWriteBatch();
        assertFalse(sslTransportLayer.hasPendingWrites());
        verify(sslEngine, times(3)).wrap(any(ByteBuffer[].class), anyInt(), anyInt(), any(ByteBuffer.class));
        assertArrayEquals(expected, socket.toByteArray());
    }

    @Test
    public void testWriteBatchWithFullSocket() throws IOException {
        SSLEngine sslEngine = mock(SSLEngine.class);
        SocketChannel socketChannel = mock(SocketChannel.class);
        SslTransportLayer sslTransportLayer = readyTransportLayer(sslEngine, socketChannel);
        when(socketChannel.write(any(ByteBuffer.class))).thenReturn(0);
        byte[] expected = fileContents(30000);
        ByteBuffer third = ByteBuffer.wrap(expected, 20000, 10000);

        sslTransportLayer.startWriteBatch();
        assertEquals(10000, sslTransportLayer.write(ByteBuffer.wrap(expected, 0, 10000)));
        // fills a TLS record, which the socket does not take
        assertEquals(10000, sslTransportLayer.write(ByteBuffer.wrap(expected, 10000, 10000)));
        assertEquals(0, sslTransportLayer.write(third));
        assertEquals(10000, third.remaining());
        sslTransportLayer.endWriteBatch();
        assertTrue(sslTransportLayer.hasPendingWrites());

        ByteArrayOutputStream socket = new ByteArrayOutputStream();
        when(socketChannel.write(any(ByteBuffer.class))).then(invocation -> {
            ByteBuffer buf = invocation.getArgument(0);
            byte[] bytes = new byte[buf.remaining()];
            buf.get(bytes);
            socket.write(bytes);
            return bytes.length;
        });

        sslTransportLayer.startWriteBatch();
        assertEquals(10000, sslTransportLayer.write(third));
        sslTransportLayer.endWriteBatch();
        assertFalse(sslTransportLayer.hasPendingWrites());
        assertArrayEquals(expected, socket.toByteArray());
    }

    /**
     * A transport layer that is ready to write. Like the engine of the JDK, its engine puts the bytes of the buffers
     * into one TLS record until the record is full, and takes a record only with room for a whole packet.
     */
    private static SslTransportLayer readyTransportLayer(SSLEngine sslEngine, SocketChannel socketChannel) throws IOException {
        int packetSize = MAX_RECORD_PLAINTEXT_SIZE + 325;
        SelectionKey selectionKey = mock(SelectionKey.class);
        when(selectionKey.channel()).thenReturn(socketChannel);
        SSLSession sslSession = mock(SSLSession.class);
        SslTransportLayer sslTransportLayer = spy(new SslTransportLayer(
                "test-channel",
                selectionKey,
                sslEngine,
                mock(ChannelMetadataRegistry.class)
        ));
        when(sslEngine.getSession()).thenReturn(sslSession);
        when(sslSession.getPacketBufferSize()).thenReturn(packetSize);
        sslTransportLayer.startHandshake(); // to initialize the buffers
        doReturn(true).when(sslTransportLayer).ready();

        when(sslEngine.wrap(any(ByteBuffer[].class), anyInt(), anyInt(), any(ByteBuffer.class))).then(invocation -> {
            ByteBuffer[] bufs = invocation.getArgument(0);
            int offset = invocation.getArgument(1);
            int length = invocation.getArgument(2);
            ByteBuffer dst = invocation.getArgument(3);
            if (dst.remaining() < packetSize)
                return new SSLEngineResult(SSLEngineResult.Status.BUFFER_OVERFLOW, SSLEngineResult.HandshakeStatus.NOT_HANDSHAKING, 0, 0);
            int wrapped = 0;
            for (int i = offset; i < offset + length; i++) {
                while (bufs[i].hasRemaining() && wrapped < MAX_RECORD_PLAINTEXT_SIZE) {
                    dst.put(bufs[i].get());
                    wrapped++;
                }
            }
            return new SSLEngineResult(SSLEngineResult.Status.OK, SSLEngineResult.HandshakeStatus.NOT_HANDSHAKING, wrapped, wrapped);
        });
        return sslTransportLayer;
    }

    @Test
    public void testScatteringRead() throws IOException {
        SSLEngine sslEngine = mock(SSLEngine.class);
        SelectionKey selectionKey = mock(SelectionKey.class);
        SslTransportLayer sslTransportLayer = spy(new SslTransportLayer(
                "test-channel",
                selectionKey,
                sslEngine,
                mock(ChannelMetadataRegistry.class)
        ));

        ByteBuffer mockSocket = ByteBuffer.wrap("Hello, World!".getBytes(StandardCharsets.UTF_8));
        when(sslTransportLayer.read(any(ByteBuffer.class))).then(invocation -> {
            ByteBuffer buf = invocation.getArgument(0);
            int read = buf.remaining();
            for (int i = 0; i < read; i++) {
                buf.put(mockSocket.get());
            }
            return read;
        });
        ByteBuffer[] dsts = {
                ByteBuffer.allocate(2),
                ByteBuffer.allocate(3),
                ByteBuffer.allocate(4)
        };

        assertEquals(7, sslTransportLayer.read(dsts, 1, 2));
        assertArrayEquals("Hel".getBytes(StandardCharsets.UTF_8), dsts[1].array());
        assertArrayEquals("lo, ".getBytes(StandardCharsets.UTF_8), dsts[2].array());
    }

    @Test
    public void testScatteringReadReturnsBytesReadBeforeEof() throws IOException {
        SslTransportLayer sslTransportLayer = spy(new SslTransportLayer(
                "test-channel",
                mock(SelectionKey.class),
                mock(SSLEngine.class),
                mock(ChannelMetadataRegistry.class)
        ));

        ByteBuffer mockSocket = ByteBuffer.wrap("Hel".getBytes(StandardCharsets.UTF_8));
        when(sslTransportLayer.read(any(ByteBuffer.class))).then(invocation -> {
            if (!mockSocket.hasRemaining())
                throw new EOFException("Peer sent close_notify");
            ByteBuffer buf = invocation.getArgument(0);
            int read = Math.min(buf.remaining(), mockSocket.remaining());
            for (int i = 0; i < read; i++) {
                buf.put(mockSocket.get());
            }
            return read;
        });
        ByteBuffer[] dsts = {ByteBuffer.allocate(3), ByteBuffer.allocate(4)};

        assertEquals(3, sslTransportLayer.read(dsts, 0, 2));
        assertArrayEquals("Hel".getBytes(StandardCharsets.UTF_8), dsts[0].array());
        assertThrows(EOFException.class, () -> sslTransportLayer.read(dsts, 1, 1));
    }

    @Test
    public void testHasBytesBufferedOnceInboundIsDone() {
        SSLEngine sslEngine = mock(SSLEngine.class);
        SslTransportLayer sslTransportLayer = spy(new SslTransportLayer(
                "test-channel",
                mock(SelectionKey.class),
                sslEngine,
                mock(ChannelMetadataRegistry.class)
        ));
        doReturn(true).when(sslTransportLayer).ready();
        assertFalse(sslTransportLayer.hasBytesBuffered());

        // Set by any read that unwraps a close_notify, including one that ends in an exception.
        when(sslEngine.isInboundDone()).thenReturn(true);
        assertTrue(sslTransportLayer.hasBytesBuffered());

        // Not after a local close or a handshake failure, which also close the engine's inbound side.
        doReturn(false).when(sslTransportLayer).ready();
        assertFalse(sslTransportLayer.hasBytesBuffered());
    }
}
