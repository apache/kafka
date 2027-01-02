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
package org.apache.kafka.clients.security;

import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.consumer.GroupProtocol;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.apache.kafka.common.network.ListenerName;
import org.apache.kafka.common.security.auth.AuthenticationContext;
import org.apache.kafka.common.security.auth.KafkaPrincipal;
import org.apache.kafka.common.security.auth.PlaintextAuthenticationContext;
import org.apache.kafka.common.security.authenticator.DefaultKafkaPrincipalBuilder;
import org.apache.kafka.common.test.ClusterInstance;
import org.apache.kafka.common.test.api.ClusterConfigProperty;
import org.apache.kafka.common.test.api.ClusterTest;
import org.apache.kafka.common.test.api.ClusterTestDefaults;
import org.apache.kafka.common.test.api.Type;
import org.apache.kafka.coordinator.group.GroupCoordinatorConfig;
import org.apache.kafka.metadata.authorizer.StandardAuthorizer;
import org.apache.kafka.network.SocketServerConfigs;
import org.apache.kafka.server.config.ReplicationConfigs;
import org.apache.kafka.server.config.ServerConfigs;
import org.apache.kafka.test.TestUtils;

import org.junit.jupiter.api.BeforeEach;

import java.util.Map;
import java.util.stream.Collectors;

import static org.apache.kafka.clients.security.BaseEndToEndAuthorizationTestcase.BROKER_COUNT;
import static org.apache.kafka.clients.security.BaseEndToEndAuthorizationTestcase.TOPIC_NAME;
import static org.apache.kafka.common.test.api.TestKitDefaults.BROKER_ID_OFFSET;
import static org.apache.kafka.common.test.api.TestKitDefaults.CONTROLLER_ID_OFFSET;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Uses separate listeners for client and inter-broker communication, and derives the principal
 * from the listener a connection was accepted on.
 */
@ClusterTestDefaults(
    types = {Type.KRAFT},
    brokers = BROKER_COUNT,
    serverProperties = {
        @ClusterConfigProperty(key = ServerConfigs.AUTHORIZER_CLASS_NAME_CONFIG, value = "org.apache.kafka.metadata.authorizer.StandardAuthorizer"),
        @ClusterConfigProperty(key = StandardAuthorizer.SUPER_USERS_CONFIG, value = "User:server"),
        @ClusterConfigProperty(id = CONTROLLER_ID_OFFSET, key = StandardAuthorizer.SUPER_USERS_CONFIG, value = "User:server;User:ANONYMOUS"),
        @ClusterConfigProperty(key = GroupCoordinatorConfig.OFFSETS_TOPIC_PARTITIONS_CONFIG, value = "1"),
        @ClusterConfigProperty(key = GroupCoordinatorConfig.OFFSETS_TOPIC_REPLICATION_FACTOR_CONFIG, value = "1"),
        @ClusterConfigProperty(id = BROKER_ID_OFFSET, key = SocketServerConfigs.LISTENERS_CONFIG, value = "CLIENT://localhost:0,SERVER://localhost:0"),
        @ClusterConfigProperty(key = SocketServerConfigs.LISTENER_SECURITY_PROTOCOL_MAP_CONFIG, value = "CLIENT:PLAINTEXT,SERVER:PLAINTEXT,CONTROLLER:PLAINTEXT"),
        @ClusterConfigProperty(key = ReplicationConfigs.INTER_BROKER_LISTENER_NAME_CONFIG, value = "SERVER"),
        @ClusterConfigProperty(
            key = "listener.name.client.principal.builder.class",
            value = "org.apache.kafka.clients.security.PlaintextEndToEndAuthorizationTest$TestClientPrincipalBuilder"),
        @ClusterConfigProperty(
            key = "listener.name.server.principal.builder.class",
            value = "org.apache.kafka.clients.security.PlaintextEndToEndAuthorizationTest$TestServerPrincipalBuilder")
    }
)
public class PlaintextEndToEndAuthorizationTest {
    private static final String CLIENT_LISTENER = "CLIENT";
    private static final String SERVER_LISTENER = "SERVER";

    // The last listener each principal builder was invoked for.
    private static volatile String clientListenerName;
    private static volatile String serverListenerName;

    private final ClusterInstance cluster;
    private EndToEndAuthorizationTestContext context;

    public static class TestClientPrincipalBuilder extends DefaultKafkaPrincipalBuilder {
        public TestClientPrincipalBuilder() {
            super(null, null);
        }

        @Override
        public KafkaPrincipal build(AuthenticationContext context) {
            clientListenerName = context.listenerName();
            if (context instanceof PlaintextAuthenticationContext && context.clientAddress() != null) {
                return new KafkaPrincipal(KafkaPrincipal.USER_TYPE, "client");
            }
            return KafkaPrincipal.ANONYMOUS;
        }
    }

    public static class TestServerPrincipalBuilder extends DefaultKafkaPrincipalBuilder {
        public TestServerPrincipalBuilder() {
            super(null, null);
        }

        @Override
        public KafkaPrincipal build(AuthenticationContext context) {
            serverListenerName = context.listenerName();
            if (context instanceof PlaintextAuthenticationContext) {
                return new KafkaPrincipal(KafkaPrincipal.USER_TYPE, "server");
            }
            return KafkaPrincipal.ANONYMOUS;
        }
    }

    public PlaintextEndToEndAuthorizationTest(ClusterInstance cluster) {
        this.cluster = cluster;
    }

    @BeforeEach
    public void setUp() throws Exception {
        // Every connection to the client listener is authenticated as the client principal, so the
        // superuser has to connect to the inter-broker listener.
        String serverBootstrapServers = cluster.brokers().values().stream()
            .map(broker -> "localhost:" + broker.boundPort(new ListenerName(SERVER_LISTENER)))
            .collect(Collectors.joining(","));
        context = new EndToEndAuthorizationTestContext(
            cluster,
            new KafkaPrincipal(KafkaPrincipal.USER_TYPE, "client"),
            Map.of(),
            Map.of(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, serverBootstrapServers)
        );
        BaseEndToEndAuthorizationTestcase.createTopicAsSuperuser(context);
    }

    @ClusterTest(brokerListener = CLIENT_LISTENER)
    public void testListenerName() {
        // Sending any request establishes a session on the client listener. The superuser has
        // already connected to the server listener in setUp().
        try (var producer = context.producer()) {
            TestUtils.assertFutureThrows(
                TopicAuthorizationException.class,
                producer.send(new ProducerRecord<>(TOPIC_NAME, new byte[0]))
            );
        }
        assertEquals(CLIENT_LISTENER, clientListenerName);
        assertEquals(SERVER_LISTENER, serverListenerName);
    }

    @ClusterTest(brokerListener = CLIENT_LISTENER)
    public void testClassicProduceConsumeViaAssign() throws Exception {
        BaseEndToEndAuthorizationTestcase.testProduceConsumeViaAssign(context, GroupProtocol.CLASSIC);
    }

    @ClusterTest(brokerListener = CLIENT_LISTENER)
    public void testConsumerProduceConsumeViaAssign() throws Exception {
        BaseEndToEndAuthorizationTestcase.testProduceConsumeViaAssign(context, GroupProtocol.CONSUMER);
    }

    @ClusterTest(brokerListener = CLIENT_LISTENER)
    public void testClassicProduceConsumeViaSubscribe() throws Exception {
        BaseEndToEndAuthorizationTestcase.testProduceConsumeViaSubscribe(context, GroupProtocol.CLASSIC);
    }

    @ClusterTest(brokerListener = CLIENT_LISTENER)
    public void testConsumerProduceConsumeViaSubscribe() throws Exception {
        BaseEndToEndAuthorizationTestcase.testProduceConsumeViaSubscribe(context, GroupProtocol.CONSUMER);
    }

    @ClusterTest(brokerListener = CLIENT_LISTENER)
    public void testClassicProduceConsumeWithWildcardAcls() throws Exception {
        BaseEndToEndAuthorizationTestcase.testProduceConsumeWithWildcardAcls(context, GroupProtocol.CLASSIC);
    }

    @ClusterTest(brokerListener = CLIENT_LISTENER)
    public void testConsumerProduceConsumeWithWildcardAcls() throws Exception {
        BaseEndToEndAuthorizationTestcase.testProduceConsumeWithWildcardAcls(context, GroupProtocol.CONSUMER);
    }

    @ClusterTest(brokerListener = CLIENT_LISTENER)
    public void testClassicProduceConsumeWithPrefixedAcls() throws Exception {
        BaseEndToEndAuthorizationTestcase.testProduceConsumeWithPrefixedAcls(context, GroupProtocol.CLASSIC);
    }

    @ClusterTest(brokerListener = CLIENT_LISTENER)
    public void testConsumerProduceConsumeWithPrefixedAcls() throws Exception {
        BaseEndToEndAuthorizationTestcase.testProduceConsumeWithPrefixedAcls(context, GroupProtocol.CONSUMER);
    }

    @ClusterTest(brokerListener = CLIENT_LISTENER)
    public void testClassicProduceConsumeTopicAutoCreateTopicCreateAcl() throws Exception {
        BaseEndToEndAuthorizationTestcase.testProduceConsumeTopicAutoCreateTopicCreateAcl(context, GroupProtocol.CLASSIC);
    }

    @ClusterTest(brokerListener = CLIENT_LISTENER)
    public void testConsumerProduceConsumeTopicAutoCreateTopicCreateAcl() throws Exception {
        BaseEndToEndAuthorizationTestcase.testProduceConsumeTopicAutoCreateTopicCreateAcl(context, GroupProtocol.CONSUMER);
    }

    @ClusterTest(brokerListener = CLIENT_LISTENER)
    public void testNoDescribeProduceOrConsumeWithoutTopicDescribeAclWithIdempotence() throws Exception {
        BaseEndToEndAuthorizationTestcase.testNoDescribeProduceOrConsumeWithoutTopicDescribeAcl(context, GroupProtocol.CLASSIC, true);
    }

    @ClusterTest(brokerListener = CLIENT_LISTENER)
    public void testNoDescribeProduceOrConsumeWithoutTopicDescribeAclWithoutIdempotence() throws Exception {
        BaseEndToEndAuthorizationTestcase.testNoDescribeProduceOrConsumeWithoutTopicDescribeAcl(context, GroupProtocol.CLASSIC, false);
    }

    @ClusterTest(brokerListener = CLIENT_LISTENER)
    public void testNoProduceWithDescribeAclWithIdempotence() throws Exception {
        BaseEndToEndAuthorizationTestcase.testNoProduceWithDescribeAcl(context, true);
    }

    @ClusterTest(brokerListener = CLIENT_LISTENER)
    public void testNoProduceWithDescribeAclWithoutIdempotence() throws Exception {
        BaseEndToEndAuthorizationTestcase.testNoProduceWithDescribeAcl(context, false);
    }

    @ClusterTest(brokerListener = CLIENT_LISTENER)
    public void testClassicNoConsumeWithoutDescribeAclViaAssign() throws Exception {
        BaseEndToEndAuthorizationTestcase.testNoConsumeWithoutDescribeAclViaAssign(context, GroupProtocol.CLASSIC);
    }

    @ClusterTest(brokerListener = CLIENT_LISTENER)
    public void testConsumerNoConsumeWithoutDescribeAclViaAssign() throws Exception {
        BaseEndToEndAuthorizationTestcase.testNoConsumeWithoutDescribeAclViaAssign(context, GroupProtocol.CONSUMER);
    }

    @ClusterTest(brokerListener = CLIENT_LISTENER)
    public void testClassicNoConsumeWithoutDescribeAclViaSubscribe() throws Exception {
        BaseEndToEndAuthorizationTestcase.testNoConsumeWithoutDescribeAclViaSubscribe(context, GroupProtocol.CLASSIC);
    }

    @ClusterTest(brokerListener = CLIENT_LISTENER)
    public void testConsumerNoConsumeWithoutDescribeAclViaSubscribe() throws Exception {
        BaseEndToEndAuthorizationTestcase.testNoConsumeWithoutDescribeAclViaSubscribe(context, GroupProtocol.CONSUMER);
    }

    @ClusterTest(brokerListener = CLIENT_LISTENER)
    public void testClassicNoConsumeWithDescribeAclViaAssign() throws Exception {
        BaseEndToEndAuthorizationTestcase.testNoConsumeWithDescribeAclViaAssign(context, GroupProtocol.CLASSIC);
    }

    @ClusterTest(brokerListener = CLIENT_LISTENER)
    public void testConsumerNoConsumeWithDescribeAclViaAssign() throws Exception {
        BaseEndToEndAuthorizationTestcase.testNoConsumeWithDescribeAclViaAssign(context, GroupProtocol.CONSUMER);
    }

    @ClusterTest(brokerListener = CLIENT_LISTENER)
    public void testClassicNoConsumeWithDescribeAclViaSubscribe() throws Exception {
        BaseEndToEndAuthorizationTestcase.testNoConsumeWithDescribeAclViaSubscribe(context, GroupProtocol.CLASSIC);
    }

    @ClusterTest(brokerListener = CLIENT_LISTENER)
    public void testConsumerNoConsumeWithDescribeAclViaSubscribe() throws Exception {
        BaseEndToEndAuthorizationTestcase.testNoConsumeWithDescribeAclViaSubscribe(context, GroupProtocol.CONSUMER);
    }

    @ClusterTest(brokerListener = CLIENT_LISTENER)
    public void testClassicNoGroupAcl() throws Exception {
        BaseEndToEndAuthorizationTestcase.testNoGroupAcl(context, GroupProtocol.CLASSIC);
    }

    @ClusterTest(brokerListener = CLIENT_LISTENER)
    public void testConsumerNoGroupAcl() throws Exception {
        BaseEndToEndAuthorizationTestcase.testNoGroupAcl(context, GroupProtocol.CONSUMER);
    }
}
