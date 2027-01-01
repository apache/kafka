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

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.Endpoint;
import org.apache.kafka.common.acl.AclBinding;
import org.apache.kafka.common.acl.AclBindingFilter;
import org.apache.kafka.common.config.AbstractConfig;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.common.config.SaslConfigs;
import org.apache.kafka.common.config.provider.EnvVarConfigProvider;
import org.apache.kafka.common.network.ListenerName;
import org.apache.kafka.common.security.auth.SecurityProtocol;
import org.apache.kafka.metadata.BrokerState;
import org.apache.kafka.metadata.properties.MetaPropertiesEnsemble;
import org.apache.kafka.network.SocketServerConfigs;
import org.apache.kafka.server.authorizer.AclCreateResult;
import org.apache.kafka.server.authorizer.AclDeleteResult;
import org.apache.kafka.server.authorizer.Action;
import org.apache.kafka.server.authorizer.AuthorizableRequestContext;
import org.apache.kafka.server.authorizer.AuthorizationResult;
import org.apache.kafka.server.authorizer.Authorizer;
import org.apache.kafka.server.authorizer.AuthorizerServerInfo;
import org.apache.kafka.server.config.ReplicationConfigs;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.apache.kafka.common.security.JaasUtils.JAVA_LOGIN_CONFIG_PARAM;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertThrowsExactly;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

@Tag("integration")
@Timeout(120)
public class KafkaClusterTestKitTest {
    @ParameterizedTest
    @ValueSource(ints = {0, -1})
    public void testCreateClusterWithBadNumDisksThrows(int disks) {
        IllegalArgumentException e = assertThrowsExactly(IllegalArgumentException.class, () -> new KafkaClusterTestKit.Builder(
            new TestKitNodes.Builder()
                .setNumBrokerNodes(1)
                .setNumDisksPerBroker(disks)
                .setNumControllerNodes(1)
                .build())
        );
        assertEquals("Invalid value for numDisksPerBroker", e.getMessage());
    }

    @Test
    public void testCreateClusterWithBadNumOfControllers() {
        IllegalArgumentException e = assertThrowsExactly(IllegalArgumentException.class, () -> new KafkaClusterTestKit.Builder(
            new TestKitNodes.Builder()
                .setNumBrokerNodes(1)
                .setNumControllerNodes(-1)
                .build())
        );
        assertEquals("Invalid negative value for numControllerNodes", e.getMessage());
    }

    @Test
    public void testCreateClusterWithBadNumOfBrokers() {
        IllegalArgumentException e = assertThrowsExactly(IllegalArgumentException.class, () -> new KafkaClusterTestKit.Builder(
            new TestKitNodes.Builder()
                .setNumBrokerNodes(-1)
                .setNumControllerNodes(1)
                .build())
        );
        assertEquals("Invalid negative value for numBrokerNodes", e.getMessage());
    }

    @Test
    public void testCreateClusterWithBadPerServerProperties() {
        Map<Integer, Map<String, String>> perServerProperties = new HashMap<>();
        perServerProperties.put(100, Map.of("foo", "foo1"));
        perServerProperties.put(200, Map.of("bar", "bar1"));

        IllegalArgumentException e = assertThrowsExactly(IllegalArgumentException.class, () -> new KafkaClusterTestKit.Builder(
            new TestKitNodes.Builder()
                .setNumBrokerNodes(1)
                .setNumControllerNodes(1)
                .setPerServerProperties(perServerProperties)
                .build())
        );
        assertEquals("Unknown server id 100, 200 in perServerProperties, the existent server ids are 0, 3000", e.getMessage());
    }

    @ParameterizedTest
    @CsvSource({
        "true,1,1,2", /* 1 combined node */
        "true,5,7,2", /* 5 combined nodes + 2 controllers */
        "true,7,5,2", /* 7 combined nodes */
        "false,1,1,2", /* 1 broker + 1 controller */
        "false,5,7,2", /* 5 brokers + 7 controllers */
        "false,7,5,2", /* 7 brokers + 5 controllers */
    })
    public void testCreateClusterFormatAndCloseWithMultipleLogDirs(boolean combined, int numBrokers, int numControllers, int numDisks) throws Exception {
        try (KafkaClusterTestKit cluster = new KafkaClusterTestKit.Builder(
            new TestKitNodes.Builder().
                setNumBrokerNodes(numBrokers).
                setNumDisksPerBroker(numDisks).
                setCombined(combined).
                setNumControllerNodes(numControllers).build()).build()) {

            TestKitNodes nodes = cluster.nodes();
            assertEquals(numBrokers, nodes.brokerNodes().size());
            assertEquals(numControllers, nodes.controllerNodes().size());

            Set<String> logDirs = new HashSet<>();
            nodes.brokerNodes().forEach((brokerId, node) -> {
                assertEquals(numDisks, node.logDataDirectories().size());
                Set<String> expectedDisks = IntStream.range(0, numDisks)
                        .mapToObj(i -> {
                            if (nodes.isCombined(node.id())) {
                                return String.format("combined_%d_%d", brokerId, i);
                            } else {
                                return String.format("broker_%d_data%d", brokerId, i);
                            }
                        }).collect(Collectors.toSet());
                assertEquals(
                    expectedDisks,
                    node.logDataDirectories().stream()
                        .map(p -> Paths.get(p).getFileName().toString())
                        .collect(Collectors.toSet())
                );
                logDirs.addAll(node.logDataDirectories());
            });

            nodes.controllerNodes().forEach((controllerId, node) -> {
                String expected = nodes.isCombined(node.id()) ? String.format("combined_%d_0", controllerId) : String.format("controller_%d", controllerId);
                assertEquals(expected, Paths.get(node.metadataDirectory()).getFileName().toString());
                logDirs.addAll(node.logDataDirectories());
            });

            cluster.format();
            logDirs.forEach(logDir ->
                assertTrue(Files.exists(Paths.get(logDir, MetaPropertiesEnsemble.META_PROPERTIES_NAME)))
            );
        }
    }

    @Test
    public void testCreateClusterWithSpecificBaseDir() throws Exception {
        Path baseDirectory = TestUtils.tempDirectory().toPath();
        try (KafkaClusterTestKit cluster = new KafkaClusterTestKit.Builder(
            new TestKitNodes.Builder().
                setBaseDirectory(baseDirectory).
                setNumBrokerNodes(1).
                setCombined(true).
                setNumControllerNodes(1).build()).build()) {
            assertEquals(baseDirectory.toFile().getAbsolutePath(), cluster.nodes().baseDirectory());
            cluster.nodes().controllerNodes().values().forEach(controller ->
                assertTrue(Paths.get(controller.metadataDirectory()).startsWith(baseDirectory)));
            cluster.nodes().brokerNodes().values().forEach(broker ->
                assertTrue(Paths.get(broker.metadataDirectory()).startsWith(baseDirectory)));
        }
    }

    @Test
    public void testCloseDeletesDefaultBaseDir() throws Exception {
        var nodes = new TestKitNodes.Builder()
            .setNumBrokerNodes(1)
            .setNumControllerNodes(1)
            .build();
        var baseDirectory = Paths.get(nodes.baseDirectory());
        try (var cluster = new KafkaClusterTestKit.Builder(nodes).build()) {
            assertTrue(Files.exists(baseDirectory));
        }
        assertFalse(Files.exists(baseDirectory));
    }

    @Test
    public void testRestartClusterFromSpecificBaseDir() throws Exception {
        var baseDirectory = TestUtils.tempDirectory().toPath();
        var nodes = new TestKitNodes.Builder()
            .setBaseDirectory(baseDirectory)
            .setNumBrokerNodes(1)
            .setNumControllerNodes(1)
            .build();
        try (var cluster = new KafkaClusterTestKit.Builder(nodes).build()) {
            cluster.format();
            cluster.startup();
            try (var admin = cluster.admin()) {
                admin.createTopics(List.of(new NewTopic("foo", 1, (short) 1))).all().get();
            }
        }
        assertTrue(Files.exists(baseDirectory));

        try (var cluster = new KafkaClusterTestKit.Builder(nodes).build()) {
            cluster.startup();
            try (var admin = cluster.admin()) {
                assertEquals(Set.of("foo"), admin.listTopics().names().get());
            }
        }
        assertTrue(Files.exists(baseDirectory));
    }

    @Test
    public void testFailedBuildDeletesDefaultBaseDir() {
        var nodes = new TestKitNodes.Builder()
            .setNumBrokerNodes(1)
            .setNumControllerNodes(1)
            .build();
        var builder = new KafkaClusterTestKit.Builder(nodes)
            .setConfigProp(SocketServerConfigs.NUM_NETWORK_THREADS_CONFIG, 0);
        assertThrows(ConfigException.class, builder::build);
        assertFalse(Files.exists(Paths.get(nodes.baseDirectory())));
    }

    @Test
    public void testFailedBuildKeepsSpecificBaseDir() {
        var baseDirectory = TestUtils.tempDirectory().toPath();
        var builder = new KafkaClusterTestKit.Builder(
            new TestKitNodes.Builder()
                .setBaseDirectory(baseDirectory)
                .setNumBrokerNodes(1)
                .setNumControllerNodes(1)
                .build())
            .setConfigProp(SocketServerConfigs.NUM_NETWORK_THREADS_CONFIG, 0);
        assertThrows(ConfigException.class, builder::build);
        assertTrue(Files.exists(baseDirectory));
    }

    @Test
    public void testExposedFaultHandlers() {
        TestKitNodes nodes = new TestKitNodes.Builder()
            .setNumBrokerNodes(1)
            .setNumControllerNodes(1)
            .build();
        try (KafkaClusterTestKit cluster = new KafkaClusterTestKit.Builder(nodes).build()) {
            assertNotNull(cluster.fatalFaultHandler(), "Fatal fault handler should not be null");
            assertNotNull(cluster.nonFatalFaultHandler(), "Non-fatal fault handler should not be null");
        } catch (Exception e) {
            fail("Failed to initialize cluster", e);
        }
    }

    @Test
    public void testCreateClusterAndClose() throws Exception {
        try (KafkaClusterTestKit cluster = new KafkaClusterTestKit.Builder(
            new TestKitNodes.Builder()
                .setNumBrokerNodes(1)
                .setNumControllerNodes(1)
                .build())
            .build()) {
            cluster.format();
            cluster.startup();
        }
    }

    public static class ListenerConfigProvider extends EnvVarConfigProvider {
        public ListenerConfigProvider() {
            super(Map.of("protocols", "BROKER:SASL_PLAINTEXT,QUORUM:SASL_PLAINTEXT", "extra", "EXTRA:SASL_PLAINTEXT"));
        }
    }

    @Test
    public void testListenerScopedJaasConfig() throws Exception {
        String originalConfig = System.getProperty(JAVA_LOGIN_CONFIG_PARAM);
        String user = JaasUtils.KAFKA_PLAIN_ADMIN;
        String password = "custom-password";
        String serverJaas = JaasUtils.plainLoginModule(user, password, false, Map.of(user, password)).toString();
        var nodes = new TestKitNodes.Builder()
            .setNumBrokerNodes(1)
            .setNumControllerNodes(1)
            .setBrokerListenerName(new ListenerName("BROKER"))
            .setControllerListenerName(new ListenerName("QUORUM"))
            .setBrokerSecurityProtocol(SecurityProtocol.SASL_PLAINTEXT)
            .setControllerSecurityProtocol(SecurityProtocol.SASL_PLAINTEXT)
            .setPerServerProperties(Map.of(0, Map.of(
                AbstractConfig.CONFIG_PROVIDERS_CONFIG, "test",
                AbstractConfig.CONFIG_PROVIDERS_CONFIG + ".test.class", ListenerConfigProvider.class.getName(),
                SocketServerConfigs.LISTENER_SECURITY_PROTOCOL_MAP_CONFIG, "${test:protocols}",
                "listener.name.broker.plain.sasl.jaas.config", serverJaas
            )))
            .build();
        try (var cluster = new KafkaClusterTestKit.Builder(nodes).build()) {
            cluster.format();
            cluster.startup();
            assertEquals(originalConfig, System.getProperty(JAVA_LOGIN_CONFIG_PARAM));

            cluster.restartBroker(0, Map.of(
                SocketServerConfigs.LISTENERS_CONFIG, "BROKER://localhost:0,EXTRA://localhost:0",
                SocketServerConfigs.LISTENER_SECURITY_PROTOCOL_MAP_CONFIG, "${test:protocols},${test:extra}"
            )).get(30, TimeUnit.SECONDS);

            String clientJaas = JaasUtils.plainLoginModule(user, password, false, Map.of()).toString();
            int extraPort = cluster.brokers().get(0).boundPort(new ListenerName("EXTRA"));
            try (var brokerAdmin = cluster.admin(Map.of(SaslConfigs.SASL_JAAS_CONFIG, clientJaas));
                 var extraAdmin = cluster.admin(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:" + extraPort))) {
                assertEquals(nodes.clusterId(), brokerAdmin.describeCluster().clusterId().get());
                assertEquals(nodes.clusterId(), extraAdmin.describeCluster().clusterId().get());
            }
        }
        assertEquals(originalConfig, System.getProperty(JAVA_LOGIN_CONFIG_PARAM));
    }

    @Test
    public void testCreateClusterAndRestartBrokerNode() throws Exception {
        try (KafkaClusterTestKit cluster = new KafkaClusterTestKit.Builder(
            new TestKitNodes.Builder()
                .setNumBrokerNodes(1)
                .setNumControllerNodes(1)
                .build())
            .build()) {
            cluster.format();
            cluster.startup();
            var broker = cluster.brokers().values().iterator().next();
            broker.shutdown();
            broker.startup();
        }
    }

    @Test
    public void testRestartBrokerFailure() throws Exception {
        try (KafkaClusterTestKit cluster = new KafkaClusterTestKit.Builder(
            new TestKitNodes.Builder()
                .setNumBrokerNodes(1)
                .setNumControllerNodes(1)
                .build()).build()) {
            cluster.format();
            cluster.startup();
            cluster.fatalFaultHandler().setIgnore(true);

            var restart = cluster.restartBroker(0, Map.of("authorizer.class.name", BadAuthorizer.class.getName()));
            ExecutionException exception = assertThrows(ExecutionException.class, () -> restart.get(30, TimeUnit.SECONDS));
            assertEquals("test authorizer exception", exception.getCause().getMessage());
            assertTrue(cluster.brokers().get(0).isShutdown());
        }
    }

    @Test
    public void testCreateClusterAndWaitForBrokerInRunningState() throws Exception {
        try (KafkaClusterTestKit cluster = new KafkaClusterTestKit.Builder(
            new TestKitNodes.Builder()
                .setNumBrokerNodes(1)
                .setNumControllerNodes(1)
                .build())
            .build()) {
            cluster.format();
            cluster.startup();
            TestUtils.waitForCondition(() -> cluster.brokers().get(0).brokerState() == BrokerState.RUNNING,
                "Broker never made it to RUNNING state.");
            TestUtils.waitForCondition(() -> cluster.raftManagers().get(0).client().leaderAndEpoch().leaderId().isPresent(),
                "RaftManager was not initialized.");
            try (Admin admin = cluster.admin()) {
                assertEquals(cluster.nodes().clusterId(),
                    admin.describeCluster().clusterId().get());
            }
        }
    }

    @Test
    public void testClusterWithLowerCaseListeners() throws Exception {
        try (KafkaClusterTestKit cluster = new KafkaClusterTestKit.Builder(
            new TestKitNodes.Builder()
                .setNumBrokerNodes(1)
                .setBrokerListenerName(new ListenerName("external"))
                .setNumControllerNodes(3)
                .build())
            .build()) {
            cluster.format();
            cluster.startup();
            cluster.brokers().forEach((brokerId, broker) -> {
                assertEquals(List.of("external://localhost:0"), broker.config().get(SocketServerConfigs.LISTENERS_CONFIG));
                assertEquals("external", broker.config().get(ReplicationConfigs.INTER_BROKER_LISTENER_NAME_CONFIG));
                assertEquals("external:PLAINTEXT,CONTROLLER:PLAINTEXT", broker.config().get(SocketServerConfigs.LISTENER_SECURITY_PROTOCOL_MAP_CONFIG));
            });
            TestUtils.waitForCondition(() -> cluster.brokers().get(0).brokerState() == BrokerState.RUNNING,
                "Broker never made it to RUNNING state.");
            TestUtils.waitForCondition(() -> cluster.raftManagers().get(0).client().leaderAndEpoch().leaderId().isPresent(),
                "RaftManager was not initialized.");
            try (Admin admin = cluster.admin()) {
                assertEquals(cluster.nodes().clusterId(),
                    admin.describeCluster().clusterId().get());
            }
        }
    }

    @Test
    public void testAuthorizerFailureFoundInControllerStartup() throws Exception {
        try (KafkaClusterTestKit cluster = new KafkaClusterTestKit.Builder(
            new TestKitNodes.Builder()
                .setNumControllerNodes(3).build())
            .setConfigProp("authorizer.class.name", BadAuthorizer.class.getName())
            .build()) {
            cluster.format();
            ExecutionException exception = assertThrows(ExecutionException.class,
                cluster::startup);
            assertEquals("java.lang.IllegalStateException: test authorizer exception",
                exception.getMessage());
            cluster.fatalFaultHandler().setIgnore(true);
        }
    }

    public static class BadAuthorizer implements Authorizer {
        // Default constructor needed for reflection object creation
        public BadAuthorizer() {
        }

        @Override
        public Map<Endpoint, ? extends CompletionStage<Void>> start(AuthorizerServerInfo serverInfo) {
            throw new IllegalStateException("test authorizer exception");
        }

        @Override
        public List<AuthorizationResult> authorize(AuthorizableRequestContext requestContext, List<Action> actions) {
            return null;
        }

        @Override
        public List<? extends CompletionStage<AclCreateResult>> createAcls(AuthorizableRequestContext requestContext,
            List<AclBinding> aclBindings) {
            return null;
        }

        @Override
        public List<? extends CompletionStage<AclDeleteResult>> deleteAcls(AuthorizableRequestContext requestContext,
            List<AclBindingFilter> aclBindingFilters) {
            return null;
        }

        @Override
        public Iterable<AclBinding> acls(AclBindingFilter filter) {
            return null;
        }

        @Override
        public void close() throws IOException {
        }

        @Override
        public void configure(Map<String, ?> configs) {
        }
    }
}
