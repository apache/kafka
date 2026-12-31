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
package org.apache.kafka.clients.consumer;

import org.apache.kafka.clients.ClientsTestUtils;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.config.SaslConfigs;
import org.apache.kafka.common.network.ListenerName;
import org.apache.kafka.common.security.auth.SecurityProtocol;
import org.apache.kafka.common.security.authenticator.LoginManager;
import org.apache.kafka.common.test.ClusterInstance;
import org.apache.kafka.common.test.api.AfterClusterStop;
import org.apache.kafka.common.test.api.BeforeClusterStart;
import org.apache.kafka.common.test.api.ClusterConfigProperty;
import org.apache.kafka.common.test.api.ClusterTest;
import org.apache.kafka.common.test.api.ClusterTestDefaults;
import org.apache.kafka.common.test.api.TestKitDefaults;
import org.apache.kafka.common.test.api.Type;
import org.apache.kafka.security.JaasTestUtils;
import org.apache.kafka.security.minikdc.MiniKdc;
import org.apache.kafka.test.TestUtils;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Timeout;

import java.io.File;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ExecutionException;

import static org.apache.kafka.clients.ClientsTestUtils.BaseConsumerTestcase.testClusterResourceListener;
import static org.apache.kafka.clients.ClientsTestUtils.BaseConsumerTestcase.testCoordinatorFailover;
import static org.apache.kafka.clients.ClientsTestUtils.BaseConsumerTestcase.testSimpleConsumption;
import static org.apache.kafka.clients.ClientsTestUtils.kdcThreads;
import static org.apache.kafka.clients.CommonClientConfigs.MAX_POLL_INTERVAL_MS_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.GROUP_PROTOCOL_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG;
import static org.apache.kafka.clients.consumer.SaslSslConsumerTest.MECHANISMS;
import static org.apache.kafka.common.config.internals.BrokerSecurityConfigs.SASL_ENABLED_MECHANISMS_CONFIG;
import static org.apache.kafka.common.config.internals.BrokerSecurityConfigs.SASL_MECHANISM_INTER_BROKER_PROTOCOL_CONFIG;
import static org.apache.kafka.coordinator.group.GroupCoordinatorConfig.GROUP_MIN_SESSION_TIMEOUT_MS_CONFIG;
import static org.apache.kafka.coordinator.group.GroupCoordinatorConfig.OFFSETS_TOPIC_PARTITIONS_CONFIG;
import static org.apache.kafka.security.JaasTestUtils.KAFKA_CLIENT_PRINCIPAL_UNQUALIFIED_NAME;
import static org.apache.kafka.security.JaasTestUtils.KAFKA_CLIENT_PRINCIPAL_UNQUALIFIED_NAME_2;
import static org.apache.kafka.security.JaasTestUtils.KAFKA_SERVER_PRINCIPAL_UNQUALIFIED_NAME;

@Timeout(600)
@ClusterTestDefaults(
    types = {Type.KRAFT},
    brokers = ClientsTestUtils.BaseConsumerTestcase.BROKER_COUNT,
    serverProperties = {
        @ClusterConfigProperty(key = OFFSETS_TOPIC_PARTITIONS_CONFIG, value = "1"),
        @ClusterConfigProperty(key = GROUP_MIN_SESSION_TIMEOUT_MS_CONFIG, value = "100"),
        @ClusterConfigProperty(key = SASL_ENABLED_MECHANISMS_CONFIG, value = MECHANISMS),
        @ClusterConfigProperty(key = SASL_MECHANISM_INTER_BROKER_PROTOCOL_CONFIG, value = MECHANISMS),
    }
)
public class SaslSslConsumerTest {

    private final ClusterInstance cluster;
    public static final String MECHANISMS = "GSSAPI";
    private MiniKdc kdc;
    private Optional<File> clientKeytabFile;

    public SaslSslConsumerTest(ClusterInstance cluster) {
        this.cluster = cluster;
    }

    @BeforeClusterStart
    Map<String, String> startKdc() throws Exception {
        // Important if tests leak consumers, producers or brokers
        LoginManager.closeAll();
        Optional<File> serverKeytabFile = Optional.of(TestUtils.tempFile());
        clientKeytabFile = Optional.of(TestUtils.tempFile());
        // init MiniKdc
        kdc = new MiniKdc(MiniKdc.createConfig(), TestUtils.tempDirectory());
        kdc.start();
        kdc.createPrincipal(
            serverKeytabFile.get(),
            List.of(KAFKA_SERVER_PRINCIPAL_UNQUALIFIED_NAME + "/localhost")
        );
        kdc.createPrincipal(
            clientKeytabFile.get(),
            List.of(KAFKA_CLIENT_PRINCIPAL_UNQUALIFIED_NAME, KAFKA_CLIENT_PRINCIPAL_UNQUALIFIED_NAME_2)
        );
        // The GSSAPI login module of the brokers, which needs the keytab created above, is passed as a server property
        String prefix = ListenerName.normalised(TestKitDefaults.DEFAULT_BROKER_LISTENER_NAME).saslMechanismConfigPrefix(MECHANISMS);
        return Map.of(
            prefix + SaslConfigs.SASL_JAAS_CONFIG,
            JaasTestUtils.kafkaServerSection(
                JaasTestUtils.KAFKA_SERVER_CONTEXT_NAME,
                List.of(MECHANISMS),
                serverKeytabFile
            ).getModules().get(0).toString()
        );
    }

    @BeforeEach
    public void beforeEach() throws InterruptedException, ExecutionException {
        // cluster.createTopic uses an admin without sasl.jaas.config, so the topic is created by an admin which has it
        try (Admin admin = cluster.admin(clientConfig(Map.of()))) {
            admin.createTopics(List.of(new NewTopic(
                ClientsTestUtils.BaseConsumerTestcase.TOPIC,
                2,
                (short) ClientsTestUtils.BaseConsumerTestcase.BROKER_COUNT
            ))).all().get();
        }
        cluster.waitTopicCreation(ClientsTestUtils.BaseConsumerTestcase.TOPIC, 2);
    }

    @AfterClusterStop
    void stopKdc() throws InterruptedException {
        if (kdc != null)
            kdc.stop();
        // Important if tests leak consumers, producers or brokers
        LoginManager.closeAll();
        // The cluster test fails if a thread started by the test is still alive, so wait for the threads of the KDC
        // to end.
        // TODO: remove this wait once KAFKA-21902 adds a grace period to the thread leak detection
        TestUtils.waitForCondition(() -> kdcThreads().isEmpty(),
            () -> "The threads of the KDC should end, but these are alive: " + kdcThreads());
    }

    /**
     * The cluster sets sasl.jaas.config only for PLAIN, so the GSSAPI login module, which needs the keytab
     * created in {@link #startKdc()}, is passed to every client explicitly.
     */
    private Map<String, Object> clientConfig(Map<String, Object> configs) {
        Map<String, Object> props = new HashMap<>(configs);
        props.put(SaslConfigs.SASL_JAAS_CONFIG, JaasTestUtils.clientLoginModule(MECHANISMS, clientKeytabFile));
        return props;
    }

    @ClusterTest(
        brokerSecurityProtocol = SecurityProtocol.SASL_SSL
    )
    public void testClassicConsumerSimpleConsumption() throws InterruptedException {
        testSimpleConsumption(cluster, clientConfig(Map.of()), clientConfig(Map.of(
            GROUP_PROTOCOL_CONFIG, GroupProtocol.CLASSIC.name().toLowerCase(Locale.ROOT))
        ));
    }

    @ClusterTest(
        brokerSecurityProtocol = SecurityProtocol.SASL_SSL
    )
    public void testAsyncConsumerSimpleConsumption() throws InterruptedException {
        testSimpleConsumption(cluster, clientConfig(Map.of()), clientConfig(Map.of(
            GROUP_PROTOCOL_CONFIG, GroupProtocol.CONSUMER.name().toLowerCase(Locale.ROOT))
        ));
    }

    @ClusterTest(
        brokerSecurityProtocol = SecurityProtocol.SASL_SSL
    )
    public void testClassicConsumerClusterResourceListener() throws InterruptedException {
        testClusterResourceListener(cluster, clientConfig(Map.of()), clientConfig(Map.of(
            GROUP_PROTOCOL_CONFIG, GroupProtocol.CLASSIC.name().toLowerCase(Locale.ROOT))
        ));
    }

    @ClusterTest(
        brokerSecurityProtocol = SecurityProtocol.SASL_SSL
    )
    public void testAsyncConsumerClusterResourceListener() throws InterruptedException {
        testClusterResourceListener(cluster, clientConfig(Map.of()), clientConfig(Map.of(
            GROUP_PROTOCOL_CONFIG, GroupProtocol.CONSUMER.name().toLowerCase(Locale.ROOT))
        ));
    }

    @ClusterTest(
        brokerSecurityProtocol = SecurityProtocol.SASL_SSL
    )
    public void testClassicConsumerCoordinatorFailover() throws InterruptedException {
        Map<String, Object> config = clientConfig(Map.of(
            GROUP_PROTOCOL_CONFIG, GroupProtocol.CLASSIC.name().toLowerCase(Locale.ROOT),
            SESSION_TIMEOUT_MS_CONFIG, 5001,
            HEARTBEAT_INTERVAL_MS_CONFIG, 1000,
            // Use higher poll timeout to avoid consumer leaving the group due to timeout
            MAX_POLL_INTERVAL_MS_CONFIG, 15000
        ));
        testCoordinatorFailover(cluster, config);
    }

    @ClusterTest(
        brokerSecurityProtocol = SecurityProtocol.SASL_SSL
    )
    public void testAsyncConsumerCoordinatorFailover() throws InterruptedException {
        Map<String, Object> config = clientConfig(Map.of(
            GROUP_PROTOCOL_CONFIG, GroupProtocol.CONSUMER.name().toLowerCase(Locale.ROOT),
            // Use higher poll timeout to avoid consumer leaving the group due to timeout
            MAX_POLL_INTERVAL_MS_CONFIG, 15000
        ));
        testCoordinatorFailover(cluster, config);
    }
}
