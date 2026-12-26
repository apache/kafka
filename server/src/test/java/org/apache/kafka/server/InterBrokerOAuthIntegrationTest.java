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

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.SaslConfigs;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.config.internals.BrokerSecurityConfigs;
import org.apache.kafka.common.network.ListenerName;
import org.apache.kafka.common.security.JaasUtils;
import org.apache.kafka.common.security.auth.SecurityProtocol;
import org.apache.kafka.common.security.authenticator.LoginManager;
import org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginCallbackHandler;
import org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule;
import org.apache.kafka.common.security.oauthbearer.OAuthBearerValidatorCallbackHandler;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.common.test.ClusterInstance;
import org.apache.kafka.common.test.api.AfterClusterStop;
import org.apache.kafka.common.test.api.BeforeClusterStart;
import org.apache.kafka.common.test.api.ClusterConfigProperty;
import org.apache.kafka.common.test.api.ClusterTest;
import org.apache.kafka.common.test.api.TestKitDefaults;
import org.apache.kafka.common.test.api.Type;
import org.apache.kafka.test.TestUtils;

import java.io.File;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import javax.security.auth.login.Configuration;

import no.nav.security.mock.oauth2.MockOAuth2Server;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Integration test for brokers that use OAUTHBEARER as the inter-broker SASL mechanism, configured as described in
 * the "Configuring Production Kafka Brokers" section of the security documentation.
 */
public class InterBrokerOAuthIntegrationTest {

    private static final String MECHANISM = "OAUTHBEARER";
    private static final String ISSUER_ID = "default";
    private static final int NUM_BROKERS = 3;

    private MockOAuth2Server oauthServer;
    private String tokenEndpointUrl;

    @BeforeClusterStart
    Map<String, String> startOAuthServer() throws Exception {
        oauthServer = new MockOAuth2Server();
        oauthServer.start();
        String jwksUrl = oauthServer.jwksUrl(ISSUER_ID).toString();
        tokenEndpointUrl = oauthServer.tokenEndpointUrl(ISSUER_ID).toString();

        // A static JAAS file without any login module options, and the allowed OAuth URLs
        File jaasFile = TestUtils.tempFile("KafkaServer {\n    " + OAuthBearerLoginModule.class.getName() + " required ;\n};\n");
        System.setProperty(JaasUtils.JAVA_LOGIN_CONFIG_PARAM, jaasFile.getAbsolutePath());
        Configuration.setConfiguration(null);
        System.setProperty(BrokerSecurityConfigs.ALLOWED_SASL_OAUTHBEARER_URLS_CONFIG, jwksUrl + "," + tokenEndpointUrl);

        String prefix = ListenerName.normalised(TestKitDefaults.DEFAULT_BROKER_LISTENER_NAME).saslMechanismConfigPrefix(MECHANISM);
        return Map.of(
            // Validate the tokens of incoming connections
            prefix + BrokerSecurityConfigs.SASL_SERVER_CALLBACK_HANDLER_CLASS_CONFIG, OAuthBearerValidatorCallbackHandler.class.getName(),
            prefix + SaslConfigs.SASL_OAUTHBEARER_JWKS_ENDPOINT_URL, jwksUrl,
            prefix + SaslConfigs.SASL_OAUTHBEARER_EXPECTED_AUDIENCE, ISSUER_ID,
            prefix + SaslConfigs.SASL_OAUTHBEARER_EXPECTED_ISSUER, oauthServer.issuerUrl(ISSUER_ID).toString(),
            // Retrieve a token for outgoing inter-broker connections
            prefix + SaslConfigs.SASL_LOGIN_CALLBACK_HANDLER_CLASS, OAuthBearerLoginCallbackHandler.class.getName(),
            prefix + SaslConfigs.SASL_OAUTHBEARER_TOKEN_ENDPOINT_URL, tokenEndpointUrl,
            prefix + SaslConfigs.SASL_OAUTHBEARER_CLIENT_CREDENTIALS_CLIENT_ID, "kafka-broker",
            prefix + SaslConfigs.SASL_OAUTHBEARER_CLIENT_CREDENTIALS_CLIENT_SECRET, "broker-secret");
    }

    @AfterClusterStop
    void stopOAuthServer() throws InterruptedException {
        if (oauthServer != null)
            oauthServer.shutdown();
        LoginManager.closeAll();
        System.clearProperty(JaasUtils.JAVA_LOGIN_CONFIG_PARAM);
        System.clearProperty(BrokerSecurityConfigs.ALLOWED_SASL_OAUTHBEARER_URLS_CONFIG);
        Configuration.setConfiguration(null);
        // The cluster test fails if a thread started by the test is still alive, so wait for the threads of the mock
        // server and for the keep-alive thread of the JDK HTTP client which the OAuth callback handlers use.
        // TODO: remove this wait once KAFKA-21902 adds a grace period to the thread leak detection
        TestUtils.waitForCondition(() -> oauthThreads().isEmpty(),
            () -> "The threads of the OAuth server and its HTTP connections should end, but these are alive: " + oauthThreads());
    }

    private static List<String> oauthThreads() {
        return Thread.getAllStackTraces().keySet().stream()
            .map(Thread::getName)
            .filter(name -> name.startsWith("MockWebServer") || name.equals("Keep-Alive-Timer"))
            .toList();
    }

    @ClusterTest(
        types = {Type.KRAFT},
        brokers = NUM_BROKERS,
        brokerSecurityProtocol = SecurityProtocol.SASL_PLAINTEXT,
        serverProperties = {
            @ClusterConfigProperty(key = BrokerSecurityConfigs.SASL_ENABLED_MECHANISMS_CONFIG, value = MECHANISM),
            @ClusterConfigProperty(key = BrokerSecurityConfigs.SASL_MECHANISM_INTER_BROKER_PROTOCOL_CONFIG, value = MECHANISM)
        }
    )
    public void testReplicationWithBrokerLoginCallbackHandler(ClusterInstance cluster) throws Exception {
        // min.insync.replicas equals the replication factor, so a send succeeds only if
        // the followers authenticate to the leader and replicate the record
        String topic = "inter-broker-replication-test";
        NewTopic newTopic = new NewTopic(topic, 1, (short) NUM_BROKERS)
            .configs(Map.of(TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG, String.valueOf(NUM_BROKERS)));
        try (Admin admin = cluster.admin(clientConfigs(Map.of()))) {
            admin.createTopics(List.of(newTopic)).all().get();
        }

        int numRecords = 10;
        try (Producer<String, String> producer = cluster.producer(clientConfigs(Map.of(
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName(),
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName())))) {
            for (int i = 0; i < numRecords; i++) {
                producer.send(new ProducerRecord<>(topic, "key-" + i, "value-" + i)).get();
            }
        }

        TopicPartition tp = new TopicPartition(topic, 0);
        List<ConsumerRecord<String, String>> records = new ArrayList<>();
        try (Consumer<String, String> consumer = cluster.consumer(clientConfigs(Map.of(
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName(),
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName())))) {
            consumer.assign(List.of(tp));
            TestUtils.waitForCondition(() -> {
                consumer.poll(Duration.ofMillis(100)).forEach(records::add);
                return records.size() >= numRecords;
            }, "Should consume " + numRecords + " records");
        }
        assertEquals(numRecords, records.size());
        for (int i = 0; i < numRecords; i++) {
            assertEquals("key-" + i, records.get(i).key());
            assertEquals("value-" + i, records.get(i).value());
        }
    }

    private Map<String, Object> clientConfigs(Map<String, Object> extraConfigs) {
        // The cluster sets the security protocol and the SASL mechanism of the clients
        Map<String, Object> configs = new HashMap<>(extraConfigs);
        configs.put(SaslConfigs.SASL_JAAS_CONFIG, OAuthBearerLoginModule.class.getName() + " required ;");
        configs.put(SaslConfigs.SASL_LOGIN_CALLBACK_HANDLER_CLASS, OAuthBearerLoginCallbackHandler.class.getName());
        configs.put(SaslConfigs.SASL_OAUTHBEARER_TOKEN_ENDPOINT_URL, tokenEndpointUrl);
        configs.put(SaslConfigs.SASL_OAUTHBEARER_CLIENT_CREDENTIALS_CLIENT_ID, "test-client");
        configs.put(SaslConfigs.SASL_OAUTHBEARER_CLIENT_CREDENTIALS_CLIENT_SECRET, "test-secret");
        return configs;
    }
}
