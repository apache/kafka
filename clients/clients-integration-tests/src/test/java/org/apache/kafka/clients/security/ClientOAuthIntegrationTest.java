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

import org.apache.kafka.clients.ClientsTestUtils;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.GroupProtocol;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.common.config.SaslConfigs;
import org.apache.kafka.common.config.internals.BrokerSecurityConfigs;
import org.apache.kafka.common.errors.SaslAuthenticationException;
import org.apache.kafka.common.security.auth.SecurityProtocol;
import org.apache.kafka.common.security.oauthbearer.JwtRetriever;
import org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginCallbackHandler;
import org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule;
import org.apache.kafka.common.security.oauthbearer.OAuthBearerValidatorCallbackHandler;
import org.apache.kafka.common.test.ClusterInstance;
import org.apache.kafka.common.test.api.ClusterConfig;
import org.apache.kafka.common.test.api.ClusterTemplate;
import org.apache.kafka.common.test.api.TestKitDefaults;
import org.apache.kafka.common.test.api.Type;
import org.apache.kafka.coordinator.group.GroupCoordinatorConfig;
import org.apache.kafka.server.config.ServerConfigs;
import org.apache.kafka.test.TestUtils;

import com.nimbusds.jose.jwk.RSAKey;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Disabled;

import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.interfaces.RSAPublicKey;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

import no.nav.security.mock.oauth2.MockOAuth2Server;
import no.nav.security.mock.oauth2.OAuth2Config;
import no.nav.security.mock.oauth2.token.KeyProvider;
import no.nav.security.mock.oauth2.token.OAuth2TokenProvider;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

public class ClientOAuthIntegrationTest {

    private static final String ISSUER_ID = "default";
    private static final String MECHANISM = "OAUTHBEARER";

    // The mock server must be running before the brokers start, so it is shared by all tests in this class.
    private static MockOAuth2Server mockOAuthServer;
    private static KeyPair keyPair;

    private final ClusterInstance cluster;

    public ClientOAuthIntegrationTest(ClusterInstance cluster) {
        this.cluster = cluster;
    }

    @BeforeAll
    public static void setUp() throws Exception {
        KeyPairGenerator keyGen = KeyPairGenerator.getInstance("RSA");
        keyGen.initialize(2048);
        keyPair = keyGen.generateKeyPair();

        RSAKey rsaJwk = new RSAKey.Builder((RSAPublicKey) keyPair.getPublic())
            .privateKey(keyPair.getPrivate())
            .keyID("foo")
            .build();
        OAuth2TokenProvider tokenProvider = new OAuth2TokenProvider(new KeyProvider(List.of(rsaJwk)));
        mockOAuthServer = new MockOAuth2Server(new OAuth2Config(false, null, null, false, tokenProvider));
        mockOAuthServer.start();

        System.setProperty(BrokerSecurityConfigs.ALLOWED_SASL_OAUTHBEARER_URLS_CONFIG, tokenEndpointUrl() + "," + jwksUrl());
    }

    @AfterAll
    public static void tearDown() {
        if (mockOAuthServer != null)
            mockOAuthServer.shutdown();
        System.clearProperty(BrokerSecurityConfigs.ALLOWED_SASL_OAUTHBEARER_URLS_CONFIG);
    }

    @AfterEach
    public void clearAllowedFiles() {
        System.clearProperty(BrokerSecurityConfigs.ALLOWED_SASL_OAUTHBEARER_FILES_CONFIG);
    }

    static List<ClusterConfig> generator() {
        return List.of(clusterConfig(""));
    }

    // The JWKS endpoint of the mock server is plain HTTP, so these ssl.* options are never used to build
    // an SSL socket factory; they only exercise the broker's tokenless login path (KAFKA-21143).
    static List<ClusterConfig> jaasSslOptionsGenerator() {
        try {
            File truststore = TestUtils.tempFile();
            return List.of(clusterConfig("ssl.truststore.location=\"" + truststore.getAbsolutePath() + "\" " +
                "ssl.truststore.type=\"PKCS12\" ssl.truststore.password=\"changeit\""));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static ClusterConfig clusterConfig(String brokerJaasOptions) {
        String prefix = "listener.name." + TestKitDefaults.DEFAULT_BROKER_LISTENER_NAME.toLowerCase(Locale.ROOT) + ".oauthbearer.";
        return ClusterConfig.defaultBuilder()
            .setTypes(Set.of(Type.KRAFT))
            .setBrokers(3)
            .setBrokerSecurityProtocol(SecurityProtocol.SASL_PLAINTEXT)
            .setServerProperties(Map.of(
                GroupCoordinatorConfig.OFFSETS_TOPIC_PARTITIONS_CONFIG, "1",
                // Inter-broker and admin traffic of the test kit keep using PLAIN; clients in this test use OAUTHBEARER.
                BrokerSecurityConfigs.SASL_ENABLED_MECHANISMS_CONFIG, "PLAIN," + MECHANISM,
                BrokerSecurityConfigs.SASL_MECHANISM_INTER_BROKER_PROTOCOL_CONFIG, "PLAIN",
                // The test kit enables an ACL authorizer for PLAIN, but the OAuth principals have no ACLs.
                ServerConfigs.AUTHORIZER_CLASS_NAME_CONFIG, "",
                prefix + SaslConfigs.SASL_JAAS_CONFIG, OAuthBearerLoginModule.class.getName() + " required " + brokerJaasOptions + ";",
                prefix + SaslConfigs.SASL_OAUTHBEARER_EXPECTED_AUDIENCE, ISSUER_ID,
                prefix + SaslConfigs.SASL_OAUTHBEARER_EXPECTED_ISSUER, mockOAuthServer.issuerUrl(ISSUER_ID).toString(),
                prefix + SaslConfigs.SASL_OAUTHBEARER_JWKS_ENDPOINT_URL, jwksUrl(),
                prefix + BrokerSecurityConfigs.SASL_SERVER_CALLBACK_HANDLER_CLASS_CONFIG, OAuthBearerValidatorCallbackHandler.class.getName()
            ))
            .build();
    }

    @ClusterTemplate("generator")
    public void testBasicClientCredentials() {
        assertClientsCreated(clientCredentialsConfigs());
    }

    @ClusterTemplate("jaasSslOptionsGenerator")
    public void testBrokerStartsWithJaasSslOptionsForJwks() throws Exception {
        assertProduceConsume("jaas-ssl-options-test", clientCredentialsConfigs());
    }

    @ClusterTemplate("generator")
    public void testBasicJwtBearer() throws Exception {
        File assertionFile = issuedJwtFile();
        Map<String, Object> configs = jwtBearerConfigs();
        configs.put(SaslConfigs.SASL_OAUTHBEARER_ASSERTION_FILE, assertionFile.getAbsolutePath());

        assertClientsCreated(configs);
    }

    @ClusterTemplate("generator")
    public void testBasicJwtBearer2() throws Exception {
        File privateKeyFile = privateKeyFile();
        Map<String, Object> configs = jwtBearerConfigs();
        configs.put(SaslConfigs.SASL_OAUTHBEARER_ASSERTION_PRIVATE_KEY_FILE, privateKeyFile.getPath());
        configs.put(SaslConfigs.SASL_OAUTHBEARER_ASSERTION_CLAIM_AUD, "default");
        configs.put(SaslConfigs.SASL_OAUTHBEARER_ASSERTION_CLAIM_SUB, "kafka-client-test-sub");
        configs.put(SaslConfigs.SASL_OAUTHBEARER_SCOPE, "default");

        assertClientsCreated(configs);
    }

    @Disabled("KAFKA-19394: Failure in ConsumerNetworkThread.initializeResources() can cause hangs on AsyncKafkaConsumer.close()")
    @ClusterTemplate("generator")
    public void testJwtBearerWithMalformedAssertionFile() throws Exception {
        // Create the assertion file, but fill it with non-JWT garbage.
        File assertionFile = TestUtils.tempFile("CQEN*)Q#F)&)^#QNC");
        System.setProperty(BrokerSecurityConfigs.ALLOWED_SASL_OAUTHBEARER_FILES_CONFIG, assertionFile.getAbsolutePath());
        Map<String, Object> configs = jwtBearerConfigs();
        configs.put(SaslConfigs.SASL_OAUTHBEARER_ASSERTION_FILE, assertionFile.getAbsolutePath());

        assertClientsFailToCreate(KafkaException.class, configs);
    }

    @Disabled("KAFKA-19394: Failure in ConsumerNetworkThread.initializeResources() can cause hangs on AsyncKafkaConsumer.close()")
    @ClusterTemplate("generator")
    public void testJwtBearerWithEmptyAssertionFile() throws Exception {
        // Create the assertion file, but leave it empty.
        File assertionFile = TestUtils.tempFile();
        System.setProperty(BrokerSecurityConfigs.ALLOWED_SASL_OAUTHBEARER_FILES_CONFIG, assertionFile.getAbsolutePath());
        Map<String, Object> configs = jwtBearerConfigs();
        configs.put(SaslConfigs.SASL_OAUTHBEARER_ASSERTION_FILE, assertionFile.getAbsolutePath());

        assertClientsFailToCreate(KafkaException.class, configs);
    }

    @Disabled("KAFKA-19394: Failure in ConsumerNetworkThread.initializeResources() can cause hangs on AsyncKafkaConsumer.close()")
    @ClusterTemplate("generator")
    public void testJwtBearerWithMissingAssertionFile() {
        Map<String, Object> configs = jwtBearerConfigs();
        configs.put(SaslConfigs.SASL_OAUTHBEARER_ASSERTION_FILE, "/this/does/not/exist.txt");

        assertClientsFailToCreate(KafkaException.class, configs);
    }

    @ClusterTemplate("generator")
    public void testUnsupportedJwtRetriever() {
        Map<String, Object> configs = oauthConfigs();
        configs.put(SaslConfigs.SASL_OAUTHBEARER_JWT_RETRIEVER_CLASS, "org.apache.kafka.common.security.oauthbearer.ThisIsNotARealJwtRetriever");

        assertClientsFailToCreate(ConfigException.class, configs);
    }

    @ClusterTemplate("generator")
    public void testAuthenticationErrorOnTamperedJwt() {
        Map<String, Object> configs = oauthConfigs();
        configs.put(SaslConfigs.SASL_OAUTHBEARER_JWT_RETRIEVER_CLASS, TamperedJwtRetriever.class.getName());
        TopicPartition tp = new TopicPartition("test-topic", 0);

        try (Admin admin = cluster.admin(configs)) {
            TestUtils.assertFutureThrows(SaslAuthenticationException.class, admin.describeCluster().clusterId());
        }
        try (Producer<byte[], byte[]> producer = cluster.producer(configs)) {
            assertThrows(SaslAuthenticationException.class, () -> producer.partitionsFor(tp.topic()));
        }
        for (GroupProtocol groupProtocol : GroupProtocol.values()) {
            try (Consumer<byte[], byte[]> consumer = cluster.consumer(withGroupProtocol(configs, groupProtocol))) {
                consumer.assign(Set.of(tp));
                assertThrows(SaslAuthenticationException.class, () -> consumer.position(tp));
            }
        }
    }

    @ClusterTemplate("generator")
    public void testClientAssertionProduceConsume() throws Exception {
        File privateKeyFile = privateKeyFile();
        Map<String, Object> configs = oauthConfigs();
        configs.put(SaslConfigs.SASL_OAUTHBEARER_ASSERTION_PRIVATE_KEY_FILE, privateKeyFile.getPath());
        configs.put(SaslConfigs.SASL_OAUTHBEARER_ASSERTION_CLAIM_ISS, "kafka-e2e-test");
        configs.put(SaslConfigs.SASL_OAUTHBEARER_ASSERTION_CLAIM_AUD, "default");
        configs.put(SaslConfigs.SASL_OAUTHBEARER_ASSERTION_CLAIM_SUB, "kafka-e2e-test");
        configs.put(SaslConfigs.SASL_OAUTHBEARER_SCOPE, "default");

        assertProduceConsume("client-assertion-test", configs);
    }

    @ClusterTemplate("generator")
    public void testClientAssertionFileBasedProduceConsume() throws Exception {
        File assertionFile = issuedJwtFile();
        Map<String, Object> configs = oauthConfigs();
        configs.put(SaslConfigs.SASL_OAUTHBEARER_ASSERTION_FILE, assertionFile.getAbsolutePath());

        assertProduceConsume("file-assertion-test", configs);
    }

    @ClusterTemplate("generator")
    public void testClientAssertionAdminOperations() throws Exception {
        File privateKeyFile = privateKeyFile();
        Map<String, Object> configs = oauthConfigs();
        configs.put(SaslConfigs.SASL_OAUTHBEARER_ASSERTION_PRIVATE_KEY_FILE, privateKeyFile.getPath());
        configs.put(SaslConfigs.SASL_OAUTHBEARER_ASSERTION_CLAIM_ISS, "kafka-admin-test");
        configs.put(SaslConfigs.SASL_OAUTHBEARER_ASSERTION_CLAIM_AUD, "default");
        configs.put(SaslConfigs.SASL_OAUTHBEARER_ASSERTION_CLAIM_SUB, "kafka-admin-test");
        configs.put(SaslConfigs.SASL_OAUTHBEARER_SCOPE, "default");
        String topic = "admin-assertion-test";

        try (Admin admin = cluster.admin(configs)) {
            assertNotNull(admin.describeCluster().clusterId().get());

            admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1))).all().get();
            cluster.waitTopicCreation(topic, 1);

            assertNotNull(admin.describeTopics(List.of(topic)).allTopicNames().get().get(topic));
        }
    }

    private void assertClientsCreated(Map<String, Object> configs) {
        assertDoesNotThrow(() -> cluster.producer(configs).close());
        for (GroupProtocol groupProtocol : GroupProtocol.values())
            assertDoesNotThrow(() -> cluster.consumer(withGroupProtocol(configs, groupProtocol)).close());
        assertDoesNotThrow(() -> cluster.admin(configs).close());
    }

    private void assertClientsFailToCreate(Class<? extends Throwable> exceptionClass, Map<String, Object> configs) {
        assertThrows(exceptionClass, () -> cluster.producer(configs));
        for (GroupProtocol groupProtocol : GroupProtocol.values())
            assertThrows(exceptionClass, () -> cluster.consumer(withGroupProtocol(configs, groupProtocol)));
        assertThrows(exceptionClass, () -> cluster.admin(configs));
    }

    private void assertProduceConsume(String topic, Map<String, Object> configs) throws Exception {
        try (Admin admin = cluster.admin(configs);
             Producer<byte[], byte[]> producer = cluster.producer(configs)) {
            admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1))).all().get();
            producer.send(new ProducerRecord<>(topic, "key".getBytes(), "value".getBytes())).get();
        }

        for (GroupProtocol groupProtocol : GroupProtocol.values()) {
            try (Consumer<byte[], byte[]> consumer = cluster.consumer(withGroupProtocol(configs, groupProtocol))) {
                consumer.subscribe(List.of(topic));
                List<ConsumerRecord<byte[], byte[]>> records = ClientsTestUtils.consumeRecords(consumer, 1);
                assertEquals(1, records.size());
                assertEquals("value", new String(records.get(0).value()));
            }
        }
    }

    private static Map<String, Object> withGroupProtocol(Map<String, Object> configs, GroupProtocol groupProtocol) {
        Map<String, Object> result = new HashMap<>(configs);
        result.put(ConsumerConfig.GROUP_PROTOCOL_CONFIG, groupProtocol.name().toLowerCase(Locale.ROOT));
        return result;
    }

    private static Map<String, Object> oauthConfigs() {
        Map<String, Object> configs = new HashMap<>();
        configs.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, SecurityProtocol.SASL_PLAINTEXT.name);
        configs.put(SaslConfigs.SASL_MECHANISM, MECHANISM);
        configs.put(SaslConfigs.SASL_JAAS_CONFIG, OAuthBearerLoginModule.class.getName() + " required ;");
        configs.put(SaslConfigs.SASL_LOGIN_CALLBACK_HANDLER_CLASS, OAuthBearerLoginCallbackHandler.class.getName());
        configs.put(SaslConfigs.SASL_OAUTHBEARER_TOKEN_ENDPOINT_URL, tokenEndpointUrl());
        return configs;
    }

    private static Map<String, Object> clientCredentialsConfigs() {
        Map<String, Object> configs = oauthConfigs();
        configs.put(SaslConfigs.SASL_OAUTHBEARER_CLIENT_CREDENTIALS_CLIENT_ID, "test-client");
        configs.put(SaslConfigs.SASL_OAUTHBEARER_CLIENT_CREDENTIALS_CLIENT_SECRET, "test-secret");
        return configs;
    }

    private static Map<String, Object> jwtBearerConfigs() {
        Map<String, Object> configs = oauthConfigs();
        configs.put(SaslConfigs.SASL_OAUTHBEARER_JWT_RETRIEVER_CLASS, "org.apache.kafka.common.security.oauthbearer.JwtBearerJwtRetriever");
        return configs;
    }

    private static String tokenEndpointUrl() {
        return mockOAuthServer.tokenEndpointUrl(ISSUER_ID).url().toString();
    }

    private static String jwksUrl() {
        return mockOAuthServer.jwksUrl(ISSUER_ID).url().toString();
    }

    private static File issuedJwtFile() throws Exception {
        String jwt = mockOAuthServer.issueToken(ISSUER_ID, "jdoe", "someaudience", Map.of("scope", "test")).serialize();
        File file = TestUtils.tempFile(jwt);
        System.setProperty(BrokerSecurityConfigs.ALLOWED_SASL_OAUTHBEARER_FILES_CONFIG, file.getAbsolutePath());
        return file;
    }

    private static File privateKeyFile() throws Exception {
        File file = TestUtils.tempFile(Base64.getEncoder().encodeToString(keyPair.getPrivate().getEncoded()));
        System.setProperty(BrokerSecurityConfigs.ALLOWED_SASL_OAUTHBEARER_FILES_CONFIG, file.getAbsolutePath());
        return file;
    }

    public static class TamperedJwtRetriever implements JwtRetriever {
        @Override
        public String retrieve() {
            return "eyJhbGciOiAiSFMyNTYiLCAidHlwIjogIkpXVCJ9.eyJzdWIiOiAiMTIzNDU2Nzg5MCIsICJuYW1lIjogIkpvaG4gRG9lIiwgInJvbGUiOiAiYWRtaW4iLCAiaWF0IjogMTUxNjIzOTAyMiwgImV4cCI6IDE5MTYyMzkwMjJ9.vVT5ylQCGvb0B-wv1YXHjmlMd-DZKCThUt5-enry_sA";
        }
    }
}
