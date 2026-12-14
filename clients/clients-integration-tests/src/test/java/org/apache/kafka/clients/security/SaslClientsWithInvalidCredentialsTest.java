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
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.ScramCredentialInfo;
import org.apache.kafka.clients.admin.ScramMechanism;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.admin.UserScramCredentialUpsertion;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.GroupProtocol;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.SaslConfigs;
import org.apache.kafka.common.config.internals.BrokerSecurityConfigs;
import org.apache.kafka.common.errors.SaslAuthenticationException;
import org.apache.kafka.common.security.auth.SecurityProtocol;
import org.apache.kafka.common.security.scram.ScramLoginModule;
import org.apache.kafka.common.test.ClusterInstance;
import org.apache.kafka.common.test.api.ClusterConfigProperty;
import org.apache.kafka.common.test.api.ClusterTest;
import org.apache.kafka.common.test.api.ClusterTestDefaults;
import org.apache.kafka.common.test.api.Type;
import org.apache.kafka.common.utils.Time;
import org.apache.kafka.coordinator.group.GroupCoordinatorConfig;
import org.apache.kafka.coordinator.transaction.TransactionLogConfig;
import org.apache.kafka.metadata.authorizer.StandardAuthorizer;
import org.apache.kafka.test.TestUtils;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.function.Executable;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@ClusterTestDefaults(
    types = {Type.KRAFT},
    brokers = 1,
    serverProperties = {
        @ClusterConfigProperty(key = BrokerSecurityConfigs.SASL_ENABLED_MECHANISMS_CONFIG, value = SaslClientsWithInvalidCredentialsTest.ENABLED_MECHANISMS),
        @ClusterConfigProperty(key = BrokerSecurityConfigs.SASL_MECHANISM_INTER_BROKER_PROTOCOL_CONFIG, value = "PLAIN"),
        @ClusterConfigProperty(key = GroupCoordinatorConfig.OFFSETS_TOPIC_REPLICATION_FACTOR_CONFIG, value = "1"),
        @ClusterConfigProperty(key = TransactionLogConfig.TRANSACTIONS_TOPIC_REPLICATION_FACTOR_CONFIG, value = "1"),
        @ClusterConfigProperty(key = TransactionLogConfig.TRANSACTIONS_TOPIC_MIN_ISR_CONFIG, value = "1"),
        @ClusterConfigProperty(key = StandardAuthorizer.ALLOW_EVERYONE_IF_NO_ACL_IS_FOUND_CONFIG, value = "true")
    }
)
public class SaslClientsWithInvalidCredentialsTest {
    public static final String SASL_MECHANISM = "SCRAM-SHA-256";
    public static final String ENABLED_MECHANISMS = "PLAIN," + SASL_MECHANISM;

    private static final String CLIENT_USER = "scram-user";
    private static final String CLIENT_PASSWORD = "scram-user-secret";
    private static final String TOPIC = "topic";
    private static final int NUM_PARTITIONS = 1;
    private static final TopicPartition TP = new TopicPartition(TOPIC, 0);
    private static final Duration POLL_TIMEOUT = Duration.ofSeconds(1);
    private static final long AUTHENTICATION_FAILURE_TIMEOUT_MS = 5_000;

    private final ClusterInstance cluster;

    public SaslClientsWithInvalidCredentialsTest(ClusterInstance cluster) {
        this.cluster = cluster;
    }

    @BeforeEach
    public void setUp() throws InterruptedException {
        cluster.createTopic(TOPIC, NUM_PARTITIONS, (short) 1);
    }

    @ClusterTest(brokerSecurityProtocol = SecurityProtocol.SASL_PLAINTEXT)
    public void testIdempotentProducerWithAuthenticationFailure() throws InterruptedException {
        var configs = clientConfig(CLIENT_USER, Map.of(
            ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true
        ));
        try (Producer<byte[], byte[]> producer = cluster.producer(configs)) {
            verifyAuthenticationException(() -> sendOneRecord(producer, 10000));
            verifyAuthenticationException(() -> producer.partitionsFor(TOPIC));
            createScramCredential(CLIENT_USER);
        }

        try (Producer<byte[], byte[]> producer = cluster.producer(configs)) {
            TestUtils.retryOnExceptionWithTimeout(() -> sendOneRecord(producer, 15000));
        }
    }

    @ClusterTest(brokerSecurityProtocol = SecurityProtocol.SASL_PLAINTEXT)
    public void testNonIdempotentProducerWithAuthenticationFailure() throws InterruptedException {
        try (Producer<byte[], byte[]> producer = cluster.producer(clientConfig(CLIENT_USER, Map.of(
            ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, false
        )))) {
            verifyAuthenticationException(() -> sendOneRecord(producer, 10000));
            verifyAuthenticationException(() -> producer.partitionsFor(TOPIC));
            createScramCredential(CLIENT_USER);
            TestUtils.retryOnExceptionWithTimeout(() -> sendOneRecord(producer, 15000));
        }
    }

    @ClusterTest(brokerSecurityProtocol = SecurityProtocol.SASL_PLAINTEXT)
    public void testTransactionalProducerWithAuthenticationFailure() {
        try (Producer<byte[], byte[]> producer = cluster.producer(clientConfig(CLIENT_USER, Map.of(
            ProducerConfig.TRANSACTIONAL_ID_CONFIG, "txclient-1",
            ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true
        )))) {
            verifyAuthenticationException(producer::initTransactions);

            createScramCredential(CLIENT_USER);
            assertThrows(KafkaException.class, producer::initTransactions);
        }
    }

    @ClusterTest(brokerSecurityProtocol = SecurityProtocol.SASL_PLAINTEXT)
    public void testClassicConsumerWithAuthenticationFailure() throws InterruptedException {
        testConsumerWithAuthenticationFailure(GroupProtocol.CLASSIC);
    }

    @ClusterTest(brokerSecurityProtocol = SecurityProtocol.SASL_PLAINTEXT)
    public void testAsyncConsumerWithAuthenticationFailure() throws InterruptedException {
        testConsumerWithAuthenticationFailure(GroupProtocol.CONSUMER);
    }

    private void testConsumerWithAuthenticationFailure(GroupProtocol groupProtocol) throws InterruptedException {
        try (Consumer<byte[], byte[]> consumer = createConsumer(groupProtocol, true)) {
            consumer.subscribe(List.of(TOPIC));
            verifyConsumerAuthenticationFailure(consumer);
            verifyConsumerRecovery(consumer);
        }
    }

    @ClusterTest(brokerSecurityProtocol = SecurityProtocol.SASL_PLAINTEXT)
    public void testManualAssignmentClassicConsumerWithAuthenticationFailure() throws InterruptedException {
        testManualAssignmentConsumerWithAuthenticationFailure(GroupProtocol.CLASSIC);
    }

    @ClusterTest(brokerSecurityProtocol = SecurityProtocol.SASL_PLAINTEXT)
    public void testManualAssignmentAsyncConsumerWithAuthenticationFailure() throws InterruptedException {
        testManualAssignmentConsumerWithAuthenticationFailure(GroupProtocol.CONSUMER);
    }

    private void testManualAssignmentConsumerWithAuthenticationFailure(GroupProtocol groupProtocol) throws InterruptedException {
        try (Consumer<byte[], byte[]> consumer = createConsumer(groupProtocol, true)) {
            consumer.assign(List.of(TP));
            verifyConsumerAuthenticationFailure(consumer);
            verifyConsumerRecovery(consumer);
        }
    }

    @ClusterTest(brokerSecurityProtocol = SecurityProtocol.SASL_PLAINTEXT)
    public void testManualAssignmentClassicConsumerWithAutoCommitDisabledWithAuthenticationFailure() throws InterruptedException {
        testManualAssignmentConsumerWithAutoCommitDisabledWithAuthenticationFailure(GroupProtocol.CLASSIC);
    }

    @ClusterTest(brokerSecurityProtocol = SecurityProtocol.SASL_PLAINTEXT)
    public void testManualAssignmentAsyncConsumerWithAutoCommitDisabledWithAuthenticationFailure() throws InterruptedException {
        testManualAssignmentConsumerWithAutoCommitDisabledWithAuthenticationFailure(GroupProtocol.CONSUMER);
    }

    private void testManualAssignmentConsumerWithAutoCommitDisabledWithAuthenticationFailure(GroupProtocol groupProtocol) throws InterruptedException {
        try (Consumer<byte[], byte[]> consumer = createConsumer(groupProtocol, false)) {
            consumer.assign(List.of(TP));
            consumer.seek(TP, 0);
            verifyConsumerAuthenticationFailure(consumer);
            verifyConsumerRecovery(consumer);
        }
    }

    private void verifyConsumerAuthenticationFailure(Consumer<byte[], byte[]> consumer) {
        assertThrows(SaslAuthenticationException.class, () -> {
            var timer = Time.SYSTEM.timer(AUTHENTICATION_FAILURE_TIMEOUT_MS);
            while (timer.notExpired()) {
                consumer.poll(Duration.ofMillis(Math.min(POLL_TIMEOUT.toMillis(), timer.remainingMs())));
                timer.update();
            }
        }, "Consumer.poll() did not throw a SASL authentication exception within the timeout");
        verifyAuthenticationException(() -> consumer.partitionsFor(TOPIC));
    }

    private void verifyConsumerRecovery(Consumer<byte[], byte[]> consumer) throws InterruptedException {
        createScramCredential(CLIENT_USER);
        try (Producer<byte[], byte[]> producer = cluster.producer()) {
            assertDoesNotThrow(() -> sendOneRecord(producer, 15000));
        }
        TestUtils.waitForCondition(
            () -> {
                try {
                    return !consumer.poll(POLL_TIMEOUT).isEmpty();
                } catch (SaslAuthenticationException e) {
                    return false;
                }
            },
            "Consumer.poll() did not read the expected number of records within the timeout"
        );
    }

    @ClusterTest(brokerSecurityProtocol = SecurityProtocol.SASL_PLAINTEXT)
    public void testKafkaAdminClientWithAuthenticationFailure() throws InterruptedException {
        try (var admin = cluster.admin(clientConfig(CLIENT_USER, Map.of()))) {
            verifyAuthenticationException(() -> assertTopicDescription(admin));

            createScramCredential(CLIENT_USER);
            TestUtils.retryOnExceptionWithTimeout(() -> assertTopicDescription(admin));
        }
    }

    private void assertTopicDescription(Admin admin) throws InterruptedException {
        try {
            Map<String, TopicDescription> response = admin.describeTopics(List.of(TOPIC)).allTopicNames().get();
            assertEquals(Set.of(TOPIC), response.keySet());
            assertEquals(NUM_PARTITIONS, response.get(TOPIC).partitions().size());
        } catch (ExecutionException e) {
            throw (RuntimeException) e.getCause();
        }
    }

    private void createScramCredential(String userName) {
        try (var admin = cluster.admin()) {
            assertDoesNotThrow(() -> admin.alterUserScramCredentials(List.of(
                new UserScramCredentialUpsertion(
                    userName,
                    new ScramCredentialInfo(ScramMechanism.SCRAM_SHA_256, 4096),
                    CLIENT_PASSWORD
                )
            )).all().get());
        }
    }

    private Consumer<byte[], byte[]> createConsumer(GroupProtocol groupProtocol, boolean enableAutoCommit) {
        return cluster.consumer(clientConfig(CLIENT_USER, Map.of(
            ConsumerConfig.GROUP_PROTOCOL_CONFIG, groupProtocol.name(),
            ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, enableAutoCommit,
            ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest"
        )));
    }

    private Map<String, Object> clientConfig(String user, Map<String, Object> additionalConfigs) {
        Map<String, Object> configs = new HashMap<>(Map.of(
            CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, SecurityProtocol.SASL_PLAINTEXT.name,
            SaslConfigs.SASL_MECHANISM, SASL_MECHANISM,
            SaslConfigs.SASL_JAAS_CONFIG, ScramLoginModule.class.getName()
                + " required username=\"" + user + "\" password=\"" + CLIENT_PASSWORD + "\";"
        ));
        additionalConfigs.forEach(configs::putIfAbsent);
        return configs;
    }

    private void sendOneRecord(Producer<byte[], byte[]> producer, long maxWaitMs) throws InterruptedException, TimeoutException {
        ProducerRecord<byte[], byte[]> record = new ProducerRecord<>(
            TP.topic(),
            TP.partition(),
            "key".getBytes(StandardCharsets.UTF_8),
            "value".getBytes(StandardCharsets.UTF_8)
        );
        try {
            producer.send(record).get(maxWaitMs, TimeUnit.MILLISECONDS);
        } catch (ExecutionException e) {
            throw (RuntimeException) e.getCause();
        }
    }

    private void verifyAuthenticationException(Executable action) {
        long startMs = Time.SYSTEM.hiResClockMs();
        assertThrows(SaslAuthenticationException.class, action);
        long elapsedMs = Time.SYSTEM.hiResClockMs() - startMs;
        assertTrue(elapsedMs <= AUTHENTICATION_FAILURE_TIMEOUT_MS, "Authentication failure took too long, elapsed=" + elapsedMs);
    }

}
