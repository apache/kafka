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

import kafka.server.KafkaBroker;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.GroupProtocol;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.Metric;
import org.apache.kafka.common.MetricName;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.SaslConfigs;
import org.apache.kafka.common.errors.InvalidTopicException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.apache.kafka.common.security.auth.SecurityProtocol;
import org.apache.kafka.common.security.authenticator.TestJaasConfig;
import org.apache.kafka.common.test.ClusterInstance;
import org.apache.kafka.common.test.api.ClusterConfigProperty;
import org.apache.kafka.common.test.api.ClusterTest;
import org.apache.kafka.common.test.api.ClusterTestDefaults;
import org.apache.kafka.common.test.api.Type;
import org.apache.kafka.server.config.ServerLogConfigs;
import org.apache.kafka.server.log.remote.storage.RemoteLogManagerConfig;
import org.apache.kafka.server.log.remote.storage.RemoteStorageMetrics;
import org.apache.kafka.server.metrics.KafkaYammerMetrics;
import org.apache.kafka.test.TestUtils;

import com.yammer.metrics.core.Gauge;
import com.yammer.metrics.core.Histogram;
import com.yammer.metrics.core.Meter;

import org.junit.jupiter.api.extension.AfterEachCallback;
import org.junit.jupiter.api.extension.BeforeEachCallback;
import org.junit.jupiter.api.extension.RegisterExtension;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

@ClusterTestDefaults(
    types = Type.KRAFT,
    brokers = 1,
    serverProperties = {
        @ClusterConfigProperty(key = ServerLogConfigs.AUTO_CREATE_TOPICS_ENABLE_CONFIG, value = "false")
    }
)
public class MetricsTest {
    // Class-level extensions run outside the cluster's per-invocation start and stop callbacks.
    @RegisterExtension
    static final BeforeEachCallback BEFORE_CLUSTER_START = context ->
        verifyNoRequestMetrics("Request metrics not removed in a previous test");

    @RegisterExtension
    static final AfterEachCallback AFTER_CLUSTER_STOP = context ->
        verifyNoRequestMetrics("Request metrics not removed in this test");

    private final ClusterInstance cluster;

    MetricsTest(ClusterInstance cluster) {
        this.cluster = cluster;
    }

    /**
     * Verifies some of the metrics of producer, consumer as well as server with remote storage enabled.
     */
    @ClusterTest(
        brokerSecurityProtocol = SecurityProtocol.SASL_PLAINTEXT,
        serverProperties = {
            @ClusterConfigProperty(key = RemoteLogManagerConfig.REMOTE_LOG_STORAGE_SYSTEM_ENABLE_PROP, value = "true"),
            @ClusterConfigProperty(key = RemoteLogManagerConfig.REMOTE_STORAGE_MANAGER_CLASS_NAME_PROP, value = "org.apache.kafka.server.log.remote.storage.NoOpRemoteStorageManager"),
            @ClusterConfigProperty(key = RemoteLogManagerConfig.REMOTE_LOG_METADATA_MANAGER_CLASS_NAME_PROP, value = "org.apache.kafka.server.log.remote.storage.NoOpRemoteLogMetadataManager")
        }
    )
    public void testMetricsWithRemoteStorageEnabled() throws Exception {
        verifyMetrics(true);
    }

    /**
     * Verifies some of the metrics of producer, consumer as well as server with remote storage disabled.
     */
    @ClusterTest(brokerSecurityProtocol = SecurityProtocol.SASL_PLAINTEXT)
    public void testMetricsWithRemoteStorageDisabled() throws Exception {
        verifyMetrics(false);
    }

    private void verifyMetrics(boolean systemRemoteStorageEnabled) throws Exception {
        var topic = "mytopic";
        cluster.createTopic(topic, 1, (short) 1);
        var tp = new TopicPartition(topic, 0);

        // Produce and consume some records
        int numRecords = 10;
        int recordSize = 100000;
        Map<String, Object> producerOverrides = Map.of(
            ProducerConfig.LINGER_MS_CONFIG, "10",
            // Use gzip so the broker records temporary memory used to decompress records during validation.
            ProducerConfig.COMPRESSION_TYPE_CONFIG, "gzip"
        );
        Map<String, Object> consumerOverrides = Map.of(
            ConsumerConfig.GROUP_PROTOCOL_CONFIG, GroupProtocol.CLASSIC.name,
            ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false
        );

        try (var producer = cluster.<byte[], byte[]>producer(producerOverrides);
             var consumer = cluster.<byte[], byte[]>consumer(consumerOverrides)) {
            sendRecords(producer, numRecords, recordSize, tp);

            consumer.assign(List.of(tp));
            consumer.seek(tp, 0);
            int received = 0;
            long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(TestUtils.DEFAULT_MAX_WAIT_MS);
            do {
                received += consumer.poll(Duration.ofMillis(100)).count();
            } while (received < numRecords && System.nanoTime() < deadline);
            assertEquals(numRecords, received, "Unexpected number of records consumed");

            verifyKafkaRateMetricsHaveCumulativeCount(producer, consumer);
            verifyClientVersionMetrics(consumer.metrics(), "Consumer");
            verifyClientVersionMetrics(producer.metrics(), "Producer");

            var server = cluster.brokers().values().iterator().next();
            verifyBrokerMessageMetrics(recordSize);
            verifyBrokerErrorMetrics(consumerOverrides);

            generateAuthenticationFailure(tp);
            verifyBrokerAuthenticationMetrics(server);
            verifyRemoteStorageMetrics(systemRemoteStorageEnabled);
        }
    }

    private void sendRecords(Producer<byte[], byte[]> producer, int numRecords, int recordSize, TopicPartition tp) {
        byte[] bytes = new byte[recordSize];
        for (int i = 0; i < numRecords; i++) {
            var record = new ProducerRecord<>(tp.topic(), tp.partition(), (long) i, ("key " + i).getBytes(StandardCharsets.UTF_8), bytes);
            producer.send(record);
        }
        producer.flush();
    }

    // Create a producer that fails authentication to verify authentication failure metrics
    private void generateAuthenticationFailure(TopicPartition tp) throws InterruptedException {
        Map<String, Object> producerOverrides = Map.of(
            ProducerConfig.ACKS_CONFIG, "0",
            ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 1000,
            ProducerConfig.MAX_BLOCK_MS_CONFIG, 1000,
            SaslConfigs.SASL_JAAS_CONFIG, TestJaasConfig.jaasConfigProperty(cluster.clientSaslMechanism(), "badUser", "badPass")
        );

        try (var producer = cluster.<byte[], byte[]>producer(producerOverrides)) {
            var record = new ProducerRecord<>(tp.topic(), tp.partition(), "key".getBytes(StandardCharsets.UTF_8), "value".getBytes(StandardCharsets.UTF_8));
            try {
                producer.send(record).get();
            } catch (ExecutionException ignored) {
                // Authentication failure is expected.
            }
        }
    }

    private void verifyKafkaRateMetricsHaveCumulativeCount(Producer<byte[], byte[]> producer,
                                                           Consumer<byte[], byte[]> consumer) {
        Set<MetricName> consumerMetricNames = consumer.metrics().keySet();
        consumerMetricNames.stream()
            .filter(metricName -> metricName.name().endsWith("-rate"))
            .forEach(rateMetricName -> verifyCumulativeCount(rateMetricName, consumerMetricNames));

        Set<MetricName> producerMetricNames = producer.metrics().keySet();
        Set<String> producerExclusions = Set.of("compression-rate"); // compression-rate is an Average metric, not Rate
        producerMetricNames.stream()
            .filter(metricName -> metricName.name().endsWith("-rate"))
            .filter(metricName -> !producerExclusions.contains(metricName.name()))
            .forEach(rateMetricName -> verifyCumulativeCount(rateMetricName, producerMetricNames));

        verifyClientMetricRecorded("records-consumed-rate", consumer.metrics());
        verifyClientMetricRecorded("records-consumed-total", consumer.metrics());
        verifyClientMetricRecorded("record-send-rate", producer.metrics());
        verifyClientMetricRecorded("record-send-total", producer.metrics());
    }

    private void verifyClientMetricRecorded(String name, Map<MetricName, ? extends Metric> metrics) {
        double value = maxKafkaMetricValue(name, metrics, Optional.empty());
        assertTrue(value > 0.0, "Client metric not recorded correctly for " + name + " value " + value);
    }

    private void verifyCumulativeCount(MetricName rateMetricName, Set<MetricName> allMetricNames) {
        String name = rateMetricName.name();
        boolean totalExists = allMetricNames.contains(
            new MetricName(name.replace("-rate", "-total"), rateMetricName.group(), "", rateMetricName.tags()));
        boolean totalTimeExists = allMetricNames.contains(
            new MetricName(name.replace("-rate", "-time"), rateMetricName.group(), "", rateMetricName.tags()));
        assertTrue(totalExists || totalTimeExists, "No cumulative count/time metric for rate metric " + rateMetricName);
    }

    private void verifyClientVersionMetrics(Map<MetricName, ? extends Metric> metrics, String entity) {
        for (String name : List.of("commit-id", "version")) {
            List<Metric> matchingMetrics = findKafkaMetrics(name, metrics, Optional.empty());
            assertEquals(1, matchingMetrics.size());
            Metric metric = matchingMetrics.get(0);
            Object value = metric.metricValue();
            assertNotNull(value, entity + " metric not recorded " + name);
            assertTrue(metric.metricName().tags().containsKey("client-id"), "Client-id not specified");
        }
    }

    private void verifyBrokerAuthenticationMetrics(KafkaBroker server) throws InterruptedException {
        Map<MetricName, ? extends Metric> metrics = server.metrics().metrics();
        TestUtils.waitForCondition(
            () -> maxSocketServerMetricValue("failed-authentication-total", metrics) > 0,
            "failed-authentication-total not updated");
        verifyBrokerMetricRecorded("successful-authentication-rate", metrics);
        verifyBrokerMetricRecorded("successful-authentication-total", metrics);
        verifyBrokerMetricRecorded("failed-authentication-rate", metrics);
        verifyBrokerMetricRecorded("failed-authentication-total", metrics);
    }

    private void verifyBrokerMessageMetrics(int recordSize) {
        String requestMetricsPrefix = "kafka.network:type=RequestMetrics";
        double requestBytes = verifyYammerMetricRecorded(requestMetricsPrefix + ",name=RequestBytes,request=Produce");
        double tempBytes = verifyYammerMetricRecorded(requestMetricsPrefix + ",name=TemporaryMemoryBytes,request=Produce");
        assertTrue(tempBytes >= recordSize, "Unexpected temporary memory size requestBytes " + requestBytes + " tempBytes " + tempBytes);

        verifyYammerMetricRecorded(requestMetricsPrefix + ",name=RequestBytes,request=Fetch");
        assertEquals(0.0, yammerMetricValue(requestMetricsPrefix + ",name=TemporaryMemoryBytes,request=Fetch"), "Unexpected Fetch TemporaryMemoryBytes");

        // request size recorded for all request types, check one
        verifyYammerMetricRecorded(requestMetricsPrefix + ",name=RequestBytes,request=Metadata");
    }

    private void verifyBrokerErrorMetrics(Map<String, Object> consumerOverrides) {
        long startErrorMetricCount = errorMetricCount();
        String errorMetricPrefix = "kafka.network:type=RequestMetrics,name=ErrorsPerSec";
        verifyYammerMetricRecorded(errorMetricPrefix + ",request=Metadata,error=NONE");

        try (var consumer = cluster.<byte[], byte[]>consumer(consumerOverrides)) {
            try {
                consumer.partitionsFor("12{}!");
            } catch (InvalidTopicException ignored) {
                // Expected for an invalid topic.
            }
            verifyYammerMetricRecorded(errorMetricPrefix + ",request=Metadata,error=INVALID_TOPIC_EXCEPTION");

            // Check that error metrics are registered dynamically
            long currentErrorMetricCount = errorMetricCount();
            assertEquals(startErrorMetricCount + 1, currentErrorMetricCount);
            assertTrue(currentErrorMetricCount < 14, "Too many error metrics " + currentErrorMetricCount);

            try {
                consumer.partitionsFor("non-existing-topic");
            } catch (UnknownTopicOrPartitionException ignored) {
                // Expected for a missing topic.
            }
            verifyYammerMetricRecorded(errorMetricPrefix + ",request=Metadata,error=UNKNOWN_TOPIC_OR_PARTITION");
        }
    }

    private long errorMetricCount() {
        return KafkaYammerMetrics.defaultRegistry().allMetrics().keySet().stream()
            .filter(metricName -> "ErrorsPerSec".equals(metricName.getName()))
            .count();
    }

    private List<Metric> findKafkaMetrics(String name, Map<MetricName, ? extends Metric> metrics, Optional<String> group) {
        List<Metric> matchingMetrics = metrics.entrySet().stream()
            .filter(entry -> entry.getKey().name().equals(name) && group.map(g -> g.equals(entry.getKey().group())).orElse(true))
            .map(Map.Entry::getValue)
            .collect(Collectors.toList());
        assertFalse(matchingMetrics.isEmpty(), "Metric not found " + name);
        return matchingMetrics;
    }

    private double maxSocketServerMetricValue(String name, Map<MetricName, ? extends Metric> metrics) {
        // Use max value of all matching metrics since Selector metrics are recorded for each Processor
        return maxKafkaMetricValue(name, metrics, Optional.of("socket-server-metrics"));
    }

    private double maxKafkaMetricValue(String name, Map<MetricName, ? extends Metric> metrics, Optional<String> group) {
        return findKafkaMetrics(name, metrics, group).stream()
            .mapToDouble(metric -> (Double) metric.metricValue())
            .max()
            .orElse(0.0);
    }

    private void verifyBrokerMetricRecorded(String name, Map<MetricName, ? extends Metric> metrics) {
        double value = maxSocketServerMetricValue(name, metrics);
        assertTrue(value > 0.0, "Broker metric not recorded correctly for " + name + " value " + value);
    }

    private com.yammer.metrics.core.Metric yammerMetric(String name) {
        return KafkaYammerMetrics.defaultRegistry().allMetrics().entrySet().stream()
            .filter(entry -> entry.getKey().getMBeanName().endsWith(name))
            .map(Map.Entry::getValue)
            .findFirst()
            .orElseThrow(() -> new AssertionError("Unable to find broker metric " + name));
    }

    private double yammerMetricValue(String name) {
        var metric = yammerMetric(name);
        if (metric instanceof Meter meter) {
            return meter.count();
        } else if (metric instanceof Histogram histogram) {
            return histogram.max();
        } else if (metric instanceof Gauge<?> gauge) {
            return ((Number) gauge.value()).doubleValue();
        } else {
            return fail("Unexpected broker metric of class " + metric.getClass());
        }
    }

    private double verifyYammerMetricRecorded(String name) {
        double metricValue = yammerMetricValue(name);
        assertTrue(metricValue > 0, "Broker metric not recorded correctly for " + name + " value " + metricValue);
        return metricValue;
    }

    private static void verifyNoRequestMetrics(String errorMessage) {
        Set<com.yammer.metrics.core.MetricName> metrics = KafkaYammerMetrics.defaultRegistry().allMetrics().keySet().stream()
            .filter(n -> n.getMBeanName().startsWith("kafka.network:type=RequestMetrics"))
            .collect(Collectors.toSet());
        assertTrue(metrics.isEmpty(), errorMessage + ": " + metrics);
    }

    private void verifyRemoteStorageMetrics(boolean shouldContainMetrics) {
        Set<String> allMBeanNames = KafkaYammerMetrics.defaultRegistry().allMetrics().keySet().stream()
            .map(com.yammer.metrics.core.MetricName::getMBeanName)
            .collect(Collectors.toSet());

        for (var metric : RemoteStorageMetrics.allMetrics()) {
            String name = metric.getMBeanName();
            assertEquals(shouldContainMetrics, allMBeanNames.contains(name), name);
        }

        Set<String> aggregatedBrokerTopicStats = Set.of(
            RemoteStorageMetrics.REMOTE_COPY_LAG_BYTES_METRIC.getName(),
            RemoteStorageMetrics.REMOTE_COPY_LAG_SEGMENTS_METRIC.getName(),
            RemoteStorageMetrics.REMOTE_DELETE_LAG_BYTES_METRIC.getName(),
            RemoteStorageMetrics.REMOTE_DELETE_LAG_SEGMENTS_METRIC.getName(),
            RemoteStorageMetrics.REMOTE_LOG_METADATA_COUNT_METRIC.getName(),
            RemoteStorageMetrics.REMOTE_LOG_SIZE_COMPUTATION_TIME_METRIC.getName(),
            RemoteStorageMetrics.REMOTE_LOG_SIZE_BYTES_METRIC.getName());

        for (String name : aggregatedBrokerTopicStats) {
            String mBeanName = "kafka.server:type=BrokerTopicMetrics,name=" + name;
            assertEquals(shouldContainMetrics, allMBeanNames.contains(mBeanName), mBeanName);
        }
    }
}
