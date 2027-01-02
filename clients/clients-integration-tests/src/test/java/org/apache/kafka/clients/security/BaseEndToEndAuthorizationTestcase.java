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

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.GroupProtocol;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.acl.AccessControlEntry;
import org.apache.kafka.common.acl.AccessControlEntryFilter;
import org.apache.kafka.common.acl.AclBinding;
import org.apache.kafka.common.acl.AclBindingFilter;
import org.apache.kafka.common.acl.AclOperation;
import org.apache.kafka.common.errors.GroupAuthorizationException;
import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.apache.kafka.common.resource.PatternType;
import org.apache.kafka.common.resource.ResourcePattern;
import org.apache.kafka.common.resource.ResourceType;
import org.apache.kafka.server.metrics.KafkaYammerMetrics;
import org.apache.kafka.test.TestUtils;

import com.yammer.metrics.core.Gauge;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;

import static org.apache.kafka.clients.ClientsTestUtils.waitForPollThrowException;
import static org.apache.kafka.common.acl.AclOperation.CREATE;
import static org.apache.kafka.common.acl.AclOperation.DESCRIBE;
import static org.apache.kafka.common.acl.AclOperation.READ;
import static org.apache.kafka.common.acl.AclOperation.WRITE;
import static org.apache.kafka.common.resource.PatternType.LITERAL;
import static org.apache.kafka.common.resource.PatternType.PREFIXED;
import static org.apache.kafka.common.resource.ResourceType.GROUP;
import static org.apache.kafka.common.resource.ResourceType.TOPIC;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.fail;

public final class BaseEndToEndAuthorizationTestcase {
    public static final int BROKER_COUNT = 1;
    private static final int NUM_RECORDS = 1;
    private static final String GROUP_PREFIX = "gr";
    static final String GROUP_ID = GROUP_PREFIX + "oup";
    private static final String TOPIC_PREFIX = "e2e";
    public static final String TOPIC_NAME = TOPIC_PREFIX + "topic";
    private static final TopicPartition TP = new TopicPartition(TOPIC_NAME, 0);

    private BaseEndToEndAuthorizationTestcase() {
    }

    public static void createTopicAsSuperuser(EndToEndAuthorizationTestContext context) throws Exception {
        try (Admin admin = context.superuserAdmin()) {
            admin.createTopics(List.of(new NewTopic(TOPIC_NAME, 1, (short) BROKER_COUNT))).all().get();
        }
        context.cluster().waitTopicCreation(TOPIC_NAME, 1);
    }

    private static void createAcls(EndToEndAuthorizationTestContext context, List<AclBinding> bindings) throws Exception {
        try (Admin admin = context.superuserAdmin()) {
            admin.createAcls(bindings).all().get();
        }
        Map<ResourcePattern, Set<AccessControlEntry>> entries = bindings.stream()
                .collect(Collectors.groupingBy(AclBinding::pattern, Collectors.mapping(AclBinding::entry, Collectors.toSet())));
        for (var entry : entries.entrySet()) {
            waitAcls(context, entry.getKey(), entry.getValue());
        }
    }

    private static void waitAcls(
        EndToEndAuthorizationTestContext context,
        ResourcePattern resource,
        Set<AccessControlEntry> expected
    ) throws InterruptedException {
        var filter = new AclBindingFilter(resource.toFilter(), AccessControlEntryFilter.ANY);
        context.cluster().waitAcls(filter, expected);
    }

    private static void setReadAndWriteAcls(EndToEndAuthorizationTestContext context, TopicPartition tp) throws Exception {
        setResourceAcls(context, tp.topic(), GROUP_ID, LITERAL);
    }

    private static void setResourceAcls(
        EndToEndAuthorizationTestContext context,
        String topic,
        String group,
        PatternType patternType
    ) throws Exception {
        var topicResource = new ResourcePattern(TOPIC, topic, patternType);
        createAcls(
            context,
            List.of(
                context.acl(topicResource, WRITE), context.acl(topicResource, CREATE),
                context.acl(topicResource, DESCRIBE), context.acl(topicResource, READ),
                context.acl(new ResourcePattern(GROUP, group, patternType), READ)
            )
        );
    }

    private static void setAclsAndProduce(EndToEndAuthorizationTestContext context, TopicPartition tp) throws Exception {
        setReadAndWriteAcls(context, tp);
        try (var producer = context.producer()) {
            sendRecords(producer, NUM_RECORDS, tp);
        }
    }

    private static void sendRecords(Producer<byte[], byte[]> producer, int numRecords, TopicPartition tp) throws Exception {
        List<Future<RecordMetadata>> futures = new ArrayList<>();
        for (int i = 0; i < numRecords; i++) {
            byte[] value = Integer.toString(i).getBytes(StandardCharsets.UTF_8);
            futures.add(producer.send(new ProducerRecord<>(tp.topic(), tp.partition(), value, value)));
        }
        try {
            for (var future : futures) {
                future.get();
            }
        } catch (ExecutionException e) {
            if (e.getCause() instanceof RuntimeException cause) {
                throw cause;
            }
            throw e;
        }
    }

    private static void consumeRecords(Consumer<byte[], byte[]> consumer) {
        consumeRecords(consumer, NUM_RECORDS, 0, TP, 10_000);
    }

    private static void consumeRecords(
        Consumer<byte[], byte[]> consumer,
        int numRecords,
        int startingOffset,
        TopicPartition tp,
        long timeoutMs
    ) {
        List<ConsumerRecord<byte[], byte[]>> records = new ArrayList<>();
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
        do {
            consumer.poll(Duration.ofMillis(100)).forEach(records::add);
        } while (records.size() < numRecords && System.nanoTime() < deadline);
        assertEquals(numRecords, records.size(), "Unexpected number of records consumed within " + timeoutMs + " ms");
        for (int i = 0; i < numRecords; i++) {
            var record = records.get(i);
            assertEquals(tp.topic(), record.topic());
            assertEquals(tp.partition(), record.partition());
            assertEquals((long) startingOffset + i, record.offset());
        }
    }

    private static void consumeRecordsIgnoreOneAuthorizationException(
        Consumer<byte[], byte[]> consumer,
        int startingOffset,
        TopicPartition tp
    ) {
        try {
            consumeRecords(consumer, NUM_RECORDS, startingOffset, tp, 10_000);
        } catch (TopicAuthorizationException e) {
            consumeRecords(consumer, NUM_RECORDS, startingOffset, tp, 10_000);
        }
    }

    private static void consumeRecordsIgnoreAuthorizationExceptions(Consumer<byte[], byte[]> consumer) {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(TestUtils.DEFAULT_MAX_WAIT_MS);
        while (true) {
            try {
                consumeRecords(consumer);
                return;
            } catch (TopicAuthorizationException e) {
                if (System.nanoTime() >= deadline) {
                    throw e;
                }
            }
        }
    }

    private static double totalMetricValue(EndToEndAuthorizationTestContext context, int brokerId, String metricName) {
        return context.cluster()
                .brokers()
                .get(brokerId)
                .metrics()
                .metrics().values().stream()
                .filter(metric -> metric.metricName().name().equals(metricName))
                .mapToDouble(metric -> ((Number) metric.metricValue()).doubleValue())
                .sum();
    }

    private static void confirmReauthenticationMetrics(EndToEndAuthorizationTestContext context) {
        // Client retries can hide expired-session disconnections, so also check the metrics
        // after verifying the expected authorization behavior.
        var gauge = KafkaYammerMetrics.defaultRegistry()
                .allMetrics()
                .entrySet().stream()
                .filter(entry -> entry.getKey().getName().equals("ExpiredConnectionsKilledCount"))
                .map(entry -> (Gauge<?>) entry.getValue())
                .findFirst()
                .orElseThrow();
        assertEquals(0.0, ((Number) gauge.value()).doubleValue(), "Expired connections killed total");
        for (int brokerId : context.cluster().brokers().keySet()) {
            assertEquals(0.0, totalMetricValue(context, brokerId, "expired-connections-killed-count"), "Expired connections killed");
            assertEquals(0.0, totalMetricValue(context, brokerId, "failed-reauthentication-total"), "Failed reauthentications");
        }
    }

    public static void testProduceConsumeViaAssign(
        EndToEndAuthorizationTestContext context,
        GroupProtocol groupProtocol
    ) throws Exception {
        setAclsAndProduce(context, TP);
        try (var consumer = context.consumer(groupProtocol)) {
            consumer.assign(List.of(TP));
            consumeRecords(consumer);
            confirmReauthenticationMetrics(context);
        }
    }

    public static void testProduceConsumeViaSubscribe(
        EndToEndAuthorizationTestContext context,
        GroupProtocol groupProtocol
    ) throws Exception {
        setAclsAndProduce(context, TP);
        try (var consumer = context.consumer(groupProtocol)) {
            consumer.subscribe(List.of(TOPIC_NAME));
            consumeRecords(consumer);
            confirmReauthenticationMetrics(context);
        }
    }

    public static void testProduceConsumeWithWildcardAcls(
        EndToEndAuthorizationTestContext context,
        GroupProtocol groupProtocol
    ) throws Exception {
        setResourceAcls(context, "*", "*", LITERAL);
        produceAndConsume(context, groupProtocol);
    }

    public static void testProduceConsumeWithPrefixedAcls(
        EndToEndAuthorizationTestContext context,
        GroupProtocol groupProtocol
    ) throws Exception {
        setResourceAcls(context, TOPIC_PREFIX, GROUP_PREFIX, PREFIXED);
        produceAndConsume(context, groupProtocol);
    }

    private static void produceAndConsume(EndToEndAuthorizationTestContext context, GroupProtocol groupProtocol) throws Exception {
        try (var producer = context.producer(); var consumer = context.consumer(groupProtocol)) {
            sendRecords(producer, NUM_RECORDS, TP);
            consumer.subscribe(List.of(TOPIC_NAME));
            consumeRecords(consumer);
            confirmReauthenticationMetrics(context);
        }
    }

    public static void testProduceConsumeTopicAutoCreateTopicCreateAcl(
        EndToEndAuthorizationTestContext context,
        GroupProtocol groupProtocol
    ) throws Exception {
        // topic2 is not created in setUp(), so producing must trigger topic auto-creation.
        var tp = new TopicPartition("topic2", 0);
        setAclsAndProduce(context, tp);
        try (var consumer = context.consumer(groupProtocol)) {
            consumer.assign(List.of(tp));
            consumeRecords(consumer, NUM_RECORDS, 0, tp, 10_000);
            confirmReauthenticationMetrics(context);
        }
    }

    /**
     * Verifies produce, consume, and describe failures without topic DESCRIBE permission, access to
     * another authorized topic, and recovery after granting the missing ACLs.
     */
    public static void testNoDescribeProduceOrConsumeWithoutTopicDescribeAcl(
        EndToEndAuthorizationTestContext context,
        GroupProtocol groupProtocol,
        boolean idempotenceEnabled
    ) throws Exception {
        // Grant group access so failures are caused by topic authorization.
        createAcls(context, List.of(context.acl(new ResourcePattern(GROUP, GROUP_ID, LITERAL), READ)));
        Map<String, Object> overrides = Map.of(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, idempotenceEnabled);
        try (var producer = context.producer(overrides);
             var consumer = context.consumer(groupProtocol);
             var admin = context.admin()) {
            assertThrows(TopicAuthorizationException.class, () -> sendRecords(producer, NUM_RECORDS, TP));
            consumer.assign(List.of(TP));
            waitForPollThrowException(consumer, TopicAuthorizationException.class);
            var e1 = assertThrows(ExecutionException.class, () -> admin.describeTopics(Set.of(TOPIC_NAME)).allTopicNames().get());
            assertInstanceOf(TopicAuthorizationException.class, e1.getCause());

            var tp2 = new TopicPartition("topic2", 0);
            setReadAndWriteAcls(context, tp2);
            // An idempotent producer cannot recover from the fatal authorization error.
            if (idempotenceEnabled) {
                try (var producer2 = context.producer(overrides)) {
                    verifyAuthorizationRecovery(context, producer2, consumer, admin, tp2);
                }
            } else {
                verifyAuthorizationRecovery(context, producer, consumer, admin, tp2);
            }
        }
    }

    private static void verifyAuthorizationRecovery(
        EndToEndAuthorizationTestContext context,
        Producer<byte[], byte[]> producer,
        Consumer<byte[], byte[]> consumer,
        Admin admin,
        TopicPartition tp2
    ) throws Exception {
        // Verify access to an authorized topic without recreating the consumer or admin client.
        sendRecords(producer, NUM_RECORDS, tp2);
        consumer.assign(List.of(tp2));
        consumeRecords(consumer, NUM_RECORDS, 0, tp2, 10_000);
        var results = admin.describeTopics(Set.of(TOPIC_NAME, tp2.topic())).topicNameValues();
        assertEquals(1, results.get(tp2.topic()).get().partitions().size());
        var e = assertThrows(ExecutionException.class, () -> admin.describeTopics(Set.of(TOPIC_NAME)).allTopicNames().get());
        assertInstanceOf(TopicAuthorizationException.class, e.getCause());

        // The consumer may return records from the authorized topic while updating metadata or
        // fetching positions, before reporting the unauthorized topic. Track those records so
        // recovery below does not try to consume them again.
        consumer.assign(List.of(TP, tp2));
        sendRecords(producer, NUM_RECORDS, tp2);
        var topic2RecordConsumed = new AtomicBoolean();
        assertThrows(TopicAuthorizationException.class, () -> {
            long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(TestUtils.DEFAULT_MAX_WAIT_MS);
            while (System.nanoTime() < deadline) {
                var records = consumer.poll(Duration.ofMillis(100));
                if (!records.isEmpty()) {
                    assertEquals(Set.of(tp2), records.partitions(), "Consumed records from an unauthorized topic");
                    topic2RecordConsumed.set(true);
                }
            }
            fail("Consumer did not fail with an authorization exception");
        });

        // Grant access to the original topic and verify that all clients recover.
        setReadAndWriteAcls(context, TP);
        if (!topic2RecordConsumed.get()) {
            consumeRecordsIgnoreOneAuthorizationException(consumer, 1, tp2);
        }
        sendRecords(producer, NUM_RECORDS, TP);
        consumeRecordsIgnoreOneAuthorizationException(consumer, 0, TP);
        var recoveredResults = admin.describeTopics(Set.of(TOPIC_NAME, tp2.topic())).topicNameValues();
        assertEquals(1, recoveredResults.get(TOPIC_NAME).get().partitions().size());
        assertEquals(1, recoveredResults.get(tp2.topic()).get().partitions().size());
    }

    public static void testNoProduceWithDescribeAcl(
        EndToEndAuthorizationTestContext context,
        boolean idempotenceEnabled
    ) throws Exception {
        createAcls(context, List.of(context.acl(new ResourcePattern(TOPIC, TOPIC_NAME, LITERAL), DESCRIBE)));
        try (var producer = context.producer(Map.of(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, idempotenceEnabled))) {
            if (idempotenceEnabled) {
                // With idempotence enabled, authorization fails during InitProducerId.
                assertThrows(KafkaException.class, () -> sendRecords(producer, NUM_RECORDS, TP));
            } else {
                var e = assertThrows(TopicAuthorizationException.class, () -> sendRecords(producer, NUM_RECORDS, TP));
                assertEquals(Set.of(TOPIC_NAME), e.unauthorizedTopics());
            }
            confirmReauthenticationMetrics(context);
        }
    }

    public static void testNoConsumeWithoutDescribeAclViaAssign(
        EndToEndAuthorizationTestContext context,
        GroupProtocol groupProtocol
    ) throws Exception {
        noConsumeWithoutDescribeAclSetup(context);
        try (var consumer = context.consumer(groupProtocol)) {
            consumer.assign(List.of(TP));
            waitForPollThrowException(consumer, KafkaException.class);
            confirmReauthenticationMetrics(context);
        }
    }

    public static void testNoConsumeWithoutDescribeAclViaSubscribe(
        EndToEndAuthorizationTestContext context,
        GroupProtocol groupProtocol
    ) throws Exception {
        noConsumeWithoutDescribeAclSetup(context);
        try (var consumer = context.consumer(groupProtocol)) {
            consumer.subscribe(List.of(TOPIC_NAME));
            waitForPollThrowException(consumer, TopicAuthorizationException.class);

            // A subscription containing an unauthorized topic must still fail after the first topic is authorized.
            setReadAndWriteAcls(context, TP);
            consumer.subscribe(List.of(TOPIC_NAME, "topic2"));
            waitForPollThrowException(consumer, TopicAuthorizationException.class);

            // Removing the unauthorized topic from the subscription allows consumption to resume. The
            // classic consumer reports at most one authorization error left over from the previous
            // subscription, while the async consumer may report several.
            consumer.subscribe(List.of(TOPIC_NAME));
            if (groupProtocol == GroupProtocol.CLASSIC) {
                consumeRecordsIgnoreOneAuthorizationException(consumer, 0, TP);
            } else {
                consumeRecordsIgnoreAuthorizationExceptions(consumer);
            }
        }
    }

    private static void noConsumeWithoutDescribeAclSetup(EndToEndAuthorizationTestContext context) throws Exception {
        noConsumeWithDescribeAclSetup(context);
        var resource = new ResourcePattern(TOPIC, TOPIC_NAME, LITERAL);
        try (var admin = context.superuserAdmin()) {
            admin.deleteAcls(List.of(context.acl(resource, DESCRIBE).toFilter(), context.acl(resource, WRITE).toFilter())).all().get();
        }
        waitAcls(context, resource, Set.of(context.acl(resource, CREATE).entry()));
        var groupResource = new ResourcePattern(GROUP, GROUP_ID, LITERAL);
        waitAcls(context, groupResource, Set.of(context.acl(groupResource, READ).entry()));
    }

    public static void testNoConsumeWithDescribeAclViaAssign(
        EndToEndAuthorizationTestContext context,
        GroupProtocol groupProtocol
    ) throws Exception {
        noConsumeWithDescribeAclSetup(context);
        try (var consumer = context.consumer(groupProtocol)) {
            consumer.assign(List.of(TP));
            var e = waitForPollThrowException(consumer, TopicAuthorizationException.class);
            assertEquals(Set.of(TOPIC_NAME), e.unauthorizedTopics());
            confirmReauthenticationMetrics(context);
        }
    }

    public static void testNoConsumeWithDescribeAclViaSubscribe(
        EndToEndAuthorizationTestContext context,
        GroupProtocol groupProtocol
    ) throws Exception {
        noConsumeWithDescribeAclSetup(context);
        try (var consumer = context.consumer(groupProtocol)) {
            consumer.subscribe(List.of(TOPIC_NAME));
            var e = waitForPollThrowException(consumer, TopicAuthorizationException.class);
            assertEquals(Set.of(TOPIC_NAME), e.unauthorizedTopics());
            confirmReauthenticationMetrics(context);
        }
    }

    private static void noConsumeWithDescribeAclSetup(EndToEndAuthorizationTestContext context) throws Exception {
        List<AclBinding> bindings = new ArrayList<>(topicAcls(context, List.of(WRITE, CREATE, DESCRIBE)));
        bindings.add(context.acl(new ResourcePattern(GROUP, GROUP_ID, LITERAL), READ));
        createAcls(context, bindings);
        try (var producer = context.producer()) {
            sendRecords(producer, NUM_RECORDS, TP);
        }
    }

    public static void testNoGroupAcl(EndToEndAuthorizationTestContext context, GroupProtocol groupProtocol) throws Exception {
        createAcls(context, topicAcls(context, List.of(WRITE, CREATE, DESCRIBE)));
        try (var producer = context.producer(); var consumer = context.consumer(groupProtocol)) {
            sendRecords(producer, NUM_RECORDS, TP);
            consumer.assign(List.of(TP));
            var e = waitForPollThrowException(consumer, GroupAuthorizationException.class);
            assertEquals(GROUP_ID, e.groupId());
            confirmReauthenticationMetrics(context);
        }
    }

    private static List<AclBinding> topicAcls(EndToEndAuthorizationTestContext context, List<AclOperation> operations) {
        return operations
                .stream()
                .map(operation -> context.acl(new ResourcePattern(ResourceType.TOPIC, TOPIC_NAME, LITERAL), operation))
                .toList();
    }
}
