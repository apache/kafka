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
package org.apache.kafka.streams.integration;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.TransactionListing;
import org.apache.kafka.clients.admin.TransactionState;
import org.apache.kafka.common.serialization.IntegerSerializer;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.common.utils.MockTime;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.integration.utils.EmbeddedKafkaCluster;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.processor.PunctuationType;
import org.apache.kafka.streams.processor.api.Processor;
import org.apache.kafka.streams.processor.api.ProcessorContext;
import org.apache.kafka.streams.processor.api.Record;
import org.apache.kafka.test.TestUtils;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.TestInfo;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.apache.kafka.streams.integration.utils.IntegrationTestUtils.produceKeyValuesSynchronously;
import static org.apache.kafka.streams.integration.utils.IntegrationTestUtils.startApplicationAndWaitUntilRunning;
import static org.apache.kafka.streams.utils.TestUtils.safeUniqueTestName;
import static org.apache.kafka.test.TestUtils.producerConfig;
import static org.apache.kafka.test.TestUtils.waitForCondition;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * One stream thread runs the punctuators of all its tasks in the same transaction. A commit that is due must not wait
 * until all tasks have punctuated, or else the punctuators together can exceed the transaction timeout although each of
 * them finishes in time.
 * <p>
 * In this test, a first task writes to the transaction and lets the commit interval elapse. The punctuator of a
 * second task then does not return until the test has seen how the transaction ended. The broker aborts a transaction
 * that is still open after the transaction timeout.
 * <p>
 * The test does not cover processing threads: with them, no commit is possible before the second punctuator returns.
 */
@Tag("integration")
@Timeout(600)
public class PunctuationTransactionTimeoutIntegrationTest {

    private static final long COMMIT_INTERVAL_MS = 100L;
    private static final long PUNCTUATION_INTERVAL_MS = 2 * COMMIT_INTERVAL_MS;
    private static final long MAX_WAIT_MS = 60_000L;

    public static final EmbeddedKafkaCluster CLUSTER = new EmbeddedKafkaCluster(1);

    // the time of the Streams application only advances when a processor of this test moves it
    private final MockTime streamsTime = new MockTime();
    private final AtomicBoolean transactionOpened = new AtomicBoolean(false);
    private final CountDownLatch secondTaskPunctuating = new CountDownLatch(1);
    private final CountDownLatch secondTaskCanFinish = new CountDownLatch(1);

    private String applicationId;
    private String inputTopic;
    private String outputTopic;

    @BeforeAll
    public static void startCluster() throws IOException {
        CLUSTER.start();
    }

    @AfterAll
    public static void closeCluster() {
        CLUSTER.stop();
    }

    @BeforeEach
    public void before(final TestInfo testInfo) throws InterruptedException {
        final String safeTestName = safeUniqueTestName(testInfo);
        applicationId = "app-" + safeTestName;
        inputTopic = "input-" + safeTestName;
        outputTopic = "output-" + safeTestName;
        // one task per partition, and the tasks punctuate in the order of their partitions
        CLUSTER.createTopic(inputTopic, 2, 1);
        CLUSTER.createTopic(outputTopic, 1, 1);
    }

    @ParameterizedTest
    @ValueSource(strings = {"classic", "streams"})
    public void shouldCommitRecordForwardedByPunctuatorBeforeNextTaskPunctuates(final String groupProtocol) throws Exception {
        try (final KafkaStreams streams = createStreams(true, groupProtocol)) {
            startApplicationAndWaitUntilRunning(streams);

            // makes the punctuators of both tasks due
            streamsTime.sleep(PUNCTUATION_INTERVAL_MS);

            assertEquals(TransactionState.COMPLETE_COMMIT, transactionStateWhileSecondTaskPunctuates());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"classic", "streams"})
    public void shouldCommitProcessedRecordBeforeAllTasksPunctuated(final String groupProtocol) throws Exception {
        try (final KafkaStreams streams = createStreams(false, groupProtocol)) {
            startApplicationAndWaitUntilRunning(streams);

            produceKeyValuesSynchronously(
                inputTopic,
                List.of(new KeyValue<>(0, "value")),
                producerConfig(CLUSTER.bootstrapServers(), IntegerSerializer.class, StringSerializer.class),
                CLUSTER.time
            );

            assertEquals(TransactionState.COMPLETE_COMMIT, transactionStateWhileSecondTaskPunctuates());
        }
    }

    private KafkaStreams createStreams(final boolean forwardOnPunctuation, final String groupProtocol) {
        final StreamsBuilder builder = new StreamsBuilder();
        builder.stream(inputTopic, Consumed.with(Serdes.Integer(), Serdes.String()))
            .process(() -> new TransactionOpeningProcessor(forwardOnPunctuation))
            .to(outputTopic, Produced.with(Serdes.Integer(), Serdes.String()));

        final Properties streamsConfiguration = new Properties();
        streamsConfiguration.put(StreamsConfig.APPLICATION_ID_CONFIG, applicationId);
        streamsConfiguration.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, CLUSTER.bootstrapServers());
        streamsConfiguration.put(StreamsConfig.STATE_DIR_CONFIG, TestUtils.tempDirectory().getPath());
        streamsConfiguration.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, StreamsConfig.EXACTLY_ONCE_V2);
        streamsConfiguration.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, COMMIT_INTERVAL_MS);
        streamsConfiguration.put(StreamsConfig.NUM_STREAM_THREADS_CONFIG, 1);
        streamsConfiguration.put(StreamsConfig.GROUP_PROTOCOL_CONFIG, groupProtocol);
        return new KafkaStreams(builder.build(), streamsConfiguration, streamsTime);
    }

    /**
     * @return how the transaction ended that the first task wrote to, seen while the second task is still punctuating
     */
    private TransactionState transactionStateWhileSecondTaskPunctuates() throws Exception {
        try (final Admin admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, CLUSTER.bootstrapServers()))) {
            assertTrue(
                secondTaskPunctuating.await(MAX_WAIT_MS, TimeUnit.MILLISECONDS),
                "The second task did not punctuate after the first task wrote to the transaction"
            );

            final AtomicReference<TransactionState> state = new AtomicReference<>();
            waitForCondition(
                () -> {
                    state.set(transactionState(admin));
                    return state.get() == TransactionState.COMPLETE_COMMIT || state.get() == TransactionState.COMPLETE_ABORT;
                },
                MAX_WAIT_MS,
                () -> "The transaction neither committed nor aborted, its state is " + state.get()
            );
            return state.get();
        } finally {
            secondTaskCanFinish.countDown();
        }
    }

    private TransactionState transactionState(final Admin admin) throws Exception {
        // the transactional id of the only stream thread starts with the application id
        for (final TransactionListing transaction : admin.listTransactions().all().get()) {
            if (transaction.transactionalId().startsWith(applicationId + "-")) {
                return transaction.state();
            }
        }
        return null;
    }

    private class TransactionOpeningProcessor implements Processor<Integer, String, Integer, String> {
        private final boolean forwardOnPunctuation;
        private ProcessorContext<Integer, String> context;

        TransactionOpeningProcessor(final boolean forwardOnPunctuation) {
            this.forwardOnPunctuation = forwardOnPunctuation;
        }

        @Override
        public void init(final ProcessorContext<Integer, String> context) {
            this.context = context;
            context.schedule(
                Duration.ofMillis(PUNCTUATION_INTERVAL_MS),
                PunctuationType.WALL_CLOCK_TIME,
                context.taskId().partition() == 0 ? this::punctuateFirstTask : this::punctuateSecondTask
            );
        }

        @Override
        public void process(final Record<Integer, String> record) {
            context.forward(record);
            letCommitIntervalElapse();
        }

        private void punctuateFirstTask(final long timestamp) {
            if (forwardOnPunctuation && !transactionOpened.get()) {
                context.forward(new Record<>(context.taskId().partition(), "punctuation", timestamp));
                letCommitIntervalElapse();
            }
        }

        private void punctuateSecondTask(final long timestamp) {
            if (transactionOpened.get()) {
                secondTaskPunctuating.countDown();
                try {
                    secondTaskCanFinish.await();
                } catch (final InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(e);
                }
            }
        }

        // called right after a write to the transaction; this also makes the punctuators of both tasks due
        private void letCommitIntervalElapse() {
            transactionOpened.set(true);
            streamsTime.sleep(PUNCTUATION_INTERVAL_MS);
        }
    }
}
