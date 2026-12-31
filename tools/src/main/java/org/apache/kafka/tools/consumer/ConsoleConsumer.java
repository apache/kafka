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
package org.apache.kafka.tools.consumer;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.GroupProtocol;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.MessageFormatter;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.errors.AuthenticationException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.internals.Topic;
import org.apache.kafka.common.requests.ListOffsetsRequest;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.utils.Time;
import org.apache.kafka.common.utils.Timer;
import org.apache.kafka.common.utils.internals.Exit;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.PrintStream;
import java.time.Duration;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;


/**
 * Consumer that dumps messages to standard out.
 */
public class ConsoleConsumer {

    private static final Logger LOG = LoggerFactory.getLogger(ConsoleConsumer.class);
    private static final CountDownLatch SHUTDOWN_LATCH = new CountDownLatch(1);

    // Broker-side config name for the internal __consumer_offsets topic's replication factor.
    private static final String OFFSETS_TOPIC_REPLICATION_FACTOR_CONFIG = "offsets.topic.replication.factor";

    // Bound on each admin call made by the startup precondition check, so a broken cluster fails
    // fast instead of making the user wait on the (effectively infinite) default consumer poll timeout.
    private static final long PRECONDITION_CHECK_TIMEOUT_MS = 5_000L;

    static int messageCount = 0;

    public static void main(String[] args) throws Exception {
        ConsoleConsumerOptions opts = new ConsoleConsumerOptions(args);
        try {
            run(opts);
        } catch (AuthenticationException ae) {
            LOG.error("Authentication failed: terminating consumer process", ae);
            Exit.exit(1);
        } catch (Throwable t) {
            LOG.error("Unknown error when running consumer: ", t);
            Exit.exit(1);
        }
    }

    public static void run(ConsoleConsumerOptions opts) {
        messageCount = 0;
        warnIfOffsetsTopicReplicationFactorUnsatisfiable(opts.consumerProps());
        Consumer<byte[], byte[]> consumer = new KafkaConsumer<>(opts.consumerProps(), new ByteArrayDeserializer(), new ByteArrayDeserializer());
        maybePrintConsumerProtocolMessage(opts);
        ConsumerWrapper consumerWrapper = new ConsumerWrapper(opts, consumer);

        addShutdownHook(consumerWrapper, opts);

        try {
            process(opts.maxMessages(), opts.formatter(), consumerWrapper, System.out, opts.skipMessageOnError());
        } finally {
            consumerWrapper.cleanup();
            opts.formatter().close();
            reportRecordCount();

            SHUTDOWN_LATCH.countDown();
        }
    }

    /**
     * Best-effort startup check for a specific, deterministic cause of KAFKA-5666: a cluster whose
     * {@code offsets.topic.replication.factor} is higher than its current broker count can never
     * create the internal {@code __consumer_offsets} topic, so the consumer group coordinator never
     * becomes available. Without this check the console consumer simply blocks forever in its poll
     * loop with no output and no explanation, since its default {@code --timeout-ms} is unbounded.
     * <p>
     * This method only ever prints a single warning line to {@code System.err} when the
     * misconfiguration is unambiguous; it never throws, never exits the process, and never changes
     * consumption behavior. Any failure to complete the check (unreachable cluster, missing
     * {@code DescribeCluster}/{@code DescribeConfigs} authorization, timeout, and so on) is treated
     * as inconclusive and silently ignored, so that users without the extra ACLs needed for this
     * diagnostic are not blocked from consuming as they could before this check existed.
     *
     * @param consumerProps properties used to build the real {@link KafkaConsumer}; reused here so the
     *                       admin client used for the check inherits the same bootstrap servers and
     *                       security configuration, rather than requiring separate credentials
     */
    static void warnIfOffsetsTopicReplicationFactorUnsatisfiable(Properties consumerProps) {
        Objects.requireNonNull(consumerProps, "consumerProps must not be null");

        Admin admin = null;
        try {
            admin = Admin.create(consumerProps);
            warnIfOffsetsTopicReplicationFactorUnsatisfiable(admin);
        } catch (ExecutionException | InterruptedException | java.util.concurrent.TimeoutException | KafkaException e) {
            logPreconditionCheckFailure(e);
        } finally {
            if (admin != null) {
                admin.close(Duration.ofMillis(PRECONDITION_CHECK_TIMEOUT_MS));
            }
        }
    }

    static void warnIfOffsetsTopicReplicationFactorUnsatisfiable(Admin admin)
            throws ExecutionException, InterruptedException, java.util.concurrent.TimeoutException {
        Objects.requireNonNull(admin, "admin must not be null");

        if (offsetsTopicAlreadyExists(admin)) {
            return;
        }

        Collection<Node> nodes = admin.describeCluster().nodes()
                .get(PRECONDITION_CHECK_TIMEOUT_MS, TimeUnit.MILLISECONDS);
        if (nodes == null || nodes.isEmpty()) {
            return;
        }
        int brokerCount = nodes.size();

        Node firstNode = nodes.iterator().next();
        if (firstNode == null) {
            return;
        }

        Short replicationFactor = fetchOffsetsTopicReplicationFactor(admin, firstNode.id());
        if (replicationFactor == null) {
            return;
        }

        if (replicationFactor > brokerCount) {
            System.err.printf(
                "Warning: this cluster currently has %d broker(s), but %s=%d. The internal "
                    + "__consumer_offsets topic can never be created with that replication factor, "
                    + "so this consumer may appear to hang with no output while waiting for the "
                    + "group coordinator. Lower %s to at most %d, or add more brokers.%n",
                brokerCount, OFFSETS_TOPIC_REPLICATION_FACTOR_CONFIG, replicationFactor,
                OFFSETS_TOPIC_REPLICATION_FACTOR_CONFIG, brokerCount);
        }
    }

    private static boolean offsetsTopicAlreadyExists(Admin admin)
            throws ExecutionException, InterruptedException, java.util.concurrent.TimeoutException {
        try {
            admin.describeTopics(Collections.singleton(Topic.GROUP_METADATA_TOPIC_NAME))
                    .allTopicNames()
                    .get(PRECONDITION_CHECK_TIMEOUT_MS, TimeUnit.MILLISECONDS);
            return true;
        } catch (ExecutionException e) {
            if (e.getCause() instanceof UnknownTopicOrPartitionException) {
                return false;
            }
            throw e;
        }
    }

    private static Short fetchOffsetsTopicReplicationFactor(Admin admin, int brokerId)
            throws ExecutionException, InterruptedException, java.util.concurrent.TimeoutException {
        ConfigResource brokerResource = new ConfigResource(ConfigResource.Type.BROKER, String.valueOf(brokerId));

        Map<ConfigResource, Config> configs = admin.describeConfigs(Collections.singleton(brokerResource))
                .all()
                .get(PRECONDITION_CHECK_TIMEOUT_MS, TimeUnit.MILLISECONDS);
        if (configs == null) {
            return null;
        }

        Config brokerConfig = configs.get(brokerResource);
        if (brokerConfig == null) {
            return null;
        }

        ConfigEntry entry = brokerConfig.get(OFFSETS_TOPIC_REPLICATION_FACTOR_CONFIG);
        if (entry == null || entry.value() == null) {
            return null;
        }

        try {
            return Short.parseShort(entry.value());
        } catch (NumberFormatException e) {
            return null;
        }
    }

    private static void logPreconditionCheckFailure(Exception e) {
        LOG.debug("Could not verify offsets topic replication factor before starting consumer", e);
        if (e instanceof InterruptedException) {
            Thread.currentThread().interrupt();
        }
    }

    static void addShutdownHook(ConsumerWrapper consumer, ConsoleConsumerOptions conf) {
        Exit.addShutdownHook("consumer-shutdown-hook", () -> {
            try {
                consumer.wakeup();
                SHUTDOWN_LATCH.await();
            } catch (Throwable t) {
                LOG.error("Exception while running shutdown hook: ", t);
            }
            if (conf.enableSystestEventsLogging()) {
                System.out.println("shutdown_complete");
            }
        });
    }

    static void process(int maxMessages, MessageFormatter formatter, ConsumerWrapper consumer, PrintStream output, boolean skipMessageOnError) {
        while (messageCount < maxMessages || maxMessages == -1) {
            ConsumerRecord<byte[], byte[]> msg;
            try {
                msg = consumer.receive();
            } catch (WakeupException we) {
                LOG.trace("Caught WakeupException because consumer is shutdown, ignore and terminate.");
                // Consumer will be closed
                return;
            } catch (Throwable t) {
                LOG.error("Error processing message, terminating consumer process: ", t);
                // Consumer will be closed
                return;
            }
            messageCount += 1;
            try {
                formatter.writeTo(new ConsumerRecord<>(msg.topic(), msg.partition(), msg.offset(), msg.timestamp(), msg.timestampType(),
                    0, 0, msg.key(), msg.value(), msg.headers(), Optional.empty()), output);
            } catch (Throwable t) {
                if (skipMessageOnError) {
                    LOG.error("Error processing message, skipping this message: ", t);
                } else {
                    // Consumer will be closed
                    throw t;
                }
            }
            if (checkErr(output)) {
                // Consumer will be closed
                return;
            }
        }
    }

    static void reportRecordCount() {
        System.err.println("Processed a total of " + messageCount + " messages");
    }

    static boolean checkErr(PrintStream output) {
        boolean gotError = output.checkError();
        if (gotError) {
            // This means no one is listening to our output stream anymore, time to shut down
            System.err.println("Unable to write to standard out, closing consumer.");
        }
        return gotError;
    }

    static void maybePrintConsumerProtocolMessage(ConsoleConsumerOptions opts) {
        // Skip if using manual partition assignment used (--partition)
        if (opts.partitionArg().isPresent()) {
            return;
        }
        String protocol = (String) opts.consumerProps().get(ConsumerConfig.GROUP_PROTOCOL_CONFIG);
        if (protocol == null || GroupProtocol.CLASSIC.name().equalsIgnoreCase(protocol)) {
            // Only print if INFO logging is not enabled (otherwise ClassicKafkaConsumer already logs it)
            if (!LoggerFactory.getLogger("org.apache.kafka.clients.consumer.internals.ClassicKafkaConsumer").isInfoEnabled()) {
                System.err.println("The consumer rebalance protocol (KIP-848) is production-ready! Set group.protocol=consumer to try it out. See https://kafka.apache.org/documentation/#consumer_rebalance_protocol");
            }
        }
    }

    public static class ConsumerWrapper {
        final Time time;
        final long timeoutMs;
        final Consumer<byte[], byte[]> consumer;

        Iterator<ConsumerRecord<byte[], byte[]>> recordIter = Collections.emptyIterator();

        public ConsumerWrapper(ConsoleConsumerOptions opts, Consumer<byte[], byte[]> consumer) {
            this(opts, consumer, Time.SYSTEM);
        }

        ConsumerWrapper(ConsoleConsumerOptions opts, Consumer<byte[], byte[]> consumer, Time time) {
            this.consumer = consumer;
            this.time = time;
            timeoutMs = opts.timeoutMs();
            Optional<String> topic = opts.topicArg();

            if (topic.isPresent()) {
                if (opts.partitionArg().isPresent()) {
                    seek(topic.get(), opts.partitionArg().getAsInt(), opts.offsetArg());
                } else {
                    consumer.subscribe(List.of(topic.get()));
                }
            } else {
                opts.includedTopicsArg().ifPresent(topics -> consumer.subscribe(Pattern.compile(topics)));
            }
        }

        private void seek(String topic, int partitionId, long offset) {
            TopicPartition topicPartition = new TopicPartition(topic, partitionId);
            consumer.assign(List.of(topicPartition));
            if (offset == ListOffsetsRequest.EARLIEST_TIMESTAMP) {
                consumer.seekToBeginning(List.of(topicPartition));
            } else if (offset == ListOffsetsRequest.LATEST_TIMESTAMP) {
                consumer.seekToEnd(List.of(topicPartition));
            } else {
                consumer.seek(topicPartition, offset);
            }
        }

        void resetUnconsumedOffsets() {
            Map<TopicPartition, Long> smallestUnconsumedOffsets = new HashMap<>();
            while (recordIter.hasNext()) {
                ConsumerRecord<byte[], byte[]> record = recordIter.next();
                TopicPartition tp = new TopicPartition(record.topic(), record.partition());
                // avoid auto-committing offsets which haven't been consumed
                smallestUnconsumedOffsets.putIfAbsent(tp, record.offset());
            }
            smallestUnconsumedOffsets.forEach(consumer::seek);
        }

        ConsumerRecord<byte[], byte[]> receive() {
            Timer timer = time.timer(timeoutMs);
            while (!recordIter.hasNext()) {
                recordIter = consumer.poll(Duration.ofMillis(timer.remainingMs())).iterator();
                timer.update();
                if (!recordIter.hasNext() && timer.isExpired()) {
                    throw new TimeoutException();
                }
            }
            return recordIter.next();
        }

        void wakeup() {
            this.consumer.wakeup();
        }

        void cleanup() {
            resetUnconsumedOffsets();
            this.consumer.close();
        }
    }
}
