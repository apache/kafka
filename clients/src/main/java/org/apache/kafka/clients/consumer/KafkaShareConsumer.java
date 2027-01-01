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

import org.apache.kafka.clients.KafkaClient;
import org.apache.kafka.clients.consumer.internals.ShareConsumerDelegate;
import org.apache.kafka.clients.consumer.internals.ShareConsumerDelegateCreator;
import org.apache.kafka.clients.consumer.internals.ShareConsumerMetadata;
import org.apache.kafka.clients.consumer.internals.ShareSubscriptionState;
import org.apache.kafka.clients.consumer.internals.metrics.KafkaShareConsumerMetrics;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.Metric;
import org.apache.kafka.common.MetricName;
import org.apache.kafka.common.TopicIdPartition;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.annotation.InterfaceAudience;
import org.apache.kafka.common.errors.AuthenticationException;
import org.apache.kafka.common.errors.AuthorizationException;
import org.apache.kafka.common.errors.BootstrapResolutionException;
import org.apache.kafka.common.errors.InterruptException;
import org.apache.kafka.common.errors.InvalidTopicException;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.metrics.KafkaMetric;
import org.apache.kafka.common.metrics.Metrics;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.utils.Time;
import org.apache.kafka.common.utils.internals.LogContext;

import java.time.Duration;
import java.util.Collection;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;

import static org.apache.kafka.common.utils.Utils.propsToMap;

/**
 * A client that consumes records from a Kafka cluster using a share group.
 *
 * <h3>Cross-Version Compatibility</h3>
 * This client can communicate with brokers that are a version that supports share groups. You will receive an
 * {@link org.apache.kafka.common.errors.UnsupportedVersionException} when invoking an API that is not
 * available on the running broker version.
 *
 * <h3><a name="sharegroups">Share Groups and Topic Subscriptions</a></h3>
 * Kafka uses the concept of <i>share groups</i> to allow a pool of share consumers to cooperate on the work of
 * consuming and processing records. All share consumer instances sharing the same {@code group.id} will be part of
 * the same share group.
 * <p>
 * Each consumer in a group can dynamically set the list of topics it wants to subscribe to using the
 * {@link #subscribe(Collection)} method. Kafka will deliver each message in the subscribed topics to one
 * consumer in the share group. Unlike consumer groups, share groups balance the partitions between all
 * members of the share group permitting multiple consumers to consume from the same partitions. This gives
 * more flexible sharing of records than a consumer group, at the expense of record ordering.
 * <p>
 * Membership in a share group is maintained dynamically: if a consumer fails, the partitions assigned to
 * it will be reassigned to other consumers in the same group. Similarly, if a new consumer joins the group,
 * the partition assignment is re-evaluated and partitions can be moved from existing consumers to the new one.
 * This is known as <i>rebalancing</i> the group and is discussed in more detail <a href="#failures">below</a>.
 * Group rebalancing is also used when new partitions are added to one of the subscribed topics. The group will
 * automatically detect the new partitions through periodic metadata refreshes and assign them to the members of the group.
 * <p>
 * Conceptually, you can think of a share group as a single logical subscriber made up of multiple consumers.
 * In fact, in other messaging systems, a share group is roughly equivalent to a <em>durable shared subscription</em>.
 * You can have multiple share groups and consumer groups independently consuming from the same topics.
 *
 * <h3><a name="failures">Detecting Consumer Failures</a></h3>
 * After subscribing to a set of topics, the consumer will automatically join the group when {@link #poll(Duration)} is
 * invoked. This method is designed to ensure consumer liveness. As long as you continue to call poll, the consumer
 * will stay in the group and continue to receive records from the partitions it was assigned. Under the covers,
 * the consumer sends periodic heartbeats to the broker. If the consumer crashes or is unable to send heartbeats for
 * the duration of the share group's session time-out, then the consumer will be considered dead and its partitions
 * will be reassigned.
 * <p>
 * It is also possible that the consumer could encounter a "livelock" situation where it is continuing to send heartbeats
 * in the background, but no progress is being made. To prevent the consumer from holding onto its partitions
 * indefinitely in this case, we provide a liveness detection mechanism using the {@code max.poll.interval.ms} setting.
 * If you don't call poll at least as frequently as this, the client will proactively leave the share group.
 * So to stay in the group, you must continue to call poll.
 *
 * <h3>Record Delivery and Acknowledgement</h3>
 * When a consumer in a share-group fetches records using {@link #poll(Duration)}, it receives available records from any
 * of the topic-partitions that match its subscriptions. Records are acquired for delivery to this consumer with a
 * time-limited <i>acquisition lock</i>. While a record is acquired, it is not available for another consumer. By default,
 * the lock duration is 30 seconds, but it can also be controlled using the group {@code group.share.record.lock.duration.ms}
 * configuration property. The idea is that the lock is automatically released once the lock duration has elapsed, and
 * then the record is available to be given to another consumer. The consumer which holds the lock can deal with it in
 * the following ways:
 * <ul>
 *     <li>The consumer can acknowledge successful processing of the record</li>
 *     <li>The consumer can release the record, which makes the record available for another delivery attempt</li>
 *     <li>The consumer can reject the record, which indicates that the record is unprocessable and does not make
 *     the record available for another delivery attempt</li>
 *     <li>The consumer can renew the record, which indicates that the record is still being processed by this consumer
 *     (see <a href="#renewal">below</a>)</li>
 *     <li>The consumer can do nothing, in which case the lock is automatically released when the lock duration has elapsed</li>
 * </ul>
 * The cluster limits the number of records acquired for consumers for each topic-partition in a share group. Once the limit
 * is reached, fetching records will temporarily yield no further records until the number of acquired records reduces,
 * as naturally happens when the locks time out. This limit is controlled by the broker configuration property
 * {@code group.share.record.lock.partition.limit}. By limiting the duration of the acquisition lock and automatically
 * releasing the locks, the broker ensures delivery progresses even in the presence of consumer failures.
 * <p>
 * The consumer can choose to use implicit, explicit or transactional acknowledgement of the records it processes by using the
 * consumer {@code share.acknowledgement.mode} configuration property.
 * <p>
 * If the application sets the property to "implicit" or does not set it at all, then the consumer is using
 * <em>implicit acknowledgement</em>. In this mode, the application acknowledges delivery by:
 * <ul>
 *     <li>Calling {@link #poll(Duration)} without committing, which also implicitly acknowledges all
 *     the delivered records and commits the acknowledgements to Kafka asynchronously. In this case, no exception is
 *     thrown by a failure to commit the acknowledgements.</li>
 *     <li>Calling {@link #commitSync()} or {@link #commitAsync()} which implicitly acknowledges all
 *     the delivered records as processed successfully and commits the acknowledgements to Kafka.</li>
 *     <li>Calling {@link #close()} which releases any acquired records without acknowledgement.</li>
 * </ul>
 * If the application sets the property to "explicit", then the consumer is using <em>explicit acknowledgement</em>.
 * The application must acknowledge all records returned from {@link #poll(Duration)} using
 * {@link #acknowledge(ConsumerRecord, AcknowledgeType)} before its next call to {@link #poll(Duration)}.
 * If the application calls {@link #poll(Duration)} without having acknowledged all records, an
 * {@link IllegalStateException} is thrown. The remaining unacknowledged records can still be acknowledged.
 * In this mode, the application acknowledges delivery by:
 * <ul>
 *     <li>Calling {@link #poll(Duration)} after it has acknowledged all records, which commits the acknowledgements
 *     to Kafka asynchronously. In this case, no exception is thrown by a failure to commit the acknowledgements.</li>
 *     <li>Calling {@link #commitSync()} or {@link #commitAsync()} which commits any pending
 *     acknowledgements to Kafka.</li>
 *     <li>Calling {@link #close()} which attempts to commit any pending acknowledgements and releases
 *     any remaining acquired records.</li>
 * </ul>
 * If the application sets the property to "transactional", then the consumer is using <em>transactional acknowledgement</em>.
 * The acknowledgements are part of a transaction of the producer given to {@link #setTransactionContextProvider(KafkaProducer)},
 * so they take effect together with the records which the application sends in the transaction.
 * The application must acknowledge all records returned from {@link #poll(Duration)} using
 * {@link #acknowledge(ConsumerRecord, AcknowledgeType)} with {@link AcknowledgeType#ACCEPT} or {@link AcknowledgeType#REJECT}
 * after it has called {@link KafkaProducer#beginTransaction()}. In this mode, the application completes delivery by:
 * <ul>
 *     <li>Calling {@link KafkaProducer#commitTransaction()} which commits the acknowledgements.</li>
 *     <li>Calling {@link KafkaProducer#abortTransaction()} which makes the acknowledged records available for another
 *     delivery attempt.</li>
 *     <li>Calling {@link #close()} which releases any remaining acquired records.</li>
 * </ul>
 * The consumer guarantees that the records returned in the {@code ConsumerRecords} object for a specific topic-partition
 * are in order of increasing offset. For each topic-partition, Kafka guarantees that acknowledgements for the records
 * in a batch are performed atomically. This makes error handling significantly more straightforward because there can be
 * one error code per partition.
 *
 * <h3>Share Acquire Mode and Batching</h3>
 * The share consumer is optimized to deliver records to the consuming application in batches which align with the data
 * when it was written to the topics, and it may also pre-fetch records in readiness for the application.
 * If the application needs precise control over the number of records fetched or the processing time is significant,
 * the application is able to limit the number of records fetched.
 * <p>
 * The application chooses between the two modes using the consumer {@code share.acquire.mode} configuration property.
 * <ul>
 *     <li>If the application sets the property to {@code "batch_optimized"} or does not set it at all, the share
 *     consumer fetches records based on batch boundaries which may mean that the number of records returned may exceed
 *     the {@code max.poll.records} configuration property. The share consumer may also prefetch records and buffer them
 *     temporarily awaiting the application's next call to {@link #poll(Duration)}.</li>
 *     <li>If the application sets the property to {@code "record_limit"}, the share consumer fetches no more than
 *     {@code max.poll.records} records at a time and does not prefetch. This is slower but gives the application
 *     tighter control on how many records are fetched and when the acquisition locks begin.</li>
 * </ul>
 *
 * <h3>Usage Examples</h3>
 * The share consumer APIs offer flexibility to cover a variety of consumption use cases. Here are some examples to
 * demonstrate how to use them.
 *
 * <h4>Acknowledging a batch of records (implicit acknowledgement)</h4>
 * This example demonstrates implicit acknowledgement using {@link #poll(Duration)} to acknowledge the records which
 * were delivered in the previous poll. All the records delivered are implicitly marked as successfully consumed and
 * acknowledged synchronously with Kafka as the consumer fetches more records.
 * <pre>
 * {@code
 *     Properties props = new Properties();
 *     props.setProperty("bootstrap.servers", "localhost:9092");
 *     props.setProperty("group.id", "test");
 *     props.setProperty("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
 *     props.setProperty("value.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
 *
 *     KafkaShareConsumer<String, String> consumer = new KafkaShareConsumer<>(props);
 *     consumer.subscribe(Arrays.asList("foo"));
 *     while (true) {
 *         ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(1000));
 *         for (ConsumerRecord<String, String> record : records) {
 *             System.out.printf("offset = %d, key = %s, value = %s%n", record.offset(), record.key(), record.value());
 *             doProcessing(record);
 *         }
 *     }
 * }</pre>
 *
 * Alternatively, you can use {@link #commitSync()} or {@link #commitAsync()} to commit the acknowledgements, but this is
 * slightly less efficient because there is an additional request sent to Kafka.
 * <pre>
 * {@code
 *     Properties props = new Properties();
 *     props.setProperty("bootstrap.servers", "localhost:9092");
 *     props.setProperty("group.id", "test");
 *     props.setProperty("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
 *     props.setProperty("value.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
 *
 *     KafkaShareConsumer<String, String> consumer = new KafkaShareConsumer<>(props);
 *     consumer.subscribe(Arrays.asList("foo"));
 *     while (true) {
 *         ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(1000));
 *         for (ConsumerRecord<String, String> record : records) {
 *             System.out.printf("offset = %d, key = %s, value = %s%n", record.offset(), record.key(), record.value());
 *             doProcessing(record);
 *         }
 *         consumer.commitSync();
 *     }
 * }</pre>
 *
 * <h4>Per-record acknowledgement (explicit acknowledgement)</h4>
 * This example demonstrates using different acknowledge types depending on the outcome of processing the records.
 * Here the {@code share.acknowledgement.mode} property is set to "explicit" so the consumer must explicitly acknowledge each record.
 * <pre>
 * {@code
 *     Properties props = new Properties();
 *     props.setProperty("bootstrap.servers", "localhost:9092");
 *     props.setProperty("group.id", "test");
 *     props.setProperty("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
 *     props.setProperty("value.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
 *     props.setProperty("share.acknowledgement.mode", "explicit");
 *
 *     KafkaShareConsumer<String, String> consumer = new KafkaShareConsumer<>(props);
 *     consumer.subscribe(Arrays.asList("foo"));
 *     while (true) {
 *         ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(1000));
 *         for (ConsumerRecord<String, String> record : records) {
 *             try {
 *                 doProcessing(record);
 *                 consumer.acknowledge(record, AcknowledgeType.ACCEPT);
 *             } catch (Exception e) {
 *                 consumer.acknowledge(record, AcknowledgeType.REJECT);
 *             }
 *         }
 *         consumer.commitSync();
 *     }
 * }</pre>
 *
 * Each record processed is separately acknowledged using a call to {@link #acknowledge(ConsumerRecord, AcknowledgeType)}.
 * The {@link AcknowledgeType} argument indicates whether the record was processed successfully or not. In this case,
 * the bad records are rejected meaning that they’re not eligible for further delivery attempts. For a permanent error
 * such as a semantic error, this is appropriate. For a transient error which might not affect a subsequent processing
 * attempt, {@link AcknowledgeType#RELEASE} is more appropriate because the record remains eligible for further delivery attempts.
 * <p>
 * The calls to {@link #acknowledge(ConsumerRecord, AcknowledgeType)} are simply updating local information in the consumer.
 * It is only once {@link #commitSync()} is called that the acknowledgements are committed by sending the new state
 * information to Kafka.
 *
 * <h3>Reading Transactional Records</h3>
 * The way that share groups handle transactional records is controlled by the {@code group.share.isolation.level}
 * configuration property. In a share group, the isolation level applies to the entire share group, not just individual
 * consumers.
 * <p>
 * In <code>read_uncommitted</code> isolation level, the share group consumes all non-transactional and transactional
 * records. The consumption is bounded by the high-water mark.
 * <p>
 * In <code>read_committed</code> isolation level, the share group only consumes non-transactional records and
 * committed transactional records. The set of records which are eligible to become in-flight records are
 * non-transactional records and committed transactional records only. The consumption is bounded by the last stable
 * offset, so an open transaction blocks the progress of the share group with read_committed isolation level.
 *
 * <h3><a name="renewal">Extending Processing Times using Renewal Acknowledgement</a></h3>
 * For situations in which the processing time is longer than the acquisition lock duration, the application
 * can use <em>renewal acknowledgement</em>. This allows the application to renew its acquisition lock continuously
 * while the processing of a record is in progress. The application must be using explicit acknowledgement.
 * <p>
 * It must call {@link #poll(Duration)} regularly and also call {@link #acknowledge(ConsumerRecord, AcknowledgeType)}
 * specifying {@link AcknowledgeType#RENEW} on each iteration of its poll loop. When a record is renewed successfully,
 * it is returned again by the {@link #poll(Duration)} call. An acknowledgement commit callback can be used to
 * observe the completion of the acknowledgements.
 *
 * <p>This example illustrates how an application could use renewal acknowledgement.
 *
 * <pre>
 * {@code
 *     Properties props = new Properties();
 *     props.setProperty("bootstrap.servers", "localhost:9092");
 *     props.setProperty("group.id", "test");
 *     props.setProperty("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
 *     props.setProperty("value.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
 *     props.setProperty("share.acknowledgement.mode", "explicit");
 *     props.setProperty("share.acquire.mode", "record_limit");
 *     props.setProperty("max.poll.records", "1");
 *
 *     HashMap<Long, ConsumerRecord<String, String>> processing = new HashMap<>();
 *
 *     KafkaShareConsumer<String, String> consumer = new KafkaShareConsumer<>(props);
 *     consumer.setAcknowledgementCommitCallback((offsets, exception) -> {
 *        if (exception != null) {
 *            for (long offset: offsets) {
 *                if (processing.remove(offset) != null) {
 *                    // Cancel the processing for this offset because the acknowledgement failed
 *                }
 *            }
 *        }
 *     });
 *
 *     consumer.subscribe(Arrays.asList("foo"));
 *     while (true) {
 *         ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(1000));
 *
 *         // Get the acquisition lock timeout and prepare to wait half that time before renewing again
 *         int timeToWaitMs = consumer.acquisitionLockTimeoutMs().orElse(10000) / 2;
 *
 *         for (ConsumerRecord<String, String> record : records) {
 *             if (processing.put(record.offset(), record) == null) {
 *                 // Start the processing on another thread
 *             }
 *
 *             // Wait for the processing to complete for up to timeToWaitMs milliseconds
 *
 *             if (processingCompletedSuccessfully) {
 *                 consumer.acknowledge(record, AcknowledgeType.ACCEPT);
 *                 processing.remove(record.offset());
 *             } else if (processingFailed) {
 *                 consumer.acknowledge(record, AcknowledgeType.REJECT);
 *                 processing.remove(record.offset());
 *             } else {
 *                 consumer.acknowledge(record, AcknowledgeType.RENEW);
 *             }
 *         }
 *     }
 * }</pre>
 * <p>
 * Note that using renewal acknowledgements is intended only for situations where the processing times of the records
 * exceeds the acquisition lock duration. Consumers which use renewal acknowledgements can impact the delivery
 * progress of the share group. If the leadership of the partition for a record being delivered changes or the
 * application's connection to the leader broker is disconnected, the current delivery attempt ends.
 *
 * <h3><a name="multithreaded">Multithreaded Processing</a></h3>
 * The consumer is NOT thread-safe. It is the responsibility of the user to ensure that multithreaded access
 * is properly synchronized. Unsynchronized access will result in {@link java.util.ConcurrentModificationException}.
 * <p>
 * The only exception to this rule is {@link #wakeup()} which can safely be used from an external thread to
 * interrupt an active operation. In this case, a {@link org.apache.kafka.common.errors.WakeupException} will be
 * thrown from the thread blocking on the operation. This can be used to shut down the consumer from another thread.
 * The following snippet shows the typical pattern:
 *
 * <pre>
 * {@code
 * public class KafkaShareConsumerRunner implements Runnable {
 *     private final AtomicBoolean closed = new AtomicBoolean(false);
 *     private final KafkaShareConsumer consumer;
 *
 *     public KafkaShareConsumerRunner(KafkaShareConsumer consumer) {
 *       this.consumer = consumer;
 *     }
 *
 *     @Override
 *     public void run() {
 *         try {
 *             consumer.subscribe(Arrays.asList("topic"));
 *             while (!closed.get()) {
 *                 ConsumerRecords records = consumer.poll(Duration.ofMillis(1000));
 *                 // Handle new records
 *             }
 *         } catch (WakeupException e) {
 *             // Ignore exception if closing
 *             if (!closed.get()) throw e;
 *         } finally {
 *             consumer.close();
 *         }
 *     }
 *
 *     // Shutdown hook which can be called from a separate thread
 *     public void shutdown() {
 *         closed.set(true);
 *         consumer.wakeup();
 *     }
 * }
 * }</pre>
 *
 * Then in a separate thread, the consumer can be shutdown by setting the closed flag and waking up the consumer.
 * <pre>
 * {@code
 *     closed.set(true);
 *     consumer.wakeup();
 * }</pre>
 *
 * <p>
 * Note that while it is possible to use thread interrupts instead of {@link #wakeup()} to abort a blocking operation
 * (in which case, {@link InterruptException} will be raised), we discourage their use since they may cause a clean
 * shutdown of the consumer to be aborted. Interrupts are mainly supported for those cases where using {@link #wakeup()}
 * is impossible, such as when a consumer thread is managed by code that is unaware of the Kafka client.
 * <p>
 * We have intentionally avoided implementing a particular threading model for processing. Various options for
 * multithreaded processing are possible, of which the most straightforward is to dedicate a thread to each consumer.
 */
@InterfaceAudience.Public
public class KafkaShareConsumer<K, V> implements ShareConsumer<K, V> {

    private static final ShareConsumerDelegateCreator CREATOR = new ShareConsumerDelegateCreator();

    private final ShareConsumerDelegate<K, V> delegate;

    /**
     * A consumer is instantiated by providing a set of key-value pairs as configuration. Valid configuration strings
     * are documented <a href="http://kafka.apache.org/documentation.html#consumerconfigs" >here</a>. Values can be
     * either strings or objects of the appropriate type (for example a numeric configuration would accept either the
     * string "42" or the integer 42).
     * <p>
     * Valid configuration strings are documented at {@link ConsumerConfig}.
     * <p>
     * Note: after creating a {@code KafkaShareConsumer} you must always {@link #close()} it to avoid resource leaks.
     *
     * @param configs The consumer configs
     */
    public KafkaShareConsumer(Map<String, Object> configs) {
        this(configs, null, null);
    }

    /**
     * A consumer is instantiated by providing a {@link java.util.Properties} object as configuration.
     * <p>
     * Valid configuration strings are documented at {@link ConsumerConfig}.
     * <p>
     * Note: after creating a {@code KafkaShareConsumer} you must always {@link #close()} it to avoid resource leaks.
     *
     * @param properties The consumer configuration properties
     */
    public KafkaShareConsumer(Properties properties) {
        this(properties, null, null);
    }

    /**
     * A consumer is instantiated by providing a {@link java.util.Properties} object as configuration, and a
     * key and a value {@link Deserializer}.
     * <p>
     * Valid configuration strings are documented at {@link ConsumerConfig}.
     * <p>
     * Note: after creating a {@code KafkaShareConsumer} you must always {@link #close()} it to avoid resource leaks.
     *
     * @param properties The consumer configuration properties
     * @param keyDeserializer The deserializer for key that implements {@link Deserializer}. The configure() method
     *            won't be called in the consumer when the deserializer is passed in directly.
     * @param valueDeserializer The deserializer for value that implements {@link Deserializer}. The configure() method
     *            won't be called in the consumer when the deserializer is passed in directly.
     */
    public KafkaShareConsumer(Properties properties,
                              Deserializer<K> keyDeserializer,
                              Deserializer<V> valueDeserializer) {
        this(propsToMap(properties), keyDeserializer, valueDeserializer);
    }

    /**
     * A consumer is instantiated by providing a set of key-value pairs as configuration, and a key and a value {@link Deserializer}.
     * <p>
     * Valid configuration strings are documented at {@link ConsumerConfig}.
     * <p>
     * Note: after creating a {@code KafkaShareConsumer} you must always {@link #close()} it to avoid resource leaks.
     *
     * @param configs The consumer configs
     * @param keyDeserializer The deserializer for key that implements {@link Deserializer}. The configure() method
     *            won't be called in the consumer when the deserializer is passed in directly.
     * @param valueDeserializer The deserializer for value that implements {@link Deserializer}. The configure() method
     *            won't be called in the consumer when the deserializer is passed in directly.
     */
    public KafkaShareConsumer(Map<String, Object> configs,
                              Deserializer<K> keyDeserializer,
                              Deserializer<V> valueDeserializer) {
        this(new ShareConsumerConfig(ShareConsumerConfig.appendDeserializerToConfig(configs, keyDeserializer, valueDeserializer)),
                keyDeserializer, valueDeserializer);
    }

    KafkaShareConsumer(ShareConsumerConfig config,
                              Deserializer<K> keyDeserializer,
                              Deserializer<V> valueDeserializer) {
        delegate = CREATOR.create(config, keyDeserializer, valueDeserializer);
    }

    KafkaShareConsumer(final LogContext logContext,
                       final String clientId,
                       final String groupId,
                       final ShareConsumerConfig config,
                       final Deserializer<K> keyDeserializer,
                       final Deserializer<V> valueDeserializer,
                       final Time time,
                       final KafkaClient client,
                       final ShareSubscriptionState subscriptions,
                       final ShareConsumerMetadata metadata) {
        delegate = CREATOR.create(
                logContext, clientId, groupId, config, keyDeserializer, valueDeserializer,
                time, client, subscriptions, metadata);
    }

    /**
     * Get the current subscription. Will return the same topics used in the most recent call to
     * {@link #subscribe(Collection)}, or an empty set if no such call has been made.
     *
     * <p>The returned set is a snapshot of the current subscription at the time of the call. It will not be updated
     * if the subscription changes afterward.
     *
     * @return An immutable snapshot of the set of topics currently subscribed to
     */
    @Override
    public Set<String> subscription() {
        return delegate.subscription();
    }

    /**
     * Subscribe to the given list of topics to get dynamically assigned partitions.
     * <b>Topic subscriptions are not incremental. This list will replace the current
     * assignment, if there is one.</b> If the given list of topics is empty, it is treated the same as {@link #unsubscribe()}.
     *
     * <p>
     * As part of group management, the coordinator will keep track of the list of consumers that belong to a particular
     * group and will trigger a rebalance operation if any one of the following events are triggered:
     * <ul>
     * <li>A member joins or leaves the share group
     * <li>An existing member of the share group is shut down or fails
     * <li>The number of partitions changes for any of the subscribed topics
     * <li>A subscribed topic is created or deleted
     * </ul>
     *
     * @param topics The list of topics to subscribe to
     *
     * @throws IllegalArgumentException if topics is null or contains null or empty elements
     * @throws KafkaException for any other unrecoverable errors
     */
    @Override
    public void subscribe(Collection<String> topics) {
        delegate.subscribe(topics);
    }

    /**
     * Unsubscribe from topics currently subscribed with {@link #subscribe(Collection)}.
     *
     * @throws KafkaException for any other unrecoverable errors
     */
    @Override
    public void unsubscribe() {
        delegate.unsubscribe();
    }

    /**
     * Deliver records for the topics specified using {@link #subscribe(Collection)}. It is an error to not have
     * subscribed to any topics before polling for data.
     *
     * <p>
     * This method returns immediately if there are records available. Otherwise, it will await the passed timeout.
     * If the timeout expires, an empty record set will be returned.
     *
     * @param timeout The maximum time to block (must not be greater than {@link Long#MAX_VALUE} milliseconds)
     *
     * @return map of topic to records
     *
     * @throws AuthenticationException if authentication fails. See the exception for more details
     * @throws AuthorizationException if caller lacks Read access to any of the subscribed
     *             topics or to the share group. See the exception for more details
     * @throws IllegalArgumentException if the timeout value is negative
     * @throws IllegalStateException if the consumer is not subscribed to any topics, or it is using
     *             explicit acknowledgement and has not acknowledged all records previously delivered
     * @throws ArithmeticException if the timeout is greater than {@link Long#MAX_VALUE} milliseconds.
     * @throws InvalidTopicException if the current subscription contains any invalid
     *             topic (per {@link org.apache.kafka.common.internals.Topic#validate(String)})
     * @throws WakeupException if {@link #wakeup()} is called before or while this method is called
     * @throws InterruptException if the calling thread is interrupted before or while this method is called
     * @throws BootstrapResolutionException if DNS resolution of the bootstrap servers fails within {@code bootstrap.resolve.timeout.ms}
     * @throws KafkaException for any other unrecoverable errors
     */
    @Override
    public ConsumerRecords<K, V> poll(Duration timeout) {
        return delegate.poll(timeout);
    }

    /**
     * Acknowledge successful delivery of a record returned on the last {@link #poll(Duration)} call.
     * The acknowledgement is committed on the next {@link #commitSync()}, {@link #commitAsync()} or
     * {@link #poll(Duration)} call.
     * <p>This method can only be used if the consumer is using <b>explicit acknowledgement</b>.
     *
     * @param record The record to acknowledge
     *
     * @throws IllegalStateException if the record is not waiting to be acknowledged, or the consumer is not using
     *                               explicit acknowledgement
     */
    @Override
    public void acknowledge(ConsumerRecord<K, V> record) {
        delegate.acknowledge(record);
    }

    /**
     * Acknowledge delivery of a record returned on the last {@link #poll(Duration)} call indicating whether
     * it was processed successfully. The acknowledgement is committed on the next {@link #commitSync()},
     * {@link #commitAsync()} or {@link #poll(Duration)} call.
     * <p>This method can only be used if the consumer is using <b>explicit acknowledgement</b>.
     *
     * @param record The record to acknowledge
     * @param type The acknowledge type which indicates whether it was processed successfully
     *
     * @throws IllegalStateException if the record is not waiting to be acknowledged, or the consumer is not using
     *                               explicit acknowledgement
     */
    @Override
    public void acknowledge(ConsumerRecord<K, V> record, AcknowledgeType type) {
        delegate.acknowledge(record, type);
    }

    /**
     * Acknowledge delivery of a record returned on the last {@link #poll(Duration)} call indicating whether
     * it was processed successfully. The acknowledgement is committed on the next {@link #commitSync()},
     * {@link #commitAsync()} or {@link #poll(Duration)} call.
     * <p>This method can only be used if the consumer is using <b>explicit acknowledgement</b>.
     * <p>It provides an alternative to {@link #acknowledge(ConsumerRecord, AcknowledgeType)} for
     * situations where the {@link ConsumerRecord} is not available, such as when the record could not be deserialized.
     *
     * @param topic The topic of the record to acknowledge
     * @param partition The partition of the record to acknowledge
     * @param offset The offset of the record to acknowledge
     * @param type The acknowledge type which indicates whether it was processed successfully
     *
     * @throws IllegalStateException if the record is not waiting to be acknowledged, or the consumer is not using
     *                               explicit acknowledgement
     */

    @Override
    public void acknowledge(String topic, int partition, long offset, AcknowledgeType type) {
        delegate.acknowledge(topic, partition, offset, type);
    }

    /**
     * Commit the acknowledgements for the records returned. If the consumer is using explicit acknowledgement,
     * the acknowledgements to commit have been indicated using {@link #acknowledge(ConsumerRecord)} or
     * {@link #acknowledge(ConsumerRecord, AcknowledgeType)}. If the consumer is using implicit acknowledgement,
     * all the records returned by the latest call to {@link #poll(Duration)} are acknowledged.
     *
     * <p>
     * This is a synchronous commit and will block until either the commit succeeds, an unrecoverable error is
     * encountered (in which case it is thrown to the caller), or the timeout specified by {@code default.api.timeout.ms}
     * expires.
     *
     * @return A map of the results for each topic-partition for which delivery was acknowledged.
     *         If the acknowledgement failed for a topic-partition, an exception is present.
     *
     * @throws WakeupException if {@link #wakeup()} is called before or while this method is called
     * @throws InterruptException if the thread is interrupted while blocked
     * @throws BootstrapResolutionException if DNS resolution of the bootstrap servers fails within {@code bootstrap.resolve.timeout.ms}
     * @throws KafkaException for any other unrecoverable errors
     */
    @Override
    public Map<TopicIdPartition, Optional<KafkaException>> commitSync() {
        return delegate.commitSync();
    }

    /**
     * Commit the acknowledgements for the records returned. If the consumer is using explicit acknowledgement,
     * the acknowledgements to commit have been indicated using {@link #acknowledge(ConsumerRecord)} or
     * {@link #acknowledge(ConsumerRecord, AcknowledgeType)}. If the consumer is using implicit acknowledgement,
     * all the records returned by the latest call to {@link #poll(Duration)} are acknowledged.
     *
     * <p>
     * This is a synchronous commit and will block until either the commit succeeds, an unrecoverable error is
     * encountered (in which case it is thrown to the caller), or the timeout expires.
     *
     * @param timeout The maximum amount of time to await completion of the acknowledgement
     *
     * @return A map of the results for each topic-partition for which delivery was acknowledged.
     *         If the acknowledgement failed for a topic-partition, an exception is present.
     *
     * @throws IllegalArgumentException if the {@code timeout} is negative
     * @throws WakeupException if {@link #wakeup()} is called before or while this method is called
     * @throws InterruptException if the thread is interrupted while blocked
     * @throws KafkaException for any other unrecoverable errors
     */
    @Override
    public Map<TopicIdPartition, Optional<KafkaException>> commitSync(Duration timeout) {
        return delegate.commitSync(timeout);
    }

    /**
     * Commit the acknowledgements for the records returned. If the consumer is using explicit acknowledgement,
     * the acknowledgements to commit have been indicated using {@link #acknowledge(ConsumerRecord)} or
     * {@link #acknowledge(ConsumerRecord, AcknowledgeType)}. If the consumer is using implicit acknowledgement,
     * all the records returned by the latest call to {@link #poll(Duration)} are acknowledged.
     *
     * @throws KafkaException for any other unrecoverable errors
     */
    @Override
    public void commitAsync() {
        delegate.commitAsync();
    }

    /**
     * Sets the acknowledgement commit callback which can be used to handle acknowledgement completion.
     *
     * @param callback The acknowledgement commit callback
     */
    @Override
    public void setAcknowledgementCommitCallback(AcknowledgementCommitCallback callback) {
        delegate.setAcknowledgementCommitCallback(callback);
    }

    /**
     * Binds the transactional producer which commits the acknowledgements of this consumer. This is required before
     * calling {@link #poll(Duration)} when <code>share.acknowledgement.mode</code> is <code>transactional</code>.
     * <p>
     * The records returned by one poll can be acknowledged in a single transaction or in several transactions, one after
     * the other. All of them must be acknowledged, and the last transaction completed, before the next poll. The
     * acquisition locks start when the records are fetched and cannot be renewed in this mode, so use a small
     * <code>max.poll.records</code> if processing is slow.
     * <p>
     * A different producer can be bound when no transaction is pending, for example after the previous producer was fenced.
     *
     * @param producer the transactional producer
     *
     * @throws IllegalStateException if the acknowledgement mode is not transactional, or a transaction with
     *                               acknowledgements of this consumer has not completed
     */
    @Override
    public void setTransactionContextProvider(KafkaProducer<?, ?> producer) {
        delegate.setTransactionContextProvider(producer);
    }

    /**
     * Determines the client's unique client instance ID used for telemetry. This ID is unique to
     * this specific client instance and will not change after it is initially generated.
     * The ID is useful for correlating client operations with telemetry sent to the broker and
     * to its eventual monitoring destinations.
     * <p>
     * If telemetry is enabled, this will first require a connection to the cluster to receive
     * a telemetry subscription. This method waits up to {@code timeout} for the consumer
     * client to complete the request.
     * <p>
     * Client telemetry is controlled by the {@link ConsumerConfig#ENABLE_METRICS_PUSH_CONFIG}
     * configuration property.
     *
     * @param timeout The maximum time to wait for consumer client to determine its client instance ID.
     *                The value must be non-negative. Specifying a timeout of zero means do not
     *                wait for the initial request to complete if it hasn't already.
     *
     * @return The client's instance id used for metrics collection.
     *
     * @throws IllegalArgumentException if the {@code timeout} is negative
     * @throws IllegalStateException if telemetry is not enabled
     * @throws WakeupException if {@link #wakeup()} is called before or while this method is called
     * @throws InterruptException if the thread is interrupted while blocked
     * @throws KafkaException if an unexpected error occurs while trying to determine the client
     *                        instance ID, though this error does not necessarily imply the
     *                        consumer client is otherwise unusable
     * @deprecated Since 4.5, to be removed in Kafka 5.0. Use {@link #clientInstanceId()}.
     */
    @Deprecated(since = "4.5", forRemoval = true)
    @Override
    @SuppressWarnings("removal")
    public Uuid clientInstanceId(Duration timeout) {
        return delegate.clientInstanceId(timeout);
    }

    /**
     * Determines the client's unique client instance ID used for telemetry. This ID is unique to
     * this specific client instance and will not change after it is initially generated.
     * The ID is useful for correlating client operations with telemetry sent to the broker and
     * to its eventual monitoring destinations.
     *
     * @return The client's instance id used for metrics collection.
     *
     * @throws KafkaException if an unexpected error occurs while trying to determine the client
     *                        instance ID, though this error does not necessarily imply the
     *                        consumer client is otherwise unusable
     */
    @Override
    public Uuid clientInstanceId() {
        return delegate.clientInstanceId();
    }

    /**
     * Returns the acquisition lock timeout for the last set of records fetched from the cluster.
     *
     * @return The acquisition lock timeout in milliseconds, or {@code Optional.empty()} if the timeout is not known.
     */
    @Override
    public Optional<Integer> acquisitionLockTimeoutMs() {
        return delegate.acquisitionLockTimeoutMs();
    }

    /**
     * Get the metrics kept by the consumer
     *
     * <p>The returned map is an unmodifiable live view of the metrics. Changes to the underlying
     * metrics will be reflected in the returned map.
     *
     * @return An unmodifiable live view of the map of metrics currently maintained by the consumer
     */
    @Override
    public Map<MetricName, ? extends Metric> metrics() {
        return delegate.metrics();
    }

    /**
     * Add the provided application metric for subscription. This metric will be added to this client's metrics
     * that are available for subscription and sent as telemetry data to the broker.
     * The provided metric must map to an OTLP metric data point type in the OpenTelemetry v1 metrics protobuf message types.
     * Specifically, the metric should be one of the following:
     * <ul>
     *  <li>
     *     Sum: Monotonic total count meter (Counter). Suitable for metrics like total number of X, e.g., total bytes sent.
     *  </li>
     *  <li>
     *     Gauge: Non-monotonic current value meter (UpDownCounter). Suitable for metrics like current value of Y, e.g., current queue count.
     *  </li>
     * </ul>
     * Metrics not matching these types are silently ignored. Executing this method for a previously registered metric
     * is a benign operation and results in updating that metric's entry.
     *
     * @param metric The application metric to register
     */
    @Override
    public void registerMetricForSubscription(KafkaMetric metric) {
        delegate.registerMetricForSubscription(metric);
    }

    /**
     * Remove the provided application metric for subscription. This metric is removed from this client's metrics
     * and will not be available for subscription any longer. Executing this method with a metric that has not been registered is a
     * benign operation and does not result in any action taken (no-op).
     *
     * @param metric The application metric to remove
     */
    @Override
    public void unregisterMetricFromSubscription(KafkaMetric metric) {
        delegate.unregisterMetricFromSubscription(metric);
    }

    /**
     * Close the consumer, waiting for up to the default timeout of 30 seconds for any needed cleanup.
     * This will commit acknowledgements if possible within the default timeout.
     * See {@link #close(Duration)} for details. Note that {@link #wakeup()} cannot be used to interrupt close.
     * <p>
     * This close operation will attempt all shutdown steps even if one of them fails.
     * It logs all encountered errors, continues to execute the next steps, and finally throws the first error found.
     *
     * @throws WakeupException    if {@link #wakeup()} is called before or while this method is called
     * @throws InterruptException if the thread is interrupted before or while this method is called
     * @throws KafkaException     for any other error during close
     */
    @Override
    public void close() {
        delegate.close();
    }

    /**
     * Tries to close the consumer cleanly within the specified timeout. This method waits up to
     * {@code timeout} for the consumer to complete acknowledgements and leave the group.
     * If the consumer is unable to complete acknowledgements and gracefully leave the group
     * before the timeout expires, the consumer is force closed. Note that {@link #wakeup()} cannot be
     * used to interrupt close.
     * <p>
     * The actual maximum wait time is bounded by the {@link ConsumerConfig#REQUEST_TIMEOUT_MS_CONFIG} setting, which
     * only applies to operations performed with the broker (coordinator-related requests).
     * Even if a larger timeout is specified, the consumer will not wait longer than
     * {@link ConsumerConfig#REQUEST_TIMEOUT_MS_CONFIG} for these requests to complete during the close operation.
     * Note that the execution time of callbacks (such as {@link AcknowledgementCommitCallback}) do not consume time from the close timeout.
     * <p>
     * This close operation will attempt all shutdown steps even if one of them fails.
     * It logs all encountered errors, continues to execute the next steps, and finally throws the first error found.
     *
     * @param timeout The maximum time to wait for consumer to close gracefully. The value must be
     *                non-negative. Specifying a timeout of zero means do not wait for pending requests to complete.
     * @throws IllegalArgumentException if the {@code timeout} is negative
     * @throws WakeupException          if {@link #wakeup()} is called before or while this method is called
     * @throws InterruptException       if the thread is interrupted before or while this method is called
     * @throws KafkaException           for any other error during close
     */
    @Override
    public void close(Duration timeout) {
        delegate.close(timeout);
    }

    /**
     * Wake up the consumer. This method is thread-safe and is useful in particular to abort a long poll.
     * The thread which is blocking in an operation will throw {@link WakeupException}.
     * If no thread is blocking in a method which can throw {@link WakeupException},
     * the next call to such a method will raise it instead.
     */
    @Override
    public void wakeup() {
        delegate.wakeup();
    }

    Metrics metricsRegistry() {
        return delegate.metricsRegistry();
    }

    KafkaShareConsumerMetrics kafkaShareConsumerMetrics() {
        return delegate.kafkaShareConsumerMetrics();
    }
}
