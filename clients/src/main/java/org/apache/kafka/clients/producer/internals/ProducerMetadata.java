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
package org.apache.kafka.clients.producer.internals;

import org.apache.kafka.clients.Metadata;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.internals.ClusterResourceListeners;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.requests.MetadataRequest;
import org.apache.kafka.common.requests.MetadataResponse;
import org.apache.kafka.common.utils.Timer;
import org.apache.kafka.common.utils.internals.LogContext;

import org.slf4j.Logger;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalInt;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

public class ProducerMetadata extends Metadata {
    // If a topic hasn't been accessed for this many milliseconds, it is removed from the cache.
    private final long metadataIdleMs;

    /* Topics with expiry time */
    private final Map<String, Long> topics = new ConcurrentHashMap<>();
    private final Set<String> newTopics = new HashSet<>();
    private final Logger log;
    private Map<String, Errors> errors = null;

    public ProducerMetadata(long refreshBackoffMs,
                            long refreshBackoffMaxMs,
                            long metadataExpireMs,
                            long metadataIdleMs,
                            LogContext logContext,
                            ClusterResourceListeners clusterResourceListeners) {
        super(refreshBackoffMs, refreshBackoffMaxMs, metadataExpireMs, logContext, clusterResourceListeners);
        this.metadataIdleMs = metadataIdleMs;
        this.log = logContext.logger(ProducerMetadata.class);
    }

    @Override
    public synchronized MetadataRequest.Builder newMetadataRequestBuilder() {
        return new MetadataRequest.Builder(new ArrayList<>(topics.keySet()), true);
    }

    @Override
    public synchronized MetadataRequest.Builder newMetadataRequestBuilderForNewTopics() {
        return new MetadataRequest.Builder(new ArrayList<>(newTopics), true);
    }

    public void add(String topic, long nowMs) {
        Objects.requireNonNull(topic, "topic cannot be null");
        long expiryTime = nowMs + metadataIdleMs;
        // replace() only writes if the topic is still present, so there's no window in which a topic
        // concurrently evicted by retainTopic() could get silently re-inserted without newTopics bookkeeping.
        if (topics.replace(topic, expiryTime) != null) {
            return;
        }
        synchronized (this) {
            // New (or concurrently-evicted) topic: topics.put() and newTopics.add() must happen atomically
            // with retainTopic(), hence the shared lock.
            if (topics.put(topic, expiryTime) == null) {
                newTopics.add(topic);
                requestUpdateForNewTopics();
            }
        }
    }

    /**
     * Atomically add a batch of topics to the working set, refreshing the
     * expiry for those already present. If any of the topics was newly added,
     * a partial metadata refresh is requested and the current updateVersion is
     * returned so the caller can pass it to {@link #awaitUpdate(int, long)} to
     * wait for the next response. Returns an empty {@code OptionalInt} when no
     * topic was newly added (no refresh requested, nothing to wait for).
     */
    public synchronized OptionalInt add(Collection<String> topics, long nowMs) {
        boolean anyNew = false;
        for (String topic : topics) {
            if (this.topics.put(topic, nowMs + metadataIdleMs) == null) {
                newTopics.add(topic);
                anyNew = true;
            }
        }
        return anyNew ? OptionalInt.of(requestUpdateForNewTopics()) : OptionalInt.empty();
    }

    public synchronized int requestUpdateForTopic(String topic) {
        if (newTopics.contains(topic)) {
            return requestUpdateForNewTopics();
        } else {
            return requestUpdate(false);
        }
    }

    // Visible for testing
    synchronized Set<String> topics() {
        return topics.keySet();
    }

    // Visible for testing
    synchronized Set<String> newTopics() {
        return newTopics;
    }

    public synchronized boolean containsTopic(String topic) {
        return topics.containsKey(topic);
    }

    @Override
    public synchronized boolean retainTopic(String topic, boolean isInternal, long nowMs) {
        Long expireMs = topics.get(topic);
        if (expireMs == null) {
            return false;
        }
        if (newTopics.contains(topic)) {
            return true;
        }
        if (expireMs > nowMs) {
            return true;
        }
        // Only remove if the expiry we read is still current: the lock-free refresh path in add() can
        // race with this check, and a plain remove(topic) would drop a concurrently-refreshed entry.
        if (topics.remove(topic, expireMs)) {
            log.debug("Removing unused topic {} from the metadata list, expiryMs {} now {}", topic, expireMs, nowMs);
            return false;
        }
        return true;
    }

    /**
     * Wait for metadata update until the current version is larger than the last version we know of
     */
    public synchronized void awaitUpdate(final int lastVersion, final Timer timer) throws InterruptedException {
        while (true) {
            // Throw fatal exceptions, if there are any. Recoverable topic errors will be handled by the caller.
            maybeThrowFatalException();
            if (updateVersion() > lastVersion || isClosed())
                break;

            timer.update();
            if (timer.isExpired())
                throw new TimeoutException("Failed to update metadata after " + timer.timeoutMs() + " ms.");

            wait(timer.remainingMs());
        }

        if (isClosed())
            throw new KafkaException("Requested metadata update after close");
    }

    @Override
    public synchronized void update(int requestVersion, MetadataResponse response, boolean isPartialUpdate, long nowMs) {
        super.update(requestVersion, response, isPartialUpdate, nowMs);
        errors = response.errors();
        // The producer only throws a recorded fatal error when it next waits for metadata, which may be much later
        // (e.g. for a new topic or one that has gone idle). Drop any authentication error now that metadata can be
        // fetched, even though the broker that caused it may still be failing. If it is, the next failed connection
        // attempt records the error again.
        clearFatalAuthenticationException();

        // Remove all topics in the response that are in the new topic set. Note that if an error was encountered for a
        // new topic's metadata, then any work to resolve the error will include the topic in a full metadata update.
        if (!newTopics.isEmpty()) {
            for (MetadataResponse.TopicMetadata metadata : response.topicMetadata()) {
                newTopics.remove(metadata.topic());
            }
        }

        notifyAll();
    }

    public Errors getError(final String topic) {
        if (errors != null) {
            return errors.get(topic);
        }
        return null;
    }

    @Override
    public synchronized void fatalError(KafkaException fatalException) {
        super.fatalError(fatalException);
        notifyAll();
    }

    /**
     * Close this instance and notify any awaiting threads.
     */
    @Override
    public synchronized void close() {
        super.close();
        notifyAll();
    }

}
