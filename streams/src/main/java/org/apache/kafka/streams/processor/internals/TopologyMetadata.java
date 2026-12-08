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
package org.apache.kafka.streams.processor.internals;

import org.apache.kafka.clients.consumer.internals.AutoOffsetResetStrategy;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.utils.internals.LogContext;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TopologyConfig.TaskConfig;
import org.apache.kafka.streams.errors.TopologyException;
import org.apache.kafka.streams.internals.StreamsConfigUtils;
import org.apache.kafka.streams.internals.StreamsConfigUtils.ProcessingMode;
import org.apache.kafka.streams.processor.StateStore;
import org.apache.kafka.streams.processor.TaskId;
import org.apache.kafka.streams.processor.internals.InternalTopologyBuilder.TopicsInfo;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.regex.Pattern;

public class TopologyMetadata {
    private Logger log;

    private static final Pattern EMPTY_ZERO_LENGTH_PATTERN = Pattern.compile("");

    private final StreamsConfig config;
    private final ProcessingMode processingMode;
    private final TaskExecutionMetadata taskExecutionMetadata;
    private final AtomicBoolean paused = new AtomicBoolean(false);

    private final InternalTopologyBuilder builder;

    private ProcessorTopology globalTopology;
    private final Map<String, StateStore> globalStateStores = new HashMap<>();

    public TopologyMetadata(final InternalTopologyBuilder builder,
                            final StreamsConfig config) {
        this.processingMode = StreamsConfigUtils.processingMode(config);
        this.config = config;
        this.log = LoggerFactory.getLogger(getClass());
        this.builder = builder;
        this.taskExecutionMetadata = new TaskExecutionMetadata(paused, processingMode);
    }

    // Need to (re)set the log here to pick up the `processId` part of the clientId in the prefix
    public void setLog(final LogContext logContext) {
        log = logContext.logger(getClass());
    }
    
    public ProcessingMode processingMode() {
        return processingMode;
    }

    public boolean streamsProtocolEnabled() {
        return StreamsConfigUtils.streamsProtocolEnabled(config);
    }

    public TaskExecutionMetadata taskExecutionMetadata() {
        return taskExecutionMetadata;
    }

    public void pause() {
        paused.set(true);
    }

    public boolean isPaused() {
        return paused.get();
    }

    public void resume() {
        paused.set(false);
    }

    public TaskConfig taskConfig() {
        return builder.topologyConfigs().getTaskConfig();
    }

    public void buildAndRewriteTopology() {
        builder.rewriteTopology(config);
        builder.buildTopology();

        globalTopology = builder.buildGlobalStateTopology();
        if (globalTopology != null) {
            globalStateStores.putAll(builder.globalStateStores());
        }
    }

    public int numStreamThreads(final StreamsConfig config) {
        final int configuredNumStreamThreads = config.getInt(StreamsConfig.NUM_STREAM_THREADS_CONFIG);

        // If both the global and non-global topologies are empty, this indicates a bug in user code
        if (hasNoLocalTopology() && !hasGlobalTopology()) {
            log.error("Topology with no input topics will create no stream threads and no global thread.");
            throw new TopologyException("Topology has no stream threads and no global threads, " +
                                            "must subscribe to at least one source topic or global table.");
        }

        // Lastly we check for an empty non-global topology and override the threads to zero if set otherwise
        if (configuredNumStreamThreads != 0 && hasNoLocalTopology()) {
            log.info("Overriding number of StreamThreads to zero for global-only topology");
            return 0;
        }

        return configuredNumStreamThreads;
    }

    /**
     * @return true iff the topology has a global topology
     */
    public boolean hasGlobalTopology() {
        return builder.hasGlobalStores();
    }

    /**
     * @return true iff the topology has no local (aka non-global) topology
     */
    public boolean hasNoLocalTopology() {
        return builder.hasNoLocalTopology();
    }

    public boolean hasPersistentStores() {
        return builder.hasPersistentStores();
    }

    public boolean hasStore(final String name) {
        return builder.hasStore(name);
    }

    public boolean hasOffsetResetOverrides() {
        return builder.hasOffsetResetOverrides();
    }

    public Optional<AutoOffsetResetStrategy> offsetResetStrategy(final String topic) {
        if (builder.containsTopic(topic)) {
            return Optional.ofNullable(builder.offsetResetStrategy(topic));
        }
        log.warn("Unable to look up offset reset strategy for topic {} " +
            "as this topic does not appear in the sources of the topology\n " +
                "This may be due to natural race condition when removing a topology but it should not " +
                "persist or appear frequently.",
            topic
        );
        // returning `null` for an Optional return type triggers spotbugs
        // we added an exception for NP_OPTIONAL_RETURN_NULL for this method
        // when we remove NamedTopologies, we can remove this exception
        return null;
    }

    public Collection<String> allFullSourceTopicNames() {
        return new ArrayList<>(builder.fullSourceTopicNames());
    }

    Pattern sourceTopicPattern() {
        final String patternString = builder.sourceTopicPatternString();
        return patternString.isEmpty() ? EMPTY_ZERO_LENGTH_PATTERN : Pattern.compile(patternString);
    }

    public boolean usesPatternSubscription() {
        return builder.usesPatternSubscription();
    }

    public String topologyDescriptionString() {
        return builder.describe().toString();
    }

    /**
     * @return the {@link ProcessorTopology subtopology} built for this task, guaranteed to be non-null
     */
    public ProcessorTopology buildSubtopology(final TaskId task) {
        return builder.buildSubtopology(task.subtopology());
    }

    public ProcessorTopology globalTaskTopology() {
        return globalTopology;
    }

    public Map<String, StateStore> globalStateStores() {
        return globalStateStores;
    }

    public Set<String> stateStoreNamesForSubtopology(final int subtopologyId) {
        return builder.stateStoreNamesForSubtopology(subtopologyId);
    }

    public Map<String, List<String>> stateStoreNameToSourceTopics() {
        return builder.stateStoreNameToFullSourceTopicNames();
    }

    public String storeForChangelogTopic(final String topicName) {
        final String store = builder.storeForChangelogTopic(topicName);
        if (store != null) {
            return store;
        }
        log.warn("Unable to locate any store for topic {}", topicName);
        return "";
    }

    /**
     * @param storeName       the name of the state store
     * @return topics subscribed from source processors that are connected to these state stores
     */
    public Collection<String> sourceTopicsForStore(final String storeName) {
        return builder.sourceTopicsForStore(storeName);
    }

    /**
     * @return    map of all subtopologies to topics info
     */
    public Map<Subtopology, TopicsInfo> subtopologyTopicsInfoMap() {
        return builder.subtopologyToTopicsInfo();
    }

    public Map<String, List<String>> nodeToSourceTopics() {
        return builder.nodeToSourceTopics();
    }

    void addSubscribedTopicsFromMetadata(final Set<String> topics, final String logPrefix) {
        builder.addSubscribedTopicsFromMetadata(topics, logPrefix);
    }

    void addSubscribedTopicsFromAssignment(final Set<TopicPartition> partitions, final String logPrefix) {
        builder.addSubscribedTopicsFromAssignment(partitions, logPrefix);
    }

    public Collection<Set<String>> copartitionGroups() {
        return builder.copartitionGroups();
    }

    public InternalTopologyBuilder builder() {
        return builder;
    }

    public static class Subtopology implements Comparable<Subtopology> {
        final int nodeGroupId;

        public Subtopology(final int nodeGroupId) {
            this.nodeGroupId = nodeGroupId;
        }

        @Override
        public boolean equals(final Object o) {
            if (this == o) {
                return true;
            }
            if (o == null || getClass() != o.getClass()) {
                return false;
            }
            final Subtopology that = (Subtopology) o;
            return nodeGroupId == that.nodeGroupId;
        }

        @Override
        public int hashCode() {
            return Objects.hash(nodeGroupId);
        }

        @Override
        public int compareTo(final Subtopology other) {
            return Integer.compare(nodeGroupId, other.nodeGroupId);
        }
    }
}
