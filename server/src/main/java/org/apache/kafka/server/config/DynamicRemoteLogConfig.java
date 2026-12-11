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
package org.apache.kafka.server.config;

import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.server.log.remote.storage.RemoteLogManager;
import org.apache.kafka.server.log.remote.storage.RemoteLogManagerConfig;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.function.IntConsumer;
import java.util.function.LongConsumer;
import java.util.function.Supplier;
import java.util.function.ToIntFunction;

public class DynamicRemoteLogConfig implements BrokerReconfigurable {

    private static final Logger LOG = LoggerFactory.getLogger(DynamicRemoteLogConfig.class);

    public static final Set<String> RECONFIGURABLE_CONFIGS = Set.of(
            RemoteLogManagerConfig.REMOTE_LOG_INDEX_FILE_CACHE_TOTAL_SIZE_BYTES_PROP,
            RemoteLogManagerConfig.REMOTE_FETCH_MAX_WAIT_MS_PROP,
            RemoteLogManagerConfig.REMOTE_LOG_MANAGER_COPY_MAX_BYTES_PER_SECOND_PROP,
            RemoteLogManagerConfig.REMOTE_LOG_MANAGER_FETCH_MAX_BYTES_PER_SECOND_PROP,
            RemoteLogManagerConfig.REMOTE_FETCH_PRINCIPAL_METRICS_ENABLE_PROP,
            RemoteLogManagerConfig.REMOTE_FETCH_PRINCIPAL_METRICS_TTL_MS_PROP,
            RemoteLogManagerConfig.REMOTE_FETCH_PRINCIPAL_METRICS_MAX_KEYS_PROP,
            RemoteLogManagerConfig.REMOTE_LIST_OFFSETS_REQUEST_TIMEOUT_MS_PROP,
            RemoteLogManagerConfig.REMOTE_LOG_MANAGER_COPIER_THREAD_POOL_SIZE_PROP,
            RemoteLogManagerConfig.REMOTE_LOG_MANAGER_EXPIRATION_THREAD_POOL_SIZE_PROP,
            RemoteLogManagerConfig.REMOTE_LOG_MANAGER_FOLLOWER_THREAD_POOL_SIZE_PROP,
            RemoteLogManagerConfig.REMOTE_LOG_READER_THREADS_PROP);

    private static final List<String> BYTES_CONFIGS = List.of(
            RemoteLogManagerConfig.REMOTE_LOG_INDEX_FILE_CACHE_TOTAL_SIZE_BYTES_PROP,
            RemoteLogManagerConfig.REMOTE_LOG_MANAGER_COPY_MAX_BYTES_PER_SECOND_PROP,
            RemoteLogManagerConfig.REMOTE_LOG_MANAGER_FETCH_MAX_BYTES_PER_SECOND_PROP);

    private static final List<String> THREAD_COUNT_CONFIGS = List.of(
            RemoteLogManagerConfig.REMOTE_LOG_READER_THREADS_PROP,
            RemoteLogManagerConfig.REMOTE_LOG_MANAGER_COPIER_THREAD_POOL_SIZE_PROP,
            RemoteLogManagerConfig.REMOTE_LOG_MANAGER_EXPIRATION_THREAD_POOL_SIZE_PROP,
            RemoteLogManagerConfig.REMOTE_LOG_MANAGER_FOLLOWER_THREAD_POOL_SIZE_PROP);

    private final Supplier<AbstractKafkaConfig> currentConfig;
    private final Optional<RemoteLogManager> remoteLogManager;

    public DynamicRemoteLogConfig(Supplier<AbstractKafkaConfig> currentConfig, Optional<RemoteLogManager> remoteLogManager) {
        this.currentConfig = currentConfig;
        this.remoteLogManager = remoteLogManager;
    }

    @Override
    public Set<String> reconfigurableConfigs() {
        return RECONFIGURABLE_CONFIGS;
    }

    @Override
    public void validateReconfiguration(AbstractKafkaConfig newConfig) {
        AbstractKafkaConfig config = currentConfig.get();
        for (String k : BYTES_CONFIGS) {
            long newValue = newConfig.getLong(k);
            long oldValue = config.getLong(k);
            if (newValue != oldValue && newValue <= 0) {
                throw new ConfigException(
                    "Dynamic remote log manager config update validation failed for %s=%d, value should be at least 1".formatted(k, newValue));
            }
        }

        for (String k : THREAD_COUNT_CONFIGS) {
            int newValue = newConfig.getInt(k);
            // This logic preserves backward compatibility in scenarios where
            // `remote.log.manager.thread.pool.size` is configured in config file,
            // but `remote.log.manager.follower.thread.pool.size` is set dynamically.
            // This can be removed once `remote.log.manager.thread.pool.size` is removed.
            int oldValue = RemoteLogManagerConfig.REMOTE_LOG_MANAGER_FOLLOWER_THREAD_POOL_SIZE_PROP.equals(k)
                ? config.remoteLogManagerConfig().remoteLogManagerFollowerThreadPoolSize()
                : config.getInt(k);
            if (newValue != oldValue) {
                if (newValue <= 0)
                    throw new ConfigException(
                        "Dynamic thread count update validation failed for %s=%d, value should be at least 1".formatted(k, newValue));
                if (newValue < oldValue / 2)
                    throw new ConfigException(
                        "Dynamic thread count update validation failed for %s=%d, value should be at least half the current value %d".formatted(k, newValue, oldValue));
                if (newValue > oldValue * 2)
                    throw new ConfigException(
                        "Dynamic thread count update validation failed for %s=%d, value should not be greater than double the current value %d".formatted(k, newValue, oldValue));
            }
        }
    }

    @Override
    public void reconfigure(AbstractKafkaConfig oldConfig, AbstractKafkaConfig newConfig) {
        remoteLogManager.ifPresent(rlm -> {
            maybeUpdate(oldConfig, newConfig, RemoteLogManagerConfig.REMOTE_LOG_INDEX_FILE_CACHE_TOTAL_SIZE_BYTES_PROP, rlm::resizeCacheSize);
            maybeUpdate(oldConfig, newConfig, RemoteLogManagerConfig.REMOTE_LOG_MANAGER_COPY_MAX_BYTES_PER_SECOND_PROP, rlm::updateCopyQuota);
            maybeUpdate(oldConfig, newConfig, RemoteLogManagerConfig.REMOTE_LOG_MANAGER_FETCH_MAX_BYTES_PER_SECOND_PROP, rlm::updateFetchQuota);

            RemoteLogManagerConfig newRLMConfig = newConfig.remoteLogManagerConfig();
            RemoteLogManagerConfig oldRLMConfig = oldConfig.remoteLogManagerConfig();
            maybeResize(oldRLMConfig, newRLMConfig, RemoteLogManagerConfig::remoteLogManagerCopierThreadPoolSize, rlm::resizeCopierThreadPool);
            maybeResize(oldRLMConfig, newRLMConfig, RemoteLogManagerConfig::remoteLogManagerExpirationThreadPoolSize, rlm::resizeExpirationThreadPool);
            maybeResize(oldRLMConfig, newRLMConfig, RemoteLogManagerConfig::remoteLogManagerFollowerThreadPoolSize, rlm::resizeFollowerThreadPool);
            maybeResize(oldRLMConfig, newRLMConfig, RemoteLogManagerConfig::remoteLogReaderThreads, rlm::resizeReaderThreadPool);

            if (newRLMConfig.remoteFetchPrincipalMetricsEnabled() != oldRLMConfig.remoteFetchPrincipalMetricsEnabled()) {
                rlm.updateFetchPrincipalMetricsEnabled(newRLMConfig.remoteFetchPrincipalMetricsEnabled());
            }
            if (newRLMConfig.remoteFetchPrincipalMetricsTtlMs() != oldRLMConfig.remoteFetchPrincipalMetricsTtlMs()) {
                rlm.updateFetchPrincipalMetricsTtlMs(newRLMConfig.remoteFetchPrincipalMetricsTtlMs());
            }
            if (newRLMConfig.remoteFetchPrincipalMetricsMaxKeys() != oldRLMConfig.remoteFetchPrincipalMetricsMaxKeys()) {
                rlm.updateFetchPrincipalMetricsMaxKeys(newRLMConfig.remoteFetchPrincipalMetricsMaxKeys());
            }
        });
    }

    private static void maybeUpdate(AbstractKafkaConfig oldConfig, AbstractKafkaConfig newConfig, String name, LongConsumer update) {
        long oldValue = oldConfig.getLong(name);
        long newValue = newConfig.getLong(name);
        if (oldValue != newValue) {
            update.accept(newValue);
            LOG.info("Dynamic remote log manager config: {} updated, old value: {}, new value: {}", name, oldValue, newValue);
        }
    }

    private static void maybeResize(RemoteLogManagerConfig oldConfig, RemoteLogManagerConfig newConfig,
                                    ToIntFunction<RemoteLogManagerConfig> size, IntConsumer resize) {
        int newSize = size.applyAsInt(newConfig);
        if (size.applyAsInt(oldConfig) != newSize) {
            resize.accept(newSize);
        }
    }
}
