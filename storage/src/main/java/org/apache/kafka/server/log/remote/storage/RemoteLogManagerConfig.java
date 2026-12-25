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
package org.apache.kafka.server.log.remote.storage;

import org.apache.kafka.common.config.AbstractConfig;
import org.apache.kafka.common.config.ConfigDef;

import java.util.Collections;
import java.util.Map;

import static org.apache.kafka.common.config.ConfigDef.Importance.LOW;
import static org.apache.kafka.common.config.ConfigDef.Importance.MEDIUM;
import static org.apache.kafka.common.config.ConfigDef.Range.atLeast;
import static org.apache.kafka.common.config.ConfigDef.Range.between;
import static org.apache.kafka.common.config.ConfigDef.Type.BOOLEAN;
import static org.apache.kafka.common.config.ConfigDef.Type.DOUBLE;
import static org.apache.kafka.common.config.ConfigDef.Type.INT;
import static org.apache.kafka.common.config.ConfigDef.Type.LONG;
import static org.apache.kafka.common.config.ConfigDef.Type.STRING;

public final class RemoteLogManagerConfig {

    /**
     * Prefix used for properties to be passed to {@link RemoteStorageManager} implementation. Remote log subsystem collects all the properties having
     * this prefix and passes to {@code RemoteStorageManager} using {@link RemoteStorageManager#configure(Map)}.
     */
    public static final String REMOTE_STORAGE_MANAGER_CONFIG_PREFIX_PROP = "remote.log.storage.manager.impl.prefix";
    public static final String REMOTE_STORAGE_MANAGER_CONFIG_PREFIX_DOC = "Prefix used for properties to be passed to RemoteStorageManager " +
            "implementation. For example this value can be <code>rsm.config.</code>.";
    public static final String DEFAULT_REMOTE_STORAGE_MANAGER_CONFIG_PREFIX = "rsm.config.";

    /**
     * Prefix used for properties to be passed to {@link RemoteLogMetadataManager} implementation. Remote log subsystem collects all the properties having
     * this prefix and passed to {@code RemoteLogMetadataManager} using {@link RemoteLogMetadataManager#configure(Map)}.
     */
    public static final String REMOTE_LOG_METADATA_MANAGER_CONFIG_PREFIX_PROP = "remote.log.metadata.manager.impl.prefix";
    public static final String REMOTE_LOG_METADATA_MANAGER_CONFIG_PREFIX_DOC = "Prefix used for properties to be passed to RemoteLogMetadataManager " +
            "implementation. For example this value can be <code>rlmm.config.</code>.";
    public static final String DEFAULT_REMOTE_LOG_METADATA_MANAGER_CONFIG_PREFIX = "rlmm.config.";

    public static final String REMOTE_LOG_STORAGE_SYSTEM_ENABLE_PROP = "remote.log.storage.system.enable";
    public static final String REMOTE_LOG_STORAGE_SYSTEM_ENABLE_DOC = "Whether to enable tiered storage functionality in a broker or not. " +
            "When it is true broker starts all the services required for the tiered storage functionality.";
    public static final boolean DEFAULT_REMOTE_LOG_STORAGE_SYSTEM_ENABLE = false;

    public static final String REMOTE_STORAGE_MANAGER_CLASS_NAME_PROP = "remote.log.storage.manager.class.name";
    public static final String REMOTE_STORAGE_MANAGER_CLASS_NAME_DOC = "Fully qualified class name of <code>RemoteStorageManager</code> implementation.";

    public static final String REMOTE_STORAGE_MANAGER_CLASS_PATH_PROP = "remote.log.storage.manager.class.path";
    public static final String REMOTE_STORAGE_MANAGER_CLASS_PATH_DOC = "Class path of the <code>RemoteStorageManager</code> implementation. " +
            "If specified, the RemoteStorageManager implementation and its dependent libraries will be loaded by a dedicated " +
            "classloader which searches this class path before the Kafka broker class path. The syntax of this parameter is same " +
            "as the standard Java class path string.";

    public static final String REMOTE_LOG_METADATA_MANAGER_CLASS_NAME_PROP = "remote.log.metadata.manager.class.name";
    public static final String REMOTE_LOG_METADATA_MANAGER_CLASS_NAME_DOC = "Fully qualified class name of <code>RemoteLogMetadataManager</code> implementation.";
    public static final String DEFAULT_REMOTE_LOG_METADATA_MANAGER_CLASS_NAME = "org.apache.kafka.server.log.remote.metadata.storage.TopicBasedRemoteLogMetadataManager";

    public static final String REMOTE_LOG_METADATA_MANAGER_CLASS_PATH_PROP = "remote.log.metadata.manager.class.path";
    public static final String REMOTE_LOG_METADATA_MANAGER_CLASS_PATH_DOC = "Class path of the <code>RemoteLogMetadataManager</code> implementation. " +
            "If specified, the RemoteLogMetadataManager implementation and its dependent libraries will be loaded by a dedicated " +
            "classloader which searches this class path before the Kafka broker class path. The syntax of this parameter is same " +
            "as the standard Java class path string.";

    public static final String REMOTE_LOG_METADATA_MANAGER_LISTENER_NAME_PROP = "remote.log.metadata.manager.listener.name";
    public static final String REMOTE_LOG_METADATA_MANAGER_LISTENER_NAME_DOC = "Listener name of the local broker to which it should get connected if " +
            "needed by RemoteLogMetadataManager implementation.";

    public static final String REMOTE_LOG_METADATA_CUSTOM_METADATA_MAX_BYTES_PROP = "remote.log.metadata.custom.metadata.max.bytes";
    public static final String REMOTE_LOG_METADATA_CUSTOM_METADATA_MAX_BYTES_DOC = "The maximum size of custom metadata in bytes that the broker " +
            "should accept from a remote storage plugin. If custom  metadata exceeds this limit, the updated segment metadata " +
            "will not be stored, the copied data will be attempted to delete, " +
            "and the remote copying task for this topic-partition will stop with an error.";
    public static final int DEFAULT_REMOTE_LOG_METADATA_CUSTOM_METADATA_MAX_BYTES = 128;

    public static final String REMOTE_LOG_INDEX_FILE_CACHE_TOTAL_SIZE_BYTES_PROP = "remote.log.index.file.cache.total.size.bytes";
    public static final String REMOTE_LOG_INDEX_FILE_CACHE_TOTAL_SIZE_BYTES_DOC = "The total size of the space allocated to store index files fetched " +
            "from remote storage in the local storage.";
    public static final long DEFAULT_REMOTE_LOG_INDEX_FILE_CACHE_TOTAL_SIZE_BYTES = 1024 * 1024 * 1024L;

    public static final String REMOTE_LOG_INDEX_FILE_CACHE_TTL_MS_PROP = "remote.log.index.file.cache.ttl.ms";
    public static final String REMOTE_LOG_INDEX_FILE_CACHE_TTL_MS_DOC = "The maximum time in milliseconds an index file entry can remain in the cache " +
            "after its last access. After this duration, the entry will be evicted even if there is available space. " +
            "This helps prevent stale index files from remaining in cache indefinitely, particularly when a broker is no longer the leader " +
            "for a partition or when read-from-replica is enabled. Evicted index files are automatically re-fetched from remote storage when needed. " +
            "Default is 15 minutes (900000 ms), which provides sufficient time for clients to read a partition/segment while ensuring stale entries " +
            "don't accumulate. Set to -1 to disable time-based eviction and use only size-based eviction.";
    public static final long DEFAULT_REMOTE_LOG_INDEX_FILE_CACHE_TTL_MS = 900000L; // 15 minutes

    public static final String REMOTE_LOG_MANAGER_FOLLOWER_THREAD_POOL_SIZE_PROP = "remote.log.manager.follower.thread.pool.size";
    public static final String REMOTE_LOG_MANAGER_FOLLOWER_THREAD_POOL_SIZE_DOC = "Size of the thread pool used in scheduling follower tasks to read " +
            "the highest-uploaded remote-offset for follower partitions.";
    public static final int DEFAULT_REMOTE_LOG_MANAGER_FOLLOWER_THREAD_POOL_SIZE = 2;

    @Deprecated(since = "4.2", forRemoval = true)
    public static final String REMOTE_LOG_MANAGER_THREAD_POOL_SIZE_PROP = "remote.log.manager.thread.pool.size";
    @Deprecated(since = "4.2", forRemoval = true)
    public static final String REMOTE_LOG_MANAGER_THREAD_POOL_SIZE_DOC = "Size of the thread pool used in scheduling follower tasks to read " +
            "the highest-uploaded remote-offset for follower partitions. This config is deprecated since 4.2, please use <code>" +
            REMOTE_LOG_MANAGER_FOLLOWER_THREAD_POOL_SIZE_PROP + "</code> instead.";
    @Deprecated(since = "4.2", forRemoval = true)
    public static final int DEFAULT_REMOTE_LOG_MANAGER_THREAD_POOL_SIZE = DEFAULT_REMOTE_LOG_MANAGER_FOLLOWER_THREAD_POOL_SIZE;

    public static final String REMOTE_LOG_MANAGER_COPIER_THREAD_POOL_SIZE_PROP = "remote.log.manager.copier.thread.pool.size";
    public static final String REMOTE_LOG_MANAGER_COPIER_THREAD_POOL_SIZE_DOC = "Size of the thread pool used in scheduling tasks " +
            "to copy segments.";
    public static final int DEFAULT_REMOTE_LOG_MANAGER_COPIER_THREAD_POOL_SIZE = 10;

    public static final String REMOTE_LOG_MANAGER_EXPIRATION_THREAD_POOL_SIZE_PROP = "remote.log.manager.expiration.thread.pool.size";
    public static final String REMOTE_LOG_MANAGER_EXPIRATION_THREAD_POOL_SIZE_DOC = "Size of the thread pool used in scheduling tasks " +
            "to clean up the expired remote log segments.";
    public static final int DEFAULT_REMOTE_LOG_MANAGER_EXPIRATION_THREAD_POOL_SIZE = 10;

    public static final String REMOTE_LOG_MANAGER_TASK_INTERVAL_MS_PROP = "remote.log.manager.task.interval.ms";
    public static final String REMOTE_LOG_MANAGER_TASK_INTERVAL_MS_DOC = "Interval at which remote log manager runs the scheduled tasks like copy " +
            "segments, and clean up remote log segments.";
    public static final long DEFAULT_REMOTE_LOG_MANAGER_TASK_INTERVAL_MS = 30 * 1000L;

    public static final String REMOTE_LOG_MANAGER_TASK_RETRY_BACK_OFF_MS_PROP = "remote.log.manager.task.retry.backoff.ms";
    public static final String REMOTE_LOG_MANAGER_TASK_RETRY_BACK_OFF_MS_DOC = "The initial amount of wait in milliseconds before the request is retried again.";
    public static final long DEFAULT_REMOTE_LOG_MANAGER_TASK_RETRY_BACK_OFF_MS = 500L;

    public static final String REMOTE_LOG_MANAGER_TASK_RETRY_BACK_OFF_MAX_MS_PROP = "remote.log.manager.task.retry.backoff.max.ms";
    public static final String REMOTE_LOG_MANAGER_TASK_RETRY_BACK_OFF_MAX_MS_DOC = "The maximum amount of time in milliseconds to wait when the request " +
            "is retried again. The retry duration will increase exponentially for each request failure up to this maximum wait interval.";
    public static final long DEFAULT_REMOTE_LOG_MANAGER_TASK_RETRY_BACK_OFF_MAX_MS = 30 * 1000L;

    public static final String REMOTE_LOG_MANAGER_TASK_RETRY_JITTER_PROP = "remote.log.manager.task.retry.jitter";
    public static final String REMOTE_LOG_MANAGER_TASK_RETRY_JITTER_DOC = "The value used in defining the range for computing random jitter factor. " +
            "It is applied to the effective exponential term for computing the resultant retry backoff interval. This will avoid thundering herds " +
            "of requests. The default value is 0.2 and valid value should be between 0(inclusive) and 0.5(inclusive). " +
            "For ex: remote.log.manager.task.retry.jitter = 0.25, then the range to compute random jitter will be [1-0.25, 1+0.25) viz [0.75, 1.25). " +
            "So, jitter factor can be any random value with in that range.";
    public static final double DEFAULT_REMOTE_LOG_MANAGER_TASK_RETRY_JITTER = 0.2;

    public static final String REMOTE_LOG_READER_THREADS_PROP = "remote.log.reader.threads";
    public static final String REMOTE_LOG_READER_THREADS_DOC = "Size of the thread pool that is allocated for handling remote log reads.";
    public static final int DEFAULT_REMOTE_LOG_READER_THREADS = 10;

    public static final String REMOTE_LOG_READER_MAX_PENDING_TASKS_PROP = "remote.log.reader.max.pending.tasks";
    public static final String REMOTE_LOG_READER_MAX_PENDING_TASKS_DOC = "Maximum remote log reader thread pool task queue size. If the task queue " +
            "is full, fetch requests are served with an error.";
    public static final int DEFAULT_REMOTE_LOG_READER_MAX_PENDING_TASKS = 100;

    public static final String LOG_LOCAL_RETENTION_MS_PROP = "log.local.retention.ms";
    public static final String LOG_LOCAL_RETENTION_MS_DOC = "The number of milliseconds to keep the local log segments before it gets eligible for deletion. " +
            "Default value is -2, it represents <code>log.retention.ms</code> value is to be used. The effective value should always be less than or equal " +
            "to <code>log.retention.ms</code> value.";
    public static final Long DEFAULT_LOG_LOCAL_RETENTION_MS = -2L;

    public static final String LOG_LOCAL_RETENTION_BYTES_PROP = "log.local.retention.bytes";
    public static final String LOG_LOCAL_RETENTION_BYTES_DOC = "The maximum size of local log segments that can grow for a partition before it gets eligible for deletion. " +
            "Default value is -2, it represents <code>log.retention.bytes</code> value to be used. The effective value should always be " +
            "less than or equal to <code>log.retention.bytes</code> value.";
    public static final Long DEFAULT_LOG_LOCAL_RETENTION_BYTES = -2L;

    public static final String LOG_REMOTE_COPY_LAG_MS_PROP = "log.remote.copy.lag.ms";
    public static final String LOG_REMOTE_COPY_LAG_MS_DOC = "Controls one of the two upload eligibility checks (time and size) for copying segments to remote storage. " +
            "A non-active segment is upload-eligible when either this time-based check or <code>log.remote.copy.lag.bytes</code> is satisfied. " +
            "When set to 0, uploads are immediately eligible regardless of lag checks. " +
            "When set to a positive value (ms), the segment is time-eligible once elapsed time since its latest record reaches this value. " +
            "When set to -1, this value is derived from effective local retention time (<code>log.local.retention.ms</code>). " +
            "If that effective local retention time is unlimited (-1), this time-based check is not applied. " +
            "A positive value should not exceed effective local retention time unless local retention is unlimited (-1).";
    public static final Long MAX_LOG_REMOTE_COPY_LAG_MS = -1L; // It indicates the value depends on log.local.retention.ms
    public static final Long DEFAULT_LOG_REMOTE_COPY_LAG_MS = 0L;

    public static final String LOG_REMOTE_COPY_LAG_BYTES_PROP = "log.remote.copy.lag.bytes";
    public static final String LOG_REMOTE_COPY_LAG_BYTES_DOC = "Controls one of the two upload eligibility checks (time and size) for copying segments to remote storage. " +
            "A non-active segment is upload-eligible when either this size-based check or <code>log.remote.copy.lag.ms</code> is satisfied. " +
            "When set to 0, uploads are immediately eligible regardless of lag checks. " +
            "When set to a positive value (bytes), the segment is size-eligible once bytes of newer local log data after that segment reaches this value. " +
            "When set to -1, this value is derived from effective local retention size (<code>log.local.retention.bytes</code>). " +
            "If that effective local retention size is unlimited (-1), this size-based check is not applied. " +
            "A positive value should not exceed effective local retention size unless local retention is unlimited (-1).";
    public static final Long MAX_LOG_REMOTE_COPY_LAG_BYTES = -1L; // It indicates the value depends on log.local.retention.bytes
    public static final Long DEFAULT_LOG_REMOTE_COPY_LAG_BYTES = MAX_LOG_REMOTE_COPY_LAG_BYTES;

    public static final String REMOTE_LOG_MANAGER_COPY_MAX_BYTES_PER_SECOND_PROP = "remote.log.manager.copy.max.bytes.per.second";
    public static final String REMOTE_LOG_MANAGER_COPY_MAX_BYTES_PER_SECOND_DOC = "The maximum number of bytes that can be copied from local storage to remote storage per second. " +
            "This is a global limit for all the partitions that are being copied from local storage to remote storage. " +
            "The default value is Long.MAX_VALUE, which means there is no limit on the number of bytes that can be copied per second.";
    public static final Long DEFAULT_REMOTE_LOG_MANAGER_COPY_MAX_BYTES_PER_SECOND = Long.MAX_VALUE;

    public static final String REMOTE_LOG_MANAGER_COPY_QUOTA_WINDOW_NUM_PROP = "remote.log.manager.copy.quota.window.num";
    public static final String REMOTE_LOG_MANAGER_COPY_QUOTA_WINDOW_NUM_DOC = "The number of samples to retain in memory for remote copy quota management. " +
            "The default value is 11, which means there are 10 whole windows + 1 current window.";
    public static final int DEFAULT_REMOTE_LOG_MANAGER_COPY_QUOTA_WINDOW_NUM = 11;

    public static final String REMOTE_LOG_MANAGER_COPY_QUOTA_WINDOW_SIZE_SECONDS_PROP = "remote.log.manager.copy.quota.window.size.seconds";
    public static final String REMOTE_LOG_MANAGER_COPY_QUOTA_WINDOW_SIZE_SECONDS_DOC = "The time span of each sample for remote copy quota management. " +
            "The default value is 1 second.";
    public static final int DEFAULT_REMOTE_LOG_MANAGER_COPY_QUOTA_WINDOW_SIZE_SECONDS = 1;

    public static final String REMOTE_FETCH_PRINCIPAL_METRICS_ENABLE_PROP = "remote.fetch.principal.metrics.enable";
    public static final String REMOTE_FETCH_PRINCIPAL_METRICS_ENABLE_DOC = "Whether to record remote (tiered) storage fetch metrics per principal " +
            "in the remote-fetch-principal-metrics group (remote-fetch-byte-rate, remote-fetch-byte-total, remote-fetch-request-rate and " +
            "remote-fetch-request-total). Metrics are only created for principals that actually read from remote storage. " +
            "Disabled by default.";
    public static final boolean DEFAULT_REMOTE_FETCH_PRINCIPAL_METRICS_ENABLE = false;

    public static final String REMOTE_FETCH_PRINCIPAL_METRICS_TOPIC_ENABLE_PROP = "remote.fetch.principal.metrics.topic.enable";
    public static final String REMOTE_FETCH_PRINCIPAL_METRICS_TOPIC_ENABLE_DOC = "Whether the remote fetch principal metrics are also tagged with the topic name, " +
            "to show which topic each principal reads from remote storage. No other metric correlates a principal with a topic, so " +
            "enable this only if exposing it to everyone who can read the broker's metrics is acceptable. " +
            "This multiplies the number of metrics by the number of topics read. Changing it requires a broker restart.";
    public static final boolean DEFAULT_REMOTE_FETCH_PRINCIPAL_METRICS_TOPIC_ENABLE = false;

    public static final String REMOTE_FETCH_PRINCIPAL_METRICS_CLIENT_ID_ENABLE_PROP = "remote.fetch.principal.metrics.client.id.enable";
    public static final String REMOTE_FETCH_PRINCIPAL_METRICS_CLIENT_ID_ENABLE_DOC = "Whether the remote fetch principal metrics are also tagged with the client id. " +
            "The client id is chosen by the client and is not authenticated, and enabling this can significantly increase the number of metrics.";
    public static final boolean DEFAULT_REMOTE_FETCH_PRINCIPAL_METRICS_CLIENT_ID_ENABLE = false;

    public static final String REMOTE_FETCH_PRINCIPAL_METRICS_TTL_MS_PROP = "remote.fetch.principal.metrics.ttl.ms";
    public static final String REMOTE_FETCH_PRINCIPAL_METRICS_TTL_MS_DOC = "The time after which the remote fetch principal metrics of a principal (and topic / client id, " +
            "if enabled) with no remote reads are removed. If the key reads again, its metrics restart from zero. " +
            "Idle keys are removed by a sweep that runs every 30 seconds while the feature is enabled, so a key may live up to " +
            "30 seconds longer than this value. A new value applies to all keys at the next sweep.";
    public static final long DEFAULT_REMOTE_FETCH_PRINCIPAL_METRICS_TTL_MS = 3_600_000L;
    public static final long MIN_REMOTE_FETCH_PRINCIPAL_METRICS_TTL_MS = 30_000L;

    public static final String REMOTE_FETCH_PRINCIPAL_METRICS_MAX_KEYS_PROP = "remote.fetch.principal.metrics.max.keys";
    public static final String REMOTE_FETCH_PRINCIPAL_METRICS_MAX_KEYS_DOC = "The maximum number of keys (principals, or principal/topic/client-id combinations if those tags are enabled) " +
            "for which remote fetch principal metrics are tracked on a broker. When the limit is reached, reads from new keys are not recorded " +
            "until idle keys expire, and a warning is logged. Existing keys continue to be recorded. Must be at least 1. " +
            "A lower value stops new keys from being admitted. Existing keys are never evicted.";
    public static final int DEFAULT_REMOTE_FETCH_PRINCIPAL_METRICS_MAX_KEYS = 1000;

    public static final String REMOTE_LOG_MANAGER_FETCH_MAX_BYTES_PER_SECOND_PROP = "remote.log.manager.fetch.max.bytes.per.second";
    public static final String REMOTE_LOG_MANAGER_FETCH_MAX_BYTES_PER_SECOND_DOC = "The maximum number of bytes that can be fetched from remote storage to local storage per second. " +
            "This is a global limit for all the partitions that are being fetched from remote storage to local storage. " +
            "The default value is Long.MAX_VALUE, which means there is no limit on the number of bytes that can be fetched per second.";
    public static final Long DEFAULT_REMOTE_LOG_MANAGER_FETCH_MAX_BYTES_PER_SECOND = Long.MAX_VALUE;

    public static final String REMOTE_LOG_MANAGER_FETCH_QUOTA_WINDOW_NUM_PROP = "remote.log.manager.fetch.quota.window.num";
    public static final String REMOTE_LOG_MANAGER_FETCH_QUOTA_WINDOW_NUM_DOC = "The number of samples to retain in memory for remote fetch quota management. " +
            "The default value is 11, which means there are 10 whole windows + 1 current window.";
    public static final int DEFAULT_REMOTE_LOG_MANAGER_FETCH_QUOTA_WINDOW_NUM = 11;

    public static final String REMOTE_LOG_MANAGER_FETCH_QUOTA_WINDOW_SIZE_SECONDS_PROP = "remote.log.manager.fetch.quota.window.size.seconds";
    public static final String REMOTE_LOG_MANAGER_FETCH_QUOTA_WINDOW_SIZE_SECONDS_DOC = "The time span of each sample for remote fetch quota management. " +
            "The default value is 1 second.";
    public static final int DEFAULT_REMOTE_LOG_MANAGER_FETCH_QUOTA_WINDOW_SIZE_SECONDS = 1;

    public static final String REMOTE_FETCH_MAX_WAIT_MS_PROP = "remote.fetch.max.wait.ms";
    public static final String REMOTE_FETCH_MAX_WAIT_MS_DOC = "The maximum amount of time the server will wait before answering the fetch request containing remote fetch partitions. " +
        "It's important to be aware that the request will only be responded after all remote partitions have been successfully fetched, have failed, or this timeout is exceeded.";
    public static final int DEFAULT_REMOTE_FETCH_MAX_WAIT_MS = 500;

    public static final String REMOTE_LIST_OFFSETS_REQUEST_TIMEOUT_MS_PROP = "remote.list.offsets.request.timeout.ms";
    public static final String REMOTE_LIST_OFFSETS_REQUEST_TIMEOUT_MS_DOC = "The maximum amount of time the server will wait for the remote list offsets request to complete.";
    public static final long DEFAULT_REMOTE_LIST_OFFSETS_REQUEST_TIMEOUT_MS = 30000L;

    private final AbstractConfig config;

    public static ConfigDef configDef() {
        return new ConfigDef()
                .define(REMOTE_LOG_STORAGE_SYSTEM_ENABLE_PROP,
                        BOOLEAN,
                        DEFAULT_REMOTE_LOG_STORAGE_SYSTEM_ENABLE,
                        null,
                        MEDIUM,
                        REMOTE_LOG_STORAGE_SYSTEM_ENABLE_DOC)
                .define(REMOTE_STORAGE_MANAGER_CONFIG_PREFIX_PROP,
                        STRING,
                        DEFAULT_REMOTE_STORAGE_MANAGER_CONFIG_PREFIX,
                        new ConfigDef.NonEmptyString(),
                        MEDIUM,
                        REMOTE_STORAGE_MANAGER_CONFIG_PREFIX_DOC)
                .define(REMOTE_LOG_METADATA_MANAGER_CONFIG_PREFIX_PROP,
                        STRING,
                        DEFAULT_REMOTE_LOG_METADATA_MANAGER_CONFIG_PREFIX,
                        new ConfigDef.NonEmptyString(),
                        MEDIUM,
                        REMOTE_LOG_METADATA_MANAGER_CONFIG_PREFIX_DOC)
                .define(REMOTE_STORAGE_MANAGER_CLASS_NAME_PROP, STRING,
                        null,
                        new ConfigDef.NonEmptyString(),
                        MEDIUM,
                        REMOTE_STORAGE_MANAGER_CLASS_NAME_DOC)
                .define(REMOTE_STORAGE_MANAGER_CLASS_PATH_PROP, STRING,
                        null,
                        null,
                        MEDIUM,
                        REMOTE_STORAGE_MANAGER_CLASS_PATH_DOC)
                .define(REMOTE_LOG_METADATA_MANAGER_CLASS_NAME_PROP,
                        STRING,
                        DEFAULT_REMOTE_LOG_METADATA_MANAGER_CLASS_NAME,
                        new ConfigDef.NonEmptyString(),
                        MEDIUM,
                        REMOTE_LOG_METADATA_MANAGER_CLASS_NAME_DOC)
                .define(REMOTE_LOG_METADATA_MANAGER_CLASS_PATH_PROP,
                        STRING,
                        null,
                        null,
                        MEDIUM,
                        REMOTE_LOG_METADATA_MANAGER_CLASS_PATH_DOC)
                .define(REMOTE_LOG_METADATA_MANAGER_LISTENER_NAME_PROP, STRING,
                        null,
                        new ConfigDef.NonEmptyString(),
                        MEDIUM,
                        REMOTE_LOG_METADATA_MANAGER_LISTENER_NAME_DOC)
                .define(REMOTE_LOG_METADATA_CUSTOM_METADATA_MAX_BYTES_PROP,
                        INT,
                        DEFAULT_REMOTE_LOG_METADATA_CUSTOM_METADATA_MAX_BYTES,
                        atLeast(0),
                        LOW,
                        REMOTE_LOG_METADATA_CUSTOM_METADATA_MAX_BYTES_DOC)
                .define(REMOTE_LOG_INDEX_FILE_CACHE_TOTAL_SIZE_BYTES_PROP,
                        LONG,
                        DEFAULT_REMOTE_LOG_INDEX_FILE_CACHE_TOTAL_SIZE_BYTES,
                        atLeast(1),
                        LOW,
                        REMOTE_LOG_INDEX_FILE_CACHE_TOTAL_SIZE_BYTES_DOC)
                .defineInternal(REMOTE_LOG_INDEX_FILE_CACHE_TTL_MS_PROP,
                        LONG,
                        DEFAULT_REMOTE_LOG_INDEX_FILE_CACHE_TTL_MS,
                        atLeast(-1),
                        LOW,
                        REMOTE_LOG_INDEX_FILE_CACHE_TTL_MS_DOC)
                .define(REMOTE_LOG_MANAGER_THREAD_POOL_SIZE_PROP,
                        INT,
                        DEFAULT_REMOTE_LOG_MANAGER_THREAD_POOL_SIZE,
                        atLeast(1),
                        MEDIUM,
                        REMOTE_LOG_MANAGER_THREAD_POOL_SIZE_DOC)
                .define(REMOTE_LOG_MANAGER_COPIER_THREAD_POOL_SIZE_PROP,
                        INT,
                        DEFAULT_REMOTE_LOG_MANAGER_COPIER_THREAD_POOL_SIZE,
                        atLeast(1),
                        MEDIUM,
                        REMOTE_LOG_MANAGER_COPIER_THREAD_POOL_SIZE_DOC)
                .define(REMOTE_LOG_MANAGER_EXPIRATION_THREAD_POOL_SIZE_PROP,
                        INT,
                        DEFAULT_REMOTE_LOG_MANAGER_EXPIRATION_THREAD_POOL_SIZE,
                        atLeast(1),
                        MEDIUM,
                        REMOTE_LOG_MANAGER_EXPIRATION_THREAD_POOL_SIZE_DOC)
                .define(REMOTE_LOG_MANAGER_FOLLOWER_THREAD_POOL_SIZE_PROP,
                        INT,
                        DEFAULT_REMOTE_LOG_MANAGER_FOLLOWER_THREAD_POOL_SIZE,
                        atLeast(1),
                        MEDIUM,
                        REMOTE_LOG_MANAGER_FOLLOWER_THREAD_POOL_SIZE_DOC)
                .define(REMOTE_LOG_MANAGER_TASK_INTERVAL_MS_PROP,
                        LONG,
                        DEFAULT_REMOTE_LOG_MANAGER_TASK_INTERVAL_MS,
                        atLeast(1),
                        LOW,
                        REMOTE_LOG_MANAGER_TASK_INTERVAL_MS_DOC)
                .defineInternal(REMOTE_LOG_MANAGER_TASK_RETRY_BACK_OFF_MS_PROP,
                        LONG,
                        DEFAULT_REMOTE_LOG_MANAGER_TASK_RETRY_BACK_OFF_MS,
                        atLeast(1),
                        LOW,
                        REMOTE_LOG_MANAGER_TASK_RETRY_BACK_OFF_MS_DOC)
                .defineInternal(REMOTE_LOG_MANAGER_TASK_RETRY_BACK_OFF_MAX_MS_PROP,
                        LONG,
                        DEFAULT_REMOTE_LOG_MANAGER_TASK_RETRY_BACK_OFF_MAX_MS,
                        atLeast(1), LOW,
                        REMOTE_LOG_MANAGER_TASK_RETRY_BACK_OFF_MAX_MS_DOC)
                .defineInternal(REMOTE_LOG_MANAGER_TASK_RETRY_JITTER_PROP,
                        DOUBLE,
                        DEFAULT_REMOTE_LOG_MANAGER_TASK_RETRY_JITTER,
                        between(0, 0.5),
                        LOW,
                        REMOTE_LOG_MANAGER_TASK_RETRY_JITTER_DOC)
                .define(REMOTE_LOG_READER_THREADS_PROP,
                        INT,
                        DEFAULT_REMOTE_LOG_READER_THREADS,
                        atLeast(1),
                        MEDIUM,
                        REMOTE_LOG_READER_THREADS_DOC)
                .define(REMOTE_LOG_READER_MAX_PENDING_TASKS_PROP,
                        INT,
                        DEFAULT_REMOTE_LOG_READER_MAX_PENDING_TASKS,
                        atLeast(1),
                        MEDIUM,
                        REMOTE_LOG_READER_MAX_PENDING_TASKS_DOC)
                .define(LOG_LOCAL_RETENTION_MS_PROP,
                        LONG,
                        DEFAULT_LOG_LOCAL_RETENTION_MS,
                        atLeast(DEFAULT_LOG_LOCAL_RETENTION_MS),
                        MEDIUM,
                        LOG_LOCAL_RETENTION_MS_DOC)
                .define(LOG_LOCAL_RETENTION_BYTES_PROP,
                        LONG,
                        DEFAULT_LOG_LOCAL_RETENTION_BYTES,
                        atLeast(DEFAULT_LOG_LOCAL_RETENTION_BYTES),
                        MEDIUM,
                        LOG_LOCAL_RETENTION_BYTES_DOC)
                .define(LOG_REMOTE_COPY_LAG_MS_PROP,
                        LONG,
                        DEFAULT_LOG_REMOTE_COPY_LAG_MS,
                        atLeast(MAX_LOG_REMOTE_COPY_LAG_MS),
                        MEDIUM,
                        LOG_REMOTE_COPY_LAG_MS_DOC)
                .define(LOG_REMOTE_COPY_LAG_BYTES_PROP,
                        LONG,
                        DEFAULT_LOG_REMOTE_COPY_LAG_BYTES,
                        atLeast(MAX_LOG_REMOTE_COPY_LAG_BYTES),
                        MEDIUM,
                        LOG_REMOTE_COPY_LAG_BYTES_DOC)
                .define(REMOTE_LOG_MANAGER_COPY_MAX_BYTES_PER_SECOND_PROP,
                        LONG,
                        DEFAULT_REMOTE_LOG_MANAGER_COPY_MAX_BYTES_PER_SECOND,
                        atLeast(1),
                        MEDIUM,
                        REMOTE_LOG_MANAGER_COPY_MAX_BYTES_PER_SECOND_DOC)
                .define(REMOTE_LOG_MANAGER_COPY_QUOTA_WINDOW_NUM_PROP,
                        INT,
                        DEFAULT_REMOTE_LOG_MANAGER_COPY_QUOTA_WINDOW_NUM,
                        atLeast(1),
                        MEDIUM,
                        REMOTE_LOG_MANAGER_COPY_QUOTA_WINDOW_NUM_DOC)
                .define(REMOTE_LOG_MANAGER_COPY_QUOTA_WINDOW_SIZE_SECONDS_PROP,
                        INT,
                        DEFAULT_REMOTE_LOG_MANAGER_COPY_QUOTA_WINDOW_SIZE_SECONDS,
                        atLeast(1),
                        MEDIUM,
                        REMOTE_LOG_MANAGER_COPY_QUOTA_WINDOW_SIZE_SECONDS_DOC)
                .define(REMOTE_FETCH_PRINCIPAL_METRICS_ENABLE_PROP,
                        BOOLEAN,
                        DEFAULT_REMOTE_FETCH_PRINCIPAL_METRICS_ENABLE,
                        LOW,
                        REMOTE_FETCH_PRINCIPAL_METRICS_ENABLE_DOC)
                .define(REMOTE_FETCH_PRINCIPAL_METRICS_TOPIC_ENABLE_PROP,
                        BOOLEAN,
                        DEFAULT_REMOTE_FETCH_PRINCIPAL_METRICS_TOPIC_ENABLE,
                        LOW,
                        REMOTE_FETCH_PRINCIPAL_METRICS_TOPIC_ENABLE_DOC)
                .define(REMOTE_FETCH_PRINCIPAL_METRICS_CLIENT_ID_ENABLE_PROP,
                        BOOLEAN,
                        DEFAULT_REMOTE_FETCH_PRINCIPAL_METRICS_CLIENT_ID_ENABLE,
                        LOW,
                        REMOTE_FETCH_PRINCIPAL_METRICS_CLIENT_ID_ENABLE_DOC)
                .define(REMOTE_FETCH_PRINCIPAL_METRICS_TTL_MS_PROP,
                        LONG,
                        DEFAULT_REMOTE_FETCH_PRINCIPAL_METRICS_TTL_MS,
                        atLeast(MIN_REMOTE_FETCH_PRINCIPAL_METRICS_TTL_MS),
                        LOW,
                        REMOTE_FETCH_PRINCIPAL_METRICS_TTL_MS_DOC)
                .define(REMOTE_FETCH_PRINCIPAL_METRICS_MAX_KEYS_PROP,
                        INT,
                        DEFAULT_REMOTE_FETCH_PRINCIPAL_METRICS_MAX_KEYS,
                        atLeast(1),
                        LOW,
                        REMOTE_FETCH_PRINCIPAL_METRICS_MAX_KEYS_DOC)
                .define(REMOTE_LOG_MANAGER_FETCH_MAX_BYTES_PER_SECOND_PROP,
                        LONG,
                        DEFAULT_REMOTE_LOG_MANAGER_FETCH_MAX_BYTES_PER_SECOND,
                        atLeast(1),
                        MEDIUM,
                        REMOTE_LOG_MANAGER_FETCH_MAX_BYTES_PER_SECOND_DOC)
                .define(REMOTE_LOG_MANAGER_FETCH_QUOTA_WINDOW_NUM_PROP,
                        INT,
                        DEFAULT_REMOTE_LOG_MANAGER_FETCH_QUOTA_WINDOW_NUM,
                        atLeast(1),
                        MEDIUM,
                        REMOTE_LOG_MANAGER_FETCH_QUOTA_WINDOW_NUM_DOC)
                .define(REMOTE_LOG_MANAGER_FETCH_QUOTA_WINDOW_SIZE_SECONDS_PROP,
                        INT,
                        DEFAULT_REMOTE_LOG_MANAGER_FETCH_QUOTA_WINDOW_SIZE_SECONDS,
                        atLeast(1),
                        MEDIUM,
                        REMOTE_LOG_MANAGER_FETCH_QUOTA_WINDOW_SIZE_SECONDS_DOC)
                .define(REMOTE_FETCH_MAX_WAIT_MS_PROP,
                        INT,
                        DEFAULT_REMOTE_FETCH_MAX_WAIT_MS,
                        atLeast(1),
                        MEDIUM,
                        REMOTE_FETCH_MAX_WAIT_MS_DOC)
                .define(REMOTE_LIST_OFFSETS_REQUEST_TIMEOUT_MS_PROP,
                        LONG,
                        DEFAULT_REMOTE_LIST_OFFSETS_REQUEST_TIMEOUT_MS,
                        atLeast(1),
                        MEDIUM,
                        REMOTE_LIST_OFFSETS_REQUEST_TIMEOUT_MS_DOC);
    }
    
    public RemoteLogManagerConfig(AbstractConfig config) {
        this.config = config;
    }

    public boolean isRemoteStorageSystemEnabled() {
        return config.getBoolean(REMOTE_LOG_STORAGE_SYSTEM_ENABLE_PROP);
    }

    public String remoteStorageManagerClassName() {
        return config.getString(REMOTE_STORAGE_MANAGER_CLASS_NAME_PROP);
    }

    public String remoteStorageManagerClassPath() {
        return config.getString(REMOTE_STORAGE_MANAGER_CLASS_PATH_PROP);
    }

    public String remoteLogMetadataManagerClassName() {
        return config.getString(REMOTE_LOG_METADATA_MANAGER_CLASS_NAME_PROP);
    }

    public String remoteLogMetadataManagerClassPath() {
        return config.getString(REMOTE_LOG_METADATA_MANAGER_CLASS_PATH_PROP);
    }


    /**
     * @deprecated since 4.2, please use {@link #remoteLogManagerFollowerThreadPoolSize()} instead.
     * @return the value of the remote log manager follower thread pool size.
     */
    @Deprecated(since = "4.2", forRemoval = true)
    public int remoteLogManagerThreadPoolSize() {
        return remoteLogManagerFollowerThreadPoolSize();
    }

    public int remoteLogManagerCopierThreadPoolSize() {
        return config.getInt(REMOTE_LOG_MANAGER_COPIER_THREAD_POOL_SIZE_PROP);
    }

    public int remoteLogManagerExpirationThreadPoolSize() {
        return config.getInt(REMOTE_LOG_MANAGER_EXPIRATION_THREAD_POOL_SIZE_PROP);
    }

    public int remoteLogManagerFollowerThreadPoolSize() {
        if (config.originals().containsKey(REMOTE_LOG_MANAGER_FOLLOWER_THREAD_POOL_SIZE_PROP)) {
            return config.getInt(REMOTE_LOG_MANAGER_FOLLOWER_THREAD_POOL_SIZE_PROP);
        } else {
            return config.getInt(REMOTE_LOG_MANAGER_THREAD_POOL_SIZE_PROP);
        }
    }

    public long remoteLogManagerTaskIntervalMs() {
        return config.getLong(REMOTE_LOG_MANAGER_TASK_INTERVAL_MS_PROP);
    }

    /**
     * Used by the RemoteStorageManager and RemoteLogMetadataManager plugins.
     */
    @SuppressWarnings("unused")
    public long remoteLogManagerTaskRetryBackoffMs() {
        return config.getLong(REMOTE_LOG_MANAGER_TASK_RETRY_BACK_OFF_MS_PROP);
    }

    /**
     * Used by the RemoteStorageManager and RemoteLogMetadataManager plugins.
     */
    @SuppressWarnings("unused")
    public long remoteLogManagerTaskRetryBackoffMaxMs() {
        return config.getLong(REMOTE_LOG_MANAGER_TASK_RETRY_BACK_OFF_MAX_MS_PROP);
    }

    /**
     * Used by the RemoteStorageManager and RemoteLogMetadataManager plugins.
     */
    @SuppressWarnings("unused")
    public double remoteLogManagerTaskRetryJitter() {
        return config.getDouble(REMOTE_LOG_MANAGER_TASK_RETRY_JITTER_PROP);
    }

    public int remoteLogReaderThreads() {
        return config.getInt(REMOTE_LOG_READER_THREADS_PROP);
    }

    public int remoteLogReaderMaxPendingTasks() {
        return config.getInt(REMOTE_LOG_READER_MAX_PENDING_TASKS_PROP);
    }

    public String remoteLogMetadataManagerListenerName() {
        return config.getString(REMOTE_LOG_METADATA_MANAGER_LISTENER_NAME_PROP);
    }

    public int remoteLogMetadataCustomMetadataMaxBytes() {
        return config.getInt(REMOTE_LOG_METADATA_CUSTOM_METADATA_MAX_BYTES_PROP);
    }

    /**
     * Used by the RemoteStorageManager plugin.
     */
    @SuppressWarnings("unused")
    public String remoteStorageManagerPrefix() {
        return config.getString(REMOTE_STORAGE_MANAGER_CONFIG_PREFIX_PROP);
    }

    /**
     * Used by the RemoteLogMetadataManager plugin.
     */
    @SuppressWarnings("unused")
    public String remoteLogMetadataManagerPrefix() {
        return config.getString(REMOTE_LOG_METADATA_MANAGER_CONFIG_PREFIX_PROP);
    }

    public Map<String, Object> remoteStorageManagerProps() {
        return getConfigProps(REMOTE_STORAGE_MANAGER_CONFIG_PREFIX_PROP);
    }

    public Map<String, Object> remoteLogMetadataManagerProps() {
        return getConfigProps(REMOTE_LOG_METADATA_MANAGER_CONFIG_PREFIX_PROP);
    }

    public Map<String, Object> getConfigProps(String configPrefixProp) {
        String prefixProp = config.getString(configPrefixProp);
        return prefixProp == null ? Map.of() : Collections.unmodifiableMap(config.originalsWithPrefix(prefixProp));
    }

    public int remoteLogManagerCopyNumQuotaSamples() {
        return config.getInt(REMOTE_LOG_MANAGER_COPY_QUOTA_WINDOW_NUM_PROP);
    }

    public int remoteLogManagerCopyQuotaWindowSizeSeconds() {
        return config.getInt(REMOTE_LOG_MANAGER_COPY_QUOTA_WINDOW_SIZE_SECONDS_PROP);
    }

    public int remoteLogManagerFetchNumQuotaSamples() {
        return config.getInt(REMOTE_LOG_MANAGER_FETCH_QUOTA_WINDOW_NUM_PROP);
    }

    public int remoteLogManagerFetchQuotaWindowSizeSeconds() {
        return config.getInt(REMOTE_LOG_MANAGER_FETCH_QUOTA_WINDOW_SIZE_SECONDS_PROP);
    }

    public long remoteLogIndexFileCacheTotalSizeBytes() {
        return config.getLong(REMOTE_LOG_INDEX_FILE_CACHE_TOTAL_SIZE_BYTES_PROP);
    }

    public long remoteLogIndexFileCacheTtlMs() {
        return config.getLong(REMOTE_LOG_INDEX_FILE_CACHE_TTL_MS_PROP);
    }

    public long remoteLogManagerCopyMaxBytesPerSecond() {
        return config.getLong(REMOTE_LOG_MANAGER_COPY_MAX_BYTES_PER_SECOND_PROP);
    }

    public boolean remoteFetchPrincipalMetricsEnabled() {
        return config.getBoolean(REMOTE_FETCH_PRINCIPAL_METRICS_ENABLE_PROP);
    }

    public boolean remoteFetchPrincipalMetricsTopicEnabled() {
        return config.getBoolean(REMOTE_FETCH_PRINCIPAL_METRICS_TOPIC_ENABLE_PROP);
    }

    public boolean remoteFetchPrincipalMetricsClientIdEnabled() {
        return config.getBoolean(REMOTE_FETCH_PRINCIPAL_METRICS_CLIENT_ID_ENABLE_PROP);
    }

    public long remoteFetchPrincipalMetricsTtlMs() {
        return config.getLong(REMOTE_FETCH_PRINCIPAL_METRICS_TTL_MS_PROP);
    }

    public int remoteFetchPrincipalMetricsMaxKeys() {
        return config.getInt(REMOTE_FETCH_PRINCIPAL_METRICS_MAX_KEYS_PROP);
    }

    public long remoteLogManagerFetchMaxBytesPerSecond() {
        return config.getLong(REMOTE_LOG_MANAGER_FETCH_MAX_BYTES_PER_SECOND_PROP);
    }

    public int remoteFetchMaxWaitMs() {
        return config.getInt(REMOTE_FETCH_MAX_WAIT_MS_PROP);
    }

    public long logLocalRetentionBytes() {
        return config.getLong(RemoteLogManagerConfig.LOG_LOCAL_RETENTION_BYTES_PROP);
    }

    public long logLocalRetentionMs() {
        return config.getLong(RemoteLogManagerConfig.LOG_LOCAL_RETENTION_MS_PROP);
    }

    public long logRemoteCopyLagMs() {
        return config.getLong(LOG_REMOTE_COPY_LAG_MS_PROP);
    }

    public long logRemoteCopyLagBytes() {
        return config.getLong(LOG_REMOTE_COPY_LAG_BYTES_PROP);
    }

    public long remoteListOffsetsRequestTimeoutMs() {
        return config.getLong(REMOTE_LIST_OFFSETS_REQUEST_TIMEOUT_MS_PROP);
    }

    public static void main(String[] args) {
        System.out.println(configDef().toHtml(4, config -> "remote_log_manager_" + config));
    }
}
