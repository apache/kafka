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

import org.apache.kafka.common.MetricName;
import org.apache.kafka.common.metrics.Metrics;
import org.apache.kafka.common.metrics.Sensor;
import org.apache.kafka.common.metrics.stats.CumulativeSum;
import org.apache.kafka.common.metrics.stats.Rate;
import org.apache.kafka.common.utils.Time;
import org.apache.kafka.common.utils.internals.KafkaThread;
import org.apache.kafka.common.utils.internals.Sanitizer;
import org.apache.kafka.server.storage.log.RemoteFetchRequester;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Opt-in metrics showing which principal reads from remote (tiered) storage, and optionally which topic
 * and client id. See KIP-1404.
 * <p>
 * Metrics are registered in the {@value #GROUP} group with the tags {@code user}, optionally {@code topic}
 * and optionally {@code client-id}. A key is created on its first remote read and removed, together with
 * its metrics, after it has been idle for the configured TTL.
 */
public class RemoteFetchPrincipalMetrics implements AutoCloseable {
    private static final Logger LOGGER = LoggerFactory.getLogger(RemoteFetchPrincipalMetrics.class);

    public static final String GROUP = "remote-fetch-principal-metrics";
    public static final String USER_TAG = "user";
    public static final String TOPIC_TAG = "topic";
    public static final String CLIENT_ID_TAG = "client-id";

    public static final String BYTE_RATE = "remote-fetch-byte-rate";
    public static final String BYTE_TOTAL = "remote-fetch-byte-total";
    public static final String REQUEST_RATE = "remote-fetch-request-rate";
    public static final String REQUEST_TOTAL = "remote-fetch-request-total";

    private static final long SWEEP_INTERVAL_MS = RemoteLogManagerConfig.MIN_REMOTE_FETCH_PRINCIPAL_METRICS_TTL_MS;

    private final Metrics metrics;
    private final boolean topicEnabled;
    private final boolean clientIdEnabled;
    // both can be updated dynamically
    private volatile long ttlMs;
    private volatile int maxKeys;
    // written under the lock on keys, so that disabling cannot race with the insertion of a key
    private volatile boolean enabled;
    private final Time time;
    private final long sweepIntervalMs;
    private final boolean reaperAllowed;
    // started only while the feature is enabled; guarded by keys
    private ScheduledExecutorService reaper;
    // guarded by itself
    private final Map<Map<String, String>, KeySensors> keys = new HashMap<>();
    private long lastWarnMs = Long.MIN_VALUE;

    /**
     * Creates the metrics. While enabled, a background task removes idle keys, so that removal does not
     * depend on new remote reads arriving. While disabled there is no background thread.
     */
    public RemoteFetchPrincipalMetrics(Metrics metrics, boolean enabled, boolean topicEnabled, boolean clientIdEnabled,
                                       long ttlMs, int maxKeys, Time time) {
        this(metrics, enabled, topicEnabled, clientIdEnabled, ttlMs, maxKeys, time, SWEEP_INTERVAL_MS, true);
    }

    // visible for testing: enabled, without a background task
    RemoteFetchPrincipalMetrics(Metrics metrics, boolean topicEnabled, boolean clientIdEnabled,
                                long ttlMs, int maxKeys, Time time, boolean startReaper) {
        this(metrics, true, topicEnabled, clientIdEnabled, ttlMs, maxKeys, time, SWEEP_INTERVAL_MS, startReaper);
    }

    // visible for testing
    RemoteFetchPrincipalMetrics(Metrics metrics, boolean enabled, boolean topicEnabled, boolean clientIdEnabled,
                                long ttlMs, int maxKeys, Time time, long sweepIntervalMs, boolean startReaper) {
        this.metrics = metrics;
        this.topicEnabled = topicEnabled;
        this.clientIdEnabled = clientIdEnabled;
        this.ttlMs = ttlMs;
        this.maxKeys = maxKeys;
        this.time = time;
        this.sweepIntervalMs = sweepIntervalMs;
        this.reaperAllowed = startReaper;
        setEnabled(enabled);
    }

    @Override
    public void close() {
        setEnabled(false);
    }

    /** A new value applies to all keys at the next sweep. */
    public void updateTtlMs(long ttlMs) {
        this.ttlMs = ttlMs;
    }

    /** A lower value stops new keys from being admitted. Existing keys are never evicted. */
    public void updateMaxKeys(int maxKeys) {
        this.maxKeys = maxKeys;
    }

    /**
     * Records one remote read for the requester and returns the recorder for the bytes of that same read, so
     * that the request and its bytes always land on the same key. Returns {@link Recorder#NOOP} when the
     * read is not attributed: the feature is disabled, the requester has no usable key, or the key limit is
     * reached.
     */
    public Recorder recordRequest(String topic, Optional<RemoteFetchRequester> requester, long nowMs) {
        if (!enabled) {
            return Recorder.NOOP;
        }
        KeySensors sensors = sensors(topic, requester, nowMs);
        if (sensors == null) {
            return Recorder.NOOP;
        }
        sensors.requests.record(1.0, nowMs);
        return sensors;
    }

    // visible for testing
    void recordBytes(String topic, Optional<RemoteFetchRequester> requester, long bytes, long nowMs) {
        KeySensors sensors = enabled ? sensors(topic, requester, nowMs) : null;
        if (sensors != null) {
            sensors.bytes.record(bytes, nowMs);
        }
    }

    /**
     * Enables or disables recording. Disabling removes all metrics. The flag is changed under the same lock
     * that guards key insertion, so no key can be added after the metrics were removed. The background sweep
     * runs only while enabled. It does not wait for
     * reads in flight. Such a read may still record its bytes into a key it already holds, but into a sensor
     * that is no longer registered.
     */
    public void setEnabled(boolean enabled) {
        synchronized (keys) {
            this.enabled = enabled;
            if (enabled) {
                startReaper();
            } else {
                stopReaper();
                clear();
            }
        }
    }

    // caller holds the lock on keys
    private void startReaper() {
        if (reaperAllowed && reaper == null) {
            reaper = Executors.newSingleThreadScheduledExecutor(r -> KafkaThread.daemon("remote-fetch-principal-metrics-reaper", r));
            reaper.scheduleWithFixedDelay(() -> expireIdleKeys(time.milliseconds()), sweepIntervalMs, sweepIntervalMs, TimeUnit.MILLISECONDS);
        }
    }

    // caller holds the lock on keys
    private void stopReaper() {
        if (reaper != null) {
            reaper.shutdownNow();
            reaper = null;
        }
    }

    // visible for testing
    boolean reaperRunning() {
        synchronized (keys) {
            return reaper != null;
        }
    }

    /** Removes all metrics. */
    public void clear() {
        synchronized (keys) {
            keys.values().forEach(KeySensors::remove);
            keys.clear();
        }
    }

    /** Records the bytes of one remote read into the key chosen by {@link #recordRequest}. */
    public interface Recorder {
        Recorder NOOP = bytes -> { };

        void recordBytes(long bytes);
    }

    // visible for testing
    int trackedKeys() {
        synchronized (keys) {
            return keys.size();
        }
    }

    /**
     * Builds the tag set identifying the requester, or returns null if the user, or the topic when enabled, has
     * no usable value, in which case the fetch is not attributed (instead of collapsing unrelated fetches onto
     * one key). Only the user is sanitized, like the quota metrics. The topic and client id are used as they are,
     * since JmxReporter quotes tag values in the MBean name when needed. A blank client id is kept as an empty
     * tag, which JmxReporter leaves out of the MBean name, so that the read is still attributed to its user.
     */
    private Map<String, String> key(String topic, Optional<RemoteFetchRequester> requester) {
        if (requester.isEmpty()) {
            return null;
        }
        RemoteFetchRequester who = requester.get();
        Map<String, String> key = new LinkedHashMap<>();
        String user = who.principal() == null ? null : who.principal().getName();
        if (isBlank(user)) {
            return null;
        }
        key.put(USER_TAG, Sanitizer.sanitize(user));
        if (topicEnabled) {
            if (isBlank(topic)) {
                return null;
            }
            key.put(TOPIC_TAG, topic);
        }
        if (clientIdEnabled) {
            key.put(CLIENT_ID_TAG, isBlank(who.clientId()) ? "" : who.clientId());
        }
        return key;
    }

    private static boolean isBlank(String value) {
        return value == null || value.isBlank();
    }

    private KeySensors sensors(String topic, Optional<RemoteFetchRequester> requester, long nowMs) {
        Map<String, String> key = key(topic, requester);
        if (key == null) {
            return null;
        }
        synchronized (keys) {
            if (!enabled) {
                return null;
            }
            KeySensors sensors = keys.get(key);
            if (sensors == null) {
                // an idle key may not have been swept yet, so make room by removing the expired ones first
                if (keys.size() >= maxKeys) {
                    expireIdleKeys(nowMs);
                }
                if (keys.size() >= maxKeys) {
                    warnAtCapacity(nowMs);
                    return null;
                }
                sensors = new KeySensors(key);
                keys.put(key, sensors);
            }
            sensors.lastUsedMs = nowMs;
            return sensors;
        }
    }

    // caller holds the lock on keys
    private void warnAtCapacity(long nowMs) {
        if (lastWarnMs == Long.MIN_VALUE || nowMs - lastWarnMs >= ttlMs) {
            lastWarnMs = nowMs;
            LOGGER.warn("Remote fetch principal metrics are tracked for {} keys, the maximum set by {}. Reads from new keys are not recorded " +
                "until idle keys expire.", maxKeys, RemoteLogManagerConfig.REMOTE_FETCH_PRINCIPAL_METRICS_MAX_KEYS_PROP);
        }
    }

    // visible for testing
    void expireIdleKeys(long nowMs) {
        synchronized (keys) {
            Iterator<KeySensors> it = keys.values().iterator();
            while (it.hasNext()) {
                KeySensors sensors = it.next();
                if (nowMs - sensors.lastUsedMs >= ttlMs) {
                    sensors.remove();
                    it.remove();
                }
            }
        }
    }

    private class KeySensors implements Recorder {
        private final Sensor bytes;
        private final Sensor requests;
        // written by readers outside the lock, read by the sweep
        private volatile long lastUsedMs;

        KeySensors(Map<String, String> tagValues) {
            String suffix = tagValues.toString();
            bytes = sensor(BYTE_RATE + ":" + suffix, BYTE_RATE, BYTE_TOTAL, "Bytes read from remote storage", tagValues);
            requests = sensor(REQUEST_RATE + ":" + suffix, REQUEST_RATE, REQUEST_TOTAL, "Remote storage read requests", tagValues);
        }

        private Sensor sensor(String sensorName, String rateName, String totalName, String description, Map<String, String> tagValues) {
            Sensor sensor = metrics.sensor(sensorName);
            MetricName rate = metrics.metricName(rateName, GROUP, description + " per second for this principal.", tagValues);
            MetricName total = metrics.metricName(totalName, GROUP, description + " in total for this principal.", tagValues);
            sensor.add(rate, new Rate());
            sensor.add(total, new CumulativeSum());
            return sensor;
        }

        @Override
        public void recordBytes(long byteCount) {
            long nowMs = time.milliseconds();
            lastUsedMs = nowMs;
            bytes.record(byteCount, nowMs);
        }

        void remove() {
            metrics.removeSensor(bytes.name());
            metrics.removeSensor(requests.name());
        }
    }
}
