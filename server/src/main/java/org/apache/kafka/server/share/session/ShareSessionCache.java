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

package org.apache.kafka.server.share.session;

import org.apache.kafka.common.requests.ShareRequestMetadata;
import org.apache.kafka.common.utils.internals.ImplicitLinkedHashCollection;
import org.apache.kafka.server.metrics.KafkaMetricsGroup;
import org.apache.kafka.server.network.ConnectionDisconnectListener;
import org.apache.kafka.server.share.CachedSharePartition;
import org.apache.kafka.server.share.ShareGroupListener;

import com.yammer.metrics.core.Meter;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Caches share sessions.
 * <p>
 * See tryEvict for an explanation of the cache eviction strategy.
 * <p>
 * The ShareSessionCache is thread-safe because all of its methods are synchronized.
 * Note that individual share sessions have their own locks which are separate from the
 * ShareSessionCache lock.  In order to avoid deadlock, the ShareSessionCache lock
 * must never be acquired while an individual ShareSession lock is already held.
 */
public class ShareSessionCache implements AutoCloseable {
    private static final Logger log = LoggerFactory.getLogger(ShareSessionCache.class);

    // Visible for testing.
    static final String SHARE_SESSIONS_COUNT = "ShareSessionsCount";
    // Visible for testing.
    static final String SHARE_PARTITIONS_COUNT = "SharePartitionsCount";
    // Visible for testing.
    static final String SHARE_SESSION_EVICTIONS_PER_SEC = "ShareSessionEvictionsPerSec";

    /**
     * Metric for the rate of eviction of share sessions.
     */
    private final Meter evictionsMeter;
    /**
     * The listener for connection disconnect events for the client.
     */
    private final ConnectionDisconnectListener connectionDisconnectListener;
    /**
     * Map of session key to ShareSession.
     */
    private final Map<ShareSessionKey, ShareSession> sessions = new HashMap<>();
    /**
     * Map of groupId to number of members in the group.
     */
    private final Map<String, Integer> numMembersPerGroup = new HashMap<>();
    /**
     * The map to store the client connection id to session key. This is used to remove the session
     * from the cache when the respective client disconnects.
     */
    private final Map<String, SessionKeyAndState> connectionIdToSessionMap;
    /**
     * The listener for share group events. This is used to notify the listener when the group members
     * change.
     */
    private ShareGroupListener shareGroupListener;

    private final int maxEntries;
    private long numPartitions = 0;
    private final KafkaMetricsGroup metricsGroup;
    private boolean closed;

    @SuppressWarnings("this-escape")
    public ShareSessionCache(int maxEntries) {
        this.maxEntries = maxEntries;
        // Register metrics for ShareSessionCache.
        this.metricsGroup = new KafkaMetricsGroup("kafka.server", "ShareSessionCache");
        this.metricsGroup.newGauge(SHARE_SESSIONS_COUNT, this::size);
        this.metricsGroup.newGauge(SHARE_PARTITIONS_COUNT, this::totalPartitions);
        this.connectionIdToSessionMap = new HashMap<>();
        this.connectionDisconnectListener = new ClientConnectionDisconnectListener();
        this.evictionsMeter = this.metricsGroup.newMeter(SHARE_SESSION_EVICTIONS_PER_SEC, "evictions", TimeUnit.SECONDS);
    }

    /**
     * Close the cache and deregister its metrics.
     */
    @Override
    public void close() {
        synchronized (this) {
            if (closed) {
                return;
            }
            closed = true;

            sessions.clear();
            numMembersPerGroup.clear();
            numPartitions = 0;
            connectionIdToSessionMap.clear();
        }

        removeMetricQuietly(SHARE_SESSIONS_COUNT);
        removeMetricQuietly(SHARE_PARTITIONS_COUNT);
        removeMetricQuietly(SHARE_SESSION_EVICTIONS_PER_SEC);
    }

    private void removeMetricQuietly(String name) {
        try {
            metricsGroup.removeMetric(name);
        } catch (RuntimeException e) {
            log.warn("Failed to deregister ShareSessionCache metric {}", name, e);
        }
    }

    /**
     * Get a session by session key.
     *
     * @param key The share session key.
     * @return The session, or null if no such session was found.
     */
    public synchronized ShareSession get(ShareSessionKey key) {
        return sessions.get(key);
    }

    /**
     * Get the number of entries currently in the share session cache.
     */
    public synchronized int size() {
        return sessions.size();
    }

    /**
     * Remove all the share sessions from cache.
     */
    public synchronized void removeAllSessions() {
        sessions.clear();
        numMembersPerGroup.clear();
        numPartitions = 0;
        // Avoid cleaning up connectionIdToSessionMap as that map is cleaned when the client disconnects.
        connectionIdToSessionMap.values().forEach(SessionKeyAndState::markStale);
    }

    public synchronized long totalPartitions() {
        return numPartitions;
    }

    public synchronized ShareSession remove(ShareSessionKey key) {
        ShareSession session = get(key);
        if (session != null)
            return remove(session);
        return null;
    }

    /**
     * Maybe remove the session and notify member leave listener. This is called when the connection
     * is disconnected for the client. The session may have already been removed by the client as part
     * of final epoch, hence check if the session is still present in the cache.
     * <p>
     * The member may have already reconnected on a new connection and replaced the session at
     * {@code key} by the time this runs (or while it runs); {@code connectionId} identifies the
     * connection whose disconnect triggered this call, and every check below is against the session
     * currently cached at {@code key} still belonging to that same connection, so a session belonging
     * to a reconnected member is never affected by this call.
     *
     * @param key          The share session key.
     * @param connectionId The connection id whose disconnect triggered this call.
     */
    private void maybeRemoveAndNotifyListenersOnMemberLeave(ShareSessionKey key, String connectionId) {
        boolean sessionOwnedByConnection;
        synchronized (this) {
            ShareSession session = sessions.get(key);
            sessionOwnedByConnection = session != null && session.connectionId().equals(connectionId);
            if (sessionOwnedByConnection) {
                // The session is still owned by the disconnected connection hence it's removed as
                // part of connection disconnect. Hence, update the evictions metric.
                evictionsMeter.mark();
            }
        }

        if (sessionOwnedByConnection) {
            // Notify the share group listener that member has left the group. Notify listener prior
            // removing the session from the cache to ensure that the listener has access to the session
            // while it is still in the cache.
            if (shareGroupListener != null) {
                shareGroupListener.onMemberLeave(key.groupId(), key.memberId(), connectionId);
            }
            // Try removing session if not already removed by the listener above, but only if it still
            // belongs to the disconnected connection.
            removeIfConnectionMatches(key, connectionId);
        }
    }

    /**
     * Remove the session at {@code key}, but only if it currently belongs to {@code connectionId}.
     * <p>
     * This guards against the member having reconnected and established a new session at the same
     * key (over a new connection) in the window before this is called: without this check, a
     * late-arriving removal tied to the old, disconnected connection could otherwise evict the new,
     * live session.
     *
     * @param key          The share session key.
     * @param connectionId The connection id that the currently cached session at {@code key} must
     *                     match for it to be removed.
     * @return The removed session, or null if nothing was removed (either no session was present, or
     *         the cached session belongs to a different connection).
     */
    public synchronized ShareSession removeIfConnectionMatches(ShareSessionKey key, String connectionId) {
        ShareSession session = sessions.get(key);
        if (session != null && session.connectionId().equals(connectionId)) {
            return remove(session);
        }
        return null;
    }

    /**
     * Remove an entry from the session cache.
     *
     * @param session The session.
     * @return The removed session, or None if there was no such session.
     */
    private synchronized ShareSession remove(ShareSession session) {
        ShareSession removeResult = sessions.remove(session.key());
        if (removeResult != null) {
            numPartitions = numPartitions - session.cachedSize();
            numMembersPerGroup.compute(session.key().groupId(), (k, v) -> v != null ? v - 1 : 0);
            // Mark the session as stale in the connectionIdToSessionMap to avoid removing
            // the active session for the client. When client re-sends the initial epoch where the
            // broker removes the prior session and establishes new session, then sometimes the connection
            // id is changed. This leads to removal of the new session from the cache, when old connection
            // disconnect event is processed. Marking the old connection as stale avoids this issue.
            // If the connection id remains same for both old and new session, then the subsequent call
            // for session creation will overwrite the prior stale mapping in the connectionIdToSessionMap.
            SessionKeyAndState sessionKeyAndState = connectionIdToSessionMap.get(session.connectionId());
            if (sessionKeyAndState != null) {
                sessionKeyAndState.markStale();
            }
        }
        return removeResult;
    }

    /**
     * Update the size of the cache by updating the total number of share partitions.
     *
     * @param session  The session.
     */
    public synchronized void updateNumPartitions(ShareSession session) {
        if (closed) {
            return;
        }
        numPartitions += session.updateCachedSize();
    }

    /**
     * Maybe create a new session and add it to the cache.
     * @param groupId - The group id in the share fetch request.
     * @param memberId - The member id in the share fetch request.
     * @param partitionMap - The topic partitions to be added to the session.
     * @param clientConnectionId - The client connection id.
     * @return - The session key if the session was created, or null if the session was not created.
     */
    public synchronized ShareSessionKey maybeCreateSession(
        String groupId,
        String memberId,
        ImplicitLinkedHashCollection<CachedSharePartition> partitionMap,
        String clientConnectionId
    ) {
        if (closed) {
            return null;
        }
        if (sessions.size() < maxEntries) {
            ShareSession session = new ShareSession(new ShareSessionKey(groupId, memberId), partitionMap,
                ShareRequestMetadata.nextEpoch(ShareRequestMetadata.INITIAL_EPOCH), clientConnectionId);
            sessions.put(session.key(), session);
            updateNumPartitions(session);
            numMembersPerGroup.compute(session.key().groupId(), (k, v) -> v != null ? v + 1 : 1);
            connectionIdToSessionMap.put(clientConnectionId, new SessionKeyAndState(session.key()));
            return session.key();
        }
        return null;
    }

    public ConnectionDisconnectListener connectionDisconnectListener() {
        return connectionDisconnectListener;
    }

    public synchronized void registerShareGroupListener(ShareGroupListener shareGroupListener) {
        if (closed) {
            return;
        }
        this.shareGroupListener = shareGroupListener;
    }

    /**
     * Get the key of the active share session for the client connection.
     *
     * @param connectionId The client connection id.
     * @return The share session key, or null if the connection has no active share session.
     */
    public synchronized ShareSessionKey connectionShareSessionKey(String connectionId) {
        SessionKeyAndState sessionKeyAndState = connectionIdToSessionMap.get(connectionId);
        return sessionKeyAndState == null || sessionKeyAndState.stale() ? null : sessionKeyAndState.shareSessionKey();
    }

    /**
     * Remove the connection id to session mapping when the connection is closed.
     *
     * @param connectionId The client connection id.
     * @return The session key, or null if no such mapping was found.
     */
    private synchronized SessionKeyAndState maybeRemoveConnectionFromSession(String connectionId) {
        return connectionIdToSessionMap.remove(connectionId);
    }

    /**
     * Check if the share group is empty and notify the share group listener.
     *
     * @param groupId The share group id.
     */
    private void checkAndNotifyListenersOnGroupEmpty(String groupId) {
        boolean notify = false;
        synchronized (this) {
            int numMembers = numMembersPerGroup.getOrDefault(groupId, 0);
            if (numMembers == 0) {
                // Remove the group from the map as it is empty.
                numMembersPerGroup.remove(groupId);
                if (shareGroupListener != null) {
                    notify = true;
                }
            }
        }
        // Notify outside the synchronized block to avoid potential deadlocks.
        if (notify) {
            shareGroupListener.onGroupEmpty(groupId);
        }
    }

    // Visible for testing.
    Meter evictionsMeter() {
        return evictionsMeter;
    }

    // Visible for testing.
    public Integer numMembers(String groupId) {
        return numMembersPerGroup.get(groupId);
    }

    // Visible for testing.
    synchronized SessionKeyAndState connectionSessionKeyAndState(String connectionId) {
        return connectionIdToSessionMap.get(connectionId);
    }

    private final class ClientConnectionDisconnectListener implements ConnectionDisconnectListener {

        // When the client disconnects, the corresponding session should be removed from the cache.
        @Override
        public void onDisconnect(String connectionId) {
            SessionKeyAndState sessionKeyAndState = maybeRemoveConnectionFromSession(connectionId);
            if (sessionKeyAndState != null) {
                // If the session is not stale, try removing the session and notify listeners.
                if (!sessionKeyAndState.stale()) {
                    // Try removing session and notify listeners. The session might already be removed
                    // as part of final epoch from client, so we need to check if the session is still
                    // present in the cache.
                    maybeRemoveAndNotifyListenersOnMemberLeave(sessionKeyAndState.shareSessionKey(), connectionId);
                }
                // Notify the share group listener if the group is empty. This should be checked regardless
                // session is evicted by connection disconnect or client's final epoch.
                checkAndNotifyListenersOnGroupEmpty(sessionKeyAndState.shareSessionKey().groupId());
            }
        }
    }

    /**
     * The class records the session key and tracks if the session is stale. The session is marked stale
     * when the session is removed from the cache prior to the client disconnect event.
     */
    // Visible for testing.
    static class SessionKeyAndState {
        private final ShareSessionKey shareSessionKey;
        private boolean stale;

        SessionKeyAndState(ShareSessionKey shareSessionKey) {
            this.shareSessionKey = shareSessionKey;
            this.stale = false;
        }

        ShareSessionKey shareSessionKey() {
            return shareSessionKey;
        }

        boolean stale() {
            return stale;
        }

        void markStale() {
            this.stale = true;
        }
    }
}
