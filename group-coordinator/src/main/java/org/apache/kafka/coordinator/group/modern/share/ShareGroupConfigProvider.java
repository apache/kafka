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
package org.apache.kafka.coordinator.group.modern.share;

import org.apache.kafka.coordinator.group.GroupConfig;
import org.apache.kafka.coordinator.group.GroupConfigManager;
import org.apache.kafka.coordinator.group.ShareGroupAutoOffsetResetStrategy;
import org.apache.kafka.coordinator.group.ShareGroupReleaseBackoffMode;

import java.util.Optional;

/**
 * A provider that retrieves share group dynamic configuration values,
 * falling back to default values when group-specific configurations are not present.
 */
public class ShareGroupConfigProvider {
    private static final ShareGroupReleaseBackoffMode DEFAULT_RELEASE_BACKOFF_MODE =
        ShareGroupReleaseBackoffMode.fromString(GroupConfig.SHARE_RELEASE_BACKOFF_MODE_DEFAULT);

    private final GroupConfigManager manager;

    public ShareGroupConfigProvider(GroupConfigManager manager) {
        this.manager = manager;
    }

    /**
     * The method is used to get the record lock duration for the group. If the group config is present,
     * then the record lock duration is returned. Otherwise, the default value is returned.
     *
     * @param groupId The group id for which the record lock duration is to be fetched.
     * @param defaultValue The default value to be returned if the group config is not present.
     * @return The record lock duration for the group.
     */
    public int recordLockDurationMsOrDefault(String groupId, int defaultValue) {
        return manager.groupConfig(groupId)
            .flatMap(GroupConfig::shareRecordLockDurationMs)
            .orElse(defaultValue);
    }

    /**
     * The method is used to get the delivery count limit for the group. If the group config is present,
     * then the delivery count limit is returned. Otherwise, the default value is returned.
     *
     * @param groupId The group id for which the delivery count limit is to be fetched.
     * @param defaultValue The default value to be returned if the group config is not present.
     * @return The delivery count limit for the group.
     */
    public int deliveryCountLimitOrDefault(String groupId, int defaultValue) {
        return manager.groupConfig(groupId)
            .flatMap(GroupConfig::shareDeliveryCountLimit)
            .orElse(defaultValue);
    }

    /**
     * The method is used to get the partition max record locks for the group. If the group config is present,
     * then the partition max record locks is returned. Otherwise, the default value is returned.
     *
     * @param groupId The group id for which the partition max record locks is to be fetched.
     * @param defaultValue The default value to be returned if the group config is not present.
     * @return The partition max record locks for the group.
     */
    public int partitionMaxRecordLocksOrDefault(String groupId, int defaultValue) {
        return manager.groupConfig(groupId)
            .flatMap(GroupConfig::sharePartitionMaxRecordLocks)
            .orElse(defaultValue);
    }

    /**
     * The method is used to get the release backoff mode for the group, which is whether a record waits
     * before its next delivery attempt, and for how long. If the group config is present, then the value
     * from the group config is used. Otherwise, the default value is used.
     *
     * @param groupId The group id for which the release backoff mode is to be fetched.
     * @return The release backoff mode for the group.
     */
    public ShareGroupReleaseBackoffMode releaseBackoffMode(String groupId) {
        return manager.groupConfig(groupId)
            .flatMap(GroupConfig::shareReleaseBackoffMode)
            .orElse(DEFAULT_RELEASE_BACKOFF_MODE);
    }

    /**
     * The method is used to get the release backoff for the group, which is every wait in the fixed mode,
     * and the first wait in the exponential mode. If the group config is present, then the value from the
     * group config is used. Otherwise, the default value is used. The value is capped to the current value
     * of the broker's upper bound for it.
     *
     * @param groupId The group id for which the release backoff is to be fetched.
     * @return The release backoff in milliseconds for the group.
     */
    public int releaseBackoffMs(String groupId) {
        int releaseBackoffMs = manager.groupConfig(groupId)
            .flatMap(GroupConfig::shareReleaseBackoffMs)
            .orElse(GroupConfig.SHARE_RELEASE_BACKOFF_MS_DEFAULT);
        return Math.min(releaseBackoffMs, manager.shareGroupMaxReleaseBackoffMs());
    }

    /**
     * The method is used to get the maximum release backoff for the group, which is the longest wait in the
     * exponential mode. If the group config is present, then the value from the group config is used, capped
     * to the current value of the broker's upper bound for it. Otherwise, the broker's upper bound is used.
     *
     * @param groupId The group id for which the maximum release backoff is to be fetched.
     * @return The maximum release backoff in milliseconds for the group.
     */
    public int releaseBackoffMaxMs(String groupId) {
        int maxReleaseBackoffMs = manager.shareGroupMaxReleaseBackoffMs();
        return manager.groupConfig(groupId)
            .flatMap(GroupConfig::shareReleaseBackoffMaxMs)
            .map(releaseBackoffMaxMs -> Math.min(releaseBackoffMaxMs, maxReleaseBackoffMs))
            .orElse(maxReleaseBackoffMs);
    }

    /**
     * The method is used to check if a record of the group waits before its next delivery attempt, after it is
     * released, its acquisition lock times out or the consumer holding it disconnects. It does not wait if the
     * release backoff mode is off, if the release backoff is 0, or in the exponential mode if the maximum release
     * backoff is 0, for example because the broker's upper bound for them is 0.
     *
     * @param groupId The group id for which the release backoff is to be checked.
     * @return true if a record of the group waits before its next delivery attempt, false otherwise.
     */
    public boolean isReleaseBackoffEnabled(String groupId) {
        ShareGroupReleaseBackoffMode mode = releaseBackoffMode(groupId);
        if (mode == ShareGroupReleaseBackoffMode.OFF || releaseBackoffMs(groupId) <= 0) {
            return false;
        }
        return mode == ShareGroupReleaseBackoffMode.FIXED || releaseBackoffMaxMs(groupId) > 0;
    }

    /**
     * The method is used to check if renew acknowledge is enabled for the group. If the group config
     * is present, then the value from the group config is used. Otherwise, the default value is used.
     *
     * @param groupId The group id for which the renew acknowledge enable is to be checked.
     * @return true if renew acknowledge is enabled for the group, false otherwise.
     */
    public boolean isRenewAcknowledgeEnabled(String groupId) {
        return manager.groupConfig(groupId)
            .flatMap(GroupConfig::shareRenewAcknowledgeEnable)
            .orElse(GroupConfig.SHARE_RENEW_ACKNOWLEDGE_ENABLE_DEFAULT);
    }

    /**
     * The method is used to get the auto offset reset strategy for the group. If the group config
     * is present, then the value from the group config is used. Otherwise, the default value is used.
     *
     * @param groupId The group id for which the auto offset reset strategy is to be fetched.
     * @return The auto offset reset strategy for the group.
     */
    public ShareGroupAutoOffsetResetStrategy autoOffsetReset(String groupId) {
        return manager.groupConfig(groupId)
            .flatMap(GroupConfig::shareAutoOffsetReset)
            .orElseGet(GroupConfig::defaultShareAutoOffsetReset);
    }

    /**
     * The method is used to get the name of the configured DLQ topic on the share group. If the group config
     * is present, then the value from the group config is used. Otherwise, empty optional is returned.
     *
     * @param groupId The group id for which the DLQ topic name is to be fetched.
     * @return Optional representing DLQ topic name for the share group, empty if not found.
     */
    public Optional<String> errorsDLQTopicName(String groupId) {
        return manager.groupConfig(groupId)
            .map(GroupConfig::errorsDLQTopicName)
            .filter(val -> !val.isEmpty());
    }
}
