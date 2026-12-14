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
import org.apache.kafka.coordinator.group.GroupCoordinatorConfig;
import org.apache.kafka.coordinator.group.ShareGroupAutoOffsetResetStrategy;
import org.apache.kafka.coordinator.group.ShareGroupReleaseBackoffMode;

import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class ShareGroupConfigProviderTest {
    private ShareGroupConfigProvider provider;

    @Test
    void testRecordLockDurationMsOrDefaultWithGroupConfig() {
        GroupConfigManager groupConfigManager = mock(GroupConfigManager.class);
        GroupConfig groupConfig = mock(GroupConfig.class);
        when(groupConfig.shareRecordLockDurationMs()).thenReturn(Optional.of(1000));
        when(groupConfigManager.groupConfig("test-group")).thenReturn(Optional.of(groupConfig));
        provider = new ShareGroupConfigProvider(groupConfigManager);

        assertEquals(1000, provider.recordLockDurationMsOrDefault("test-group", 100));
    }

    @Test
    void testRecordLockDurationMsOrDefaultWithoutGroupConfig() {
        GroupConfigManager groupConfigManager = mock(GroupConfigManager.class);
        when(groupConfigManager.groupConfig("test-group")).thenReturn(Optional.empty());
        provider = new ShareGroupConfigProvider(groupConfigManager);

        assertEquals(100, provider.recordLockDurationMsOrDefault("test-group", 100));
    }

    @Test
    void testDeliveryCountLimitOrDefaultWithGroupConfig() {
        GroupConfigManager groupConfigManager = mock(GroupConfigManager.class);
        GroupConfig groupConfig = mock(GroupConfig.class);
        when(groupConfig.shareDeliveryCountLimit()).thenReturn(Optional.of(8));
        when(groupConfigManager.groupConfig("test-group")).thenReturn(Optional.of(groupConfig));
        provider = new ShareGroupConfigProvider(groupConfigManager);

        assertEquals(8, provider.deliveryCountLimitOrDefault("test-group", 5));
    }

    @Test
    void testDeliveryCountLimitOrDefaultWithoutGroupConfig() {
        GroupConfigManager groupConfigManager = mock(GroupConfigManager.class);
        when(groupConfigManager.groupConfig("test-group")).thenReturn(Optional.empty());
        provider = new ShareGroupConfigProvider(groupConfigManager);

        assertEquals(5, provider.deliveryCountLimitOrDefault("test-group", 5));
    }

    @Test
    void testPartitionMaxRecordLocksOrDefaultWithGroupConfig() {
        GroupConfigManager groupConfigManager = mock(GroupConfigManager.class);
        GroupConfig groupConfig = mock(GroupConfig.class);
        when(groupConfig.sharePartitionMaxRecordLocks()).thenReturn(Optional.of(5000));
        when(groupConfigManager.groupConfig("test-group")).thenReturn(Optional.of(groupConfig));
        provider = new ShareGroupConfigProvider(groupConfigManager);

        assertEquals(5000, provider.partitionMaxRecordLocksOrDefault("test-group", 2000));
    }

    @Test
    void testPartitionMaxRecordLocksOrDefaultWithoutGroupConfig() {
        GroupConfigManager groupConfigManager = mock(GroupConfigManager.class);
        when(groupConfigManager.groupConfig("test-group")).thenReturn(Optional.empty());
        provider = new ShareGroupConfigProvider(groupConfigManager);

        assertEquals(2000, provider.partitionMaxRecordLocksOrDefault("test-group", 2000));
    }

    @Test
    void testReleaseBackoffWithGroupConfig() {
        provider = providerWithGroupConfig(Map.of(
            GroupConfig.SHARE_RELEASE_BACKOFF_MODE_CONFIG, "exponential",
            GroupConfig.SHARE_RELEASE_BACKOFF_MS_CONFIG, "5000",
            GroupConfig.SHARE_RELEASE_BACKOFF_MAX_MS_CONFIG, "30000"), 60000);

        assertEquals(ShareGroupReleaseBackoffMode.EXPONENTIAL, provider.releaseBackoffMode("test-group"));
        assertEquals(5000, provider.releaseBackoffMs("test-group"));
        assertEquals(30000, provider.releaseBackoffMaxMs("test-group"));
        assertTrue(provider.isReleaseBackoffEnabled("test-group"));
    }

    @Test
    void testReleaseBackoffWithoutGroupConfig() {
        GroupConfigManager groupConfigManager = mock(GroupConfigManager.class);
        when(groupConfigManager.groupConfig("test-group")).thenReturn(Optional.empty());
        when(groupConfigManager.shareGroupMaxReleaseBackoffMs()).thenReturn(60000);
        provider = new ShareGroupConfigProvider(groupConfigManager);

        // The delay is off by default. The maximum release backoff defaults to the broker's upper bound.
        assertEquals(ShareGroupReleaseBackoffMode.OFF, provider.releaseBackoffMode("test-group"));
        assertEquals(GroupConfig.SHARE_RELEASE_BACKOFF_MS_DEFAULT, provider.releaseBackoffMs("test-group"));
        assertEquals(60000, provider.releaseBackoffMaxMs("test-group"));
        assertFalse(provider.isReleaseBackoffEnabled("test-group"));
    }

    @Test
    void testReleaseBackoffWithGroupConfigNotSettingIt() {
        provider = providerWithGroupConfig(Map.of(GroupConfig.SHARE_DELIVERY_COUNT_LIMIT_CONFIG, "5"), 20000);

        assertEquals(ShareGroupReleaseBackoffMode.OFF, provider.releaseBackoffMode("test-group"));
        assertEquals(GroupConfig.SHARE_RELEASE_BACKOFF_MS_DEFAULT, provider.releaseBackoffMs("test-group"));
        assertEquals(20000, provider.releaseBackoffMaxMs("test-group"));
        assertFalse(provider.isReleaseBackoffEnabled("test-group"));
    }

    @Test
    void testReleaseBackoffCappedToCurrentBrokerMaximum() {
        GroupConfigManager groupConfigManager = mock(GroupConfigManager.class);
        when(groupConfigManager.groupConfig("test-group")).thenReturn(Optional.of(new GroupConfig(Map.of(
            GroupConfig.SHARE_RELEASE_BACKOFF_MODE_CONFIG, "exponential",
            GroupConfig.SHARE_RELEASE_BACKOFF_MS_CONFIG, "30000",
            GroupConfig.SHARE_RELEASE_BACKOFF_MAX_MS_CONFIG, "50000"))));
        when(groupConfigManager.shareGroupMaxReleaseBackoffMs()).thenReturn(10000);
        provider = new ShareGroupConfigProvider(groupConfigManager);

        // The broker's upper bound was lowered below the group values, which are capped to it.
        assertEquals(10000, provider.releaseBackoffMs("test-group"));
        assertEquals(10000, provider.releaseBackoffMaxMs("test-group"));

        // Once the upper bound is raised again, the group values apply.
        when(groupConfigManager.shareGroupMaxReleaseBackoffMs()).thenReturn(60000);
        assertEquals(30000, provider.releaseBackoffMs("test-group"));
        assertEquals(50000, provider.releaseBackoffMaxMs("test-group"));
    }

    @Test
    void testReleaseBackoffDefaultsCappedToBrokerMaximum() {
        provider = providerWithGroupConfig(Map.of(GroupConfig.SHARE_RELEASE_BACKOFF_MODE_CONFIG, "fixed"), 1000);

        // The default release backoff, 2000, is capped to the broker's upper bound.
        assertEquals(1000, provider.releaseBackoffMs("test-group"));
        assertEquals(1000, provider.releaseBackoffMaxMs("test-group"));
    }

    @Test
    void testReleaseBackoffWithGroupConfigManagerAboveBrokerMaximum() {
        // The group config manager keeps the group values above the broker's upper bound as they are, and they
        // are capped when they are used.
        GroupConfigManager groupConfigManager = new GroupConfigManager(GroupCoordinatorConfig.fromProps(new HashMap<>()),
            ShareGroupConfig.fromProps(Map.of(ShareGroupConfig.SHARE_GROUP_MAX_RELEASE_BACKOFF_MS_CONFIG, 10000)));
        Properties props = new Properties();
        props.put(GroupConfig.SHARE_RELEASE_BACKOFF_MODE_CONFIG, "fixed");
        props.put(GroupConfig.SHARE_RELEASE_BACKOFF_MS_CONFIG, "30000");
        groupConfigManager.updateGroupConfig("test-group", props);
        provider = new ShareGroupConfigProvider(groupConfigManager);

        assertEquals(Optional.of(30000), groupConfigManager.groupConfig("test-group").flatMap(GroupConfig::shareReleaseBackoffMs));
        assertEquals(ShareGroupReleaseBackoffMode.FIXED, provider.releaseBackoffMode("test-group"));
        assertEquals(10000, provider.releaseBackoffMs("test-group"));
        assertTrue(provider.isReleaseBackoffEnabled("test-group"));
    }

    @Test
    void testIsReleaseBackoffEnabled() {
        // The mode is off.
        assertFalse(providerWithGroupConfig(Map.of(
            GroupConfig.SHARE_RELEASE_BACKOFF_MODE_CONFIG, "off",
            GroupConfig.SHARE_RELEASE_BACKOFF_MS_CONFIG, "1000"), 60000).isReleaseBackoffEnabled("test-group"));
        // The release backoff is 0.
        assertFalse(providerWithGroupConfig(Map.of(
            GroupConfig.SHARE_RELEASE_BACKOFF_MODE_CONFIG, "fixed",
            GroupConfig.SHARE_RELEASE_BACKOFF_MS_CONFIG, "0"), 60000).isReleaseBackoffEnabled("test-group"));
        // The maximum release backoff has no effect in the fixed mode.
        assertTrue(providerWithGroupConfig(Map.of(
            GroupConfig.SHARE_RELEASE_BACKOFF_MODE_CONFIG, "fixed",
            GroupConfig.SHARE_RELEASE_BACKOFF_MAX_MS_CONFIG, "0"), 60000).isReleaseBackoffEnabled("test-group"));
        // In the exponential mode, a maximum release backoff of 0 makes every wait 0.
        assertFalse(providerWithGroupConfig(Map.of(
            GroupConfig.SHARE_RELEASE_BACKOFF_MODE_CONFIG, "exponential",
            GroupConfig.SHARE_RELEASE_BACKOFF_MAX_MS_CONFIG, "0"), 60000).isReleaseBackoffEnabled("test-group"));
        assertTrue(providerWithGroupConfig(Map.of(
            GroupConfig.SHARE_RELEASE_BACKOFF_MODE_CONFIG, "exponential"), 60000).isReleaseBackoffEnabled("test-group"));
        // A broker upper bound of 0 turns off the delay in both modes.
        assertFalse(providerWithGroupConfig(Map.of(
            GroupConfig.SHARE_RELEASE_BACKOFF_MODE_CONFIG, "fixed"), 0).isReleaseBackoffEnabled("test-group"));
        assertFalse(providerWithGroupConfig(Map.of(
            GroupConfig.SHARE_RELEASE_BACKOFF_MODE_CONFIG, "exponential"), 0).isReleaseBackoffEnabled("test-group"));
    }

    private static ShareGroupConfigProvider providerWithGroupConfig(Map<String, String> groupConfig, int maxReleaseBackoffMs) {
        GroupConfigManager groupConfigManager = mock(GroupConfigManager.class);
        when(groupConfigManager.groupConfig("test-group")).thenReturn(Optional.of(new GroupConfig(groupConfig)));
        when(groupConfigManager.shareGroupMaxReleaseBackoffMs()).thenReturn(maxReleaseBackoffMs);
        return new ShareGroupConfigProvider(groupConfigManager);
    }

    @Test
    void testIsRenewAcknowledgeDisabledWithGroupConfig() {
        GroupConfigManager groupConfigManager = mock(GroupConfigManager.class);
        GroupConfig groupConfig = mock(GroupConfig.class);
        when(groupConfig.shareRenewAcknowledgeEnable()).thenReturn(Optional.of(false));
        when(groupConfigManager.groupConfig("test-group")).thenReturn(Optional.of(groupConfig));
        provider = new ShareGroupConfigProvider(groupConfigManager);

        assertFalse(provider.isRenewAcknowledgeEnabled("test-group"));
    }

    @Test
    void testIsRenewAcknowledgeEnabledWithoutGroupConfig() {
        GroupConfigManager groupConfigManager = mock(GroupConfigManager.class);
        when(groupConfigManager.groupConfig("test-group")).thenReturn(Optional.empty());
        provider = new ShareGroupConfigProvider(groupConfigManager);

        assertTrue(provider.isRenewAcknowledgeEnabled("test-group"));
    }

    @Test
    void testAutoOffsetResetWithGroupConfig() {
        GroupConfigManager groupConfigManager = mock(GroupConfigManager.class);
        GroupConfig groupConfig = mock(GroupConfig.class);
        when(groupConfig.shareAutoOffsetReset()).thenReturn(Optional.of(ShareGroupAutoOffsetResetStrategy.EARLIEST));
        when(groupConfigManager.groupConfig("test-group")).thenReturn(Optional.of(groupConfig));
        provider = new ShareGroupConfigProvider(groupConfigManager);

        assertEquals(ShareGroupAutoOffsetResetStrategy.EARLIEST, provider.autoOffsetReset("test-group"));
    }

    @Test
    void testAutoOffsetResetWithoutGroupConfig() {
        GroupConfigManager groupConfigManager = mock(GroupConfigManager.class);
        when(groupConfigManager.groupConfig("test-group")).thenReturn(Optional.empty());
        provider = new ShareGroupConfigProvider(groupConfigManager);

        assertEquals(GroupConfig.defaultShareAutoOffsetReset(), provider.autoOffsetReset("test-group"));
    }

    @Test
    void testShareGroupDLQTopicWithGroupConfig() {
        String shareGroupDLQTopicName = "dlq.testGroupDLQTopic";
        String shareGroupId = "test-group";
        GroupConfigManager groupConfigManager = mock(GroupConfigManager.class);
        GroupConfig groupConfig = mock(GroupConfig.class);
        when(groupConfig.errorsDLQTopicName()).thenReturn(shareGroupDLQTopicName);
        when(groupConfigManager.groupConfig(shareGroupId)).thenReturn(Optional.of(groupConfig));
        provider = new ShareGroupConfigProvider(groupConfigManager);

        assertEquals(Optional.of(shareGroupDLQTopicName), provider.errorsDLQTopicName(shareGroupId));
    }

    @Test
    void testShareGroupDLQTopicWithoutGroupConfig() {
        String shareGroupId = "test-group";
        GroupConfigManager groupConfigManager = mock(GroupConfigManager.class);
        when(groupConfigManager.groupConfig(shareGroupId)).thenReturn(Optional.empty());
        provider = new ShareGroupConfigProvider(groupConfigManager);

        assertEquals(Optional.empty(), provider.errorsDLQTopicName(shareGroupId));
    }
}
