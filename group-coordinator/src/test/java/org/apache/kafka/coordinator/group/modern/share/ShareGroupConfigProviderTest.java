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
import org.apache.kafka.coordinator.group.modern.share.ShareGroupConfigProvider.ReleaseBackoff;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.stream.Stream;

import static org.apache.kafka.coordinator.group.GroupConfig.SHARE_RELEASE_BACKOFF_MS_DEFAULT;
import static org.apache.kafka.coordinator.group.ShareGroupReleaseBackoffMode.EXPONENTIAL;
import static org.apache.kafka.coordinator.group.ShareGroupReleaseBackoffMode.FIXED;
import static org.apache.kafka.coordinator.group.ShareGroupReleaseBackoffMode.OFF;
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
    void testReleaseBackoffWithoutGroupConfig() {
        GroupConfigManager groupConfigManager = mock(GroupConfigManager.class);
        when(groupConfigManager.groupConfig("test-group")).thenReturn(Optional.empty());
        when(groupConfigManager.shareGroupMaxReleaseBackoffMs()).thenReturn(60000);
        provider = new ShareGroupConfigProvider(groupConfigManager);

        // The delay is off by default. The maximum release backoff defaults to the broker's upper bound.
        ReleaseBackoff releaseBackoff = provider.releaseBackoff("test-group");
        assertEquals(new ReleaseBackoff(OFF, SHARE_RELEASE_BACKOFF_MS_DEFAULT, 60000), releaseBackoff);
        assertFalse(releaseBackoff.isEnabled());
    }

    private static Stream<Arguments> releaseBackoffGroupConfigs() {
        // The description; the group's share.release.backoff.mode, share.release.backoff.ms and
        // share.release.backoff.max.ms, or null when the group does not set one; the broker's
        // group.share.max.release.backoff.ms; the expected release backoff; and whether the delay is enabled.
        return Stream.of(
            Arguments.of("all three set",
                "exponential", 5000, 30000, 60000, new ReleaseBackoff(EXPONENTIAL, 5000, 30000), true),
            Arguments.of("none of the three set",
                null, null, null, 20000, new ReleaseBackoff(OFF, SHARE_RELEASE_BACKOFF_MS_DEFAULT, 20000), false),
            Arguments.of("default release backoff capped to the broker's upper bound",
                "fixed", null, null, 1000, new ReleaseBackoff(FIXED, 1000, 1000), true),
            Arguments.of("mode off",
                "off", 1000, null, 60000, new ReleaseBackoff(OFF, 1000, 60000), false),
            Arguments.of("release backoff of 0",
                "fixed", 0, null, 60000, new ReleaseBackoff(FIXED, 0, 60000), false),
            Arguments.of("maximum release backoff of 0, which has no effect in the fixed mode",
                "fixed", null, 0, 60000, new ReleaseBackoff(FIXED, SHARE_RELEASE_BACKOFF_MS_DEFAULT, 0), true),
            Arguments.of("maximum release backoff of 0, which makes every wait 0 in the exponential mode",
                "exponential", null, 0, 60000, new ReleaseBackoff(EXPONENTIAL, SHARE_RELEASE_BACKOFF_MS_DEFAULT, 0), false),
            Arguments.of("exponential mode with the default release backoffs",
                "exponential", null, null, 60000, new ReleaseBackoff(EXPONENTIAL, SHARE_RELEASE_BACKOFF_MS_DEFAULT, 60000), true),
            Arguments.of("broker's upper bound of 0 in the fixed mode",
                "fixed", null, null, 0, new ReleaseBackoff(FIXED, 0, 0), false),
            Arguments.of("broker's upper bound of 0 in the exponential mode",
                "exponential", null, null, 0, new ReleaseBackoff(EXPONENTIAL, 0, 0), false)
        );
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("releaseBackoffGroupConfigs")
    void testReleaseBackoffWithGroupConfig(
        String description,
        String groupMode,
        Integer groupReleaseBackoffMs,
        Integer groupReleaseBackoffMaxMs,
        int brokerMaxReleaseBackoffMs,
        ReleaseBackoff expectedReleaseBackoff,
        boolean expectedEnabled
    ) {
        Map<String, String> groupConfig = new HashMap<>();
        if (groupMode != null) {
            groupConfig.put(GroupConfig.SHARE_RELEASE_BACKOFF_MODE_CONFIG, groupMode);
        }
        if (groupReleaseBackoffMs != null) {
            groupConfig.put(GroupConfig.SHARE_RELEASE_BACKOFF_MS_CONFIG, String.valueOf(groupReleaseBackoffMs));
        }
        if (groupReleaseBackoffMaxMs != null) {
            groupConfig.put(GroupConfig.SHARE_RELEASE_BACKOFF_MAX_MS_CONFIG, String.valueOf(groupReleaseBackoffMaxMs));
        }
        provider = providerWithGroupConfig(groupConfig, brokerMaxReleaseBackoffMs);

        ReleaseBackoff releaseBackoff = provider.releaseBackoff("test-group");
        assertEquals(expectedReleaseBackoff, releaseBackoff);
        assertEquals(expectedEnabled, releaseBackoff.isEnabled());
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
        assertEquals(new ReleaseBackoff(EXPONENTIAL, 10000, 10000), provider.releaseBackoff("test-group"));

        // Once the upper bound is raised again, the group values apply.
        when(groupConfigManager.shareGroupMaxReleaseBackoffMs()).thenReturn(60000);
        assertEquals(new ReleaseBackoff(EXPONENTIAL, 30000, 50000), provider.releaseBackoff("test-group"));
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
        ReleaseBackoff releaseBackoff = provider.releaseBackoff("test-group");
        assertEquals(new ReleaseBackoff(FIXED, 10000, 10000), releaseBackoff);
        assertTrue(releaseBackoff.isEnabled());
    }

    private static ShareGroupConfigProvider providerWithGroupConfig(Map<String, String> groupConfig, int brokerMaxReleaseBackoffMs) {
        GroupConfigManager groupConfigManager = mock(GroupConfigManager.class);
        when(groupConfigManager.groupConfig("test-group")).thenReturn(Optional.of(new GroupConfig(groupConfig)));
        when(groupConfigManager.shareGroupMaxReleaseBackoffMs()).thenReturn(brokerMaxReleaseBackoffMs);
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
