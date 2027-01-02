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

import org.apache.kafka.common.config.AbstractConfig;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.common.config.provider.FileConfigProvider;
import org.apache.kafka.coordinator.group.modern.share.ShareGroupConfig;
import org.apache.kafka.coordinator.mirror.ClusterMirrorBrokerConfig;
import org.apache.kafka.server.config.DynamicBrokerConfig.DynamicClusterMirrorConfig;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Properties;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class DynamicBrokerConfigTest {

    @TempDir
    private Path tempDir;

    @Test
    public void testValidateConfigTypesResolvesConfigProviders() throws IOException {
        Path providerFile = Files.createFile(tempDir.resolve("provider.properties"));
        Files.writeString(providerFile, "token=42");
        Properties props = new Properties();
        props.setProperty(AbstractConfig.CONFIG_PROVIDERS_CONFIG, "file");
        props.setProperty(AbstractConfig.CONFIG_PROVIDERS_CONFIG + ".file.class", FileConfigProvider.class.getName());
        props.setProperty(ServerConfigs.NUM_IO_THREADS_CONFIG, "${file:" + providerFile.toAbsolutePath() + ":token}");

        assertDoesNotThrow(() -> DynamicBrokerConfig.validateConfigTypes(props));
    }

    @Test
    public void testBrokerConfigSynonyms() {
        List<String> logRollTimeConfigs = List.of(ServerLogConfigs.LOG_ROLL_TIME_MILLIS_CONFIG, ServerLogConfigs.LOG_ROLL_TIME_HOURS_CONFIG);
        for (String config : logRollTimeConfigs) {
            assertEquals(logRollTimeConfigs, DynamicBrokerConfig.brokerConfigSynonyms(config, false));
        }
        List<String> logRollJitterConfigs = List.of(ServerLogConfigs.LOG_ROLL_TIME_JITTER_MILLIS_CONFIG, ServerLogConfigs.LOG_ROLL_TIME_JITTER_HOURS_CONFIG);
        for (String config : logRollJitterConfigs) {
            assertEquals(logRollJitterConfigs, DynamicBrokerConfig.brokerConfigSynonyms(config, false));
        }
        List<String> logFlushConfigs = List.of(ServerLogConfigs.LOG_FLUSH_INTERVAL_MS_CONFIG, ServerLogConfigs.LOG_FLUSH_SCHEDULER_INTERVAL_MS_CONFIG);
        assertEquals(logFlushConfigs, DynamicBrokerConfig.brokerConfigSynonyms(ServerLogConfigs.LOG_FLUSH_INTERVAL_MS_CONFIG, false));
        List<String> logRetentionConfigs = List.of(ServerLogConfigs.LOG_RETENTION_TIME_MILLIS_CONFIG, ServerLogConfigs.LOG_RETENTION_TIME_MINUTES_CONFIG, ServerLogConfigs.LOG_RETENTION_TIME_HOURS_CONFIG);
        for (String config : logRetentionConfigs) {
            assertEquals(logRetentionConfigs, DynamicBrokerConfig.brokerConfigSynonyms(config, false));
        }

        assertEquals(List.of("listener.name.secure.ssl.keystore.type", "ssl.keystore.type"),
                DynamicBrokerConfig.brokerConfigSynonyms("listener.name.secure.ssl.keystore.type", true));
        assertEquals(List.of("listener.name.sasl_ssl.plain.sasl.jaas.config", "sasl.jaas.config"),
                DynamicBrokerConfig.brokerConfigSynonyms("listener.name.sasl_ssl.plain.sasl.jaas.config", true));
        assertEquals(List.of("some.config"),
                DynamicBrokerConfig.brokerConfigSynonyms("some.config", true));

        assertEquals(List.of("listener.name.NAME.CONFIG", "CONFIG"), DynamicBrokerConfig.brokerConfigSynonyms("listener.name.NAME.CONFIG", true));
        assertEquals(List.of("listener.name.NAME.CONFIG"), DynamicBrokerConfig.brokerConfigSynonyms("listener.name.NAME.CONFIG", false));
        assertEquals(List.of("listener.name.CONFIG"), DynamicBrokerConfig.brokerConfigSynonyms("listener.name.CONFIG", true));
        assertEquals(List.of("listener.name.CONFIG"), DynamicBrokerConfig.brokerConfigSynonyms("listener.name.CONFIG", false));

        assertEquals(List.of("anything"), DynamicBrokerConfig.brokerConfigSynonyms("anything", false));
    }

    @Test
    public void testClusterWideOnlyConfigs() {
        Properties props = new Properties();
        props.setProperty(ShareGroupConfig.SHARE_GROUP_MAX_RELEASE_BACKOFF_MS_CONFIG, "10000");
        assertEquals(Set.of(ShareGroupConfig.SHARE_GROUP_MAX_RELEASE_BACKOFF_MS_CONFIG), DynamicBrokerConfig.clusterWideOnlyConfigs(props));
        assertEquals("cluster-wide-only",
                DynamicBrokerConfig.dynamicConfigUpdateModes().get(ShareGroupConfig.SHARE_GROUP_MAX_RELEASE_BACKOFF_MS_CONFIG));

        // It can be updated as a cluster-wide default, but not for a single broker.
        assertDoesNotThrow(() -> DynamicBrokerConfig.validateConfigs(props, props, false));
        ConfigException e = assertThrows(ConfigException.class, () -> DynamicBrokerConfig.validateConfigs(props, props, true));
        assertEquals("Cannot update these configs for a single broker, only at default cluster level: [" +
                ShareGroupConfig.SHARE_GROUP_MAX_RELEASE_BACKOFF_MS_CONFIG + "]", e.getMessage());

        // The other cluster-wide configs can still be updated for a single broker.
        Properties otherProps = new Properties();
        otherProps.setProperty(ServerConfigs.NUM_IO_THREADS_CONFIG, "16");
        assertEquals(Set.of(), DynamicBrokerConfig.clusterWideOnlyConfigs(otherProps));
        assertEquals("cluster-wide", DynamicBrokerConfig.dynamicConfigUpdateModes().get(ServerConfigs.NUM_IO_THREADS_CONFIG));
        assertDoesNotThrow(() -> DynamicBrokerConfig.validateConfigs(otherProps, otherProps, true));
    }

    @Test
    public void testDynamicClusterMirrorConfigReconfigurableConfigs() {
        assertTrue(DynamicClusterMirrorConfig.RECONFIGURABLE_CONFIGS.contains(
                ClusterMirrorBrokerConfig.MIRROR_NUM_REPLICA_FETCHERS_CONFIG));
        assertTrue(DynamicClusterMirrorConfig.RECONFIGURABLE_CONFIGS.contains(
                ClusterMirrorBrokerConfig.MIRROR_METADATA_REFRESH_INTERVAL_MS_CONFIG));
    }

    @Test
    public void testDynamicClusterMirrorConfigValidation() {
        AbstractKafkaConfig currentConfig = mockConfig(4);
        DynamicClusterMirrorConfig dynamicConfig = new DynamicClusterMirrorConfig(() -> currentConfig);

        assertDoesNotThrow(() -> dynamicConfig.validateReconfiguration(mockConfig(6)));

        ConfigException err1 = assertThrows(ConfigException.class,
                () -> dynamicConfig.validateReconfiguration(mockConfig(1)));
        assertTrue(err1.getMessage().contains("Value should be at least half the current value 4"));

        ConfigException err2 = assertThrows(ConfigException.class,
                () -> dynamicConfig.validateReconfiguration(mockConfig(9)));
        assertTrue(err2.getMessage().contains("Value should not be greater than double the current value 4"));

        assertDoesNotThrow(() -> dynamicConfig.validateReconfiguration(mockConfig(4)));
    }

    private static AbstractKafkaConfig mockConfig(int fetchers) {
        AbstractKafkaConfig config = mock(AbstractKafkaConfig.class);
        when(config.getInt(ClusterMirrorBrokerConfig.MIRROR_NUM_REPLICA_FETCHERS_CONFIG)).thenReturn(fetchers);
        return config;
    }
}
