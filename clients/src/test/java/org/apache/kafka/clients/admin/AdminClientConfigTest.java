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

package org.apache.kafka.clients.admin;

import org.apache.kafka.clients.MetadataRecoveryStrategy;
import org.apache.kafka.common.config.ConfigException;

import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class AdminClientConfigTest {
    @Test
    public void testDefaultMetadataRecoveryStrategy() {
        Map<String, Object> configs = new HashMap<>();
        final AdminClientConfig adminClientConfig = new AdminClientConfig(configs);
        assertEquals(MetadataRecoveryStrategy.REBOOTSTRAP.name, adminClientConfig.getString(AdminClientConfig.METADATA_RECOVERY_STRATEGY_CONFIG));

    }

    @Test
    public void testInvalidMetadataRecoveryStrategy() {
        Map<String, Object> configs = new HashMap<>();
        configs.put(AdminClientConfig.METADATA_RECOVERY_STRATEGY_CONFIG, "abc");
        ConfigException ce = assertThrows(ConfigException.class, () -> new AdminClientConfig(configs));
        assertTrue(ce.getMessage().contains(AdminClientConfig.METADATA_RECOVERY_STRATEGY_CONFIG));
    }

    @Test
    public void testValidClientFrameworkInformation() {
        Map<String, Object> configs = new HashMap<>();
        configs.put(AdminClientConfig.CLIENT_FRAMEWORK_NAME_CONFIG, "apache-kafka");
        configs.put(AdminClientConfig.CLIENT_FRAMEWORK_VERSION_CONFIG, "4.5.0");
        AdminClientConfig adminClientConfig = new AdminClientConfig(configs);
        assertEquals("apache-kafka", adminClientConfig.getString(AdminClientConfig.CLIENT_FRAMEWORK_NAME_CONFIG));
        assertEquals("4.5.0", adminClientConfig.getString(AdminClientConfig.CLIENT_FRAMEWORK_VERSION_CONFIG));
        // The client framework information is optional
        assertNull(adminClientConfig.getString(AdminClientConfig.CLIENT_FRAMEWORK_ID_CONFIG));
    }

    @Test
    public void testInvalidClientFrameworkInformation() {
        String[] configNames = {
            AdminClientConfig.CLIENT_FRAMEWORK_NAME_CONFIG,
            AdminClientConfig.CLIENT_FRAMEWORK_VERSION_CONFIG,
            AdminClientConfig.CLIENT_FRAMEWORK_ID_CONFIG
        };
        for (String configName : configNames) {
            Map<String, Object> configs = new HashMap<>();
            configs.put(configName, "@invalid@");
            ConfigException ce = assertThrows(ConfigException.class, () -> new AdminClientConfig(configs));
            assertTrue(ce.getMessage().contains(configName));
        }
    }
}
