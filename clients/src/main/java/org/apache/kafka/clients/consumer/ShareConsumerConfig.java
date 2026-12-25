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
package org.apache.kafka.clients.consumer;

import org.apache.kafka.common.config.ConfigException;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.stream.Collectors;

/**
 * The consumer configuration behavior specific to share groups.
 */
class ShareConsumerConfig extends ConsumerConfig {
    /**
     * A list of configuration keys not supported for SHARE consumer.
     */
    private static final List<String> SHARE_GROUP_UNSUPPORTED_CONFIGS = List.of(
            ConsumerConfig.AUTO_OFFSET_RESET_CONFIG,
            ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG,
            ConsumerConfig.GROUP_INSTANCE_ID_CONFIG,
            ConsumerConfig.ISOLATION_LEVEL_CONFIG,
            ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG,
            ConsumerConfig.INTERCEPTOR_CLASSES_CONFIG,
            ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG,
            ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG,
            ConsumerConfig.GROUP_PROTOCOL_CONFIG,
            ConsumerConfig.GROUP_REMOTE_ASSIGNOR_CONFIG
    );

    // Share group config names from GroupConfig, which the clients module cannot depend on.
    private static final String SHARE_AUTO_OFFSET_RESET_CONFIG = "share.auto.offset.reset";
    private static final String SHARE_ISOLATION_LEVEL_CONFIG = "share.isolation.level";
    private static final String SHARE_SESSION_TIMEOUT_MS_CONFIG = "share.session.timeout.ms";
    private static final String SHARE_HEARTBEAT_INTERVAL_MS_CONFIG = "share.heartbeat.interval.ms";

    /**
     * Share group configs that are set on the group instead of the matching unsupported consumer configs.
     */
    private static final Map<String, String> SHARE_GROUP_CONFIG_REPLACEMENTS = Map.of(
            ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, SHARE_AUTO_OFFSET_RESET_CONFIG,
            ConsumerConfig.ISOLATION_LEVEL_CONFIG, SHARE_ISOLATION_LEVEL_CONFIG,
            ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, SHARE_SESSION_TIMEOUT_MS_CONFIG,
            ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG, SHARE_HEARTBEAT_INTERVAL_MS_CONFIG
    );

    ShareConsumerConfig(Properties props) {
        super(props);
    }

    ShareConsumerConfig(Map<String, Object> props) {
        super(props);
    }

    protected ShareConsumerConfig(Map<?, ?> props, boolean doLog) {
        super(props, doLog);
    }

    @Override
    protected Map<String, Object> preProcessParsedConfig(final Map<String, Object> parsedValues) {
        checkUnsupportedConfigsPreProcess(parsedValues);
        return parsedValues;
    }

    private void checkUnsupportedConfigsPreProcess(Map<String, Object> parsedValues) {
        List<String> invalidConfigs = new ArrayList<>();
        SHARE_GROUP_UNSUPPORTED_CONFIGS.forEach(configName -> {
            if (parsedValues.containsKey(configName)) {
                invalidConfigs.add(configName);
            }
        });
        if (!invalidConfigs.isEmpty()) {
            throw new ConfigException(unsupportedConfigsMessage(invalidConfigs));
        }
    }

    private static String unsupportedConfigsMessage(List<String> invalidConfigs) {
        String message = String.join(", ", invalidConfigs) + " cannot be set when using a share group.";
        List<String> groupConfigs = invalidConfigs.stream()
                .map(SHARE_GROUP_CONFIG_REPLACEMENTS::get)
                .filter(Objects::nonNull)
                .collect(Collectors.toList());
        if (groupConfigs.isEmpty()) {
            return message;
        }
        return message + " Set the share group " + (groupConfigs.size() == 1 ? "config " : "configs ") +
                String.join(", ", groupConfigs) +
                " on the group instead, for example with kafka-configs.sh --alter --entity-type groups.";
    }

    @Override
    protected void checkUnsupportedConfigsPostProcess() {
    }
}
