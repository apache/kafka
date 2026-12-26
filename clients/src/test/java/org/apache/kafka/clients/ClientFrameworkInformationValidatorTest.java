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
package org.apache.kafka.clients;

import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.common.requests.ApiVersionsRequest;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class ClientFrameworkInformationValidatorTest {

    private static final String CONFIG_NAME = CommonClientConfigs.CLIENT_FRAMEWORK_NAME_CONFIG;

    private final ClientFrameworkInformationValidator validator = new ClientFrameworkInformationValidator();

    @Test
    public void testNullIsValid() {
        assertDoesNotThrow(() -> validator.ensureValid(CONFIG_NAME, null));
    }

    @ParameterizedTest
    @ValueSource(strings = {"a", "kafka-streams", "apache-kafka-connect", "4.4.0-SNAPSHOT", "app-1", "A.b-C.1"})
    public void testValidValues(String value) {
        assertDoesNotThrow(() -> validator.ensureValid(CONFIG_NAME, value));
    }

    @ParameterizedTest
    @ValueSource(strings = {"", " ", "java@apache_kafka", "0.0.0@java", "-kafka-streams", "kafka-streams.", "id@host", "kafka streams"})
    public void testInvalidValues(String value) {
        ConfigException e = assertThrows(ConfigException.class, () -> validator.ensureValid(CONFIG_NAME, value));
        assertTrue(e.getMessage().contains(CONFIG_NAME));
    }

    @Test
    public void testLengthLimit() {
        assertDoesNotThrow(() -> validator.ensureValid(CONFIG_NAME, "a".repeat(ApiVersionsRequest.MAX_FRAMEWORK_NAME_VERSION_ID_LENGTH)));
        assertThrows(ConfigException.class, () -> validator.ensureValid(CONFIG_NAME, "a".repeat(ApiVersionsRequest.MAX_FRAMEWORK_NAME_VERSION_ID_LENGTH + 1)));
    }
}
