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

import org.apache.kafka.clients.admin.AlterConfigOp;
import org.apache.kafka.clients.admin.AlterConfigOp.OpType;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigDef.ConfigKey;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.config.SslConfigs;
import org.apache.kafka.common.config.types.Password;
import org.apache.kafka.common.errors.InvalidConfigurationException;
import org.apache.kafka.common.message.AlterConfigsRequestData;
import org.apache.kafka.common.message.AlterConfigsResponseData;
import org.apache.kafka.common.message.IncrementalAlterConfigsRequestData;
import org.apache.kafka.common.message.IncrementalAlterConfigsResponseData;
import org.apache.kafka.common.requests.ApiError;

import org.junit.jupiter.api.Test;

import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;

import static org.apache.kafka.common.config.ConfigResource.Type.BROKER;
import static org.apache.kafka.common.config.ConfigResource.Type.TOPIC;
import static org.apache.kafka.common.protocol.Errors.INVALID_REQUEST;
import static org.apache.kafka.common.protocol.Errors.NONE;
import static org.apache.kafka.common.protocol.Errors.UNKNOWN_SERVER_ERROR;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class ConfigAdminManagerTest {

    private static final ApiError INVALID_REQUEST_ERROR = new ApiError(INVALID_REQUEST);

    private static IncrementalAlterConfigsRequestData.AlterConfigsResource incrementalResource(String name, ConfigResource.Type type) {
        return new IncrementalAlterConfigsRequestData.AlterConfigsResource()
            .setResourceName(name)
            .setResourceType(type.id())
            .setConfigs(new IncrementalAlterConfigsRequestData.AlterableConfigCollection(
                List.of(new IncrementalAlterConfigsRequestData.AlterableConfig()
                    .setName("foo")
                    .setValue("bar")
                    .setConfigOperation(OpType.SET.id())).iterator()));
    }

    private static AlterConfigsRequestData.AlterConfigsResource legacyResource(String name, ConfigResource.Type type) {
        return new AlterConfigsRequestData.AlterConfigsResource()
            .setResourceName(name)
            .setResourceType(type.id())
            .setConfigs(new AlterConfigsRequestData.AlterableConfigCollection(
                List.of(new AlterConfigsRequestData.AlterableConfig()
                    .setName("foo")
                    .setValue("bar")).iterator()));
    }

    private static IncrementalAlterConfigsRequestData incrementalRequest(IncrementalAlterConfigsRequestData.AlterConfigsResource... resources) {
        return new IncrementalAlterConfigsRequestData()
            .setValidateOnly(true)
            .setResources(new IncrementalAlterConfigsRequestData.AlterConfigsResourceCollection(List.of(resources).iterator()));
    }

    private static AlterConfigsRequestData legacyRequest(AlterConfigsRequestData.AlterConfigsResource... resources) {
        return new AlterConfigsRequestData()
            .setValidateOnly(true)
            .setResources(new AlterConfigsRequestData.AlterConfigsResourceCollection(List.of(resources).iterator()));
    }

    private static IncrementalAlterConfigsResponseData.AlterConfigsResourceResponse incrementalResponse(String name, ConfigResource.Type type, ApiError error) {
        return new IncrementalAlterConfigsResponseData.AlterConfigsResourceResponse()
            .setResourceName(name)
            .setResourceType(type.id())
            .setErrorCode(error.error().code())
            .setErrorMessage(error.message());
    }

    private static AlterConfigsResponseData.AlterConfigsResourceResponse legacyResponse(String name, ConfigResource.Type type, ApiError error) {
        return new AlterConfigsResponseData.AlterConfigsResourceResponse()
            .setResourceName(name)
            .setResourceType(type.id())
            .setErrorCode(error.error().code())
            .setErrorMessage(error.message());
    }

    @Test
    public void testCopyWithoutPreprocessedForIncremental() {
        IncrementalAlterConfigsRequestData.AlterConfigsResource broker0 = incrementalResource("0", BROKER);
        IncrementalAlterConfigsRequestData.AlterConfigsResource topicA = incrementalResource("a", TOPIC);
        IncrementalAlterConfigsRequestData request = incrementalRequest(broker0, topicA);

        IdentityHashMap<IncrementalAlterConfigsRequestData.AlterConfigsResource, ApiError> processed1 = new IdentityHashMap<>();
        processed1.put(broker0, ApiError.NONE);
        assertEquals(incrementalRequest(topicA.duplicate()),
            ConfigAdminManager.copyWithoutPreprocessed(request, processed1));

        IdentityHashMap<IncrementalAlterConfigsRequestData.AlterConfigsResource, ApiError> processed2 = new IdentityHashMap<>();
        assertEquals(incrementalRequest(broker0.duplicate(), topicA.duplicate()),
            ConfigAdminManager.copyWithoutPreprocessed(request, processed2));

        IdentityHashMap<IncrementalAlterConfigsRequestData.AlterConfigsResource, ApiError> processed3 = new IdentityHashMap<>();
        processed3.put(broker0, ApiError.NONE);
        processed3.put(topicA, ApiError.NONE);
        assertEquals(incrementalRequest(),
            ConfigAdminManager.copyWithoutPreprocessed(request, processed3));
    }

    @Test
    public void testCopyWithoutPreprocessedForLegacy() {
        AlterConfigsRequestData.AlterConfigsResource broker0 = legacyResource("0", BROKER);
        AlterConfigsRequestData.AlterConfigsResource topicA = legacyResource("a", TOPIC);
        AlterConfigsRequestData request = legacyRequest(broker0, topicA);

        IdentityHashMap<AlterConfigsRequestData.AlterConfigsResource, ApiError> processed1 = new IdentityHashMap<>();
        processed1.put(broker0, ApiError.NONE);
        assertEquals(legacyRequest(topicA.duplicate()),
            ConfigAdminManager.copyWithoutPreprocessed(request, processed1));

        IdentityHashMap<AlterConfigsRequestData.AlterConfigsResource, ApiError> processed2 = new IdentityHashMap<>();
        assertEquals(legacyRequest(broker0.duplicate(), topicA.duplicate()),
            ConfigAdminManager.copyWithoutPreprocessed(request, processed2));

        IdentityHashMap<AlterConfigsRequestData.AlterConfigsResource, ApiError> processed3 = new IdentityHashMap<>();
        processed3.put(broker0, ApiError.NONE);
        processed3.put(topicA, ApiError.NONE);
        assertEquals(legacyRequest(),
            ConfigAdminManager.copyWithoutPreprocessed(request, processed3));
    }

    @Test
    public void testReassembleIncrementalResponse() {
        IncrementalAlterConfigsRequestData.AlterConfigsResource broker0 = incrementalResource("0", BROKER);
        IncrementalAlterConfigsRequestData.AlterConfigsResource topicA = incrementalResource("a", TOPIC);
        IncrementalAlterConfigsRequestData original = incrementalRequest(broker0, topicA);

        IdentityHashMap<IncrementalAlterConfigsRequestData.AlterConfigsResource, ApiError> preprocessed1 = new IdentityHashMap<>();
        preprocessed1.put(broker0, INVALID_REQUEST_ERROR);
        IncrementalAlterConfigsResponseData persistentResponses1 = new IncrementalAlterConfigsResponseData().setResponses(List.of(
            incrementalResponse("a", TOPIC, new ApiError(NONE, null))));
        assertEquals(new IncrementalAlterConfigsResponseData().setResponses(List.of(
                incrementalResponse("0", BROKER, INVALID_REQUEST_ERROR),
                incrementalResponse("a", TOPIC, new ApiError(NONE, null)))),
            ConfigAdminManager.reassembleIncrementalResponse(original, preprocessed1, persistentResponses1));

        IdentityHashMap<IncrementalAlterConfigsRequestData.AlterConfigsResource, ApiError> preprocessed2 = new IdentityHashMap<>();
        IncrementalAlterConfigsResponseData persistentResponses2 = new IncrementalAlterConfigsResponseData().setResponses(List.of(
            incrementalResponse("0", BROKER, new ApiError(NONE, null)),
            incrementalResponse("a", TOPIC, new ApiError(NONE, null))));
        assertEquals(new IncrementalAlterConfigsResponseData().setResponses(List.of(
                incrementalResponse("0", BROKER, new ApiError(NONE, null)),
                incrementalResponse("a", TOPIC, new ApiError(NONE, null)))),
            ConfigAdminManager.reassembleIncrementalResponse(original, preprocessed2, persistentResponses2));
    }

    @Test
    public void testReassembleLegacyResponse() {
        AlterConfigsRequestData.AlterConfigsResource broker0 = legacyResource("0", BROKER);
        AlterConfigsRequestData.AlterConfigsResource topicA = legacyResource("a", TOPIC);
        AlterConfigsRequestData original = legacyRequest(broker0, topicA);

        IdentityHashMap<AlterConfigsRequestData.AlterConfigsResource, ApiError> preprocessed1 = new IdentityHashMap<>();
        preprocessed1.put(broker0, INVALID_REQUEST_ERROR);
        AlterConfigsResponseData persistentResponses1 = new AlterConfigsResponseData().setResponses(List.of(
            legacyResponse("a", TOPIC, new ApiError(NONE, null))));
        assertEquals(new AlterConfigsResponseData().setResponses(List.of(
                legacyResponse("0", BROKER, INVALID_REQUEST_ERROR),
                legacyResponse("a", TOPIC, new ApiError(NONE, null)))),
            ConfigAdminManager.reassembleLegacyResponse(original, preprocessed1, persistentResponses1));

        IdentityHashMap<AlterConfigsRequestData.AlterConfigsResource, ApiError> preprocessed2 = new IdentityHashMap<>();
        AlterConfigsResponseData persistentResponses2 = new AlterConfigsResponseData().setResponses(List.of(
            legacyResponse("0", BROKER, new ApiError(NONE, null)),
            legacyResponse("a", TOPIC, new ApiError(NONE, null))));
        assertEquals(new AlterConfigsResponseData().setResponses(List.of(
                legacyResponse("0", BROKER, new ApiError(NONE, null)),
                legacyResponse("a", TOPIC, new ApiError(NONE, null)))),
            ConfigAdminManager.reassembleLegacyResponse(original, preprocessed2, persistentResponses2));
    }

    @Test
    public void testReassembleResponseWithMissingControllerResult() {
        IncrementalAlterConfigsRequestData incremental = incrementalRequest(incrementalResource("a", TOPIC));
        assertEquals(new IncrementalAlterConfigsResponseData().setResponses(List.of(
                incrementalResponse("a", TOPIC, new ApiError(UNKNOWN_SERVER_ERROR)))),
            ConfigAdminManager.reassembleIncrementalResponse(incremental, new IdentityHashMap<>(), new IncrementalAlterConfigsResponseData()));

        AlterConfigsRequestData legacy = legacyRequest(legacyResource("a", TOPIC));
        assertEquals(new AlterConfigsResponseData().setResponses(List.of(
                legacyResponse("a", TOPIC, new ApiError(UNKNOWN_SERVER_ERROR)))),
            ConfigAdminManager.reassembleLegacyResponse(legacy, new IdentityHashMap<>(), new AlterConfigsResponseData()));
    }

    @Test
    public void testContainsDuplicates() {
        assertFalse(ConfigAdminManager.containsDuplicates(List.of()));
        assertFalse(ConfigAdminManager.containsDuplicates(List.of("foo")));
        assertTrue(ConfigAdminManager.containsDuplicates(List.of("foo", "foo")));
        assertFalse(ConfigAdminManager.containsDuplicates(List.of("foo", "bar", "baz")));
        assertTrue(ConfigAdminManager.containsDuplicates(List.of("foo", "bar", "baz", "foo")));
    }

    @Test
    public void testToLoggableProps() {
        Properties props = new Properties();
        props.setProperty(SslConfigs.SSL_KEYSTORE_PASSWORD_CONFIG, "secret");
        props.setProperty(ServerConfigs.MESSAGE_MAX_BYTES_CONFIG, "1000");
        assertEquals(
            Map.of(SslConfigs.SSL_KEYSTORE_PASSWORD_CONFIG, Password.HIDDEN, ServerConfigs.MESSAGE_MAX_BYTES_CONFIG, "1000"),
            ConfigAdminManager.toLoggableProps(new ConfigResource(BROKER, "0"), props));
    }

    @Test
    public void testPrepareIncrementalConfigsWithNonExistentKey() {
        Properties configProps = new Properties();
        Map<String, ConfigKey> configKeys = Map.of();

        AlterConfigOp appendOp = new AlterConfigOp(new ConfigEntry("non.existent.key", "value"), OpType.APPEND);
        assertEquals("Unknown config name: non.existent.key",
            assertThrows(InvalidConfigurationException.class,
                () -> ConfigAdminManager.prepareIncrementalConfigs(List.of(appendOp), configProps, configKeys)).getMessage());

        AlterConfigOp subtractOp = new AlterConfigOp(new ConfigEntry("non.existent.key", "value"), OpType.SUBTRACT);
        assertEquals("Unknown config name: non.existent.key",
            assertThrows(InvalidConfigurationException.class,
                () -> ConfigAdminManager.prepareIncrementalConfigs(List.of(subtractOp), configProps, configKeys)).getMessage());
    }

    @Test
    public void testPrepareIncrementalConfigs() {
        Map<String, ConfigKey> configKeys = new ConfigDef()
            .define("list", ConfigDef.Type.LIST, "a,b", ConfigDef.Importance.LOW, "")
            .define("other.list", ConfigDef.Type.LIST, "a,b", ConfigDef.Importance.LOW, "")
            .define("string", ConfigDef.Type.STRING, "x", ConfigDef.Importance.LOW, "")
            .configKeys();
        Properties configProps = new Properties();
        configProps.setProperty("to.delete", "value");
        configProps.setProperty("other.list", "c,d,e");

        ConfigAdminManager.prepareIncrementalConfigs(List.of(
            new AlterConfigOp(new ConfigEntry("string", "y"), OpType.SET),
            new AlterConfigOp(new ConfigEntry("to.delete", null), OpType.DELETE),
            // No value set, so the operations apply to the default value
            new AlterConfigOp(new ConfigEntry("list", "b,c"), OpType.APPEND),
            new AlterConfigOp(new ConfigEntry("list", "a"), OpType.SUBTRACT),
            new AlterConfigOp(new ConfigEntry("other.list", "d,f"), OpType.SUBTRACT),
            new AlterConfigOp(new ConfigEntry("other.list", "e,g"), OpType.APPEND)
        ), configProps, configKeys);

        Properties expected = new Properties();
        expected.setProperty("string", "y");
        expected.setProperty("list", "b,c");
        expected.setProperty("other.list", "c,e,g");
        assertEquals(expected, configProps);

        assertEquals("Config value append is not allowed for config key: string",
            assertThrows(InvalidConfigurationException.class,
                () -> ConfigAdminManager.prepareIncrementalConfigs(
                    List.of(new AlterConfigOp(new ConfigEntry("string", "z"), OpType.APPEND)), configProps, configKeys)).getMessage());
        assertEquals("Config value subtract is not allowed for config key: string",
            assertThrows(InvalidConfigurationException.class,
                () -> ConfigAdminManager.prepareIncrementalConfigs(
                    List.of(new AlterConfigOp(new ConfigEntry("string", "z"), OpType.SUBTRACT)), configProps, configKeys)).getMessage());
    }
}
