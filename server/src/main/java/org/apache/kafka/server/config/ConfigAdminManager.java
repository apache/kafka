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
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigDef.ConfigKey;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.errors.InvalidConfigurationException;
import org.apache.kafka.common.message.AlterConfigsRequestData;
import org.apache.kafka.common.message.AlterConfigsResponseData;
import org.apache.kafka.common.message.IncrementalAlterConfigsRequestData;
import org.apache.kafka.common.message.IncrementalAlterConfigsResponseData;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.requests.ApiError;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;

/**
 * Static helpers used when handling the alterConfigs and incrementalAlterConfigs RPCs.
 */
public class ConfigAdminManager {

    private static final Logger LOG = LoggerFactory.getLogger(ConfigAdminManager.class);

    private record ResourceKey(String name, byte type) { }

    /**
     * Copy the incremental configs request data without any already-processed elements.
     *
     * @param request   The input request. Will not be modified.
     * @param processed A map containing the resources that have already been processed.
     * @return          A new request object.
     */
    public static IncrementalAlterConfigsRequestData copyWithoutPreprocessed(
        IncrementalAlterConfigsRequestData request,
        IdentityHashMap<IncrementalAlterConfigsRequestData.AlterConfigsResource, ApiError> processed
    ) {
        IncrementalAlterConfigsRequestData copy = new IncrementalAlterConfigsRequestData()
            .setValidateOnly(request.validateOnly());
        request.resources().forEach(resource -> {
            if (!processed.containsKey(resource)) {
                copy.resources().mustAdd(resource.duplicate());
            }
        });
        return copy;
    }

    /**
     * Copy the legacy alter configs request data without any already-processed elements.
     *
     * @param request   The input request. Will not be modified.
     * @param processed A map containing the resources that have already been processed.
     * @return          A new request object.
     */
    public static AlterConfigsRequestData copyWithoutPreprocessed(
        AlterConfigsRequestData request,
        IdentityHashMap<AlterConfigsRequestData.AlterConfigsResource, ApiError> processed
    ) {
        AlterConfigsRequestData copy = new AlterConfigsRequestData()
            .setValidateOnly(request.validateOnly());
        request.resources().forEach(resource -> {
            if (!processed.containsKey(resource)) {
                copy.resources().mustAdd(resource.duplicate());
            }
        });
        return copy;
    }

    /**
     * Build the response for an incremental alter configs request by combining the errors
     * from preprocessing with the results returned by the controller.
     *
     * @param original               The original request.
     * @param preprocessingResponses The resources handled during preprocessing.
     * @param persistentResponses    The response from the controller for the other resources.
     * @return                       A response with one entry per resource of the original request.
     */
    public static IncrementalAlterConfigsResponseData reassembleIncrementalResponse(
        IncrementalAlterConfigsRequestData original,
        IdentityHashMap<IncrementalAlterConfigsRequestData.AlterConfigsResource, ApiError> preprocessingResponses,
        IncrementalAlterConfigsResponseData persistentResponses
    ) {
        IncrementalAlterConfigsResponseData response = new IncrementalAlterConfigsResponseData();
        Map<ResourceKey, ApiError> responsesByResource = new HashMap<>();
        persistentResponses.responses().forEach(r ->
            responsesByResource.put(new ResourceKey(r.resourceName(), r.resourceType()),
                new ApiError(r.errorCode(), r.errorMessage())));
        original.resources().forEach(r -> {
            ApiError err = preprocessingResponses.get(r);
            if (err == null) {
                err = responsesByResource.get(new ResourceKey(r.resourceName(), r.resourceType()));
            }
            if (err == null) {
                LOG.error("The controller returned fewer results than we expected. No response found for {}.", r);
                err = new ApiError(Errors.UNKNOWN_SERVER_ERROR);
            }
            response.responses().add(new IncrementalAlterConfigsResponseData.AlterConfigsResourceResponse()
                .setResourceName(r.resourceName())
                .setResourceType(r.resourceType())
                .setErrorCode(err.error().code())
                .setErrorMessage(err.message()));
        });
        return response;
    }

    /**
     * Build the response for a legacy alter configs request by combining the errors
     * from preprocessing with the results returned by the controller.
     *
     * @param original               The original request.
     * @param preprocessingResponses The resources handled during preprocessing.
     * @param persistentResponses    The response from the controller for the other resources.
     * @return                       A response with one entry per resource of the original request.
     */
    public static AlterConfigsResponseData reassembleLegacyResponse(
        AlterConfigsRequestData original,
        IdentityHashMap<AlterConfigsRequestData.AlterConfigsResource, ApiError> preprocessingResponses,
        AlterConfigsResponseData persistentResponses
    ) {
        AlterConfigsResponseData response = new AlterConfigsResponseData();
        Map<ResourceKey, ApiError> responsesByResource = new HashMap<>();
        persistentResponses.responses().forEach(r ->
            responsesByResource.put(new ResourceKey(r.resourceName(), r.resourceType()),
                new ApiError(r.errorCode(), r.errorMessage())));
        original.resources().forEach(r -> {
            ApiError err = preprocessingResponses.get(r);
            if (err == null) {
                err = responsesByResource.get(new ResourceKey(r.resourceName(), r.resourceType()));
            }
            if (err == null) {
                LOG.error("The controller returned fewer results than we expected. No response found for {}.", r);
                err = new ApiError(Errors.UNKNOWN_SERVER_ERROR);
            }
            response.responses().add(new AlterConfigsResponseData.AlterConfigsResourceResponse()
                .setResourceName(r.resourceName())
                .setResourceType(r.resourceType())
                .setErrorCode(err.error().code())
                .setErrorMessage(err.message()));
        });
        return response;
    }

    public static <T> boolean containsDuplicates(Iterable<T> iterable) {
        Set<T> previous = new HashSet<>();
        for (T element : iterable) {
            if (!previous.add(element)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Convert the configuration properties for an object (broker, topic, etc.) to a
     * map. Sensitive configurations will be redacted, so that the output is suitable for
     * logging.
     *
     * @param resource      The configuration resource.
     * @param configProps   The configuration as a Properties object.
     * @return              A map containing all the configuration keys and values, as they
     *                      should be logged.
     */
    public static Map<String, String> toLoggableProps(ConfigResource resource, Properties configProps) {
        Map<String, String> loggableProps = new HashMap<>();
        configProps.forEach((key, value) -> {
            String name = (String) key;
            loggableProps.put(name, AbstractKafkaConfig.loggableValue(resource.type(), name, (String) value));
        });
        return loggableProps;
    }

    /**
     * Apply a series of incremental configuration operations to a set of resource properties.
     *
     * @param alterConfigOps  The incremental configuration operations to apply.
     * @param configProps     The resource properties. This will be modified by this function.
     * @param configKeys      Information about configuration key types.
     */
    public static void prepareIncrementalConfigs(
        List<AlterConfigOp> alterConfigOps,
        Properties configProps,
        Map<String, ConfigKey> configKeys
    ) {
        for (AlterConfigOp alterConfigOp : alterConfigOps) {
            String name = alterConfigOp.configEntry().name();
            String value = alterConfigOp.configEntry().value();
            switch (alterConfigOp.opType()) {
                case SET -> configProps.setProperty(name, value);
                case DELETE -> configProps.remove(name);
                case APPEND -> {
                    if (!isListType(name, configKeys))
                        throw new InvalidConfigurationException("Config value append is not allowed for config key: " + name);
                    String oldValue = currentOrDefaultValue(name, configProps, configKeys);
                    List<String> oldValueList = oldValue == null || oldValue.isEmpty()
                        ? List.of()
                        : List.of(oldValue.split(","));
                    List<String> newValueList = new ArrayList<>(oldValueList);
                    for (String appendingValue : value.split(",")) {
                        if (!oldValueList.contains(appendingValue)) {
                            newValueList.add(appendingValue);
                        }
                    }
                    configProps.setProperty(name, String.join(",", newValueList));
                }
                case SUBTRACT -> {
                    if (!isListType(name, configKeys))
                        throw new InvalidConfigurationException("Config value subtract is not allowed for config key: " + name);
                    String oldValue = currentOrDefaultValue(name, configProps, configKeys);
                    List<String> newValueList = new ArrayList<>(List.of((oldValue == null ? "" : oldValue).split(",")));
                    for (String subtractingValue : value.split(",")) {
                        newValueList.remove(subtractingValue);
                    }
                    configProps.setProperty(name, String.join(",", newValueList));
                }
            }
        }
    }

    private static boolean isListType(String configName, Map<String, ConfigKey> configKeys) {
        ConfigKey configKey = configKeys.get(configName);
        if (configKey == null) {
            throw new InvalidConfigurationException("Unknown config name: " + configName);
        }
        return configKey.type == ConfigDef.Type.LIST;
    }

    private static String currentOrDefaultValue(String configName, Properties configProps, Map<String, ConfigKey> configKeys) {
        String value = configProps.getProperty(configName);
        return value != null
            ? value
            : ConfigDef.convertToString(configKeys.get(configName).defaultValue, ConfigDef.Type.LIST);
    }
}
