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
package org.apache.kafka.common.requests;

import org.apache.kafka.common.errors.UnsupportedVersionException;
import org.apache.kafka.common.message.CreateClusterMirrorRequestData;
import org.apache.kafka.common.message.CreateClusterMirrorResponseData;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.Errors;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CreateClusterMirrorRequestTest {
    private static CreateClusterMirrorRequestData requestData() {
        return new CreateClusterMirrorRequestData()
            .setMirrorName("mirror-a")
            .setConfig(List.of(
                new CreateClusterMirrorRequestData.ClusterMirrorConfig()
                    .setName("bootstrap.servers").setValue("source:9092"),
                new CreateClusterMirrorRequestData.ClusterMirrorConfig()
                    .setName("sasl.jaas.config").setValue("secret"),
                new CreateClusterMirrorRequestData.ClusterMirrorConfig()
                    .setName("source.cluster.id").setValue(null)))
            .setTimeoutMs(30_000);
    }

    @Test
    void testUnstableForwardableApi() {
        assertTrue(ApiKeys.CREATE_CLUSTER_MIRROR.forwardable);
        assertTrue(ApiKeys.brokerApis().contains(ApiKeys.CREATE_CLUSTER_MIRROR));
        assertTrue(ApiKeys.controllerApis().contains(ApiKeys.CREATE_CLUSTER_MIRROR));
        assertEquals(-1, ApiKeys.CREATE_CLUSTER_MIRROR.latestVersion(false));
        assertEquals(0, ApiKeys.CREATE_CLUSTER_MIRROR.latestVersion(true));
        assertThrows(UnsupportedVersionException.class,
            () -> new CreateClusterMirrorRequest.Builder(new CreateClusterMirrorRequestData()).build());
    }

    @Test
    void testRequestRoundTrip() {
        CreateClusterMirrorRequest request = new CreateClusterMirrorRequest.Builder(requestData(), true).build();
        AbstractRequest parsed = AbstractRequest.parseRequest(request.apiKey(), request.version(), request.serialize()).request;
        assertEquals(requestData(), parsed.data());
    }

    @Test
    void testToStringRedactsConfigValues() {
        CreateClusterMirrorRequestData data = requestData();
        CreateClusterMirrorRequest.Builder builder = new CreateClusterMirrorRequest.Builder(data, true);
        for (String string : List.of(builder.toString(), builder.build().toString())) {
            assertTrue(string.contains("mirror-a"), string);
            assertTrue(string.contains("sasl.jaas.config"), string);
            assertFalse(string.contains("secret"), string);
        }
        // Redaction must not alter the data that is sent.
        assertEquals(requestData(), data);
    }

    @ParameterizedTest
    @EnumSource(value = Errors.class, names = {"UNSUPPORTED_VERSION", "INVALID_MIRROR", "CLUSTER_MIRROR_AUTHORIZATION_FAILED"})
    void testErrorResponse(Errors error) {
        CreateClusterMirrorRequest request = new CreateClusterMirrorRequest.Builder(requestData(), true).build();
        CreateClusterMirrorResponse response = request.getErrorResponse(25, error.exception("Request error"));
        assertEquals(error.code(), response.data().errorCode());
        assertEquals("Request error", response.data().errorMessage());
        assertEquals(25, response.throttleTimeMs());
        assertEquals(Map.of(error, 1), response.errorCounts());
    }

    @Test
    void testResponseRoundTrip() {
        CreateClusterMirrorResponseData data = new CreateClusterMirrorResponseData()
            .setErrorCode(Errors.CLUSTER_MIRROR_ALREADY_EXISTS.code())
            .setErrorMessage("Already exists");
        CreateClusterMirrorResponse response = new CreateClusterMirrorResponse(data);
        response.maybeSetThrottleTimeMs(25);
        assertTrue(response.shouldClientThrottle((short) 0));
        CreateClusterMirrorResponse parsed = CreateClusterMirrorResponse.parse(
            response.serialize((short) 0), (short) 0);
        assertEquals(data, parsed.data());
        assertEquals(25, parsed.throttleTimeMs());
    }
}
