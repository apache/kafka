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

import org.apache.kafka.common.message.ApiVersionsRequestData;
import org.apache.kafka.common.message.ApiVersionsResponseData;
import org.apache.kafka.common.message.ApiVersionsResponseData.ApiVersionCollection;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.protocol.Readable;
import org.apache.kafka.common.utils.internals.AppInfoParser;

import java.util.regex.Pattern;

public class ApiVersionsRequest extends AbstractRequest {

    /**
     * The version used by the ApiVersions handshake when the client and the broker do not agree on a version:
     * <ul>
     *     <li>The broker treats an ApiVersionsRequest with an unsupported version as a request of this version
     *     and responds with this version.</li>
     *     <li>The client falls back to parsing the ApiVersionsResponse with this version if it can't parse it
     *     with the version of the original request.</li>
     *     <li>The client retries with this version if the broker returns UNSUPPORTED_VERSION without its
     *     supported ApiVersions versions.</li>
     * </ul>
     * Both clients and brokers rely on this version to discover each other's capabilities, so it must never be removed.
     */
    public static final short FALLBACK_VERSION = 0;

    public static class Builder extends AbstractRequest.Builder<ApiVersionsRequest> {
        private static final String DEFAULT_CLIENT_SOFTWARE_NAME = "apache-kafka-java";

        private static final ApiVersionsRequestData DEFAULT_DATA = new ApiVersionsRequestData()
            .setClientSoftwareName(DEFAULT_CLIENT_SOFTWARE_NAME)
            .setClientSoftwareVersion(AppInfoParser.getVersion());

        private final ApiVersionsRequestData data;

        public Builder() {
            this(DEFAULT_DATA,
                ApiKeys.API_VERSIONS.oldestVersion(),
                ApiKeys.API_VERSIONS.latestVersion());
        }

        public Builder(short version) {
            this(DEFAULT_DATA, version, version);
        }

        public Builder(
            ApiVersionsRequestData data,
            short oldestAllowedVersion,
            short latestAllowedVersion
        ) {
            super(ApiKeys.API_VERSIONS, oldestAllowedVersion, latestAllowedVersion);
            this.data = data.duplicate();
        }

        public void setClientFrameworkName(String clientFrameworkName) {
            this.data.setClientFrameworkName(clientFrameworkName);
        }

        public void setClientFrameworkVersion(String clientFrameworkVersion) {
            this.data.setClientFrameworkVersion(clientFrameworkVersion);
        }

        public void setClientFrameworkId(String clientFrameworkId) {
            this.data.setClientFrameworkId(clientFrameworkId);
        }

        public void setClusterId(String clusterId) {
            this.data.setClusterId(clusterId);
        }

        public void setNodeId(int nodeId) {
            this.data.setNodeId(nodeId);
        }

        @Override
        public ApiVersionsRequest build(short version) {
            return new ApiVersionsRequest(data, version);
        }

        @Override
        public String toString() {
            return data.toString();
        }
    }

    private static final Pattern SOFTWARE_NAME_VERSION_PATTERN = Pattern.compile("[a-zA-Z0-9](?:[a-zA-Z0-9\\-.]*[a-zA-Z0-9])?");
    private static final Pattern FRAMEWORK_NAME_VERSION_ID_PATTERN = SOFTWARE_NAME_VERSION_PATTERN;
    public static final int MAX_FRAMEWORK_NAME_VERSION_ID_LENGTH = 249;

    private final Short unsupportedRequestVersion;

    private final boolean enableUnstableLastVersion;

    private final ApiVersionsRequestData data;

    public ApiVersionsRequest(ApiVersionsRequestData data, short version) {
        this(data, version, null, true);
    }

    /**
     * @param data                      the request data
     * @param version                   the version of the request, which is 0 if the version sent by the client
     *                                  is not supported
     * @param unsupportedRequestVersion the unsupported version sent by the client, or null if the version sent
     *                                  by the client is supported
     * @param enableUnstableLastVersion whether an unstable last version is included in the range of supported
     *                                  versions returned in an UNSUPPORTED_VERSION error response
     */
    public ApiVersionsRequest(ApiVersionsRequestData data, short version, Short unsupportedRequestVersion,
                              boolean enableUnstableLastVersion) {
        super(ApiKeys.API_VERSIONS, version);
        this.data = data;
        this.enableUnstableLastVersion = enableUnstableLastVersion;

        // Unlike other request types, the broker handles ApiVersion requests with higher versions than
        // supported. It does so by treating the request as if it were FALLBACK_VERSION and returns a response using
        // the FALLBACK_VERSION response schema. The reason for this is that the client does not yet know what versions
        // a broker supports when this request is sent, so instead of assuming the lowest supported version,
        // it can use the most recent version and only fallback to the old version when necessary.
        this.unsupportedRequestVersion = unsupportedRequestVersion;
    }

    public boolean hasUnsupportedRequestVersion() {
        return unsupportedRequestVersion != null;
    }

    public boolean isValid() {
        if (version() >= 6) {
            // All the client framework information is optional, but if specified, it must match the pattern and not exceed 249 characters.
            if (!isFrameworkInformationValid(data.clientFrameworkName())) {
                return false;
            }
            if (!isFrameworkInformationValid(data.clientFrameworkVersion())) {
                return false;
            }
            if (!isFrameworkInformationValid(data.clientFrameworkId())) {
                return false;
            }
        }

        if (version() >= 5) {
            // Either cluster ID and node ID are both specified, or neither is.
            if ((data.clusterId() == null && data.nodeId() != -1) || (data.clusterId() != null && data.nodeId() == -1)) {
                return false;
            }
        }

        if (version() >= 3) {
            return SOFTWARE_NAME_VERSION_PATTERN.matcher(data.clientSoftwareName()).matches() &&
                SOFTWARE_NAME_VERSION_PATTERN.matcher(data.clientSoftwareVersion()).matches();
        } else {
            return true;
        }
    }

    /**
     * Checks whether a client framework name, version or ID is valid. The client framework information is optional,
     * so null is valid. This is used by the broker to validate the request and by the clients to validate their
     * configuration so that invalid configuration fails before a connection is attempted.
     */
    public static boolean isFrameworkInformationValid(String frameworkInfo) {
        return frameworkInfo == null ||
            (frameworkInfo.length() <= MAX_FRAMEWORK_NAME_VERSION_ID_LENGTH &&
                FRAMEWORK_NAME_VERSION_ID_PATTERN.matcher(frameworkInfo).matches());
    }

    @Override
    public ApiVersionsRequestData data() {
        return data;
    }

    @Override
    public ApiVersionsResponse getErrorResponse(int throttleTimeMs, Throwable e) {
        ApiVersionsResponseData data = new ApiVersionsResponseData()
            .setErrorCode(Errors.forException(e).code());

        if (version() >= 1) {
            data.setThrottleTimeMs(throttleTimeMs);
        }

        // Starting from Apache Kafka 2.4 (KIP-511), ApiKeys field is populated with the supported
        // versions of the ApiVersionsRequest when an UNSUPPORTED_VERSION error is returned.
        if (Errors.forException(e) == Errors.UNSUPPORTED_VERSION) {
            ApiVersionCollection apiKeys = new ApiVersionCollection();
            ApiKeys.API_VERSIONS.toApiVersion(enableUnstableLastVersion).ifPresent(apiKeys::add);
            data.setApiKeys(apiKeys);
        }

        return new ApiVersionsResponse(data);
    }

    public static ApiVersionsRequest parse(Readable readable, short version) {
        return new ApiVersionsRequest(new ApiVersionsRequestData(readable, version), version);
    }
}
