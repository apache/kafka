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

package org.apache.kafka.server.telemetry;

import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.annotation.InterfaceAudience;
import org.apache.kafka.common.network.ClientInformation;
import org.apache.kafka.server.authorizer.AuthorizableRequestContext;

import java.util.Optional;

/**
 * {@code ClientTelemetryContext} provides context information for client telemetry requests,
 * including the push interval.
 */
@InterfaceAudience.Public
public interface ClientTelemetryContext {

    /**
     * Returns the interval at which the client pushes telemetry metrics to the broker.
     * This is the interval from the subscription.
     * <p>
     * Note that for the initial metric push and pushes following a subscription update
     * or error, a jitter (between 0.5x and 1.5x of this interval) is applied to avoid
     * multiple clients sending requests simultaneously.
     * <p>
     * This value can be used by metrics exporters to determine when metrics should be
     * considered stale or expired.
     *
     * @return the push interval in milliseconds from the subscription
     */
    int pushIntervalMs();

    /**
     * Returns the authorization context for the client request.
     *
     * @return the client request context for the corresponding {@code PushTelemetryRequest} API call
     */
    AuthorizableRequestContext authorizableRequestContext();

    /**
     * Returns the client ID for the client request.
     *
     * @return the client ID for the corresponding {@code PushTelemetryRequest} API call
     */
    default String clientId() {
        return authorizableRequestContext().clientId();
    }

    /**
     * Returns the client instance ID for the client request.
     *
     * @return the client instance ID for the corresponding {@code PushTelemetryRequest} API call
     */
    default Uuid clientInstanceId() {
        return Uuid.ZERO_UUID;
    }

    /**
     * Returns the client software name for the client request, or "unknown" if not known.
     *
     * @return the client software name for the corresponding {@code PushTelemetryRequest} API call
     */
    default String clientSoftwareName() {
        return ClientInformation.UNKNOWN_NAME_OR_VERSION;
    }

    /**
     * Returns the client software version for the client request, or "unknown" if not known.
     *
     * @return the client software version for the corresponding {@code PushTelemetryRequest} API call
     */
    default String clientSoftwareVersion() {
        return ClientInformation.UNKNOWN_NAME_OR_VERSION;
    }

    /**
     * Returns the client framework name for the client request, if known.
     *
     * @return the client framework name for the corresponding {@code PushTelemetryRequest} API call
     */
    default Optional<String> clientFrameworkName() {
        return Optional.empty();
    }

    /**
     * Returns the client framework version for the client request, if known.
     *
     * @return the client framework version for the corresponding {@code PushTelemetryRequest} API call
     */
    default Optional<String> clientFrameworkVersion() {
        return Optional.empty();
    }

    /**
     * Returns the client framework ID for the client request, if known.
     *
     * @return the client framework ID for the corresponding {@code PushTelemetryRequest} API call
     */
    default Optional<String> clientFrameworkId() {
        return Optional.empty();
    }

    /**
     * Returns the client connection's source address for the client request.
     *
     * @return the client connection's source address for the corresponding {@code PushTelemetryRequest} API call
     */
    default String clientSourceAddress() {
        return authorizableRequestContext().clientAddress().getHostAddress();
    }

    /**
     * Returns the client connection's source port for the client request.
     *
     * @return the client connection's source port for the corresponding {@code PushTelemetryRequest} API call
     */
    default int clientSourcePort() {
        return 0;
    }

    /**
     * Returns the receiving broker's node ID for the client request.
     *
     * @return the receiving broker's node ID for the corresponding {@code PushTelemetryRequest} API call
     */
    default int nodeId() {
        return -1;
    }
}
