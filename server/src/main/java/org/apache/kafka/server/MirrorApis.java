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
package org.apache.kafka.server;

import org.apache.kafka.common.acl.AclOperation;
import org.apache.kafka.common.errors.ClusterMirrorAuthorizationException;
import org.apache.kafka.common.errors.InvalidRequestException;
import org.apache.kafka.common.errors.UnsupportedVersionException;
import org.apache.kafka.common.requests.ApiError;
import org.apache.kafka.common.utils.internals.LogContext;
import org.apache.kafka.network.Request;
import org.apache.kafka.server.common.FinalizedFeatures;
import org.apache.kafka.server.common.MirrorVersion;

import org.slf4j.Logger;

import java.util.Collection;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.function.Supplier;

import static org.apache.kafka.common.protocol.Errors.UNSUPPORTED_VERSION;
import static org.apache.kafka.common.resource.ResourceType.CLUSTER_MIRROR;
import static org.apache.kafka.common.resource.ResourceType.TOPIC;

/**
 * Setup shared by the cluster mirroring requests of KIP-1279: the {@code mirror.version} feature
 * check, authorization on the mirror itself, and authorization of the topics a request names.
 *
 * <p>The handlers stay in {@code KafkaApis} and {@code ControllerApis} and call in here, the way
 * the share group requests call into their coordinators. A broker checks {@link #disabledError}
 * and forwards the request when mirroring is on; the controller calls
 * {@link #authorizeMirrorRequest} and then {@link #authorizedTopics} to decide which of the named
 * topics the caller may change.
 */
public class MirrorApis {
    static final ApiError MIRRORING_DISABLED =
        new ApiError(UNSUPPORTED_VERSION, "Cluster Mirroring requires mirror.version >= 1.");

    private final Logger log;
    private final AuthHelper authHelper;
    private final Supplier<FinalizedFeatures> finalizedFeatures;

    public MirrorApis(AuthHelper authHelper,
                      Supplier<FinalizedFeatures> finalizedFeatures,
                      ProcessRole role,
                      int nodeId) {
        this.log = new LogContext("[MirrorApis role=" + role + " nodeId=" + nodeId + "] ").logger(MirrorApis.class);
        this.authHelper = authHelper;
        this.finalizedFeatures = finalizedFeatures;
    }

    /**
     * The error to return when mirroring is disabled, or empty when it is enabled. A broker checks
     * this before forwarding, and the controller checks it again in {@link #authorizeMirrorRequest}.
     */
    public Optional<ApiError> disabledError(Request request) {
        if (MirrorVersion.isEnabled(finalizedFeatures.get().finalizedFeatures())) {
            return Optional.empty();
        }
        log.warn("Cluster Mirroring is disabled (mirror.version=0), rejecting {}", request.header().apiKey());
        return Optional.of(MIRRORING_DISABLED);
    }

    /**
     * Checks that the caller may perform the given operation on the named mirror, that mirroring
     * is enabled, and that a broker forwarded the request. Brokers resolve topic patterns into
     * topic names before forwarding, so a request arriving straight at the controller has not been
     * through that resolution.
     *
     * @throws ClusterMirrorAuthorizationException if the caller lacks the operation on the mirror.
     * @throws UnsupportedVersionException if mirroring is disabled.
     * @throws InvalidRequestException if the request was sent straight to the controller.
     */
    public void authorizeMirrorRequest(Request request, AclOperation operation, String mirrorName) {
        if (!authHelper.authorize(request.context(), operation, CLUSTER_MIRROR, mirrorName)) {
            throw new ClusterMirrorAuthorizationException(
                "Request " + request + " needs " + operation + " permission on ClusterMirror:" + mirrorName + ".");
        }
        disabledError(request).ifPresent(error -> {
            throw error.exception();
        });
        if (!request.isForwarded()) {
            throw new InvalidRequestException("This request must be sent to a broker, not directly to the controller.");
        }
    }

    public <T> Set<String> authorizedTopics(Request request,
                                            AclOperation operation,
                                            Collection<T> topics,
                                            Function<T, String> topicName) {
        return authHelper.filterByAuthorized(request.context(), operation, TOPIC, topics, topicName);
    }
}
