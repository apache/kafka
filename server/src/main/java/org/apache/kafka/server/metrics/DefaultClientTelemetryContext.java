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
package org.apache.kafka.server.metrics;

import org.apache.kafka.common.Uuid;
import org.apache.kafka.server.authorizer.AuthorizableRequestContext;
import org.apache.kafka.server.telemetry.ClientTelemetryContext;

import java.util.Optional;

/**
 * Default implementation of {@link ClientTelemetryContext}.
 */
public record DefaultClientTelemetryContext(int pushIntervalMs,
                                            AuthorizableRequestContext authorizableRequestContext,
                                            String clientId,
                                            Uuid clientInstanceId,
                                            String clientSoftwareName,
                                            String clientSoftwareVersion,
                                            Optional<String> clientFrameworkName,
                                            Optional<String> clientFrameworkVersion,
                                            Optional<String> clientFrameworkId,
                                            String clientSourceAddress,
                                            int clientSourcePort,
                                            int nodeId) implements ClientTelemetryContext {

}
