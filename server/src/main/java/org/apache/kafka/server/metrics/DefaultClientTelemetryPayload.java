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
import org.apache.kafka.common.requests.PushTelemetryRequest;
import org.apache.kafka.server.telemetry.ClientTelemetryPayload;

import java.nio.ByteBuffer;

/**
 * Implements the {@code ClientTelemetryPayload} interface for the metrics payload sent by the client.
 */
public class DefaultClientTelemetryPayload implements ClientTelemetryPayload {

    private final Uuid clientInstanceId;
    private final boolean isClientTerminating;
    private final String metricsContentType;
    private final ByteBuffer metricsData;

    DefaultClientTelemetryPayload(PushTelemetryRequest request, Uuid clientInstanceId, int maxDecompressedBytes) {
        // Resolved by the broker: from the request body in v0, from the request header in v1 (KIP-1313).
        this.clientInstanceId = clientInstanceId;
        this.isClientTerminating = request.data().terminating();
        this.metricsContentType = request.metricsContentType();
        this.metricsData = request.metricsData(maxDecompressedBytes);
    }

    private DefaultClientTelemetryPayload(Uuid clientInstanceId, boolean isClientTerminating, String metricsContentType, ByteBuffer metricsData) {
        this.clientInstanceId = clientInstanceId;
        this.isClientTerminating = isClientTerminating;
        this.metricsContentType = metricsContentType;
        this.metricsData = metricsData;
    }

    /**
     * Returns a payload which shares the metrics content with this payload, but has its own position and limit.
     * It lets every receiver/exporter read the metrics from the beginning, regardless of how much the others
     * have read.
     */
    DefaultClientTelemetryPayload duplicate() {
        return new DefaultClientTelemetryPayload(clientInstanceId, isClientTerminating, metricsContentType, metricsData.duplicate());
    }

    @Override
    public Uuid clientInstanceId() {
        return this.clientInstanceId;
    }

    @Override
    public boolean isTerminating() {
        return isClientTerminating;
    }

    @Override
    public String contentType() {
        return metricsContentType;
    }

    @Override
    public ByteBuffer data() {
        return metricsData;
    }
}
