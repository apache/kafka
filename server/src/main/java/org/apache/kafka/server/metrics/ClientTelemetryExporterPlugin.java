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
import org.apache.kafka.common.network.ClientInformation;
import org.apache.kafka.common.requests.PushTelemetryRequest;
import org.apache.kafka.common.requests.RequestContext;
import org.apache.kafka.common.utils.Time;
import org.apache.kafka.server.telemetry.ClientTelemetryExporter;
import org.apache.kafka.server.telemetry.ClientTelemetryReceiver;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Plugin to register client telemetry receivers/exporters and export metrics. This class is used by the Kafka
 * server to export client metrics to the registered receivers and exporters, supporting both the deprecated
 * {@link ClientTelemetryReceiver} and the new {@link ClientTelemetryExporter} interfaces.
 */
@SuppressWarnings({"overloads", "removal"})
public class ClientTelemetryExporterPlugin {

    private final int nodeId;
    private static final Logger log = LoggerFactory.getLogger(ClientTelemetryExporterPlugin.class);
    // Visible for testing
    static final long EXPORT_ERROR_LOG_INTERVAL_MS = 5 * 60 * 1000; // 5 minutes

    private final Map<String, ClientTelemetryReceiver> receivers;
    private final Map<String, ClientTelemetryExporter> exporters;
    // The last time an export error has been logged for a receiver/exporter.
    private final Map<String, AtomicLong> lastExportErrorLogMs;
    private final Time time;

    public ClientTelemetryExporterPlugin(int nodeId, Time time) {
        this.nodeId = nodeId;
        this.receivers = new ConcurrentHashMap<>();
        this.exporters = new ConcurrentHashMap<>();
        this.lastExportErrorLogMs = new ConcurrentHashMap<>();
        this.time = time;
    }

    public boolean isEmpty() {
        return receivers.isEmpty() && exporters.isEmpty();
    }

    public void add(String name, ClientTelemetryReceiver receiver) {
        receivers.put(name, receiver);
    }

    public void add(String name, ClientTelemetryExporter exporter) {
        exporters.put(name, exporter);
    }

    public void remove(String name) {
        receivers.remove(name);
        exporters.remove(name);
        lastExportErrorLogMs.remove(name);
    }

    public DefaultClientTelemetryPayload getPayload(PushTelemetryRequest request, Uuid clientInstanceId, int maxDecompressedBytes) {
        return new DefaultClientTelemetryPayload(request, clientInstanceId, maxDecompressedBytes);
    }

    /**
     * Export the metrics to all the registered receivers and exporters. An exception thrown by a receiver/exporter
     * is not propagated: it is logged and the remaining receivers/exporters still get the metrics.
     *
     * @return the number of receivers/exporters which failed to export the metrics
     * @throws RuntimeException if the payload can't be built from the request, i.e. the metrics sent by the
     *                          client can't be decompressed or exceed {@code maxDecompressedBytes}
     */
    public int exportMetrics(RequestContext context, PushTelemetryRequest request, Uuid clientInstanceId, int pushIntervalMs, int maxDecompressedBytes) {
        DefaultClientTelemetryPayload payload = getPayload(request, clientInstanceId, maxDecompressedBytes);
        int failures = 0;

        // Export to deprecated receivers
        for (Map.Entry<String, ClientTelemetryReceiver> receiver : receivers.entrySet()) {
            try {
                receiver.getValue().exportMetrics(context, payload);
            } catch (Throwable exception) {
                failures++;
                logExportError("receiver", receiver.getKey(), clientInstanceId, exception);
            }
        }

        // Export to new exporters with push interval context
        if (!exporters.isEmpty()) {
            ClientInformation clientInformation = context.clientInformation;
            if (clientInformation == null) {
                clientInformation = ClientInformation.EMPTY;
            }
            DefaultClientTelemetryContext telemetryContext = new DefaultClientTelemetryContext(pushIntervalMs,
                context,
                context.clientId(),
                clientInstanceId,
                clientInformation.softwareName(),
                clientInformation.softwareVersion(),
                clientInformation.frameworkName(),
                clientInformation.frameworkVersion(),
                clientInformation.frameworkId(),
                context.clientAddress.getHostAddress(),
                context.clientPort.orElse(0),
                nodeId);
            for (Map.Entry<String, ClientTelemetryExporter> exporter : exporters.entrySet()) {
                try {
                    exporter.getValue().exportMetrics(telemetryContext, payload);
                } catch (Throwable exception) {
                    failures++;
                    logExportError("exporter", exporter.getKey(), clientInstanceId, exception);
                }
            }
        }
        return failures;
    }

    /**
     * A receiver/exporter which keeps failing does so for every push of every client instance, as the client
     * is not told to stop pushing. Hence, the error is logged only once every EXPORT_ERROR_LOG_INTERVAL_MS per
     * receiver/exporter to avoid flooding the logs. The plugin-error metric gives the number of failures.
     */
    private void logExportError(String type, String name, Uuid clientInstanceId, Throwable exception) {
        AtomicLong lastErrorLogMs = lastExportErrorLogMs.computeIfAbsent(name, k -> new AtomicLong(0));
        long lastErrorMs = lastErrorLogMs.get();
        long nowMs = time.milliseconds();
        if (nowMs - lastErrorMs > EXPORT_ERROR_LOG_INTERVAL_MS && lastErrorLogMs.compareAndSet(lastErrorMs, nowMs)) {
            log.error("Error exporting client metrics to the {} [{}] for client instance id: {}. Further errors of this {}"
                + " are logged at debug level for the next {} ms", type, name, clientInstanceId, type, EXPORT_ERROR_LOG_INTERVAL_MS, exception);
        } else {
            log.debug("Error exporting client metrics to the {} [{}] for client instance id: {}", type, name, clientInstanceId, exception);
        }
    }
}
