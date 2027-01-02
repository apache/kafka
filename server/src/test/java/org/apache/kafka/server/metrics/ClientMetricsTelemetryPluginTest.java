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
import org.apache.kafka.common.message.PushTelemetryRequestData;
import org.apache.kafka.common.requests.PushTelemetryRequest;
import org.apache.kafka.common.utils.LogCaptureAppender;
import org.apache.kafka.common.utils.MockTime;
import org.apache.kafka.server.metrics.ClientMetricsTestUtils.TestClientMetricsReceiver;
import org.apache.kafka.server.metrics.ClientMetricsTestUtils.TestClientTelemetryExporter;

import org.apache.logging.log4j.Level;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.net.UnknownHostException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class ClientMetricsTelemetryPluginTest {

    private TestClientMetricsReceiver telemetryReceiver;
    private ClientTelemetryExporterPlugin clientTelemetryExporterPlugin;
    private TestClientTelemetryExporter telemetryExporter;
    private MockTime time;

    @BeforeEach
    public void setUp() {
        telemetryReceiver = new TestClientMetricsReceiver();
        telemetryExporter = new TestClientTelemetryExporter();
        time = new MockTime();
        clientTelemetryExporterPlugin = new ClientTelemetryExporterPlugin(time);
    }

    @Test
    public void testExportMetricsWithDeprecatedReceiver() throws UnknownHostException {
        assertTrue(clientTelemetryExporterPlugin.isEmpty());

        clientTelemetryExporterPlugin.add(telemetryReceiver.getClass().getName(), telemetryReceiver);
        assertFalse(clientTelemetryExporterPlugin.isEmpty());

        assertEquals(0, telemetryReceiver.exportMetricsInvokedCount);
        assertTrue(telemetryReceiver.metricsData.isEmpty());

        byte[] metrics = "test-metrics".getBytes(StandardCharsets.UTF_8);
        Uuid clientInstanceId = Uuid.randomUuid();
        clientTelemetryExporterPlugin.exportMetrics(ClientMetricsTestUtils.requestContext(),
            new PushTelemetryRequest.Builder(new PushTelemetryRequestData().setMetrics(ByteBuffer.wrap(metrics)), true).build(), clientInstanceId, 5000, MetricConfigs.CLIENT_TELEMETRY_MAX_BYTES_DEFAULT);

        assertEquals(1, telemetryReceiver.exportMetricsInvokedCount);
        assertEquals(1, telemetryReceiver.metricsData.size());
        assertEquals(metrics, telemetryReceiver.metricsData.get(0).array());
        assertEquals(List.of(clientInstanceId), telemetryReceiver.clientInstanceIds);
    }

    @Test
    public void testExportMetricsWithNewExporter() throws UnknownHostException {
        assertTrue(clientTelemetryExporterPlugin.isEmpty());
        clientTelemetryExporterPlugin.add(telemetryExporter.getClass().getName(), telemetryExporter);
        assertFalse(clientTelemetryExporterPlugin.isEmpty());

        assertEquals(0, telemetryExporter.exportMetricsInvokedCount);
        assertTrue(telemetryExporter.metricsData.isEmpty());
        assertTrue(telemetryExporter.pushIntervals.isEmpty());

        byte[] metrics = "test-metrics-new".getBytes(StandardCharsets.UTF_8);
        int pushIntervalMs = 10000;
        Uuid clientInstanceId = Uuid.randomUuid();
        clientTelemetryExporterPlugin.exportMetrics(ClientMetricsTestUtils.requestContext(),
            new PushTelemetryRequest.Builder(new PushTelemetryRequestData().setMetrics(ByteBuffer.wrap(metrics)), true).build(), clientInstanceId, pushIntervalMs, MetricConfigs.CLIENT_TELEMETRY_MAX_BYTES_DEFAULT);

        assertEquals(1, telemetryExporter.exportMetricsInvokedCount);
        assertEquals(1, telemetryExporter.metricsData.size());
        assertEquals(ByteBuffer.wrap(metrics), telemetryExporter.metricsData.get(0));
        assertEquals(1, telemetryExporter.pushIntervals.size());
        assertEquals(pushIntervalMs, telemetryExporter.pushIntervals.get(0));
        assertEquals(List.of(clientInstanceId), telemetryExporter.clientInstanceIds);
    }

    @Test
    public void testExportMetricsWithBothReceiverAndExporter() throws UnknownHostException {
        // Test with separate receiver and exporter objects - both should be called
        clientTelemetryExporterPlugin.add(telemetryReceiver.getClass().getName(), telemetryReceiver);
        clientTelemetryExporterPlugin.add(telemetryExporter.getClass().getName(), telemetryExporter);
        assertFalse(clientTelemetryExporterPlugin.isEmpty());

        byte[] metrics = "test-metrics-both".getBytes(StandardCharsets.UTF_8);
        int pushIntervalMs = 15000;
        Uuid clientInstanceId = Uuid.randomUuid();
        clientTelemetryExporterPlugin.exportMetrics(ClientMetricsTestUtils.requestContext(),
            new PushTelemetryRequest.Builder(new PushTelemetryRequestData().setMetrics(ByteBuffer.wrap(metrics)), true).build(), clientInstanceId, pushIntervalMs, MetricConfigs.CLIENT_TELEMETRY_MAX_BYTES_DEFAULT);

        // Both should be called since they are separate objects
        assertEquals(1, telemetryReceiver.exportMetricsInvokedCount);
        assertEquals(1, telemetryExporter.exportMetricsInvokedCount);

        assertEquals(ByteBuffer.wrap(metrics), telemetryReceiver.metricsData.get(0));
        assertEquals(ByteBuffer.wrap(metrics), telemetryExporter.metricsData.get(0));
        assertEquals(pushIntervalMs, telemetryExporter.pushIntervals.get(0));
        assertEquals(List.of(clientInstanceId), telemetryReceiver.clientInstanceIds);
        assertEquals(List.of(clientInstanceId), telemetryExporter.clientInstanceIds);
    }

    @Test
    public void testExportMetricsWithDualImplementation() throws UnknownHostException {
        // Test with a class that implements both interfaces
        // This mimics production behavior in DynamicBrokerConfig where pattern matching
        // ensures only the exporter is added when a single object implements both interfaces
        ClientMetricsTestUtils.TestDualImplementation dualImpl = new ClientMetricsTestUtils.TestDualImplementation();

        // In production (DynamicBrokerConfig.scala), when a reporter implements both interfaces,
        // only the exporter is added due to pattern matching that checks ClientTelemetryExporterProvider first
        clientTelemetryExporterPlugin.add(dualImpl.getClass().getName(), dualImpl.clientTelemetryExporter());
        assertFalse(clientTelemetryExporterPlugin.isEmpty());

        byte[] metrics = "test-metrics-dual".getBytes(StandardCharsets.UTF_8);
        int pushIntervalMs = 12000;
        Uuid clientInstanceId = Uuid.randomUuid();
        clientTelemetryExporterPlugin.exportMetrics(ClientMetricsTestUtils.requestContext(),
            new PushTelemetryRequest.Builder(new PushTelemetryRequestData().setMetrics(ByteBuffer.wrap(metrics)), true).build(), clientInstanceId, pushIntervalMs, MetricConfigs.CLIENT_TELEMETRY_MAX_BYTES_DEFAULT);

        // Only the exporter should be called (receiver should not be invoked)
        assertEquals(0, dualImpl.getReceiver().exportMetricsInvokedCount);
        assertEquals(1, dualImpl.getExporter().exportMetricsInvokedCount);

        assertEquals(ByteBuffer.wrap(metrics), dualImpl.getExporter().metricsData.get(0));
        assertEquals(pushIntervalMs, dualImpl.getExporter().pushIntervals.get(0));
        assertEquals(List.of(clientInstanceId), dualImpl.getExporter().clientInstanceIds);
    }

    @Test
    public void testExportMetricsIsolatesReceiverAndExporterFailures() throws UnknownHostException {
        ClientMetricsTestUtils.FailingClientMetricsReceiver failingReceiver = new ClientMetricsTestUtils.FailingClientMetricsReceiver();
        ClientMetricsTestUtils.FailingClientTelemetryExporter failingExporter = new ClientMetricsTestUtils.FailingClientTelemetryExporter();
        clientTelemetryExporterPlugin.add("failing-receiver", failingReceiver);
        clientTelemetryExporterPlugin.add("healthy-receiver", telemetryReceiver);
        clientTelemetryExporterPlugin.add("failing-exporter", failingExporter);
        clientTelemetryExporterPlugin.add("healthy-exporter", telemetryExporter);

        byte[] metrics = "test-metrics-failure".getBytes(StandardCharsets.UTF_8);
        int pushIntervalMs = 15000;
        Uuid clientInstanceId = Uuid.randomUuid();
        int failures = clientTelemetryExporterPlugin.exportMetrics(ClientMetricsTestUtils.requestContext(),
            new PushTelemetryRequest.Builder(new PushTelemetryRequestData().setMetrics(ByteBuffer.wrap(metrics)), true).build(), clientInstanceId, pushIntervalMs, MetricConfigs.CLIENT_TELEMETRY_MAX_BYTES_DEFAULT);

        // The failures are reported to the caller rather than thrown
        assertEquals(2, failures);
        assertEquals(1, failingReceiver.exportMetricsInvokedCount);
        assertEquals(1, failingExporter.exportMetricsInvokedCount);

        // The healthy receiver and exporter get the metrics regardless of the iteration order
        assertEquals(1, telemetryReceiver.exportMetricsInvokedCount);
        assertEquals(1, telemetryExporter.exportMetricsInvokedCount);
        assertEquals(ByteBuffer.wrap(metrics), telemetryReceiver.metricsData.get(0));
        assertEquals(ByteBuffer.wrap(metrics), telemetryExporter.metricsData.get(0));
        assertEquals(pushIntervalMs, telemetryExporter.pushIntervals.get(0));
    }

    @Test
    public void testExportMetricsGivesEachReceiverAndExporterIndependentViewOfMetrics() throws UnknownHostException {
        // Every receiver/exporter consumes the metrics buffer, so without an independent view only the first one
        // in the iteration order gets the metrics
        ClientMetricsTestUtils.ConsumingClientMetricsReceiver failingReceiver = new ClientMetricsTestUtils.ConsumingClientMetricsReceiver(true);
        ClientMetricsTestUtils.ConsumingClientMetricsReceiver healthyReceiver = new ClientMetricsTestUtils.ConsumingClientMetricsReceiver(false);
        ClientMetricsTestUtils.ConsumingClientTelemetryExporter failingExporter = new ClientMetricsTestUtils.ConsumingClientTelemetryExporter(true);
        ClientMetricsTestUtils.ConsumingClientTelemetryExporter healthyExporter = new ClientMetricsTestUtils.ConsumingClientTelemetryExporter(false);
        clientTelemetryExporterPlugin.add("failing-receiver", failingReceiver);
        clientTelemetryExporterPlugin.add("healthy-receiver", healthyReceiver);
        clientTelemetryExporterPlugin.add("failing-exporter", failingExporter);
        clientTelemetryExporterPlugin.add("healthy-exporter", healthyExporter);

        byte[] metrics = "test-metrics-independent-view".getBytes(StandardCharsets.UTF_8);
        ByteBuffer requestMetrics = ByteBuffer.wrap(metrics);
        int failures = clientTelemetryExporterPlugin.exportMetrics(ClientMetricsTestUtils.requestContext(),
            new PushTelemetryRequest.Builder(new PushTelemetryRequestData().setMetrics(requestMetrics), true).build(), Uuid.randomUuid(), 5000, MetricConfigs.CLIENT_TELEMETRY_MAX_BYTES_DEFAULT);

        assertEquals(2, failures);
        assertEquals(List.of(ByteBuffer.wrap(metrics)), failingReceiver.metricsData);
        assertEquals(List.of(ByteBuffer.wrap(metrics)), healthyReceiver.metricsData);
        assertEquals(List.of(ByteBuffer.wrap(metrics)), failingExporter.metricsData);
        assertEquals(List.of(ByteBuffer.wrap(metrics)), healthyExporter.metricsData);
        // The buffer of the request is not consumed either
        assertEquals(metrics.length, requestMetrics.remaining());
    }

    @Test
    public void testExportMetricsReturnsZeroWithoutFailures() throws UnknownHostException {
        clientTelemetryExporterPlugin.add("healthy-receiver", telemetryReceiver);
        clientTelemetryExporterPlugin.add("healthy-exporter", telemetryExporter);

        byte[] metrics = "test-metrics-no-failure".getBytes(StandardCharsets.UTF_8);
        assertEquals(0, clientTelemetryExporterPlugin.exportMetrics(ClientMetricsTestUtils.requestContext(),
            new PushTelemetryRequest.Builder(new PushTelemetryRequestData().setMetrics(ByteBuffer.wrap(metrics)), true).build(), Uuid.randomUuid(), 5000, MetricConfigs.CLIENT_TELEMETRY_MAX_BYTES_DEFAULT));
    }

    @Test
    public void testExportErrorLogIsRateLimitedPerExporter() throws UnknownHostException {
        clientTelemetryExporterPlugin.add("failing-exporter-1", new ClientMetricsTestUtils.FailingClientTelemetryExporter());
        clientTelemetryExporterPlugin.add("failing-exporter-2", new ClientMetricsTestUtils.FailingClientTelemetryExporter());

        try (LogCaptureAppender appender = LogCaptureAppender.createAndRegister(ClientTelemetryExporterPlugin.class)) {
            // Every export fails for both exporters, but the error is logged once per exporter
            for (int i = 0; i < 3; i++) {
                assertEquals(2, exportMetrics());
            }
            assertEquals(2, appender.getMessages(Level.ERROR).size());

            // The error is logged again for each exporter once the interval has elapsed
            time.sleep(ClientTelemetryExporterPlugin.EXPORT_ERROR_LOG_INTERVAL_MS + 1);
            for (int i = 0; i < 3; i++) {
                assertEquals(2, exportMetrics());
            }
            assertEquals(4, appender.getMessages(Level.ERROR).size());
        }
    }

    private int exportMetrics() throws UnknownHostException {
        return clientTelemetryExporterPlugin.exportMetrics(
                ClientMetricsTestUtils.requestContext(), 
                new PushTelemetryRequest.Builder(new PushTelemetryRequestData().setMetrics(ByteBuffer.wrap("test-metrics-log".getBytes(StandardCharsets.UTF_8))), true).build(), 
                Uuid.randomUuid(), 
                5000, 
                MetricConfigs.CLIENT_TELEMETRY_MAX_BYTES_DEFAULT);
    }
}
