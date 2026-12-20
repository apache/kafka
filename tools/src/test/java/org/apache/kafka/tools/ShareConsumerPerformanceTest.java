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
package org.apache.kafka.tools;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.MockShareConsumer;
import org.apache.kafka.clients.consumer.ShareConsumer;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.errors.InterruptException;
import org.apache.kafka.common.utils.MockTime;
import org.apache.kafka.common.utils.Utils;
import org.apache.kafka.common.utils.internals.Exit;
import org.apache.kafka.test.TestUtils;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.io.IOException;
import java.io.PrintWriter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.text.SimpleDateFormat;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class ShareConsumerPerformanceTest {
    private final ToolsTestUtils.MockExitProcedure exitProcedure = new ToolsTestUtils.MockExitProcedure();
    private final SimpleDateFormat dateFormat = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss:SSS");

    @TempDir
    static Path tempDir;

    @BeforeEach
    public void beforeEach() {
        Exit.setExitProcedure(exitProcedure);
    }

    @AfterEach
    public void afterEach() {
        Exit.resetExitProcedure();
    }

    @Test
    public void testHeaderMatchBody() {
        testHeaderMatchContent(2,
            () -> ShareConsumerPerformance.printShareConsumerProgress(1024 * 1024, 0, 1, 0, 0, 1, dateFormat, 1));
    }

    @Test
    public void testConfigBootStrapServer() {
        String[] args = new String[]{
            "--bootstrap-server", "localhost:9092",
            "--topic", "test",
            "--num-records", "10",
            "--print-metrics"
        };

        ShareConsumerPerformance.ShareConsumerPerfOptions config = new ShareConsumerPerformance.ShareConsumerPerfOptions(args);

        assertEquals("localhost:9092", config.brokerHostsAndPorts());
        assertTrue(config.topic().contains("test"));
        assertEquals(10, config.numRecords());
    }

    @Test
    public void testBootstrapServerNotPresent() {
        String[] args = new String[]{
            "--topic", "test"
        };

        String err = ToolsTestUtils.captureStandardErr(() ->
                new ShareConsumerPerformance.ShareConsumerPerfOptions(args));
        assertTrue(err.contains("Missing required argument \"[bootstrap-server]\""));
    }

    @Test
    public void testNumOfRecordsNotPresent() {
        String[] args = new String[]{
            "--bootstrap-server", "localhost:9092",
            "--topic", "test"
        };

        String err = ToolsTestUtils.captureStandardErr(() ->
                new ShareConsumerPerformance.ShareConsumerPerfOptions(args));
        assertTrue(err.contains("Exactly one of the following arguments is required:"));
    }

    @Test
    public void testMessagesDeprecated() {
        String[] args = new String[]{
            "--bootstrap-server", "localhost:9092",
            "--topic", "test",
            "--messages", "10"
        };

        ShareConsumerPerformance.ShareConsumerPerfOptions config =
                new ShareConsumerPerformance.ShareConsumerPerfOptions(args);
        assertEquals(10, config.numRecords());
    }

    @Test
    public void testNumOfRecordsWithMessagesPresent() {
        String[] args = new String[]{
            "--bootstrap-server", "localhost:9092",
            "--topic", "test",
            "--messages", "10",
            "--num-records", "20"
        };

        String err = ToolsTestUtils.captureStandardErr(() ->
                new ShareConsumerPerformance.ShareConsumerPerfOptions(args));
        assertTrue(err.contains("Exactly one of the following arguments is required"));
    }

    @Test
    public void testConfigWithUnrecognizedOption() {
        String[] args = new String[]{
            "--bootstrap-server", "localhost:9092",
            "--topic", "test",
            "--num-records", "10",
            "--new-share-consumer"
        };

        String err = ToolsTestUtils.captureStandardErr(() -> new ShareConsumerPerformance.ShareConsumerPerfOptions(args));

        assertTrue(err.contains("new-share-consumer is not a recognized option"));
    }

    @Test
    public void testCommandProperty() throws IOException {
        Path configPath = tempDir.resolve("test_command_property_share_consumer_perf.conf");
        Files.deleteIfExists(configPath);
        File tempFile = Files.createFile(configPath).toFile();
        try (PrintWriter output = new PrintWriter(Files.newOutputStream(tempFile.toPath()))) {
            output.println("client.id=consumer-1");
            output.flush();
        }

        String[] args = new String[]{
            "--bootstrap-server", "localhost:9092",
            "--topic", "test",
            "--num-records", "10",
            "--command-property", "client.id=consumer-2",
            "--command-config", tempFile.getAbsolutePath(),
            "--command-property", "prop=val"
        };

        ShareConsumerPerformance.ShareConsumerPerfOptions config = new ShareConsumerPerformance.ShareConsumerPerfOptions(args);

        assertEquals("consumer-2", config.props().getProperty(ConsumerConfig.CLIENT_ID_CONFIG));
        assertEquals("val", config.props().getProperty("prop"));
    }

    @Test
    public void testClientIdOverride() throws IOException {
        Path configPath = tempDir.resolve("test_client_id_override_share_consumer_perf.conf");
        Files.deleteIfExists(configPath);
        File tempFile = Files.createFile(configPath).toFile();
        try (PrintWriter output = new PrintWriter(Files.newOutputStream(tempFile.toPath()))) {
            output.println("client.id=share-consumer-1");
            output.flush();
        }

        String[] args = new String[]{
            "--bootstrap-server", "localhost:9092",
            "--topic", "test",
            "--num-records", "10",
            "--command-config", tempFile.getAbsolutePath()
        };

        ShareConsumerPerformance.ShareConsumerPerfOptions config = new ShareConsumerPerformance.ShareConsumerPerfOptions(args);

        assertEquals("share-consumer-1", config.props().getProperty(ConsumerConfig.CLIENT_ID_CONFIG));
    }

    @Test
    public void testConsumerConfigDeprecated() throws IOException {
        Path configPath = tempDir.resolve("test_consumer_config_deprecated_share_consumer_perf.conf");
        Files.deleteIfExists(configPath);
        File tempFile = Files.createFile(configPath).toFile();
        try (PrintWriter output = new PrintWriter(Files.newOutputStream(tempFile.toPath()))) {
            output.println("client.id=share-consumer-1");
            output.flush();
        }

        String[] args = new String[]{
            "--bootstrap-server", "localhost:9092",
            "--topic", "test",
            "--num-records", "10",
            "--consumer.config", tempFile.getAbsolutePath()
        };

        ShareConsumerPerformance.ShareConsumerPerfOptions config =
                new ShareConsumerPerformance.ShareConsumerPerfOptions(args);

        assertEquals("share-consumer-1", config.props().getProperty(ConsumerConfig.CLIENT_ID_CONFIG));
    }

    @Test
    public void testCommandConfigWithConsumerConfigPresent() {
        String[] args = new String[]{
            "--bootstrap-server", "localhost:9092",
            "--topic", "test",
            "--num-records", "10",
            "--consumer.config", "some-path",
            "--command-config", "some-path"
        };

        String err = ToolsTestUtils.captureStandardErr(() ->
                new ShareConsumerPerformance.ShareConsumerPerfOptions(args));
        assertTrue(err.contains(String.format("Option \"%s\" can't be used with option \"%s\"",
                "[consumer.config]", "[command-config]")));
    }

    @Test
    public void testDefaultClientId() throws IOException {
        String[] args = new String[]{
            "--bootstrap-server", "localhost:9092",
            "--topic", "test",
            "--num-records", "10"
        };

        ShareConsumerPerformance.ShareConsumerPerfOptions config = new ShareConsumerPerformance.ShareConsumerPerfOptions(args);

        assertEquals("perf-share-consumer-client", config.props().getProperty(ConsumerConfig.CLIENT_ID_CONFIG));
    }

    @Test
    public void testMetricsRetrievedBeforeConsumerClosed() {
        String[] args = new String[]{
            "--bootstrap-server", "localhost:9092",
            "--topic", "test",
            "--num-records", "0",
            "--print-metrics"
        };

        Function<Properties, ShareConsumer<byte[], byte[]>> shareConsumerCreator = properties -> new MockShareConsumer<>();

        String err = ToolsTestUtils.captureStandardErr(() -> ShareConsumerPerformance.run(args, shareConsumerCreator));
        assertTrue(Utils.isBlank(err), "Should be no stderr message, but was \"" + err + "\"");
    }

    @Test
    public void testTimeoutIsMaxTimeBetweenRecordsNotTotalTime() {
        // The gap between records is below --timeout, but the total time is above it.
        MockTime time = new MockTime();
        String[] args = new String[]{
            "--bootstrap-server", "localhost:9092",
            "--topic", "test",
            "--num-records", "30",
            "--timeout", "10"
        };

        Function<Properties, ShareConsumer<byte[], byte[]>> shareConsumerCreator = properties -> new MockShareConsumer<>() {
            private long offset = 0;

            @Override
            public synchronized ConsumerRecords<byte[], byte[]> poll(Duration timeout) {
                if (offset == 0) {
                    // A real wait longer than the old total limit (--timeout + 100 ms), so the test fails without the fix.
                    try {
                        Thread.sleep(500);
                    } catch (InterruptedException e) {
                        throw new InterruptException(e);
                    }
                }
                time.sleep(5);
                addRecord(new ConsumerRecord<>("test", 0, offset++, null, new byte[1]));
                return super.poll(timeout);
            }
        };

        String err = ToolsTestUtils.captureStandardErr(() -> {
            String out = ToolsTestUtils.captureStandardOut(() -> ShareConsumerPerformance.run(args, shareConsumerCreator, time));
            String[] lines = out.split("\n");
            assertEquals(2, lines.length, "Expected header and stats line, but was \"" + out + "\"");
            assertEquals("30", lines[1].split(",\\s")[5]);
        });
        assertTrue(Utils.isBlank(err), "Should be no stderr message, but was \"" + err + "\"");
    }

    @Test
    public void testFailureOfLaterShareConsumerStopsTheOthers() throws InterruptedException {
        // The last share consumer fails while all the others are blocked in poll().
        int blockedConsumers = 2;
        String[] args = new String[]{
            "--bootstrap-server", "localhost:9092",
            "--topic", "test",
            "--num-records", "1",
            "--threads", String.valueOf(blockedConsumers + 1)
        };

        CountDownLatch allBlocked = new CountDownLatch(blockedConsumers);
        CountDownLatch interrupted = new CountDownLatch(blockedConsumers);
        CountDownLatch mayStop = new CountDownLatch(1);
        AtomicInteger stopped = new AtomicInteger();

        Supplier<ShareConsumer<byte[], byte[]>> blockedConsumer = () -> new MockShareConsumer<>() {
            @Override
            public synchronized ConsumerRecords<byte[], byte[]> poll(Duration timeout) {
                allBlocked.countDown();
                try {
                    mayStop.await();
                } catch (InterruptedException e) {
                    interrupted.countDown();
                    assertDoesNotThrow(() -> mayStop.await());
                    stopped.incrementAndGet();
                    throw new InterruptException(e);
                }
                throw new KafkaException("blocked share consumer was not interrupted");
            }
        };
        ShareConsumer<byte[], byte[]> failingConsumer = new MockShareConsumer<>() {
            @Override
            public synchronized ConsumerRecords<byte[], byte[]> poll(Duration timeout) {
                try {
                    allBlocked.await();
                } catch (InterruptedException e) {
                    throw new InterruptException(e);
                }
                throw new KafkaException("last share consumer failed");
            }
        };

        List<ShareConsumer<byte[], byte[]>> shareConsumers = new ArrayList<>();
        for (int i = 0; i < blockedConsumers; i++)
            shareConsumers.add(blockedConsumer.get());
        shareConsumers.add(failingConsumer);
        Iterator<ShareConsumer<byte[], byte[]>> iterator = shareConsumers.iterator();

        AtomicReference<String> err = new AtomicReference<>();
        Thread toolThread = new Thread(() -> err.set(ToolsTestUtils.captureStandardErr(
            () -> ShareConsumerPerformance.run(args, properties -> iterator.next()))));
        try {
            toolThread.start();
            assertTrue(interrupted.await(30, TimeUnit.SECONDS), "The blocked share consumers were not interrupted");

            // TIMED_WAITING means that run() is in awaitTermination(), its only wait with a timeout.
            TestUtils.waitForCondition(() -> toolThread.getState() == Thread.State.TIMED_WAITING || !toolThread.isAlive(),
                "run() neither waited for the blocked share consumers nor returned");
            assertTrue(toolThread.isAlive(), "run() returned before the blocked share consumers stopped");

            mayStop.countDown();
            toolThread.join(10_000);
            assertFalse(toolThread.isAlive(), "run() did not return after the blocked share consumers stopped");
            assertEquals(blockedConsumers, stopped.get(), "Some share consumers were interrupted again before the test released them");
            assertEquals(1, exitProcedure.statusCode());
            assertTrue(err.get().contains("last share consumer failed"), "Expected the failure of the last share consumer, but was \"" + err.get() + "\"");
        } finally {
            // Release the share consumers in case the test failed before it did so.
            mayStop.countDown();
            while (allBlocked.getCount() > 0)
                allBlocked.countDown();
            toolThread.join(10_000);
        }
    }

    @Test
    public void testInterruptStopsShareConsumers() throws InterruptedException {
        // poll() always returns records and ignores interrupts, so the tool itself must check the interrupt flag.
        String[] args = new String[]{
            "--bootstrap-server", "localhost:9092",
            "--topic", "test",
            "--num-records", String.valueOf(Long.MAX_VALUE),
            "--threads", "2"
        };

        Set<Thread> workers = ConcurrentHashMap.newKeySet();
        CountDownLatch polling = new CountDownLatch(2);
        AtomicBoolean testDone = new AtomicBoolean(false);
        Function<Properties, ShareConsumer<byte[], byte[]>> shareConsumerCreator = properties -> new MockShareConsumer<>() {
            @Override
            public synchronized ConsumerRecords<byte[], byte[]> poll(Duration timeout) {
                if (testDone.get())
                    throw new KafkaException("share consumer was not stopped");
                if (workers.add(Thread.currentThread()))
                    polling.countDown();
                addRecord(new ConsumerRecord<>("test", 0, 0, null, new byte[1]));
                return super.poll(timeout);
            }
        };

        AtomicBoolean interruptFlagRestored = new AtomicBoolean(false);
        Thread toolThread = new Thread(() -> {
            ToolsTestUtils.captureStandardErr(() -> ShareConsumerPerformance.run(args, shareConsumerCreator));
            interruptFlagRestored.set(Thread.currentThread().isInterrupted());
        });
        try {
            toolThread.start();
            assertTrue(polling.await(30, TimeUnit.SECONDS), "Share consumers did not start");
            toolThread.interrupt();
            for (Thread worker : workers) {
                worker.join(10_000);
                assertFalse(worker.isAlive(), "Share consumer thread is still running");
            }
            toolThread.join(10_000);
            assertFalse(toolThread.isAlive(), "run() did not return after the interrupt");
            assertTrue(interruptFlagRestored.get(), "run() did not restore the interrupt flag");
            assertEquals(1, exitProcedure.statusCode());
        } finally {
            testDone.set(true);
            // Wait for run() before afterEach() resets the exit procedure.
            toolThread.join(10_000);
            for (Thread worker : workers)
                worker.join(10_000);
        }
    }

    private void testHeaderMatchContent(int expectedOutputLineCount, Runnable runnable) {
        String out = ToolsTestUtils.captureStandardOut(() -> {
            ShareConsumerPerformance.printHeader();
            runnable.run();
        });

        String[] contents = out.split("\n");
        assertEquals(expectedOutputLineCount, contents.length);
        String header = contents[0];
        String body = contents[1];

        assertEquals(header.split(",\\s").length, body.split(",\\s").length);
    }

}
