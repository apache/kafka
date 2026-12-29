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
import org.apache.kafka.common.utils.internals.AppInfoParser;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.io.IOException;
import java.io.PrintWriter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.text.SimpleDateFormat;
import java.time.Duration;
import java.util.Iterator;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class ShareConsumerPerformanceTest {
    private final SimpleDateFormat dateFormat = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss:SSS");

    @TempDir
    static Path tempDir;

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

        IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> new ShareConsumerPerformance.ShareConsumerPerfOptions(args));
        assertTrue(e.getMessage().contains("Missing required argument \"[bootstrap-server]\""));
    }

    @Test
    public void testNumOfRecordsNotPresent() {
        String[] args = new String[]{
            "--bootstrap-server", "localhost:9092",
            "--topic", "test"
        };

        IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> new ShareConsumerPerformance.ShareConsumerPerfOptions(args));
        assertTrue(e.getMessage().contains("Exactly one of the following arguments is required:"));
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

        IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> new ShareConsumerPerformance.ShareConsumerPerfOptions(args));
        assertTrue(e.getMessage().contains("Exactly one of the following arguments is required"));
    }

    @Test
    public void testConfigWithUnrecognizedOption() {
        String[] args = new String[]{
            "--bootstrap-server", "localhost:9092",
            "--topic", "test",
            "--num-records", "10",
            "--new-share-consumer"
        };

        IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> new ShareConsumerPerformance.ShareConsumerPerfOptions(args));
        assertTrue(e.getMessage().contains("new-share-consumer is not a recognized option"));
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

        IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> new ShareConsumerPerformance.ShareConsumerPerfOptions(args));
        assertTrue(e.getMessage().contains(String.format("Option \"%s\" can't be used with option \"%s\"",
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

        String err = ToolsTestUtils.captureStandardErr(() -> assertEquals(0, ShareConsumerPerformance.mainNoExit(args, shareConsumerCreator)));
        assertTrue(Utils.isBlank(err), "Should be no stderr message, but was \"" + err + "\"");
    }

    @Test
    public void testHelpReturnsZero() {
        String err = ToolsTestUtils.captureStandardErr(() -> assertEquals(0, ShareConsumerPerformance.mainNoExit(new String[]{"--help"}, properties -> null)));
        assertTrue(err.contains("This tool is used to verify the share consumer performance."), err);
    }

    @Test
    public void testVersionReturnsZero() {
        String out = ToolsTestUtils.captureStandardOut(() -> assertEquals(0, ShareConsumerPerformance.mainNoExit(new String[]{"--version"}, properties -> null)));
        assertEquals(AppInfoParser.getVersion(), out);
    }

    @Test
    public void testInvalidArgsReturnOne() {
        String err = ToolsTestUtils.captureStandardErr(() -> assertEquals(1, ShareConsumerPerformance.mainNoExit(new String[]{"--topic", "test"}, properties -> null)));
        assertTrue(err.contains("Missing required argument"), err);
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
            String out = ToolsTestUtils.captureStandardOut(() ->
                assertEquals(0, ShareConsumerPerformance.mainNoExit(args, shareConsumerCreator, time)));
            String[] lines = out.split("\n");
            assertEquals(2, lines.length, "Expected header and stats line, but was \"" + out + "\"");
            assertEquals("30", lines[1].split(",\\s")[5]);
        });
        assertTrue(Utils.isBlank(err), "Should be no stderr message, but was \"" + err + "\"");
    }

    @Test
    public void testFailureOfLaterShareConsumerStopsTheOthers() {
        // The last share consumer fails while the healthy ones are waiting in poll().
        int healthyConsumers = 2;
        String[] args = new String[]{
            "--bootstrap-server", "localhost:9092",
            "--topic", "test",
            "--num-records", "1",
            "--threads", String.valueOf(healthyConsumers + 1)
        };

        CountDownLatch healthyConsumersPolling = new CountDownLatch(healthyConsumers);
        CountDownLatch releaseHealthyConsumers = new CountDownLatch(1);
        AtomicInteger healthyConsumersStopped = new AtomicInteger();

        Supplier<ShareConsumer<byte[], byte[]>> healthyConsumer = () -> new MockShareConsumer<>() {
            @Override
            public synchronized ConsumerRecords<byte[], byte[]> poll(Duration timeout) {
                healthyConsumersPolling.countDown();
                try {
                    releaseHealthyConsumers.await();
                } catch (InterruptedException e) {
                    // Delay the stop so that the test fails if mainNoExit() does not wait for this consumer.
                    Utils.sleep(500);
                    healthyConsumersStopped.incrementAndGet();
                    throw new InterruptException(e);
                }
                throw new KafkaException("healthy share consumer was not interrupted");
            }
        };
        ShareConsumer<byte[], byte[]> failingConsumer = new MockShareConsumer<>() {
            @Override
            public synchronized ConsumerRecords<byte[], byte[]> poll(Duration timeout) {
                try {
                    healthyConsumersPolling.await();
                } catch (InterruptedException e) {
                    throw new InterruptException(e);
                }
                throw new KafkaException("last share consumer failed");
            }
        };

        Iterator<ShareConsumer<byte[], byte[]>> shareConsumers = Stream.concat(
            Stream.generate(healthyConsumer).limit(healthyConsumers), Stream.of(failingConsumer)).iterator();

        try {
            String err = ToolsTestUtils.captureStandardErr(() -> assertTimeoutPreemptively(Duration.ofSeconds(30), () -> {
                assertEquals(1, ShareConsumerPerformance.mainNoExit(args, properties -> shareConsumers.next()));
                assertEquals(healthyConsumers, healthyConsumersStopped.get(), "mainNoExit() returned before all healthy share consumers stopped");
            }));
            assertTrue(err.contains("last share consumer failed"), "Expected the failure of the last share consumer, but was \"" + err + "\"");
        } finally {
            // If mainNoExit() did not interrupt the healthy share consumers, end their poll() here so that no thread is left.
            releaseHealthyConsumers.countDown();
            // Release failingConsumer too, in case it is still waiting for the healthy share consumers.
            countDownToZero(healthyConsumersPolling);
        }
    }

    @Test
    public void testInterruptStopsShareConsumers() throws InterruptedException {
        // The share consumers always have records and their poll() ignores interrupts, so the tool must check the interrupt flag.
        int healthyConsumers = 2;
        String[] args = new String[]{
            "--bootstrap-server", "localhost:9092",
            "--topic", "test",
            "--num-records", String.valueOf(Long.MAX_VALUE),
            "--threads", String.valueOf(healthyConsumers)
        };

        Set<Thread> healthyConsumerThreads = ConcurrentHashMap.newKeySet();
        CountDownLatch healthyConsumersPolling = new CountDownLatch(healthyConsumers);
        AtomicBoolean stopLeftoverConsumers = new AtomicBoolean(false);
        Supplier<ShareConsumer<byte[], byte[]>> healthyConsumer = () -> new MockShareConsumer<>() {
            @Override
            public synchronized ConsumerRecords<byte[], byte[]> poll(Duration timeout) {
                // Cleanup only: ends this thread if the tool did not stop it.
                if (stopLeftoverConsumers.get())
                    throw new KafkaException("healthy share consumer was not stopped");
                if (healthyConsumerThreads.add(Thread.currentThread()))
                    healthyConsumersPolling.countDown();
                addRecord(new ConsumerRecord<>("test", 0, 0, null, new byte[1]));
                return super.poll(timeout);
            }
        };

        AtomicBoolean interruptFlagRestored = new AtomicBoolean(false);
        AtomicInteger exitCode = new AtomicInteger(-1);
        Thread toolThread = new Thread(() -> {
            ToolsTestUtils.captureStandardErr(() -> exitCode.set(ShareConsumerPerformance.mainNoExit(args, properties -> healthyConsumer.get())));
            interruptFlagRestored.set(Thread.currentThread().isInterrupted());
        });
        try {
            toolThread.start();
            assertTrue(healthyConsumersPolling.await(30, TimeUnit.SECONDS), "Healthy share consumers did not start polling");
            toolThread.interrupt();
            for (Thread healthyConsumerThread : healthyConsumerThreads) {
                healthyConsumerThread.join(10_000);
                assertFalse(healthyConsumerThread.isAlive(), "Healthy share consumer thread is still running");
            }
            toolThread.join(10_000);
            assertFalse(toolThread.isAlive(), "mainNoExit() did not return after the interrupt");
            assertTrue(interruptFlagRestored.get(), "mainNoExit() did not restore the interrupt flag");
            assertEquals(1, exitCode.get());
        } finally {
            // If the test failed early, make the next poll() fail and interrupt mainNoExit() so that no thread is left.
            stopLeftoverConsumers.set(true);
            toolThread.interrupt();
            toolThread.join(10_000);
            for (Thread healthyConsumerThread : healthyConsumerThreads)
                healthyConsumerThread.join(10_000);
        }
    }

    private static void countDownToZero(CountDownLatch latch) {
        while (latch.getCount() > 0)
            latch.countDown();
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
