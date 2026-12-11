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
package org.apache.kafka.tools.consumer;

import org.apache.kafka.clients.consumer.AcknowledgeType;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.ShareConsumer;
import org.apache.kafka.common.MessageFormatter;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.common.record.internal.RecordBatch;
import org.apache.kafka.common.utils.Time;
import org.apache.kafka.server.util.MockTime;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class ConsoleShareConsumerTest {

    @BeforeEach
    public void setup() {
        ConsoleShareConsumer.messageCount = 0;
    }

    // timeoutMs is 1000:
    // 501:  poll returns early
    // 1000: poll blocks for the full timeout
    @ParameterizedTest
    @ValueSource(ints = {501, 1000})
    public void shouldThrowTimeoutExceptionWhenTimeoutIsReached(int pollDurationMs) {
        String topic = "test";
        final Time time = new MockTime();
        final int timeoutMs = 1000;

        @SuppressWarnings("unchecked")
        ShareConsumer<byte[], byte[]> mockConsumer = mock(ShareConsumer.class);

        when(mockConsumer.poll(any(Duration.class))).thenAnswer(invocation -> {
            Duration pollTimeout = invocation.getArgument(0);
            // a poll never blocks longer than its timeout
            time.sleep(Math.min(pollDurationMs, pollTimeout.toMillis()));
            return ConsumerRecords.EMPTY;
        });

        ConsoleShareConsumer.ConsumerWrapper consumer = new ConsoleShareConsumer.ConsumerWrapper(
                topic,
                mockConsumer,
                timeoutMs,
                time
        );

        long startMs = time.milliseconds();
        assertThrows(TimeoutException.class, consumer::receive);
        assertEquals(timeoutMs, time.milliseconds() - startMs);
    }

    @Test
    public void shouldLimitReadsToMaxMessageLimit() {
        ConsoleShareConsumer.ConsumerWrapper consumer = mock(ConsoleShareConsumer.ConsumerWrapper.class);
        MessageFormatter formatter = mock(MessageFormatter.class);
        ConsumerRecord<byte[], byte[]> record = new ConsumerRecord<>("foo", 1, 1, new byte[0], new byte[0]);

        int messageLimit = 10;
        when(consumer.receive()).thenReturn(record);

        ConsoleShareConsumer.process(messageLimit, formatter, consumer, System.out, true, AcknowledgeType.ACCEPT);

        verify(consumer, times(messageLimit)).receive();
        verify(formatter, times(messageLimit)).writeTo(any(), any());

        consumer.cleanup();
    }

    @ParameterizedTest
    @ValueSource(ints = {-1, 0, 58})
    public void shouldPreserveLeaderEpoch(int leaderEpoch) {
        ConsoleShareConsumer.ConsumerWrapper consumer = mock(ConsoleShareConsumer.ConsumerWrapper.class);
        Optional<Integer> epoch = leaderEpoch == -1 ? Optional.empty() : Optional.of(leaderEpoch);
        ConsumerRecord<byte[], byte[]> record = new ConsumerRecord<>(
            "test-topic", 0, 0, 123L, TimestampType.CREATE_TIME, 0, 5,
            new byte[0], "value".getBytes(StandardCharsets.UTF_8), new RecordHeaders(),
            epoch, Optional.of((short) 3)
        );
        when(consumer.receive()).thenReturn(record);
        DefaultMessageFormatter formatter = new DefaultMessageFormatter();
        formatter.configure(Map.of("print.epoch", "true", "print.delivery", "true"));
        ByteArrayOutputStream output = new ByteArrayOutputStream();

        ConsoleShareConsumer.process(1, formatter, consumer, new PrintStream(output), false, AcknowledgeType.ACCEPT);

        assertEquals("Delivery:3\tEpoch:" + epoch.map(String::valueOf).orElse("NOT_PRESENT") + "\tvalue\n",
            output.toString(StandardCharsets.UTF_8));
        verify(consumer).acknowledge(record, AcknowledgeType.ACCEPT);
    }

    @Test
    public void shouldStopWhenOutputCheckErrorFails() {
        ConsoleShareConsumer.ConsumerWrapper consumer = mock(ConsoleShareConsumer.ConsumerWrapper.class);
        MessageFormatter formatter = mock(MessageFormatter.class);
        PrintStream printStream = mock(PrintStream.class);

        ConsumerRecord<byte[], byte[]> record = new ConsumerRecord<>("foo", 1, 1, new byte[0], new byte[0]);

        when(consumer.receive()).thenReturn(record);
        //Simulate an error on System.out after the first record has been printed
        when(printStream.checkError()).thenReturn(true);

        ConsoleShareConsumer.process(-1, formatter, consumer, printStream, true, AcknowledgeType.ACCEPT);

        verify(formatter).writeTo(any(), eq(printStream));
        verify(consumer).receive();
        verify(printStream).checkError();

        consumer.cleanup();
    }

    @Test
    public void testRejectMessageOnError() {
        ConsoleShareConsumer.ConsumerWrapper consumer = mock(ConsoleShareConsumer.ConsumerWrapper.class);
        MessageFormatter formatter = mock(MessageFormatter.class);
        PrintStream printStream = mock(PrintStream.class);

        ConsumerRecord<byte[], byte[]> record = new ConsumerRecord<>("foo", 1, 1, new byte[0], new byte[0]);

        when(consumer.receive()).thenReturn(record);

        //Simulate an error on formatter.writeTo() call
        doThrow(new RuntimeException())
            .when(formatter)
            .writeTo(any(), any());

        ConsoleShareConsumer.process(1, formatter, consumer, printStream, true, AcknowledgeType.ACCEPT);

        verify(formatter).writeTo(any(), eq(printStream));
        verify(consumer).receive();
        verify(consumer).acknowledge(record, AcknowledgeType.REJECT);

        consumer.cleanup();
    }

    @SuppressWarnings("unchecked")
    @Test
    public void shouldUpgradeDeliveryCount() {
        // Mock dependencies
        ConsoleShareConsumer.ConsumerWrapper consumer = mock(ConsoleShareConsumer.ConsumerWrapper.class);
        MessageFormatter formatter = mock(MessageFormatter.class);
        PrintStream printStream = mock(PrintStream.class);

        short deliveryCount = 1;
        // Mock a ConsumerRecord with a delivery count
        ConsumerRecord<byte[], byte[]> record = new ConsumerRecord<>(
                "test-topic", 0, 0, RecordBatch.NO_TIMESTAMP, TimestampType.NO_TIMESTAMP_TYPE, 0,
                0, new byte[0], new byte[0], new RecordHeaders(), Optional.empty(), Optional.of(deliveryCount)
        );

        // Mock consumer behavior
        when(consumer.receive()).thenReturn(record);

        // Process the record
        ConsoleShareConsumer.process(1, formatter, consumer, printStream, false, AcknowledgeType.ACCEPT);

        // Capture the actual ConsumerRecord passed to formatter.writeTo
        ArgumentCaptor<ConsumerRecord> captor = ArgumentCaptor.forClass(ConsumerRecord.class);
        verify(formatter).writeTo(captor.capture(), eq(printStream));

        // Assert that the captured ConsumerRecord matches the expected values
        ConsumerRecord<byte[], byte[]> capturedRecord = captor.getValue();
        assertEquals("test-topic", capturedRecord.topic());
        assertEquals(0, capturedRecord.partition());
        assertEquals(0, capturedRecord.offset());
        assertEquals(deliveryCount, capturedRecord.deliveryCount().orElse((short) 0));

        // Verify that the consumer acknowledges the record
        verify(consumer).acknowledge(record, AcknowledgeType.ACCEPT);

        // Cleanup
        consumer.cleanup();
    }
}
