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
package org.apache.kafka.streams.processor.internals;

import org.apache.kafka.streams.processor.Cancellable;
import org.apache.kafka.streams.processor.PunctuationType;
import org.apache.kafka.streams.processor.Punctuator;
import org.apache.kafka.test.MockProcessorNode;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class PunctuationQueueTest {

    private static final Runnable NO_ACTION = () -> { };

    private final MockProcessorNode<String, String, ?, ?> node = new MockProcessorNode<>();
    private final PunctuationQueue queue = new PunctuationQueue();
    private final Punctuator punctuator = timestamp -> node.mockProcessor.punctuatedStreamTime().add(timestamp);

    @Test
    public void testPunctuationInterval() {
        final PunctuationSchedule sched = new PunctuationSchedule(node, 0L, 100L, punctuator);
        final long now = sched.timestamp - 100L;

        queue.schedule(sched);
        assertCanPunctuateAtPrecisely(now + 100L);

        final ProcessorNodePunctuator processorNodePunctuator = (node, timestamp, type, punctuator) -> punctuator.punctuate(timestamp);

        queue.maybePunctuate(now, PunctuationType.STREAM_TIME, processorNodePunctuator, NO_ACTION);
        assertEquals(0, node.mockProcessor.punctuatedStreamTime().size());
        assertCanPunctuateAtPrecisely(now + 100L);

        queue.maybePunctuate(now + 99L, PunctuationType.STREAM_TIME, processorNodePunctuator, NO_ACTION);
        assertEquals(0, node.mockProcessor.punctuatedStreamTime().size());
        assertCanPunctuateAtPrecisely(now + 100L);

        queue.maybePunctuate(now + 100L, PunctuationType.STREAM_TIME, processorNodePunctuator, NO_ACTION);
        assertEquals(1, node.mockProcessor.punctuatedStreamTime().size());
        assertCanPunctuateAtPrecisely(now + 200L);

        queue.maybePunctuate(now + 199L, PunctuationType.STREAM_TIME, processorNodePunctuator, NO_ACTION);
        assertEquals(1, node.mockProcessor.punctuatedStreamTime().size());
        assertCanPunctuateAtPrecisely(now + 200L);

        queue.maybePunctuate(now + 200L, PunctuationType.STREAM_TIME, processorNodePunctuator, NO_ACTION);
        assertEquals(2, node.mockProcessor.punctuatedStreamTime().size());
        assertCanPunctuateAtPrecisely(now + 300L);

        queue.maybePunctuate(now + 1001L, PunctuationType.STREAM_TIME, processorNodePunctuator, NO_ACTION);
        assertEquals(3, node.mockProcessor.punctuatedStreamTime().size());
        assertCanPunctuateAtPrecisely(now + 1100L);

        queue.maybePunctuate(now + 1002L, PunctuationType.STREAM_TIME, processorNodePunctuator, NO_ACTION);
        assertEquals(3, node.mockProcessor.punctuatedStreamTime().size());
        assertCanPunctuateAtPrecisely(now + 1100L);

        queue.maybePunctuate(now + 1100L, PunctuationType.STREAM_TIME, processorNodePunctuator, NO_ACTION);
        assertEquals(4, node.mockProcessor.punctuatedStreamTime().size());
        assertCanPunctuateAtPrecisely(now + 1200L);
    }

    @Test
    public void testPunctuationIntervalCustomAlignment() {
        final PunctuationSchedule sched = new PunctuationSchedule(node, 50L, 100L, punctuator);
        final long now = sched.timestamp - 50L;

        queue.schedule(sched);
        assertCanPunctuateAtPrecisely(now + 50L);

        final ProcessorNodePunctuator processorNodePunctuator =
            (node, timestamp, type, punctuator) -> punctuator.punctuate(timestamp);

        queue.maybePunctuate(now, PunctuationType.STREAM_TIME, processorNodePunctuator, NO_ACTION);
        assertEquals(0, node.mockProcessor.punctuatedStreamTime().size());
        assertCanPunctuateAtPrecisely(now + 50L);

        queue.maybePunctuate(now + 49L, PunctuationType.STREAM_TIME, processorNodePunctuator, NO_ACTION);
        assertEquals(0, node.mockProcessor.punctuatedStreamTime().size());
        assertCanPunctuateAtPrecisely(now + 50L);

        queue.maybePunctuate(now + 50L, PunctuationType.STREAM_TIME, processorNodePunctuator, NO_ACTION);
        assertEquals(1, node.mockProcessor.punctuatedStreamTime().size());
        assertCanPunctuateAtPrecisely(now + 150L);

        queue.maybePunctuate(now + 149L, PunctuationType.STREAM_TIME, processorNodePunctuator, NO_ACTION);
        assertEquals(1, node.mockProcessor.punctuatedStreamTime().size());
        assertCanPunctuateAtPrecisely(now + 150L);

        queue.maybePunctuate(now + 150L, PunctuationType.STREAM_TIME, processorNodePunctuator, NO_ACTION);
        assertEquals(2, node.mockProcessor.punctuatedStreamTime().size());
        assertCanPunctuateAtPrecisely(now + 250L);

        queue.maybePunctuate(now + 1051L, PunctuationType.STREAM_TIME, processorNodePunctuator, NO_ACTION);
        assertEquals(3, node.mockProcessor.punctuatedStreamTime().size());
        assertCanPunctuateAtPrecisely(now + 1150L);

        queue.maybePunctuate(now + 1052L, PunctuationType.STREAM_TIME, processorNodePunctuator, NO_ACTION);
        assertEquals(3, node.mockProcessor.punctuatedStreamTime().size());
        assertCanPunctuateAtPrecisely(now + 1150L);

        queue.maybePunctuate(now + 1150L, PunctuationType.STREAM_TIME, processorNodePunctuator, NO_ACTION);
        assertEquals(4, node.mockProcessor.punctuatedStreamTime().size());
        assertCanPunctuateAtPrecisely(now + 1250L);
    }

    @Test
    public void testPunctuationIntervalCancelFromPunctuator() {
        final PunctuationSchedule sched = new PunctuationSchedule(node, 0L, 100L, punctuator);
        final long now = sched.timestamp - 100L;

        final Cancellable cancellable = queue.schedule(sched);
        assertCanPunctuateAtPrecisely(now + 100L);

        final ProcessorNodePunctuator processorNodePunctuator = (node, timestamp, type, punctuator) -> {
            punctuator.punctuate(timestamp);
            // simulate scheduler cancelled from within punctuator
            cancellable.cancel();
        };

        queue.maybePunctuate(now, PunctuationType.STREAM_TIME, processorNodePunctuator, NO_ACTION);
        assertEquals(0, node.mockProcessor.punctuatedStreamTime().size());
        assertCanPunctuateAtPrecisely(now + 100L);

        queue.maybePunctuate(now + 100L, PunctuationType.STREAM_TIME, processorNodePunctuator, NO_ACTION);
        assertEquals(1, node.mockProcessor.punctuatedStreamTime().size());
        assertFalse(queue.canPunctuate(Long.MAX_VALUE));

        queue.maybePunctuate(now + 200L, PunctuationType.STREAM_TIME, processorNodePunctuator, NO_ACTION);
        assertEquals(1, node.mockProcessor.punctuatedStreamTime().size());
        assertFalse(queue.canPunctuate(Long.MAX_VALUE));
    }

    @Test
    @Timeout(30)
    public void shouldNotSpinInfinitelyWhenStreamTimeReachesMaxValue() {
        final PunctuationSchedule sched = new PunctuationSchedule(node, 0L, 100L, punctuator);
        queue.schedule(sched);

        final AtomicInteger punctuateCount = new AtomicInteger(0);
        final ProcessorNodePunctuator processorNodePunctuator = (node, timestamp, type, punctuator) -> {
            // Fail loudly rather than hang the build if the schedule is re-armed and loops.
            if (punctuateCount.incrementAndGet() > 10) {
                throw new IllegalStateException(
                    "maybePunctuate() looped: a single stream-time advance triggered more than 10 punctuations");
            }
            punctuator.punctuate(timestamp);
        };

        queue.maybePunctuate(Long.MAX_VALUE, PunctuationType.STREAM_TIME, processorNodePunctuator, NO_ACTION);

        assertEquals(1, punctuateCount.get());
        assertFalse(queue.canPunctuate(Long.MAX_VALUE));
    }

    @Test
    public void shouldCallBackAfterEachPunctuation() {
        final List<String> events = new ArrayList<>();
        queue.schedule(new PunctuationSchedule(node, 50L, 100L, timestamp -> events.add("first punctuator")));
        queue.schedule(new PunctuationSchedule(node, 100L, 100L, timestamp -> events.add("second punctuator")));

        final ProcessorNodePunctuator processorNodePunctuator = (node, timestamp, type, punctuator) -> punctuator.punctuate(timestamp);

        assertTrue(queue.maybePunctuate(100L, PunctuationType.STREAM_TIME, processorNodePunctuator, () -> events.add("callback")));

        assertEquals(List.of("first punctuator", "callback", "second punctuator", "callback"), events);
    }

    @Test
    public void shouldNotPunctuateScheduleCancelledFromCallback() {
        final List<String> events = new ArrayList<>();
        queue.schedule(new PunctuationSchedule(node, 50L, 100L, timestamp -> events.add("first punctuator")));
        final Cancellable second = queue.schedule(new PunctuationSchedule(node, 100L, 100L, timestamp -> events.add("second punctuator")));

        final ProcessorNodePunctuator processorNodePunctuator = (node, timestamp, type, punctuator) -> punctuator.punctuate(timestamp);

        // a commit from the callback flushes the caches, and a processor that receives a flushed record can cancel a schedule
        assertTrue(queue.maybePunctuate(100L, PunctuationType.STREAM_TIME, processorNodePunctuator, second::cancel));
        assertEquals(List.of("first punctuator"), events);

        assertTrue(queue.maybePunctuate(200L, PunctuationType.STREAM_TIME, processorNodePunctuator, NO_ACTION));
        assertEquals(List.of("first punctuator", "first punctuator"), events);
    }

    @Test
    public void shouldPunctuateScheduleAddedFromCallback() {
        final List<String> events = new ArrayList<>();
        queue.schedule(new PunctuationSchedule(node, 100L, 100L, timestamp -> events.add("first punctuator")));

        final ProcessorNodePunctuator processorNodePunctuator = (node, timestamp, type, punctuator) -> punctuator.punctuate(timestamp);

        // a commit from the callback flushes the caches, and a processor that receives a flushed record can add a schedule
        assertTrue(queue.maybePunctuate(
            100L,
            PunctuationType.STREAM_TIME,
            processorNodePunctuator,
            () -> queue.schedule(new PunctuationSchedule(node, 150L, 100L, timestamp -> events.add("added punctuator")))
        ));
        assertEquals(List.of("first punctuator"), events);

        assertTrue(queue.maybePunctuate(150L, PunctuationType.STREAM_TIME, processorNodePunctuator, NO_ACTION));
        assertEquals(List.of("first punctuator", "added punctuator"), events);
    }

    private void assertCanPunctuateAtPrecisely(final long now) {
        assertFalse(queue.canPunctuate(now - 1));
        assertTrue(queue.canPunctuate(now));
        assertTrue(queue.canPunctuate(now + 1));
    }

}
