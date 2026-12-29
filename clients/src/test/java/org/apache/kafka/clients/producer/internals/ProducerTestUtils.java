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
package org.apache.kafka.clients.producer.internals;

import org.apache.kafka.common.metrics.Metrics;
import org.apache.kafka.common.record.internal.BaseRecords;
import org.apache.kafka.common.record.internal.MemoryRecords;
import org.apache.kafka.common.utils.Time;

import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.assertTrue;

public class ProducerTestUtils {
    private static final int MAX_TRIES = 10;

    static void runUntil(
        Sender sender,
        Supplier<Boolean> condition
    ) {
        runUntil(sender, condition, MAX_TRIES);
    }

    static void runUntil(
        Sender sender,
        Supplier<Boolean> condition,
        int maxTries
    ) {
        int tries = 0;
        while (!condition.get() && tries < maxTries) {
            tries++;
            sender.runOnce();
        }
        assertTrue(condition.get(), "Condition not satisfied after " + maxTries + " tries");
    }

    /**
     * The batch's records in a readable form. The incremental allocation strategy builds send-only
     * multi-buffer records, which are flattened here so a test can read them back.
     */
    static MemoryRecords memoryRecords(ProducerBatch batch) {
        BaseRecords records = batch.records();
        if (records instanceof CompositeMemoryRecords) {
            return ((CompositeMemoryRecords) records).flatten();
        }
        return (MemoryRecords) records;
    }

    /**
     * A chunked stream over {@code chunkCount} chunks of {@code chunkSize} bytes, taken from a new pool
     * that holds exactly those chunks.
     */
    static ChunkedByteBufferOutputStream chunkedStream(int chunkSize, int chunkCount, boolean growable) {
        BufferPool pool = new BufferPool((long) chunkSize * chunkCount, chunkSize, new Metrics(), Time.SYSTEM,
                "producer-metrics", BufferPool.AllocationMode.INCREMENTAL);
        try {
            return new ChunkedByteBufferOutputStream(pool.allocateChunks(chunkSize * chunkCount, 0), pool, growable);
        } catch (InterruptedException e) {
            throw new IllegalStateException(e);
        }
    }
}
