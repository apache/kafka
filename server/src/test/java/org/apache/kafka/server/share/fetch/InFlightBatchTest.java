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
package org.apache.kafka.server.share.fetch;

import org.apache.kafka.common.utils.MockTime;
import org.apache.kafka.server.util.timer.Timer;

import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import static org.apache.kafka.server.share.fetch.InFlightState.EMPTY_MEMBER_ID;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class InFlightBatchTest {

    private static final String MEMBER_ID = "member-1";
    private static final RedeliveryDelayHandler NO_OP_HANDLER = timerTask -> { };

    @Test
    public void testBatchAcquirable() {
        InFlightBatch inFlightBatch = inFlightBatch(RecordState.ACQUIRED, MEMBER_ID);
        assertFalse(inFlightBatch.isBatchAcquirable());

        // The released batch is not acquirable until its state transition completes.
        InFlightState updatedState = inFlightBatch.startBatchStateTransition(RecordState.AVAILABLE, DeliveryCountOps.NO_OP,
            5, EMPTY_MEMBER_ID, false);
        assertFalse(inFlightBatch.isBatchAcquirable());
        updatedState.completeStateTransition(true);
        assertTrue(inFlightBatch.isBatchAcquirable());
    }

    @Test
    public void testRedeliveryDelayOfCompleteBatch() {
        InFlightBatch inFlightBatch = inFlightBatch(RecordState.AVAILABLE, EMPTY_MEMBER_ID);
        RedeliveryDelayTimerTask timerTask = new RedeliveryDelayTimerTask(1000, 0, 9, NO_OP_HANDLER);

        assertTrue(inFlightBatch.startRedeliveryDelay(0, 9, timerTask));
        assertSame(timerTask, inFlightBatch.batchRedeliveryDelayTask());
        assertFalse(inFlightBatch.isBatchAcquirable());
        assertEquals(10, inFlightBatch.countRedeliveryDelayed(0, 9, timerTask));

        // The delay is only cleared by its own timer task.
        RedeliveryDelayTimerTask otherTask = new RedeliveryDelayTimerTask(1000, 0, 9, NO_OP_HANDLER);
        assertEquals(0, inFlightBatch.countRedeliveryDelayed(0, 9, otherTask));
        assertFalse(inFlightBatch.clearRedeliveryDelay(0, 9, otherTask));
        assertFalse(inFlightBatch.isBatchAcquirable());

        assertTrue(inFlightBatch.clearRedeliveryDelay(0, 9, timerTask));
        assertNull(inFlightBatch.batchRedeliveryDelayTask());
        assertTrue(inFlightBatch.isBatchAcquirable());
        assertEquals(0, inFlightBatch.countRedeliveryDelayed(0, 9, timerTask));
    }

    @Test
    public void testRedeliveryDelayNotStartedForBatchNotAvailable() {
        InFlightBatch inFlightBatch = inFlightBatch(RecordState.ACQUIRED, MEMBER_ID);
        RedeliveryDelayTimerTask timerTask = new RedeliveryDelayTimerTask(1000, 0, 9, NO_OP_HANDLER);

        assertFalse(inFlightBatch.startRedeliveryDelay(0, 9, timerTask));
        assertNull(inFlightBatch.batchRedeliveryDelayTask());
    }

    @Test
    public void testRedeliveryDelayOfAvailableOffsetsWithinRange() {
        InFlightBatch inFlightBatch = inFlightBatch(RecordState.AVAILABLE, EMPTY_MEMBER_ID);
        inFlightBatch.maybeInitializeOffsetStateUpdate();
        inFlightBatch.offsetState().get(3L).archive();
        RedeliveryDelayTimerTask timerTask = new RedeliveryDelayTimerTask(1000, 2, 5, NO_OP_HANDLER);

        // Only the available records within the offsets wait for the delay.
        assertTrue(inFlightBatch.startRedeliveryDelay(2, 5, timerTask));
        for (long offset = 0; offset <= 9; offset++) {
            InFlightState state = inFlightBatch.offsetState().get(offset);
            boolean delayed = offset == 2 || offset == 4 || offset == 5;
            assertEquals(delayed ? timerTask : null, state.redeliveryDelayTask());
            assertEquals(!delayed && offset != 3, state.isAcquirable());
        }
        assertEquals(3, inFlightBatch.countRedeliveryDelayed(2, 5, timerTask));

        assertTrue(inFlightBatch.clearRedeliveryDelay(2, 5, timerTask));
        assertEquals(0, inFlightBatch.countRedeliveryDelayed(2, 5, timerTask));
        assertTrue(inFlightBatch.offsetState().get(2L).isAcquirable());
        assertTrue(inFlightBatch.offsetState().get(5L).isAcquirable());
        assertFalse(inFlightBatch.clearRedeliveryDelay(2, 5, timerTask));
    }

    @Test
    public void testRedeliveryDelaySharedByOffsetsWhenBatchSplit() {
        InFlightBatch inFlightBatch = inFlightBatch(RecordState.AVAILABLE, EMPTY_MEMBER_ID);
        RedeliveryDelayTimerTask timerTask = new RedeliveryDelayTimerTask(1000, 0, 9, NO_OP_HANDLER);
        assertTrue(inFlightBatch.startRedeliveryDelay(0, 9, timerTask));

        // The records keep waiting for the delay of the batch once their state is maintained per offset.
        inFlightBatch.maybeInitializeOffsetStateUpdate();
        inFlightBatch.offsetState().values().forEach(state -> assertSame(timerTask, state.redeliveryDelayTask()));

        // An archived record no longer waits for the delay.
        inFlightBatch.offsetState().get(0L).archive();
        assertEquals(9, inFlightBatch.countRedeliveryDelayed(0, 9, timerTask));
    }

    private static InFlightBatch inFlightBatch(RecordState state, String memberId) {
        return new InFlightBatch(Mockito.mock(Timer.class), new MockTime(), memberId, 0, 9, state, 1, null, null, null);
    }
}
