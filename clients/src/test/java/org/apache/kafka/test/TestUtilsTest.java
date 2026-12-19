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
package org.apache.kafka.test;

import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class TestUtilsTest {

    @Test
    public void testWaitForConditionDetailsDescribeTheLastAttempt() {
        AtomicInteger attempts = new AtomicInteger();

        // A timeout of zero allows exactly one attempt.
        AssertionError error = assertThrows(AssertionError.class, () -> TestUtils.waitForCondition(
            () -> {
                attempts.incrementAndGet();
                return false;
            },
            0,
            () -> "Attempts: " + attempts.get() + "."
        ));

        assertEquals(1, attempts.get());
        assertTrue(error.getMessage().contains("Attempts: 1."), error.getMessage());
    }

    @Test
    public void testWaitForConditionDoesNotBuildDetailsWhenConditionIsMet() throws InterruptedException {
        AtomicInteger detailsCalls = new AtomicInteger();

        TestUtils.waitForCondition(() -> true, 0, () -> "Details: " + detailsCalls.incrementAndGet());

        assertEquals(0, detailsCalls.get());
    }
}
