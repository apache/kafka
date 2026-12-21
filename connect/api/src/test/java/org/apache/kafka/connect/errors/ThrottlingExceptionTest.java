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
package org.apache.kafka.connect.errors;

import org.junit.jupiter.api.Test;

import java.util.OptionalLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

public class ThrottlingExceptionTest {

    @Test
    public void retryDelayIsOptional() {
        assertEquals(OptionalLong.empty(), new ThrottlingException("sink unavailable").retryAfterMs());
        assertEquals(OptionalLong.of(0), new ThrottlingException("sink unavailable", 0).retryAfterMs());
        assertEquals(OptionalLong.of(250), new ThrottlingException("rate limited", 250).retryAfterMs());
        assertInstanceOf(RetriableException.class, new ThrottlingException("rate limited", 250));
    }

    @Test
    public void rejectsNegativeRetryDelay() {
        assertThrows(IllegalArgumentException.class, () -> new ThrottlingException("rate limited", -1));
    }
}
