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

import org.apache.kafka.common.annotation.InterfaceAudience;

import java.util.OptionalLong;

/**
 * A {@link RetriableException} that a {@link org.apache.kafka.connect.sink.ShareSinkTask} throws when its
 * destination is unavailable or rate limited. The runtime keeps the records, waits and passes the same
 * records to {@code put} again. Other tasks handle it like any other {@link RetriableException}.
 */
@InterfaceAudience.Public
public class ThrottlingException extends RetriableException {
    private final long retryAfterMs;

    public ThrottlingException(String message) {
        super(message);
        this.retryAfterMs = -1;
    }

    /**
     * @param message the exception message
     * @param retryAfterMs how long the runtime should wait before retrying, in milliseconds
     */
    public ThrottlingException(String message, long retryAfterMs) {
        super(message);
        if (retryAfterMs < 0) {
            throw new IllegalArgumentException("retryAfterMs must not be negative");
        }
        this.retryAfterMs = retryAfterMs;
    }

    /**
     * @return the requested retry delay in milliseconds, or empty if the runtime should use its default
     */
    public OptionalLong retryAfterMs() {
        return retryAfterMs < 0 ? OptionalLong.empty() : OptionalLong.of(retryAfterMs);
    }
}
