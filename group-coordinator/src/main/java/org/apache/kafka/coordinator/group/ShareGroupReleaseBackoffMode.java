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
package org.apache.kafka.coordinator.group;

import java.util.Locale;

/**
 * Whether a record delivered to a share group waits before its next delivery attempt, after a share consumer
 * releases it, its acquisition lock times out, or the share consumer holding it disconnects, and for how long.
 */
public enum ShareGroupReleaseBackoffMode {

    /**
     * The record is available for its next delivery attempt immediately.
     */
    OFF,

    /**
     * Every wait is the release backoff of the share group, without jitter.
     */
    FIXED,

    /**
     * The first wait is the release backoff of the share group, and each further wait doubles, up to the
     * maximum release backoff of the share group, with random jitter.
     */
    EXPONENTIAL;

    /**
     * @param mode The name of the mode, in any case.
     * @return The mode with the given name.
     * @throws IllegalArgumentException If there is no mode with the given name.
     */
    public static ShareGroupReleaseBackoffMode fromString(String mode) {
        return valueOf(mode.toUpperCase(Locale.ROOT));
    }

    @Override
    public String toString() {
        return name().toLowerCase(Locale.ROOT);
    }
}
