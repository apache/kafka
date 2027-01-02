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

import org.apache.kafka.common.utils.internals.ExponentialBackoff;
import org.apache.kafka.coordinator.group.ShareGroupReleaseBackoffMode;
import org.apache.kafka.coordinator.group.modern.share.ShareGroupConfigProvider.ReleaseBackoff;

/**
 * RedeliveryDelayPolicy computes the redelivery delay of the records released by the consumers of a share
 * group, from the release backoff of the group. The delay is how long the records wait before their next
 * delivery attempt.
 * <p>
 * If the release backoff is not enabled, there is no delay. If the mode is fixed, every delay is the release
 * backoff, without jitter. If the mode is exponential, the delay doubles with each delivery attempt up to the
 * maximum release backoff, with random jitter, as for the retry backoff of clients. If the release backoff is
 * at least the maximum, every delay is the maximum, without jitter.
 */
public class RedeliveryDelayPolicy {

    /**
     * The factor by which the delay grows with each delivery attempt in the exponential mode. It is the
     * same as for the retry backoff of clients.
     */
    private static final int MULTIPLIER = 2;

    /**
     * The jitter of the delay in the exponential mode. It is the same as for the retry backoff of clients.
     */
    private static final double JITTER = 0.2;

    private final ReleaseBackoff releaseBackoff;
    // The exponential backoff is only used in the exponential mode, and is null otherwise.
    private final ExponentialBackoff exponentialBackoff;

    public RedeliveryDelayPolicy(ReleaseBackoff releaseBackoff) {
        this.releaseBackoff = releaseBackoff;
        this.exponentialBackoff = releaseBackoff.mode() == ShareGroupReleaseBackoffMode.EXPONENTIAL
            ? new ExponentialBackoff(releaseBackoff.backoffMs(), MULTIPLIER, releaseBackoff.backoffMaxMs(), JITTER)
            : null;
    }

    /**
     * @return true if the released records wait before their next delivery attempt, false otherwise.
     */
    public boolean isEnabled() {
        return releaseBackoff.isEnabled();
    }

    /**
     * Returns the delay before the records become available for redelivery after their delivery attempt
     * with the given delivery count has ended.
     *
     * @param deliveryCount The delivery count of the delivery attempt which has ended.
     * @return The redelivery delay in milliseconds, which is 0 if there is no delay.
     */
    public long delayMs(int deliveryCount) {
        if (!releaseBackoff.isEnabled()) {
            return 0;
        }
        if (exponentialBackoff == null) {
            // The mode is fixed.
            return releaseBackoff.backoffMs();
        }
        return exponentialBackoff.backoff(Math.max(deliveryCount - 1, 0));
    }
}
