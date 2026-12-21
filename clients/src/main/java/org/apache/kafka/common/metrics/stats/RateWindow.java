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
package org.apache.kafka.common.metrics.stats;

import org.apache.kafka.common.annotation.InterfaceAudience;
import org.apache.kafka.common.metrics.MetricConfig;

@InterfaceAudience.Private
public final class RateWindow {

    private RateWindow() {
    }

    /**
     * Calculates the window from an immutable snapshot without accessing the sample ring.
     *
     * @param rate the rate whose window is requested
     * @param config the current metric configuration
     * @param now the measurement timestamp in milliseconds
     * @return a positive window size, or zero if a locked refresh is required
     */
    public static long tryWindowSize(Rate rate, MetricConfig config, long now) {
        // Custom rates and stats may override window calculation or sample expiration.
        if ((rate.getClass() != Rate.class && rate.getClass() != SimpleRate.class)
            || rate.stat.getClass() != WindowedSum.class)
            return 0;

        SampledStat.WindowSnapshot snapshot = rate.stat.windowSnapshot();
        if (snapshot == null)
            return 0;

        long windowMs = snapshot.timeWindowMs > 0 ? snapshot.timeWindowMs : config.timeWindowMs();
        long expireAge = config.samples() * windowMs;
        if (snapshot.oldestLastEventMs < 0 || now < snapshot.oldestLastEventMs
            || now - snapshot.oldestLastEventMs >= expireAge)
            return 0;

        return rate.windowSize(config, now, snapshot.oldestStartTimeMs);
    }
}
