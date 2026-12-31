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
package org.apache.kafka.clients.consumer.internals.events;

import org.apache.kafka.clients.consumer.Consumer;

import java.time.Duration;

/**
 * Notifies the background thread of a {@link Consumer#poll(Duration)} iteration so it can reset the poll timer
 * ({@code max.poll.interval.ms}) and run the periodic auto-commit check.
 *
 * <p>Completion is tracked via {@link #isComplete()} so {@code poll()} does not enqueue additional reset events
 * while a previous one is still pending in the application event queue.
 */
public class ResetPollTimerEvent extends ApplicationEvent {

    private final long pollTimeMs;
    private volatile boolean completed;

    public ResetPollTimerEvent(final long pollTimeMs) {
        super(Type.RESET_POLL_TIMER);
        this.pollTimeMs = pollTimeMs;
    }

    public long pollTimeMs() {
        return pollTimeMs;
    }

    public boolean isComplete() {
        return completed;
    }

    public void markComplete() {
        this.completed = true;
    }

    @Override
    protected String toStringBase() {
        return super.toStringBase() + ", pollTimeMs=" + pollTimeMs + ", isComplete=" + completed;
    }
}
