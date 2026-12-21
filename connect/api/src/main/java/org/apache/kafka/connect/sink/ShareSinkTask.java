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
package org.apache.kafka.connect.sink;

import org.apache.kafka.common.annotation.InterfaceAudience;
import org.apache.kafka.connect.connector.Task;

import java.util.Collection;

/**
 * Task contract for sink connectors that consume through a share group ({@code consumer.type=share}).
 * <p>
 * Unlike {@link SinkTask}, a share task has no offset hooks, because a share group acknowledges
 * individual records instead of committing offsets. The runtime invokes
 * {@link #initialize(ShareSinkTaskContext)}, {@link #start(java.util.Map)}, {@link #put(Collection)} and
 * {@link #stop()} serially. Records may be duplicated or delivered out of order, and several tasks may
 * write records from the same source partition.
 * <p>
 * Destination writes and Kafka acknowledgements remain separate, so successful writes may be redelivered
 * and failed calls may leave partial destination effects.
 * <p>
 * A class may implement both this interface and extend {@link SinkTask}. The runtime then uses the contract
 * that matches the connector's {@code consumer.type}.
 */
@InterfaceAudience.Public
public interface ShareSinkTask extends Task {

    /**
     * Initialize this task with its context. Called once, before {@link #start(java.util.Map)}.
     *
     * @param context the share sink task context
     */
    void initialize(ShareSinkTaskContext context);

    /**
     * Durably handle every record supplied to this call before returning successfully.
     * If the call fails, all supplied records may be retried even when some destination writes succeeded.
     * <p>
     * The collection wrapper may be modified, but record objects and their reachable data must remain
     * unchanged so that retries observe the original input. Modifying the collection does not reduce
     * the set of records this call must complete.
     *
     * @param records the records to durably handle
     */
    void put(Collection<SinkRecord> records);
}
