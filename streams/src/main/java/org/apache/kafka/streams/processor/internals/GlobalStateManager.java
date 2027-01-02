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
package org.apache.kafka.streams.processor.internals;

import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.streams.errors.StreamsException;

import java.util.Optional;
import java.util.Set;

public interface GlobalStateManager extends StateManager {

    void setGlobalProcessorContext(final InternalProcessorContext<?, ?> processorContext);

    /**
     * Bootstraps all global state stores. Returns the set of registered store names on success,
     * or {@link Optional#empty()} if bootstrap was interrupted by a shutdown request.
     *
     * @throws IllegalStateException If store gets registered after initialized is already finished
     * @throws StreamsException if the store's change log does not contain the partition
     */
    Optional<Set<String>> initialize();

    Set<TopicPartition> addNewPartitions();

    long approximateNumUncommittedBytes();

    long maxStoreUncommittedBytes();
}
