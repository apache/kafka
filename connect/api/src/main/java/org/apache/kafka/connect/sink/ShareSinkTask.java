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
import java.util.Map;

/**
 * Task contract for sink connectors that consume through a share group ({@code consumer.type=share}).
 * <p>
 * A share group acknowledges individual records instead of committing offsets, so a share task has no
 * offset hooks. The runtime passes each batch to {@link #put(Collection)} and then asks
 * {@link #acknowledgements()} for a verdict on each record. A task may write the batch before {@code put}
 * returns, or buffer it and report verdicts later. The runtime keeps records without a verdict leased until
 * the task reports them, for at most {@code share.processing.max.age.ms}.
 * <p>
 * The runtime calls these methods one at a time from a single thread. Records may be duplicated or delivered
 * out of order, and several tasks may write records from the same source partition.
 * <p>
 * A class may implement both this interface and extend {@link SinkTask}. The runtime then uses the contract
 * that matches the connector's {@code consumer.type}.
 *
 * @see SynchronousShareSinkTask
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
     * Write or buffer a batch of records. Returning does not acknowledge them: a record is acknowledged only after
     * {@link #acknowledgements()} reports it.
     * <p>
     * If this method throws a {@link org.apache.kafka.connect.errors.RetriableException}, such as a
     * {@link org.apache.kafka.connect.errors.ThrottlingException}, the runtime keeps the batch leased, waits and
     * passes the same record objects again. A call that throws must be treated as having accepted none of the
     * records, or the task must write idempotently. The runtime does not call this method again until every
     * record of the batch has a verdict, and never calls it with an empty batch.
     *
     * @param records the batch; the collection may be modified but the records may not
     */
    void put(Collection<SinkRecord> records);

    /**
     * Report verdicts for records that are resolved now. The runtime calls this after each {@link #put(Collection)}
     * that returns, after each lease renewal while records are waiting, and soon after
     * {@link ShareSinkTaskContext#requestAcknowledgements()}.
     * <p>
     * Return {@link Ack#ACCEPT} once a record is durably written, {@link Ack#RELEASE} to have it delivered again,
     * or {@link Ack#errant(Throwable)} if it can never be written. Leave out records that are not resolved yet.
     * The runtime matches each key to a record of the current batch by identity, or else by its original topic,
     * partition and offset, so a copy made with {@link SinkRecord#newRecord} works too. The first verdict for a
     * record is final, and verdicts for records outside the current batch are ignored. Two keys for the same
     * record in one result fail the task, and so does any exception thrown by this method.
     *
     * @return the new verdicts keyed by record; may be empty
     */
    Map<SinkRecord, Ack> acknowledgements();

    /**
     * Called after the broker has recorded the acknowledgements of a batch. The map holds every record that
     * {@link #put(Collection)} received for that batch, keyed by the same objects, with its final verdict.
     * Records that the runtime released without a verdict, for example because the task is stopping, appear as
     * {@link AckType#RELEASE}. The task can drop any state it kept for these records.
     *
     * @param records the acknowledged records and their verdicts
     */
    default void acknowledgementsCommitted(Map<SinkRecord, AckType> records) {
    }
}
