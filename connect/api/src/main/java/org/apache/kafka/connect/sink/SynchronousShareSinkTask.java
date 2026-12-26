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

import java.util.ArrayList;
import java.util.Collection;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;

/**
 * A {@link ShareSinkTask} that writes each batch durably before {@link #put(Collection)} returns.
 * Subclasses implement {@link #write(Collection)}. Once it returns, every record of the batch is accepted.
 * <p>
 * For example, a task that inserts each batch in one database transaction commits the transaction in
 * {@code write} and needs nothing else.
 */
@InterfaceAudience.Public
public abstract class SynchronousShareSinkTask implements ShareSinkTask {

    private final Map<SinkRecord, Ack> accepted = new IdentityHashMap<>();

    protected ShareSinkTaskContext context;

    @Override
    public void initialize(ShareSinkTaskContext context) {
        this.context = context;
    }

    /**
     * Durably write every record before returning. If this method throws, no record of the batch is accepted
     * and the runtime may pass the same records again.
     *
     * @param records the records to write; the collection may be modified but the records may not
     */
    protected abstract void write(Collection<SinkRecord> records);

    @Override
    public final void put(Collection<SinkRecord> records) {
        List<SinkRecord> batch = new ArrayList<>(records);
        write(records);
        for (SinkRecord record : batch) {
            accepted.put(record, Ack.ACCEPT);
        }
    }

    @Override
    public final Map<SinkRecord, Ack> acknowledgements() {
        Map<SinkRecord, Ack> verdicts = new IdentityHashMap<>(accepted);
        accepted.clear();
        return verdicts;
    }
}
