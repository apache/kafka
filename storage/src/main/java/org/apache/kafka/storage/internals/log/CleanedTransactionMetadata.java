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
package org.apache.kafka.storage.internals.log;

import org.apache.kafka.common.message.AbortedTxn;
import org.apache.kafka.common.record.internal.ControlRecordType;
import org.apache.kafka.common.record.internal.Record;
import org.apache.kafka.common.record.internal.RecordBatch;
import org.apache.kafka.common.utils.internals.BufferSupplier;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.PriorityQueue;
import java.util.Set;

/**
 * This is a helper class to facilitate tracking transaction state while cleaning the log. It maintains a set
 * of the ongoing aborted and committed transactions as the cleaner is working its way through the log. This
 * class is responsible for deciding when transaction markers can be removed and is therefore also responsible
 * for staging the retained aborted transactions destined for the cleaned transaction index.
 */
public class CleanedTransactionMetadata {
    private final Set<Long> ongoingCommittedTxns = new HashSet<>();
    private final Map<Long, AbortedTransactionMetadata> ongoingAbortedTxns = new HashMap<>();

    /**
     * Minheap of aborted transactions sorted by the transaction first offset
     */
    private final PriorityQueue<AbortedTxn> abortedTransactions = new PriorityQueue<>(
            Comparator.comparingLong(AbortedTxn::firstOffset)
    );

    /**
     * Retained aborted transactions that have not yet been written to a cleaned transaction index.
     * They are staged here so that the cleaner can flush them to the index of whichever cleaned
     * segment the corresponding data ends up in.
     */
    private final List<AbortedTxn> pendingAbortedTxns = new ArrayList<>();

    /**
     * Append the staged aborted transactions to the given transaction index and clear the staging list.
     *
     * @param index The transaction index of the cleaned segment holding the corresponding data
     */
    public void flushPendingAbortedTxnsTo(TransactionIndex index) throws IOException {
        for (AbortedTxn abortedTxn : pendingAbortedTxns) {
            index.append(abortedTxn);
        }
        pendingAbortedTxns.clear();
    }

    /**
     * Update the cleaned transaction state with the new found aborted transactions that has just been traversed.
     *
     * @param abortedTransactions The new found aborted transactions to add
     */
    public void addAbortedTransactions(List<AbortedTxn> abortedTransactions) {
        this.abortedTransactions.addAll(abortedTransactions);
    }

    /**
     * Update the cleaned transaction state with a control batch that has just been traversed by the cleaner.
     * Return true if the control batch can be discarded.
     *
     * @param controlBatch The control batch that been traversed
     *
     * @return True if the control batch can be discarded
     */
    public boolean onControlBatchRead(RecordBatch controlBatch) {
        consumeAbortedTxnsUpTo(controlBatch.lastOffset());

        try (var controlRecordIterator = controlBatch.streamingIterator(BufferSupplier.NO_CACHING)) {
            if (controlRecordIterator.hasNext()) {
                Record controlRecord = controlRecordIterator.next();
                ControlRecordType controlType = ControlRecordType.parse(controlRecord.key());
                long producerId = controlBatch.producerId();

                switch (controlType) {
                    case ABORT:
                        AbortedTransactionMetadata abortedTxnMetadata = ongoingAbortedTxns.remove(producerId);

                        // Retain the marker until all batches from the transaction have been removed.
                        if (abortedTxnMetadata != null && abortedTxnMetadata.lastObservedBatchOffset.isPresent()) {
                            pendingAbortedTxns.add(abortedTxnMetadata.abortedTxn);
                            return false;
                        }

                        return true;

                    case COMMIT:
                        // This marker is eligible for deletion if we didn't traverse any batches from the transaction
                        return !ongoingCommittedTxns.remove(producerId);

                    default:
                        return false;
                }
            } else {
                // An empty control batch was already cleaned, so it's safe to discard
                return true;
            }
        }
    }

    private void consumeAbortedTxnsUpTo(long offset) {
        while (!abortedTransactions.isEmpty() && abortedTransactions.peek().firstOffset() <= offset) {
            AbortedTxn abortedTxn = abortedTransactions.poll();
            if (abortedTxn != null) {
                ongoingAbortedTxns.computeIfAbsent(abortedTxn.producerId(), id -> new AbortedTransactionMetadata(abortedTxn));
            }
        }
    }

    /**
     * Update the transactional state for the incoming non-control batch. If the batch is part of
     * an aborted transaction, return true to indicate that it is safe to discard.
     *
     * @param batch The batch to read when updating the transactional state
     *
     * @return Whether the batch is part of an aborted transaction or not
     */
    public boolean onBatchRead(RecordBatch batch) {
        consumeAbortedTxnsUpTo(batch.lastOffset());
        if (batch.isTransactional()) {
            Optional<AbortedTransactionMetadata> metadata = Optional.ofNullable(ongoingAbortedTxns.get(batch.producerId()));

            if (metadata.isPresent()) {
                metadata.get().lastObservedBatchOffset = Optional.of(batch.lastOffset());
                return true;
            } else {
                ongoingCommittedTxns.add(batch.producerId());
                return false;
            }
        } else {
            return false;
        }
    }

    private static class AbortedTransactionMetadata {
        Optional<Long> lastObservedBatchOffset = Optional.empty();
        final AbortedTxn abortedTxn;

        public AbortedTransactionMetadata(AbortedTxn abortedTxn) {
            this.abortedTxn = abortedTxn;
        }
    }
}
