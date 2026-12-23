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
package org.apache.kafka.streams.state.internals;

import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.streams.state.VersionedBytesStore;

import static org.apache.kafka.streams.state.internals.Utils.headers;
import static org.apache.kafka.streams.state.internals.Utils.rawAggregation;

/**
 * Change-logging wrapper for a versioned bytes store whose values also carry headers.
 * <p>
 * Semantics:
 *  - The inner store value format is:
 *        [headersSize(varint)][headersBytes][valueBytes]
 *  - The changelog record value is just {@code valueBytes} (no headers prefix), and the headers
 *    are logged as the changelog record's headers. Restore puts them back into the value.
 *  - A tombstone (a {@code null} value, or {@link #delete(Bytes, long)}) is logged with empty
 *    headers, like in {@link ChangeLoggingVersionedKeyValueBytesStore}, because a versioned
 *    store does not store headers for a tombstone.
 */
public class ChangeLoggingVersionedKeyValueBytesStoreWithHeaders extends ChangeLoggingVersionedKeyValueBytesStore {

    private final VersionedBytesStore inner;

    ChangeLoggingVersionedKeyValueBytesStoreWithHeaders(final KeyValueStore<Bytes, byte[]> inner) {
        super(inner);
        this.inner = (VersionedBytesStore) inner;
    }

    @Override
    public long put(final Bytes key, final byte[] valueWithHeaders, final long timestamp) {
        final long validTo = inner.put(key, valueWithHeaders, timestamp);
        log(
            key,
            rawAggregation(valueWithHeaders),
            timestamp,
            valueWithHeaders == null ? new RecordHeaders() : headers(valueWithHeaders)
        );
        return validTo;
    }
}
