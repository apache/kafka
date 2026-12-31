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

import org.apache.kafka.common.IsolationLevel;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.state.HeadersBytesStore;
import org.apache.kafka.streams.state.VersionedBytesStore;
import org.apache.kafka.streams.state.VersionedKeyValueStore;
import org.apache.kafka.streams.state.VersionedRecord;

/**
 * Headers-aware variant of {@link VersionedKeyValueToBytesStoreAdapter}, used by
 * {@link MeteredVersionedKeyValueStoreWithHeaders}.
 * <p>
 * The inner store keeps each version as {@code [headersSize(varint)][headers][value]}, and
 * {@code put(key, value, timestamp)} passes these bytes through unchanged. The read methods
 * ({@code get(key)}, {@code get(key, asOfTimestamp)} and {@code delete(key, timestamp)}) return the
 * {@code ValueTimestampHeaders} format {@code [headersSize(varint)][headers][timestamp(8)][value]}.
 * <p>
 * This adapter implements {@link HeadersBytesStore}, because it is the innermost store the changelog
 * and metered layers see (it is not a {@link WrappedStateStore}), so the restore path can only
 * detect from it that values must be restored with headers.
 */
public class VersionedKeyValueToHeadersBytesStoreAdapter
    extends VersionedKeyValueToBytesStoreAdapter
    implements HeadersBytesStore {

    public VersionedKeyValueToHeadersBytesStoreAdapter(final VersionedKeyValueStore<Bytes, byte[]> inner) {
        super(inner);
    }

    @Override
    public byte[] get(final Bytes key) {
        return serializeAsBytes(inner.get(key));
    }

    @Override
    public byte[] get(final Bytes key, final long asOfTimestamp) {
        return serializeAsBytes(inner.get(key, asOfTimestamp));
    }

    @Override
    public byte[] delete(final Bytes key, final long timestamp) {
        return serializeAsBytes(inner.delete(key, timestamp));
    }

    @Override
    public VersionedBytesStore readOnly(final IsolationLevel isolationLevel) {
        return new VersionedKeyValueToHeadersBytesStoreAdapter(inner.readOnly(isolationLevel));
    }

    private static byte[] serializeAsBytes(final VersionedRecord<byte[]> versionedRecord) {
        if (versionedRecord == null) {
            return null;
        }
        return Utils.rawValueTimestampHeadersFromValueWithHeaders(versionedRecord.value(), versionedRecord.timestamp());
    }
}
