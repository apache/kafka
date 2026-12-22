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

import org.apache.kafka.streams.state.HeadersBytesStore;

/**
 * RocksDB-backed versioned key-value store with support for record headers.
 * <p>
 * The storage format for each record version's value is:
 * {@code [headersSize(varint)][headersBytes][valueBytes]}. This store does not interpret those
 * bytes: it stores and returns them as opaque values, like {@link RocksDBVersionedStore} does,
 * and the timestamp of each version is kept separately as usual. Splitting headers from the
 * value is done by the metered layer ({@link MeteredVersionedKeyValueStoreWithHeaders}).
 * <p>
 * Implementing {@link HeadersBytesStore} lets restore put the changelog record headers back
 * into the value: the changelog holds the plain value with the headers as native record headers
 * (see {@link ChangeLoggingVersionedKeyValueBytesStoreWithHeaders}).
 * <p>
 * Same as for {@link RocksDBSessionStoreWithHeaders}, there is no {@code query()} override: the
 * metered layer does not pass IQv2 queries down to this store, so its header-format bytes are
 * not returned to a caller.
 *
 * @see RocksDBVersionedStore
 */
class RocksDBVersionedStoreWithHeaders extends RocksDBVersionedStore implements HeadersBytesStore {

    RocksDBVersionedStoreWithHeaders(final String name,
                                     final String metricsScope,
                                     final long historyRetention,
                                     final long segmentInterval) {
        super(name, metricsScope, historyRetention, segmentInterval);
    }
}
