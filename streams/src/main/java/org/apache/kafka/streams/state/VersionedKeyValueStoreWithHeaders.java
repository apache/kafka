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
package org.apache.kafka.streams.state;

import org.apache.kafka.common.annotation.InterfaceAudience;
import org.apache.kafka.streams.errors.InvalidStateStoreException;
import org.apache.kafka.streams.processor.StateStore;

/**
 * The headers-aware counterpart of {@link VersionedKeyValueStore}: a key-value store that stores
 * multiple record versions per key, where each version carries its own record headers.
 * <p>
 * As for the other headers-aware stores, the headers ride in the value type: a record version is
 * written as a {@link ValueTimestampHeaders} and read back as a {@link VersionedRecordWithHeaders}.
 * Apart from that, the semantics (history retention, grace period, and the special
 * {@link #put(Object, ValueTimestampHeaders) put} return codes) are the same as for
 * {@link VersionedKeyValueStore}.
 *
 * @param <K> The key type
 * @param <V> The value type
 */
@InterfaceAudience.Public
public interface VersionedKeyValueStoreWithHeaders<K, V> extends StateStore {

    /**
     * Add a new record version associated with the specified key, at the timestamp and with the
     * headers of the given {@code value}.
     * <p>
     * If the timestamp associated with the new record version is older than the store's
     * grace period (i.e., history retention) relative to the current observed stream time,
     * then the record will not be added.
     *
     * @param key   The key
     * @param value The value, timestamp, and headers of the new record version. A {@code null}
     *              {@link ValueTimestampHeaders#value() value} (see
     *              {@link ValueTimestampHeaders#makeAllowNullable(Object, long, org.apache.kafka.common.header.Headers)})
     *              is interpreted as a delete at {@link ValueTimestampHeaders#timestamp()}. A delete is
     *              stored as a plain tombstone, so the headers passed in with it are not stored.
     * @return The validTo timestamp of the newly put record, or one of the special values
     *         {@link VersionedKeyValueStore#PUT_RETURN_CODE_VALID_TO_UNDEFINED} and
     *         {@link VersionedKeyValueStore#PUT_RETURN_CODE_NOT_PUT}, with the same meaning as
     *         for {@link VersionedKeyValueStore#put(Object, Object, long)}.
     * @throws NullPointerException If {@code null} is used for key or value.
     * @throws InvalidStateStoreException if the store is not initialized
     */
    long put(K key, ValueTimestampHeaders<V> value);

    /**
     * Delete the value associated with this key from the store, at the specified timestamp
     * (if there is such a value), and return the deleted value.
     * <p>
     * See {@link VersionedKeyValueStore#delete(Object, long)} for the semantics.
     *
     * @param key       The key
     * @param timestamp The timestamp for this delete
     * @return The value, timestamp, and headers of the record associated with this key as of
     *         the deletion timestamp (inclusive), or {@code null} if no such record exists.
     * @throws NullPointerException If {@code null} is used for key.
     * @throws InvalidStateStoreException if the store is not initialized
     */
    VersionedRecordWithHeaders<V> delete(K key, long timestamp);

    /**
     * Get the current (i.e., latest by timestamp) record associated with this key.
     *
     * @param key The key to fetch
     * @return The value, timestamp, and headers of the current record associated with this key,
     *         or {@code null} if there is no current record for this key.
     * @throws NullPointerException       If null is used for key.
     * @throws InvalidStateStoreException if the store is not initialized
     */
    VersionedRecordWithHeaders<V> get(K key);

    /**
     * Get the record associated with this key as of the specified timestamp (i.e.,
     * the existing record with the largest timestamp not exceeding the provided
     * timestamp bound).
     * <p>
     * See {@link VersionedKeyValueStore#get(Object, long)} for the semantics.
     *
     * @param key           The key to fetch
     * @param asOfTimestamp The timestamp bound. This bound is inclusive.
     * @return The value, timestamp, and headers of the record associated with this key
     *         as of the provided timestamp, or {@code null} if no such record exists.
     * @throws NullPointerException       If null is used for key.
     * @throws InvalidStateStoreException if the store is not initialized
     */
    VersionedRecordWithHeaders<V> get(K key, long asOfTimestamp);
}
