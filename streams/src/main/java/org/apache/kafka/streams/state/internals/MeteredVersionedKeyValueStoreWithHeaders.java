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

import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.common.utils.Time;
import org.apache.kafka.streams.errors.ProcessorStateException;
import org.apache.kafka.streams.kstream.internals.WrappingNullableUtils;
import org.apache.kafka.streams.processor.StateStore;
import org.apache.kafka.streams.processor.StateStoreContext;
import org.apache.kafka.streams.processor.internals.ProcessorContextUtils;
import org.apache.kafka.streams.processor.internals.SerdeGetter;
import org.apache.kafka.streams.query.Position;
import org.apache.kafka.streams.query.PositionBound;
import org.apache.kafka.streams.query.Query;
import org.apache.kafka.streams.query.QueryConfig;
import org.apache.kafka.streams.query.QueryResult;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.streams.state.StateSerdes;
import org.apache.kafka.streams.state.ValueTimestampHeaders;
import org.apache.kafka.streams.state.VersionedBytesStore;
import org.apache.kafka.streams.state.VersionedKeyValueStoreWithHeaders;
import org.apache.kafka.streams.state.VersionedRecordWithHeaders;

import java.util.Map;
import java.util.Objects;

import static org.apache.kafka.streams.processor.internals.metrics.StreamsMetricsImpl.maybeMeasureLatency;

/**
 * A metered {@link VersionedKeyValueStoreWithHeaders} wrapper that is used for recording operation
 * metrics, and hence its inner {@link VersionedBytesStore} implementation does not need to provide
 * its own metrics collecting functionality. This is the headers-aware counterpart of
 * {@link MeteredVersionedKeyValueStore}.
 * <p>
 * Byte format exchanged with the inner {@link VersionedBytesStore}:
 * <ul>
 *   <li>{@code put(key, value, timestamp)} receives {@code [headersSize(varint)][headers][value]}
 *       (or {@code null} for a delete); the timestamp is passed separately.</li>
 *   <li>{@code get(key)}, {@code get(key, asOfTimestamp)} and {@code delete(key, timestamp)} return the
 *       {@link ValueTimestampHeaders} format {@code [headersSize(varint)][headers][timestamp(8)][value]}.</li>
 * </ul>
 * Note that no {@link VersionedBytesStore} returns this format yet: {@link VersionedKeyValueToBytesStoreAdapter}
 * returns {@code [timestamp(8)][value]}. A headers-aware adapter and store are added in a follow-up.
 *
 * @param <K> The key type
 * @param <V> The (raw) value type
 */
public class MeteredVersionedKeyValueStoreWithHeaders<K, V>
    extends WrappedStateStore<VersionedBytesStore, K, V>
    implements VersionedKeyValueStoreWithHeaders<K, V> {

    private final MeteredVersionedKeyValueStoreWithHeadersInternal internal;

    MeteredVersionedKeyValueStoreWithHeaders(
        final VersionedBytesStore inner,
        final String metricScope,
        final Time time,
        final Serde<K> keySerde,
        final Serde<V> valueSerde
    ) {
        super(inner);
        internal = new MeteredVersionedKeyValueStoreWithHeadersInternal(inner, metricScope, time, keySerde, valueSerde);
    }

    /**
     * Same reasoning as {@code MeteredVersionedKeyValueStore.MeteredVersionedKeyValueStoreInternal}:
     * {@link VersionedKeyValueStoreWithHeaders} and {@link KeyValueStore} have conflicting method
     * signatures, so an internal {@link MeteredKeyValueStore} instance is used to reuse its metrics
     * and serde handling instead of inheriting from it.
     */
    private class MeteredVersionedKeyValueStoreWithHeadersInternal
        extends MeteredKeyValueStore<K, ValueTimestampHeaders<V>> {

        private final VersionedBytesStore inner;
        private final Serde<V> plainValueSerde;
        private StateSerdes<K, V> plainValueSerdes;

        MeteredVersionedKeyValueStoreWithHeadersInternal(
            final VersionedBytesStore inner,
            final String metricScope,
            final Time time,
            final Serde<K> keySerde,
            final Serde<V> valueSerde
        ) {
            super(
                inner,
                metricScope,
                time,
                keySerde,
                valueSerde == null
                    ? null
                    : new ValueTimestampHeadersSerde<>(valueSerde)
            );
            this.inner = inner;
            this.plainValueSerde = valueSerde;
        }

        // cannot be named `put`, as it would clash with `KeyValueStore#put(Object, Object)`
        long putVersioned(final K key, final ValueTimestampHeaders<V> value) {
            Objects.requireNonNull(key, "key cannot be null");
            Objects.requireNonNull(value, "value cannot be null");
            try {
                final long validTo = maybeMeasureLatency(
                    () -> {
                        // a tombstone does not store headers, so it uses a copy, so that a header-aware key
                        // serializer cannot modify the passed-in headers (e.g. the input record's headers)
                        final Headers headers = value.value() == null
                            ? new RecordHeaders(value.headers())
                            : value.headers();
                        // the key and the value are serialized before the headers, so that headers a
                        // header-aware serializer adds are stored as well
                        final Bytes rawKey = serializeKey(key, headers);
                        final byte[] rawValue = value.value() == null
                            ? null
                            : Utils.rawValueWithHeaders(plainValueSerdes.rawValue(value.value(), headers), headers);
                        return inner.put(rawKey, rawValue, value.timestamp());
                    },
                    time,
                    putSensor
                );
                maybeRecordE2ELatency();
                return validTo;
            } catch (final ProcessorStateException e) {
                final String message = String.format(e.getMessage(), key, value);
                throw new ProcessorStateException(message, e);
            }
        }

        public ValueTimestampHeaders<V> get(final K key, final long asOfTimestamp) {
            Objects.requireNonNull(key, "key cannot be null");
            try {
                return maybeMeasureLatency(() -> deserializeValue(inner.get(serializeKey(key), asOfTimestamp)), time, getSensor);
            } catch (final ProcessorStateException e) {
                final String message = String.format(e.getMessage(), key);
                throw new ProcessorStateException(message, e);
            }
        }

        public ValueTimestampHeaders<V> delete(final K key, final long timestamp) {
            Objects.requireNonNull(key, "key cannot be null");
            // use a copy of the input record's headers, so that a header-aware key serializer
            // cannot modify the headers of the record that is currently processed
            final Headers deleteHeaders = new RecordHeaders(internalContext.headers());
            try {
                return maybeMeasureLatency(
                    () -> deserializeValue(inner.delete(serializeKey(key, deleteHeaders), timestamp)),
                    time,
                    deleteSensor
                );
            } catch (final ProcessorStateException e) {
                final String message = String.format(e.getMessage(), key);
                throw new ProcessorStateException(message, e);
            }
        }

        private Bytes serializeKey(final K key, final Headers headers) {
            return Bytes.wrap(serdes.rawKey(key, headers));
        }

        @Override
        public <R> QueryResult<R> query(
            final Query<R> query,
            final PositionBound positionBound,
            final QueryConfig config
        ) {
            // IQv2 support for versioned stores with headers is not implemented yet
            return QueryResult.forUnknownQueryType(query, this);
        }

        @SuppressWarnings("unchecked")
        @Override
        protected Serde<ValueTimestampHeaders<V>> prepareValueSerdeForStore(
            final Serde<ValueTimestampHeaders<V>> valueSerde,
            final SerdeGetter getter
        ) {
            if (valueSerde == null) {
                return new ValueTimestampHeadersSerde<>((Serde<V>) getter.valueSerde());
            } else {
                return super.prepareValueSerdeForStore(valueSerde, getter);
            }
        }

        @Override
        protected void initStoreSerde(final StateStoreContext context) {
            super.initStoreSerde(context);

            // additionally init raw value serde
            final String storeName = super.name();
            final String changelogTopic = ProcessorContextUtils.changelogFor(context, storeName, Boolean.FALSE);
            plainValueSerdes = StoreSerdeInitializer.prepareStoreSerde(
                context,
                storeName,
                changelogTopic,
                keySerde,
                plainValueSerde,
                WrappingNullableUtils::prepareValueSerde
            );
        }
    }

    @Override
    public long put(final K key, final ValueTimestampHeaders<V> value) {
        return internal.putVersioned(key, value);
    }

    @Override
    public VersionedRecordWithHeaders<V> delete(final K key, final long timestamp) {
        return toVersionedRecord(internal.delete(key, timestamp));
    }

    @Override
    public VersionedRecordWithHeaders<V> get(final K key) {
        return toVersionedRecord(internal.get(key));
    }

    @Override
    public VersionedRecordWithHeaders<V> get(final K key, final long asOfTimestamp) {
        return toVersionedRecord(internal.get(key, asOfTimestamp));
    }

    private static <V> VersionedRecordWithHeaders<V> toVersionedRecord(final ValueTimestampHeaders<V> valueTimestampHeaders) {
        return valueTimestampHeaders == null
            ? null
            : new VersionedRecordWithHeaders<>(
                valueTimestampHeaders.value(),
                valueTimestampHeaders.timestamp(),
                valueTimestampHeaders.headers()
            );
    }

    @Override
    public String name() {
        return internal.name();
    }

    @Override
    public void init(final StateStoreContext stateStoreContext, final StateStore root) {
        internal.init(stateStoreContext, root);
    }

    @Override
    public void commit(final Map<TopicPartition, Long> changelogOffsets) {
        internal.commit(changelogOffsets);
    }

    @Override
    public void close() {
        internal.close();
    }

    @Override
    public boolean persistent() {
        return internal.persistent();
    }

    @Override
    public boolean isOpen() {
        return internal.isOpen();
    }

    @Override
    public <R> QueryResult<R> query(final Query<R> query, final PositionBound positionBound, final QueryConfig config) {
        return internal.query(query, positionBound, config);
    }

    @Override
    public Position getPosition() {
        return internal.getPosition();
    }
}
