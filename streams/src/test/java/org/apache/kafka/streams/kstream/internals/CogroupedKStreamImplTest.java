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
package org.apache.kafka.streams.kstream.internals;

import org.apache.kafka.common.serialization.IntegerDeserializer;
import org.apache.kafka.common.serialization.IntegerSerializer;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.apache.kafka.streams.TopologyTestDriver;
import org.apache.kafka.streams.TopologyTestDriverBuilder;
import org.apache.kafka.streams.kstream.Aggregator;
import org.apache.kafka.streams.kstream.CogroupedKStream;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.Initializer;
import org.apache.kafka.streams.kstream.KGroupedStream;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.KTable;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Named;
import org.apache.kafka.streams.kstream.SessionWindows;
import org.apache.kafka.streams.kstream.SlidingWindows;
import org.apache.kafka.streams.kstream.Window;
import org.apache.kafka.streams.kstream.Windows;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.streams.test.TestRecord;
import org.apache.kafka.test.MockAggregator;
import org.apache.kafka.test.MockInitializer;
import org.apache.kafka.test.MockValueJoiner;
import org.apache.kafka.test.StreamsTestUtils;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Properties;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class CogroupedKStreamImplTest {
    private final Consumed<String, String> stringConsumed = Consumed.with(Serdes.String(), Serdes.String());
    private static final String TOPIC = "topic";
    private static final String OUTPUT = "output";
    private KGroupedStream<String, String> groupedStream;
    private CogroupedKStream<String, String> cogroupedStream;

    private final Properties props = StreamsTestUtils.getStreamsConfig(Serdes.String(), Serdes.String());

    private static final Aggregator<String, String, String> STRING_AGGREGATOR =
        (key, value, aggregate) -> aggregate + value;

    private static final Initializer<String> STRING_INITIALIZER = () -> "";

    private static final Aggregator<String, String, Integer> STRING_SUM_AGGREGATOR =
        (key, value, aggregate) -> aggregate + Integer.parseInt(value);

    private static final Aggregator<? super String, ? super Integer, Integer> SUM_AGGREGATOR =
        (key, value, aggregate) -> aggregate + value;

    private static final Initializer<Integer> SUM_INITIALIZER = () -> 0;


    private void setup(final boolean withHeaders) {
        StreamsTestUtils.maybeSetDslStoreFormatHeaders(props, withHeaders);
        final StreamsBuilder builder = new StreamsBuilder();
        final KStream<String, String> stream = builder.stream(TOPIC, Consumed.with(Serdes.String(), Serdes.String()));

        groupedStream = stream.groupByKey(Grouped.with(Serdes.String(), Serdes.String()));
        cogroupedStream = groupedStream.cogroup(MockAggregator.TOSTRING_ADDER);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void shouldThrowNPEInCogroupIfKGroupedStreamIsNull(final boolean withHeaders) {
        setup(withHeaders);
        assertThrows(NullPointerException.class, () -> cogroupedStream.cogroup(null, MockAggregator.TOSTRING_ADDER));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void shouldNotHaveNullAggregatorOnCogroup(final boolean withHeaders) {
        setup(withHeaders);
        assertThrows(NullPointerException.class, () -> cogroupedStream.cogroup(groupedStream, null));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void shouldNotHaveNullInitializerOnAggregate(final boolean withHeaders) {
        setup(withHeaders);
        assertThrows(NullPointerException.class, () -> cogroupedStream.aggregate(null));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void shouldNotHaveNullInitializerOnAggregateWitNamed(final boolean withHeaders) {
        setup(withHeaders);
        assertThrows(NullPointerException.class, () -> cogroupedStream.aggregate(null, Named.as("name")));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void shouldNotHaveNullInitializerOnAggregateWitMaterialized(final boolean withHeaders) {
        setup(withHeaders);
        assertThrows(NullPointerException.class, () -> cogroupedStream.aggregate(null, Materialized.as("store")));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void shouldNotHaveNullInitializerOnAggregateWitNamedAndMaterialized(final boolean withHeaders) {
        setup(withHeaders);
        assertThrows(NullPointerException.class, () -> cogroupedStream.aggregate(null, Named.as("name"), Materialized.as("store")));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void shouldNotHaveNullNamedOnAggregate(final boolean withHeaders) {
        setup(withHeaders);
        assertThrows(NullPointerException.class, () -> cogroupedStream.aggregate(STRING_INITIALIZER, (Named) null));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void shouldNotHaveNullMaterializedOnAggregate(final boolean withHeaders) {
        setup(withHeaders);
        assertThrows(NullPointerException.class, () -> cogroupedStream.aggregate(STRING_INITIALIZER, (Materialized<String, String, KeyValueStore<Bytes, byte[]>>) null));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void shouldNotHaveNullNamedOnAggregateWithMaterialized(final boolean withHeaders) {
        setup(withHeaders);
        assertThrows(NullPointerException.class, () -> cogroupedStream.aggregate(STRING_INITIALIZER,  null,  Materialized.as("store")));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void shouldNotHaveNullMaterializedOnAggregateWithNames(final boolean withHeaders) {
        setup(withHeaders);
        assertThrows(NullPointerException.class, () -> cogroupedStream.aggregate(STRING_INITIALIZER, Named.as("name"), null));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void shouldNotHaveNullWindowOnWindowedByTime(final boolean withHeaders) {
        setup(withHeaders);
        assertThrows(NullPointerException.class, () -> cogroupedStream.windowedBy((Windows<? extends Window>) null));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void shouldNotHaveNullWindowOnWindowedBySession(final boolean withHeaders) {
        setup(withHeaders);
        assertThrows(NullPointerException.class, () -> cogroupedStream.windowedBy((SessionWindows) null));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void shouldNotHaveNullWindowOnWindowedBySliding(final boolean withHeaders) {
        setup(withHeaders);
        assertThrows(NullPointerException.class, () -> cogroupedStream.windowedBy((SlidingWindows) null));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void shouldNameProcessorsAndStoreBasedOnNamedParameter(final boolean withHeaders) {
        setup(withHeaders);
        final StreamsBuilder builder = new StreamsBuilder();

        final KStream<String, String> stream1 = builder.stream("one", stringConsumed);
        final KStream<String, String> test2 = builder.stream("two", stringConsumed);

        final KGroupedStream<String, String> groupedOne = stream1.groupByKey();
        final KGroupedStream<String, String> groupedTwo = test2.groupByKey();

        final KTable<String, String> customers = groupedOne
            .cogroup(STRING_AGGREGATOR)
            .cogroup(groupedTwo, STRING_AGGREGATOR)
            .aggregate(STRING_INITIALIZER, Named.as("test"), Materialized.as("store"));

        customers.toStream().to(OUTPUT);

        final String topologyDescription = builder.build().describe().toString();

        assertEquals(
            "Topologies:\n" +
                "   Sub-topology: 0\n" +
                "    Source: KSTREAM-SOURCE-0000000000 (topics: [one])\n" +
                "      --> test-cogroup-agg-0\n" +
                "    Source: KSTREAM-SOURCE-0000000001 (topics: [two])\n" +
                "      --> test-cogroup-agg-1\n" +
                "    Processor: test-cogroup-agg-0 (stores: [store])\n" +
                "      --> test-cogroup-merge\n" +
                "      <-- KSTREAM-SOURCE-0000000000\n" +
                "    Processor: test-cogroup-agg-1 (stores: [store])\n" +
                "      --> test-cogroup-merge\n" +
                "      <-- KSTREAM-SOURCE-0000000001\n" +
                "    Processor: test-cogroup-merge (stores: [])\n" +
                "      --> KTABLE-TOSTREAM-0000000005\n" +
                "      <-- test-cogroup-agg-0, test-cogroup-agg-1\n" +
                "    Processor: KTABLE-TOSTREAM-0000000005 (stores: [])\n" +
                "      --> KSTREAM-SINK-0000000006\n" +
                "      <-- test-cogroup-merge\n" +
                "    Sink: KSTREAM-SINK-0000000006 (topic: output)\n" +
                "      <-- KTABLE-TOSTREAM-0000000005\n\n",
            topologyDescription);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void shouldNameRepartitionTopic(final boolean withHeaders) {
        setup(withHeaders);
        final StreamsBuilder builder = new StreamsBuilder();

        final KStream<String, String> stream1 = builder.stream("one", stringConsumed);
        final KStream<String, String> test2 = builder.stream("two", stringConsumed);

        final KGroupedStream<String, String> groupedOne = stream1.map((k, v) -> new KeyValue<>(v, k)).groupByKey(Grouped.as("repartition-test"));
        final KGroupedStream<String, String> groupedTwo = test2.groupByKey();

        final KTable<String, String> customers = groupedOne
                .cogroup(STRING_AGGREGATOR)
                .cogroup(groupedTwo, STRING_AGGREGATOR)
                .aggregate(STRING_INITIALIZER);

        customers.toStream().to(OUTPUT);

        final String topologyDescription = builder.build().describe().toString();

        assertEquals(
                "Topologies:\n" +
                        "   Sub-topology: 0\n" +
                        "    Source: KSTREAM-SOURCE-0000000000 (topics: [one])\n" +
                        "      --> KSTREAM-MAP-0000000002\n" +
                        "    Processor: KSTREAM-MAP-0000000002 (stores: [])\n" +
                        "      --> repartition-test-repartition-filter\n" +
                        "      <-- KSTREAM-SOURCE-0000000000\n" +
                        "    Processor: repartition-test-repartition-filter (stores: [])\n" +
                        "      --> repartition-test-repartition-sink\n" +
                        "      <-- KSTREAM-MAP-0000000002\n" +
                        "    Sink: repartition-test-repartition-sink (topic: repartition-test-repartition)\n" +
                        "      <-- repartition-test-repartition-filter\n\n" +
                        "  Sub-topology: 1\n" +
                        "    Source: KSTREAM-SOURCE-0000000001 (topics: [two])\n" +
                        "      --> COGROUPKSTREAM-AGGREGATE-0000000008\n" +
                        "    Source: repartition-test-repartition-source (topics: [repartition-test-repartition])\n" +
                        "      --> COGROUPKSTREAM-AGGREGATE-0000000007\n" +
                        "    Processor: COGROUPKSTREAM-AGGREGATE-0000000007 (stores: [COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000003])\n" +
                        "      --> COGROUPKSTREAM-MERGE-0000000009\n" +
                        "      <-- repartition-test-repartition-source\n" +
                        "    Processor: COGROUPKSTREAM-AGGREGATE-0000000008 (stores: [COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000003])\n" +
                        "      --> COGROUPKSTREAM-MERGE-0000000009\n" +
                        "      <-- KSTREAM-SOURCE-0000000001\n" +
                        "    Processor: COGROUPKSTREAM-MERGE-0000000009 (stores: [])\n" +
                        "      --> KTABLE-TOSTREAM-0000000010\n" +
                        "      <-- COGROUPKSTREAM-AGGREGATE-0000000007, COGROUPKSTREAM-AGGREGATE-0000000008\n" +
                        "    Processor: KTABLE-TOSTREAM-0000000010 (stores: [])\n" +
                        "      --> KSTREAM-SINK-0000000011\n" +
                        "      <-- COGROUPKSTREAM-MERGE-0000000009\n" +
                        "    Sink: KSTREAM-SINK-0000000011 (topic: output)\n" +
                        "      <-- KTABLE-TOSTREAM-0000000010\n\n",
                topologyDescription);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void shouldInsertRepartitionsTopicForUpstreamKeyModification(final boolean withHeaders) {
        setup(withHeaders);
        final StreamsBuilder builder = new StreamsBuilder();
        final KStream<String, String> stream1 = builder.stream("one", stringConsumed);
        final KStream<String, String> test2 = builder.stream("two", stringConsumed);

        final KGroupedStream<String, String> groupedOne = stream1.map((k, v) -> new KeyValue<>(v, k)).groupByKey();
        final KGroupedStream<String, String> groupedTwo = test2.groupByKey();

        final KTable<String, String> customers = groupedOne
                .cogroup(STRING_AGGREGATOR)
                .cogroup(groupedTwo, STRING_AGGREGATOR)
                .aggregate(STRING_INITIALIZER, Named.as("test"), Materialized.as("store"));

        customers.toStream().to(OUTPUT);

        final String topologyDescription = builder.build().describe().toString();

        assertEquals(
                "Topologies:\n" +
                        "   Sub-topology: 0\n" +
                        "    Source: KSTREAM-SOURCE-0000000000 (topics: [one])\n" +
                        "      --> KSTREAM-MAP-0000000002\n" +
                        "    Processor: KSTREAM-MAP-0000000002 (stores: [])\n" +
                        "      --> store-repartition-filter\n" +
                        "      <-- KSTREAM-SOURCE-0000000000\n" +
                        "    Processor: store-repartition-filter (stores: [])\n" +
                        "      --> store-repartition-sink\n" +
                        "      <-- KSTREAM-MAP-0000000002\n" +
                        "    Sink: store-repartition-sink (topic: store-repartition)\n" +
                        "      <-- store-repartition-filter\n\n" +
                        "  Sub-topology: 1\n" +
                        "    Source: KSTREAM-SOURCE-0000000001 (topics: [two])\n" +
                        "      --> test-cogroup-agg-1\n" +
                        "    Source: store-repartition-source (topics: [store-repartition])\n" +
                        "      --> test-cogroup-agg-0\n" +
                        "    Processor: test-cogroup-agg-0 (stores: [store])\n" +
                        "      --> test-cogroup-merge\n" +
                        "      <-- store-repartition-source\n" +
                        "    Processor: test-cogroup-agg-1 (stores: [store])\n" +
                        "      --> test-cogroup-merge\n" +
                        "      <-- KSTREAM-SOURCE-0000000001\n" +
                        "    Processor: test-cogroup-merge (stores: [])\n" +
                        "      --> KTABLE-TOSTREAM-0000000009\n" +
                        "      <-- test-cogroup-agg-0, test-cogroup-agg-1\n" +
                        "    Processor: KTABLE-TOSTREAM-0000000009 (stores: [])\n" +
                        "      --> KSTREAM-SINK-0000000010\n" +
                        "      <-- test-cogroup-merge\n" +
                        "    Sink: KSTREAM-SINK-0000000010 (topic: output)\n" +
                        "      <-- KTABLE-TOSTREAM-0000000009\n\n",
                topologyDescription);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void shouldInsertRepartitionsTopicForEachUpstreamKeyModification(final boolean withHeaders) {
        setup(withHeaders);
        final StreamsBuilder builder = new StreamsBuilder();

        final KStream<String, String> stream1 = builder.stream("one", stringConsumed);
        final KStream<String, String> stream2 = builder.stream("two", stringConsumed);
        final KStream<String, String> stream3 = builder.stream("three", stringConsumed);

        final KGroupedStream<String, String> groupedOne = stream1.map((k, v) -> new KeyValue<>(v, k)).groupByKey();
        final KGroupedStream<String, String> groupedTwo = stream2.map((k, v) -> new KeyValue<>(v, k)).groupByKey(Grouped.as("repartition-test"));
        final KGroupedStream<String, String> groupedThree = stream3.map((k, v) -> new KeyValue<>(v, k)).groupByKey();

        final KTable<String, String> customers = groupedOne
                .cogroup(STRING_AGGREGATOR)
                .cogroup(groupedTwo, STRING_AGGREGATOR)
                .cogroup(groupedThree, STRING_AGGREGATOR)
                .aggregate(STRING_INITIALIZER);

        customers.toStream().to(OUTPUT);

        final String topologyDescription = builder.build().describe().toString();

        assertEquals(
                "Topologies:\n" +
                        "   Sub-topology: 0\n" +
                        "    Source: KSTREAM-SOURCE-0000000000 (topics: [one])\n" +
                        "      --> KSTREAM-MAP-0000000003\n" +
                        "    Processor: KSTREAM-MAP-0000000003 (stores: [])\n" +
                        "      --> COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000006-repartition-filter\n" +
                        "      <-- KSTREAM-SOURCE-0000000000\n" +
                        "    Processor: COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000006-repartition-filter (stores: [])\n" +
                        "      --> COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000006-repartition-sink\n" +
                        "      <-- KSTREAM-MAP-0000000003\n" +
                        "    Sink: COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000006-repartition-sink (topic: COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000006-repartition)\n" +
                        "      <-- COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000006-repartition-filter\n\n" +
                        "  Sub-topology: 1\n" +
                        "    Source: KSTREAM-SOURCE-0000000001 (topics: [two])\n" +
                        "      --> KSTREAM-MAP-0000000004\n" +
                        "    Processor: KSTREAM-MAP-0000000004 (stores: [])\n" +
                        "      --> repartition-test-repartition-filter\n" +
                        "      <-- KSTREAM-SOURCE-0000000001\n" +
                        "    Processor: repartition-test-repartition-filter (stores: [])\n" +
                        "      --> repartition-test-repartition-sink\n" +
                        "      <-- KSTREAM-MAP-0000000004\n" +
                        "    Sink: repartition-test-repartition-sink (topic: repartition-test-repartition)\n" +
                        "      <-- repartition-test-repartition-filter\n\n" +
                        "  Sub-topology: 2\n" +
                        "    Source: KSTREAM-SOURCE-0000000002 (topics: [three])\n" +
                        "      --> KSTREAM-MAP-0000000005\n" +
                        "    Processor: KSTREAM-MAP-0000000005 (stores: [])\n" +
                        "      --> COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000006-1-repartition-filter\n" +
                        "      <-- KSTREAM-SOURCE-0000000002\n" +
                        "    Processor: COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000006-1-repartition-filter (stores: [])\n" +
                        "      --> COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000006-1-repartition-sink\n" +
                        "      <-- KSTREAM-MAP-0000000005\n" +
                        "    Sink: COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000006-1-repartition-sink (topic: COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000006-1-repartition)\n" +
                        "      <-- COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000006-1-repartition-filter\n\n" +
                        "  Sub-topology: 3\n" +
                        "    Source: COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000006-1-repartition-source (topics: [COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000006-1-repartition])\n" +
                        "      --> COGROUPKSTREAM-AGGREGATE-0000000018\n" +
                        "    Source: COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000006-repartition-source (topics: [COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000006-repartition])\n" +
                        "      --> COGROUPKSTREAM-AGGREGATE-0000000016\n" +
                        "    Source: repartition-test-repartition-source (topics: [repartition-test-repartition])\n" +
                        "      --> COGROUPKSTREAM-AGGREGATE-0000000017\n" +
                        "    Processor: COGROUPKSTREAM-AGGREGATE-0000000016 (stores: [COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000006])\n" +
                        "      --> COGROUPKSTREAM-MERGE-0000000019\n" +
                        "      <-- COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000006-repartition-source\n" +
                        "    Processor: COGROUPKSTREAM-AGGREGATE-0000000017 (stores: [COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000006])\n" +
                        "      --> COGROUPKSTREAM-MERGE-0000000019\n" +
                        "      <-- repartition-test-repartition-source\n" +
                        "    Processor: COGROUPKSTREAM-AGGREGATE-0000000018 (stores: [COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000006])\n" +
                        "      --> COGROUPKSTREAM-MERGE-0000000019\n" +
                        "      <-- COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000006-1-repartition-source\n" +
                        "    Processor: COGROUPKSTREAM-MERGE-0000000019 (stores: [])\n" +
                        "      --> KTABLE-TOSTREAM-0000000020\n" +
                        "      <-- COGROUPKSTREAM-AGGREGATE-0000000016, COGROUPKSTREAM-AGGREGATE-0000000017, COGROUPKSTREAM-AGGREGATE-0000000018\n" +
                        "    Processor: KTABLE-TOSTREAM-0000000020 (stores: [])\n" +
                        "      --> KSTREAM-SINK-0000000021\n" +
                        "      <-- COGROUPKSTREAM-MERGE-0000000019\n" +
                        "    Sink: KSTREAM-SINK-0000000021 (topic: output)\n" +
                        "      <-- KTABLE-TOSTREAM-0000000020\n\n",
                topologyDescription);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void shouldInsertRepartitionsTopicForUpstreamKeyModificationWithGroupedReusedInSameCogroups(final boolean withHeaders) {
        setup(withHeaders);
        final StreamsBuilder builder = new StreamsBuilder();

        final KStream<String, String> stream1 = builder.stream("one", stringConsumed);
        final KStream<String, String> stream2 = builder.stream("two", stringConsumed);

        final KGroupedStream<String, String> groupedOne = stream1.map((k, v) -> new KeyValue<>(v, k)).groupByKey();
        final KGroupedStream<String, String> groupedTwo = stream2.groupByKey();

        final KTable<String, String> cogroupedTwo = groupedOne
                .cogroup(STRING_AGGREGATOR)
                .cogroup(groupedTwo, STRING_AGGREGATOR)
                .aggregate(STRING_INITIALIZER);

        final KTable<String, String> cogroupedOne = groupedOne
                .cogroup(STRING_AGGREGATOR)
                .cogroup(groupedTwo, STRING_AGGREGATOR)
                .aggregate(STRING_INITIALIZER);

        cogroupedOne.toStream().to(OUTPUT);
        cogroupedTwo.toStream().to("OUTPUT2");

        final String topologyDescription = builder.build().describe().toString();

        assertEquals(
                "Topologies:\n" +
                        "   Sub-topology: 0\n" +
                        "    Source: KSTREAM-SOURCE-0000000000 (topics: [one])\n" +
                        "      --> KSTREAM-MAP-0000000002\n" +
                        "    Processor: KSTREAM-MAP-0000000002 (stores: [])\n" +
                        "      --> COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000010-repartition-filter, COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000003-repartition-filter\n" +
                        "      <-- KSTREAM-SOURCE-0000000000\n" +
                        "    Processor: COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000003-repartition-filter (stores: [])\n" +
                        "      --> COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000003-repartition-sink\n" +
                        "      <-- KSTREAM-MAP-0000000002\n" +
                        "    Processor: COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000010-repartition-filter (stores: [])\n" +
                        "      --> COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000010-repartition-sink\n" +
                        "      <-- KSTREAM-MAP-0000000002\n" +
                        "    Sink: COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000003-repartition-sink (topic: COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000003-repartition)\n" +
                        "      <-- COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000003-repartition-filter\n" +
                        "    Sink: COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000010-repartition-sink (topic: COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000010-repartition)\n" +
                        "      <-- COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000010-repartition-filter\n\n" +
                        "  Sub-topology: 1\n" +
                        "    Source: KSTREAM-SOURCE-0000000001 (topics: [two])\n" +
                        "      --> COGROUPKSTREAM-AGGREGATE-0000000008, COGROUPKSTREAM-AGGREGATE-0000000015\n" +
                        "    Source: COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000003-repartition-source (topics: [COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000003-repartition])\n" +
                        "      --> COGROUPKSTREAM-AGGREGATE-0000000007\n" +
                        "    Source: COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000010-repartition-source (topics: [COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000010-repartition])\n" +
                        "      --> COGROUPKSTREAM-AGGREGATE-0000000014\n" +
                        "    Processor: COGROUPKSTREAM-AGGREGATE-0000000007 (stores: [COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000003])\n" +
                        "      --> COGROUPKSTREAM-MERGE-0000000009\n" +
                        "      <-- COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000003-repartition-source\n" +
                        "    Processor: COGROUPKSTREAM-AGGREGATE-0000000008 (stores: [COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000003])\n" +
                        "      --> COGROUPKSTREAM-MERGE-0000000009\n" +
                        "      <-- KSTREAM-SOURCE-0000000001\n" +
                        "    Processor: COGROUPKSTREAM-AGGREGATE-0000000014 (stores: [COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000010])\n" +
                        "      --> COGROUPKSTREAM-MERGE-0000000016\n" +
                        "      <-- COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000010-repartition-source\n" +
                        "    Processor: COGROUPKSTREAM-AGGREGATE-0000000015 (stores: [COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000010])\n" +
                        "      --> COGROUPKSTREAM-MERGE-0000000016\n" +
                        "      <-- KSTREAM-SOURCE-0000000001\n" +
                        "    Processor: COGROUPKSTREAM-MERGE-0000000009 (stores: [])\n" +
                        "      --> KTABLE-TOSTREAM-0000000019\n" +
                        "      <-- COGROUPKSTREAM-AGGREGATE-0000000007, COGROUPKSTREAM-AGGREGATE-0000000008\n" +
                        "    Processor: COGROUPKSTREAM-MERGE-0000000016 (stores: [])\n" +
                        "      --> KTABLE-TOSTREAM-0000000017\n" +
                        "      <-- COGROUPKSTREAM-AGGREGATE-0000000014, COGROUPKSTREAM-AGGREGATE-0000000015\n" +
                        "    Processor: KTABLE-TOSTREAM-0000000017 (stores: [])\n" +
                        "      --> KSTREAM-SINK-0000000018\n" +
                        "      <-- COGROUPKSTREAM-MERGE-0000000016\n" +
                        "    Processor: KTABLE-TOSTREAM-0000000019 (stores: [])\n" +
                        "      --> KSTREAM-SINK-0000000020\n" +
                        "      <-- COGROUPKSTREAM-MERGE-0000000009\n" +
                        "    Sink: KSTREAM-SINK-0000000018 (topic: output)\n" +
                        "      <-- KTABLE-TOSTREAM-0000000017\n" +
                        "    Sink: KSTREAM-SINK-0000000020 (topic: OUTPUT2)\n" +
                        "      <-- KTABLE-TOSTREAM-0000000019\n\n",
                topologyDescription);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void shouldInsertRepartitionsTopicForUpstreamKeyModificationWithGroupedReusedInSameCogroupsWithOptimization(final boolean withHeaders) {
        setup(withHeaders);
        props.setProperty(StreamsConfig.TOPOLOGY_OPTIMIZATION_CONFIG, StreamsConfig.OPTIMIZE);
        final StreamsBuilder builder = new StreamsBuilder();

        final KStream<String, String> stream1 = builder.stream("one", stringConsumed);
        final KStream<String, String> stream2 = builder.stream("two", stringConsumed);

        final KGroupedStream<String, String> groupedOne = stream1.map((k, v) -> new KeyValue<>(v, k)).groupByKey();
        final KGroupedStream<String, String> groupedTwo = stream2.groupByKey();

        final KTable<String, String> cogroupedTwo = groupedOne
                .cogroup(STRING_AGGREGATOR)
                .cogroup(groupedTwo, STRING_AGGREGATOR)
                .aggregate(STRING_INITIALIZER);

        final KTable<String, String> cogroupedOne = groupedOne
                .cogroup(STRING_AGGREGATOR)
                .cogroup(groupedTwo, STRING_AGGREGATOR)
                .aggregate(STRING_INITIALIZER);

        cogroupedOne.toStream().to(OUTPUT);
        cogroupedTwo.toStream().to("OUTPUT2");

        final String topologyDescription = builder.build(props).describe().toString();

        assertEquals(
                "Topologies:\n" +
                        "   Sub-topology: 0\n" +
                        "    Source: KSTREAM-SOURCE-0000000000 (topics: [one])\n" +
                        "      --> KSTREAM-MAP-0000000002\n" +
                        "    Processor: KSTREAM-MAP-0000000002 (stores: [])\n" +
                        "      --> COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000003-repartition-filter\n" +
                        "      <-- KSTREAM-SOURCE-0000000000\n" +
                        "    Processor: COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000003-repartition-filter (stores: [])\n" +
                        "      --> COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000003-repartition-sink\n" +
                        "      <-- KSTREAM-MAP-0000000002\n" +
                        "    Sink: COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000003-repartition-sink (topic: COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000003-repartition)\n" +
                        "      <-- COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000003-repartition-filter\n\n" +
                        "  Sub-topology: 1\n" +
                        "    Source: COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000003-repartition-source (topics: [COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000003-repartition])\n" +
                        "      --> COGROUPKSTREAM-AGGREGATE-0000000014, COGROUPKSTREAM-AGGREGATE-0000000007\n" +
                        "    Source: KSTREAM-SOURCE-0000000001 (topics: [two])\n" +
                        "      --> COGROUPKSTREAM-AGGREGATE-0000000015, COGROUPKSTREAM-AGGREGATE-0000000008\n" +
                        "    Processor: COGROUPKSTREAM-AGGREGATE-0000000007 (stores: [COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000003])\n" +
                        "      --> COGROUPKSTREAM-MERGE-0000000009\n" +
                        "      <-- COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000003-repartition-source\n" +
                        "    Processor: COGROUPKSTREAM-AGGREGATE-0000000008 (stores: [COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000003])\n" +
                        "      --> COGROUPKSTREAM-MERGE-0000000009\n" +
                        "      <-- KSTREAM-SOURCE-0000000001\n" +
                        "    Processor: COGROUPKSTREAM-AGGREGATE-0000000014 (stores: [COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000010])\n" +
                        "      --> COGROUPKSTREAM-MERGE-0000000016\n" +
                        "      <-- COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000003-repartition-source\n" +
                        "    Processor: COGROUPKSTREAM-AGGREGATE-0000000015 (stores: [COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000010])\n" +
                        "      --> COGROUPKSTREAM-MERGE-0000000016\n" +
                        "      <-- KSTREAM-SOURCE-0000000001\n" +
                        "    Processor: COGROUPKSTREAM-MERGE-0000000009 (stores: [])\n" +
                        "      --> KTABLE-TOSTREAM-0000000019\n" +
                        "      <-- COGROUPKSTREAM-AGGREGATE-0000000007, COGROUPKSTREAM-AGGREGATE-0000000008\n" +
                        "    Processor: COGROUPKSTREAM-MERGE-0000000016 (stores: [])\n" +
                        "      --> KTABLE-TOSTREAM-0000000017\n" +
                        "      <-- COGROUPKSTREAM-AGGREGATE-0000000014, COGROUPKSTREAM-AGGREGATE-0000000015\n" +
                        "    Processor: KTABLE-TOSTREAM-0000000017 (stores: [])\n" +
                        "      --> KSTREAM-SINK-0000000018\n" +
                        "      <-- COGROUPKSTREAM-MERGE-0000000016\n" +
                        "    Processor: KTABLE-TOSTREAM-0000000019 (stores: [])\n" +
                        "      --> KSTREAM-SINK-0000000020\n" +
                        "      <-- COGROUPKSTREAM-MERGE-0000000009\n" +
                        "    Sink: KSTREAM-SINK-0000000018 (topic: output)\n" +
                        "      <-- KTABLE-TOSTREAM-0000000017\n" +
                        "    Sink: KSTREAM-SINK-0000000020 (topic: OUTPUT2)\n" +
                        "      <-- KTABLE-TOSTREAM-0000000019\n\n",
                topologyDescription);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void shouldInsertRepartitionsTopicForUpstreamKeyModificationGroupedTwiceInSameCogroupWithOptimization(final boolean withHeaders) {
        setup(withHeaders);
        props.setProperty(StreamsConfig.TOPOLOGY_OPTIMIZATION_CONFIG, StreamsConfig.OPTIMIZE);
        final StreamsBuilder builder = new StreamsBuilder();

        final KStream<String, String> mapped = builder.stream("one", stringConsumed).map((k, v) -> new KeyValue<>(v, k));

        final KGroupedStream<String, String> groupedOne = mapped.groupByKey();
        final KGroupedStream<String, String> groupedTwo = mapped.groupByKey();

        final KTable<String, String> customers = groupedOne
                .cogroup(STRING_AGGREGATOR)
                .cogroup(groupedTwo, STRING_AGGREGATOR)
                .aggregate(STRING_INITIALIZER, Materialized.as("store"));

        customers.toStream().to(OUTPUT);

        final String topologyDescription = builder.build(props).describe().toString();

        assertEquals(
                "Topologies:\n" +
                        "   Sub-topology: 0\n" +
                        "    Source: KSTREAM-SOURCE-0000000000 (topics: [one])\n" +
                        "      --> KSTREAM-MAP-0000000001\n" +
                        "    Processor: KSTREAM-MAP-0000000001 (stores: [])\n" +
                        "      --> store-repartition-filter\n" +
                        "      <-- KSTREAM-SOURCE-0000000000\n" +
                        "    Processor: store-repartition-filter (stores: [])\n" +
                        "      --> store-repartition-sink\n" +
                        "      <-- KSTREAM-MAP-0000000001\n" +
                        "    Sink: store-repartition-sink (topic: store-repartition)\n" +
                        "      <-- store-repartition-filter\n\n" +
                        "  Sub-topology: 1\n" +
                        "    Source: store-repartition-source (topics: [store-repartition])\n" +
                        "      --> COGROUPKSTREAM-AGGREGATE-0000000008, COGROUPKSTREAM-AGGREGATE-0000000009\n" +
                        "    Processor: COGROUPKSTREAM-AGGREGATE-0000000008 (stores: [store])\n" +
                        "      --> COGROUPKSTREAM-MERGE-0000000010\n" +
                        "      <-- store-repartition-source\n" +
                        "    Processor: COGROUPKSTREAM-AGGREGATE-0000000009 (stores: [store])\n" +
                        "      --> COGROUPKSTREAM-MERGE-0000000010\n" +
                        "      <-- store-repartition-source\n" +
                        "    Processor: COGROUPKSTREAM-MERGE-0000000010 (stores: [])\n" +
                        "      --> KTABLE-TOSTREAM-0000000011\n" +
                        "      <-- COGROUPKSTREAM-AGGREGATE-0000000008, COGROUPKSTREAM-AGGREGATE-0000000009\n" +
                        "    Processor: KTABLE-TOSTREAM-0000000011 (stores: [])\n" +
                        "      --> KSTREAM-SINK-0000000012\n" +
                        "      <-- COGROUPKSTREAM-MERGE-0000000010\n" +
                        "    Sink: KSTREAM-SINK-0000000012 (topic: output)\n" +
                        "      <-- KTABLE-TOSTREAM-0000000011\n\n",
                topologyDescription);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void shouldInsertRepartitionsTopicForUpstreamKeyModificationWithGroupedReusedInDifferentCogroups(final boolean withHeaders) {
        setup(withHeaders);
        final StreamsBuilder builder = new StreamsBuilder();

        final KStream<String, String> stream1 = builder.stream("one", stringConsumed);
        final KStream<String, String> stream2 = builder.stream("two", stringConsumed);
        final KStream<String, String> stream3 = builder.stream("three", stringConsumed);

        final KGroupedStream<String, String> groupedOne = stream1.map((k, v) -> new KeyValue<>(v, k)).groupByKey();
        final KGroupedStream<String, String> groupedTwo = stream2.groupByKey();
        final KGroupedStream<String, String> groupedThree = stream3.groupByKey();

        groupedOne.cogroup(STRING_AGGREGATOR)
                .cogroup(groupedThree, STRING_AGGREGATOR)
                .aggregate(STRING_INITIALIZER);

        groupedOne.cogroup(STRING_AGGREGATOR)
                .cogroup(groupedTwo, STRING_AGGREGATOR)
                .aggregate(STRING_INITIALIZER);

        final String topologyDescription = builder.build().describe().toString();

        assertEquals(
                "Topologies:\n" +
                        "   Sub-topology: 0\n" +
                        "    Source: KSTREAM-SOURCE-0000000000 (topics: [one])\n" +
                        "      --> KSTREAM-MAP-0000000003\n" +
                        "    Processor: KSTREAM-MAP-0000000003 (stores: [])\n" +
                        "      --> COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000004-repartition-filter, COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000011-repartition-filter\n" +
                        "      <-- KSTREAM-SOURCE-0000000000\n" +
                        "    Processor: COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000004-repartition-filter (stores: [])\n" +
                        "      --> COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000004-repartition-sink\n" +
                        "      <-- KSTREAM-MAP-0000000003\n" +
                        "    Processor: COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000011-repartition-filter (stores: [])\n" +
                        "      --> COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000011-repartition-sink\n" +
                        "      <-- KSTREAM-MAP-0000000003\n" +
                        "    Sink: COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000004-repartition-sink (topic: COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000004-repartition)\n" +
                        "      <-- COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000004-repartition-filter\n" +
                        "    Sink: COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000011-repartition-sink (topic: COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000011-repartition)\n" +
                        "      <-- COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000011-repartition-filter\n\n" +
                        "  Sub-topology: 1\n" +
                        "    Source: COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000011-repartition-source (topics: [COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000011-repartition])\n" +
                        "      --> COGROUPKSTREAM-AGGREGATE-0000000015\n" +
                        "    Source: KSTREAM-SOURCE-0000000001 (topics: [two])\n" +
                        "      --> COGROUPKSTREAM-AGGREGATE-0000000016\n" +
                        "    Processor: COGROUPKSTREAM-AGGREGATE-0000000015 (stores: [COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000011])\n" +
                        "      --> COGROUPKSTREAM-MERGE-0000000017\n" +
                        "      <-- COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000011-repartition-source\n" +
                        "    Processor: COGROUPKSTREAM-AGGREGATE-0000000016 (stores: [COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000011])\n" +
                        "      --> COGROUPKSTREAM-MERGE-0000000017\n" +
                        "      <-- KSTREAM-SOURCE-0000000001\n" +
                        "    Processor: COGROUPKSTREAM-MERGE-0000000017 (stores: [])\n" +
                        "      --> none\n" +
                        "      <-- COGROUPKSTREAM-AGGREGATE-0000000015, COGROUPKSTREAM-AGGREGATE-0000000016\n\n" +
                        "  Sub-topology: 2\n" +
                        "    Source: COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000004-repartition-source (topics: [COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000004-repartition])\n" +
                        "      --> COGROUPKSTREAM-AGGREGATE-0000000008\n" +
                        "    Source: KSTREAM-SOURCE-0000000002 (topics: [three])\n" +
                        "      --> COGROUPKSTREAM-AGGREGATE-0000000009\n" +
                        "    Processor: COGROUPKSTREAM-AGGREGATE-0000000008 (stores: [COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000004])\n" +
                        "      --> COGROUPKSTREAM-MERGE-0000000010\n" +
                        "      <-- COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000004-repartition-source\n" +
                        "    Processor: COGROUPKSTREAM-AGGREGATE-0000000009 (stores: [COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000004])\n" +
                        "      --> COGROUPKSTREAM-MERGE-0000000010\n" +
                        "      <-- KSTREAM-SOURCE-0000000002\n" +
                        "    Processor: COGROUPKSTREAM-MERGE-0000000010 (stores: [])\n" +
                        "      --> none\n" +
                        "      <-- COGROUPKSTREAM-AGGREGATE-0000000008, COGROUPKSTREAM-AGGREGATE-0000000009\n\n",
                topologyDescription);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void shouldInsertRepartitionsTopicForUpstreamKeyModificationWithGroupedReusedInDifferentCogroupsWithOptimization(final boolean withHeaders) {
        setup(withHeaders);
        final StreamsBuilder builder = new StreamsBuilder();

        final Properties properties = new Properties();
        properties.setProperty(StreamsConfig.TOPOLOGY_OPTIMIZATION_CONFIG, StreamsConfig.OPTIMIZE);

        final KStream<String, String> stream1 = builder.stream("one", stringConsumed);
        final KStream<String, String> stream2 = builder.stream("two", stringConsumed);
        final KStream<String, String> stream3 = builder.stream("three", stringConsumed);

        final KGroupedStream<String, String> groupedOne = stream1.map((k, v) -> new KeyValue<>(v, k)).groupByKey();
        final KGroupedStream<String, String> groupedTwo = stream2.groupByKey();
        final KGroupedStream<String, String> groupedThree = stream3.groupByKey();

        groupedOne.cogroup(STRING_AGGREGATOR)
                .cogroup(groupedThree, STRING_AGGREGATOR)
                .aggregate(STRING_INITIALIZER);

        groupedOne.cogroup(STRING_AGGREGATOR)
                .cogroup(groupedTwo, STRING_AGGREGATOR)
                .aggregate(STRING_INITIALIZER);

        final String topologyDescription = builder.build(properties).describe().toString();

        assertEquals(
                "Topologies:\n" +
                        "   Sub-topology: 0\n" +
                        "    Source: KSTREAM-SOURCE-0000000000 (topics: [one])\n" +
                        "      --> KSTREAM-MAP-0000000003\n" +
                        "    Processor: KSTREAM-MAP-0000000003 (stores: [])\n" +
                        "      --> COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000004-repartition-filter\n" +
                        "      <-- KSTREAM-SOURCE-0000000000\n" +
                        "    Processor: COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000004-repartition-filter (stores: [])\n" +
                        "      --> COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000004-repartition-sink\n" +
                        "      <-- KSTREAM-MAP-0000000003\n" +
                        "    Sink: COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000004-repartition-sink (topic: COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000004-repartition)\n" +
                        "      <-- COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000004-repartition-filter\n\n" +
                        "  Sub-topology: 1\n" +
                        "    Source: COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000004-repartition-source (topics: [COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000004-repartition])\n" +
                        "      --> COGROUPKSTREAM-AGGREGATE-0000000008, COGROUPKSTREAM-AGGREGATE-0000000015\n" +
                        "    Source: KSTREAM-SOURCE-0000000001 (topics: [two])\n" +
                        "      --> COGROUPKSTREAM-AGGREGATE-0000000016\n" +
                        "    Source: KSTREAM-SOURCE-0000000002 (topics: [three])\n" +
                        "      --> COGROUPKSTREAM-AGGREGATE-0000000009\n" +
                        "    Processor: COGROUPKSTREAM-AGGREGATE-0000000008 (stores: [COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000004])\n" +
                        "      --> COGROUPKSTREAM-MERGE-0000000010\n" +
                        "      <-- COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000004-repartition-source\n" +
                        "    Processor: COGROUPKSTREAM-AGGREGATE-0000000009 (stores: [COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000004])\n" +
                        "      --> COGROUPKSTREAM-MERGE-0000000010\n" +
                        "      <-- KSTREAM-SOURCE-0000000002\n" +
                        "    Processor: COGROUPKSTREAM-AGGREGATE-0000000015 (stores: [COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000011])\n" +
                        "      --> COGROUPKSTREAM-MERGE-0000000017\n" +
                        "      <-- COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000004-repartition-source\n" +
                        "    Processor: COGROUPKSTREAM-AGGREGATE-0000000016 (stores: [COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000011])\n" +
                        "      --> COGROUPKSTREAM-MERGE-0000000017\n" +
                        "      <-- KSTREAM-SOURCE-0000000001\n" +
                        "    Processor: COGROUPKSTREAM-MERGE-0000000010 (stores: [])\n" +
                        "      --> none\n" +
                        "      <-- COGROUPKSTREAM-AGGREGATE-0000000008, COGROUPKSTREAM-AGGREGATE-0000000009\n" +
                        "    Processor: COGROUPKSTREAM-MERGE-0000000017 (stores: [])\n" +
                        "      --> none\n" +
                        "      <-- COGROUPKSTREAM-AGGREGATE-0000000015, COGROUPKSTREAM-AGGREGATE-0000000016\n\n",
                topologyDescription);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void shouldInsertRepartitionsTopicForUpstreamKeyModificationWithGroupedReused(final boolean withHeaders) {
        setup(withHeaders);
        final StreamsBuilder builder = new StreamsBuilder();

        final KStream<String, String> stream1 = builder.stream("one", stringConsumed);
        final KStream<String, String> stream2 = builder.stream("two", stringConsumed);

        final KGroupedStream<String, String> groupedOne = stream1.map((k, v) -> new KeyValue<>(v, k)).groupByKey();
        final KGroupedStream<String, String> groupedTwo = stream2.groupByKey();

        groupedOne.cogroup(STRING_AGGREGATOR)
                .cogroup(groupedTwo, STRING_AGGREGATOR)
                .aggregate(STRING_INITIALIZER);

        groupedOne.aggregate(STRING_INITIALIZER, STRING_AGGREGATOR);

        final String topologyDescription = builder.build().describe().toString();

        assertEquals(
                "Topologies:\n" +
                        "   Sub-topology: 0\n" +
                        "    Source: KSTREAM-SOURCE-0000000000 (topics: [one])\n" +
                        "      --> KSTREAM-MAP-0000000002\n" +
                        "    Processor: KSTREAM-MAP-0000000002 (stores: [])\n" +
                        "      --> COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000003-repartition-filter, KSTREAM-FILTER-0000000013\n" +
                        "      <-- KSTREAM-SOURCE-0000000000\n" +
                        "    Processor: COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000003-repartition-filter (stores: [])\n" +
                        "      --> COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000003-repartition-sink\n" +
                        "      <-- KSTREAM-MAP-0000000002\n" +
                        "    Processor: KSTREAM-FILTER-0000000013 (stores: [])\n" +
                        "      --> KSTREAM-SINK-0000000012\n" +
                        "      <-- KSTREAM-MAP-0000000002\n" +
                        "    Sink: COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000003-repartition-sink (topic: COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000003-repartition)\n" +
                        "      <-- COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000003-repartition-filter\n" +
                        "    Sink: KSTREAM-SINK-0000000012 (topic: KSTREAM-AGGREGATE-STATE-STORE-0000000010-repartition)\n" +
                        "      <-- KSTREAM-FILTER-0000000013\n\n" +
                        "  Sub-topology: 1\n" +
                        "    Source: COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000003-repartition-source (topics: [COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000003-repartition])\n" +
                        "      --> COGROUPKSTREAM-AGGREGATE-0000000007\n" +
                        "    Source: KSTREAM-SOURCE-0000000001 (topics: [two])\n" +
                        "      --> COGROUPKSTREAM-AGGREGATE-0000000008\n" +
                        "    Processor: COGROUPKSTREAM-AGGREGATE-0000000007 (stores: [COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000003])\n" +
                        "      --> COGROUPKSTREAM-MERGE-0000000009\n" +
                        "      <-- COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000003-repartition-source\n" +
                        "    Processor: COGROUPKSTREAM-AGGREGATE-0000000008 (stores: [COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000003])\n" +
                        "      --> COGROUPKSTREAM-MERGE-0000000009\n" +
                        "      <-- KSTREAM-SOURCE-0000000001\n" +
                        "    Processor: COGROUPKSTREAM-MERGE-0000000009 (stores: [])\n" +
                        "      --> none\n" +
                        "      <-- COGROUPKSTREAM-AGGREGATE-0000000007, COGROUPKSTREAM-AGGREGATE-0000000008\n\n" +
                        "  Sub-topology: 2\n" +
                        "    Source: KSTREAM-SOURCE-0000000014 (topics: [KSTREAM-AGGREGATE-STATE-STORE-0000000010-repartition])\n" +
                        "      --> KSTREAM-AGGREGATE-0000000011\n" +
                        "    Processor: KSTREAM-AGGREGATE-0000000011 (stores: [KSTREAM-AGGREGATE-STATE-STORE-0000000010])\n" +
                        "      --> none\n" +
                        "      <-- KSTREAM-SOURCE-0000000014\n\n",
                topologyDescription);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void shouldInsertRepartitionsTopicForUpstreamKeyModificationWithGroupedReusedWithOptimization(final boolean withHeaders) {
        setup(withHeaders);
        final StreamsBuilder builder = new StreamsBuilder();

        final Properties properties = new Properties();
        properties.setProperty(StreamsConfig.TOPOLOGY_OPTIMIZATION_CONFIG, StreamsConfig.OPTIMIZE);

        final KStream<String, String> stream1 = builder.stream("one", stringConsumed);
        final KStream<String, String> stream2 = builder.stream("two", stringConsumed);

        final KGroupedStream<String, String> groupedOne = stream1.map((k, v) -> new KeyValue<>(v, k)).groupByKey();
        final KGroupedStream<String, String> groupedTwo = stream2.groupByKey();

        groupedOne.cogroup(STRING_AGGREGATOR)
                .cogroup(groupedTwo, STRING_AGGREGATOR)
                .aggregate(STRING_INITIALIZER);

        groupedOne.aggregate(STRING_INITIALIZER, STRING_AGGREGATOR);

        final String topologyDescription = builder.build(properties).describe().toString();

        assertEquals(
                "Topologies:\n" +
                        "   Sub-topology: 0\n" +
                        "    Source: KSTREAM-SOURCE-0000000000 (topics: [one])\n" +
                        "      --> KSTREAM-MAP-0000000002\n" +
                        "    Processor: KSTREAM-MAP-0000000002 (stores: [])\n" +
                        "      --> COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000003-repartition-filter\n" +
                        "      <-- KSTREAM-SOURCE-0000000000\n" +
                        "    Processor: COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000003-repartition-filter (stores: [])\n" +
                        "      --> COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000003-repartition-sink\n" +
                        "      <-- KSTREAM-MAP-0000000002\n" +
                        "    Sink: COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000003-repartition-sink (topic: COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000003-repartition)\n" +
                        "      <-- COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000003-repartition-filter\n\n" +
                        "  Sub-topology: 1\n" +
                        "    Source: COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000003-repartition-source (topics: [COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000003-repartition])\n" +
                        "      --> COGROUPKSTREAM-AGGREGATE-0000000007, KSTREAM-AGGREGATE-0000000011\n" +
                        "    Source: KSTREAM-SOURCE-0000000001 (topics: [two])\n" +
                        "      --> COGROUPKSTREAM-AGGREGATE-0000000008\n" +
                        "    Processor: COGROUPKSTREAM-AGGREGATE-0000000007 (stores: [COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000003])\n" +
                        "      --> COGROUPKSTREAM-MERGE-0000000009\n" +
                        "      <-- COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000003-repartition-source\n" +
                        "    Processor: COGROUPKSTREAM-AGGREGATE-0000000008 (stores: [COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000003])\n" +
                        "      --> COGROUPKSTREAM-MERGE-0000000009\n" +
                        "      <-- KSTREAM-SOURCE-0000000001\n" +
                        "    Processor: COGROUPKSTREAM-MERGE-0000000009 (stores: [])\n" +
                        "      --> none\n" +
                        "      <-- COGROUPKSTREAM-AGGREGATE-0000000007, COGROUPKSTREAM-AGGREGATE-0000000008\n" +
                        "    Processor: KSTREAM-AGGREGATE-0000000011 (stores: [KSTREAM-AGGREGATE-STATE-STORE-0000000010])\n" +
                        "      --> none\n" +
                        "      <-- COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000003-repartition-source\n\n",
                topologyDescription);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void shouldInsertRepartitionsTopicForUpstreamKeyModificationWithGroupedRemadeWithOptimization(final boolean withHeaders) {
        setup(withHeaders);
        final StreamsBuilder builder = new StreamsBuilder();

        final Properties properties = new Properties();
        properties.setProperty(StreamsConfig.TOPOLOGY_OPTIMIZATION_CONFIG, StreamsConfig.OPTIMIZE);

        final KStream<String, String> stream1 = builder.stream("one", stringConsumed);
        final KStream<String, String> stream2 = builder.stream("two", stringConsumed);
        final KStream<String, String> stream3 = builder.stream("three", stringConsumed);

        final KGroupedStream<String, String> groupedOne = stream1.map((k, v) -> new KeyValue<>(v, k)).groupByKey();
        final KGroupedStream<String, String> groupedTwo = stream2.groupByKey();
        final KGroupedStream<String, String> groupedThree = stream3.groupByKey();
        final KGroupedStream<String, String> groupedFour = stream1.map((k, v) -> new KeyValue<>(v, k)).groupByKey();


        groupedOne.cogroup(STRING_AGGREGATOR)
                .cogroup(groupedTwo, STRING_AGGREGATOR)
                .aggregate(STRING_INITIALIZER);

        groupedThree.cogroup(STRING_AGGREGATOR)
                .cogroup(groupedFour, STRING_AGGREGATOR)
                .aggregate(STRING_INITIALIZER);


        final String topologyDescription = builder.build(properties).describe().toString();

        assertEquals(
                "Topologies:\n" +
                        "   Sub-topology: 0\n" +
                        "    Source: KSTREAM-SOURCE-0000000000 (topics: [one])\n" +
                        "      --> KSTREAM-MAP-0000000003, KSTREAM-MAP-0000000004\n" +
                        "    Processor: KSTREAM-MAP-0000000003 (stores: [])\n" +
                        "      --> COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000005-repartition-filter\n" +
                        "      <-- KSTREAM-SOURCE-0000000000\n" +
                        "    Processor: KSTREAM-MAP-0000000004 (stores: [])\n" +
                        "      --> COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000012-repartition-filter\n" +
                        "      <-- KSTREAM-SOURCE-0000000000\n" +
                        "    Processor: COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000005-repartition-filter (stores: [])\n" +
                        "      --> COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000005-repartition-sink\n" +
                        "      <-- KSTREAM-MAP-0000000003\n" +
                        "    Processor: COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000012-repartition-filter (stores: [])\n" +
                        "      --> COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000012-repartition-sink\n" +
                        "      <-- KSTREAM-MAP-0000000004\n" +
                        "    Sink: COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000005-repartition-sink (topic: COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000005-repartition)\n" +
                        "      <-- COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000005-repartition-filter\n" +
                        "    Sink: COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000012-repartition-sink (topic: COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000012-repartition)\n" +
                        "      <-- COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000012-repartition-filter\n\n" +
                        "  Sub-topology: 1\n" +
                        "    Source: COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000005-repartition-source (topics: [COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000005-repartition])\n" +
                        "      --> COGROUPKSTREAM-AGGREGATE-0000000009\n" +
                        "    Source: KSTREAM-SOURCE-0000000001 (topics: [two])\n" +
                        "      --> COGROUPKSTREAM-AGGREGATE-0000000010\n" +
                        "    Processor: COGROUPKSTREAM-AGGREGATE-0000000009 (stores: [COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000005])\n" +
                        "      --> COGROUPKSTREAM-MERGE-0000000011\n" +
                        "      <-- COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000005-repartition-source\n" +
                        "    Processor: COGROUPKSTREAM-AGGREGATE-0000000010 (stores: [COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000005])\n" +
                        "      --> COGROUPKSTREAM-MERGE-0000000011\n" +
                        "      <-- KSTREAM-SOURCE-0000000001\n" +
                        "    Processor: COGROUPKSTREAM-MERGE-0000000011 (stores: [])\n" +
                        "      --> none\n" +
                        "      <-- COGROUPKSTREAM-AGGREGATE-0000000009, COGROUPKSTREAM-AGGREGATE-0000000010\n\n" +
                        "  Sub-topology: 2\n" +
                        "    Source: COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000012-repartition-source (topics: [COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000012-repartition])\n" +
                        "      --> COGROUPKSTREAM-AGGREGATE-0000000017\n" +
                        "    Source: KSTREAM-SOURCE-0000000002 (topics: [three])\n" +
                        "      --> COGROUPKSTREAM-AGGREGATE-0000000016\n" +
                        "    Processor: COGROUPKSTREAM-AGGREGATE-0000000016 (stores: [COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000012])\n" +
                        "      --> COGROUPKSTREAM-MERGE-0000000018\n" +
                        "      <-- KSTREAM-SOURCE-0000000002\n" +
                        "    Processor: COGROUPKSTREAM-AGGREGATE-0000000017 (stores: [COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000012])\n" +
                        "      --> COGROUPKSTREAM-MERGE-0000000018\n" +
                        "      <-- COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000012-repartition-source\n" +
                        "    Processor: COGROUPKSTREAM-MERGE-0000000018 (stores: [])\n" +
                        "      --> none\n" +
                        "      <-- COGROUPKSTREAM-AGGREGATE-0000000016, COGROUPKSTREAM-AGGREGATE-0000000017\n\n",
                topologyDescription);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void shouldInsertRepartitionsTopicForCogroupsUsedTwice(final boolean withHeaders) {
        setup(withHeaders);
        final StreamsBuilder builder = new StreamsBuilder();

        final Properties properties = new Properties();

        final KStream<String, String> stream1 = builder.stream("one", stringConsumed);

        final KGroupedStream<String, String> groupedOne = stream1.map((k, v) -> new KeyValue<>(v, k)).groupByKey(Grouped.as("foo"));

        final CogroupedKStream<String, String> one = groupedOne.cogroup(STRING_AGGREGATOR);
        one.aggregate(STRING_INITIALIZER);
        one.aggregate(STRING_INITIALIZER);

        final String topologyDescription = builder.build(properties).describe().toString();

        assertEquals(
                "Topologies:\n" +
                        "   Sub-topology: 0\n" +
                        "    Source: KSTREAM-SOURCE-0000000000 (topics: [one])\n" +
                        "      --> KSTREAM-MAP-0000000001\n" +
                        "    Processor: KSTREAM-MAP-0000000001 (stores: [])\n" +
                        "      --> foo-repartition-filter\n" +
                        "      <-- KSTREAM-SOURCE-0000000000\n" +
                        "    Processor: foo-repartition-filter (stores: [])\n" +
                        "      --> foo-repartition-sink\n" +
                        "      <-- KSTREAM-MAP-0000000001\n" +
                        "    Sink: foo-repartition-sink (topic: foo-repartition)\n" +
                        "      <-- foo-repartition-filter\n\n" +
                        "  Sub-topology: 1\n" +
                        "    Source: foo-repartition-source (topics: [foo-repartition])\n" +
                        "      --> COGROUPKSTREAM-AGGREGATE-0000000006, COGROUPKSTREAM-AGGREGATE-0000000012\n" +
                        "    Processor: COGROUPKSTREAM-AGGREGATE-0000000006 (stores: [COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000002])\n" +
                        "      --> COGROUPKSTREAM-MERGE-0000000007\n" +
                        "      <-- foo-repartition-source\n" +
                        "    Processor: COGROUPKSTREAM-AGGREGATE-0000000012 (stores: [COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000008])\n" +
                        "      --> COGROUPKSTREAM-MERGE-0000000013\n" +
                        "      <-- foo-repartition-source\n" +
                        "    Processor: COGROUPKSTREAM-MERGE-0000000007 (stores: [])\n" +
                        "      --> none\n" +
                        "      <-- COGROUPKSTREAM-AGGREGATE-0000000006\n" +
                        "    Processor: COGROUPKSTREAM-MERGE-0000000013 (stores: [])\n" +
                        "      --> none\n" +
                        "      <-- COGROUPKSTREAM-AGGREGATE-0000000012\n\n",
                topologyDescription);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void shouldInsertRepartitionsTopicForCogroupExtendedAfterAggregate(final boolean withHeaders) {
        setup(withHeaders);
        final StreamsBuilder builder = new StreamsBuilder();

        final KStream<String, String> stream1 = builder.stream("one", stringConsumed);
        final KStream<String, String> stream2 = builder.stream("two", stringConsumed);

        final KGroupedStream<String, String> groupedOne = stream1.map((k, v) -> new KeyValue<>(v, k)).groupByKey();
        final KGroupedStream<String, String> groupedTwo = stream2.map((k, v) -> new KeyValue<>(v, k)).groupByKey();

        final CogroupedKStream<String, String> cogrouped = groupedOne.cogroup(STRING_AGGREGATOR);
        cogrouped.aggregate(STRING_INITIALIZER, Materialized.as("store-one"));
        cogrouped.cogroup(groupedTwo, STRING_AGGREGATOR).aggregate(STRING_INITIALIZER, Materialized.as("store-two"));

        final String topologyDescription = builder.build().describe().toString();

        assertEquals(
                "Topologies:\n" +
                        "   Sub-topology: 0\n" +
                        "    Source: KSTREAM-SOURCE-0000000000 (topics: [one])\n" +
                        "      --> KSTREAM-MAP-0000000002\n" +
                        "    Processor: KSTREAM-MAP-0000000002 (stores: [])\n" +
                        "      --> store-one-repartition-filter\n" +
                        "      <-- KSTREAM-SOURCE-0000000000\n" +
                        "    Processor: store-one-repartition-filter (stores: [])\n" +
                        "      --> store-one-repartition-sink\n" +
                        "      <-- KSTREAM-MAP-0000000002\n" +
                        "    Sink: store-one-repartition-sink (topic: store-one-repartition)\n" +
                        "      <-- store-one-repartition-filter\n\n" +
                        "  Sub-topology: 1\n" +
                        "    Source: KSTREAM-SOURCE-0000000001 (topics: [two])\n" +
                        "      --> KSTREAM-MAP-0000000003\n" +
                        "    Processor: KSTREAM-MAP-0000000003 (stores: [])\n" +
                        "      --> store-two-repartition-filter\n" +
                        "      <-- KSTREAM-SOURCE-0000000001\n" +
                        "    Processor: store-two-repartition-filter (stores: [])\n" +
                        "      --> store-two-repartition-sink\n" +
                        "      <-- KSTREAM-MAP-0000000003\n" +
                        "    Sink: store-two-repartition-sink (topic: store-two-repartition)\n" +
                        "      <-- store-two-repartition-filter\n\n" +
                        "  Sub-topology: 2\n" +
                        "    Source: store-one-repartition-source (topics: [store-one-repartition])\n" +
                        "      --> COGROUPKSTREAM-AGGREGATE-0000000007, COGROUPKSTREAM-AGGREGATE-0000000015\n" +
                        "    Source: store-two-repartition-source (topics: [store-two-repartition])\n" +
                        "      --> COGROUPKSTREAM-AGGREGATE-0000000016\n" +
                        "    Processor: COGROUPKSTREAM-AGGREGATE-0000000007 (stores: [store-one])\n" +
                        "      --> COGROUPKSTREAM-MERGE-0000000008\n" +
                        "      <-- store-one-repartition-source\n" +
                        "    Processor: COGROUPKSTREAM-AGGREGATE-0000000015 (stores: [store-two])\n" +
                        "      --> COGROUPKSTREAM-MERGE-0000000017\n" +
                        "      <-- store-one-repartition-source\n" +
                        "    Processor: COGROUPKSTREAM-AGGREGATE-0000000016 (stores: [store-two])\n" +
                        "      --> COGROUPKSTREAM-MERGE-0000000017\n" +
                        "      <-- store-two-repartition-source\n" +
                        "    Processor: COGROUPKSTREAM-MERGE-0000000008 (stores: [])\n" +
                        "      --> none\n" +
                        "      <-- COGROUPKSTREAM-AGGREGATE-0000000007\n" +
                        "    Processor: COGROUPKSTREAM-MERGE-0000000017 (stores: [])\n" +
                        "      --> none\n" +
                        "      <-- COGROUPKSTREAM-AGGREGATE-0000000015, COGROUPKSTREAM-AGGREGATE-0000000016\n\n",
                topologyDescription);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void shouldCogroupAndAggregateSingleKStreams(final boolean withHeaders) {
        setup(withHeaders);
        final StreamsBuilder builder = new StreamsBuilder();
        final KStream<String, String> stream1 = builder.stream("one", stringConsumed);

        final KGroupedStream<String, String> grouped1 = stream1.groupByKey();

        final KTable<String, String> customers = grouped1
            .cogroup(STRING_AGGREGATOR)
            .aggregate(STRING_INITIALIZER);

        customers.toStream().to(OUTPUT);

        try (final TopologyTestDriver driver = new TopologyTestDriverBuilder(builder.build()).withConfig(props).build()) {
            final TestInputTopic<String, String> testInputTopic =
                driver.createInputTopic("one", new StringSerializer(), new StringSerializer());
            final TestOutputTopic<String, String> testOutputTopic =
                driver.createOutputTopic(OUTPUT, new StringDeserializer(), new StringDeserializer());
            testInputTopic.pipeInput("k1", "A", 0);
            testInputTopic.pipeInput("k2", "B", 0);
            testInputTopic.pipeInput("k2", "B", 0);
            testInputTopic.pipeInput("k1", "A", 0);

            assertOutputKeyValueTimestamp(testOutputTopic, "k1", "A", 0);
            assertOutputKeyValueTimestamp(testOutputTopic, "k2", "B", 0);
            assertOutputKeyValueTimestamp(testOutputTopic, "k2", "BB", 0);
            assertOutputKeyValueTimestamp(testOutputTopic, "k1", "AA", 0);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testCogroupHandleNullValues(final boolean withHeaders) {
        setup(withHeaders);
        final StreamsBuilder builder = new StreamsBuilder();
        final KStream<String, String> stream1 = builder.stream("one", stringConsumed);

        final KGroupedStream<String, String> grouped1 = stream1.groupByKey();

        final KTable<String, String> customers = grouped1
            .cogroup(STRING_AGGREGATOR)
            .aggregate(STRING_INITIALIZER);

        customers.toStream().to(OUTPUT);

        try (final TopologyTestDriver driver = new TopologyTestDriverBuilder(builder.build()).withConfig(props).build()) {
            final TestInputTopic<String, String> testInputTopic = driver.createInputTopic("one", new StringSerializer(), new StringSerializer());
            final TestOutputTopic<String, String> testOutputTopic = driver.createOutputTopic(OUTPUT, new StringDeserializer(), new StringDeserializer());
            testInputTopic.pipeInput("k1", "A", 0);
            testInputTopic.pipeInput("k2", "B", 0);
            testInputTopic.pipeInput("k2", null, 0);
            testInputTopic.pipeInput("k2", "B", 0);
            testInputTopic.pipeInput("k1", "A", 0);

            assertOutputKeyValueTimestamp(testOutputTopic, "k1", "A", 0);
            assertOutputKeyValueTimestamp(testOutputTopic, "k2", "B", 0);
            assertOutputKeyValueTimestamp(testOutputTopic, "k2", "BB", 0);
            assertOutputKeyValueTimestamp(testOutputTopic, "k1", "AA", 0);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void shouldCogroupAndAggregateTwoKStreamsWithDistinctKeys(final boolean withHeaders) {
        setup(withHeaders);
        final StreamsBuilder builder = new StreamsBuilder();
        final KStream<String, String> stream1 = builder.stream("one", stringConsumed);
        final KStream<String, String> stream2 = builder.stream("two", stringConsumed);

        final KGroupedStream<String, String> grouped1 = stream1.groupByKey();
        final KGroupedStream<String, String> grouped2 = stream2.groupByKey();

        final KTable<String, String> customers = grouped1
            .cogroup(STRING_AGGREGATOR)
            .cogroup(grouped2, STRING_AGGREGATOR)
            .aggregate(STRING_INITIALIZER);

        customers.toStream().to(OUTPUT);

        try (final TopologyTestDriver driver = new TopologyTestDriverBuilder(builder.build()).withConfig(props).build()) {
            final TestInputTopic<String, String> testInputTopic =
                driver.createInputTopic("one", new StringSerializer(), new StringSerializer());
            final TestInputTopic<String, String> testInputTopic2 =
                driver.createInputTopic("two", new StringSerializer(), new StringSerializer());
            final TestOutputTopic<String, String> testOutputTopic =
                driver.createOutputTopic(OUTPUT, new StringDeserializer(), new StringDeserializer());

            testInputTopic.pipeInput("k1", "A", 0);
            testInputTopic.pipeInput("k1", "A", 1);
            testInputTopic.pipeInput("k1", "A", 10);
            testInputTopic.pipeInput("k1", "A", 100);
            testInputTopic2.pipeInput("k2", "B", 100L);
            testInputTopic2.pipeInput("k2", "B", 200L);
            testInputTopic2.pipeInput("k2", "B", 1L);
            testInputTopic2.pipeInput("k2", "B", 500L);
            testInputTopic2.pipeInput("k2", "B", 500L);
            testInputTopic2.pipeInput("k2", "B", 100L);

            assertOutputKeyValueTimestamp(testOutputTopic, "k1", "A", 0);
            assertOutputKeyValueTimestamp(testOutputTopic, "k1", "AA", 1);
            assertOutputKeyValueTimestamp(testOutputTopic, "k1", "AAA", 10);
            assertOutputKeyValueTimestamp(testOutputTopic, "k1", "AAAA", 100);
            assertOutputKeyValueTimestamp(testOutputTopic, "k2", "B", 100);
            assertOutputKeyValueTimestamp(testOutputTopic, "k2", "BB", 200);
            assertOutputKeyValueTimestamp(testOutputTopic, "k2", "BBB", 200);
            assertOutputKeyValueTimestamp(testOutputTopic, "k2", "BBBB", 500);
            assertOutputKeyValueTimestamp(testOutputTopic, "k2", "BBBBB", 500);
            assertOutputKeyValueTimestamp(testOutputTopic, "k2", "BBBBBB", 500);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void shouldCogroupAndAggregateTwoKStreamsWithSharedKeys(final boolean withHeaders) {
        setup(withHeaders);
        final StreamsBuilder builder = new StreamsBuilder();
        final KStream<String, String> stream1 = builder.stream("one", stringConsumed);
        final KStream<String, String> stream2 = builder.stream("two", stringConsumed);

        final KGroupedStream<String, String> grouped1 = stream1.groupByKey();
        final KGroupedStream<String, String> grouped2 = stream2.groupByKey();

        final KTable<String, String> customers = grouped1
            .cogroup(STRING_AGGREGATOR)
            .cogroup(grouped2, STRING_AGGREGATOR)
            .aggregate(STRING_INITIALIZER);

        customers.toStream().to(OUTPUT);

        try (final TopologyTestDriver driver = new TopologyTestDriverBuilder(builder.build()).withConfig(props).build()) {
            final TestInputTopic<String, String> testInputTopic =
                driver.createInputTopic("one", new StringSerializer(), new StringSerializer());
            final TestInputTopic<String, String> testInputTopic2 =
                driver.createInputTopic("two", new StringSerializer(), new StringSerializer());
            final TestOutputTopic<String, String> testOutputTopic =
                driver.createOutputTopic(OUTPUT, new StringDeserializer(), new StringDeserializer());

            testInputTopic.pipeInput("k1", "A", 0L);
            testInputTopic.pipeInput("k2", "A", 1L);
            testInputTopic.pipeInput("k1", "A", 10L);
            testInputTopic.pipeInput("k2", "A", 100L);
            testInputTopic2.pipeInput("k2", "B", 100L);
            testInputTopic2.pipeInput("k2", "B", 200L);
            testInputTopic2.pipeInput("k1", "B", 1L);
            testInputTopic2.pipeInput("k2", "B", 500L);
            testInputTopic2.pipeInput("k1", "B", 500L);
            testInputTopic2.pipeInput("k2", "B", 500L);
            testInputTopic2.pipeInput("k3", "B", 500L);
            testInputTopic2.pipeInput("k2", "B", 100L);

            assertOutputKeyValueTimestamp(testOutputTopic, "k1", "A", 0);
            assertOutputKeyValueTimestamp(testOutputTopic, "k2", "A", 1);
            assertOutputKeyValueTimestamp(testOutputTopic, "k1", "AA", 10);
            assertOutputKeyValueTimestamp(testOutputTopic, "k2", "AA", 100);
            assertOutputKeyValueTimestamp(testOutputTopic, "k2", "AAB", 100);
            assertOutputKeyValueTimestamp(testOutputTopic, "k2", "AABB", 200);
            assertOutputKeyValueTimestamp(testOutputTopic, "k1", "AAB", 10);
            assertOutputKeyValueTimestamp(testOutputTopic, "k2", "AABBB", 500);
            assertOutputKeyValueTimestamp(testOutputTopic, "k1", "AABB", 500);
            assertOutputKeyValueTimestamp(testOutputTopic, "k2", "AABBBB", 500);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void shouldCogroupAndAggregateTwoRepartitionedKStreamsWithOptimization(final boolean withHeaders) {
        setup(withHeaders);
        props.setProperty(StreamsConfig.TOPOLOGY_OPTIMIZATION_CONFIG, StreamsConfig.OPTIMIZE);
        final StreamsBuilder builder = new StreamsBuilder();
        final KStream<String, String> stream1 = builder.stream("one", stringConsumed);
        final KStream<String, String> stream2 = builder.stream("two", stringConsumed);

        final KGroupedStream<String, String> grouped1 = stream1.map((k, v) -> new KeyValue<>(v, k)).groupByKey();
        final KGroupedStream<String, String> grouped2 = stream2.map((k, v) -> new KeyValue<>(v, k)).groupByKey();

        final KTable<String, String> customers = grouped1
            .cogroup(STRING_AGGREGATOR)
            .cogroup(grouped2, STRING_AGGREGATOR)
            .aggregate(STRING_INITIALIZER, Materialized.as("store"));

        customers.toStream().to(OUTPUT);

        try (final TopologyTestDriver driver = new TopologyTestDriverBuilder(builder.build(props)).withConfig(props).build()) {
            final TestInputTopic<String, String> testInputTopic =
                driver.createInputTopic("one", new StringSerializer(), new StringSerializer());
            final TestInputTopic<String, String> testInputTopic2 =
                driver.createInputTopic("two", new StringSerializer(), new StringSerializer());
            final TestOutputTopic<String, String> testOutputTopic =
                driver.createOutputTopic(OUTPUT, new StringDeserializer(), new StringDeserializer());

            testInputTopic.pipeInput("A", "k1", 0L);
            testInputTopic2.pipeInput("B", "k1", 1L);
            testInputTopic.pipeInput("A", "k2", 2L);
            testInputTopic2.pipeInput("B", "k2", 3L);

            assertOutputKeyValueTimestamp(testOutputTopic, "k1", "A", 0);
            assertOutputKeyValueTimestamp(testOutputTopic, "k1", "AB", 1);
            assertOutputKeyValueTimestamp(testOutputTopic, "k2", "A", 2);
            assertOutputKeyValueTimestamp(testOutputTopic, "k2", "AB", 3);
            assertTrue(testOutputTopic.isEmpty());

            final String applicationId = props.getProperty(StreamsConfig.APPLICATION_ID_CONFIG);
            assertEquals(
                Set.of(
                    OUTPUT,
                    applicationId + "-store-changelog",
                    applicationId + "-store-repartition",
                    applicationId + "-store-1-repartition"),
                driver.producedTopicNames());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void shouldAllowDifferentOutputTypeInCoGroup(final boolean withHeaders) {
        setup(withHeaders);
        final StreamsBuilder builder = new StreamsBuilder();
        final KStream<String, String> stream1 = builder.stream("one", stringConsumed);
        final KStream<String, String> stream2 = builder.stream("two", stringConsumed);

        final KGroupedStream<String, String> grouped1 = stream1.groupByKey();
        final KGroupedStream<String, String> grouped2 = stream2.groupByKey();

        final KTable<String, Integer> customers = grouped1
            .cogroup(STRING_SUM_AGGREGATOR)
            .cogroup(grouped2, STRING_SUM_AGGREGATOR)
            .aggregate(
                SUM_INITIALIZER,
                Materialized.<String, Integer, KeyValueStore<Bytes, byte[]>>as("store1")
                    .withValueSerde(Serdes.Integer()));

        customers.toStream().to(OUTPUT);

        try (final TopologyTestDriver driver = new TopologyTestDriverBuilder(builder.build()).withConfig(props).build()) {
            final TestInputTopic<String, String> testInputTopic =
                driver.createInputTopic("one", new StringSerializer(), new StringSerializer());
            final TestInputTopic<String, String> testInputTopic2 =
                driver.createInputTopic("two", new StringSerializer(), new StringSerializer());
            final TestOutputTopic<String, Integer> testOutputTopic =
                driver.createOutputTopic(OUTPUT, new StringDeserializer(), new IntegerDeserializer());

            testInputTopic.pipeInput("k1", "1", 0L);
            testInputTopic.pipeInput("k2", "1", 1L);
            testInputTopic.pipeInput("k1", "1", 10L);
            testInputTopic.pipeInput("k2", "1", 100L);
            testInputTopic2.pipeInput("k2", "2", 100L);
            testInputTopic2.pipeInput("k2", "2", 200L);
            testInputTopic2.pipeInput("k1", "2", 1L);
            testInputTopic2.pipeInput("k2", "2", 500L);
            testInputTopic2.pipeInput("k1", "2", 500L);
            testInputTopic2.pipeInput("k2", "3", 500L);
            testInputTopic2.pipeInput("k3", "2", 500L);
            testInputTopic2.pipeInput("k2", "2", 100L);

            assertOutputKeyValueTimestamp(testOutputTopic, "k1", 1, 0);
            assertOutputKeyValueTimestamp(testOutputTopic, "k2", 1, 1);
            assertOutputKeyValueTimestamp(testOutputTopic, "k1", 2, 10);
            assertOutputKeyValueTimestamp(testOutputTopic, "k2", 2, 100);
            assertOutputKeyValueTimestamp(testOutputTopic, "k2", 4, 100);
            assertOutputKeyValueTimestamp(testOutputTopic, "k2", 6, 200);
            assertOutputKeyValueTimestamp(testOutputTopic, "k1", 4, 10);
            assertOutputKeyValueTimestamp(testOutputTopic, "k2", 8, 500);
            assertOutputKeyValueTimestamp(testOutputTopic, "k1", 6, 500);
            assertOutputKeyValueTimestamp(testOutputTopic, "k2", 11, 500);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void shouldCoGroupStreamsWithDifferentInputTypes(final boolean withHeaders) {
        setup(withHeaders);
        final StreamsBuilder builder = new StreamsBuilder();
        final Consumed<String, Integer> integerConsumed = Consumed.with(Serdes.String(), Serdes.Integer());
        final KStream<String, String> stream1 = builder.stream("one", stringConsumed);
        final KStream<String, Integer> stream2 = builder.stream("two", integerConsumed);

        final KGroupedStream<String, String> grouped1 = stream1.groupByKey();
        final KGroupedStream<String, Integer> grouped2 = stream2.groupByKey();

        final KTable<String, Integer> customers = grouped1
            .cogroup(STRING_SUM_AGGREGATOR)
            .cogroup(grouped2, SUM_AGGREGATOR)
            .aggregate(
                SUM_INITIALIZER,
                Materialized.<String, Integer, KeyValueStore<Bytes, byte[]>>as("store1")
                    .withValueSerde(Serdes.Integer()));

        customers.toStream().to(OUTPUT);

        try (final TopologyTestDriver driver = new TopologyTestDriverBuilder(builder.build()).withConfig(props).build()) {
            final TestInputTopic<String, String> testInputTopic = driver.createInputTopic("one", new StringSerializer(), new StringSerializer());
            final TestInputTopic<String, Integer> testInputTopic2 = driver.createInputTopic("two", new StringSerializer(), new IntegerSerializer());
            final TestOutputTopic<String, Integer> testOutputTopic = driver.createOutputTopic(OUTPUT, new StringDeserializer(), new IntegerDeserializer());
            testInputTopic.pipeInput("k1", "1", 0L);
            testInputTopic.pipeInput("k2", "1", 1L);
            testInputTopic.pipeInput("k1", "1", 10L);
            testInputTopic.pipeInput("k2", "1", 100L);

            testInputTopic2.pipeInput("k2", 2, 100L);
            testInputTopic2.pipeInput("k2", 2, 200L);
            testInputTopic2.pipeInput("k1", 2, 1L);
            testInputTopic2.pipeInput("k2", 2, 500L);
            testInputTopic2.pipeInput("k1", 2, 500L);
            testInputTopic2.pipeInput("k2", 3, 500L);
            testInputTopic2.pipeInput("k3", 2, 500L);
            testInputTopic2.pipeInput("k2", 2, 100L);

            assertOutputKeyValueTimestamp(testOutputTopic, "k1", 1, 0);
            assertOutputKeyValueTimestamp(testOutputTopic, "k2", 1, 1);
            assertOutputKeyValueTimestamp(testOutputTopic, "k1", 2, 10);
            assertOutputKeyValueTimestamp(testOutputTopic, "k2", 2, 100);
            assertOutputKeyValueTimestamp(testOutputTopic, "k2", 4, 100);
            assertOutputKeyValueTimestamp(testOutputTopic, "k2", 6, 200);
            assertOutputKeyValueTimestamp(testOutputTopic, "k1", 4, 10);
            assertOutputKeyValueTimestamp(testOutputTopic, "k2", 8, 500);
            assertOutputKeyValueTimestamp(testOutputTopic, "k1", 6, 500);
            assertOutputKeyValueTimestamp(testOutputTopic, "k2", 11, 500);
            assertOutputKeyValueTimestamp(testOutputTopic, "k3", 2, 500);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testCogroupKeyMixedAggregators(final boolean withHeaders) {
        setup(withHeaders);
        final StreamsBuilder builder = new StreamsBuilder();
        final KStream<String, String> stream1 = builder.stream("one", stringConsumed);
        final KStream<String, String> stream2 = builder.stream("two", stringConsumed);

        final KGroupedStream<String, String> grouped1 = stream1.groupByKey();
        final KGroupedStream<String, String> grouped2 = stream2.groupByKey();

        final KTable<String, String> customers = grouped1
            .cogroup(MockAggregator.TOSTRING_REMOVER)
            .cogroup(grouped2, MockAggregator.TOSTRING_ADDER)
            .aggregate(
                MockInitializer.STRING_INIT,
                Materialized.<String, String, KeyValueStore<Bytes, byte[]>>as("store1")
                    .withValueSerde(Serdes.String()));

        customers.toStream().to(OUTPUT);

        try (final TopologyTestDriver driver = new TopologyTestDriverBuilder(builder.build()).withConfig(props).build()) {
            final TestInputTopic<String, String> testInputTopic =
                driver.createInputTopic("one", new StringSerializer(), new StringSerializer());
            final TestInputTopic<String, String> testInputTopic2 =
                driver.createInputTopic("two", new StringSerializer(), new StringSerializer());
            final TestOutputTopic<String, String> testOutputTopic =
                driver.createOutputTopic(OUTPUT, new StringDeserializer(), new StringDeserializer());

            testInputTopic.pipeInput("k1", "1", 0L);
            testInputTopic.pipeInput("k2", "1", 1L);
            testInputTopic.pipeInput("k1", "1", 10L);
            testInputTopic.pipeInput("k2", "1", 100L);
            testInputTopic2.pipeInput("k1", "2", 500L);
            testInputTopic2.pipeInput("k2", "2", 500L);
            testInputTopic2.pipeInput("k1", "2", 500L);
            testInputTopic2.pipeInput("k2", "2", 100L);

            assertOutputKeyValueTimestamp(testOutputTopic, "k1", "0-1", 0);
            assertOutputKeyValueTimestamp(testOutputTopic, "k2", "0-1", 1);
            assertOutputKeyValueTimestamp(testOutputTopic, "k1", "0-1-1", 10);
            assertOutputKeyValueTimestamp(testOutputTopic, "k2", "0-1-1", 100);
            assertOutputKeyValueTimestamp(testOutputTopic, "k1", "0-1-1+2", 500L);
            assertOutputKeyValueTimestamp(testOutputTopic, "k2", "0-1-1+2", 500L);
            assertOutputKeyValueTimestamp(testOutputTopic, "k1", "0-1-1+2+2", 500L);
            assertOutputKeyValueTimestamp(testOutputTopic, "k2", "0-1-1+2+2", 500L);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testCogroupWithThreeGroupedStreams(final boolean withHeaders) {
        setup(withHeaders);
        final StreamsBuilder builder = new StreamsBuilder();
        final KStream<String, String> stream1 = builder.stream("one", stringConsumed);
        final KStream<String, String> stream2 = builder.stream("two", stringConsumed);
        final KStream<String, String> stream3 = builder.stream("three", stringConsumed);

        final KGroupedStream<String, String> grouped1 = stream1.groupByKey();
        final KGroupedStream<String, String> grouped2 = stream2.groupByKey();
        final KGroupedStream<String, String> grouped3 = stream3.groupByKey();

        final KTable<String, String> customers = grouped1
            .cogroup(STRING_AGGREGATOR)
            .cogroup(grouped2, STRING_AGGREGATOR)
            .cogroup(grouped3, STRING_AGGREGATOR)
            .aggregate(STRING_INITIALIZER);

        customers.toStream().to(OUTPUT);

        try (final TopologyTestDriver driver = new TopologyTestDriverBuilder(builder.build()).withConfig(props).build()) {
            final TestInputTopic<String, String> testInputTopic =
                driver.createInputTopic("one", new StringSerializer(), new StringSerializer());
            final TestInputTopic<String, String> testInputTopic2 =
                driver.createInputTopic("two", new StringSerializer(), new StringSerializer());
            final TestInputTopic<String, String> testInputTopic3 =
                driver.createInputTopic("three", new StringSerializer(), new StringSerializer());

            final TestOutputTopic<String, String> testOutputTopic =
                driver.createOutputTopic(OUTPUT, new StringDeserializer(), new StringDeserializer());

            testInputTopic.pipeInput("k1", "A", 0L);
            testInputTopic.pipeInput("k2", "A", 1L);
            testInputTopic.pipeInput("k1", "A", 10L);
            testInputTopic.pipeInput("k2", "A", 100L);
            testInputTopic2.pipeInput("k2", "B", 100L);
            testInputTopic2.pipeInput("k2", "B", 200L);
            testInputTopic2.pipeInput("k1", "B", 1L);
            testInputTopic2.pipeInput("k2", "B", 500L);
            testInputTopic3.pipeInput("k1", "B", 500L);
            testInputTopic3.pipeInput("k2", "B", 500L);
            testInputTopic3.pipeInput("k3", "B", 500L);
            testInputTopic3.pipeInput("k2", "B", 100L);

            assertOutputKeyValueTimestamp(testOutputTopic, "k1", "A", 0);
            assertOutputKeyValueTimestamp(testOutputTopic, "k2", "A", 1);
            assertOutputKeyValueTimestamp(testOutputTopic, "k1", "AA", 10);
            assertOutputKeyValueTimestamp(testOutputTopic, "k2", "AA", 100);
            assertOutputKeyValueTimestamp(testOutputTopic, "k2", "AAB", 100);
            assertOutputKeyValueTimestamp(testOutputTopic, "k2", "AABB", 200);
            assertOutputKeyValueTimestamp(testOutputTopic, "k1", "AAB", 10);
            assertOutputKeyValueTimestamp(testOutputTopic, "k2", "AABBB", 500);
            assertOutputKeyValueTimestamp(testOutputTopic, "k1", "AABB", 500);
            assertOutputKeyValueTimestamp(testOutputTopic, "k2", "AABBBB", 500);
            assertOutputKeyValueTimestamp(testOutputTopic, "k3", "B", 500);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testCogroupWithKTableKTableInnerJoin(final boolean withHeaders) {
        setup(withHeaders);
        final StreamsBuilder builder = new StreamsBuilder();

        final KGroupedStream<String, String> grouped1 = builder.stream("one", stringConsumed).groupByKey();
        final KGroupedStream<String, String> grouped2 = builder.stream("two", stringConsumed).groupByKey();

        final KTable<String, String> table1 = grouped1
            .cogroup(STRING_AGGREGATOR)
            .cogroup(grouped2, STRING_AGGREGATOR)
            .aggregate(STRING_INITIALIZER, Named.as("name"), Materialized.as("store"));

        final KTable<String, String> table2 = builder.table("three", stringConsumed);
        final KTable<String, String> joined = table1.join(table2, MockValueJoiner.TOSTRING_JOINER, Materialized.with(Serdes.String(), Serdes.String()));
        joined.toStream().to(OUTPUT);

        try (final TopologyTestDriver driver = new TopologyTestDriverBuilder(builder.build()).withConfig(props).build()) {
            final TestInputTopic<String, String> testInputTopic =
                driver.createInputTopic("one", new StringSerializer(), new StringSerializer());
            final TestInputTopic<String, String> testInputTopic2 =
                driver.createInputTopic("two", new StringSerializer(), new StringSerializer());
            final TestInputTopic<String, String> testInputTopic3 =
                driver.createInputTopic("three", new StringSerializer(), new StringSerializer());
            final TestOutputTopic<String, String> testOutputTopic =
                driver.createOutputTopic(OUTPUT, new StringDeserializer(), new StringDeserializer());

            testInputTopic.pipeInput("k1", "A", 5L);
            testInputTopic2.pipeInput("k2", "B", 6L);

            assertTrue(testOutputTopic.isEmpty());

            testInputTopic3.pipeInput("k1", "C", 0L);
            testInputTopic3.pipeInput("k2", "D", 10L);

            assertOutputKeyValueTimestamp(testOutputTopic, "k1", "A+C", 5L);
            assertOutputKeyValueTimestamp(testOutputTopic, "k2", "B+D", 10L);
            assertTrue(testOutputTopic.isEmpty());
        }
    }

    private void assertOutputKeyValueTimestamp(final TestOutputTopic<String, String> outputTopic,
                                               final String expectedKey,
                                               final String expectedValue,
                                               final long expectedTimestamp) {
        assertEquals(new TestRecord<>(expectedKey, expectedValue, null, expectedTimestamp), outputTopic.readRecord());
    }

    private void assertOutputKeyValueTimestamp(final TestOutputTopic<String, Integer> outputTopic,
                                               final String expectedKey,
                                               final Integer expectedValue,
                                               final long expectedTimestamp) {
        assertEquals(new TestRecord<>(expectedKey, expectedValue, null, expectedTimestamp), outputTopic.readRecord());
    }
}