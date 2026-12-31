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
import org.apache.kafka.streams.kstream.CogroupedKStream;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.KGroupedStream;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.KTable;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Named;
import org.apache.kafka.streams.kstream.TimeWindowedCogroupedKStream;
import org.apache.kafka.streams.kstream.TimeWindowedDeserializer;
import org.apache.kafka.streams.kstream.TimeWindows;
import org.apache.kafka.streams.kstream.Windowed;
import org.apache.kafka.streams.state.WindowStore;
import org.apache.kafka.streams.test.TestRecord;
import org.apache.kafka.test.MockAggregator;
import org.apache.kafka.test.MockInitializer;
import org.apache.kafka.test.StreamsTestUtils;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Properties;

import static java.time.Duration.ofMillis;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

public class TimeWindowedCogroupedKStreamImplTest {

    private static final Long WINDOW_SIZE = 500L;
    private static final String TOPIC = "topic";
    private static final String TOPIC2 = "topic2";
    private static final String OUTPUT = "output";
    private final StreamsBuilder builder = new StreamsBuilder();

    private KGroupedStream<String, String> groupedStream;

    private KGroupedStream<String, String> groupedStream2;
    private CogroupedKStream<String, String> cogroupedStream;
    private TimeWindowedCogroupedKStream<String, String> windowedCogroupedStream;

    private final Properties props = StreamsTestUtils.getStreamsConfig(Serdes.String(), Serdes.String());

    public void setup(final boolean withHeaders) {
        if (withHeaders) {
            props.put(StreamsConfig.DSL_STORE_FORMAT_CONFIG, StreamsConfig.DSL_STORE_FORMAT_HEADERS);
        } else {
            props.put(StreamsConfig.DSL_STORE_FORMAT_CONFIG, StreamsConfig.DSL_STORE_FORMAT_DEFAULT);
        }
        final KStream<String, String> stream = builder.stream(TOPIC, Consumed
            .with(Serdes.String(), Serdes.String()));
        final KStream<String, String> stream2 = builder.stream(TOPIC2, Consumed
            .with(Serdes.String(), Serdes.String()));

        groupedStream = stream.groupByKey(Grouped.with(Serdes.String(), Serdes.String()));
        groupedStream2 = stream2.groupByKey(Grouped.with(Serdes.String(), Serdes.String()));
        cogroupedStream = groupedStream.cogroup(MockAggregator.TOSTRING_ADDER)
                .cogroup(groupedStream2, MockAggregator.TOSTRING_REMOVER);
        windowedCogroupedStream = cogroupedStream.windowedBy(TimeWindows.ofSizeWithNoGrace(ofMillis(WINDOW_SIZE)));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void shouldNotHaveNullInitializerOnAggregate(final boolean withHeaders) {
        setup(withHeaders);
        assertThrows(NullPointerException.class, () -> windowedCogroupedStream.aggregate(null));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void shouldNotHaveNullMaterializedOnTwoOptionAggregate(final boolean withHeaders) {
        setup(withHeaders);
        assertThrows(NullPointerException.class, () -> windowedCogroupedStream.aggregate(MockInitializer.STRING_INIT,
            (Materialized<String, String, WindowStore<Bytes, byte[]>>) null));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void shouldNotHaveNullNamedTwoOptionOnAggregate(final boolean withHeaders) {
        setup(withHeaders);
        assertThrows(NullPointerException.class, () -> windowedCogroupedStream.aggregate(MockInitializer.STRING_INIT, (Named) null));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void shouldNotHaveNullInitializerTwoOptionNamedOnAggregate(final boolean withHeaders) {
        setup(withHeaders);
        assertThrows(NullPointerException.class, () -> windowedCogroupedStream.aggregate(null, Named.as("test")));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void shouldNotHaveNullInitializerTwoOptionMaterializedOnAggregate(final boolean withHeaders) {
        setup(withHeaders);
        assertThrows(NullPointerException.class, () -> windowedCogroupedStream.aggregate(null, Materialized.as("test")));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void shouldNotHaveNullInitializerThreeOptionOnAggregate(final boolean withHeaders) {
        setup(withHeaders);
        assertThrows(NullPointerException.class, () -> windowedCogroupedStream.aggregate(null, Named.as("test"), Materialized.as("test")));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void shouldNotHaveNullMaterializedOnAggregate(final boolean withHeaders) {
        setup(withHeaders);
        assertThrows(NullPointerException.class, () -> windowedCogroupedStream.aggregate(MockInitializer.STRING_INIT, Named.as("Test"), null));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void shouldNotHaveNullNamedOnAggregate(final boolean withHeaders) {
        setup(withHeaders);
        assertThrows(NullPointerException.class, () -> windowedCogroupedStream.aggregate(MockInitializer.STRING_INIT, null, Materialized.as("test")));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void namedParamShouldSetName(final boolean withHeaders) {
        setup(withHeaders);
        final StreamsBuilder builder = new StreamsBuilder();
        final KStream<String, String> stream = builder.stream(TOPIC, Consumed
                .with(Serdes.String(), Serdes.String()));
        groupedStream = stream.groupByKey(Grouped.with(Serdes.String(), Serdes.String()));
        groupedStream.cogroup(MockAggregator.TOSTRING_ADDER)
                .windowedBy(TimeWindows.ofSizeWithNoGrace(ofMillis(WINDOW_SIZE)))
                .aggregate(MockInitializer.STRING_INIT, Named.as("foo"));

        assertEquals(
                "Topologies:\n" +
                "   Sub-topology: 0\n" +
                "    Source: KSTREAM-SOURCE-0000000000 (topics: [topic])\n" +
                "      --> foo-cogroup-agg-0\n" +
                "    Processor: foo-cogroup-agg-0 (stores: [COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000001])\n" +
                "      --> foo-cogroup-merge\n" +
                "      <-- KSTREAM-SOURCE-0000000000\n" +
                "    Processor: foo-cogroup-merge (stores: [])\n" +
                "      --> none\n" +
                "      <-- foo-cogroup-agg-0\n\n",
                builder.build().describe().toString());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void shouldInsertRepartitionsTopicForEachUpstreamKeyModification(final boolean withHeaders) {
        setup(withHeaders);
        final StreamsBuilder builder = new StreamsBuilder();
        final KStream<String, String> stream = builder.stream(TOPIC, Consumed
                .with(Serdes.String(), Serdes.String()));
        final KStream<String, String> stream2 = builder.stream(TOPIC2, Consumed
                .with(Serdes.String(), Serdes.String()));
        final KGroupedStream<String, String> groupedOne = stream.map((k, v) -> new KeyValue<>(v, k)).groupByKey(Grouped.with(Serdes.String(), Serdes.String()));
        final KGroupedStream<String, String> groupedTwo = stream2.map((k, v) -> new KeyValue<>(v, k)).groupByKey(Grouped.with(Serdes.String(), Serdes.String()));
        groupedOne.cogroup(MockAggregator.TOSTRING_ADDER)
                .cogroup(groupedTwo, MockAggregator.TOSTRING_REMOVER)
                .windowedBy(TimeWindows.ofSizeWithNoGrace(ofMillis(WINDOW_SIZE)))
                .aggregate(MockInitializer.STRING_INIT);

        assertEquals(
                "Topologies:\n" +
                "   Sub-topology: 0\n" +
                "    Source: KSTREAM-SOURCE-0000000000 (topics: [topic])\n" +
                "      --> KSTREAM-MAP-0000000002\n" +
                "    Processor: KSTREAM-MAP-0000000002 (stores: [])\n" +
                "      --> COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000004-repartition-filter\n" +
                "      <-- KSTREAM-SOURCE-0000000000\n" +
                "    Processor: COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000004-repartition-filter (stores: [])\n" +
                "      --> COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000004-repartition-sink\n" +
                "      <-- KSTREAM-MAP-0000000002\n" +
                "    Sink: COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000004-repartition-sink (topic: COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000004-repartition)\n" +
                "      <-- COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000004-repartition-filter\n\n" +
                "  Sub-topology: 1\n" +
                "    Source: KSTREAM-SOURCE-0000000001 (topics: [topic2])\n" +
                "      --> KSTREAM-MAP-0000000003\n" +
                "    Processor: KSTREAM-MAP-0000000003 (stores: [])\n" +
                "      --> COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000004-1-repartition-filter\n" +
                "      <-- KSTREAM-SOURCE-0000000001\n" +
                "    Processor: COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000004-1-repartition-filter (stores: [])\n" +
                "      --> COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000004-1-repartition-sink\n" +
                "      <-- KSTREAM-MAP-0000000003\n" +
                "    Sink: COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000004-1-repartition-sink (topic: COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000004-1-repartition)\n" +
                "      <-- COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000004-1-repartition-filter\n\n" +
                "  Sub-topology: 2\n" +
                "    Source: COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000004-1-repartition-source (topics: [COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000004-1-repartition])\n" +
                "      --> COGROUPKSTREAM-AGGREGATE-0000000012\n" +
                "    Source: COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000004-repartition-source (topics: [COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000004-repartition])\n" +
                "      --> COGROUPKSTREAM-AGGREGATE-0000000011\n" +
                "    Processor: COGROUPKSTREAM-AGGREGATE-0000000011 (stores: [COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000004])\n" +
                "      --> COGROUPKSTREAM-MERGE-0000000013\n" +
                "      <-- COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000004-repartition-source\n" +
                "    Processor: COGROUPKSTREAM-AGGREGATE-0000000012 (stores: [COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000004])\n" +
                "      --> COGROUPKSTREAM-MERGE-0000000013\n" +
                "      <-- COGROUPKSTREAM-AGGREGATE-STATE-STORE-0000000004-1-repartition-source\n" +
                "    Processor: COGROUPKSTREAM-MERGE-0000000013 (stores: [])\n" +
                "      --> none\n" +
                "      <-- COGROUPKSTREAM-AGGREGATE-0000000011, COGROUPKSTREAM-AGGREGATE-0000000012\n\n",
                builder.build().describe().toString());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void timeWindowAggregateTestStreamsTest(final boolean withHeaders) {
        setup(withHeaders);

        final KTable<Windowed<String>, String> customers = windowedCogroupedStream.aggregate(
                MockInitializer.STRING_INIT, Materialized.with(Serdes.String(), Serdes.String()));
        customers.toStream().to(OUTPUT);

        try (final TopologyTestDriver driver = new TopologyTestDriverBuilder(builder.build()).withConfig(props).build()) {
            final TestInputTopic<String, String> testInputTopic = driver.createInputTopic(
                    TOPIC, new StringSerializer(), new StringSerializer());
            final TestOutputTopic<Windowed<String>, String> testOutputTopic = driver.createOutputTopic(
                    OUTPUT, new TimeWindowedDeserializer<>(new StringDeserializer(), WINDOW_SIZE), new StringDeserializer());

            testInputTopic.pipeInput("k1", "A", 0);
            testInputTopic.pipeInput("k2", "A", 0);
            testInputTopic.pipeInput("k2", "A", 1);
            testInputTopic.pipeInput("k1", "A", 2);
            testInputTopic.pipeInput("k1", "B", 3);
            testInputTopic.pipeInput("k2", "B", 3);
            testInputTopic.pipeInput("k2", "B", 4);
            testInputTopic.pipeInput("k1", "B", 4);

            assertOutputKeyValueTimestamp(testOutputTopic, "k1", "0+A", 0);
            assertOutputKeyValueTimestamp(testOutputTopic, "k2", "0+A", 0);
            assertOutputKeyValueTimestamp(testOutputTopic, "k2", "0+A+A", 1);
            assertOutputKeyValueTimestamp(testOutputTopic, "k1", "0+A+A", 2);
            assertOutputKeyValueTimestamp(testOutputTopic, "k1", "0+A+A+B", 3);
            assertOutputKeyValueTimestamp(testOutputTopic, "k2", "0+A+A+B", 3);
            assertOutputKeyValueTimestamp(testOutputTopic, "k2", "0+A+A+B+B", 4);
            assertOutputKeyValueTimestamp(testOutputTopic, "k1", "0+A+A+B+B", 4);
        }

    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void timeWindowMixAggregatorsTest(final boolean withHeaders) {
        setup(withHeaders);

        final KTable<Windowed<String>, String> customers = windowedCogroupedStream.aggregate(
                MockInitializer.STRING_INIT, Materialized.with(Serdes.String(), Serdes.String()));
        customers.toStream().to(OUTPUT);

        try (final TopologyTestDriver driver = new TopologyTestDriverBuilder(builder.build()).withConfig(props).build()) {
            final TestInputTopic<String, String> testInputTopic = driver.createInputTopic(
                    TOPIC, new StringSerializer(), new StringSerializer());
            final TestInputTopic<String, String> testInputTopic2 = driver.createInputTopic(
                    TOPIC2, new StringSerializer(), new StringSerializer());
            final TestOutputTopic<Windowed<String>, String> testOutputTopic = driver.createOutputTopic(
                    OUTPUT, new TimeWindowedDeserializer<>(new StringDeserializer(), WINDOW_SIZE), new StringDeserializer());

            testInputTopic.pipeInput("k1", "A", 0);
            testInputTopic.pipeInput("k2", "A", 0);
            testInputTopic.pipeInput("k2", "A", 1);
            testInputTopic.pipeInput("k1", "A", 2);
            testInputTopic2.pipeInput("k1", "B", 3);
            testInputTopic2.pipeInput("k2", "B", 3);
            testInputTopic2.pipeInput("k2", "B", 4);
            testInputTopic2.pipeInput("k1", "B", 4);

            assertOutputKeyValueTimestamp(testOutputTopic, "k1", "0+A", 0);
            assertOutputKeyValueTimestamp(testOutputTopic, "k2", "0+A", 0);
            assertOutputKeyValueTimestamp(testOutputTopic, "k2", "0+A+A", 1);
            assertOutputKeyValueTimestamp(testOutputTopic, "k1", "0+A+A", 2);
            assertOutputKeyValueTimestamp(testOutputTopic, "k1", "0+A+A-B", 3);
            assertOutputKeyValueTimestamp(testOutputTopic, "k2", "0+A+A-B", 3);
            assertOutputKeyValueTimestamp(testOutputTopic, "k2", "0+A+A-B-B", 4);
            assertOutputKeyValueTimestamp(testOutputTopic, "k1", "0+A+A-B-B", 4);
        }

    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void timeWindowAggregateManyWindowsTest(final boolean withHeaders) {
        setup(withHeaders);

        final KTable<Windowed<String>, String> customers = groupedStream.cogroup(MockAggregator.TOSTRING_ADDER)
                .windowedBy(TimeWindows.ofSizeWithNoGrace(ofMillis(500L))).aggregate(
                        MockInitializer.STRING_INIT, Materialized.with(Serdes.String(), Serdes.String()));
        customers.toStream().to(OUTPUT);

        try (final TopologyTestDriver driver = new TopologyTestDriverBuilder(builder.build()).withConfig(props).build()) {
            final TestInputTopic<String, String> testInputTopic = driver.createInputTopic(
                    TOPIC, new StringSerializer(), new StringSerializer());
            final TestOutputTopic<Windowed<String>, String> testOutputTopic = driver.createOutputTopic(
                    OUTPUT, new TimeWindowedDeserializer<>(new StringDeserializer(), WINDOW_SIZE), new StringDeserializer());

            testInputTopic.pipeInput("k1", "A", 0);
            testInputTopic.pipeInput("k2", "A", 499);
            testInputTopic.pipeInput("k2", "A", 500L);
            testInputTopic.pipeInput("k1", "A", 500L);

            assertOutputKeyValueTimestamp(testOutputTopic, "k1", "0+A", 0);
            assertOutputKeyValueTimestamp(testOutputTopic, "k2", "0+A", 499);
            assertOutputKeyValueTimestamp(testOutputTopic, "k2", "0+A", 500);
            assertOutputKeyValueTimestamp(testOutputTopic, "k1", "0+A", 500);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void timeWindowAggregateOverlappingWindowsTest(final boolean withHeaders) {
        setup(withHeaders);

        final KTable<Windowed<String>, String> customers = groupedStream.cogroup(MockAggregator.TOSTRING_ADDER)
                .windowedBy(TimeWindows.ofSizeWithNoGrace(ofMillis(500L)).advanceBy(ofMillis(200L))).aggregate(
                        MockInitializer.STRING_INIT, Materialized.with(Serdes.String(), Serdes.String()));
        customers.toStream().to(OUTPUT);

        try (final TopologyTestDriver driver = new TopologyTestDriverBuilder(builder.build()).withConfig(props).build()) {
            final TestInputTopic<String, String> testInputTopic = driver.createInputTopic(
                    TOPIC, new StringSerializer(), new StringSerializer());
            final TestOutputTopic<Windowed<String>, String> testOutputTopic = driver.createOutputTopic(
                    OUTPUT, new TimeWindowedDeserializer<>(new StringDeserializer(), WINDOW_SIZE), new StringDeserializer());

            testInputTopic.pipeInput("k1", "A", 0);
            testInputTopic.pipeInput("k2", "A", 0);
            testInputTopic.pipeInput("k1", "B", 250);
            testInputTopic.pipeInput("k2", "B", 250);
            testInputTopic.pipeInput("k2", "A", 500L);
            testInputTopic.pipeInput("k1", "A", 500L);

            assertOutputKeyValueTimestamp(testOutputTopic, "k1", "0+A", 0);
            assertOutputKeyValueTimestamp(testOutputTopic, "k2", "0+A", 0);
            assertOutputKeyValueTimestamp(testOutputTopic, "k1", "0+A+B", 250);
            assertOutputKeyValueTimestamp(testOutputTopic, "k1", "0+B", 250);
            assertOutputKeyValueTimestamp(testOutputTopic, "k2", "0+A+B", 250);
            assertOutputKeyValueTimestamp(testOutputTopic, "k2", "0+B", 250);
            assertOutputKeyValueTimestamp(testOutputTopic, "k2", "0+B+A", 500);
            assertOutputKeyValueTimestamp(testOutputTopic, "k2", "0+A", 500);
            assertOutputKeyValueTimestamp(testOutputTopic, "k1", "0+B+A", 500);
            assertOutputKeyValueTimestamp(testOutputTopic, "k1", "0+A", 500);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void timeWindowMixAggregatorsManyWindowsTest(final boolean withHeaders) {
        setup(withHeaders);

        final KTable<Windowed<String>, String> customers = windowedCogroupedStream.aggregate(
                MockInitializer.STRING_INIT, Materialized.with(Serdes.String(), Serdes.String()));
        customers.toStream().to(OUTPUT);

        try (final TopologyTestDriver driver = new TopologyTestDriverBuilder(builder.build()).withConfig(props).build()) {
            final TestInputTopic<String, String> testInputTopic = driver.createInputTopic(
                    TOPIC, new StringSerializer(), new StringSerializer());
            final TestInputTopic<String, String> testInputTopic2 = driver.createInputTopic(
                    TOPIC2, new StringSerializer(), new StringSerializer());
            final TestOutputTopic<Windowed<String>, String> testOutputTopic = driver.createOutputTopic(
                    OUTPUT, new TimeWindowedDeserializer<>(new StringDeserializer(), WINDOW_SIZE), new StringDeserializer());

            testInputTopic.pipeInput("k1", "A", 0);
            testInputTopic.pipeInput("k2", "A", 0);
            testInputTopic.pipeInput("k2", "A", 1);
            testInputTopic.pipeInput("k1", "A", 2);
            testInputTopic2.pipeInput("k1", "B", 3);
            testInputTopic2.pipeInput("k2", "B", 3);
            testInputTopic2.pipeInput("k2", "B", 501);
            testInputTopic2.pipeInput("k1", "B", 501);

            assertOutputKeyValueTimestamp(testOutputTopic, "k1", "0+A", 0);
            assertOutputKeyValueTimestamp(testOutputTopic, "k2", "0+A", 0);
            assertOutputKeyValueTimestamp(testOutputTopic, "k2", "0+A+A", 1);
            assertOutputKeyValueTimestamp(testOutputTopic, "k1", "0+A+A", 2);
            assertOutputKeyValueTimestamp(testOutputTopic, "k1", "0+A+A-B", 3);
            assertOutputKeyValueTimestamp(testOutputTopic, "k2", "0+A+A-B", 3);
            assertOutputKeyValueTimestamp(testOutputTopic, "k2", "0-B", 501);
            assertOutputKeyValueTimestamp(testOutputTopic, "k1", "0-B", 501);
        }
    }

    private void assertOutputKeyValueTimestamp(final TestOutputTopic<Windowed<String>, String> outputTopic,
                                               final String expectedKey,
                                               final String expectedValue,
                                               final long expectedTimestamp) {
        final TestRecord<Windowed<String>, String> realRecord = outputTopic.readRecord();
        final TestRecord<String, String> nonWindowedRecord = new TestRecord<>(
                realRecord.getKey().key(), realRecord.getValue(), null, realRecord.timestamp());
        final TestRecord<String, String> testRecord = new TestRecord<>(expectedKey, expectedValue, null, expectedTimestamp);
        assertEquals(testRecord, nonWindowedRecord);
    }
}
