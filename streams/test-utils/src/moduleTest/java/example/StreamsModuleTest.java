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
package example;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.TopologyTestDriver;
import org.apache.kafka.streams.TopologyTestDriverBuilder;
import org.apache.kafka.streams.processor.api.MockProcessorContext;
import org.apache.kafka.streams.test.TestRecord;

import java.time.Instant;

public class StreamsModuleTest {
    @SuppressWarnings("deprecation")
    public static void main(final String[] args) {
        new MockProcessorContext<>();
        new org.apache.kafka.streams.processor.MockProcessorContext();

        final var strings = Serdes.String();
        final Topology topology = new Topology()
            .addSource("source", strings.deserializer(), strings.deserializer(), "input")
            .addSink("sink", "output", strings.serializer(), strings.serializer(), "source");
        try (TopologyTestDriver driver = new TopologyTestDriverBuilder(topology).build()) {
            final TestInputTopic<String, String> input =
                driver.createInputTopic("input", strings.serializer(), strings.serializer());
            final TestOutputTopic<String, String> output =
                driver.createOutputTopic("output", strings.deserializer(), strings.deserializer());
            final var record = new TestRecord<>("key", "value", Instant.EPOCH);
            input.pipeInput(record);
            if (!record.equalsIgnorePartition(output.readRecord()) || !output.isEmpty()) {
                throw new AssertionError("Unexpected test driver output");
            }
        }
    }
}
