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

import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.streams.kstream.Windowed;
import org.apache.kafka.streams.processor.api.Record;
import org.apache.kafka.streams.processor.internals.InternalProcessorContext;
import org.apache.kafka.streams.state.AggregationWithHeaders;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;

import java.nio.charset.StandardCharsets;

import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.STRICT_STUBS)
public class SessionCacheFlushListenerWithHeaderTest {
    @Test
    public void shouldForwardKeyNewValueOldValueAndTimestamp() {
        @SuppressWarnings("unchecked")
        final InternalProcessorContext<Windowed<String>, Change<String>> context = mock(InternalProcessorContext.class);
        doNothing().when(context).forward(
            new Record<>(
                new Windowed<>("key", new SessionWindow(21L, 73L)),
                new Change<>("newValue", "oldValue"),
                73L));

        new SessionCacheFlushListenerWithHeader<>(context).apply(
            new Record<>(
                new Windowed<>("key", new SessionWindow(21L, 73L)),
                new Change<>(
                    AggregationWithHeaders.make("newValue", new RecordHeaders()),
                    AggregationWithHeaders.make("oldValue", new RecordHeaders())),
                42L));

        verify(context, times(2)).setCurrentNode(null);
    }

    @Test
    public void shouldForwardRecordHeadersForUpdateAndTombstone() {
        @SuppressWarnings("unchecked")
        final InternalProcessorContext<Windowed<String>, Change<String>> context = mock(InternalProcessorContext.class);
        final Headers updateHeaders = new RecordHeaders().add("h1", "v1".getBytes(StandardCharsets.UTF_8));
        final Headers deleteHeaders = new RecordHeaders().add("h2", "v2".getBytes(StandardCharsets.UTF_8));

        doNothing().when(context).forward(
            new Record<>(
                new Windowed<>("key", new SessionWindow(21L, 73L)),
                new Change<>("newValue", "oldValue"),
                73L,
                updateHeaders));
        doNothing().when(context).forward(
            new Record<>(
                new Windowed<>("key", new SessionWindow(21L, 73L)),
                new Change<>(null, "oldValue"),
                73L,
                deleteHeaders));

        final SessionCacheFlushListenerWithHeader<String, String> listener = new SessionCacheFlushListenerWithHeader<>(context);
        listener.apply(
            new Record<>(
                new Windowed<>("key", new SessionWindow(21L, 73L)),
                new Change<>(
                    AggregationWithHeaders.make("newValue", new RecordHeaders()),
                    AggregationWithHeaders.make("oldValue", new RecordHeaders())),
                42L,
                updateHeaders));
        listener.apply(
            new Record<>(
                new Windowed<>("key", new SessionWindow(21L, 73L)),
                new Change<>(
                    null,
                    AggregationWithHeaders.make("oldValue", new RecordHeaders())),
                42L,
                deleteHeaders));

        verify(context, times(4)).setCurrentNode(null);
    }
}
