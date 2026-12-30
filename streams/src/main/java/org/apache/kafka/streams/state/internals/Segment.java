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

import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.state.KeyValueStore;

import java.io.IOException;

public interface Segment extends KeyValueStore<Bytes, byte[]>, BatchWritingStore, Comparable<Segment> {

    long id();

    void destroy() throws IOException;

    void deleteRange(Bytes keyFrom, Bytes keyTo);

    void writePosition();

    /**
     * Flushes the data and the committed offsets of this segment to disk if it holds writes that are only in memory.
     *
     * @return whether a flush ran
     */
    default boolean flushIfDirty() {
        return false;
    }

    @Override
    default int compareTo(final Segment segment) {
        return Long.compare(id(), segment.id());
    }
}
