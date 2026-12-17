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
package org.apache.kafka.streams.processor.internals.assignment;

import org.apache.kafka.streams.errors.TaskAssignmentException;
import org.apache.kafka.streams.processor.TaskId;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;

import static org.apache.kafka.streams.processor.internals.assignment.StreamsAssignmentProtocolVersions.MIN_NAMED_TOPOLOGY_VERSION;

/**
 * Utility class for common assignment or consumer protocol utility methods such as de/serialization
 */
public class ConsumerProtocolUtils {

    /**
     * @throws IOException if cannot write to output stream
     */
    public static void writeTaskIdTo(final TaskId taskId, final DataOutputStream out, final int version) throws IOException {
        out.writeInt(taskId.subtopology());
        out.writeInt(taskId.partition());
        if (version >= MIN_NAMED_TOPOLOGY_VERSION) {
            out.writeInt(0);
        }
    }

    /**
     * @throws IOException if cannot read from input stream
     */
    public static TaskId readTaskIdFrom(final DataInputStream in, final int version) throws IOException {
        final int subtopology = in.readInt();
        final int partition = in.readInt();
        if (version >= MIN_NAMED_TOPOLOGY_VERSION) {
            final int numNamedTopologyChars = in.readInt();
            if (numNamedTopologyChars != 0) {
                throw new TaskAssignmentException("Named topologies are not supported");
            }
        }
        return new TaskId(subtopology, partition);
    }

    public static void writeTaskIdTo(final TaskId taskId, final ByteBuffer buf, final int version) {
        buf.putInt(taskId.subtopology());
        buf.putInt(taskId.partition());
        if (version >= MIN_NAMED_TOPOLOGY_VERSION) {
            buf.putInt(0);
        }
    }
    
    public static TaskId readTaskIdFrom(final ByteBuffer buf, final int version) {
        final int subtopology = buf.getInt();
        final int partition = buf.getInt();
        if (version >= MIN_NAMED_TOPOLOGY_VERSION) {
            final int numNamedTopologyChars = buf.getInt();
            if (numNamedTopologyChars != 0) {
                throw new TaskAssignmentException("Named topologies are not supported");
            }
        }
        return new TaskId(subtopology, partition);
    }
}
