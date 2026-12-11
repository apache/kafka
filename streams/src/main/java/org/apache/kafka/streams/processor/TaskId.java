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
package org.apache.kafka.streams.processor;

import org.apache.kafka.common.annotation.InterfaceAudience;
import org.apache.kafka.streams.errors.TaskIdFormatException;

import java.util.Objects;

/**
 * The task ID representation composed as subtopology plus the assigned partition ID.
 */
@InterfaceAudience.Public
public class TaskId implements Comparable<TaskId> {

    /** The ID of the subtopology. */
    private final int subtopology;
    /** The ID of the partition. */
    private final int partition;

    public TaskId(final int subtopology, final int partition) {
        this.subtopology = subtopology;
        this.partition = partition;
    }

    public int subtopology() {
        return subtopology;
    }

    public int partition() {
        return partition;
    }

    @Override
    public String toString() {
        return subtopology + "_" + partition;
    }

    /**
     * @throws TaskIdFormatException if the taskIdStr is not a valid {@link TaskId}
     */
    public static TaskId parse(final String taskIdStr) {
        try {
            final int index = taskIdStr.indexOf('_');

            final int topicGroupId = Integer.parseInt(taskIdStr.substring(0, index));
            final int partition = Integer.parseInt(taskIdStr.substring(index + 1));

            return new TaskId(topicGroupId, partition);
        } catch (final Exception e) {
            throw new TaskIdFormatException(taskIdStr);
        }
    }

    @Override
    public boolean equals(final Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        final TaskId taskId = (TaskId) o;

        return subtopology == taskId.subtopology && partition == taskId.partition;
    }

    @Override
    public int hashCode() {
        return Objects.hash(subtopology, partition);
    }

    @Override
    public int compareTo(final TaskId other) {
        final int comparingTopicGroupId = Integer.compare(this.subtopology, other.subtopology);
        return comparingTopicGroupId != 0 ? comparingTopicGroupId : Integer.compare(this.partition, other.partition);
    }
}
