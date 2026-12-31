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

package org.apache.kafka.metadata.placement;

import org.apache.kafka.common.annotation.InterfaceStability;

import java.util.OptionalInt;

/**
 * Specifies a replica placement that we want to make.
 *
 * @param startPartition        The ID of the first partition to place.
 * @param numPartitions         The number of partitions to place.
 * @param numReplicas           The number of replicas of each partition.
 * @param partitionZeroLeader   The preferred leader of partition 0 if the topic already
 *                              exists, so that the new partitions can continue the leader
 *                              rotation of the existing ones. Empty for a new topic.
 */
@InterfaceStability.Unstable
public record PlacementSpec(int startPartition, int numPartitions, short numReplicas, OptionalInt partitionZeroLeader) {
    public PlacementSpec(int startPartition, int numPartitions, short numReplicas) {
        this(startPartition, numPartitions, numReplicas, OptionalInt.empty());
    }
}
