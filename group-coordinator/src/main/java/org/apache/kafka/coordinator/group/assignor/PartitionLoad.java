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
package org.apache.kafka.coordinator.group.assignor;

/**
 * Load observed for one share partition by its leader.
 *
 * @param acquirable Records another member could acquire now: AVAILABLE records in the in-flight
 *                   window plus unread records that still fit in the window.
 * @param acquired   Records currently acquired by members.
 * @param holders    Distinct members currently holding acquired records.
 */
public record PartitionLoad(long acquirable, long acquired, int holders) {
}
