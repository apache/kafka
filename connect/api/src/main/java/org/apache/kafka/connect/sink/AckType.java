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
package org.apache.kafka.connect.sink;

import org.apache.kafka.common.annotation.InterfaceAudience;

/**
 * The kinds of verdict a {@link ShareSinkTask} can report for a record.
 */
@InterfaceAudience.Public
public enum AckType {

    /**
     * The record is durably written. The runtime acknowledges it to the broker as accepted.
     */
    ACCEPT,

    /**
     * The record was not written. The runtime releases it, so the broker delivers it again later,
     * possibly to another task.
     */
    RELEASE,

    /**
     * The record can never be written, for example because it is malformed. The runtime handles it under the
     * connector's {@code errors.tolerance}. Share mode currently requires {@code errors.tolerance=none}, so the
     * task fails.
     */
    ERRANT_RECORD
}
