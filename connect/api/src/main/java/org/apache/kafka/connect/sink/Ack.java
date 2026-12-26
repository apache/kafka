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
 * A verdict that a {@link ShareSinkTask} returns for a record from {@link ShareSinkTask#acknowledgements()}.
 */
@InterfaceAudience.Public
public final class Ack {

    /**
     * The record is durably written.
     */
    public static final Ack ACCEPT = new Ack(AckType.ACCEPT, null);

    /**
     * The record was not written and should be delivered again later.
     */
    public static final Ack RELEASE = new Ack(AckType.RELEASE, null);

    private final AckType type;
    private final Throwable cause;

    private Ack(AckType type, Throwable cause) {
        this.type = type;
        this.cause = cause;
    }

    /**
     * The record can never be written, for example because it is malformed.
     *
     * @param cause why the record cannot be written; may be null
     * @return an {@link AckType#ERRANT_RECORD} verdict
     */
    public static Ack errant(Throwable cause) {
        return new Ack(AckType.ERRANT_RECORD, cause);
    }

    /**
     * @return the kind of this verdict
     */
    public AckType type() {
        return type;
    }

    /**
     * @return the cause passed to {@link #errant(Throwable)}, or null
     */
    public Throwable cause() {
        return cause;
    }

    @Override
    public String toString() {
        return cause == null ? type.name() : type + "(" + cause + ")";
    }
}
