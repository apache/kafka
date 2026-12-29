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
package org.apache.kafka.common.requests;

import org.apache.kafka.common.message.StreamsGroupHeartbeatRequestData;
import org.apache.kafka.common.message.StreamsGroupHeartbeatResponseData;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.protocol.Readable;

import java.util.List;

public class StreamsGroupHeartbeatRequest extends AbstractRequest {

    /**
     * A member epoch of <code>-1</code> means that the member wants to leave the group.
     */
    public static final int LEAVE_GROUP_MEMBER_EPOCH = -1;
    public static final int LEAVE_GROUP_STATIC_MEMBER_EPOCH = -2;

    /**
     * A member epoch of <code>0</code> means that the member wants to join the group.
     */
    public static final int JOIN_GROUP_MEMBER_EPOCH = 0;

    /**
     * @return true if the given version returns {@code GROUP_TYPE_INCOMPATIBLE}; false if the
     *         legacy mapping to {@code GROUP_ID_NOT_FOUND} is used (KIP-1403).
     */
    public static boolean supportsGroupTypeIncompatibleError(int apiVersion) {
        return apiVersion >= 2;
    }

    /**
     * @return true if the given version returns {@code GROUP_STATE_TOO_LARGE}; false if the
     *         legacy mapping to {@code UNKNOWN_SERVER_ERROR} is used (KIP-1403).
     */
    public static boolean supportsGroupStateTooLargeError(int apiVersion) {
        return apiVersion >= 2;
    }

    public static class Builder extends AbstractRequest.Builder<StreamsGroupHeartbeatRequest> {
        private final StreamsGroupHeartbeatRequestData data;

        public Builder(StreamsGroupHeartbeatRequestData data) {
            super(ApiKeys.STREAMS_GROUP_HEARTBEAT);
            this.data = data;
        }

        @Override
        public StreamsGroupHeartbeatRequest build(short version) {
            if (version == 0) {
                // TaskOffsets/TaskEndOffsets are only supported by brokers supporting v1+ request versions
                data.setTaskOffsets(null);
                data.setTaskEndOffsets(null);
                // A v0 coordinator rejects a heartbeat that reports an owned warm-up task, so a member that
                // holds one after downgrading to v0 must report none. Unlike the two fields above, null is
                // not a safe unconditional value here: it means "unchanged", but a v0 coordinator separately
                // requires the three owned-task lists to be all null or all non-null, and active/standby tasks stay
                // null on the very same heartbeats where warmup tasks would. So this only clears the list when it is
                // non-null, i.e. only on a heartbeat that is (re-)sending the assignment this round -- the same
                // heartbeats where active/standby tasks are non-null too.
                if (data.warmupTasks() != null) {
                    data.setWarmupTasks(List.of());
                }
            }
            return new StreamsGroupHeartbeatRequest(data, version);
        }

        @Override
        public String toString() {
            return data.toString();
        }
    }

    private final StreamsGroupHeartbeatRequestData data;

    public StreamsGroupHeartbeatRequest(StreamsGroupHeartbeatRequestData data, short version) {
        super(ApiKeys.STREAMS_GROUP_HEARTBEAT, version);
        this.data = data;
    }

    @Override
    public AbstractResponse getErrorResponse(int throttleTimeMs, Throwable e) {
        return new StreamsGroupHeartbeatResponse(
            new StreamsGroupHeartbeatResponseData()
                .setThrottleTimeMs(throttleTimeMs)
                .setErrorCode(Errors.forException(e).code())
        );
    }

    @Override
    public StreamsGroupHeartbeatRequestData data() {
        return data;
    }

    public static StreamsGroupHeartbeatRequest parse(Readable readable, short version) {
        return new StreamsGroupHeartbeatRequest(new StreamsGroupHeartbeatRequestData(
            readable, version), version);
    }
}
