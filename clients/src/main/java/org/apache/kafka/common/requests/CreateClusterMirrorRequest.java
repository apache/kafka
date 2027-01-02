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

import org.apache.kafka.common.message.CreateClusterMirrorRequestData;
import org.apache.kafka.common.message.CreateClusterMirrorResponseData;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.Readable;

public class CreateClusterMirrorRequest extends AbstractRequest {
    public static class Builder extends AbstractRequest.Builder<CreateClusterMirrorRequest> {
        private final CreateClusterMirrorRequestData data;

        public Builder(CreateClusterMirrorRequestData data) {
            this(data, false);
        }

        public Builder(CreateClusterMirrorRequestData data, boolean enableUnstableLastVersion) {
            super(ApiKeys.CREATE_CLUSTER_MIRROR, enableUnstableLastVersion);
            this.data = data;
        }

        @Override
        public CreateClusterMirrorRequest build(short version) {
            return new CreateClusterMirrorRequest(data, version);
        }

        @Override
        public String toString() {
            return maskData(data);
        }
    }

    private final CreateClusterMirrorRequestData data;

    public CreateClusterMirrorRequest(CreateClusterMirrorRequestData data, short version) {
        super(ApiKeys.CREATE_CLUSTER_MIRROR, version);
        this.data = data;
    }

    @Override
    public CreateClusterMirrorRequestData data() {
        return data;
    }

    @Override
    public CreateClusterMirrorResponse getErrorResponse(int throttleTimeMs, Throwable e) {
        ApiError error = ApiError.fromThrowable(e);
        return new CreateClusterMirrorResponse(new CreateClusterMirrorResponseData()
            .setThrottleTimeMs(throttleTimeMs)
            .setErrorCode(error.error().code())
            .setErrorMessage(error.message()));
    }

    public static CreateClusterMirrorRequest parse(Readable readable, short version) {
        return new CreateClusterMirrorRequest(new CreateClusterMirrorRequestData(readable, version), version);
    }

    // It is not safe to print all config values, as they may contain the source cluster credentials
    private static String maskData(CreateClusterMirrorRequestData data) {
        CreateClusterMirrorRequestData tempData = data.duplicate();
        tempData.config().forEach(config -> config.setValue("REDACTED"));
        return tempData.toString();
    }

    @Override
    public String toString() {
        return maskData(data);
    }
}
