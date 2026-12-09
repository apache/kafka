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

import org.apache.kafka.common.errors.AuthenticationException;
import org.apache.kafka.common.errors.AuthorizationException;
import org.apache.kafka.common.errors.MismatchedEndpointTypeException;
import org.apache.kafka.common.errors.SecurityDisabledException;
import org.apache.kafka.common.errors.UnsupportedEndpointTypeException;
import org.apache.kafka.common.errors.UnsupportedForMessageFormatException;
import org.apache.kafka.common.errors.UnsupportedVersionException;
import org.apache.kafka.common.internals.UnsupportedProtocolFieldException;
import org.apache.kafka.common.message.ProduceRequestData;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.ByteBufferAccessor;
import org.apache.kafka.common.protocol.Message;
import org.apache.kafka.common.protocol.ObjectSerializationCache;
import org.apache.kafka.common.record.internal.RecordBatch;
import org.apache.kafka.common.record.internal.Records;
import org.apache.kafka.common.resource.ResourceType;

import java.nio.ByteBuffer;
import java.util.Iterator;
import java.util.Optional;
import java.util.function.Predicate;

public final class RequestUtils {

    private RequestUtils() {}

    // The first CreateAcls, DescribeAcls and DeleteAcls version that supports the CLUSTER_MIRROR resource type.
    public static final short MIN_CLUSTER_MIRROR_ACLS_VERSION = 4;

    /**
     * Returns false if the given ACL resource type is CLUSTER_MIRROR and the given CreateAcls, DescribeAcls or
     * DeleteAcls version is below {@link #MIN_CLUSTER_MIRROR_ACLS_VERSION}. Other resource types are not checked
     * because every version supports them, except USER (version 3+), which was never checked when it was added.
     */
    public static boolean isAclsResourceTypeSupported(byte resourceType, short version) {
        if (resourceType == ResourceType.CLUSTER_MIRROR.code())
            return version >= MIN_CLUSTER_MIRROR_ACLS_VERSION;
        return true;
    }

    /**
     * Used by the request builders, so it only runs on the client. Throws {@link UnsupportedProtocolFieldException}
     * if {@link #isAclsResourceTypeSupported(byte, short)} returns false.
     */
    static void validateAclsResourceType(byte resourceType, ApiKeys apiKey, short version) {
        if (!isAclsResourceTypeSupported(resourceType, version))
            throw new UnsupportedProtocolFieldException(ResourceType.CLUSTER_MIRROR.name(), apiKey.name(), version, MIN_CLUSTER_MIRROR_ACLS_VERSION);
    }

    public static Optional<Integer> getLeaderEpoch(int leaderEpoch) {
        return leaderEpoch == RecordBatch.NO_PARTITION_LEADER_EPOCH ?
            Optional.empty() : Optional.of(leaderEpoch);
    }

    public static boolean hasTransactionalRecords(ProduceRequest request) {
        return flag(request, RecordBatch::isTransactional);
    }

    /**
     * find a flag from all records of a produce request.
     * @param request produce request
     * @param predicate used to predicate the record
     * @return true if there is any matched flag in the produce request. Otherwise, false
     */
    static boolean flag(ProduceRequest request, Predicate<RecordBatch> predicate) {
        for (ProduceRequestData.TopicProduceData tp : request.data().topicData()) {
            for (ProduceRequestData.PartitionProduceData p : tp.partitionData()) {
                if (p.records() instanceof Records) {
                    Iterator<? extends RecordBatch> iter = (((Records) p.records())).batchIterator();
                    if (iter.hasNext() && predicate.test(iter.next())) return true;
                }
            }
        }
        return false;
    }

    public static ByteBuffer serialize(
        Message header,
        short headerVersion,
        Message apiMessage,
        short apiVersion
    ) {
        ObjectSerializationCache cache = new ObjectSerializationCache();

        int headerSize = header.size(cache, headerVersion);
        int messageSize = apiMessage.size(cache, apiVersion);
        ByteBufferAccessor writable = new ByteBufferAccessor(ByteBuffer.allocate(headerSize + messageSize));

        header.write(writable, cache, headerVersion);
        apiMessage.write(writable, cache, apiVersion);

        writable.flip();
        return writable.buffer();
    }

    public static boolean isFatalException(Throwable e) {
        return e instanceof AuthenticationException ||
            e instanceof AuthorizationException ||
            e instanceof MismatchedEndpointTypeException ||
            e instanceof SecurityDisabledException ||
            e instanceof UnsupportedVersionException ||
            e instanceof UnsupportedEndpointTypeException ||
            e instanceof UnsupportedForMessageFormatException;
    }
}
