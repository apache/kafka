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

package org.apache.kafka.server.share.persister;

import org.apache.kafka.common.Node;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.message.WriteShareGroupStateResponseData;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.requests.WriteShareGroupStateRequest;
import org.apache.kafka.common.requests.WriteShareGroupStateResponse;
import org.apache.kafka.server.share.persister.PersisterStateManagerTest.PersisterStateManagerBuilder;
import org.apache.kafka.server.util.RequestAndCompletionHandler;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;

import static org.apache.kafka.server.share.persister.PersisterStateManagerTest.fencedWrite;
import static org.apache.kafka.server.share.persister.PersisterStateManagerTest.getCoordinatorCacheHelper;
import static org.apache.kafka.server.share.persister.PersisterStateManagerTest.onlyRequest;
import static org.apache.kafka.server.share.persister.PersisterStateManagerTest.writePartitionResult;
import static org.apache.kafka.server.share.persister.PersisterStateManagerTest.writeStateClientResponse;
import static org.apache.kafka.server.share.persister.PersisterStateManagerTest.writeStateResult;
import static org.apache.kafka.server.share.persister.PersisterStateManagerTest.writtenPartitions;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class PersisterStateManagerWriteOrderTest {

    @Test
    public void testWritesOfOneSharePartitionGetTheirOwnResult() {
        String groupId = "group1";
        Uuid topicId = Uuid.randomUuid();
        PersisterStateManager stateManager = PersisterStateManagerBuilder.builder()
            .withCacheHelper(getCoordinatorCacheHelper(new Node(1, "localhost", 9092)))
            .build();
        List<CompletableFuture<WriteShareGroupStateResponse>> results = new ArrayList<>();
        for (int partition : List.of(1, 0, 0, 0)) {
            CompletableFuture<WriteShareGroupStateResponse> result = new CompletableFuture<>();
            results.add(result);
            stateManager.enqueue(stateManager.new FencedWriteStateHandler(groupId, topicId, fencedWrite(partition), result));
        }
        RequestAndCompletionHandler first = onlyRequest(stateManager.generateRequests());
        for (int i = 0; i < 3; i++) {
            assertTrue(stateManager.generateRequests().isEmpty());
        }
        first.handler.onComplete(writeStateClientResponse(new WriteShareGroupStateResponseData()
            .setResults(List.of(writeStateResult(topicId, writePartitionResult(1, Errors.NONE))))));

        RequestAndCompletionHandler second = onlyRequest(stateManager.generateRequests());
        assertEquals(3, writtenPartitions(second).size());
        second.handler.onComplete(writeStateClientResponse(new WriteShareGroupStateResponseData().setResults(List.of(writeStateResult(topicId,
            writePartitionResult(0, Errors.FENCED_STATE_EPOCH), writePartitionResult(0, Errors.NONE), writePartitionResult(0, Errors.INVALID_RECORD_STATE))))));

        assertEquals(List.of(Errors.NONE, Errors.FENCED_STATE_EPOCH, Errors.NONE, Errors.INVALID_RECORD_STATE), results.stream()
            .map(result -> Errors.forCode(result.join().data().results().get(0).partitions().get(0).errorCode())).toList());
    }

    @Test
    public void testTransactionalWriteIsSentAfterEarlierWritesOfItsSharePartition() {
        String groupId = "group1";
        Uuid topicId = Uuid.randomUuid();
        PersisterStateManager stateManager = PersisterStateManagerBuilder.builder()
            .withCacheHelper(getCoordinatorCacheHelper(new Node(1, "localhost", 9092)))
            .build();
        for (int partition : List.of(1, 0, 2)) {
            stateManager.enqueue(stateManager.new FencedWriteStateHandler(groupId, topicId, fencedWrite(partition), new CompletableFuture<>()));
        }
        CompletableFuture<WriteShareGroupStateResponse> earlier = new CompletableFuture<>();
        stateManager.enqueue(stateManager.new FencedWriteStateHandler(groupId, topicId, fencedWrite(0), earlier));
        stateManager.enqueue(stateManager.new TransactionalWriteStateHandler(groupId, topicId, fencedWrite(0), "txn", 17L, (short) 2,
            new CompletableFuture<>()));
        RequestAndCompletionHandler first = onlyRequest(stateManager.generateRequests());
        for (int i = 0; i < 3; i++) {
            assertTrue(stateManager.generateRequests().isEmpty());
        }

        List<RequestAndCompletionHandler> requests = List.copyOf(stateManager.generateRequests());

        assertEquals(2, requests.size());
        assertEquals(List.of(fencedWrite(0), fencedWrite(0)), writtenPartitions(requests.get(0)));
        assertEquals("txn", ((WriteShareGroupStateRequest) requests.get(1).request.build()).data().transactionalId());
        requests.get(0).handler.onComplete(writeStateClientResponse(new WriteShareGroupStateResponseData().setResults(List.of(
            writeStateResult(topicId, writePartitionResult(0, Errors.NONE), writePartitionResult(0, Errors.NONE))))));
        assertTrue(earlier.isDone());
        // The write for the other share partition still waits for the response of the first request.
        assertTrue(stateManager.generateRequests().isEmpty());
        first.handler.onComplete(writeStateClientResponse(new WriteShareGroupStateResponseData()
            .setResults(List.of(writeStateResult(topicId, writePartitionResult(1, Errors.NONE))))));
        assertEquals(List.of(fencedWrite(2)), writtenPartitions(onlyRequest(stateManager.generateRequests())));
    }
}
