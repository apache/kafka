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

import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.message.AddPartitionsToTxnRequestData.AddPartitionsToTxnTopic;
import org.apache.kafka.common.message.AddPartitionsToTxnRequestData.AddPartitionsToTxnTransaction;
import org.apache.kafka.common.message.AddPartitionsToTxnResponseData;
import org.apache.kafka.common.message.AddPartitionsToTxnResponseData.AddPartitionsToTxnResult;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.utils.annotation.ApiKeyVersionsSource;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.apache.kafka.common.requests.AddPartitionsToTxnResponse.errorsForTransaction;
import static org.junit.jupiter.api.Assertions.assertEquals;

public class AddPartitionsToTxnRequestTest {
    private static final int PRODUCER_ID = 10;
    private static final short PRODUCER_EPOCH = 1;
    private static final int THROTTLE_TIME_MS = 10;
    private static final TopicPartition TP_0 = new TopicPartition("topic", 0);
    private static final TopicPartition TP_1 = new TopicPartition("topic", 1);
    private final String transactionalId1 = "transaction1";
    private final String transactionalId2 = "transaction2";

    @ParameterizedTest
    @ApiKeyVersionsSource(apiKey = ApiKeys.ADD_PARTITIONS_TO_TXN)
    public void testConstructor(short version) {
        
        AddPartitionsToTxnRequest request;

        if (version < 4) {
            List<TopicPartition> partitions = new ArrayList<>();
            partitions.add(TP_0);
            partitions.add(TP_1);

            AddPartitionsToTxnRequest.Builder builder = AddPartitionsToTxnRequest.Builder.forClient(transactionalId1, PRODUCER_ID, PRODUCER_EPOCH, partitions);
            request = builder.build(version);

            assertEquals(transactionalId1, request.data().v3AndBelowTransactionalId());
            assertEquals(PRODUCER_ID, request.data().v3AndBelowProducerId());
            assertEquals(PRODUCER_EPOCH, request.data().v3AndBelowProducerEpoch());
            assertEquals(partitions, AddPartitionsToTxnRequest.getPartitions(request.data().v3AndBelowTopics()));
        } else {
            List<AddPartitionsToTxnTransaction> transactions = createTwoTransactions();

            AddPartitionsToTxnRequest.Builder builder = AddPartitionsToTxnRequest.Builder.forBroker(transactions, ApiKeys.ADD_PARTITIONS_TO_TXN.requestHeaderVersion(version));
            request = builder.build(version);

            assertEquals(transactions, request.data().transactions());
        }
        AddPartitionsToTxnResponse response = request.getErrorResponse(THROTTLE_TIME_MS, Errors.UNKNOWN_TOPIC_OR_PARTITION.exception());

        assertEquals(THROTTLE_TIME_MS, response.throttleTimeMs());
        
        if (version >= 4) {
            assertEquals(Errors.UNKNOWN_TOPIC_OR_PARTITION.code(), response.data().errorCode());
            // Since the error is top level, we count it as one error in the counts.
            assertEquals(Collections.singletonMap(Errors.UNKNOWN_TOPIC_OR_PARTITION, 1), response.errorCounts());
        } else {
            assertEquals(Collections.singletonMap(Errors.UNKNOWN_TOPIC_OR_PARTITION, 2), response.errorCounts());  
        }
    }
    
    @Test
    public void testBatchedRequests() {
        List<AddPartitionsToTxnTransaction> transactions = createTwoTransactions();

        AddPartitionsToTxnRequest.Builder builder = AddPartitionsToTxnRequest.Builder.forBroker(transactions, ApiKeys.ADD_PARTITIONS_TO_TXN.requestHeaderVersion(ApiKeys.ADD_PARTITIONS_TO_TXN.latestVersion()));
        AddPartitionsToTxnRequest request = builder.build();
        
        Map<String, List<TopicPartition>> expectedMap = new HashMap<>();
        expectedMap.put(transactionalId1, Collections.singletonList(TP_0));
        expectedMap.put(transactionalId2, Collections.singletonList(TP_1));
        
        assertEquals(expectedMap, request.partitionsByTransaction());

        List<AddPartitionsToTxnResponseData.AddPartitionsToTxnResult> results = new ArrayList<>();
        
        results.add(request.errorResponseForTransaction(transactions.get(0), Errors.UNKNOWN_TOPIC_OR_PARTITION));
        results.add(request.errorResponseForTransaction(transactions.get(1), Errors.TRANSACTIONAL_ID_AUTHORIZATION_FAILED));
        
        AddPartitionsToTxnResponse response = new AddPartitionsToTxnResponse(new AddPartitionsToTxnResponseData()
                .setResultsByTransaction(results)
                .setThrottleTimeMs(THROTTLE_TIME_MS));
        
        assertEquals(Collections.singletonMap(TP_0, Errors.UNKNOWN_TOPIC_OR_PARTITION), errorsForTransaction(response.getTransactionTopicResults(transactionalId1)));
        assertEquals(Collections.singletonMap(TP_1, Errors.TRANSACTIONAL_ID_AUTHORIZATION_FAILED), errorsForTransaction(response.getTransactionTopicResults(transactionalId2)));
    }
    
    @Test
    public void testNormalizeRequest() {
        List<TopicPartition> partitions = new ArrayList<>();
        partitions.add(TP_0);
        partitions.add(TP_1);

        AddPartitionsToTxnRequest.Builder builder = AddPartitionsToTxnRequest.Builder.forClient(transactionalId1, PRODUCER_ID, PRODUCER_EPOCH, partitions);
        AddPartitionsToTxnRequest request = builder.build((short) 3);

        AddPartitionsToTxnRequest singleton = request.normalizeRequest();
        assertEquals(partitions, singleton.partitionsByTransaction().get(transactionalId1));
        
        AddPartitionsToTxnTransaction transaction = singleton.data().transactions().get(0);
        assertEquals(PRODUCER_ID, transaction.producerId());
        assertEquals(PRODUCER_EPOCH, transaction.producerEpoch());
    }
    
    @ParameterizedTest
    @ApiKeyVersionsSource(apiKey = ApiKeys.ADD_PARTITIONS_TO_TXN)
    public void testErrorResponseWithRepeatedPartition(short version) {
        AddPartitionsToTxnRequest request = AddPartitionsToTxnRequest.Builder
            .forClient(transactionalId1, PRODUCER_ID, PRODUCER_EPOCH, Collections.nCopies(1001, TP_0))
            .build((short) 3)
            .normalizeRequest();
        AddPartitionsToTxnResult result = request.errorResponseForTransaction(
            request.data().transactions().get(0), Errors.NOT_COORDINATOR);
        AddPartitionsToTxnResponseData data = new AddPartitionsToTxnResponseData();
        if (version < 4) {
            data.setResultsByTopicV3AndBelow(result.topicResults());
        } else {
            data.setResultsByTransaction(Collections.singletonList(result));
        }

        AddPartitionsToTxnResponse response = AddPartitionsToTxnResponse.parse(
            new AddPartitionsToTxnResponse(data).serialize(version), version);

        assertEquals(data, response.data());
    }

    private List<AddPartitionsToTxnTransaction> createTwoTransactions() {
        List<AddPartitionsToTxnTopic> topics0 = Collections.singletonList(new AddPartitionsToTxnTopic()
                .setName(TP_0.topic())
                .setPartitions(Collections.singletonList(TP_0.partition())));
        List<AddPartitionsToTxnTopic> topics1 = Collections.singletonList(new AddPartitionsToTxnTopic()
                .setName(TP_1.topic())
                .setPartitions(Collections.singletonList(TP_1.partition())));

        List<AddPartitionsToTxnTransaction> transactions = new ArrayList<>();
        transactions.add(new AddPartitionsToTxnTransaction()
                .setTransactionalId(transactionalId1)
                .setProducerId(PRODUCER_ID)
                .setProducerEpoch(PRODUCER_EPOCH)
                .setVerifyOnly(true)
                .setTopics(topics0));
        transactions.add(new AddPartitionsToTxnTransaction()
                .setTransactionalId(transactionalId2)
                .setProducerId(PRODUCER_ID + 1)
                .setProducerEpoch((short) (PRODUCER_EPOCH + 1))
                .setVerifyOnly(false)
                .setTopics(topics1));
        return transactions;
    }
}
