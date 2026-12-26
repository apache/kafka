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
package org.apache.kafka.clients.admin.internals;

import org.apache.kafka.common.acl.AclOperation;
import org.apache.kafka.common.requests.MetadataResponse;
import org.apache.kafka.common.utils.Utils;

import org.junit.jupiter.api.Test;

import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

public class AdminUtilsTest {

    @Test
    public void testOmittedAuthorizedOperationsReturnsNull() {
        assertNull(AdminUtils.validAclOperations(MetadataResponse.AUTHORIZED_OPERATIONS_OMITTED));
    }

    @Test
    public void testNoOperationsReturnsEmptySet() {
        assertEquals(Set.of(), AdminUtils.validAclOperations(0));
    }

    @Test
    public void testReadAndWriteOperations() {
        int bits = Utils.to32BitField(Set.of(AclOperation.READ.code(), AclOperation.WRITE.code()));
        assertEquals(Set.of(AclOperation.READ, AclOperation.WRITE), AdminUtils.validAclOperations(bits));
    }

    @Test
    public void testUnknownAnyAndAllAreFiltered() {
        int bits = Utils.to32BitField(Set.of(
            AclOperation.UNKNOWN.code(),
            AclOperation.ANY.code(),
            AclOperation.ALL.code(),
            AclOperation.READ.code()));
        assertEquals(Set.of(AclOperation.READ), AdminUtils.validAclOperations(bits));
    }

    @Test
    public void testUnrecognizedBitIsFiltered() {
        byte unrecognizedBit = 30;
        int bits = Utils.to32BitField(Set.of(unrecognizedBit, AclOperation.READ.code()));
        assertEquals(Set.of(AclOperation.READ), AdminUtils.validAclOperations(bits));
    }
}
