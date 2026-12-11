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
package org.apache.kafka.server.storage.log;

import org.apache.kafka.common.security.auth.KafkaPrincipal;

/**
 * Identifies who issued a consumer fetch, so that reads from remote storage can be attributed to them.
 * <p>
 * Unlike {@link org.apache.kafka.common.replica.ClientMetadata}, which is only populated for Fetch requests
 * version 11 and later because it exists for preferred read replica selection, this is captured for every
 * consumer fetch regardless of the request version. This is an internal class and not a public API.
 *
 * @param principal the authenticated principal of the connection
 * @param clientId  the client id sent in the request header, possibly empty
 */
public record RemoteFetchRequester(KafkaPrincipal principal, String clientId) {
}
