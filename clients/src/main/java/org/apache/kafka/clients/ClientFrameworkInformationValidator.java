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
package org.apache.kafka.clients;

import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.common.requests.ApiVersionsRequest;

/**
 * Validates the client framework information configurations (<code>client.framework.name</code>,
 * <code>client.framework.version</code> and <code>client.framework.id</code>). The values are optional,
 * but if specified, they must satisfy the same rules that the broker applies to the client framework
 * information in the ApiVersions request. Validating in the client means that a misconfiguration fails
 * fast with a {@link ConfigException}, rather than the broker rejecting the ApiVersions request.
 */
public class ClientFrameworkInformationValidator implements ConfigDef.Validator {

    @Override
    public void ensureValid(String name, Object value) {
        if (value != null && !ApiVersionsRequest.isFrameworkInformationValid((String) value)) {
            throw new ConfigException(name, value, "Value must be " + this);
        }
    }

    @Override
    public String toString() {
        return "null or a string of at most " + ApiVersionsRequest.MAX_FRAMEWORK_NAME_VERSION_ID_LENGTH +
            " characters, containing only ASCII alphanumerics, '.' and '-', and starting and ending with an alphanumeric";
    }
}
