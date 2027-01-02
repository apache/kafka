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

package org.apache.kafka.message;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

public final class MessageSpec {
    private final StructSpec struct;

    private final Optional<Short> apiKey;

    private final MessageSpecType type;

    private final List<StructSpec> commonStructs;

    private final Versions flexibleVersions;

    private final Optional<HeaderVersions> headerVersions;

    private final List<RequestListenerType> listeners;

    private final boolean latestVersionUnstable;

    // ApiVersionsResponse always uses a v0 header so that older brokers can parse it (KIP-511).
    static final short API_VERSIONS_API_KEY = 18;

    @JsonCreator
    @SuppressWarnings({"NPathComplexity", "CyclomaticComplexity"})
    public MessageSpec(@JsonProperty("name") String name,
                       @JsonProperty("validVersions") String validVersions,
                       @JsonProperty("deprecatedVersions") String deprecatedVersions,
                       @JsonProperty("fields") List<FieldSpec> fields,
                       @JsonProperty("apiKey") Short apiKey,
                       @JsonProperty("type") MessageSpecType type,
                       @JsonProperty("commonStructs") List<StructSpec> commonStructs,
                       @JsonProperty("flexibleVersions") String flexibleVersions,
                       @JsonProperty("headerVersions") Map<String, String> headerVersions,
                       @JsonProperty("listeners") List<RequestListenerType> listeners,
                       @JsonProperty("latestVersionUnstable") boolean latestVersionUnstable
    ) {
        this.struct = new StructSpec(name, validVersions, deprecatedVersions, fields);
        this.apiKey = apiKey == null ? Optional.empty() : Optional.of(apiKey);
        this.type = Objects.requireNonNull(type);
        this.commonStructs = commonStructs == null ? List.of() :
                List.copyOf(commonStructs);
        // If the struct has no valid versions (the typical use case is to completely remove support for
        // an existing protocol api while ensuring the api key id is not reused), we configure the spec
        // to effectively be empty
        if (struct.versions().empty()) {
            this.flexibleVersions = Versions.NONE;
            this.listeners = List.of();
            this.latestVersionUnstable = false;
            this.headerVersions = Optional.empty();
        } else {
            if (flexibleVersions == null) {
                throw new RuntimeException("You must specify a value for flexibleVersions. " +
                        "Please use 0+ for all new messages.");
            }
            this.flexibleVersions = Versions.parse(flexibleVersions, Versions.NONE);
            if ((!this.flexibleVersions().empty()) &&
                    (this.flexibleVersions.highest() < Short.MAX_VALUE)) {
                throw new RuntimeException("Field " + name + " specifies flexibleVersions " +
                        this.flexibleVersions + ", which is not open-ended.  flexibleVersions must " +
                        "be either none, or an open-ended range (that ends with a plus sign).");
            }

            if (listeners != null && !listeners.isEmpty() && type != MessageSpecType.REQUEST) {
                throw new RuntimeException("The `requestScope` property is only valid for " +
                        "messages with type `request`");
            }
            this.listeners = listeners;

            if (latestVersionUnstable && type != MessageSpecType.REQUEST) {
                throw new RuntimeException("The `latestVersionUnstable` property is only valid for " +
                        "messages with type `request`");
            }
            this.latestVersionUnstable = latestVersionUnstable;

            boolean isRpc = type == MessageSpecType.REQUEST || type == MessageSpecType.RESPONSE;
            if (headerVersions != null && !isRpc) {
                throw new RuntimeException("The `headerVersions` property is only valid for " +
                        "messages with type `request` or `response`");
            }
            if (headerVersions == null && isRpc) {
                throw new RuntimeException("You must specify a value for headerVersions in message " + name +
                        ", e.g. {\"0+\": \"2\"} (request) or {\"0+\": \"1\"} (response) when all versions are " +
                        "flexible, or {\"0-1\": \"1\", \"2+\": \"2\"} for older non-flexible versions.");
            }
            this.headerVersions = Optional.ofNullable(
                    HeaderVersions.parse(name, headerVersions, this.validVersions()));

            if (type == MessageSpecType.COORDINATOR_KEY) {
                if (this.apiKey.isEmpty()) {
                    throw new RuntimeException("The ApiKey must be set for messages " + name + " with type `coordinator-key`");
                }
                if (!this.validVersions().equals(new Versions((short) 0, ((short) 0)))) {
                    throw new RuntimeException("The Versions must be set to `0` for messages " + name + " with type `coordinator-key`");
                }
                if (!this.flexibleVersions.empty()) {
                    throw new RuntimeException("The FlexibleVersions are not supported for messages " + name + "  with type `coordinator-key`");
                }
            }

            if (type == MessageSpecType.COORDINATOR_VALUE) {
                if (this.apiKey.isEmpty()) {
                    throw new RuntimeException("The ApiKey must be set for messages with type `coordinator-value`");
                }
            }
        }
    }

    /**
     * Check that every header version exists, and that a message version and its header version agree on
     * flexibility: a flexible message version maps to a flexible header version, and a non-flexible message
     * version maps to a non-flexible header version. The bounds come from the header schemas passed in:
     * {@code lowestHeader} and {@code highestHeader} are the lowest and highest valid versions of
     * RequestHeader / ResponseHeader, and {@code firstFlexibleHeader} is its first flexible version.
     * ApiVersionsResponse is the exception and is pinned to header v0 (KIP-511).
     *
     * @param requestHeader  the RequestHeader schema, or null if it was not found in the same directory
     * @param responseHeader the ResponseHeader schema, or null if it was not found in the same directory
     */
    void checkHeaderVersions(MessageSpec requestHeader, MessageSpec responseHeader) {
        if (headerVersions.isEmpty()) {
            return;
        }
        boolean isRequest = type == MessageSpecType.REQUEST;
        String typeName = isRequest ? "request" : "response";
        MessageSpec header = isRequest ? requestHeader : responseHeader;
        if (header == null) {
            throw new RuntimeException("Message " + name() + " specifies headerVersions, but no " +
                (isRequest ? "RequestHeader" : "ResponseHeader") + " schema was found in the same directory; " +
                "the header schema is needed to check which header versions exist.");
        }
        // A header version must be one the header schema actually defines, i.e. within its valid range.
        short highestHeader = header.validVersions().highest();
        short lowestHeader = header.validVersions().lowest();
        boolean headerIsFlexible = !header.flexibleVersions().empty();
        short firstFlexibleHeader = headerIsFlexible ? header.flexibleVersions().lowest() : Short.MAX_VALUE;
        boolean apiVersionsResponse = !isRequest && apiKey.isPresent() && apiKey.get() == API_VERSIONS_API_KEY;
        for (HeaderVersions.Entry entry : headerVersions.get().entries()) {
            checkHeaderVersionExists(entry, typeName, lowestHeader, highestHeader);
            if (apiVersionsResponse) {
                if (entry.headerVersion() != 0) {
                    throw new RuntimeException("Message " + name() + " maps versions " + entry.range() +
                        " to response header version " + entry.headerVersion() + ", but ApiVersionsResponse must " +
                        "use a v0 response header at every version so that older brokers can parse it (KIP-511).");
                }
                continue;
            }
            checkVersionFlexibilityMatchesHeader(entry, typeName, headerIsFlexible, firstFlexibleHeader);
        }
    }

    /**
     * Check that {@code entry}'s header version is one the header schema defines (within its valid range).
     */
    private void checkHeaderVersionExists(HeaderVersions.Entry entry, String typeName,
                                          short lowestHeader, short highestHeader) {
        if (entry.headerVersion() > highestHeader) {
            throw new RuntimeException("Message " + name() + " maps versions " + entry.range() + " to " +
                typeName + " header version " + entry.headerVersion() + ", which does not exist; the highest " +
                typeName + " header version is " + highestHeader + ".");
        }
        if (entry.headerVersion() < lowestHeader) {
            throw new RuntimeException("Message " + name() + " maps versions " + entry.range() + " to " +
                typeName + " header version " + entry.headerVersion() + ", which does not exist; the lowest " +
                typeName + " header version is " + lowestHeader + ".");
        }
    }

    /**
     * Check that every message version in {@code entry} agrees with its header version on flexibility:
     * a flexible message version maps to a flexible header version, and a non-flexible message version
     * maps to a non-flexible header version.
     */
    private void checkVersionFlexibilityMatchesHeader(HeaderVersions.Entry entry, String typeName,
                                                      boolean headerIsFlexible, short firstFlexibleHeader) {
        short highest = (short) Math.min(entry.range().highest(), validVersions().highest());
        for (short version = entry.range().lowest(); version <= highest; version++) {
            if (flexibleVersions.contains(version)) {
                if (!headerIsFlexible) {
                    throw new RuntimeException("Message " + name() + " maps version " + version +
                        ", which is flexible, to " + typeName + " header version " + entry.headerVersion() +
                        ", but the " + typeName + " header schema has no flexible version.");
                }
                if (entry.headerVersion() < firstFlexibleHeader) {
                    throw new RuntimeException("Message " + name() + " maps version " + version +
                        ", which is flexible, to " + typeName + " header version " + entry.headerVersion() +
                        ", but a flexible " + typeName + " must use header version " + firstFlexibleHeader +
                        " or higher.");
                }
            } else if (entry.headerVersion() >= firstFlexibleHeader) {
                throw new RuntimeException("Message " + name() + " maps version " + version +
                    ", which is not flexible, to " + typeName + " header version " + entry.headerVersion() +
                    ", but a non-flexible " + typeName + " must use a header version below the first flexible " +
                    typeName + " header version " + firstFlexibleHeader + ".");
            }
        }
    }

    /**
     * Check that each field exists in at least one version of the structure that contains it.
     * A field that does not can never be sent, which usually means that its versions are wrong.
     *
     * Versions below the lowest valid version were removed, but they were valid in the past. Fields
     * that exist only in those versions are allowed, because they document the old versions.
     */
    void checkFieldVersions() {
        if (struct.versions().empty()) {
            return;
        }
        Versions currentAndRemovedVersions = new Versions((short) 0, struct.versions().highest());
        checkFieldVersions(name(), fields(), currentAndRemovedVersions);
        for (StructSpec commonStruct : commonStructs) {
            checkFieldVersions(commonStruct.name(), commonStruct.fields(),
                    commonStruct.versions().intersect(currentAndRemovedVersions));
        }
    }

    private static void checkFieldVersions(String structName, List<FieldSpec> fields, Versions structVersions) {
        for (FieldSpec field : fields) {
            Versions fieldVersions = field.versions().intersect(structVersions);
            if (fieldVersions.empty()) {
                throw new RuntimeException("In " + structName + ", field " + field.name() + " has versions " +
                        field.versions() + ", but " + structName + " only has versions " +
                        structVersions + ".");
            }
            checkFieldVersions(field.name(), field.fields(), fieldVersions);
        }
    }

    public StructSpec struct() {
        return struct;
    }

    @JsonProperty("name")
    public String name() {
        return struct.name();
    }

    public boolean hasValidVersion() {
        return !struct.versions().empty();
    }

    public Versions validVersions() {
        return struct.versions();
    }

    @JsonProperty("validVersions")
    public String validVersionsString() {
        return struct.versionsString();
    }

    @JsonProperty("fields")
    public List<FieldSpec> fields() {
        return struct.fields();
    }

    @JsonProperty("apiKey")
    public Optional<Short> apiKey() {
        return apiKey;
    }

    @JsonProperty("type")
    public MessageSpecType type() {
        return type;
    }

    @JsonProperty("commonStructs")
    public List<StructSpec> commonStructs() {
        return commonStructs;
    }

    public Versions flexibleVersions() {
        return flexibleVersions;
    }

    @JsonProperty("flexibleVersions")
    public String flexibleVersionsString() {
        return flexibleVersions.toString();
    }

    public Optional<HeaderVersions> headerVersions() {
        return headerVersions;
    }

    @JsonProperty("headerVersions")
    public Map<String, String> headerVersionsStrings() {
        return headerVersions.map(HeaderVersions::toMap).orElse(null);
    }

    @JsonProperty("listeners")
    public List<RequestListenerType> listeners() {
        return listeners;
    }

    @JsonProperty("latestVersionUnstable")
    public boolean latestVersionUnstable() {
        return latestVersionUnstable;
    }

    public String dataClassName() {
        switch (type) {
            case HEADER:
            case REQUEST:
            case RESPONSE:
                // We append the Data suffix to request/response/header classes to avoid
                // collisions with existing objects. This can go away once the protocols
                // have all been converted and we begin using the generated types directly.
                return struct.name() + "Data";
            default:
                return struct.name();
        }
    }
}
