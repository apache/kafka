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

import java.io.BufferedWriter;
import java.io.IOException;
import java.util.TreeMap;

public final class GeneratedRequestConvertToJsonGenerator implements TypeClassGenerator {
    private final HeaderGenerator headerGenerator;
    private final CodeBuffer buffer;
    private final TreeMap<Short, MessageSpec> requests;
    private final TreeMap<Short, MessageSpec> responses;

    public GeneratedRequestConvertToJsonGenerator(String packageName) {
        this.headerGenerator = new HeaderGenerator(packageName);
        this.buffer = new CodeBuffer();
        this.requests = new TreeMap<>();
        this.responses = new TreeMap<>();
    }

    @Override
    public String outputName() {
        return MessageGenerator.GENERATED_REQUEST_CONVERT_TO_JSON_JAVA;
    }

    @Override
    public void registerMessageType(MessageSpec spec) {
        switch (spec.type()) {
            case REQUEST:
                register(requests, spec);
                break;
            case RESPONSE:
                register(responses, spec);
                break;
            default:
                break;
        }
    }

    private static void register(TreeMap<Short, MessageSpec> specs, MessageSpec spec) {
        short apiKey = spec.apiKey().get();
        MessageSpec prevSpec = specs.put(apiKey, spec);
        if (prevSpec != null) {
            throw new RuntimeException("Found more than one message with API key " + apiKey +
                ": " + prevSpec.name() + " and " + spec.name());
        }
    }

    @Override
    public void generateAndWrite(BufferedWriter writer) throws IOException {
        headerGenerator.addImport(MessageGenerator.JSON_NODE_CLASS);
        headerGenerator.addImport(MessageGenerator.API_MESSAGE_CLASS);

        buffer.printf("public class GeneratedRequestConvertToJson {%n");
        buffer.incrementIndent();
        generateMethod("request", requests);
        buffer.printf("%n");
        generateMethod("response", responses);
        buffer.decrementIndent();
        buffer.printf("}%n");
        headerGenerator.generate();

        headerGenerator.buffer().write(writer);
        buffer.write(writer);
    }

    private void generateMethod(String name, TreeMap<Short, MessageSpec> specs) {
        buffer.printf("public static JsonNode %s(ApiMessage %s, short version) {%n", name, name);
        buffer.incrementIndent();
        buffer.printf("switch (%s.apiKey()) {%n", name);
        buffer.incrementIndent();
        for (var entry : specs.entrySet()) {
            if (!entry.getValue().hasValidVersion()) {
                continue;
            }
            String dataClass = entry.getValue().dataClassName();
            buffer.printf("case %d:%n", entry.getKey());
            buffer.incrementIndent();
            buffer.printf("return %sJsonConverter.write((%s) %s, version, false);%n", dataClass, dataClass, name);
            buffer.decrementIndent();
        }
        buffer.printf("default:%n");
        buffer.incrementIndent();
        buffer.printf("throw new IllegalStateException(\"ApiKey \" + %s.apiKey() + \" is not currently handled in `%s`, the \" +%n", name, name);
        buffer.printf("    \"code should be updated to do so.\");%n");
        buffer.decrementIndent();
        buffer.decrementIndent();
        buffer.printf("}%n");
        buffer.decrementIndent();
        buffer.printf("}%n");
    }
}
