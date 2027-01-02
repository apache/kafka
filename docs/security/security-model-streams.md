---
title: Kafka Streams Security Model
description: Apache Kafka Streams Security Model
weight: 10
tags: ['kafka', 'docs', 'security']
aliases:
keywords:
type: docs
---

<!--
 Licensed to the Apache Software Foundation (ASF) under one or more
 contributor license agreements.  See the NOTICE file distributed with
 this work for additional information regarding copyright ownership.
 The ASF licenses this file to You under the Apache License, Version 2.0
 (the "License"); you may not use this file except in compliance with
 the License.  You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

 Unless required by applicable law or agreed to in writing, software
 distributed under the License is distributed on an "AS IS" BASIS,
 WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 See the License for the specific language governing permissions and
 limitations under the License.
-->


This page extends the [Apache Kafka security model](../security-model) to Kafka Streams. From the cluster's perspective a Streams application is an ordinary Kafka client and inherits the broker's authentication, authorization, and transport-encryption model through the same `ssl.*` and `sasl.*` client configs.

## Things You Need To Know

- **Streams is a client library, not a service.** It runs inside your application's process, so its security boundary is the application's; there is no separate Streams network surface to secure.
- **A Streams application authenticates as a single principal.** That principal needs ACLs covering its source topics, its internal repartition/changelog topics (typically `<application.id>-*`), and the consumer group `<application.id>`.
- **Local state lives on disk.** State stores and their changelogs are only as protected as the host filesystem and the broker's at-rest story; Kafka does not encrypt them.

## Known Non-Findings

In line with the [core model's classification](../security-model), the following are not, on their own, security vulnerabilities:

- **Application-level issues in a Streams topology.** Streams runs inside the user's application, so bugs in user-supplied processors, state handling, or topology code fall within the application's trust boundary, not the broker's.
- **Local state being readable on the host.** State stores and changelogs on disk are protected by the host filesystem, not by Kafka; reading them requires local access that is outside the model.
- **Topic names in the topology description returned by StreamsGroupDescribe without TOPIC DESCRIBE.** These are strings pushed by the Streams client and returned as-is, without being checked against broker metadata, so a caller learns only what the application reported about itself. They are covered by DESCRIBE on the group, like subscribed topics in ConsumerGroupDescribe. The topics of the structured topology are resolved against broker metadata and do require DESCRIBE on each topic.
- **SHUTDOWN_APPLICATION via StreamsGroupHeartbeat.** Streams allows application instances to send a shutdown signal to all other members of the group. This is an application feature (not an administrative request) and does not require elevated ACLs.
- **Corrupting the changelog topic.** When restoring state from a changelog topic, Kafka Streams copies the plain serialized user key and value bytes into the state stores without deserializing them, with the exception of the `suppress()` operator. However, for many changelogs, Kafka Streams does not only store the plain user data, but enriches the bytes or adds additional headers on-write. For these cases, Kafka Streams would partially read (or even fully deserialize for `suppress()`) the data during restore: if any such operation fails, the data is considered corrupted, and Kafka Streams shuts down with an error to prevent further input data processing on corrupted state. Even if the restore operation is successful, corrupted data could fail to deserialize later (or in the worst case not fail, but return bad data to the application undetected), when e.g. a `get(key)` operation tries to read/deserialize it. Thus, if an attacker gets WRITE access to a changelog topic, they can permanently damage an deployment until the bad data was cleaned up (e.g., by writing a tombstone for a key and waiting for compaction to clear it, or waiting for retention time cleanup). Thus, the security boundary is the ACLs on the changelog topic. If this security boundary is breached, there is nothing Kafka Streams can do about it, and it's not considered a security vulnerability if any corrupted message in a changelog topic leads to a client side failure which shuts down the Kafka Streams application. It would only be considered a security vulnerability if a malformed message would lead to a memory leak, out-of-memory-error, or similar. An instrumented application shutdown on corrupted data does not qualify.
