---
title: Kafka Streams Groups Tool
type: docs
description: Kafka Streams groups tool for inspecting and managing streams groups.
weight: 15
tags: ['kafka', 'docs']
aliases: 
keywords: 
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

Use `kafka-streams-groups.sh` to manage **Streams groups** for the Streams Rebalance Protocol (KIP‑1071): list and describe groups, inspect members and offsets/lag, reset or delete offsets for input topics, and delete groups (optionally including internal topics).


# Overview

A **Streams group** is a broker‑coordinated group type for Kafka Streams that uses Streams‑specific RPCs and metadata, distinct from classic consumer groups. The CLI surfaces Streams‑specific states, assignments, and input‑topic offsets to simplify visibility and administration.

**Use with care:** Mutating operations (offset resets/deletes, group deletion) affect how applications will reprocess data when restarted. Always preview offset resets with \--dry-run before executing and ensure application instances are stopped/inactive and the group is empty before executing the command.

# What the Streams Groups tool does

  * **List Streams groups** across a cluster and display or filter by group state (Empty, Not Ready, Assigning, Reconciling, Stable, Dead).
  * **Describe a Streams group** and show: 
    * Group state, group epoch, target assignment epoch (with `--state`, `--verbose` for additional details).
    * Per‑member info such as epochs, current vs target assignments, and whether a member still uses the classic protocol (with `--members` and `--verbose`).
    * Input‑topic offsets and lag (with `--offsets`), to understand how far behind processing is.
    * The processing topology, as recorded by the broker's [topology description plugin](/{version}/streams/developer-guide/topology-description-plugin/) (with `--topology`), in a format that mirrors `Topology#describe()`. Requires brokers running Apache Kafka 4.4 or newer with `group.streams.topology.description.plugin.class` configured.
  * **Reset input‑topic offsets** for a Streams group to control reprocessing boundaries using precise specifiers (earliest, latest, to‑offset, to‑datetime, by‑duration, shift‑by, from‑file). Requires `--dry-run` or `--execute` and inactive instances.
  * **Delete offsets** for input topics to force re‑consumption on next start.
  * **Delete a Streams group** to clean up broker‑side Streams metadata (offsets, topology, assignments). Internal topics can be deleted by specifying selected topics with `--delete-internal-topic`, or all internal topics with `--delete-all-internal-topics`.



# Usage

The script is located in `bin/kafka-streams-groups.sh` and connects to your cluster via `--bootstrap-server`. For secured clusters, pass AdminClient properties using `--command-config`.
    
    
    $ kafka-streams-groups.sh --bootstrap-server <host:port> [COMMAND] [OPTIONS]

**Note:** `kafka-streams-groups.sh` complements the Streams Admin API for Streams groups. The CLI exposes list/describe/delete operations and offset management similar in spirit to consumer-group tools, but tailored to Streams groups defined in KIP‑1071. 

# Commands

## List Streams groups

Discovering groups
    
    
    # List all Streams groups
    kafka-streams-groups.sh --bootstrap-server localhost:9092 --list
    

## Describe Streams groups

Inspecting group's state, members, and lag
    
    
    # Describe a group: state + epochs
    kafka-streams-groups.sh --bootstrap-server localhost:9092 \
      --describe --group my-streams-app --state --verbose
    
    # Describe a group: members (assignments vs target, classic/streams)
    kafka-streams-groups.sh --bootstrap-server localhost:9092 \
      --describe --group my-streams-app --members --verbose
    
    # Describe a group: input-topic offsets and lag
    kafka-streams-groups.sh --bootstrap-server localhost:9092 \
      --describe --group my-streams-app --offsets

    # Describe a group: processing topology
    kafka-streams-groups.sh --bootstrap-server localhost:9092 \
      --describe --group my-streams-app --topology
    

### Describing the processing topology {#describe-topology}

The `--topology` option prints the processing topology of the group, as recorded by the broker's [topology description plugin](/{version}/streams/developer-guide/topology-description-plugin/), in a format that mirrors `Topology#describe()`:

    
    Topologies:
       Sub-topology: 0
        Source: KSTREAM-SOURCE-0000000000 (topics: [streams-plaintext-input])
          --> KSTREAM-FLATMAPVALUES-0000000001
        Processor: KSTREAM-FLATMAPVALUES-0000000001 (stores: [])
          --> KSTREAM-AGGREGATE-0000000002
          <-- KSTREAM-SOURCE-0000000000
        ...

This requires brokers running Apache Kafka 4.4 or newer with the broker configuration `group.streams.topology.description.plugin.class` set; against older brokers the command fails with `UnsupportedVersionException`. If no topology description is available, the tool prints one of the following messages and exits with a non-zero exit code:

  * `No topology description is stored for streams group '<id>'.` — No description is recorded, for example because no topology description plugin is configured on the broker or the application has not pushed a description yet.
  * `The broker failed to fetch the topology description for streams group '<id>'. See the broker logs for details.` — The broker's plugin failed to read the stored description.

See the [Topology Description Plugin](/{version}/streams/developer-guide/topology-description-plugin/) documentation for how the feature works and how to troubleshoot it.

## Reset input-topic offsets (preview, then apply) {#reset-offsets}

Ensure all application instances are stopped/inactive. Always preview changes with `--dry-run` before using `--execute`.
    
    
    # Preview resetting all input topics to a specific timestamp
    kafka-streams-groups.sh --bootstrap-server localhost:9092 \
      --group my-streams-app \
      --reset-offsets --all-input-topics --to-datetime 2025-01-31T23:57:00.000 \
      --dry-run
    
    # Apply the reset
    kafka-streams-groups.sh --bootstrap-server localhost:9092 \
      --group my-streams-app \
      --reset-offsets --all-input-topics --to-datetime 2025-01-31T23:57:00.000 \
      --execute
    

## Delete offsets to force re-consumption

Delete offsets for all or specific input topics to have the group re-read data on restart.
    
    
    # Delete offsets for all input topics
    kafka-streams-groups.sh --bootstrap-server localhost:9092 \
      --group my-streams-app \
      --delete-offsets --all-input-topics
    
    # Delete offsets for specific topics
    kafka-streams-groups.sh --bootstrap-server localhost:9092 \
      --group my-streams-app \
      --delete-offsets --input-topic input-a --input-topic input-b
    

## Delete a Streams group (cleanup)

Delete broker-side Streams metadata for a group and optionally remove internal topics.
    
    
    # Delete Streams group metadata
    kafka-streams-groups.sh --bootstrap-server localhost:9092 \
      --delete --group my-streams-app
    
    # Delete all internal topics alongside the group (use with care)
    kafka-streams-groups.sh --bootstrap-server localhost:9092 \
      --delete --group my-streams-app \
      --delete-all-internal-topics
    

# All options and flags

## Core actions

  * `--list`: List Streams groups. Use `--state` to display/filter by state.
  * `--describe`: Describe a group selected by `--group`. Combine with: 
    * `--state` (group state and epochs), `--members` (members and assignments), `--offsets` (input and repartition topics offsets/lag), `--topology` (processing topology recorded by the broker's topology description plugin).
    * `--verbose` for additional details (e.g., leader epochs where applicable).
  * `--reset-offsets`: Reset input-topic offsets for inactive Streams groups. Choose exactly one specifier:
    * `--to-earliest`, `--to-latest`, `--to-current`, `--to-offset <n>`
    * `--by-duration <PnDTnHnMnS>`, `--to-datetime <YYYY-MM-DDTHH:mm:SS.sss>`
    * With `--all-input-topics --to-current`, the command resets only source partitions with committed offsets.
    * `--shift-by <n>` (±) can only shift committed offsets. With `--input-topic`, the command warns for each selected partition it skips because no offset is committed. With `--all-input-topics`, it selects only source partitions with committed offsets and reports a failure if there are none.
    * `--from-file` (CSV) uses the file as the reset scope unless explicit input topics are selected. Each row must contain a topic, a partition, and an offset. Rows in the four-column format must also contain a group ID. The command rejects a malformed file before making any changes. After a file passes CSV validation, a reset can still succeed for some groups and fail for others.
Scope:
    * Choose `--all-input-topics` or one or more `--input-topic <name>` selections. When using `--from-file`, the input selection is optional.
    * Before first start, reserve an unused application ID for the application, specify it with `--group`, and select partitions with `--input-topic` or `--from-file`. Before the first start, offsets written by `--execute` belong to a simple classic group and expire after `offsets.retention.minutes` (seven days by default). If the initial offsets expire, the application uses the source's offset reset policy, or `auto.offset.reset` if the source does not specify one. After an initialization with `--execute`, start and stop the application before resetting again.
Safety:
    * Requires `--dry-run` or `--execute`.
    * If `--execute` returns exit code 1, some offsets may already have changed. An offset write can succeed for some partitions in a group even if it fails for others. The CSV result omits groups whose offset write failed.
    * For an existing inactive Streams group, with `--execute` you can repeat `--delete-internal-topic <name>` to name topics, or use `--delete-all-internal-topics` to delete all internal topics. In either mode, a topic must appear as an internal topic in exactly one selected group's topology and follow that group's internal naming convention. The group's offset reset must succeed. The command protects source topics listed in each selected group's broker-reported assignment topology. If the topology of an existing selected group cannot be read, the command stops before resetting offsets or deleting internal topics. A selected group that does not exist contributes no candidates for deletion. Check global store inputs separately before using either deletion option.
  * `--delete-offsets`: Delete offsets for `--all-input-topics` or specific `--input-topic` names.
  * `--delete`: Delete Streams group metadata; optionally pass `--delete-all-internal-topics` to delete all internal topics.



## Common flags

  * `--group <id>`: Target Streams group (application.id).
  * `--all-groups`: Operate on all Streams groups with `--describe`, `--reset-offsets`, or `--delete`.
  * `--bootstrap-server <host:port>`: Broker(s) to connect to (required).
  * `--command-config <file>`: Properties for AdminClient (security, timeouts, etc.).
  * `--timeout <ms>`: Wait time for group stabilization in some operations (default: 30000ms).
  * `--dry-run`, `--execute`: Preview vs apply for offset reset operations.
  * `--help`, `--version`, `--verbose`: Usage, version, verbosity.



# Best practices and safety

  * Preview offset reset changes with `--dry-run` to verify topic scope and impact before `--execute`.
  * Use `--delete-internal-topic` and `--delete-all-internal-topics` carefully: deleting internal topics removes state backing topics; only do this when you intend to rebuild state from input topics.



This page documents `kafka-streams-groups.sh` capabilities for Streams groups as defined by KIP‑1071 and implemented in Apache Kafka.

  * [Documentation](/documentation)
  * [Kafka Streams](/documentation/streams)
  * [Developer Guide](/documentation/streams/developer-guide/)


