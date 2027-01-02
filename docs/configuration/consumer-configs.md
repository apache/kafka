---
title: Consumer and Share Consumer Configs
description: Kafka consumer and share consumer configuration reference.
weight: 5
tags: ['kafka', 'docs']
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


A share consumer fails with a `ConfigException` if any of these consumer configs is set: `auto.offset.reset`, `enable.auto.commit`, `group.instance.id`, `isolation.level`, `partition.assignment.strategy`, `interceptor.classes`, `session.timeout.ms`, `heartbeat.interval.ms`, `group.protocol` and `group.remote.assignor`. Some of them have share group configs instead. Share group configs apply to the whole group and are set on the group, for example with `bin/kafka-configs.sh --alter --entity-type groups`. They are ignored when set on the share consumer.

* [`share.auto.offset.reset`](/{version}/configuration/group-configs#groupconfigs_share.auto.offset.reset) instead of `auto.offset.reset`
* [`share.isolation.level`](/{version}/configuration/group-configs#groupconfigs_share.isolation.level) instead of `isolation.level`
* [`share.session.timeout.ms`](/{version}/configuration/group-configs#groupconfigs_share.session.timeout.ms) instead of `session.timeout.ms`
* [`share.heartbeat.interval.ms`](/{version}/configuration/group-configs#groupconfigs_share.heartbeat.interval.ms) instead of `heartbeat.interval.ms`

Below is the consumer and share consumer configuration: {{< include-html file="/static/{version}/generated/consumer_config.html" >}} 
