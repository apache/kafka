---
title: Group Configs
description: Kafka group configuration reference for consumer, share, and streams groups.
weight: 3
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

Configure the same ranges and defaults for group settings on all brokers and controllers, including dedicated controllers.
The active controller validates group overrides against its own limits. The broker acting as the group coordinator applies its local limits.

For example, the controller may accept a `consumer.session.timeout.ms` override of 45000 even if the coordinator's
`group.consumer.max.session.timeout.ms` is 30000. The coordinator caps the timeout at 30000 ms and logs a warning,
while `kafka-configs.sh --describe` still shows the configured value of 45000.

{{< include-html file="/static/{version}/generated/group_config.html" >}}
