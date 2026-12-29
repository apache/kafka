# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# The digest is pinned because a new base image makes the next build download all releases again.
FROM docker.io/library/buildpack-deps:trixie-curl@sha256:0ef1f7985094f84de459839374fcab108f9d03dd4b324b68bdc6daf7a7905f4c

LABEL org.opencontainers.image.source="https://github.com/apache/kafka" \
      org.opencontainers.image.description="Older Apache Kafka releases for the Kafka system tests. This image is for testing only. It is not an Apache Kafka release."

ARG APACHE_DIST_URL="https://archive.apache.org/dist"
ARG MAVEN_REPO_URL="https://repo1.maven.org/maven2"

COPY fetch-kafka.sh /usr/local/bin/fetch-kafka

# Add a new release at the end of the list, even when it is a patch release of an older minor version.
# When a line changes, the next build downloads every release below that line again.
#
# Keep the older patch release too, because release branches that use this image may still test it.
# Remove a release only when no LATEST_* constant in tests/kafkatest/version.py points to it. Check trunk
# and every supported release branch that uses this image (KIP-1384).
RUN fetch-kafka 2.1.1 2.12
RUN fetch-kafka 2.2.2 2.12
RUN fetch-kafka 2.3.1 2.12
RUN fetch-kafka 2.4.1 2.12
RUN fetch-kafka 2.5.1 2.12
RUN fetch-kafka 2.6.3 2.12
RUN fetch-kafka 2.7.2 2.12
RUN fetch-kafka 2.8.2 2.12
RUN fetch-kafka 3.0.2 2.12
RUN fetch-kafka 3.1.2 2.12
RUN fetch-kafka 3.2.3 2.12
RUN fetch-kafka 3.3.2 2.12
RUN fetch-kafka 3.4.1 2.12
RUN fetch-kafka 3.5.2 2.12
RUN fetch-kafka 3.6.2 2.12
RUN fetch-kafka 3.7.2 2.12
RUN fetch-kafka 3.8.1 2.12
RUN fetch-kafka 3.9.2 2.13
RUN fetch-kafka 4.0.1 2.13
RUN fetch-kafka 4.1.2 2.13
RUN fetch-kafka 4.2.2 2.13
RUN fetch-kafka 4.3.2 2.13
RUN fetch-kafka 4.4.0 2.13
