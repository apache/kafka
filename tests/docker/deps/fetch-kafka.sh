#!/usr/bin/env bash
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

# WARNING: Any change to this file, even to a comment, makes the next build of the image
# download all releases again.

set -euo pipefail

version="$1"
scala_version="$2"

kafka_dir="/opt/kafka-$version"
kafka_tgz="kafka_$scala_version-$version.tgz"
streams_test_jar="kafka-streams-$version-test.jar"

die() {
    echo "ERROR: $1" >&2
    exit 1
}

download() {
    curl --fail --silent --show-error --location --retry 5 --retry-all-errors --remote-name "$1" \
        || die "Failed to download $1"
}

download_and_verify() {
    local file="${1##*/}"
    download "$1"
    download "$1.asc"
    gpg --batch --verify "$file.asc" "$file" || die "Failed to verify the signature of $1"
}

# Old releases write their logs to this directory, and the tests do not run as root.
mkdir "$kafka_dir"
chmod a+rw "$kafka_dir"

work_dir="$(mktemp -d)"
cd "$work_dir"

export GNUPGHOME="$work_dir"
# Each run downloads KEYS, because a cached image layer would not have the key of a new release manager.
download "https://downloads.apache.org/kafka/KEYS"
gpg --batch --quiet --import KEYS

download_and_verify "$APACHE_DIST_URL/kafka/$version/$kafka_tgz"
download_and_verify "$MAVEN_REPO_URL/org/apache/kafka/kafka-streams/$version/$streams_test_jar"

tar xzf "$kafka_tgz" --strip-components=1 -C "$kafka_dir"
mv "$streams_test_jar" "$kafka_dir/libs/"
rm -rf "$work_dir"
