#!/usr/bin/env bash
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements. See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License. You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Verify the published runtime before requesting the build-only Docker receiver.
set -euo pipefail
version=${1:?release version required}
source_sha=${2:?source SHA required}
expected=${3:?archive SHA-256 required}
if [[ ! "$version" =~ ^2\.3\.[0-9]+-jdk25\.[0-9]+$ ||
      ! "$source_sha" =~ ^[0-9a-f]{40}$ || ! "$expected" =~ ^[0-9a-f]{64}$ ]]; then
    echo "Invalid release version, source SHA or archive SHA-256" >&2
    exit 1
fi
[[ "${GITHUB_REPOSITORY:-}" == synap-forge/flink ]] || { echo "Unexpected producer repository" >&2; exit 1; }
: "${GITHUB_TOKEN:?package-read token required}"
: "${FLINK_DOCKER_DISPATCH_TOKEN:?configure the scoped Docker dispatch secret}"
export GH_TOKEN="$GITHUB_TOKEN"
resolved=$(gh api "repos/synap-forge/flink/commits/release-$version" --jq .sha)
[[ "$resolved" == "$source_sha" ]] || { echo "Release tag does not match the source SHA" >&2; exit 1; }
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
base="flink-binary-distribution-$version"
url="https://maven.pkg.github.com/synap-forge/flink/org/apache/flink/flink-binary-distribution/$version"
auth=(--user "${GITHUB_ACTOR:?}:$GITHUB_TOKEN")
curl --fail --silent --show-error --location --retry 3 "${auth[@]}" "$url/$base-sha256.txt" -o "$work/checksum.txt"
read -r digest filename extra < "$work/checksum.txt"
[[ "$digest" == "$expected" && "$filename" == "$base.tgz" && -z "$extra" ]] || {
    echo "Published checksum manifest does not match the expected release" >&2; exit 1;
}
curl --fail --silent --show-error --location --retry 3 "${auth[@]}" "$url/$base.tgz" -o "$work/$base.tgz"
printf '%s  %s\n' "$expected" "$work/$base.tgz" | sha256sum --check -
jq -n --arg version "$version" --arg sha "$source_sha" --arg digest "$expected" \
    '{event_type:"flink-released",client_payload:{flink_version:$version,flink_sha:$sha,sha256:$digest}}' > "$work/event.json"
# Do not automatically retry a POST: an ambiguous response may already have
# delivered the event. Explicit replays are safe because the receiver builds only.
GH_TOKEN="$FLINK_DOCKER_DISPATCH_TOKEN" gh api --method POST \
    repos/synap-forge/flink-docker/dispatches --input "$work/event.json"
printf 'Sent flink-released for %s (%s, SHA-256 %s). Receiver completion must be checked separately.\n' \
    "$version" "$source_sha" "$expected" | tee -a "${GITHUB_STEP_SUMMARY:-/dev/null}"
