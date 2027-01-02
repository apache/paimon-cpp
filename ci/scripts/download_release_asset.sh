#!/usr/bin/env bash
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#
# Fetch and verify a pinned third-party archive. Try the CI mirror when
# configured, then the direct URL, and finally a URL-appropriate fallback
# (GitHub Releases API for GitHub release assets, archive.apache.org for
# Apache dist archives, or a delayed retry for other hosts).
set -euo pipefail

url=$1
output=$2
sha256=$3
retry_delay=${PAIMON_DOWNLOAD_RETRY_DELAY:-5}
max_attempts=${PAIMON_DOWNLOAD_MAX_ATTEMPTS:-4}

verify() {
    if command -v sha256sum >/dev/null; then
        echo "${sha256}  $1" | sha256sum -c -
    else
        echo "${sha256}  $1" | shasum -a 256 -c -
    fi
}

if [[ -f "${output}" ]] && verify "${output}"; then
    exit 0
fi

mkdir -p "$(dirname "${output}")"
tmp=$(mktemp "${output}.XXXXXX")
trap 'rm -f "${tmp}"' EXIT
if [[ -n "${PAIMON_THIRDPARTY_MIRROR_URL:-}" ]] &&
    curl --proto '=http,https' --tlsv1.2 -fsSL --connect-timeout 10 --max-time 60 \
        "${PAIMON_THIRDPARTY_MIRROR_URL}${url}" -o "${tmp}" &&
    verify "${tmp}"; then
    mv -f "${tmp}" "${output}"
    exit 0
fi

curl_args=(
    --proto '=https'
    --tlsv1.2
    -fsSL
    --retry 3
    --retry-delay "${retry_delay}"
    --retry-connrefused
    --connect-timeout 15
    --max-time 300
)

fetch_and_verify() {
    local target_url=$1
    shift
    local attempt=1
    while [[ "${attempt}" -le "${max_attempts}" ]]; do
        rm -f "${tmp}"
        if curl "${curl_args[@]}" "$@" "${target_url}" -o "${tmp}" && verify "${tmp}"; then
            return 0
        fi
        echo "Download attempt ${attempt}/${max_attempts} failed for ${target_url}" >&2
        if [[ "${attempt}" -lt "${max_attempts}" && "${retry_delay}" -gt 0 ]]; then
            sleep "$((retry_delay * attempt))"
        fi
        attempt=$((attempt + 1))
    done
    return 1
}

fetch_github_release_asset() {
    local release=${url#https://github.com/}
    local repo=${release%%/releases/download/*}
    local asset=${release##*/}
    local tag=${release#*/releases/download/}
    tag=${tag%/*}
    local api_url="https://api.github.com/repos/${repo}/releases/tags/${tag}"
    local attempt=1
    local asset_url=""
    while [[ "${attempt}" -le "${max_attempts}" ]]; do
        if asset_url=$(curl "${curl_args[@]}" "${api_url}" |
            python3 -c 'import json, sys
print(next(a["url"] for a in json.load(sys.stdin)["assets"] if a["name"] == sys.argv[1]))' "${asset}"); then
            break
        fi
        echo "Release metadata lookup attempt ${attempt}/${max_attempts} failed for ${api_url}" >&2
        if [[ "${attempt}" -lt "${max_attempts}" && "${retry_delay}" -gt 0 ]]; then
            sleep "$((retry_delay * attempt))"
        fi
        attempt=$((attempt + 1))
    done
    [[ -n "${asset_url}" ]] && fetch_and_verify "${asset_url}" -H 'Accept: application/octet-stream'
}

if [[ "${url}" == https://github.com/*/releases/download/* ]]; then
    if ! (curl "${curl_args[@]}" "${url}" -o "${tmp}" && verify "${tmp}"); then
        echo "Direct download failed for ${url}; falling back to GitHub Releases API" >&2
        if ! fetch_github_release_asset; then
            echo "Failed to download and verify ${url}" >&2
            exit 1
        fi
    fi
elif [[ "${url}" == https://downloads.apache.org/* ]]; then
    if ! (curl "${curl_args[@]}" "${url}" -o "${tmp}" && verify "${tmp}"); then
        archive_url="https://archive.apache.org/dist/${url#https://downloads.apache.org/}"
        echo "Direct download failed for ${url}; falling back to ${archive_url}" >&2
        if ! fetch_and_verify "${archive_url}"; then
            echo "Failed to download and verify ${url}" >&2
            exit 1
        fi
    fi
else
    if ! fetch_and_verify "${url}"; then
        echo "Failed to download and verify ${url}" >&2
        exit 1
    fi
fi
mv -f "${tmp}" "${output}"
