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
# Pre-download and SHA256-verify all host-applicable pinned third-party
# archives listed in third_party/versions.txt, and export their local paths as
# PAIMON_*_URL environment variables for CMake ExternalProject builds.
set -euo pipefail

script_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
source_dir=$(cd "${script_dir}/../.." && pwd)

versions_file="${source_dir}/third_party/versions.txt"
cache_dir=""
env_file="${GITHUB_ENV:-}"
target_os=""
target_arch=""
jobs=4
downloader="${script_dir}/download_release_asset.sh"

while [[ $# -gt 0 ]]; do
    case "$1" in
        --versions-file)
            versions_file=$2
            shift 2
            ;;
        --cache-dir)
            cache_dir=$2
            shift 2
            ;;
        --env-file)
            env_file=$2
            shift 2
            ;;
        --os)
            target_os=$2
            shift 2
            ;;
        --arch)
            target_arch=$2
            shift 2
            ;;
        --jobs)
            jobs=$2
            shift 2
            ;;
        --downloader)
            downloader=$2
            shift 2
            ;;
        *)
            echo "Unknown argument: $1" >&2
            exit 1
            ;;
    esac
done

if [[ -z "${cache_dir}" ]]; then
    echo "--cache-dir is required" >&2
    exit 1
fi

if [[ -z "${target_os}" ]]; then
    case "$(uname -s)" in
        Linux) target_os="Linux" ;;
        Darwin) target_os="macOS" ;;
        *)
            echo "Unsupported OS: $(uname -s)" >&2
            exit 1
            ;;
    esac
fi

if [[ -z "${target_arch}" ]]; then
    case "$(uname -m)" in
        x86_64|amd64) target_arch="X64" ;;
        aarch64|arm64) target_arch="ARM64" ;;
        *)
            echo "Unsupported architecture: $(uname -m)" >&2
            exit 1
            ;;
    esac
fi

case "${target_os}:${target_arch}" in
    Linux:X64) jindosdk_var="PAIMON_JINDOSDK_C_LINUX_X86_64_URL" ;;
    Linux:ARM64) jindosdk_var="PAIMON_JINDOSDK_C_LINUX_AARCH64_URL" ;;
    macOS:X64) jindosdk_var="PAIMON_JINDOSDK_C_MACOS_X86_64_URL" ;;
    macOS:ARM64) jindosdk_var="PAIMON_JINDOSDK_C_MACOS_AARCH64_URL" ;;
    *)
        echo "Unsupported OS/arch combination: ${target_os}:${target_arch}" >&2
        exit 1
        ;;
esac

# shellcheck disable=SC1090
source "${versions_file}"
mkdir -p "${cache_dir}"

selected_vars=()
selected_archives=()
selected_urls=()
selected_checksums=()

for entry in "${DEPENDENCIES[@]}"; do
    read -r var archive url <<< "${entry}"
    case "${var}" in
        PAIMON_JINDOSDK_C_*_URL)
            if [[ "${var}" != "${jindosdk_var}" ]]; then
                continue
            fi
            ;;
        PAIMON_LUMINA_URL|PAIMON_AWS_S2N_URL)
            if [[ "${target_os}" != "Linux" ]]; then
                continue
            fi
            ;;
    esac
    checksum_var="${var%_URL}_BUILD_SHA256_CHECKSUM"
    if [[ -z "${!checksum_var:-}" ]]; then
        echo "Missing checksum variable ${checksum_var} for ${var}" >&2
        exit 1
    fi
    selected_vars+=("${var}")
    selected_archives+=("${archive}")
    selected_urls+=("${url}")
    selected_checksums+=("${!checksum_var}")
done

pids=()
flush_batch() {
    local status=0
    local pid
    for pid in "${pids[@]}"; do
        if ! wait "${pid}"; then
            status=1
        fi
    done
    pids=()
    return "${status}"
}

for i in "${!selected_vars[@]}"; do
    bash "${downloader}" \
        "${selected_urls[$i]}" \
        "${cache_dir}/${selected_archives[$i]}" \
        "${selected_checksums[$i]}" &
    pids+=("$!")
    if [[ "${#pids[@]}" -ge "${jobs}" ]]; then
        flush_batch
    fi
done
if [[ "${#pids[@]}" -gt 0 ]]; then
    flush_batch
fi

if [[ -n "${env_file}" ]]; then
    for i in "${!selected_vars[@]}"; do
        echo "${selected_vars[$i]}=${cache_dir}/${selected_archives[$i]}" >> "${env_file}"
    done
    echo "PAIMON_RELEASE_ASSET_DIR=${cache_dir}" >> "${env_file}"
fi
