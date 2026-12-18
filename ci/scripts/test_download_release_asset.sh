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
set -euo pipefail

script_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
script="${script_dir}/download_release_asset.sh"
prepare_script="${script_dir}/prepare_release_assets.sh"
work=$(mktemp -d)
trap 'rm -rf "${work}"' EXIT
export PATH="${work}:${PATH}"
export REQUEST_LOG="${work}/requests"
export PAIMON_DOWNLOAD_RETRY_DELAY=0

cat > "${work}/curl" <<'MOCK'
#!/usr/bin/env bash
set -eu
echo "$*" >> "${REQUEST_LOG}"
case "$*" in
    *github.com/org/repo/releases/download/*) exit 22 ;;
    *api.github.com/repos/org/repo/releases/tags/v1*)
        echo '{"assets":[{"name":"archive","url":"https://api.github.com/assets/123"}]}' ;;
    *application/octet-stream*https://api.github.com/assets/123*)
        printf '%s' "${ASSET_CONTENT:-abc}" > "${!#}" ;;
    *downloads.apache.org/paimon/paimon-mosaic-0.2.0/*) exit 28 ;;
    *archive.apache.org/dist/paimon/paimon-mosaic-0.2.0/*)
        printf '%s' "${ASSET_CONTENT:-abc}" > "${!#}" ;;
    *jindodata-binary.oss-cn-shanghai.aliyuncs.com/flaky*)
        count_file="${FLAKY_COUNT_FILE}"
        count=$(cat "${count_file}" 2>/dev/null || echo 0)
        count=$((count + 1))
        echo "${count}" > "${count_file}"
        if [[ "${count}" -le 2 ]]; then
            exit 56
        fi
        printf '%s' "${ASSET_CONTENT:-abc}" > "${!#}" ;;
    *jindodata-binary.oss-cn-shanghai.aliyuncs.com/broken*)
        exit 22 ;;
    *) exit 1 ;;
esac
MOCK
chmod +x "${work}/curl"

url=https://github.com/org/repo/releases/download/v1/archive
checksum=ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad
fetch() {
    bash "${script}" "${url}" "${work}/archive" "${checksum}"
}

# 1. GitHub release asset falls back to GitHub Releases API and caches locally.
fetch
[[ $(cat "${work}/archive") == abc ]]
fetch
[[ $(wc -l < "${REQUEST_LOG}") -eq 3 ]]
echo corrupt > "${work}/archive"
fetch
[[ $(cat "${work}/archive") == abc ]]
rm "${work}/archive"
if ASSET_CONTENT=invalid fetch; then
    echo "Checksum mismatch accepted" >&2
    exit 1
fi
[[ ! -e "${work}/archive" ]]

# 2. Apache dist URLs fall back to archive.apache.org/dist on timeout/error.
: > "${REQUEST_LOG}"
bash "${script}" \
    "https://downloads.apache.org/paimon/paimon-mosaic-0.2.0/apache-paimon-mosaic-0.2.0-src.tgz" \
    "${work}/mosaic.tgz" "${checksum}"
[[ $(cat "${work}/mosaic.tgz") == abc ]]
grep -q "archive.apache.org/dist/paimon/paimon-mosaic-0.2.0/apache-paimon-mosaic-0.2.0-src.tgz" "${REQUEST_LOG}"
! grep -q "api.github.com" "${REQUEST_LOG}"

# 3. Non-GitHub URLs retry repeated connection resets (exit 56) and never invoke GitHub API.
: > "${REQUEST_LOG}"
export FLAKY_COUNT_FILE="${work}/flaky_count"
bash "${script}" \
    "https://jindodata-binary.oss-cn-shanghai.aliyuncs.com/flaky.tar.gz" \
    "${work}/jindo.tar.gz" "${checksum}"
[[ $(cat "${work}/jindo.tar.gz") == abc ]]
[[ $(cat "${FLAKY_COUNT_FILE}") -eq 3 ]]
! grep -q "api.github.com" "${REQUEST_LOG}"

: > "${REQUEST_LOG}"
broken_stderr="${work}/broken.stderr"
if bash "${script}" \
    "https://jindodata-binary.oss-cn-shanghai.aliyuncs.com/broken.tar.gz" \
    "${work}/broken.tar.gz" "${checksum}" 2>"${broken_stderr}"; then
    echo "Permanent failure on non-GitHub URL should fail" >&2
    exit 1
fi
[[ ! -e "${work}/broken.tar.gz" ]]
grep -q "jindodata-binary.oss-cn-shanghai.aliyuncs.com/broken.tar.gz" "${broken_stderr}"
! grep -q "api.github.com" "${REQUEST_LOG}"

# 4. prepare_release_assets.sh filters host-specific archives and exports GITHUB_ENV.
cat > "${work}/mock_downloader.sh" <<'DL'
#!/usr/bin/env bash
set -euo pipefail
mkdir -p "$(dirname "$2")"
printf '%s %s\n' "$1" "$3" > "$2"
DL
chmod +x "${work}/mock_downloader.sh"

linux_env="${work}/linux.env"
bash "${prepare_script}" \
    --cache-dir "${work}/cache-linux" \
    --env-file "${linux_env}" \
    --os Linux \
    --arch X64 \
    --jobs 4 \
    --downloader "${work}/mock_downloader.sh"

grep -q "^PAIMON_JINDOSDK_C_LINUX_X86_64_URL=${work}/cache-linux/" "${linux_env}"
grep -q "^PAIMON_MOSAIC_URL=${work}/cache-linux/" "${linux_env}"
grep -q "^PAIMON_LUMINA_URL=${work}/cache-linux/" "${linux_env}"
grep -q "^PAIMON_AWS_S2N_URL=${work}/cache-linux/" "${linux_env}"
grep -q "^PAIMON_RELEASE_ASSET_DIR=${work}/cache-linux$" "${linux_env}"
! grep -q "^PAIMON_JINDOSDK_C_LINUX_AARCH64_URL=" "${linux_env}"
! grep -q "^PAIMON_JINDOSDK_C_MACOS_" "${linux_env}"

macos_env="${work}/macos.env"
bash "${prepare_script}" \
    --cache-dir "${work}/cache-macos" \
    --env-file "${macos_env}" \
    --os macOS \
    --arch ARM64 \
    --jobs 4 \
    --downloader "${work}/mock_downloader.sh"

grep -q "^PAIMON_JINDOSDK_C_MACOS_AARCH64_URL=${work}/cache-macos/" "${macos_env}"
grep -q "^PAIMON_MOSAIC_URL=${work}/cache-macos/" "${macos_env}"
! grep -q "^PAIMON_JINDOSDK_C_LINUX_" "${macos_env}"
! grep -q "^PAIMON_LUMINA_URL=" "${macos_env}"
! grep -q "^PAIMON_AWS_S2N_URL=" "${macos_env}"
