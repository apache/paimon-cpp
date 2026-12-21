#!/usr/bin/env bash
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

# Audit Linux ELF shared libraries built with OpenSSL_SOURCE=BUNDLED and
# CURL_SOURCE=BUNDLED to verify:
#   1. Zero DT_NEEDED entries referencing libcurl, libssl, or libcrypto.
#   2. Zero exported dynamic symbols from libcurl, OpenSSL, or s2n.
#
# Usage:
#   ci/scripts/audit_bundled_curl_openssl.sh <shared_lib_1> [<shared_lib_2> ...]

set -euo pipefail

if [[ $# -lt 1 ]]; then
    echo "Usage: $0 <shared_lib_1> [<shared_lib_2> ...]" >&2
    exit 1
fi

for tool in readelf nm; do
    if ! command -v "${tool}" >/dev/null 2>&1; then
        echo "Error: required tool '${tool}' not found in PATH" >&2
        exit 1
    fi
done

forbidden_needed_regex='(libcurl|libssl|libcrypto)\.so'
forbidden_symbol_regex='^(curl_|CURL_|SSL_|TLS_|EVP_|BIO_|CRYPTO_|X509_|OPENSSL_|OSSL_|s2n_)'

failures=0
for lib in "$@"; do
    if [[ ! -f "${lib}" ]]; then
        echo "FAIL: shared library not found: ${lib}" >&2
        failures=$((failures + 1))
        continue
    fi

    echo "=== Auditing ${lib} ==="
    needed_matches=$(readelf -d "${lib}" | grep '(NEEDED)' | grep -E "${forbidden_needed_regex}" || true)
    if [[ -n "${needed_matches}" ]]; then
        echo "FAIL: ${lib} has forbidden DT_NEEDED entries:" >&2
        echo "${needed_matches}" >&2
        failures=$((failures + 1))
    else
        echo "OK: zero libcurl/libssl/libcrypto DT_NEEDED entries"
    fi

    # Extract defined global/weak dynamic symbol names (column 3 of `nm -D --defined-only`).
    exported_matches=$(
        nm -D --defined-only "${lib}" \
            | awk 'NF >= 3 { sub(/@.*/, "", $3); print $3 }' \
            | grep -E "${forbidden_symbol_regex}" || true
    )
    if [[ -n "${exported_matches}" ]]; then
        echo "FAIL: ${lib} exports forbidden curl/OpenSSL/s2n symbols:" >&2
        echo "${exported_matches}" | head -n 40 >&2
        failures=$((failures + 1))
    else
        echo "OK: zero exported curl/OpenSSL/s2n symbols"
    fi
done

if [[ ${failures} -gt 0 ]]; then
    echo "Audit failed with ${failures} error(s)." >&2
    exit 1
fi

echo "All bundled curl/OpenSSL ELF audits passed."
