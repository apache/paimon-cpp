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
# Unit tests for git-diff clang-tidy file selection and empty-list fast path.
set -euo pipefail

source_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
gen_script="${source_dir}/build_support/generate_git_diff_files.py"
tidy_script="${source_dir}/build_support/run_clang_tidy.py"

work=$(mktemp -d)
trap 'rm -rf "${work}"' EXIT

repo="${work}/repo"
mkdir -p "${repo}/src" "${repo}/include" "${repo}/docs"
git -C "${repo}" init -q -b main
git -C "${repo}" config user.name "Test User"
git -C "${repo}" config user.email "test@example.com"

cat > "${repo}/src/common.cpp" <<'EOF'
int common() { return 0; }
EOF
cat > "${repo}/src/to_delete.cpp" <<'EOF'
int to_delete() { return 0; }
EOF
cat > "${repo}/include/api.h" <<'EOF'
int api();
EOF
git -C "${repo}" add .
git -C "${repo}" commit -q -m "base"
git -C "${repo}" update-ref refs/remotes/origin/main HEAD

# Create a PR branch that modifies src/pr_only.cpp, deletes src/to_delete.cpp, and edits docs/readme.md.
git -C "${repo}" checkout -q -b pr-branch
cat > "${repo}/src/pr_only.cpp" <<'EOF'
int pr_only() { return 1; }
EOF
git -C "${repo}" rm -q src/to_delete.cpp
cat > "${repo}/docs/readme.md" <<'EOF'
# doc change
EOF
git -C "${repo}" add src/pr_only.cpp docs/readme.md
git -C "${repo}" commit -q -m "pr change"

# Advance origin/main with unrelated changes after PR branch-off.
git -C "${repo}" checkout -q main
cat > "${repo}/src/main_only.cpp" <<'EOF'
int main_only() { return 2; }
EOF
cat > "${repo}/include/api.h" <<'EOF'
int api();
int main_api();
EOF
git -C "${repo}" add src/main_only.cpp include/api.h
git -C "${repo}" commit -q -m "advance main"
git -C "${repo}" update-ref refs/remotes/origin/main HEAD

# 1. On the PR branch behind origin/main, only PR-modified lint-dir files must be emitted.
git -C "${repo}" checkout -q pr-branch
out_pr="${work}/pr_diff.txt"
python3 "${gen_script}" \
    --source_dir "${repo}" \
    --target_commit origin/main \
    --output "${out_pr}" \
    --lint_dir "${repo}/include" "${repo}/src" "${repo}/test" "${repo}/examples"

expected_pr="${repo}/src/pr_only.cpp"
actual_pr=$(cat "${out_pr}")
if [[ "${actual_pr}" != "${expected_pr}" ]]; then
    echo "Expected '${expected_pr}', got '${actual_pr}'" >&2
    exit 1
fi

# 2. On main itself (HEAD == origin/main), diff list must be empty.
git -C "${repo}" checkout -q main
out_main="${work}/main_diff.txt"
python3 "${gen_script}" \
    --source_dir "${repo}" \
    --target_commit origin/main \
    --output "${out_main}" \
    --lint_dir "${repo}/include" "${repo}/src" "${repo}/test" "${repo}/examples"
[[ ! -s "${out_main}" ]]

# 3. run_clang_tidy.py exits 0 immediately without invoking clang-tidy when file list is empty.
cat > "${work}/fail_clang_tidy" <<'EOF'
#!/usr/bin/env bash
echo "clang-tidy should not have been invoked" >&2
exit 99
EOF
chmod +x "${work}/fail_clang_tidy"
echo "[]" > "${work}/compile_commands.json"

python3 "${tidy_script}" \
    --clang_tidy_binary "${work}/fail_clang_tidy" \
    --compile_commands "${work}/compile_commands.json" \
    --source_file "@${out_main}" \
    --quiet

# 4. Simulate GitHub Actions refs/pull/N/merge where origin/main advances after merge commit creation.
git -C "${repo}" checkout -q -b gh-pr-merge main~1
git -C "${repo}" merge -q --no-ff pr-branch -m "synthetic github merge at T0"
out_merge="${work}/merge_diff.txt"
python3 "${gen_script}" \
    --source_dir "${repo}" \
    --target_commit origin/main \
    --output "${out_merge}" \
    --lint_dir "${repo}/include" "${repo}/src" "${repo}/test" "${repo}/examples"
actual_merge=$(cat "${out_merge}")
if [[ "${actual_merge}" != "${expected_pr}" ]]; then
    echo "Expected '${expected_pr}' for PR merge ref behind origin/main, got '${actual_merge}'" >&2
    exit 1
fi

# 5. Fallback when merge-base has no common ancestor (e.g., orphan history).
git -C "${repo}" checkout -q --orphan orphan-branch
git -C "${repo}" rm -rfq .
mkdir -p "${repo}/src"
cat > "${repo}/src/orphan.cpp" <<'EOF'
int orphan() { return 3; }
EOF
git -C "${repo}" add src/orphan.cpp
git -C "${repo}" commit -q -m "orphan"
out_orphan="${work}/orphan_diff.txt"
python3 "${gen_script}" \
    --source_dir "${repo}" \
    --target_commit origin/main \
    --output "${out_orphan}" \
    --lint_dir "${repo}/include" "${repo}/src"
grep -qx "${repo}/src/orphan.cpp" "${out_orphan}"
