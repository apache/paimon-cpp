#!/usr/bin/env python3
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

import argparse
import os
import subprocess
import sys


def resolve_base_commit(source_dir, target_commit):
    """Return merge-base(target_commit, HEAD) when available, else target_commit."""
    result = subprocess.run(
        ["git", "-C", source_dir, "merge-base", target_commit, "HEAD"],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    if result.returncode == 0:
        base = result.stdout.strip()
        if base:
            return base
    return target_commit


def collect_diff_files(source_dir, target_commit, lint_dirs):
    base_commit = resolve_base_commit(source_dir, target_commit)
    result = subprocess.run(
        [
            "git",
            "-C",
            source_dir,
            "diff",
            "--name-only",
            "--diff-filter=d",
            "-z",
            base_commit,
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    if result.returncode != 0:
        sys.stderr.write(result.stderr.decode("utf-8", errors="replace"))
        sys.exit(result.returncode)

    source_root = os.path.normpath(source_dir)
    allowed_roots = [os.path.normpath(d) for d in lint_dirs]
    matched = set()
    for raw_path in result.stdout.split(b"\0"):
        if not raw_path:
            continue
        rel_path = raw_path.decode("utf-8")
        full_path = os.path.normpath(os.path.join(source_root, rel_path))
        if any(
            full_path == root or full_path.startswith(root + os.sep)
            for root in allowed_roots
        ):
            matched.add(full_path)
    return sorted(matched)


def main():
    parser = argparse.ArgumentParser(
        description="Generate a newline-delimited list of changed files for git-diff clang-tidy."
    )
    parser.add_argument("--source_dir", required=True, help="Git repository root directory")
    parser.add_argument(
        "--target_commit",
        required=True,
        help="Target commit or branch to diff against (via merge-base when available)",
    )
    parser.add_argument("--output", required=True, help="Output file path")
    parser.add_argument(
        "--lint_dir",
        nargs="+",
        required=True,
        help="Absolute source directory roots eligible for linting",
    )
    args = parser.parse_args()

    files = collect_diff_files(args.source_dir, args.target_commit, args.lint_dir)
    output_dir = os.path.dirname(os.path.abspath(args.output))
    if output_dir:
        os.makedirs(output_dir, exist_ok=True)
    with open(args.output, "w", encoding="utf-8") as handle:
        for path in files:
            handle.write(path + "\n")


if __name__ == "__main__":
    main()
