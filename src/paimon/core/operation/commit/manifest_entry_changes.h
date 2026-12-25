/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

#pragma once

#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <unordered_set>
#include <vector>

#include "paimon/commit_message.h"
#include "paimon/common/data/binary_row.h"
#include "paimon/core/io/data_file_meta.h"
#include "paimon/core/manifest/file_kind.h"
#include "paimon/core/manifest/index_manifest_entry.h"
#include "paimon/core/manifest/manifest_entry.h"
#include "paimon/core/table/sink/commit_message_impl.h"
#include "paimon/status.h"

namespace paimon {

/// Detailed changes from `CommitMessage`s.
class ManifestEntryChanges {
 public:
    /// Create a change collector.
    ///
    /// @param default_num_bucket Bucket count used when a commit message omits it.
    /// @param drop_delete_file_stats Whether DELETE data-file entries should omit value stats.
    explicit ManifestEntryChanges(int32_t default_num_bucket, bool drop_delete_file_stats);

    Status Collect(const std::shared_ptr<CommitMessage>& message);

    bool HasAppendChanges() const;

    bool HasGlobalIndexFileAdditions() const;

    bool HasCompactChanges() const;

    std::string ToString() const;

    static std::vector<BinaryRow> ChangedPartitions(
        const std::vector<ManifestEntry>& data_file_changes,
        const std::vector<IndexManifestEntry>& index_file_changes);

 public:
    /// Associates a single CommitMessage's added data files with its added HASH index files so
    /// duplicate-file filtering discards stale HASH indexes per message regardless of message
    /// order.
    struct DynamicBucketHashMessageGroup {
        BinaryRow partition;
        int32_t bucket = 0;
        std::vector<FileEntry::Identifier> added_data_files;
        std::vector<std::shared_ptr<IndexFileMeta>> added_hash_index_files;
    };

    std::optional<int64_t> check_from_snapshot;
    // Known write mode observed on in-process CommitMessages (kAppend or kOverwrite), if any.
    // Can coexist with `dynamic_bucket_unknown_mode_partitions` when a commit mixes local and
    // deserialized (kUnknown) CommitMessages across partitions.
    CommitMessageImpl::DynamicBucketWriteMode known_dynamic_bucket_write_mode =
        CommitMessageImpl::DynamicBucketWriteMode::kUnknown;
    std::unordered_set<BinaryRow> dynamic_bucket_unknown_mode_partitions;
    std::vector<DynamicBucketHashMessageGroup> dynamic_bucket_hash_groups;
    std::vector<ManifestEntry> append_table_files;
    std::vector<ManifestEntry> append_changelog;
    std::vector<IndexManifestEntry> append_index_files;
    std::vector<ManifestEntry> compact_table_files;
    std::vector<ManifestEntry> compact_changelog;
    std::vector<IndexManifestEntry> compact_index_files;

 private:
    ManifestEntry MakeEntry(const FileKind& kind,
                            const std::shared_ptr<CommitMessageImpl>& commit_message,
                            const std::shared_ptr<DataFileMeta>& file) const;

 private:
    int32_t default_num_bucket_;
    bool drop_delete_file_stats_;
};

}  // namespace paimon
