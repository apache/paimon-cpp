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

#include <cstddef>
#include <cstdint>
#include <memory>
#include <unordered_set>
#include <vector>

#include "paimon/common/data/binary_row.h"
#include "paimon/core/index/hash_index_file.h"
#include "paimon/core/index/index_file_handler.h"
#include "paimon/core/index/index_file_meta.h"
#include "paimon/logging.h"
#include "paimon/result.h"

namespace paimon {

/// Maintains the set of trimmed primary-key hash codes for a single `(partition, bucket)` in a
/// dynamic-bucket primary-key table.
///
/// Key hashes are never removed on DELETE so future re-inserts of a deleted key route back to the
/// same bucket (avoiding cross-bucket resurrection of stale delete records), and hash collisions
/// share one hash entry while the bucket's merge tree distinguishes keys by exact primary key.
class DynamicBucketIndexMaintainer {
 public:
    static Result<std::shared_ptr<DynamicBucketIndexMaintainer>> Create(
        std::unique_ptr<HashIndexFile>&& index_file,
        const std::shared_ptr<IndexFileMeta>& restored_file);

    void NotifyNewHash(int32_t key_hash);

    void NotifyNewHashes(const std::vector<int32_t>& key_hashes);

    Result<std::vector<std::shared_ptr<IndexFileMeta>>> PrepareCommit(
        bool check_previous_file_exists = true);

    bool Modified() const {
        return modified_;
    }

    bool IsEmpty() const {
        return key_hashes_.empty();
    }

    size_t Size() const {
        return key_hashes_.size();
    }

    /// Factory to create and restore `DynamicBucketIndexMaintainer` instances.
    class Factory {
     public:
        explicit Factory(const std::shared_ptr<IndexFileHandler>& handler) : handler_(handler) {}

        const std::shared_ptr<IndexFileHandler>& GetIndexFileHandler() const {
            return handler_;
        }

        Result<std::shared_ptr<DynamicBucketIndexMaintainer>> Create(
            const BinaryRow& partition, int32_t bucket,
            const std::shared_ptr<IndexFileMeta>& restored_file) const {
            PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<HashIndexFile> index_file,
                                   handler_->HashIndex(partition, bucket));
            return DynamicBucketIndexMaintainer::Create(std::move(index_file), restored_file);
        }

     private:
        std::shared_ptr<IndexFileHandler> handler_;
    };

 private:
    DynamicBucketIndexMaintainer(std::unique_ptr<HashIndexFile>&& index_file,
                                 std::unordered_set<int32_t>&& key_hashes);

    std::unique_ptr<HashIndexFile> index_file_;
    std::unordered_set<int32_t> key_hashes_;
    // Tracks the last emitted HASH file so active buckets can detect deletion (e.g., Abort());
    // existence alone does not prove the file still belongs to the latest committed snapshot.
    std::shared_ptr<IndexFileMeta> last_written_file_;
    bool modified_ = false;
};

}  // namespace paimon
