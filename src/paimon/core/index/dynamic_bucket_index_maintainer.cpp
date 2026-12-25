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

#include "paimon/core/index/dynamic_bucket_index_maintainer.h"

#include <utility>

#include "fmt/format.h"
#include "paimon/status.h"

namespace paimon {

Result<std::shared_ptr<DynamicBucketIndexMaintainer>> DynamicBucketIndexMaintainer::Create(
    std::unique_ptr<HashIndexFile>&& index_file,
    const std::shared_ptr<IndexFileMeta>& restored_file) {
    if (index_file == nullptr) {
        return Status::Invalid("HashIndexFile must not be null.");
    }
    std::unordered_set<int32_t> key_hashes;
    if (restored_file != nullptr) {
        if (restored_file->RowCount() > 0) {
            key_hashes.reserve(static_cast<size_t>(restored_file->RowCount()));
        }
        PAIMON_RETURN_NOT_OK(index_file->Read(restored_file, [&key_hashes](int32_t hash) -> Status {
            key_hashes.insert(hash);
            return Status::OK();
        }));
        auto logger = Logger::GetLogger("DynamicBucketIndexMaintainer");
        PAIMON_LOG_DEBUG(logger, "Restored %zu dynamic-bucket key hashes from %s",
                         key_hashes.size(), restored_file->FileName().c_str());
    }
    return std::shared_ptr<DynamicBucketIndexMaintainer>(
        new DynamicBucketIndexMaintainer(std::move(index_file), std::move(key_hashes)));
}

DynamicBucketIndexMaintainer::DynamicBucketIndexMaintainer(
    std::unique_ptr<HashIndexFile>&& index_file, std::unordered_set<int32_t>&& key_hashes)
    : index_file_(std::move(index_file)), key_hashes_(std::move(key_hashes)) {}

void DynamicBucketIndexMaintainer::NotifyNewHash(int32_t key_hash) {
    if (key_hashes_.insert(key_hash).second) {
        modified_ = true;
    }
}

void DynamicBucketIndexMaintainer::NotifyNewHashes(const std::vector<int32_t>& key_hashes) {
    for (int32_t key_hash : key_hashes) {
        if (key_hashes_.insert(key_hash).second) {
            modified_ = true;
        }
    }
}

Result<std::vector<std::shared_ptr<IndexFileMeta>>> DynamicBucketIndexMaintainer::PrepareCommit(
    bool check_previous_file_exists) {
    // Only checks whether the last emitted HASH file was deleted (e.g., by Abort()); existence
    // alone does not prove the file is still referenced by the latest committed snapshot.
    if (check_previous_file_exists && last_written_file_ != nullptr) {
        PAIMON_ASSIGN_OR_RAISE(bool exists, index_file_->Exists(last_written_file_));
        if (!exists) {
            return Status::Invalid(fmt::format(
                "Previously prepared dynamic-bucket HASH index file '{}' is missing (likely "
                "aborted or overwritten); close and recreate FileStoreWrite from the latest "
                "committed snapshot before continuing.",
                last_written_file_->FileName()));
        }
    }
    if (!modified_) {
        return std::vector<std::shared_ptr<IndexFileMeta>>{};
    }
    std::vector<int32_t> hashes(key_hashes_.begin(), key_hashes_.end());
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<IndexFileMeta> entry, index_file_->Write(hashes));
    last_written_file_ = entry;
    modified_ = false;
    return std::vector<std::shared_ptr<IndexFileMeta>>{std::move(entry)};
}

}  // namespace paimon
