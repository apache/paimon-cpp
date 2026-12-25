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

#include <algorithm>
#include <utility>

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
        PAIMON_RETURN_NOT_OK(HashIndexFile::ValidateMeta(restored_file));
        if (restored_file->RowCount() > 0) {
            key_hashes.reserve(std::min<size_t>(static_cast<size_t>(restored_file->RowCount()),
                                                HashIndexFile::kMaxInitialReserve));
        }
        PAIMON_RETURN_NOT_OK(index_file->Read(restored_file, [&key_hashes](int32_t hash) -> Status {
            key_hashes.insert(hash);
            return Status::OK();
        }));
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
        NotifyNewHash(key_hash);
    }
}

Result<std::vector<std::shared_ptr<IndexFileMeta>>> DynamicBucketIndexMaintainer::PrepareCommit() {
    if (!modified_) {
        return std::vector<std::shared_ptr<IndexFileMeta>>{};
    }
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<IndexFileMeta> entry,
                           index_file_->Write(key_hashes_.begin(), key_hashes_.end()));
    modified_ = false;
    return std::vector<std::shared_ptr<IndexFileMeta>>{std::move(entry)};
}

}  // namespace paimon
