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

#include "paimon/core/index/hash_bucket_assigner.h"

#include <algorithm>
#include <cinttypes>
#include <limits>
#include <optional>
#include <utility>

#include "fmt/format.h"
#include "paimon/core/snapshot.h"

namespace paimon {

Result<std::unique_ptr<HashBucketAssigner>> HashBucketAssigner::Create(
    const std::shared_ptr<SnapshotManager>& snapshot_manager, const std::string& commit_user,
    const std::shared_ptr<IndexFileHandler>& index_file_handler, int32_t num_channels,
    int32_t num_assigners, int32_t assign_id, int64_t target_bucket_row_number, int32_t max_buckets,
    const std::shared_ptr<MemoryPool>& pool) {
    if (snapshot_manager == nullptr) {
        return Status::Invalid("SnapshotManager must not be null.");
    }
    if (index_file_handler == nullptr) {
        return Status::Invalid("IndexFileHandler must not be null.");
    }
    if (pool == nullptr) {
        return Status::Invalid("MemoryPool must not be null.");
    }
    PAIMON_RETURN_NOT_OK(
        InternalBucketAssigner::ValidateTopology(num_channels, num_assigners, assign_id));
    if (target_bucket_row_number <= 0) {
        return Status::Invalid(fmt::format("target_bucket_row_number must be positive, but was {}.",
                                           target_bucket_row_number));
    }
    PAIMON_RETURN_NOT_OK(PartitionIndex::ValidateMaxBuckets(max_buckets));
    return std::unique_ptr<HashBucketAssigner>(new HashBucketAssigner(
        snapshot_manager, commit_user, index_file_handler, num_channels, num_assigners, assign_id,
        target_bucket_row_number, max_buckets, pool));
}

HashBucketAssigner::HashBucketAssigner(const std::shared_ptr<SnapshotManager>& snapshot_manager,
                                       const std::string& commit_user,
                                       const std::shared_ptr<IndexFileHandler>& index_file_handler,
                                       int32_t num_channels, int32_t num_assigners,
                                       int32_t assign_id, int64_t target_bucket_row_number,
                                       int32_t max_buckets, const std::shared_ptr<MemoryPool>& pool)
    : snapshot_manager_(snapshot_manager),
      commit_user_(commit_user),
      index_file_handler_(index_file_handler),
      num_channels_(num_channels),
      num_assigners_(num_assigners),
      assign_id_(assign_id),
      target_bucket_row_number_(target_bucket_row_number),
      max_buckets_(max_buckets),
      pool_(pool),
      logger_(Logger::GetLogger("HashBucketAssigner")) {}

Result<int32_t> HashBucketAssigner::Assign(const BinaryRow& partition, int32_t hash) {
    const int32_t partition_hash = partition.HashCode();
    const int32_t expected_channel = ComputeAssignId(partition_hash, hash);
    if (expected_channel != assign_id_) {
        return Status::Invalid(fmt::format(
            "Record routed to wrong BucketAssigner channel: expected channel {}, got assign_id {} "
            "(num_channels={}, num_assigners={}).",
            expected_channel, assign_id_, num_channels_, num_assigners_));
    }

    auto iter = partition_index_.find(partition);
    if (iter == partition_index_.end()) {
        BinaryRow copied_partition = partition.Copy(pool_.get());
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<PartitionIndex> index,
                               LoadIndex(copied_partition, partition_hash));
        iter = partition_index_.emplace(std::move(copied_partition), std::move(index)).first;
    }

    PAIMON_ASSIGN_OR_RAISE(
        int32_t assigned,
        iter->second->Assign(
            hash, [this](int32_t bucket) { return IsMyBucket(bucket); }, max_buckets_));
    PAIMON_LOG_DEBUG(logger_, "Assign %d to partition %s key hash %d", assigned,
                     partition.ToString().c_str(), hash);
    return assigned;
}

Status HashBucketAssigner::PrepareCommit(int64_t commit_identifier) {
    int64_t max_last_accessed = std::numeric_limits<int64_t>::min();
    for (const auto& [_, index] : partition_index_) {
        max_last_accessed = std::max(max_last_accessed, index->LastAccessedCommitIdentifier());
    }

    int64_t latest_committed_identifier = std::numeric_limits<int64_t>::min();
    if (max_last_accessed != std::numeric_limits<int64_t>::min()) {
        PAIMON_ASSIGN_OR_RAISE(std::optional<Snapshot> latest_snapshot,
                               snapshot_manager_->LatestSnapshotOfUser(commit_user_));
        if (latest_snapshot.has_value()) {
            latest_committed_identifier = latest_snapshot->CommitIdentifier();
        }
    }

    // Evict an idle partition only after its last accessed commit identifier is durable in storage;
    // otherwise reloading from the latest committed snapshot would lose uncommitted key mappings.
    for (auto iter = partition_index_.begin(); iter != partition_index_.end();) {
        PartitionIndex* index = iter->second.get();
        if (index->Accessed()) {
            index->SetLastAccessedCommitIdentifier(commit_identifier);
            index->SetAccessed(false);
            ++iter;
        } else if (index->LastAccessedCommitIdentifier() <= latest_committed_identifier) {
            PAIMON_LOG_DEBUG(logger_,
                             "Removing dynamic-bucket index for table %s, branch %s, partition %s. "
                             "Index's last accessed identifier is %" PRId64
                             ", while latest committed identifier is %" PRId64
                             ", current commit identifier is %" PRId64 ".",
                             snapshot_manager_->RootPath().c_str(),
                             snapshot_manager_->Branch().c_str(), iter->first.ToString().c_str(),
                             index->LastAccessedCommitIdentifier(), latest_committed_identifier,
                             commit_identifier);
            iter = partition_index_.erase(iter);
        } else {
            ++iter;
        }
    }
    return Status::OK();
}

std::unordered_set<BinaryRow> HashBucketAssigner::CurrentPartitions() const {
    std::unordered_set<BinaryRow> partitions;
    partitions.reserve(partition_index_.size());
    for (const auto& [partition, _] : partition_index_) {
        partitions.insert(partition);
    }
    return partitions;
}

Result<std::unique_ptr<PartitionIndex>> HashBucketAssigner::LoadIndex(
    const BinaryRow& partition, int32_t partition_hash) const {
    PAIMON_ASSIGN_OR_RAISE(std::optional<Snapshot> latest_snapshot,
                           snapshot_manager_->LatestSnapshot());
    Result<std::unique_ptr<PartitionIndex>> result = PartitionIndex::LoadIndex(
        latest_snapshot, *index_file_handler_, partition, target_bucket_row_number_,
        [this, partition_hash](int32_t hash) {
            return ComputeAssignId(partition_hash, hash) == assign_id_;
        },
        [this](int32_t bucket) { return IsMyBucket(bucket); });
    if (!result.ok()) {
        std::string err_msg = fmt::format(
            "Failed to restore dynamic-bucket index for table '{}', branch '{}', partition {}: {}",
            snapshot_manager_->RootPath(), snapshot_manager_->Branch(), partition.ToString(),
            result.status().message());
        PAIMON_LOG_WARN(logger_, "%s", err_msg.c_str());
        return result.status().WithMessage(err_msg);
    }
    return result;
}

}  // namespace paimon
