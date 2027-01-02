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
#include <string>
#include <unordered_map>
#include <unordered_set>

#include "paimon/common/data/binary_row.h"
#include "paimon/core/index/index_file_handler.h"
#include "paimon/core/index/internal_bucket_assigner.h"
#include "paimon/core/index/partition_index.h"
#include "paimon/core/utils/snapshot_manager.h"
#include "paimon/logging.h"
#include "paimon/memory/memory_pool.h"
#include "paimon/result.h"
#include "paimon/status.h"

namespace paimon {

/// Stateful dynamic bucket assigner that restores and maintains key-hash-to-bucket mappings per
/// partition, mirroring Java `HashBucketAssigner`.
class HashBucketAssigner : public InternalBucketAssigner {
 public:
    static Result<std::unique_ptr<HashBucketAssigner>> Create(
        const std::shared_ptr<SnapshotManager>& snapshot_manager, const std::string& commit_user,
        const std::shared_ptr<IndexFileHandler>& index_file_handler, int32_t num_channels,
        int32_t num_assigners, int32_t assign_id, int64_t target_bucket_row_number,
        int32_t max_buckets, const std::shared_ptr<MemoryPool>& pool);

    Result<int32_t> Assign(const BinaryRow& partition, int32_t hash) override;

    Status PrepareCommit(int64_t commit_identifier) override;

    std::unordered_set<BinaryRow> CurrentPartitions() const;

 private:
    HashBucketAssigner(const std::shared_ptr<SnapshotManager>& snapshot_manager,
                       const std::string& commit_user,
                       const std::shared_ptr<IndexFileHandler>& index_file_handler,
                       int32_t num_channels, int32_t num_assigners, int32_t assign_id,
                       int64_t target_bucket_row_number, int32_t max_buckets,
                       const std::shared_ptr<MemoryPool>& pool);

    int32_t ComputeAssignId(int32_t partition_hash, int32_t key_hash) const {
        return BucketAssigner::ComputeAssigner(partition_hash, key_hash, num_channels_,
                                               num_assigners_);
    }

    bool IsMyBucket(int32_t bucket) const {
        return BucketAssigner::IsMyBucket(bucket, num_assigners_, assign_id_);
    }

    Result<std::unique_ptr<PartitionIndex>> LoadIndex(const BinaryRow& partition,
                                                      int32_t partition_hash) const;

    std::shared_ptr<SnapshotManager> snapshot_manager_;
    std::string commit_user_;
    std::shared_ptr<IndexFileHandler> index_file_handler_;
    int32_t num_channels_;
    int32_t num_assigners_;
    int32_t assign_id_;
    int64_t target_bucket_row_number_;
    int32_t max_buckets_;
    std::shared_ptr<MemoryPool> pool_;
    std::unordered_map<BinaryRow, std::unique_ptr<PartitionIndex>> partition_index_;
    std::unique_ptr<Logger> logger_;
};

}  // namespace paimon
