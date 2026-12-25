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
#include <random>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "paimon/common/data/binary_row.h"
#include "paimon/core/index/bucket_assigner.h"
#include "paimon/memory/memory_pool.h"
#include "paimon/result.h"
#include "paimon/status.h"

namespace paimon {

/// Dynamic bucket assigner for overwrite writes (`ignore_previous_files = true`), mirroring Java
/// `SimpleHashBucketAssigner`.
///
/// Overwrite replaces existing partition/table data and HASH index entries, so loading previous
/// indexes is skipped and buckets are allocated fresh from the assigner's owned slots.
class SimpleHashBucketAssigner : public BucketAssigner {
 public:
    static Result<std::unique_ptr<SimpleHashBucketAssigner>> Create(
        int32_t num_assigners, int32_t assign_id, int64_t target_bucket_row_number,
        int32_t max_buckets, const std::shared_ptr<MemoryPool>& pool);

    Result<int32_t> Assign(const BinaryRow& partition, int32_t hash) override;

    Status PrepareCommit(int64_t commit_identifier) override {
        return Status::OK();
    }

    std::unordered_set<BinaryRow> CurrentPartitions() const;

 private:
    class SimplePartitionIndex {
     public:
        SimplePartitionIndex(int32_t num_assigners, int32_t assign_id,
                             int64_t target_bucket_row_number, int32_t max_buckets);

        Result<int32_t> Assign(int32_t hash);

     private:
        Result<bool> LoadNewBucket();

        int32_t num_assigners_;
        int32_t assign_id_;
        int64_t target_bucket_row_number_;
        int32_t max_buckets_;
        std::unordered_map<int32_t, int16_t> hash_to_bucket_;
        std::unordered_map<int32_t, int64_t> bucket_information_;
        std::vector<int32_t> bucket_list_;
        int32_t current_bucket_ = -1;
        bool bucket_upper_bound_reached_ = false;
        std::mt19937 rng_;
    };

    SimpleHashBucketAssigner(int32_t num_assigners, int32_t assign_id,
                             int64_t target_bucket_row_number, int32_t max_buckets,
                             const std::shared_ptr<MemoryPool>& pool);

    int32_t num_assigners_;
    int32_t assign_id_;
    int64_t target_bucket_row_number_;
    int32_t max_buckets_;
    std::shared_ptr<MemoryPool> pool_;
    std::unordered_map<BinaryRow, std::unique_ptr<SimplePartitionIndex>> partition_index_;
};

}  // namespace paimon
