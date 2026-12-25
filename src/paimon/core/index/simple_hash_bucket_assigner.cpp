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

#include "paimon/core/index/simple_hash_bucket_assigner.h"

#include <utility>

#include "fmt/format.h"
#include "paimon/core/core_options.h"
#include "paimon/core/index/partition_index.h"
#include "paimon/defs.h"

namespace paimon {

Result<std::unique_ptr<SimpleHashBucketAssigner>> SimpleHashBucketAssigner::Create(
    int32_t num_assigners, int32_t assign_id, int64_t target_bucket_row_number, int32_t max_buckets,
    const std::shared_ptr<MemoryPool>& pool) {
    if (pool == nullptr) {
        return Status::Invalid("MemoryPool must not be null.");
    }
    if (num_assigners <= 0) {
        return Status::Invalid(
            fmt::format("num_assigners must be positive, but was {}.", num_assigners));
    }
    if (assign_id < 0) {
        return Status::Invalid(
            fmt::format("assign_id must be non-negative, but was {}.", assign_id));
    }
    if (target_bucket_row_number <= 0) {
        return Status::Invalid(fmt::format("target_bucket_row_number must be positive, but was {}.",
                                           target_bucket_row_number));
    }
    PAIMON_RETURN_NOT_OK(PartitionIndex::ValidateMaxBuckets(max_buckets));
    const int32_t owner_slot = assign_id % num_assigners;
    if (max_buckets != -1 && max_buckets <= owner_slot) {
        return Status::Invalid(fmt::format(
            "Dynamic bucket max buckets number {} must be greater than the assigner id {}: buckets "
            "are owned by 'bucket modulo assigners', so this assigner would own no bucket and its "
            "records could not be placed. Increase '{}' or reduce the assigner parallelism.",
            max_buckets, owner_slot, Options::DYNAMIC_BUCKET_MAX_BUCKETS));
    }
    return std::unique_ptr<SimpleHashBucketAssigner>(new SimpleHashBucketAssigner(
        num_assigners, assign_id, target_bucket_row_number, max_buckets, pool));
}

SimpleHashBucketAssigner::SimpleHashBucketAssigner(int32_t num_assigners, int32_t assign_id,
                                                   int64_t target_bucket_row_number,
                                                   int32_t max_buckets,
                                                   const std::shared_ptr<MemoryPool>& pool)
    : num_assigners_(num_assigners),
      assign_id_(assign_id),
      target_bucket_row_number_(target_bucket_row_number),
      max_buckets_(max_buckets),
      pool_(pool) {}

Result<int32_t> SimpleHashBucketAssigner::Assign(const BinaryRow& partition, int32_t hash) {
    auto iter = partition_index_.find(partition);
    if (iter == partition_index_.end()) {
        BinaryRow copied_partition = partition.Copy(pool_.get());
        auto index = std::make_unique<SimplePartitionIndex>(
            num_assigners_, assign_id_, target_bucket_row_number_, max_buckets_);
        iter = partition_index_.emplace(std::move(copied_partition), std::move(index)).first;
    }
    return iter->second->Assign(hash);
}

std::unordered_set<BinaryRow> SimpleHashBucketAssigner::CurrentPartitions() const {
    std::unordered_set<BinaryRow> partitions;
    partitions.reserve(partition_index_.size());
    for (const auto& [partition, _] : partition_index_) {
        partitions.insert(partition);
    }
    return partitions;
}

SimpleHashBucketAssigner::SimplePartitionIndex::SimplePartitionIndex(
    int32_t num_assigners, int32_t assign_id, int64_t target_bucket_row_number, int32_t max_buckets)
    : num_assigners_(num_assigners),
      assign_id_(assign_id),
      target_bucket_row_number_(target_bucket_row_number),
      max_buckets_(max_buckets),
      rng_(std::random_device()()) {}

Result<int32_t> SimpleHashBucketAssigner::SimplePartitionIndex::Assign(int32_t hash) {
    auto hash_iter = hash_to_bucket_.find(hash);
    if (hash_iter != hash_to_bucket_.end()) {
        return static_cast<int32_t>(hash_iter->second);
    }

    if (current_bucket_ == -1) {
        PAIMON_ASSIGN_OR_RAISE(bool loaded, LoadNewBucket());
        if (!loaded) {
            return Status::Invalid(
                "Can't find a suitable bucket to assign, all buckets are assigned?");
        }
    }

    auto [bucket_iter, inserted] = bucket_information_.emplace(current_bucket_, 0L);
    if (inserted) {
        bucket_list_.push_back(current_bucket_);
    }

    if (bucket_iter->second >= target_bucket_row_number_) {
        bool loaded_new = false;
        if (!bucket_upper_bound_reached_) {
            PAIMON_ASSIGN_OR_RAISE(loaded_new, LoadNewBucket());
        }
        if (bucket_upper_bound_reached_ || !loaded_new) {
            bucket_upper_bound_reached_ = true;
            std::uniform_int_distribution<size_t> dist(0, bucket_list_.size() - 1);
            current_bucket_ = bucket_list_[dist(rng_)];
        }
    }

    auto [target_iter, target_inserted] = bucket_information_.emplace(current_bucket_, 1L);
    if (target_inserted) {
        bucket_list_.push_back(current_bucket_);
    } else {
        target_iter->second += 1;
    }

    PAIMON_ASSIGN_OR_RAISE(int16_t bucket_short, PartitionIndex::ToBucketShort(current_bucket_));
    hash_to_bucket_.emplace(hash, bucket_short);
    return current_bucket_;
}

Result<bool> SimpleHashBucketAssigner::SimplePartitionIndex::LoadNewBucket() {
    for (int32_t i = 0; i < CoreOptions::MAX_DYNAMIC_BUCKETS; ++i) {
        if (BucketAssigner::IsMyBucket(i, num_assigners_, assign_id_) &&
            bucket_information_.count(i) == 0) {
            if (max_buckets_ == -1 || i <= max_buckets_ - 1) {
                current_bucket_ = i;
                return true;
            }
            return false;
        }
    }
    return Status::Invalid("Can't find a suitable bucket to assign, all the buckets are assigned?");
}

}  // namespace paimon
