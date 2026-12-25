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
#include <functional>
#include <limits>
#include <map>
#include <memory>
#include <optional>
#include <random>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "paimon/common/data/binary_row.h"
#include "paimon/core/index/index_file_handler.h"
#include "paimon/core/snapshot.h"
#include "paimon/result.h"
#include "paimon/status.h"

namespace paimon {

/// Per-partition dynamic bucket index mapping trimmed primary-key hashes to buckets.
///
/// Distinct keys that collide on the 32-bit hash share a bucket and are disambiguated by exact
/// primary key inside the bucket's merge tree. Mappings for deleted keys are intentionally retained
/// so later re-inserts route back to the same bucket.
class PartitionIndex {
 public:
    PartitionIndex(std::unordered_map<int32_t, int16_t> hash_to_bucket,
                   std::map<int32_t, int64_t> bucket_information, int64_t target_bucket_row_number);

    Result<int32_t> Assign(int32_t hash, const std::function<bool(int32_t)>& bucket_filter,
                           int32_t max_buckets);

    static Result<std::unique_ptr<PartitionIndex>> LoadIndex(
        const std::optional<Snapshot>& snapshot, const IndexFileHandler& index_file_handler,
        const BinaryRow& partition, int64_t target_bucket_row_number,
        const std::function<bool(int32_t)>& load_filter,
        const std::function<bool(int32_t)>& bucket_filter);

    static Status ValidateMaxBuckets(int32_t max_buckets);

    static Result<int16_t> ToBucketShort(int32_t bucket);

    bool Accessed() const {
        return accessed_;
    }

    void SetAccessed(bool accessed) {
        accessed_ = accessed;
    }

    int64_t LastAccessedCommitIdentifier() const {
        return last_accessed_commit_identifier_;
    }

    void SetLastAccessedCommitIdentifier(int64_t commit_identifier) {
        last_accessed_commit_identifier_ = commit_identifier;
    }

 private:
    std::unordered_map<int32_t, int16_t> hash_to_bucket_;
    std::map<int32_t, int64_t> non_full_bucket_information_;
    std::unordered_set<int32_t> total_bucket_set_;
    std::vector<int32_t> total_bucket_array_;
    int64_t target_bucket_row_number_;
    bool bucket_upper_bound_reached_ = false;
    bool accessed_ = true;
    int64_t last_accessed_commit_identifier_ = std::numeric_limits<int64_t>::min();
    std::mt19937 rng_;
};

}  // namespace paimon
