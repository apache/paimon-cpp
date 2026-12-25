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

#include <cmath>
#include <cstdint>

#include "paimon/common/data/binary_row.h"
#include "paimon/result.h"
#include "paimon/status.h"

namespace paimon {

/// Assigns a bucket for a record in a dynamic-bucket primary-key table.
class BucketAssigner {
 public:
    virtual ~BucketAssigner() = default;

    virtual Result<int32_t> Assign(const BinaryRow& partition, int32_t hash) = 0;

    virtual Status PrepareCommit(int64_t commit_identifier) = 0;

    static bool IsMyBucket(int32_t bucket, int32_t num_assigners, int32_t assign_id) {
        return bucket % num_assigners == assign_id % num_assigners;
    }

    static int32_t ComputeHashKey(int32_t partition_hash, int32_t key_hash, int32_t num_channels,
                                  int32_t num_assigners) {
        int64_t start = std::abs(static_cast<int64_t>(partition_hash % num_channels));
        int64_t id = std::abs(static_cast<int64_t>(key_hash % num_assigners));
        return static_cast<int32_t>(start + id);
    }

    static int32_t ComputeAssigner(int32_t partition_hash, int32_t key_hash, int32_t num_channels,
                                   int32_t num_assigners) {
        int64_t start = std::abs(static_cast<int64_t>(partition_hash % num_channels));
        int64_t id = std::abs(static_cast<int64_t>(key_hash % num_assigners));
        return static_cast<int32_t>((start + id) % num_channels);
    }
};

}  // namespace paimon
