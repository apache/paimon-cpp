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

#include "paimon/bucket/bucket_assigner.h"
#include "paimon/common/data/binary_row.h"
#include "paimon/result.h"
#include "paimon/status.h"

namespace paimon {

class FileStorePathFactory;
class MemoryPool;
class TableSchema;

/// Internal `BinaryRow`-based dynamic bucket assigner implemented by `HashBucketAssigner` and
/// `SimpleHashBucketAssigner`.
class InternalBucketAssigner {
 public:
    virtual ~InternalBucketAssigner() = default;

    virtual Result<int32_t> Assign(const BinaryRow& partition, int32_t hash) = 0;

    virtual Status PrepareCommit(int64_t commit_identifier) = 0;

    static Status ValidateTopology(std::optional<int32_t> num_channels, int32_t num_assigners,
                                   int32_t assign_id);

    static Result<std::unique_ptr<BucketAssigner>> CreatePublicAssigner(
        std::unique_ptr<InternalBucketAssigner>&& internal_assigner,
        const std::shared_ptr<TableSchema>& table_schema,
        const std::shared_ptr<FileStorePathFactory>& path_factory,
        const std::shared_ptr<MemoryPool>& pool);
};

}  // namespace paimon
