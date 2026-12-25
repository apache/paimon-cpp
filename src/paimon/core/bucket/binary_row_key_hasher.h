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
#include <memory>
#include <string>
#include <vector>

#include "paimon/result.h"

namespace arrow {
class Array;
class StructArray;
}  // namespace arrow

namespace paimon {
class BinaryRowWriter;
class MemoryPool;

/// Computes Java-compatible `BinaryRow::HashCode()` values for a projected set of key fields
/// (such as trimmed primary keys) across every row of an Arrow `StructArray`.
class BinaryRowKeyHasher {
 public:
    using FieldWriter = std::function<void(int32_t, BinaryRowWriter*)>;

    /// Builds a row-indexed writer callback that serializes one Arrow column into `BinaryRowWriter`
    /// using Java-compatible Paimon binary encoding. Shared with `BucketIdCalculator`.
    static Result<FieldWriter> MakeFieldWriter(int32_t col_id,
                                               const std::shared_ptr<arrow::Array>& field);

    static Result<std::vector<int32_t>> ComputeHashes(
        const std::shared_ptr<arrow::StructArray>& struct_array,
        const std::vector<std::string>& key_field_names, MemoryPool* pool);

    static Status ComputeHashes(const std::shared_ptr<arrow::StructArray>& struct_array,
                                MemoryPool* pool, int32_t* hashes);
};

}  // namespace paimon
