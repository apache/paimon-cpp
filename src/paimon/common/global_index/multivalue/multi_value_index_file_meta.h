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
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#pragma once

#include <cstdint>
#include <memory>
#include <vector>

#include "paimon/memory/bytes.h"
#include "paimon/memory/memory_pool.h"
#include "paimon/result.h"

namespace paimon {

/// Per-file child field IDs and serialized sorted bounds for ARRAY<ROW> multivalue indexes.
///
/// Binary layout (big-endian integers, matching Java `MultiValueIndexFileMeta`):
///   [4B version (= 1)]
///   [4B child_field_count (> 0)]
///   [child_field_count * 4B child_field_id]
///   [remaining bytes (> 0): serialized SortedIndexFileMeta bounds]
class MultiValueIndexFileMeta {
 public:
    static constexpr int32_t kVersion = 1;

    MultiValueIndexFileMeta(std::vector<int32_t> indexed_child_field_ids,
                            std::shared_ptr<Bytes> bounds);

    const std::vector<int32_t>& IndexedChildFieldIds() const {
        return indexed_child_field_ids_;
    }

    const std::shared_ptr<Bytes>& Bounds() const {
        return bounds_;
    }

    Result<std::shared_ptr<Bytes>> Serialize(MemoryPool* pool) const;

    static Result<MultiValueIndexFileMeta> Deserialize(const std::shared_ptr<Bytes>& data,
                                                       MemoryPool* pool);

    /// Checks whether `data` is valid ARRAY<ROW> multivalue metadata that covers `field_id`,
    /// without copying the trailing sorted bounds.
    static Result<bool> ContainsChild(const std::shared_ptr<Bytes>& data, int32_t field_id);

 private:
    std::vector<int32_t> indexed_child_field_ids_;
    std::shared_ptr<Bytes> bounds_;
};

}  // namespace paimon
