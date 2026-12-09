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

#include <array>
#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "paimon/result.h"

namespace paimon {
class GlobalIndexFileManager;
class IndexFileMeta;
class MemoryPool;
class RealtimeIndexReader;
struct VectorSearch;

/// Query-side model for a non-empty centroid group.
class CentroidRouter {
 public:
    /// Restore a PVROUT01 model and validate it against its manifest entry.
    static Result<std::unique_ptr<CentroidRouter>> Create(
        const GlobalIndexFileManager& files, const std::shared_ptr<IndexFileMeta>& file,
        const std::string& field_name, const std::shared_ptr<MemoryPool>& pool);

    /// Return up to nprobe nearest centroid IDs in ascending ID order.
    Result<std::vector<int32_t>> FindNearestCentroids(const VectorSearch& search,
                                                      int32_t nprobe) const;

 private:
    static constexpr std::string_view kRouterMagic = "PVROUT01";
    // Little-endian dimension, centroid count, and metric ID follow the magic.
    using HeaderFields = std::array<uint32_t, 3>;
    static constexpr int64_t kHeaderSize = kRouterMagic.size() + sizeof(HeaderFields);
    // Indexed by the metric ID stored in the router file.
    static constexpr std::array<const char*, 3> kMetrics = {"l2", "inner_product", "cosine"};

    CentroidRouter(int32_t nlist, std::shared_ptr<RealtimeIndexReader> reader);

    int32_t nlist_;
    std::shared_ptr<RealtimeIndexReader> reader_;
};
}  // namespace paimon
