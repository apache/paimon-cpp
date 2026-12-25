/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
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
#include <utility>
#include <vector>

#include "arrow/api.h"
#include "lumina/api/LuminaBuilder.h"
#include "lumina/api/Options.h"
#include "lumina/extensions/experimental/BuildCombinedExtensionV0.h"
#include "lumina/extensions/experimental/CkptManager.h"
#include "lumina/extensions/experimental/DatasetWithTag.h"
#include "paimon/indexer/lumina/lumina_memory_pool.h"
#include "paimon/indexer/lumina/lumina_tag_utils.h"
#include "paimon/result.h"
#include "paimon/status.h"

namespace paimon::lumina {

/// Keeps a built Lumina index and its attached extensions alive until the index is dumped.
struct LuminaIndexBuildContext {
    explicit LuminaIndexBuildContext(::lumina::api::LuminaBuilder&& value)
        : builder(std::move(value)) {}

    ::lumina::api::LuminaBuilder builder;
    std::unique_ptr<::lumina::extensions::experimental::BuildWithCheckpointExtension>
        checkpoint_extension;
    std::unique_ptr<::lumina::extensions::experimental::BuildWithTagExtension> tag_extension;
    std::unique_ptr<::lumina::extensions::experimental::BuildWithCkptAndTagExtension>
        checkpoint_tag_extension;
};

/// Accumulates the non-null vector segments shared by Lumina Global Index and File Index writers.
class LuminaIndexAccumulator {
 public:
    LuminaIndexAccumulator() = default;
    explicit LuminaIndexAccumulator(std::shared_ptr<arrow::MemoryPool> copy_pool)
        : copy_pool_(std::move(copy_pool)) {}

    Status AddBatch(const std::shared_ptr<arrow::StructArray>& struct_array,
                    const std::shared_ptr<arrow::Array>& vectors, uint32_t dimension,
                    const std::vector<LuminaTagField>& tag_fields,
                    const std::vector<int64_t>& relative_row_ids);

    Result<std::unique_ptr<LuminaIndexBuildContext>> Build(
        const ::lumina::api::BuilderOptions& builder_options, uint32_t dimension, bool with_tag,
        std::unique_ptr<::lumina::extensions::experimental::CkptManager> checkpoint_manager,
        LuminaMemoryPool* pool);

    int64_t IndexedCount() const {
        return indexed_count_;
    }

 private:
    template <typename ListArray>
    Status AddVectors(const std::shared_ptr<arrow::StructArray>& struct_array,
                      const ListArray& vectors, uint32_t dimension,
                      const std::vector<LuminaTagField>& tag_fields,
                      const std::vector<int64_t>& relative_row_ids);

    int64_t indexed_count_ = 0;
    // When set, this pool must outlive the copied buffers in arrays_.
    std::shared_ptr<arrow::MemoryPool> copy_pool_;
    std::vector<std::shared_ptr<arrow::FloatArray>> arrays_;
    std::vector<std::vector<int64_t>> segment_ids_;
    std::vector<std::vector<::lumina::extensions::experimental::TagDimensionData>> tag_data_vec_;
};

}  // namespace paimon::lumina
