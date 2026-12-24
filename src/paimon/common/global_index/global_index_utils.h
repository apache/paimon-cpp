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
#include <memory>
#include <optional>
#include <vector>

#include "arrow/c/abi.h"
#include "arrow/c/helpers.h"
#include "fmt/format.h"
#include "paimon/common/utils/scope_guard.h"
#include "paimon/global_index/bitmap_global_index_result.h"
#include "paimon/status.h"
#include "paimon/utils/range.h"
#include "paimon/utils/roaring_bitmap64.h"
namespace paimon {
class GlobalIndexUtils {
 public:
    GlobalIndexUtils() = delete;
    ~GlobalIndexUtils() = delete;

    static Result<RoaringBitmap64> ToBitmap(const std::shared_ptr<GlobalIndexResult>& result) {
        if (auto bitmap_result = std::dynamic_pointer_cast<BitmapGlobalIndexResult>(result)) {
            PAIMON_ASSIGN_OR_RAISE(const RoaringBitmap64* bitmap, bitmap_result->GetBitmap());
            return *bitmap;
        }
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<GlobalIndexResult::Iterator> iterator,
                               result->CreateIterator());
        RoaringBitmap64 bitmap;
        while (iterator->HasNext()) {
            bitmap.Add(iterator->Next());
        }
        return bitmap;
    }

    /// Unions non-null results, returning nullptr for an empty vector.
    /// Bitmap results are merged in one batch; other results use their virtual Or methods.
    static Result<std::shared_ptr<GlobalIndexResult>> UnionResults(
        const std::vector<std::shared_ptr<GlobalIndexResult>>& results) {
        if (results.empty()) {
            return std::shared_ptr<GlobalIndexResult>();
        }
        std::vector<const RoaringBitmap64*> bitmaps;
        bitmaps.reserve(results.size());
        bool all_exact = true;
        for (const std::shared_ptr<GlobalIndexResult>& result : results) {
            if (result == nullptr) {
                return Status::Invalid("Cannot union a null global index result.");
            }
            all_exact = all_exact && result->IsExact();
            auto bitmap_result = std::dynamic_pointer_cast<BitmapGlobalIndexResult>(result);
            if (bitmap_result != nullptr) {
                PAIMON_ASSIGN_OR_RAISE(const RoaringBitmap64* bitmap, bitmap_result->GetBitmap());
                bitmaps.push_back(bitmap);
            }
        }
        if (results.size() == 1) {
            return results.front();
        }
        if (bitmaps.size() == results.size()) {
            return std::make_shared<BitmapGlobalIndexResult>(RoaringBitmap64::FastUnion(bitmaps),
                                                             all_exact);
        }
        std::shared_ptr<GlobalIndexResult> merged_result = results.front();
        for (size_t i = 1; i < results.size(); ++i) {
            PAIMON_ASSIGN_OR_RAISE(merged_result, merged_result->Or(results[i]));
        }
        return merged_result;
    }

    static Status CheckRelativeRowIds(::ArrowArray* c_arrow_array,
                                      const std::vector<int64_t>& relative_row_ids,
                                      std::optional<int64_t> expected_next_row_id) {
        if (!c_arrow_array) {
            return Status::Invalid("CheckRelativeRowIds failed: null c_arrow_array");
        }
        int64_t length = c_arrow_array->length;
        ScopeGuard guard([c_arrow_array]() -> void { ArrowArrayRelease(c_arrow_array); });
        if (static_cast<int64_t>(relative_row_ids.size()) != length) {
            return Status::Invalid(fmt::format(
                "relative_row_ids length {} mismatch arrow_array length {} in CheckRelativeRowIds",
                relative_row_ids.size(), length));
        }
        if (!relative_row_ids.empty() && expected_next_row_id &&
            relative_row_ids[0] != expected_next_row_id.value()) {
            return Status::Invalid(
                fmt::format("first relative_row_ids {} mismatch inner expected_next_row_id {} in "
                            "CheckRelativeRowIds",
                            relative_row_ids[0], expected_next_row_id.value()));
        }
        guard.Release();
        return Status::OK();
    }

    /// Returns the row ids of `range`.
    static RoaringBitmap64 RowIdsOf(const Range& range) {
        // `range.to` may be the largest int64 value, so add it apart from the half-open range.
        RoaringBitmap64 row_ids;
        row_ids.AddRange(range.from, range.to);
        row_ids.Add(range.to);
        return row_ids;
    }

    /// Returns the row ids of `row_ids` within `range`. Trimming a copy costs time in proportion to
    /// the containers of `row_ids`, not to the rows or the span of `range`.
    static RoaringBitmap64 RowIdsWithin(const RoaringBitmap64& row_ids, const Range& range) {
        RoaringBitmap64 result = row_ids;
        result.RemoveRange(0, range.from);
        if (range.to < RoaringBitmap64::MAX_VALUE) {
            // RemoveRange leaves out its end, so the largest int64 value is removed on its own.
            result.RemoveRange(range.to + 1, RoaringBitmap64::MAX_VALUE);
            result -= RoaringBitmap64::From({RoaringBitmap64::MAX_VALUE});
        }
        return result;
    }

    /// Intersects a bitmap with sorted, disjoint row ranges.
    static RoaringBitmap64 RowIdsWithin(const RoaringBitmap64& row_ids,
                                        const std::vector<Range>& ranges) {
        if (ranges.empty()) {
            return RoaringBitmap64();
        }
        RoaringBitmap64 result =
            RowIdsWithin(row_ids, Range(ranges.front().from, ranges.back().to));
        for (size_t i = 1; i < ranges.size(); ++i) {
            result.RemoveRange(ranges[i - 1].to + 1, ranges[i].from);
        }
        return result;
    }
};
}  // namespace paimon
