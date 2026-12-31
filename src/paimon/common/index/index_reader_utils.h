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

#include <cmath>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "paimon/common/index/index_result_utils.h"
#include "paimon/index/index_reader_capabilities.h"
#include "paimon/predicate/full_text_match.h"
#include "paimon/predicate/full_text_search.h"
#include "paimon/predicate/function.h"
#include "paimon/predicate/leaf_predicate.h"
#include "paimon/predicate/predicate_utils.h"
#include "paimon/predicate/vector_search.h"
#include "paimon/utils/roaring_bitmap64.h"

namespace paimon {

/// Shared algorithms over supplied index readers and candidate-constrained search requests.
class IndexReaderUtils {
 public:
    IndexReaderUtils() = delete;
    ~IndexReaderUtils() = delete;

    template <typename Reader>
    static Result<std::shared_ptr<Reader>> GetSearchReader(
        const std::vector<std::shared_ptr<Reader>>& readers,
        IndexReaderCapabilities::SearchType type, const std::string& multiple_error,
        const std::string& missing_error) {
        std::shared_ptr<Reader> selected;
        for (const auto& reader : readers) {
            if (!reader->SupportsSearch(type)) {
                continue;
            }
            if (selected) {
                return Status::Invalid(multiple_error);
            }
            selected = reader;
        }
        if (!selected) {
            return Status::NotImplemented(missing_error);
        }
        return selected;
    }

    template <typename Reader>
    static std::optional<double> EstimateSelectivity(
        const std::shared_ptr<LeafPredicate>& predicate,
        const std::vector<std::shared_ptr<Reader>>& readers) {
        std::optional<double> estimate;
        for (const auto& reader : readers) {
            auto value = reader->EstimateSelectivity(predicate);
            if (value && std::isfinite(*value) && *value >= 0.0 && *value <= 1.0 &&
                (!estimate || *value < *estimate)) {
                estimate = value;
            }
        }
        return estimate;
    }

    /// Each index evaluates the same input scope: inexact results cannot discard matches.
    template <typename Bitmap, typename Reader>
    static Result<std::shared_ptr<IndexResult<Bitmap>>> EvaluateScalar(
        const std::vector<std::shared_ptr<Reader>>& readers,
        const std::shared_ptr<LeafPredicate>& predicate, const Bitmap* candidates) {
        if (candidates && candidates->IsEmpty()) {
            return IndexResult<Bitmap>::Skip();
        }
        std::optional<Bitmap> rows;
        for (const auto& reader : readers) {
            PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<IndexResult<Bitmap>> result,
                                   reader->Evaluate(predicate, candidates));
            if (!result) {
                return Status::Invalid("Scalar index returned a null result");
            }
            if (result->IsExact()) {
                return result;
            }
            PAIMON_ASSIGN_OR_RAISE(std::optional<Bitmap> child_rows,
                                   IndexResultUtils::GetUnscoredRows(result));
            if (!child_rows) {
                continue;
            }
            if (rows) {
                *rows &= *child_rows;
            } else {
                rows = std::move(child_rows);
            }
            if (rows->IsEmpty()) {
                return IndexResult<Bitmap>::Skip();
            }
        }
        if (!rows) {
            return IndexResult<Bitmap>::Remain();
        }
        return BitmapResult<Bitmap>::Create(std::move(*rows), /*is_exact=*/false);
    }

    template <typename Reader, typename Bitmap>
    static Result<std::shared_ptr<IndexResult<Bitmap>>> VisitFullTextMatch(
        const std::shared_ptr<Reader>& reader, const std::shared_ptr<FullTextMatch>& match,
        const Bitmap& candidates, bool needs_scores) {
        auto filtered = std::make_shared<FullTextMatch>(*match);
        RoaringBitmap64 eligible(candidates);
        if (filtered->include_row_ids) {
            *filtered->include_row_ids &= eligible;
        } else {
            filtered->include_row_ids = std::move(eligible);
        }
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<IndexResult<Bitmap>> result,
                               reader->VisitFullTextMatch(filtered, needs_scores));
        if (!result) {
            return Status::Invalid("Full-text match returned a null result");
        }
        auto scored = std::dynamic_pointer_cast<ScoredIndexResult<Bitmap>>(result);
        if (needs_scores && !scored) {
            return Status::Invalid("Full-text index did not return requested scores");
        }
        if (!scored && !std::dynamic_pointer_cast<BitmapResult<Bitmap>>(result) &&
            !std::dynamic_pointer_cast<SkipIndexResult<Bitmap>>(result)) {
            return Status::Invalid("Full-text index did not return row positions");
        }
        // Unrequested match scores must not be mistaken for root search scores.
        if (!needs_scores && scored) {
            PAIMON_ASSIGN_OR_RAISE(
                result, BitmapResult<Bitmap>::Create(scored->GetRowPositions(), scored->IsExact()));
        }
        return result;
    }

    /// Execute the configured root TopK request on the reader selected during preparation.
    template <typename Reader, typename Bitmap>
    static Result<std::shared_ptr<ScoredIndexResult<Bitmap>>> Search(
        const std::shared_ptr<Reader>& reader, const std::shared_ptr<VectorSearch>& vector_search,
        const std::shared_ptr<FullTextSearch>& full_text_search, const Bitmap& candidates,
        int64_t range_size) {
        // Candidates are a subset of the reader's file or real-time offset range.
        bool full_range = candidates.Cardinality() == range_size;
        if (vector_search) {
            return reader->VisitVectorSearch(
                full_range ? vector_search : RewriteVectorSearch(vector_search, candidates));
        }
        return reader->VisitFullTextSearch(
            full_range ? full_text_search : RewriteFullTextSearch(full_text_search, candidates));
    }

 private:
    template <typename Bitmap>
    static std::shared_ptr<VectorSearch> RewriteVectorSearch(
        const std::shared_ptr<VectorSearch>& search, const Bitmap& rows) {
        auto eligible = std::make_shared<Bitmap>(rows);
        auto user_filter = search->pre_filter;
        return search->ReplacePreFilter([eligible, user_filter](int64_t row) {
            return row >= 0 && row < Bitmap::MAX_VALUE && eligible->Contains(row) &&
                   (!user_filter || user_filter(row));
        });
    }

    template <typename Bitmap>
    static std::shared_ptr<FullTextSearch> RewriteFullTextSearch(
        const std::shared_ptr<FullTextSearch>& search, const Bitmap& rows) {
        RoaringBitmap64 eligible(rows);
        if (search->include_row_ids) {
            eligible &= *search->include_row_ids;
        }
        auto filtered = std::make_shared<FullTextSearch>(*search);
        filtered->include_row_ids = std::move(eligible);
        return filtered;
    }
};

}  // namespace paimon
