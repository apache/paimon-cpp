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

#include <map>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "arrow/type.h"
#include "paimon/common/table/special_fields.h"
#include "paimon/index/bitmap_result.h"
#include "paimon/index/scored_index_result.h"
#include "paimon/macros.h"

namespace paimon {

/// Shared index-result extraction, restriction and score projection for file and real-time reads.
class IndexResultUtils {
 public:
    IndexResultUtils() = delete;
    ~IndexResultUtils() = delete;

    /// Extract row selection from an unscored result. Remain returns nullopt (no row
    /// restriction, not exact matches); Skip returns an empty bitmap. Reject scored results.
    template <typename Bitmap>
    static Result<std::optional<Bitmap>> GetUnscoredRows(
        const std::shared_ptr<IndexResult<Bitmap>>& result) {
        if (!result) {
            return Status::Invalid("Index returned a null result");
        }
        if (auto bitmap = std::dynamic_pointer_cast<BitmapResult<Bitmap>>(result)) {
            PAIMON_ASSIGN_OR_RAISE(const Bitmap* rows, bitmap->GetBitmap());
            return std::optional<Bitmap>(*rows);
        }
        if (std::dynamic_pointer_cast<SkipIndexResult<Bitmap>>(result)) {
            return std::optional<Bitmap>(Bitmap());
        }
        if (std::dynamic_pointer_cast<RemainIndexResult<Bitmap>>(result)) {
            return std::optional<Bitmap>();
        }
        return Status::Invalid("Unscored row extraction requires a bitmap, Skip or Remain");
    }

    /// Extract row selection from scored or unscored results, preserving Remain as nullopt.
    template <typename Bitmap>
    static Result<std::optional<Bitmap>> GetRows(
        const std::shared_ptr<IndexResult<Bitmap>>& result) {
        if (auto scored = std::dynamic_pointer_cast<ScoredIndexResult<Bitmap>>(result)) {
            return std::optional<Bitmap>(scored->GetRowPositions());
        }
        return GetUnscoredRows(result);
    }

    /// Filter a scalar result by candidates without changing the predicate's exactness.
    template <typename Bitmap>
    static Result<std::shared_ptr<IndexResult<Bitmap>>> FilterScalarResult(
        const std::shared_ptr<IndexResult<Bitmap>>& result, const Bitmap* candidates) {
        if (!result) {
            return Status::Invalid("Scalar index returned a null result");
        }
        if (auto bitmap = std::dynamic_pointer_cast<BitmapResult<Bitmap>>(result)) {
            if (!candidates) {
                return result;
            }
            return std::make_shared<BitmapResult<Bitmap>>(
                [bitmap, rows = *candidates]() -> Result<Bitmap> {
                    PAIMON_ASSIGN_OR_RAISE(const Bitmap* matches, bitmap->GetBitmap());
                    return Bitmap::And(rows, *matches);
                },
                bitmap->IsExact());
        }
        if (std::dynamic_pointer_cast<RemainIndexResult<Bitmap>>(result)) {
            if (candidates) {
                return std::make_shared<BitmapResult<Bitmap>>(
                    [rows = *candidates]() -> Result<Bitmap> { return rows; },
                    /*is_exact=*/false);
            }
            return result;
        }
        if (std::dynamic_pointer_cast<SkipIndexResult<Bitmap>>(result)) {
            return result;
        }
        return Status::Invalid("Scalar evaluation requires a bitmap, Skip or Remain");
    }

    /// Keep eligible hits and bind their scores to the logical search field.
    template <typename Bitmap>
    static Status ApplySearchResult(
        const std::string& field_name, std::shared_ptr<ScoredIndexResult<Bitmap>> scored,
        Bitmap* rows, std::map<std::string, std::shared_ptr<ScoredIndexResult<Bitmap>>>* scores) {
        if (!scored) {
            return Status::Invalid("Root search returned a null result");
        }
        *rows &= scored->GetRowPositions();
        scores->emplace(field_name, std::move(scored));
        return Status::OK();
    }

    template <typename Bitmap>
    static Result<std::vector<float>> AlignScores(
        const std::shared_ptr<ScoredIndexResult<Bitmap>>& source, const Bitmap& rows) {
        if (!source) {
            return Status::Invalid("Projected search source did not return scores");
        }
        std::vector<float> aligned;
        aligned.reserve(rows.Cardinality());
        size_t score = 0;
        for (auto iter = source->GetRowPositions().Begin(); iter != source->GetRowPositions().End();
             ++iter, ++score) {
            if (rows.Contains(*iter)) {
                aligned.push_back(source->GetScores()[score]);
            }
        }
        if (aligned.size() != static_cast<size_t>(rows.Cardinality())) {
            return Status::Invalid("Projected scores do not cover all selected file rows");
        }
        return aligned;
    }

    template <typename Bitmap, typename ScoreBindings>
    static Result<std::map<std::string, std::vector<float>>> CreateOutputScores(
        const Bitmap& selected_rows,
        const std::map<std::string, std::shared_ptr<ScoredIndexResult<Bitmap>>>& score_sources,
        const ScoreBindings& bindings, const std::shared_ptr<arrow::Schema>& output_schema,
        const std::optional<std::string>& root_search_field_name) {
        std::map<std::string, std::vector<float>> scores;
        for (const auto& [position, source] : bindings) {
            auto found = score_sources.find(source.field_name);
            if (found == score_sources.end()) {
                return Status::Invalid("Projected search field did not return scores: ",
                                       source.field_name);
            }
            PAIMON_ASSIGN_OR_RAISE(std::vector<float> aligned,
                                   AlignScores(found->second, selected_rows));
            scores.emplace(output_schema->field(position)->name(), std::move(aligned));
        }
        if (root_search_field_name) {
            const std::string score_name =
                SpecialFields::IndexScoreFieldName(root_search_field_name.value());
            if (scores.find(score_name) == scores.end()) {
                auto found = score_sources.find(root_search_field_name.value());
                if (found == score_sources.end()) {
                    return Status::Invalid("Root search did not return scores");
                }
                PAIMON_ASSIGN_OR_RAISE(std::vector<float> aligned,
                                       AlignScores(found->second, selected_rows));
                scores.emplace(score_name, std::move(aligned));
            }
        }
        return scores;
    }
};

}  // namespace paimon
