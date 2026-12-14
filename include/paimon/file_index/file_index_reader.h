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
#include <vector>

#include "paimon/file_index/file_index_result.h"
#include "paimon/index/index_reader_capabilities.h"
#include "paimon/predicate/full_text_search.h"
#include "paimon/predicate/function_visitor.h"
#include "paimon/predicate/vector_search.h"
#include "paimon/result.h"
#include "paimon/visibility.h"

namespace paimon {
class LeafPredicate;
class RoaringBitmap32;
struct FullTextMatch;
/// Evaluates filter predicates against a file-level index to determine file eligibility.
///
/// `FileIndexReader` implements the `FunctionVisitor` interface specialized to produce
/// `std::shared_ptr<FileIndexResult>` objects. It reads pre-built file-level index data
/// (e.g., bitmap, bsi or bloom filters) from index file and evaluates
/// whether a given data file may contain rows matching a specific predicate.
///
/// All `Visit` methods in `FileIndexReader`, will return a non-null result object on success,
/// including when no rows match.
///
/// Readers set FileIndexResult::IsExact() when creating each result; callers use that guarantee.
/// Scalar results may contain false positives but must not omit matching rows.
/// @note Callers of `Visit*` for DECIMAL fields must ensure each literal's scale matches the scale
/// of the indexed data; otherwise, index filtering results may be incorrect.
/// TIMESTAMP literals must match the indexed field's precision.
class PAIMON_EXPORT FileIndexReader : public IndexReaderCapabilities,
                                      public FunctionVisitor<std::shared_ptr<FileIndexResult>> {
 public:
    ~FileIndexReader() override = default;

    /// Evaluate a scalar leaf within eligible file-local physical row positions.
    /// A null candidates pointer means the entire file. Otherwise, any returned bitmap must
    /// be a subset of candidates. Backends may use it to avoid reading irrelevant index data.
    virtual Result<std::shared_ptr<FileIndexResult>> Evaluate(
        const std::shared_ptr<LeafPredicate>& predicate, const RoaringBitmap32* candidates);

    /// Evaluate a leaf predicate completely within [start, end).
    /// Return Status::NotImplemented if this reader cannot evaluate the predicate in windows.
    /// Returned rows must also belong to candidates when non-null. Positions are file-local.
    /// next_start is a safe position in [end, row_count) at which to resume. It need not match,
    /// but [end, next_start) must contain no matches, regardless of the current candidates.
    virtual Result<FileIndexWindowResult> EvaluateWindow(
        const std::shared_ptr<LeafPredicate>& predicate, const RoaringBitmap32* candidates,
        int32_t start, int32_t end, bool needs_scores);

    Result<std::shared_ptr<FileIndexResult>> VisitIsNotNull() override;

    Result<std::shared_ptr<FileIndexResult>> VisitIsNull() override;

    Result<std::shared_ptr<FileIndexResult>> VisitEqual(const Literal& literal) override;

    Result<std::shared_ptr<FileIndexResult>> VisitNotEqual(const Literal& literal) override;

    Result<std::shared_ptr<FileIndexResult>> VisitLessThan(const Literal& literal) override;

    Result<std::shared_ptr<FileIndexResult>> VisitLessOrEqual(const Literal& literal) override;

    Result<std::shared_ptr<FileIndexResult>> VisitGreaterThan(const Literal& literal) override;

    Result<std::shared_ptr<FileIndexResult>> VisitGreaterOrEqual(const Literal& literal) override;

    Result<std::shared_ptr<FileIndexResult>> VisitIn(const std::vector<Literal>& literals) override;

    Result<std::shared_ptr<FileIndexResult>> VisitNotIn(
        const std::vector<Literal>& literals) override;

    Result<std::shared_ptr<FileIndexResult>> VisitStartsWith(const Literal& prefix) override;

    Result<std::shared_ptr<FileIndexResult>> VisitEndsWith(const Literal& suffix) override;

    Result<std::shared_ptr<FileIndexResult>> VisitContains(const Literal& literal) override;

    Result<std::shared_ptr<FileIndexResult>> VisitLike(const Literal& literal) override;

    Result<std::shared_ptr<FileIndexResult>> VisitArrayContains(const Literal& literal) override;

    Result<std::shared_ptr<FileIndexResult>> VisitArraysOverlap(
        const std::vector<Literal>& literals) override;

    Result<std::shared_ptr<FileIndexResult>> VisitArrayContainsAll(
        const std::vector<Literal>& literals) override;

    /// Execute vector search and return scored file-local physical row positions.
    virtual Result<std::shared_ptr<ScoredFileIndexResult>> VisitVectorSearch(
        const std::shared_ptr<VectorSearch>& vector_search);

    /// Execute full-text TopK search and return scored file-local physical row positions.
    /// Scores are required for merging results across files, regardless of score projection.
    virtual Result<std::shared_ptr<ScoredFileIndexResult>> VisitFullTextSearch(
        const std::shared_ptr<FullTextSearch>& full_text_search);

    /// Return every matching file-local physical row position, without TopK truncation.
    /// When needs_scores is true, return a ScoredFileIndexResult, including for empty results.
    /// When needs_scores is false, return a BitmapIndexResult, not a ScoredFileIndexResult.
    virtual Result<std::shared_ptr<FileIndexResult>> VisitFullTextMatch(
        const std::shared_ptr<FullTextMatch>& full_text_match, bool needs_scores = false);
};

}  // namespace paimon
