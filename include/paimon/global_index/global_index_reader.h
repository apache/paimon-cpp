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

#include <functional>
#include <memory>
#include <vector>

#include "paimon/global_index/global_index_result.h"
#include "paimon/predicate/full_text_search.h"
#include "paimon/predicate/function_visitor.h"
#include "paimon/predicate/vector_search.h"
#include "paimon/visibility.h"

namespace paimon {
/// Reads and evaluates filter predicates against a global file index.
///
/// Derived classes are expected to implement the visitor methods (e.g., `VisitEqual`,
/// `VisitIsNull`, etc.) to return index-based results that indicate which
/// rows satisfy the given predicate.
/// @note Callers of `Visit*` for DECIMAL fields must ensure each literal's scale matches the scale
/// of the indexed data; otherwise, index filtering results may be incorrect.
class PAIMON_EXPORT GlobalIndexReader : public FunctionVisitor<std::shared_ptr<GlobalIndexResult>> {
 public:
    /// VisitVectorSearch performs approximate vector similarity search.
    /// @warning `VisitVectorSearch` may return error status when it is incorrectly invoked (e.g.,
    /// BitmapIndexReader call `VisitVectorSearch`).
    virtual Result<std::shared_ptr<ScoredGlobalIndexResult>> VisitVectorSearch(
        const std::shared_ptr<VectorSearch>& vector_search) = 0;

    /// VisitFullTextSearch performs full text search and returns at most `full_text_search->limit`
    /// row ids with the highest relevance scores, iterated by ascending row id rather than score.
    /// A search over multiple index shards keeps the `limit` highest-scoring rows returned by the
    /// shards, breaking ties by ascending row id; which rows tied at a shard's cutoff score the
    /// shard returns is up to its index engine. A row in overlapping index ranges is ranked only by
    /// the range that starts first, or ends first if both start at the same row.
    /// @warning `VisitFullTextSearch` may return error status when it is incorrectly invoked (e.g.,
    /// BTreeGlobalIndexReader call `VisitFullTextSearch`) or the query is invalid.
    virtual Result<std::shared_ptr<ScoredGlobalIndexResult>> VisitFullTextSearch(
        const std::shared_ptr<FullTextSearch>& full_text_search) = 0;

    Result<std::shared_ptr<GlobalIndexResult>> VisitArrayContains(
        const Literal& /*literal*/) override {
        return std::shared_ptr<GlobalIndexResult>(nullptr);
    }

    Result<std::shared_ptr<GlobalIndexResult>> VisitArraysOverlap(
        const std::vector<Literal>& /*literals*/) override {
        return std::shared_ptr<GlobalIndexResult>(nullptr);
    }

    Result<std::shared_ptr<GlobalIndexResult>> VisitArrayContainsAll(
        const std::vector<Literal>& /*literals*/) override {
        return std::shared_ptr<GlobalIndexResult>(nullptr);
    }

    /// Evaluates an array membership predicate on one direct child field of an ARRAY<ROW> column.
    /// Returns nullptr when this reader does not support or does not index the requested child.
    virtual Result<std::shared_ptr<GlobalIndexResult>> VisitArrayField(
        int32_t /*field_id*/, Function::Type /*function_type*/,
        const std::vector<Literal>& /*literals*/) {
        return std::shared_ptr<GlobalIndexResult>(nullptr);
    }

    /// @return true if the same reader supports concurrent Visit* calls from multiple threads;
    /// false otherwise.
    /// Query arguments must not be modified during a call. User callbacks, memory pools and
    /// custom index I/O (including file systems) must support the calls made concurrently.
    /// Reader lifetime must cover all outstanding calls.
    /// Submitting nested tasks to the same thread pool and blocking while waiting for them
    /// may cause a deadlock.
    virtual bool IsThreadSafe() const = 0;

    /// @return An identifier representing the index type. (e.g., "btree", "lumina").
    virtual std::string GetIndexType() const = 0;
};

}  // namespace paimon
