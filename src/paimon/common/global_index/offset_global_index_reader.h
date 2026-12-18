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
#include <string>
#include <vector>

#include "paimon/global_index/global_index_reader.h"

namespace paimon {

/// A GlobalIndexReader that wraps another reader and applies an offset to all row ids in the
/// results. This is used to convert local row IDs into global row IDs.
/// Concurrent queries are supported when the wrapped reader is thread-safe. Query rewriting
/// and result offsetting use per-call state.
class OffsetGlobalIndexReader : public GlobalIndexReader {
 public:
    /// Constructs an OffsetGlobalIndexReader.
    /// @param wrapped The inner reader to delegate queries to. Its results are expected to
    ///                contain local row ids.
    /// @param offset  The first global row id covered by the wrapped reader, added to each row id
    ///                in the results.
    /// @param to      The last global row id (inclusive) covered by the wrapped reader.
    OffsetGlobalIndexReader(std::shared_ptr<GlobalIndexReader>&& wrapped, int64_t offset,
                            int64_t to);

    Result<std::shared_ptr<GlobalIndexResult>> VisitIsNotNull() override;
    Result<std::shared_ptr<GlobalIndexResult>> VisitIsNull() override;
    Result<std::shared_ptr<GlobalIndexResult>> VisitEqual(const Literal& literal) override;
    Result<std::shared_ptr<GlobalIndexResult>> VisitNotEqual(const Literal& literal) override;
    Result<std::shared_ptr<GlobalIndexResult>> VisitLessThan(const Literal& literal) override;
    Result<std::shared_ptr<GlobalIndexResult>> VisitLessOrEqual(const Literal& literal) override;
    Result<std::shared_ptr<GlobalIndexResult>> VisitGreaterThan(const Literal& literal) override;
    Result<std::shared_ptr<GlobalIndexResult>> VisitGreaterOrEqual(const Literal& literal) override;
    Result<std::shared_ptr<GlobalIndexResult>> VisitIn(
        const std::vector<Literal>& literals) override;
    Result<std::shared_ptr<GlobalIndexResult>> VisitNotIn(
        const std::vector<Literal>& literals) override;
    Result<std::shared_ptr<GlobalIndexResult>> VisitStartsWith(const Literal& prefix) override;
    Result<std::shared_ptr<GlobalIndexResult>> VisitEndsWith(const Literal& suffix) override;
    Result<std::shared_ptr<GlobalIndexResult>> VisitContains(const Literal& literal) override;
    Result<std::shared_ptr<GlobalIndexResult>> VisitLike(const Literal& literal) override;
    Result<std::shared_ptr<GlobalIndexResult>> VisitArrayContains(const Literal& literal) override;
    Result<std::shared_ptr<GlobalIndexResult>> VisitArraysOverlap(
        const std::vector<Literal>& literals) override;
    Result<std::shared_ptr<GlobalIndexResult>> VisitArrayContainsAll(
        const std::vector<Literal>& literals) override;
    Result<std::shared_ptr<GlobalIndexResult>> VisitArrayField(
        int32_t field_id, Function::Type function_type,
        const std::vector<Literal>& literals) override;

    Result<std::shared_ptr<ScoredGlobalIndexResult>> VisitVectorSearch(
        const std::shared_ptr<VectorSearch>& vector_search) override;

    Result<std::shared_ptr<ScoredGlobalIndexResult>> VisitFullTextSearch(
        const std::shared_ptr<FullTextSearch>& full_text_search) override;

    bool IsThreadSafe() const override {
        return wrapped_->IsThreadSafe();
    }

    std::string GetIndexType() const override {
        return wrapped_->GetIndexType();
    }

 private:
    Result<std::shared_ptr<GlobalIndexResult>> ApplyOffset(
        const std::shared_ptr<GlobalIndexResult>& result);

    Result<std::shared_ptr<ScoredGlobalIndexResult>> ApplyScoredOffset(
        const std::shared_ptr<ScoredGlobalIndexResult>& result);

 private:
    std::shared_ptr<GlobalIndexReader> wrapped_;
    int64_t offset_;
    int64_t to_;
};

}  // namespace paimon
