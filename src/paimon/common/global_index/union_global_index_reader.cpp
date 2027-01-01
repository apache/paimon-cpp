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

#include "paimon/common/global_index/union_global_index_reader.h"

#include <cassert>
#include <future>
#include <utility>

#include "paimon/common/executor/future.h"
#include "paimon/common/global_index/global_index_utils.h"
#include "paimon/common/global_index/scored_global_index_result_utils.h"
#include "paimon/common/utils/scope_guard.h"
#include "paimon/global_index/bitmap_scored_global_index_result.h"
#include "paimon/predicate/full_text_search.h"
#include "paimon/utils/roaring_bitmap64.h"

namespace paimon {
namespace {
std::shared_ptr<ScoredGlobalIndexResult> EmptyScoredResult() {
    return std::make_shared<BitmapScoredGlobalIndexResult>(RoaringBitmap64(), std::vector<float>());
}

}  // namespace

UnionGlobalIndexReader::UnionGlobalIndexReader(
    std::vector<std::shared_ptr<GlobalIndexReader>>&& readers, std::vector<Range>&& row_ranges,
    std::vector<std::optional<Range>>&& search_ranges, const std::shared_ptr<Executor>& executor)
    : readers_(std::move(readers)),
      executor_(executor),
      row_ranges_(std::move(row_ranges)),
      search_ranges_(std::move(search_ranges)) {
    assert(row_ranges_.size() == search_ranges_.size());
    assert(search_ranges_.empty() || search_ranges_.size() == readers_.size());
}

Result<std::shared_ptr<GlobalIndexResult>> UnionGlobalIndexReader::VisitIsNotNull() {
    return Union(
        [](const std::shared_ptr<GlobalIndexReader>& reader) { return reader->VisitIsNotNull(); });
}

Result<std::shared_ptr<GlobalIndexResult>> UnionGlobalIndexReader::VisitIsNull() {
    return Union(
        [](const std::shared_ptr<GlobalIndexReader>& reader) { return reader->VisitIsNull(); });
}

Result<std::shared_ptr<GlobalIndexResult>> UnionGlobalIndexReader::VisitEqual(
    const Literal& literal) {
    return Union([literal](const std::shared_ptr<GlobalIndexReader>& reader) {
        return reader->VisitEqual(literal);
    });
}

Result<std::shared_ptr<GlobalIndexResult>> UnionGlobalIndexReader::VisitNotEqual(
    const Literal& literal) {
    return Union([literal](const std::shared_ptr<GlobalIndexReader>& reader) {
        return reader->VisitNotEqual(literal);
    });
}

Result<std::shared_ptr<GlobalIndexResult>> UnionGlobalIndexReader::VisitLessThan(
    const Literal& literal) {
    return Union([literal](const std::shared_ptr<GlobalIndexReader>& reader) {
        return reader->VisitLessThan(literal);
    });
}

Result<std::shared_ptr<GlobalIndexResult>> UnionGlobalIndexReader::VisitLessOrEqual(
    const Literal& literal) {
    return Union([literal](const std::shared_ptr<GlobalIndexReader>& reader) {
        return reader->VisitLessOrEqual(literal);
    });
}

Result<std::shared_ptr<GlobalIndexResult>> UnionGlobalIndexReader::VisitGreaterThan(
    const Literal& literal) {
    return Union([literal](const std::shared_ptr<GlobalIndexReader>& reader) {
        return reader->VisitGreaterThan(literal);
    });
}

Result<std::shared_ptr<GlobalIndexResult>> UnionGlobalIndexReader::VisitGreaterOrEqual(
    const Literal& literal) {
    return Union([literal](const std::shared_ptr<GlobalIndexReader>& reader) {
        return reader->VisitGreaterOrEqual(literal);
    });
}

Result<std::shared_ptr<GlobalIndexResult>> UnionGlobalIndexReader::VisitIn(
    const std::vector<Literal>& literals) {
    return Union([literals](const std::shared_ptr<GlobalIndexReader>& reader) {
        return reader->VisitIn(literals);
    });
}

Result<std::shared_ptr<GlobalIndexResult>> UnionGlobalIndexReader::VisitNotIn(
    const std::vector<Literal>& literals) {
    return Union([literals](const std::shared_ptr<GlobalIndexReader>& reader) {
        return reader->VisitNotIn(literals);
    });
}

Result<std::shared_ptr<GlobalIndexResult>> UnionGlobalIndexReader::VisitStartsWith(
    const Literal& prefix) {
    return Union([prefix](const std::shared_ptr<GlobalIndexReader>& reader) {
        return reader->VisitStartsWith(prefix);
    });
}

Result<std::shared_ptr<GlobalIndexResult>> UnionGlobalIndexReader::VisitEndsWith(
    const Literal& suffix) {
    return Union([suffix](const std::shared_ptr<GlobalIndexReader>& reader) {
        return reader->VisitEndsWith(suffix);
    });
}

Result<std::shared_ptr<GlobalIndexResult>> UnionGlobalIndexReader::VisitContains(
    const Literal& literal) {
    return Union([literal](const std::shared_ptr<GlobalIndexReader>& reader) {
        return reader->VisitContains(literal);
    });
}

Result<std::shared_ptr<GlobalIndexResult>> UnionGlobalIndexReader::VisitLike(
    const Literal& literal) {
    return Union([literal](const std::shared_ptr<GlobalIndexReader>& reader) {
        return reader->VisitLike(literal);
    });
}

Result<std::shared_ptr<GlobalIndexResult>> UnionGlobalIndexReader::VisitArrayContains(
    const Literal& literal) {
    return Union([literal](const std::shared_ptr<GlobalIndexReader>& reader) {
        return reader->VisitArrayContains(literal);
    });
}

Result<std::shared_ptr<GlobalIndexResult>> UnionGlobalIndexReader::VisitArraysOverlap(
    const std::vector<Literal>& literals) {
    return Union([literals](const std::shared_ptr<GlobalIndexReader>& reader) {
        return reader->VisitArraysOverlap(literals);
    });
}

Result<std::shared_ptr<GlobalIndexResult>> UnionGlobalIndexReader::VisitArrayContainsAll(
    const std::vector<Literal>& literals) {
    return Union([literals](const std::shared_ptr<GlobalIndexReader>& reader) {
        return reader->VisitArrayContainsAll(literals);
    });
}

Result<std::shared_ptr<ScoredGlobalIndexResult>> UnionGlobalIndexReader::VisitVectorSearch(
    const std::shared_ptr<VectorSearch>& vector_search) {
    return UnionScored([vector_search](const std::shared_ptr<GlobalIndexReader>& reader) {
        return reader->VisitVectorSearch(vector_search);
    });
}

Result<std::shared_ptr<ScoredGlobalIndexResult>> UnionGlobalIndexReader::VisitFullTextSearch(
    const std::shared_ptr<FullTextSearch>& full_text_search) {
    if (!full_text_search) {
        return Status::Invalid("VisitFullTextSearch: null FullTextSearch pointer");
    }
    if (full_text_search->limit <= 0) {
        return Status::Invalid("full-text search requires a positive limit");
    }
    // If the readers rank disjoint rows, the top `limit` rows of each reader include all of its
    // rows scoring above the `limit`-th highest score of all readers, so merging them loses none
    // of those rows. Rows tied at that score may already have been cut by a reader's engine.
    auto reader_searches = std::make_shared<std::vector<std::shared_ptr<FullTextSearch>>>();
    reader_searches->reserve(readers_.size());
    for (size_t index = 0; index < readers_.size(); ++index) {
        reader_searches->push_back(FullTextSearchForReader(index, full_text_search));
    }
    auto results = ExecuteAllReadersWithIndex<Result<std::shared_ptr<ScoredGlobalIndexResult>>>(
        [reader_searches](size_t index, const std::shared_ptr<GlobalIndexReader>& reader)
            -> Result<std::shared_ptr<ScoredGlobalIndexResult>> {
            const std::shared_ptr<FullTextSearch>& reader_search = (*reader_searches)[index];
            if (!reader_search) {
                return EmptyScoredResult();
            }
            return reader->VisitFullTextSearch(reader_search);
        });
    std::vector<std::shared_ptr<ScoredGlobalIndexResult>> scored_results;
    scored_results.reserve(results.size());
    for (auto& result_or_status : results) {
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<ScoredGlobalIndexResult> result,
                               std::move(result_or_status));
        if (result != nullptr) {
            scored_results.push_back(std::move(result));
        }
    }
    // No reader answered the search, which differs from a search that matches no rows.
    if (scored_results.empty()) {
        return std::shared_ptr<ScoredGlobalIndexResult>();
    }
    return ScoredGlobalIndexResultUtils::MergeTopK(scored_results, full_text_search->limit);
}

std::shared_ptr<FullTextSearch> UnionGlobalIndexReader::FullTextSearchForReader(
    size_t index, const std::shared_ptr<FullTextSearch>& full_text_search) const {
    if (search_ranges_.empty()) {
        return full_text_search;
    }
    const std::optional<Range>& search_range = search_ranges_[index];
    if (!search_range) {
        return nullptr;
    }
    bool ranks_all_rows = search_range.value() == row_ranges_[index];
    if (!full_text_search->include_row_ids) {
        if (ranks_all_rows) {
            return full_text_search;
        }
        return std::make_shared<FullTextSearch>(full_text_search->field_name,
                                                full_text_search->query, full_text_search->limit,
                                                GlobalIndexUtils::RowIdsOf(search_range.value()));
    }
    const RoaringBitmap64& include_row_ids = full_text_search->include_row_ids.value();
    auto first = include_row_ids.EqualOrLarger(search_range->from);
    if (first == include_row_ids.End() || *first > search_range->to) {
        return nullptr;
    }
    // The reader drops include row ids outside its rows, so they need no clipping here.
    if (ranks_all_rows) {
        return full_text_search;
    }
    return std::make_shared<FullTextSearch>(
        full_text_search->field_name, full_text_search->query, full_text_search->limit,
        GlobalIndexUtils::RowIdsWithin(include_row_ids, search_range.value()));
}

Result<std::shared_ptr<ScoredGlobalIndexResult>> UnionGlobalIndexReader::UnionScored(
    ScoredReaderAction action) {
    auto results = ExecuteAllReaders<Result<std::shared_ptr<ScoredGlobalIndexResult>>>(action);

    std::shared_ptr<ScoredGlobalIndexResult> merged_result = nullptr;
    for (auto& result_or_status : results) {
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<ScoredGlobalIndexResult> result,
                               std::move(result_or_status));
        if (result == nullptr) {
            continue;
        }
        if (merged_result == nullptr) {
            merged_result = std::move(result);
        } else {
            PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<GlobalIndexResult> merged_as_base,
                                   merged_result->Or(result));
            merged_result = std::dynamic_pointer_cast<ScoredGlobalIndexResult>(merged_as_base);
            if (!merged_result) {
                return Status::Invalid(
                    "Or of ScoredGlobalIndexResult did not return ScoredGlobalIndexResult in "
                    "UnionGlobalIndexReader");
            }
        }
    }

    return merged_result;
}

Status UnionGlobalIndexReader::WrapShardError(const Status& status, size_t index) const {
    if (error_wrapper_ && index < row_ranges_.size()) {
        return error_wrapper_(status, row_ranges_[index]);
    }
    return status;
}

Status UnionGlobalIndexReader::CheckLazyBitmapError(
    const std::shared_ptr<GlobalIndexResult>& result, size_t index, bool force_check) const {
    if (!force_check) {
        return Status::OK();
    }
    if (auto bitmap_result = std::dynamic_pointer_cast<BitmapGlobalIndexResult>(result)) {
        auto bitmap = bitmap_result->GetBitmap();
        if (!bitmap.ok()) {
            return WrapShardError(bitmap.status(), index);
        }
    }
    return Status::OK();
}

Result<std::shared_ptr<GlobalIndexResult>> UnionGlobalIndexReader::Union(ReaderAction action) {
    auto results = ExecuteAllReaders<Result<std::shared_ptr<GlobalIndexResult>>>(action);

    std::vector<std::shared_ptr<GlobalIndexResult>> index_results;
    index_results.reserve(results.size());
    bool has_declined = false;
    for (size_t i = 0; i < results.size(); ++i) {
        if (!results[i].ok()) {
            return WrapShardError(results[i].status(), i);
        }
        std::shared_ptr<GlobalIndexResult> result = std::move(results[i]).value();
        if (result == nullptr) {
            has_declined = true;
            continue;
        }
        PAIMON_RETURN_NOT_OK(CheckLazyBitmapError(result, i, error_wrapper_ || has_declined));
        index_results.push_back(std::move(result));
    }
    if (has_declined) {
        if (!error_wrapper_) {
            for (const auto& result : index_results) {
                PAIMON_RETURN_NOT_OK(CheckLazyBitmapError(result, row_ranges_.size(), true));
            }
        }
        return std::shared_ptr<GlobalIndexResult>(nullptr);
    }
    return GlobalIndexUtils::UnionResults(index_results);
}

Result<std::optional<std::vector<std::shared_ptr<GlobalIndexResult>>>>
UnionGlobalIndexReader::EvaluateReaders(ReaderAction action) {
    using ChildResult = Result<std::optional<std::vector<std::shared_ptr<GlobalIndexResult>>>>;
    auto child_results = ExecuteAllReadersWithIndex<ChildResult>(
        [&action](size_t, const std::shared_ptr<GlobalIndexReader>& reader) -> ChildResult {
            if (auto nested = std::dynamic_pointer_cast<UnionGlobalIndexReader>(reader)) {
                return nested->EvaluateReaders(action);
            }
            PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<GlobalIndexResult> result, action(reader));
            if (result == nullptr) {
                return std::optional<std::vector<std::shared_ptr<GlobalIndexResult>>>();
            }
            std::vector<std::shared_ptr<GlobalIndexResult>> evaluated;
            evaluated.push_back(std::move(result));
            return std::optional<std::vector<std::shared_ptr<GlobalIndexResult>>>(
                std::move(evaluated));
        });

    std::vector<std::shared_ptr<GlobalIndexResult>> exact_results;
    std::vector<std::shared_ptr<GlobalIndexResult>> inexact_results;
    bool has_declined = false;
    for (size_t i = 0; i < child_results.size(); ++i) {
        if (!child_results[i].ok()) {
            return WrapShardError(child_results[i].status(), i);
        }
        std::optional<std::vector<std::shared_ptr<GlobalIndexResult>>> evaluated =
            std::move(child_results[i]).value();
        if (!evaluated) {
            has_declined = true;
            continue;
        }
        for (auto& result : *evaluated) {
            PAIMON_RETURN_NOT_OK(CheckLazyBitmapError(result, i, error_wrapper_ || has_declined));
            if (!has_declined) {
                if (result->IsExact()) {
                    exact_results.push_back(std::move(result));
                } else {
                    inexact_results.push_back(std::move(result));
                }
            }
        }
    }
    if (has_declined) {
        if (!error_wrapper_) {
            for (const auto& result : exact_results) {
                PAIMON_RETURN_NOT_OK(CheckLazyBitmapError(result, row_ranges_.size(), true));
            }
            for (const auto& result : inexact_results) {
                PAIMON_RETURN_NOT_OK(CheckLazyBitmapError(result, row_ranges_.size(), true));
            }
        }
        return std::optional<std::vector<std::shared_ptr<GlobalIndexResult>>>();
    }

    std::vector<std::shared_ptr<GlobalIndexResult>> merged;
    if (!exact_results.empty()) {
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<GlobalIndexResult> exact_union,
                               GlobalIndexUtils::UnionResults(exact_results));
        merged.push_back(std::move(exact_union));
    }
    if (!inexact_results.empty()) {
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<GlobalIndexResult> inexact_union,
                               GlobalIndexUtils::UnionResults(inexact_results));
        merged.push_back(std::move(inexact_union));
    }
    return std::optional<std::vector<std::shared_ptr<GlobalIndexResult>>>(std::move(merged));
}

bool UnionGlobalIndexReader::IsThreadSafe() const {
    for (const auto& reader : readers_) {
        if (!reader->IsThreadSafe()) {
            return false;
        }
    }
    return true;
}

template <typename R>
std::vector<R> UnionGlobalIndexReader::ExecuteAllReaders(
    const std::function<R(const std::shared_ptr<GlobalIndexReader>&)>& action) {
    return ExecuteAllReadersWithIndex<R>(
        [action](size_t, const std::shared_ptr<GlobalIndexReader>& reader) -> R {
            return action(reader);
        });
}

template <typename R>
std::vector<R> UnionGlobalIndexReader::ExecuteAllReadersWithIndex(
    const std::function<R(size_t, const std::shared_ptr<GlobalIndexReader>&)>& action) {
    if (executor_ == nullptr || readers_.size() == 1) {
        std::vector<R> results;
        results.reserve(readers_.size());
        for (size_t index = 0; index < readers_.size(); ++index) {
            results.push_back(action(index, readers_[index]));
        }
        return results;
    }

    // Parallel: submit all tasks to executor, then collect results in submission order
    std::vector<std::future<R>> futures;
    futures.reserve(readers_.size());
    // Wait for accepted tasks before unwinding if submission or result collection throws.
    ScopeGuard drain([&futures] {
        for (auto& future : futures) {
            if (future.valid()) {
                future.wait();
            }
        }
    });
    for (size_t index = 0; index < readers_.size(); ++index) {
        futures.push_back(Via(executor_.get(), [action, index, reader = readers_[index]]() -> R {
            return action(index, reader);
        }));
    }
    return CollectAll(futures);
}

}  // namespace paimon
