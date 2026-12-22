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

#include "paimon/common/global_index/sorted_file_global_index_reader.h"

#include <algorithm>
#include <cassert>
#include <future>
#include <limits>
#include <optional>
#include <utility>

#include "paimon/common/executor/future.h"
#include "paimon/common/global_index/global_index_utils.h"
#include "paimon/common/predicate/like_optimization.h"
#include "paimon/common/utils/scope_guard.h"
#include "paimon/global_index/bitmap_global_index_result.h"
#include "paimon/utils/roaring_bitmap64.h"

namespace paimon {
namespace {

std::shared_ptr<GlobalIndexResult> EmptyResult() {
    return std::make_shared<BitmapGlobalIndexResult>(RoaringBitmap64(), /*is_exact=*/true);
}

}  // namespace

SortedFileGlobalIndexReader::SortedFileGlobalIndexReader(
    std::unique_ptr<SortedFileMetaSelector> file_selector, int64_t fallback_scan_max_size,
    int64_t total_row_count, std::shared_ptr<Executor> executor)
    : file_selector_(std::move(file_selector)),
      fallback_scan_max_size_(fallback_scan_max_size),
      executor_(std::move(executor)),
      total_row_count_(total_row_count) {
    assert(total_row_count_ >= 0);
}

Result<std::shared_ptr<GlobalIndexResult>> SortedFileGlobalIndexReader::VisitIsNotNull() {
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<GlobalIndexResult> null_result, VisitIsNull());
    if (null_result == nullptr) {
        return null_result;
    }
    return Complement({null_result});
}

Result<std::shared_ptr<GlobalIndexResult>> SortedFileGlobalIndexReader::VisitIsNull() {
    return VisitParallel(
        [this]() { return file_selector_->VisitIsNull(); },
        [](const std::shared_ptr<GlobalIndexReader>& reader) { return reader->VisitIsNull(); });
}

Result<std::shared_ptr<GlobalIndexResult>> SortedFileGlobalIndexReader::VisitEqual(
    const Literal& literal) {
    return VisitParallel([this, &literal]() { return file_selector_->VisitEqual(literal); },
                         [&literal](const std::shared_ptr<GlobalIndexReader>& reader) {
                             return reader->VisitEqual(literal);
                         });
}

Result<std::shared_ptr<GlobalIndexResult>> SortedFileGlobalIndexReader::VisitNotEqual(
    const Literal& literal) {
    if (literal.IsNull()) {
        return EmptyResult();
    }
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<GlobalIndexResult> null_result, VisitIsNull());
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<GlobalIndexResult> equal_result, VisitEqual(literal));
    if (null_result == nullptr || equal_result == nullptr) {
        return std::shared_ptr<GlobalIndexResult>(nullptr);
    }
    return Complement({null_result, equal_result});
}

Result<std::shared_ptr<GlobalIndexResult>> SortedFileGlobalIndexReader::VisitLessThan(
    const Literal& literal) {
    if (literal.IsNull() || fallback_scan_max_size_ <= 0) {
        return std::shared_ptr<GlobalIndexResult>(nullptr);
    }
    return VisitFallbackParallel(
        [this, &literal]() { return file_selector_->VisitLessThan(literal); },
        [&literal](const std::shared_ptr<GlobalIndexReader>& reader) {
            return reader->VisitLessThan(literal);
        });
}

Result<std::shared_ptr<GlobalIndexResult>> SortedFileGlobalIndexReader::VisitLessOrEqual(
    const Literal& literal) {
    if (literal.IsNull() || fallback_scan_max_size_ <= 0) {
        return std::shared_ptr<GlobalIndexResult>(nullptr);
    }
    return VisitFallbackParallel(
        [this, &literal]() { return file_selector_->VisitLessOrEqual(literal); },
        [&literal](const std::shared_ptr<GlobalIndexReader>& reader) {
            return reader->VisitLessOrEqual(literal);
        });
}

Result<std::shared_ptr<GlobalIndexResult>> SortedFileGlobalIndexReader::VisitGreaterThan(
    const Literal& literal) {
    if (literal.IsNull() || fallback_scan_max_size_ <= 0) {
        return std::shared_ptr<GlobalIndexResult>(nullptr);
    }
    return VisitFallbackParallel(
        [this, &literal]() { return file_selector_->VisitGreaterThan(literal); },
        [&literal](const std::shared_ptr<GlobalIndexReader>& reader) {
            return reader->VisitGreaterThan(literal);
        });
}

Result<std::shared_ptr<GlobalIndexResult>> SortedFileGlobalIndexReader::VisitGreaterOrEqual(
    const Literal& literal) {
    if (literal.IsNull() || fallback_scan_max_size_ <= 0) {
        return std::shared_ptr<GlobalIndexResult>(nullptr);
    }
    return VisitFallbackParallel(
        [this, &literal]() { return file_selector_->VisitGreaterOrEqual(literal); },
        [&literal](const std::shared_ptr<GlobalIndexReader>& reader) {
            return reader->VisitGreaterOrEqual(literal);
        });
}

Result<std::shared_ptr<GlobalIndexResult>> SortedFileGlobalIndexReader::VisitIn(
    const std::vector<Literal>& literals) {
    return VisitParallel([this, &literals]() { return file_selector_->VisitIn(literals); },
                         [&literals](const std::shared_ptr<GlobalIndexReader>& reader) {
                             return reader->VisitIn(literals);
                         });
}

Result<std::shared_ptr<GlobalIndexResult>> SortedFileGlobalIndexReader::VisitNotIn(
    const std::vector<Literal>& literals) {
    for (const Literal& literal : literals) {
        if (literal.IsNull()) {
            return EmptyResult();
        }
    }
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<GlobalIndexResult> null_result, VisitIsNull());
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<GlobalIndexResult> in_result, VisitIn(literals));
    if (null_result == nullptr || in_result == nullptr) {
        return std::shared_ptr<GlobalIndexResult>(nullptr);
    }
    return Complement({null_result, in_result});
}

Result<std::shared_ptr<GlobalIndexResult>> SortedFileGlobalIndexReader::VisitStartsWith(
    const Literal& prefix) {
    if (prefix.IsNull() || prefix.GetType() != FieldType::STRING) {
        return std::shared_ptr<GlobalIndexResult>(nullptr);
    }
    return VisitParallel([this, &prefix]() { return file_selector_->VisitStartsWith(prefix); },
                         [&prefix](const std::shared_ptr<GlobalIndexReader>& reader) {
                             return reader->VisitStartsWith(prefix);
                         });
}

Result<std::shared_ptr<GlobalIndexResult>> SortedFileGlobalIndexReader::VisitEndsWith(
    const Literal& suffix) {
    if (suffix.IsNull() || suffix.GetType() != FieldType::STRING || fallback_scan_max_size_ <= 0) {
        return std::shared_ptr<GlobalIndexResult>(nullptr);
    }
    return VisitFallbackParallel(
        [this, &suffix]() { return file_selector_->VisitEndsWith(suffix); },
        [&suffix](const std::shared_ptr<GlobalIndexReader>& reader) {
            return reader->VisitEndsWith(suffix);
        });
}

Result<std::shared_ptr<GlobalIndexResult>> SortedFileGlobalIndexReader::VisitContains(
    const Literal& literal) {
    if (literal.IsNull() || literal.GetType() != FieldType::STRING ||
        fallback_scan_max_size_ <= 0) {
        return std::shared_ptr<GlobalIndexResult>(nullptr);
    }
    return VisitFallbackParallel(
        [this, &literal]() { return file_selector_->VisitContains(literal); },
        [&literal](const std::shared_ptr<GlobalIndexReader>& reader) {
            return reader->VisitContains(literal);
        });
}

Result<std::shared_ptr<GlobalIndexResult>> SortedFileGlobalIndexReader::VisitLike(
    const Literal& literal) {
    if (literal.IsNull() || literal.GetType() != FieldType::STRING) {
        return std::shared_ptr<GlobalIndexResult>(nullptr);
    }
    std::optional<OptimizedLike> optimized = LikeOptimization::TryOptimize(literal);
    if (optimized.has_value()) {
        switch (optimized->function->GetType()) {
            case Function::Type::EQUAL:
                return VisitEqual(optimized->literal);
            case Function::Type::STARTS_WITH:
                return VisitStartsWith(optimized->literal);
            case Function::Type::ENDS_WITH:
                return VisitEndsWith(optimized->literal);
            case Function::Type::CONTAINS:
                return VisitContains(optimized->literal);
            default:
                return std::shared_ptr<GlobalIndexResult>(nullptr);
        }
    }
    if (fallback_scan_max_size_ <= 0) {
        return std::shared_ptr<GlobalIndexResult>(nullptr);
    }
    return VisitFallbackParallel([this, &literal]() { return file_selector_->VisitLike(literal); },
                                 [&literal](const std::shared_ptr<GlobalIndexReader>& reader) {
                                     return reader->VisitLike(literal);
                                 });
}

Result<std::shared_ptr<GlobalIndexResult>> SortedFileGlobalIndexReader::VisitParallel(
    SelectAction select_files, ReaderAction visitor) {
    PAIMON_ASSIGN_OR_RAISE(std::vector<GlobalIndexIOMeta> selected_files, select_files());
    return VisitSelectedFiles(selected_files, std::move(visitor));
}

Result<std::shared_ptr<GlobalIndexResult>> SortedFileGlobalIndexReader::VisitFallbackParallel(
    SelectAction select_files, ReaderAction visitor) {
    PAIMON_ASSIGN_OR_RAISE(std::vector<GlobalIndexIOMeta> selected_files, select_files());
    if (selected_files.empty()) {
        return EmptyResult();
    }
    if (!FallbackScanEnabled(selected_files)) {
        return std::shared_ptr<GlobalIndexResult>(nullptr);
    }
    return VisitSelectedFiles(selected_files, std::move(visitor));
}

Result<std::shared_ptr<GlobalIndexResult>> SortedFileGlobalIndexReader::VisitSelectedFiles(
    const std::vector<GlobalIndexIOMeta>& files, ReaderAction visitor) {
    if (files.empty()) {
        return EmptyResult();
    }

    std::vector<std::shared_ptr<GlobalIndexReader>> readers;
    readers.reserve(files.size());
    for (const GlobalIndexIOMeta& meta : files) {
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<GlobalIndexReader> reader, GetOrCreateReader(meta));
        readers.push_back(std::move(reader));
    }

    using ReaderResult = Result<std::shared_ptr<GlobalIndexResult>>;
    std::vector<ReaderResult> results;
    results.reserve(readers.size());
    if (executor_ == nullptr || readers.size() == 1) {
        for (const std::shared_ptr<GlobalIndexReader>& reader : readers) {
            results.push_back(visitor(reader));
        }
    } else {
        std::vector<std::future<ReaderResult>> futures;
        futures.reserve(readers.size());
        // Keep borrowed query arguments alive until all accepted file visits finish.
        ScopeGuard drain([&futures] {
            for (auto& future : futures) {
                if (future.valid()) {
                    future.wait();
                }
            }
        });
        for (const std::shared_ptr<GlobalIndexReader>& reader : readers) {
            futures.push_back(
                Via(executor_.get(), [visitor, reader]() { return visitor(reader); }));
        }
        results = CollectAll(futures);
    }

    std::vector<std::shared_ptr<GlobalIndexResult>> index_results;
    index_results.reserve(results.size());
    for (ReaderResult& result_or_status : results) {
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<GlobalIndexResult> result,
                               std::move(result_or_status));
        if (result == nullptr) {
            continue;
        }
        index_results.push_back(std::move(result));
    }
    return GlobalIndexUtils::UnionResults(index_results);
}

Result<std::shared_ptr<GlobalIndexReader>> SortedFileGlobalIndexReader::GetOrCreateReader(
    const GlobalIndexIOMeta& meta) {
    auto iterator = reader_cache_.find(meta.file_path);
    if (iterator != reader_cache_.end()) {
        return iterator->second;
    }
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<GlobalIndexReader> reader, OpenReader(meta));
    reader_cache_[meta.file_path] = reader;
    return reader;
}

Result<std::shared_ptr<GlobalIndexResult>> SortedFileGlobalIndexReader::Complement(
    const std::vector<std::shared_ptr<GlobalIndexResult>>& excluded_results) const {
    int64_t total_row_count = total_row_count_;
    auto supplier = [total_row_count, excluded_results]() -> Result<RoaringBitmap64> {
        RoaringBitmap64 result;
        result.AddRange(/*min=*/0, /*max=*/total_row_count);
        for (const std::shared_ptr<GlobalIndexResult>& excluded_result : excluded_results) {
            std::shared_ptr<BitmapGlobalIndexResult> bitmap_result =
                std::dynamic_pointer_cast<BitmapGlobalIndexResult>(excluded_result);
            if (bitmap_result == nullptr) {
                return Status::Invalid("SortedFileGlobalIndexReader expects bitmap index results.");
            }
            PAIMON_ASSIGN_OR_RAISE(const RoaringBitmap64* excluded, bitmap_result->GetBitmap());
            result -= *excluded;
        }
        return result;
    };
    bool is_exact = std::all_of(
        excluded_results.begin(), excluded_results.end(),
        [](const std::shared_ptr<GlobalIndexResult>& r) { return r != nullptr && r->IsExact(); });
    return BitmapGlobalIndexResult::Create(std::move(supplier), is_exact);
}

bool SortedFileGlobalIndexReader::FallbackScanEnabled(
    const std::vector<GlobalIndexIOMeta>& files) const {
    if (fallback_scan_max_size_ <= 0) {
        return false;
    }
    int64_t total_size = 0;
    for (const GlobalIndexIOMeta& file : files) {
        if (file.file_size < 0 ||
            file.file_size > std::numeric_limits<int64_t>::max() - total_size) {
            return false;
        }
        total_size += file.file_size;
        if (total_size > fallback_scan_max_size_) {
            return false;
        }
    }
    return true;
}

}  // namespace paimon
