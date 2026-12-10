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

#include "paimon/core/io/file_index_evaluator.h"

#include <cassert>
#include <cstdint>
#include <optional>
#include <set>
#include <string>
#include <utility>
#include <vector>

#include "arrow/c/bridge.h"
#include "arrow/type.h"
#include "fmt/format.h"
#include "fmt/ranges.h"
#include "paimon/cache/cache.h"
#include "paimon/common/index/index_reader_utils.h"
#include "paimon/common/index/index_result_utils.h"
#include "paimon/common/predicate/full_text_match_predicate.h"
#include "paimon/common/utils/arrow/status_utils.h"
#include "paimon/common/utils/string_utils.h"
#include "paimon/core/io/data_file_meta.h"
#include "paimon/core/io/data_file_path_factory.h"
#include "paimon/file_index/file_index_format.h"
#include "paimon/file_index/file_index_reader.h"
#include "paimon/file_index/file_index_result.h"
#include "paimon/io/byte_array_input_stream.h"
#include "paimon/predicate/compound_predicate.h"
#include "paimon/predicate/full_text_match.h"
#include "paimon/predicate/full_text_search.h"
#include "paimon/predicate/function.h"
#include "paimon/predicate/leaf_predicate.h"
#include "paimon/predicate/predicate.h"
#include "paimon/predicate/predicate_utils.h"
#include "paimon/predicate/vector_search.h"
#include "paimon/status.h"
#include "paimon/utils/roaring_bitmap32.h"
#include "paimon/utils/roaring_bitmap64.h"

namespace paimon {
class MemoryPool;
enum class FieldType;

namespace {
std::string SearchTypeToString(const FileIndexReader::SearchType& search_type) {
    switch (search_type) {
        case FileIndexReader::SearchType::FULL_TEXT_MATCH:
            return "FULL_TEXT_MATCH";
        case FileIndexReader::SearchType::FULL_TEXT_SEARCH:
            return "FULL_TEXT_SEARCH";
        case FileIndexReader::SearchType::VECTOR_SEARCH:
            return "VECTOR_SEARCH";
        default:
            return "UNKNOWN";
    }
}
}  // namespace

FileIndexEvaluator::FileIndexEvaluator(std::shared_ptr<arrow::Schema> data_schema,
                                       std::shared_ptr<DataFileMeta> file_meta,
                                       std::unique_ptr<FileIndexFormat::Reader> format_reader,
                                       std::shared_ptr<Cache> cache, std::string uri)
    : data_schema_(std::move(data_schema)),
      file_meta_(std::move(file_meta)),
      format_reader_(std::move(format_reader)),
      cache_(std::move(cache)),
      uri_(std::move(uri)) {}

Result<std::unique_ptr<FileIndexEvaluator>> FileIndexEvaluator::Create(
    const std::shared_ptr<arrow::Schema>& data_schema,
    const std::map<std::string, std::string>& options,
    const std::shared_ptr<DataFilePathFactory>& path_factory,
    const std::shared_ptr<DataFileMeta>& file_meta, const std::shared_ptr<FileSystem>& file_system,
    const std::shared_ptr<Cache>& cache, const std::shared_ptr<MemoryPool>& pool) {
    std::shared_ptr<InputStream> input_stream;
    std::unique_ptr<FileIndexFormat::Reader> format_reader;
    if (file_meta->row_count >= 0 && file_meta->row_count <= RoaringBitmap32::MAX_VALUE) {
        PAIMON_ASSIGN_OR_RAISE(input_stream,
                               ExtractIndexInputStream(path_factory, file_meta, file_system));
        if (input_stream) {
            PAIMON_ASSIGN_OR_RAISE(format_reader,
                                   FileIndexFormat::CreateReader(input_stream, pool, options));
        }
    }
    std::string uri;
    if (cache && input_stream) {
        auto result = input_stream->GetUri();
        if (result.ok()) {
            uri = std::move(result).value();
        }
    }
    return std::unique_ptr<FileIndexEvaluator>(new FileIndexEvaluator(
        data_schema, file_meta, std::move(format_reader), cache, std::move(uri)));
}

Result<std::vector<std::shared_ptr<FileIndexReader>>> FileIndexEvaluator::GetReaders(
    const std::string& field_name) {
    auto iter = field_readers_.find(field_name);
    if (iter != field_readers_.end()) {
        return iter->second;
    }
    std::shared_ptr<arrow::Field> field = data_schema_->GetFieldByName(field_name);
    if (!field) {
        return Status::Invalid(fmt::format("field '{}' does not exist in data schema", field_name));
    }
    std::vector<std::shared_ptr<FileIndexReader>> readers;
    if (format_reader_) {
        ::ArrowSchema c_schema;
        PAIMON_RETURN_NOT_OK_FROM_ARROW(
            arrow::ExportSchema(*arrow::schema({std::move(field)}), &c_schema));
        PAIMON_ASSIGN_OR_RAISE(readers, format_reader_->ReadColumnIndex(field_name, &c_schema));
    }
    field_readers_.emplace(field_name, readers);
    return readers;
}

Result<std::shared_ptr<FileIndexReader>> FileIndexEvaluator::GetSearchReader(
    const std::string& field_name, FileIndexReader::SearchType search_type) {
    if (!data_schema_->GetFieldByName(field_name)) {
        return Status::Invalid(
            fmt::format("Search field '{}' does not exist in data schema", field_name));
    }
    if (!format_reader_) {
        return Status::Invalid(fmt::format("Data file '{}' has no File Index for search field '{}'",
                                           file_meta_->file_name, field_name));
    }
    auto unsupported = [&]() {
        return Status::NotImplemented(
            fmt::format("No File Index reader supports {} for field '{}' in data file '{}'",
                        SearchTypeToString(search_type), field_name, file_meta_->file_name));
    };
    std::vector<std::string> index_types;
    if (cache_ && !uri_.empty() && search_type == FileIndexReader::SearchType::VECTOR_SEARCH) {
        index_types = format_reader_->GetIndexTypes(field_name);
    }
    // Multiple index types must go through the normal reader selection and validation.
    if (index_types.size() == 1) {
        auto key = CacheKey::ForIndexReader(uri_, field_name, index_types.front());
        // An error from the supplier prevents insertion, including a null cache entry.
        auto value = cache_->Get(
            key, [](const std::shared_ptr<CacheKey>&) -> Result<std::shared_ptr<CacheValue>> {
                return Status::NotExist("Vector index reader is not cached");
            });
        if (!value.ok() && !value.status().IsNotExist()) {
            return value.status();
        }
        if (value.ok() && value.value()) {
            auto reader = CacheValue::Get<FileIndexReader>(value.value());
            if (!reader) {
                return Status::Invalid("Vector index reader cache returned an invalid value");
            }
            if (!reader->SupportsSearch(search_type)) {
                return unsupported();
            }
            return reader;
        }
    }
    PAIMON_ASSIGN_OR_RAISE(std::vector<std::shared_ptr<FileIndexReader>> readers,
                           GetReaders(field_name));
    return IndexReaderUtils::GetSearchReader(
        readers, search_type,
        fmt::format("Multiple File Index readers support {} for field '{}' in data file '{}'",
                    SearchTypeToString(search_type), field_name, file_meta_->file_name),
        fmt::format("No File Index reader supports {} for field '{}' in data file '{}'",
                    SearchTypeToString(search_type), field_name, file_meta_->file_name));
}

Result<std::shared_ptr<FileIndexResult>> FileIndexEvaluator::QueryLeaf(
    const std::shared_ptr<LeafPredicate>& predicate, bool needs_scores,
    const RoaringBitmap32* candidates) {
    if (predicate->GetFunction().GetType() == Function::Type::FULL_TEXT_MATCH) {
        PAIMON_ASSIGN_OR_RAISE(
            std::shared_ptr<FileIndexReader> reader,
            GetSearchReader(predicate->FieldName(), FileIndexReader::SearchType::FULL_TEXT_MATCH));
        auto full_text = std::dynamic_pointer_cast<FullTextMatchPredicate>(predicate);
        if (!full_text) {
            return Status::Invalid("FullTextMatch requires a full-text match predicate");
        }
        auto match = full_text->GetFullTextMatch();
        if (candidates) {
            return IndexReaderUtils::VisitFullTextMatch(reader, match, *candidates, needs_scores);
        }
        return reader->VisitFullTextMatch(match, needs_scores);
    }
    if (candidates && candidates->IsEmpty()) {
        return FileIndexResult::Skip();
    }
    PAIMON_ASSIGN_OR_RAISE(std::vector<std::shared_ptr<FileIndexReader>> readers,
                           GetReaders(predicate->FieldName()));
    return IndexReaderUtils::EvaluateScalar<RoaringBitmap32>(readers, predicate, candidates);
}

Result<FileIndexWindowResult> FileIndexEvaluator::QueryLeafWindow(
    const std::shared_ptr<LeafPredicate>& predicate, bool needs_scores,
    const RoaringBitmap32* candidates, uint64_t start, uint64_t end) {
    if (start >= end || end > static_cast<uint64_t>(file_meta_->row_count)) {
        return Status::Invalid(fmt::format("Invalid file index window bounds [{}, {})", start, end));
    }
    bool full_text = predicate->GetFunction().GetType() == Function::Type::FULL_TEXT_MATCH;
    std::vector<std::shared_ptr<FileIndexReader>> readers;
    if (full_text) {
        PAIMON_ASSIGN_OR_RAISE(
            std::shared_ptr<FileIndexReader> reader,
            GetSearchReader(predicate->FieldName(), FileIndexReader::SearchType::FULL_TEXT_MATCH));
        readers.push_back(std::move(reader));
    } else {
        PAIMON_ASSIGN_OR_RAISE(readers, GetReaders(predicate->FieldName()));
    }
    std::optional<FileIndexWindowResult> combined;
    for (const auto& reader : readers) {
        auto attempt = reader->EvaluateWindow(predicate, candidates, start, end, needs_scores);
        if (!attempt.ok() && attempt.status().IsNotImplemented()) {
            continue;
        }
        PAIMON_ASSIGN_OR_RAISE(FileIndexWindowResult current, std::move(attempt));
        if (!current.result) {
            return Status::Invalid("File index window returned a null result");
        }
        if (current.next_start &&
            (*current.next_start < end ||
             *current.next_start >= static_cast<uint64_t>(file_meta_->row_count))) {
            return Status::Invalid("File index window returned an invalid next_start");
        }
        std::optional<RoaringBitmap32> rows;
        if (full_text) {
            if (needs_scores && !std::dynamic_pointer_cast<ScoredFileIndexResult>(current.result)) {
                return Status::Invalid("Full-text index did not return requested scores");
            }
            PAIMON_ASSIGN_OR_RAISE(rows, IndexResultUtils::GetRows(current.result));
            if (!rows) {
                return Status::Invalid("Full-text index did not return row positions");
            }
        } else {
            PAIMON_ASSIGN_OR_RAISE(rows, IndexResultUtils::GetUnscoredRows(current.result));
        }
        if (rows) {
            RoaringBitmap32 allowed;
            allowed.AddRange(static_cast<int32_t>(start), static_cast<int32_t>(end));
            if (candidates) {
                allowed &= *candidates;
            }
            if (!RoaringBitmap32::AndNot(*rows, allowed).IsEmpty()) {
                return Status::Invalid("File index window returned rows outside its candidates");
            }
        }
        if (full_text || current.result->IsExact()) {
            return current;
        }
        if (!combined) {
            combined = std::move(current);
        } else {
            // Scalar indexes do not omit matches; intersect their inexact candidates as in
            // EvaluateScalar. Keep the first next_start: all readers evaluate the same predicate
            // and report the same next actual match (or exhaustion).
            PAIMON_ASSIGN_OR_RAISE(combined->result, combined->result->And(current.result));
        }
    }
    if (combined) {
        return std::move(*combined);
    }
    RoaringBitmap32 window_rows;
    window_rows.AddRange(static_cast<int32_t>(start), static_cast<int32_t>(end));
    if (candidates) {
        window_rows &= *candidates;
    }
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<FileIndexResult> result,
                           QueryLeaf(predicate, needs_scores, &window_rows));
    return FileIndexWindowResult{std::move(result), end};
}

Result<std::optional<double>> FileIndexEvaluator::EstimateSelectivity(
    const std::shared_ptr<LeafPredicate>& predicate) {
    if (predicate->GetFunction().GetType() == Function::Type::FULL_TEXT_MATCH) {
        PAIMON_ASSIGN_OR_RAISE(
            std::shared_ptr<FileIndexReader> reader,
            GetSearchReader(predicate->FieldName(), FileIndexReader::SearchType::FULL_TEXT_MATCH));
        return reader->EstimateSelectivity(predicate);
    }
    PAIMON_ASSIGN_OR_RAISE(std::vector<std::shared_ptr<FileIndexReader>> readers,
                           GetReaders(predicate->FieldName()));
    return IndexReaderUtils::EstimateSelectivity(predicate, readers);
}

Result<std::shared_ptr<ScoredFileIndexResult>> FileIndexEvaluator::SearchVector(
    const std::shared_ptr<VectorSearch>& search) {
    PAIMON_ASSIGN_OR_RAISE(
        std::shared_ptr<FileIndexReader> reader,
        GetSearchReader(search->field_name, FileIndexReader::SearchType::VECTOR_SEARCH));
    return reader->VisitVectorSearch(search);
}

Result<std::shared_ptr<ScoredFileIndexResult>> FileIndexEvaluator::SearchFullText(
    const std::shared_ptr<FullTextSearch>& search) {
    PAIMON_ASSIGN_OR_RAISE(
        std::shared_ptr<FileIndexReader> reader,
        GetSearchReader(search->field_name, FileIndexReader::SearchType::FULL_TEXT_SEARCH));
    return reader->VisitFullTextSearch(search);
}

Result<std::shared_ptr<FileIndexResult>> FileIndexEvaluator::Evaluate(
    const std::shared_ptr<Predicate>& predicate) {
    if (!predicate || file_meta_->row_count < 0 ||
        file_meta_->row_count > RoaringBitmap32::MAX_VALUE || !format_reader_) {
        return FileIndexResult::Remain();
    }
    // Load every referenced field before short-circuiting, so missing fields and invalid indexes
    // are reported even when an earlier branch already excludes the file.
    std::set<std::string> required_field_names;
    PAIMON_RETURN_NOT_OK(PredicateUtils::GetAllNames(predicate, &required_field_names));
    for (const auto& field_name : required_field_names) {
        PAIMON_RETURN_NOT_OK(GetReaders(field_name));
    }
    return EvaluatePredicate(predicate, /*candidates=*/nullptr);
}

Result<std::shared_ptr<InputStream>> FileIndexEvaluator::ExtractIndexInputStream(
    const std::shared_ptr<DataFilePathFactory>& data_file_path_factory,
    const std::shared_ptr<DataFileMeta>& file_meta,
    const std::shared_ptr<FileSystem>& file_system) {
    const auto& embedded_index = file_meta->embedded_index;
    if (embedded_index != nullptr) {
        // inline index
        return std::make_shared<ByteArrayInputStream>(embedded_index->data(),
                                                      embedded_index->size());
    }
    if (!data_file_path_factory || !file_system) {
        return Status::Invalid(
            "read process for FileIndexEvaluator must have data_file_path_factory and file_system");
    }
    // get input stream from file
    std::vector<std::string> index_files;
    for (const auto& extra_file : file_meta->extra_files) {
        if (extra_file) {
            if (StringUtils::EndsWith(extra_file.value(), DataFilePathFactory::INDEX_PATH_SUFFIX)) {
                index_files.emplace_back(extra_file.value());
            }
        }
    }
    if (!index_files.empty()) {
        if (index_files.size() > 1) {
            return Status::Invalid(
                fmt::format("Found more than one index file for one data file: {}",
                            fmt::join(index_files, ", ")));
        }
        std::string file_index_path =
            data_file_path_factory->ToAlignedPath(index_files[0], file_meta);
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<InputStream> input_stream,
                               file_system->Open(file_index_path));
        return input_stream;
    }
    // no index
    return std::shared_ptr<InputStream>();
}

Result<std::shared_ptr<FileIndexResult>> FileIndexEvaluator::EvaluatePredicate(
    const std::shared_ptr<Predicate>& predicate, const RoaringBitmap32* candidates) {
    if (auto compound = std::dynamic_pointer_cast<CompoundPredicate>(predicate)) {
        return EvaluateCompoundPredicate(compound, candidates);
    }
    if (auto leaf = std::dynamic_pointer_cast<LeafPredicate>(predicate)) {
        return QueryLeaf(leaf, /*needs_scores=*/false, candidates);
    }
    return Status::Invalid(fmt::format(
        "cannot cast predicate {} to CompoundPredicate or LeafPredicate", predicate->ToString()));
}

Result<std::shared_ptr<FileIndexResult>> FileIndexEvaluator::EvaluateCompoundPredicate(
    const std::shared_ptr<CompoundPredicate>& compound_predicate,
    const RoaringBitmap32* candidates) {
    const Function::Type type = compound_predicate->GetFunction().GetType();
    if (type != Function::Type::AND && type != Function::Type::OR) {
        return Status::Invalid("CompoundPredicate only support And/Or function");
    }
    std::shared_ptr<FileIndexResult> result;
    for (const auto& child : compound_predicate->Children()) {
        const RoaringBitmap32* eligible = candidates;
        if (type == Function::Type::AND) {
            if (auto bitmap = std::dynamic_pointer_cast<BitmapIndexResult>(result)) {
                PAIMON_ASSIGN_OR_RAISE(eligible, bitmap->GetBitmap());
            }
        }
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<FileIndexResult> child_result,
                               EvaluatePredicate(child, eligible));
        if (!result) {
            result = std::move(child_result);
        } else {
            PAIMON_ASSIGN_OR_RAISE(result, type == Function::Type::AND ? result->And(child_result)
                                                                       : result->Or(child_result));
        }
        if (type == Function::Type::AND) {
            PAIMON_ASSIGN_OR_RAISE(bool is_remain, result->IsRemain());
            if (!is_remain) {
                return result;
            }
        }
    }
    assert(result);
    return result;
}

}  // namespace paimon
