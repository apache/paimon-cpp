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

#include "paimon/indexer/lumina/lumina_file_index.h"

#include <cstring>
#include <map>
#include <numeric>
#include <utility>

#include "arrow/array/concatenate.h"
#include "arrow/c/bridge.h"
#include "fmt/format.h"
#include "lumina/api/LuminaBuilder.h"
#include "lumina/core/Types.h"
#include "paimon/common/file_index/empty/empty_file_index_reader.h"
#include "paimon/common/io/byte_array_output_stream.h"
#include "paimon/common/io/memory_segment_output_stream.h"
#include "paimon/common/io/offset_input_stream.h"
#include "paimon/common/utils/arrow/mem_utils.h"
#include "paimon/common/utils/arrow/status_utils.h"
#include "paimon/file_index/file_index_result.h"
#include "paimon/indexer/lumina/lumina_file_writer.h"
#include "paimon/indexer/lumina/lumina_utils.h"
#include "paimon/memory/bytes.h"
#include "paimon/status.h"

namespace paimon::lumina {
namespace {

Result<std::shared_ptr<arrow::Schema>> ImportVectorSchema(::ArrowSchema* c_schema,
                                                          const std::string& owner) {
    PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(std::shared_ptr<arrow::Schema> schema,
                                      arrow::ImportSchema(c_schema));
    if (schema->num_fields() == 0) {
        return Status::Invalid(fmt::format("{} requires at least one field", owner));
    }
    std::shared_ptr<arrow::ListType> list_type =
        std::dynamic_pointer_cast<arrow::ListType>(schema->field(0)->type());
    if (!list_type || list_type->value_type()->id() != arrow::Type::FLOAT) {
        return Status::Invalid(fmt::format("{} field type must be list[float]", owner));
    }
    return schema;
}

}  // namespace

std::shared_ptr<FileIndexReader> LuminaFileIndexer::CreateEmptyReader() const {
    return std::make_shared<EmptyFileIndexReader>(
        std::vector<FileIndexReader::SearchType>{FileIndexReader::SearchType::VECTOR_SEARCH});
}

LuminaFileIndexWriter::LuminaFileIndexWriter(std::string field_name,
                                             std::shared_ptr<arrow::DataType> arrow_type,
                                             const LuminaIndexInfo& index_info,
                                             ::lumina::api::BuilderOptions&& builder_options,
                                             std::vector<LuminaTagField>&& tag_fields,
                                             std::shared_ptr<LuminaMemoryPool> pool)
    : field_name_(std::move(field_name)),
      arrow_type_(std::move(arrow_type)),
      index_info_(index_info),
      builder_options_(std::move(builder_options)),
      tag_fields_(std::move(tag_fields)),
      pool_(std::move(pool)),
      arrow_pool_(GetArrowPool(pool_->GetPaimonPool())) {}

Status LuminaFileIndexWriter::AddBatch(::ArrowArray* batch) {
    if (serialized_) {
        return Status::Invalid("Cannot add data after serializing a Lumina File Index");
    }
    if (!batch || !batch->release) {
        return Status::Invalid("Lumina File Index batch cannot be null or released");
    }
    if (batch->length < 0 ||
        row_count_ > static_cast<int64_t>(RoaringBitmap32::MAX_VALUE) - batch->length) {
        return Status::Invalid("Lumina File Index row count exceeds the bitmap32 limit");
    }
    PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(std::shared_ptr<arrow::Array> array,
                                      arrow::ImportArray(batch, arrow_type_));
    if (array->null_count() != 0) {
        return Status::Invalid("Lumina File Index struct array must not contain null rows");
    }
    std::shared_ptr<arrow::StructArray> struct_array =
        std::dynamic_pointer_cast<arrow::StructArray>(array);
    if (!struct_array) {
        return Status::Invalid("Lumina File Index input must be a struct array");
    }
    std::shared_ptr<arrow::ListArray> vectors =
        std::dynamic_pointer_cast<arrow::ListArray>(struct_array->GetFieldByName(field_name_));
    if (!vectors) {
        return Status::Invalid("Lumina File Index field must be a list array");
    }
    if (vectors->null_count() == vectors->length()) {
        row_count_ += array->length();
        return Status::OK();
    }

    // An imported vector slice can keep the entire input batch alive. Copy only the
    // vector column so the other columns' buffers can be released after AddBatch().
    PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(std::shared_ptr<arrow::Array> copied_vectors,
                                      arrow::Concatenate({vectors}, arrow_pool_.get()));
    std::vector<int64_t> relative_row_ids(array->length());
    std::iota(relative_row_ids.begin(), relative_row_ids.end(), row_count_);
    PAIMON_RETURN_NOT_OK(accumulator_.AddBatch(struct_array, copied_vectors, index_info_.dimension,
                                               tag_fields_, relative_row_ids));
    row_count_ += array->length();
    return Status::OK();
}

Result<PAIMON_UNIQUE_PTR<Bytes>> LuminaFileIndexWriter::SerializedBytes() const {
    auto segment_output = std::make_unique<MemorySegmentOutputStream>(
        MemorySegmentOutputStream::DEFAULT_SEGMENT_SIZE, pool_->GetPaimonPool());
    auto output = std::make_shared<ByteArrayOutputStream>(std::move(segment_output));
    PAIMON_ASSIGN_OR_RAISE(bool written, WriteTo(output.get()));
    if (!written) {
        return PAIMON_UNIQUE_PTR<Bytes>();
    }
    return output->Finish(pool_->GetPaimonPool().get());
}

Result<bool> LuminaFileIndexWriter::WriteTo(OutputStream* output) const {
    if (!output) {
        return Status::Invalid("Lumina File Index output stream cannot be null");
    }
    if (serialized_) {
        return Status::Invalid("Lumina File Index has already been serialized");
    }
    serialized_ = true;
    if (accumulator_.IndexedCount() == 0) {
        return false;
    }
    std::unique_ptr<::lumina::extensions::experimental::CkptManager> checkpoint_manager;
    PAIMON_ASSIGN_OR_RAISE(
        std::unique_ptr<LuminaIndexBuildContext> build_context,
        accumulator_.Build(builder_options_, index_info_.dimension, !tag_fields_.empty(),
                           std::move(checkpoint_manager), pool_.get()));

    // Dump completes synchronously; ownership of the supplied payload stream stays with the caller.
    std::shared_ptr<OutputStream> borrowed_output(output, [](OutputStream*) {});
    auto file_writer = std::make_unique<LuminaFileWriter>(borrowed_output);
    PAIMON_RETURN_NOT_OK_FROM_LUMINA(
        build_context->builder.Dump(std::move(file_writer), ::lumina::api::IOOptions()));
    return true;
}

LuminaFileIndexReader::LuminaFileIndexReader(std::unique_ptr<LuminaIndexSearcher>&& searcher)
    : searcher_(std::move(searcher)) {}

Result<std::shared_ptr<ScoredFileIndexResult>> LuminaFileIndexReader::VisitVectorSearch(
    const std::shared_ptr<VectorSearch>& vector_search) {
    PAIMON_ASSIGN_OR_RAISE(::lumina::api::LuminaSearcher::SearchResult search_result,
                           searcher_->Search(vector_search));

    std::map<int32_t, float> rows_with_scores;
    for (const auto& [row_id, score] : search_result.topk) {
        if (row_id < 0 || row_id > RoaringBitmap32::MAX_VALUE) {
            return Status::Invalid(
                fmt::format("Lumina returned out-of-range file row id {}", row_id));
        }
        if (!rows_with_scores.emplace(static_cast<int32_t>(row_id), score).second) {
            return Status::Invalid(fmt::format("Lumina returned duplicate file row id {}", row_id));
        }
    }
    RoaringBitmap32 row_positions;
    std::vector<float> scores;
    scores.reserve(rows_with_scores.size());
    for (const auto& [row_id, score] : rows_with_scores) {
        row_positions.Add(row_id);
        scores.push_back(score);
    }
    return ScoredFileIndexResult::Create(std::move(row_positions), std::move(scores),
                                         /*is_exact=*/true);
}

Result<std::optional<std::vector<std::string>>> LuminaFileIndexer::GetExtraFieldNames() const {
    return LuminaTagUtils::GetExtraFieldNames(options_);
}

Result<std::shared_ptr<FileIndexWriter>> LuminaFileIndexer::CreateWriter(
    ::ArrowSchema* c_schema, const std::shared_ptr<MemoryPool>& pool) const {
    if (!pool) {
        return Status::Invalid("Lumina File Index memory pool cannot be null");
    }
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::Schema> schema,
                           ImportVectorSchema(c_schema, "Lumina File Index writer"));
    PAIMON_ASSIGN_OR_RAISE(LuminaIndexInfo index_info, LuminaIndexOptions::GetIndexInfo(options_));
    PAIMON_ASSIGN_OR_RAISE(std::vector<LuminaTagField> tag_fields,
                           LuminaTagUtils::ParseTagSchema(options_));
    std::shared_ptr<arrow::StructType> struct_type =
        std::dynamic_pointer_cast<arrow::StructType>(arrow::struct_(schema->fields()));
    PAIMON_RETURN_NOT_OK(LuminaTagUtils::ValidateTagFields(*struct_type, tag_fields));
    PAIMON_ASSIGN_OR_RAISE(::lumina::api::BuilderOptions builder_options,
                           LuminaIndexOptions::CreateBuilderOptions(options_));
    auto lumina_pool = std::make_shared<LuminaMemoryPool>(/*track_memory=*/false, pool);
    return std::make_shared<LuminaFileIndexWriter>(schema->field(0)->name(), std::move(struct_type),
                                                   index_info, std::move(builder_options),
                                                   std::move(tag_fields), std::move(lumina_pool));
}

Result<std::shared_ptr<FileIndexReader>> LuminaFileIndexer::CreateReader(
    ::ArrowSchema* c_schema, int64_t start, int64_t length,
    const std::shared_ptr<InputStream>& input_stream,
    const std::shared_ptr<MemoryPool>& pool) const {
    if (!input_stream || !pool) {
        return Status::Invalid("Lumina File Index reader requires input stream and memory pool");
    }
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::Schema> schema,
                           ImportVectorSchema(c_schema, "Lumina File Index reader"));
    (void)schema;
    PAIMON_ASSIGN_OR_RAISE(LuminaIndexInfo index_info, LuminaIndexOptions::GetIndexInfo(options_));
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<OffsetInputStream> artifact_input,
                           OffsetInputStream::Create(input_stream, length, start));
    auto lumina_pool = std::make_shared<LuminaMemoryPool>(/*track_memory=*/false, pool);
    PAIMON_ASSIGN_OR_RAISE(
        std::unique_ptr<LuminaIndexSearcher> searcher,
        LuminaIndexSearcher::Open(options_, index_info, artifact_input, lumina_pool));
    return std::make_shared<LuminaFileIndexReader>(std::move(searcher));
}

}  // namespace paimon::lumina
