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

#include "paimon/indexer/lumina/lumina_global_index.h"

#include <utility>

#include "arrow/c/bridge.h"
#include "arrow/c/helpers.h"
#include "glog/logging.h"
#include "lumina/api/LuminaBuilder.h"
#include "lumina/api/LuminaSearcher.h"
#include "lumina/core/Constants.h"
#include "lumina/core/Status.h"
#include "lumina/core/Types.h"
#include "paimon/common/global_index/global_index_utils.h"
#include "paimon/common/utils/options_utils.h"
#include "paimon/common/utils/rapidjson_util.h"
#include "paimon/common/utils/string_utils.h"
#include "paimon/global_index/bitmap_scored_global_index_result.h"
#include "paimon/indexer/lumina/lumina_checkpoint_manager.h"
#include "paimon/indexer/lumina/lumina_defs.h"
#include "paimon/indexer/lumina/lumina_file_writer.h"
#include "paimon/indexer/lumina/lumina_index_options.h"
#include "paimon/indexer/lumina/lumina_index_searcher.h"
#include "paimon/indexer/lumina/lumina_utils.h"
namespace paimon::lumina {
#define CHECK_NOT_NULL(pointer, error_msg)     \
    do {                                       \
        if (!(pointer)) {                      \
            return Status::Invalid(error_msg); \
        }                                      \
    } while (0)

namespace {
Status ValidateVectorType(const arrow::DataType& type, uint32_t dimension, const char* operation) {
    if ((type.id() != arrow::Type::LIST && type.id() != arrow::Type::FIXED_SIZE_LIST) ||
        static_cast<const arrow::BaseListType&>(type).value_type()->id() != arrow::Type::FLOAT) {
        return Status::Invalid(
            fmt::format("field type must be list[float] when create {}", operation));
    }
    if (type.id() == arrow::Type::FIXED_SIZE_LIST &&
        static_cast<const arrow::FixedSizeListType&>(type).list_size() !=
            static_cast<int64_t>(dimension)) {
        return Status::Invalid("Vector column dimension differs from Lumina index dimension");
    }
    return Status::OK();
}
}  // namespace

Result<std::shared_ptr<GlobalIndexWriter>> LuminaGlobalIndex::CreateWriter(
    const std::string& field_name, ::ArrowSchema* arrow_schema,
    const std::shared_ptr<GlobalIndexFileWriter>& file_writer,
    const std::shared_ptr<MemoryPool>& pool) const {
    PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(std::shared_ptr<arrow::DataType> arrow_type,
                                      arrow::ImportType(arrow_schema));
    // check data type
    auto struct_type = std::dynamic_pointer_cast<arrow::StructType>(arrow_type);
    CHECK_NOT_NULL(struct_type, "arrow schema must be struct type when create LuminaIndexWriter");
    auto index_field = struct_type->GetFieldByName(field_name);
    CHECK_NOT_NULL(index_field,
                   fmt::format("field {} not exist in arrow schema when create LuminaIndexWriter",
                               field_name));

    // check options
    auto lumina_options =
        OptionsUtils::FetchOptionsWithPrefix(LuminaDefines::kOptionKeyPrefix, options_);
    PAIMON_ASSIGN_OR_RAISE(std::vector<LuminaTagField> tag_fields,
                           LuminaTagUtils::ParseTagSchema(lumina_options));
    PAIMON_RETURN_NOT_OK(LuminaTagUtils::ValidateTagFields(*struct_type, tag_fields));
    PAIMON_ASSIGN_OR_RAISE(uint32_t dimension, LuminaIndexOptions::GetDimension(lumina_options));
    PAIMON_RETURN_NOT_OK(ValidateVectorType(*index_field->type(), dimension, "LuminaIndexWriter"));
    PAIMON_ASSIGN_OR_RAISE(::lumina::api::BuilderOptions builder_options,
                           LuminaIndexOptions::CreateBuilderOptions(lumina_options));
    std::shared_ptr<GlobalIndexCheckpointFileManager> checkpoint_file_manager;
    if (LuminaIndexOptions::IsCheckpointEnabled(lumina_options)) {
        checkpoint_file_manager =
            std::dynamic_pointer_cast<GlobalIndexCheckpointFileManager>(file_writer);
        if (!checkpoint_file_manager || !checkpoint_file_manager->SupportsCheckpoint()) {
            return Status::Invalid("Lumina checkpoint requires a checkpoint-capable file writer");
        }
    }
    auto lumina_pool = std::make_shared<LuminaMemoryPool>(/*track_memory=*/false, pool);
    return std::make_shared<LuminaIndexWriter>(
        field_name, arrow_type, dimension, file_writer, std::move(builder_options),
        ::lumina::api::IOOptions(), lumina_options, std::move(tag_fields), checkpoint_file_manager,
        lumina_pool);
}

Result<LuminaIndexReader::IndexInfo> LuminaIndexReader::GetIndexInfo(
    const GlobalIndexIOMeta& io_meta) {
    auto meta_bytes = io_meta.metadata;
    if (!meta_bytes) {
        return Status::Invalid("Lumina global index must have meta data");
    }
    std::map<std::string, std::string> lumina_write_options;
    PAIMON_RETURN_NOT_OK(RapidJsonUtil::FromJsonString(
        std::string(meta_bytes->data(), meta_bytes->size()), &lumina_write_options));

    return LuminaIndexOptions::GetIndexInfo(lumina_write_options);
}

Result<std::shared_ptr<GlobalIndexReader>> LuminaGlobalIndex::CreateReader(
    ::ArrowSchema* c_arrow_schema, const std::shared_ptr<GlobalIndexFileReader>& file_manager,
    const std::vector<GlobalIndexIOMeta>& files, int64_t /*total_row_count*/,
    const std::optional<std::vector<Range>>& /*row_ranges*/,
    const std::shared_ptr<MemoryPool>& pool) const {
    PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(std::shared_ptr<arrow::Schema> arrow_schema,
                                      arrow::ImportSchema(c_arrow_schema));
    if (files.size() != 1) {
        return Status::Invalid("lumina index only has one index file per shard");
    }
    const auto& io_meta = files[0];
    // check data type
    if (arrow_schema->num_fields() != 1) {
        return Status::Invalid("LuminaGlobalIndex now only support one field");
    }
    auto index_field = arrow_schema->field(0);

    // get index info from meta
    PAIMON_ASSIGN_OR_RAISE(LuminaIndexReader::IndexInfo index_info,
                           LuminaIndexReader::GetIndexInfo(io_meta));
    PAIMON_RETURN_NOT_OK(
        ValidateVectorType(*index_field->type(), index_info.dimension, "LuminaIndexReader"));

    auto lumina_pool = std::make_shared<LuminaMemoryPool>(/*track_memory=*/false, pool);
    auto lumina_options =
        OptionsUtils::FetchOptionsWithPrefix(LuminaDefines::kOptionKeyPrefix, options_);
    // get input stream and open index
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<InputStream> in,
                           file_manager->GetInputStream(io_meta.file_path));
    PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<LuminaIndexSearcher> searcher,
                           LuminaIndexSearcher::Open(lumina_options, index_info, in, lumina_pool));
    return std::make_shared<LuminaIndexReader>(std::move(searcher));
}

Result<std::optional<std::vector<std::string>>> LuminaGlobalIndex::GetExtraFieldNames() const {
    auto lumina_options =
        OptionsUtils::FetchOptionsWithPrefix(LuminaDefines::kOptionKeyPrefix, options_);
    return LuminaTagUtils::GetExtraFieldNames(lumina_options);
}

LuminaIndexWriter::LuminaIndexWriter(
    const std::string& field_name, const std::shared_ptr<arrow::DataType>& arrow_type,
    uint32_t dimension, const std::shared_ptr<GlobalIndexFileWriter>& file_manager,
    ::lumina::api::BuilderOptions&& builder_options, ::lumina::api::IOOptions&& io_options,
    const std::map<std::string, std::string>& lumina_options,
    std::vector<LuminaTagField>&& tag_fields,
    const std::shared_ptr<GlobalIndexCheckpointFileManager>& checkpoint_file_manager,
    const std::shared_ptr<LuminaMemoryPool>& pool)
    : pool_(pool),
      field_name_(field_name),
      arrow_type_(arrow_type),
      dimension_(dimension),
      file_manager_(file_manager),
      builder_options_(std::move(builder_options)),
      io_options_(std::move(io_options)),
      lumina_options_(lumina_options),
      tag_fields_(std::move(tag_fields)),
      checkpoint_file_manager_(checkpoint_file_manager) {}

Status LuminaIndexWriter::AddBatch(::ArrowArray* arrow_array,
                                   std::vector<int64_t>&& relative_row_ids) {
    PAIMON_RETURN_NOT_OK(
        GlobalIndexUtils::CheckRelativeRowIds(arrow_array, relative_row_ids, std::nullopt));
    PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(std::shared_ptr<arrow::Array> array,
                                      arrow::ImportArray(arrow_array, arrow_type_));
    for (int64_t id : relative_row_ids) {
        if (id < 0) {
            return Status::Invalid("negative Lumina vector ID");
        }
    }
    if (array->null_count() != 0) {
        return Status::Invalid("arrow_array in LuminaIndexWriter is invalid, must not null");
    }
    auto struct_array = std::dynamic_pointer_cast<arrow::StructArray>(array);
    CHECK_NOT_NULL(struct_array, "invalid input array in LuminaIndexWriter, must be struct array");
    auto field_array = struct_array->GetFieldByName(field_name_);
    CHECK_NOT_NULL(
        field_array,
        fmt::format("invalid input array in LuminaIndexWriter, field {} not in input array",
                    field_name_));
    PAIMON_RETURN_NOT_OK(accumulator_.AddBatch(struct_array, field_array, dimension_, tag_fields_,
                                               relative_row_ids));

    count_ += array->length();
    return Status::OK();
}

Result<std::vector<GlobalIndexIOMeta>> LuminaIndexWriter::Finish() {
    if (accumulator_.IndexedCount() == 0) {
        return std::vector<GlobalIndexIOMeta>();
    }

    bool had_checkpoint = false;
    if (checkpoint_file_manager_) {
        PAIMON_ASSIGN_OR_RAISE(had_checkpoint, checkpoint_file_manager_->CheckpointExists());
    }

    auto build_index = [&]() -> Result<std::unique_ptr<LuminaIndexBuildContext>> {
        std::unique_ptr<::lumina::extensions::experimental::CkptManager> checkpoint_manager;
        if (checkpoint_file_manager_) {
            checkpoint_manager =
                std::make_unique<LuminaCheckpointManager>(checkpoint_file_manager_);
        }
        return accumulator_.Build(builder_options_, dimension_, !tag_fields_.empty(),
                                  std::move(checkpoint_manager), pool_.get());
    };

    Result<std::unique_ptr<LuminaIndexBuildContext>> build_result = build_index();
    if (!build_result.ok() && had_checkpoint) {
        LOG(WARNING) << "Failed to build Lumina index with checkpoint, discard it and rebuild "
                        "from scratch: "
                     << build_result.status().ToString();
        PAIMON_RETURN_NOT_OK(checkpoint_file_manager_->DeleteCheckpoint());
        build_result = build_index();
    }
    if (!build_result.ok()) {
        return build_result.status();
    }
    std::unique_ptr<LuminaIndexBuildContext> build_context = std::move(build_result).value();

    // dump index
    PAIMON_ASSIGN_OR_RAISE(std::string index_file_path,
                           file_manager_->NewPath(LuminaDefines::kIdentifier));
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<OutputStream> out,
                           file_manager_->NewOutputStream(index_file_path));
    auto file_writer = std::make_unique<LuminaFileWriter>(out);
    PAIMON_RETURN_NOT_OK_FROM_LUMINA(
        build_context->builder.Dump(std::move(file_writer), io_options_));
    // prepare GlobalIndexIOMeta
    PAIMON_ASSIGN_OR_RAISE(int64_t file_size, file_manager_->GetFileSize(index_file_path));
    std::string options_json;
    PAIMON_RETURN_NOT_OK(RapidJsonUtil::ToJsonString(lumina_options_, &options_json));
    auto meta_bytes = std::make_shared<Bytes>(options_json, pool_->GetPaimonPool().get());
    GlobalIndexIOMeta meta(index_file_path, file_size,
                           /*row_count=*/count_,
                           /*metadata=*/meta_bytes);
    if (checkpoint_file_manager_) {
        Status status = checkpoint_file_manager_->DeleteCheckpoint();
        if (!status.ok()) {
            LOG(WARNING) << "Failed to delete Lumina checkpoints after successful build: "
                         << status.ToString();
        }
    }
    return std::vector<GlobalIndexIOMeta>({meta});
}

LuminaIndexReader::LuminaIndexReader(std::unique_ptr<LuminaIndexSearcher>&& searcher)
    : searcher_(std::move(searcher)) {}

Result<std::shared_ptr<ScoredGlobalIndexResult>> LuminaIndexReader::VisitVectorSearch(
    const std::shared_ptr<VectorSearch>& vector_search) {
    PAIMON_ASSIGN_OR_RAISE(::lumina::api::LuminaSearcher::SearchResult search_result,
                           searcher_->Search(vector_search));

    // prepare BitmapScoredGlobalIndexResult
    std::map<int64_t, float> id_to_score;
    for (const auto& [id, score] : search_result.topk) {
        id_to_score[id] = score;
    }

    RoaringBitmap64 bitmap;
    std::vector<float> scores;
    scores.reserve(id_to_score.size());
    for (const auto& [id, score] : id_to_score) {
        bitmap.Add(id);
        scores.push_back(score);
    }
    return std::make_shared<BitmapScoredGlobalIndexResult>(std::move(bitmap), std::move(scores));
}

}  // namespace paimon::lumina
