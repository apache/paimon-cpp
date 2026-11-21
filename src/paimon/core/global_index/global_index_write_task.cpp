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

#include "paimon/global_index/global_index_write_task.h"

#include <limits>
#include <set>
#include <utility>

#include "arrow/array/array_nested.h"
#include "arrow/c/bridge.h"
#include "arrow/c/helpers.h"
#include "arrow/type.h"
#include "paimon/common/table/special_fields.h"
#include "paimon/common/types/data_field.h"
#include "paimon/common/utils/arrow/mem_utils.h"
#include "paimon/common/utils/arrow/status_utils.h"
#include "paimon/common/utils/checked_cast.h"
#include "paimon/common/utils/path_util.h"
#include "paimon/common/utils/scope_guard.h"
#include "paimon/core/casting/casting_utils.h"
#include "paimon/core/core_options.h"
#include "paimon/core/global_index/centroid_index_meta.h"
#include "paimon/core/global_index/global_index_file_manager.h"
#include "paimon/core/index/data_evolution_index_source_meta.h"
#include "paimon/core/index/index_checkpoint_path_factory.h"
#include "paimon/core/io/data_increment.h"
#include "paimon/core/schema/schema_manager.h"
#include "paimon/core/schema/table_schema.h"
#include "paimon/core/table/bucket_mode.h"
#include "paimon/core/table/sink/commit_message_impl.h"
#include "paimon/core/table/source/data_split_impl.h"
#include "paimon/core/utils/branch_manager.h"
#include "paimon/core/utils/file_store_path_factory.h"
#include "paimon/global_index/global_indexer.h"
#include "paimon/global_index/global_indexer_factory.h"
#include "paimon/read_context.h"
#include "paimon/table/source/table_read.h"
namespace paimon {
namespace {
Result<std::pair<std::shared_ptr<TableSchema>, CoreOptions>> LoadSchemaAndOptions(
    const std::string& table_path, std::optional<int64_t> schema_id,
    const std::map<std::string, std::string>& options,
    const std::shared_ptr<FileSystem>& file_system) {
    PAIMON_ASSIGN_OR_RAISE(
        std::string branch,
        BranchManager::ResolveBranch(std::nullopt, options, std::nullopt, "global index write"));
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<FileSystem> metadata_fs,
                           CoreOptions::ResolveFileSystem(options, file_system));
    SchemaManager schema_manager(metadata_fs, table_path, branch);
    std::shared_ptr<TableSchema> table_schema;
    if (schema_id) {
        PAIMON_ASSIGN_OR_RAISE(table_schema, schema_manager.ReadSchema(*schema_id));
    } else {
        PAIMON_ASSIGN_OR_RAISE(std::optional<std::shared_ptr<TableSchema>> latest,
                               schema_manager.Latest());
        if (!latest) {
            return Status::Invalid("not found latest schema");
        }
        table_schema = *latest;
    }
    auto final_options = table_schema->Options();
    for (const auto& [key, value] : options) {
        final_options[key] = value;
    }
    PAIMON_ASSIGN_OR_RAISE(CoreOptions core_options,
                           CoreOptions::FromMap(final_options, file_system));
    return std::make_pair(table_schema, std::move(core_options));
}

Result<std::unique_ptr<GlobalIndexer>> CreateGlobalIndexer(const std::string& index_type,
                                                           const CoreOptions& core_options) {
    PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<GlobalIndexer> indexer,
                           GlobalIndexerFactory::Get(index_type, core_options.ToMap()));
    if (!indexer) {
        return Status::Invalid(
            fmt::format("Unknown index type {}, may not registered", index_type));
    }
    return indexer;
}

Result<std::shared_ptr<FileStorePathFactory>> CreateFileStorePathFactory(
    const std::string& table_path, const std::shared_ptr<TableSchema>& table_schema,
    const CoreOptions& core_options, const std::shared_ptr<MemoryPool>& pool) {
    auto all_arrow_schema = DataField::ConvertDataFieldsToArrowSchema(table_schema->Fields());
    PAIMON_ASSIGN_OR_RAISE(std::vector<std::string> external_paths,
                           core_options.CreateExternalPaths());
    PAIMON_ASSIGN_OR_RAISE(std::vector<int32_t> external_path_weights,
                           core_options.GetExternalPathWeights());
    PAIMON_ASSIGN_OR_RAISE(std::vector<std::string> global_index_external_paths,
                           core_options.CreateGlobalIndexExternalPaths());
    return FileStorePathFactory::Create(
        table_path, all_arrow_schema, table_schema->PartitionKeys(),
        core_options.GetPartitionDefaultName(), core_options.GetFileFormat()->Identifier(),
        core_options.DataFilePrefix(), core_options.LegacyPartitionNameEnabled(), external_paths,
        global_index_external_paths, core_options.IndexFileInDataFileDir(), external_path_weights,
        pool);
}

Result<std::shared_ptr<GlobalIndexWriter>> CreateGlobalIndexWriter(
    const GlobalIndexer& indexer, const DataField& field,
    const std::vector<DataField>& extra_fields,
    const std::shared_ptr<GlobalIndexFileManager>& index_file_manager,
    const std::shared_ptr<MemoryPool>& pool) {
    arrow::FieldVector arrow_fields;
    arrow_fields.reserve(extra_fields.size() + 1);
    arrow_fields.push_back(DataField::ConvertDataFieldToArrowField(field));
    for (const auto& extra_field : extra_fields) {
        arrow_fields.push_back(DataField::ConvertDataFieldToArrowField(extra_field));
    }
    auto arrow_schema = arrow::schema(arrow_fields);
    ArrowSchema c_arrow_schema;
    PAIMON_RETURN_NOT_OK_FROM_ARROW(arrow::ExportSchema(*arrow_schema, &c_arrow_schema));
    ScopeGuard guard([&]() { ArrowSchemaRelease(&c_arrow_schema); });
    return indexer.CreateWriter(field.Name(), &c_arrow_schema, index_file_manager, pool);
}

Result<std::vector<DataField>> GetExtraFields(const TableSchema& table_schema,
                                              const std::string& field_name,
                                              const std::vector<std::string>& extra_field_names) {
    std::vector<DataField> extra_fields;
    extra_fields.reserve(extra_field_names.size());
    std::set<std::string> dedup_field_names;
    for (const auto& extra_field_name : extra_field_names) {
        if (extra_field_name == field_name) {
            return Status::Invalid(fmt::format(
                "global index extra field {} must not be the indexed field", extra_field_name));
        }
        if (!dedup_field_names.insert(extra_field_name).second) {
            return Status::Invalid(fmt::format("global index extra field {} must not be duplicated",
                                               extra_field_name));
        }
        PAIMON_ASSIGN_OR_RAISE(DataField extra_field, table_schema.GetField(extra_field_name));
        extra_fields.push_back(extra_field);
    }
    return extra_fields;
}

std::vector<std::string> BuildReadFieldNames(const std::string& field_name,
                                             const std::vector<DataField>& extra_fields) {
    std::vector<std::string> read_field_names;
    read_field_names.reserve(extra_fields.size() + 2);
    read_field_names.push_back(field_name);
    for (const auto& extra_field : extra_fields) {
        read_field_names.push_back(extra_field.Name());
    }
    read_field_names.push_back(SpecialFields::RowId().Name());
    return read_field_names;
}

std::vector<std::string> BuildWriterFieldNames(const std::string& field_name,
                                               const std::vector<DataField>& extra_fields) {
    std::vector<std::string> writer_field_names;
    writer_field_names.reserve(extra_fields.size() + 1);
    writer_field_names.push_back(field_name);
    for (const auto& extra_field : extra_fields) {
        writer_field_names.push_back(extra_field.Name());
    }
    return writer_field_names;
}

std::optional<std::vector<int32_t>> GetExtraFieldIds(const std::vector<DataField>& extra_fields) {
    if (extra_fields.empty()) {
        return std::nullopt;
    }
    std::vector<int32_t> extra_field_ids;
    extra_field_ids.reserve(extra_fields.size());
    for (const auto& extra_field : extra_fields) {
        extra_field_ids.push_back(extra_field.Id());
    }
    return extra_field_ids;
}

Result<std::unique_ptr<BatchReader>> CreateBatchReader(
    const std::string& table_path, const std::vector<std::string>& read_field_names,
    const std::shared_ptr<IndexedSplit>& indexed_split, const CoreOptions& core_options,
    const std::shared_ptr<MemoryPool>& pool) {
    ReadContextBuilder read_context_builder(table_path);
    read_context_builder.SetOptions(core_options.ToMap())
        .WithFileSystem(core_options.GetFileSystem())
        .EnablePrefetch(true)
        .WithMemoryPool(pool)
        .SetReadFieldNames(read_field_names);
    PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<ReadContext> read_context,
                           read_context_builder.Finish());
    PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<TableRead> table_read,
                           TableRead::Create(std::move(read_context)));
    return table_read->CreateReader(indexed_split);
}

Result<std::shared_ptr<arrow::Array>> DecodeDictionaryArrays(
    const std::shared_ptr<arrow::Array>& array, arrow::MemoryPool* pool) {
    arrow::Type::type type_id = array->type_id();
    if (type_id == arrow::Type::DICTIONARY) {
        return CastingUtils::DecodeDictionary(array, pool);
    }
    if (type_id != arrow::Type::STRUCT && type_id != arrow::Type::MAP &&
        type_id != arrow::Type::LIST) {
        return array;
    }

    if (type_id == arrow::Type::STRUCT) {
        std::shared_ptr<arrow::StructArray> struct_array =
            checked_pointer_cast<arrow::StructArray>(array);
        arrow::ArrayVector children;
        for (int32_t i = 0; i < struct_array->num_fields(); i++) {
            std::shared_ptr<arrow::Array> child = struct_array->field(i);
            PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::Array> casted_child,
                                   DecodeDictionaryArrays(child, pool));
            if (casted_child != child && children.empty()) {
                children = struct_array->fields();
            }
            if (!children.empty()) {
                children[i] = std::move(casted_child);
            }
        }
        if (children.empty()) {
            return array;
        }
        std::vector<std::string> field_names;
        field_names.reserve(struct_array->num_fields());
        for (int32_t i = 0; i < struct_array->num_fields(); i++) {
            field_names.push_back(struct_array->struct_type()->field(i)->name());
        }
        PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(
            std::shared_ptr<arrow::StructArray> casted_array,
            arrow::StructArray::Make(children, field_names, struct_array->null_bitmap(),
                                     struct_array->null_count(), struct_array->offset()));
        return casted_array;
    }

    if (type_id == arrow::Type::MAP) {
        std::shared_ptr<arrow::MapArray> map_array = checked_pointer_cast<arrow::MapArray>(array);
        std::shared_ptr<arrow::Array> original_keys = map_array->keys();
        std::shared_ptr<arrow::Array> original_items = map_array->items();
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::Array> keys,
                               DecodeDictionaryArrays(original_keys, pool));
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::Array> items,
                               DecodeDictionaryArrays(original_items, pool));
        if (keys == original_keys && items == original_items) {
            return array;
        }
        const auto* map_type = checked_cast<const arrow::MapType*>(map_array->type().get());
        std::shared_ptr<arrow::MapType> casted_type = std::make_shared<arrow::MapType>(
            map_type->key_field()->WithType(keys->type()),
            map_type->item_field()->WithType(items->type()), map_type->keys_sorted());
        return std::make_shared<arrow::MapArray>(
            casted_type, map_array->length(), map_array->value_offsets(), keys, items,
            map_array->null_bitmap(), map_array->null_count(), map_array->offset());
    }

    std::shared_ptr<arrow::ListArray> list_array = checked_pointer_cast<arrow::ListArray>(array);
    std::shared_ptr<arrow::Array> original_values = list_array->values();
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::Array> values,
                           DecodeDictionaryArrays(original_values, pool));
    if (values == original_values) {
        return array;
    }
    const auto* list_type = checked_cast<const arrow::ListType*>(list_array->type().get());
    std::shared_ptr<arrow::DataType> casted_type =
        arrow::list(list_type->value_field()->WithType(values->type()));
    return std::make_shared<arrow::ListArray>(
        casted_type, list_array->length(), list_array->value_offsets(), values,
        list_array->null_bitmap(), list_array->null_count(), list_array->offset());
}

Status AddIndexBatch(const std::shared_ptr<arrow::Array>& array, const Range& range,
                     const std::vector<std::string>& writer_field_names,
                     GlobalIndexWriter* global_index_writer, arrow::MemoryPool* arrow_pool) {
    if (!array || array->type_id() != arrow::Type::STRUCT) {
        return Status::Invalid("Global index input must be a struct array");
    }
    auto struct_array = checked_pointer_cast<arrow::StructArray>(array);
    auto row_id_array = struct_array->GetFieldByName(SpecialFields::RowId().Name());
    if (!row_id_array || row_id_array->type_id() != arrow::Type::INT64) {
        return Status::Invalid("Global index input requires an int64 _ROW_ID column");
    }
    if (struct_array->null_count() != 0 || row_id_array->null_count() != 0) {
        return Status::Invalid("Global index rows and _ROW_ID values must not be null");
    }
    auto typed_row_id_array = checked_pointer_cast<arrow::Int64Array>(row_id_array);
    std::vector<int64_t> relative_row_ids;
    relative_row_ids.reserve(typed_row_id_array->length());
    for (int64_t i = 0; i < typed_row_id_array->length(); i++) {
        int64_t row_id = typed_row_id_array->Value(i);
        if (row_id < range.from || row_id > range.to) {
            return Status::Invalid(fmt::format("Global row ID {} out of range [{}, {}]", row_id,
                                               range.from, range.to));
        }
        relative_row_ids.push_back(row_id - range.from);
    }
    std::vector<std::shared_ptr<arrow::Array>> writer_arrays;
    writer_arrays.reserve(writer_field_names.size());
    for (const auto& writer_field_name : writer_field_names) {
        auto writer_array = struct_array->GetFieldByName(writer_field_name);
        if (!writer_array) {
            return Status::Invalid(fmt::format(
                "read array does not contain {} field in GlobalIndexWriteTask", writer_field_name));
        }
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::Array> decoded_writer_array,
                               DecodeDictionaryArrays(writer_array, arrow_pool));
        writer_arrays.push_back(std::move(decoded_writer_array));
    }
    PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(std::shared_ptr<arrow::StructArray> new_array,
                                      arrow::StructArray::Make(writer_arrays, writer_field_names));
    ::ArrowArray c_new_array;
    PAIMON_RETURN_NOT_OK_FROM_ARROW(arrow::ExportArray(*new_array, &c_new_array));
    ScopeGuard release([&]() { ArrowArrayRelease(&c_new_array); });
    return global_index_writer->AddBatch(&c_new_array, std::move(relative_row_ids));
}

Result<std::vector<GlobalIndexIOMeta>> BuildIndex(
    const std::string& field_name, const Range& range,
    const std::vector<std::string>& writer_field_names, BatchReader* batch_reader,
    GlobalIndexWriter* global_index_writer, arrow::MemoryPool* arrow_pool) {
    while (true) {
        PAIMON_ASSIGN_OR_RAISE(BatchReader::ReadBatch read_batch, batch_reader->NextBatch());
        if (BatchReader::IsEofBatch(read_batch)) {
            break;
        }
        auto& [c_array, c_schema] = read_batch;
        PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(std::shared_ptr<arrow::Array> array,
                                          arrow::ImportArray(c_array.get(), c_schema.get()));
        PAIMON_RETURN_NOT_OK(
            AddIndexBatch(array, range, writer_field_names, global_index_writer, arrow_pool));
    }
    return global_index_writer->Finish();
}

Result<std::shared_ptr<CommitMessage>> ToCommitMessage(
    const std::string& index_type, int32_t field_id, const Range& range,
    const std::vector<GlobalIndexIOMeta>& global_index_io_metas, const BinaryRow& partition,
    int32_t bucket, const std::shared_ptr<GlobalIndexFileManager>& file_manager,
    const std::optional<std::vector<int32_t>>& extra_field_ids,
    const std::shared_ptr<Bytes>& source_meta, const std::optional<int64_t>& check_from_snapshot) {
    std::vector<std::shared_ptr<IndexFileMeta>> index_file_metas;
    index_file_metas.reserve(global_index_io_metas.size());
    bool is_external_path = file_manager->IsExternalPath();
    for (const auto& io_meta : global_index_io_metas) {
        std::optional<std::string> external_path;
        if (is_external_path) {
            PAIMON_ASSIGN_OR_RAISE(Path path, PathUtil::ToPath(io_meta.file_path));
            external_path = path.ToString();
        }
        index_file_metas.push_back(std::make_shared<IndexFileMeta>(
            index_type, PathUtil::GetName(io_meta.file_path), io_meta.file_size, io_meta.row_count,
            /*dv_ranges=*/std::nullopt, external_path,
            GlobalIndexMeta(range.from, range.to, field_id, extra_field_ids, io_meta.metadata,
                            source_meta)));
    }
    DataIncrement data_increment(std::move(index_file_metas));
    return std::make_shared<CommitMessageImpl>(partition, bucket,
                                               /*total_buckets=*/std::nullopt, data_increment,
                                               CompactIncrement({}, {}, {}), check_from_snapshot);
}

class VectorShardWriter final : public GlobalIndexWriteTask::VectorIndexWriter {
 public:
    VectorShardWriter(const GlobalIndexWriteTask::VectorShardWriteContext& context,
                      int32_t centroid_id, int32_t field_id, int64_t snapshot_id,
                      BinaryRow partition, std::shared_ptr<arrow::DataType> input_type,
                      std::shared_ptr<GlobalIndexFileManager> files,
                      std::shared_ptr<GlobalIndexWriter> writer, std::shared_ptr<MemoryPool> pool)
        : pool_(std::move(pool)),
          context_(context),
          centroid_id_(centroid_id),
          field_id_(field_id),
          snapshot_id_(snapshot_id),
          partition_(std::move(partition)),
          input_type_(std::move(input_type)),
          arrow_pool_(GetArrowPool(pool_)),
          files_(std::move(files)),
          writer_(std::move(writer)) {}

    Status AddBatch(ArrowArray* batch) override {
        auto writer = std::move(writer_);
        if (!batch || !batch->release) {
            return Status::Invalid("Expected a live Arrow array for centroid shard");
        }
        ScopeGuard release([&]() { ArrowArrayRelease(batch); });
        if (!writer) {
            return Status::Invalid("Centroid writer is closed");
        }
        PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(std::shared_ptr<arrow::Array> array,
                                          arrow::ImportArray(batch, input_type_));
        PAIMON_RETURN_NOT_OK(AddIndexBatch(array, context_.source_row_range, {context_.field_name},
                                           writer.get(), arrow_pool_.get()));
        writer_ = std::move(writer);
        return Status::OK();
    }

    Result<std::shared_ptr<CommitMessage>> Finish() override {
        auto writer = std::move(writer_);
        if (!writer) {
            return Status::Invalid("Centroid writer is closed");
        }
        PAIMON_ASSIGN_OR_RAISE(std::vector<GlobalIndexIOMeta> entries, writer->Finish());
        if (entries.size() != 1 || entries.front().row_count <= 0) {
            return Status::Invalid("Expected one populated Lumina file per centroid");
        }
        auto& shard = entries.front();
        const Range& index_range =
            context_.row_range ? *context_.row_range : context_.source_row_range;
        PAIMON_ASSIGN_OR_RAISE(
            shard, CentroidIndexMeta::Shard(std::move(shard), centroid_id_,
                                            context_.source_row_range.from - index_range.from,
                                            context_.source_row_range.Count(), pool_));
        return ToCommitMessage(context_.index_type, field_id_, index_range, entries, partition_,
                               BucketModeDefine::UNAWARE_BUCKET, files_, std::nullopt,
                               std::make_shared<Bytes>(context_.source_meta, pool_.get()),
                               snapshot_id_);
    }

 private:
    std::shared_ptr<MemoryPool> pool_;
    GlobalIndexWriteTask::VectorShardWriteContext context_;
    int32_t centroid_id_;
    int32_t field_id_;
    int64_t snapshot_id_;
    BinaryRow partition_;
    std::shared_ptr<arrow::DataType> input_type_;
    std::shared_ptr<arrow::MemoryPool> arrow_pool_;
    std::shared_ptr<GlobalIndexFileManager> files_;
    std::shared_ptr<GlobalIndexWriter> writer_;
};
}  // namespace

Result<std::unique_ptr<GlobalIndexWriteTask::VectorIndexWriter>>
GlobalIndexWriteTask::CreateVectorIndexWriter(const VectorShardWriteContext& context,
                                              int32_t centroid_id, ArrowSchema* arrow_schema,
                                              const std::map<std::string, std::string>& options,
                                              const std::shared_ptr<MemoryPool>& memory_pool,
                                              const std::shared_ptr<FileSystem>& file_system) {
    if (!context.extra_field_names.empty()) {
        return Status::NotImplemented("Centroid extra fields are not supported");
    }
    if (centroid_id < 0 || !arrow_schema || !arrow_schema->release ||
        context.source_row_range.from < 0 ||
        context.source_row_range.to < context.source_row_range.from ||
        context.source_row_range.to - context.source_row_range.from ==
            std::numeric_limits<int64_t>::max()) {
        return Status::Invalid("Invalid centroid ID, input schema or build range");
    }
    if (context.row_range &&
        (context.row_range->from < 0 || context.row_range->from > context.source_row_range.from ||
         context.row_range->to < context.source_row_range.to ||
         context.row_range->to - context.row_range->from == std::numeric_limits<int64_t>::max())) {
        return Status::Invalid("Centroid build range must fit inside its enclosing index range");
    }
    PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(std::shared_ptr<arrow::Schema> input_schema,
                                      arrow::ImportSchema(arrow_schema));
    auto row_id = input_schema->GetFieldByName(SpecialFields::RowId().Name());
    if (!row_id || row_id->type()->id() != arrow::Type::INT64) {
        return Status::Invalid("Centroid input requires an int64 _ROW_ID column");
    }
    auto vector_field = input_schema->GetFieldByName(context.field_name);
    if (!vector_field) {
        return Status::Invalid("Missing centroid vector column ", context.field_name);
    }
    PAIMON_ASSIGN_OR_RAISE(DataEvolutionIndexSourceMeta source,
                           DataEvolutionIndexSourceMeta::Deserialize(context.source_meta.data(),
                                                                     context.source_meta.size()));
    if (source.SourceSchemaId() == DataEvolutionIndexSourceMeta::kUnknownSchemaId) {
        return Status::Invalid("Centroid build requires a source schema id.");
    }
    std::pair<std::shared_ptr<TableSchema>, CoreOptions> schema_and_options;
    PAIMON_ASSIGN_OR_RAISE(
        schema_and_options,
        LoadSchemaAndOptions(context.table_path, source.SourceSchemaId(), options, file_system));
    const auto& [schema, core_options] = schema_and_options;
    if (!core_options.RowTrackingEnabled() || !core_options.DataEvolutionEnabled() ||
        ResolveBucketMode(core_options.GetBucket(), schema) != BucketMode::BUCKET_UNAWARE) {
        return Status::Invalid(
            "Centroid shards require a bucket-unaware Data Evolution table with row tracking");
    }
    if (context.partition.size() != schema->PartitionKeys().size()) {
        return Status::Invalid("Centroid build requires the complete partition");
    }
    PAIMON_ASSIGN_OR_RAISE(DataField field, schema->GetField(context.field_name));
    PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<GlobalIndexer> indexer,
                           CreateGlobalIndexer(context.index_type, core_options));
    PAIMON_ASSIGN_OR_RAISE(std::optional<std::vector<std::string>> extras,
                           indexer->GetExtraFieldNames());
    if (extras && !extras->empty()) {
        return Status::NotImplemented("Centroid extra fields are not supported");
    }
    auto pool = memory_pool ? memory_pool : GetDefaultPool();
    PAIMON_ASSIGN_OR_RAISE(
        std::shared_ptr<FileStorePathFactory> paths,
        CreateFileStorePathFactory(context.table_path, schema, core_options, pool));
    PAIMON_ASSIGN_OR_RAISE(BinaryRow partition, paths->ToBinaryRow(context.partition));
    PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<IndexPathFactory> index_paths,
                           paths->CreateGlobalIndexFileFactory());
    std::unique_ptr<IndexCheckpointPathFactory> checkpoint_paths;
    if (context.checkpoint_task_id && indexer->SupportsCheckpoint()) {
        PAIMON_ASSIGN_OR_RAISE(checkpoint_paths,
                               paths->CreateGlobalIndexCheckpointPathFactory(
                                   context.index_type, context.field_name, context.source_row_range,
                                   centroid_id, *context.checkpoint_task_id));
    }
    auto files = std::make_shared<GlobalIndexFileManager>(
        core_options.GetFileSystem(), std::move(index_paths), std::move(checkpoint_paths));
    PAIMON_ASSIGN_OR_RAISE(
        std::shared_ptr<GlobalIndexWriter> writer,
        CreateGlobalIndexWriter(*indexer, DataField(field.Id(), vector_field), {}, files, pool));
    return std::make_unique<VectorShardWriter>(
        context, centroid_id, field.Id(), source.ScanSnapshotId(), std::move(partition),
        arrow::struct_(input_schema->fields()), std::move(files), std::move(writer), pool);
}

Result<std::shared_ptr<CommitMessage>> GlobalIndexWriteTask::WriteIndex(
    const std::string& table_path, const std::string& field_name, const std::string& index_type,
    const std::shared_ptr<IndexedSplit>& indexed_split,
    const std::map<std::string, std::string>& options, const std::optional<std::string>& task_id,
    const std::shared_ptr<MemoryPool>& memory_pool,
    const std::shared_ptr<FileSystem>& file_system) {
    auto data_split = std::dynamic_pointer_cast<DataSplitImpl>(indexed_split->GetDataSplit());
    if (!data_split) {
        return Status::Invalid("split cannot be casted to data split");
    }
    const auto& ranges = indexed_split->RowRanges();
    if (ranges.size() != 1) {
        return Status::Invalid("GlobalIndexWriteTask only supports a single contiguous range.");
    }
    const auto& range = ranges[0];
    std::shared_ptr<MemoryPool> pool = memory_pool ? memory_pool : GetDefaultPool();
    std::shared_ptr<arrow::MemoryPool> arrow_pool = GetArrowPool(pool);

    std::pair<std::shared_ptr<TableSchema>, CoreOptions> schema_and_options;
    PAIMON_ASSIGN_OR_RAISE(
        schema_and_options,
        LoadSchemaAndOptions(table_path, /*schema_id=*/std::nullopt, options, file_system));
    const auto& [table_schema, core_options] = schema_and_options;
    PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<GlobalIndexer> indexer,
                           CreateGlobalIndexer(index_type, core_options));
    PAIMON_ASSIGN_OR_RAISE(std::optional<std::vector<std::string>> extra_field_names,
                           indexer->GetExtraFieldNames());
    PAIMON_ASSIGN_OR_RAISE(DataField field, table_schema->GetField(field_name));
    PAIMON_ASSIGN_OR_RAISE(std::vector<DataField> extra_fields,
                           GetExtraFields(*table_schema, field_name,
                                          extra_field_names.value_or(std::vector<std::string>())));
    std::optional<std::vector<int32_t>> extra_field_ids = GetExtraFieldIds(extra_fields);
    std::vector<std::string> writer_field_names = BuildWriterFieldNames(field_name, extra_fields);
    std::vector<std::string> read_field_names = BuildReadFieldNames(field_name, extra_fields);

    // Checkpoint capability is optional; only plugins enabling checkpoints will use it.
    PAIMON_ASSIGN_OR_RAISE(
        std::shared_ptr<FileStorePathFactory> path_factory,
        CreateFileStorePathFactory(table_path, table_schema, core_options, pool));
    std::unique_ptr<IndexCheckpointPathFactory> checkpoint_path_factory;
    if (task_id && !task_id->empty() && indexer->SupportsCheckpoint()) {
        PAIMON_ASSIGN_OR_RAISE(checkpoint_path_factory,
                               path_factory->CreateGlobalIndexCheckpointPathFactory(
                                   index_type, field_name, range, task_id.value()));
    }
    PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<IndexPathFactory> index_path_factory,
                           path_factory->CreateGlobalIndexFileFactory());
    auto index_file_manager = std::make_shared<GlobalIndexFileManager>(
        core_options.GetFileSystem(), std::move(index_path_factory),
        std::move(checkpoint_path_factory));

    // create batch reader
    PAIMON_ASSIGN_OR_RAISE(
        std::unique_ptr<BatchReader> batch_reader,
        CreateBatchReader(table_path, read_field_names, indexed_split, core_options, pool));

    // create global index writer
    PAIMON_ASSIGN_OR_RAISE(
        std::shared_ptr<GlobalIndexWriter> global_index_writer,
        CreateGlobalIndexWriter(*indexer, field, extra_fields, index_file_manager, pool));

    ScopeGuard guard([&]() {
        global_index_writer.reset();
        batch_reader.reset();
    });

    // read from data split and write to index writer
    PAIMON_ASSIGN_OR_RAISE(std::vector<GlobalIndexIOMeta> global_index_io_metas,
                           BuildIndex(field_name, range, writer_field_names, batch_reader.get(),
                                      global_index_writer.get(), arrow_pool.get()));

    // generate commit message
    std::shared_ptr<Bytes> source_meta;
    if (core_options.DataEvolutionEnabled() && !indexer->SupportsFullTextSearch() &&
        !indexer->SupportsVectorSearch() && data_split->SnapshotId() > 0) {
        PAIMON_ASSIGN_OR_RAISE(
            DataEvolutionIndexSourceMeta meta,
            DataEvolutionIndexSourceMeta::Create(data_split->SnapshotId(), table_schema->Id()));
        PAIMON_ASSIGN_OR_RAISE(source_meta, meta.Serialize(pool));
    }
    return ToCommitMessage(index_type, field.Id(), range, global_index_io_metas,
                           data_split->Partition(), data_split->Bucket(), index_file_manager,
                           extra_field_ids, std::move(source_meta), std::nullopt);
}

Status GlobalIndexWriteTask::DeleteCheckpoint(const std::string& table_path,
                                              const std::string& task_id,
                                              const std::map<std::string, std::string>& options,
                                              const std::shared_ptr<FileSystem>& file_system) {
    std::pair<std::shared_ptr<TableSchema>, CoreOptions> schema_and_options;
    PAIMON_ASSIGN_OR_RAISE(
        schema_and_options,
        LoadSchemaAndOptions(table_path, /*schema_id=*/std::nullopt, options, file_system));
    const CoreOptions& core_options = schema_and_options.second;
    PAIMON_ASSIGN_OR_RAISE(std::vector<std::string> global_index_external_paths,
                           core_options.CreateGlobalIndexExternalPaths());
    PAIMON_ASSIGN_OR_RAISE(std::vector<std::string> task_directories,
                           IndexCheckpointPathFactory::GetTaskDirectories(
                               table_path, task_id, global_index_external_paths));
    std::shared_ptr<FileSystem> fs = core_options.GetFileSystem();
    Status first_error = Status::OK();
    for (const auto& task_directory : task_directories) {
        auto exists = fs->Exists(task_directory);
        Status status = exists.status();
        if (exists.ok() && exists.value()) {
            status = fs->Delete(task_directory, /*recursive=*/true);
        }
        if (!status.ok() && !status.IsNotExist() && first_error.ok()) {
            first_error = status;
        }
    }
    return first_error;
}

}  // namespace paimon
