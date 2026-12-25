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

#include <algorithm>
#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <string>
#include <tuple>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "arrow/type.h"
#include "paimon/common/data/blob_utils.h"
#include "paimon/common/data/data_define.h"
#include "paimon/common/data/variant/variant_type_utils.h"
#include "paimon/common/table/special_fields.h"
#include "paimon/common/types/data_field.h"
#include "paimon/common/utils/arrow/vector_utils.h"
#include "paimon/common/utils/fields_comparator.h"
#include "paimon/common/utils/internal_row_utils.h"
#include "paimon/common/utils/object_utils.h"
#include "paimon/core/core_options.h"
#include "paimon/core/io/data_file_meta.h"
#include "paimon/core/io/data_file_path_factory.h"
#include "paimon/core/io/file_index_options.h"
#include "paimon/core/mergetree/compact/interval_partition.h"
#include "paimon/core/operation/internal_read_context.h"
#include "paimon/core/options/map_storage_layout.h"
#include "paimon/core/schema/arrow_schema_validator.h"
#include "paimon/core/schema/schema_manager.h"
#include "paimon/core/schema/schema_validation.h"
#include "paimon/core/schema/table_schema.h"
#include "paimon/core/table/bucket_mode.h"
#include "paimon/core/table/file_store.h"
#include "paimon/core/table/file_store_table.h"
#include "paimon/core/table/source/data_split_impl.h"
#include "paimon/core/table/source/split_read_descriptor_impl.h"
#include "paimon/core/table/table_factory.h"
#include "paimon/core/utils/field_mapping.h"
#include "paimon/core/utils/file_store_path_factory.h"
#include "paimon/core/utils/nested_projection_utils.h"
#include "paimon/core/utils/primary_key_table_utils.h"
#include "paimon/format/file_format.h"
#include "paimon/predicate/predicate_utils.h"
#include "paimon/status.h"
#include "paimon/table/source/split_read_descriptor.h"

namespace paimon {
namespace {
using ReadType = SplitReadDescriptor::ReadType;
using OptionsMap = std::map<std::string, std::string>;

Result<bool> SupportsDataFiles(const DataSplitImpl& data_split) {
    const auto& files = data_split.DataFiles();
    const auto& deletion_files = data_split.DeletionFiles();
    if (!deletion_files.empty() && deletion_files.size() != files.size()) {
        return Status::Invalid("Deletion file list does not match data file list");
    }
    std::unordered_set<std::string> file_names;
    for (const auto& file : files) {
        if (!file || file->row_count < 0 || file->file_size < 0 ||
            !file_names.insert(file->file_name).second) {
            return Status::Invalid("Invalid or duplicate data file in split");
        }
        if (file->write_cols || file->first_row_id) {
            return false;
        }
    }
    return true;
}

Result<std::vector<PartitionValue>> ReadPartition(const TableSchema& table_schema,
                                                  const std::vector<DataField>& partition_fields,
                                                  const BinaryRow& partition_row) {
    if (static_cast<size_t>(partition_row.GetFieldCount()) != partition_fields.size()) {
        return Status::Invalid("Split partition does not match the table partition keys");
    }
    PAIMON_ASSIGN_OR_RAISE(std::vector<InternalRow::FieldGetterFunc> field_getters,
                           InternalRowUtils::CreateFieldGetters(
                               DataField::ConvertDataFieldsToArrowSchema(partition_fields),
                               /*use_view=*/false));
    std::vector<PartitionValue> partition_values;
    partition_values.reserve(partition_fields.size());
    for (int32_t i = 0; i < partition_row.GetFieldCount(); ++i) {
        const auto& field = partition_fields[i];
        if (partition_row.IsNullAt(i)) {
            PAIMON_ASSIGN_OR_RAISE(FieldType type, table_schema.GetFieldType(field.Name()));
            partition_values.push_back({field.Id(), Literal(type)});
        } else {
            PAIMON_ASSIGN_OR_RAISE(
                Literal value, DataDefine::VariantValueToLiteral(field_getters[i](partition_row),
                                                                 field.Type()->id()));
            partition_values.push_back({field.Id(), std::move(value)});
        }
    }
    return partition_values;
}

Result<std::vector<Section>> BuildSections(
    const std::vector<std::shared_ptr<DataFileMeta>>& files,
    const std::vector<DataField>& trimmed_primary_key_fields) {
    PAIMON_ASSIGN_OR_RAISE(
        std::shared_ptr<FieldsComparator> key_comparator,
        FieldsComparator::Create(trimmed_primary_key_fields, /*is_ascending_order=*/true));
    std::unordered_map<const DataFileMeta*, size_t> file_indices;
    for (size_t i = 0; i < files.size(); ++i) {
        file_indices.emplace(files[i].get(), i);
    }

    std::vector<Section> sections;
    for (const auto& sorted_runs : IntervalPartition(files, key_comparator).Partition()) {
        Section section;
        for (const auto& sorted_run : sorted_runs) {
            SortedRunInfo sorted_run_info;
            for (const auto& file : sorted_run.Files()) {
                auto it = file_indices.find(file.get());
                if (it == file_indices.end()) {
                    return Status::Invalid("Unexpected or repeated merge input");
                }
                sorted_run_info.file_indices.push_back(it->second);
                file_indices.erase(it);
            }
            section.sorted_runs.push_back(std::move(sorted_run_info));
        }
        sections.push_back(std::move(section));
    }
    if (!file_indices.empty()) {
        return Status::Invalid("Missing merge input");
    }
    return sections;
}

// A projection depends on the writer schema, the effective read schema and predicate pushdown.
struct Projection {
    std::shared_ptr<arrow::Schema> file_read_schema;
    std::vector<FieldReadInfo> field_mapping;
    std::shared_ptr<Predicate> push_down_predicate;
    std::shared_ptr<arrow::Schema> write_schema;
    std::shared_ptr<Predicate> file_index_predicate;
    std::shared_ptr<const OptionsMap> file_index_options;
};

std::unique_ptr<Projection> BuildFieldProjection(const FieldMapping& field_mapping,
                                                 size_t read_field_count) {
    auto projection = std::make_unique<Projection>();
    const auto& non_partition_info = field_mapping.non_partition_info;
    projection->file_read_schema =
        DataField::ConvertDataFieldsToArrowSchema(non_partition_info.non_partition_data_schema);
    using Source = FieldReadInfo::Source;
    projection->field_mapping.resize(read_field_count, FieldReadInfo{Source::NULL_VALUE, -1});
    for (size_t i = 0; i < non_partition_info.idx_in_target_read_schema.size(); ++i) {
        // Nested reshaping can be required even without a scalar cast executor.
        if (non_partition_info.cast_executors[i] ||
            !non_partition_info.non_partition_data_schema[i].Type()->Equals(
                non_partition_info.non_partition_read_schema[i].Type(), /*check_metadata=*/true)) {
            return nullptr;
        }
        const int32_t target_index = non_partition_info.idx_in_target_read_schema[i];
        projection->field_mapping[target_index] = {Source::FILE, static_cast<int32_t>(i)};
    }
    if (field_mapping.partition_info) {
        const auto& partition_info = *field_mapping.partition_info;
        for (size_t i = 0; i < partition_info.idx_in_target_read_schema.size(); ++i) {
            const int32_t target_index = partition_info.idx_in_target_read_schema[i];
            projection->field_mapping[target_index] = {Source::PARTITION,
                                                       partition_info.idx_in_partition[i]};
        }
    }
    return projection;
}

}  // namespace

struct SplitReadDescriptorBuilder::Impl {
    Impl(std::unique_ptr<InternalReadContext> read_context,
         const std::shared_ptr<SchemaManager>& schema_manager,
         const std::shared_ptr<FileStorePathFactory>& path_factory,
         std::vector<DataField> partition_fields)
        : read_context_(std::move(read_context)),
          table_schema_(*read_context_->GetTableSchema()),
          options_(read_context_->GetCoreOptions()),
          schema_manager_(schema_manager),
          path_factory_(path_factory),
          partition_fields_(std::move(partition_fields)) {}

    static Result<std::unique_ptr<Impl>> Create(std::unique_ptr<ReadContext> read_context);

    static SplitReadDescriptor Fallback() {
        return SplitReadDescriptor(std::make_unique<SplitReadDescriptor::Impl>());
    }

    Result<SplitReadDescriptor> Build(const DataSplitImpl& data_split,
                                      const FileReaderCapabilities& capabilities) const;

 private:
    Result<bool> SupportsReadSchema(const std::shared_ptr<arrow::Schema>& read_schema) const;
    Result<bool> BuildFileDescriptors(const DataSplitImpl& data_split,
                                      const FileReaderCapabilities& capabilities,
                                      SplitReadDescriptor::Impl* split_descriptor) const;
    Result<std::unique_ptr<MergeReadInfo>> BuildMergeReadInfo(
        const DataSplitImpl& data_split, const std::vector<DataField>& trimmed_primary_key_fields,
        const FileReaderCapabilities& capabilities) const;
    Result<std::shared_ptr<arrow::Schema>> BuildMergeReadSchema(
        const std::vector<DataField>& trimmed_primary_key_fields) const;
    Result<const Projection*> GetProjection(int64_t schema_id,
                                            const SplitReadDescriptor::Impl& split_descriptor,
                                            bool only_filter_key) const;
    Result<std::unique_ptr<Projection>> CreateProjection(
        const TableSchema& write_schema, const std::shared_ptr<arrow::Schema>& read_schema,
        bool only_filter_key) const;
    Status BuildProjectionPredicates(const TableSchema& write_schema,
                                     const std::shared_ptr<Predicate>& non_partition_filter,
                                     Projection* projection) const;
    Result<std::unique_ptr<FileReadDescriptor::Impl>> BuildFileDescriptor(
        const SplitReadDescriptor::Impl& split_descriptor, bool only_filter_key,
        const std::shared_ptr<DataFileMeta>& data_file,
        const std::optional<DeletionFile>& deletion_file,
        const std::shared_ptr<DataFilePathFactory>& data_file_path_factory) const;

    std::unique_ptr<InternalReadContext> read_context_;
    const TableSchema& table_schema_;
    const CoreOptions& options_;
    std::shared_ptr<SchemaManager> schema_manager_;
    std::shared_ptr<FileStorePathFactory> path_factory_;
    std::vector<DataField> partition_fields_;
    // Entries are immutable and never erased, so pointers remain valid after unlocking.
    mutable std::shared_mutex projection_mutex_;
    mutable std::map<std::tuple<int64_t, ReadType, bool>, std::unique_ptr<const Projection>>
        projections_;
};

SplitReadDescriptorBuilder::SplitReadDescriptorBuilder(std::unique_ptr<Impl> impl)
    : impl_(std::move(impl)) {}

SplitReadDescriptorBuilder::~SplitReadDescriptorBuilder() = default;

Result<std::unique_ptr<SplitReadDescriptorBuilder>> SplitReadDescriptorBuilder::Create(
    std::unique_ptr<ReadContext> read_context) {
    if (!read_context) {
        return Status::Invalid("Read context must not be null");
    }
    PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<Impl> impl, Impl::Create(std::move(read_context)));
    return std::unique_ptr<SplitReadDescriptorBuilder>(
        new SplitReadDescriptorBuilder(std::move(impl)));
}

Result<SplitReadDescriptor> SplitReadDescriptorBuilder::Build(
    const std::shared_ptr<Split>& split, const FileReaderCapabilities& capabilities) const {
    if (!split) {
        return Status::Invalid("Split must not be null");
    }
    auto data_split = std::dynamic_pointer_cast<DataSplitImpl>(split);
    if (!impl_ || !data_split || data_split->IsStreaming() || !data_split->BeforeFiles().empty() ||
        data_split->Bucket() == BucketModeDefine::POSTPONE_BUCKET) {
        return Impl::Fallback();
    }
    return impl_->Build(*data_split, capabilities);
}

// A null implementation routes every split of an unsupported request to TableRead.
Result<std::unique_ptr<SplitReadDescriptorBuilder::Impl>> SplitReadDescriptorBuilder::Impl::Create(
    std::unique_ptr<ReadContext> read_context) {
    if (read_context->GetRealtimeContext() || read_context->HasVectorOrFullTextSearch() ||
        read_context->GetFormatTable() || read_context->EnablePreciseFileIndexEvaluate() ||
        read_context->EnableLateMaterializing() ||
        PredicateUtils::ContainsFullTextMatch(read_context->GetPredicate())) {
        return std::unique_ptr<Impl>();
    }

    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<Table> table, TableFactory::Create(read_context.get()));
    auto file_store_table = std::dynamic_pointer_cast<FileStoreTable>(table);
    if (!file_store_table) {
        return std::unique_ptr<Impl>();
    }
    auto table_schema = std::dynamic_pointer_cast<TableSchema>(file_store_table->GetSchema());
    if (!table_schema) {
        return std::unique_ptr<Impl>();
    }
    PAIMON_ASSIGN_OR_RAISE(bool query_auth_enabled,
                           SchemaValidation::QueryAuthReadEnabled(table_schema->Options(),
                                                                  read_context->GetOptions()));
    if (query_auth_enabled) {
        return std::unique_ptr<Impl>();
    }
    PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<InternalReadContext> internal_read_context,
                           file_store_table->CreateInternalReadContext(std::move(read_context)));
    const auto& options = internal_read_context->GetCoreOptions();
    if (options.DataEvolutionEnabled() || options.GetScanFallbackBranch()) {
        return std::unique_ptr<Impl>();
    }
    FileStore file_store(internal_read_context->GetPath(), options);
    PAIMON_ASSIGN_OR_RAISE(
        std::shared_ptr<FileStorePathFactory> path_factory,
        file_store.NewPathFactory(table_schema->LogicalArrowSchema(), table_schema->PartitionKeys(),
                                  options.GetFileFormat()->Identifier(),
                                  internal_read_context->GetMemoryPool()));
    PAIMON_ASSIGN_OR_RAISE(std::vector<DataField> partition_fields,
                           table_schema->GetFields(table_schema->PartitionKeys()));
    for (const auto& field : partition_fields) {
        if (ArrowSchemaValidator::IsNestedType(field.Type()) ||
            BlobUtils::IsBlobField(field.ArrowField())) {
            return std::unique_ptr<Impl>();
        }
    }
    return std::make_unique<Impl>(std::move(internal_read_context), file_store.GetSchemaManager(),
                                  path_factory, std::move(partition_fields));
}

Result<SplitReadDescriptor> SplitReadDescriptorBuilder::Impl::Build(
    const DataSplitImpl& data_split, const FileReaderCapabilities& capabilities) const {
    PAIMON_ASSIGN_OR_RAISE(bool supported_files, SupportsDataFiles(data_split));
    if (!supported_files) {
        return Fallback();
    }

    auto split_descriptor = std::make_unique<SplitReadDescriptor::Impl>();
    if (!data_split.DataFiles().empty() && !table_schema_.PrimaryKeys().empty() &&
        !PrimaryKeyTableUtils::CanReadRaw(data_split, /*is_indexed_split=*/false,
                                          /*force_keep_delete=*/false)) {
        PAIMON_ASSIGN_OR_RAISE(std::vector<DataField> trimmed_primary_key_fields,
                               table_schema_.TrimmedPrimaryKeyFields());
        PAIMON_ASSIGN_OR_RAISE(
            split_descriptor->merge_read_info,
            BuildMergeReadInfo(data_split, trimmed_primary_key_fields, capabilities));
        if (!split_descriptor->merge_read_info) {
            return Fallback();
        }
        split_descriptor->read_type = ReadType::MERGE_FILE;
        PAIMON_ASSIGN_OR_RAISE(split_descriptor->read_schema,
                               BuildMergeReadSchema(trimmed_primary_key_fields));
    } else {
        split_descriptor->read_type = ReadType::RAW_FILE;
        split_descriptor->read_schema = read_context_->GetReadSchema();
    }

    PAIMON_ASSIGN_OR_RAISE(bool supported_schema,
                           SupportsReadSchema(split_descriptor->read_schema));
    if (!supported_schema) {
        return Fallback();
    }
    PAIMON_ASSIGN_OR_RAISE(split_descriptor->partition,
                           ReadPartition(table_schema_, partition_fields_, data_split.Partition()));

    PAIMON_ASSIGN_OR_RAISE(bool files_built,
                           BuildFileDescriptors(data_split, capabilities, split_descriptor.get()));
    if (!files_built) {
        // Never expose part of a split, including files prepared before this one.
        return Fallback();
    }
    return SplitReadDescriptor(std::move(split_descriptor));
}

Result<bool> SplitReadDescriptorBuilder::Impl::SupportsReadSchema(
    const std::shared_ptr<arrow::Schema>& read_schema) const {
    const bool is_primary_key_table = !table_schema_.PrimaryKeys().empty();
    auto table_arrow_schema = table_schema_.LogicalArrowSchema();
    // FieldMapping describes complete top-level columns, including nested columns.
    for (const auto& field : read_schema->fields()) {
        if (is_primary_key_table && (field->name() == SpecialFields::SequenceNumber().Name() ||
                                     field->name() == SpecialFields::ValueKind().Name())) {
            if (table_arrow_schema->GetFieldIndex(field->name()) < 0) {
                table_arrow_schema =
                    SpecialFields::CompleteSequenceAndValueKindField(table_arrow_schema);
            }
            continue;
        }
        if (SpecialFields::IsSystemField(field->name()) || BlobUtils::IsAnyBlobField(field) ||
            VariantTypeUtils::ContainsVariantField(field) ||
            VectorUtils::ContainsVectorField(field)) {
            return false;
        }
        PAIMON_ASSIGN_OR_RAISE(bool has_selected_map_keys,
                               NestedProjectionUtils::HasMapSelectedKeysRecursively(field));
        if (has_selected_map_keys) {
            return false;
        }
        if (field->type()->id() == arrow::Type::MAP) {
            // @note Writers can override the MAP storage layout at write time.
            // Only the file metadata reliably indicates whether a file uses shared shredding.
            // TODO(xinyu.lxy): Open data files during planning to verify the MAP layout.
            // The extra I/O will increase planning latency.
            PAIMON_ASSIGN_OR_RAISE(MapStorageLayout layout,
                                   options_.GetMapStorageLayout(field->name()));
            if (layout == MapStorageLayout::SHARED_SHREDDING) {
                return false;
            }
        }
    }
    // TODO(xinyu.lxy): Support nested subfield projections in external readers.
    PAIMON_ASSIGN_OR_RAISE(
        bool has_nested_projection,
        NestedProjectionUtils::HasNestedSubfieldProjection(table_arrow_schema, read_schema));
    return !has_nested_projection;
}

Result<bool> SplitReadDescriptorBuilder::Impl::BuildFileDescriptors(
    const DataSplitImpl& data_split, const FileReaderCapabilities& capabilities,
    SplitReadDescriptor::Impl* split_descriptor) const {
    const auto& files = data_split.DataFiles();
    const auto& deletion_files = data_split.DeletionFiles();
    PAIMON_ASSIGN_OR_RAISE(
        std::shared_ptr<DataFilePathFactory> data_file_path_factory,
        path_factory_->CreateDataFilePathFactory(data_split.Partition(), data_split.Bucket()));
    std::vector<bool> only_filter_key(files.size(), false);
    if (split_descriptor->merge_read_info && read_context_->GetPredicate()) {
        for (const auto& section : split_descriptor->merge_read_info->sections) {
            if (section.sorted_runs.size() <= 1) {
                continue;
            }
            for (const auto& sorted_run : section.sorted_runs) {
                for (size_t file_index : sorted_run.file_indices) {
                    only_filter_key[file_index] = true;
                }
            }
        }
    }
    split_descriptor->files.reserve(files.size());
    for (size_t i = 0; i < files.size(); ++i) {
        const auto deletion_file = deletion_files.empty() ? std::nullopt : deletion_files[i];
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<FileReadDescriptor::Impl> file_descriptor_impl,
                               BuildFileDescriptor(*split_descriptor, only_filter_key[i], files[i],
                                                   deletion_file, data_file_path_factory));
        if (!file_descriptor_impl) {
            return false;
        }
        FileReadDescriptor file_descriptor(std::move(file_descriptor_impl));
        if (!capabilities.SupportsFile(file_descriptor)) {
            return false;
        }
        split_descriptor->files.push_back(std::move(file_descriptor));
    }
    return true;
}

Result<std::unique_ptr<MergeReadInfo>> SplitReadDescriptorBuilder::Impl::BuildMergeReadInfo(
    const DataSplitImpl& data_split, const std::vector<DataField>& trimmed_primary_key_fields,
    const FileReaderCapabilities& capabilities) const {
    PAIMON_ASSIGN_OR_RAISE(std::vector<DataField> sequence_fields,
                           table_schema_.GetFields(options_.GetSequenceField()));
    const auto& deletion_files = data_split.DeletionFiles();
    auto merge_spec_impl = std::make_unique<MergeSpec::Impl>();
    merge_spec_impl->merge_engine = options_.GetMergeEngine();
    merge_spec_impl->primary_key_schema =
        DataField::ConvertDataFieldsToArrowSchema(trimmed_primary_key_fields);
    merge_spec_impl->sequence_field_schema =
        DataField::ConvertDataFieldsToArrowSchema(sequence_fields);
    merge_spec_impl->sequence_field_sort_order = options_.GetSequenceFieldSortOrder();
    merge_spec_impl->ignore_delete = options_.IgnoreDelete();
    merge_spec_impl->use_lookup_merge = options_.GetLookupStrategy().UseLookupMerge();
    merge_spec_impl->has_deletion_vector =
        std::any_of(deletion_files.begin(), deletion_files.end(),
                    [](const auto& deletion_file) { return deletion_file.has_value(); });
    MergeSpec merge_spec(std::move(merge_spec_impl));
    if (!capabilities.SupportsMerge(merge_spec)) {
        return std::unique_ptr<MergeReadInfo>();
    }
    PAIMON_ASSIGN_OR_RAISE(std::vector<Section> sections,
                           BuildSections(data_split.DataFiles(), trimmed_primary_key_fields));
    return std::make_unique<MergeReadInfo>(
        MergeReadInfo{std::move(merge_spec), std::move(sections)});
}

Result<const Projection*> SplitReadDescriptorBuilder::Impl::GetProjection(
    int64_t schema_id, const SplitReadDescriptor::Impl& split_descriptor,
    bool only_filter_key) const {
    const auto cache_key = std::make_tuple(schema_id, split_descriptor.read_type, only_filter_key);
    {
        std::shared_lock<std::shared_mutex> lock(projection_mutex_);
        auto it = projections_.find(cache_key);
        if (it != projections_.end()) {
            return it->second.get();
        }
    }

    // Keep schema I/O and projection construction outside the cache lock.
    auto write_schema = read_context_->GetTableSchema();
    if (write_schema->Id() != schema_id) {
        PAIMON_ASSIGN_OR_RAISE(write_schema, schema_manager_->ReadSchema(schema_id));
        if (!write_schema || write_schema->Id() != schema_id) {
            return Status::Invalid("Unexpected writer schema ID");
        }
    }
    PAIMON_ASSIGN_OR_RAISE(
        std::unique_ptr<Projection> projection,
        CreateProjection(*write_schema, split_descriptor.read_schema, only_filter_key));
    std::unique_lock<std::shared_mutex> lock(projection_mutex_);
    return projections_.try_emplace(cache_key, std::move(projection)).first->second.get();
}

Result<std::unique_ptr<Projection>> SplitReadDescriptorBuilder::Impl::CreateProjection(
    const TableSchema& write_schema, const std::shared_ptr<arrow::Schema>& read_schema,
    bool only_filter_key) const {
    if (write_schema.PartitionKeys() != table_schema_.PartitionKeys() ||
        write_schema.PrimaryKeys() != table_schema_.PrimaryKeys()) {
        return std::unique_ptr<Projection>();
    }
    auto read_predicate = read_context_->GetPredicate();
    if (only_filter_key) {
        PAIMON_ASSIGN_OR_RAISE(read_predicate, PrimaryKeyTableUtils::ExtractKeyPredicate(
                                                   table_schema_, read_predicate));
    }
    auto file_schema = write_schema.LogicalArrowSchema();
    if (!write_schema.PrimaryKeys().empty()) {
        file_schema = SpecialFields::CompleteSequenceAndValueKindField(file_schema);
    }

    PAIMON_ASSIGN_OR_RAISE(
        std::unique_ptr<FieldMappingBuilder> field_mapping_builder,
        FieldMappingBuilder::Create(read_context_->GetReadSchemaPlan()->GetSourceSchema(),
                                    read_schema, table_schema_.PartitionKeys(), read_predicate));
    PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<FieldMapping> field_mapping,
                           field_mapping_builder->CreateFieldMapping(file_schema));
    auto projection = BuildFieldProjection(*field_mapping, read_schema->num_fields());
    if (projection) {
        PAIMON_RETURN_NOT_OK(BuildProjectionPredicates(
            write_schema, field_mapping->non_partition_info.non_partition_filter,
            projection.get()));
    }
    return projection;
}

Result<std::shared_ptr<arrow::Schema>> SplitReadDescriptorBuilder::Impl::BuildMergeReadSchema(
    const std::vector<DataField>& trimmed_primary_key_fields) const {
    auto read_schema = read_context_->GetReadSchema();
    PAIMON_ASSIGN_OR_RAISE(std::vector<DataField> required_fields,
                           DataField::ConvertArrowSchemaToDataFields(read_schema));
    // Keep requested columns in place and append missing merge inputs in logical order.
    for (const auto& primary_key_field : trimmed_primary_key_fields) {
        if (read_schema->GetFieldIndex(primary_key_field.Name()) < 0) {
            required_fields.push_back(primary_key_field);
        }
    }
    PAIMON_RETURN_NOT_OK(
        PrimaryKeyTableUtils::CompleteSequenceFields(table_schema_, options_, &required_fields));
    for (const auto& field : {SpecialFields::SequenceNumber(), SpecialFields::ValueKind()}) {
        if (read_schema->GetFieldIndex(field.Name()) < 0) {
            required_fields.push_back(field);
        }
    }
    arrow::FieldVector fields = read_schema->fields();
    fields.reserve(required_fields.size());
    for (size_t i = fields.size(); i < required_fields.size(); ++i) {
        fields.push_back(DataField::ConvertDataFieldToArrowField(required_fields[i]));
    }
    return arrow::schema(std::move(fields), read_schema->metadata());
}

Status SplitReadDescriptorBuilder::Impl::BuildProjectionPredicates(
    const TableSchema& write_schema, const std::shared_ptr<Predicate>& non_partition_filter,
    Projection* projection) const {
    // FieldMapping rewrites names and literals for historical schemas. Rebase the
    // predicate a second time from the full writer schema to the projected file columns.
    PAIMON_ASSIGN_OR_RAISE(
        projection->push_down_predicate,
        PredicateUtils::CreatePickedFieldFilter(
            non_partition_filter,
            ObjectUtils::CreateIdentifierToIndexMap(projection->file_read_schema->field_names())));
    if (projection->push_down_predicate && options_.FileIndexReadEnabled()) {
        auto field_name_mapping = FieldMappingBuilder::CreateFieldNameMapping(
            table_schema_.Fields(), write_schema.Fields());
        PAIMON_ASSIGN_OR_RAISE(
            OptionsMap file_index_options,
            FileIndexOptions::RewriteFieldNames(options_.ToMap(), field_name_mapping));
        projection->file_index_options =
            std::make_shared<const OptionsMap>(std::move(file_index_options));
        projection->write_schema = write_schema.LogicalArrowSchema();
        // File indexes use the writer's column order, without the merge system columns.
        PAIMON_ASSIGN_OR_RAISE(
            projection->file_index_predicate,
            PredicateUtils::CreatePickedFieldFilter(
                non_partition_filter,
                ObjectUtils::CreateIdentifierToIndexMap(projection->write_schema->field_names())));
    }
    return Status::OK();
}

Result<std::unique_ptr<FileReadDescriptor::Impl>>
SplitReadDescriptorBuilder::Impl::BuildFileDescriptor(
    const SplitReadDescriptor::Impl& split_descriptor, bool only_filter_key,
    const std::shared_ptr<DataFileMeta>& data_file,
    const std::optional<DeletionFile>& deletion_file,
    const std::shared_ptr<DataFilePathFactory>& data_file_path_factory) const {
    PAIMON_ASSIGN_OR_RAISE(std::string file_format, data_file->FileFormat());
    if (deletion_file &&
        (deletion_file->path.empty() || deletion_file->offset < 0 || deletion_file->length <= 0 ||
         (deletion_file->cardinality && (*deletion_file->cardinality < 0 ||
                                         *deletion_file->cardinality > data_file->row_count)))) {
        return Status::Invalid("Invalid deletion file metadata: ", data_file->file_name);
    }
    PAIMON_ASSIGN_OR_RAISE(const Projection* projection,
                           GetProjection(data_file->schema_id, split_descriptor, only_filter_key));
    if (!projection) {
        return std::unique_ptr<FileReadDescriptor::Impl>();
    }
    auto file_descriptor = std::make_unique<FileReadDescriptor::Impl>(
        data_file->ToSimpleDataFileMeta(data_file_path_factory->Parent()));
    file_descriptor->file_format = std::move(file_format);
    file_descriptor->file_read_schema = projection->file_read_schema;
    file_descriptor->field_mapping = projection->field_mapping;
    file_descriptor->push_down_predicate = projection->push_down_predicate;
    file_descriptor->deletion_file = deletion_file;
    file_descriptor->pool = read_context_->GetMemoryPool();
    file_descriptor->fs = options_.GetFileSystem();
    if (projection->file_index_predicate) {
        file_descriptor->file_index_predicate = projection->file_index_predicate;
        file_descriptor->file_index_options = projection->file_index_options;
        file_descriptor->write_schema = projection->write_schema;
        file_descriptor->data_file_path_factory = data_file_path_factory;
        file_descriptor->data_file = data_file;
    }
    return file_descriptor;
}

}  // namespace paimon
