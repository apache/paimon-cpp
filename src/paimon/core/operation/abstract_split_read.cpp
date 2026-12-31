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

#include "paimon/core/operation/abstract_split_read.h"

#include <algorithm>
#include <cassert>
#include <cstddef>
#include <future>
#include <map>
#include <set>
#include <utility>

#include "arrow/c/abi.h"
#include "arrow/c/bridge.h"
#include "arrow/type.h"
#include "fmt/format.h"
#include "paimon/common/data/blob_defs.h"
#include "paimon/common/data/blob_utils.h"
#include "paimon/common/data/shredding/map_shared_shredding_read_plan_factory.h"
#include "paimon/common/data/shredding/map_shared_shredding_utils.h"
#include "paimon/common/data/shredding/shredding_file_reader.h"
#include "paimon/common/data/variant/variant_access_utils.h"
#include "paimon/common/data/variant/variant_shredding_read_plan_factory.h"
#include "paimon/common/data/variant/variant_type_utils.h"
#include "paimon/common/executor/future.h"
#include "paimon/common/executor/reader_build_executor.h"
#include "paimon/common/file_index/bitmap/apply_bitmap_index_batch_reader.h"
#include "paimon/common/reader/blob_read_context.h"
#include "paimon/common/reader/complete_index_score_file_batch_reader.h"
#include "paimon/common/reader/data_file_reader_factory.h"
#include "paimon/common/reader/delegating_prefetch_reader.h"
#include "paimon/common/reader/late_materializing_reader_builder.h"
#include "paimon/common/reader/predicate_batch_reader.h"
#include "paimon/common/reader/prefetch_file_batch_reader_impl.h"
#include "paimon/common/table/special_fields.h"
#include "paimon/common/types/data_field.h"
#include "paimon/common/utils/arrow/status_utils.h"
#include "paimon/common/utils/object_utils.h"
#include "paimon/common/utils/string_utils.h"
#include "paimon/core/deletionvectors/apply_deletion_vector_batch_reader.h"
#include "paimon/core/deletionvectors/bitmap64_deletion_vector.h"
#include "paimon/core/deletionvectors/bitmap_deletion_vector.h"
#include "paimon/core/io/complete_row_tracking_fields_reader.h"
#include "paimon/core/io/data_file_meta.h"
#include "paimon/core/io/data_file_path_factory.h"
#include "paimon/core/io/field_mapping_reader.h"
#include "paimon/core/io/file_index_evaluator.h"
#include "paimon/core/io/file_index_options.h"
#include "paimon/core/io/vector_file_batch_reader.h"
#include "paimon/core/operation/internal_read_context.h"
#include "paimon/core/partition/partition_info.h"
#include "paimon/core/schema/table_schema.h"
#include "paimon/core/table/source/data_split_impl.h"
#include "paimon/core/utils/field_mapping.h"
#include "paimon/core/utils/nested_projection_utils.h"
#include "paimon/file_index/file_index_result.h"
#include "paimon/format/file_format.h"
#include "paimon/format/file_format_factory.h"
#include "paimon/fs/file_system.h"
#include "paimon/predicate/predicate_utils.h"
#include "paimon/status.h"
#include "paimon/utils/roaring_bitmap32.h"

namespace paimon {
class BinaryRow;
class Executor;
class FileStorePathFactory;
class MemoryPool;
class Predicate;

namespace {

bool FieldMayNeedShredding(const std::shared_ptr<arrow::Field>& field) {
    if (!field || !field->type()) {
        return false;
    }
    if (field->type()->id() == arrow::Type::MAP ||
        NestedProjectionUtils::IsMapSharedShreddingAccessField(field) ||
        VariantTypeUtils::IsVariantField(field) ||
        VariantAccessUtils::IsVariantAccessType(field->type())) {
        return true;
    }
    for (const auto& child : field->type()->fields()) {
        if (FieldMayNeedShredding(child)) {
            return true;
        }
    }
    return false;
}

bool MayNeedShredding(const std::shared_ptr<arrow::Schema>& read_schema) {
    if (!read_schema) {
        return false;
    }
    for (const auto& field : read_schema->fields()) {
        if (FieldMayNeedShredding(field)) {
            return true;
        }
    }
    return false;
}

}  // namespace

bool AbstractSplitRead::HasFileIndex(const std::shared_ptr<DataFileMeta>& file_meta) {
    if (!file_meta) {
        return false;
    }
    if (file_meta->embedded_index != nullptr) {
        return true;
    }
    for (const auto& extra_file : file_meta->extra_files) {
        if (extra_file &&
            StringUtils::EndsWith(extra_file.value(), DataFilePathFactory::INDEX_PATH_SUFFIX)) {
            return true;
        }
    }
    return false;
}

AbstractSplitRead::AbstractSplitRead(const std::shared_ptr<FileStorePathFactory>& path_factory,
                                     const std::shared_ptr<InternalReadContext>& context,
                                     std::unique_ptr<SchemaManager>&& schema_manager,
                                     const std::shared_ptr<MemoryPool>& memory_pool,
                                     const std::shared_ptr<Executor>& executor)
    : pool_(memory_pool),
      arrow_pool_(context->GetArrowMemoryPool()),
      executor_(executor),
      path_factory_(path_factory),
      options_(context->GetCoreOptions()),
      raw_read_schema_(context->GetReadSchema()),
      context_(context),
      schema_manager_(std::move(schema_manager)) {}

Result<std::vector<std::unique_ptr<FileBatchReader>>> AbstractSplitRead::CreateRawFileReaders(
    const BinaryRow& partition, const std::vector<std::shared_ptr<DataFileMeta>>& data_files,
    const std::shared_ptr<arrow::Schema>& read_schema, const std::shared_ptr<Predicate>& predicate,
    DeletionVector::Factory dv_factory, const std::optional<std::vector<Range>>& row_ranges,
    const std::shared_ptr<DataFilePathFactory>& data_file_path_factory,
    const std::map<std::string, std::string>& extra_format_options) const {
    PredicateProvider predicate_provider =
        [predicate](const std::shared_ptr<DataFileMeta>&) -> Result<std::shared_ptr<Predicate>> {
        return predicate;
    };
    return CreateRawFileReadersWithPredicateProvider(
        partition, data_files, read_schema, std::move(predicate_provider), dv_factory, row_ranges,
        data_file_path_factory, extra_format_options);
}

Result<std::vector<std::unique_ptr<FileBatchReader>>>
AbstractSplitRead::CreateRawFileReadersWithPredicateProvider(
    const BinaryRow& partition, const std::vector<std::shared_ptr<DataFileMeta>>& data_files,
    const std::shared_ptr<arrow::Schema>& read_schema, PredicateProvider predicate_provider,
    DeletionVector::Factory dv_factory, const std::optional<std::vector<Range>>& row_ranges,
    const std::shared_ptr<DataFilePathFactory>& data_file_path_factory,
    const std::map<std::string, std::string>& extra_format_options) const {
    PAIMON_ASSIGN_OR_RAISE(std::vector<RawFileReaderWithMeta> readers_with_meta,
                           CreateRawFileReadersWithMetaImpl(
                               partition, data_files, read_schema, std::move(predicate_provider),
                               dv_factory, row_ranges, data_file_path_factory, extra_format_options,
                               /*attach_blob_context=*/false));
    std::vector<std::unique_ptr<FileBatchReader>> raw_file_readers;
    raw_file_readers.reserve(readers_with_meta.size());
    for (auto& reader_with_meta : readers_with_meta) {
        raw_file_readers.push_back(std::move(reader_with_meta.reader));
    }
    return raw_file_readers;
}

Result<std::vector<AbstractSplitRead::RawFileReaderWithMeta>>
AbstractSplitRead::CreateRawFileReadersWithMeta(
    const BinaryRow& partition, const std::vector<std::shared_ptr<DataFileMeta>>& data_files,
    const std::shared_ptr<arrow::Schema>& read_schema, const std::shared_ptr<Predicate>& predicate,
    DeletionVector::Factory dv_factory, const std::optional<std::vector<Range>>& row_ranges,
    const std::shared_ptr<DataFilePathFactory>& data_file_path_factory,
    const std::map<std::string, std::string>& extra_format_options,
    bool attach_blob_context) const {
    PredicateProvider predicate_provider =
        [predicate](const std::shared_ptr<DataFileMeta>&) -> Result<std::shared_ptr<Predicate>> {
        return predicate;
    };
    return CreateRawFileReadersWithMetaImpl(
        partition, data_files, read_schema, std::move(predicate_provider), dv_factory, row_ranges,
        data_file_path_factory, extra_format_options, attach_blob_context);
}

Result<std::shared_ptr<Predicate>> AbstractSplitRead::CreatePushDownPredicate(
    const std::shared_ptr<Predicate>& predicate) const {
    if (!predicate || !options_.RowTrackingEnabled()) {
        return predicate;
    }
    // Row tracking fills missing or null values from file metadata. Primary-key tables store
    // _SEQUENCE_NUMBER directly and never enable row tracking.
    static const std::set<std::string> kRowTrackingFields = {
        SpecialFields::RowId().Name(), SpecialFields::SequenceNumber().Name()};
    return PredicateUtils::ExcludePredicateWithFields(predicate, kRowTrackingFields);
}

Result<std::vector<AbstractSplitRead::RawFileReaderWithMeta>>
AbstractSplitRead::CreateRawFileReadersWithMetaImpl(
    const BinaryRow& partition, const std::vector<std::shared_ptr<DataFileMeta>>& data_files,
    const std::shared_ptr<arrow::Schema>& read_schema, PredicateProvider predicate_provider,
    DeletionVector::Factory dv_factory, const std::optional<std::vector<Range>>& row_ranges,
    const std::shared_ptr<DataFilePathFactory>& data_file_path_factory,
    const std::map<std::string, std::string>& extra_format_options,
    bool attach_blob_context) const {
    if (data_files.empty()) {
        return std::vector<RawFileReaderWithMeta>();
    }
    if (!predicate_provider) {
        return Status::Invalid("file predicate provider is null");
    }

    auto create_reader =
        [&](const std::shared_ptr<DataFileMeta>& file) -> Result<RawFileReaderWithMeta> {
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<Predicate> predicate, predicate_provider(file));
        if (context_->EnablePreciseFileIndexEvaluate()) {
            PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<FileBatchReader> reader,
                                   CreatePreciseFileIndexReader(
                                       partition, file, read_schema, predicate, dv_factory,
                                       row_ranges, data_file_path_factory, extra_format_options));
            return RawFileReaderWithMeta{file, std::move(reader)};
        }
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<Predicate> push_down_predicate,
                               CreatePushDownPredicate(predicate));
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<FieldMappingBuilder> field_mapping_builder,
                               FieldMappingBuilder::Create(
                                   context_->GetReadSchemaPlan()->GetSourceSchema(), read_schema,
                                   context_->GetPartitionKeys(), push_down_predicate));
        return CreateRawFileReader(partition, file, field_mapping_builder.get(), dv_factory,
                                   row_ranges, data_file_path_factory, extra_format_options,
                                   attach_blob_context);
    };

    std::vector<RawFileReaderWithMeta> raw_file_readers;
    raw_file_readers.reserve(data_files.size());
    const uint32_t parallel_num =
        static_cast<uint32_t>(std::min<size_t>(kReaderBuildMaxParallelNum, data_files.size()));
    if (parallel_num <= 1) {
        for (const auto& file : data_files) {
            PAIMON_ASSIGN_OR_RAISE(RawFileReaderWithMeta file_reader, create_reader(file));
            if (file_reader.reader) {
                raw_file_readers.push_back(std::move(file_reader));
            }
        }
        return std::move(raw_file_readers);
    }

    // Opening a file, reading its footer and building the reader is mostly waiting on remote
    // I/O, so files are built concurrently. The tasks only reference locals of this frame,
    // which stay alive because CollectAll below drains every future before returning.
    std::shared_ptr<Executor> build_executor = GetReaderBuildExecutor();
    std::vector<std::future<Result<RawFileReaderWithMeta>>> futures;
    futures.reserve(data_files.size());
    for (const auto& file : data_files) {
        futures.push_back(
            Via(build_executor.get(), [file, &create_reader]() { return create_reader(file); }));
    }
    // Readers keep the file order of the split, and CollectAll preserves the submit order.
    Status first_error;
    for (auto& built : CollectAll(futures)) {
        if (!built.ok()) {
            if (first_error.ok()) {
                first_error = built.status();
            }
            continue;
        }
        RawFileReaderWithMeta file_reader = std::move(built).value();
        if (file_reader.reader) {
            raw_file_readers.push_back(std::move(file_reader));
        }
    }
    PAIMON_RETURN_NOT_OK(first_error);
    return std::move(raw_file_readers);
}

Result<std::unique_ptr<FileBatchReader>> AbstractSplitRead::ApplyIndexAndDvReaderIfNeeded(
    std::unique_ptr<FileBatchReader>&& file_reader, const std::shared_ptr<DataFileMeta>& file,
    const std::shared_ptr<arrow::Schema>& data_schema,
    const std::shared_ptr<arrow::Schema>& read_schema, const std::shared_ptr<Predicate>& predicate,
    DeletionVector::Factory dv_factory, const std::optional<std::vector<Range>>& row_ranges,
    const std::shared_ptr<DataFilePathFactory>& data_file_path_factory,
    const std::map<std::string, std::string>& file_index_options) const {
    std::shared_ptr<DeletionVector> deletion_vector;
    if (dv_factory) {
        PAIMON_ASSIGN_OR_RAISE(deletion_vector, dv_factory(file->file_name));
    }
    // Existing files can still contain DV64 after the table option is changed to false.
    if (context_->GetRealtimeContext() && !options_.GetRealtimeDeduplicateKeyFields().empty() &&
        dynamic_cast<Bitmap64DeletionVector*>(deletion_vector.get()) != nullptr) {
        return Status::Invalid(
            "real-time deduplicate mode does not support bitmap64 deletion "
            "vectors in existing data files");
    }
    std::shared_ptr<FileIndexResult> file_index_result;
    if (predicate && options_.FileIndexReadEnabled() && data_schema != nullptr &&
        HasFileIndex(file) &&
        dynamic_cast<Bitmap64DeletionVector*>(deletion_vector.get()) == nullptr) {
        PAIMON_ASSIGN_OR_RAISE(
            std::unique_ptr<FileIndexEvaluator> evaluator,
            FileIndexEvaluator::Create(data_schema, file_index_options, data_file_path_factory,
                                       file, options_.GetFileSystem(), /*cache=*/nullptr, pool_));
        // File indexes only cover the file fields, not virtual system fields.
        PAIMON_ASSIGN_OR_RAISE(
            std::shared_ptr<Predicate> index_predicate,
            PredicateUtils::CreatePickedFieldFilter(
                predicate, ObjectUtils::CreateIdentifierToIndexMap(data_schema->field_names())));
        PAIMON_ASSIGN_OR_RAISE(file_index_result, evaluator->Evaluate(index_predicate));
        PAIMON_ASSIGN_OR_RAISE(bool is_remain, file_index_result->IsRemain());
        if (!is_remain) {
            return std::unique_ptr<FileBatchReader>();
        }
    }

    // prepare selection bitmap for index
    const RoaringBitmap32* selection = nullptr;
    if (auto* bitmap_file_index = dynamic_cast<BitmapIndexResult*>(file_index_result.get())) {
        PAIMON_ASSIGN_OR_RAISE(selection, bitmap_file_index->GetBitmap());
    }

    // narrow the selection to the file-local row positions of an indexed split
    std::optional<RoaringBitmap32> row_ranges_selection;
    if (row_ranges) {
        RoaringBitmap32 row_ranges_bitmap;
        for (const Range& range : row_ranges.value()) {
            row_ranges_bitmap.AddRange(static_cast<int32_t>(range.from),
                                       static_cast<int32_t>(range.to + 1));
        }
        row_ranges_selection = selection ? RoaringBitmap32::And(*selection, row_ranges_bitmap)
                                         : std::move(row_ranges_bitmap);
        selection = &row_ranges_selection.value();
    }

    // prepare deletion bitmap for deletion vector
    const RoaringBitmap32* deletion = nullptr;
    if (auto* bitmap_dv = dynamic_cast<BitmapDeletionVector*>(deletion_vector.get())) {
        deletion = bitmap_dv->GetBitmap();
    }

    // merge deletion and bitmap index selection
    std::optional<RoaringBitmap32> actual_selection;
    if (selection && deletion) {
        actual_selection = RoaringBitmap32::AndNot(*selection, *deletion);
    } else if (selection) {
        actual_selection = *selection;
    } else if (deletion) {
        PAIMON_ASSIGN_OR_RAISE(uint64_t num_rows, file_reader->GetNumberOfRows());
        if (num_rows > RoaringBitmap32::MAX_VALUE) {
            return Status::Invalid(fmt::format(
                "Cannot flip Bitmap32 deletion vector for file {} with {} rows, maximum is {}",
                file->file_name, num_rows, RoaringBitmap32::MAX_VALUE));
        }
        actual_selection = *deletion;
        actual_selection->Flip(0, static_cast<int32_t>(num_rows));
    }

    if (actual_selection && actual_selection->IsEmpty()) {
        return std::unique_ptr<FileBatchReader>();
    }

    PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<FileBatchReader> reader,
                           ApplyBitmapSelection(std::move(file_reader), read_schema, predicate,
                                                std::move(actual_selection)));

    if (deletion_vector && !deletion && !deletion_vector->IsEmpty()) {
        reader =
            std::make_unique<ApplyDeletionVectorBatchReader>(std::move(reader), deletion_vector);
    }
    return reader;
}

Result<std::unique_ptr<FileBatchReader>> AbstractSplitRead::ApplyBitmapSelection(
    std::unique_ptr<FileBatchReader>&& file_reader,
    const std::shared_ptr<arrow::Schema>& read_schema, const std::shared_ptr<Predicate>& predicate,
    std::optional<RoaringBitmap32> selection) {
    ::ArrowSchema c_read_schema;
    PAIMON_RETURN_NOT_OK_FROM_ARROW(arrow::ExportSchema(*read_schema, &c_read_schema));
    PAIMON_RETURN_NOT_OK(file_reader->SetReadSchema(&c_read_schema, predicate, selection));
    if (!file_reader->SupportPreciseBitmapSelection() && selection) {
        return std::make_unique<ApplyBitmapIndexBatchReader>(std::move(file_reader),
                                                             std::move(selection).value());
    }
    return std::move(file_reader);
}

Result<AbstractSplitRead::RawFileReaderWithMeta> AbstractSplitRead::CreateRawFileReader(
    const BinaryRow& partition, const std::shared_ptr<DataFileMeta>& file,
    const FieldMappingBuilder* field_mapping_builder, DeletionVector::Factory dv_factory,
    const std::optional<std::vector<Range>>& row_ranges,
    const std::shared_ptr<DataFilePathFactory>& data_file_path_factory,
    const std::map<std::string, std::string>& extra_format_options,
    bool attach_blob_context) const {
    PAIMON_ASSIGN_OR_RAISE(std::string data_file_identifier, file->FileFormat());
    PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<ReaderBuilder> reader_builder,
                           PrepareReaderBuilder(data_file_identifier, extra_format_options));
    auto blob_context = attach_blob_context ? std::make_shared<BlobReadContext>() : nullptr;
    PAIMON_ASSIGN_OR_RAISE(
        std::unique_ptr<FileBatchReader> reader,
        CreateFieldMappingReader(std::move(reader_builder), file, partition, field_mapping_builder,
                                 dv_factory, row_ranges, data_file_path_factory,
                                 /*exact_selection=*/nullptr, blob_context));
    return RawFileReaderWithMeta{file, std::move(reader), std::move(blob_context)};
}

Result<std::unique_ptr<FileBatchReader>> AbstractSplitRead::CreatePreciseFileIndexReader(
    const BinaryRow& partition, const std::shared_ptr<DataFileMeta>& file,
    const std::shared_ptr<arrow::Schema>& read_schema, const std::shared_ptr<Predicate>& predicate,
    DeletionVector::Factory dv_factory, const std::optional<std::vector<Range>>& row_ranges,
    const std::shared_ptr<DataFilePathFactory>& path_factory,
    const std::map<std::string, std::string>& extra_format_options) const {
    return Status::NotImplemented("This read path does not support file predicate evaluation");
}

bool AbstractSplitRead::NeedCompleteRowTrackingFields(
    bool row_tracking_enabled, const std::shared_ptr<arrow::Schema>& read_schema) {
    if (row_tracking_enabled &&
        (read_schema->GetFieldIndex(SpecialFields::RowId().Name()) != -1 ||
         read_schema->GetFieldIndex(SpecialFields::SequenceNumber().Name()) != -1)) {
        return true;
    }
    return false;
}
Result<std::unique_ptr<BatchReader>> AbstractSplitRead::ApplyPredicateFilterIfNeeded(
    std::unique_ptr<BatchReader>&& reader, const std::shared_ptr<Predicate>& predicate) const {
    // Precise readers already evaluated the full predicate before materializing selected rows.
    if (context_->EnablePreciseFileIndexEvaluate() || !context_->EnablePredicateFilter() ||
        predicate == nullptr) {
        return std::move(reader);
    }
    return PredicateBatchReader::Create(std::move(reader), predicate, arrow_pool_);
}

DataFileReadOptions AbstractSplitRead::BuildDataFileReadOptions() const {
    DataFileReadOptions read_options;
    read_options.cache = options_.GetCache();
    read_options.read_batch_size = options_.GetReadBatchSize();
    read_options.prefetch_enabled = context_->EnablePrefetch();
    read_options.prefetch_max_parallel_num = context_->GetPrefetchMaxParallelNum();
    read_options.prefetch_batch_count = context_->GetPrefetchBatchCount();
    read_options.adaptive_prefetch_strategy = options_.EnableAdaptivePrefetchStrategy();
    read_options.read_ahead_cache_enabled = context_->ReadAheadCacheEnabled();
    read_options.cache_config = context_->GetCacheConfig();
    read_options.prefetch_io_metrics_enabled = options_.PrefetchIoMetricsEnabled();
    read_options.warmup_level = context_->GetWarmupLevel();
    return read_options;
}

Result<std::unique_ptr<ReaderBuilder>> AbstractSplitRead::PrepareReaderBuilder(
    const std::string& format_identifier,
    const std::map<std::string, std::string>& extra_format_options) const {
    return DataFileReaderFactory::CreateReaderBuilder(format_identifier, options_.ToMap(),
                                                      extra_format_options,
                                                      BuildDataFileReadOptions(), pool_);
}

Result<std::unique_ptr<FileBatchReader>> AbstractSplitRead::CreateFileBatchReader(
    const std::string& file_format_identifier, const std::string& data_file_path,
    int64_t data_file_size, std::unique_ptr<ReaderBuilder> reader_builder) const {
    if (context_->EnableLateMaterializing()) {
        reader_builder = std::make_unique<LateMaterializingReaderBuilder>(std::move(reader_builder),
                                                                          arrow_pool_);
    }
    return DataFileReaderFactory::Open(file_format_identifier, data_file_path, data_file_size,
                                       reader_builder.get(), BuildDataFileReadOptions(),
                                       options_.GetFileSystem(), executor_, pool_, arrow_pool_);
}

Result<std::unique_ptr<FileBatchReader>> AbstractSplitRead::OpenRowGroupFilterReader(
    const std::shared_ptr<DataFileMeta>& file,
    const DataFilePathFactory& data_file_path_factory) const {
    PAIMON_ASSIGN_OR_RAISE(std::string format_identifier, file->FileFormat());
    PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<ReaderBuilder> reader_builder,
                           PrepareReaderBuilder(format_identifier, /*extra_format_options=*/{}));
    if (!dynamic_cast<RowGroupFilterReaderBuilder*>(reader_builder.get())) {
        return std::unique_ptr<FileBatchReader>();
    }
    return CreateFileBatchReader(format_identifier, data_file_path_factory.ToPath(file),
                                 file->file_size, std::move(reader_builder));
}

Result<std::unique_ptr<FileBatchReader>> AbstractSplitRead::ConfigureOpenedFileReader(
    const BinaryRow& partition, const std::shared_ptr<DataFileMeta>& file,
    const std::shared_ptr<arrow::Schema>& read_schema, DeletionVector::Factory dv_factory,
    const std::optional<std::vector<Range>>& row_ranges,
    const std::shared_ptr<DataFilePathFactory>& data_file_path_factory,
    std::unique_ptr<FileBatchReader> file_reader) const {
    PAIMON_ASSIGN_OR_RAISE(
        std::unique_ptr<FieldMappingBuilder> field_mapping_builder,
        FieldMappingBuilder::Create(context_->GetReadSchemaPlan()->GetSourceSchema(), read_schema,
                                    context_->GetPartitionKeys(), /*predicate=*/nullptr));
    return CreateFieldMappingReader(
        std::move(file_reader), file, partition, field_mapping_builder.get(), dv_factory,
        row_ranges, data_file_path_factory, /*exact_selection=*/nullptr, /*blob_context=*/nullptr);
}

Result<std::unique_ptr<FieldMappingReader>> AbstractSplitRead::CreateFieldMappingReader(
    ReaderSource source, const std::shared_ptr<DataFileMeta>& file_meta, const BinaryRow& partition,
    const FieldMappingBuilder* field_mapping_builder, DeletionVector::Factory dv_factory,
    const std::optional<std::vector<Range>>& row_ranges,
    const std::shared_ptr<DataFilePathFactory>& data_file_path_factory,
    const RoaringBitmap32* exact_selection, std::shared_ptr<BlobReadContext> blob_context) const {
    std::shared_ptr<TableSchema> data_schema;
    if (file_meta->schema_id == context_->GetTableSchema()->Id()) {
        data_schema = context_->GetTableSchema();
    } else {
        // load schema to get data schema
        PAIMON_ASSIGN_OR_RAISE(data_schema, schema_manager_->ReadSchema(file_meta->schema_id));
    }
    std::unique_ptr<FieldMapping> field_mapping;
    if (!data_schema->PrimaryKeys().empty()) {
        const std::vector<DataField> prefix_fields = {SpecialFields::SequenceNumber(),
                                                      SpecialFields::ValueKind()};
        // PK files store every BLOB reference inline, including array elements and map values.
        // Keep the original fields for tables without BLOBs to avoid copying wide schemas.
        const auto& fields = data_schema->Fields();
        std::vector<std::string> blob_inline_fields;
        for (const auto& field : fields) {
            if (BlobUtils::IsAnyBlobField(field.ArrowField())) {
                blob_inline_fields.push_back(field.Name());
            }
        }
        std::vector<DataField> file_fields;
        if (!blob_inline_fields.empty()) {
            file_fields = BlobUtils::ConvertBlobInlineDataFields(fields, blob_inline_fields);
        }
        PAIMON_ASSIGN_OR_RAISE(
            field_mapping, field_mapping_builder->CreateFieldMappingWithPrefixFields(
                               prefix_fields, blob_inline_fields.empty() ? fields : file_fields));
    } else {
        PAIMON_ASSIGN_OR_RAISE(
            std::vector<DataField> projected_data_fields,
            ProjectFieldsForRowTrackingAndDataEvolution(data_schema, file_meta->write_cols));
        // Inline storage follows the schema that wrote the file, including after schema evolution.
        PAIMON_ASSIGN_OR_RAISE(std::vector<std::string> blob_inline_fields,
                               CoreOptions::ResolveBlobInlineFields(data_schema->Options()));
        if (!blob_inline_fields.empty()) {
            projected_data_fields =
                BlobUtils::ConvertBlobInlineDataFields(projected_data_fields, blob_inline_fields);
        }
        PAIMON_ASSIGN_OR_RAISE(field_mapping,
                               field_mapping_builder->CreateFieldMapping(projected_data_fields));
    }

    auto read_schema = DataField::ConvertDataFieldsToArrowSchema(
        field_mapping->non_partition_info.non_partition_data_schema);

    const bool is_video = BlobUtils::IsVideoFile(file_meta->file_name);
    std::shared_ptr<arrow::Field> required_field;
    const bool complete_tracking =
        NeedCompleteRowTrackingFields(options_.RowTrackingEnabled(), read_schema);
    if (is_video && (complete_tracking || read_schema->num_fields() == 0) &&
        std::none_of(read_schema->fields().begin(), read_schema->fields().end(),
                     BlobUtils::IsAnyBlobField)) {
        if (!file_meta->write_cols || file_meta->write_cols->size() != 1) {
            return Status::Invalid("video file requires one physical column");
        }
        // The video reader needs a physical BLOB even when only metadata is requested.
        required_field = BlobUtils::ToArrowField(file_meta->write_cols->front(), true);
        if (!blob_context) {
            blob_context = std::make_shared<BlobReadContext>();
            if (read_schema->GetFieldIndex(SpecialFields::SequenceNumber().Name()) >= 0) {
                blob_context->placeholder_only = true;
            } else {
                // Row IDs, missing fields and partition values depend only on row positions.
                blob_context->request = BlobBatchRequest{options_.GetReadBatchSize(), false};
            }
        }
    }
    std::unique_ptr<FileBatchReader> file_reader;
    if (auto* opened = std::get_if<std::unique_ptr<FileBatchReader>>(&source)) {
        file_reader = std::move(*opened);
    } else {
        auto& reader_builder = std::get<std::unique_ptr<ReaderBuilder>>(source);
        if (blob_context) {
            auto* builder = dynamic_cast<BlobReadContextAwareBuilder*>(reader_builder.get());
            if (!builder) {
                return Status::Invalid(
                    "Blob read context requires a context-aware reader builder.");
            }
            builder->SetBlobReadContext(blob_context);
        }
        auto data_file_path = data_file_path_factory->ToPath(file_meta);
        PAIMON_ASSIGN_OR_RAISE(std::string file_format_identifier, file_meta->FileFormat());
        PAIMON_ASSIGN_OR_RAISE(
            file_reader, CreateFileBatchReader(file_format_identifier, data_file_path,
                                               file_meta->file_size, std::move(reader_builder)));
        if (is_video) {
            PAIMON_ASSIGN_OR_RAISE(uint64_t actual, file_reader->GetNumberOfRows());
            if (file_meta->row_count < 0 || actual != static_cast<uint64_t>(file_meta->row_count)) {
                return Status::Invalid(fmt::format("{}: manifest row count {}, video row count {}",
                                                   data_file_path, file_meta->row_count, actual));
            }
        }
    }
    if (VectorFileBatchReader::ContainsVector(read_schema)) {
        file_reader = std::make_unique<VectorFileBatchReader>(std::move(file_reader), arrow_pool_);
    }
    std::set<int32_t> skip_map_selected_keys_filter_field_ids;
    const bool is_blob_file = BlobUtils::IsBlobFile(file_meta->file_name);
    if (!is_blob_file) {
        std::pair<std::unique_ptr<FileBatchReader>, std::set<int32_t>> shredding_result;
        PAIMON_ASSIGN_OR_RAISE(shredding_result,
                               ApplyShreddingReaderIfNeeded(std::move(file_reader), read_schema));
        file_reader = std::move(shredding_result.first);
        skip_map_selected_keys_filter_field_ids = std::move(shredding_result.second);
    }
    if (complete_tracking || required_field) {
        // A blob file has no self-describing schema: its physical fields are declared by the
        // file meta's write cols instead of queried from the format reader.
        std::optional<std::vector<std::string>> file_field_names;
        if (is_blob_file) {
            file_field_names = file_meta->write_cols;
        }
        file_reader = std::make_unique<CompleteRowTrackingFieldsBatchReader>(
            std::move(file_reader), file_meta->first_row_id, file_meta->max_sequence_number,
            file_field_names, arrow_pool_, std::move(required_field));
    }
    std::unique_ptr<FileBatchReader> final_reader;
    const auto& predicate = field_mapping->non_partition_info.non_partition_filter;
    if (exact_selection) {
        PAIMON_ASSIGN_OR_RAISE(
            final_reader,
            ApplyBitmapSelection(std::move(file_reader), read_schema, predicate, *exact_selection));
    } else {
        std::shared_ptr<arrow::Schema> all_data_schema;
        std::map<std::string, std::string> file_index_options;
        if (predicate && options_.FileIndexReadEnabled() && HasFileIndex(file_meta)) {
            all_data_schema = data_schema->LogicalArrowSchema();
            auto field_name_mapping = FieldMappingBuilder::CreateFieldNameMapping(
                context_->GetTableSchema()->Fields(), data_schema->Fields());
            PAIMON_ASSIGN_OR_RAISE(file_index_options, FileIndexOptions::RewriteFieldNames(
                                                           options_.ToMap(), field_name_mapping));
        }
        PAIMON_ASSIGN_OR_RAISE(final_reader, ApplyIndexAndDvReaderIfNeeded(
                                                 std::move(file_reader), file_meta, all_data_schema,
                                                 read_schema, predicate, dv_factory, row_ranges,
                                                 data_file_path_factory, file_index_options));
    }
    if (!final_reader) {
        // file is skipped by index or dv
        return std::unique_ptr<FieldMappingReader>();
    }

    return FieldMappingReader::Create(
        field_mapping_builder->GetReadFieldCount(), std::move(final_reader), partition,
        std::move(field_mapping), std::move(skip_map_selected_keys_filter_field_ids), arrow_pool_);
}

Result<std::pair<std::unique_ptr<FileBatchReader>, std::set<int32_t>>>
AbstractSplitRead::ApplyShreddingReaderIfNeeded(
    std::unique_ptr<FileBatchReader>&& file_reader,
    const std::shared_ptr<arrow::Schema>& read_schema) const {
    if (!MayNeedShredding(read_schema)) {
        return std::make_pair(std::move(file_reader), std::set<int32_t>());
    }
    PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<::ArrowSchema> file_schema,
                           file_reader->GetFileSchema());
    PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(std::shared_ptr<arrow::Schema> file_arrow_schema,
                                      arrow::ImportSchema(file_schema.get()));

    std::set<int32_t> handled_shared_shredding_field_ids;
    std::map<std::string, std::shared_ptr<ShreddingColumnReadPlan>> plans;
    for (const auto& read_field : read_schema->fields()) {
        const auto& field_name = read_field->name();
        auto file_field = file_arrow_schema->GetFieldByName(field_name);
        if (!file_field) {
            // may exists field _ROW_ID in read schema
            continue;
        }
        std::shared_ptr<arrow::KeyValueMetadata> metadata =
            std::const_pointer_cast<arrow::KeyValueMetadata>(file_field->metadata());
        bool is_shared_shredding_file = MapSharedShreddingUtils::HasShreddingMetadata(metadata);
        bool is_shared_shredding_map_access =
            NestedProjectionUtils::IsMapSharedShreddingAccessField(read_field);
        if (!is_shared_shredding_file && !is_shared_shredding_map_access) {
            // Neither a shared-shredding file field nor a selected-key STRUCT projection.
            continue;
        }

        std::shared_ptr<ShreddingColumnReadPlan> plan;
        if (is_shared_shredding_map_access) {
            if (is_shared_shredding_file) {
                PAIMON_ASSIGN_OR_RAISE(MapSharedShreddingFieldMeta meta,
                                       MapSharedShreddingUtils::DeserializeMetadata(metadata));
                PAIMON_ASSIGN_OR_RAISE(
                    plan, MapSharedShreddingReadPlanFactory::CreateSharedSelectedKeysReadPlan(
                              read_field, meta));
            } else {
                PAIMON_ASSIGN_OR_RAISE(
                    plan, MapSharedShreddingReadPlanFactory::CreateDefaultSelectedKeysReadPlan(
                              file_field, read_field));
            }
        } else {
            PAIMON_ASSIGN_OR_RAISE(MapSharedShreddingFieldMeta meta,
                                   MapSharedShreddingUtils::DeserializeMetadata(metadata));
            PAIMON_ASSIGN_OR_RAISE(
                plan, MapSharedShreddingReadPlanFactory::CreateMapReadPlan(read_field, meta));
        }
        plans.emplace(field_name, std::move(plan));
        PAIMON_ASSIGN_OR_RAISE(int32_t field_id,
                               NestedProjectionUtils::GetPaimonFieldId(read_field));
        handled_shared_shredding_field_ids.insert(field_id);
    }

    std::map<std::string, std::shared_ptr<ShreddingColumnReadPlan>> variant_plans;
    PAIMON_ASSIGN_OR_RAISE(variant_plans, VariantShreddingReadPlanFactory::CreateReadPlans(
                                              read_schema, file_arrow_schema, pool_));
    for (auto& [field_name, plan] : variant_plans) {
        if (!plans.emplace(field_name, std::move(plan)).second) {
            return Status::Invalid(
                fmt::format("multiple shredding read plans exist for field {}", field_name));
        }
    }

    if (!plans.empty()) {
        file_reader = std::make_unique<ShreddingFileReader>(std::move(file_reader),
                                                            std::move(plans), arrow_pool_);
    }
    return std::make_pair(std::move(file_reader), std::move(handled_shared_shredding_field_ids));
}

Result<std::vector<DataField>> AbstractSplitRead::ProjectFieldsForRowTrackingAndDataEvolution(
    const std::shared_ptr<TableSchema>& data_schema,
    const std::optional<std::vector<std::string>>& write_cols) {
    std::vector<DataField> projected_fields;
    const std::vector<std::string>& partition_keys = data_schema->PartitionKeys();
    if (write_cols == std::nullopt) {
        projected_fields = data_schema->Fields();
    } else {
        if (write_cols.value().empty()) {
            return Status::Invalid("write cols cannot be empty");
        }
        for (const auto& write_col : write_cols.value()) {
            if (write_col == SpecialFields::RowId().Name() ||
                write_col == SpecialFields::SequenceNumber().Name()) {
                continue;
            }
            PAIMON_ASSIGN_OR_RAISE(DataField field, data_schema->GetField(write_col));
            projected_fields.push_back(field);
        }
        for (const auto& partition_key : partition_keys) {
            if (!ObjectUtils::Contains(write_cols.value(), partition_key)) {
                PAIMON_ASSIGN_OR_RAISE(DataField partition_field,
                                       data_schema->GetField(partition_key));
                projected_fields.push_back(partition_field);
            }
        }
    }

    projected_fields.push_back(SpecialFields::RowId());
    projected_fields.push_back(SpecialFields::SequenceNumber());
    return projected_fields;
}

}  // namespace paimon
