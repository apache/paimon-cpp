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

#include "paimon/core/operation/raw_file_split_read.h"

#include <limits>
#include <optional>
#include <utility>
#include <vector>

#include "fmt/format.h"
#include "paimon/common/executor/reader_build_executor.h"
#include "paimon/common/reader/complete_row_kind_batch_reader.h"
#include "paimon/common/reader/concat_batch_reader.h"
#include "paimon/common/types/data_field.h"
#include "paimon/core/core_options.h"
#include "paimon/core/deletionvectors/deletion_vector.h"
#include "paimon/core/global_index/indexed_split_impl.h"
#include "paimon/core/io/data_file_meta.h"
#include "paimon/core/io/file_index_evaluator.h"
#include "paimon/core/operation/internal_read_context.h"
#include "paimon/core/operation/precise_file_index_read.h"
#include "paimon/core/schema/schema_manager.h"
#include "paimon/core/schema/table_schema.h"
#include "paimon/core/table/source/data_split_impl.h"
#include "paimon/core/utils/field_mapping.h"
#include "paimon/core/utils/file_store_path_factory.h"
#include "paimon/memory/memory_pool.h"
#include "paimon/reader/file_batch_reader.h"
#include "paimon/status.h"
#include "paimon/table/source/data_split.h"

namespace paimon {
class DataFilePathFactory;
class Executor;
class Predicate;

namespace {

Status ValidateFileLocalRowRanges(const std::vector<std::shared_ptr<DataFileMeta>>& data_files,
                                  const std::optional<std::vector<Range>>& local_row_ranges) {
    if (local_row_ranges == std::nullopt) {
        return Status::OK();
    }
    if (data_files.size() != 1) {
        return Status::Invalid("file-local row ranges require exactly one data file");
    }
    const auto& file = data_files.front();
    if (!file) {
        return Status::Invalid("raw data file is null");
    }
    for (const Range& range : local_row_ranges.value()) {
        if (range.from < 0 || range.to < range.from || range.to >= file->row_count ||
            range.to >= std::numeric_limits<int32_t>::max()) {
            return Status::Invalid(
                fmt::format("Invalid file-local row range [{}, {}] for file {} with {} rows.",
                            range.from, range.to, file->file_name, file->row_count));
        }
    }
    return Status::OK();
}

}  // namespace

RawFileSplitRead::RawFileSplitRead(const std::shared_ptr<FileStorePathFactory>& path_factory,
                                   const std::shared_ptr<InternalReadContext>& context,
                                   const std::shared_ptr<MemoryPool>& memory_pool,
                                   const std::shared_ptr<Executor>& executor)
    : AbstractSplitRead(path_factory, context,
                        std::make_unique<SchemaManager>(context->GetCoreOptions().GetFileSystem(),
                                                        context->GetPath(),
                                                        context->GetCoreOptions().GetBranch()),
                        memory_pool, executor) {}

Result<std::unique_ptr<BatchReader>> RawFileSplitRead::CreateReader(
    const std::shared_ptr<Split>& split) {
    if (auto indexed_split = std::dynamic_pointer_cast<IndexedSplitImpl>(split)) {
        PAIMON_RETURN_NOT_OK(indexed_split->Validate());
        if (!indexed_split->Scores().empty()) {
            // TODO(wangyong9999): Propagate indexed scores through the primary-key
            // physical-position read path.
            return Status::NotImplemented(
                "Primary-key reads do not support scored indexed splits yet.");
        }
        const std::shared_ptr<DataSplit>& inner_split = indexed_split->GetDataSplit();
        auto inner_split_impl = std::dynamic_pointer_cast<DataSplitImpl>(inner_split);
        if (!inner_split_impl) {
            return Status::Invalid("cannot cast indexed inner split to data_split");
        }
        if (inner_split_impl->DataFiles().size() != 1) {
            return Status::Invalid(
                "indexed splits with file-local row ranges must contain exactly one file");
        }
        return CreateReader(inner_split_impl->Partition(), inner_split_impl->Bucket(),
                            inner_split_impl->DataFiles(), inner_split_impl->DeletionFiles(),
                            indexed_split->RowRanges());
    }
    auto data_split = std::dynamic_pointer_cast<DataSplitImpl>(split);
    if (!data_split) {
        return Status::Invalid("cannot cast split to data_split in RawFileSplitRead");
    }
    return CreateReader(data_split->Partition(), data_split->Bucket(), data_split->DataFiles(),
                        data_split->DeletionFiles(), /*local_row_ranges=*/std::nullopt);
}

Result<std::unique_ptr<BatchReader>> RawFileSplitRead::CreateReader(
    const BinaryRow& partition, int32_t bucket,
    const std::vector<std::shared_ptr<DataFileMeta>>& data_files,
    DeletionVector::Factory dv_factory, const std::optional<std::vector<Range>>& local_row_ranges) {
    return CreateReader(partition, bucket, data_files, std::move(dv_factory), local_row_ranges,
                        raw_read_schema_, context_->GetPredicate());
}

Result<std::unique_ptr<BatchReader>> RawFileSplitRead::CreateReader(
    const BinaryRow& partition, int32_t bucket,
    const std::vector<std::shared_ptr<DataFileMeta>>& data_files,
    DeletionVector::Factory dv_factory, const std::optional<std::vector<Range>>& local_row_ranges,
    const std::shared_ptr<arrow::Schema>& read_schema,
    const std::shared_ptr<Predicate>& predicate) {
    PredicateProvider predicate_provider =
        [predicate](const std::shared_ptr<DataFileMeta>&) -> Result<std::shared_ptr<Predicate>> {
        return predicate;
    };
    return CreateReaderWithPredicateProvider(partition, bucket, data_files, std::move(dv_factory),
                                             local_row_ranges, read_schema, predicate,
                                             std::move(predicate_provider));
}

Result<std::unique_ptr<BatchReader>> RawFileSplitRead::CreateReaderWithPredicateProvider(
    const BinaryRow& partition, int32_t bucket,
    const std::vector<std::shared_ptr<DataFileMeta>>& data_files,
    DeletionVector::Factory dv_factory, const std::optional<std::vector<Range>>& local_row_ranges,
    const std::shared_ptr<arrow::Schema>& read_schema,
    const std::shared_ptr<Predicate>& residual_predicate, PredicateProvider predicate_provider) {
    PAIMON_RETURN_NOT_OK(ValidateFileLocalRowRanges(data_files, local_row_ranges));
    if (!read_schema) {
        return Status::Invalid("raw file read schema is null");
    }
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<DataFilePathFactory> data_file_path_factory,
                           path_factory_->CreateDataFilePathFactory(partition, bucket));

    if (!data_files.empty() && !predicate_provider) {
        return Status::Invalid("file predicate provider is null");
    }
    // Validate the plan before starting any asynchronous file preparation.
    PAIMON_RETURN_NOT_OK(DataField::ConvertArrowSchemaToDataFields(read_schema).status());
    for (const auto& file : data_files) {
        if (!file) {
            return Status::Invalid("raw data file is null");
        }
    }
    // The returned reader may outlive this SplitRead and all arguments of this call. Keep a
    // separate creator, including its context, schema manager, file system and pools, alive.
    auto owned_read = std::make_shared<RawFileSplitRead>(path_factory_, context_, pool_, executor_);
    ConcatBatchReader::ReaderFactory factory =
        [owned_read, partition = partition.Copy(pool_.get()), data_files, read_schema,
         predicate_provider = std::move(predicate_provider), dv_factory, local_row_ranges,
         data_file_path_factory](size_t index) -> Result<std::unique_ptr<BatchReader>> {
        PAIMON_ASSIGN_OR_RAISE(
            std::vector<std::unique_ptr<FileBatchReader>> readers,
            owned_read->CreateRawFileReadersWithPredicateProvider(
                partition, {data_files[index]}, read_schema, predicate_provider, dv_factory,
                local_row_ranges, data_file_path_factory, /*extra_format_options=*/{}));
        if (readers.empty()) {
            return std::unique_ptr<BatchReader>();
        }
        return std::unique_ptr<BatchReader>(std::move(readers.front()));
    };
    PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<ConcatBatchReader> concat_batch_reader,
                           ConcatBatchReader::CreateLazy(data_files.size(), std::move(factory),
                                                         options_.GetReadPreparationWindow(),
                                                         arrow_pool_, GetReaderBuildExecutor()));
    PAIMON_ASSIGN_OR_RAISE(
        std::unique_ptr<BatchReader> batch_reader,
        ApplyPredicateFilterIfNeeded(std::move(concat_batch_reader), residual_predicate));
    return std::make_unique<CompleteRowKindBatchReader>(std::move(batch_reader), arrow_pool_);
}

Result<std::unique_ptr<BatchReader>> RawFileSplitRead::CreateReader(
    const BinaryRow& partition, int32_t bucket,
    const std::vector<std::shared_ptr<DataFileMeta>>& data_files,
    const std::vector<std::optional<DeletionFile>>& deletion_files,
    const std::optional<std::vector<Range>>& local_row_ranges) {
    auto dv_factory = DeletionVector::CreateFactory(
        options_.GetFileSystem(), DeletionVector::CreateDeletionFileMap(data_files, deletion_files),
        pool_);
    return CreateReader(partition, bucket, data_files, dv_factory, local_row_ranges);
}

Result<bool> RawFileSplitRead::Match(const std::shared_ptr<Split>& split,
                                     bool force_keep_delete) const {
    bool is_indexed = false;
    std::shared_ptr<Split> data_split = split;
    if (auto indexed_split = std::dynamic_pointer_cast<IndexedSplitImpl>(split)) {
        PAIMON_RETURN_NOT_OK(indexed_split->Validate());
        data_split = indexed_split->GetDataSplit();
        is_indexed = true;
    }
    auto split_impl = dynamic_cast<DataSplitImpl*>(data_split.get());
    if (split_impl == nullptr) {
        return Status::Invalid("unexpected error, split cast to impl failed");
    }
    if (context_->GetTableSchema()->PrimaryKeys().empty()) {
        // for append table, always return true
        return true;
    }
    bool matched = !force_keep_delete && !split_impl->IsStreaming() &&
                   (is_indexed || split_impl->RawConvertible());
    if (matched) {
        // for legacy version, we are not sure if there are delete rows, but in order to be
        // compatible with the query acceleration of the OLAP engine, we have generated raw
        // files.
        // Here, for the sake of correctness, we still need to perform drop delete filtering.
        for (const auto& file : split_impl->DataFiles()) {
            if (file == nullptr || file->delete_row_count == std::nullopt ||
                file->delete_row_count.value() != 0) {
                return false;
            }
        }
    }
    return matched;
}

Result<std::unique_ptr<FileBatchReader>> RawFileSplitRead::CreatePreciseFileIndexReader(
    const BinaryRow& partition, const std::shared_ptr<DataFileMeta>& file,
    const std::shared_ptr<arrow::Schema>& read_schema, const std::shared_ptr<Predicate>& predicate,
    DeletionVector::Factory dv_factory, const std::optional<std::vector<Range>>& row_ranges,
    const std::shared_ptr<DataFilePathFactory>& path_factory,
    const std::map<std::string, std::string>& extra_format_options) const {
    // Evaluate against the complete read schema, including scalar fallback dependencies.
    // Materialization reads only output fields, without pushing the predicate down a second time.
    PAIMON_ASSIGN_OR_RAISE(
        std::unique_ptr<FieldMappingBuilder> field_mapping_builder,
        FieldMappingBuilder::Create(context_->GetReadSchemaPlan()->GetOutputSchema(),
                                    context_->GetPartitionKeys(), context_->GetRangePartitionKeys(),
                                    /*predicate=*/nullptr));
    PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<PreciseFileIndexRead> precise_read,
                           PreciseFileIndexRead::Create(*this, partition, file, read_schema,
                                                        predicate, field_mapping_builder.get(),
                                                        path_factory, extra_format_options));
    return precise_read->CreateReader(dv_factory, row_ranges);
}

}  // namespace paimon
