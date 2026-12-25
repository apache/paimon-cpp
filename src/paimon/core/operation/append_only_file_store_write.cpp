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

#include "paimon/core/operation/append_only_file_store_write.h"

#include <algorithm>
#include <functional>
#include <limits>
#include <map>
#include <optional>
#include <string>
#include <vector>

#include "arrow/c/bridge.h"
#include "arrow/c/helpers.h"
#include "paimon/common/data/binary_row.h"
#include "paimon/common/data/shredding/shredding_write_plan_factories.h"
#include "paimon/common/table/special_fields.h"
#include "paimon/common/utils/arrow/arrow_utils.h"
#include "paimon/common/utils/arrow/mem_utils.h"
#include "paimon/common/utils/checked_cast.h"
#include "paimon/common/utils/options_utils.h"
#include "paimon/common/utils/path_util.h"
#include "paimon/core/append/append_only_writer.h"
#include "paimon/core/append/bucketed_append_compact_manager.h"
#include "paimon/core/compact/noop_compact_manager.h"
#include "paimon/core/core_options.h"
#include "paimon/core/disk/io_manager.h"
#include "paimon/core/io/append_data_file_writer_factory.h"
#include "paimon/core/io/data_file_meta.h"
#include "paimon/core/io/data_file_path_factory.h"
#include "paimon/core/io/rolling_file_writer.h"
#include "paimon/core/io/shredding_append_data_file_writer_factory.h"
#include "paimon/core/manifest/manifest_file.h"
#include "paimon/core/manifest/manifest_list.h"
#include "paimon/core/operation/append_only_file_store_scan.h"
#include "paimon/core/operation/blob_file_context.h"
#include "paimon/core/operation/commit/realtime_commit_properties.h"
#include "paimon/core/operation/file_store_scan.h"
#include "paimon/core/operation/internal_read_context.h"
#include "paimon/core/operation/raw_file_split_read.h"
#include "paimon/core/operation/restore_files.h"
#include "paimon/core/realtime/realtime_append_only_writer.h"
#include "paimon/core/realtime/realtime_context_impl.h"
#include "paimon/core/realtime/realtime_deduplicate_writer.h"
#include "paimon/core/schema/table_schema.h"
#include "paimon/core/snapshot.h"
#include "paimon/core/utils/file_store_path_factory.h"
#include "paimon/core/utils/snapshot_manager.h"
#include "paimon/executor.h"
#include "paimon/logging.h"
#include "paimon/read_context.h"
#include "paimon/realtime/realtime_context.h"
#include "paimon/result.h"
namespace arrow {
class Schema;
}  // namespace arrow

namespace paimon {
class DataFilePathFactory;
class MemoryPool;
class SchemaManager;

namespace {

// Spelled out rather than taken from `paimon/format/parquet/parquet_format_defs.h`: the format
// layer is pluggable, and an engine that supplies its own Parquet implementation need not export
// those symbols. The two defaults restate what the Parquet layer resolves these options to when
// the table does not set them - ParquetWriterBuilder for the first, ParquetFileBatchReader for the
// second.
constexpr char kParquetFormat[] = "parquet";
constexpr char kParquetEnableDictionary[] = "parquet.enable.dictionary";
constexpr char kParquetReadEnableDictionaryPassthrough[] =
    "parquet.read.enable-dictionary-passthrough";
constexpr bool kDefaultParquetEnableDictionary = true;
constexpr bool kDefaultParquetReadEnableDictionaryPassthrough = false;

}  // namespace

AppendOnlyFileStoreWrite::AppendOnlyFileStoreWrite(
    const std::shared_ptr<FileStorePathFactory>& file_store_path_factory,
    const std::shared_ptr<SnapshotManager>& snapshot_manager,
    const std::shared_ptr<SchemaManager>& schema_manager, const std::string& commit_user,
    const std::string& root_path, const std::shared_ptr<TableSchema>& table_schema,
    const std::shared_ptr<arrow::Schema>& schema,
    const std::shared_ptr<arrow::Schema>& write_schema,
    const std::shared_ptr<RealtimeSchemaLayout>& realtime_schema_layout,
    const std::shared_ptr<arrow::Schema>& partition_schema,
    const std::shared_ptr<BucketedDvMaintainer::Factory>& dv_maintainer_factory,
    const std::shared_ptr<IOManager>& io_manager, const CoreOptions& options,
    bool ignore_previous_files, bool is_streaming_mode, bool ignore_num_bucket_check,
    bool enable_multi_thread_spill, const std::shared_ptr<RealtimeContext>& realtime_context,
    const std::shared_ptr<Executor>& executor, const std::shared_ptr<MemoryPool>& pool)
    : AbstractFileStoreWrite(file_store_path_factory, snapshot_manager, schema_manager, commit_user,
                             root_path, table_schema, schema, write_schema, realtime_schema_layout,
                             partition_schema, /*dynamic_bucket_maintainer_factory=*/nullptr,
                             /*bucket_assigner=*/nullptr, dv_maintainer_factory,
                             /*primary_key_index_maintainer_factory=*/nullptr, io_manager, options,
                             ignore_previous_files, is_streaming_mode, ignore_num_bucket_check,
                             executor, pool),
      enable_multi_thread_spill_(enable_multi_thread_spill),
      realtime_context_(realtime_context),
      logger_(Logger::GetLogger("AppendOnlyFileStoreWrite")) {
    write_cols_ = write_schema->field_names();
    // optimize write_cols to null in following cases:
    // 1. write_schema contains all columns
    // 2. TODO(xinyu.lxy) write_schema contains all columns and append _ROW_ID & _SEQUENCE_NUMBER
    // cols
    if (schema->Equals(write_schema)) {
        write_cols_ = std::nullopt;
    }
    std::unique_ptr<BlobFileContext> blob_context = BlobFileContext::Create(write_schema, options);
    require_blob_file_writer_ = blob_context && blob_context->RequireBlobFileWriter();
    if (realtime_context_) {
        writer_memory_manager_ = std::make_unique<NoopWriterMemoryManager>();
    }
}

AppendOnlyFileStoreWrite::~AppendOnlyFileStoreWrite() = default;

Status AppendOnlyFileStoreWrite::CompactFiles(const std::map<std::string, std::string>& partition,
                                              int32_t bucket,
                                              const std::set<std::string>& file_names) {
    if (realtime_context_ || options_.RealtimeEnabled() ||
        !options_.GetRealtimeDeduplicateKeyFields().empty()) {
        return Status::NotImplemented("custom compaction does not support real-time mode");
    }
    if (options_.GetBucket() <= 0 || options_.DataEvolutionEnabled()) {
        return Status::NotImplemented(
            "custom compaction only supports fixed-bucket append tables without data evolution");
    }
    if (options_.BucketAppendOrdered()) {
        return Status::Invalid("custom compaction requires bucket-append-ordered=false");
    }
    if (options_.WriteOnly()) {
        return Status::Invalid("custom compaction requires write-only=false");
    }
    if (write_cols_) {
        return Status::Invalid("custom compaction requires the full write schema");
    }
    if (bucket < 0 || bucket >= options_.GetBucket()) {
        return Status::Invalid("custom compaction bucket is out of range");
    }
    if (file_names.empty()) {
        return Status::Invalid("custom compaction requires at least one input file");
    }
    if (partition.size() != table_schema_->PartitionKeys().size()) {
        return Status::Invalid("custom compaction requires exactly the table partition keys");
    }
    for (const std::string& name : file_names) {
        PAIMON_RETURN_NOT_OK(PathUtil::CheckSinglePathComponent("data file", name));
    }
    PAIMON_ASSIGN_OR_RAISE(BinaryRow part, file_store_path_factory_->ToBinaryRow(partition));
    custom_compaction_ = true;
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<BatchWriter> writer, GetWriter(part, bucket));
    auto append_writer = std::dynamic_pointer_cast<AppendOnlyWriter>(writer);
    if (!append_writer) {
        return Status::Invalid("custom compaction requires an append-only writer");
    }
    return append_writer->CompactFiles(file_names);
}

Status AppendOnlyFileStoreWrite::RefreshCommittedSnapshot(int64_t snapshot_id) {
    if (!realtime_context_) {
        return Status::Invalid("refresh committed snapshot requires a real-time writer");
    }
    PAIMON_ASSIGN_OR_RAISE(std::optional<Snapshot> latest, snapshot_manager_->LatestSnapshot());
    PAIMON_ASSIGN_OR_RAISE(Snapshot snapshot, latest && latest->Id() == snapshot_id
                                                  ? Result<Snapshot>(latest.value())
                                                  : snapshot_manager_->LoadSnapshot(snapshot_id));
    PAIMON_ASSIGN_OR_RAISE(RealtimeOffsetMap committed_offsets,
                           RealtimeCommitProperties::ReadOffsets(std::optional<Snapshot>(snapshot),
                                                                 options_.GetFileSystem()));
    auto scan_filter = std::make_shared<ScanFilter>(
        /*predicate=*/nullptr, std::vector<std::map<std::string, std::string>>{},
        /*bucket_filter=*/std::nullopt);
    PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<FileStoreScan> scan, CreateFileStoreScan(scan_filter));
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<FileStoreScan::RawPlan> plan,
                           scan->WithSnapshot(snapshot)->CreatePlan());
    RealtimeDataFileMap committed_data_files;
    for (const ManifestEntry& entry : plan->Files()) {
        std::vector<std::pair<std::string, std::string>> partition_values;
        PAIMON_ASSIGN_OR_RAISE(
            partition_values, file_store_path_factory_->GeneratePartitionVector(entry.Partition()));
        std::map<std::string, std::string> partition(partition_values.begin(),
                                                     partition_values.end());
        committed_data_files[RealtimePartitionBucket(std::move(partition), entry.Bucket())]
            .push_back(entry.File());
    }
    return RefreshRealtimeCommittedProgress(snapshot_id, committed_offsets, committed_data_files);
}

Result<std::unique_ptr<FileStoreScan>> AppendOnlyFileStoreWrite::CreateFileStoreScan(
    const std::shared_ptr<ScanFilter>& scan_filter) const {
    PAIMON_ASSIGN_OR_RAISE(
        std::shared_ptr<ManifestList> manifest_list,
        ManifestList::Create(options_.GetFileSystem(), options_.GetManifestFormat(),
                             options_.GetManifestCompression(), file_store_path_factory_,
                             options_.GetCache(), pool_));
    PAIMON_ASSIGN_OR_RAISE(
        std::shared_ptr<ManifestFile> manifest_file,
        ManifestFile::Create(options_.GetFileSystem(), options_.GetManifestFormat(),
                             options_.GetManifestCompression(), file_store_path_factory_,
                             options_.GetManifestTargetFileSize(), pool_, options_,
                             partition_schema_));
    PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<FileStoreScan> scan,
                           AppendOnlyFileStoreScan::Create(
                               snapshot_manager_, schema_manager_, manifest_list, manifest_file,
                               table_schema_, schema_, scan_filter, options_, executor_, pool_));
    return scan;
}

Result<std::vector<std::shared_ptr<DataFileMeta>>> AppendOnlyFileStoreWrite::CompactRewrite(
    const BinaryRow& partition, int32_t bucket, DeletionVector::Factory dv_factory,
    const std::vector<std::shared_ptr<DataFileMeta>>& to_compact,
    const std::shared_ptr<CancellationController>& cancellation_controller) {
    if (to_compact.empty()) {
        return std::vector<std::shared_ptr<DataFileMeta>>{};
    }

    // Resolved once: the reader and the writer have to agree on whether this rewrite stays a
    // passthrough, and selecting the plan twice would let them drift apart.
    PAIMON_ASSIGN_OR_RAISE(
        std::shared_ptr<ShreddingWritePlanFactory> plan_factory,
        ShreddingWritePlanFactories::SelectActive(options_, write_schema_, pool_));
    PAIMON_ASSIGN_OR_RAISE(std::optional<std::string> veto_reason,
                           GetDictionaryPassthroughVetoReason(plan_factory));
    PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<BatchReader> reader,
                           CreateFilesReader(partition, bucket, dv_factory, to_compact, veto_reason,
                                             /*read_field_names=*/std::nullopt));
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<DataFilePathFactory> data_file_path_factory,
                           file_store_path_factory_->CreateDataFilePathFactory(partition, bucket));
    PAIMON_ASSIGN_OR_RAISE(WriterFactory writer_factory,
                           GetDataFileWriterFactory(data_file_path_factory, write_schema_,
                                                    write_cols_, to_compact, plan_factory));
    std::shared_ptr<arrow::DataType> logical_type = arrow::struct_(write_schema_->fields());
    // Buffers allocated through the adaptor keep a raw pointer to it, and the writer may still
    // hold a decoded column in its buffered row group, so it has to outlive the whole rewrite.
    std::shared_ptr<arrow::MemoryPool> arrow_pool = GetArrowPool(pool_);
    auto rewriter =
        std::make_unique<RollingFileWriter<::ArrowArray*, std::shared_ptr<DataFileMeta>>>(
            options_.GetTargetFileSize(/*has_primary_key=*/false),
            /*target_file_row_num=*/std::numeric_limits<int64_t>::max(), writer_factory);
    if (custom_compaction_) {
        rewriter->DisableRolling();
    }

    ScopeGuard reader_guard([&]() {
        if (reader) {
            reader->Close();
        }
    });

    ScopeGuard rewriter_guard([&]() {
        if (rewriter) {
            (void)rewriter->Close();
        }
    });

    while (true) {
        if (cancellation_controller->IsCancelled()) {
            return Status::Cancelled("Compaction cancelled while rewriting files.");
        }
        PAIMON_ASSIGN_OR_RAISE(BatchReader::ReadBatch batch, reader->NextBatch());
        if (BatchReader::IsEofBatch(batch)) {
            break;
        }
        auto& [c_array, c_schema] = batch;
        PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(std::shared_ptr<arrow::Array> arrow_array,
                                          arrow::ImportArray(c_array.get(), c_schema.get()));
        if (!arrow_array || arrow_array->type_id() != arrow::Type::STRUCT) {
            return Status::Invalid(
                "cannot cast array to StructArray in CompleteRowKindBatchReader");
        }
        auto struct_array = checked_pointer_cast<arrow::StructArray>(arrow_array);
        PAIMON_ASSIGN_OR_RAISE(struct_array, ArrowUtils::RemoveFieldFromStructArray(
                                                 struct_array, SpecialFields::ValueKind().Name()));
        // The export below drops the type, leaving the writer to recover each column's encoding
        // from the layout alone. Decode here, while the type is still known, every dictionary a
        // veto forbids this rewrite from preserving; otherwise decode only shapes the layout
        // cannot describe, such as the `dictionary(int64, large_utf8)` an ORC reader hands over
        // under lazy decoding. A veto turns off the Parquet option, but another format's reader
        // may emit dictionaries independently of it.
        PAIMON_ASSIGN_OR_RAISE(
            struct_array,
            ArrowUtils::FlattenUnresolvableDictionaries(
                struct_array, logical_type, arrow_pool.get(),
                /*preserve_layout_recoverable_dictionaries=*/!veto_reason.has_value()));
        PAIMON_RETURN_NOT_OK_FROM_ARROW(
            arrow::ExportArray(*struct_array, c_array.get(), c_schema.get()));
        ArrowSchemaRelease(c_schema.get());
        ScopeGuard guard([array = c_array.get()]() { ArrowArrayRelease(array); });
        PAIMON_RETURN_NOT_OK(rewriter->Write(c_array.get()));
        guard.Release();
    }
    rewriter_guard.Release();
    PAIMON_RETURN_NOT_OK(rewriter->Close());
    return rewriter->GetResult();
}

Result<std::shared_ptr<BatchWriter>> AppendOnlyFileStoreWrite::CreateWriter(
    const BinaryRow& partition, int32_t bucket,
    const std::vector<std::shared_ptr<DataFileMeta>>& restore_data_files,
    int64_t restore_max_seq_number, const std::shared_ptr<BucketedDvMaintainer>& dv_maintainer) {
    PAIMON_LOG_DEBUG(logger_, "Creating append only writer for partition %s, bucket %d",
                     partition.ToString().c_str(), bucket);
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<DataFilePathFactory> data_file_path_factory,
                           file_store_path_factory_->CreateDataFilePathFactory(partition, bucket));

    std::shared_ptr<CompactManager> compact_manager;
    if (realtime_context_ || options_.WriteOnly() || options_.DataEvolutionEnabled() ||
        options_.GetBucket() == -1) {
        compact_manager = std::make_shared<NoopCompactManager>();
    } else {
        auto dv_factory =
            [dv_maintainer](
                const std::string& file_name) -> Result<std::shared_ptr<DeletionVector>> {
            if (dv_maintainer) {
                return dv_maintainer->DeletionVectorOf(file_name).value_or(
                    std::shared_ptr<DeletionVector>());
            }
            return std::shared_ptr<DeletionVector>();
        };
        auto cancellation_controller = std::make_shared<CancellationController>();

        auto rewriter = [this, partition, bucket, dv_factory, cancellation_controller](
                            const std::vector<std::shared_ptr<DataFileMeta>>& to_compact)
            -> Result<std::vector<std::shared_ptr<DataFileMeta>>> {
            return CompactRewrite(partition, bucket, dv_factory, to_compact,
                                  cancellation_controller);
        };

        compact_manager = std::make_shared<BucketedAppendCompactManager>(
            compact_executor_, restore_data_files, dv_maintainer,
            options_.GetCompactionMinFileNum(),
            options_.GetTargetFileSize(/*has_primary_key=*/false),
            options_.GetCompactionFileSize(/*has_primary_key=*/false),
            options_.CompactionForceRewriteAllFiles(), rewriter,
            compaction_metrics_->CreateReporter(partition, bucket), cancellation_controller,
            /*materialize_dv_on_commit=*/!options_.GetRealtimeDeduplicateKeyFields().empty());
    }

    bool use_write_buffer = !realtime_context_ && !require_blob_file_writer_ &&
                            (options_.GetWriteBufferForAppend() || force_buffer_spill_);
    bool spillable = use_write_buffer && io_manager_ != nullptr &&
                     (options_.GetWriteBufferSpillable() || force_buffer_spill_) &&
                     IsSpillDirectoryAvailable();
    std::shared_ptr<IOManager> spill_io_manager = spillable ? io_manager_ : nullptr;
    // Reads the files a writer closes when it switches to a spillable write buffer back into the
    // buffer. The files are new, so they have no deletion vectors, and nothing forwards their
    // dictionary encoding into the buffer.
    // TODO(SteNicholas): With dedicated VECTOR storage, `RawFileSplitRead` reads the main file and
    // the VECTOR file separately, so one logical row can come back as two partial rows with NULLs
    // for the missing columns. Paimon Java's `AppendOnlyWriter.toBufferedWriter()` has the same
    // issue; align this with its fix once that is merged.
    AppendOnlyWriter::FilesReaderFactory files_reader_factory =
        [this, partition, bucket](const std::vector<std::shared_ptr<DataFileMeta>>& files)
        -> Result<std::unique_ptr<BatchReader>> {
        return CreateFilesReader(
            partition, bucket, /*dv_factory=*/nullptr, files,
            std::optional<std::string>("the rows are read back into a write buffer"),
            write_schema_->field_names());
    };
    auto writer = std::make_shared<AppendOnlyWriter>(
        options_, table_schema_->Id(), write_schema_, write_cols_, restore_max_seq_number,
        data_file_path_factory, compact_manager, use_write_buffer, spill_io_manager,
        enable_multi_thread_spill_, files_reader_factory, pool_);
    if (!realtime_context_) {
        return std::shared_ptr<BatchWriter>(std::move(writer));
    }

    std::vector<std::pair<std::string, std::string>> partition_values;
    PAIMON_ASSIGN_OR_RAISE(partition_values,
                           file_store_path_factory_->GeneratePartitionVector(partition));
    std::map<std::string, std::string> partition_map(partition_values.begin(),
                                                     partition_values.end());
    const std::vector<std::string>& deduplicate_key_fields =
        options_.GetRealtimeDeduplicateKeyFields();
    if (!deduplicate_key_fields.empty()) {
        return RealtimeDeduplicateWriter::Create(
            partition_map, bucket, realtime_context_, writer, realtime_schema_layout_,
            table_schema_->Id(), deduplicate_key_fields, restore_data_files, data_file_path_factory,
            options_, io_manager_ ? io_manager_->GetTempDir() : "", schema_manager_, pool_);
    }
    return RealtimeAppendOnlyWriter::Create(partition_map, bucket, realtime_context_, writer,
                                            realtime_schema_layout_, options_,
                                            io_manager_ ? io_manager_->GetTempDir() : "", pool_);
}

bool AppendOnlyFileStoreWrite::CanForceBufferSpill() const {
    return !force_buffer_spill_ && !spill_directory_unavailable_ && io_manager_ != nullptr &&
           !realtime_context_ && !require_blob_file_writer_;
}

bool AppendOnlyFileStoreWrite::IsSpillDirectoryAvailable() {
    if (spill_directory_unavailable_) {
        return false;
    }
    Result<std::string> spill_dir = io_manager_->GetSpillDir();
    if (!spill_dir.ok()) {
        spill_directory_unavailable_ = true;
        PAIMON_LOG_WARN(logger_,
                        "Cannot create the spill directory under %s, so append-only writers write "
                        "data files instead of spilling or switching to spillable write buffers: "
                        "%s",
                        io_manager_->GetTempDir().c_str(), spill_dir.status().ToString().c_str());
        return false;
    }
    return true;
}

Status AppendOnlyFileStoreWrite::ForceBufferSpill(int64_t active_writer_count) {
    if (!IsSpillDirectoryAvailable()) {
        return Status::OK();
    }
    // Writers switched by an earlier failed attempt are left as they are.
    PAIMON_RETURN_NOT_OK(VisitWritersLocked([this](const BinaryRow& partition, int32_t bucket,
                                                   const std::shared_ptr<BatchWriter>& writer) {
        auto append_writer = std::dynamic_pointer_cast<AppendOnlyWriter>(writer);
        if (append_writer == nullptr) {
            return Status::OK();
        }
        // Lets the memory manager flush the largest writers after each batch read back, so the
        // rows read back by all writers stay within write-buffer-size.
        BatchWriter* batch_writer = writer.get();
        Status status =
            append_writer->SwitchToSpillableBuffer(io_manager_, [this, batch_writer]() -> Status {
                return writer_memory_manager_->OnWriteCompleted(batch_writer);
            });
        if (!status.ok()) {
            return status.WithMessage("Failed to switch the writer of partition ",
                                      partition.ToString(), ", bucket ", bucket,
                                      " to a spillable write buffer: ", status.message());
        }
        writer_memory_manager_->RefreshWriterMemory(batch_writer);
        return status;
    }));
    force_buffer_spill_ = true;
    PAIMON_LOG_INFO(logger_,
                    "Switched %ld active append-only writers to spillable write buffers, as they "
                    "reached %s = %d",
                    active_writer_count, Options::WRITE_MAX_WRITERS_TO_SPILL,
                    options_.GetWriteMaxWritersToSpill());
    return Status::OK();
}

Result<AppendOnlyFileStoreWrite::WriterFactory> AppendOnlyFileStoreWrite::GetDataFileWriterFactory(
    const std::shared_ptr<DataFilePathFactory>& data_file_path_factory,
    const std::shared_ptr<arrow::Schema>& schema,
    const std::optional<std::vector<std::string>>& write_cols,
    const std::vector<std::shared_ptr<DataFileMeta>>& to_compact,
    const std::shared_ptr<ShreddingWritePlanFactory>& plan_factory) const {
    auto first = std::min_element(to_compact.begin(), to_compact.end(),
                                  [](const auto& lhs, const auto& rhs) {
                                      return lhs->min_sequence_number < rhs->min_sequence_number;
                                  });
    auto seq_num_counter = std::make_shared<LongCounter>((*first)->min_sequence_number);
    if (plan_factory != nullptr) {
        return std::make_shared<ShreddingAppendDataFileWriterFactory>(
            options_, table_schema_->Id(), schema, write_cols, seq_num_counter,
            FileSource::Compact(), data_file_path_factory, plan_factory, pool_);
    }
    return std::make_shared<AppendDataFileWriterFactory>(
        options_, table_schema_->Id(), schema, write_cols, seq_num_counter, FileSource::Compact(),
        data_file_path_factory, pool_);
}

Result<std::optional<std::string>> AppendOnlyFileStoreWrite::GetDictionaryPassthroughVetoReason(
    const std::shared_ptr<ShreddingWritePlanFactory>& plan_factory) const {
    std::shared_ptr<FileFormat> file_format = options_.GetFileFormat();
    if (!file_format || file_format->Identifier() != kParquetFormat) {
        return std::optional<std::string>("the table does not write Parquet");
    }
    PAIMON_ASSIGN_OR_RAISE(bool enable_dictionary, OptionsUtils::GetValueFromMap<bool>(
                                                       options_.ToMap(), kParquetEnableDictionary,
                                                       kDefaultParquetEnableDictionary));
    if (!enable_dictionary) {
        return std::optional<std::string>("parquet.enable.dictionary is false");
    }
    if (plan_factory != nullptr) {
        return std::optional<std::string>("the table is written through a shredding writer");
    }
    return std::optional<std::string>();
}

Result<std::unique_ptr<BatchReader>> AppendOnlyFileStoreWrite::CreateFilesReader(
    const BinaryRow& partition, int32_t bucket, DeletionVector::Factory dv_factory,
    const std::vector<std::shared_ptr<DataFileMeta>>& files,
    const std::optional<std::string>& veto_reason,
    const std::optional<std::vector<std::string>>& read_field_names) const {
    ReadContextBuilder context_builder(root_path_);
    if (read_field_names) {
        context_builder.SetReadFieldNames(read_field_names.value());
    }
    context_builder.SetOptions(options_.ToMap())
        .WithFileSystem(options_.GetFileSystem())
        .EnablePrefetch(true)
        .SetPrefetchMaxParallelNum(options_.GetCompactionPrefetchMaxParallelNum())
        .SetPrefetchBatchCount(options_.GetCompactionPrefetchBatchCount())
        .WithMemoryPool(pool_);
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<ReadContext> read_context, context_builder.Finish());
    std::map<std::string, std::string> options = options_.ToMap();
    // Only the veto is applied here: forwarding is the table's decision, taken through
    // `parquet.read.enable-dictionary-passthrough`, but a writer that cannot take a
    // dictionary-encoded batch must not receive one because the table happens to set that option.
    if (veto_reason.has_value()) {
        // Overriding a table option is worth a line, but only for a table that set it:
        // otherwise every rewrite would report a decision nobody made. A malformed value only
        // costs the log line - the override below replaces it either way, so there is nothing to
        // fail the rewrite over.
        Result<bool> requested =
            OptionsUtils::GetValueFromMap<bool>(options, kParquetReadEnableDictionaryPassthrough,
                                                kDefaultParquetReadEnableDictionaryPassthrough);
        if (requested.ok() && requested.value()) {
            PAIMON_LOG_DEBUG(logger_, "Ignoring %s for this rewrite: %s",
                             kParquetReadEnableDictionaryPassthrough, veto_reason->c_str());
        }
        options[kParquetReadEnableDictionaryPassthrough] = "false";
    }
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<InternalReadContext> internal_read_context,
                           InternalReadContext::Create(read_context, table_schema_, options));
    auto read = std::make_unique<RawFileSplitRead>(file_store_path_factory_, internal_read_context,
                                                   pool_, read_context->GetExecutor());

    return read->CreateReader(partition, bucket, files, dv_factory,
                              /*local_row_ranges=*/std::nullopt);
}

}  // namespace paimon
