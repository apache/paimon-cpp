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

#include "paimon/core/append/append_only_writer.h"

#include <functional>
#include <limits>
#include <map>
#include <string>
#include <utility>

#include "arrow/c/abi.h"
#include "arrow/c/bridge.h"
#include "arrow/c/helpers.h"
#include "arrow/type.h"
#include "arrow/util/key_value_metadata.h"
#include "paimon/common/data/shredding/shredding_write_plan_factories.h"
#include "paimon/common/metrics/metrics_impl.h"
#include "paimon/common/table/special_fields.h"
#include "paimon/common/types/row_kind.h"
#include "paimon/common/utils/arrow/arrow_utils.h"
#include "paimon/common/utils/arrow/mem_utils.h"
#include "paimon/common/utils/arrow/status_utils.h"
#include "paimon/common/utils/arrow/vector_utils.h"
#include "paimon/common/utils/checked_cast.h"
#include "paimon/common/utils/long_counter.h"
#include "paimon/common/utils/scope_guard.h"
#include "paimon/core/append/append_write_buffer.h"
#include "paimon/core/append/bucketed_append_compact_manager.h"
#include "paimon/core/io/append_data_file_writer_factory.h"
#include "paimon/core/io/blob_data_file_writer_factory.h"
#include "paimon/core/io/compact_increment.h"
#include "paimon/core/io/data_file_path_factory.h"
#include "paimon/core/io/data_increment.h"
#include "paimon/core/io/multiple_blob_file_writer.h"
#include "paimon/core/io/rolling_blob_file_writer.h"
#include "paimon/core/io/rolling_file_writer.h"
#include "paimon/core/io/rolling_vector_file_writer.h"
#include "paimon/core/io/shredding_append_data_file_writer_factory.h"
#include "paimon/core/io/single_file_writer.h"
#include "paimon/core/io/vector_data_file_writer_factory.h"
#include "paimon/core/manifest/file_source.h"
#include "paimon/core/operation/blob_file_context.h"
#include "paimon/core/utils/commit_increment.h"
#include "paimon/data/blob_consumer.h"
#include "paimon/logging.h"
#include "paimon/macros.h"
#include "paimon/metrics.h"
#include "paimon/reader/batch_reader.h"
#include "paimon/record_batch.h"

namespace paimon {

AppendOnlyWriter::AppendOnlyWriter(
    const CoreOptions& options, int64_t schema_id,
    const std::shared_ptr<arrow::Schema>& write_schema,
    const std::optional<std::vector<std::string>>& write_cols, int64_t max_sequence_number,
    const std::shared_ptr<DataFilePathFactory>& path_factory,
    const std::shared_ptr<CompactManager>& compact_manager, bool use_write_buffer,
    const std::shared_ptr<IOManager>& io_manager, bool enable_multi_thread_spill,
    const FilesReaderFactory& files_reader_factory, const std::shared_ptr<MemoryPool>& memory_pool)
    : AppendOnlyWriter(options, schema_id, write_schema, write_cols, max_sequence_number,
                       path_factory, compact_manager, use_write_buffer, io_manager,
                       enable_multi_thread_spill, files_reader_factory, memory_pool, nullptr) {}

AppendOnlyWriter::AppendOnlyWriter(
    const CoreOptions& options, int64_t schema_id,
    const std::shared_ptr<arrow::Schema>& write_schema,
    const std::optional<std::vector<std::string>>& write_cols, int64_t max_sequence_number,
    const std::shared_ptr<DataFilePathFactory>& path_factory,
    const std::shared_ptr<CompactManager>& compact_manager, bool use_write_buffer,
    const std::shared_ptr<IOManager>& io_manager, bool enable_multi_thread_spill,
    const FilesReaderFactory& files_reader_factory, const std::shared_ptr<MemoryPool>& memory_pool,
    const std::shared_ptr<BlobConsumer>& blob_consumer)
    : options_(options),
      schema_id_(schema_id),
      write_schema_(write_schema),
      write_cols_(write_cols),
      seq_num_counter_(std::make_shared<LongCounter>(max_sequence_number + 1)),
      path_factory_(path_factory),
      compact_manager_(compact_manager),
      enable_multi_thread_spill_(enable_multi_thread_spill),
      files_reader_factory_(files_reader_factory),
      memory_pool_(memory_pool),
      blob_consumer_(blob_consumer),
      metrics_(std::make_shared<MetricsImpl>()),
      logger_(Logger::GetLogger("AppendOnlyWriter")) {
    if (!options_.GetVectorFileFormat()) {
        // Resolved here rather than with the data file writer, because buffered batches are
        // validated when they are written, before any data file writer exists.
        std::unique_ptr<BlobFileContext> blob_context =
            BlobFileContext::Create(write_schema_, options_);
        if (blob_context) {
            inline_descriptor_fields_ = blob_context->GetDescriptorFields();
            inline_view_fields_ = blob_context->GetViewFields();
        }
    }
    if (use_write_buffer) {
        write_buffer_ = std::make_unique<AppendWriteBuffer>(
            options_, write_schema_, io_manager, enable_multi_thread_spill_, memory_pool_);
    }
}

AppendOnlyWriter::~AppendOnlyWriter() = default;

uint64_t AppendOnlyWriter::GetMemoryUsage() const {
    // Without a write buffer, rows go straight to the data file writer and nothing here can be
    // released early, so report 0 to keep the memory manager from picking this writer.
    return write_buffer_ ? write_buffer_->GetMemoryUsage() : 0;
}

Status AppendOnlyWriter::FlushMemory() {
    PAIMON_RETURN_NOT_OK(failure_);
    // Called by the write memory manager after a batch was accepted, so a failure here must not
    // look like the batch was rejected.
    if (write_buffer_) {
        Result<bool> spill_handled = write_buffer_->TrySpill();
        if (!spill_handled.ok()) {
            return Fail(spill_handled.status());
        }
        if (spill_handled.value()) {
            return Status::OK();
        }
        PAIMON_LOG_DEBUG(logger_,
                         "Write buffer in %s cannot spill (spillable: %d, spill files use %ld of "
                         "%ld bytes), flushing data files instead",
                         path_factory_->Parent().c_str(), write_buffer_->IsSpillable(),
                         write_buffer_->GetDiskUsage(), options_.GetWriteBufferSpillMaxDiskSize());
    }
    Status status = Flush(/*wait_for_latest_compaction=*/false, /*forced_full_compaction=*/false);
    return status.ok() ? status : Fail(status);
}

Status AppendOnlyWriter::Fail(const Status& status) {
    if (failure_.ok()) {
        PAIMON_LOG_WARN(logger_, "Append-only writer of %s failed: %s",
                        path_factory_->Parent().c_str(), status.ToString().c_str());
        failure_ = status.WithMessage(
            "Append-only writer failed after accepting rows it can no longer commit exactly once, "
            "write the rows since the last commit again: ",
            status.message());
    }
    return failure_;
}

Status AppendOnlyWriter::SwitchToSpillableBuffer(const std::shared_ptr<IOManager>& io_manager,
                                                 const std::function<Status()>& check_memory) {
    PAIMON_RETURN_NOT_OK(failure_);
    if (write_buffer_) {
        write_buffer_->EnableSpill(io_manager);
        return Status::OK();
    }
    if (!files_reader_factory_) {
        // A writer that cannot read its data files back keeps writing them.
        return Status::OK();
    }
    Result<std::vector<std::shared_ptr<DataFileMeta>>> closed = CloseDataFileWriter();
    if (!closed.ok()) {
        // The rows written so far existed only in the discarded data files.
        return Fail(closed.status());
    }
    const std::vector<std::shared_ptr<DataFileMeta>>& closed_files = closed.value();
    write_buffer_ = std::make_unique<AppendWriteBuffer>(options_, write_schema_, io_manager,
                                                        enable_multi_thread_spill_, memory_pool_);
    if (closed_files.empty()) {
        return Status::OK();
    }
    Status status = ReadFilesIntoWriteBuffer(closed_files, check_memory);
    // Deleted even if reading them back fails: their rows are written again with the rows that
    // follow, or lost with the failed writer.
    for (const auto& closed_file : closed_files) {
        DeleteDataFile(closed_file);
    }
    return status.ok() ? status : Fail(status);
}

Status AppendOnlyWriter::ReadFilesIntoWriteBuffer(
    const std::vector<std::shared_ptr<DataFileMeta>>& files,
    const std::function<Status()>& check_memory) {
    PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<BatchReader> reader, files_reader_factory_(files));
    ScopeGuard reader_guard([&reader]() { reader->Close(); });
    std::shared_ptr<arrow::DataType> data_type = arrow::struct_(write_schema_->fields());
    std::shared_ptr<arrow::MemoryPool> arrow_pool = GetArrowPool(memory_pool_);
    const auto flush_threshold = static_cast<uint64_t>(options_.GetWriteBufferSize());
    while (true) {
        PAIMON_ASSIGN_OR_RAISE(BatchReader::ReadBatch batch, reader->NextBatch());
        if (BatchReader::IsEofBatch(batch)) {
            break;
        }
        auto& [c_array, c_schema] = batch;
        PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(std::shared_ptr<arrow::Array> read_array,
                                          arrow::ImportArray(c_array.get(), c_schema.get()));
        if (!read_array || read_array->type_id() != arrow::Type::STRUCT) {
            return Status::Invalid(
                "AppendOnlyWriter: data file reader did not return a StructArray");
        }
        auto struct_array = checked_pointer_cast<arrow::StructArray>(read_array);
        PAIMON_ASSIGN_OR_RAISE(struct_array, ArrowUtils::RemoveFieldFromStructArray(
                                                 struct_array, SpecialFields::ValueKind().Name()));
        // The buffer only holds batches of the write schema, which spill files and the data file
        // writer expect, so every dictionary a reader may hand over is decoded.
        PAIMON_ASSIGN_OR_RAISE(struct_array,
                               ArrowUtils::FlattenUnresolvableDictionaries(
                                   struct_array, data_type, arrow_pool.get(),
                                   /*preserve_layout_recoverable_dictionaries=*/false));
        // Imported with the write schema's type, as Write() does. Decoded columns keep a raw
        // pointer to `arrow_pool`, so the batch keeps it alive.
        ::ArrowArray typed_c_array;
        PAIMON_RETURN_NOT_OK_FROM_ARROW(arrow::ExportArray(*struct_array, &typed_c_array));
        PAIMON_RETURN_NOT_OK(AddArrowArrayLifetime(&typed_c_array, /*schema=*/nullptr, arrow_pool));
        PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(std::shared_ptr<arrow::Array> typed_array,
                                          arrow::ImportArray(&typed_c_array, data_type));
        write_buffer_->Write(checked_pointer_cast<arrow::StructArray>(typed_array));
        if (write_buffer_->GetMemoryUsage() >= flush_threshold) {
            PAIMON_RETURN_NOT_OK(FlushMemory());
        }
        if (check_memory) {
            PAIMON_RETURN_NOT_OK(check_memory());
        }
    }
    return Status::OK();
}

Status AppendOnlyWriter::ValidateBlobInlineFields(
    const std::shared_ptr<arrow::StructArray>& struct_array) const {
    PAIMON_RETURN_NOT_OK(BlobUtils::ValidateBlobInlineFields(
        struct_array, inline_descriptor_fields_, "blob-descriptor-field"));
    return BlobUtils::ValidateBlobInlineFields(struct_array, inline_view_fields_,
                                               "blob-view-field");
}

Status AppendOnlyWriter::Write(std::unique_ptr<RecordBatch>&& batch) {
    PAIMON_RETURN_NOT_OK(failure_);
    for (const auto& row_kind : batch->GetRowKind()) {
        if (PAIMON_UNLIKELY(row_kind != RecordBatch::RowKind::INSERT)) {
            PAIMON_ASSIGN_OR_RAISE(const RowKind* kind,
                                   RowKind::FromByteValue(static_cast<int8_t>(row_kind)));
            return Status::Invalid("Append only writer can not accept record batch with RowKind ",
                                   kind->Name());
        }
    }
    bool has_inline_fields = !inline_descriptor_fields_.empty() || !inline_view_fields_.empty();
    if (write_buffer_ || has_inline_fields) {
        auto data_type = arrow::struct_(write_schema_->fields());
        PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(std::shared_ptr<arrow::Array> arrow_array,
                                          arrow::ImportArray(batch->GetData(), data_type));
        if (!arrow_array || arrow_array->type_id() != arrow::Type::STRUCT) {
            return Status::Invalid("AppendOnlyWriter: input is not a StructArray");
        }
        auto struct_array = checked_pointer_cast<arrow::StructArray>(arrow_array);
        PAIMON_RETURN_NOT_OK(ValidateBlobInlineFields(struct_array));
        if (write_buffer_) {
            write_buffer_->Write(struct_array);
            return Status::OK();
        }
        if (writer_ == nullptr) {
            PAIMON_ASSIGN_OR_RAISE(writer_, CreateRollingRowWriter());
        }
        ::ArrowArray c_array;
        PAIMON_RETURN_NOT_OK_FROM_ARROW(arrow::ExportArray(*struct_array, &c_array));
        return writer_->Write(&c_array);
    }

    if (writer_ == nullptr) {
        PAIMON_ASSIGN_OR_RAISE(writer_, CreateRollingRowWriter());
    }
    return writer_->Write(batch->GetData());
}

Status AppendOnlyWriter::CompactFiles(const std::set<std::string>& file_names) {
    auto manager = std::dynamic_pointer_cast<BucketedAppendCompactManager>(compact_manager_);
    if (!manager) {
        return Status::Invalid("custom compaction requires a bucketed append compact manager");
    }
    PAIMON_RETURN_NOT_OK(Sync());
    return manager->CompactFiles(file_names);
}

Result<CommitIncrement> AppendOnlyWriter::PrepareCommit(bool wait_compaction) {
    PAIMON_RETURN_NOT_OK(
        Flush(/*wait_for_latest_compaction=*/false, /*forced_full_compaction=*/false));
    PAIMON_RETURN_NOT_OK(TrySyncLatestCompaction(wait_compaction || options_.CommitForceCompact()));
    return DrainIncrement();
}

Result<CommitIncrement> AppendOnlyWriter::DrainIncrement() {
    DataIncrement data_increment(std::move(new_files_), std::move(deleted_files_), {});
    CompactIncrement compact_increment(std::move(compact_before_), std::move(compact_after_), {});
    auto drain_deletion_file = compact_deletion_file_;

    new_files_.clear();
    deleted_files_.clear();
    compact_before_.clear();
    compact_after_.clear();
    compact_deletion_file_ = nullptr;

    return CommitIncrement(data_increment, compact_increment, drain_deletion_file);
}

Status AppendOnlyWriter::TrySyncLatestCompaction(bool blocking) {
    PAIMON_ASSIGN_OR_RAISE(std::optional<std::shared_ptr<CompactResult>> result,
                           compact_manager_->GetCompactionResult(blocking));
    if (result.has_value()) {
        const auto& compaction_result = result.value();
        const auto& before = compaction_result->Before();
        compact_before_.insert(compact_before_.end(), before.begin(), before.end());
        const auto& after = compaction_result->After();
        compact_after_.insert(compact_after_.end(), after.begin(), after.end());
        PAIMON_RETURN_NOT_OK(UpdateCompactDeletionFile(compaction_result->DeletionFile()));
    }
    return Status::OK();
}

Status AppendOnlyWriter::UpdateCompactDeletionFile(
    const std::shared_ptr<CompactDeletionFile>& new_deletion_file) {
    if (new_deletion_file) {
        if (compact_deletion_file_ == nullptr) {
            compact_deletion_file_ = new_deletion_file;
        } else {
            PAIMON_ASSIGN_OR_RAISE(compact_deletion_file_,
                                   new_deletion_file->MergeOldFile(compact_deletion_file_));
        }
    }
    return Status::OK();
}

Status AppendOnlyWriter::ReplayWriteBuffer() {
    if (!write_buffer_ || !write_buffer_->HasData()) {
        return Status::OK();
    }
    // With a write buffer, the data file writer only ever holds the output of this replay.
    if (writer_ == nullptr) {
        PAIMON_ASSIGN_OR_RAISE(writer_, CreateRollingRowWriter());
    }
    Status status =
        write_buffer_->Replay([this](const std::shared_ptr<arrow::StructArray>& batch) -> Status {
            ::ArrowArray c_array;
            PAIMON_RETURN_NOT_OK_FROM_ARROW(arrow::ExportArray(*batch, &c_array));
            ScopeGuard guard([&c_array]() { ArrowArrayRelease(&c_array); });
            PAIMON_RETURN_NOT_OK(writer_->Write(&c_array));
            guard.Release();
            return Status::OK();
        });
    if (!status.ok()) {
        // The buffer keeps every row, so a retry must not see the partial output.
        PAIMON_LOG_DEBUG(logger_, "Discarding data files of a failed write buffer replay in %s: %s",
                         path_factory_->Parent().c_str(), status.ToString().c_str());
        writer_->Abort();
        writer_.reset();
    }
    return status;
}

Result<std::vector<std::shared_ptr<DataFileMeta>>> AppendOnlyWriter::CloseDataFileWriter() {
    if (writer_ == nullptr) {
        return std::vector<std::shared_ptr<DataFileMeta>>();
    }
    Status status = writer_->Close();
    Result<std::vector<std::shared_ptr<DataFileMeta>>> files =
        status.ok() ? writer_->GetResult()
                    : Result<std::vector<std::shared_ptr<DataFileMeta>>>(status);
    if (!files.ok()) {
        PAIMON_LOG_DEBUG(logger_,
                         "Discarding data files of a writer in %s that failed to close: %s",
                         path_factory_->Parent().c_str(), files.status().ToString().c_str());
        writer_->Abort();
        writer_.reset();
        return files.status();
    }
    metrics_->Merge(writer_->GetMetrics());
    writer_.reset();
    return files;
}

Status AppendOnlyWriter::Flush(bool wait_for_latest_compaction, bool forced_full_compaction) {
    PAIMON_RETURN_NOT_OK(failure_);
    PAIMON_RETURN_NOT_OK(ReplayWriteBuffer());
    Result<std::vector<std::shared_ptr<DataFileMeta>>> closed = CloseDataFileWriter();
    if (!closed.ok()) {
        // Without a write buffer, the rows existed only in the discarded data files.
        return write_buffer_ ? closed.status() : Fail(closed.status());
    }
    std::vector<std::shared_ptr<DataFileMeta>> flushed_files = std::move(closed).value();
    // Tracked before the buffer drops their rows, so a later failure cannot lose them.
    new_files_.insert(new_files_.end(), flushed_files.begin(), flushed_files.end());
    if (write_buffer_) {
        write_buffer_->Clear();
    }
    // add new generated files
    for (const auto& flushed_file : flushed_files) {
        PAIMON_RETURN_NOT_OK(compact_manager_->AddNewFile(flushed_file));
    }
    PAIMON_RETURN_NOT_OK(TrySyncLatestCompaction(wait_for_latest_compaction));
    return compact_manager_->TriggerCompaction(forced_full_compaction);
}

AppendOnlyWriter::RollingFileWriterResult AppendOnlyWriter::CreateRollingRowWriter() {
    if (options_.GetVectorFileFormat()) {
        arrow::FieldVector main_fields;
        arrow::FieldVector vector_fields;
        int32_t vector_index = -1;
        for (int32_t i = 0; i < write_schema_->num_fields(); ++i) {
            const auto& field = write_schema_->field(i);
            if (VectorUtils::ContainsVectorField(field)) {
                vector_fields.push_back(field);
                vector_index = i;
            } else {
                main_fields.push_back(field);
            }
        }
        if (vector_fields.size() != 1 || main_fields.empty()) {
            return Status::Invalid(
                "Dedicated VECTOR storage requires normal columns and one VECTOR column");
        }
        auto main_schema = arrow::schema(main_fields);
        auto vector_schema = arrow::schema(vector_fields);
        PAIMON_ASSIGN_OR_RAISE(WriterFactory main_factory,
                               GetDataFileWriterFactory(main_schema, main_schema->field_names()));
        auto vector_factory = std::make_shared<VectorDataFileWriterFactory>(
            options_, schema_id_, vector_schema, vector_schema->field_names(), seq_num_counter_,
            FileSource::Append(), path_factory_, memory_pool_);
        return std::make_unique<RollingVectorFileWriter>(
            options_.GetTargetFileSize(/*has_primary_key=*/false), options_.GetTargetFileRowNum(),
            options_.GetVectorTargetFileSize(), main_factory, vector_factory, write_schema_,
            vector_index);
    }
    auto blob_context = BlobFileContext::Create(write_schema_, options_);
    if (blob_context && blob_context->RequireBlobFileWriter()) {
        // Use context-aware schema separation: inline BLOB fields stay in main
        auto schemas =
            BlobUtils::SeparateBlobSchema(write_schema_, blob_context->GetInlineFields());
        return CreateRollingBlobWriter(schemas, blob_context->GetInlineFields());
    }

    // No BLOB fields, or all BLOB fields are inline and no .blob files are needed.
    PAIMON_ASSIGN_OR_RAISE(WriterFactory writer_factory,
                           GetDataFileWriterFactory(write_schema_, write_cols_));
    return std::make_unique<RollingFileWriter<::ArrowArray*, std::shared_ptr<DataFileMeta>>>(
        options_.GetTargetFileSize(/*has_primary_key=*/false), options_.GetTargetFileRowNum(),
        writer_factory);
}

Result<AppendOnlyWriter::WriterFactory> AppendOnlyWriter::GetDataFileWriterFactory(
    const std::shared_ptr<arrow::Schema>& schema,
    const std::optional<std::vector<std::string>>& write_cols) const {
    PAIMON_ASSIGN_OR_RAISE(
        std::shared_ptr<ShreddingWritePlanFactory> plan_factory,
        ShreddingWritePlanFactories::SelectActive(options_, schema, memory_pool_));
    if (plan_factory != nullptr) {
        return std::make_shared<ShreddingAppendDataFileWriterFactory>(
            options_, schema_id_, schema, write_cols, seq_num_counter_, FileSource::Append(),
            path_factory_, plan_factory, memory_pool_);
    }
    return std::make_shared<AppendDataFileWriterFactory>(options_, schema_id_, schema, write_cols,
                                                         seq_num_counter_, FileSource::Append(),
                                                         path_factory_, memory_pool_);
}

AppendOnlyWriter::WriterFactory AppendOnlyWriter::GetBlobFileWriterFactory(
    const std::shared_ptr<arrow::Schema>& single_field_schema,
    const std::optional<std::vector<std::string>>& write_cols) const {
    std::shared_ptr<DataFilePathFactory> path_factory = path_factory_;
    return std::make_shared<BlobDataFileWriterFactory>(options_, schema_id_, single_field_schema,
                                                       write_cols, seq_num_counter_, path_factory,
                                                       memory_pool_, blob_consumer_);
}

AppendOnlyWriter::RollingFileWriterResult AppendOnlyWriter::CreateRollingBlobWriter(
    const BlobUtils::SeparatedSchemas& schemas, const std::set<std::string>& inline_fields) const {
    // Multiple blob fields are supported. Each blob field gets its own rolling file writer
    // via MultipleBlobFileWriter.
    auto blob_schema = schemas.blob_schema;
    MultipleBlobFileWriter::BlobWriterCreator blob_writer_creator =
        [this, blob_schema](const std::string& blob_field_name)
        -> Result<
            std::unique_ptr<RollingFileWriter<::ArrowArray*, std::shared_ptr<DataFileMeta>>>> {
        // Create a single-field schema for this blob field
        auto field = blob_schema->GetFieldByName(blob_field_name);
        if (!field) {
            return Status::Invalid(
                fmt::format("Blob field '{}' not found in blob schema", blob_field_name));
        }
        auto single_field_schema = arrow::schema({field});
        std::vector<std::string> write_cols = {blob_field_name};
        auto single_blob_file_writer_factory =
            GetBlobFileWriterFactory(single_field_schema, write_cols);
        return std::make_unique<RollingFileWriter<::ArrowArray*, std::shared_ptr<DataFileMeta>>>(
            options_.GetBlobTargetFileSize(),
            /*target_file_row_num=*/std::numeric_limits<int64_t>::max(),
            single_blob_file_writer_factory);
    };

    WriterFactory main_writer_factory;
    if (schemas.main_schema->num_fields() > 0) {
        PAIMON_ASSIGN_OR_RAISE(
            main_writer_factory,
            GetDataFileWriterFactory(schemas.main_schema, schemas.main_schema->field_names()));
    }
    return std::make_unique<RollingBlobFileWriter>(
        options_.GetTargetFileSize(/*has_primary_key=*/false), options_.GetTargetFileRowNum(),
        main_writer_factory, blob_schema, blob_writer_creator,
        arrow::struct_(write_schema_->fields()), inline_fields);
}

Status AppendOnlyWriter::Sync() {
    return TrySyncLatestCompaction(/*blocking=*/true);
}

Status AppendOnlyWriter::Close() {
    // Request cancellation and wait for running compaction to exit.
    // This avoids reusing cancellation state while an old task is still running.
    compact_manager_->CancelAndWaitCompaction();
    Status status = Sync();
    if (status.ok()) {
        status = compact_manager_->Close();
    }
    // Data files flushed under memory pressure or by a switch to a spillable buffer, but never
    // drained by PrepareCommit(), would otherwise be left behind uncommitted. They and the spill
    // files are deleted even if the compaction could not be synced or closed.
    for (const auto& file : new_files_) {
        DeleteDataFile(file);
    }
    new_files_.clear();
    if (write_buffer_) {
        write_buffer_->Clear();
    }
    PAIMON_RETURN_NOT_OK(status);

    auto fs = options_.GetFileSystem();
    for (const auto& file : compact_after_) {
        // AppendOnlyCompactManager will rewrite the file and no file upgrade will occur, so we
        // can directly delete the file in compact_after_.
        for (const std::string& path : path_factory_->CollectFiles(file)) {
            [[maybe_unused]] Status s = fs->Delete(path);
        }
    }

    if (writer_) {
        writer_->Abort();
        writer_.reset();
    }

    if (compact_deletion_file_ != nullptr) {
        compact_deletion_file_->Clean();
    }
    return Status::OK();
}

void AppendOnlyWriter::DeleteDataFile(const std::shared_ptr<DataFileMeta>& file) const {
    auto fs = options_.GetFileSystem();
    for (const std::string& path : path_factory_->CollectFiles(file)) {
        Status status = fs->Delete(path);
        if (!status.ok()) {
            PAIMON_LOG_WARN(logger_, "Failed to delete uncommitted data file %s: %s", path.c_str(),
                            status.ToString().c_str());
        }
    }
}
}  // namespace paimon
