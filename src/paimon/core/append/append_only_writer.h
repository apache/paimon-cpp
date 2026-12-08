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

#pragma once

#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <vector>

#include "paimon/common/data/blob_utils.h"
#include "paimon/core/compact/compact_manager.h"
#include "paimon/core/core_options.h"
#include "paimon/core/io/data_file_meta.h"
#include "paimon/core/utils/batch_writer.h"
#include "paimon/result.h"
#include "paimon/status.h"

struct ArrowSchema;
struct ArrowArray;

namespace arrow {
class Schema;
class StructArray;
}  // namespace arrow

namespace paimon {

class AppendWriteBuffer;
class BatchReader;
class BlobConsumer;
class CommitIncrement;
class IOManager;
class RecordBatch;
template <typename T, typename R>
class RollingFileWriter;
template <typename T, typename R>
class SingleFileWriterFactory;
class LongCounter;
class Logger;
class DataFilePathFactory;
class MemoryPool;
class Metrics;

class AppendOnlyWriter : public BatchWriter {
 public:
    /// Opens a reader over data files this writer wrote to its bucket. The reader returns their
    /// rows in file order, with the fields of the write schema, possibly followed by
    /// `SpecialFields::ValueKind()`.
    using FilesReaderFactory = std::function<Result<std::unique_ptr<BatchReader>>(
        const std::vector<std::shared_ptr<DataFileMeta>>&)>;

    /// @param use_write_buffer Whether written batches are buffered until the next flush instead of
    ///                         being sent to a data file writer directly.
    /// @param io_manager Temporary storage the write buffer may spill to, or nullptr when the
    ///                   buffer flushes data files under memory pressure.
    /// @param enable_multi_thread_spill Whether spill files are written and read with threads.
    /// @param files_reader_factory Reads the data files closed by `SwitchToSpillableBuffer()` back
    ///                             into the write buffer, or nullptr.
    AppendOnlyWriter(const CoreOptions& options, int64_t schema_id,
                     const std::shared_ptr<arrow::Schema>& write_schema,
                     const std::optional<std::vector<std::string>>& write_cols,
                     int64_t max_sequence_number,
                     const std::shared_ptr<DataFilePathFactory>& path_factory,
                     const std::shared_ptr<CompactManager>& compact_manager, bool use_write_buffer,
                     const std::shared_ptr<IOManager>& io_manager, bool enable_multi_thread_spill,
                     const FilesReaderFactory& files_reader_factory,
                     const std::shared_ptr<MemoryPool>& memory_pool);
    AppendOnlyWriter(const CoreOptions& options, int64_t schema_id,
                     const std::shared_ptr<arrow::Schema>& write_schema,
                     const std::optional<std::vector<std::string>>& write_cols,
                     int64_t max_sequence_number,
                     const std::shared_ptr<DataFilePathFactory>& path_factory,
                     const std::shared_ptr<CompactManager>& compact_manager, bool use_write_buffer,
                     const std::shared_ptr<IOManager>& io_manager, bool enable_multi_thread_spill,
                     const FilesReaderFactory& files_reader_factory,
                     const std::shared_ptr<MemoryPool>& memory_pool,
                     const std::shared_ptr<BlobConsumer>& blob_consumer);

    ~AppendOnlyWriter() override;

    Status Write(std::unique_ptr<RecordBatch>&& batch) override;
    Status Compact(bool full_compaction) override {
        return Flush(/*wait_for_latest_compaction=*/true, full_compaction);
    }
    Status CompactFiles(const std::set<std::string>& file_names);

    uint64_t GetMemoryUsage() const override;
    Status FlushMemory() override;

    /// Switches this writer to a write buffer that spills to `io_manager` under memory pressure.
    /// Like Paimon Java, rows already sent to a data file writer are closed into data files, read
    /// back into the new buffer ahead of later rows, so the bucket keeps its write order, and the
    /// files are deleted. While they are read back, the buffer is flushed as by `FlushMemory()`
    /// each time it reaches `write-buffer-size`, and `check_memory`, if set, is called after each
    /// batch. If any of this fails, the files are deleted anyway, their rows are lost and the
    /// writer fails. Without a `files_reader_factory`, the writer keeps writing data files
    /// directly.
    Status SwitchToSpillableBuffer(const std::shared_ptr<IOManager>& io_manager,
                                   const std::function<Status()>& check_memory);

    /// Returns the write buffer, or nullptr when batches go to a data file writer directly.
    const AppendWriteBuffer* GetWriteBuffer() const {
        return write_buffer_.get();
    }
    Result<CommitIncrement> PrepareCommit(bool wait_compaction) override;
    Result<bool> CompactNotCompleted() override {
        PAIMON_RETURN_NOT_OK(compact_manager_->TriggerCompaction(/*full_compaction=*/false));
        return compact_manager_->CompactNotCompleted();
    }
    Status Sync() override;
    Status Close() override;
    std::shared_ptr<Metrics> GetMetrics() const override {
        return metrics_;
    }

 private:
    using WriterFactory =
        std::shared_ptr<SingleFileWriterFactory<::ArrowArray*, std::shared_ptr<DataFileMeta>>>;
    using RollingFileWriterResult =
        Result<std::unique_ptr<RollingFileWriter<::ArrowArray*, std::shared_ptr<DataFileMeta>>>>;

    RollingFileWriterResult CreateRollingRowWriter();
    RollingFileWriterResult CreateRollingBlobWriter(
        const BlobUtils::SeparatedSchemas& schemas,
        const std::set<std::string>& inline_fields) const;

    Result<CommitIncrement> DrainIncrement();
    Status Flush(bool wait_for_latest_compaction, bool forced_full_compaction);
    Status ReplayWriteBuffer();
    /// Appends the rows of `files` to the write buffer, as `SwitchToSpillableBuffer()` describes.
    Status ReadFilesIntoWriteBuffer(const std::vector<std::shared_ptr<DataFileMeta>>& files,
                                    const std::function<Status()>& check_memory);
    /// Records `status` as the failure of this writer once rows it accepted can no longer be
    /// committed exactly once. Only the first failure is kept, and every later `Write()`,
    /// `FlushMemory()`, `SwitchToSpillableBuffer()` and `PrepareCommit()` returns it. `Close()`
    /// still deletes the uncommitted data files and the spill files.
    Status Fail(const Status& status);
    /// Closes the data file writer and returns its files. On failure the writer and all of its
    /// files are discarded, so a retry never commits a file twice or one that was aborted.
    Result<std::vector<std::shared_ptr<DataFileMeta>>> CloseDataFileWriter();
    void DeleteDataFile(const std::shared_ptr<DataFileMeta>& file) const;
    Status ValidateBlobInlineFields(const std::shared_ptr<arrow::StructArray>& struct_array) const;

    Result<WriterFactory> GetDataFileWriterFactory(
        const std::shared_ptr<arrow::Schema>& schema,
        const std::optional<std::vector<std::string>>& write_cols) const;

    WriterFactory GetBlobFileWriterFactory(
        const std::shared_ptr<arrow::Schema>& single_field_schema,
        const std::optional<std::vector<std::string>>& write_cols) const;

    Status TrySyncLatestCompaction(bool blocking);
    Status UpdateCompactDeletionFile(const std::shared_ptr<CompactDeletionFile>& new_deletion_file);

    CoreOptions options_;
    int64_t schema_id_;
    std::shared_ptr<arrow::Schema> write_schema_;
    std::optional<std::vector<std::string>> write_cols_;
    std::shared_ptr<LongCounter> seq_num_counter_;
    std::shared_ptr<DataFilePathFactory> path_factory_;
    std::shared_ptr<CompactManager> compact_manager_;
    const bool enable_multi_thread_spill_;
    FilesReaderFactory files_reader_factory_;
    std::shared_ptr<MemoryPool> memory_pool_;
    std::shared_ptr<BlobConsumer> blob_consumer_;
    std::shared_ptr<Metrics> metrics_;

    std::vector<std::shared_ptr<DataFileMeta>> new_files_;
    std::vector<std::shared_ptr<DataFileMeta>> deleted_files_;
    std::vector<std::shared_ptr<DataFileMeta>> compact_before_;
    std::vector<std::shared_ptr<DataFileMeta>> compact_after_;

    std::shared_ptr<CompactDeletionFile> compact_deletion_file_;
    std::unique_ptr<RollingFileWriter<::ArrowArray*, std::shared_ptr<DataFileMeta>>> writer_;
    std::unique_ptr<AppendWriteBuffer> write_buffer_;
    Status failure_;
    std::set<std::string> inline_descriptor_fields_;
    std::set<std::string> inline_view_fields_;
    std::unique_ptr<Logger> logger_;
};

}  // namespace paimon
