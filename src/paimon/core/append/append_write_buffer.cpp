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

#include "paimon/core/append/append_write_buffer.h"

#include <string>
#include <utility>

#include "arrow/array/array_nested.h"
#include "arrow/record_batch.h"
#include "arrow/type.h"
#include "arrow/util/byte_size.h"
#include "paimon/common/utils/arrow/mem_utils.h"
#include "paimon/common/utils/checked_cast.h"
#include "paimon/common/utils/scope_guard.h"
#include "paimon/core/core_options.h"
#include "paimon/core/disk/io_manager.h"
#include "paimon/core/io/arrow_ipc_file.h"
#include "paimon/core/mergetree/spill_channel_manager.h"
#include "paimon/core/mergetree/spill_writer.h"
#include "paimon/logging.h"

namespace paimon {

AppendWriteBuffer::AppendWriteBuffer(const CoreOptions& options,
                                     const std::shared_ptr<arrow::Schema>& schema,
                                     const std::shared_ptr<IOManager>& io_manager,
                                     bool enable_multi_thread_spill,
                                     const std::shared_ptr<MemoryPool>& pool)
    : fs_(options.GetFileSystem()),
      max_disk_size_(options.GetWriteBufferSpillMaxDiskSize()),
      spill_compress_options_(options.GetSpillCompressOptions()),
      spill_schema_(arrow::schema({arrow::field("row", arrow::struct_(schema->fields()))})),
      io_manager_(io_manager),
      enable_multi_thread_spill_(enable_multi_thread_spill),
      pool_(pool),
      arrow_pool_(GetArrowPool(pool)),
      spill_channel_manager_(std::make_shared<SpillChannelManager>(fs_, /*initial_capacity=*/0)),
      logger_(Logger::GetLogger("AppendWriteBuffer")) {}

AppendWriteBuffer::~AppendWriteBuffer() {
    Clear();
}

void AppendWriteBuffer::Write(const std::shared_ptr<arrow::StructArray>& batch) {
    if (batch->length() == 0) {
        return;
    }
    memory_usage_ += static_cast<uint64_t>(arrow::util::TotalBufferSize(*batch->data()));
    in_memory_batches_.push_back(batch);
}

void AppendWriteBuffer::EnableSpill(const std::shared_ptr<IOManager>& io_manager) {
    if (io_manager_ == nullptr) {
        io_manager_ = io_manager;
    }
}

Result<bool> AppendWriteBuffer::TrySpill() {
    if (!IsSpillable() || disk_usage_ >= max_disk_size_) {
        return false;
    }
    if (in_memory_batches_.empty()) {
        return true;
    }
    if (channel_enumerator_ == nullptr) {
        Result<std::shared_ptr<FileIOChannel::Enumerator>> enumerator =
            io_manager_->CreateChannelEnumerator();
        if (!enumerator.ok()) {
            // Nothing was written yet, so the buffered rows can still go to data files.
            PAIMON_LOG_WARN(logger_,
                            "Cannot create the spill directory under %s, so the write buffer "
                            "stops spilling and flushes data files instead: %s",
                            io_manager_->GetTempDir().c_str(),
                            enumerator.status().ToString().c_str());
            io_manager_.reset();
            return false;
        }
        channel_enumerator_ = std::move(enumerator).value();
    }
    PAIMON_RETURN_NOT_OK(Spill());
    return true;
}

Status AppendWriteBuffer::Spill() {
    PAIMON_ASSIGN_OR_RAISE(
        std::unique_ptr<SpillWriter> spill_writer,
        SpillWriter::Create(fs_, spill_schema_, channel_enumerator_, spill_channel_manager_,
                            spill_compress_options_.compress, spill_compress_options_.zstd_level,
                            enable_multi_thread_spill_, pool_));
    auto cleanup_guard = ScopeGuard([&]() {
        const FileIOChannel::ID& channel_id = spill_writer->GetChannelId();
        if (!DeleteSpillFile(channel_id)) {
            // Clear() deletes it again. Its size may be unknown, so it is not counted.
            undeleted_spill_files_.push_back(FileChannelInfo{channel_id, /*file_size=*/0});
        }
    });
    for (const std::shared_ptr<arrow::StructArray>& batch : in_memory_batches_) {
        std::shared_ptr<arrow::RecordBatch> record_batch =
            arrow::RecordBatch::Make(spill_schema_, batch->length(), {batch});
        PAIMON_RETURN_NOT_OK(spill_writer->WriteBatch(record_batch));
    }
    PAIMON_RETURN_NOT_OK(spill_writer->Close());
    PAIMON_ASSIGN_OR_RAISE(int64_t file_size, spill_writer->GetFileSize());
    cleanup_guard.Release();

    spill_files_.push_back(FileChannelInfo{spill_writer->GetChannelId(), file_size});
    disk_usage_ += file_size;
    PAIMON_LOG_DEBUG(logger_,
                     "Spilled %zu batches (%lu bytes in memory) to %s (%ld bytes), "
                     "%zu spill files use %ld bytes",
                     in_memory_batches_.size(), memory_usage_,
                     spill_writer->GetChannelId().GetPath().c_str(), file_size, spill_files_.size(),
                     disk_usage_);
    in_memory_batches_.clear();
    memory_usage_ = 0;
    return Status::OK();
}

Status AppendWriteBuffer::Replay(const Consumer& consumer) const {
    for (const FileChannelInfo& spill_file : spill_files_) {
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<ArrowIpcFileReader> reader,
                               ArrowIpcFileReader::Open(fs_, spill_file.channel_id.GetPath(),
                                                        enable_multi_thread_spill_, arrow_pool_));
        for (int32_t i = 0; i < reader->GetRecordBatchCount(); ++i) {
            PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::RecordBatch> record_batch,
                                   reader->ReadRecordBatch(i));
            if (record_batch->num_columns() != 1 ||
                !record_batch->column(0)->type()->Equals(spill_schema_->field(0)->type())) {
                return Status::Invalid("Spill file ", spill_file.channel_id.GetPath(),
                                       " does not match the write buffer schema: ",
                                       record_batch->schema()->ToString());
            }
            PAIMON_RETURN_NOT_OK(
                consumer(checked_pointer_cast<arrow::StructArray>(record_batch->column(0))));
        }
        reader->Close();
    }
    for (const std::shared_ptr<arrow::StructArray>& batch : in_memory_batches_) {
        PAIMON_RETURN_NOT_OK(consumer(batch));
    }
    return Status::OK();
}

void AppendWriteBuffer::Clear() {
    in_memory_batches_.clear();
    memory_usage_ = 0;
    undeleted_spill_files_.insert(undeleted_spill_files_.end(), spill_files_.begin(),
                                  spill_files_.end());
    spill_files_.clear();
    std::vector<FileChannelInfo> remaining;
    disk_usage_ = 0;
    for (const FileChannelInfo& spill_file : undeleted_spill_files_) {
        if (!DeleteSpillFile(spill_file.channel_id)) {
            remaining.push_back(spill_file);
            disk_usage_ += spill_file.file_size;
        }
    }
    undeleted_spill_files_ = std::move(remaining);
}

bool AppendWriteBuffer::DeleteSpillFile(const FileIOChannel::ID& channel_id) const {
    Status status = spill_channel_manager_->DeleteChannel(channel_id);
    if (!status.ok()) {
        PAIMON_LOG_WARN(logger_, "Failed to delete spill file %s: %s", channel_id.GetPath().c_str(),
                        status.ToString().c_str());
    }
    return status.ok();
}

std::vector<FileIOChannel::ID> AppendWriteBuffer::GetSpillChannels() const {
    std::vector<FileIOChannel::ID> channels;
    channels.reserve(spill_files_.size());
    for (const FileChannelInfo& spill_file : spill_files_) {
        channels.push_back(spill_file.channel_id);
    }
    return channels;
}

}  // namespace paimon
