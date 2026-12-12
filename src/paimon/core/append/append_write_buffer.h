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
#include <memory>
#include <vector>

#include "paimon/core/disk/file_io_channel.h"
#include "paimon/core/options/compress_options.h"
#include "paimon/result.h"
#include "paimon/status.h"

namespace arrow {
class MemoryPool;
class Schema;
class StructArray;
}  // namespace arrow

namespace paimon {

class CoreOptions;
class FileSystem;
class IOManager;
class Logger;
class MemoryPool;
class SpillChannelManager;

/// Buffers the batches written to an append-only writer until they are flushed to data files.
///
/// Batches are kept in memory and their size is reported to the write memory manager. When the
/// buffer has temporary spill storage, `TrySpill()` moves the in-memory batches to a temporary
/// Arrow IPC file instead of producing data files. `Replay()` returns every buffered batch in write
/// order: spilled batches first, then the batches still in memory.
/// @note This class is not thread-safe.
class AppendWriteBuffer {
 public:
    using Consumer = std::function<Status(const std::shared_ptr<arrow::StructArray>&)>;

    /// @param schema Schema of the buffered batches.
    /// @param io_manager Temporary storage for spill files, or nullptr to keep batches in memory
    ///                   only.
    /// @param enable_multi_thread_spill Whether spill files are written and read with threads.
    AppendWriteBuffer(const CoreOptions& options, const std::shared_ptr<arrow::Schema>& schema,
                      const std::shared_ptr<IOManager>& io_manager, bool enable_multi_thread_spill,
                      const std::shared_ptr<MemoryPool>& pool);
    ~AppendWriteBuffer();

    AppendWriteBuffer(const AppendWriteBuffer&) = delete;
    AppendWriteBuffer& operator=(const AppendWriteBuffer&) = delete;

    /// Adds a batch whose type is a struct of the buffer schema's fields. Empty batches are
    /// skipped.
    void Write(const std::shared_ptr<arrow::StructArray>& batch);

    /// Returns the estimated in-memory size of the buffered batches in bytes, i.e. the size of the
    /// Arrow buffers they reference, counting a shared buffer once per batch.
    uint64_t GetMemoryUsage() const {
        return memory_usage_;
    }

    /// Whether `TrySpill()` may spill batches to temporary files.
    bool IsSpillable() const {
        return io_manager_ != nullptr;
    }

    /// Enables spilling to the given temporary storage. Batches already in memory are kept.
    void EnableSpill(const std::shared_ptr<IOManager>& io_manager);

    bool HasData() const {
        return !in_memory_batches_.empty() || !spill_files_.empty();
    }

    /// Spills the in-memory batches to a temporary file.
    ///
    /// @return true when the in-memory batches were spilled or there were none; false, without
    ///         spilling, when the buffer cannot spill, the spill files have already reached
    ///         `write-buffer-spill.max-disk-size`, or the spill directory cannot be created, which
    ///         also stops later spills. The caller must then flush the buffer to data files. A
    ///         failure to write or close the spill file is returned as an error.
    Result<bool> TrySpill();

    /// Passes every buffered batch to `consumer` in write order. The buffer is left unchanged, so
    /// the caller decides when to `Clear()` it.
    Status Replay(const Consumer& consumer) const;

    /// Drops the buffered batches and deletes the spill files. A spill file that fails to be
    /// deleted keeps counting toward the disk usage and is deleted again by the next `Clear()`,
    /// but its rows are no longer replayed. Also retries deleting the partial file of a failed
    /// spill.
    void Clear();

    /// Returns the total size of the spill files on disk in bytes, including those that failed to
    /// be deleted.
    int64_t GetDiskUsage() const {
        return disk_usage_;
    }

    /// Returns the current spill files in write order.
    std::vector<FileIOChannel::ID> GetSpillChannels() const;

 private:
    Status Spill();
    /// @return Whether the spill file was deleted.
    bool DeleteSpillFile(const FileIOChannel::ID& channel_id) const;

    std::shared_ptr<FileSystem> fs_;
    int64_t max_disk_size_;
    CompressOptions spill_compress_options_;
    // Spill files hold each batch as a single struct column, so the batch keeps its own validity
    // bitmap, i.e. rows that are null at the top level.
    std::shared_ptr<arrow::Schema> spill_schema_;
    std::shared_ptr<IOManager> io_manager_;
    const bool enable_multi_thread_spill_;
    std::shared_ptr<MemoryPool> pool_;
    // Batches read back from spill files keep only a raw pointer to their allocation pool, and the
    // data file writer may hold them until it is closed. Keep the adapter alive with the buffer.
    std::shared_ptr<arrow::MemoryPool> arrow_pool_;
    std::shared_ptr<FileIOChannel::Enumerator> channel_enumerator_;
    std::shared_ptr<SpillChannelManager> spill_channel_manager_;

    std::vector<std::shared_ptr<arrow::StructArray>> in_memory_batches_;
    std::vector<FileChannelInfo> spill_files_;
    // Spill files that failed to be deleted and are never replayed: files whose rows were dropped
    // and partial files of failed spills.
    std::vector<FileChannelInfo> undeleted_spill_files_;
    uint64_t memory_usage_ = 0;
    int64_t disk_usage_ = 0;
    std::unique_ptr<Logger> logger_;
};

}  // namespace paimon
