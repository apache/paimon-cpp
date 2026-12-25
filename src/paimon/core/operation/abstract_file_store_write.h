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

#include <atomic>
#include <cstdint>
#include <functional>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <string>
#include <unordered_map>
#include <vector>

#include "arrow/type.h"
#include "paimon/commit_message.h"
#include "paimon/common/data/binary_row.h"
#include "paimon/common/io/cache/cache_manager.h"
#include "paimon/core/core_options.h"
#include "paimon/core/deletionvectors/bucketed_dv_maintainer.h"
#include "paimon/core/index/bucket_assigner.h"
#include "paimon/core/index/dynamic_bucket_index_maintainer.h"
#include "paimon/core/index/pk/bucketed_primary_key_index_maintainer.h"
#include "paimon/core/memory/writer_memory_manager.h"
#include "paimon/core/realtime/realtime_context_impl.h"
#include "paimon/file_store_write.h"
#include "paimon/logging.h"
#include "paimon/metrics.h"
#include "paimon/result.h"
#include "paimon/status.h"
#include "paimon/type_fwd.h"

struct ArrowSchema;

namespace arrow {
class MemoryPool;
class Schema;
}  // namespace arrow

namespace paimon {

struct DataFileMeta;
class BatchWriter;
class CompactionMetrics;
class FileStoreScan;
class FileStorePathFactory;
class ScanFilter;
class Snapshot;
class SnapshotManager;
class SchemaManager;
class TableSchema;
class MetricsImpl;
class BinaryRow;
class Executor;
class MemoryPool;
class RecordBatch;
class RestoreFiles;
class IOManager;
class RealtimeContext;
class RealtimeSchemaLayout;

class AbstractFileStoreWrite : public FileStoreWrite {
 public:
    // schema indicates all fields in table schema, write_schema indicates actual write fields while
    // "data-evolution.enabled" is true
    AbstractFileStoreWrite(
        const std::shared_ptr<FileStorePathFactory>& file_store_path_factory,
        const std::shared_ptr<SnapshotManager>& snapshot_manager,
        const std::shared_ptr<SchemaManager>& schema_manager, const std::string& commit_user,
        const std::string& root_path, const std::shared_ptr<TableSchema>& table_schema,
        const std::shared_ptr<arrow::Schema>& schema,
        const std::shared_ptr<arrow::Schema>& write_schema,
        const std::shared_ptr<RealtimeSchemaLayout>& realtime_schema_layout,
        const std::shared_ptr<arrow::Schema>& partition_schema,
        const std::shared_ptr<DynamicBucketIndexMaintainer::Factory>&
            dynamic_bucket_maintainer_factory,
        std::unique_ptr<BucketAssigner>&& bucket_assigner,
        const std::shared_ptr<BucketedDvMaintainer::Factory>& dv_maintainer_factory,
        const std::shared_ptr<BucketedPrimaryKeyIndexMaintainer::Factory>&
            primary_key_index_maintainer_factory,
        const std::shared_ptr<IOManager>& io_manager, const CoreOptions& options,
        bool ignore_previous_files, bool is_streaming_mode, bool ignore_num_bucket_check,
        const std::shared_ptr<Executor>& executor, const std::shared_ptr<MemoryPool>& pool);

    Status Write(std::unique_ptr<RecordBatch>&& batch) override;
    Status Seal() override;
    Status Compact(const std::map<std::string, std::string>& partition, int32_t bucket,
                   bool full_compaction) override;

    Result<std::vector<std::shared_ptr<CommitMessage>>> PrepareCommit(
        bool wait_compaction, int64_t commit_identifier) override;
    Result<std::vector<RealtimeCommitProgress>> PrepareCommitWithProgress(
        int64_t commit_identifier) override;
    Status Close() override;
    std::shared_ptr<Metrics> GetMetrics() const override;
    Result<std::optional<int64_t>> GetBaseSnapshotId(
        const std::map<std::string, std::string>& partition, int32_t bucket) const override;

    const CoreOptions& GetOptions() const {
        return options_;
    }

    template <typename T>
    struct WriterContainer {
     public:
        WriterContainer() = default;
        WriterContainer(
            const std::shared_ptr<T>& writer, int32_t total_buckets,
            const std::optional<int64_t>& base_snapshot_id,
            const std::shared_ptr<DynamicBucketIndexMaintainer>& dynamic_bucket_maintainer,
            const std::shared_ptr<BucketedPrimaryKeyIndexMaintainer>& primary_key_index_maintainer)
            : writer(writer),
              total_buckets(total_buckets),
              base_snapshot_id(base_snapshot_id),
              dynamic_bucket_maintainer(dynamic_bucket_maintainer),
              primary_key_index_maintainer(primary_key_index_maintainer) {}
        std::shared_ptr<T> writer;
        int64_t last_modified_commit_identifier = std::numeric_limits<int64_t>::min();
        int32_t total_buckets = -1;
        std::optional<int64_t> base_snapshot_id;
        std::shared_ptr<DynamicBucketIndexMaintainer> dynamic_bucket_maintainer;
        std::shared_ptr<BucketedPrimaryKeyIndexMaintainer> primary_key_index_maintainer;
    };

 protected:
    virtual Result<std::shared_ptr<BatchWriter>> CreateWriter(
        const BinaryRow& partition, int32_t bucket,
        const std::vector<std::shared_ptr<DataFileMeta>>& restore_data_files,
        int64_t restore_max_seq_number,
        const std::shared_ptr<BucketedDvMaintainer>& dv_maintainer) = 0;

    virtual Result<std::unique_ptr<FileStoreScan>> CreateFileStoreScan(
        const std::shared_ptr<ScanFilter>& filter) const = 0;

    virtual bool IsRealtimeWrite() const {
        return false;
    }

    virtual std::shared_ptr<RealtimeContext> GetRealtimeContext() const {
        return nullptr;
    }

    Status RefreshRealtimeCommittedProgress(int64_t snapshot_id,
                                            const RealtimeOffsetMap& committed_offsets,
                                            const RealtimeDataFileMap& committed_data_files);

    Result<std::shared_ptr<BatchWriter>> GetWriter(const BinaryRow& partition, int32_t bucket);

    /// Whether `ForceBufferSpill()` may still switch the writers, checked before counting
    /// them for every new writer.
    virtual bool CanForceBufferSpill() const {
        return false;
    }

    /// Called before a writer is created once the number of active writers has reached
    /// `write-max-writers-to-spill`, so that many concurrent writers do not run out of memory.
    /// Runs while the writer map is locked; use `VisitWritersLocked()` to reach the writers.
    /// @param active_writer_count The number of active writers, not counting the one about to be
    ///                            created.
    virtual Status ForceBufferSpill(int64_t active_writer_count) {
        return Status::OK();
    }

    /// Passes every active writer with its partition and bucket to `visitor`. Only call it while
    /// the writer map is locked, as it is inside `ForceBufferSpill()`.
    Status VisitWritersLocked(
        const std::function<Status(const BinaryRow&, int32_t, const std::shared_ptr<BatchWriter>&)>&
            visitor) const;

    Result<std::shared_ptr<RestoreFiles>> ScanExistingFileMetas(const BinaryRow& partition,
                                                                int32_t bucket) const;
    int32_t GetDefaultBucketNum() const;

    std::shared_ptr<MemoryPool> pool_;
    std::shared_ptr<arrow::MemoryPool> arrow_pool_;
    std::shared_ptr<Executor> executor_;
    std::shared_ptr<FileStorePathFactory> file_store_path_factory_;
    std::shared_ptr<SnapshotManager> snapshot_manager_;
    std::shared_ptr<SchemaManager> schema_manager_;
    std::string commit_user_;
    std::string root_path_;
    std::shared_ptr<arrow::Schema> schema_;
    std::shared_ptr<arrow::Schema> write_schema_;
    std::shared_ptr<RealtimeSchemaLayout> realtime_schema_layout_;
    std::shared_ptr<TableSchema> table_schema_;
    std::shared_ptr<arrow::Schema> partition_schema_;
    std::shared_ptr<DynamicBucketIndexMaintainer::Factory> dynamic_bucket_maintainer_factory_;
    std::unique_ptr<BucketAssigner> bucket_assigner_;
    std::shared_ptr<BucketedDvMaintainer::Factory> dv_maintainer_factory_;
    std::shared_ptr<BucketedPrimaryKeyIndexMaintainer::Factory>
        primary_key_index_maintainer_factory_;
    std::shared_ptr<IOManager> io_manager_;
    std::shared_ptr<CacheManager> cache_manager_;
    std::unique_ptr<WriterMemoryManager> writer_memory_manager_;

    CoreOptions options_;
    std::shared_ptr<Executor> compact_executor_;
    std::shared_ptr<CompactionMetrics> compaction_metrics_;

 private:
    enum class DynamicBucketRoutingMode {
        kUnset = 0,
        kAutoAssign,
        kExplicitBucket,
    };

    struct WriterHandle {
        std::shared_ptr<BatchWriter> writer;
        std::shared_ptr<DynamicBucketIndexMaintainer> dynamic_bucket_maintainer;
    };

    Result<WriterHandle> GetWriterHandle(const BinaryRow& partition, int32_t bucket);
    Status ValidateDynamicBucketRoutingMode(bool has_specified_bucket) const;
    void UpdateDynamicBucketRoutingMode(bool has_specified_bucket);
    std::string FormatPartitionForLog(const BinaryRow& partition) const;
    Result<std::map<int32_t, std::vector<int32_t>>> AssignDynamicBuckets(
        const BinaryRow& partition, const std::vector<int32_t>& key_hashes);
    Status SplitAndWriteDynamicBucketBatch(
        const BinaryRow& partition, const std::shared_ptr<arrow::StructArray>& struct_array,
        const std::map<std::string, std::string>& partition_map,
        const std::vector<RecordBatch::RowKind>& row_kinds, const std::vector<int32_t>& key_hashes,
        const std::map<int32_t, std::vector<int32_t>>& bucket_to_rows);
    Status WriteDynamicBucketBatch(std::unique_ptr<RecordBatch>&& batch,
                                   const std::shared_ptr<arrow::Array>& imported_data);
    Status WriteToBucket(const BinaryRow& partition, int32_t bucket,
                         std::unique_ptr<RecordBatch>&& batch,
                         const std::vector<int32_t>* key_hashes);

    Status CheckDynamicBucketWriteUsable() const;
    Status PoisonDynamicBucketWrite(const Status& cause);
    Status CheckRealtimeWriteUsable() const;
    void InvalidateRealtimeContext();
    Status PoisonRealtimeWrite(const Status& cause);
    /// Returns the number of active writers. Only call it while the writer map is locked.
    int64_t GetActiveWriterCountLocked() const;

    Result<std::vector<RealtimeCommitProgress>> PrepareRealtimeCommit();

 private:
    std::unordered_map<BinaryRow, std::unordered_map<int32_t, WriterContainer<BatchWriter>>>
        writers_;
    mutable std::mutex writers_mutex_;
    std::mutex realtime_seal_prepare_mutex_;
    // Seal/prepare may flush concurrently with writes, but cannot return before an in-flight
    // write has published its outcome, including invalidating the context on failure.
    std::shared_mutex realtime_write_completion_mutex_;
    std::mutex realtime_metrics_mutex_;
    bool ignore_previous_files_ = false;
    bool is_streaming_mode_ = false;
    bool ignore_num_bucket_check_ = false;
    bool batch_committed_ = false;
    DynamicBucketRoutingMode dynamic_bucket_routing_mode_ = DynamicBucketRoutingMode::kUnset;
    bool dynamic_bucket_write_poisoned_ = false;
    std::atomic<bool> realtime_write_poisoned_{false};

    std::shared_ptr<MetricsImpl> metrics_;
    std::unique_ptr<Logger> logger_;
};

}  // namespace paimon
