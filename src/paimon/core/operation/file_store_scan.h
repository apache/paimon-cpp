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

#include <cassert>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "paimon/common/data/binary_row.h"
#include "paimon/common/metrics/metrics_impl.h"
#include "paimon/common/predicate/compound_predicate_impl.h"
#include "paimon/common/predicate/leaf_predicate_impl.h"
#include "paimon/common/predicate/literal_converter.h"
#include "paimon/common/predicate/predicate_filter.h"
#include "paimon/common/utils/field_type_utils.h"
#include "paimon/common/utils/linked_hash_map.h"
#include "paimon/core/bucket/bucket_select_converter.h"
#include "paimon/core/core_options.h"
#include "paimon/core/manifest/manifest_entry.h"
#include "paimon/core/manifest/manifest_file.h"
#include "paimon/core/manifest/manifest_file_meta.h"
#include "paimon/core/manifest/manifest_list.h"
#include "paimon/core/manifest/partition_entry.h"
#include "paimon/core/manifest/snapshot_live_manifest_entries.h"
#include "paimon/core/schema/schema_manager.h"
#include "paimon/core/snapshot.h"
#include "paimon/core/table/source/scan_mode.h"
#include "paimon/core/utils/snapshot_manager.h"
#include "paimon/executor.h"
#include "paimon/predicate/predicate_builder.h"
#include "paimon/result.h"
#include "paimon/scan_context.h"
#include "paimon/status.h"
#include "paimon/utils/row_range_index.h"

namespace arrow {
class Schema;
}  // namespace arrow

namespace paimon {
class CacheKey;
class Executor;
class FileKind;
class InternalRow;
class ManifestFile;
class ManifestFileMeta;
class ManifestList;
class ManifestRowLimit;
class MemoryPool;
class Predicate;
class ScanFilter;
class SchemaManager;
class SimpleStatsEvolution;
class SnapshotManager;
class TableSchema;
struct DataFileMeta;
struct PlanningControl;

/// Scan operation which produces a plan.
class FileStoreScan {
 public:
    virtual ~FileStoreScan() = default;
    FileStoreScan(const std::shared_ptr<SnapshotManager>& snapshot_manager,
                  const std::shared_ptr<SchemaManager>& schema_manager,
                  const std::shared_ptr<ManifestList>& manifest_list,
                  const std::shared_ptr<ManifestFile>& manifest_file,
                  const std::shared_ptr<TableSchema>& table_schema,
                  const std::shared_ptr<arrow::Schema>& schema, const CoreOptions& core_options,
                  const std::shared_ptr<Executor>& executor,
                  const std::shared_ptr<MemoryPool>& pool)
        : pool_(pool),
          schema_manager_(schema_manager),
          schema_(schema),
          table_schema_(table_schema),
          core_options_(core_options),
          snapshot_manager_(snapshot_manager),
          manifest_list_(manifest_list),
          manifest_file_(manifest_file),
          executor_(executor),
          metrics_(std::make_shared<MetricsImpl>()) {
        assert(executor_);
    }

    FileStoreScan* WithKind(const ScanMode& scan_mode) {
        scan_mode_ = scan_mode;
        return this;
    }

    FileStoreScan* WithSnapshot(const Snapshot& snapshot) {
        specified_snapshot_ = snapshot;
        return this;
    }

    void WithPlanningControl(std::shared_ptr<PlanningControl> control) {
        planning_control_ = std::move(control);
    }

    const std::shared_ptr<PlanningControl>& GetPlanningControl() const {
        return planning_control_;
    }

    Status ValidateControlledScanProfile() const;

    const std::optional<Snapshot>& GetSpecifiedSnapshot() const {
        return specified_snapshot_;
    }

    FileStoreScan* WithLevelFilter(const std::function<bool(int32_t)>& level_filter) {
        level_filter_ = level_filter;
        return this;
    }

    FileStoreScan* OnlyReadRealBuckets() {
        only_read_real_buckets_ = true;
        return this;
    }

    FileStoreScan* WithRowRangeIndex(const RowRangeIndex& row_range_index) {
        row_range_index_ = row_range_index;
        return this;
    }

    /// Replaces the partition filter taken from the scan filter; a null filter accepts every
    /// partition. `partition_schema` holds the partition fields the filter is indexed by.
    FileStoreScan* WithPartitionFilter(const std::shared_ptr<PredicateFilter>& partition_filter,
                                       const std::shared_ptr<arrow::Schema>& partition_schema) {
        partition_filter_ = partition_filter;
        partition_schema_ = partition_schema;
        return this;
    }

    FileStoreScan* WithTablePath(const std::string& table_path) {
        table_path_ = table_path;
        return this;
    }

    virtual FileStoreScan* EnableValueFilter() {
        return this;
    }

    virtual FileStoreScan* EnableValueFilterForLevels(
        const std::function<bool(int32_t)>& level_filter) {
        return this;
    }

    /// Drop value statistics from entries after all scan filters have been applied.
    ///
    /// @return This scan for chained configuration.
    FileStoreScan* EnableDropStats() {
        drop_stats_ = true;
        return this;
    }

    const std::shared_ptr<SnapshotManager>& GetSnapshotManager() const {
        return snapshot_manager_;
    }

    const CoreOptions& GetCoreOptions() const {
        return core_options_;
    }

    std::shared_ptr<PredicateFilter> GetNonPartitionPredicate() const {
        return predicates_;
    }

    bool HasNonPartitionFilter() const {
        return predicates_ != nullptr || has_virtual_field_filter_;
    }

    const std::optional<RowRangeIndex>& GetRowRangeIndex() const {
        return row_range_index_;
    }

    std::shared_ptr<PredicateFilter> GetPartitionPredicate() const {
        return partition_filter_;
    }

    std::shared_ptr<Metrics> GetScanMetrics() const {
        auto snapshot = std::make_shared<MetricsImpl>();
        snapshot->Overwrite(metrics_);
        return snapshot;
    }

    static Result<std::shared_ptr<PredicateFilter>> CreatePartitionPredicate(
        const std::vector<std::string>& partition_keys, const std::string& partition_default_name,
        const std::shared_ptr<arrow::Schema>& arrow_schema,
        const std::vector<std::map<std::string, std::string>>& partition_filters);

    class RawPlan {
     public:
        RawPlan(const ScanMode& scan_mode, const std::optional<Snapshot>& snapshot,
                std::vector<ManifestEntry>&& entries)
            : snapshot_(snapshot), manifest_entries_(std::move(entries)), scan_mode_(scan_mode) {}

        const std::optional<Snapshot>& GetSnapshot() const {
            return snapshot_;
        }

        std::optional<int64_t> SnapshotId() const {
            return snapshot_ == std::nullopt ? std::optional<int64_t>() : snapshot_.value().Id();
        }
        ScanMode GetScanMode() const {
            return scan_mode_;
        }

        // will move the manifest_entries_
        std::vector<ManifestEntry>&& Files() {
            return std::move(manifest_entries_);
        }

        /// Result `ManifestEntry` files with specific file kind.
        // will move the manifest_entries_
        std::vector<ManifestEntry> Files(const FileKind& kind);

        using GroupFiles =
            LinkedHashMap<BinaryRow, LinkedHashMap<int32_t, std::vector<ManifestEntry>>>;
        /// Return a map group by partition and bucket.
        static GroupFiles GroupByPartFiles(std::vector<ManifestEntry>&& files);

     private:
        std::optional<Snapshot> snapshot_;
        std::vector<ManifestEntry> manifest_entries_;
        ScanMode scan_mode_;
    };

    /// Produce a `Plan` of FileStoreScan.
    Result<std::shared_ptr<RawPlan>> CreatePlan() const;

    Result<std::vector<PartitionEntry>> ReadPartitionEntries() const;

    /// Merge raw manifest entries into the set of currently-live files.
    ///
    /// Entries are deduplicated by identifier. A Delete cancels the corresponding Add, and
    /// lingering Delete entries are omitted from the result.
    static Status MergeLiveEntries(const std::vector<ManifestEntry>& unmerged_entries,
                                   std::vector<ManifestEntry>* live_entries);

 protected:
    /// @note Keep this thread-safe.
    virtual Result<bool> FilterByStats(const ManifestEntry& entry) const = 0;

    virtual Result<std::vector<ManifestEntry>> PostFilterManifestEntries(
        std::vector<ManifestEntry>&& entries) const {
        return std::move(entries);
    }

    virtual Result<std::vector<ManifestEntry>> FilterWholeBucketByStats(
        std::vector<ManifestEntry>&& entries) const {
        return std::move(entries);
    }

    virtual bool WholeBucketFilterEnabled() const {
        return false;
    }
    Status SplitAndSetFilter(const std::vector<std::string>& partition_keys,
                             const std::shared_ptr<arrow::Schema>& arrow_schema,
                             const std::shared_ptr<ScanFilter>& scan_filters);

    // When schema evolves, predicates might contain fields requiring casting. To avoid false
    // negatives when filtering by stats, we exclude those fields from predicate.
    static Result<std::shared_ptr<Predicate>> ReconstructPredicateWithNonCastedFields(
        const std::shared_ptr<Predicate>& predicate,
        const std::shared_ptr<SimpleStatsEvolution>& evolution);

    /// Tests only an index embedded in DataFileMeta. External index files are evaluated while
    /// reading the retained files.
    Result<bool> TestFileIndex(const std::shared_ptr<Predicate>& predicate,
                               const std::shared_ptr<DataFileMeta>& meta,
                               const std::shared_ptr<SimpleStatsEvolution>& evolution,
                               const std::shared_ptr<TableSchema>& data_schema) const;

 private:
    Status ReadManifests(std::optional<Snapshot>* snapshot,
                         std::vector<ManifestFileMeta>* all_manifests,
                         std::vector<ManifestFileMeta>* filtered_manifests) const;
    Result<std::optional<Snapshot>> ReadSnapshot() const;
    Status ReadManifestLists(const std::optional<Snapshot>& snapshot,
                             std::vector<ManifestFileMeta>* all_manifests,
                             std::vector<ManifestFileMeta>* filtered_manifests) const;

    Status ReadManifestsWithSnapshot(const Snapshot& snapshot,
                                     std::vector<ManifestFileMeta>* manifests) const;

    Status ReadManifestEntries(const std::vector<ManifestFileMeta>& manifest_metas,
                               std::vector<ManifestEntry>* manifest_entries) const;

    /// Read request-filtered entries while caching complete bucket snapshots.
    /// @return Number of entries considered before request-specific filtering.
    Result<uint64_t> ReadManifestEntriesWithCache(
        const Snapshot& snapshot, int32_t bucket, std::vector<ManifestFileMeta>* all_manifest_metas,
        std::vector<ManifestFileMeta>* filtered_manifest_metas,
        std::vector<ManifestEntry>* manifest_entries, bool* cache_hit,
        int64_t* all_data_files) const;
    std::shared_ptr<CacheKey> CreateSnapshotLiveManifestEntriesCacheKey(int32_t bucket) const;
    Status StoreSnapshotLiveManifestEntries(int32_t bucket,
                                            const SnapshotLiveManifestEntries& entries) const;

    Status ReadAndMergeBucketFileEntries(const std::vector<ManifestFileMeta>& manifest_metas,
                                         int32_t bucket,
                                         std::vector<ManifestEntry>* merged_entries) const;

    Status ReadAndMergeFileEntries(const std::vector<ManifestFileMeta>& manifest_metas,
                                   std::vector<ManifestEntry>* merged_entries) const;

    Status ReadAndNoMergeFileEntries(const std::vector<ManifestFileMeta>& manifest_metas,
                                     std::vector<ManifestEntry>* manifest_entries) const;

    Status ReadFileEntries(const std::vector<ManifestFileMeta>& manifest_metas,
                           bool apply_scan_filter,
                           std::vector<ManifestEntry>* manifest_entries) const;

    bool MayContainBucket(const ManifestFileMeta& manifest, int32_t bucket) const;

    Result<bool> FilterManifestFileMeta(const ManifestFileMeta& manifest) const;

    bool FilterManifestByRowRanges(const ManifestFileMeta& manifest) const;

    Status ReadManifestFileMeta(const ManifestFileMeta& manifest,
                                std::vector<ManifestEntry>* entries,
                                ManifestRowLimit* row_limit = nullptr) const;

    /// If provided, predicate_failed must initially be false and outlive the synchronous callback.
    /// Only predicate evaluation errors set it; partition decoding errors leave it unchanged.
    std::function<Result<bool>(const InternalRow&)> CreateManifestEntryRowFilter(
        bool* predicate_failed) const;

    Result<bool> FilterManifestEntry(const ManifestEntry& entry) const;
    Result<bool> FilterNonPartitionManifestEntry(const ManifestEntry& entry) const;

 protected:
    std::shared_ptr<MemoryPool> pool_;
    std::shared_ptr<SchemaManager> schema_manager_;
    std::shared_ptr<PredicateFilter> predicates_;
    std::shared_ptr<arrow::Schema> schema_;
    std::shared_ptr<TableSchema> table_schema_;
    std::optional<RowRangeIndex> row_range_index_;

    ScanMode scan_mode_ = ScanMode::ALL;
    CoreOptions core_options_;

 private:
    bool only_read_real_buckets_ = false;
    std::shared_ptr<SnapshotManager> snapshot_manager_;
    std::shared_ptr<ManifestList> manifest_list_;
    std::shared_ptr<ManifestFile> manifest_file_;
    std::shared_ptr<arrow::Schema> partition_schema_;
    std::shared_ptr<PredicateFilter> partition_filter_;
    std::shared_ptr<Executor> executor_;
    std::optional<int32_t> bucket_filter_;
    std::unique_ptr<BucketSelector> bucket_selector_;
    std::function<bool(int32_t)> level_filter_;
    std::optional<Snapshot> specified_snapshot_;
    std::shared_ptr<Metrics> metrics_;
    std::shared_ptr<PlanningControl> planning_control_;
    std::string table_path_;
    bool drop_stats_ = false;
    bool has_virtual_field_filter_ = false;
};
}  // namespace paimon
