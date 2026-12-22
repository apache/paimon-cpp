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

#pragma once

#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <tuple>
#include <vector>

#include "paimon/common/predicate/predicate_filter.h"
#include "paimon/core/core_options.h"
#include "paimon/core/global_index/centroid_router.h"
#include "paimon/core/global_index/global_index_evaluator.h"
#include "paimon/core/global_index/global_index_evaluator_impl.h"
#include "paimon/core/global_index/global_index_file_manager.h"
#include "paimon/core/global_index/live_row_global_index_reader.h"
#include "paimon/core/index/index_file_meta.h"
#include "paimon/core/index/index_path_factory.h"
#include "paimon/core/schema/schema_manager.h"
#include "paimon/core/schema/table_schema.h"
#include "paimon/core/snapshot.h"
#include "paimon/global_index/global_index_io_meta.h"
#include "paimon/global_index/global_index_scan.h"

namespace paimon {
class GlobalIndexer;

class GlobalIndexScanImpl : public GlobalIndexScan {
 public:
    static Result<std::unique_ptr<GlobalIndexScanImpl>> Create(
        const std::string& root_path, const std::shared_ptr<TableSchema>& table_schema,
        const Snapshot& snapshot, const std::shared_ptr<PredicateFilter>& partitions,
        const CoreOptions& options, const std::shared_ptr<Executor>& executor,
        const std::shared_ptr<MemoryPool>& pool);

    static Result<std::unique_ptr<GlobalIndexScanImpl>> Create(
        const std::string& root_path, const std::shared_ptr<TableSchema>& table_schema,
        const Snapshot& snapshot, const std::shared_ptr<PredicateFilter>& partitions,
        const CoreOptions& options, const std::shared_ptr<Executor>& executor,
        const std::shared_ptr<MemoryPool>& pool, bool log_skipped_incompatible_files);

    /// Creates a scan of `index_files` alone, to pre-filter the rows of a search, as Java
    /// `DataEvolutionGlobalIndexScanner#createForScalarFilters` does. Files of multi-field indexes
    /// are left out, as the coverage of a filter is decided per column.
    static std::unique_ptr<GlobalIndexScanImpl> CreateForScalarFilters(
        const std::shared_ptr<TableSchema>& table_schema, const CoreOptions& options,
        const std::shared_ptr<IndexPathFactory>& path_factory,
        const std::vector<std::shared_ptr<IndexFileMeta>>& index_files,
        const std::shared_ptr<Executor>& executor, const std::shared_ptr<MemoryPool>& pool);

    /// Returns an explicitly supplied executor unchanged. Otherwise, creates a pool with
    /// `global-index.thread-num` threads (default: CPU count). Non-positive counts are invalid.
    static Result<std::shared_ptr<Executor>> GetOrCreateExecutor(
        const std::shared_ptr<Executor>& executor, const CoreOptions& options);

    /// Returns whether a Data Evolution scalar `index_file` is compatible with `target_schema`
    /// (aligned with Java `DataEvolutionIndexSchema#isCompatible`). Checks that every indexed
    /// field still exists and, when `DataEvolutionIndexSourceMeta` records a source schema ID,
    /// that each indexed field keeps the same type; returns false if the source metadata is
    /// unrecognized or its historical schema file no longer exists.
    static Result<bool> IsIndexFileSchemaCompatible(
        const IndexFileMeta& index_file, const TableSchema& target_schema,
        SchemaManager* schema_manager,
        std::map<int64_t, std::shared_ptr<TableSchema>>* schema_cache);

    /// Opens a shard reader for `field` over `range` and wraps it with `OffsetGlobalIndexReader`.
    static Result<std::shared_ptr<GlobalIndexReader>> OpenShardReader(
        const DataField& field, const GlobalIndexer& indexer,
        const std::shared_ptr<GlobalIndexFileManager>& index_file_manager, const Range& range,
        const std::vector<GlobalIndexIOMeta>& files,
        const std::optional<std::vector<Range>>& local_row_ranges,
        const std::shared_ptr<MemoryPool>& pool);

    struct SkippedScalarIndexSummary {
        size_t file_count = 0;
        std::set<std::string> fields;
        std::set<int64_t> source_schema_ids;
        bool has_unknown_source_schema = false;

        void Record(const IndexFileMeta& file, const TableSchema& target_schema);
        std::string FormatDetails() const;
    };

    /// Field ID -> row ranges of Data Evolution scalar index files skipped as schema-incompatible.
    const std::map<int32_t, std::vector<Range>>& IncompatibleScalarRanges() const {
        return incompatible_scalar_ranges_;
    }

    const SkippedScalarIndexSummary& SkippedScalarSummary() const {
        return skipped_scalar_summary_;
    }

    Result<std::vector<CentroidIndexFields>> GetCentroidIndexFields(
        const std::string& field_name) const override;
    Result<std::vector<int32_t>> RouteCentroids(const CentroidIndexFields& index,
                                                const VectorSearch& search,
                                                int32_t nprobe) const override;
    Result<std::shared_ptr<GlobalIndexReader>> CreateReader(const CentroidIndexFields& index,
                                                            int32_t centroid_id) const override;

    Result<std::shared_ptr<GlobalIndexResult>> Scan(const std::shared_ptr<Predicate>& predicate);

    /// Evaluates `predicate` and reports the fields that decided the result, as Java
    /// `DataEvolutionGlobalIndexScanner#scanWithCoverage` does. Unlike `Scan()`, the indexes of a
    /// field are read as one union: indexes of different types may cover different rows, so
    /// intersecting them would drop the rows that only one of them covers.
    /// When provided, restricts scalar index files and branch evaluation to `row_ranges` and
    /// `live_rows`.
    /// @return The evaluation, or nullopt if the indexes cannot evaluate the predicate.
    Result<std::optional<GlobalIndexEvaluatorImpl::Evaluation>> ScanWithCoverage(
        const std::shared_ptr<Predicate>& predicate) const;
    Result<std::optional<GlobalIndexEvaluatorImpl::Evaluation>> ScanWithCoverage(
        const std::shared_ptr<Predicate>& predicate, const std::optional<RowRangeIndex>& row_ranges,
        const RoaringBitmap64* live_rows) const;

    Result<std::vector<std::shared_ptr<GlobalIndexReader>>> CreateReaders(
        const std::string& field_name,
        const std::optional<RowRangeIndex>& row_range_index) const override;

    Result<std::shared_ptr<GlobalIndexReader>> CreateReader(
        const std::string& field_name, const std::string& index_type,
        const std::optional<RowRangeIndex>& row_range_index) const override;

    Result<std::vector<std::shared_ptr<GlobalIndexReader>>> CreateReaders(
        int32_t field_id, const std::optional<RowRangeIndex>& row_range_index) const override;

 private:
    /// Field ID -> index type -> inclusive row range -> index files covering that range.
    using IndexMetaMap =
        std::map<int32_t, std::map<std::string,
                                   std::map<Range, std::vector<std::shared_ptr<IndexFileMeta>>>>>;
    /// Manifest field ID, index type, partition (column name -> value), and inclusive row range.
    using CentroidKey = std::tuple<int32_t, std::string, std::map<std::string, std::string>, Range>;
    struct CentroidGroup {
        std::shared_ptr<IndexFileMeta> router;
        int32_t nlist = 0;
        // An extension can add a file for the same centroid at a new row ID offset.
        std::map<int32_t, std::map<int64_t, std::shared_ptr<IndexFileMeta>>> shards;
        std::vector<int32_t> extra_field_ids;
        std::mutex mutex;
        std::unique_ptr<CentroidRouter> router_model;
        // Centroid ID -> cached shard reader.
        std::map<int32_t, std::shared_ptr<GlobalIndexReader>> readers;
        LiveRowGlobalIndexReader::LiveRowsSupplier live_rows;
    };
    /// Group key -> router, shard files, extra field IDs, and cached readers for that group.
    using CentroidGroups = std::map<CentroidKey, std::shared_ptr<CentroidGroup>>;
    Result<std::shared_ptr<CentroidGroup>> FindCentroidGroup(
        const CentroidIndexFields& index) const;
    static Status AddCentroidFile(const std::shared_ptr<IndexFileMeta>& file,
                                  const CentroidKey& key, CentroidGroups* groups);

    /// Loads the rows live in the scanned snapshot among the data files whose row ids intersect the
    /// given row ranges.
    using LiveRowsLoader =
        std::function<Result<std::optional<RoaringBitmap64>>(const RowRangeIndex&)>;

    GlobalIndexScanImpl(const std::shared_ptr<TableSchema>& table_schema,
                        const CoreOptions& options,
                        const std::shared_ptr<IndexPathFactory>& path_factory,
                        IndexMetaMap&& index_metas, CentroidGroups&& centroid_groups,
                        std::map<int32_t, std::vector<Range>>&& incompatible_scalar_ranges,
                        SkippedScalarIndexSummary&& skipped_scalar_summary,
                        LiveRowsLoader load_live_rows, const std::shared_ptr<Executor>& executor,
                        const std::shared_ptr<MemoryPool>& pool);

    Result<std::shared_ptr<GlobalIndexEvaluator>> GetOrCreateIndexEvaluator();

    Result<std::vector<std::shared_ptr<GlobalIndexReader>>> CreateReaders(
        const DataField& field, const std::optional<std::string>& index_type,
        const std::optional<RowRangeIndex>& row_range_index) const;
    Result<std::vector<std::shared_ptr<GlobalIndexReader>>> CreateScalarReaders(
        const DataField& field, const std::optional<RowRangeIndex>& row_range_index,
        const RoaringBitmap64* live_rows) const;
    Result<std::shared_ptr<GlobalIndexReader>> OpenShardReader(
        const DataField& field, const GlobalIndexer& indexer, const Range& range,
        const std::vector<GlobalIndexIOMeta>& files,
        const std::optional<std::vector<Range>>& local_row_ranges) const;

    std::vector<GlobalIndexIOMeta> ToGlobalIndexIOMetas(
        const std::vector<std::shared_ptr<IndexFileMeta>>& metas) const;

    GlobalIndexIOMeta ToGlobalIndexIOMeta(const std::shared_ptr<IndexFileMeta>& index_meta) const;

 private:
    std::shared_ptr<MemoryPool> pool_;
    std::string root_path_;
    std::shared_ptr<TableSchema> table_schema_;
    CoreOptions options_;
    std::shared_ptr<GlobalIndexFileManager> index_file_manager_;
    IndexMetaMap index_metas_;
    CentroidGroups centroid_groups_;
    std::map<int32_t, std::vector<Range>> incompatible_scalar_ranges_;
    SkippedScalarIndexSummary skipped_scalar_summary_;
    /// Loads the rows live in the scanned snapshot; empty when deletion vectors are disabled.
    LiveRowsLoader load_live_rows_;
    std::shared_ptr<Executor> executor_;
    std::shared_ptr<GlobalIndexEvaluator> evaluator_;
};

}  // namespace paimon
