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
#include <optional>
#include <string>
#include <vector>

#include "paimon/common/predicate/predicate_filter.h"
#include "paimon/core/core_options.h"
#include "paimon/core/global_index/global_index_evaluator.h"
#include "paimon/core/global_index/global_index_evaluator_impl.h"
#include "paimon/core/global_index/global_index_file_manager.h"
#include "paimon/core/global_index/live_row_global_index_reader.h"
#include "paimon/core/index/index_file_meta.h"
#include "paimon/core/index/index_path_factory.h"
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

    Result<std::shared_ptr<GlobalIndexResult>> Scan(const std::shared_ptr<Predicate>& predicate);

    struct VectorIndexShard {
        Range range;
        std::vector<GlobalIndexIOMeta> files;
        std::shared_ptr<const GlobalIndexer> indexer;
    };
    /// Plans vector shards from the manifest so filtering can happen before index files are opened.
    Result<std::vector<VectorIndexShard>> PlanVectorShards(const DataField& field) const;
    Result<std::shared_ptr<GlobalIndexReader>> OpenVectorReader(
        const DataField& field, const VectorIndexShard& shard,
        const LiveRowGlobalIndexReader::LiveRowsSupplier& live_rows) const;

    Result<LiveRowGlobalIndexReader::LiveRowsSupplier> CreateLiveRowsSupplier(
        const std::vector<Range>& shard_ranges) const;

    /// Evaluates `predicate` and reports the fields that decided the result, as Java
    /// `DataEvolutionGlobalIndexScanner#scanWithCoverage` does. Unlike `Scan()`, the indexes of a
    /// field are read as one union: indexes of different types may cover different rows, so
    /// intersecting them would drop the rows that only one of them covers.
    /// When provided, only scalar indexes overlapping the searched row ranges participate.
    /// @return The evaluation, or nullopt if the indexes cannot evaluate the predicate.
    Result<std::optional<GlobalIndexEvaluatorImpl::Evaluation>> ScanWithCoverage(
        const std::shared_ptr<Predicate>& predicate,
        const std::optional<RowRangeIndex>& row_ranges = std::nullopt) const;

    Result<std::vector<std::shared_ptr<GlobalIndexReader>>> CreateReaders(
        const std::string& field_name,
        const std::optional<RowRangeIndex>& row_range_index) const override;

    Result<std::shared_ptr<GlobalIndexReader>> CreateReader(
        const std::string& field_name, const std::string& index_type,
        const std::optional<RowRangeIndex>& row_range_index) const override;

    Result<std::vector<std::shared_ptr<GlobalIndexReader>>> CreateReaders(
        int32_t field_id, const std::optional<RowRangeIndex>& row_range_index) const override;

 private:
    enum class ReaderPurpose { ALL, VECTOR, SCALAR_FILTER };
    struct ReaderGroup;

    /// (id->index_type->row_range) -> index meta list
    using IndexMetaMap =
        std::map<int32_t, std::map<std::string,
                                   std::map<Range, std::vector<std::shared_ptr<IndexFileMeta>>>>>;
    /// Loads the rows live in the scanned snapshot among the data files whose row ids intersect the
    /// given row ranges.
    using LiveRowsLoader =
        std::function<Result<std::optional<RoaringBitmap64>>(const RowRangeIndex&)>;

    GlobalIndexScanImpl(const std::shared_ptr<TableSchema>& table_schema,
                        const CoreOptions& options,
                        const std::shared_ptr<IndexPathFactory>& path_factory,
                        IndexMetaMap&& index_metas, LiveRowsLoader load_live_rows,
                        const std::shared_ptr<Executor>& executor,
                        const std::shared_ptr<MemoryPool>& pool);

    Result<std::shared_ptr<GlobalIndexEvaluator>> GetOrCreateIndexEvaluator();

    Result<std::vector<std::shared_ptr<GlobalIndexReader>>> CreateReaders(
        const DataField& field, const std::optional<std::string>& index_type,
        const std::optional<RowRangeIndex>& row_range_index,
        ReaderPurpose purpose = ReaderPurpose::ALL) const;
    Result<std::vector<ReaderGroup>> PlanReaderGroups(
        const DataField& field, const std::optional<std::string>& index_type,
        const std::optional<RowRangeIndex>& row_range_index, ReaderPurpose purpose) const;
    Result<std::shared_ptr<GlobalIndexReader>> OpenShardReader(
        const DataField& field, const GlobalIndexer& indexer, const Range& range,
        const std::vector<GlobalIndexIOMeta>& files,
        const std::optional<std::vector<Range>>& local_row_ranges) const;

    std::vector<GlobalIndexIOMeta> ToGlobalIndexIOMetas(
        const std::vector<std::shared_ptr<IndexFileMeta>>& metas, ReaderPurpose purpose) const;

 private:
    std::shared_ptr<MemoryPool> pool_;
    std::string root_path_;
    std::shared_ptr<TableSchema> table_schema_;
    CoreOptions options_;
    std::shared_ptr<GlobalIndexFileManager> index_file_manager_;
    IndexMetaMap index_metas_;
    /// Loads the rows live in the scanned snapshot; empty when deletion vectors are disabled.
    LiveRowsLoader load_live_rows_;
    std::shared_ptr<Executor> executor_;
    std::shared_ptr<GlobalIndexEvaluator> evaluator_;
};

}  // namespace paimon
