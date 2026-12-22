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

#include <map>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "arrow/type.h"
#include "paimon/common/predicate/predicate_filter.h"
#include "paimon/core/core_options.h"
#include "paimon/core/schema/table_schema.h"
#include "paimon/core/snapshot.h"
#include "paimon/core/utils/file_store_path_factory.h"
#include "paimon/executor.h"
#include "paimon/memory/memory_pool.h"
#include "paimon/predicate/vector_search.h"

namespace paimon {
class FileStoreTable;
class ScoredGlobalIndexResult;
enum class SearchKind { VECTOR, FULL_TEXT };

struct SearchFilters {
    /// Conjuncts over partition fields alone and partition predicates implied by other conjuncts,
    /// with field indexes into the partition keys; null if there are none.
    std::shared_ptr<Predicate> partition_predicate;
    /// Remaining row filter conjuncts; null if there are none.
    std::shared_ptr<Predicate> data_filter;
};

Result<SearchFilters> ResolveSearchFilters(const std::vector<std::shared_ptr<Predicate>>& filters,
                                           const arrow::Schema& schema,
                                           const std::vector<std::string>& partition_keys,
                                           bool validate_data_filter);

/// Rejects unsupported Java time-travel selectors such as `scan.version` and `scan.watermark`.
Status ValidateSupportedTimeTravelOptions(const CoreOptions& options);

/// Resolves an explicit time-travel selector (`scan.tag-name`, `scan.snapshot-id`,
/// `scan.timestamp-millis`, or `scan.timestamp`) to its snapshot, or `std::nullopt` when none is
/// set. When `for_worker` is true, `scan.snapshot-id` falls back to retaining tags and an unmatched
/// timestamp returns `std::nullopt` instead of an error.
Result<std::optional<Snapshot>> ResolveTimeTravelSnapshot(const CoreOptions& options,
                                                          const std::string& root_path,
                                                          bool for_worker);

struct TableSearchContext {
    std::string root_path;
    std::shared_ptr<TableSchema> table_schema;
    CoreOptions options;
    std::shared_ptr<FileStorePathFactory> path_factory;
    std::shared_ptr<PredicateFilter> partition_filter;
    std::shared_ptr<Predicate> filter;
    std::shared_ptr<MemoryPool> pool;
    std::shared_ptr<Executor> executor;

    // Defer a snapshot lookup failure so an existing plan can still be read with the loaded schema.
    Result<std::optional<Snapshot>> time_travel;
    std::map<std::string, std::string> option_overrides;

    Status RequireDataEvolution(const char* search) const;
    Status ApplyVectorRouteSearchModes(const std::map<std::string, std::string>& query_options);
    Result<DataField> ResolveAndValidateField(const std::string& name, SearchKind kind) const;
    Result<std::optional<Snapshot>> ResolveSnapshot() const;
    Result<std::optional<Snapshot>> ResolveSnapshot(
        const std::optional<std::optional<Snapshot>>& resolved_latest_snapshot) const;
    Result<TableSearchContext> BindForNewPlan(const std::optional<Snapshot>& snapshot) const;
    static Status ValidateDistanceType(
        const std::optional<VectorSearch::DistanceType>& distance_type);
    static float ToSimilarityScore(VectorSearch::DistanceType distance_type, float score);
    static Status ValidateVectorQuery(const DataField& field, const VectorSearch& query);

    Result<std::shared_ptr<ScoredGlobalIndexResult>> SearchVector(
        const DataField& field, const std::optional<Snapshot>& snapshot,
        const VectorSearch& query) const;

    Result<std::shared_ptr<ScoredGlobalIndexResult>> SearchFullText(
        const DataField& field, const std::optional<Snapshot>& snapshot, const std::string& query,
        int32_t limit) const;
};

struct TableSearchSettings {
    struct ResolvedColumn {
        TableSearchContext context;
        DataField field;
    };

    explicit TableSearchSettings(const std::string& path) : table_path_(path) {}
    explicit TableSearchSettings(const FileStoreTable& table);
    Result<TableSearchContext> Resolve() const {
        return Resolve(nullptr, nullptr);
    }
    /// Resolves the table search context. When `resolved_latest_snapshot` is non-null and a bound
    /// table checks the latest snapshot, sets it to one of three states:
    /// - `std::nullopt`: latest snapshot was not queried (path-based or explicit time travel).
    /// - `std::optional<Snapshot>(std::nullopt)`: queried, and the table has no snapshots.
    /// - `std::optional<Snapshot>(snapshot)`: queried, and `snapshot` was selected.
    Result<TableSearchContext> Resolve(
        std::optional<std::optional<Snapshot>>* resolved_latest_snapshot) const {
        return Resolve(nullptr, resolved_latest_snapshot);
    }

    /// Resolves the table search context and validates the vector column.
    /// When `defer_snapshot_lookup` is non-null and a time-travel snapshot lookup fails, sets
    /// `*defer_snapshot_lookup` to true and returns the lookup error so planning can retry later.
    Result<ResolvedColumn> ResolveVectorColumn(
        const std::string& name, const std::map<std::string, std::string>& vector_options,
        bool* defer_snapshot_lookup) const {
        return ResolveVectorColumn(name, vector_options, defer_snapshot_lookup, nullptr);
    }
    Result<ResolvedColumn> ResolveVectorColumn(
        const std::string& name, const std::map<std::string, std::string>& vector_options,
        bool* defer_snapshot_lookup,
        std::optional<std::optional<Snapshot>>* resolved_latest_snapshot) const;

    std::string table_path_;
    using PartitionSpecs = std::vector<std::map<std::string, std::string>>;
    std::vector<PartitionSpecs> partition_filters_;
    std::vector<std::shared_ptr<Predicate>> filters_;
    std::map<std::string, std::string> options_;
    std::shared_ptr<MemoryPool> memory_pool_ = GetDefaultPool();
    std::shared_ptr<Executor> executor_;
    std::shared_ptr<FileSystem> file_system_;

 private:
    Result<TableSearchContext> Resolve(
        bool* defer_snapshot_lookup,
        std::optional<std::optional<Snapshot>>* resolved_latest_snapshot) const;
    std::shared_ptr<TableSchema> bound_schema_;
    std::map<std::string, std::string> bound_options_;
    std::shared_ptr<FileSystem> bound_file_system_;
};
}  // namespace paimon
