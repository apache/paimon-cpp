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

#include "paimon/core/table/source/table_search_context.h"

#include <algorithm>
#include <iterator>
#include <optional>
#include <set>
#include <utility>

#include "arrow/type.h"
#include "fmt/format.h"
#include "paimon/common/global_index/scored_global_index_result_utils.h"
#include "paimon/common/predicate/predicate_filter.h"
#include "paimon/common/predicate/predicate_validator.h"
#include "paimon/common/types/data_field.h"
#include "paimon/common/utils/checked_cast.h"
#include "paimon/common/utils/object_utils.h"
#include "paimon/common/utils/options_utils.h"
#include "paimon/common/utils/path_util.h"
#include "paimon/core/core_options.h"
#include "paimon/core/operation/file_store_scan.h"
#include "paimon/core/options/table_type.h"
#include "paimon/core/schema/schema_manager.h"
#include "paimon/core/schema/schema_validation.h"
#include "paimon/core/schema/table_schema.h"
#include "paimon/core/table/file_store_table.h"
#include "paimon/core/table/source/data_evolution_full_text_read.h"
#include "paimon/core/table/source/data_evolution_full_text_scan.h"
#include "paimon/core/table/source/filtered_row_id_reader.h"
#include "paimon/core/tag/tag.h"
#include "paimon/core/utils/branch_manager.h"
#include "paimon/core/utils/file_store_path_factory.h"
#include "paimon/core/utils/snapshot_manager.h"
#include "paimon/core/utils/tag_manager.h"
#include "paimon/defs.h"
#include "paimon/executor.h"
#include "paimon/format/file_format.h"
#include "paimon/memory/memory_pool.h"
#include "paimon/predicate/compound_predicate.h"
#include "paimon/predicate/function.h"
#include "paimon/predicate/predicate_builder.h"
#include "paimon/predicate/predicate_utils.h"
#include "paimon/predicate/vector_search.h"
#include "paimon/status.h"

namespace paimon {

namespace {
/// Projects a necessary partition condition from a row filter. AND keeps each projectable child.
/// OR needs a partition condition from every child.
Result<std::shared_ptr<Predicate>> ImpliedPartitionPredicate(
    const std::shared_ptr<Predicate>& predicate,
    const std::map<std::string, int32_t>& partition_key_to_idx) {
    auto compound = std::dynamic_pointer_cast<CompoundPredicate>(predicate);
    if (!compound) {
        return PredicateUtils::CreatePickedFieldFilter(predicate, partition_key_to_idx);
    }
    bool is_and = compound->GetFunction().GetType() == Function::Type::AND;
    std::vector<std::shared_ptr<Predicate>> implied_children;
    for (const auto& child : compound->Children()) {
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<Predicate> implied,
                               ImpliedPartitionPredicate(child, partition_key_to_idx));
        if (implied) {
            implied_children.push_back(std::move(implied));
        } else if (!is_and) {
            return std::shared_ptr<Predicate>();
        }
    }
    if (implied_children.empty()) {
        return std::shared_ptr<Predicate>();
    }
    return is_and ? PredicateBuilder::And(implied_children)
                  : PredicateBuilder::Or(implied_children);
}
}  // namespace

Status ValidateSupportedTimeTravelOptions(const CoreOptions& options) {
    for (const char* key : {"scan.version", "scan.watermark"}) {
        if (options.ToMap().count(key) > 0) {
            return Status::NotImplemented(
                fmt::format("{} time-travel selector is not supported for search", key));
        }
    }
    return Status::OK();
}

Result<SearchFilters> ResolveSearchFilters(const std::vector<std::shared_ptr<Predicate>>& filters,
                                           const arrow::Schema& schema,
                                           const std::vector<std::string>& partition_keys,
                                           bool validate_data_filter) {
    if (filters.empty()) {
        return SearchFilters();
    }
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<Predicate> filter, PredicateBuilder::And(filters));
    if (PredicateUtils::ContainsFullTextMatch(filter)) {
        return Status::NotImplemented("FullTextMatch predicate execution is not implemented yet");
    }
    std::set<std::string> field_names;
    if (filter) {
        PAIMON_RETURN_NOT_OK(PredicateUtils::GetAllNames(filter, &field_names));
    }
    PAIMON_RETURN_NOT_OK(
        PredicateValidator::ValidatePredicateFieldNames(field_names, /*allowed_system_fields=*/{}));
    std::map<std::string, int32_t> partition_key_to_idx =
        ObjectUtils::CreateIdentifierToIndexMap(partition_keys);
    std::vector<std::shared_ptr<Predicate>> partition_conjuncts;
    std::vector<std::shared_ptr<Predicate>> data_conjuncts;
    for (const auto& conjunct : PredicateUtils::SplitAnd(filter)) {
        PAIMON_ASSIGN_OR_RAISE(
            std::shared_ptr<Predicate> partition_conjunct,
            PredicateUtils::CreatePickedFieldFilter(conjunct, partition_key_to_idx));
        if (partition_conjunct) {
            partition_conjuncts.push_back(std::move(partition_conjunct));
            continue;
        }
        data_conjuncts.push_back(conjunct);
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<Predicate> implied_partitions,
                               ImpliedPartitionPredicate(conjunct, partition_key_to_idx));
        if (implied_partitions) {
            partition_conjuncts.push_back(std::move(implied_partitions));
        }
    }
    SearchFilters search_filters;
    if (!partition_conjuncts.empty()) {
        PAIMON_ASSIGN_OR_RAISE(search_filters.partition_predicate,
                               PredicateBuilder::And(partition_conjuncts));
    }
    if (!data_conjuncts.empty()) {
        PAIMON_ASSIGN_OR_RAISE(search_filters.data_filter, PredicateBuilder::And(data_conjuncts));
    }
    const auto& to_validate = validate_data_filter ? filter : search_filters.partition_predicate;
    if (to_validate) {
        PAIMON_RETURN_NOT_OK(PredicateValidator::ValidatePredicateWithSchema(schema, to_validate));
    }
    return search_filters;
}

TableSearchSettings::TableSearchSettings(const FileStoreTable& table)
    : table_path_(table.GetRootPath()),
      file_system_(table.GetFileSystem()),
      bound_schema_(checked_pointer_cast<TableSchema>(table.GetSchema())),
      bound_options_(table.options_),
      bound_file_system_(file_system_) {
    bound_options_[Options::BRANCH] = table.CurrentBranch();
}

Result<TableSearchSettings::ResolvedColumn> TableSearchSettings::ResolveVectorColumn(
    const std::string& name, const std::map<std::string, std::string>& vector_options,
    bool* defer_snapshot_lookup,
    std::optional<std::optional<Snapshot>>* resolved_latest_snapshot) const {
    PAIMON_ASSIGN_OR_RAISE(TableSearchContext context,
                           Resolve(defer_snapshot_lookup, resolved_latest_snapshot));
    PAIMON_RETURN_NOT_OK(context.ApplyVectorRouteSearchModes(vector_options));
    PAIMON_ASSIGN_OR_RAISE(DataField field,
                           context.ResolveAndValidateField(name, SearchKind::VECTOR));
    return ResolvedColumn{std::move(context), std::move(field)};
}

Result<TableSearchContext> TableSearchSettings::Resolve(
    bool* defer_snapshot_lookup,
    std::optional<std::optional<Snapshot>>* resolved_latest_snapshot) const {
    if (memory_pool_ == nullptr) {
        return Status::Invalid("memory pool is null pointer");
    }
    PAIMON_ASSIGN_OR_RAISE(std::string root_path, PathUtil::NormalizePath(table_path_));
    if (root_path.empty()) {
        return Status::Invalid("cannot search with empty table path");
    }
    std::shared_ptr<TableSchema> table_schema = bound_schema_;
    if (!table_schema) {
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<FileSystem> metadata_fs,
                               CoreOptions::ResolveFileSystem(options_, file_system_));
        PAIMON_ASSIGN_OR_RAISE(
            std::string branch,
            BranchManager::ResolveBranch(std::nullopt, options_, std::nullopt, "table search"));
        SchemaManager schema_manager(metadata_fs, root_path, branch);
        PAIMON_ASSIGN_OR_RAISE(std::optional<std::shared_ptr<TableSchema>> latest,
                               schema_manager.Latest());
        if (!latest) {
            return Status::Invalid(
                fmt::format("schema file not found in path {}, branch {}", root_path, branch));
        }
        table_schema = *latest;
    }
    PAIMON_ASSIGN_OR_RAISE(TableType table_type,
                           TableTypeDefine::FromOptions(table_schema->Options()));
    if (table_type != TableType::TABLE && table_type != TableType::MATERIALIZED_TABLE) {
        return Status::NotImplemented(
            fmt::format("Table search is not supported for {} with type '{}'", root_path,
                        table_schema->Options().at(Options::TYPE)));
    }
    auto merged_options = bound_schema_ ? bound_options_ : table_schema->Options();
    for (const auto& [key, value] : options_) {
        merged_options[key] = value;
    }
    PAIMON_ASSIGN_OR_RAISE(TableType requested_type, TableTypeDefine::FromOptions(merged_options));
    if (requested_type != table_type) {
        return Status::Invalid("search type contradicts the loaded table");
    }
    if (bound_schema_) {
        if (bound_file_system_ != file_system_) {
            return Status::Invalid("search file system contradicts the loaded table");
        }
        if (options_.count(Options::BRANCH) &&
            BranchManager::NormalizeBranch(options_.at(Options::BRANCH)) !=
                BranchManager::NormalizeBranch(bound_options_.at(Options::BRANCH))) {
            return Status::Invalid("search branch contradicts the loaded table");
        }
        PAIMON_RETURN_NOT_OK(
            SchemaValidation::RejectQueryAuth(*table_schema, bound_options_, "Search"));
        SchemaManager schema_manager(file_system_, root_path, bound_options_.at(Options::BRANCH));
        PAIMON_ASSIGN_OR_RAISE(std::optional<std::shared_ptr<TableSchema>> latest_schema,
                               schema_manager.Latest());
        if (latest_schema) {
            PAIMON_RETURN_NOT_OK(
                SchemaValidation::RejectQueryAuth(**latest_schema, options_, "Search"));
        }
    }
    PAIMON_RETURN_NOT_OK(
        SchemaValidation::RejectQueryAuth(*table_schema, merged_options, "Search"));
    PAIMON_ASSIGN_OR_RAISE(CoreOptions options, CoreOptions::FromMap(merged_options, file_system_));
    PAIMON_RETURN_NOT_OK(SchemaValidation::ValidateStartupMode(options));
    PAIMON_RETURN_NOT_OK(ValidateSupportedTimeTravelOptions(options));
    Result<std::optional<Snapshot>> time_travel =
        ResolveTimeTravelSnapshot(options, root_path, /*for_worker=*/false);
    if (!time_travel.ok() && defer_snapshot_lookup) {
        *defer_snapshot_lookup = true;
        return time_travel.status();
    }
    const std::string normalized_branch = BranchManager::NormalizeBranch(options.GetBranch());
    if (time_travel.ok() && time_travel.value() &&
        time_travel.value()->SchemaId() != table_schema->Id()) {
        SchemaManager manager(options.GetFileSystem(), root_path, normalized_branch);
        PAIMON_ASSIGN_OR_RAISE(table_schema, manager.ReadSchema(time_travel.value()->SchemaId()));
        PAIMON_RETURN_NOT_OK(DataEvolutionFullTextRead::BindSchemaOptions(*table_schema, options_,
                                                                          &options, "Search"));
    } else if (bound_schema_ && time_travel.ok() && !time_travel.value()) {
        SnapshotManager snapshot_manager(options.GetFileSystem(), root_path, normalized_branch);
        PAIMON_ASSIGN_OR_RAISE(std::optional<Snapshot> latest_snapshot,
                               snapshot_manager.LatestSnapshot());
        if (resolved_latest_snapshot) {
            *resolved_latest_snapshot = latest_snapshot;
        }
        if (latest_snapshot && latest_snapshot->SchemaId() > table_schema->Id()) {
            SchemaManager manager(options.GetFileSystem(), root_path, normalized_branch);
            PAIMON_ASSIGN_OR_RAISE(table_schema, manager.ReadSchema(latest_snapshot->SchemaId()));
            PAIMON_RETURN_NOT_OK(DataEvolutionFullTextRead::BindSchemaOptions(
                *table_schema, options_, &options, "Search"));
        }
    }
    auto arrow_schema = table_schema->LogicalArrowSchema();
    PAIMON_ASSIGN_OR_RAISE(
        SearchFilters search_filters,
        ResolveSearchFilters(filters_, *arrow_schema, table_schema->PartitionKeys(),
                             /*validate_data_filter=*/true));
    PAIMON_ASSIGN_OR_RAISE(std::vector<std::string> external_paths, options.CreateExternalPaths());
    PAIMON_ASSIGN_OR_RAISE(std::vector<int32_t> external_path_weights,
                           options.GetExternalPathWeights());
    PAIMON_ASSIGN_OR_RAISE(std::vector<std::string> global_index_external_paths,
                           options.CreateGlobalIndexExternalPaths());
    PAIMON_ASSIGN_OR_RAISE(
        std::shared_ptr<FileStorePathFactory> path_factory,
        FileStorePathFactory::Create(
            root_path, arrow_schema, table_schema->PartitionKeys(),
            options.GetPartitionDefaultName(), options.GetFileFormat()->Identifier(),
            options.DataFilePrefix(), options.LegacyPartitionNameEnabled(), external_paths,
            global_index_external_paths, options.IndexFileInDataFileDir(), external_path_weights,
            memory_pool_));
    std::vector<std::shared_ptr<Predicate>> conjuncts;
    if (search_filters.partition_predicate) {
        conjuncts.push_back(search_filters.partition_predicate);
    }
    for (const auto& specs : partition_filters_) {
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<PredicateFilter> predicate,
                               FileStoreScan::CreatePartitionPredicate(
                                   table_schema->PartitionKeys(), options.GetPartitionDefaultName(),
                                   arrow_schema, specs));
        if (predicate) {
            conjuncts.push_back(std::move(predicate));
        }
    }
    std::shared_ptr<PredicateFilter> partition_filter;
    if (!conjuncts.empty()) {
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<Predicate> combined,
                               PredicateBuilder::And(conjuncts));
        partition_filter = std::dynamic_pointer_cast<PredicateFilter>(combined);
        if (!partition_filter) {
            return Status::Invalid("invalid partition predicate, cannot cast to predicate filter");
        }
    }
    return TableSearchContext{root_path,    table_schema,     std::move(options),
                              path_factory, partition_filter, search_filters.data_filter,
                              memory_pool_, executor_,        std::move(time_travel),
                              options_};
}

Status TableSearchContext::RequireDataEvolution(const char* search) const {
    PAIMON_ASSIGN_OR_RAISE(bool table_has_data_evolution,
                           OptionsUtils::GetValueFromMap<bool>(
                               table_schema->Options(), Options::DATA_EVOLUTION_ENABLED, false));
    if (!table_has_data_evolution || !options.DataEvolutionEnabled() ||
        !options.RowTrackingEnabled() || !table_schema->PrimaryKeys().empty()) {
        return Status::NotImplemented(
            fmt::format("{} search requires a data-evolution table with row tracking", search));
    }
    return Status::OK();
}

Status TableSearchContext::ApplyVectorRouteSearchModes(
    const std::map<std::string, std::string>& query_options) {
    if (query_options.empty()) {
        return Status::OK();
    }
    // Limit route overrides to search modes so all routes share one table view and refinement
    // policy, matching Java Paimon.
    std::map<std::string, std::string> merged;
    for (const char* key :
         {Options::GLOBAL_INDEX_SEARCH_MODE, Options::VECTOR_INDEX_SEARCH_MODE,
          Options::SCALAR_INDEX_PREFILTER_SEARCH_MODE, Options::SCALAR_INDEX_SEARCH_MODE}) {
        auto it = query_options.find(key);
        if (it != query_options.end()) {
            merged.insert(*it);
        }
    }
    if (!merged.empty()) {
        const auto& table_options = options.ToMap();
        merged.insert(table_options.begin(), table_options.end());
        PAIMON_ASSIGN_OR_RAISE(CoreOptions updated,
                               CoreOptions::FromMap(merged, options.GetFileSystem()));
        updated.WithCache(options.GetCache());
        options = std::move(updated);
    }
    return Status::OK();
}

Result<TableSearchContext> TableSearchContext::BindForNewPlan(
    const std::optional<Snapshot>& snapshot) const {
    const std::string branch = BranchManager::NormalizeBranch(options.GetBranch());
    SchemaManager schema_manager(options.GetFileSystem(), root_path, branch);
    PAIMON_ASSIGN_OR_RAISE(std::optional<std::shared_ptr<TableSchema>> latest_schema,
                           schema_manager.Latest());
    if (latest_schema) {
        PAIMON_RETURN_NOT_OK(
            SchemaValidation::RejectQueryAuth(**latest_schema, option_overrides, "Search"));
    }
    TableSearchContext bound(*this);
    if (snapshot && snapshot->SchemaId() != bound.table_schema->Id()) {
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<TableSchema> snapshot_schema,
                               schema_manager.ReadSchema(snapshot->SchemaId()));
        if (snapshot->SchemaId() > bound.table_schema->Id()) {
            bound.table_schema = std::move(snapshot_schema);
            PAIMON_RETURN_NOT_OK(DataEvolutionFullTextRead::BindSchemaOptions(
                *bound.table_schema, bound.option_overrides, &bound.options, "Search"));
            if (bound.filter) {
                PAIMON_RETURN_NOT_OK(PredicateValidator::ValidatePredicateWithSchema(
                    *bound.table_schema->LogicalArrowSchema(), bound.filter));
            }
        } else {
            PAIMON_RETURN_NOT_OK(SchemaValidation::RejectQueryAuth(
                *snapshot_schema, bound.option_overrides, "Search"));
            PAIMON_RETURN_NOT_OK(DataEvolutionFullTextRead::BindDeletionVectorOptions(
                *snapshot_schema, bound.option_overrides, &bound.options));
        }
    }
    return bound;
}

Status TableSearchContext::ValidateDistanceType(
    const std::optional<VectorSearch::DistanceType>& distance_type) {
    if (!distance_type || (*distance_type != VectorSearch::DistanceType::EUCLIDEAN &&
                           *distance_type != VectorSearch::DistanceType::INNER_PRODUCT &&
                           *distance_type != VectorSearch::DistanceType::COSINE)) {
        return Status::Invalid(
            "VectorSearch requires DistanceType EUCLIDEAN, INNER_PRODUCT or COSINE");
    }
    return Status::OK();
}

float TableSearchContext::ToSimilarityScore(VectorSearch::DistanceType distance_type, float score) {
    if (distance_type == VectorSearch::DistanceType::EUCLIDEAN) {
        return 1.0f / (1.0f + score);
    }
    if (distance_type == VectorSearch::DistanceType::COSINE) {
        return 1.0f - score;
    }
    return score;
}

Status TableSearchContext::ValidateVectorQuery(const DataField& field, const VectorSearch& query) {
    PAIMON_RETURN_NOT_OK(ValidateDistanceType(query.distance_type));
    if (field.Type()->id() == arrow::Type::FIXED_SIZE_LIST) {
        const int32_t expected_dim =
            checked_cast<const arrow::FixedSizeListType*>(field.Type().get())->list_size();
        if (query.query.size() != static_cast<size_t>(expected_dim)) {
            return Status::Invalid(
                fmt::format("Vector query dimension {} does not match column '{}' dimension {}",
                            query.query.size(), field.Name(), expected_dim));
        }
    }
    return Status::OK();
}

Result<DataField> TableSearchContext::ResolveAndValidateField(const std::string& name,
                                                              SearchKind kind) const {
    const bool vector = kind == SearchKind::VECTOR;
    if (vector) {
        PAIMON_RETURN_NOT_OK(RequireDataEvolution("Vector"));
        if (options.GetVectorIndexSearchMode() != GlobalIndexSearchMode::FAST) {
            return Status::NotImplemented(fmt::format(
                "vector search only supports the fast {} (or {}); full and detail are not "
                "supported yet",
                Options::VECTOR_INDEX_SEARCH_MODE, Options::GLOBAL_INDEX_SEARCH_MODE));
        }
        if (filter && options.GetScalarIndexPrefilterSearchMode() != GlobalIndexSearchMode::FAST) {
            return Status::NotImplemented(fmt::format(
                "a vector search with a row filter only supports the fast {}, {} or {}; full and "
                "detail are not supported yet",
                Options::SCALAR_INDEX_PREFILTER_SEARCH_MODE, Options::SCALAR_INDEX_SEARCH_MODE,
                Options::GLOBAL_INDEX_SEARCH_MODE));
        }
    }
    Result<DataField> field = table_schema->GetField(name);
    if (!field.ok()) {
        return Status::Invalid(
            fmt::format("{} column '{}' does not exist.", vector ? "Vector" : "Text", name));
    }
    if (vector) {
        const auto& type = field.value().Type();
        const bool is_float_vector =
            (type->id() == arrow::Type::LIST &&
             checked_cast<const arrow::ListType*>(type.get())->value_type()->id() ==
                 arrow::Type::FLOAT) ||
            (type->id() == arrow::Type::FIXED_SIZE_LIST &&
             checked_cast<const arrow::FixedSizeListType*>(type.get())->value_type()->id() ==
                 arrow::Type::FLOAT);
        if (!is_float_vector) {
            return Status::Invalid(fmt::format("Unsupported vector column type: {} (column '{}')",
                                               type->ToString(), field.value().Name()));
        }
    }
    return field;
}

Result<std::shared_ptr<ScoredGlobalIndexResult>> TableSearchContext::SearchFullText(
    const DataField& field, const std::optional<Snapshot>& snapshot, const std::string& query,
    int32_t limit) const {
    if (!snapshot) {
        return ScoredGlobalIndexResultUtils::FromRows({});
    }
    PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<DataEvolutionFullTextRead> read,
                           DataEvolutionFullTextRead::Create(
                               root_path, table_schema, options, option_overrides, path_factory,
                               partition_filter, filter, field, query, limit, executor, pool));
    DataEvolutionFullTextScan scan(root_path, table_schema, snapshot, options, path_factory,
                                   partition_filter, filter, field, executor, pool);
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<FullTextScan::Plan> plan, scan.CreatePlan());
    return read->Read(plan->Splits(), snapshot);
}

Result<std::optional<Snapshot>> ResolveTimeTravelSnapshot(const CoreOptions& options,
                                                          const std::string& root_path,
                                                          bool for_worker) {
    PAIMON_RETURN_NOT_OK(SchemaValidation::ValidateStartupMode(options));
    PAIMON_RETURN_NOT_OK(ValidateSupportedTimeTravelOptions(options));
    const std::string branch = BranchManager::NormalizeBranch(options.GetBranch());
    if (std::optional<std::string> tag_name = options.GetScanTagName()) {
        TagManager tag_manager(options.GetFileSystem(), root_path, branch);
        PAIMON_ASSIGN_OR_RAISE(Tag tag, tag_manager.GetOrThrow(tag_name.value()));
        PAIMON_ASSIGN_OR_RAISE(Snapshot snapshot, tag.TrimToSnapshot());
        return std::optional<Snapshot>(std::move(snapshot));
    }
    SnapshotManager snapshot_manager(options.GetFileSystem(), root_path, branch);
    if (std::optional<int64_t> snapshot_id = options.GetScanSnapshotId()) {
        PAIMON_ASSIGN_OR_RAISE(
            Snapshot snapshot,
            for_worker ? FilteredRowIdReader::LoadSnapshot(options, root_path, snapshot_id.value())
                       : snapshot_manager.LoadSnapshot(snapshot_id.value()));
        return std::optional<Snapshot>(std::move(snapshot));
    }
    if (std::optional<int64_t> timestamp_millis = options.GetScanTimestampMillis()) {
        PAIMON_ASSIGN_OR_RAISE(std::optional<Snapshot> snapshot,
                               snapshot_manager.EarlierOrEqualTimeMillis(timestamp_millis.value()));
        if (!snapshot && !for_worker) {
            return Status::Invalid(fmt::format(
                "There is currently no snapshot earlier than or equal to timestamp [{}]",
                timestamp_millis.value()));
        }
        return snapshot;
    }
    for (const char* key : {Options::SCAN_SNAPSHOT_ID, Options::SCAN_TAG_NAME,
                            Options::SCAN_TIMESTAMP, Options::SCAN_TIMESTAMP_MILLIS}) {
        if (options.ToMap().count(key) > 0) {
            return Status::Invalid(fmt::format("invalid {}", key));
        }
    }
    return std::optional<Snapshot>();
}

Result<std::optional<Snapshot>> TableSearchContext::ResolveSnapshot() const {
    if (!time_travel.ok() || time_travel.value()) {
        return time_travel;
    }
    SnapshotManager manager(options.GetFileSystem(), root_path,
                            BranchManager::NormalizeBranch(options.GetBranch()));
    return manager.LatestSnapshot();
}

Result<std::optional<Snapshot>> TableSearchContext::ResolveSnapshot(
    const std::optional<std::optional<Snapshot>>& resolved_latest_snapshot) const {
    if (resolved_latest_snapshot) {
        return *resolved_latest_snapshot;
    }
    return ResolveSnapshot();
}

}  // namespace paimon
