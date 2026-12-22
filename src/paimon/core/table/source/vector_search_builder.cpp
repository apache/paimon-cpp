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

#include "paimon/table/source/vector_search_builder.h"

#include <algorithm>
#include <future>
#include <limits>
#include <map>
#include <optional>
#include <set>
#include <utility>

#include "fmt/format.h"
#include "paimon/common/executor/future.h"
#include "paimon/common/global_index/global_index_utils.h"
#include "paimon/common/global_index/scored_global_index_result_utils.h"
#include "paimon/common/utils/options_utils.h"
#include "paimon/common/utils/scope_guard.h"
#include "paimon/core/global_index/centroid_index_meta.h"
#include "paimon/core/global_index/data_evolution_global_index_coverage.h"
#include "paimon/core/global_index/global_index_evaluator_impl.h"
#include "paimon/core/global_index/global_index_file_manager.h"
#include "paimon/core/global_index/global_index_live_row_filter.h"
#include "paimon/core/global_index/global_index_scan_impl.h"
#include "paimon/core/global_index/live_row_global_index_reader.h"
#include "paimon/core/index/index_file_handler.h"
#include "paimon/core/manifest/index_manifest_file.h"
#include "paimon/core/schema/schema_manager.h"
#include "paimon/core/table/bucket_mode.h"
#include "paimon/core/table/file_store_table.h"
#include "paimon/core/table/source/filtered_row_id_reader.h"
#include "paimon/core/table/source/table_search_context.h"
#include "paimon/core/utils/branch_manager.h"
#include "paimon/core/utils/index_file_path_factories.h"
#include "paimon/global_index/bitmap_scored_global_index_result.h"
#include "paimon/global_index/global_index_io_meta.h"
#include "paimon/global_index/global_indexer.h"
#include "paimon/global_index/global_indexer_factory.h"
#include "paimon/logging.h"
#include "paimon/predicate/vector_search.h"

namespace paimon {
namespace {
struct VectorIndexShard {
    Range range;
    std::vector<GlobalIndexIOMeta> files;
    std::shared_ptr<const GlobalIndexer> indexer;
};

class VectorIndexPlan : public VectorScan::Plan {
 public:
    VectorIndexPlan(const TableSearchContext& context, const DataField& field)
        : context(context), field(field) {}
    std::optional<int64_t> SnapshotId() const override {
        return snapshot ? std::optional<int64_t>(snapshot->Id()) : std::nullopt;
    }

    TableSearchContext context;
    DataField field;
    std::optional<Snapshot> snapshot;
    std::shared_ptr<IndexPathFactory> index_path_factory;
    std::shared_ptr<GlobalIndexFileManager> index_file_manager;
    std::vector<VectorIndexShard> vector_shards;
    std::vector<std::shared_ptr<IndexFileMeta>> scalar_index_files;
};

Result<std::shared_ptr<VectorIndexPlan>> PlanVector(const TableSearchContext& base_context,
                                                    const DataField& field,
                                                    const std::optional<Snapshot>& snapshot) {
    auto plan = std::make_shared<VectorIndexPlan>(base_context, field);
    if (!snapshot) {
        return plan;
    }
    auto& context = plan->context;
    plan->snapshot = snapshot;
    PAIMON_ASSIGN_OR_RAISE(context.executor, GlobalIndexScanImpl::GetOrCreateExecutor(
                                                 context.executor, context.options));
    PAIMON_ASSIGN_OR_RAISE(plan->index_path_factory,
                           context.path_factory->CreateGlobalIndexFileFactory());
    plan->index_file_manager = std::make_shared<GlobalIndexFileManager>(
        context.options.GetFileSystem(), plan->index_path_factory,
        /*checkpoint_path_factory=*/nullptr);

    PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<IndexManifestFile> index_manifest_file,
                           IndexManifestFile::Create(
                               context.options.GetFileSystem(), context.options.GetManifestFormat(),
                               context.options.GetManifestCompression(), context.path_factory,
                               ResolveBucketMode(context.options.GetBucket(), context.table_schema),
                               context.pool, context.options));
    IndexFileHandler index_file_handler(
        context.options.GetFileSystem(), std::move(index_manifest_file),
        std::make_shared<IndexFilePathFactories>(context.path_factory),
        context.options.DeletionVectorsBitmap64(), context.pool);

    PAIMON_ASSIGN_OR_RAISE(std::vector<DataField> partition_fields,
                           context.table_schema->GetFields(context.table_schema->PartitionKeys()));
    auto partition_schema = DataField::ConvertDataFieldsToArrowSchema(partition_fields);
    PAIMON_ASSIGN_OR_RAISE(
        std::set<int32_t> filter_field_ids,
        GlobalIndexEvaluatorImpl::CollectFieldIds(*context.table_schema, context.filter));
    const int32_t vector_field_id = field.Id();
    std::function<Result<bool>(const IndexManifestEntry&)> filter =
        [&](const IndexManifestEntry& entry) -> Result<bool> {
        if (context.partition_filter) {
            PAIMON_ASSIGN_OR_RAISE(
                bool accepted, context.partition_filter->Test(partition_schema, entry.partition));
            if (!accepted) {
                return false;
            }
        }
        const std::optional<GlobalIndexMeta>& meta = entry.index_file->GetGlobalIndexMeta();
        return meta && (meta->index_field_id == vector_field_id ||
                        filter_field_ids.count(meta->index_field_id) > 0);
    };
    PAIMON_ASSIGN_OR_RAISE(std::vector<IndexManifestEntry> entries,
                           index_file_handler.Scan(*snapshot, filter));

    const std::string branch = BranchManager::NormalizeBranch(context.options.GetBranch());
    SchemaManager schema_manager(context.options.GetFileSystem(), context.root_path, branch);
    std::map<int64_t, std::shared_ptr<TableSchema>> schema_cache;
    std::map<std::string, std::shared_ptr<const GlobalIndexer>> indexers;
    std::map<std::string, std::map<Range, std::vector<std::shared_ptr<IndexFileMeta>>>>
        vector_files;
    GlobalIndexScanImpl::SkippedScalarIndexSummary skipped_scalar_summary;
    for (const auto& entry : entries) {
        const std::string& index_type = entry.index_file->IndexType();
        const GlobalIndexMeta& meta = entry.index_file->GetGlobalIndexMeta().value();
        auto iter = indexers.find(index_type);
        if (iter == indexers.end()) {
            PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<GlobalIndexer> created,
                                   GlobalIndexerFactory::Get(index_type, context.options.ToMap()));
            iter =
                indexers
                    .emplace(index_type, std::shared_ptr<const GlobalIndexer>(std::move(created)))
                    .first;
        }
        const std::shared_ptr<const GlobalIndexer>& indexer = iter->second;
        if (meta.index_field_id == vector_field_id) {
            if (CentroidIndexMeta::IsWrapped(meta.index_meta)) {
                return Status::NotImplemented("Use centroid routing to open this index");
            }
            if (!indexer) {
                return Status::NotImplemented(fmt::format(
                    "cannot search the {} index without its global indexer", index_type));
            }
            if (indexer->SupportsVectorSearch()) {
                vector_files[index_type][Range(meta.row_range_start, meta.row_range_end)].push_back(
                    entry.index_file);
            }
        }
        if (filter_field_ids.count(meta.index_field_id) > 0 &&
            !CentroidIndexMeta::IsWrapped(meta.index_meta) &&
            (!meta.extra_field_ids || meta.extra_field_ids->empty()) && indexer &&
            !indexer->SupportsFullTextSearch() && !indexer->SupportsVectorSearch()) {
            if (context.options.DataEvolutionEnabled()) {
                PAIMON_ASSIGN_OR_RAISE(
                    bool compatible,
                    GlobalIndexScanImpl::IsIndexFileSchemaCompatible(
                        *entry.index_file, *context.table_schema, &schema_manager, &schema_cache));
                if (!compatible) {
                    skipped_scalar_summary.Record(*entry.index_file, *context.table_schema);
                    continue;
                }
            }
            plan->scalar_index_files.push_back(entry.index_file);
        }
    }
    if (skipped_scalar_summary.file_count > 0) {
        static auto logger = Logger::GetLogger("VectorSearchBuilder");
        PAIMON_LOG_WARN(logger,
                        "Vector search on column '%s' of table %s branch '%s' in snapshot %ld "
                        "skipped %zu schema-incompatible scalar prefilter index file(s) (%s, "
                        "target schema %ld).",
                        field.Name().c_str(), context.root_path.c_str(), branch.c_str(),
                        snapshot->Id(), skipped_scalar_summary.file_count,
                        skipped_scalar_summary.FormatDetails().c_str(), context.table_schema->Id());
    }

    for (const auto& [index_type, range_to_files] : vector_files) {
        const std::shared_ptr<const GlobalIndexer>& indexer = indexers.at(index_type);
        for (const auto& [range, files] : range_to_files) {
            std::vector<GlobalIndexIOMeta> io_metas;
            io_metas.reserve(files.size());
            for (const auto& file : files) {
                io_metas.emplace_back(plan->index_file_manager->ToPath(file), file->FileSize(),
                                      file->RowCount(), file->GetGlobalIndexMeta()->index_meta);
            }
            plan->vector_shards.push_back({range, std::move(io_metas), indexer});
        }
    }
    return plan;
}

class DataEvolutionVectorScan : public VectorScan {
 public:
    DataEvolutionVectorScan(const TableSearchContext& context, DataField field)
        : context_(context), field_(std::move(field)) {}
    Result<std::shared_ptr<Plan>> CreatePlan() override {
        PAIMON_ASSIGN_OR_RAISE(std::optional<Snapshot> snapshot, context_.ResolveSnapshot());
        PAIMON_ASSIGN_OR_RAISE(TableSearchContext plan_context, context_.BindForNewPlan(snapshot));
        PAIMON_ASSIGN_OR_RAISE(DataField plan_field, plan_context.ResolveAndValidateField(
                                                         field_.Name(), SearchKind::VECTOR));
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<Plan> plan,
                               PlanVector(plan_context, plan_field, snapshot));
        return plan;
    }

 private:
    TableSearchContext context_;
    DataField field_;
};

class TimeTravelVectorScan : public VectorScan {
 public:
    TimeTravelVectorScan(const TableSearchSettings& settings, const std::string& field_name,
                         const std::map<std::string, std::string>& query_options)
        : settings_(settings), field_name_(field_name), query_options_(query_options) {}

    Result<std::shared_ptr<Plan>> CreatePlan() override {
        bool defer_snapshot_lookup = false;
        PAIMON_ASSIGN_OR_RAISE(
            TableSearchSettings::ResolvedColumn column,
            settings_.ResolveVectorColumn(field_name_, query_options_, &defer_snapshot_lookup));
        DataEvolutionVectorScan scan(column.context, std::move(column.field));
        return scan.CreatePlan();
    }

 private:
    TableSearchSettings settings_;
    std::string field_name_;
    std::map<std::string, std::string> query_options_;
};

struct VectorReadOptions {
    int32_t candidates_factor;
    bool refine_from_data;
};

Result<VectorReadOptions> ResolveReadOptions(const CoreOptions& options,
                                             const VectorSearch& query) {
    const char* key = Options::VECTOR_INDEX_POST_FILTER_CANDIDATES_FACTOR;
    const auto& effective = query.options.count(key) ? query.options : options.ToMap();
    PAIMON_ASSIGN_OR_RAISE(int32_t factor,
                           OptionsUtils::GetValueFromMap<int32_t>(effective, key, 10));
    if (factor <= 0) {
        return Status::Invalid(fmt::format("{} must be positive, got {}", key, factor));
    }
    return VectorReadOptions{factor, options.GlobalIndexFilterRefineFromData()};
}

std::vector<Range> CollectShardRanges(const std::vector<VectorIndexShard>& shards) {
    std::vector<Range> ranges;
    ranges.reserve(shards.size());
    for (const auto& shard : shards) {
        ranges.push_back(shard.range);
    }
    return ranges;
}

void KeepShardsWithRows(const RoaringBitmap64& rows, std::vector<VectorIndexShard>* shards) {
    shards->erase(std::remove_if(shards->begin(), shards->end(),
                                 [&rows](const auto& shard) {
                                     auto first = rows.EqualOrLarger(shard.range.from);
                                     return first == rows.End() || *first > shard.range.to;
                                 }),
                  shards->end());
}

std::vector<Range> CollectScalarFileRanges(
    const std::vector<std::shared_ptr<IndexFileMeta>>& scalar_index_files,
    const RowRangeIndex& row_ranges) {
    std::vector<Range> scalar_ranges;
    for (const auto& file : scalar_index_files) {
        const GlobalIndexMeta& meta = file->GetGlobalIndexMeta().value();
        if (!row_ranges.Intersects(meta.row_range_start, meta.row_range_end)) {
            continue;
        }
        std::vector<Range> intersected =
            row_ranges.IntersectedRanges(meta.row_range_start, meta.row_range_end);
        scalar_ranges.insert(scalar_ranges.end(), intersected.begin(), intersected.end());
    }
    return scalar_ranges;
}

struct LoadedLiveRows {
    std::optional<RowRangeIndex> covered_ranges;
    std::shared_ptr<const RoaringBitmap64> live_rows;
};

Result<std::shared_ptr<const RoaringBitmap64>> LoadLiveRowsForRanges(
    const VectorIndexPlan& plan, const RowRangeIndex& row_ranges) {
    const auto& context = plan.context;
    PAIMON_ASSIGN_OR_RAISE(
        std::optional<RoaringBitmap64> loaded,
        GlobalIndexLiveRowFilter::LiveRows(context.root_path, context.table_schema, *plan.snapshot,
                                           context.partition_filter, row_ranges, context.options,
                                           context.executor, context.pool));
    if (!loaded) {
        return std::shared_ptr<const RoaringBitmap64>();
    }
    return std::make_shared<const RoaringBitmap64>(std::move(*loaded));
}

Result<std::shared_ptr<GlobalIndexReader>> OpenVectorReader(
    const VectorIndexPlan& plan, const VectorIndexShard& shard,
    const LiveRowGlobalIndexReader::LiveRowsSupplier& live_rows) {
    PAIMON_ASSIGN_OR_RAISE(
        std::shared_ptr<GlobalIndexReader> reader,
        GlobalIndexScanImpl::OpenShardReader(plan.field, *shard.indexer, plan.index_file_manager,
                                             shard.range, shard.files,
                                             /*local_row_ranges=*/std::nullopt, plan.context.pool));
    if (live_rows) {
        return std::make_shared<LiveRowGlobalIndexReader>(std::move(reader), shard.range,
                                                          live_rows);
    }
    return reader;
}

// Evaluates scalar global indexes for `context.filter` and shrinks `*shards` in place to shards
// that can still match when an evaluation succeeds. `nullopt` requests ANN post-filtering. An
// empty bitmap means no candidates remain for ranking, either because no live rows matched or
// because unverified candidates were excluded by policy. Populates `*preloaded_live_rows` with the
// scalar-covered ranges whose deletion vectors were loaded so ANN fallback only loads missing
// ranges.
Result<std::optional<RoaringBitmap64>> EvaluateScalarPreFilter(
    const VectorIndexPlan& plan, std::vector<VectorIndexShard>* shards,
    const FilteredRowIdReader& row_reader, bool refine_from_data,
    LoadedLiveRows* preloaded_live_rows) {
    if (plan.scalar_index_files.empty()) {
        return std::optional<RoaringBitmap64>();
    }
    PAIMON_ASSIGN_OR_RAISE(RowRangeIndex vector_shard_ranges,
                           RowRangeIndex::Create(CollectShardRanges(*shards)));
    const auto& context = plan.context;
    std::shared_ptr<const RoaringBitmap64> live_rows;
    if (context.options.DeletionVectorsEnabled()) {
        std::vector<Range> scalar_covered_ranges =
            CollectScalarFileRanges(plan.scalar_index_files, vector_shard_ranges);
        if (scalar_covered_ranges.empty()) {
            return std::optional<RoaringBitmap64>();
        }
        PAIMON_ASSIGN_OR_RAISE(RowRangeIndex scalar_range_index,
                               RowRangeIndex::Create(scalar_covered_ranges));
        PAIMON_ASSIGN_OR_RAISE(live_rows, LoadLiveRowsForRanges(plan, scalar_range_index));
        if (live_rows) {
            preloaded_live_rows->covered_ranges = std::move(scalar_range_index);
            preloaded_live_rows->live_rows = live_rows;
        }
    }
    std::unique_ptr<GlobalIndexScanImpl> scalar_scan = GlobalIndexScanImpl::CreateForScalarFilters(
        context.table_schema, context.options, plan.index_path_factory, plan.scalar_index_files,
        context.executor, context.pool);
    Result<std::optional<GlobalIndexEvaluatorImpl::Evaluation>> evaluation_result =
        scalar_scan->ScanWithCoverage(context.filter, vector_shard_ranges, live_rows.get());
    if (!evaluation_result.ok()) {
        return evaluation_result.status().WithMessage(
            fmt::format("Scalar prefilter failed for snapshot {}: {}", plan.snapshot->Id(),
                        evaluation_result.status().message()));
    }
    const std::optional<GlobalIndexEvaluatorImpl::Evaluation>& evaluation =
        evaluation_result.value();
    if (!evaluation) {
        return std::optional<RoaringBitmap64>();
    }
    auto refine_if_needed = [&](const GlobalIndexEvaluatorImpl::Evaluation& eval,
                                RoaringBitmap64 candidates) -> Result<RoaringBitmap64> {
        if (FilteredRowIdReader::IsExact(eval) || candidates.IsEmpty()) {
            return candidates;
        }
        return row_reader.RefineCandidates(std::move(candidates), refine_from_data);
    };
    PAIMON_ASSIGN_OR_RAISE(RoaringBitmap64 candidates,
                           GlobalIndexUtils::ToBitmap(evaluation->result));
    PAIMON_ASSIGN_OR_RAISE(RoaringBitmap64 matched,
                           refine_if_needed(*evaluation, std::move(candidates)));
    KeepShardsWithRows(matched, shards);
    return std::optional<RoaringBitmap64>(std::move(matched));
}

Result<std::shared_ptr<ScoredGlobalIndexResult>> ToSimilarityResult(
    VectorSearch::DistanceType distance_type, const Range& range,
    const std::shared_ptr<ScoredGlobalIndexResult>& result) {
    if (!result) {
        return result;
    }
    PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<ScoredGlobalIndexResult::ScoredIterator> iter,
                           result->CreateScoredIterator());
    RoaringBitmap64 bitmap;
    std::vector<float> scores;
    while (iter->HasNext()) {
        const auto [id, score] = iter->NextWithScore();
        if (id < range.from || id > range.to) {
            return Status::Invalid(
                fmt::format("Vector candidate {} lies outside its source shard", id));
        }
        bitmap.Add(id);
        scores.push_back(TableSearchContext::ToSimilarityScore(distance_type, score));
    }
    return std::make_shared<BitmapScoredGlobalIndexResult>(std::move(bitmap), std::move(scores));
}

Result<std::shared_ptr<ScoredGlobalIndexResult>> PostFilter(const ScoredGlobalIndexResult& result,
                                                            const FilteredRowIdReader& row_reader,
                                                            int32_t limit) {
    PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<ScoredGlobalIndexResult::ScoredIterator> iter,
                           result.CreateScoredIterator());
    RoaringBitmap64 candidates;
    std::vector<std::pair<int64_t, float>> rows;
    while (iter->HasNext()) {
        auto hit = iter->NextWithScore();
        candidates.Add(hit.first);
        rows.push_back(hit);
    }
    if (rows.empty()) {
        return ScoredGlobalIndexResultUtils::FromRows({});
    }
    PAIMON_ASSIGN_OR_RAISE(RoaringBitmap64 matched,
                           row_reader.MatchingRowIds(std::move(candidates)));
    rows.erase(std::remove_if(rows.begin(), rows.end(),
                              [&matched](const auto& hit) { return !matched.Contains(hit.first); }),
               rows.end());
    return ScoredGlobalIndexResultUtils::FromRows(std::move(rows), limit);
}

Result<std::shared_ptr<ScoredGlobalIndexResult>> SearchVectorShards(
    const VectorIndexPlan& plan, const std::vector<VectorIndexShard>& shards,
    const std::shared_ptr<VectorSearch>& search,
    const LiveRowGlobalIndexReader::LiveRowsSupplier& load_live_rows,
    const FilteredRowIdReader* post_filter_reader, int32_t candidates_factor) {
    using ShardResult = Result<std::shared_ptr<ScoredGlobalIndexResult>>;
    std::vector<std::shared_ptr<ScoredGlobalIndexResult>> results;
    results.reserve(shards.size());
    const auto& executor = plan.context.executor;
    const size_t max_in_flight =
        std::min(shards.size(), std::max<size_t>(1, executor->GetThreadNum()));
    std::vector<std::future<ShardResult>> searches;
    searches.reserve(max_in_flight);
    ScopeGuard wait_for_searches([&]() {
        for (auto& pending : searches) {
            if (pending.valid()) {
                pending.wait();
            }
        }
    });

    auto append_result = [&](ShardResult shard_result, const Range& range) -> Status {
        if (!shard_result.ok()) {
            return shard_result.status().WithMessage(fmt::format(
                "Vector search of '{}' in snapshot {} over rows [{}, {}]: {}", search->field_name,
                plan.snapshot->Id(), range.from, range.to, shard_result.status().message()));
        }
        std::shared_ptr<ScoredGlobalIndexResult> result = std::move(shard_result).value();
        if (result) {
            if (post_filter_reader) {
                Result<std::shared_ptr<ScoredGlobalIndexResult>> filtered =
                    PostFilter(*result, *post_filter_reader, search->limit);
                if (!filtered.ok()) {
                    return filtered.status().WithMessage(fmt::format(
                        "Vector post-filter of '{}' in snapshot {} over rows [{}, {}]: {}",
                        search->field_name, plan.snapshot->Id(), range.from, range.to,
                        filtered.status().message()));
                }
                result = std::move(filtered).value();
            }
            results.push_back(std::move(result));
        }
        return Status::OK();
    };
    size_t next_shard = 0;
    auto collect_searches = [&]() -> Status {
        // Post-filter on the caller thread because data reads can use the same executor.
        for (auto& result : CollectAll(searches)) {
            PAIMON_RETURN_NOT_OK(append_result(std::move(result), shards[next_shard].range));
            ++next_shard;
        }
        searches.clear();
        return Status::OK();
    };

    for (const auto& shard : shards) {
        auto request = search;
        if (post_filter_reader) {
            request = std::make_shared<VectorSearch>(*search);
            const int64_t candidates = static_cast<int64_t>(search->limit) * candidates_factor;
            request->limit = static_cast<int32_t>(
                std::min({candidates, shard.range.Count(),
                          static_cast<int64_t>(std::numeric_limits<int32_t>::max())}));
        }
        auto opened = OpenVectorReader(plan, shard, load_live_rows);
        if (!opened.ok()) {
            return opened.status().WithMessage(
                fmt::format("Opening vector shard for '{}' in snapshot {} over rows [{}, {}]: {}",
                            search->field_name, plan.snapshot->Id(), shard.range.from,
                            shard.range.to, opened.status().message()));
        }
        std::shared_ptr<GlobalIndexReader> reader = std::move(opened).value();
        auto run_search = [](std::shared_ptr<GlobalIndexReader> shard_reader, Range shard_range,
                             std::shared_ptr<VectorSearch> shard_request) -> ShardResult {
            PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<ScoredGlobalIndexResult> result,
                                   shard_reader->VisitVectorSearch(shard_request));
            return ToSimilarityResult(shard_request->distance_type.value(), shard_range, result);
        };
        if (shards.size() == 1) {
            PAIMON_RETURN_NOT_OK(append_result(
                run_search(std::move(reader), shard.range, std::move(request)), shard.range));
            break;
        }
        searches.push_back(
            Via(executor.get(), [run_search, reader = std::move(reader), shard_range = shard.range,
                                 request = std::move(request)]() mutable {
                return run_search(std::move(reader), shard_range, std::move(request));
            }));
        if (searches.size() == max_in_flight) {
            PAIMON_RETURN_NOT_OK(collect_searches());
        }
    }
    PAIMON_RETURN_NOT_OK(collect_searches());
    return ScoredGlobalIndexResultUtils::MergeTopK(results, search->limit);
}

Result<std::shared_ptr<ScoredGlobalIndexResult>> ReadVector(const VectorIndexPlan& plan,
                                                            const VectorSearch& query,
                                                            const VectorReadOptions& options) {
    if (!plan.snapshot || plan.vector_shards.empty()) {
        return ScoredGlobalIndexResultUtils::FromRows({});
    }
    std::vector<VectorIndexShard> shards = plan.vector_shards;
    const auto& context = plan.context;
    auto search = std::make_shared<VectorSearch>(query);
    search->pool = context.pool;
    LiveRowGlobalIndexReader::LiveRowsSupplier load_live_rows;
    LoadedLiveRows preloaded_live_rows;
    std::optional<FilteredRowIdReader> row_id_reader;
    std::optional<RoaringBitmap64> scalar_matches;
    bool need_post_filter = false;
    if (context.filter) {
        row_id_reader.emplace(context.root_path, context.table_schema, context.options,
                              context.partition_filter, context.filter, plan.snapshot->Id(),
                              context.executor, context.pool, plan.snapshot);
        PAIMON_ASSIGN_OR_RAISE(scalar_matches, EvaluateScalarPreFilter(
                                                   plan, &shards, *row_id_reader,
                                                   options.refine_from_data, &preloaded_live_rows));
        if (scalar_matches) {
            if (shards.empty()) {
                return ScoredGlobalIndexResultUtils::FromRows({});
            }
        } else {
            need_post_filter = true;
        }
    }
    if (scalar_matches) {
        auto matching_rows = std::make_shared<const RoaringBitmap64>(std::move(*scalar_matches));
        search->pre_filter = [matching_rows](int64_t id) { return matching_rows->Contains(id); };
    } else if (context.options.DeletionVectorsEnabled()) {
        std::vector<Range> all_shard_ranges =
            Range::SortAndMergeOverlap(CollectShardRanges(shards), /*adjacent=*/true);
        std::shared_ptr<const RoaringBitmap64> combined_live_rows;
        if (preloaded_live_rows.live_rows && preloaded_live_rows.covered_ranges) {
            std::vector<Range> missing_ranges = DataEvolutionGlobalIndexCoverage::ExcludeRanges(
                all_shard_ranges, *preloaded_live_rows.covered_ranges);
            if (missing_ranges.empty()) {
                combined_live_rows = preloaded_live_rows.live_rows;
            } else {
                PAIMON_ASSIGN_OR_RAISE(RowRangeIndex missing_index,
                                       RowRangeIndex::Create(missing_ranges));
                PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<const RoaringBitmap64> missing_live_rows,
                                       LoadLiveRowsForRanges(plan, missing_index));
                if (missing_live_rows) {
                    auto merged = std::make_shared<RoaringBitmap64>(*preloaded_live_rows.live_rows);
                    *merged |= *missing_live_rows;
                    combined_live_rows = std::move(merged);
                } else {
                    combined_live_rows = preloaded_live_rows.live_rows;
                }
            }
        } else {
            PAIMON_ASSIGN_OR_RAISE(RowRangeIndex shard_range_index,
                                   RowRangeIndex::Create(all_shard_ranges));
            PAIMON_ASSIGN_OR_RAISE(combined_live_rows,
                                   LoadLiveRowsForRanges(plan, shard_range_index));
        }
        if (combined_live_rows) {
            KeepShardsWithRows(*combined_live_rows, &shards);
            if (shards.empty()) {
                return ScoredGlobalIndexResultUtils::FromRows({});
            }
            load_live_rows =
                [combined_live_rows]() -> Result<std::shared_ptr<const RoaringBitmap64>> {
                return combined_live_rows;
            };
        }
    }
    const FilteredRowIdReader* post_filter_reader =
        need_post_filter ? &row_id_reader.value() : nullptr;
    return SearchVectorShards(plan, shards, search, load_live_rows, post_filter_reader,
                              options.candidates_factor);
}

class DataEvolutionVectorRead : public VectorRead {
 public:
    DataEvolutionVectorRead(const TableSearchContext& context, const DataField& field,
                            VectorSearch query, VectorReadOptions options)
        : path_(context.root_path),
          branch_(BranchManager::NormalizeBranch(context.options.GetBranch())),
          field_id_(field.Id()),
          query_(std::move(query)),
          options_(options) {}
    Result<std::shared_ptr<ScoredGlobalIndexResult>> Read(
        const VectorScan::Plan& plan) const override {
        const auto* index_plan = dynamic_cast<const VectorIndexPlan*>(&plan);
        if (!index_plan || index_plan->field.Id() != field_id_ ||
            index_plan->field.Name() != query_.field_name ||
            index_plan->context.root_path != path_ ||
            BranchManager::NormalizeBranch(index_plan->context.options.GetBranch()) != branch_) {
            return Status::Invalid("Vector plan belongs to a different table, branch or field");
        }
        return ReadVector(*index_plan, query_, options_);
    }

 private:
    std::string path_;
    std::string branch_;
    int32_t field_id_;
    VectorSearch query_;
    VectorReadOptions options_;
};
}  // namespace

Result<std::shared_ptr<ScoredGlobalIndexResult>> TableSearchContext::SearchVector(
    const DataField& field, const std::optional<Snapshot>& snapshot,
    const VectorSearch& query) const {
    PAIMON_RETURN_NOT_OK(ValidateVectorQuery(field, query));
    PAIMON_ASSIGN_OR_RAISE(VectorReadOptions read_options, ResolveReadOptions(options, query));
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<VectorIndexPlan> plan,
                           PlanVector(*this, field, snapshot));
    return ReadVector(*plan, query, read_options);
}

class VectorSearchBuilder::Impl {
 public:
    explicit Impl(const std::string& path) : settings_(path) {}
    TableSearchSettings settings_;
    std::string field_name_;
    std::vector<float> query_vector_;
    std::optional<VectorSearch::DistanceType> distance_type_;
    std::map<std::string, std::string> query_options_;
    int32_t limit_ = 0;

    Result<VectorSearch> CreateQuery() const {
        if (field_name_.empty() || query_vector_.empty() || limit_ <= 0) {
            return Status::Invalid(
                "Vector search requires a column, a non-empty vector and a positive limit");
        }
        PAIMON_RETURN_NOT_OK(TableSearchContext::ValidateDistanceType(distance_type_));
        return VectorSearch(field_name_, limit_, query_vector_, nullptr, nullptr, distance_type_,
                            query_options_);
    }
};

VectorSearchBuilder::VectorSearchBuilder(const std::string& table_path)
    : impl_(std::make_unique<Impl>(table_path)) {}
VectorSearchBuilder::~VectorSearchBuilder() = default;

Result<std::unique_ptr<VectorSearchBuilder>> FileStoreTable::NewVectorSearchBuilder() const {
    auto builder = std::make_unique<VectorSearchBuilder>(root_path_);
    builder->impl_->settings_ = TableSearchSettings(*this);
    return builder;
}

VectorSearchBuilder& VectorSearchBuilder::WithPartitionFilter(
    const std::vector<std::map<std::string, std::string>>& partitions) {
    impl_->settings_.partition_filters_.push_back(partitions);
    return *this;
}

VectorSearchBuilder& VectorSearchBuilder::WithFilter(const std::shared_ptr<Predicate>& predicate) {
    if (predicate) {
        impl_->settings_.filters_.push_back(predicate);
    }
    return *this;
}

VectorSearchBuilder& VectorSearchBuilder::SetLimit(int32_t limit) {
    impl_->limit_ = limit;
    return *this;
}

VectorSearchBuilder& VectorSearchBuilder::SetOptions(
    const std::map<std::string, std::string>& options) {
    impl_->settings_.options_ = options;
    return *this;
}

VectorSearchBuilder& VectorSearchBuilder::WithFileSystem(
    const std::shared_ptr<FileSystem>& file_system) {
    impl_->settings_.file_system_ = file_system;
    return *this;
}

VectorSearchBuilder& VectorSearchBuilder::WithMemoryPool(const std::shared_ptr<MemoryPool>& pool) {
    impl_->settings_.memory_pool_ = pool;
    return *this;
}

VectorSearchBuilder& VectorSearchBuilder::WithExecutor(const std::shared_ptr<Executor>& executor) {
    impl_->settings_.executor_ = executor;
    return *this;
}

VectorSearchBuilder& VectorSearchBuilder::SetQuery(const std::string& field,
                                                   const std::vector<float>& vector,
                                                   VectorSearch::DistanceType distance_type) {
    return SetQuery(field, vector, distance_type, {});
}

VectorSearchBuilder& VectorSearchBuilder::SetQuery(
    const std::string& field, const std::vector<float>& vector,
    VectorSearch::DistanceType distance_type, const std::map<std::string, std::string>& options) {
    impl_->field_name_ = field;
    impl_->query_vector_ = vector;
    impl_->distance_type_ = distance_type;
    impl_->query_options_ = options;
    return *this;
}

Result<std::unique_ptr<VectorScan>> VectorSearchBuilder::NewVectorScan() const {
    bool defer_snapshot_lookup = false;
    Result<TableSearchSettings::ResolvedColumn> column = impl_->settings_.ResolveVectorColumn(
        impl_->field_name_, impl_->query_options_, &defer_snapshot_lookup);
    if (!defer_snapshot_lookup) {
        PAIMON_ASSIGN_OR_RAISE(TableSearchSettings::ResolvedColumn resolved, std::move(column));
        if (!resolved.context.time_travel.value()) {
            return std::make_unique<DataEvolutionVectorScan>(resolved.context,
                                                             std::move(resolved.field));
        }
    }
    // Resolve time travel per plan because tags and snapshot availability can change.
    return std::make_unique<TimeTravelVectorScan>(impl_->settings_, impl_->field_name_,
                                                  impl_->query_options_);
}

Result<std::unique_ptr<VectorRead>> VectorSearchBuilder::NewVectorRead() const {
    PAIMON_ASSIGN_OR_RAISE(VectorSearch query, impl_->CreateQuery());
    PAIMON_ASSIGN_OR_RAISE(
        TableSearchSettings::ResolvedColumn column,
        impl_->settings_.ResolveVectorColumn(query.field_name, query.options, nullptr));
    PAIMON_RETURN_NOT_OK(TableSearchContext::ValidateVectorQuery(column.field, query));
    PAIMON_ASSIGN_OR_RAISE(VectorReadOptions options,
                           ResolveReadOptions(column.context.options, query));
    return std::make_unique<DataEvolutionVectorRead>(column.context, column.field, std::move(query),
                                                     options);
}

Result<std::shared_ptr<ScoredGlobalIndexResult>> VectorSearchBuilder::ExecuteLocal() const {
    PAIMON_ASSIGN_OR_RAISE(VectorSearch query, impl_->CreateQuery());
    std::optional<std::optional<Snapshot>> resolved_latest;
    PAIMON_ASSIGN_OR_RAISE(TableSearchSettings::ResolvedColumn column,
                           impl_->settings_.ResolveVectorColumn(query.field_name, query.options,
                                                                nullptr, &resolved_latest));
    PAIMON_ASSIGN_OR_RAISE(std::optional<Snapshot> snapshot,
                           column.context.ResolveSnapshot(resolved_latest));
    PAIMON_ASSIGN_OR_RAISE(TableSearchContext plan_context,
                           column.context.BindForNewPlan(snapshot));
    PAIMON_ASSIGN_OR_RAISE(DataField plan_field, plan_context.ResolveAndValidateField(
                                                     query.field_name, SearchKind::VECTOR));
    return plan_context.SearchVector(plan_field, snapshot, query);
}

}  // namespace paimon
