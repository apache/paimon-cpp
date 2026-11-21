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
#include "paimon/core/global_index/global_index_scan_impl.h"

#include <algorithm>
#include <limits>
#include <optional>
#include <set>
#include <string>
#include <thread>
#include <utility>

#include "arrow/c/bridge.h"
#include "arrow/c/helpers.h"
#include "fmt/format.h"
#include "fmt/ranges.h"
#include "paimon/common/global_index/offset_global_index_reader.h"
#include "paimon/common/global_index/union_global_index_reader.h"
#include "paimon/common/predicate/predicate_validator.h"
#include "paimon/common/utils/scope_guard.h"
#include "paimon/core/global_index/centroid_index_meta.h"
#include "paimon/core/global_index/global_index_evaluator_impl.h"
#include "paimon/core/global_index/global_index_live_row_filter.h"
#include "paimon/core/index/data_evolution_index_source_meta.h"
#include "paimon/core/index/index_file_handler.h"
#include "paimon/core/table/bucket_mode.h"
#include "paimon/core/utils/branch_manager.h"
#include "paimon/global_index/bitmap_global_index_result.h"
#include "paimon/global_index/global_indexer.h"
#include "paimon/global_index/global_indexer_factory.h"
#include "paimon/logging.h"
#include "paimon/predicate/predicate_utils.h"

namespace paimon {
void GlobalIndexScanImpl::SkippedScalarIndexSummary::Record(const IndexFileMeta& file,
                                                            const TableSchema& target_schema) {
    ++file_count;
    const std::optional<GlobalIndexMeta>& meta = file.GetGlobalIndexMeta();
    if (meta) {
        Result<DataField> field = target_schema.GetField(meta->index_field_id);
        fields.insert(field.ok() ? field.value().Name()
                                 : fmt::format("field_id={}", meta->index_field_id));
    }
    Result<DataEvolutionIndexSourceMeta> source_meta =
        DataEvolutionIndexSourceMeta::FromIndexFile(file);
    if (source_meta.ok() &&
        source_meta.value().SourceSchemaId() != DataEvolutionIndexSourceMeta::kUnknownSchemaId) {
        source_schema_ids.insert(source_meta.value().SourceSchemaId());
    } else {
        has_unknown_source_schema = true;
    }
}

std::string GlobalIndexScanImpl::SkippedScalarIndexSummary::FormatDetails() const {
    std::vector<std::string> sources;
    sources.reserve(source_schema_ids.size() + (has_unknown_source_schema ? 1 : 0));
    for (int64_t id : source_schema_ids) {
        sources.push_back(std::to_string(id));
    }
    if (has_unknown_source_schema) {
        sources.emplace_back("unknown");
    }
    return fmt::format("fields=[{}], source schemas=[{}]", fmt::join(fields, ", "),
                       fmt::join(sources, ", "));
}

GlobalIndexScanImpl::GlobalIndexScanImpl(
    const std::shared_ptr<TableSchema>& table_schema, const CoreOptions& options,
    const std::shared_ptr<IndexPathFactory>& path_factory, IndexMetaMap&& index_metas,
    CentroidGroups&& centroid_groups,
    std::map<int32_t, std::vector<Range>>&& incompatible_scalar_ranges,
    SkippedScalarIndexSummary&& skipped_scalar_summary, LiveRowsLoader load_live_rows,
    const std::shared_ptr<Executor>& executor, const std::shared_ptr<MemoryPool>& pool)
    : pool_(pool),
      table_schema_(table_schema),
      options_(options),
      index_file_manager_(std::make_shared<GlobalIndexFileManager>(
          options.GetFileSystem(), path_factory, /*checkpoint_path_factory=*/nullptr)),
      index_metas_(std::move(index_metas)),
      centroid_groups_(std::move(centroid_groups)),
      incompatible_scalar_ranges_(std::move(incompatible_scalar_ranges)),
      skipped_scalar_summary_(std::move(skipped_scalar_summary)),
      load_live_rows_(std::move(load_live_rows)),
      executor_(executor) {}

Result<std::shared_ptr<Executor>> GlobalIndexScanImpl::GetOrCreateExecutor(
    const std::shared_ptr<Executor>& executor, const CoreOptions& options) {
    if (executor) {
        return executor;
    }
    std::optional<int32_t> thread_num = options.GetGlobalIndexThreadNum();
    if (thread_num) {
        if (thread_num.value() <= 0) {
            return Status::Invalid(
                fmt::format("invalid global index thread number {}", thread_num.value()));
        }
    } else {
        uint32_t cpu_count = std::thread::hardware_concurrency();
        thread_num = cpu_count > 0 ? static_cast<int32_t>(cpu_count) : 1;
    }
    PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<Executor> created_executor,
                           CreateDefaultExecutor(static_cast<uint32_t>(thread_num.value())));
    return std::shared_ptr<Executor>(std::move(created_executor));
}

Result<std::unique_ptr<GlobalIndexScanImpl>> GlobalIndexScanImpl::Create(
    const std::string& root_path, const std::shared_ptr<TableSchema>& table_schema,
    const Snapshot& snapshot, const std::shared_ptr<PredicateFilter>& partitions,
    const CoreOptions& options, const std::shared_ptr<Executor>& executor,
    const std::shared_ptr<MemoryPool>& pool) {
    return Create(root_path, table_schema, snapshot, partitions, options, executor, pool,
                  /*log_skipped_incompatible_files=*/true);
}

Result<std::unique_ptr<GlobalIndexScanImpl>> GlobalIndexScanImpl::Create(
    const std::string& root_path, const std::shared_ptr<TableSchema>& table_schema,
    const Snapshot& snapshot, const std::shared_ptr<PredicateFilter>& partitions,
    const CoreOptions& options, const std::shared_ptr<Executor>& executor,
    const std::shared_ptr<MemoryPool>& pool, bool log_skipped_incompatible_files) {
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<Executor> final_executor,
                           GetOrCreateExecutor(executor, options));
    auto arrow_schema = DataField::ConvertDataFieldsToArrowSchema(table_schema->Fields());
    PAIMON_ASSIGN_OR_RAISE(std::vector<std::string> external_paths, options.CreateExternalPaths());
    PAIMON_ASSIGN_OR_RAISE(std::vector<int32_t> external_path_weights,
                           options.GetExternalPathWeights());
    PAIMON_ASSIGN_OR_RAISE(std::vector<std::string> global_index_external_paths,
                           options.CreateGlobalIndexExternalPaths());
    PAIMON_ASSIGN_OR_RAISE(
        std::shared_ptr<FileStorePathFactory> file_store_path_factory,
        FileStorePathFactory::Create(
            root_path, arrow_schema, table_schema->PartitionKeys(),
            options.GetPartitionDefaultName(), options.GetFileFormat()->Identifier(),
            options.DataFilePrefix(), options.LegacyPartitionNameEnabled(), external_paths,
            global_index_external_paths, options.IndexFileInDataFileDir(), external_path_weights,
            pool));
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<IndexPathFactory> path_factory,
                           file_store_path_factory->CreateGlobalIndexFileFactory());

    PAIMON_ASSIGN_OR_RAISE(
        std::unique_ptr<IndexManifestFile> index_manifest_file,
        IndexManifestFile::Create(options.GetFileSystem(), options.GetManifestFormat(),
                                  options.GetManifestCompression(), file_store_path_factory,
                                  ResolveBucketMode(options.GetBucket(), table_schema), pool,
                                  options));
    auto index_file_handler = std::make_unique<IndexFileHandler>(
        options.GetFileSystem(), std::move(index_manifest_file),
        std::make_shared<IndexFilePathFactories>(file_store_path_factory),
        options.DeletionVectorsBitmap64(), pool);

    PAIMON_ASSIGN_OR_RAISE(std::vector<DataField> partition_fields,
                           table_schema->GetFields(table_schema->PartitionKeys()));
    auto partition_schema = DataField::ConvertDataFieldsToArrowSchema(partition_fields);
    std::function<Result<bool>(const IndexManifestEntry&)> filter =
        [&](const IndexManifestEntry& entry) -> Result<bool> {
        if (partitions) {
            PAIMON_ASSIGN_OR_RAISE(bool saved, partitions->Test(partition_schema, entry.partition));
            if (!saved) {
                return false;
            }
        }
        if (!entry.index_file->GetGlobalIndexMeta()) {
            return false;
        }
        return true;
    };
    PAIMON_ASSIGN_OR_RAISE(std::vector<IndexManifestEntry> entries,
                           index_file_handler->Scan(snapshot, filter));
    const std::string branch = BranchManager::NormalizeBranch(options.GetBranch());
    SchemaManager schema_manager(options.GetFileSystem(), root_path, branch);
    std::map<int64_t, std::shared_ptr<TableSchema>> schema_cache;
    std::map<std::string, std::unique_ptr<GlobalIndexer>> indexers;
    std::map<int32_t, std::vector<Range>> incompatible_scalar_ranges;
    SkippedScalarIndexSummary skipped_scalar_summary;
    IndexMetaMap index_metas;
    CentroidGroups centroid_groups;
    for (const auto& entry : entries) {
        auto index_file_meta = entry.index_file;
        const auto& index_meta = index_file_meta->GetGlobalIndexMeta();
        assert(index_meta);
        if (CentroidIndexMeta::IsWrapped(index_meta->index_meta)) {
            if (index_meta->row_range_start < 0 ||
                index_meta->row_range_end < index_meta->row_range_start ||
                index_meta->row_range_end - index_meta->row_range_start ==
                    std::numeric_limits<int64_t>::max()) {
                return Status::Invalid("Invalid centroid index row range");
            }
            Range range(index_meta->row_range_start, index_meta->row_range_end);
            std::vector<std::pair<std::string, std::string>> partition;
            PAIMON_ASSIGN_OR_RAISE(
                partition, file_store_path_factory->GeneratePartitionVector(entry.partition));
            CentroidKey key{index_meta->index_field_id, index_file_meta->IndexType(),
                            std::map<std::string, std::string>(partition.begin(), partition.end()),
                            range};
            PAIMON_RETURN_NOT_OK(AddCentroidFile(index_file_meta, key, &centroid_groups));
            continue;
        }
        if (options.DataEvolutionEnabled()) {
            const std::string& index_type = index_file_meta->IndexType();
            auto iter = indexers.find(index_type);
            if (iter == indexers.end()) {
                PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<GlobalIndexer> indexer,
                                       GlobalIndexerFactory::Get(index_type, options.ToMap()));
                iter = indexers.emplace(index_type, std::move(indexer)).first;
            }
            const GlobalIndexer* indexer = iter->second.get();
            if (indexer && !indexer->SupportsFullTextSearch() && !indexer->SupportsVectorSearch()) {
                PAIMON_ASSIGN_OR_RAISE(bool compatible,
                                       IsIndexFileSchemaCompatible(*index_file_meta, *table_schema,
                                                                   &schema_manager, &schema_cache));
                if (!compatible) {
                    incompatible_scalar_ranges[index_meta->index_field_id].emplace_back(
                        index_meta->row_range_start, index_meta->row_range_end);
                    skipped_scalar_summary.Record(*index_file_meta, *table_schema);
                    continue;
                }
            }
        }
        Range range(index_meta->row_range_start, index_meta->row_range_end);
        index_metas[index_meta->index_field_id][index_file_meta->IndexType()][range].push_back(
            index_file_meta);
    }
    if (log_skipped_incompatible_files && skipped_scalar_summary.file_count > 0) {
        static auto logger = Logger::GetLogger("GlobalIndexScanImpl");
        PAIMON_LOG_WARN(
            logger,
            "Skipped %zu schema-incompatible scalar index file(s) on table %s branch '%s' in "
            "snapshot %ld (%s, target schema %ld).",
            skipped_scalar_summary.file_count, root_path.c_str(), branch.c_str(), snapshot.Id(),
            skipped_scalar_summary.FormatDetails().c_str(), table_schema->Id());
    }
    // Full-text and vector searches rank only the rows live in the snapshot the index is read from.
    LiveRowsLoader load_live_rows;
    if (options.DeletionVectorsEnabled()) {
        load_live_rows = [root_path, table_schema, snapshot, partitions, options, final_executor,
                          pool](const RowRangeIndex& row_range_index) {
            return GlobalIndexLiveRowFilter::LiveRows(root_path, table_schema, snapshot, partitions,
                                                      row_range_index, options, final_executor,
                                                      pool);
        };
    }
    for (const auto& [key, group] : centroid_groups) {
        if (!group->router ||
            (!group->shards.empty() && group->shards.rbegin()->first >= group->nlist)) {
            return Status::Invalid(
                "Missing centroid router or shard outside router's center range");
        }
        if (load_live_rows) {
            PAIMON_ASSIGN_OR_RAISE(RowRangeIndex ranges,
                                   RowRangeIndex::Create({std::get<Range>(key)}));
            group->live_rows = LiveRowGlobalIndexReader::CacheLiveRows(
                [load_live_rows, ranges = std::move(ranges)]() { return load_live_rows(ranges); });
        }
    }
    return std::unique_ptr<GlobalIndexScanImpl>(new GlobalIndexScanImpl(
        table_schema, options, path_factory, std::move(index_metas), std::move(centroid_groups),
        std::move(incompatible_scalar_ranges), std::move(skipped_scalar_summary),
        std::move(load_live_rows), final_executor, pool));
}

std::unique_ptr<GlobalIndexScanImpl> GlobalIndexScanImpl::CreateForScalarFilters(
    const std::shared_ptr<TableSchema>& table_schema, const CoreOptions& options,
    const std::shared_ptr<IndexPathFactory>& path_factory,
    const std::vector<std::shared_ptr<IndexFileMeta>>& index_files,
    const std::shared_ptr<Executor>& executor, const std::shared_ptr<MemoryPool>& pool) {
    IndexMetaMap index_metas;
    for (const auto& index_file : index_files) {
        const auto& index_meta = index_file->GetGlobalIndexMeta();
        assert(index_meta);
        if (CentroidIndexMeta::IsWrapped(index_meta->index_meta) ||
            (index_meta->extra_field_ids && !index_meta->extra_field_ids->empty())) {
            continue;
        }
        Range range(index_meta->row_range_start, index_meta->row_range_end);
        index_metas[index_meta->index_field_id][index_file->IndexType()][range].push_back(
            index_file);
    }
    return std::unique_ptr<GlobalIndexScanImpl>(new GlobalIndexScanImpl(
        table_schema, options, path_factory, std::move(index_metas), CentroidGroups{}, {},
        SkippedScalarIndexSummary{}, LiveRowsLoader(), executor, pool));
}

Result<std::shared_ptr<GlobalIndexEvaluator>> GlobalIndexScanImpl::GetOrCreateIndexEvaluator() {
    if (evaluator_) {
        return evaluator_;
    }
    GlobalIndexEvaluatorImpl::IndexReadersCreator create_index_readers =
        [this](int32_t field_id) -> Result<std::vector<std::shared_ptr<GlobalIndexReader>>> {
        return CreateReaders(field_id, /*row_range_index=*/std::nullopt);
    };
    evaluator_ = std::make_shared<GlobalIndexEvaluatorImpl>(table_schema_, create_index_readers);
    return evaluator_;
}

Result<bool> GlobalIndexScanImpl::IsIndexFileSchemaCompatible(
    const IndexFileMeta& index_file, const TableSchema& target_schema,
    SchemaManager* schema_manager, std::map<int64_t, std::shared_ptr<TableSchema>>* schema_cache) {
    const std::optional<GlobalIndexMeta>& meta = index_file.GetGlobalIndexMeta();
    if (!meta) {
        return false;
    }
    auto all_fields_exist = [&]() -> bool {
        if (!target_schema.GetField(meta->index_field_id).ok()) {
            return false;
        }
        if (meta->extra_field_ids) {
            for (int32_t extra_field_id : *meta->extra_field_ids) {
                if (!target_schema.GetField(extra_field_id).ok()) {
                    return false;
                }
            }
        }
        return true;
    };
    if (!meta->source_meta || !DataEvolutionIndexSourceMeta::IsDataEvolutionMeta(
                                  meta->source_meta->data(), meta->source_meta->size())) {
        return all_fields_exist();
    }
    Result<DataEvolutionIndexSourceMeta> source_meta_result =
        DataEvolutionIndexSourceMeta::FromIndexFile(index_file);
    if (!source_meta_result.ok()) {
        return false;
    }
    const int64_t source_schema_id = source_meta_result.value().SourceSchemaId();
    if (source_schema_id == DataEvolutionIndexSourceMeta::kUnknownSchemaId ||
        source_schema_id == target_schema.Id()) {
        return all_fields_exist();
    }
    auto iter = schema_cache->find(source_schema_id);
    if (iter == schema_cache->end()) {
        Result<std::shared_ptr<TableSchema>> loaded = schema_manager->ReadSchema(source_schema_id);
        if (!loaded.ok()) {
            if (loaded.status().IsNotExist()) {
                schema_cache->emplace(source_schema_id, nullptr);
                return false;
            }
            return loaded.status();
        }
        iter = schema_cache->emplace(source_schema_id, std::move(loaded).value()).first;
    }
    if (!iter->second) {
        return false;
    }
    const TableSchema& source_schema = *iter->second;
    auto check_field = [&](int32_t field_id) -> bool {
        Result<DataField> source_field = source_schema.GetField(field_id);
        Result<DataField> target_field = target_schema.GetField(field_id);
        if (!source_field.ok() || !target_field.ok()) {
            return false;
        }
        return source_field.value().Type()->Equals(*target_field.value().Type());
    };
    if (!check_field(meta->index_field_id)) {
        return false;
    }
    if (meta->extra_field_ids) {
        for (int32_t extra_field_id : *meta->extra_field_ids) {
            if (!check_field(extra_field_id)) {
                return false;
            }
        }
    }
    return true;
}

namespace {
bool HasLiveRowInRanges(const RoaringBitmap64& live_rows, const std::vector<Range>& ranges) {
    for (const Range& range : ranges) {
        auto first = live_rows.EqualOrLarger(range.from);
        if (first != live_rows.End() && *first <= range.to) {
            return true;
        }
    }
    return false;
}

Status WrapScalarReadError(const Status& status, const std::string& field_name,
                           const Range& range) {
    return status.WithMessage(
        fmt::format("Scalar index read failed for column '{}' over rows [{}, {}]: {}", field_name,
                    range.from, range.to, status.message()));
}
}  // namespace

Result<std::vector<std::shared_ptr<GlobalIndexReader>>> GlobalIndexScanImpl::CreateReaders(
    int32_t field_id, const std::optional<RowRangeIndex>& row_range_index) const {
    PAIMON_ASSIGN_OR_RAISE(DataField field, table_schema_->GetField(field_id));
    return CreateReaders(field, /*index_type=*/std::nullopt, row_range_index);
}

Result<std::vector<std::shared_ptr<GlobalIndexReader>>> GlobalIndexScanImpl::CreateReaders(
    const std::string& field_name, const std::optional<RowRangeIndex>& row_range_index) const {
    PAIMON_ASSIGN_OR_RAISE(DataField field, table_schema_->GetField(field_name));
    return CreateReaders(field, /*index_type=*/std::nullopt, row_range_index);
}

Result<std::shared_ptr<GlobalIndexReader>> GlobalIndexScanImpl::CreateReader(
    const std::string& field_name, const std::string& index_type,
    const std::optional<RowRangeIndex>& row_range_index) const {
    PAIMON_ASSIGN_OR_RAISE(DataField field, table_schema_->GetField(field_name));
    PAIMON_ASSIGN_OR_RAISE(
        std::vector<std::shared_ptr<GlobalIndexReader>> readers,
        CreateReaders(field, std::optional<std::string>(index_type), row_range_index));
    if (readers.empty()) {
        return std::shared_ptr<GlobalIndexReader>();
    }
    if (readers.size() != 1) {
        return Status::Invalid(
            fmt::format("invalid global index reader size, expected 1, actual {}", readers.size()));
    }
    return readers[0];
}

Result<std::vector<std::shared_ptr<GlobalIndexReader>>> GlobalIndexScanImpl::CreateReaders(
    const DataField& field, const std::optional<std::string>& index_type,
    const std::optional<RowRangeIndex>& row_range_index) const {
    // A flat reader would silently omit rows covered by routed shards.
    for (const auto& [key, group] : centroid_groups_) {
        const auto& [field_id, type, partition, range] = key;
        if (field_id == field.Id() && (!index_type || *index_type == type) &&
            (!row_range_index || row_range_index->Intersects(range.from, range.to))) {
            return Status::NotImplemented("Use centroid routing to open this index");
        }
    }
    std::vector<std::shared_ptr<GlobalIndexReader>> readers;
    auto field_iter = index_metas_.find(field.Id());
    if (field_iter == index_metas_.end()) {
        return readers;
    }
    const auto& index_type_to_metas = field_iter->second;
    readers.reserve(index_type ? 1 : index_type_to_metas.size());
    for (const auto& [current_index_type, range_to_metas] : index_type_to_metas) {
        if (index_type && current_index_type != index_type.value()) {
            continue;
        }
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<GlobalIndexer> indexer,
                               GlobalIndexerFactory::Get(current_index_type, options_.ToMap()));
        if (!indexer) {
            continue;
        }
        std::vector<std::shared_ptr<GlobalIndexReader>> shard_readers;
        std::vector<Range> row_ranges;
        std::vector<std::optional<Range>> search_ranges;
        shard_readers.reserve(range_to_metas.size());
        row_ranges.reserve(range_to_metas.size());
        search_ranges.reserve(range_to_metas.size());
        // Assign each full-text row to one reader before requesting per-reader top-k: a row is
        // ranked by the first range in (from, to) order that covers it, which leaves each range
        // only its rows after the largest `to` of earlier ones.
        int64_t covered_to = std::numeric_limits<int64_t>::min();
        for (const auto& [range, metas] : range_to_metas) {
            std::optional<Range> search_range;
            if (covered_to < range.to) {
                search_range = Range(std::max(range.from, covered_to + 1), range.to);
            }
            covered_to = std::max(covered_to, range.to);
            if (row_range_index && !row_range_index->Intersects(range.from, range.to)) {
                continue;
            }
            std::optional<std::vector<Range>> local_row_ranges;
            if (row_range_index) {
                std::vector<Range> intersected_ranges =
                    row_range_index->IntersectedRanges(range.from, range.to);
                local_row_ranges.emplace();
                local_row_ranges->reserve(intersected_ranges.size());
                for (const Range& intersected_range : intersected_ranges) {
                    local_row_ranges->emplace_back(intersected_range.from - range.from,
                                                   intersected_range.to - range.from);
                }
            }
            auto index_io_metas = ToGlobalIndexIOMetas(metas);
            PAIMON_ASSIGN_OR_RAISE(
                std::shared_ptr<GlobalIndexReader> shard_reader,
                OpenShardReader(field, *indexer, range, index_io_metas, local_row_ranges));
            shard_readers.push_back(std::move(shard_reader));
            row_ranges.push_back(range);
            search_ranges.push_back(search_range);
        }
        if (shard_readers.empty()) {
            continue;
        }
        if (load_live_rows_) {
            PAIMON_ASSIGN_OR_RAISE(RowRangeIndex ranges, RowRangeIndex::Create(row_ranges));
            LiveRowGlobalIndexReader::LiveRowsSupplier live_rows_supplier =
                LiveRowGlobalIndexReader::CacheLiveRows(
                    [load_live_rows = load_live_rows_, ranges = std::move(ranges)]() {
                        return load_live_rows(ranges);
                    });
            readers.push_back(LiveRowGlobalIndexReader::CreateUnion(
                std::move(shard_readers), std::move(row_ranges), std::move(search_ranges),
                executor_, live_rows_supplier));
        } else {
            readers.push_back(std::make_shared<UnionGlobalIndexReader>(
                std::move(shard_readers), std::move(row_ranges), std::move(search_ranges),
                executor_));
        }
    }
    return readers;
}

Result<std::vector<std::shared_ptr<GlobalIndexReader>>> GlobalIndexScanImpl::CreateScalarReaders(
    const DataField& field, const std::optional<RowRangeIndex>& row_range_index,
    const RoaringBitmap64* live_rows) const {
    std::vector<std::shared_ptr<GlobalIndexReader>> readers;
    auto field_iter = index_metas_.find(field.Id());
    if (field_iter == index_metas_.end()) {
        return readers;
    }
    const auto& index_type_to_metas = field_iter->second;
    readers.reserve(index_type_to_metas.size());
    for (const auto& [current_index_type, range_to_metas] : index_type_to_metas) {
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<GlobalIndexer> indexer,
                               GlobalIndexerFactory::Get(current_index_type, options_.ToMap()));
        if (!indexer || indexer->SupportsFullTextSearch() || indexer->SupportsVectorSearch()) {
            continue;
        }
        std::vector<std::shared_ptr<GlobalIndexReader>> shard_readers;
        std::vector<Range> row_ranges;
        std::vector<std::optional<Range>> search_ranges;
        shard_readers.reserve(range_to_metas.size());
        row_ranges.reserve(range_to_metas.size());
        search_ranges.reserve(range_to_metas.size());
        for (const auto& [range, metas] : range_to_metas) {
            if (row_range_index && !row_range_index->Intersects(range.from, range.to)) {
                continue;
            }
            std::optional<std::vector<Range>> local_row_ranges;
            if (row_range_index) {
                std::vector<Range> intersected_ranges =
                    row_range_index->IntersectedRanges(range.from, range.to);
                if (live_rows && !HasLiveRowInRanges(*live_rows, intersected_ranges)) {
                    continue;
                }
                local_row_ranges.emplace();
                local_row_ranges->reserve(intersected_ranges.size());
                for (const Range& intersected_range : intersected_ranges) {
                    local_row_ranges->emplace_back(intersected_range.from - range.from,
                                                   intersected_range.to - range.from);
                }
            } else if (live_rows && !HasLiveRowInRanges(*live_rows, {range})) {
                continue;
            }
            std::vector<std::shared_ptr<IndexFileMeta>> single_field_metas;
            single_field_metas.reserve(metas.size());
            for (const auto& meta : metas) {
                const auto& global = meta->GetGlobalIndexMeta().value();
                if (!global.extra_field_ids || global.extra_field_ids->empty()) {
                    single_field_metas.push_back(meta);
                }
            }
            if (single_field_metas.empty()) {
                continue;
            }
            auto index_io_metas = ToGlobalIndexIOMetas(single_field_metas);
            Result<std::shared_ptr<GlobalIndexReader>> reader_result =
                OpenShardReader(field, *indexer, range, index_io_metas, local_row_ranges);
            if (!reader_result.ok()) {
                return WrapScalarReadError(reader_result.status(), field.Name(), range);
            }
            shard_readers.push_back(std::move(reader_result).value());
            row_ranges.push_back(range);
            search_ranges.emplace_back(range);
        }
        if (shard_readers.empty()) {
            continue;
        }
        auto union_reader = std::make_shared<UnionGlobalIndexReader>(
            std::move(shard_readers), std::move(row_ranges), std::move(search_ranges), executor_);
        union_reader->SetErrorWrapper(
            [field_name = field.Name()](const Status& status, const Range& range) {
                return WrapScalarReadError(status, field_name, range);
            });
        readers.push_back(std::move(union_reader));
    }
    return readers;
}

Result<std::shared_ptr<GlobalIndexReader>> GlobalIndexScanImpl::OpenShardReader(
    const DataField& field, const GlobalIndexer& indexer,
    const std::shared_ptr<GlobalIndexFileManager>& index_file_manager, const Range& range,
    const std::vector<GlobalIndexIOMeta>& files,
    const std::optional<std::vector<Range>>& local_row_ranges,
    const std::shared_ptr<MemoryPool>& pool) {
    auto arrow_schema = arrow::schema({DataField::ConvertDataFieldToArrowField(field)});
    ArrowSchema c_arrow_schema;
    PAIMON_RETURN_NOT_OK_FROM_ARROW(arrow::ExportSchema(*arrow_schema, &c_arrow_schema));
    ScopeGuard guard([&]() { ArrowSchemaRelease(&c_arrow_schema); });
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<GlobalIndexReader> reader,
                           indexer.CreateReader(&c_arrow_schema, index_file_manager, files,
                                                range.Count(), local_row_ranges, pool));
    return std::make_shared<OffsetGlobalIndexReader>(std::move(reader), range.from, range.to);
}

Result<std::shared_ptr<GlobalIndexReader>> GlobalIndexScanImpl::OpenShardReader(
    const DataField& field, const GlobalIndexer& indexer, const Range& range,
    const std::vector<GlobalIndexIOMeta>& files,
    const std::optional<std::vector<Range>>& local_row_ranges) const {
    return OpenShardReader(field, indexer, index_file_manager_, range, files, local_row_ranges,
                           pool_);
}

std::vector<GlobalIndexIOMeta> GlobalIndexScanImpl::ToGlobalIndexIOMetas(
    const std::vector<std::shared_ptr<IndexFileMeta>>& metas) const {
    std::vector<GlobalIndexIOMeta> index_io_metas;
    index_io_metas.reserve(metas.size());
    for (const auto& meta : metas) {
        index_io_metas.push_back(ToGlobalIndexIOMeta(meta));
    }
    return index_io_metas;
}

GlobalIndexIOMeta GlobalIndexScanImpl::ToGlobalIndexIOMeta(
    const std::shared_ptr<IndexFileMeta>& index_meta) const {
    assert(index_meta->GetGlobalIndexMeta());
    const auto& global_index_meta = index_meta->GetGlobalIndexMeta().value();
    return {index_file_manager_->ToPath(index_meta), index_meta->FileSize(), index_meta->RowCount(),
            global_index_meta.index_meta};
}

Result<std::shared_ptr<GlobalIndexResult>> GlobalIndexScanImpl::Scan(
    const std::shared_ptr<Predicate>& predicate) {
    std::set<std::string> field_names;
    if (predicate) {
        PAIMON_RETURN_NOT_OK(PredicateUtils::GetAllNames(predicate, &field_names));
    }
    PAIMON_RETURN_NOT_OK(
        PredicateValidator::ValidatePredicateFieldNames(field_names, /*allowed_system_fields=*/{}));
    PAIMON_RETURN_NOT_OK(PredicateValidator::ValidatePredicateWithSchema(
        *table_schema_->LogicalArrowSchema(), predicate));
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<GlobalIndexEvaluator> evaluator,
                           GetOrCreateIndexEvaluator());
    return evaluator->Evaluate(predicate);
}

Result<std::optional<GlobalIndexEvaluatorImpl::Evaluation>> GlobalIndexScanImpl::ScanWithCoverage(
    const std::shared_ptr<Predicate>& predicate) const {
    return ScanWithCoverage(predicate, std::nullopt, nullptr);
}

Result<std::optional<GlobalIndexEvaluatorImpl::Evaluation>> GlobalIndexScanImpl::ScanWithCoverage(
    const std::shared_ptr<Predicate>& predicate, const std::optional<RowRangeIndex>& row_ranges,
    const RoaringBitmap64* live_rows) const {
    PAIMON_RETURN_NOT_OK(PredicateValidator::ValidatePredicateWithSchema(
        *table_schema_->LogicalArrowSchema(), predicate));
    GlobalIndexEvaluatorImpl evaluator(
        table_schema_,
        [this, &row_ranges,
         live_rows](int32_t field_id) -> Result<std::vector<std::shared_ptr<GlobalIndexReader>>> {
            PAIMON_ASSIGN_OR_RAISE(DataField field, table_schema_->GetField(field_id));
            PAIMON_ASSIGN_OR_RAISE(std::vector<std::shared_ptr<GlobalIndexReader>> readers,
                                   CreateScalarReaders(field, row_ranges, live_rows));
            if (readers.size() <= 1) {
                return readers;
            }
            // Each reader already fans out on `executor_`, so the union stays on this thread and
            // no task of `executor_` waits for another one.
            std::vector<std::shared_ptr<GlobalIndexReader>> union_reader = {
                std::make_shared<UnionGlobalIndexReader>(std::move(readers), std::vector<Range>(),
                                                         std::vector<std::optional<Range>>(),
                                                         /*executor=*/nullptr)};
            return union_reader;
        });
    return evaluator.EvaluateWithContributingFields(predicate, row_ranges, live_rows);
}

}  // namespace paimon
