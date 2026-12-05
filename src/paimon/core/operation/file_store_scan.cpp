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

#include "paimon/core/operation/file_store_scan.h"

#include <algorithm>
#include <cstddef>
#include <future>
#include <list>
#include <numeric>
#include <set>
#include <unordered_map>
#include <unordered_set>

#include "arrow/type.h"
#include "fmt/format.h"
#include "paimon/cache/cache.h"
#include "paimon/common/data/binary_array.h"
#include "paimon/common/data/blob_utils.h"
#include "paimon/common/executor/future.h"
#include "paimon/common/io/cache/cache_key.h"
#include "paimon/common/predicate/literal_converter.h"
#include "paimon/common/table/special_fields.h"
#include "paimon/common/types/data_field.h"
#include "paimon/common/utils/field_type_utils.h"
#include "paimon/common/utils/scope_guard.h"
#include "paimon/core/io/data_file_meta.h"
#include "paimon/core/io/file_index_evaluator.h"
#include "paimon/core/io/file_index_options.h"
#include "paimon/core/manifest/file_entry.h"
#include "paimon/core/manifest/file_kind.h"
#include "paimon/core/manifest/manifest_entry_serializer.h"
#include "paimon/core/manifest/manifest_file.h"
#include "paimon/core/manifest/manifest_file_meta.h"
#include "paimon/core/manifest/manifest_list.h"
#include "paimon/core/manifest/snapshot_live_manifest_entries.h"
#include "paimon/core/partition/partition_info.h"
#include "paimon/core/schema/table_schema.h"
#include "paimon/core/stats/simple_stats.h"
#include "paimon/core/stats/simple_stats_evolution.h"
#include "paimon/core/table/source/planning_control.h"
#include "paimon/core/utils/branch_manager.h"
#include "paimon/core/utils/duration.h"
#include "paimon/core/utils/field_mapping.h"
#include "paimon/core/utils/snapshot_manager.h"
#include "paimon/file_index/file_index_result.h"
#include "paimon/format/file_format.h"
#include "paimon/memory/bytes.h"
#include "paimon/memory/memory_segment.h"
#include "paimon/predicate/literal.h"
#include "paimon/predicate/predicate.h"
#include "paimon/predicate/predicate_builder.h"
#include "paimon/predicate/predicate_utils.h"
#include "paimon/scan_context.h"
#include "paimon/table/source/scan_metrics.h"

namespace paimon {
enum class FieldType;

Result<std::shared_ptr<Predicate>> FileStoreScan::ReconstructPredicateWithNonCastedFields(
    const std::shared_ptr<Predicate>& predicate,
    const std::shared_ptr<SimpleStatsEvolution>& evolution) {
    const auto& id_to_data_fields = evolution->GetFieldIdToDataField();
    const auto& name_to_table_fields = evolution->GetFieldNameToTableField();

    std::set<std::string> field_names_in_predicate;
    PAIMON_RETURN_NOT_OK(PredicateUtils::GetAllNames(predicate, &field_names_in_predicate));
    std::set<std::string> excluded_field_names;
    for (const auto& field_name : field_names_in_predicate) {
        auto table_iter = name_to_table_fields.find(field_name);
        if (table_iter == name_to_table_fields.end()) {
            return Status::Invalid(
                fmt::format("field {} in predicate is not included in table schema", field_name));
        }
        auto data_iter = id_to_data_fields.find(table_iter->second.Id());
        if (data_iter == id_to_data_fields.end()) {
            continue;
        }
        // Exclude fields requiring casting to avoid false negatives in stats filtering.
        if (!data_iter->second.second.Type()->Equals(table_iter->second.Type())) {
            excluded_field_names.insert(field_name);
        }
    }
    return PredicateUtils::ExcludePredicateWithFields(predicate, excluded_field_names);
}

Result<bool> FileStoreScan::TestFileIndex(const std::shared_ptr<Predicate>& predicate,
                                          const std::shared_ptr<DataFileMeta>& meta,
                                          const std::shared_ptr<SimpleStatsEvolution>& evolution,
                                          const std::shared_ptr<TableSchema>& data_schema) const {
    if (!core_options_.FileIndexReadEnabled() || meta->embedded_index == nullptr) {
        return true;
    }

    std::shared_ptr<Predicate> data_predicate = predicate;
    if (data_schema->Id() != table_schema_->Id()) {
        PAIMON_ASSIGN_OR_RAISE(std::optional<std::shared_ptr<Predicate>> reconstructed_predicate,
                               FieldMappingBuilder::ReconstructPredicateWithDataFields(
                                   predicate, evolution->GetFieldNameToTableField(),
                                   evolution->GetFieldIdToDataField()));
        if (!reconstructed_predicate) {
            return true;
        }
        data_predicate = reconstructed_predicate.value();
    }
    assert(data_predicate);
    std::shared_ptr<arrow::Schema> data_arrow_schema =
        DataField::ConvertDataFieldsToArrowSchema(data_schema->Fields());
    auto field_name_mapping =
        FieldMappingBuilder::CreateFieldNameMapping(table_schema_->Fields(), data_schema->Fields());
    std::map<std::string, std::string> file_index_options;
    PAIMON_ASSIGN_OR_RAISE(file_index_options, FileIndexOptions::RewriteFieldNames(
                                                   core_options_.ToMap(), field_name_mapping));
    PAIMON_ASSIGN_OR_RAISE(
        std::unique_ptr<FileIndexEvaluator> evaluator,
        FileIndexEvaluator::Create(data_arrow_schema, file_index_options, /*path_factory=*/nullptr,
                                   meta, /*file_system=*/nullptr, /*cache=*/nullptr, pool_));
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<FileIndexResult> index_result,
                           evaluator->Evaluate(data_predicate));
    return index_result->IsRemain();
}

std::vector<ManifestEntry> FileStoreScan::RawPlan::Files(const FileKind& kind) {
    std::vector<ManifestEntry> entries = Files();
    std::vector<ManifestEntry> filtered_entries;
    filtered_entries.reserve(entries.size());
    for (auto& entry : entries) {
        if (entry.Kind() == kind) {
            filtered_entries.emplace_back(std::move(entry));
        }
    }
    return filtered_entries;
}

FileStoreScan::RawPlan::GroupFiles FileStoreScan::RawPlan::GroupByPartFiles(
    std::vector<ManifestEntry>&& files) {
    LinkedHashMap<BinaryRow, LinkedHashMap<int32_t, std::vector<ManifestEntry>>> group_by;
    for (auto& entry : files) {
        auto& bucket_map = group_by[entry.Partition()];
        auto& file_list = bucket_map[entry.Bucket()];
        file_list.emplace_back(std::move(entry));
    }
    return group_by;
}

Result<std::vector<PartitionEntry>> FileStoreScan::ReadPartitionEntries() const {
    if (planning_control_) {
        return Status::NotImplemented("controlled planning applies only to CreatePlan");
    }
    std::optional<Snapshot> snapshot;
    std::vector<ManifestFileMeta> all_manifest_file_metas;
    std::vector<ManifestFileMeta> filtered_manifest_file_metas;
    PAIMON_RETURN_NOT_OK(
        ReadManifests(&snapshot, &all_manifest_file_metas, &filtered_manifest_file_metas));
    std::vector<ManifestEntry> manifest_entries;
    PAIMON_RETURN_NOT_OK(ReadFileEntries(filtered_manifest_file_metas, /*apply_scan_filter=*/true,
                                         &manifest_entries));
    std::unordered_map<BinaryRow, PartitionEntry> partitions;
    PAIMON_RETURN_NOT_OK(PartitionEntry::Merge(manifest_entries, &partitions));

    std::vector<PartitionEntry> partition_entries;
    partition_entries.reserve(partitions.size());
    for (const auto& [_, partition_entry] : partitions) {
        if (partition_entry.FileCount() > 0) {
            partition_entries.push_back(partition_entry);
        }
    }
    return partition_entries;
}

Result<std::shared_ptr<FileStoreScan::RawPlan>> FileStoreScan::CreatePlan() const {
    PAIMON_RETURN_NOT_OK(ValidateControlledScanProfile());
    Duration duration;
    Duration manifest_read_duration;
    metrics_->SetCounter(ScanMetrics::LAST_SNAPSHOT_CACHE_LOAD_DURATION, 0);
    metrics_->SetCounter(ScanMetrics::LAST_SNAPSHOT_CACHE_STORE_DURATION, 0);
    PAIMON_ASSIGN_OR_RAISE(std::optional<Snapshot> snapshot, ReadSnapshot());
    int64_t all_data_files = 0;
    std::vector<ManifestFileMeta> all_manifest_file_metas;
    std::vector<ManifestFileMeta> filtered_manifest_file_metas;

    std::vector<ManifestEntry> manifest_entries;
    std::optional<int32_t> cache_bucket = bucket_filter_;
    if (!cache_bucket && bucket_selector_) {
        cache_bucket = bucket_selector_->Bucket(core_options_.GetBucket());
    }
    const bool use_snapshot_live_manifest_cache =
        snapshot.has_value() && scan_mode_ == ScanMode::ALL &&
        core_options_.GetScanManifestEntryCacheMaxSnapshots() > 0 &&
        core_options_.GetCache() != nullptr && !table_path_.empty() &&
        !row_range_index_.has_value() && cache_bucket.has_value();
    uint64_t lazy_decode_scanned_rows = 0;
    bool snapshot_cache_hit = false;
    if (use_snapshot_live_manifest_cache) {
        PAIMON_ASSIGN_OR_RAISE(
            lazy_decode_scanned_rows,
            ReadManifestEntriesWithCache(snapshot.value(), cache_bucket.value(),
                                         &all_manifest_file_metas, &filtered_manifest_file_metas,
                                         &manifest_entries, &snapshot_cache_hit, &all_data_files));
    } else {
        PAIMON_RETURN_NOT_OK(
            ReadManifestLists(snapshot, &all_manifest_file_metas, &filtered_manifest_file_metas));
        all_data_files =
            std::accumulate(all_manifest_file_metas.begin(), all_manifest_file_metas.end(),
                            int64_t{0}, [](int64_t sum, const ManifestFileMeta& meta) {
                                return sum + meta.NumAddedFiles() - meta.NumDeletedFiles();
                            });
        lazy_decode_scanned_rows = std::accumulate(
            filtered_manifest_file_metas.begin(), filtered_manifest_file_metas.end(), uint64_t{0},
            [](uint64_t sum, const ManifestFileMeta& meta) {
                return sum + static_cast<uint64_t>(meta.NumAddedFiles() + meta.NumDeletedFiles());
            });
        PAIMON_RETURN_NOT_OK(ReadManifestEntries(filtered_manifest_file_metas, &manifest_entries));
    }
    const uint64_t lazy_decode_materialized_rows = manifest_entries.size();
    const uint64_t manifest_read_duration_ms = manifest_read_duration.Get();
    PAIMON_ASSIGN_OR_RAISE(manifest_entries,
                           PostFilterManifestEntries(std::move(manifest_entries)));

    if (WholeBucketFilterEnabled()) {
        // We group files by bucket here, and filter them by the whole bucket filter.
        // Why do this: because in primary key table, we can't just filter the value
        // by the stat in files (see `PrimaryKeyFileStoreTable.nonPartitionFilterConsumer`),
        // but we can do this by filter the whole bucket files
        // we use LinkedHashMap to avoid disorder
        LinkedHashMap<std::pair<BinaryRow, int32_t>, std::vector<ManifestEntry>> grouped_entries;
        for (auto& entry : manifest_entries) {
            auto key = std::make_pair(entry.Partition(), entry.Bucket());
            grouped_entries[key].push_back(std::move(entry));
        }
        manifest_entries.clear();
        for (const auto& [_, entries] : grouped_entries) {
            auto tmp_entries = entries;
            PAIMON_ASSIGN_OR_RAISE(std::vector<ManifestEntry> filtered_bucket_entries,
                                   FilterWholeBucketByStats(std::move(tmp_entries)));
            for (auto& entry : filtered_bucket_entries) {
                manifest_entries.emplace_back(std::move(entry));
            }
        }
    }
    if (drop_stats_) {
        for (ManifestEntry& entry : manifest_entries) {
            entry = entry.CopyWithoutStats();
        }
    }
    const uint64_t scan_duration_ms = duration.Get();
    metrics_->SetCounter(ScanMetrics::LAST_SCAN_DURATION, scan_duration_ms);
    metrics_->ObserveHistogram(ScanMetrics::SCAN_DURATION, static_cast<double>(scan_duration_ms));
    metrics_->SetCounter(ScanMetrics::LAST_SCANNED_SNAPSHOT_ID,
                         snapshot.has_value() ? snapshot.value().Id() : int64_t{0});
    metrics_->SetCounter(ScanMetrics::LAST_SCANNED_MANIFESTS,
                         static_cast<int64_t>(filtered_manifest_file_metas.size()));
    metrics_->SetCounter(
        ScanMetrics::LAST_SCAN_SKIPPED_TABLE_FILES,
        std::max(int64_t{0}, all_data_files - static_cast<int64_t>(manifest_entries.size())));
    metrics_->SetCounter(ScanMetrics::LAST_SCAN_RESULTED_TABLE_FILES, manifest_entries.size());
    metrics_->SetCounter(ScanMetrics::LAST_MANIFEST_READ_DURATION, manifest_read_duration_ms);
    metrics_->ObserveHistogram(ScanMetrics::MANIFEST_READ_DURATION,
                               static_cast<double>(manifest_read_duration_ms));
    metrics_->SetCounter(ScanMetrics::LAST_SNAPSHOT_CACHE_ENABLED,
                         use_snapshot_live_manifest_cache ? 1 : 0);
    metrics_->SetCounter(ScanMetrics::LAST_SNAPSHOT_CACHE_HIT, snapshot_cache_hit ? 1 : 0);
    Result<uint64_t> cache_hits = metrics_->GetCounter(ScanMetrics::SNAPSHOT_CACHE_HITS);
    Result<uint64_t> cache_misses = metrics_->GetCounter(ScanMetrics::SNAPSHOT_CACHE_MISSES);
    metrics_->SetCounter(ScanMetrics::SNAPSHOT_CACHE_HITS,
                         (cache_hits.ok() ? cache_hits.value() : 0) + (snapshot_cache_hit ? 1 : 0));
    metrics_->SetCounter(ScanMetrics::SNAPSHOT_CACHE_MISSES,
                         (cache_misses.ok() ? cache_misses.value() : 0) +
                             (use_snapshot_live_manifest_cache && !snapshot_cache_hit ? 1 : 0));
    metrics_->SetCounter(ScanMetrics::LAST_LAZY_DECODE_SCANNED_ROWS, lazy_decode_scanned_rows);
    metrics_->SetCounter(ScanMetrics::LAST_LAZY_DECODE_MATERIALIZED_ROWS,
                         lazy_decode_materialized_rows);
    return std::make_shared<FileStoreScan::RawPlan>(scan_mode_, snapshot,
                                                    std::move(manifest_entries));
}

Result<std::optional<Snapshot>> FileStoreScan::ReadSnapshot() const {
    if (specified_snapshot_) {
        return specified_snapshot_;
    }
    return snapshot_manager_->LatestSnapshot();
}

Status FileStoreScan::ReadManifests(std::optional<Snapshot>* snapshot,
                                    std::vector<ManifestFileMeta>* all_manifests,
                                    std::vector<ManifestFileMeta>* filtered_manifests) const {
    PAIMON_ASSIGN_OR_RAISE(*snapshot, ReadSnapshot());
    return ReadManifestLists(*snapshot, all_manifests, filtered_manifests);
}

Status FileStoreScan::ReadManifestLists(const std::optional<Snapshot>& snapshot,
                                        std::vector<ManifestFileMeta>* all_manifests,
                                        std::vector<ManifestFileMeta>* filtered_manifests) const {
    if (!snapshot) {
        return Status::OK();
    }
    PAIMON_RETURN_NOT_OK(ReadManifestsWithSnapshot(snapshot.value(), all_manifests));
    for (const auto& meta : *all_manifests) {
        PAIMON_ASSIGN_OR_RAISE(bool keep, FilterManifestFileMeta(meta));
        if (keep) {
            filtered_manifests->push_back(meta);
        }
    }
    return Status::OK();
}

Status FileStoreScan::ValidateControlledScanProfile() const {
    if (!planning_control_) {
        return Status::OK();
    }
    if (scan_mode_ != ScanMode::ALL || !table_schema_->PrimaryKeys().empty() ||
        core_options_.DataEvolutionEnabled() || core_options_.DeletionVectorsEnabled() ||
        core_options_.GetCache() || core_options_.GetManifestFormat()->Identifier() != "avro" ||
        row_range_index_) {
        return Status::NotImplemented(
            "controlled planning requires an uncached append-only Avro full snapshot "
            "without row ranges");
    }
    return Status::OK();
}

Status FileStoreScan::ReadManifestsWithSnapshot(const Snapshot& snapshot,
                                                std::vector<ManifestFileMeta>* manifests) const {
    switch (scan_mode_) {
        case ScanMode::ALL: {
            // The base and the delta manifest list are two independent files and neither read
            // depends on the other, so issue both together instead of paying the two metadata
            // round trips one after the other. The result keeps the base-then-delta order that
            // ReadDataManifests produced.
            auto read_list = [this, &snapshot](bool base) -> Result<std::vector<ManifestFileMeta>> {
                std::vector<ManifestFileMeta> metas;
                auto* row_limit =
                    planning_control_ ? &planning_control_->manifest_list_rows : nullptr;
                PAIMON_RETURN_NOT_OK(
                    base ? manifest_list_->ReadBaseManifests(snapshot, &metas, row_limit)
                         : manifest_list_->ReadDeltaManifests(snapshot, &metas, row_limit));
                return metas;
            };
            std::vector<std::future<Result<std::vector<ManifestFileMeta>>>> futures;
            ScopeGuard drain([&futures] {
                for (auto& future : futures) {
                    if (future.valid()) {
                        future.wait();
                    }
                }
            });
            futures.reserve(2);
            futures.push_back(
                Via(executor_.get(), [read_list]() { return read_list(/*base=*/true); }));
            futures.push_back(
                Via(executor_.get(), [read_list]() { return read_list(/*base=*/false); }));
            for (auto& metas : CollectAll(futures)) {
                if (!metas.ok()) {
                    const auto& status = metas.status();
                    return planning_control_ && status.IsCapacityError()
                               ? status.WithMessage("manifest list: ", status.message())
                               : status;
                }
                for (auto& meta : metas.value()) {
                    manifests->emplace_back(std::move(meta));
                }
            }
            return Status::OK();
        }
        case ScanMode::DELTA:
            return manifest_list_->ReadDeltaManifests(snapshot, manifests);
        case ScanMode::CHANGELOG:
            return manifest_list_->ReadChangelogManifests(snapshot, manifests);
        default:
            return Status::NotImplemented("Unknown scan mode ",
                                          std::to_string(static_cast<int32_t>(scan_mode_)));
    }
}

Status FileStoreScan::ReadFileEntries(const std::vector<ManifestFileMeta>& manifest_metas,
                                      bool apply_scan_filter,
                                      std::vector<ManifestEntry>* manifest_entries) const {
    std::vector<std::future<Result<std::vector<ManifestEntry>>>> futures;
    ScopeGuard drain([&futures] {
        for (auto& future : futures) {
            if (future.valid()) {
                future.wait();
            }
        }
    });
    futures.reserve(manifest_metas.size());
    for (const auto& meta : manifest_metas) {
        auto read_meta_task = [this, meta,
                               apply_scan_filter]() -> Result<std::vector<ManifestEntry>> {
            std::vector<ManifestEntry> tmp_entries;
            auto* row_limit = planning_control_ ? &planning_control_->manifest_entry_rows : nullptr;
            if (apply_scan_filter) {
                PAIMON_RETURN_NOT_OK(ReadManifestFileMeta(meta, &tmp_entries, row_limit));
            } else {
                PAIMON_RETURN_NOT_OK(manifest_file_->Read(
                    meta.FileName(), /*filter=*/nullptr, meta.FileSize(), &tmp_entries, row_limit));
            }
            return tmp_entries;
        };
        futures.push_back(Via(executor_.get(), read_meta_task));
    }

    // sequential execute
    auto unfiltered_entries = CollectAll(futures);
    for (auto& entry_list : unfiltered_entries) {
        if (!entry_list.ok()) {
            const auto& status = entry_list.status();
            return planning_control_ && status.IsCapacityError()
                       ? status.WithMessage("manifest entries: ", status.message())
                       : status;
        }
        manifest_entries->reserve(manifest_entries->size() + entry_list.value().size());
        for (auto& entry : entry_list.value()) {
            manifest_entries->emplace_back(std::move(entry));
        }
    }
    return Status::OK();
}

Status FileStoreScan::ReadManifestEntries(const std::vector<ManifestFileMeta>& manifest_metas,
                                          std::vector<ManifestEntry>* manifest_entries) const {
    if (scan_mode_ == ScanMode::ALL) {
        return ReadAndMergeFileEntries(manifest_metas, manifest_entries);
    }
    return ReadAndNoMergeFileEntries(manifest_metas, manifest_entries);
}

// Cache merged live manifest entries for one bucket before applying scan filters. Each cache value
// keeps bounded snapshot results for a table/branch/bucket. Inferred entries also include other
// bucket counts, with the current count and schema in the cache key. Exact hits
// can be returned directly; cache misses rebuild the target snapshot bucket from the target
// snapshot's data manifests.
Result<uint64_t> FileStoreScan::ReadManifestEntriesWithCache(
    const Snapshot& snapshot, int32_t bucket, std::vector<ManifestFileMeta>* all_manifest_metas,
    std::vector<ManifestFileMeta>* filtered_manifest_metas,
    std::vector<ManifestEntry>* manifest_entries, bool* cache_hit, int64_t* all_data_files) const {
    Duration cache_load_duration;
    const int32_t max_snapshots = core_options_.GetScanManifestEntryCacheMaxSnapshots();
    SnapshotLiveManifestEntries cached_entries(max_snapshots);
    bool predicate_failed = false;
    auto row_filter = CreateManifestEntryRowFilter(&predicate_failed);
    bool partition_filtered = false;
    uint64_t candidate_entries = 0;
    *cache_hit = false;
    Result<std::shared_ptr<CacheValue>> value = core_options_.GetCache()->Get(
        CreateSnapshotLiveManifestEntriesCacheKey(bucket),
        [](const std::shared_ptr<CacheKey>&) -> Result<std::shared_ptr<CacheValue>> {
            return std::shared_ptr<CacheValue>();
        });
    auto segment = value.ok() ? CacheValue::Get<const MemorySegment>(value.value()) : nullptr;
    if (segment) {
        Result<std::optional<SnapshotLiveManifestEntries::Selection>> selected =
            SnapshotLiveManifestEntries::ReadSnapshot(*segment, snapshot.Id(), max_snapshots,
                                                      row_filter, pool_);
        if (predicate_failed) {
            return selected.status();
        }
        if (selected.ok() && selected.value()) {
            *cache_hit = true;
            *all_data_files = selected.value()->total_data_files;
            partition_filtered = static_cast<bool>(row_filter);
            candidate_entries = selected.value()->candidate_entries;
            *manifest_entries = std::move(selected.value()->entries);
        } else if (selected.ok()) {
            // Reuse the same cache value to retain complete historical snapshots on a miss.
            // Query-filtered entries must never be written back into the cache.
            Result<SnapshotLiveManifestEntries> deserialized =
                SnapshotLiveManifestEntries::Deserialize(*segment, max_snapshots, pool_);
            if (deserialized.ok()) {
                cached_entries = std::move(deserialized.value());
            }
        }
    }
    const uint64_t cache_load_duration_ms = cache_load_duration.Get();
    metrics_->SetCounter(ScanMetrics::LAST_SNAPSHOT_CACHE_LOAD_DURATION, cache_load_duration_ms);
    metrics_->ObserveHistogram(ScanMetrics::SNAPSHOT_CACHE_LOAD_DURATION,
                               static_cast<double>(cache_load_duration_ms));
    if (!*cache_hit) {
        // The selected snapshot is unchanged. Exact hits skip both lists and their decoding.
        PAIMON_RETURN_NOT_OK(
            ReadManifestLists(snapshot, all_manifest_metas, filtered_manifest_metas));
        *all_data_files =
            std::accumulate(all_manifest_metas->begin(), all_manifest_metas->end(), int64_t{0},
                            [](int64_t sum, const ManifestFileMeta& meta) {
                                return sum + meta.NumAddedFiles() - meta.NumDeletedFiles();
                            });
        std::vector<ManifestFileMeta> bucket_manifest_metas;
        for (const auto& meta : *all_manifest_metas) {
            if ((!bucket_filter_ && bucket_selector_) || MayContainBucket(meta, bucket)) {
                bucket_manifest_metas.push_back(meta);
            }
        }
        PAIMON_RETURN_NOT_OK(
            ReadAndMergeBucketFileEntries(bucket_manifest_metas, bucket, manifest_entries));
        candidate_entries = manifest_entries->size();
        std::vector<ManifestEntry> cache_entries = *manifest_entries;
        cached_entries.Put(snapshot.Id(), std::move(cache_entries), *all_data_files);
        Duration cache_store_duration;
        PAIMON_RETURN_NOT_OK(StoreSnapshotLiveManifestEntries(bucket, cached_entries));
        const uint64_t cache_store_duration_ms = cache_store_duration.Get();
        metrics_->SetCounter(ScanMetrics::LAST_SNAPSHOT_CACHE_STORE_DURATION,
                             cache_store_duration_ms);
        metrics_->ObserveHistogram(ScanMetrics::SNAPSHOT_CACHE_STORE_DURATION,
                                   static_cast<double>(cache_store_duration_ms));
    }
    std::vector<ManifestEntry> filtered_entries;
    filtered_entries.reserve(manifest_entries->size());
    for (auto& entry : *manifest_entries) {
        PAIMON_ASSIGN_OR_RAISE(bool keep, partition_filtered
                                              ? FilterNonPartitionManifestEntry(entry)
                                              : FilterManifestEntry(entry));
        if (keep) {
            filtered_entries.emplace_back(std::move(entry));
        }
    }
    *manifest_entries = std::move(filtered_entries);
    return candidate_entries;
}

std::shared_ptr<CacheKey> FileStoreScan::CreateSnapshotLiveManifestEntriesCacheKey(
    int32_t bucket) const {
    if (!bucket_filter_ && bucket_selector_) {
        return SnapshotLiveManifestEntriesCacheKey::ForInferred(
            table_path_, BranchManager::NormalizeBranch(core_options_.GetBranch()), bucket,
            core_options_.GetBucket(), table_schema_->Id());
    }
    return SnapshotLiveManifestEntriesCacheKey::ForExplicit(
        table_path_, BranchManager::NormalizeBranch(core_options_.GetBranch()), bucket);
}

Status FileStoreScan::StoreSnapshotLiveManifestEntries(
    int32_t bucket, const SnapshotLiveManifestEntries& entries) const {
    Result<std::shared_ptr<Bytes>> bytes_result = entries.Serialize(pool_);
    if (!bytes_result.ok()) {
        return Status::OK();
    }
    auto cache_value = std::make_shared<MemorySegmentCacheValue>(
        MemorySegment::Wrap(bytes_result.value()), CacheCallback());
    Status status = core_options_.GetCache()->Put(CreateSnapshotLiveManifestEntriesCacheKey(bucket),
                                                  cache_value);
    return status.ok() ? status : Status::OK();
}

Status FileStoreScan::ReadAndMergeBucketFileEntries(
    const std::vector<ManifestFileMeta>& manifest_metas, int32_t bucket,
    std::vector<ManifestEntry>* merged_entries) const {
    const bool inferred_bucket = !bucket_filter_ && bucket_selector_ != nullptr;
    if (core_options_.ScanManifestEntryLazyDecodeEnabled()) {
        std::vector<std::future<Result<std::vector<ManifestEntry>>>> futures;
        ScopeGuard drain([&futures] {
            for (auto& future : futures) {
                if (future.valid()) {
                    future.wait();
                }
            }
        });
        futures.reserve(manifest_metas.size());
        for (const auto& meta : manifest_metas) {
            auto read_meta_task = [this, meta, bucket,
                                   inferred_bucket]() -> Result<std::vector<ManifestEntry>> {
                std::vector<ManifestEntry> bucket_entries;
                if (meta.MinBucket() && meta.MaxBucket() && meta.MinBucket().value() == bucket &&
                    meta.MaxBucket().value() == bucket) {
                    // Every entry belongs to this bucket; a projection pass cannot prune rows.
                    PAIMON_RETURN_NOT_OK(manifest_file_->Read(meta.FileName(), /*filter=*/nullptr,
                                                              meta.FileSize(), &bucket_entries));
                } else if (inferred_bucket) {
                    PAIMON_RETURN_NOT_OK(manifest_file_->ReadBucketEntries(
                        meta.FileName(), bucket, core_options_.GetBucket(), meta.FileSize(),
                        &bucket_entries));
                } else {
                    PAIMON_RETURN_NOT_OK(manifest_file_->ReadBucketEntries(
                        meta.FileName(), bucket, std::nullopt, meta.FileSize(), &bucket_entries));
                }
                return bucket_entries;
            };
            futures.push_back(Via(executor_.get(), read_meta_task));
        }

        std::vector<ManifestEntry> bucket_entries;
        std::vector<Result<std::vector<ManifestEntry>>> entry_lists = CollectAll(futures);
        for (auto& entry_list : entry_lists) {
            if (!entry_list.ok()) {
                return entry_list.status();
            }
            bucket_entries.reserve(bucket_entries.size() + entry_list.value().size());
            for (auto& entry : entry_list.value()) {
                bucket_entries.emplace_back(std::move(entry));
            }
        }
        return MergeLiveEntries(bucket_entries, merged_entries);
    }

    std::vector<ManifestEntry> unmerged_entries;
    std::vector<ManifestEntry> entries;
    PAIMON_RETURN_NOT_OK(ReadFileEntries(manifest_metas, /*apply_scan_filter=*/false, &entries));
    unmerged_entries.reserve(entries.size());
    for (auto& entry : entries) {
        if (entry.Bucket() == bucket ||
            (inferred_bucket && entry.TotalBuckets() != core_options_.GetBucket())) {
            unmerged_entries.emplace_back(std::move(entry));
        }
    }
    return MergeLiveEntries(unmerged_entries, merged_entries);
}

Status FileStoreScan::MergeLiveEntries(const std::vector<ManifestEntry>& unmerged_entries,
                                       std::vector<ManifestEntry>* live_entries) {
    std::unordered_set<FileEntry::Identifier> deleted_entries;
    for (const auto& entry : unmerged_entries) {
        if (entry.Kind() == FileKind::Delete()) {
            deleted_entries.insert(entry.CreateIdentifier());
        }
    }
    for (const auto& entry : unmerged_entries) {
        if (entry.Kind() == FileKind::Add() &&
            deleted_entries.find(entry.CreateIdentifier()) == deleted_entries.end()) {
            live_entries->push_back(entry);
        }
    }
    return Status::OK();
}

Status FileStoreScan::ReadAndMergeFileEntries(const std::vector<ManifestFileMeta>& manifest_metas,
                                              std::vector<ManifestEntry>* merged_entries) const {
    std::vector<ManifestEntry> unmerged_entries;
    PAIMON_RETURN_NOT_OK(
        ReadFileEntries(manifest_metas, /*apply_scan_filter=*/true, &unmerged_entries));
    return MergeLiveEntries(unmerged_entries, merged_entries);
}

Status FileStoreScan::ReadAndNoMergeFileEntries(
    const std::vector<ManifestFileMeta>& manifest_metas,
    std::vector<ManifestEntry>* manifest_entries) const {
    return ReadFileEntries(manifest_metas, /*apply_scan_filter=*/true, manifest_entries);
}

bool FileStoreScan::MayContainBucket(const ManifestFileMeta& manifest, int32_t bucket) const {
    const std::optional<int32_t>& min_bucket = manifest.MinBucket();
    const std::optional<int32_t>& max_bucket = manifest.MaxBucket();
    if (min_bucket && max_bucket) {
        return bucket >= min_bucket.value() && bucket <= max_bucket.value();
    }
    return true;
}

Result<bool> FileStoreScan::FilterManifestFileMeta(const ManifestFileMeta& manifest) const {
    // filter by min max bucket
    std::optional<int32_t> min_bucket = manifest.MinBucket();
    std::optional<int32_t> max_bucket = manifest.MaxBucket();
    if (min_bucket && max_bucket) {
        if (only_read_real_buckets_ && max_bucket.value() < 0) {
            return false;
        }
        if (bucket_filter_ && (bucket_filter_.value() < min_bucket.value() ||
                               bucket_filter_.value() > max_bucket.value())) {
            return false;
        }
    }
    // filter by partition filter

    if (partition_filter_) {
        SimpleStats stats = manifest.PartitionStats();
        PAIMON_ASSIGN_OR_RAISE(
            bool saved, partition_filter_->Test(
                            partition_schema_,
                            /*row_count=*/manifest.NumAddedFiles() + manifest.NumDeletedFiles(),
                            stats.MinValues(), stats.MaxValues(), stats.NullCounts()));
        if (!saved) {
            return false;
        }
    }
    return FilterManifestByRowRanges(manifest);
}

bool FileStoreScan::FilterManifestByRowRanges(const ManifestFileMeta& manifest) const {
    if (!row_range_index_) {
        return true;
    }
    std::optional<int64_t> min = manifest.MinRowId();
    std::optional<int64_t> max = manifest.MaxRowId();
    if (!min || !max) {
        return true;
    }
    return row_range_index_->Intersects(min.value(), max.value());
}

Status FileStoreScan::ReadManifestFileMeta(const ManifestFileMeta& manifest,
                                           std::vector<ManifestEntry>* entries,
                                           ManifestRowLimit* row_limit) const {
    const RowRangeIndex* row_ranges = nullptr;
    if (row_range_index_ && core_options_.DataEvolutionEnabled() &&
        core_options_.ScanManifestEntryLazyDecodeEnabled()) {
        row_ranges = &row_range_index_.value();
    }
    auto row_filter = CreateManifestEntryRowFilter(/*predicate_failed=*/nullptr);
    return manifest_file_->ReadSelectedEntries(
        manifest.FileName(), manifest.FileSize(), row_ranges, row_filter,
        [this, partition_filtered =
                   static_cast<bool>(row_filter)](const ManifestEntry& entry) -> Result<bool> {
            return partition_filtered ? FilterNonPartitionManifestEntry(entry)
                                      : FilterManifestEntry(entry);
        },
        entries, row_limit);
}

std::function<Result<bool>(const InternalRow&)> FileStoreScan::CreateManifestEntryRowFilter(
    bool* predicate_failed) const {
    if (!partition_filter_ || !core_options_.ScanManifestEntryLazyDecodeEnabled()) {
        return nullptr;
    }
    return [this, predicate_failed](const InternalRow& row) -> Result<bool> {
        PAIMON_ASSIGN_OR_RAISE(BinaryRow partition, ManifestEntrySerializer::GetPartitionView(row));
        Result<bool> result = partition_filter_->Test(partition_schema_, partition);
        if (!result.ok() && predicate_failed) {
            *predicate_failed = true;
        }
        return result;
    };
}

Result<bool> FileStoreScan::FilterManifestEntry(const ManifestEntry& entry) const {
    if (partition_filter_) {
        PAIMON_ASSIGN_OR_RAISE(bool res,
                               partition_filter_->Test(partition_schema_, entry.Partition()));
        if (!res) {
            return false;
        }
    }
    return FilterNonPartitionManifestEntry(entry);
}

Result<bool> FileStoreScan::FilterNonPartitionManifestEntry(const ManifestEntry& entry) const {
    if (only_read_real_buckets_ && entry.Bucket() < 0) {
        return false;
    }
    if (bucket_filter_ != std::nullopt && entry.Bucket() != bucket_filter_.value()) {
        return false;
    }
    if (bucket_selector_ && entry.TotalBuckets() > 0 &&
        entry.Bucket() != bucket_selector_->Bucket(entry.TotalBuckets())) {
        return false;
    }
    if (level_filter_ != nullptr && !level_filter_(entry.Level())) {
        return false;
    }
    return FilterByStats(entry);
}

Status FileStoreScan::SplitAndSetFilter(const std::vector<std::string>& partition_keys,
                                        const std::shared_ptr<arrow::Schema>& arrow_schema,
                                        const std::shared_ptr<ScanFilter>& scan_filters) {
    if (PredicateUtils::ContainsFullTextMatch(scan_filters->GetPredicate())) {
        return Status::NotImplemented("FullTextMatch predicate execution is not implemented yet");
    }
    if (scan_filters->GetPredicate()) {
        // Virtual row-tracking values are completed during reading, not stored in manifest stats.
        // Drop entire conjuncts that depend on them, including OR branches, to avoid false
        // negatives.
        std::set<std::string> virtual_fields;
        for (const auto& field : {SpecialFields::RowId(), SpecialFields::SequenceNumber()}) {
            if (arrow_schema->GetFieldIndex(field.Name()) < 0) {
                virtual_fields.insert(field.Name());
            }
        }
        PAIMON_ASSIGN_OR_RAISE(
            has_virtual_field_filter_,
            PredicateUtils::ContainAnyField(scan_filters->GetPredicate(), virtual_fields));
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<Predicate> stats_predicate,
                               PredicateUtils::ExcludePredicateWithFields(
                                   scan_filters->GetPredicate(), virtual_fields));
        PAIMON_ASSIGN_OR_RAISE(
            std::unique_ptr<FieldMappingBuilder> mapping_builder,
            FieldMappingBuilder::Create(arrow_schema, partition_keys, stats_predicate));
        PAIMON_ASSIGN_OR_RAISE(std::vector<DataField> data_fields,
                               DataField::ConvertArrowSchemaToDataFields(arrow_schema));
        auto converted_fields = BlobUtils::ConvertBlobInlineDataFields(
            data_fields, core_options_.GetBlobInlineFields());
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<FieldMapping> mapping,
                               mapping_builder->CreateFieldMapping(converted_fields));
        if (mapping->partition_info != std::nullopt) {
            const auto& partition_info = mapping->partition_info.value();
            partition_schema_ =
                DataField::ConvertDataFieldsToArrowSchema(partition_info.partition_read_schema);
            if (partition_info.partition_filter) {
                auto predicate_filter =
                    std::dynamic_pointer_cast<PredicateFilter>(partition_info.partition_filter);
                if (!predicate_filter) {
                    return Status::Invalid(
                        "invalid partition predicate, cannot cast to PredicateFilter");
                }
                partition_filter_ = predicate_filter;
            }
        }
        const auto& non_partition_info = mapping->non_partition_info;
        if (non_partition_info.non_partition_filter) {
            auto predicate =
                std::dynamic_pointer_cast<PredicateFilter>(non_partition_info.non_partition_filter);
            if (!predicate) {
                return Status::Invalid(
                    "invalid non partition predicate, cannot cast to PredicateFilter");
            }
            predicates_ = predicate;
        }
    }
    bucket_filter_ = scan_filters->GetBucketFilter();
    const auto& bucket_keys = table_schema_->BucketKeys();
    if (predicates_ && !bucket_filter_ && core_options_.GetBucket() > 0 && !bucket_keys.empty()) {
        std::vector<std::shared_ptr<arrow::DataType>> bucket_key_types;
        bucket_key_types.reserve(bucket_keys.size());
        for (const auto& key : bucket_keys) {
            PAIMON_ASSIGN_OR_RAISE(DataField field, table_schema_->GetField(key));
            bucket_key_types.push_back(field.Type());
        }
        PAIMON_ASSIGN_OR_RAISE(bucket_selector_,
                               BucketSelectConverter::ConvertToSelector(
                                   predicates_, bucket_keys, bucket_key_types,
                                   core_options_.GetBucketFunctionType(), pool_.get()));
    }
    if (!scan_filters->GetPartitionFilters().empty()) {
        PAIMON_ASSIGN_OR_RAISE(
            partition_filter_,
            CreatePartitionPredicate(partition_keys, core_options_.GetPartitionDefaultName(),
                                     arrow_schema, scan_filters->GetPartitionFilters()));
    }
    return Status::OK();
}

Result<std::shared_ptr<PredicateFilter>> FileStoreScan::CreatePartitionPredicate(
    const std::vector<std::string>& partition_keys, const std::string& partition_default_name,
    const std::shared_ptr<arrow::Schema>& arrow_schema,
    const std::vector<std::map<std::string, std::string>>& partition_filters) {
    if (partition_filters.empty()) {
        return std::shared_ptr<PredicateFilter>();
    }
    std::map<std::string, std::pair<int32_t, arrow::Type::type>> partition_keys_to_id_and_type;
    for (size_t i = 0; i < partition_keys.size(); i++) {
        const auto& partition_key = partition_keys[i];
        auto field = arrow_schema->GetFieldByName(partition_key);
        if (field == nullptr) {
            return Status::Invalid(fmt::format("field {} does not exist in schema", partition_key));
        }
        partition_keys_to_id_and_type[partition_key] = {i, field->type()->id()};
    }
    std::vector<std::shared_ptr<Predicate>> or_predicates;
    or_predicates.reserve(partition_filters.size());
    for (const auto& partition_filter : partition_filters) {
        std::vector<std::shared_ptr<Predicate>> and_predicates;
        and_predicates.reserve(partition_filter.size());
        if (partition_filter.empty()) {
            // partition_filter.empty() indicates all partition are included
            // or_predicates have one all_true predicate, just return all true predicate (nullptr)
            return std::shared_ptr<PredicateFilter>();
        }
        for (const auto& [key, value] : partition_filter) {
            auto iter = partition_keys_to_id_and_type.find(key);
            if (iter == partition_keys_to_id_and_type.end()) {
                return Status::Invalid(
                    fmt::format("field {} does not exist in partition keys", key));
            }
            PAIMON_ASSIGN_OR_RAISE(FieldType field_type,
                                   FieldTypeUtils::ConvertToFieldType(iter->second.second));
            // for null partition
            if (value == partition_default_name) {
                auto predicate = PredicateBuilder::IsNull(iter->second.first, key, field_type);
                and_predicates.push_back(predicate);
                continue;
            }
            PAIMON_ASSIGN_OR_RAISE(Literal literal,
                                   LiteralConverter::ConvertLiteralsFromString(field_type, value));
            auto predicate = PredicateBuilder::Equal(iter->second.first, key, field_type, literal);
            and_predicates.push_back(predicate);
        }
        assert(!and_predicates.empty());
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<Predicate> and_predicate,
                               PredicateBuilder::And(and_predicates));
        or_predicates.push_back(and_predicate);
    }
    assert(!or_predicates.empty());
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<Predicate> or_predicate,
                           PredicateBuilder::Or(or_predicates));
    auto predicate_filter = std::dynamic_pointer_cast<PredicateFilter>(or_predicate);
    if (!predicate_filter) {
        return Status::Invalid("invalid partition predicate, cannot cast to predicate filter");
    }
    return predicate_filter;
}

}  // namespace paimon
