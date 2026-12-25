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

#include "paimon/core/operation/file_store_commit_impl.h"

#include <algorithm>
#include <cstddef>
#include <functional>
#include <future>
#include <limits>
#include <list>
#include <optional>
#include <set>
#include <unordered_map>
#include <unordered_set>
#include <utility>

#include "fmt/format.h"
#include "fmt/ranges.h"
#include "paimon/commit_message.h"
#include "paimon/common/data/binary_row.h"
#include "paimon/common/data/blob_utils.h"
#include "paimon/common/executor/future.h"
#include "paimon/common/metrics/metrics_impl.h"
#include "paimon/common/table/special_fields.h"
#include "paimon/common/types/data_field.h"
#include "paimon/common/utils/binary_row_partition_computer.h"
#include "paimon/common/utils/date_time_utils.h"
#include "paimon/common/utils/fields_comparator.h"
#include "paimon/common/utils/path_util.h"
#include "paimon/common/utils/scope_guard.h"
#include "paimon/core/catalog/snapshot_commit.h"
#include "paimon/core/index/hash_index_file.h"
#include "paimon/core/index/index_file_meta.h"
#include "paimon/core/io/compact_increment.h"
#include "paimon/core/io/data_file_meta.h"
#include "paimon/core/io/data_file_path_factory.h"
#include "paimon/core/io/data_increment.h"
#include "paimon/core/manifest/file_entry.h"
#include "paimon/core/manifest/file_kind.h"
#include "paimon/core/manifest/file_source.h"
#include "paimon/core/manifest/index_manifest_file.h"
#include "paimon/core/manifest/manifest_committable.h"
#include "paimon/core/manifest/manifest_entry.h"
#include "paimon/core/manifest/manifest_file.h"
#include "paimon/core/manifest/manifest_file_meta.h"
#include "paimon/core/manifest/manifest_list.h"
#include "paimon/core/manifest/partition_entry.h"
#include "paimon/core/operation/commit/commit_changes_provider.h"
#include "paimon/core/operation/commit/compacted_changelog_path_resolver.h"
#include "paimon/core/operation/commit/conflict_detection.h"
#include "paimon/core/operation/commit/realtime_commit_properties.h"
#include "paimon/core/operation/commit/realtime_deduplicate_commit_changes_provider.h"
#include "paimon/core/operation/commit/realtime_deduplicate_compaction_changes_provider.h"
#include "paimon/core/operation/commit/row_tracking_commit_utils.h"
#include "paimon/core/operation/commit/sequence_snapshot_properties.h"
#include "paimon/core/operation/expire_snapshots.h"
#include "paimon/core/operation/manifest_file_merger.h"
#include "paimon/core/operation/metrics/commit_metrics.h"
#include "paimon/core/operation/metrics/commit_stats.h"
#include "paimon/core/partition/partition_statistics.h"
#include "paimon/core/realtime/realtime_utils.h"
#include "paimon/core/schema/schema_manager.h"
#include "paimon/core/schema/table_schema.h"
#include "paimon/core/table/bucket_mode.h"
#include "paimon/core/table/sink/commit_message_impl.h"
#include "paimon/core/utils/branch_manager.h"
#include "paimon/core/utils/duration.h"
#include "paimon/core/utils/file_store_path_factory.h"
#include "paimon/core/utils/index_file_path_factories.h"
#include "paimon/core/utils/partition_utils.h"
#include "paimon/core/utils/snapshot_manager.h"
#include "paimon/file_store_write.h"
#include "paimon/fs/file_system.h"
#include "paimon/logging.h"
#include "paimon/metrics.h"

namespace paimon {
class Executor;
class MemoryPool;

namespace {

constexpr const char* kCommitStrictModeLastSafeSnapshot = "commit.strict-mode.last-safe-snapshot";
constexpr const char* kSequenceSnapshotOrdering = "sequence.snapshot-ordering";

}  // namespace

Status FileStoreCommitImpl::ValidateCommitOptions(const CoreOptions& options) {
    const auto& raw_options = options.ToMap();
    std::vector<std::string> unsupported_options;

    if (raw_options.find(kCommitStrictModeLastSafeSnapshot) != raw_options.end()) {
        unsupported_options.emplace_back(kCommitStrictModeLastSafeSnapshot);
    }
    if (raw_options.find(kSequenceSnapshotOrdering) != raw_options.end()) {
        unsupported_options.emplace_back(kSequenceSnapshotOrdering);
    }
    if (raw_options.find(Options::PK_CLUSTERING_OVERRIDE) != raw_options.end()) {
        unsupported_options.emplace_back(Options::PK_CLUSTERING_OVERRIDE);
    }

    if (!unsupported_options.empty()) {
        return Status::Invalid(fmt::format(
            "These options are not supported by C++ commit path: {}. "
            "Please use Java commit, or remove these options before creating FileStoreCommit.",
            fmt::join(unsupported_options, ", ")));
    }

    return Status::OK();
}

FileStoreCommitImpl::FileStoreCommitImpl(
    const std::shared_ptr<MemoryPool>& pool, const std::shared_ptr<Executor>& executor,
    const std::shared_ptr<arrow::Schema>& schema, const std::string& root_path,
    const std::string& commit_user, const CoreOptions& options,
    const std::shared_ptr<FileStorePathFactory>& path_factory,
    std::unique_ptr<BinaryRowPartitionComputer> partition_computer,
    const std::shared_ptr<SnapshotManager>& snapshot_manager,
    const std::shared_ptr<SnapshotCommit>& snapshot_commit, bool ignore_empty_commit,
    bool append_commit_check_conflict, const std::shared_ptr<TableSchema>& table_schema,
    FileStoreCommitImpl::SchemaIdLoader schema_id_loader,
    const std::shared_ptr<ManifestFile>& manifest_file,
    const std::shared_ptr<ManifestList>& manifest_list,
    const std::shared_ptr<IndexManifestFile>& index_manifest_file,
    const std::shared_ptr<ExpireSnapshots>& expire_snapshots,
    const std::shared_ptr<SchemaManager>& schema_manager, CommitScanner::ScanSupplier scan_supplier,
    bool require_published_schemas)
    : memory_pool_(pool),
      executor_(executor),
      schema_(schema),
      root_path_(root_path),
      table_name_(PathUtil::GetName(root_path)),
      commit_user_(commit_user),
      options_(options),
      path_factory_(path_factory),
      fs_(options.GetFileSystem()),
      partition_computer_(std::move(partition_computer)),
      snapshot_manager_(snapshot_manager),
      snapshot_commit_(snapshot_commit),
      ignore_empty_commit_(ignore_empty_commit),
      append_commit_check_conflict_(append_commit_check_conflict),
      retry_waiter_(options.GetCommitMinRetryWait(), options.GetCommitMaxRetryWait()),
      num_bucket_(options.GetBucket()),
      bucket_mode_(ResolveBucketMode(options.GetBucket(), table_schema)),
      table_schema_(table_schema),
      schema_id_loader_(std::move(schema_id_loader)),
      require_published_schemas_(require_published_schemas),
      commit_scanner_(std::make_shared<CommitScanner>(
          snapshot_manager, schema_manager, manifest_list, manifest_file, index_manifest_file,
          table_schema, schema, options, executor, pool, partition_computer_.get(),
          std::move(scan_supplier))),
      conflict_detection_(table_schema, options, snapshot_manager_, manifest_list, manifest_file,
                          commit_scanner_, commit_user, table_name_, path_factory),
      manifest_file_(manifest_file),
      manifest_list_(manifest_list),
      index_manifest_file_(index_manifest_file),
      expire_snapshots_(expire_snapshots),
      schema_manager_(schema_manager),
      metrics_(std::make_shared<MetricsImpl>()),
      logger_(Logger::GetLogger("FileStoreCommitImpl")) {}

FileStoreCommitImpl::~FileStoreCommitImpl() = default;

Result<int32_t> FileStoreCommitImpl::Expire() {
    return expire_snapshots_->Expire();
}

Status FileStoreCommitImpl::DropPartition(
    const std::vector<std::map<std::string, std::string>>& partitions, int64_t commit_identifier) {
    if (partitions.empty()) {
        return Status::Invalid("Drop partition failed: partitions list cannot be empty.");
    }
    std::string log_msg = fmt::format("Ready to drop partitions {}", partitions);
    PAIMON_LOG_DEBUG(logger_, "%s", log_msg.c_str());
    PAIMON_ASSIGN_OR_RAISE([[maybe_unused]] int32_t attempt,
                           TryOverwrite(partitions, /*changes=*/{}, /*index_entries=*/{},
                                        commit_identifier, std::nullopt, /*properties=*/{}));
    return Status::OK();
}

Status FileStoreCommitImpl::TruncateTable(int64_t commit_identifier) {
    // An empty partition list means "all partitions", so this overwrites the whole table with
    // no new files, effectively truncating it. Mirrors Java tryOverwritePartition(null, ...).
    PAIMON_ASSIGN_OR_RAISE([[maybe_unused]] int32_t attempt,
                           TryOverwrite(/*partition=*/{}, /*changes=*/{}, /*index_entries=*/{},
                                        commit_identifier, std::nullopt, /*properties=*/{}));
    return Status::OK();
}

Status FileStoreCommitImpl::Abort(
    const std::vector<std::shared_ptr<CommitMessage>>& commit_messages) {
    for (const auto& message : commit_messages) {
        auto* msg = dynamic_cast<CommitMessageImpl*>(message.get());
        if (msg == nullptr) {
            return Status::Invalid("fail to cast commit message to impl");
        }
        PAIMON_ASSIGN_OR_RAISE(
            std::shared_ptr<DataFilePathFactory> data_file_path_factory,
            path_factory_->CreateDataFilePathFactory(msg->Partition(), msg->Bucket()));
        PAIMON_ASSIGN_OR_RAISE(
            std::unique_ptr<IndexPathFactory> index_file_path_factory,
            path_factory_->CreateIndexFileFactory(msg->Partition(), msg->Bucket()));

        const DataIncrement& new_files_increment = msg->GetNewFilesIncrement();
        const CompactIncrement& compact_increment = msg->GetCompactIncrement();

        // Preserve paths reused by metadata-only rewrites.
        std::unordered_set<std::string> retained_paths;
        for (const auto& file : compact_increment.CompactBefore()) {
            for (const auto& path : data_file_path_factory->CollectFiles(file)) {
                retained_paths.insert(path);
            }
        }
        std::vector<std::shared_ptr<DataFileMeta>> data_files_to_delete;
        auto append_data_files =
            [&data_files_to_delete](const std::vector<std::shared_ptr<DataFileMeta>>& files) {
                data_files_to_delete.insert(data_files_to_delete.end(), files.begin(), files.end());
            };
        append_data_files(new_files_increment.NewFiles());
        append_data_files(new_files_increment.ChangelogFiles());
        append_data_files(compact_increment.ChangelogFiles());
        for (const auto& file : data_files_to_delete) {
            // Best-effort cleanup: ignore delete failures, aligning with Java deleteQuietly.
            for (const std::string& path : data_file_path_factory->CollectFiles(file)) {
                [[maybe_unused]] Status status = fs_->Delete(path, /*recursive=*/false);
            }
        }
        for (const auto& file : compact_increment.CompactAfter()) {
            for (const std::string& path : data_file_path_factory->CollectFiles(file)) {
                if (retained_paths.count(path) == 0) {
                    [[maybe_unused]] Status status = fs_->Delete(path, /*recursive=*/false);
                }
            }
        }

        std::vector<std::shared_ptr<IndexFileMeta>> index_files_to_delete;
        auto append_index_files = [&index_files_to_delete](
                                      const std::vector<std::shared_ptr<IndexFileMeta>>& files) {
            index_files_to_delete.insert(index_files_to_delete.end(), files.begin(), files.end());
        };
        append_index_files(new_files_increment.NewIndexFiles());
        append_index_files(compact_increment.NewIndexFiles());
        for (const auto& file : index_files_to_delete) {
            [[maybe_unused]] Status status =
                fs_->Delete(index_file_path_factory->ToPath(file), /*recursive=*/false);
        }
    }
    return Status::OK();
}

Result<std::vector<ManifestEntry>> FileStoreCommitImpl::ReadAddManifestEntries(
    const Snapshot& snapshot) const {
    std::vector<ManifestFileMeta> data_manifests;
    PAIMON_RETURN_NOT_OK(manifest_list_->ReadDataManifests(snapshot, &data_manifests));
    std::vector<ManifestEntry> unmerged_entries;
    for (const auto& meta : data_manifests) {
        std::vector<ManifestEntry> entries;
        PAIMON_RETURN_NOT_OK(manifest_file_->Read(
            meta.FileName(), [](const ManifestEntry&) -> Result<bool> { return true; },
            /*file_size=*/std::nullopt, &entries));
        unmerged_entries.insert(unmerged_entries.end(), std::make_move_iterator(entries.begin()),
                                std::make_move_iterator(entries.end()));
    }
    std::vector<ManifestEntry> merged_entries;
    PAIMON_RETURN_NOT_OK(FileEntry::MergeEntries(unmerged_entries, &merged_entries));
    std::vector<ManifestEntry> add_entries;
    for (auto& entry : merged_entries) {
        if (entry.Kind() == FileKind::Add()) {
            add_entries.push_back(std::move(entry));
        }
    }
    return add_entries;
}

Result<bool> FileStoreCommitImpl::RollbackToAsLatest(int64_t target_snapshot_id) {
    PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<CommitLockScope> lock_scope,
                           snapshot_commit_->AcquireLock());
    PAIMON_ASSIGN_OR_RAISE(std::optional<Snapshot> latest_opt, snapshot_manager_->LatestSnapshot());
    if (!latest_opt) {
        return Status::Invalid("Latest snapshot is null, can not roll back.");
    }
    const Snapshot& latest = latest_opt.value();
    PAIMON_ASSIGN_OR_RAISE(Snapshot target_snapshot,
                           snapshot_manager_->LoadSnapshot(target_snapshot_id));

    PAIMON_ASSIGN_OR_RAISE(std::vector<ManifestEntry> latest_entries,
                           ReadAddManifestEntries(latest));
    PAIMON_ASSIGN_OR_RAISE(std::vector<ManifestEntry> target_entries,
                           ReadAddManifestEntries(target_snapshot));

    std::unordered_set<FileEntry::Identifier> latest_identifiers;
    latest_identifiers.reserve(latest_entries.size());
    for (const auto& entry : latest_entries) {
        latest_identifiers.insert(entry.CreateIdentifier());
    }
    std::unordered_set<FileEntry::Identifier> target_identifiers;
    target_identifiers.reserve(target_entries.size());
    for (const auto& entry : target_entries) {
        target_identifiers.insert(entry.CreateIdentifier());
    }

    std::vector<ManifestEntry> delta_files;
    for (const auto& entry : latest_entries) {
        if (target_identifiers.find(entry.CreateIdentifier()) == target_identifiers.end()) {
            delta_files.emplace_back(
                FileKind::Delete(), entry.Partition(), entry.Bucket(), entry.TotalBuckets(),
                options_.ManifestDeleteFileDropStats() ? entry.File()->CopyWithoutStats()
                                                       : entry.File());
        }
    }
    for (const auto& entry : target_entries) {
        if (latest_identifiers.find(entry.CreateIdentifier()) == latest_identifiers.end()) {
            delta_files.emplace_back(FileKind::Add(), entry.Partition(), entry.Bucket(),
                                     entry.TotalBuckets(), entry.File());
        }
    }

    std::vector<ManifestFileMeta> new_manifests;
    std::pair<std::string, int64_t> base_manifest_list;
    std::pair<std::string, int64_t> delta_manifest_list;
    // Removes the files written below if the rollback stops before sending its snapshot, as when
    // its lock is lost. Once sent, they are kept even if uncertain or refused, matching Java.
    ScopeGuard unsent_cleanup([&]() {
        CleanUpTmpManifests(base_manifest_list.first, delta_manifest_list.first,
                            /*changelog_list_name=*/std::string(), /*old_metas=*/{}, new_manifests,
                            /*old_index_manifest=*/std::nullopt,
                            /*new_index_manifest=*/std::nullopt);
    });
    PAIMON_ASSIGN_OR_RAISE(std::vector<ManifestFileMeta> base_manifests,
                           manifest_file_->Write(latest_entries));
    new_manifests.insert(new_manifests.end(), base_manifests.begin(), base_manifests.end());
    PAIMON_ASSIGN_OR_RAISE(base_manifest_list, manifest_list_->Write(base_manifests));
    PAIMON_ASSIGN_OR_RAISE(std::vector<ManifestFileMeta> delta_manifests,
                           manifest_file_->Write(delta_files));
    new_manifests.insert(new_manifests.end(), delta_manifests.begin(), delta_manifests.end());
    PAIMON_ASSIGN_OR_RAISE(delta_manifest_list, manifest_list_->Write(delta_manifests));

    // For row-tracking tables nextRowId must stay monotonic: a rollback to an older snapshot must
    // not move it backwards, otherwise new appends would reuse row ids already assigned by the
    // snapshots between the target and the previous latest, breaking the global uniqueness of
    // _ROW_ID. Keep the larger of the previous latest and the target nextRowId.
    std::optional<int64_t> next_row_id = std::max(latest.NextRowId(), target_snapshot.NextRowId());
    int64_t delta_record_count =
        ManifestEntry::RecordCountAdd(delta_files) - ManifestEntry::RecordCountDelete(delta_files);
    PAIMON_ASSIGN_OR_RAISE(std::string new_snapshot_uuid, Snapshot::GenerateUuid());
    Snapshot new_snapshot(
        latest.Id() + 1, target_snapshot.SchemaId(), base_manifest_list.first,
        base_manifest_list.second, delta_manifest_list.first, delta_manifest_list.second,
        /*changelog_manifest_list=*/std::nullopt, /*changelog_manifest_list_size=*/std::nullopt,
        target_snapshot.IndexManifest(), commit_user_,
        /*commit_identifier=*/std::numeric_limits<int64_t>::max(),
        Snapshot::CommitKind::Overwrite(), DateTimeUtils::GetCurrentUTCTimeUs() / 1000,
        target_snapshot.TotalRecordCount(), delta_record_count,
        /*changelog_record_count=*/std::nullopt, target_snapshot.Watermark(),
        target_snapshot.Statistics(), target_snapshot.Properties(), next_row_id, new_snapshot_uuid);

    std::unordered_map<BinaryRow, PartitionEntry> partition_entry_map;
    PAIMON_RETURN_NOT_OK(PartitionEntry::Merge(delta_files, &partition_entry_map));
    std::vector<PartitionEntry> delta_statistics;
    delta_statistics.reserve(partition_entry_map.size());
    for (const auto& [_, partition_entry] : partition_entry_map) {
        delta_statistics.push_back(partition_entry);
    }

    Status lock_failure;
    Result<bool> commit_result = CommitSnapshotImpl(latest_opt, new_snapshot, delta_statistics,
                                                    lock_scope.get(), &lock_failure);
    if (!commit_result.ok()) {
        // The snapshot may have been published before the response was lost.
        unsent_cleanup.Release();
        return commit_result.status();
    }
    if (!lock_failure.ok()) {
        // Unlike a commit, a rollback is not retried once its lock is lost.
        return lock_failure.WithMessage(fmt::format(
            "Rollback of table {}{} to snapshot {} failed, the commit lock was lost before "
            "publishing: {}",
            root_path_, CommitTargetSuffix(), target_snapshot_id, lock_failure.message()));
    }
    unsent_cleanup.Release();
    bool success = commit_result.value();
    if (success) {
        PAIMON_LOG_INFO(logger_,
                        "%s table %s%s to snapshot %ld as new snapshot %ld "
                        "by user %s.",
                        snapshot_commit_->IsRequestOnly() ? "Prepared rollback request for"
                                                          : "Successfully rolled back",
                        root_path_.c_str(), CommitTargetSuffix().c_str(), target_snapshot_id,
                        new_snapshot.Id(), commit_user_.c_str());
        last_committed_snapshot_id_ = new_snapshot.Id();
    }
    return success;
}

Result<int32_t> FileStoreCommitImpl::FilterAndCommit(
    const std::map<int64_t, std::vector<std::shared_ptr<CommitMessage>>>&
        commit_identifier_and_messages,
    std::optional<int64_t> watermark) {
    std::vector<std::shared_ptr<ManifestCommittable>> committables;
    for (const auto& [identifier, msgs] : commit_identifier_and_messages) {
        committables.push_back(
            CreateManifestCommittable(identifier, msgs, watermark, /*properties=*/{}));
    }

    std::vector<std::shared_ptr<ManifestCommittable>> sorted_committables = committables;
    std::sort(sorted_committables.begin(), sorted_committables.end(),
              [](const std::shared_ptr<ManifestCommittable>& lhs,
                 const std::shared_ptr<ManifestCommittable>& rhs) {
                  return lhs->Identifier() < rhs->Identifier();
              });

    PAIMON_ASSIGN_OR_RAISE(std::vector<std::shared_ptr<ManifestCommittable>> retry_committables,
                           FilterCommitted(sorted_committables));
    if (!retry_committables.empty()) {
        PAIMON_RETURN_NOT_OK(CheckFilesExistence(retry_committables));
        for (const auto& committable : retry_committables) {
            PAIMON_RETURN_NOT_OK(Commit(committable, /*check_append_files=*/true,
                                        /*retry_on_conflict=*/true,
                                        /*realtime_ranges=*/{}));
        }
    }
    return retry_committables.size();
}

Status FileStoreCommitImpl::CheckFilesExistence(
    const std::vector<std::shared_ptr<ManifestCommittable>>& committables) const {
    std::vector<std::string> all_paths;
    for (const auto& committable : committables) {
        for (const auto& message : committable->FileCommittables()) {
            auto msg = dynamic_cast<CommitMessageImpl*>(message.get());
            if (msg == nullptr) {
                return Status::Invalid("fail to cast commit message to impl");
            }
            PAIMON_ASSIGN_OR_RAISE(
                std::shared_ptr<DataFilePathFactory> data_file_path_factory,
                path_factory_->CreateDataFilePathFactory(msg->Partition(), msg->Bucket()));
            PAIMON_ASSIGN_OR_RAISE(
                std::unique_ptr<IndexPathFactory> index_file_path_factory,
                path_factory_->CreateIndexFileFactory(msg->Partition(), msg->Bucket()));
            auto collect_files = [&all_paths, data_file_path_factory](
                                     const std::vector<std::shared_ptr<DataFileMeta>>& file_metas) {
                for (const auto& file_meta : file_metas) {
                    auto paths = data_file_path_factory->CollectFiles(file_meta);
                    all_paths.insert(all_paths.end(), paths.begin(), paths.end());
                }
            };
            DataIncrement new_files_increment = msg->GetNewFilesIncrement();
            collect_files(new_files_increment.NewFiles());
            collect_files(new_files_increment.ChangelogFiles());
            auto new_data_index_metas = new_files_increment.NewIndexFiles();
            for (const auto& data_index_meta : new_data_index_metas) {
                all_paths.push_back(index_file_path_factory->ToPath(data_index_meta));
            }

            CompactIncrement compact_increment = msg->GetCompactIncrement();
            collect_files(compact_increment.CompactAfter());
            auto new_compact_index_metas = compact_increment.NewIndexFiles();
            for (const auto& compact_index_meta : new_compact_index_metas) {
                all_paths.push_back(index_file_path_factory->ToPath(compact_index_meta));
            }

            // skip compact before files, deleted index files
        }
    }

    // Resolve compacted changelog files to their real file paths
    std::vector<std::string> resolved_paths;
    resolved_paths.reserve(all_paths.size());
    for (const auto& path : all_paths) {
        resolved_paths.push_back(CompactedChangelogPathResolver::Resolve(path));
    }

    // Deduplicate paths as multiple compacted changelog references may resolve to the same
    // physical file
    std::unordered_set<std::string> deduplicated_paths_set;
    deduplicated_paths_set.reserve(resolved_paths.size());
    std::vector<std::string> deduplicated_paths;
    deduplicated_paths.reserve(resolved_paths.size());
    for (const auto& path : resolved_paths) {
        if (deduplicated_paths_set.insert(path).second) {
            deduplicated_paths.push_back(path);
        }
    }

    std::vector<std::future<Result<std::pair<bool, std::string>>>> file_exists_futures;
    for (const auto& path : deduplicated_paths) {
        file_exists_futures.push_back(
            Via(executor_.get(), [this, path]() -> Result<std::pair<bool, std::string>> {
                PAIMON_ASSIGN_OR_RAISE(bool exist, fs_->Exists(path));
                return std::pair(exist, path);
            }));
    }
    int32_t not_exist_files_count = 0;
    std::vector<Result<std::pair<bool, std::string>>> file_exists = CollectAll(file_exists_futures);
    std::vector<std::string> non_exist_files;
    for (auto file_exist : file_exists) {
        if (!file_exist.ok()) {
            return file_exist.status();
        }
        if (!file_exist.value().first) {
            not_exist_files_count++;
            non_exist_files.push_back(file_exist.value().second);
        }
    }

    if (not_exist_files_count > 0) {
        return Status::Invalid(fmt::format(
            "Cannot recover from this checkpoint because some files in the snapshot that need to "
            "be resubmitted have been deleted: {}. The most likely reason is because you are "
            "recovering from a very old savepoint that contains some uncommitted files that have "
            "already been deleted.",
            fmt::join(non_exist_files, ", ")));
    }
    return Status::OK();
}

Result<std::vector<std::shared_ptr<ManifestCommittable>>> FileStoreCommitImpl::FilterCommitted(
    const std::vector<std::shared_ptr<ManifestCommittable>>& committables) {
    // nothing to filter, fast exit
    if (committables.empty()) {
        return committables;
    }

    for (size_t i = 1; i < committables.size(); i++) {
        if (committables[i]->Identifier() <= committables[i - 1]->Identifier()) {
            return Status::Invalid(
                "Committables must be sorted according to identifiers before filtering. This is "
                "unexpected.");
        }
    }
    // TODO(yonghao.fyh): support commit strict mode last safe snapshot
    PAIMON_ASSIGN_OR_RAISE(std::optional<Snapshot> latest_snapshot,
                           snapshot_manager_->LatestSnapshotOfUser(commit_user_));
    if (latest_snapshot) {
        std::vector<std::shared_ptr<ManifestCommittable>> result;
        for (const auto& committable : committables) {
            // if committable is newer than latest snapshot, then it hasn't been committed
            if (committable->Identifier() > latest_snapshot.value().CommitIdentifier()) {
                result.push_back(committable);
            } else {
                // TODO(yonghao.fyh): support callback
            }
        }
        return result;
    } else {
        // if there is no previous snapshots then nothing should be filtered
        return committables;
    }
}

Result<std::optional<Snapshot>> FileStoreCommitImpl::LatestSnapshotOfCommitUserAtOrBefore(
    const std::optional<Snapshot>& latest_snapshot, bool latest_from_catalog) const {
    return snapshot_manager_->LatestSnapshotOfUserAtOrBefore(commit_user_, latest_snapshot,
                                                             latest_from_catalog);
}

Result<std::optional<int64_t>> FileStoreCommitImpl::ResolveRealtimeCommit(
    const SnapshotManager::LatestSnapshotResult& latest, int64_t identifier,
    const std::map<RealtimePartitionBucket, OffsetRange>& realtime_ranges) const {
    const std::optional<Snapshot>& latest_snapshot = latest.snapshot;
    PAIMON_ASSIGN_OR_RAISE(
        std::optional<Snapshot> latest_snapshot_of_user,
        LatestSnapshotOfCommitUserAtOrBefore(latest_snapshot, latest.from_catalog));
    const bool identifier_committed =
        latest_snapshot_of_user && identifier <= latest_snapshot_of_user->CommitIdentifier();
    const std::optional<Snapshot>& offsets_snapshot =
        identifier_committed ? latest_snapshot_of_user : latest_snapshot;
    PAIMON_ASSIGN_OR_RAISE(RealtimeOffsetMap committed_offsets,
                           RealtimeCommitProperties::ReadOffsets(offsets_snapshot, fs_));
    PAIMON_ASSIGN_OR_RAISE(bool ranges_committed, RealtimeCommitProperties::AreRangesCommitted(
                                                      committed_offsets, realtime_ranges));
    if (!identifier_committed) {
        if (ranges_committed) {
            return Status::Invalid(
                "real-time offset ranges were committed by another commit user or identifier");
        }
        return std::optional<int64_t>();
    }
    if (!ranges_committed) {
        return Status::Invalid(
            "real-time commit identifier was committed without the requested offset ranges");
    }
    if (!latest_snapshot) {
        return Status::Invalid("real-time commit ranges are covered without a snapshot");
    }
    return std::optional<int64_t>(latest_snapshot->Id());
}

Status FileStoreCommitImpl::Overwrite(
    const std::map<std::string, std::string>& partition,
    const std::vector<std::shared_ptr<CommitMessage>>& commit_messages, int64_t identifier,
    std::optional<int64_t> watermark) {
    std::shared_ptr<ManifestCommittable> committable =
        CreateManifestCommittable(identifier, commit_messages, watermark, /*properties=*/{});
    PAIMON_LOG_INFO(logger_, "Ready to overwrite to table %s%s, number of commit messages: %zu",
                    table_name_.c_str(), CommitTargetSuffix().c_str(),
                    committable->FileCommittables().size());
    PAIMON_ASSIGN_OR_RAISE(std::string committable_str, committable->ToString());
    std::string partition_str = fmt::format("{}", partition);
    std::string properties_str = fmt::format("{}", committable->Properties());
    PAIMON_LOG_DEBUG(logger_,
                     "Ready to overwrite partitions %s\nManifestCommittable: %s\nProperties: "
                     "%s",
                     partition_str.c_str(), committable_str.c_str(), properties_str.c_str());

    Duration duration;
    int32_t generated_snapshot = 0;
    int32_t attempt = 0;

    std::vector<std::map<std::string, std::string>> partitions;
    if (!partition.empty()) {
        partitions.push_back(partition);
    }

    PAIMON_ASSIGN_OR_RAISE(ManifestEntryChanges changes,
                           CollectChanges(committable->FileCommittables()));
    ManifestEntryChanges report_changes = changes;
    report_changes.append_changelog.clear();
    report_changes.compact_changelog.clear();
    ScopeGuard report_guard([&]() {
        PAIMON_LOG_INFO(logger_, "Finished overwrite to table %s%s, duration %ld ms",
                        table_name_.c_str(), CommitTargetSuffix().c_str(), duration.Get());
        ReportCommit(report_changes, duration.Get(), generated_snapshot, attempt);
    });

    PAIMON_RETURN_NOT_OK(ExecuteOverwrite(partitions, &changes, identifier, watermark, committable,
                                          &generated_snapshot, &attempt));
    return Status::OK();
}

Result<int32_t> FileStoreCommitImpl::FilterAndOverwrite(
    const std::map<std::string, std::string>& partition,
    const std::vector<std::shared_ptr<CommitMessage>>& commit_messages, int64_t identifier,
    std::optional<int64_t> watermark) {
    std::shared_ptr<ManifestCommittable> committable =
        CreateManifestCommittable(identifier, commit_messages, watermark, /*properties=*/{});
    PAIMON_LOG_INFO(logger_, "Ready to overwrite to table %s%s, number of commit messages: %zu",
                    table_name_.c_str(), CommitTargetSuffix().c_str(),
                    committable->FileCommittables().size());
    PAIMON_ASSIGN_OR_RAISE(std::string committable_str, committable->ToString());
    std::string partition_str = fmt::format("{}", partition);
    std::string properties_str = fmt::format("{}", committable->Properties());
    PAIMON_LOG_DEBUG(logger_,
                     "Ready to overwrite partitions %s\nManifestCommittable: %s\nProperties: "
                     "%s",
                     partition_str.c_str(), committable_str.c_str(), properties_str.c_str());

    Duration duration;
    int32_t generated_snapshot = 0;
    int32_t attempt = 0;

    std::vector<std::map<std::string, std::string>> partitions;
    if (!partition.empty()) {
        partitions.push_back(partition);
    }

    std::vector<std::shared_ptr<ManifestCommittable>> committables;
    committables.push_back(committable);
    PAIMON_ASSIGN_OR_RAISE(std::vector<std::shared_ptr<ManifestCommittable>> actual_committables,
                           FilterCommitted(committables));
    if (!actual_committables.empty()) {
        PAIMON_ASSIGN_OR_RAISE(ManifestEntryChanges changes,
                               CollectChanges(actual_committables[0]->FileCommittables()));
        ManifestEntryChanges report_changes = changes;
        report_changes.append_changelog.clear();
        report_changes.compact_changelog.clear();
        ScopeGuard report_guard([&]() {
            PAIMON_LOG_INFO(logger_, "Finished overwrite to table %s%s, duration %ld ms",
                            table_name_.c_str(), CommitTargetSuffix().c_str(), duration.Get());
            ReportCommit(report_changes, duration.Get(), generated_snapshot, attempt);
        });

        PAIMON_RETURN_NOT_OK(ExecuteOverwrite(partitions, &changes, identifier, watermark,
                                              actual_committables[0], &generated_snapshot,
                                              &attempt));
    } else {
        // Align with Java: filtered duplicate is treated as one resolved commit attempt.
        attempt = 1;
        PAIMON_LOG_INFO(logger_, "Finished overwrite to table %s%s, duration %ld ms",
                        table_name_.c_str(), CommitTargetSuffix().c_str(), duration.Get());
    }
    return actual_committables.size();
}

Status FileStoreCommitImpl::ExecuteOverwrite(
    const std::vector<std::map<std::string, std::string>>& partitions,
    ManifestEntryChanges* changes, int64_t identifier, std::optional<int64_t> watermark,
    const std::shared_ptr<ManifestCommittable>& committable, int32_t* generated_snapshot,
    int32_t* attempt) {
    auto baseline_guard = conflict_detection_.UseMessageBaseline(changes->check_from_snapshot);
    PAIMON_RETURN_NOT_OK(ValidateDynamicBucketOverwriteIndexes(*changes));
    if (!changes->append_changelog.empty() || !changes->compact_changelog.empty()) {
        std::string warning =
            "Overwrite mode currently does not commit any changelog.\n"
            "Please make sure that the partition you're overwriting is not being consumed by a "
            "streaming reader.\n"
            "Ignored changelog files are:\n";
        for (const auto& entry : changes->append_changelog) {
            warning += fmt::format("  * {}\n", entry.ToString());
        }
        for (const auto& entry : changes->compact_changelog) {
            warning += fmt::format("  * {}\n", entry.ToString());
        }
        PAIMON_LOG_WARN(logger_, "%s", warning.c_str());
    }

    bool skip_overwrite = false;
    std::vector<std::map<std::string, std::string>> overwrite_partitions = partitions;
    if (!table_schema_->PartitionKeys().empty() && options_.DynamicPartitionOverwrite()) {
        if (changes->append_table_files.empty()) {
            // in dynamic mode, if there is no changes to commit, no data will be deleted
            skip_overwrite = true;
        } else {
            std::set<std::map<std::string, std::string>> dynamic_partitions;
            for (const auto& entry : changes->append_table_files) {
                std::map<std::string, std::string> partition_map;
                PAIMON_ASSIGN_OR_RAISE(partition_map, PartitionToMap(entry.Partition()));
                dynamic_partitions.insert(std::move(partition_map));
            }
            overwrite_partitions.assign(dynamic_partitions.begin(), dynamic_partitions.end());
        }
    } else if (!partitions.empty()) {
        for (const auto& entry : changes->append_table_files) {
            std::map<std::string, std::string> partition_map;
            PAIMON_ASSIGN_OR_RAISE(partition_map, PartitionToMap(entry.Partition()));
            bool belongs_to_overwrite_partition = false;
            for (const auto& partition_spec : partitions) {
                PAIMON_ASSIGN_OR_RAISE(
                    bool matched, PartitionUtils::MatchPartitionSpec(partition_map, partition_spec,
                                                                     *partition_computer_));
                if (matched) {
                    belongs_to_overwrite_partition = true;
                    break;
                }
            }
            if (!belongs_to_overwrite_partition) {
                return Status::Invalid(fmt::format(
                    "Trying to overwrite partitions {}, but the changes in {} does not belong to "
                    "this partition",
                    partitions, partition_map));
            }
        }
    }

    bool with_compact =
        !changes->compact_table_files.empty() || !changes->compact_index_files.empty();
    if (!with_compact) {
        // In overwrite mode, opportunistically promote non-overlapping L0 files (per
        // partition+bucket) to higher levels to reduce future compaction and read amplification,
        // without changing semantics.
        PAIMON_ASSIGN_OR_RAISE(changes->append_table_files,
                               TryUpgrade(changes->append_table_files));
    }

    // overwrite new files
    if (!skip_overwrite) {
        PAIMON_ASSIGN_OR_RAISE(int32_t cnt,
                               TryOverwrite(overwrite_partitions, changes->append_table_files,
                                            changes->append_index_files, identifier, watermark,
                                            committable->Properties()));
        *attempt += cnt;
        *generated_snapshot += 1;
    }

    if (with_compact) {
        PAIMON_ASSIGN_OR_RAISE(TryCommitResult result,
                               TryCommit(changes->compact_table_files, /*changelog_files=*/{},
                                         changes->compact_index_files, identifier, watermark,
                                         committable->Properties(), /*realtime_ranges=*/{},
                                         Snapshot::CommitKind::Compact(),
                                         /*reset_all_realtime_progress=*/false,
                                         /*removed_realtime_partitions=*/{},
                                         /*detect_conflicts=*/true,
                                         /*retry_on_conflict=*/true));
        *attempt += result.attempts;
        *generated_snapshot += 1;
    }

    return Status::OK();
}

Result<std::string> FileStoreCommitImpl::GetLastCommitTableRequest() {
    return snapshot_commit_->GetLastCommitTableRequest();
}

Result<std::vector<ManifestEntry>> FileStoreCommitImpl::GetAllFiles(
    const Snapshot& snapshot,
    const std::vector<std::map<std::string, std::string>>& partitions) const {
    return commit_scanner_->ReadAllEntriesFromPartitions(snapshot, partitions);
}

Result<std::map<std::string, std::string>> FileStoreCommitImpl::PartitionToMap(
    const BinaryRow& partition) const {
    std::vector<std::pair<std::string, std::string>> part_values;
    PAIMON_ASSIGN_OR_RAISE(part_values, partition_computer_->GeneratePartitionVector(partition));
    std::map<std::string, std::string> partition_map;
    for (const auto& [key, value] : part_values) {
        partition_map[key] = value;
    }
    return partition_map;
}

Result<std::vector<ManifestEntry>> FileStoreCommitImpl::TryUpgrade(
    const std::vector<ManifestEntry>& append_files) const {
    if (!options_.OverwriteUpgrade()) {
        return append_files;
    }

    if (table_schema_->PrimaryKeys().empty()) {
        return append_files;
    }

    PAIMON_ASSIGN_OR_RAISE(std::vector<std::string> trimmed_primary_keys,
                           table_schema_->TrimmedPrimaryKeys());
    PAIMON_ASSIGN_OR_RAISE(std::vector<DataField> trimmed_primary_key_fields,
                           table_schema_->GetFields(trimmed_primary_keys));
    PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<FieldsComparator> key_comparator,
                           FieldsComparator::Create(trimmed_primary_key_fields,
                                                    options_.SequenceFieldSortOrderIsAscending()));

    for (const auto& entry : append_files) {
        if (entry.Level() > 0 || entry.Bucket() < 0) {
            return append_files;
        }
    }

    std::unordered_map<std::pair<BinaryRow, int32_t>, std::vector<ManifestEntry>> buckets;
    for (const auto& entry : append_files) {
        buckets[std::make_pair(entry.Partition(), entry.Bucket())].emplace_back(entry);
    }

    std::vector<ManifestEntry> results;
    int32_t max_level = options_.GetNumLevels() - 1;
    for (auto& [_, entries] : buckets) {
        std::vector<ManifestEntry> new_entries = entries;
        std::sort(new_entries.begin(), new_entries.end(),
                  [&key_comparator](const ManifestEntry& a, const ManifestEntry& b) {
                      return key_comparator->CompareTo(a.MinKey(), b.MinKey()) < 0;
                  });

        bool overlap = false;
        for (size_t i = 0; i + 1 < new_entries.size(); ++i) {
            if (key_comparator->CompareTo(new_entries[i].MaxKey(), new_entries[i + 1].MinKey()) >=
                0) {
                overlap = true;
                break;
            }
        }

        if (overlap) {
            results.insert(results.end(), entries.begin(), entries.end());
            continue;
        }

        PAIMON_LOG_INFO(logger_, "%s", "Upgraded for overwrite commit.");
        for (const auto& entry : new_entries) {
            PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<DataFileMeta> upgraded_file,
                                   entry.File()->Upgrade(max_level));
            results.emplace_back(entry.Kind(), entry.Partition(), entry.Bucket(),
                                 entry.TotalBuckets(), upgraded_file);
        }
    }

    return results;
}

Result<int32_t> FileStoreCommitImpl::TryOverwrite(
    const std::vector<std::map<std::string, std::string>>& partitions,
    const std::vector<ManifestEntry>& changes, const std::vector<IndexManifestEntry>& index_entries,
    int64_t commit_identifier, std::optional<int64_t> watermark,
    const std::map<std::string, std::string>& properties) {
    std::shared_ptr<CommitChangesProvider> changes_provider =
        commit_scanner_->OverwriteChangesProvider(partitions, changes, index_entries);
    // ExecuteOverwrite has already resolved dynamic overwrite to the concrete affected
    // partitions. Only an empty final partition list denotes a full-table replacement.
    const bool reset_all_realtime_progress = partitions.empty();
    PAIMON_ASSIGN_OR_RAISE(TryCommitResult result,
                           TryCommit(changes_provider, commit_identifier, watermark, properties,
                                     /*realtime_ranges=*/{}, Snapshot::CommitKind::Overwrite(),
                                     reset_all_realtime_progress, partitions,
                                     /*detect_conflicts=*/true,
                                     /*retry_on_conflict=*/true));
    return result.attempts;
}

Status FileStoreCommitImpl::Commit(
    const std::shared_ptr<ManifestCommittable>& committable, bool check_append_files,
    bool retry_on_conflict, const std::map<RealtimePartitionBucket, OffsetRange>& realtime_ranges) {
    PAIMON_LOG_INFO(logger_, "Ready to commit to table %s%s, number of commit messages: %zu",
                    table_name_.c_str(), CommitTargetSuffix().c_str(),
                    committable->FileCommittables().size());
    PAIMON_ASSIGN_OR_RAISE(std::string committable_str, committable->ToString());
    PAIMON_LOG_DEBUG(logger_, "Ready to commit\n%s", committable_str.c_str());

    Duration duration;
    int32_t generated_snapshot = 0;
    int32_t attempt = 0;

    PAIMON_ASSIGN_OR_RAISE(ManifestEntryChanges changes,
                           CollectChanges(committable->FileCommittables()));
    auto baseline_guard = conflict_detection_.UseMessageBaseline(changes.check_from_snapshot);
    ScopeGuard report_guard([&]() {
        PAIMON_LOG_INFO(logger_,
                        "Finished (Uncertain of success) commit to table %s%s, duration %ld ms",
                        table_name_.c_str(), CommitTargetSuffix().c_str(), duration.Get());
        ReportCommit(changes, duration.Get(), generated_snapshot, attempt);
    });

    // A real-time commit may carry only durable offset progress, for example when an insert and
    // delete cancel before either row is persisted. Such a commit still needs a snapshot.
    if (!ignore_empty_commit_ || changes.HasAppendChanges() || !realtime_ranges.empty()) {
        Snapshot::CommitKind commit_kind = Snapshot::CommitKind::Append();
        if (append_commit_check_conflict_) {
            check_append_files = true;
        }

        if (conflict_detection_.ShouldBeOverwriteCommit(changes.append_table_files,
                                                        changes.append_index_files)) {
            commit_kind = Snapshot::CommitKind::Overwrite();
            check_append_files = true;
        }
        if (bucket_mode_ == BucketMode::HASH_DYNAMIC &&
            commit_kind == Snapshot::CommitKind::Append() &&
            changes.known_dynamic_bucket_write_mode ==
                CommitMessageImpl::DynamicBucketWriteMode::kOverwrite) {
            return Status::Invalid(
                "Non-overwrite Commit() on a dynamic-bucket primary-key table cannot accept "
                "CommitMessages produced with WriteContextBuilder::WithIgnorePreviousFiles(true); "
                "use Overwrite() or FilterAndOverwrite() instead.");
        }
        if (conflict_detection_.HasRowIdCheckFromSnapshot()) {
            check_append_files = true;
        }
        if (changes.HasGlobalIndexFileAdditions()) {
            check_append_files = true;
        }

        PAIMON_ASSIGN_OR_RAISE(
            TryCommitResult result,
            TryCommit(changes.append_table_files, changes.append_changelog,
                      changes.append_index_files, committable->Identifier(),
                      committable->Watermark(), committable->Properties(), realtime_ranges,
                      commit_kind,
                      /*reset_all_realtime_progress=*/false,
                      /*removed_realtime_partitions=*/{}, check_append_files, retry_on_conflict,
                      &changes.dynamic_bucket_unknown_mode_partitions,
                      &changes.dynamic_bucket_hash_groups));
        attempt += result.attempts;
        if (result.already_committed) {
            return Status::OK();
        }
        generated_snapshot += 1;
    }

    if (changes.HasCompactChanges()) {
        std::shared_ptr<CommitChangesProvider> provider;
        if (!options_.GetRealtimeDeduplicateKeyFields().empty()) {
            PAIMON_ASSIGN_OR_RAISE(RealtimeCompactionPlan plan,
                                   RealtimeCompactionPlan::Create(changes.compact_table_files));
            provider = std::make_shared<RealtimeDeduplicateCompactionChangesProvider>(
                std::move(plan), changes.compact_changelog, changes.compact_index_files,
                table_schema_, path_factory_, commit_scanner_, options_, executor_, memory_pool_);
        } else {
            provider = CommitChangesProvider::Provider(changes.compact_table_files,
                                                       changes.compact_changelog,
                                                       changes.compact_index_files);
        }
        PAIMON_ASSIGN_OR_RAISE(TryCommitResult result,
                               TryCommit(provider, committable->Identifier(),
                                         committable->Watermark(), committable->Properties(),
                                         /*realtime_ranges=*/{}, Snapshot::CommitKind::Compact(),
                                         /*reset_all_realtime_progress=*/false,
                                         /*removed_realtime_partitions=*/{},
                                         /*detect_conflicts=*/true, retry_on_conflict));
        attempt += result.attempts;
        generated_snapshot += 1;
    }
    return Status::OK();
}

Status FileStoreCommitImpl::Commit(
    const std::vector<std::shared_ptr<CommitMessage>>& commit_messages, int64_t identifier,
    std::optional<int64_t> watermark) {
    std::shared_ptr<ManifestCommittable> committable =
        CreateManifestCommittable(identifier, commit_messages, watermark, /*properties=*/{});
    return Commit(committable, /*check_append_files=*/false, /*retry_on_conflict=*/true,
                  /*realtime_ranges=*/{});
}

Result<int64_t> FileStoreCommitImpl::CommitWithProgress(
    const std::vector<RealtimeCommitProgress>& realtime_commits, int64_t identifier,
    std::optional<int64_t> watermark) {
    if (!options_.RealtimeEnabled()) {
        return Status::Invalid("CommitWithProgress requires realtime.enabled=true");
    }
    PAIMON_RETURN_NOT_OK(RealtimeUtils::ValidateBranch(options_.GetBranch()));
    if (realtime_commits.empty()) {
        return Status::Invalid("real-time commits must not be empty");
    }
    std::vector<RealtimeCommitProgress> ordered_commits = realtime_commits;
    RealtimeCommitProperties::Sort(&ordered_commits);

    std::vector<std::shared_ptr<CommitMessage>> commit_messages;
    commit_messages.reserve(ordered_commits.size());
    std::map<RealtimePartitionBucket, OffsetRange> realtime_ranges;
    std::map<RealtimePartitionBucket, RoaringBitmap64> deleted_offsets;
    for (const RealtimeCommitProgress& realtime_commit : ordered_commits) {
        if (!realtime_commit.commit_message) {
            return Status::Invalid("real-time commit message is null");
        }
        if (!options_.GetRealtimeDeduplicateKeyFields().empty() &&
            !realtime_commit.deleted_offsets) {
            return Status::Invalid(
                "realtime deduplicate progress requires a deleted-offset bitmap");
        }
        auto commit_message =
            std::dynamic_pointer_cast<CommitMessageImpl>(realtime_commit.commit_message);
        if (!commit_message) {
            return Status::Invalid("fail to cast real-time commit message to impl");
        }
        std::map<std::string, std::string> message_partition;
        PAIMON_ASSIGN_OR_RAISE(message_partition, PartitionToMap(commit_message->Partition()));
        if (message_partition != realtime_commit.partition_bucket.partition ||
            commit_message->Bucket() != realtime_commit.partition_bucket.bucket) {
            return Status::Invalid(
                "real-time commit progress does not match commit message partition and bucket");
        }
        auto [range_iter, inserted] =
            realtime_ranges.emplace(realtime_commit.partition_bucket, realtime_commit.offset_range);
        if (!inserted) {
            const OffsetRange& previous_range = range_iter->second;
            if (realtime_commit.offset_range.begin < previous_range.end) {
                return Status::Invalid(fmt::format("real-time commit offsets for bucket {} overlap",
                                                   realtime_commit.partition_bucket.bucket));
            }
            range_iter->second =
                OffsetRange(previous_range.begin, realtime_commit.offset_range.end);
        }
        commit_messages.push_back(realtime_commit.commit_message);
        if (realtime_commit.deleted_offsets) {
            deleted_offsets[realtime_commit.partition_bucket] |= *realtime_commit.deleted_offsets;
        }
    }

    std::shared_ptr<ManifestCommittable> committable =
        CreateManifestCommittable(identifier, commit_messages, watermark, /*properties=*/{});
    PAIMON_ASSIGN_OR_RAISE(SnapshotManager::LatestSnapshotResult latest,
                           snapshot_manager_->LatestSnapshotWithSource());
    PAIMON_ASSIGN_OR_RAISE(std::optional<int64_t> committed_snapshot_id,
                           ResolveRealtimeCommit(latest, identifier, realtime_ranges));
    if (committed_snapshot_id) {
        return committed_snapshot_id.value();
    }

    PAIMON_RETURN_NOT_OK(CheckFilesExistence({committable}));
    last_committed_snapshot_id_ = -1;
    if (options_.GetRealtimeDeduplicateKeyFields().empty()) {
        if (!deleted_offsets.empty()) {
            return Status::Invalid("logical realtime deletions require deduplicate mode");
        }
        PAIMON_RETURN_NOT_OK(Commit(committable, /*check_append_files=*/false,
                                    /*retry_on_conflict=*/true, realtime_ranges));
    } else {
        PAIMON_ASSIGN_OR_RAISE(ManifestEntryChanges changes, CollectChanges(commit_messages));
        auto baseline_guard = conflict_detection_.UseMessageBaseline(changes.check_from_snapshot);
        auto provider = std::make_shared<RealtimeDeduplicateCommitChangesProvider>(
            changes, deleted_offsets, table_schema_, path_factory_, commit_scanner_, options_,
            memory_pool_);
        const bool has_deletions =
            std::any_of(deleted_offsets.begin(), deleted_offsets.end(),
                        [](const auto& entry) { return !entry.second.IsEmpty(); });
        const bool overwrite =
            has_deletions || conflict_detection_.ShouldBeOverwriteCommit(
                                 changes.append_table_files, changes.append_index_files);
        const bool detect_conflicts = overwrite || append_commit_check_conflict_ ||
                                      conflict_detection_.HasRowIdCheckFromSnapshot() ||
                                      changes.HasGlobalIndexFileAdditions();
        Duration duration;
        // Data files, offset progress and freshly materialized DVs must publish atomically.
        PAIMON_ASSIGN_OR_RAISE(
            TryCommitResult result,
            TryCommit(
                provider, identifier, watermark, committable->Properties(), realtime_ranges,
                overwrite ? Snapshot::CommitKind::Overwrite() : Snapshot::CommitKind::Append(),
                /*reset_all_realtime_progress=*/false,
                /*removed_realtime_partitions=*/{}, detect_conflicts,
                /*retry_on_conflict=*/true));
        ReportCommit(changes, duration.Get(), result.already_committed ? 0 : 1, result.attempts);
    }
    if (last_committed_snapshot_id_ < Snapshot::FIRST_SNAPSHOT_ID) {
        return Status::Invalid("real-time commit did not produce a snapshot");
    }
    return last_committed_snapshot_id_;
}

Result<FileStoreCommitImpl::TryCommitResult> FileStoreCommitImpl::TryCommit(
    const std::vector<ManifestEntry>& delta_files,
    const std::vector<ManifestEntry>& changelog_files,
    const std::vector<IndexManifestEntry>& index_entries, int64_t identifier,
    std::optional<int64_t> watermark, const std::map<std::string, std::string>& properties,
    const std::map<RealtimePartitionBucket, OffsetRange>& realtime_ranges,
    Snapshot::CommitKind commit_kind, bool reset_all_realtime_progress,
    const std::vector<std::map<std::string, std::string>>& removed_realtime_partitions,
    bool detect_conflicts, bool retry_on_conflict,
    const std::unordered_set<BinaryRow>* dynamic_bucket_unknown_mode_partitions,
    const std::vector<ManifestEntryChanges::DynamicBucketHashMessageGroup>*
        dynamic_bucket_hash_groups) {
    std::shared_ptr<CommitChangesProvider> changes_provider =
        CommitChangesProvider::Provider(delta_files, changelog_files, index_entries);
    return TryCommit(changes_provider, identifier, watermark, properties, realtime_ranges,
                     commit_kind, reset_all_realtime_progress, removed_realtime_partitions,
                     detect_conflicts, retry_on_conflict, dynamic_bucket_unknown_mode_partitions,
                     dynamic_bucket_hash_groups);
}

Result<FileStoreCommitImpl::TryCommitResult> FileStoreCommitImpl::TryCommit(
    const std::shared_ptr<CommitChangesProvider>& changes_provider, int64_t identifier,
    std::optional<int64_t> watermark, const std::map<std::string, std::string>& properties,
    const std::map<RealtimePartitionBucket, OffsetRange>& realtime_ranges,
    Snapshot::CommitKind commit_kind, bool reset_all_realtime_progress,
    const std::vector<std::map<std::string, std::string>>& removed_realtime_partitions,
    bool detect_conflicts, bool retry_on_conflict,
    const std::unordered_set<BinaryRow>* dynamic_bucket_unknown_mode_partitions,
    const std::vector<ManifestEntryChanges::DynamicBucketHashMessageGroup>*
        dynamic_bucket_hash_groups) {
    int32_t retry_count = 0;
    int64_t start_millis = DateTimeUtils::GetCurrentUTCTimeUs() / 1000;
    while (true) {
        // Held from reading the head until publication, so the base the attempt builds on is
        // covered too.
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<CommitLockScope> lock_scope,
                               AcquireLockScope(start_millis, &retry_count));
        PAIMON_ASSIGN_OR_RAISE(SnapshotManager::LatestSnapshotResult latest,
                               snapshot_manager_->LatestSnapshotWithSource());
        const std::optional<Snapshot>& latest_snapshot = latest.snapshot;
        if (!realtime_ranges.empty()) {
            PAIMON_ASSIGN_OR_RAISE(std::optional<int64_t> committed_snapshot_id,
                                   ResolveRealtimeCommit(latest, identifier, realtime_ranges));
            if (committed_snapshot_id) {
                last_committed_snapshot_id_ = committed_snapshot_id.value();
                return TryCommitResult{retry_count, /*already_committed=*/true};
            }
        }
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<CommitChanges> commit_changes,
                               changes_provider->Provide(latest_snapshot));
        ScopeGuard unpublished_cleanup([&]() {
            for (const std::string& path : commit_changes->temporary_files) {
                [[maybe_unused]] Status status = fs_->Delete(path, /*recursive=*/false);
            }
        });
        using SnapshotProperties = std::map<std::string, std::string>;
        PAIMON_ASSIGN_OR_RAISE(
            SnapshotProperties snapshot_properties,
            RealtimeCommitProperties::Build(properties, latest_snapshot, realtime_ranges,
                                            reset_all_realtime_progress,
                                            removed_realtime_partitions, *partition_computer_, fs_,
                                            root_path_, snapshot_manager_->Branch()));
        // From publication onward an error may have an uncertain outcome. Keep generated DVs
        // unless the publisher explicitly reports that this attempt lost the snapshot race.
        unpublished_cleanup.Release();
        Status lock_failure;
        PAIMON_ASSIGN_OR_RAISE(
            bool commit_success,
            TryCommitOnce(commit_changes->delta_files, commit_changes->changelog_files,
                          commit_changes->index_entries, identifier, watermark, snapshot_properties,
                          commit_kind, latest_snapshot, detect_conflicts, lock_scope.get(),
                          &lock_failure, dynamic_bucket_unknown_mode_partitions,
                          dynamic_bucket_hash_groups));
        if (commit_success) {
            // Request-only commits have not published a snapshot yet. Never clean these files
            // on a lost race or an uncertain publication outcome, so the commit can be retried.
            if (!snapshot_commit_->IsRequestOnly()) {
                for (const std::string& path : commit_changes->files_to_delete_after_commit) {
                    Status cleanup_status = fs_->Delete(path, /*recursive=*/false);
                    if (!cleanup_status.ok()) {
                        // The snapshot is already published; cleanup failure must not fail commit.
                        PAIMON_LOG_WARN(logger_, "Failed to delete intermediate file %s: %s",
                                        path.c_str(), cleanup_status.ToString().c_str());
                    }
                }
            }
            break;
        }
        // Not held while waiting to retry, which would keep other writers out for nothing.
        lock_scope.reset();
        for (const std::string& temporary_file : commit_changes->temporary_files) {
            [[maybe_unused]] Status cleanup_status =
                fs_->Delete(temporary_file, /*recursive=*/false);
        }
        if (!realtime_ranges.empty()) {
            auto offsets_iter = snapshot_properties.find(RealtimeCommitProperties::kOffsetsKey);
            if (offsets_iter != snapshot_properties.end()) {
                // AtomicStore reported a known conflict, or the lock stopped the attempt before
                // publication, so this attempt's offsets file is not referenced by a snapshot and
                // can be removed before rebasing the next attempt.
                [[maybe_unused]] Status cleanup_status =
                    fs_->Delete(offsets_iter->second, /*recursive=*/false);
            }
        }
        if (!retry_on_conflict) {
            if (!lock_failure.ok()) {
                return lock_failure.WithMessage(fmt::format(
                    "real-time commit failed, the commit lock was lost before publishing: {}",
                    lock_failure.message()));
            }
            return Status::Invalid("real-time commit failed due to snapshot conflict");
        }
        int64_t current_millis = DateTimeUtils::GetCurrentUTCTimeUs() / 1000;
        if (current_millis - start_millis > options_.GetCommitTimeout() ||
            retry_count >= options_.GetCommitMaxRetries()) {
            if (!lock_failure.ok()) {
                return lock_failure.WithMessage(fmt::format(
                    "Commit to table {}{} failed after {} millis (commit.timeout is {} millis) "
                    "with {} retries, the commit lock was lost before publishing: {}",
                    root_path_, CommitTargetSuffix(), current_millis - start_millis,
                    options_.GetCommitTimeout(), retry_count, lock_failure.message()));
            }
            return Status::Invalid(fmt::format(
                "Commit to table {}{} failed after {} millis (commit.timeout is {} millis) with "
                "{} retries, there maybe exist commit conflicts between multiple jobs.",
                root_path_, CommitTargetSuffix(), current_millis - start_millis,
                options_.GetCommitTimeout(), retry_count));
        }
        if (!lock_failure.ok()) {
            PAIMON_LOG_INFO(logger_,
                            "Commit to table %s%s lost its commit lock before publishing, "
                            "retrying under a new one (retry %d of %d).",
                            root_path_.c_str(), CommitTargetSuffix().c_str(), retry_count + 1,
                            options_.GetCommitMaxRetries());
        } else {
            PAIMON_LOG_INFO(logger_,
                            "Commit to table %s%s lost a race with a concurrent commit, rebasing "
                            "and retrying (retry %d of %d).",
                            root_path_.c_str(), CommitTargetSuffix().c_str(), retry_count + 1,
                            options_.GetCommitMaxRetries());
        }
        retry_waiter_.RetryWait(retry_count);
        retry_count++;
    }
    return TryCommitResult{retry_count + 1, /*already_committed=*/false};
}

std::string FileStoreCommitImpl::FormatPartitionForLog(const BinaryRow& partition) const {
    if (table_schema_->PartitionKeys().empty()) {
        return "{}";
    }
    Result<std::map<std::string, std::string>> part_map = PartitionToMap(partition);
    if (!part_map.ok()) {
        return partition.ToString();
    }
    return fmt::format("{}", part_map.value());
}

Status FileStoreCommitImpl::ValidateDynamicBucketOverwriteIndexes(
    const ManifestEntryChanges& changes) const {
    if (bucket_mode_ != BucketMode::HASH_DYNAMIC) {
        return Status::OK();
    }
    if (changes.known_dynamic_bucket_write_mode ==
        CommitMessageImpl::DynamicBucketWriteMode::kAppend) {
        return Status::Invalid(
            "Overwrite on a dynamic-bucket primary-key table requires a batch writer configured "
            "with WriteContextBuilder::WithIgnorePreviousFiles(true); refusing CommitMessage "
            "produced with ignore_previous_files=false.");
    }
    std::unordered_map<std::pair<BinaryRow, int32_t>, int64_t> written_rows_by_bucket;
    for (const ManifestEntry& entry : changes.append_table_files) {
        if (entry.Kind() == FileKind::Add() && entry.File() != nullptr) {
            written_rows_by_bucket[{entry.Partition(), entry.Bucket()}] += entry.File()->row_count;
        }
    }
    if (written_rows_by_bucket.empty()) {
        return Status::OK();
    }
    std::unordered_map<std::pair<BinaryRow, int32_t>, std::shared_ptr<IndexFileMeta>>
        hash_index_by_bucket;
    for (const IndexManifestEntry& entry : changes.append_index_files) {
        if (entry.kind == FileKind::Add() && entry.index_file != nullptr &&
            entry.index_file->IndexType() == HashIndexFile::HASH_INDEX) {
            const std::pair<BinaryRow, int32_t> key{entry.partition, entry.bucket};
            auto [iter, inserted] = hash_index_by_bucket.emplace(key, entry.index_file);
            if (!inserted) {
                return Status::Invalid(fmt::format(
                    "Multiple pending HASH index files ({} and {}) for partition {} bucket {} in "
                    "a single overwrite commit are ambiguous; commit each checkpoint separately "
                    "with its original commit_identifier.",
                    iter->second->FileName(), entry.index_file->FileName(),
                    FormatPartitionForLog(entry.partition), entry.bucket));
            }
        }
    }
    for (const auto& [key, total_written_rows] : written_rows_by_bucket) {
        const auto& [partition, bucket] = key;
        auto hash_iter = hash_index_by_bucket.find(key);
        if (hash_iter == hash_index_by_bucket.end()) {
            return Status::Invalid(fmt::format(
                "Overwrite on a dynamic-bucket primary-key table requires a complete HASH index "
                "file for every written bucket (missing HASH index for partition {} bucket {}). "
                "Configure WriteContextBuilder::WithIgnorePreviousFiles(true) in batch mode for "
                "overwrite writes.",
                FormatPartitionForLog(partition), bucket));
        }
        // Best-effort check for deserialized (kUnknown) CommitMessages: catches non-overwrite
        // writers that carried over historical HASH entries exceeding newly written rows, though
        // distributed callers must still keep overwrite configuration consistent across workers
        // and committers.
        if (changes.dynamic_bucket_unknown_mode_partitions.count(partition) > 0 &&
            !options_.IgnoreDelete() && hash_iter->second->RowCount() > total_written_rows) {
            return Status::Invalid(fmt::format(
                "Overwrite on a dynamic-bucket primary-key table received a HASH index with {} "
                "entries for partition {} bucket {}, exceeding the {} written rows; this indicates "
                "a CommitMessage from a non-overwrite writer (ignore_previous_files=false). "
                "Configure WriteContextBuilder::WithIgnorePreviousFiles(true) in batch mode for "
                "overwrite writes.",
                hash_iter->second->RowCount(), FormatPartitionForLog(partition), bucket,
                total_written_rows));
        }
    }
    return Status::OK();
}

Status FileStoreCommitImpl::DiscardDuplicateDynamicBucketHashIndexes(
    const std::unordered_set<FileEntry::Identifier>& base_identifiers,
    const std::vector<ManifestEntryChanges::DynamicBucketHashMessageGroup>*
        dynamic_bucket_hash_groups,
    const Snapshot& latest_snapshot, std::vector<IndexManifestEntry>* index_entries) const {
    if (index_entries == nullptr || index_entries->empty()) {
        return Status::OK();
    }
    std::unordered_set<std::pair<BinaryRow, int32_t>> hash_buckets;
    for (const IndexManifestEntry& entry : *index_entries) {
        if (entry.kind == FileKind::Add() && entry.index_file != nullptr &&
            entry.index_file->IndexType() == HashIndexFile::HASH_INDEX) {
            hash_buckets.emplace(entry.partition, entry.bucket);
        }
    }
    if (hash_buckets.empty()) {
        return Status::OK();
    }

    std::unordered_map<std::pair<BinaryRow, int32_t>, std::unordered_set<std::string>>
        discarded_hash_names;
    if (latest_snapshot.IndexManifest().has_value()) {
        std::vector<IndexManifestEntry> prev_entries;
        PAIMON_RETURN_NOT_OK(index_manifest_file_->Read(
            latest_snapshot.IndexManifest().value(),
            [&hash_buckets](const IndexManifestEntry& entry) -> Result<bool> {
                return entry.index_file != nullptr &&
                       entry.index_file->IndexType() == HashIndexFile::HASH_INDEX &&
                       hash_buckets.count({entry.partition, entry.bucket}) > 0;
            },
            /*file_size=*/std::nullopt, &prev_entries));
        for (const IndexManifestEntry& prev : prev_entries) {
            discarded_hash_names[{prev.partition, prev.bucket}].insert(prev.index_file->FileName());
        }
    }
    if (dynamic_bucket_hash_groups != nullptr) {
        for (const ManifestEntryChanges::DynamicBucketHashMessageGroup& group :
             *dynamic_bucket_hash_groups) {
            if (group.added_data_files.empty()) {
                continue;
            }
            const bool all_data_files_duplicate =
                std::all_of(group.added_data_files.begin(), group.added_data_files.end(),
                            [&base_identifiers](const FileEntry::Identifier& id) {
                                return base_identifiers.count(id) > 0;
                            });
            if (all_data_files_duplicate) {
                auto& names = discarded_hash_names[{group.partition, group.bucket}];
                for (const std::shared_ptr<IndexFileMeta>& hash_file :
                     group.added_hash_index_files) {
                    if (hash_file != nullptr) {
                        names.insert(hash_file->FileName());
                    }
                }
            }
        }
    }

    index_entries->erase(
        std::remove_if(index_entries->begin(), index_entries->end(),
                       [&](const IndexManifestEntry& entry) {
                           if (entry.kind != FileKind::Add() || entry.index_file == nullptr ||
                               entry.index_file->IndexType() != HashIndexFile::HASH_INDEX) {
                               return false;
                           }
                           auto iter = discarded_hash_names.find({entry.partition, entry.bucket});
                           return iter != discarded_hash_names.end() &&
                                  iter->second.count(entry.index_file->FileName()) > 0;
                       }),
        index_entries->end());
    return Status::OK();
}

Status FileStoreCommitImpl::ValidateDynamicBucketAppendIndexes(
    const std::vector<IndexManifestEntry>& index_entries,
    const std::unordered_set<BinaryRow>* dynamic_bucket_unknown_mode_partitions,
    const std::optional<Snapshot>& latest_snapshot) const {
    const int64_t base_snapshot_id = latest_snapshot.has_value() ? latest_snapshot->Id() : 0;
    std::unordered_map<BinaryRow, std::unordered_map<int32_t, std::shared_ptr<IndexFileMeta>>>
        new_hash_by_partition;
    for (const IndexManifestEntry& entry : index_entries) {
        if (entry.kind == FileKind::Add() && entry.index_file != nullptr &&
            entry.index_file->IndexType() == HashIndexFile::HASH_INDEX) {
            auto [iter, inserted] =
                new_hash_by_partition[entry.partition].emplace(entry.bucket, entry.index_file);
            if (!inserted) {
                return Status::Invalid(fmt::format(
                    "Multiple pending HASH index files ({} and {}) for partition {} bucket {} "
                    "(base snapshot #{}) in a single commit are ambiguous; commit each checkpoint "
                    "separately with its original commit_identifier (or use FilterAndCommit()).",
                    iter->second->FileName(), entry.index_file->FileName(),
                    FormatPartitionForLog(entry.partition), entry.bucket, base_snapshot_id));
            }
        }
    }
    if (new_hash_by_partition.empty()) {
        return Status::OK();
    }

    std::unordered_map<BinaryRow, std::unordered_map<int32_t, std::shared_ptr<IndexFileMeta>>>
        prev_hash_by_partition;
    if (latest_snapshot.has_value() && latest_snapshot->IndexManifest().has_value()) {
        std::vector<IndexManifestEntry> prev_entries;
        PAIMON_RETURN_NOT_OK(index_manifest_file_->Read(
            latest_snapshot->IndexManifest().value(),
            [&new_hash_by_partition](const IndexManifestEntry& entry) -> Result<bool> {
                return entry.index_file != nullptr &&
                       entry.index_file->IndexType() == HashIndexFile::HASH_INDEX &&
                       new_hash_by_partition.count(entry.partition) > 0;
            },
            /*file_size=*/std::nullopt, &prev_entries));
        for (const IndexManifestEntry& prev : prev_entries) {
            prev_hash_by_partition[prev.partition][prev.bucket] = prev.index_file;
        }
    }

    for (const auto& [partition, new_buckets] : new_hash_by_partition) {
        auto prev_part_iter = prev_hash_by_partition.find(partition);
        if (prev_part_iter == prev_hash_by_partition.end()) {
            continue;
        }
        for (const auto& [bucket, next_file] : new_buckets) {
            auto prev_bucket_iter = prev_part_iter->second.find(bucket);
            if (prev_bucket_iter != prev_part_iter->second.end() &&
                next_file->RowCount() <= prev_bucket_iter->second->RowCount()) {
                return Status::Invalid(fmt::format(
                    "Non-overwrite commit on dynamic-bucket primary-key table would shrink or drop "
                    "existing HASH index entries for partition {} bucket {} (base snapshot #{}, "
                    "previous={}, new={}). Do not use WithIgnorePreviousFiles(true) with Commit(); "
                    "use Overwrite() instead.",
                    FormatPartitionForLog(partition), bucket, base_snapshot_id,
                    prev_bucket_iter->second->RowCount(), next_file->RowCount()));
            }
        }
    }

    // For partitions containing deserialized (kUnknown) CommitMessages, verify in O(H_new + H_old)
    // using a single hash->bucket map that updated buckets retain all previously committed hashes
    // and no hash migrates across buckets within the same partition.
    IndexFilePathFactories path_factories(path_factory_);
    for (const auto& [partition, new_buckets] : new_hash_by_partition) {
        if (dynamic_bucket_unknown_mode_partitions != nullptr &&
            dynamic_bucket_unknown_mode_partitions->count(partition) == 0) {
            continue;
        }
        const std::string partition_label = FormatPartitionForLog(partition);
        size_t total_new_hashes = 0;
        for (const auto& [_, next_file] : new_buckets) {
            if (next_file->RowCount() > 0) {
                total_new_hashes += static_cast<size_t>(next_file->RowCount());
            }
        }
        std::unordered_map<int32_t, int32_t> new_bucket_by_hash;
        new_bucket_by_hash.reserve(total_new_hashes);
        for (const auto& [bucket, next_file] : new_buckets) {
            PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<IndexPathFactory> bucket_path_factory,
                                   path_factories.Get(partition, bucket));
            HashIndexFile hash_index_file(fs_, bucket_path_factory);
            PAIMON_RETURN_NOT_OK(hash_index_file.Read(
                next_file,
                [&new_bucket_by_hash, &partition_label, bucket,
                 base_snapshot_id](int32_t hash) -> Status {
                    auto [iter, inserted] = new_bucket_by_hash.emplace(hash, bucket);
                    if (!inserted && iter->second != bucket) {
                        return Status::Invalid(fmt::format(
                            "Non-overwrite commit on dynamic-bucket primary-key table assigns the "
                            "same key hash to multiple buckets ({} and {}) in partition {} (base "
                            "snapshot #{}). Do not use WithIgnorePreviousFiles(true) with "
                            "Commit(); use Overwrite() instead.",
                            iter->second, bucket, partition_label, base_snapshot_id));
                    }
                    return Status::OK();
                }));
        }

        auto prev_part_iter = prev_hash_by_partition.find(partition);
        if (prev_part_iter == prev_hash_by_partition.end()) {
            continue;
        }
        for (const auto& [prev_bucket, prev_file] : prev_part_iter->second) {
            const bool prev_bucket_updated = new_buckets.count(prev_bucket) > 0;
            PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<IndexPathFactory> prev_path_factory,
                                   path_factories.Get(partition, prev_bucket));
            HashIndexFile prev_hash_index_file(fs_, prev_path_factory);
            PAIMON_RETURN_NOT_OK(prev_hash_index_file.Read(
                prev_file,
                [&new_bucket_by_hash, &partition_label, prev_bucket, prev_bucket_updated,
                 base_snapshot_id](int32_t hash) -> Status {
                    auto iter = new_bucket_by_hash.find(hash);
                    if (prev_bucket_updated && iter == new_bucket_by_hash.end()) {
                        return Status::Invalid(fmt::format(
                            "Non-overwrite commit on dynamic-bucket primary-key table is missing "
                            "previously committed HASH index entries for partition {} bucket {} "
                            "(base snapshot #{}). Do not use WithIgnorePreviousFiles(true) with "
                            "Commit(); use Overwrite() instead.",
                            partition_label, prev_bucket, base_snapshot_id));
                    }
                    if (iter != new_bucket_by_hash.end() && iter->second != prev_bucket) {
                        return Status::Invalid(fmt::format(
                            "Non-overwrite commit on dynamic-bucket primary-key table reassigned "
                            "an existing key hash from bucket {} to bucket {} in partition {} "
                            "(base snapshot #{}). Do not use WithIgnorePreviousFiles(true) with "
                            "Commit(); use Overwrite() instead.",
                            prev_bucket, iter->second, partition_label, base_snapshot_id));
                    }
                    return Status::OK();
                }));
        }
    }
    return Status::OK();
}

Status FileStoreCommitImpl::CheckSameBucketFromSnapshot(
    const std::vector<ManifestEntry>& delta_entries,
    const std::optional<Snapshot>& latest_snapshot) const {
    if (!latest_snapshot) {
        return Status::OK();
    }

    std::unordered_map<BinaryRow, int32_t> expected_total_buckets;
    PAIMON_RETURN_NOT_OK(conflict_detection_.CollectUncheckedBucketPartitions(
        delta_entries, &expected_total_buckets));
    if (expected_total_buckets.empty()) {
        return Status::OK();
    }

    std::vector<BinaryRow> changed_partitions;
    changed_partitions.reserve(expected_total_buckets.size());
    for (const auto& [partition, _] : expected_total_buckets) {
        changed_partitions.push_back(partition);
    }

    PAIMON_ASSIGN_OR_RAISE(
        auto previous_total_buckets,
        commit_scanner_->ReadTotalBuckets(latest_snapshot.value(), changed_partitions));

    return conflict_detection_.CheckSameBucketByTotalBuckets(expected_total_buckets,
                                                             previous_total_buckets);
}

bool FileStoreCommitImpl::ShouldCheckSameBucket(const Snapshot::CommitKind& commit_kind) const {
    return commit_kind == Snapshot::CommitKind::Append() &&
           bucket_mode_ == BucketMode::HASH_FIXED &&
           (IsUnorderedWriteOnlyAppend() || IsWriteOnlySnapshotSequenceAppend());
}

bool FileStoreCommitImpl::IsUnorderedWriteOnlyAppend() const {
    return options_.WriteOnly() && !options_.BucketAppendOrdered();
}

bool FileStoreCommitImpl::IsWriteOnlySnapshotSequenceAppend() const {
    return options_.WriteOnly() &&
           options_.WriteSequenceNumberInitMode() == CoreOptions::SequenceNumberInitMode::SNAPSHOT;
}

Result<std::optional<int64_t>> FileStoreCommitImpl::MaxSequenceNumber(
    const std::vector<ManifestFileMeta>& manifests) const {
    int64_t max_from_manifest = std::numeric_limits<int64_t>::min();
    bool found = false;
    for (const auto& manifest : manifests) {
        std::vector<ManifestEntry> entries;
        PAIMON_RETURN_NOT_OK(manifest_file_->Read(
            manifest.FileName(), [](const ManifestEntry&) -> Result<bool> { return true; },
            /*file_size=*/std::nullopt, &entries));
        std::optional<int64_t> current_max =
            SequenceSnapshotProperties::MaxSequenceNumberFromFiles(entries);
        if (current_max) {
            max_from_manifest = std::max(max_from_manifest, current_max.value());
            found = true;
        }
    }

    if (!found) {
        return std::optional<int64_t>();
    }
    return std::optional<int64_t>(max_from_manifest);
}

Result<std::unique_ptr<CommitLockScope>> FileStoreCommitImpl::AcquireLockScope(
    int64_t start_millis, int32_t* retry_count) {
    while (true) {
        Result<std::unique_ptr<CommitLockScope>> lock_scope = snapshot_commit_->AcquireLock();
        if (lock_scope.ok()) {
            return lock_scope;
        }
        const Status& failure = lock_scope.status();
        PAIMON_LOG_WARN(logger_, "Failed to acquire commit lock for table %s%s: %s",
                        root_path_.c_str(), CommitTargetSuffix().c_str(),
                        failure.ToString().c_str());
        int64_t current_millis = DateTimeUtils::GetCurrentUTCTimeUs() / 1000;
        if (current_millis - start_millis > options_.GetCommitTimeout() ||
            *retry_count >= options_.GetCommitMaxRetries()) {
            return failure.WithMessage(fmt::format(
                "Commit to table {}{} failed after {} millis (commit.timeout is {} millis) with "
                "{} retries, could not acquire commit lock: {}",
                root_path_, CommitTargetSuffix(), current_millis - start_millis,
                options_.GetCommitTimeout(), *retry_count, failure.message()));
        }
        retry_waiter_.RetryWait(*retry_count);
        ++(*retry_count);
    }
}

Result<bool> FileStoreCommitImpl::TryCommitOnce(
    const std::vector<ManifestEntry>& delta_entries,
    const std::vector<ManifestEntry>& changelog_entries,
    const std::vector<IndexManifestEntry>& index_manifest_entries, int64_t identifier,
    std::optional<int64_t> watermark, const std::map<std::string, std::string>& properties,
    Snapshot::CommitKind commit_kind, const std::optional<Snapshot>& latest_snapshot,
    bool detect_conflicts, CommitLockScope* lock_scope, Status* lock_failure,
    const std::unordered_set<BinaryRow>* dynamic_bucket_unknown_mode_partitions,
    const std::vector<ManifestEntryChanges::DynamicBucketHashMessageGroup>*
        dynamic_bucket_hash_groups) {
    std::vector<ManifestEntry> delta_files = delta_entries;
    std::vector<IndexManifestEntry> index_entries = index_manifest_entries;
    int64_t start_millis = DateTimeUtils::GetCurrentUTCTimeUs() / 1000;

    int64_t new_snapshot_id = Snapshot::FIRST_SNAPSHOT_ID;
    int64_t first_row_id_start = 0;
    if (latest_snapshot) {
        new_snapshot_id = latest_snapshot.value().Id() + 1;
        std::optional<int64_t> next_row_id = latest_snapshot.value().NextRowId();
        if (next_row_id) {
            first_row_id_start = next_row_id.value();
        }
    }

    // TODO(yonghao.fyh): support strict mode checker

    PAIMON_LOG_DEBUG(logger_, "Ready to commit table files to snapshot %ld", new_snapshot_id);
    for (const ManifestEntry& entry : delta_files) {
        PAIMON_LOG_DEBUG(logger_, "  * %s", entry.ToString().c_str());
    }
    PAIMON_LOG_DEBUG(logger_, "Ready to commit changelog files to snapshot %ld", new_snapshot_id);
    for (const ManifestEntry& entry : changelog_entries) {
        PAIMON_LOG_DEBUG(logger_, "  * %s", entry.ToString().c_str());
    }

    if (require_published_schemas_) {
        PAIMON_RETURN_NOT_OK(CheckReferencedSchemasArePublished(delta_files, changelog_entries));
    }

    bool discard_duplicate =
        options_.CommitDiscardDuplicateFiles() && commit_kind == Snapshot::CommitKind::Append();
    bool check_conflicts = latest_snapshot.has_value() && (discard_duplicate || detect_conflicts);
    // By default, if checkConflicts is required, we do not have to do the extra check bucket
    // here.
    if (!check_conflicts && ShouldCheckSameBucket(commit_kind)) {
        PAIMON_RETURN_NOT_OK(CheckSameBucketFromSnapshot(delta_files, latest_snapshot));
    }

    if (check_conflicts) {
        // latest snapshot id is different from the snapshot id we've checked for conflicts,
        // so we have to check again
        std::vector<BinaryRow> changed_partitions =
            ManifestEntryChanges::ChangedPartitions(delta_files, index_entries);
        PAIMON_ASSIGN_OR_RAISE(std::vector<ManifestEntry> base_data_files,
                               commit_scanner_->ReadAllEntriesFromChangedPartitions(
                                   latest_snapshot.value(), changed_partitions));

        if (discard_duplicate) {
            std::unordered_set<FileEntry::Identifier> base_identifiers;
            base_identifiers.reserve(base_data_files.size());
            for (const auto& entry : base_data_files) {
                base_identifiers.insert(entry.CreateIdentifier());
            }

            delta_files.erase(
                std::remove_if(delta_files.begin(), delta_files.end(),
                               [&base_identifiers](const ManifestEntry& entry) {
                                   return base_identifiers.find(entry.CreateIdentifier()) !=
                                          base_identifiers.end();
                               }),
                delta_files.end());

            if (bucket_mode_ == BucketMode::HASH_DYNAMIC) {
                PAIMON_RETURN_NOT_OK(DiscardDuplicateDynamicBucketHashIndexes(
                    base_identifiers, dynamic_bucket_hash_groups, latest_snapshot.value(),
                    &index_entries));
            }
        }

        std::optional<std::shared_ptr<RowIdColumnConflictChecker>> row_id_column_conflict_checker =
            std::nullopt;
        if (conflict_detection_.HasRowIdCheckFromSnapshot()) {
            std::vector<std::shared_ptr<DataFileMeta>> delta_data_files;
            delta_data_files.reserve(delta_files.size());
            for (const auto& entry : delta_files) {
                delta_data_files.push_back(entry.File());
            }
            if (schema_id_loader_) {
                PAIMON_RETURN_NOT_OK(CheckRowIdSchemasArePublished(delta_data_files));
            }
            PAIMON_ASSIGN_OR_RAISE(
                std::shared_ptr<RowIdColumnConflictChecker> checker,
                RowIdColumnConflictChecker::FromDataFiles(schema_manager_, delta_data_files));
            row_id_column_conflict_checker = checker;
        }

        PAIMON_RETURN_NOT_OK(conflict_detection_.CheckConflicts(
            latest_snapshot.value(), base_data_files, delta_files, index_entries,
            row_id_column_conflict_checker, commit_kind));
    }

    if (bucket_mode_ == BucketMode::HASH_DYNAMIC && commit_kind == Snapshot::CommitKind::Append()) {
        PAIMON_RETURN_NOT_OK(ValidateDynamicBucketAppendIndexes(
            index_entries, dynamic_bucket_unknown_mode_partitions, latest_snapshot));
    }

    std::vector<ManifestFileMeta> merge_before_manifests;
    std::vector<ManifestFileMeta> merge_after_manifests;
    std::pair<std::string, int64_t> base_manifest_list;
    std::pair<std::string, int64_t> delta_manifest_list;
    std::optional<std::pair<std::string, int64_t>> changelog_manifest_list;
    std::vector<PartitionEntry> delta_statistics;

    std::optional<std::string> old_index_manifest;
    std::optional<std::string> index_manifest_name;
    ScopeGuard guard([&]() {
        int64_t commit_time = ((DateTimeUtils::GetCurrentUTCTimeUs() / 1000) - start_millis) / 1000;
        PAIMON_LOG_WARN(logger_,
                        "Atomic commit failed for snapshot #%ld of table %s%s by user %s with "
                        "identifier %ld and kind %s, based on snapshot uuid %s, after %ld "
                        "seconds. Clean up and try again.",
                        new_snapshot_id, root_path_.c_str(), CommitTargetSuffix().c_str(),
                        commit_user_.c_str(), identifier,
                        Snapshot::CommitKind::ToString(commit_kind).c_str(),
                        FormatBaseSnapshotUuid(latest_snapshot).c_str(), commit_time);

        CleanUpTmpManifests(
            base_manifest_list.first, delta_manifest_list.first,
            changelog_manifest_list ? changelog_manifest_list.value().first : std::string(),
            merge_before_manifests, merge_after_manifests, old_index_manifest, index_manifest_name);
    });
    int64_t next_row_id_start = first_row_id_start;
    int64_t previous_total_record_count = 0;

    if (latest_snapshot) {
        old_index_manifest = latest_snapshot.value().IndexManifest();
        previous_total_record_count = latest_snapshot.value().TotalRecordCount();
        std::vector<ManifestFileMeta> previous_manifests;
        // read all previous manifest files
        PAIMON_RETURN_NOT_OK(
            manifest_list_->ReadDataManifests(latest_snapshot.value(), &previous_manifests));
        merge_before_manifests.insert(merge_before_manifests.end(), previous_manifests.begin(),
                                      previous_manifests.end());
        std::optional<int64_t> latest_watermark = latest_snapshot.value().Watermark();
        if (latest_watermark) {
            if (watermark == std::nullopt) {
                watermark = latest_watermark;
            } else {
                watermark = std::max(watermark.value(), latest_watermark.value());
            }
        }
    }

    // try to merge old manifest files to create base manifest list
    PAIMON_ASSIGN_OR_RAISE(
        std::vector<ManifestFileMeta> merged_metas,
        ManifestFileMerger::Merge(merge_before_manifests, options_.GetManifestTargetFileSize(),
                                  options_.GetManifestMergeMinCount(),
                                  options_.GetManifestFullCompactionThresholdSize(),
                                  manifest_file_.get()));
    merge_after_manifests.insert(merge_after_manifests.end(), merged_metas.begin(),
                                 merged_metas.end());
    PAIMON_ASSIGN_OR_RAISE(base_manifest_list, manifest_list_->Write(merge_after_manifests));

    if (options_.RowTrackingEnabled()) {
        if (options_.RowTrackingPartitionGroupOnCommit()) {
            std::unordered_map<BinaryRow, std::vector<ManifestEntry>> delta_files_by_partition;
            for (auto& entry : delta_files) {
                delta_files_by_partition[entry.Partition()].push_back(std::move(entry));
            }
            delta_files.clear();
            for (auto& [_, entries] : delta_files_by_partition) {
                delta_files.insert(delta_files.end(), std::make_move_iterator(entries.begin()),
                                   std::make_move_iterator(entries.end()));
            }
        }

        PAIMON_ASSIGN_OR_RAISE(RowTrackingCommitUtils::RowTrackingAssigned assigned,
                               RowTrackingCommitUtils::AssignRowTracking(
                                   new_snapshot_id, first_row_id_start, delta_files));
        next_row_id_start = assigned.next_row_id_start;
        delta_files = std::move(assigned.assigned_entries);
    }

    // the added records subtract the deleted records from
    int64_t delta_record_count =
        ManifestEntry::RecordCountAdd(delta_files) - ManifestEntry::RecordCountDelete(delta_files);
    int64_t total_record_count = previous_total_record_count + delta_record_count;

    // write new delta files into manifest files
    std::unordered_map<BinaryRow, PartitionEntry> partition_entry_map;
    PAIMON_RETURN_NOT_OK(PartitionEntry::Merge(delta_files, &partition_entry_map));
    delta_statistics.reserve(partition_entry_map.size());
    for (const auto& [_, partition_entry] : partition_entry_map) {
        delta_statistics.push_back(partition_entry);
    }
    PAIMON_ASSIGN_OR_RAISE(std::vector<ManifestFileMeta> new_changes_manifests,
                           manifest_file_->Write(delta_files));
    merge_after_manifests.insert(merge_after_manifests.end(), new_changes_manifests.begin(),
                                 new_changes_manifests.end());
    PAIMON_ASSIGN_OR_RAISE(delta_manifest_list, manifest_list_->Write(new_changes_manifests));

    // write changelog into manifest files
    if (!changelog_entries.empty()) {
        PAIMON_ASSIGN_OR_RAISE(std::vector<ManifestFileMeta> changelog_manifests,
                               manifest_file_->Write(changelog_entries));
        merge_after_manifests.insert(merge_after_manifests.end(), changelog_manifests.begin(),
                                     changelog_manifests.end());
        PAIMON_ASSIGN_OR_RAISE(changelog_manifest_list, manifest_list_->Write(changelog_manifests));
    }

    PAIMON_ASSIGN_OR_RAISE(index_manifest_name, index_manifest_file_->WriteIndexFiles(
                                                    old_index_manifest, index_entries));

    std::optional<std::string> statistics =
        latest_snapshot ? latest_snapshot.value().Statistics() : std::nullopt;
    std::optional<int64_t> changelog_record_count =
        ManifestEntry::NullableRecordCount(changelog_entries);
    // Reload on each attempt to account for concurrent schema changes. A branch publishes the
    // schema this commit writes with under the branch, which is also where a read of the branch
    // resolves the id recorded here, so it is read there rather than from the catalog; only the
    // main branch may have a current schema the catalog alone holds.
    int64_t schema_id = table_schema_->Id();
    if (schema_id_loader_ && BranchManager::IsMainBranch(snapshot_manager_->Branch())) {
        PAIMON_ASSIGN_OR_RAISE(schema_id, schema_id_loader_());
    } else {
        PAIMON_ASSIGN_OR_RAISE(std::optional<std::shared_ptr<TableSchema>> latest_schema,
                               schema_manager_->Latest());
        if (latest_schema) {
            schema_id = latest_schema.value()->Id();
        } else if (require_published_schemas_) {
            return Status::Invalid(fmt::format(
                "Cannot commit snapshot to '{}': no schema exists in the table directory '{}'",
                root_path_, schema_manager_->SchemaDirectory()));
        }
    }

    // Keep Java semantics: inherit previous stats only when schema matches.
    if (statistics && latest_snapshot && latest_snapshot.value().SchemaId() != schema_id) {
        PAIMON_LOG_WARN(logger_, "%s", "Schema changed, stats will not be inherited");
        statistics = std::nullopt;
    }

    std::map<std::string, std::string> snapshot_properties = properties;
    if (options_.WriteSequenceNumberInitMode() == CoreOptions::SequenceNumberInitMode::SNAPSHOT) {
        PAIMON_ASSIGN_OR_RAISE(std::optional<int64_t> latest_max_sequence_number,
                               SequenceSnapshotProperties::MaxSequenceNumber(latest_snapshot));
        if (!latest_max_sequence_number && latest_snapshot) {
            PAIMON_ASSIGN_OR_RAISE(latest_max_sequence_number,
                                   MaxSequenceNumber(merge_before_manifests));
        }
        snapshot_properties = SequenceSnapshotProperties::MergeMaxSequenceNumber(
            snapshot_properties, latest_max_sequence_number, delta_files);
    }

    PAIMON_ASSIGN_OR_RAISE(std::string new_snapshot_uuid, Snapshot::GenerateUuid());
    Snapshot new_snapshot(
        new_snapshot_id, schema_id, base_manifest_list.first, base_manifest_list.second,
        delta_manifest_list.first, delta_manifest_list.second,
        changelog_manifest_list ? std::optional<std::string>(changelog_manifest_list.value().first)
                                : std::nullopt,
        changelog_manifest_list ? std::optional<int64_t>(changelog_manifest_list.value().second)
                                : std::nullopt,
        index_manifest_name, commit_user_, identifier, commit_kind,
        DateTimeUtils::GetCurrentUTCTimeUs() / 1000, total_record_count, delta_record_count,
        changelog_record_count, watermark, statistics,
        snapshot_properties.empty()
            ? std::nullopt
            : std::optional<std::map<std::string, std::string>>(snapshot_properties),
        next_row_id_start, new_snapshot_uuid);

    Result<bool> commit_result = CommitSnapshotImpl(latest_snapshot, new_snapshot, delta_statistics,
                                                    lock_scope, lock_failure);
    if (!commit_result.ok()) {
        // The snapshot may have been published before the response was lost. Keep its metadata
        // and let FilterAndCommit resolve the outcome before retrying.
        PAIMON_LOG_WARN(logger_,
                        "You need to call FilterAndCommit to retry commit for exception. %s",
                        commit_result.status().ToString().c_str());

        guard.Release();
        return Status::Invalid("You need to call FilterAndCommit to retry commit for exception. ",
                               commit_result.status().ToString());
    }
    bool commit_success = commit_result.value();
    if (commit_success) {
        const std::string new_snapshot_uuid_str = new_snapshot.Uuid().value_or("none");
        PAIMON_LOG_INFO(logger_,
                        "%s snapshot %ld (uuid %s) to table %s%s by user %s with "
                        "identifier %ld and kind %s.",
                        snapshot_commit_->IsRequestOnly() ? "Prepared commit request for"
                                                          : "Successfully committed",
                        new_snapshot.Id(), new_snapshot_uuid_str.c_str(), root_path_.c_str(),
                        CommitTargetSuffix().c_str(), commit_user_.c_str(),
                        new_snapshot.CommitIdentifier(),
                        Snapshot::CommitKind::ToString(new_snapshot.GetCommitKind()).c_str());
        last_committed_snapshot_id_ = new_snapshot.Id();
        guard.Release();
        return true;
    } else {
        // commit fails, should clean up the files
        return false;
    }
}

Status FileStoreCommitImpl::CheckRowIdSchemasArePublished(
    const std::vector<std::shared_ptr<DataFileMeta>>& delta_files) const {
    std::set<int64_t> needed_schema_ids;
    for (const std::shared_ptr<DataFileMeta>& file : delta_files) {
        if (file != nullptr && file->first_row_id.has_value()) {
            needed_schema_ids.insert(file->schema_id);
        }
    }
    for (int64_t schema_id : needed_schema_ids) {
        PAIMON_ASSIGN_OR_RAISE(bool published, schema_manager_->SchemaExists(schema_id));
        if (!published) {
            return Status::NotImplemented(fmt::format(
                "row id conflict checking requires data file schemas in the table directory, "
                "but schema {} is not there; the catalog supplies only the current schema. "
                "Publish the required schema before checking conflicts",
                schema_id));
        }
    }
    return Status::OK();
}

Status FileStoreCommitImpl::CheckReferencedSchemasArePublished(
    const std::vector<ManifestEntry>& delta_files,
    const std::vector<ManifestEntry>& changelog_files) const {
    std::set<int64_t> referenced_schema_ids;
    for (const ManifestEntry& entry : delta_files) {
        if (entry.Kind() == FileKind::Add() && entry.File() != nullptr) {
            referenced_schema_ids.insert(entry.File()->schema_id);
        }
    }
    for (const ManifestEntry& entry : changelog_files) {
        if (entry.Kind() == FileKind::Add() && entry.File() != nullptr) {
            referenced_schema_ids.insert(entry.File()->schema_id);
        }
    }
    for (int64_t schema_id : referenced_schema_ids) {
        PAIMON_ASSIGN_OR_RAISE(bool published, schema_manager_->SchemaExists(schema_id));
        if (!published) {
            return Status::Invalid(fmt::format(
                "Cannot commit data files referencing schema {} to '{}': schema {} does not "
                "exist in the table directory '{}'",
                schema_id, root_path_, schema_id, schema_manager_->SchemaDirectory()));
        }
    }
    return Status::OK();
}

std::string FileStoreCommitImpl::CommitTargetSuffix() const {
    // The snapshot manager's branch is the one handed to `SnapshotCommit::Commit()`, so a log
    // line names the branch the snapshot went to rather than the one the commit was built around.
    std::string target;
    const std::string& branch = snapshot_manager_->Branch();
    if (!BranchManager::IsMainBranch(branch)) {
        target = "branch " + branch;
    }
    const std::string described = snapshot_commit_->DescribeTarget();
    if (!described.empty()) {
        target = target.empty() ? described : target + ", " + described;
    }
    return target.empty() ? std::string() : " (" + target + ")";
}

std::string FileStoreCommitImpl::FormatBaseSnapshotUuid(const std::optional<Snapshot>& snapshot) {
    if (!snapshot || !snapshot.value().Uuid()) {
        return "none";
    }
    return snapshot.value().Uuid().value();
}

Result<bool> FileStoreCommitImpl::CommitSnapshotImpl(
    const std::optional<Snapshot>& base_snapshot, const Snapshot& new_snapshot,
    const std::vector<PartitionEntry>& delta_statistics, CommitLockScope* lock_scope,
    Status* lock_failure) {
    std::vector<PartitionStatistics> statistics;
    statistics.reserve(delta_statistics.size());
    for (const auto& entry : delta_statistics) {
        PAIMON_ASSIGN_OR_RAISE(PartitionStatistics partition_statistics,
                               entry.ToPartitionStatistics(partition_computer_.get()));
        statistics.emplace_back(std::move(partition_statistics));
    }
    std::optional<std::string> base_snapshot_uuid =
        base_snapshot ? base_snapshot.value().Uuid() : std::nullopt;
    if (lock_scope != nullptr) {
        // Checked last, so a lock lost while the snapshot was prepared stops its publication.
        Status lock_status = lock_scope->EnsureValid();
        if (!lock_status.ok()) {
            PAIMON_LOG_WARN(logger_,
                            "Commit lock for table %s%s is no longer valid, not publishing "
                            "snapshot #%ld: %s",
                            root_path_.c_str(), CommitTargetSuffix().c_str(), new_snapshot.Id(),
                            lock_status.ToString().c_str());
            *lock_failure = std::move(lock_status);
            return false;
        }
    }
    Result<bool> commit_result = snapshot_commit_->Commit(base_snapshot_uuid, new_snapshot,
                                                          snapshot_manager_->Branch(), statistics);
    if (!commit_result.ok()) {
        // An error leaves publication uncertain; preserve metadata and report the attempted UUID.
        return Status::Invalid(fmt::format(
            "Exception occurs when committing snapshot #{} (uuid {}) of table {}{} by user {} "
            "with identifier {} and kind {}, based on snapshot uuid {}. Cannot clean up because "
            "we can't determine the success. {}",
            new_snapshot.Id(), new_snapshot.Uuid().value_or("none"), root_path_,
            CommitTargetSuffix(), commit_user_, new_snapshot.CommitIdentifier(),
            Snapshot::CommitKind::ToString(new_snapshot.GetCommitKind()),
            base_snapshot_uuid.value_or("none"), commit_result.status().ToString()));
    }
    return commit_result;
}

void FileStoreCommitImpl::CleanUpTmpManifests(
    const std::string& base_manifest_list_name, const std::string& delta_manifest_list_name,
    const std::string& changelog_manifest_list_name,
    const std::vector<ManifestFileMeta>& merge_before_manifests,
    const std::vector<ManifestFileMeta>& merge_after_manifests,
    const std::optional<std::string>& old_index_manifest,
    const std::optional<std::string>& new_index_manifest) {
    if (!base_manifest_list_name.empty()) {
        manifest_list_->DeleteQuietly(base_manifest_list_name);
        PAIMON_LOG_DEBUG(logger_, "base manifest list %s", base_manifest_list_name.c_str());
    }
    if (!delta_manifest_list_name.empty()) {
        manifest_list_->DeleteQuietly(delta_manifest_list_name);
        PAIMON_LOG_DEBUG(logger_, "delta manifest list %s", delta_manifest_list_name.c_str());
    }
    if (!changelog_manifest_list_name.empty()) {
        manifest_list_->DeleteQuietly(changelog_manifest_list_name);
        PAIMON_LOG_DEBUG(logger_, "changelog manifest list %s",
                         changelog_manifest_list_name.c_str());
    }
    // for faster searching
    std::set<std::string> merge_before_manifest_set;
    for (const auto& merge_before_manifest : merge_before_manifests) {
        merge_before_manifest_set.emplace(merge_before_manifest.FileName());
    }
    // clean up newly merged manifest files
    for (const auto& merge_after_manifest : merge_after_manifests) {
        if (merge_before_manifest_set.find(merge_after_manifest.FileName()) ==
            merge_before_manifest_set.end()) {
            manifest_list_->DeleteQuietly(merge_after_manifest.FileName());
            PAIMON_LOG_DEBUG(logger_, "delete new file %s",
                             merge_after_manifest.FileName().c_str());
        }
    }
    // clean up index manifest
    if (new_index_manifest && old_index_manifest != new_index_manifest) {
        index_manifest_file_->DeleteQuietly(new_index_manifest.value());
        PAIMON_LOG_DEBUG(logger_, "delete new index file %s", new_index_manifest.value().c_str());
    }
}

std::shared_ptr<ManifestCommittable> FileStoreCommitImpl::CreateManifestCommittable(
    int64_t identifier, const std::vector<std::shared_ptr<CommitMessage>>& commit_messages,
    std::optional<int64_t> watermark, const std::map<std::string, std::string>& properties) {
    return std::make_shared<ManifestCommittable>(identifier, watermark, properties,
                                                 commit_messages);
}

Result<ManifestEntryChanges> FileStoreCommitImpl::CollectChanges(
    const std::vector<std::shared_ptr<CommitMessage>>& commit_messages) {
    ManifestEntryChanges changes(num_bucket_, options_.ManifestDeleteFileDropStats());
    bool untagged_row_id_changes = false;
    for (const auto& message : commit_messages) {
        PAIMON_RETURN_NOT_OK(changes.Collect(message));
        const auto& impl = static_cast<const CommitMessageImpl&>(*message);
        if (bucket_mode_ == BucketMode::HASH_DYNAMIC) {
            const CommitMessageImpl::DynamicBucketWriteMode mode = impl.GetDynamicBucketWriteMode();
            if (mode == CommitMessageImpl::DynamicBucketWriteMode::kUnknown) {
                if (!impl.GetNewFilesIncrement().IsEmpty()) {
                    changes.dynamic_bucket_unknown_mode_partitions.insert(impl.Partition());
                }
            } else {
                if (changes.known_dynamic_bucket_write_mode !=
                        CommitMessageImpl::DynamicBucketWriteMode::kUnknown &&
                    changes.known_dynamic_bucket_write_mode != mode) {
                    return Status::Invalid(
                        "Cannot mix CommitMessages from overwrite (ignore_previous_files=true) "
                        "and non-overwrite (ignore_previous_files=false) dynamic-bucket writers "
                        "in the same commit.");
                }
                changes.known_dynamic_bucket_write_mode = mode;
            }
        }
        if (!options_.DataEvolutionEnabled()) {
            continue;
        }
        const std::optional<int64_t> baseline = impl.CheckFromSnapshot();
        if (baseline) {
            if (*baseline < 0) {
                return Status::Invalid(fmt::format("Invalid row-id check snapshot: {}", *baseline));
            }
            if (changes.check_from_snapshot && changes.check_from_snapshot != baseline) {
                return Status::Invalid(
                    fmt::format("Commit messages have different row-id check snapshots: {} and {}",
                                *changes.check_from_snapshot, *baseline));
            }
            changes.check_from_snapshot = baseline;
        } else if (!untagged_row_id_changes) {
            const auto has_row_id = [](const auto& file) { return file->first_row_id.has_value(); };
            const auto& increment = impl.GetNewFilesIncrement();
            const auto& added = increment.NewFiles();
            const auto& deleted = increment.DeletedFiles();
            untagged_row_id_changes = std::any_of(added.begin(), added.end(), has_row_id) ||
                                      std::any_of(deleted.begin(), deleted.end(), has_row_id);
        }
    }
    if (changes.check_from_snapshot && untagged_row_id_changes) {
        return Status::Invalid("A row-id commit message is missing its check-from snapshot.");
    }
    PAIMON_LOG_INFO(logger_, "Finished collecting changes, including: %s",
                    changes.ToString().c_str());
    return changes;
}

void FileStoreCommitImpl::ReportCommit(const ManifestEntryChanges& changes, int64_t commit_duration,
                                       int32_t generated_snapshot, int32_t attempt) {
    CommitStats commit_stats(changes.append_table_files, changes.append_changelog,
                             changes.compact_table_files, changes.compact_changelog,
                             commit_duration, generated_snapshot, attempt,
                             last_committed_snapshot_id_);
    CommitMetrics::ReportCommit(metrics_, commit_stats);
}

}  // namespace paimon
