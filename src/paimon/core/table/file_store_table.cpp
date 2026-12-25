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
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

#include "paimon/core/table/file_store_table.h"

#include <algorithm>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <utility>
#include <vector>

#include "fmt/format.h"
#include "paimon/bucket/bucket_assigner.h"
#include "paimon/catalog/catalog.h"
#include "paimon/catalog/identifier.h"
#include "paimon/commit_context.h"
#include "paimon/common/fs/resolving_file_system.h"
#include "paimon/common/predicate/predicate_validator.h"
#include "paimon/common/types/data_field.h"
#include "paimon/common/utils/arrow/mem_utils.h"
#include "paimon/common/utils/binary_row_partition_computer.h"
#include "paimon/common/utils/checked_cast.h"
#include "paimon/common/utils/options_utils.h"
#include "paimon/common/utils/path_util.h"
#include "paimon/common/utils/sensitive_config_utils.h"
#include "paimon/common/utils/string_utils.h"
#include "paimon/core/catalog/catalog_snapshot_commit.h"
#include "paimon/core/catalog/catalog_utils.h"
#include "paimon/core/catalog/commit_lock.h"
#include "paimon/core/catalog/renaming_snapshot_commit.h"
#include "paimon/core/catalog/snapshot_commit.h"
#include "paimon/core/catalog/version_managed_catalog.h"
#include "paimon/core/core_options.h"
#include "paimon/core/disk/io_manager.h"
#include "paimon/core/index/hash_bucket_assigner.h"
#include "paimon/core/index/index_file_handler.h"
#include "paimon/core/index/internal_bucket_assigner.h"
#include "paimon/core/index/pk/primary_key_index_definitions.h"
#include "paimon/core/index/simple_hash_bucket_assigner.h"
#include "paimon/core/manifest/index_manifest_file.h"
#include "paimon/core/operation/commit/realtime_commit_properties.h"
#include "paimon/core/operation/expire_snapshots.h"
#include "paimon/core/operation/file_store_commit_impl.h"
#include "paimon/core/operation/file_store_scan.h"
#include "paimon/core/operation/internal_read_context.h"
#include "paimon/core/options/table_type.h"
#include "paimon/core/realtime/realtime_context_impl.h"
#include "paimon/core/realtime/realtime_utils.h"
#include "paimon/core/schema/schema_manager.h"
#include "paimon/core/schema/schema_validation.h"
#include "paimon/core/schema/table_schema.h"
#include "paimon/core/snapshot.h"
#include "paimon/core/table/append_only_file_store_table.h"
#include "paimon/core/table/bucket_mode.h"
#include "paimon/core/table/file_store.h"
#include "paimon/core/table/primary_key_file_store_table.h"
#include "paimon/core/table/source/append_only_table_read.h"
#include "paimon/core/table/source/data_evolution_batch_scan.h"
#include "paimon/core/table/source/data_table_batch_scan.h"
#include "paimon/core/table/source/data_table_stream_scan.h"
#include "paimon/core/table/source/fallback_table_read.h"
#include "paimon/core/table/source/key_value_table_read.h"
#include "paimon/core/table/source/primary_key_index_batch_scan.h"
#include "paimon/core/table/source/query_auth_table_read.h"
#include "paimon/core/table/source/query_auth_table_scan.h"
#include "paimon/core/table/source/read_optimized_scan_options.h"
#include "paimon/core/table/source/realtime_table_scan.h"
#include "paimon/core/table/source/snapshot/snapshot_reader.h"
#include "paimon/core/utils/branch_manager.h"
#include "paimon/core/utils/context_utils.h"
#include "paimon/core/utils/field_mapping.h"
#include "paimon/core/utils/file_store_path_factory.h"
#include "paimon/core/utils/primary_key_table_utils.h"
#include "paimon/core/utils/snapshot_manager.h"
#include "paimon/file_store_commit.h"
#include "paimon/file_store_write.h"
#include "paimon/format/file_format.h"
#include "paimon/fs/file_system.h"
#include "paimon/predicate/predicate_utils.h"
#include "paimon/read_context.h"
#include "paimon/realtime/realtime_context.h"
#include "paimon/result.h"
#include "paimon/scan_context.h"
#include "paimon/schema/schema.h"
#include "paimon/status.h"
#include "paimon/table/source/table_read.h"
#include "paimon/table/source/table_scan.h"
#include "paimon/write_context.h"

namespace arrow {
class Schema;
}  // namespace arrow

namespace paimon {

namespace {

/// Allows object-store commits in integration tests.
constexpr const char kObjectStoreCommitInteTestOption[] = "enable-object-store-commit-in-inte-test";

Status ValidateRealtimeScan(const TableSchema& table_schema, const CoreOptions& core_options,
                            const ScanContext& context, bool read_optimized) {
    if (!context.GetRealtimeContext()) {
        return Status::OK();
    }
    if (!core_options.RealtimeEnabled()) {
        return Status::Invalid("real-time scan requires realtime.enabled=true");
    }
    if (core_options.GetBucket() <= 0) {
        return Status::Invalid("real-time union read requires fixed bucket mode");
    }
    if (core_options.DataEvolutionEnabled()) {
        return Status::Invalid("real-time union read does not support data evolution");
    }
    if (!table_schema.PrimaryKeys().empty()) {
        if (read_optimized) {
            return Status::NotImplemented(
                "PK real-time union read does not support read-optimized scans");
        }
        PAIMON_RETURN_NOT_OK(
            PrimaryKeyTableUtils::ValidateRealtimeOptions(core_options, table_schema));
    }
    if (context.IsStreamingMode()) {
        return Status::Invalid("real-time union read currently supports batch scans only");
    }
    if (context.GetLimit()) {
        return Status::Invalid("real-time union read does not support scan limit pushdown");
    }
    if (context.GetGlobalIndexResult()) {
        return Status::Invalid("real-time union read does not support global index splits");
    }
    StartupMode startup_mode = core_options.GetStartupMode();
    const bool specified_snapshot =
        startup_mode == StartupMode::FromSnapshot() && core_options.GetScanSnapshotId().has_value();
    if (!(startup_mode == StartupMode::LatestFull() || startup_mode == StartupMode::Latest() ||
          specified_snapshot)) {
        return Status::Invalid(
            "real-time union read requires the latest snapshot or an explicit snapshot id");
    }
    return Status::OK();
}

Result<std::shared_ptr<SnapshotCommit>> NewSnapshotCommit(
    const CommitContext& ctx, VersionManagedCatalog* snapshot_catalog,
    const std::optional<Identifier>& catalog_identifier, const CoreOptions& options,
    const std::shared_ptr<SnapshotManager>& snapshot_manager) {
    if (snapshot_catalog != nullptr) {
        if (!catalog_identifier) {
            return Status::Invalid("a catalog commit requires a table identifier");
        }
        PAIMON_ASSIGN_OR_RAISE(
            std::unique_ptr<CommitLock> lock,
            snapshot_catalog->CreateCommitLock(catalog_identifier.value(), ctx.GetTableId(),
                                               ctx.GetCommitUser(), options));
        // Reuse the caller's UUID so table recreation cannot redirect this commit.
        return std::shared_ptr<SnapshotCommit>(std::make_shared<CatalogSnapshotCommit>(
            ctx.GetCatalog(), catalog_identifier.value(), ctx.GetTableId(), std::move(lock)));
    }
    if (ctx.UseRESTCatalogCommit()) {
        if (options.RestCommitAcquireLock()) {
            return Status::Invalid(fmt::format(
                "'{}' needs a commit through a REST catalog with WithCatalog(); a commit table "
                "request built for the caller to send cannot hold a commit lease",
                Options::REST_COMMIT_ACQUIRE_LOCK));
        }
        return std::shared_ptr<SnapshotCommit>(
            std::make_shared<CatalogSnapshotCommit>(ctx.GetTableId()));
    }
    // File-system commits do not send a catalog commit request. For a REST external table, any
    // WithTableId() (and the root path) is checked against the catalog's current registration
    // when creating the commit rather than enforced server-side during atomic publication;
    // non-version-managed catalogs may also accept a table ID without catalog-side enforcement.
    if (ctx.GetTableId() && ctx.GetCatalog() == nullptr) {
        return Status::Invalid(
            "a commit which publishes the snapshot by writing it to the table directory sends no "
            "commit table request, so there is nowhere to put a table id; commit through a "
            "catalog with WithCatalog() or ask for the request with UseRESTCatalogCommit()");
    }
    return std::shared_ptr<SnapshotCommit>(
        std::make_shared<RenamingSnapshotCommit>(options.GetFileSystem(), snapshot_manager));
}

}  // namespace

class Executor;
class MemoryPool;

FileStoreTable::FileStoreTable(const std::shared_ptr<FileSystem>& file_system,
                               const std::string& root_path,
                               const std::shared_ptr<TableSchema>& schema,
                               const Identifier& identifier, const std::string& uuid,
                               const std::map<std::string, std::string>& options)
    : Table(file_system, root_path, schema, identifier, uuid),
      options_(options),
      schema_manager_(std::make_shared<SchemaManager>(file_system, root_path, CurrentBranch())) {}

Result<std::shared_ptr<FileStoreTable>> FileStoreTable::Create(
    const std::shared_ptr<FileSystem>& specified_file_system, const std::string& root_path,
    const std::shared_ptr<TableSchema>& schema, const Identifier& identifier,
    const std::string& uuid, const std::string& branch,
    const std::map<std::string, std::string>& fs_scheme_map, bool is_external) {
    if (schema == nullptr) {
        return Status::Invalid(
            fmt::format("not found latest schema of {}", identifier.GetFullName()));
    }
    PAIMON_RETURN_NOT_OK(
        CatalogUtils::CheckManagedTableType(identifier, schema, "FileStoreTable::Create"));
    PAIMON_RETURN_NOT_OK(BranchManager::CheckValidBranch(branch));
    std::map<std::string, std::string> options = schema->Options();
    const std::string normalized_branch = BranchManager::NormalizeBranch(branch);
    if (BranchManager::IsMainBranch(normalized_branch)) {
        options.erase(Options::BRANCH);
    } else {
        options[Options::BRANCH] = normalized_branch;
    }
    std::shared_ptr<TableSchema> effective_schema = schema;
    if (options != schema->Options()) {
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<TableSchema> normalized_schema,
                               schema->Copy(options));
        effective_schema = std::shared_ptr<TableSchema>(std::move(normalized_schema));
    }
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<FileStoreTable> table,
                           CreateWithOptions(specified_file_system, root_path, effective_schema,
                                             identifier, uuid, options, fs_scheme_map));
    table->is_external_ = is_external;
    return table;
}

Result<std::shared_ptr<FileStoreTable>> FileStoreTable::Create(
    std::unique_ptr<FileStore> store, const std::shared_ptr<TableSchema>& schema,
    const Identifier& identifier, const std::string& uuid,
    const std::map<std::string, std::string>& fs_scheme_map,
    const std::shared_ptr<SchemaManager>& schema_manager) {
    if (!store || !schema) {
        return Status::Invalid("managed table requires a store and schema");
    }
    PAIMON_RETURN_NOT_OK(
        CatalogUtils::CheckManagedTableType(identifier, schema, "FileStoreTable::Create"));
    PAIMON_RETURN_NOT_OK(BranchManager::CheckValidBranch(store->CurrentBranch()));
    PAIMON_ASSIGN_OR_RAISE(
        std::shared_ptr<FileStoreTable> table,
        CreateWithOptions(store->GetFileSystem(), store->GetRootPath(), schema, identifier, uuid,
                          store->GetOptions().ToMap(), fs_scheme_map));
    table->core_options_ = store->GetOptions();
    table->core_options_->WithCache(nullptr);
    if (schema_manager) {
        table->schema_manager_ = schema_manager;
    }
    return table;
}

Result<std::shared_ptr<FileStoreTable>> FileStoreTable::CreateWithOptions(
    const std::shared_ptr<FileSystem>& specified_file_system, const std::string& root_path,
    const std::shared_ptr<TableSchema>& schema, const Identifier& identifier,
    const std::string& uuid, const std::map<std::string, std::string>& options,
    const std::map<std::string, std::string>& fs_scheme_map) {
    // Loading metadata must not require the data-format plugins used by operators.
    std::shared_ptr<FileSystem> file_system = specified_file_system;
    if (!file_system) {
        PAIMON_ASSIGN_OR_RAISE(std::string default_fs, OptionsUtils::GetValueFromMap<std::string>(
                                                           options, Options::FILE_SYSTEM, "local"));
        PAIMON_ASSIGN_OR_RAISE(file_system,
                               ResolvingFileSystem::Create(
                                   fs_scheme_map, StringUtils::ToLowerCase(default_fs), options));
    }
    std::shared_ptr<FileStoreTable> table;
    if (!schema->PrimaryKeys().empty()) {
        table = std::make_shared<PrimaryKeyFileStoreTable>(file_system, root_path, schema,
                                                           identifier, uuid, options);
    } else {
        table = std::make_shared<AppendOnlyFileStoreTable>(file_system, root_path, schema,
                                                           identifier, uuid, options);
    }
    table->fs_scheme_map_ = fs_scheme_map;
    return table;
}

Result<CoreOptions> FileStoreTable::ResolveOptions(
    const std::map<std::string, std::string>& overrides) const {
    PAIMON_ASSIGN_OR_RAISE(TableType bound_type, TableTypeDefine::FromOptions(options_));
    // Static operator factories already merged the context options into the table.
    if (std::all_of(overrides.begin(), overrides.end(), [this](const auto& entry) {
            auto it = options_.find(entry.first);
            return it != options_.end() && it->second == entry.second;
        })) {
        PAIMON_RETURN_NOT_OK(SchemaValidation::ValidateGeospatialOptions(
            checked_cast<const TableSchema&>(*schema_).Fields(), options_));
        std::lock_guard<std::mutex> lock(options_mutex_);
        if (!core_options_) {
            PAIMON_ASSIGN_OR_RAISE(
                core_options_, CoreOptions::FromMap(options_, file_system_, fs_scheme_map_,
                                                    &checked_cast<const TableSchema&>(*schema_)));
        }
        return *core_options_;
    }
    auto options = options_;
    for (const auto& [key, value] : overrides) {
        options[key] = value;
    }
    auto branch = overrides.find(Options::BRANCH);
    if (branch != overrides.end() &&
        BranchManager::NormalizeBranch(branch->second) != CurrentBranch()) {
        return Status::Invalid("context branch contradicts the loaded table");
    }
    PAIMON_ASSIGN_OR_RAISE(TableType type, TableTypeDefine::FromOptions(options));
    if (type != bound_type) {
        return Status::Invalid("context type contradicts the loaded table");
    }
    PAIMON_RETURN_NOT_OK(SchemaValidation::ValidateGeospatialOptions(
        checked_cast<const TableSchema&>(*schema_).Fields(), options));
    return CoreOptions::FromMap(options, file_system_, fs_scheme_map_,
                                &checked_cast<const TableSchema&>(*schema_));
}

Status FileStoreTable::RestoreRealtimeCommittedProgress(
    const std::shared_ptr<RealtimeContext>& realtime_context,
    const std::shared_ptr<SnapshotManager>& snapshot_manager, const CoreOptions& options) {
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<RealtimeContextImpl> realtime_context_impl,
                           RealtimeContextImpl::Cast(realtime_context));
    PAIMON_RETURN_NOT_OK(realtime_context_impl->CheckUsable());
    PAIMON_ASSIGN_OR_RAISE(std::optional<Snapshot> latest_snapshot,
                           snapshot_manager->LatestSnapshot());
    if (latest_snapshot) {
        PAIMON_ASSIGN_OR_RAISE(
            RealtimeOffsetMap realtime_committed_offsets,
            RealtimeCommitProperties::ReadOffsets(latest_snapshot, options.GetFileSystem()));
        PAIMON_RETURN_NOT_OK(realtime_context_impl->AdvanceCommittedProgress(
            latest_snapshot->Id(), realtime_committed_offsets, /*committed_data_files=*/{}));
    }
    return Status::OK();
}

Status FileStoreTable::CheckContextNamesThisTable(
    const std::string& kind, const std::string& context_root_path,
    const std::optional<Identifier>& context_identifier,
    const std::optional<std::string>& context_table_id) const {
    if (!root_path_.empty()) {
        PAIMON_ASSIGN_OR_RAISE(bool same_location,
                               CatalogUtils::SameTableLocation(context_root_path, root_path_));
        if (!same_location) {
            return Status::Invalid(fmt::format(
                "the {} context names root path '{}' but this table serves '{}': the store below "
                "reads and writes this table's files, so a context naming another path would "
                "leave this table's metadata there and publish it as the other's",
                kind, context_root_path, root_path_));
        }
    }
    if (context_identifier) {
        PAIMON_ASSIGN_OR_RAISE(std::optional<std::string> context_branch,
                               context_identifier.value().GetBranchName());
        if (context_branch) {
            PAIMON_ASSIGN_OR_RAISE(context_branch,
                                   context_identifier.value().GetBranchNameOrDefault());
        }
        if (context_branch && context_branch.value() != CurrentBranch()) {
            return Status::Invalid(fmt::format(
                "the {} context names branch '{}' of '{}' but this table serves branch '{}', "
                "which is the one a {} of this table writes and publishes",
                kind, context_branch.value(), context_identifier.value().ToString(),
                CurrentBranch(), kind));
        }
        PAIMON_ASSIGN_OR_RAISE(
            Identifier context_table,
            CatalogUtils::BranchIdentifier(context_identifier.value(), CurrentBranch()));
        PAIMON_ASSIGN_OR_RAISE(Identifier served_table,
                               CatalogUtils::BranchIdentifier(identifier_, CurrentBranch()));
        const bool names_this_table =
            (served_table.GetDatabaseName() == Identifier::kUnknownDatabase ||
             context_table.GetDatabaseName() == served_table.GetDatabaseName()) &&
            context_table.GetObjectName() == served_table.GetObjectName();
        if (!names_this_table) {
            return Status::Invalid(fmt::format(
                "the {} context names table '{}' but this table is '{}': the store below serves "
                "this table's files, so a context naming another table would write this table's "
                "metadata and publish it as the other's",
                kind, context_identifier.value().ToString(), identifier_.ToString()));
        }
    }
    if (context_table_id && context_table_id != CatalogUuid()) {
        return Status::Invalid(fmt::format(
            "the {} context carries table id '{}' but this table's is '{}': the id tells a "
            "recreated table from the one the changes were prepared for, so one this table does "
            "not carry would publish this table's metadata as the recreation's",
            kind, context_table_id.value(), CatalogUuid().value_or("none")));
    }
    return Status::OK();
}

Result<VersionManagedCatalog*> FileStoreTable::ResolveSnapshotCatalog(
    const std::shared_ptr<Catalog>& catalog, const std::optional<Identifier>& catalog_identifier,
    const std::optional<std::string>& table_uuid,
    const std::optional<std::string>& root_path) const {
    std::optional<PrefetchedRegistrationMetadata> prefetched(
        std::move(prefetched_registration_metadata_));
    prefetched_registration_metadata_.reset();
    VersionManagedCatalog* versioned = AsVersionManaged(catalog);
    if (versioned == nullptr) {
        return static_cast<VersionManagedCatalog*>(nullptr);
    }
    if (!catalog_identifier) {
        return Status::Invalid("a version-managed catalog requires a table identifier");
    }
    VersionManagedCatalog* snapshot_catalog = nullptr;
    if (prefetched && prefetched->catalog == catalog.get() &&
        prefetched->identifier == catalog_identifier.value()) {
        if (!prefetched->manages_snapshots) {
            PAIMON_RETURN_NOT_OK(
                CheckExternalTableRegistration(catalog_identifier.value(), prefetched->uuid,
                                               prefetched->location, table_uuid, root_path));
            return static_cast<VersionManagedCatalog*>(nullptr);
        }
        snapshot_catalog = versioned;
    } else {
        PAIMON_ASSIGN_OR_RAISE(
            snapshot_catalog,
            ResolveTableSnapshotCatalog(catalog, catalog_identifier, table_uuid, root_path));
    }
    if (is_external_ && snapshot_catalog != nullptr) {
        return Status::Invalid(fmt::format(
            "table '{}' is no longer registered as an external table; reload the table before "
            "writing or committing",
            catalog_identifier->GetFullName()));
    }
    return snapshot_catalog;
}

std::unique_ptr<FileStoreScan> FileStoreTable::WithTablePath(std::unique_ptr<FileStoreScan>&& scan,
                                                             const std::string& root_path) {
    scan->WithTablePath(root_path);
    return std::move(scan);
}

Result<std::unique_ptr<FileStoreWrite>> FileStoreTable::NewWrite(
    std::unique_ptr<WriteContext> ctx) const {
    PAIMON_RETURN_NOT_OK(ContextUtils::CheckOperatorContext(ctx, "write"));
    PAIMON_RETURN_NOT_OK(CheckContextNamesThisTable("write", ctx->GetRootPath(),
                                                    ctx->GetIdentifier(),
                                                    /*context_table_id=*/std::nullopt));
    if (AsVersionManaged(ctx->GetCatalog()) != nullptr) {
        PAIMON_RETURN_NOT_OK(BranchManager::CheckCatalogAddressableBranch(CurrentBranch()));
    }
    PAIMON_RETURN_NOT_OK(CheckVersionManagementImplemented(ctx->GetCatalog()));
    std::shared_ptr<FileSystem> specific_fs = ctx->GetSpecificFileSystem();
    if (specific_fs == nullptr && ctx->GetFileSystemSchemeToIdentifierMap().empty() &&
        ctx->GetCatalog() != nullptr && !ctx->GetIdentifier()) {
        return Status::Invalid("a catalog write requires a table identifier");
    }
    std::optional<Identifier> catalog_identifier;
    if (ctx->GetIdentifier()) {
        PAIMON_ASSIGN_OR_RAISE(Identifier identifier, CatalogUtils::BranchIdentifier(
                                                          *ctx->GetIdentifier(), CurrentBranch()));
        catalog_identifier.emplace(std::move(identifier));
    }
    if (ctx->GetRealtimeContext()) {
        PAIMON_RETURN_NOT_OK(RealtimeUtils::ValidateBranch(CurrentBranch()));
    }
    std::shared_ptr<TableSchema> schema = checked_pointer_cast<TableSchema>(schema_);
    PAIMON_ASSIGN_OR_RAISE(CoreOptions options, ResolveOptions(ctx->GetOptions()));
    FileStore file_store(root_path_, options);
    auto arrow_schema = DataField::ConvertDataFieldsToArrowSchema(schema->Fields());
    PAIMON_RETURN_NOT_OK(SchemaValidation::ValidateRealtime(*schema, options));
    PAIMON_RETURN_NOT_OK(SchemaValidation::ValidateVectorStore(*schema, options));
    if (options.GetVectorFileFormat() && !ctx->GetWriteSchema().empty()) {
        return Status::NotImplemented(
            "Dedicated VECTOR storage does not yet support custom write schemas or partial writes");
    }
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::Schema> partition_schema,
                           FieldMapping::GetPartitionSchema(arrow_schema, schema->PartitionKeys()));

    PAIMON_ASSIGN_OR_RAISE(
        std::shared_ptr<FileStorePathFactory> file_store_path_factory,
        file_store.NewPathFactory(arrow_schema, schema->PartitionKeys(),
                                  options.GetWriteFileFormat(/*level=*/0)->Identifier(),
                                  ctx->GetMemoryPool()));
    PAIMON_ASSIGN_OR_RAISE(
        VersionManagedCatalog * snapshot_catalog,
        ResolveSnapshotCatalog(ctx->GetCatalog(), catalog_identifier, CatalogUuid(), root_path_));
    const bool is_external_table = snapshot_catalog == nullptr &&
                                   (is_external_ || AsVersionManaged(ctx->GetCatalog()) != nullptr);
    // External tables publish snapshots to the table directory, where readers resolve data file
    // schema IDs from the filesystem.
    if (is_external_table) {
        PAIMON_ASSIGN_OR_RAISE(bool schema_exists, schema_manager_->SchemaExists(schema->Id()));
        if (!schema_exists) {
            return Status::Invalid(fmt::format(
                "Cannot write data files referencing schema {} to '{}': schema {} does not exist "
                "in the table directory '{}'",
                schema->Id(), root_path_, schema->Id(), schema_manager_->SchemaDirectory()));
        }
    }
    PAIMON_ASSIGN_OR_RAISE(
        std::shared_ptr<SnapshotManager> snapshot_manager,
        file_store.NewSnapshotManager(ctx->GetCatalog(), snapshot_catalog, catalog_identifier));
    std::shared_ptr<IOManager> io_manager;
    const auto& io_temp_dir = ctx->GetTempDirectory();
    if (!io_temp_dir.empty()) {
        io_manager = std::make_shared<IOManager>(io_temp_dir, options.GetFileSystem());
    }

    bool ignore_previous_files = ctx->IgnorePreviousFiles();
    if (ctx->GetRealtimeContext() && !options.RealtimeEnabled()) {
        return Status::Invalid("real-time write requires realtime.enabled=true");
    }
    if (ctx->GetRealtimeContext()) {
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<RealtimeContextImpl> realtime_context_impl,
                               RealtimeContextImpl::Cast(ctx->GetRealtimeContext()));
        PAIMON_RETURN_NOT_OK(realtime_context_impl->CheckUsable());
    }
    return CreateWrite(*ctx, arrow_schema, partition_schema, options, file_store_path_factory,
                       snapshot_manager, io_manager, ignore_previous_files);
}

Result<FileStoreTable::DynamicBucketAssignerContext>
FileStoreTable::PrepareDynamicBucketAssignerContext(
    const std::unique_ptr<WriteContext>& ctx) const {
    PAIMON_RETURN_NOT_OK(ContextUtils::CheckOperatorContext(ctx, "bucket assigner"));
    PAIMON_RETURN_NOT_OK(CheckContextNamesThisTable("bucket assigner", ctx->GetRootPath(),
                                                    ctx->GetIdentifier(),
                                                    /*context_table_id=*/std::nullopt));
    if (AsVersionManaged(ctx->GetCatalog()) != nullptr) {
        PAIMON_RETURN_NOT_OK(BranchManager::CheckCatalogAddressableBranch(CurrentBranch()));
    }
    PAIMON_RETURN_NOT_OK(CheckVersionManagementImplemented(ctx->GetCatalog()));
    if (ctx->GetSpecificFileSystem() == nullptr &&
        ctx->GetFileSystemSchemeToIdentifierMap().empty() && ctx->GetCatalog() != nullptr &&
        !ctx->GetIdentifier()) {
        return Status::Invalid("a catalog bucket assigner requires a table identifier");
    }

    std::shared_ptr<TableSchema> schema = checked_pointer_cast<TableSchema>(schema_);
    PAIMON_ASSIGN_OR_RAISE(CoreOptions options, ResolveOptions(ctx->GetOptions()));
    const BucketMode bucket_mode = ResolveBucketMode(options.GetBucket(), schema);
    if (bucket_mode == BucketMode::KEY_DYNAMIC) {
        return Status::NotImplemented(
            "Cross-partition dynamic-bucket (KEY_DYNAMIC) assignment is not supported yet.");
    }
    if (bucket_mode != BucketMode::HASH_DYNAMIC) {
        return Status::Invalid(
            "BucketAssigner is only supported for HASH_DYNAMIC primary-key tables.");
    }

    FileStore file_store(root_path_, options);
    auto arrow_schema = DataField::ConvertDataFieldsToArrowSchema(schema->Fields());
    PAIMON_ASSIGN_OR_RAISE(
        std::shared_ptr<FileStorePathFactory> file_store_path_factory,
        file_store.NewPathFactory(arrow_schema, schema->PartitionKeys(),
                                  options.GetWriteFileFormat(/*level=*/0)->Identifier(),
                                  ctx->GetMemoryPool()));
    return DynamicBucketAssignerContext{std::move(schema), std::move(options),
                                        std::move(file_store_path_factory)};
}

Result<std::unique_ptr<BucketAssigner>> FileStoreTable::NewHashBucketAssigner(
    std::unique_ptr<WriteContext> ctx, int32_t num_channels, int32_t num_assigners,
    int32_t assign_id) const {
    PAIMON_RETURN_NOT_OK(
        InternalBucketAssigner::ValidateTopology(num_channels, num_assigners, assign_id));
    PAIMON_ASSIGN_OR_RAISE(DynamicBucketAssignerContext assigner_ctx,
                           PrepareDynamicBucketAssignerContext(ctx));

    std::optional<Identifier> catalog_identifier;
    if (ctx->GetIdentifier()) {
        PAIMON_ASSIGN_OR_RAISE(Identifier identifier, CatalogUtils::BranchIdentifier(
                                                          *ctx->GetIdentifier(), CurrentBranch()));
        catalog_identifier.emplace(std::move(identifier));
    }
    FileStore file_store(root_path_, assigner_ctx.options);
    PAIMON_ASSIGN_OR_RAISE(
        VersionManagedCatalog * snapshot_catalog,
        ResolveSnapshotCatalog(ctx->GetCatalog(), catalog_identifier, CatalogUuid(), root_path_));
    PAIMON_ASSIGN_OR_RAISE(
        std::shared_ptr<SnapshotManager> snapshot_manager,
        file_store.NewSnapshotManager(ctx->GetCatalog(), snapshot_catalog, catalog_identifier));
    PAIMON_ASSIGN_OR_RAISE(
        std::shared_ptr<IndexFileHandler> index_file_handler,
        file_store.NewIndexFileHandler(BucketMode::HASH_DYNAMIC, assigner_ctx.path_factory,
                                       ctx->GetMemoryPool()));
    PAIMON_ASSIGN_OR_RAISE(
        std::unique_ptr<HashBucketAssigner> hash_assigner,
        HashBucketAssigner::Create(
            snapshot_manager, ctx->GetCommitUser(), index_file_handler, num_channels, num_assigners,
            assign_id, assigner_ctx.options.GetDynamicBucketTargetRowNum(),
            assigner_ctx.options.GetDynamicBucketMaxBuckets(), ctx->GetMemoryPool()));
    return InternalBucketAssigner::CreatePublicAssigner(
        std::move(hash_assigner), assigner_ctx.schema, assigner_ctx.path_factory,
        ctx->GetMemoryPool());
}

Result<std::unique_ptr<BucketAssigner>> FileStoreTable::NewSimpleHashBucketAssigner(
    std::unique_ptr<WriteContext> ctx, int32_t num_assigners, int32_t assign_id) const {
    PAIMON_RETURN_NOT_OK(
        InternalBucketAssigner::ValidateTopology(std::nullopt, num_assigners, assign_id));
    PAIMON_ASSIGN_OR_RAISE(DynamicBucketAssignerContext assigner_ctx,
                           PrepareDynamicBucketAssignerContext(ctx));
    PAIMON_ASSIGN_OR_RAISE(
        std::unique_ptr<SimpleHashBucketAssigner> simple_assigner,
        SimpleHashBucketAssigner::Create(
            num_assigners, assign_id, assigner_ctx.options.GetDynamicBucketTargetRowNum(),
            assigner_ctx.options.GetDynamicBucketMaxBuckets(), ctx->GetMemoryPool()));
    return InternalBucketAssigner::CreatePublicAssigner(
        std::move(simple_assigner), assigner_ctx.schema, assigner_ctx.path_factory,
        ctx->GetMemoryPool());
}

Result<std::unique_ptr<TableScan>> FileStoreTable::NewScan(
    std::unique_ptr<ScanContext> context) const {
    return NewScan(std::shared_ptr<ScanContext>(std::move(context)), false);
}

Result<std::unique_ptr<TableScan>> FileStoreTable::NewScan(
    const std::shared_ptr<ScanContext>& context, bool query_auth_applied) const {
    PAIMON_RETURN_NOT_OK(ContextUtils::CheckOperatorContext(context, "scan"));
    if (context->GetRealtimeContext()) {
        PAIMON_RETURN_NOT_OK(RealtimeUtils::ValidateBranch(CurrentBranch()));
    }
    std::shared_ptr<TableSchema> table_schema = checked_pointer_cast<TableSchema>(schema_);
    const auto& read_options = context->GetOptions();
    PAIMON_ASSIGN_OR_RAISE(bool query_auth, SchemaValidation::QueryAuthReadEnabled(
                                                table_schema->Options(), read_options));
    PAIMON_ASSIGN_OR_RAISE(CoreOptions options, ResolveOptions(read_options));
    if (query_auth) {
        // The authorization scope and the bound data source must name the same table.
        PAIMON_RETURN_NOT_OK(CheckContextNamesThisTable("scan", context->GetPath(),
                                                        context->GetIdentifier(), std::nullopt));
    }
    if (query_auth && !query_auth_applied) {
        PAIMON_ASSIGN_OR_RAISE(
            std::shared_ptr<FileStoreTable> table,
            FileStoreTable::Create(std::make_unique<FileStore>(root_path_, std::move(options)),
                                   table_schema, identifier_, CatalogUuid().value_or(""),
                                   fs_scheme_map_));
        return QueryAuthTableScan::Create(
            context, table_schema, file_system_, CurrentBranch(),
            [table](const std::shared_ptr<ScanContext>& inner_context) {
                return table->NewScan(inner_context, true);
            });
    }
    options.WithCache(context->GetCache());
    FileStore file_store(root_path_, std::move(options));
    const auto& core_options = file_store.GetOptions();
    PAIMON_ASSIGN_OR_RAISE(
        bool read_optimized,
        OptionsUtils::GetValueFromMap<bool>(core_options.ToMap(), kReadOptimizedScanOption, false));

    PAIMON_RETURN_NOT_OK(SchemaValidation::ValidateRealtime(*table_schema, core_options));

    PAIMON_RETURN_NOT_OK(
        ValidateRealtimeScan(*table_schema, core_options, *context, read_optimized));
    if (core_options.GetBucket() == -1) {
        // Batch scans use the actual buckets recorded in the manifest.
        // Streaming scans support BUCKET_UNAWARE and HASH_DYNAMIC; cross-partition KEY_DYNAMIC
        // remains unsupported in streaming mode.
        if (ResolveBucketMode(core_options.GetBucket(), table_schema) == BucketMode::KEY_DYNAMIC &&
            context->IsStreamingMode()) {
            return Status::NotImplemented(
                fmt::format("do not support cross-partition pk table bucket={} in streaming scan "
                            "process",
                            core_options.GetBucket()));
        }
    } else if (core_options.GetBucket() < 1 &&
               !SchemaValidation::IsPostponeBucketTable(*table_schema, core_options.GetBucket())) {
        return Status::Invalid(
            fmt::format("do not support bucket={} in scan process", core_options.GetBucket()));
    }

    auto arrow_schema = table_schema->LogicalArrowSchema();
    if (context->GetScanFilters() && context->GetScanFilters()->GetPredicate()) {
        const auto& predicate = context->GetScanFilters()->GetPredicate();
        PAIMON_ASSIGN_OR_RAISE(
            std::shared_ptr<arrow::Schema> validation_schema,
            PredicateValidator::ResolvePredicateSchema(table_schema, predicate, core_options));
        PAIMON_RETURN_NOT_OK(
            PredicateValidator::ValidatePredicateWithSchema(*validation_schema, predicate));
    }
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<FileStorePathFactory> path_factory,
                           file_store.NewPathFactory(arrow_schema, table_schema->PartitionKeys(),
                                                     core_options.GetFileFormat()->Identifier(),
                                                     context->GetMemoryPool()));

    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<ManifestList> manifest_list,
                           file_store.NewManifestList(path_factory, context->GetMemoryPool()));
    PAIMON_ASSIGN_OR_RAISE(
        std::shared_ptr<arrow::Schema> partition_schema,
        FieldMapping::GetPartitionSchema(arrow_schema, table_schema->PartitionKeys()));
    PAIMON_ASSIGN_OR_RAISE(
        std::shared_ptr<ManifestFile> manifest_file,
        file_store.NewManifestFile(path_factory, partition_schema, context->GetMemoryPool()));

    PAIMON_ASSIGN_OR_RAISE(
        std::shared_ptr<FileStoreScan> file_store_scan,
        NewFileStoreScan(manifest_list, manifest_file, arrow_schema, core_options,
                         context->GetExecutor(), context->GetMemoryPool(), context.get()));
    PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<SplitGenerator> split_generator,
                           NewSplitGenerator(core_options));
    PAIMON_ASSIGN_OR_RAISE(
        std::unique_ptr<IndexFileHandler> index_file_handler,
        file_store.NewIndexFileHandler(ResolveBucketMode(core_options.GetBucket(), table_schema),
                                       path_factory, context->GetMemoryPool()));
    auto snapshot_reader = std::make_shared<SnapshotReader>(
        file_store_scan, path_factory, std::move(split_generator), std::move(index_file_handler));
    const bool pk_table = !table_schema->PrimaryKeys().empty();
    if (read_optimized && pk_table && context->IsStreamingMode()) {
        return Status::NotImplemented(
            "read-optimized system table does not support streaming scan for primary key table");
    }
    if (context->IsStreamingMode()) {
        return std::make_unique<DataTableStreamScan>(core_options, snapshot_reader);
    }
    auto batch_scan = std::make_unique<DataTableBatchScan>(
        /*pk_table=*/pk_table, core_options, snapshot_reader, read_optimized, context->GetLimit(),
        /*realtime_pk_scan=*/pk_table && context->GetRealtimeContext() != nullptr);
    if (context->GetRealtimeContext()) {
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<RealtimeContextImpl> realtime_context,
                               RealtimeContextImpl::Cast(context->GetRealtimeContext()));
        return std::make_unique<RealtimeTableScan>(
            std::move(batch_scan), pk_table, realtime_context, path_factory,
            snapshot_reader->GetSnapshotManager(), core_options.GetFileSystem(),
            context->GetScanFilters(), core_options.GetRealtimeReadViewTtlMillis());
    }
    if (core_options.DataEvolutionEnabled()) {
        return std::make_unique<DataEvolutionBatchScan>(
            root_path_, snapshot_reader, std::move(batch_scan), table_schema,
            context->GetGlobalIndexResult(), core_options, context->GetMemoryPool(),
            context->GetExecutor());
    }
    if (pk_table && !read_optimized && core_options.GlobalIndexEnabled()) {
        PAIMON_ASSIGN_OR_RAISE(PrimaryKeyIndexDefinitions definitions,
                               PrimaryKeyIndexDefinitions::Create(*table_schema));
        if (!definitions.ScalarDefinitions().empty()) {
            return PrimaryKeyIndexBatchScan::Create(snapshot_reader, std::move(batch_scan),
                                                    table_schema, path_factory, core_options,
                                                    context->GetMemoryPool());
        }
    }
    return batch_scan;
}

Result<std::unique_ptr<TableRead>> FileStoreTable::CreateTableRead(
    const std::shared_ptr<InternalReadContext>& internal_context,
    const std::shared_ptr<MemoryPool>& memory_pool,
    const std::shared_ptr<Executor>& executor) const {
    const auto& core_options = internal_context->GetCoreOptions();
    FileStore file_store(root_path_, core_options);
    const auto& table_schema = internal_context->GetTableSchema();
    auto arrow_schema = table_schema->LogicalArrowSchema();
    PAIMON_ASSIGN_OR_RAISE(
        std::shared_ptr<FileStorePathFactory> path_factory,
        file_store.NewPathFactory(arrow_schema, table_schema->PartitionKeys(),
                                  core_options.GetFileFormat()->Identifier(), memory_pool));
    if (internal_context->GetPrimaryKeys().empty()) {
        return std::make_unique<AppendOnlyTableRead>(path_factory, internal_context, memory_pool,
                                                     executor);
    }
    return KeyValueTableRead::Create(path_factory, internal_context, /*force_keep_delete=*/false,
                                     memory_pool, executor);
}

Result<std::unique_ptr<InternalReadContext>> FileStoreTable::CreateInternalReadContext(
    const std::shared_ptr<ReadContext>& read_context) const {
    PAIMON_ASSIGN_OR_RAISE(CoreOptions options, ResolveOptions(read_context->GetOptions()));
    std::map<std::string, std::string> fs_scheme_map;
    PAIMON_ASSIGN_OR_RAISE(fs_scheme_map,
                           ResolvingFileSystem::MergeSchemeMaps(
                               fs_scheme_map_, read_context->GetFileSystemSchemeToIdentifierMap()));
    return InternalReadContext::CreateForTable(read_context,
                                               checked_pointer_cast<TableSchema>(schema_),
                                               std::move(options), root_path_, fs_scheme_map);
}

Result<std::unique_ptr<TableRead>> FileStoreTable::NewRead(
    std::unique_ptr<ReadContext> context) const {
    return NewRead(std::shared_ptr<ReadContext>(std::move(context)), false);
}

Result<std::unique_ptr<TableRead>> FileStoreTable::NewRead(
    const std::shared_ptr<ReadContext>& read_context, bool query_auth_applied) const {
    PAIMON_RETURN_NOT_OK(ContextUtils::CheckOperatorContext(read_context, "read"));
    if (read_context->GetRealtimeContext()) {
        PAIMON_RETURN_NOT_OK(RealtimeUtils::ValidateBranch(CurrentBranch()));
    }
    std::shared_ptr<TableSchema> loaded_schema = checked_pointer_cast<TableSchema>(schema_);
    const auto& read_options = read_context->GetOptions();
    PAIMON_ASSIGN_OR_RAISE(bool query_auth, SchemaValidation::QueryAuthReadEnabled(
                                                loaded_schema->Options(), read_options));
    if (query_auth) {
        // The authorization scope and the bound data source must name the same table.
        PAIMON_RETURN_NOT_OK(CheckContextNamesThisTable(
            "read", read_context->GetPath(), read_context->GetIdentifier(), std::nullopt));
    }
    if (query_auth && !query_auth_applied) {
        PAIMON_ASSIGN_OR_RAISE(CoreOptions options, ResolveOptions(read_options));
        PAIMON_ASSIGN_OR_RAISE(
            std::shared_ptr<FileStoreTable> table,
            FileStoreTable::Create(std::make_unique<FileStore>(root_path_, options), loaded_schema,
                                   identifier_, CatalogUuid().value_or(""), fs_scheme_map_));
        return QueryAuthTableRead::Create(
            read_context, loaded_schema, GetArrowPool(read_context->GetMemoryPool()),
            [table](std::unique_ptr<ReadContext> inner_context) {
                return table->NewRead(std::shared_ptr<ReadContext>(std::move(inner_context)), true);
            });
    }
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<InternalReadContext> internal_context,
                           CreateInternalReadContext(read_context));

    PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<TableRead> table_read,
                           CreateTableRead(internal_context, read_context->GetMemoryPool(),
                                           read_context->GetExecutor()));

    std::optional<std::string> scan_fallback_branch =
        internal_context->GetCoreOptions().GetScanFallbackBranch();
    if (!scan_fallback_branch ||
        StringUtils::IsNullOrWhitespaceOnly(scan_fallback_branch.value())) {
        return std::move(table_read);
    }

    if (internal_context->HasVectorOrFullTextSearch()) {
        return Status::NotImplemented("Global TopK does not support fallback branches");
    }

    if (query_auth_applied) {
        return Status::NotImplemented(
            "Fallback reads are not supported on a query-auth table: each branch requires its "
            "own authorized splits and schema validation.");
    }
    PAIMON_ASSIGN_OR_RAISE(
        bool fallback_branch_query_auth,
        CatalogUtils::FallbackBranchQueryAuthEnabled(
            read_context->GetCatalog(), read_context->GetIdentifier(), read_options,
            scan_fallback_branch.value(), file_system_, root_path_));
    const auto& fs_scheme_map = internal_context->GetFileSystemSchemeToIdentifierMap();
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<InternalReadContext> fallback_context,
                           InternalReadContext::CreateForFallbackBranch(
                               read_context, /*branch=*/scan_fallback_branch.value(), file_system_,
                               root_path_, fs_scheme_map, loaded_from_read_context_));

    PAIMON_ASSIGN_OR_RAISE(bool fallback_query_auth,
                           SchemaValidation::QueryAuthReadEnabled(
                               fallback_context->GetTableSchema()->Options(), read_options));
    if (fallback_branch_query_auth || fallback_query_auth) {
        return Status::NotImplemented(fmt::format(
            "Cannot read fallback branch '{}', which enables '{}', of a table that does not.",
            scan_fallback_branch.value(), Options::QUERY_AUTH_ENABLED));
    }

    PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<TableRead> fallback_table_read,
                           CreateTableRead(fallback_context, read_context->GetMemoryPool(),
                                           read_context->GetExecutor()));
    const std::shared_ptr<arrow::MemoryPool>& arrow_pool = internal_context->GetArrowMemoryPool();
    return std::make_unique<FallbackTableRead>(std::move(table_read),
                                               std::move(fallback_table_read), arrow_pool);
}

Result<std::unique_ptr<FileStoreCommit>> FileStoreTable::NewCommit(
    std::unique_ptr<CommitContext> ctx) const {
    PAIMON_RETURN_NOT_OK(ContextUtils::CheckOperatorContext(ctx, "commit"));
    PAIMON_RETURN_NOT_OK(CheckContextNamesThisTable("commit", ctx->GetRootPath(),
                                                    ctx->GetIdentifier(), ctx->GetTableId()));
    if (ctx->GetCatalog() != nullptr || ctx->UseRESTCatalogCommit()) {
        PAIMON_RETURN_NOT_OK(BranchManager::CheckCatalogAddressableBranch(CurrentBranch()));
    }
    PAIMON_RETURN_NOT_OK(CheckVersionManagementImplemented(ctx->GetCatalog()));
    std::shared_ptr<FileSystem> specific_fs = ctx->GetSpecificFileSystem();
    if (specific_fs == nullptr && ctx->GetCatalog() != nullptr && !ctx->GetIdentifier()) {
        return Status::Invalid("a catalog commit requires a table identifier");
    }
    std::optional<Identifier> catalog_identifier;
    if (ctx->GetIdentifier()) {
        PAIMON_ASSIGN_OR_RAISE(Identifier identifier, CatalogUtils::BranchIdentifier(
                                                          *ctx->GetIdentifier(), CurrentBranch()));
        catalog_identifier.emplace(std::move(identifier));
    }
    if (ctx->GetCatalog() != nullptr && !catalog_identifier) {
        return Status::Invalid("a catalog commit requires a table identifier");
    }
    std::shared_ptr<TableSchema> schema = checked_pointer_cast<TableSchema>(schema_);
    std::shared_ptr<arrow::Schema> arrow_schema =
        DataField::ConvertDataFieldsToArrowSchema(schema->Fields());
    PAIMON_ASSIGN_OR_RAISE(CoreOptions options, ResolveOptions(ctx->GetOptions()));
    FileStore file_store(root_path_, options);
    PAIMON_RETURN_NOT_OK(SchemaValidation::ValidateRealtime(*schema, options));
    assert(options.GetFileSystem());
    assert(options.GetFileFormat());
    PAIMON_RETURN_NOT_OK(FileStoreCommitImpl::ValidateCommitOptions(options));
    const std::optional<std::string> registration_table_id =
        ctx->GetTableId() ? ctx->GetTableId() : CatalogUuid();
    PAIMON_ASSIGN_OR_RAISE(VersionManagedCatalog * snapshot_catalog,
                           ResolveSnapshotCatalog(ctx->GetCatalog(), catalog_identifier,
                                                  registration_table_id, root_path_));
    const bool is_external_table = snapshot_catalog == nullptr &&
                                   (is_external_ || AsVersionManaged(ctx->GetCatalog()) != nullptr);
    FileStoreCommitImpl::SchemaIdLoader schema_id_loader;
    // External tables publish snapshots to the table directory and must record the table
    // directory's latest schema id rather than a stale catalog schema id.
    if (ctx->GetCatalog() != nullptr && !is_external_table) {
        std::shared_ptr<Catalog> catalog = ctx->GetCatalog();
        Identifier identifier = catalog_identifier.value();
        schema_id_loader = [catalog, identifier]() -> Result<int64_t> {
            PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<Schema> loaded_schema,
                                   catalog->LoadTableSchema(identifier));
            std::shared_ptr<DataSchema> data_schema =
                std::dynamic_pointer_cast<DataSchema>(loaded_schema);
            if (data_schema == nullptr) {
                return Status::Invalid(
                    "the catalog did not hand back a data table schema, which has the id a "
                    "snapshot records");
            }
            return data_schema->Id();
        };
    }
    PAIMON_ASSIGN_OR_RAISE(bool is_object_store, FileSystem::IsObjectStore(root_path_));
    if (is_object_store && !ctx->UseRESTCatalogCommit() && snapshot_catalog == nullptr &&
        options.ToMap().count(kObjectStoreCommitInteTestOption) == 0) {
        return Status::NotImplemented(
            "commit operation does not support object store file system for now");
    }
    PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<BinaryRowPartitionComputer> partition_computer,
                           file_store.NewPartitionComputer(arrow_schema, schema->PartitionKeys(),
                                                           ctx->GetMemoryPool()));
    PAIMON_ASSIGN_OR_RAISE(
        std::shared_ptr<FileStorePathFactory> path_factory,
        file_store.NewPathFactory(arrow_schema, schema->PartitionKeys(),
                                  options.GetFileFormat()->Identifier(), ctx->GetMemoryPool()));

    PAIMON_ASSIGN_OR_RAISE(
        std::shared_ptr<SnapshotManager> snapshot_manager,
        file_store.NewSnapshotManager(ctx->GetCatalog(), snapshot_catalog, catalog_identifier));
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<ManifestList> manifest_list,
                           file_store.NewManifestList(path_factory, ctx->GetMemoryPool()));

    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::Schema> partition_schema,
                           FieldMapping::GetPartitionSchema(arrow_schema, schema->PartitionKeys()));
    PAIMON_ASSIGN_OR_RAISE(
        std::shared_ptr<ManifestFile> manifest_file,
        file_store.NewManifestFile(path_factory, partition_schema, ctx->GetMemoryPool()));
    PAIMON_ASSIGN_OR_RAISE(
        std::shared_ptr<IndexManifestFile> index_manifest_file,
        file_store.NewIndexManifestFile(ResolveBucketMode(options.GetBucket(), schema),
                                        path_factory, ctx->GetMemoryPool()));

    auto expire_snapshots = std::make_shared<ExpireSnapshots>(
        snapshot_manager, path_factory, manifest_list, manifest_file, index_manifest_file,
        options.GetFileSystem(), options.GetExpireConfig(), options.RealtimeEnabled(),
        ctx->GetExecutor());

    CommitScanner::ScanSupplier scan_supplier =
        NewCommitScanSupplier(snapshot_manager, manifest_list, manifest_file, arrow_schema, options,
                              ctx->GetExecutor(), ctx->GetMemoryPool());

    PAIMON_ASSIGN_OR_RAISE(
        std::shared_ptr<SnapshotCommit> snapshot_commit,
        NewSnapshotCommit(*ctx, snapshot_catalog, catalog_identifier, options, snapshot_manager));

    return std::make_unique<FileStoreCommitImpl>(
        ctx->GetMemoryPool(), ctx->GetExecutor(), arrow_schema, root_path_, ctx->GetCommitUser(),
        options, path_factory, std::move(partition_computer), snapshot_manager, snapshot_commit,
        ctx->IgnoreEmptyCommit(), ctx->AppendCommitCheckConflict(), schema,
        std::move(schema_id_loader), manifest_file, manifest_list, index_manifest_file,
        expire_snapshots, GetSchemaManager(), std::move(scan_supplier),
        /*require_published_schemas=*/is_external_table && !ctx->UseRESTCatalogCommit());
}

}  // namespace paimon
