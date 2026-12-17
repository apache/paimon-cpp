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

#include "paimon/core/table/table_factory.h"

#include <map>
#include <memory>
#include <optional>
#include <string>
#include <utility>

#include "fmt/format.h"
#include "paimon/catalog/catalog.h"
#include "paimon/catalog/table.h"
#include "paimon/commit_context.h"
#include "paimon/common/utils/checked_cast.h"
#include "paimon/core/catalog/catalog_utils.h"
#include "paimon/core/catalog/version_managed_catalog.h"
#include "paimon/core/core_options.h"
#include "paimon/core/realtime/realtime_utils.h"
#include "paimon/core/schema/schema_manager.h"
#include "paimon/core/schema/table_schema.h"
#include "paimon/core/table/file_store_table.h"
#include "paimon/core/table/format/format_table_loader.h"
#include "paimon/core/table/system/system_table.h"
#include "paimon/core/utils/branch_manager.h"
#include "paimon/core/utils/context_utils.h"
#include "paimon/file_store_commit.h"
#include "paimon/file_store_write.h"
#include "paimon/read_context.h"
#include "paimon/scan_context.h"
#include "paimon/table/format/format_table.h"
#include "paimon/table/source/table_read.h"
#include "paimon/table/source/table_scan.h"
#include "paimon/write_context.h"

namespace paimon {
namespace {
Result<std::shared_ptr<Table>> ManagedTable(
    const std::string& path, const std::string& branch, const std::shared_ptr<TableSchema>& schema,
    CoreOptions options, const std::optional<Identifier>& identifier,
    const std::optional<std::string>& table_id,
    const std::map<std::string, std::string>& fs_scheme_map,
    const std::shared_ptr<SchemaManager>& schema_manager = nullptr) {
    PAIMON_ASSIGN_OR_RAISE(
        std::shared_ptr<FileStoreTable> table,
        FileStoreTable::Create(std::make_unique<FileStore>(path, std::move(options)), schema,
                               identifier.value_or(CatalogUtils::IdentifierFromPath(path, branch)),
                               table_id.value_or(""), fs_scheme_map, schema_manager));
    return std::shared_ptr<Table>(std::move(table));
}
struct CatalogOperatorMetadata {
    std::shared_ptr<FileSystem> specific_fs;
    std::optional<TableRegistrationMetadata> registration_metadata;
    std::optional<std::string> catalog_table_schema;
};

Result<CatalogOperatorMetadata> LoadCatalogOperatorMetadata(
    const std::shared_ptr<Catalog>& catalog, const std::optional<Identifier>& ctx_identifier,
    const std::optional<Identifier>& catalog_identifier, const std::string& branch,
    const std::shared_ptr<FileSystem>& initial_fs,
    const std::map<std::string, std::string>& fs_scheme_map) {
    CatalogOperatorMetadata result;
    result.specific_fs = initial_fs;
    const bool need_catalog_fs =
        result.specific_fs == nullptr && fs_scheme_map.empty() && catalog != nullptr;
    if (catalog != nullptr && BranchManager::IsMainBranch(branch)) {
        if (VersionManagedCatalog* versioned = AsVersionManaged(catalog)) {
            PAIMON_ASSIGN_OR_RAISE(result.registration_metadata,
                                   versioned->LoadTableRegistrationMetadata(
                                       catalog_identifier.value(), need_catalog_fs));
        }
    }
    if (result.registration_metadata) {
        if (need_catalog_fs) {
            result.specific_fs = result.registration_metadata->file_system;
        }
        PAIMON_ASSIGN_OR_RAISE(result.catalog_table_schema,
                               result.registration_metadata->schema->GetJsonSchema());
    } else {
        if (need_catalog_fs) {
            // A catalog issuing per-table temporary credentials only hands them out through
            // GetTableFileSystem, so the operator uses the credentials of this table.
            PAIMON_ASSIGN_OR_RAISE(result.specific_fs,
                                   catalog->GetTableFileSystem(ctx_identifier.value()));
        }
        // Non-main branches load their published schema from the branch directory.
        if (catalog != nullptr && BranchManager::IsMainBranch(branch)) {
            PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<Schema> schema,
                                   catalog->LoadTableSchema(catalog_identifier.value()));
            PAIMON_ASSIGN_OR_RAISE(result.catalog_table_schema, schema->GetJsonSchema());
        }
    }
    return result;
}

}  // namespace

void TableFactory::AttachPrefetchedRegistrationMetadata(
    const std::shared_ptr<Table>& table, const std::shared_ptr<Catalog>& catalog,
    const std::optional<Identifier>& catalog_identifier,
    const std::optional<TableRegistrationMetadata>& registration_metadata) {
    if (!registration_metadata) {
        return;
    }
    checked_pointer_cast<FileStoreTable>(table)->prefetched_registration_metadata_.emplace(
        FileStoreTable::PrefetchedRegistrationMetadata{
            catalog.get(), catalog_identifier.value(), registration_metadata->location,
            registration_metadata->uuid, registration_metadata->manages_snapshots});
}

Result<std::shared_ptr<Table>> TableFactory::Create(const WriteContext* ctx) {
    PAIMON_RETURN_NOT_OK(ContextUtils::CheckOperatorContext(ctx, "write"));

    // A table the caller already loaded says what it is, so nothing is read to find out.
    if (ctx->GetFormatTable() != nullptr) {
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<FormatTable> given_table,
                               FormatTable::Copy(ctx->GetFormatTable(), ctx->GetOptions()));
        return std::shared_ptr<Table>(given_table);
    }

    PAIMON_RETURN_NOT_OK(CheckVersionManagementImplemented(ctx->GetCatalog()));
    std::string branch = ctx->GetBranch();
    if (ctx->GetRealtimeContext()) {
        PAIMON_RETURN_NOT_OK(RealtimeUtils::ValidateBranch(branch));
    }
    std::optional<Identifier> catalog_identifier;
    if (ctx->GetIdentifier()) {
        PAIMON_ASSIGN_OR_RAISE(
            Identifier branch_identifier,
            CatalogUtils::BranchIdentifier(ctx->GetIdentifier().value(), branch));
        catalog_identifier.emplace(std::move(branch_identifier));
    }
    if (ctx->GetCatalog() != nullptr && !catalog_identifier) {
        return Status::Invalid("a catalog write requires a table identifier");
    }
    PAIMON_ASSIGN_OR_RAISE(
        CatalogOperatorMetadata operator_metadata,
        LoadCatalogOperatorMetadata(ctx->GetCatalog(), ctx->GetIdentifier(), catalog_identifier,
                                    branch, ctx->GetSpecificFileSystem(),
                                    ctx->GetFileSystemSchemeToIdentifierMap()));
    const std::shared_ptr<FileSystem>& specific_fs = operator_metadata.specific_fs;
    PAIMON_ASSIGN_OR_RAISE(
        std::shared_ptr<FileSystem> metadata_fs,
        CoreOptions::ResolveFileSystem(ctx->GetOptions(), specific_fs,
                                       ctx->GetFileSystemSchemeToIdentifierMap()));
    // A format table writes plain data files into a directory, so it never reaches the manifest
    // path below.
    auto schema_manager = std::make_shared<SchemaManager>(metadata_fs, ctx->GetRootPath(), branch);
    std::shared_ptr<TableSchema> latest_schema;
    PAIMON_ASSIGN_OR_RAISE(
        std::shared_ptr<FormatTable> format_table,
        FormatTableLoader::TryLoad(metadata_fs, ctx->GetRootPath(), branch, ctx->GetOptions(),
                                   operator_metadata.catalog_table_schema, schema_manager.get(),
                                   &latest_schema));
    if (format_table != nullptr) {
        return std::shared_ptr<Table>(format_table);
    }
    // The schema the dispatch above already read through `schema_manager`, rather than a second
    // read of the same file.
    if (latest_schema == nullptr) {
        return Status::Invalid(fmt::format("not found latest schema in branch {}", branch));
    }
    const std::shared_ptr<TableSchema>& schema = latest_schema;
    auto opts = schema->Options();
    for (const auto& [key, value] : ctx->GetOptions()) {
        opts[key] = value;
    }
    // The metadata paths above are built for this branch, so what reads through these options,
    // whose cache keys are scoped by it, has to read the same one.
    opts[Options::BRANCH] = branch;
    PAIMON_ASSIGN_OR_RAISE(
        CoreOptions options,
        CoreOptions::FromMap(opts, specific_fs, ctx->GetFileSystemSchemeToIdentifierMap()));
    PAIMON_ASSIGN_OR_RAISE(
        std::shared_ptr<Table> table,
        ManagedTable(ctx->GetRootPath(), branch, schema, std::move(options), ctx->GetIdentifier(),
                     std::nullopt, ctx->GetFileSystemSchemeToIdentifierMap(), schema_manager));
    AttachPrefetchedRegistrationMetadata(table, ctx->GetCatalog(), catalog_identifier,
                                         operator_metadata.registration_metadata);
    return table;
}

Result<std::shared_ptr<Table>> TableFactory::Create(const CommitContext* ctx) {
    PAIMON_RETURN_NOT_OK(ContextUtils::CheckOperatorContext(ctx, "commit"));

    // A table the caller already loaded says what it is, so nothing is read to find out.
    if (ctx->GetFormatTable() != nullptr) {
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<FormatTable> given_table,
                               FormatTable::Copy(ctx->GetFormatTable(), ctx->GetOptions()));
        return std::shared_ptr<Table>(given_table);
    }

    PAIMON_RETURN_NOT_OK(CheckVersionManagementImplemented(ctx->GetCatalog()));
    const std::string& root_path = ctx->GetRootPath();
    // The branch the context was built for, already validated by `CommitContextBuilder`.
    PAIMON_ASSIGN_OR_RAISE(std::string branch, BranchManager::ResolveBranch(
                                                   ctx->GetIdentifier(), ctx->GetOptions(),
                                                   /*explicit_branch=*/std::nullopt, "commit"));
    std::optional<Identifier> catalog_identifier;
    if (ctx->GetIdentifier()) {
        PAIMON_ASSIGN_OR_RAISE(
            Identifier branch_identifier,
            CatalogUtils::BranchIdentifier(ctx->GetIdentifier().value(), branch));
        catalog_identifier.emplace(std::move(branch_identifier));
    }
    if (ctx->GetCatalog() != nullptr && !catalog_identifier) {
        return Status::Invalid("a catalog commit requires a table identifier");
    }
    PAIMON_ASSIGN_OR_RAISE(
        CatalogOperatorMetadata operator_metadata,
        LoadCatalogOperatorMetadata(ctx->GetCatalog(), ctx->GetIdentifier(), catalog_identifier,
                                    branch, ctx->GetSpecificFileSystem(), /*fs_scheme_map=*/{}));
    const std::shared_ptr<FileSystem>& specific_fs = operator_metadata.specific_fs;
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<FileSystem> metadata_fs,
                           CoreOptions::ResolveFileSystem(ctx->GetOptions(), specific_fs));

    // A format table commits by renaming files into place, so it never reaches the snapshot path
    // below. The managed path here reads the commit's branch, so this reads the same one: the two
    // must not dispatch on different schemas.
    auto schema_manager = std::make_shared<SchemaManager>(metadata_fs, root_path, branch);
    std::shared_ptr<TableSchema> latest_schema;
    PAIMON_ASSIGN_OR_RAISE(
        std::shared_ptr<FormatTable> format_table,
        FormatTableLoader::TryLoad(metadata_fs, root_path, branch, ctx->GetOptions(),
                                   operator_metadata.catalog_table_schema, schema_manager.get(),
                                   &latest_schema));
    if (format_table != nullptr) {
        return std::shared_ptr<Table>(format_table);
    }
    if (latest_schema == nullptr) {
        return Status::Invalid(fmt::format("not found latest schema in branch {}", branch));
    }
    const std::shared_ptr<TableSchema>& schema = latest_schema;
    auto opts = schema->Options();
    for (const auto& [key, value] : ctx->GetOptions()) {
        opts[key] = value;
    }
    // The metadata paths below are built for this branch, so what reads through these options,
    // whose cache keys are scoped by it, has to read the same one.
    opts[Options::BRANCH] = branch;
    PAIMON_ASSIGN_OR_RAISE(CoreOptions options, CoreOptions::FromMap(opts, specific_fs));
    PAIMON_ASSIGN_OR_RAISE(
        std::shared_ptr<Table> table,
        ManagedTable(ctx->GetRootPath(), branch, schema, std::move(options), ctx->GetIdentifier(),
                     ctx->GetTableId(), {}, schema_manager));
    AttachPrefetchedRegistrationMetadata(table, ctx->GetCatalog(), catalog_identifier,
                                         operator_metadata.registration_metadata);
    return table;
}

namespace {

template <typename Context>
Result<std::shared_ptr<Table>> CreateReadTable(
    const Context* context, const std::string& branch,
    const std::map<std::string, std::string>& fs_scheme_map, bool precise_file_index,
    const std::string& operation) {
    if (context->GetFormatTable()) {
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<FormatTable> format_table,
                               FormatTable::Copy(context->GetFormatTable(), context->GetOptions()));
        return std::shared_ptr<Table>(format_table);
    }
    if (context->GetRealtimeContext()) {
        PAIMON_RETURN_NOT_OK(RealtimeUtils::ValidateBranch(branch));
    }
    const auto& path = context->GetPath();
    const auto& overrides = context->GetOptions();
    const auto& supplied = context->GetSpecificTableSchema();
    PAIMON_ASSIGN_OR_RAISE(
        std::shared_ptr<FileSystem> fs,
        CoreOptions::ResolveFileSystem(overrides, context->GetSpecificFileSystem(), fs_scheme_map));
    const std::shared_ptr<FileSystem>& context_fs = context->GetSpecificFileSystem();
    PAIMON_ASSIGN_OR_RAISE(std::optional<SystemTablePath> system_path,
                           SystemTableLoader::TryParsePath(path));
    if (system_path) {
        if (precise_file_index) {
            return Status::NotImplemented(
                "Precise file-index evaluation is not supported for system tables");
        }
        std::map<std::string, std::string> read_options;
        PAIMON_ASSIGN_OR_RAISE(
            read_options, CatalogUtils::ResolveSystemTableReadOptions(
                              context->GetCatalog(), context->GetIdentifier(), overrides, branch,
                              *system_path, operation, context_fs));
        PAIMON_ASSIGN_OR_RAISE(
            std::shared_ptr<SystemTable> system_table,
            SystemTableLoader::LoadFromPath(fs, path, read_options, fs_scheme_map, supplied));
        return std::shared_ptr<Table>(system_table);
    }

    PAIMON_ASSIGN_OR_RAISE(
        std::shared_ptr<TableSchema> schema,
        CatalogUtils::LoadReadSchema(context->GetCatalog(), context->GetIdentifier(), overrides,
                                     branch, fs, path, supplied, operation, context_fs));
    PAIMON_ASSIGN_OR_RAISE(
        std::shared_ptr<FormatTable> format_table,
        FormatTableLoader::TryCreate(fs, path, branch, overrides, schema,
                                     context->GetCatalog().get(), context->GetIdentifier()));
    if (format_table) {
        return std::shared_ptr<Table>(format_table);
    }
    auto options_map = schema->Options();
    for (const auto& [key, value] : overrides) {
        options_map[key] = value;
    }
    PAIMON_ASSIGN_OR_RAISE(
        std::string resolved_branch,
        BranchManager::ResolveBranch(std::nullopt, options_map, std::nullopt, operation));
    if (options_map.count(Options::BRANCH) != 0) {
        options_map[Options::BRANCH] = resolved_branch;
    }
    PAIMON_ASSIGN_OR_RAISE(
        CoreOptions options,
        CoreOptions::FromMap(options_map, context->GetSpecificFileSystem(), fs_scheme_map));
    return ManagedTable(path, resolved_branch, schema, std::move(options), context->GetIdentifier(),
                        std::nullopt, fs_scheme_map);
}

}  // namespace

Result<std::shared_ptr<Table>> TableFactory::Create(const ScanContext* context) {
    PAIMON_RETURN_NOT_OK(ContextUtils::CheckOperatorContext(context, "scan"));
    PAIMON_ASSIGN_OR_RAISE(
        std::string branch,
        BranchManager::ResolveBranch(std::nullopt, context->GetOptions(), std::nullopt, "scan"));
    return CreateReadTable(context, branch, {}, /*precise_file_index=*/false, "scan");
}

Result<std::shared_ptr<Table>> TableFactory::Create(const ReadContext* context) {
    PAIMON_RETURN_NOT_OK(ContextUtils::CheckOperatorContext(context, "read"));
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<Table> table,
                           CreateReadTable(context, context->GetBranch(),
                                           context->GetFileSystemSchemeToIdentifierMap(),
                                           context->EnablePreciseFileIndexEvaluate(), "read"));
    if (auto managed = std::dynamic_pointer_cast<FileStoreTable>(table)) {
        managed->loaded_from_read_context_ = true;
    }
    return table;
}

Result<std::unique_ptr<TableScan>> TableScan::Create(std::unique_ptr<ScanContext> context) {
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<Table> table, TableFactory::Create(context.get()));
    return table->NewScan(std::move(context));
}

Result<std::unique_ptr<TableScan>> TableScan::CreateForExternalRead(
    std::unique_ptr<ScanContext> context) {
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<Table> table, TableFactory::Create(context.get()));
    if (context->GetSpecificTableSchema()) {
        if (auto managed = std::dynamic_pointer_cast<FileStoreTable>(table)) {
            return managed->NewScan(std::shared_ptr<ScanContext>(std::move(context)),
                                    FileStoreTable::ScanOrigin::EXTERNAL_READ);
        }
    }
    return table->NewScan(std::move(context));
}

Result<std::unique_ptr<TableRead>> TableRead::Create(std::unique_ptr<ReadContext> context) {
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<Table> table, TableFactory::Create(context.get()));
    return table->NewRead(std::move(context));
}

Result<std::unique_ptr<FileStoreWrite>> FileStoreWrite::Create(
    std::unique_ptr<WriteContext> context) {
    PAIMON_RETURN_NOT_OK(ContextUtils::CheckOperatorContext(context, "write"));
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<Table> table, TableFactory::Create(context.get()));
    return table->NewWrite(std::move(context));
}

Result<std::unique_ptr<FileStoreCommit>> FileStoreCommit::Create(
    std::unique_ptr<CommitContext> context) {
    PAIMON_RETURN_NOT_OK(ContextUtils::CheckOperatorContext(context, "commit"));
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<Table> table, TableFactory::Create(context.get()));
    return table->NewCommit(std::move(context));
}

}  // namespace paimon
