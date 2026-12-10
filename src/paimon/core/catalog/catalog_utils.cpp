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

#include "paimon/core/catalog/catalog_utils.h"

#include <map>
#include <memory>
#include <optional>
#include <string>

#include "fmt/format.h"
#include "paimon/catalog/catalog.h"
#include "paimon/common/utils/path_util.h"
#include "paimon/common/utils/string_utils.h"
#include "paimon/core/catalog/query_auth_catalog.h"
#include "paimon/core/options/table_type.h"
#include "paimon/core/schema/schema_manager.h"
#include "paimon/core/schema/schema_validation.h"
#include "paimon/core/schema/table_schema.h"
#include "paimon/core/table/system/system_table.h"
#include "paimon/core/utils/branch_manager.h"
#include "paimon/defs.h"
#include "paimon/result.h"
#include "paimon/schema/schema.h"
#include "paimon/table/format/format_table.h"

namespace paimon {

namespace {

Status SystemTableError(const Identifier& identifier, const std::string& action) {
    return Status::Invalid(fmt::format("Cannot '{}' for system table '{}', please use data table.",
                                       action, identifier.ToString()));
}

bool SameLocation(const Path& left, const Path& right) {
    auto scheme = [](const Path& path) {
        std::string lower = StringUtils::ToLowerCase(path.scheme);
        return lower.empty() ? std::string("file") : lower;
    };
    auto authority = [](const Path& path, const std::string& normalized_scheme) {
        if (normalized_scheme == "file" &&
            (path.authority.empty() ||
             StringUtils::EqualsIgnoreCase(path.authority, "localhost"))) {
            return std::string();
        }
        return path.authority;
    };
    std::string left_scheme = scheme(left);
    std::string right_scheme = scheme(right);
    return left_scheme == right_scheme &&
           authority(left, left_scheme) == authority(right, right_scheme) &&
           left.path == right.path;
}

}  // namespace

bool CatalogUtils::IsSystemDatabase(const std::string& db_name) {
    return db_name == Catalog::SYSTEM_DATABASE_NAME;
}

Status CatalogUtils::CheckNotSystemDatabase(const std::string& db_name, const std::string& action) {
    if (IsSystemDatabase(db_name)) {
        return Status::Invalid(
            fmt::format("Cannot '{}' for system database '{}'.", action, db_name));
    }
    return Status::OK();
}

Status CatalogUtils::CheckNotSystemTable(const Identifier& identifier, const std::string& action) {
    // The system database is checked first so that an identifier of "sys" is rejected
    // without being parsed as a table name.
    if (IsSystemDatabase(identifier.GetDatabaseName())) {
        return SystemTableError(identifier, action);
    }
    PAIMON_ASSIGN_OR_RAISE(bool is_system_table, identifier.IsSystemTable());
    if (is_system_table) {
        return SystemTableError(identifier, action);
    }
    return Status::OK();
}

Result<Identifier> CatalogUtils::BranchIdentifier(const Identifier& identifier,
                                                  const std::string& branch) {
    PAIMON_ASSIGN_OR_RAISE(std::string data_table_name, identifier.GetDataTableName());
    return Identifier(identifier.GetDatabaseName(), data_table_name, branch);
}

Result<Identifier> CatalogUtils::ResolvedBranchIdentifier(const Identifier& identifier,
                                                          const std::string& branch) {
    if (IsSystemDatabase(identifier.GetDatabaseName())) {
        return identifier;
    }
    PAIMON_ASSIGN_OR_RAISE(std::optional<std::string> identifier_branch,
                           identifier.GetBranchName());
    if (identifier_branch) {
        return identifier;
    }
    PAIMON_ASSIGN_OR_RAISE(Identifier branch_identifier, BranchIdentifier(identifier, branch));
    PAIMON_ASSIGN_OR_RAISE(std::optional<std::string> system_table,
                           identifier.GetSystemTableName());
    if (!system_table) {
        return branch_identifier;
    }
    return Identifier(branch_identifier.GetDatabaseName(),
                      fmt::format("{}{}{}", branch_identifier.GetObjectName(),
                                  Identifier::kSystemTableSplitter, system_table.value()));
}

Result<bool> CatalogUtils::SameTableLocation(const std::string& left, const std::string& right) {
    PAIMON_ASSIGN_OR_RAISE(Path left_path, PathUtil::ToPath(left));
    PAIMON_ASSIGN_OR_RAISE(Path right_path, PathUtil::ToPath(right));
    return SameLocation(left_path, right_path);
}

Status CatalogUtils::CheckPathIsTableLocation(const Identifier& identifier,
                                              const Result<std::string>& location,
                                              const std::string& path,
                                              const std::string& operation) {
    if (!location.ok()) {
        return location.status().WithMessage(fmt::format(
            "Cannot check that {} is the location of table {}, whose query auth settings the {} "
            "applies: {}",
            path, identifier.GetFullName(), operation, location.status().message()));
    }
    PAIMON_ASSIGN_OR_RAISE(bool same_location, SameTableLocation(location.value(), path));
    if (!same_location) {
        return Status::Invalid(fmt::format(
            "The {} targets {}, but the catalog keeps table {}, whose query auth settings it would "
            "apply, at {}. Use the location the catalog returns for the table.",
            operation, path, identifier.GetFullName(), location.value()));
    }
    return Status::OK();
}

Status CatalogUtils::CheckNotBranch(const Identifier& identifier, const std::string& action) {
    PAIMON_ASSIGN_OR_RAISE(std::optional<std::string> branch, identifier.GetBranchName());
    if (branch) {
        return Status::Invalid(fmt::format(
            "Cannot '{}' for branch table '{}', please modify the table with the default branch.",
            action, identifier.ToString()));
    }
    return Status::OK();
}

Status CatalogUtils::CheckValidDatabaseName(const std::string& db_name) {
    return PathUtil::CheckSinglePathComponent("database", db_name);
}

Status CatalogUtils::CheckValidTableName(const Identifier& identifier) {
    PAIMON_ASSIGN_OR_RAISE(std::string data_table_name, identifier.GetDataTableName());
    PAIMON_RETURN_NOT_OK(PathUtil::CheckSinglePathComponent("table", data_table_name));
    PAIMON_ASSIGN_OR_RAISE(std::optional<std::string> branch, identifier.GetBranchName());
    if (branch) {
        // The branch of an identifier selects the same directory as the `branch` option, so both
        // go through the same check.
        PAIMON_RETURN_NOT_OK(BranchManager::CheckValidBranch(branch.value()));
    }
    PAIMON_ASSIGN_OR_RAISE(std::optional<std::string> system_table,
                           identifier.GetSystemTableName());
    if (system_table) {
        PAIMON_RETURN_NOT_OK(
            PathUtil::CheckSinglePathComponent("system table", system_table.value()));
    }
    return Status::OK();
}

Status CatalogUtils::CheckManagedTableType(const Identifier& identifier,
                                           const std::shared_ptr<Schema>& schema,
                                           const std::string& action) {
    std::shared_ptr<DataSchema> data_schema = std::dynamic_pointer_cast<DataSchema>(schema);
    if (data_schema == nullptr) {
        // Only a data table carries table options, so nothing else declares a table type.
        return Status::OK();
    }
    PAIMON_ASSIGN_OR_RAISE(TableType table_type,
                           TableTypeDefine::FromOptions(data_schema->Options()));
    if (table_type == TableType::FORMAT_TABLE) {
        return Status::Invalid(
            fmt::format("Cannot open format table '{}' as a Table in '{}', please use "
                        "'Catalog::GetFormatTable' or 'FormatTable::Create'.",
                        identifier.ToString(), action));
    }
    // A materialized table is a managed table that also carries the SQL it materializes.
    if (table_type != TableType::TABLE && table_type != TableType::MATERIALIZED_TABLE) {
        const std::map<std::string, std::string>& options = data_schema->Options();
        auto type_iter = options.find(Options::TYPE);
        return Status::NotImplemented(fmt::format(
            "Cannot open table '{}' in '{}': its '{}' is '{}', a table type paimon-cpp does not "
            "implement, and a managed table would promise snapshots it never had.",
            identifier.ToString(), action, Options::TYPE,
            type_iter == options.end() ? std::string() : type_iter->second));
    }
    return Status::OK();
}

Result<std::shared_ptr<FormatTable>> CatalogUtils::LoadFormatTableInTwoRequests(
    const Catalog& catalog, const Identifier& identifier, bool location_carries_paimon_metadata) {
    PAIMON_ASSIGN_OR_RAISE(std::string location, catalog.GetTableLocation(identifier));
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<Schema> schema, catalog.LoadTableSchema(identifier));
    std::shared_ptr<DataSchema> data_schema = std::dynamic_pointer_cast<DataSchema>(schema);
    if (data_schema == nullptr) {
        return Status::Invalid(fmt::format("{} is not a data table, so it cannot be a format table",
                                           identifier.GetFullName()));
    }
    return FormatTable::Create(catalog.GetFileSystem(), location, identifier, data_schema,
                               location_carries_paimon_metadata, /*dynamic_options=*/{});
}

Identifier CatalogUtils::IdentifierFromPath(const std::string& table_path,
                                            const std::string& branch) {
    const std::string name = PathUtil::GetName(table_path);
    const std::string parent = PathUtil::GetName(PathUtil::GetParentDirPath(table_path));
    const std::string suffix = Catalog::DB_SUFFIX;
    if (StringUtils::EndsWith(parent, suffix)) {
        return Identifier(parent.substr(0, parent.size() - suffix.size()), name, branch);
    }
    return Identifier(Identifier::kUnknownDatabase, name, branch);
}

namespace {

struct CatalogReadSchema {
    std::shared_ptr<DataSchema> schema;
    bool query_auth;
};

Result<CatalogReadSchema> LoadCatalogReadSchema(
    const std::shared_ptr<Catalog>& catalog, const Identifier& identifier,
    const std::map<std::string, std::string>& options, const std::string& branch,
    const std::string& path, const std::string& operation,
    const std::shared_ptr<FileSystem>& context_file_system) {
    PAIMON_RETURN_NOT_OK(BranchManager::CheckCatalogAddressableBranch(branch));
    PAIMON_ASSIGN_OR_RAISE(Identifier table_identifier,
                           CatalogUtils::BranchIdentifier(identifier, branch));
    // Fetch schema and location together when the catalog supports it.
    std::shared_ptr<Schema> schema;
    std::optional<std::string> location;
    if (const QueryAuthCatalog* auth_catalog = AsQueryAuthCatalog(catalog)) {
        PAIMON_ASSIGN_OR_RAISE(
            schema, auth_catalog->LoadTableSchemaAndLocation(table_identifier, &location.emplace(),
                                                             context_file_system));
    } else {
        PAIMON_ASSIGN_OR_RAISE(schema, catalog->LoadTableSchema(table_identifier));
    }
    auto data_schema = std::dynamic_pointer_cast<DataSchema>(schema);
    if (!data_schema) {
        return Status::Invalid(
            fmt::format("the catalog did not hand back a data table schema for {}",
                        table_identifier.ToString()));
    }
    PAIMON_ASSIGN_OR_RAISE(bool enabled,
                           SchemaValidation::QueryAuthReadEnabled(data_schema->Options(), options));
    // An authorized scan checks the location itself and its reader accepts only authorized splits.
    if (!enabled) {
        PAIMON_RETURN_NOT_OK(CatalogUtils::CheckPathIsTableLocation(
            table_identifier,
            location ? Result<std::string>(*location) : catalog->GetTableLocation(table_identifier),
            path, operation));
    }
    return CatalogReadSchema{data_schema, enabled};
}

Status CheckDataTableIdentifier(const std::optional<Identifier>& identifier,
                                const std::string& path, const std::string& operation) {
    if (!identifier) {
        return Status::Invalid("a catalog read requires a table identifier");
    }
    if (CatalogUtils::IsSystemDatabase(identifier->GetDatabaseName())) {
        return Status::Invalid(
            fmt::format("Catalog identifier {} names a global system table, but the {} targets {}. "
                        "Use the identifier of the data table being read.",
                        identifier->ToString(), operation, path));
    }
    return Status::OK();
}

}  // namespace

Result<std::shared_ptr<TableSchema>> CatalogUtils::LoadReadSchema(
    const std::shared_ptr<Catalog>& catalog, const std::optional<Identifier>& identifier,
    const std::map<std::string, std::string>& options, const std::string& branch,
    const std::shared_ptr<FileSystem>& file_system, const std::string& path,
    const std::optional<std::string>& supplied, const std::string& operation,
    const std::shared_ptr<FileSystem>& context_file_system) {
    if (catalog) {
        PAIMON_RETURN_NOT_OK(CheckDataTableIdentifier(identifier, path, operation));
    }
    if (supplied && BranchManager::IsMainBranch(branch)) {
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<TableSchema> schema,
                               TableSchema::CreateFromJson(*supplied));
        return schema;
    }
    if (catalog) {
        PAIMON_ASSIGN_OR_RAISE(CatalogReadSchema loaded,
                               LoadCatalogReadSchema(catalog, *identifier, options, branch, path,
                                                     operation, context_file_system));
        if (auto schema = std::dynamic_pointer_cast<TableSchema>(loaded.schema)) {
            return schema;
        }
        // External catalogs may implement only the public DataSchema interface.
        PAIMON_ASSIGN_OR_RAISE(std::string json, loaded.schema->GetJsonSchema());
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<TableSchema> schema,
                               TableSchema::CreateFromJson(json));
        return schema;
    }
    SchemaManager manager(file_system, path, branch);
    PAIMON_ASSIGN_OR_RAISE(std::optional<std::shared_ptr<TableSchema>> latest, manager.Latest());
    if (!latest) {
        return Status::Invalid("not found latest schema in branch ", branch, " at ", path);
    }
    return *latest;
}

Result<bool> CatalogUtils::FallbackBranchQueryAuthEnabled(
    const std::shared_ptr<Catalog>& catalog, const std::optional<Identifier>& identifier,
    const std::map<std::string, std::string>& options, const std::string& branch,
    const std::shared_ptr<FileSystem>& file_system, const std::string& path) {
    if (catalog) {
        PAIMON_RETURN_NOT_OK(CheckDataTableIdentifier(identifier, path, "read"));
        PAIMON_ASSIGN_OR_RAISE(CatalogReadSchema loaded,
                               LoadCatalogReadSchema(catalog, *identifier, options, branch, path,
                                                     "read", file_system));
        if (loaded.query_auth) {
            return true;
        }
    }
    SchemaManager manager(file_system, path, branch);
    PAIMON_ASSIGN_OR_RAISE(std::optional<std::shared_ptr<TableSchema>> latest, manager.Latest());
    if (!latest) {
        return false;
    }
    return SchemaValidation::QueryAuthReadEnabled((*latest)->Options(), options);
}

Result<std::map<std::string, std::string>> CatalogUtils::ResolveSystemTableReadOptions(
    const std::shared_ptr<Catalog>& catalog, const std::optional<Identifier>& identifier,
    const std::map<std::string, std::string>& options, const std::string& branch,
    const SystemTablePath& path, const std::string& operation,
    const std::shared_ptr<FileSystem>& context_file_system) {
    if (!catalog) {
        return options;
    }
    if (path.is_global) {
        if (!identifier || !IsSystemDatabase(identifier->GetDatabaseName())) {
            return Status::Invalid("Global system table sys.", path.system_table_name,
                                   " requires a catalog identifier in the sys database");
        }
        return options;
    }
    PAIMON_RETURN_NOT_OK(CheckDataTableIdentifier(identifier, path.table_path, operation));
    std::string read_branch = branch;
    if (path.branch) {
        std::map<std::string, std::string> named_branch;
        if (!BranchManager::IsMainBranch(branch)) {
            named_branch[Options::BRANCH] = branch;
        }
        PAIMON_ASSIGN_OR_RAISE(read_branch,
                               BranchManager::ResolveBranch(std::nullopt, named_branch, path.branch,
                                                            "system table read"));
    }
    PAIMON_ASSIGN_OR_RAISE(CatalogReadSchema loaded,
                           LoadCatalogReadSchema(catalog, *identifier, options, read_branch,
                                                 path.table_path, operation, context_file_system));
    auto read_options = options;
    if (loaded.query_auth) {
        read_options[Options::QUERY_AUTH_ENABLED] = "true";
    }
    return read_options;
}

}  // namespace paimon
