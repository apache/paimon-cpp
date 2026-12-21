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

#pragma once

#include <map>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "paimon/catalog/catalog.h"
#include "paimon/core/catalog/query_auth_catalog.h"
#include "paimon/core/catalog/version_managed_catalog.h"
#include "paimon/logging.h"
#include "paimon/rest/rest_api.h"
#include "paimon/rest/rest_token_file_system.h"
#include "paimon/result.h"
#include "paimon/status.h"

struct ArrowSchema;

namespace paimon {
class SystemTable;
class FileSystem;
class TableSchema;

/// A catalog backed by a REST catalog server. Metadata operations are delegated to
/// `RestApi`; table data is accessed through the file system configured by the
/// server-merged options.
class RestCatalog : public Catalog, public VersionManagedCatalog, public QueryAuthCatalog {
 public:
    /// Creates the catalog: fetches and merges "/v1/config" from the server configured
    /// by `CatalogOptions::URI`, then builds the file system from the merged options.
    ///
    /// @param warehouse The warehouse identifier sent to the server; may be empty.
    /// @param fs_scheme_to_identifier_map Maps a URI scheme to the registered file system
    ///        identifier that serves it, used both for the catalog-level file system and for
    ///        the file systems built from per-table data tokens. Ignored when `file_system`
    ///        is supplied.
    static Result<std::unique_ptr<RestCatalog>> Create(
        const std::string& warehouse, const std::map<std::string, std::string>& options,
        const std::shared_ptr<FileSystem>& file_system,
        const RestHttpClient::Config& http_config = RestHttpClient::Config(),
        const std::map<std::string, std::string>& fs_scheme_to_identifier_map = {});

    Status CreateDatabase(const std::string& name,
                          const std::map<std::string, std::string>& options,
                          bool ignore_if_exists) override;
    Status CreateTable(const Identifier& identifier, ArrowSchema* c_schema,
                       const std::vector<std::string>& partition_keys,
                       const std::vector<std::string>& primary_keys,
                       const std::map<std::string, std::string>& options,
                       bool ignore_if_exists) override;
    Status DropDatabase(const std::string& name, bool ignore_if_not_exists, bool cascade) override;
    Status DropTable(const Identifier& identifier, bool ignore_if_not_exists) override;
    Status RenameTable(const Identifier& from_table, const Identifier& to_table,
                       bool ignore_if_not_exists) override;
    Result<std::vector<std::string>> ListDatabases() const override;
    Result<std::vector<std::string>> ListTables(const std::string& db_name) const override;
    Result<bool> DatabaseExists(const std::string& db_name) const override;
    Result<bool> TableExists(const Identifier& identifier) const override;
    Result<std::string> GetDatabaseLocation(const std::string& db_name) const override;
    Result<std::string> GetTableLocation(const Identifier& identifier) const override;
    Result<std::shared_ptr<Schema>> LoadTableSchema(const Identifier& identifier) const override;
    std::string GetRootPath() const override;
    std::shared_ptr<FileSystem> GetFileSystem() const override;
    /// Returns a file system that refreshes the temporary credentials the server issues
    /// for an internal table when `CatalogOptions::DATA_TOKEN_ENABLED` is set, and the
    /// catalog-level file system otherwise (including for external tables and global system
    /// tables). A file system the caller supplied to `Catalog::Create` is that catalog-level
    /// file system and is returned as-is, data tokens or not, so its own `CredentialProvider`
    /// keeps signing its accesses. When data tokens are enabled and no file system was supplied,
    /// this checks table metadata to distinguish external tables from internal ones; for an
    /// internal table, every call returns an instance bound to the table it was asked for whose
    /// credentials are loaded on the first access, sharing delegates through a bounded cache.
    Result<std::shared_ptr<FileSystem>> GetTableFileSystem(
        const Identifier& identifier) const override;
    Result<std::shared_ptr<Table>> GetTable(const Identifier& identifier) const override;
    Result<std::vector<SnapshotInfo>> ListSnapshots(const Identifier& identifier,
                                                    const std::string& branch) const override;
    Result<std::optional<SnapshotInfo>> GetLatestSnapshot(const Identifier& identifier,
                                                          const std::string& branch) const override;

    bool SupportsVersionManagement() const override {
        return true;
    }

    Result<std::optional<Snapshot>> LoadSnapshot(const Identifier& identifier) const override;

    Result<bool> CommitSnapshot(const Identifier& identifier,
                                const std::optional<std::string>& table_uuid,
                                const std::optional<std::string>& base_snapshot_uuid,
                                const Snapshot& snapshot,
                                const std::vector<PartitionStatistics>& statistics) override;

    /// Returns a `RestCommitLock` when the writer sets `Options::REST_COMMIT_ACQUIRE_LOCK`, which
    /// requires `Options::REST_COMMIT_LOCK_ENABLED` on the table, and null otherwise. No request
    /// is sent until a lease is acquired.
    Result<std::unique_ptr<CommitLock>> CreateCommitLock(
        const Identifier& identifier, const std::optional<std::string>& table_uuid,
        const std::string& commit_user, const CoreOptions& options) override;

    Result<bool> ManagesTableSnapshots(
        const Identifier& identifier, const std::optional<std::string>& table_uuid = std::nullopt,
        const std::optional<std::string>& root_path = std::nullopt) const override;

    Result<std::optional<TableRegistrationMetadata>> LoadTableRegistrationMetadata(
        const Identifier& identifier, bool need_file_system) const override;

    /// Loads the row filters and column masks of one query of a table from the server, mirroring
    /// Java `RESTCatalog.authTableQuery`. A 404 is `NotExist`, a 403 an `IOError` carrying a
    /// `RestErrorDetail` with the code, and a 501 `NotImplemented`. An external table, which Java
    /// reads without asking for rules, has none: the server is not asked for them.
    Result<std::shared_ptr<TableQueryAuthResult>> AuthTableQuery(
        const Identifier& identifier,
        const std::optional<std::vector<std::string>>& select) const override;

    /// Loads both from one `GetTable` response. When a non-main branch falls back to a confirmed
    /// external main table, reads the branch schema using `file_system` if supplied or `fs_`.
    Result<std::shared_ptr<Schema>> LoadTableSchemaAndLocation(
        const Identifier& identifier, std::string* location,
        const std::shared_ptr<FileSystem>& file_system = nullptr) const override;

    /// Options merged with the server side config.
    const std::map<std::string, std::string>& GetOptions() const override;

 protected:
    /// Loads the location and the schema from one `GetTable` response, so the table cannot be
    /// built from a location and a schema that two requests disagreed on.
    Result<std::shared_ptr<FormatTable>> LoadFormatTable(
        const Identifier& identifier) const override;

 private:
    Result<std::shared_ptr<SystemTable>> LoadSystemTable(
        const Identifier& identifier, const Identifier& load_identifier,
        const std::optional<std::string>& branch) const;
    RestCatalog(std::shared_ptr<RestApi> api, const std::shared_ptr<FileSystem>& fs,
                const std::string& warehouse, bool data_token_enabled, bool fs_explicitly_supplied,
                const std::map<std::string, std::string>& fs_scheme_to_identifier_map);

    /// Loads the schema and catalog table ID from the same response.
    /// Fills `table_path` with the table location when supplied.
    Result<std::shared_ptr<Schema>> LoadTableSchema(const Identifier& identifier,
                                                    std::string* table_id,
                                                    std::string* table_path) const;

    /// Loads the schema with table path, audit and branch options.
    /// Fills `table_path`, `table_id` and `is_external` when supplied.
    Result<std::shared_ptr<TableSchema>> LoadDataTableSchema(
        const Identifier& data_identifier, const std::optional<std::string>& branch,
        std::string* table_path, std::string* table_id, bool* is_external = nullptr) const;

    Result<std::shared_ptr<FileSystem>> GetTableFileSystem(const Identifier& load_identifier,
                                                           bool is_external) const;

    /// Loads table metadata for `load_identifier`. When a non-main branch returns a table-level
    /// 404 and the main table is registered as `isExternal: true`, falls back to returning the
    /// main table's registration metadata (location, UUID, and external flag) while callers still
    /// load the branch's actual schema and snapshots from the branch directory.
    Result<GetTableResponse> GetTableOrExternalMainTable(
        const Identifier& load_identifier, bool* fell_back_to_external_main = nullptr) const;

    /// Converts a `GetTableResponse` into a `TableSchema`, applying the table path, audit
    /// and branch options.
    static Result<std::unique_ptr<TableSchema>> ToTableSchema(
        const GetTableResponse& response, const std::optional<std::string>& branch);

    std::shared_ptr<RestApi> api_;
    std::shared_ptr<FileSystem> fs_;
    std::string warehouse_;
    /// Whether table data is accessed with the credentials the server issues per table.
    bool data_token_enabled_ = false;
    /// Whether `fs_` was supplied by the caller of `Catalog::Create` rather than built from
    /// the merged options. A supplied file system authenticates its own accesses and is used
    /// as-is, so it is handed out even when the server issues data tokens.
    bool fs_explicitly_supplied_ = false;
    /// The "table-default." options of the merged config, applied to `CreateTable`
    /// options when absent.
    std::map<std::string, std::string> table_default_options_;
    /// Maps a URI scheme to the registered file system identifier that serves it, passed to
    /// the file systems built from per-table data tokens so a data token access routes each
    /// scheme the same way the catalog-level file system does. Unused when the caller
    /// supplied a file system, which serves every scheme itself.
    std::map<std::string, std::string> fs_scheme_to_identifier_map_;
    /// The file systems of the data tokens, keyed by the credentials they were built from
    /// and shared by the data token file systems this catalog hands out. Only created when
    /// `data_token_enabled_` is set.
    std::shared_ptr<RestTokenFileSystemCache> token_fs_cache_;
    std::shared_ptr<Logger> logger_;
};

}  // namespace paimon
