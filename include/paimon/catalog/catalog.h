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

#include <chrono>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <variant>
#include <vector>

#include "paimon/catalog/identifier.h"
#include "paimon/result.h"
#include "paimon/snapshot/snapshot_info.h"
#include "paimon/status.h"
#include "paimon/type_fwd.h"
#include "paimon/visibility.h"

struct ArrowSchema;

namespace paimon {
// Tag name or snapshot id
using Instant = std::variant<std::string, int64_t>;

class Database;
class FormatTable;
class Table;
class View;
class Schema;
class Tag;
class Identifier;
/// This interface is responsible for reading and writing metadata such as database/table from a
/// paimon catalog.
class PAIMON_EXPORT Catalog : public std::enable_shared_from_this<Catalog> {
 public:
    static const char SYSTEM_DATABASE_NAME[];
    static const char SYSTEM_TABLE_SPLITTER[];
    static const char DB_SUFFIX[];
    static const char DB_LOCATION_PROP[];

    /// %Factory method for creating a `Catalog` instance.
    ///
    /// Dispatches through `CatalogFactory` using `CatalogOptions::METASTORE` (default
    /// `"filesystem"`), lowercased before lookup so custom catalogs registered with
    /// `REGISTER_PAIMON_FACTORY` can be selected via options.
    ///
    /// @param root_path Path to the root directory where the catalog is located. For the
    ///                  REST catalog (`CatalogOptions::METASTORE` set to "rest") this is
    ///                  instead the warehouse (instance) name registered on the server.
    /// @param options Configuration options for catalog initialization.
    /// @param file_system Specifies the file system for file operations.
    ///                    If not set, use default file system (configured in
    ///                    `Options::FILE_SYSTEM`)
    /// @param fs_scheme_to_identifier_map Maps a URI scheme (like "oss") to the registered file
    ///                    system identifier that serves it, so a catalog that resolves several
    ///                    schemes, including the file systems it builds from per-table data
    ///                    tokens, keeps routing each scheme to its backend. Ignored when
    ///                    `file_system` is supplied, which serves every scheme itself.
    /// @return A result containing a unique pointer to a `Catalog` instance, or an error status.
    /// @see CatalogFactory
    static Result<std::unique_ptr<Catalog>> Create(
        const std::string& root_path, const std::map<std::string, std::string>& options,
        const std::shared_ptr<FileSystem>& file_system = nullptr,
        const std::map<std::string, std::string>& fs_scheme_to_identifier_map = {});

    virtual ~Catalog() = default;

    /// Creates a database with the specified properties.
    ///
    /// @param name Name of the database to be created.
    /// @param options Additional properties associated with the database.
    /// @param ignore_if_exists If true, no action is taken if the database already exists.
    ///                         If false, an error status is returned if the database exists.
    /// @return A status indicating success or failure.
    virtual Status CreateDatabase(const std::string& name,
                                  const std::map<std::string, std::string>& options,
                                  bool ignore_if_exists) = 0;

    /// Creates a new table in the catalog.
    ///
    /// @note System tables cannot be created using this method.
    ///
    /// @param identifier Identifier of the table to be created.
    /// @param c_schema The schema of the table to be created.
    /// @param partition_keys List of columns that should be used as partition keys for the table.
    /// @param primary_keys List of columns that should be used as primary keys for the table.
    /// @param options Additional table-specific options.
    /// @param ignore_if_exists If true, no action is taken if the table already exists.
    ///                         If false, an error status is returned if the table exists.
    /// @return A status indicating success or failure.
    virtual Status CreateTable(const Identifier& identifier, ArrowSchema* c_schema,
                               const std::vector<std::string>& partition_keys,
                               const std::vector<std::string>& primary_keys,
                               const std::map<std::string, std::string>& options,
                               bool ignore_if_exists) = 0;

    /// Lists all the databases available in the catalog.
    ///
    /// @return A result containing a vector of database names, or an error status.
    virtual Result<std::vector<std::string>> ListDatabases() const = 0;

    /// Lists all the tables within a specified database.
    ///
    /// @note System tables will not be listed.
    ///
    /// @param db_name The name of the database to list tables from.
    /// @return A result containing a vector of table names in the specified database, or an error
    /// status.
    virtual Result<std::vector<std::string>> ListTables(const std::string& db_name) const = 0;

    /// Drops a database.
    ///
    /// @param name Name of the database to be dropped.
    /// @param ignore_if_not_exists If true, no action is taken if the database does not exist.
    /// @param cascade If true, drops all tables and functions in the database before dropping the
    /// database.
    /// @return A status indicating success or failure.
    virtual Status DropDatabase(const std::string& name, bool ignore_if_not_exists,
                                bool cascade) = 0;

    /// Drops a table.
    ///
    /// @param identifier Identifier of the table to drop.
    /// @param ignore_if_not_exists If true, no action is taken if the table does not exist.
    /// @return A status indicating success or failure.
    virtual Status DropTable(const Identifier& identifier, bool ignore_if_not_exists) = 0;

    /// Renames a table.
    ///
    /// @param from_table Current identifier of the table.
    /// @param to_table New identifier for the table.
    /// @param ignore_if_not_exists If true, no action is taken if the table does not exist.
    /// @return A status indicating success or failure.
    virtual Status RenameTable(const Identifier& from_table, const Identifier& to_table,
                               bool ignore_if_not_exists) = 0;

    /// Gets a managed, format or read-only system table.
    ///
    /// Global system tables (sys.*) retain the catalog for deferred reads. Before loading one,
    /// transfer the unique_ptr returned by Create() into a std::shared_ptr<Catalog>.
    /// GetTable() returns Invalid otherwise, even when TableExists() returns true.
    /// LoadTableSchema() does not require shared ownership.
    ///
    /// @param identifier Identifier of the table to get.
    /// @return A result containing the table, or an error status.
    virtual Result<std::shared_ptr<Table>> GetTable(const Identifier& identifier) const = 0;

    /// Checks whether a database with the specified name exists in the catalog.
    ///
    /// @param db_name The name of the database to check for existence.
    /// @return A result containing true if the database exists, false otherwise, or an error
    /// status.
    virtual Result<bool> DatabaseExists(const std::string& db_name) const = 0;

    /// Checks whether a table with the specified identifier exists in the catalog.
    ///
    /// @param identifier The identifier of the table to check for existence.
    /// @return A result containing true if the table exists, false otherwise, or an error status.
    virtual Result<bool> TableExists(const Identifier& identifier) const = 0;

    /// Returns the expected location of a specified database.
    ///
    /// @param db_name The name of the database to get the location for.
    /// @return A result containing the expected location of the database, or an error status on
    /// failure. An implementation that builds the location from the warehouse path, such as the
    /// file system catalog, answers without checking whether the database exists. One that resolves
    /// the location on a server, such as the REST catalog, propagates the server's error and so
    /// fails for a database that does not exist.
    virtual Result<std::string> GetDatabaseLocation(const std::string& db_name) const = 0;

    /// Returns the expected location of a specified table.
    ///
    /// @param identifier The table identifier containing database and table name.
    /// @return A result containing the expected location of the table, or an error status on
    /// failure. Whether a missing table is an error depends on the implementation, in the same way
    /// as for `GetDatabaseLocation`.
    virtual Result<std::string> GetTableLocation(const Identifier& identifier) const = 0;

    /// Returns the root path of the catalog.
    ///
    /// @return A string representing the root path of the catalog.
    virtual std::string GetRootPath() const = 0;

    /// Returns the file system used by the catalog.
    ///
    /// @return A shared pointer to the file system instance.
    virtual std::shared_ptr<FileSystem> GetFileSystem() const = 0;

    /// Returns the file system used to access the data of a specified table.
    ///
    /// @note A catalog that hands out per-table temporary credentials returns a file
    ///       system that refreshes them, so the returned instance must be used for the
    ///       table it was requested for. Pass it to `ReadContextBuilder::WithFileSystem`,
    ///       `ScanContextBuilder::WithFileSystem` or `WriteContextBuilder::WithFileSystem`,
    ///       or let a builder request it for you through `ReadContextBuilder::WithCatalog`,
    ///       `ScanContextBuilder::WithCatalog`, `WriteContextBuilder::WithCatalog` or
    ///       `CommitContextBuilder::WithCatalog`.
    ///
    /// @param identifier The identifier (database and table name) of the table.
    /// @return A shared pointer to the file system instance; the catalog-level file system
    ///         by default.
    virtual Result<std::shared_ptr<FileSystem>> GetTableFileSystem(
        const Identifier& identifier) const {
        return GetFileSystem();
    }

    /// Returns the catalog-level options that were passed during catalog creation.
    ///
    /// @return A const reference to the map of catalog options (key-value pairs).
    virtual const std::map<std::string, std::string>& GetOptions() const = 0;

    /// Loads the latest schema of a specified table.
    ///
    /// @note System tables will not be supported.
    ///
    /// @param identifier The identifier (database and table name) of the table to load.
    /// @return A result containing table schema if the table exists, or an error status on failure.
    virtual Result<std::shared_ptr<Schema>> LoadTableSchema(const Identifier& identifier) const = 0;

    /// Lists all snapshots of the specified table, ordered by snapshot id.
    ///
    /// @param identifier The identifier (database and table name) of the table.
    /// @param branch Branch name; empty string means the main branch.
    /// @return A result containing a vector of SnapshotInfo ordered by
    ///         snapshot id ascending, or an error status.
    virtual Result<std::vector<SnapshotInfo>> ListSnapshots(
        const Identifier& identifier, const std::string& branch = "") const = 0;

    /// Gets the latest snapshot of the specified table without loading its snapshot history.
    ///
    /// @param identifier The identifier (database and table name) of the table.
    /// @param branch Branch name; empty string means the main branch.
    /// @return A result containing the latest SnapshotInfo, nullopt if there are no snapshots,
    ///         or an error status.
    virtual Result<std::optional<SnapshotInfo>> GetLatestSnapshot(
        const Identifier& identifier, const std::string& branch = "") const = 0;

    /// Returns whether this catalog publishes snapshots through catalog commits. Defaults to false.
    /// @note Implementations returning true must also implement the internal
    /// `VersionManagedCatalog`.
    virtual bool SupportsVersionManagement() const;

    /// Gets a format table: a directory of data files laid out like a standard Hive table.
    ///
    /// Returns the concrete format-table interface. `GetTable()` also loads format tables
    /// through the common Table interface. Legacy context builders accept this typed handle.
    ///
    /// @param identifier Identifier of the table to get.
    /// @return A result containing the format table, or an error status if the table does not
    /// exist or its `type` option is not `format-table`.
    Result<std::shared_ptr<FormatTable>> GetFormatTable(const Identifier& identifier) const;

 protected:
    /// Loads `identifier` as a format table, which is what `GetFormatTable()` hands back.
    ///
    /// The default reads the location and the schema through the virtuals above - two requests
    /// that can disagree - and treats every directory below the location as table content. An
    /// override answers both questions directly: whether location and schema come back in one
    /// round trip, and whether this catalog keeps the table's metadata under the table path.
    ///
    /// @param identifier Identifier of the table to load.
    /// @return A result containing the format table, or an error status if the table does not
    /// exist or its `type` option is not `format-table`.
    virtual Result<std::shared_ptr<FormatTable>> LoadFormatTable(
        const Identifier& identifier) const;
};

}  // namespace paimon
