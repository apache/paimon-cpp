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

#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "fmt/format.h"
#include "paimon/catalog/catalog.h"
#include "paimon/catalog/identifier.h"
#include "paimon/common/utils/path_util.h"
#include "paimon/common/utils/string_utils.h"
#include "paimon/core/catalog/commit_lock.h"
#include "paimon/core/partition/partition_statistics.h"
#include "paimon/core/snapshot.h"
#include "paimon/fs/file_system.h"
#include "paimon/result.h"
#include "paimon/schema/schema.h"
#include "paimon/status.h"

namespace paimon {
class CoreOptions;

/// Table metadata loaded in one catalog round trip when constructing a writer or committer.
struct TableSnapshotMetadata {
    std::shared_ptr<FileSystem> file_system;
    std::shared_ptr<Schema> schema;
    std::string location;
    std::string uuid;
    bool manages_snapshots = true;
};

/// Normalizes a table path for registration comparison: bare local paths and local `file://`
/// URIs (with empty or `localhost` authority) compare by normalized local path, while remote
/// URIs lowercase the scheme and keep the authority as-is.
inline Result<std::string> NormalizeRegistrationPath(const std::string& path_str) {
    PAIMON_ASSIGN_OR_RAISE(Path path, PathUtil::ToPath(path_str));
    std::string scheme = StringUtils::ToLowerCase(path.scheme);
    if (scheme.empty() ||
        (scheme == "file" &&
         (path.authority.empty() || StringUtils::EqualsIgnoreCase(path.authority, "localhost")))) {
        return path.path;
    }
    return Path(scheme, path.authority, path.path).ToString();
}

/// Validates a writer or commit context's table UUID and root path against an external table's
/// current catalog registration before using file-system snapshots.
inline Status CheckExternalTableRegistration(const Identifier& identifier,
                                             const std::string& registered_uuid,
                                             const std::string& registered_path,
                                             const std::optional<std::string>& context_uuid,
                                             const std::optional<std::string>& context_path) {
    if (context_uuid && registered_uuid != context_uuid.value()) {
        return Status::Invalid(
            fmt::format("the commit context carries table id '{}' for table '{}', but the catalog "
                        "currently registers it with table id '{}'",
                        context_uuid.value(), identifier.GetFullName(),
                        registered_uuid.empty() ? "none" : registered_uuid));
    }
    if (context_path && !registered_path.empty()) {
        PAIMON_ASSIGN_OR_RAISE(std::string normalized_context_path,
                               NormalizeRegistrationPath(context_path.value()));
        PAIMON_ASSIGN_OR_RAISE(std::string normalized_registered_path,
                               NormalizeRegistrationPath(registered_path));
        if (normalized_context_path != normalized_registered_path) {
            return Status::Invalid(
                fmt::format("root path '{}' for table '{}' does not match the catalog's registered "
                            "location '{}'",
                            context_path.value(), identifier.GetFullName(), registered_path));
        }
    }
    return Status::OK();
}

/// Snapshot publication interface for catalogs returning true from `SupportsVersionManagement()`.
///
/// Kept internal because `Snapshot` and `PartitionStatistics` are not installed API types.
class VersionManagedCatalog {
 public:
    virtual ~VersionManagedCatalog() = default;

    /// Loads the current snapshot used as the base for commits.
    ///
    /// @param identifier Identifier (database and table name) of the table to read.
    /// @return The current snapshot, or null when the table has none yet.
    virtual Result<std::optional<Snapshot>> LoadSnapshot(const Identifier& identifier) const = 0;

    /// Atomically commits a snapshot if its table and base UUIDs match the catalog state.
    ///
    /// @param identifier Identifier (database and table name) of the table to commit to.
    /// @param table_uuid Catalog table UUID used to detect table recreation; null if unavailable.
    /// @param base_snapshot_uuid Base snapshot UUID; null for an absent or legacy snapshot.
    /// @param snapshot The snapshot to commit.
    /// @param statistics Partition statistics for this change.
    /// @return True on success, false on a conflict requiring rebase, or an error on failure.
    ///         Errors leave publication uncertain, so manifests must be preserved for recovery.
    virtual Result<bool> CommitSnapshot(const Identifier& identifier,
                                        const std::optional<std::string>& table_uuid,
                                        const std::optional<std::string>& base_snapshot_uuid,
                                        const Snapshot& snapshot,
                                        const std::vector<PartitionStatistics>& statistics) = 0;

    /// Creates the lock taken around each snapshot publication to a table or branch, mirroring
    /// Java `Catalog.createLock`.
    ///
    /// @param identifier Identifier of the table or branch the snapshots are published to.
    /// @param table_uuid Catalog UUID of the table or branch; null if unavailable.
    /// @param commit_user Commit user of the snapshots published under the lock.
    /// @param options Table options merged with the writer's dynamic options.
    /// @return The lock, or null when publication takes none.
    virtual Result<std::unique_ptr<CommitLock>> CreateCommitLock(
        const Identifier& identifier, const std::optional<std::string>& table_uuid,
        const std::string& commit_user, const CoreOptions& options) {
        return std::unique_ptr<CommitLock>();
    }

    /// Returns whether this catalog manages snapshots for `identifier`; external tables whose
    /// snapshots live in the table directory return false. When `table_uuid` or `root_path` is
    /// supplied for a table whose snapshots are not catalog-managed, implementations may verify
    /// them against the catalog's current registration.
    virtual Result<bool> ManagesTableSnapshots(
        const Identifier& identifier, const std::optional<std::string>& table_uuid = std::nullopt,
        const std::optional<std::string>& root_path = std::nullopt) const {
        return true;
    }

    /// Optionally loads a table's schema, file system, registration identity, and snapshot
    /// ownership in one metadata lookup. When `need_file_system` is false, `file_system` is left
    /// null in the returned metadata and the caller keeps its already-selected file system.
    /// Returning nullopt falls back to separate catalog calls.
    virtual Result<std::optional<TableSnapshotMetadata>> LoadTableSnapshotMetadata(
        const Identifier& identifier, bool need_file_system) const {
        return std::optional<TableSnapshotMetadata>();
    }
};

/// Returns version management only when the catalog both advertises and implements it.
inline VersionManagedCatalog* AsVersionManaged(const std::shared_ptr<Catalog>& catalog) {
    if (catalog == nullptr || !catalog->SupportsVersionManagement()) {
        return nullptr;
    }
    return dynamic_cast<VersionManagedCatalog*>(catalog.get());
}

/// Returns the version-managed catalog interface when `catalog` manages snapshots for `identifier`,
/// or null when snapshots live in the table directory.
inline Result<VersionManagedCatalog*> ResolveTableSnapshotCatalog(
    const std::shared_ptr<Catalog>& catalog, const std::optional<Identifier>& identifier,
    const std::optional<std::string>& table_uuid = std::nullopt,
    const std::optional<std::string>& root_path = std::nullopt) {
    VersionManagedCatalog* versioned = AsVersionManaged(catalog);
    if (versioned == nullptr) {
        return static_cast<VersionManagedCatalog*>(nullptr);
    }
    if (!identifier) {
        return Status::Invalid("a version-managed catalog requires a table identifier");
    }
    PAIMON_ASSIGN_OR_RAISE(bool manages_snapshots, versioned->ManagesTableSnapshots(
                                                       identifier.value(), table_uuid, root_path));
    if (!manages_snapshots) {
        return static_cast<VersionManagedCatalog*>(nullptr);
    }
    return versioned;
}

/// Prevents file-system fallback when a catalog advertises version management without implementing
/// it.
inline Status CheckVersionManagementImplemented(const std::shared_ptr<Catalog>& catalog) {
    if (catalog != nullptr && catalog->SupportsVersionManagement() &&
        dynamic_cast<VersionManagedCatalog*>(catalog.get()) == nullptr) {
        return Status::Invalid(
            "this catalog reports that it manages the versions of its tables but does not "
            "implement VersionManagedCatalog, so there is nothing to commit the snapshot to");
    }
    return Status::OK();
}

}  // namespace paimon
