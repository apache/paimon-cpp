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

#pragma once

#include <cstdint>
#include <map>
#include <memory>
#include <string>
#include <vector>

#include "paimon/core/core_options.h"
#include "paimon/core/schema/table_schema.h"
#include "paimon/result.h"
#include "paimon/status.h"
#include "paimon/visibility.h"

namespace arrow {
class DataType;
class Field;
class Schema;
}  // namespace arrow

namespace paimon {
class CoreOptions;
class DataField;
class DataSchema;
class FileSystem;
class TableSchema;

/// Validation utils for `TableSchema`.
class SchemaValidation {
 public:
    SchemaValidation() = delete;
    ~SchemaValidation() = delete;

    static Status ValidateTableSchema(const TableSchema& schema);

    static Status ValidateGeospatialKeys(const std::vector<DataField>& fields,
                                         const std::vector<std::string>& primary_keys,
                                         const std::vector<std::string>& partition_keys,
                                         const std::vector<std::string>& bucket_keys);

    /// Checks geospatial format and ordering restrictions against the effective table options.
    static Status ValidateGeospatialOptions(const std::vector<DataField>& fields,
                                            const std::map<std::string, std::string>& options);

    /// Validates real-time options after operation-specific options have been merged with the
    /// table schema options.
    static Status ValidateRealtime(const TableSchema& schema, const CoreOptions& options);

    /// Returns whether a read given `dynamic_options` of a table whose schema has
    /// `schema_options` enables `query-auth.enabled`. Fails when `dynamic_options` disable what
    /// `schema_options` enable.
    static Result<bool> QueryAuthReadEnabled(
        const std::map<std::string, std::string>& schema_options,
        const std::map<std::string, std::string>& dynamic_options);

    /// Refuses `what`, a way of reading a table that does not apply the catalog's row filters and
    /// column masks, when the schema or `dynamic_options` enable `query-auth.enabled`.
    /// `dynamic_options` cannot disable what the schema enables.
    static Status RejectQueryAuth(const TableSchema& schema,
                                  const std::map<std::string, std::string>& dynamic_options,
                                  const std::string& what);

    /// Checks the deliberately limited dedicated-vector write path, including runtime overrides.
    static Status ValidateVectorStore(const TableSchema& schema, const CoreOptions& options);

    /// Checks the options that select the snapshot a scan starts from against `scan.mode`, as Java
    /// `SchemaValidation#validateStartupMode` does, after operation-specific options have been
    /// merged with the table schema options: `from-snapshot`, `from-snapshot-full` and
    /// `from-timestamp` need exactly one of their own options and take none of the others, and
    /// any other mode takes none of them.
    static Status ValidateStartupMode(const CoreOptions& options);

    /// Validates a schema a table is about to be created from, whichever catalog is creating it.
    ///
    /// It picks the rules by the schema's `type` option: a format table owns no bucket, manifest
    /// or snapshot machinery, so only the structural invariants apply to it. A type this library
    /// cannot load at all is refused rather than persisted, since the table would look created
    /// and fail only when someone tried to open it.
    ///
    /// @param file_system The file system the table is being created on, already resolved, or
    ///        null to resolve it from the schema's options. Nothing here reads through it today;
    ///        passing it keeps validation from resolving a different one than creation uses.
    static Status ValidateNewTableSchema(const TableSchema& schema,
                                         const std::shared_ptr<FileSystem>& file_system);

    /// Validates the structural invariants every table shares, whatever its type: partition and
    /// primary key fields exist and are free of duplicates, key fields are primitive, and no field
    /// takes a reserved name.
    static Status ValidateGenericTableSchema(const TableSchema& schema);

    /// The same rules as `ValidateGenericTableSchema()`, for a schema this library did not
    /// create. A `DataSchema` names its field types through its arrow schema rather than through
    /// `DataField`s, which is the only reason this is a second entry point.
    static Status ValidateGenericDataSchema(const DataSchema& schema);

    /// Validates what a format table additionally requires, on top of
    /// `ValidateGenericTableSchema()`. It takes a `DataSchema` so that it can run both at creation
    /// and at `FormatTable::Create()`, where the schema may never have passed through creation
    /// here at all.
    ///
    /// @param effective_options The options the table will actually run with: the schema's own at
    ///        creation, and those with anything given at the call merged on top at
    ///        `FormatTable::Create()`. Passing the schema's alone would let an option given at the
    ///        call reach a table that refuses it in its schema.
    /// @param file_system The file system the caller already resolved, or null when it named one
    ///        through the options. Spares resolving `file-system` a second time, which would fail
    ///        for a caller that handed its own over rather than naming one.
    static Status ValidateFormatTableSchema(
        const DataSchema& schema, const std::map<std::string, std::string>& effective_options,
        const std::shared_ptr<FileSystem>& file_system);

    static Status ValidateFormatTableQueryAuth(const DataSchema& schema,
                                               const std::map<std::string, std::string>& options);

    static bool IsPostponeBucketTable(const TableSchema& schema, int32_t bucket);

    /// Validates an Arrow schema against the Vortex data-file type whitelist.
    static PAIMON_EXPORT Status
    ValidateVortexArrowSchema(const std::shared_ptr<arrow::Schema>& schema);

 private:
    static Status ValidateSupportedOptions(const CoreOptions& options);
    static Status ValidateNoDuplicateField(const std::vector<std::string>& field_names,
                                           const std::string& error_message_intro);
    /// The rules `ValidateGenericTableSchema()` and `ValidateGenericDataSchema()` share, on the
    /// fields both can hand over.
    static Status ValidateGenericSchema(const std::vector<DataField>& fields,
                                        const std::vector<std::string>& bucket_keys,
                                        const std::vector<std::string>& primary_keys,
                                        const std::vector<std::string>& partition_keys);
    static Status ValidateOnlyContainPrimitiveType(const std::vector<DataField>& fields,
                                                   const std::vector<std::string>& field_names,
                                                   const std::string& error_message_intro);
    static Status ValidateNotContainSpecificType(const std::vector<DataField>& fields,
                                                 const std::vector<std::string>& field_names);
    static Status ValidateBucket(const TableSchema& schema, const CoreOptions& options);
    static Status ValidateDefaultValues(const TableSchema& schema) {
        return Status::NotImplemented("validate default values not implemented");
    }
    static Status ValidateFieldsPrefix(const TableSchema& schema, const CoreOptions& options);
    static Status ValidateSequenceField(const TableSchema& schema, const CoreOptions& options);
    static Status ValidateSequenceGroup(const TableSchema& schema, const CoreOptions& options);
    static Status ValidateChangelogProducer(const TableSchema& schema, const CoreOptions& options);
    static Status ValidateForDeletionVectors(const CoreOptions& options);
    static Status ValidatePrimaryKeyBTreeIndexes(const TableSchema& schema,
                                                 const CoreOptions& options);
    static Status ValidateRowTracking(const TableSchema& table_schema, const CoreOptions& options);

    static Status ValidateBlobFields(const TableSchema& schema, const CoreOptions& options);

    static Status ValidateMosaicDataFields(const TableSchema& schema, const CoreOptions& options);

    static Status ValidateMosaicDataField(const std::shared_ptr<arrow::Field>& field);

    static Status ValidateLanceDataFields(const TableSchema& schema, const CoreOptions& options);

    static Status ValidateLanceDataField(const std::shared_ptr<arrow::Field>& field);

    static Status ValidateVortexDataFields(const TableSchema& schema, const CoreOptions& options);

    static Status ValidateVortexDataField(const std::shared_ptr<arrow::Field>& field);

    static Status ValidateMapStorageLayout(const TableSchema& schema, const CoreOptions& options);

    static Status ValidateVectorFields(const TableSchema& schema, const CoreOptions& options);

    static bool IsComplexType(const std::shared_ptr<arrow::Field>& field);
};

}  // namespace paimon
