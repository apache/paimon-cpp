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

#include "paimon/core/schema/schema_validation.h"

#include <algorithm>
#include <cassert>
#include <cmath>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <sstream>
#include <unordered_map>
#include <unordered_set>
#include <utility>

#include "arrow/c/bridge.h"
#include "arrow/c/helpers.h"
#include "arrow/type.h"
#include "fmt/format.h"
#include "fmt/ranges.h"
#include "paimon/common/data/blob_defs.h"
#include "paimon/common/data/blob_utils.h"
#include "paimon/common/data/shredding/map_shared_shredding_utils.h"
#include "paimon/common/data/variant/variant_type_utils.h"
#include "paimon/common/global_index/btree/btree_defs.h"
#include "paimon/common/options/memory_size.h"
#include "paimon/common/table/special_fields.h"
#include "paimon/common/types/data_field.h"
#include "paimon/common/types/geospatial_type.h"
#include "paimon/common/utils/arrow/status_utils.h"
#include "paimon/common/utils/arrow/vector_utils.h"
#include "paimon/common/utils/binary_row_partition_computer.h"
#include "paimon/common/utils/checked_cast.h"
#include "paimon/common/utils/object_utils.h"
#include "paimon/common/utils/options_utils.h"
#include "paimon/common/utils/preconditions.h"
#include "paimon/common/utils/scope_guard.h"
#include "paimon/common/utils/string_utils.h"
#include "paimon/core/core_options.h"
#include "paimon/core/index/pk/primary_key_index_definition.h"
#include "paimon/core/index/pk/primary_key_index_definitions.h"
#include "paimon/core/options/changelog_producer.h"
#include "paimon/core/options/expire_config.h"
#include "paimon/core/options/map_storage_layout.h"
#include "paimon/core/options/table_type.h"
#include "paimon/core/realtime/realtime_utils.h"
#include "paimon/core/schema/arrow_schema_validator.h"
#include "paimon/core/schema/table_schema.h"
#include "paimon/core/table/bucket_mode.h"
#include "paimon/core/utils/branch_manager.h"
#include "paimon/defs.h"
#include "paimon/format/file_format.h"
#include "paimon/options/merge_engine.h"
#include "paimon/result.h"
#include "paimon/table/format/format_table.h"
#include "paimon/table/source/startup_mode.h"

namespace paimon {
namespace {

bool ContainsBlobField(const std::shared_ptr<arrow::Field>& field) {
    if (BlobUtils::IsBlobField(field)) {
        return true;
    }
    const std::shared_ptr<arrow::DataType>& type = field->type();
    if (type->id() == arrow::Type::STRUCT) {
        for (const auto& child : type->fields()) {
            if (ContainsBlobField(child)) {
                return true;
            }
        }
    } else if (type->id() == arrow::Type::LIST) {
        return ContainsBlobField(type->fields().front());
    } else if (type->id() == arrow::Type::MAP) {
        const auto& map_type = checked_cast<const arrow::MapType&>(*type);
        return ContainsBlobField(map_type.key_field()) || ContainsBlobField(map_type.item_field());
    }
    return false;
}

Status ValidateSharedShreddingCompression(const std::string& option_key,
                                          const std::string& compression) {
    std::string normalized = StringUtils::ToLowerCase(compression);
    if (normalized != "none" && normalized != "lz4" && normalized != "zstd") {
        return Status::Invalid(fmt::format(
            "MAP shared-shredding only supports none/lz4/zstd compression, but {} is {}.",
            option_key, compression));
    }
    return Status::OK();
}

Status ValidateSharedShreddingFileFormat(const std::string& option_key,
                                         const std::string& file_format) {
    std::string normalized = StringUtils::ToLowerCase(file_format);
    if (normalized != "parquet" && normalized != "orc") {
        return Status::Invalid(fmt::format(
            "MAP shared-shredding only supports parquet/orc file formats, but {} is {}.",
            option_key, file_format));
    }
    return Status::OK();
}

Status ValidateVectorFileFormat(const std::string& option_key, const std::string& file_format) {
    if (!StringUtils::EqualsIgnoreCase(file_format, "parquet") &&
        !StringUtils::EqualsIgnoreCase(file_format, "lance") &&
        !StringUtils::EqualsIgnoreCase(file_format, "vortex")) {
        return Status::Invalid(fmt::format(
            "VECTOR currently only supports parquet/lance/vortex data files, but {} is {}.",
            option_key, file_format));
    }
    return Status::OK();
}

Status ValidatePerLevelOption(
    const std::map<std::string, std::string>& options, const std::string& option_key,
    const std::function<Status(const std::string&, const std::string&)>& validator) {
    auto it = options.find(option_key);
    if (it == options.end() || it->second.empty()) {
        return Status::OK();
    }
    auto entries = StringUtils::Split(it->second, std::string(","));
    for (const std::string& entry : entries) {
        auto level_and_value = StringUtils::Split(entry, std::string(":"));
        if (level_and_value.size() == 2) {
            PAIMON_RETURN_NOT_OK(
                validator(option_key + "." + level_and_value[0], level_and_value[1]));
        }
    }
    return Status::OK();
}

Status ValidateVectorComparatorField(const TableSchema& schema, const std::string& field_name,
                                     const std::string& role) {
    PAIMON_ASSIGN_OR_RAISE(DataField field, schema.GetField(field_name));
    if (VectorUtils::ContainsVectorField(field.ArrowField())) {
        return Status::Invalid(
            fmt::format("VECTOR field '{}' cannot be used as {}.", field_name, role));
    }
    return Status::OK();
}

bool IsSupportedBTreeIndexType(const std::shared_ptr<arrow::DataType>& type) {
    switch (type->id()) {
        case arrow::Type::BOOL:
        case arrow::Type::INT8:
        case arrow::Type::INT16:
        case arrow::Type::INT32:
        case arrow::Type::INT64:
        case arrow::Type::FLOAT:
        case arrow::Type::DOUBLE:
        case arrow::Type::STRING:
        case arrow::Type::DATE32:
        case arrow::Type::TIMESTAMP:
        case arrow::Type::DECIMAL128:
            return true;
        default:
            return false;
    }
}

Status ValidateBTreeIndexerOptions(const std::map<std::string, std::string>& options) {
    PAIMON_ASSIGN_OR_RAISE(std::string cache_size, OptionsUtils::GetValueFromMap<std::string>(
                                                       options, BtreeDefs::kBtreeIndexCacheSize,
                                                       BtreeDefs::kDefaultBtreeIndexCacheSize));
    Result<int64_t> parsed_cache_size = MemorySize::ParseBytes(cache_size);
    if (!parsed_cache_size.ok()) {
        return parsed_cache_size.status().WithMessage(fmt::format(
            "Invalid BTree cache size '{}': {}", cache_size, parsed_cache_size.status().message()));
    }
    PAIMON_ASSIGN_OR_RAISE(
        double high_priority_pool_ratio,
        OptionsUtils::GetValueFromMap<double>(options, BtreeDefs::kBtreeIndexHighPriorityPoolRatio,
                                              BtreeDefs::kDefaultBtreeIndexHighPriorityPoolRatio));
    if (!std::isfinite(high_priority_pool_ratio) || high_priority_pool_ratio < 0.0 ||
        high_priority_pool_ratio >= 1.0) {
        return Status::Invalid("The BTree high priority pool ratio should be in the range [0, 1).");
    }
    return Status::OK();
}

/// Java `SchemaValidation#checkExactOneOptionExistInMode`.
Status CheckExactOneOptionExistInMode(const std::map<std::string, std::string>& options,
                                      const StartupMode& mode,
                                      const std::vector<std::string>& keys) {
    auto set_count = std::count_if(keys.begin(), keys.end(), [&options](const std::string& key) {
        return options.count(key) > 0;
    });
    if (set_count != 1) {
        return Status::Invalid(fmt::format("must set only one key in [{}] when you use {} for {}",
                                           fmt::join(keys, ","), mode.ToString(),
                                           Options::SCAN_MODE));
    }
    return Status::OK();
}

/// Java `SchemaValidation#checkOptionsConflict`.
Status CheckOptionsConflict(const std::map<std::string, std::string>& options,
                            const std::vector<std::string>& illegal_keys,
                            const std::vector<std::string>& legal_keys) {
    for (const auto& key : illegal_keys) {
        if (options.count(key) > 0) {
            return Status::Invalid(fmt::format("[{}] must be null when you set [{}]", key,
                                               fmt::join(legal_keys, ",")));
        }
    }
    return Status::OK();
}

}  // namespace

bool SchemaValidation::IsComplexType(const std::shared_ptr<arrow::Field>& field) {
    arrow::Type::type arrow_type_id = field->type()->id();
    return (arrow_type_id == arrow::Type::TIMESTAMP || arrow_type_id == arrow::Type::DECIMAL128 ||
            BlobUtils::IsBlobField(field));
}

Status SchemaValidation::ValidateGeospatialKeys(const std::vector<DataField>& fields,
                                                const std::vector<std::string>& primary_keys,
                                                const std::vector<std::string>& partition_keys,
                                                const std::vector<std::string>& bucket_keys) {
    if (primary_keys.empty() && partition_keys.empty() && bucket_keys.empty()) {
        return Status::OK();
    }
    for (const auto& field : fields) {
        if (GeospatialType::ContainsGeospatial(*field.ArrowField())) {
            for (const auto* keys : {&primary_keys, &partition_keys, &bucket_keys}) {
                if (std::find(keys->begin(), keys->end(), field.Name()) != keys->end()) {
                    return Status::Invalid(
                        "GEOMETRY/GEOGRAPHY field cannot be a primary, partition or bucket key: ",
                        field.Name());
                }
            }
        }
    }
    return Status::OK();
}

Status SchemaValidation::ValidateGeospatialOptions(
    const std::vector<DataField>& fields, const std::map<std::string, std::string>& options) {
    std::set<std::string> geospatial_names;
    for (const auto& field : fields) {
        if (GeospatialType::ContainsGeospatial(*field.ArrowField())) {
            geospatial_names.insert(field.Name());
        }
    }
    if (geospatial_names.empty()) {
        return Status::OK();
    }

    auto validate_format = [](const std::string& key, const std::string& format) -> Status {
        if (!StringUtils::EqualsIgnoreCase(format, "parquet")) {
            return Status::Invalid(fmt::format(
                "GEOMETRY/GEOGRAPHY only supports parquet data files, but {} is {}.", key, format));
        }
        return Status::OK();
    };
    for (const char* key : {Options::FILE_FORMAT, Options::CHANGELOG_FILE_FORMAT}) {
        auto it = options.find(key);
        if (it != options.end()) {
            PAIMON_RETURN_NOT_OK(validate_format(key, it->second));
        }
    }
    PAIMON_RETURN_NOT_OK(
        ValidatePerLevelOption(options, Options::FILE_FORMAT_PER_LEVEL, validate_format));
    auto validate_ordering = [&](const std::string& columns, const std::string& role) -> Status {
        for (auto name : StringUtils::Split(columns, Options::FIELDS_SEPARATOR)) {
            StringUtils::Trim(&name);
            if (geospatial_names.count(name)) {
                return Status::Invalid(
                    fmt::format("GEOMETRY/GEOGRAPHY field '{}' cannot be used in {}.", name, role));
            }
        }
        return Status::OK();
    };
    for (const char* key :
         {Options::BUCKET_KEY, Options::SEQUENCE_FIELD, "clustering.columns", "sort.columns"}) {
        auto it = options.find(key);
        if (it != options.end()) {
            PAIMON_RETURN_NOT_OK(validate_ordering(it->second, key));
        }
    }
    for (const auto& group : CoreOptions::ParseFieldsSequenceGroups(options)) {
        PAIMON_RETURN_NOT_OK(validate_ordering(group.first, "a sequence group ordering key"));
    }
    return Status::OK();
}

Status SchemaValidation::ValidateGenericSchema(const std::vector<DataField>& fields,
                                               const std::vector<std::string>& bucket_keys,
                                               const std::vector<std::string>& primary_keys,
                                               const std::vector<std::string>& partition_keys) {
    PAIMON_RETURN_NOT_OK(ValidateGeospatialKeys(fields, primary_keys, partition_keys, bucket_keys));
    std::vector<std::string> field_names;
    field_names.reserve(fields.size());
    for (const DataField& field : fields) {
        field_names.push_back(field.Name());
    }
    PAIMON_RETURN_NOT_OK(ValidateNoDuplicateField(bucket_keys, "bucket key"));
    PAIMON_RETURN_NOT_OK(ValidateNoDuplicateField(primary_keys, "primary key"));
    PAIMON_RETURN_NOT_OK(ValidateNoDuplicateField(partition_keys, "partition key"));
    PAIMON_RETURN_NOT_OK(Preconditions::CheckState(
        ObjectUtils::ContainsAll(field_names, partition_keys),
        "Table column {} should include all partition fields {}", field_names, partition_keys));
    PAIMON_RETURN_NOT_OK(Preconditions::CheckState(
        ObjectUtils::ContainsAll(field_names, primary_keys),
        "Table column {} should include all primary key constraint {}", field_names, primary_keys));
    for (const auto& field_name : field_names) {
        if (SpecialFields::IsSystemField(field_name)) {
            return Status::Invalid(
                fmt::format("field name '{}' in schema cannot be special field.", field_name));
        }
    }
    PAIMON_RETURN_NOT_OK(ValidateOnlyContainPrimitiveType(fields, primary_keys, "primary key"));
    PAIMON_RETURN_NOT_OK(ValidateOnlyContainPrimitiveType(fields, partition_keys, "partition"));
    // TODO(lisizhuo.lsz): C++ Paimon do not support timestamp & decimal & float & double type in
    // partition keys for now.
    PAIMON_RETURN_NOT_OK(ValidateNotContainSpecificType(fields, partition_keys));
    return Status::OK();
}

Status SchemaValidation::ValidateNewTableSchema(const TableSchema& schema,
                                                const std::shared_ptr<FileSystem>& file_system) {
    const std::map<std::string, std::string>& options = schema.Options();
    PAIMON_ASSIGN_OR_RAISE(TableType table_type, TableTypeDefine::FromOptions(options));
    if (table_type != TableType::TABLE && table_type != TableType::MATERIALIZED_TABLE &&
        table_type != TableType::FORMAT_TABLE) {
        // Quoted back rather than re-rendered from `table_type`, so the message says what was
        // actually asked for.
        auto type_iter = options.find(Options::TYPE);
        return Status::NotImplemented(fmt::format(
            "Cannot create a table whose '{}' is '{}': paimon-cpp does not implement this table "
            "type.",
            Options::TYPE, type_iter == options.end() ? std::string() : type_iter->second));
    }
    if (table_type == TableType::FORMAT_TABLE) {
        PAIMON_RETURN_NOT_OK(ValidateGenericTableSchema(schema));
        // At creation the schema's own options are the only ones there are. The caller's file
        // system is passed through rather than resolved again from them, so validation runs
        // against the one the table is about to be created on.
        return ValidateFormatTableSchema(schema, schema.Options(), file_system);
    }
    return ValidateTableSchema(schema);
}

Status SchemaValidation::ValidateGenericTableSchema(const TableSchema& schema) {
    return ValidateGenericSchema(schema.Fields(), schema.BucketKeys(), schema.PrimaryKeys(),
                                 schema.PartitionKeys());
}

Status SchemaValidation::ValidateGenericDataSchema(const DataSchema& schema) {
    // A `DataSchema` names its field types through its arrow schema rather than through
    // `DataField`s, so they are converted back and the same rules run on them.
    PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<::ArrowSchema> c_schema, schema.GetArrowSchema());
    ScopeGuard schema_guard([&c_schema]() { ArrowSchemaRelease(c_schema.get()); });
    PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(std::shared_ptr<arrow::Schema> arrow_schema,
                                      arrow::ImportSchema(c_schema.get()));
    PAIMON_ASSIGN_OR_RAISE(std::vector<DataField> fields,
                           DataField::ConvertArrowSchemaToDataFields(arrow_schema));
    return ValidateGenericSchema(fields, schema.BucketKeys(), schema.PrimaryKeys(),
                                 schema.PartitionKeys());
}

Status SchemaValidation::ValidateFormatTableQueryAuth(
    const DataSchema& schema, const std::map<std::string, std::string>& options) {
    PAIMON_ASSIGN_OR_RAISE(
        bool schema_enabled,
        OptionsUtils::GetValueFromMap<bool>(schema.Options(), Options::QUERY_AUTH_ENABLED, false));
    PAIMON_ASSIGN_OR_RAISE(bool enabled, OptionsUtils::GetValueFromMap<bool>(
                                             options, Options::QUERY_AUTH_ENABLED, false));
    if (schema_enabled || enabled) {
        return Status::Invalid(fmt::format(
            "{} is not supported on a format table: its read does not apply row filters or column "
            "masks.",
            Options::QUERY_AUTH_ENABLED));
    }
    return Status::OK();
}

Status SchemaValidation::ValidateFormatTableSchema(
    const DataSchema& schema, const std::map<std::string, std::string>& effective_options,
    const std::shared_ptr<FileSystem>& file_system) {
    // Runs both when the table is created and when it is opened: creation alone would let a
    // schema written elsewhere through, and opening alone would persist a table nothing can load.
    if (!schema.PrimaryKeys().empty()) {
        return Status::Invalid(
            "Cannot define primary keys for a format table: a directory of data files records no "
            "row identity to merge on.");
    }

    PAIMON_ASSIGN_OR_RAISE(std::string file_format,
                           OptionsUtils::GetValueFromMap<std::string>(
                               effective_options, Options::FILE_FORMAT, "parquet"));
    // Before `CoreOptions`, which resolves `file.format` through the format factories and would
    // fail with a missing-factory error where this names the format. The parsed value is not
    // kept; this only has to fail for a format nothing here can read.
    PAIMON_RETURN_NOT_OK(FormatTable::ParseFormat(file_format));

    PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<::ArrowSchema> c_schema, schema.GetArrowSchema());
    ScopeGuard schema_guard([&c_schema]() { ArrowSchemaRelease(c_schema.get()); });
    PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(std::shared_ptr<arrow::Schema> arrow_schema,
                                      arrow::ImportSchema(c_schema.get()));
    PAIMON_ASSIGN_OR_RAISE(std::vector<DataField> fields,
                           DataField::ConvertArrowSchemaToDataFields(arrow_schema));
    PAIMON_RETURN_NOT_OK(ValidateGeospatialOptions(fields, effective_options));

    // The remaining options are read through `CoreOptions`, so a default only ever changes in one
    // place. `target-file-row-num` is validated there, so it needs no check of its own here.
    PAIMON_ASSIGN_OR_RAISE(CoreOptions core_options,
                           CoreOptions::FromMap(effective_options, file_system));
    if (core_options.RealtimeEnabled() || core_options.RealtimeSpillEnabled() ||
        !core_options.GetRealtimeDeduplicateKeyFields().empty()) {
        return Status::Invalid("a format table does not support real-time options");
    }

    PAIMON_RETURN_NOT_OK(ValidateFormatTableQueryAuth(schema, effective_options));

    // A format table has no branches: its data is the files under its one location, which is
    // where a read or a write would go whatever this named. Refused wherever the option comes
    // from - the schema, a catalog that parsed `tbl$branch_dev`, or one call's options - rather
    // than quietly ignored, which is the answer `WithBranch()` already gives.
    // Normalized first, since an empty value names the main branch rather than a branch of its own.
    const std::string branch = BranchManager::NormalizeBranch(core_options.GetBranch());
    if (branch != BranchManager::DEFAULT_MAIN_BRANCH) {
        return Status::Invalid(fmt::format("a format table has no branches, so '{}' cannot be '{}'",
                                           Options::BRANCH, branch));
    }

    if (core_options.FormatTablePartitionOnlyValueInPath() && schema.PartitionKeys().empty()) {
        return Status::Invalid(
            "Cannot set 'format-table.partition-path-only-value' on a table with no partition "
            "keys: the layout names a directory by its partition value alone.");
    }

    // A table of nothing but partition columns leaves a write nothing to write and a read no
    // column to count rows by.
    if (!schema.PartitionKeys().empty() &&
        schema.PartitionKeys().size() == schema.FieldNames().size()) {
        return Status::Invalid(
            "A format table cannot be partitioned by every one of its columns: the data files "
            "would hold nothing, since partition values live in the directory names.");
    }

    // A partition value makes the round trip through its column type on the way to a directory
    // name and back, so a type that cannot leaves a table nothing can read or write. Checked by
    // building the computer that does the round trip, not by listing the types it accepts, which
    // would be a second list to keep in step.
    if (!schema.PartitionKeys().empty()) {
        Result<std::unique_ptr<BinaryRowPartitionComputer>> partition_computer =
            BinaryRowPartitionComputer::Create(
                schema.PartitionKeys(), arrow_schema, core_options.GetPartitionDefaultName(),
                core_options.LegacyPartitionNameEnabled(), GetDefaultPool());
        if (!partition_computer.ok()) {
            return Status(partition_computer.status().code(),
                          fmt::format("a format table cannot be partitioned by these columns: {}",
                                      partition_computer.status().message()));
        }
    }

    if (core_options.MetastorePartitionedTable()) {
        return Status::NotImplemented(
            "'metastore.partitioned-table' is not supported by paimon-cpp yet: its partitions "
            "would come from the catalog rather than from the directories a scan here reads.");
    }
    return Status::OK();
}

Status SchemaValidation::ValidateSupportedOptions(const CoreOptions& options) {
    if (options.DataEvolutionNestedFieldEnabled()) {
        return Status::NotImplemented(fmt::format("Paimon C++ only supports {}=false",
                                                  Options::DATA_EVOLUTION_NESTED_FIELD_ENABLED));
    }
    if (options.DataEvolutionWriteColsOptimizationEnabled()) {
        return Status::NotImplemented(
            fmt::format("Paimon C++ only supports {}=false",
                        Options::DATA_EVOLUTION_WRITE_COLS_OPTIMIZATION_ENABLED));
    }
    if (options.PkClusteringOverrideEnabled()) {
        return Status::NotImplemented(
            fmt::format("Paimon C++ only supports {}=false", Options::PK_CLUSTERING_OVERRIDE));
    }
    return Status::OK();
}

Status SchemaValidation::ValidateTableSchema(const TableSchema& schema) {
    PAIMON_RETURN_NOT_OK(ValidateGenericTableSchema(schema));
    PAIMON_RETURN_NOT_OK(ValidateGeospatialOptions(schema.Fields(), schema.Options()));

    PAIMON_ASSIGN_OR_RAISE(CoreOptions options,
                           CoreOptions::FromMap(schema.Options(), /*specified_file_system=*/nullptr,
                                                /*fs_scheme_to_identifier_map=*/{}, &schema));
    PAIMON_RETURN_NOT_OK(ValidateSupportedOptions(options));
    PAIMON_RETURN_NOT_OK(ValidateBucket(schema, options));
    PAIMON_RETURN_NOT_OK(ValidateRealtime(schema, options));
    // PAIMON_RETURN_NOT_OK(ValidateDefaultValues(schema));
    // PAIMON_RETURN_NOT_OK(ValidateStartupMode(options));
    PAIMON_RETURN_NOT_OK(ValidateFieldsPrefix(schema, options));
    PAIMON_RETURN_NOT_OK(ValidateSequenceField(schema, options));
    PAIMON_RETURN_NOT_OK(ValidateSequenceGroup(schema, options));
    PAIMON_RETURN_NOT_OK(ValidateChangelogProducer(schema, options));

    PAIMON_RETURN_NOT_OK(Preconditions::CheckState(
        options.GetExpireConfig().GetSnapshotRetainMin() > 0,
        std::string(Options::SNAPSHOT_NUM_RETAINED_MIN) + " should be at least 1"));
    PAIMON_RETURN_NOT_OK(Preconditions::CheckState(
        options.GetExpireConfig().GetSnapshotRetainMin() <=
            options.GetExpireConfig().GetSnapshotRetainMax(),
        std::string(Options::SNAPSHOT_NUM_RETAINED_MIN) + " should not be larger than " +
            std::string(Options::SNAPSHOT_NUM_RETAINED_MAX)));

    // TODO(yonghao.fyh): check changelog num retain
    // TODO(yonghao.fyh): support file format validate data fields
    // TODO(yonghao.fyh): check streaming read overwrite
    // TODO(yonghao.fyh): check 'partition.expiration-time'
    // TODO(yonghao.fyh): check 'rowkind.field'
    if (options.DeletionVectorsEnabled()) {
        PAIMON_RETURN_NOT_OK(ValidateForDeletionVectors(options));
    }
    PAIMON_RETURN_NOT_OK(ValidatePrimaryKeyBTreeIndexes(schema, options));

    PAIMON_RETURN_NOT_OK(ValidateRowTracking(schema, options));
    PAIMON_RETURN_NOT_OK(ValidateBlobFields(schema, options));
    PAIMON_RETURN_NOT_OK(ValidateMosaicDataFields(schema, options));
    PAIMON_RETURN_NOT_OK(ValidateLanceDataFields(schema, options));
    PAIMON_RETURN_NOT_OK(ValidateVortexDataFields(schema, options));
    PAIMON_RETURN_NOT_OK(ValidateMapStorageLayout(schema, options));
    PAIMON_RETURN_NOT_OK(ValidateVectorFields(schema, options));
    PAIMON_RETURN_NOT_OK(ValidateVectorStore(schema, options));
    return Status::OK();
}

Status SchemaValidation::ValidateNoDuplicateField(const std::vector<std::string>& field_names,
                                                  const std::string& error_message_intro) {
    auto duplicate_field_names = ObjectUtils::DuplicateItems(field_names);
    PAIMON_RETURN_NOT_OK(Preconditions::CheckState(
        duplicate_field_names.empty(),
        fmt::format("{} [{}] must not contain duplicate fields. Found: [{}]", error_message_intro,
                    fmt::join(field_names, ", "), fmt::join(duplicate_field_names, ", "))));
    return Status::OK();
}

Status SchemaValidation::ValidateOnlyContainPrimitiveType(
    const std::vector<DataField>& fields, const std::vector<std::string>& field_names,
    const std::string& error_message_intro) {
    if (field_names.empty()) {
        return Status::OK();
    }
    std::unordered_map<std::string, std::shared_ptr<arrow::DataType>> fields_map;
    for (const auto& field : fields) {
        fields_map[field.Name()] = field.Type();
    }
    for (const auto& field_name : field_names) {
        auto it = fields_map.find(field_name);
        if (it != fields_map.end()) {
            auto data_type = it->second;
            if (ArrowSchemaValidator::IsNestedType(data_type)) {
                return Status::Invalid(fmt::format("The type {} in {} field {} is unsupported",
                                                   data_type->ToString(), error_message_intro,
                                                   it->first));
            }
        } else {
            assert(false);
            return Status::Invalid(
                fmt::format("unexpected error, field {} not found in fields map", field_name));
        }
    }
    return Status::OK();
}

Status SchemaValidation::ValidateNotContainSpecificType(
    const std::vector<DataField>& fields, const std::vector<std::string>& field_names) {
    if (field_names.empty()) {
        return Status::OK();
    }
    std::unordered_map<std::string, std::shared_ptr<arrow::Field>> fields_map;
    for (const auto& field : fields) {
        fields_map[field.Name()] = field.ArrowField();
    }
    for (const auto& field_name : field_names) {
        auto it = fields_map.find(field_name);
        if (it != fields_map.end()) {
            auto field = it->second;
            if (IsComplexType(field)) {
                return Status::Invalid(
                    fmt::format("partition field {} cannot be TIMESTAMP/DECIMAL/BLOB", field_name));
            }
            if (field->type()->id() == arrow::Type::FLOAT ||
                field->type()->id() == arrow::Type::DOUBLE) {
                return Status::Invalid(
                    fmt::format("partition field {} cannot be FLOAT/DOUBLE", field_name));
            }
        } else {
            assert(false);
            return Status::Invalid(fmt::format(
                "unexpected error, partition field {} not found in schema", field_name));
        }
    }
    return Status::OK();
}

bool SchemaValidation::IsPostponeBucketTable(const TableSchema& schema, int32_t bucket) {
    return !schema.PrimaryKeys().empty() && bucket == BucketModeDefine::POSTPONE_BUCKET;
}

Status SchemaValidation::ValidateBucket(const TableSchema& schema, const CoreOptions& options) {
    int32_t bucket = options.GetBucket();
    if (bucket == -1) {
        if (options.ToMap().count(Options::BUCKET_KEY)) {
            return Status::Invalid(
                fmt::format("Cannot define '{}' with bucket -1, please specify a bucket number.",
                            Options::BUCKET_KEY));
        }
        if (schema.PrimaryKeys().empty() &&
            options.ToMap().count("full-compaction.delta-commits")) {
            return Status::Invalid(
                "AppendOnlyTable of unware or dynamic bucket does not support "
                "'full-compaction.delta-commits'");
        }
    } else if (bucket < 1 && !IsPostponeBucketTable(schema, bucket)) {
        return Status::Invalid("The number of buckets needs to be greater than 0.");
    } else {
        if (schema.CrossPartitionUpdate()) {
            return Status::Invalid(fmt::format(
                "You should use dynamic bucket (bucket = -1) mode in cross partition update case "
                "(Primary key constraint '{}' not include all partition fields '{}').",
                fmt::join(schema.PrimaryKeys(), ", "), fmt::join(schema.PartitionKeys(), ", ")));
        }
        if (schema.PrimaryKeys().empty() && schema.BucketKeys().empty()) {
            return Status::Invalid("You should define a 'bucket-key' for bucketed append mode.");
        }
        if (!schema.BucketKeys().empty()) {
            std::vector<std::string> bucket_keys = schema.BucketKeys();
            std::vector<std::string> nested_fields;

            for (const auto& field : schema.Fields()) {
                if (std::find(bucket_keys.begin(), bucket_keys.end(), field.Name()) !=
                        bucket_keys.end() &&
                    ArrowSchemaValidator::IsNestedType(field.Type())) {
                    nested_fields.push_back(field.Name());
                }
            }

            if (!nested_fields.empty()) {
                return Status::Invalid(fmt::format(
                    "Nested type cannot be in bucket-key, in your table these keys are: {}",
                    fmt::join(nested_fields, ", ")));
            }
        }
    }
    return Status::OK();
}

Status SchemaValidation::ValidateChangelogProducer(const TableSchema& schema,
                                                   const CoreOptions& options) {
    ChangelogProducer changelog_producer = options.GetChangelogProducer();
    if (schema.PrimaryKeys().empty() && changelog_producer != ChangelogProducer::NONE) {
        return Status::Invalid(
            fmt::format("Can not set {} on table without primary keys, please define primary keys.",
                        Options::CHANGELOG_PRODUCER));
    }

    bool row_deduplicate = options.ChangelogRowDeduplicate();
    const std::vector<std::string>& ignore_fields =
        options.GetChangelogRowDeduplicateIgnoreFields();
    PAIMON_RETURN_NOT_OK(Preconditions::CheckState(
        ignore_fields.empty() || row_deduplicate, "'{}' is only valid when '{}' is true.",
        Options::CHANGELOG_PRODUCER_ROW_DEDUPLICATE_IGNORE_FIELDS,
        Options::CHANGELOG_PRODUCER_ROW_DEDUPLICATE));
    PAIMON_RETURN_NOT_OK(Preconditions::CheckState(
        ObjectUtils::ContainsAll(schema.FieldNames(), ignore_fields),
        "Fields {} configured in '{}' can not be found in table schema.", ignore_fields,
        Options::CHANGELOG_PRODUCER_ROW_DEDUPLICATE_IGNORE_FIELDS));
    PAIMON_RETURN_NOT_OK(Preconditions::CheckState(
        !row_deduplicate || changelog_producer == ChangelogProducer::LOOKUP ||
            changelog_producer == ChangelogProducer::FULL_COMPACTION,
        "'{}' is only valid for 'lookup' or 'full-compaction' changelog producer.",
        Options::CHANGELOG_PRODUCER_ROW_DEDUPLICATE));
    return Preconditions::CheckState(
        options.GetMergeEngine() != MergeEngine::FIRST_ROW ||
            changelog_producer == ChangelogProducer::NONE ||
            changelog_producer == ChangelogProducer::LOOKUP,
        "Only support 'none' and 'lookup' changelog-producer on FIRST_ROW merge engine");
}

Status SchemaValidation::ValidateForDeletionVectors(const CoreOptions& options) {
    PAIMON_RETURN_NOT_OK(Preconditions::CheckState(
        options.GetChangelogProducer() == ChangelogProducer::NONE ||
            options.GetChangelogProducer() == ChangelogProducer::INPUT ||
            options.GetChangelogProducer() == ChangelogProducer::LOOKUP,
        "Deletion vectors mode is only supported for NONE/INPUT/LOOKUP changelog producer now."));
    return Preconditions::CheckState(
        options.GetMergeEngine() != MergeEngine::FIRST_ROW,
        "First row merge engine does not need deletion vectors because there is "
        "no deletion of old data in this merge engine.");
}

Status SchemaValidation::ValidatePrimaryKeyBTreeIndexes(const TableSchema& schema,
                                                        const CoreOptions& options) {
    std::vector<std::string> index_columns = options.GetPrimaryKeyBTreeIndexColumns();
    if (index_columns.empty()) {
        return Status::OK();
    }

    PAIMON_ASSIGN_OR_RAISE(PrimaryKeyIndexDefinitions definitions,
                           PrimaryKeyIndexDefinitions::Create(schema));
    if (!options.DeletionVectorsEnabled()) {
        return Status::Invalid(
            "Primary-key BTree indexes require deletion-vectors.enabled = true.");
    }
    if (schema.PrimaryKeys().empty()) {
        return Status::Invalid("Primary-key BTree indexes require a primary-key table.");
    }
    if (options.GetBucket() <= 0 && !IsPostponeBucketTable(schema, options.GetBucket())) {
        return Status::Invalid(
            fmt::format("Primary-key BTree indexes require fixed or postpone bucket mode "
                        "(bucket > 0 or bucket = -2), but bucket is {}.",
                        options.GetBucket()));
    }
    if (options.DeletionVectorsMergeOnRead()) {
        return Status::Invalid(
            "Primary-key BTree indexes require deletion-vectors.merge-on-read = false.");
    }
    if (options.PkClusteringOverrideEnabled()) {
        return Status::Invalid(
            "pk-clustering-override is currently unsupported by the C++ commit path, including "
            "tables with primary-key BTree indexes.");
    }

    for (const std::string& column : index_columns) {
        auto field_iter =
            std::find_if(schema.Fields().begin(), schema.Fields().end(),
                         [&column](const DataField& field) { return field.Name() == column; });
        if (field_iter == schema.Fields().end()) {
            return Status::Invalid(fmt::format("{} entry '{}' must reference an existing column.",
                                               Options::PK_BTREE_INDEX_COLUMNS, column));
        }
        if (!IsSupportedBTreeIndexType(field_iter->Type())) {
            return Status::Invalid(fmt::format("{} entry '{}' has unsupported type {}.",
                                               Options::PK_BTREE_INDEX_COLUMNS, column,
                                               field_iter->Type()->ToString()));
        }
    }
    for (const PrimaryKeyIndexDefinition& definition : definitions.Definitions()) {
        if (definition.GetFamily() == PrimaryKeyIndexDefinition::Family::BTREE) {
            PAIMON_RETURN_NOT_OK(ValidateBTreeIndexerOptions(definition.Options()));
        }
    }
    return Status::OK();
}

Result<bool> SchemaValidation::QueryAuthReadEnabled(
    const std::map<std::string, std::string>& schema_options,
    const std::map<std::string, std::string>& dynamic_options) {
    PAIMON_ASSIGN_OR_RAISE(
        bool schema_enabled,
        OptionsUtils::GetValueFromMap<bool>(schema_options, Options::QUERY_AUTH_ENABLED, false));
    PAIMON_ASSIGN_OR_RAISE(bool enabled,
                           OptionsUtils::GetValueFromMap<bool>(
                               dynamic_options, Options::QUERY_AUTH_ENABLED, schema_enabled));
    if (schema_enabled && !enabled) {
        return Status::Invalid(fmt::format("Option '{}' is not allowed to be disabled dynamically",
                                           Options::QUERY_AUTH_ENABLED));
    }
    return enabled;
}

Status SchemaValidation::RejectQueryAuth(const TableSchema& schema,
                                         const std::map<std::string, std::string>& dynamic_options,
                                         const std::string& what) {
    PAIMON_ASSIGN_OR_RAISE(bool enabled, QueryAuthReadEnabled(schema.Options(), dynamic_options));
    if (!enabled) {
        return Status::OK();
    }
    return Status::NotImplemented(
        fmt::format("{} is not supported on a table with '{}=true': it would not apply the row "
                    "filters and column masks the catalog defines for the table.",
                    what, Options::QUERY_AUTH_ENABLED));
}

Status SchemaValidation::ValidateRealtime(const TableSchema& schema, const CoreOptions& options) {
    const std::vector<std::string>& deduplicate_key_fields =
        options.GetRealtimeDeduplicateKeyFields();
    if (!options.RealtimeEnabled()) {
        PAIMON_RETURN_NOT_OK(Preconditions::CheckState(
            deduplicate_key_fields.empty(), "'{}' requires '{}=true'.",
            Options::REALTIME_DEDUPLICATE_KEY_FIELDS, Options::REALTIME_ENABLED));
        return Preconditions::CheckState(
            !options.RealtimeSpillEnabled(), "'{}' requires '{}=true'.",
            Options::REALTIME_SPILL_ENABLED, Options::REALTIME_ENABLED);
    }

    PAIMON_RETURN_NOT_OK(Preconditions::CheckState(
        options.GetBucket() > 0, "Real-time mode requires a fixed positive bucket count."));
    PAIMON_RETURN_NOT_OK(Preconditions::CheckState(
        !options.DataEvolutionEnabled(), "Real-time mode does not support data evolution."));

    if (deduplicate_key_fields.empty()) {
        return Status::OK();
    }

    PAIMON_RETURN_NOT_OK(
        Preconditions::CheckState(schema.PrimaryKeys().empty(),
                                  "'{}' is only supported on append tables without primary keys.",
                                  Options::REALTIME_DEDUPLICATE_KEY_FIELDS));
    PAIMON_RETURN_NOT_OK(Preconditions::CheckState(
        options.DeletionVectorsEnabled(),
        "Real-time deduplicate mode requires 'deletion-vectors.enabled=true'."));
    // Bitmap64 deletion vectors bypass the exact file-index visibility filter.
    PAIMON_RETURN_NOT_OK(Preconditions::CheckState(
        !options.DeletionVectorsBitmap64(),
        "Real-time deduplicate mode does not support 'deletion-vectors.bitmap64=true'."));
    const std::shared_ptr<arrow::Schema> arrow_schema =
        DataField::ConvertDataFieldsToArrowSchema(schema.Fields());
    PAIMON_RETURN_NOT_OK(
        RealtimeUtils::ValidateDeduplicateSchema(arrow_schema, deduplicate_key_fields));
    PAIMON_RETURN_NOT_OK(Preconditions::CheckState(
        !schema.BucketKeys().empty() &&
            ObjectUtils::ContainsAll(deduplicate_key_fields, schema.BucketKeys()),
        "Real-time deduplicate mode requires bucket-key to use only deduplicate key fields."));
    return RealtimeUtils::ValidateDeduplicateFileIndex(options);
}

Status SchemaValidation::ValidateSequenceGroup(const TableSchema& schema,
                                               const CoreOptions& options) {
    std::unordered_map<std::string, std::set<std::string>> fields2_group;
    auto sequence_groups_map = options.GetFieldsSequenceGroups();
    const std::vector<std::string>& field_names = schema.FieldNames();
    for (const auto& [k, v] : sequence_groups_map) {
        std::vector<std::string> sequence_field_names =
            StringUtils::Split(k, Options::FIELDS_SEPARATOR);
        for (const auto& sequence_field_name : sequence_field_names) {
            if (std::find(field_names.begin(), field_names.end(), sequence_field_name) ==
                field_names.end()) {
                return Status::Invalid(
                    fmt::format("The sequence field group: {} can not be found in table schema.",
                                sequence_field_name));
            }
            PAIMON_RETURN_NOT_OK(ValidateVectorComparatorField(schema, sequence_field_name,
                                                               "a sequence-group ordering field"));
        }

        for (const auto& field : StringUtils::Split(v, Options::FIELDS_SEPARATOR)) {
            if (std::find(field_names.begin(), field_names.end(), field) == field_names.end()) {
                return Status::Invalid(
                    fmt::format("Field {} can not be found in table schema.", field));
            }

            if (fields2_group.count(field)) {
                std::vector<std::vector<std::string>> sequence_groups;
                sequence_groups.emplace_back(fields2_group[field].begin(),
                                             fields2_group[field].end());
                sequence_groups.push_back(sequence_field_names);

                std::ostringstream sequence_groups_msg;
                for (const auto& group : sequence_groups) {
                    sequence_groups_msg << "{";
                    for (const auto& group_field : group) {
                        sequence_groups_msg << group_field << " ";
                    }
                    sequence_groups_msg << "} ";
                }
                return Status::Invalid(
                    fmt::format("Field {} is defined repeatedly by multiple groups: {}.", field,
                                sequence_groups_msg.str()));
            }
            fields2_group[field].insert(sequence_field_names.begin(), sequence_field_names.end());
        }
    }

    std::set<std::string> illegal_group;
    for (const auto& group : fields2_group) {
        for (const auto& field : group.second) {
            PAIMON_ASSIGN_OR_RAISE(std::optional<std::string> agg_func,
                                   options.GetFieldAggFunc(field));
            if (agg_func) {
                illegal_group.insert(field);
            }
        }
    }

    if (!illegal_group.empty()) {
        std::ostringstream illegal_group_msg;
        illegal_group_msg << "Should not define aggregation function on sequence group: ";
        for (const auto& field : illegal_group) {
            illegal_group_msg << field << " ";
        }
        return Status::Invalid(illegal_group_msg.str());
    }
    return Status::OK();
}

Status SchemaValidation::ValidateSequenceField(const TableSchema& schema,
                                               const CoreOptions& options) {
    std::vector<std::string> sequence_field = options.GetSequenceField();
    if (!sequence_field.empty()) {
        // Create field count map
        std::unordered_map<std::string, int> field_count;
        for (const auto& field : sequence_field) {
            field_count[field]++;
        }

        const auto& field_names = schema.FieldNames();
        for (const auto& field : sequence_field) {
            PAIMON_RETURN_NOT_OK(Preconditions::CheckState(
                std::find(field_names.begin(), field_names.end(), field) != field_names.end(),
                fmt::format("Sequence field: '{}' cannot be found in table schema.", field)));
            PAIMON_RETURN_NOT_OK(ValidateVectorComparatorField(schema, field, "a sequence field"));

            PAIMON_ASSIGN_OR_RAISE(std::optional<std::string> agg_func,
                                   options.GetFieldAggFunc(field));
            PAIMON_RETURN_NOT_OK(Preconditions::CheckState(
                agg_func == std::nullopt,
                fmt::format("Should not define aggregation on sequence field: '{}'.", field)));

            PAIMON_RETURN_NOT_OK(Preconditions::CheckState(
                field_count[field] == 1, "Sequence field '" + field + "' is defined repeatedly."));
        }

        // Check for FIRST_ROW merge engine
        if (options.GetMergeEngine() == MergeEngine::FIRST_ROW) {
            return Status::Invalid(
                "Do not support using sequence field on FIRST_ROW merge engine.");
        }

        // Check for cross partition update
        if (schema.CrossPartitionUpdate()) {
            return Status::Invalid(fmt::format(
                "You cannot use sequence.field in cross partition update case (Primary "
                "key constraint '{}'  not including all partition fields '{}').",
                fmt::join(schema.PrimaryKeys(), ", "), fmt::join(schema.PartitionKeys(), ", ")));
        }
    }
    return Status::OK();
}

Status SchemaValidation::ValidateFieldsPrefix(const TableSchema& schema,
                                              const CoreOptions& options) {
    const auto& field_names = schema.FieldNames();
    const auto& options_map = options.ToMap();
    for (const auto& [k, v] : options_map) {
        if (StringUtils::StartsWith(k, Options::FIELDS_PREFIX)) {
            std::vector<std::string> cols = StringUtils::Split(k, ".");
            if (cols.size() < 2) {
                return Status::Invalid("invalid options key " + k);
            }
            std::vector<std::string> fields =
                StringUtils::Split(cols[1], Options::FIELDS_SEPARATOR);
            for (const auto& field : fields) {
                PAIMON_RETURN_NOT_OK(Preconditions::CheckState(
                    Options::DEFAULT_AGG_FUNCTION == field ||
                        std::find(field_names.begin(), field_names.end(), field) !=
                            field_names.end(),
                    "Field " + field + " can not be found in table schema."));
            }
        }
    }
    return Status::OK();
}

Status SchemaValidation::ValidateRowTracking(const TableSchema& table_schema,
                                             const CoreOptions& options) {
    bool row_tracking_enabled = options.RowTrackingEnabled();
    if (row_tracking_enabled) {
        PAIMON_RETURN_NOT_OK(Preconditions::CheckState(
            options.GetBucket() == -1,
            "Cannot define {} for row tracking table, it only support bucket = -1",
            Options::BUCKET));
        PAIMON_RETURN_NOT_OK(
            Preconditions::CheckState(table_schema.PrimaryKeys().empty(),
                                      "Cannot define primary key for row tracking table"));
    }
    if (options.DataEvolutionEnabled()) {
        PAIMON_RETURN_NOT_OK(Preconditions::CheckState(
            row_tracking_enabled, "Data evolution config must enabled with row-tracking.enabled"));
    }

    std::vector<std::string> blob_names;
    for (const auto& field : table_schema.Fields()) {
        if (BlobUtils::IsAnyBlobField(field.ArrowField())) {
            blob_names.push_back(field.Name());
        }
    }
    if (!blob_names.empty()) {
        // Validate blob fields cannot be partition keys
        for (const auto& blob_field_name : blob_names) {
            if (std::find(table_schema.PartitionKeys().begin(), table_schema.PartitionKeys().end(),
                          blob_field_name) != table_schema.PartitionKeys().end()) {
                return Status::Invalid(
                    fmt::format("Blob field {} cannot be a partition key.", blob_field_name));
            }
        }

        // Validate data evolution must be enabled when blob-field is configured
        PAIMON_RETURN_NOT_OK(Preconditions::CheckState(
            options.DataEvolutionEnabled(),
            "Data evolution config must be enabled for table with BLOB type column."));
        PAIMON_RETURN_NOT_OK(Preconditions::CheckState(
            table_schema.Fields().size() > blob_names.size(),
            "Table with BLOB type column must have other normal columns."));
    }
    return Status::OK();
}

Status SchemaValidation::ValidateBlobFields(const TableSchema& schema, const CoreOptions& options) {
    // A MAP<..., BLOB> field goes to blob files by its type alone, so its key type is checked
    // whether or not a blob option names it.
    for (const auto& field : schema.Fields()) {
        if (!BlobUtils::IsMapBlobField(field.ArrowField())) {
            continue;
        }
        const auto& map_type = checked_cast<const arrow::MapType&>(*field.Type());
        if (!BlobUtils::IsSupportedMapBlobKeyType(*map_type.key_type())) {
            return Status::NotImplemented(
                fmt::format("Field '{}' has unsupported MAP<..., BLOB> key type: {}.", field.Name(),
                            map_type.key_type()->ToString()));
        }
    }

    const auto& configured_blob_names = options.GetBlobFields();
    const auto& blob_descriptor_names = options.GetBlobDescriptorFields();
    const auto& blob_view_names = options.GetBlobViewFields();
    const auto video_frame_names = CoreOptions::GetVideoFrameFields(schema.Options());
    if (configured_blob_names.empty() && blob_descriptor_names.empty() && blob_view_names.empty() &&
        video_frame_names.empty()) {
        return Status::OK();
    }

    std::unordered_map<std::string, std::string> storage_option_by_field;
    auto validate_blob_fields = [&](const std::vector<std::string>& field_names,
                                    const std::string& option_key) -> Status {
        if (field_names.empty()) {
            return Status::OK();
        }
        PAIMON_RETURN_NOT_OK(ValidateNoDuplicateField(field_names, option_key));
        PAIMON_ASSIGN_OR_RAISE(std::vector<DataField> blob_fields, schema.GetFields(field_names));
        const bool is_blob_field_option = option_key == Options::BLOB_FIELD;
        for (const auto& blob_field : blob_fields) {
            bool is_blob = is_blob_field_option ? BlobUtils::IsAnyBlobField(blob_field.ArrowField())
                                                : BlobUtils::IsBlobField(blob_field.ArrowField());
            if (!is_blob) {
                const std::string expected_type =
                    is_blob_field_option ? "BLOB, ARRAY<BLOB> or MAP<..., BLOB>" : "BLOB";
                return Status::Invalid(
                    fmt::format("Field '{}' in '{}' must be a {} field in table schema.",
                                blob_field.Name(), option_key, expected_type));
            }
            // blob-field can also name a video column. The other storage modes are exclusive.
            if (!is_blob_field_option) {
                auto [it, inserted] =
                    storage_option_by_field.emplace(blob_field.Name(), option_key);
                if (!inserted) {
                    return Status::Invalid(
                        fmt::format("Field '{}' in '{}' can not also be in '{}'.",
                                    blob_field.Name(), option_key, it->second));
                }
            }
        }
        return Status::OK();
    };

    PAIMON_RETURN_NOT_OK(validate_blob_fields(configured_blob_names, Options::BLOB_FIELD));
    PAIMON_RETURN_NOT_OK(
        validate_blob_fields(blob_descriptor_names, Options::BLOB_DESCRIPTOR_FIELD));
    PAIMON_RETURN_NOT_OK(validate_blob_fields(blob_view_names, Options::BLOB_VIEW_FIELD));
    PAIMON_RETURN_NOT_OK(validate_blob_fields(video_frame_names, Options::VIDEO_FRAME_FIELD));
    if (!video_frame_names.empty() && !schema.PrimaryKeys().empty()) {
        return Status::Invalid("video-frame-field only supports append-only tables");
    }
    return Status::OK();
}

Status SchemaValidation::ValidateMosaicDataField(const std::shared_ptr<arrow::Field>& field) {
    if (VariantTypeUtils::IsVariantField(field)) {
        return Status::Invalid("Mosaic file format does not support type VARIANT");
    }
    if (BlobUtils::IsBlobField(field)) {
        return Status::Invalid("Mosaic file format does not support type BLOB");
    }
    if (GeospatialType::IsGeospatial(*field)) {
        return Status::Invalid("Mosaic file format does not support type GEOMETRY/GEOGRAPHY");
    }

    const std::shared_ptr<arrow::DataType>& type = field->type();
    switch (type->id()) {
        case arrow::Type::BOOL:
        case arrow::Type::INT8:
        case arrow::Type::INT16:
        case arrow::Type::INT32:
        case arrow::Type::INT64:
        case arrow::Type::FLOAT:
        case arrow::Type::DOUBLE:
        case arrow::Type::DATE32:
        case arrow::Type::STRING:
        case arrow::Type::BINARY:
        case arrow::Type::TIME32:
        case arrow::Type::DECIMAL128:
            return Status::OK();
        case arrow::Type::TIMESTAMP: {
            const auto& timestamp_type = checked_cast<const arrow::TimestampType&>(*type);
            if (timestamp_type.unit() == arrow::TimeUnit::SECOND) {
                return Status::Invalid("Mosaic file format does not support TIMESTAMP(0)");
            }
            return Status::OK();
        }
        case arrow::Type::LIST:
            return ValidateMosaicDataField(type->field(0));
        case arrow::Type::MAP: {
            const auto& map_type = checked_cast<const arrow::MapType&>(*type);
            PAIMON_RETURN_NOT_OK(ValidateMosaicDataField(map_type.key_field()));
            return ValidateMosaicDataField(map_type.item_field());
        }
        case arrow::Type::FIXED_SIZE_LIST:
            return Status::Invalid("Mosaic file format does not support type VECTOR");
        case arrow::Type::STRUCT:
            return Status::Invalid("Mosaic file format does not support type ROW");
        default:
            break;
    }
    return Status::Invalid(
        fmt::format("Mosaic file format does not support type {}", type->ToString()));
}

Status SchemaValidation::ValidateMosaicDataFields(const TableSchema& schema,
                                                  const CoreOptions& options) {
    if (StringUtils::ToLowerCase(options.GetFileFormat()->Identifier()) != "mosaic") {
        return Status::OK();
    }

    const std::vector<std::string> inline_blob_fields = options.GetBlobInlineFields();
    const std::set<std::string> inline_blob_field_set(inline_blob_fields.begin(),
                                                      inline_blob_fields.end());
    // Match Java SchemaValidation by validating only fields stored in the normal data file.
    // Top-level blob-file fields stored in separate files are skipped; descriptor and view fields
    // are inline, so Mosaic must reject them here.
    for (const DataField& field : schema.Fields()) {
        if (BlobUtils::IsAnyBlobField(field.ArrowField()) &&
            inline_blob_field_set.count(field.Name()) == 0) {
            continue;
        }
        PAIMON_RETURN_NOT_OK(ValidateMosaicDataField(field.ArrowField()));
    }
    return Status::OK();
}

Status SchemaValidation::ValidateLanceDataField(const std::shared_ptr<arrow::Field>& field) {
    if (VariantTypeUtils::IsVariantField(field)) {
        return Status::Invalid("Lance file format does not support type VARIANT");
    }
    if (BlobUtils::IsBlobField(field)) {
        return Status::Invalid("Lance file format does not support type BLOB");
    }
    if (GeospatialType::IsGeospatial(*field)) {
        return Status::Invalid("Lance file format does not support type GEOMETRY/GEOGRAPHY");
    }

    const std::shared_ptr<arrow::DataType>& type = field->type();
    switch (type->id()) {
        case arrow::Type::BOOL:
        case arrow::Type::INT8:
        case arrow::Type::INT16:
        case arrow::Type::INT32:
        case arrow::Type::INT64:
        case arrow::Type::FLOAT:
        case arrow::Type::DOUBLE:
        case arrow::Type::DATE32:
        case arrow::Type::TIME32:
        // Lance cannot parse a time zone id containing ':', but LanceFormatWriter, like Paimon
        // Java, writes every zoned timestamp with the "UTC" time zone.
        case arrow::Type::TIMESTAMP:
        case arrow::Type::STRING:
        case arrow::Type::BINARY:
        case arrow::Type::DECIMAL128:
        case arrow::Type::FIXED_SIZE_LIST:
            return Status::OK();
        case arrow::Type::LIST:
            return ValidateLanceDataField(type->field(0));
        case arrow::Type::STRUCT:
            for (const std::shared_ptr<arrow::Field>& child : type->fields()) {
                PAIMON_RETURN_NOT_OK(ValidateLanceDataField(child));
            }
            return Status::OK();
        case arrow::Type::MAP:
            return Status::Invalid("Lance file format does not support type MAP");
        default:
            break;
    }
    return Status::Invalid(
        fmt::format("Lance file format does not support type {}", type->ToString()));
}

Status SchemaValidation::ValidateLanceDataFields(const TableSchema& schema,
                                                 const CoreOptions& options) {
    const std::vector<std::string> inline_blob_fields = options.GetBlobInlineFields();
    const std::set<std::string> inline_blob_field_set(inline_blob_fields.begin(),
                                                      inline_blob_fields.end());
    auto validate_format = [&](const std::string&, const std::string& file_format) -> Status {
        if (!StringUtils::EqualsIgnoreCase(file_format, "lance")) {
            return Status::OK();
        }
        for (const DataField& field : schema.Fields()) {
            if (BlobUtils::IsAnyBlobField(field.ArrowField()) &&
                inline_blob_field_set.count(field.Name()) == 0) {
                continue;
            }
            PAIMON_RETURN_NOT_OK(ValidateLanceDataField(field.ArrowField()));
        }
        return Status::OK();
    };

    PAIMON_RETURN_NOT_OK(
        validate_format(Options::FILE_FORMAT, options.GetFileFormat()->Identifier()));
    PAIMON_RETURN_NOT_OK(
        ValidatePerLevelOption(options.ToMap(), Options::FILE_FORMAT_PER_LEVEL, validate_format));
    std::shared_ptr<FileFormat> changelog_format = options.GetChangelogFileFormat();
    if (changelog_format) {
        PAIMON_RETURN_NOT_OK(
            validate_format(Options::CHANGELOG_FILE_FORMAT, changelog_format->Identifier()));
    }
    return Status::OK();
}

Status SchemaValidation::ValidateVortexArrowSchema(const std::shared_ptr<arrow::Schema>& schema) {
    if (schema == nullptr) {
        return Status::Invalid("schema is nullptr");
    }
    for (const std::shared_ptr<arrow::Field>& field : schema->fields()) {
        PAIMON_RETURN_NOT_OK(ValidateVortexDataField(field));
    }
    return Status::OK();
}

Status SchemaValidation::ValidateVortexDataField(const std::shared_ptr<arrow::Field>& field) {
    if (VariantTypeUtils::IsVariantField(field)) {
        return Status::Invalid("Vortex file format does not support type VARIANT");
    }
    if (BlobUtils::IsBlobField(field)) {
        return Status::Invalid("Vortex file format does not support type BLOB");
    }
    if (GeospatialType::IsGeospatial(*field)) {
        return Status::Invalid("Vortex file format does not support type GEOMETRY/GEOGRAPHY");
    }

    const std::shared_ptr<arrow::DataType>& type = field->type();
    switch (type->id()) {
        case arrow::Type::BOOL:
        case arrow::Type::INT8:
        case arrow::Type::INT16:
        case arrow::Type::INT32:
        case arrow::Type::INT64:
        case arrow::Type::FLOAT:
        case arrow::Type::DOUBLE:
        case arrow::Type::DATE32:
        case arrow::Type::STRING:
        case arrow::Type::BINARY:
        case arrow::Type::TIME32:
        case arrow::Type::TIMESTAMP:
        case arrow::Type::DECIMAL128:
            return Status::OK();
        case arrow::Type::LIST:
        case arrow::Type::FIXED_SIZE_LIST:
            // Array / Vector: recurse into the element type.
            return ValidateVortexDataField(type->field(0));
        case arrow::Type::STRUCT: {
            // Row: recurse into every field.
            const auto& struct_type = checked_cast<const arrow::StructType&>(*type);
            for (int32_t i = 0; i < struct_type.num_fields(); ++i) {
                PAIMON_RETURN_NOT_OK(ValidateVortexDataField(struct_type.field(i)));
            }
            return Status::OK();
        }
        case arrow::Type::MAP:
            // MAP (and MULTISET, which is stored as a MAP) is not supported by Vortex.
            return Status::Invalid("Vortex file format does not support type MAP");
        default:
            break;
    }
    return Status::Invalid(
        fmt::format("Vortex file format does not support type {}", type->ToString()));
}

Status SchemaValidation::ValidateVortexDataFields(const TableSchema& schema,
                                                  const CoreOptions& options) {
    const std::vector<std::string> inline_blob_fields = options.GetBlobInlineFields();
    const std::set<std::string> inline_blob_field_set(inline_blob_fields.begin(),
                                                      inline_blob_fields.end());
    // Mirror the Lance path: Vortex can be selected not only as the default file format but also
    // per level or for the changelog, so validate the schema against every place it can be chosen.
    auto validate_format = [&](const std::string&, const std::string& file_format) -> Status {
        if (!StringUtils::EqualsIgnoreCase(file_format, "vortex")) {
            return Status::OK();
        }
        // Mirror the Mosaic path: only validate fields stored in the normal data file. A non-inline
        // BLOB lives in a separate blob file, so it is skipped here; an inline BLOB is rejected.
        for (const DataField& field : schema.Fields()) {
            if (BlobUtils::IsBlobField(field.ArrowField()) &&
                inline_blob_field_set.count(field.Name()) == 0) {
                continue;
            }
            PAIMON_RETURN_NOT_OK(ValidateVortexDataField(field.ArrowField()));
        }
        return Status::OK();
    };

    PAIMON_RETURN_NOT_OK(
        validate_format(Options::FILE_FORMAT, options.GetFileFormat()->Identifier()));
    PAIMON_RETURN_NOT_OK(
        ValidatePerLevelOption(options.ToMap(), Options::FILE_FORMAT_PER_LEVEL, validate_format));
    std::shared_ptr<FileFormat> changelog_format = options.GetChangelogFileFormat();
    if (changelog_format) {
        PAIMON_RETURN_NOT_OK(
            validate_format(Options::CHANGELOG_FILE_FORMAT, changelog_format->Identifier()));
    }
    return Status::OK();
}

Status SchemaValidation::ValidateMapStorageLayout(const TableSchema& schema,
                                                  const CoreOptions& options) {
    // Extract all field names that have map.storage-layout configured from options
    const std::string layout_suffix = std::string(".") + std::string(Options::MAP_STORAGE_LAYOUT);
    const auto& options_map = options.ToMap();

    std::unordered_map<std::string, std::shared_ptr<arrow::DataType>> schema_fields;
    for (const auto& field : schema.Fields()) {
        schema_fields[field.Name()] = field.Type();
    }

    std::string fields_prefix_str = std::string(Options::FIELDS_PREFIX);
    bool has_shared_shredding = false;
    for (const auto& [key, value] : options_map) {
        if (!StringUtils::StartsWith(key, fields_prefix_str)) {
            continue;
        }
        if (!StringUtils::EndsWith(key, layout_suffix)) {
            continue;
        }
        // key = "fields.<field_name>.map.storage-layout"
        // Extract field_name: skip "fields." prefix and ".map.storage-layout" suffix
        std::string field_name =
            key.substr(fields_prefix_str.size() + 1,
                       key.size() - fields_prefix_str.size() - 1 - layout_suffix.size());

        // Check field exists in schema
        auto it = schema_fields.find(field_name);
        if (it == schema_fields.end()) {
            return Status::Invalid(
                fmt::format("Column '{}' is configured with map.storage-layout "
                            "but does not exist in table schema.",
                            field_name));
        }

        // Any column configured with map.storage-layout must be a MAP type
        const auto& field_type = it->second;
        if (field_type->id() != arrow::Type::MAP) {
            return Status::Invalid(
                fmt::format("Column '{}' is configured with map.storage-layout "
                            "but its type is not MAP.",
                            field_name));
        }

        PAIMON_ASSIGN_OR_RAISE(MapStorageLayout layout, options.GetMapStorageLayout(field_name));
        if (layout != MapStorageLayout::SHARED_SHREDDING) {
            continue;
        }
        has_shared_shredding = true;
        for (const auto& field : schema.Fields()) {
            if (VariantTypeUtils::ContainsVariantField(field.ArrowField())) {
                return Status::Invalid(
                    "MAP shared-shredding currently cannot be used with Variant fields.");
            }
        }
        // Column configured with shared-shredding must be MAP<STRING, T>
        if (!MapSharedShreddingUtils::IsShreddingKeyMap(field_type)) {
            return Status::Invalid(
                fmt::format("Column '{}' is configured with map.storage-layout=shared-shredding "
                            "but its type is not MAP<STRING NOT NULL, T>.",
                            field_name));
        }
        auto map_type = checked_pointer_cast<arrow::MapType>(field_type);
        if (map_type->key_field()->nullable()) {
            return Status::Invalid(
                fmt::format("Column '{}' is configured with map.storage-layout=shared-shredding "
                            "but its map key type is nullable.",
                            field_name));
        }
        if (ContainsBlobField(map_type->item_field())) {
            return Status::Invalid("MAP shared-shredding currently cannot contain BLOB fields.");
        }
        if (VectorUtils::ContainsVectorField(map_type->item_field())) {
            return Status::Invalid("MAP shared-shredding currently cannot contain VECTOR fields.");
        }
        // Validate max-columns config
        PAIMON_RETURN_NOT_OK(options.GetMapSharedShreddingMaxColumns(field_name));
        // Validate placement policy config
        PAIMON_RETURN_NOT_OK(options.GetMapSharedShreddingColumnPlacementPolicy(field_name));
    }
    if (!has_shared_shredding) {
        return Status::OK();
    }

    if (IsPostponeBucketTable(schema, options.GetBucket())) {
        return Status::Invalid(
            "MAP shared-shredding currently does not support postpone bucket mode.");
    }

    PAIMON_RETURN_NOT_OK(ValidateSharedShreddingFileFormat(Options::FILE_FORMAT,
                                                           options.GetFileFormat()->Identifier()));
    PAIMON_RETURN_NOT_OK(ValidatePerLevelOption(options_map, Options::FILE_FORMAT_PER_LEVEL,
                                                ValidateSharedShreddingFileFormat));
    std::shared_ptr<FileFormat> changelog_format = options.GetChangelogFileFormat();
    if (changelog_format) {
        PAIMON_RETURN_NOT_OK(ValidateSharedShreddingFileFormat(Options::CHANGELOG_FILE_FORMAT,
                                                               changelog_format->Identifier()));
    }
    PAIMON_RETURN_NOT_OK(ValidateSharedShreddingCompression(Options::FILE_COMPRESSION,
                                                            options.GetFileCompression()));
    PAIMON_RETURN_NOT_OK(ValidatePerLevelOption(options_map, Options::FILE_COMPRESSION_PER_LEVEL,
                                                ValidateSharedShreddingCompression));
    std::optional<std::string> changelog_compression = options.GetChangelogFileCompression();
    if (changelog_compression) {
        PAIMON_RETURN_NOT_OK(ValidateSharedShreddingCompression(Options::CHANGELOG_FILE_COMPRESSION,
                                                                changelog_compression.value()));
    }

    return Status::OK();
}

Status SchemaValidation::ValidateVectorStore(const TableSchema& schema,
                                             const CoreOptions& options) {
    const std::shared_ptr<FileFormat> vector_format = options.GetVectorFileFormat();
    if (!vector_format) {
        return Status::OK();
    }
    PAIMON_RETURN_NOT_OK(
        ValidateVectorFileFormat(Options::VECTOR_FILE_FORMAT, vector_format->Identifier()));
    if (!schema.PrimaryKeys().empty()) {
        return Status::NotImplemented("Dedicated VECTOR storage only supports append-only tables");
    }
    if (!options.RowTrackingEnabled() || !options.DataEvolutionEnabled()) {
        return Status::Invalid(
            "Dedicated VECTOR storage requires row-tracking.enabled and data-evolution.enabled");
    }
    if (options.GetBucket() != -1) {
        return Status::Invalid("Dedicated VECTOR storage requires bucket=-1");
    }
    if (options.GetFileFormat()->Identifier() != "parquet" ||
        options.GetWriteFileFormat(/*level=*/0)->Identifier() != "parquet") {
        return Status::NotImplemented(
            "Dedicated VECTOR storage currently requires parquet main files");
    }
    int32_t vector_count = 0;
    int32_t normal_count = 0;
    for (const DataField& field : schema.Fields()) {
        if (ContainsBlobField(field.ArrowField())) {
            return Status::NotImplemented(
                "Dedicated VECTOR storage does not yet support BLOB columns");
        }
        if (VectorUtils::ContainsVectorField(field.ArrowField())) {
            if (field.Type()->id() != arrow::Type::FIXED_SIZE_LIST) {
                return Status::NotImplemented(
                    "Dedicated VECTOR storage only supports a top-level VECTOR column");
            }
            ++vector_count;
        } else if (std::find(schema.PartitionKeys().begin(), schema.PartitionKeys().end(),
                             field.Name()) == schema.PartitionKeys().end()) {
            ++normal_count;
        }
    }
    if (vector_count != 1) {
        return Status::NotImplemented(
            "Dedicated VECTOR storage requires exactly one top-level VECTOR column");
    }
    if (normal_count == 0) {
        return Status::Invalid("Dedicated VECTOR storage requires a normal non-partition column");
    }
    return Status::OK();
}

Status SchemaValidation::ValidateVectorFields(const TableSchema& schema,
                                              const CoreOptions& options) {
    bool has_vector = false;
    for (const auto& field : schema.Fields()) {
        if (VectorUtils::ContainsVectorField(field.ArrowField())) {
            has_vector = true;
            break;
        }
    }
    if (!has_vector) {
        return Status::OK();
    }
    PAIMON_RETURN_NOT_OK(
        ValidateVectorFileFormat(Options::FILE_FORMAT, options.GetFileFormat()->Identifier()));
    PAIMON_RETURN_NOT_OK(ValidatePerLevelOption(options.ToMap(), Options::FILE_FORMAT_PER_LEVEL,
                                                ValidateVectorFileFormat));
    std::shared_ptr<FileFormat> changelog_format = options.GetChangelogFileFormat();
    if (changelog_format) {
        PAIMON_RETURN_NOT_OK(ValidateVectorFileFormat(Options::CHANGELOG_FILE_FORMAT,
                                                      changelog_format->Identifier()));
    }
    return Status::OK();
}

Status SchemaValidation::ValidateStartupMode(const CoreOptions& options) {
    // Only the options of Java `SchemaValidation#validateStartupMode` that Paimon C++ defines.
    const std::map<std::string, std::string>& options_map = options.ToMap();
    StartupMode mode = options.GetStartupMode();
    if (mode == StartupMode::FromTimestamp()) {
        std::vector<std::string> timestamp_keys = {Options::SCAN_TIMESTAMP_MILLIS,
                                                   Options::SCAN_TIMESTAMP};
        PAIMON_RETURN_NOT_OK(CheckExactOneOptionExistInMode(options_map, mode, timestamp_keys));
        return CheckOptionsConflict(
            options_map, {Options::SCAN_SNAPSHOT_ID, Options::SCAN_TAG_NAME}, timestamp_keys);
    }
    if (mode == StartupMode::FromSnapshot()) {
        std::vector<std::string> snapshot_keys = {Options::SCAN_SNAPSHOT_ID,
                                                  Options::SCAN_TAG_NAME};
        PAIMON_RETURN_NOT_OK(CheckExactOneOptionExistInMode(options_map, mode, snapshot_keys));
        return CheckOptionsConflict(
            options_map, {Options::SCAN_TIMESTAMP_MILLIS, Options::SCAN_TIMESTAMP}, snapshot_keys);
    }
    if (mode == StartupMode::FromSnapshotFull()) {
        if (options_map.count(Options::SCAN_SNAPSHOT_ID) == 0) {
            return Status::Invalid(fmt::format("{} can not be null when you use {} for {}",
                                               Options::SCAN_SNAPSHOT_ID, mode.ToString(),
                                               Options::SCAN_MODE));
        }
        return CheckOptionsConflict(
            options_map,
            {Options::SCAN_TIMESTAMP_MILLIS, Options::SCAN_TIMESTAMP, Options::SCAN_TAG_NAME},
            {Options::SCAN_SNAPSHOT_ID});
    }
    const char* const travel_keys[] = {Options::SCAN_TIMESTAMP_MILLIS, Options::SCAN_TIMESTAMP,
                                       Options::SCAN_SNAPSHOT_ID, Options::SCAN_TAG_NAME};
    for (const char* key : travel_keys) {
        if (options_map.count(key) > 0) {
            return Status::Invalid(fmt::format("{} must be null when you use {} for {}", key,
                                               mode.ToString(), Options::SCAN_MODE));
        }
    }
    return Status::OK();
}

}  // namespace paimon
