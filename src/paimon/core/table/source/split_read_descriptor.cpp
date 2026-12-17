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

#include "paimon/table/source/split_read_descriptor.h"

#include <algorithm>
#include <filesystem>
#include <limits>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>

#include "paimon/common/table/special_fields.h"
#include "paimon/common/utils/path_util.h"
#include "paimon/core/core_options.h"
#include "paimon/core/io/data_file_meta.h"
#include "paimon/core/manifest/manifest_entry.h"
#include "paimon/core/schema/arrow_schema_validator.h"
#include "paimon/core/schema/table_schema.h"
#include "paimon/core/snapshot.h"
#include "paimon/core/table/source/data_split_impl.h"
#include "paimon/core/table/source/split_read_descriptor_internal.h"
#include "paimon/defs.h"
#include "paimon/scan_context.h"
#include "paimon/utils/special_field_ids.h"

namespace paimon {
namespace {

// Scan options are parsed once by CoreOptions. These options do not introduce a
// second row selection. A new, unrecognized option must use the ordinary reader.
bool SupportsScan(const ScanContext& scan, const CoreOptions& options) {
    const auto& filters = scan.GetScanFilters();
    if (!scan.GetSpecificTableSchema() || !filters || scan.GetLimit() || scan.IsStreamingMode() ||
        scan.GetGlobalIndexResult() || scan.GetReadFieldNames() || scan.GetCatalog() ||
        scan.GetIdentifier() || scan.GetFormatTable() || scan.GetRealtimeContext() ||
        scan.GetCache() || filters->GetPredicate() || filters->GetBucketFilter() ||
        !filters->GetPartitionFilters().empty() || !options.GetScanSnapshotId() ||
        options.GetScanManifestEntryCacheMaxSnapshots() != 0 || options.GetBranch() != "main" ||
        options.GetSourceSplitTargetSize() <= 0 || options.GetSourceSplitOpenFileCost() < 0 ||
        options.GetReadBatchSize() <= 0) {
        return false;
    }
    for (const auto& [key, value] : scan.GetOptions()) {
        if (key == Options::SCAN_SNAPSHOT_ID || key == Options::BRANCH ||
            key == Options::SCAN_MANIFEST_ENTRY_CACHE_MAX_SNAPSHOTS ||
            key == Options::SOURCE_SPLIT_TARGET_SIZE ||
            key == Options::SOURCE_SPLIT_OPEN_FILE_COST || key == Options::READ_BATCH_SIZE ||
            (key == Options::FILE_SYSTEM && value == "local") ||
            (key == Options::SCAN_MODE &&
             (value == "from-snapshot-full" || value == "from-snapshot"))) {
            continue;
        }
        return false;
    }
    return true;
}

bool SupportsTable(const TableSchema& schema) {
    if (schema.Fields().empty() || !schema.PrimaryKeys().empty() ||
        !schema.PartitionKeys().empty()) {
        return false;
    }
    for (const auto& [key, value] : schema.Options()) {
        if ((key == Options::FILE_FORMAT && value == "parquet") ||
            (key == "manifest.format" && value == "avro") || key == Options::BUCKET ||
            key == Options::WRITE_ONLY || key == Options::FILE_COMPRESSION ||
            key == Options::SOURCE_SPLIT_TARGET_SIZE ||
            key == Options::SOURCE_SPLIT_OPEN_FILE_COST ||
            key == Options::SNAPSHOT_NUM_RETAINED_MIN ||
            key == Options::SNAPSHOT_NUM_RETAINED_MAX) {
            continue;
        }
        return false;
    }
    return true;
}

}  // namespace

std::shared_ptr<const PhysicalReadBinding> PhysicalReadBinding::Bind(
    const ScanContext& scan, const std::string& root, const std::shared_ptr<TableSchema>& schema,
    const CoreOptions& options) {
    if (!SupportsScan(scan, options) || !SupportsTable(*schema) || root.empty() ||
        root.front() != '/' || root != scan.GetPath() || root.find('\0') != std::string::npos ||
        std::filesystem::path(root).lexically_normal() != root ||
        (scan.GetSpecificFileSystem() && scan.GetSpecificFileSystem() != options.GetFileSystem())) {
        return nullptr;
    }
    // CreateFromJson normalizes schema versions. Check the original declaration once,
    // before issuing a physical plan for the normalized schema.
    const auto& json = *scan.GetSpecificTableSchema();
    auto declared = TableSchema::FromJsonString(json);
    if (!declared.ok() || !(declared.value() == *schema) || declared.value().Id() != schema->Id()) {
        return nullptr;
    }
    std::unordered_set<int32_t> ids;
    // TableSchema already validates unique names and IDs. Arrow C names cannot
    // represent embedded NULs, and this route has no nested projection mapping.
    for (const auto& field : schema->Fields()) {
        if (field.Id() < 0 || field.Id() >= SpecialFieldIds::SYSTEM_FIELD_ID_START ||
            field.Name().find('\0') != std::string::npos ||
            SpecialFields::IsSystemField(field.Name()) ||
            ArrowSchemaValidator::IsNestedType(field.Type())) {
            return nullptr;
        }
        ids.insert(field.Id());
    }
    return std::make_shared<PhysicalReadBinding>(
        PhysicalReadBinding{root, json, schema, scan.GetOptions(), scan.GetSpecificFileSystem(),
                            *options.GetScanSnapshotId(), std::move(ids)});
}

Status PhysicalReadBinding::Validate(const Snapshot& snapshot,
                                     const std::vector<ManifestEntry>& entries,
                                     int32_t buckets) const {
    if (snapshot_id != snapshot.Id()) {
        return Status::Invalid("physical scan snapshot mismatch");
    }
    if (snapshot.Version() != Snapshot::CURRENT_VERSION || snapshot.SchemaId() != schema->Id() ||
        snapshot.IndexManifest() || snapshot.ChangelogManifestList() ||
        snapshot.NextRowId().value_or(0) != 0 || snapshot.TotalRecordCount() < 0) {
        return Status::NotImplemented("unsupported snapshot metadata");
    }
    int64_t remaining = snapshot.TotalRecordCount();
    // The previous snapshot's count must be representable and nonnegative.
    const int64_t delta = snapshot.DeltaRecordCount();
    if (delta > remaining || delta < remaining - std::numeric_limits<int64_t>::max()) {
        return Status::Invalid("inconsistent snapshot record count delta");
    }
    std::unordered_map<int32_t, std::unordered_set<std::string_view>> seen;
    for (const auto& entry : entries) {
        const auto& file = entry.File();
        // External paths and levels are part of Paimon's file identity. The
        // managed append path below can only compare bucket and basename.
        if (file && (file->external_path || file->level != 0)) {
            return Status::NotImplemented("unsupported physical file identity");
        }
        if (buckets == -1 && (entry.Bucket() != 0 || entry.TotalBuckets() != -1)) {
            return Status::NotImplemented("unsupported bucket-unaware layout");
        }
        if (!file || entry.Partition().GetFieldCount() != 0 || entry.Bucket() < 0 ||
            file->row_count < 0 || file->row_count > remaining || file->file_size <= 0 ||
            (entry.TotalBuckets() > 0 && entry.Bucket() >= entry.TotalBuckets()) ||
            (file->delete_row_count &&
             (*file->delete_row_count < 0 || *file->delete_row_count > file->row_count)) ||
            !seen[entry.Bucket()].emplace(file->file_name).second) {
            return Status::Invalid("inconsistent live files in physical scan");
        }
        if (buckets > 0 && entry.TotalBuckets() != buckets) {
            return Status::NotImplemented("mixed bucket layouts");
        }
        remaining -= file->row_count;
    }
    if (remaining != 0) {
        return Status::Invalid("incomplete physical snapshot");
    }
    return Status::OK();
}

class SplitReadDescriptor::Impl {
 public:
    Route route = Route::SDK_PLAN;
    std::shared_ptr<const TableSchema> schema;
    std::vector<File> files;
};

SplitReadDescriptor::SplitReadDescriptor(std::unique_ptr<Impl> impl) : impl_(std::move(impl)) {}
SplitReadDescriptor::~SplitReadDescriptor() = default;

Result<std::unique_ptr<SplitReadDescriptor>> SplitReadDescriptor::Describe(
    const Plan& plan, std::size_t split_index, const ReadContext& read) {
    if (split_index >= plan.Splits().size()) {
        return Status::IndexError("split index out of range");
    }
    auto out =
        std::unique_ptr<SplitReadDescriptor>(new SplitReadDescriptor(std::make_unique<Impl>()));
    const auto* bound = dynamic_cast<const PhysicalReadPlanImpl*>(&plan);
    if (!bound || !read.GetSpecificTableSchema() || read.GetCatalog() || read.GetIdentifier() ||
        read.GetFormatTable() || read.GetRealtimeContext() || read.HasVectorOrFullTextSearch() ||
        !read.GetFileSystemSchemeToIdentifierMap().empty() || read.GetCache() ||
        !read.GetMemoryPool() || !read.GetExecutor()) {
        return out;
    }
    const auto& binding = *bound->binding;
    if (binding.root != read.GetPath()) {
        return Status::Invalid("read path differs from the scan");
    }
    if (binding.schema_json != *read.GetSpecificTableSchema() || read.GetBranch() != "main" ||
        binding.options != read.GetOptions() ||
        binding.file_system != read.GetSpecificFileSystem()) {
        return out;
    }
    auto& result = *out->impl_;
    result.route = Route::SDK_SPLIT;
    if (read.GetPredicate() || !read.GetReadFieldNames().empty() || read.HasReadSchema() ||
        read.EnableLateMaterializing() || read.EnablePredicateFilter() ||
        read.EnablePreciseFileIndexEvaluate()) {
        return out;
    }
    std::unordered_set<int32_t> projection;
    for (int32_t id : read.GetReadFieldIds()) {
        if (id >= SpecialFieldIds::SYSTEM_FIELD_ID_START) {
            return out;
        }
        if (!binding.field_ids.count(id) || !projection.insert(id).second) {
            return Status::Invalid("unknown or duplicate projected field id");
        }
    }
    const auto* split = dynamic_cast<const DataSplitImpl*>(plan.Splits()[split_index].get());
    if (!split || split->IsStreaming() || split->SnapshotId() != binding.snapshot_id ||
        split->DataFiles().empty() || split->Partition().GetFieldCount() != 0 ||
        !split->BeforeFiles().empty() || !split->BeforeDeletionFiles().empty() ||
        !split->RawConvertible() || !split->DeletionFiles().empty()) {
        return out;
    }
    const std::string expected =
        PathUtil::JoinPath(binding.root, "bucket-" + std::to_string(split->Bucket()));
    if (split->BucketPath() != expected) {
        return out;
    }
    std::vector<File> files;
    files.reserve(split->DataFiles().size());
    for (const auto& f : split->DataFiles()) {
        if (f->row_count == 0 || f->schema_id != binding.schema->Id() || !f->extra_files.empty() ||
            f->first_row_id || f->write_cols || f->column_max_sequence_numbers ||
            f->embedded_index || f->delete_row_count != 0) {
            return out;
        }
        PAIMON_RETURN_NOT_OK(PathUtil::CheckSinglePathComponent("data file", f->file_name));
        PAIMON_ASSIGN_OR_RAISE(std::string format, f->FileFormat());
        if (format != "parquet") {
            return out;
        }
        files.push_back({PathUtil::JoinPath(expected, f->file_name), f->file_size, 0, f->file_size,
                         format, f->schema_id, f->row_count});
    }
    result.files = std::move(files);
    result.schema = binding.schema;
    result.route = Route::RAW;
    return out;
}

SplitReadDescriptor::Route SplitReadDescriptor::GetRoute() const {
    return impl_->route;
}

const std::vector<SplitReadDescriptor::File>& SplitReadDescriptor::Files() const {
    return impl_->files;
}

const DataSchema* SplitReadDescriptor::WriterSchema(int64_t schema_id) const {
    return impl_->schema && impl_->schema->Id() == schema_id ? impl_->schema.get() : nullptr;
}
}  // namespace paimon
