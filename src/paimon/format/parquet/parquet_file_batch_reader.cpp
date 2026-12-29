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

#include "paimon/format/parquet/parquet_file_batch_reader.h"

#include <algorithm>
#include <cstddef>
#include <map>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>

#include "arrow/acero/options.h"
#include "arrow/array/array_nested.h"
#include "arrow/c/abi.h"
#include "arrow/c/bridge.h"
#include "arrow/c/helpers.h"
#include "arrow/compute/api.h"
#include "arrow/dataset/dataset.h"
#include "arrow/dataset/file_base.h"
#include "arrow/dataset/file_parquet.h"
#include "arrow/dataset/type_fwd.h"
#include "arrow/io/caching.h"
#include "arrow/io/interfaces.h"
#include "arrow/record_batch.h"
#include "arrow/type.h"
#include "arrow/type_traits.h"
#include "arrow/util/range.h"
#include "arrow/util/thread_pool.h"
#include "fmt/format.h"
#include "paimon/common/metrics/metrics_impl.h"
#include "paimon/common/types/geospatial_type.h"
#include "paimon/common/utils/arrow/arrow_utils.h"
#include "paimon/common/utils/arrow/mem_utils.h"
#include "paimon/common/utils/arrow/status_utils.h"
#include "paimon/common/utils/checked_cast.h"
#include "paimon/common/utils/math.h"
#include "paimon/common/utils/options_utils.h"
#include "paimon/common/utils/scope_guard.h"
#include "paimon/common/utils/string_utils.h"
#include "paimon/core/schema/arrow_schema_validator.h"
#include "paimon/core/utils/nested_projection_utils.h"
#include "paimon/format/parquet/parquet_field_id_converter.h"
#include "paimon/format/parquet/parquet_format_defs.h"
#include "paimon/format/parquet/parquet_read_type_adapter.h"
#include "paimon/format/parquet/parquet_schema_util.h"
#include "paimon/format/parquet/predicate_converter.h"
#include "paimon/predicate/compound_predicate.h"
#include "paimon/predicate/leaf_predicate.h"
#include "paimon/predicate/predicate_utils.h"
#include "paimon/reader/batch_reader.h"
#include "paimon/utils/roaring_bitmap32.h"
#include "parquet/arrow/reader.h"
#include "parquet/arrow/schema.h"
#include "parquet/metadata.h"
#include "parquet/properties.h"
#include "parquet/schema.h"
#include "parquet/statistics.h"
#include "parquet/types.h"

namespace arrow {
class MemoryPool;
}  // namespace arrow
namespace paimon {
class Predicate;
}  // namespace paimon

namespace paimon::parquet {
namespace {

std::shared_ptr<arrow::Field> DecodeDictionaryField(const std::shared_ptr<arrow::Field>& field) {
    if (field->type()->id() == arrow::Type::DICTIONARY) {
        const auto& dictionary = checked_cast<const arrow::DictionaryType&>(*field->type());
        return field->WithType(dictionary.value_type());
    }
    return field;
}

std::shared_ptr<arrow::Schema> DecodeDictionaryFields(
    const std::shared_ptr<arrow::Schema>& schema) {
    auto fields = schema->fields();
    for (auto& field : fields) {
        field = DecodeDictionaryField(field);
    }
    return arrow::schema(std::move(fields), schema->metadata());
}

using ManifestFieldIndexMap = std::unordered_map<std::string_view, int32_t>;

// Collects referenced field names iteratively while enforcing `node_limit`, matching
// PredicateConverter::Convert's node budget without deep recursion. Returns false when the
// predicate exceeds `node_limit` so callers can safely skip pushdown.
Result<bool> CollectPredicateFieldNames(const std::shared_ptr<Predicate>& predicate,
                                        uint32_t node_limit, std::set<std::string>* names) {
    if (!predicate) {
        return true;
    }
    if (node_limit == 0) {
        return false;
    }
    uint32_t visited = 0;
    std::vector<std::shared_ptr<Predicate>> worklist;
    worklist.push_back(predicate);
    while (!worklist.empty()) {
        std::shared_ptr<Predicate> current = std::move(worklist.back());
        worklist.pop_back();
        ++visited;
        if (auto leaf = std::dynamic_pointer_cast<LeafPredicate>(current)) {
            names->insert(leaf->FieldName());
        } else if (auto compound = std::dynamic_pointer_cast<CompoundPredicate>(current)) {
            const auto& children = compound->Children();
            const size_t budget_left = static_cast<size_t>(node_limit - visited) - worklist.size();
            if (children.size() > budget_left) {
                return false;
            }
            for (const auto& child : children) {
                worklist.push_back(child);
            }
        } else {
            return Status::Invalid("must be LeafPredicate or CompoundPredicate");
        }
    }
    return true;
}

// Resolves top-level manifest field indices for `field_names` in a single O(N) forward scan,
// rejecting duplicate top-level column names explicitly. Missing names map to -1.
Result<ManifestFieldIndexMap> ResolveUniqueManifestFields(
    const ::parquet::arrow::SchemaManifest& manifest, const std::set<std::string>& field_names) {
    ManifestFieldIndexMap resolved;
    resolved.reserve(field_names.size());
    for (const std::string& name : field_names) {
        resolved.emplace(name, -1);
    }
    if (resolved.empty()) {
        return resolved;
    }
    for (size_t i = 0; i < manifest.schema_fields.size(); ++i) {
        const std::string& col_name = manifest.schema_fields[i].field->name();
        auto it = resolved.find(col_name);
        if (it == resolved.end()) {
            continue;
        }
        if (it->second != -1) {
            return Status::Invalid(
                fmt::format("Multiple matches for field '{}' in Parquet schema", col_name));
        }
        it->second = static_cast<int32_t>(i);
    }
    return resolved;
}

// LIST, MAP, and FIXED_SIZE_LIST do not support partial projection of their nested values.
// Require matching nested structures while allowing the leaf-type representation differences
// explicitly handled below.
bool HasSameNestedProjectionShape(const std::shared_ptr<arrow::DataType>& read_type,
                                  const std::shared_ptr<arrow::DataType>& file_type) {
    const bool read_is_nested = ArrowSchemaValidator::IsNestedType(read_type);
    const bool file_is_nested = ArrowSchemaValidator::IsNestedType(file_type);
    if (!read_is_nested || !file_is_nested) {
        if (read_is_nested || file_is_nested) {
            return false;
        }
        // ParquetReadTypeAdapter supports timezone retyping and the millisecond-to-second
        // conversion required for Paimon timestamps after reading.
        if (read_type->id() == arrow::Type::TIMESTAMP &&
            file_type->id() == arrow::Type::TIMESTAMP) {
            const auto& read_timestamp = static_cast<const arrow::TimestampType&>(*read_type);
            const auto& file_timestamp = static_cast<const arrow::TimestampType&>(*file_type);
            return read_timestamp.unit() == file_timestamp.unit() ||
                   (file_timestamp.unit() == arrow::TimeUnit::MILLI &&
                    read_timestamp.unit() == arrow::TimeUnit::SECOND);
        }
        return read_type->Equals(file_type);
    }
    if (read_type->id() != file_type->id()) {
        return false;
    }

    switch (file_type->id()) {
        case arrow::Type::STRUCT: {
            if (read_type->num_fields() != file_type->num_fields()) {
                return false;
            }
            for (int32_t i = 0; i < file_type->num_fields(); ++i) {
                const auto& read_child = read_type->field(i);
                const auto& file_child = file_type->field(i);
                if (read_child->name() != file_child->name() ||
                    !HasSameNestedProjectionShape(read_child->type(), file_child->type())) {
                    return false;
                }
            }
            return true;
        }
        case arrow::Type::LIST: {
            const auto& read_list = static_cast<const arrow::ListType&>(*read_type);
            const auto& file_list = static_cast<const arrow::ListType&>(*file_type);
            return HasSameNestedProjectionShape(read_list.value_type(), file_list.value_type());
        }
        case arrow::Type::FIXED_SIZE_LIST: {
            const auto& read_vector = checked_cast<const arrow::FixedSizeListType&>(*read_type);
            const auto& file_vector = checked_cast<const arrow::FixedSizeListType&>(*file_type);
            return read_vector.list_size() == file_vector.list_size() &&
                   HasSameNestedProjectionShape(read_vector.value_type(), file_vector.value_type());
        }
        case arrow::Type::MAP: {
            const auto& read_map = static_cast<const arrow::MapType&>(*read_type);
            const auto& file_map = static_cast<const arrow::MapType&>(*file_type);
            return HasSameNestedProjectionShape(read_map.key_type(), file_map.key_type()) &&
                   HasSameNestedProjectionShape(read_map.item_type(), file_map.item_type());
        }
        default:
            return false;
    }
}

// Whether every data page of `chunk` is dictionary-encoded, which is what makes reading the
// column as an Arrow DictionaryArray free. Writers that predate encoding statistics report none,
// and a chunk that fell back to PLAIN mid-way still carries the dictionary page it had already
// emitted, so an absent or mixed report means "not a passthrough candidate".
bool IsChunkFullyDictionaryEncoded(const ::parquet::ColumnChunkMetaData& chunk) {
    if (!chunk.has_dictionary_page()) {
        return false;
    }
    const std::vector<::parquet::PageEncodingStats>& encoding_stats = chunk.encoding_stats();
    if (encoding_stats.empty()) {
        return false;
    }
    bool has_data_page = false;
    for (const ::parquet::PageEncodingStats& stats : encoding_stats) {
        if (stats.page_type != ::parquet::PageType::DATA_PAGE &&
            stats.page_type != ::parquet::PageType::DATA_PAGE_V2) {
            continue;
        }
        if (stats.count <= 0) {
            continue;
        }
        has_data_page = true;
        // PLAIN_DICTIONARY is how a v1 writer spells dictionary indices; RLE_DICTIONARY is v2.
        if (stats.encoding != ::parquet::Encoding::RLE_DICTIONARY &&
            stats.encoding != ::parquet::Encoding::PLAIN_DICTIONARY) {
            return false;
        }
    }
    return has_data_page;
}

// Resolve whether parquet-level pre-buffering should be enabled. When the framework
// provides runtime hints, they describe the authoritative state of this read: once the
// shared read-ahead cache takes over prefetching, disable parquet's own pre-buffering so
// the same byte ranges are not buffered twice. Without hints, fall back to the option.
Result<bool> ResolvePreBufferEnabled(const std::map<std::string, std::string>& options,
                                     const std::optional<ReadHints>& hints) {
    if (hints.has_value() && hints->prefetch_enabled && hints->read_ahead_cache_enabled) {
        return false;
    }
    return OptionsUtils::GetValueFromMap<bool>(options, PARQUET_READ_ENABLE_PRE_BUFFER, true);
}
}  // namespace

ParquetFileBatchReader::ParquetFileBatchReader(
    std::shared_ptr<arrow::io::RandomAccessFile>&& input_stream,
    std::unique_ptr<FileReaderWrapper>&& reader, const std::map<std::string, std::string>& options,
    const std::shared_ptr<arrow::MemoryPool>& arrow_pool,
    std::shared_ptr<std::atomic<uint64_t>> storage_read_bytes,
    std::set<std::string> dictionary_fields)
    : options_(options),
      arrow_pool_(arrow_pool),
      input_stream_(std::move(input_stream)),
      reader_(std::move(reader)),
      dictionary_fields_(std::move(dictionary_fields)),
      read_ranges_(reader_->GetAllRowGroupRanges()),
      metrics_(std::make_shared<MetricsImpl>()),
      storage_read_bytes_(std::move(storage_read_bytes)),
      logger_(Logger::GetLogger("ParquetFileBatchReader")) {}

std::set<int32_t> ParquetFileBatchReader::ResolveFullyDictionaryEncodedColumns(
    const ::parquet::FileMetaData& metadata) {
    std::set<int32_t> columns;
    if (metadata.num_row_groups() == 0) {
        return columns;
    }
    const ::parquet::SchemaDescriptor* schema = metadata.schema();
    for (int32_t i = 0; i < schema->num_columns(); ++i) {
        // Arrow only reads BYTE_ARRAY leaves as dictionaries, and only a top-level column can be
        // forwarded to the writer without rebuilding the nesting around it.
        //
        // Keep passthrough opt-in limited to STRING. This is an output policy, not a Parquet
        // restriction: Arrow can also return BINARY dictionaries, including when restoring a
        // dictionary type from a file's serialized Arrow schema.
        if (schema->Column(i)->physical_type() == ::parquet::Type::BYTE_ARRAY &&
            schema->Column(i)->logical_type()->is_string() &&
            schema->GetColumnRoot(i)->is_primitive()) {
            columns.insert(i);
        }
    }
    // Drop every candidate whose chunks are not dictionary-encoded end to end. A dictionary page
    // alone does not say that: once the dictionary outgrows its page limit the writer emits the
    // page it has and falls back to PLAIN for the rest, so a high-cardinality column keeps a
    // dictionary page it no longer uses. Reading that as a dictionary would hash the PLAIN values
    // back into a large in-memory dictionary, which is the work passthrough exists to avoid.
    // Row groups are the outer loop so their metadata is materialized once each.
    for (int32_t row_group = 0; row_group < metadata.num_row_groups() && !columns.empty();
         ++row_group) {
        std::unique_ptr<::parquet::RowGroupMetaData> row_group_metadata =
            metadata.RowGroup(row_group);
        for (auto it = columns.begin(); it != columns.end();) {
            if (IsChunkFullyDictionaryEncoded(*row_group_metadata->ColumnChunk(*it))) {
                ++it;
            } else {
                it = columns.erase(it);
            }
        }
    }
    return columns;
}

Result<std::shared_ptr<arrow::Schema>> ParquetFileBatchReader::GetLogicalFileSchema() const {
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::Schema> file_schema, reader_->GetSchema());
    if (dictionary_fields_.empty()) {
        return file_schema;
    }
    return DecodeDictionaryFields(file_schema);
}

std::shared_ptr<arrow::DataType> ParquetFileBatchReader::ApplyDictionaryReadTypes(
    const std::shared_ptr<arrow::Schema>& read_schema) const {
    if (dictionary_fields_.empty()) {
        return arrow::struct_(read_schema->fields());
    }
    arrow::FieldVector fields;
    fields.reserve(read_schema->num_fields());
    for (const auto& field : read_schema->fields()) {
        // A passthrough column is always read at its file type, since this reader only ever casts
        // timestamps, so checking the read type is the same as checking the file type. The
        // predicate is the one the writer applies on the other side of the C data interface: both
        // ends have to agree on which encodings survive the round trip, or a column this hands on
        // encoded is one the writer refuses.
        if (dictionary_fields_.count(field->name()) > 0 &&
            ArrowUtils::IsDictionaryLayoutRecoverableValueType(*field->type())) {
            fields.push_back(field->WithType(arrow::dictionary(arrow::int32(), field->type())));
        } else {
            fields.push_back(field);
        }
    }
    return arrow::struct_(fields);
}

Result<std::unique_ptr<ParquetFileBatchReader>> ParquetFileBatchReader::Create(
    std::shared_ptr<arrow::io::RandomAccessFile>&& input_stream,
    const std::map<std::string, std::string>& options, int32_t batch_size,
    std::shared_ptr<::parquet::FileMetaData> file_metadata,
    std::shared_ptr<std::atomic<uint64_t>> storage_read_bytes,
    const std::shared_ptr<arrow::MemoryPool>& pool, const std::optional<ReadHints>& hints) {
    try {
        assert(input_stream);
        PAIMON_ASSIGN_OR_RAISE(::parquet::ReaderProperties reader_properties,
                               CreateReaderProperties(pool, options, hints));

        PAIMON_ASSIGN_OR_RAISE(::parquet::ArrowReaderProperties arrow_reader_properties,
                               CreateArrowReaderProperties(pool, options, batch_size, hints));
        PAIMON_ASSIGN_OR_RAISE(int64_t prefetch_budget,
                               OptionsUtils::GetValueFromMap<int64_t>(
                                   options, PARQUET_READ_CACHE_OPTION_WINDOW_SIZE_LIMIT,
                                   DEFAULT_PARQUET_READ_CACHE_OPTION_WINDOW_SIZE_LIMIT));
        PAIMON_RETURN_NOT_OK(
            ValidateValueNonNegative(prefetch_budget, PARQUET_READ_CACHE_OPTION_WINDOW_SIZE_LIMIT));
        PAIMON_ASSIGN_OR_RAISE(int64_t prefetch_row_groups,
                               OptionsUtils::GetValueFromMap<int64_t>(
                                   options, PARQUET_READ_CACHE_OPTION_PREFETCH_ROW_GROUPS,
                                   DEFAULT_PARQUET_READ_CACHE_OPTION_PREFETCH_ROW_GROUPS));
        PAIMON_RETURN_NOT_OK(ValidateValueNonNegative(
            prefetch_row_groups, PARQUET_READ_CACHE_OPTION_PREFETCH_ROW_GROUPS));
        if (!arrow_reader_properties.pre_buffer()) {
            prefetch_budget = 0;
        }
        // Keep Arrow from pre-buffering outside the wrapper's window.
        arrow_reader_properties.set_pre_buffer(false);

        ::parquet::arrow::FileReaderBuilder file_reader_builder;
        PAIMON_RETURN_NOT_OK_FROM_ARROW(
            file_reader_builder.Open(input_stream, reader_properties, std::move(file_metadata)));

        PAIMON_ASSIGN_OR_RAISE(bool enable_dictionary_passthrough,
                               OptionsUtils::GetValueFromMap<bool>(
                                   options, PARQUET_READ_ENABLE_DICTIONARY_PASSTHROUGH,
                                   DEFAULT_PARQUET_READ_ENABLE_DICTIONARY_PASSTHROUGH));
        if (enable_dictionary_passthrough) {
            for (int32_t column_index : ResolveFullyDictionaryEncodedColumns(
                     *file_reader_builder.raw_reader()->metadata())) {
                arrow_reader_properties.set_read_dictionary(column_index, /*read_dict=*/true);
            }
        }

        std::unique_ptr<::parquet::arrow::FileReader> file_reader;
        PAIMON_RETURN_NOT_OK_FROM_ARROW(file_reader_builder.memory_pool(pool.get())
                                            ->properties(arrow_reader_properties)
                                            ->Build(&file_reader));
        PAIMON_ASSIGN_OR_RAISE(bool enable_offset_index_cache,
                               OptionsUtils::GetValueFromMap<bool>(
                                   options, PARQUET_READ_ENABLE_OFFSET_INDEX_CACHE, false));
        PAIMON_ASSIGN_OR_RAISE(
            std::unique_ptr<FileReaderWrapper> reader,
            FileReaderWrapper::Create(std::move(file_reader), static_cast<int64_t>(batch_size),
                                      enable_offset_index_cache, prefetch_budget,
                                      prefetch_row_groups, pool));
        // Arrow silently ignores set_read_dictionary for leaves it cannot read as dictionaries,
        // so take the columns it really emits that way from the schema it just derived.
        std::set<std::string> dictionary_fields;
        if (enable_dictionary_passthrough) {
            PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::Schema> reader_schema,
                                   reader->GetSchema());
            for (const auto& field : reader_schema->fields()) {
                if (field->type()->id() == arrow::Type::DICTIONARY) {
                    dictionary_fields.insert(field->name());
                }
            }
        }
        auto parquet_file_batch_reader =
            std::unique_ptr<ParquetFileBatchReader>(new ParquetFileBatchReader(
                std::move(input_stream), std::move(reader), options, pool,
                std::move(storage_read_bytes), std::move(dictionary_fields)));
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<::ArrowSchema> file_schema,
                               parquet_file_batch_reader->GetFileSchema());
        PAIMON_RETURN_NOT_OK(parquet_file_batch_reader->SetReadSchema(
            file_schema.get(), /*predicate=*/nullptr, /*selection_bitmap=*/std::nullopt));
        return parquet_file_batch_reader;
    }
    PAIMON_PARQUET_CATCH_AND_RETURN_STATUS("ParquetFileBatchReader::Create")
}

Result<std::unique_ptr<::ArrowSchema>> ParquetFileBatchReader::GetFileSchema() const {
    try {
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::Schema> file_schema, GetLogicalFileSchema());
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::Schema> new_schema,
                               ParquetFieldIdConverter::GetPaimonIdsFromParquetIds(file_schema));
        PAIMON_ASSIGN_OR_RAISE(
            std::shared_ptr<arrow::DataType> normalized_type,
            ParquetReadTypeAdapter::NormalizeFileType(arrow::struct_(new_schema->fields())));

        auto c_schema = std::make_unique<::ArrowSchema>();
        PAIMON_RETURN_NOT_OK_FROM_ARROW(arrow::ExportType(*normalized_type, c_schema.get()));
        return c_schema;
    }
    PAIMON_PARQUET_CATCH_AND_RETURN_STATUS("ParquetFileBatchReader::GetFileSchema")
}

Status ParquetFileBatchReader::SetReadSchema(
    ::ArrowSchema* schema, const std::shared_ptr<Predicate>& predicate,
    const std::optional<RoaringBitmap32>& selection_bitmap) {
    try {
        if (!schema) {
            return Status::Invalid("SetReadSchema failed: read schema cannot be nullptr");
        }
        PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(std::shared_ptr<arrow::Schema> read_schema,
                                          arrow::ImportSchema(schema));

        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::Schema> file_schema, GetLogicalFileSchema());

        // Recursively match read_schema against file_schema by field names. STRUCT supports
        // sub-field projection; LIST, MAP, and FIXED_SIZE_LIST require matching nested shapes.
        PAIMON_ASSIGN_OR_RAISE(std::vector<int32_t> column_indices,
                               ComputeNestedColumnIndices(read_schema, file_schema));

        TargetRowGroups target_row_groups =
            TargetRowGroup::MakeForAllRowGroups(reader_->GetAllRowGroupRanges());
        PAIMON_ASSIGN_OR_RAISE(
            bool enable_page_index_filter,
            OptionsUtils::GetValueFromMap<bool>(options_, PARQUET_READ_ENABLE_PAGE_INDEX_FILTER,
                                                DEFAULT_PARQUET_READ_ENABLE_PAGE_INDEX_FILTER));

        // Prune by bitmap before evaluating statistics for the remaining row groups.
        if (selection_bitmap) {
            PAIMON_ASSIGN_OR_RAISE(
                target_row_groups,
                FilterRowGroupsByBitmap(selection_bitmap.value(), target_row_groups));
        }
        if (predicate && !target_row_groups.empty()) {
            PAIMON_ASSIGN_OR_RAISE(target_row_groups,
                                   FilterRowGroupsByPredicate(predicate, target_row_groups));
        }
        if (selection_bitmap) {
            if (enable_page_index_filter) {
                // To decide which strategy to use, "trim" or "coalesce". "Coalesce" By default.
                PAIMON_ASSIGN_OR_RAISE(
                    std::string strategy,
                    OptionsUtils::GetValueFromMap<std::string>(
                        options_, PARQUET_READ_BITMAP_ROW_RANGE_REFINING_STRATEGY,
                        DEFAULT_PARQUET_READ_BITMAP_STRATEGY));
                if (strategy == "trim") {
                    PAIMON_ASSIGN_OR_RAISE(
                        target_row_groups,
                        RefineRowRangesByTrimming(selection_bitmap.value(), target_row_groups,
                                                  column_indices));
                } else if (strategy == "coalesce") {
                    PAIMON_ASSIGN_OR_RAISE(
                        target_row_groups,
                        RefineRowRangesByCoalescing(selection_bitmap.value(), target_row_groups));
                } else {
                    return Status::Invalid(
                        fmt::format("Invalid row range refining strategy :{}, valid strategies "
                                    "are: trim, coalesce",
                                    strategy));
                }
            }
        }
        // Apply page-level filtering after bitmap pruning so we don't read page index
        // pages for row groups that the bitmap already excluded.
        // If no predicate is provided, skip page-level filtering.
        if (predicate && !target_row_groups.empty() && enable_page_index_filter) {
            // Map only leaf predicate-referenced columns to their Parquet leaf index.
            // Skip page-level filtering if any referenced column is non-leaf (e.g., STRUCT
            // IS NOT NULL), because a non-null struct may contain an all-null child leaf page.
            PAIMON_ASSIGN_OR_RAISE(uint32_t predicate_node_count_limit,
                                   OptionsUtils::GetValueFromMap<uint32_t>(
                                       options_, PARQUET_READ_PREDICATE_NODE_COUNT_LIMIT,
                                       DEFAULT_PARQUET_READ_PREDICATE_NODE_COUNT_LIMIT));
            const ::parquet::arrow::SchemaManifest& manifest = reader_->GetFileReader()->manifest();
            std::set<std::string> pred_field_names;
            PAIMON_ASSIGN_OR_RAISE(bool within_limit,
                                   CollectPredicateFieldNames(predicate, predicate_node_count_limit,
                                                              &pred_field_names));
            if (within_limit) {
                PAIMON_ASSIGN_OR_RAISE(ManifestFieldIndexMap resolved_fields,
                                       ResolveUniqueManifestFields(manifest, pred_field_names));
                std::map<std::string, int32_t> column_name_to_index;
                bool all_leaf_predicate_fields = true;
                for (const std::string& name : pred_field_names) {
                    const int32_t idx = resolved_fields.at(name);
                    if (idx >= 0) {
                        const ::parquet::arrow::SchemaField& schema_field =
                            manifest.schema_fields[idx];
                        if (!schema_field.is_leaf()) {
                            all_leaf_predicate_fields = false;
                            break;
                        }
                        column_name_to_index.emplace(name, schema_field.column_index);
                    }
                }
                if (all_leaf_predicate_fields) {
                    PAIMON_ASSIGN_OR_RAISE(target_row_groups,
                                           FilterRowGroupsByPageIndex(
                                               predicate, column_name_to_index, target_row_groups));
                }
            }
        }

        read_data_type_ = ApplyDictionaryReadTypes(read_schema);
        has_geospatial_columns_ = false;
        if (auto* parquet_reader = reader_->GetFileReader()->parquet_reader()) {
            if (const auto& metadata = parquet_reader->metadata()) {
                const auto& parquet_schema = *metadata->schema();
                for (int32_t col_idx : column_indices) {
                    if (col_idx >= 0 && col_idx < parquet_schema.num_columns()) {
                        const auto& logical_type = parquet_schema.Column(col_idx)->logical_type();
                        if (logical_type->is_geometry() || logical_type->is_geography()) {
                            has_geospatial_columns_ = true;
                            break;
                        }
                    }
                }
            }
        }

        metrics_->SetCounter(ParquetMetrics::READ_ROW_GROUPS_TOTAL,
                             reader_->GetNumberOfRowGroups());
        metrics_->SetCounter(ParquetMetrics::READ_ROW_GROUPS_AFTER_FILTER,
                             target_row_groups.size());

        PAIMON_RETURN_NOT_OK(UpdateAllTargetRowRanges(target_row_groups));
        PAIMON_RETURN_NOT_OK(reader_->PrepareForReadingLazy(std::move(target_row_groups),
                                                            std::move(column_indices)));
        PAIMON_RETURN_NOT_OK(reader_->ApplyReadRanges(read_ranges_));
    }
    PAIMON_PARQUET_CATCH_AND_RETURN_STATUS("ParquetFileBatchReader::SetReadSchema")
    return Status::OK();
}

Result<std::optional<std::vector<Range>>> ParquetFileBatchReader::GetRowGroupCandidateRanges(
    int64_t expected_row_count, const std::shared_ptr<Predicate>& predicate) const {
    try {
        if (!reader_ || !predicate || expected_row_count <= 0 ||
            static_cast<uint64_t>(expected_row_count) != reader_->GetNumberOfRows()) {
            return std::optional<std::vector<Range>>();
        }

        PAIMON_ASSIGN_OR_RAISE(uint32_t predicate_node_count_limit,
                               OptionsUtils::GetValueFromMap<uint32_t>(
                                   options_, PARQUET_READ_PREDICATE_NODE_COUNT_LIMIT,
                                   DEFAULT_PARQUET_READ_PREDICATE_NODE_COUNT_LIMIT));

        const ::parquet::arrow::SchemaManifest& manifest = reader_->GetFileReader()->manifest();

        std::set<std::string> pred_field_names;
        PAIMON_ASSIGN_OR_RAISE(
            bool within_limit,
            CollectPredicateFieldNames(predicate, predicate_node_count_limit, &pred_field_names));
        if (!within_limit) {
            return std::optional<std::vector<Range>>();
        }
        PAIMON_ASSIGN_OR_RAISE(ManifestFieldIndexMap resolved_fields,
                               ResolveUniqueManifestFields(manifest, pred_field_names));
        std::map<std::string, int32_t> physical_fields;
        for (const std::string& name : pred_field_names) {
            const int32_t idx = resolved_fields.at(name);
            if (idx < 0) {
                continue;
            }
            const std::shared_ptr<arrow::Field> logical_field =
                DecodeDictionaryField(manifest.schema_fields[idx].field);
            // Parquet min/max can omit NaN, which can satisfy Paimon's floating-point predicates.
            if (!arrow::is_floating(logical_field->type()->id())) {
                physical_fields.emplace(name, idx);
            }
        }
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<Predicate> physical_predicate,
                               PredicateUtils::CreatePickedFieldFilter(predicate, physical_fields));
        if (!physical_predicate) {
            return std::optional<std::vector<Range>>();
        }

        // TODO(linchen1101): Add page-index pruning for merged reads (apache/paimon#10394).
        const auto& row_group_ranges = reader_->GetAllRowGroupRanges();
        const auto all_row_groups = TargetRowGroup::MakeForAllRowGroups(row_group_ranges);
        PAIMON_ASSIGN_OR_RAISE(TargetRowGroups selected_row_groups,
                               FilterRowGroupsByPredicate(physical_predicate, all_row_groups));
        if (selected_row_groups.size() == all_row_groups.size()) {
            return std::optional<std::vector<Range>>();
        }

        std::vector<Range> ranges;
        ranges.reserve(selected_row_groups.size());
        for (const auto& row_group : selected_row_groups) {
            const auto& [start, end] = row_group_ranges[row_group.GetRowGroupIndex()];
            if (start < end) {
                ranges.emplace_back(static_cast<int64_t>(start), static_cast<int64_t>(end) - 1);
            }
        }
        return std::optional<std::vector<Range>>(
            Range::SortAndMergeOverlap(ranges, /*adjacent=*/true));
    }
    PAIMON_PARQUET_CATCH_AND_RETURN_STATUS("ParquetFileBatchReader::GetRowGroupCandidateRanges")
}

std::shared_ptr<Metrics> ParquetFileBatchReader::GetSkippedReaderMetrics(
    bool count_row_groups, std::optional<uint64_t> storage_read_bytes) const {
    auto result = std::make_shared<MetricsImpl>();
    result->SetCounter(
        ParquetMetrics::READ_STORAGE_BYTES,
        storage_read_bytes.value_or(storage_read_bytes_ ? storage_read_bytes_->load() : 0));
    if (count_row_groups && reader_) {
        result->SetCounter(ParquetMetrics::READ_ROW_GROUPS_TOTAL, reader_->GetNumberOfRowGroups());
        result->SetCounter(ParquetMetrics::READ_ROW_GROUPS_AFTER_FILTER, 0);
    }
    return result;
}

Result<TargetRowGroups> ParquetFileBatchReader::FilterRowGroupsByPredicate(
    const std::shared_ptr<Predicate>& predicate, const TargetRowGroups& src_row_groups) const {
    if (!predicate) {
        return Status::Invalid("cannot pushdown an empty predicate");
    }
    PAIMON_ASSIGN_OR_RAISE(
        uint32_t predicate_node_count_limit,
        OptionsUtils::GetValueFromMap<uint32_t>(options_, PARQUET_READ_PREDICATE_NODE_COUNT_LIMIT,
                                                DEFAULT_PARQUET_READ_PREDICATE_NODE_COUNT_LIMIT));

    const ::parquet::arrow::SchemaManifest& manifest = reader_->GetFileReader()->manifest();
    const auto* parquet_reader = reader_->GetFileReader()->parquet_reader();
    const std::shared_ptr<::parquet::FileMetaData> file_metadata =
        parquet_reader ? parquet_reader->metadata() : nullptr;

    // Build a narrow schema with only predicate-referenced columns so we avoid materializing
    // the full Arrow schema or full-width ParquetFileFragment metadata.
    std::set<std::string> pred_field_names;
    PAIMON_ASSIGN_OR_RAISE(
        bool within_limit,
        CollectPredicateFieldNames(predicate, predicate_node_count_limit, &pred_field_names));
    if (!within_limit) {
        return src_row_groups;
    }

    // Reject duplicate top-level column names explicitly before PredicateConverter::Convert so
    // ambiguous schemas never silently collapse (e.g., DECIMAL IN returning AlwaysTrue).
    PAIMON_ASSIGN_OR_RAISE(ManifestFieldIndexMap resolved_fields,
                           ResolveUniqueManifestFields(manifest, pred_field_names));

    arrow::FieldVector pred_arrow_fields;
    pred_arrow_fields.reserve(pred_field_names.size());
    std::unordered_map<std::string_view, const ::parquet::arrow::SchemaField*> pred_manifest_fields;
    pred_manifest_fields.reserve(pred_field_names.size());
    for (const std::string& name : pred_field_names) {
        const int32_t idx = resolved_fields.at(name);
        if (idx < 0) {
            continue;
        }
        const ::parquet::arrow::SchemaField& schema_field = manifest.schema_fields[idx];
        pred_arrow_fields.push_back(DecodeDictionaryField(schema_field.field));
        pred_manifest_fields.emplace(schema_field.field->name(), &schema_field);
    }
    std::shared_ptr<arrow::Schema> pred_schema = arrow::schema(std::move(pred_arrow_fields));

    // Convert Paimon predicate to Arrow expression using the narrow schema (for decimal IN
    // value sets that depend on the column's declared precision and scale).
    PAIMON_ASSIGN_OR_RAISE(arrow::compute::Expression expr,
                           PredicateConverter::Convert(predicate, predicate_node_count_limit,
                                                       pred_schema.get(), arrow_pool_.get()));
    if (expr == PredicateConverter::AlwaysTrue()) {
        return src_row_groups;
    }

    struct PredicateColumn {
        arrow::FieldRef field_ref;
        const ::parquet::arrow::SchemaField* schema_field;
        std::shared_ptr<arrow::Field> logical_field;
    };
    const std::vector<arrow::FieldRef> field_refs = arrow::compute::FieldsInExpression(expr);
    std::vector<PredicateColumn> pred_cols;
    pred_cols.reserve(field_refs.size());
    std::unordered_set<std::string_view> seen_names;
    seen_names.reserve(field_refs.size());
    bool all_simple_names = true;
    bool has_dictionary_predicate_col = false;
    for (const arrow::FieldRef& ref : field_refs) {
        const std::string* name = ref.name();
        if (!name) {
            all_simple_names = false;
            break;
        }
        if (!seen_names.insert(*name).second) {
            continue;
        }
        auto it = pred_manifest_fields.find(*name);
        if (it != pred_manifest_fields.end()) {
            const ::parquet::arrow::SchemaField* schema_field = it->second;
            if (schema_field->field->type()->id() == arrow::Type::DICTIONARY) {
                has_dictionary_predicate_col = true;
            }
            pred_cols.push_back(
                PredicateColumn{.field_ref = ref,
                                .schema_field = schema_field,
                                .logical_field = DecodeDictionaryField(schema_field->field)});
        }
    }

    if (!all_simple_names) {
        // Fallback for non-simple nested FieldRefs (not currently produced by PredicateConverter).
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::Schema> file_schema, GetLogicalFileSchema());
        PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(arrow::compute::Expression bind_expr,
                                          expr.Bind(*file_schema));
        PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(int64_t file_length, input_stream_->GetSize());
        auto file_source = arrow::dataset::FileSource(input_stream_, /*size=*/file_length);
        auto parquet_file_format = std::make_shared<arrow::dataset::ParquetFileFormat>();
        PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(
            std::shared_ptr<arrow::dataset::ParquetFileFragment> file_fragment,
            parquet_file_format->MakeFragment(
                file_source, /*partition_expression=*/PredicateConverter::AlwaysTrue(),
                /*physical_schema=*/nullptr,
                /*row_groups=*/TargetRowGroup::GetRowGroupIndices(src_row_groups)));
        PAIMON_RETURN_NOT_OK_FROM_ARROW(
            file_fragment->EnsureCompleteMetadata(reader_->GetFileReader()));
        PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(arrow::dataset::FragmentVector target_fragments,
                                          file_fragment->SplitByRowGroup(bind_expr));

        std::vector<bool> selected(reader_->GetNumberOfRowGroups(), false);
        for (const auto& fragment : target_fragments) {
            const auto* parquet_fragment =
                dynamic_cast<const arrow::dataset::ParquetFileFragment*>(fragment.get());
            if (!parquet_fragment) {
                return Status::Invalid(
                    "cannot cast to ParquetFileFragment in ParquetFileBatchReader");
            }
            for (auto rg_index : parquet_fragment->row_groups()) {
                if (static_cast<size_t>(rg_index) >= selected.size()) {
                    return Status::Invalid("selected row group is outside the Parquet file");
                }
                selected[rg_index] = true;
            }
        }
        TargetRowGroups target_row_groups;
        target_row_groups.reserve(src_row_groups.size());
        for (const auto& row_group : src_row_groups) {
            if (selected[row_group.GetRowGroupIndex()]) {
                target_row_groups.emplace_back(row_group);
            }
        }
        return target_row_groups;
    }

    PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(arrow::compute::Expression bind_expr,
                                      expr.Bind(*pred_schema));
    PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(arrow::compute::Expression simplified_expr,
                                      arrow::compute::SimplifyWithGuarantee(
                                          std::move(bind_expr), PredicateConverter::AlwaysTrue()));
    if (!simplified_expr.IsSatisfiable()) {
        return TargetRowGroups();
    }
    if (!file_metadata || simplified_expr == PredicateConverter::AlwaysTrue() ||
        pred_cols.empty()) {
        return src_row_groups;
    }

    TargetRowGroups target_row_groups;
    target_row_groups.reserve(src_row_groups.size());
    for (const auto& row_group : src_row_groups) {
        const std::unique_ptr<::parquet::RowGroupMetaData> rg_meta =
            file_metadata->RowGroup(row_group.GetRowGroupIndex());
        arrow::compute::Expression rg_stats;
        bool has_stats = false;
        for (const PredicateColumn& pred_col : pred_cols) {
            if (!pred_col.schema_field->is_leaf()) {
                continue;
            }
            // Preserve decoded-statistics NaN safety when evaluating predicates alongside
            // dictionary columns: Parquet floating-point min/max can omit NaNs that satisfy
            // Paimon's ordering.
            if (has_dictionary_predicate_col &&
                arrow::is_floating(pred_col.logical_field->type()->id())) {
                continue;
            }
            std::shared_ptr<::parquet::Statistics> statistics =
                rg_meta->ColumnChunk(pred_col.schema_field->column_index)->statistics();
            if (statistics == nullptr) {
                continue;
            }
            std::optional<arrow::compute::Expression> minmax =
                arrow::dataset::ParquetFileFragment::EvaluateStatisticsAsExpression(
                    *pred_col.logical_field, pred_col.field_ref, *statistics);
            if (!minmax.has_value()) {
                continue;
            }
            if (!has_stats) {
                rg_stats = std::move(*minmax);
                has_stats = true;
            } else {
                rg_stats = arrow::compute::and_(std::move(rg_stats), std::move(*minmax));
            }
        }
        if (!has_stats) {
            target_row_groups.emplace_back(row_group);
            continue;
        }
        PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(arrow::compute::Expression bound_stats,
                                          rg_stats.Bind(*pred_schema));
        PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(
            arrow::compute::Expression simplified,
            arrow::compute::SimplifyWithGuarantee(simplified_expr, bound_stats));
        if (simplified.IsSatisfiable()) {
            target_row_groups.emplace_back(row_group);
        }
    }
    return target_row_groups;
}

Result<TargetRowGroups> ParquetFileBatchReader::FilterRowGroupsByBitmap(
    const RoaringBitmap32& bitmap, const TargetRowGroups& src_row_groups) const {
    if (bitmap.IsEmpty()) {
        return Status::Invalid("cannot push down an empty bitmap to ParquetFileBatchReader");
    }

    const auto& all_row_group_ranges = reader_->GetAllRowGroupRanges();

    TargetRowGroups target_row_groups;
    for (const auto& row_group : src_row_groups) {
        int32_t row_group_idx = row_group.GetRowGroupIndex();
        if (static_cast<size_t>(row_group_idx) >= all_row_group_ranges.size()) {
            return Status::Invalid(
                fmt::format("src row group {} not in row group meta", row_group_idx));
        }
        // half open interval [start_row_idx, end_row_idx)
        const auto& [start_row_idx, end_row_idx] = all_row_group_ranges[row_group_idx];
        if (!bitmap.ContainsAny(start_row_idx, end_row_idx)) {
            continue;
        }
        target_row_groups.emplace_back(row_group);
    }
    return target_row_groups;
}

RowRanges ParquetFileBatchReader::CoalesceNearbyRanges(const RowRanges& input,
                                                       uint64_t hole_size_limit) {
    if (input.IsEmpty()) {
        return RowRanges();
    }

    const auto& ranges = input.GetRanges();
    RowRanges result;
    int64_t merge_start = ranges.front().from;
    int64_t merge_end = ranges.front().to;

    for (size_t i = 1; i < ranges.size(); ++i) {
        // Gap between [merge_start, merge_end] and [ranges[i].from, ranges[i].to]
        int64_t gap = ranges[i].from - merge_end - 1;
        if (static_cast<uint64_t>(gap) > hole_size_limit) {
            result.Add(RowRanges::Range(merge_start, merge_end));
            merge_start = ranges[i].from;
        }
        merge_end = ranges[i].to;
    }
    result.Add(RowRanges::Range(merge_start, merge_end));
    return result;
}

RowRanges ParquetFileBatchReader::BitmapToContiguousRanges(const RoaringBitmap32& bitmap,
                                                           uint64_t start_row, uint64_t end_row) {
    RowRanges ranges;
    if (bitmap.IsEmpty() || start_row >= end_row) {
        return ranges;
    }

    auto it = bitmap.EqualOrLarger(static_cast<int32_t>(start_row));
    const auto end = bitmap.End();
    if (it == end || static_cast<uint64_t>(*it) >= end_row) {
        return ranges;
    }

    auto run_start = static_cast<int64_t>(*it);
    auto prev = run_start;

    for (++it; it != end; ++it) {
        auto current = static_cast<int64_t>(*it);
        if (current >= static_cast<int64_t>(end_row)) {
            break;
        }
        if (current != prev + 1) {
            ranges.Add(RowRanges::Range(run_start - start_row, prev - start_row));
            run_start = current;
        }
        prev = current;
    }
    ranges.Add(RowRanges::Range(run_start - start_row, prev - start_row));
    return ranges;
}

Result<TargetRowGroups> ParquetFileBatchReader::RefineRowRangesByCoalescing(
    const RoaringBitmap32& bitmap, const TargetRowGroups& src_row_groups) const {
    PAIMON_ASSIGN_OR_RAISE(const uint64_t hole_size_limit,
                           OptionsUtils::GetValueFromMap<uint64_t>(
                               options_, PARQUET_READ_ROW_RANGES_COALESCE_HOLE_SIZE_LIMIT,
                               DEFAULT_PARQUET_READ_ROW_RANGES_COALESCE_HOLE_SIZE_LIMIT));

    const auto& all_row_group_ranges = reader_->GetAllRowGroupRanges();
    TargetRowGroups target_row_groups;
    target_row_groups.reserve(src_row_groups.size());

    for (const auto& row_group : src_row_groups) {
        int32_t rg_index = row_group.GetRowGroupIndex();
        uint64_t rg_start_row = all_row_group_ranges[rg_index].first;
        uint64_t rg_end_row = all_row_group_ranges[rg_index].second;

        if (bitmap.ContainsRange(rg_start_row, rg_end_row)) {
            target_row_groups.emplace_back(row_group);
            continue;
        }

        // Step 1: bitmap -> contiguous ranges (relative to row group start).
        // Step 2: coalesce ranges with small gaps to reduce range count.
        RowRanges contiguous = BitmapToContiguousRanges(bitmap, rg_start_row, rg_end_row);
        RowRanges coalesced = CoalesceNearbyRanges(contiguous, hole_size_limit);

        auto rg_row_count = static_cast<int64_t>(rg_end_row - rg_start_row);
        if (coalesced.IsEmpty()) {
            continue;
        }
        if (coalesced.RowCount() == rg_row_count) {
            target_row_groups.emplace_back(row_group);
        } else {
            target_row_groups.emplace_back(rg_index, true, std::move(coalesced));
        }
    }
    return target_row_groups;
}

Result<TargetRowGroups> ParquetFileBatchReader::RefineRowRangesByTrimming(
    const RoaringBitmap32& bitmap, const TargetRowGroups& src_row_groups,
    const std::vector<int32_t>& column_indices) const {
    TargetRowGroups target_row_groups;
    target_row_groups.reserve(src_row_groups.size());
    for (const auto& row_group : src_row_groups) {
        auto filtered = TrimRowGroupPageRanges(bitmap, row_group, column_indices);
        if (!filtered.GetRowRanges().IsEmpty()) {
            target_row_groups.emplace_back(std::move(filtered));
        }
    }
    return target_row_groups;
}

TargetRowGroup ParquetFileBatchReader::TrimRowGroupPageRanges(
    const RoaringBitmap32& bitmap, const TargetRowGroup& row_group,
    const std::vector<int32_t>& column_indices) const {
    int32_t row_group_idx = row_group.GetRowGroupIndex();
    const auto& [rg_start_row, rg_end_row] = reader_->GetAllRowGroupRanges()[row_group_idx];
    if (bitmap.ContainsRange(rg_start_row, rg_end_row)) {
        return row_group;
    }
    auto rg_page_index_reader = reader_->GetRowGroupPageIndexReader(row_group_idx);
    if (!rg_page_index_reader) {
        return row_group;
    }
    uint64_t rg_row_count = rg_end_row - rg_start_row;

    RowRanges row_ranges = row_group.GetRowRanges();
    for (int32_t col_index : column_indices) {
        auto offset_index = rg_page_index_reader->GetOffsetIndex(col_index);
        if (!offset_index) {
            continue;
        }
        auto page_ranges = ComputeColumnPageRanges(bitmap, offset_index->page_locations(),
                                                   rg_start_row, rg_row_count);
        row_ranges = RowRanges::Intersection(row_ranges, page_ranges);
    }
    if (row_ranges.RowCount() == static_cast<int64_t>(rg_row_count)) {
        return row_group;
    } else {
        return TargetRowGroup(row_group_idx, true, std::move(row_ranges));
    }
}

RowRanges ParquetFileBatchReader::ComputeColumnPageRanges(
    const RoaringBitmap32& bitmap, const std::vector<::parquet::PageLocation>& page_locations,
    uint64_t rg_start_row, uint64_t rg_row_count) {
    RowRanges page_row_ranges;
    for (size_t page_idx = 0; page_idx < page_locations.size(); ++page_idx) {
        // half open interval [first_row, last_row)
        auto first_row = page_locations[page_idx].first_row_index;
        auto last_row = page_idx + 1 < page_locations.size()
                            ? page_locations[page_idx + 1].first_row_index
                            : rg_row_count;

        if (!bitmap.ContainsAny(rg_start_row + first_row, rg_start_row + last_row)) {
            continue;
        }
        // closed interval [range_start_row, range_end_row]
        auto range_start_row = bitmap.NextValue(rg_start_row + first_row);
        auto range_end_row = bitmap.PreviousValue(rg_start_row + last_row);
        if (!range_start_row.has_value() || !range_end_row.has_value()) {
            continue;
        }
        page_row_ranges.Add(
            Range(range_start_row.value() - rg_start_row, range_end_row.value() - rg_start_row));
    }
    return page_row_ranges;
}

// Uses page-level column index statistics to filter row groups and store per-row-group
// RowRanges for true page-level skipping. A row group is excluded if ALL its pages are
// determined to not match the predicate. For partially matched row groups, RowRanges
// are stored for page-level filtering during reading.
Result<TargetRowGroups> ParquetFileBatchReader::FilterRowGroupsByPageIndex(
    const std::shared_ptr<Predicate>& predicate,
    const std::map<std::string, int32_t>& column_name_to_index,
    const TargetRowGroups& src_row_groups) const {
    if (!predicate) {
        return src_row_groups;
    }

    auto page_index_reader = reader_->GetPageIndexReader();
    if (!page_index_reader) {
        PAIMON_LOG_DEBUG(logger_,
                         "Page index not available in file, skipping page-level filtering (%s)",
                         PARQUET_WRITE_ENABLE_PAGE_INDEX);
        return src_row_groups;
    }

    auto file_metadata = reader_->GetFileReader()->parquet_reader()->metadata();

    TargetRowGroups target_row_groups;

    for (const auto& row_group : src_row_groups) {
        int32_t row_group_idx = row_group.GetRowGroupIndex();
        auto result =
            reader_->CalculateFilteredRowRanges(row_group_idx, predicate, column_name_to_index);

        if (!result.ok()) {
            target_row_groups.emplace_back(row_group);
            continue;
        }

        const auto& row_ranges = result.value();
        if (!row_ranges.IsEmpty()) {
            int64_t rg_row_count = file_metadata->RowGroup(row_group_idx)->num_rows();
            auto intersection = row_group.IsPartiallyMatched()
                                    ? RowRanges::Intersection(row_group.GetRowRanges(), row_ranges)
                                    : row_ranges;
            if (intersection.IsEmpty()) {
                continue;
            }
            if (intersection.RowCount() < rg_row_count) {
                target_row_groups.emplace_back(row_group_idx, true, intersection);
            } else {
                target_row_groups.emplace_back(row_group);
            }
        }
    }

    return target_row_groups;
}

Result<BatchReader::ReadBatch> ParquetFileBatchReader::NextBatch() {
    try {
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::RecordBatch> batch, reader_->Next());
        if (batch == nullptr) {
            row_mapping_.clear();
            return BatchReader::MakeEofBatch();
        }
        PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(std::shared_ptr<arrow::Array> array,
                                          batch->ToStructArray());
        if (has_geospatial_columns_) {
            if (auto* parquet_reader = reader_->GetFileReader()->parquet_reader()) {
                if (const auto& metadata = parquet_reader->metadata()) {
                    PAIMON_ASSIGN_OR_RAISE(
                        array, RestoreArrayGeospatialMetadata(array, *metadata->schema(),
                                                              reader_->GetTargetColumnIndices()));
                }
            }
        }
        PAIMON_RETURN_NOT_OK_FROM_ARROW(array->Validate());
        PAIMON_ASSIGN_OR_RAISE(
            array, ParquetReadTypeAdapter::AdaptArray(array, read_data_type_, arrow_pool_));
        PAIMON_RETURN_NOT_OK(GenerateRowMapping(array->length()));
        std::unique_ptr<ArrowArray> c_array = std::make_unique<ArrowArray>();
        std::unique_ptr<ArrowSchema> c_schema = std::make_unique<ArrowSchema>();
        ScopeGuard release_roots([&]() {
            ArrowArrayRelease(c_array.get());
            ArrowSchemaRelease(c_schema.get());
        });
        PAIMON_RETURN_NOT_OK_FROM_ARROW(arrow::ExportArray(*array, c_array.get(), c_schema.get()));
        PAIMON_RETURN_NOT_OK(AddArrowArrayLifetime(c_array.get(), c_schema.get(), arrow_pool_));

        read_rows_ += array->length();
        read_batch_count_++;
        metrics_->SetCounter(ParquetMetrics::READ_ROWS, read_rows_);
        metrics_->SetCounter(ParquetMetrics::READ_BATCH_COUNT, read_batch_count_);

        release_roots.Release();
        return make_pair(std::move(c_array), std::move(c_schema));
    }
    PAIMON_PARQUET_CATCH_AND_RETURN_STATUS("ParquetFileBatchReader::NextBatch")
}

Result<std::vector<std::pair<uint64_t, uint64_t>>> ParquetFileBatchReader::GenReadRanges(
    bool* need_prefetch) const {
    try {
        *need_prefetch = true;
        return reader_->GetAllRowGroupRanges();
    }
    PAIMON_PARQUET_CATCH_AND_RETURN_STATUS("ParquetFileBatchReader::GenReadRanges")
}

Result<std::vector<std::pair<uint64_t, uint64_t>>> ParquetFileBatchReader::PreBufferRange() {
    return reader_->GetPreBufferRanges();
}

Result<::parquet::ReaderProperties> ParquetFileBatchReader::CreateReaderProperties(
    const std::shared_ptr<arrow::MemoryPool>& pool,
    const std::map<std::string, std::string>& options, const std::optional<ReadHints>& hints) {
    ::parquet::ReaderProperties reader_properties;
    // TODO(jinli.zjw): set more ReaderProperties (compare with java)
    PAIMON_ASSIGN_OR_RAISE(bool enable_pre_buffer, ResolvePreBufferEnabled(options, hints));
    if (enable_pre_buffer) {
        reader_properties.enable_buffered_stream();
    } else {
        reader_properties.disable_buffered_stream();
    }
    return reader_properties;
}

Result<::parquet::ArrowReaderProperties> ParquetFileBatchReader::CreateArrowReaderProperties(
    const std::shared_ptr<arrow::MemoryPool>& pool,
    const std::map<std::string, std::string>& options, int32_t batch_size,
    const std::optional<ReadHints>& hints) {
    PAIMON_ASSIGN_OR_RAISE(
        uint32_t executor_thread_count,
        OptionsUtils::GetValueFromMap<uint32_t>(options, PARQUET_READ_EXECUTOR_THREAD_COUNT,
                                                DEFAULT_PARQUET_READ_EXECUTOR_THREAD_COUNT));

    ::parquet::ArrowReaderProperties arrow_reader_props;
    // TODO(jinli.zjw): set more ArrowReaderProperties (compare with java)
    PAIMON_ASSIGN_OR_RAISE(bool enable_pre_buffer, ResolvePreBufferEnabled(options, hints));
    arrow_reader_props.set_pre_buffer(enable_pre_buffer);
    arrow_reader_props.set_batch_size(static_cast<int64_t>(batch_size));
    if (executor_thread_count != 0) {
        PAIMON_RETURN_NOT_OK_FROM_ARROW(arrow::SetCpuThreadPoolCapacity(executor_thread_count));
        arrow_reader_props.set_use_threads(true);
    } else {
        arrow_reader_props.set_use_threads(false);
    }
    PAIMON_ASSIGN_OR_RAISE(bool cache_lazy, OptionsUtils::GetValueFromMap<bool>(
                                                options, PARQUET_READ_CACHE_OPTION_LAZY, false));
    PAIMON_ASSIGN_OR_RAISE(
        int64_t cache_prefetch_limit,
        OptionsUtils::GetValueFromMap<int64_t>(options, PARQUET_READ_CACHE_OPTION_PREFETCH_LIMIT,
                                               DEFAULT_PARQUET_READ_CACHE_OPTION_PREFETCH_LIMIT));
    PAIMON_ASSIGN_OR_RAISE(
        int64_t cache_hole_size_limit,
        OptionsUtils::GetValueFromMap<int64_t>(options, PARQUET_READ_CACHE_OPTION_HOLE_SIZE_LIMIT,
                                               DEFAULT_PARQUET_READ_CACHE_OPTION_HOLE_SIZE_LIMIT));
    PAIMON_ASSIGN_OR_RAISE(
        int64_t cache_range_size_limit,
        OptionsUtils::GetValueFromMap<int64_t>(options, PARQUET_READ_CACHE_OPTION_RANGE_SIZE_LIMIT,
                                               DEFAULT_PARQUET_READ_CACHE_OPTION_RANGE_SIZE_LIMIT));
    if (cache_hole_size_limit < 0) {
        return Status::Invalid(fmt::format("{} must be non-negative, but was {}",
                                           PARQUET_READ_CACHE_OPTION_HOLE_SIZE_LIMIT,
                                           cache_hole_size_limit));
    }
    if (cache_range_size_limit <= cache_hole_size_limit) {
        return Status::Invalid(fmt::format("{} must be greater than {}, but was {} <= {}",
                                           PARQUET_READ_CACHE_OPTION_RANGE_SIZE_LIMIT,
                                           PARQUET_READ_CACHE_OPTION_HOLE_SIZE_LIMIT,
                                           cache_range_size_limit, cache_hole_size_limit));
    }
    auto cache_option = arrow::io::CacheOptions::Defaults();
    cache_option.lazy = cache_lazy;
    cache_option.prefetch_limit = cache_prefetch_limit;
    cache_option.hole_size_limit = cache_hole_size_limit;
    cache_option.range_size_limit = cache_range_size_limit;
    arrow_reader_props.set_cache_options(cache_option);
    return arrow_reader_props;
}

// Nested column index computation

Status ParquetFileBatchReader::CollectLeafIndices(const std::shared_ptr<arrow::Field>& read_field,
                                                  const std::shared_ptr<arrow::Field>& file_field,
                                                  int32_t* leaf_index,
                                                  std::vector<int32_t>* indices) {
    const auto& read_type = read_field->type();
    const auto& file_type = file_field->type();
    if (file_type->id() != read_type->id() || GeospatialType::IsGeospatial(*file_field) ||
        GeospatialType::IsGeospatial(*read_field)) {
        PAIMON_RETURN_NOT_OK(GeospatialType::ValidateEvolution(*file_field, *read_field));
    }
    if (file_type->id() == arrow::Type::STRUCT) {
        // FieldMappingReader handles reordering. Direct projections must retain file order.
        int32_t next_child = 0;
        for (const auto& file_child : file_type->fields()) {
            if (next_child < read_type->num_fields() &&
                read_type->field(next_child)->name() == file_child->name()) {
                PAIMON_RETURN_NOT_OK(CollectLeafIndices(read_type->field(next_child), file_child,
                                                        leaf_index, indices));
                ++next_child;
            } else {
                SkipLeafIndices(file_child->type(), leaf_index);
            }
        }
        if (next_child != read_type->num_fields()) {
            return Status::Invalid("Parquet nested field ", read_field->name(), ".",
                                   read_type->field(next_child)->name(),
                                   " is missing or out of file order");
        }
    } else if (file_type->id() == arrow::Type::LIST) {
        // Keep behavior aligned with ORC path: list/map inner partial projection
        // is currently unsupported and should fail-fast.
        if (!HasSameNestedProjectionShape(read_type, file_type)) {
            return Status::Invalid(fmt::format(
                "Parquet does not support partial projection inside list/map: src {} vs target {}",
                file_type->ToString(), read_type->ToString()));
        }
        const auto& read_list = static_cast<const arrow::ListType&>(*read_type);
        const auto& file_list = static_cast<const arrow::ListType&>(*file_type);
        PAIMON_RETURN_NOT_OK(CollectLeafIndices(read_list.value_field(), file_list.value_field(),
                                                leaf_index, indices));
    } else if (file_type->id() == arrow::Type::FIXED_SIZE_LIST) {
        if (!HasSameNestedProjectionShape(read_type, file_type)) {
            return Status::Invalid(fmt::format(
                "Parquet does not support partial projection inside list/map: src {} vs target {}",
                file_type->ToString(), read_type->ToString()));
        }
        const auto& read_vector = checked_cast<const arrow::FixedSizeListType&>(*read_type);
        const auto& file_vector = checked_cast<const arrow::FixedSizeListType&>(*file_type);
        PAIMON_RETURN_NOT_OK(CollectLeafIndices(read_vector.value_field(),
                                                file_vector.value_field(), leaf_index, indices));
    } else if (file_type->id() == arrow::Type::MAP) {
        if (!HasSameNestedProjectionShape(read_type, file_type)) {
            return Status::Invalid(fmt::format(
                "Parquet does not support partial projection inside list/map: src {} vs target {}",
                file_type->ToString(), read_type->ToString()));
        }
        const auto& read_map = static_cast<const arrow::MapType&>(*read_type);
        const auto& file_map = static_cast<const arrow::MapType&>(*file_type);
        PAIMON_RETURN_NOT_OK(
            CollectLeafIndices(read_map.key_field(), file_map.key_field(), leaf_index, indices));
        PAIMON_RETURN_NOT_OK(
            CollectLeafIndices(read_map.item_field(), file_map.item_field(), leaf_index, indices));
    } else {
        // Leaf column — collect its index.
        indices->push_back((*leaf_index)++);
    }
    return Status::OK();
}

void ParquetFileBatchReader::SkipLeafIndices(const std::shared_ptr<arrow::DataType>& file_type,
                                             int32_t* leaf_index) {
    if (ArrowSchemaValidator::IsNestedType(file_type)) {
        for (int32_t i = 0; i < file_type->num_fields(); i++) {
            SkipLeafIndices(file_type->field(i)->type(), leaf_index);
        }
    } else {
        (*leaf_index)++;
    }
}

Result<std::vector<int32_t>> ParquetFileBatchReader::ComputeNestedColumnIndices(
    const std::shared_ptr<arrow::Schema>& read_schema,
    const std::shared_ptr<arrow::Schema>& file_schema) {
    std::vector<int32_t> indices;
    std::vector<int32_t> file_field_leaf_starts;
    file_field_leaf_starts.reserve(file_schema->num_fields());

    int32_t file_leaf_index = 0;
    for (const auto& file_field : file_schema->fields()) {
        file_field_leaf_starts.push_back(file_leaf_index);
        SkipLeafIndices(file_field->type(), &file_leaf_index);
    }

    const auto& file_fields = file_schema->fields();
    for (const auto& read_field : read_schema->fields()) {
        int32_t file_field_idx = -1;
        for (int32_t i = 0; i < static_cast<int32_t>(file_fields.size()); ++i) {
            if (file_fields[i]->name() == read_field->name()) {
                file_field_idx = i;
                break;
            }
        }
        if (file_field_idx < 0) {
            return Status::Invalid(
                fmt::format("Field '{}' in read schema does not exist in parquet file schema",
                            read_field->name()));
        }
        int32_t leaf_index = file_field_leaf_starts[file_field_idx];
        PAIMON_RETURN_NOT_OK(
            CollectLeafIndices(read_field, file_fields[file_field_idx], &leaf_index, &indices));
    }
    return indices;
}

Status ParquetFileBatchReader::UpdateAllTargetRowRanges(
    const std::vector<TargetRowGroup>& target_row_groups) {
    row_mapping_.clear();
    auto all_row_group_ranges = reader_->GetAllRowGroupRanges();
    RowRanges all_ranges;
    for (const auto& target_row_group : target_row_groups) {
        auto row_group_idx = target_row_group.GetRowGroupIndex();
        for (const auto& range : target_row_group.GetRowRanges().GetRanges()) {
            all_ranges.Add(Range(all_row_group_ranges[row_group_idx].first + range.from,
                                 all_row_group_ranges[row_group_idx].first + range.to));
        }
    }
    all_row_ranges_ = std::move(all_ranges);
    return Status::OK();
}

Status ParquetFileBatchReader::GenerateRowMapping(int64_t batch_length) {
    const std::vector<Range>& all_ranges = all_row_ranges_.GetRanges();
    PAIMON_ASSIGN_OR_RAISE(int64_t batch_start_row, reader_->GetPreviousBatchFirstRowNumber());

    auto cur_range_it =
        std::upper_bound(all_ranges.begin(), all_ranges.end(), batch_start_row,
                         [](int64_t value, const Range& r) { return value < r.from; });
    if (cur_range_it == all_ranges.begin()) {
        return Status::Invalid("No range found!");
    }
    --cur_range_it;
    if (batch_start_row < cur_range_it->from || batch_start_row > cur_range_it->to) {
        return Status::Invalid(
            fmt::format("Batch start row {} is not in the current range [{}, {}]!", batch_start_row,
                        cur_range_it->from, cur_range_it->to));
    }

    std::vector<uint64_t> row_mapping;
    row_mapping.reserve(batch_length);
    int64_t global_row = batch_start_row;
    for (int64_t i = 0; i < batch_length; ++i) {
        if (global_row > cur_range_it->to) {
            ++cur_range_it;
            if (cur_range_it == all_ranges.end()) {
                return Status::Invalid("Batch length exceeds the total row ranges!");
            }
            global_row = cur_range_it->from;
        }
        row_mapping.push_back(global_row);
        global_row++;
    }
    row_mapping_ = std::move(row_mapping);
    return Status::OK();
}
}  // namespace paimon::parquet
