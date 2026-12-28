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

#include "paimon/core/operation/key_value_file_store_scan.h"

#include <cmath>
#include <cstdint>
#include <exception>
#include <map>
#include <optional>
#include <set>
#include <string_view>
#include <utility>

#include "arrow/type.h"
#include "fmt/format.h"
#include "paimon/common/data/binary_array.h"
#include "paimon/common/data/binary_row.h"
#include "paimon/common/data/binary_row_writer.h"
#include "paimon/common/predicate/predicate_filter.h"
#include "paimon/common/types/data_field.h"
#include "paimon/common/utils/checked_cast.h"
#include "paimon/common/utils/date_time_utils.h"
#include "paimon/common/utils/field_type_utils.h"
#include "paimon/common/utils/fields_comparator.h"
#include "paimon/common/utils/object_utils.h"
#include "paimon/core/casting/decimal_to_decimal_cast_executor.h"
#include "paimon/core/core_options.h"
#include "paimon/core/io/data_file_meta.h"
#include "paimon/core/schema/schema_manager.h"
#include "paimon/core/schema/table_schema.h"
#include "paimon/core/stats/simple_stats.h"
#include "paimon/core/stats/simple_stats_evolution.h"
#include "paimon/core/stats/simple_stats_evolutions.h"
#include "paimon/data/decimal.h"
#include "paimon/data/timestamp.h"
#include "paimon/options/merge_engine.h"
#include "paimon/predicate/leaf_predicate.h"
#include "paimon/predicate/literal.h"
#include "paimon/predicate/predicate.h"
#include "paimon/predicate/predicate_utils.h"

namespace arrow {
class Schema;
}  // namespace arrow

namespace paimon {
class Executor;
class ManifestFile;
class ManifestList;
class MemoryPool;
class ScanFilter;
class SnapshotManager;

namespace {

bool WriteKeyLiteralToRow(int32_t pos, const Literal& raw_literal, FieldType field_type,
                          const std::shared_ptr<arrow::DataType>& arrow_type,
                          BinaryRowWriter* writer) {
    if (raw_literal.IsNull() || raw_literal.GetType() != field_type) {
        return false;
    }
    switch (field_type) {
        case FieldType::BOOLEAN:
            writer->WriteBoolean(pos, raw_literal.GetValue<bool>());
            return true;
        case FieldType::TINYINT:
            writer->WriteByte(pos, raw_literal.GetValue<int8_t>());
            return true;
        case FieldType::SMALLINT:
            writer->WriteShort(pos, raw_literal.GetValue<int16_t>());
            return true;
        case FieldType::INT:
        case FieldType::DATE:
        case FieldType::TIME:
            writer->WriteInt(pos, raw_literal.GetValue<int32_t>());
            return true;
        case FieldType::BIGINT:
            writer->WriteLong(pos, raw_literal.GetValue<int64_t>());
            return true;
        case FieldType::FLOAT: {
            float value = raw_literal.GetValue<float>();
            // FieldsComparator orders -0.0 < +0.0 and NaN == NaN, which diverges from SQL
            // equality; skip tuple pruning for NaN and signed zero.
            if (std::isnan(value) || value == 0.0f) {
                return false;
            }
            writer->WriteFloat(pos, value);
            return true;
        }
        case FieldType::DOUBLE: {
            double value = raw_literal.GetValue<double>();
            if (std::isnan(value) || value == 0.0) {
                return false;
            }
            writer->WriteDouble(pos, value);
            return true;
        }
        case FieldType::STRING:
        case FieldType::BINARY: {
            std::string value = raw_literal.GetValue<std::string>();
            writer->WriteStringView(pos, std::string_view{value});
            return true;
        }
        case FieldType::TIMESTAMP: {
            Timestamp ts = raw_literal.GetValue<Timestamp>();
            auto timestamp_type = checked_pointer_cast<arrow::TimestampType>(arrow_type);
            int32_t precision = DateTimeUtils::GetPrecisionFromType(timestamp_type);
            if (precision <= 3 && ts.GetNanoOfMillisecond() != 0) {
                return false;
            }
            writer->WriteTimestamp(pos, ts, precision);
            return true;
        }
        case FieldType::DECIMAL: {
            Result<Literal> scaled = DecimalToDecimalCastExecutor().Cast(raw_literal, arrow_type);
            if (!scaled.ok() || scaled.value().IsNull() ||
                !(scaled.value().GetValue<Decimal>() == raw_literal.GetValue<Decimal>())) {
                return false;
            }
            const auto* decimal_type = checked_cast<const arrow::Decimal128Type*>(arrow_type.get());
            writer->WriteDecimal(pos, scaled.value().GetValue<Decimal>(),
                                 decimal_type->precision());
            return true;
        }
        default:
            return false;
    }
}

bool HasNaNInFields(const BinaryRow& row,
                    const std::vector<std::pair<int32_t, FieldType>>& float_fields) {
    for (const auto& [pos, type] : float_fields) {
        if (type == FieldType::FLOAT) {
            if (std::isnan(row.GetFloat(pos))) {
                return true;
            }
        } else if (type == FieldType::DOUBLE) {
            if (std::isnan(row.GetDouble(pos))) {
                return true;
            }
        }
    }
    return false;
}

}  // namespace

KeyValueFileStoreScan::~KeyValueFileStoreScan() = default;

Result<std::unique_ptr<KeyValueFileStoreScan>> KeyValueFileStoreScan::Create(
    const std::shared_ptr<SnapshotManager>& snapshot_manager,
    const std::shared_ptr<SchemaManager>& schema_manager,
    const std::shared_ptr<ManifestList>& manifest_list,
    const std::shared_ptr<ManifestFile>& manifest_file,
    const std::shared_ptr<TableSchema>& table_schema,
    const std::shared_ptr<arrow::Schema>& arrow_schema,
    const std::shared_ptr<ScanFilter>& scan_filters, const CoreOptions& core_options,
    const std::shared_ptr<Executor>& executor, const std::shared_ptr<MemoryPool>& pool) {
    auto scan = std::unique_ptr<KeyValueFileStoreScan>(
        new KeyValueFileStoreScan(snapshot_manager, schema_manager, manifest_list, manifest_file,
                                  table_schema, arrow_schema, core_options, executor, pool));
    PAIMON_RETURN_NOT_OK(
        scan->SplitAndSetFilter(table_schema->PartitionKeys(), arrow_schema, scan_filters));
    PAIMON_ASSIGN_OR_RAISE(std::vector<std::string> trimmed_pk, table_schema->TrimmedPrimaryKeys());
    PAIMON_RETURN_NOT_OK(scan->SplitAndSetKeyValueFilter(trimmed_pk));

    return scan;
}

Result<bool> KeyValueFileStoreScan::FilterByStats(const ManifestEntry& entry) const {
    PAIMON_ASSIGN_OR_RAISE(bool value_filter_enabled, IsValueFilterEnabled(entry.Level()));
    if (value_filter_enabled) {
        PAIMON_ASSIGN_OR_RAISE(bool filtered, FilterByValueFilter(entry));
        if (!filtered) {
            return false;
        }
    }

    if (key_filter_ != nullptr) {
        const auto& stats = entry.File()->key_stats;
        PAIMON_ASSIGN_OR_RAISE(
            bool key_stats_match,
            key_filter_->Test(schema_, entry.File()->row_count, stats.MinValues(),
                              stats.MaxValues(), stats.NullCounts()));
        if (!key_stats_match) {
            return false;
        }
        // Exclude negative virtual buckets (e.g., BucketModeDefine::POSTPONE_BUCKET = -2), where
        // writers do not sort rows and min_key/max_key are only the first/last row rather than
        // lexicographic bounds. Also require matching schema_id so evolved primary-key physical
        // layouts are never compared with the current schema's FieldsComparator.
        if (entry.Bucket() >= 0 && entry.File()->schema_id == table_schema_->Id() &&
            key_tuple_comparator_ != nullptr && target_key_tuple_.has_value()) {
            const BinaryRow& min_key = entry.File()->min_key;
            const BinaryRow& max_key = entry.File()->max_key;
            const std::vector<int32_t>& compare_fields = key_tuple_comparator_->CompareFields();
            if (min_key.GetFieldCount() == trimmed_pk_count_ &&
                max_key.GetFieldCount() == trimmed_pk_count_ &&
                min_key.GetSegment().Data() != nullptr && max_key.GetSegment().Data() != nullptr &&
                min_key.GetSizeInBytes() >= min_key.GetFixedLengthPartSize() &&
                max_key.GetSizeInBytes() >= max_key.GetFixedLengthPartSize() &&
                !min_key.AnyNull(compare_fields) && !max_key.AnyNull(compare_fields) &&
                !HasNaNInFields(min_key, float_prefix_fields_) &&
                !HasNaNInFields(max_key, float_prefix_fields_)) {
                if (key_tuple_comparator_->CompareTo(*target_key_tuple_, min_key) < 0 ||
                    key_tuple_comparator_->CompareTo(*target_key_tuple_, max_key) > 0) {
                    return false;
                }
            }
        }
    }
    return true;
}

Result<std::vector<ManifestEntry>> KeyValueFileStoreScan::FilterWholeBucketByStats(
    std::vector<ManifestEntry>&& entries) const {
    return NoOverlapping(entries) ? FilterWholeBucketPerFile(std::move(entries))
                                  : FilterWholeBucketAllFiles(std::move(entries));
}

Status KeyValueFileStoreScan::SplitAndSetKeyValueFilter(
    const std::vector<std::string>& trimmed_pk) {
    if (predicates_ == nullptr) {
        return Status::OK();
    }
    // currently we can only perform filter push down on keys
    // consider this case:
    //   data file 1: insert key = a, value = 1
    //   data file 2: update key = a, value = 2
    //   filter: value = 1
    // if we perform filter push down on values, data file 1 will be chosen, but data
    // file 2 will be ignored, and the final result will be key = a, value = 1 while the
    // correct result is an empty set
    std::map<std::string, int32_t> trimmed_pk_to_idx =
        ObjectUtils::CreateIdentifierToIndexMap(trimmed_pk);
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<Predicate> key_predicate,
                           PredicateUtils::CreatePickedFieldFilter(predicates_, trimmed_pk_to_idx));
    if (key_predicate) {
        auto key_filter = std::dynamic_pointer_cast<PredicateFilter>(key_predicate);
        if (!key_filter) {
            return Status::Invalid("invalid key predicate, cannot cast to PredicateFilter");
        }
        WithKeyFilter(key_filter);
        PAIMON_RETURN_NOT_OK(InitKeyTupleFilter(key_predicate, trimmed_pk));
    }

    // Only set value filtering when there are predicates on non-primary-key fields.
    //
    // For primary key tables, we cannot safely push down arbitrary value predicates to each
    // individual file (see the comment above). When value filtering is enabled, we will filter
    // by stats either per file (when no overlapping) or by whole bucket (when overlapping).
    //
    // For key-only predicates, key_stats based filtering is enough and enabling value filtering
    // may trigger unsupported paths (e.g. DataFileMeta::value_stats_cols).
    std::set<std::string> field_names;
    PAIMON_RETURN_NOT_OK(PredicateUtils::GetAllNames(predicates_, &field_names));
    std::set<std::string> pk_names(trimmed_pk.begin(), trimmed_pk.end());
    bool has_non_pk_predicate = false;
    for (const auto& name : field_names) {
        if (pk_names.find(name) == pk_names.end()) {
            has_non_pk_predicate = true;
            break;
        }
    }
    if (has_non_pk_predicate) {
        // support value filter in bucket level
        WithValueFilter(predicates_);
    }
    return Status::OK();
}

Status KeyValueFileStoreScan::InitKeyTupleFilter(const std::shared_ptr<Predicate>& key_predicate,
                                                 const std::vector<std::string>& trimmed_pk) {
    key_tuple_comparator_.reset();
    target_key_tuple_.reset();
    float_prefix_fields_.clear();
    trimmed_pk_count_ = static_cast<int32_t>(trimmed_pk.size());
    if (!key_predicate || trimmed_pk.empty() || !pool_) {
        return Status::OK();
    }

    // Extract non-null EQUAL leaf predicates from top-level AND conjuncts.
    // Because every row in a key-value data file satisfies min_key <=_lex key <=_lex max_key,
    // any contiguous leading prefix (k_0 = v_0 AND ... AND k_{m-1} = v_{m-1}) satisfies
    // proj_m(min_key) <=_lex (v_0, ..., v_{m-1}) <=_lex proj_m(max_key).
    std::set<std::string> pk_name_set(trimmed_pk.begin(), trimmed_pk.end());
    std::map<std::string, Literal> equal_literals;
    for (const auto& split : PredicateUtils::SplitAnd(key_predicate)) {
        const auto* leaf = dynamic_cast<const LeafPredicate*>(split.get());
        if (!leaf || leaf->GetFunction().GetType() != Function::Type::EQUAL) {
            continue;
        }
        const std::string& field_name = leaf->FieldName();
        if (pk_name_set.find(field_name) == pk_name_set.end()) {
            continue;
        }
        const auto& literals = leaf->Literals();
        if (literals.size() != 1 || literals[0].IsNull()) {
            continue;
        }
        if (equal_literals.find(field_name) == equal_literals.end()) {
            equal_literals.emplace(field_name, literals[0]);
        }
    }

    size_t prefix_len = 0;
    while (prefix_len < trimmed_pk.size() &&
           equal_literals.find(trimmed_pk[prefix_len]) != equal_literals.end()) {
        ++prefix_len;
    }
    if (prefix_len == 0) {
        return Status::OK();
    }

    std::vector<std::string> prefix_names(trimmed_pk.begin(), trimmed_pk.begin() + prefix_len);
    PAIMON_ASSIGN_OR_RAISE(std::vector<DataField> prefix_fields,
                           table_schema_->GetFields(prefix_names));
    Result<std::unique_ptr<FieldsComparator>> comparator_result =
        FieldsComparator::Create(prefix_fields, /*is_ascending_order=*/true);
    if (!comparator_result.ok()) {
        // Unsupported key type for FieldsComparator: fall back safely to key_stats.
        return Status::OK();
    }

    BinaryRow target_row(static_cast<int32_t>(prefix_len));
    BinaryRowWriter writer(&target_row, /*initial_size=*/1024, pool_.get());
    writer.Reset();
    std::vector<std::pair<int32_t, FieldType>> float_prefix_fields;
    for (size_t i = 0; i < prefix_len; ++i) {
        const std::shared_ptr<arrow::DataType>& arrow_type = prefix_fields[i].Type();
        Result<FieldType> field_type_result = FieldTypeUtils::ConvertToFieldType(arrow_type->id());
        if (!field_type_result.ok()) {
            return Status::OK();
        }
        FieldType field_type = field_type_result.value();
        if (!WriteKeyLiteralToRow(static_cast<int32_t>(i), equal_literals.at(prefix_names[i]),
                                  field_type, arrow_type, &writer)) {
            return Status::OK();
        }
        if (field_type == FieldType::FLOAT || field_type == FieldType::DOUBLE) {
            float_prefix_fields.emplace_back(static_cast<int32_t>(i), field_type);
        }
    }
    writer.Complete();

    key_tuple_comparator_ = std::move(comparator_result).value();
    target_key_tuple_ = std::move(target_row);
    float_prefix_fields_ = std::move(float_prefix_fields);
    return Status::OK();
}

Result<bool> KeyValueFileStoreScan::IsValueFilterEnabled(int32_t level) const {
    if (value_filter_ == nullptr) {
        return false;
    }
    switch (scan_mode_) {
        case ScanMode::ALL:
            return value_filter_force_enabled_ &&
                   (value_filter_level_filter_ == nullptr || value_filter_level_filter_(level));
        case ScanMode::DELTA:
            return false;
        case ScanMode::CHANGELOG: {
            ChangelogProducer producer = core_options_.GetChangelogProducer();
            return producer == ChangelogProducer::LOOKUP ||
                   producer == ChangelogProducer::FULL_COMPACTION;
        }
        default:
            return Status::NotImplemented("unknown scan mode");
    }
}

Result<bool> KeyValueFileStoreScan::FilterByValueFilter(const ManifestEntry& entry) const {
    if (!value_filter_) {
        return true;
    }

    const auto& meta = entry.File();

    std::shared_ptr<TableSchema> data_schema = table_schema_;
    std::shared_ptr<Predicate> trimmed_predicates = value_filter_;
    int64_t data_schema_id = meta->schema_id;
    if (data_schema_id != table_schema_->Id()) {
        PAIMON_ASSIGN_OR_RAISE(data_schema, schema_manager_->ReadSchema(data_schema_id));
    }

    auto evolution = evolutions_->GetOrCreate(data_schema);
    if (data_schema_id != table_schema_->Id()) {
        PAIMON_ASSIGN_OR_RAISE(trimmed_predicates,
                               ReconstructPredicateWithNonCastedFields(value_filter_, evolution));
    }
    if (!trimmed_predicates) {
        return true;
    }
    auto predicate_filter = std::dynamic_pointer_cast<PredicateFilter>(trimmed_predicates);
    if (!predicate_filter) {
        return Status::Invalid("invalid value predicate, cannot cast to PredicateFilter");
    }

    PAIMON_ASSIGN_OR_RAISE(
        SimpleStatsEvolution::EvolutionStats new_stats,
        evolution->Evolution(meta->value_stats, meta->row_count, meta->value_stats_cols));

    bool predicate_result = false;
    try {
        PAIMON_ASSIGN_OR_RAISE(
            predicate_result,
            predicate_filter->Test(schema_, meta->row_count, *(new_stats.min_values),
                                   *(new_stats.max_values), *(new_stats.null_counts)));
    } catch (const std::exception& e) {
        return Status::Invalid(fmt::format("FilterByValueFilter failed for file {}, with {} error",
                                           meta->file_name, e.what()));
    } catch (...) {
        return Status::Invalid(fmt::format(
            "FilterByValueFilter failed for file {}, with unknown error", meta->file_name));
    }
    if (!predicate_result) {
        return false;
    }

    return TestFileIndex(value_filter_, meta, evolution, data_schema);
}

bool KeyValueFileStoreScan::NoOverlapping(const std::vector<ManifestEntry>& entries) {
    if (entries.size() <= 1) {
        return true;
    }
    std::set<int32_t> level_set;
    for (const auto& entry : entries) {
        level_set.insert(entry.File()->level);
    }
    if (level_set.find(0) != level_set.end()) {
        // level 0 files have overlapping
        return false;
    }
    // have different level, have overlapping
    return level_set.size() == 1;
}

Result<std::vector<ManifestEntry>> KeyValueFileStoreScan::FilterWholeBucketPerFile(
    std::vector<ManifestEntry>&& entries) const {
    std::vector<ManifestEntry> filtered_entries;
    filtered_entries.reserve(entries.size());
    for (auto& entry : entries) {
        PAIMON_ASSIGN_OR_RAISE(bool filtered, FilterByValueFilter(entry));
        if (filtered) {
            filtered_entries.emplace_back(std::move(entry));
        }
    }
    return filtered_entries;
}

Result<std::vector<ManifestEntry>> KeyValueFileStoreScan::FilterWholeBucketAllFiles(
    std::vector<ManifestEntry>&& entries) const {
    // TODO(xinyu.lxy): Check whether Java's whole-bucket pruning is safe for aggregation and
    // partial updates with DV merge-on-read. A predicate may match only after merging files,
    // e.g. v = 100 when the same key has 40 in a compacted file and 60 in L0 with SUM.
    if (!core_options_.DeletionVectorsEnabled() &&
        (core_options_.GetMergeEngine() == MergeEngine::AGGREGATE ||
         core_options_.GetMergeEngine() == MergeEngine::PARTIAL_UPDATE)) {
        return entries;
    }
    // entries come from the same bucket, if any of it doesn't meet the request, we could
    // filter the bucket.
    for (auto& entry : entries) {
        PAIMON_ASSIGN_OR_RAISE(bool filtered, FilterByValueFilter(entry));
        if (filtered) {
            return std::move(entries);
        }
    }
    return std::vector<ManifestEntry>();
}

KeyValueFileStoreScan::KeyValueFileStoreScan(
    const std::shared_ptr<SnapshotManager>& snapshot_manager,
    const std::shared_ptr<SchemaManager>& schema_manager,
    const std::shared_ptr<ManifestList>& manifest_list,
    const std::shared_ptr<ManifestFile>& manifest_file,
    const std::shared_ptr<TableSchema>& table_schema, const std::shared_ptr<arrow::Schema>& schema,
    const CoreOptions& core_options, const std::shared_ptr<Executor>& executor,
    const std::shared_ptr<MemoryPool>& pool)
    : FileStoreScan(snapshot_manager, schema_manager, manifest_list, manifest_file, table_schema,
                    schema, core_options, executor, pool) {
    evolutions_ = std::make_shared<SimpleStatsEvolutions>(table_schema, pool);
}

}  // namespace paimon
