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

#include "paimon/core/operation/key_tuple_filter.h"

#include <cmath>
#include <cstddef>
#include <map>
#include <set>
#include <utility>

#include "arrow/type.h"
#include "paimon/common/data/binary_row_writer.h"
#include "paimon/common/predicate/literal_converter.h"
#include "paimon/common/types/data_field.h"
#include "paimon/common/utils/checked_cast.h"
#include "paimon/common/utils/date_time_utils.h"
#include "paimon/common/utils/field_type_utils.h"
#include "paimon/common/utils/fields_comparator.h"
#include "paimon/core/casting/decimal_to_decimal_cast_executor.h"
#include "paimon/core/io/data_file_meta.h"
#include "paimon/core/manifest/manifest_entry.h"
#include "paimon/core/schema/table_schema.h"
#include "paimon/data/decimal.h"
#include "paimon/data/timestamp.h"
#include "paimon/memory/memory_pool.h"
#include "paimon/predicate/leaf_predicate.h"
#include "paimon/predicate/literal.h"
#include "paimon/predicate/predicate.h"
#include "paimon/predicate/predicate_utils.h"
#include "paimon/status.h"

namespace paimon {

KeyTupleFilter::KeyTupleFilter(int64_t schema_id, int32_t trimmed_pk_count,
                               std::shared_ptr<MemoryPool> pool,
                               std::unique_ptr<FieldsComparator> comparator,
                               BinaryRow target_key_tuple,
                               std::vector<std::pair<int32_t, FieldType>> float_prefix_fields)
    : schema_id_(schema_id),
      trimmed_pk_count_(trimmed_pk_count),
      pool_(std::move(pool)),
      comparator_(std::move(comparator)),
      target_key_tuple_(std::move(target_key_tuple)),
      float_prefix_fields_(std::move(float_prefix_fields)) {}

KeyTupleFilter::~KeyTupleFilter() = default;

Result<std::unique_ptr<KeyTupleFilter>> KeyTupleFilter::Create(
    const std::shared_ptr<Predicate>& key_predicate,
    const std::shared_ptr<TableSchema>& table_schema, const std::vector<std::string>& trimmed_pk,
    const std::shared_ptr<MemoryPool>& pool) {
    if (!key_predicate || !table_schema || trimmed_pk.empty() || !pool) {
        return std::unique_ptr<KeyTupleFilter>();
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
        equal_literals.emplace(field_name, literals[0]);
    }

    size_t prefix_len = 0;
    while (prefix_len < trimmed_pk.size() &&
           equal_literals.find(trimmed_pk[prefix_len]) != equal_literals.end()) {
        ++prefix_len;
    }
    if (prefix_len == 0) {
        return std::unique_ptr<KeyTupleFilter>();
    }

    std::vector<std::string> prefix_names(trimmed_pk.begin(), trimmed_pk.begin() + prefix_len);
    PAIMON_ASSIGN_OR_RAISE(std::vector<DataField> prefix_fields,
                           table_schema->GetFields(prefix_names));
    Result<std::unique_ptr<FieldsComparator>> comparator_result =
        FieldsComparator::Create(prefix_fields, /*is_ascending_order=*/true);
    if (!comparator_result.ok()) {
        // Unsupported key type for FieldsComparator: fall back safely to key_stats.
        return std::unique_ptr<KeyTupleFilter>();
    }

    BinaryRow target_row(static_cast<int32_t>(prefix_len));
    BinaryRowWriter writer(&target_row, /*initial_size=*/1024, pool.get());
    writer.Reset();
    std::vector<std::pair<int32_t, FieldType>> float_prefix_fields;
    for (size_t i = 0; i < prefix_len; ++i) {
        const std::shared_ptr<arrow::DataType>& arrow_type = prefix_fields[i].Type();
        Result<FieldType> field_type_result = FieldTypeUtils::ConvertToFieldType(arrow_type->id());
        if (!field_type_result.ok()) {
            return std::unique_ptr<KeyTupleFilter>();
        }
        FieldType field_type = field_type_result.value();
        Literal literal = equal_literals.at(prefix_names[i]);
        if (literal.IsNull() || literal.GetType() != field_type) {
            return std::unique_ptr<KeyTupleFilter>();
        }
        if (field_type == FieldType::FLOAT) {
            auto value = literal.GetValue<float>();
            // FieldsComparator orders -0.0 < +0.0 and NaN == NaN, which diverges from SQL
            // equality; skip tuple pruning for NaN and signed zero.
            if (std::isnan(value) || value == 0.0f) {
                return std::unique_ptr<KeyTupleFilter>();
            }
            float_prefix_fields.emplace_back(static_cast<int32_t>(i), field_type);
        } else if (field_type == FieldType::DOUBLE) {
            auto value = literal.GetValue<double>();
            if (std::isnan(value) || value == 0.0) {
                return std::unique_ptr<KeyTupleFilter>();
            }
            float_prefix_fields.emplace_back(static_cast<int32_t>(i), field_type);
        } else if (field_type == FieldType::TIMESTAMP) {
            if (!arrow_type || arrow_type->id() != arrow::Type::TIMESTAMP) {
                return std::unique_ptr<KeyTupleFilter>();
            }
            auto timestamp_type = checked_pointer_cast<arrow::TimestampType>(arrow_type);
            int32_t precision = DateTimeUtils::GetPrecisionFromType(timestamp_type);
            if (Timestamp::IsCompact(precision) &&
                literal.GetValue<Timestamp>().GetNanoOfMillisecond() != 0) {
                return std::unique_ptr<KeyTupleFilter>();
            }
        } else if (field_type == FieldType::DECIMAL) {
            Result<Literal> scaled = DecimalToDecimalCastExecutor().Cast(literal, arrow_type);
            if (!scaled.ok() || scaled.value().IsNull() ||
                !(scaled.value().GetValue<Decimal>() == literal.GetValue<Decimal>())) {
                return std::unique_ptr<KeyTupleFilter>();
            }
            literal = std::move(scaled).value();
        }
        Status write_status = LiteralConverter::WriteLiteralToRow(static_cast<int32_t>(i), literal,
                                                                  field_type, arrow_type, &writer);
        if (!write_status.ok()) {
            return std::unique_ptr<KeyTupleFilter>();
        }
    }
    writer.Complete();

    return std::unique_ptr<KeyTupleFilter>(
        new KeyTupleFilter(table_schema->Id(), static_cast<int32_t>(trimmed_pk.size()), pool,
                           std::move(comparator_result).value(), std::move(target_row),
                           std::move(float_prefix_fields)));
}

bool KeyTupleFilter::Test(const ManifestEntry& entry) const {
    const std::shared_ptr<DataFileMeta>& meta = entry.File();
    // Exclude negative virtual buckets (e.g., BucketModeDefine::POSTPONE_BUCKET = -2), where
    // writers do not sort rows and min_key/max_key are only the first/last row rather than
    // lexicographic bounds. Also require matching schema_id so evolved primary-key physical
    // layouts are never compared with the current schema's FieldsComparator.
    if (!meta || entry.Bucket() < 0 || meta->schema_id != schema_id_) {
        return true;
    }
    const BinaryRow& min_key = meta->min_key;
    const BinaryRow& max_key = meta->max_key;
    const std::vector<int32_t>& compare_fields = comparator_->CompareFields();
    if (min_key.GetFieldCount() != trimmed_pk_count_ ||
        max_key.GetFieldCount() != trimmed_pk_count_ || min_key.GetSegment().Data() == nullptr ||
        max_key.GetSegment().Data() == nullptr ||
        min_key.GetSizeInBytes() < min_key.GetFixedLengthPartSize() ||
        max_key.GetSizeInBytes() < max_key.GetFixedLengthPartSize() ||
        min_key.AnyNull(compare_fields) || max_key.AnyNull(compare_fields) ||
        HasNaNInFields(min_key, float_prefix_fields_) ||
        HasNaNInFields(max_key, float_prefix_fields_)) {
        return true;
    }
    return comparator_->CompareTo(target_key_tuple_, min_key) >= 0 &&
           comparator_->CompareTo(target_key_tuple_, max_key) <= 0;
}

bool KeyTupleFilter::HasNaNInFields(
    const BinaryRow& row, const std::vector<std::pair<int32_t, FieldType>>& float_fields) {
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

}  // namespace paimon
