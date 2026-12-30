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

#include "paimon/common/predicate/array_membership.h"

#include <algorithm>

#include "arrow/array/array_dict.h"
#include "arrow/array/array_nested.h"
#include "arrow/type.h"
#include "arrow/type_traits.h"
#include "paimon/common/data/columnar/columnar_array.h"
#include "paimon/common/utils/checked_cast.h"
#include "paimon/common/utils/date_time_utils.h"
#include "paimon/common/utils/field_type_utils.h"
#include "paimon/common/utils/fields_comparator.h"
#include "paimon/core/casting/casting_utils.h"

namespace paimon {
namespace {

/// Search one array for a single non-null literal. Read only as far as the first match.
Result<bool> Contains(const std::shared_ptr<arrow::DataType>& type, const InternalArray& array,
                      const Literal& literal) {
    PAIMON_ASSIGN_OR_RAISE(FieldType element_type, FieldTypeUtils::ConvertToFieldType(type->id()));
    if (element_type != literal.GetType()) {
        return Status::Invalid("Literal type does not match array element type ", type->ToString());
    }
    const auto any_match = [&array](const auto& matches) {
        const int32_t size = array.Size();
        for (int32_t i = 0; i < size; ++i) {
            if (!array.IsNullAt(i) && matches(i)) {
                return true;
            }
        }
        return false;
    };
    const auto contains = [&](auto getter, const auto& value) {
        return any_match([&](int32_t i) { return (array.*getter)(i) == value; });
    };
    switch (element_type) {
        case FieldType::BOOLEAN:
            return contains(&InternalArray::GetBoolean, literal.GetValue<bool>());
        case FieldType::TINYINT: {
            const auto value = literal.GetValue<int8_t>();
            return any_match(
                [&](int32_t i) { return static_cast<int8_t>(array.GetByte(i)) == value; });
        }
        case FieldType::SMALLINT:
            return contains(&InternalArray::GetShort, literal.GetValue<int16_t>());
        case FieldType::INT:
        case FieldType::TIME:
            return contains(&InternalArray::GetInt, literal.GetValue<int32_t>());
        case FieldType::DATE:
            return contains(&InternalArray::GetDate, literal.GetValue<int32_t>());
        case FieldType::BIGINT:
            return contains(&InternalArray::GetLong, literal.GetValue<int64_t>());
        case FieldType::FLOAT: {
            const auto value = literal.GetValue<float>();
            return any_match([&](int32_t i) {
                return FieldsComparator::CompareFloatingPoint(array.GetFloat(i), value) == 0;
            });
        }
        case FieldType::DOUBLE: {
            const auto value = literal.GetValue<double>();
            return any_match([&](int32_t i) {
                return FieldsComparator::CompareFloatingPoint(array.GetDouble(i), value) == 0;
            });
        }
        case FieldType::STRING:
        case FieldType::BINARY:
            return contains(&InternalArray::GetStringView, literal.GetValue<std::string>());
        case FieldType::DECIMAL: {
            const auto& decimal = checked_cast<const arrow::Decimal128Type&>(*type);
            const auto value = literal.GetValue<Decimal>();
            return any_match([&](int32_t i) {
                const auto element = array.GetDecimal(i, decimal.precision(), decimal.scale());
                return element.CompareTo(value) == 0;
            });
        }
        case FieldType::TIMESTAMP: {
            const int32_t precision = DateTimeUtils::GetPrecisionFromType(
                checked_pointer_cast<arrow::TimestampType>(type));
            const auto value = literal.GetValue<Timestamp>();
            return any_match([&](int32_t i) { return array.GetTimestamp(i, precision) == value; });
        }
        default:
            return Status::Invalid("Unsupported array element type ", type->ToString());
    }
}

Result<bool> TestArray(const std::shared_ptr<arrow::DataType>& element_type,
                       const InternalArray& array, const std::vector<Literal>& literals,
                       bool require_all) {
    for (const auto& literal : literals) {
        bool found = false;
        if (!literal.IsNull()) {
            PAIMON_ASSIGN_OR_RAISE(found, Contains(element_type, array, literal));
        }
        if (require_all && !found) {
            return false;
        }
        if (!require_all && found) {
            return true;
        }
    }
    return require_all;
}

}  // namespace

Result<bool> ArrayMembership::Test(const std::shared_ptr<arrow::DataType>& element_type,
                                   const InternalArray& array,
                                   const std::vector<Literal>& literals) const {
    const bool require_all = type_ == Type::ARRAY_CONTAINS_ALL;
    // A logical schema can describe plain values even when the physical child is encoded.
    const auto* columnar = dynamic_cast<const ColumnarArray*>(&array);
    const auto* dict = columnar ? columnar->GetDictionaryArray() : nullptr;
    if (!dict) {
        return TestArray(element_type, array, literals, require_all);
    }
    // ColumnarArray::GetStringView handles dictionary-encoded strings and binary values.
    const auto& values = dict->dict_type()->value_type();
    if (!arrow::is_signed_integer(*dict->dict_type()->index_type()) ||
        !(arrow::is_binary_like(*values) || values->id() == arrow::Type::LARGE_STRING)) {
        return Status::NotImplemented("Unsupported dictionary for array membership: ",
                                      dict->type()->ToString());
    }
    return TestArray(values->id() == arrow::Type::LARGE_STRING ? arrow::utf8() : values, array,
                     literals, require_all);
}

Result<std::vector<char>> ArrayMembership::Test(const arrow::Array& array,
                                                const std::vector<Literal>& literals,
                                                arrow::MemoryPool* pool) const {
    if (array.type_id() != arrow::Type::LIST) {
        return Status::Invalid("Array membership requires an ARRAY field");
    }
    const auto& lists = checked_cast<const arrow::ListArray&>(array);
    auto values = lists.values();
    int32_t start = 0;
    if (values->type_id() == arrow::Type::DICTIONARY && lists.length() > 0) {
        // A sliced list still holds the full child array. Decode only the referenced range.
        start = lists.value_offset(0);
        const int32_t length = lists.value_offset(lists.length()) - start;
        PAIMON_ASSIGN_OR_RAISE(values,
                               CastingUtils::DecodeDictionary(values->Slice(start, length), pool));
    }
    std::vector<char> matches(lists.length(), false);
    // TODO(xinyu.lxy): Consider vectorizing array membership with Arrow Compute.
    for (int64_t i = 0; i < lists.length(); ++i) {
        if (!lists.IsNull(i)) {
            // Only scalar getters and non-owning string views are used.
            ColumnarArray elements(values.get(), /*pool=*/nullptr, lists.value_offset(i) - start,
                                   lists.value_length(i));
            PAIMON_ASSIGN_OR_RAISE(matches[i], TestArray(values->type(), elements, literals,
                                                         type_ == Type::ARRAY_CONTAINS_ALL));
        }
    }
    return matches;
}

Result<bool> ArrayMembership::Test(int64_t row_count, const Literal& min_value,
                                   const Literal& max_value,
                                   const std::optional<int64_t>& null_count,
                                   const std::vector<Literal>& literals) const {
    if (null_count == row_count) {
        return false;
    }
    const auto non_null = [](const Literal& literal) { return !literal.IsNull(); };
    return type_ == Type::ARRAY_CONTAINS_ALL
               ? std::all_of(literals.begin(), literals.end(), non_null)
               : std::any_of(literals.begin(), literals.end(), non_null);
}

}  // namespace paimon
