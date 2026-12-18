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

#include "paimon/common/predicate/array_leaf_function.h"

#include <memory>

#include "arrow/array/array_nested.h"
#include "arrow/type.h"
#include "fmt/format.h"
#include "paimon/common/predicate/literal_converter.h"
#include "paimon/common/utils/checked_cast.h"
#include "paimon/status.h"

namespace paimon {

Result<std::vector<char>> ArrayLeafFunction::TestArray(
    const arrow::Array& array, const std::optional<std::string>& child_field_name,
    const std::vector<Literal>& literals) const {
    if (array.type_id() != arrow::Type::LIST) {
        return Status::Invalid(
            fmt::format("{} requires a LIST array, got {}", ToString(), array.type()->ToString()));
    }
    const auto& list_array = checked_cast<const arrow::ListArray&>(array);
    const arrow::StructArray* struct_values = nullptr;
    std::shared_ptr<arrow::Array> value_array = list_array.values();
    if (child_field_name.has_value()) {
        if (value_array->type_id() != arrow::Type::STRUCT) {
            return Status::Invalid(
                fmt::format("{} on child field '{}' requires ARRAY<STRUCT>, got {}", ToString(),
                            child_field_name.value(), array.type()->ToString()));
        }
        struct_values = checked_cast<const arrow::StructArray*>(value_array.get());
        value_array = struct_values->GetFieldByName(child_field_name.value());
        if (value_array == nullptr) {
            return Status::Invalid(fmt::format("Child field '{}' does not exist in {}",
                                               child_field_name.value(), array.type()->ToString()));
        }
    }

    const Function::Type func_type = GetType();
    if (func_type == Function::Type::ARRAY_CONTAINS && literals.size() != 1) {
        return Status::Invalid(
            fmt::format("ArrayContains expects exactly 1 literal, got {}", literals.size()));
    }

    std::vector<char> result(list_array.length(), 0);
    if (list_array.length() == 0) {
        return result;
    }

    std::vector<const Literal*> targets;
    targets.reserve(literals.size());
    for (const Literal& literal : literals) {
        if (literal.IsNull()) {
            if (func_type == Function::Type::ARRAY_CONTAINS ||
                func_type == Function::Type::ARRAY_CONTAINS_ALL) {
                return result;
            }
            continue;
        }
        targets.push_back(&literal);
    }

    if (targets.empty()) {
        if (func_type == Function::Type::ARRAY_CONTAINS_ALL) {
            for (int64_t row_idx = 0; row_idx < list_array.length(); ++row_idx) {
                if (!list_array.IsNull(row_idx)) {
                    result[row_idx] = 1;
                }
            }
        }
        return result;
    }

    PAIMON_ASSIGN_OR_RAISE(
        std::vector<Literal> elements,
        LiteralConverter::ConvertLiteralsFromArray(*value_array, /*own_data=*/false));

    auto is_elem_null = [&](int32_t elem_idx) -> bool {
        return (struct_values != nullptr && struct_values->IsNull(elem_idx)) ||
               elements[elem_idx].IsNull();
    };

    for (int64_t row_idx = 0; row_idx < list_array.length(); ++row_idx) {
        if (list_array.IsNull(row_idx)) {
            continue;
        }
        const int32_t start = list_array.value_offset(row_idx);
        const int32_t end = list_array.value_offset(row_idx + 1);
        if (start >= end) {
            continue;
        }

        if (func_type == Function::Type::ARRAY_CONTAINS_ALL) {
            bool all_matched = true;
            for (const Literal* target : targets) {
                bool found = false;
                for (int32_t elem_idx = start; elem_idx < end; ++elem_idx) {
                    if (is_elem_null(elem_idx)) {
                        continue;
                    }
                    PAIMON_ASSIGN_OR_RAISE(int32_t cmp, elements[elem_idx].CompareTo(*target));
                    if (cmp == 0) {
                        found = true;
                        break;
                    }
                }
                if (!found) {
                    all_matched = false;
                    break;
                }
            }
            result[row_idx] = all_matched ? 1 : 0;
        } else {
            // ARRAY_CONTAINS or ARRAYS_OVERLAP
            bool matched = false;
            for (int32_t elem_idx = start; elem_idx < end && !matched; ++elem_idx) {
                if (is_elem_null(elem_idx)) {
                    continue;
                }
                for (const Literal* target : targets) {
                    PAIMON_ASSIGN_OR_RAISE(int32_t cmp, elements[elem_idx].CompareTo(*target));
                    if (cmp == 0) {
                        matched = true;
                        break;
                    }
                }
            }
            result[row_idx] = matched ? 1 : 0;
        }
    }
    return result;
}

Result<bool> ArrayLeafFunction::Test(const Literal& /*value*/,
                                     const std::vector<Literal>& /*literals*/) const {
    return Status::NotImplemented(
        fmt::format("{} does not support scalar Literal Test", ToString()));
}

Result<bool> ArrayLeafFunction::Test(int64_t row_count, const Literal& /*min_value*/,
                                     const Literal& /*max_value*/,
                                     const std::optional<int64_t>& null_count,
                                     const std::vector<Literal>& literals) const {
    if (null_count.has_value() && row_count == null_count.value()) {
        return false;
    }
    const Function::Type func_type = GetType();
    if (func_type == Function::Type::ARRAY_CONTAINS) {
        return literals.size() == 1 && !literals[0].IsNull();
    }
    if (func_type == Function::Type::ARRAYS_OVERLAP) {
        for (const Literal& literal : literals) {
            if (!literal.IsNull()) {
                return true;
            }
        }
        return false;
    }
    // ARRAY_CONTAINS_ALL
    for (const Literal& literal : literals) {
        if (literal.IsNull()) {
            return false;
        }
    }
    return true;
}

}  // namespace paimon
