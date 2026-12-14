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

#include <cstdint>
#include <memory>
#include <set>
#include <string>
#include <vector>

#include "arrow/type.h"
#include "arrow/util/decimal.h"
#include "fmt/format.h"
#include "paimon/common/table/special_fields.h"
#include "paimon/common/utils/checked_cast.h"
#include "paimon/common/utils/date_time_utils.h"
#include "paimon/common/utils/field_type_utils.h"
#include "paimon/core/core_options.h"
#include "paimon/core/schema/table_schema.h"
#include "paimon/data/decimal.h"
#include "paimon/data/timestamp.h"
#include "paimon/defs.h"
#include "paimon/predicate/compound_predicate.h"
#include "paimon/predicate/function.h"
#include "paimon/predicate/leaf_predicate.h"
#include "paimon/predicate/literal.h"
#include "paimon/predicate/predicate.h"
#include "paimon/predicate/predicate_utils.h"
#include "paimon/result.h"
#include "paimon/status.h"

namespace paimon {
class PredicateValidator {
 public:
    PredicateValidator() = delete;
    ~PredicateValidator() = delete;

    /// Checks user predicate names against the system fields supported by the scan/read entry.
    static Status ValidatePredicateFieldNames(
        const std::set<std::string>& field_names,
        const std::vector<std::shared_ptr<arrow::Field>>& allowed_system_fields) {
        for (const auto& name : field_names) {
            if (!SpecialFields::IsSystemField(name)) {
                continue;
            }
            bool allowed = false;
            for (const auto& field : allowed_system_fields) {
                if (field->name() == name) {
                    allowed = true;
                    break;
                }
            }
            if (!allowed) {
                return Status::Invalid("Predicate on system field '", name, "' are not supported");
            }
        }
        return Status::OK();
    }

    /// Resolves the schema available to scan/read predicates and checks system-field admission.
    static Result<std::shared_ptr<arrow::Schema>> ResolvePredicateSchema(
        const std::shared_ptr<TableSchema>& table_schema,
        const std::shared_ptr<Predicate>& predicate, const CoreOptions& core_options) {
        auto arrow_schema = table_schema->LogicalArrowSchema();
        if (!predicate) {
            return arrow_schema;
        }
        std::set<std::string> field_names;
        PAIMON_RETURN_NOT_OK(PredicateUtils::GetAllNames(predicate, &field_names));
        arrow::FieldVector allowed_system_fields;
        if (core_options.RowTrackingEnabled()) {
            allowed_system_fields.push_back(
                DataField::ConvertDataFieldToArrowField(SpecialFields::RowId()));
        }
        if (core_options.RowTrackingEnabled() || (!table_schema->PrimaryKeys().empty() &&
                                                  core_options.KeyValueSequenceNumberEnabled())) {
            allowed_system_fields.push_back(
                DataField::ConvertDataFieldToArrowField(SpecialFields::SequenceNumber()));
        }
        PAIMON_RETURN_NOT_OK(ValidatePredicateFieldNames(field_names, allowed_system_fields));
        if (allowed_system_fields.empty()) {
            return arrow_schema;
        }
        arrow::FieldVector fields = arrow_schema->fields();
        fields.insert(fields.end(), allowed_system_fields.begin(), allowed_system_fields.end());
        return arrow::schema(fields, arrow_schema->metadata());
    }

    static Status ValidatePredicateWithSchema(const arrow::Schema& schema,
                                              const std::shared_ptr<Predicate>& predicate) {
        PAIMON_RETURN_NOT_OK(ValidatePredicateWithLiterals(predicate));
        return ValidatePredicateWithSchemaImpl(schema, predicate);
    }

 private:
    static Status ValidatePredicateWithLiterals(const std::shared_ptr<Predicate>& predicate) {
        if (auto leaf_predicate = std::dynamic_pointer_cast<LeafPredicate>(predicate)) {
            const auto& field_name = leaf_predicate->FieldName();
            // check field type (predicate vs. literals)
            auto field_type = leaf_predicate->GetFieldType();
            const auto& literals = leaf_predicate->Literals();
            const Function& function = leaf_predicate->GetFunction();
            const bool is_array_func = function.GetType() == Function::Type::ARRAY_CONTAINS ||
                                       function.GetType() == Function::Type::ARRAYS_OVERLAP ||
                                       function.GetType() == Function::Type::ARRAY_CONTAINS_ALL;
            if (leaf_predicate->ChildFieldName().has_value() && !is_array_func) {
                return Status::Invalid(
                    fmt::format("child field '{}' is only supported by array predicates",
                                leaf_predicate->ChildFieldName().value()));
            }
            if (leaf_predicate->ChildFieldName().has_value() &&
                leaf_predicate->ChildFieldName()->empty()) {
                return Status::Invalid(
                    fmt::format("child field name cannot be empty for field {}", field_name));
            }
            if (function.GetType() == Function::Type::ARRAY_CONTAINS && literals.size() != 1) {
                return Status::Invalid(fmt::format(
                    "ARRAY_CONTAINS predicate requires exactly 1 literal, field name {}",
                    field_name));
            }
            if ((function.GetType() == Function::Type::IN ||
                 function.GetType() == Function::Type::NOT_IN) &&
                literals.empty()) {
                return Status::Invalid(
                    fmt::format("literals cannot be empty in {} predicate, field name {}",
                                function.ToString(), field_name));
            }
            for (const auto& literal : literals) {
                if (literal.IsNull() && !is_array_func) {
                    return Status::Invalid(fmt::format(
                        "literal cannot be null in predicate, field name {}", field_name));
                }
                if (field_type != literal.GetType()) {
                    return Status::Invalid(fmt::format(
                        "field {} has field type {} in literal, mismatch field type {} "
                        "in predicate",
                        field_name, FieldTypeUtils::FieldTypeToString(literal.GetType()),
                        FieldTypeUtils::FieldTypeToString(field_type)));
                }
            }
        } else if (auto compound_predicate =
                       std::dynamic_pointer_cast<CompoundPredicate>(predicate)) {
            const auto& children = compound_predicate->Children();
            for (const auto& child : children) {
                PAIMON_RETURN_NOT_OK(ValidatePredicateWithLiterals(child));
            }
        }
        return Status::OK();
    }

    static Status ValidatePredicateWithSchemaImpl(const arrow::Schema& schema,
                                                  const std::shared_ptr<Predicate>& predicate) {
        if (auto leaf_predicate = std::dynamic_pointer_cast<LeafPredicate>(predicate)) {
            const auto& field_name = leaf_predicate->FieldName();
            // check field existence
            int32_t schema_field_idx = schema.GetFieldIndex(field_name);
            if (schema_field_idx == -1) {
                return Status::Invalid(
                    fmt::format("field {} does not exist in schema", field_name));
            }
            // check field type (schema vs. predicate)
            std::shared_ptr<arrow::DataType> schema_type = schema.field(schema_field_idx)->type();
            const Function::Type func_type = leaf_predicate->GetFunction().GetType();
            const bool is_array_func = func_type == Function::Type::ARRAY_CONTAINS ||
                                       func_type == Function::Type::ARRAYS_OVERLAP ||
                                       func_type == Function::Type::ARRAY_CONTAINS_ALL;
            if (is_array_func) {
                if (schema_type->id() != arrow::Type::LIST) {
                    return Status::Invalid(
                        fmt::format("array predicate on field {} requires LIST type, got {}",
                                    field_name, schema_type->ToString()));
                }
                const auto& list_type = checked_cast<const arrow::ListType&>(*schema_type);
                std::shared_ptr<arrow::DataType> element_type = list_type.value_type();
                if (leaf_predicate->ChildFieldName().has_value()) {
                    if (element_type->id() != arrow::Type::STRUCT) {
                        return Status::Invalid(fmt::format(
                            "array field predicate on {}.{} requires ARRAY<STRUCT>, got {}",
                            field_name, leaf_predicate->ChildFieldName().value(),
                            schema_type->ToString()));
                    }
                    const auto& struct_type = checked_cast<const arrow::StructType&>(*element_type);
                    std::shared_ptr<arrow::Field> child_field =
                        struct_type.GetFieldByName(leaf_predicate->ChildFieldName().value());
                    if (child_field == nullptr) {
                        return Status::Invalid(
                            fmt::format("child field '{}' does not exist in array column '{}'",
                                        leaf_predicate->ChildFieldName().value(), field_name));
                    }
                    schema_type = child_field->type();
                } else {
                    schema_type = element_type;
                }
            }
            PAIMON_RETURN_NOT_OK(ValidateDataTypeWithSchemaAndPredicate(
                *schema_type, leaf_predicate->GetFieldType()));
            if (schema_type->id() == arrow::Type::DECIMAL128) {
                PAIMON_RETURN_NOT_OK(ValidateDecimalLiterals(
                    *checked_pointer_cast<arrow::Decimal128Type>(schema_type), *leaf_predicate));
            } else if (schema_type->id() == arrow::Type::TIME32) {
                PAIMON_RETURN_NOT_OK(ValidateTimeLiterals(*leaf_predicate));
            } else if (schema_type->id() == arrow::Type::TIMESTAMP) {
                PAIMON_RETURN_NOT_OK(ValidateTimestampLiterals(
                    *checked_pointer_cast<arrow::TimestampType>(schema_type), *leaf_predicate));
            }
        } else if (auto compound_predicate =
                       std::dynamic_pointer_cast<CompoundPredicate>(predicate)) {
            const auto& children = compound_predicate->Children();
            for (const auto& child : children) {
                PAIMON_RETURN_NOT_OK(ValidatePredicateWithSchemaImpl(schema, child));
            }
        }
        return Status::OK();
    }

    static Status ValidateDecimalLiterals(const arrow::Decimal128Type& field_type,
                                          const LeafPredicate& predicate) {
        const std::string& field_name = predicate.FieldName();
        for (const Literal& literal : predicate.Literals()) {
            if (literal.IsNull()) {
                continue;
            }
            const auto decimal = literal.GetValue<Decimal>();
            if (decimal.Scale() != field_type.scale()) {
                return Status::Invalid(fmt::format(
                    "decimal literal for field {} has scale {}, expected {}; rescale the literal "
                    "before building the predicate",
                    field_name, decimal.Scale(), field_type.scale()));
            }

            arrow::Decimal128 unscaled_value(decimal.HighBits(), decimal.LowBits());
            if (!unscaled_value.FitsInPrecision(field_type.precision())) {
                return Status::Invalid(fmt::format(
                    "decimal literal {} for field {} does not fit field type DECIMAL({}, {})",
                    decimal.ToString(), field_name, field_type.precision(), field_type.scale()));
            }
        }
        return Status::OK();
    }

    static Status ValidateTimestampLiterals(const arrow::TimestampType& field_type,
                                            const LeafPredicate& predicate) {
        for (const Literal& literal : predicate.Literals()) {
            if (literal.IsNull()) {
                continue;
            }
            const auto timestamp = literal.GetValue<Timestamp>();
            const int32_t nanos = timestamp.GetNanoOfMillisecond();
            bool aligned = false;
            switch (field_type.unit()) {
                case arrow::TimeUnit::SECOND:
                    aligned = timestamp.GetMillisecond() % 1000 == 0 && nanos == 0;
                    break;
                case arrow::TimeUnit::MILLI:
                    aligned = nanos == 0;
                    break;
                case arrow::TimeUnit::MICRO:
                    aligned = nanos % 1000 == 0;
                    break;
                case arrow::TimeUnit::NANO:
                    aligned = true;
                    break;
            }
            if (!aligned) {
                return Status::Invalid(fmt::format(
                    "timestamp literal for field {} cannot be represented without precision "
                    "loss in {}",
                    predicate.FieldName(), field_type.ToString()));
            }
        }
        return Status::OK();
    }

    static Status ValidateTimeLiterals(const LeafPredicate& predicate) {
        for (const Literal& literal : predicate.Literals()) {
            if (literal.IsNull()) {
                continue;
            }
            auto millis = literal.GetValue<int32_t>();
            if (millis < 0 || millis >= DateTimeUtils::MILLIS_PER_DAY) {
                return Status::Invalid(fmt::format(
                    "time literal {} for field {} is out of range [0, {}) milliseconds of the day",
                    millis, predicate.FieldName(), DateTimeUtils::MILLIS_PER_DAY));
            }
        }
        return Status::OK();
    }

    static Status ValidateDataTypeWithSchemaAndPredicate(const arrow::DataType& schema_type,
                                                         const FieldType& field_type) {
        const auto kind = schema_type.id();
        switch (kind) {
            case arrow::Type::type::BOOL: {
                if (field_type == FieldType::BOOLEAN) {
                    return Status::OK();
                }
                break;
            }
            case arrow::Type::type::INT8: {
                if (field_type == FieldType::TINYINT) {
                    return Status::OK();
                }
                break;
            }
            case arrow::Type::type::INT16: {
                if (field_type == FieldType::SMALLINT) {
                    return Status::OK();
                }
                break;
            }
            case arrow::Type::type::INT32: {
                if (field_type == FieldType::INT) {
                    return Status::OK();
                }
                break;
            }
            case arrow::Type::type::INT64: {
                if (field_type == FieldType::BIGINT) {
                    return Status::OK();
                }
                break;
            }
            case arrow::Type::type::FLOAT: {
                if (field_type == FieldType::FLOAT) {
                    return Status::OK();
                }
                break;
            }
            case arrow::Type::type::DOUBLE: {
                if (field_type == FieldType::DOUBLE) {
                    return Status::OK();
                }
                break;
            }
            case arrow::Type::type::STRING: {
                if (field_type == FieldType::STRING) {
                    return Status::OK();
                }
                break;
            }
            case arrow::Type::type::BINARY: {
                if (field_type == FieldType::BINARY) {
                    return Status::OK();
                }
                break;
            }
            case arrow::Type::type::DATE32: {
                if (field_type == FieldType::DATE) {
                    return Status::OK();
                }
                break;
            }
            case arrow::Type::type::TIME32: {
                if (field_type != FieldType::TIME) {
                    break;
                }
                // TIME literals hold milliseconds of the day, so only time32[ms] matches them.
                if (checked_cast<const arrow::Time32Type&>(schema_type).unit() !=
                    arrow::TimeUnit::MILLI) {
                    return Status::Invalid(
                        fmt::format("schema type {} mismatches predicate field type TIME, TIME "
                                    "requires time32[ms]",
                                    schema_type.ToString()));
                }
                return Status::OK();
            }
            case arrow::Type::type::DECIMAL128:
                if (field_type == FieldType::DECIMAL) {
                    return Status::OK();
                }
                break;
            case arrow::Type::type::TIMESTAMP: {
                if (field_type == FieldType::TIMESTAMP) {
                    return Status::OK();
                }
                break;
            }
            default: {
                return Status::Invalid(
                    fmt::format("Invalid type {} for predicate", schema_type.ToString()));
            }
        }
        return Status::Invalid(fmt::format("schema type {} mismatches predicate field type {}",
                                           schema_type.ToString(),
                                           FieldTypeUtils::FieldTypeToString(field_type)));
    }
};
}  // namespace paimon
