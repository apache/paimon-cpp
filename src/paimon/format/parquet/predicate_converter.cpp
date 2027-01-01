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

#include "paimon/format/parquet/predicate_converter.h"

#include <cstdint>
#include <utility>

#include "arrow/array/builder_decimal.h"
#include "arrow/compute/api.h"
#include "arrow/compute/expression.h"
#include "arrow/scalar.h"
#include "arrow/type.h"
#include "arrow/util/decimal.h"
#include "fmt/format.h"
#include "paimon/common/predicate/literal_converter.h"
#include "paimon/common/types/geospatial_type.h"
#include "paimon/common/utils/arrow/status_utils.h"
#include "paimon/common/utils/checked_cast.h"
#include "paimon/data/decimal.h"
#include "paimon/defs.h"
#include "paimon/format/parquet/floating_point_predicate_utils.h"
#include "paimon/predicate/compound_predicate.h"
#include "paimon/predicate/function.h"
#include "paimon/predicate/leaf_predicate.h"
#include "paimon/predicate/literal.h"
#include "paimon/predicate/predicate.h"

namespace paimon::parquet {
namespace {

// Use the file column's type because valid literals can have different declared precisions.
Result<std::shared_ptr<arrow::Array>> MakeDecimalValueSet(const LeafPredicate& predicate,
                                                          const arrow::Schema* schema,
                                                          arrow::MemoryPool* pool) {
    auto column = schema ? schema->GetFieldByName(predicate.FieldName()) : nullptr;
    if (!column || column->type()->id() != arrow::Type::DECIMAL128) {
        return std::shared_ptr<arrow::Array>();
    }
    const auto& type = checked_cast<const arrow::Decimal128Type&>(*column->type());
    arrow::Decimal128Builder builder(column->type(), pool);
    PAIMON_RETURN_NOT_OK_FROM_ARROW(builder.Reserve(predicate.Literals().size()));
    for (const auto& literal : predicate.Literals()) {
        const auto value = literal.GetValue<Decimal>();
        const arrow::Decimal128 unscaled(value.HighBits(), value.LowBits());
        if (value.Scale() != type.scale() || !unscaled.FitsInPrecision(type.precision())) {
            return std::shared_ptr<arrow::Array>();
        }
        PAIMON_RETURN_NOT_OK_FROM_ARROW(builder.Append(unscaled));
    }
    std::shared_ptr<arrow::Array> values;
    PAIMON_RETURN_NOT_OK_FROM_ARROW(builder.Finish(&values));
    return values;
}

bool FitsNodeLimit(const std::shared_ptr<Predicate>& predicate, uint32_t* remaining) {
    if (*remaining == 0) {
        return false;
    }
    --*remaining;
    if (auto compound = std::dynamic_pointer_cast<CompoundPredicate>(predicate)) {
        for (const auto& child : compound->Children()) {
            if (!FitsNodeLimit(child, remaining)) {
                return false;
            }
        }
    }
    return true;
}

Result<arrow::compute::Expression> ConvertFloatingPointComparison(
    const std::string& field_name, Function::Type function_type, const Literal& literal,
    const arrow::compute::Expression& arrow_literal) {
    arrow::compute::Expression field = arrow::compute::field_ref(field_name);
    switch (function_type) {
        case Function::Type::EQUAL:
            return arrow::compute::equal(std::move(field), arrow_literal);
        case Function::Type::NOT_EQUAL:
            if (FloatingPointPredicateUtils::IsZero(literal)) {
                // Arrow treats both zero signs as equal. Keep every non-null row group so the
                // exact predicate can distinguish the opposite zero sign.
                return arrow::compute::is_valid(std::move(field));
            }
            // TODO(xinyu.lxy): Handle NaNs in floating-point NOT_EQUAL pruning at both
            // row group and page level. For [1.0, NaN], min/max can be [1.0, 1.0],
            // so pruning on x != 1.0 can discard the matching NaN row.
            return arrow::compute::not_equal(std::move(field), arrow_literal);
        case Function::Type::GREATER_THAN:
            if (FloatingPointPredicateUtils::IsNegativeZero(literal)) {
                // The Java reader normalizes a zero upper bound to +0.0. Arrow treats both zero
                // signs as equal, so >= is the safe pruning equivalent of Java's > -0.0.
                return arrow::compute::greater_equal(std::move(field), arrow_literal);
            }
            return arrow::compute::greater(std::move(field), arrow_literal);
        case Function::Type::GREATER_OR_EQUAL:
            return arrow::compute::greater_equal(std::move(field), arrow_literal);
        case Function::Type::LESS_THAN:
            if (FloatingPointPredicateUtils::IsZero(literal) &&
                !FloatingPointPredicateUtils::IsNegativeZero(literal)) {
                // The Java reader normalizes a zero lower bound to -0.0. Arrow's <= 0.0 retains the
                // page for Java's -0.0 < +0.0.
                return arrow::compute::less_equal(std::move(field), arrow_literal);
            }
            return arrow::compute::less(std::move(field), arrow_literal);
        case Function::Type::LESS_OR_EQUAL:
            return arrow::compute::less_equal(std::move(field), arrow_literal);
        default:
            return Status::Invalid(fmt::format("invalid floating-point comparison type {}",
                                               static_cast<int32_t>(function_type)));
    }
}

}  // namespace

arrow::compute::Expression PredicateConverter::AlwaysTrue() {
    static const arrow::compute::Expression expr = arrow::compute::literal(true);
    return expr;
}

Result<arrow::compute::Expression> PredicateConverter::Convert(
    const std::shared_ptr<Predicate>& predicate, uint32_t node_count_limit,
    const arrow::Schema* file_schema, arrow::MemoryPool* pool) {
    if (!predicate || !FitsNodeLimit(predicate, &node_count_limit)) {
        return AlwaysTrue();
    }
    return InnerConvert(predicate, file_schema, pool);
}

Result<arrow::compute::Expression> PredicateConverter::InnerConvert(
    const std::shared_ptr<Predicate>& predicate, const arrow::Schema* file_schema,
    arrow::MemoryPool* pool) {
    if (!predicate) {
        return AlwaysTrue();
    }
    if (auto leaf_predicate = std::dynamic_pointer_cast<LeafPredicate>(predicate)) {
        return ConvertLeaf(leaf_predicate, file_schema, pool);
    }
    if (auto compound_predicate = std::dynamic_pointer_cast<CompoundPredicate>(predicate)) {
        return ConvertCompound(compound_predicate, file_schema, pool);
    }
    return Status::Invalid("invalid predicate, must be leaf or compound");
}

Result<arrow::compute::Expression> PredicateConverter::ConvertCompound(
    const std::shared_ptr<CompoundPredicate>& compound_predicate, const arrow::Schema* file_schema,
    arrow::MemoryPool* pool) {
    const auto& children = compound_predicate->Children();
    const auto& function = compound_predicate->GetFunction();
    auto function_type = function.GetType();
    switch (function_type) {
        case Function::Type::AND: {
            std::vector<arrow::compute::Expression> sub_exprs;
            sub_exprs.reserve(children.size());
            for (const auto& child : children) {
                PAIMON_ASSIGN_OR_RAISE(arrow::compute::Expression sub_expr,
                                       InnerConvert(child, file_schema, pool));
                sub_exprs.push_back(std::move(sub_expr));
            }
            return arrow::compute::and_(sub_exprs);
        }
        case Function::Type::OR: {
            std::vector<arrow::compute::Expression> sub_exprs;
            sub_exprs.reserve(children.size());
            for (const auto& child : children) {
                PAIMON_ASSIGN_OR_RAISE(arrow::compute::Expression sub_expr,
                                       InnerConvert(child, file_schema, pool));
                sub_exprs.push_back(std::move(sub_expr));
            }
            return arrow::compute::or_(sub_exprs);
        }
        default:
            return Status::Invalid(
                fmt::format("invalid predicate type {}", static_cast<int32_t>(function_type)));
    }
}

Status PredicateConverter::CheckLiteralNotEmpty(const std::vector<Literal>& literals,
                                                const Function& function,
                                                const std::string& field_name) {
    if (literals.empty()) {
        return Status::Invalid(fmt::format("predicate [{}] need literal on field {}",
                                           function.ToString(), field_name));
    }
    return Status::OK();
}

#define CONVERT_TO_ARROW_LITERAL(LITERAL)                                                 \
    auto arrow_literal_result = ConvertToArrowLiteral(LITERAL);                           \
    if (!arrow_literal_result.ok() && arrow_literal_result.status().IsNotImplemented()) { \
        return AlwaysTrue();                                                              \
    }                                                                                     \
    if (!arrow_literal_result.ok()) {                                                     \
        return arrow_literal_result.status();                                             \
    }                                                                                     \
    auto arrow_literal = std::move(arrow_literal_result).value();

Result<arrow::compute::Expression> PredicateConverter::ConvertLeaf(
    const std::shared_ptr<LeafPredicate>& leaf_predicate, const arrow::Schema* file_schema,
    arrow::MemoryPool* pool) {
    const auto& field_name = leaf_predicate->FieldName();
    const auto& literals = leaf_predicate->Literals();
    const auto& function = leaf_predicate->GetFunction();
    auto function_type = function.GetType();
    if (function.IsArrayMembership()) {
        return AlwaysTrue();
    }
    if (GeospatialType::IsGeospatial(leaf_predicate->GetFieldType()) &&
        function_type != Function::Type::IS_NULL && function_type != Function::Type::IS_NOT_NULL) {
        return AlwaysTrue();
    }
    if (function_type == Function::Type::IN || function_type == Function::Type::NOT_IN) {
        PAIMON_RETURN_NOT_OK(CheckLiteralNotEmpty(literals, function, field_name));
        return ConvertInPredicate(*leaf_predicate, function_type == Function::Type::NOT_IN,
                                  file_schema, pool);
    }
    if (FloatingPointPredicateUtils::IsType(leaf_predicate->GetFieldType()) &&
        FloatingPointPredicateUtils::IsComparison(function_type)) {
        PAIMON_RETURN_NOT_OK(CheckLiteralNotEmpty(literals, function, field_name));
        CONVERT_TO_ARROW_LITERAL(literals[0]);
        return ConvertFloatingPointComparison(field_name, function_type, literals[0],
                                              arrow_literal);
    }
    switch (function_type) {
        case Function::Type::IS_NULL: {
            return arrow::compute::is_null(arrow::compute::field_ref(field_name),
                                           /*nan_is_null=*/false);
        }
        case Function::Type::IS_NOT_NULL: {
            return arrow::compute::not_(
                arrow::compute::is_null(arrow::compute::field_ref(field_name),
                                        /*nan_is_null=*/false));
        }
        case Function::Type::EQUAL: {
            PAIMON_RETURN_NOT_OK(CheckLiteralNotEmpty(literals, function, field_name));
            CONVERT_TO_ARROW_LITERAL(literals[0]);
            return arrow::compute::equal(arrow::compute::field_ref(field_name), arrow_literal);
        }
        case Function::Type::NOT_EQUAL: {
            PAIMON_RETURN_NOT_OK(CheckLiteralNotEmpty(literals, function, field_name));
            CONVERT_TO_ARROW_LITERAL(literals[0]);
            return arrow::compute::not_equal(arrow::compute::field_ref(field_name), arrow_literal);
        }
        case Function::Type::GREATER_THAN: {
            PAIMON_RETURN_NOT_OK(CheckLiteralNotEmpty(literals, function, field_name));
            CONVERT_TO_ARROW_LITERAL(literals[0]);
            return arrow::compute::greater(arrow::compute::field_ref(field_name), arrow_literal);
        }
        case Function::Type::GREATER_OR_EQUAL: {
            PAIMON_RETURN_NOT_OK(CheckLiteralNotEmpty(literals, function, field_name));
            CONVERT_TO_ARROW_LITERAL(literals[0]);
            return arrow::compute::greater_equal(arrow::compute::field_ref(field_name),
                                                 arrow_literal);
        }
        case Function::Type::LESS_THAN: {
            PAIMON_RETURN_NOT_OK(CheckLiteralNotEmpty(literals, function, field_name));
            CONVERT_TO_ARROW_LITERAL(literals[0]);
            return arrow::compute::less(arrow::compute::field_ref(field_name), arrow_literal);
        }
        case Function::Type::LESS_OR_EQUAL: {
            PAIMON_RETURN_NOT_OK(CheckLiteralNotEmpty(literals, function, field_name));
            CONVERT_TO_ARROW_LITERAL(literals[0]);
            return arrow::compute::less_equal(arrow::compute::field_ref(field_name), arrow_literal);
        }
        case Function::Type::STARTS_WITH: {
            PAIMON_RETURN_NOT_OK(CheckLiteralNotEmpty(literals, function, field_name));
            auto options = std::make_shared<arrow::compute::MatchSubstringOptions>(
                literals[0].GetValue<std::string>());
            return arrow::compute::call("starts_with", {arrow::compute::field_ref(field_name)},
                                        options);
        }
        case Function::Type::ENDS_WITH: {
            PAIMON_RETURN_NOT_OK(CheckLiteralNotEmpty(literals, function, field_name));
            auto options = std::make_shared<arrow::compute::MatchSubstringOptions>(
                literals[0].GetValue<std::string>());
            return arrow::compute::call("ends_with", {arrow::compute::field_ref(field_name)},
                                        options);
        }
        case Function::Type::CONTAINS: {
            PAIMON_RETURN_NOT_OK(CheckLiteralNotEmpty(literals, function, field_name));
            auto options = std::make_shared<arrow::compute::MatchSubstringOptions>(
                literals[0].GetValue<std::string>());
            return arrow::compute::call("match_substring", {arrow::compute::field_ref(field_name)},
                                        options);
        }
        case Function::Type::LIKE: {
            PAIMON_RETURN_NOT_OK(CheckLiteralNotEmpty(literals, function, field_name));
            if (literals[0].IsNull() || literals[0].GetType() != FieldType::STRING) {
                return AlwaysTrue();
            }
            auto pattern = literals[0].GetValue<std::string>();
            // Arrow's LIKE shortcuts can treat escape characters as literal bytes.
            if (pattern.find('\\') != std::string::npos) {
                return AlwaysTrue();
            }
            auto options =
                std::make_shared<arrow::compute::MatchSubstringOptions>(std::move(pattern));
            return arrow::compute::call("match_like", {arrow::compute::field_ref(field_name)},
                                        options);
        }
        default:
            return Status::Invalid(
                fmt::format("invalid predicate type {}", static_cast<int32_t>(function_type)));
    }
    return Status::OK();
}

Result<arrow::compute::Expression> PredicateConverter::ConvertInPredicate(
    const LeafPredicate& predicate, bool negate, const arrow::Schema* file_schema,
    arrow::MemoryPool* pool) {
    const auto& literals = predicate.Literals();
    const FieldType field_type = predicate.GetFieldType();
    auto field = arrow::compute::field_ref(predicate.FieldName());
    bool has_negative_zero = false;
    bool has_positive_zero = false;
    bool has_nan = false;
    for (const auto& literal : literals) {
        if (literal.IsNull()) {
            return Status::Invalid("literal cannot be null in predicate");
        }
        if (literal.GetType() != field_type) {
            return Status::Invalid(
                fmt::format("literal type mismatch for field {}", predicate.FieldName()));
        }
        if (FloatingPointPredicateUtils::IsZero(literal)) {
            if (FloatingPointPredicateUtils::IsNegativeZero(literal)) {
                has_negative_zero = true;
            } else {
                has_positive_zero = true;
            }
        } else if (FloatingPointPredicateUtils::IsNaN(literal)) {
            has_nan = true;
        }
    }
    if (field_type == FieldType::BINARY || field_type == FieldType::TIMESTAMP) {
        return AlwaysTrue();
    }
    // Like the Java reader's StatisticsFilter for a native NotIn, keep floating-point row
    // groups because their bounds can omit NaNs that satisfy NOT IN.
    // TODO(xinyu.lxy): Use Parquet nan_count to prune row groups for IN predicates
    // containing NaN. Min/max alone cannot rule out a NaN match.
    if (has_nan || (negate && FloatingPointPredicateUtils::IsType(field_type))) {
        return AlwaysTrue();
    }
    std::shared_ptr<arrow::Array> values;
    if (field_type == FieldType::DECIMAL) {
        PAIMON_ASSIGN_OR_RAISE(values, MakeDecimalValueSet(predicate, file_schema, pool));
        if (!values) {
            return AlwaysTrue();
        }
    } else if (has_negative_zero != has_positive_zero) {
        // Arrow hashes zero by sign but may fold both signs in Parquet statistics to one
        // bound. Include both signs in the row group lookup so either bound can match.
        std::vector<Literal> candidates(literals);
        const double missing_zero = has_negative_zero ? 0.0 : -0.0;
        candidates.push_back(field_type == FieldType::FLOAT
                                 ? Literal(static_cast<float>(missing_zero))
                                 : Literal(missing_zero));
        PAIMON_ASSIGN_OR_RAISE(
            values, LiteralConverter::ConvertLiteralsToArray(field_type, candidates, pool));
    } else {
        PAIMON_ASSIGN_OR_RAISE(
            values, LiteralConverter::ConvertLiteralsToArray(field_type, literals, pool));
    }
    // SKIP allows range pruning even with nullable statistics. For NOT IN, a null must
    // stay null after inversion so all-null row groups can still be pruned.
    using arrow::compute::SetLookupOptions;
    auto expr = arrow::compute::call(
        "is_in", {field},
        SetLookupOptions(values, negate ? SetLookupOptions::EMIT_NULL : SetLookupOptions::SKIP));
    return negate ? arrow::compute::not_(std::move(expr)) : expr;
}

Result<arrow::compute::Expression> PredicateConverter::ConvertToArrowLiteral(
    const Literal& literal) {
    auto literal_type = literal.GetType();
    if (literal.IsNull()) {
        return Status::Invalid("literal cannot be null in predicate");
    }
    switch (literal_type) {
        case FieldType::BOOLEAN:
            return arrow::compute::literal(std::make_shared<arrow::BooleanScalar>(
                static_cast<bool>(literal.GetValue<bool>())));
        case FieldType::TINYINT:
            return arrow::compute::literal(std::make_shared<arrow::Int8Scalar>(
                static_cast<int8_t>(literal.GetValue<int8_t>())));
        case FieldType::SMALLINT:
            return arrow::compute::literal(std::make_shared<arrow::Int16Scalar>(
                static_cast<int16_t>(literal.GetValue<int16_t>())));
        case FieldType::INT:
            return arrow::compute::literal(std::make_shared<arrow::Int32Scalar>(
                static_cast<int32_t>(literal.GetValue<int32_t>())));
        case FieldType::DATE:
            return arrow::compute::literal(std::make_shared<arrow::Date32Scalar>(
                static_cast<int32_t>(literal.GetValue<int32_t>())));
        case FieldType::TIME:
            return arrow::compute::literal(std::make_shared<arrow::Time32Scalar>(
                literal.GetValue<int32_t>(), arrow::TimeUnit::MILLI));
        case FieldType::BIGINT:
            return arrow::compute::literal(std::make_shared<arrow::Int64Scalar>(
                static_cast<int64_t>(literal.GetValue<int64_t>())));
        case FieldType::FLOAT:
            return arrow::compute::literal(std::make_shared<arrow::FloatScalar>(
                static_cast<float>(literal.GetValue<float>())));
        case FieldType::DOUBLE:
            return arrow::compute::literal(std::make_shared<arrow::DoubleScalar>(
                static_cast<double>(literal.GetValue<double>())));
        case FieldType::STRING: {
            auto str = literal.GetValue<std::string>();
            return arrow::compute::literal(std::make_shared<arrow::StringScalar>(str));
        }
        case FieldType::DECIMAL: {
            auto decimal = literal.GetValue<Decimal>();
            return arrow::compute::literal(std::make_shared<arrow::Decimal128Scalar>(
                arrow::Decimal128(decimal.HighBits(), decimal.LowBits()),
                arrow::decimal128(decimal.Precision(), decimal.Scale())));
        }
        // TODO(lisizhuo.lsz): java paimon does not support BINARY, TIMESTAMP and DECIMAL
        case FieldType::TIMESTAMP:
        case FieldType::BINARY:
            return Status::NotImplemented(
                "Not support Binary and Timestamp predicate push down in parquet file "
                "format");
        default:
            return Status::Invalid(
                fmt::format("invalid literal type {}", static_cast<int32_t>(literal_type)));
    }
}

}  // namespace paimon::parquet
