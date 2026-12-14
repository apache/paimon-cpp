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
#include <limits>
#include <utility>

#include "arrow/array/array_base.h"
#include "arrow/array/builder_primitive.h"
#include "arrow/compute/expression.h"
#include "arrow/memory_pool.h"
#include "arrow/type.h"
#include "fmt/format.h"
#include "gtest/gtest.h"
#include "paimon/data/decimal.h"
#include "paimon/data/timestamp.h"
#include "paimon/defs.h"
#include "paimon/predicate/literal.h"
#include "paimon/predicate/predicate_builder.h"
#include "paimon/testing/utils/testharness.h"

namespace paimon::parquet::test {

namespace {

// Use an explicit int64_t literal for BIGINT predicates. On macOS arm64, `long` and
// `int64_t` are distinct types, so `Literal(5l)` may instantiate `Literal<long>`.
Literal BigIntLiteral(int64_t value) {
    return Literal(value);
}

Result<arrow::compute::Expression> ConvertWithoutFileSchema(
    const std::shared_ptr<Predicate>& predicate, uint32_t predicate_node_count_limit) {
    return PredicateConverter::Convert(predicate, predicate_node_count_limit,
                                       /*file_schema=*/nullptr, arrow::default_memory_pool());
}

}  // namespace

TEST(PredicateConverterTest, TestSimple) {
    // "struct<f0:bigint,f1:double,f2:string,f3:int,f4:tinyint,f5:decimal(6,2),f6:date,f7:timestamp,
    // f8:time>";
    {
        auto predicate =
            PredicateBuilder::IsNull(/*field_index=*/0, /*field_name=*/"f0", FieldType::BIGINT);
        ASSERT_OK_AND_ASSIGN(auto expression, ConvertWithoutFileSchema(
                                                  predicate, /*predicate_node_count_limit=*/100));
        ASSERT_EQ("is_null(f0, {nan_is_null=false})", expression.ToString());
    }
    {
        auto predicate =
            PredicateBuilder::IsNotNull(/*field_index=*/0, /*field_name=*/"f0", FieldType::BIGINT);
        ASSERT_OK_AND_ASSIGN(auto expression, ConvertWithoutFileSchema(
                                                  predicate, /*predicate_node_count_limit=*/100));
        ASSERT_EQ("invert(is_null(f0, {nan_is_null=false}))", expression.ToString());
    }
    {
        auto predicate = PredicateBuilder::Equal(/*field_index=*/0, /*field_name=*/"f0",
                                                 FieldType::BIGINT, BigIntLiteral(5));
        ASSERT_OK_AND_ASSIGN(auto expression, ConvertWithoutFileSchema(
                                                  predicate, /*predicate_node_count_limit=*/100));
        ASSERT_EQ("(f0 == 5)", expression.ToString());
    }
    {
        auto predicate = PredicateBuilder::Equal(/*field_index=*/3, /*field_name=*/"f3",
                                                 FieldType::INT, Literal(10));
        ASSERT_OK_AND_ASSIGN(auto expression, ConvertWithoutFileSchema(
                                                  predicate, /*predicate_node_count_limit=*/100));
        ASSERT_EQ("(f3 == 10)", expression.ToString());
    }
    {
        auto predicate = PredicateBuilder::Equal(/*field_index=*/6, /*field_name=*/"f6",
                                                 FieldType::DATE, Literal(FieldType::DATE, 10));
        ASSERT_OK_AND_ASSIGN(auto expression, ConvertWithoutFileSchema(
                                                  predicate, /*predicate_node_count_limit=*/100));
        ASSERT_EQ("(f6 == 1970-01-11)", expression.ToString());
    }
    {
        auto predicate =
            PredicateBuilder::Equal(/*field_index=*/8, /*field_name=*/"f8", FieldType::TIME,
                                    Literal(FieldType::TIME, 45296123));
        ASSERT_OK_AND_ASSIGN(auto expression, ConvertWithoutFileSchema(
                                                  predicate, /*predicate_node_count_limit=*/100));
        ASSERT_EQ("(f8 == 12:34:56.123)", expression.ToString());
    }
    {
        auto predicate = PredicateBuilder::NotEqual(/*field_index=*/0, /*field_name=*/"f0",
                                                    FieldType::BIGINT, BigIntLiteral(5));
        ASSERT_OK_AND_ASSIGN(auto expression, ConvertWithoutFileSchema(
                                                  predicate, /*predicate_node_count_limit=*/100));
        ASSERT_EQ("(f0 != 5)", expression.ToString());
    }
    {
        auto predicate = PredicateBuilder::GreaterThan(/*field_index=*/0, /*field_name=*/"f0",
                                                       FieldType::BIGINT, BigIntLiteral(5));
        ASSERT_OK_AND_ASSIGN(auto expression, ConvertWithoutFileSchema(
                                                  predicate, /*predicate_node_count_limit=*/100));
        ASSERT_EQ("(f0 > 5)", expression.ToString());
    }
    {
        auto predicate = PredicateBuilder::GreaterOrEqual(/*field_index=*/0, /*field_name=*/"f0",
                                                          FieldType::BIGINT, BigIntLiteral(5));
        ASSERT_OK_AND_ASSIGN(auto expression, ConvertWithoutFileSchema(
                                                  predicate, /*predicate_node_count_limit=*/100));
        ASSERT_EQ("(f0 >= 5)", expression.ToString());
    }
    {
        auto predicate = PredicateBuilder::GreaterOrEqual(
            /*field_index=*/4, /*field_name=*/"f4", FieldType::TINYINT,
            Literal(static_cast<int8_t>(16)));
        ASSERT_OK_AND_ASSIGN(auto expression, ConvertWithoutFileSchema(
                                                  predicate, /*predicate_node_count_limit=*/100));
        ASSERT_EQ("(f4 >= 16)", expression.ToString());
    }
    {
        auto predicate = PredicateBuilder::LessThan(/*field_index=*/0, /*field_name=*/"f0",
                                                    FieldType::BIGINT, BigIntLiteral(5));
        ASSERT_OK_AND_ASSIGN(auto expression, ConvertWithoutFileSchema(
                                                  predicate, /*predicate_node_count_limit=*/100));
        ASSERT_EQ("(f0 < 5)", expression.ToString());
    }
    {
        auto predicate = PredicateBuilder::LessOrEqual(/*field_index=*/0, /*field_name=*/"f0",
                                                       FieldType::BIGINT, BigIntLiteral(5));
        ASSERT_OK_AND_ASSIGN(auto expression, ConvertWithoutFileSchema(
                                                  predicate, /*predicate_node_count_limit=*/100));
        ASSERT_EQ("(f0 <= 5)", expression.ToString());
    }
    {
        auto predicate =
            PredicateBuilder::In(/*field_index=*/0, /*field_name=*/"f0", FieldType::BIGINT,
                                 {BigIntLiteral(1), BigIntLiteral(3), BigIntLiteral(5)});
        ASSERT_OK_AND_ASSIGN(auto expression, ConvertWithoutFileSchema(
                                                  predicate, /*predicate_node_count_limit=*/100));
        ASSERT_EQ("is_in(f0, {value_set=int64:[\n  1,\n  3,\n  5\n], null_matching_behavior=SKIP})",
                  expression.ToString());
    }
    {
        auto predicate =
            PredicateBuilder::NotIn(/*field_index=*/0, /*field_name=*/"f0", FieldType::BIGINT,
                                    {BigIntLiteral(1), BigIntLiteral(3), BigIntLiteral(5)});
        ASSERT_OK_AND_ASSIGN(auto expression, ConvertWithoutFileSchema(
                                                  predicate, /*predicate_node_count_limit=*/100));
        ASSERT_EQ(
            "invert(is_in(f0, {value_set=int64:[\n  1,\n  3,\n  5\n], "
            "null_matching_behavior=EMIT_NULL}))",
            expression.ToString());
    }
    {
        ASSERT_OK_AND_ASSIGN(
            const auto predicate,
            PredicateBuilder::StartsWith(/*field_index=*/0, /*field_name=*/"f0", FieldType::STRING,
                                         Literal(FieldType::STRING, "aab", 3)));
        ASSERT_OK_AND_ASSIGN(auto expression, ConvertWithoutFileSchema(
                                                  predicate, /*predicate_node_count_limit=*/100));
        ASSERT_EQ("starts_with(f0, {pattern=\"aab\", ignore_case=false})", expression.ToString());
    }
    {
        ASSERT_OK_AND_ASSIGN(
            const auto predicate,
            PredicateBuilder::EndsWith(/*field_index=*/0, /*field_name=*/"f0", FieldType::STRING,
                                       Literal(FieldType::STRING, "bcc", 3)));
        ASSERT_OK_AND_ASSIGN(auto expression, ConvertWithoutFileSchema(
                                                  predicate, /*predicate_node_count_limit=*/100));
        ASSERT_EQ("ends_with(f0, {pattern=\"bcc\", ignore_case=false})", expression.ToString());
    }
    {
        ASSERT_OK_AND_ASSIGN(
            const auto predicate,
            PredicateBuilder::Contains(/*field_index=*/0, /*field_name=*/"f0", FieldType::STRING,
                                       Literal(FieldType::STRING, "abc", 3)));
        ASSERT_OK_AND_ASSIGN(auto expression, ConvertWithoutFileSchema(
                                                  predicate, /*predicate_node_count_limit=*/100));
        ASSERT_EQ("match_substring(f0, {pattern=\"abc\", ignore_case=false})",
                  expression.ToString());
    }
    {
        ASSERT_OK_AND_ASSIGN(
            const auto predicate,
            PredicateBuilder::Like(/*field_index=*/0, /*field_name=*/"f0", FieldType::STRING,
                                   Literal(FieldType::STRING, "abc", 3)));
        ASSERT_OK_AND_ASSIGN(auto expression, ConvertWithoutFileSchema(
                                                  predicate, /*predicate_node_count_limit=*/100));
        ASSERT_EQ("match_like(f0, {pattern=\"abc\", ignore_case=false})", expression.ToString());
    }
    {
        // A single decimal literal also uses a typed value set.
        auto predicate = PredicateBuilder::In(/*field_index=*/7, /*field_name=*/"f7",
                                              FieldType::DECIMAL, {Literal(Decimal(5, 1, 12345))});
        auto schema = arrow::schema({arrow::field("f7", arrow::decimal128(5, 1))});
        ASSERT_OK_AND_ASSIGN(
            auto expression,
            PredicateConverter::Convert(predicate, 1, schema.get(), arrow::default_memory_pool()));
        ASSERT_EQ(
            "is_in(f7, {value_set=decimal128(5, 1):[\n  1234.5\n], null_matching_behavior=SKIP})",
            expression.ToString());
    }
    {
        // do not support pushdown predicate with timestamp literal, will always return true
        auto predicate =
            PredicateBuilder::In(/*field_index=*/6, /*field_name=*/"f6", FieldType::TIMESTAMP,
                                 {Literal(Timestamp(1000, 12345))});
        ASSERT_OK_AND_ASSIGN(auto expression, ConvertWithoutFileSchema(
                                                  predicate, /*predicate_node_count_limit=*/100));
        ASSERT_EQ("true", expression.ToString());
    }
    {
        auto predicate = PredicateBuilder::LessOrEqual(
            /*field_index=*/0, /*field_name=*/"f0", FieldType::BIGINT, Literal(FieldType::BIGINT));
        ASSERT_NOK_WITH_MSG(ConvertWithoutFileSchema(predicate, /*predicate_node_count_limit=*/100),
                            "literal cannot be null in predicate");
    }
}

TEST(PredicateConverterTest, TestJavaCompatibleSignedZeroExpressions) {
    struct TestType {
        FieldType field_type;
        Literal negative_zero;
        Literal positive_zero;
        Literal one;
    };
    const std::vector<TestType> test_types = {
        {FieldType::FLOAT, Literal(-0.0f), Literal(0.0f), Literal(1.0f)},
        {FieldType::DOUBLE, Literal(-0.0), Literal(0.0), Literal(1.0)}};

    for (const auto& test_type : test_types) {
        auto equal_negative_zero = PredicateBuilder::Equal(
            /*field_index=*/0, /*field_name=*/"f0", test_type.field_type, test_type.negative_zero);
        ASSERT_OK_AND_ASSIGN(
            auto equal_negative_zero_expr,
            ConvertWithoutFileSchema(equal_negative_zero, /*predicate_node_count_limit=*/100));
        ASSERT_EQ("(f0 == -0)", equal_negative_zero_expr.ToString());

        auto equal_positive_zero = PredicateBuilder::Equal(
            /*field_index=*/0, /*field_name=*/"f0", test_type.field_type, test_type.positive_zero);
        ASSERT_OK_AND_ASSIGN(
            auto equal_positive_zero_expr,
            ConvertWithoutFileSchema(equal_positive_zero, /*predicate_node_count_limit=*/100));
        ASSERT_EQ("(f0 == 0)", equal_positive_zero_expr.ToString());

        auto greater_negative_zero = PredicateBuilder::GreaterThan(
            /*field_index=*/0, /*field_name=*/"f0", test_type.field_type, test_type.negative_zero);
        ASSERT_OK_AND_ASSIGN(
            auto greater_negative_zero_expr,
            ConvertWithoutFileSchema(greater_negative_zero, /*predicate_node_count_limit=*/100));
        ASSERT_EQ("(f0 >= -0)", greater_negative_zero_expr.ToString());

        auto less_positive_zero = PredicateBuilder::LessThan(
            /*field_index=*/0, /*field_name=*/"f0", test_type.field_type, test_type.positive_zero);
        ASSERT_OK_AND_ASSIGN(
            auto less_positive_zero_expr,
            ConvertWithoutFileSchema(less_positive_zero, /*predicate_node_count_limit=*/100));
        ASSERT_EQ("(f0 <= 0)", less_positive_zero_expr.ToString());

        auto not_equal_negative_zero = PredicateBuilder::NotEqual(
            /*field_index=*/0, /*field_name=*/"f0", test_type.field_type, test_type.negative_zero);
        ASSERT_OK_AND_ASSIGN(
            auto not_equal_negative_zero_expr,
            ConvertWithoutFileSchema(not_equal_negative_zero, /*predicate_node_count_limit=*/100));
        ASSERT_EQ("is_valid(f0)", not_equal_negative_zero_expr.ToString());

        auto not_equal_positive_zero = PredicateBuilder::NotEqual(
            /*field_index=*/0, /*field_name=*/"f0", test_type.field_type, test_type.positive_zero);
        ASSERT_OK_AND_ASSIGN(
            auto not_equal_positive_zero_expr,
            ConvertWithoutFileSchema(not_equal_positive_zero, /*predicate_node_count_limit=*/100));
        ASSERT_EQ("is_valid(f0)", not_equal_positive_zero_expr.ToString());

        auto greater_positive_zero = PredicateBuilder::GreaterThan(
            /*field_index=*/0, /*field_name=*/"f0", test_type.field_type, test_type.positive_zero);
        ASSERT_OK_AND_ASSIGN(
            auto greater_positive_zero_expr,
            ConvertWithoutFileSchema(greater_positive_zero, /*predicate_node_count_limit=*/100));
        ASSERT_EQ("(f0 > 0)", greater_positive_zero_expr.ToString());

        auto greater_or_equal_positive_zero = PredicateBuilder::GreaterOrEqual(
            /*field_index=*/0, /*field_name=*/"f0", test_type.field_type, test_type.positive_zero);
        ASSERT_OK_AND_ASSIGN(auto greater_or_equal_positive_zero_expr,
                             ConvertWithoutFileSchema(greater_or_equal_positive_zero,
                                                      /*predicate_node_count_limit=*/100));
        ASSERT_EQ("(f0 >= 0)", greater_or_equal_positive_zero_expr.ToString());

        auto greater_or_equal_negative_zero = PredicateBuilder::GreaterOrEqual(
            /*field_index=*/0, /*field_name=*/"f0", test_type.field_type, test_type.negative_zero);
        ASSERT_OK_AND_ASSIGN(auto greater_or_equal_negative_zero_expr,
                             ConvertWithoutFileSchema(greater_or_equal_negative_zero,
                                                      /*predicate_node_count_limit=*/100));
        ASSERT_EQ("(f0 >= -0)", greater_or_equal_negative_zero_expr.ToString());

        auto less_negative_zero = PredicateBuilder::LessThan(
            /*field_index=*/0, /*field_name=*/"f0", test_type.field_type, test_type.negative_zero);
        ASSERT_OK_AND_ASSIGN(
            auto less_negative_zero_expr,
            ConvertWithoutFileSchema(less_negative_zero, /*predicate_node_count_limit=*/100));
        ASSERT_EQ("(f0 < -0)", less_negative_zero_expr.ToString());

        auto less_or_equal_negative_zero = PredicateBuilder::LessOrEqual(
            /*field_index=*/0, /*field_name=*/"f0", test_type.field_type, test_type.negative_zero);
        ASSERT_OK_AND_ASSIGN(auto less_or_equal_negative_zero_expr,
                             ConvertWithoutFileSchema(less_or_equal_negative_zero,
                                                      /*predicate_node_count_limit=*/100));
        ASSERT_EQ("(f0 <= -0)", less_or_equal_negative_zero_expr.ToString());

        auto less_or_equal_positive_zero = PredicateBuilder::LessOrEqual(
            /*field_index=*/0, /*field_name=*/"f0", test_type.field_type, test_type.positive_zero);
        ASSERT_OK_AND_ASSIGN(auto less_or_equal_positive_zero_expr,
                             ConvertWithoutFileSchema(less_or_equal_positive_zero,
                                                      /*predicate_node_count_limit=*/100));
        ASSERT_EQ("(f0 <= 0)", less_or_equal_positive_zero_expr.ToString());

        auto in = PredicateBuilder::In(/*field_index=*/0, /*field_name=*/"f0", test_type.field_type,
                                       {test_type.negative_zero, test_type.one});
        ASSERT_OK_AND_ASSIGN(auto in_expr, ConvertWithoutFileSchema(in, 1));
        const auto* type_name = test_type.field_type == FieldType::FLOAT ? "float" : "double";
        ASSERT_EQ(fmt::format("is_in(f0, {{value_set={}:[\n  -0,\n  1,\n  0\n], "
                              "null_matching_behavior=SKIP}})",
                              type_name),
                  in_expr.ToString());
    }
}

TEST(PredicateConverterTest, TestCompound) {
    // "struct<f0:bigint,f1:float,f2:string,f3:boolean,f4:date,f5:timestamp,f6:decimal(6,2),f7:binary>";
    {
        ASSERT_OK_AND_ASSIGN(
            auto predicate,
            PredicateBuilder::And({
                PredicateBuilder::Equal(/*field_index=*/0, /*field_name=*/"f0", FieldType::BIGINT,
                                        BigIntLiteral(3)),
                PredicateBuilder::Equal(/*field_index=*/1, /*field_name=*/"f1", FieldType::FLOAT,
                                        Literal(static_cast<float>(5.0))),
                PredicateBuilder::Equal(/*field_index=*/2, /*field_name=*/"f2", FieldType::STRING,
                                        Literal(FieldType::STRING, "apple", 5)),
                PredicateBuilder::Equal(/*field_index=*/3, /*field_name=*/"f3", FieldType::BOOLEAN,
                                        Literal(true)),
                PredicateBuilder::Equal(/*field_index=*/4, /*field_name=*/"f4", FieldType::DATE,
                                        Literal(FieldType::DATE, 3)),
                PredicateBuilder::Equal(/*field_index=*/5, /*field_name=*/"f5",
                                        FieldType::TIMESTAMP,
                                        Literal(Timestamp(1725875365442l, 12000))),
                PredicateBuilder::Equal(/*field_index=*/6, /*field_name=*/"f6", FieldType::DECIMAL,
                                        Literal(Decimal(6, 2, 123456))),
                PredicateBuilder::Equal(/*field_index=*/7, /*field_name=*/"f7", FieldType::BINARY,
                                        Literal(FieldType::BINARY, "add", 3)),
            }));
        ASSERT_OK_AND_ASSIGN(auto expression, ConvertWithoutFileSchema(
                                                  predicate, /*predicate_node_count_limit=*/100));
        ASSERT_EQ(
            "((((((((f0 == 3) and (f1 == 5)) and (f2 == \"apple\")) and (f3 == true)) and (f4 == "
            "1970-01-04)) and true) and (f6 == 1234.56)) and true)",
            expression.ToString());
    }
    {
        ASSERT_OK_AND_ASSIGN(
            auto predicate,
            PredicateBuilder::Or({
                PredicateBuilder::Equal(/*field_index=*/0, /*field_name=*/"f0", FieldType::BIGINT,
                                        BigIntLiteral(3)),
                PredicateBuilder::Equal(/*field_index=*/1, /*field_name=*/"f1", FieldType::FLOAT,
                                        Literal(static_cast<float>(5.0))),
                PredicateBuilder::Equal(/*field_index=*/2, /*field_name=*/"f2", FieldType::STRING,
                                        Literal(FieldType::STRING, "apple", 5)),
                PredicateBuilder::Equal(/*field_index=*/3, /*field_name=*/"f3", FieldType::BOOLEAN,
                                        Literal(true)),
            }));
        ASSERT_OK_AND_ASSIGN(auto expression, ConvertWithoutFileSchema(
                                                  predicate, /*predicate_node_count_limit=*/100));
        ASSERT_EQ("((((f0 == 3) or (f1 == 5)) or (f2 == \"apple\")) or (f3 == true))",
                  expression.ToString());
    }
    {
        ASSERT_OK_AND_ASSIGN(
            auto predicate,
            PredicateBuilder::Or(
                {PredicateBuilder::And(
                     {PredicateBuilder::Equal(/*field_index=*/3, /*field_name=*/"f3",
                                              FieldType::BOOLEAN, Literal(true)),
                      PredicateBuilder::LessThan(/*field_index=*/0, /*field_name=*/"f0",
                                                 FieldType::BIGINT, BigIntLiteral(3))})
                     .value(),
                 PredicateBuilder::And(
                     {PredicateBuilder::Equal(/*field_index=*/3, /*field_name=*/"f3",
                                              FieldType::BOOLEAN, Literal(false)),
                      PredicateBuilder::LessThan(/*field_index=*/1, /*field_name=*/"f1",
                                                 FieldType::FLOAT,
                                                 Literal(static_cast<float>(3.1)))})
                     .value()}));
        ASSERT_OK_AND_ASSIGN(auto expression, ConvertWithoutFileSchema(
                                                  predicate, /*predicate_node_count_limit=*/100));
        ASSERT_EQ("(((f3 == true) and (f0 < 3)) or ((f3 == false) and (f1 < 3.1)))",
                  expression.ToString());
    }
    {
        // predicate nodes containing binary type will not be pushed down
        ASSERT_OK_AND_ASSIGN(
            auto predicate,
            PredicateBuilder::And(
                {PredicateBuilder::Or(
                     {PredicateBuilder::Equal(/*field_index=*/3, /*field_name=*/"f3",
                                              FieldType::BOOLEAN, Literal(true)),
                      PredicateBuilder::LessThan(
                          /*field_index=*/7, /*field_name=*/"f7", FieldType::BINARY,
                          Literal(FieldType::BINARY, "add", 3))})
                     .value(),
                 PredicateBuilder::Or(
                     {PredicateBuilder::Equal(/*field_index=*/3, /*field_name=*/"f3",
                                              FieldType::BOOLEAN, Literal(false)),
                      PredicateBuilder::LessThan(/*field_index=*/1, /*field_name=*/"f1",
                                                 FieldType::FLOAT,
                                                 Literal(static_cast<float>(3.1)))})
                     .value()}));
        ASSERT_OK_AND_ASSIGN(auto expression, ConvertWithoutFileSchema(
                                                  predicate, /*predicate_node_count_limit=*/100));
        ASSERT_EQ("(((f3 == true) or true) and ((f3 == false) or (f1 < 3.1)))",
                  expression.ToString());
    }
}

TEST(PredicateConverterTest, TestValueSetCountsAsOneNode) {
    for (int32_t size : {1, 50, 51, 512, 10000}) {
        SCOPED_TRACE(size);
        std::vector<Literal> literals;
        arrow::Int32Builder expected_values;
        for (int32_t i = 0; i < size; ++i) {
            literals.emplace_back(i);
            ASSERT_TRUE(expected_values.Append(i).ok());
        }
        std::shared_ptr<arrow::Array> values;
        ASSERT_TRUE(expected_values.Finish(&values).ok());
        auto in = PredicateBuilder::In(0, "f0", FieldType::INT, literals);
        auto not_in = PredicateBuilder::NotIn(0, "f0", FieldType::INT, literals);
        ASSERT_OK_AND_ASSIGN(auto in_expr, ConvertWithoutFileSchema(in, 1));
        ASSERT_EQ(fmt::format("is_in(f0, {{value_set=int32:{}, null_matching_behavior=SKIP}})",
                              values->ToString()),
                  in_expr.ToString());
        ASSERT_OK_AND_ASSIGN(auto not_in_expr, ConvertWithoutFileSchema(not_in, 1));
        ASSERT_EQ(fmt::format(
                      "invert(is_in(f0, {{value_set=int32:{}, null_matching_behavior=EMIT_NULL}}))",
                      values->ToString()),
                  not_in_expr.ToString());
    }
}

TEST(PredicateConverterTest, TestConservativeValueSetPruning) {
    auto nan = PredicateBuilder::In(0, "f0", FieldType::DOUBLE,
                                    {Literal(std::numeric_limits<double>::quiet_NaN())});
    auto not_in_finite = PredicateBuilder::NotIn(0, "f0", FieldType::FLOAT, {Literal(1.0f)});
    for (const auto& predicate : {nan, not_in_finite}) {
        ASSERT_OK_AND_ASSIGN(auto expr, ConvertWithoutFileSchema(predicate, 1));
        ASSERT_EQ("true", expr.ToString());
    }
}

TEST(PredicateConverterTest, TestDecimalSetRequiresExactConversion) {
    auto schema = arrow::schema({arrow::field("f0", arrow::decimal128(5, 2))});
    auto in = PredicateBuilder::In(0, "f0", FieldType::DECIMAL,
                                   {Literal(Decimal(5, 1, 123)), Literal(Decimal(6, 3, -4560))});
    ASSERT_OK_AND_ASSIGN(
        auto expr, PredicateConverter::Convert(in, 1, schema.get(), arrow::default_memory_pool()));
    ASSERT_EQ(
        "is_in(f0, {value_set=decimal128(5, 2):[\n  12.30,\n  -4.56\n], "
        "null_matching_behavior=SKIP})",
        expr.ToString());

    // The first would require rounding and the second would exceed the column precision.
    for (const auto& value : {Decimal(6, 3, 4561), Decimal(5, 1, 12345)}) {
        auto not_in = PredicateBuilder::NotIn(0, "f0", FieldType::DECIMAL,
                                              {Literal(Decimal(5, 2, 1)), Literal(value)});
        ASSERT_OK_AND_ASSIGN(
            auto skipped,
            PredicateConverter::Convert(not_in, 1, schema.get(), arrow::default_memory_pool()));
        ASSERT_EQ("true", skipped.ToString());
    }
}

TEST(PredicateConverterTest, TestExceedNodeCountLimit) {
    // And([And([Equal(f0, 10), NotEqual(f1, 20)]), Or([GreaterThan(v0, 30), LessThan(f3, 20)]),
    // Or([LessOrEqual(f2, 50), In(f0, [20, 60]), NotIn(f0, [120, 160])]), GreaterOrEqual(v1, 120)])
    auto equal = PredicateBuilder::Equal(/*field_index=*/0, /*field_name=*/"f0", FieldType::INT,
                                         Literal(10));
    auto not_equal = PredicateBuilder::NotEqual(/*field_index=*/1, /*field_name=*/"f1",
                                                FieldType::INT, Literal(20));
    // and_predicate has 3 nodes
    ASSERT_OK_AND_ASSIGN(auto and_predicate, PredicateBuilder::And({equal, not_equal}));

    auto greater_than = PredicateBuilder::GreaterThan(/*field_index=*/2, /*field_name=*/"v0",
                                                      FieldType::INT, Literal(30));
    auto less_than = PredicateBuilder::LessThan(/*field_index=*/3, /*field_name=*/"f3",
                                                FieldType::INT, Literal(20));
    // or_predicate has 3 nodes
    ASSERT_OK_AND_ASSIGN(auto or_predicate, PredicateBuilder::Or({greater_than, less_than}));

    auto less_or_equal = PredicateBuilder::LessOrEqual(/*field_index=*/4, /*field_name=*/"f2",
                                                       FieldType::INT, Literal(50));
    auto in = PredicateBuilder::In(/*field_index=*/5, /*field_name=*/"f0", FieldType::INT,
                                   {Literal(20), Literal(60)});
    auto not_in = PredicateBuilder::NotIn(/*field_index=*/5, /*field_name=*/"f0", FieldType::INT,
                                          {Literal(120), Literal(160)});
    // or_predicate2 has 4 nodes
    ASSERT_OK_AND_ASSIGN(auto or_predicate2, PredicateBuilder::Or({less_or_equal, in, not_in}));

    auto greater_or_equal = PredicateBuilder::GreaterOrEqual(/*field_index=*/4, /*field_name=*/"v1",
                                                             FieldType::INT, Literal(120));

    // predicate has (1+3+3+4+1) nodes
    ASSERT_OK_AND_ASSIGN(auto predicate, PredicateBuilder::And({and_predicate, or_predicate,
                                                                or_predicate2, greater_or_equal}));

    ASSERT_OK_AND_ASSIGN(auto expression,
                         ConvertWithoutFileSchema(predicate, /*predicate_node_count_limit=*/12));
    ASSERT_EQ(
        "(((((f0 == 10) and (f1 != 20)) and ((v0 > 30) or (f3 < 20))) and (((f2 <= 50) or "
        "is_in(f0, {value_set=int32:[\n  20,\n  60\n], null_matching_behavior=SKIP})) or "
        "invert(is_in(f0, {value_set=int32:[\n  120,\n  160\n], "
        "null_matching_behavior=EMIT_NULL})))) "
        "and (v1 >= 120))",
        expression.ToString());
    ASSERT_OK_AND_ASSIGN(auto expression_always_true,
                         ConvertWithoutFileSchema(predicate, /*predicate_node_count_limit=*/11));
    ASSERT_EQ(expression_always_true.ToString(), "true");
}

TEST(PredicateConverterTest, TestWithoutPredicate) {
    ASSERT_OK_AND_ASSIGN(auto expression,
                         ConvertWithoutFileSchema(nullptr, /*predicate_node_count_limit=*/100));
    ASSERT_EQ("true", expression.ToString());
}

TEST(PredicateConverterTest, TestInvalidCase) {
    auto empty_in =
        PredicateBuilder::In(/*field_index=*/0, /*field_name=*/"f0", FieldType::INT, {});
    ASSERT_NOK_WITH_MSG(ConvertWithoutFileSchema(empty_in, /*predicate_node_count_limit=*/100),
                        "predicate [In] need literal on field f0");
    auto null_in =
        PredicateBuilder::In(0, "f0", FieldType::INT, {Literal(1), Literal(FieldType::INT)});
    ASSERT_NOK_WITH_MSG(ConvertWithoutFileSchema(null_in, 1), "literal cannot be null");
}

}  // namespace paimon::parquet::test
