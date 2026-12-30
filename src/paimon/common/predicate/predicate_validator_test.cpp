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

#include "paimon/common/predicate/predicate_validator.h"

#include "arrow/api.h"
#include "arrow/type_fwd.h"
#include "fmt/format.h"
#include "gtest/gtest.h"
#include "paimon/common/data/binary_array.h"
#include "paimon/common/predicate/predicate_filter.h"
#include "paimon/common/table/special_fields.h"
#include "paimon/common/types/geospatial_type.h"
#include "paimon/data/decimal.h"
#include "paimon/data/timestamp.h"
#include "paimon/memory/bytes.h"
#include "paimon/memory/memory_pool.h"
#include "paimon/predicate/full_text_match.h"
#include "paimon/predicate/predicate_builder.h"
#include "paimon/result.h"
#include "paimon/testing/utils/binary_row_generator.h"
#include "paimon/testing/utils/testharness.h"

namespace arrow {
class Schema;
}  // namespace arrow

namespace paimon::test {
TEST(PredicateValidatorTest, GeospatialNullPredicates) {
    ASSERT_OK_AND_ASSIGN(auto geom, GeospatialType::GeometryField("g"));
    ASSERT_OK_AND_ASSIGN(auto geog, GeospatialType::GeographyField("g"));
    for (const auto& field : {geom, geog}) {
        SCOPED_TRACE(field->ToString(true));
        auto schema = arrow::schema({field});
        ASSERT_OK_AND_ASSIGN(auto type, GeospatialType::FromField(*field));
        ASSERT_OK(PredicateValidator::ValidatePredicateWithSchema(
            *schema, PredicateBuilder::IsNull(0, "g", type.Type())));
        ASSERT_OK(PredicateValidator::ValidatePredicateWithSchema(
            *schema, PredicateBuilder::IsNotNull(0, "g", type.Type())));
        ASSERT_NOK(PredicateValidator::ValidatePredicateWithSchema(
            *schema, PredicateBuilder::IsNull(0, "g", FieldType::BINARY)));
        ASSERT_OK_AND_ASSIGN(auto full_text, PredicateBuilder::FullTextMatch(
                                                 0, FieldType::BINARY,
                                                 std::make_shared<FullTextMatch>(
                                                     "g", R"({"match":{"query":"a"}})")));
        ASSERT_NOK_WITH_MSG(PredicateValidator::ValidatePredicateWithSchema(*schema, full_text),
                            "Geospatial predicate type mismatch");
        for (FieldType predicate_type : {FieldType::BINARY, type.Type()}) {
            auto wkb = Literal(predicate_type, "wkb", 3, false);
            const char* expected_error = predicate_type == FieldType::BINARY
                                             ? "Geospatial predicate type mismatch"
                                             : "only supports null predicates";
            for (const auto& comparison : {PredicateBuilder::Equal(0, "g", predicate_type, wkb),
                                           PredicateBuilder::LessThan(0, "g", predicate_type, wkb),
                                           PredicateBuilder::In(0, "g", predicate_type, {wkb})}) {
                ASSERT_NOK_WITH_MSG(
                    PredicateValidator::ValidatePredicateWithSchema(*schema, comparison),
                    expected_error);
                if (predicate_type == FieldType::BINARY) {
                    ASSERT_OK(PredicateValidator::ValidatePredicateWithSchema(
                        *arrow::schema({arrow::field("g", arrow::binary())}), comparison));
                }
            }
        }

        auto is_null = std::dynamic_pointer_cast<PredicateFilter>(
            PredicateBuilder::IsNull(0, "g", type.Type()));
        auto is_not_null = std::dynamic_pointer_cast<PredicateFilter>(
            PredicateBuilder::IsNotNull(0, "g", type.Type()));
        ASSERT_TRUE(is_null);
        ASSERT_TRUE(is_not_null);
        auto pool = GetDefaultPool();
        auto null_bounds = BinaryRowGenerator::GenerateRow({NullType()}, pool.get());
        for (const auto& counts :
             {BinaryRowGenerator::FromLongArrayWithNull({-1}, pool.get()),
              BinaryArray::FromLongArray(std::vector<int64_t>{-1}, pool.get()),
              BinaryArray::FromLongArray(std::vector<int64_t>{0}, pool.get())}) {
            ASSERT_OK_AND_ASSIGN(bool matches_null,
                                 is_null->Test(schema, 3, null_bounds, null_bounds, counts));
            ASSERT_TRUE(matches_null);
            ASSERT_OK_AND_ASSIGN(bool matches_not_null,
                                 is_not_null->Test(schema, 3, null_bounds, null_bounds, counts));
            ASSERT_TRUE(matches_not_null);
        }
        auto all_null_counts = BinaryArray::FromLongArray(std::vector<int64_t>{3}, pool.get());
        ASSERT_OK_AND_ASSIGN(bool all_null_matches_is_null,
                             is_null->Test(schema, 3, null_bounds, null_bounds, all_null_counts));
        ASSERT_TRUE(all_null_matches_is_null);
        ASSERT_OK_AND_ASSIGN(
            bool all_null_matches_is_not_null,
            is_not_null->Test(schema, 3, null_bounds, null_bounds, all_null_counts));
        ASSERT_FALSE(all_null_matches_is_not_null);

        arrow::BinaryBuilder wkb_builder;
        ASSERT_TRUE(wkb_builder.Append("a").ok());
        ASSERT_TRUE(wkb_builder.AppendNull().ok());
        std::shared_ptr<arrow::Array> wkb_array;
        ASSERT_TRUE(wkb_builder.Finish(&wkb_array).ok());
        auto struct_array = arrow::StructArray::Make({wkb_array}, schema->fields()).ValueOrDie();
        ASSERT_OK_AND_ASSIGN(auto is_null_vec,
                             is_null->Test(*struct_array, arrow::default_memory_pool()));
        ASSERT_EQ(is_null_vec, std::vector<char>({0, 1}));
        ASSERT_OK_AND_ASSIGN(auto is_not_null_vec,
                             is_not_null->Test(*struct_array, arrow::default_memory_pool()));
        ASSERT_EQ(is_not_null_vec, std::vector<char>({1, 0}));

        auto non_null_row =
            BinaryRowGenerator::GenerateRow({std::make_shared<Bytes>("a", pool.get())}, pool.get());
        auto null_row = BinaryRowGenerator::GenerateRow({NullType()}, pool.get());
        ASSERT_OK_AND_ASSIGN(bool non_null_matches_is_null, is_null->Test(schema, non_null_row));
        ASSERT_FALSE(non_null_matches_is_null);
        ASSERT_OK_AND_ASSIGN(bool non_null_matches_is_not_null,
                             is_not_null->Test(schema, non_null_row));
        ASSERT_TRUE(non_null_matches_is_not_null);
        ASSERT_OK_AND_ASSIGN(bool null_matches_is_null, is_null->Test(schema, null_row));
        ASSERT_TRUE(null_matches_is_null);
        ASSERT_OK_AND_ASSIGN(bool null_matches_is_not_null, is_not_null->Test(schema, null_row));
        ASSERT_FALSE(null_matches_is_not_null);
    }
}

TEST(PredicateValidatorTest, TestFullTextMatchRequiresStringOrBinaryField) {
    auto schema =
        arrow::schema({arrow::field("id", arrow::int32()), arrow::field("text", arrow::utf8())});
    auto match = std::make_shared<FullTextMatch>("text", R"({"match":{"query":"apple"}})");
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> text,
                         PredicateBuilder::FullTextMatch(1, FieldType::STRING, match));
    ASSERT_OK(PredicateValidator::ValidatePredicateWithSchema(*schema, text));
    auto binary_schema =
        arrow::schema({arrow::field("id", arrow::int32()), arrow::field("text", arrow::binary())});
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> binary,
                         PredicateBuilder::FullTextMatch(1, FieldType::BINARY, match));
    ASSERT_OK(PredicateValidator::ValidatePredicateWithSchema(*binary_schema, binary));
    ASSERT_NOK_WITH_MSG(PredicateValidator::ValidatePredicateWithSchema(*binary_schema, text),
                        "schema type binary mismatches predicate field type STRING");
    ASSERT_NOK_WITH_MSG(PredicateValidator::ValidatePredicateWithSchema(*schema, binary),
                        "schema type string mismatches predicate field type BINARY");

    auto missing = arrow::schema({arrow::field("id", arrow::int32())});
    ASSERT_NOK_WITH_MSG(PredicateValidator::ValidatePredicateWithSchema(*missing, text),
                        "field text does not exist in schema");
    auto numeric =
        arrow::schema({arrow::field("id", arrow::int32()), arrow::field("text", arrow::int32())});
    ASSERT_NOK_WITH_MSG(PredicateValidator::ValidatePredicateWithSchema(*numeric, text),
                        "schema type int32 mismatches predicate field type STRING");
}

TEST(PredicateValidatorTest, TestFullTextMatchAllowsOrAndRepeatedFields) {
    auto schema =
        arrow::schema({arrow::field("id", arrow::int32()), arrow::field("text", arrow::utf8())});
    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<Predicate> apple,
        PredicateBuilder::FullTextMatch(
            1, FieldType::STRING,
            std::make_shared<FullTextMatch>("text", R"({"match":{"query":"apple"}})")));
    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<Predicate> orange,
        PredicateBuilder::FullTextMatch(
            1, FieldType::STRING,
            std::make_shared<FullTextMatch>("text", R"({"match":{"query":"orange"}})")));
    auto scalar = PredicateBuilder::Equal(0, "id", FieldType::INT, Literal(7));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> conjunction,
                         PredicateBuilder::And({apple, orange}));
    ASSERT_OK(PredicateValidator::ValidatePredicateWithSchema(*schema, conjunction));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> disjunction,
                         PredicateBuilder::Or({conjunction, scalar}));
    ASSERT_OK(PredicateValidator::ValidatePredicateWithSchema(*schema, disjunction));
}

TEST(PredicateValidatorTest, TestArrayMembershipRequiresArrayField) {
    const Literal value(1);
    ASSERT_NOK_WITH_MSG(PredicateBuilder::ArrayContains(0, "tags", FieldType::INT, value),
                        "requires an ARRAY field");
    ASSERT_NOK_WITH_MSG(PredicateBuilder::ArraysOverlap(0, "tags", FieldType::INT, {value}),
                        "requires an ARRAY field");
    ASSERT_NOK_WITH_MSG(PredicateBuilder::ArrayContainsAll(0, "tags", FieldType::INT, {value}),
                        "requires an ARRAY field");

    auto scalar = arrow::schema({arrow::field("tags", arrow::int32())});
    auto array = arrow::schema({arrow::field("tags", arrow::list(arrow::int32()))});
    ASSERT_OK_AND_ASSIGN(auto contains,
                         PredicateBuilder::ArrayContains(0, "tags", FieldType::ARRAY, value));
    ASSERT_NOK_WITH_MSG(PredicateValidator::ValidatePredicateWithSchema(*scalar, contains),
                        "requires an ARRAY field");
    ASSERT_OK(PredicateValidator::ValidatePredicateWithSchema(*array, contains));
    ASSERT_OK_AND_ASSIGN(auto mixed, PredicateBuilder::ArraysOverlap(
                                         0, "tags", FieldType::ARRAY,
                                         {value, Literal(FieldType::INT), Literal(int64_t{2})}));
    ASSERT_NOK_WITH_MSG(PredicateValidator::ValidatePredicateWithSchema(*array, mixed),
                        "Literal type does not match element type");
}

TEST(PredicateValidatorTest, TestArrayMembershipNullAndEmptyLiterals) {
    auto schema = arrow::schema(
        {arrow::field("tags", arrow::list(arrow::int32())), arrow::field("id", arrow::int32())});
    const Literal null_value(FieldType::INT);
    ASSERT_OK_AND_ASSIGN(auto contains,
                         PredicateBuilder::ArrayContains(0, "tags", FieldType::ARRAY, null_value));
    ASSERT_OK_AND_ASSIGN(auto overlap,
                         PredicateBuilder::ArraysOverlap(0, "tags", FieldType::ARRAY, {}));
    ASSERT_OK_AND_ASSIGN(auto all,
                         PredicateBuilder::ArrayContainsAll(0, "tags", FieldType::ARRAY, {}));
    for (const auto& predicate : {contains, overlap, all}) {
        ASSERT_OK(PredicateValidator::ValidatePredicateWithSchema(*schema, predicate));
    }
    for (auto type : {FieldType::STRING, FieldType::ARRAY}) {
        ASSERT_OK_AND_ASSIGN(auto invalid, PredicateBuilder::ArrayContains(
                                               0, "tags", FieldType::ARRAY, Literal(type)));
        ASSERT_NOK_WITH_MSG(PredicateValidator::ValidatePredicateWithSchema(*schema, invalid),
                            "Literal type does not match element type");
    }
    auto scalar = PredicateBuilder::Equal(1, "id", FieldType::INT, null_value);
    ASSERT_OK_AND_ASSIGN(auto compound, PredicateBuilder::And({contains, scalar}));
    ASSERT_NOK_WITH_MSG(PredicateValidator::ValidatePredicateWithSchema(*schema, compound),
                        "literal cannot be null in predicate, field name id");
}

TEST(PredicateValidatorTest, TestArrayMembershipUnsupportedElements) {
    ASSERT_OK_AND_ASSIGN(auto geom, GeospatialType::GeometryField("item"));
    ASSERT_OK_AND_ASSIGN(auto geog, GeospatialType::GeographyField("item"));
    ASSERT_OK_AND_ASSIGN(auto predicate,
                         PredicateBuilder::ArrayContainsAll(0, "tags", FieldType::ARRAY, {}));
    for (const auto& element :
         {arrow::field("item", arrow::list(arrow::int32())),
          arrow::field("item", arrow::map(arrow::int32(), arrow::utf8())),
          arrow::field("item", arrow::struct_({arrow::field("id", arrow::int32())})),
          arrow::field("item", arrow::large_binary()), geom, geog}) {
        SCOPED_TRACE(element->ToString(true));
        auto schema = arrow::schema({arrow::field("tags", arrow::list(element))});
        ASSERT_NOK(PredicateValidator::ValidatePredicateWithSchema(*schema, predicate));
    }
}

TEST(PredicateValidatorTest, TestArrayMembershipElementPrecision) {
    auto validate = [](const std::shared_ptr<arrow::DataType>& type,
                       const Literal& literal) -> Status {
        auto schema = arrow::schema({arrow::field("tags", arrow::list(type))});
        PAIMON_ASSIGN_OR_RAISE(
            std::shared_ptr<Predicate> predicate,
            PredicateBuilder::ArrayContainsAll(0, "tags", FieldType::ARRAY,
                                               {Literal(literal.GetType()), literal}));
        return PredicateValidator::ValidatePredicateWithSchema(*schema, predicate);
    };
    auto decimal = arrow::decimal128(4, 2);
    ASSERT_OK(validate(decimal, Literal(Decimal(4, 2, 1234))));
    ASSERT_NOK_WITH_MSG(validate(decimal, Literal(Decimal(4, 1, 1234))), "has scale 1, expected 2");
    ASSERT_NOK_WITH_MSG(validate(decimal, Literal(Decimal(5, 2, 12345))), "does not fit");
    auto timestamp = arrow::timestamp(arrow::TimeUnit::MICRO);
    ASSERT_OK(validate(timestamp, Literal(Timestamp(1, 1000))));
    ASSERT_NOK_WITH_MSG(validate(timestamp, Literal(Timestamp(1, 1001))), "precision loss");
    auto time = arrow::time32(arrow::TimeUnit::MILLI);
    ASSERT_OK(validate(time, Literal(FieldType::TIME, 0)));
    ASSERT_NOK_WITH_MSG(validate(time, Literal(FieldType::TIME, -1)), "out of range");
}

TEST(PredicateValidatorTest, TestRejectEmptyInLiterals) {
    auto schema = arrow::schema({arrow::field("f0", arrow::int32())});
    auto valid = PredicateBuilder::Equal(0, "f0", FieldType::INT, Literal(1));
    for (const auto& predicate : {PredicateBuilder::In(0, "f0", FieldType::INT, {}),
                                  PredicateBuilder::NotIn(0, "f0", FieldType::INT, {})}) {
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> conjunction,
                             PredicateBuilder::And({valid, predicate}));
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> disjunction,
                             PredicateBuilder::Or({valid, conjunction}));
        for (const auto& candidate : {predicate, conjunction, disjunction}) {
            ASSERT_NOK_WITH_MSG(PredicateValidator::ValidatePredicateWithSchema(*schema, candidate),
                                "literals cannot be empty");
        }
    }
}

TEST(PredicateValidatorTest, TestAcceptNonEmptyInAndNullChecks) {
    auto schema = arrow::schema({arrow::field("f0", arrow::int32())});
    for (const auto& predicate : {
             PredicateBuilder::In(0, "f0", FieldType::INT, {Literal(1), Literal(2)}),
             PredicateBuilder::NotIn(0, "f0", FieldType::INT, {Literal(1), Literal(2)}),
             PredicateBuilder::IsNull(0, "f0", FieldType::INT),
             PredicateBuilder::IsNotNull(0, "f0", FieldType::INT),
         }) {
        ASSERT_OK(PredicateValidator::ValidatePredicateWithSchema(*schema, predicate));
    }
}

TEST(PredicateValidatorTest, TestValidateLiterals) {
    std::string str("apple");
    std::shared_ptr<arrow::Schema> schema = arrow::schema(arrow::FieldVector({
        arrow::field("f0", arrow::int64()),
        arrow::field("f1", arrow::float32()),
        arrow::field("f2", arrow::utf8()),
        arrow::field("f3", arrow::boolean()),
        arrow::field("f4", arrow::float64()),
        arrow::field("f5", arrow::int8()),
        arrow::field("f6", arrow::date32()),
        arrow::field("f7", arrow::timestamp(arrow::TimeUnit::NANO)),
        arrow::field("f8", arrow::decimal128(23, 5)),
        arrow::field("f9", arrow::binary()),
    }));
    {
        ASSERT_OK_AND_ASSIGN(
            auto predicate,
            PredicateBuilder::And({
                PredicateBuilder::Equal(/*field_index=*/0, /*field_name=*/"f0", FieldType::BIGINT,
                                        Literal(3l)),
                PredicateBuilder::Equal(/*field_index=*/1, /*field_name=*/"f1", FieldType::FLOAT,
                                        Literal(static_cast<float>(5.5))),
                PredicateBuilder::Equal(/*field_index=*/2, /*field_name=*/"f2", FieldType::STRING,
                                        Literal(FieldType::STRING, str.data(), str.size())),
                PredicateBuilder::Equal(/*field_index=*/3, /*field_name=*/"f3", FieldType::BOOLEAN,
                                        Literal(true)),
                PredicateBuilder::Equal(/*field_index=*/4, /*field_name=*/"f4", FieldType::DOUBLE,
                                        Literal(static_cast<double>(6.5))),
                PredicateBuilder::Equal(/*field_index=*/5, /*field_name=*/"f5", FieldType::TINYINT,
                                        Literal(static_cast<int8_t>(20))),
                PredicateBuilder::Equal(/*field_index=*/6, /*field_name=*/"f6", FieldType::DATE,
                                        Literal(FieldType::DATE, 3)),
                PredicateBuilder::Equal(/*field_index=*/7, /*field_name=*/"f7",
                                        FieldType::TIMESTAMP,
                                        Literal(Timestamp(1230422400000l, 123460))),
                PredicateBuilder::Equal(/*field_index=*/8, /*field_name=*/"f8", FieldType::DECIMAL,
                                        Literal(Decimal(23, 5, 123456))),
                PredicateBuilder::Equal(/*field_index=*/9, /*field_name=*/"f9", FieldType::BINARY,
                                        Literal(FieldType::BINARY, str.data(), str.size())),
            }));
        ASSERT_OK(PredicateValidator::ValidatePredicateWithSchema(*schema, predicate));
    }
    {
        // f1 field type is FLOAT, literal type is BIGINT
        ASSERT_OK_AND_ASSIGN(
            auto predicate,
            PredicateBuilder::And({
                PredicateBuilder::Equal(/*field_index=*/0, /*field_name=*/"f0", FieldType::BIGINT,
                                        Literal(3l)),
                PredicateBuilder::Equal(/*field_index=*/1, /*field_name=*/"f1", FieldType::FLOAT,
                                        Literal(5l)),
                PredicateBuilder::Equal(/*field_index=*/2, /*field_name=*/"f2", FieldType::STRING,
                                        Literal(FieldType::STRING, str.data(), str.size())),
                PredicateBuilder::Equal(/*field_index=*/3, /*field_name=*/"f3", FieldType::BOOLEAN,
                                        Literal(true)),
            }));
        ASSERT_NOK_WITH_MSG(
            PredicateValidator::ValidatePredicateWithSchema(*schema, predicate),
            "field f1 has field type BIGINT in literal, mismatch field type FLOAT in predicate");
    }
    {
        // f2 field type is STRING, literal type is BINARY
        ASSERT_OK_AND_ASSIGN(
            auto predicate,
            PredicateBuilder::And({
                PredicateBuilder::Equal(/*field_index=*/0, /*field_name=*/"f0", FieldType::BIGINT,
                                        Literal(3l)),
                PredicateBuilder::Equal(/*field_index=*/1, /*field_name=*/"f1", FieldType::FLOAT,
                                        Literal(static_cast<float>(5.5))),
                PredicateBuilder::Equal(/*field_index=*/2, /*field_name=*/"f2", FieldType::STRING,
                                        Literal(FieldType::BINARY, str.data(), str.size())),
                PredicateBuilder::Equal(/*field_index=*/3, /*field_name=*/"f3", FieldType::BOOLEAN,
                                        Literal(true)),
            }));
        ASSERT_NOK_WITH_MSG(
            PredicateValidator::ValidatePredicateWithSchema(*schema, predicate),
            "field f2 has field type BINARY in literal, mismatch field type STRING in predicate");
    }
    {
        // f2 literal is null
        ASSERT_OK_AND_ASSIGN(
            auto predicate,
            PredicateBuilder::And({
                PredicateBuilder::Equal(/*field_index=*/0, /*field_name=*/"f0", FieldType::BIGINT,
                                        Literal(3l)),
                PredicateBuilder::Equal(/*field_index=*/1, /*field_name=*/"f1", FieldType::FLOAT,
                                        Literal(static_cast<float>(5.5))),
                PredicateBuilder::Equal(/*field_index=*/2, /*field_name=*/"f2", FieldType::STRING,
                                        Literal(FieldType::STRING)),
                PredicateBuilder::Equal(/*field_index=*/3, /*field_name=*/"f3", FieldType::BOOLEAN,
                                        Literal(true)),
            }));
        ASSERT_NOK_WITH_MSG(PredicateValidator::ValidatePredicateWithSchema(*schema, predicate),
                            "literal cannot be null in predicate, field name f2");
    }
}

TEST(PredicateValidatorTest, TestValidateSchema) {
    std::string str("apple");
    {
        std::shared_ptr<arrow::Schema> schema = arrow::schema(arrow::FieldVector({
            arrow::field("f0", arrow::int64()),
            arrow::field("f1", arrow::float32()),
            arrow::field("f2", arrow::utf8()),
            arrow::field("f3", arrow::boolean()),
            arrow::field("f4", arrow::date32()),
            arrow::field("f5", arrow::timestamp(arrow::TimeUnit::NANO)),
            arrow::field("f6", arrow::decimal128(23, 5)),
            arrow::field("f7", arrow::binary()),
            arrow::field("f8", arrow::int8()),
        }));

        ASSERT_OK_AND_ASSIGN(
            auto predicate,
            PredicateBuilder::And({
                PredicateBuilder::Equal(/*field_index=*/0, /*field_name=*/"f0", FieldType::BIGINT,
                                        Literal(3l)),
                PredicateBuilder::Equal(/*field_index=*/1, /*field_name=*/"f1", FieldType::FLOAT,
                                        Literal(static_cast<float>(5.5))),
                PredicateBuilder::Equal(/*field_index=*/2, /*field_name=*/"f2", FieldType::STRING,
                                        Literal(FieldType::STRING, str.data(), str.size())),
                PredicateBuilder::Equal(/*field_index=*/3, /*field_name=*/"f3", FieldType::BOOLEAN,
                                        Literal(true)),
                PredicateBuilder::Equal(/*field_index=*/4, /*field_name=*/"f4", FieldType::DATE,
                                        Literal(FieldType::DATE, 3)),
                PredicateBuilder::Equal(/*field_index=*/5, /*field_name=*/"f5",
                                        FieldType::TIMESTAMP,
                                        Literal(Timestamp(1230422400000l, 123460))),
                PredicateBuilder::Equal(/*field_index=*/6, /*field_name=*/"f6", FieldType::DECIMAL,
                                        Literal(Decimal(23, 5, 123456))),
                PredicateBuilder::Equal(/*field_index=*/7, /*field_name=*/"f7", FieldType::BINARY,
                                        Literal(FieldType::BINARY, str.data(), str.size())),
                PredicateBuilder::Equal(/*field_index=*/8, /*field_name=*/"f8", FieldType::TINYINT,
                                        Literal(static_cast<int8_t>(20))),
            }));
        ASSERT_OK(PredicateValidator::ValidatePredicateWithSchema(*schema, predicate));
    }
    {
        // f2 schema type is DECIMAL(23,5), but the literal scale is 4.
        std::shared_ptr<arrow::Schema> schema = arrow::schema(arrow::FieldVector({
            arrow::field("f0", arrow::int16()),
            arrow::field("f1", arrow::float32()),
            arrow::field("f2", arrow::decimal128(23, 5)),
            arrow::field("f3", arrow::boolean()),
        }));

        ASSERT_OK_AND_ASSIGN(
            auto predicate,
            PredicateBuilder::And({
                PredicateBuilder::Equal(/*field_index=*/0, /*field_name=*/"f0", FieldType::SMALLINT,
                                        Literal(static_cast<int16_t>(3))),
                PredicateBuilder::Equal(/*field_index=*/1, /*field_name=*/"f1", FieldType::FLOAT,
                                        Literal(static_cast<float>(5.5))),
                PredicateBuilder::Equal(/*field_index=*/2, /*field_name=*/"f2", FieldType::DECIMAL,
                                        Literal(Decimal(22, 4, 123456))),
                PredicateBuilder::Equal(/*field_index=*/3, /*field_name=*/"f3", FieldType::BOOLEAN,
                                        Literal(true)),
            }));
        ASSERT_NOK_WITH_MSG(
            PredicateValidator::ValidatePredicateWithSchema(*schema, predicate),
            "decimal literal for field f2 has scale 4, expected 5; rescale the literal before "
            "building the predicate");
    }
    {
        // f0 is uint16
        std::shared_ptr<arrow::Schema> schema = arrow::schema(arrow::FieldVector({
            arrow::field("f0", arrow::uint16()),
            arrow::field("f1", arrow::float32()),
            arrow::field("f2", arrow::utf8()),
            arrow::field("f3", arrow::boolean()),
        }));

        ASSERT_OK_AND_ASSIGN(
            auto predicate,
            PredicateBuilder::And({
                PredicateBuilder::Equal(/*field_index=*/0, /*field_name=*/"f0", FieldType::SMALLINT,
                                        Literal(static_cast<int16_t>(3))),
                PredicateBuilder::Equal(/*field_index=*/1, /*field_name=*/"f1", FieldType::FLOAT,
                                        Literal(static_cast<float>(5.5))),
                PredicateBuilder::Equal(/*field_index=*/2, /*field_name=*/"f2", FieldType::STRING,
                                        Literal(FieldType::STRING, str.data(), str.size())),
                PredicateBuilder::Equal(/*field_index=*/3, /*field_name=*/"f3", FieldType::BOOLEAN,
                                        Literal(true)),
            }));
        ASSERT_NOK_WITH_MSG(PredicateValidator::ValidatePredicateWithSchema(*schema, predicate),
                            "Invalid type uint16 for predicate");
    }
    {
        // f2 schema type is DOUBLE, predicate type is STRING
        std::shared_ptr<arrow::Schema> schema = arrow::schema(arrow::FieldVector({
            arrow::field("f0", arrow::int64()),
            arrow::field("f1", arrow::float32()),
            arrow::field("f2", arrow::float64()),
            arrow::field("f3", arrow::boolean()),
        }));

        ASSERT_OK_AND_ASSIGN(
            auto predicate,
            PredicateBuilder::And({
                PredicateBuilder::Equal(/*field_index=*/0, /*field_name=*/"f0", FieldType::BIGINT,
                                        Literal(3l)),
                PredicateBuilder::Equal(/*field_index=*/1, /*field_name=*/"f1", FieldType::FLOAT,
                                        Literal(static_cast<float>(5.5))),
                PredicateBuilder::Equal(/*field_index=*/2, /*field_name=*/"f2", FieldType::STRING,
                                        Literal(FieldType::STRING, str.data(), str.size())),
                PredicateBuilder::Equal(/*field_index=*/3, /*field_name=*/"f3", FieldType::BOOLEAN,
                                        Literal(true)),
            }));
        ASSERT_NOK_WITH_MSG(PredicateValidator::ValidatePredicateWithSchema(*schema, predicate),
                            "schema type double mismatches predicate field type STRING");
    }
    {
        // f2 schema type is BINARY, predicate type is STRING
        std::shared_ptr<arrow::Schema> schema = arrow::schema(arrow::FieldVector({
            arrow::field("f0", arrow::int64()),
            arrow::field("f1", arrow::float32()),
            arrow::field("f2", arrow::binary()),
            arrow::field("f3", arrow::boolean()),
        }));

        ASSERT_OK_AND_ASSIGN(
            auto predicate,
            PredicateBuilder::And({
                PredicateBuilder::Equal(/*field_index=*/0, /*field_name=*/"f0", FieldType::BIGINT,
                                        Literal(3l)),
                PredicateBuilder::Equal(/*field_index=*/1, /*field_name=*/"f1", FieldType::FLOAT,
                                        Literal(static_cast<float>(5.5))),
                PredicateBuilder::Equal(/*field_index=*/2, /*field_name=*/"f2", FieldType::STRING,
                                        Literal(FieldType::STRING, str.data(), str.size())),
                PredicateBuilder::Equal(/*field_index=*/3, /*field_name=*/"f3", FieldType::BOOLEAN,
                                        Literal(true)),
            }));
        ASSERT_NOK_WITH_MSG(PredicateValidator::ValidatePredicateWithSchema(*schema, predicate),
                            "schema type binary mismatches predicate field type STRING");
    }
    {
        // f2 in predicate does not exist in schema
        std::shared_ptr<arrow::Schema> schema = arrow::schema(arrow::FieldVector({
            arrow::field("f0", arrow::int16()),
            arrow::field("f1", arrow::float32()),
            arrow::field("f3", arrow::boolean()),
        }));

        ASSERT_OK_AND_ASSIGN(
            auto predicate,
            PredicateBuilder::And({
                PredicateBuilder::Equal(/*field_index=*/0, /*field_name=*/"f0", FieldType::SMALLINT,
                                        Literal(static_cast<int16_t>(3))),
                PredicateBuilder::Equal(/*field_index=*/1, /*field_name=*/"f1", FieldType::FLOAT,
                                        Literal(static_cast<float>(5.5))),
                PredicateBuilder::Equal(/*field_index=*/2, /*field_name=*/"f2", FieldType::STRING,
                                        Literal(FieldType::STRING, str.data(), str.size())),
                PredicateBuilder::Equal(/*field_index=*/3, /*field_name=*/"f3", FieldType::BOOLEAN,
                                        Literal(true)),
            }));

        ASSERT_NOK_WITH_MSG(PredicateValidator::ValidatePredicateWithSchema(*schema, predicate),
                            "field f2 does not exist in schema");
    }
}

TEST(PredicateValidatorTest, TestValidateDecimalLiteral) {
    std::shared_ptr<arrow::Schema> schema =
        arrow::schema({arrow::field("amount", arrow::decimal128(10, 2))});

    {
        auto predicate =
            PredicateBuilder::Equal(/*field_index=*/0, /*field_name=*/"amount", FieldType::DECIMAL,
                                    Literal(Decimal(10, 2, 12345)));
        ASSERT_OK(PredicateValidator::ValidatePredicateWithSchema(*schema, predicate));
    }
    {
        // Literal precision metadata may be smaller than the field precision.
        auto predicate = PredicateBuilder::Equal(/*field_index=*/0, /*field_name=*/"amount",
                                                 FieldType::DECIMAL, Literal(Decimal(9, 2, 12345)));
        ASSERT_OK(PredicateValidator::ValidatePredicateWithSchema(*schema, predicate));
    }
    {
        // Literal precision metadata may be larger than the field precision if the value fits.
        auto predicate =
            PredicateBuilder::Equal(/*field_index=*/0, /*field_name=*/"amount", FieldType::DECIMAL,
                                    Literal(Decimal(12, 2, 12345)));
        ASSERT_OK(PredicateValidator::ValidatePredicateWithSchema(*schema, predicate));
    }
    {
        auto predicate =
            PredicateBuilder::Equal(/*field_index=*/0, /*field_name=*/"amount", FieldType::DECIMAL,
                                    Literal(Decimal(10, 1, 12345)));
        ASSERT_NOK_WITH_MSG(
            PredicateValidator::ValidatePredicateWithSchema(*schema, predicate),
            "decimal literal for field amount has scale 1, expected 2; rescale the literal before "
            "building the predicate");
    }
    {
        auto predicate = PredicateBuilder::In(
            /*field_index=*/0, /*field_name=*/"amount", FieldType::DECIMAL,
            {Literal(Decimal(10, 2, 12345)), Literal(Decimal(10, 3, 123450))});
        ASSERT_NOK_WITH_MSG(
            PredicateValidator::ValidatePredicateWithSchema(*schema, predicate),
            "decimal literal for field amount has scale 3, expected 2; rescale the literal before "
            "building the predicate");
    }
    {
        auto predicate =
            PredicateBuilder::Equal(/*field_index=*/0, /*field_name=*/"amount", FieldType::DECIMAL,
                                    Literal(Decimal(10, 2, 10000000000LL)));
        ASSERT_NOK_WITH_MSG(
            PredicateValidator::ValidatePredicateWithSchema(*schema, predicate),
            "decimal literal 100000000.00 for field amount does not fit field type DECIMAL(10, "
            "2)");
    }
}

TEST(PredicateValidatorTest, TestValidateTimestampPrecision) {
    struct TestCase {
        arrow::TimeUnit::type unit;
        std::vector<Timestamp> valid;
        std::vector<Timestamp> invalid;
    };
    const std::vector<TestCase> cases = {
        {arrow::TimeUnit::SECOND,
         {Timestamp(0, 0), Timestamp(1000, 0), Timestamp(-1000, 0)},
         {Timestamp(1, 0), Timestamp(-1, 0), Timestamp(1000, 1)}},
        {arrow::TimeUnit::MILLI,
         {Timestamp(1, 0), Timestamp(-1, 0)},
         {Timestamp(1, 1000), Timestamp(-1, 999999)}},
        {arrow::TimeUnit::MICRO,
         {Timestamp(1, 1000), Timestamp(-1, 999000)},
         {Timestamp(1, 1), Timestamp(-1, 999999)}},
        {arrow::TimeUnit::NANO, {Timestamp(1, 1), Timestamp(-1, 999999)}, {}},
    };
    for (const auto& test_case : cases) {
        for (const std::string& timezone : {std::string(), std::string("UTC")}) {
            auto schema =
                arrow::schema({arrow::field("ts", arrow::timestamp(test_case.unit, timezone))});
            auto is_null = PredicateBuilder::IsNull(0, "ts", FieldType::TIMESTAMP);
            ASSERT_OK(PredicateValidator::ValidatePredicateWithSchema(*schema, is_null));
            for (const Timestamp& timestamp : test_case.valid) {
                auto predicate =
                    PredicateBuilder::Equal(0, "ts", FieldType::TIMESTAMP, Literal(timestamp));
                ASSERT_OK(PredicateValidator::ValidatePredicateWithSchema(*schema, predicate));
            }
            for (const Timestamp& timestamp : test_case.invalid) {
                // Check every IN literal, including predicates nested in a compound.
                auto in = PredicateBuilder::In(0, "ts", FieldType::TIMESTAMP,
                                               {Literal(Timestamp(0, 0)), Literal(timestamp)});
                ASSERT_OK_AND_ASSIGN(auto predicate, PredicateBuilder::Or({is_null, in}));
                ASSERT_NOK_WITH_MSG(
                    PredicateValidator::ValidatePredicateWithSchema(*schema, predicate),
                    "timestamp literal for field ts cannot be represented without precision loss");
            }
        }
    }
}

TEST(PredicateValidatorTest, TestValidateTime) {
    std::shared_ptr<arrow::Schema> schema = arrow::schema(arrow::FieldVector({
        arrow::field("t", arrow::time32(arrow::TimeUnit::MILLI)),
        arrow::field("i", arrow::int32()),
    }));
    {
        ASSERT_OK_AND_ASSIGN(
            auto predicate,
            PredicateBuilder::And({
                PredicateBuilder::GreaterOrEqual(/*field_index=*/0, /*field_name=*/"t",
                                                 FieldType::TIME, Literal(FieldType::TIME, 0)),
                PredicateBuilder::LessThan(/*field_index=*/0, /*field_name=*/"t", FieldType::TIME,
                                           Literal(FieldType::TIME, 86399999)),
                PredicateBuilder::IsNotNull(/*field_index=*/0, /*field_name=*/"t", FieldType::TIME),
            }));
        ASSERT_OK(PredicateValidator::ValidatePredicateWithSchema(*schema, predicate));
    }
    for (int32_t value : {-1, 86400000}) {
        auto predicate = PredicateBuilder::Equal(/*field_index=*/0, /*field_name=*/"t",
                                                 FieldType::TIME, Literal(FieldType::TIME, value));
        ASSERT_NOK_WITH_MSG(
            PredicateValidator::ValidatePredicateWithSchema(*schema, predicate),
            "time literal " + std::to_string(value) + " for field t is out of range");
    }
    {
        auto predicate = PredicateBuilder::Equal(/*field_index=*/0, /*field_name=*/"t",
                                                 FieldType::INT, Literal(1));
        ASSERT_NOK_WITH_MSG(PredicateValidator::ValidatePredicateWithSchema(*schema, predicate),
                            "mismatches predicate field type INT");
        predicate = PredicateBuilder::Equal(/*field_index=*/1, /*field_name=*/"i", FieldType::TIME,
                                            Literal(FieldType::TIME, 1));
        ASSERT_NOK_WITH_MSG(PredicateValidator::ValidatePredicateWithSchema(*schema, predicate),
                            "mismatches predicate field type TIME");
    }
    {
        std::shared_ptr<arrow::Schema> seconds_schema = arrow::schema(
            arrow::FieldVector({arrow::field("t", arrow::time32(arrow::TimeUnit::SECOND))}));
        auto predicate = PredicateBuilder::Equal(/*field_index=*/0, /*field_name=*/"t",
                                                 FieldType::TIME, Literal(FieldType::TIME, 1));
        ASSERT_NOK_WITH_MSG(
            PredicateValidator::ValidatePredicateWithSchema(*seconds_schema, predicate),
            "TIME requires time32[ms]");
    }
}

TEST(PredicateValidatorTest, PredicateFieldNamesAllowOnlyConfiguredSystemFields) {
    ASSERT_OK(PredicateValidator::ValidatePredicateFieldNames({"id", "name"}, {}));
    arrow::FieldVector allowed_fields = {SpecialFields::RowId().ArrowField(),
                                         SpecialFields::SequenceNumber().ArrowField()};
    ASSERT_OK(PredicateValidator::ValidatePredicateFieldNames({"id", "_ROW_ID", "_SEQUENCE_NUMBER"},
                                                              allowed_fields));
    for (const auto& field : allowed_fields) {
        ASSERT_OK(PredicateValidator::ValidatePredicateFieldNames({"id", field->name()}, {field}));
        ASSERT_NOK_WITH_MSG(
            PredicateValidator::ValidatePredicateFieldNames({field->name()}, {}),
            fmt::format("Predicate on system field '{}' are not supported", field->name()));
        ASSERT_NOK_WITH_MSG(PredicateValidator::ValidatePredicateFieldNames(
                                {"_ROW_ID", "_SEQUENCE_NUMBER"}, {field}),
                            "Predicate on system field");
    }
}

TEST(PredicateValidatorTest, PredicateFieldNamesRejectOtherSystemFields) {
    arrow::FieldVector allowed_fields = {SpecialFields::RowId().ArrowField(),
                                         SpecialFields::SequenceNumber().ArrowField()};
    for (const auto& field_name :
         {"_VALUE_KIND", "rowkind", "_INDEX_SCORE", "_text_INDEX_SCORE", "_KEY_id"}) {
        ASSERT_NOK_WITH_MSG(
            PredicateValidator::ValidatePredicateFieldNames({field_name}, allowed_fields),
            fmt::format("Predicate on system field '{}' are not supported", field_name));
    }
}

}  // namespace paimon::test
