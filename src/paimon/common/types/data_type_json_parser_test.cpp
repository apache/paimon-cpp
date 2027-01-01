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

#include "paimon/common/types/data_type_json_parser.h"

#include <tuple>
#include <utility>
#include <vector>

#include "fmt/format.h"
#include "gtest/gtest.h"
#include "paimon/common/data/variant/variant_type_utils.h"
#include "paimon/common/types/data_field.h"
#include "paimon/common/types/data_type.h"
#include "paimon/common/utils/checked_cast.h"
#include "paimon/common/utils/date_time_utils.h"
#include "paimon/status.h"
#include "paimon/testing/utils/testharness.h"
#include "rapidjson/allocators.h"
#include "rapidjson/document.h"
#include "rapidjson/rapidjson.h"

namespace paimon::test {

namespace {

void CheckFieldId(const std::shared_ptr<arrow::Field>& field, int32_t expected_id) {
    ASSERT_OK_AND_ASSIGN(DataField data_field, DataField::ConvertArrowFieldToDataField(field));
    ASSERT_EQ(data_field.Id(), expected_id);
}

}  // namespace

TEST(DataTypeJsonParserTest, ParseTypeArrayTypeSuccess) {
    const std::string name = "array_field";
    const char* json = R"({
        "type": "ARRAY",
        "element": "INT"
    })";
    rapidjson::Document doc;
    doc.Parse(json);

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::Field> field,
                         DataTypeJsonParser::ParseType(name, doc));
    ASSERT_NE(field, nullptr);
}

TEST(DataTypeJsonParserTest, ParseVectorTypeSuccess) {
    const char* json = R"({
        "type": "VECTOR NOT NULL",
        "element": "FLOAT",
        "length": 3
    })";
    rapidjson::Document doc;
    doc.Parse(json);

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::Field> field,
                         DataTypeJsonParser::ParseType("embedding", doc));
    ASSERT_FALSE(field->nullable());
    ASSERT_EQ(field->type()->id(), arrow::Type::FIXED_SIZE_LIST);
    auto vector_type = checked_pointer_cast<arrow::FixedSizeListType>(field->type());
    ASSERT_EQ(vector_type->list_size(), 3);
    ASSERT_TRUE(vector_type->value_type()->Equals(arrow::float32()));

    rapidjson::Document sql_doc;
    rapidjson::Value sql_value("VECTOR<BIGINT NOT NULL, 5>", sql_doc.GetAllocator());
    ASSERT_OK_AND_ASSIGN(field, DataTypeJsonParser::ParseType("embedding", sql_value));
    vector_type = checked_pointer_cast<arrow::FixedSizeListType>(field->type());
    ASSERT_TRUE(field->nullable());
    ASSERT_EQ(vector_type->list_size(), 5);
    ASSERT_FALSE(vector_type->value_field()->nullable());
    ASSERT_TRUE(vector_type->value_type()->Equals(arrow::int64()));
}

TEST(DataTypeJsonParserTest, ParseVectorTypeFailure) {
    for (const char* json : {
             R"({"type":"VECTOR","element":"FLOAT","length":0})",
             R"({"type":"VECTOR","element":"STRING","length":3})",
             R"({"type":"VECTOR","element":"FLOAT"})",
             R"({"type":"VECTOR","element":"FLOAT","length":"3"})",
         }) {
        rapidjson::Document doc;
        doc.Parse(json);
        ASSERT_NOK(DataTypeJsonParser::ParseType("embedding", doc));
    }

    rapidjson::Document sql_doc;
    rapidjson::Value sql_value("VECTOR<STRING, 3>", sql_doc.GetAllocator());
    ASSERT_NOK_WITH_MSG(DataTypeJsonParser::ParseType("embedding", sql_value),
                        "Invalid element type for vector");
    sql_value.SetString("VECTOR<DOUBLE, 3>", sql_doc.GetAllocator());
    ASSERT_OK(DataTypeJsonParser::ParseType("embedding", sql_value));
    sql_value.SetString("VECTOR<FLOAT, 999999999999999999999999>", sql_doc.GetAllocator());
    ASSERT_NOK_WITH_MSG(DataTypeJsonParser::ParseType("embedding", sql_value),
                        "Vector length must be between 1 and 2147483647");
}

TEST(DataTypeJsonParserTest, ParseTypeMapTypeSuccess) {
    const std::string name = "map_field";
    const char* json = R"({
        "type": "MAP",
        "key": "STRING",
        "value": "INT"
    })";
    rapidjson::Document doc;
    doc.Parse(json);

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::Field> field,
                         DataTypeJsonParser::ParseType(name, doc));
    ASSERT_NE(field, nullptr);
    auto map_type = checked_pointer_cast<arrow::MapType>(field->type());
    ASSERT_FALSE(map_type->key_field()->nullable());
}

TEST(DataTypeJsonParserTest, ParseTypeComplexNullability) {
    const std::vector<std::pair<const char*, bool>> cases = {
        {R"({"type":"MAP<TINYINT NOT NULL, SMALLINT>","key":"TINYINT NOT NULL","value":"SMALLINT","nullable":true})",
         true},
        {R"({"type":"MAP<STRING NOT NULL, INT>","key":"STRING NOT NULL","value":"INT"})", true},
        {R"({"type":"MAP<STRING NOT NULL, INT> NOT NULL","key":"STRING NOT NULL","value":"INT"})",
         false},
        {R"({"type":"MAP<STRING NOT NULL, ARRAY<INT NOT NULL>>","key":"STRING NOT NULL","value":{"type":"ARRAY","element":"INT NOT NULL"}})",
         true},
        {R"({"type":"MAP<STRING NOT NULL, INT>","key":"STRING NOT NULL","value":"INT","nullable":false})",
         false},
        {R"({"type":"ARRAY<INT> NOT NULL","element":"INT"})", false},
        {R"({"type":"MAP<STRING, INT> NOT NULL","key":"STRING","value":"INT","nullable":true})",
         true},
    };
    for (const auto& [json, expected_nullable] : cases) {
        SCOPED_TRACE(json);
        rapidjson::Document doc;
        doc.Parse(json);
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::Field> field,
                             DataTypeJsonParser::ParseType("f", doc));
        EXPECT_EQ(field->nullable(), expected_nullable);
    }
}

TEST(DataTypeJsonParserTest, ParseTypeRowTypeSuccess) {
    const std::string name = "row_field";
    const char* json = R"({
      "type" : "ROW",
      "fields" : [ {
        "id" : 1,
        "name" : "sub1",
        "type" : "DATE"
      }, {
        "id" : 4,
        "name" : "sub4",
        "type" : "BYTES"
      }, {
        "id" : 7,
        "name" : "sub7",
        "type" : {
          "type" : "ROW",
          "fields" : [ { "id" : 9, "name" : "nested", "type" : "INT" } ]
        }
      }]})";
    rapidjson::Document doc;
    doc.Parse(json);

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::Field> field,
                         DataTypeJsonParser::ParseType(name, doc));
    ASSERT_NE(field, nullptr);
    ASSERT_EQ(field->type()->num_fields(), 3);
    ASSERT_NO_FATAL_FAILURE(CheckFieldId(field->type()->field(0), 1));
    ASSERT_NO_FATAL_FAILURE(CheckFieldId(field->type()->field(1), 4));
    ASSERT_NO_FATAL_FAILURE(CheckFieldId(field->type()->field(2), 7));
    ASSERT_NO_FATAL_FAILURE(CheckFieldId(field->type()->field(2)->type()->field(0), 9));
}

TEST(DataTypeJsonParserTest, ParseTypeRowTypeGeneratesMissingFieldIds) {
    const char* json = R"({
      "type" : "ROW",
      "fields" : [ {
        "name" : "payload",
        "type" : {
          "type" : "ROW",
          "fields" : [ {
            "name" : "age",
            "type" : "INT"
          }, {
            "name" : "profile",
            "type" : {
              "type" : "ROW",
              "fields" : [ { "name" : "city", "type" : "STRING" } ]
            }
          } ]
        }
      }, {
        "name" : "tags",
        "type" : {
          "type" : "ARRAY",
          "element" : {
            "type" : "ROW",
            "fields" : [ { "name" : "tag", "type" : "STRING" } ]
          }
        }
      }, {
        "name" : "props",
        "type" : {
          "type" : "MAP",
          "key" : {
            "type" : "ROW",
            "fields" : [ { "name" : "code", "type" : "STRING" } ]
          },
          "value" : {
            "type" : "ROW",
            "fields" : [ { "name" : "weight", "type" : "DOUBLE" } ]
          }
        }
      } ]})";
    rapidjson::Document doc;
    doc.Parse(json);

    for (int32_t attempt = 0; attempt < 2; ++attempt) {
        SCOPED_TRACE(attempt);
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::Field> field,
                             DataTypeJsonParser::ParseType("row_field", doc));
        const std::shared_ptr<arrow::DataType>& row = field->type();
        ASSERT_EQ(row->num_fields(), 3);
        ASSERT_NO_FATAL_FAILURE(CheckFieldId(row->field(0), 0));
        const std::shared_ptr<arrow::DataType>& payload = row->field(0)->type();
        ASSERT_EQ(payload->num_fields(), 2);
        ASSERT_NO_FATAL_FAILURE(CheckFieldId(payload->field(0), 1));
        ASSERT_NO_FATAL_FAILURE(CheckFieldId(payload->field(1), 2));
        ASSERT_NO_FATAL_FAILURE(CheckFieldId(payload->field(1)->type()->field(0), 3));
        ASSERT_NO_FATAL_FAILURE(CheckFieldId(row->field(1), 4));
        const std::shared_ptr<arrow::DataType>& element = row->field(1)->type()->field(0)->type();
        ASSERT_NO_FATAL_FAILURE(CheckFieldId(element->field(0), 5));
        ASSERT_NO_FATAL_FAILURE(CheckFieldId(row->field(2), 6));
        const std::shared_ptr<arrow::DataType>& entries = row->field(2)->type()->field(0)->type();
        const std::shared_ptr<arrow::DataType>& map_key = entries->field(0)->type();
        ASSERT_NO_FATAL_FAILURE(CheckFieldId(map_key->field(0), 7));
        const std::shared_ptr<arrow::DataType>& map_value = entries->field(1)->type();
        ASSERT_NO_FATAL_FAILURE(CheckFieldId(map_value->field(0), 8));
    }
}

TEST(DataTypeJsonParserTest, ParseTypeRejectsEmbeddedNul) {
    for (const char* json :
         {R"("INT\u0000suffix")", R"({"type": "ARRAY\u0000suffix", "element": "INT"})",
          R"({"type": "ARRAY", "element": "STRING\u0000suffix"})"}) {
        rapidjson::Document doc;
        doc.Parse(json);
        ASSERT_FALSE(doc.HasParseError());
        ASSERT_NOK(DataTypeJsonParser::ParseType("field", doc));
    }
}

TEST(DataTypeJsonParserTest, ParseTypeComplexTypeFailure) {
    const std::vector<std::pair<const char*, const char*>> test_cases = {
        {R"({"type":123})", "complex data type must have a string type"},
        {R"({"element":"INT"})", "complex data type must have a string type"},
        {R"({"type":"ROW"})", "row data type must have fields"},
        {R"({"type":"ROW","fields":{}})", "row data type must have fields"},
        {R"({"type":"ROW","fields":[null]})", "data field must be an object"},
        {R"({"type":"ROW","fields":[{"name":"a","type":"INT"},
                                    {"id":1,"name":"b","type":"INT"}]})",
         "Partial field id is not allowed."},
        {R"({"type":"ROW","fields":[{"id":0,"name":"a","type":"INT"},
                                    {"name":"b","type":"INT"}]})",
         "Partial field id is not allowed."},
        {R"({"type":"ROW","fields":[{"id":0,"name":"a","type":{
               "type":"ROW","fields":[{"name":"b","type":"INT"}]}}]})",
         "Partial field id is not allowed."},
        {R"({"type":"ROW","fields":[{"name":"a","type":{
               "type":"ROW","fields":[{"id":1,"name":"b","type":"INT"}]}}]})",
         "Partial field id is not allowed."},
        {R"({"type":"ROW","fields":[{"name":"a","type":{"type":"ARRAY",
               "element":{"type":"ROW","fields":[{"id":1,"name":"b","type":"INT"}]}}}]})",
         "Partial field id is not allowed."},
        {R"({"type":"MAP",
               "key":{"type":"ROW","fields":[{"id":0,"name":"a","type":"INT"}]},
               "value":{"type":"ROW","fields":[{"name":"b","type":"INT"}]}})",
         "Partial field id is not allowed."},
        {R"({"type":"MAP",
               "key":{"type":"ROW","fields":[{"name":"a","type":"INT"}]},
               "value":{"type":"ROW","fields":[{"id":1,"name":"b","type":"INT"}]}})",
         "Partial field id is not allowed."},
    };
    for (const auto& [json, error_msg] : test_cases) {
        SCOPED_TRACE(json);
        rapidjson::Document doc;
        doc.Parse(json);
        ASSERT_NOK_WITH_MSG(DataTypeJsonParser::ParseType("row_field", doc), error_msg);
    }
}

TEST(DataTypeJsonParserTest, ParseTypeAtomicTypeSuccess) {
    // List of atomic types and their expected Arrow types
    auto timezone = DateTimeUtils::GetLocalTimezoneName();
    std::vector<std::pair<std::string, std::shared_ptr<arrow::DataType>>> test_cases = {
        {"BOOLEAN", arrow::boolean()},
        {"TINYINT", arrow::int8()},
        {"SMALLINT", arrow::int16()},
        {"INT", arrow::int32()},
        {"INTEGER", arrow::int32()},
        {"BIGINT", arrow::int64()},
        {"FLOAT", arrow::float32()},
        {"DOUBLE", arrow::float64()},
        {"DOUBLE PRECISION", arrow::float64()},
        {"DEC", arrow::decimal128(10, 0)},
        {"DEC(10)", arrow::decimal128(10, 0)},
        {"DEC(10, 3)", arrow::decimal128(10, 3)},
        {"DECIMAL", arrow::decimal128(10, 0)},
        {"DECIMAL(10)", arrow::decimal128(10, 0)},
        {"DECIMAL(10, 3)", arrow::decimal128(10, 3)},
        {"NUMERIC", arrow::decimal128(10, 0)},
        {"NUMERIC(10)", arrow::decimal128(10, 0)},
        {"NUMERIC(10, 3)", arrow::decimal128(10, 3)},
        {"DECIMAL(1, 0)", arrow::decimal128(1, 0)},
        {"DECIMAL(38, 38)", arrow::decimal128(38, 38)},
        {"TIMESTAMP(0)", arrow::timestamp(arrow::TimeUnit::SECOND)},
        {"TIMESTAMP(3)", arrow::timestamp(arrow::TimeUnit::MILLI)},
        {"TIMESTAMP(6)", arrow::timestamp(arrow::TimeUnit::MICRO)},
        {"TIMESTAMP(9)", arrow::timestamp(arrow::TimeUnit::NANO)},
        {"TIMESTAMP(9) WITHOUT TIME ZONE", arrow::timestamp(arrow::TimeUnit::NANO)},
        {"TIMESTAMP(9) WITH", arrow::timestamp(arrow::TimeUnit::NANO)},
        {"TIMESTAMP(9) WITH LOCAL TIME ZONE", arrow::timestamp(arrow::TimeUnit::NANO, timezone)},
        {"TIMESTAMP_LTZ(9)", arrow::timestamp(arrow::TimeUnit::NANO, timezone)},
        {"BYTES", arrow::binary()},
        {"STRING", arrow::utf8()},
        {"CHAR", arrow::utf8()},
        {"CHAR(10)", arrow::utf8()},
        {"VARCHAR", arrow::utf8()},
        {"VARCHAR(10)", arrow::utf8()},
        {"BINARY", arrow::binary()},
        {"BINARY(10)", arrow::binary()},
        {"VARBINARY", arrow::binary()},
        {"VARBINARY(10)", arrow::binary()},
        {"CHAR(1)", arrow::utf8()},
        {"VARCHAR(2147483647)", arrow::utf8()},
    };

    for (const auto& test_case : test_cases) {
        const std::string& type_str = test_case.first;

        rapidjson::Document doc;
        rapidjson::Value value(type_str.data(), doc.GetAllocator());

        // Parse type and verify the result
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::Field> field,
                             DataTypeJsonParser::ParseType("field_name", value));
        ASSERT_TRUE(field->type()->Equals(test_case.second));
    }

    // VARIANT parses to a variant-marked struct<value, metadata> field.
    for (const char* variant_str : {"VARIANT", "VARIANT NOT NULL"}) {
        rapidjson::Document doc;
        rapidjson::Value value(variant_str, doc.GetAllocator());
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::Field> field,
                             DataTypeJsonParser::ParseType("variant_field", value));
        ASSERT_TRUE(VariantTypeUtils::IsVariantField(field));
        ASSERT_EQ(field->nullable(), std::string(variant_str) == "VARIANT");
        ASSERT_TRUE(field->type()->Equals(VariantTypeUtils::UnshreddedStructType()));
    }

    // Invalid case
    {
        rapidjson::Document invalid_doc;
        rapidjson::Value value("VARCHAR(test)", invalid_doc.GetAllocator());
        ASSERT_NOK(DataTypeJsonParser::ParseType("field_name", value));
    }
    for (const char* invalid_type : {"VARCHAR(0)", "VARBINARY(0)", "VARCHAR(2147483648)"}) {
        rapidjson::Document invalid_doc;
        rapidjson::Value value(invalid_type, invalid_doc.GetAllocator());
        ASSERT_NOK_WITH_MSG(DataTypeJsonParser::ParseType("field_name", value),
                            "length must be between 1 and 2147483647");
    }
    for (const char* invalid_type : {"DECIMAL(0)", "DECIMAL(39)", "NUMERIC(100, 2)"}) {
        rapidjson::Document invalid_doc;
        rapidjson::Value value(invalid_type, invalid_doc.GetAllocator());
        ASSERT_NOK_WITH_MSG(DataTypeJsonParser::ParseType("field_name", value),
                            "Decimal precision out of range");
    }
    for (const char* invalid_type : {"DECIMAL(10, 11)", "DECIMAL(38, 39)"}) {
        rapidjson::Document invalid_doc;
        rapidjson::Value value(invalid_type, invalid_doc.GetAllocator());
        ASSERT_NOK_WITH_MSG(DataTypeJsonParser::ParseType("field_name", value),
                            "Decimal scale must be between 0 and the precision");
    }
    {
        rapidjson::Document invalid_doc;
        rapidjson::Value value("TIMESTAMP(4)", invalid_doc.GetAllocator());
        ASSERT_NOK_WITH_MSG(DataTypeJsonParser::ParseType("field_name", value),
                            "only support precision 0/3/6/9 in timestamp type");
    }
    {
        rapidjson::Document invalid_doc;
        rapidjson::Value value("TIMESTAMP(8) WITH LOCAL TIME ZONE", invalid_doc.GetAllocator());
        ASSERT_NOK_WITH_MSG(DataTypeJsonParser::ParseType("field_name", value),
                            "only support precision 0/3/6/9 in timestamp type");
    }
}

TEST(DataTypeJsonParserTest, ParseTimeType) {
    std::vector<std::string> types = {"TIME", "TIME WITHOUT TIME ZONE"};
    for (int32_t precision = 0; precision <= 9; ++precision) {
        types.push_back(fmt::format("TIME({})", precision));
        types.push_back(fmt::format("TIME({}) WITHOUT TIME ZONE", precision));
    }
    for (const auto& type : types) {
        for (bool nullable : {true, false}) {
            std::string type_str = nullable ? type : type + " NOT NULL";
            SCOPED_TRACE(type_str);
            rapidjson::Document doc;
            rapidjson::Value value(type_str.data(), doc.GetAllocator());
            ASSERT_OK_AND_ASSIGN(auto field, DataTypeJsonParser::ParseType("time", value));
            ASSERT_TRUE(field->type()->Equals(arrow::time32(arrow::TimeUnit::MILLI)));
            ASSERT_EQ(field->nullable(), nullable);
            auto logical_type = DataType::Create(field->type(), nullable, field->metadata());
            ASSERT_OK_AND_ASSIGN(auto serialized, logical_type->ToJsonString());
            int32_t precision = type.find('(') == std::string::npos ? 0 : type[5] - '0';
            ASSERT_EQ(serialized,
                      fmt::format("\"TIME({}){}\"", precision, nullable ? "" : " NOT NULL"));
        }
    }
    for (const char* type : {"TIME(-1)", "TIME(10)", "TIME(2147483648)", "TIME()", "TIME(3, 0)",
                             "TIME WITH TIME ZONE", "TIME(3) WITHOUT TIME"}) {
        SCOPED_TRACE(type);
        rapidjson::Document doc;
        rapidjson::Value value(type, doc.GetAllocator());
        ASSERT_NOK(DataTypeJsonParser::ParseType("time", value));
    }
}

TEST(DataTypeJsonParserTest, TokenizeEdgeCases) {
    auto timezone = DateTimeUtils::GetLocalTimezoneName();
    using ValidCase = std::tuple<std::string, std::shared_ptr<arrow::DataType>, bool>;
    const std::vector<ValidCase> valid_cases = {
        {"  bigint\t not   null  ", arrow::int64(), false},
        {"decimal ( 18 , 4 ) not null", arrow::decimal128(18, 4), false},
        {"  varchar ( 128 ) null ", arrow::utf8(), true},
        {"timestamp ( 6 ) with local time zone", arrow::timestamp(arrow::TimeUnit::MICRO, timezone),
         true},
        {"vector < float not null , 8 > not null",
         arrow::fixed_size_list(arrow::field("item", arrow::float32(), false), 8), false},
    };
    for (const auto& [type_str, expected_type, expected_nullable] : valid_cases) {
        SCOPED_TRACE(type_str);
        rapidjson::Document doc;
        rapidjson::Value value(type_str.data(), doc.GetAllocator());
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::Field> field,
                             DataTypeJsonParser::ParseType("f", value));
        ASSERT_TRUE(field->type()->Equals(expected_type));
        ASSERT_EQ(field->nullable(), expected_nullable);
    }

    // Exercise ConsumeEscaped (single-quoted strings & backtick identifiers), ConsumeIdentifier,
    // and delimiter tokens while verifying exact status code and full token values in errors.
    const std::vector<std::pair<const char*, const char*>> error_cases = {
        {"INT 'hello '' world'", "Unexpected token: hello ' world"},
        {"INT ''", "Unexpected token: "},
        {"INT 'unterminated", "Unexpected token: unterminated"},
        {"INT 'abc'''", "Unexpected token: abc'"},
        {"INT 'abc''", "Unexpected token: abc'"},
        {R"(INT 'abc\')", R"(Unexpected token: abc\)"},
        {R"(INT 'abc\)", R"(Unexpected token: abc\)"},
        {"INT '\xc3\xa9''\xe4\xb8\xad'", "Unexpected token: \xc3\xa9'\xe4\xb8\xad"},
        {"INT `my``ident`", "Unexpected token: my`ident"},
        {"INT ``", "Unexpected token: "},
        {"INT `unterminated", "Unexpected token: unterminated"},
        {"INT `abc```", "Unexpected token: abc`"},
        {"INT `abc``", "Unexpected token: abc`"},
        {"INT custom_ident", "Unexpected token: custom_ident"},
        {"INT \xc3\xa9_ident", "Unexpected token: \xc3\xa9_ident"},
        {"INT .", "Unexpected token: 46"},
        {"DECIMAL(10, 2) )", "Unexpected token: 41"},
    };
    for (const auto& [type_str, expected_msg] : error_cases) {
        SCOPED_TRACE(type_str);
        rapidjson::Document doc;
        rapidjson::Value value(type_str, doc.GetAllocator());
        Result<std::shared_ptr<arrow::Field>> result = DataTypeJsonParser::ParseType("f", value);
        ASSERT_TRUE(result.status().IsInvalid()) << result.status().ToString();
        ASSERT_EQ(result.status().message(), expected_msg);
    }
}

}  // namespace paimon::test
