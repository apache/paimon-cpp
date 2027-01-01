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

#include "paimon/core/index/pk/primary_key_index_definitions.h"

#include <map>
#include <memory>
#include <string>
#include <vector>

#include "arrow/api.h"
#include "gtest/gtest.h"
#include "paimon/common/types/data_field.h"
#include "paimon/core/index/pk/primary_key_index_definition.h"
#include "paimon/core/schema/table_schema.h"
#include "paimon/defs.h"
#include "paimon/result.h"
#include "paimon/testing/utils/testharness.h"

namespace paimon::test {
namespace {
/// Builds a primary-key table schema with fields id BIGINT (pk), price DOUBLE, age INT,
/// status STRING, emb FLOAT and title STRING, merging the given options over a fixed bucket option.
Result<std::unique_ptr<TableSchema>> MakeSchema(std::map<std::string, std::string> options) {
    std::vector<DataField> fields = {
        DataField(0, arrow::field("id", arrow::int64(), /*nullable=*/false)),
        DataField(1, arrow::field("price", arrow::float64())),
        DataField(2, arrow::field("age", arrow::int32())),
        DataField(3, arrow::field("status", arrow::utf8())),
        DataField(4, arrow::field("emb", arrow::float32())),
        DataField(5, arrow::field("title", arrow::utf8()))};
    options.emplace(Options::BUCKET, "1");
    return TableSchema::Create(/*schema_id=*/0, DataField::ConvertDataFieldsToArrowSchema(fields),
                               /*partition_keys=*/{}, /*primary_keys=*/{"id"}, options);
}
}  // namespace

TEST(PrimaryKeyIndexDefinitionsTest, NoIndexOptionsYieldsEmptyDefinitions) {
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<TableSchema> schema, MakeSchema({}));
    ASSERT_OK_AND_ASSIGN(PrimaryKeyIndexDefinitions definitions,
                         PrimaryKeyIndexDefinitions::Create(*schema));
    ASSERT_TRUE(definitions.Definitions().empty());
    ASSERT_TRUE(definitions.ScalarDefinitions().empty());
}

TEST(PrimaryKeyIndexDefinitionsTest, ResolvesBTreeDefinitions) {
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<TableSchema> schema,
                         MakeSchema({{Options::PK_BTREE_INDEX_COLUMNS, "price,age"}}));
    ASSERT_OK_AND_ASSIGN(PrimaryKeyIndexDefinitions definitions,
                         PrimaryKeyIndexDefinitions::Create(*schema));
    ASSERT_EQ(2, definitions.Definitions().size());
    const PrimaryKeyIndexDefinition& price = definitions.Definitions()[0];
    ASSERT_EQ("price", price.Column());
    ASSERT_EQ(1, price.FieldId());
    ASSERT_EQ("btree", price.IndexType());
    ASSERT_EQ(PrimaryKeyIndexDefinition::Family::BTREE, price.GetFamily());
    const PrimaryKeyIndexDefinition& age = definitions.Definitions()[1];
    ASSERT_EQ("age", age.Column());
    ASSERT_EQ(2, age.FieldId());
    ASSERT_EQ("btree", age.IndexType());
    ASSERT_EQ(PrimaryKeyIndexDefinition::Family::BTREE, age.GetFamily());
    ASSERT_EQ(2, definitions.ScalarDefinitions().size());
}

TEST(PrimaryKeyIndexDefinitionsTest, ResolvesBitmapDefinition) {
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<TableSchema> schema,
                         MakeSchema({{Options::PK_BITMAP_INDEX_COLUMNS, "status"}}));
    ASSERT_OK_AND_ASSIGN(PrimaryKeyIndexDefinitions definitions,
                         PrimaryKeyIndexDefinitions::Create(*schema));
    ASSERT_EQ(1, definitions.Definitions().size());
    const PrimaryKeyIndexDefinition& status = definitions.Definitions()[0];
    ASSERT_EQ("status", status.Column());
    ASSERT_EQ(3, status.FieldId());
    ASSERT_EQ("bitmap", status.IndexType());
    ASSERT_EQ(PrimaryKeyIndexDefinition::Family::BITMAP, status.GetFamily());
    ASSERT_EQ(1, definitions.ScalarDefinitions().size());
}

TEST(PrimaryKeyIndexDefinitionsTest, IgnoresColumnAbsentFromSchema) {
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<TableSchema> schema,
                         MakeSchema({{Options::PK_BTREE_INDEX_COLUMNS, "not_in_schema"}}));
    ASSERT_OK_AND_ASSIGN(PrimaryKeyIndexDefinitions definitions,
                         PrimaryKeyIndexDefinitions::Create(*schema));
    ASSERT_TRUE(definitions.Definitions().empty());
}

TEST(PrimaryKeyIndexDefinitionsTest, CoercesScalarJsonOptionValuesLikeJava) {
    // Java's parseJsonMap(..., String.class) accepts scalar JSON values and coerces them
    // to text, so numeric or boolean values written by a Java engine must stay readable.
    std::map<std::string, std::string> options = {
        {Options::PK_BTREE_INDEX_COLUMNS, "price"},
        {"fields.price.pk-btree.index.options",
         R"({"compression-level":3,"cache-enabled":true,"block-size":"64 kb"})"}};
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<TableSchema> schema, MakeSchema(options));
    ASSERT_OK_AND_ASSIGN(PrimaryKeyIndexDefinitions definitions,
                         PrimaryKeyIndexDefinitions::Create(*schema));
    const std::map<std::string, std::string>& resolved = definitions.Definitions()[0].Options();
    ASSERT_EQ("3", resolved.at("btree-index.compression-level"));
    ASSERT_EQ("true", resolved.at("btree-index.cache-enabled"));
    ASSERT_EQ("64 kb", resolved.at("btree-index.block-size"));

    // Null and nested values are rejected like in Java.
    std::map<std::string, std::string> null_options = {
        {Options::PK_BTREE_INDEX_COLUMNS, "price"},
        {"fields.price.pk-btree.index.options", R"({"block-size":null})"}};
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<TableSchema> null_schema, MakeSchema(null_options));
    ASSERT_NOK(PrimaryKeyIndexDefinitions::Create(*null_schema));
    std::map<std::string, std::string> nested_options = {
        {Options::PK_BTREE_INDEX_COLUMNS, "price"},
        {"fields.price.pk-btree.index.options", R"({"block-size":{"v":"64 kb"}})"}};
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<TableSchema> nested_schema, MakeSchema(nested_options));
    ASSERT_NOK(PrimaryKeyIndexDefinitions::Create(*nested_schema));
}

TEST(PrimaryKeyIndexDefinitionsTest, QualifiesFieldScopedJsonOptions) {
    std::map<std::string, std::string> options = {
        {Options::PK_BTREE_INDEX_COLUMNS, "price"},
        {"sorted-index.records-per-range", "4096"},
        {"fields.price.pk-btree.index.options",
         R"({"block-size":"64 kb","btree-index.cache-size":"32 mb","fields.foo.x":"y"})"}};
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<TableSchema> schema, MakeSchema(options));
    ASSERT_OK_AND_ASSIGN(PrimaryKeyIndexDefinitions definitions,
                         PrimaryKeyIndexDefinitions::Create(*schema));
    ASSERT_EQ(1, definitions.Definitions().size());
    const std::map<std::string, std::string>& resolved = definitions.Definitions()[0].Options();
    // Unqualified keys are prefixed with the algorithm prefix, qualified keys are kept as-is.
    ASSERT_EQ(1, resolved.count("btree-index.block-size"));
    ASSERT_EQ("64 kb", resolved.at("btree-index.block-size"));
    ASSERT_EQ(1, resolved.count("btree-index.cache-size"));
    ASSERT_EQ("32 mb", resolved.at("btree-index.cache-size"));
    ASSERT_EQ(1, resolved.count("fields.foo.x"));
    ASSERT_EQ("y", resolved.at("fields.foo.x"));
    // The per-range knob never leaks into the definition, other table options are retained.
    ASSERT_EQ(0, resolved.count("sorted-index.records-per-range"));
    ASSERT_EQ(1, resolved.count(Options::BUCKET));
    ASSERT_EQ("1", resolved.at(Options::BUCKET));
}

TEST(PrimaryKeyIndexDefinitionsTest, RejectsConflictingJsonOptionValue) {
    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<TableSchema> schema,
        MakeSchema({{Options::PK_BTREE_INDEX_COLUMNS, "price"},
                    {"btree-index.block-size", "128 kb"},
                    {"fields.price.pk-btree.index.options", R"({"block-size":"64 kb"})"}}));
    ASSERT_NOK(PrimaryKeyIndexDefinitions::Create(*schema));
}

TEST(PrimaryKeyIndexDefinitionsTest, RejectsMalformedJsonOptions) {
    {
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<TableSchema> schema,
                             MakeSchema({{Options::PK_BTREE_INDEX_COLUMNS, "price"},
                                         {"fields.price.pk-btree.index.options", "not-json"}}));
        ASSERT_NOK(PrimaryKeyIndexDefinitions::Create(*schema));
    }
    {
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<TableSchema> schema,
                             MakeSchema({{Options::PK_BTREE_INDEX_COLUMNS, "price"},
                                         {"fields.price.pk-btree.index.options", R"({"":"v"})"}}));
        ASSERT_NOK(PrimaryKeyIndexDefinitions::Create(*schema));
    }
}

TEST(PrimaryKeyIndexDefinitionsTest, RejectsDuplicateColumnWithinFamily) {
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<TableSchema> schema,
                         MakeSchema({{Options::PK_BTREE_INDEX_COLUMNS, "price,price"}}));
    ASSERT_NOK_WITH_MSG(PrimaryKeyIndexDefinitions::Create(*schema),
                        "pk-btree.index.columns contains duplicate column 'price'.");
}

TEST(PrimaryKeyIndexDefinitionsTest, RejectsColumnSharedAcrossFamilies) {
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<TableSchema> schema,
                         MakeSchema({{Options::PK_BTREE_INDEX_COLUMNS, "price"},
                                     {Options::PK_BITMAP_INDEX_COLUMNS, "price"}}));
    ASSERT_NOK_WITH_MSG(PrimaryKeyIndexDefinitions::Create(*schema),
                        "Column 'price' can own at most one primary-key index.");
}

TEST(PrimaryKeyIndexDefinitionsTest, ResolvesNonScalarFamiliesAndExcludesThemFromScalar) {
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<TableSchema> schema,
                         MakeSchema({{Options::PK_BTREE_INDEX_COLUMNS, "price"},
                                     {Options::PK_VECTOR_INDEX_COLUMNS, "emb"},
                                     {"fields.emb.pk-vector.index.type", "ivf-flat"},
                                     {Options::PK_FULL_TEXT_INDEX_COLUMNS, "status"}}));
    ASSERT_OK_AND_ASSIGN(PrimaryKeyIndexDefinitions definitions,
                         PrimaryKeyIndexDefinitions::Create(*schema));
    ASSERT_EQ(3, definitions.Definitions().size());
    const PrimaryKeyIndexDefinition& full_text = definitions.Definitions()[1];
    ASSERT_EQ("status", full_text.Column());
    ASSERT_EQ("full-text", full_text.IndexType());
    ASSERT_EQ(PrimaryKeyIndexDefinition::Family::FULL_TEXT, full_text.GetFamily());
    const PrimaryKeyIndexDefinition& embedding = definitions.Definitions()[2];
    ASSERT_EQ("emb", embedding.Column());
    ASSERT_EQ(4, embedding.FieldId());
    ASSERT_EQ("ivf-flat", embedding.IndexType());
    ASSERT_EQ(PrimaryKeyIndexDefinition::Family::VECTOR, embedding.GetFamily());
    std::vector<PrimaryKeyIndexDefinition> scalar_definitions = definitions.ScalarDefinitions();
    ASSERT_EQ(1, scalar_definitions.size());
    ASSERT_EQ("price", scalar_definitions[0].Column());
}

TEST(PrimaryKeyIndexDefinitionsTest, ResolvesFullTextIndexOptions) {
    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<TableSchema> schema,
        MakeSchema(
            {{Options::PK_FULL_TEXT_INDEX_COLUMNS, "status"},
             {"full-text.lower-case", "false"},
             {"full-text.tokenizer", "jieba"},
             {"full-text.threshold", "1.0E-4"},
             {"fields.status.pk-full-text.index.options",
              R"({"tokenizer":"default","tokenizer":"jieba","ngram.min-gram":2,"threshold":0.0001,"large":10000000.0,"big":123456789012345678901,"stop-words":["a","b"],"custom":{"a":1}})"}}));
    ASSERT_OK_AND_ASSIGN(PrimaryKeyIndexDefinitions definitions,
                         PrimaryKeyIndexDefinitions::Create(*schema));
    ASSERT_EQ(1, definitions.Definitions().size());
    const PrimaryKeyIndexDefinition& full_text = definitions.Definitions()[0];
    ASSERT_EQ("status", full_text.Column());
    ASSERT_EQ("full-text", full_text.IndexType());
    ASSERT_EQ(PrimaryKeyIndexDefinition::Family::FULL_TEXT, full_text.GetFamily());
    const std::map<std::string, std::string>& resolved = full_text.Options();
    ASSERT_EQ((std::map<std::string, std::string>{{"full-text.big", "123456789012345678901"},
                                                  {"full-text.custom", R"({"a":1})"},
                                                  {"full-text.large", "1.0E7"},
                                                  {"full-text.lower-case", "false"},
                                                  {"full-text.ngram.min-gram", "2"},
                                                  {"full-text.stop-words", R"(["a","b"])"},
                                                  {"full-text.threshold", "1.0E-4"},
                                                  {"full-text.tokenizer", "jieba"}}),
              resolved);
    ASSERT_EQ(0, resolved.count(Options::BUCKET));
    ASSERT_EQ(0, resolved.count(Options::PK_FULL_TEXT_INDEX_COLUMNS));
    ASSERT_EQ(0, resolved.count("fields.status.pk-full-text.index.options"));

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<TableSchema> blank_options_schema,
                         MakeSchema({{Options::PK_FULL_TEXT_INDEX_COLUMNS, "status"},
                                     {"full-text.tokenizer", "whitespace"},
                                     {"fields.status.pk-full-text.index.options", "   "}}));
    ASSERT_OK_AND_ASSIGN(PrimaryKeyIndexDefinitions blank_definitions,
                         PrimaryKeyIndexDefinitions::Create(*blank_options_schema));
    ASSERT_EQ(1, blank_definitions.Definitions().size());
    ASSERT_EQ((std::map<std::string, std::string>{{"full-text.tokenizer", "whitespace"}}),
              blank_definitions.Definitions()[0].Options());

    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<TableSchema> multi_column_schema,
        MakeSchema({{Options::GLOBAL_INDEX_FULL_TEXT_INDEX_COLUMNS, "status,title"},
                    {"full-text.tokenizer", "default"},
                    {"fields.status.index-options", R"({"tokenizer":"jieba","ngram.min-gram":2})"},
                    {"fields.title.index-options", R"({"lower-case":false})"}}));
    ASSERT_OK_AND_ASSIGN(PrimaryKeyIndexDefinitions multi_column_defs,
                         PrimaryKeyIndexDefinitions::Create(*multi_column_schema));
    ASSERT_EQ(2, multi_column_defs.Definitions().size());
    ASSERT_EQ("status", multi_column_defs.Definitions()[0].Column());
    ASSERT_EQ((std::map<std::string, std::string>{{"full-text.ngram.min-gram", "2"},
                                                  {"full-text.tokenizer", "jieba"}}),
              multi_column_defs.Definitions()[0].Options());
    ASSERT_EQ("title", multi_column_defs.Definitions()[1].Column());
    ASSERT_EQ((std::map<std::string, std::string>{{"full-text.lower-case", "false"},
                                                  {"full-text.tokenizer", "default"}}),
              multi_column_defs.Definitions()[1].Options());
}

TEST(PrimaryKeyIndexDefinitionsTest, ResolvesUnifiedFullTextColumnDeclarationsAndPrecedence) {
    ASSERT_TRUE(PrimaryKeyIndexDefinitions::FullTextIndexColumns({}).empty());
    std::map<std::string, std::string> options = {
        {Options::PK_FULL_TEXT_INDEX_COLUMNS, " status "}};
    ASSERT_EQ(std::vector<std::string>({"status"}),
              PrimaryKeyIndexDefinitions::FullTextIndexColumns(options));

    options[Options::GLOBAL_INDEX_FULL_TEXT_INDEX_COLUMN] = "title";
    ASSERT_EQ(std::vector<std::string>({"title"}),
              PrimaryKeyIndexDefinitions::FullTextIndexColumns(options));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<TableSchema> singular_schema, MakeSchema(options));
    ASSERT_OK_AND_ASSIGN(PrimaryKeyIndexDefinitions singular_defs,
                         PrimaryKeyIndexDefinitions::Create(*singular_schema));
    ASSERT_EQ(1, singular_defs.Definitions().size());
    ASSERT_EQ("title", singular_defs.Definitions()[0].Column());
    ASSERT_EQ(PrimaryKeyIndexDefinition::Family::FULL_TEXT,
              singular_defs.Definitions()[0].GetFamily());

    options[Options::GLOBAL_INDEX_FULL_TEXT_INDEX_COLUMNS] = " status, title ";
    ASSERT_EQ(std::vector<std::string>({"status", "title"}),
              PrimaryKeyIndexDefinitions::FullTextIndexColumns(options));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<TableSchema> plural_schema, MakeSchema(options));
    ASSERT_OK_AND_ASSIGN(PrimaryKeyIndexDefinitions plural_defs,
                         PrimaryKeyIndexDefinitions::Create(*plural_schema));
    ASSERT_EQ(2, plural_defs.Definitions().size());
    ASSERT_EQ("status", plural_defs.Definitions()[0].Column());
    ASSERT_EQ("title", plural_defs.Definitions()[1].Column());

    options[Options::GLOBAL_INDEX_FULL_TEXT_INDEX_COLUMNS] = "";
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<TableSchema> cleared_schema, MakeSchema(options));
    ASSERT_OK_AND_ASSIGN(PrimaryKeyIndexDefinitions cleared_defs,
                         PrimaryKeyIndexDefinitions::Create(*cleared_schema));
    ASSERT_TRUE(cleared_defs.Definitions().empty());
}

TEST(PrimaryKeyIndexDefinitionsTest, ResolvesSharedFullTextFieldOptionsAndTypedArrayEncoding) {
    const std::string shared_options = R"({
        "tokenizer": "standard",
        "tokenizer": "jieba",
        "lower-case": false,
        "threshold": 0.0001,
        "big": 123456789012345678901,
        "stop-words": ["paimon", {"nested": 1}, [1, 2], 0.0001, "lake"],
        "custom-obj": {"a": 1},
        "nul-val": "a\u0000b",
        "fields.other.x": "y",
        "sorted-index.records-per-file": 1000
    })";
    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<TableSchema> schema,
        MakeSchema({{Options::GLOBAL_INDEX_FULL_TEXT_INDEX_COLUMNS, "status"},
                    {"full-text.tokenizer", "default"},
                    {"fields.status.pk-full-text.index.options", "invalid legacy JSON"},
                    {"fields.status.index-options", shared_options}}));
    ASSERT_OK_AND_ASSIGN(PrimaryKeyIndexDefinitions definitions,
                         PrimaryKeyIndexDefinitions::Create(*schema));
    ASSERT_EQ(1, definitions.Definitions().size());
    const std::map<std::string, std::string>& resolved = definitions.Definitions()[0].Options();
    ASSERT_EQ((std::map<std::string, std::string>{{"full-text.big", "123456789012345678901"},
                                                  {"full-text.custom-obj", R"({"a":1})"},
                                                  {"full-text.lower-case", "false"},
                                                  {"full-text.nul-val", std::string("a\0b", 3)},
                                                  {"full-text.stop-words", "paimon;;;1.0E-4;lake"},
                                                  {"full-text.threshold", "1.0E-4"},
                                                  {"full-text.tokenizer", "jieba"}}),
              resolved);

    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<TableSchema> blank_shared_schema,
        MakeSchema({{Options::GLOBAL_INDEX_FULL_TEXT_INDEX_COLUMNS, "status"},
                    {"full-text.tokenizer", "default"},
                    {"fields.status.pk-full-text.index.options", "invalid legacy JSON"},
                    {"fields.status.index-options", "   "}}));
    ASSERT_OK_AND_ASSIGN(PrimaryKeyIndexDefinitions blank_shared_defs,
                         PrimaryKeyIndexDefinitions::Create(*blank_shared_schema));
    ASSERT_EQ(1, blank_shared_defs.Definitions().size());
    ASSERT_EQ((std::map<std::string, std::string>{{"full-text.tokenizer", "default"}}),
              blank_shared_defs.Definitions()[0].Options());

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<TableSchema> empty_array_schema,
                         MakeSchema({{Options::GLOBAL_INDEX_FULL_TEXT_INDEX_COLUMNS, "status"},
                                     {"fields.status.index-options", R"({"stop-words":[]})"}}));
    ASSERT_OK_AND_ASSIGN(PrimaryKeyIndexDefinitions empty_array_defs,
                         PrimaryKeyIndexDefinitions::Create(*empty_array_schema));
    ASSERT_EQ(1, empty_array_defs.Definitions().size());
    ASSERT_EQ((std::map<std::string, std::string>{{"full-text.stop-words", ""}}),
              empty_array_defs.Definitions()[0].Options());
}

TEST(PrimaryKeyIndexDefinitionsTest, RejectsInvalidFullTextJsonOptions) {
    for (const std::string& option_key : {std::string("fields.status.pk-full-text.index.options"),
                                          std::string("fields.status.index-options")}) {
        SCOPED_TRACE(option_key);
        for (const std::string& bad_json :
             {std::string("not-json"), std::string("[]"),
              std::string(R"({"tokenizer":"jieba"})") + std::string("\0trailing", 9)}) {
            ASSERT_OK_AND_ASSIGN(
                std::unique_ptr<TableSchema> schema,
                MakeSchema({{Options::GLOBAL_INDEX_FULL_TEXT_INDEX_COLUMNS, "status"},
                            {option_key, bad_json}}));
            ASSERT_NOK_WITH_MSG(PrimaryKeyIndexDefinitions::Create(*schema),
                                option_key + " must be a JSON object of option key-value pairs.");
        }
        for (const std::string& empty_key_json :
             {std::string(R"({"":"v"})"), std::string(R"({"   ":"v"})")}) {
            ASSERT_OK_AND_ASSIGN(
                std::unique_ptr<TableSchema> schema,
                MakeSchema({{Options::GLOBAL_INDEX_FULL_TEXT_INDEX_COLUMNS, "status"},
                            {option_key, empty_key_json}}));
            ASSERT_NOK_WITH_MSG(PrimaryKeyIndexDefinitions::Create(*schema),
                                option_key + " contains an empty option key.");
        }
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<TableSchema> null_schema,
                             MakeSchema({{Options::GLOBAL_INDEX_FULL_TEXT_INDEX_COLUMNS, "status"},
                                         {option_key, R"({"tokenizer":null})"}}));
        ASSERT_NOK_WITH_MSG(PrimaryKeyIndexDefinitions::Create(*null_schema),
                            option_key + " value for key tokenizer must not be null.");
    }
}

TEST(PrimaryKeyIndexDefinitionsTest, RejectsConflictingLegacyFullTextIndexOptions) {
    {
        ASSERT_OK_AND_ASSIGN(
            std::unique_ptr<TableSchema> schema,
            MakeSchema({{Options::PK_FULL_TEXT_INDEX_COLUMNS, "status"},
                        {"full-text.tokenizer", "default"},
                        {"fields.status.pk-full-text.index.options", R"({"tokenizer":"jieba"})"}}));
        ASSERT_NOK_WITH_MSG(
            PrimaryKeyIndexDefinitions::Create(*schema),
            "fields.status.pk-full-text.index.options defines conflicting values for "
            "full-text.tokenizer.");
    }
    {
        ASSERT_OK_AND_ASSIGN(
            std::unique_ptr<TableSchema> schema,
            MakeSchema({{Options::PK_FULL_TEXT_INDEX_COLUMNS, "status"},
                        {"fields.status.pk-full-text.index.options",
                         R"({"tokenizer":"jieba","full-text.tokenizer":"standard"})"}}));
        ASSERT_NOK_WITH_MSG(
            PrimaryKeyIndexDefinitions::Create(*schema),
            "fields.status.pk-full-text.index.options defines conflicting values for "
            "full-text.tokenizer.");
    }
}

TEST(PrimaryKeyIndexDefinitionsTest, RejectsInvalidFullTextColumnDeclarations) {
    for (const std::string& columns_key :
         {std::string(Options::GLOBAL_INDEX_FULL_TEXT_INDEX_COLUMNS),
          std::string(Options::GLOBAL_INDEX_FULL_TEXT_INDEX_COLUMN),
          std::string(Options::PK_FULL_TEXT_INDEX_COLUMNS)}) {
        SCOPED_TRACE(columns_key);
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<TableSchema> schema,
                             MakeSchema({{columns_key, "status,status"}}));
        ASSERT_NOK_WITH_MSG(PrimaryKeyIndexDefinitions::Create(*schema),
                            columns_key + " contains duplicate column 'status'.");
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<TableSchema> empty_dup_schema,
                             MakeSchema({{columns_key, ","}}));
        ASSERT_NOK_WITH_MSG(PrimaryKeyIndexDefinitions::Create(*empty_dup_schema),
                            columns_key + " contains duplicate column ''.");
    }
    {
        ASSERT_OK_AND_ASSIGN(
            std::unique_ptr<TableSchema> schema,
            MakeSchema({{Options::PK_BTREE_INDEX_COLUMNS, "status"},
                        {Options::GLOBAL_INDEX_FULL_TEXT_INDEX_COLUMNS, "status"}}));
        ASSERT_NOK_WITH_MSG(PrimaryKeyIndexDefinitions::Create(*schema),
                            "Column 'status' can own at most one primary-key index.");
    }
}

TEST(PrimaryKeyIndexDefinitionsTest, PreservesLegacySortedIndexNumericOptions) {
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<TableSchema> schema,
                         MakeSchema({{Options::DELETION_VECTORS_ENABLED, "true"},
                                     {Options::PK_BTREE_INDEX_COLUMNS, "price"},
                                     {"btree-index.high-priority-pool-ratio", "0.0001"},
                                     {"fields.price.pk-btree.index.options",
                                      R"({"high-priority-pool-ratio":0.0001})"}}));
    ASSERT_OK_AND_ASSIGN(PrimaryKeyIndexDefinitions definitions,
                         PrimaryKeyIndexDefinitions::Create(*schema));
    ASSERT_EQ(1, definitions.Definitions().size());
    ASSERT_EQ("0.0001",
              definitions.Definitions()[0].Options().at("btree-index.high-priority-pool-ratio"));
    ASSERT_OK_AND_ASSIGN(std::vector<PrimaryKeyIndexDefinition> btree_defs,
                         PrimaryKeyIndexDefinitions::CreateBTreeDefinitions(*schema));
    ASSERT_EQ(1, btree_defs.size());
    ASSERT_EQ("0.0001", btree_defs[0].Options().at("btree-index.high-priority-pool-ratio"));
}

TEST(PrimaryKeyIndexDefinitionsTest, PreservesLegacySortedIndexDuplicateKeyValidation) {
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<TableSchema> schema,
                         MakeSchema({{Options::PK_BTREE_INDEX_COLUMNS, "price"},
                                     {"fields.price.pk-btree.index.options",
                                      R"({"block-size":"64 kb","block-size":"128 kb"})"}}));
    ASSERT_NOK_WITH_MSG(PrimaryKeyIndexDefinitions::Create(*schema),
                        "fields.price.pk-btree.index.options defines conflicting values for "
                        "btree-index.block-size.");
}

TEST(PrimaryKeyIndexDefinitionsTest, ResolvesDuplicateMembersInNestedFullTextOptions) {
    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<TableSchema> legacy_schema,
        MakeSchema({{Options::PK_FULL_TEXT_INDEX_COLUMNS, "status"},
                    {"full-text.custom", R"({"mode":"b"})"},
                    {"fields.status.pk-full-text.index.options",
                     R"({"custom":{"mode":"a","mode":"b"},"items":[{"k":"1","k":"2"}]})"}}));
    ASSERT_OK_AND_ASSIGN(PrimaryKeyIndexDefinitions legacy_defs,
                         PrimaryKeyIndexDefinitions::Create(*legacy_schema));
    ASSERT_EQ(1, legacy_defs.Definitions().size());
    ASSERT_EQ((std::map<std::string, std::string>{{"full-text.custom", R"({"mode":"b"})"},
                                                  {"full-text.items", R"([{"k":"2"}])"}}),
              legacy_defs.Definitions()[0].Options());

    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<TableSchema> shared_schema,
        MakeSchema({{Options::GLOBAL_INDEX_FULL_TEXT_INDEX_COLUMNS, "status"},
                    {"fields.status.index-options", R"({"custom":{"mode":"a","mode":"b"}})"}}));
    ASSERT_OK_AND_ASSIGN(PrimaryKeyIndexDefinitions shared_defs,
                         PrimaryKeyIndexDefinitions::Create(*shared_schema));
    ASSERT_EQ(1, shared_defs.Definitions().size());
    ASSERT_EQ((std::map<std::string, std::string>{{"full-text.custom", R"({"mode":"b"})"}}),
              shared_defs.Definitions()[0].Options());
}

}  // namespace paimon::test
