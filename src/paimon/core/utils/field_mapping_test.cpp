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

#include "paimon/core/utils/field_mapping.h"

#include <algorithm>
#include <cstdint>
#include <map>
#include <memory>
#include <string>
#include <vector>

#include "arrow/type.h"
#include "arrow/type_fwd.h"
#include "arrow/util/key_value_metadata.h"
#include "fmt/format.h"
#include "gtest/gtest.h"
#include "paimon/common/predicate/leaf_predicate_impl.h"
#include "paimon/common/predicate/predicate_filter.h"
#include "paimon/common/table/special_fields.h"
#include "paimon/common/types/data_type.h"
#include "paimon/common/types/geospatial_type.h"
#include "paimon/core/casting/cast_executor.h"
#include "paimon/core/casting/cast_executor_factory.h"
#include "paimon/data/decimal.h"
#include "paimon/defs.h"
#include "paimon/predicate/full_text_match.h"
#include "paimon/predicate/full_text_match_predicate.h"
#include "paimon/predicate/literal.h"
#include "paimon/predicate/predicate_builder.h"
#include "paimon/status.h"
#include "paimon/testing/utils/testharness.h"

namespace arrow {
class Schema;
}  // namespace arrow

namespace paimon::test {
class FieldMappingTest : public ::testing::Test {
 public:
    void SetUp() override {}
    void TearDown() override {}
    void CheckPartitionInfo(const PartitionInfo& result, const PartitionInfo& expected) const {
        ASSERT_EQ(result.partition_read_schema, expected.partition_read_schema);
        ASSERT_EQ(result.idx_in_target_read_schema, expected.idx_in_target_read_schema);
        ASSERT_EQ(result.idx_in_partition, expected.idx_in_partition);
        if (expected.partition_filter == nullptr) {
            ASSERT_FALSE(result.partition_filter);
        } else {
            ASSERT_TRUE(result.partition_filter);
            ASSERT_EQ(*result.partition_filter, *expected.partition_filter);
        }
    }

    void CheckNonPartitionInfo(const NonPartitionInfo& result,
                               const NonPartitionInfo& expected) const {
        ASSERT_EQ(result.non_partition_read_schema, expected.non_partition_read_schema);
        ASSERT_EQ(result.non_partition_data_schema, expected.non_partition_data_schema);
        ASSERT_EQ(result.idx_in_target_read_schema, expected.idx_in_target_read_schema);
        if (expected.non_partition_filter == nullptr) {
            ASSERT_FALSE(result.non_partition_filter);
        } else {
            ASSERT_TRUE(result.non_partition_filter);
            ASSERT_EQ(result.non_partition_filter->ToString(),
                      expected.non_partition_filter->ToString());
            ASSERT_EQ(*result.non_partition_filter, *expected.non_partition_filter);
        }
    }
    void CheckNonExistFieldInfo(const NonExistFieldInfo& result,
                                const NonExistFieldInfo& expected) const {
        ASSERT_EQ(result.non_exist_read_schema, expected.non_exist_read_schema);
        ASSERT_EQ(result.idx_in_target_read_schema, expected.idx_in_target_read_schema);
    }

 private:
    std::vector<DataField> fields_ = {DataField(0, arrow::field("f0", arrow::utf8())),
                                      DataField(1, arrow::field("f1", arrow::int32())),
                                      DataField(2, arrow::field("f2", arrow::int32())),
                                      DataField(3, arrow::field("f3", arrow::float64()))};
    std::shared_ptr<arrow::Schema> schema_ = DataField::ConvertDataFieldsToArrowSchema(fields_);
};

TEST_F(FieldMappingTest, TestFieldNameMappingUsesIdsAcrossRenameAndReorder) {
    std::vector<DataField> table_fields = {
        DataField(2, arrow::field("vec", arrow::list(arrow::float32()))),
        DataField(0, arrow::field("id", arrow::int32())),
        DataField(4, arrow::field("title", arrow::utf8()))};
    std::vector<DataField> file_fields = {
        DataField(0, arrow::field("id", arrow::int32())),
        DataField(2, arrow::field("embedding", arrow::list(arrow::float32()))),
        DataField(3, arrow::field("title", arrow::utf8()))};
    auto mapping = FieldMappingBuilder::CreateFieldNameMapping(table_fields, file_fields);
    const std::map<std::string, std::string> expected = {{"id", "id"}, {"vec", "embedding"}};
    ASSERT_EQ(expected, mapping);

    // test empty file fields
    ASSERT_TRUE(FieldMappingBuilder::CreateFieldNameMapping(table_fields, {}).empty());
}

TEST_F(FieldMappingTest, TestFullTextMatchRenameAndReorder) {
    RoaringBitmap64 candidates;
    candidates.Add(3);
    candidates.Add(9);
    std::map<FieldType, std::shared_ptr<arrow::DataType>> types = {
        {FieldType::STRING, arrow::utf8()}, {FieldType::BINARY, arrow::binary()}};
    for (const auto& [read_type, read_arrow_type] : types) {
        auto match =
            std::make_shared<FullTextMatch>("text", R"({"match":{"query":"apple"}})", candidates);
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> predicate,
                             PredicateBuilder::FullTextMatch(1, read_type, match));
        auto original = std::dynamic_pointer_cast<FullTextMatchPredicate>(predicate);
        ASSERT_TRUE(original);
        for (const auto& [file_type, file_arrow_type] : types) {
            ASSERT_OK_AND_ASSIGN(
                std::optional<std::shared_ptr<Predicate>> reconstructed,
                FieldMappingBuilder::ReconstructPredicateWithDataFields(
                    predicate, {{"text", DataField(7, arrow::field("text", read_arrow_type))}},
                    {{7, {3, DataField(7, arrow::field("old_text", file_arrow_type))}}}));
            ASSERT_TRUE(reconstructed);
            auto mapped = std::dynamic_pointer_cast<FullTextMatchPredicate>(*reconstructed);
            ASSERT_TRUE(mapped);
            ASSERT_EQ(mapped->FieldName(), "old_text");
            ASSERT_EQ(mapped->FieldIndex(), 3);
            ASSERT_EQ(mapped->GetFieldType(), file_type);
            ASSERT_EQ(mapped->GetFullTextMatch()->field_name, "old_text");
            ASSERT_EQ(mapped->GetFullTextMatch()->query, match->query);
            ASSERT_EQ(mapped->GetFullTextMatch()->include_row_ids, candidates);
            ASSERT_NE(mapped->GetFullTextMatch(), match);
            ASSERT_EQ(match->field_name, "text");
            ASSERT_EQ(original->FieldName(), "text");
            ASSERT_EQ(original->FieldIndex(), 1);
            ASSERT_EQ(original->GetFieldType(), read_type);
        }
    }
}

TEST_F(FieldMappingTest, TestFullTextMatchInvalidField) {
    auto match = std::make_shared<FullTextMatch>("text", R"({"match":{"query":"apple"}})");
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> predicate,
                         PredicateBuilder::FullTextMatch(1, FieldType::BINARY, match));
    std::map<std::string, DataField> read_fields = {
        {"text", DataField(7, arrow::field("text", arrow::binary()))}};
    std::map<int32_t, std::pair<int32_t, DataField>> data_fields = {
        {7, {3, DataField(7, arrow::field("old_text", arrow::binary()))}}};

    ASSERT_NOK_WITH_MSG(
        FieldMappingBuilder::ReconstructPredicateWithDataFields(predicate, {}, data_fields),
        "FullTextMatch field 'text' is not projected");
    ASSERT_NOK_WITH_MSG(
        FieldMappingBuilder::ReconstructPredicateWithDataFields(predicate, read_fields, {}),
        "FullTextMatch field 'text' does not exist in file schema");
    data_fields = {{7, {0, DataField(7, arrow::field("old_text", arrow::int32()))}}};
    ASSERT_NOK_WITH_MSG(FieldMappingBuilder::ReconstructPredicateWithDataFields(
                            predicate, read_fields, data_fields),
                        "FullTextMatch field 'old_text' must have STRING or BINARY type");
}

TEST_F(FieldMappingTest, PushesDownRenamedPredicateFieldWithoutReadingIt) {
    auto projection = DataField::ConvertDataFieldsToArrowSchema({fields_[0]});
    auto predicate = PredicateBuilder::Equal(77, "f1", FieldType::INT, Literal(42));
    ASSERT_OK_AND_ASSIGN(auto builder,
                         FieldMappingBuilder::Create(schema_, projection, {}, predicate));
    ASSERT_OK_AND_ASSIGN(auto mapping,
                         builder->CreateFieldMapping(
                             {DataField(1, arrow::field("old_f1", arrow::int32())), fields_[0]}));
    const auto& info = mapping->non_partition_info;
    ASSERT_EQ(info.non_partition_data_schema, std::vector<DataField>{fields_[0]});
    ASSERT_TRUE(info.non_partition_filter);
    ASSERT_EQ(*info.non_partition_filter,
              *PredicateBuilder::Equal(0, "old_f1", FieldType::INT, Literal(42)));

    // Reuse the builder for files where the predicate column is missing or has its current name.
    ASSERT_OK_AND_ASSIGN(auto missing, builder->CreateFieldMapping(projection));
    ASSERT_FALSE(missing->non_partition_info.non_partition_filter);
    ASSERT_OK_AND_ASSIGN(auto current, builder->CreateFieldMapping(schema_));
    ASSERT_TRUE(current->non_partition_info.non_partition_filter);
    ASSERT_EQ(*current->non_partition_info.non_partition_filter,
              *PredicateBuilder::Equal(1, "f1", FieldType::INT, Literal(42)));
    ASSERT_OK_AND_ASSIGN(auto filter, builder->CreateDataFilters(fields_));
    ASSERT_TRUE(filter);
    ASSERT_EQ(*filter, *current->non_partition_info.non_partition_filter);
}

TEST_F(FieldMappingTest, MapsUnprojectedPhysicalSequenceNumber) {
    auto projection = DataField::ConvertDataFieldsToArrowSchema({fields_[0]});
    const auto& sequence = SpecialFields::SequenceNumber();
    auto source = DataField::ConvertDataFieldsToArrowSchema({fields_[0], sequence});
    auto predicate = PredicateBuilder::IsNotNull(1, sequence.Name(), FieldType::BIGINT);
    ASSERT_OK_AND_ASSIGN(auto builder,
                         FieldMappingBuilder::Create(source, projection, {}, predicate));
    ASSERT_OK_AND_ASSIGN(auto mapping, builder->CreateFieldMappingWithPrefixFields(
                                           {sequence, SpecialFields::ValueKind()}, {fields_[0]}));
    const auto& info = mapping->non_partition_info;
    ASSERT_EQ(info.non_partition_data_schema, std::vector<DataField>{fields_[0]});
    ASSERT_TRUE(info.non_partition_filter);
    ASSERT_EQ(*info.non_partition_filter,
              *PredicateBuilder::IsNotNull(0, sequence.Name(), FieldType::BIGINT));
}

TEST_F(FieldMappingTest, TestEmptyPartitionKeys) {
    // test no partition keys in schema
    std::string val("hello");
    auto equal = PredicateBuilder::Equal(/*field_index=*/0, /*field_name=*/"f0", FieldType::STRING,
                                         Literal(FieldType::STRING, val.data(), val.size()));
    auto not_equal = PredicateBuilder::NotEqual(/*field_index=*/1, /*field_name=*/"f1",
                                                FieldType::INT, Literal(20));
    ASSERT_OK_AND_ASSIGN(auto predicate, PredicateBuilder::And({equal, not_equal}));
    ASSERT_OK_AND_ASSIGN(
        auto mapping_builder,
        FieldMappingBuilder::Create(schema_, schema_, /*partition_keys=*/{}, predicate));
    ASSERT_OK_AND_ASSIGN(auto mapping, mapping_builder->CreateFieldMapping(schema_));

    ASSERT_EQ(mapping->partition_info, std::nullopt);
    ASSERT_EQ(mapping->non_exist_field_info, std::nullopt);

    NonPartitionInfo expected_non_part_info;
    expected_non_part_info.non_partition_read_schema = fields_;
    expected_non_part_info.non_partition_data_schema = fields_;
    expected_non_part_info.idx_in_target_read_schema = {0, 1, 2, 3};
    expected_non_part_info.non_partition_filter =
        std::dynamic_pointer_cast<PredicateFilter>(predicate);
    CheckNonPartitionInfo(mapping->non_partition_info, expected_non_part_info);
}

TEST_F(FieldMappingTest, TestCompoundPartitionPredicate) {
    // test partition fields equals schema fields
    std::string val("hello");
    auto equal = PredicateBuilder::Equal(/*field_index=*/0, /*field_name=*/"f0", FieldType::STRING,
                                         Literal(FieldType::STRING, val.data(), val.size()));
    auto not_equal = PredicateBuilder::NotEqual(/*field_index=*/1, /*field_name=*/"f1",
                                                FieldType::INT, Literal(20));
    ASSERT_OK_AND_ASSIGN(auto and_predicate, PredicateBuilder::And({equal, not_equal}));
    auto greater_than = PredicateBuilder::GreaterThan(/*field_index=*/2, /*field_name=*/"f2",
                                                      FieldType::INT, Literal(30));
    auto less_than = PredicateBuilder::LessThan(/*field_index=*/3, /*field_name=*/"f3",
                                                FieldType::DOUBLE, Literal(20.1));
    ASSERT_OK_AND_ASSIGN(auto or_predicate, PredicateBuilder::Or({greater_than, less_than}));
    ASSERT_OK_AND_ASSIGN(auto predicate, PredicateBuilder::And({and_predicate, or_predicate}));

    std::vector<std::string> partition_keys = {"f0", "f1", "f2"};
    ASSERT_OK_AND_ASSIGN(auto mapping_builder,
                         FieldMappingBuilder::Create(schema_, schema_, partition_keys, predicate));
    ASSERT_OK_AND_ASSIGN(auto mapping, mapping_builder->CreateFieldMapping(schema_));

    PartitionInfo expected_part_info;
    expected_part_info.partition_read_schema = {fields_[0], fields_[1], fields_[2]};
    expected_part_info.idx_in_target_read_schema = {0, 1, 2};
    expected_part_info.idx_in_partition = {0, 1, 2};
    // less_than predicate includes non-partition-field, therefore, or_predicate is removed from
    // partition_filter
    expected_part_info.partition_filter = std::dynamic_pointer_cast<PredicateFilter>(and_predicate);
    CheckPartitionInfo(mapping->partition_info.value(), expected_part_info);

    NonPartitionInfo expected_non_part_info;
    expected_non_part_info.non_partition_read_schema = {fields_[3]};
    expected_non_part_info.non_partition_data_schema = {fields_[3]};
    expected_non_part_info.idx_in_target_read_schema = {3};
    // or_predicate and and_predicate both include partition fields, therefore, non_partition_filter
    // is null
    expected_non_part_info.non_partition_filter = nullptr;
    CheckNonPartitionInfo(mapping->non_partition_info, expected_non_part_info);
}

TEST_F(FieldMappingTest, TestPartitionKeysEqualSchema) {
    // test partition fields equals schema fields
    std::string val("hello");
    auto equal = PredicateBuilder::Equal(/*field_index=*/0, /*field_name=*/"f0", FieldType::STRING,
                                         Literal(FieldType::STRING, val.data(), val.size()));
    auto not_equal = PredicateBuilder::NotEqual(/*field_index=*/1, /*field_name=*/"f1",
                                                FieldType::INT, Literal(20));
    ASSERT_OK_AND_ASSIGN(auto predicate, PredicateBuilder::And({equal, not_equal}));

    std::vector<DataField> fields = {DataField(0, arrow::field("f0", arrow::utf8())),
                                     DataField(1, arrow::field("f1", arrow::int32())),
                                     DataField(2, arrow::field("f2", arrow::int32()))};
    std::shared_ptr<arrow::Schema> schema = DataField::ConvertDataFieldsToArrowSchema(fields);
    std::vector<std::string> partition_keys = {"f0", "f1", "f2"};
    ASSERT_OK_AND_ASSIGN(auto mapping_builder,
                         FieldMappingBuilder::Create(schema, schema, partition_keys, predicate));
    ASSERT_OK_AND_ASSIGN(auto mapping, mapping_builder->CreateFieldMapping(schema));

    PartitionInfo expected_part_info;
    expected_part_info.partition_read_schema = fields;
    expected_part_info.idx_in_target_read_schema = {0, 1, 2};
    expected_part_info.idx_in_partition = {0, 1, 2};
    expected_part_info.partition_filter = std::dynamic_pointer_cast<PredicateFilter>(predicate);
    CheckPartitionInfo(mapping->partition_info.value(), expected_part_info);

    NonPartitionInfo expected_non_part_info;
    expected_non_part_info.non_partition_read_schema = {};
    expected_non_part_info.idx_in_target_read_schema = {};
    expected_non_part_info.non_partition_filter = nullptr;
    CheckNonPartitionInfo(mapping->non_partition_info, expected_non_part_info);
}

TEST_F(FieldMappingTest, TestAllPartitionKeysInSchema) {
    // test all partition keys in schema, with no predicate in partition keys
    std::string val("hello");
    auto predicate =
        PredicateBuilder::Equal(/*field_index=*/0, /*field_name=*/"f0", FieldType::STRING,
                                Literal(FieldType::STRING, val.data(), val.size()));

    std::vector<std::string> partition_keys = {"f1", "f2"};
    ASSERT_OK_AND_ASSIGN(auto mapping_builder,
                         FieldMappingBuilder::Create(schema_, schema_, partition_keys, predicate));
    ASSERT_OK_AND_ASSIGN(auto mapping, mapping_builder->CreateFieldMapping(schema_));

    PartitionInfo expected_part_info;
    expected_part_info.partition_read_schema = {fields_[1], fields_[2]};
    expected_part_info.idx_in_target_read_schema = {1, 2};
    expected_part_info.idx_in_partition = {0, 1};
    expected_part_info.partition_filter = nullptr;
    CheckPartitionInfo(mapping->partition_info.value(), expected_part_info);

    NonPartitionInfo expected_non_part_info;
    expected_non_part_info.non_partition_read_schema = {fields_[0], fields_[3]};
    expected_non_part_info.non_partition_data_schema = {fields_[0], fields_[3]};
    expected_non_part_info.idx_in_target_read_schema = {0, 3};
    expected_non_part_info.non_partition_filter = predicate;
    CheckNonPartitionInfo(mapping->non_partition_info, expected_non_part_info);
}

TEST_F(FieldMappingTest, TestAllPartitionKeysInSchema2) {
    // test all partition keys in schema, with all predicates in partition field
    std::string val("hello");
    auto predicate = PredicateBuilder::NotEqual(/*field_index=*/1, /*field_name=*/"f1",
                                                FieldType::INT, Literal(20));

    std::vector<std::string> partition_keys = {"f1", "f2"};
    ASSERT_OK_AND_ASSIGN(auto mapping_builder,
                         FieldMappingBuilder::Create(schema_, schema_, partition_keys, predicate));
    ASSERT_OK_AND_ASSIGN(auto mapping, mapping_builder->CreateFieldMapping(schema_));

    PartitionInfo expected_part_info;
    expected_part_info.partition_read_schema = {fields_[1], fields_[2]};
    expected_part_info.idx_in_target_read_schema = {1, 2};
    expected_part_info.idx_in_partition = {0, 1};
    auto new_predicate = PredicateBuilder::NotEqual(/*field_index=*/0, /*field_name=*/"f1",
                                                    FieldType::INT, Literal(20));
    expected_part_info.partition_filter = new_predicate;
    CheckPartitionInfo(mapping->partition_info.value(), expected_part_info);

    NonPartitionInfo expected_non_part_info;
    expected_non_part_info.non_partition_data_schema = {fields_[0], fields_[3]};
    expected_non_part_info.non_partition_read_schema = {fields_[0], fields_[3]};
    expected_non_part_info.idx_in_target_read_schema = {0, 3};
    expected_non_part_info.non_partition_filter = nullptr;
    CheckNonPartitionInfo(mapping->non_partition_info, expected_non_part_info);
}

TEST_F(FieldMappingTest, TestAllPartitionKeysInSchema3) {
    // test all partition keys in schema, with predicates both in partition field and
    // non-partition field
    std::string val("hello");
    auto equal = PredicateBuilder::Equal(/*field_index=*/0, /*field_name=*/"f0", FieldType::STRING,
                                         Literal(FieldType::STRING, val.data(), val.size()));
    auto not_equal = PredicateBuilder::NotEqual(/*field_index=*/1, /*field_name=*/"f1",
                                                FieldType::INT, Literal(20));
    auto greater_than = PredicateBuilder::GreaterThan(/*field_index=*/2, /*field_name=*/"f2",
                                                      FieldType::INT, Literal(30));
    auto less_than = PredicateBuilder::LessThan(/*field_index=*/3, /*field_name=*/"f3",
                                                FieldType::DOUBLE, Literal(10.4));
    ASSERT_OK_AND_ASSIGN(auto predicate,
                         PredicateBuilder::And({equal, not_equal, greater_than, less_than}));

    std::vector<std::string> partition_keys = {"f1", "f2"};
    ASSERT_OK_AND_ASSIGN(auto mapping_builder,
                         FieldMappingBuilder::Create(schema_, schema_, partition_keys, predicate));
    ASSERT_OK_AND_ASSIGN(auto mapping, mapping_builder->CreateFieldMapping(schema_));

    PartitionInfo expected_part_info;
    expected_part_info.partition_read_schema = {fields_[1], fields_[2]};
    expected_part_info.idx_in_target_read_schema = {1, 2};
    expected_part_info.idx_in_partition = {0, 1};
    auto not_equal_new = PredicateBuilder::NotEqual(/*field_index=*/0, /*field_name=*/"f1",
                                                    FieldType::INT, Literal(20));
    auto greater_than_new = PredicateBuilder::GreaterThan(/*field_index=*/1, /*field_name=*/"f2",
                                                          FieldType::INT, Literal(30));
    expected_part_info.partition_filter =
        PredicateBuilder::And({not_equal_new, greater_than_new}).value_or(nullptr);
    CheckPartitionInfo(mapping->partition_info.value(), expected_part_info);

    NonPartitionInfo expected_non_part_info;
    expected_non_part_info.non_partition_read_schema = {fields_[0], fields_[3]};
    expected_non_part_info.non_partition_data_schema = {fields_[0], fields_[3]};
    expected_non_part_info.idx_in_target_read_schema = {0, 3};
    expected_non_part_info.non_partition_filter =
        PredicateBuilder::And({equal, less_than}).value_or(nullptr);
    CheckNonPartitionInfo(mapping->non_partition_info, expected_non_part_info);
}

TEST_F(FieldMappingTest, TestPartialPartitionKeysInSchema) {
    // test partial partition keys in schema, with predicates both in partition field and
    // non-partition field
    std::vector<DataField> fields = {DataField(2, arrow::field("f2", arrow::int32())),
                                     DataField(3, arrow::field("f3", arrow::float64())),
                                     DataField(0, arrow::field("f0", arrow::utf8()))};
    std::shared_ptr<arrow::Schema> read_schema = DataField::ConvertDataFieldsToArrowSchema(fields);

    std::string val("hello");
    auto equal = PredicateBuilder::Equal(/*field_index=*/2, /*field_name=*/"f0", FieldType::STRING,
                                         Literal(FieldType::STRING, val.data(), val.size()));
    auto greater_than = PredicateBuilder::GreaterThan(/*field_index=*/0, /*field_name=*/"f2",
                                                      FieldType::INT, Literal(30));
    auto less_than = PredicateBuilder::LessThan(/*field_index=*/1, /*field_name=*/"f3",
                                                FieldType::DOUBLE, Literal(10.4));
    ASSERT_OK_AND_ASSIGN(auto predicate, PredicateBuilder::And({equal, greater_than, less_than}));

    std::vector<std::string> partition_keys = {"f1", "f2"};
    ASSERT_OK_AND_ASSIGN(
        auto mapping_builder,
        FieldMappingBuilder::Create(schema_, read_schema, partition_keys, predicate));
    ASSERT_OK_AND_ASSIGN(auto mapping, mapping_builder->CreateFieldMapping(schema_));

    PartitionInfo expected_part_info;
    expected_part_info.partition_read_schema = {fields_[2]};
    expected_part_info.idx_in_target_read_schema = {0};
    expected_part_info.idx_in_partition = {1};
    expected_part_info.partition_filter = PredicateBuilder::GreaterThan(
        /*field_index=*/1, /*field_name=*/"f2", FieldType::INT, Literal(30));
    CheckPartitionInfo(mapping->partition_info.value(), expected_part_info);
    ASSERT_EQ(std::dynamic_pointer_cast<LeafPredicateImpl>(
                  mapping->partition_info.value().partition_filter)
                  ->FieldIndex(),
              1);

    NonPartitionInfo expected_non_part_info;
    expected_non_part_info.non_partition_read_schema = {fields_[0], fields_[3]};
    expected_non_part_info.non_partition_data_schema = {fields_[0], fields_[3]};
    expected_non_part_info.idx_in_target_read_schema = {2, 1};
    auto equal_new =
        PredicateBuilder::Equal(/*field_index=*/0, /*field_name=*/"f0", FieldType::STRING,
                                Literal(FieldType::STRING, val.data(), val.size()));
    auto less_than_new = PredicateBuilder::LessThan(/*field_index=*/3, /*field_name=*/"f3",
                                                    FieldType::DOUBLE, Literal(10.4));
    expected_non_part_info.non_partition_filter =
        PredicateBuilder::And({equal_new, less_than_new}).value_or(nullptr);
    CheckNonPartitionInfo(mapping->non_partition_info, expected_non_part_info);
}

TEST_F(FieldMappingTest, TestNoPartitionKeysInReadSchema) {
    // test no partition keys in read schema, with predicates in non-partition field
    std::vector<DataField> fields = {DataField(3, arrow::field("f3", arrow::float64())),
                                     DataField(0, arrow::field("f0", arrow::utf8()))};
    std::shared_ptr<arrow::Schema> read_schema = DataField::ConvertDataFieldsToArrowSchema(fields);

    std::string val("hello");
    auto equal = PredicateBuilder::Equal(/*field_index=*/2, /*field_name=*/"f0", FieldType::STRING,
                                         Literal(FieldType::STRING, val.data(), val.size()));
    auto less_than = PredicateBuilder::LessThan(/*field_index=*/1, /*field_name=*/"f3",
                                                FieldType::DOUBLE, Literal(10.4));
    ASSERT_OK_AND_ASSIGN(auto predicate, PredicateBuilder::And({equal, less_than}));

    std::vector<std::string> partition_keys = {"f1", "f2"};
    ASSERT_OK_AND_ASSIGN(
        auto mapping_builder,
        FieldMappingBuilder::Create(schema_, read_schema, partition_keys, predicate));
    ASSERT_OK_AND_ASSIGN(auto mapping, mapping_builder->CreateFieldMapping(schema_));

    ASSERT_EQ(mapping->partition_info, std::nullopt);

    NonPartitionInfo expected_non_part_info;
    expected_non_part_info.non_partition_read_schema = {fields_[0], fields_[3]};
    expected_non_part_info.non_partition_data_schema = {fields_[0], fields_[3]};
    expected_non_part_info.idx_in_target_read_schema = {1, 0};
    auto equal_new =
        PredicateBuilder::Equal(/*field_index=*/0, /*field_name=*/"f0", FieldType::STRING,
                                Literal(FieldType::STRING, val.data(), val.size()));
    auto less_than_new = PredicateBuilder::LessThan(/*field_index=*/3, /*field_name=*/"f3",
                                                    FieldType::DOUBLE, Literal(10.4));
    expected_non_part_info.non_partition_filter =
        PredicateBuilder::And({equal_new, less_than_new}).value_or(nullptr);
    CheckNonPartitionInfo(mapping->non_partition_info, expected_non_part_info);
}

// test generate mapping with schema evolution
TEST_F(FieldMappingTest, TestSchemaEvolution) {
    // add field / delete field / rename / casting
    // without predicate
    std::vector<DataField> data_fields = {DataField(0, arrow::field("key0", arrow::int32())),
                                          DataField(1, arrow::field("key1", arrow::int64())),
                                          DataField(2, arrow::field("a", arrow::int32())),
                                          DataField(3, arrow::field("b", arrow::int32())),
                                          DataField(4, arrow::field("c", arrow::int32())),
                                          DataField(5, arrow::field("d", arrow::int32()))};
    std::shared_ptr<arrow::Schema> data_schema =
        DataField::ConvertDataFieldsToArrowSchema(data_fields);

    std::vector<DataField> read_fields = {DataField(0, arrow::field("key0", arrow::int32())),
                                          DataField(1, arrow::field("key1", arrow::int64())),
                                          DataField(3, arrow::field("c", arrow::int64())),
                                          DataField(5, arrow::field("a", arrow::float32())),
                                          DataField(7, arrow::field("d", arrow::int32())),
                                          DataField(8, arrow::field("e", arrow::int32()))};
    std::shared_ptr<arrow::Schema> read_schema =
        DataField::ConvertDataFieldsToArrowSchema(read_fields);

    std::vector<std::string> partition_keys = {"key0", "key1"};
    ASSERT_OK_AND_ASSIGN(auto mapping_builder,
                         FieldMappingBuilder::Create(read_schema, read_schema, partition_keys,
                                                     /*predicate=*/nullptr));
    ASSERT_OK_AND_ASSIGN(auto mapping, mapping_builder->CreateFieldMapping(data_fields));

    PartitionInfo expected_part_info;
    expected_part_info.partition_read_schema = {DataField(0, arrow::field("key0", arrow::int32())),
                                                DataField(1, arrow::field("key1", arrow::int64()))};
    expected_part_info.idx_in_target_read_schema = {0, 1};
    expected_part_info.idx_in_partition = {0, 1};
    expected_part_info.partition_filter = nullptr;
    CheckPartitionInfo(mapping->partition_info.value(), expected_part_info);

    NonPartitionInfo expected_non_part_info;
    expected_non_part_info.non_partition_read_schema = {
        DataField(3, arrow::field("c", arrow::int64())),
        DataField(5, arrow::field("a", arrow::float32()))};
    expected_non_part_info.non_partition_data_schema = {
        DataField(3, arrow::field("b", arrow::int32())),
        DataField(5, arrow::field("d", arrow::int32()))};
    expected_non_part_info.idx_in_target_read_schema = {2, 3};
    expected_non_part_info.non_partition_filter = nullptr;
    CheckNonPartitionInfo(mapping->non_partition_info, expected_non_part_info);

    NonExistFieldInfo expected_non_exist_field_info;
    expected_non_exist_field_info.non_exist_read_schema = {
        DataField(7, arrow::field("d", arrow::int32())),
        DataField(8, arrow::field("e", arrow::int32()))};
    expected_non_exist_field_info.idx_in_target_read_schema = {4, 5};
    CheckNonExistFieldInfo(mapping->non_exist_field_info.value(), expected_non_exist_field_info);
}

TEST_F(FieldMappingTest, TestSchemaEvolutionWithPredicate) {
    // add field / delete field / rename / reverse order / casting
    // with predicate
    // field_0 and field_1 is partition key.
    // simulate schema evolution:
    // field_2 is deleted;
    // field_3 is renamed (b->c) and change type (Decimal(5, 2)->Decimal(6, 3));
    // field_4 is deleted;
    // field_5 is renamed (d->a) and change type (INT->BIGINT);
    // field_6 order reversed;
    // field_7 is added to the middle;
    // field_8 is added to the last field.
    std::vector<DataField> data_fields = {DataField(0, arrow::field("key0", arrow::int32())),
                                          DataField(1, arrow::field("key1", arrow::int64())),
                                          DataField(2, arrow::field("a", arrow::int32())),
                                          DataField(3, arrow::field("b", arrow::decimal128(5, 2))),
                                          DataField(4, arrow::field("c", arrow::int32())),
                                          DataField(5, arrow::field("d", arrow::int32())),
                                          DataField(6, arrow::field("k", arrow::int32()))};

    std::vector<DataField> table_fields = {DataField(0, arrow::field("key0", arrow::int32())),
                                           DataField(1, arrow::field("key1", arrow::int64())),
                                           DataField(6, arrow::field("k", arrow::int32())),
                                           DataField(3, arrow::field("c", arrow::decimal128(6, 3))),
                                           DataField(7, arrow::field("d", arrow::int32())),
                                           DataField(5, arrow::field("a", arrow::int64())),
                                           DataField(8, arrow::field("e", arrow::int32()))};
    // the field order of read schema and table schema is consistent
    std::shared_ptr<arrow::Schema> read_schema =
        DataField::ConvertDataFieldsToArrowSchema(table_fields);

    auto greater_or_equal = PredicateBuilder::GreaterOrEqual(
        /*field_index=*/0, /*field_name=*/"key0", FieldType::INT, Literal(4));
    auto equal = PredicateBuilder::Equal(/*field_index=*/1, /*field_name=*/"key1",
                                         FieldType::BIGINT, Literal(int64_t{3}));
    auto less_or_equal = PredicateBuilder::LessOrEqual(/*field_index=*/2, /*field_name=*/"k",
                                                       FieldType::INT, Literal(10));
    // greater_than will not be pushed down, as with casting, only integer predicates can be pushed
    // down
    auto greater_than = PredicateBuilder::GreaterThan(
        /*field_index=*/3, /*field_name=*/"c", FieldType::DECIMAL, Literal(Decimal(6, 3, 12345)));
    auto not_equal = PredicateBuilder::NotEqual(/*field_index=*/4, /*field_name=*/"d",
                                                FieldType::INT, Literal(40));
    // in can be pushed down
    auto in = PredicateBuilder::In(/*field_index=*/5, /*field_name=*/"a", FieldType::BIGINT,
                                   {Literal(int64_t{100})});
    auto not_in =
        PredicateBuilder::In(/*field_index=*/6, /*field_name=*/"e", FieldType::INT, {Literal(50)});

    ASSERT_OK_AND_ASSIGN(
        auto predicate, PredicateBuilder::And({greater_or_equal, equal, less_or_equal, greater_than,
                                               not_equal, in, not_in}));

    std::vector<std::string> partition_keys = {"key0", "key1"};
    ASSERT_OK_AND_ASSIGN(
        auto mapping_builder,
        FieldMappingBuilder::Create(read_schema, read_schema, partition_keys, predicate));
    ASSERT_OK_AND_ASSIGN(auto mapping, mapping_builder->CreateFieldMapping(data_fields));

    PartitionInfo expected_part_info;
    expected_part_info.partition_read_schema = {DataField(0, arrow::field("key0", arrow::int32())),
                                                DataField(1, arrow::field("key1", arrow::int64()))};
    expected_part_info.idx_in_target_read_schema = {0, 1};
    expected_part_info.idx_in_partition = {0, 1};
    expected_part_info.partition_filter =
        PredicateBuilder::And({greater_or_equal, equal}).value_or(nullptr);
    CheckPartitionInfo(mapping->partition_info.value(), expected_part_info);

    NonPartitionInfo expected_non_part_info;
    expected_non_part_info.non_partition_read_schema = {
        DataField(3, arrow::field("c", arrow::decimal128(6, 3))),
        DataField(5, arrow::field("a", arrow::int64())),
        DataField(6, arrow::field("k", arrow::int32()))};
    expected_non_part_info.non_partition_data_schema = {
        DataField(3, arrow::field("b", arrow::decimal128(5, 2))),
        DataField(5, arrow::field("d", arrow::int32())),
        DataField(6, arrow::field("k", arrow::int32()))};
    expected_non_part_info.idx_in_target_read_schema = {3, 5, 2};
    auto less_or_equal_new = PredicateBuilder::LessOrEqual(/*field_index=*/6, /*field_name=*/"k",
                                                           FieldType::INT, Literal(10));
    auto in_new =
        PredicateBuilder::In(/*field_index=*/5, /*field_name=*/"d", FieldType::INT, {Literal(100)});
    expected_non_part_info.non_partition_filter =
        PredicateBuilder::And({less_or_equal_new, in_new}).value_or(nullptr);
    CheckNonPartitionInfo(mapping->non_partition_info, expected_non_part_info);

    NonExistFieldInfo expected_non_exist_field_info;
    expected_non_exist_field_info.non_exist_read_schema = {
        DataField(7, arrow::field("d", arrow::int32())),
        DataField(8, arrow::field("e", arrow::int32()))};
    expected_non_exist_field_info.idx_in_target_read_schema = {4, 6};
    CheckNonExistFieldInfo(mapping->non_exist_field_info.value(), expected_non_exist_field_info);
}

TEST_F(FieldMappingTest, TestSchemaEvolutionWithPredicate2) {
    // add field / delete field / rename / reverse order / casting
    // with predicate
    // field_0 and field_1 is partition key.
    // simulate schema evolution:
    // field_2 is deleted;
    // field_3 is renamed (b->c) and change type (Decimal(5, 2)->Decimal(6, 3));
    // field_4 is deleted;
    // field_5 is renamed (d->a) and change type (INT->BIGINT);
    // field_6 order reversed;
    // field_7 is added to the middle;
    // field_8 is added to the last field.
    std::vector<DataField> data_fields = {DataField(0, arrow::field("key0", arrow::int32())),
                                          DataField(1, arrow::field("key1", arrow::int64())),
                                          DataField(2, arrow::field("a", arrow::int32())),
                                          DataField(3, arrow::field("b", arrow::decimal128(5, 2))),
                                          DataField(4, arrow::field("c", arrow::int32())),
                                          DataField(5, arrow::field("d", arrow::int32())),
                                          DataField(6, arrow::field("k", arrow::int32()))};

    std::vector<DataField> table_fields = {DataField(0, arrow::field("key0", arrow::int32())),
                                           DataField(1, arrow::field("key1", arrow::int64())),
                                           DataField(6, arrow::field("k", arrow::int32())),
                                           DataField(3, arrow::field("c", arrow::decimal128(6, 3))),
                                           DataField(7, arrow::field("d", arrow::int32())),
                                           DataField(5, arrow::field("a", arrow::int64())),
                                           DataField(8, arrow::field("e", arrow::int32()))};

    // the field order of read schema and table schema is inconsistent
    std::vector<DataField> read_fields = {DataField(7, arrow::field("d", arrow::int32())),
                                          DataField(1, arrow::field("key1", arrow::int64())),
                                          DataField(5, arrow::field("a", arrow::int64())),
                                          DataField(8, arrow::field("e", arrow::int32())),
                                          DataField(6, arrow::field("k", arrow::int32())),
                                          DataField(3, arrow::field("c", arrow::decimal128(6, 3))),
                                          DataField(0, arrow::field("key0", arrow::int32()))};
    std::shared_ptr<arrow::Schema> read_schema =
        DataField::ConvertDataFieldsToArrowSchema(read_fields);

    auto greater_or_equal = PredicateBuilder::GreaterOrEqual(
        /*field_index=*/6, /*field_name=*/"key0", FieldType::INT, Literal(4));
    auto equal = PredicateBuilder::Equal(/*field_index=*/1, /*field_name=*/"key1",
                                         FieldType::BIGINT, Literal(int64_t{3}));
    auto less_or_equal = PredicateBuilder::LessOrEqual(/*field_index=*/4, /*field_name=*/"k",
                                                       FieldType::INT, Literal(10));
    // greater_than will not be pushed down, as with casting, only integer predicates can be pushed
    // down
    auto greater_than = PredicateBuilder::GreaterThan(
        /*field_index=*/5, /*field_name=*/"c", FieldType::DECIMAL, Literal(Decimal(6, 3, 12345)));
    auto not_equal = PredicateBuilder::NotEqual(/*field_index=*/0, /*field_name=*/"d",
                                                FieldType::INT, Literal(40));
    // in will not be pushed down, as with casting, literal from BIGINT to INT is overflow
    auto in = PredicateBuilder::In(/*field_index=*/2, /*field_name=*/"a", FieldType::BIGINT,
                                   {Literal(int64_t{9223372036854775807LL})});
    auto not_in =
        PredicateBuilder::In(/*field_index=*/3, /*field_name=*/"e", FieldType::INT, {Literal(50)});

    ASSERT_OK_AND_ASSIGN(
        auto predicate, PredicateBuilder::And({greater_or_equal, equal, less_or_equal, greater_than,
                                               not_equal, in, not_in}));

    std::vector<std::string> partition_keys = {"key0", "key1"};
    ASSERT_OK_AND_ASSIGN(
        auto mapping_builder,
        FieldMappingBuilder::Create(read_schema, read_schema, partition_keys, predicate));
    ASSERT_OK_AND_ASSIGN(auto mapping, mapping_builder->CreateFieldMapping(data_fields));

    PartitionInfo expected_part_info;
    expected_part_info.partition_read_schema = {DataField(0, arrow::field("key0", arrow::int32())),
                                                DataField(1, arrow::field("key1", arrow::int64()))};
    expected_part_info.idx_in_target_read_schema = {6, 1};
    expected_part_info.idx_in_partition = {0, 1};
    auto greater_or_equal_new = PredicateBuilder::GreaterOrEqual(
        /*field_index=*/0, /*field_name=*/"key0", FieldType::INT, Literal(4));
    auto equal_new = PredicateBuilder::Equal(/*field_index=*/1, /*field_name=*/"key1",
                                             FieldType::BIGINT, Literal(int64_t{3}));
    expected_part_info.partition_filter =
        PredicateBuilder::And({greater_or_equal_new, equal_new}).value_or(nullptr);
    CheckPartitionInfo(mapping->partition_info.value(), expected_part_info);

    NonPartitionInfo expected_non_part_info;
    expected_non_part_info.non_partition_read_schema = {
        DataField(3, arrow::field("c", arrow::decimal128(6, 3))),
        DataField(5, arrow::field("a", arrow::int64())),
        DataField(6, arrow::field("k", arrow::int32()))};
    expected_non_part_info.non_partition_data_schema = {
        DataField(3, arrow::field("b", arrow::decimal128(5, 2))),
        DataField(5, arrow::field("d", arrow::int32())),
        DataField(6, arrow::field("k", arrow::int32()))};
    expected_non_part_info.idx_in_target_read_schema = {5, 2, 4};
    auto less_or_equal_new = PredicateBuilder::LessOrEqual(/*field_index=*/6, /*field_name=*/"k",
                                                           FieldType::INT, Literal(10));
    expected_non_part_info.non_partition_filter =
        PredicateBuilder::And({less_or_equal_new}).value_or(nullptr);
    CheckNonPartitionInfo(mapping->non_partition_info, expected_non_part_info);

    NonExistFieldInfo expected_non_exist_field_info;
    expected_non_exist_field_info.non_exist_read_schema = {
        DataField(7, arrow::field("d", arrow::int32())),
        DataField(8, arrow::field("e", arrow::int32()))};
    expected_non_exist_field_info.idx_in_target_read_schema = {0, 3};
    CheckNonExistFieldInfo(mapping->non_exist_field_info.value(), expected_non_exist_field_info);
}

TEST_F(FieldMappingTest, TestCompoundPredicateWithoutPushDown) {
    std::vector<DataField> data_fields = {DataField(0, arrow::field("f0", arrow::int32())),
                                          DataField(1, arrow::field("f1", arrow::float64())),
                                          DataField(2, arrow::field("f2", arrow::int32())),
                                          DataField(3, arrow::field("f3", arrow::utf8()))};

    // the field type of read schema and data schema are inconsistent (f2, f3)
    std::vector<DataField> read_fields = {DataField(0, arrow::field("f0", arrow::int32())),
                                          DataField(1, arrow::field("f1", arrow::float64())),
                                          DataField(2, arrow::field("f2", arrow::int64())),
                                          DataField(3, arrow::field("f3", arrow::int32()))};
    std::shared_ptr<arrow::Schema> read_schema =
        DataField::ConvertDataFieldsToArrowSchema(read_fields);

    auto equal = PredicateBuilder::Equal(/*field_index=*/0, /*field_name=*/"f0", FieldType::INT,
                                         Literal(55));
    auto greater_than = PredicateBuilder::GreaterThan(/*field_index=*/2, /*field_name=*/"f2",
                                                      FieldType::BIGINT, Literal(int64_t{30}));
    auto less_than = PredicateBuilder::LessThan(/*field_index=*/3, /*field_name=*/"f3",
                                                FieldType::INT, Literal(55));
    ASSERT_OK_AND_ASSIGN(auto or_predicate, PredicateBuilder::Or({greater_than, less_than}));
    ASSERT_OK_AND_ASSIGN(auto predicate, PredicateBuilder::And({equal, or_predicate}));

    std::vector<std::string> partition_keys = {};
    ASSERT_OK_AND_ASSIGN(
        auto mapping_builder,
        FieldMappingBuilder::Create(read_schema, read_schema, partition_keys, predicate));
    ASSERT_TRUE(mapping_builder);
    ASSERT_OK_AND_ASSIGN(auto mapping, mapping_builder->CreateFieldMapping(data_fields));
    ASSERT_FALSE(mapping->partition_info);

    NonPartitionInfo expected_non_part_info;
    expected_non_part_info.non_partition_read_schema = read_fields;
    expected_non_part_info.non_partition_data_schema = data_fields;
    expected_non_part_info.idx_in_target_read_schema = {0, 1, 2, 3};
    // or_predicate includes int to string predicate converter, therefore it is removed
    expected_non_part_info.non_partition_filter = equal;
    CheckNonPartitionInfo(mapping->non_partition_info, expected_non_part_info);
}

TEST_F(FieldMappingTest, TestMapSelectedKeysMetadataPropagatedToDataSchema) {
    auto map_type = arrow::map(arrow::utf8(), arrow::int32());
    auto selected_keys_metadata = arrow::KeyValueMetadata::Make(
        {DataField::MAP_SELECTED_KEYS, "custom.key"}, {"k1,k2", "should_not_propagate"});

    std::vector<DataField> read_fields = {
        DataField(0, arrow::field("m", map_type)->WithMetadata(selected_keys_metadata)),
    };
    auto read_schema = DataField::ConvertDataFieldsToArrowSchema(read_fields);

    std::vector<DataField> data_fields = {
        DataField(0, arrow::field("m", map_type)),
    };

    ASSERT_OK_AND_ASSIGN(auto mapping_builder,
                         FieldMappingBuilder::Create(read_schema, read_schema,
                                                     /*partition_keys=*/{}, /*predicate=*/nullptr));
    ASSERT_OK_AND_ASSIGN(auto mapping, mapping_builder->CreateFieldMapping(data_fields));

    ASSERT_EQ(mapping->non_partition_info.non_partition_data_schema.size(), 1);
    auto propagated_field = mapping->non_partition_info.non_partition_data_schema[0].ArrowField();
    ASSERT_TRUE(propagated_field->HasMetadata());
    ASSERT_TRUE(propagated_field->metadata());
    auto selected_keys_result = propagated_field->metadata()->Get(DataField::MAP_SELECTED_KEYS);
    ASSERT_TRUE(selected_keys_result.ok());
    std::string selected_keys = selected_keys_result.ValueUnsafe();
    ASSERT_EQ(selected_keys, "k1,k2");
    auto custom_metadata_result = propagated_field->metadata()->Get("custom.key");
    ASSERT_FALSE(custom_metadata_result.ok());
}

TEST_F(FieldMappingTest, TestTimeCast) {
    std::vector<DataField> fields = {
        DataField(0, arrow::field("time", arrow::time32(arrow::TimeUnit::MILLI)))};
    auto schema = DataField::ConvertDataFieldsToArrowSchema(fields);
    ASSERT_OK_AND_ASSIGN(auto builder,
                         FieldMappingBuilder::Create(schema, schema, /*partition_keys=*/{},
                                                     /*predicate=*/nullptr));
    ASSERT_OK_AND_ASSIGN(auto mapping, builder->CreateFieldMapping(fields));
    const auto& info = mapping->non_partition_info;
    ASSERT_EQ(info.non_partition_read_schema, fields);
    ASSERT_EQ(info.non_partition_data_schema, fields);
    ASSERT_EQ(info.cast_executors.size(), 1);
    ASSERT_EQ(info.cast_executors[0], nullptr);

    std::vector<DataField> int_fields = {DataField(0, arrow::field("time", arrow::int32()))};
    ASSERT_NOK(FieldMappingBuilder::CreateDataCastExecutors(fields, int_fields));
    ASSERT_NOK(FieldMappingBuilder::CreateDataCastExecutors(int_fields, fields));

    std::vector<DataField> time3_fields = {
        DataField(0, arrow::field("time", arrow::time32(arrow::TimeUnit::MILLI), /*nullable=*/true,
                                  arrow::key_value_metadata({DataType::kTimePrecision}, {"3"})))};
    std::vector<DataField> string_fields = {DataField(0, arrow::field("time", arrow::utf8()))};
    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<CastExecutor>> to_string,
                         FieldMappingBuilder::CreateDataCastExecutors(string_fields, time3_fields));
    ASSERT_EQ(to_string.size(), 1);
    ASSERT_TRUE(to_string[0]);
    ASSERT_OK_AND_ASSIGN(Literal literal,
                         to_string[0]->Cast(Literal(FieldType::TIME, 3723000), arrow::utf8()));
    ASSERT_EQ("01:02:03.0", literal.GetValue<std::string>());
    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<CastExecutor>> to_time,
                         FieldMappingBuilder::CreateDataCastExecutors(fields, string_fields));
    ASSERT_EQ(to_time.size(), 1);
    ASSERT_TRUE(to_time[0]);
}

TEST_F(FieldMappingTest, GeospatialCastAndPredicateMapping) {
    ASSERT_OK_AND_ASSIGN(auto geom, GeospatialType::GeometryField("geo"));
    ASSERT_OK_AND_ASSIGN(auto geog, GeospatialType::GeographyField("geo"));
    ASSERT_OK_AND_ASSIGN(auto crs, GeospatialType::GeometryField("geo", "EPSG:3857"));
    ASSERT_OK_AND_ASSIGN(auto same, GeospatialType::GeometryField("geo", "ogc:crs84"));
    ASSERT_OK(
        FieldMappingBuilder::CreateDataCastExecutors({DataField(0, same)}, {DataField(0, geom)}));
    for (const auto& other :
         {geog, crs, arrow::field("geo", arrow::binary()), arrow::field("geo", arrow::utf8())}) {
        ASSERT_NOK_WITH_MSG(FieldMappingBuilder::CreateDataCastExecutors({DataField(0, other)},
                                                                         {DataField(0, geom)}),
                            "Incompatible geospatial type change");
        std::vector<DataField> source = {DataField(0, arrow::field("arr", arrow::list(other)))};
        std::vector<DataField> target = {DataField(0, arrow::field("arr", arrow::list(geom)))};
        ASSERT_NOK(FieldMappingBuilder::CreateDataCastExecutors(source, target));
        auto schema = DataField::ConvertDataFieldsToArrowSchema(target);
        ASSERT_OK_AND_ASSIGN(auto builder,
                             FieldMappingBuilder::Create(schema, schema, {}, nullptr));
        ASSERT_NOK_WITH_MSG(builder->CreateFieldMapping(source), "Incompatible geospatial type");
    }
    ASSERT_OK_AND_ASSIGN(auto cast, CastExecutorFactory::GetCastExecutorFactory()->GetCastExecutor(
                                        DataField(0, geom), FieldType::STRING));
    ASSERT_FALSE(cast);

    auto predicate = PredicateBuilder::IsNull(0, "geo", FieldType::GEOGRAPHY);
    ASSERT_OK_AND_ASSIGN(auto reconstructed,
                         FieldMappingBuilder::ReconstructPredicateWithDataFields(
                             predicate, {{"geo", DataField(7, geog)}},
                             {{7, {3, DataField(7, geog->WithName("previous_geo"))}}}));
    ASSERT_TRUE(reconstructed);
    auto leaf = std::dynamic_pointer_cast<LeafPredicate>(reconstructed.value());
    ASSERT_TRUE(leaf);
    ASSERT_EQ(leaf->FieldName(), "previous_geo");
    ASSERT_EQ(leaf->FieldIndex(), 3);
    ASSERT_EQ(leaf->GetFieldType(), FieldType::GEOGRAPHY);
    ASSERT_NOK_WITH_MSG(
        FieldMappingBuilder::ReconstructPredicateWithDataFields(
            predicate, {{"geo", DataField(7, geog)}}, {{7, {3, DataField(7, crs)}}}),
        "Incompatible geospatial type change");
    ASSERT_OK_AND_ASSIGN(auto full_text,
                         PredicateBuilder::FullTextMatch(
                             0, FieldType::BINARY,
                             std::make_shared<FullTextMatch>("geo", R"({"match":{"query":"a"}})")));
    ASSERT_NOK_WITH_MSG(
        FieldMappingBuilder::ReconstructPredicateWithDataFields(
            full_text, {{"geo", DataField(7, geog)}}, {{7, {3, DataField(7, geog)}}}),
        "FullTextMatch field 'geo' must have STRING or BINARY type");
}

TEST_F(FieldMappingTest, TestWideSchemaFieldMapping) {
    constexpr int32_t kNumCols = 1024;
    constexpr int32_t kProjectedCols = 50;

    std::vector<DataField> table_fields;
    table_fields.reserve(kNumCols);
    for (int32_t i = 0; i < kNumCols; ++i) {
        table_fields.emplace_back(i, arrow::field(fmt::format("c{}", i), arrow::int64()));
    }
    std::vector<DataField> read_fields;
    read_fields.reserve(kProjectedCols + 1);
    read_fields.push_back(SpecialFields::SequenceNumber());
    for (int32_t i = 0; i < kProjectedCols - 1; ++i) {
        int32_t col_idx = (i * kNumCols) / (kProjectedCols - 1);
        read_fields.push_back(table_fields[col_idx]);
    }
    // Include one non-existent field to verify non_exist_field_info as well.
    read_fields.emplace_back(kNumCols + 100, arrow::field("missing_col", arrow::int64()));

    auto read_schema = DataField::ConvertDataFieldsToArrowSchema(read_fields);
    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<Predicate> predicate,
        PredicateBuilder::And(
            {PredicateBuilder::Equal(1, "c0", FieldType::BIGINT, Literal(static_cast<int64_t>(42))),
             PredicateBuilder::Equal(2, read_fields[2].Name(), FieldType::BIGINT,
                                     Literal(static_cast<int64_t>(99)))}));

    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<FieldMappingBuilder> builder,
        FieldMappingBuilder::Create(read_schema, read_schema, /*partition_keys=*/{}, predicate));

    std::vector<DataField> prefix_fields = {SpecialFields::SequenceNumber(),
                                            SpecialFields::ValueKind()};
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FieldMapping> mapping,
                         builder->CreateFieldMappingWithPrefixFields(prefix_fields, table_fields));

    ASSERT_FALSE(mapping->partition_info.has_value());
    ASSERT_TRUE(mapping->non_exist_field_info.has_value());
    ASSERT_EQ(1u, mapping->non_exist_field_info->non_exist_read_schema.size());
    ASSERT_EQ(1u, mapping->non_exist_field_info->idx_in_target_read_schema.size());
    ASSERT_EQ("missing_col", mapping->non_exist_field_info->non_exist_read_schema[0].Name());
    ASSERT_EQ(kNumCols + 100, mapping->non_exist_field_info->non_exist_read_schema[0].Id());
    ASSERT_EQ(kProjectedCols, mapping->non_exist_field_info->idx_in_target_read_schema[0]);

    const NonPartitionInfo& non_part = mapping->non_partition_info;
    ASSERT_EQ(static_cast<size_t>(kProjectedCols), non_part.non_partition_read_schema.size());
    ASSERT_EQ(static_cast<size_t>(kProjectedCols), non_part.non_partition_data_schema.size());
    ASSERT_EQ(static_cast<size_t>(kProjectedCols), non_part.idx_in_target_read_schema.size());
    ASSERT_EQ(static_cast<size_t>(kProjectedCols), non_part.cast_executors.size());

    // Independent concrete target/physical checks for projected columns (not merely comparing
    // CreateFieldMappingWithPrefixFields against CreateFieldMapping which delegates to it).
    ASSERT_EQ(SpecialFields::SequenceNumber().Name(), non_part.non_partition_read_schema[0].Name());
    ASSERT_EQ(SpecialFields::SequenceNumber().Id(), non_part.non_partition_data_schema[0].Id());
    ASSERT_EQ(0, non_part.idx_in_target_read_schema[0]);
    ASSERT_EQ("c0", non_part.non_partition_read_schema[1].Name());
    ASSERT_EQ(0, non_part.non_partition_data_schema[1].Id());
    ASSERT_EQ(1, non_part.idx_in_target_read_schema[1]);
    ASSERT_EQ("c20", non_part.non_partition_read_schema[2].Name());
    ASSERT_EQ(20, non_part.non_partition_data_schema[2].Id());
    ASSERT_EQ(2, non_part.idx_in_target_read_schema[2]);
    ASSERT_EQ("c1003", non_part.non_partition_read_schema[kProjectedCols - 1].Name());
    ASSERT_EQ(1003, non_part.non_partition_data_schema[kProjectedCols - 1].Id());
    ASSERT_EQ(kProjectedCols - 1, non_part.idx_in_target_read_schema[kProjectedCols - 1]);
    for (int32_t i = 0; i < kProjectedCols; ++i) {
        ASSERT_EQ(read_fields[i], non_part.non_partition_read_schema[i]);
        ASSERT_EQ(read_fields[i], non_part.non_partition_data_schema[i]);
        ASSERT_EQ(i, non_part.idx_in_target_read_schema[i]);
        ASSERT_EQ(nullptr, non_part.cast_executors[i]);
    }

    // With 2 prefix fields (_SEQUENCE_NUMBER, _VALUE_KIND), c0 is at physical index 2 and c20 is
    // at physical index 22.
    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<Predicate> expected_prefix_filter,
        PredicateBuilder::And(
            {PredicateBuilder::Equal(2, "c0", FieldType::BIGINT, Literal(static_cast<int64_t>(42))),
             PredicateBuilder::Equal(22, "c20", FieldType::BIGINT,
                                     Literal(static_cast<int64_t>(99)))}));
    ASSERT_TRUE(non_part.non_partition_filter);
    ASSERT_EQ(*expected_prefix_filter, *non_part.non_partition_filter);

    // Also verify equivalence with CreateFieldMapping on concatenated fields.
    std::vector<DataField> file_fields;
    file_fields.reserve(kNumCols + 2);
    file_fields.insert(file_fields.end(), prefix_fields.begin(), prefix_fields.end());
    file_fields.insert(file_fields.end(), table_fields.begin(), table_fields.end());
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FieldMapping> concat_mapping,
                         builder->CreateFieldMapping(file_fields));
    CheckNonPartitionInfo(mapping->non_partition_info, concat_mapping->non_partition_info);
    CheckNonExistFieldInfo(mapping->non_exist_field_info.value(),
                           concat_mapping->non_exist_field_info.value());

    // Regression check for the public CreateDataFilters(data_fields) overload on wide schemas.
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> data_filters,
                         builder->CreateDataFilters(file_fields));
    ASSERT_TRUE(data_filters);
    ASSERT_EQ(*expected_prefix_filter, *data_filters);

    // Verify public CreateDataFilters handles partition exclusion, column rename, and missing
    // fields on a wide schema.
    std::vector<DataField> evolved_data_fields = table_fields;
    const int32_t second_col_id = read_fields[2].Id();
    ASSERT_EQ(20, second_col_id);
    evolved_data_fields[second_col_id] =
        DataField(second_col_id, arrow::field("renamed_col", arrow::int64()));
    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<Predicate> evolved_predicate,
        PredicateBuilder::And(
            {PredicateBuilder::Equal(1, "c0", FieldType::BIGINT, Literal(static_cast<int64_t>(42))),
             PredicateBuilder::Equal(2, read_fields[2].Name(), FieldType::BIGINT,
                                     Literal(static_cast<int64_t>(99))),
             PredicateBuilder::Equal(kProjectedCols, "missing_col", FieldType::BIGINT,
                                     Literal(static_cast<int64_t>(7)))}));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FieldMappingBuilder> evolved_builder,
                         FieldMappingBuilder::Create(read_schema, read_schema,
                                                     /*partition_keys=*/{"c0"}, evolved_predicate));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> evolved_filters,
                         evolved_builder->CreateDataFilters(evolved_data_fields));
    auto expected_evolved_filter = PredicateBuilder::Equal(
        second_col_id, "renamed_col", FieldType::BIGINT, Literal(static_cast<int64_t>(99)));
    ASSERT_TRUE(evolved_filters);
    ASSERT_EQ(*evolved_filters, *expected_evolved_filter);
    auto evolved_leaf = std::dynamic_pointer_cast<LeafPredicateImpl>(evolved_filters);
    ASSERT_TRUE(evolved_leaf);
    ASSERT_EQ(20, evolved_leaf->FieldIndex());
    ASSERT_EQ("renamed_col", evolved_leaf->FieldName());
}

TEST_F(FieldMappingTest, TestRecursivelyPrunedEmptyStructMappedToNonExist) {
    auto make_nested_field = [](const std::string& name,
                                const std::shared_ptr<arrow::DataType>& type, int32_t field_id) {
        return DataField::ConvertDataFieldToArrowField(
            DataField(field_id, arrow::field(name, type)));
    };

    // File schema: (id: int32, s: struct<a: struct<x: int32>>)
    // Read schema: (id: int32, s: struct<a: struct<>>)
    // NestedProjectionUtils::PruneDataType recursively prunes `s` to nullopt, so `s` must be
    // placed in non_exist_field_info rather than dropped from both exist and non_exist.
    auto data_inner_a = arrow::struct_({make_nested_field("x", arrow::int32(), 3)});
    auto data_s_type = arrow::struct_({make_nested_field("a", data_inner_a, 2)});
    auto read_inner_a = arrow::struct_({});
    auto read_s_type = arrow::struct_({make_nested_field("a", read_inner_a, 2)});

    DataField id_field(0, arrow::field("id", arrow::int32()));
    DataField data_s_field(1, arrow::field("s", data_s_type));
    DataField read_s_field(1, arrow::field("s", read_s_type));

    {
        std::vector<DataField> data_fields = {id_field, data_s_field};
        std::vector<DataField> read_fields = {id_field, read_s_field};
        auto read_schema = DataField::ConvertDataFieldsToArrowSchema(read_fields);
        ASSERT_OK_AND_ASSIGN(
            std::unique_ptr<FieldMappingBuilder> builder,
            FieldMappingBuilder::Create(read_schema, read_schema, /*partition_keys=*/{},
                                        /*predicate=*/nullptr));
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<FieldMapping> mapping,
                             builder->CreateFieldMapping(data_fields));

        ASSERT_FALSE(mapping->partition_info.has_value());
        NonPartitionInfo expected_non_part;
        expected_non_part.non_partition_read_schema = {id_field};
        expected_non_part.non_partition_data_schema = {id_field};
        expected_non_part.idx_in_target_read_schema = {0};
        CheckNonPartitionInfo(mapping->non_partition_info, expected_non_part);

        ASSERT_TRUE(mapping->non_exist_field_info.has_value());
        NonExistFieldInfo expected_non_exist;
        expected_non_exist.non_exist_read_schema = {read_s_field};
        expected_non_exist.idx_in_target_read_schema = {1};
        CheckNonExistFieldInfo(mapping->non_exist_field_info.value(), expected_non_exist);
    }

    // With column reordering: file schema is (id, tag, s), read schema is (s, tag, id).
    {
        DataField tag_field(4, arrow::field("tag", arrow::utf8()));
        std::vector<DataField> data_fields = {id_field, tag_field, data_s_field};
        std::vector<DataField> read_fields = {read_s_field, tag_field, id_field};
        auto read_schema = DataField::ConvertDataFieldsToArrowSchema(read_fields);
        ASSERT_OK_AND_ASSIGN(
            std::unique_ptr<FieldMappingBuilder> builder,
            FieldMappingBuilder::Create(read_schema, read_schema, /*partition_keys=*/{},
                                        /*predicate=*/nullptr));
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<FieldMapping> mapping,
                             builder->CreateFieldMapping(data_fields));

        ASSERT_FALSE(mapping->partition_info.has_value());
        NonPartitionInfo expected_non_part;
        expected_non_part.non_partition_read_schema = {id_field, tag_field};
        expected_non_part.non_partition_data_schema = {id_field, tag_field};
        expected_non_part.idx_in_target_read_schema = {2, 1};
        CheckNonPartitionInfo(mapping->non_partition_info, expected_non_part);

        ASSERT_TRUE(mapping->non_exist_field_info.has_value());
        NonExistFieldInfo expected_non_exist;
        expected_non_exist.non_exist_read_schema = {read_s_field};
        expected_non_exist.idx_in_target_read_schema = {0};
        CheckNonExistFieldInfo(mapping->non_exist_field_info.value(), expected_non_exist);
    }

    // Direct top-level empty struct (s: struct<>) against non-empty file struct also maps to
    // non_exist_field_info, while empty-against-empty stays in exist_field_info.
    {
        DataField top_empty_s(1, arrow::field("s", arrow::struct_({})));
        auto read_schema = DataField::ConvertDataFieldsToArrowSchema({id_field, top_empty_s});
        ASSERT_OK_AND_ASSIGN(
            std::unique_ptr<FieldMappingBuilder> builder,
            FieldMappingBuilder::Create(read_schema, read_schema, /*partition_keys=*/{},
                                        /*predicate=*/nullptr));
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<FieldMapping> pruned_mapping,
                             builder->CreateFieldMapping({id_field, data_s_field}));
        ASSERT_TRUE(pruned_mapping->non_exist_field_info.has_value());
        NonExistFieldInfo expected_non_exist;
        expected_non_exist.non_exist_read_schema = {top_empty_s};
        expected_non_exist.idx_in_target_read_schema = {1};
        CheckNonExistFieldInfo(pruned_mapping->non_exist_field_info.value(), expected_non_exist);

        ASSERT_OK_AND_ASSIGN(std::unique_ptr<FieldMapping> same_empty_mapping,
                             builder->CreateFieldMapping({id_field, top_empty_s}));
        ASSERT_FALSE(same_empty_mapping->non_exist_field_info.has_value());
        ASSERT_EQ(2u, same_empty_mapping->non_partition_info.idx_in_target_read_schema.size());
    }
}

}  // namespace paimon::test
