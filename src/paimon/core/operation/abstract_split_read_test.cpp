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

#include "paimon/core/operation/abstract_split_read.h"

#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <utility>
#include <vector>

#include "arrow/type.h"
#include "arrow/type_fwd.h"
#include "arrow/util/key_value_metadata.h"
#include "gtest/gtest.h"
#include "paimon/common/data/variant/variant_access_utils.h"
#include "paimon/common/data/variant/variant_type_utils.h"
#include "paimon/common/table/special_fields.h"
#include "paimon/common/types/data_field.h"
#include "paimon/core/io/data_file_meta.h"
#include "paimon/core/operation/data_evolution_split_read.h"
#include "paimon/core/operation/internal_read_context.h"
#include "paimon/core/operation/raw_file_split_read.h"
#include "paimon/core/stats/simple_stats.h"
#include "paimon/memory/bytes.h"
#include "paimon/memory/memory_pool.h"
#include "paimon/predicate/literal.h"
#include "paimon/predicate/predicate_builder.h"
#include "paimon/read_context.h"
#include "paimon/testing/mock/mock_file_batch_reader.h"
#include "paimon/testing/utils/testharness.h"

namespace paimon::test {
namespace {

class CountingSchemaFileBatchReader : public MockFileBatchReader {
 public:
    CountingSchemaFileBatchReader(const std::shared_ptr<arrow::DataType>& file_schema,
                                  int32_t* get_file_schema_calls)
        : MockFileBatchReader(/*data=*/nullptr, file_schema, /*read_batch_size=*/1),
          get_file_schema_calls_(get_file_schema_calls) {}

    Result<std::unique_ptr<::ArrowSchema>> GetFileSchema() const override {
        ++(*get_file_schema_calls_);
        return MockFileBatchReader::GetFileSchema();
    }

 private:
    int32_t* get_file_schema_calls_;
};

}  // namespace

TEST(AbstractSplitReadTest, TestNeedCompleteRowTrackingFields) {
    std::vector<DataField> data_fields = {DataField(0, arrow::field("name", arrow::utf8())),
                                          DataField(1, arrow::field("sex", arrow::utf8())),
                                          DataField(2, arrow::field("age", arrow::int32())),
                                          SpecialFields::RowId(), SpecialFields::SequenceNumber()};
    auto arrow_schema = DataField::ConvertDataFieldsToArrowSchema(data_fields);
    auto fields = arrow_schema->fields();

    ASSERT_TRUE(AbstractSplitRead::NeedCompleteRowTrackingFields(/*row_tracking_enabled=*/true,
                                                                 arrow::schema(fields)));
    ASSERT_TRUE(AbstractSplitRead::NeedCompleteRowTrackingFields(
        /*row_tracking_enabled=*/true, arrow::schema({fields[0], fields[3]})));
    ASSERT_TRUE(AbstractSplitRead::NeedCompleteRowTrackingFields(
        /*row_tracking_enabled=*/true, arrow::schema({fields[0], fields[4]})));
    ASSERT_FALSE(AbstractSplitRead::NeedCompleteRowTrackingFields(
        /*row_tracking_enabled=*/true, arrow::schema({fields[0], fields[1]})));
    ASSERT_FALSE(AbstractSplitRead::NeedCompleteRowTrackingFields(/*row_tracking_enabled=*/false,
                                                                  arrow::schema(fields)));
}

TEST(AbstractSplitReadTest, TestProjectFieldsForRowTrackingAndDataEvolution) {
    {
        // test no partition
        std::vector<DataField> fields = {DataField(0, arrow::field("name", arrow::utf8())),
                                         DataField(1, arrow::field("sex", arrow::utf8())),
                                         DataField(2, arrow::field("age", arrow::int32()))};
        ASSERT_OK_AND_ASSIGN(
            std::shared_ptr<TableSchema> table_schema,
            TableSchema::Create(/*schema_id=*/0, DataField::ConvertDataFieldsToArrowSchema(fields),
                                /*partition_keys=*/{},
                                /*primary_keys=*/{}, /*options=*/{}));

        {
            // test write_cols is std::nullopt
            ASSERT_OK_AND_ASSIGN(auto result,
                                 AbstractSplitRead::ProjectFieldsForRowTrackingAndDataEvolution(
                                     table_schema, /*write_cols=*/std::nullopt));
            std::vector<DataField> expected = fields;
            expected.push_back(SpecialFields::RowId());
            expected.push_back(SpecialFields::SequenceNumber());
            ASSERT_EQ(result, expected);
        }
        {
            // test with write_cols
            std::vector<std::string> write_cols = {"name", "age"};
            ASSERT_OK_AND_ASSIGN(auto result,
                                 AbstractSplitRead::ProjectFieldsForRowTrackingAndDataEvolution(
                                     table_schema, write_cols));
            std::vector<DataField> expected = {fields[0], fields[2], SpecialFields::RowId(),
                                               SpecialFields::SequenceNumber()};
            ASSERT_EQ(result, expected);
        }
        {
            // test with empty write_cols
            std::vector<std::string> write_cols = {};
            ASSERT_NOK_WITH_MSG(AbstractSplitRead::ProjectFieldsForRowTrackingAndDataEvolution(
                                    table_schema, write_cols),
                                "write cols cannot be empty");
        }
    }
    {
        // test with partition
        std::vector<DataField> fields = {DataField(0, arrow::field("name", arrow::utf8())),
                                         DataField(1, arrow::field("ds", arrow::utf8())),
                                         DataField(2, arrow::field("sex", arrow::utf8())),
                                         DataField(3, arrow::field("age", arrow::int32()))};
        ASSERT_OK_AND_ASSIGN(
            std::shared_ptr<TableSchema> table_schema,
            TableSchema::Create(/*schema_id=*/0, DataField::ConvertDataFieldsToArrowSchema(fields),
                                /*partition_keys=*/{"ds"},
                                /*primary_keys=*/{}, /*options=*/{}));

        {
            // test write_cols is std::nullopt
            ASSERT_OK_AND_ASSIGN(auto result,
                                 AbstractSplitRead::ProjectFieldsForRowTrackingAndDataEvolution(
                                     table_schema, /*write_cols=*/std::nullopt));
            std::vector<DataField> expected = fields;
            expected.push_back(SpecialFields::RowId());
            expected.push_back(SpecialFields::SequenceNumber());
            ASSERT_EQ(result, expected);
        }
        {
            // test with write_cols and write_cols not contain partition fields
            std::vector<std::string> write_cols = {"name", "age"};
            ASSERT_OK_AND_ASSIGN(auto result,
                                 AbstractSplitRead::ProjectFieldsForRowTrackingAndDataEvolution(
                                     table_schema, write_cols));
            std::vector<DataField> expected = {fields[0], fields[3], fields[1],
                                               SpecialFields::RowId(),
                                               SpecialFields::SequenceNumber()};
            ASSERT_EQ(result, expected);
        }
        {
            // test with write_cols and write_cols contain partition fields
            std::vector<std::string> write_cols = {"age", "name", "ds"};
            ASSERT_OK_AND_ASSIGN(auto result,
                                 AbstractSplitRead::ProjectFieldsForRowTrackingAndDataEvolution(
                                     table_schema, write_cols));
            std::vector<DataField> expected = {fields[3], fields[0], fields[1],
                                               SpecialFields::RowId(),
                                               SpecialFields::SequenceNumber()};
            ASSERT_EQ(result, expected);
        }
        {
            // test with write_cols and write_cols contain row tracking fields
            std::vector<std::string> write_cols = {
                "age",
                "name",
                SpecialFields::RowId().Name(),
                SpecialFields::SequenceNumber().Name(),
            };
            ASSERT_OK_AND_ASSIGN(auto result,
                                 AbstractSplitRead::ProjectFieldsForRowTrackingAndDataEvolution(
                                     table_schema, write_cols));
            std::vector<DataField> expected = {fields[3], fields[0], fields[1],
                                               SpecialFields::RowId(),
                                               SpecialFields::SequenceNumber()};
            ASSERT_EQ(result, expected);
        }
        {
            // test with empty write_cols
            std::vector<std::string> write_cols = {};
            ASSERT_NOK_WITH_MSG(AbstractSplitRead::ProjectFieldsForRowTrackingAndDataEvolution(
                                    table_schema, write_cols),
                                "write cols cannot be empty");
        }
    }
}

TEST(AbstractSplitReadTest, TestHasFileIndex) {
    ASSERT_FALSE(AbstractSplitRead::HasFileIndex(nullptr));

    auto make_file_meta =
        [](const std::vector<std::optional<std::string>>& extra_files,
           const std::shared_ptr<Bytes>& embedded_index) -> Result<std::shared_ptr<DataFileMeta>> {
        return DataFileMeta::ForAppend("data-0.parquet", /*file_size=*/128, /*row_count=*/10,
                                       SimpleStats::EmptyStats(), /*min_sequence_number=*/0,
                                       /*max_sequence_number=*/9, /*schema_id=*/0, extra_files,
                                       embedded_index, /*file_source=*/std::nullopt,
                                       /*value_stats_cols=*/std::nullopt,
                                       /*external_path=*/std::nullopt,
                                       /*first_row_id=*/std::nullopt,
                                       /*write_cols=*/std::nullopt);
    };

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<DataFileMeta> plain_file, make_file_meta({}, nullptr));
    ASSERT_FALSE(AbstractSplitRead::HasFileIndex(plain_file));

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<DataFileMeta> embedded_index_file,
                         make_file_meta({}, Bytes::EmptyBytes()));
    ASSERT_TRUE(AbstractSplitRead::HasFileIndex(embedded_index_file));

    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<DataFileMeta> non_index_extra_file,
        make_file_meta({std::nullopt, "data-0.parquet.lookup", "index.parquet"}, nullptr));
    ASSERT_FALSE(AbstractSplitRead::HasFileIndex(non_index_extra_file));

    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<DataFileMeta> sidecar_index_file,
        make_file_meta({std::nullopt, "data-0.parquet.lookup", "data-0.parquet.index"}, nullptr));
    ASSERT_TRUE(AbstractSplitRead::HasFileIndex(sidecar_index_file));
}

TEST(AbstractSplitReadTest, TestApplyShreddingReaderFastPath) {
    auto pool = GetDefaultPool();
    auto table_arrow_schema = arrow::schema({arrow::field("id", arrow::int32())});
    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<TableSchema> table_schema,
        TableSchema::Create(/*schema_id=*/0, table_arrow_schema, /*partition_keys=*/{},
                            /*primary_keys=*/{}, /*options=*/{}));
    ReadContextBuilder builder("unused");
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<ReadContext> read_context, builder.Finish());
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<InternalReadContext> internal_context,
                         InternalReadContext::Create(read_context, table_schema, /*options=*/{}));
    RawFileSplitRead split_read(/*path_factory=*/nullptr, internal_context, pool,
                                /*executor=*/nullptr);

    auto run_case = [&](const std::shared_ptr<arrow::Schema>& file_schema,
                        const std::shared_ptr<arrow::Schema>& read_schema, int32_t expected_calls) {
        int32_t get_file_schema_calls = 0;
        std::unique_ptr<FileBatchReader> reader = std::make_unique<CountingSchemaFileBatchReader>(
            arrow::struct_(file_schema->fields()), &get_file_schema_calls);
        using ShreddingResult = std::pair<std::unique_ptr<FileBatchReader>, std::set<int32_t>>;
        ASSERT_OK_AND_ASSIGN(ShreddingResult result, split_read.ApplyShreddingReaderIfNeeded(
                                                         std::move(reader), read_schema));
        ASSERT_TRUE(result.first);
        ASSERT_EQ(expected_calls, get_file_schema_calls);
    };

    // Plain scalars and non-MAP/non-Variant nested types skip GetFileSchema().
    auto plain_schema = arrow::schema({
        arrow::field("id", arrow::int32()),
        arrow::field("name", arrow::utf8()),
        arrow::field("nested", arrow::struct_({arrow::field("a", arrow::int64())})),
        arrow::field("items", arrow::list(arrow::int32())),
    });
    ASSERT_NO_FATAL_FAILURE(run_case(plain_schema, plain_schema, /*expected_calls=*/0));
    ASSERT_NO_FATAL_FAILURE(run_case(plain_schema, /*read_schema=*/nullptr, /*expected_calls=*/0));

    // MAP projection inspects the file schema for shared-shredding metadata.
    auto map_schema = arrow::schema({
        arrow::field("id", arrow::int32()),
        arrow::field("attrs", arrow::map(arrow::utf8(), arrow::int32())),
    });
    ASSERT_NO_FATAL_FAILURE(run_case(map_schema, map_schema, /*expected_calls=*/1));

    // Nested MAP inside STRUCT and LIST also inspects the file schema.
    auto map_in_struct_schema = arrow::schema({
        arrow::field("wrap", arrow::struct_({arrow::field(
                                 "attrs", arrow::map(arrow::utf8(), arrow::int32()))})),
    });
    ASSERT_NO_FATAL_FAILURE(
        run_case(map_in_struct_schema, map_in_struct_schema, /*expected_calls=*/1));

    auto map_in_list_schema = arrow::schema({
        arrow::field("items", arrow::list(arrow::map(arrow::utf8(), arrow::int32()))),
    });
    ASSERT_NO_FATAL_FAILURE(run_case(map_in_list_schema, map_in_list_schema, /*expected_calls=*/1));

    // Top-level VARIANT projection inspects the file schema.
    auto variant_schema = arrow::schema({
        arrow::field("id", arrow::int32()),
        VariantTypeUtils::ToArrowField("payload"),
    });
    ASSERT_NO_FATAL_FAILURE(run_case(variant_schema, variant_schema, /*expected_calls=*/1));

    // Nested VARIANT inside STRUCT, LARGE_LIST, and FIXED_SIZE_LIST inspects the file schema.
    auto nested_variant_schema = arrow::schema({
        arrow::field("wrap", arrow::struct_({VariantTypeUtils::ToArrowField("payload")})),
    });
    ASSERT_NO_FATAL_FAILURE(
        run_case(nested_variant_schema, nested_variant_schema, /*expected_calls=*/1));

    auto variant_in_large_list_schema = arrow::schema({
        arrow::field("items", arrow::large_list(VariantTypeUtils::ToArrowField("payload"))),
    });
    ASSERT_NO_FATAL_FAILURE(run_case(variant_in_large_list_schema, variant_in_large_list_schema,
                                     /*expected_calls=*/1));

    auto variant_in_fixed_size_list_schema = arrow::schema({
        arrow::field("items", arrow::fixed_size_list(VariantTypeUtils::ToArrowField("payload"), 2)),
    });
    ASSERT_NO_FATAL_FAILURE(run_case(variant_in_fixed_size_list_schema,
                                     variant_in_fixed_size_list_schema, /*expected_calls=*/1));

    // Variant-access projection inspects the file schema.
    auto variant_access_schema = arrow::schema({
        arrow::field("payload", arrow::struct_({arrow::field("k", arrow::int32())
                                                    ->WithMetadata(arrow::key_value_metadata(
                                                        {DataField::DESCRIPTION},
                                                        {VariantAccessUtils::BuildVariantMetadata(
                                                            "$.k", false, "UTC")}))})),
    });
    ASSERT_NO_FATAL_FAILURE(run_case(variant_schema, variant_access_schema, /*expected_calls=*/1));

    // Map shared-shredding selected-key access projection inspects the file schema (both top-level
    // and nested inside STRUCT).
    auto map_access_file_schema = DataField::ConvertDataFieldsToArrowSchema({
        DataField(0, arrow::field("attrs", arrow::map(arrow::utf8(), arrow::int32()))),
    });
    auto map_access_read_schema = DataField::ConvertDataFieldsToArrowSchema({
        DataField(0, arrow::field("attrs", arrow::struct_({arrow::field("k1", arrow::int32())}))
                         ->WithMetadata(
                             arrow::key_value_metadata({DataField::MAP_SELECTED_KEYS}, {"k1"}))),
    });
    ASSERT_NO_FATAL_FAILURE(
        run_case(map_access_file_schema, map_access_read_schema, /*expected_calls=*/1));

    auto nested_map_access_read_schema = arrow::schema({
        arrow::field("wrap", arrow::struct_({arrow::field("attrs", arrow::struct_({arrow::field(
                                                                       "k1", arrow::int32())}))
                                                 ->WithMetadata(arrow::key_value_metadata(
                                                     {DataField::MAP_SELECTED_KEYS}, {"k1"}))})),
    });
    ASSERT_NO_FATAL_FAILURE(
        run_case(map_in_struct_schema, nested_map_access_read_schema, /*expected_calls=*/1));
}

TEST(AbstractSplitReadTest, TestApplyIndexAndDvReaderWithNullDataSchema) {
    auto pool = GetDefaultPool();
    auto read_schema = arrow::schema({arrow::field("id", arrow::int32())});
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<TableSchema> table_schema,
                         TableSchema::Create(/*schema_id=*/0, read_schema, /*partition_keys=*/{},
                                             /*primary_keys=*/{}, /*options=*/{}));
    ReadContextBuilder builder("unused");
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<ReadContext> read_context, builder.Finish());
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<InternalReadContext> internal_context,
                         InternalReadContext::Create(read_context, table_schema, /*options=*/{}));

    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<DataFileMeta> indexed_file,
        DataFileMeta::ForAppend("data-0.parquet", /*file_size=*/128, /*row_count=*/10,
                                SimpleStats::EmptyStats(), /*min_sequence_number=*/0,
                                /*max_sequence_number=*/9, /*schema_id=*/0, /*extra_files=*/{},
                                /*embedded_index=*/Bytes::EmptyBytes(),
                                /*file_source=*/std::nullopt, /*value_stats_cols=*/std::nullopt,
                                /*external_path=*/std::nullopt, /*first_row_id=*/std::nullopt,
                                /*write_cols=*/std::nullopt));
    auto predicate =
        PredicateBuilder::Equal(/*field_index=*/0, /*field_name=*/"id", FieldType::INT, Literal(1));

    // Both AbstractSplitRead and DataEvolutionSplitRead must guard data_schema != nullptr even
    // when predicate is set, file-index read is enabled, and the file carries a file index.
    RawFileSplitRead raw_split_read(/*path_factory=*/nullptr, internal_context, pool,
                                    /*executor=*/nullptr);
    {
        auto mock_reader = std::make_unique<MockFileBatchReader>(
            /*data=*/nullptr, arrow::struct_(read_schema->fields()), /*read_batch_size=*/1);
        ASSERT_OK_AND_ASSIGN(
            std::unique_ptr<FileBatchReader> result,
            raw_split_read.ApplyIndexAndDvReaderIfNeeded(
                std::move(mock_reader), indexed_file, /*data_schema=*/nullptr, read_schema,
                predicate, /*dv_factory=*/nullptr, /*row_ranges=*/std::nullopt,
                /*data_file_path_factory=*/nullptr, /*file_index_options=*/{}));
        ASSERT_TRUE(result);
    }

    DataEvolutionSplitRead de_split_read(/*path_factory=*/nullptr, internal_context, pool,
                                         /*executor=*/nullptr);
    {
        auto mock_reader = std::make_unique<MockFileBatchReader>(
            /*data=*/nullptr, arrow::struct_(read_schema->fields()), /*read_batch_size=*/1);
        ASSERT_OK_AND_ASSIGN(
            std::unique_ptr<FileBatchReader> result,
            de_split_read.ApplyIndexAndDvReaderIfNeeded(
                std::move(mock_reader), indexed_file, /*data_schema=*/nullptr, read_schema,
                predicate, /*dv_factory=*/nullptr, /*row_ranges=*/std::nullopt,
                /*data_file_path_factory=*/nullptr, /*file_index_options=*/{}));
        ASSERT_TRUE(result);
    }
}

}  // namespace paimon::test
