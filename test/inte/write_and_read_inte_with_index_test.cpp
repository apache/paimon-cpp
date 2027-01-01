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

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <iostream>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

#include "arrow/api.h"
#include "arrow/array/array_base.h"
#include "arrow/c/abi.h"
#include "arrow/c/bridge.h"
#include "arrow/ipc/json_simple.h"
#include "gtest/gtest.h"
#include "paimon/append/append_file_index_write.h"
#include "paimon/common/data/binary_row.h"
#include "paimon/common/factories/io_hook.h"
#include "paimon/common/file_index/bitmap/bitmap_file_index.h"
#include "paimon/common/file_index/bitmap/bitmap_file_index_factory.h"
#include "paimon/common/file_index/bloomfilter/bloom_filter_file_index_factory.h"
#include "paimon/common/file_index/bsi/bit_slice_index_bitmap_file_index_factory.h"
#include "paimon/common/file_index/file_index_format_utils.h"
#include "paimon/common/table/special_fields.h"
#include "paimon/common/types/data_field.h"
#include "paimon/common/utils/arrow/arrow_utils.h"
#include "paimon/common/utils/checked_cast.h"
#include "paimon/common/utils/path_util.h"
#include "paimon/common/utils/scope_guard.h"
#include "paimon/core/deletionvectors/bitmap_deletion_vector.h"
#include "paimon/core/deletionvectors/deletion_vector_index_file_writer.h"
#include "paimon/core/index/index_file_meta.h"
#include "paimon/core/io/data_file_meta.h"
#include "paimon/core/manifest/file_source.h"
#include "paimon/core/stats/simple_stats.h"
#include "paimon/core/table/source/data_split_impl.h"
#include "paimon/core/table/source/deletion_file.h"
#include "paimon/data/timestamp.h"
#include "paimon/defs.h"
#include "paimon/factories/factory_creator.h"
#include "paimon/file_index/file_index_format.h"
#include "paimon/file_index/file_index_reader.h"
#include "paimon/file_index/file_index_writer.h"
#include "paimon/file_index/file_indexer.h"
#include "paimon/file_index/file_indexer_factory.h"
#include "paimon/fs/file_system.h"
#include "paimon/fs/local/local_file_system.h"
#include "paimon/io/byte_array_input_stream.h"
#include "paimon/memory/bytes.h"
#include "paimon/memory/memory_pool.h"
#include "paimon/metrics.h"
#include "paimon/predicate/full_text_match.h"
#include "paimon/predicate/full_text_search.h"
#include "paimon/predicate/function.h"
#include "paimon/predicate/literal.h"
#include "paimon/predicate/predicate_builder.h"
#include "paimon/predicate/vector_search.h"
#include "paimon/read_context.h"
#include "paimon/reader/batch_reader.h"
#include "paimon/record_batch.h"
#include "paimon/result.h"
#include "paimon/scan_context.h"
#include "paimon/status.h"
#include "paimon/table/source/plan.h"
#include "paimon/table/source/table_read.h"
#include "paimon/table/source/table_scan.h"
#include "paimon/testing/mock/mock_index_path_factory.h"
#include "paimon/testing/mock/mock_search_file_index.h"
#include "paimon/testing/utils/io_exception_helper.h"
#include "paimon/testing/utils/read_result_collector.h"
#include "paimon/testing/utils/test_helper.h"
#include "paimon/testing/utils/testharness.h"
#include "paimon/utils/roaring_bitmap32.h"

namespace paimon {
class DataSplit;
class Predicate;
}  // namespace paimon

namespace paimon::test {
enum class IndexDataSource { CppV1, CppV2, Java };

constexpr char kBitmapData[] = R"([
    ["Alice", 10, 1, 11.1], ["Bob", 10, 1, 12.1],
    ["Emily", 10, 0, 13.1], ["Tony", 10, 0, 14.1],
    ["Lucy", 20, 1, 15.1], ["Bob", 10, 1, 16.1],
    ["Tony", 20, 0, 17.1], ["Alice", 20, null, 18.1]
])";

constexpr char kNumericData[] = R"([
    ["Alice", 100, -2, 11.1, 1745542802000123000],
    ["Bob", 200, -3, 12.1, 1745542902000123000],
    ["Emily", 300, 1, 13.1, 1745542602000123000],
    ["Tony", 50, 1, 14.1, -1744877000],
    ["Lucy", 500, -1, 15.1, -1764877000],
    ["Bob", 100, 2, 16.1, null],
    ["Tony", null, -2, 17.1, 1745542802000123001],
    ["Alice", 20, null, 18.1, -1724877000]
])";

constexpr char kRangeBitmapData[] = R"([
    [17, 100, 1.1, 11.11, 19739, "row0"],
    [3, 200, 2.2, 22.22, 19725, "row1"],
    [5, 300, 3.3, 33.33, 19727, "row2"],
    [7, 400, 4.4, 44.44, 19729, "row3"],
    [9, 500, 5.5, 55.55, 19731, "row4"],
    [null, null, null, null, null, null],
    [null, null, null, null, null, "null_row"],
    [10, 600, 6.6, 66.66, 19732, "row7"]
])";

class WriteAndReadInteWithIndexTest
    : public testing::Test,
      public ::testing::WithParamInterface<std::tuple<std::string, bool, IndexDataSource>> {
 public:
    void SetUp() override {
        pool_ = GetDefaultPool();
        std::tie(file_format_, enable_prefetch_, data_source_) = GetParam();
        if (data_source_ != IndexDataSource::Java) {
            dir_ = UniqueTestDirectory::Create();
            embedded_index_ = RandomNumber(0, 1) == 0;
            RecordProperty("index_storage", embedded_index_ ? "embedded" : "external");
        }
        auto factory = std::make_unique<MockFullTextSearchFileIndexFactory>(statistics_);
        FactoryCreator::GetInstance()->Register(statistics_index_type_, factory.release());
    }
    void TearDown() override {
        FactoryCreator::GetInstance()->TEST_Unregister(statistics_index_type_);
    }

    void CheckResult(const std::string& table_path,
                     const std::vector<std::shared_ptr<Split>> splits,
                     const std::shared_ptr<Predicate>& predicate,
                     const std::shared_ptr<arrow::ChunkedArray>& expected_array,
                     bool precise_file_index_evaluate = false) const {
        ReadContextBuilder context_builder(table_path);
        context_builder.AddOption("read.batch-size", "2")
            .AddOption("test.enable-adaptive-prefetch-strategy", "false")
            .SetPredicate(predicate)
            .EnableLateMaterializing(false)
            .EnablePreciseFileIndexEvaluate(precise_file_index_evaluate);
        if (enable_prefetch_) {
            context_builder.EnablePrefetch(true).SetPrefetchBatchCount(3);
        }
        ASSERT_OK_AND_ASSIGN(auto read_context, context_builder.Finish());
        ASSERT_OK_AND_ASSIGN(auto table_read, TableRead::Create(std::move(read_context)));
        ASSERT_OK_AND_ASSIGN(auto batch_reader, table_read->CreateReader(splits));

        ASSERT_OK_AND_ASSIGN(auto result_array,
                             ReadResultCollector::CollectResult(std::move(batch_reader)));
        ::arrow::PrettyPrintOptions print_option;
        print_option.container_window = 100;
        if (expected_array) {
            ASSERT_TRUE(result_array->Equals(*expected_array))
                << "\nActual:" << ::arrow::PrettyPrint(*result_array, print_option, &std::cout)
                << "\nExpected:" << ::arrow::PrettyPrint(*expected_array, print_option, &std::cout);
        } else {
            ASSERT_FALSE(result_array);
        }
    }

    void CheckResultForBitmap(const std::string& path,
                              const std::shared_ptr<arrow::DataType>& arrow_data_type,
                              const std::shared_ptr<Split> split) const {
        {
            // test with non predicate
            std::shared_ptr<arrow::ChunkedArray> expected_array;
            auto array_status =
                arrow::ipc::internal::json::ChunkedArrayFromJSON(arrow_data_type, {R"([
[0, "Alice", 10, 1, 11.1],
[0, "Bob", 10, 1, 12.1],
[0, "Emily", 10, 0, 13.1],
[0, "Tony", 10, 0, 14.1],
[0, "Lucy", 20, 1, 15.1],
[0, "Bob", 10, 1, 16.1],
[0, "Tony", 20, 0, 17.1],
[0, "Alice", 20, null, 18.1]
    ])"},
                                                                 &expected_array);
            ASSERT_TRUE(array_status.ok());
            CheckResult(path, {split}, /*predicate=*/nullptr, expected_array);
        }
        {
            // test equal predicate for f0
            auto predicate =
                PredicateBuilder::Equal(/*field_index=*/0, /*field_name=*/"f0", FieldType::STRING,
                                        Literal(FieldType::STRING, "Alice", 5));
            std::shared_ptr<arrow::ChunkedArray> expected_array;
            auto array_status =
                arrow::ipc::internal::json::ChunkedArrayFromJSON(arrow_data_type, {R"([
[0, "Alice", 10, 1, 11.1],
[0, "Alice", 20, null, 18.1]
    ])"},
                                                                 &expected_array);
            ASSERT_TRUE(array_status.ok());
            CheckResult(path, {split}, predicate, expected_array);
        }
        {
            // test not equal predicate for f0
            auto predicate = PredicateBuilder::NotEqual(/*field_index=*/0, /*field_name=*/"f0",
                                                        FieldType::STRING,
                                                        Literal(FieldType::STRING, "Alice", 5));
            std::shared_ptr<arrow::ChunkedArray> expected_array;
            auto array_status =
                arrow::ipc::internal::json::ChunkedArrayFromJSON(arrow_data_type, {R"([
[0, "Bob", 10, 1, 12.1],
[0, "Emily", 10, 0, 13.1],
[0, "Tony", 10, 0, 14.1],
[0, "Lucy", 20, 1, 15.1],
[0, "Bob", 10, 1, 16.1],
[0, "Tony", 20, 0, 17.1]
    ])"},
                                                                 &expected_array);
            ASSERT_TRUE(array_status.ok());
            CheckResult(path, {split}, predicate, expected_array);
        }
        {
            // test equal predicate for f1
            auto predicate = PredicateBuilder::Equal(/*field_index=*/1, /*field_name=*/"f1",
                                                     FieldType::INT, Literal(20));
            std::shared_ptr<arrow::ChunkedArray> expected_array;
            auto array_status =
                arrow::ipc::internal::json::ChunkedArrayFromJSON(arrow_data_type, {R"([
[0, "Lucy", 20, 1, 15.1],
[0, "Tony", 20, 0, 17.1],
[0, "Alice", 20, null, 18.1]
    ])"},
                                                                 &expected_array);
            ASSERT_TRUE(array_status.ok());
            CheckResult(path, {split}, predicate, expected_array);
        }
        {
            // test equal predicate for f2
            auto predicate = PredicateBuilder::Equal(/*field_index=*/2, /*field_name=*/"f2",
                                                     FieldType::INT, Literal(1));
            std::shared_ptr<arrow::ChunkedArray> expected_array;
            auto array_status =
                arrow::ipc::internal::json::ChunkedArrayFromJSON(arrow_data_type, {R"([
[0, "Alice", 10, 1, 11.1],
[0, "Bob", 10, 1, 12.1],
[0, "Lucy", 20, 1, 15.1],
[0, "Bob", 10, 1, 16.1]
    ])"},
                                                                 &expected_array);
            ASSERT_TRUE(array_status.ok());
            CheckResult(path, {split}, predicate, expected_array);
        }
        {
            // test is null predicate
            auto predicate =
                PredicateBuilder::IsNull(/*field_index=*/2, /*field_name=*/"f2", FieldType::INT);
            std::shared_ptr<arrow::ChunkedArray> expected_array;
            auto array_status =
                arrow::ipc::internal::json::ChunkedArrayFromJSON(arrow_data_type, {R"([
[0, "Alice", 20, null, 18.1]
    ])"},
                                                                 &expected_array);
            ASSERT_TRUE(array_status.ok());
            CheckResult(path, {split}, predicate, expected_array);
        }
        {
            // test is not null predicate
            auto predicate =
                PredicateBuilder::IsNotNull(/*field_index=*/2, /*field_name=*/"f2", FieldType::INT);
            std::shared_ptr<arrow::ChunkedArray> expected_array;
            auto array_status =
                arrow::ipc::internal::json::ChunkedArrayFromJSON(arrow_data_type, {R"([
[0, "Alice", 10, 1, 11.1],
[0, "Bob", 10, 1, 12.1],
[0, "Emily", 10, 0, 13.1],
[0, "Tony", 10, 0, 14.1],
[0, "Lucy", 20, 1, 15.1],
[0, "Bob", 10, 1, 16.1],
[0, "Tony", 20, 0, 17.1]
    ])"},
                                                                 &expected_array);
            ASSERT_TRUE(array_status.ok());
            CheckResult(path, {split}, predicate, expected_array);
        }
        {
            // test in predicate
            auto predicate = PredicateBuilder::In(
                /*field_index=*/0, /*field_name=*/"f0", FieldType::STRING,
                {Literal(FieldType::STRING, "Alice", 5), Literal(FieldType::STRING, "Bob", 3),
                 Literal(FieldType::STRING, "Lucy", 4)});
            std::shared_ptr<arrow::ChunkedArray> expected_array;
            auto array_status =
                arrow::ipc::internal::json::ChunkedArrayFromJSON(arrow_data_type, {R"([
[0, "Alice", 10, 1, 11.1],
[0, "Bob", 10, 1, 12.1],
[0, "Lucy", 20, 1, 15.1],
[0, "Bob", 10, 1, 16.1],
[0, "Alice", 20, null, 18.1]
    ])"},
                                                                 &expected_array);
            ASSERT_TRUE(array_status.ok());
            CheckResult(path, {split}, predicate, expected_array);
        }
        {
            // test not in predicate
            auto predicate = PredicateBuilder::NotIn(
                /*field_index=*/0, /*field_name=*/"f0", FieldType::STRING,
                {Literal(FieldType::STRING, "Alice", 5), Literal(FieldType::STRING, "Bob", 3),
                 Literal(FieldType::STRING, "Lucy", 4)});
            std::shared_ptr<arrow::ChunkedArray> expected_array;
            auto array_status =
                arrow::ipc::internal::json::ChunkedArrayFromJSON(arrow_data_type, {R"([
[0, "Emily", 10, 0, 13.1],
[0, "Tony", 10, 0, 14.1],
[0, "Tony", 20, 0, 17.1]
    ])"},
                                                                 &expected_array);
            ASSERT_TRUE(array_status.ok());
            CheckResult(path, {split}, predicate, expected_array);
        }
        {
            // test and predicate
            auto f0_predicate =
                PredicateBuilder::Equal(/*field_index=*/0, /*field_name=*/"f0", FieldType::STRING,
                                        Literal(FieldType::STRING, "Alice", 5));
            auto f1_predicate = PredicateBuilder::Equal(/*field_index=*/1, /*field_name=*/"f1",
                                                        FieldType::INT, Literal(20));
            ASSERT_OK_AND_ASSIGN(auto predicate,
                                 PredicateBuilder::And({f0_predicate, f1_predicate}));
            std::shared_ptr<arrow::ChunkedArray> expected_array;
            auto array_status =
                arrow::ipc::internal::json::ChunkedArrayFromJSON(arrow_data_type, {R"([
[0, "Alice", 20, null, 18.1]
    ])"},
                                                                 &expected_array);
            ASSERT_TRUE(array_status.ok());
            CheckResult(path, {split}, predicate, expected_array);
        }
        {
            // test or predicate
            auto f0_predicate =
                PredicateBuilder::Equal(/*field_index=*/0, /*field_name=*/"f0", FieldType::STRING,
                                        Literal(FieldType::STRING, "Alice", 5));
            auto f1_predicate = PredicateBuilder::Equal(/*field_index=*/1, /*field_name=*/"f1",
                                                        FieldType::INT, Literal(20));
            ASSERT_OK_AND_ASSIGN(auto predicate,
                                 PredicateBuilder::Or({f0_predicate, f1_predicate}));
            std::shared_ptr<arrow::ChunkedArray> expected_array;
            auto array_status =
                arrow::ipc::internal::json::ChunkedArrayFromJSON(arrow_data_type, {R"([
[0, "Alice", 10, 1, 11.1],
[0, "Lucy", 20, 1, 15.1],
[0, "Tony", 20, 0, 17.1],
[0, "Alice", 20, null, 18.1]
    ])"},
                                                                 &expected_array);
            ASSERT_TRUE(array_status.ok());
            CheckResult(path, {split}, predicate, expected_array);
        }
        {
            // test predicate push down
            auto predicate = PredicateBuilder::GreaterThan(/*field_index=*/1, /*field_name=*/"f1",
                                                           FieldType::INT, Literal(30));
            CheckResult(path, {split}, predicate, /*expected_array=*/nullptr);
        }
        {
            // test non-result
            auto predicate = PredicateBuilder::Equal(/*field_index=*/1, /*field_name=*/"f1",
                                                     FieldType::INT, Literal(30));
            CheckResult(path, {split}, predicate, /*expected_array=*/nullptr);
        }
        {
            // test early stopping
            auto f1_predicate = PredicateBuilder::Equal(/*field_index=*/1, /*field_name=*/"f1",
                                                        FieldType::INT, Literal(10));
            auto f2_predicate = PredicateBuilder::Equal(/*field_index=*/2, /*field_name=*/"f2",
                                                        FieldType::INT, Literal(6));
            auto f0_predicate =
                PredicateBuilder::Equal(/*field_index=*/0, /*field_name=*/"f0", FieldType::STRING,
                                        Literal(FieldType::STRING, "Alice", 5));

            ASSERT_OK_AND_ASSIGN(auto predicate,
                                 PredicateBuilder::And({f1_predicate, f2_predicate, f0_predicate}));
            CheckResult(path, {split}, predicate, /*expected_array=*/nullptr);
        }
    }

    void CheckResultForBitmapWithSingleRowGroup(
        const std::string& path, const std::shared_ptr<arrow::DataType>& arrow_data_type,
        const std::shared_ptr<Split> split) const {
        // test bitmap index takes effective
        CheckResultForBitmap(path, arrow_data_type, split);

        // test no index take effective
        {
            // test greater than predicate (take no effective on bitmap index)
            auto predicate = PredicateBuilder::GreaterThan(/*field_index=*/1, /*field_name=*/"f1",
                                                           FieldType::INT, Literal(10));
            std::shared_ptr<arrow::ChunkedArray> expected_array;
            auto array_status =
                arrow::ipc::internal::json::ChunkedArrayFromJSON(arrow_data_type, {R"([
[0, "Alice", 10, 1, 11.1],
[0, "Bob", 10, 1, 12.1],
[0, "Emily", 10, 0, 13.1],
[0, "Tony", 10, 0, 14.1],
[0, "Lucy", 20, 1, 15.1],
[0, "Bob", 10, 1, 16.1],
[0, "Tony", 20, 0, 17.1],
[0, "Alice", 20, null, 18.1]
    ])"},
                                                                 &expected_array);
            ASSERT_TRUE(array_status.ok());
            CheckResult(path, {split}, predicate, expected_array);
        }
        {
            // test predicate on f3 (do not have index)
            auto predicate = PredicateBuilder::Equal(/*field_index=*/3, /*field_name=*/"f3",
                                                     FieldType::DOUBLE, Literal(14.1));
            std::shared_ptr<arrow::ChunkedArray> expected_array;
            auto array_status =
                arrow::ipc::internal::json::ChunkedArrayFromJSON(arrow_data_type, {R"([
[0, "Alice", 10, 1, 11.1],
[0, "Bob", 10, 1, 12.1],
[0, "Emily", 10, 0, 13.1],
[0, "Tony", 10, 0, 14.1],
[0, "Lucy", 20, 1, 15.1],
[0, "Bob", 10, 1, 16.1],
[0, "Tony", 20, 0, 17.1],
[0, "Alice", 20, null, 18.1]
    ])"},
                                                                 &expected_array);
            ASSERT_TRUE(array_status.ok());
            CheckResult(path, {split}, predicate, expected_array);
        }
    }

    void CheckResultForRangeBitmap(const std::string& path,
                                   const std::shared_ptr<arrow::DataType>& arrow_data_type,
                                   const std::shared_ptr<Split>& split) const {
        {
            // test with no predicate - return all 8 rows
            std::shared_ptr<arrow::ChunkedArray> expected_array;
            auto array_status = arrow::ipc::internal::json::ChunkedArrayFromJSON(arrow_data_type,
                                                                                 {
                                                                                     R"([
[0, 17, 100, 1.1, 11.11, 19739, "row0"],
[0, 3, 200, 2.2, 22.22, 19725, "row1"]
])",
                                                                                     R"([
[0, 5, 300, 3.3, 33.33, 19727, "row2"],
[0, 7, 400, 4.4, 44.44, 19729, "row3"]
])",
                                                                                     R"([
[0, 9, 500, 5.5, 55.55, 19731, "row4"],
[0, null, null, null, null, null, null]
])",
                                                                                     R"([
[0, null, null, null, null, null, "null_row"],
[0, 10, 600, 6.6, 66.66, 19732, "row7"]
])"},
                                                                                 &expected_array);
            ASSERT_TRUE(array_status.ok());
            CheckResult(path, {split}, /*predicate=*/nullptr, expected_array);
        }
        {
            // Test equal predicate: f0 = 17 -> row 0
            auto predicate = PredicateBuilder::Equal(/*field_index=*/0, /*field_name=*/"f0",
                                                     FieldType::INT, Literal(17));
            std::shared_ptr<arrow::ChunkedArray> expected_array;
            auto array_status =
                arrow::ipc::internal::json::ChunkedArrayFromJSON(arrow_data_type, {R"([
[0, 17, 100, 1.1, 11.11, 19739, "row0"]
])"},
                                                                 &expected_array);
            ASSERT_TRUE(array_status.ok());
            CheckResult(path, {split}, predicate, expected_array);
        }
        {
            // Test less than predicate: f0 < 10 -> rows 1,2,3,4 (values 3,5,7,9)
            auto predicate = PredicateBuilder::LessThan(/*field_index=*/0, /*field_name=*/"f0",
                                                        FieldType::INT, Literal(10));
            std::shared_ptr<arrow::ChunkedArray> expected_array;
            auto array_status =
                arrow::ipc::internal::json::ChunkedArrayFromJSON(arrow_data_type, {R"([
[0, 3, 200, 2.2, 22.22, 19725, "row1"],
[0, 5, 300, 3.3, 33.33, 19727, "row2"],
[0, 7, 400, 4.4, 44.44, 19729, "row3"],
[0, 9, 500, 5.5, 55.55, 19731, "row4"]
])"},
                                                                 &expected_array);
            ASSERT_TRUE(array_status.ok());
            CheckResult(path, {split}, predicate, expected_array);
        }
        {
            // Test greater than predicate: f0 > 5 -> rows 0,3,4,7 (values 17,7,9,10)
            auto predicate = PredicateBuilder::GreaterThan(/*field_index=*/0, /*field_name=*/"f0",
                                                           FieldType::INT, Literal(5));
            std::shared_ptr<arrow::ChunkedArray> expected_array;
            auto array_status =
                arrow::ipc::internal::json::ChunkedArrayFromJSON(arrow_data_type, {R"([
[0, 17, 100, 1.1, 11.11, 19739, "row0"],
[0, 7, 400, 4.4, 44.44, 19729, "row3"],
[0, 9, 500, 5.5, 55.55, 19731, "row4"],
[0, 10, 600, 6.6, 66.66, 19732, "row7"]
])"},
                                                                 &expected_array);
            ASSERT_TRUE(array_status.ok());
            CheckResult(path, {split}, predicate, expected_array);
        }
        {
            // Test is null predicate on f0 -> rows 5, 6
            auto predicate =
                PredicateBuilder::IsNull(/*field_index=*/0, /*field_name=*/"f0", FieldType::INT);
            std::shared_ptr<arrow::ChunkedArray> expected_array;
            auto array_status =
                arrow::ipc::internal::json::ChunkedArrayFromJSON(arrow_data_type, {R"([
[0, null, null, null, null, null, null],
[0, null, null, null, null, null, "null_row"]
])"},
                                                                 &expected_array);
            ASSERT_TRUE(array_status.ok());
            CheckResult(path, {split}, predicate, expected_array);
        }
        {
            // Test is not null predicate on f0 -> rows 0,1,2,3,4,7
            auto predicate =
                PredicateBuilder::IsNotNull(/*field_index=*/0, /*field_name=*/"f0", FieldType::INT);
            std::shared_ptr<arrow::ChunkedArray> expected_array;
            auto array_status =
                arrow::ipc::internal::json::ChunkedArrayFromJSON(arrow_data_type, {R"([
[0, 17, 100, 1.1, 11.11, 19739, "row0"],
[0, 3, 200, 2.2, 22.22, 19725, "row1"],
[0, 5, 300, 3.3, 33.33, 19727, "row2"],
[0, 7, 400, 4.4, 44.44, 19729, "row3"],
[0, 9, 500, 5.5, 55.55, 19731, "row4"],
[0, 10, 600, 6.6, 66.66, 19732, "row7"]
])"},
                                                                 &expected_array);
            ASSERT_TRUE(array_status.ok());
            CheckResult(path, {split}, predicate, expected_array);
        }
        {
            // Test in predicate: f0 in (3, 7) -> rows 1, 3
            auto predicate = PredicateBuilder::In(
                /*field_index=*/0, /*field_name=*/"f0", FieldType::INT, {Literal(3), Literal(7)});
            std::shared_ptr<arrow::ChunkedArray> expected_array;
            auto array_status =
                arrow::ipc::internal::json::ChunkedArrayFromJSON(arrow_data_type, {R"([
[0, 3, 200, 2.2, 22.22, 19725, "row1"],
[0, 7, 400, 4.4, 44.44, 19729, "row3"]
])"},
                                                                 &expected_array);
            ASSERT_TRUE(array_status.ok());
            CheckResult(path, {split}, predicate, expected_array);
        }
        {
            // Test not in predicate: f0 not in (3, 7) -> rows 0,2,4,7 (excluding null rows 5,6)
            auto predicate = PredicateBuilder::NotIn(
                /*field_index=*/0, /*field_name=*/"f0", FieldType::INT, {Literal(3), Literal(7)});
            std::shared_ptr<arrow::ChunkedArray> expected_array;
            auto array_status =
                arrow::ipc::internal::json::ChunkedArrayFromJSON(arrow_data_type, {R"([
[0, 17, 100, 1.1, 11.11, 19739, "row0"],
[0, 5, 300, 3.3, 33.33, 19727, "row2"],
[0, 9, 500, 5.5, 55.55, 19731, "row4"],
[0, 10, 600, 6.6, 66.66, 19732, "row7"]
    ])"},
                                                                 &expected_array);
            ASSERT_TRUE(array_status.ok());
            CheckResult(path, {split}, predicate, expected_array);
        }

        // Test f1 (BIGINT) predicates
        {
            // Test greater than predicate: f1 > 300 -> rows 3,4,7 (values 400,500,600)
            auto predicate = PredicateBuilder::GreaterThan(/*field_index=*/1, /*field_name=*/"f1",
                                                           FieldType::BIGINT, Literal(300L));
            std::shared_ptr<arrow::ChunkedArray> expected_array;
            auto array_status =
                arrow::ipc::internal::json::ChunkedArrayFromJSON(arrow_data_type, {R"([
[0, 7, 400, 4.4, 44.44, 19729, "row3"],
[0, 9, 500, 5.5, 55.55, 19731, "row4"],
[0, 10, 600, 6.6, 66.66, 19732, "row7"]
])"},
                                                                 &expected_array);
            ASSERT_TRUE(array_status.ok());
            CheckResult(path, {split}, predicate, expected_array);
        }

        // Test f2 (FLOAT) predicates
        {
            // Test less than predicate: f2 < 4.0 -> rows 0,1,2 (values 1.1,2.2,3.3)
            auto predicate = PredicateBuilder::LessThan(/*field_index=*/2, /*field_name=*/"f2",
                                                        FieldType::FLOAT, Literal(4.0f));
            std::shared_ptr<arrow::ChunkedArray> expected_array;
            auto array_status =
                arrow::ipc::internal::json::ChunkedArrayFromJSON(arrow_data_type, {R"([
[0, 17, 100, 1.1, 11.11, 19739, "row0"],
[0, 3, 200, 2.2, 22.22, 19725, "row1"],
[0, 5, 300, 3.3, 33.33, 19727, "row2"]
])"},
                                                                 &expected_array);
            ASSERT_TRUE(array_status.ok());
            CheckResult(path, {split}, predicate, expected_array);
        }
        // Test date type
        {
            // Test less or equal DATE predicate: f4 <= 19725 -> row 1 (date value 19725)
            auto predicate =
                PredicateBuilder::LessOrEqual(/*field_index=*/4, /*field_name=*/"f4",
                                              FieldType::DATE, Literal(FieldType::DATE, 19725));
            std::shared_ptr<arrow::ChunkedArray> expected_array;
            auto array_status =
                arrow::ipc::internal::json::ChunkedArrayFromJSON(arrow_data_type, {R"([
[0, 3, 200, 2.2, 22.22, 19725, "row1"]
])"},
                                                                 &expected_array);
            ASSERT_TRUE(array_status.ok());
            CheckResult(path, {split}, predicate, expected_array);
        }

        // Test f3 (DOUBLE) predicates
        {
            // Test greater or equal predicate: f3 >= 40.0 -> rows 3,4,7 (values 44.44,55.55,66.66)
            auto predicate = PredicateBuilder::GreaterOrEqual(
                /*field_index=*/3, /*field_name=*/"f3", FieldType::DOUBLE, Literal(44.44));
            std::shared_ptr<arrow::ChunkedArray> expected_array;
            auto array_status =
                arrow::ipc::internal::json::ChunkedArrayFromJSON(arrow_data_type, {R"([
[0, 7, 400, 4.4, 44.44, 19729, "row3"],
[0, 9, 500, 5.5, 55.55, 19731, "row4"],
[0, 10, 600, 6.6, 66.66, 19732, "row7"]
])"},
                                                                 &expected_array);
            ASSERT_TRUE(array_status.ok());
            CheckResult(path, {split}, predicate, expected_array);
        }

        // Test BETWEEN predicate on f1 (BIGINT)
        {
            // Test f1 BETWEEN 200 AND 500 -> rows 1,2,3,4 (values 200,300,400,500)
            auto predicate =
                PredicateBuilder::Between(/*field_index=*/1, /*field_name=*/"f1", FieldType::BIGINT,
                                          Literal(200L), Literal(500L));
            std::shared_ptr<arrow::ChunkedArray> expected_array;
            auto array_status =
                arrow::ipc::internal::json::ChunkedArrayFromJSON(arrow_data_type, {R"([
[0, 3, 200, 2.2, 22.22, 19725, "row1"],
[0, 5, 300, 3.3, 33.33, 19727, "row2"],
[0, 7, 400, 4.4, 44.44, 19729, "row3"],
[0, 9, 500, 5.5, 55.55, 19731, "row4"]
])"},
                                                                 &expected_array);
            ASSERT_TRUE(array_status.ok());
            CheckResult(path, {split}, predicate, expected_array);
        }

        // Test IN predicate on f2 (FLOAT)
        {
            // Test f2 IN (1.1, 4.4, 6.6) -> rows 0,3,7 (values 1.1,4.4,6.6)
            auto predicate =
                PredicateBuilder::In(/*field_index=*/2, /*field_name=*/"f2", FieldType::FLOAT,
                                     {Literal(1.1f), Literal(4.4f), Literal(6.6f)});
            std::shared_ptr<arrow::ChunkedArray> expected_array;
            auto array_status =
                arrow::ipc::internal::json::ChunkedArrayFromJSON(arrow_data_type, {R"([
[0, 17, 100, 1.1, 11.11, 19739, "row0"],
[0, 7, 400, 4.4, 44.44, 19729, "row3"],
[0, 10, 600, 6.6, 66.66, 19732, "row7"]
])"},
                                                                 &expected_array);
            ASSERT_TRUE(array_status.ok());
            CheckResult(path, {split}, predicate, expected_array);
        }
        {
            // Test nested composite: (f0 = 3 OR f0 = 17) AND f1 < 200
            // (f0 = 3 OR f0 = 17): matches rows 0,1
            // f1 < 200: matches rows 0 (f1=100)
            // Combined AND: matches rows 0
            auto predicate1 = PredicateBuilder::Equal(/*field_index=*/0, /*field_name=*/"f0",
                                                      FieldType::INT, Literal(3));
            auto predicate2 = PredicateBuilder::Equal(/*field_index=*/0, /*field_name=*/"f0",
                                                      FieldType::INT, Literal(17));
            ASSERT_OK_AND_ASSIGN(auto or_predicate, PredicateBuilder::Or({predicate1, predicate2}));

            auto predicate3 = PredicateBuilder::LessThan(/*field_index=*/1, /*field_name=*/"f1",
                                                         FieldType::BIGINT, Literal(200L));
            ASSERT_OK_AND_ASSIGN(auto and_predicate,
                                 PredicateBuilder::And({or_predicate, predicate3}));

            std::shared_ptr<arrow::ChunkedArray> expected_array;
            auto array_status =
                arrow::ipc::internal::json::ChunkedArrayFromJSON(arrow_data_type, {R"([
[0, 17, 100, 1.1, 11.11, 19739, "row0"]
])"},
                                                                 &expected_array);
            ASSERT_TRUE(array_status.ok());
            CheckResult(path, {split}, and_predicate, expected_array);
        }
        {
            // Test AND predicate with mixed types: f0 >= 5 AND f1 > 100
            // f0 >= 5: matches rows 3,4,7
            // f1 > 100: matches rows 2,3,4,7
            // Combined AND: matches rows 3,4,7
            auto predicate1 = PredicateBuilder::GreaterThan(/*field_index=*/0, /*field_name=*/"f0",
                                                            FieldType::INT, Literal(5));
            auto predicate2 = PredicateBuilder::GreaterThan(/*field_index=*/1, /*field_name=*/"f1",
                                                            FieldType::BIGINT, Literal(100L));
            ASSERT_OK_AND_ASSIGN(auto and_predicate,
                                 PredicateBuilder::And({predicate1, predicate2}));

            std::shared_ptr<arrow::ChunkedArray> expected_array;
            auto array_status =
                arrow::ipc::internal::json::ChunkedArrayFromJSON(arrow_data_type, {R"([
[0, 7, 400, 4.4, 44.44, 19729, "row3"],
[0, 9, 500, 5.5, 55.55, 19731, "row4"],
[0, 10, 600, 6.6, 66.66, 19732, "row7"]
])"},
                                                                 &expected_array);
            ASSERT_TRUE(array_status.ok());
            CheckResult(path, {split}, and_predicate, expected_array);
        }
    }

    void CheckResultForBsi(const std::string& path,
                           const std::shared_ptr<arrow::DataType>& arrow_data_type,
                           const std::shared_ptr<Split> split) const {
        std::shared_ptr<arrow::ChunkedArray> all_rows;
        {
            // test with non predicate
            auto array_status =
                arrow::ipc::internal::json::ChunkedArrayFromJSON(arrow_data_type, {R"([
[0, "Alice", 100, -2, 11.1, 1745542802000123000],
[0, "Bob", 200, -3, 12.1, 1745542902000123000],
[0, "Emily", 300, 1, 13.1, 1745542602000123000],
[0, "Tony", 50, 1, 14.1, -1744877000],
[0, "Lucy", 500, -1, 15.1, -1764877000],
[0, "Bob", 100, 2, 16.1, null],
[0, "Tony", null, -2, 17.1, 1745542802000123001],
[0, "Alice", 20, null, 18.1, -1724877000]
])"},
                                                                 &all_rows);
            ASSERT_TRUE(array_status.ok());
            CheckResult(path, {split}, /*predicate=*/nullptr, all_rows);
        }
        {
            // test is null predicate for f4
            auto predicate = PredicateBuilder::IsNull(/*field_index=*/4, /*field_name=*/"f4",
                                                      FieldType::TIMESTAMP);
            std::shared_ptr<arrow::ChunkedArray> expected_array;
            auto array_status =
                arrow::ipc::internal::json::ChunkedArrayFromJSON(arrow_data_type, {R"([
[0, "Bob", 100, 2, 16.1, null]
])"},
                                                                 &expected_array);
            ASSERT_TRUE(array_status.ok());
            CheckResult(path, {split}, predicate, expected_array);
        }
        {
            // test equal predicate for f1
            auto predicate = PredicateBuilder::Equal(/*field_index=*/1, /*field_name=*/"f1",
                                                     FieldType::INT, Literal(100));
            std::shared_ptr<arrow::ChunkedArray> expected_array;
            auto array_status =
                arrow::ipc::internal::json::ChunkedArrayFromJSON(arrow_data_type, {R"([
[0, "Alice", 100, -2, 11.1, 1745542802000123000],
[0, "Bob", 100, 2, 16.1, null]
])"},
                                                                 &expected_array);
            ASSERT_TRUE(array_status.ok());
            CheckResult(path, {split}, predicate, expected_array);
        }
        {
            // test not equal predicate for f2
            auto predicate = PredicateBuilder::NotEqual(/*field_index=*/2, /*field_name=*/"f2",
                                                        FieldType::INT, Literal(-2));
            std::shared_ptr<arrow::ChunkedArray> expected_array;
            auto array_status =
                arrow::ipc::internal::json::ChunkedArrayFromJSON(arrow_data_type, {R"([
[0, "Bob", 200, -3, 12.1, 1745542902000123000],
[0, "Emily", 300, 1, 13.1, 1745542602000123000],
[0, "Tony", 50, 1, 14.1, -1744877000],
[0, "Lucy", 500, -1, 15.1, -1764877000],
[0, "Bob", 100, 2, 16.1, null]
])"},
                                                                 &expected_array);
            ASSERT_TRUE(array_status.ok());
            CheckResult(path, {split}, predicate, expected_array);
        }
        {
            // test greater than predicate for f1
            auto predicate = PredicateBuilder::GreaterThan(/*field_index=*/1, /*field_name=*/"f1",
                                                           FieldType::INT, Literal(100));
            std::shared_ptr<arrow::ChunkedArray> expected_array;
            auto array_status =
                arrow::ipc::internal::json::ChunkedArrayFromJSON(arrow_data_type, {R"([
[0, "Bob", 200, -3, 12.1, 1745542902000123000],
[0, "Emily", 300, 1, 13.1, 1745542602000123000],
[0, "Lucy", 500, -1, 15.1, -1764877000]
])"},
                                                                 &expected_array);
            ASSERT_TRUE(array_status.ok());
            CheckResult(path, {split}, predicate, expected_array);
        }
        {
            // test greater or equal predicate for f2
            auto predicate = PredicateBuilder::GreaterOrEqual(
                /*field_index=*/2, /*field_name=*/"f2", FieldType::INT, Literal(-1));
            std::shared_ptr<arrow::ChunkedArray> expected_array;
            auto array_status =
                arrow::ipc::internal::json::ChunkedArrayFromJSON(arrow_data_type, {R"([
[0, "Emily", 300, 1, 13.1, 1745542602000123000],
[0, "Tony", 50, 1, 14.1, -1744877000],
[0, "Lucy", 500, -1, 15.1, -1764877000],
[0, "Bob", 100, 2, 16.1, null]
])"},
                                                                 &expected_array);
            ASSERT_TRUE(array_status.ok());
            CheckResult(path, {split}, predicate, expected_array);
        }
        {
            // Timestamp indexes truncate nanoseconds, so pruning alone must retain all rows.
            // Precise evaluation rechecks the data for the less-than predicate on f4.
            auto predicate = PredicateBuilder::LessThan(/*field_index=*/4, /*field_name=*/"f4",
                                                        FieldType::TIMESTAMP,
                                                        Literal(Timestamp(1745542802000l, 123000)));
            std::shared_ptr<arrow::ChunkedArray> expected_array;
            auto array_status =
                arrow::ipc::internal::json::ChunkedArrayFromJSON(arrow_data_type, {R"([
[0, "Emily", 300, 1, 13.1, 1745542602000123000],
[0, "Tony", 50, 1, 14.1, -1744877000],
[0, "Lucy", 500, -1, 15.1, -1764877000],
[0, "Alice", 20, null, 18.1, -1724877000]
])"},
                                                                 &expected_array);
            ASSERT_TRUE(array_status.ok());
            CheckResult(path, {split}, predicate, all_rows);
            CheckResult(path, {split}, predicate, expected_array,
                        /*precise_file_index_evaluate=*/true);
        }
        {
            // test less or equal predicate for f4 with nanosecond precision
            auto predicate = PredicateBuilder::LessOrEqual(
                /*field_index=*/4, /*field_name=*/"f4", FieldType::TIMESTAMP,
                Literal(Timestamp(1745542802000l, 123001)));
            std::shared_ptr<arrow::ChunkedArray> expected_array;
            auto array_status =
                arrow::ipc::internal::json::ChunkedArrayFromJSON(arrow_data_type, {R"([
[0, "Alice", 100, -2, 11.1, 1745542802000123000],
[0, "Emily", 300, 1, 13.1, 1745542602000123000],
[0, "Tony", 50, 1, 14.1, -1744877000],
[0, "Lucy", 500, -1, 15.1, -1764877000],
[0, "Tony", null, -2, 17.1, 1745542802000123001],
[0, "Alice", 20, null, 18.1, -1724877000]
])"},
                                                                 &expected_array);
            ASSERT_TRUE(array_status.ok());
            CheckResult(path, {split}, predicate, all_rows);
            CheckResult(path, {split}, predicate, expected_array,
                        /*precise_file_index_evaluate=*/true);
        }
        {
            // test in for f2
            auto predicate =
                PredicateBuilder::In(/*field_index=*/2, /*field_name=*/"f2", FieldType::INT,
                                     {Literal(-1), Literal(2), Literal(-2)});
            std::shared_ptr<arrow::ChunkedArray> expected_array;
            auto array_status =
                arrow::ipc::internal::json::ChunkedArrayFromJSON(arrow_data_type, {R"([
[0, "Alice", 100, -2, 11.1, 1745542802000123000],
[0, "Lucy", 500, -1, 15.1, -1764877000],
[0, "Bob", 100, 2, 16.1, null],
[0, "Tony", null, -2, 17.1, 1745542802000123001]
])"},
                                                                 &expected_array);
            ASSERT_TRUE(array_status.ok());
            CheckResult(path, {split}, predicate, expected_array);
        }
        {
            // test not in for f1
            auto predicate =
                PredicateBuilder::NotIn(/*field_index=*/1, /*field_name=*/"f1", FieldType::INT,
                                        {Literal(100), Literal(400), Literal(200)});
            std::shared_ptr<arrow::ChunkedArray> expected_array;
            auto array_status =
                arrow::ipc::internal::json::ChunkedArrayFromJSON(arrow_data_type, {R"([
[0, "Emily", 300, 1, 13.1, 1745542602000123000],
[0, "Tony", 50, 1, 14.1, -1744877000],
[0, "Lucy", 500, -1, 15.1, -1764877000],
[0, "Alice", 20, null, 18.1, -1724877000]
])"},
                                                                 &expected_array);
            ASSERT_TRUE(array_status.ok());
            CheckResult(path, {split}, predicate, expected_array);
        }
        {
            // test and predicate
            auto f1_predicate = PredicateBuilder::GreaterThan(
                /*field_index=*/1, /*field_name=*/"f1", FieldType::INT, Literal(100));
            auto f2_predicate = PredicateBuilder::LessOrEqual(
                /*field_index=*/2, /*field_name=*/"f2", FieldType::INT, Literal(0));
            ASSERT_OK_AND_ASSIGN(auto predicate,
                                 PredicateBuilder::And({f1_predicate, f2_predicate}));
            std::shared_ptr<arrow::ChunkedArray> expected_array;
            auto array_status =
                arrow::ipc::internal::json::ChunkedArrayFromJSON(arrow_data_type, {R"([
[0, "Bob", 200, -3, 12.1, 1745542902000123000],
[0, "Lucy", 500, -1, 15.1, -1764877000]
])"},
                                                                 &expected_array);
            ASSERT_TRUE(array_status.ok());
            CheckResult(path, {split}, predicate, expected_array);
        }
        {
            // test or predicate
            auto f2_predicate = PredicateBuilder::GreaterThan(
                /*field_index=*/2, /*field_name=*/"f2", FieldType::INT, Literal(0));
            auto f4_predicate = PredicateBuilder::LessOrEqual(
                /*field_index=*/4, /*field_name=*/"f4", FieldType::TIMESTAMP,
                Literal(Timestamp(1745542802000l, 123000)));
            ASSERT_OK_AND_ASSIGN(auto predicate,
                                 PredicateBuilder::Or({f2_predicate, f4_predicate}));
            std::shared_ptr<arrow::ChunkedArray> expected_array;
            auto array_status =
                arrow::ipc::internal::json::ChunkedArrayFromJSON(arrow_data_type, {R"([
[0, "Alice", 100, -2, 11.1, 1745542802000123000],
[0, "Emily", 300, 1, 13.1, 1745542602000123000],
[0, "Tony", 50, 1, 14.1, -1744877000],
[0, "Lucy", 500, -1, 15.1, -1764877000],
[0, "Bob", 100, 2, 16.1, null],
[0, "Alice", 20, null, 18.1, -1724877000]
])"},
                                                                 &expected_array);
            ASSERT_TRUE(array_status.ok());
            CheckResult(path, {split}, predicate, all_rows);
            CheckResult(path, {split}, predicate, expected_array,
                        /*precise_file_index_evaluate=*/true);
        }
        {
            // test and predicate for is not null
            auto f1_predicate =
                PredicateBuilder::IsNotNull(/*field_index=*/1, /*field_name=*/"f1", FieldType::INT);
            auto f2_predicate =
                PredicateBuilder::IsNotNull(/*field_index=*/2, /*field_name=*/"f2", FieldType::INT);
            auto f4_predicate = PredicateBuilder::IsNotNull(
                /*field_index=*/4, /*field_name=*/"f4", FieldType::TIMESTAMP);
            ASSERT_OK_AND_ASSIGN(auto predicate,
                                 PredicateBuilder::And({f1_predicate, f2_predicate, f4_predicate}));
            std::shared_ptr<arrow::ChunkedArray> expected_array;
            auto array_status =
                arrow::ipc::internal::json::ChunkedArrayFromJSON(arrow_data_type, {R"([
[0, "Alice", 100, -2, 11.1, 1745542802000123000],
[0, "Bob", 200, -3, 12.1, 1745542902000123000],
[0, "Emily", 300, 1, 13.1, 1745542602000123000],
[0, "Tony", 50, 1, 14.1, -1744877000],
[0, "Lucy", 500, -1, 15.1, -1764877000]
])"},
                                                                 &expected_array);
            ASSERT_TRUE(array_status.ok());
            CheckResult(path, {split}, predicate, expected_array);
        }
    }

    std::map<std::string, std::string> CppOptions(
        std::map<std::string, std::string> options) const {
        options[Options::FILE_FORMAT] = file_format_;
        options.emplace(Options::BUCKET, "-1");
        options[Options::FILE_INDEX_FORMAT_VERSION] =
            data_source_ == IndexDataSource::CppV1 ? "1" : "2";
        options[Options::FILE_INDEX_IN_MANIFEST_THRESHOLD] = embedded_index_ ? "100MB" : "1B";
        return options;
    }

    void CheckIndexStorage(const std::shared_ptr<DataSplitImpl>& split) const {
        SCOPED_TRACE(embedded_index_ ? "embedded index" : "external index");
        for (const auto& file : split->DataFiles()) {
            ASSERT_EQ(embedded_index_, file->embedded_index != nullptr);
            ASSERT_EQ(embedded_index_ ? 0 : 1, file->extra_files.size());
        }
    }

    void ScanCppTable(TestHelper* helper, std::shared_ptr<DataSplitImpl>* split) const {
        ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<Split>> splits,
                             helper->NewScan(StartupMode::LatestFull(), std::nullopt, false));
        ASSERT_EQ(1, splits.size());
        *split = checked_pointer_cast<DataSplitImpl>(splits[0]);
        ASSERT_NO_FATAL_FAILURE(CheckIndexStorage(*split));
    }

    void WriteCppTable(const std::vector<DataField>& read_fields, const std::string& json,
                       const std::map<std::string, std::string>& index_options, std::string* path,
                       std::shared_ptr<DataSplitImpl>* split, bool single_row_batches = false,
                       const std::vector<std::string>& primary_keys = {}) const {
        auto options = CppOptions(index_options);
        arrow::FieldVector fields;
        for (size_t i = 1; i < read_fields.size(); ++i) {
            auto field = read_fields[i].ArrowField();
            if (std::find(primary_keys.begin(), primary_keys.end(), field->name()) !=
                primary_keys.end()) {
                field = field->WithNullable(false);
            }
            fields.push_back(field);
        }
        ASSERT_OK_AND_ASSIGN(
            std::unique_ptr<TestHelper> helper,
            TestHelper::Create(dir_->Str(), arrow::schema(fields), {}, primary_keys, options,
                               /*is_streaming_mode=*/false, /*ignore_if_exists=*/false,
                               /*temp_directory=*/dir_->Str() + "/tmp"));
        if (single_row_batches) {
            // Flush each record separately so a tiny stripe/row-group size produces eight parts.
            auto array_result =
                arrow::ipc::internal::json::ArrayFromJSON(arrow::struct_(fields), json);
            ASSERT_TRUE(array_result.ok()) << array_result.status().ToString();
            auto array = array_result.ValueOrDie();
            std::vector<std::unique_ptr<RecordBatch>> batches;
            for (int64_t i = 0; i < array->length(); ++i) {
                ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::Array> row,
                                     ArrowUtils::NormalizeArrayOffsets(
                                         array->Slice(i, 1), arrow::default_memory_pool()));
                ::ArrowArray c_array;
                ASSERT_TRUE(arrow::ExportArray(*row, &c_array).ok());
                RecordBatchBuilder builder(&c_array);
                ASSERT_OK_AND_ASSIGN(std::unique_ptr<RecordBatch> batch,
                                     builder.SetBucket(0).Finish());
                batches.push_back(std::move(batch));
            }
            ASSERT_OK(helper->WriteAndCommit(std::move(batches), 0, std::nullopt));
        } else {
            ASSERT_OK_AND_ASSIGN(
                std::unique_ptr<RecordBatch> batch,
                TestHelper::MakeRecordBatch(arrow::struct_(fields), json, {}, 0, {}));
            ASSERT_OK(helper->WriteAndCommit(std::move(batch), 0, std::nullopt));
        }
        *path = dir_->Str() + "/foo.db/bar";
        ASSERT_NO_FATAL_FAILURE(ScanCppTable(helper.get(), split));
    }

    void WriteCppTableWithDv(const std::vector<DataField>& read_fields, std::string* path,
                             std::shared_ptr<DataSplitImpl>* split) const {
        ASSERT_NO_FATAL_FAILURE(WriteCppTable(read_fields, R"([
            [0, "Alice", 10, 1, 11.1], [1, "Bob", 10, 1, 12.1],
            [2, "Emily", 10, 0, 13.1], [3, "Tony", 10, 0, 14.1],
            [4, "Lucy", 20, 1, 15.1], [5, "Bob", 10, 1, 16.1],
            [6, "Tony", 20, 0, 17.1], [7, "Alice", 20, null, 18.1]
        ])",
                                              {{"file-index.bitmap.columns", "f0,f1,f2"},
                                               {Options::BUCKET, "1"},
                                               {"deletion-vectors.enabled", "true"}},
                                              path, split, /*single_row_batches=*/false,
                                              /*primary_keys=*/{"key"}));
        ASSERT_EQ(1, (*split)->DataFiles().size());
        auto deletion_vector = std::make_shared<BitmapDeletionVector>(RoaringBitmap32());
        ASSERT_OK(deletion_vector->Delete(0));
        ASSERT_OK(deletion_vector->Delete(4));
        auto index_paths = std::make_shared<MockIndexPathFactory>(dir_->Str());
        DeletionVectorIndexFileWriter dv_writer(dir_->GetFileSystem(), index_paths, pool_);
        const auto& file_name = (*split)->DataFiles()[0]->file_name;
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<IndexFileMeta> dv_meta,
                             dv_writer.WriteSingleFile({{file_name, deletion_vector}}));
        const auto& range = dv_meta->DvRanges().value().find(file_name)->second;
        DeletionFile deletion_file(index_paths->ToPath(dv_meta), range.GetOffset(),
                                   range.GetLength(), range.GetCardinality());
        DataSplitImpl::Builder builder((*split)->Partition(), (*split)->Bucket(),
                                       (*split)->BucketPath(), {(*split)->DataFiles()[0]});
        ASSERT_OK_AND_ASSIGN(*split, builder.WithSnapshot((*split)->SnapshotId())
                                         .WithDataDeletionFiles({deletion_file})
                                         .IsStreaming(false)
                                         .RawConvertible(true)
                                         .Build());
    }

    void WriteCppTableWithAlter(const std::vector<DataField>& read_fields, std::string* path,
                                std::shared_ptr<DataSplitImpl>* split) const {
        std::vector<DataField> original_fields = {
            SpecialFields::ValueKind(), DataField(0, arrow::field("f0", arrow::utf8())),
            DataField(1, arrow::field("f1", arrow::int32())),
            DataField(2, arrow::field("f2", arrow::int32())),
            DataField(3, arrow::field("f3", arrow::float64()))};
        ASSERT_NO_FATAL_FAILURE(WriteCppTable(original_fields, kBitmapData,
                                              {{"file-index.bitmap.columns", "f0,f1,f2"}}, path,
                                              split));
        auto options = CppOptions({{"file-index.bitmap.columns", "f1,f4,f5"}});
        std::vector<DataField> current_fields(read_fields.begin() + 1, read_fields.end());
        ASSERT_OK(TestHelper::WriteNextSchema(dir_->GetFileSystem(), *path, current_fields,
                                              /*highest_field_id=*/4, options));
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<TestHelper> helper,
                             TestHelper::Create(*path, options, /*is_streaming_mode=*/false));
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<RecordBatch> batch,
                             TestHelper::MakeRecordBatch(
                                 DataField::ConvertDataFieldsToArrowStructType(current_fields), R"([
            [30, "Alice", 21.1, 100], [20, "Emily", 22.1, 101],
            [10, "Bob", 23.1, 100], [30, "David", 24.1, null]
        ])",
                                 {}, 0, {}));
        ASSERT_OK(helper->WriteAndCommit(std::move(batch), 1, std::nullopt));
        ASSERT_NO_FATAL_FAILURE(ScanCppTable(helper.get(), split));
        ASSERT_EQ(2, (*split)->DataFiles().size());
        ASSERT_EQ(0, (*split)->DataFiles()[0]->schema_id);
        ASSERT_EQ(1, (*split)->DataFiles()[1]->schema_id);
    }

    void CreateMultiFileSearchSplit(std::string* path,
                                    std::shared_ptr<DataSplitImpl>* split) const {
        if (data_source_ != IndexDataSource::Java) {
            std::vector<DataField> read_fields = {
                SpecialFields::ValueKind(), DataField(1, arrow::field("f1", arrow::int64())),
                DataField(0, arrow::field("f4", arrow::utf8())),
                DataField(3, arrow::field("f3", arrow::float64())),
                DataField(4, arrow::field("f5", arrow::int32()))};
            ASSERT_NO_FATAL_FAILURE(WriteCppTableWithAlter(read_fields, path, split));
        } else {
            *path = GetDataDir() + "/" + file_format_ +
                    "/append_with_bitmap_alter_table.db/append_with_bitmap_alter_table/";
            ScanContextBuilder builder(*path);
            builder.AddOption(Options::SCAN_SNAPSHOT_ID, "2");
            ASSERT_OK_AND_ASSIGN(std::unique_ptr<ScanContext> context, builder.Finish());
            ASSERT_OK_AND_ASSIGN(std::unique_ptr<TableScan> scan,
                                 TableScan::Create(std::move(context)));
            ASSERT_OK_AND_ASSIGN(std::shared_ptr<Plan> plan, scan->CreatePlan());
            ASSERT_EQ(plan->Splits().size(), 1u);
            *split = checked_pointer_cast<DataSplitImpl>(plan->Splits()[0]);
        }
        ASSERT_EQ((*split)->DataFiles().size(), 2u);
        ASSERT_EQ((*split)->DataFiles()[0]->schema_id, 0);
        ASSERT_EQ((*split)->DataFiles()[0]->row_count, 8);
        ASSERT_EQ((*split)->DataFiles()[1]->schema_id, 1);
        ASSERT_EQ((*split)->DataFiles()[1]->row_count, 4);
    }

    void CreateRootSearchSplits(const std::shared_ptr<DataSplitImpl>& source,
                                const std::string& index_type,
                                const std::vector<MockSearchFileIndex::ScoredRows>& scored_rows,
                                bool separate_splits,
                                std::vector<std::shared_ptr<Split>>* splits) const {
        ASSERT_EQ(source->DataFiles().size(), scored_rows.size());
        std::vector<std::shared_ptr<DataFileMeta>> files;
        for (size_t i = 0; i < scored_rows.size(); ++i) {
            auto file = std::make_shared<DataFileMeta>(*source->DataFiles()[i]);
            ASSERT_OK_AND_ASSIGN(file->embedded_index,
                                 MockSearchFileIndex::MakeIndex(file->schema_id == 0 ? "f0" : "f4",
                                                                index_type, scored_rows[i], pool_));
            files.push_back(std::move(file));
        }
        splits->clear();
        const size_t files_per_split = separate_splits ? 1 : files.size();
        for (size_t i = 0; i < files.size(); i += files_per_split) {
            DataSplitImpl::Builder builder(
                source->Partition(), source->Bucket(), source->BucketPath(),
                std::vector<std::shared_ptr<DataFileMeta>>(files.begin() + i,
                                                           files.begin() + i + files_per_split));
            ASSERT_OK_AND_ASSIGN(
                std::shared_ptr<DataSplitImpl> split,
                builder.WithSnapshot(source->SnapshotId()).RawConvertible(true).Build());
            splits->push_back(std::move(split));
        }
    }

    void WriteFullTextMatchIndex(TestHelper* helper,
                                 const std::shared_ptr<arrow::Schema>& schema) const {
        ASSERT_OK_AND_ASSIGN(
            std::unique_ptr<RecordBatch> batch,
            TestHelper::MakeRecordBatch(arrow::struct_(schema->fields()),
                                        R"([["Alice",0],["Bob",1],["Alice",2]])", {}, 0, {}));
        ASSERT_OK(helper->write_->Write(std::move(batch)));
        ASSERT_OK_AND_ASSIGN(auto pending,
                             helper->write_->PrepareCommit(/*wait_compaction=*/true, 0));
        ASSERT_EQ(pending.size(), 1u);
        const auto bucket = PathUtil::JoinPath(helper->TablePath(), "bucket-0");
        ASSERT_OK_AND_ASSIGN(auto files, pending.front()->GetAddedDataFiles(bucket));
        ASSERT_EQ(files.size(), 1u);

        // Publish the mock index with the original data file, before any schema change.
        ASSERT_OK_AND_ASSIGN(
            std::shared_ptr<Bytes> payload,
            MockSearchFileIndex::MakeQueryPayload(
                {{R"({"match":{"query":"Alice"}})", {{{2, 0.75f}, {0, 0.25f}}}}}, pool_));
        auto input = std::make_shared<ByteArrayInputStream>(payload->data(), payload->size());
        FileIndexInput index{schema->field(0)->name(), statistics_index_type_, input};
        ASSERT_OK_AND_ASSIGN(
            auto indexed, AppendFileIndexWrite::AttachIndexes(
                              helper->TablePath(), "main", {}, pending,
                              {{files.front().file_name, {index}}}, dir_->GetFileSystem(), pool_));
        ASSERT_OK(helper->commit_->Commit(indexed, 0));
    }

    void CheckFullTextMatchResult(const std::string& path,
                                  const std::shared_ptr<DataSplitImpl>& split, FieldType field_type,
                                  bool evolved) const {
        statistics_->executions.clear();
        const std::string field = evolved ? "f4" : "f0";
        const std::string score = "_" + field + "_INDEX_SCORE";
        auto match = std::make_shared<FullTextMatch>(field, R"({"match":{"query":"Alice"}})");
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> predicate,
                             PredicateBuilder::FullTextMatch(evolved ? 1 : 0, field_type, match));
        ReadContextBuilder builder(path);
        builder.EnablePreciseFileIndexEvaluate(true)
            .SetReadFieldNames({"id", field, score})
            .SetPredicate(predicate)
            .EnableLateMaterializing(false);
        if (enable_prefetch_) {
            builder.EnablePrefetch(true).SetPrefetchBatchCount(3);
        }
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<ReadContext> context, builder.Finish());
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<TableRead> read,
                             TableRead::Create(std::move(context)));
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<BatchReader> reader, read->CreateReader(split));
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::ChunkedArray> actual,
                             ReadResultCollector::CollectResult(std::move(reader)));
        ASSERT_TRUE(actual);
        // The renamed field must still use the index on the original file column.
        ASSERT_EQ(statistics_->executions.size(), 1u);
        EXPECT_EQ(statistics_->executions.front().field_name, "f0");

        auto type = field_type == FieldType::STRING ? arrow::utf8() : arrow::binary();
        auto expected = arrow::ipc::internal::json::ArrayFromJSON(
            arrow::struct_({SpecialFields::ValueKind().ArrowField(),
                            arrow::field("id", arrow::int32()), arrow::field(field, type),
                            arrow::field(score, arrow::float32())}),
            R"([[0,0,"Alice",0.25],[0,2,"Alice",0.75]])");
        ASSERT_TRUE(expected.ok()) << expected.status().ToString();
        ASSERT_TRUE(actual->Equals(arrow::ChunkedArray(expected.ValueOrDie())))
            << actual->ToString();
    }

    void CheckFullTextMatchWithSchemaEvolution(FieldType write_type, FieldType read_type) const {
        if (data_source_ == IndexDataSource::Java) {
            GTEST_SKIP() << "This test writes a file index before changing the table schema";
        }
        // AttachIndexes writes an external index for a fixed-bucket append table.
        auto options = CppOptions({{Options::BUCKET, "1"}, {Options::BUCKET_KEY, "id"}});
        auto source = write_type == FieldType::STRING ? arrow::utf8() : arrow::binary();
        auto schema =
            arrow::schema({arrow::field("f0", source), arrow::field("id", arrow::int32())});
        ASSERT_OK_AND_ASSIGN(
            std::unique_ptr<TestHelper> helper,
            TestHelper::Create(dir_->Str(), schema, {}, {}, options, /*is_streaming_mode=*/false));
        ASSERT_NO_FATAL_FAILURE(WriteFullTextMatchIndex(helper.get(), schema));
        const std::string& path = helper->TablePath();
        ASSERT_OK_AND_ASSIGN(auto splits, helper->NewScan(StartupMode::LatestFull(), std::nullopt,
                                                          /*is_streaming=*/false));
        ASSERT_EQ(splits.size(), 1u);
        auto split = std::dynamic_pointer_cast<DataSplitImpl>(splits.front());
        ASSERT_TRUE(split);
        ASSERT_EQ(split->DataFiles().size(), 1u);
        ASSERT_EQ(split->DataFiles()[0]->schema_id, 0);
        ASSERT_EQ(split->DataFiles()[0]->extra_files.size(), 1u);
        ASSERT_NO_FATAL_FAILURE(
            CheckFullTextMatchResult(path, split, write_type, /*evolved=*/false));

        // Rename and reorder field 0, keeping the original data file and its index.
        auto target = read_type == FieldType::STRING ? arrow::utf8() : arrow::binary();
        ASSERT_OK(TestHelper::WriteNextSchema(
            dir_->GetFileSystem(), path,
            {DataField(1, schema->field(1)), DataField(0, arrow::field("f4", target))},
            /*highest_field_id=*/1, options));
        CheckFullTextMatchResult(path, split, read_type, /*evolved=*/true);
    }

    Result<std::unique_ptr<TableRead>> CreateRootSearchRead(
        const std::string& path, const std::shared_ptr<VectorSearch>& vector_search,
        const std::shared_ptr<FullTextSearch>& full_text_search, bool project_score) const {
        ReadContextBuilder builder(path);
        builder.EnablePreciseFileIndexEvaluate(true)
            .SetReadFieldNames(project_score ? std::vector<std::string>{"f3", "_f4_INDEX_SCORE"}
                                             : std::vector<std::string>{"f3"})
            .SetVectorSearch(vector_search)
            .SetFullTextSearch(full_text_search)
            .AddOption(Options::READ_BATCH_SIZE, "2")
            .AddOption("test.enable-adaptive-prefetch-strategy", "false")
            .EnableLateMaterializing(false);
        if (enable_prefetch_) {
            builder.EnablePrefetch(true).SetPrefetchBatchCount(3);
        }
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<ReadContext> context, builder.Finish());
        return TableRead::Create(std::move(context));
    }

    void CheckRootSearchResult(const std::shared_ptr<arrow::ChunkedArray>& actual,
                               bool project_score, const std::string& json) const {
        arrow::FieldVector fields = {SpecialFields::ValueKind().ArrowField(),
                                     arrow::field("f3", arrow::float64())};
        if (project_score) {
            fields.push_back(arrow::field("_f4_INDEX_SCORE", arrow::float32()));
        }
        std::shared_ptr<arrow::ChunkedArray> expected;
        ASSERT_TRUE(arrow::ipc::internal::json::ChunkedArrayFromJSON(arrow::struct_(fields), {json},
                                                                     &expected)
                        .ok());
        ASSERT_TRUE(actual);
        ASSERT_TRUE(actual->Equals(expected)) << actual->ToString();
    }

 private:
    std::string PkDvTablePath() const {
        return data_source_ == IndexDataSource::Java
                   ? GetDataDir() + "/" + file_format_ + "/pk_with_bitmap_dv.db/pk_with_bitmap_dv/"
                   : dir_->Str() + "/foo.db/bar";
    }

    void CreatePkDvSplit(std::shared_ptr<DataSplitImpl>* split,
                         const std::shared_ptr<Bytes>& embedded_index = nullptr) const {
        std::string path = PkDvTablePath();
        if (data_source_ != IndexDataSource::Java) {
            std::vector<DataField> read_fields = {
                SpecialFields::ValueKind(),
                DataField(0, arrow::field("key", arrow::int32())),
                DataField(1, arrow::field("f0", arrow::utf8())),
                DataField(2, arrow::field("f1", arrow::int32())),
                DataField(3, arrow::field("f2", arrow::int32())),
                DataField(4, arrow::field("f3", arrow::float64()))};
            ASSERT_NO_FATAL_FAILURE(WriteCppTableWithDv(read_fields, &path, split));
            if (embedded_index) {
                (*split)->DataFiles()[0]->embedded_index = embedded_index;
            }
            return;
        }
        const bool is_orc = file_format_ == "orc";
        const std::string file_name = is_orc
                                          ? "data-0da0dc51-797c-4c82-9b08-269b2ce400dc-0.orc"
                                          : "data-bfa36b28-40e7-4026-893b-d23116973174-0.parquet";
        const std::string deletion_file_path =
            path + (is_orc ? "index/index-73ec72e9-489e-49d9-a96c-f6db9b56fa07-0"
                           : "index/index-daed25d2-8e68-45ba-aaad-ff342666ef27-0");
        auto file = std::make_shared<DataFileMeta>(
            file_name, /*file_size=*/1001, /*row_count=*/8, BinaryRow::EmptyRow(),
            BinaryRow::EmptyRow(), SimpleStats::EmptyStats(), SimpleStats::EmptyStats(),
            /*min_sequence_number=*/0, /*max_sequence_number=*/7, /*schema_id=*/0, /*level=*/5,
            std::vector<std::optional<std::string>>{file_name + ".index"}, Timestamp(0ll, 0),
            /*delete_row_count=*/0, embedded_index, FileSource::Append(),
            /*value_stats_cols=*/std::nullopt, /*external_path=*/std::nullopt,
            /*first_row_id=*/std::nullopt, /*write_cols=*/std::nullopt,
            /*column_max_sequence_numbers=*/std::nullopt);
        // The fixture's deletion vector removes physical rows 0 (Alice) and 4 (Lucy).
        DeletionFile deletion_file(deletion_file_path, /*offset=*/1, /*length=*/24,
                                   /*cardinality=*/2);
        DataSplitImpl::Builder builder(BinaryRow::EmptyRow(), /*bucket=*/0, path + "bucket-0/",
                                       {file});
        ASSERT_OK_AND_ASSIGN(*split, builder.WithSnapshot(4)
                                         .WithDataDeletionFiles({deletion_file})
                                         .IsStreaming(false)
                                         .RawConvertible(true)
                                         .Build());
    }

    void CheckPkDvPreciseResult(
        const std::shared_ptr<DataSplit>& split, const arrow::FieldVector& fields,
        const std::string& json, const std::shared_ptr<Predicate>& predicate,
        const std::shared_ptr<VectorSearch>& vector_search = nullptr,
        const std::shared_ptr<FullTextSearch>& full_text_search = nullptr) const {
        const std::string path = PkDvTablePath();
        arrow::FieldVector output_fields = {SpecialFields::ValueKind().ArrowField()};
        output_fields.insert(output_fields.end(), fields.begin(), fields.end());
        std::shared_ptr<arrow::ChunkedArray> expected;
        ASSERT_TRUE(arrow::ipc::internal::json::ChunkedArrayFromJSON(arrow::struct_(output_fields),
                                                                     {json}, &expected)
                        .ok());
        std::vector<std::string> field_names;
        for (const auto& field : fields) {
            field_names.push_back(field->name());
        }
        ReadContextBuilder builder(path);
        builder.EnablePreciseFileIndexEvaluate(true)
            .EnablePredicateFilter(false)
            .SetReadFieldNames(field_names)
            .SetPredicate(predicate)
            .SetVectorSearch(vector_search)
            .SetFullTextSearch(full_text_search)
            .AddOption("read.batch-size", "1")
            .AddOption("test.enable-adaptive-prefetch-strategy", "false")
            .EnableLateMaterializing(false);
        if (enable_prefetch_) {
            builder.EnablePrefetch(true).SetPrefetchBatchCount(3);
        }
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<ReadContext> context, builder.Finish());
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<TableRead> read,
                             TableRead::Create(std::move(context)));
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<BatchReader> reader, read->CreateReader(split));
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::ChunkedArray> actual,
                             ReadResultCollector::CollectResult(std::move(reader)));
        ASSERT_TRUE(actual);
        ASSERT_TRUE(actual->Equals(expected)) << actual->ToString();
    }

 protected:
    std::string file_format_;
    bool enable_prefetch_ = false;
    bool embedded_index_ = false;
    IndexDataSource data_source_ = IndexDataSource::Java;
    std::shared_ptr<MemoryPool> pool_;
    std::unique_ptr<UniqueTestDirectory> dir_;
    std::string statistics_index_type_ = "read-inte-statistics-full-text";
    std::shared_ptr<MockSearchFileIndex::Statistics> statistics_ =
        std::make_shared<MockSearchFileIndex::Statistics>();
};

std::vector<std::string> GetFileFormatsForWriteAndReadInteWithIndexTest() {
    std::vector<std::string> values = {"parquet"};
    values.reserve(10);
#ifdef PAIMON_ENABLE_ORC
    values.emplace_back("orc");
#endif
    return values;
}

INSTANTIATE_TEST_SUITE_P(
    FileFormatAndPrefetchAndDataSource, WriteAndReadInteWithIndexTest,
    ::testing::Combine(::testing::ValuesIn(GetFileFormatsForWriteAndReadInteWithIndexTest()),
                       ::testing::Bool(),
                       ::testing::Values(IndexDataSource::CppV1, IndexDataSource::CppV2,
                                         IndexDataSource::Java)),
    [](const ::testing::TestParamInfo<WriteAndReadInteWithIndexTest::ParamType>& info) {
        IndexDataSource source = std::get<2>(info.param);
        std::string source_name = source == IndexDataSource::Java
                                      ? "Java"
                                      : (source == IndexDataSource::CppV1 ? "CppV1" : "CppV2");
        return std::get<0>(info.param) + (std::get<1>(info.param) ? "Prefetch" : "NoPrefetch") +
               source_name;
    });

namespace {
class ArrayPredicateReadTest : public ::testing::TestWithParam<std::string> {
 protected:
    void SetUp() override {
        dir_ = UniqueTestDirectory::Create();
        ASSERT_TRUE(dir_);
        arrow::FieldVector fields = {arrow::field("id", arrow::int32()),
                                     arrow::field("tags", arrow::list(arrow::int32())),
                                     arrow::field("payload", arrow::utf8())};
        ASSERT_OK_AND_ASSIGN(helper_, TestHelper::Create(dir_->Str(), arrow::schema(fields), {}, {},
                                                         {{Options::FILE_FORMAT, GetParam()},
                                                          {Options::BUCKET, "-1"}},
                                                         /*is_streaming_mode=*/false));
        const std::string json = R"([
            [10, null, "null"], [11, [], "empty"], [12, [null], "null element"],
            [13, [1, null, 2], "both"], [14, [2, 2], "twice"], [15, [3, 1], null],
            [16, [2, 1], "reverse"], [17, [9], "last"]
        ])";
        ASSERT_OK_AND_ASSIGN(auto batch,
                             TestHelper::MakeRecordBatch(arrow::struct_(fields), json, {}, 0, {}));
        ASSERT_OK(helper_->WriteAndCommit(std::move(batch), 0, std::nullopt));
        ASSERT_OK_AND_ASSIGN(auto splits,
                             helper_->NewScan(StartupMode::LatestFull(), std::nullopt, false));
        ASSERT_EQ(splits.size(), 1u);
        split_ = checked_pointer_cast<DataSplitImpl>(splits.front());
        ASSERT_EQ(split_->DataFiles().size(), 1u);

        // Build the expected rows from explicit input positions, independently of the filter.
        auto input = checked_pointer_cast<arrow::StructArray>(
            arrow::ipc::internal::json::ArrayFromJSON(arrow::struct_(fields), json).ValueOrDie());
        auto kinds = arrow::MakeArrayFromScalar(arrow::Int8Scalar(0), input->length()).ValueOrDie();
        expected_ = arrow::StructArray::Make(
                        {kinds, input->field(0), input->field(1), input->field(2)},
                        std::vector<std::string>{"_VALUE_KIND", "id", "tags", "payload"})
                        .ValueOrDie();

        ASSERT_OK_AND_ASSIGN(auto contains, PredicateBuilder::ArrayContains(
                                                1, "tags", FieldType::ARRAY, Literal(2)));
        ASSERT_OK_AND_ASSIGN(auto overlap, PredicateBuilder::ArraysOverlap(
                                               1, "tags", FieldType::ARRAY,
                                               {Literal(3), Literal(FieldType::INT), Literal(9)}));
        ASSERT_OK_AND_ASSIGN(
            auto all, PredicateBuilder::ArrayContainsAll(1, "tags", FieldType::ARRAY,
                                                         {Literal(2), Literal(1), Literal(2)}));
        cases_ = {{contains, {3, 4, 6}}, {overlap, {5, 7}}, {all, {3, 6}}};
    }

    void CheckRead(ReadContextBuilder* builder, const std::vector<int32_t>& positions) const {
        builder->EnablePrefetch(false).AddOption(Options::READ_BATCH_SIZE, "2");
        ASSERT_OK_AND_ASSIGN(auto context, builder->Finish());
        ASSERT_OK_AND_ASSIGN(auto read, TableRead::Create(std::move(context)));
        ASSERT_OK_AND_ASSIGN(auto reader, read->CreateReader(split_));
        ASSERT_OK_AND_ASSIGN(auto actual, ReadResultCollector::CollectResult(std::move(reader)));
        ASSERT_TRUE(actual);
        arrow::ArrayVector rows;
        for (int32_t pos : positions) {
            rows.push_back(expected_->Slice(pos, 1));
        }
        ASSERT_TRUE(actual->Equals(arrow::ChunkedArray(rows))) << actual->ToString();
    }

    std::unique_ptr<UniqueTestDirectory> dir_;
    std::unique_ptr<TestHelper> helper_;
    std::shared_ptr<DataSplitImpl> split_;
    std::shared_ptr<arrow::StructArray> expected_;
    std::vector<std::pair<std::shared_ptr<Predicate>, std::vector<int32_t>>> cases_;
};

INSTANTIATE_TEST_SUITE_P(FileFormat, ArrayPredicateReadTest,
                         ::testing::ValuesIn(GetFileFormatsForWriteAndReadInteWithIndexTest()));

TEST_P(ArrayPredicateReadTest, PredicateFilterAndLateMaterialization) {
    for (const auto& [predicate, positions] : cases_) {
        SCOPED_TRACE(predicate->ToString());
        // Neither format can push down these predicates. Check the unfiltered baseline first.
        ReadContextBuilder baseline(helper_->TablePath());
        baseline.SetPredicate(predicate).EnablePredicateFilter(false).EnableLateMaterializing(
            false);
        ASSERT_NO_FATAL_FAILURE(CheckRead(&baseline, {0, 1, 2, 3, 4, 5, 6, 7}));
        for (bool late : {false, true}) {
            SCOPED_TRACE(late);
            // Exercise each path independently. In the late path tags is the only probe column.
            ReadContextBuilder builder(helper_->TablePath());
            builder.SetPredicate(predicate).EnablePredicateFilter(!late).EnableLateMaterializing(
                late);
            ASSERT_NO_FATAL_FAILURE(CheckRead(&builder, positions));
        }
    }
}

class MockArrayIndexReader final : public FileIndexReader {
 public:
    Result<std::shared_ptr<FileIndexResult>> VisitArrayContains(const Literal& literal) override {
        EXPECT_EQ(literal, Literal(2));
        visits.push_back(Function::Type::ARRAY_CONTAINS);
        return std::make_shared<BitmapIndexResult>(
            []() -> Result<RoaringBitmap32> { return RoaringBitmap32::From({3, 4, 6}); },
            /*is_exact=*/true);
    }

    Result<std::shared_ptr<FileIndexResult>> VisitArraysOverlap(
        const std::vector<Literal>& literals) override {
        EXPECT_EQ(literals,
                  std::vector<Literal>({Literal(3), Literal(FieldType::INT), Literal(9)}));
        visits.push_back(Function::Type::ARRAYS_OVERLAP);
        // Positions 0 and 2 are false positives that require a data scan.
        return std::make_shared<BitmapIndexResult>(
            []() -> Result<RoaringBitmap32> { return RoaringBitmap32::From({0, 2, 5, 7}); },
            /*is_exact=*/false);
    }

    Result<std::shared_ptr<FileIndexResult>> VisitArrayContainsAll(
        const std::vector<Literal>& literals) override {
        EXPECT_EQ(literals, std::vector<Literal>({Literal(2), Literal(1), Literal(2)}));
        visits.push_back(Function::Type::ARRAY_CONTAINS_ALL);
        // An index may only have candidates for the first literal.
        return std::make_shared<BitmapIndexResult>(
            []() -> Result<RoaringBitmap32> { return RoaringBitmap32::From({3, 4, 6}); },
            /*is_exact=*/false);
    }

    std::vector<Function::Type> visits;
};

class MockArrayIndexer final : public FileIndexer {
 public:
    explicit MockArrayIndexer(std::shared_ptr<FileIndexReader> reader)
        : reader_(std::move(reader)) {}

    Result<std::shared_ptr<FileIndexReader>> CreateReader(
        ::ArrowSchema*, int64_t, int64_t, const std::shared_ptr<InputStream>&,
        const std::shared_ptr<MemoryPool>&) const override {
        return reader_;
    }

    Result<std::shared_ptr<FileIndexWriter>> CreateWriter(
        ::ArrowSchema*, const std::shared_ptr<MemoryPool>&) const override {
        return Status::NotImplemented("Mock array index is read-only");
    }

 private:
    std::shared_ptr<FileIndexReader> reader_;
};

class MockArrayIndexFactory final : public FileIndexerFactory {
 public:
    explicit MockArrayIndexFactory(std::shared_ptr<FileIndexReader> reader)
        : reader_(std::move(reader)) {}

    const char* Identifier() const override {
        return "array-predicate-precise-read-inte";
    }

    Result<std::unique_ptr<FileIndexer>> Create(
        const std::map<std::string, std::string>&) const override {
        return std::make_unique<MockArrayIndexer>(reader_);
    }

 private:
    std::shared_ptr<FileIndexReader> reader_;
};

TEST_P(ArrayPredicateReadTest, PreciseReadWithMockFileIndex) {
    auto index = std::make_shared<MockArrayIndexReader>();
    auto factory = std::make_unique<MockArrayIndexFactory>(index);
    const std::string identifier = factory->Identifier();
    auto* factories = FactoryCreator::GetInstance();
    factories->Register(identifier, factory.release());
    ScopeGuard unregister([&]() { factories->TEST_Unregister(identifier); });

    // A non-empty entry opens the registered reader, which supplies the candidate bitmaps.
    auto pool = GetDefaultPool();
    FileIndexFormat::ColumnIndexes indexes;
    indexes["tags"][identifier] = std::make_shared<Bytes>("mock", pool.get());
    ASSERT_OK_AND_ASSIGN(split_->DataFiles().front()->embedded_index,
                         MockSearchFileIndex::Serialize(indexes, pool));
    // Precise reads recheck inexact candidates against the data, so the final matches must
    // agree with the same predicates evaluated without an index.
    for (const auto& [predicate, expected_matches] : cases_) {
        SCOPED_TRACE(predicate->ToString());
        index->visits.clear();
        ReadContextBuilder builder(helper_->TablePath());
        builder.SetPredicate(predicate)
            .EnablePreciseFileIndexEvaluate(true)
            .EnablePredicateFilter(false)
            .EnableLateMaterializing(false);
        ASSERT_NO_FATAL_FAILURE(CheckRead(&builder, expected_matches));
        ASSERT_EQ(index->visits, std::vector<Function::Type>({predicate->GetFunction().GetType()}));
    }
}
}  // namespace

class FileIndexAlignmentInteTest : public ::testing::TestWithParam<int32_t> {
 protected:
    void CreateTable(std::map<std::string, std::string> options) {
        dir_ = UniqueTestDirectory::Create();
        ASSERT_TRUE(dir_);
        options[Options::FILE_FORMAT] = "parquet";
        options[Options::BUCKET] = "1";
        options[Options::BUCKET_KEY] = "id";
        options[Options::FILE_INDEX_IN_MANIFEST_THRESHOLD] = "0B";
        options[Options::FILE_INDEX_FORMAT_VERSION] = std::to_string(GetParam());
        ASSERT_OK_AND_ASSIGN(helper_, TestHelper::Create(dir_->Str(), arrow::schema(fields_), {},
                                                         {}, options, /*is_streaming_mode=*/false));
    }

    Result<std::unique_ptr<RecordBatch>> MakeBatch() const {
        return TestHelper::MakeRecordBatch(arrow::struct_(fields_), "[[1,10],[2,10],[1,20]]", {}, 0,
                                           {});
    }

    Result<FileIndexFormatUtils::FileIndexEntries> ReadEntries(const std::string& path) const {
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<InputStream> input,
                               dir_->GetFileSystem()->Open(path));
        ScopeGuard close([&input]() { [[maybe_unused]] Status ignored = input->Close(); });
        return FileIndexFormatUtils::ReadIndexEntries(input, pool_);
    }

    void CheckQuery(const std::shared_ptr<Split>& split, int32_t field_index, int32_t value,
                    const std::string& expected_rows) const {
        ReadContextBuilder builder(helper_->TablePath());
        // All three rows share a row group. Only the bitmap should select the matching rows.
        builder
            .SetPredicate(PredicateBuilder::Equal(field_index, fields_[field_index]->name(),
                                                  FieldType::INT, Literal(value)))
            .EnablePredicateFilter(false)
            .EnablePreciseFileIndexEvaluate(false)
            .EnableLateMaterializing(false);
        ASSERT_OK_AND_ASSIGN(auto context, builder.Finish());
        ASSERT_OK_AND_ASSIGN(auto read, TableRead::Create(std::move(context)));
        ASSERT_OK_AND_ASSIGN(auto reader, read->CreateReader(split));
        ASSERT_OK_AND_ASSIGN(auto actual, ReadResultCollector::CollectResult(std::move(reader)));
        ASSERT_TRUE(actual);
        auto type =
            arrow::struct_({SpecialFields::ValueKind().ArrowField(), fields_[0], fields_[1]});
        std::shared_ptr<arrow::ChunkedArray> expected;
        ASSERT_TRUE(
            arrow::ipc::internal::json::ChunkedArrayFromJSON(type, {expected_rows}, &expected)
                .ok());
        ASSERT_TRUE(actual->Equals(*expected)) << actual->ToString();
    }

    void CheckCommittedIndexes() const {
        ASSERT_OK_AND_ASSIGN(auto splits, helper_->NewScan(StartupMode::LatestFull(), std::nullopt,
                                                           /*is_streaming=*/false));
        ASSERT_EQ(1u, splits.size());
        auto split = std::dynamic_pointer_cast<DataSplitImpl>(splits.front());
        ASSERT_TRUE(split);
        ASSERT_EQ(1u, split->DataFiles().size());
        const auto& file = split->DataFiles().front();
        ASSERT_FALSE(file->embedded_index);
        ASSERT_EQ(1u, file->extra_files.size());
        ASSERT_TRUE(file->extra_files.front());
        ASSERT_OK_AND_ASSIGN(auto entries, ReadEntries(PathUtil::JoinPath(
                                               split->BucketPath(), *file->extra_files.front())));
        ASSERT_EQ(2u, entries.size());
        for (const auto& field : fields_) {
            SCOPED_TRACE(field->name());
            ASSERT_EQ(1u, entries.count(field->name()));
            const auto& indexes = entries.at(field->name());
            ASSERT_EQ(1u, indexes.size());
            ASSERT_EQ(1u, indexes.count("bitmap"));
            const auto& [offset, length] = indexes.at("bitmap");
            ASSERT_GT(offset, 0);
            ASSERT_EQ(0, offset % 4096);
            ASSERT_GT(length, 0);
        }
        ASSERT_NO_FATAL_FAILURE(CheckQuery(split, 0, 1, "[[0,1,10],[0,1,20]]"));
        ASSERT_NO_FATAL_FAILURE(CheckQuery(split, 1, 10, "[[0,1,10],[0,2,10]]"));
    }

    arrow::FieldVector fields_ = {arrow::field("id", arrow::int32()),
                                  arrow::field("value", arrow::int32())};
    std::shared_ptr<MemoryPool> pool_ = GetDefaultPool();
    std::unique_ptr<UniqueTestDirectory> dir_;
    std::unique_ptr<TestHelper> helper_;
};

TEST_P(FileIndexAlignmentInteTest, WriteAndQueryAlignedIndexes) {
    ASSERT_NO_FATAL_FAILURE(CreateTable({{"file-index.bitmap.columns", "id,value"},
                                         {Options::FILE_INDEX_PAYLOAD_ALIGNMENT, "4096"}}));
    ASSERT_OK_AND_ASSIGN(auto batch, MakeBatch());
    ASSERT_OK(helper_->WriteAndCommit(std::move(batch), 0, std::nullopt));
    CheckCommittedIndexes();
}

TEST_P(FileIndexAlignmentInteTest, AttachAndQueryNewAndExistingAlignedIndexes) {
    ASSERT_NO_FATAL_FAILURE(CreateTable({{"file-index.bitmap.columns", "id"}}));
    ASSERT_OK_AND_ASSIGN(auto batch, MakeBatch());
    ASSERT_OK(helper_->write_->Write(std::move(batch)));
    ASSERT_OK_AND_ASSIGN(auto pending, helper_->write_->PrepareCommit(/*wait_compaction=*/true, 0));
    ASSERT_EQ(1u, pending.size());
    const std::string bucket = PathUtil::JoinPath(helper_->TablePath(), "bucket-0");
    ASSERT_OK_AND_ASSIGN(auto files, pending.front()->GetAddedDataFiles(bucket));
    ASSERT_EQ(1u, files.size());
    ASSERT_OK_AND_ASSIGN(auto original, ReadEntries(files.front().file_path + ".index"));
    ASSERT_EQ(1u, original.size());
    ASSERT_EQ(1u, original.count("id"));
    ASSERT_EQ(1u, original.at("id").count("bitmap"));
    const auto& [old_offset, old_length] = original.at("id").at("bitmap");
    ASSERT_GT(old_length, 0);
    ASSERT_GT(old_offset, 0);
    ASSERT_NE(0, old_offset % 4096);

    BitmapFileIndex bitmap({});
    ::ArrowSchema value_schema;
    ASSERT_TRUE(arrow::ExportSchema(*arrow::schema({fields_[1]}), &value_schema).ok());
    ASSERT_OK_AND_ASSIGN(auto writer, bitmap.CreateWriter(&value_schema, pool_));
    ASSERT_OK_AND_ASSIGN(auto values, TestHelper::MakeRecordBatch(arrow::struct_({fields_[1]}),
                                                                  "[[10],[10],[20]]", {}, 0, {}));
    ASSERT_OK(writer->AddBatch(values->GetData()));
    ASSERT_OK_AND_ASSIGN(auto bytes, writer->SerializedBytes());
    ASSERT_TRUE(bytes);
    auto input = std::make_shared<ByteArrayInputStream>(bytes->data(), bytes->size());
    ASSERT_OK_AND_ASSIGN(
        auto updated,
        AppendFileIndexWrite::AttachIndexes(
            helper_->TablePath(), "main", {{Options::FILE_INDEX_PAYLOAD_ALIGNMENT, "4096"}},
            pending, {{files.front().file_name, {{"value", "bitmap", input}}}},
            dir_->GetFileSystem(), pool_));
    ASSERT_OK(helper_->commit_->Commit(updated, 0));
    CheckCommittedIndexes();
}

INSTANTIATE_TEST_SUITE_P(ContainerVersions, FileIndexAlignmentInteTest, ::testing::Values(1, 2));

TEST_P(WriteAndReadInteWithIndexTest, TestSimple) {
    std::vector<DataField> read_fields = {SpecialFields::ValueKind(),
                                          DataField(0, arrow::field("f0", arrow::utf8())),
                                          DataField(1, arrow::field("f1", arrow::int32())),
                                          DataField(2, arrow::field("f2", arrow::int32())),
                                          DataField(3, arrow::field("f3", arrow::float64()))};
    std::shared_ptr<arrow::DataType> arrow_data_type =
        DataField::ConvertDataFieldsToArrowStructType(read_fields);
    std::string path;
    std::shared_ptr<DataSplitImpl> split;
    if (data_source_ != IndexDataSource::Java) {
        ASSERT_NO_FATAL_FAILURE(WriteCppTable(
            read_fields, kBitmapData, {{"file-index.bitmap.columns", "f0,f1,f2"}}, &path, &split));
    } else {
        path = GetDataDir() + "/" + file_format_ +
               "/append_with_bitmap_no_embedding.db/append_with_bitmap_no_embedding/";
        std::string file_name;
        if (file_format_ == "orc") {
            file_name = "data-414509f5-e40c-4245-b992-bbf486778ac9-0.orc";
        } else if (file_format_ == "parquet") {
            file_name = "data-783929b2-49d4-4006-a898-194a62e3278d-0.parquet";
        }

        auto data_file_meta = std::make_shared<DataFileMeta>(
            file_name, /*file_size=*/689,
            /*row_count=*/8, /*min_key=*/BinaryRow::EmptyRow(),
            /*max_key=*/BinaryRow::EmptyRow(), /*key_stats=*/SimpleStats::EmptyStats(),
            /*value_stats=*/SimpleStats::EmptyStats(), /*min_sequence_number=*/0,
            /*max_sequence_number=*/7, /*schema_id=*/0,
            /*level=*/0,
            /*extra_files=*/
            std::vector<std::optional<std::string>>({file_name + ".index"}),
            /*creation_time=*/Timestamp(0ll, 0), /*delete_row_count=*/0,
            /*embedded_index=*/nullptr, FileSource::Append(),
            /*value_stats_cols=*/std::nullopt,
            /*external_path=*/std::nullopt, /*first_row_id=*/std::nullopt,
            /*write_cols=*/std::nullopt,
            /*column_max_sequence_numbers=*/std::nullopt);
        DataSplitImpl::Builder builder(BinaryRow::EmptyRow(), /*bucket=*/0,
                                       /*bucket_path=*/path + "bucket-0/", {data_file_meta});
        ASSERT_OK_AND_ASSIGN(
            split, builder.WithSnapshot(1).IsStreaming(false).RawConvertible(true).Build());
    }

    auto predicate =
        PredicateBuilder::Equal(/*field_index=*/0, /*field_name=*/"f0", FieldType::STRING,
                                Literal(FieldType::STRING, "Alice", 5));
    std::shared_ptr<arrow::ChunkedArray> expected_array;
    auto array_status = arrow::ipc::internal::json::ChunkedArrayFromJSON(arrow_data_type, {R"([
[0, "Alice", 10, 1, 11.1],
[0, "Alice", 20, null, 18.1]
    ])"},
                                                                         &expected_array);
    ASSERT_TRUE(array_status.ok());

    ReadContextBuilder context_builder(path);
    context_builder.AddOption("read.batch-size", "2")
        .AddOption("test.enable-adaptive-prefetch-strategy", "false")
        .AddOption("orc.read.enable-metrics", "true")
        .SetPredicate(predicate);
    if (enable_prefetch_) {
        context_builder.EnablePrefetch(true).SetPrefetchBatchCount(3);
    }
    ASSERT_OK_AND_ASSIGN(auto read_context, context_builder.Finish());
    ASSERT_OK_AND_ASSIGN(auto table_read, TableRead::Create(std::move(read_context)));
    ASSERT_OK_AND_ASSIGN(auto batch_reader, table_read->CreateReader(split));
    ASSERT_OK_AND_ASSIGN(auto result_array, ReadResultCollector::CollectResult(batch_reader.get()));
    std::shared_ptr<Metrics> read_metrics = batch_reader->GetReaderMetrics();
    ASSERT_TRUE(result_array);
    ASSERT_TRUE(result_array->Equals(*expected_array));

    // test metrics
    if (file_format_ == "orc") {
        ASSERT_OK_AND_ASSIGN(uint64_t io_count, read_metrics->GetCounter("orc.read.io.count"));
        ASSERT_GT(io_count, 0);
        ASSERT_OK_AND_ASSIGN(uint64_t latency,
                             read_metrics->GetCounter("orc.read.inclusive.latency.us"));
        ASSERT_GT(latency, 0);
    }
}

TEST_P(WriteAndReadInteWithIndexTest, TestReadWithFileIndexWriteDisabled) {
    if (data_source_ == IndexDataSource::Java) {
        GTEST_SKIP() << "This test writes a table with file index writing disabled";
    }
    auto id = arrow::field("id", arrow::int32());
    auto options = CppOptions(
        {{"file-index.bitmap.columns", "id"}, {Options::FILE_INDEX_WRITE_ENABLED, "false"}});
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<TestHelper> helper,
                         TestHelper::Create(dir_->Str(), arrow::schema({id}), {}, {}, options,
                                            /*is_streaming_mode=*/false));
    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<RecordBatch> batch,
        TestHelper::MakeRecordBatch(arrow::struct_({id}), "[[1],[2],[3]]", {}, 0, {}));
    ASSERT_OK(helper->WriteAndCommit(std::move(batch), 0, std::nullopt));
    ASSERT_OK_AND_ASSIGN(auto splits, helper->NewScan(StartupMode::LatestFull(), std::nullopt,
                                                      /*is_streaming=*/false));

    // Both min and max satisfy id != 2, so pushdown must keep the block containing 2.
    auto predicate = PredicateBuilder::NotEqual(0, "id", FieldType::INT, Literal(2));
    auto read_type = arrow::struct_({SpecialFields::ValueKind().ArrowField(), id});
    std::shared_ptr<arrow::ChunkedArray> expected;
    ASSERT_TRUE(arrow::ipc::internal::json::ChunkedArrayFromJSON(read_type, {"[[0,1],[0,2],[0,3]]"},
                                                                 &expected)
                    .ok());
    CheckResult(helper->TablePath(), splits, predicate, expected);
}

TEST_P(WriteAndReadInteWithIndexTest, TestReadWithLimits) {
    std::vector<DataField> read_fields = {SpecialFields::ValueKind(),
                                          DataField(0, arrow::field("f0", arrow::utf8())),
                                          DataField(1, arrow::field("f1", arrow::int32())),
                                          DataField(2, arrow::field("f2", arrow::int32())),
                                          DataField(3, arrow::field("f3", arrow::float64()))};
    std::shared_ptr<arrow::DataType> arrow_data_type =
        DataField::ConvertDataFieldsToArrowStructType(read_fields);
    std::string path;
    std::shared_ptr<DataSplitImpl> split;
    if (data_source_ != IndexDataSource::Java) {
        ASSERT_NO_FATAL_FAILURE(WriteCppTable(
            read_fields, kBitmapData, {{"file-index.bitmap.columns", "f0,f1,f2"}}, &path, &split));
    } else {
        path = GetDataDir() + "/" + file_format_ +
               "/append_with_bitmap_no_embedding.db/append_with_bitmap_no_embedding/";
        std::string file_name;
        if (file_format_ == "orc") {
            file_name = "data-414509f5-e40c-4245-b992-bbf486778ac9-0.orc";
        } else if (file_format_ == "parquet") {
            file_name = "data-783929b2-49d4-4006-a898-194a62e3278d-0.parquet";
        }

        auto data_file_meta = std::make_shared<DataFileMeta>(
            file_name, /*file_size=*/689,
            /*row_count=*/8, /*min_key=*/BinaryRow::EmptyRow(),
            /*max_key=*/BinaryRow::EmptyRow(), /*key_stats=*/SimpleStats::EmptyStats(),
            /*value_stats=*/SimpleStats::EmptyStats(), /*min_sequence_number=*/0,
            /*max_sequence_number=*/7, /*schema_id=*/0,
            /*level=*/0,
            /*extra_files=*/
            std::vector<std::optional<std::string>>({file_name + ".index"}),
            /*creation_time=*/Timestamp(0ll, 0), /*delete_row_count=*/0,
            /*embedded_index=*/nullptr, FileSource::Append(),
            /*value_stats_cols=*/std::nullopt,
            /*external_path=*/std::nullopt, /*first_row_id=*/std::nullopt,
            /*write_cols=*/std::nullopt,
            /*column_max_sequence_numbers=*/std::nullopt);
        DataSplitImpl::Builder builder(BinaryRow::EmptyRow(), /*bucket=*/0,
                                       /*bucket_path=*/path + "bucket-0/", {data_file_meta});
        ASSERT_OK_AND_ASSIGN(
            split, builder.WithSnapshot(1).IsStreaming(false).RawConvertible(true).Build());
    }

    auto predicate =
        PredicateBuilder::NotEqual(/*field_index=*/0, /*field_name=*/"f0", FieldType::STRING,
                                   Literal(FieldType::STRING, "Alice", 5));
    ReadContextBuilder context_builder(path);
    context_builder.AddOption(Options::FILE_FORMAT, "orc")
        .AddOption("test.enable-adaptive-prefetch-strategy", "false")
        .AddOption(Options::READ_BATCH_SIZE, "1")
        .AddOption("orc.read.enable-metrics", "true")
        .SetPredicate(predicate);
    if (enable_prefetch_) {
        context_builder.EnablePrefetch(true).SetPrefetchBatchCount(3);
    }
    ASSERT_OK_AND_ASSIGN(auto read_context, context_builder.Finish());
    ASSERT_OK_AND_ASSIGN(auto table_read, TableRead::Create(std::move(read_context)));
    ASSERT_OK_AND_ASSIGN(auto batch_reader, table_read->CreateReader(split));
    // simulate read limits, only read 3 batches
    std::vector<BatchReader::ReadBatch> batches;
    for (int32_t i = 0; i < 3; i++) {
        ASSERT_OK_AND_ASSIGN(BatchReader::ReadBatch batch, batch_reader->NextBatch());
        batches.push_back(std::move(batch));
    }
    batch_reader->Close();
    std::shared_ptr<Metrics> read_metrics = batch_reader->GetReaderMetrics();
    batch_reader.reset();

    for (BatchReader::ReadBatch& batch : batches) {
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::Array> array,
                             ReadResultCollector::GetArray(std::move(batch)));
        ASSERT_TRUE(array);
        ASSERT_EQ(array->length(), 1);
    }

    // test metrics
    if (file_format_ == "orc") {
        ASSERT_TRUE(read_metrics);
        ASSERT_OK_AND_ASSIGN(uint64_t io_count, read_metrics->GetCounter("orc.read.io.count"));
        ASSERT_GT(io_count, 0);
        ASSERT_OK_AND_ASSIGN(uint64_t latency,
                             read_metrics->GetCounter("orc.read.inclusive.latency.us"));
        ASSERT_GT(latency, 0);
    }
}

TEST_P(WriteAndReadInteWithIndexTest, TestEmbeddingBitmapIndex) {
    std::vector<DataField> read_fields = {SpecialFields::ValueKind(),
                                          DataField(0, arrow::field("f0", arrow::utf8())),
                                          DataField(1, arrow::field("f1", arrow::int32())),
                                          DataField(2, arrow::field("f2", arrow::int32())),
                                          DataField(3, arrow::field("f3", arrow::float64()))};
    std::shared_ptr<arrow::DataType> arrow_data_type =
        DataField::ConvertDataFieldsToArrowStructType(read_fields);
    std::string path;
    std::shared_ptr<DataSplitImpl> split;
    if (data_source_ != IndexDataSource::Java) {
        ASSERT_NO_FATAL_FAILURE(WriteCppTable(
            read_fields, kBitmapData, {{"file-index.bitmap.columns", "f0,f1,f2"}}, &path, &split));
    } else {
        path = GetDataDir() + "/" + file_format_ + "/append_with_bitmap.db/append_with_bitmap/";
        std::string file_name;
        if (file_format_ == "orc") {
            file_name = "data-62feb610-c83f-4217-9b50-bbad9cd08eb4-0.orc";
        } else if (file_format_ == "parquet") {
            file_name = "data-54b396b6-df2d-4c6a-a0ae-b6a5afb612d7-0.parquet";
        }

        std::vector<uint8_t> embedded_bytes = {
            0,  5,   78,  78,  208, 26,  53,  174, 0,   0,   0,   1,   0,   0,   0,   96,  0,   0,
            0,  3,   0,   2,   102, 48,  0,   0,   0,   1,   0,   6,   98,  105, 116, 109, 97,  112,
            0,  0,   0,   96,  0,   0,   0,   176, 0,   2,   102, 49,  0,   0,   0,   1,   0,   6,
            98, 105, 116, 109, 97,  112, 0,   0,   1,   16,  0,   0,   0,   102, 0,   2,   102, 50,
            0,  0,   0,   1,   0,   6,   98,  105, 116, 109, 97,  112, 0,   0,   1,   118, 0,   0,
            0,  108, 0,   0,   0,   0,   2,   0,   0,   0,   8,   0,   0,   0,   5,   0,   0,   0,
            0,  1,   0,   0,   0,   5,   65,  108, 105, 99,  101, 0,   0,   0,   0,   0,   0,   0,
            85, 0,   0,   0,   5,   0,   0,   0,   5,   65,  108, 105, 99,  101, 0,   0,   0,   0,
            0,  0,   0,   20,  0,   0,   0,   3,   66,  111, 98,  0,   0,   0,   20,  0,   0,   0,
            20, 0,   0,   0,   5,   69,  109, 105, 108, 121, 255, 255, 255, 253, 255, 255, 255, 255,
            0,  0,   0,   4,   76,  117, 99,  121, 255, 255, 255, 251, 255, 255, 255, 255, 0,   0,
            0,  4,   84,  111, 110, 121, 0,   0,   0,   40,  0,   0,   0,   20,  58,  48,  0,   0,
            1,  0,   0,   0,   0,   0,   1,   0,   16,  0,   0,   0,   0,   0,   7,   0,   58,  48,
            0,  0,   1,   0,   0,   0,   0,   0,   1,   0,   16,  0,   0,   0,   1,   0,   5,   0,
            58, 48,  0,   0,   1,   0,   0,   0,   0,   0,   1,   0,   16,  0,   0,   0,   3,   0,
            6,  0,   2,   0,   0,   0,   8,   0,   0,   0,   2,   0,   0,   0,   0,   1,   0,   0,
            0,  10,  0,   0,   0,   0,   0,   0,   0,   28,  0,   0,   0,   2,   0,   0,   0,   10,
            0,  0,   0,   22,  0,   0,   0,   26,  0,   0,   0,   20,  0,   0,   0,   0,   0,   0,
            0,  22,  58,  48,  0,   0,   1,   0,   0,   0,   0,   0,   2,   0,   16,  0,   0,   0,
            4,  0,   6,   0,   7,   0,   58,  48,  0,   0,   1,   0,   0,   0,   0,   0,   4,   0,
            16, 0,   0,   0,   0,   0,   1,   0,   2,   0,   3,   0,   5,   0,   2,   0,   0,   0,
            8,  0,   0,   0,   2,   1,   255, 255, 255, 248, 0,   0,   0,   18,  0,   0,   0,   1,
            0,  0,   0,   0,   0,   0,   0,   0,   0,   0,   0,   28,  0,   0,   0,   2,   0,   0,
            0,  0,   0,   0,   0,   0,   0,   0,   0,   22,  0,   0,   0,   1,   0,   0,   0,   22,
            0,  0,   0,   24,  58,  48,  0,   0,   1,   0,   0,   0,   0,   0,   2,   0,   16,  0,
            0,  0,   2,   0,   3,   0,   6,   0,   58,  48,  0,   0,   1,   0,   0,   0,   0,   0,
            3,  0,   16,  0,   0,   0,   0,   0,   1,   0,   4,   0,   5,   0};
        auto embedded_index = std::make_shared<Bytes>(embedded_bytes.size(), pool_.get());
        memcpy(embedded_index->data(), reinterpret_cast<const void*>(embedded_bytes.data()),
               embedded_bytes.size());
        auto data_file_meta = std::make_shared<DataFileMeta>(
            file_name, /*file_size=*/689,
            /*row_count=*/8, /*min_key=*/BinaryRow::EmptyRow(),
            /*max_key=*/BinaryRow::EmptyRow(), /*key_stats=*/SimpleStats::EmptyStats(),
            /*value_stats=*/SimpleStats::EmptyStats(), /*min_sequence_number=*/0,
            /*max_sequence_number=*/7, /*schema_id=*/0,
            /*level=*/0,
            /*extra_files=*/std::vector<std::optional<std::string>>(),
            /*creation_time=*/Timestamp(0ll, 0), /*delete_row_count=*/0,
            /*embedded_index=*/embedded_index, FileSource::Append(),
            /*value_stats_cols=*/std::nullopt,
            /*external_path=*/std::nullopt, /*first_row_id=*/std::nullopt,
            /*write_cols=*/std::nullopt,
            /*column_max_sequence_numbers=*/std::nullopt);
        DataSplitImpl::Builder builder(BinaryRow::EmptyRow(), /*bucket=*/0,
                                       /*bucket_path=*/path + "bucket-0/", {data_file_meta});
        ASSERT_OK_AND_ASSIGN(
            split, builder.WithSnapshot(1).IsStreaming(false).RawConvertible(true).Build());
    }
    CheckResultForBitmapWithSingleRowGroup(path, arrow_data_type, split);
}

TEST_P(WriteAndReadInteWithIndexTest, TestBitmapWithV1) {
    std::vector<DataField> read_fields = {SpecialFields::ValueKind(),
                                          DataField(0, arrow::field("f0", arrow::utf8())),
                                          DataField(1, arrow::field("f1", arrow::int32())),
                                          DataField(2, arrow::field("f2", arrow::int32())),
                                          DataField(3, arrow::field("f3", arrow::float64()))};
    std::shared_ptr<arrow::DataType> arrow_data_type =
        DataField::ConvertDataFieldsToArrowStructType(read_fields);
    std::string path;
    std::shared_ptr<DataSplitImpl> split;
    if (data_source_ != IndexDataSource::Java) {
        ASSERT_NO_FATAL_FAILURE(WriteCppTable(read_fields, kBitmapData,
                                              {{"file-index.bitmap.columns", "f0,f1,f2"},
                                               {"file-index.bitmap.f0.version", "1"},
                                               {"file-index.bitmap.f1.version", "1"},
                                               {"file-index.bitmap.f2.version", "1"}},
                                              &path, &split));
    } else {
        path =
            GetDataDir() + "/" + file_format_ + "/append_with_bitmap_v1.db/append_with_bitmap_v1/";
        std::string file_name;
        if (file_format_ == "orc") {
            file_name = "data-c29cf741-80ce-4b74-9cf3-e42efef557b3-0.orc";
        } else if (file_format_ == "parquet") {
            file_name = "data-6b38a150-c99c-4add-a449-a48a5d34e36c-0.parquet";
        }

        std::vector<uint8_t> embedded_bytes = {
            0,   5,   78,  78,  208, 26,  53,  174, 0,   0,   0,   1,   0,  0,   0,   96,  0,   0,
            0,   3,   0,   2,   102, 48,  0,   0,   0,   1,   0,   6,   98, 105, 116, 109, 97,  112,
            0,   0,   0,   96,  0,   0,   0,   131, 0,   2,   102, 49,  0,  0,   0,   1,   0,   6,
            98,  105, 116, 109, 97,  112, 0,   0,   0,   227, 0,   0,   0,  74,  0,   2,   102, 50,
            0,   0,   0,   1,   0,   6,   98,  105, 116, 109, 97,  112, 0,  0,   1,   45,  0,   0,
            0,   76,  0,   0,   0,   0,   1,   0,   0,   0,   8,   0,   0,  0,   5,   0,   0,   0,
            0,   5,   65,  108, 105, 99,  101, 0,   0,   0,   0,   0,   0,  0,   4,   76,  117, 99,
            121, 255, 255, 255, 251, 0,   0,   0,   3,   66,  111, 98,  0,  0,   0,   20,  0,   0,
            0,   5,   69,  109, 105, 108, 121, 255, 255, 255, 253, 0,   0,  0,   4,   84,  111, 110,
            121, 0,   0,   0,   40,  58,  48,  0,   0,   1,   0,   0,   0,  0,   0,   1,   0,   16,
            0,   0,   0,   0,   0,   7,   0,   58,  48,  0,   0,   1,   0,  0,   0,   0,   0,   1,
            0,   16,  0,   0,   0,   1,   0,   5,   0,   58,  48,  0,   0,  1,   0,   0,   0,   0,
            0,   1,   0,   16,  0,   0,   0,   3,   0,   6,   0,   1,   0,  0,   0,   8,   0,   0,
            0,   2,   0,   0,   0,   0,   20,  0,   0,   0,   0,   0,   0,  0,   10,  0,   0,   0,
            22,  58,  48,  0,   0,   1,   0,   0,   0,   0,   0,   2,   0,  16,  0,   0,   0,   4,
            0,   6,   0,   7,   0,   58,  48,  0,   0,   1,   0,   0,   0,  0,   0,   4,   0,   16,
            0,   0,   0,   0,   0,   1,   0,   2,   0,   3,   0,   5,   0,  1,   0,   0,   0,   8,
            0,   0,   0,   2,   1,   255, 255, 255, 248, 0,   0,   0,   0,  0,   0,   0,   0,   0,
            0,   0,   1,   0,   0,   0,   22,  58,  48,  0,   0,   1,   0,  0,   0,   0,   0,   2,
            0,   16,  0,   0,   0,   2,   0,   3,   0,   6,   0,   58,  48, 0,   0,   1,   0,   0,
            0,   0,   0,   3,   0,   16,  0,   0,   0,   0,   0,   1,   0,  4,   0,   5,   0};
        auto embedded_index = std::make_shared<Bytes>(embedded_bytes.size(), pool_.get());
        memcpy(embedded_index->data(), reinterpret_cast<const void*>(embedded_bytes.data()),
               embedded_bytes.size());
        auto data_file_meta = std::make_shared<DataFileMeta>(
            file_name, /*file_size=*/689,
            /*row_count=*/8, /*min_key=*/BinaryRow::EmptyRow(),
            /*max_key=*/BinaryRow::EmptyRow(), /*key_stats=*/SimpleStats::EmptyStats(),
            /*value_stats=*/SimpleStats::EmptyStats(), /*min_sequence_number=*/0,
            /*max_sequence_number=*/7, /*schema_id=*/0,
            /*level=*/0,
            /*extra_files=*/std::vector<std::optional<std::string>>(),
            /*creation_time=*/Timestamp(0ll, 0), /*delete_row_count=*/0,
            /*embedded_index=*/embedded_index, FileSource::Append(),
            /*value_stats_cols=*/std::nullopt,
            /*external_path=*/std::nullopt, /*first_row_id=*/std::nullopt,
            /*write_cols=*/std::nullopt,
            /*column_max_sequence_numbers=*/std::nullopt);
        DataSplitImpl::Builder builder(BinaryRow::EmptyRow(), /*bucket=*/0,
                                       /*bucket_path=*/path + "bucket-0/", {data_file_meta});
        ASSERT_OK_AND_ASSIGN(
            split, builder.WithSnapshot(1).IsStreaming(false).RawConvertible(true).Build());
    }
    CheckResultForBitmapWithSingleRowGroup(path, arrow_data_type, split);
}

TEST_P(WriteAndReadInteWithIndexTest, TestNoEmbeddingBitmapIndex) {
    std::vector<DataField> read_fields = {SpecialFields::ValueKind(),
                                          DataField(0, arrow::field("f0", arrow::utf8())),
                                          DataField(1, arrow::field("f1", arrow::int32())),
                                          DataField(2, arrow::field("f2", arrow::int32())),
                                          DataField(3, arrow::field("f3", arrow::float64()))};
    std::shared_ptr<arrow::DataType> arrow_data_type =
        DataField::ConvertDataFieldsToArrowStructType(read_fields);
    std::string path;
    std::shared_ptr<DataSplitImpl> split;
    if (data_source_ != IndexDataSource::Java) {
        ASSERT_NO_FATAL_FAILURE(WriteCppTable(
            read_fields, kBitmapData, {{"file-index.bitmap.columns", "f0,f1,f2"}}, &path, &split));
    } else {
        path = GetDataDir() + "/" + file_format_ +
               "/append_with_bitmap_no_embedding.db/append_with_bitmap_no_embedding/";
        std::string file_name;
        if (file_format_ == "orc") {
            file_name = "data-414509f5-e40c-4245-b992-bbf486778ac9-0.orc";
        } else if (file_format_ == "parquet") {
            file_name = "data-783929b2-49d4-4006-a898-194a62e3278d-0.parquet";
        }

        auto data_file_meta = std::make_shared<DataFileMeta>(
            file_name, /*file_size=*/689,
            /*row_count=*/8, /*min_key=*/BinaryRow::EmptyRow(),
            /*max_key=*/BinaryRow::EmptyRow(), /*key_stats=*/SimpleStats::EmptyStats(),
            /*value_stats=*/SimpleStats::EmptyStats(), /*min_sequence_number=*/0,
            /*max_sequence_number=*/7, /*schema_id=*/0,
            /*level=*/0,
            /*extra_files=*/
            std::vector<std::optional<std::string>>({file_name + ".index"}),
            /*creation_time=*/Timestamp(0ll, 0), /*delete_row_count=*/0,
            /*embedded_index=*/nullptr, FileSource::Append(),
            /*value_stats_cols=*/std::nullopt,
            /*external_path=*/std::nullopt, /*first_row_id=*/std::nullopt,
            /*write_cols=*/std::nullopt,
            /*column_max_sequence_numbers=*/std::nullopt);
        DataSplitImpl::Builder builder(BinaryRow::EmptyRow(), /*bucket=*/0,
                                       /*bucket_path=*/path + "bucket-0/", {data_file_meta});
        ASSERT_OK_AND_ASSIGN(
            split, builder.WithSnapshot(1).IsStreaming(false).RawConvertible(true).Build());
    }
    CheckResultForBitmapWithSingleRowGroup(path, arrow_data_type, split);
}

TEST_P(WriteAndReadInteWithIndexTest, TestBitmapIndexWithLateMaterializing) {
    std::vector<DataField> read_fields = {SpecialFields::ValueKind(),
                                          DataField(0, arrow::field("f0", arrow::utf8())),
                                          DataField(1, arrow::field("f1", arrow::int32())),
                                          DataField(2, arrow::field("f2", arrow::int32())),
                                          DataField(3, arrow::field("f3", arrow::float64()))};
    std::shared_ptr<arrow::DataType> arrow_data_type =
        DataField::ConvertDataFieldsToArrowStructType(read_fields);
    std::string path;
    std::shared_ptr<DataSplitImpl> split;
    if (data_source_ != IndexDataSource::Java) {
        ASSERT_NO_FATAL_FAILURE(WriteCppTable(
            read_fields, kBitmapData, {{"file-index.bitmap.columns", "f0,f1,f2"}}, &path, &split));
    } else {
        path = GetDataDir() + "/" + file_format_ +
               "/append_with_bitmap_no_embedding.db/append_with_bitmap_no_embedding/";
        std::string file_name;
        if (file_format_ == "orc") {
            file_name = "data-414509f5-e40c-4245-b992-bbf486778ac9-0.orc";
        } else if (file_format_ == "parquet") {
            file_name = "data-783929b2-49d4-4006-a898-194a62e3278d-0.parquet";
        }

        auto data_file_meta = std::make_shared<DataFileMeta>(
            file_name, /*file_size=*/689,
            /*row_count=*/8, /*min_key=*/BinaryRow::EmptyRow(),
            /*max_key=*/BinaryRow::EmptyRow(), /*key_stats=*/SimpleStats::EmptyStats(),
            /*value_stats=*/SimpleStats::EmptyStats(), /*min_sequence_number=*/0,
            /*max_sequence_number=*/7, /*schema_id=*/0,
            /*level=*/0,
            /*extra_files=*/
            std::vector<std::optional<std::string>>({file_name + ".index"}),
            /*creation_time=*/Timestamp(0ll, 0), /*delete_row_count=*/0,
            /*embedded_index=*/nullptr, FileSource::Append(),
            /*value_stats_cols=*/std::nullopt,
            /*external_path=*/std::nullopt, /*first_row_id=*/std::nullopt,
            /*write_cols=*/std::nullopt,
            /*column_max_sequence_numbers=*/std::nullopt);
        DataSplitImpl::Builder builder(BinaryRow::EmptyRow(), /*bucket=*/0,
                                       /*bucket_path=*/path + "bucket-0/", {data_file_meta});
        ASSERT_OK_AND_ASSIGN(
            split, builder.WithSnapshot(1).IsStreaming(false).RawConvertible(true).Build());
    }

    std::string literal_str = "Bob";
    auto predicate = PredicateBuilder::Equal(
        /*field_index=*/0, /*field_name=*/"f0", FieldType::STRING,
        Literal(FieldType::STRING, literal_str.data(), literal_str.size()));

    ReadContextBuilder context_builder(path);
    context_builder.AddOption("read.batch-size", "2")
        .AddOption("test.enable-adaptive-prefetch-strategy", "false")
        .SetPredicate(predicate)
        .EnablePredicateFilter(true)
        .EnableLateMaterializing(true);
    if (enable_prefetch_) {
        context_builder.EnablePrefetch(true).SetPrefetchBatchCount(3);
    }
    ASSERT_OK_AND_ASSIGN(auto read_context, context_builder.Finish());
    ASSERT_OK_AND_ASSIGN(auto table_read, TableRead::Create(std::move(read_context)));
    ASSERT_OK_AND_ASSIGN(auto batch_reader,
                         table_read->CreateReader(std::vector<std::shared_ptr<Split>>{split}));
    ASSERT_OK_AND_ASSIGN(auto result_array,
                         ReadResultCollector::CollectResult(std::move(batch_reader)));

    // Only the two "Bob" rows match the predicate.
    std::shared_ptr<arrow::ChunkedArray> expected_array;
    auto array_status = arrow::ipc::internal::json::ChunkedArrayFromJSON(arrow_data_type, {R"([
[0, "Bob", 10, 1, 12.1],
[0, "Bob", 10, 1, 16.1]
    ])"},
                                                                         &expected_array);
    ASSERT_TRUE(array_status.ok());
    ASSERT_TRUE(result_array->Equals(*expected_array)) << result_array->ToString();
}

TEST_P(WriteAndReadInteWithIndexTest, TestNoEmbeddingBitmapIndexWithExternalPath) {
    std::vector<DataField> read_fields = {SpecialFields::ValueKind(),
                                          DataField(0, arrow::field("f0", arrow::utf8())),
                                          DataField(1, arrow::field("f1", arrow::int32())),
                                          DataField(2, arrow::field("f2", arrow::int32())),
                                          DataField(3, arrow::field("f3", arrow::float64()))};
    std::shared_ptr<arrow::DataType> arrow_data_type =
        DataField::ConvertDataFieldsToArrowStructType(read_fields);
    std::string path;
    std::shared_ptr<DataSplitImpl> split;
    if (data_source_ != IndexDataSource::Java) {
        ASSERT_NO_FATAL_FAILURE(WriteCppTable(
            read_fields, kBitmapData,
            {{"file-index.bitmap.columns", "f0,f1,f2"},
             {Options::DATA_FILE_EXTERNAL_PATHS, "file://" + dir_->Str() + "/external"},
             {Options::DATA_FILE_EXTERNAL_PATHS_STRATEGY, "round-robin"}},
            &path, &split));
        ASSERT_EQ(1, split->DataFiles().size());
        ASSERT_TRUE(split->DataFiles()[0]->external_path.has_value());
    } else {
        path = GetDataDir() + "/" + file_format_ +
               "/append_with_bitmap_no_embedding.db/append_with_bitmap_no_embedding/";
        std::string file_name, external_file_path;
        if (file_format_ == "orc") {
            file_name = "data-414509f5-e40c-4245-b992-bbf486778ac9-0.orc";
            external_file_path = GetDataDir() + "/" + file_format_ +
                                 "/append_with_bitmap_no_embedding.db/external-path/bucket-0/" +
                                 file_name;
        } else if (file_format_ == "parquet") {
            file_name = "data-783929b2-49d4-4006-a898-194a62e3278d-0.parquet";
            external_file_path = GetDataDir() + "/" + file_format_ +
                                 "/append_with_bitmap_no_embedding.db/external-path/bucket-0/" +
                                 file_name;
        }

        auto data_file_meta = std::make_shared<DataFileMeta>(
            file_name, /*file_size=*/689,
            /*row_count=*/8, /*min_key=*/BinaryRow::EmptyRow(),
            /*max_key=*/BinaryRow::EmptyRow(), /*key_stats=*/SimpleStats::EmptyStats(),
            /*value_stats=*/SimpleStats::EmptyStats(), /*min_sequence_number=*/0,
            /*max_sequence_number=*/7, /*schema_id=*/0,
            /*level=*/0,
            /*extra_files=*/
            std::vector<std::optional<std::string>>({file_name + ".index"}),
            /*creation_time=*/Timestamp(0ll, 0), /*delete_row_count=*/0,
            /*embedded_index=*/nullptr, FileSource::Append(),
            /*value_stats_cols=*/std::nullopt,
            /*external_path=*/external_file_path, /*first_row_id=*/std::nullopt,
            /*write_cols=*/std::nullopt, /*column_max_sequence_numbers=*/std::nullopt);
        DataSplitImpl::Builder builder(BinaryRow::EmptyRow(), /*bucket=*/0,
                                       /*bucket_path=*/path + "bucket-0/", {data_file_meta});
        ASSERT_OK_AND_ASSIGN(
            split, builder.WithSnapshot(1).IsStreaming(false).RawConvertible(true).Build());
    }
    CheckResultForBitmapWithSingleRowGroup(path, arrow_data_type, split);
}

TEST_P(WriteAndReadInteWithIndexTest, TestBitmapIndexWithDv) {
    std::vector<DataField> read_fields = {SpecialFields::ValueKind(),
                                          DataField(0, arrow::field("key", arrow::int32())),
                                          DataField(1, arrow::field("f0", arrow::utf8())),
                                          DataField(2, arrow::field("f1", arrow::int32())),
                                          DataField(3, arrow::field("f2", arrow::int32())),
                                          DataField(4, arrow::field("f3", arrow::float64()))};
    std::shared_ptr<arrow::DataType> arrow_data_type =
        DataField::ConvertDataFieldsToArrowStructType(read_fields);
    const std::string path = PkDvTablePath();
    std::shared_ptr<DataSplitImpl> split;
    ASSERT_NO_FATAL_FAILURE(CreatePkDvSplit(&split));
    {
        // test with non predicate
        std::shared_ptr<arrow::ChunkedArray> expected_array;
        auto array_status = arrow::ipc::internal::json::ChunkedArrayFromJSON(arrow_data_type, {R"([
[0, 1, "Bob", 10, 1, 12.1],
[0, 2, "Emily", 10, 0, 13.1],
[0, 3, "Tony", 10, 0, 14.1],
[0, 5, "Bob", 10, 1, 16.1],
[0, 6, "Tony", 20, 0, 17.1],
[0, 7, "Alice", 20, null, 18.1]
    ])"},
                                                                             &expected_array);
        ASSERT_TRUE(array_status.ok());
        CheckResult(path, {split}, /*predicate=*/nullptr, expected_array);
    }
    {
        // test equal, Alice with key 0 is removed by dv
        auto predicate =
            PredicateBuilder::Equal(/*field_index=*/1, /*field_name=*/"f0", FieldType::STRING,
                                    Literal(FieldType::STRING, "Alice", 5));
        std::shared_ptr<arrow::ChunkedArray> expected_array;
        auto array_status = arrow::ipc::internal::json::ChunkedArrayFromJSON(arrow_data_type, {R"([
    [0, 7, "Alice", 20, null, 18.1]
        ])"},
                                                                             &expected_array);
        ASSERT_TRUE(array_status.ok());
        CheckResult(path, {split}, predicate, expected_array);
    }
    {
        // test equal, Lucy is removed by dv
        auto predicate =
            PredicateBuilder::Equal(/*field_index=*/1, /*field_name=*/"f0", FieldType::STRING,
                                    Literal(FieldType::STRING, "Lucy", 4));
        CheckResult(path, {split}, predicate, /*expected_array=*/nullptr);
    }
    {
        // test or predicate
        auto f0_predicate =
            PredicateBuilder::Equal(/*field_index=*/1, /*field_name=*/"f0", FieldType::STRING,
                                    Literal(FieldType::STRING, "Alice", 5));
        auto f1_predicate = PredicateBuilder::Equal(/*field_index=*/2, /*field_name=*/"f1",
                                                    FieldType::INT, Literal(10));
        ASSERT_OK_AND_ASSIGN(auto predicate, PredicateBuilder::Or({f0_predicate, f1_predicate}));
        std::shared_ptr<arrow::ChunkedArray> expected_array;
        auto array_status = arrow::ipc::internal::json::ChunkedArrayFromJSON(arrow_data_type, {R"([
[0, 1, "Bob", 10, 1, 12.1],
[0, 2, "Emily", 10, 0, 13.1],
[0, 3, "Tony", 10, 0, 14.1],
[0, 5, "Bob", 10, 1, 16.1],
[0, 7, "Alice", 20, null, 18.1]
    ])"},
                                                                             &expected_array);
        ASSERT_TRUE(array_status.ok());
        CheckResult(path, {split}, predicate, expected_array);
    }
}

TEST_P(WriteAndReadInteWithIndexTest, TestPkDvPreciseScalarPredicates) {
    std::shared_ptr<DataSplitImpl> split;
    ASSERT_NO_FATAL_FAILURE(CreatePkDvSplit(&split));
    const arrow::FieldVector fields = {arrow::field("key", arrow::int32()),
                                       arrow::field("f0", arrow::utf8()),
                                       arrow::field("f3", arrow::float64())};
    auto name =
        PredicateBuilder::Equal(1, "f0", FieldType::STRING, Literal(FieldType::STRING, "Bob", 3));
    auto value = PredicateBuilder::GreaterThan(2, "f3", FieldType::DOUBLE, Literal(15.0));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> conjunction,
                         PredicateBuilder::And({name, value}));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> disjunction,
                         PredicateBuilder::Or({name, value}));
    CheckPkDvPreciseResult(split, fields, R"([[0,5,"Bob",16.1]])", conjunction);
    CheckPkDvPreciseResult(split, {arrow::field("key", arrow::int32())}, "[[0,5]]", conjunction);
    CheckPkDvPreciseResult(
        split, fields,
        R"([[0,1,"Bob",12.1],[0,5,"Bob",16.1],[0,6,"Tony",17.1],[0,7,"Alice",18.1]])", disjunction);
    CheckPkDvPreciseResult(split, fields,
                           R"([[0,1,"Bob",12.1],[0,2,"Emily",13.1],[0,3,"Tony",14.1],
            [0,5,"Bob",16.1],[0,6,"Tony",17.1],[0,7,"Alice",18.1]])",
                           /*predicate=*/nullptr);
}

TEST_P(WriteAndReadInteWithIndexTest, TestPkDvMixedFilePredicatesAndScores) {
    const std::string query = R"({"match":{"query":"names"}})";
    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<Bytes> index,
        MockSearchFileIndex::MakeQueryIndex(
            "f0", MockSearchFileIndex::FULL_TEXT_IDENTIFIER,
            {{query, {{{0, 0.875f}, {4, 0.75f}, {7, 0.5f}, {1, 0.25f}, {6, 0.125f}}, 0.5}}},
            pool_));
    std::shared_ptr<DataSplitImpl> split;
    ASSERT_NO_FATAL_FAILURE(CreatePkDvSplit(&split, index));
    {
        ASSERT_OK_AND_ASSIGN(
            std::shared_ptr<Predicate> text,
            PredicateBuilder::FullTextMatch(2, FieldType::STRING,
                                            std::make_shared<FullTextMatch>("f0", query)));
        auto scalar = PredicateBuilder::GreaterThan(3, "f3", FieldType::DOUBLE, Literal(15.0));
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> predicate,
                             PredicateBuilder::And({text, scalar}));
        CheckPkDvPreciseResult(
            split,
            {arrow::field("_f0_INDEX_SCORE", arrow::float32()), arrow::field("key", arrow::int32()),
             arrow::field("f0", arrow::utf8()), arrow::field("f3", arrow::float64())},
            R"([[0,0.125,6,"Tony",17.1],[0,0.5,7,"Alice",18.1]])", predicate);
        CheckPkDvPreciseResult(split,
                               {arrow::field("_f0_INDEX_SCORE", arrow::float32()),
                                arrow::field("key", arrow::int32())},
                               R"([[0,0.125,6],[0,0.5,7]])", predicate);
    }
    {
        ASSERT_OK_AND_ASSIGN(
            std::shared_ptr<Predicate> text,
            PredicateBuilder::FullTextMatch(1, FieldType::STRING,
                                            std::make_shared<FullTextMatch>("f0", query)));
        auto scalar = PredicateBuilder::GreaterThan(2, "f3", FieldType::DOUBLE, Literal(15.0));
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> predicate,
                             PredicateBuilder::Or({text, scalar}));
        CheckPkDvPreciseResult(
            split,
            {arrow::field("key", arrow::int32()), arrow::field("f0", arrow::utf8()),
             arrow::field("f3", arrow::float64())},
            R"([[0,1,"Bob",12.1],[0,5,"Bob",16.1],[0,6,"Tony",17.1],[0,7,"Alice",18.1]])",
            predicate);
    }
}

TEST_P(WriteAndReadInteWithIndexTest, TestPkDvFullTextTopKFiltersBeforeLimit) {
    const std::string query = R"({"match":{"query":"ranked"}})";
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Bytes> index,
                         MockSearchFileIndex::MakeQueryIndex("f0", statistics_index_type_,
                                                             {{query,
                                                               {{{0, 1.0f},
                                                                 {4, 0.875f},
                                                                 {7, 0.75f},
                                                                 {5, 0.625f},
                                                                 {2, 0.5f},
                                                                 {1, 0.375f},
                                                                 {3, 0.25f},
                                                                 {6, 0.125f}},
                                                                std::nullopt}}},
                                                             pool_));
    auto search = std::make_shared<FullTextSearch>("f0", query, /*limit=*/2);
    auto predicate = PredicateBuilder::LessThan(2, "f3", FieldType::DOUBLE, Literal(17.0));
    std::shared_ptr<DataSplitImpl> split;
    ASSERT_NO_FATAL_FAILURE(CreatePkDvSplit(&split, index));
    // Rows 0 and 4 are deleted, and row 7 fails the scalar filter. All three rank ahead of
    // the surviving TopK, which is returned in descending full-text score order.
    CheckPkDvPreciseResult(
        split,
        {arrow::field("key", arrow::int32()), arrow::field("_f0_INDEX_SCORE", arrow::float32())},
        R"([[0,5,0.625],[0,2,0.5]])", predicate, /*vector_search=*/nullptr, search);
    ASSERT_EQ(statistics_->executions.size(), 1);
    ASSERT_TRUE(statistics_->executions.front().needs_scores);
    ASSERT_FALSE(search->include_row_ids);
}

TEST_P(WriteAndReadInteWithIndexTest, TestPkDvFullTextAndVectorTopKScoreAlignment) {
    const std::string query = R"({"match":{"query":"names"}})";
    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<Bytes> text_payload,
        MockSearchFileIndex::MakeQueryPayload(
            {{query, {{{0, 1.0f}, {4, 0.875f}, {2, 0.75f}, {6, 0.5f}, {7, 0.25f}}, 0.5}}}, pool_));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Bytes> vector_payload,
                         MockSearchFileIndex::MakePayload({{0, 0.125f},
                                                           {4, 0.25f},
                                                           {5, 0.375f},
                                                           {7, 0.5f},
                                                           {2, 0.625f},
                                                           {6, 0.75f},
                                                           {1, 0.875f},
                                                           {3, 1.0f}},
                                                          pool_));
    FileIndexFormat::ColumnIndexes indexes;
    indexes["f0"][MockSearchFileIndex::FULL_TEXT_IDENTIFIER] = text_payload;
    indexes["f3"][MockSearchFileIndex::VECTOR_IDENTIFIER] = vector_payload;
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Bytes> index,
                         MockSearchFileIndex::Serialize(indexes, pool_));
    std::shared_ptr<DataSplitImpl> split;
    ASSERT_NO_FATAL_FAILURE(CreatePkDvSplit(&split, index));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> text,
                         PredicateBuilder::FullTextMatch(
                             2, FieldType::STRING, std::make_shared<FullTextMatch>("f0", query)));
    auto search = std::make_shared<VectorSearch>(
        "f3", /*limit=*/2, std::vector<float>{1.0f}, nullptr, nullptr,
        VectorSearch::DistanceType::EUCLIDEAN, std::map<std::string, std::string>{});
    // The DV excludes rows 0 and 4 and FullTextMatch excludes row 5 before vector TopK.
    // The vector field is not projected. Both score columns follow rows ordered by increasing
    // Euclidean distance, rather than by physical row position or full-text score.
    CheckPkDvPreciseResult(
        split,
        {arrow::field("_f3_INDEX_SCORE", arrow::float32()), arrow::field("key", arrow::int32()),
         arrow::field("f0", arrow::utf8()), arrow::field("_f0_INDEX_SCORE", arrow::float32())},
        R"([[0,0.5,7,"Alice",0.25],[0,0.625,2,"Emily",0.75]])", text, search);
    ASSERT_FALSE(search->pre_filter);
}

TEST_P(WriteAndReadInteWithIndexTest, TestFullTextMatchStringToBinary) {
    CheckFullTextMatchWithSchemaEvolution(FieldType::STRING, FieldType::BINARY);
}

TEST_P(WriteAndReadInteWithIndexTest, TestFullTextMatchBinaryToString) {
    CheckFullTextMatchWithSchemaEvolution(FieldType::BINARY, FieldType::STRING);
}

TEST_P(WriteAndReadInteWithIndexTest, TestRootFullTextTopKAcrossFilesAndSplits) {
    std::string path;
    std::shared_ptr<DataSplitImpl> source;
    ASSERT_NO_FATAL_FAILURE(CreateMultiFileSearchSplit(&path, &source));
    // File 0 has values 11.1 .. 18.1; file 1 has values 21.1 .. 24.1.
    std::vector<MockSearchFileIndex::ScoredRows> scored_rows = {{{0, 6.0f}, {4, 4.0f}, {7, 2.0f}},
                                                                {{1, 5.0f}, {3, 3.0f}, {0, 1.0f}}};
    for (bool separate_splits : {false, true}) {
        std::vector<std::shared_ptr<Split>> splits;
        ASSERT_NO_FATAL_FAILURE(CreateRootSearchSplits(source,
                                                       MockSearchFileIndex::FULL_TEXT_IDENTIFIER,
                                                       scored_rows, separate_splits, &splits));
        ASSERT_OK_AND_ASSIGN(
            std::unique_ptr<TableRead> read,
            CreateRootSearchRead(path, /*vector_search=*/nullptr,
                                 std::make_shared<FullTextSearch>("f4", "query", /*limit=*/3),
                                 /*project_score=*/true));
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<BatchReader> reader, read->CreateReader(splits));
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::ChunkedArray> actual,
                             ReadResultCollector::CollectResult(std::move(reader)));
        CheckRootSearchResult(actual, /*project_score=*/true,
                              R"([[0,11.1,6],[0,22.1,5],[0,15.1,4]])");
    }
}

TEST_P(WriteAndReadInteWithIndexTest, TestRootTopKWithMixedStringEncodings) {
    if (data_source_ == IndexDataSource::Java) {
        GTEST_SKIP() << "This test writes files with different string encodings";
    }
    auto schema =
        arrow::schema({arrow::field("f0", arrow::utf8()), arrow::field("f1", arrow::int32())});
    auto options = CppOptions(
        {{"parquet.enable.dictionary", "true"}, {"orc.dictionary-key-size-threshold", "1.0"}});
    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<TestHelper> helper,
        TestHelper::Create(dir_->Str(), schema, {}, {}, options, /*is_streaming_mode=*/false));
    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<RecordBatch> batch,
        TestHelper::MakeRecordBatch(arrow::struct_(schema->fields()),
                                    R"([["encoded",0],["encoded",1]])", {}, 0, {}));
    ASSERT_OK(helper->WriteAndCommit(std::move(batch), 0, std::nullopt));
    helper.reset();

    std::string path = dir_->Str() + "/foo.db/bar";
    options["parquet.enable.dictionary"] = "false";
    options["orc.dictionary-key-size-threshold"] = "0.0";
    ASSERT_OK_AND_ASSIGN(helper, TestHelper::Create(path, options, /*is_streaming_mode=*/false));
    ASSERT_OK_AND_ASSIGN(batch, TestHelper::MakeRecordBatch(arrow::struct_(schema->fields()),
                                                            R"([["plain",2]])", {}, 0, {}));
    ASSERT_OK(helper->WriteAndCommit(std::move(batch), 1, std::nullopt));
    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<Split>> source_splits,
                         helper->NewScan(StartupMode::LatestFull(), std::nullopt, false));
    ASSERT_EQ(source_splits.size(), 1u);
    auto source = std::dynamic_pointer_cast<DataSplitImpl>(source_splits[0]);
    ASSERT_TRUE(source);
    ASSERT_EQ(source->DataFiles().size(), 2u);
    ASSERT_EQ(source->DataFiles()[0]->row_count, 2);
    ASSERT_EQ(source->DataFiles()[1]->row_count, 1);
    std::vector<std::shared_ptr<Split>> splits;
    ASSERT_NO_FATAL_FAILURE(CreateRootSearchSplits(
        source, MockSearchFileIndex::FULL_TEXT_IDENTIFIER, {{{0, 2.0f}, {1, 1.0f}}, {{0, 3.0f}}},
        /*separate_splits=*/true, &splits));

    auto create_read = [&](bool search) -> Result<std::unique_ptr<TableRead>> {
        ReadContextBuilder builder(path);
        builder.EnablePreciseFileIndexEvaluate(search)
            .SetReadFieldNames(search ? std::vector<std::string>{"f0", "f1", "_f0_INDEX_SCORE"}
                                      : std::vector<std::string>{"f0", "f1"})
            .AddOption("parquet.read.enable-dictionary-passthrough", "true")
            .AddOption("orc.read.enable-lazy-decoding", "true")
            .AddOption(Options::READ_BATCH_SIZE, "1")
            .AddOption("test.enable-adaptive-prefetch-strategy", "false")
            .EnableLateMaterializing(false);
        if (search) {
            builder.SetFullTextSearch(std::make_shared<FullTextSearch>("f0", "query", 2));
        }
        if (enable_prefetch_) {
            builder.EnablePrefetch(true).SetPrefetchBatchCount(3);
        }
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<ReadContext> context, builder.Finish());
        return TableRead::Create(std::move(context));
    };
    // Verify the input files really produce different physical types for the same field.
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<TableRead> plain_read, create_read(/*search=*/false));
    for (size_t i = 0; i < splits.size(); ++i) {
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<BatchReader> reader,
                             plain_read->CreateReader(splits[i]));
        ASSERT_OK_AND_ASSIGN(BatchReader::ReadBatch input, reader->NextBatch());
        auto array_result = arrow::ImportArray(input.first.get(), input.second.get());
        ASSERT_TRUE(array_result.ok()) << array_result.status().ToString();
        auto array = std::dynamic_pointer_cast<arrow::StructArray>(array_result.ValueOrDie());
        ASSERT_TRUE(array);
        ASSERT_EQ(array->GetFieldByName("f0")->type_id(),
                  i == 0 ? arrow::Type::DICTIONARY : arrow::Type::STRING);
        reader->Close();
    }

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<TableRead> read, create_read(/*search=*/true));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<BatchReader> reader, read->CreateReader(splits));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::ChunkedArray> actual,
                         ReadResultCollector::CollectResult(std::move(reader)));
    arrow::FieldVector output_fields = {SpecialFields::ValueKind().ArrowField(), schema->field(0),
                                        schema->field(1),
                                        arrow::field("_f0_INDEX_SCORE", arrow::float32())};
    std::shared_ptr<arrow::ChunkedArray> expected;
    ASSERT_TRUE(
        arrow::ipc::internal::json::ChunkedArrayFromJSON(
            arrow::struct_(output_fields), {R"([[0,"plain",2,3],[0,"encoded",0,2]])"}, &expected)
            .ok());
    ASSERT_TRUE(actual);
    ASSERT_TRUE(actual->Equals(expected)) << actual->ToString();
}

TEST_P(WriteAndReadInteWithIndexTest, TestRootVectorTopKAcrossFilesAndSplits) {
    std::string path;
    std::shared_ptr<DataSplitImpl> source;
    ASSERT_NO_FATAL_FAILURE(CreateMultiFileSearchSplit(&path, &source));
    for (VectorSearch::DistanceType metric :
         {VectorSearch::DistanceType::EUCLIDEAN, VectorSearch::DistanceType::COSINE,
          VectorSearch::DistanceType::INNER_PRODUCT}) {
        bool ascending = metric != VectorSearch::DistanceType::INNER_PRODUCT;
        std::vector<MockSearchFileIndex::ScoredRows> scored_rows = {
            {{0, 6.0f}, {4, 4.0f}, {7, 2.0f}}, {{1, 5.0f}, {3, 3.0f}, {0, 1.0f}}};
        if (ascending) {
            for (auto& rows : scored_rows) {
                std::reverse(rows.begin(), rows.end());
            }
        }
        for (bool separate_splits : {false, true}) {
            std::vector<std::shared_ptr<Split>> splits;
            ASSERT_NO_FATAL_FAILURE(CreateRootSearchSplits(source,
                                                           MockSearchFileIndex::VECTOR_IDENTIFIER,
                                                           scored_rows, separate_splits, &splits));
            auto search = std::make_shared<VectorSearch>(
                "f4", /*limit=*/3, std::vector<float>{1.0f}, nullptr, nullptr, metric,
                std::map<std::string, std::string>{});
            ASSERT_OK_AND_ASSIGN(std::unique_ptr<TableRead> read,
                                 CreateRootSearchRead(path, search, /*full_text_search=*/nullptr,
                                                      /*project_score=*/true));
            ASSERT_OK_AND_ASSIGN(std::unique_ptr<BatchReader> reader, read->CreateReader(splits));
            ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::ChunkedArray> actual,
                                 ReadResultCollector::CollectResult(std::move(reader)));
            CheckRootSearchResult(actual, /*project_score=*/true,
                                  ascending ? R"([[0,21.1,1],[0,18.1,2],[0,24.1,3]])"
                                            : R"([[0,11.1,6],[0,22.1,5],[0,15.1,4]])");
        }
    }
}

TEST_P(WriteAndReadInteWithIndexTest, TestRootTopKScoreProjection) {
    std::string path;
    std::shared_ptr<DataSplitImpl> source;
    ASSERT_NO_FATAL_FAILURE(CreateMultiFileSearchSplit(&path, &source));
    std::vector<MockSearchFileIndex::ScoredRows> scored_rows = {{{0, 6.0f}, {4, 4.0f}, {7, 2.0f}},
                                                                {{1, 5.0f}, {3, 3.0f}, {0, 1.0f}}};
    for (bool vector_search : {false, true}) {
        std::vector<std::shared_ptr<Split>> splits;
        ASSERT_NO_FATAL_FAILURE(
            CreateRootSearchSplits(source,
                                   vector_search ? MockSearchFileIndex::VECTOR_IDENTIFIER
                                                 : MockSearchFileIndex::FULL_TEXT_IDENTIFIER,
                                   scored_rows, /*separate_splits=*/true, &splits));
        auto vector = vector_search ? std::make_shared<VectorSearch>(
                                          "f4", /*limit=*/3, std::vector<float>{1.0f}, nullptr,
                                          nullptr, VectorSearch::DistanceType::INNER_PRODUCT,
                                          std::map<std::string, std::string>{})
                                    : nullptr;
        auto full_text =
            vector_search ? nullptr : std::make_shared<FullTextSearch>("f4", "query", /*limit=*/3);
        for (bool project_score : {false, true}) {
            ASSERT_OK_AND_ASSIGN(std::unique_ptr<TableRead> read,
                                 CreateRootSearchRead(path, vector, full_text, project_score));
            ASSERT_OK_AND_ASSIGN(std::unique_ptr<BatchReader> reader, read->CreateReader(splits));
            ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::ChunkedArray> actual,
                                 ReadResultCollector::CollectResult(std::move(reader)));
            CheckRootSearchResult(actual, project_score,
                                  project_score ? R"([[0,11.1,6],[0,22.1,5],[0,15.1,4]])"
                                                : R"([[0,11.1],[0,22.1],[0,15.1]])");
        }
    }
}

TEST_P(WriteAndReadInteWithIndexTest, TestRootTopKStableTiesAndBatching) {
    std::string path;
    std::shared_ptr<DataSplitImpl> source;
    ASSERT_NO_FATAL_FAILURE(CreateMultiFileSearchSplit(&path, &source));
    for (bool ascending : {false, true}) {
        std::vector<MockSearchFileIndex::ScoredRows> scored_rows = {
            {{3, 3.0f},
             {7, 3.0f},
             {2, 2.0f},
             {6, 2.0f},
             {1, 1.0f},
             {5, 1.0f},
             {0, 0.0f},
             {4, 0.0f}},
            {{3, 3.0f}, {2, 2.0f}, {1, 1.0f}, {0, 0.0f}}};
        if (ascending) {
            for (auto& rows : scored_rows) {
                std::stable_sort(rows.begin(), rows.end(), [](const auto& left, const auto& right) {
                    return left.second < right.second;
                });
            }
        }
        std::vector<std::shared_ptr<Split>> splits;
        ASSERT_NO_FATAL_FAILURE(
            CreateRootSearchSplits(source, MockSearchFileIndex::VECTOR_IDENTIFIER, scored_rows,
                                   /*separate_splits=*/true, &splits));
        auto search = std::make_shared<VectorSearch>(
            "f4", /*limit=*/10, std::vector<float>{1.0f}, nullptr, nullptr,
            ascending ? VectorSearch::DistanceType::EUCLIDEAN
                      : VectorSearch::DistanceType::INNER_PRODUCT,
            std::map<std::string, std::string>{});
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<TableRead> read,
                             CreateRootSearchRead(path, search, /*full_text_search=*/nullptr,
                                                  /*project_score=*/true));
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<BatchReader> reader, read->CreateReader(splits));
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::ChunkedArray> actual,
                             ReadResultCollector::CollectResult(std::move(reader)));
        ASSERT_TRUE(actual);
        ASSERT_EQ(actual->num_chunks(), 5);
        for (const auto& chunk : actual->chunks()) {
            ASSERT_EQ(chunk->length(), 2);
        }
        CheckRootSearchResult(actual, /*project_score=*/true,
                              ascending
                                  ? R"([[0,11.1,0],[0,15.1,0],[0,21.1,0],[0,12.1,1],[0,16.1,1],
                            [0,22.1,1],[0,13.1,2],[0,17.1,2],[0,23.1,2],[0,14.1,3]])"
                                  : R"([[0,14.1,3],[0,18.1,3],[0,24.1,3],[0,13.1,2],[0,17.1,2],
                            [0,23.1,2],[0,12.1,1],[0,16.1,1],[0,22.1,1],[0,11.1,0]])");
    }
}

TEST_P(WriteAndReadInteWithIndexTest, TestRootTopKUsesQueryMetricAndRejectsMismatches) {
    std::string path;
    std::shared_ptr<DataSplitImpl> source;
    ASSERT_NO_FATAL_FAILURE(CreateMultiFileSearchSplit(&path, &source));
    struct TestCase {
        VectorSearch::DistanceType first_metric;
        VectorSearch::DistanceType second_metric;
        VectorSearch::DistanceType query_metric;
        float expected_score;
    };
    std::vector<TestCase> cases = {
        {VectorSearch::DistanceType::EUCLIDEAN, VectorSearch::DistanceType::EUCLIDEAN,
         VectorSearch::DistanceType::COSINE, 0.0f},
        {VectorSearch::DistanceType::EUCLIDEAN, VectorSearch::DistanceType::COSINE,
         VectorSearch::DistanceType::EUCLIDEAN, 0.0f},
        {VectorSearch::DistanceType::EUCLIDEAN, VectorSearch::DistanceType::EUCLIDEAN,
         VectorSearch::DistanceType::EUCLIDEAN, 0.25f},
        {VectorSearch::DistanceType::COSINE, VectorSearch::DistanceType::COSINE,
         VectorSearch::DistanceType::COSINE, 0.25f},
        {VectorSearch::DistanceType::INNER_PRODUCT, VectorSearch::DistanceType::INNER_PRODUCT,
         VectorSearch::DistanceType::INNER_PRODUCT, 0.75f}};
    for (const auto& test_case : cases) {
        std::vector<std::shared_ptr<DataFileMeta>> files;
        for (size_t i = 0; i < 2; ++i) {
            auto file = std::make_shared<DataFileMeta>(*source->DataFiles()[i]);
            ASSERT_GT(file->row_count, 0);
            ASSERT_OK_AND_ASSIGN(
                file->embedded_index,
                MockSearchFileIndex::MakeVectorIndex(
                    file->schema_id == 0 ? "f0" : "f4", {{0, i == 0 ? 0.25f : 0.75f}},
                    i == 0 ? test_case.first_metric : test_case.second_metric, pool_));
            files.push_back(std::move(file));
        }
        DataSplitImpl::Builder split_builder(source->Partition(), source->Bucket(),
                                             source->BucketPath(), std::move(files));
        ASSERT_OK_AND_ASSIGN(
            std::shared_ptr<DataSplitImpl> split,
            split_builder.WithSnapshot(source->SnapshotId()).RawConvertible(true).Build());
        ReadContextBuilder builder(path);
        builder.EnablePreciseFileIndexEvaluate(true)
            .SetReadFieldNames({"f3", "_f4_INDEX_SCORE"})
            .SetVectorSearch(std::make_shared<VectorSearch>(
                "f4", 1, std::vector<float>{1.0f}, nullptr, nullptr, test_case.query_metric,
                std::map<std::string, std::string>{}))
            .AddOption("test.enable-adaptive-prefetch-strategy", "false")
            .EnableLateMaterializing(false);
        if (enable_prefetch_) {
            builder.EnablePrefetch(true).SetPrefetchBatchCount(3);
        }
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<ReadContext> context, builder.Finish());
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<TableRead> read,
                             TableRead::Create(std::move(context)));
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<BatchReader> reader, read->CreateReader(split));
        if (test_case.first_metric != test_case.query_metric ||
            test_case.second_metric != test_case.query_metric) {
            ASSERT_NOK_WITH_MSG(reader->NextBatch(),
                                "distance type for index and search not match");
            reader->Close();
            continue;
        }
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::ChunkedArray> result,
                             ReadResultCollector::CollectResult(std::move(reader)));
        ASSERT_TRUE(result);
        ASSERT_EQ(result->length(), 1);
        auto rows = std::dynamic_pointer_cast<arrow::StructArray>(result->chunk(0));
        ASSERT_TRUE(rows);
        auto scores =
            std::dynamic_pointer_cast<arrow::FloatArray>(rows->GetFieldByName("_f4_INDEX_SCORE"));
        ASSERT_TRUE(scores);
        ASSERT_FLOAT_EQ(scores->Value(0), test_case.expected_score);
    }
}

TEST_P(WriteAndReadInteWithIndexTest, TestWithAlterTable) {
    std::vector<DataField> read_fields = {SpecialFields::ValueKind(),
                                          DataField(1, arrow::field("f1", arrow::int64())),
                                          DataField(0, arrow::field("f4", arrow::utf8())),
                                          DataField(3, arrow::field("f3", arrow::float64())),
                                          DataField(4, arrow::field("f5", arrow::int32()))};
    std::shared_ptr<arrow::DataType> arrow_data_type =
        DataField::ConvertDataFieldsToArrowStructType(read_fields);
    std::string path;
    std::shared_ptr<DataSplitImpl> split;
    if (data_source_ != IndexDataSource::Java) {
        ASSERT_NO_FATAL_FAILURE(WriteCppTableWithAlter(read_fields, &path, &split));
    } else {
        path = GetDataDir() + "/" + file_format_ +
               "/append_with_bitmap_alter_table.db/append_with_bitmap_alter_table/";
        std::string file_name1, file_name2;
        if (file_format_ == "orc") {
            file_name1 = "data-68014988-5451-478f-a18a-a1668214cf3d-0.orc";
            file_name2 = "data-a29b7235-760d-4838-881c-39cbef585dd2-0.orc";
        } else if (file_format_ == "parquet") {
            file_name1 = "data-da667947-0604-4459-973b-9d364c3953a9-0.parquet";
            file_name2 = "data-2efd8477-9fb4-44a6-9a39-901dd5a83b28-0.parquet";
        }

        auto create_data_file_meta = [&](const std::string& file_name, int32_t schema_id,
                                         const std::vector<uint8_t>& embedded_bytes) {
            EXPECT_OK_AND_ASSIGN(FileStatus file_status,
                                 LocalFileSystem().GetFileStatus(path + "bucket-0/" + file_name));
            auto embedded_index = std::make_shared<Bytes>(embedded_bytes.size(), pool_.get());
            memcpy(embedded_index->data(), reinterpret_cast<const void*>(embedded_bytes.data()),
                   embedded_bytes.size());
            return std::make_shared<DataFileMeta>(
                file_name, /*file_size=*/file_status.GetLen(),
                /*row_count=*/10, /*min_key=*/BinaryRow::EmptyRow(),
                /*max_key=*/BinaryRow::EmptyRow(),
                /*key_stats=*/SimpleStats::EmptyStats(),
                /*value_stats=*/SimpleStats::EmptyStats(), /*min_sequence_number=*/0,
                /*max_sequence_number=*/10, schema_id,
                /*level=*/0,
                /*extra_files=*/std::vector<std::optional<std::string>>(),
                /*creation_time=*/Timestamp(0ll, 0), /*delete_row_count=*/0,
                /*embedded_index=*/embedded_index, FileSource::Append(),
                /*value_stats_cols=*/std::nullopt,
                /*external_path=*/std::nullopt, /*first_row_id=*/std::nullopt,
                /*write_cols=*/std::nullopt, /*column_max_sequence_numbers=*/std::nullopt);
        };

        std::vector<uint8_t> embedded_bytes1 = {
            0,  5,   78,  78,  208, 26,  53,  174, 0,   0,   0,   1,   0,   0,   0,   96,  0,   0,
            0,  3,   0,   2,   102, 48,  0,   0,   0,   1,   0,   6,   98,  105, 116, 109, 97,  112,
            0,  0,   0,   96,  0,   0,   0,   176, 0,   2,   102, 49,  0,   0,   0,   1,   0,   6,
            98, 105, 116, 109, 97,  112, 0,   0,   1,   16,  0,   0,   0,   102, 0,   2,   102, 50,
            0,  0,   0,   1,   0,   6,   98,  105, 116, 109, 97,  112, 0,   0,   1,   118, 0,   0,
            0,  108, 0,   0,   0,   0,   2,   0,   0,   0,   8,   0,   0,   0,   5,   0,   0,   0,
            0,  1,   0,   0,   0,   5,   65,  108, 105, 99,  101, 0,   0,   0,   0,   0,   0,   0,
            85, 0,   0,   0,   5,   0,   0,   0,   5,   65,  108, 105, 99,  101, 0,   0,   0,   0,
            0,  0,   0,   20,  0,   0,   0,   3,   66,  111, 98,  0,   0,   0,   20,  0,   0,   0,
            20, 0,   0,   0,   5,   69,  109, 105, 108, 121, 255, 255, 255, 253, 255, 255, 255, 255,
            0,  0,   0,   4,   76,  117, 99,  121, 255, 255, 255, 251, 255, 255, 255, 255, 0,   0,
            0,  4,   84,  111, 110, 121, 0,   0,   0,   40,  0,   0,   0,   20,  58,  48,  0,   0,
            1,  0,   0,   0,   0,   0,   1,   0,   16,  0,   0,   0,   0,   0,   7,   0,   58,  48,
            0,  0,   1,   0,   0,   0,   0,   0,   1,   0,   16,  0,   0,   0,   1,   0,   5,   0,
            58, 48,  0,   0,   1,   0,   0,   0,   0,   0,   1,   0,   16,  0,   0,   0,   3,   0,
            6,  0,   2,   0,   0,   0,   8,   0,   0,   0,   2,   0,   0,   0,   0,   1,   0,   0,
            0,  10,  0,   0,   0,   0,   0,   0,   0,   28,  0,   0,   0,   2,   0,   0,   0,   10,
            0,  0,   0,   22,  0,   0,   0,   26,  0,   0,   0,   20,  0,   0,   0,   0,   0,   0,
            0,  22,  58,  48,  0,   0,   1,   0,   0,   0,   0,   0,   2,   0,   16,  0,   0,   0,
            4,  0,   6,   0,   7,   0,   58,  48,  0,   0,   1,   0,   0,   0,   0,   0,   4,   0,
            16, 0,   0,   0,   0,   0,   1,   0,   2,   0,   3,   0,   5,   0,   2,   0,   0,   0,
            8,  0,   0,   0,   2,   1,   255, 255, 255, 248, 0,   0,   0,   18,  0,   0,   0,   1,
            0,  0,   0,   0,   0,   0,   0,   0,   0,   0,   0,   28,  0,   0,   0,   2,   0,   0,
            0,  0,   0,   0,   0,   0,   0,   0,   0,   22,  0,   0,   0,   1,   0,   0,   0,   22,
            0,  0,   0,   24,  58,  48,  0,   0,   1,   0,   0,   0,   0,   0,   2,   0,   16,  0,
            0,  0,   2,   0,   3,   0,   6,   0,   58,  48,  0,   0,   1,   0,   0,   0,   0,   0,
            3,  0,   16,  0,   0,   0,   0,   0,   1,   0,   4,   0,   5,   0};
        std::vector<uint8_t> embedded_bytes2 = {
            0,   5,   78,  78,  208, 26,  53,  174, 0,   0,   0,   1,   0,   0,   0,   96,  0,
            0,   0,   3,   0,   2,   102, 49,  0,   0,   0,   1,   0,   6,   98,  105, 116, 109,
            97,  112, 0,   0,   0,   96,  0,   0,   0,   102, 0,   2,   102, 52,  0,   0,   0,
            1,   0,   6,   98,  105, 116, 109, 97,  112, 0,   0,   0,   198, 0,   0,   0,   101,
            0,   2,   102, 53,  0,   0,   0,   1,   0,   6,   98,  105, 116, 109, 97,  112, 0,
            0,   1,   43,  0,   0,   0,   82,  0,   0,   0,   0,   2,   0,   0,   0,   4,   0,
            0,   0,   3,   0,   0,   0,   0,   1,   0,   0,   0,   0,   0,   0,   0,   10,  0,
            0,   0,   0,   0,   0,   0,   52,  0,   0,   0,   3,   0,   0,   0,   0,   0,   0,
            0,   10,  255, 255, 255, 253, 255, 255, 255, 255, 0,   0,   0,   0,   0,   0,   0,
            20,  255, 255, 255, 254, 255, 255, 255, 255, 0,   0,   0,   0,   0,   0,   0,   30,
            0,   0,   0,   0,   0,   0,   0,   20,  58,  48,  0,   0,   1,   0,   0,   0,   0,
            0,   1,   0,   16,  0,   0,   0,   0,   0,   3,   0,   2,   0,   0,   0,   4,   0,
            0,   0,   4,   0,   0,   0,   0,   1,   0,   0,   0,   5,   65,  108, 105, 99,  101,
            0,   0,   0,   0,   0,   0,   0,   70,  0,   0,   0,   4,   0,   0,   0,   5,   65,
            108, 105, 99,  101, 255, 255, 255, 255, 255, 255, 255, 255, 0,   0,   0,   3,   66,
            111, 98,  255, 255, 255, 253, 255, 255, 255, 255, 0,   0,   0,   5,   68,  97,  118,
            105, 100, 255, 255, 255, 252, 255, 255, 255, 255, 0,   0,   0,   5,   69,  109, 105,
            108, 121, 255, 255, 255, 254, 255, 255, 255, 255, 2,   0,   0,   0,   4,   0,   0,
            0,   2,   1,   255, 255, 255, 252, 0,   0,   0,   18,  0,   0,   0,   1,   0,   0,
            0,   100, 0,   0,   0,   0,   0,   0,   0,   28,  0,   0,   0,   2,   0,   0,   0,
            100, 0,   0,   0,   0,   0,   0,   0,   20,  0,   0,   0,   101, 255, 255, 255, 254,
            255, 255, 255, 255, 58,  48,  0,   0,   1,   0,   0,   0,   0,   0,   1,   0,   16,
            0,   0,   0,   0,   0,   2,   0};
        auto data_file_meta1 = create_data_file_meta(file_name1, 0, embedded_bytes1);
        auto data_file_meta2 = create_data_file_meta(file_name2, 1, embedded_bytes2);
        DataSplitImpl::Builder builder(BinaryRow::EmptyRow(), /*bucket=*/0,
                                       /*bucket_path=*/path + "/bucket-0/",
                                       {data_file_meta1, data_file_meta2});
        ASSERT_OK_AND_ASSIGN(
            split, builder.WithSnapshot(2).IsStreaming(false).RawConvertible(true).Build());
    }
    {
        // test with non predicate
        std::shared_ptr<arrow::ChunkedArray> expected_array;
        auto array_status = arrow::ipc::internal::json::ChunkedArrayFromJSON(arrow_data_type, {R"([
[0, 10, "Alice", 11.1, null],
[0, 10, "Bob", 12.1, null],
[0, 10, "Emily", 13.1, null],
[0, 10, "Tony", 14.1, null],
[0, 20, "Lucy", 15.1, null],
[0, 10, "Bob", 16.1, null],
[0, 20, "Tony", 17.1, null],
[0, 20, "Alice", 18.1, null],
[0, 30, "Alice", 21.1, 100],
[0, 20, "Emily", 22.1, 101],
[0, 10, "Bob", 23.1, 100],
[0, 30, "David", 24.1, null]
])"},
                                                                             &expected_array);
        ASSERT_TRUE(array_status.ok());
        CheckResult(path, {split}, /*predicate=*/nullptr, expected_array);
    }
    {
        // test equal predicate for f1
        auto predicate = PredicateBuilder::Equal(/*field_index=*/0, /*field_name=*/"f1",
                                                 FieldType::BIGINT, Literal(10l));
        std::shared_ptr<arrow::ChunkedArray> expected_array;
        auto array_status = arrow::ipc::internal::json::ChunkedArrayFromJSON(arrow_data_type, {R"([
[0, 10, "Alice", 11.1, null],
[0, 10, "Bob", 12.1, null],
[0, 10, "Emily", 13.1, null],
[0, 10, "Tony", 14.1, null],
[0, 10, "Bob", 16.1, null],
[0, 10, "Bob", 23.1, 100]
])"},
                                                                             &expected_array);
        ASSERT_TRUE(array_status.ok());
        CheckResult(path, {split}, predicate, expected_array);
    }
    {
        // test not equal predicate for f1
        auto predicate = PredicateBuilder::NotEqual(/*field_index=*/0, /*field_name=*/"f1",
                                                    FieldType::BIGINT, Literal(10l));
        std::shared_ptr<arrow::ChunkedArray> expected_array;
        auto array_status = arrow::ipc::internal::json::ChunkedArrayFromJSON(arrow_data_type, {R"([
[0, 20, "Lucy", 15.1, null],
[0, 20, "Tony", 17.1, null],
[0, 20, "Alice", 18.1, null],
[0, 30, "Alice", 21.1, 100],
[0, 20, "Emily", 22.1, 101],
[0, 30, "David", 24.1, null]
])"},
                                                                             &expected_array);
        ASSERT_TRUE(array_status.ok());
        CheckResult(path, {split}, predicate, expected_array);
    }
    {
        // test equal predicate for f4
        auto predicate =
            PredicateBuilder::Equal(/*field_index=*/1, /*field_name=*/"f4", FieldType::STRING,
                                    Literal(FieldType::STRING, "Alice", 5));
        std::shared_ptr<arrow::ChunkedArray> expected_array;
        auto array_status = arrow::ipc::internal::json::ChunkedArrayFromJSON(arrow_data_type, {R"([
[0, 10, "Alice", 11.1, null],
[0, 20, "Alice", 18.1, null],
[0, 30, "Alice", 21.1, 100]
])"},
                                                                             &expected_array);
        ASSERT_TRUE(array_status.ok());
        CheckResult(path, {split}, predicate, expected_array);
    }
    {
        // test not equal predicate for f4
        auto predicate =
            PredicateBuilder::NotEqual(/*field_index=*/1, /*field_name=*/"f4", FieldType::STRING,
                                       Literal(FieldType::STRING, "Alice", 5));
        std::shared_ptr<arrow::ChunkedArray> expected_array;
        auto array_status = arrow::ipc::internal::json::ChunkedArrayFromJSON(arrow_data_type, {R"([
[0, 10, "Bob", 12.1, null],
[0, 10, "Emily", 13.1, null],
[0, 10, "Tony", 14.1, null],
[0, 20, "Lucy", 15.1, null],
[0, 10, "Bob", 16.1, null],
[0, 20, "Tony", 17.1, null],
[0, 20, "Emily", 22.1, 101],
[0, 10, "Bob", 23.1, 100],
[0, 30, "David", 24.1, null]
])"},
                                                                             &expected_array);
        ASSERT_TRUE(array_status.ok());
        CheckResult(path, {split}, predicate, expected_array);
    }
    {
        // test equal predicate for f3, only do predicate push down
        auto predicate = PredicateBuilder::Equal(/*field_index=*/2, /*field_name=*/"f3",
                                                 FieldType::DOUBLE, Literal(14.1));
        std::shared_ptr<arrow::ChunkedArray> expected_array;
        auto array_status = arrow::ipc::internal::json::ChunkedArrayFromJSON(arrow_data_type, {R"([
[0, 10, "Alice", 11.1, null],
[0, 10, "Bob", 12.1, null],
[0, 10, "Emily", 13.1, null],
[0, 10, "Tony", 14.1, null],
[0, 20, "Lucy", 15.1, null],
[0, 10, "Bob", 16.1, null],
[0, 20, "Tony", 17.1, null],
[0, 20, "Alice", 18.1, null]
])"},
                                                                             &expected_array);
        ASSERT_TRUE(array_status.ok());
        CheckResult(path, {split}, predicate, expected_array);
    }
    {
        // test is null predicate for f5
        auto predicate =
            PredicateBuilder::IsNull(/*field_index=*/3, /*field_name=*/"f5", FieldType::INT);
        std::shared_ptr<arrow::ChunkedArray> expected_array;
        auto array_status = arrow::ipc::internal::json::ChunkedArrayFromJSON(arrow_data_type, {R"([
[0, 10, "Alice", 11.1, null],
[0, 10, "Bob", 12.1, null],
[0, 10, "Emily", 13.1, null],
[0, 10, "Tony", 14.1, null],
[0, 20, "Lucy", 15.1, null],
[0, 10, "Bob", 16.1, null],
[0, 20, "Tony", 17.1, null],
[0, 20, "Alice", 18.1, null],
[0, 30, "David", 24.1, null]
])"},
                                                                             &expected_array);
        ASSERT_TRUE(array_status.ok());
        CheckResult(path, {split}, predicate, expected_array);
    }
    {
        // test is_not_null predicate for f5
        // recall result contains the whole data of the first file, as f5 does not exist in the
        // first data file (the predicate is removed when reading that file)
        auto predicate =
            PredicateBuilder::IsNotNull(/*field_index=*/3, /*field_name=*/"f5", FieldType::INT);
        std::shared_ptr<arrow::ChunkedArray> expected_array;
        auto array_status = arrow::ipc::internal::json::ChunkedArrayFromJSON(arrow_data_type, {R"([
[0, 10, "Alice", 11.1, null],
[0, 10, "Bob", 12.1, null],
[0, 10, "Emily", 13.1, null],
[0, 10, "Tony", 14.1, null],
[0, 20, "Lucy", 15.1, null],
[0, 10, "Bob", 16.1, null],
[0, 20, "Tony", 17.1, null],
[0, 20, "Alice", 18.1, null],
[0, 30, "Alice", 21.1, 100],
[0, 20, "Emily", 22.1, 101],
[0, 10, "Bob", 23.1, 100]
])"},
                                                                             &expected_array);
        ASSERT_TRUE(array_status.ok());
        CheckResult(path, {split}, predicate, expected_array);
    }
    {
        // test greater than predicate for f1, do not take effective in bitmap index
        auto predicate = PredicateBuilder::GreaterThan(/*field_index=*/0, /*field_name=*/"f1",
                                                       FieldType::BIGINT, Literal(10l));
        std::shared_ptr<arrow::ChunkedArray> expected_array;
        auto array_status = arrow::ipc::internal::json::ChunkedArrayFromJSON(arrow_data_type, {R"([
[0, 10, "Alice", 11.1, null],
[0, 10, "Bob", 12.1, null],
[0, 10, "Emily", 13.1, null],
[0, 10, "Tony", 14.1, null],
[0, 20, "Lucy", 15.1, null],
[0, 10, "Bob", 16.1, null],
[0, 20, "Tony", 17.1, null],
[0, 20, "Alice", 18.1, null],
[0, 30, "Alice", 21.1, 100],
[0, 20, "Emily", 22.1, 101],
[0, 10, "Bob", 23.1, 100],
[0, 30, "David", 24.1, null]
])"},
                                                                             &expected_array);
        ASSERT_TRUE(array_status.ok());
        CheckResult(path, {split}, predicate, expected_array);
    }
    {
        // test in predicate
        auto predicate =
            PredicateBuilder::In(/*field_index=*/0, /*field_name=*/"f1", FieldType::BIGINT,
                                 {Literal(10l), Literal(30l), Literal(50l)});
        std::shared_ptr<arrow::ChunkedArray> expected_array;
        auto array_status = arrow::ipc::internal::json::ChunkedArrayFromJSON(arrow_data_type, {R"([
[0, 10, "Alice", 11.1, null],
[0, 10, "Bob", 12.1, null],
[0, 10, "Emily", 13.1, null],
[0, 10, "Tony", 14.1, null],
[0, 10, "Bob", 16.1, null],
[0, 30, "Alice", 21.1, 100],
[0, 10, "Bob", 23.1, 100],
[0, 30, "David", 24.1, null]
])"},
                                                                             &expected_array);
        ASSERT_TRUE(array_status.ok());
        CheckResult(path, {split}, predicate, expected_array);
    }
    {
        // test not in predicate
        auto predicate =
            PredicateBuilder::NotIn(/*field_index=*/0, /*field_name=*/"f1", FieldType::BIGINT,
                                    {Literal(10l), Literal(30l), Literal(50l)});
        std::shared_ptr<arrow::ChunkedArray> expected_array;
        auto array_status = arrow::ipc::internal::json::ChunkedArrayFromJSON(arrow_data_type, {R"([
[0, 20, "Lucy", 15.1, null],
[0, 20, "Tony", 17.1, null],
[0, 20, "Alice", 18.1, null],
[0, 20, "Emily", 22.1, 101]
])"},
                                                                             &expected_array);
        ASSERT_TRUE(array_status.ok());
        CheckResult(path, {split}, predicate, expected_array);
    }
    {
        // test and predicate
        auto f4_predicate =
            PredicateBuilder::Equal(/*field_index=*/1, /*field_name=*/"f4", FieldType::STRING,
                                    Literal(FieldType::STRING, "Alice", 5));
        auto f1_predicate = PredicateBuilder::Equal(/*field_index=*/0, /*field_name=*/"f1",
                                                    FieldType::BIGINT, Literal(30l));
        ASSERT_OK_AND_ASSIGN(auto predicate, PredicateBuilder::And({f4_predicate, f1_predicate}));
        std::shared_ptr<arrow::ChunkedArray> expected_array;
        auto array_status = arrow::ipc::internal::json::ChunkedArrayFromJSON(arrow_data_type, {R"([
[0, 30, "Alice", 21.1, 100]
    ])"},
                                                                             &expected_array);
        ASSERT_TRUE(array_status.ok());
        CheckResult(path, {split}, predicate, expected_array);
    }
    {
        // test or predicate
        auto f4_predicate =
            PredicateBuilder::Equal(/*field_index=*/1, /*field_name=*/"f4", FieldType::STRING,
                                    Literal(FieldType::STRING, "Alice", 5));
        auto f1_predicate = PredicateBuilder::Equal(/*field_index=*/0, /*field_name=*/"f1",
                                                    FieldType::BIGINT, Literal(30l));
        ASSERT_OK_AND_ASSIGN(auto predicate, PredicateBuilder::Or({f4_predicate, f1_predicate}));
        std::shared_ptr<arrow::ChunkedArray> expected_array;
        auto array_status = arrow::ipc::internal::json::ChunkedArrayFromJSON(arrow_data_type, {R"([
[0, 10, "Alice", 11.1, null],
[0, 20, "Alice", 18.1, null],
[0, 30, "Alice", 21.1, 100],
[0, 30, "David", 24.1, null]
    ])"},
                                                                             &expected_array);
        ASSERT_TRUE(array_status.ok());
        CheckResult(path, {split}, predicate, expected_array);
    }
    {
        // test early stop
        auto f4_predicate =
            PredicateBuilder::Equal(/*field_index=*/1, /*field_name=*/"f4", FieldType::STRING,
                                    Literal(FieldType::STRING, "Alice", 5));
        auto f1_predicate = PredicateBuilder::Equal(/*field_index=*/0, /*field_name=*/"f1",
                                                    FieldType::BIGINT, Literal(40l));
        auto f5_predicate =
            PredicateBuilder::IsNotNull(/*field_index=*/3, /*field_name=*/"f5", FieldType::INT);
        ASSERT_OK_AND_ASSIGN(auto predicate,
                             PredicateBuilder::And({f4_predicate, f1_predicate, f5_predicate}));
        CheckResult(path, {split}, predicate, /*expected_array=*/nullptr);
    }
    {
        // test non result
        auto predicate = PredicateBuilder::Equal(/*field_index=*/0, /*field_name=*/"f1",
                                                 FieldType::BIGINT, Literal(40l));
        CheckResult(path, {split}, predicate, /*expected_array=*/nullptr);
    }
    {
        auto predicate = PredicateBuilder::NotEqual(/*field_index=*/0, /*field_name=*/"f1",
                                                    FieldType::BIGINT, Literal(40l));
        std::shared_ptr<arrow::ChunkedArray> expected_array;
        auto array_status = arrow::ipc::internal::json::ChunkedArrayFromJSON(arrow_data_type, {R"([
[0, 10, "Alice", 11.1, null],
[0, 10, "Bob", 12.1, null],
[0, 10, "Emily", 13.1, null],
[0, 10, "Tony", 14.1, null],
[0, 20, "Lucy", 15.1, null],
[0, 10, "Bob", 16.1, null],
[0, 20, "Tony", 17.1, null],
[0, 20, "Alice", 18.1, null],
[0, 30, "Alice", 21.1, 100],
[0, 20, "Emily", 22.1, 101],
[0, 10, "Bob", 23.1, 100],
[0, 30, "David", 24.1, null]
])"},
                                                                             &expected_array);
        ASSERT_TRUE(array_status.ok());
        CheckResult(path, {split}, predicate, expected_array);
    }
    {
        // f1 evolved from INT to BIGINT. The second literal overflows the old file's INT type,
        // so its predicate cannot use the index and must be evaluated against the data.
        auto predicate =
            PredicateBuilder::In(/*field_index=*/0, /*field_name=*/"f1", FieldType::BIGINT,
                                 {Literal(10l), Literal(int64_t{2147483648})});
        ReadContextBuilder builder(path);
        builder.EnablePreciseFileIndexEvaluate(true)
            .EnablePredicateFilter(false)
            .SetPredicate(predicate)
            .AddOption("read.batch-size", "2")
            .AddOption("test.enable-adaptive-prefetch-strategy", "false")
            .EnableLateMaterializing(false);
        if (enable_prefetch_) {
            builder.EnablePrefetch(true).SetPrefetchBatchCount(3);
        }
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<ReadContext> context, builder.Finish());
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<TableRead> read,
                             TableRead::Create(std::move(context)));
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<BatchReader> reader, read->CreateReader(split));
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::ChunkedArray> actual,
                             ReadResultCollector::CollectResult(std::move(reader)));
        std::shared_ptr<arrow::ChunkedArray> expected;
        ASSERT_TRUE(arrow::ipc::internal::json::ChunkedArrayFromJSON(arrow_data_type, {R"([
            [0, 10, "Alice", 11.1, null],
            [0, 10, "Bob", 12.1, null],
            [0, 10, "Emily", 13.1, null],
            [0, 10, "Tony", 14.1, null],
            [0, 10, "Bob", 16.1, null],
            [0, 10, "Bob", 23.1, 100]
        ])"},
                                                                     &expected)
                        .ok());
        ASSERT_TRUE(actual);
        ASSERT_TRUE(actual->Equals(expected)) << actual->ToString();
    }
}

TEST_P(WriteAndReadInteWithIndexTest, TestWithBsiIndex) {
    std::vector<DataField> read_fields = {
        SpecialFields::ValueKind(),
        DataField(0, arrow::field("f0", arrow::utf8())),
        DataField(1, arrow::field("f1", arrow::int32())),
        DataField(2, arrow::field("f2", arrow::int32())),
        DataField(3, arrow::field("f3", arrow::float64())),
        DataField(4, arrow::field("f4", arrow::timestamp(arrow::TimeUnit::NANO)))};
    std::shared_ptr<arrow::DataType> arrow_data_type =
        DataField::ConvertDataFieldsToArrowStructType(read_fields);
    std::string path;
    std::shared_ptr<DataSplitImpl> split;
    if (data_source_ != IndexDataSource::Java) {
        ASSERT_NO_FATAL_FAILURE(WriteCppTable(
            read_fields, kNumericData, {{"file-index.bsi.columns", "f1,f2,f4"}}, &path, &split));
    } else {
        path = GetDataDir() + "/" + file_format_ + "/append_with_bsi.db/append_with_bsi/";
        std::string file_name;
        if (file_format_ == "orc") {
            file_name = "data-0befce14-587d-48e5-ad08-efeecceb0f09-0.orc";
        } else if (file_format_ == "parquet") {
            file_name = "data-af9e31b7-b44d-4a0e-85ae-5877d224ec9f-0.parquet";
        }

        auto data_file_meta = std::make_shared<DataFileMeta>(
            file_name, /*file_size=*/932,
            /*row_count=*/8, /*min_key=*/BinaryRow::EmptyRow(),
            /*max_key=*/BinaryRow::EmptyRow(), /*key_stats=*/SimpleStats::EmptyStats(),
            /*value_stats=*/SimpleStats::EmptyStats(), /*min_sequence_number=*/0,
            /*max_sequence_number=*/7, /*schema_id=*/0,
            /*level=*/0,
            /*extra_files=*/
            std::vector<std::optional<std::string>>({file_name + ".index"}),
            /*creation_time=*/Timestamp(0ll, 0), /*delete_row_count=*/0,
            /*embedded_index=*/nullptr, FileSource::Append(),
            /*value_stats_cols=*/std::nullopt,
            /*external_path=*/std::nullopt, /*first_row_id=*/std::nullopt,
            /*write_cols=*/std::nullopt,
            /*column_max_sequence_numbers=*/std::nullopt);
        DataSplitImpl::Builder builder(BinaryRow::EmptyRow(), /*bucket=*/0,
                                       /*bucket_path=*/path + "bucket-0/", {data_file_meta});
        ASSERT_OK_AND_ASSIGN(
            split, builder.WithSnapshot(1).IsStreaming(false).RawConvertible(true).Build());
    }
    {
        // test equal predicate for f0, take no effective as bsi does not support string
        auto predicate =
            PredicateBuilder::Equal(/*field_index=*/0, /*field_name=*/"f0", FieldType::STRING,
                                    Literal(FieldType::STRING, "Alice", 5));
        std::shared_ptr<arrow::ChunkedArray> expected_array;
        auto array_status = arrow::ipc::internal::json::ChunkedArrayFromJSON(arrow_data_type, {R"([
    [0, "Alice", 100, -2, 11.1, 1745542802000123000],
    [0, "Bob", 200, -3, 12.1, 1745542902000123000],
    [0, "Emily", 300, 1, 13.1, 1745542602000123000],
    [0, "Tony", 50, 1, 14.1, -1744877000],
    [0, "Lucy", 500, -1, 15.1, -1764877000],
    [0, "Bob", 100, 2, 16.1, null],
    [0, "Tony", null, -2, 17.1, 1745542802000123001],
    [0, "Alice", 20, null, 18.1, -1724877000]
    ])"},
                                                                             &expected_array);
        ASSERT_TRUE(array_status.ok());
        CheckResult(path, {split}, predicate, expected_array);
    }
    CheckResultForBsi(path, arrow_data_type, {split});
}

TEST_P(WriteAndReadInteWithIndexTest, TestWithBloomFilterIndex) {
    std::vector<DataField> read_fields = {
        SpecialFields::ValueKind(),
        DataField(0, arrow::field("f0", arrow::utf8())),
        DataField(1, arrow::field("f1", arrow::int32())),
        DataField(2, arrow::field("f2", arrow::int32())),
        DataField(3, arrow::field("f3", arrow::float64())),
        DataField(4, arrow::field("f4", arrow::timestamp(arrow::TimeUnit::NANO)))};
    std::shared_ptr<arrow::DataType> arrow_data_type =
        DataField::ConvertDataFieldsToArrowStructType(read_fields);
    std::string path;
    std::shared_ptr<DataSplitImpl> split;
    if (data_source_ != IndexDataSource::Java) {
        ASSERT_NO_FATAL_FAILURE(
            WriteCppTable(read_fields, kNumericData,
                          {{"file-index.bloom-filter.columns", "f0,f1,f2,f3,f4"}}, &path, &split));
    } else {
        path = GetDataDir() + "/" + file_format_ +
               "/append_with_bloomfilter.db/append_with_bloomfilter/";
        std::string file_name;
        if (file_format_ == "orc") {
            file_name = "data-34e8acb2-110b-4c32-9dc6-d6435178d0ad-0.orc";
        } else if (file_format_ == "parquet") {
            file_name = "data-79a27bc0-bcec-4062-9915-83ec8eb1622d-0.parquet";
        }

        auto data_file_meta = std::make_shared<DataFileMeta>(
            file_name, /*file_size=*/932,
            /*row_count=*/8, /*min_key=*/BinaryRow::EmptyRow(),
            /*max_key=*/BinaryRow::EmptyRow(), /*key_stats=*/SimpleStats::EmptyStats(),
            /*value_stats=*/SimpleStats::EmptyStats(), /*min_sequence_number=*/0,
            /*max_sequence_number=*/7, /*schema_id=*/0,
            /*level=*/0,
            /*extra_files=*/
            std::vector<std::optional<std::string>>({file_name + ".index"}),
            /*creation_time=*/Timestamp(0ll, 0), /*delete_row_count=*/0,
            /*embedded_index=*/nullptr, FileSource::Append(),
            /*value_stats_cols=*/std::nullopt,
            /*external_path=*/std::nullopt, /*first_row_id=*/std::nullopt,
            /*write_cols=*/std::nullopt,
            /*column_max_sequence_numbers=*/std::nullopt);
        DataSplitImpl::Builder builder(BinaryRow::EmptyRow(), /*bucket=*/0,
                                       /*bucket_path=*/path + "bucket-0/", {data_file_meta});
        ASSERT_OK_AND_ASSIGN(
            split, builder.WithSnapshot(1).IsStreaming(false).RawConvertible(true).Build());
    }

    std::shared_ptr<arrow::ChunkedArray> all_array;
    auto array_status = arrow::ipc::internal::json::ChunkedArrayFromJSON(arrow_data_type, {R"([
[0, "Alice", 100, -2, 11.1, 1745542802000123000],
[0, "Bob", 200, -3, 12.1, 1745542902000123000],
[0, "Emily", 300, 1, 13.1, 1745542602000123000],
[0, "Tony", 50, 1, 14.1, -1744877000],
[0, "Lucy", 500, -1, 15.1, -1764877000],
[0, "Bob", 100, 2, 16.1, null],
[0, "Tony", null, -2, 17.1, 1745542802000123001],
[0, "Alice", 20, null, 18.1, -1724877000]
])"},
                                                                         &all_array);
    ASSERT_TRUE(array_status.ok());
    {
        // test with non predicate
        CheckResult(path, {split}, /*predicate=*/nullptr, all_array);
    }
    {
        // test equal predicate for f0
        auto predicate =
            PredicateBuilder::Equal(/*field_index=*/0, /*field_name=*/"f0", FieldType::STRING,
                                    Literal(FieldType::STRING, "Alice", 5));
        CheckResult(path, {split}, predicate, all_array);
    }
    {
        // test equal predicate for f0, where literal does not exist
        auto predicate =
            PredicateBuilder::Equal(/*field_index=*/0, /*field_name=*/"f0", FieldType::STRING,
                                    Literal(FieldType::STRING, "Alice2", 6));
        CheckResult(path, {split}, predicate, nullptr);
    }
    {
        // test equal predicate for f1
        auto predicate = PredicateBuilder::Equal(/*field_index=*/1, /*field_name=*/"f1",
                                                 FieldType::INT, Literal(200));
        CheckResult(path, {split}, predicate, all_array);
    }
    {
        // test equal predicate for f1, where literal does not exist
        auto predicate = PredicateBuilder::Equal(/*field_index=*/1, /*field_name=*/"f1",
                                                 FieldType::INT, Literal(201));
        CheckResult(path, {split}, predicate, nullptr);
    }
    {
        // test equal predicate for f2
        auto predicate = PredicateBuilder::Equal(/*field_index=*/2, /*field_name=*/"f2",
                                                 FieldType::INT, Literal(-1));
        CheckResult(path, {split}, predicate, all_array);
    }
    {
        // test equal predicate for f2, where literal does not exist
        auto predicate = PredicateBuilder::Equal(/*field_index=*/2, /*field_name=*/"f2",
                                                 FieldType::INT, Literal(0));
        CheckResult(path, {split}, predicate, nullptr);
    }
    {
        // test equal predicate for f3
        auto predicate = PredicateBuilder::Equal(/*field_index=*/3, /*field_name=*/"f3",
                                                 FieldType::DOUBLE, Literal(13.1));
        CheckResult(path, {split}, predicate, all_array);
    }
    {
        // test equal predicate for f3, where literal does not exist
        auto predicate = PredicateBuilder::Equal(/*field_index=*/3, /*field_name=*/"f3",
                                                 FieldType::DOUBLE, Literal(13.2));
        CheckResult(path, {split}, predicate, nullptr);
    }
    {
        // test equal predicate for f4
        auto predicate =
            PredicateBuilder::Equal(/*field_index=*/4, /*field_name=*/"f4", FieldType::TIMESTAMP,
                                    Literal(Timestamp(1745542902000l, 123000)));
        CheckResult(path, {split}, predicate, all_array);
    }
    {
        // test equal predicate for f4, where literal does not exist
        auto predicate =
            PredicateBuilder::Equal(/*field_index=*/4, /*field_name=*/"f4", FieldType::TIMESTAMP,
                                    Literal(Timestamp(1745542502000l, 123000)));
        CheckResult(path, {split}, predicate, nullptr);
    }
    {
        // test not equal predicate for f1
        auto predicate = PredicateBuilder::NotEqual(/*field_index=*/1, /*field_name=*/"f1",
                                                    FieldType::INT, Literal(200));
        CheckResult(path, {split}, predicate, all_array);
    }
    {
        // test is null predicate for f2
        auto predicate =
            PredicateBuilder::IsNull(/*field_index=*/2, /*field_name=*/"f2", FieldType::INT);
        CheckResult(path, {split}, predicate, all_array);
    }
    {
        // test is not null predicate for f2
        auto predicate =
            PredicateBuilder::IsNotNull(/*field_index=*/2, /*field_name=*/"f2", FieldType::INT);
        CheckResult(path, {split}, predicate, all_array);
    }
    {
        // test greater than predicate for f1
        auto predicate = PredicateBuilder::GreaterThan(/*field_index=*/1, /*field_name=*/"f1",
                                                       FieldType::INT, Literal(200));
        CheckResult(path, {split}, predicate, all_array);
    }
    {
        // test in for f2
        auto predicate =
            PredicateBuilder::In(/*field_index=*/2, /*field_name=*/"f2", FieldType::INT,
                                 {Literal(-1), Literal(2), Literal(100)});
        CheckResult(path, {split}, predicate, all_array);
    }
    {
        // test in for f2, where literals do not exist
        auto predicate =
            PredicateBuilder::In(/*field_index=*/2, /*field_name=*/"f2", FieldType::INT,
                                 {Literal(-1000), Literal(0), Literal(1000)});
        CheckResult(path, {split}, predicate, nullptr);
    }
    {
        // test not in for f3
        auto predicate =
            PredicateBuilder::NotIn(/*field_index=*/3, /*field_name=*/"f3", FieldType::DOUBLE,
                                    {Literal(11.1), Literal(12.1), Literal(13.1)});
        CheckResult(path, {split}, predicate, all_array);
    }
    {
        // test not in for f3, where literals do not exist
        auto predicate =
            PredicateBuilder::NotIn(/*field_index=*/3, /*field_name=*/"f3", FieldType::DOUBLE,
                                    {Literal(11.12), Literal(12.12), Literal(13.12)});
        CheckResult(path, {split}, predicate, all_array);
    }
    {
        // test and predicate
        auto f1_predicate = PredicateBuilder::Equal(/*field_index=*/1, /*field_name=*/"f1",
                                                    FieldType::INT, Literal(100));
        auto f4_predicate =
            PredicateBuilder::Equal(/*field_index=*/4, /*field_name=*/"f4", FieldType::TIMESTAMP,
                                    Literal(Timestamp(1745542902000l, 123000)));
        ASSERT_OK_AND_ASSIGN(auto predicate, PredicateBuilder::And({f1_predicate, f4_predicate}));
        CheckResult(path, {split}, predicate, all_array);
    }
    {
        // test and predicate
        auto f1_predicate = PredicateBuilder::Equal(/*field_index=*/1, /*field_name=*/"f1",
                                                    FieldType::INT, Literal(100));
        auto f4_predicate =
            PredicateBuilder::Equal(/*field_index=*/4, /*field_name=*/"f4", FieldType::TIMESTAMP,
                                    Literal(Timestamp(-1728l, 123000)));
        ASSERT_OK_AND_ASSIGN(auto predicate, PredicateBuilder::And({f1_predicate, f4_predicate}));
        CheckResult(path, {split}, predicate, nullptr);
    }
    {
        // test or predicate
        auto f1_predicate = PredicateBuilder::Equal(/*field_index=*/1, /*field_name=*/"f1",
                                                    FieldType::INT, Literal(100));
        auto f4_predicate =
            PredicateBuilder::Equal(/*field_index=*/4, /*field_name=*/"f4", FieldType::TIMESTAMP,
                                    Literal(Timestamp(-1728l, 123000)));
        ASSERT_OK_AND_ASSIGN(auto predicate, PredicateBuilder::Or({f1_predicate, f4_predicate}));
        CheckResult(path, {split}, predicate, all_array);
    }
}

TEST_P(WriteAndReadInteWithIndexTest, TestBitmapPushDownWithMultiStripes) {
    std::vector<DataField> read_fields = {SpecialFields::ValueKind(),
                                          DataField(0, arrow::field("f0", arrow::utf8())),
                                          DataField(1, arrow::field("f1", arrow::int32())),
                                          DataField(2, arrow::field("f2", arrow::int32())),
                                          DataField(3, arrow::field("f3", arrow::float64()))};
    std::shared_ptr<arrow::DataType> arrow_data_type =
        DataField::ConvertDataFieldsToArrowStructType(read_fields);
    std::string path;
    std::shared_ptr<DataSplitImpl> split;
    if (data_source_ != IndexDataSource::Java) {
        ASSERT_NO_FATAL_FAILURE(WriteCppTable(read_fields, kBitmapData,
                                              {{"file-index.bitmap.columns", "f0,f1,f2"},
                                               {"write.batch-size", "1"},
                                               {"orc.stripe.size", "1"},
                                               {"orc.row.index.stride", "1"},
                                               {"parquet.write.max-row-group-length", "1"}},
                                              &path, &split, /*single_row_batches=*/true));
    } else {
        path = paimon::test::GetDataDir() +
               "/append_with_bitmap_multi_stripes.db/append_with_bitmap_multi_stripes/";
        std::string file_name, index_file_name;
        if (file_format_ == "orc") {
            // each record is a stripe
            file_name = "data-55e21ed3-d118-4d75-a0fd-cd52039cb634-0.orc";
            index_file_name = "data-55e21ed3-d118-4d75-a0fd-cd52039cb634-0.orc.index";
        } else if (file_format_ == "parquet") {
            // each record is a row group
            file_name = "data-multi-row-groups.parquet";
            index_file_name = "data-55e21ed3-d118-4d75-a0fd-cd52039cb634-0.orc.index";
        }
        // each record is a stripe

        ASSERT_OK_AND_ASSIGN(FileStatus file_status,
                             LocalFileSystem().GetFileStatus(path + "bucket-0/" + file_name));
        auto data_file_meta = std::make_shared<DataFileMeta>(
            file_name, /*file_size=*/file_status.GetLen(),
            /*row_count=*/8, /*min_key=*/BinaryRow::EmptyRow(),
            /*max_key=*/BinaryRow::EmptyRow(), /*key_stats=*/SimpleStats::EmptyStats(),
            /*value_stats=*/SimpleStats::EmptyStats(), /*min_sequence_number=*/0,
            /*max_sequence_number=*/7, /*schema_id=*/0,
            /*level=*/0,
            /*extra_files=*/
            std::vector<std::optional<std::string>>({index_file_name}),
            /*creation_time=*/Timestamp(0ll, 0), /*delete_row_count=*/0,
            /*embedded_index=*/nullptr, FileSource::Append(),
            /*value_stats_cols=*/std::nullopt,
            /*external_path=*/std::nullopt, /*first_row_id=*/std::nullopt,
            /*write_cols=*/std::nullopt,
            /*column_max_sequence_numbers=*/std::nullopt);
        DataSplitImpl::Builder builder(BinaryRow::EmptyRow(), /*bucket=*/0,
                                       /*bucket_path=*/path + "bucket-0/", {data_file_meta});
        ASSERT_OK_AND_ASSIGN(
            split, builder.WithSnapshot(1).IsStreaming(false).RawConvertible(true).Build());
    }

    // test bitmap index takes effective
    CheckResultForBitmap(path, arrow_data_type, split);

    // test predicate push down takes effective
    {
        // test greater than predicate (take no effective on bitmap index, but predicates can
        // be pushdown)
        auto predicate = PredicateBuilder::GreaterThan(/*field_index=*/1, /*field_name=*/
                                                       "f1", FieldType::INT, Literal(10));
        std::shared_ptr<arrow::ChunkedArray> expected_array;
        auto array_status = arrow::ipc::internal::json::ChunkedArrayFromJSON(arrow_data_type, {R"([
    [0, "Lucy", 20, 1, 15.1],
    [0, "Tony", 20, 0, 17.1],
    [0, "Alice", 20, null, 18.1]
        ])"},
                                                                             &expected_array);
        ASSERT_TRUE(array_status.ok());
        CheckResult(path, {split}, predicate, expected_array);
    }
    {
        // test predicate on f3 (do not have index), but predicates can be pushdown
        auto predicate = PredicateBuilder::Equal(/*field_index=*/3, /*field_name=*/"f3",
                                                 FieldType::DOUBLE, Literal(14.1));
        std::shared_ptr<arrow::ChunkedArray> expected_array;
        auto array_status = arrow::ipc::internal::json::ChunkedArrayFromJSON(arrow_data_type, {R"([
    [0, "Tony", 10, 0, 14.1]
        ])"},
                                                                             &expected_array);
        ASSERT_TRUE(array_status.ok());
        CheckResult(path, {split}, predicate, expected_array);
    }
    {
        // test and predicate, although the bitmap index cannot handle the LessThan
        // predicate, the result is still correct due to predicate pushdown
        auto f0_predicate =
            PredicateBuilder::Equal(/*field_index=*/0, /*field_name=*/"f0", FieldType::STRING,
                                    Literal(FieldType::STRING, "Alice", 5));
        auto f1_predicate = PredicateBuilder::LessThan(/*field_index=*/1, /*field_name=*/
                                                       "f1", FieldType::INT, Literal(15));
        ASSERT_OK_AND_ASSIGN(auto predicate, PredicateBuilder::And({f0_predicate, f1_predicate}));
        std::shared_ptr<arrow::ChunkedArray> expected_array;
        auto array_status = arrow::ipc::internal::json::ChunkedArrayFromJSON(arrow_data_type, {R"([
    [0, "Alice", 10, 1, 11.1]
        ])"},
                                                                             &expected_array);
        ASSERT_TRUE(array_status.ok());
        CheckResult(path, {split}, predicate, expected_array);
    }
    {
        // test or predicate, although the bitmap index cannot handle the LessOrEqual
        // predicate, the result is still correct due to predicate pushdown
        auto f0_predicate =
            PredicateBuilder::Equal(/*field_index=*/0, /*field_name=*/"f0", FieldType::STRING,
                                    Literal(FieldType::STRING, "Alice", 5));
        auto f1_predicate = PredicateBuilder::LessOrEqual(/*field_index=*/1, /*field_name=*/
                                                          "f1", FieldType::INT, Literal(10));
        ASSERT_OK_AND_ASSIGN(auto predicate, PredicateBuilder::Or({f0_predicate, f1_predicate}));
        std::shared_ptr<arrow::ChunkedArray> expected_array;
        auto array_status = arrow::ipc::internal::json::ChunkedArrayFromJSON(arrow_data_type, {R"([
    [0, "Alice", 10, 1, 11.1],
    [0, "Bob", 10, 1, 12.1],
    [0, "Emily", 10, 0, 13.1],
    [0, "Tony", 10, 0, 14.1],
    [0, "Bob", 10, 1, 16.1],
    [0, "Alice", 20, null, 18.1]
        ])"},
                                                                             &expected_array);
        ASSERT_TRUE(array_status.ok());
        CheckResult(path, {split}, predicate, expected_array);
    }
}

TEST_P(WriteAndReadInteWithIndexTest, TestWithBitmapAndBsiAndBloomFilterIndex) {
    std::vector<DataField> read_fields = {
        SpecialFields::ValueKind(),
        DataField(0, arrow::field("f0", arrow::utf8())),
        DataField(1, arrow::field("f1", arrow::int32())),
        DataField(2, arrow::field("f2", arrow::int32())),
        DataField(3, arrow::field("f3", arrow::float64())),
        DataField(4, arrow::field("f4", arrow::timestamp(arrow::TimeUnit::NANO)))};
    std::shared_ptr<arrow::DataType> arrow_data_type =
        DataField::ConvertDataFieldsToArrowStructType(read_fields);
    std::string path;
    std::shared_ptr<DataSplitImpl> split;
    if (data_source_ != IndexDataSource::Java) {
        ASSERT_NO_FATAL_FAILURE(
            WriteCppTable(read_fields, kNumericData,
                          {{"file-index.bsi.columns", "f1,f2,f4"},
                           {"file-index.bloom-filter.columns", "f0,f1,f2,f3,f4"},
                           {"file-index.bitmap.columns", "f0,f1,f2,f4"}},
                          &path, &split));
    } else {
        path = GetDataDir() + "/" + file_format_ +
               "/append_with_bsi_bitmap_bloomfilter.db/append_with_bsi_bitmap_bloomfilter/";
        std::string file_name;
        if (file_format_ == "orc") {
            file_name = "data-d77394c5-8f82-4fca-93ca-d4da892e7f4f-0.orc";
        } else if (file_format_ == "parquet") {
            file_name = "data-15f89029-c10f-437f-b819-338c3e8ab2ee-0.parquet";
        }
        auto data_file_meta = std::make_shared<DataFileMeta>(
            file_name, /*file_size=*/932,
            /*row_count=*/8, /*min_key=*/BinaryRow::EmptyRow(),
            /*max_key=*/BinaryRow::EmptyRow(), /*key_stats=*/SimpleStats::EmptyStats(),
            /*value_stats=*/SimpleStats::EmptyStats(), /*min_sequence_number=*/0,
            /*max_sequence_number=*/7, /*schema_id=*/0,
            /*level=*/0,
            /*extra_files=*/
            std::vector<std::optional<std::string>>({file_name + ".index"}),
            /*creation_time=*/Timestamp(0ll, 0), /*delete_row_count=*/0,
            /*embedded_index=*/nullptr, FileSource::Append(),
            /*value_stats_cols=*/std::nullopt,
            /*external_path=*/std::nullopt, /*first_row_id=*/std::nullopt,
            /*write_cols=*/std::nullopt,
            /*column_max_sequence_numbers=*/std::nullopt);
        DataSplitImpl::Builder builder(BinaryRow::EmptyRow(), /*bucket=*/0,
                                       /*bucket_path=*/path + "bucket-0/", {data_file_meta});
        ASSERT_OK_AND_ASSIGN(
            split, builder.WithSnapshot(1).IsStreaming(false).RawConvertible(true).Build());
    }

    CheckResultForBsi(path, arrow_data_type, split);
    {
        // test equal predicate for f3, only bloom filter take effective
        auto predicate = PredicateBuilder::Equal(/*field_index=*/3, /*field_name=*/"f3",
                                                 FieldType::DOUBLE, Literal(14.1));
        std::shared_ptr<arrow::ChunkedArray> expected_array;
        auto array_status = arrow::ipc::internal::json::ChunkedArrayFromJSON(arrow_data_type, {R"([
    [0, "Alice", 100, -2, 11.1, 1745542802000123000],
    [0, "Bob", 200, -3, 12.1, 1745542902000123000],
    [0, "Emily", 300, 1, 13.1, 1745542602000123000],
    [0, "Tony", 50, 1, 14.1, -1744877000],
    [0, "Lucy", 500, -1, 15.1, -1764877000],
    [0, "Bob", 100, 2, 16.1, null],
    [0, "Tony", null, -2, 17.1, 1745542802000123001],
    [0, "Alice", 20, null, 18.1, -1724877000]
    ])"},
                                                                             &expected_array);
        ASSERT_TRUE(array_status.ok());
        CheckResult(path, {split}, predicate, expected_array);
    }
    {
        // test equal predicate for f3, only bloom filter take effective
        auto predicate = PredicateBuilder::Equal(/*field_index=*/3, /*field_name=*/"f3",
                                                 FieldType::DOUBLE, Literal(14.13));
        CheckResult(path, {split}, predicate, /*expected_array=*/nullptr);
    }
    {
        // test equal predicate for f0, bitmap index takes effective
        auto predicate =
            PredicateBuilder::Equal(/*field_index=*/0, /*field_name=*/"f0", FieldType::STRING,
                                    Literal(FieldType::STRING, "Alice", 5));
        std::shared_ptr<arrow::ChunkedArray> expected_array;
        auto array_status = arrow::ipc::internal::json::ChunkedArrayFromJSON(arrow_data_type, {R"([
    [0, "Alice", 100, -2, 11.1, 1745542802000123000],
    [0, "Alice", 20, null, 18.1, -1724877000]
    ])"},
                                                                             &expected_array);
        ASSERT_TRUE(array_status.ok());
        CheckResult(path, {split}, predicate, expected_array);
    }
}

TEST_P(WriteAndReadInteWithIndexTest, TestWithIndexWithoutRegistered) {
    std::vector<DataField> read_fields = {
        SpecialFields::ValueKind(),
        DataField(0, arrow::field("f0", arrow::utf8())),
        DataField(1, arrow::field("f1", arrow::int32())),
        DataField(2, arrow::field("f2", arrow::int32())),
        DataField(3, arrow::field("f3", arrow::float64())),
        DataField(4, arrow::field("f4", arrow::timestamp(arrow::TimeUnit::NANO)))};
    std::shared_ptr<arrow::DataType> arrow_data_type =
        DataField::ConvertDataFieldsToArrowStructType(read_fields);
    auto factory_creator = FactoryCreator::GetInstance();
    std::string path;
    std::shared_ptr<DataSplitImpl> split;
    if (data_source_ != IndexDataSource::Java) {
        ASSERT_NO_FATAL_FAILURE(
            WriteCppTable(read_fields, kNumericData,
                          {{"file-index.bsi.columns", "f1,f2,f4"},
                           {"file-index.bloom-filter.columns", "f0,f1,f2,f3,f4"},
                           {"file-index.bitmap.columns", "f0,f1,f2,f4"}},
                          &path, &split));
    } else {
        path = GetDataDir() + "/" + file_format_ +
               "/append_with_bsi_bitmap_bloomfilter.db/append_with_bsi_bitmap_bloomfilter/";
        std::string file_name;
        if (file_format_ == "orc") {
            file_name = "data-d77394c5-8f82-4fca-93ca-d4da892e7f4f-0.orc";
        } else if (file_format_ == "parquet") {
            file_name = "data-15f89029-c10f-437f-b819-338c3e8ab2ee-0.parquet";
        }

        // index file contains bitmap & bsi & bloomfilter
        auto data_file_meta = std::make_shared<DataFileMeta>(
            file_name, /*file_size=*/932,
            /*row_count=*/8, /*min_key=*/BinaryRow::EmptyRow(),
            /*max_key=*/BinaryRow::EmptyRow(), /*key_stats=*/SimpleStats::EmptyStats(),
            /*value_stats=*/SimpleStats::EmptyStats(), /*min_sequence_number=*/0,
            /*max_sequence_number=*/7, /*schema_id=*/0,
            /*level=*/0,
            /*extra_files=*/
            std::vector<std::optional<std::string>>({file_name + ".index"}),
            /*creation_time=*/Timestamp(0ll, 0), /*delete_row_count=*/0,
            /*embedded_index=*/nullptr, FileSource::Append(),
            /*value_stats_cols=*/std::nullopt,
            /*external_path=*/std::nullopt, /*first_row_id=*/std::nullopt,
            /*write_cols=*/std::nullopt,
            /*column_max_sequence_numbers=*/std::nullopt);
        DataSplitImpl::Builder builder(BinaryRow::EmptyRow(), /*bucket=*/0,
                                       /*bucket_path=*/path + "bucket-0/", {data_file_meta});
        ASSERT_OK_AND_ASSIGN(
            split, builder.WithSnapshot(1).IsStreaming(false).RawConvertible(true).Build());
    }
    {
        // only bitmap is registered
        factory_creator->TEST_Unregister("bsi");
        factory_creator->TEST_Unregister("bloom-filter");
        ScopeGuard guard([&factory_creator]() {
            factory_creator->Register("bsi", (new BitSliceIndexBitmapFileIndexFactory));
            factory_creator->Register("bloom-filter", (new BloomFilterFileIndexFactory));
        });
        {
            // test greater than predicate for f1, as only bitmap is registered, predicate takes
            // no effective
            auto predicate = PredicateBuilder::GreaterThan(/*field_index=*/1, /*field_name=*/
                                                           "f1", FieldType::INT, Literal(100));
            std::shared_ptr<arrow::ChunkedArray> expected_array;
            auto array_status =
                arrow::ipc::internal::json::ChunkedArrayFromJSON(arrow_data_type, {R"([
    [0, "Alice", 100, -2, 11.1, 1745542802000123000],
    [0, "Bob", 200, -3, 12.1, 1745542902000123000],
    [0, "Emily", 300, 1, 13.1, 1745542602000123000],
    [0, "Tony", 50, 1, 14.1, -1744877000],
    [0, "Lucy", 500, -1, 15.1, -1764877000],
    [0, "Bob", 100, 2, 16.1, null],
    [0, "Tony", null, -2, 17.1, 1745542802000123001],
    [0, "Alice", 20, null, 18.1, -1724877000]
    ])"},
                                                                 &expected_array);
            ASSERT_TRUE(array_status.ok());
            CheckResult(path, {split}, predicate, expected_array);
        }
        {
            // test and predicate, only f1_equals takes effective
            auto f1_equals = PredicateBuilder::Equal(/*field_index=*/1, /*field_name=*/"f1",
                                                     FieldType::INT, Literal(100));
            auto f2_greater_than = PredicateBuilder::GreaterThan(
                /*field_index=*/2, /*field_name=*/"f2", FieldType::INT, Literal(0));
            ASSERT_OK_AND_ASSIGN(auto predicate,
                                 PredicateBuilder::And({f1_equals, f2_greater_than}));
            std::shared_ptr<arrow::ChunkedArray> expected_array;
            auto array_status =
                arrow::ipc::internal::json::ChunkedArrayFromJSON(arrow_data_type, {R"([
    [0, "Alice", 100, -2, 11.1, 1745542802000123000],
    [0, "Bob", 100, 2, 16.1, null]
    ])"},
                                                                 &expected_array);
            ASSERT_TRUE(array_status.ok());
            CheckResult(path, {split}, predicate, expected_array);
        }
    }
    {
        // only bsi is registered
        factory_creator->TEST_Unregister("bitmap");
        factory_creator->TEST_Unregister("bloom-filter");
        ScopeGuard guard([&factory_creator]() {
            factory_creator->Register("bitmap", (new BitmapFileIndexFactory));
            factory_creator->Register("bloom-filter", (new BloomFilterFileIndexFactory));
        });
        {
            // test equal predicate for f0, as bitmap is unregistered, predicate takes no
            // effective
            auto predicate =
                PredicateBuilder::Equal(/*field_index=*/0, /*field_name=*/"f0", FieldType::STRING,
                                        Literal(FieldType::STRING, "Alice", 5));
            std::shared_ptr<arrow::ChunkedArray> expected_array;
            auto array_status =
                arrow::ipc::internal::json::ChunkedArrayFromJSON(arrow_data_type, {R"([
    [0, "Alice", 100, -2, 11.1, 1745542802000123000],
    [0, "Bob", 200, -3, 12.1, 1745542902000123000],
    [0, "Emily", 300, 1, 13.1, 1745542602000123000],
    [0, "Tony", 50, 1, 14.1, -1744877000],
    [0, "Lucy", 500, -1, 15.1, -1764877000],
    [0, "Bob", 100, 2, 16.1, null],
    [0, "Tony", null, -2, 17.1, 1745542802000123001],
    [0, "Alice", 20, null, 18.1, -1724877000]
    ])"},
                                                                 &expected_array);
            ASSERT_TRUE(array_status.ok());
            CheckResult(path, {split}, predicate, expected_array);
        }
        {
            // test and predicate, as bsi is registered f1_equals and f2_greater_than all take
            // effective
            auto f1_equals = PredicateBuilder::Equal(/*field_index=*/1, /*field_name=*/"f1",
                                                     FieldType::INT, Literal(100));
            auto f2_greater_than = PredicateBuilder::GreaterThan(
                /*field_index=*/2, /*field_name=*/"f2", FieldType::INT, Literal(0));
            ASSERT_OK_AND_ASSIGN(auto predicate,
                                 PredicateBuilder::And({f1_equals, f2_greater_than}));
            std::shared_ptr<arrow::ChunkedArray> expected_array;
            auto array_status =
                arrow::ipc::internal::json::ChunkedArrayFromJSON(arrow_data_type, {R"([
    [0, "Bob", 100, 2, 16.1, null]
    ])"},
                                                                 &expected_array);
            ASSERT_TRUE(array_status.ok());
            CheckResult(path, {split}, predicate, expected_array);
        }
    }
}

TEST_P(WriteAndReadInteWithIndexTest, TestRangeBitmapIndex) {
    std::vector<DataField> read_fields = {SpecialFields::ValueKind(),
                                          DataField(0, arrow::field("f0", arrow::int32())),
                                          DataField(1, arrow::field("f1", arrow::int64())),
                                          DataField(2, arrow::field("f2", arrow::float32())),
                                          DataField(3, arrow::field("f3", arrow::float64())),
                                          DataField(4, arrow::field("f4", arrow::date32())),
                                          DataField(5, arrow::field("f5", arrow::utf8()))};
    std::shared_ptr<arrow::DataType> arrow_data_type =
        DataField::ConvertDataFieldsToArrowStructType(read_fields);
    std::string path;
    std::shared_ptr<DataSplitImpl> split;
    if (data_source_ != IndexDataSource::Java) {
        ASSERT_NO_FATAL_FAILURE(
            WriteCppTable(read_fields, kRangeBitmapData,
                          {{"file-index.range-bitmap.columns", "f0,f1,f2,f3,f4"}}, &path, &split));
    } else {
        path = GetDataDir() + file_format_ + "/append_with_rangebitmap.db/append_with_rangebitmap/";
        std::string file_name;
        if (file_format_ == "orc") {
            file_name = "data-5759403d-17fc-4031-b5bb-5e22b02fdb3b-0.orc";
        } else if (file_format_ == "parquet") {
            file_name = "data-2fb852e2-e4b5-4807-bf92-04401ed10560-0.parquet";
        }

        auto data_file_meta = std::make_shared<DataFileMeta>(
            file_name, /*file_size=*/1288,
            /*row_count=*/8, /*min_key=*/BinaryRow::EmptyRow(),
            /*max_key=*/BinaryRow::EmptyRow(), /*key_stats=*/SimpleStats::EmptyStats(),
            /*value_stats=*/SimpleStats::EmptyStats(), /*min_sequence_number=*/0,
            /*max_sequence_number=*/7, /*schema_id=*/0,
            /*level=*/0,
            /*extra_files=*/
            std::vector<std::optional<std::string>>({file_name + ".index"}),
            /*creation_time=*/Timestamp(0ll, 0), /*delete_row_count=*/0,
            /*embedded_index=*/nullptr, FileSource::Append(),
            /*value_stats_cols=*/std::nullopt,
            /*external_path=*/std::nullopt, /*first_row_id=*/std::nullopt,
            /*write_cols=*/std::nullopt,
            /*column_max_sequence_numbers=*/std::nullopt);

        DataSplitImpl::Builder builder(BinaryRow::EmptyRow(), /*bucket=*/0,
                                       /*bucket_path=*/path + "bucket-0/", {data_file_meta});
        ASSERT_OK_AND_ASSIGN(
            split, builder.WithSnapshot(1).IsStreaming(false).RawConvertible(true).Build());
    }

    // Run comprehensive range bitmap index tests
    CheckResultForRangeBitmap(path, arrow_data_type, split);
}

TEST_P(WriteAndReadInteWithIndexTest, TestRangeBitmapIndexMultiChunk) {
    std::vector<DataField> read_fields = {SpecialFields::ValueKind(),
                                          DataField(0, arrow::field("f0", arrow::int32())),
                                          DataField(1, arrow::field("f1", arrow::int64())),
                                          DataField(2, arrow::field("f2", arrow::float32())),
                                          DataField(3, arrow::field("f3", arrow::float64())),
                                          DataField(4, arrow::field("f4", arrow::date32())),
                                          DataField(5, arrow::field("f5", arrow::utf8()))};
    std::shared_ptr<arrow::DataType> arrow_data_type =
        DataField::ConvertDataFieldsToArrowStructType(read_fields);
    std::string path;
    std::shared_ptr<DataSplitImpl> split;
    if (data_source_ != IndexDataSource::Java) {
        ASSERT_NO_FATAL_FAILURE(
            WriteCppTable(read_fields, kRangeBitmapData,
                          {{"file-index.range-bitmap.columns", "f0,f1,f2,f3,f4"},
                           {"file-index.range-bitmap.f0.chunk-size", "16B"},
                           {"file-index.range-bitmap.f1.chunk-size", "16B"},
                           {"file-index.range-bitmap.f2.chunk-size", "16B"},
                           {"file-index.range-bitmap.f3.chunk-size", "16B"},
                           {"file-index.range-bitmap.f4.chunk-size", "16B"}},
                          &path, &split));
    } else {
        path = GetDataDir() + file_format_ +
               "/append_with_rangebitmap_multi_chunk.db/append_with_rangebitmap_multi_chunk/";
        std::string file_name;
        if (file_format_ == "orc") {
            file_name = "data-b6b64e1e-e3d2-4f08-9a36-726a96cde1be-0.orc";
        } else if (file_format_ == "parquet") {
            file_name = "data-e4673af1-afcb-4b84-b69a-ae472ba517f2-0.parquet";
        }

        auto data_file_meta = std::make_shared<DataFileMeta>(
            file_name, /*file_size=*/1413,
            /*row_count=*/8, /*min_key=*/BinaryRow::EmptyRow(),
            /*max_key=*/BinaryRow::EmptyRow(), /*key_stats=*/SimpleStats::EmptyStats(),
            /*value_stats=*/SimpleStats::EmptyStats(), /*min_sequence_number=*/0,
            /*max_sequence_number=*/7, /*schema_id=*/0,
            /*level=*/0,
            /*extra_files=*/
            std::vector<std::optional<std::string>>({file_name + ".index"}),
            /*creation_time=*/Timestamp(0ll, 0), /*delete_row_count=*/0,
            /*embedded_index=*/nullptr, FileSource::Append(),
            /*value_stats_cols=*/std::nullopt,
            /*external_path=*/std::nullopt, /*first_row_id=*/std::nullopt,
            /*write_cols=*/std::nullopt,
            /*column_max_sequence_numbers=*/std::nullopt);

        DataSplitImpl::Builder builder(BinaryRow::EmptyRow(), /*bucket=*/0,
                                       /*bucket_path=*/path + "bucket-0/", {data_file_meta});
        ASSERT_OK_AND_ASSIGN(
            split, builder.WithSnapshot(1).IsStreaming(false).RawConvertible(true).Build());
    }

    // Run range bitmap index tests with multi-chunk test data
    CheckResultForRangeBitmap(path, arrow_data_type, split);
}

TEST_P(WriteAndReadInteWithIndexTest, TestWithIOException) {
    std::vector<DataField> read_fields = {SpecialFields::ValueKind(),
                                          DataField(0, arrow::field("f0", arrow::utf8())),
                                          DataField(1, arrow::field("f1", arrow::int32())),
                                          DataField(2, arrow::field("f2", arrow::int32())),
                                          DataField(3, arrow::field("f3", arrow::float64()))};
    std::shared_ptr<arrow::DataType> arrow_data_type =
        DataField::ConvertDataFieldsToArrowStructType(read_fields);
    std::string path;
    std::shared_ptr<DataSplitImpl> split;
    if (data_source_ != IndexDataSource::Java) {
        ASSERT_NO_FATAL_FAILURE(WriteCppTable(
            read_fields, kBitmapData, {{"file-index.bitmap.columns", "f0,f1,f2"}}, &path, &split));
    } else {
        path = GetDataDir() + "/" + file_format_ +
               "/append_with_bitmap_no_embedding.db/append_with_bitmap_no_embedding/";
        std::string file_name;
        if (file_format_ == "orc") {
            file_name = "data-414509f5-e40c-4245-b992-bbf486778ac9-0.orc";
        } else if (file_format_ == "parquet") {
            file_name = "data-783929b2-49d4-4006-a898-194a62e3278d-0.parquet";
        }

        auto data_file_meta = std::make_shared<DataFileMeta>(
            file_name, /*file_size=*/689,
            /*row_count=*/8, /*min_key=*/BinaryRow::EmptyRow(),
            /*max_key=*/BinaryRow::EmptyRow(), /*key_stats=*/SimpleStats::EmptyStats(),
            /*value_stats=*/SimpleStats::EmptyStats(), /*min_sequence_number=*/0,
            /*max_sequence_number=*/7, /*schema_id=*/0,
            /*level=*/0,
            /*extra_files=*/
            std::vector<std::optional<std::string>>({file_name + ".index"}),
            /*creation_time=*/Timestamp(0ll, 0), /*delete_row_count=*/0,
            /*embedded_index=*/nullptr, FileSource::Append(),
            /*value_stats_cols=*/std::nullopt,
            /*external_path=*/std::nullopt, /*first_row_id=*/std::nullopt,
            /*write_cols=*/std::nullopt,
            /*column_max_sequence_numbers=*/std::nullopt);
        DataSplitImpl::Builder builder(BinaryRow::EmptyRow(), /*bucket=*/0,
                                       /*bucket_path=*/path + "bucket-0/", {data_file_meta});
        ASSERT_OK_AND_ASSIGN(
            split, builder.WithSnapshot(1).IsStreaming(false).RawConvertible(true).Build());
    }

    auto predicate =
        PredicateBuilder::Equal(/*field_index=*/0, /*field_name=*/"f0", FieldType::STRING,
                                Literal(FieldType::STRING, "Alice", 5));
    std::shared_ptr<arrow::ChunkedArray> expected_array;
    auto array_status = arrow::ipc::internal::json::ChunkedArrayFromJSON(arrow_data_type, {R"([
[0, "Alice", 10, 1, 11.1],
[0, "Alice", 20, null, 18.1]
    ])"},
                                                                         &expected_array);
    ASSERT_TRUE(array_status.ok());

    bool run_complete = false;
    auto io_hook = IOHook::GetInstance();
    for (size_t i = 0; i < 200; i++) {
        ScopeGuard guard([&io_hook]() { io_hook->Clear(); });
        io_hook->Reset(i, IOHook::Mode::RETURN_ERROR);
        ReadContextBuilder context_builder(path);
        context_builder.AddOption("read.batch-size", "2")
            .AddOption("test.enable-adaptive-prefetch-strategy", "false")
            .SetPredicate(predicate);
        if (enable_prefetch_) {
            context_builder.EnablePrefetch(true).SetPrefetchBatchCount(3);
        }
        ASSERT_OK_AND_ASSIGN(auto read_context, context_builder.Finish());
        Result<std::unique_ptr<TableRead>> table_read = TableRead::Create(std::move(read_context));
        CHECK_HOOK_STATUS(table_read.status(), i);
        Result<std::unique_ptr<BatchReader>> batch_reader = table_read.value()->CreateReader(split);
        CHECK_HOOK_STATUS(batch_reader.status(), i);
        std::unique_ptr<BatchReader> owned_reader = std::move(batch_reader).value();
        auto result = ReadResultCollector::CollectResult(std::move(owned_reader));
        CHECK_HOOK_STATUS(result.status(), i);
        auto result_array = result.value();
        ASSERT_TRUE(result_array);
        ASSERT_TRUE(result_array->Equals(*expected_array));
        run_complete = true;
        break;
    }
    ASSERT_TRUE(run_complete);
}
}  // namespace paimon::test
