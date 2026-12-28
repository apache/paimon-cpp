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

#include "paimon/common/file_index/bitmap/apply_bitmap_index_batch_reader.h"

#include <cstdint>
#include <cstdlib>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "arrow/api.h"
#include "arrow/array/array_nested.h"
#include "arrow/ipc/json_simple.h"
#include "fmt/format.h"
#include "fmt/ranges.h"
#include "gtest/gtest.h"
#include "paimon/common/reader/prefetch_file_batch_reader_impl.h"
#include "paimon/common/utils/arrow/mem_utils.h"
#include "paimon/common/utils/date_time_utils.h"
#include "paimon/common/utils/read_ahead_cache.h"
#include "paimon/executor.h"
#include "paimon/memory/memory_pool.h"
#include "paimon/testing/mock/mock_file_batch_reader.h"
#include "paimon/testing/mock/mock_file_system.h"
#include "paimon/testing/mock/mock_format_reader_builder.h"
#include "paimon/testing/utils/read_result_collector.h"
#include "paimon/testing/utils/testharness.h"

namespace arrow {
class Array;
}  // namespace arrow
namespace paimon {
class FileSystem;
}  // namespace paimon

namespace paimon::test {
namespace {

class MappedFileBatchReader : public MockFileBatchReader {
 public:
    MappedFileBatchReader(const std::shared_ptr<arrow::Array>& data, std::vector<uint64_t> row_ids,
                          int32_t batch_size)
        : MockFileBatchReader(data, data->type(), batch_size), row_ids_(std::move(row_ids)) {
        EnableRandomizeBatchSize(false);
    }

    Result<uint64_t> GetPreviousBatchFileRowId(uint64_t batch_row_id) const override {
        PAIMON_ASSIGN_OR_RAISE(uint64_t row_id,
                               MockFileBatchReader::GetPreviousBatchFileRowId(batch_row_id));
        ++row_id_lookups;
        return row_ids_.at(row_id);
    }

    mutable int32_t row_id_lookups = 0;

 private:
    std::vector<uint64_t> row_ids_;
};

}  // namespace

class ApplyBitmapIndexBatchReaderTest : public ::testing::Test,
                                        public ::testing::WithParamInterface<bool> {
 public:
    void SetUp() override {
        int_type_ = arrow::int32();
        target_type_ = arrow::struct_({arrow::field("f1", int_type_)});

        pool_ = GetDefaultPool();
        fs_ = std::make_shared<MockFileSystem>();
        ASSERT_OK_AND_ASSIGN(executor_, CreateDefaultExecutor(/*thread_count=*/2));
    }
    void TearDown() override {}

    void CheckResult(std::unique_ptr<BatchReader> apply_bitmap_batch_reader,
                     const std::shared_ptr<arrow::ChunkedArray>& expected_chunk_array) {
        ASSERT_OK_AND_ASSIGN(
            std::shared_ptr<arrow::ChunkedArray> result_chunk_array,
            ReadResultCollector::CollectResult(std::move(apply_bitmap_batch_reader)));
        if (expected_chunk_array) {
            ASSERT_TRUE(result_chunk_array);
            ASSERT_EQ(expected_chunk_array->length(), result_chunk_array->length());
            ASSERT_TRUE(expected_chunk_array->Equals(result_chunk_array));
        } else {
            ASSERT_FALSE(result_chunk_array);
        }
    }

    void CheckResult(const std::string& data_str, const std::vector<int32_t>& bitmap_data,
                     const std::string& expected_str, int32_t specified_batch_size = -1) {
        auto f1 = arrow::ipc::internal::json::ArrayFromJSON(int_type_, data_str).ValueOrDie();
        std::shared_ptr<arrow::Array> data =
            arrow::StructArray::Make({f1}, target_type_->fields()).ValueOrDie();

        std::vector<int32_t> batch_sizes = {1, 2, 4, 10};
        if (specified_batch_size != -1) {
            batch_sizes = {specified_batch_size};
        }
        int32_t prefetch_batch_count = 3;
        for (int32_t batch_size : batch_sizes) {
            auto bitmap_index = RoaringBitmap32::From(bitmap_data);
            std::unique_ptr<FileBatchReader> file_batch_reader;
            bool enable_prefetch = GetParam();
            if (enable_prefetch) {
                MockFormatReaderBuilder reader_builder(data, target_type_, batch_size);
                ASSERT_OK_AND_ASSIGN(
                    file_batch_reader,
                    PrefetchFileBatchReaderImpl::Create(
                        /*data_file_path=*/"DUMMY", /*data_file_size=*/0, &reader_builder, fs_,
                        prefetch_batch_count, batch_size, prefetch_batch_count * 2,
                        /*enable_adaptive_prefetch_strategy=*/false, executor_,
                        /*initialize_read_ranges=*/true,
                        /*read_ahead_cache_enabled=*/true, CacheConfig(),
                        /*enable_io_metrics=*/false, WarmupLevel::DECODED, pool_,
                        GetArrowPool(pool_)));
            } else {
                file_batch_reader =
                    std::make_unique<MockFileBatchReader>(data, target_type_, batch_size);
            }
            auto apply_bitmap_batch_reader = std::make_unique<ApplyBitmapIndexBatchReader>(
                std::move(file_batch_reader), std::move(bitmap_index));
            if (expected_str.empty()) {
                CheckResult(std::move(apply_bitmap_batch_reader), nullptr);
            } else {
                auto expected =
                    arrow::ipc::internal::json::ArrayFromJSON(int_type_, expected_str).ValueOrDie();
                std::shared_ptr<arrow::Array> expect_array =
                    arrow::StructArray::Make({expected}, target_type_->fields()).ValueOrDie();
                auto expected_chunk_array = std::make_shared<arrow::ChunkedArray>(expect_array);
                CheckResult(std::move(apply_bitmap_batch_reader), expected_chunk_array);
            }
        }
    }

 private:
    std::shared_ptr<arrow::DataType> int_type_;
    std::shared_ptr<arrow::DataType> target_type_;
    std::shared_ptr<MemoryPool> pool_;
    std::shared_ptr<FileSystem> fs_;
    std::shared_ptr<Executor> executor_;
};

TEST_P(ApplyBitmapIndexBatchReaderTest, TestSimple) {
    std::string data_str = "[10, 11, 12, 13]";
    {
        std::vector<int32_t> bitmap_data = {0, 3};
        CheckResult(data_str, bitmap_data, "[10, 13]");
    }
    {
        std::vector<int32_t> bitmap_data = {1, 2};
        CheckResult(data_str, bitmap_data, "[11, 12]");
    }
    {
        std::vector<int32_t> bitmap_data = {};
        // empty result
        CheckResult(data_str, bitmap_data, "");
    }
    {
        std::vector<int32_t> bitmap_data = {0, 1, 2, 3};
        CheckResult(data_str, bitmap_data, "[10, 11, 12, 13]");
    }
}

TEST_P(ApplyBitmapIndexBatchReaderTest, TestSimple2) {
    std::string data_str = "[10, 11, 12, 13, 14, 15, 16]";
    {
        std::vector<int32_t> bitmap_data = {0, 3, 5, 6};
        CheckResult(data_str, bitmap_data, "[10, 13, 15, 16]");
    }
    {
        std::vector<int32_t> bitmap_data = {0, 3, 4, 5};
        CheckResult(data_str, bitmap_data, "[10, 13, 14, 15]");
    }
    {
        std::vector<int32_t> bitmap_data = {4, 5};
        CheckResult(data_str, bitmap_data, "[14, 15]");
    }

    {
        std::vector<int32_t> bitmap_data = {0, 1, 2, 3, 4, 5, 6};
        CheckResult(data_str, bitmap_data, "[10, 11, 12, 13, 14, 15, 16]");
    }
    {
        std::vector<int32_t> bitmap_data = {};
        const std::vector<std::pair<std::string, int64_t>> expected = {};
        CheckResult(data_str, bitmap_data, "");
    }
}

TEST_P(ApplyBitmapIndexBatchReaderTest, TestBulkData) {
    std::vector<int32_t> data;
    data.reserve(10000);
    for (int32_t i = 0; i < 10000; i++) {
        data.push_back(i);
    }
    std::vector<int32_t> bitmap_data;
    int64_t seed = DateTimeUtils::GetCurrentUTCTimeUs();
    std::srand(seed);
    for (int32_t i = 0; i < 10000; i++) {
        if (std::rand() % 3 == 0) {
            bitmap_data.push_back(i);
        }
    }
    std::string data_str = fmt::format("[{}]", fmt::join(data, ","));
    std::string result_str = fmt::format("[{}]", fmt::join(bitmap_data, ","));
    CheckResult(data_str, bitmap_data, result_str, /*specified_batch_size=*/1024);
}

TEST(ApplyBitmapIndexBatchReaderWarmupTest, WarmupForwardsToInnerReader) {
    auto target_type = arrow::struct_({arrow::field("f1", arrow::int32())});
    auto mock_reader =
        std::make_unique<MockFileBatchReader>(/*data=*/nullptr, target_type, /*batch_size=*/1);
    auto* inner_reader = mock_reader.get();
    ApplyBitmapIndexBatchReader reader(std::move(mock_reader),
                                       RoaringBitmap32::From(/*values=*/{0}));

    ASSERT_EQ(0, inner_reader->GetWarmupCount());
    reader.Warmup();
    ASSERT_EQ(1, inner_reader->GetWarmupCount());
}

TEST(ApplyBitmapIndexBatchReaderMetadataTest, ForwardsFileMetadata) {
    auto type = arrow::struct_({arrow::field("f1", arrow::int32())});
    auto data =
        arrow::ipc::internal::json::ArrayFromJSON(type, "[[10], [11], [12], [13]]").ValueOrDie();
    ApplyBitmapIndexBatchReader reader(
        std::make_unique<MockFileBatchReader>(data, type, /*batch_size=*/2),
        RoaringBitmap32::From({1, 3}));

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<ArrowSchema> c_schema, reader.GetFileSchema());
    auto schema_result = arrow::ImportSchema(c_schema.get());
    ASSERT_TRUE(schema_result.ok()) << schema_result.status().ToString();
    auto schema = schema_result.ValueOrDie();
    ASSERT_TRUE(schema->Equals(*arrow::schema(type->fields())));
    ASSERT_OK_AND_ASSIGN(uint64_t row_count, reader.GetNumberOfRows());
    ASSERT_EQ(row_count, 4);
    ASSERT_FALSE(reader.SupportPreciseBitmapSelection());
}

TEST(ApplyBitmapIndexBatchReaderBoundaryTest, FiltersAtBitmapRowIdLimit) {
    auto type = arrow::struct_({arrow::field("f1", arrow::int32())});
    auto data =
        arrow::ipc::internal::json::ArrayFromJSON(type, "[[10], [11], [12], [13]]").ValueOrDie();
    const uint64_t max_row_id = RoaringBitmap32::MAX_VALUE;
    for (uint64_t offset : {max_row_id - 1, max_row_id + 1}) {
        SCOPED_TRACE(offset);
        std::vector<uint64_t> row_ids = {offset, offset + 1, offset + 2, offset + 3};
        auto reader = std::make_unique<ApplyBitmapIndexBatchReader>(
            std::make_unique<MappedFileBatchReader>(data, std::move(row_ids), /*batch_size=*/2),
            RoaringBitmap32::From({RoaringBitmap32::MAX_VALUE - 1, RoaringBitmap32::MAX_VALUE}));
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::ChunkedArray> result,
                             ReadResultCollector::CollectResult(std::move(reader)));
        if (offset > max_row_id) {
            ASSERT_FALSE(result);
        } else {
            ASSERT_TRUE(result);
            ASSERT_TRUE(result->Equals(arrow::ChunkedArray(data->Slice(0, 2))))
                << result->ToString();
        }
    }
}

TEST(ApplyBitmapIndexBatchReaderBoundaryTest, ChecksFullCoverageOfPhysicalRowIds) {
    auto type = arrow::struct_({arrow::field("f1", arrow::int32())});
    auto data =
        arrow::ipc::internal::json::ArrayFromJSON(type, "[[10], [11], [12], [13]]").ValueOrDie();
    auto check = [&](const std::vector<uint64_t>& physical_ids, RoaringBitmap32 selection,
                     const std::vector<int32_t>& expected,
                     std::optional<int32_t> max_lookups = std::nullopt) {
        auto mapped_reader =
            std::make_unique<MappedFileBatchReader>(data, physical_ids, /*batch_size=*/4);
        auto* mapped = mapped_reader.get();
        ApplyBitmapIndexBatchReader reader(std::move(mapped_reader), std::move(selection));
        ASSERT_OK_AND_ASSIGN(auto batch, reader.NextBatchWithBitmap());
        ASSERT_FALSE(BatchReader::IsEofBatch(batch));
        ASSERT_EQ(RoaringBitmap32::From(expected), batch.second);
        if (max_lookups) {
            ASSERT_LE(mapped->row_id_lookups, *max_lookups);
        }
        ReaderUtils::ReleaseReadBatch(std::move(batch.first));
    };

    RoaringBitmap32 full;
    full.AddRange(10, 17);
    check({10, 11, 12, 13}, full, {0, 1, 2, 3}, 2);
    check({10, 12, 14, 16}, full, {0, 1, 2, 3}, 2);
    // Both endpoints and the first four positions are selected, but row 14 is missing.
    check({10, 12, 14, 16}, RoaringBitmap32::From({10, 11, 12, 13, 16}), {0, 1, 3});
    check({10, 12, 14, 16}, RoaringBitmap32::From({10, 16}), {0, 3}, 4);
    check({10, 11, 12, std::numeric_limits<uint64_t>::max()}, full, {0, 1, 2});
}

INSTANTIATE_TEST_SUITE_P(EnablePrefetch, ApplyBitmapIndexBatchReaderTest,
                         ::testing::Values(false, true));

}  // namespace paimon::test
