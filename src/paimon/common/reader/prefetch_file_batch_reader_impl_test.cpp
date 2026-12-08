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
#include "paimon/common/reader/prefetch_file_batch_reader_impl.h"

#include <atomic>
#include <limits>
#include <random>
#include <set>

#include "arrow/compute/api.h"
#include "arrow/ipc/api.h"
#include "gtest/gtest.h"
#include "paimon/common/reader/delegating_prefetch_reader.h"
#include "paimon/common/utils/arrow/mem_utils.h"
#include "paimon/common/utils/checked_cast.h"
#include "paimon/common/utils/path_util.h"
#include "paimon/common/utils/read_ahead_cache.h"
#include "paimon/executor.h"
#include "paimon/format/file_format.h"
#include "paimon/format/file_format_factory.h"
#include "paimon/format/format_writer.h"
#include "paimon/fs/file_system_factory.h"
#include "paimon/fs/local/local_file_system.h"
#include "paimon/metrics.h"
#include "paimon/predicate/predicate_builder.h"
#include "paimon/testing/mock/mock_file_batch_reader.h"
#include "paimon/testing/mock/mock_file_system.h"
#include "paimon/testing/mock/mock_format_reader_builder.h"
#include "paimon/testing/utils/blocking_file_system.h"
#include "paimon/testing/utils/read_result_collector.h"
#include "paimon/testing/utils/testharness.h"

namespace paimon::test {

TEST(PrefetchFileBatchReaderTest, DefaultPreBufferRangeIsEmpty) {
    MockFileBatchReader reader(nullptr, arrow::struct_({}), 1);
    ASSERT_OK_AND_ASSIGN(auto ranges, reader.PrefetchFileBatchReader::PreBufferRange());
    ASSERT_TRUE(ranges.empty());
}

class ControlledMockFileBatchReader : public MockFileBatchReader {
 public:
    ControlledMockFileBatchReader(const std::shared_ptr<arrow::Array>& data,
                                  const std::shared_ptr<arrow::DataType>& file_schema,
                                  int32_t read_batch_size,
                                  std::vector<std::pair<uint64_t, uint64_t>> read_ranges,
                                  bool need_prefetch, Status set_read_ranges_status = Status::OK())
        : MockFileBatchReader(data, file_schema, read_batch_size),
          read_ranges_(std::move(read_ranges)),
          need_prefetch_(need_prefetch),
          set_read_ranges_status_(std::move(set_read_ranges_status)) {}

    Result<std::vector<std::pair<uint64_t, uint64_t>>> GenReadRanges(
        bool* need_prefetch) const override {
        *need_prefetch = need_prefetch_;
        return read_ranges_;
    }

    Status SetReadRanges(const std::vector<std::pair<uint64_t, uint64_t>>& read_ranges) override {
        if (!set_read_ranges_status_.ok()) {
            return set_read_ranges_status_;
        }
        return MockFileBatchReader::SetReadRanges(read_ranges);
    }

 private:
    std::vector<std::pair<uint64_t, uint64_t>> read_ranges_;
    bool need_prefetch_ = true;
    Status set_read_ranges_status_;
};

class ControlledMockFormatReaderBuilder : public ReaderBuilder {
 public:
    ControlledMockFormatReaderBuilder(const std::shared_ptr<arrow::Array>& data,
                                      const std::shared_ptr<arrow::DataType>& schema,
                                      int32_t read_batch_size,
                                      std::vector<std::pair<uint64_t, uint64_t>> read_ranges,
                                      bool need_prefetch,
                                      std::vector<Status> set_read_ranges_statuses)
        : data_(data),
          schema_(schema),
          read_batch_size_(read_batch_size),
          read_ranges_(std::move(read_ranges)),
          need_prefetch_(need_prefetch),
          set_read_ranges_statuses_(std::move(set_read_ranges_statuses)) {}

    ReaderBuilder* WithMemoryPool(const std::shared_ptr<MemoryPool>& pool) override {
        return this;
    }

    Result<std::unique_ptr<FileBatchReader>> Build(
        const std::shared_ptr<InputStream>& path) const override {
        size_t index = build_count_.fetch_add(1);
        Status set_read_ranges_status = index < set_read_ranges_statuses_.size()
                                            ? set_read_ranges_statuses_[index]
                                            : Status::OK();
        return std::make_unique<ControlledMockFileBatchReader>(
            data_, schema_, read_batch_size_, read_ranges_, need_prefetch_, set_read_ranges_status);
    }

 private:
    std::shared_ptr<arrow::Array> data_;
    std::shared_ptr<arrow::DataType> schema_;
    int32_t read_batch_size_ = 0;
    std::vector<std::pair<uint64_t, uint64_t>> read_ranges_;
    bool need_prefetch_ = true;
    std::vector<Status> set_read_ranges_statuses_;
    mutable std::atomic<size_t> build_count_{0};
};

class FailingInputStream : public MockInputStream {
 public:
    Result<int64_t> Read(char* buffer, int64_t size, int64_t offset) override {
        return Status::IOError("injected synchronous read failure");
    }
};

class FailingFileSystem : public MockFileSystem {
 public:
    Result<std::unique_ptr<InputStream>> Open(const std::string& path) const override {
        return std::make_unique<FailingInputStream>();
    }
};

class IoReadingMockFileBatchReader : public MockFileBatchReader {
 public:
    IoReadingMockFileBatchReader(const std::shared_ptr<arrow::Array>& data,
                                 const std::shared_ptr<arrow::DataType>& schema,
                                 int32_t read_batch_size,
                                 const std::shared_ptr<InputStream>& input_stream)
        : MockFileBatchReader(data, schema, read_batch_size), input_stream_(input_stream) {}

    Result<ReadBatchWithBitmap> NextBatchWithBitmap() override {
        char value = 0;
        PAIMON_ASSIGN_OR_RAISE(int64_t read_size, input_stream_->Read(&value, 1, 0));
        (void)read_size;
        return MockFileBatchReader::NextBatchWithBitmap();
    }

 private:
    std::shared_ptr<InputStream> input_stream_;
};

class StreamCapturingMockReaderBuilder : public MockFormatReaderBuilder {
 public:
    using MockFormatReaderBuilder::MockFormatReaderBuilder;

    Result<std::unique_ptr<FileBatchReader>> Build(
        const std::shared_ptr<InputStream>& input_stream) const override {
        std::lock_guard<std::mutex> lock(mutex_);
        input_streams_.push_back(input_stream);
        return MockFormatReaderBuilder::Build(input_stream);
    }

    mutable std::mutex mutex_;
    mutable std::vector<std::shared_ptr<InputStream>> input_streams_;
};

class IoReadingMockFormatReaderBuilder : public ReaderBuilder {
 public:
    IoReadingMockFormatReaderBuilder(const std::shared_ptr<arrow::Array>& data,
                                     const std::shared_ptr<arrow::DataType>& schema,
                                     int32_t read_batch_size)
        : data_(data), schema_(schema), read_batch_size_(read_batch_size) {}

    ReaderBuilder* WithMemoryPool(const std::shared_ptr<MemoryPool>& pool) override {
        return this;
    }

    Result<std::unique_ptr<FileBatchReader>> Build(
        const std::shared_ptr<InputStream>& input_stream) const override {
        return std::make_unique<IoReadingMockFileBatchReader>(data_, schema_, read_batch_size_,
                                                              input_stream);
    }

 private:
    std::shared_ptr<arrow::Array> data_;
    std::shared_ptr<arrow::DataType> schema_;
    int32_t read_batch_size_ = 0;
};

struct TestParam {
    std::string file_format;
    bool read_ahead_cache_enabled;
};

class PrefetchFileBatchReaderImplTest : public ::testing::Test,
                                        public ::testing::WithParamInterface<TestParam> {
 public:
    void SetUp() override {
        pool_ = GetDefaultPool();
        fields_ = {arrow::field("f0", arrow::utf8()), arrow::field("f1", arrow::int64()),
                   arrow::field("f2", arrow::boolean())};
        data_type_ = arrow::struct_(fields_);
        mock_fs_ = std::make_shared<MockFileSystem>();
        local_fs_ = std::make_shared<LocalFileSystem>();
        ASSERT_OK_AND_ASSIGN(executor_, CreateDefaultExecutor(/*thread_count=*/2));
        dir_ = ::paimon::test::UniqueTestDirectory::Create();
        ASSERT_TRUE(dir_);
    }
    void TearDown() override {}

    std::shared_ptr<arrow::Array> PrepareArray(int32_t length, int32_t offset = 0) {
        arrow::StructBuilder struct_builder(
            data_type_, arrow::default_memory_pool(),
            {std::make_shared<arrow::StringBuilder>(), std::make_shared<arrow::Int64Builder>(),
             std::make_shared<arrow::BooleanBuilder>()});
        auto string_builder = checked_cast<arrow::StringBuilder*>(struct_builder.field_builder(0));
        auto big_int_builder = checked_cast<arrow::Int64Builder*>(struct_builder.field_builder(1));
        auto bool_builder = checked_cast<arrow::BooleanBuilder*>(struct_builder.field_builder(2));
        for (int32_t i = 0 + offset; i < length + offset; ++i) {
            EXPECT_TRUE(struct_builder.Append().ok());
            EXPECT_TRUE(string_builder->Append("str_" + std::to_string(i)).ok());
            EXPECT_TRUE(big_int_builder->Append(i).ok());
            EXPECT_TRUE(bool_builder->Append(static_cast<bool>(i % 2)).ok());
        }
        std::shared_ptr<arrow::Array> array;
        EXPECT_TRUE(struct_builder.Finish(&array).ok());
        return array;
    }

    /// Like PrepareArray(), with random values that compress poorly, for files larger than what a
    /// reader reads of their end when it opens them.
    std::shared_ptr<arrow::Array> PrepareRandomArray(int32_t length) {
        arrow::StructBuilder struct_builder(
            data_type_, arrow::default_memory_pool(),
            {std::make_shared<arrow::StringBuilder>(), std::make_shared<arrow::Int64Builder>(),
             std::make_shared<arrow::BooleanBuilder>()});
        auto string_builder = checked_cast<arrow::StringBuilder*>(struct_builder.field_builder(0));
        auto big_int_builder = checked_cast<arrow::Int64Builder*>(struct_builder.field_builder(1));
        auto bool_builder = checked_cast<arrow::BooleanBuilder*>(struct_builder.field_builder(2));
        static constexpr char kAlphabet[] =
            "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
        std::mt19937_64 random(42);
        for (int32_t i = 0; i < length; ++i) {
            std::string value(48, ' ');
            for (char& c : value) {
                c = kAlphabet[random() % 64];
            }
            EXPECT_TRUE(struct_builder.Append().ok());
            EXPECT_TRUE(string_builder->Append(value).ok());
            EXPECT_TRUE(big_int_builder->Append(static_cast<int64_t>(random())).ok());
            EXPECT_TRUE(bool_builder->Append(random() % 2 == 0).ok());
        }
        std::shared_ptr<arrow::Array> array;
        EXPECT_TRUE(struct_builder.Finish(&array).ok());
        return array;
    }

    void PrepareTestData(const std::string& file_format_str,
                         const std::shared_ptr<arrow::Array>& array, int32_t stripe_row_count,
                         int32_t row_index_stride) const {
        // for simple case, assume that array.length() %  row_index_stride == 0
        ASSERT_EQ(array->length() % row_index_stride, 0);
        arrow::Schema schema(array->type()->fields());
        ::ArrowSchema c_schema;
        ASSERT_TRUE(arrow::ExportSchema(schema, &c_schema).ok());
        ASSERT_OK_AND_ASSIGN(
            std::unique_ptr<FileFormat> file_format,
            FileFormatFactory::Get(
                file_format_str,
                {{"parquet.write.max-row-group-length", std::to_string(row_index_stride)},
                 {"orc.row.index.stride", std::to_string(row_index_stride)},
                 {"nimble.write.stripe-max-rows", std::to_string(row_index_stride)}}));

        ASSERT_OK_AND_ASSIGN(auto writer_builder,
                             file_format->CreateWriterBuilder(&c_schema, 1024));
        ASSERT_OK_AND_ASSIGN(
            std::shared_ptr<OutputStream> out,
            local_fs_->Create(PathUtil::JoinPath(dir_->Str(), "file." + file_format_str),
                              /*overwrite=*/false));
        ASSERT_OK_AND_ASSIGN(auto writer, writer_builder->Build(out, "zstd"));

        int32_t write_batch_count = array->length() / row_index_stride;
        for (int32_t i = 0; i < write_batch_count; i++) {
            auto slice = array->Slice(i * row_index_stride, row_index_stride);
            auto copied_array = arrow::Concatenate({slice}).ValueOr(nullptr);
            ASSERT_TRUE(copied_array);
            ::ArrowArray c_array;
            ASSERT_TRUE(arrow::ExportArray(*copied_array, &c_array).ok());
            ASSERT_OK(writer->AddBatch(&c_array));
        }
        ASSERT_OK(writer->Flush());
        ASSERT_OK(writer->Finish());
        ASSERT_OK(out->Flush());
        ASSERT_OK(out->Close());
    }

    std::unique_ptr<PrefetchFileBatchReaderImpl> PreparePrefetchReader(
        const std::string& file_format_str, const arrow::Schema* read_schema,
        const std::shared_ptr<Predicate>& predicate,
        const std::optional<RoaringBitmap32>& selection_bitmap, int32_t batch_size,
        int32_t prefetch_max_parallel_num, bool read_ahead_cache_enabled,
        WarmupLevel warmup_level) const {
        EXPECT_OK_AND_ASSIGN(std::unique_ptr<FileFormat> file_format,
                             FileFormatFactory::Get(file_format_str, {}));
        EXPECT_OK_AND_ASSIGN(auto reader_builder, file_format->CreateReaderBuilder(batch_size));
        EXPECT_OK_AND_ASSIGN(std::shared_ptr<Executor> executor,
                             CreateDefaultExecutor(prefetch_max_parallel_num - 1));
        const std::string data_file_path =
            PathUtil::JoinPath(dir_->Str(), "file." + file_format->Identifier());
        EXPECT_OK_AND_ASSIGN(auto data_file_status, local_fs_->GetFileStatus(data_file_path));
        EXPECT_OK_AND_ASSIGN(
            std::unique_ptr<PrefetchFileBatchReaderImpl> reader,
            PrefetchFileBatchReaderImpl::Create(
                data_file_path, data_file_status.GetLen(), reader_builder.get(), local_fs_,
                prefetch_max_parallel_num, batch_size, prefetch_max_parallel_num * 2,
                /*enable_adaptive_prefetch_strategy=*/false, executor,
                /*initialize_read_ranges=*/false, read_ahead_cache_enabled, CacheConfig(),
                /*enable_io_metrics=*/true, warmup_level, pool_, GetArrowPool(pool_)));
        std::unique_ptr<ArrowSchema> c_schema = std::make_unique<ArrowSchema>();
        auto arrow_status = arrow::ExportSchema(*read_schema, c_schema.get());
        EXPECT_TRUE(arrow_status.ok());
        EXPECT_OK(reader->SetReadSchema(c_schema.get(), predicate, selection_bitmap));
        return reader;
    }

    bool HasValue(const std::vector<
                  std::unique_ptr<ThreadsafeQueue<PrefetchFileBatchReaderImpl::PrefetchBatch>>>&
                      prefetch_queues) {
        for (const auto& queue : prefetch_queues) {
            if (!queue->empty()) {
                return true;
            }
        }
        return false;
    }

    bool CheckEqual(const std::shared_ptr<arrow::ChunkedArray>& lhs,
                    const std::shared_ptr<arrow::ChunkedArray>& rhs) {
        std::string lhs_str, rhs_str;
        auto print_option = arrow::PrettyPrintOptions::Defaults();
        print_option.window = 1000;
        print_option.container_window = 1000;
        EXPECT_TRUE(arrow::PrettyPrint(*lhs, print_option, &lhs_str).ok());
        EXPECT_TRUE(arrow::PrettyPrint(*rhs, print_option, &rhs_str).ok());
        bool is_equal = lhs->Equals(rhs);
        if (!is_equal) {
            std::cout << "lhs array: " << lhs_str << ", rhs array: " << rhs_str;
        }
        return is_equal;
    }

 private:
    std::shared_ptr<MemoryPool> pool_;
    arrow::FieldVector fields_;
    std::shared_ptr<arrow::DataType> data_type_;
    std::shared_ptr<FileSystem> mock_fs_;
    std::shared_ptr<FileSystem> local_fs_;
    std::unique_ptr<paimon::test::UniqueTestDirectory> dir_;
    std::shared_ptr<Executor> executor_;
};

static Result<std::pair<std::shared_ptr<arrow::ChunkedArray>, std::vector<uint64_t>>>
CollectResultAndRowIds(FileBatchReader* reader) {
    arrow::ArrayVector result_array_vector;
    std::vector<uint64_t> row_ids;
    while (true) {
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::ChunkedArray> batch,
                               paimon::test::ReadResultCollector::CollectResultOneBatch(reader));
        if (batch == nullptr) {
            break;
        }
        PAIMON_ASSIGN_OR_RAISE(uint64_t file_row_id,
                               reader->GetPreviousBatchFileRowId(batch->chunk(0)->length() - 1));
        row_ids.push_back(file_row_id);
        result_array_vector.push_back(batch->chunk(0));
    }
    if (result_array_vector.empty()) {
        return std::make_pair(std::shared_ptr<arrow::ChunkedArray>(), row_ids);
    }
    auto result_array = std::make_shared<arrow::ChunkedArray>(result_array_vector);
    return std::make_pair(result_array, row_ids);
}

/// Whether Warmup() started the background decode loop.
///
/// The levels differ only in what Warmup() itself starts, and metrics cannot show that: the first
/// NextBatch starts the same loop lazily, so once a read is under way every level reports produced
/// batches, while right after Warmup() a DECODED warmup may not have finished its first batch yet.
/// Whether the thread exists is settled the moment Warmup() returns, so it separates the levels
/// without racing the background work.
bool DecodeThreadStarted(const PrefetchFileBatchReaderImpl* reader) {
    return reader->background_thread_ != nullptr;
}

std::vector<TestParam> PrepareTestParam() {
    std::vector<TestParam> values = {TestParam{"parquet", /*read_ahead_cache_enabled=*/true},
                                     TestParam{"parquet", /*read_ahead_cache_enabled=*/false}};
#ifdef PAIMON_ENABLE_ORC
    values.emplace_back(TestParam{"orc", /*read_ahead_cache_enabled=*/true});
    values.emplace_back(TestParam{"orc", /*read_ahead_cache_enabled=*/false});
#endif
#ifdef PAIMON_ENABLE_NIMBLE
    values.emplace_back(TestParam{"nimble", /*read_ahead_cache_enabled=*/true});
    values.emplace_back(TestParam{"nimble", /*read_ahead_cache_enabled=*/false});
#endif
    return values;
}

INSTANTIATE_TEST_SUITE_P(TestParam, PrefetchFileBatchReaderImplTest,
                         ::testing::ValuesIn(PrepareTestParam()));

TEST_F(PrefetchFileBatchReaderImplTest, TestSimple) {
    auto data_array = PrepareArray(101);
    int32_t batch_size = 10;
    for (auto prefetch_max_parallel_num : {1, 2, 3, 5, 8, 10}) {
        MockFormatReaderBuilder reader_builder(data_array, data_type_, batch_size);
        ASSERT_OK_AND_ASSIGN(
            auto reader,
            PrefetchFileBatchReaderImpl::Create(
                /*data_file_path=*/"", /*data_file_size=*/0, &reader_builder, mock_fs_,
                prefetch_max_parallel_num, batch_size, prefetch_max_parallel_num * 2,
                /*enable_adaptive_prefetch_strategy=*/false, executor_,
                /*initialize_read_ranges=*/true, /*read_ahead_cache_enabled=*/true, CacheConfig(),
                /*enable_io_metrics=*/false, WarmupLevel::DECODED, pool_, GetArrowPool(pool_)));
        if (prefetch_max_parallel_num == 1) {
            ASSERT_NOK(
                reader->GetReaderMetrics()->GetCounter(PrefetchIoMetrics::READ_LATENCY_COUNT));
        }
        ASSERT_NOK(reader->GetPreviousBatchFileRowId(0));
        ASSERT_OK_AND_ASSIGN(auto array_and_row_ids, CollectResultAndRowIds(reader.get()));

        auto expected_array = std::make_shared<arrow::ChunkedArray>(data_array);
        ASSERT_TRUE(array_and_row_ids.first->Equals(expected_array));
        auto row_ids = array_and_row_ids.second;
        ASSERT_EQ(row_ids[row_ids.size() - 1], 100);
    }
}

TEST_F(PrefetchFileBatchReaderImplTest, TestReadWithLimits) {
    auto data_array = PrepareArray(101);
    int32_t batch_size = 10;
    int32_t prefetch_max_parallel_num = 12;

    MockFormatReaderBuilder reader_builder(data_array, data_type_, batch_size);
    ASSERT_OK_AND_ASSIGN(
        auto reader,
        PrefetchFileBatchReaderImpl::Create(
            /*data_file_path=*/"", /*data_file_size=*/0, &reader_builder, mock_fs_,
            prefetch_max_parallel_num, batch_size, prefetch_max_parallel_num * 2,
            /*enable_adaptive_prefetch_strategy=*/false, executor_,
            /*initialize_read_ranges=*/true, /*read_ahead_cache_enabled=*/true, CacheConfig(),
            /*enable_io_metrics=*/true, WarmupLevel::DECODED, pool_, GetArrowPool(pool_)));
    // simulate read limits, only read 8 batches
    for (int32_t i = 0; i < 8; i++) {
        ASSERT_OK_AND_ASSIGN(BatchReader::ReadBatchWithBitmap batch_with_bitmap,
                             reader->NextBatchWithBitmap());
        auto& [batch, bitmap] = batch_with_bitmap;
        ASSERT_EQ(batch.first->length, bitmap.Cardinality());
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::Array> array,
                             ReadResultCollector::GetArray(std::move(batch)));
        ASSERT_TRUE(array);
    }
    reader->Close();
    // test metrics
    auto read_metrics = reader->GetReaderMetrics();
    ASSERT_TRUE(read_metrics);
    ASSERT_OK_AND_ASSIGN(double prefetch_enabled, read_metrics->GetGauge(PrefetchMetrics::ENABLED));
    ASSERT_OK_AND_ASSIGN(uint64_t produced_batches,
                         read_metrics->GetCounter(PrefetchMetrics::PRODUCED_BATCHES));
    ASSERT_OK_AND_ASSIGN(uint64_t consumed_batches,
                         read_metrics->GetCounter(PrefetchMetrics::CONSUMED_BATCHES));
    ASSERT_OK_AND_ASSIGN(uint64_t read_ranges,
                         read_metrics->GetCounter(PrefetchMetrics::READ_RANGES_TOTAL));
    ASSERT_EQ(prefetch_enabled, 1.0);
    ASSERT_GT(produced_batches, 0);
    ASSERT_EQ(consumed_batches, 8);
    ASSERT_GT(read_ranges, 0);
    ASSERT_OK(read_metrics->GetGauge(PrefetchMetrics::QUEUE_DEPTH));
    ASSERT_OK_AND_ASSIGN(uint64_t async_completed,
                         read_metrics->GetCounter(PrefetchIoMetrics::ASYNC_COMPLETED));
    ASSERT_OK_AND_ASSIGN(uint64_t async_failed,
                         read_metrics->GetCounter(PrefetchIoMetrics::ASYNC_FAILED));
    ASSERT_OK_AND_ASSIGN(uint64_t async_latency_count,
                         read_metrics->GetCounter(PrefetchIoMetrics::ASYNC_LATENCY_COUNT));
    ASSERT_EQ(async_latency_count, async_completed + async_failed);

    std::shared_ptr<Metrics> second_metrics = reader->GetReaderMetrics();
    ASSERT_OK_AND_ASSIGN(uint64_t second_consumed_batches,
                         second_metrics->GetCounter(PrefetchMetrics::CONSUMED_BATCHES));
    ASSERT_EQ(second_consumed_batches, consumed_batches);
}

TEST_F(PrefetchFileBatchReaderImplTest, TestReadWithoutInitializeReadRanges) {
    auto data_array = PrepareArray(101);
    int32_t batch_size = 10;
    int32_t prefetch_max_parallel_num = 12;

    MockFormatReaderBuilder reader_builder(data_array, data_type_, batch_size);
    ASSERT_OK_AND_ASSIGN(
        auto reader,
        PrefetchFileBatchReaderImpl::Create(
            /*data_file_path=*/"", /*data_file_size=*/0, &reader_builder, mock_fs_,
            prefetch_max_parallel_num, batch_size, prefetch_max_parallel_num * 2,
            /*enable_adaptive_prefetch_strategy=*/false, executor_,
            /*initialize_read_ranges=*/false, /*read_ahead_cache_enabled=*/true, CacheConfig(),
            /*enable_io_metrics=*/false, WarmupLevel::DECODED, pool_, GetArrowPool(pool_)));
    // simulate read limits, only read 8 batches
    ASSERT_NOK_WITH_MSG(reader->NextBatchWithBitmap(),
                        "prefetch reader read ranges are not initialized");
    reader->Close();
}

TEST_F(PrefetchFileBatchReaderImplTest, TestFailedIoMetrics) {
    auto data_array = PrepareArray(10);
    IoReadingMockFormatReaderBuilder reader_builder(data_array, data_type_, /*read_batch_size=*/10);
    auto failing_fs = std::make_shared<FailingFileSystem>();
    ASSERT_OK_AND_ASSIGN(
        auto reader,
        PrefetchFileBatchReaderImpl::Create(
            /*data_file_path=*/"", /*data_file_size=*/0, &reader_builder, failing_fs,
            /*prefetch_max_parallel_num=*/1, /*batch_size=*/10,
            /*prefetch_batch_count=*/2, /*enable_adaptive_prefetch_strategy=*/false, executor_,
            /*initialize_read_ranges=*/true, /*read_ahead_cache_enabled=*/false, CacheConfig(),
            /*enable_io_metrics=*/true, WarmupLevel::DECODED, pool_, GetArrowPool(pool_)));

    ASSERT_NOK_WITH_MSG(reader->NextBatchWithBitmap(), "injected synchronous read failure");
    std::shared_ptr<Metrics> metrics = reader->GetReaderMetrics();
    ASSERT_OK_AND_ASSIGN(uint64_t read_requests,
                         metrics->GetCounter(PrefetchIoMetrics::READ_REQUESTS));
    ASSERT_OK_AND_ASSIGN(uint64_t failed_requests,
                         metrics->GetCounter(PrefetchIoMetrics::READ_FAILED));
    ASSERT_OK_AND_ASSIGN(uint64_t physical_bytes,
                         metrics->GetCounter(PrefetchIoMetrics::READ_PHYSICAL_BYTES));
    ASSERT_EQ(read_requests, 1);
    ASSERT_EQ(failed_requests, 1);
    ASSERT_EQ(physical_bytes, 0);
    ASSERT_OK_AND_ASSIGN(uint64_t latency_count,
                         metrics->GetCounter(PrefetchIoMetrics::READ_LATENCY_COUNT));
    ASSERT_OK(metrics->GetCounter(PrefetchIoMetrics::READ_LATENCY_SUM_US));
    ASSERT_EQ(latency_count, read_requests);
}

TEST_F(PrefetchFileBatchReaderImplTest, TestSequentialIoMetricsAndPositionForwarding) {
    const std::string path = PathUtil::JoinPath(dir_->Str(), "stream-data");
    ASSERT_OK(local_fs_->WriteFile(path, "abcdef", /*overwrite=*/false));
    StreamCapturingMockReaderBuilder builder(PrepareArray(1), data_type_, 1);
    ASSERT_OK_AND_ASSIGN(
        auto reader,
        PrefetchFileBatchReaderImpl::Create(
            path, 6, &builder, local_fs_, /*prefetch_max_parallel_num=*/1, /*batch_size=*/1,
            /*prefetch_batch_count=*/1, /*enable_adaptive_prefetch_strategy=*/false, executor_,
            /*initialize_read_ranges=*/false, /*read_ahead_cache_enabled=*/false, CacheConfig(),
            /*enable_io_metrics=*/true, WarmupLevel::NONE, pool_, GetArrowPool(pool_)));
    ASSERT_EQ(builder.input_streams_.size(), 1u);
    const auto& stream = builder.input_streams_.front();
    ASSERT_OK(stream->Seek(2, FS_SEEK_SET));
    ASSERT_OK_AND_ASSIGN(int64_t position, stream->GetPos());
    ASSERT_EQ(position, 2);
    char buffer[8] = {};
    ASSERT_OK_AND_ASSIGN(int64_t bytes_read, stream->Read(buffer, 4));
    ASSERT_EQ(bytes_read, 4);
    ASSERT_EQ(std::string(buffer, bytes_read), "cdef");
    ASSERT_OK_AND_ASSIGN(position, stream->GetPos());
    ASSERT_EQ(position, 6);
    ASSERT_OK(stream->Seek(-2, FS_SEEK_END));
    ASSERT_OK_AND_ASSIGN(bytes_read, stream->Read(buffer, 2));
    ASSERT_EQ(std::string(buffer, bytes_read), "ef");
    ASSERT_OK(stream->Seek(0, FS_SEEK_SET));
    ASSERT_NOK(stream->Read(buffer, 8));
    const auto metrics = reader->GetReaderMetrics();
    ASSERT_OK_AND_ASSIGN(uint64_t requests, metrics->GetCounter(PrefetchIoMetrics::READ_REQUESTS));
    ASSERT_EQ(requests, 3);
    ASSERT_OK_AND_ASSIGN(uint64_t requested,
                         metrics->GetCounter(PrefetchIoMetrics::READ_REQUESTED_BYTES));
    ASSERT_EQ(requested, 14);
    ASSERT_OK_AND_ASSIGN(uint64_t physical,
                         metrics->GetCounter(PrefetchIoMetrics::READ_PHYSICAL_BYTES));
    ASSERT_EQ(physical, 6);
    ASSERT_OK_AND_ASSIGN(uint64_t failures, metrics->GetCounter(PrefetchIoMetrics::READ_FAILED));
    ASSERT_EQ(failures, 1);
}

TEST_F(PrefetchFileBatchReaderImplTest, TestMinimumQueueCapacityAndFileSchema) {
    auto data = PrepareArray(10);
    MockFormatReaderBuilder builder(data, data_type_, 2);
    ASSERT_OK_AND_ASSIGN(
        auto reader,
        PrefetchFileBatchReaderImpl::Create(
            "", 0, &builder, mock_fs_, /*prefetch_max_parallel_num=*/3, /*batch_size=*/2,
            /*prefetch_batch_count=*/1, /*enable_adaptive_prefetch_strategy=*/false, executor_,
            /*initialize_read_ranges=*/true, /*read_ahead_cache_enabled=*/false, CacheConfig(),
            /*enable_io_metrics=*/false, WarmupLevel::NONE, pool_, GetArrowPool(pool_)));
    ASSERT_EQ(reader->prefetch_queue_capacity_, 1u);
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<ArrowSchema> c_schema, reader->GetFileSchema());
    auto imported_schema = arrow::ImportSchema(c_schema.get());
    ASSERT_TRUE(imported_schema.ok()) << imported_schema.status().ToString();
    std::shared_ptr<arrow::Schema> schema = std::move(imported_schema).ValueOrDie();
    ASSERT_TRUE(schema->Equals(*arrow::schema(fields_)));
    ASSERT_OK_AND_ASSIGN(auto result, CollectResultAndRowIds(reader.get()));
    ASSERT_TRUE(result.first);
    ASSERT_TRUE(result.first->Equals(*std::make_shared<arrow::ChunkedArray>(data)));
}

TEST_F(PrefetchFileBatchReaderImplTest, TestDiscardedBatchesAreCountedAndReleased) {
    for (int32_t scenario : {0, 1, 2}) {
        SCOPED_TRACE(scenario);
        MockFormatReaderBuilder builder(PrepareArray(20), data_type_, 5);
        ASSERT_OK_AND_ASSIGN(
            auto reader,
            PrefetchFileBatchReaderImpl::Create(
                "", 0, &builder, mock_fs_, /*prefetch_max_parallel_num=*/1, /*batch_size=*/5,
                /*prefetch_batch_count=*/2, /*enable_adaptive_prefetch_strategy=*/false, executor_,
                /*initialize_read_ranges=*/true, /*read_ahead_cache_enabled=*/false, CacheConfig(),
                /*enable_io_metrics=*/false, WarmupLevel::NONE, pool_, GetArrowPool(pool_)));
        auto* source = dynamic_cast<MockFileBatchReader*>(reader->readers_.front().get());
        ASSERT_TRUE(source);
        if (scenario == 2) {
            ASSERT_OK(reader->SetReadRanges({{0, 5}}));
            ASSERT_OK(source->SetReadRanges({{10, 15}}));
        }
        ASSERT_OK_AND_ASSIGN(auto batch, source->NextBatchWithBitmap());
        ASSERT_FALSE(BatchReader::IsEofBatch(batch));
        auto imported_array = arrow::ImportArray(batch.first.first.get(), batch.first.second.get());
        ASSERT_TRUE(imported_array.ok()) << imported_array.status().ToString();
        std::shared_ptr<arrow::Array> array = std::move(imported_array).ValueOrDie();
        if (scenario == 0) {
            array = PrepareArray(0);
        }
        std::weak_ptr<arrow::ArrayData> lifetime = array->data();
        ASSERT_TRUE(
            arrow::ExportArray(*array, batch.first.first.get(), batch.first.second.get()).ok());
        array.reset();
        if (scenario == 1) {
            batch.second = RoaringBitmap32();
        }
        ASSERT_FALSE(lifetime.expired());
        ASSERT_OK(reader->HandleReadResult(/*reader_idx=*/0, {0, 5}, std::move(batch)));
        ASSERT_TRUE(lifetime.expired());
        ASSERT_TRUE(reader->prefetch_queues_.front()->empty());
        ASSERT_OK_AND_ASSIGN(uint64_t discarded, reader->GetReaderMetrics()->GetCounter(
                                                     PrefetchMetrics::DISCARDED_BATCHES));
        ASSERT_EQ(discarded, 1);
        ASSERT_OK_AND_ASSIGN(uint64_t produced, reader->GetReaderMetrics()->GetCounter(
                                                    PrefetchMetrics::PRODUCED_BATCHES));
        ASSERT_EQ(produced, 0);
    }
}

TEST_F(PrefetchFileBatchReaderImplTest, TestBatchFilteredIntoLaterReadRange) {
    auto data = PrepareArray(20);
    RoaringBitmap32 bitmap;
    bitmap.Add(12);
    bitmap.Add(13);
    MockFormatReaderBuilder builder(data, data_type_, bitmap, 5);
    ASSERT_OK_AND_ASSIGN(
        auto reader,
        PrefetchFileBatchReaderImpl::Create(
            "", 0, &builder, mock_fs_, /*prefetch_max_parallel_num=*/1, /*batch_size=*/5,
            /*prefetch_batch_count=*/2, /*enable_adaptive_prefetch_strategy=*/false, executor_,
            /*initialize_read_ranges=*/true, /*read_ahead_cache_enabled=*/false, CacheConfig(),
            /*enable_io_metrics=*/false, WarmupLevel::NONE, pool_, GetArrowPool(pool_)));
    auto* mock_reader = dynamic_cast<MockFileBatchReader*>(reader->readers_[0].get());
    ASSERT_TRUE(mock_reader);
    mock_reader->EnableRandomizeBatchSize(false);
    ASSERT_OK(reader->SetReadRanges({{0, 5}, {10, 15}}));
    ASSERT_OK_AND_ASSIGN(auto batch_with_bitmap, reader->NextBatchWithBitmap());
    ASSERT_FALSE(BatchReader::IsEofBatch(batch_with_bitmap));
    ASSERT_EQ(batch_with_bitmap.second, RoaringBitmap32::From({2, 3}));
    // Row IDs address the original batch, before the selection bitmap is applied.
    ASSERT_OK_AND_ASSIGN(uint64_t first_row_id, reader->GetPreviousBatchFileRowId(2));
    ASSERT_OK_AND_ASSIGN(uint64_t last_row_id, reader->GetPreviousBatchFileRowId(3));
    ASSERT_EQ(first_row_id, 12);
    ASSERT_EQ(last_row_id, 13);
    ASSERT_OK_AND_ASSIGN(auto batch, ReaderUtils::ApplyBitmapToReadBatch(
                                         std::move(batch_with_bitmap), GetArrowPool(pool_)));
    ASSERT_OK_AND_ASSIGN(auto result, ReadResultCollector::GetArray(std::move(batch)));
    ASSERT_TRUE(result);
    ASSERT_TRUE(result->Equals(data->Slice(12, 2)));
    ASSERT_OK_AND_ASSIGN(auto eof_batch, reader->NextBatchWithBitmap());
    ASSERT_TRUE(BatchReader::IsEofBatch(eof_batch));
    ASSERT_OK_AND_ASSIGN(uint64_t produced,
                         reader->GetReaderMetrics()->GetCounter(PrefetchMetrics::PRODUCED_BATCHES));
    ASSERT_EQ(produced, 1);
}

TEST_F(PrefetchFileBatchReaderImplTest, TestWorkloopStopsAfterReadError) {
    MockFormatReaderBuilder builder(PrepareArray(10), data_type_, 5);
    ASSERT_OK_AND_ASSIGN(
        auto reader,
        PrefetchFileBatchReaderImpl::Create(
            "", 0, &builder, mock_fs_, /*prefetch_max_parallel_num=*/1, /*batch_size=*/5,
            /*prefetch_batch_count=*/2, /*enable_adaptive_prefetch_strategy=*/false, executor_,
            /*initialize_read_ranges=*/true, /*read_ahead_cache_enabled=*/false, CacheConfig(),
            /*enable_io_metrics=*/false, WarmupLevel::NONE, pool_, GetArrowPool(pool_)));
    reader->SetReadStatus(Status::IOError("reader stopped"));
    reader->Workloop();
    ASSERT_NOK_WITH_MSG(reader->GetReadStatus(), "reader stopped");
    ASSERT_TRUE(reader->prefetch_queues_.front()->empty());
}

TEST_F(PrefetchFileBatchReaderImplTest, FilterReadRangesWithoutBitmap) {
    std::vector<std::pair<uint64_t, uint64_t>> read_ranges = {
        {0, 1000},    {1000, 2000}, {2000, 3000}, {3000, 4000}, {4000, 5000},
        {5000, 6000}, {6000, 7000}, {7000, 8000}, {8000, 9000}, {9000, 10000}};
    auto filtered_ranges = PrefetchFileBatchReaderImpl::FilterReadRanges(read_ranges, std::nullopt);
    ASSERT_EQ(filtered_ranges, read_ranges);
}

TEST_F(PrefetchFileBatchReaderImplTest, FilterReadRangesWithAllZeroBitmap) {
    std::vector<std::pair<uint64_t, uint64_t>> read_ranges = {
        {0, 1000},    {1000, 2000}, {2000, 3000}, {3000, 4000}, {4000, 5000},
        {5000, 6000}, {6000, 7000}, {7000, 8000}, {8000, 9000}, {9000, 10000}};
    auto bitmap = RoaringBitmap32::From({});
    auto filtered_ranges = PrefetchFileBatchReaderImpl::FilterReadRanges(read_ranges, bitmap);
    ASSERT_TRUE(filtered_ranges.empty());
}

TEST_F(PrefetchFileBatchReaderImplTest, FilterReadRangesWithBitmap) {
    auto data_array = PrepareArray(10000);
    std::set<int32_t> valid_row_ids;
    for (int32_t i = 1000; i < 2000; i++) {
        valid_row_ids.insert(i);
    }
    for (int32_t i = 3000; i < 6500; i++) {
        valid_row_ids.insert(i);
    }
    std::vector<int32_t> bitmap_data(valid_row_ids.begin(), valid_row_ids.end());
    auto bitmap = RoaringBitmap32::From(bitmap_data);
    std::vector<std::pair<uint64_t, uint64_t>> read_ranges = {
        {0, 1000},    {1000, 2000}, {2000, 3000}, {3000, 4000}, {4000, 5000},
        {5000, 6000}, {6000, 7000}, {7000, 8000}, {8000, 9000}, {9000, 10000}};
    auto filtered_ranges = PrefetchFileBatchReaderImpl::FilterReadRanges(read_ranges, bitmap);
    std::vector<std::pair<uint64_t, uint64_t>> expected_filtered_ranges = {
        {1000, 2000}, {3000, 4000}, {4000, 5000}, {5000, 6000}, {6000, 7000}};
    ASSERT_EQ(expected_filtered_ranges, filtered_ranges);
}

TEST_F(PrefetchFileBatchReaderImplTest, DispatchReadRangesEmpty) {
    std::vector<std::pair<uint64_t, uint64_t>> read_ranges;
    auto read_ranges_in_group = PrefetchFileBatchReaderImpl::DispatchReadRanges(read_ranges, 3);
    ASSERT_EQ(read_ranges_in_group.size(), 3);
    ASSERT_TRUE(read_ranges_in_group[0].empty());
    ASSERT_TRUE(read_ranges_in_group[1].empty());
    ASSERT_TRUE(read_ranges_in_group[2].empty());
}

TEST_F(PrefetchFileBatchReaderImplTest, DispatchReadRanges) {
    std::vector<std::pair<uint64_t, uint64_t>> read_ranges = {
        {0, 10000}, {10000, 20000}, {20000, 30000}, {30000, 40000}};
    auto read_ranges_in_group = PrefetchFileBatchReaderImpl::DispatchReadRanges(read_ranges, 3);
    std::vector<std::pair<uint64_t, uint64_t>> expected_group_0 = {{0, 10000}, {30000, 40000}};
    ASSERT_EQ(read_ranges_in_group[0], expected_group_0);
    std::vector<std::pair<uint64_t, uint64_t>> expected_group_1 = {{10000, 20000}};
    ASSERT_EQ(read_ranges_in_group[1], expected_group_1);
    std::vector<std::pair<uint64_t, uint64_t>> expected_group_2 = {{20000, 30000}};
    ASSERT_EQ(read_ranges_in_group[2], expected_group_2);
}

TEST_F(PrefetchFileBatchReaderImplTest, RefreshReadRanges) {
    auto data_array = PrepareArray(101);
    int32_t batch_size = 30;
    int32_t prefetch_max_parallel_num = 3;
    MockFormatReaderBuilder reader_builder(data_array, data_type_, batch_size);
    ASSERT_OK_AND_ASSIGN(
        auto reader,
        PrefetchFileBatchReaderImpl::Create(
            /*data_file_path=*/"", /*data_file_size=*/0, &reader_builder, mock_fs_,
            prefetch_max_parallel_num, batch_size, prefetch_max_parallel_num * 2,
            /*enable_adaptive_prefetch_strategy=*/false, executor_,
            /*initialize_read_ranges=*/false, /*read_ahead_cache_enabled=*/true, CacheConfig(),
            /*enable_io_metrics=*/false, WarmupLevel::DECODED, pool_, GetArrowPool(pool_)));
    auto prefetch_reader = dynamic_cast<PrefetchFileBatchReaderImpl*>(reader.get());
    ASSERT_OK(prefetch_reader->RefreshReadRanges());
    std::vector<std::pair<uint64_t, uint64_t>> read_ranges_0 = {{0, 30}, {90, 101}};
    auto mock_reader_0 = dynamic_cast<MockFileBatchReader*>(prefetch_reader->readers_[0].get());
    ASSERT_EQ(mock_reader_0->GetReadRanges(), read_ranges_0);
    std::vector<std::pair<uint64_t, uint64_t>> read_ranges_1 = {{30, 60}};
    auto mock_reader_1 = dynamic_cast<MockFileBatchReader*>(prefetch_reader->readers_[1].get());
    ASSERT_EQ(mock_reader_1->GetReadRanges(), read_ranges_1);
    std::vector<std::pair<uint64_t, uint64_t>> read_ranges_2 = {{60, 90}};
    auto mock_reader_2 = dynamic_cast<MockFileBatchReader*>(prefetch_reader->readers_[2].get());
    ASSERT_EQ(mock_reader_2->GetReadRanges(), read_ranges_2);
}

TEST_F(PrefetchFileBatchReaderImplTest, RefreshReadRangesDisablePrefetchByAdaptiveStrategy) {
    auto data_array = PrepareArray(200);
    int32_t batch_size = 10;
    int32_t prefetch_max_parallel_num = 1;
    ControlledMockFormatReaderBuilder reader_builder(data_array, data_type_, batch_size,
                                                     /*read_ranges=*/{{0, 100}},
                                                     /*need_prefetch=*/true,
                                                     /*set_read_ranges_statuses=*/{});

    ASSERT_OK_AND_ASSIGN(
        auto reader,
        PrefetchFileBatchReaderImpl::Create(
            /*data_file_path=*/"", /*data_file_size=*/0, &reader_builder, mock_fs_,
            prefetch_max_parallel_num, batch_size,
            /*prefetch_batch_count=*/2,
            /*enable_adaptive_prefetch_strategy=*/true, executor_,
            /*initialize_read_ranges=*/true, /*read_ahead_cache_enabled=*/true, CacheConfig(),
            /*enable_io_metrics=*/false, WarmupLevel::DECODED, pool_, GetArrowPool(pool_)));

    ASSERT_FALSE(reader->NeedPrefetch());
    std::shared_ptr<Metrics> metrics = reader->GetReaderMetrics();
    ASSERT_OK_AND_ASSIGN(double enabled, metrics->GetGauge(PrefetchMetrics::ENABLED));
    ASSERT_OK_AND_ASSIGN(double parallelism, metrics->GetGauge(PrefetchMetrics::PARALLELISM));
    ASSERT_OK_AND_ASSIGN(uint64_t adaptive_disabled_count,
                         metrics->GetCounter(PrefetchMetrics::ADAPTIVE_DISABLED_COUNT));
    ASSERT_EQ(enabled, 0.0);
    ASSERT_EQ(parallelism, 1.0);
    ASSERT_EQ(adaptive_disabled_count, 1);
}

// DelegatingPrefetchReader is the layer that decides whether a read goes through the prefetch
// machinery or straight to the first inner reader, so its Warmup() has to follow the same decision.
// With prefetching on it must forward, otherwise a DECODED warmup silently degrades to a cold
// read.
TEST_F(PrefetchFileBatchReaderImplTest, DelegatingPrefetchReaderWarmupForwardsWhenPrefetchEnabled) {
    auto data_array = PrepareArray(100);
    int32_t batch_size = 10;
    int32_t prefetch_max_parallel_num = 1;
    MockFormatReaderBuilder reader_builder(data_array, data_type_, batch_size);
    ASSERT_OK_AND_ASSIGN(
        auto reader,
        PrefetchFileBatchReaderImpl::Create(
            /*data_file_path=*/"", /*data_file_size=*/0, &reader_builder, mock_fs_,
            prefetch_max_parallel_num, batch_size, prefetch_max_parallel_num * 2,
            /*enable_adaptive_prefetch_strategy=*/false, executor_,
            /*initialize_read_ranges=*/true, /*read_ahead_cache_enabled=*/true, CacheConfig(),
            /*enable_io_metrics=*/false, WarmupLevel::DECODED, pool_, GetArrowPool(pool_)));
    auto* prefetch_reader = reader.get();
    ASSERT_TRUE(prefetch_reader->NeedPrefetch());

    DelegatingPrefetchReader delegating_reader(std::move(reader));
    delegating_reader.Warmup();
    ASSERT_TRUE(DecodeThreadStarted(prefetch_reader));

    ASSERT_OK_AND_ASSIGN(auto array, ReadResultCollector::CollectResult(&delegating_reader));
    auto expected_array = std::make_shared<arrow::ChunkedArray>(data_array);
    ASSERT_TRUE(expected_array->Equals(array));
}

// With prefetching off the delegating layer hands the consumer readers_[0] directly, so forwarding
// the warmup would start a Workloop that decodes readers_[0] on a background thread while the
// consumer reads that same reader on its own thread. Warmup() must stay a no-op in that state and
// the bypassed read must still return every row.
TEST_F(PrefetchFileBatchReaderImplTest, DelegatingPrefetchReaderWarmupSkippedWhenPrefetchBypassed) {
    auto data_array = PrepareArray(200);
    int32_t batch_size = 10;
    int32_t prefetch_max_parallel_num = 1;
    ControlledMockFormatReaderBuilder reader_builder(data_array, data_type_, batch_size,
                                                     /*read_ranges=*/{{0, 100}},
                                                     /*need_prefetch=*/true,
                                                     /*set_read_ranges_statuses=*/{});
    ASSERT_OK_AND_ASSIGN(
        auto reader,
        PrefetchFileBatchReaderImpl::Create(
            /*data_file_path=*/"", /*data_file_size=*/0, &reader_builder, mock_fs_,
            prefetch_max_parallel_num, batch_size,
            /*prefetch_batch_count=*/2,
            /*enable_adaptive_prefetch_strategy=*/true, executor_,
            /*initialize_read_ranges=*/true, /*read_ahead_cache_enabled=*/true, CacheConfig(),
            /*enable_io_metrics=*/false, WarmupLevel::DECODED, pool_, GetArrowPool(pool_)));
    auto* prefetch_reader = reader.get();
    ASSERT_FALSE(prefetch_reader->NeedPrefetch());

    DelegatingPrefetchReader delegating_reader(std::move(reader));
    delegating_reader.Warmup();
    ASSERT_FALSE(DecodeThreadStarted(prefetch_reader));

    ASSERT_OK_AND_ASSIGN(auto array, ReadResultCollector::CollectResult(&delegating_reader));
    auto expected_array = std::make_shared<arrow::ChunkedArray>(data_array);
    ASSERT_TRUE(expected_array->Equals(array));
    ASSERT_FALSE(DecodeThreadStarted(prefetch_reader));
}

TEST_F(PrefetchFileBatchReaderImplTest, SetReadRanges) {
    auto data_array = PrepareArray(400);
    int32_t batch_size = 30;
    int32_t prefetch_max_parallel_num = 3;
    MockFormatReaderBuilder reader_builder(data_array, data_type_, batch_size);
    ASSERT_OK_AND_ASSIGN(
        auto reader,
        PrefetchFileBatchReaderImpl::Create(
            /*data_file_path=*/"", /*data_file_size=*/0, &reader_builder, mock_fs_,
            prefetch_max_parallel_num, batch_size, prefetch_max_parallel_num * 2,
            /*enable_adaptive_prefetch_strategy=*/false, executor_,
            /*initialize_read_ranges=*/false, /*read_ahead_cache_enabled=*/true, CacheConfig(),
            /*enable_io_metrics=*/false, WarmupLevel::DECODED, pool_, GetArrowPool(pool_)));
    auto prefetch_reader = dynamic_cast<PrefetchFileBatchReaderImpl*>(reader.get());
    ASSERT_FALSE(prefetch_reader->need_prefetch_);
    prefetch_reader->need_prefetch_ = true;
    std::vector<std::pair<uint64_t, uint64_t>> ranges = {
        {0, 100}, {100, 200}, {200, 300}, {300, 400}};
    ASSERT_OK(prefetch_reader->SetReadRanges(ranges));
    auto& read_ranges_queue = prefetch_reader->read_ranges_;
    std::vector<std::pair<uint64_t, uint64_t>> read_ranges;
    for (auto& iter : read_ranges_queue) {
        read_ranges.push_back(iter);
    }
    ranges.emplace_back(400, 401);
    ASSERT_EQ(read_ranges, ranges);

    std::vector<std::pair<uint64_t, uint64_t>> read_ranges_0 = {{0, 100}, {300, 400}};
    auto mock_reader_0 = dynamic_cast<MockFileBatchReader*>(prefetch_reader->readers_[0].get());
    ASSERT_EQ(mock_reader_0->GetReadRanges(), read_ranges_0);
    std::vector<std::pair<uint64_t, uint64_t>> read_ranges_1 = {{100, 200}};
    auto mock_reader_1 = dynamic_cast<MockFileBatchReader*>(prefetch_reader->readers_[1].get());
    ASSERT_EQ(mock_reader_1->GetReadRanges(), read_ranges_1);
    std::vector<std::pair<uint64_t, uint64_t>> read_ranges_2 = {{200, 300}};
    auto mock_reader_2 = dynamic_cast<MockFileBatchReader*>(prefetch_reader->readers_[2].get());
    ASSERT_EQ(mock_reader_2->GetReadRanges(), read_ranges_2);
}

TEST_F(PrefetchFileBatchReaderImplTest, SetReadRangesReturnErrorWhenPushDownFailed) {
    auto data_array = PrepareArray(100);
    int32_t batch_size = 10;
    int32_t prefetch_max_parallel_num = 2;
    ControlledMockFormatReaderBuilder reader_builder(
        data_array, data_type_, batch_size,
        /*read_ranges=*/{{0, 50}, {50, 100}},
        /*need_prefetch=*/true,
        /*set_read_ranges_statuses=*/
        {Status::IOError("set read ranges failed"), Status::IOError("set read ranges failed")});

    ASSERT_OK_AND_ASSIGN(
        auto reader,
        PrefetchFileBatchReaderImpl::Create(
            /*data_file_path=*/"", /*data_file_size=*/0, &reader_builder, mock_fs_,
            prefetch_max_parallel_num, batch_size, prefetch_max_parallel_num * 2,
            /*enable_adaptive_prefetch_strategy=*/false, executor_,
            /*initialize_read_ranges=*/false, /*read_ahead_cache_enabled=*/true, CacheConfig(),
            /*enable_io_metrics=*/false, WarmupLevel::DECODED, pool_, GetArrowPool(pool_)));

    auto prefetch_reader = dynamic_cast<PrefetchFileBatchReaderImpl*>(reader.get());
    prefetch_reader->need_prefetch_ = true;

    Status status = prefetch_reader->SetReadRanges({{0, 50}, {50, 100}});
    ASSERT_FALSE(status.ok());
    ASSERT_TRUE(status.IsIOError());
}

TEST_F(PrefetchFileBatchReaderImplTest, WorkloopSetReadStatusWhenCacheInitFailed) {
    auto data_array = PrepareArray(10);
    int32_t batch_size = 5;
    int32_t prefetch_max_parallel_num = 1;
    MockFormatReaderBuilder reader_builder(data_array, data_type_, batch_size);
    CacheConfig invalid_cache_config;
    invalid_cache_config.SetRangeSizeLimit(4 * 1024);
    invalid_cache_config.SetHoleSizeLimit(8 * 1024);
    invalid_cache_config.SetPreBufferLimit(128 * 1024);

    ASSERT_OK_AND_ASSIGN(
        auto reader, PrefetchFileBatchReaderImpl::Create(
                         /*data_file_path=*/"", /*data_file_size=*/0, &reader_builder, mock_fs_,
                         prefetch_max_parallel_num, batch_size, prefetch_max_parallel_num * 2,
                         /*enable_adaptive_prefetch_strategy=*/false, executor_,
                         /*initialize_read_ranges=*/false, /*read_ahead_cache_enabled=*/true,
                         invalid_cache_config, /*enable_io_metrics=*/false, WarmupLevel::DECODED,
                         pool_, GetArrowPool(pool_)));

    auto prefetch_reader = dynamic_cast<PrefetchFileBatchReaderImpl*>(reader.get());
    prefetch_reader->Workloop();

    ASSERT_NOK_WITH_MSG(prefetch_reader->GetReadStatus(),
                        "range size limit 4096 should be larger than hole size limit 8192");
}

TEST_F(PrefetchFileBatchReaderImplTest, DoReadBatchReturnOkWhenShutdown) {
    auto data_array = PrepareArray(10);
    int32_t batch_size = 5;
    int32_t prefetch_max_parallel_num = 1;
    MockFormatReaderBuilder reader_builder(data_array, data_type_, batch_size);
    ASSERT_OK_AND_ASSIGN(
        auto reader,
        PrefetchFileBatchReaderImpl::Create(
            /*data_file_path=*/"", /*data_file_size=*/0, &reader_builder, mock_fs_,
            prefetch_max_parallel_num, batch_size, prefetch_max_parallel_num * 2,
            /*enable_adaptive_prefetch_strategy=*/false, executor_,
            /*initialize_read_ranges=*/false, /*read_ahead_cache_enabled=*/true, CacheConfig(),
            /*enable_io_metrics=*/false, WarmupLevel::DECODED, pool_, GetArrowPool(pool_)));

    auto prefetch_reader = dynamic_cast<PrefetchFileBatchReaderImpl*>(reader.get());
    prefetch_reader->is_shutdown_ = true;
    ASSERT_OK(prefetch_reader->DoReadBatch(/*reader_idx=*/0));
}

TEST_F(PrefetchFileBatchReaderImplTest, DoReadBatchReturnOkWhenNoCurrentReadRange) {
    auto data_array = PrepareArray(10);
    int32_t batch_size = 5;
    int32_t prefetch_max_parallel_num = 1;
    MockFormatReaderBuilder reader_builder(data_array, data_type_, batch_size);
    ASSERT_OK_AND_ASSIGN(
        auto reader,
        PrefetchFileBatchReaderImpl::Create(
            /*data_file_path=*/"", /*data_file_size=*/0, &reader_builder, mock_fs_,
            prefetch_max_parallel_num, batch_size, prefetch_max_parallel_num * 2,
            /*enable_adaptive_prefetch_strategy=*/false, executor_,
            /*initialize_read_ranges=*/false, /*read_ahead_cache_enabled=*/true, CacheConfig(),
            /*enable_io_metrics=*/false, WarmupLevel::DECODED, pool_, GetArrowPool(pool_)));

    auto prefetch_reader = dynamic_cast<PrefetchFileBatchReaderImpl*>(reader.get());
    prefetch_reader->read_ranges_in_group_ = {{}};
    ASSERT_OK(prefetch_reader->DoReadBatch(/*reader_idx=*/0));
}

TEST_F(PrefetchFileBatchReaderImplTest, TestReadWithLargeBatchSize) {
    auto data_array = PrepareArray(101);
    int32_t batch_size = 150;
    int32_t prefetch_max_parallel_num = 3;
    MockFormatReaderBuilder reader_builder(data_array, data_type_, batch_size);
    ASSERT_OK_AND_ASSIGN(
        auto reader,
        PrefetchFileBatchReaderImpl::Create(
            /*data_file_path=*/"", /*data_file_size=*/0, &reader_builder, mock_fs_,
            prefetch_max_parallel_num, batch_size, prefetch_max_parallel_num * 2,
            /*enable_adaptive_prefetch_strategy=*/false, executor_,
            /*initialize_read_ranges=*/true, /*read_ahead_cache_enabled=*/true, CacheConfig(),
            /*enable_io_metrics=*/false, WarmupLevel::DECODED, pool_, GetArrowPool(pool_)));
    ASSERT_NOK(reader->GetPreviousBatchFileRowId(0));
    ASSERT_OK_AND_ASSIGN(auto array_and_row_ids, CollectResultAndRowIds(reader.get()));
    auto row_ids = array_and_row_ids.second;
    ASSERT_EQ(row_ids[row_ids.size() - 1], 100);
    auto expected_array = std::make_shared<arrow::ChunkedArray>(data_array);
    ASSERT_TRUE(array_and_row_ids.first->Equals(expected_array));
}

TEST_F(PrefetchFileBatchReaderImplTest, TestPartialReaderSuccessRead) {
    auto data_array = PrepareArray(101);
    int32_t batch_size = 10;
    int32_t prefetch_max_parallel_num = 3;
    MockFormatReaderBuilder reader_builder(data_array, data_type_, batch_size);
    ASSERT_OK_AND_ASSIGN(
        auto reader,
        PrefetchFileBatchReaderImpl::Create(
            /*data_file_path=*/"", /*data_file_size=*/0, &reader_builder, mock_fs_,
            prefetch_max_parallel_num, batch_size, prefetch_max_parallel_num,
            /*enable_adaptive_prefetch_strategy=*/false, executor_,
            /*initialize_read_ranges=*/true, /*read_ahead_cache_enabled=*/true, CacheConfig(),
            /*enable_io_metrics=*/false, WarmupLevel::DECODED, pool_, GetArrowPool(pool_)));
    auto prefetch_reader = dynamic_cast<PrefetchFileBatchReaderImpl*>(reader.get());
    for (int32_t i = 0; i < prefetch_max_parallel_num; i++) {
        dynamic_cast<MockFileBatchReader*>(prefetch_reader->readers_[i].get())
            ->EnableRandomizeBatchSize(false);
    }

    arrow::ArrayVector result_array_vector;
    ASSERT_NOK(reader->GetPreviousBatchFileRowId(0));
    ASSERT_OK_AND_ASSIGN(auto batch_with_bitmap, reader->NextBatchWithBitmap());
    auto& [batch, bitmap] = batch_with_bitmap;
    ASSERT_EQ(batch.first->length, bitmap.Cardinality());
    ASSERT_EQ(reader->GetPreviousBatchFileRowId(0).value(), 0);
    ASSERT_OK_AND_ASSIGN(auto array, ReadResultCollector::GetArray(std::move(batch)));
    result_array_vector.push_back(array);
    ASSERT_OK(prefetch_reader->GetReadStatus());
    usleep(100000);  // sleep 100ms to ensure that the other data has been pushed
    ASSERT_TRUE(HasValue(prefetch_reader->prefetch_queues_));

    // Set IOError for reader[1] after the first NextBatch().
    // Now the data in prefetch_queues_[0] is [30,39], prefetch_queues_[1] is [10,19],
    // prefetch_queues_[2] is [20,29],
    // So, the IOError will occur at [40,49].
    dynamic_cast<MockFileBatchReader*>(prefetch_reader->readers_[1].get())
        ->SetNextBatchStatus(Status::IOError("mock error"));
    usleep(100000);
    // pop [10,19]
    ASSERT_OK_AND_ASSIGN(batch_with_bitmap, reader->NextBatchWithBitmap());
    // now reader1 fetch [40,49] and set error status.
    usleep(100000);
    ASSERT_NOK(reader->NextBatchWithBitmap());
    ReaderUtils::ReleaseReadBatch(std::move(batch_with_bitmap.first));
}

TEST_F(PrefetchFileBatchReaderImplTest, TestAllReaderFailedWithIOError) {
    auto data_array = PrepareArray(101);
    int32_t batch_size = 10;
    int32_t prefetch_max_parallel_num = 3;
    MockFormatReaderBuilder reader_builder(data_array, data_type_, batch_size);
    ASSERT_OK_AND_ASSIGN(
        auto reader,
        PrefetchFileBatchReaderImpl::Create(
            /*data_file_path=*/"", /*data_file_size=*/0, &reader_builder, mock_fs_,
            prefetch_max_parallel_num, batch_size, prefetch_max_parallel_num * 2,
            /*enable_adaptive_prefetch_strategy=*/false, executor_,
            /*initialize_read_ranges=*/true, /*read_ahead_cache_enabled=*/true, CacheConfig(),
            /*enable_io_metrics=*/false, WarmupLevel::DECODED, pool_, GetArrowPool(pool_)));

    auto prefetch_reader = dynamic_cast<PrefetchFileBatchReaderImpl*>(reader.get());
    for (int32_t i = 0; i < prefetch_max_parallel_num; i++) {
        dynamic_cast<MockFileBatchReader*>(prefetch_reader->readers_[i].get())
            ->SetNextBatchStatus(Status::IOError("mock error"));
    }

    ASSERT_NOK(reader->GetPreviousBatchFileRowId(0));
    auto batch_result = reader->NextBatchWithBitmap();
    ASSERT_NOK(reader->GetPreviousBatchFileRowId(0));
    ASSERT_FALSE(batch_result.ok());
    ASSERT_TRUE(batch_result.status().IsIOError());
    ASSERT_FALSE(prefetch_reader->is_shutdown_);
    ASSERT_NOK(prefetch_reader->GetReadStatus());
    ASSERT_FALSE(HasValue(prefetch_reader->prefetch_queues_));
    std::shared_ptr<Metrics> metrics = reader->GetReaderMetrics();
    ASSERT_OK_AND_ASSIGN(uint64_t prefetch_errors, metrics->GetCounter(PrefetchMetrics::ERRORS));
    ASSERT_GT(prefetch_errors, 0);

    // call NextBatch again, will still return error status
    auto batch_result2 = reader->NextBatchWithBitmap();
    ASSERT_NOK(reader->GetPreviousBatchFileRowId(0));
    ASSERT_FALSE(batch_result2.ok());
    ASSERT_TRUE(batch_result2.status().IsIOError());
}

TEST_F(PrefetchFileBatchReaderImplTest, TestPrefetchWithEmptyData) {
    auto data_array = PrepareArray(0);
    int32_t batch_size = 10;
    int32_t prefetch_max_parallel_num = 3;
    MockFormatReaderBuilder reader_builder(data_array, data_type_, batch_size);
    ASSERT_OK_AND_ASSIGN(
        auto reader,
        PrefetchFileBatchReaderImpl::Create(
            /*data_file_path=*/"", /*data_file_size=*/0, &reader_builder, mock_fs_,
            prefetch_max_parallel_num, batch_size, prefetch_max_parallel_num * 2,
            /*enable_adaptive_prefetch_strategy=*/false, executor_,
            /*initialize_read_ranges=*/true, /*read_ahead_cache_enabled=*/true, CacheConfig(),
            /*enable_io_metrics=*/false, WarmupLevel::DECODED, pool_, GetArrowPool(pool_)));
    ASSERT_NOK(reader->GetPreviousBatchFileRowId(0));
    ASSERT_OK_AND_ASSIGN(auto array_and_row_ids, CollectResultAndRowIds(reader.get()));
    auto row_ids = array_and_row_ids.second;
    ASSERT_EQ(row_ids.size(), 0);
    ASSERT_FALSE(array_and_row_ids.first);
}

TEST_F(PrefetchFileBatchReaderImplTest, TestCallNextBatchAfterReadingEof) {
    auto data_array = PrepareArray(10);
    int32_t batch_size = 10;
    int32_t prefetch_max_parallel_num = 6;
    MockFormatReaderBuilder reader_builder(data_array, data_type_, batch_size);
    ASSERT_OK_AND_ASSIGN(
        auto reader,
        PrefetchFileBatchReaderImpl::Create(
            /*data_file_path=*/"", /*data_file_size=*/0, &reader_builder, mock_fs_,
            prefetch_max_parallel_num, batch_size, prefetch_max_parallel_num * 2,
            /*enable_adaptive_prefetch_strategy=*/false, executor_,
            /*initialize_read_ranges=*/true, /*read_ahead_cache_enabled=*/true, CacheConfig(),
            /*enable_io_metrics=*/false, WarmupLevel::DECODED, pool_, GetArrowPool(pool_)));
    ASSERT_NOK(reader->GetPreviousBatchFileRowId(0));
    ASSERT_OK_AND_ASSIGN(auto array_and_row_ids, CollectResultAndRowIds(reader.get()));
    auto row_ids = array_and_row_ids.second;
    ASSERT_EQ(row_ids[row_ids.size() - 1], 9);
    auto expected_array = std::make_shared<arrow::ChunkedArray>(data_array);
    ASSERT_TRUE(array_and_row_ids.first->Equals(expected_array));

    std::shared_ptr<Metrics> eof_metrics = reader->GetReaderMetrics();
    ASSERT_OK_AND_ASSIGN(uint64_t produced_batches,
                         eof_metrics->GetCounter(PrefetchMetrics::PRODUCED_BATCHES));
    ASSERT_OK_AND_ASSIGN(uint64_t consumed_batches,
                         eof_metrics->GetCounter(PrefetchMetrics::CONSUMED_BATCHES));
    ASSERT_OK_AND_ASSIGN(uint64_t discarded_batches,
                         eof_metrics->GetCounter(PrefetchMetrics::DISCARDED_BATCHES));

    // continue to call NextBatch() after reading eof
    ASSERT_OK_AND_ASSIGN(auto batch_with_bitmap, reader->NextBatchWithBitmap());
    ASSERT_NOK(reader->GetPreviousBatchFileRowId(0));
    ASSERT_TRUE(BatchReader::IsEofBatch(batch_with_bitmap));
    std::shared_ptr<Metrics> repeated_eof_metrics = reader->GetReaderMetrics();
    ASSERT_OK_AND_ASSIGN(uint64_t produced_batches_after,
                         repeated_eof_metrics->GetCounter(PrefetchMetrics::PRODUCED_BATCHES));
    ASSERT_OK_AND_ASSIGN(uint64_t consumed_batches_after,
                         repeated_eof_metrics->GetCounter(PrefetchMetrics::CONSUMED_BATCHES));
    ASSERT_OK_AND_ASSIGN(uint64_t discarded_batches_after,
                         repeated_eof_metrics->GetCounter(PrefetchMetrics::DISCARDED_BATCHES));
    ASSERT_EQ(produced_batches_after, produced_batches);
    ASSERT_EQ(consumed_batches_after, consumed_batches);
    ASSERT_EQ(discarded_batches_after, discarded_batches);
}

TEST_F(PrefetchFileBatchReaderImplTest, TestCreateReaderWithoutNextBatch) {
    auto data_array = PrepareArray(101);
    int32_t batch_size = 10;
    int32_t prefetch_max_parallel_num = 3;
    MockFormatReaderBuilder reader_builder(data_array, data_type_, batch_size);
    ASSERT_OK_AND_ASSIGN(
        auto reader,
        PrefetchFileBatchReaderImpl::Create(
            /*data_file_path=*/"", /*data_file_size=*/0, &reader_builder, mock_fs_,
            prefetch_max_parallel_num, batch_size, prefetch_max_parallel_num * 2,
            /*enable_adaptive_prefetch_strategy=*/false, executor_,
            /*initialize_read_ranges=*/true, /*read_ahead_cache_enabled=*/true, CacheConfig(),
            /*enable_io_metrics=*/false, WarmupLevel::DECODED, pool_, GetArrowPool(pool_)));
}

TEST_F(PrefetchFileBatchReaderImplTest, TestInvalidCase) {
    auto data_array = PrepareArray(101);
    int32_t batch_size = 10;
    int32_t prefetch_max_parallel_num = 3;
    std::string data_file_path = "";
    MockFormatReaderBuilder reader_builder(data_array, data_type_, batch_size);
    {
        ASSERT_NOK(PrefetchFileBatchReaderImpl::Create(
            data_file_path, /*data_file_size=*/0, &reader_builder, mock_fs_,
            /*prefetch_max_parallel_num=*/0, batch_size, 2,
            /*enable_adaptive_prefetch_strategy=*/false, executor_,
            /*initialize_read_ranges=*/true, /*read_ahead_cache_enabled=*/true, CacheConfig(),
            /*enable_io_metrics=*/false, WarmupLevel::DECODED, pool_, GetArrowPool(pool_)));
    }
    {
        ASSERT_NOK(PrefetchFileBatchReaderImpl::Create(
            data_file_path, /*data_file_size=*/0, &reader_builder, mock_fs_,
            prefetch_max_parallel_num, /*batch_size=*/-1, prefetch_max_parallel_num * 2,
            /*enable_adaptive_prefetch_strategy=*/false, executor_,
            /*initialize_read_ranges=*/true, /*read_ahead_cache_enabled=*/true, CacheConfig(),
            /*enable_io_metrics=*/false, WarmupLevel::DECODED, pool_, GetArrowPool(pool_)));
    }
    {
        ASSERT_NOK_WITH_MSG(
            PrefetchFileBatchReaderImpl::Create(
                data_file_path, /*data_file_size=*/-1, &reader_builder, mock_fs_,
                prefetch_max_parallel_num, batch_size, prefetch_max_parallel_num * 2,
                /*enable_adaptive_prefetch_strategy=*/false, executor_,
                /*initialize_read_ranges=*/true, /*read_ahead_cache_enabled=*/true, CacheConfig(),
                /*enable_io_metrics=*/false, WarmupLevel::DECODED, pool_, GetArrowPool(pool_)),
            "data file size should not be negative");
    }
    {
        ASSERT_NOK(PrefetchFileBatchReaderImpl::Create(
            data_file_path, /*data_file_size=*/0, &reader_builder, mock_fs_,
            prefetch_max_parallel_num, batch_size, prefetch_max_parallel_num * 2,
            /*enable_adaptive_prefetch_strategy=*/false,
            /*executor=*/nullptr, /*initialize_read_ranges=*/true,
            /*read_ahead_cache_enabled=*/true, CacheConfig(), /*enable_io_metrics=*/false,
            WarmupLevel::DECODED, pool_, GetArrowPool(pool_)));
    }
    {
        ASSERT_NOK(PrefetchFileBatchReaderImpl::Create(
            data_file_path, /*data_file_size=*/0, /*reader_builder=*/nullptr, mock_fs_,
            prefetch_max_parallel_num, batch_size, prefetch_max_parallel_num * 2,
            /*enable_adaptive_prefetch_strategy=*/false, executor_,
            /*initialize_read_ranges=*/true, /*read_ahead_cache_enabled=*/true, CacheConfig(),
            /*enable_io_metrics=*/false, WarmupLevel::DECODED, pool_, GetArrowPool(pool_)));
    }
    {
        ASSERT_NOK(PrefetchFileBatchReaderImpl::Create(
            data_file_path, /*data_file_size=*/0, &reader_builder,
            /*fs=*/nullptr, prefetch_max_parallel_num, batch_size, prefetch_max_parallel_num * 2,
            /*enable_adaptive_prefetch_strategy=*/false, executor_,
            /*initialize_read_ranges=*/true, /*read_ahead_cache_enabled=*/true, CacheConfig(),
            /*enable_io_metrics=*/false, WarmupLevel::DECODED, pool_, GetArrowPool(pool_)));
    }
    {
        ASSERT_OK_AND_ASSIGN(
            auto reader,
            PrefetchFileBatchReaderImpl::Create(
                data_file_path, /*data_file_size=*/0, &reader_builder, mock_fs_,
                prefetch_max_parallel_num, batch_size, prefetch_max_parallel_num * 2,
                /*enable_adaptive_prefetch_strategy=*/false, executor_,
                /*initialize_read_ranges=*/true, /*read_ahead_cache_enabled=*/true, CacheConfig(),
                /*enable_io_metrics=*/false, WarmupLevel::DECODED, pool_, GetArrowPool(pool_)));
        ASSERT_NOK_WITH_MSG(reader->SeekToRow(/*row_number=*/101),
                            "not support seek to row for prefetch reader");
    }
}

/// There are three stripes: [0,30), [30,60), [60,90). After predicate pushdown, the stripe
/// [30,60) will be filtered out.
/// The read range is [0,30), [30,60), [60,90). So, expected results is [0,30), [60,90)
TEST_P(PrefetchFileBatchReaderImplTest, TestPrefetchWithPredicatePushdownWithCompleteFiltering) {
    auto [file_format, read_ahead_cache_enabled] = GetParam();
    auto data_array = PrepareArray(90);
    int32_t batch_size = 10;
    PrepareTestData(file_format, data_array, /*stripe_row_count=*/30, /*row_index_stride=*/30);
    auto schema = arrow::schema(fields_);
    ASSERT_OK_AND_ASSIGN(auto predicate,
                         PredicateBuilder::Or({
                             PredicateBuilder::LessThan(/*field_index=*/1, /*field_name=*/"f1",
                                                        FieldType::BIGINT, Literal(20l)),
                             PredicateBuilder::GreaterThan(/*field_index=*/1, /*field_name=*/"f1",
                                                           FieldType::BIGINT, Literal(70l)),
                         }));

    auto reader = PreparePrefetchReader(file_format, schema.get(), predicate,
                                        /*selection_bitmap=*/std::nullopt,
                                        /*batch_size=*/batch_size, /*prefetch_max_parallel_num=*/3,
                                        read_ahead_cache_enabled, WarmupLevel::DECODED);
    ASSERT_OK_AND_ASSIGN(auto array_and_row_ids, CollectResultAndRowIds(reader.get()));

    arrow::ArrayVector expected_array_vector;
    std::vector<uint64_t> expected_row_ids = {9, 19, 29, 69, 79, 89};
    expected_array_vector.push_back(data_array->Slice(0, 30));
    expected_array_vector.push_back(data_array->Slice(60, 30));
    auto expected_array = std::make_shared<arrow::ChunkedArray>(expected_array_vector);
    ASSERT_TRUE(expected_array->Equals(array_and_row_ids.first));
    ASSERT_EQ(expected_row_ids, array_and_row_ids.second);

    std::shared_ptr<Metrics> metrics = reader->GetReaderMetrics();
    ASSERT_OK_AND_ASSIGN(uint64_t sync_requests,
                         metrics->GetCounter(PrefetchIoMetrics::READ_REQUESTS));
    ASSERT_OK_AND_ASSIGN(uint64_t async_requests,
                         metrics->GetCounter(PrefetchIoMetrics::ASYNC_REQUESTS));
    ASSERT_OK_AND_ASSIGN(uint64_t sync_physical_bytes,
                         metrics->GetCounter(PrefetchIoMetrics::READ_PHYSICAL_BYTES));
    ASSERT_OK_AND_ASSIGN(uint64_t async_physical_bytes,
                         metrics->GetCounter(PrefetchIoMetrics::ASYNC_PHYSICAL_BYTES));
    ASSERT_GT(sync_requests + async_requests, 0);
    ASSERT_GT(sync_physical_bytes + async_physical_bytes, 0);
    if (file_format == "nimble") {
        // The counters of the three readers are summed, and each counts only the stripe of its
        // read range, so the file's three stripes and the two left after pruning count once.
        ASSERT_OK_AND_ASSIGN(uint64_t stripes_total,
                             metrics->GetCounter("nimble.read.stripes.total"));
        ASSERT_EQ(stripes_total, 3);
        ASSERT_OK_AND_ASSIGN(uint64_t stripes_after_filter,
                             metrics->GetCounter("nimble.read.stripes.after-filter"));
        ASSERT_EQ(stripes_after_filter, 2);
    }
}

/// There are three stripes: [0,30), [30,60), [60,90). Each stripe has 3 row groups.
/// After predicate pushdown, the row group [0, 20), [70, 90) will be remained.
/// The read range is [0,30), [30,60), [60,90).
TEST_P(PrefetchFileBatchReaderImplTest,
       TestPrefetchWithOrcPredicatePushdownWithRowGroupGranularity) {
    auto [file_format, read_ahead_cache_enabled] = GetParam();
    auto data_array = PrepareArray(90);
    int32_t batch_size = 10;
    PrepareTestData(file_format, data_array, /*stripe_row_count=*/30, /*row_index_stride=*/10);

    auto schema = arrow::schema(fields_);
    ASSERT_OK_AND_ASSIGN(auto predicate,
                         PredicateBuilder::Or({
                             PredicateBuilder::LessThan(/*field_index=*/1, /*field_name=*/"f1",
                                                        FieldType::BIGINT, Literal(20l)),
                             PredicateBuilder::GreaterThan(/*field_index=*/1, /*field_name=*/"f1",
                                                           FieldType::BIGINT, Literal(70l)),
                         }));

    auto reader = PreparePrefetchReader(file_format, schema.get(), predicate,
                                        /*selection_bitmap=*/std::nullopt,
                                        /*batch_size=*/batch_size, /*prefetch_max_parallel_num=*/3,
                                        read_ahead_cache_enabled, WarmupLevel::DECODED);
    ASSERT_OK(reader->RefreshReadRanges());
    ASSERT_NOK(reader->GetPreviousBatchFileRowId(0));
    ASSERT_OK_AND_ASSIGN(auto array_and_row_ids, CollectResultAndRowIds(reader.get()));

    arrow::ArrayVector expected_array_vector;
    std::vector<uint64_t> expected_row_ids = {9, 19, 79, 89};
    expected_array_vector.push_back(data_array->Slice(0, 20));
    expected_array_vector.push_back(data_array->Slice(70, 20));
    auto expected_array = std::make_shared<arrow::ChunkedArray>(expected_array_vector);
    ASSERT_TRUE(expected_array->Equals(array_and_row_ids.first));
    ASSERT_EQ(expected_row_ids, array_and_row_ids.second);
}

TEST_F(PrefetchFileBatchReaderImplTest, TestPrefetchWithBitmap) {
    auto data_array = PrepareArray(10000);
    std::set<int32_t> valid_row_ids;
    for (int32_t i = 0; i < 5120; i++) {
        valid_row_ids.insert(paimon::test::RandomNumber(0, data_array->length() - 1));
    }
    std::vector<int32_t> bitmap_data(valid_row_ids.begin(), valid_row_ids.end());
    auto bitmap = RoaringBitmap32::From(bitmap_data);
    MockFormatReaderBuilder reader_builder(data_array, data_type_, bitmap,
                                           /*read_batch_size=*/100);
    int32_t prefetch_max_parallel_num = 3;
    ASSERT_OK_AND_ASSIGN(auto reader, PrefetchFileBatchReaderImpl::Create(
                                          /*data_file_path=*/"", /*data_file_size=*/0,
                                          &reader_builder, mock_fs_, prefetch_max_parallel_num,
                                          /*batch_size=*/100, prefetch_max_parallel_num * 2,
                                          /*enable_adaptive_prefetch_strategy=*/false, executor_,
                                          /*initialize_read_ranges=*/true,
                                          /*read_ahead_cache_enabled=*/true, CacheConfig(),
                                          /*enable_io_metrics=*/false, WarmupLevel::DECODED, pool_,
                                          GetArrowPool(pool_)));
    ASSERT_OK_AND_ASSIGN(auto result_chunk_array,
                         ReadResultCollector::CollectResult(std::move(reader)));

    ASSERT_OK_AND_ASSIGN(auto data_batch, ReadResultCollector::GetReadBatch(data_array));
    ASSERT_OK_AND_ASSIGN(auto expected_batch,
                         ReaderUtils::ApplyBitmapToReadBatch(
                             std::make_pair(std::move(data_batch), bitmap), GetArrowPool(pool_)));
    ASSERT_OK_AND_ASSIGN(auto expected_array,
                         ReadResultCollector::GetArray(std::move(expected_batch)));
    auto expected_chunk_array = std::make_shared<arrow::ChunkedArray>(expected_array);
    ASSERT_TRUE(result_chunk_array->Equals(expected_chunk_array));
}

TEST_P(PrefetchFileBatchReaderImplTest, TestRowMapping) {
    auto [file_format, read_ahead_cache_enabled] = GetParam();
    auto data_array = PrepareArray(90);
    PrepareTestData(file_format, data_array, /*stripe_row_count=*/30, /*row_index_stride=*/10);
    auto schema = arrow::schema(fields_);
    ASSERT_OK_AND_ASSIGN(
        auto predicate,
        PredicateBuilder::Or({
            PredicateBuilder::Between(/*field_index=*/1, /*field_name=*/"f1", FieldType::BIGINT,
                                      Literal(20l), Literal(29l)),
            PredicateBuilder::Between(/*field_index=*/1, /*field_name=*/"f1", FieldType::BIGINT,
                                      Literal(70l), Literal(79l)),
        }));

    auto reader = PreparePrefetchReader(file_format, schema.get(), predicate,
                                        /*selection_bitmap=*/std::nullopt,
                                        /*batch_size=*/10, /*prefetch_max_parallel_num=*/3,
                                        read_ahead_cache_enabled, WarmupLevel::DECODED);
    ASSERT_NOK(reader->GetPreviousBatchFileRowId(0));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::ChunkedArray> batch,
                         paimon::test::ReadResultCollector::CollectResultOneBatch(reader.get()));
    for (uint64_t i = 0; i < 10; i++) {
        ASSERT_EQ(reader->GetPreviousBatchFileRowId(i).value(), 20 + i);
    }

    ASSERT_OK_AND_ASSIGN(batch,
                         paimon::test::ReadResultCollector::CollectResultOneBatch(reader.get()));
    for (uint64_t i = 0; i < 10; i++) {
        ASSERT_EQ(reader->GetPreviousBatchFileRowId(i).value(), 70 + i);
    }

    std::shared_ptr<Metrics> metrics_before_schema = reader->GetReaderMetrics();
    ASSERT_OK_AND_ASSIGN(uint64_t consumed_before_schema,
                         metrics_before_schema->GetCounter(PrefetchMetrics::CONSUMED_BATCHES));
    ASSERT_OK_AND_ASSIGN(uint64_t ranges_before_schema,
                         metrics_before_schema->GetCounter(PrefetchMetrics::READ_RANGES_TOTAL));

    // Set read schema again
    std::unique_ptr<ArrowSchema> c_schema = std::make_unique<ArrowSchema>();
    ASSERT_TRUE(arrow::ExportSchema(*schema, c_schema.get()).ok());
    predicate = PredicateBuilder::Between(/*field_index=*/1, /*field_name=*/"f1", FieldType::BIGINT,
                                          Literal(30l), Literal(49l));
    ASSERT_OK(reader->SetReadSchema(c_schema.get(), predicate, std::nullopt));
    std::shared_ptr<Metrics> metrics_after_schema = reader->GetReaderMetrics();
    ASSERT_OK_AND_ASSIGN(uint64_t consumed_after_schema,
                         metrics_after_schema->GetCounter(PrefetchMetrics::CONSUMED_BATCHES));
    ASSERT_OK_AND_ASSIGN(uint64_t ranges_after_schema,
                         metrics_after_schema->GetCounter(PrefetchMetrics::READ_RANGES_TOTAL));
    ASSERT_OK_AND_ASSIGN(double queue_depth_after_schema,
                         metrics_after_schema->GetGauge(PrefetchMetrics::QUEUE_DEPTH));
    ASSERT_EQ(consumed_after_schema, consumed_before_schema);
    ASSERT_GT(ranges_after_schema, ranges_before_schema);
    ASSERT_EQ(queue_depth_after_schema, 0.0);

    ASSERT_NOK(reader->GetPreviousBatchFileRowId(0));
    ASSERT_OK_AND_ASSIGN(batch,
                         paimon::test::ReadResultCollector::CollectResultOneBatch(reader.get()));
    for (uint64_t i = 0; i < 10; i++) {
        ASSERT_EQ(reader->GetPreviousBatchFileRowId(i).value(), 30 + i);
    }
    ASSERT_OK_AND_ASSIGN(batch,
                         paimon::test::ReadResultCollector::CollectResultOneBatch(reader.get()));
    for (uint64_t i = 0; i < 10; i++) {
        ASSERT_EQ(reader->GetPreviousBatchFileRowId(i).value(), 40 + i);
    }
}

// WarmupLevel::NONE makes Warmup() a complete no-op: it neither starts the background decode thread
// nor warms the read-ahead cache. Reading still returns every row, starting cold on the first
// NextBatch, which lazily starts the background loop.
TEST_P(PrefetchFileBatchReaderImplTest, TestWarmupLevelNone) {
    auto [file_format, read_ahead_cache_enabled] = GetParam();
    auto data_array = PrepareArray(90);
    PrepareTestData(file_format, data_array, /*stripe_row_count=*/30, /*row_index_stride=*/10);
    auto schema = arrow::schema(fields_);
    auto reader = PreparePrefetchReader(file_format, schema.get(), /*predicate=*/nullptr,
                                        /*selection_bitmap=*/std::nullopt, /*batch_size=*/10,
                                        /*prefetch_max_parallel_num=*/3, read_ahead_cache_enabled,
                                        WarmupLevel::NONE);

    reader->Warmup();

    // Warmup() did nothing: it started no decode thread, decoded no batch and the cache issued no
    // prefetch IO.
    ASSERT_FALSE(DecodeThreadStarted(reader.get()));
    std::shared_ptr<Metrics> metrics = reader->GetReaderMetrics();
    ASSERT_OK_AND_ASSIGN(uint64_t produced_batches,
                         metrics->GetCounter(PrefetchMetrics::PRODUCED_BATCHES));
    ASSERT_EQ(produced_batches, 0);
    if (read_ahead_cache_enabled) {
        ASSERT_OK_AND_ASSIGN(uint64_t io_count,
                             metrics->GetCounter(ReadAheadCacheMetrics::IO_COUNT));
        ASSERT_EQ(io_count, 0);
    }

    ASSERT_OK_AND_ASSIGN(auto array_and_row_ids, CollectResultAndRowIds(reader.get()));
    auto expected_array = std::make_shared<arrow::ChunkedArray>(data_array);
    ASSERT_TRUE(expected_array->Equals(array_and_row_ids.first));
}

// WarmupLevel::RAW fetches the file's raw bytes into memory but does NOT start the decoder, so no
// batch is produced until the first real read. It overlaps the remote fetch while keeping memory
// lower than DECODED.
TEST_P(PrefetchFileBatchReaderImplTest, TestWarmupLevelRaw) {
    auto [file_format, read_ahead_cache_enabled] = GetParam();
    auto data_array = PrepareArray(90);
    PrepareTestData(file_format, data_array, /*stripe_row_count=*/30, /*row_index_stride=*/10);
    auto schema = arrow::schema(fields_);
    auto reader = PreparePrefetchReader(file_format, schema.get(), /*predicate=*/nullptr,
                                        /*selection_bitmap=*/std::nullopt, /*batch_size=*/10,
                                        /*prefetch_max_parallel_num=*/3, read_ahead_cache_enabled,
                                        WarmupLevel::RAW);

    reader->Warmup();
    // A second Warmup() must be a no-op: the one-shot guard prevents opening the cache round
    // twice, which would otherwise fail with "Cache has already been initialized".
    reader->Warmup();

    std::shared_ptr<Metrics> metrics = reader->GetReaderMetrics();
    // The decoder never started, so no decode thread exists and no batch has been produced yet.
    ASSERT_FALSE(DecodeThreadStarted(reader.get()));
    if (read_ahead_cache_enabled) {
        // The cache was warmed synchronously on the caller's thread, so prefetch IO was issued -
        // except for Nimble, whose reader already holds a file this small: it reads the end of a
        // file when it opens it and asks the cache for nothing it holds.
        // TestNimbleWarmupFetchesDataBeyondTheTail covers a larger Nimble file.
        ASSERT_OK_AND_ASSIGN(uint64_t io_count,
                             metrics->GetCounter(ReadAheadCacheMetrics::IO_COUNT));
        if (file_format == "nimble") {
            ASSERT_EQ(io_count, 0);
        } else {
            ASSERT_GT(io_count, 0);
        }
    }
    ASSERT_OK_AND_ASSIGN(uint64_t produced_batches,
                         metrics->GetCounter(PrefetchMetrics::PRODUCED_BATCHES));
    ASSERT_EQ(produced_batches, 0);

    // Reading returns every row: the background loop started by the first NextBatch finds the
    // cache already warmed and skips re-initializing it.
    ASSERT_OK_AND_ASSIGN(auto array_and_row_ids, CollectResultAndRowIds(reader.get()));
    auto expected_array = std::make_shared<arrow::ChunkedArray>(data_array);
    ASSERT_TRUE(expected_array->Equals(array_and_row_ids.first));
}

// RefreshReadRanges() starts a new read-range generation, and it resets the read-ahead cache right
// after CleanUp(), so the generation begins cold. The one-shot warmup guard has to be rearmed at
// the same time: otherwise every generation after the first skips its warmup and reads cold while
// the guard still claims the cache is warm.
TEST_P(PrefetchFileBatchReaderImplTest, TestWarmupCacheRearmsForNewReadRangeGeneration) {
    auto [file_format, read_ahead_cache_enabled] = GetParam();
    if (!read_ahead_cache_enabled) {
        GTEST_SKIP() << "there is no read-ahead cache to rearm";
    }
    if (file_format == "nimble") {
        GTEST_SKIP() << "a Nimble reader holds a file this small from opening it, so no warmup "
                        "issues IO; TestNimbleWarmupFetchesDataBeyondTheTail covers Nimble";
    }
    auto data_array = PrepareArray(90);
    PrepareTestData(file_format, data_array, /*stripe_row_count=*/30, /*row_index_stride=*/10);
    auto schema = arrow::schema(fields_);
    auto reader = PreparePrefetchReader(file_format, schema.get(), /*predicate=*/nullptr,
                                        /*selection_bitmap=*/std::nullopt, /*batch_size=*/10,
                                        /*prefetch_max_parallel_num=*/3, read_ahead_cache_enabled,
                                        WarmupLevel::RAW);

    // GetReaderMetrics() returns a snapshot, so it is re-read at every step.
    ASSERT_OK(reader->RefreshReadRanges());
    reader->Warmup();
    ASSERT_OK_AND_ASSIGN(uint64_t first_io_count,
                         reader->GetReaderMetrics()->GetCounter(ReadAheadCacheMetrics::IO_COUNT));
    ASSERT_GT(first_io_count, 0);

    ASSERT_OK(reader->RefreshReadRanges());
    ASSERT_OK_AND_ASSIGN(uint64_t reset_io_count,
                         reader->GetReaderMetrics()->GetCounter(ReadAheadCacheMetrics::IO_COUNT));
    ASSERT_EQ(reset_io_count, 0);

    // The new generation must be warmed again, which a stale guard would silently skip.
    reader->Warmup();
    ASSERT_OK_AND_ASSIGN(uint64_t second_io_count,
                         reader->GetReaderMetrics()->GetCounter(ReadAheadCacheMetrics::IO_COUNT));
    ASSERT_GT(second_io_count, 0);

    ASSERT_OK_AND_ASSIGN(auto array_and_row_ids, CollectResultAndRowIds(reader.get()));
    auto expected_array = std::make_shared<arrow::ChunkedArray>(data_array);
    ASSERT_TRUE(expected_array->Equals(array_and_row_ids.first));
}

#ifdef PAIMON_ENABLE_NIMBLE
// A Nimble reader reads the end of a file, 64 KiB and the metadata sections, when it opens it and
// pre-buffers only what that does not cover. In a file whose data runs well past it, a RAW warmup
// fetches the stripes of every parallel reader through the shared cache, and each new read-range
// generation warms again.
TEST_F(PrefetchFileBatchReaderImplTest, TestNimbleWarmupFetchesDataBeyondTheTail) {
    auto data_array = PrepareRandomArray(60000);
    PrepareTestData("nimble", data_array, /*stripe_row_count=*/20000, /*row_index_stride=*/20000);
    auto schema = arrow::schema(fields_);
    auto reader = PreparePrefetchReader("nimble", schema.get(), /*predicate=*/nullptr,
                                        /*selection_bitmap=*/std::nullopt, /*batch_size=*/1024,
                                        /*prefetch_max_parallel_num=*/3,
                                        /*read_ahead_cache_enabled=*/true, WarmupLevel::RAW);

    ASSERT_OK(reader->RefreshReadRanges());
    reader->Warmup();
    ASSERT_OK_AND_ASSIGN(uint64_t first_io_count,
                         reader->GetReaderMetrics()->GetCounter(ReadAheadCacheMetrics::IO_COUNT));
    ASSERT_GT(first_io_count, 0);

    ASSERT_OK(reader->RefreshReadRanges());
    ASSERT_OK_AND_ASSIGN(uint64_t reset_io_count,
                         reader->GetReaderMetrics()->GetCounter(ReadAheadCacheMetrics::IO_COUNT));
    ASSERT_EQ(reset_io_count, 0);
    reader->Warmup();
    ASSERT_OK_AND_ASSIGN(uint64_t second_io_count,
                         reader->GetReaderMetrics()->GetCounter(ReadAheadCacheMetrics::IO_COUNT));
    ASSERT_GT(second_io_count, 0);

    ASSERT_OK_AND_ASSIGN(auto array_and_row_ids, CollectResultAndRowIds(reader.get()));
    auto expected_array = std::make_shared<arrow::ChunkedArray>(data_array);
    ASSERT_TRUE(expected_array->Equals(array_and_row_ids.first));
}

// The stripe counters of a Nimble file are the file's whatever the parallelism. The prefetch reader
// drops the read ranges a selection bitmap leaves no row in before splitting the rest between its
// readers, so no reader holds the stripes it dropped, and they still count towards the total, also
// when the bitmap selects no row and every reader is left without a range.
TEST_F(PrefetchFileBatchReaderImplTest, TestNimbleStripeCountersWithSelectionBitmap) {
    auto data_array = PrepareArray(90);
    PrepareTestData("nimble", data_array, /*stripe_row_count=*/30, /*row_index_stride=*/30);
    auto schema = arrow::schema(fields_);
    struct Case {
        std::string name;
        RoaringBitmap32 bitmap;
        /// The first selected row and the number of rows, which the bitmap selects contiguously.
        int64_t first_row;
        int64_t rows;
        uint64_t stripes_after_filter;
    };
    std::vector<Case> cases;
    // No row of the stripes [0,30), [30,60), [60,90).
    cases.push_back({"empty", RoaringBitmap32(), 0, 0, 0});
    // One row of the middle stripe.
    RoaringBitmap32 partial;
    partial.Add(45);
    cases.push_back({"partial", partial, 45, 1, 1});
    RoaringBitmap32 full;
    full.AddRange(0, 90);
    cases.push_back({"full", full, 0, 90, 3});
    for (const Case& test_case : cases) {
        // Two readers leave one without a stripe, and three give each a stripe the bitmap may drop.
        for (int32_t prefetch_max_parallel_num : {2, 3}) {
            SCOPED_TRACE(test_case.name + ", parallelism " +
                         std::to_string(prefetch_max_parallel_num));
            auto reader = PreparePrefetchReader(
                "nimble", schema.get(), /*predicate=*/nullptr, test_case.bitmap,
                /*batch_size=*/10, prefetch_max_parallel_num,
                /*read_ahead_cache_enabled=*/true, WarmupLevel::DECODED);
            ASSERT_OK_AND_ASSIGN(auto array_and_row_ids, CollectResultAndRowIds(reader.get()));
            if (test_case.rows == 0) {
                ASSERT_EQ(nullptr, array_and_row_ids.first);
                ASSERT_TRUE(array_and_row_ids.second.empty());
            } else {
                auto expected_array = std::make_shared<arrow::ChunkedArray>(
                    data_array->Slice(test_case.first_row, test_case.rows));
                ASSERT_TRUE(expected_array->Equals(array_and_row_ids.first));
                ASSERT_EQ(static_cast<uint64_t>(test_case.first_row + test_case.rows - 1),
                          array_and_row_ids.second.back());
            }

            std::shared_ptr<Metrics> metrics = reader->GetReaderMetrics();
            ASSERT_OK_AND_ASSIGN(uint64_t stripes_total,
                                 metrics->GetCounter("nimble.read.stripes.total"));
            ASSERT_EQ(stripes_total, 3);
            ASSERT_OK_AND_ASSIGN(uint64_t stripes_after_filter,
                                 metrics->GetCounter("nimble.read.stripes.after-filter"));
            ASSERT_EQ(stripes_after_filter, test_case.stripes_after_filter);
        }
    }
}
#endif

// WarmupLevel::DECODED (the default) starts the background decode loop during Warmup(). Reading
// returns every row and reports produced batches, matching the behavior from before warmup levels
// existed.
TEST_P(PrefetchFileBatchReaderImplTest, TestWarmupLevelDecoded) {
    auto [file_format, read_ahead_cache_enabled] = GetParam();
    auto data_array = PrepareArray(90);
    PrepareTestData(file_format, data_array, /*stripe_row_count=*/30, /*row_index_stride=*/10);
    auto schema = arrow::schema(fields_);
    auto reader = PreparePrefetchReader(file_format, schema.get(), /*predicate=*/nullptr,
                                        /*selection_bitmap=*/std::nullopt, /*batch_size=*/10,
                                        /*prefetch_max_parallel_num=*/3, read_ahead_cache_enabled,
                                        WarmupLevel::DECODED);

    reader->Warmup();

    // The discriminating assertion: DECODED is the only level that starts the decode loop inside
    // Warmup() itself, and it must have done so before the first read. Checking produced batches
    // instead cannot tell DECODED from NONE, because the first NextBatch starts the same loop
    // lazily and every level ends up with produced_batches > 0 once the read is over.
    ASSERT_TRUE(DecodeThreadStarted(reader.get()));

    ASSERT_OK_AND_ASSIGN(auto array_and_row_ids, CollectResultAndRowIds(reader.get()));
    auto expected_array = std::make_shared<arrow::ChunkedArray>(data_array);
    ASSERT_TRUE(expected_array->Equals(array_and_row_ids.first));

    std::shared_ptr<Metrics> metrics = reader->GetReaderMetrics();
    ASSERT_OK_AND_ASSIGN(uint64_t produced_batches,
                         metrics->GetCounter(PrefetchMetrics::PRODUCED_BATCHES));
    ASSERT_GT(produced_batches, 0);
}

// The cache's stream used to be opened before the readers' streams were dispatched, which
// serialized one remote round trip ahead of all of them. They are opened together now, and this
// pins that down: the barrier needs every one of them in flight at once, so opening the cache's
// stream first would leave the others waiting on a round trip that has not been started.
TEST_F(PrefetchFileBatchReaderImplTest, TestCreateOpensAllStreamsConcurrently) {
    auto data_array = PrepareArray(101);
    const int32_t batch_size = 10;
    const int32_t prefetch_max_parallel_num = 3;
    // One stream for the cache plus one per reader.
    const uint32_t opens_needed = prefetch_max_parallel_num + 1;
    auto barrier_fs = std::make_shared<BlockingFileSystem>(std::make_shared<MockFileSystem>());
    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<BlockingFileSystem::Gate> barrier,
        barrier_fs->Barrier(BlockingFileSystem::Operation::OPEN, /*path=*/"", opens_needed));
    MockFormatReaderBuilder reader_builder(data_array, data_type_, batch_size);
    // Unlike executor_ above, this one has a thread per open: with fewer threads than opens the
    // barrier could not be reached however concurrent the dispatch is.
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Executor> executor, CreateDefaultExecutor(opens_needed));

    ASSERT_OK_AND_ASSIGN(
        auto reader,
        PrefetchFileBatchReaderImpl::Create(
            /*data_file_path=*/"", /*data_file_size=*/0, &reader_builder, barrier_fs,
            prefetch_max_parallel_num, batch_size, prefetch_max_parallel_num * 2,
            /*enable_adaptive_prefetch_strategy=*/false, executor,
            /*initialize_read_ranges=*/true, /*read_ahead_cache_enabled=*/true, CacheConfig(),
            /*enable_io_metrics=*/false, WarmupLevel::DECODED, pool_, GetArrowPool(pool_)));
    ASSERT_NE(reader, nullptr);
    ASSERT_TRUE(barrier->WaitForArrival());
}

}  // namespace paimon::test
