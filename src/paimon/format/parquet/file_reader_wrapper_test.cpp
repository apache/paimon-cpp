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

#include "paimon/format/parquet/file_reader_wrapper.h"

#include <chrono>
#include <fstream>
#include <functional>
#include <future>
#include <iterator>
#include <map>
#include <mutex>
#include <stdexcept>
#include <string>
#include <vector>

#include "arrow/api.h"
#include "arrow/array/builder_binary.h"
#include "arrow/array/builder_nested.h"
#include "arrow/array/builder_primitive.h"
#include "arrow/c/abi.h"
#include "arrow/c/bridge.h"
#include "arrow/io/caching.h"
#include "arrow/io/file.h"
#include "arrow/memory_pool.h"
#include "fmt/format.h"
#include "gtest/gtest.h"
#include "paimon/common/utils/arrow/arrow_input_stream_adapter.h"
#include "paimon/common/utils/arrow/mem_utils.h"
#include "paimon/common/utils/arrow/status_utils.h"
#include "paimon/common/utils/checked_cast.h"
#include "paimon/common/utils/path_util.h"
#include "paimon/common/utils/string_utils.h"
#include "paimon/format/parquet/parquet_field_id_converter.h"
#include "paimon/format/parquet/parquet_format_defs.h"
#include "paimon/format/parquet/parquet_format_writer.h"
#include "paimon/fs/file_system.h"
#include "paimon/fs/local/local_file_system.h"
#include "paimon/memory/memory_pool.h"
#include "paimon/predicate/literal.h"
#include "paimon/predicate/predicate_builder.h"
#include "paimon/record_batch.h"
#include "paimon/testing/utils/gated_async_input_stream.h"
#include "paimon/testing/utils/testharness.h"
#include "parquet/arrow/reader.h"
#include "parquet/arrow/writer.h"
#include "parquet/file_reader.h"
#include "parquet/metadata.h"
#include "parquet/page_index.h"
#include "parquet/properties.h"

namespace arrow {
class Array;
}  // namespace arrow

namespace paimon::parquet::test {

// Tracks positional reads (Read at offset / ReadAsync) issued through the stream.
class ReadTrackingInputStream : public InputStream {
 public:
    explicit ReadTrackingInputStream(std::shared_ptr<InputStream> input,
                                     bool fail_first_async_read = false)
        : input_(std::move(input)), fail_first_async_read_(fail_first_async_read) {}

    Status Seek(int64_t offset, SeekOrigin origin) override {
        return input_->Seek(offset, origin);
    }

    Result<int64_t> GetPos() const override {
        return input_->GetPos();
    }

    Result<int64_t> Read(char* buffer, int64_t size) override {
        return input_->Read(buffer, size);
    }

    Result<int64_t> Read(char* buffer, int64_t size, int64_t offset) override {
        RecordPositionalRead(size);
        return input_->Read(buffer, size, offset);
    }

    void ReadAsync(char* buffer, int64_t size, int64_t offset,
                   std::function<void(Status)>&& callback) override {
        RecordPositionalRead(size);
        {
            std::lock_guard<std::mutex> lock(mutex_);
            if (++async_read_calls_ == 1 && fail_first_async_read_) {
                // Exercise the synchronous exception path in Parquet prebuffering.
                throw std::runtime_error("injected prebuffer read failure");
            }
        }
        input_->ReadAsync(buffer, size, offset, std::move(callback));
    }

    Result<std::string> GetUri() const override {
        return input_->GetUri();
    }

    Result<int64_t> Length() const override {
        return input_->Length();
    }

    Status Close() override {
        return input_->Close();
    }

    int64_t GetPositionalReadBytes() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return positional_read_bytes_;
    }

    int64_t GetAsyncReadCalls() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return async_read_calls_;
    }

 private:
    void RecordPositionalRead(int64_t size) {
        std::lock_guard<std::mutex> lock(mutex_);
        positional_read_bytes_ += size;
    }

    std::shared_ptr<InputStream> input_;
    mutable std::mutex mutex_;
    int64_t positional_read_bytes_ = 0;
    int64_t async_read_calls_ = 0;
    bool fail_first_async_read_;
};

class FileReaderWrapperTest : public ::testing::Test {
 public:
    void SetUp() override {
        dir_ = paimon::test::UniqueTestDirectory::Create();
        ASSERT_TRUE(dir_);
        fs_ = std::make_shared<LocalFileSystem>();
        pool_ = GetDefaultPool();
        arrow_pool_ = GetArrowPool(pool_);
        batch_size_ = 512;
    }
    void TearDown() override {}

    std::pair<std::shared_ptr<arrow::Schema>, std::shared_ptr<arrow::DataType>> PrepareArrowSchema()
        const {
        auto string_field = arrow::field(
            "col1", arrow::utf8(),
            arrow::KeyValueMetadata::Make({ParquetFieldIdConverter::PARQUET_FIELD_ID}, {"0"}));
        auto int_field = arrow::field(
            "col2", arrow::int32(),
            arrow::KeyValueMetadata::Make({ParquetFieldIdConverter::PARQUET_FIELD_ID}, {"1"}));
        auto bool_field = arrow::field(
            "col3", arrow::boolean(),
            arrow::KeyValueMetadata::Make({ParquetFieldIdConverter::PARQUET_FIELD_ID}, {"2"}));
        auto struct_type = arrow::struct_({string_field, int_field, bool_field});
        return std::make_pair(
            arrow::schema(arrow::FieldVector({string_field, int_field, bool_field})), struct_type);
    }

    std::shared_ptr<arrow::Array> PrepareArray(const std::shared_ptr<arrow::DataType>& data_type,
                                               int32_t record_batch_size,
                                               int32_t offset = 0) const {
        arrow::StructBuilder struct_builder(
            data_type, arrow::default_memory_pool(),
            {std::make_shared<arrow::StringBuilder>(), std::make_shared<arrow::Int32Builder>(),
             std::make_shared<arrow::BooleanBuilder>()});
        auto string_builder = checked_cast<arrow::StringBuilder*>(struct_builder.field_builder(0));
        auto int_builder = checked_cast<arrow::Int32Builder*>(struct_builder.field_builder(1));
        auto bool_builder = checked_cast<arrow::BooleanBuilder*>(struct_builder.field_builder(2));
        for (int32_t i = 0 + offset; i < record_batch_size + offset; ++i) {
            EXPECT_TRUE(struct_builder.Append().ok());
            EXPECT_TRUE(string_builder->Append("str_" + std::to_string(i)).ok());
            if (i % 3 == 0) {
                // test null
                EXPECT_TRUE(int_builder->AppendNull().ok());
            } else {
                EXPECT_TRUE(int_builder->Append(i).ok());
            }
            EXPECT_TRUE(bool_builder->Append(static_cast<bool>(i % 2)).ok());
        }
        std::shared_ptr<arrow::Array> array;
        EXPECT_TRUE(struct_builder.Finish(&array).ok());
        return array;
    }

    void AddRecordBatchOnce(const std::shared_ptr<ParquetFormatWriter>& format_writer,
                            const std::shared_ptr<arrow::DataType>& struct_type,
                            int32_t record_batch_size, int32_t offset) const {
        auto array = PrepareArray(struct_type, record_batch_size, offset);
        auto arrow_array = std::make_unique<ArrowArray>();
        ASSERT_TRUE(arrow::ExportArray(*array, arrow_array.get()).ok());
        auto batch = std::make_shared<RecordBatch>(
            /*partition=*/std::map<std::string, std::string>(), /*bucket=*/-1,
            /*row_kinds=*/std::vector<RecordBatch::RowKind>(), arrow_array.get());
        ASSERT_OK(format_writer->AddBatch(batch->GetData()));
    }

    Result<std::unique_ptr<FileReaderWrapper>> PrepareReaderWrapper(
        const std::string& file_path, int64_t wrapper_batch_size = 0,
        bool enable_offset_index_cache = false) {
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<InputStream> in, fs_->Open(file_path));
        return PrepareReaderWrapperOnStream(std::move(in), wrapper_batch_size,
                                            enable_offset_index_cache);
    }

    Result<std::unique_ptr<FileReaderWrapper>> PrepareReaderWrapperOnStream(
        std::shared_ptr<InputStream> in, int64_t wrapper_batch_size = 0,
        bool enable_offset_index_cache = false,
        int64_t prefetch_budget = DEFAULT_PARQUET_READ_CACHE_OPTION_WINDOW_SIZE_LIMIT,
        std::shared_ptr<arrow::MemoryPool> input_pool = nullptr,
        arrow::io::CacheOptions cache_options = arrow::io::CacheOptions::Defaults(),
        int64_t prefetch_row_groups = DEFAULT_PARQUET_READ_CACHE_OPTION_PREFETCH_ROW_GROUPS) {
        PAIMON_ASSIGN_OR_RAISE(int64_t file_length, in->Length());
        auto input_stream = std::make_unique<ArrowInputStreamAdapter>(
            std::move(in), file_length, input_pool ? std::move(input_pool) : arrow_pool_);
        ::parquet::arrow::FileReaderBuilder file_reader_builder;
        ::parquet::ReaderProperties reader_properties;
        reader_properties.enable_buffered_stream();
        PAIMON_RETURN_NOT_OK_FROM_ARROW(
            file_reader_builder.Open(std::move(input_stream), reader_properties));

        ::parquet::ArrowReaderProperties arrow_reader_props;
        arrow_reader_props.set_pre_buffer(false);
        arrow_reader_props.set_batch_size(static_cast<int64_t>(batch_size_));
        arrow_reader_props.set_use_threads(true);
        arrow_reader_props.set_cache_options(cache_options);
        std::unique_ptr<::parquet::arrow::FileReader> file_reader;
        PAIMON_RETURN_NOT_OK_FROM_ARROW(file_reader_builder.memory_pool(arrow_pool_.get())
                                            ->properties(arrow_reader_props)
                                            ->Build(&file_reader));
        return FileReaderWrapper::Create(
            std::move(file_reader), wrapper_batch_size, enable_offset_index_cache, prefetch_budget,
            prefetch_row_groups, /*metadata_cache=*/nullptr, arrow_pool_);
    }

    void PrepareParquetFile(const std::string& file_path, int32_t row_count,
                            bool enable_page_index = false, int32_t write_batch_size = 10) {
        auto schema_pair = PrepareArrowSchema();
        const auto& arrow_schema = schema_pair.first;
        const auto& struct_type = schema_pair.second;

        ASSERT_OK_AND_ASSIGN(std::shared_ptr<OutputStream> out,
                             fs_->Create(file_path, /*overwrite=*/false));
        ::parquet::WriterProperties::Builder builder;
        builder.write_batch_size(write_batch_size);
        builder.max_row_group_length(1000);
        builder.enable_store_decimal_as_integer();
        if (enable_page_index) {
            builder.enable_write_page_index();
            builder.disable_dictionary();
            builder.data_pagesize(1);
        } else {
            builder.disable_write_page_index();
        }
        auto writer_properties = builder.build();
        ASSERT_OK_AND_ASSIGN(
            std::shared_ptr<ParquetFormatWriter> format_writer,
            ParquetFormatWriter::Create(out, arrow_schema, writer_properties,
                                        DEFAULT_PARQUET_WRITER_MAX_MEMORY_USE, arrow_pool_));

        AddRecordBatchOnce(format_writer, struct_type, /*record_batch_size=*/row_count,
                           /*offset=*/0);
        ASSERT_OK(format_writer->Flush());
        ASSERT_OK(format_writer->Finish());
        ASSERT_OK(out->Flush());
        ASSERT_OK(out->Close());
    }

 private:
    std::unique_ptr<paimon::test::UniqueTestDirectory> dir_;
    std::shared_ptr<FileSystem> fs_;
    std::shared_ptr<MemoryPool> pool_;
    std::shared_ptr<arrow::MemoryPool> arrow_pool_;
    int32_t batch_size_;
};

TEST_F(FileReaderWrapperTest, EmptyFile) {
    std::string file_path = PathUtil::JoinPath(dir_->Str(), "test.parquet");
    PrepareParquetFile(file_path, /*row_count=*/0);
    ASSERT_OK_AND_ASSIGN(auto reader_wrapper, PrepareReaderWrapper(file_path));
    ASSERT_EQ(0, reader_wrapper->GetNumberOfRows());
    ASSERT_EQ(0, reader_wrapper->GetNumberOfRowGroups());
    ASSERT_EQ(std::numeric_limits<uint64_t>::max(), reader_wrapper->GetNextRowToRead());
    ASSERT_EQ(std::numeric_limits<uint64_t>::max(),
              reader_wrapper->GetPreviousBatchFirstRowNumber().value());
    ASSERT_OK_AND_ASSIGN(auto batch, reader_wrapper->Next());
    ASSERT_EQ(0, reader_wrapper->GetPreviousBatchFirstRowNumber().value());
    ASSERT_EQ(0, reader_wrapper->GetNextRowToRead());
    ASSERT_TRUE(reader_wrapper->GetAllRowGroupRanges().empty());
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::RecordBatch> record_batch, reader_wrapper->Next());
    ASSERT_FALSE(record_batch);
}

TEST_F(FileReaderWrapperTest, NullFileReader) {
    ASSERT_NOK_WITH_MSG(FileReaderWrapper::Create(nullptr,
                                                  /*batch_size=*/0,
                                                  /*enable_offset_index_cache=*/false,
                                                  /*prefetch_budget=*/0,
                                                  /*prefetch_row_groups=*/0,
                                                  /*metadata_cache=*/nullptr,
                                                  /*pool=*/arrow_pool_),
                        "file reader wrapper create failed. file reader is nullptr");
}

TEST_F(FileReaderWrapperTest, PredicateReadsOnlyItsPageIndexesAndKeepsPayloadReadable) {
    std::string file_path = PathUtil::JoinPath(dir_->Str(), "predicate-index.parquet");
    PrepareParquetFile(file_path, /*row_count=*/1000, /*enable_page_index=*/true);
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<InputStream> input, fs_->Open(file_path));
    auto tracking_input = std::make_shared<ReadTrackingInputStream>(input);
    ASSERT_OK_AND_ASSIGN(auto reader, PrepareReaderWrapperOnStream(tracking_input));
    auto metadata = reader->GetFileReader()->parquet_reader()->metadata();
    auto index_ranges =
        ::parquet::PageIndexReader::DeterminePageIndexRangesInRowGroup(*metadata->RowGroup(0), {1});
    ASSERT_TRUE(index_ranges.column_index.has_value());
    ASSERT_TRUE(index_ranges.offset_index.has_value());
    int64_t bytes_before = tracking_input->GetPositionalReadBytes();
    ASSERT_OK_AND_ASSIGN(auto all_ranges, reader->CalculateFilteredRowRanges(0, nullptr, {}));
    ASSERT_EQ((std::vector<RowRanges::Range>{{0, 999}}), all_ranges.GetRanges());
    ASSERT_EQ(bytes_before, tracking_input->GetPositionalReadBytes());

    // Bitmap trimming can read a different projected column before predicate filtering.
    auto projected = reader->GetRowGroupPageIndexReader(0, {0});
    ASSERT_TRUE(projected);
    ASSERT_TRUE(projected->GetOffsetIndex(0));
    auto location = metadata->RowGroup(0)->ColumnChunk(0)->GetOffsetIndexLocation();
    ASSERT_TRUE(location);
    ASSERT_EQ(location->length, tracking_input->GetPositionalReadBytes() - bytes_before);
    bytes_before = tracking_input->GetPositionalReadBytes();

    auto predicate = PredicateBuilder::Equal(1, "col2", FieldType::INT, Literal(25));
    ASSERT_OK_AND_ASSIGN(auto ranges, reader->CalculateFilteredRowRanges(
                                          0, predicate, {{"col1", 0}, {"col2", 1}, {"col3", 2}}));
    ASSERT_EQ(10, ranges.RowCount());
    ASSERT_EQ(index_ranges.column_index->length + index_ranges.offset_index->length,
              tracking_input->GetPositionalReadBytes() - bytes_before);

    // The predicate's read hint must not restrict subsequent payload offset-index reads.
    ASSERT_OK(reader->PrepareForReading(
        {TargetRowGroup(/*rg_index=*/0, /*is_partially_matched=*/true, ranges)}, {0, 1, 2}));
    ASSERT_OK_AND_ASSIGN(auto batch, reader->Next());
    ASSERT_TRUE(batch);
    auto expected = PrepareArray(PrepareArrowSchema().second, /*record_batch_size=*/10,
                                 /*offset=*/20);
    auto expected_batch = arrow::RecordBatch::FromStructArray(expected);
    ASSERT_TRUE(expected_batch.ok());
    ASSERT_TRUE(batch->Equals(*expected_batch.ValueOrDie()));
    ASSERT_OK_AND_ASSIGN(auto end, reader->Next());
    ASSERT_FALSE(end);
}

TEST_F(FileReaderWrapperTest, FailedPrefetchFallsBackToOnDemandReads) {
    const std::string file_path = PathUtil::JoinPath(dir_->Str(), "prebuffer-failure.parquet");
    PrepareParquetFile(file_path, /*row_count=*/200, /*enable_page_index=*/true);
    for (bool page_filtered : {false, true}) {
        SCOPED_TRACE(page_filtered);
        for (bool fail_on_submit : {false, true}) {
            SCOPED_TRACE(fail_on_submit);
            ASSERT_OK_AND_ASSIGN(std::shared_ptr<InputStream> input, fs_->Open(file_path));
            auto gated = std::make_shared<paimon::test::GatedAsyncInputStream>(input);
            auto tracking = std::make_shared<ReadTrackingInputStream>(gated, fail_on_submit);
            ASSERT_OK_AND_ASSIGN(auto reader, PrepareReaderWrapperOnStream(tracking));
            const int32_t first_row = page_filtered ? 20 : 0;
            const int32_t row_count = page_filtered ? 10 : 200;
            const RowRanges ranges =
                page_filtered ? RowRanges(RowRanges::Range(20, 29)) : RowRanges();
            ASSERT_EQ(0, tracking->GetAsyncReadCalls());
            Status prepare =
                reader->PrepareForReading({TargetRowGroup(0, page_filtered, ranges)}, {0, 1, 2});
            if (fail_on_submit) {
                gated->ReleaseAll();
            } else {
                gated->FailAll(Status::IOError("injected asynchronous prefetch read failure"));
            }
            ASSERT_OK(prepare);
            ASSERT_GT(tracking->GetAsyncReadCalls(), 0);
            ASSERT_EQ(tracking->GetAsyncReadCalls() - (fail_on_submit ? 1 : 0),
                      gated->AsyncReadCount());

            ASSERT_OK_AND_ASSIGN(auto batch, reader->Next());
            ASSERT_TRUE(batch);
            ASSERT_OK_AND_ASSIGN(uint64_t first_row_read, reader->GetPreviousBatchFirstRowNumber());
            ASSERT_EQ(first_row, first_row_read);
            auto expected = PrepareArray(PrepareArrowSchema().second, row_count, first_row);
            auto expected_batch = arrow::RecordBatch::FromStructArray(expected);
            ASSERT_TRUE(expected_batch.ok());
            ASSERT_TRUE(batch->Equals(*expected_batch.ValueOrDie()));
            ASSERT_OK_AND_ASSIGN(auto end, reader->Next());
            ASSERT_FALSE(end);
        }
    }
}

TEST_F(FileReaderWrapperTest, BoundsProjectedInputAsRowGroupCountGrows) {
    constexpr int32_t kRowsPerGroup = 32;
    constexpr int64_t kBudget = 900 * 1024;
    constexpr int32_t kPayloadSize = 12 * 1024;
    const std::string padding(kPayloadSize, 'x');
    batch_size_ = 4;
    for (int32_t groups : {6, 30}) {
        SCOPED_TRACE(groups);
        const int32_t rows = groups * kRowsPerGroup;
        arrow::StringBuilder strings;
        arrow::Int32Builder ids;
        for (int32_t row = 0; row < rows; ++row) {
            ASSERT_TRUE(strings.Append(fmt::format("{}{:04}", padding, row)).ok());
            ASSERT_TRUE(ids.Append(row).ok());
        }
        auto schema = arrow::schema(
            {arrow::field("payload", arrow::utf8()), arrow::field("id", arrow::int32())});
        auto data =
            arrow::Table::Make(schema, {strings.Finish().ValueOrDie(), ids.Finish().ValueOrDie()});
        auto path = PathUtil::JoinPath(dir_->Str(), fmt::format("wide-{}.parquet", groups));
        auto out = arrow::io::FileOutputStream::Open(path).ValueOrDie();
        auto properties = ::parquet::WriterProperties::Builder()
                              .disable_dictionary()
                              ->disable_statistics()
                              ->build();
        ASSERT_TRUE(
            ::parquet::arrow::WriteTable(*data, arrow_pool_.get(), out, kRowsPerGroup, properties)
                .ok());
        ASSERT_TRUE(out->Close().ok());

        ASSERT_OK_AND_ASSIGN(std::shared_ptr<InputStream> input, fs_->Open(path));
        auto tracking = std::make_shared<ReadTrackingInputStream>(input);
        auto input_pool = std::make_shared<arrow::ProxyMemoryPool>(arrow::default_memory_pool());
        ASSERT_OK_AND_ASSIGN(auto reader, PrepareReaderWrapperOnStream(tracking, batch_size_, false,
                                                                       kBudget, input_pool));
        std::vector<TargetRowGroup> targets;
        for (int32_t group = 0; group < groups; ++group) {
            targets.emplace_back(group, false, RowRanges());
        }
        ASSERT_EQ(groups, reader->GetNumberOfRowGroups());
        ASSERT_OK(reader->PrepareForReadingLazy(targets, {0}));
        ASSERT_OK_AND_ASSIGN(auto ranges, reader->GetPreBufferRanges());
        int64_t projected_bytes = 0;
        for (const auto& range : ranges) {
            projected_bytes += range.second;
        }
        ASSERT_GT(projected_bytes, 2 * kBudget);

        int64_t input_bytes_at_open = input_pool->bytes_allocated();
        int64_t bytes_before_scan = tracking->GetPositionalReadBytes();
        using Clock = std::chrono::steady_clock;
        Clock::duration scan_time{};
        auto read_batch = [&]() {
            auto start = Clock::now();
            auto result = reader->Next();
            scan_time += Clock::now() - start;
            return result;
        };
        ASSERT_OK_AND_ASSIGN(auto first, read_batch());
        ASSERT_NE(nullptr, first);
        auto first_batch_time = scan_time;
        ASSERT_EQ(2, tracking->GetAsyncReadCalls());
        std::shared_ptr<arrow::RecordBatch> batch = first;
        int64_t rows_read = 0;
        while (batch) {
            ASSERT_EQ(1, batch->num_columns());
            ASSERT_OK_AND_ASSIGN(uint64_t first_row, reader->GetPreviousBatchFirstRowNumber());
            ASSERT_EQ(rows_read, first_row);
            ASSERT_TRUE(batch->column(0)->Equals(
                data->column(0)->chunk(0)->Slice(rows_read, batch->num_rows())));
            rows_read += batch->num_rows();
            ASSERT_OK_AND_ASSIGN(batch, read_batch());
        }
        ASSERT_EQ(rows, rows_read);
        ASSERT_EQ(groups, tracking->GetAsyncReadCalls());
        const int64_t physical_bytes = tracking->GetPositionalReadBytes() - bytes_before_scan;
        ASSERT_EQ(projected_bytes, physical_bytes);
        ASSERT_EQ(input_bytes_at_open, input_pool->bytes_allocated());
        ASSERT_LE(input_pool->max_memory(), kBudget);
        ASSERT_OK(reader->Close());
        reader.reset();
        ASSERT_EQ(0, input_pool->bytes_allocated());
        ASSERT_TRUE(first->column(0)->Equals(data->column(0)->chunk(0)->Slice(0, batch_size_)));

        RecordProperty(
            fmt::format("first_batch_us_{}_groups", groups),
            std::to_string(
                std::chrono::duration_cast<std::chrono::microseconds>(first_batch_time).count()));
        RecordProperty(fmt::format("scan_mib_per_second_{}_groups", groups),
                       fmt::format("{:.2f}", physical_bytes / (1024.0 * 1024.0) /
                                                 std::chrono::duration<double>(scan_time).count()));
        RecordProperty(fmt::format("physical_bytes_{}_groups", groups),
                       std::to_string(physical_bytes));
        RecordProperty(fmt::format("peak_input_bytes_{}_groups", groups),
                       std::to_string(input_pool->max_memory()));
    }
}

TEST_F(FileReaderWrapperTest, SeeksAndClosesAcrossPrefetchWindows) {
    std::string file_path = PathUtil::JoinPath(dir_->Str(), "seek-prefetch.parquet");
    PrepareParquetFile(file_path, 9000, true);
    const std::vector<TargetRowGroup> targets{
        TargetRowGroup(0, false, RowRanges()), TargetRowGroup(3, false, RowRanges()),
        TargetRowGroup(5, true, RowRanges(RowRanges::Range(20, 29))),
        TargetRowGroup(7, false, RowRanges()), TargetRowGroup(8, false, RowRanges())};
    constexpr int64_t kBudget = 24 * 1024;
    for (bool lazy : {false, true}) {
        SCOPED_TRACE(lazy);
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<InputStream> input, fs_->Open(file_path));
        auto tracking = std::make_shared<ReadTrackingInputStream>(input);
        auto cache_options = arrow::io::CacheOptions::Defaults();
        cache_options.lazy = lazy;
        ASSERT_OK_AND_ASSIGN(auto reader,
                             PrepareReaderWrapperOnStream(tracking, /*wrapper_batch_size=*/4, false,
                                                          kBudget, nullptr, cache_options));
        ASSERT_OK(reader->PrepareForReadingLazy(targets, {0}));
        ASSERT_OK(reader->ApplyReadRanges({{0, 1000}, {5000, 6000}, {7000, 8000}, {8000, 9000}}));
        ASSERT_OK_AND_ASSIGN(auto first, reader->Next());
        ASSERT_NE(nullptr, first);
        ASSERT_EQ(0, reader->GetPreviousBatchFirstRowNumber().value());
        const int64_t initial_reads = lazy ? 1 : 2;
        ASSERT_EQ(initial_reads, tracking->GetAsyncReadCalls());

        ASSERT_OK(reader->SeekToRow(0));
        ASSERT_OK_AND_ASSIGN(auto active, reader->Next());
        ASSERT_NE(nullptr, active);
        ASSERT_TRUE(active->Equals(*first));
        ASSERT_EQ(initial_reads, tracking->GetAsyncReadCalls());

        ASSERT_OK(reader->SeekToRow(3000));
        ASSERT_EQ(5000, reader->GetNextRowToRead());
        ASSERT_OK_AND_ASSIGN(auto filtered, reader->Next());
        ASSERT_NE(nullptr, filtered);
        ASSERT_EQ(5020, reader->GetPreviousBatchFirstRowNumber().value());
        ASSERT_EQ(4, filtered->num_rows());
        ASSERT_EQ(initial_reads + 1, tracking->GetAsyncReadCalls());

        ASSERT_OK(reader->SeekToRow(8000));
        ASSERT_OK_AND_ASSIGN(auto last, reader->Next());
        ASSERT_NE(nullptr, last);
        ASSERT_EQ(8000, reader->GetPreviousBatchFirstRowNumber().value());
        ASSERT_EQ(initial_reads + 2, tracking->GetAsyncReadCalls());

        ASSERT_OK(reader->SeekToRow(5000));
        ASSERT_OK_AND_ASSIGN(auto filtered_again, reader->Next());
        ASSERT_NE(nullptr, filtered_again);
        ASSERT_TRUE(filtered_again->Equals(*filtered));
        ASSERT_EQ(5020, reader->GetPreviousBatchFirstRowNumber().value());
        ASSERT_EQ(lazy ? 4 : 6, tracking->GetAsyncReadCalls());

        ASSERT_OK(reader->SeekToRow(0));
        ASSERT_OK_AND_ASSIGN(auto restarted, reader->Next());
        ASSERT_NE(nullptr, restarted);
        ASSERT_TRUE(restarted->Equals(*first));
        ASSERT_EQ(0, reader->GetPreviousBatchFirstRowNumber().value());
        const int64_t calls = tracking->GetAsyncReadCalls();
        ASSERT_OK(reader->Close());
        ASSERT_EQ(calls, tracking->GetAsyncReadCalls());
        ASSERT_OK_AND_ASSIGN(auto end, reader->Next());
        ASSERT_FALSE(end);
        ASSERT_EQ("str_5020",
                  checked_cast<const arrow::StringArray&>(*filtered->column(0)).GetString(0));
    }
}

TEST_F(FileReaderWrapperTest, PrefetchesOversizedCurrentRowGroupWithoutLookahead) {
    std::string file_path = PathUtil::JoinPath(dir_->Str(), "oversized-prefetch.parquet");
    PrepareParquetFile(file_path, 4000, true);
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<InputStream> input, fs_->Open(file_path));
    auto tracking = std::make_shared<ReadTrackingInputStream>(input);
    constexpr int64_t kBudget = 1024;
    ASSERT_OK_AND_ASSIGN(auto reader,
                         PrepareReaderWrapperOnStream(tracking, batch_size_, false, kBudget));
    ASSERT_OK(reader->PrepareForReadingLazy(
        {TargetRowGroup(0, false, RowRanges()),
         TargetRowGroup(1, true, RowRanges(RowRanges::Range(20, 299))),
         TargetRowGroup(2, true, RowRanges(RowRanges::Range(0, 9))),
         TargetRowGroup(3, true, RowRanges(RowRanges::Range(0, 9)))},
        {0}));
    const std::vector<std::pair<uint64_t, int64_t>> expected_batches{
        {0, 512}, {512, 488}, {1020, 280}, {2000, 10}, {3000, 10}};
    int64_t async_calls_after_rg0 = 0;
    int64_t async_calls_after_rg1 = 0;
    int64_t async_calls_after_rg2 = 0;
    for (size_t i = 0; i < expected_batches.size(); ++i) {
        const auto& [first_row, rows] = expected_batches[i];
        SCOPED_TRACE(first_row);
        ASSERT_OK_AND_ASSIGN(auto batch, reader->Next());
        ASSERT_NE(nullptr, batch);
        ASSERT_EQ(rows, batch->num_rows());
        ASSERT_EQ(first_row, reader->GetPreviousBatchFirstRowNumber().value());
        if (i == 0) {
            async_calls_after_rg0 = tracking->GetAsyncReadCalls();
            ASSERT_EQ(1, async_calls_after_rg0);
        } else if (i == 1) {
            ASSERT_EQ(async_calls_after_rg0, tracking->GetAsyncReadCalls());
        } else if (i == 2) {
            async_calls_after_rg1 = tracking->GetAsyncReadCalls();
            ASSERT_GT(async_calls_after_rg1, async_calls_after_rg0);
        } else if (i == 3) {
            async_calls_after_rg2 = tracking->GetAsyncReadCalls();
            ASSERT_EQ(async_calls_after_rg1 + 2, async_calls_after_rg2);
        } else if (i == 4) {
            ASSERT_EQ(async_calls_after_rg2, tracking->GetAsyncReadCalls());
        }
        const auto& strings = checked_cast<const arrow::StringArray&>(*batch->column(0));
        for (int64_t row = 0; row < rows; ++row) {
            ASSERT_EQ(fmt::format("str_{}", first_row + row), strings.GetString(row));
        }
    }
    ASSERT_OK_AND_ASSIGN(auto end, reader->Next());
    ASSERT_FALSE(end);

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<InputStream> seek_input, fs_->Open(file_path));
    auto seek_tracking = std::make_shared<ReadTrackingInputStream>(seek_input);
    ASSERT_OK_AND_ASSIGN(auto seek_reader,
                         PrepareReaderWrapperOnStream(seek_tracking, batch_size_, false, kBudget));
    ASSERT_OK(
        seek_reader->PrepareForReading({TargetRowGroup(0, true, RowRanges(RowRanges::Range(0, 9))),
                                        TargetRowGroup(1, false, RowRanges())},
                                       {0}));
    ASSERT_EQ(1, seek_tracking->GetAsyncReadCalls());
    ASSERT_OK(seek_reader->SeekToRow(1000));
    ASSERT_OK_AND_ASSIGN(auto oversized_batch, seek_reader->Next());
    ASSERT_NE(nullptr, oversized_batch);
    ASSERT_EQ(512, oversized_batch->num_rows());
    ASSERT_EQ(1000, seek_reader->GetPreviousBatchFirstRowNumber().value());
    ASSERT_EQ(2, seek_tracking->GetAsyncReadCalls());
}

TEST_F(FileReaderWrapperTest, PrefetchRowGroupsControlsLookahead) {
    std::string file_path = PathUtil::JoinPath(dir_->Str(), "lookahead-prefetch.parquet");
    PrepareParquetFile(file_path, 6000);
    const std::vector<TargetRowGroup> targets{
        TargetRowGroup(0, false, RowRanges()), TargetRowGroup(1, false, RowRanges()),
        TargetRowGroup(2, false, RowRanges()), TargetRowGroup(3, false, RowRanges()),
        TargetRowGroup(4, false, RowRanges()), TargetRowGroup(5, false, RowRanges())};

    {
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<InputStream> input, fs_->Open(file_path));
        ASSERT_NOK_WITH_MSG(
            PrepareReaderWrapperOnStream(input, batch_size_, false,
                                         DEFAULT_PARQUET_READ_CACHE_OPTION_WINDOW_SIZE_LIMIT,
                                         nullptr, arrow::io::CacheOptions::Defaults(),
                                         /*prefetch_row_groups=*/-1),
            "FileReaderWrapper requires explicit, bounded pre-buffering");
    }

    {
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<InputStream> input, fs_->Open(file_path));
        auto tracking = std::make_shared<ReadTrackingInputStream>(input);
        ASSERT_OK_AND_ASSIGN(auto reader, PrepareReaderWrapperOnStream(
                                              tracking, batch_size_, false, /*prefetch_budget=*/0,
                                              nullptr, arrow::io::CacheOptions::Defaults(),
                                              /*prefetch_row_groups=*/2));
        ASSERT_OK(reader->PrepareForReading(targets, {0}));
        ASSERT_EQ(0, tracking->GetAsyncReadCalls());
        int64_t total_rows = 0;
        while (true) {
            ASSERT_OK_AND_ASSIGN(auto batch, reader->Next());
            if (!batch) {
                break;
            }
            total_rows += batch->num_rows();
        }
        ASSERT_EQ(6000, total_rows);
        ASSERT_EQ(0, tracking->GetAsyncReadCalls());
    }

    for (int64_t lookahead : {int64_t{0}, int64_t{1}, int64_t{3}}) {
        SCOPED_TRACE(lookahead);
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<InputStream> input, fs_->Open(file_path));
        auto tracking = std::make_shared<ReadTrackingInputStream>(input);
        ASSERT_OK_AND_ASSIGN(
            auto reader,
            PrepareReaderWrapperOnStream(tracking, batch_size_, false,
                                         DEFAULT_PARQUET_READ_CACHE_OPTION_WINDOW_SIZE_LIMIT,
                                         nullptr, arrow::io::CacheOptions::Defaults(), lookahead));
        ASSERT_OK(reader->PrepareForReading(targets, {0}));
        ASSERT_EQ(1 + lookahead, tracking->GetAsyncReadCalls());

        int64_t total_rows = 0;
        while (true) {
            ASSERT_OK_AND_ASSIGN(auto batch, reader->Next());
            if (!batch) {
                break;
            }
            ASSERT_EQ(static_cast<uint64_t>(total_rows),
                      reader->GetPreviousBatchFirstRowNumber().value());
            total_rows += batch->num_rows();
        }
        ASSERT_EQ(6000, total_rows);
        ASSERT_EQ(6, tracking->GetAsyncReadCalls());
    }

    {
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<InputStream> input, fs_->Open(file_path));
        auto tracking = std::make_shared<ReadTrackingInputStream>(input);
        ASSERT_OK_AND_ASSIGN(auto probe, PrepareReaderWrapper(file_path));
        ASSERT_OK(probe->PrepareForReadingLazy(targets, {0}));
        ASSERT_OK_AND_ASSIGN(auto ranges, probe->GetPreBufferRanges());
        ASSERT_EQ(6, ranges.size());
        const auto two_group_budget = static_cast<int64_t>(ranges[0].second + ranges[1].second);
        ASSERT_OK_AND_ASSIGN(auto reader, PrepareReaderWrapperOnStream(
                                              tracking, batch_size_, false, two_group_budget,
                                              nullptr, arrow::io::CacheOptions::Defaults(),
                                              /*prefetch_row_groups=*/5));
        ASSERT_OK(reader->PrepareForReading(targets, {0}));
        ASSERT_EQ(2, tracking->GetAsyncReadCalls());
    }
}

TEST_F(FileReaderWrapperTest, IncludesInFlightReadsAndCoalescedGapsInPrefetchBudget) {
    constexpr int64_t kArrowBufferAlignment = 64;
    std::string path = PathUtil::JoinPath(dir_->Str(), "prefetch-gap.parquet");
    PrepareParquetFile(path, 2000);
    const std::vector<TargetRowGroup> targets{TargetRowGroup(0, false, RowRanges()),
                                              TargetRowGroup(1, false, RowRanges())};
    const std::vector<int32_t> columns{0, 2};
    ASSERT_OK_AND_ASSIGN(auto metadata_reader, PrepareReaderWrapper(path));
    ASSERT_OK(metadata_reader->PrepareForReadingLazy(targets, columns));
    ASSERT_OK_AND_ASSIGN(auto ranges, metadata_reader->GetPreBufferRanges());
    ASSERT_EQ(4, ranges.size());
    const int64_t projected_bytes = ranges[0].second + ranges[1].second;
    const uint64_t first_chunk_end = ranges[0].first + ranges[0].second;
    ASSERT_GT(ranges[1].first, first_chunk_end);
    const int64_t gap = ranges[1].first - first_chunk_end;
    auto cache_options = arrow::io::CacheOptions::Defaults();
    ASSERT_LE(gap, cache_options.hole_size_limit);

    for (int64_t budget : {int64_t{1}, projected_bytes, projected_bytes + gap}) {
        SCOPED_TRACE(budget);
        const int64_t expected_bytes =
            budget == projected_bytes ? projected_bytes : projected_bytes + gap;
        const int32_t expected_reads = budget == projected_bytes ? 2 : 1;
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<InputStream> input, fs_->Open(path));
        auto tracking = std::make_shared<ReadTrackingInputStream>(input);
        auto gated = std::make_shared<paimon::test::GatedAsyncInputStream>(tracking);
        auto input_pool = std::make_shared<arrow::ProxyMemoryPool>(arrow::default_memory_pool());
        ASSERT_OK_AND_ASSIGN(auto reader, PrepareReaderWrapperOnStream(gated, batch_size_, false,
                                                                       budget, input_pool));
        const int64_t before_prefetch = tracking->GetPositionalReadBytes();
        const int64_t memory_before_prefetch = input_pool->bytes_allocated();
        Status prepare = reader->PrepareForReading(targets, columns);
        const int32_t submitted_reads = gated->AsyncReadCount();
        const int64_t before_completion = tracking->GetPositionalReadBytes();
        const int64_t in_flight_bytes = input_pool->bytes_allocated() - memory_before_prefetch;
        gated->ReleaseAllKeepingCallbacks();
        ASSERT_OK(prepare);
        ASSERT_EQ(before_prefetch, before_completion);
        ASSERT_EQ(expected_reads, submitted_reads);
        ASSERT_GE(in_flight_bytes, expected_bytes);
        ASSERT_LT(in_flight_bytes, expected_bytes + submitted_reads * kArrowBufferAlignment);
        ASSERT_EQ(expected_bytes, tracking->GetPositionalReadBytes() - before_prefetch);
        ASSERT_OK(reader->Close());
        reader.reset();
        EXPECT_EQ(0, input_pool->bytes_allocated());
        gated->DropCompletedCallbacks();
    }
}

TEST_F(FileReaderWrapperTest, CloseWaitsForInFlightReadsAfterPrefetchError) {
    std::string path = PathUtil::JoinPath(dir_->Str(), "close-pending.parquet");
    PrepareParquetFile(path, 1000);
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<InputStream> input, fs_->Open(path));
    auto gated = std::make_shared<paimon::test::GatedAsyncInputStream>(input);
    auto tracking =
        std::make_shared<ReadTrackingInputStream>(gated, /*fail_first_async_read=*/true);
    auto cache_options = arrow::io::CacheOptions::Defaults();
    cache_options.hole_size_limit = 0;
    cache_options.range_size_limit = 1;
    ASSERT_OK_AND_ASSIGN(
        auto reader, PrepareReaderWrapperOnStream(tracking, batch_size_, false, 64 * 1024, nullptr,
                                                  cache_options));
    Status prepare = reader->PrepareForReading({TargetRowGroup(0, false, RowRanges())}, {0, 2});
    std::promise<void> close_started;
    auto close = std::async(std::launch::async, [&]() {
        close_started.set_value();
        return reader->Close();
    });
    close_started.get_future().wait();
    auto close_state = close.wait_for(std::chrono::milliseconds(20));
    gated->ReleaseAll();
    ASSERT_OK(close.get());
    ASSERT_OK(prepare);
    ASSERT_EQ(2, tracking->GetAsyncReadCalls());
    ASSERT_EQ(1, gated->AsyncReadCount());
    ASSERT_EQ(std::future_status::timeout, close_state);
}

TEST_F(FileReaderWrapperTest, ReusesParsedOffsetIndexesWithinFileReader) {
    std::string file_path = PathUtil::JoinPath(dir_->Str(), "parsed-index.parquet");
    PrepareParquetFile(file_path, /*row_count=*/2000, /*enable_page_index=*/true);
    ASSERT_OK_AND_ASSIGN(auto uncached_reader, PrepareReaderWrapper(file_path));
    auto uncached = uncached_reader->GetRowGroupPageIndexReader(0, {0});
    ASSERT_TRUE(uncached);
    auto first_uncached = uncached->GetOffsetIndex(0);
    ASSERT_NE(first_uncached, uncached->GetOffsetIndex(0));
    ASSERT_OK_AND_ASSIGN(auto reader, PrepareReaderWrapper(file_path, 0, true));
    std::weak_ptr<::parquet::OffsetIndex> released_index;
    {
        auto first = reader->GetRowGroupPageIndexReader(0, {0, 1, 2});
        auto second = reader->GetRowGroupPageIndexReader(1, {0, 1, 2});
        ASSERT_TRUE(first);
        ASSERT_TRUE(second);
        ASSERT_NE(first, second);
        for (int32_t col = 0; col < 3; ++col) {
            auto offset = first->GetOffsetIndex(col);
            ASSERT_TRUE(offset);
            ASSERT_EQ(offset, first->GetOffsetIndex(col));
            ASSERT_NE(offset, second->GetOffsetIndex(col));
            released_index = offset;
        }
        ASSERT_THROW(first->GetOffsetIndex(-1), ::parquet::ParquetException);
        ASSERT_THROW(first->GetColumnIndex(100), ::parquet::ParquetException);
        ASSERT_TRUE(first->GetOffsetIndex(0));
    }
    ASSERT_FALSE(released_index.expired());
    reader.reset();
    ASSERT_TRUE(released_index.expired());
}

TEST_F(FileReaderWrapperTest, Simple) {
    std::string file_path = PathUtil::JoinPath(dir_->Str(), "test.parquet");
    PrepareParquetFile(file_path, /*row_count=*/5500);
    ASSERT_OK_AND_ASSIGN(auto reader_wrapper, PrepareReaderWrapper(file_path));
    ASSERT_EQ(5500, reader_wrapper->GetNumberOfRows());
    ASSERT_EQ(6, reader_wrapper->GetNumberOfRowGroups());
    ASSERT_EQ(std::numeric_limits<uint64_t>::max(), reader_wrapper->GetNextRowToRead());
    ASSERT_EQ(std::numeric_limits<uint64_t>::max(),
              reader_wrapper->GetPreviousBatchFirstRowNumber().value());
    std::vector<std::pair<uint64_t, uint64_t>> expected_all_row_group_ranges = {
        {0, 1000}, {1000, 2000}, {2000, 3000}, {3000, 4000}, {4000, 5000}, {5000, 5500}};
    ASSERT_EQ(expected_all_row_group_ranges, reader_wrapper->GetAllRowGroupRanges());
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::RecordBatch> record_batch, reader_wrapper->Next());
    ASSERT_TRUE(record_batch);
    ASSERT_EQ(512, record_batch->num_rows());
    ASSERT_EQ(512, reader_wrapper->GetNextRowToRead());
    ASSERT_EQ(0, reader_wrapper->GetPreviousBatchFirstRowNumber().value());
    ASSERT_OK_AND_ASSIGN(record_batch, reader_wrapper->Next());
    ASSERT_TRUE(record_batch);
    ASSERT_EQ(488, record_batch->num_rows());
    ASSERT_EQ(1000, reader_wrapper->GetNextRowToRead());
    ASSERT_EQ(512, reader_wrapper->GetPreviousBatchFirstRowNumber().value());
    ASSERT_OK_AND_ASSIGN(record_batch, reader_wrapper->Next());
    ASSERT_TRUE(record_batch);
    ASSERT_EQ(512, record_batch->num_rows());
    ASSERT_EQ(1512, reader_wrapper->GetNextRowToRead());
    ASSERT_EQ(1000, reader_wrapper->GetPreviousBatchFirstRowNumber().value());
    ASSERT_NOK_WITH_MSG(reader_wrapper->SeekToRow(1001),
                        "should not be in the middle of readable range");
    ASSERT_OK(reader_wrapper->SeekToRow(1000));
    ASSERT_OK_AND_ASSIGN(record_batch, reader_wrapper->Next());
    ASSERT_TRUE(record_batch);
    ASSERT_EQ(512, record_batch->num_rows());
    ASSERT_EQ(1512, reader_wrapper->GetNextRowToRead());
    ASSERT_EQ(1000, reader_wrapper->GetPreviousBatchFirstRowNumber().value());

    ASSERT_OK(reader_wrapper->SeekToRow(5600));
    ASSERT_EQ(5500, reader_wrapper->GetNextRowToRead());
    ASSERT_EQ(6, reader_wrapper->current_row_group_idx_);
    ASSERT_EQ(1000, reader_wrapper->GetPreviousBatchFirstRowNumber().value());
    ASSERT_OK_AND_ASSIGN(record_batch, reader_wrapper->Next());
    ASSERT_FALSE(record_batch);
    ASSERT_EQ(5500, reader_wrapper->GetNextRowToRead());
    ASSERT_EQ(5500, reader_wrapper->GetPreviousBatchFirstRowNumber().value());
}

TEST_F(FileReaderWrapperTest, SkipsEmptyRowGroups) {
    const auto schema_pair = PrepareArrowSchema();
    const auto& schema = schema_pair.first;
    const auto& struct_type = schema_pair.second;
    auto data = arrow::RecordBatch::FromStructArray(PrepareArray(struct_type, 4)).ValueOrDie();
    auto write_file = [&](const std::string& path, const std::vector<int64_t>& row_counts) {
        auto output = arrow::io::FileOutputStream::Open(path).ValueOrDie();
        auto writer =
            ::parquet::arrow::FileWriter::Open(*schema, arrow_pool_.get(), output).ValueOrDie();
        int64_t offset = 0;
        for (int64_t row_count : row_counts) {
            ASSERT_OK(ToPaimonStatus(writer->NewBufferedRowGroup()));
            if (row_count > 0) {
                ASSERT_OK(
                    ToPaimonStatus(writer->WriteRecordBatch(*data->Slice(offset, row_count))));
                offset += row_count;
            }
        }
        ASSERT_OK(ToPaimonStatus(writer->Close()));
        ASSERT_OK(ToPaimonStatus(output->Close()));
    };

    const std::string file_path = PathUtil::JoinPath(dir_->Str(), "empty-row-groups.parquet");
    ASSERT_NO_FATAL_FAILURE(write_file(file_path, {0, 2, 0, 2, 0}));

    ASSERT_OK_AND_ASSIGN(auto reader, PrepareReaderWrapper(file_path));
    const std::vector<std::pair<uint64_t, uint64_t>> expected_ranges = {
        {0, 0}, {0, 2}, {2, 2}, {2, 4}, {4, 4}};
    ASSERT_EQ(expected_ranges, reader->GetAllRowGroupRanges());
    for (int64_t first_row : {0, 2}) {
        ASSERT_OK_AND_ASSIGN(auto batch, reader->Next());
        ASSERT_TRUE(batch);
        ASSERT_TRUE(batch->Equals(*data->Slice(first_row, 2)));
        ASSERT_EQ(first_row, reader->GetPreviousBatchFirstRowNumber().value());
        ASSERT_EQ(first_row + 2, reader->GetNextRowToRead());
    }
    ASSERT_OK_AND_ASSIGN(auto end, reader->Next());
    ASSERT_FALSE(end);

    ASSERT_OK(reader->SeekToRow(2));
    ASSERT_OK_AND_ASSIGN(auto seeked_batch, reader->Next());
    ASSERT_TRUE(seeked_batch);
    ASSERT_TRUE(seeked_batch->Equals(*data->Slice(2, 2)));
    ASSERT_EQ(2, reader->GetPreviousBatchFirstRowNumber().value());
    ASSERT_EQ(4, reader->GetNextRowToRead());
    ASSERT_OK_AND_ASSIGN(end, reader->Next());
    ASSERT_FALSE(end);

    TargetRowGroups all_groups;
    for (int32_t i = 0; i < 5; ++i) {
        all_groups.emplace_back(i, /*is_partially_matched=*/false, RowRanges());
    }
    ASSERT_OK(reader->PrepareForReading(all_groups, {0, 1, 2}));
    for (int64_t first_row : {0, 2}) {
        ASSERT_OK_AND_ASSIGN(auto batch, reader->Next());
        ASSERT_TRUE(batch);
        ASSERT_TRUE(batch->Equals(*data->Slice(first_row, 2)));
        ASSERT_EQ(first_row, reader->GetPreviousBatchFirstRowNumber().value());
        ASSERT_EQ(first_row + 2, reader->GetNextRowToRead());
    }
    ASSERT_OK_AND_ASSIGN(end, reader->Next());
    ASSERT_FALSE(end);

    ASSERT_OK(reader->PrepareForReadingLazy(all_groups, {0, 1, 2}));
    ASSERT_OK(reader->SeekToRow(2));
    ASSERT_OK_AND_ASSIGN(seeked_batch, reader->Next());
    ASSERT_TRUE(seeked_batch);
    ASSERT_TRUE(seeked_batch->Equals(*data->Slice(2, 2)));
    ASSERT_EQ(2, reader->GetPreviousBatchFirstRowNumber().value());
    ASSERT_EQ(4, reader->GetNextRowToRead());
    ASSERT_OK_AND_ASSIGN(end, reader->Next());
    ASSERT_FALSE(end);

    auto batch_reader = reader->GetFileReader()->GetRecordBatchReader({0, 1, 2, 3, 4});
    ASSERT_TRUE(batch_reader.ok()) << batch_reader.status().ToString();
    for (int64_t first_row : {0, 2}) {
        auto batch = (*batch_reader)->Next();
        ASSERT_TRUE(batch.ok()) << batch.status().ToString();
        ASSERT_TRUE(*batch);
        ASSERT_TRUE((*batch)->Equals(*data->Slice(first_row, 2)));
    }
    auto batch_end = (*batch_reader)->Next();
    ASSERT_TRUE(batch_end.ok()) << batch_end.status().ToString();
    ASSERT_FALSE(*batch_end);

    auto empty_only_reader = reader->GetFileReader()->GetRecordBatchReader({0, 2, 4});
    ASSERT_TRUE(empty_only_reader.ok()) << empty_only_reader.status().ToString();
    auto empty_only_end = (*empty_only_reader)->Next();
    ASSERT_TRUE(empty_only_end.ok()) << empty_only_end.status().ToString();
    ASSERT_FALSE(*empty_only_end);

    const std::string empty_file_path =
        PathUtil::JoinPath(dir_->Str(), "only-empty-row-groups.parquet");
    ASSERT_NO_FATAL_FAILURE(write_file(empty_file_path, {0, 0}));
    ASSERT_OK_AND_ASSIGN(auto empty_wrapper, PrepareReaderWrapper(empty_file_path));
    const std::vector<std::pair<uint64_t, uint64_t>> expected_empty_ranges = {{0, 0}, {0, 0}};
    ASSERT_EQ(expected_empty_ranges, empty_wrapper->GetAllRowGroupRanges());
    ASSERT_EQ(0, empty_wrapper->GetNumberOfRows());
    ASSERT_OK_AND_ASSIGN(auto empty_wrapper_end, empty_wrapper->Next());
    ASSERT_FALSE(empty_wrapper_end);
    ASSERT_EQ(0, empty_wrapper->GetNextRowToRead());
}

/// The prefetch framework always issues SeekToRow right after SetReadRanges, while the
/// wrapper is still uninitialized (before the first Next()). That seek must not build
/// the arrow batch reader eagerly: building it once in SeekToRow and again in
/// PrepareForReading makes the arrow reader request every column chunk twice (2x read
/// amplification). The deferred construction must also honor the seeked start position.
TEST_F(FileReaderWrapperTest, SeekBeforeInitIssuesNoReadsAndStartsAtSeekPosition) {
    std::string file_path = PathUtil::JoinPath(dir_->Str(), "seek_before_init.parquet");
    PrepareParquetFile(file_path, /*row_count=*/5500);

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<InputStream> in, fs_->Open(file_path));
    auto tracking_stream = std::make_shared<ReadTrackingInputStream>(std::move(in));
    auto* tracking = tracking_stream.get();
    ASSERT_OK_AND_ASSIGN(auto reader_wrapper,
                         PrepareReaderWrapperOnStream(std::move(tracking_stream)));
    ASSERT_EQ(6, reader_wrapper->GetNumberOfRowGroups());

    // Baseline: only metadata reads happened so far (footer etc. during Open/Build).
    int64_t baseline_read_bytes = tracking->GetPositionalReadBytes();

    // Seek to the start of RG2 while still uninitialized. This must only record the
    // position, not build a batch reader that would eagerly read column chunks.
    ASSERT_OK(reader_wrapper->SeekToRow(2000));
    ASSERT_EQ(2000, reader_wrapper->GetNextRowToRead());
    ASSERT_EQ(baseline_read_bytes, tracking->GetPositionalReadBytes());

    // The first Next() performs the single deferred initialization at the seeked position.
    int64_t total_rows = 0;
    bool checked_first_batch = false;
    while (true) {
        ASSERT_OK_AND_ASSIGN(auto batch, reader_wrapper->Next());
        if (!batch) {
            break;
        }
        if (!checked_first_batch) {
            ASSERT_EQ(2000, reader_wrapper->GetPreviousBatchFirstRowNumber().value());
            checked_first_batch = true;
        }
        total_rows += batch->num_rows();
    }
    // RG2..RG5 cover rows [2000, 5500).
    ASSERT_EQ(3500, total_rows);
    ASSERT_EQ(5500, reader_wrapper->GetNextRowToRead());
}

/// Regression: when batch_size_ is 0 (the default) and a row group is consumed via
/// the page-filtered streaming path, we must not pass 0 to TableBatchReader::set_chunksize
/// — that would make ReadNext spin forever on zero-row batches. The wrapper now
/// translates 0 to int64_max so the reader produces one batch covering all matched rows.
TEST_F(FileReaderWrapperTest, PageFilteredZeroBatchSizeDoesNotHang) {
    std::string file_path = PathUtil::JoinPath(dir_->Str(), "page_zero_batch.parquet");
    PrepareParquetFile(file_path, /*row_count=*/200, /*enable_page_index=*/true);
    ASSERT_OK_AND_ASSIGN(auto reader_wrapper, PrepareReaderWrapper(file_path));
    ASSERT_EQ(1, reader_wrapper->GetNumberOfRowGroups());

    // Inject a per-RG RowRanges to drive the page-filtered streaming path. Two non-
    // contiguous ranges keep the test honest about RowRanges semantics; the actual
    // numbers don't matter as long as their total falls inside the row group.
    RowRanges rr({RowRanges::Range(0, 49), RowRanges::Range(100, 149)});

    std::vector<int32_t> all_columns = {0, 1, 2};
    ASSERT_OK(reader_wrapper->PrepareForReading(
        {TargetRowGroup(/*rg_index=*/0, /*is_partially_matched=*/true, /*ranges=*/rr)},
        all_columns));
    int64_t total = 0;
    int64_t batch_count = 0;
    while (true) {
        ASSERT_OK_AND_ASSIGN(auto batch, reader_wrapper->Next());
        if (!batch) break;
        total += batch->num_rows();
        ++batch_count;
        ASSERT_LT(batch_count, 1000) << "Next() did not converge — likely an infinite loop";
    }
    ASSERT_EQ(100, total);
    ASSERT_GE(batch_count, 1);
}

TEST_F(FileReaderWrapperTest, SeekBackToConsumedPageFilteredRowGroup) {
    std::string file_path = PathUtil::JoinPath(dir_->Str(), "seek_back.parquet");
    PrepareParquetFile(file_path, /*row_count=*/2000, /*enable_page_index=*/true);
    constexpr int64_t kBatchSize = 7;
    ASSERT_OK_AND_ASSIGN(auto reader_wrapper, PrepareReaderWrapper(file_path, kBatchSize));
    ASSERT_EQ(2, reader_wrapper->GetNumberOfRowGroups());

    std::map<int32_t, RowRanges> row_ranges_map;
    row_ranges_map[0] = RowRanges(RowRanges::Range(10, 49));
    row_ranges_map[1] = RowRanges(RowRanges::Range(100, 149));

    std::vector<int32_t> all_columns = {0, 1, 2};
    ASSERT_OK(reader_wrapper->PrepareForReading(
        {TargetRowGroup(/*rg_index=*/0, /*is_partially_matched=*/true,
                        /*ranges=*/row_ranges_map[0]),
         TargetRowGroup(/*rg_index=*/1, /*is_partially_matched=*/true,
                        /*ranges=*/row_ranges_map[1])},
        all_columns));

    auto count_all_rows = [&](int64_t* out_total) -> Status {
        int64_t total = 0;
        while (true) {
            PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::RecordBatch> batch,
                                   reader_wrapper->Next());
            if (!batch) break;
            EXPECT_TRUE(batch->ValidateFull().ok());
            EXPECT_GT(batch->num_rows(), 0);
            EXPECT_LE(batch->num_rows(), kBatchSize);
            total += batch->num_rows();
        }
        *out_total = total;
        return Status::OK();
    };

    int64_t first_total = 0;
    ASSERT_OK(count_all_rows(&first_total));
    ASSERT_EQ(90, first_total);

    ASSERT_OK(reader_wrapper->SeekToRow(0));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::RecordBatch> first_batch, reader_wrapper->Next());
    ASSERT_NE(nullptr, first_batch);
    ASSERT_EQ(kBatchSize, first_batch->num_rows());
    ASSERT_EQ("str_10",
              checked_cast<const arrow::StringArray&>(*first_batch->column(0)).GetString(0));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::RecordBatch> second_batch, reader_wrapper->Next());
    ASSERT_NE(nullptr, second_batch);
    ASSERT_EQ("str_17",
              checked_cast<const arrow::StringArray&>(*second_batch->column(0)).GetString(0));

    ASSERT_OK(reader_wrapper->SeekToRow(1000));
    int64_t remaining_total = 0;
    ASSERT_OK(count_all_rows(&remaining_total));
    ASSERT_EQ(50, remaining_total);

    ASSERT_OK(reader_wrapper->SeekToRow(0));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::RecordBatch> restarted, reader_wrapper->Next());
    ASSERT_NE(nullptr, restarted);
    ASSERT_TRUE(first_batch->Equals(*restarted));
    ASSERT_OK(reader_wrapper->SeekToRow(0));
    int64_t second_total = 0;
    ASSERT_OK(count_all_rows(&second_total));
    ASSERT_EQ(90, second_total);
}

TEST_F(FileReaderWrapperTest, PageFilteredRespectsBatchSize) {
    constexpr int32_t kRowCount = 60;
    constexpr int32_t kPageRowCount = 3;
    constexpr int64_t kExpectedTotal = 30;

    std::string file_path = PathUtil::JoinPath(dir_->Str(), "page_split.parquet");
    PrepareParquetFile(file_path, kRowCount, /*enable_page_index=*/true,
                       /*write_batch_size=*/kPageRowCount);

    RowRanges row_ranges(RowRanges::Range(0, kExpectedTotal - 1));

    for (int64_t batch_size : {int64_t{1}, int64_t{2}, int64_t{3}, int64_t{5}, int64_t{10}}) {
        SCOPED_TRACE("batch_size=" + std::to_string(batch_size));
        for (const auto& columns : {std::vector<int32_t>{0, 1, 2}, std::vector<int32_t>{}}) {
            SCOPED_TRACE(columns.size());
            ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileReaderWrapper> reader_wrapper,
                                 PrepareReaderWrapper(file_path, batch_size));
            ASSERT_OK(
                reader_wrapper->PrepareForReading({TargetRowGroup(0, true, row_ranges)}, columns));

            int64_t total = 0;
            while (true) {
                ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::RecordBatch> batch,
                                     reader_wrapper->Next());
                if (!batch) break;
                ASSERT_TRUE(batch->ValidateFull().ok());
                ASSERT_EQ(columns.size(), batch->num_columns());
                ASSERT_GT(batch->num_rows(), 0);
                ASSERT_EQ(std::min(batch_size, kExpectedTotal - total), batch->num_rows());
                ASSERT_OK_AND_ASSIGN(uint64_t first_row,
                                     reader_wrapper->GetPreviousBatchFirstRowNumber());
                ASSERT_EQ(total, first_row);
                total += batch->num_rows();
            }
            ASSERT_EQ(kExpectedTotal, total);
        }
    }
}

/// While streaming a page-filtered row group, GetNextRowToRead() must report the next row that
/// survives filtering, and the row group end once the filtered ranges are exhausted. Reporting the
/// row group start for the whole row group makes callers believe the reader has not moved.
TEST_F(FileReaderWrapperTest, PageFilteredAdvancesNextRowToRead) {
    // 3000 rows produces 3 row groups (max_row_group_length=1000) with page index enabled.
    std::string file_path = PathUtil::JoinPath(dir_->Str(), "page_next_row.parquet");
    PrepareParquetFile(file_path, /*row_count=*/3000, /*enable_page_index=*/true);
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<InputStream> input, fs_->Open(file_path));
    auto input_pool = std::make_shared<arrow::ProxyMemoryPool>(arrow::default_memory_pool());
    ASSERT_OK_AND_ASSIGN(auto reader_wrapper,
                         PrepareReaderWrapperOnStream(
                             input, /*wrapper_batch_size=*/7, /*enable_offset_index_cache=*/false,
                             DEFAULT_PARQUET_READ_CACHE_OPTION_WINDOW_SIZE_LIMIT, input_pool));
    // RowRanges are RG-local. RG0 keeps two non-contiguous stretches so that a batch can span the
    // gap between them; RG2 keeps its first 20 rows.
    RowRanges rg0_ranges({RowRanges::Range(10, 49), RowRanges::Range(100, 149)});
    RowRanges rg2_ranges(RowRanges::Range(0, 19));
    ASSERT_OK(reader_wrapper->PrepareForReading(
        {TargetRowGroup(/*rg_index=*/0, /*is_partially_matched=*/true, /*ranges=*/rg0_ranges),
         TargetRowGroup(/*rg_index=*/2, /*is_partially_matched=*/true, /*ranges=*/rg2_ranges)},
        /*column_indices=*/{0, 1, 2}));

    // Absolute row numbers the reader is expected to produce, in order.
    std::vector<uint64_t> expected_rows;
    for (uint64_t row = 10; row <= 49; ++row) {
        expected_rows.push_back(row);
    }
    for (uint64_t row = 100; row <= 149; ++row) {
        expected_rows.push_back(row);
    }
    for (uint64_t row = 2000; row <= 2019; ++row) {
        expected_rows.push_back(row);
    }

    const int64_t input_bytes_with_both_groups = input_pool->bytes_allocated();
    size_t consumed = 0;
    while (true) {
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::RecordBatch> record_batch,
                             reader_wrapper->Next());
        if (!record_batch) {
            break;
        }
        ASSERT_LT(consumed, expected_rows.size());
        ASSERT_EQ(expected_rows[consumed],
                  reader_wrapper->GetPreviousBatchFirstRowNumber().value());
        consumed += record_batch->num_rows();
        ASSERT_LE(consumed, expected_rows.size());
        // After RG0 finishes, the cursor advances to the start of RG2 (2000), which is also the
        // next expected row; only the very last batch leaves the cursor at the file end (3000).
        uint64_t expected_next_row =
            consumed < expected_rows.size() ? expected_rows[consumed] : 3000;
        ASSERT_EQ(expected_next_row, reader_wrapper->GetNextRowToRead());
        if (expected_next_row == 2000) {
            ASSERT_LT(input_pool->bytes_allocated(), input_bytes_with_both_groups);
        }
    }
    ASSERT_EQ(expected_rows.size(), consumed);
}

TEST_F(FileReaderWrapperTest, GetRowGroupRanges) {
    std::string file_path = PathUtil::JoinPath(dir_->Str(), "test.parquet");
    PrepareParquetFile(file_path, /*row_count=*/5500);
    ASSERT_OK_AND_ASSIGN(auto reader_wrapper, PrepareReaderWrapper(file_path));
    ASSERT_OK_AND_ASSIGN(auto ranges, reader_wrapper->GetRowGroupRanges({0, 3, 5}));
    std::vector<std::pair<uint64_t, uint64_t>> expected_read_ranges = {
        {0, 1000}, {3000, 4000}, {5000, 5500}};
    ASSERT_EQ(expected_read_ranges, ranges);
    ASSERT_NOK_WITH_MSG(reader_wrapper->GetRowGroupRanges({0, 3, 6}), "out of bound");
    ASSERT_OK_AND_ASSIGN(ranges, reader_wrapper->GetRowGroupRanges({}));
    ASSERT_TRUE(ranges.empty());
}

TEST_F(FileReaderWrapperTest, ApplyReadRanges) {
    std::string file_path = PathUtil::JoinPath(dir_->Str(), "test.parquet");
    PrepareParquetFile(file_path, /*row_count=*/5500);
    ASSERT_OK_AND_ASSIGN(auto reader_wrapper, PrepareReaderWrapper(file_path));

    // Prepare with a subset of row groups: {0, 1, 2, 4, 5}
    std::vector<TargetRowGroup> initial_targets = {
        TargetRowGroup(/*rg_index=*/0, /*is_partially_matched=*/false,
                       /*ranges=*/RowRanges()),
        TargetRowGroup(/*rg_index=*/1, /*is_partially_matched=*/false,
                       /*ranges=*/RowRanges()),
        TargetRowGroup(/*rg_index=*/2, /*is_partially_matched=*/false,
                       /*ranges=*/RowRanges()),
        TargetRowGroup(/*rg_index=*/4, /*is_partially_matched=*/false,
                       /*ranges=*/RowRanges()),
        TargetRowGroup(/*rg_index=*/5, /*is_partially_matched=*/false,
                       /*ranges=*/RowRanges())};
    std::vector<int32_t> all_columns = {0, 1, 2};
    ASSERT_OK(reader_wrapper->PrepareForReadingLazy(initial_targets, all_columns));

    // Apply read ranges that match RG 0, 3, 5. Only 0 and 5 are in initial targets.
    std::vector<std::pair<uint64_t, uint64_t>> read_ranges = {
        {0, 1000}, {3000, 4000}, {5000, 5500}};
    ASSERT_OK(reader_wrapper->ApplyReadRanges(read_ranges));

    // Verify: reading should only produce rows from RG 0 (1000 rows) and RG 5 (500 rows).
    int64_t total_rows = 0;
    while (true) {
        ASSERT_OK_AND_ASSIGN(auto batch, reader_wrapper->Next());
        if (!batch) {
            break;
        }
        total_rows += batch->num_rows();
    }
    ASSERT_EQ(1500, total_rows);

    // Apply empty read ranges should result in no data.
    ASSERT_OK(reader_wrapper->PrepareForReadingLazy(initial_targets, all_columns));
    ASSERT_OK(reader_wrapper->ApplyReadRanges({}));
    ASSERT_OK_AND_ASSIGN(auto batch, reader_wrapper->Next());
    ASSERT_FALSE(batch);
}

TEST_F(FileReaderWrapperTest, ApplyReadRangesWiderSecondCall) {
    std::string file_path = PathUtil::JoinPath(dir_->Str(), "test.parquet");
    PrepareParquetFile(file_path, 5500, true);
    constexpr int64_t kBatchSize = 7;

    for (bool partially_matched : {false, true}) {
        SCOPED_TRACE(partially_matched);
        ASSERT_OK_AND_ASSIGN(auto reader_wrapper, PrepareReaderWrapper(file_path, kBatchSize));
        std::vector<TargetRowGroup> initial_targets;
        for (int32_t row_group : {0, 1, 2, 4, 5}) {
            initial_targets.emplace_back(row_group, partially_matched,
                                         RowRanges(RowRanges::Range(10, 29)));
        }
        ASSERT_OK(reader_wrapper->PrepareForReadingLazy(initial_targets, {0, 1, 2}));
        ASSERT_OK(reader_wrapper->ApplyReadRanges({{0, 1000}}));
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::RecordBatch> first, reader_wrapper->Next());
        ASSERT_NE(nullptr, first);
        ASSERT_GT(first->num_rows(), 0);
        if (partially_matched) {
            ASSERT_EQ(kBatchSize, first->num_rows());
        }

        ASSERT_OK(reader_wrapper->ApplyReadRanges({{0, 1000}, {1000, 2000}, {2000, 3000}}));
        int64_t total_rows = 0;
        const int64_t rows_per_group = partially_matched ? 20 : 1000;
        while (true) {
            ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::RecordBatch> batch, reader_wrapper->Next());
            if (!batch) {
                break;
            }
            ASSERT_TRUE(batch->ValidateFull().ok());
            ASSERT_GT(batch->num_rows(), 0);
            if (partially_matched) {
                ASSERT_LE(batch->num_rows(), kBatchSize);
            }
            const auto& strings = checked_cast<const arrow::StringArray&>(*batch->column(0));
            for (int64_t row = 0; row < batch->num_rows(); ++row) {
                const int64_t selected_row = total_rows + row;
                const int64_t file_row = selected_row / rows_per_group * 1000 +
                                         selected_row % rows_per_group +
                                         (partially_matched ? 10 : 0);
                ASSERT_EQ(fmt::format("str_{}", file_row), strings.GetString(row));
            }
            total_rows += batch->num_rows();
        }
        ASSERT_EQ(3 * rows_per_group, total_rows);
    }
}

TEST_F(FileReaderWrapperTest, PrepareForReading) {
    std::string file_path = PathUtil::JoinPath(dir_->Str(), "test.parquet");
    PrepareParquetFile(file_path, 5500, true);
    constexpr int64_t kBatchSize = 7;
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileReaderWrapper> reader_wrapper,
                         PrepareReaderWrapper(file_path, kBatchSize));
    ASSERT_OK(reader_wrapper->PrepareForReading(
        /*target_row_groups=*/{TargetRowGroup(/*rg_index=*/1, /*is_partially_matched=*/false,
                                              /*ranges=*/RowRanges())},
        /*column_indices=*/{0}));
    ASSERT_OK(reader_wrapper->SeekToRow(0));
    ASSERT_EQ(1000, reader_wrapper->GetNextRowToRead());
    ASSERT_EQ(std::numeric_limits<uint64_t>::max(),
              reader_wrapper->GetPreviousBatchFirstRowNumber().value());
    ASSERT_OK_AND_ASSIGN(auto record_batch, reader_wrapper->Next());
    ASSERT_EQ(512, record_batch->num_rows());
    ASSERT_EQ(1, record_batch->num_columns());
    ASSERT_EQ(1512, reader_wrapper->GetNextRowToRead());
    ASSERT_EQ(1000, reader_wrapper->GetPreviousBatchFirstRowNumber().value());
    ASSERT_OK_AND_ASSIGN(record_batch, reader_wrapper->Next());
    ASSERT_TRUE(record_batch);
    ASSERT_EQ(488, record_batch->num_rows());
    ASSERT_EQ(5500, reader_wrapper->GetNextRowToRead());
    ASSERT_EQ(1512, reader_wrapper->GetPreviousBatchFirstRowNumber().value());
    ASSERT_OK_AND_ASSIGN(record_batch, reader_wrapper->Next());
    ASSERT_FALSE(record_batch);

    ASSERT_OK(reader_wrapper->PrepareForReading(
        /*target_row_groups=*/{TargetRowGroup(/*rg_index=*/0, /*is_partially_matched=*/false,
                                              /*ranges=*/RowRanges()),
                               TargetRowGroup(/*rg_index=*/1, /*is_partially_matched=*/false,
                                              /*ranges=*/RowRanges())},
        /*column_indices=*/{}));
    ASSERT_EQ(0, reader_wrapper->GetNextRowToRead());
    ASSERT_EQ(std::numeric_limits<uint64_t>::max(),
              reader_wrapper->GetPreviousBatchFirstRowNumber().value());
    ASSERT_OK_AND_ASSIGN(record_batch, reader_wrapper->Next());
    ASSERT_EQ(512, record_batch->num_rows());
    ASSERT_EQ(0, record_batch->num_columns());

    ASSERT_OK(reader_wrapper->PrepareForReading(
        /*target_row_groups=*/{},
        /*column_indices=*/{0}));
    ASSERT_EQ(5500, reader_wrapper->GetNextRowToRead());
    ASSERT_EQ(std::numeric_limits<uint64_t>::max(),
              reader_wrapper->GetPreviousBatchFirstRowNumber().value());

    for (bool lazy : {false, true}) {
        SCOPED_TRACE(lazy);
        ASSERT_OK(reader_wrapper->PrepareForReading(
            {TargetRowGroup(1, true, RowRanges(RowRanges::Range(10, 29)))}, {0, 1}));
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::RecordBatch> retained, reader_wrapper->Next());
        ASSERT_NE(nullptr, retained);
        ASSERT_EQ(kBatchSize, retained->num_rows());
        ASSERT_EQ(2, retained->num_columns());

        const std::vector<TargetRowGroup> targets = {
            TargetRowGroup(2, true, RowRanges(RowRanges::Range(50, 61)))};
        ASSERT_OK(lazy ? reader_wrapper->PrepareForReadingLazy(targets, {2})
                       : reader_wrapper->PrepareForReading(targets, {2}));
        int64_t total = 0;
        while (true) {
            ASSERT_OK_AND_ASSIGN(record_batch, reader_wrapper->Next());
            if (!record_batch) break;
            ASSERT_TRUE(record_batch->ValidateFull().ok());
            ASSERT_GT(record_batch->num_rows(), 0);
            ASSERT_EQ(std::min(kBatchSize, 12 - total), record_batch->num_rows());
            ASSERT_EQ(1, record_batch->num_columns());
            ASSERT_EQ("col3", record_batch->schema()->field(0)->name());
            ASSERT_OK_AND_ASSIGN(uint64_t first_row,
                                 reader_wrapper->GetPreviousBatchFirstRowNumber());
            ASSERT_EQ(2050 + total, first_row);
            const auto& values = checked_cast<const arrow::BooleanArray&>(*record_batch->column(0));
            for (int64_t row = 0; row < record_batch->num_rows(); ++row) {
                ASSERT_EQ(static_cast<bool>((2050 + total + row) % 2), values.Value(row));
            }
            total += record_batch->num_rows();
        }
        ASSERT_EQ(12, total);
        ASSERT_TRUE(retained->ValidateFull().ok());
        const auto& strings = checked_cast<const arrow::StringArray&>(*retained->column(0));
        for (int64_t row = 0; row < retained->num_rows(); ++row) {
            ASSERT_EQ(fmt::format("str_{}", 1010 + row), strings.GetString(row));
        }
    }
}

namespace {

// A minimal Thrift compact-protocol walker, just enough to locate and corrupt one
// i64 field inside a Parquet footer. Only the field types that may appear in an
// unencrypted footer are supported; anything else makes the walk fail.
class CompactThriftFooter {
 public:
    CompactThriftFooter(std::string* data, size_t pos) : data_(data), pos_(pos) {}

    size_t pos() const {
        return pos_;
    }

    // Advance to the struct field with the given id, checking it has the expected
    // type, and leave the cursor at the start of its value.
    bool SeekField(int32_t target_id, uint8_t target_type) {
        int32_t field_id = 0;
        while (true) {
            uint8_t type = 0;
            if (!NextField(&field_id, &type)) return false;
            if (field_id == 0) return false;  // STOP without finding the field
            if (field_id == target_id) return type == target_type;
            if (!SkipValue(type)) return false;
        }
    }

    // Enter the body of the specified element of the list at the cursor; each element
    // must be a struct.
    bool EnterListStruct(uint64_t index) {
        uint64_t header = 0;
        if (!ReadByte(&header)) return false;
        uint64_t size = (header >> 4) & 0x0F;
        if ((header & 0x0F) != kStruct) return false;
        if (size == 15 && !ReadVarint(&size)) return false;
        if (index >= size) return false;
        for (uint64_t i = 0; i < index; ++i) {
            if (!SkipValue(kStruct)) return false;
        }
        return true;
    }

    static constexpr uint8_t kI64 = 6;
    static constexpr uint8_t kList = 9;
    static constexpr uint8_t kStruct = 12;

 private:
    static constexpr uint8_t kBoolTrue = 1;
    static constexpr uint8_t kBoolFalse = 2;
    static constexpr uint8_t kByte = 3;
    static constexpr uint8_t kI16 = 4;
    static constexpr uint8_t kI32 = 5;
    static constexpr uint8_t kDouble = 7;
    static constexpr uint8_t kBinary = 8;
    static constexpr uint8_t kSet = 10;
    static constexpr uint8_t kMap = 11;

    bool ReadByte(uint64_t* out) {
        if (pos_ >= data_->size()) return false;
        *out = static_cast<uint8_t>((*data_)[pos_++]);
        return true;
    }

    bool ReadVarint(uint64_t* out) {
        *out = 0;
        for (int shift = 0; shift < 64; shift += 7) {
            uint64_t byte = 0;
            if (!ReadByte(&byte)) return false;
            *out |= (byte & 0x7F) << shift;
            if ((byte & 0x80) == 0) return true;
        }
        return false;  // Varints longer than 10 bytes are malformed.
    }

    bool NextField(int32_t* field_id, uint8_t* type) {
        uint64_t header = 0;
        if (!ReadByte(&header)) return false;
        if (header == 0) {
            *field_id = 0;  // STOP
            return true;
        }
        *type = header & 0x0F;
        uint64_t delta = (header >> 4) & 0x0F;
        if (delta != 0) {
            *field_id += static_cast<int32_t>(delta);
            return true;
        }
        uint64_t zigzag = 0;
        if (!ReadVarint(&zigzag)) return false;
        *field_id = static_cast<int32_t>((zigzag >> 1) ^ -(zigzag & 1));
        return true;
    }

    bool SkipValue(uint8_t type) {
        switch (type) {
            case kBoolTrue:
            case kBoolFalse:
                return true;  // The value is encoded in the field header itself.
            case kByte: {
                uint64_t unused = 0;
                return ReadByte(&unused);
            }
            case kI16:
            case kI32:
            case kI64: {
                uint64_t unused = 0;
                return ReadVarint(&unused);
            }
            case kDouble:
                if (pos_ + 8 > data_->size()) return false;
                pos_ += 8;
                return true;
            case kBinary: {
                uint64_t length = 0;
                if (!ReadVarint(&length)) return false;
                if (pos_ + length > data_->size()) return false;
                pos_ += length;
                return true;
            }
            case kList:
            case kSet:
                return SkipCollection();
            case kMap: {
                uint64_t size = 0;
                if (!ReadVarint(&size)) return false;
                if (size == 0) return true;
                uint64_t kv_types = 0;
                if (!ReadByte(&kv_types)) return false;
                for (uint64_t i = 0; i < size; ++i) {
                    if (!SkipValue((kv_types >> 4) & 0x0F)) return false;
                    if (!SkipValue(kv_types & 0x0F)) return false;
                }
                return true;
            }
            case kStruct: {
                int32_t field_id = 0;
                while (true) {
                    uint8_t field_type = 0;
                    if (!NextField(&field_id, &field_type)) return false;
                    if (field_id == 0) return true;  // STOP
                    if (!SkipValue(field_type)) return false;
                }
            }
            default:
                return false;
        }
    }

    bool SkipCollection() {
        uint64_t header = 0;
        if (!ReadByte(&header)) return false;
        uint64_t size = (header >> 4) & 0x0F;
        uint8_t elem_type = header & 0x0F;
        if (size == 15 && !ReadVarint(&size)) return false;
        for (uint64_t i = 0; i < size; ++i) {
            if (elem_type == kBoolTrue || elem_type == kBoolFalse) {
                uint64_t unused = 0;
                if (!ReadByte(&unused)) return false;
                continue;
            }
            if (!SkipValue(elem_type)) return false;
        }
        return true;
    }

    std::string* data_;
    size_t pos_;
};

}  // namespace

// A corrupt footer may carry negative column chunk offsets. GetPreBufferRanges must
// reject them instead of casting them into huge uint64_t ranges that would blow up
// downstream range coalescing, and Next() must defer reporting a lookahead group's
// invalid range until that group is reached.
TEST_F(FileReaderWrapperTest, RejectsInvalidPrefetchRangesWhenNeeded) {
    std::string file_path = PathUtil::JoinPath(dir_->Str(), "test.parquet");
    PrepareParquetFile(file_path, /*row_count=*/1100);

    std::ifstream file(file_path, std::ios::binary);
    std::string content((std::istreambuf_iterator<char>(file)), std::istreambuf_iterator<char>());
    file.close();
    ASSERT_GT(content.size(), size_t{12});

    // Footer layout: [thrift FileMetaData][footer length (4-byte LE)]["PAR1"].
    size_t tail = content.size();
    ASSERT_TRUE(StringUtils::EndsWith(content, "PAR1"));
    uint32_t footer_length = static_cast<uint8_t>(content[tail - 8]) |
                             (static_cast<uint8_t>(content[tail - 7]) << 8) |
                             (static_cast<uint8_t>(content[tail - 6]) << 16) |
                             (static_cast<uint8_t>(content[tail - 5]) << 24);
    ASSERT_LT(static_cast<uint64_t>(footer_length) + 8, content.size());
    size_t footer_start = tail - 8 - footer_length;

    // Walk to FileMetaData.row_groups[1].columns[0].meta_data.data_page_offset and
    // flip the sign of its zigzag varint (positive -> negative, byte length kept).
    CompactThriftFooter footer(&content, footer_start);
    ASSERT_TRUE(footer.SeekField(/*FileMetaData.row_groups=*/4, CompactThriftFooter::kList));
    ASSERT_TRUE(footer.EnterListStruct(1));
    ASSERT_TRUE(footer.SeekField(/*RowGroup.columns=*/1, CompactThriftFooter::kList));
    ASSERT_TRUE(footer.EnterListStruct(0));
    ASSERT_TRUE(footer.SeekField(/*ColumnChunk.meta_data=*/3, CompactThriftFooter::kStruct));
    ASSERT_TRUE(footer.SeekField(/*ColumnMetaData.data_page_offset=*/9, CompactThriftFooter::kI64));
    size_t offset_pos = footer.pos();
    ASSERT_EQ(0, content[offset_pos] & 0x01);  // Positive value: even zigzag encoding.
    content[offset_pos] |= 0x01;               // Now decodes to a negative offset.

    std::string corrupt_path = PathUtil::JoinPath(dir_->Str(), "corrupt.parquet");
    std::ofstream corrupt_file(corrupt_path, std::ios::binary);
    corrupt_file.write(content.data(), static_cast<std::streamsize>(content.size()));
    corrupt_file.close();

    ASSERT_OK_AND_ASSIGN(auto reader, PrepareReaderWrapper(corrupt_path));
    ASSERT_NOK_WITH_MSG(reader->GetPreBufferRanges(), "pre-buffer range offset");
    int64_t rows_read = 0;
    while (rows_read < 1000) {
        ASSERT_OK_AND_ASSIGN(auto batch, reader->Next());
        ASSERT_NE(nullptr, batch);
        ASSERT_EQ(rows_read, reader->GetPreviousBatchFirstRowNumber().value());
        rows_read += batch->num_rows();
    }
    ASSERT_EQ(1000, rows_read);
    ASSERT_NOK_WITH_MSG(reader->Next(), "pre-buffer range offset");
}

TEST_F(FileReaderWrapperTest, ReusesBatchReaderAcrossFullyMatchedRowGroups) {
    std::string file_path = PathUtil::JoinPath(dir_->Str(), "reuse_batch_reader.parquet");
    PrepareParquetFile(file_path, /*row_count=*/4000, /*enable_page_index=*/true);

    for (int64_t budget : {int64_t{0}, DEFAULT_PARQUET_READ_CACHE_OPTION_WINDOW_SIZE_LIMIT}) {
        SCOPED_TRACE(budget);
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<InputStream> input, fs_->Open(file_path));
        auto input_pool = std::make_shared<arrow::ProxyMemoryPool>(arrow::default_memory_pool());
        ASSERT_OK_AND_ASSIGN(
            auto reader_wrapper,
            PrepareReaderWrapperOnStream(input, /*wrapper_batch_size=*/600,
                                         /*enable_offset_index_cache=*/false, budget, input_pool));
        const int64_t baseline_input_bytes = input_pool->bytes_allocated();

        std::vector<TargetRowGroup> targets = {
            TargetRowGroup(/*rg_index=*/0, /*is_partially_matched=*/false, RowRanges()),
            TargetRowGroup(/*rg_index=*/1, /*is_partially_matched=*/true,
                           RowRanges(RowRanges::Range(10, 29))),
            TargetRowGroup(/*rg_index=*/2, /*is_partially_matched=*/false, RowRanges()),
            TargetRowGroup(/*rg_index=*/3, /*is_partially_matched=*/false, RowRanges())};
        ASSERT_OK(reader_wrapper->PrepareForReading(targets, /*column_indices=*/{0, 1, 2}));

        const arrow::RecordBatchReader* initial_batch_reader = nullptr;
        int64_t total_rows = 0;
        while (true) {
            ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::RecordBatch> batch, reader_wrapper->Next());
            if (!batch) {
                break;
            }
            ASSERT_OK_AND_ASSIGN(uint64_t first_row,
                                 reader_wrapper->GetPreviousBatchFirstRowNumber());
            const auto& strings = checked_cast<const arrow::StringArray&>(*batch->column(0));
            ASSERT_EQ(fmt::format("str_{}", first_row), strings.GetString(0));
            ASSERT_EQ(fmt::format("str_{}", first_row + batch->num_rows() - 1),
                      strings.GetString(batch->num_rows() - 1));
            if (initial_batch_reader == nullptr) {
                initial_batch_reader = reader_wrapper->batch_reader_.get();
                ASSERT_NE(nullptr, initial_batch_reader);
            } else if (reader_wrapper->current_row_group_idx_ < targets.size()) {
                ASSERT_EQ(initial_batch_reader, reader_wrapper->batch_reader_.get());
            }
            total_rows += batch->num_rows();
        }
        ASSERT_EQ(3020, total_rows);
        ASSERT_EQ(nullptr, reader_wrapper->batch_reader_.get());
        const int64_t bytes_after_first_scan = input_pool->bytes_allocated();

        ASSERT_OK(reader_wrapper->SeekToRow(2000));
        int64_t seek_rows = 0;
        const arrow::RecordBatchReader* seek_batch_reader = nullptr;
        while (true) {
            ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::RecordBatch> batch, reader_wrapper->Next());
            if (!batch) {
                break;
            }
            ASSERT_OK_AND_ASSIGN(uint64_t first_row,
                                 reader_wrapper->GetPreviousBatchFirstRowNumber());
            ASSERT_EQ(static_cast<uint64_t>(2000 + seek_rows), first_row);
            const auto& strings = checked_cast<const arrow::StringArray&>(*batch->column(0));
            ASSERT_EQ(fmt::format("str_{}", first_row), strings.GetString(0));
            if (seek_batch_reader == nullptr) {
                seek_batch_reader = reader_wrapper->batch_reader_.get();
                ASSERT_NE(nullptr, seek_batch_reader);
            } else if (reader_wrapper->current_row_group_idx_ < targets.size()) {
                ASSERT_EQ(seek_batch_reader, reader_wrapper->batch_reader_.get());
            }
            seek_rows += batch->num_rows();
        }
        ASSERT_EQ(2000, seek_rows);
        ASSERT_EQ(nullptr, reader_wrapper->batch_reader_.get());
        ASSERT_EQ(bytes_after_first_scan, input_pool->bytes_allocated());
        reader_wrapper.reset();
        ASSERT_EQ(baseline_input_bytes, input_pool->bytes_allocated());
    }

    auto nested_type = arrow::struct_(
        {arrow::field("s", arrow::utf8()), arrow::field("items", arrow::list(arrow::int32()))});
    auto nested_schema = arrow::schema({arrow::field("nested", nested_type)});
    arrow::StringBuilder str_builder(arrow_pool_.get());
    arrow::ListBuilder list_builder(arrow_pool_.get(),
                                    std::make_shared<arrow::Int32Builder>(arrow_pool_.get()));
    auto* item_builder = checked_cast<arrow::Int32Builder*>(list_builder.value_builder());
    constexpr int32_t kNestedRows = 30;
    for (int32_t i = 0; i < kNestedRows; ++i) {
        ASSERT_TRUE(str_builder.Append(fmt::format("nested_{}", i)).ok());
        ASSERT_TRUE(list_builder.Append().ok());
        ASSERT_TRUE(item_builder->Append(i).ok());
        ASSERT_TRUE(item_builder->Append(i + 1).ok());
    }
    auto nested_struct = arrow::StructArray::Make({str_builder.Finish().ValueOrDie(),
                                                   list_builder.Finish().ValueOrDie()},
                                                  nested_type->fields())
                             .ValueOrDie();
    auto nested_batch = arrow::RecordBatch::Make(nested_schema, kNestedRows, {nested_struct});
    const std::string nested_path = PathUtil::JoinPath(dir_->Str(), "reuse_nested.parquet");
    {
        auto out = arrow::io::FileOutputStream::Open(nested_path).ValueOrDie();
        auto writer =
            ::parquet::arrow::FileWriter::Open(*nested_schema, arrow_pool_.get(), out).ValueOrDie();
        for (int32_t rg = 0; rg < 3; ++rg) {
            ASSERT_OK(ToPaimonStatus(writer->NewBufferedRowGroup()));
            ASSERT_OK(ToPaimonStatus(writer->WriteRecordBatch(*nested_batch->Slice(rg * 10, 10))));
        }
        ASSERT_OK(ToPaimonStatus(writer->Close()));
        ASSERT_OK(ToPaimonStatus(out->Close()));
    }
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<InputStream> nested_input, fs_->Open(nested_path));
    auto nested_input_pool = std::make_shared<arrow::ProxyMemoryPool>(arrow::default_memory_pool());
    ASSERT_OK_AND_ASSIGN(
        auto nested_reader,
        PrepareReaderWrapperOnStream(nested_input, /*wrapper_batch_size=*/6,
                                     /*enable_offset_index_cache=*/false,
                                     DEFAULT_PARQUET_READ_CACHE_OPTION_WINDOW_SIZE_LIMIT,
                                     nested_input_pool));
    const int64_t nested_baseline = nested_input_pool->bytes_allocated();
    const arrow::RecordBatchReader* nested_batch_reader = nullptr;
    int64_t nested_rows_read = 0;
    while (true) {
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::RecordBatch> batch, nested_reader->Next());
        if (!batch) {
            break;
        }
        if (nested_batch_reader == nullptr) {
            nested_batch_reader = nested_reader->batch_reader_.get();
            ASSERT_NE(nullptr, nested_batch_reader);
        } else if (nested_reader->current_row_group_idx_ < 3) {
            ASSERT_EQ(nested_batch_reader, nested_reader->batch_reader_.get());
        }
        ASSERT_TRUE(batch->Equals(*nested_batch->Slice(nested_rows_read, batch->num_rows())));
        nested_rows_read += batch->num_rows();
    }
    ASSERT_EQ(kNestedRows, nested_rows_read);
    ASSERT_EQ(nested_baseline, nested_input_pool->bytes_allocated());
}

}  // namespace paimon::parquet::test
