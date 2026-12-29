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

#include "paimon/format/parquet/parquet_file_batch_reader.h"

#include <algorithm>
#include <atomic>
#include <cmath>
#include <functional>
#include <future>
#include <iostream>
#include <limits>
#include <memory>
#include <new>
#include <string>
#include <utility>
#include <vector>

#include "arrow/api.h"
#include "arrow/array/array_base.h"
#include "arrow/array/array_nested.h"
#include "arrow/array/builder_nested.h"
#include "arrow/array/builder_primitive.h"
#include "arrow/c/abi.h"
#include "arrow/c/bridge.h"
#include "arrow/compute/api.h"
#include "arrow/io/caching.h"
#include "arrow/io/file.h"
#include "arrow/io/interfaces.h"
#include "arrow/io/memory.h"
#include "arrow/ipc/api.h"
#include "arrow/ipc/json_simple.h"
#include "fmt/format.h"
#include "gtest/gtest.h"
#include "paimon/common/data/columnar/columnar_array.h"
#include "paimon/common/data/columnar/columnar_row.h"
#include "paimon/common/data/columnar/columnar_row_ref.h"
#include "paimon/common/io/cache_input_stream.h"
#include "paimon/common/metrics/metrics_impl.h"
#include "paimon/common/predicate/equal.h"
#include "paimon/common/types/data_field.h"
#include "paimon/common/utils/arrow/arrow_input_stream_adapter.h"
#include "paimon/common/utils/arrow/arrow_utils.h"
#include "paimon/common/utils/arrow/mem_utils.h"
#include "paimon/common/utils/checked_cast.h"
#include "paimon/common/utils/date_time_utils.h"
#include "paimon/common/utils/path_util.h"
#include "paimon/common/utils/read_ahead_cache.h"
#include "paimon/data/decimal.h"
#include "paimon/defs.h"
#include "paimon/format/parquet/parquet_field_id_converter.h"
#include "paimon/format/parquet/parquet_format_defs.h"
#include "paimon/format/parquet/parquet_format_writer.h"
#include "paimon/format/parquet/parquet_reader_builder.h"
#include "paimon/format/read_hints.h"
#include "paimon/fs/file_system.h"
#include "paimon/fs/local/local_file_system.h"
#include "paimon/io/byte_array_input_stream.h"
#include "paimon/memory/memory_pool.h"
#include "paimon/predicate/leaf_predicate.h"
#include "paimon/predicate/literal.h"
#include "paimon/predicate/predicate_builder.h"
#include "paimon/reader/batch_reader.h"
#include "paimon/testing/utils/counting_cache_test_utils.h"
#include "paimon/testing/utils/read_result_collector.h"
#include "paimon/testing/utils/testharness.h"
#include "paimon/testing/utils/timezone_guard.h"
#include "paimon/utils/roaring_bitmap32.h"
#include "parquet/arrow/reader.h"
#include "parquet/file_reader.h"
#include "parquet/metadata.h"
#include "parquet/properties.h"

namespace paimon {
class Predicate;
}  // namespace paimon

namespace paimon::parquet::test {

TEST(ParquetReaderBuilderTest, RejectsNullMemoryPool) {
    ParquetReaderBuilder builder(/*options=*/{}, /*batch_size=*/10);
    builder.WithMemoryPool(nullptr);
    ASSERT_NOK_WITH_MSG(builder.Build(nullptr), "Parquet reader memory pool is nullptr");
}

std::string SerializeSchemaToString(const std::shared_ptr<arrow::Schema>& schema) {
    std::shared_ptr<arrow::Buffer> serialized = arrow::ipc::SerializeSchema(*schema).ValueOrDie();
    return std::string(reinterpret_cast<const char*>(serialized->data()),
                       static_cast<size_t>(serialized->size()));
}

class FailedUriInputStream : public InputStream {
 public:
    explicit FailedUriInputStream(const std::shared_ptr<InputStream>& input) : input_(input) {}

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
        return input_->Read(buffer, size, offset);
    }

    void ReadAsync(char* buffer, int64_t size, int64_t offset,
                   std::function<void(Status)>&& callback) override {
        return input_->ReadAsync(buffer, size, offset, std::move(callback));
    }

    Result<std::string> GetUri() const override {
        return Status::Invalid("failed to get uri");
    }

    Result<int64_t> Length() const override {
        return input_->Length();
    }

    Status Close() override {
        return input_->Close();
    }

 private:
    std::shared_ptr<InputStream> input_;
};

class ParquetFileBatchReaderTest : public ::testing::Test,
                                   public ::testing::WithParamInterface<bool> {
 public:
    static std::shared_ptr<arrow::Field> WithMapSelectedKeys(
        const std::shared_ptr<arrow::Field>& field, const std::string& selected_keys) {
        auto metadata =
            field->metadata() ? field->metadata()->Copy() : arrow::key_value_metadata({});
        auto set_status = metadata->Set(DataField::MAP_SELECTED_KEYS, selected_keys);
        EXPECT_TRUE(set_status.ok()) << set_status.ToString();
        return field->WithMetadata(metadata);
    }

    static std::shared_ptr<arrow::Schema> MakeReadSchema(const arrow::FieldVector& fields) {
        return arrow::schema(fields);
    }

    void SetUp() override {
        dir_ = paimon::test::UniqueTestDirectory::Create();
        ASSERT_TRUE(dir_);
        fs_ = std::make_shared<LocalFileSystem>();
        pool_ = GetArrowPool(GetDefaultPool());
        batch_size_ = 10;
        file_path_ = PathUtil::JoinPath(dir_->Str(), "test.parquet");

        arrow::FieldVector fields = {
            arrow::field("f1", arrow::boolean()),
            arrow::field("f2", arrow::int8()),
            arrow::field("f3", arrow::int16()),
            arrow::field("f4", arrow::int32()),
            arrow::field("f5", arrow::int64()),
            arrow::field("f6", arrow::float32()),
            arrow::field("f7", arrow::float64()),
            arrow::field("f8", arrow::utf8()),
            arrow::field("f9", arrow::binary()),
            arrow::field("f10", arrow::map(arrow::list(arrow::float32()),
                                           arrow::struct_({arrow::field("f0", arrow::boolean()),
                                                           arrow::field("f1", arrow::int64())}))),
            arrow::field("f11", arrow::timestamp(arrow::TimeUnit::NANO)),
            arrow::field("f12", arrow::date32()),
            arrow::field("f13", arrow::decimal128(2, 2))};

        schema_ = arrow::schema(fields);
        struct_array_ = std::dynamic_pointer_cast<arrow::StructArray>(
            arrow::ipc::internal::json::ArrayFromJSON(arrow::struct_(fields), R"([
[true, 31, null, 300001, 3000000001, 3.1, 300.000000001, "s31", "a31", [[[5.11, 5.21], [true, 61]]], "1970-01-01 00:00:00.000071", 81, "0.91"],
[false, 32, 302, 300002, 3000000002, 3.2, 300.000000002, "s32", "a32", [[[5.12, 5.22], [false, 62]]], "1970-01-01 00:00:00.000072", 82, "0.92"],
[true, 33, 303, 300003, 3000000003, 3.3, 300.000000003, "s33", "a33", null, "1970-01-01 00:00:00.000073", 83, "0.93"],
[false, 34, 304, 300004, 3000000004, 3.4, 300.000000004, "s34", "a34", [[[5.141, 5.241], [false, 641]], [[5.14, 5.24], [false, 64]]], "1970-01-01 00:00:00.000074", 84, "0.94"],
[true, 35, 305, 300005, 3000000005, 3.5, 300.000000005, "s35", "a35", [[[5.15, 5.25], [true, 65]]], "1970-01-01 00:00:00.000075", 85, "0.95"],
[false, 36, 306, 300006, 3000000006, 3.6, 300.000000006, "s36", "a36", [[[5.16, 5.26], null]], "1970-01-01 00:00:00.000076", 86, "0.96"]
    ])")
                .ValueOrDie());
    }

    void TearDown() override {}

    void WriteArray(const std::string& file_path, const std::shared_ptr<arrow::Array>& src_array,
                    const std::shared_ptr<arrow::Schema>& arrow_schema, int64_t write_batch_size,
                    bool enable_dictionary, int64_t max_row_group_length,
                    int64_t max_page_size = 1024 * 1024 * 1024,
                    bool enable_page_index = true) const {
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<OutputStream> out,
                             fs_->Create(file_path, /*overwrite=*/true));
        ::parquet::WriterProperties::Builder builder;
        builder.write_batch_size(write_batch_size);
        builder.max_row_group_length(max_row_group_length);
        builder.data_pagesize(max_page_size);
        if (enable_page_index) {
            builder.enable_write_page_index();
        } else {
            builder.disable_write_page_index();
        }
        enable_dictionary ? builder.enable_dictionary() : builder.disable_dictionary();
        auto writer_properties = builder.build();
        ASSERT_OK_AND_ASSIGN(auto format_writer, ParquetFormatWriter::Create(
                                                     out, arrow_schema, writer_properties,
                                                     DEFAULT_PARQUET_WRITER_MAX_MEMORY_USE, pool_));

        auto arrow_array = std::make_unique<ArrowArray>();
        ASSERT_TRUE(arrow::ExportArray(*src_array, arrow_array.get()).ok());
        ASSERT_OK(format_writer->AddBatch(arrow_array.get()));
        ASSERT_OK(format_writer->Flush());
        ASSERT_OK(format_writer->Finish());
        ASSERT_OK(out->Flush());
        ASSERT_OK(out->Close());
    }

    std::unique_ptr<ParquetFileBatchReader> PrepareParquetFileBatchReader(
        const std::string& file_name, const std::shared_ptr<arrow::Schema>& read_schema,
        const std::shared_ptr<Predicate>& predicate,
        const std::optional<RoaringBitmap32>& selection_bitmap, int32_t batch_size,
        bool enable_page_level_filter = false) const {
        EXPECT_OK_AND_ASSIGN(auto input_stream, fs_->Open(file_name));
        auto length = fs_->GetFileStatus(file_name).value().GetLen();
        auto in_stream =
            std::make_unique<ArrowInputStreamAdapter>(std::move(input_stream), length, pool_);
        auto storage_read_bytes = in_stream->StorageReadBytes();
        std::map<std::string, std::string> options;
        options[PARQUET_READ_ENABLE_PAGE_INDEX_FILTER] =
            enable_page_level_filter ? "true" : "false";
        return PrepareParquetFileBatchReader(std::move(in_stream), options, read_schema, predicate,
                                             selection_bitmap, batch_size,
                                             std::move(storage_read_bytes));
    }

    std::unique_ptr<paimon::parquet::ParquetFileBatchReader> PrepareParquetFileBatchReader(
        std::unique_ptr<arrow::io::RandomAccessFile>&& in_stream,
        const std::map<std::string, std::string>& options,
        const std::shared_ptr<arrow::Schema>& read_schema,
        const std::shared_ptr<Predicate>& predicate,
        const std::optional<RoaringBitmap32>& selection_bitmap, int32_t batch_size,
        std::shared_ptr<std::atomic<uint64_t>> storage_read_bytes = nullptr) const {
        EXPECT_OK_AND_ASSIGN(auto parquet_batch_reader,
                             ParquetFileBatchReader::Create(
                                 std::move(in_stream), options, batch_size,
                                 /*file_metadata=*/nullptr, std::move(storage_read_bytes), pool_,
                                 /*hints=*/std::nullopt));
        std::unique_ptr<ArrowSchema> c_schema = std::make_unique<ArrowSchema>();
        auto arrow_status = arrow::ExportSchema(*read_schema, c_schema.get());
        EXPECT_TRUE(arrow_status.ok());
        EXPECT_OK(parquet_batch_reader->SetReadSchema(c_schema.get(), predicate, selection_bitmap));
        return parquet_batch_reader;
    }

 protected:
    std::string file_path_;
    std::unique_ptr<paimon::test::UniqueTestDirectory> dir_;
    std::shared_ptr<FileSystem> fs_;
    std::shared_ptr<arrow::MemoryPool> pool_;
    int32_t batch_size_;
    std::shared_ptr<arrow::Schema> schema_;
    std::shared_ptr<arrow::StructArray> struct_array_;
};

static std::shared_ptr<arrow::StructArray> MakeSequentialIntData(int32_t num_rows) {
    arrow::Int32Builder val_builder;
    EXPECT_TRUE(val_builder.Reserve(num_rows).ok());
    for (int32_t i = 0; i < num_rows; ++i) {
        val_builder.UnsafeAppend(i);
    }
    auto val_array = val_builder.Finish().ValueOrDie();
    auto field = arrow::field("f0", arrow::int32());
    return arrow::StructArray::Make({val_array}, {field}).ValueOrDie();
}

TEST_F(ParquetFileBatchReaderTest, TestParquetMetadataCacheReusesSerializedFooter) {
    WriteArray(file_path_, struct_array_, schema_, /*write_batch_size=*/struct_array_->length(),
               /*enable_dictionary=*/false,
               /*max_row_group_length=*/struct_array_->length());

    auto cache = std::make_shared<paimon::test::CountingRoutingCache>(CacheKind::DATA_FILE_FOOTER,
                                                                      128 * 1024 * 1024);
    auto open_reader = [&]() -> Result<std::unique_ptr<ParquetFileBatchReader>> {
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<InputStream> input_stream, fs_->Open(file_path_));
        std::map<std::string, std::string> options;
        ParquetReaderBuilder builder(options, batch_size_);
        builder.WithMemoryPool(GetDefaultPool())->WithCache(cache);
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<FileBatchReader> reader,
                               builder.Build(input_stream));
        auto parquet_reader = dynamic_cast<ParquetFileBatchReader*>(reader.release());
        if (parquet_reader == nullptr) {
            return Status::Invalid("failed to cast FileBatchReader to ParquetFileBatchReader");
        }
        return std::unique_ptr<ParquetFileBatchReader>(parquet_reader);
    };

    ASSERT_OK_AND_ASSIGN(auto reader1, open_reader());
    ASSERT_OK_AND_ASSIGN(auto schema1, reader1->GetFileSchema());
    ASSERT_TRUE(schema1);
    ASSERT_TRUE(schema1->release);
    schema1->release(schema1.get());
    ASSERT_EQ(1, cache->GetCount());
    ASSERT_EQ(1, cache->SupplierCallCount());
    ASSERT_EQ(1, cache->Size());
    ASSERT_EQ(CacheKind::DATA_FILE_FOOTER, cache->LastKind());

    ASSERT_OK_AND_ASSIGN(auto reader2, open_reader());
    ASSERT_OK_AND_ASSIGN(auto schema2, reader2->GetFileSchema());
    ASSERT_TRUE(schema2);
    ASSERT_TRUE(schema2->release);
    schema2->release(schema2.get());
    ASSERT_EQ(2, cache->GetCount());
    ASSERT_EQ(1, cache->SupplierCallCount());
    ASSERT_EQ(1, cache->Size());
    ASSERT_EQ(CacheKind::DATA_FILE_FOOTER, cache->LastKind());
}

TEST_F(ParquetFileBatchReaderTest, TestParquetMetadataCacheBypassesWhenGetUriFails) {
    WriteArray(file_path_, struct_array_, schema_, /*write_batch_size=*/struct_array_->length(),
               /*enable_dictionary=*/false,
               /*max_row_group_length=*/struct_array_->length());

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<InputStream> input_stream, fs_->Open(file_path_));
    auto failed_uri_input_stream = std::make_shared<FailedUriInputStream>(input_stream);
    auto cache = std::make_shared<paimon::test::CountingRoutingCache>(CacheKind::DATA_FILE_FOOTER,
                                                                      128 * 1024 * 1024);

    std::map<std::string, std::string> options;
    ParquetReaderBuilder builder(options, batch_size_);
    builder.WithMemoryPool(GetDefaultPool())->WithCache(cache);
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileBatchReader> reader,
                         builder.Build(failed_uri_input_stream));
    auto parquet_reader = dynamic_cast<ParquetFileBatchReader*>(reader.get());
    ASSERT_TRUE(parquet_reader);
    ASSERT_OK_AND_ASSIGN(auto file_schema, parquet_reader->GetFileSchema());
    ASSERT_TRUE(file_schema);
    ASSERT_TRUE(file_schema->release);
    file_schema->release(file_schema.get());

    ASSERT_EQ(0, cache->GetCount());
    ASSERT_EQ(0, cache->SupplierCallCount());
    ASSERT_EQ(0, cache->Size());
}

TEST_F(ParquetFileBatchReaderTest, TestPageIndexBytesSurviveReaderClose) {
    WriteArray(file_path_, struct_array_, schema_, /*write_batch_size=*/1,
               /*enable_dictionary=*/false, /*max_row_group_length=*/3,
               /*max_page_size=*/1);
    auto cache = std::make_shared<paimon::test::CountingRoutingCache>(CacheKind::DATA_FILE_FOOTER,
                                                                      128 * 1024 * 1024);
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<InputStream> raw_input, fs_->Open(file_path_));
    ASSERT_OK_AND_ASSIGN(int64_t length, raw_input->Length());
    auto raw = std::make_shared<ArrowInputStreamAdapter>(raw_input, length, pool_);
    auto raw_reader = ::parquet::ParquetFileReader::Open(raw);
    auto metadata = raw_reader->metadata();
    int64_t expected_index_reads = 0;
    std::weak_ptr<MemoryPool> cached_pool;
    for (int32_t round = 0; round < 3; ++round) {
        if (round == 2) {
            cache->InvalidateAll();
            ASSERT_TRUE(cached_pool.expired());
        }
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<InputStream> input, fs_->Open(file_path_));
        std::shared_ptr<MemoryPool> query_pool = GetMemoryPool();
        auto stream = std::make_shared<ParquetInputStream>(input, length, pool_, query_pool, cache,
                                                           file_path_);
        stream->SetPageIndexRanges(*metadata);
        for (int32_t rg = 0; rg < metadata->num_row_groups(); ++rg) {
            auto ranges = ::parquet::PageIndexReader::DeterminePageIndexRangesInRowGroup(
                *metadata->RowGroup(rg), {});
            for (const auto& range : {ranges.column_index, ranges.offset_index}) {
                ASSERT_TRUE(range.has_value());
                auto expected = raw->ReadAt(range->offset, range->length);
                ASSERT_TRUE(expected.ok()) << expected.status().ToString();
                auto actual = stream->ReadAt(range->offset, range->length);
                ASSERT_TRUE(actual.ok()) << actual.status().ToString();
                ASSERT_TRUE(actual.ValueOrDie()->Equals(*expected.ValueOrDie()));
                if (round != 1) {
                    ++expected_index_reads;
                }
            }
        }
        ASSERT_EQ(expected_index_reads, cache->SupplierCallCount());
        // Reader 2 serves all indexes from the shared cache without storage IO.
        if (round == 1) {
            ASSERT_EQ(0, stream->StorageReadBytes()->load());
        } else {
            ASSERT_GT(stream->StorageReadBytes()->load(), 0);
        }
        // Ordinary file bytes must still use storage, even on a cache hit round.
        uint64_t bytes_before = stream->StorageReadBytes()->load();
        auto magic = stream->ReadAt(0, 4);
        ASSERT_TRUE(magic.ok()) << magic.status().ToString();
        ASSERT_EQ("PAR1", magic.ValueOrDie()->ToString());
        ASSERT_EQ(bytes_before + 4, stream->StorageReadBytes()->load());
        ASSERT_EQ(expected_index_reads, cache->SupplierCallCount());
        ASSERT_TRUE(stream->Close().ok());
        if (round != 1) {
            cached_pool = query_pool;
        }
        stream.reset();
        query_pool.reset();
        ASSERT_FALSE(cached_pool.expired());
    }
    cache->InvalidateAll();
    ASSERT_TRUE(cached_pool.expired());
}

TEST_F(ParquetFileBatchReaderTest, TestCachedFooterKeepsAllocatorAliveUntilEviction) {
    WriteArray(file_path_, struct_array_, schema_, /*write_batch_size=*/1,
               /*enable_dictionary=*/false, /*max_row_group_length=*/3);
    auto cache = std::make_shared<paimon::test::CountingRoutingCache>(CacheKind::DATA_FILE_FOOTER,
                                                                      128 * 1024 * 1024);
    std::weak_ptr<MemoryPool> cached_pool;
    {
        std::shared_ptr<MemoryPool> query_pool = GetMemoryPool();
        cached_pool = query_pool;
        ParquetReaderBuilder builder({}, 10);
        builder.WithMemoryPool(query_pool)->WithCache(cache);
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<InputStream> input, fs_->Open(file_path_));
        ASSERT_OK_AND_ASSIGN(auto reader, builder.Build(input));
    }
    ASSERT_FALSE(cached_pool.expired());
    cache->InvalidateAll();
    ASSERT_TRUE(cached_pool.expired());
}

TEST_F(ParquetFileBatchReaderTest, TestOffsetIndexCacheOption) {
    WriteArray(file_path_, struct_array_, schema_, 1, false, 3, 1);
    auto projection = arrow::schema({schema_->GetFieldByName("f4")});
    auto predicate = PredicateBuilder::Equal(0, "f4", FieldType::INT, Literal(300002));
    for (const std::string setting : {"", "false", "true", "invalid"}) {
        SCOPED_TRACE(setting);
        std::map<std::string, std::string> options;
        if (!setting.empty()) {
            options[PARQUET_READ_ENABLE_OFFSET_INDEX_CACHE] = setting;
        }
        ParquetReaderBuilder builder(options, 10);
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<InputStream> input, fs_->Open(file_path_));
        if (setting == "invalid") {
            ASSERT_NOK(builder.Build(input));
            continue;
        }
        ASSERT_OK_AND_ASSIGN(auto reader, builder.Build(input));
        ArrowSchema c_schema;
        ASSERT_TRUE(arrow::ExportSchema(*projection, &c_schema).ok());
        ASSERT_OK(reader->SetReadSchema(&c_schema, predicate, std::nullopt));
        ASSERT_OK_AND_ASSIGN(auto result,
                             paimon::test::ReadResultCollector::CollectResult(reader.get()));
        ASSERT_EQ(1, result->length());
        auto rows = std::dynamic_pointer_cast<arrow::StructArray>(result->chunk(0));
        ASSERT_TRUE(rows);
        auto values = std::dynamic_pointer_cast<arrow::Int32Array>(rows->field(0));
        ASSERT_TRUE(values);
        ASSERT_EQ(300002, values->Value(0));
    }
}

TEST_F(ParquetFileBatchReaderTest, TestPointReadReusesFooterAndPageIndexes) {
    WriteArray(file_path_, struct_array_, schema_, /*write_batch_size=*/1,
               /*enable_dictionary=*/false, /*max_row_group_length=*/3,
               /*max_page_size=*/1);
    auto cache = std::make_shared<paimon::test::CountingRoutingCache>(CacheKind::DATA_FILE_FOOTER,
                                                                      128 * 1024 * 1024);
    auto projection = arrow::schema({schema_->GetFieldByName("f4"), schema_->GetFieldByName("f8")});
    auto predicate = PredicateBuilder::Equal(0, "f4", FieldType::INT, Literal(300002));
    int64_t cold_reads = 0;
    std::shared_ptr<arrow::ChunkedArray> cold_result;
    for (int32_t round = 0; round < 2; ++round) {
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<InputStream> input, fs_->Open(file_path_));
        ParquetReaderBuilder builder({{PARQUET_READ_ENABLE_PAGE_INDEX_FILTER, "true"}}, 10);
        builder.WithCache(cache);
        ASSERT_OK_AND_ASSIGN(auto reader, builder.Build(input));
        ArrowSchema c_schema;
        ASSERT_TRUE(arrow::ExportSchema(*projection, &c_schema).ok());
        ASSERT_OK(reader->SetReadSchema(&c_schema, predicate, std::nullopt));
        ASSERT_OK_AND_ASSIGN(auto result,
                             paimon::test::ReadResultCollector::CollectResult(reader.get()));
        ASSERT_EQ(1, result->length());
        if (round == 0) {
            cold_reads = cache->SupplierCallCount();
            ASSERT_GT(cold_reads, 1);  // Footer plus actual page-index ranges.
            cold_result = result;
        } else {
            ASSERT_TRUE(result->Equals(cold_result));
            ASSERT_EQ(cold_reads, cache->SupplierCallCount());
            ASSERT_GT(cache->GetCount(), cold_reads);
        }
    }
}

TEST_F(ParquetFileBatchReaderTest, TestReadBinaryWrittenFromBinaryAndLargeBinary) {
    auto check_binary_read_result = [&](const std::shared_ptr<arrow::DataType>& write_type,
                                        const std::string& file_name) {
        std::string data_json = R"([
        ["descriptor-1"],
        [""],
        [null],
        ["descriptor-2"]
    ])";
        auto write_field = arrow::field("f0", write_type);
        auto write_schema = arrow::schema({write_field});
        auto write_array = std::dynamic_pointer_cast<arrow::StructArray>(
            arrow::ipc::internal::json::ArrayFromJSON(arrow::struct_({write_field}), data_json)
                .ValueOrDie());

        std::string file_path = PathUtil::JoinPath(dir_->Str(), file_name);
        WriteArray(file_path, write_array, write_schema, /*write_batch_size=*/write_array->length(),
                   /*enable_dictionary=*/false, /*max_row_group_length=*/write_array->length());

        auto read_field = arrow::field("f0", arrow::binary());
        auto read_schema = arrow::schema({read_field});
        auto parquet_batch_reader =
            PrepareParquetFileBatchReader(file_path, read_schema, /*predicate=*/nullptr,
                                          /*selection_bitmap=*/std::nullopt, batch_size_);

        ASSERT_OK_AND_ASSIGN(auto c_file_schema, parquet_batch_reader->GetFileSchema());
        auto file_schema = arrow::ImportSchema(c_file_schema.get()).ValueOrDie();
        ASSERT_TRUE(file_schema->Equals(*read_schema));

        auto expected_array = std::dynamic_pointer_cast<arrow::StructArray>(
            arrow::ipc::internal::json::ArrayFromJSON(arrow::struct_({read_field}), data_json)
                .ValueOrDie());
        auto expected_chunked_array = std::make_shared<arrow::ChunkedArray>(expected_array);
        ASSERT_OK_AND_ASSIGN(auto result_array, paimon::test::ReadResultCollector::CollectResult(
                                                    std::move(parquet_batch_reader)));
        ASSERT_TRUE(result_array->Equals(expected_chunked_array));
    };

    check_binary_read_result(arrow::binary(), "binary.parquet");
    check_binary_read_result(arrow::large_binary(), "large-binary.parquet");
}

TEST_F(ParquetFileBatchReaderTest, TestSimple) {
    std::string file_name = paimon::test::GetDataDir() +
                            "/parquet/parquet_append_table.db/parquet_append_table/bucket-0/"
                            "data-9ea62f34-1dca-49c1-bf7a-d37303d8fb76-0.parquet";
    auto parquet_batch_reader = PrepareParquetFileBatchReader(
        file_name, schema_, /*predicate=*/nullptr, /*selection_bitmap=*/std::nullopt, batch_size_);
    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<arrow::ChunkedArray> result_array,
        paimon::test::ReadResultCollector::CollectResult(std::move(parquet_batch_reader)));
    std::shared_ptr<arrow::ChunkedArray> expected_array =
        std::make_shared<arrow::ChunkedArray>(struct_array_);
    ASSERT_TRUE(result_array->Equals(*expected_array,
                                     arrow::EqualOptions::Defaults().diff_sink(&std::cout)));
}

TEST_F(ParquetFileBatchReaderTest, TestSetReadSchema) {
    std::string file_name = paimon::test::GetDataDir() +
                            "parquet/parquet_append_table.db/parquet_append_table/bucket-0/"
                            "data-9ea62f34-1dca-49c1-bf7a-d37303d8fb76-0.parquet";
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<InputStream> input_stream, fs_->Open(file_name));
    auto length = fs_->GetFileStatus(file_name).value().GetLen();
    auto in_stream =
        std::make_unique<ArrowInputStreamAdapter>(std::move(input_stream), length, pool_);
    std::map<std::string, std::string> options;
    ASSERT_OK_AND_ASSIGN(auto parquet_batch_reader,
                         ParquetFileBatchReader::Create(std::move(in_stream), options, batch_size_,
                                                        /*file_metadata=*/nullptr,
                                                        /*storage_read_bytes=*/nullptr, pool_,
                                                        /*hints=*/std::nullopt));
    // test GetFileSchema()
    ASSERT_OK_AND_ASSIGN(auto c_file_schema, parquet_batch_reader->GetFileSchema());
    auto arrow_file_schema = arrow::ImportSchema(c_file_schema.get()).ValueOrDie();
    ASSERT_TRUE(arrow_file_schema->Equals(*schema_));

    // NextBatch() without SetReadSchema(), will return data with
    // file schema
    ASSERT_OK_AND_ASSIGN(
        auto result_with_file_schema,
        paimon::test::ReadResultCollector::CollectResult(parquet_batch_reader.get()));
    auto expected_file_chunk_array = std::make_shared<arrow::ChunkedArray>(struct_array_);
    ASSERT_TRUE(result_with_file_schema->Equals(expected_file_chunk_array));
    // NextBatch() with SetReadSchema(), will return data with read schema
    arrow::Schema read_schema({schema_->field(0), schema_->field(9), schema_->field(12)});
    std::unique_ptr<ArrowSchema> c_read_schema = std::make_unique<ArrowSchema>();
    ASSERT_TRUE(arrow::ExportSchema(read_schema, c_read_schema.get()).ok());
    ASSERT_OK(parquet_batch_reader->SetReadSchema(c_read_schema.get(),
                                                  /*predicate=*/nullptr,
                                                  /*selection_bitmap=*/std::nullopt));
    auto expected_read_array =
        arrow::StructArray::Make(
            {struct_array_->field(0), struct_array_->field(9), struct_array_->field(12)},
            read_schema.fields())
            .ValueOrDie();
    auto expected_read_chunk_array = std::make_shared<arrow::ChunkedArray>(expected_read_array);
    ASSERT_OK_AND_ASSIGN(
        auto result_with_read_schema,
        paimon::test::ReadResultCollector::CollectResult(parquet_batch_reader.get()));
    ASSERT_TRUE(result_with_read_schema->Equals(expected_read_chunk_array));

    // NextBatch() with predicate
    auto predicate = PredicateBuilder::IsNull(
        /*field_index=*/0, /*field_name=*/"f1", FieldType::BOOLEAN);
    c_read_schema = std::make_unique<ArrowSchema>();
    ASSERT_TRUE(arrow::ExportSchema(read_schema, c_read_schema.get()).ok());
    ASSERT_OK(parquet_batch_reader->SetReadSchema(c_read_schema.get(), predicate,
                                                  /*selection_bitmap=*/std::nullopt));
    ASSERT_OK_AND_ASSIGN(result_with_read_schema, paimon::test::ReadResultCollector::CollectResult(
                                                      std::move(parquet_batch_reader)));
    ASSERT_FALSE(result_with_read_schema);
}

TEST_F(ParquetFileBatchReaderTest, TestSetReadSchemaWithLegacyParquetMissingFieldIds) {
    std::string file_name = paimon::test::GetDataDir() +
                            "/parquet/append_09.db/append_09/f1=20/bucket-0/"
                            "data-b446f78a-2cfb-4b3b-add8-31295d24a277-0.parquet";

    std::vector<DataField> read_fields = {
        DataField(0, arrow::field("f0", arrow::utf8())),
        DataField(2, arrow::field("f2", arrow::int32())),
        DataField(3, arrow::field("f3", arrow::float64())),
    };
    auto read_schema = DataField::ConvertDataFieldsToArrowSchema(read_fields);

    auto parquet_batch_reader =
        PrepareParquetFileBatchReader(file_name, read_schema, /*predicate=*/nullptr,
                                      /*selection_bitmap=*/std::nullopt, batch_size_);

    ASSERT_OK_AND_ASSIGN(auto result_array, paimon::test::ReadResultCollector::CollectResult(
                                                std::move(parquet_batch_reader)));

    std::shared_ptr<arrow::ChunkedArray> expected_array;
    ASSERT_TRUE(arrow::ipc::internal::json::ChunkedArrayFromJSON(
                    arrow::struct_(read_schema->fields()), {R"([
        ["Lucy", 1, 14.1]
    ])"},
                    &expected_array)
                    .ok());
    ASSERT_TRUE(result_array->Equals(expected_array))
        << "expected: " << expected_array->ToString() << "\nactual: " << result_array->ToString();
}

TEST_F(ParquetFileBatchReaderTest, TestNextBatchSimple) {
    std::string file_name = paimon::test::GetDataDir() +
                            "parquet/parquet_append_table.db/parquet_append_table/bucket-0/"
                            "data-9ea62f34-1dca-49c1-bf7a-d37303d8fb76-0.parquet";
    for (auto batch_size : {1, 2, 3, 5, 8, 10}) {
        auto parquet_batch_reader =
            PrepareParquetFileBatchReader(file_name, schema_, /*predicate=*/nullptr,
                                          /*selection_bitmap=*/std::nullopt, batch_size);
        ASSERT_OK_AND_ASSIGN(auto result_array, paimon::test::ReadResultCollector::CollectResult(
                                                    parquet_batch_reader.get()));
        parquet_batch_reader->Close();
        auto expected_array = std::make_shared<arrow::ChunkedArray>(struct_array_);
        ASSERT_TRUE(result_array->Equals(expected_array));
        // test metrics
        auto read_metrics = parquet_batch_reader->GetReaderMetrics();
        ASSERT_TRUE(read_metrics);
        ASSERT_OK_AND_ASSIGN(uint64_t storage_read_bytes,
                             read_metrics->GetCounter(ParquetMetrics::READ_STORAGE_BYTES));
        ASSERT_GT(storage_read_bytes, 0u);
    }
}

TEST_F(ParquetFileBatchReaderTest, ReleasesUnpublishedBatchWhenMetricsFail) {
    class FailingReadMetrics final : public MetricsImpl {
     public:
        void SetCounter(const std::string& name, uint64_t value) override {
            if (name == ParquetMetrics::READ_ROWS) {
                failed = true;
                throw std::bad_alloc();
            }
            MetricsImpl::SetCounter(name, value);
        }

        bool failed = false;
    };

    const auto file_name = paimon::test::GetDataDir() +
                           "parquet/parquet_append_table.db/parquet_append_table/bucket-0/"
                           "data-9ea62f34-1dca-49c1-bf7a-d37303d8fb76-0.parquet";
    const auto initial_bytes = pool_->bytes_allocated();
    const auto initial_export_bytes = arrow::default_memory_pool()->bytes_allocated();
    auto metrics = std::make_shared<FailingReadMetrics>();
    auto reader =
        PrepareParquetFileBatchReader(file_name, schema_, /*predicate=*/nullptr,
                                      /*selection_bitmap=*/std::nullopt, /*batch_size=*/1);
    ASSERT_TRUE(reader);
    reader->metrics_ = metrics;
    const auto batch = reader->NextBatch();
    EXPECT_TRUE(metrics->failed);
    ASSERT_NOK(batch);
    EXPECT_TRUE(batch.status().IsInvalid());
    reader->Close();
    reader.reset();
    EXPECT_EQ(pool_->bytes_allocated(), initial_bytes);
    EXPECT_EQ(arrow::default_memory_pool()->bytes_allocated(), initial_export_bytes);

    auto retry = PrepareParquetFileBatchReader(file_name, schema_, /*predicate=*/nullptr,
                                               /*selection_bitmap=*/std::nullopt, /*batch_size=*/1);
    ASSERT_TRUE(retry);
    ASSERT_OK_AND_ASSIGN(auto returned, retry->NextBatch());
    EXPECT_FALSE(BatchReader::IsEofBatch(returned));
    {
        auto array = arrow::ImportArray(returned.first.get(), returned.second.get());
        ASSERT_TRUE(array.ok()) << array.status().ToString();
        EXPECT_EQ(array.ValueOrDie()->length(), 1);
    }
    retry->Close();
    retry.reset();
    EXPECT_EQ(pool_->bytes_allocated(), initial_bytes);
    EXPECT_EQ(arrow::default_memory_pool()->bytes_allocated(), initial_export_bytes);
}

TEST_F(ParquetFileBatchReaderTest, TestNextBatchWithTargetSchema) {
    std::string file_name = paimon::test::GetDataDir() +
                            "parquet/parquet_append_table.db/parquet_append_table/bucket-0/"
                            "data-9ea62f34-1dca-49c1-bf7a-d37303d8fb76-0.parquet";
    auto read_schema = arrow::schema(arrow::FieldVector(
        {schema_->field(4), schema_->field(9), schema_->field(10), schema_->field(12)}));
    auto parquet_batch_reader =
        PrepareParquetFileBatchReader(file_name, read_schema, /*predicate=*/nullptr,
                                      /*selection_bitmap=*/std::nullopt, batch_size_);
    ASSERT_OK_AND_ASSIGN(auto result_array, paimon::test::ReadResultCollector::CollectResult(
                                                std::move(parquet_batch_reader)));
    auto expected_read_array =
        arrow::StructArray::Make({struct_array_->field(4), struct_array_->field(9),
                                  struct_array_->field(10), struct_array_->field(12)},
                                 read_schema->fields())
            .ValueOrDie();
    auto expected_chunk_array = std::make_shared<arrow::ChunkedArray>(expected_read_array);
    ASSERT_TRUE(result_array->Equals(expected_chunk_array));
}

TEST_F(ParquetFileBatchReaderTest, TestNextBatchWithOutofOrderTargetSchema) {
    std::string file_name = paimon::test::GetDataDir() +
                            "parquet/parquet_append_table.db/parquet_append_table/bucket-0/"
                            "data-9ea62f34-1dca-49c1-bf7a-d37303d8fb76-0.parquet";
    // read with f13, f11, f10, f5
    auto read_schema = arrow::schema(arrow::FieldVector(
        {schema_->field(12), schema_->field(10), schema_->field(9), schema_->field(4)}));
    auto parquet_batch_reader =
        PrepareParquetFileBatchReader(file_name, read_schema, /*predicate=*/nullptr,
                                      /*selection_bitmap=*/std::nullopt, batch_size_);
    ASSERT_OK_AND_ASSIGN(auto result_array, paimon::test::ReadResultCollector::CollectResult(
                                                std::move(parquet_batch_reader)));
    auto expected_read_array =
        arrow::StructArray::Make({struct_array_->field(12), struct_array_->field(10),
                                  struct_array_->field(9), struct_array_->field(4)},
                                 read_schema->fields())
            .ValueOrDie();
    auto expected_chunk_array = std::make_shared<arrow::ChunkedArray>(expected_read_array);
    ASSERT_TRUE(result_array->Equals(expected_chunk_array));
}

TEST_F(ParquetFileBatchReaderTest, TestNextBatchWithDictionary) {
    auto f0 = arrow::field("f0", arrow::list(arrow::utf8()));
    auto f1 = arrow::field("f1", arrow::map(arrow::utf8(), arrow::binary()));
    auto f2 = arrow::field(
        "f2", arrow::struct_({field("sub1", arrow::int64()), field("sub2", arrow::binary()),
                              field("sub3", arrow::utf8())}));

    arrow::FieldVector fields = {f0, f1, f2};
    auto src_array = std::dynamic_pointer_cast<arrow::StructArray>(
        arrow::ipc::internal::json::ArrayFromJSON(arrow::struct_(fields), R"([
        [["a", "a", "b"], [["a", "q"], ["b", "w"]],             [10, "q", "a"]],
        [["a", "c"],      [["a", "e"], ["b", "r"], ["c", "e"]], [20, "w", "a"]],
        [["a", "d"],      [["d", "r"], ["e", "t"]],             [null, "e", "b"]],
        [["a"],           [["a", "q"]],                         [null, "w", "c"]],
        [null,            [["a", "w"], ["f", "y"]],             [50, "r", null]],
        [["a"],           null,                                 [60, "r", "b"]],
        [["a", "b", "e"], [["a", null], ["b", "w"]],            null]
    ])")
            .ValueOrDie());
    auto src_schema = arrow::schema(fields);
    auto arrow_schema = arrow::schema(fields);
    auto expected_array = arrow::ChunkedArray::Make({src_array}).ValueOrDie();

    auto check_result = [&](bool enable_dictionary) {
        WriteArray(file_path_, src_array, arrow_schema, /*write_batch_size=*/1, enable_dictionary,
                   /*max_row_group_length=*/3);
        auto parquet_batch_reader =
            PrepareParquetFileBatchReader(file_path_, arrow_schema, /*predicate=*/nullptr,
                                          /*selection_bitmap=*/std::nullopt, /*batch_size=*/2);
        ASSERT_OK_AND_ASSIGN(
            std::shared_ptr<arrow::ChunkedArray> result_array,
            paimon::test::ReadResultCollector::CollectResult(std::move(parquet_batch_reader)));
        ASSERT_TRUE(result_array->Equals(expected_array)) << result_array->ToString();
    };
    check_result(true);
    check_result(false);

    {
        constexpr int32_t kRowCount = 2500;
        arrow::StringBuilder non_null_builder;
        arrow::StringBuilder mixed_null_builder;
        arrow::BinaryBuilder all_null_builder;
        ASSERT_TRUE(non_null_builder.Reserve(kRowCount).ok());
        ASSERT_TRUE(mixed_null_builder.Reserve(kRowCount).ok());
        ASSERT_TRUE(all_null_builder.Reserve(kRowCount).ok());
        for (int32_t i = 0; i < kRowCount; ++i) {
            const std::string val = "dict_val_" + std::to_string(i % 16);
            ASSERT_TRUE(non_null_builder.Append(val).ok());
            if (i % 7 == 0) {
                ASSERT_TRUE(mixed_null_builder.AppendNull().ok());
            } else {
                ASSERT_TRUE(mixed_null_builder.Append(val).ok());
            }
            ASSERT_TRUE(all_null_builder.AppendNull().ok());
        }
        auto non_null_col = non_null_builder.Finish().ValueOrDie();
        auto mixed_null_col = mixed_null_builder.Finish().ValueOrDie();
        auto all_null_col = all_null_builder.Finish().ValueOrDie();
        arrow::FieldVector dense_fields = {
            arrow::field("non_null_str", arrow::utf8(), /*nullable=*/false),
            arrow::field("nullable_no_null_str", arrow::utf8()),
            arrow::field("mixed_null_str", arrow::utf8()),
            arrow::field("all_null_bin", arrow::binary())};
        auto dense_schema = arrow::schema(dense_fields);
        auto dense_array =
            arrow::StructArray::Make({non_null_col, non_null_col, mixed_null_col, all_null_col},
                                     dense_fields)
                .ValueOrDie();
        const std::string dense_path = PathUtil::JoinPath(dir_->Str(), "dense_dict_batch.parquet");
        WriteArray(dense_path, dense_array, dense_schema, /*write_batch_size=*/kRowCount,
                   /*enable_dictionary=*/true, /*max_row_group_length=*/kRowCount);

        auto metadata_file =
            arrow::io::ReadableFile::Open(dense_path, arrow::default_memory_pool());
        ASSERT_TRUE(metadata_file.ok());
        std::unique_ptr<::parquet::arrow::FileReader> metadata_reader;
        ASSERT_TRUE(
            ::parquet::arrow::OpenFile(metadata_file.ValueOrDie(), arrow::default_memory_pool())
                .Value(&metadata_reader)
                .ok());
        auto metadata = metadata_reader->parquet_reader()->metadata();
        auto row_group = metadata->RowGroup(0);
        ASSERT_EQ(0, metadata->schema()->Column(0)->max_definition_level());
        ASSERT_EQ(1, metadata->schema()->Column(1)->max_definition_level());
        ASSERT_TRUE(row_group->ColumnChunk(0)->has_dictionary_page());
        ASSERT_TRUE(row_group->ColumnChunk(1)->has_dictionary_page());
        ASSERT_TRUE(row_group->ColumnChunk(2)->has_dictionary_page());

        auto batch_reader = PrepareParquetFileBatchReader(dense_path, dense_schema,
                                                          /*predicate=*/nullptr,
                                                          /*selection_bitmap=*/std::nullopt,
                                                          /*batch_size=*/kRowCount);
        ASSERT_OK_AND_ASSIGN(
            std::shared_ptr<arrow::ChunkedArray> dense_result,
            paimon::test::ReadResultCollector::CollectResult(std::move(batch_reader)));
        ASSERT_EQ(1, dense_result->num_chunks());
        auto result_struct = checked_pointer_cast<arrow::StructArray>(dense_result->chunk(0));
        ASSERT_TRUE(result_struct->field(0)->Equals(*non_null_col));
        ASSERT_TRUE(result_struct->field(1)->Equals(*non_null_col));
        ASSERT_TRUE(result_struct->field(2)->Equals(*mixed_null_col));
        ASSERT_TRUE(result_struct->field(3)->Equals(*all_null_col));
    }
}

TEST_F(ParquetFileBatchReaderTest, TestBinaryDictionaryOutputDependsOnStoredArrowSchema) {
    auto dictionary =
        arrow::ipc::internal::json::ArrayFromJSON(arrow::binary(), R"(["a\u0000b", ""])")
            .ValueOrDie();
    auto indices = arrow::ipc::internal::json::ArrayFromJSON(arrow::int32(), "[0, 1, null, 0, 1]")
                       .ValueOrDie();
    auto encoded = arrow::DictionaryArray::FromArrays(indices, dictionary).ValueOrDie();
    auto string_values = arrow::ipc::internal::json::ArrayFromJSON(
                             arrow::utf8(), R"(["new-1", "new-2", "new-3", "new-4"])")
                             .ValueOrDie();
    auto string_indices =
        arrow::ipc::internal::json::ArrayFromJSON(arrow::int32(), "[0, 1, 2, 3, 3]").ValueOrDie();
    auto strings = arrow::DictionaryArray::FromArrays(string_indices, string_values).ValueOrDie();
    auto schema = arrow::schema(
        {arrow::field("payload", encoded->type()), arrow::field("f2", strings->type())});
    auto table = arrow::Table::Make(schema, {encoded, strings});
    auto predicate =
        PredicateBuilder::Equal(1, "f2", FieldType::STRING, Literal(FieldType::STRING, "new-3", 5));
    for (bool store_schema : {false, true}) {
        SCOPED_TRACE(store_schema);
        auto sink = arrow::io::BufferOutputStream::Create().ValueOrDie();
        auto writer_properties =
            ::parquet::WriterProperties::Builder().enable_dictionary()->build();
        ::parquet::ArrowWriterProperties::Builder arrow_properties;
        if (store_schema) {
            arrow_properties.store_schema();
        }
        ASSERT_TRUE(::parquet::arrow::WriteTable(*table, pool_.get(), sink, /*chunk_size=*/3,
                                                 writer_properties, arrow_properties.build())
                        .ok());
        auto buffer = sink->Finish().ValueOrDie();
        for (bool passthrough : {false, true}) {
            SCOPED_TRACE(passthrough);
            auto input = std::make_shared<ByteArrayInputStream>(
                reinterpret_cast<const char*>(buffer->data()), buffer->size());
            auto stream =
                std::make_shared<ArrowInputStreamAdapter>(std::move(input), buffer->size(), pool_);
            auto bytes = stream->StorageReadBytes();
            ASSERT_OK_AND_ASSIGN(
                std::unique_ptr<ParquetFileBatchReader> reader,
                ParquetFileBatchReader::Create(
                    std::move(stream),
                    {{PARQUET_READ_ENABLE_DICTIONARY_PASSTHROUGH, passthrough ? "true" : "false"},
                     {PARQUET_READ_ENABLE_PAGE_INDEX_FILTER, "false"}},
                    /*batch_size=*/8, /*file_metadata=*/nullptr, bytes, pool_,
                    /*hints=*/std::nullopt));
            const auto footer_bytes = bytes->load();
            ASSERT_OK_AND_ASSIGN(auto ranges,
                                 reader->GetRowGroupCandidateRanges(table->num_rows(), predicate));
            ASSERT_TRUE(ranges.has_value());
            ASSERT_EQ((std::vector<Range>{Range(0, 2)}), *ranges);
            ASSERT_EQ(footer_bytes, bytes->load());

            auto check_row_groups = [&](const std::optional<RoaringBitmap32>& bitmap,
                                        uint64_t expected_groups) {
                ASSERT_OK_AND_ASSIGN(auto read_schema, reader->GetFileSchema());
                ASSERT_OK(reader->SetReadSchema(read_schema.get(), predicate, bitmap));
                auto metrics = reader->GetReaderMetrics();
                ASSERT_OK_AND_ASSIGN(
                    uint64_t groups,
                    metrics->GetCounter(ParquetMetrics::READ_ROW_GROUPS_AFTER_FILTER));
                ASSERT_EQ(expected_groups, groups);
            };
            // Only the first group can contain new-3. The bitmap selects the second group.
            ASSERT_NO_FATAL_FAILURE(check_row_groups(RoaringBitmap32::From({3}), 0));
            ASSERT_NO_FATAL_FAILURE(check_row_groups(std::nullopt, 1));
            ASSERT_OK_AND_ASSIGN(auto batch, reader->NextBatch());
            ASSERT_FALSE(BatchReader::IsEofBatch(batch));
            auto array = arrow::ImportArray(batch.first.get(), batch.second.get()).ValueOrDie();
            auto columns = checked_pointer_cast<arrow::StructArray>(array);
            ASSERT_EQ(store_schema || passthrough ? arrow::Type::DICTIONARY : arrow::Type::STRING,
                      columns->field(1)->type_id());
            auto result = columns->field(0);
            ASSERT_EQ(store_schema ? arrow::Type::DICTIONARY : arrow::Type::BINARY,
                      result->type_id());
            if (store_schema) {
                auto dict = checked_pointer_cast<arrow::DictionaryArray>(result);
                ASSERT_EQ(arrow::Type::BINARY, dict->dictionary()->type_id());
            }
            reader->Close();
            ASSERT_OK_AND_ASSIGN(auto closed_ranges,
                                 reader->GetRowGroupCandidateRanges(table->num_rows(), predicate));
            ASSERT_FALSE(closed_ranges);
            auto skipped = reader->GetSkippedReaderMetrics(/*count_row_groups=*/true, std::nullopt);
            ASSERT_OK_AND_ASSIGN(auto storage,
                                 skipped->GetCounter(ParquetMetrics::READ_STORAGE_BYTES));
            ASSERT_EQ(bytes->load(), storage);
        }
    }
}

TEST_F(ParquetFileBatchReaderTest, TestDictionaryStatisticsKeepEscapedLikeAndNaNMatches) {
    auto schema =
        arrow::schema({arrow::field("k", arrow::utf8()), arrow::field("v", arrow::float64()),
                       arrow::field("plain", arrow::utf8())});
    auto keys = arrow::ipc::internal::json::ArrayFromJSON(arrow::utf8(), R"(["a\\b", "a\\b"])")
                    .ValueOrDie();
    auto values =
        arrow::ipc::internal::json::ArrayFromJSON(arrow::float64(), "[0, NaN]").ValueOrDie();
    auto table = arrow::Table::Make(schema, {keys, values, keys});
    auto sink = arrow::io::BufferOutputStream::Create().ValueOrDie();
    auto props = ::parquet::WriterProperties::Builder().disable_dictionary("plain")->build();
    ASSERT_TRUE(
        ::parquet::arrow::WriteTable(*table, pool_.get(), sink, /*chunk_size=*/2, props).ok());
    auto buffer = sink->Finish().ValueOrDie();

    ASSERT_OK_AND_ASSIGN(auto escaped_like,
                         PredicateBuilder::Like(0, "k", FieldType::STRING,
                                                Literal(FieldType::STRING, R"(a\\b%)", 5)));
    // A single-value guarantee on a plain column must not fold an escaped LIKE to false.
    ASSERT_OK_AND_ASSIGN(auto plain_like,
                         PredicateBuilder::Like(2, "plain", FieldType::STRING,
                                                Literal(FieldType::STRING, R"(a\\b%)", 5)));
    auto match =
        PredicateBuilder::Equal(0, "k", FieldType::STRING, Literal(FieldType::STRING, R"(a\b)", 3));
    auto absent =
        PredicateBuilder::Equal(0, "k", FieldType::STRING, Literal(FieldType::STRING, "absent", 6));
    ASSERT_OK_AND_ASSIGN(auto both, PredicateBuilder::And({match, plain_like}));
    ASSERT_OK_AND_ASSIGN(auto either, PredicateBuilder::Or({absent, plain_like}));
    ASSERT_OK_AND_ASSIGN(auto no_match, PredicateBuilder::And({absent, plain_like}));
    // Paimon orders NaN above 10, while the footer records min = max = 0.
    ASSERT_OK_AND_ASSIGN(
        auto float_or_string,
        PredicateBuilder::Or(
            {PredicateBuilder::GreaterThan(1, "v", FieldType::DOUBLE, Literal(10.0)), absent}));
    // A dictionary conjunct can still reject the group even when LIKE cannot.
    const std::vector<std::pair<std::shared_ptr<Predicate>, bool>> cases = {
        {escaped_like, true},
        {plain_like, true},
        {both, true},
        {either, true},
        {float_or_string, true},
        {no_match, false},
        {PredicateBuilder::IsNull(0, "k", FieldType::STRING), false}};
    for (const auto& [predicate, keep_group] : cases) {
        SCOPED_TRACE(predicate->ToString());
        auto reader = PrepareParquetFileBatchReader(
            std::make_unique<arrow::io::BufferReader>(buffer),
            {{PARQUET_READ_ENABLE_DICTIONARY_PASSTHROUGH, "true"},
             {PARQUET_READ_ENABLE_PAGE_INDEX_FILTER, "false"}},
            schema, predicate, /*selection_bitmap=*/std::nullopt, /*batch_size=*/2);
        ASSERT_OK_AND_ASSIGN(auto batch, reader->NextBatch());
        ASSERT_EQ(keep_group, !BatchReader::IsEofBatch(batch));
        if (!keep_group) {
            continue;
        }
        auto array = arrow::ImportArray(batch.first.get(), batch.second.get()).ValueOrDie();
        ASSERT_EQ(2, array->length());
        ASSERT_EQ(arrow::Type::DICTIONARY,
                  checked_pointer_cast<arrow::StructArray>(array)->field(0)->type_id());
    }
}

TEST_F(ParquetFileBatchReaderTest, TestColumnarAccessWithBinaryDictionary) {
    const std::vector<std::string> values = {std::string("\x00\xff\x80", 3), "",
                                             std::string("a\0b", 3)};
    arrow::BinaryBuilder builder;
    for (const auto& value : values) {
        ASSERT_TRUE(builder.Append(value).ok());
    }
    std::shared_ptr<arrow::Array> dictionary;
    ASSERT_TRUE(builder.Finish(&dictionary).ok());
    auto indices =
        arrow::ipc::internal::json::ArrayFromJSON(arrow::int32(), "[0, 1, null, 2, 0, 1]")
            .ValueOrDie();
    auto dict_array = arrow::DictionaryArray::FromArrays(indices, dictionary).ValueOrDie();
    auto schema = arrow::schema({arrow::field("payload", dict_array->type())});
    auto table = arrow::Table::Make(schema, {dict_array});
    auto sink = arrow::io::BufferOutputStream::Create().ValueOrDie();
    auto writer_properties = ::parquet::WriterProperties::Builder().enable_dictionary()->build();
    // Preserve the Arrow dictionary type so the reader returns dictionary-encoded binary.
    auto arrow_properties = ::parquet::ArrowWriterProperties::Builder().store_schema()->build();
    ASSERT_TRUE(::parquet::arrow::WriteTable(*table, pool_.get(), sink, /*chunk_size=*/3,
                                             writer_properties, arrow_properties)
                    .ok());
    auto buffer = sink->Finish().ValueOrDie();
    auto reader = PrepareParquetFileBatchReader(std::make_unique<arrow::io::BufferReader>(buffer),
                                                /*options=*/{}, schema, /*predicate=*/nullptr,
                                                /*selection_bitmap=*/std::nullopt,
                                                /*batch_size=*/2);
    ASSERT_TRUE(reader);

    auto pool = GetDefaultPool();
    const std::vector<int32_t> expected_indices = {0, 1, -1, 2, 0, 1};
    int32_t row_offset = 0;
    while (true) {
        ASSERT_OK_AND_ASSIGN(auto batch, reader->NextBatch());
        if (BatchReader::IsEofBatch(batch)) {
            break;
        }
        auto array = arrow::ImportArray(batch.first.get(), batch.second.get()).ValueOrDie();
        auto struct_array = std::dynamic_pointer_cast<arrow::StructArray>(array);
        ASSERT_TRUE(struct_array);
        auto payload = std::dynamic_pointer_cast<arrow::DictionaryArray>(struct_array->field(0));
        ASSERT_TRUE(payload);
        ASSERT_EQ(arrow::Type::BINARY, payload->dictionary()->type_id());
        auto ctx = std::make_shared<ColumnarBatchContext>(struct_array->fields(), pool);
        ColumnarArray column(payload.get(), pool, /*offset=*/0, payload->length());
        for (int32_t pos = 0; pos < struct_array->length(); ++pos) {
            ASSERT_LT(row_offset, expected_indices.size());
            int32_t index = expected_indices[row_offset++];
            ColumnarRow row(struct_array->fields(), pool, pos);
            ColumnarRowRef row_ref(ctx, pos);
            ASSERT_EQ(index == -1, row.IsNullAt(0));
            ASSERT_EQ(index == -1, row_ref.IsNullAt(0));
            ASSERT_EQ(index == -1, column.IsNullAt(pos));
            if (index == -1) {
                continue;
            }
            ASSERT_EQ(values[index], row.GetStringView(0));
            ASSERT_EQ(Bytes(values[index], pool.get()), *row.GetBinary(0));
            ASSERT_EQ(values[index], row_ref.GetStringView(0));
            ASSERT_EQ(Bytes(values[index], pool.get()), *row_ref.GetBinary(0));
            ASSERT_EQ(values[index], column.GetStringView(pos));
            ASSERT_EQ(Bytes(values[index], pool.get()), *column.GetBinary(pos));
        }
    }
    ASSERT_EQ(expected_indices.size(), row_offset);
    reader->Close();
}

TEST_F(ParquetFileBatchReaderTest, TestNestedStructChildProjectionRecall) {
    auto f0 = arrow::field("f0", arrow::int32());
    auto f1 = arrow::field(
        "f1", arrow::struct_({arrow::field("c0", arrow::int64()), arrow::field("c1", arrow::utf8()),
                              arrow::field("c2", arrow::float64())}));
    auto f2 = arrow::field("f2", arrow::utf8());

    auto write_schema = arrow::schema({f0, f1, f2});
    auto write_array = std::dynamic_pointer_cast<arrow::StructArray>(
        arrow::ipc::internal::json::ArrayFromJSON(arrow::struct_(write_schema->fields()), R"([
        [1, [100, "a", 1.1], "x"],
        [2, [200, "b", 2.2], "y"],
        [3, [300, null, 3.3], "z"]
    ])")
            .ValueOrDie());

    WriteArray(file_path_, write_array, write_schema,
               /*write_batch_size=*/write_array->length(),
               /*enable_dictionary=*/false, /*max_row_group_length=*/write_array->length());

    auto read_schema = MakeReadSchema({
        f0,
        arrow::field("f1", arrow::struct_({arrow::field("c1", arrow::utf8())})),
    });

    auto parquet_batch_reader =
        PrepareParquetFileBatchReader(file_path_, read_schema, /*predicate=*/nullptr,
                                      /*selection_bitmap=*/std::nullopt, /*batch_size=*/2);

    ASSERT_OK_AND_ASSIGN(auto result_array, paimon::test::ReadResultCollector::CollectResult(
                                                std::move(parquet_batch_reader)));

    std::shared_ptr<arrow::ChunkedArray> expected_array;
    ASSERT_TRUE(arrow::ipc::internal::json::ChunkedArrayFromJSON(
                    arrow::struct_(read_schema->fields()), {R"([
        [1, ["a"]],
        [2, ["b"]],
        [3, [null]]
    ])"},
                    &expected_array)
                    .ok());

    ASSERT_TRUE(result_array->Equals(expected_array))
        << "expected: " << expected_array->ToString() << "\nactual: " << result_array->ToString();
}

TEST_F(ParquetFileBatchReaderTest, TestReadSchemaWithMapSelectedKeysMetadata) {
    auto id_field = arrow::field("id", arrow::int32());
    auto map_field = arrow::field("m", arrow::map(arrow::utf8(), arrow::int32()));

    auto write_schema = arrow::schema({id_field, map_field});
    auto write_array = std::dynamic_pointer_cast<arrow::StructArray>(
        arrow::ipc::internal::json::ArrayFromJSON(arrow::struct_(write_schema->fields()), R"([
        [1, [["k1", 10], ["k2", 20], ["k3", 30]]],
        [2, [["k2", 200]]],
        [3, null]
    ])")
            .ValueOrDie());

    WriteArray(file_path_, write_array, write_schema,
               /*write_batch_size=*/write_array->length(),
               /*enable_dictionary=*/false, /*max_row_group_length=*/write_array->length());

    // selected-keys metadata is consumed by upper-level field mapping; format reader should
    // still accept the schema and read data correctly.
    auto read_schema = MakeReadSchema(
        {id_field, WithMapSelectedKeys(map_field, "k1,k3")});  // NOLINT(whitespace/comma)

    auto parquet_batch_reader =
        PrepareParquetFileBatchReader(file_path_, read_schema, /*predicate=*/nullptr,
                                      /*selection_bitmap=*/std::nullopt, /*batch_size=*/2);

    ASSERT_OK_AND_ASSIGN(auto result_array, paimon::test::ReadResultCollector::CollectResult(
                                                std::move(parquet_batch_reader)));
    auto expected_array = arrow::ChunkedArray::Make({write_array}).ValueOrDie();
    ASSERT_TRUE(result_array->Equals(expected_array))
        << "expected: " << expected_array->ToString() << "\nactual: " << result_array->ToString();
}

TEST_F(ParquetFileBatchReaderTest, TestNestedListTimestampTimezoneAndMapFieldName) {
    const std::string timezone = "Asia/Shanghai";
    paimon::test::TimezoneGuard timezone_guard(timezone);

    auto write_attrs_type =
        std::make_shared<arrow::MapType>(arrow::field("key", arrow::utf8(), /*nullable=*/false),
                                         arrow::field("attrs", arrow::utf8()));
    auto write_element_type = arrow::struct_({
        arrow::field("key", arrow::utf8()),
        arrow::field("attrs", write_attrs_type),
        arrow::field("updated_at", arrow::timestamp(arrow::TimeUnit::MICRO, timezone)),
    });
    auto write_schema = arrow::schema(
        {arrow::field("annotations", arrow::list(arrow::field("element", write_element_type)))});

    const std::string data_json = R"([
        [[ ["ann-1", [["source", "model"]], "2026-07-16 12:00:00.000001"] ]],
        [[ ["ann-2", [], "2026-07-16 12:00:00.000002"],
           ["ann-3", null, null] ]],
        [null]
    ])";
    auto write_array = std::dynamic_pointer_cast<arrow::StructArray>(
        arrow::ipc::internal::json::ArrayFromJSON(arrow::struct_(write_schema->fields()), data_json)
            .ValueOrDie());
    WriteArray(file_path_, write_array, write_schema, /*write_batch_size=*/write_array->length(),
               /*enable_dictionary=*/false, /*max_row_group_length=*/write_array->length());

    auto read_element_type = arrow::struct_({
        arrow::field("key", arrow::utf8()),
        arrow::field("attrs", arrow::map(arrow::utf8(), arrow::utf8())),
        arrow::field("updated_at", arrow::timestamp(arrow::TimeUnit::MICRO, timezone)),
    });
    auto read_schema = arrow::schema(
        {arrow::field("annotations", arrow::list(arrow::field("element", read_element_type)))});
    auto expected_array = std::dynamic_pointer_cast<arrow::StructArray>(
        arrow::ipc::internal::json::ArrayFromJSON(arrow::struct_(read_schema->fields()), data_json)
            .ValueOrDie());

    auto parquet_batch_reader =
        PrepareParquetFileBatchReader(file_path_, read_schema, /*predicate=*/nullptr,
                                      /*selection_bitmap=*/std::nullopt, /*batch_size=*/2);
    ASSERT_OK_AND_ASSIGN(auto result_array, paimon::test::ReadResultCollector::CollectResult(
                                                parquet_batch_reader.get()));
    auto expected_chunked_array = arrow::ChunkedArray::Make({expected_array}).ValueOrDie();
    ASSERT_TRUE(result_array->Equals(expected_chunked_array))
        << "expected: " << expected_chunked_array->ToString()
        << "\nactual: " << result_array->ToString();

    auto projected_element_type = arrow::struct_({
        arrow::field("key", arrow::utf8()),
        arrow::field("attrs", arrow::map(arrow::utf8(), arrow::utf8())),
    });
    auto partial_read_schema = arrow::schema({arrow::field(
        "annotations", arrow::list(arrow::field("element", projected_element_type)))});
    auto c_partial_read_schema = std::make_unique<ArrowSchema>();
    ASSERT_TRUE(arrow::ExportSchema(*partial_read_schema, c_partial_read_schema.get()).ok());
    ASSERT_NOK_WITH_MSG(
        parquet_batch_reader->SetReadSchema(c_partial_read_schema.get(), /*predicate=*/nullptr,
                                            /*selection_bitmap=*/std::nullopt),
        "Parquet does not support partial projection inside list/map");

    auto mismatched_element_type = arrow::struct_({
        arrow::field("key", arrow::utf8()),
        arrow::field("attrs", arrow::map(arrow::utf8(), arrow::utf8())),
        arrow::field("updated_at", arrow::utf8()),
    });
    auto mismatched_read_schema = arrow::schema({arrow::field(
        "annotations", arrow::list(arrow::field("element", mismatched_element_type)))});
    auto c_mismatched_read_schema = std::make_unique<ArrowSchema>();
    ASSERT_TRUE(arrow::ExportSchema(*mismatched_read_schema, c_mismatched_read_schema.get()).ok());
    ASSERT_NOK_WITH_MSG(
        parquet_batch_reader->SetReadSchema(c_mismatched_read_schema.get(), /*predicate=*/nullptr,
                                            /*selection_bitmap=*/std::nullopt),
        "Parquet does not support partial projection inside list/map");

    auto unsupported_timestamp_element_type = arrow::struct_({
        arrow::field("key", arrow::utf8()),
        arrow::field("attrs", arrow::map(arrow::utf8(), arrow::utf8())),
        arrow::field("updated_at", arrow::timestamp(arrow::TimeUnit::NANO, timezone)),
    });
    auto unsupported_timestamp_schema = arrow::schema({arrow::field(
        "annotations", arrow::list(arrow::field("element", unsupported_timestamp_element_type)))});
    auto c_unsupported_timestamp_schema = std::make_unique<ArrowSchema>();
    ASSERT_TRUE(
        arrow::ExportSchema(*unsupported_timestamp_schema, c_unsupported_timestamp_schema.get())
            .ok());
    ASSERT_NOK_WITH_MSG(parquet_batch_reader->SetReadSchema(c_unsupported_timestamp_schema.get(),
                                                            /*predicate=*/nullptr,
                                                            /*selection_bitmap=*/std::nullopt),
                        "Parquet does not support partial projection inside list/map");
}

TEST_F(ParquetFileBatchReaderTest, TestNestedTimestampSecondReadFromMilliFile) {
    const std::string timezone = "Asia/Shanghai";
    paimon::test::TimezoneGuard timezone_guard(timezone);

    // Parquet has no second-precision timestamp, so the writer stores second timestamps as
    // milliseconds. Reading them back with a second-precision schema must cast milli to second,
    // including for timestamp leaves nested inside list/struct/map.
    auto event_type = arrow::struct_({
        arrow::field("name", arrow::utf8()),
        arrow::field("ts_sec", arrow::timestamp(arrow::TimeUnit::SECOND)),
        arrow::field("ts_tz_sec", arrow::timestamp(arrow::TimeUnit::SECOND, timezone)),
    });
    auto schema = arrow::schema({
        arrow::field("events", arrow::list(arrow::field("element", event_type))),
        arrow::field("marks", arrow::map(arrow::utf8(), arrow::timestamp(arrow::TimeUnit::SECOND))),
    });

    const std::string data_json = R"([
        [[ ["e-1", "2026-07-16 12:00:01", "2026-07-16 12:00:02"] ],
         [["begin", "2026-07-16 12:00:03"]]],
        [[ ["e-2", "2026-07-16 12:00:04", null],
           ["e-3", null, "2026-07-16 12:00:05"] ], []],
        [[null], null]
    ])";
    auto write_array = std::dynamic_pointer_cast<arrow::StructArray>(
        arrow::ipc::internal::json::ArrayFromJSON(arrow::struct_(schema->fields()), data_json)
            .ValueOrDie());
    WriteArray(file_path_, write_array, schema, /*write_batch_size=*/write_array->length(),
               /*enable_dictionary=*/false, /*max_row_group_length=*/write_array->length());

    auto parquet_batch_reader =
        PrepareParquetFileBatchReader(file_path_, schema, /*predicate=*/nullptr,
                                      /*selection_bitmap=*/std::nullopt, /*batch_size=*/2);

    // The nested second timestamps are physically stored as milliseconds in the file.
    ASSERT_OK_AND_ASSIGN(auto c_file_schema, parquet_batch_reader->GetFileSchema());
    auto file_schema = arrow::ImportSchema(c_file_schema.get()).ValueOr(nullptr);
    ASSERT_TRUE(file_schema);
    auto file_event_type =
        static_cast<const arrow::ListType&>(*file_schema->field(0)->type()).value_type();
    ASSERT_EQ(arrow::Type::STRUCT, file_event_type->id());
    ASSERT_EQ(arrow::TimeUnit::MILLI,
              static_cast<const arrow::TimestampType&>(*file_event_type->field(1)->type()).unit());
    ASSERT_EQ(arrow::TimeUnit::MILLI,
              static_cast<const arrow::TimestampType&>(*file_event_type->field(2)->type()).unit());
    auto file_mark_type =
        static_cast<const arrow::MapType&>(*file_schema->field(1)->type()).item_type();
    ASSERT_EQ(arrow::TimeUnit::MILLI,
              static_cast<const arrow::TimestampType&>(*file_mark_type).unit());

    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<arrow::ChunkedArray> result_array,
        paimon::test::ReadResultCollector::CollectResult(std::move(parquet_batch_reader)));
    auto expected_array = arrow::ChunkedArray::Make({write_array}).ValueOrDie();
    ASSERT_TRUE(result_array->Equals(expected_array))
        << "expected: " << expected_array->ToString() << "\nactual: " << result_array->ToString();
}

TEST_F(ParquetFileBatchReaderTest, TestGetFileSchemaWithFieldId) {
    std::string file_name = paimon::test::GetDataDir() +
                            "parquet/parquet_append_table.db/parquet_append_table/bucket-0/"
                            "data-9ea62f34-1dca-49c1-bf7a-d37303d8fb76-0.parquet";
    auto parquet_batch_reader = PrepareParquetFileBatchReader(
        file_name, schema_, /*predicate=*/nullptr, /*selection_bitmap=*/std::nullopt, batch_size_);
    ASSERT_OK_AND_ASSIGN(auto c_file_schema, parquet_batch_reader->GetFileSchema());
    auto arrow_file_schema = arrow::ImportSchema(c_file_schema.get()).ValueOr(nullptr);
    ASSERT_TRUE(arrow_file_schema);
    ASSERT_OK_AND_ASSIGN(auto data_fields,
                         DataField::ConvertArrowSchemaToDataFields(arrow_file_schema));

    auto list_type = arrow::list(DataField::ConvertDataFieldToArrowField(
        DataField(536880129, arrow::field("item", arrow::float32()))));
    std::vector<DataField> struct_fields = {DataField(10, arrow::field("f0", arrow::boolean())),
                                            DataField(11, arrow::field("f1", arrow::int64()))};
    auto struct_type = DataField::ConvertDataFieldsToArrowStructType(struct_fields);
    auto map_type = arrow::map(list_type, struct_type);

    std::vector<DataField> expected_data_fields = {
        DataField(0, arrow::field("f1", arrow::boolean())),
        DataField(1, arrow::field("f2", arrow::int8())),
        DataField(2, arrow::field("f3", arrow::int16())),
        DataField(3, arrow::field("f4", arrow::int32())),
        DataField(4, arrow::field("f5", arrow::int64())),
        DataField(5, arrow::field("f6", arrow::float32())),
        DataField(6, arrow::field("f7", arrow::float64())),
        DataField(7, arrow::field("f8", arrow::utf8())),
        DataField(8, arrow::field("f9", arrow::binary())),
        DataField(9, arrow::field("f10", map_type)),
        DataField(12, arrow::field("f11", arrow::timestamp(arrow::TimeUnit::NANO))),
        DataField(13, arrow::field("f12", arrow::date32())),
        DataField(14, arrow::field("f13", arrow::decimal128(2, 2))),
    };
    ASSERT_EQ(data_fields, expected_data_fields);
}

TEST_F(ParquetFileBatchReaderTest, TestCreateReaderProperties) {
    {
        // test default options
        std::map<std::string, std::string> options;
        ASSERT_OK_AND_ASSIGN(auto reader_properties, ParquetFileBatchReader::CreateReaderProperties(
                                                         pool_, options,
                                                         /*hints=*/std::nullopt));
        ASSERT_EQ(reader_properties.is_buffered_stream_enabled(), true);
    }
}

TEST_F(ParquetFileBatchReaderTest, TestCreateArrowReaderProperties) {
    {
        // test default options
        std::map<std::string, std::string> options;
        int32_t batch_size = 1024;
        ASSERT_OK_AND_ASSIGN(
            auto arrow_reader_properties,
            ParquetFileBatchReader::CreateArrowReaderProperties(pool_, options, batch_size,
                                                                /*hints=*/std::nullopt));
        ASSERT_EQ(arrow_reader_properties.pre_buffer(), true);
        ASSERT_EQ(arrow_reader_properties.batch_size(), 1024);
        ASSERT_EQ(arrow_reader_properties.use_threads(), true);
        ASSERT_EQ(arrow::GetCpuThreadPoolCapacity(), 3);
        auto expected_cache_options = arrow::io::CacheOptions::Defaults();
        expected_cache_options.hole_size_limit = DEFAULT_PARQUET_READ_CACHE_OPTION_HOLE_SIZE_LIMIT;
        ASSERT_EQ(arrow_reader_properties.cache_options(), expected_cache_options);
    }
    {
        std::map<std::string, std::string> options = {{PARQUET_READ_EXECUTOR_THREAD_COUNT, "0"}};
        int32_t batch_size = 1024;
        ASSERT_OK_AND_ASSIGN(
            auto arrow_reader_properties,
            ParquetFileBatchReader::CreateArrowReaderProperties(pool_, options, batch_size,
                                                                /*hints=*/std::nullopt));
        ASSERT_EQ(arrow_reader_properties.use_threads(), false);
    }
    {
        std::map<std::string, std::string> options = {{PARQUET_READ_EXECUTOR_THREAD_COUNT, "6"}};
        int32_t batch_size = 1024;
        ASSERT_OK_AND_ASSIGN(
            auto arrow_reader_properties,
            ParquetFileBatchReader::CreateArrowReaderProperties(pool_, options, batch_size,
                                                                /*hints=*/std::nullopt));
        ASSERT_EQ(arrow_reader_properties.use_threads(), true);
        ASSERT_EQ(arrow::GetCpuThreadPoolCapacity(), 6);
    }
    {
        std::map<std::string, std::string> options = {
            {PARQUET_READ_CACHE_OPTION_LAZY, "true"},
            {PARQUET_READ_CACHE_OPTION_PREFETCH_LIMIT, "2"},
            {PARQUET_READ_CACHE_OPTION_HOLE_SIZE_LIMIT, "1048576"},
            {PARQUET_READ_CACHE_OPTION_RANGE_SIZE_LIMIT, "8388608"},
        };
        ASSERT_OK_AND_ASSIGN(
            auto arrow_reader_properties,
            ParquetFileBatchReader::CreateArrowReaderProperties(pool_, options, 1024,
                                                                /*hints=*/std::nullopt));
        const auto& cache_options = arrow_reader_properties.cache_options();
        ASSERT_TRUE(cache_options.lazy);
        ASSERT_EQ(cache_options.prefetch_limit, 2);
        ASSERT_EQ(cache_options.hole_size_limit, 1024 * 1024);
        ASSERT_EQ(cache_options.range_size_limit, 8 * 1024 * 1024);
    }
    {
        std::map<std::string, std::string> options = {
            {PARQUET_READ_CACHE_OPTION_HOLE_SIZE_LIMIT, "-1"},
        };
        ASSERT_NOK_WITH_MSG(
            ParquetFileBatchReader::CreateArrowReaderProperties(pool_, options, 1024,
                                                                /*hints=*/std::nullopt),
            "parquet.read.cache-option.hole-size-limit must be non-negative");
    }
    {
        std::map<std::string, std::string> options = {
            {PARQUET_READ_CACHE_OPTION_HOLE_SIZE_LIMIT, "1048576"},
            {PARQUET_READ_CACHE_OPTION_RANGE_SIZE_LIMIT, "1048576"},
        };
        ASSERT_NOK_WITH_MSG(
            ParquetFileBatchReader::CreateArrowReaderProperties(pool_, options, 1024,
                                                                /*hints=*/std::nullopt),
            "parquet.read.cache-option.range-size-limit must be greater than "
            "parquet.read.cache-option.hole-size-limit");
    }
}

TEST_F(ParquetFileBatchReaderTest, TestPreBufferReadHints) {
    const int32_t batch_size = 1024;
    // When both framework prefetch and the shared read-ahead cache are active, parquet's own
    // pre-buffering must be disabled even if the option explicitly enables it (runtime state
    // takes precedence over the option).
    {
        std::map<std::string, std::string> options = {{PARQUET_READ_ENABLE_PRE_BUFFER, "true"}};
        ReadHints hints;
        hints.prefetch_enabled = true;
        hints.read_ahead_cache_enabled = true;
        ASSERT_OK_AND_ASSIGN(auto arrow_props, ParquetFileBatchReader::CreateArrowReaderProperties(
                                                   pool_, options, batch_size, hints));
        ASSERT_EQ(arrow_props.pre_buffer(), false);
        ASSERT_OK_AND_ASSIGN(auto reader_props,
                             ParquetFileBatchReader::CreateReaderProperties(pool_, options, hints));
        ASSERT_EQ(reader_props.is_buffered_stream_enabled(), false);
    }
    // Only prefetch enabled (cache disabled): fall back to the option, which defaults to true.
    {
        std::map<std::string, std::string> options;
        ReadHints hints;
        hints.prefetch_enabled = true;
        hints.read_ahead_cache_enabled = false;
        ASSERT_OK_AND_ASSIGN(auto arrow_props, ParquetFileBatchReader::CreateArrowReaderProperties(
                                                   pool_, options, batch_size, hints));
        ASSERT_EQ(arrow_props.pre_buffer(), true);
    }
    // Only cache enabled (prefetch disabled): fall back to the option, which defaults to true.
    {
        std::map<std::string, std::string> options;
        ReadHints hints;
        hints.prefetch_enabled = false;
        hints.read_ahead_cache_enabled = true;
        ASSERT_OK_AND_ASSIGN(auto arrow_props, ParquetFileBatchReader::CreateArrowReaderProperties(
                                                   pool_, options, batch_size, hints));
        ASSERT_EQ(arrow_props.pre_buffer(), true);
    }
    // Neither active and the option explicitly disabled: honor the option.
    {
        std::map<std::string, std::string> options = {{PARQUET_READ_ENABLE_PRE_BUFFER, "false"}};
        ReadHints hints;
        ASSERT_OK_AND_ASSIGN(auto arrow_props, ParquetFileBatchReader::CreateArrowReaderProperties(
                                                   pool_, options, batch_size, hints));
        ASSERT_EQ(arrow_props.pre_buffer(), false);
        ASSERT_OK_AND_ASSIGN(auto reader_props,
                             ParquetFileBatchReader::CreateReaderProperties(pool_, options, hints));
        ASSERT_EQ(reader_props.is_buffered_stream_enabled(), false);
    }
    // Neither active and no option: default to enabled.
    {
        std::map<std::string, std::string> options;
        ReadHints hints;
        ASSERT_OK_AND_ASSIGN(auto arrow_props, ParquetFileBatchReader::CreateArrowReaderProperties(
                                                   pool_, options, batch_size, hints));
        ASSERT_EQ(arrow_props.pre_buffer(), true);
    }
    // No hints provided at all (builder used without WithReadHints): fall back to the option.
    {
        std::map<std::string, std::string> options = {{PARQUET_READ_ENABLE_PRE_BUFFER, "false"}};
        ASSERT_OK_AND_ASSIGN(auto arrow_props, ParquetFileBatchReader::CreateArrowReaderProperties(
                                                   pool_, options, batch_size,
                                                   /*hints=*/std::nullopt));
        ASSERT_EQ(arrow_props.pre_buffer(), false);
    }
}

TEST_F(ParquetFileBatchReaderTest, TestPrefetchWindowOptions) {
    struct AsyncReadCountingInputStream : public InputStream {
        explicit AsyncReadCountingInputStream(std::shared_ptr<InputStream> inner)
            : inner_(std::move(inner)) {}
        Status Seek(int64_t offset, SeekOrigin origin) override {
            return inner_->Seek(offset, origin);
        }
        Result<int64_t> GetPos() const override {
            return inner_->GetPos();
        }
        Result<int64_t> Read(char* buffer, int64_t size) override {
            return inner_->Read(buffer, size);
        }
        Result<int64_t> Read(char* buffer, int64_t size, int64_t offset) override {
            return inner_->Read(buffer, size, offset);
        }
        void ReadAsync(char* buffer, int64_t size, int64_t offset,
                       std::function<void(Status)>&& callback) override {
            async_reads_.fetch_add(1);
            inner_->ReadAsync(buffer, size, offset, std::move(callback));
        }
        Status Close() override {
            return inner_->Close();
        }
        Result<std::string> GetUri() const override {
            return inner_->GetUri();
        }
        Result<int64_t> Length() const override {
            return inner_->Length();
        }
        int32_t AsyncReads() const {
            return async_reads_.load();
        }
        std::shared_ptr<InputStream> inner_;
        std::atomic<int32_t> async_reads_{0};
    };

    WriteArray(file_path_, struct_array_, schema_, /*write_batch_size=*/1,
               /*enable_dictionary=*/false, /*max_row_group_length=*/1);
    {
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<InputStream> input, fs_->Open(file_path_));
        ParquetReaderBuilder builder({{PARQUET_READ_CACHE_OPTION_WINDOW_SIZE_LIMIT, "-1"}},
                                     batch_size_);
        builder.WithMemoryPool(GetDefaultPool());
        ASSERT_NOK_WITH_MSG(builder.Build(input),
                            "parquet.read.cache-option.window-size-limit -1 is less than 0");
    }
    {
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<InputStream> input, fs_->Open(file_path_));
        ParquetReaderBuilder builder({{PARQUET_READ_CACHE_OPTION_PREFETCH_ROW_GROUPS, "-1"}},
                                     batch_size_);
        builder.WithMemoryPool(GetDefaultPool());
        ASSERT_NOK_WITH_MSG(builder.Build(input),
                            "parquet.read.cache-option.prefetch-row-groups -1 is less than 0");
    }
    const std::vector<std::pair<std::map<std::string, std::string>, int32_t>> cases = {
        {{{PARQUET_READ_CACHE_OPTION_WINDOW_SIZE_LIMIT, "0"}}, 0},
        {{{PARQUET_READ_CACHE_OPTION_PREFETCH_ROW_GROUPS, "0"}}, 1},
        {{}, 2},
        {{{PARQUET_READ_CACHE_OPTION_PREFETCH_ROW_GROUPS, "2"}}, 3},
    };
    for (const auto& [opts, expected_first_batch_async_reads] : cases) {
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<InputStream> raw_input, fs_->Open(file_path_));
        auto counting_input = std::make_shared<AsyncReadCountingInputStream>(raw_input);
        ParquetReaderBuilder builder(opts, /*batch_size=*/1);
        builder.WithMemoryPool(GetDefaultPool());
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileBatchReader> reader,
                             builder.Build(counting_input));
        ASSERT_OK_AND_ASSIGN(BatchReader::ReadBatch first_batch, reader->NextBatch());
        ASSERT_FALSE(BatchReader::IsEofBatch(first_batch));
        ASSERT_EQ(expected_first_batch_async_reads, counting_input->AsyncReads());
        int64_t total_rows = first_batch.first->length;
        ArrowArrayRelease(first_batch.first.get());
        ArrowSchemaRelease(first_batch.second.get());
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::ChunkedArray> rest,
                             paimon::test::ReadResultCollector::CollectResult(reader.get()));
        if (rest) {
            total_rows += rest->length();
        }
        ASSERT_EQ(struct_array_->length(), total_rows);
    }
}

TEST_F(ParquetFileBatchReaderTest, TestBitmapRowGroupPushDownWithMultiRowGroups) {
    arrow::FieldVector fields = {arrow::field("f0", arrow::int32())};
    auto arrow_type = arrow::struct_(fields);
    auto src_array = std::dynamic_pointer_cast<arrow::StructArray>(
        arrow::ipc::internal::json::ArrayFromJSON(arrow_type, R"([
        [0],
        [1],
        [2],
        [3],
        [4],
        [5],
        [6],
        [7],
        [8],
        [9],
        [10],
        [11]
    ])")
            .ValueOrDie());
    auto src_schema = arrow::schema(fields);
    std::optional<RoaringBitmap32> bitmap = RoaringBitmap32::From({3, 5});
    // data in file rowGroup0:[0, 1, 2, 3, 4, 5] | rowGroup1:[6, 7, 8, 9, 10, 11]

    auto arrow_schema = arrow::schema(fields);
    WriteArray(file_path_, src_array, arrow_schema, /*write_batch_size=*/12,
               /*enable_dictionary=*/true,
               /*max_row_group_length=*/6);

    auto parquet_batch_reader = PrepareParquetFileBatchReader(
        file_path_, arrow_schema, /*predicate=*/nullptr, bitmap, /*batch_size=*/12);

    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<arrow::ChunkedArray> result_array,
        paimon::test::ReadResultCollector::CollectResult(std::move(parquet_batch_reader)));

    auto expected_array = arrow::ChunkedArray::Make({src_array->Slice(0, 6)}).ValueOrDie();
    ASSERT_TRUE(result_array->Equals(expected_array)) << result_array->ToString();
}
TEST_F(ParquetFileBatchReaderTest, TestBitmapPagePushDownWithMultiRowGroups) {
    arrow::FieldVector fields = {arrow::field("f0", arrow::int32())};
    auto arrow_type = arrow::struct_(fields);
    auto src_array = std::dynamic_pointer_cast<arrow::StructArray>(
        arrow::ipc::internal::json::ArrayFromJSON(arrow_type, R"([
        [0],
        [1],
        [2],
        [3],
        [4],
        [5],
        [6],
        [7],
        [8],
        [9],
        [10],
        [11]
    ])")
            .ValueOrDie());
    auto src_schema = arrow::schema(fields);
    std::optional<RoaringBitmap32> bitmap = RoaringBitmap32::From({3, 5});
    // data in file rowGroup0:[0, 1, 2, 3, 4, 5] | rowGroup1:[6, 7, 8, 9, 10, 11]

    auto arrow_schema = arrow::schema(fields);
    WriteArray(file_path_, src_array, arrow_schema, /*write_batch_size=*/12,
               /*enable_dictionary=*/true,
               /*max_row_group_length=*/6);

    auto parquet_batch_reader =
        PrepareParquetFileBatchReader(file_path_, arrow_schema, /*predicate=*/nullptr, bitmap,
                                      /*batch_size=*/12, /*enable_page_level_filter=*/true);

    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<arrow::ChunkedArray> result_array,
        paimon::test::ReadResultCollector::CollectResult(std::move(parquet_batch_reader)));

    auto expected_array = arrow::ChunkedArray(src_array->Slice(3, 3));
    ASSERT_TRUE(result_array->Equals(expected_array)) << result_array->ToString();
}

TEST_F(ParquetFileBatchReaderTest, TestBitmapRefinesPartiallySelectedRowGroups) {
    auto rows = MakeSequentialIntData(12);
    auto schema = arrow::schema(rows->type()->fields());
    WriteArray(file_path_, rows, schema, /*write_batch_size=*/1, /*enable_dictionary=*/false,
               /*max_row_group_length=*/4, /*max_page_size=*/1);
    for (const std::string strategy : {"trim", "coalesce"}) {
        SCOPED_TRACE(strategy);
        ASSERT_OK_AND_ASSIGN(auto input, fs_->Open(file_path_));
        ASSERT_OK_AND_ASSIGN(int64_t length, input->Length());
        auto stream = std::make_unique<ArrowInputStreamAdapter>(std::move(input), length, pool_);
        auto bytes = stream->StorageReadBytes();
        auto reader = PrepareParquetFileBatchReader(
            std::move(stream),
            {{PARQUET_READ_ENABLE_PAGE_INDEX_FILTER, "true"},
             {PARQUET_READ_BITMAP_ROW_RANGE_REFINING_STRATEGY, strategy}},
            schema, /*predicate=*/nullptr, /*selection_bitmap=*/std::nullopt, /*batch_size=*/12);

        RoaringBitmap32 selection;
        selection.AddRange(0, 8);
        auto footer_bytes = bytes->load();
        ArrowSchema c_schema;
        ASSERT_TRUE(arrow::ExportSchema(*schema, &c_schema).ok());
        ASSERT_OK(reader->SetReadSchema(&c_schema, /*predicate=*/nullptr, selection));
        ASSERT_EQ(footer_bytes, bytes->load());

        // Leave only row 6 in the second group. Trimming now needs its offset index.
        selection.RemoveRange(4, 8);
        selection.Add(6);
        ASSERT_TRUE(arrow::ExportSchema(*schema, &c_schema).ok());
        ASSERT_OK(reader->SetReadSchema(&c_schema, /*predicate=*/nullptr, selection));
        if (strategy == "trim") {
            ASSERT_GT(bytes->load(), footer_bytes);
        }
        ASSERT_OK_AND_ASSIGN(auto result,
                             paimon::test::ReadResultCollector::CollectResult(std::move(reader)));
        auto expected =
            arrow::ChunkedArray::Make({rows->Slice(0, 4), rows->Slice(6, 1)}).ValueOrDie();
        ASSERT_TRUE(result->Equals(expected)) << result->ToString();
    }
}

TEST_F(ParquetFileBatchReaderTest, TestBitmapTrimWithoutPageIndexFallsBackToRowGroup) {
    auto src_array = MakeSequentialIntData(8);
    auto arrow_schema = arrow::schema(src_array->type()->fields());
    WriteArray(file_path_, src_array, arrow_schema, /*write_batch_size=*/1,
               /*enable_dictionary=*/false, /*max_row_group_length=*/4, /*max_page_size=*/1,
               /*enable_page_index=*/false);
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<InputStream> input, fs_->Open(file_path_));
    ASSERT_OK_AND_ASSIGN(int64_t file_length, input->Length());
    auto stream = std::make_unique<ArrowInputStreamAdapter>(std::move(input), file_length, pool_);
    std::map<std::string, std::string> options = {
        {PARQUET_READ_ENABLE_PAGE_INDEX_FILTER, "true"},
        {PARQUET_READ_BITMAP_ROW_RANGE_REFINING_STRATEGY, "trim"}};
    auto reader = PrepareParquetFileBatchReader(std::move(stream), options, arrow_schema,
                                                /*predicate=*/nullptr, RoaringBitmap32::From({1}),
                                                /*batch_size=*/8);
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::ChunkedArray> result,
                         paimon::test::ReadResultCollector::CollectResult(std::move(reader)));
    ASSERT_TRUE(result);
    // Without offset indexes, trim must retain the entire candidate row group.
    ASSERT_TRUE(result->Equals(arrow::ChunkedArray(src_array->Slice(0, 4)))) << result->ToString();
}

TEST_F(ParquetFileBatchReaderTest, TestPredicateAndBitmapPageRangesDoNotOverlap) {
    auto src_array = MakeSequentialIntData(4);
    auto arrow_schema = arrow::schema(src_array->type()->fields());
    WriteArray(file_path_, src_array, arrow_schema, /*write_batch_size=*/1,
               /*enable_dictionary=*/false, /*max_row_group_length=*/4, /*max_page_size=*/1);
    auto predicate =
        PredicateBuilder::Equal(/*field_index=*/0, /*field_name=*/"f0", FieldType::INT, Literal(3));
    auto reader = PrepareParquetFileBatchReader(file_path_, arrow_schema, predicate,
                                                RoaringBitmap32::From({0}), /*batch_size=*/4,
                                                /*enable_page_level_filter=*/true);
    // Both filters retain the row group, but their page ranges have no intersection.
    ASSERT_OK_AND_ASSIGN(BatchReader::ReadBatch batch, reader->NextBatch());
    ASSERT_TRUE(BatchReader::IsEofBatch(batch));
}

TEST_F(ParquetFileBatchReaderTest, TestBitmapPruningPrecedesPredicatePushDown) {
    class CountingPredicate : public LeafPredicate {
     public:
        CountingPredicate()
            : LeafPredicate(Equal::Instance(), 0, "f0", FieldType::INT, {Literal(4)}) {}

        const Function& GetFunction() const override {
            ++function_calls;
            return LeafPredicate::GetFunction();
        }

        mutable int32_t function_calls = 0;
    };

    auto src_array = MakeSequentialIntData(12);
    auto arrow_schema = arrow::schema(src_array->type()->fields());
    // Four row groups of three rows each, with one row per page.
    WriteArray(file_path_, src_array, arrow_schema, /*write_batch_size=*/1,
               /*enable_dictionary=*/false, /*max_row_group_length=*/3, /*max_page_size=*/1);

    for (bool enable_page_filter : {false, true}) {
        for (const std::string strategy : {"trim", "coalesce"}) {
            SCOPED_TRACE(fmt::format("page_filter={}, strategy={}", enable_page_filter, strategy));
            std::map<std::string, std::string> options = {
                {PARQUET_READ_ENABLE_PAGE_INDEX_FILTER, enable_page_filter ? "true" : "false"},
                {PARQUET_READ_BITMAP_ROW_RANGE_REFINING_STRATEGY, strategy}};
            ASSERT_OK_AND_ASSIGN(auto input, fs_->Open(file_path_));
            ASSERT_OK_AND_ASSIGN(auto file_status, fs_->GetFileStatus(file_path_));
            auto input_stream = std::make_unique<ArrowInputStreamAdapter>(
                std::move(input), file_status.GetLen(), pool_);
            auto reader = PrepareParquetFileBatchReader(
                std::move(input_stream), options, arrow_schema, /*predicate=*/nullptr,
                /*selection_bitmap=*/std::nullopt, /*batch_size=*/2);
            auto predicate = std::make_shared<CountingPredicate>();
            auto check_selection = [&](const std::optional<RoaringBitmap32>& bitmap,
                                       const std::vector<int32_t>& expected_rows) {
                predicate->function_calls = 0;
                ArrowSchema c_schema;
                ASSERT_TRUE(arrow::ExportSchema(*arrow_schema, &c_schema).ok());
                ASSERT_OK(reader->SetReadSchema(&c_schema, predicate, bitmap));
                if (expected_rows.empty()) {
                    ASSERT_EQ(0, predicate->function_calls);
                } else {
                    ASSERT_GT(predicate->function_calls, 0);
                }
                auto metrics = reader->GetReaderMetrics();
                ASSERT_OK_AND_ASSIGN(auto total_row_groups,
                                     metrics->GetCounter(ParquetMetrics::READ_ROW_GROUPS_TOTAL));
                ASSERT_OK_AND_ASSIGN(
                    auto filtered_row_groups,
                    metrics->GetCounter(ParquetMetrics::READ_ROW_GROUPS_AFTER_FILTER));
                ASSERT_EQ(4, total_row_groups);
                ASSERT_EQ(expected_rows.empty() ? 0 : 1, filtered_row_groups);

                size_t row_index = 0;
                while (true) {
                    ASSERT_OK_AND_ASSIGN(
                        auto batch,
                        paimon::test::ReadResultCollector::CollectResultOneBatch(reader.get()));
                    if (!batch) {
                        break;
                    }
                    ASSERT_EQ(1, batch->num_chunks());
                    const auto& chunk = batch->chunk(0);
                    for (int64_t i = 0; i < chunk->length(); ++i) {
                        ASSERT_LT(row_index, expected_rows.size());
                        int32_t file_row = expected_rows[row_index++];
                        ASSERT_TRUE(chunk->Slice(i, 1)->Equals(src_array->Slice(file_row, 1)));
                        ASSERT_OK_AND_ASSIGN(auto row_id, reader->GetPreviousBatchFileRowId(i));
                        ASSERT_EQ(file_row, row_id);
                    }
                }
                ASSERT_EQ(expected_rows.size(), row_index);
            };

            std::vector<int32_t> expected_rows =
                enable_page_filter ? std::vector<int32_t>{4} : std::vector<int32_t>{3, 4, 5};
            ASSERT_NO_FATAL_FAILURE(check_selection(std::nullopt, expected_rows));
            // Bitmap keeps groups 0, 1 and 3; the predicate keeps only group 1.
            ASSERT_NO_FATAL_FAILURE(
                check_selection(RoaringBitmap32::From({1, 4, 10}), expected_rows));
            // A nonempty bitmap with no rows in this file must skip all predicate work.
            ASSERT_NO_FATAL_FAILURE(check_selection(RoaringBitmap32::From({12}), {}));
            ASSERT_NO_FATAL_FAILURE(check_selection(std::nullopt, expected_rows));
        }
    }
}

TEST_F(ParquetFileBatchReaderTest, TestPredicateAndBitmapRowGroupPushDown) {
    arrow::FieldVector fields = {arrow::field("f0", arrow::int32())};
    auto arrow_type = arrow::struct_(fields);
    arrow::StructBuilder struct_builder(arrow_type, arrow::default_memory_pool(),
                                        {std::make_shared<arrow::Int32Builder>()});
    auto int_builder = checked_cast<arrow::Int32Builder*>(struct_builder.field_builder(0));
    int32_t length = 1024;
    for (int32_t i = 0; i < length; ++i) {
        ASSERT_TRUE(struct_builder.Append().ok());
        ASSERT_TRUE(int_builder->Append(i).ok());
    }
    // data file:
    // rowGroup0: [0, 256)
    // rowGroup1: [256, 512)
    // rowGroup2: [512, 768)
    // rowGroup3: [768, 1024)
    std::shared_ptr<arrow::Array> src_array;
    ASSERT_TRUE(struct_builder.Finish(&src_array).ok());
    auto src_schema = arrow::schema(fields);
    auto arrow_schema = arrow::schema(fields);
    WriteArray(file_path_, src_array, arrow_schema, /*write_batch_size=*/1024,
               /*enable_dictionary=*/true,
               /*max_row_group_length=*/256);
    {
        // simple case
        std::optional<RoaringBitmap32> bitmap = RoaringBitmap32::From({100, 400, 600});
        ASSERT_OK_AND_ASSIGN(
            auto predicate,
            PredicateBuilder::Or(
                {PredicateBuilder::LessThan(/*field_index=*/0, /*field_name=*/"f0", FieldType::INT,
                                            Literal(255)),
                 PredicateBuilder::GreaterThan(/*field_index=*/0, /*field_name=*/"f0",
                                               FieldType::INT, Literal(600))}));
        auto parquet_batch_reader = PrepareParquetFileBatchReader(
            file_path_, arrow_schema, predicate, bitmap, /*batch_size=*/length);
        ASSERT_OK_AND_ASSIGN(
            std::shared_ptr<arrow::ChunkedArray> result_array,
            paimon::test::ReadResultCollector::CollectResult(std::move(parquet_batch_reader)));

        auto expected_array =
            arrow::ChunkedArray::Make({src_array->Slice(0, 256), src_array->Slice(512, 256)})
                .ValueOrDie();
        ASSERT_TRUE(result_array->Equals(expected_array)) << result_array->ToString();
    }
    {
        // test all data has been filtered out with predicate and bitmap pushdown
        std::optional<RoaringBitmap32> bitmap = RoaringBitmap32::From({100, 400, 600});
        auto predicate = PredicateBuilder::GreaterThan(/*field_index=*/0, /*field_name=*/"f0",
                                                       FieldType::INT, Literal(800));
        auto parquet_batch_reader = PrepareParquetFileBatchReader(
            file_path_, arrow_schema, predicate, bitmap, /*batch_size=*/length);
        ASSERT_OK_AND_ASSIGN(
            std::shared_ptr<arrow::ChunkedArray> result_array,
            paimon::test::ReadResultCollector::CollectResult(std::move(parquet_batch_reader)));
        ASSERT_FALSE(result_array);
    }
}
TEST_F(ParquetFileBatchReaderTest, TestPredicateAndBitmapPagePushDown) {
    arrow::FieldVector fields = {arrow::field("f0", arrow::int32())};
    auto arrow_type = arrow::struct_(fields);
    arrow::StructBuilder struct_builder(arrow_type, arrow::default_memory_pool(),
                                        {std::make_shared<arrow::Int32Builder>()});
    auto int_builder = checked_cast<arrow::Int32Builder*>(struct_builder.field_builder(0));
    int32_t length = 1024;
    for (int32_t i = 0; i < length; ++i) {
        ASSERT_TRUE(struct_builder.Append().ok());
        ASSERT_TRUE(int_builder->Append(i).ok());
    }
    // data file:
    // rowGroup0: [0, 256)
    // rowGroup1: [256, 512)
    // rowGroup2: [512, 768)
    // rowGroup3: [768, 1024)
    std::shared_ptr<arrow::Array> src_array;
    ASSERT_TRUE(struct_builder.Finish(&src_array).ok());
    auto src_schema = arrow::schema(fields);
    auto arrow_schema = arrow::schema(fields);
    WriteArray(file_path_, src_array, arrow_schema, /*write_batch_size=*/1024,
               /*enable_dictionary=*/true,
               /*max_row_group_length=*/256);
    {
        // simple case
        std::optional<RoaringBitmap32> bitmap = RoaringBitmap32::From({100, 400, 600});
        ASSERT_OK_AND_ASSIGN(
            auto predicate,
            PredicateBuilder::Or(
                {PredicateBuilder::LessThan(/*field_index=*/0, /*field_name=*/"f0", FieldType::INT,
                                            Literal(255)),
                 PredicateBuilder::GreaterThan(/*field_index=*/0, /*field_name=*/"f0",
                                               FieldType::INT, Literal(600))}));
        auto parquet_batch_reader =
            PrepareParquetFileBatchReader(file_path_, arrow_schema, predicate, bitmap,
                                          /*batch_size=*/length, /*enable_page_level_filter=*/true);
        ASSERT_OK_AND_ASSIGN(
            std::shared_ptr<arrow::ChunkedArray> result_array,
            paimon::test::ReadResultCollector::CollectResult(std::move(parquet_batch_reader)));

        auto expected_array =
            arrow::ChunkedArray::Make({src_array->Slice(100, 1), src_array->Slice(600, 1)})
                .ValueOrDie();
        ASSERT_TRUE(result_array->Equals(expected_array)) << result_array->ToString();
    }
    {
        // test all data has been filtered out with predicate and bitmap pushdown
        std::optional<RoaringBitmap32> bitmap = RoaringBitmap32::From({100, 400, 600});
        auto predicate = PredicateBuilder::GreaterThan(/*field_index=*/0, /*field_name=*/"f0",
                                                       FieldType::INT, Literal(800));
        auto parquet_batch_reader =
            PrepareParquetFileBatchReader(file_path_, arrow_schema, predicate, bitmap,
                                          /*batch_size=*/length, /*enable_page_level_filter=*/true);
        ASSERT_OK_AND_ASSIGN(
            std::shared_ptr<arrow::ChunkedArray> result_array,
            paimon::test::ReadResultCollector::CollectResult(std::move(parquet_batch_reader)));
        ASSERT_FALSE(result_array);
    }
}

TEST_F(ParquetFileBatchReaderTest, TestReadNoField) {
    // if only read partition fields, format reader will set empty read schema
    std::string file_name = paimon::test::GetDataDir() +
                            "parquet/parquet_append_table.db/parquet_append_table/bucket-0/"
                            "data-9ea62f34-1dca-49c1-bf7a-d37303d8fb76-0.parquet";
    // read no field
    auto read_schema = arrow::schema(arrow::FieldVector());
    auto parquet_batch_reader =
        PrepareParquetFileBatchReader(file_name, read_schema, /*predicate=*/nullptr,
                                      /*selection_bitmap=*/std::nullopt, /*batch_size=*/2);
    // read 2 rows
    ASSERT_NOK(parquet_batch_reader->GetPreviousBatchFileRowId(0));
    ASSERT_OK_AND_ASSIGN(auto batch1, parquet_batch_reader->NextBatch());
    ASSERT_EQ(parquet_batch_reader->GetPreviousBatchFileRowId(0).value(), 0);
    //  read 2 rows
    ASSERT_OK_AND_ASSIGN(auto batch2, parquet_batch_reader->NextBatch());
    ASSERT_EQ(parquet_batch_reader->GetPreviousBatchFileRowId(0).value(), 2);
    // read 2 rows
    ASSERT_OK_AND_ASSIGN(auto batch3, parquet_batch_reader->NextBatch());
    ASSERT_EQ(parquet_batch_reader->GetPreviousBatchFileRowId(0).value(), 4);
    // read rows with eof
    ASSERT_OK_AND_ASSIGN(auto batch4, parquet_batch_reader->NextBatch());
    ASSERT_TRUE(BatchReader::IsEofBatch(batch4));
    ASSERT_NOK(parquet_batch_reader->GetPreviousBatchFileRowId(0));
    parquet_batch_reader->Close();
    parquet_batch_reader.reset();

    arrow::FieldVector fields;
    auto arrow_type = arrow::struct_(fields);
    auto expected_array = std::dynamic_pointer_cast<arrow::StructArray>(
        arrow::ipc::internal::json::ArrayFromJSON(arrow_type, R"([
[],
[]
    ])")
            .ValueOrDie());

    auto check_batch = [](BatchReader::ReadBatch&& result_batch,
                          const std::shared_ptr<arrow::Array>& expected_array) {
        auto& [c_array, c_schema] = result_batch;
        auto result_array = arrow::ImportArray(c_array.get(), c_schema.get()).ValueOr(nullptr);
        ASSERT_TRUE(result_array);
        ASSERT_TRUE(result_array->Equals(expected_array));
    };

    check_batch(std::move(batch1), expected_array);
    check_batch(std::move(batch2), expected_array);
    check_batch(std::move(batch3), expected_array);
}

TEST_P(ParquetFileBatchReaderTest, TestTimestampType) {
    auto enable_tz = GetParam();
    std::string timezone_str = enable_tz ? "Asia/Tokyo" : DateTimeUtils::GetLocalTimezoneName();
    paimon::test::TimezoneGuard tz_guard(timezone_str);

    arrow::FieldVector fields = {
        arrow::field("ts_sec", arrow::timestamp(arrow::TimeUnit::SECOND)),
        arrow::field("ts_milli", arrow::timestamp(arrow::TimeUnit::MILLI)),
        arrow::field("ts_micro", arrow::timestamp(arrow::TimeUnit::MICRO)),
        arrow::field("ts_nano", arrow::timestamp(arrow::TimeUnit::NANO)),
        arrow::field("ts_tz_sec", arrow::timestamp(arrow::TimeUnit::SECOND, timezone_str)),
        arrow::field("ts_tz_milli", arrow::timestamp(arrow::TimeUnit::MILLI, timezone_str)),
        arrow::field("ts_tz_micro", arrow::timestamp(arrow::TimeUnit::MICRO, timezone_str)),
        arrow::field("ts_tz_nano", arrow::timestamp(arrow::TimeUnit::NANO, timezone_str)),
    };

    auto array = std::dynamic_pointer_cast<arrow::StructArray>(
        arrow::ipc::internal::json::ArrayFromJSON(arrow::struct_(fields), R"([
["1970-01-01 00:00:01", "1970-01-01 00:00:00.001", "1970-01-01 00:00:00.000001", "1970-01-01 00:00:00.000000001", "1970-01-01 00:00:02", "1970-01-01 00:00:00.002", "1970-01-01 00:00:00.000002", "1970-01-01 00:00:00.000000002"],
["1970-01-01 00:00:03", "1970-01-01 00:00:00.003", null, "1970-01-01 00:00:00.000000003", "1970-01-01 00:00:04", "1970-01-01 00:00:00.004", "1970-01-01 00:00:00.000004", "1970-01-01 00:00:00.000000004"],
["1970-01-01 00:00:05", "1970-01-01 00:00:00.005", null, null, "1970-01-01 00:00:06", null, "1970-01-01 00:00:00.000006", null]
    ])")
            .ValueOrDie());
    std::shared_ptr<arrow::ChunkedArray> expected_array =
        std::make_shared<arrow::ChunkedArray>(array);

    {
        // read data generated by Java Paimon
        std::string file_name = paimon::test::GetDataDir() +
                                "/parquet/append_with_multiple_ts_precision_and_timezone.db/"
                                "append_with_multiple_ts_precision_and_timezone/bucket-0/"
                                "data-9b8abdde-df4d-4655-bb4c-ffda164ef9d4-0.parquet";
        auto parquet_batch_reader = PrepareParquetFileBatchReader(
            file_name, std::make_shared<arrow::Schema>(fields),
            /*predicate=*/nullptr, /*selection_bitmap=*/std::nullopt, batch_size_);
        ASSERT_OK_AND_ASSIGN(
            std::shared_ptr<arrow::ChunkedArray> result_array,
            paimon::test::ReadResultCollector::CollectResult(std::move(parquet_batch_reader)));
        ASSERT_TRUE(result_array->Equals(*expected_array)) << result_array->ToString();
    }
    {
        // read data generated by C++ Paimon
        auto arrow_schema = std::make_shared<arrow::Schema>(fields);
        WriteArray(file_path_, array, arrow_schema,
                   /*write_batch_size=*/1, /*enable_dictionary=*/true,
                   /*max_row_group_length=*/1);
        auto parquet_batch_reader =
            PrepareParquetFileBatchReader(file_path_, arrow_schema, /*predicate=*/nullptr,
                                          /*selection_bitmap=*/std::nullopt, /*batch_size=*/2);

        // check file schema
        ASSERT_OK_AND_ASSIGN(auto c_file_schema, parquet_batch_reader->GetFileSchema());
        auto result_file_schema = arrow::ImportSchema(c_file_schema.get()).ValueOr(nullptr);
        ASSERT_TRUE(result_file_schema);

        arrow::FieldVector expected_fields = {
            arrow::field("ts_sec", arrow::timestamp(arrow::TimeUnit::MILLI)),
            arrow::field("ts_milli", arrow::timestamp(arrow::TimeUnit::MILLI)),
            arrow::field("ts_micro", arrow::timestamp(arrow::TimeUnit::MICRO)),
            arrow::field("ts_nano", arrow::timestamp(arrow::TimeUnit::NANO)),
            arrow::field("ts_tz_sec", arrow::timestamp(arrow::TimeUnit::MILLI, timezone_str)),
            arrow::field("ts_tz_milli", arrow::timestamp(arrow::TimeUnit::MILLI, timezone_str)),
            arrow::field("ts_tz_micro", arrow::timestamp(arrow::TimeUnit::MICRO, timezone_str)),
            arrow::field("ts_tz_nano", arrow::timestamp(arrow::TimeUnit::NANO)),
        };
        auto expected_file_schema = arrow::schema(expected_fields);
        ASSERT_TRUE(result_file_schema->Equals(expected_file_schema))
            << result_file_schema->ToString();

        // check array
        ASSERT_OK_AND_ASSIGN(
            std::shared_ptr<arrow::ChunkedArray> result_array,
            paimon::test::ReadResultCollector::CollectResult(std::move(parquet_batch_reader)));
        ASSERT_TRUE(result_array->Equals(expected_array)) << result_array->ToString();
    }
}

INSTANTIATE_TEST_SUITE_P(TestParam, ParquetFileBatchReaderTest, ::testing::Values(false, true));

TEST_F(ParquetFileBatchReaderTest, TestAddMetadataPerFieldMetadata) {
    // Write a simple parquet file, call AddMetadata to inject per-field metadata
    // before Finish, then read back and verify the file schema carries the metadata.
    auto write_schema = arrow::schema({
        arrow::field("id", arrow::int32()),
        arrow::field("name", arrow::utf8()),
        arrow::field("score", arrow::float64()),
    });

    std::string file_path = PathUtil::JoinPath(dir_->Str(), "update_schema_test.parquet");
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<OutputStream> out,
                         fs_->Create(file_path, /*overwrite=*/true));

    ::parquet::WriterProperties::Builder builder;
    builder.write_batch_size(10);
    auto writer_properties = builder.build();
    ASSERT_OK_AND_ASSIGN(auto format_writer,
                         ParquetFormatWriter::Create(out, write_schema, writer_properties,
                                                     DEFAULT_PARQUET_WRITER_MAX_MEMORY_USE, pool_));

    // Write one batch of data.
    auto data = arrow::ipc::internal::json::ArrayFromJSON(
                    arrow::struct_(write_schema->fields()),
                    R"([[1, "alice", 95.5], [2, "bob", 88.0], [3, "charlie", 72.3]])")
                    .ValueOrDie();
    ArrowArray c_array;
    ASSERT_TRUE(arrow::ExportArray(*data, &c_array).ok());
    ASSERT_OK(format_writer->AddBatch(&c_array));
    ASSERT_OK(format_writer->Flush());

    // Build an updated schema with per-field metadata on "name" and "score".
    auto name_meta = std::make_shared<arrow::KeyValueMetadata>();
    name_meta->Append("shredding.field_mapping", "0:alice,1:bob,2:charlie");
    name_meta->Append("shredding.num_columns", "3");
    auto score_meta = std::make_shared<arrow::KeyValueMetadata>();
    score_meta->Append("custom.unit", "percent");

    auto updated_schema = arrow::schema({
        write_schema->field(0),                            // id — no metadata
        write_schema->field(1)->WithMetadata(name_meta),   // name — shredding metadata
        write_schema->field(2)->WithMetadata(score_meta),  // score — custom metadata
    });

    // AddMetadata must be called before Finish.
    ASSERT_OK(format_writer->AddMetadata(
        {{ArrowUtils::kArrowSchemaMetadataKey, SerializeSchemaToString(updated_schema)}}));
    ASSERT_OK(format_writer->Finish());
    ASSERT_OK(out->Flush());
    ASSERT_OK(out->Close());

    // Read back: GetFileSchema should reflect the updated per-field metadata.
    auto parquet_batch_reader =
        PrepareParquetFileBatchReader(file_path, write_schema, /*predicate=*/nullptr,
                                      /*selection_bitmap=*/std::nullopt, batch_size_);

    ASSERT_OK_AND_ASSIGN(auto c_file_schema, parquet_batch_reader->GetFileSchema());
    auto file_schema = arrow::ImportSchema(c_file_schema.get()).ValueOrDie();

    // Field 0 "id": no metadata.
    ASSERT_EQ("id", file_schema->field(0)->name());

    // Field 1 "name": should have the shredding metadata we set.
    ASSERT_EQ("name", file_schema->field(1)->name());
    auto read_name_meta = file_schema->field(1)->metadata();
    ASSERT_NE(nullptr, read_name_meta);
    auto field_mapping_val = read_name_meta->Get("shredding.field_mapping").ValueOrDie();
    ASSERT_EQ("0:alice,1:bob,2:charlie", field_mapping_val);
    auto num_columns_val = read_name_meta->Get("shredding.num_columns").ValueOrDie();
    ASSERT_EQ("3", num_columns_val);

    // Field 2 "score": should have the custom metadata.
    ASSERT_EQ("score", file_schema->field(2)->name());
    auto read_score_meta = file_schema->field(2)->metadata();
    ASSERT_NE(nullptr, read_score_meta);
    auto unit_val = read_score_meta->Get("custom.unit").ValueOrDie();
    ASSERT_EQ("percent", unit_val);

    // Also verify data integrity — read it back and compare content.
    ASSERT_OK_AND_ASSIGN(auto result_array, paimon::test::ReadResultCollector::CollectResult(
                                                std::move(parquet_batch_reader)));
    ASSERT_EQ(result_array->num_chunks(), 1);
    ASSERT_TRUE(data->Equals(*result_array->chunk(0))) << result_array->ToString();
}

TEST_F(ParquetFileBatchReaderTest, TestRowMappingSimple) {
    arrow::FieldVector fields = {arrow::field("f0", arrow::int32())};
    auto src_array = MakeSequentialIntData(12);
    // data in file rowGroup0:[0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11]
    // one row per page
    auto arrow_schema = arrow::schema(fields);
    WriteArray(file_path_, src_array, arrow_schema, /*write_batch_size=*/1,
               /*enable_dictionary=*/true, /*max_row_group_length=*/12, /*max_page_size=*/1);

    // 1<=f0<=3 || 5<=f0<=6
    ASSERT_OK_AND_ASSIGN(
        auto predicate,
        PredicateBuilder::Or({PredicateBuilder::Between(/*field_index=*/0, /*field_name=*/"f0",
                                                        FieldType::INT, Literal(1), Literal(3)),
                              PredicateBuilder::Between(/*field_index=*/0, /*field_name=*/"f0",
                                                        FieldType::INT, Literal(5), Literal(6))}));

    auto parquet_batch_reader = PrepareParquetFileBatchReader(
        file_path_, arrow_schema, /*predicate=*/predicate, std::nullopt, /*batch_size=*/2,
        /*enable_page_level_filter=*/true);

    ASSERT_NOK(parquet_batch_reader->GetPreviousBatchFileRowId(0));
    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<arrow::ChunkedArray> batch1,
        paimon::test::ReadResultCollector::CollectResultOneBatch(parquet_batch_reader.get()));
    auto expected_batch1 = src_array->Slice(1, 2);
    ASSERT_TRUE(batch1->chunk(0)->Equals(expected_batch1)) << batch1->ToString();
    ASSERT_EQ(parquet_batch_reader->GetPreviousBatchFileRowId(0).value(), 1);
    ASSERT_EQ(parquet_batch_reader->GetPreviousBatchFileRowId(1).value(), 2);
    // out of bound return invalid
    ASSERT_NOK(parquet_batch_reader->GetPreviousBatchFileRowId(2));

    // Not adjacent pages
    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<arrow::ChunkedArray> batch2,
        paimon::test::ReadResultCollector::CollectResultOneBatch(parquet_batch_reader.get()));
    auto expected_batch2 = std::dynamic_pointer_cast<arrow::StructArray>(
        arrow::ipc::internal::json::ArrayFromJSON(arrow::struct_(fields), R"([
[3],
[5]
    ])")
            .ValueOrDie());
    ASSERT_TRUE(batch2->chunk(0)->Equals(expected_batch2)) << batch2->ToString();
    ASSERT_EQ(parquet_batch_reader->GetPreviousBatchFileRowId(0).value(), 3);
    ASSERT_EQ(parquet_batch_reader->GetPreviousBatchFileRowId(1).value(), 5);

    // Only one record read
    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<arrow::ChunkedArray> batch3,
        paimon::test::ReadResultCollector::CollectResultOneBatch(parquet_batch_reader.get()));
    auto expected_batch3 = src_array->Slice(6, 1);
    ASSERT_TRUE(batch3->chunk(0)->Equals(expected_batch3)) << batch3->ToString();
    ASSERT_EQ(parquet_batch_reader->GetPreviousBatchFileRowId(0).value(), 6);
    ASSERT_NOK(parquet_batch_reader->GetPreviousBatchFileRowId(1));

    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<arrow::ChunkedArray> eof_batch,
        paimon::test::ReadResultCollector::CollectResultOneBatch(parquet_batch_reader.get()));
    ASSERT_EQ(nullptr, eof_batch);
    // previous batch is eof, return invalid.
    ASSERT_NOK(parquet_batch_reader->GetPreviousBatchFileRowId(0));
}

TEST_F(ParquetFileBatchReaderTest, TestRowMappingFullyAndPartially) {
    arrow::FieldVector fields = {arrow::field("f0", arrow::int32())};
    auto src_array = MakeSequentialIntData(12);
    // data in file RowGroup0:[0, 1, 2] | RowGroup1:[3, 4, 5] | RowGroup2:[6, 7, 8] | RowGroup3:[9,
    // 10, 11] one row per page
    auto arrow_schema = arrow::schema(fields);
    WriteArray(file_path_, src_array, arrow_schema, /*write_batch_size=*/1,
               /*enable_dictionary=*/true, /*max_row_group_length=*/3, /*max_page_size=*/1);

    // 3<=f0<=5 || f0==6 || f0==8
    // RowGroup 1 is fully matched, RowGroup 2 is partially matched, RowGroup 0 and RowGroup 3 are
    // not matched.
    ASSERT_OK_AND_ASSIGN(
        auto predicate,
        PredicateBuilder::Or({PredicateBuilder::Between(/*field_index=*/0, /*field_name=*/"f0",
                                                        FieldType::INT, Literal(3), Literal(5)),
                              PredicateBuilder::Equal(/*field_index=*/0, /*field_name=*/"f0",
                                                      FieldType::INT, Literal(6)),
                              PredicateBuilder::Equal(/*field_index=*/0, /*field_name=*/"f0",
                                                      FieldType::INT, Literal(8))}));

    auto parquet_batch_reader = PrepareParquetFileBatchReader(
        file_path_, arrow_schema, /*predicate=*/predicate, std::nullopt, /*batch_size=*/3,
        /*enable_page_level_filter=*/true);

    ASSERT_NOK(parquet_batch_reader->GetPreviousBatchFileRowId(0));
    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<arrow::ChunkedArray> batch1,
        paimon::test::ReadResultCollector::CollectResultOneBatch(parquet_batch_reader.get()));
    ASSERT_EQ(parquet_batch_reader->GetPreviousBatchFileRowId(0).value(), 3);
    ASSERT_EQ(parquet_batch_reader->GetPreviousBatchFileRowId(2).value(), 5);

    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<arrow::ChunkedArray> batch2,
        paimon::test::ReadResultCollector::CollectResultOneBatch(parquet_batch_reader.get()));
    ASSERT_EQ(parquet_batch_reader->GetPreviousBatchFileRowId(0).value(), 6);
    ASSERT_EQ(parquet_batch_reader->GetPreviousBatchFileRowId(1).value(), 8);
}

TEST_F(ParquetFileBatchReaderTest, TestRowMappingSetReadSchemaTwice) {
    arrow::FieldVector fields = {arrow::field("f0", arrow::int32())};
    auto src_array = MakeSequentialIntData(12);
    // data in file RowGroup0:[0, 1, 2] | RowGroup1:[3, 4, 5] | RowGroup2:[6, 7, 8] | RowGroup3:[9,
    // 10, 11] one row per page
    auto arrow_schema = arrow::schema(fields);
    WriteArray(file_path_, src_array, arrow_schema, /*write_batch_size=*/1,
               /*enable_dictionary=*/true, /*max_row_group_length=*/3, /*max_page_size=*/1);

    // 1<=f0<=3 || 6<=f0<=7
    ASSERT_OK_AND_ASSIGN(
        auto predicate,
        PredicateBuilder::Or({PredicateBuilder::Between(/*field_index=*/0, /*field_name=*/"f0",
                                                        FieldType::INT, Literal(1), Literal(3)),
                              PredicateBuilder::Between(/*field_index=*/0, /*field_name=*/"f0",
                                                        FieldType::INT, Literal(6), Literal(7))}));

    auto parquet_batch_reader = PrepareParquetFileBatchReader(
        file_path_, arrow_schema, /*predicate=*/predicate, std::nullopt, /*batch_size=*/3,
        /*enable_page_level_filter=*/true);

    ASSERT_NOK(parquet_batch_reader->GetPreviousBatchFileRowId(0));
    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<arrow::ChunkedArray> batch1,
        paimon::test::ReadResultCollector::CollectResultOneBatch(parquet_batch_reader.get()));
    ASSERT_EQ(parquet_batch_reader->GetPreviousBatchFileRowId(0).value(), 1);
    ASSERT_EQ(parquet_batch_reader->GetPreviousBatchFileRowId(1).value(), 2);

    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<arrow::ChunkedArray> batch2,
        paimon::test::ReadResultCollector::CollectResultOneBatch(parquet_batch_reader.get()));
    ASSERT_EQ(parquet_batch_reader->GetPreviousBatchFileRowId(0).value(), 3);
    ASSERT_NOK(parquet_batch_reader->GetPreviousBatchFileRowId(1));

    ASSERT_OK_AND_ASSIGN(
        predicate,
        PredicateBuilder::Or({PredicateBuilder::Between(/*field_index=*/0, /*field_name=*/"f0",
                                                        FieldType::INT, Literal(3), Literal(5))}));

    std::unique_ptr<ArrowSchema> c_schema = std::make_unique<ArrowSchema>();
    ASSERT_TRUE(arrow::ExportSchema(*arrow_schema, c_schema.get()).ok());
    ASSERT_OK(
        parquet_batch_reader->SetReadSchema(c_schema.get(), /*predicate=*/predicate, std::nullopt));
    ASSERT_NOK(parquet_batch_reader->GetPreviousBatchFileRowId(0));
    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<arrow::ChunkedArray> batch3,
        paimon::test::ReadResultCollector::CollectResultOneBatch(parquet_batch_reader.get()));
    ASSERT_EQ(parquet_batch_reader->GetPreviousBatchFileRowId(0).value(), 3);
    ASSERT_EQ(parquet_batch_reader->GetPreviousBatchFileRowId(2).value(), 5);
}

// The shared prefetch cache is initialized from a single sub-reader's PreBufferRange(),
// so the returned byte ranges must cover the column chunks of all target row groups,
// including those excluded by read-range dispatch.
TEST_F(ParquetFileBatchReaderTest, TestPreBufferRangeCoversDispatchExcludedRowGroups) {
    arrow::FieldVector fields = {arrow::field("c0", arrow::int32()),
                                 arrow::field("c1", arrow::int32())};
    arrow::Int32Builder c0_builder;
    arrow::Int32Builder c1_builder;
    ASSERT_TRUE(c0_builder.Reserve(20).ok());
    ASSERT_TRUE(c1_builder.Reserve(20).ok());
    for (int32_t i = 0; i < 20; ++i) {
        c0_builder.UnsafeAppend(i);
        c1_builder.UnsafeAppend(i % 4);
    }
    auto c0_array = c0_builder.Finish().ValueOrDie();
    auto c1_array = c1_builder.Finish().ValueOrDie();
    auto src_array = arrow::StructArray::Make({c0_array, c1_array}, fields).ValueOrDie();
    auto arrow_schema = arrow::schema(fields);
    WriteArray(file_path_, src_array, arrow_schema, /*write_batch_size=*/10,
               /*enable_dictionary=*/true, /*max_row_group_length=*/10);

    auto parquet_batch_reader = PrepareParquetFileBatchReader(
        file_path_, arrow_schema, /*predicate=*/nullptr, std::nullopt, batch_size_);

    bool need_prefetch = false;
    ASSERT_OK_AND_ASSIGN(auto row_group_ranges,
                         parquet_batch_reader->GenReadRanges(&need_prefetch));
    ASSERT_EQ(2u, row_group_ranges.size());

    // Simulate prefetch dispatch: this sub-reader owns only the first row group.
    ASSERT_OK(parquet_batch_reader->SetReadRanges({row_group_ranges[0]}));

    ASSERT_OK_AND_ASSIGN(auto pre_buffer_ranges, parquet_batch_reader->PreBufferRange());

    // Expected: column chunk ranges of every row group, including the dispatch-excluded one.
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<InputStream> in, fs_->Open(file_path_));
    ASSERT_OK_AND_ASSIGN(int64_t file_length, in->Length());
    auto adapter = std::make_shared<ArrowInputStreamAdapter>(std::move(in), file_length, pool_);
    auto parquet_reader = ::parquet::ParquetFileReader::Open(adapter);
    ASSERT_TRUE(parquet_reader);
    auto file_metadata = parquet_reader->metadata();
    ASSERT_EQ(2, file_metadata->num_row_groups());

    std::vector<std::pair<uint64_t, uint64_t>> expected_ranges;
    for (int32_t rg = 0; rg < file_metadata->num_row_groups(); ++rg) {
        auto rg_metadata = file_metadata->RowGroup(rg);
        for (int32_t col = 0; col < rg_metadata->num_columns(); ++col) {
            auto col_chunk = rg_metadata->ColumnChunk(col);
            int64_t offset = col_chunk->data_page_offset();
            if (col_chunk->has_dictionary_page() && col_chunk->dictionary_page_offset() > 0 &&
                offset > col_chunk->dictionary_page_offset()) {
                offset = col_chunk->dictionary_page_offset();
            }
            expected_ranges.emplace_back(static_cast<uint64_t>(offset),
                                         static_cast<uint64_t>(col_chunk->total_compressed_size()));
        }
    }
    ASSERT_EQ(4u, expected_ranges.size());

    std::vector<std::pair<uint64_t, uint64_t>> actual_ranges = pre_buffer_ranges;
    std::sort(expected_ranges.begin(), expected_ranges.end());
    std::sort(actual_ranges.begin(), actual_ranges.end());
    ASSERT_EQ(expected_ranges, actual_ranges);
}

// A page-index partially-matched row group should contribute page-level byte ranges
// that are strictly smaller than its full column chunk.
TEST_F(ParquetFileBatchReaderTest, TestPreBufferRangeWithPageFilteredRowGroup) {
    arrow::FieldVector fields = {arrow::field("f0", arrow::int32())};
    auto src_array = MakeSequentialIntData(12);
    auto arrow_schema = arrow::schema(fields);
    // One row per page, three row groups of four rows each.
    WriteArray(file_path_, src_array, arrow_schema, /*write_batch_size=*/1,
               /*enable_dictionary=*/false, /*max_row_group_length=*/4, /*max_page_size=*/1);

    // Only rows 10 and 11 of RowGroup 2 match, making it partially matched; RowGroups 0
    // and 1 are excluded by the predicate entirely.
    std::shared_ptr<Predicate> predicate = PredicateBuilder::GreaterOrEqual(
        /*field_index=*/0, /*field_name=*/"f0", FieldType::INT, Literal(10));
    auto parquet_batch_reader = PrepareParquetFileBatchReader(file_path_, arrow_schema, predicate,
                                                              std::nullopt, batch_size_,
                                                              /*enable_page_level_filter=*/true);

    ASSERT_OK_AND_ASSIGN(auto pre_buffer_ranges, parquet_batch_reader->PreBufferRange());
    ASSERT_FALSE(pre_buffer_ranges.empty());

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<InputStream> in, fs_->Open(file_path_));
    ASSERT_OK_AND_ASSIGN(int64_t file_length, in->Length());
    auto adapter = std::make_shared<ArrowInputStreamAdapter>(std::move(in), file_length, pool_);
    auto parquet_reader = ::parquet::ParquetFileReader::Open(adapter);
    ASSERT_TRUE(parquet_reader);
    auto col_chunk = parquet_reader->metadata()->RowGroup(2)->ColumnChunk(0);
    auto chunk_offset = static_cast<uint64_t>(col_chunk->data_page_offset());
    uint64_t chunk_end = chunk_offset + static_cast<uint64_t>(col_chunk->total_compressed_size());

    uint64_t filtered_total = 0;
    for (const auto& range : pre_buffer_ranges) {
        ASSERT_GE(range.first, chunk_offset);
        ASSERT_LE(range.first + range.second, chunk_end);
        filtered_total += range.second;
    }
    ASSERT_LT(filtered_total, chunk_end - chunk_offset);
}

// End-to-end: PreBufferRange() feeds the shared ReadAheadCache through CacheInputStream,
// and data reads are served from the cache.
TEST_F(ParquetFileBatchReaderTest, TestPreBufferRangeFeedsReadAheadCache) {
    arrow::FieldVector fields = {arrow::field("f0", arrow::int32())};
    auto src_array = MakeSequentialIntData(20);
    auto arrow_schema = arrow::schema(fields);
    WriteArray(file_path_, src_array, arrow_schema, /*write_batch_size=*/10,
               /*enable_dictionary=*/true, /*max_row_group_length=*/10);

    // A pool of its own, so that a buffer outliving the pool it was allocated
    // from shows up instead of being covered by the global pool, which never
    // goes away. Declared first, so that it outlives the cache and the reader.
    std::shared_ptr<MemoryPool> pool(GetMemoryPool());

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<InputStream> cache_stream, fs_->Open(file_path_));
    // The file size is left unknown so the block cache stays off: this test is
    // about the pre-buffered ranges feeding the cache.
    auto cache =
        std::make_shared<ReadAheadCache>(cache_stream, CacheConfig(), /*file_size=*/0, pool);
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<InputStream> reader_stream, fs_->Open(file_path_));
    auto cache_input_stream = std::make_shared<CacheInputStream>(std::move(reader_stream), cache);

    std::map<std::string, std::string> options;
    ParquetReaderBuilder builder(options, batch_size_);
    builder.WithMemoryPool(pool);
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileBatchReader> base_reader,
                         builder.Build(cache_input_stream));
    auto parquet_batch_reader = dynamic_cast<ParquetFileBatchReader*>(base_reader.get());
    ASSERT_TRUE(parquet_batch_reader);
    std::unique_ptr<ArrowSchema> c_schema = std::make_unique<ArrowSchema>();
    ASSERT_TRUE(arrow::ExportSchema(*arrow_schema, c_schema.get()).ok());
    ASSERT_OK(
        parquet_batch_reader->SetReadSchema(c_schema.get(), /*predicate=*/nullptr, std::nullopt));

    ASSERT_OK_AND_ASSIGN(auto pre_buffer_ranges, parquet_batch_reader->PreBufferRange());
    ASSERT_FALSE(pre_buffer_ranges.empty());
    std::vector<ByteRange> byte_ranges;
    byte_ranges.reserve(pre_buffer_ranges.size());
    for (const auto& range : pre_buffer_ranges) {
        byte_ranges.emplace_back(range.first, range.second);
    }
    ASSERT_OK(cache->AddRanges(std::move(byte_ranges)));
    // Dispatch the prefetch immediately so every pre-buffered range is covered
    // before the reads below consume them.
    cache->Warmup();

    // Baseline before draining: the Build() phase may have issued reads that no
    // prefetch range can cover (e.g. footer parsing when no metadata cache is
    // configured). Only the data-consumption reads below must be miss-free.
    std::shared_ptr<Metrics> baseline_metrics = std::make_shared<MetricsImpl>();
    cache->CollectMetrics(&baseline_metrics);
    ASSERT_OK_AND_ASSIGN(uint64_t baseline_misses,
                         baseline_metrics->GetCounter(ReadAheadCacheMetrics::READ_MISSES));
    ASSERT_OK_AND_ASSIGN(uint64_t baseline_miss_bytes,
                         baseline_metrics->GetCounter(ReadAheadCacheMetrics::READ_MISS_BYTES));

    // Drain the file through the cache-backed stream.
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::ChunkedArray> result,
                         paimon::test::ReadResultCollector::CollectResult(std::move(base_reader)));
    ASSERT_EQ(20, result->length());

    // The cache metrics must show that the data reads were served by the cache:
    // at least one hit, and no additional miss falling back to the wrapped stream.
    std::shared_ptr<Metrics> cache_metrics = std::make_shared<MetricsImpl>();
    cache->CollectMetrics(&cache_metrics);
    ASSERT_OK_AND_ASSIGN(uint64_t hits,
                         cache_metrics->GetCounter(ReadAheadCacheMetrics::READ_HITS));
    ASSERT_GT(hits, 0u);
    ASSERT_OK_AND_ASSIGN(uint64_t hit_bytes,
                         cache_metrics->GetCounter(ReadAheadCacheMetrics::READ_HIT_BYTES));
    ASSERT_GT(hit_bytes, 0u);
    ASSERT_OK_AND_ASSIGN(uint64_t misses,
                         cache_metrics->GetCounter(ReadAheadCacheMetrics::READ_MISSES));
    ASSERT_EQ(misses, baseline_misses);
    ASSERT_OK_AND_ASSIGN(uint64_t miss_bytes,
                         cache_metrics->GetCounter(ReadAheadCacheMetrics::READ_MISS_BYTES));
    ASSERT_EQ(miss_bytes, baseline_miss_bytes);
}

struct DictionaryPassthroughResult {
    // First batch of a {f4: int32, f8: utf8} projection.
    std::shared_ptr<arrow::StructArray> batch;
    // Struct type the reader reports for the whole file, all 13 fields in file order.
    std::shared_ptr<arrow::DataType> file_type;
};

TEST_F(ParquetFileBatchReaderTest, TestDictionaryPassthrough) {
    // `std::nullopt` leaves the option out of the map entirely, which is what an ordinary read
    // does and what has to keep resolving to "off".
    auto read_projection = [&](std::optional<bool> enable_dictionary_passthrough,
                               bool enable_dictionary_on_write) {
        WriteArray(file_path_, struct_array_, schema_,
                   /*write_batch_size=*/struct_array_->length(), enable_dictionary_on_write,
                   /*max_row_group_length=*/struct_array_->length());

        EXPECT_OK_AND_ASSIGN(std::shared_ptr<InputStream> input_stream, fs_->Open(file_path_));
        auto length = fs_->GetFileStatus(file_path_).value().GetLen();
        auto in_stream =
            std::make_unique<ArrowInputStreamAdapter>(std::move(input_stream), length, pool_);
        std::map<std::string, std::string> options;
        if (enable_dictionary_passthrough.has_value()) {
            options[PARQUET_READ_ENABLE_DICTIONARY_PASSTHROUGH] =
                *enable_dictionary_passthrough ? "true" : "false";
        }
        auto read_schema =
            MakeReadSchema({arrow::field("f4", arrow::int32()), arrow::field("f8", arrow::utf8())});
        auto reader = PrepareParquetFileBatchReader(std::move(in_stream), options, read_schema,
                                                    /*predicate=*/nullptr,
                                                    /*selection_bitmap=*/std::nullopt, batch_size_);

        DictionaryPassthroughResult result;
        EXPECT_OK_AND_ASSIGN(std::unique_ptr<ArrowSchema> c_file_schema, reader->GetFileSchema());
        result.file_type = arrow::ImportType(c_file_schema.get()).ValueOrDie();

        EXPECT_OK_AND_ASSIGN(BatchReader::ReadBatch batch, reader->NextBatch());
        EXPECT_FALSE(BatchReader::IsEofBatch(batch));
        auto& [c_array, c_schema] = batch;
        result.batch = checked_pointer_cast<arrow::StructArray>(
            arrow::ImportArray(c_array.get(), c_schema.get()).ValueOrDie());
        reader->Close();
        return result;
    };

    {
        // The column is handed over encoded while the file schema keeps reporting the logical
        // type: the dictionary describes the emitted batches, not the file.
        DictionaryPassthroughResult result = read_projection(/*enable_dictionary_passthrough=*/true,
                                                             /*enable_dictionary_on_write=*/true);
        ASSERT_EQ(arrow::Type::STRING, result.file_type->field(7)->type()->id());
        ASSERT_EQ(arrow::Type::INT32, result.batch->field(0)->type()->id());
        ASSERT_EQ(arrow::Type::DICTIONARY, result.batch->field(1)->type()->id());
        auto decoded =
            arrow::compute::Cast(result.batch->field(1), arrow::utf8()).ValueOrDie().make_array();
        auto strings = checked_pointer_cast<arrow::StringArray>(decoded);
        ASSERT_EQ(struct_array_->length(), strings->length());
        for (int64_t i = 0; i < strings->length(); ++i) {
            ASSERT_EQ(fmt::format("s3{}", i + 1), strings->GetString(i));
        }
    }
    {
        // The file has no dictionary pages, so the gate keeps the column materialized instead of
        // moving the hashing from the writer to the reader.
        DictionaryPassthroughResult result = read_projection(/*enable_dictionary_passthrough=*/true,
                                                             /*enable_dictionary_on_write=*/false);
        ASSERT_EQ(arrow::Type::STRING, result.batch->field(1)->type()->id());
    }
    {
        // Explicitly off: the kill switch a table can set to opt the rewrite out.
        DictionaryPassthroughResult result =
            read_projection(/*enable_dictionary_passthrough=*/false,
                            /*enable_dictionary_on_write=*/true);
        ASSERT_EQ(arrow::Type::STRING, result.batch->field(1)->type()->id());
    }
    {
        // Absent, which is how this reader is reached on a table that never set the option -
        // most of them. The default has to be off, or an ordinary scan would start emitting
        // dictionary batches at consumers that do not unwrap them. A table that does set it gets
        // them on every read, not only in the compaction rewrite.
        DictionaryPassthroughResult result =
            read_projection(/*enable_dictionary_passthrough=*/std::nullopt,
                            /*enable_dictionary_on_write=*/true);
        ASSERT_EQ(arrow::Type::STRING, result.batch->field(1)->type()->id());
    }
}

TEST_F(ParquetFileBatchReaderTest, TestDictionaryPassthroughSkipsBinaryColumn) {
    // Keep the passthrough policy limited to STRING even though consumers also support binary
    // dictionaries. Both columns use BYTE_ARRAY and dictionary pages; f8 is the STRING control.
    WriteArray(file_path_, struct_array_, schema_,
               /*write_batch_size=*/struct_array_->length(), /*enable_dictionary=*/true,
               /*max_row_group_length=*/struct_array_->length());

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<InputStream> input_stream, fs_->Open(file_path_));
    auto length = fs_->GetFileStatus(file_path_).value().GetLen();
    auto in_stream =
        std::make_unique<ArrowInputStreamAdapter>(std::move(input_stream), length, pool_);
    std::map<std::string, std::string> options;
    options[PARQUET_READ_ENABLE_DICTIONARY_PASSTHROUGH] = "true";
    auto read_schema =
        MakeReadSchema({arrow::field("f8", arrow::utf8()), arrow::field("f9", arrow::binary())});
    auto reader = PrepareParquetFileBatchReader(std::move(in_stream), options, read_schema,
                                                /*predicate=*/nullptr,
                                                /*selection_bitmap=*/std::nullopt, batch_size_);

    ASSERT_OK_AND_ASSIGN(BatchReader::ReadBatch batch, reader->NextBatch());
    ASSERT_FALSE(BatchReader::IsEofBatch(batch));
    auto& [c_array, c_schema] = batch;
    auto read_array = checked_pointer_cast<arrow::StructArray>(
        arrow::ImportArray(c_array.get(), c_schema.get()).ValueOrDie());
    ASSERT_EQ(arrow::Type::DICTIONARY, read_array->field(0)->type()->id())
        << read_array->field(0)->type()->ToString();
    ASSERT_EQ(arrow::Type::BINARY, read_array->field(1)->type()->id())
        << read_array->field(1)->type()->ToString();
    // Materialized, and still the bytes the file holds.
    ASSERT_EQ("a31", checked_pointer_cast<arrow::BinaryArray>(read_array->field(1))->GetString(0));
    reader->Close();
}

TEST_F(ParquetFileBatchReaderTest, TestDictionaryPassthroughSkipsFallbackToPlain) {
    // A column whose dictionary outgrows its page limit keeps the dictionary page the writer had
    // already emitted and encodes the rest as PLAIN. Reading that back as a dictionary would hash
    // the plain values into a large in-memory dictionary, which is the work passthrough exists to
    // avoid, so the gate has to look at the data page encodings rather than the dictionary page.
    constexpr int32_t kRows = 4000;
    arrow::StringBuilder value_builder;
    for (int32_t i = 0; i < kRows; ++i) {
        ASSERT_TRUE(value_builder.Append(fmt::format("unique_value_{}", i)).ok());
    }
    std::shared_ptr<arrow::Array> values;
    ASSERT_TRUE(value_builder.Finish(&values).ok());
    auto field = arrow::field("f0", arrow::utf8());
    auto write_schema = arrow::schema({field});
    auto struct_array = arrow::StructArray::Make({values}, {field}).ValueOrDie();

    std::string file_path = PathUtil::JoinPath(dir_->Str(), "dictionary_fallback.parquet");
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<OutputStream> out,
                         fs_->Create(file_path, /*overwrite=*/true));
    ::parquet::WriterProperties::Builder writer_builder;
    writer_builder.enable_dictionary();
    // Small enough that the dictionary overflows partway through and the writer falls back.
    writer_builder.dictionary_pagesize_limit(1024);
    ASSERT_OK_AND_ASSIGN(auto format_writer,
                         ParquetFormatWriter::Create(out, write_schema, writer_builder.build(),
                                                     DEFAULT_PARQUET_WRITER_MAX_MEMORY_USE, pool_));
    auto arrow_array = std::make_unique<ArrowArray>();
    ASSERT_TRUE(arrow::ExportArray(*struct_array, arrow_array.get()).ok());
    ASSERT_OK(format_writer->AddBatch(arrow_array.get()));
    ASSERT_OK(format_writer->Flush());
    ASSERT_OK(format_writer->Finish());
    ASSERT_OK(out->Flush());
    ASSERT_OK(out->Close());

    // The dictionary page written before the fallback is still in the chunk, which is exactly why
    // its presence cannot be the signal; the data pages are what say the column went plain. Both
    // are asserted so the test fails loudly if the fixture stops producing a mixed chunk rather
    // than quietly passing for the wrong reason.
    auto metadata_file = arrow::io::ReadableFile::Open(file_path, arrow::default_memory_pool());
    ASSERT_TRUE(metadata_file.ok());
    std::unique_ptr<::parquet::arrow::FileReader> metadata_reader;
    ASSERT_TRUE(::parquet::arrow::OpenFile(metadata_file.ValueOrDie(), arrow::default_memory_pool())
                    .Value(&metadata_reader)
                    .ok());
    std::unique_ptr<::parquet::ColumnChunkMetaData> column_chunk =
        metadata_reader->parquet_reader()->metadata()->RowGroup(0)->ColumnChunk(0);
    ASSERT_TRUE(column_chunk->has_dictionary_page());
    int32_t plain_data_pages = 0;
    int32_t data_pages = 0;
    for (const ::parquet::PageEncodingStats& stats : column_chunk->encoding_stats()) {
        if (stats.page_type != ::parquet::PageType::DATA_PAGE &&
            stats.page_type != ::parquet::PageType::DATA_PAGE_V2) {
            continue;
        }
        data_pages += stats.count;
        if (stats.encoding == ::parquet::Encoding::PLAIN) {
            plain_data_pages += stats.count;
        }
    }
    ASSERT_GT(data_pages, 0);
    ASSERT_GT(plain_data_pages, 0) << "fixture no longer falls back to plain encoding";

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<InputStream> input_stream, fs_->Open(file_path));
    auto length = fs_->GetFileStatus(file_path).value().GetLen();
    auto in_stream =
        std::make_unique<ArrowInputStreamAdapter>(std::move(input_stream), length, pool_);
    std::map<std::string, std::string> options;
    options[PARQUET_READ_ENABLE_DICTIONARY_PASSTHROUGH] = "true";
    auto reader = PrepareParquetFileBatchReader(std::move(in_stream), options, write_schema,
                                                /*predicate=*/nullptr,
                                                /*selection_bitmap=*/std::nullopt, kRows);
    ASSERT_OK_AND_ASSIGN(BatchReader::ReadBatch batch, reader->NextBatch());
    ASSERT_FALSE(BatchReader::IsEofBatch(batch));
    auto& [c_array, c_schema] = batch;
    auto read_array = checked_pointer_cast<arrow::StructArray>(
        arrow::ImportArray(c_array.get(), c_schema.get()).ValueOrDie());
    ASSERT_EQ(arrow::Type::STRING, read_array->field(0)->type()->id());
    reader->Close();
}

TEST_F(ParquetFileBatchReaderTest, TestDictionaryPassthroughRequiresEveryRowGroup) {
    // The gate is a per-file decision taken over every row group, which is what the documentation
    // promises. A file whose first row group is fully dictionary-encoded and whose second falls
    // back to plain is the case that separates "checked the first row group" from "checked all of
    // them": looking only at row group 0 would forward the column and then hash the plain values
    // of row group 1 back into a large in-memory dictionary.
    constexpr int32_t kRowsPerGroup = 64;
    constexpr int32_t kWriteBatchSize = 16;
    auto field = arrow::field("f0", arrow::utf8());
    auto write_schema = arrow::schema({field});

    // Two distinct short values, so this row group stays dictionary-encoded end to end.
    arrow::StringBuilder low_cardinality_builder;
    for (int32_t i = 0; i < kRowsPerGroup; ++i) {
        ASSERT_TRUE(low_cardinality_builder.Append(i % 2 == 0 ? "a" : "b").ok());
    }
    // Distinct long values, so the dictionary outgrows its page limit after the first write batch
    // and the rest of this row group is plain.
    arrow::StringBuilder high_cardinality_builder;
    for (int32_t i = 0; i < kRowsPerGroup; ++i) {
        ASSERT_TRUE(
            high_cardinality_builder.Append(fmt::format("distinct_value_padded_out_{}", i)).ok());
    }
    std::shared_ptr<arrow::Array> low_cardinality, high_cardinality;
    ASSERT_TRUE(low_cardinality_builder.Finish(&low_cardinality).ok());
    ASSERT_TRUE(high_cardinality_builder.Finish(&high_cardinality).ok());

    std::string file_path = PathUtil::JoinPath(dir_->Str(), "dictionary_mixed_row_groups.parquet");
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<OutputStream> out,
                         fs_->Create(file_path, /*overwrite=*/true));
    ::parquet::WriterProperties::Builder writer_builder;
    writer_builder.enable_dictionary();
    writer_builder.dictionary_pagesize_limit(64);
    // The dictionary limit is only checked once per write batch, so the fallback can only land
    // mid-chunk if a row group spans several of them.
    writer_builder.write_batch_size(kWriteBatchSize);
    // One row group per AddBatch, which is what puts the two encodings in separate chunks.
    writer_builder.max_row_group_length(kRowsPerGroup);
    ASSERT_OK_AND_ASSIGN(auto format_writer,
                         ParquetFormatWriter::Create(out, write_schema, writer_builder.build(),
                                                     DEFAULT_PARQUET_WRITER_MAX_MEMORY_USE, pool_));
    for (const std::shared_ptr<arrow::Array>& values : {low_cardinality, high_cardinality}) {
        auto struct_array = arrow::StructArray::Make({values}, {field}).ValueOrDie();
        auto arrow_array = std::make_unique<ArrowArray>();
        ASSERT_TRUE(arrow::ExportArray(*struct_array, arrow_array.get()).ok());
        ASSERT_OK(format_writer->AddBatch(arrow_array.get()));
    }
    ASSERT_OK(format_writer->Flush());
    ASSERT_OK(format_writer->Finish());
    ASSERT_OK(out->Flush());
    ASSERT_OK(out->Close());

    // Pin the fixture: without this the read assertion below would also pass on a file whose
    // first row group was never dictionary-encoded in the first place.
    auto metadata_file = arrow::io::ReadableFile::Open(file_path, arrow::default_memory_pool());
    ASSERT_TRUE(metadata_file.ok());
    std::unique_ptr<::parquet::arrow::FileReader> metadata_reader;
    ASSERT_TRUE(::parquet::arrow::OpenFile(metadata_file.ValueOrDie(), arrow::default_memory_pool())
                    .Value(&metadata_reader)
                    .ok());
    std::shared_ptr<::parquet::FileMetaData> metadata =
        metadata_reader->parquet_reader()->metadata();
    ASSERT_EQ(2, metadata->num_row_groups());
    auto count_plain_data_pages = [](const ::parquet::ColumnChunkMetaData& chunk) {
        int32_t plain = 0;
        for (const ::parquet::PageEncodingStats& stats : chunk.encoding_stats()) {
            if ((stats.page_type == ::parquet::PageType::DATA_PAGE ||
                 stats.page_type == ::parquet::PageType::DATA_PAGE_V2) &&
                stats.encoding == ::parquet::Encoding::PLAIN) {
                plain += stats.count;
            }
        }
        return plain;
    };
    ASSERT_EQ(0, count_plain_data_pages(*metadata->RowGroup(0)->ColumnChunk(0)))
        << "first row group was expected to stay dictionary-encoded";
    ASSERT_GT(count_plain_data_pages(*metadata->RowGroup(1)->ColumnChunk(0)), 0)
        << "second row group was expected to fall back to plain";

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<InputStream> input_stream, fs_->Open(file_path));
    auto length = fs_->GetFileStatus(file_path).value().GetLen();
    auto in_stream =
        std::make_unique<ArrowInputStreamAdapter>(std::move(input_stream), length, pool_);
    std::map<std::string, std::string> options;
    options[PARQUET_READ_ENABLE_DICTIONARY_PASSTHROUGH] = "true";
    auto reader = PrepareParquetFileBatchReader(std::move(in_stream), options, write_schema,
                                                /*predicate=*/nullptr,
                                                /*selection_bitmap=*/std::nullopt, kRowsPerGroup);
    ASSERT_OK_AND_ASSIGN(BatchReader::ReadBatch batch, reader->NextBatch());
    ASSERT_FALSE(BatchReader::IsEofBatch(batch));
    auto& [c_array, c_schema] = batch;
    auto read_array = checked_pointer_cast<arrow::StructArray>(
        arrow::ImportArray(c_array.get(), c_schema.get()).ValueOrDie());
    // One row group disqualifies the whole column, including the row group that did qualify.
    ASSERT_EQ(arrow::Type::STRING, read_array->field(0)->type()->id());
    reader->Close();
}

// Counts the positional reads landing in the tail region of the file, i.e. the
// footer and the page index of a parquet file. The counter is shared by all the
// streams of one test, so it totals the reads reaching the storage.
class TailReadCountingInputStream : public InputStream {
 public:
    TailReadCountingInputStream(std::unique_ptr<InputStream> input, int64_t tail_begin,
                                std::shared_ptr<std::atomic<int32_t>> tail_read_count)
        : input_(std::move(input)),
          tail_begin_(tail_begin),
          tail_read_count_(std::move(tail_read_count)) {}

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
        CountIfInTail(offset);
        return input_->Read(buffer, size, offset);
    }
    void ReadAsync(char* buffer, int64_t size, int64_t offset,
                   std::function<void(Status)>&& callback) override {
        CountIfInTail(offset);
        return input_->ReadAsync(buffer, size, offset, std::move(callback));
    }
    Status Close() override {
        return input_->Close();
    }
    Result<std::string> GetUri() const override {
        return input_->GetUri();
    }
    Result<int64_t> Length() const override {
        return input_->Length();
    }

 private:
    void CountIfInTail(int64_t offset) {
        if (offset >= tail_begin_) {
            tail_read_count_->fetch_add(1);
        }
    }

    std::unique_ptr<InputStream> input_;
    int64_t tail_begin_;
    std::shared_ptr<std::atomic<int32_t>> tail_read_count_;
};

// The sub-readers of a prefetch reader share one ReadAheadCache and read the
// footer and the page index before any pre-buffer range is registered. The block
// cache turns all those tail reads into a single read of the last block.
TEST_F(ParquetFileBatchReaderTest, TestBlockCacheSharesTailReadsAcrossReaders) {
    arrow::FieldVector fields = {arrow::field("f0", arrow::int32())};
    auto src_array = MakeSequentialIntData(60000);
    auto arrow_schema = arrow::schema(fields);
    WriteArray(file_path_, src_array, arrow_schema, /*write_batch_size=*/1024,
               /*enable_dictionary=*/false, /*max_row_group_length=*/30000);

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<InputStream> length_stream, fs_->Open(file_path_));
    ASSERT_OK_AND_ASSIGN(int64_t file_length, length_stream->Length());
    ASSERT_OK(length_stream->Close());
    // The tail region is the last block of the cache, which is also the footer
    // read size of the parquet reader.
    const int64_t tail_begin = file_length - static_cast<int64_t>(CacheConfig().GetBlockSize());
    ASSERT_GT(tail_begin, 0);

    // A pool of its own, so that a buffer outliving the pool it was allocated
    // from shows up instead of being covered by the global pool, which never
    // goes away. Declared first, so that it outlives the cache and the readers.
    std::shared_ptr<MemoryPool> pool(GetMemoryPool());

    auto tail_read_count = std::make_shared<std::atomic<int32_t>>(0);
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<InputStream> cache_stream, fs_->Open(file_path_));
    auto counting_cache_stream = std::make_shared<TailReadCountingInputStream>(
        std::move(cache_stream), tail_begin, tail_read_count);
    auto cache = std::make_shared<ReadAheadCache>(counting_cache_stream, CacheConfig(),
                                                  static_cast<uint64_t>(file_length), pool);

    std::map<std::string, std::string> options;
    options[PARQUET_READ_ENABLE_PAGE_INDEX_FILTER] = "true";
    ParquetReaderBuilder builder(options, batch_size_);
    builder.WithMemoryPool(pool);

    constexpr int32_t kReaderCount = 3;
    std::vector<std::future<Result<std::unique_ptr<FileBatchReader>>>> futures;
    for (int32_t i = 0; i < kReaderCount; ++i) {
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<InputStream> reader_stream, fs_->Open(file_path_));
        auto counting = std::make_unique<TailReadCountingInputStream>(std::move(reader_stream),
                                                                      tail_begin, tail_read_count);
        std::shared_ptr<InputStream> cache_input_stream =
            std::make_shared<CacheInputStream>(std::move(counting), cache);
        futures.push_back(std::async(std::launch::async, [&builder, cache_input_stream]() {
            return builder.Build(cache_input_stream);
        }));
    }
    std::vector<std::unique_ptr<FileBatchReader>> readers;
    for (auto& future : futures) {
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileBatchReader> reader, future.get());
        readers.push_back(std::move(reader));
    }

    // Only the last 1000 rows match, so the page index of the last row group is
    // read to filter its pages.
    std::shared_ptr<Predicate> predicate = PredicateBuilder::GreaterOrEqual(
        /*field_index=*/0, /*field_name=*/"f0", FieldType::INT, Literal(59000));
    for (auto& reader : readers) {
        auto parquet_batch_reader = dynamic_cast<ParquetFileBatchReader*>(reader.get());
        ASSERT_TRUE(parquet_batch_reader);
        std::unique_ptr<ArrowSchema> c_schema = std::make_unique<ArrowSchema>();
        ASSERT_TRUE(arrow::ExportSchema(*arrow_schema, c_schema.get()).ok());
        ASSERT_OK(parquet_batch_reader->SetReadSchema(c_schema.get(), predicate, std::nullopt));
    }

    // One block fetch served the footer read and the page index reads of all the
    // readers.
    ASSERT_EQ(tail_read_count->load(), 1);
    std::shared_ptr<Metrics> metrics = std::make_shared<MetricsImpl>();
    cache->CollectMetrics(&metrics);
    ASSERT_OK_AND_ASSIGN(uint64_t block_fetches,
                         metrics->GetCounter(ReadAheadCacheMetrics::BLOCK_FETCHES));
    ASSERT_EQ(block_fetches, 1u);
    ASSERT_OK_AND_ASSIGN(uint64_t block_hits,
                         metrics->GetCounter(ReadAheadCacheMetrics::BLOCK_HITS));
    ASSERT_GT(block_hits, 1u);
}

TEST_F(ParquetFileBatchReaderTest, TestFilterRowGroupsByPredicateDirectStatsEdgeCases) {
    auto write_schema = arrow::schema({
        arrow::field("id", arrow::int32()),
        arrow::field("score", arrow::float32()),
        arrow::field("opt", arrow::int32()),
        arrow::field("amount", arrow::decimal128(10, 2)),
    });
    auto write_rgs = [&](const std::string& path, bool enable_stats) {
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<OutputStream> out,
                             fs_->Create(path, /*overwrite=*/true));
        ::parquet::WriterProperties::Builder props;
        props.write_batch_size(2);
        props.max_row_group_length(2);
        props.disable_dictionary();
        props.disable_write_page_index();
        if (!enable_stats) {
            props.disable_statistics();
        }
        ASSERT_OK_AND_ASSIGN(
            std::unique_ptr<ParquetFormatWriter> writer,
            ParquetFormatWriter::Create(out, write_schema, props.build(),
                                        DEFAULT_PARQUET_WRITER_MAX_MEMORY_USE, pool_));
        constexpr float kNan = std::numeric_limits<float>::quiet_NaN();
        auto append_rg = [&](std::optional<int32_t> id0, std::optional<int32_t> id1,
                             std::optional<float> sc0, std::optional<float> sc1,
                             std::optional<int32_t> opt0, std::optional<int32_t> opt1,
                             const std::string& amount_json) {
            arrow::Int32Builder id_b;
            arrow::Int32Builder opt_b;
            arrow::FloatBuilder sc_b;
            auto append_i32 = [](arrow::Int32Builder* b, std::optional<int32_t> v) {
                ASSERT_TRUE((v ? b->Append(*v) : b->AppendNull()).ok());
            };
            auto append_f32 = [](arrow::FloatBuilder* b, std::optional<float> v) {
                ASSERT_TRUE((v ? b->Append(*v) : b->AppendNull()).ok());
            };
            ASSERT_NO_FATAL_FAILURE(append_i32(&id_b, id0));
            ASSERT_NO_FATAL_FAILURE(append_i32(&id_b, id1));
            ASSERT_NO_FATAL_FAILURE(append_f32(&sc_b, sc0));
            ASSERT_NO_FATAL_FAILURE(append_f32(&sc_b, sc1));
            ASSERT_NO_FATAL_FAILURE(append_i32(&opt_b, opt0));
            ASSERT_NO_FATAL_FAILURE(append_i32(&opt_b, opt1));
            std::shared_ptr<arrow::Array> id_a;
            std::shared_ptr<arrow::Array> sc_a;
            std::shared_ptr<arrow::Array> opt_a;
            ASSERT_TRUE(id_b.Finish(&id_a).ok());
            ASSERT_TRUE(sc_b.Finish(&sc_a).ok());
            ASSERT_TRUE(opt_b.Finish(&opt_a).ok());
            std::shared_ptr<arrow::Array> amount_a =
                arrow::ipc::internal::json::ArrayFromJSON(arrow::decimal128(10, 2), amount_json)
                    .ValueOrDie();
            auto rg_arr =
                arrow::StructArray::Make({id_a, sc_a, opt_a, amount_a}, write_schema->fields())
                    .ValueOrDie();
            auto c_arr = std::make_unique<ArrowArray>();
            ASSERT_TRUE(arrow::ExportArray(*rg_arr, c_arr.get()).ok());
            ASSERT_OK(writer->AddBatch(c_arr.get()));
            ASSERT_OK(writer->Flush());
        };
        // RG 0: normal values, no nulls.
        ASSERT_NO_FATAL_FAILURE(append_rg(1, 2, 1.0f, 2.0f, 10, 20, R"(["1.00", "2.00"])"));
        // RG 1: all-null row group.
        ASSERT_NO_FATAL_FAILURE(append_rg(std::nullopt, std::nullopt, std::nullopt, std::nullopt,
                                          std::nullopt, std::nullopt, R"([null, null])"));
        // RG 2: NaN floats + mixed null/non-null opt.
        ASSERT_NO_FATAL_FAILURE(
            append_rg(10, 20, kNan, kNan, std::nullopt, 30, R"(["10.00", "20.00"])"));
        // RG 3: high values + all-null opt.
        ASSERT_NO_FATAL_FAILURE(append_rg(100, 200, 10.0f, 20.0f, std::nullopt, std::nullopt,
                                          R"(["100.00", "200.00"])"));
        ASSERT_OK(writer->Finish());
        ASSERT_OK(out->Flush());
        ASSERT_OK(out->Close());
    };

    auto eval_rg_after = [&](const std::string& path, const std::shared_ptr<Predicate>& predicate,
                             const std::map<std::string, std::string>& extra_options = {},
                             std::shared_ptr<arrow::ChunkedArray>* out_result =
                                 nullptr) -> Result<uint64_t> {
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<InputStream> input, fs_->Open(path));
        std::map<std::string, std::string> options = {
            {PARQUET_READ_ENABLE_PAGE_INDEX_FILTER, "false"},
        };
        for (const auto& [k, v] : extra_options) {
            options[k] = v;
        }
        ParquetReaderBuilder builder(options, /*batch_size=*/8);
        builder.WithMemoryPool(GetDefaultPool());
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<FileBatchReader> reader, builder.Build(input));
        ArrowSchema c_schema;
        PAIMON_RETURN_NOT_OK_FROM_ARROW(arrow::ExportSchema(*write_schema, &c_schema));
        PAIMON_RETURN_NOT_OK(reader->SetReadSchema(&c_schema, predicate, std::nullopt));
        PAIMON_ASSIGN_OR_RAISE(
            uint64_t rg_after,
            reader->GetReaderMetrics()->GetCounter(ParquetMetrics::READ_ROW_GROUPS_AFTER_FILTER));
        if (out_result != nullptr) {
            PAIMON_ASSIGN_OR_RAISE(*out_result,
                                   paimon::test::ReadResultCollector::CollectResult(reader.get()));
        }
        reader->Close();
        return rg_after;
    };

    ASSERT_NO_FATAL_FAILURE(write_rgs(file_path_, /*enable_stats=*/true));
    // Equal(id=1): keeps only RG 0 (prunes all-null RG 1, RG 2, RG 3).
    ASSERT_OK_AND_ASSIGN(
        uint64_t eq_rgs,
        eval_rg_after(file_path_, PredicateBuilder::Equal(0, "id", FieldType::INT, Literal(1))));
    ASSERT_EQ(1u, eq_rgs);

    // IsNull(opt): prunes RG 0 (0 nulls), keeps RG 1, RG 2, RG 3.
    ASSERT_OK_AND_ASSIGN(
        uint64_t is_null_rgs,
        eval_rg_after(file_path_, PredicateBuilder::IsNull(2, "opt", FieldType::INT)));
    ASSERT_EQ(3u, is_null_rgs);

    // IsNotNull(id): prunes all-null RG 1, keeps RG 0, RG 2, RG 3.
    ASSERT_OK_AND_ASSIGN(
        uint64_t is_not_null_rgs,
        eval_rg_after(file_path_, PredicateBuilder::IsNotNull(0, "id", FieldType::INT)));
    ASSERT_EQ(3u, is_not_null_rgs);

    // Or(id=1, id=100): keeps RG 0 and RG 3.
    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<Predicate> or_pred,
        PredicateBuilder::Or({PredicateBuilder::Equal(0, "id", FieldType::INT, Literal(1)),
                              PredicateBuilder::Equal(0, "id", FieldType::INT, Literal(100))}));
    ASSERT_OK_AND_ASSIGN(uint64_t or_rgs, eval_rg_after(file_path_, or_pred));
    ASSERT_EQ(2u, or_rgs);

    // Not(GreaterOrEqual(id, 10)) negates to LessThan(id, 10): prunes all-null RG 1, RG 2
    // ([10,20]), and RG 3 ([100,200]), retaining only RG 0 ([1,2]).
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> not_pred,
                         PredicateBuilder::Not(PredicateBuilder::GreaterOrEqual(
                             0, "id", FieldType::INT, Literal(10))));
    std::shared_ptr<arrow::ChunkedArray> not_result;
    ASSERT_OK_AND_ASSIGN(uint64_t not_rgs, eval_rg_after(file_path_, not_pred, {}, &not_result));
    ASSERT_EQ(1u, not_rgs);
    ASSERT_TRUE(not_result);
    ASSERT_EQ(2, not_result->length());
    ASSERT_EQ(1, not_result->num_chunks());
    auto not_rows = std::dynamic_pointer_cast<arrow::StructArray>(not_result->chunk(0));
    ASSERT_TRUE(not_rows);
    auto not_ids = std::dynamic_pointer_cast<arrow::Int32Array>(not_rows->field(0));
    ASSERT_TRUE(not_ids);
    ASSERT_EQ(2, not_ids->length());
    ASSERT_EQ(1, not_ids->Value(0));
    ASSERT_EQ(2, not_ids->Value(1));

    // NaN float stats: GreaterThan(score, 5.0f) prunes RG 0 ([1,2]) and all-null RG 1, and must
    // retain both RG 2 (all-NaN, no min/max) and RG 3 ([10,20]).
    std::shared_ptr<arrow::ChunkedArray> nan_result;
    ASSERT_OK_AND_ASSIGN(
        uint64_t nan_rgs,
        eval_rg_after(file_path_,
                      PredicateBuilder::GreaterThan(1, "score", FieldType::FLOAT, Literal(5.0f)),
                      {}, &nan_result));
    ASSERT_EQ(2u, nan_rgs);
    ASSERT_TRUE(nan_result);
    ASSERT_EQ(4, nan_result->length());
    std::shared_ptr<arrow::Array> nan_concat =
        arrow::Concatenate(nan_result->chunks(), pool_.get()).ValueOrDie();
    auto nan_rows = std::dynamic_pointer_cast<arrow::StructArray>(nan_concat);
    ASSERT_TRUE(nan_rows);
    auto nan_ids = std::dynamic_pointer_cast<arrow::Int32Array>(nan_rows->field(0));
    auto nan_scores = std::dynamic_pointer_cast<arrow::FloatArray>(nan_rows->field(1));
    ASSERT_TRUE(nan_ids);
    ASSERT_TRUE(nan_scores);
    ASSERT_EQ(4, nan_ids->length());
    ASSERT_EQ(10, nan_ids->Value(0));
    ASSERT_EQ(20, nan_ids->Value(1));
    ASSERT_TRUE(std::isnan(nan_scores->Value(0)));
    ASSERT_TRUE(std::isnan(nan_scores->Value(1)));
    ASSERT_EQ(100, nan_ids->Value(2));
    ASSERT_EQ(200, nan_ids->Value(3));
    ASSERT_FLOAT_EQ(10.0f, nan_scores->Value(2));
    ASSERT_FLOAT_EQ(20.0f, nan_scores->Value(3));

    // Predicate exceeding PARQUET_READ_PREDICATE_NODE_COUNT_LIMIT (3 nodes > limit 2) must safely
    // skip pushdown and retain all 4 row groups.
    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<Predicate> large_and_pred,
        PredicateBuilder::And({PredicateBuilder::Equal(0, "id", FieldType::INT, Literal(1)),
                               PredicateBuilder::Equal(2, "opt", FieldType::INT, Literal(10))}));
    ASSERT_OK_AND_ASSIGN(uint64_t over_limit_rgs,
                         eval_rg_after(file_path_, large_and_pred,
                                       {{PARQUET_READ_PREDICATE_NODE_COUNT_LIMIT, "2"}}, nullptr));
    ASSERT_EQ(4u, over_limit_rgs);
    {
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<InputStream> input, fs_->Open(file_path_));
        ASSERT_OK_AND_ASSIGN(int64_t length, input->Length());
        auto stream = std::make_shared<ArrowInputStreamAdapter>(std::move(input), length, pool_);
        ASSERT_OK_AND_ASSIGN(
            std::unique_ptr<ParquetFileBatchReader> reader,
            ParquetFileBatchReader::Create(std::move(stream),
                                           {{PARQUET_READ_ENABLE_PAGE_INDEX_FILTER, "false"},
                                            {PARQUET_READ_PREDICATE_NODE_COUNT_LIMIT, "2"}},
                                           /*batch_size=*/8, /*file_metadata=*/nullptr,
                                           /*storage_read_bytes=*/nullptr, pool_, std::nullopt));
        ASSERT_OK_AND_ASSIGN(
            std::optional<std::vector<Range>> ranges,
            reader->GetRowGroupCandidateRanges(/*expected_row_count=*/8, large_and_pred));
        ASSERT_FALSE(ranges.has_value());
        reader->Close();
    }

    // DECIMAL IN pushdown with narrow predicate schema (including a different declared literal
    // precision) must still resolve column precision and prune non-matching row groups.
    std::shared_ptr<Predicate> dec_in_rg0 =
        PredicateBuilder::In(3, "amount", FieldType::DECIMAL,
                             {Literal(Decimal(10, 2, 100)), Literal(Decimal(10, 2, 150))});
    ASSERT_OK_AND_ASSIGN(uint64_t dec_in_rg0_count, eval_rg_after(file_path_, dec_in_rg0));
    ASSERT_EQ(1u, dec_in_rg0_count);

    std::shared_ptr<Predicate> dec_in_rg2_wide_prec =
        PredicateBuilder::In(3, "amount", FieldType::DECIMAL,
                             {Literal(Decimal(18, 2, 1000)), Literal(Decimal(18, 2, 1500))});
    ASSERT_OK_AND_ASSIGN(uint64_t dec_in_rg2_count,
                         eval_rg_after(file_path_, dec_in_rg2_wide_prec));
    ASSERT_EQ(1u, dec_in_rg2_count);

    std::shared_ptr<Predicate> dec_in_empty =
        PredicateBuilder::In(3, "amount", FieldType::DECIMAL, {Literal(Decimal(10, 2, 5000))});
    ASSERT_OK_AND_ASSIGN(uint64_t dec_in_empty_count, eval_rg_after(file_path_, dec_in_empty));
    ASSERT_EQ(0u, dec_in_empty_count);

    // Verify GetRowGroupCandidateRanges also prunes via manifest without full schema build.
    {
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<InputStream> input, fs_->Open(file_path_));
        ASSERT_OK_AND_ASSIGN(int64_t length, input->Length());
        auto stream = std::make_shared<ArrowInputStreamAdapter>(std::move(input), length, pool_);
        ASSERT_OK_AND_ASSIGN(
            std::unique_ptr<ParquetFileBatchReader> reader,
            ParquetFileBatchReader::Create(std::move(stream),
                                           {{PARQUET_READ_ENABLE_PAGE_INDEX_FILTER, "false"}},
                                           /*batch_size=*/8, /*file_metadata=*/nullptr,
                                           /*storage_read_bytes=*/nullptr, pool_, std::nullopt));
        ASSERT_OK_AND_ASSIGN(
            std::optional<std::vector<Range>> ranges,
            reader->GetRowGroupCandidateRanges(/*expected_row_count=*/8, dec_in_rg2_wide_prec));
        ASSERT_TRUE(ranges.has_value());
        ASSERT_EQ((std::vector<Range>{Range(4, 5)}), *ranges);
        reader->Close();
    }

    // Missing predicate column must return an error Status.
    ASSERT_NOK(eval_rg_after(
        file_path_, PredicateBuilder::Equal(0, "missing_col", FieldType::INT, Literal(42))));

    // Disabled statistics (has_min_max == false / null stats): must keep all 4 row groups.
    std::string no_stats_path = PathUtil::JoinPath(dir_->Str(), "no_stats.parquet");
    ASSERT_NO_FATAL_FAILURE(write_rgs(no_stats_path, /*enable_stats=*/false));
    ASSERT_OK_AND_ASSIGN(
        uint64_t no_stats_rgs,
        eval_rg_after(no_stats_path, PredicateBuilder::Equal(0, "id", FieldType::INT, Literal(1))));
    ASSERT_EQ(4u, no_stats_rgs);
}

TEST_F(ParquetFileBatchReaderTest, TestDictionaryPredicateWithFloatNaNColumn) {
    // Cover DecodeDictionaryField together with the floating-point NaN guard when a predicate
    // combines a dictionary-encoded column and a floating-point column containing NaN.
    std::string dict_nan_path = PathUtil::JoinPath(dir_->Str(), "dict_float_nan.parquet");
    auto write_schema = arrow::schema({
        arrow::field("dict_col", arrow::utf8()),
        arrow::field("score", arrow::float32()),
    });
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<OutputStream> out,
                         fs_->Create(dict_nan_path, /*overwrite=*/true));
    ::parquet::WriterProperties::Builder props;
    props.write_batch_size(2);
    props.max_row_group_length(2);
    props.enable_dictionary();
    props.disable_write_page_index();
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<ParquetFormatWriter> writer,
                         ParquetFormatWriter::Create(out, write_schema, props.build(),
                                                     DEFAULT_PARQUET_WRITER_MAX_MEMORY_USE, pool_));
    constexpr float kNan = std::numeric_limits<float>::quiet_NaN();
    auto append_rg = [&](const std::string& dict_val, float s0, float s1) {
        arrow::StringBuilder dict_b;
        arrow::FloatBuilder score_b;
        ASSERT_TRUE(dict_b.Append(dict_val).ok());
        ASSERT_TRUE(dict_b.Append(dict_val).ok());
        ASSERT_TRUE(score_b.Append(s0).ok());
        ASSERT_TRUE(score_b.Append(s1).ok());
        std::shared_ptr<arrow::Array> dict_a;
        std::shared_ptr<arrow::Array> score_a;
        ASSERT_TRUE(dict_b.Finish(&dict_a).ok());
        ASSERT_TRUE(score_b.Finish(&score_a).ok());
        auto rg_arr =
            arrow::StructArray::Make({dict_a, score_a}, write_schema->fields()).ValueOrDie();
        auto c_arr = std::make_unique<ArrowArray>();
        ASSERT_TRUE(arrow::ExportArray(*rg_arr, c_arr.get()).ok());
        ASSERT_OK(writer->AddBatch(c_arr.get()));
        ASSERT_OK(writer->Flush());
    };
    // RG 0: [0.0f, NaN] records min = max = 0.0f in Parquet footer statistics.
    ASSERT_NO_FATAL_FAILURE(append_rg("alpha", 0.0f, kNan));
    // RG 1: distinct dictionary value with finite floats.
    ASSERT_NO_FATAL_FAILURE(append_rg("beta", 1.0f, 2.0f));
    ASSERT_OK(writer->Finish());
    ASSERT_OK(out->Flush());
    ASSERT_OK(out->Close());

    auto run_query = [&](const std::shared_ptr<Predicate>& predicate, uint64_t expected_rgs,
                         std::shared_ptr<arrow::ChunkedArray>* out_result) {
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<InputStream> input, fs_->Open(dict_nan_path));
        ParquetReaderBuilder builder({{PARQUET_READ_ENABLE_DICTIONARY_PASSTHROUGH, "true"},
                                      {PARQUET_READ_ENABLE_PAGE_INDEX_FILTER, "false"}},
                                     /*batch_size=*/4);
        builder.WithMemoryPool(GetDefaultPool());
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileBatchReader> reader, builder.Build(input));
        ArrowSchema c_schema;
        ASSERT_TRUE(arrow::ExportSchema(*write_schema, &c_schema).ok());
        ASSERT_OK(reader->SetReadSchema(&c_schema, predicate, std::nullopt));
        ASSERT_OK_AND_ASSIGN(uint64_t rg_after, reader->GetReaderMetrics()->GetCounter(
                                                    ParquetMetrics::READ_ROW_GROUPS_AFTER_FILTER));
        ASSERT_EQ(expected_rgs, rg_after);
        if (out_result != nullptr) {
            ASSERT_OK_AND_ASSIGN(*out_result, paimon::test::ReadResultCollector::CollectResult(
                                                  std::move(reader),
                                                  /*preserve_schema=*/true));
        } else {
            reader->Close();
        }
    };

    // dict_col = 'missing' OR score > 5.0f must retain RG 0 containing [0.0f, NaN].
    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<Predicate> or_pred,
        PredicateBuilder::Or(
            {PredicateBuilder::Equal(0, "dict_col", FieldType::STRING,
                                     Literal(FieldType::STRING, "missing", 7)),
             PredicateBuilder::GreaterThan(1, "score", FieldType::FLOAT, Literal(5.0f))}));
    std::shared_ptr<arrow::ChunkedArray> or_result;
    ASSERT_NO_FATAL_FAILURE(run_query(or_pred, /*expected_rgs=*/2u, &or_result));
    ASSERT_TRUE(or_result);
    ASSERT_EQ(4, or_result->length());

    // dict_col = 'alpha' AND score > 5.0f prunes RG 1 via decoded dictionary stats while keeping
    // RG 0 with the NaN row.
    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<Predicate> and_pred,
        PredicateBuilder::And(
            {PredicateBuilder::Equal(0, "dict_col", FieldType::STRING,
                                     Literal(FieldType::STRING, "alpha", 5)),
             PredicateBuilder::GreaterThan(1, "score", FieldType::FLOAT, Literal(5.0f))}));
    std::shared_ptr<arrow::ChunkedArray> and_result;
    ASSERT_NO_FATAL_FAILURE(run_query(and_pred, /*expected_rgs=*/1u, &and_result));
    ASSERT_TRUE(and_result);
    ASSERT_EQ(2, and_result->length());
    ASSERT_EQ(1, and_result->num_chunks());
    ASSERT_EQ(2, and_result->chunk(0)->length());
    auto rg0_struct = std::dynamic_pointer_cast<arrow::StructArray>(and_result->chunk(0));
    ASSERT_TRUE(rg0_struct);
    ASSERT_EQ(arrow::Type::DICTIONARY, rg0_struct->field(0)->type_id());
    auto score_col = std::dynamic_pointer_cast<arrow::FloatArray>(rg0_struct->field(1));
    ASSERT_TRUE(score_col);
    ASSERT_EQ(2, score_col->length());
    ASSERT_FLOAT_EQ(0.0f, score_col->Value(0));
    ASSERT_TRUE(std::isnan(score_col->Value(1)));

    // dict_col = 'missing' alone prunes both row groups via DecodeDictionaryField.
    std::shared_ptr<Predicate> missing_dict = PredicateBuilder::Equal(
        0, "dict_col", FieldType::STRING, Literal(FieldType::STRING, "missing", 7));
    ASSERT_NO_FATAL_FAILURE(run_query(missing_dict, /*expected_rgs=*/0u, nullptr));
}

TEST_F(ParquetFileBatchReaderTest, TestPageIndexSkipsNonLeafPredicate) {
    // Non-null STRUCT whose child leaf is all-null must NOT be pruned by page-index
    // filtering when predicate is IS NOT NULL(struct_col), while page-index filtering remains
    // active on scalar sibling column `id` in the same file.
    std::string struct_null_child_path =
        PathUtil::JoinPath(dir_->Str(), "struct_null_child.parquet");
    auto id_field = arrow::field("id", arrow::int32());
    auto child_field = arrow::field("x", arrow::int32());
    auto struct_field = arrow::field("s", arrow::struct_({child_field}));
    auto s_schema = arrow::schema({id_field, struct_field});
    arrow::Int32Builder id_builder;
    ASSERT_TRUE(id_builder.AppendValues({1, 2, 100, 200}).ok());
    std::shared_ptr<arrow::Array> id_arr;
    ASSERT_TRUE(id_builder.Finish(&id_arr).ok());
    std::shared_ptr<arrow::Array> null_child =
        arrow::MakeArrayOfNull(arrow::int32(), 4, pool_.get()).ValueOrDie();
    auto s_arr = arrow::StructArray::Make({null_child}, {child_field}).ValueOrDie();
    auto top_arr = arrow::StructArray::Make({id_arr, s_arr}, {id_field, struct_field}).ValueOrDie();
    WriteArray(struct_null_child_path, top_arr, s_schema, /*write_batch_size=*/1,
               /*enable_dictionary=*/false, /*max_row_group_length=*/4, /*max_page_size=*/1,
               /*enable_page_index=*/true);

    // Positive control: scalar predicate id = 200 uses page-index filtering within the single row
    // group and prunes non-matching pages (< 4 rows returned).
    {
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<InputStream> input, fs_->Open(struct_null_child_path));
        ParquetReaderBuilder builder({{PARQUET_READ_ENABLE_PAGE_INDEX_FILTER, "true"}},
                                     /*batch_size=*/4);
        builder.WithMemoryPool(GetDefaultPool());
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileBatchReader> id_reader, builder.Build(input));
        ArrowSchema c_schema;
        ASSERT_TRUE(arrow::ExportSchema(*s_schema, &c_schema).ok());
        std::shared_ptr<Predicate> eq_id =
            PredicateBuilder::Equal(0, "id", FieldType::INT, Literal(200));
        ASSERT_OK(id_reader->SetReadSchema(&c_schema, eq_id, std::nullopt));
        ASSERT_OK_AND_ASSIGN(uint64_t rg_after, id_reader->GetReaderMetrics()->GetCounter(
                                                    ParquetMetrics::READ_ROW_GROUPS_AFTER_FILTER));
        ASSERT_EQ(1u, rg_after);
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::ChunkedArray> id_result,
                             paimon::test::ReadResultCollector::CollectResult(id_reader.get()));
        ASSERT_TRUE(id_result);
        ASSERT_EQ(1, id_result->length());
        auto rows = std::dynamic_pointer_cast<arrow::StructArray>(id_result->chunk(0));
        ASSERT_TRUE(rows);
        auto ids = std::dynamic_pointer_cast<arrow::Int32Array>(rows->field(0));
        ASSERT_TRUE(ids);
        ASSERT_EQ(200, ids->Value(0));
        id_reader->Close();
    }

    // Non-leaf predicate IS NOT NULL(s) must skip page-index filtering and return all 4 rows.
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<InputStream> input, fs_->Open(struct_null_child_path));
    ParquetReaderBuilder builder({{PARQUET_READ_ENABLE_PAGE_INDEX_FILTER, "true"}},
                                 /*batch_size=*/4);
    builder.WithMemoryPool(GetDefaultPool());
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileBatchReader> s_reader, builder.Build(input));
    ArrowSchema c_schema;
    ASSERT_TRUE(arrow::ExportSchema(*s_schema, &c_schema).ok());
    std::shared_ptr<Predicate> is_not_null_s =
        PredicateBuilder::IsNotNull(1, "s", FieldType::STRUCT);
    ASSERT_OK(s_reader->SetReadSchema(&c_schema, is_not_null_s, std::nullopt));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::ChunkedArray> s_result,
                         paimon::test::ReadResultCollector::CollectResult(s_reader.get()));
    ASSERT_TRUE(s_result);
    ASSERT_EQ(4, s_result->length());
    s_reader->Close();
}

TEST_F(ParquetFileBatchReaderTest, TestDuplicateColumnNamePredicateFails) {
    // Ambiguous duplicate top-level column names must fail predicate binding rather than
    // silently binding to one column or collapsing DECIMAL IN to AlwaysTrue.
    std::string dup_path = PathUtil::JoinPath(dir_->Str(), "dup_col.parquet");
    auto dup_schema =
        arrow::schema({arrow::field("x", arrow::int32()), arrow::field("x", arrow::int32())});
    arrow::Int32Builder b1;
    arrow::Int32Builder b2;
    ASSERT_TRUE(b1.AppendValues({1, 2}).ok());
    ASSERT_TRUE(b2.AppendValues({10, 20}).ok());
    std::shared_ptr<arrow::Array> a1;
    std::shared_ptr<arrow::Array> a2;
    ASSERT_TRUE(b1.Finish(&a1).ok());
    ASSERT_TRUE(b2.Finish(&a2).ok());
    auto dup_arr = arrow::StructArray::Make({a1, a2}, dup_schema->fields()).ValueOrDie();
    WriteArray(dup_path, dup_arr, dup_schema, /*write_batch_size=*/2,
               /*enable_dictionary=*/false, /*max_row_group_length=*/2,
               /*max_page_size=*/1024 * 1024, /*enable_page_index=*/false);

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<InputStream> input, fs_->Open(dup_path));
    ASSERT_OK_AND_ASSIGN(int64_t length, input->Length());
    auto stream = std::make_shared<ArrowInputStreamAdapter>(std::move(input), length, pool_);
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<ParquetFileBatchReader> dup_reader,
                         ParquetFileBatchReader::Create(
                             std::move(stream), {{PARQUET_READ_ENABLE_PAGE_INDEX_FILTER, "false"}},
                             /*batch_size=*/4, /*file_metadata=*/nullptr,
                             /*storage_read_bytes=*/nullptr, pool_, std::nullopt));
    std::shared_ptr<Predicate> eq_x = PredicateBuilder::Equal(0, "x", FieldType::INT, Literal(1));
    ASSERT_NOK_WITH_MSG(dup_reader->GetRowGroupCandidateRanges(/*expected_row_count=*/2, eq_x),
                        "Multiple matches");
    ArrowSchema c_schema;
    ASSERT_TRUE(
        arrow::ExportSchema(*arrow::schema({arrow::field("x", arrow::int32())}), &c_schema).ok());
    ASSERT_NOK_WITH_MSG(dup_reader->SetReadSchema(&c_schema, eq_x, std::nullopt),
                        "Multiple matches");
    dup_reader->Close();

    // Duplicate DECIMAL(10, 2) columns with DECIMAL IN predicate and page index enabled must
    // fail explicitly before PredicateConverter::Convert instead of collapsing to AlwaysTrue.
    std::string dup_dec_path = PathUtil::JoinPath(dir_->Str(), "dup_decimal_col.parquet");
    auto dec_type = arrow::decimal128(10, 2);
    auto dup_dec_schema =
        arrow::schema({arrow::field("amount", dec_type), arrow::field("amount", dec_type)});
    std::shared_ptr<arrow::Array> d1 =
        arrow::ipc::internal::json::ArrayFromJSON(dec_type, R"(["1.00", "2.00"])").ValueOrDie();
    std::shared_ptr<arrow::Array> d2 =
        arrow::ipc::internal::json::ArrayFromJSON(dec_type, R"(["10.00", "20.00"])").ValueOrDie();
    auto dup_dec_arr = arrow::StructArray::Make({d1, d2}, dup_dec_schema->fields()).ValueOrDie();
    WriteArray(dup_dec_path, dup_dec_arr, dup_dec_schema, /*write_batch_size=*/1,
               /*enable_dictionary=*/false, /*max_row_group_length=*/2,
               /*max_page_size=*/1, /*enable_page_index=*/true);

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<InputStream> dec_input, fs_->Open(dup_dec_path));
    ASSERT_OK_AND_ASSIGN(int64_t dec_length, dec_input->Length());
    auto dec_stream =
        std::make_shared<ArrowInputStreamAdapter>(std::move(dec_input), dec_length, pool_);
    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<ParquetFileBatchReader> dup_dec_reader,
        ParquetFileBatchReader::Create(
            std::move(dec_stream), {{PARQUET_READ_ENABLE_PAGE_INDEX_FILTER, "true"}},
            /*batch_size=*/4,
            /*file_metadata=*/nullptr, /*storage_read_bytes=*/nullptr, pool_, std::nullopt));
    std::shared_ptr<Predicate> dec_in =
        PredicateBuilder::In(0, "amount", FieldType::DECIMAL, {Literal(Decimal(10, 2, 100))});
    ASSERT_NOK_WITH_MSG(
        dup_dec_reader->GetRowGroupCandidateRanges(/*expected_row_count=*/2, dec_in),
        "Multiple matches");
    ArrowSchema c_dec_schema;
    ASSERT_TRUE(
        arrow::ExportSchema(*arrow::schema({arrow::field("amount", dec_type)}), &c_dec_schema)
            .ok());
    ASSERT_NOK_WITH_MSG(dup_dec_reader->SetReadSchema(&c_dec_schema, dec_in, std::nullopt),
                        "Multiple matches");
    dup_dec_reader->Close();
}

TEST_F(ParquetFileBatchReaderTest, TestWideSchemaPredicateStatsPruning) {
    constexpr int32_t kNumCols = 256;
    constexpr int32_t kNumRowGroups = 4;
    constexpr int32_t kRowsPerGroup = 16;
    constexpr int32_t kProjectedCols = 32;
    constexpr int32_t kWarmReads = 1;

    std::vector<DataField> data_fields;
    data_fields.reserve(kNumCols);
    data_fields.emplace_back(0, arrow::field("k0", arrow::int64()));
    data_fields.emplace_back(1, arrow::field("k1", arrow::int64()));
    for (int32_t c = 2; c < kNumCols; ++c) {
        data_fields.emplace_back(c, arrow::field(fmt::format("c{}", c), arrow::int64()));
    }
    auto logical_schema = DataField::ConvertDataFieldsToArrowSchema(data_fields);
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::Schema> write_schema,
                         ParquetFieldIdConverter::AddParquetIdsFromPaimonIds(logical_schema));

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<OutputStream> out,
                         fs_->Create(file_path_, /*overwrite=*/true));
    ::parquet::WriterProperties::Builder writer_props_builder;
    writer_props_builder.write_batch_size(kRowsPerGroup);
    writer_props_builder.max_row_group_length(kRowsPerGroup);
    writer_props_builder.disable_dictionary();
    writer_props_builder.enable_write_page_index();
    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<ParquetFormatWriter> format_writer,
        ParquetFormatWriter::Create(out, write_schema, writer_props_builder.build(),
                                    DEFAULT_PARQUET_WRITER_MAX_MEMORY_USE, pool_));
    // Construct overlapping k0 and k1 ranges across row groups so neither predicate alone can
    // isolate RG 2:
    //   RG 0: k0 in [0..15],   k1 in [0..15]
    //   RG 1: k0 in [100..115], k1 in [100..115]  (matches k0 = 105)
    //   RG 2: k0 in [100..115], k1 in [200..215]  (matches k0 = 105 AND k1 = 205)
    //   RG 3: k0 in [300..315], k1 in [200..215]  (matches k1 = 205)
    for (int32_t rg = 0; rg < kNumRowGroups; ++rg) {
        const int64_t k0_base = (rg == 1 || rg == 2) ? 100 : static_cast<int64_t>(rg) * 100;
        const int64_t k1_base = (rg == 2 || rg == 3) ? 200 : static_cast<int64_t>(rg) * 100;
        arrow::Int64Builder k0_builder;
        arrow::Int64Builder k1_builder;
        ASSERT_TRUE(k0_builder.Reserve(kRowsPerGroup).ok());
        ASSERT_TRUE(k1_builder.Reserve(kRowsPerGroup).ok());
        for (int32_t local_r = 0; local_r < kRowsPerGroup; ++local_r) {
            k0_builder.UnsafeAppend(k0_base + local_r);
            k1_builder.UnsafeAppend(k1_base + local_r);
        }
        std::shared_ptr<arrow::Array> k0_array;
        std::shared_ptr<arrow::Array> k1_array;
        ASSERT_TRUE(k0_builder.Finish(&k0_array).ok());
        ASSERT_TRUE(k1_builder.Finish(&k1_array).ok());

        arrow::ArrayVector col_arrays;
        col_arrays.reserve(kNumCols);
        col_arrays.push_back(k0_array);
        col_arrays.push_back(k1_array);
        for (int32_t c = 2; c < kNumCols; ++c) {
            arrow::Int64Builder b;
            ASSERT_TRUE(b.Reserve(kRowsPerGroup).ok());
            for (int32_t local_r = 0; local_r < kRowsPerGroup; ++local_r) {
                int32_t r = rg * kRowsPerGroup + local_r;
                b.UnsafeAppend(static_cast<int64_t>(r) * 1000 + c);
            }
            std::shared_ptr<arrow::Array> arr;
            ASSERT_TRUE(b.Finish(&arr).ok());
            col_arrays.push_back(std::move(arr));
        }
        auto rg_struct = arrow::StructArray::Make(col_arrays, write_schema->fields()).ValueOrDie();
        auto c_array = std::make_unique<ArrowArray>();
        ASSERT_TRUE(arrow::ExportArray(*rg_struct, c_array.get()).ok());
        ASSERT_OK(format_writer->AddBatch(c_array.get()));
        ASSERT_OK(format_writer->Flush());
    }
    ASSERT_OK(format_writer->Finish());
    ASSERT_OK(out->Flush());
    ASSERT_OK(out->Close());

    arrow::FieldVector projected_fields;
    projected_fields.reserve(kProjectedCols);
    projected_fields.push_back(logical_schema->field(0));
    projected_fields.push_back(logical_schema->field(1));
    for (int32_t i = 2; i < kProjectedCols; ++i) {
        int32_t col_idx = 2 + ((i - 2) * (kNumCols - 2)) / (kProjectedCols - 2);
        projected_fields.push_back(logical_schema->field(col_idx));
    }
    auto read_schema = arrow::schema(projected_fields);

    auto cache = std::make_shared<paimon::test::CountingRoutingCache>(CacheKind::DATA_FILE_FOOTER,
                                                                      256 * 1024 * 1024);
    std::map<std::string, std::string> options = {
        {PARQUET_READ_ENABLE_PAGE_INDEX_FILTER, "true"},
        {PARQUET_READ_EXECUTOR_THREAD_COUNT, "0"},
    };

    // Target row in row group 2 (row 37).
    constexpr int32_t kTargetRow = 2 * kRowsPerGroup + 5;
    constexpr int64_t kTargetK0 = 105;
    constexpr int64_t kTargetK1 = 205;
    std::shared_ptr<Predicate> pred_k0 =
        PredicateBuilder::Equal(0, "k0", FieldType::BIGINT, Literal(kTargetK0));
    std::shared_ptr<Predicate> pred_k1 =
        PredicateBuilder::Equal(1, "k1", FieldType::BIGINT, Literal(kTargetK1));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> predicate,
                         PredicateBuilder::And({pred_k0, pred_k1}));

    // Verify k0 alone matches 2 row groups (RG 1 & RG 2) and k1 alone matches 2 row groups
    // (RG 2 & RG 3), proving both clauses of AND are required to isolate RG 2.
    for (const auto& single_pred : {pred_k0, pred_k1}) {
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<InputStream> input, fs_->Open(file_path_));
        ParquetReaderBuilder builder(options, /*batch_size=*/64);
        builder.WithMemoryPool(GetDefaultPool())->WithCache(cache);
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileBatchReader> reader, builder.Build(input));
        ArrowSchema c_read_schema;
        ASSERT_TRUE(arrow::ExportSchema(*read_schema, &c_read_schema).ok());
        ASSERT_OK(reader->SetReadSchema(&c_read_schema, single_pred, std::nullopt));
        ASSERT_OK_AND_ASSIGN(uint64_t rg_after, reader->GetReaderMetrics()->GetCounter(
                                                    ParquetMetrics::READ_ROW_GROUPS_AFTER_FILTER));
        ASSERT_EQ(2u, rg_after);
        reader->Close();
    }

    auto run_once = [&]() {
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<InputStream> input, fs_->Open(file_path_));
        ParquetReaderBuilder builder(options, /*batch_size=*/64);
        builder.WithMemoryPool(GetDefaultPool())->WithCache(cache);
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileBatchReader> reader, builder.Build(input));

        ArrowSchema c_read_schema;
        ASSERT_TRUE(arrow::ExportSchema(*read_schema, &c_read_schema).ok());
        ASSERT_OK(reader->SetReadSchema(&c_read_schema, predicate, std::nullopt));

        ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::ChunkedArray> result,
                             paimon::test::ReadResultCollector::CollectResult(reader.get()));
        ASSERT_TRUE(result);
        ASSERT_EQ(kRowsPerGroup, result->length());
        ASSERT_OK_AND_ASSIGN(uint64_t rg_total, reader->GetReaderMetrics()->GetCounter(
                                                    ParquetMetrics::READ_ROW_GROUPS_TOTAL));
        ASSERT_OK_AND_ASSIGN(uint64_t rg_after, reader->GetReaderMetrics()->GetCounter(
                                                    ParquetMetrics::READ_ROW_GROUPS_AFTER_FILTER));
        ASSERT_EQ(static_cast<uint64_t>(kNumRowGroups), rg_total);
        ASSERT_EQ(1u, rg_after);

        ASSERT_EQ(1, result->num_chunks());
        auto rows = std::dynamic_pointer_cast<arrow::StructArray>(result->chunk(0));
        ASSERT_TRUE(rows);
        ASSERT_EQ(kProjectedCols, rows->num_fields());
        auto k0_col = std::dynamic_pointer_cast<arrow::Int64Array>(rows->field(0));
        auto k1_col = std::dynamic_pointer_cast<arrow::Int64Array>(rows->field(1));
        ASSERT_TRUE(k0_col);
        ASSERT_TRUE(k1_col);
        ASSERT_EQ(kTargetK0, k0_col->Value(5));
        ASSERT_EQ(kTargetK1, k1_col->Value(5));
        for (int32_t i = 2; i < kProjectedCols; ++i) {
            int32_t col_idx = 2 + ((i - 2) * (kNumCols - 2)) / (kProjectedCols - 2);
            auto col = std::dynamic_pointer_cast<arrow::Int64Array>(rows->field(i));
            ASSERT_TRUE(col);
            ASSERT_EQ(static_cast<int64_t>(kTargetRow) * 1000 + col_idx, col->Value(5));
        }
        reader->Close();
    };

    // Cold read warms footer cache.
    ASSERT_NO_FATAL_FAILURE(run_once());
    const int64_t cold_supplier_calls = cache->SupplierCallCount();
    ASSERT_GE(cold_supplier_calls, 1);

    for (int32_t i = 0; i < kWarmReads; ++i) {
        ASSERT_NO_FATAL_FAILURE(run_once());
    }
    ASSERT_EQ(cold_supplier_calls, cache->SupplierCallCount());
}

}  // namespace paimon::parquet::test
