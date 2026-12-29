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
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

// Round-trip unit tests for the Vortex file format: write, then read back via vortex-ffi.

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstdlib>
#include <future>
#include <initializer_list>
#include <latch>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

#include "arrow/api.h"
#include "arrow/array/concatenate.h"
#include "arrow/c/bridge.h"
#include "arrow/ipc/json_simple.h"
#include "arrow/util/key_value_metadata.h"
#include "fmt/format.h"
#include "gtest/gtest.h"
#include "paimon/common/factories/io_hook.h"
#include "paimon/common/io/cache/lru_cache.h"
#include "paimon/common/predicate/predicate_filter.h"
#include "paimon/common/types/geospatial_type.h"
#include "paimon/common/utils/arrow/mem_utils.h"
#include "paimon/common/utils/arrow/status_utils.h"
#include "paimon/common/utils/checked_cast.h"
#include "paimon/common/utils/path_util.h"
#include "paimon/common/utils/scope_guard.h"
#include "paimon/core/deletionvectors/apply_deletion_vector_batch_reader.h"
#include "paimon/core/deletionvectors/bitmap_deletion_vector.h"
#include "paimon/data/timestamp.h"
#include "paimon/defs.h"
#include "paimon/format/cached_reader_builder.h"
#include "paimon/format/column_stats.h"
#include "paimon/format/file_format.h"
#include "paimon/format/file_format_factory.h"
#include "paimon/format/format_stats_extractor.h"
#include "paimon/format/format_writer.h"
#include "paimon/format/reader_builder.h"
#include "paimon/format/vortex/vortex_defs.h"
#include "paimon/format/vortex/vortex_file_batch_reader.h"
#include "paimon/format/vortex/vortex_format_writer.h"
#include "paimon/format/vortex/vortex_io_callbacks.h"
#include "paimon/format/writer_builder.h"
#include "paimon/fs/file_system.h"
#include "paimon/fs/local/local_file_system.h"
#include "paimon/memory/memory_pool.h"
#include "paimon/predicate/literal.h"
#include "paimon/predicate/predicate_builder.h"
#include "paimon/reader/batch_reader.h"
#include "paimon/reader/file_batch_reader.h"
#include "paimon/testing/utils/io_exception_helper.h"
#include "paimon/testing/utils/read_result_collector.h"
#include "paimon/testing/utils/testharness.h"
#include "paimon/utils/roaring_bitmap32.h"

namespace paimon::vortex::test {

class VortexFileFormatTest : public ::testing::Test {
 public:
    void SetUp() override {
        ASSERT_OK_AND_ASSIGN(format_,
                             FileFormatFactory::Get("vortex", {{"file.format", "vortex"}}));
        file_system_ = std::make_shared<LocalFileSystem>();
        directory_ = paimon::test::UniqueTestDirectory::Create();
        ASSERT_NE(directory_, nullptr);
        pool_ = GetDefaultPool();
        arrow_pool_ = GetArrowPool(pool_);
    }

    // Writes `array` (a struct array matching `schema`) to a Vortex file at `path`, pushing it in
    // `batch_size` slices exactly like the production write path does.
    Status WriteFile(const std::string& path, const std::shared_ptr<arrow::Schema>& schema,
                     const std::shared_ptr<arrow::Array>& array, int32_t batch_size) const {
        ::ArrowSchema ffi_schema = {};
        PAIMON_RETURN_NOT_OK_FROM_ARROW(arrow::ExportSchema(*schema, &ffi_schema));
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<WriterBuilder> writer_builder,
                               format_->CreateWriterBuilder(&ffi_schema, batch_size));
        writer_builder->WithMemoryPool(pool_);
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<OutputStream> output,
                               file_system_->Create(path, /*overwrite=*/false));
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<FormatWriter> writer,
                               writer_builder->Build(output, "zstd"));
        for (int64_t offset = 0; offset < array->length(); offset += batch_size) {
            std::shared_ptr<arrow::Array> slice = array->Slice(offset, batch_size);
            ::ArrowArray ffi_array = {};
            PAIMON_RETURN_NOT_OK_FROM_ARROW(arrow::ExportArray(*slice, &ffi_array));
            PAIMON_RETURN_NOT_OK(writer->AddBatch(&ffi_array));
        }
        PAIMON_RETURN_NOT_OK(writer->Finish());
        return output->Close();
    }

    // Reads the whole Vortex file at `path` back as a single concatenated struct array, checking
    // the reported row count and that no batch exceeds the configured batch size.
    Result<std::shared_ptr<arrow::Array>> ReadFile(const std::string& path,
                                                   const std::shared_ptr<arrow::Schema>& schema,
                                                   int32_t batch_size,
                                                   uint64_t expected_row_count) const {
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<ReaderBuilder> reader_builder,
                               format_->CreateReaderBuilder(batch_size));
        reader_builder->WithMemoryPool(pool_);
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<InputStream> input, file_system_->Open(path));
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<FileBatchReader> reader,
                               reader_builder->Build(input));
        ::ArrowSchema ffi_schema = {};
        PAIMON_RETURN_NOT_OK_FROM_ARROW(arrow::ExportSchema(*schema, &ffi_schema));
        PAIMON_RETURN_NOT_OK(reader->SetReadSchema(&ffi_schema, /*predicate=*/nullptr,
                                                   /*selection_bitmap=*/std::nullopt));
        PAIMON_ASSIGN_OR_RAISE(uint64_t total_rows, reader->GetNumberOfRows());
        if (total_rows != expected_row_count) {
            return Status::Invalid("unexpected Vortex row count");
        }

        std::vector<std::shared_ptr<arrow::Array>> batches;
        uint64_t rows_seen = 0;
        while (true) {
            PAIMON_ASSIGN_OR_RAISE(BatchReader::ReadBatch batch, reader->NextBatch());
            if (BatchReader::IsEofBatch(batch)) {
                break;
            }
            PAIMON_RETURN_NOT_OK(paimon::test::ReadResultCollector::CheckBatchOffset(batch));
            PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(
                std::shared_ptr<arrow::Array> arrow_batch,
                arrow::ImportArray(batch.first.get(), batch.second.get()));
            if (arrow_batch->length() > batch_size) {
                return Status::Invalid("Vortex read batch exceeds configured batch size");
            }
            rows_seen += static_cast<uint64_t>(arrow_batch->length());
            batches.push_back(std::move(arrow_batch));
        }
        if (rows_seen != expected_row_count) {
            return Status::Invalid("Vortex batches do not contain all rows");
        }
        PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(std::shared_ptr<arrow::Array> result,
                                          arrow::Concatenate(batches, arrow_pool_.get()));
        return result;
    }

    void AssertReadWithBatchSizes(const std::string& path,
                                  const std::shared_ptr<arrow::Schema>& schema,
                                  const std::shared_ptr<arrow::Array>& expected,
                                  std::initializer_list<int32_t> batch_sizes) const {
        for (int32_t batch_size : batch_sizes) {
            SCOPED_TRACE("batch_size=" + std::to_string(batch_size));
            ASSERT_OK_AND_ASSIGN(
                std::shared_ptr<arrow::Array> actual,
                ReadFile(path, schema, batch_size,
                         /*expected_row_count=*/static_cast<uint64_t>(expected->length())));
            ASSERT_TRUE(actual->Equals(expected)) << actual->ToString() << "\nvs\n"
                                                  << expected->ToString();
        }
    }

    Result<std::unique_ptr<FileBatchReader>> CreatePredicateReader(
        const std::string& path, const std::shared_ptr<arrow::Schema>& schema,
        const std::shared_ptr<Predicate>& predicate, const std::string& max_values) const {
        std::map<std::string, std::string> options = {{"file.format", "vortex"}};
        if (!max_values.empty()) {
            options.emplace(kVortexReadInPushdownMaxValues, max_values);
        }
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<FileFormat> format,
                               FileFormatFactory::Get("vortex", options));
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<ReaderBuilder> builder,
                               format->CreateReaderBuilder(/*batch_size=*/2));
        builder->WithMemoryPool(pool_);
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<InputStream> input, file_system_->Open(path));
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<FileBatchReader> reader, builder->Build(input));
        ::ArrowSchema ffi_schema = {};
        PAIMON_RETURN_NOT_OK_FROM_ARROW(arrow::ExportSchema(*schema, &ffi_schema));
        PAIMON_RETURN_NOT_OK(
            reader->SetReadSchema(&ffi_schema, predicate, /*selection_bitmap=*/std::nullopt));
        return reader;
    }

    // This is the native file reader, before the SDK residual predicate. A declined membership
    // predicate intentionally returns a superset, including null rows, for the caller to filter.
    Result<std::vector<uint64_t>> CollectNativeRowIds(
        std::unique_ptr<FileBatchReader> reader) const {
        std::vector<uint64_t> row_ids;
        while (true) {
            PAIMON_ASSIGN_OR_RAISE(BatchReader::ReadBatch batch, reader->NextBatch());
            if (BatchReader::IsEofBatch(batch)) {
                break;
            }
            PAIMON_RETURN_NOT_OK(paimon::test::ReadResultCollector::CheckBatchOffset(batch));
            PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(
                std::shared_ptr<arrow::Array> array,
                arrow::ImportArray(batch.first.get(), batch.second.get()));
            for (int64_t i = 0; i < array->length(); ++i) {
                PAIMON_ASSIGN_OR_RAISE(uint64_t row_id,
                                       reader->GetPreviousBatchFileRowId(static_cast<uint64_t>(i)));
                row_ids.push_back(row_id);
            }
        }
        return row_ids;
    }

    // Verify both native candidates and the real SDK residual predicate against an independent
    // expected result. Every returned field is also checked against the source physical row.
    void AssertNativeAndResidualRows(std::unique_ptr<FileBatchReader> reader,
                                     const std::shared_ptr<Predicate>& predicate,
                                     const std::shared_ptr<arrow::Array>& source,
                                     const std::vector<uint64_t>& expected_candidates,
                                     const std::vector<uint64_t>& expected_matches) const {
        const auto residual = std::dynamic_pointer_cast<PredicateFilter>(predicate);
        ASSERT_NE(residual, nullptr);
        const auto& source_rows = checked_cast<const arrow::StructArray&>(*source);
        std::vector<uint64_t> candidates;
        std::vector<uint64_t> matches;
        while (true) {
            ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::Array> array, ReadNextBatch(reader.get()));
            if (array == nullptr) {
                break;
            }
            ASSERT_TRUE(array->ValidateFull().ok());
            const auto& rows = checked_cast<const arrow::StructArray&>(*array);
            ASSERT_EQ(rows.num_fields(), source_rows.num_fields());
            ASSERT_OK_AND_ASSIGN(std::vector<char> mask, residual->Test(*array, arrow_pool_.get()));
            ASSERT_EQ(mask.size(), static_cast<size_t>(array->length()));
            for (int64_t i = 0; i < array->length(); ++i) {
                ASSERT_OK_AND_ASSIGN(uint64_t row_id,
                                     reader->GetPreviousBatchFileRowId(static_cast<uint64_t>(i)));
                ASSERT_LT(row_id, static_cast<uint64_t>(source->length()));
                candidates.push_back(row_id);
                for (int32_t field = 0; field < rows.num_fields(); ++field) {
                    const auto actual = rows.field(field)->GetScalar(i);
                    const auto expected =
                        source_rows.field(field)->GetScalar(static_cast<int64_t>(row_id));
                    ASSERT_TRUE(actual.ok());
                    ASSERT_TRUE(expected.ok());
                    ASSERT_TRUE(actual.ValueOrDie()->Equals(*expected.ValueOrDie()));
                }
                if (mask[i] != 0) {
                    matches.push_back(row_id);
                }
            }
        }
        ASSERT_EQ(candidates, expected_candidates);
        ASSERT_EQ(matches, expected_matches);
    }

    static std::shared_ptr<arrow::Schema> ReaderTestSchema() {
        return arrow::schema(
            {arrow::field("id", arrow::int32(), false), arrow::field("name", arrow::utf8())});
    }

    Result<std::string> WriteReaderTestFile() const {
        const std::shared_ptr<arrow::Schema> schema = ReaderTestSchema();
        PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(
            std::shared_ptr<arrow::Array> data,
            arrow::ipc::internal::json::ArrayFromJSON(
                arrow::struct_(schema->fields()),
                R"([[0,"zero"],[1,null],[2,"two"],[3,"three"],[4,null],[5,"five"]])"));
        const std::string path = PathUtil::JoinPath(directory_->Str(), "reader.vortex");
        PAIMON_RETURN_NOT_OK(WriteFile(path, schema, data, /*batch_size=*/2));
        return path;
    }

    Result<std::unique_ptr<FileBatchReader>> CreateReader(
        const std::string& path, int32_t batch_size = 2,
        std::optional<uint32_t> workers = std::nullopt) const {
        std::shared_ptr<FileFormat> format = format_;
        if (workers.has_value()) {
            PAIMON_ASSIGN_OR_RAISE(
                format, FileFormatFactory::Get("vortex",
                                               {{kVortexWorkerThreads, std::to_string(*workers)}}));
        }
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<ReaderBuilder> builder,
                               format->CreateReaderBuilder(batch_size));
        builder->WithMemoryPool(pool_);
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<InputStream> input, file_system_->Open(path));
        return builder->Build(input);
    }

    Status ConfigureReader(FileBatchReader* reader, const std::shared_ptr<arrow::Schema>& schema,
                           const std::shared_ptr<Predicate>& predicate = nullptr,
                           const std::optional<RoaringBitmap32>& selection = std::nullopt) const {
        ::ArrowSchema ffi_schema = {};
        PAIMON_RETURN_NOT_OK_FROM_ARROW(arrow::ExportSchema(*schema, &ffi_schema));
        ScopeGuard release_schema([&ffi_schema]() {
            if (ffi_schema.release != nullptr) {
                ffi_schema.release(&ffi_schema);
            }
        });
        return reader->SetReadSchema(&ffi_schema, predicate, selection);
    }

    Result<std::shared_ptr<arrow::Array>> ReadNextBatch(FileBatchReader* reader) const {
        PAIMON_ASSIGN_OR_RAISE(BatchReader::ReadBatch batch, reader->NextBatch());
        if (BatchReader::IsEofBatch(batch)) {
            return std::shared_ptr<arrow::Array>();
        }
        PAIMON_RETURN_NOT_OK(paimon::test::ReadResultCollector::CheckBatchOffset(batch));
        PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(
            std::shared_ptr<arrow::Array> array,
            arrow::ImportArray(batch.first.get(), batch.second.get()));
        return array;
    }

 protected:
    void CheckUnfinishedWriterReleasesBatchesAndOutput();

    std::shared_ptr<FileFormat> format_;
    std::shared_ptr<LocalFileSystem> file_system_;
    std::unique_ptr<paimon::test::UniqueTestDirectory> directory_;
    std::shared_ptr<MemoryPool> pool_;
    std::shared_ptr<arrow::MemoryPool> arrow_pool_;
};

namespace {

// Record callback I/O without serializing the underlying reads.
class ReadAtTrackingInputStream : public InputStream {
 public:
    explicit ReadAtTrackingInputStream(std::shared_ptr<InputStream> input,
                                       std::function<void()> on_close = {})
        : input_(std::move(input)), on_close_(std::move(on_close)) {}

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
        RecordRead(offset, size);
        return input_->Read(buffer, size, offset);
    }
    void ReadAsync(char* buffer, int64_t size, int64_t offset,
                   std::function<void(Status)>&& callback) override {
        RecordRead(offset, size);
        input_->ReadAsync(buffer, size, offset, std::move(callback));
    }
    Result<std::string> GetUri() const override {
        return input_->GetUri();
    }
    Result<int64_t> Length() const override {
        return input_->Length();
    }
    Status Close() override {
        Status status = input_->Close();
        if (on_close_) {
            on_close_();
        }
        return status;
    }
    void ClearReadAtRanges() {
        std::lock_guard<std::mutex> lock(mutex_);
        read_at_ranges_.clear();
    }
    std::vector<std::pair<int64_t, int64_t>> GetReadAtRanges() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return read_at_ranges_;
    }

 private:
    void RecordRead(int64_t offset, int64_t size) {
        std::lock_guard<std::mutex> lock(mutex_);
        read_at_ranges_.emplace_back(offset, size);
    }

    std::shared_ptr<InputStream> input_;
    std::function<void()> on_close_;
    mutable std::mutex mutex_;
    std::vector<std::pair<int64_t, int64_t>> read_at_ranges_;
};

// Blocks inside Write() until the test releases it, so a callback can be held in flight.
class BlockingOutputStream : public OutputStream {
 public:
    Status Close() override {
        return Status::OK();
    }
    Result<int64_t> Write(const char* buffer, int64_t size) override {
        std::unique_lock<std::mutex> lock(mutex_);
        ++writes_;
        cv_.notify_all();
        cv_.wait(lock, [this] { return released_; });
        return size;
    }
    Status Flush() override {
        return Status::OK();
    }
    Result<int64_t> GetPos() const override {
        return 0;
    }
    Result<std::string> GetUri() const override {
        return std::string("blocking://test");
    }

    bool WaitForWrite() {
        std::unique_lock<std::mutex> lock(mutex_);
        return cv_.wait_for(lock, std::chrono::seconds(5), [this] { return writes_ != 0; });
    }

    void Release() {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            released_ = true;
        }
        cv_.notify_all();
    }
    int32_t writes() const {
        return writes_.load();
    }

 private:
    std::mutex mutex_;
    std::condition_variable cv_;
    bool released_ = false;
    std::atomic<int32_t> writes_{0};
};

}  // namespace

TEST_F(VortexFileFormatTest, AbortWaitsForTheInFlightWriteCallback) {
    auto stream = std::make_shared<BlockingOutputStream>();
    const auto schema = arrow::schema({arrow::field("id", arrow::int64(), /*nullable=*/false)});
    VortexWriteOptions options;
    options.edition = kDefaultVortexWriteEdition;
    options.worker_threads = 2;
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<VortexFormatWriter> writer,
                         VortexFormatWriter::Create(stream, schema, options, arrow_pool_));
    ScopeGuard unblock([&] { stream->Release(); });
    ASSERT_TRUE(stream->WaitForWrite());
    std::promise<void> started;
    auto abort = std::async(std::launch::async, [writer = std::move(writer), &started]() mutable {
        started.set_value();
        writer.reset();
    });
    started.get_future().wait();
    EXPECT_EQ(abort.wait_for(std::chrono::milliseconds(50)), std::future_status::timeout);
    stream->Release();
    unblock.Release();
    abort.get();
    EXPECT_EQ(stream->writes(), 1);
}

TEST_F(VortexFileFormatTest, UnfinishedWriterReleasesBatchesAndOutputBeforeReturning) {
    // Re-exec so the zero-worker case cannot reuse threads started by another test.
    ::testing::FLAGS_gtest_death_test_style = "threadsafe";
    ASSERT_EXIT(
        {
            CheckUnfinishedWriterReleasesBatchesAndOutput();
            directory_.reset();
            std::exit(HasFailure() ? EXIT_FAILURE : EXIT_SUCCESS);
        },
        ::testing::ExitedWithCode(EXIT_SUCCESS), "");
}

void VortexFileFormatTest::CheckUnfinishedWriterReleasesBatchesAndOutput() {
    ASSERT_EQ(0u, vx_runtime_worker_count());
    constexpr int32_t kBatches = 8;
    constexpr int32_t kRowsPerBatch = 4096;
    const auto schema = arrow::schema({arrow::field("id", arrow::int64(), /*nullable=*/false)});
    for (uint32_t workers : {0, 2}) {
        SCOPED_TRACE(workers);
        auto released = std::make_shared<std::atomic<int32_t>>(0);
        const std::string path =
            PathUtil::JoinPath(directory_->Str(), fmt::format("abort-{}", workers));
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<OutputStream> output,
                             file_system_->Create(path, /*overwrite=*/false));
        std::weak_ptr<OutputStream> output_ref(output);
        VortexWriteOptions options;
        options.edition = kDefaultVortexWriteEdition;
        options.worker_threads = workers;
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<VortexFormatWriter> writer,
                             VortexFormatWriter::Create(output, schema, options, arrow_pool_));
        ASSERT_EQ(workers, vx_runtime_worker_count());
        for (int32_t batch = 0; batch < kBatches; ++batch) {
            arrow::Int64Builder builder;
            ASSERT_TRUE(builder.Reserve(kRowsPerBatch).ok());
            for (int32_t row = 0; row < kRowsPerBatch; ++row) {
                builder.UnsafeAppend((row + int64_t{1}) * (row + 31) + batch);
            }
            auto values = builder.Finish();
            ASSERT_TRUE(values.ok()) << values.status().ToString();
            auto rows = arrow::StructArray::Make({*values}, schema->fields());
            ASSERT_TRUE(rows.ok()) << rows.status().ToString();
            ::ArrowArray exported{};
            ASSERT_TRUE(arrow::ExportArray(**rows, &exported).ok());
            const std::shared_ptr<void> lifetime(nullptr, [released](void*) { ++*released; });
            ASSERT_OK(AddArrowArrayLifetime(&exported, nullptr, lifetime));
            ASSERT_OK(writer->AddBatch(&exported));
        }
        output.reset();
        writer.reset();
        EXPECT_EQ(released->load(), kBatches);
        EXPECT_TRUE(output_ref.expired());
    }
}

// MAP hits `unimplemented!` in Vortex, whose panic would abort across the FFI boundary.
TEST_F(VortexFileFormatTest, WriterBuilderRejectsUnsupportedTypes) {
    const std::vector<std::shared_ptr<arrow::Field>> unsupported = {
        arrow::field("m", arrow::map(arrow::utf8(), arrow::int32())),
        arrow::field(
            "r", arrow::struct_({arrow::field("m", arrow::map(arrow::utf8(), arrow::int32()))}))};
    for (const std::shared_ptr<arrow::Field>& field : unsupported) {
        std::string path = PathUtil::JoinPath(directory_->Str(), "unsupported.vortex");
        std::shared_ptr<arrow::Schema> schema = arrow::schema({field});
        ::ArrowSchema ffi_schema = {};
        ASSERT_TRUE(arrow::ExportSchema(*schema, &ffi_schema).ok());
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<WriterBuilder> writer_builder,
                             format_->CreateWriterBuilder(&ffi_schema, /*batch_size=*/2));
        writer_builder->WithMemoryPool(pool_);
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<OutputStream> output,
                             file_system_->Create(path, /*overwrite=*/true));
        ASSERT_NOK_WITH_MSG(writer_builder->Build(output, "zstd"),
                            "Vortex file format does not support type MAP");
    }
}

// Vortex keeps the timezone the writer stored while the read schema asks for another one; the
// instants must survive at the top level and inside nested columns.
TEST_F(VortexFileFormatTest, ReadRetypesStoredTimestampTimezone) {
    std::string path = PathUtil::JoinPath(directory_->Str(), "timezone.vortex");
    auto fields = [](const std::string& tz) {
        auto timestamp = arrow::timestamp(arrow::TimeUnit::MILLI, tz);
        return arrow::FieldVector{
            arrow::field("ts", timestamp),
            arrow::field("r", arrow::struct_({arrow::field("ts", timestamp)})),
            arrow::field("l", arrow::list(arrow::field("element", timestamp)))};
    };
    std::shared_ptr<arrow::Schema> schema = arrow::schema(fields("UTC"));
    std::shared_ptr<arrow::Array> written =
        arrow::ipc::internal::json::ArrayFromJSON(
            arrow::struct_(fields("UTC")),
            R"([[1700000000000,{"ts":1700000000000},[1700000000000,null]]])")
            .ValueOrDie();
    ASSERT_OK(WriteFile(path, schema, written, /*batch_size=*/1));

    const std::string wanted_tz = "Asia/Shanghai";
    std::shared_ptr<arrow::Schema> read_schema = arrow::schema(fields(wanted_tz));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::Array> actual,
                         ReadFile(path, read_schema, /*batch_size=*/1, /*expected_row_count=*/1));
    ASSERT_TRUE(actual->type()->Equals(arrow::struct_(fields(wanted_tz))))
        << actual->type()->ToString();

    const auto& row = checked_cast<const arrow::StructArray&>(*actual);
    const auto& top = checked_cast<const arrow::TimestampArray&>(*row.field(0));
    ASSERT_FALSE(top.IsNull(0));
    ASSERT_EQ(top.Value(0), 1700000000000);
    const auto& nested = checked_cast<const arrow::StructArray&>(*row.field(1));
    ASSERT_EQ(checked_cast<const arrow::TimestampArray&>(*nested.field(0)).Value(0), 1700000000000);
    const auto& list = checked_cast<const arrow::ListArray&>(*row.field(2));
    const auto& values = checked_cast<const arrow::TimestampArray&>(*list.values());
    ASSERT_EQ(values.Value(0), 1700000000000);
    ASSERT_TRUE(values.IsNull(1));
}

// Java's LTZ schema and predicate literals use UTC. Normalize only the timezone metadata;
// changing the integer timestamps here would change the instants being stored.
TEST_F(VortexFileFormatTest, WriterNormalizesTimestampTimezonesAcrossPrecisions) {
    const std::vector<arrow::TimeUnit::type> units = {
        arrow::TimeUnit::SECOND, arrow::TimeUnit::MILLI, arrow::TimeUnit::MICRO,
        arrow::TimeUnit::NANO};
    const std::string json =
        R"([[-1000001,-1000001,-1000001],[-1,-1,-1],[null,null,0],[0,0,0],[1,1,1],[123456789,123456789,123456789]])";
    const std::vector<std::string> zones = {"Asia/Shanghai", "America/New_York"};
    for (const std::string& zone : zones) {
        for (arrow::TimeUnit::type unit : units) {
            SCOPED_TRACE(fmt::format("zone={}, unit={}", zone, static_cast<int32_t>(unit)));
            const auto make_schema = [unit](const std::string& timezone) {
                const auto metadata = arrow::key_value_metadata({"timestamp-tag"}, {"retained"});
                return arrow::schema(
                    {arrow::field("plain", arrow::timestamp(unit), true, metadata),
                     arrow::field("ltz", arrow::timestamp(unit, timezone), true, metadata),
                     arrow::field("utc", arrow::timestamp(unit, "UTC"), false, metadata)},
                    metadata);
            };
            const auto schema = make_schema(zone);
            const auto original_schema = make_schema(zone);
            const auto utc_schema = make_schema("UTC");
            std::shared_ptr<arrow::Array> written =
                arrow::ipc::internal::json::ArrayFromJSON(arrow::struct_(schema->fields()), json)
                    .ValueOrDie();
            std::shared_ptr<arrow::Array> expected_utc =
                arrow::ipc::internal::json::ArrayFromJSON(arrow::struct_(utc_schema->fields()),
                                                          json)
                    .ValueOrDie();
            const std::string path =
                PathUtil::JoinPath(directory_->Str(), fmt::format("timezone-{}-{}.vortex",
                                                                  zone.substr(zone.find('/') + 1),
                                                                  static_cast<int32_t>(unit)));
            ASSERT_OK(WriteFile(path, schema, written, /*batch_size=*/2));
            ASSERT_TRUE(schema->Equals(*original_schema, /*check_metadata=*/true));
            ASSERT_TRUE(written->type()->Equals(arrow::struct_(original_schema->fields()),
                                                /*check_metadata=*/true));

            ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileBatchReader> reader, CreateReader(path));
            ASSERT_OK_AND_ASSIGN(std::unique_ptr<::ArrowSchema> file_schema,
                                 reader->GetFileSchema());
            std::shared_ptr<arrow::Schema> stored_schema =
                arrow::ImportSchema(file_schema.get()).ValueOrDie();
            ASSERT_TRUE(stored_schema->Equals(*utc_schema)) << stored_schema->ToString();
            ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::Array> actual_utc,
                                 ReadFile(path, utc_schema, /*batch_size=*/2,
                                          /*expected_row_count=*/6));
            ASSERT_TRUE(actual_utc->Equals(expected_utc));
            ASSERT_TRUE(actual_utc->type()->Equals(expected_utc->type(), /*check_metadata=*/true));
            ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::Array> actual_local,
                                 ReadFile(path, schema, /*batch_size=*/3,
                                          /*expected_row_count=*/6));
            ASSERT_TRUE(actual_local->Equals(written));
            ASSERT_TRUE(actual_local->type()->Equals(written->type(), /*check_metadata=*/true));
        }
    }
}

TEST_F(VortexFileFormatTest, WriterNormalizesNestedTimestampTimezones) {
    const auto make_schema = [](bool utc) {
        const auto metadata = arrow::key_value_metadata({"nested-tag"}, {"retained"});
        const auto local_millis =
            arrow::timestamp(arrow::TimeUnit::MILLI, utc ? "UTC" : "Asia/Shanghai");
        const auto local_nanos =
            arrow::timestamp(arrow::TimeUnit::NANO, utc ? "UTC" : "America/New_York");
        const auto local_seconds =
            arrow::timestamp(arrow::TimeUnit::SECOND, utc ? "UTC" : "America/New_York");
        return arrow::schema(
            {arrow::field(
                 "r",
                 arrow::struct_(
                     {arrow::field("ts", local_millis, false, metadata),
                      arrow::field("plain", arrow::timestamp(arrow::TimeUnit::MICRO), true,
                                   metadata),
                      arrow::field("l",
                                   arrow::list(arrow::field("item", local_nanos, true, metadata)),
                                   true, metadata)}),
                 false, metadata),
             arrow::field(
                 "f",
                 arrow::fixed_size_list(arrow::field("item", local_seconds, true, metadata), 2),
                 true, metadata)},
            metadata);
    };
    const auto schema = make_schema(/*utc=*/false);
    const auto original_schema = make_schema(/*utc=*/false);
    const auto utc_schema = make_schema(/*utc=*/true);
    const std::string json = R"([
        [{"ts":-1,"plain":-1000001,"l":[-1,null,123456789]},[-1,0]],
        [{"ts":-2,"plain":null,"l":null},null],
        [{"ts":0,"plain":null,"l":[]},[1,null]],
        [{"ts":1,"plain":1,"l":[0]},[null,-1000001]]
    ])";
    std::shared_ptr<arrow::Array> written =
        arrow::ipc::internal::json::ArrayFromJSON(arrow::struct_(schema->fields()), json)
            .ValueOrDie();
    std::shared_ptr<arrow::Array> expected_utc =
        arrow::ipc::internal::json::ArrayFromJSON(arrow::struct_(utc_schema->fields()), json)
            .ValueOrDie();
    const std::string path = PathUtil::JoinPath(directory_->Str(), "nested-timezones.vortex");
    ASSERT_OK(WriteFile(path, schema, written, /*batch_size=*/2));
    ASSERT_TRUE(schema->Equals(*original_schema, /*check_metadata=*/true));
    ASSERT_TRUE(written->type()->Equals(arrow::struct_(original_schema->fields()),
                                        /*check_metadata=*/true));

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileBatchReader> reader, CreateReader(path));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<::ArrowSchema> file_schema, reader->GetFileSchema());
    std::shared_ptr<arrow::Schema> stored_schema =
        arrow::ImportSchema(file_schema.get()).ValueOrDie();
    ASSERT_TRUE(stored_schema->Equals(*utc_schema)) << stored_schema->ToString();
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::Array> actual_utc,
                         ReadFile(path, utc_schema, /*batch_size=*/3, /*expected_row_count=*/4));
    ASSERT_TRUE(actual_utc->Equals(expected_utc));
    ASSERT_TRUE(actual_utc->type()->Equals(expected_utc->type(), /*check_metadata=*/true));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::Array> actual_local,
                         ReadFile(path, schema, /*batch_size=*/1, /*expected_row_count=*/4));
    ASSERT_TRUE(actual_local->Equals(written));
    ASSERT_TRUE(actual_local->type()->Equals(written->type(), /*check_metadata=*/true));
}

// Use the native file reader so an SDK residual filter cannot hide declined LTZ pushdown.
TEST_F(VortexFileFormatTest, NormalizedTimestampTimezoneSupportsNativePredicates) {
    const auto schema = arrow::schema(
        {arrow::field("ltz", arrow::timestamp(arrow::TimeUnit::MILLI, "Asia/Shanghai"))});
    std::shared_ptr<arrow::Array> written =
        arrow::ipc::internal::json::ArrayFromJSON(arrow::struct_(schema->fields()),
                                                  R"([[-1001],[-1],[null],[0],[1],[1000]])")
            .ValueOrDie();
    const std::string path = PathUtil::JoinPath(directory_->Str(), "timezone-predicates.vortex");
    ASSERT_OK(WriteFile(path, schema, written, /*batch_size=*/2));
    const auto predicate = PredicateBuilder::Equal(0, "ltz", FieldType::TIMESTAMP,
                                                   Literal(Timestamp::FromEpochMillis(-1)));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileBatchReader> reader,
                         CreatePredicateReader(path, schema, predicate, /*max_values=*/""));
    AssertNativeAndResidualRows(std::move(reader), predicate, written, {1}, {1});
}

TEST_F(VortexFileFormatTest, WriteThenRead) {
    std::string path = PathUtil::JoinPath(directory_->Str(), "data.vortex");
    arrow::FieldVector fields = {arrow::field("id", arrow::int32(), false),
                                 arrow::field("name", arrow::utf8())};
    std::shared_ptr<arrow::Schema> schema = arrow::schema(fields);
    std::shared_ptr<arrow::Array> expected =
        arrow::ipc::internal::json::ArrayFromJSON(
            arrow::struct_(fields), R"([[1,"one"],[2,null],[3,"three"],[4,"four"],[5,"five"]])")
            .ValueOrDie();

    ASSERT_OK(WriteFile(path, schema, expected, /*batch_size=*/2));
    AssertReadWithBatchSizes(path, schema, expected, {1, 2, 3, 5, 8});
}

TEST_F(VortexFileFormatTest, WritersAndReadersShareRuntimeWorkersInSameProcess) {
    // Clear the shared worker count so earlier tests cannot mask the writer growing the pool.
    vx_runtime_set_worker_threads(0);
    ASSERT_EQ(0u, vx_runtime_worker_count());
    const auto schema = ReaderTestSchema();
    const std::shared_ptr<arrow::Array> data =
        arrow::ipc::internal::json::ArrayFromJSON(arrow::struct_(schema->fields()),
                                                  R"([[1,"one"],[2,null],[3,"three"]])")
            .ValueOrDie();
    uint32_t expected_workers = 8;
    ASSERT_OK_AND_ASSIGN(format_,
                         FileFormatFactory::Get(
                             "vortex", {{kVortexWorkerThreads, std::to_string(expected_workers)}}));
    const std::string path =
        PathUtil::JoinPath(directory_->Str(), std::to_string(expected_workers));
    ASSERT_OK(WriteFile(path, schema, data, /*batch_size=*/2));
    ASSERT_EQ(expected_workers, vx_runtime_worker_count());

    ASSERT_OK_AND_ASSIGN(format_, FileFormatFactory::Get("vortex", {{kVortexWorkerThreads, "0"}}));
    AssertReadWithBatchSizes(path, schema, data, {2});
    ASSERT_EQ(expected_workers, vx_runtime_worker_count());
}

TEST_F(VortexFileFormatTest, WriteEditionOption) {
    const arrow::FieldVector fields = {arrow::field("id", arrow::int32(), false)};
    const std::shared_ptr<arrow::Schema> schema = arrow::schema(fields);
    const std::shared_ptr<arrow::Array> expected =
        arrow::ipc::internal::json::ArrayFromJSON(arrow::struct_(fields), R"([[1],[2],[3]])")
            .ValueOrDie();
    const std::string default_path = PathUtil::JoinPath(directory_->Str(), "default.vortex");
    ASSERT_OK(WriteFile(default_path, schema, expected, /*batch_size=*/2));

    ASSERT_OK_AND_ASSIGN(
        format_, FileFormatFactory::Get("vortex", {{kVortexWriteEdition, "core2026.08.3"}}));
    const std::string newer_path = PathUtil::JoinPath(directory_->Str(), "newer.vortex");
    ASSERT_OK(WriteFile(newer_path, schema, expected, /*batch_size=*/2));
    std::string default_bytes;
    std::string newer_bytes;
    ASSERT_OK(file_system_->ReadFile(default_path, &default_bytes));
    ASSERT_OK(file_system_->ReadFile(newer_path, &newer_bytes));
    ASSERT_TRUE(default_bytes != newer_bytes);
    AssertReadWithBatchSizes(default_path, schema, expected, {2});
    AssertReadWithBatchSizes(newer_path, schema, expected, {2});

    ASSERT_OK_AND_ASSIGN(
        format_, FileFormatFactory::Get("vortex", {{kVortexWriteEdition, "core1999.01.0"}}));
    ASSERT_NOK_WITH_MSG(WriteFile(PathUtil::JoinPath(directory_->Str(), "invalid.vortex"), schema,
                                  expected, /*batch_size=*/2),
                        "Unknown Vortex edition: core1999.01.0");
}

TEST_F(VortexFileFormatTest, WriteColumnOptions) {
    const auto fields = arrow::FieldVector{arrow::field("id", arrow::int32()),
                                           arrow::field("message.body", arrow::list(arrow::utf8())),
                                           arrow::field("extra", arrow::utf8())};
    const auto schema = arrow::schema(fields);
    const auto data = arrow::ipc::internal::json::ArrayFromJSON(
                          arrow::struct_(fields), R"([[1,["one"],"a"],[2,null,"b"],[3,[],null]])")
                          .ValueOrDie();
    const std::map<std::string, std::string> options = {
        {kVortexWriteEdition, "core2026.08.3"},
        {Options::FILE_COMPRESSION_ZSTD_LEVEL, "3"},
        {"vortex.write.column.message.body.compression", "ZSTD"},
        {"vortex.write.column.message.body.file-statistics-enabled", "false"},
        {"vortex.write.column.message.body.zone-statistics-enabled", "false"},
        {"vortex.write.column.message.body.row-block-size", "1"},
        {"vortex.write.column.message.body.data-block-target-bytes", "64 kb"},
        {"vortex.write.column.extra.compression", "none"},
        {"vortex.write.column.extra.row-block-size", "2"}};
    ASSERT_OK_AND_ASSIGN(format_, FileFormatFactory::Get("vortex", options));
    const std::string path = PathUtil::JoinPath(directory_->Str(), "columns.vortex");
    ASSERT_OK(WriteFile(path, schema, data, /*batch_size=*/2));
    AssertReadWithBatchSizes(path, schema, data, {1, 2});

    // A partial write receives the same table options even when it only writes id.
    const auto id_schema = arrow::schema({fields.front()});
    const auto ids = arrow::ipc::internal::json::ArrayFromJSON(arrow::struct_(id_schema->fields()),
                                                               R"([[1],[2],[3]])")
                         .ValueOrDie();
    const std::string id_path = PathUtil::JoinPath(directory_->Str(), "id.vortex");
    ASSERT_OK(WriteFile(id_path, id_schema, ids, /*batch_size=*/2));
    AssertReadWithBatchSizes(id_path, id_schema, ids, {1, 2});
}

TEST_F(VortexFileFormatTest, NestedColumnOptionsRoundTripWithProjectionAndSelection) {
    const auto item =
        arrow::struct_({arrow::field("id", arrow::int32()), arrow::field("text", arrow::utf8())});
    const auto tags = arrow::field("tags", arrow::list(arrow::list(arrow::utf8())));
    const auto schema = arrow::schema(
        {arrow::field("message", item), arrow::field("messages", arrow::list(item)), tags});
    const auto data =
        arrow::ipc::internal::json::ArrayFromJSON(arrow::struct_(schema->fields()), R"([
        [{"id":1,"text":"a long message beyond the inline limit"},
         [{"id":10,"text":"first"},null,{"id":11,"text":null}], [["a",null],[],null]],
        [null, [], []],
        [{"id":2,"text":"skipped"}, [{"id":20,"text":"skipped"}], [["skipped"]]],
        [{"id":3,"text":null}, null, null],
        [{"id":null,"text":"last"}, [{"id":null,"text":"another long message"}], [["","end"]]]
    ])")
            .ValueOrDie();

    // Project the second child both directly and inside a list of structs.
    const auto text = arrow::struct_({arrow::field("text", arrow::utf8())});
    const auto projected = arrow::schema(
        {arrow::field("message", text), arrow::field("messages", arrow::list(text)), tags});
    const auto expected =
        arrow::ipc::internal::json::ArrayFromJSON(arrow::struct_(projected->fields()), R"([
        [{"text":"a long message beyond the inline limit"},
         [{"text":"first"},null,{"text":null}], [["a",null],[],null]],
        [null, [], []],
        [{"text":"skipped"}, [{"text":"skipped"}], [["skipped"]]],
        [{"text":null}, null, null],
        [{"text":"last"}, [{"text":"another long message"}], [["","end"]]]
    ])")
            .ValueOrDie();

    const std::vector<int32_t> selected_rows = {0, 1, 3, 4};
    const auto selection = RoaringBitmap32::From(selected_rows);
    for (const std::string codec : {"zstd", "none"}) {
        SCOPED_TRACE(codec);
        std::map<std::string, std::string> options = {
            {kVortexWriteEdition, "core2026.08.3"},
            {"vortex.write.column.message.row-block-size", "1"},
            {"vortex.write.column.messages.row-block-size", "2"},
            {"vortex.write.column.tags.row-block-size", "3"},
            {"vortex.write.column.message.data-block-target-bytes", "64"},
            {"vortex.write.column.messages.data-block-target-bytes", "128"},
            {"vortex.write.column.tags.data-block-target-bytes", "256"}};
        for (const auto& name : schema->field_names()) {
            const std::string prefix = kVortexColumnPrefix + name + ".";
            options[prefix + kVortexColumnCompression] = codec;
            options[prefix + kVortexColumnZoneStatisticsEnabled] = "false";
        }
        ASSERT_OK_AND_ASSIGN(format_, FileFormatFactory::Get("vortex", options));
        const auto path = PathUtil::JoinPath(directory_->Str(), codec + ".vortex");
        ASSERT_OK(WriteFile(path, schema, data, /*batch_size=*/2));
        AssertReadWithBatchSizes(path, schema, data, {1, 3});
        AssertReadWithBatchSizes(path, projected, expected, {2});

        ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileBatchReader> reader,
                             CreateReader(path, /*batch_size=*/1));
        ASSERT_OK(ConfigureReader(reader.get(), projected, /*predicate=*/nullptr, selection));
        for (int32_t row : selected_rows) {
            ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::Array> batch, ReadNextBatch(reader.get()));
            ASSERT_NE(batch, nullptr);
            ASSERT_TRUE(batch->ValidateFull().ok());
            ASSERT_TRUE(batch->Equals(expected->Slice(row, 1))) << "row " << row;
            ASSERT_OK_AND_ASSIGN(uint64_t row_id, reader->GetPreviousBatchFileRowId(0));
            ASSERT_EQ(row_id, static_cast<uint64_t>(row));
        }
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::Array> eof, ReadNextBatch(reader.get()));
        ASSERT_EQ(eof, nullptr);
    }
}

TEST_F(VortexFileFormatTest, PreloadMetadataAndReadAfterEviction) {
    const auto schema = arrow::schema({arrow::field("id", arrow::int32(), false)});
    const auto data = arrow::ipc::internal::json::ArrayFromJSON(
                          arrow::struct_(schema->fields()), R"([[0],[1],[2],[3],[4],[5],[6],[7]])")
                          .ValueOrDie();
    const std::map<std::string, std::string> options = {
        {kVortexWriteEdition, "core2026.08.3"}, {"vortex.write.column.id.row-block-size", "4"}};
    ASSERT_OK_AND_ASSIGN(format_, FileFormatFactory::Get("vortex", options));
    const std::string path = PathUtil::JoinPath(directory_->Str(), "metadata.vortex");
    ASSERT_OK(WriteFile(path, schema, data, /*batch_size=*/4));

    auto cache = std::make_shared<LruCache>(1 << 20);
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<ReaderBuilder> builder, format_->CreateReaderBuilder(4));
    auto* cached = dynamic_cast<CachedReaderBuilder*>(builder.get());
    ASSERT_NE(cached, nullptr);
    cached->WithCache(cache);
    int32_t opens = 0;
    auto supplier = [&](const std::string& uri) -> Result<std::shared_ptr<InputStream>> {
        EXPECT_EQ(path, uri);
        ++opens;
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<InputStream> input, file_system_->Open(uri));
        return input;
    };
    ASSERT_OK(cached->PreloadCache(path, supplier));
    ASSERT_OK(cached->PreloadCache(path, supplier));
    ASSERT_EQ(1, opens);
    ASSERT_GT(cache->GetCurrentWeight(), 1);

    // Different scan and I/O settings share the same layout and zone statistics.
    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<FileFormat> format,
        FileFormatFactory::Get("vortex", {{kVortexReadIoCoalesceMaxGap, "0"},
                                          {kVortexReadRowFilterEnabled, "false"}}));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<ReaderBuilder> other, format->CreateReaderBuilder(1));
    auto* other_cached = dynamic_cast<CachedReaderBuilder*>(other.get());
    ASSERT_NE(other_cached, nullptr);
    other_cached->WithCache(cache);
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<InputStream> input, file_system_->Open(path));
    auto tracked = std::make_shared<ReadAtTrackingInputStream>(std::move(input));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileBatchReader> reader, other->Build(tracked));
    ASSERT_TRUE(tracked->GetReadAtRanges().empty());
    ASSERT_EQ(cache->Size(), 1u);
    cache->InvalidateAll();
    ASSERT_EQ(cache->Size(), 0u);

    const auto predicate = PredicateBuilder::Equal(0, "id", FieldType::INT, Literal(int32_t{4}));
    ASSERT_OK(
        ConfigureReader(reader.get(), schema, predicate, RoaringBitmap32::From({0, 3, 4, 6})));
    AssertNativeAndResidualRows(std::move(reader), predicate, data, {4, 6}, {4});
    ASSERT_FALSE(tracked->GetReadAtRanges().empty());
    ASSERT_EQ(cache->Size(), 0u);
}

TEST_F(VortexFileFormatTest, BuildCachesMetadataOnlyForIdentifiableFiles) {
    ASSERT_OK_AND_ASSIGN(std::string path, WriteReaderTestFile());
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<ReaderBuilder> builder, format_->CreateReaderBuilder(2));
    auto* cached = dynamic_cast<CachedReaderBuilder*>(builder.get());
    ASSERT_NE(cached, nullptr);
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<InputStream> input, file_system_->Open(path));
    auto supplier = [&](const std::string&) -> Result<std::shared_ptr<InputStream>> {
        return input;
    };
    ASSERT_NOK_WITH_MSG(cached->PreloadCache(path, supplier), "requires a cache");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileBatchReader> plain, builder->Build(input));
    plain->Close();

    auto cache = std::make_shared<LruCache>(1 << 20);
    cached->WithCache(cache);
    class AnonymousInput : public ReadAtTrackingInputStream {
     public:
        using ReadAtTrackingInputStream::ReadAtTrackingInputStream;
        Result<std::string> GetUri() const override {
            return std::string();
        }
    };
    ASSERT_OK_AND_ASSIGN(input, file_system_->Open(path));
    auto anonymous = std::make_shared<AnonymousInput>(std::move(input));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileBatchReader> direct, builder->Build(anonymous));
    ASSERT_EQ(cache->Size(), 0u);
    direct->Close();

    ASSERT_OK_AND_ASSIGN(input, file_system_->Open(path));
    ASSERT_OK_AND_ASSIGN(std::string uri, input->GetUri());
    auto key = CacheKey::ForKind(uri, -1, -1, CacheKind::DATA_FILE_FOOTER);
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileBatchReader> first, builder->Build(input));
    ASSERT_EQ(cache->Size(), 1u);
    const int64_t estimated_size_bytes = cache->GetCurrentWeight();
    ASSERT_GT(estimated_size_bytes, 1);
    ASSERT_OK_AND_ASSIGN(input, file_system_->Open(path));
    auto tracked = std::make_shared<ReadAtTrackingInputStream>(std::move(input));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileBatchReader> second, builder->Build(tracked));
    ASSERT_TRUE(tracked->GetReadAtRanges().empty());
    ASSERT_OK(
        ConfigureReader(first.get(), ReaderTestSchema(), nullptr, RoaringBitmap32::From({0, 5})));
    ASSERT_OK(
        ConfigureReader(second.get(), ReaderTestSchema(), nullptr, RoaringBitmap32::From({1, 4})));
    ASSERT_OK_AND_ASSIGN(std::vector<uint64_t> ids, CollectNativeRowIds(std::move(first)));
    ASSERT_EQ(ids, (std::vector<uint64_t>{0, 5}));
    ASSERT_OK_AND_ASSIGN(ids, CollectNativeRowIds(std::move(second)));
    ASSERT_EQ(ids, (std::vector<uint64_t>{1, 4}));
    ASSERT_EQ(cache->Size(), 1u);
    ASSERT_EQ(cache->GetCurrentWeight(), estimated_size_bytes);

    ASSERT_OK(cache->Put(key, std::make_shared<ObjectCacheValue<int32_t>>(
                                  std::make_shared<int32_t>(1), CacheCallback(), 1)));
    ASSERT_OK_AND_ASSIGN(input, file_system_->Open(path));
    ASSERT_NOK_WITH_MSG(builder->Build(input), "invalid value");
}

TEST_F(VortexFileFormatTest, ConcurrentReadersShareMetadataWithIndependentBitmaps) {
    const auto schema = arrow::schema({arrow::field("id", arrow::int32(), false)});
    const auto data =
        arrow::ipc::internal::json::ArrayFromJSON(arrow::struct_(schema->fields()),
                                                  R"([[10],[11],[12],[13],[14],[15],[16],[17]])")
            .ValueOrDie();
    const std::map<std::string, std::string> options = {
        {kVortexWriteEdition, "core2026.08.3"}, {"vortex.write.column.id.row-block-size", "4"}};
    ASSERT_OK_AND_ASSIGN(format_, FileFormatFactory::Get("vortex", options));
    const std::string path = PathUtil::JoinPath(directory_->Str(), "concurrent.vortex");
    ASSERT_OK(WriteFile(path, schema, data, /*batch_size=*/4));

    auto cache = std::make_shared<LruCache>(1 << 20);
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<ReaderBuilder> builder, format_->CreateReaderBuilder(1));
    auto* cached = dynamic_cast<CachedReaderBuilder*>(builder.get());
    ASSERT_NE(cached, nullptr);
    cached->WithCache(cache);
    ASSERT_OK(cached->PreloadCache(
        path, [this](const std::string& uri) -> Result<std::shared_ptr<InputStream>> {
            PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<InputStream> input, file_system_->Open(uri));
            return input;
        }));

    std::array<std::unique_ptr<FileBatchReader>, 2> readers;
    for (auto& reader : readers) {
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<InputStream> input, file_system_->Open(path));
        auto tracked = std::make_shared<ReadAtTrackingInputStream>(std::move(input));
        ASSERT_OK_AND_ASSIGN(reader, builder->Build(tracked));
        ASSERT_TRUE(tracked->GetReadAtRanges().empty());
    }

    std::latch ready(2);
    auto query = [&](std::unique_ptr<FileBatchReader> reader, const RoaringBitmap32& bitmap,
                     const std::vector<uint64_t>& expected) {
        const auto predicate =
            PredicateBuilder::GreaterOrEqual(0, "id", FieldType::INT, Literal(int32_t{14}));
        const Status status = ConfigureReader(reader.get(), schema, predicate, bitmap);
        ready.arrive_and_wait();
        ASSERT_OK(status);
        AssertNativeAndResidualRows(std::move(reader), predicate, data, expected, expected);
    };
    std::thread even(query, std::move(readers[0]), RoaringBitmap32::From({0, 2, 4, 6}),
                     std::vector<uint64_t>{4, 6});
    std::thread odd(query, std::move(readers[1]), RoaringBitmap32::From({1, 3, 5, 7}),
                    std::vector<uint64_t>{5, 7});
    even.join();
    odd.join();
    ASSERT_EQ(cache->Size(), 1u);
}

TEST_F(VortexFileFormatTest, RowFilteringIsIndependentOfZonePruning) {
    const auto schema = arrow::schema({arrow::field("zoned", arrow::int32(), false),
                                       arrow::field("plain", arrow::int32(), false)});
    const auto data = arrow::ipc::internal::json::ArrayFromJSON(
                          arrow::struct_(schema->fields()),
                          R"([[0,0],[1,1],[2,2],[3,3],[4,4],[5,5],[6,6],[7,7]])")
                          .ValueOrDie();
    const std::map<std::string, std::string> options = {
        {kVortexWriteEdition, "core2026.08.3"},
        {"vortex.write.column.zoned.row-block-size", "4"},
        {"vortex.write.column.plain.row-block-size", "4"},
        {"vortex.write.column.plain.zone-statistics-enabled", "false"}};
    ASSERT_OK_AND_ASSIGN(format_, FileFormatFactory::Get("vortex", options));
    const std::string path = PathUtil::JoinPath(directory_->Str(), "row-filter.vortex");
    ASSERT_OK(WriteFile(path, schema, data, /*batch_size=*/4));

    // Only row 4 matches. Zone statistics can rule out the first four rows.
    const auto selection = RoaringBitmap32::From({0, 3, 4, 6});
    auto check = [&](const std::string& setting, const std::string& name,
                     const std::vector<uint64_t>& candidates) {
        SCOPED_TRACE(name + " row-filter-enabled=" + setting);
        std::map<std::string, std::string> read_options;
        if (!setting.empty()) {
            read_options[kVortexReadRowFilterEnabled] = setting;
        }
        ASSERT_OK_AND_ASSIGN(format_, FileFormatFactory::Get("vortex", read_options));
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileBatchReader> reader,
                             CreateReader(path, /*batch_size=*/1));
        const auto predicate = PredicateBuilder::Equal(schema->GetFieldIndex(name), name,
                                                       FieldType::INT, Literal(int32_t{4}));
        ASSERT_OK(ConfigureReader(reader.get(), schema, predicate, selection));
        AssertNativeAndResidualRows(std::move(reader), predicate, data, candidates, {4});
    };
    check("", "zoned", {4});
    check("false", "zoned", {4, 6});
    check("false", "plain", {0, 3, 4, 6});
    check("true", "plain", {4});

    ASSERT_OK_AND_ASSIGN(
        format_, FileFormatFactory::Get("vortex", {{kVortexReadRowFilterEnabled, "invalid"}}));
    ASSERT_NOK_WITH_MSG(CreateReader(path), kVortexReadRowFilterEnabled);
}

TEST_F(VortexFileFormatTest, FileStatisticsControlFilePruningPerColumn) {
    const auto schema = arrow::schema({arrow::field("with_stats", arrow::int32(), false),
                                       arrow::field("without_stats", arrow::int32(), false)});
    const auto data = arrow::ipc::internal::json::ArrayFromJSON(arrow::struct_(schema->fields()),
                                                                R"([[0,0],[1,1],[2,2],[3,3]])")
                          .ValueOrDie();
    // Disable zone pruning and row filtering so only the footer can rule out the file.
    const std::map<std::string, std::string> options = {
        {kVortexReadRowFilterEnabled, "false"},
        {"vortex.write.column.with_stats.zone-statistics-enabled", "false"},
        {"vortex.write.column.with_stats.file-statistics-enabled", "true"},
        {"vortex.write.column.without_stats.zone-statistics-enabled", "false"},
        {"vortex.write.column.without_stats.file-statistics-enabled", "false"}};
    ASSERT_OK_AND_ASSIGN(format_, FileFormatFactory::Get("vortex", options));
    const std::string path = PathUtil::JoinPath(directory_->Str(), "file-stats.vortex");
    ASSERT_OK(WriteFile(path, schema, data, /*batch_size=*/2));
    auto check = [&](const std::string& name, const std::vector<uint64_t>& candidates) {
        SCOPED_TRACE(name);
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileBatchReader> reader, CreateReader(path));
        const auto predicate = PredicateBuilder::Equal(schema->GetFieldIndex(name), name,
                                                       FieldType::INT, Literal(int32_t{4}));
        ASSERT_OK(ConfigureReader(reader.get(), schema, predicate));
        AssertNativeAndResidualRows(std::move(reader), predicate, data, candidates, {});
    };
    check("with_stats", {});
    check("without_stats", {0, 1, 2, 3});
}

TEST_F(VortexFileFormatTest, RejectInvalidWriteColumnOptions) {
    const auto schema = arrow::schema(
        {arrow::field("id", arrow::int32()), arrow::field("message.body", arrow::utf8())});
    const std::vector<std::pair<std::string, std::string>> invalid = {
        {"id.compression", "lz4"},
        {".compression", "zstd"},
        {"id.compression", "compact"},
        {"id.compression", ""},
        {"id.compression", "uncompress"},
        {"message.body.compression", "uncompressed"},
        {"id.zone-statistics-enabled", "invalid"},
        {"id.file-statistics-enabled", "invalid"},
        {"id.row-block-size", "0"},
        {"id.row-block-size", "4294967296"},
        {"id.data-block-target-bytes", "-1"},
        {"id.data-block-target-bytes", "2x"}};
    for (const auto& [suffix, value] : invalid) {
        const std::string key = kVortexColumnPrefix + suffix;
        SCOPED_TRACE(key + "=" + value);
        ASSERT_OK_AND_ASSIGN(format_, FileFormatFactory::Get("vortex", {{key, value}}));
        ::ArrowSchema ffi_schema{};
        ASSERT_TRUE(arrow::ExportSchema(*schema, &ffi_schema).ok());
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<WriterBuilder> builder,
                             format_->CreateWriterBuilder(&ffi_schema, 2));
        ASSERT_NOK_WITH_MSG(builder->Build(nullptr, "zstd"), key);
    }
}

TEST_F(VortexFileFormatTest, WriteThenReadSupportedTypes) {
    std::string path = PathUtil::JoinPath(directory_->Str(), "supported-types.vortex");
    arrow::FieldVector fields = {
        arrow::field("f0", arrow::boolean()),
        arrow::field("f1", arrow::int8()),
        arrow::field("f2", arrow::int16()),
        arrow::field("f3", arrow::int32()),
        arrow::field("f4", arrow::int64()),
        arrow::field("f5", arrow::float32()),
        arrow::field("f6", arrow::float64()),
        arrow::field("f7", arrow::utf8()),
        arrow::field("f8", arrow::binary()),
        arrow::field("f9", arrow::date32()),
        arrow::field("f10", arrow::timestamp(arrow::TimeUnit::NANO)),
        arrow::field("f11", arrow::decimal128(2, 2)),
        arrow::field("f12", arrow::decimal128(30, 2)),
        arrow::field("f13", arrow::list(arrow::float32())),
    };
    std::shared_ptr<arrow::Schema> schema = arrow::schema(fields);
    std::shared_ptr<arrow::Array> expected =
        arrow::ipc::internal::json::ArrayFromJSON(arrow::struct_(fields), R"([
          [true,-128,-32768,-2147483648,-4294967298,0.5,1.141592659,"vortex","binary",
           -1,"1970-01-01 00:00:00.000000001","-0.99","-123456789987654321.45",[1.5,null]],
          [false,127,32767,2147483647,4294967296,2.0,3.141592657,"","",
           12345,"2030-12-31 23:59:59.999999999","0.78","123456789987654321.45",[]],
          [null,null,null,null,null,null,null,null,null,null,null,null,null,null]
        ])")
            .ValueOrDie();

    ASSERT_OK(WriteFile(path, schema, expected, /*batch_size=*/2));
    AssertReadWithBatchSizes(path, schema, expected, {1, 2, 3, 5});
}

// Regression: a list<utf8> column round-trips through Vortex's Utf8View export. The leaf strings
// include a null element, an empty list, a null list, an empty string and a string long enough to
// exceed the 12-byte StringView inline threshold (exercising the non-inline view buffer path).
TEST_F(VortexFileFormatTest, WriteThenReadListOfString) {
    std::string path = PathUtil::JoinPath(directory_->Str(), "list-of-string.vortex");
    arrow::FieldVector fields = {arrow::field("tags", arrow::list(arrow::utf8()))};
    std::shared_ptr<arrow::Schema> schema = arrow::schema(fields);
    std::shared_ptr<arrow::Array> expected =
        arrow::ipc::internal::json::ArrayFromJSON(arrow::struct_(fields), R"([
          [["one","two",null]],
          [[]],
          [null],
          [["","a-longer-string-that-exceeds-the-inline-view-threshold","x"]],
          [[null,null]]
        ])")
            .ValueOrDie();

    ASSERT_OK(WriteFile(path, schema, expected, /*batch_size=*/2));
    AssertReadWithBatchSizes(path, schema, expected, {1, 2, 3, 5});
}

TEST_F(VortexFileFormatTest, ZstdListOfFloatRoundTrip) {
    const std::map<std::string, std::string> options = {
        {kVortexWriteEdition, "core2026.08.3"},
        {"vortex.write.column.embedding.compression", "zstd"}};
    ASSERT_OK_AND_ASSIGN(format_, FileFormatFactory::Get("vortex", options));

    auto values = std::make_shared<arrow::FloatBuilder>(arrow_pool_.get());
    arrow::ListBuilder lists(arrow_pool_.get(), values);
    // Keep the first 32 vectors contiguous, then check offsets across null and empty lists.
    for (int32_t row = 0; row < 33; ++row) {
        if (row == 32) {
            ASSERT_TRUE(lists.AppendNull().ok());
            ASSERT_TRUE(lists.Append().ok());
        }
        ASSERT_TRUE(lists.Append().ok());
        for (int32_t i = 0; i < 512; ++i) {
            ASSERT_TRUE(values->Append(static_cast<float>(row * 512 + i)).ok());
        }
    }
    const auto embeddings = lists.Finish().ValueOrDie();
    const auto schema = arrow::schema({arrow::field("embedding", embeddings->type())});
    const auto data = arrow::StructArray::Make({embeddings}, schema->fields()).ValueOrDie();
    const auto path = PathUtil::JoinPath(directory_->Str(), "zstd-list-float.vortex");
    ASSERT_OK(WriteFile(path, schema, data, /*batch_size=*/35));
    AssertReadWithBatchSizes(path, schema, data, {32, 35});
}

// NULL parent lists must export correctly even when a bounded batch has no child ranges.
TEST_F(VortexFileFormatTest, NestedListNullAndEmptyBatchesRoundTrip) {
    struct NestedListCase {
        std::string name;
        std::shared_ptr<arrow::DataType> type;
        std::vector<std::pair<std::string, std::string>> values;
    };
    const std::vector<NestedListCase> cases = {
        {"list-list-int",
         arrow::list(arrow::list(arrow::int32())),
         {{"null-only", R"([[null]])"},
          {"all-null", R"([[null],[null]])"},
          {"empty-only", R"([[[]]])"},
          {"empty-inner", R"([[[[]]]])"},
          {"nullable-inner", R"([[[null,[],[null],[1,null,2]]]])"},
          {"mixed", R"([[null],[[]],[[[]]],[[null]],[[[1,2],[],null,[3]]],[null]])"}}},
        {"list-list-string",
         arrow::list(arrow::list(arrow::utf8())),
         {{"null-only", R"([[null]])"},
          {"all-null", R"([[null],[null]])"},
          {"empty-only", R"([[[]]])"},
          {"empty-inner", R"([[[[]]]])"},
          {"nullable-inner", R"([[[null,[],[null],["",null,"one"]]]])"},
          {"mixed",
           R"([[null],[[]],[[[]]],[[null]],[[["one","a-long-string-beyond-the-inline-view-limit"],[],null,["three",null]]],[null]])"}}},
        {"list-struct-list-string",
         arrow::list(arrow::struct_({arrow::field("tags", arrow::list(arrow::utf8()))})),
         {{"null-only", R"([[null]])"},
          {"all-null", R"([[null],[null]])"},
          {"empty-only", R"([[[]]])"},
          {"empty-inner", R"([[[{"tags":[]}]]])"},
          {"nullable-inner", R"([[[null,{"tags":null},{"tags":[]},{"tags":[null,""]}]]])"},
          {"mixed",
           R"([[null],[[]],[[null]],[[{"tags":[]}]],[[{"tags":["one","a-long-string-beyond-the-inline-view-limit",null]},{"tags":null},null]],[null]])"}}}};
    for (const NestedListCase& test_case : cases) {
        const auto schema = arrow::schema({arrow::field("nested", test_case.type)});
        for (const auto& [name, json] : test_case.values) {
            SCOPED_TRACE(fmt::format("type={}, case={}", test_case.name, name));
            const auto source_result =
                arrow::ipc::internal::json::ArrayFromJSON(arrow::struct_(schema->fields()), json);
            ASSERT_TRUE(source_result.ok()) << source_result.status().ToString();
            const std::shared_ptr<arrow::Array> source = source_result.ValueOrDie();
            ASSERT_TRUE(source->ValidateFull().ok());
            const std::string path = PathUtil::JoinPath(
                directory_->Str(), fmt::format("{}-{}.vortex", test_case.name, name));
            // Keep mixed rows in one input batch so the reader slices shared child elements.
            ASSERT_OK(WriteFile(path, schema, source, /*batch_size=*/16));
            for (int32_t batch_size : {1, 2}) {
                SCOPED_TRACE(fmt::format("batch_size={}", batch_size));
                ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileBatchReader> reader,
                                     CreateReader(path, batch_size));
                ASSERT_OK(ConfigureReader(reader.get(), schema));
                ASSERT_OK_AND_ASSIGN(uint64_t total_rows, reader->GetNumberOfRows());
                ASSERT_EQ(total_rows, static_cast<uint64_t>(source->length()));
                int64_t rows_seen = 0;
                while (true) {
                    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::Array> batch,
                                         ReadNextBatch(reader.get()));
                    if (batch == nullptr) {
                        break;
                    }
                    ASSERT_TRUE(batch->ValidateFull().ok());
                    ASSERT_GT(batch->length(), 0);
                    ASSERT_LE(batch->length(), batch_size);
                    ASSERT_LE(rows_seen + batch->length(), source->length());
                    ASSERT_TRUE(batch->type()->Equals(arrow::struct_(schema->fields())));
                    ASSERT_TRUE(batch->Equals(source->Slice(rows_seen, batch->length())))
                        << batch->ToString();
                    for (int64_t i = 0; i < batch->length(); ++i) {
                        ASSERT_OK_AND_ASSIGN(
                            uint64_t physical_row,
                            reader->GetPreviousBatchFileRowId(static_cast<uint64_t>(i)));
                        ASSERT_EQ(physical_row, static_cast<uint64_t>(rows_seen + i));
                    }
                    rows_seen += batch->length();
                }
                ASSERT_EQ(rows_seen, source->length());
                ASSERT_NOK_WITH_MSG(reader->GetPreviousBatchFileRowId(0),
                                    "last Vortex batch was EOF");
            }
        }
    }
}

// Regression for the FIXED_SIZE_LIST branch of NormalizeViewArray: without recursion into the
// elements, a fixed_size_list<utf8> column comes back as fixed_size_list<utf8view> (Vortex
// hardcodes Utf8 -> Utf8View), mismatching the normalized read schema and silently corrupting the
// data.
TEST_F(VortexFileFormatTest, WriteThenReadFixedSizeListOfString) {
    std::string path = PathUtil::JoinPath(directory_->Str(), "fsl-of-string.vortex");
    arrow::FieldVector fields = {arrow::field("triples", arrow::fixed_size_list(arrow::utf8(), 3))};
    std::shared_ptr<arrow::Schema> schema = arrow::schema(fields);
    std::shared_ptr<arrow::Array> expected =
        arrow::ipc::internal::json::ArrayFromJSON(arrow::struct_(fields), R"([
          [["a","bb","ccc"]],
          [null],
          [["","a-longer-string-that-exceeds-the-inline-view-threshold","z"]],
          [[null,"q",null]]
        ])")
            .ValueOrDie();

    ASSERT_OK(WriteFile(path, schema, expected, /*batch_size=*/2));
    AssertReadWithBatchSizes(path, schema, expected, {1, 2, 3, 4});
}

TEST_F(VortexFileFormatTest, WriteThenReadVectors) {
    const std::vector<std::shared_ptr<arrow::DataType>> element_types = {
        arrow::boolean(), arrow::int8(),    arrow::int16(),  arrow::int32(),
        arrow::int64(),   arrow::float32(), arrow::float64()};
    for (const auto& element_type : element_types) {
        SCOPED_TRACE(element_type->ToString());
        std::string path =
            PathUtil::JoinPath(directory_->Str(), "vector-" + element_type->ToString() + ".vortex");
        auto vector_type =
            arrow::fixed_size_list(arrow::field("item", element_type, /*nullable=*/false), 3);
        arrow::FieldVector fields = {arrow::field("embedding", vector_type)};
        auto schema = arrow::schema(fields);
        std::string json = R"([
            [[1, 2, 3]], [null], [[4, 5, 6]], [[-1, 0, 1]], [[7, 8, 9]]
        ])";
        if (element_type->id() == arrow::Type::BOOL) {
            json = R"([
                [[true, false, true]], [null], [[false, true, false]],
                [[true, true, false]], [[false, false, true]]
            ])";
        } else if (element_type->id() == arrow::Type::FLOAT ||
                   element_type->id() == arrow::Type::DOUBLE) {
            json = R"([
                [[1.25, 2.5, 3.75]], [null], [[4.5, 5.25, 6.75]],
                [[-1.5, 0, 1.5]], [[7.25, 8.5, 9.75]]
            ])";
        }
        std::shared_ptr<arrow::Array> expected =
            arrow::ipc::internal::json::ArrayFromJSON(arrow::struct_(fields), json).ValueOrDie();

        ASSERT_OK(WriteFile(path, schema, expected, /*batch_size=*/2));
        AssertReadWithBatchSizes(path, schema, expected, {1, 2, 3, 8});
    }
}

TEST_F(VortexFileFormatTest, RejectNullVectorElements) {
    auto vector_type =
        arrow::fixed_size_list(arrow::field("item", arrow::float32(), /*nullable=*/false), 3);
    auto schema = arrow::schema({arrow::field("embedding", vector_type)});
    auto array = arrow::ipc::internal::json::ArrayFromJSON(arrow::struct_(schema->fields()),
                                                           R"([[[1, null, 3]]])")
                     .ValueOrDie();
    ASSERT_NOK_WITH_MSG(WriteFile(PathUtil::JoinPath(directory_->Str(), "invalid-vector.vortex"),
                                  schema, array, /*batch_size=*/1),
                        "VECTOR cannot contain null elements, found one at row 0 position 1");
}

TEST_F(VortexFileFormatTest, WriteThenReadVectorsWithNullAncestors) {
    auto vector_type =
        arrow::fixed_size_list(arrow::field("item", arrow::float32(), /*nullable=*/false), 3);
    auto vectors = arrow::ipc::internal::json::ArrayFromJSON(
                       vector_type, R"([[1, null, 3], [4, 5, 6], [7, 8, 9], [10, null, 12]])")
                       .ValueOrDie();
    auto validity = arrow::Buffer::FromString(std::string(1, '\x06'));
    for (bool list_parent : {false, true}) {
        SCOPED_TRACE(list_parent);
        std::shared_ptr<arrow::Array> parent;
        if (list_parent) {
            auto offsets =
                arrow::ipc::internal::json::ArrayFromJSON(arrow::int32(), "[0, 1, 2, 3, 4]")
                    .ValueOrDie();
            parent = std::make_shared<arrow::ListArray>(arrow::list(vector_type), 4,
                                                        offsets->data()->buffers[1], vectors,
                                                        validity, /*null_count=*/2);
        } else {
            parent = arrow::StructArray::Make({vectors}, {arrow::field("embedding", vector_type)},
                                              validity, /*null_count=*/2)
                         .ValueOrDie();
        }
        auto schema = arrow::schema({arrow::field("payload", parent->type())});
        auto input = arrow::StructArray::Make({parent}, schema->fields()).ValueOrDie();
        ASSERT_TRUE(input->ValidateFull().ok());
        auto expected = arrow::ipc::internal::json::ArrayFromJSON(
                            arrow::struct_(schema->fields()),
                            R"([[null], [[[4, 5, 6]]], [[[7, 8, 9]]], [null]])")
                            .ValueOrDie();
        std::string path =
            PathUtil::JoinPath(directory_->Str(), list_parent ? "null-list-vector.vortex"
                                                              : "null-struct-vector.vortex");
        ASSERT_OK(WriteFile(path, schema, input, /*batch_size=*/2));
        AssertReadWithBatchSizes(path, schema, expected, {1, 2, 3, 5});

        // The same elements are invalid when their ancestors are visible.
        auto visible_parent = parent->data()->Copy();
        visible_parent->buffers[0].reset();
        visible_parent->SetNullCount(0);
        input = arrow::StructArray::Make({arrow::MakeArray(visible_parent)}, schema->fields())
                    .ValueOrDie();
        ASSERT_NOK_WITH_MSG(WriteFile(path + ".invalid", schema, input, /*batch_size=*/2),
                            "VECTOR cannot contain null elements, found one at row 0 position 1");
    }
}

// Regression for a struct nested inside a list: the LIST branch recurses into the struct, whose
// utf8 leaf is a view; the combination must normalize back to list<struct<utf8, int32>>.
TEST_F(VortexFileFormatTest, WriteThenReadListOfStruct) {
    std::string path = PathUtil::JoinPath(directory_->Str(), "list-of-struct.vortex");
    std::shared_ptr<arrow::DataType> item =
        arrow::struct_({arrow::field("name", arrow::utf8()), arrow::field("id", arrow::int32())});
    arrow::FieldVector fields = {arrow::field("items", arrow::list(item))};
    std::shared_ptr<arrow::Schema> schema = arrow::schema(fields);
    std::shared_ptr<arrow::Array> expected =
        arrow::ipc::internal::json::ArrayFromJSON(arrow::struct_(fields), R"([
          [[{"name":"a","id":1},{"name":null,"id":2}]],
          [[]],
          [null],
          [[{"name":"a-longer-string-that-exceeds-the-inline-view-threshold","id":null}]]
        ])")
            .ValueOrDie();

    ASSERT_OK(WriteFile(path, schema, expected, /*batch_size=*/2));
    AssertReadWithBatchSizes(path, schema, expected, {1, 2, 3});
}

TEST_F(VortexFileFormatTest, ExtractStatisticsReportsRowCount) {
    std::string path = PathUtil::JoinPath(directory_->Str(), "statistics.vortex");
    arrow::FieldVector fields = {arrow::field("id", arrow::int32()),
                                 arrow::field("name", arrow::utf8())};
    std::shared_ptr<arrow::Schema> schema = arrow::schema(fields);
    std::shared_ptr<arrow::Array> data =
        arrow::ipc::internal::json::ArrayFromJSON(
            arrow::struct_(fields), R"([[1,"one"],[2,"two"],[3,null],[4,"four"],[5,"five"]])")
            .ValueOrDie();
    ASSERT_OK(WriteFile(path, schema, data, /*batch_size=*/2));

    ::ArrowSchema ffi_schema = {};
    ASSERT_TRUE(arrow::ExportSchema(*schema, &ffi_schema).ok());
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FormatStatsExtractor> extractor,
                         format_->CreateStatsExtractor(&ffi_schema));
    ASSERT_OK_AND_ASSIGN(auto result, extractor->ExtractWithFileInfo(file_system_, path, pool_));
    ASSERT_EQ(result.second.GetRowCount(), 5);
    // Vortex exposes no per-column statistics: one unknown entry per field, all values nullopt.
    ASSERT_EQ(result.first.size(), fields.size());
    for (const std::shared_ptr<ColumnStats>& column_stats : result.first) {
        ASSERT_EQ(column_stats->NullCount(), std::nullopt);
    }
}

// Regression: consumers index the stats vector by field position and primary-key finalization
// requires one entry per write-schema field, so every supported type must yield an unknown entry.
TEST_F(VortexFileFormatTest, ExtractStatisticsReportsUnknownStatsPerField) {
    std::string path = PathUtil::JoinPath(directory_->Str(), "statistics-types.vortex");
    arrow::FieldVector fields = {
        arrow::field("flag", arrow::boolean()),
        arrow::field("id", arrow::int32(), false),
        arrow::field("name", arrow::utf8()),
        arrow::field("payload", arrow::binary()),
        arrow::field("score", arrow::float64()),
        arrow::field("day", arrow::date32()),
        arrow::field("tod", arrow::time32(arrow::TimeUnit::MILLI)),
        arrow::field("ts", arrow::timestamp(arrow::TimeUnit::MILLI)),
        arrow::field("amount", arrow::decimal128(10, 2)),
        arrow::field("tags", arrow::list(arrow::field("element", arrow::int32()))),
        arrow::field("vec", arrow::fixed_size_list(arrow::field("element", arrow::float64()), 2)),
        arrow::field("r", arrow::struct_({arrow::field("a", arrow::int32())}))};
    std::shared_ptr<arrow::Schema> schema = arrow::schema(fields);
    std::shared_ptr<arrow::Array> data =
        arrow::ipc::internal::json::ArrayFromJSON(
            arrow::struct_(fields),
            R"([[true,1,"one","AA",1.5,17000,3723123,1700000000000,"1.25",[1],[1.0,2.0],{"a":1}]])")
            .ValueOrDie();
    ASSERT_OK(WriteFile(path, schema, data, /*batch_size=*/1));

    ::ArrowSchema ffi_schema = {};
    ASSERT_TRUE(arrow::ExportSchema(*schema, &ffi_schema).ok());
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FormatStatsExtractor> extractor,
                         format_->CreateStatsExtractor(&ffi_schema));
    ASSERT_OK_AND_ASSIGN(auto result, extractor->ExtractWithFileInfo(file_system_, path, pool_));
    ASSERT_EQ(result.second.GetRowCount(), 1);
    ASSERT_EQ(result.first.size(), fields.size());
    for (const std::shared_ptr<ColumnStats>& column_stats : result.first) {
        ASSERT_EQ(column_stats->NullCount(), std::nullopt);
    }
}

TEST_F(VortexFileFormatTest, ProjectedReadReturnsOnlyRequestedColumns) {
    std::string path = PathUtil::JoinPath(directory_->Str(), "projection.vortex");
    arrow::FieldVector fields = {arrow::field("id", arrow::int32(), false),
                                 arrow::field("name", arrow::utf8()),
                                 arrow::field("score", arrow::float64())};
    std::shared_ptr<arrow::Schema> schema = arrow::schema(fields);
    std::shared_ptr<arrow::Array> written =
        arrow::ipc::internal::json::ArrayFromJSON(arrow::struct_(fields),
                                                  R"([[1,"one",1.5],[2,null,2.5],[3,"three",3.5]])")
            .ValueOrDie();
    ASSERT_OK(WriteFile(path, schema, written, /*batch_size=*/2));

    // Read a reordered subset {name, id}; the reader must return exactly those columns, proving it
    // honors SetReadSchema's projection rather than always emitting the full file schema.
    std::shared_ptr<arrow::Schema> projected = arrow::schema({fields[1], fields[0]});
    std::shared_ptr<arrow::Array> expected =
        arrow::ipc::internal::json::ArrayFromJSON(arrow::struct_({fields[1], fields[0]}),
                                                  R"([["one",1],[null,2],["three",3]])")
            .ValueOrDie();
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::Array> actual,
                         ReadFile(path, projected, /*batch_size=*/2, /*expected_row_count=*/3));
    ASSERT_TRUE(actual->Equals(expected)) << actual->ToString() << "\nvs\n" << expected->ToString();
}

// Regression: nested projection must prune sub-fields, not merely relabel the parent type. Reading
// only r.b from a file whose r is ROW<a, b> must yield r as ROW<b> with matching data; before the
// recursive fix the full ROW<a, b> child was kept under a ROW<b> type, so the exported ArrowSchema
// disagreed with the array layout and silently corrupted the output. The b column also exercises
// view normalization inside a nested struct.
TEST_F(VortexFileFormatTest, ProjectedReadPrunesNestedStruct) {
    std::string path = PathUtil::JoinPath(directory_->Str(), "nested-projection.vortex");
    std::shared_ptr<arrow::DataType> r_type =
        arrow::struct_({arrow::field("a", arrow::int32()), arrow::field("b", arrow::utf8())});
    arrow::FieldVector fields = {arrow::field("id", arrow::int32(), false),
                                 arrow::field("r", r_type)};
    std::shared_ptr<arrow::Schema> schema = arrow::schema(fields);
    std::shared_ptr<arrow::Array> written =
        arrow::ipc::internal::json::ArrayFromJSON(
            arrow::struct_(fields),
            R"([[1,{"a":10,"b":"x"}],[2,{"a":20,"b":null}],[3,{"a":30,"b":"z"}]])")
            .ValueOrDie();
    // batch_size=2 also slices the top-level struct column on write (offset > 0), exercising the
    // writer's offset rebasing together with the nested-projection read fix.
    ASSERT_OK(WriteFile(path, schema, written, /*batch_size=*/2));

    // Read only r.b: drop the top-level id column and prune r.a.
    std::shared_ptr<arrow::DataType> r_pruned = arrow::struct_({arrow::field("b", arrow::utf8())});
    arrow::FieldVector projected_fields = {arrow::field("r", r_pruned)};
    std::shared_ptr<arrow::Schema> projected = arrow::schema(projected_fields);
    std::shared_ptr<arrow::Array> expected =
        arrow::ipc::internal::json::ArrayFromJSON(arrow::struct_(projected_fields),
                                                  R"([[{"b":"x"}],[{"b":null}],[{"b":"z"}]])")
            .ValueOrDie();
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::Array> actual,
                         ReadFile(path, projected, /*batch_size=*/2, /*expected_row_count=*/3));
    ASSERT_TRUE(actual->Equals(expected)) << actual->ToString() << "\nvs\n" << expected->ToString();
}

// Regression: an incompatible leaf type must be rejected, not silently reinterpreted. Reading an
// int32 column through an int64 read schema used to keep the 32-bit buffers under a 64-bit type, so
// the exported schema disagreed with the data and [1, 2, 3] came back as garbage.
TEST_F(VortexFileFormatTest, ProjectedReadRejectsIncompatibleLeafType) {
    std::string path = PathUtil::JoinPath(directory_->Str(), "leaf-mismatch.vortex");
    arrow::FieldVector fields = {arrow::field("id", arrow::int32(), false)};
    std::shared_ptr<arrow::Schema> schema = arrow::schema(fields);
    std::shared_ptr<arrow::Array> written =
        arrow::ipc::internal::json::ArrayFromJSON(arrow::struct_(fields), R"([[1],[2],[3]])")
            .ValueOrDie();
    ASSERT_OK(WriteFile(path, schema, written, /*batch_size=*/2));

    std::shared_ptr<arrow::Schema> widened = arrow::schema({arrow::field("id", arrow::int64())});
    ASSERT_NOK_WITH_MSG(
        ReadFile(path, widened, /*batch_size=*/2, /*expected_row_count=*/3),
        "AlignArrayToReadType unsupported leaf type change: data int32 vs read int64");
}

// Regression guard for ordered scans: 200 sequential rows span many Vortex chunks, and a small read
// batch size forces many batches. With ScanOptions.ordered(true) the rows must come back in storage
// order, so the concatenated result equals the written 0..199 sequence exactly (physical row
// positions, which the upper layer assigns by batch order, stay aligned for deletion vectors and
// primary-key merge).
TEST_F(VortexFileFormatTest, ReadPreservesRowOrderAcrossBatches) {
    std::string path = PathUtil::JoinPath(directory_->Str(), "row-order.vortex");
    arrow::FieldVector fields = {arrow::field("id", arrow::int32(), false)};
    std::shared_ptr<arrow::Schema> schema = arrow::schema(fields);
    std::string json = "[";
    for (int32_t i = 0; i < 200; ++i) {
        json += (i > 0 ? "," : "") + std::string("[") + std::to_string(i) + "]";
    }
    json += "]";
    std::shared_ptr<arrow::Array> expected =
        arrow::ipc::internal::json::ArrayFromJSON(arrow::struct_(fields), json).ValueOrDie();
    ASSERT_OK(WriteFile(path, schema, expected, /*batch_size=*/16));
    AssertReadWithBatchSizes(path, schema, expected, {1, 7, 64, 200});
}

// Regression: writing a top-level struct column in slices must not abort. arrow-rs cannot import a
// sliced (offset > 0) top-level struct (the parent offset is re-applied to already-offset children,
// tripping an arrow-data slice assertion), so VortexFormatWriter::AddBatch rebases such a batch to
// offset 0 before handing it to Vortex. batch_size=2 over 4 rows produces a slice at offset 2.
// A sliced nested column hides inside an offset-0 batch, which arrow-rs rejects with an aborting
// assertion unless every level is rebased first.
TEST_F(VortexFileFormatTest, WriteThenReadSlicedNestedStructColumn) {
    std::string path = PathUtil::JoinPath(directory_->Str(), "sliced-nested.vortex");
    arrow::FieldVector fields = {
        arrow::field("r", arrow::struct_({arrow::field("a", arrow::int32())}))};
    std::shared_ptr<arrow::Schema> schema = arrow::schema(fields);
    std::shared_ptr<arrow::Array> full =
        arrow::ipc::internal::json::ArrayFromJSON(arrow::struct_(fields),
                                                  R"([[{"a":1}],[{"a":2}],[{"a":3}],[{"a":4}]])")
            .ValueOrDie();
    const auto& full_struct = checked_cast<const arrow::StructArray&>(*full);
    std::shared_ptr<arrow::Array> sliced_inner = full_struct.field(0)->Slice(1, 3);
    arrow::Result<std::shared_ptr<arrow::Array>> wrapped =
        arrow::StructArray::Make({sliced_inner}, {"r"});
    ASSERT_TRUE(wrapped.ok()) << wrapped.status().ToString();
    ASSERT_EQ(wrapped.ValueOrDie()->offset(), 0);
    ASSERT_OK(WriteFile(path, schema, wrapped.ValueOrDie(), /*batch_size=*/2));

    std::shared_ptr<arrow::Array> expected =
        arrow::ipc::internal::json::ArrayFromJSON(arrow::struct_(fields),
                                                  R"([[{"a":2}],[{"a":3}],[{"a":4}]])")
            .ValueOrDie();
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::Array> actual,
                         ReadFile(path, schema, /*batch_size=*/2, /*expected_row_count=*/3));
    ASSERT_TRUE(actual->Equals(expected))
        << "actual: " << actual->ToString() << "\nexpected: " << expected->ToString();
}

// The exported rebased batch must keep whatever lifetime it was given until it is released, which
// is what keeps the writer's Arrow pool alive under Rust-held buffers.
TEST_F(VortexFileFormatTest, ExportedRebasedBatchRetainsItsLifetime) {
    arrow::FieldVector fields = {
        arrow::field("r", arrow::struct_({arrow::field("a", arrow::int32())}))};
    std::shared_ptr<arrow::Array> full =
        arrow::ipc::internal::json::ArrayFromJSON(arrow::struct_(fields),
                                                  R"([[{"a":1}],[{"a":2}],[{"a":3}],[{"a":4}]])")
            .ValueOrDie();
    const auto& full_struct = checked_cast<const arrow::StructArray&>(*full);
    arrow::Result<std::shared_ptr<arrow::Array>> wrapped =
        arrow::StructArray::Make({full_struct.field(0)->Slice(1, 3)}, {"r"});
    ASSERT_TRUE(wrapped.ok()) << wrapped.status().ToString();
    ::ArrowArray exported{};
    ASSERT_TRUE(arrow::ExportArray(*wrapped.ValueOrDie(), &exported).ok());

    auto probe = std::make_shared<int>(0);
    ASSERT_OK(AddArrowArrayLifetime(&exported, nullptr, probe));
    ASSERT_GT(probe.use_count(), 1);
    ArrowArrayRelease(&exported);
    ASSERT_EQ(probe.use_count(), 1);
}

TEST_F(VortexFileFormatTest, WriteThenReadSlicedStructColumn) {
    std::string path = PathUtil::JoinPath(directory_->Str(), "sliced-struct.vortex");
    std::shared_ptr<arrow::DataType> r_type =
        arrow::struct_({arrow::field("a", arrow::int32()), arrow::field("b", arrow::utf8())});
    arrow::FieldVector fields = {arrow::field("id", arrow::int32(), false),
                                 arrow::field("r", r_type)};
    std::shared_ptr<arrow::Schema> schema = arrow::schema(fields);
    std::shared_ptr<arrow::Array> expected =
        arrow::ipc::internal::json::ArrayFromJSON(
            arrow::struct_(fields),
            R"([[1,{"a":10,"b":"x"}],[2,{"a":20,"b":null}],[3,{"a":30,"b":"z"}],[4,{"a":40,"b":"w"}]])")
            .ValueOrDie();
    ASSERT_OK(WriteFile(path, schema, expected, /*batch_size=*/2));
    AssertReadWithBatchSizes(path, schema, expected, {1, 2, 4});
}

TEST_F(VortexFileFormatTest, RollingSizeIncludesBufferedBatches) {
    const std::string path = PathUtil::JoinPath(directory_->Str(), "rolling-size.vortex");
    auto vector_type =
        arrow::fixed_size_list(arrow::field("item", arrow::float32(), /*nullable=*/false), 3);
    auto schema = arrow::schema({arrow::field("id", arrow::int32(), /*nullable=*/false),
                                 arrow::field("embedding", vector_type, /*nullable=*/false)});
    std::shared_ptr<arrow::Array> written =
        arrow::ipc::internal::json::ArrayFromJSON(
            arrow::struct_(schema->fields()),
            R"([[1,[1,2,3]],[2,[2,3,4]],[3,[3,4,5]],[4,[4,5,6]]])")
            .ValueOrDie();
    ::ArrowSchema ffi_schema = {};
    ASSERT_TRUE(arrow::ExportSchema(*schema, &ffi_schema).ok());
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<WriterBuilder> writer_builder,
                         format_->CreateWriterBuilder(&ffi_schema, /*batch_size=*/2));
    writer_builder->WithMemoryPool(pool_);
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<OutputStream> output,
                         file_system_->Create(path, /*overwrite=*/false));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FormatWriter> writer,
                         writer_builder->Build(output, "zstd"));
    ASSERT_OK_AND_ASSIGN(bool full, writer->ReachTargetSize(/*suggested_check=*/true, 1));
    ASSERT_FALSE(full);
    for (int64_t offset : {0, 2}) {
        ::ArrowArray ffi_array = {};
        ASSERT_TRUE(arrow::ExportArray(*written->Slice(offset, 2), &ffi_array).ok());
        ASSERT_OK(writer->AddBatch(&ffi_array));
        ASSERT_OK_AND_ASSIGN(full, writer->ReachTargetSize(/*suggested_check=*/false, 1));
        ASSERT_FALSE(full);
        // Each two-row slice contributes 32 input bytes; Java estimates a compression ratio of 1/4.
        const int64_t target = (offset + 2) * 4;
        ASSERT_OK_AND_ASSIGN(full, writer->ReachTargetSize(/*suggested_check=*/true, target));
        ASSERT_TRUE(full);
        ASSERT_OK_AND_ASSIGN(full, writer->ReachTargetSize(/*suggested_check=*/true, target + 1));
        ASSERT_FALSE(full);
    }
    ASSERT_OK(writer->Finish());
    ASSERT_OK(output->Close());
    AssertReadWithBatchSizes(path, schema, written, {1, 3});
}

// Regression: Flush() between batches must be safe (it is serialized with the background writer
// task's writes on the host OutputStream) and must not lose or reorder any data.
TEST_F(VortexFileFormatTest, FlushBetweenBatchesThenRead) {
    std::string path = PathUtil::JoinPath(directory_->Str(), "flush-between.vortex");
    arrow::FieldVector fields = {arrow::field("id", arrow::int32(), false),
                                 arrow::field("name", arrow::utf8())};
    std::shared_ptr<arrow::Schema> schema = arrow::schema(fields);
    std::shared_ptr<arrow::Array> written =
        arrow::ipc::internal::json::ArrayFromJSON(arrow::struct_(fields),
                                                  R"([[1,"one"],[2,null],[3,"three"],[4,"four"]])")
            .ValueOrDie();

    ::ArrowSchema ffi_schema = {};
    ASSERT_TRUE(arrow::ExportSchema(*schema, &ffi_schema).ok());
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<WriterBuilder> writer_builder,
                         format_->CreateWriterBuilder(&ffi_schema, /*batch_size=*/2));
    writer_builder->WithMemoryPool(pool_);
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<OutputStream> output,
                         file_system_->Create(path, /*overwrite=*/false));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<FormatWriter> writer,
                         writer_builder->Build(output, "zstd"));
    for (int64_t offset = 0; offset < written->length(); offset += 2) {
        std::shared_ptr<arrow::Array> slice = written->Slice(offset, 2);
        ::ArrowArray ffi_array = {};
        ASSERT_TRUE(arrow::ExportArray(*slice, &ffi_array).ok());
        ASSERT_OK(writer->AddBatch(&ffi_array));
        ASSERT_OK(writer->Flush());
    }
    ASSERT_OK(writer->Finish());
    ASSERT_OK(output->Close());

    AssertReadWithBatchSizes(path, schema, written, {1, 2, 4});
}

// The IO callback bridge must surface a paimon IO failure as that paimon error, not Vortex's
// opaque "stream error": the callback can only hand a status code back across the FFI boundary, so
// the reader/writer stashes the real error and prefers it. `IOHook` injects a failure at the Nth
// LocalFile IO; the loop walks the injection point across every IO of the whole read (or write)
// workflow, so each failure position is checked, and stops once the point falls past the last IO
// and the workflow runs clean. `CHECK_HOOK_STATUS` continues the loop when the surfaced error is
// the injected one (proving it propagated), and fails the test on any other error.
TEST_F(VortexFileFormatTest, ReadSurfacesInjectedIOError) {
    std::string path = PathUtil::JoinPath(directory_->Str(), "read-io-error.vortex");
    // Nullable columns: ReadResultCollector imports batches through RecordBatch, whose
    // struct conversion drops NOT NULL; NOT NULL columns are covered by the ReadFile-based tests.
    arrow::FieldVector fields = {arrow::field("id", arrow::int32()),
                                 arrow::field("name", arrow::utf8())};
    std::shared_ptr<arrow::Schema> schema = arrow::schema(fields);
    std::shared_ptr<arrow::Array> written =
        arrow::ipc::internal::json::ArrayFromJSON(arrow::struct_(fields),
                                                  R"([[1,"one"],[2,null],[3,"three"]])")
            .ValueOrDie();
    // Write the fixture with the hook disarmed so only the read path is exercised below.
    ASSERT_OK(WriteFile(path, schema, written, /*batch_size=*/2));

    IOHook* io_hook = IOHook::GetInstance();
    bool run_complete = false;
    for (size_t i = 0; i < 200; i++) {
        ScopeGuard guard([io_hook]() { io_hook->Clear(); });
        io_hook->Reset(static_cast<int64_t>(i), IOHook::Mode::RETURN_ERROR);

        Result<std::unique_ptr<InputStream>> input = file_system_->Open(path);
        CHECK_HOOK_STATUS(input.status(), i);
        Result<std::unique_ptr<ReaderBuilder>> reader_builder =
            format_->CreateReaderBuilder(/*batch_size=*/2);
        CHECK_HOOK_STATUS(reader_builder.status(), i);
        reader_builder.value()->WithMemoryPool(pool_);

        std::shared_ptr<InputStream> input_stream = std::move(input).value();
        Result<std::unique_ptr<FileBatchReader>> reader =
            reader_builder.value()->Build(input_stream);
        CHECK_HOOK_STATUS(reader.status(), i);

        ::ArrowSchema ffi_schema = {};
        ASSERT_TRUE(arrow::ExportSchema(*schema, &ffi_schema).ok());
        CHECK_HOOK_STATUS(reader.value()->SetReadSchema(&ffi_schema, /*predicate=*/nullptr,
                                                        /*selection_bitmap=*/std::nullopt),
                          i);

        std::unique_ptr<FileBatchReader> owned_reader = std::move(reader).value();
        Result<std::shared_ptr<arrow::ChunkedArray>> collected =
            paimon::test::ReadResultCollector::CollectResult(std::move(owned_reader));
        CHECK_HOOK_STATUS(collected.status(), i);
        arrow::Result<std::shared_ptr<arrow::Array>> concat_result =
            arrow::Concatenate(collected.value()->chunks(), arrow_pool_.get());
        ASSERT_TRUE(concat_result.ok()) << concat_result.status().ToString();
        std::shared_ptr<arrow::Array> actual = concat_result.ValueOrDie();
        ASSERT_TRUE(actual->Equals(written))
            << "actual: " << actual->ToString() << "\nexpected: " << written->ToString();
        run_complete = true;
        break;
    }
    ASSERT_TRUE(run_complete);
}

TEST_F(VortexFileFormatTest, WriteSurfacesInjectedIOError) {
    std::string path = PathUtil::JoinPath(directory_->Str(), "write-io-error.vortex");
    arrow::FieldVector fields = {arrow::field("id", arrow::int32(), false)};
    std::shared_ptr<arrow::Schema> schema = arrow::schema(fields);
    std::shared_ptr<arrow::Array> data =
        arrow::ipc::internal::json::ArrayFromJSON(arrow::struct_(fields), R"([[1],[2],[3]])")
            .ValueOrDie();

    IOHook* io_hook = IOHook::GetInstance();
    bool run_complete = false;
    for (size_t i = 0; i < 200; i++) {
        ScopeGuard guard([io_hook]() { io_hook->Clear(); });
        io_hook->Reset(static_cast<int64_t>(i), IOHook::Mode::RETURN_ERROR);

        ::ArrowSchema ffi_schema = {};
        ASSERT_TRUE(arrow::ExportSchema(*schema, &ffi_schema).ok());
        Result<std::unique_ptr<WriterBuilder>> writer_builder =
            format_->CreateWriterBuilder(&ffi_schema, /*batch_size=*/2);
        CHECK_HOOK_STATUS(writer_builder.status(), i);
        writer_builder.value()->WithMemoryPool(pool_);

        Result<std::unique_ptr<OutputStream>> output =
            file_system_->Create(path, /*overwrite=*/true);
        CHECK_HOOK_STATUS(output.status(), i);
        std::shared_ptr<OutputStream> output_stream = std::move(output).value();

        Result<std::unique_ptr<FormatWriter>> writer =
            writer_builder.value()->Build(output_stream, "zstd");
        CHECK_HOOK_STATUS(writer.status(), i);

        ::ArrowArray ffi_array = {};
        ASSERT_TRUE(arrow::ExportArray(*data, &ffi_array).ok());
        CHECK_HOOK_STATUS(writer.value()->AddBatch(&ffi_array), i);
        CHECK_HOOK_STATUS(writer.value()->Finish(), i);
        CHECK_HOOK_STATUS(output_stream->Close(), i);
        // The write survived every injected position; stop injecting and verify the bytes.
        io_hook->Clear();
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::Array> actual,
                             ReadFile(path, schema, /*batch_size=*/2, /*expected_row_count=*/3));
        ASSERT_TRUE(actual->Equals(data)) << actual->ToString() << "\nvs\n" << data->ToString();
        run_complete = true;
        break;
    }
    ASSERT_TRUE(run_complete);
}

// Selection pushdown must preserve physical row ids across output batches.
TEST_F(VortexFileFormatTest, SelectionPushdownReturnsSelectedRowsAndPhysicalRowIds) {
    constexpr int64_t kRows = 10;
    arrow::Int32Builder id_builder;
    arrow::StringBuilder name_builder;
    for (int64_t i = 0; i < kRows; ++i) {
        ASSERT_TRUE(id_builder.Append(static_cast<int32_t>(i * 10)).ok());
        ASSERT_TRUE(name_builder.Append(fmt::format("row_{}", i)).ok());
    }
    std::shared_ptr<arrow::Array> id_array;
    std::shared_ptr<arrow::Array> name_array;
    ASSERT_TRUE(id_builder.Finish(&id_array).ok());
    ASSERT_TRUE(name_builder.Finish(&name_array).ok());
    arrow::FieldVector fields = {arrow::field("id", arrow::int32(), false),
                                 arrow::field("name", arrow::utf8())};
    std::shared_ptr<arrow::Schema> schema = arrow::schema(fields);
    std::shared_ptr<arrow::Array> data =
        arrow::StructArray::Make({id_array, name_array}, fields).ValueOrDie();

    std::string path = PathUtil::JoinPath(directory_->Str(), "selection.vortex");
    ASSERT_OK(WriteFile(path, schema, data, /*batch_size=*/4));

    // Select physical rows {1, 3, 5, 7}; their id values are {10, 30, 50, 70}.
    RoaringBitmap32 selection = RoaringBitmap32::From({1, 3, 5, 7});

    // batch_size=2 spreads the 4 selected rows over two batches, exercising the cross-batch row id.
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<ReaderBuilder> reader_builder,
                         format_->CreateReaderBuilder(/*batch_size=*/2));
    reader_builder->WithMemoryPool(pool_);
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<InputStream> input, file_system_->Open(path));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileBatchReader> reader, reader_builder->Build(input));
    ::ArrowSchema ffi_schema = {};
    ASSERT_TRUE(arrow::ExportSchema(*schema, &ffi_schema).ok());
    ASSERT_OK(reader->SetReadSchema(&ffi_schema, /*predicate=*/nullptr, selection));

    std::vector<int32_t> got_ids;
    std::vector<uint64_t> got_row_ids;
    while (true) {
        ASSERT_OK_AND_ASSIGN(BatchReader::ReadBatch batch, reader->NextBatch());
        if (BatchReader::IsEofBatch(batch)) {
            break;
        }
        std::shared_ptr<arrow::Array> arr =
            arrow::ImportArray(batch.first.get(), batch.second.get()).ValueOrDie();
        std::shared_ptr<arrow::Int32Array> id_col = checked_pointer_cast<arrow::Int32Array>(
            checked_pointer_cast<arrow::StructArray>(arr)->GetFieldByName("id"));
        for (int64_t i = 0; i < arr->length(); ++i) {
            got_ids.push_back(id_col->Value(i));
            ASSERT_OK_AND_ASSIGN(uint64_t row_id,
                                 reader->GetPreviousBatchFileRowId(static_cast<uint64_t>(i)));
            got_row_ids.push_back(row_id);
        }
    }
    ASSERT_EQ(got_ids, (std::vector<int32_t>{10, 30, 50, 70}));
    ASSERT_EQ(got_row_ids, (std::vector<uint64_t>{1, 3, 5, 7}));
}

TEST_F(VortexFileFormatTest, DenseSelectionPreservesPhysicalRowIdsAndNullValues) {
    constexpr int32_t kRows = 70000;
    constexpr int32_t kDeletedRow = 65536;
    arrow::Int32Builder id_builder;
    arrow::Int32Builder value_builder;
    for (int32_t row = 0; row < kRows; ++row) {
        ASSERT_TRUE(id_builder.Append(row).ok());
        if (row % 17 == 0) {
            ASSERT_TRUE(value_builder.AppendNull().ok());
        } else {
            ASSERT_TRUE(value_builder.Append(row * 10).ok());
        }
    }
    std::shared_ptr<arrow::Array> ids;
    std::shared_ptr<arrow::Array> values;
    ASSERT_TRUE(id_builder.Finish(&ids).ok());
    ASSERT_TRUE(value_builder.Finish(&values).ok());
    const auto schema = arrow::schema(
        {arrow::field("id", arrow::int32(), false), arrow::field("value", arrow::int32())});
    const auto data = arrow::StructArray::Make({ids, values}, schema->fields()).ValueOrDie();
    const std::string path = PathUtil::JoinPath(directory_->Str(), "dense-selection.vortex");
    ASSERT_OK(WriteFile(path, schema, data, /*batch_size=*/1024));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileBatchReader> reader,
                         CreateReader(path, /*batch_size=*/127));
    RoaringBitmap32 selection;
    selection.AddRange(0, kRows);
    selection.RemoveRange(kDeletedRow, kDeletedRow + 1);
    ASSERT_OK(ConfigureReader(reader.get(), schema, nullptr, selection));
    uint64_t emitted = 0;
    while (true) {
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::Array> array, ReadNextBatch(reader.get()));
        if (array == nullptr) {
            break;
        }
        ASSERT_TRUE(array->ValidateFull().ok());
        const auto& batch = checked_cast<const arrow::StructArray&>(*array);
        const auto& batch_ids = checked_cast<const arrow::Int32Array&>(*batch.field(0));
        const auto& batch_values = checked_cast<const arrow::Int32Array&>(*batch.field(1));
        // Reverse requests also check that physical-id lookup does not depend on call order.
        for (int64_t i = array->length(); i > 0; --i) {
            const uint64_t output_row = emitted + static_cast<uint64_t>(i - 1);
            const uint64_t expected_row = output_row + (output_row >= kDeletedRow ? 1 : 0);
            ASSERT_OK_AND_ASSIGN(uint64_t physical_row,
                                 reader->GetPreviousBatchFileRowId(static_cast<uint64_t>(i - 1)));
            ASSERT_EQ(physical_row, expected_row);
            ASSERT_EQ(batch_ids.Value(i - 1), static_cast<int32_t>(expected_row));
            ASSERT_EQ(batch_values.IsNull(i - 1), expected_row % 17 == 0);
            if (!batch_values.IsNull(i - 1)) {
                ASSERT_EQ(batch_values.Value(i - 1), static_cast<int32_t>(expected_row * 10));
            }
        }
        emitted += static_cast<uint64_t>(array->length());
    }
    ASSERT_EQ(emitted, uint64_t{kRows - 1});
    ASSERT_NOK_WITH_MSG(reader->GetPreviousBatchFileRowId(0), "last Vortex batch was EOF");
}

TEST_F(VortexFileFormatTest, DenseAndSparseSelectionsPreservePhysicalRowIds) {
    ASSERT_OK_AND_ASSIGN(std::string path, WriteReaderTestFile());
    const std::vector<std::vector<int32_t>> selections = {
        {1, 2, 3, 4, 5}, {0, 1, 2, 3, 4}, {0, 1, 4, 5}, {2, 3, 4, 5},
        {0, 1, 2, 3},    {0, 2, 3, 5},    {0, 5}};
    for (const auto& selected_rows : selections) {
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileBatchReader> reader, CreateReader(path));
        ASSERT_OK(ConfigureReader(reader.get(), ReaderTestSchema(), nullptr,
                                  RoaringBitmap32::From(selected_rows)));
        std::vector<uint64_t> actual;
        while (true) {
            ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::Array> array, ReadNextBatch(reader.get()));
            if (array == nullptr) {
                break;
            }
            const size_t offset = actual.size();
            actual.resize(offset + static_cast<size_t>(array->length()));
            for (int64_t i = array->length(); i > 0; --i) {
                ASSERT_OK_AND_ASSIGN(
                    uint64_t row, reader->GetPreviousBatchFileRowId(static_cast<uint64_t>(i - 1)));
                actual[offset + static_cast<size_t>(i - 1)] = row;
            }
        }
        ASSERT_EQ(actual, (std::vector<uint64_t>(selected_rows.begin(), selected_rows.end())));
    }
}

TEST_F(VortexFileFormatTest, BitmapWindowsPreservePhysicalRowIdsWithFilter) {
    ASSERT_OK_AND_ASSIGN(std::string path, WriteReaderTestFile());
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileBatchReader> reader, CreateReader(path));
    const auto predicate = PredicateBuilder::GreaterOrEqual(0, "id", FieldType::INT, Literal(2));
    ASSERT_OK(
        ConfigureReader(reader.get(), ReaderTestSchema(), predicate, RoaringBitmap32::From({2})));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::Array> batch, ReadNextBatch(reader.get()));
    ASSERT_NE(batch, nullptr);
    ASSERT_EQ(batch->length(), 1);
    ASSERT_OK_AND_ASSIGN(uint64_t row, reader->GetPreviousBatchFileRowId(0));
    ASSERT_EQ(row, 2u);

    ASSERT_OK(ConfigureReader(reader.get(), ReaderTestSchema(), predicate,
                              RoaringBitmap32::From({1, 3, 5})));
    ASSERT_OK_AND_ASSIGN(std::vector<uint64_t> rows, CollectNativeRowIds(std::move(reader)));
    ASSERT_EQ(rows, (std::vector<uint64_t>{3, 5}));
}

TEST_F(VortexFileFormatTest, FullEmptyAndDenseSelectionsCanBeReconfigured) {
    ASSERT_OK_AND_ASSIGN(std::string path, WriteReaderTestFile());
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileBatchReader> reader, CreateReader(path));
    RoaringBitmap32 full;
    full.AddRange(0, 6);
    ASSERT_OK(ConfigureReader(reader.get(), ReaderTestSchema(), nullptr, full));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::Array> first, ReadNextBatch(reader.get()));
    ASSERT_NE(first, nullptr);
    ASSERT_EQ(first->length(), 2);
    ASSERT_OK_AND_ASSIGN(uint64_t row, reader->GetPreviousBatchFileRowId(1));
    ASSERT_EQ(row, uint64_t{1});

    ASSERT_OK(ConfigureReader(reader.get(), ReaderTestSchema(), nullptr, RoaringBitmap32()));
    ASSERT_OK_AND_ASSIGN(first, ReadNextBatch(reader.get()));
    ASSERT_EQ(first, nullptr);
    ASSERT_NOK_WITH_MSG(reader->GetPreviousBatchFileRowId(0), "no Vortex batch has been read yet");
    ASSERT_OK(ConfigureReader(reader.get(), ReaderTestSchema(), nullptr,
                              RoaringBitmap32::From({1, 2, 3, 4, 5})));
    ASSERT_OK_AND_ASSIGN(first, ReadNextBatch(reader.get()));
    ASSERT_OK_AND_ASSIGN(row, reader->GetPreviousBatchFileRowId(0));
    ASSERT_EQ(row, uint64_t{1});
    ASSERT_OK_AND_ASSIGN(row, reader->GetPreviousBatchFileRowId(1));
    ASSERT_EQ(row, uint64_t{2});
    ASSERT_OK_AND_ASSIGN(first, ReadNextBatch(reader.get()));
    ASSERT_OK_AND_ASSIGN(row, reader->GetPreviousBatchFileRowId(0));
    ASSERT_EQ(row, uint64_t{3});
    ASSERT_OK(ConfigureReader(reader.get(), ReaderTestSchema()));
    ASSERT_OK_AND_ASSIGN(first, ReadNextBatch(reader.get()));
    ASSERT_OK_AND_ASSIGN(row, reader->GetPreviousBatchFileRowId(0));
    ASSERT_EQ(row, uint64_t{0});
}

TEST_F(VortexFileFormatTest, NativePredicateErrorsPropagateFromLazyScanCreation) {
    ASSERT_OK_AND_ASSIGN(std::string path, WriteReaderTestFile());
    const Literal invalid_utf8(FieldType::STRING, "\xff", 1);
    const std::shared_ptr<Predicate> invalid =
        PredicateBuilder::Equal(1, "name", FieldType::STRING, invalid_utf8);
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileBatchReader> reader, CreateReader(path));
    ASSERT_OK(ConfigureReader(reader.get(), ReaderTestSchema(), invalid));
    ASSERT_NOK_WITH_MSG(reader->NextBatch(), "invalid utf-8");

    const std::shared_ptr<Predicate> valid =
        PredicateBuilder::Equal(0, "id", FieldType::INT, Literal(int32_t{1}));
    ASSERT_OK(ConfigureReader(reader.get(), ReaderTestSchema(), valid));
    ASSERT_OK_AND_ASSIGN(std::vector<uint64_t> row_ids, CollectNativeRowIds(std::move(reader)));
    ASSERT_EQ(row_ids, (std::vector<uint64_t>{1}));
}

TEST_F(VortexFileFormatTest, DateRangePredicateBeyondJiffRangeExcludesNullRows) {
    const auto schema = arrow::schema({arrow::field("date", arrow::date32())});
    const auto data = arrow::ipc::internal::json::ArrayFromJSON(arrow::struct_(schema->fields()),
                                                                "[[0],[1],[null],[-1]]");
    ASSERT_TRUE(data.ok()) << data.status().ToString();
    const std::string path = PathUtil::JoinPath(directory_->Str(), "date-bounds.vortex");
    ASSERT_OK(WriteFile(path, schema, data.ValueOrDie(), /*batch_size=*/2));

    const auto predicate = PredicateBuilder::LessThan(
        0, "date", FieldType::DATE, Literal(FieldType::DATE, std::numeric_limits<int32_t>::max()));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileBatchReader> reader, CreateReader(path));
    ASSERT_OK(ConfigureReader(reader.get(), schema, predicate));
    AssertNativeAndResidualRows(std::move(reader), predicate, data.ValueOrDie(), {0, 1, 3},
                                {0, 1, 3});
}

TEST_F(VortexFileFormatTest, IoCoalesceOptionsValidateLimitsAtReaderBuild) {
    const std::string path = PathUtil::JoinPath(directory_->Str(), "io-coalesce-limits.vortex");
    const auto schema = arrow::schema({arrow::field("id", arrow::int32())});
    const auto data =
        arrow::ipc::internal::json::ArrayFromJSON(arrow::struct_(schema->fields()), "[[1]]")
            .ValueOrDie();
    ASSERT_OK(WriteFile(path, schema, data, /*batch_size=*/2));

    struct LimitCase {
        std::map<std::string, std::string> options;
        const char* error;
    };
    const std::string max_limit = std::to_string(std::numeric_limits<int64_t>::max());
    const std::string above_limit =
        std::to_string(static_cast<uint64_t>(std::numeric_limits<int64_t>::max()) + 1);
    // Single overrides are checked against the other option's default.
    const LimitCase cases[] = {
        {{{kVortexReadIoCoalesceMaxGap, "16777216"}}, nullptr},
        {{{kVortexReadIoCoalesceMaxSize, "1048576"}}, nullptr},
        {{{kVortexReadIoCoalesceMaxGap, max_limit}, {kVortexReadIoCoalesceMaxSize, max_limit}},
         nullptr},
        {{{kVortexReadIoCoalesceMaxSize, "0"}}, "coalesced max_size must be positive"},
        {{{kVortexReadIoCoalesceMaxGap, "17"}, {kVortexReadIoCoalesceMaxSize, "16"}},
         "coalesced max_gap must not exceed max_size"},
        {{{kVortexReadIoCoalesceMaxGap, "16777217"}}, "coalesced max_gap must not exceed max_size"},
        {{{kVortexReadIoCoalesceMaxSize, "1048575"}}, "coalesced max_gap must not exceed max_size"},
        {{{kVortexReadIoCoalesceMaxGap, above_limit}, {kVortexReadIoCoalesceMaxSize, above_limit}},
         "coalesced max_size must not exceed INT64_MAX"},
    };
    for (const auto& test_case : cases) {
        SCOPED_TRACE(::testing::PrintToString(test_case.options));
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<FileFormat> format,
                             FileFormatFactory::Get("vortex", test_case.options));
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<ReaderBuilder> builder,
                             format->CreateReaderBuilder(2));
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<InputStream> input, file_system_->Open(path));
        Result<std::unique_ptr<FileBatchReader>> result = builder->Build(input);
        if (test_case.error == nullptr) {
            ASSERT_OK(result);
            ASSERT_NE(result.value(), nullptr);
        } else {
            ASSERT_NOK_WITH_MSG(
                result, fmt::format("open Vortex callback data source: {}", test_case.error));
        }
    }
}

TEST_F(VortexFileFormatTest, IoCoalesceOptionsChangePhysicalReadRanges) {
    // Both payload start offsets must fit within max-gap regardless of which read is polled first.
    constexpr int32_t kRows = 1536;
    constexpr int32_t kPayloadBytes = 512;
    constexpr int64_t kMaxGap = 2LL << 20;
    constexpr int64_t kSmallMaxSize = 2LL << 20;
    constexpr int64_t kLargeMaxSize = 4LL << 20;
    constexpr int64_t kLargeRead = 128LL << 10;
    arrow::Int32Builder id_builder;
    arrow::BinaryBuilder left_builder;
    arrow::BinaryBuilder omitted_builder;
    arrow::BinaryBuilder right_builder;
    uint64_t state = 0x9e3779b97f4a7c15ULL;
    for (int32_t row = 0; row < kRows; ++row) {
        ASSERT_TRUE(id_builder.Append(row).ok());
        for (arrow::BinaryBuilder* builder : {&left_builder, &omitted_builder, &right_builder}) {
            std::string bytes(kPayloadBytes, '\0');
            for (char& byte : bytes) {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                byte = static_cast<char>(state & 0xff);
            }
            ASSERT_TRUE(builder->Append(bytes).ok());
        }
    }
    std::shared_ptr<arrow::Array> ids;
    std::shared_ptr<arrow::Array> left;
    std::shared_ptr<arrow::Array> omitted;
    std::shared_ptr<arrow::Array> right;
    ASSERT_TRUE(id_builder.Finish(&ids).ok());
    ASSERT_TRUE(left_builder.Finish(&left).ok());
    ASSERT_TRUE(omitted_builder.Finish(&omitted).ok());
    ASSERT_TRUE(right_builder.Finish(&right).ok());
    const auto schema = arrow::schema({arrow::field("id", arrow::int32(), false),
                                       arrow::field("left", arrow::binary(), false),
                                       arrow::field("omitted", arrow::binary(), false),
                                       arrow::field("right", arrow::binary(), false)});
    const auto data =
        arrow::StructArray::Make({ids, left, omitted, right}, schema->fields()).ValueOrDie();
    const std::string path = PathUtil::JoinPath(directory_->Str(), "io-coalesce-ranges.vortex");
    // Distinct high-entropy columns leave a real unprojected payload between the two read columns.
    ASSERT_OK(WriteFile(path, schema, data, /*batch_size=*/kRows));
    const auto projection = arrow::schema({schema->field(1), schema->field(3)});
    const auto predicate = PredicateBuilder::GreaterOrEqual(
        0, "id", FieldType::INT, Literal(static_cast<int32_t>(kRows / 2)));
    const auto& expected_left = checked_cast<const arrow::BinaryArray&>(*left);
    const auto& expected_right = checked_cast<const arrow::BinaryArray&>(*right);
    const std::vector<std::map<std::string, std::string>> option_sets = {
        {{kVortexReadIoCoalesceMaxGap, "0"},
         {kVortexReadIoCoalesceMaxSize, std::to_string(kLargeMaxSize)}},
        {{kVortexReadIoCoalesceMaxGap, std::to_string(kMaxGap)},
         {kVortexReadIoCoalesceMaxSize, std::to_string(kLargeMaxSize)}},
        {{kVortexReadIoCoalesceMaxGap, std::to_string(kMaxGap)},
         {kVortexReadIoCoalesceMaxSize, std::to_string(kSmallMaxSize)}},
    };
    std::vector<std::vector<std::pair<int64_t, int64_t>>> physical_reads;
    for (size_t i = 0; i < option_sets.size(); ++i) {
        SCOPED_TRACE(i);
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<FileFormat> format,
                             FileFormatFactory::Get("vortex", option_sets[i]));
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<ReaderBuilder> builder,
                             format->CreateReaderBuilder(/*batch_size=*/64));
        builder->WithMemoryPool(pool_);
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<InputStream> input, file_system_->Open(path));
        auto tracking = std::make_shared<ReadAtTrackingInputStream>(std::move(input));
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileBatchReader> reader, builder->Build(tracking));
        ASSERT_OK(ConfigureReader(reader.get(), projection, predicate));
        // Opening the file reads its footer outside the segment coalescer under test.
        tracking->ClearReadAtRanges();
        int64_t expected_row = kRows / 2;
        while (true) {
            ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::Array> array, ReadNextBatch(reader.get()));
            if (array == nullptr) {
                break;
            }
            ASSERT_TRUE(array->ValidateFull().ok());
            ASSERT_TRUE(array->type()->Equals(arrow::struct_(projection->fields())));
            const auto& batch = checked_cast<const arrow::StructArray&>(*array);
            const auto& actual_left = checked_cast<const arrow::BinaryArray&>(*batch.field(0));
            const auto& actual_right = checked_cast<const arrow::BinaryArray&>(*batch.field(1));
            for (int64_t row = 0; row < array->length(); ++row) {
                ASSERT_LT(expected_row, kRows);
                ASSERT_OK_AND_ASSIGN(uint64_t physical_row,
                                     reader->GetPreviousBatchFileRowId(static_cast<uint64_t>(row)));
                ASSERT_EQ(physical_row, static_cast<uint64_t>(expected_row));
                ASSERT_EQ(actual_left.GetString(row), expected_left.GetString(expected_row));
                ASSERT_EQ(actual_right.GetString(row), expected_right.GetString(expected_row));
                ++expected_row;
            }
        }
        ASSERT_EQ(expected_row, kRows);
        reader.reset();
        physical_reads.push_back(tracking->GetReadAtRanges());
    }

    auto baseline = physical_reads[0];
    std::sort(baseline.begin(), baseline.end());
    const auto covers = [](const std::pair<int64_t, int64_t>& merged,
                           const std::pair<int64_t, int64_t>& first,
                           const std::pair<int64_t, int64_t>& second) {
        return merged.first <= first.first &&
               merged.first + merged.second >= second.first + second.second;
    };
    bool observed_limited_merge = false;
    for (size_t i = 0; i < baseline.size(); ++i) {
        if (baseline[i].second <= kLargeRead) {
            continue;
        }
        for (size_t j = i + 1; j < baseline.size(); ++j) {
            const int64_t hole = baseline[j].first - (baseline[i].first + baseline[i].second);
            const int64_t span = baseline[j].first + baseline[j].second - baseline[i].first;
            if (baseline[j].second <= kLargeRead || hole <= kLargeRead || hole > kMaxGap ||
                span <= kSmallMaxSize + (64LL << 10)) {
                continue;
            }
            const bool merged = std::any_of(
                physical_reads[1].begin(), physical_reads[1].end(),
                [&](const auto& range) { return covers(range, baseline[i], baseline[j]); });
            const bool limited = std::any_of(
                physical_reads[2].begin(), physical_reads[2].end(),
                [&](const auto& range) { return covers(range, baseline[i], baseline[j]); });
            observed_limited_merge |= merged && !limited;
        }
    }
    ASSERT_TRUE(observed_limited_merge)
        << "Expected a large read to bridge two baseline payload reads only with the larger span: "
        << ::testing::PrintToString(physical_reads);
}

TEST_F(VortexFileFormatTest, MembershipMaximumIsReaderLocalAndAppliesWithProjection) {
    const std::string path = PathUtil::JoinPath(directory_->Str(), "membership-limits.vortex");
    const arrow::FieldVector fields = {arrow::field("id", arrow::int32()),
                                       arrow::field("payload", arrow::utf8())};
    const auto schema = arrow::schema(fields);
    const auto data = arrow::ipc::internal::json::ArrayFromJSON(
        arrow::struct_(fields), R"([[null,"null-id"],[0,"zero"],[100,"hundred"],[1,"one"]])");
    ASSERT_TRUE(data.ok()) << data.status().ToString();
    ASSERT_OK(WriteFile(path, schema, data.ValueOrDie(), /*batch_size=*/4));

    struct MembershipCase {
        int32_t size;
        const char* maximum;
        bool pushed;
    };
    const std::vector<MembershipCase> cases = {
        {32, "", true}, {33, "", false}, {33, "33", true}, {33, "0", false}};
    const auto projection = arrow::schema({fields[1]});
    const std::vector<uint64_t> all_rows = {0, 1, 2, 3};
    std::vector<std::unique_ptr<FileBatchReader>> readers;
    // Create all readers before scanning to verify that later overrides do not affect earlier
    // readers. The filter column is not part of the projected schema.
    for (const MembershipCase& test_case : cases) {
        std::vector<Literal> literals;
        for (int32_t value = 0; value < test_case.size; ++value) {
            literals.emplace_back(value);
        }
        const auto predicate = PredicateBuilder::In(0, "id", FieldType::INT, literals);
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileBatchReader> reader,
                             CreatePredicateReader(path, projection, predicate, test_case.maximum));
        readers.push_back(std::move(reader));
    }
    const std::vector<uint64_t> matches = {1, 3};
    for (size_t i = 0; i < cases.size(); ++i) {
        SCOPED_TRACE(fmt::format("size={}, maximum={}", cases[i].size, cases[i].maximum));
        ASSERT_OK_AND_ASSIGN(std::vector<uint64_t> rows,
                             CollectNativeRowIds(std::move(readers[i])));
        ASSERT_EQ(rows, cases[i].pushed ? matches : all_rows);
    }

    const auto equality = PredicateBuilder::Equal(0, "id", FieldType::INT, Literal(int32_t{0}));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileBatchReader> reader,
                         CreatePredicateReader(path, projection, equality, /*max_values=*/"0"));
    ASSERT_OK_AND_ASSIGN(std::vector<uint64_t> rows, CollectNativeRowIds(std::move(reader)));
    ASSERT_EQ(rows, (std::vector<uint64_t>{1}));
}

TEST_F(VortexFileFormatTest, FilterPushdownOnBinaryColumn) {
    arrow::BinaryBuilder builder;
    ASSERT_TRUE(builder.Append("").ok());
    ASSERT_TRUE(builder.Append("a").ok());
    ASSERT_TRUE(builder.Append("a\0\x7f", 3).ok());
    ASSERT_TRUE(builder.Append("a\0\xff", 3).ok());
    ASSERT_TRUE(builder.Append("\xff", 1).ok());
    ASSERT_TRUE(builder.AppendNull().ok());
    const auto schema = arrow::schema({arrow::field("value", arrow::binary())});
    const auto data =
        arrow::StructArray::Make({builder.Finish().ValueOrDie()}, schema->fields()).ValueOrDie();
    const auto path = PathUtil::JoinPath(directory_->Str(), "binary-predicates.vortex");
    ASSERT_OK(WriteFile(path, schema, data, /*batch_size=*/6));

    auto check = [&](const std::shared_ptr<Predicate>& predicate,
                     const std::vector<uint64_t>& expected) {
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileBatchReader> reader,
                             CreatePredicateReader(path, schema, predicate, /*max_values=*/""));
        AssertNativeAndResidualRows(std::move(reader), predicate, data, expected, expected);
    };
    constexpr FieldType kType = FieldType::BINARY;
    const Literal value(kType, "a\0\xff", 3);
    check(PredicateBuilder::Equal(0, "value", kType, value), {3});
    check(PredicateBuilder::NotEqual(0, "value", kType, value), {0, 1, 2, 4});
    check(PredicateBuilder::LessThan(0, "value", kType, value), {0, 1, 2});
    check(PredicateBuilder::LessOrEqual(0, "value", kType, value), {0, 1, 2, 3});
    check(PredicateBuilder::GreaterThan(0, "value", kType, value), {4});
    check(PredicateBuilder::GreaterOrEqual(0, "value", kType, value), {3, 4});
    const std::vector<Literal> literals = {Literal(kType, "", 0), value};
    check(PredicateBuilder::In(0, "value", kType, literals), {0, 3});
    check(PredicateBuilder::NotIn(0, "value", kType, literals), {1, 2, 4});
}

TEST_F(VortexFileFormatTest, FilterPushdownOnDateColumn) {
    constexpr int64_t kRows = 10;
    arrow::Date32Builder date_builder;
    for (int64_t i = 0; i < kRows; ++i) {
        ASSERT_TRUE(date_builder.Append(static_cast<int32_t>(18000 + i)).ok());
    }
    std::shared_ptr<arrow::Array> date_array;
    ASSERT_TRUE(date_builder.Finish(&date_array).ok());
    arrow::FieldVector fields = {arrow::field("d", arrow::date32(), false)};
    std::shared_ptr<arrow::Schema> schema = arrow::schema(fields);
    std::shared_ptr<arrow::Array> data =
        arrow::StructArray::Make({date_array}, fields).ValueOrDie();

    std::string path = PathUtil::JoinPath(directory_->Str(), "filter_date.vortex");
    ASSERT_OK(WriteFile(path, schema, data, /*batch_size=*/4));

    // DATE literals use epoch days; d > 18005 keeps physical rows 6..9.
    std::shared_ptr<Predicate> predicate = PredicateBuilder::GreaterThan(
        /*field_index=*/0, "d", FieldType::DATE, Literal(FieldType::DATE, 18005));

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<ReaderBuilder> reader_builder,
                         format_->CreateReaderBuilder(/*batch_size=*/3));
    reader_builder->WithMemoryPool(pool_);
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<InputStream> input, file_system_->Open(path));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileBatchReader> reader, reader_builder->Build(input));
    ::ArrowSchema ffi_schema = {};
    ASSERT_TRUE(arrow::ExportSchema(*schema, &ffi_schema).ok());
    ASSERT_OK(reader->SetReadSchema(&ffi_schema, predicate, /*selection_bitmap=*/std::nullopt));

    std::vector<int32_t> got_days;
    std::vector<uint64_t> got_row_ids;
    while (true) {
        ASSERT_OK_AND_ASSIGN(BatchReader::ReadBatch batch, reader->NextBatch());
        if (BatchReader::IsEofBatch(batch)) {
            break;
        }
        std::shared_ptr<arrow::Array> arr =
            arrow::ImportArray(batch.first.get(), batch.second.get()).ValueOrDie();
        std::shared_ptr<arrow::Date32Array> date_column = checked_pointer_cast<arrow::Date32Array>(
            checked_pointer_cast<arrow::StructArray>(arr)->GetFieldByName("d"));
        for (int64_t i = 0; i < arr->length(); ++i) {
            got_days.push_back(date_column->Value(i));
            ASSERT_OK_AND_ASSIGN(uint64_t row_id,
                                 reader->GetPreviousBatchFileRowId(static_cast<uint64_t>(i)));
            got_row_ids.push_back(row_id);
        }
    }
    ASSERT_EQ(got_days, (std::vector<int32_t>{18006, 18007, 18008, 18009}));
    ASSERT_EQ(got_row_ids, (std::vector<uint64_t>{6, 7, 8, 9}));
}

TEST_F(VortexFileFormatTest, ReaderWithoutReadSchemaReturnsFullDataAndChecksRowIdBounds) {
    ASSERT_OK_AND_ASSIGN(std::string path, WriteReaderTestFile());
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileBatchReader> reader, CreateReader(path));
    ASSERT_NOK_WITH_MSG(reader->GetPreviousBatchFileRowId(0), "no Vortex batch has been read yet");
    ASSERT_OK_AND_ASSIGN(uint64_t total_rows, reader->GetNumberOfRows());
    ASSERT_EQ(total_rows, uint64_t{6});
    uint64_t rows = 0;
    while (true) {
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::Array> array, ReadNextBatch(reader.get()));
        if (array == nullptr) {
            break;
        }
        ASSERT_TRUE(array->ValidateFull().ok());
        ASSERT_TRUE(array->type()->Equals(arrow::struct_(ReaderTestSchema()->fields())));
        ASSERT_OK_AND_ASSIGN(uint64_t first_row, reader->GetPreviousBatchFileRowId(0));
        ASSERT_EQ(first_row, rows);
        const uint64_t max_row_id = std::numeric_limits<uint64_t>::max();
        for (uint64_t row_id : {static_cast<uint64_t>(array->length()), max_row_id}) {
            ASSERT_NOK_WITH_MSG(
                reader->GetPreviousBatchFileRowId(row_id),
                fmt::format("batch row id {} is out of range {}", row_id, array->length()));
        }
        rows += static_cast<uint64_t>(array->length());
    }
    ASSERT_EQ(rows, total_rows);
    ASSERT_NOK_WITH_MSG(reader->GetPreviousBatchFileRowId(0), "last Vortex batch was EOF");
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::Array> repeated_eof, ReadNextBatch(reader.get()));
    ASSERT_EQ(repeated_eof, nullptr);
}

TEST_F(VortexFileFormatTest, NativeWorkerPoolKeepsLargestRequest) {
    ASSERT_OK_AND_ASSIGN(std::string path, WriteReaderTestFile());
    // The fixture writer can start workers, so reset the shared count before opening readers.
    vx_runtime_set_worker_threads(0);
    ASSERT_EQ(0u, vx_runtime_worker_count());
    size_t expected_workers = 0;
    for (uint32_t workers : {0u, 6u, 2u}) {
        SCOPED_TRACE(workers);
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileBatchReader> reader,
                             CreateReader(path, /*batch_size=*/2, workers));
        ASSERT_EQ(workers,
                  checked_cast<const VortexFileBatchReader*>(reader.get())->prefetch_workers_);
        ASSERT_OK(ConfigureReader(reader.get(), ReaderTestSchema()));
        ASSERT_OK_AND_ASSIGN(std::vector<uint64_t> rows, CollectNativeRowIds(std::move(reader)));
        expected_workers = std::max<size_t>(expected_workers, workers);
        ASSERT_EQ(expected_workers, vx_runtime_worker_count());
        ASSERT_EQ((std::vector<uint64_t>{0, 1, 2, 3, 4, 5}), rows);
    }
}

TEST_F(VortexFileFormatTest, WorkerSettingsPreserveBatchesWithDeletionVector) {
    ASSERT_OK_AND_ASSIGN(std::string path, WriteReaderTestFile());
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileBatchReader> zero_workers,
                         CreateReader(path, /*batch_size=*/2, /*workers=*/0));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileBatchReader> default_workers, CreateReader(path));
    const auto predicate = PredicateBuilder::GreaterThan(0, "id", FieldType::INT, Literal(0));
    auto deleted = std::make_shared<BitmapDeletionVector>(RoaringBitmap32::From({3, 4}));
    for (auto* reader : {&zero_workers, &default_workers}) {
        ASSERT_OK(ConfigureReader(reader->get(), ReaderTestSchema(), predicate,
                                  RoaringBitmap32::From({0, 1, 3, 4, 5})));
        *reader = std::make_unique<ApplyDeletionVectorBatchReader>(std::move(*reader), deleted);
    }
    std::vector<uint64_t> surviving;
    while (true) {
        ASSERT_OK_AND_ASSIGN(auto expected, zero_workers->NextBatchWithBitmap());
        ASSERT_OK_AND_ASSIGN(auto actual, default_workers->NextBatchWithBitmap());
        ASSERT_EQ(BatchReader::IsEofBatch(expected), BatchReader::IsEofBatch(actual));
        if (BatchReader::IsEofBatch(expected)) {
            break;
        }
        auto import = [](BatchReader::ReadBatch& batch) {
            return arrow::ImportArray(batch.first.get(), batch.second.get()).ValueOrDie();
        };
        ASSERT_TRUE(import(actual.first)->Equals(import(expected.first)));
        ASSERT_EQ(actual.second, expected.second);
        for (auto it = actual.second.Begin(); it != actual.second.End(); ++it) {
            ASSERT_OK_AND_ASSIGN(uint64_t id, default_workers->GetPreviousBatchFileRowId(*it));
            ASSERT_EQ(zero_workers->GetPreviousBatchFileRowId(*it).value(), id);
            surviving.push_back(id);
        }
    }
    ASSERT_EQ((std::vector<uint64_t>{1, 5}), surviving);
}

TEST_F(VortexFileFormatTest, CombinedSelectionAndFilterPreservePhysicalRowsAfterProjection) {
    ASSERT_OK_AND_ASSIGN(std::string path, WriteReaderTestFile());
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileBatchReader> reader, CreateReader(path));
    const auto metadata = arrow::key_value_metadata({"projection-tag"}, {"retained"});
    const auto projection =
        arrow::schema({arrow::field("name", arrow::utf8(), /*nullable=*/false, metadata)});
    const auto predicate =
        PredicateBuilder::GreaterOrEqual(0, "id", FieldType::INT, Literal(static_cast<int32_t>(2)));
    ASSERT_OK(
        ConfigureReader(reader.get(), projection, predicate, RoaringBitmap32::From({0, 2, 3, 5})));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<ArrowSchema> file_schema, reader->GetFileSchema());
    const auto imported_file_schema = arrow::ImportSchema(file_schema.get()).ValueOrDie();
    ASSERT_TRUE(imported_file_schema->Equals(*ReaderTestSchema()));
    std::vector<uint64_t> physical_rows;
    std::vector<std::shared_ptr<arrow::Array>> batches;
    while (true) {
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::Array> array, ReadNextBatch(reader.get()));
        if (array == nullptr) {
            break;
        }
        ASSERT_TRUE(array->ValidateFull().ok());
        ASSERT_TRUE(array->type()->Equals(arrow::struct_(projection->fields()),
                                          /*check_metadata=*/true));
        for (int64_t i = 0; i < array->length(); ++i) {
            ASSERT_OK_AND_ASSIGN(uint64_t physical_row,
                                 reader->GetPreviousBatchFileRowId(static_cast<uint64_t>(i)));
            physical_rows.push_back(physical_row);
        }
        batches.push_back(std::move(array));
    }
    ASSERT_EQ(physical_rows, (std::vector<uint64_t>{2, 3, 5}));
    auto actual = arrow::Concatenate(batches, arrow_pool_.get()).ValueOrDie();
    auto expected = arrow::ipc::internal::json::ArrayFromJSON(arrow::struct_(projection->fields()),
                                                              R"([["two"],["three"],["five"]])")
                        .ValueOrDie();
    ASSERT_TRUE(actual->Equals(expected));
}

TEST_F(VortexFileFormatTest, BoundedStringBatchesPreserveProjectionRowIdsAndBufferOwnership) {
    constexpr int32_t kRows = 40;
    constexpr int32_t kBatchSize = 4;
    const std::string repeated_text(4096, 't');
    std::string repeated_binary(4096, '\0');
    repeated_binary.front() = '\xff';
    repeated_binary.back() = '\x7f';
    arrow::Int32Builder id_builder;
    arrow::StringBuilder text_builder;
    arrow::BinaryBuilder binary_builder;
    RoaringBitmap32 selection;
    std::vector<uint64_t> expected_rows;
    for (int32_t row = 0; row < kRows; ++row) {
        ASSERT_TRUE(id_builder.Append(row).ok());
        if (row % 4 == 2) {
            ASSERT_TRUE(text_builder.AppendNull().ok());
        } else {
            ASSERT_TRUE(text_builder.Append(row % 4 == 3 ? "" : repeated_text).ok());
        }
        if (row % 5 == 2) {
            ASSERT_TRUE(binary_builder.AppendNull().ok());
        } else {
            ASSERT_TRUE(binary_builder.Append(row % 5 == 3 ? "" : repeated_binary).ok());
        }
        if (row % 3 != 1) {
            selection.Add(row);
            if (row >= 5) {
                expected_rows.push_back(row);
            }
        }
    }
    std::shared_ptr<arrow::Array> ids;
    std::shared_ptr<arrow::Array> texts;
    std::shared_ptr<arrow::Array> binaries;
    ASSERT_TRUE(id_builder.Finish(&ids).ok());
    ASSERT_TRUE(text_builder.Finish(&texts).ok());
    ASSERT_TRUE(binary_builder.Finish(&binaries).ok());
    const auto schema = arrow::schema({arrow::field("id", arrow::int32(), false),
                                       arrow::field("text", arrow::utf8()),
                                       arrow::field("payload", arrow::binary())});
    const auto data =
        arrow::StructArray::Make({ids, texts, binaries}, schema->fields()).ValueOrDie();
    const std::string path = PathUtil::JoinPath(directory_->Str(), "bounded-strings.vortex");
    // A single write batch contains repeated values much larger than an inline string view.
    ASSERT_OK(WriteFile(path, schema, data, /*batch_size=*/kRows));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileBatchReader> reader, CreateReader(path, kBatchSize));
    const auto projection = arrow::schema({schema->field(2), schema->field(1)});
    const auto predicate =
        PredicateBuilder::GreaterOrEqual(0, "id", FieldType::INT, Literal(static_cast<int32_t>(5)));
    ASSERT_OK(ConfigureReader(reader.get(), projection, predicate, selection));
    std::vector<BatchReader::ReadBatch> retained;
    size_t rows_seen = 0;
    while (true) {
        ASSERT_OK_AND_ASSIGN(BatchReader::ReadBatch batch, reader->NextBatch());
        if (BatchReader::IsEofBatch(batch)) {
            break;
        }
        ASSERT_OK(paimon::test::ReadResultCollector::CheckBatchOffset(batch));
        ASSERT_GT(batch.first->length, 0);
        ASSERT_LE(batch.first->length, kBatchSize);
        for (int64_t i = 0; i < batch.first->length; ++i) {
            ASSERT_LT(rows_seen, expected_rows.size());
            ASSERT_OK_AND_ASSIGN(uint64_t physical_row,
                                 reader->GetPreviousBatchFileRowId(static_cast<uint64_t>(i)));
            ASSERT_EQ(physical_row, expected_rows[rows_seen++]);
        }
        retained.push_back(std::move(batch));
    }
    ASSERT_EQ(rows_seen, expected_rows.size());
    ASSERT_GT(retained.size(), 1);
    // Keep the raw Arrow exports across a new scan, closing, and destroying the reader.
    ASSERT_OK(ConfigureReader(reader.get(), schema));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::Array> restarted, ReadNextBatch(reader.get()));
    ASSERT_NE(restarted, nullptr);
    reader->Close();
    reader.reset();
    ASSERT_TRUE(restarted->ValidateFull().ok());
    ASSERT_TRUE(restarted->Equals(data->Slice(0, restarted->length())));

    const auto& expected_texts = checked_cast<const arrow::StringArray&>(*texts);
    const auto& expected_binaries = checked_cast<const arrow::BinaryArray&>(*binaries);
    rows_seen = 0;
    for (auto& batch : retained) {
        auto imported = arrow::ImportArray(batch.first.get(), batch.second.get()).ValueOrDie();
        ASSERT_TRUE(imported->ValidateFull().ok());
        ASSERT_TRUE(imported->type()->Equals(arrow::struct_(projection->fields())));
        const auto& values = checked_cast<const arrow::StructArray&>(*imported);
        const auto& actual_binaries = checked_cast<const arrow::BinaryArray&>(*values.field(0));
        const auto& actual_texts = checked_cast<const arrow::StringArray&>(*values.field(1));
        for (int64_t i = 0; i < imported->length(); ++i) {
            const auto physical_row = static_cast<int64_t>(expected_rows[rows_seen++]);
            ASSERT_EQ(actual_texts.IsNull(i), expected_texts.IsNull(physical_row));
            ASSERT_EQ(actual_binaries.IsNull(i), expected_binaries.IsNull(physical_row));
            if (!actual_texts.IsNull(i)) {
                ASSERT_EQ(actual_texts.GetString(i), expected_texts.GetString(physical_row));
            }
            if (!actual_binaries.IsNull(i)) {
                ASSERT_EQ(actual_binaries.GetString(i), expected_binaries.GetString(physical_row));
            }
        }
    }
    ASSERT_EQ(rows_seen, expected_rows.size());
}

TEST_F(VortexFileFormatTest, ResetReadSchemaRestartsAndClearsSelectionAndFilter) {
    ASSERT_OK_AND_ASSIGN(std::string path, WriteReaderTestFile());
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileBatchReader> reader, CreateReader(path));
    const auto predicate =
        PredicateBuilder::GreaterThan(0, "id", FieldType::INT, Literal(static_cast<int32_t>(2)));
    ASSERT_OK(ConfigureReader(reader.get(), ReaderTestSchema(), predicate,
                              RoaringBitmap32::From({1, 3, 5})));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::Array> first, ReadNextBatch(reader.get()));
    ASSERT_EQ(first->length(), 2);
    ASSERT_OK_AND_ASSIGN(uint64_t first_row, reader->GetPreviousBatchFileRowId(0));
    ASSERT_EQ(first_row, uint64_t{3});
    // Clear a pending bitmap before the next scan is created.
    ASSERT_OK(
        ConfigureReader(reader.get(), ReaderTestSchema(), predicate, RoaringBitmap32::From({5})));
    ASSERT_OK(ConfigureReader(reader.get(), ReaderTestSchema()));
    ASSERT_NOK_WITH_MSG(reader->GetPreviousBatchFileRowId(0), "no Vortex batch has been read yet");
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::Array> restarted, ReadNextBatch(reader.get()));
    ASSERT_EQ(restarted->length(), 2);
    ASSERT_OK_AND_ASSIGN(first_row, reader->GetPreviousBatchFileRowId(0));
    ASSERT_EQ(first_row, uint64_t{0});
    ASSERT_OK(ConfigureReader(reader.get(), ReaderTestSchema(), nullptr, RoaringBitmap32()));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::Array> empty, ReadNextBatch(reader.get()));
    ASSERT_EQ(empty, nullptr);
    ASSERT_OK(
        ConfigureReader(reader.get(), ReaderTestSchema(), nullptr, RoaringBitmap32::From({0, 5})));
    ASSERT_OK_AND_ASSIGN(std::vector<uint64_t> rows, CollectNativeRowIds(std::move(reader)));
    ASSERT_EQ(rows, (std::vector<uint64_t>{0, 5}));
}

TEST_F(VortexFileFormatTest, EmptyProjectionPreservesRowCountsAndPhysicalIds) {
    ASSERT_OK_AND_ASSIGN(std::string path, WriteReaderTestFile());
    const auto projection = arrow::schema({});
    for (const bool filtered : {false, true}) {
        SCOPED_TRACE(filtered);
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileBatchReader> reader, CreateReader(path));
        const std::shared_ptr<Predicate> predicate =
            filtered ? PredicateBuilder::GreaterThan(0, "id", FieldType::INT,
                                                     Literal(static_cast<int32_t>(2)))
                     : nullptr;
        const std::optional<RoaringBitmap32> selection =
            filtered ? std::optional<RoaringBitmap32>(RoaringBitmap32::From({0, 1, 3, 5}))
                     : std::nullopt;
        ASSERT_OK(ConfigureReader(reader.get(), projection, predicate, selection));
        std::vector<uint64_t> rows;
        while (true) {
            ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::Array> array, ReadNextBatch(reader.get()));
            if (array == nullptr) {
                break;
            }
            ASSERT_TRUE(array->ValidateFull().ok());
            ASSERT_TRUE(array->type()->Equals(arrow::struct_(projection->fields())));
            const auto* native_reader = checked_cast<const VortexFileBatchReader*>(reader.get());
            // Inspect the native export before C++ alignment can discard payload columns.
            ASSERT_EQ(native_reader->current_reader_->schema()->num_fields(), filtered ? 1 : 0);
            ASSERT_EQ(native_reader->current_batch_->type()->num_fields(), filtered ? 1 : 0);
            if (filtered) {
                ASSERT_EQ(native_reader->current_reader_->schema()->field(0)->name(), "_row_idx");
            }
            for (int64_t i = 0; i < array->length(); ++i) {
                ASSERT_OK_AND_ASSIGN(uint64_t row,
                                     reader->GetPreviousBatchFileRowId(static_cast<uint64_t>(i)));
                // File readers may return candidates; retain the residual predicate.
                if (!filtered || row > 2) {
                    rows.push_back(row);
                }
            }
        }
        ASSERT_EQ(rows, filtered ? (std::vector<uint64_t>{3, 5})
                                 : (std::vector<uint64_t>{0, 1, 2, 3, 4, 5}));
        ASSERT_NOK_WITH_MSG(reader->GetPreviousBatchFileRowId(0), "last Vortex batch was EOF");
    }
}

TEST_F(VortexFileFormatTest, EmptyProjectionAvoidsPayloadReads) {
    constexpr int32_t kRows = 64;
    arrow::Int32Builder id_builder;
    arrow::StringBuilder payload_builder;
    uint32_t seed = 13;
    std::string payload(16384, '\0');
    for (int32_t row = 0; row < kRows; ++row) {
        ASSERT_TRUE(id_builder.Append(row).ok());
        for (char& byte : payload) {
            seed = seed * 1664525U + 1013904223U;
            byte = static_cast<char>('!' + ((seed >> 24) % 90));
        }
        ASSERT_TRUE(payload_builder.Append(payload).ok());
    }
    std::shared_ptr<arrow::Array> ids;
    std::shared_ptr<arrow::Array> payloads;
    ASSERT_TRUE(id_builder.Finish(&ids).ok());
    ASSERT_TRUE(payload_builder.Finish(&payloads).ok());
    const auto schema = arrow::schema(
        {arrow::field("id", arrow::int32(), false), arrow::field("payload", arrow::utf8(), false)});
    const auto data = arrow::StructArray::Make({ids, payloads}, schema->fields()).ValueOrDie();
    const std::string path = PathUtil::JoinPath(directory_->Str(), "empty-projection-io.vortex");
    ASSERT_OK(WriteFile(path, schema, data, kRows));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<FileFormat> format,
                         FileFormatFactory::Get("vortex", {{"file.format", "vortex"},
                                                           {kVortexReadIoCoalesceMaxGap, "0"},
                                                           {kVortexReadIoCoalesceMaxSize, "1"}}));
    for (const bool filtered : {false, true}) {
        SCOPED_TRACE(filtered);
        std::vector<uint64_t> bytes_read;
        for (const bool empty_projection : {false, true}) {
            ASSERT_OK_AND_ASSIGN(std::shared_ptr<InputStream> input, file_system_->Open(path));
            ASSERT_OK_AND_ASSIGN(int64_t file_bytes, input->Length());
            // Keep payload outside the native footer read-ahead cache for the I/O comparison.
            ASSERT_GT(file_bytes, int64_t{256 * 1024});
            auto tracked_input = std::make_shared<ReadAtTrackingInputStream>(input);
            ASSERT_OK_AND_ASSIGN(std::unique_ptr<ReaderBuilder> builder,
                                 format->CreateReaderBuilder(/*batch_size=*/16));
            builder->WithMemoryPool(pool_);
            ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileBatchReader> reader,
                                 builder->Build(tracked_input));
            const std::shared_ptr<Predicate> predicate =
                filtered ? PredicateBuilder::GreaterThan(0, "id", FieldType::INT,
                                                         Literal(static_cast<int32_t>(31)))
                         : nullptr;
            ASSERT_OK(ConfigureReader(reader.get(), empty_projection ? arrow::schema({}) : schema,
                                      predicate));
            tracked_input->ClearReadAtRanges();
            uint64_t rows = 0;
            while (true) {
                ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::Array> batch,
                                     ReadNextBatch(reader.get()));
                if (batch == nullptr) {
                    break;
                }
                ASSERT_TRUE(batch->ValidateFull().ok());
                ASSERT_EQ(batch->type()->num_fields(), empty_projection ? 0 : 2);
                rows += static_cast<uint64_t>(batch->length());
            }
            ASSERT_EQ(rows, filtered ? kRows / 2 : kRows);
            reader->Close();
            uint64_t bytes = 0;
            for (const auto& range : tracked_input->GetReadAtRanges()) {
                bytes += static_cast<uint64_t>(range.second);
            }
            bytes_read.push_back(bytes);
        }
        ASSERT_GT(bytes_read[0], uint64_t{0});
        // Metadata and predicate columns may still be read; the large payload must be omitted.
        ASSERT_LT(bytes_read[1], bytes_read[0] / 4);
    }
}

TEST_F(VortexFileFormatTest, NestedProjectionValidatesEveryRequestedField) {
    const std::string path = PathUtil::JoinPath(directory_->Str(), "nested-schema-contract.vortex");
    const auto item_type =
        arrow::struct_({arrow::field("a", arrow::int32()), arrow::field("b", arrow::utf8())});
    const auto schema =
        arrow::schema({arrow::field("r", item_type), arrow::field("l", arrow::list(item_type))});
    const std::shared_ptr<arrow::Array> data =
        arrow::ipc::internal::json::ArrayFromJSON(
            arrow::struct_(schema->fields()),
            R"([[{"a":10,"b":"x"},[{"a":1,"b":"one"},{"a":2,"b":null}]],
                [{"a":20,"b":"y"},[{"a":4,"b":"four"}]]])")
            .ValueOrDie();
    ASSERT_OK(WriteFile(path, schema, data, /*batch_size=*/1));
    const auto missing = arrow::struct_({arrow::field("missing", arrow::int32())});
    const auto pruned = arrow::struct_({arrow::field("b", arrow::utf8())});
    const auto invalid =
        arrow::schema({arrow::field("r", pruned), arrow::field("l", arrow::list(missing))});
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileBatchReader> reader, CreateReader(path));
    ASSERT_NOK_WITH_MSG(ConfigureReader(reader.get(), invalid),
                        "Field 'missing' not found or duplicate in src schema");

    // The list wrapper name is not a physical STRUCT field and may differ from the file.
    const auto projection =
        arrow::schema({arrow::field("l", arrow::list(arrow::field("element", pruned))),
                       arrow::field("r", pruned)});
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::Array> actual,
                         ReadFile(path, projection, /*batch_size=*/1, /*expected_row_count=*/2));
    const std::shared_ptr<arrow::Array> expected =
        arrow::ipc::internal::json::ArrayFromJSON(
            arrow::struct_(projection->fields()),
            R"([[[{"b":"one"},{"b":null}],{"b":"x"}],[[{"b":"four"}],{"b":"y"}]])")
            .ValueOrDie();
    ASSERT_TRUE(actual->Equals(expected)) << actual->ToString();
}

TEST_F(VortexFileFormatTest, InvalidResetPreservesFilterSelectionAndPhysicalRows) {
    ASSERT_OK_AND_ASSIGN(std::string path, WriteReaderTestFile());
    const auto schema = ReaderTestSchema();
    const auto predicate =
        PredicateBuilder::GreaterThan(0, "id", FieldType::INT, Literal(int32_t{0}));
    const RoaringBitmap32 selection = RoaringBitmap32::From({0, 1, 3, 4, 5});
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileBatchReader> reader, CreateReader(path));
    ASSERT_OK(ConfigureReader(reader.get(), schema, predicate, selection));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::Array> first, ReadNextBatch(reader.get()));
    ASSERT_NE(first, nullptr);
    ASSERT_EQ(first->length(), 2);

    const auto invalid_schema =
        arrow::schema({schema->field(0), arrow::field("extra", arrow::utf8())});
    ASSERT_NOK_WITH_MSG(
        ConfigureReader(reader.get(), invalid_schema, nullptr, RoaringBitmap32::From({0})),
        "Field 'extra' not found or duplicate in src schema");
    ASSERT_OK_AND_ASSIGN(uint64_t row, reader->GetPreviousBatchFileRowId(0));
    ASSERT_EQ(row, uint64_t{1});
    ASSERT_OK_AND_ASSIGN(row, reader->GetPreviousBatchFileRowId(1));
    ASSERT_EQ(row, uint64_t{3});
    ASSERT_OK_AND_ASSIGN(std::vector<uint64_t> remaining, CollectNativeRowIds(std::move(reader)));
    ASSERT_EQ(remaining, (std::vector<uint64_t>{4, 5}));
}

TEST_F(VortexFileFormatTest, SelectionAndFilterPreserveFileColumnNamedRowIdx) {
    const auto schema = arrow::schema({arrow::field("id", arrow::int32(), false),
                                       arrow::field("_row_idx", arrow::int64(), false),
                                       arrow::field("_row_idx_0", arrow::int64(), false)});
    auto data = arrow::ipc::internal::json::ArrayFromJSON(
                    arrow::struct_(schema->fields()),
                    R"([[0,100,200],[1,101,201],[2,102,202],[3,103,203]])")
                    .ValueOrDie();
    const std::string path = PathUtil::JoinPath(directory_->Str(), "row-idx-column.vortex");
    ASSERT_OK(WriteFile(path, schema, data, /*batch_size=*/2));
    const auto predicate = PredicateBuilder::Equal(0, "id", FieldType::INT, Literal(int32_t{3}));
    const auto selection = RoaringBitmap32::From({1, 3});
    for (const auto& read_schema : {schema, arrow::schema({schema->field(0)})}) {
        SCOPED_TRACE(read_schema->ToString());
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileBatchReader> reader, CreateReader(path));
        ASSERT_OK(ConfigureReader(reader.get(), read_schema, nullptr, selection));
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::Array> batch, ReadNextBatch(reader.get()));
        ASSERT_NE(batch, nullptr);
        ASSERT_OK_AND_ASSIGN(uint64_t row, reader->GetPreviousBatchFileRowId(0));
        ASSERT_EQ(row, uint64_t{1});

        ASSERT_OK(ConfigureReader(reader.get(), read_schema, predicate, selection));
        ASSERT_OK_AND_ASSIGN(batch, ReadNextBatch(reader.get()));
        ASSERT_NE(batch, nullptr);
        ASSERT_TRUE(batch->ValidateFull().ok());
        ASSERT_EQ(batch->length(), 1);
        ASSERT_TRUE(batch->type()->Equals(arrow::struct_(read_schema->fields())));
        ASSERT_OK_AND_ASSIGN(row, reader->GetPreviousBatchFileRowId(0));
        ASSERT_EQ(row, uint64_t{3});
        if (read_schema == schema) {
            ASSERT_TRUE(batch->Equals(data->Slice(3, 1)));
        }
        ASSERT_OK_AND_ASSIGN(batch, ReadNextBatch(reader.get()));
        ASSERT_EQ(batch, nullptr);
    }
}

TEST_F(VortexFileFormatTest, ClosedReaderRejectsReadAndReconfiguration) {
    ASSERT_OK_AND_ASSIGN(std::string path, WriteReaderTestFile());
    auto closes = std::make_shared<std::atomic<int32_t>>(0);
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<InputStream> input, file_system_->Open(path));
    auto tracked =
        std::make_shared<ReadAtTrackingInputStream>(std::move(input), [closes] { ++*closes; });
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<ReaderBuilder> builder, format_->CreateReaderBuilder(1));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileBatchReader> reader, builder->Build(tracked));
    const std::weak_ptr<InputStream> weak_input = tracked;
    tracked.reset();
    ASSERT_OK(ConfigureReader(reader.get(), ReaderTestSchema()));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::Array> batch, ReadNextBatch(reader.get()));
    ASSERT_NE(batch, nullptr);
    const auto* native_reader = checked_cast<const VortexFileBatchReader*>(reader.get());
    const std::weak_ptr<arrow::RecordBatchReader> stream_reader = native_reader->current_reader_;
    ASSERT_FALSE(stream_reader.expired());
    reader->Close();
    ASSERT_TRUE(stream_reader.expired());
    ASSERT_TRUE(weak_input.expired());
    ASSERT_EQ(closes->load(), 1);
    ASSERT_TRUE(batch->ValidateFull().ok());
    ASSERT_NOK_WITH_MSG(ConfigureReader(reader.get(), ReaderTestSchema()),
                        "Vortex reader is closed");
    ASSERT_NOK_WITH_MSG(reader->NextBatch(), "Vortex reader is closed");
}

TEST_F(VortexFileFormatTest, EmptyFileAndZeroMatchFilterReturnEof) {
    const auto schema = ReaderTestSchema();
    auto empty = arrow::ipc::internal::json::ArrayFromJSON(arrow::struct_(schema->fields()), "[]")
                     .ValueOrDie();
    const std::string empty_path = PathUtil::JoinPath(directory_->Str(), "empty.vortex");
    ASSERT_OK(WriteFile(empty_path, schema, empty, /*batch_size=*/2));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileBatchReader> empty_reader, CreateReader(empty_path));
    ASSERT_OK_AND_ASSIGN(uint64_t count, empty_reader->GetNumberOfRows());
    ASSERT_EQ(count, uint64_t{0});
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::Array> batch, ReadNextBatch(empty_reader.get()));
    ASSERT_EQ(batch, nullptr);
    ASSERT_NOK_WITH_MSG(empty_reader->GetPreviousBatchFileRowId(0),
                        "no Vortex batch has been read yet");
    ASSERT_OK_AND_ASSIGN(std::string path, WriteReaderTestFile());
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileBatchReader> reader, CreateReader(path));
    const auto predicate =
        PredicateBuilder::Equal(0, "id", FieldType::INT, Literal(static_cast<int32_t>(100)));
    ASSERT_OK(ConfigureReader(reader.get(), schema, predicate));
    ASSERT_OK_AND_ASSIGN(batch, ReadNextBatch(reader.get()));
    ASSERT_EQ(batch, nullptr);
    ASSERT_NOK_WITH_MSG(reader->GetPreviousBatchFileRowId(0), "no Vortex batch has been read yet");
}

TEST_F(VortexFileFormatTest, RejectsGeospatialSchema) {
    ASSERT_OK_AND_ASSIGN(auto geom, GeospatialType::GeometryField("g"));
    auto schema = arrow::schema({geom});
    ::ArrowSchema c_schema = {};
    ASSERT_TRUE(arrow::ExportSchema(*schema, &c_schema).ok());
    ASSERT_NOK_WITH_MSG(format_->CreateWriterBuilder(&c_schema, 1024),
                        "GEOMETRY/GEOGRAPHY only supports parquet");
    ASSERT_TRUE(arrow::ExportSchema(*schema, &c_schema).ok());
    ASSERT_NOK_WITH_MSG(format_->CreateStatsExtractor(&c_schema),
                        "GEOMETRY/GEOGRAPHY only supports parquet");
}

}  // namespace paimon::vortex::test
