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

// Tests of the Nimble file format through the paimon FileFormat SPI: round trips, timestamp units,
// selection, retried and prefetch reads, stripe pruning, statistics and invalid inputs.

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <cstring>
#include <functional>
#include <limits>
#include <map>
#include <memory>
#include <new>
#include <optional>
#include <random>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

#include "arrow/api.h"
#include "arrow/array/concatenate.h"
#include "arrow/c/bridge.h"
#include "arrow/ipc/json_simple.h"
#include "arrow/ipc/writer.h"
#include "gtest/gtest.h"
#include "paimon/common/types/data_field.h"
#include "paimon/common/utils/arrow/mem_utils.h"
#include "paimon/common/utils/arrow/status_utils.h"
#include "paimon/common/utils/checked_cast.h"
#include "paimon/common/utils/path_util.h"
#include "paimon/data/timestamp.h"
#include "paimon/defs.h"
#include "paimon/format/column_stats.h"
#include "paimon/format/file_format.h"
#include "paimon/format/file_format_factory.h"
#include "paimon/format/format_stats_extractor.h"
#include "paimon/format/format_writer.h"
#include "paimon/format/nimble/nimble_bytes.h"
#include "paimon/format/nimble/nimble_compression.h"
#include "paimon/format/nimble/nimble_encoder.h"
#include "paimon/format/nimble/nimble_format_defs.h"
#include "paimon/format/nimble/nimble_metadata.h"
#include "paimon/format/nimble/nimble_schema.h"
#include "paimon/format/nimble/nimble_stats.h"
#include "paimon/format/nimble/nimble_tablet_reader.h"
#include "paimon/format/nimble/nimble_tablet_writer.h"
#include "paimon/format/nimble/nimble_types.h"
#include "paimon/format/reader_builder.h"
#include "paimon/format/writer_builder.h"
#include "paimon/format/written_file_stats_provider.h"
#include "paimon/fs/file_system.h"
#include "paimon/fs/local/local_file_system.h"
#include "paimon/memory/memory_pool.h"
#include "paimon/metrics.h"
#include "paimon/predicate/literal.h"
#include "paimon/predicate/predicate_builder.h"
#include "paimon/reader/batch_reader.h"
#include "paimon/reader/file_batch_reader.h"
#include "paimon/reader/prefetch_file_batch_reader.h"
#include "paimon/testing/utils/read_result_collector.h"
#include "paimon/testing/utils/testharness.h"
#include "paimon/utils/roaring_bitmap32.h"

namespace paimon::nimble::test {

/// Fails the next positional read once armed, like a transient I/O error, and then reads normally.
class FailOnceInputStream : public InputStream {
 public:
    explicit FailOnceInputStream(const std::shared_ptr<InputStream>& input) : input_(input) {}

    void Arm() {
        armed_ = true;
    }

    /// Makes the next positional read return at most `bytes` bytes, as a read may, and the read
    /// after it fail.
    void ArmShortRead(int64_t bytes) {
        short_read_ = bytes;
    }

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
        if (armed_.exchange(false)) {
            return Status::IOError("injected transient read failure");
        }
        const int64_t short_read = short_read_.exchange(0);
        if (short_read > 0) {
            armed_ = true;
            return input_->Read(buffer, std::min(size, short_read), offset);
        }
        return input_->Read(buffer, size, offset);
    }
    void ReadAsync(char* buffer, int64_t size, int64_t offset,
                   std::function<void(Status)>&& callback) override {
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

 private:
    std::shared_ptr<InputStream> input_;
    std::atomic<bool> armed_{false};
    std::atomic<int64_t> short_read_{0};
};

/// Rejects an allocation that would take more than `budget` bytes in use, by throwing
/// std::bad_alloc or returning nullptr, as a custom memory pool may.
class RejectingMemoryPool : public MemoryPool {
 public:
    enum class FailureMode { kThrowBadAlloc, kReturnNull };

    RejectingMemoryPool(uint64_t budget, FailureMode failure_mode)
        : budget_(budget), failure_mode_(failure_mode), delegate_(GetMemoryPool()) {}

    void* Malloc(uint64_t size, uint64_t alignment) override {
        if (delegate_->CurrentUsage() + size > budget_) {
            return Reject();
        }
        return delegate_->Malloc(size, alignment);
    }

    void* Realloc(void* p, size_t old_size, size_t new_size, uint64_t alignment) override {
        if (delegate_->CurrentUsage() - old_size + new_size > budget_) {
            return Reject();
        }
        return delegate_->Realloc(p, old_size, new_size, alignment);
    }

    void Free(void* p, uint64_t size) override {
        delegate_->Free(p, size);
    }

    uint64_t CurrentUsage() const override {
        return delegate_->CurrentUsage();
    }

    uint64_t MaxMemoryUsage() const override {
        return delegate_->MaxMemoryUsage();
    }

 private:
    void* Reject() const {
        if (failure_mode_ == FailureMode::kThrowBadAlloc) {
            throw std::bad_alloc();
        }
        return nullptr;
    }

    const uint64_t budget_;
    const FailureMode failure_mode_;
    std::unique_ptr<MemoryPool> delegate_;
};

class NimbleFileFormatTest : public ::testing::Test {
 public:
    void SetUp() override {
        file_system_ = std::make_shared<LocalFileSystem>();
        directory_ = paimon::test::UniqueTestDirectory::Create();
        ASSERT_NE(directory_, nullptr);
        pool_ = GetDefaultPool();
        arrow_pool_ = GetArrowPool(pool_);
    }

    std::string Path(const std::string& name) const {
        return PathUtil::JoinPath(directory_->Str(), name);
    }

    static std::shared_ptr<arrow::Array> FromJson(const std::shared_ptr<arrow::Schema>& schema,
                                                  const std::string& json) {
        return arrow::ipc::internal::json::ArrayFromJSON(arrow::struct_(schema->fields()), json)
            .ValueOrDie();
    }

    Result<std::shared_ptr<FileFormat>> Format(
        const std::map<std::string, std::string>& extra_options = {}) const {
        std::map<std::string, std::string> options = {{"file.format", "nimble"}};
        for (const auto& [key, value] : extra_options) {
            options[key] = value;
        }
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<FileFormat> format,
                               FileFormatFactory::Get("nimble", options));
        return std::shared_ptr<FileFormat>(std::move(format));
    }

    /// Writes `array` in `batch_size` slices, exported as they are, so every batch after the first
    /// starts at a non-zero offset, and adds `metadata` to the file. Returns the finished writer
    /// for statistics.
    Result<std::unique_ptr<FormatWriter>> WriteFile(
        const std::string& path, const std::shared_ptr<arrow::Schema>& schema,
        const std::shared_ptr<arrow::Array>& array, int32_t batch_size,
        const std::string& compression = "zstd",
        const std::map<std::string, std::string>& options = {},
        const std::map<std::string, std::string>& metadata = {}) const {
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<FileFormat> format, Format(options));
        ::ArrowSchema ffi_schema = {};
        PAIMON_RETURN_NOT_OK_FROM_ARROW(arrow::ExportSchema(*schema, &ffi_schema));
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<WriterBuilder> builder,
                               format->CreateWriterBuilder(&ffi_schema, batch_size));
        builder->WithMemoryPool(pool_);
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<OutputStream> output,
                               file_system_->Create(path, /*overwrite=*/false));
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<FormatWriter> writer,
                               builder->Build(output, compression));
        for (int64_t offset = 0; offset < array->length(); offset += batch_size) {
            std::shared_ptr<arrow::Array> slice = array->Slice(offset, batch_size);
            ::ArrowArray ffi_array = {};
            PAIMON_RETURN_NOT_OK_FROM_ARROW(arrow::ExportArray(*slice, &ffi_array));
            PAIMON_RETURN_NOT_OK(writer->AddBatch(&ffi_array));
        }
        PAIMON_RETURN_NOT_OK(writer->AddMetadata(metadata));
        PAIMON_RETURN_NOT_OK(writer->Finish());
        PAIMON_RETURN_NOT_OK(output->Close());
        return writer;
    }

    Result<std::unique_ptr<FileBatchReader>> OpenReader(const std::string& path,
                                                        int32_t batch_size) const {
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<InputStream> input, file_system_->Open(path));
        return OpenReader(input, batch_size);
    }

    Result<std::unique_ptr<FileBatchReader>> OpenReader(const std::shared_ptr<InputStream>& input,
                                                        int32_t batch_size) const {
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<FileFormat> format, Format());
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<ReaderBuilder> builder,
                               format->CreateReaderBuilder(batch_size));
        builder->WithMemoryPool(pool_);
        return builder->Build(input);
    }

    /// Writes `stripes` stripes of `stripe_rows` random BIGINT values to `path`, uncompressed, and
    /// returns them as rows of the schema RandomInt64Schema(). Random values do not shrink, so
    /// 200000 rows make a stripe larger than the end of the file the reader reads when it opens
    /// it, 64 KiB and the metadata sections, and reads of the stripe go to the input.
    Result<std::shared_ptr<arrow::Array>> WriteRandomInt64File(const std::string& path,
                                                               int32_t stripes,
                                                               int64_t stripe_rows) const {
        std::mt19937_64 random(42);
        arrow::Int64Builder builder;
        for (int64_t row = 0; row < stripes * stripe_rows; ++row) {
            PAIMON_RETURN_NOT_OK_FROM_ARROW(builder.Append(static_cast<int64_t>(random())));
        }
        std::shared_ptr<arrow::Array> values;
        PAIMON_RETURN_NOT_OK_FROM_ARROW(builder.Finish(&values));
        PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(
            std::shared_ptr<arrow::Array> rows,
            arrow::StructArray::Make({values}, RandomInt64Schema()->fields()));
        PAIMON_RETURN_NOT_OK(
            WriteFile(path, RandomInt64Schema(), rows, static_cast<int32_t>(stripe_rows), "none",
                      {{NIMBLE_WRITE_STRIPE_MAX_ROWS, std::to_string(stripe_rows)}})
                .status());
        return rows;
    }

    static std::shared_ptr<arrow::Schema> RandomInt64Schema() {
        return arrow::schema({arrow::field("v", arrow::int64())});
    }

    /// Reads the whole file at `path`.
    Result<std::string> ReadFileBytes(const std::string& path) const {
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<InputStream> input, file_system_->Open(path));
        PAIMON_ASSIGN_OR_RAISE(int64_t length, input->Length());
        std::string bytes(static_cast<size_t>(length), '\0');
        PAIMON_RETURN_NOT_OK(input->Read(bytes.data(), length, 0).status());
        PAIMON_RETURN_NOT_OK(input->Close());
        return bytes;
    }

    /// Writes `bytes` as the file at `path`, such as a damaged copy of a Nimble file.
    Status WriteFileBytes(const std::string& path, const std::string& bytes) const {
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<OutputStream> output,
                               file_system_->Create(path, /*overwrite=*/false));
        PAIMON_RETURN_NOT_OK(
            output->Write(bytes.data(), static_cast<int64_t>(bytes.size())).status());
        return output->Close();
    }

    /// Writes a file of `rows` rows without streams, with the Nimble schema `nodes` and the
    /// vectorized statistics section `stats`, and, unlike the reference writer by default, chunk
    /// statistics if `chunk_stats` is set.
    Status WriteVectorizedStatsFile(const std::string& path,
                                    const std::vector<SchemaNodeInfo>& nodes, uint32_t rows,
                                    const std::string& stats, bool chunk_stats = false) const {
        const Encoder encoder{CompressionOptions()};
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<OutputStream> output,
                               file_system_->Create(path, /*overwrite=*/false));
        TabletWriter tablet(output, &encoder);
        tablet.SetWriteChunkStats(chunk_stats);
        PAIMON_RETURN_NOT_OK(tablet.WriteStripe(rows, {}));
        PAIMON_RETURN_NOT_OK(
            tablet.WriteOptionalSection(std::string(kSchemaSection), SerializeSchema(nodes)));
        PAIMON_RETURN_NOT_OK(
            tablet.WriteOptionalSection(std::string(kVectorizedStatsSection), stats));
        PAIMON_RETURN_NOT_OK(tablet.Close());
        return output->Close();
    }

    using ExtractResult = std::pair<ColumnStatsVector, FormatStatsExtractor::FileInfo>;

    /// Extracts the statistics of the file at `path` for the columns of `schema`.
    Result<ExtractResult> ExtractStats(const std::string& path,
                                       const std::shared_ptr<arrow::Schema>& schema) const {
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<FileFormat> format, Format());
        ::ArrowSchema ffi_schema = {};
        PAIMON_RETURN_NOT_OK_FROM_ARROW(arrow::ExportSchema(*schema, &ffi_schema));
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<FormatStatsExtractor> extractor,
                               format->CreateStatsExtractor(&ffi_schema));
        return extractor->ExtractWithFileInfo(file_system_, path, pool_);
    }

    struct ReadResult {
        std::shared_ptr<arrow::Array> array;
        std::vector<uint64_t> row_ids;
        std::shared_ptr<Metrics> metrics;
    };

    /// Reads every batch with `schema`, collecting the file row id of each returned row and the
    /// reader metrics.
    Result<ReadResult> ReadAll(
        const std::string& path, const std::shared_ptr<arrow::Schema>& schema, int32_t batch_size,
        const std::shared_ptr<Predicate>& predicate = nullptr,
        const std::optional<RoaringBitmap32>& selection = std::nullopt) const {
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<FileBatchReader> reader,
                               OpenReader(path, batch_size));
        ::ArrowSchema ffi_schema = {};
        PAIMON_RETURN_NOT_OK_FROM_ARROW(arrow::ExportSchema(*schema, &ffi_schema));
        PAIMON_RETURN_NOT_OK(reader->SetReadSchema(&ffi_schema, predicate, selection));
        return ReadRemaining(reader.get(), schema, batch_size);
    }

    /// Reads the remaining batches of `reader`, whose read schema is `schema`, like ReadAll().
    Result<ReadResult> ReadRemaining(FileBatchReader* reader,
                                     const std::shared_ptr<arrow::Schema>& schema,
                                     int32_t batch_size) const {
        ReadResult result;
        std::vector<std::shared_ptr<arrow::Array>> batches;
        while (true) {
            PAIMON_ASSIGN_OR_RAISE(BatchReader::ReadBatch batch, reader->NextBatch());
            if (BatchReader::IsEofBatch(batch)) {
                break;
            }
            PAIMON_RETURN_NOT_OK(paimon::test::ReadResultCollector::CheckBatchOffset(batch));
            PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(
                std::shared_ptr<arrow::Array> array,
                arrow::ImportArray(batch.first.get(), batch.second.get()));
            if (array->length() > batch_size) {
                return Status::Invalid("batch exceeds the batch size");
            }
            for (int64_t i = 0; i < array->length(); ++i) {
                PAIMON_ASSIGN_OR_RAISE(uint64_t row_id,
                                       reader->GetPreviousBatchFileRowId(static_cast<uint64_t>(i)));
                result.row_ids.push_back(row_id);
            }
            batches.push_back(std::move(array));
        }
        result.metrics = reader->GetReaderMetrics();
        if (batches.empty()) {
            PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(
                result.array,
                arrow::MakeEmptyArray(arrow::struct_(schema->fields()), arrow_pool_.get()));
        } else {
            PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(result.array,
                                              arrow::Concatenate(batches, arrow_pool_.get()));
        }
        return result;
    }

 protected:
    std::shared_ptr<FileSystem> file_system_;
    std::unique_ptr<paimon::test::UniqueTestDirectory> directory_;
    std::shared_ptr<MemoryPool> pool_;
    std::shared_ptr<arrow::MemoryPool> arrow_pool_;
};

namespace {

std::shared_ptr<arrow::Schema> AllTypesSchema() {
    return arrow::schema({
        arrow::field("b", arrow::boolean()),
        arrow::field("i8", arrow::int8()),
        arrow::field("i16", arrow::int16()),
        arrow::field("i32", arrow::int32()),
        arrow::field("i64", arrow::int64()),
        arrow::field("f32", arrow::float32()),
        arrow::field("f64", arrow::float64()),
        arrow::field("s", arrow::utf8()),
        arrow::field("bin", arrow::binary()),
        arrow::field("date", arrow::date32()),
        arrow::field("time", arrow::time32(arrow::TimeUnit::MILLI)),
        arrow::field("dec", arrow::decimal128(10, 2)),
        arrow::field("ts_ms", arrow::timestamp(arrow::TimeUnit::MILLI)),
        arrow::field("ts_ns", arrow::timestamp(arrow::TimeUnit::NANO, "UTC")),
        arrow::field("ts_s", arrow::timestamp(arrow::TimeUnit::SECOND)),
        arrow::field("list", arrow::list(arrow::int32())),
        arrow::field("map", arrow::map(arrow::utf8(), arrow::int64())),
        arrow::field("row", arrow::struct_({arrow::field("x", arrow::int32()),
                                            arrow::field("y", arrow::utf8())})),
    });
}

constexpr char kAllTypesJson[] = R"([
    [true, 1, 100, 1000, 10000, 1.5, 2.25, "alpha", "AQI=", 18000, 3600000, "123.45",
     1700000000123, -1500, 0, [1, 2, null], [["a", 1], ["b", null]], {"x": 1, "y": "one"}],
    [false, -1, -100, -1000, -10000, -1.5, -2.25, "", "", -1, 0, "-0.01",
     -1, 1700000000123456789, -86400, [], [], {"x": null, "y": null}],
    [null, null, null, null, null, null, null, null, null, null, null, null,
     null, null, null, null, null, null],
    [true, 127, 32767, 2147483647, 9223372036854775807, 0.0, 1e300, "a longer string value",
     "/w==", 0, 86399999, "99999999.99", 0, 999, 1, [7], [["k", 9]], {"x": -5, "y": "neg"}],
    [false, -128, -32768, -2147483648, -9223372036854775808, -0.0, -1e-300, "alpha",
     "AA==", 2932896, 1, "-99999999.99", 253402300799999, -1, -1, null, null, null]
])";

/// The rows `rows` of `array`, in order.
std::shared_ptr<arrow::Array> TakeRows(const std::shared_ptr<arrow::Array>& array,
                                       const std::vector<int64_t>& rows) {
    std::vector<std::shared_ptr<arrow::Array>> slices;
    for (int64_t row : rows) {
        slices.push_back(array->Slice(row, 1));
    }
    return arrow::Concatenate(slices).ValueOrDie();
}

/// Rows of a single `id` column holding 0 to `rows` - 1.
std::string SequentialIdsJson(int32_t rows) {
    std::string json = "[";
    for (int32_t i = 0; i < rows; ++i) {
        json += (i > 0 ? ",[" : "[") + std::to_string(i) + "]";
    }
    return json + "]";
}

/// Stream types of a vectorized statistics section (StatStreamType of the reference
/// implementation).
namespace stat_streams {
constexpr uint8_t kValueCount = 0;
constexpr uint8_t kNullCount = 1;
constexpr uint8_t kIntegralMin = 4;
constexpr uint8_t kIntegralMax = 5;
constexpr uint8_t kFloatingPointMin = 6;
constexpr uint8_t kFloatingPointMax = 7;
constexpr uint8_t kStringMin = 8;
constexpr uint8_t kStringMax = 9;
}  // namespace stat_streams

using StatEntries = std::vector<std::optional<uint64_t>>;
using StringStatEntries = std::vector<std::optional<std::string_view>>;
using StatStreams = std::vector<std::pair<uint8_t, std::string>>;

uint64_t DoubleBits(double value) {
    uint64_t bits;
    std::memcpy(&bits, &value, sizeof(bits));
    return bits;
}

/// Encodes the entries of a vectorized statistics stream like the reference writer: strings, or
/// the raw bits of numbers of `data_type`, in a Nullable encoding when an entry is absent.
template <typename T>
Result<std::string> EncodeStatEntries(DataType data_type,
                                      const std::vector<std::optional<T>>& entries) {
    const Encoder encoder{CompressionOptions()};
    std::vector<T> values;
    std::vector<uint8_t> non_nulls;
    for (const std::optional<T>& entry : entries) {
        non_nulls.push_back(entry ? 1 : 0);
        if (entry) {
            values.push_back(*entry);
        }
    }
    const auto count = static_cast<uint32_t>(values.size());
    std::string encoded;
    if constexpr (std::is_same_v<T, std::string_view>) {
        PAIMON_ASSIGN_OR_RAISE(encoded, encoder.EncodeString(values.data(), count));
    } else {
        PAIMON_ASSIGN_OR_RAISE(encoded,
                               encoder.EncodeNumeric<uint64_t>(data_type, values.data(), count));
    }
    if (values.size() == entries.size()) {
        return encoded;
    }
    return encoder.EncodeNullable(data_type, encoded, non_nulls.data(),
                                  static_cast<uint32_t>(non_nulls.size()));
}

/// A vectorized statistics section of `streams`, pairs of stream type and encoded entries, laid
/// out like the reference writer's: 4-bit stream types and plain uint64 stream lengths.
std::string SerializeVectorizedStats(const StatStreams& streams, uint16_t version = 0) {
    std::string out;
    AppendValue<uint16_t>(&out, version);
    AppendValue<uint8_t>(&out, static_cast<uint8_t>(streams.size()));
    AppendValue<uint8_t>(&out, 4);
    // The packed types are padded with 7 bytes for word reads.
    std::string types((streams.size() * 4 + 7) / 8 + 7, '\0');
    for (size_t i = 0; i < streams.size(); ++i) {
        types[i / 2] = static_cast<char>(static_cast<uint8_t>(types[i / 2]) |
                                         (streams[i].first << ((i % 2) * 4)));
    }
    out += types;
    AppendValue<uint8_t>(&out, 0);
    for (const auto& stream : streams) {
        AppendValue<uint64_t>(&out, stream.second.size());
    }
    for (const auto& stream : streams) {
        out += stream.second;
    }
    return out;
}

}  // namespace

TEST_F(NimbleFileFormatTest, RoundTripsSupportedTypes) {
    const auto schema = AllTypesSchema();
    const std::shared_ptr<arrow::Array> expected = FromJson(schema, kAllTypesJson);
    for (const std::string compression : {"none", "zstd", "lz4"}) {
        SCOPED_TRACE(compression);
        const std::string path = Path("all-types-" + compression + ".nimble");
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<FormatWriter> writer,
                             WriteFile(path, schema, expected, /*batch_size=*/2, compression));
        ASSERT_OK_AND_ASSIGN(uint64_t records, writer->GetWriterMetrics()->GetCounter(
                                                   NimbleMetrics::WRITE_RECORD_COUNT));
        ASSERT_EQ(5u, records);
        ASSERT_OK_AND_ASSIGN(std::string bytes, ReadFileBytes(path));
        for (int32_t batch_size : {1, 2, 3, 10}) {
            ASSERT_OK_AND_ASSIGN(ReadResult result, ReadAll(path, schema, batch_size));
            ASSERT_TRUE(result.array->Equals(expected)) << result.array->ToString() << "\nvs\n"
                                                        << expected->ToString();
            ASSERT_EQ(std::vector<uint64_t>({0, 1, 2, 3, 4}), result.row_ids);
            // The file is smaller than the tail read when it is opened, so it is read once.
            ASSERT_OK_AND_ASSIGN(uint64_t storage_bytes,
                                 result.metrics->GetCounter(NimbleMetrics::READ_STORAGE_BYTES));
            ASSERT_EQ(bytes.size(), storage_bytes);
        }
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileBatchReader> reader, OpenReader(path, 2));
        ASSERT_OK_AND_ASSIGN(uint64_t rows, reader->GetNumberOfRows());
        ASSERT_EQ(5u, rows);
        // A reader reports its stripes before a read schema is set.
        ASSERT_OK_AND_ASSIGN(uint64_t stripes, reader->GetReaderMetrics()->GetCounter(
                                                   NimbleMetrics::READ_STRIPES_TOTAL));
        ASSERT_EQ(1u, stripes);
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<::ArrowSchema> file_schema, reader->GetFileSchema());
        std::shared_ptr<arrow::Schema> stored = arrow::ImportSchema(file_schema.get()).ValueOrDie();
        ASSERT_TRUE(stored->Equals(*schema)) << stored->ToString();

        // The checksum covers the file up to the postscript's footer size and
        // compression type.
        ASSERT_OK_AND_ASSIGN(Postscript postscript, ParsePostscript(bytes));
        Xxh3Checksum checksum;
        checksum.Update(std::string_view(bytes).substr(
            0, bytes.size() - kPostscriptSize + kChecksummedPostscriptPrefixSize));
        ASSERT_EQ(checksum.Digest(), postscript.checksum);
    }
}

TEST_F(NimbleFileFormatTest, DecodesTimestamps) {
    // Timestamps are stored as floored microseconds plus the nanoseconds within them, so the
    // negative nanosecond limits store microseconds whose product with 1000 alone overflows int64.
    const auto nanos = arrow::schema({arrow::field("ts", arrow::timestamp(arrow::TimeUnit::NANO))});
    arrow::TimestampBuilder builder(nanos->field(0)->type(), arrow::default_memory_pool());
    ASSERT_TRUE(builder
                    .AppendValues({std::numeric_limits<int64_t>::min(),
                                   std::numeric_limits<int64_t>::min() + 1, -1001, -1, 0,
                                   std::numeric_limits<int64_t>::max()})
                    .ok());
    std::shared_ptr<arrow::Array> values;
    ASSERT_TRUE(builder.Finish(&values).ok());
    std::shared_ptr<arrow::Array> limits =
        arrow::StructArray::Make({values}, nanos->fields()).ValueOrDie();
    const std::string limits_path = Path("timestamp-limits.nimble");
    ASSERT_OK(WriteFile(limits_path, nanos, limits, /*batch_size=*/8).status());
    ASSERT_OK_AND_ASSIGN(ReadResult result, ReadAll(limits_path, nanos, 8));
    ASSERT_TRUE(result.array->Equals(limits)) << result.array->ToString();

    // A read decodes them in the unit its schema asks for, flooring coarser units. Files written
    // without an Arrow schema report nanoseconds, which a microsecond column then reads.
    auto read_as = [this](const std::string& path, arrow::TimeUnit::type unit,
                          const std::string& json) {
        const auto schema = arrow::schema({arrow::field("ts", arrow::timestamp(unit))});
        ASSERT_OK_AND_ASSIGN(ReadResult result, ReadAll(path, schema, 8));
        ASSERT_TRUE(result.array->Equals(FromJson(schema, json))) << result.array->ToString();
    };
    const std::string nanos_path = Path("timestamp-nanos.nimble");
    ASSERT_OK(WriteFile(nanos_path, nanos,
                        FromJson(nanos, "[[-1001], [1500], [1700000000123456789], [null]]"), 8)
                  .status());
    read_as(nanos_path, arrow::TimeUnit::MICRO, "[[-2], [1], [1700000000123456], [null]]");
    read_as(nanos_path, arrow::TimeUnit::MILLI, "[[-1], [0], [1700000000123], [null]]");
    read_as(nanos_path, arrow::TimeUnit::SECOND, "[[-1], [0], [1700000000], [null]]");

    const auto micros =
        arrow::schema({arrow::field("ts", arrow::timestamp(arrow::TimeUnit::MICRO))});
    const std::string micros_path = Path("timestamp-micros.nimble");
    ASSERT_OK(WriteFile(micros_path, micros, FromJson(micros, "[[-1], [1]]"), 8).status());
    read_as(micros_path, arrow::TimeUnit::NANO, "[[-1000], [1000]]");
}

TEST_F(NimbleFileFormatTest, PrunesStripesByTimestampsInTheReadUnit) {
    // Stripes of microseconds [1500, 1700] and [-1500, -1200], which a millisecond read floors to
    // [1, 1] and [-2, -2]. Chunk statistics are floored the same way, so a predicate on the values
    // read keeps the stripes holding them.
    const auto micros =
        arrow::schema({arrow::field("ts", arrow::timestamp(arrow::TimeUnit::MICRO))});
    const std::string path = Path("timestamp-pruning.nimble");
    ASSERT_OK(WriteFile(path, micros, FromJson(micros, "[[1500], [1700], [-1500], [-1200]]"),
                        /*batch_size=*/2, "zstd", {{NIMBLE_WRITE_STRIPE_MAX_ROWS, "2"}})
                  .status());
    const auto millis =
        arrow::schema({arrow::field("ts", arrow::timestamp(arrow::TimeUnit::MILLI))});
    auto read = [&](const std::shared_ptr<Predicate>& predicate) -> Result<ReadResult> {
        return ReadAll(path, millis, 8, predicate);
    };
    auto at = [](int64_t millisecond) { return Literal(Timestamp(millisecond, 0)); };

    ASSERT_OK_AND_ASSIGN(ReadResult result,
                         read(PredicateBuilder::Equal(0, "ts", FieldType::TIMESTAMP, at(1))));
    ASSERT_TRUE(result.array->Equals(FromJson(millis, "[[1], [1]]"))) << result.array->ToString();
    ASSERT_OK_AND_ASSIGN(result,
                         read(PredicateBuilder::Equal(0, "ts", FieldType::TIMESTAMP, at(-2))));
    ASSERT_TRUE(result.array->Equals(FromJson(millis, "[[-2], [-2]]"))) << result.array->ToString();
    ASSERT_OK_AND_ASSIGN(result,
                         read(PredicateBuilder::LessThan(0, "ts", FieldType::TIMESTAMP, at(-1))));
    ASSERT_TRUE(result.array->Equals(FromJson(millis, "[[-2], [-2]]"))) << result.array->ToString();
    // The floored bounds are exact: no value read is above 1 ms.
    ASSERT_OK_AND_ASSIGN(result,
                         read(PredicateBuilder::GreaterThan(0, "ts", FieldType::TIMESTAMP, at(1))));
    ASSERT_EQ(0, result.array->length());
}

TEST_F(NimbleFileFormatTest, RoundTripsManyStripesAndNestedNulls) {
    const auto schema = arrow::schema({
        arrow::field("id", arrow::int64()),
        arrow::field("name", arrow::utf8()),
        arrow::field("row", arrow::struct_({arrow::field("tags", arrow::list(arrow::utf8())),
                                            arrow::field("score", arrow::float64())})),
    });
    std::string json = "[";
    for (int32_t i = 0; i < 1000; ++i) {
        if (i > 0) {
            json += ",";
        }
        std::string name = i % 7 == 0 ? "null" : "\"name-" + std::to_string(i % 13) + "\"";
        std::string row;
        if (i % 11 == 0) {
            row = "null";
        } else if (i % 5 == 0) {
            row = R"({"tags": null, "score": null})";
        } else {
            row = R"({"tags": ["t)" + std::to_string(i % 3) + R"(", null], "score": )" +
                  std::to_string(i * 0.5) + "}";
        }
        // Rows 300 to 399 have only null names, so the stripe holding them omits that stream.
        if (i >= 300 && i < 400) {
            name = "null";
        }
        json += "[" + std::to_string(i) + "," + name + "," + row + "]";
    }
    json += "]";
    const std::shared_ptr<arrow::Array> expected = FromJson(schema, json);
    const std::string path = Path("stripes.nimble");
    ASSERT_OK(WriteFile(path, schema, expected, /*batch_size=*/64, "zstd",
                        {{NIMBLE_WRITE_STRIPE_MAX_ROWS, "100"}})
                  .status());
    // Stripes are also cut by their buffered size.
    const std::string sized_path = Path("sized-stripes.nimble");
    ASSERT_OK(WriteFile(sized_path, schema, expected, /*batch_size=*/64, "zstd",
                        {{NIMBLE_WRITE_STRIPE_SIZE, "4 kb"}})
                  .status());
    for (const std::string& file : {path, sized_path}) {
        SCOPED_TRACE(file);
        ASSERT_OK_AND_ASSIGN(ReadResult result, ReadAll(file, schema, /*batch_size=*/37));
        ASSERT_TRUE(result.array->Equals(expected));
        ASSERT_EQ(1000u, result.row_ids.size());
        for (uint64_t i = 0; i < result.row_ids.size(); ++i) {
            ASSERT_EQ(i, result.row_ids[i]);
        }
    }

    // Projection, in another order than the file.
    const auto projected = arrow::schema({schema->field(2), schema->field(0)});
    ASSERT_OK_AND_ASSIGN(ReadResult projected_result, ReadAll(path, projected, 128));
    const auto& struct_array = checked_cast<const arrow::StructArray&>(*expected);
    std::shared_ptr<arrow::Array> expected_projection =
        arrow::StructArray::Make({struct_array.field(2), struct_array.field(0)},
                                 projected->fields())
            .ValueOrDie();
    ASSERT_TRUE(projected_result.array->Equals(expected_projection));
}

// The writer takes validity a range at a time and copies the values of each run of non-null
// rows at once. Batches of 13 rows start at offsets that are not byte aligned, and stripes of
// 150 rows start with nulls only, then valid rows only, then runs of both.
TEST_F(NimbleFileFormatTest, RoundTripsRunsOfNullsAtUnalignedOffsets) {
    const auto schema = arrow::schema({
        arrow::field("flag", arrow::boolean()),
        arrow::field("id", arrow::int64()),
        arrow::field("amount", arrow::decimal128(18, 2)),
        arrow::field("name", arrow::utf8()),
        arrow::field("ts", arrow::timestamp(arrow::TimeUnit::MICRO)),
        arrow::field("row", arrow::struct_({arrow::field("x", arrow::int32())})),
        arrow::field("tags", arrow::list(arrow::int32())),
    });
    std::string json = "[";
    for (int32_t i = 0; i < 600; ++i) {
        if (i > 0) {
            json += ",";
        }
        const bool null = i < 100 || (i >= 200 && i % 10 < 7);
        if (null) {
            json += "[null, null, null, null, null, null, null]";
            continue;
        }
        const std::string n = std::to_string(i);
        json += "[" + std::string(i % 3 == 0 ? "true" : "false") + "," + std::to_string(i * 7) +
                ",\"" + n + ".25\",\"n" + std::to_string(i % 5) + "\"," + std::to_string(i * 1000) +
                ",{\"x\": " + n + "},[" + n + "," + std::to_string(i + 1) + "]]";
    }
    json += "]";
    const std::shared_ptr<arrow::Array> expected = FromJson(schema, json);
    const std::string path = Path("null-runs.nimble");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FormatWriter> writer,
                         WriteFile(path, schema, expected, /*batch_size=*/13, "zstd",
                                   {{NIMBLE_WRITE_STRIPE_MAX_ROWS, "150"}}));
    ASSERT_OK_AND_ASSIGN(ReadResult result, ReadAll(path, schema, /*batch_size=*/64));
    ASSERT_TRUE(result.array->Equals(expected)) << result.array->ToString();

    // The statistics count the nulls of every range and bound the values of every run.
    auto* provider = dynamic_cast<WrittenFileStatsProvider*>(writer.get());
    ASSERT_NE(provider, nullptr);
    ASSERT_OK_AND_ASSIGN(ColumnStatsVector stats, provider->ExtractWrittenFileStats(pool_));
    ASSERT_EQ(7u, stats.size());
    for (size_t i = 0; i < stats.size(); ++i) {
        ASSERT_EQ(std::optional<int64_t>(380), stats[i]->NullCount()) << i;
    }
    const auto& flags = dynamic_cast<const BooleanColumnStats&>(*stats[0]);
    ASSERT_EQ(std::optional<bool>(false), flags.Min());
    ASSERT_EQ(std::optional<bool>(true), flags.Max());
    const auto& ids = dynamic_cast<const BigIntColumnStats&>(*stats[1]);
    ASSERT_EQ(std::optional<int64_t>(700), ids.Min());
    ASSERT_EQ(std::optional<int64_t>(4193), ids.Max());
    const auto& names = dynamic_cast<const StringColumnStats&>(*stats[3]);
    ASSERT_EQ(std::optional<std::string>("n0"), names.Min());
    ASSERT_EQ(std::optional<std::string>("n4"), names.Max());
}

TEST_F(NimbleFileFormatTest, RetriesAStripeAfterAReadFailure) {
    // Two stripes larger than the tail read when the file is opened, so decoding the first stripe
    // reads from the input.
    const auto schema = RandomInt64Schema();
    const std::string path = Path("retry.nimble");
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::Array> expected,
                         WriteRandomInt64File(path, /*stripes=*/2, /*stripe_rows=*/200000));

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<InputStream> file, file_system_->Open(path));
    auto input = std::make_shared<FailOnceInputStream>(file);
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileBatchReader> reader, OpenReader(input, 4096));
    ::ArrowSchema ffi_schema = {};
    ASSERT_TRUE(arrow::ExportSchema(*schema, &ffi_schema).ok());
    ASSERT_OK(reader->SetReadSchema(&ffi_schema, /*predicate=*/nullptr, std::nullopt));
    input->Arm();
    ASSERT_NOK_WITH_MSG(reader->NextBatch().status(), "injected");
    // The retry starts again at the first stripe instead of skipping it.
    ASSERT_OK_AND_ASSIGN(ReadResult result, ReadRemaining(reader.get(), schema, 4096));
    ASSERT_TRUE(result.array->Equals(expected));
    ASSERT_EQ(0u, result.row_ids.front());
    // The second stripe ends inside the tail read when the file was opened, and only its bytes
    // before the tail are read again, so no byte of the file is read twice.
    ASSERT_OK_AND_ASSIGN(uint64_t storage_bytes,
                         result.metrics->GetCounter(NimbleMetrics::READ_STORAGE_BYTES));
    ASSERT_OK_AND_ASSIGN(std::string bytes, ReadFileBytes(path));
    ASSERT_LE(storage_bytes, bytes.size());
}

TEST_F(NimbleFileFormatTest, CountsTheBytesOfAShortReadThatFails) {
    // Bytes the input returns count as read even when the read they belong to fails afterwards,
    // as a short read followed by an error does.
    const auto schema = RandomInt64Schema();
    const std::string path = Path("short-read.nimble");
    ASSERT_OK(WriteRandomInt64File(path, /*stripes=*/2, /*stripe_rows=*/200000).status());
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<InputStream> file, file_system_->Open(path));
    auto input = std::make_shared<FailOnceInputStream>(file);
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileBatchReader> reader, OpenReader(input, 4096));
    ::ArrowSchema ffi_schema = {};
    ASSERT_TRUE(arrow::ExportSchema(*schema, &ffi_schema).ok());
    ASSERT_OK(reader->SetReadSchema(&ffi_schema, /*predicate=*/nullptr, std::nullopt));
    ASSERT_OK_AND_ASSIGN(uint64_t before,
                         reader->GetReaderMetrics()->GetCounter(NimbleMetrics::READ_STORAGE_BYTES));
    constexpr int64_t kShortRead = 1000;
    input->ArmShortRead(kShortRead);
    ASSERT_NOK_WITH_MSG(reader->NextBatch().status(), "injected");
    ASSERT_OK_AND_ASSIGN(uint64_t after,
                         reader->GetReaderMetrics()->GetCounter(NimbleMetrics::READ_STORAGE_BYTES));
    ASSERT_EQ(before + kShortRead, after);
}

TEST_F(NimbleFileFormatTest, ReadsOnlyTheTailAndTheStripesItKeeps) {
    // Four stripes of 160 KB, together larger than the 64 KiB and the metadata the reader reads of
    // the end of a file when it opens it. A selection in the first stripe reads it and the tail,
    // not the stripes in between.
    const auto schema = RandomInt64Schema();
    const std::string path = Path("tail.nimble");
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::Array> written,
                         WriteRandomInt64File(path, /*stripes=*/4, /*stripe_rows=*/20000));
    ASSERT_OK_AND_ASSIGN(std::string bytes, ReadFileBytes(path));
    RoaringBitmap32 selection;
    selection.Add(7);
    ASSERT_OK_AND_ASSIGN(ReadResult result,
                         ReadAll(path, schema, /*batch_size=*/1024, nullptr, selection));
    ASSERT_EQ(std::vector<uint64_t>({7}), result.row_ids);
    ASSERT_TRUE(result.array->Equals(*written->Slice(7, 1)));
    ASSERT_OK_AND_ASSIGN(uint64_t storage_bytes,
                         result.metrics->GetCounter(NimbleMetrics::READ_STORAGE_BYTES));
    ASSERT_LT(storage_bytes, bytes.size() / 2);

    // Metadata sections larger than the 64 KiB: the tail grows to them in one more read. The
    // stripe, which holds the one stream, is read alone, so every byte of the file is read once.
    std::mt19937 random(7);
    std::string large_value(200 * 1024, '\0');
    for (char& c : large_value) {
        c = static_cast<char>(random());
    }
    const std::shared_ptr<arrow::Array> rows = written->Slice(0, 100);
    const std::string large_metadata_path = Path("large-metadata.nimble");
    ASSERT_OK(WriteFile(large_metadata_path, schema, rows, /*batch_size=*/100, "none",
                        /*options=*/{}, {{"large", large_value}})
                  .status());
    ASSERT_OK_AND_ASSIGN(std::string large_metadata_bytes, ReadFileBytes(large_metadata_path));
    ASSERT_GT(large_metadata_bytes.size(), 2u * 64 * 1024);
    ASSERT_OK_AND_ASSIGN(ReadResult large_metadata_result,
                         ReadAll(large_metadata_path, schema, /*batch_size=*/64));
    ASSERT_TRUE(large_metadata_result.array->Equals(*rows));
    ASSERT_OK_AND_ASSIGN(
        uint64_t large_metadata_storage_bytes,
        large_metadata_result.metrics->GetCounter(NimbleMetrics::READ_STORAGE_BYTES));
    ASSERT_EQ(large_metadata_bytes.size(), large_metadata_storage_bytes);
}

TEST_F(NimbleFileFormatTest, ReleasesTheInputStreamOnClose) {
    // Like Parquet, Close() frees the file resources of a reader that is kept alive, as the
    // prefetch and concatenating readers keep closed readers until a scan ends.
    const auto schema = arrow::schema({arrow::field("id", arrow::int32())});
    const std::shared_ptr<arrow::Array> written = FromJson(schema, SequentialIdsJson(250));
    const std::string path = Path("close.nimble");
    ASSERT_OK(WriteFile(path, schema, written, /*batch_size=*/50, "none",
                        {{NIMBLE_WRITE_STRIPE_MAX_ROWS, "100"}})
                  .status());
    ASSERT_OK_AND_ASSIGN(std::string bytes, ReadFileBytes(path));

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<InputStream> input, file_system_->Open(path));
    const std::weak_ptr<InputStream> weak_input = input;
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileBatchReader> reader, OpenReader(input, 64));
    input.reset();
    ::ArrowSchema ffi_schema = {};
    ASSERT_TRUE(arrow::ExportSchema(*schema, &ffi_schema).ok());
    ASSERT_OK(reader->SetReadSchema(&ffi_schema, /*predicate=*/nullptr, std::nullopt));
    ASSERT_OK_AND_ASSIGN(ReadResult result, ReadRemaining(reader.get(), schema, 64));
    ASSERT_TRUE(result.array->Equals(written));
    // The open reader keeps the input stream for reads to come.
    ASSERT_FALSE(weak_input.expired());

    reader->Close();
    // Closing releases the input stream, held only by the tablet with the file tail and the
    // stripe group metadata, while the reader object is still alive.
    ASSERT_TRUE(weak_input.expired());
    // Metrics and the row count stay readable, the storage bytes as recorded on close.
    std::shared_ptr<Metrics> metrics = reader->GetReaderMetrics();
    ASSERT_OK_AND_ASSIGN(uint64_t storage_bytes,
                         metrics->GetCounter(NimbleMetrics::READ_STORAGE_BYTES));
    ASSERT_EQ(bytes.size(), storage_bytes);
    ASSERT_OK_AND_ASSIGN(uint64_t rows_read, metrics->GetCounter(NimbleMetrics::READ_ROWS));
    ASSERT_EQ(250u, rows_read);
    ASSERT_OK_AND_ASSIGN(uint64_t rows, reader->GetNumberOfRows());
    ASSERT_EQ(250u, rows);
    // Reading, seeking and planning reads fail instead of touching the released tablet.
    ASSERT_NOK_WITH_MSG(reader->NextBatch().status(), "closed");
    ASSERT_NOK_WITH_MSG(reader->GetPreviousBatchFileRowId(0).status(), "closed");
    auto* prefetch_reader = dynamic_cast<PrefetchFileBatchReader*>(reader.get());
    ASSERT_NE(prefetch_reader, nullptr);
    ASSERT_NOK_WITH_MSG(prefetch_reader->SeekToRow(0), "closed");
    ASSERT_NOK_WITH_MSG(prefetch_reader->GetNextRowToRead().status(), "closed");
    bool need_prefetch = false;
    ASSERT_NOK_WITH_MSG(prefetch_reader->GenReadRanges(&need_prefetch).status(), "closed");
    ASSERT_NOK_WITH_MSG(prefetch_reader->PreBufferRange().status(), "closed");
    // Closing again does nothing.
    reader->Close();
}

TEST_F(NimbleFileFormatTest, AppliesSelectionBitmapPrecisely) {
    const auto schema = arrow::schema({arrow::field("id", arrow::int32())});
    const std::shared_ptr<arrow::Array> written = FromJson(schema, SequentialIdsJson(250));
    const std::string path = Path("selection.nimble");
    ASSERT_OK(WriteFile(path, schema, written, /*batch_size=*/50, "none",
                        {{NIMBLE_WRITE_STRIPE_MAX_ROWS, "100"}})
                  .status());
    RoaringBitmap32 selection;
    // Rows in the first and third stripes only; the second stripe is skipped entirely.
    for (int32_t row : {0, 5, 99, 200, 201, 249}) {
        selection.Add(row);
    }
    ASSERT_OK_AND_ASSIGN(ReadResult result,
                         ReadAll(path, schema, /*batch_size=*/4, nullptr, selection));
    ASSERT_EQ(std::vector<uint64_t>({0, 5, 99, 200, 201, 249}), result.row_ids);
    ASSERT_OK_AND_ASSIGN(uint64_t target_stripes,
                         result.metrics->GetCounter(NimbleMetrics::READ_STRIPES_AFTER_FILTER));
    ASSERT_EQ(2u, target_stripes);
    ASSERT_TRUE(result.array->Equals(FromJson(schema, "[[0],[5],[99],[200],[201],[249]]")));

    RoaringBitmap32 out_of_range;
    out_of_range.Add(250);
    ASSERT_NOK(ReadAll(path, schema, 4, nullptr, out_of_range).status());
}

TEST_F(NimbleFileFormatTest, DecodesTheSelectedRowsOfEveryType) {
    // Flat columns decode the selected rows alone, while timestamp and nested columns take them
    // from the decoded stripe: both return the rows of a full read.
    const auto schema = AllTypesSchema();
    const std::shared_ptr<arrow::Array> written = FromJson(schema, kAllTypesJson);
    const std::vector<int64_t> rows = {1, 2, 4};
    RoaringBitmap32 selection;
    for (int64_t row : rows) {
        selection.Add(static_cast<int32_t>(row));
    }
    for (const std::string compression : {"none", "zstd", "lz4"}) {
        SCOPED_TRACE(compression);
        const std::string path = Path("selected-types-" + compression + ".nimble");
        ASSERT_OK(WriteFile(path, schema, written, /*batch_size=*/2, compression).status());
        ASSERT_OK_AND_ASSIGN(ReadResult result,
                             ReadAll(path, schema, /*batch_size=*/2, nullptr, selection));
        ASSERT_EQ(std::vector<uint64_t>({1, 2, 4}), result.row_ids);
        const std::shared_ptr<arrow::Array> expected = TakeRows(written, rows);
        ASSERT_TRUE(result.array->Equals(expected)) << result.array->ToString() << "\nvs\n"
                                                    << expected->ToString();
    }

    // Many stripes, with nulls, dictionary-encoded strings, and a stripe whose `name` stream is
    // absent because every name in it is null.
    const auto flat_schema =
        arrow::schema({arrow::field("id", arrow::int64()), arrow::field("name", arrow::utf8()),
                       arrow::field("flag", arrow::boolean())});
    std::string json = "[";
    for (int32_t i = 0; i < 1000; ++i) {
        const bool null_name = i % 7 == 0 || (i >= 300 && i < 400);
        const std::string name = null_name ? "null" : "\"name-" + std::to_string(i % 13) + "\"";
        const std::string flag = i % 5 == 0 ? "null" : (i % 3 == 0 ? "true" : "false");
        json += (i > 0 ? ",[" : "[") + std::to_string(i * 3) + "," + name + "," + flag + "]";
    }
    json += "]";
    const std::shared_ptr<arrow::Array> flat = FromJson(flat_schema, json);
    const std::string path = Path("selected-stripes.nimble");
    ASSERT_OK(WriteFile(path, flat_schema, flat, /*batch_size=*/64, "zstd",
                        {{NIMBLE_WRITE_STRIPE_MAX_ROWS, "100"}})
                  .status());
    std::vector<int64_t> flat_rows;
    RoaringBitmap32 flat_selection;
    for (int64_t row = 0; row < 1000; row += row < 500 ? 11 : 1) {
        flat_rows.push_back(row);
        flat_selection.Add(static_cast<int32_t>(row));
    }
    ASSERT_OK_AND_ASSIGN(ReadResult result,
                         ReadAll(path, flat_schema, /*batch_size=*/37, nullptr, flat_selection));
    ASSERT_EQ(flat_rows.size(), result.row_ids.size());
    for (size_t i = 0; i < flat_rows.size(); ++i) {
        ASSERT_EQ(static_cast<uint64_t>(flat_rows[i]), result.row_ids[i]);
    }
    const std::shared_ptr<arrow::Array> expected = TakeRows(flat, flat_rows);
    ASSERT_TRUE(result.array->Equals(expected));
}

TEST_F(NimbleFileFormatTest, SupportsPrefetchReads) {
    const auto schema = arrow::schema({arrow::field("id", arrow::int32())});
    const std::shared_ptr<arrow::Array> written = FromJson(schema, SequentialIdsJson(250));
    const std::string path = Path("prefetch.nimble");
    ASSERT_OK(WriteFile(path, schema, written, /*batch_size=*/50, "none",
                        {{NIMBLE_WRITE_STRIPE_MAX_ROWS, "100"}})
                  .status());
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileBatchReader> file_reader, OpenReader(path, 64));
    auto* reader = dynamic_cast<PrefetchFileBatchReader*>(file_reader.get());
    ASSERT_NE(reader, nullptr);
    ::ArrowSchema ffi_schema = {};
    ASSERT_TRUE(arrow::ExportSchema(*schema, &ffi_schema).ok());
    ASSERT_OK(reader->SetReadSchema(&ffi_schema, /*predicate=*/nullptr, std::nullopt));

    // The file is split into one read range per stripe.
    using Ranges = std::vector<std::pair<uint64_t, uint64_t>>;
    bool need_prefetch = false;
    ASSERT_OK_AND_ASSIGN(Ranges ranges, reader->GenReadRanges(&need_prefetch));
    ASSERT_TRUE(need_prefetch);
    ASSERT_EQ(Ranges({{0, 100}, {100, 200}, {200, 250}}), ranges);

    // Only the stripes of the read ranges are read, and seeks must not land inside them.
    ASSERT_OK(reader->SetReadRanges({{100, 200}, {200, 250}}));
    ASSERT_OK_AND_ASSIGN(uint64_t next_row, reader->GetNextRowToRead());
    ASSERT_EQ(100u, next_row);
    // The reader already holds this small file, read with its end when the file was opened, so
    // nothing is left to pre-buffer.
    ASSERT_OK_AND_ASSIGN(Ranges pre_buffer_ranges, reader->PreBufferRange());
    ASSERT_TRUE(pre_buffer_ranges.empty());
    ASSERT_NOK(reader->SeekToRow(150));
    ASSERT_OK(reader->SeekToRow(200));
    ASSERT_OK_AND_ASSIGN(BatchReader::ReadBatch batch, reader->NextBatch());
    ASSERT_FALSE(BatchReader::IsEofBatch(batch));
    std::shared_ptr<arrow::Array> array =
        arrow::ImportArray(batch.first.get(), batch.second.get()).ValueOrDie();
    ASSERT_TRUE(array->Equals(written->Slice(200))) << array->ToString();
    ASSERT_OK_AND_ASSIGN(next_row, reader->GetNextRowToRead());
    ASSERT_EQ(250u, next_row);
    ASSERT_OK_AND_ASSIGN(batch, reader->NextBatch());
    ASSERT_TRUE(BatchReader::IsEofBatch(batch));

    // In a file whose stripes run past what the reader read of its end, the pre-buffer ranges
    // cover every stripe, one coalesced read each, since the shared prefetch cache asks only one
    // of the parallel readers of a file for them. The last stripe's range stops where the bytes
    // the reader holds begin.
    const std::string large_path = Path("prefetch-large.nimble");
    ASSERT_OK(WriteRandomInt64File(large_path, /*stripes=*/3, /*stripe_rows=*/200000).status());
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileBatchReader> large_file_reader,
                         OpenReader(large_path, 4096));
    auto* large_reader = dynamic_cast<PrefetchFileBatchReader*>(large_file_reader.get());
    ASSERT_NE(large_reader, nullptr);
    ASSERT_TRUE(arrow::ExportSchema(*RandomInt64Schema(), &ffi_schema).ok());
    ASSERT_OK(large_reader->SetReadSchema(&ffi_schema, /*predicate=*/nullptr, std::nullopt));
    ASSERT_OK(large_reader->SetReadRanges({{200000, 400000}}));
    ASSERT_OK_AND_ASSIGN(pre_buffer_ranges, large_reader->PreBufferRange());
    ASSERT_EQ(3u, pre_buffer_ranges.size());
    for (const auto& [offset, length] : pre_buffer_ranges) {
        ASSERT_GT(length, 0u) << offset;
    }
}

TEST_F(NimbleFileFormatTest, SkipsStripesByChunkStatistics) {
    const auto schema =
        arrow::schema({arrow::field("id", arrow::int32()), arrow::field("v", arrow::utf8())});
    std::string json = "[";
    for (int32_t i = 0; i < 300; ++i) {
        json += (i > 0 ? ",[" : "[") + std::to_string(i) + ",\"v" + std::to_string(i) + "\"]";
    }
    json += "]";
    const std::shared_ptr<arrow::Array> written = FromJson(schema, json);
    const std::string path = Path("predicate.nimble");
    ASSERT_OK(WriteFile(path, schema, written, /*batch_size=*/100, "zstd",
                        {{NIMBLE_WRITE_STRIPE_MAX_ROWS, "100"}})
                  .status());
    const auto predicate =
        PredicateBuilder::GreaterThan(0, "id", FieldType::INT, Literal(int32_t{250}));
    // Reads `path` and returns the stripe counters of the reader metrics.
    auto read_stripes = [&](const std::shared_ptr<Predicate>& filter,
                            const std::optional<RoaringBitmap32>& selection, ReadResult* result,
                            uint64_t* total, uint64_t* after_filter) {
        ASSERT_OK_AND_ASSIGN(*result, ReadAll(path, schema, 64, filter, selection));
        ASSERT_OK_AND_ASSIGN(*total,
                             result->metrics->GetCounter(NimbleMetrics::READ_STRIPES_TOTAL));
        ASSERT_OK_AND_ASSIGN(*after_filter,
                             result->metrics->GetCounter(NimbleMetrics::READ_STRIPES_AFTER_FILTER));
    };
    ReadResult result;
    uint64_t total = 0;
    uint64_t after_filter = 0;
    ASSERT_NO_FATAL_FAILURE(read_stripes(predicate, std::nullopt, &result, &total, &after_filter));
    // Only the last stripe can match; the reader returns it whole and the caller filters rows.
    ASSERT_EQ(3u, total);
    ASSERT_EQ(1u, after_filter);
    ASSERT_EQ(100, result.array->length());
    ASSERT_EQ(200u, result.row_ids.front());
    ASSERT_EQ(299u, result.row_ids.back());
    ASSERT_OK_AND_ASSIGN(uint64_t rows, result.metrics->GetCounter(NimbleMetrics::READ_ROWS));
    ASSERT_EQ(100u, rows);
    ASSERT_OK_AND_ASSIGN(uint64_t batches,
                         result.metrics->GetCounter(NimbleMetrics::READ_BATCH_COUNT));
    ASSERT_EQ(2u, batches);
    ASSERT_OK_AND_ASSIGN(uint64_t storage_bytes,
                         result.metrics->GetCounter(NimbleMetrics::READ_STORAGE_BYTES));
    ASSERT_GT(storage_bytes, 0u);

    // Predicate fields are resolved by name, so a field index from another schema still works,
    // and a predicate on a field the file lacks keeps every stripe.
    const auto reordered =
        PredicateBuilder::GreaterThan(1, "id", FieldType::INT, Literal(int32_t{250}));
    ASSERT_NO_FATAL_FAILURE(read_stripes(reordered, std::nullopt, &result, &total, &after_filter));
    ASSERT_EQ(1u, after_filter);
    const auto missing =
        PredicateBuilder::GreaterThan(0, "missing", FieldType::INT, Literal(int32_t{250}));
    ASSERT_NO_FATAL_FAILURE(read_stripes(missing, std::nullopt, &result, &total, &after_filter));
    ASSERT_EQ(3u, after_filter);

    const auto no_match = PredicateBuilder::LessThan(0, "id", FieldType::INT, Literal(int32_t{-1}));
    ASSERT_NO_FATAL_FAILURE(read_stripes(no_match, std::nullopt, &result, &total, &after_filter));
    ASSERT_EQ(0u, after_filter);
    ASSERT_EQ(0, result.array->length());

    // With a selection, only stripes that hold selected rows and may match are read.
    RoaringBitmap32 selection;
    selection.Add(5);
    selection.Add(260);
    ASSERT_NO_FATAL_FAILURE(read_stripes(predicate, selection, &result, &total, &after_filter));
    ASSERT_EQ(1u, after_filter);
    ASSERT_EQ(std::vector<uint64_t>({260}), result.row_ids);
    // The stripe is read whole for its one selected row.
    ASSERT_OK_AND_ASSIGN(uint64_t stripe_rows_read,
                         result.metrics->GetCounter(NimbleMetrics::READ_STRIPE_ROWS_READ));
    ASSERT_EQ(100u, stripe_rows_read);

    // Chunk statistics are optional, so ones the reader cannot decode keep every stripe instead
    // of failing a read with a predicate. Overwrite them with bytes no codec or table accepts.
    ASSERT_OK_AND_ASSIGN(std::string bytes, ReadFileBytes(path));
    ASSERT_OK_AND_ASSIGN(Postscript postscript, ParsePostscript(bytes));
    std::string footer_bytes = bytes.substr(bytes.size() - kPostscriptSize - postscript.footer_size,
                                            postscript.footer_size);
    if (postscript.footer_compression != CompressionType::kUncompressed) {
        ASSERT_OK_AND_ASSIGN(footer_bytes, Decompress(postscript.footer_compression, footer_bytes));
    }
    ASSERT_OK_AND_ASSIGN(Footer footer, ParseFooter(footer_bytes));
    const auto section = footer.optional_sections.find(std::string(kChunkStatsV2Section));
    ASSERT_NE(section, footer.optional_sections.end());
    bytes.replace(static_cast<size_t>(section->second.offset), section->second.size,
                  section->second.size, '\xff');
    const std::string undecodable = Path("undecodable-stats.nimble");
    ASSERT_OK(WriteFileBytes(undecodable, bytes));
    ASSERT_OK_AND_ASSIGN(result, ReadAll(undecodable, schema, 64, predicate));
    ASSERT_OK_AND_ASSIGN(after_filter,
                         result.metrics->GetCounter(NimbleMetrics::READ_STRIPES_AFTER_FILTER));
    ASSERT_EQ(3u, after_filter);
    ASSERT_TRUE(result.array->Equals(written));
}

TEST_F(NimbleFileFormatTest, ReadsChunkStatisticsOneStripeGroupAtATime) {
    // Three stripes, each in a stripe group of its own with its own chunk statistics group, as a
    // file whose metadata outgrows one group is written.
    const auto schema = arrow::schema({arrow::field("id", arrow::int32())});
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<SchemaNode> root, BuildSchemaTree(*schema));
    const std::string path = Path("stats-groups.nimble");
    {
        const Encoder encoder{CompressionOptions()};
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<OutputStream> output,
                             file_system_->Create(path, /*overwrite=*/false));
        TabletWriter tablet(output, &encoder);
        tablet.SetWriteChunkStats(true);
        for (uint32_t stripe = 0; stripe < 3; ++stripe) {
            ASSERT_OK(tablet.WriteStripe(/*rows=*/10 + stripe, {}));
            // Private: the test target is built without access control.
            ASSERT_OK(tablet.FlushStripeGroup());
        }
        ASSERT_OK(tablet.WriteOptionalSection(std::string(kSchemaSection),
                                              SerializeSchema(FlattenSchemaTree(*root))));
        ASSERT_OK(tablet.Close());
        ASSERT_OK(output->Close());
    }

    // Damage the statistics of the first group only.
    ASSERT_OK_AND_ASSIGN(std::string bytes, ReadFileBytes(path));
    ASSERT_OK_AND_ASSIGN(Postscript postscript, ParsePostscript(bytes));
    std::string footer_bytes = bytes.substr(bytes.size() - kPostscriptSize - postscript.footer_size,
                                            postscript.footer_size);
    if (postscript.footer_compression != CompressionType::kUncompressed) {
        ASSERT_OK_AND_ASSIGN(footer_bytes, Decompress(postscript.footer_compression, footer_bytes));
    }
    ASSERT_OK_AND_ASSIGN(Footer footer, ParseFooter(footer_bytes));
    const auto root_section = footer.optional_sections.find(std::string(kChunkStatsV2Section));
    ASSERT_NE(root_section, footer.optional_sections.end());
    std::string root_bytes =
        bytes.substr(static_cast<size_t>(root_section->second.offset), root_section->second.size);
    if (root_section->second.compression != CompressionType::kUncompressed) {
        ASSERT_OK_AND_ASSIGN(root_bytes, Decompress(root_section->second.compression, root_bytes));
    }
    ASSERT_OK_AND_ASSIGN(std::vector<MetadataSection> groups, ParseChunkStatsRoot(root_bytes));
    ASSERT_EQ(3u, groups.size());
    ASSERT_GT(groups[0].size, 0u);
    bytes.replace(static_cast<size_t>(groups[0].offset), groups[0].size, groups[0].size, '\xff');
    const std::string damaged = Path("stats-groups-damaged.nimble");
    ASSERT_OK(WriteFileBytes(damaged, bytes));

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<InputStream> input, file_system_->Open(damaged));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<TabletReader> tablet, TabletReader::Open(input));
    ASSERT_EQ(3u, tablet->StripeCount());
    ASSERT_OK_AND_ASSIGN(bool has_stats, tablet->HasChunkStats());
    ASSERT_TRUE(has_stats);
    // The statistics of a stripe are read from its own group, so the damaged group is not read.
    ASSERT_OK_AND_ASSIGN(const StripeStats* last, tablet->ReadStripeStats(2));
    ASSERT_TRUE(last->available);
    ASSERT_EQ(12u, last->rows);
    ASSERT_OK_AND_ASSIGN(const StripeStats* middle, tablet->ReadStripeStats(1));
    ASSERT_TRUE(middle->available);
    ASSERT_EQ(11u, middle->rows);
    // Reading the stripe again serves the group already loaded.
    ASSERT_OK_AND_ASSIGN(const StripeStats* last_again, tablet->ReadStripeStats(2));
    ASSERT_EQ(last, last_again);
    // The damaged group fails, named, when its stripe or the whole file is read.
    ASSERT_NOK_WITH_MSG(tablet->ReadStripeStats(0).status(), "chunk statistics v2");
    ASSERT_NOK_WITH_MSG(tablet->ReadAllStripeStats().status(), "stats-groups-damaged.nimble");
    ASSERT_NOK(tablet->ReadStripeStats(3).status());

    // The undamaged file reads the same statistics whole.
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<InputStream> intact_input, file_system_->Open(path));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<TabletReader> intact, TabletReader::Open(intact_input));
    ASSERT_OK_AND_ASSIGN(std::vector<StripeStats> all, intact->ReadAllStripeStats());
    ASSERT_EQ(3u, all.size());
    for (uint32_t stripe = 0; stripe < 3; ++stripe) {
        ASSERT_TRUE(all[stripe].available) << stripe;
        ASSERT_EQ(10u + stripe, all[stripe].rows) << stripe;
    }
}

TEST_F(NimbleFileFormatTest, MatchesArrowSchemaFieldsToNimbleFieldsByName) {
    const auto point =
        arrow::struct_({arrow::field("x", arrow::int32()), arrow::field("y", arrow::int32())});
    const auto schema =
        arrow::schema({arrow::field("a", arrow::int32()), arrow::field("b", arrow::int32()),
                       arrow::field("p", point)});
    const std::shared_ptr<arrow::Array> written =
        FromJson(schema, R"([[10, 20, [1, 2]], [30, 40, [3, 4]]])");
    // Writes `written` with an Arrow schema of `stored_schema` in place of the one the writer
    // derives from `schema`, as another writer may have stored it.
    auto write_with_stored_schema = [&](const std::string& path,
                                        const std::shared_ptr<arrow::Schema>& stored_schema) {
        arrow::Result<std::shared_ptr<arrow::Buffer>> stored =
            arrow::ipc::SerializeSchema(*stored_schema);
        ASSERT_TRUE(stored.ok()) << stored.status().ToString();
        ASSERT_OK(WriteFile(path, schema, written, /*batch_size=*/1, "zstd",
                            {{NIMBLE_WRITE_STRIPE_MAX_ROWS, "1"}},
                            {{"ARROW:schema", (*stored)->ToString()}})
                      .status());
    };

    // The stored schema swaps the same-typed fields of the row and of its struct, which the types
    // alone cannot tell apart. Values, stripe pruning and statistics follow the field names.
    const std::string path = Path("reordered.nimble");
    ASSERT_NO_FATAL_FAILURE(write_with_stored_schema(
        path,
        arrow::schema({arrow::field("b", arrow::int32()), arrow::field("a", arrow::int32()),
                       arrow::field("p", arrow::struct_({arrow::field("y", arrow::int32()),
                                                         arrow::field("x", arrow::int32())}))})));
    ASSERT_OK_AND_ASSIGN(ReadResult result, ReadAll(path, schema, 8));
    ASSERT_TRUE(result.array->Equals(written)) << result.array->ToString();
    const auto predicate = PredicateBuilder::Equal(0, "a", FieldType::INT, Literal(int32_t{30}));
    ASSERT_OK_AND_ASSIGN(result, ReadAll(path, schema, 8, predicate));
    ASSERT_OK_AND_ASSIGN(uint64_t after_filter,
                         result.metrics->GetCounter(NimbleMetrics::READ_STRIPES_AFTER_FILTER));
    ASSERT_EQ(1u, after_filter);
    ASSERT_TRUE(result.array->Equals(written->Slice(1))) << result.array->ToString();
    ASSERT_OK_AND_ASSIGN(ExtractResult stats, ExtractStats(path, schema));
    const auto& a_stats = dynamic_cast<const IntColumnStats&>(*stats.first[0]);
    ASSERT_EQ(std::optional<int32_t>(10), a_stats.Min());
    ASSERT_EQ(std::optional<int32_t>(30), a_stats.Max());

    // A stored schema naming a field the Nimble schema lacks cannot be matched.
    const std::string renamed = Path("renamed.nimble");
    ASSERT_NO_FATAL_FAILURE(write_with_stored_schema(
        renamed, arrow::schema({arrow::field("c", arrow::int32()),
                                arrow::field("b", arrow::int32()), arrow::field("p", point)})));
    ASSERT_NOK_WITH_MSG(OpenReader(renamed, 8).status(), "has field 'a'");
}

TEST_F(NimbleFileFormatTest, MatchesReadFieldsByNameWhateverTheirFieldIds) {
    // A format table reads files another table wrote, whose paimon field ids are that table's own.
    // Fields are matched by name at every level, so a field the read names reads its values even
    // when its id differs, rather than reading as null.
    auto with_id = [](const std::shared_ptr<arrow::Field>& field, int32_t id) {
        return field->WithMetadata(
            arrow::key_value_metadata({DataField::FIELD_ID}, {std::to_string(id)}));
    };
    const auto written_schema = arrow::schema(
        {with_id(arrow::field("name", arrow::utf8()), 0),
         with_id(arrow::field("id", arrow::int32()), 1),
         with_id(arrow::field("p", arrow::struct_({with_id(arrow::field("x", arrow::int32()), 3),
                                                   with_id(arrow::field("y", arrow::int32()), 4)})),
                 2)});
    const std::string path = Path("written_by_another_table.nimble");
    ASSERT_OK(
        WriteFile(path, written_schema,
                  FromJson(written_schema, R"([["alice", 1, [10, 20]], ["bob", 2, [30, 40]]])"),
                  /*batch_size=*/8)
            .status());

    // The reading table declares the columns in an order of its own, with ids of its own.
    const auto read_schema = arrow::schema(
        {with_id(arrow::field("id", arrow::int32()), 0),
         with_id(arrow::field("name", arrow::utf8()), 1),
         with_id(arrow::field("p", arrow::struct_({with_id(arrow::field("y", arrow::int32()), 5),
                                                   with_id(arrow::field("x", arrow::int32()), 6)})),
                 4)});
    ASSERT_OK_AND_ASSIGN(ReadResult result, ReadAll(path, read_schema, 8));
    const std::shared_ptr<arrow::Array> expected =
        FromJson(read_schema, R"([[1, "alice", [20, 10]], [2, "bob", [40, 30]]])");
    ASSERT_TRUE(result.array->Equals(expected)) << result.array->ToString();
    ASSERT_TRUE(result.array->type()->Equals(expected->type(), /*check_metadata=*/true))
        << result.array->type()->ToString(/*show_metadata=*/true);
}

TEST_F(NimbleFileFormatTest, ReadsOnlyTheStreamsOfTheStructFieldsProjected) {
    // A struct whose small id sits next to 1 MiB of distinct payloads, stored uncompressed so
    // the payloads cost their size to read.
    const auto schema = arrow::schema(
        {arrow::field("s", arrow::struct_({arrow::field("id", arrow::int32()),
                                           arrow::field("payload", arrow::utf8())}))});
    constexpr size_t kPayloadSize = 256 * 1024;
    std::string json = "[";
    for (int32_t i = 0; i < 4; ++i) {
        const std::string payload(kPayloadSize, static_cast<char>('a' + i));
        json += (i > 0 ? ",[[" : "[[") + std::to_string(i) + ",\"" + payload + "\"]]";
    }
    json += ",[null]]";
    const std::shared_ptr<arrow::Array> written = FromJson(schema, json);
    const std::string path = Path("struct-projection.nimble");
    ASSERT_OK(WriteFile(path, schema, written, /*batch_size=*/8, "none").status());

    ASSERT_OK_AND_ASSIGN(ReadResult full, ReadAll(path, schema, 8));
    ASSERT_TRUE(full.array->Equals(written));
    ASSERT_OK_AND_ASSIGN(uint64_t full_bytes,
                         full.metrics->GetCounter(NimbleMetrics::READ_STORAGE_BYTES));

    // Reading s.id alone reads the nulls of s and its ids, not the payload, and keeps the null s.
    const auto id_schema =
        arrow::schema({arrow::field("s", arrow::struct_({arrow::field("id", arrow::int32())}))});
    ASSERT_OK_AND_ASSIGN(ReadResult projected, ReadAll(path, id_schema, 8));
    const std::shared_ptr<arrow::Array> expected =
        FromJson(id_schema, "[[[0]],[[1]],[[2]],[[3]],[null]]");
    ASSERT_TRUE(projected.array->Equals(expected)) << projected.array->ToString();
    ASSERT_OK_AND_ASSIGN(uint64_t projected_bytes,
                         projected.metrics->GetCounter(NimbleMetrics::READ_STORAGE_BYTES));
    ASSERT_GT(full_bytes, 4u * kPayloadSize);
    // The file tail read at open may hold the end of the payload, but no more than that.
    ASSERT_LT(projected_bytes, 128u * 1024) << full_bytes;

    // A struct the read names no file field of still reads its own nulls.
    const auto missing_schema = arrow::schema(
        {arrow::field("s", arrow::struct_({arrow::field("missing", arrow::int32())}))});
    ASSERT_OK_AND_ASSIGN(ReadResult missing, ReadAll(path, missing_schema, 8));
    const std::shared_ptr<arrow::Array> expected_missing =
        FromJson(missing_schema, "[[[null]],[[null]],[[null]],[[null]],[null]]");
    ASSERT_TRUE(missing.array->Equals(expected_missing)) << missing.array->ToString();
}

TEST_F(NimbleFileFormatTest, SkipsStripesByNullCountsAndStringBounds) {
    const auto schema =
        arrow::schema({arrow::field("id", arrow::int32()), arrow::field("name", arrow::utf8())});
    // Stripe 0 names every row "apple", stripe 1 has only null names and stripe 2 names every row
    // "cherry".
    std::string json = "[";
    for (int32_t i = 0; i < 300; ++i) {
        const std::string name = i < 100 ? "\"apple\"" : (i < 200 ? "null" : "\"cherry\"");
        json += (i > 0 ? ",[" : "[") + std::to_string(i) + "," + name + "]";
    }
    json += "]";
    const std::shared_ptr<arrow::Array> written = FromJson(schema, json);
    const std::string path = Path("null-counts.nimble");
    ASSERT_OK(WriteFile(path, schema, written, /*batch_size=*/100, "zstd",
                        {{NIMBLE_WRITE_STRIPE_MAX_ROWS, "100"}})
                  .status());
    auto stripes_after_filter = [&](const std::shared_ptr<Predicate>& predicate,
                                    ReadResult* result) -> Result<uint64_t> {
        PAIMON_ASSIGN_OR_RAISE(*result, ReadAll(path, schema, 64, predicate));
        return result->metrics->GetCounter(NimbleMetrics::READ_STRIPES_AFTER_FILTER);
    };
    const auto is_null = PredicateBuilder::IsNull(1, "name", FieldType::STRING);
    const auto is_not_null = PredicateBuilder::IsNotNull(1, "name", FieldType::STRING);
    const auto is_cherry = PredicateBuilder::Equal(1, "name", FieldType::STRING,
                                                   Literal(FieldType::STRING, "cherry", 6));
    const auto is_apple = PredicateBuilder::Equal(1, "name", FieldType::STRING,
                                                  Literal(FieldType::STRING, "apple", 5));
    ReadResult result;

    // A stripe without the name stream counts all its rows as null.
    ASSERT_OK_AND_ASSIGN(uint64_t after_filter, stripes_after_filter(is_null, &result));
    ASSERT_EQ(1u, after_filter);
    ASSERT_EQ(100u, result.row_ids.front());
    ASSERT_OK_AND_ASSIGN(after_filter, stripes_after_filter(is_not_null, &result));
    ASSERT_EQ(2u, after_filter);
    ASSERT_OK_AND_ASSIGN(after_filter, stripes_after_filter(is_cherry, &result));
    ASSERT_EQ(1u, after_filter);
    ASSERT_EQ(200u, result.row_ids.front());

    // Compound predicates combine the statistics of several columns.
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> and_predicate,
                         PredicateBuilder::And({PredicateBuilder::LessThan(0, "id", FieldType::INT,
                                                                           Literal(int32_t{150})),
                                                is_not_null}));
    ASSERT_OK_AND_ASSIGN(after_filter, stripes_after_filter(and_predicate, &result));
    ASSERT_EQ(1u, after_filter);
    ASSERT_EQ(std::vector<uint64_t>({0, 99}),
              std::vector<uint64_t>({result.row_ids.front(), result.row_ids.back()}));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> or_predicate,
                         PredicateBuilder::Or({PredicateBuilder::GreaterThan(
                                                   0, "id", FieldType::INT, Literal(int32_t{250})),
                                               is_apple}));
    ASSERT_OK_AND_ASSIGN(after_filter, stripes_after_filter(or_predicate, &result));
    ASSERT_EQ(2u, after_filter);
    ASSERT_EQ(200, result.array->length());

    // Binary columns record no bounds, so only their null counts prune IS NULL and IS NOT NULL.
    const auto binary_schema = arrow::schema({arrow::field("bytes", arrow::binary())});
    const std::string binary_path = Path("binary-null-counts.nimble");
    ASSERT_OK(WriteFile(binary_path, binary_schema,
                        FromJson(binary_schema, R"([["a"], ["b"], [null], [null]])"),
                        /*batch_size=*/2, "zstd", {{NIMBLE_WRITE_STRIPE_MAX_ROWS, "2"}})
                  .status());
    for (const auto& [predicate, first_row] :
         {std::make_pair(PredicateBuilder::IsNull(0, "bytes", FieldType::BINARY), 2u),
          std::make_pair(PredicateBuilder::IsNotNull(0, "bytes", FieldType::BINARY), 0u)}) {
        ASSERT_OK_AND_ASSIGN(result, ReadAll(binary_path, binary_schema, 8, predicate));
        ASSERT_OK_AND_ASSIGN(after_filter,
                             result.metrics->GetCounter(NimbleMetrics::READ_STRIPES_AFTER_FILTER));
        ASSERT_EQ(1u, after_filter) << predicate->ToString();
        ASSERT_EQ(std::vector<uint64_t>({first_row, first_row + 1}), result.row_ids);
    }
}

TEST_F(NimbleFileFormatTest, KeepsStripesWhoseChunkStatisticsDisagreeWithTheirData) {
    // The value stream holds two rows, [7, null], but its chunk statistics claim one row and no
    // null. Statistics that do not cover the rows of the column cannot rule out IS NULL: the
    // stripe is kept and its null row returned.
    const auto schema = arrow::schema({arrow::field("v", arrow::int32())});
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<SchemaNode> root, BuildSchemaTree(*schema));
    ASSERT_EQ(1u, root->children[0]->offset);
    const Encoder encoder{CompressionOptions()};
    const std::string path = Path("inconsistent-stats.nimble");
    {
        const std::vector<uint32_t> values = {7};
        ASSERT_OK_AND_ASSIGN(std::string encoded,
                             encoder.EncodeNumeric<uint32_t>(DataType::kInt32, values.data(), 1));
        const std::vector<uint8_t> non_nulls = {1, 0};
        ASSERT_OK_AND_ASSIGN(std::string nullable, encoder.EncodeNullable(DataType::kInt32, encoded,
                                                                          non_nulls.data(), 2));
        EncodedChunk chunk;
        chunk.data = TabletWriter::MakeChunk(nullable);
        chunk.info.rows = 1;
        chunk.info.null_count = 0;
        chunk.info.min = ChunkBound(int32_t{7});
        chunk.info.max = ChunkBound(int32_t{7});
        EncodedStream stream;
        stream.offset = 1;
        stream.chunks.push_back(std::move(chunk));
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<OutputStream> output,
                             file_system_->Create(path, /*overwrite=*/false));
        TabletWriter tablet(output, &encoder);
        ASSERT_OK(tablet.WriteStripe(2, {stream}));
        ASSERT_OK(tablet.WriteOptionalSection(std::string(kSchemaSection),
                                              SerializeSchema(FlattenSchemaTree(*root))));
        ASSERT_OK(tablet.Close());
        ASSERT_OK(output->Close());
    }
    const std::shared_ptr<arrow::Array> expected = FromJson(schema, "[[7], [null]]");
    ASSERT_OK_AND_ASSIGN(ReadResult result, ReadAll(path, schema, 8));
    ASSERT_TRUE(result.array->Equals(*expected)) << result.array->ToString();

    for (const auto& predicate :
         {PredicateBuilder::IsNull(0, "v", FieldType::INT),
          PredicateBuilder::GreaterThan(0, "v", FieldType::INT, Literal(int32_t{100}))}) {
        ASSERT_OK_AND_ASSIGN(result, ReadAll(path, schema, 8, predicate));
        ASSERT_OK_AND_ASSIGN(uint64_t after_filter,
                             result.metrics->GetCounter(NimbleMetrics::READ_STRIPES_AFTER_FILTER));
        ASSERT_EQ(1u, after_filter) << predicate->ToString();
        ASSERT_TRUE(result.array->Equals(*expected)) << result.array->ToString();
    }
    // The extracted file statistics leave the null count and bounds unknown too.
    ASSERT_OK_AND_ASSIGN(ExtractResult stats, ExtractStats(path, schema));
    const auto& v_stats = dynamic_cast<const IntColumnStats&>(*stats.first[0]);
    ASSERT_FALSE(v_stats.NullCount());
    ASSERT_FALSE(v_stats.Min());
    ASSERT_FALSE(v_stats.Max());
}

TEST_F(NimbleFileFormatTest, KeepsStripesWhoseNullsStreamsRecordNoNull) {
    // The reference writer without chunking stores the validity flags of a ROW as plain bools
    // and records no null for them, unlike Paimon and the reference writer with chunking, which
    // count the false flags. Such a nulls stream cannot tell IS NULL to skip a stripe. The file
    // mirrors that layout, without the Arrow schema Paimon stores: stripe 0 has a null nested ROW s
    // and stripe 1 a null root ROW.
    const auto schema =
        arrow::schema({arrow::field("id", arrow::int32()),
                       arrow::field("s", arrow::struct_({arrow::field("x", arrow::int32())}))});
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<SchemaNode> root, BuildSchemaTree(*schema));
    // Stream 0 holds the root nulls, 1 the ids, 2 the nulls of s and 3 its x values.
    ASSERT_EQ(3u, root->children[1]->children[0]->offset);
    const Encoder encoder{CompressionOptions()};
    auto stream = [](uint32_t offset, const std::string& encoded, uint32_t rows) {
        EncodedChunk chunk;
        chunk.data = TabletWriter::MakeChunk(encoded);
        chunk.info.rows = rows;
        chunk.info.null_count = 0;
        EncodedStream result;
        result.offset = offset;
        result.chunks.push_back(std::move(chunk));
        return result;
    };
    auto int32s = [&](uint32_t offset,
                      const std::vector<uint32_t>& values) -> Result<EncodedStream> {
        const auto rows = static_cast<uint32_t>(values.size());
        PAIMON_ASSIGN_OR_RAISE(std::string encoded, encoder.EncodeNumeric<uint32_t>(
                                                        DataType::kInt32, values.data(), rows));
        return stream(offset, encoded, rows);
    };
    auto nulls = [&](uint32_t offset,
                     const std::vector<uint8_t>& non_nulls) -> Result<EncodedStream> {
        const auto rows = static_cast<uint32_t>(non_nulls.size());
        PAIMON_ASSIGN_OR_RAISE(std::string encoded, encoder.EncodeBool(non_nulls.data(), rows));
        return stream(offset, encoded, rows);
    };
    const std::string path = Path("unchunked-nulls.nimble");
    {
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<OutputStream> output,
                             file_system_->Create(path, /*overwrite=*/false));
        TabletWriter tablet(output, &encoder);
        ASSERT_OK_AND_ASSIGN(EncodedStream ids0, int32s(1, {1, 2}));
        ASSERT_OK_AND_ASSIGN(EncodedStream s_nulls, nulls(2, {1, 0}));
        ASSERT_OK_AND_ASSIGN(EncodedStream xs0, int32s(3, {7}));
        ASSERT_OK(tablet.WriteStripe(2, {ids0, s_nulls, xs0}));
        ASSERT_OK_AND_ASSIGN(EncodedStream root_nulls, nulls(0, {1, 0}));
        ASSERT_OK_AND_ASSIGN(EncodedStream ids1, int32s(1, {3}));
        ASSERT_OK_AND_ASSIGN(EncodedStream xs1, int32s(3, {8}));
        ASSERT_OK(tablet.WriteStripe(2, {root_nulls, ids1, xs1}));
        ASSERT_OK(tablet.WriteOptionalSection(std::string(kSchemaSection),
                                              SerializeSchema(FlattenSchemaTree(*root))));
        ASSERT_OK(tablet.Close());
        ASSERT_OK(output->Close());
    }

    // Without a predicate both stripes read, null and valid rows alike.
    ASSERT_OK_AND_ASSIGN(ReadResult result, ReadAll(path, schema, 8));
    const std::shared_ptr<arrow::Array> expected =
        FromJson(schema, R"([[1, {"x": 7}], [2, null], [3, {"x": 8}], [null, null]])");
    ASSERT_TRUE(result.array->Equals(*expected)) << result.array->ToString();

    // Nested ROW: the null count of s is unknown in both stripes, so neither is skipped.
    ASSERT_OK_AND_ASSIGN(
        result, ReadAll(path, schema, 8, PredicateBuilder::IsNull(1, "s", FieldType::STRUCT)));
    ASSERT_OK_AND_ASSIGN(uint64_t after_filter,
                         result.metrics->GetCounter(NimbleMetrics::READ_STRIPES_AFTER_FILTER));
    ASSERT_EQ(2u, after_filter);
    ASSERT_EQ(std::vector<uint64_t>({0, 1, 2, 3}), result.row_ids);
    // Root ROW: stripe 0 has neither root nor id nulls and is skipped, but the null count of id
    // in stripe 1 is unknown.
    ASSERT_OK_AND_ASSIGN(
        result, ReadAll(path, schema, 8, PredicateBuilder::IsNull(0, "id", FieldType::INT)));
    ASSERT_OK_AND_ASSIGN(after_filter,
                         result.metrics->GetCounter(NimbleMetrics::READ_STRIPES_AFTER_FILTER));
    ASSERT_EQ(1u, after_filter);
    ASSERT_EQ(std::vector<uint64_t>({2, 3}), result.row_ids);

    // The file statistics leave both null counts unknown too.
    ASSERT_OK_AND_ASSIGN(ExtractResult extracted, ExtractStats(path, schema));
    ASSERT_EQ(2u, extracted.first.size());
    ASSERT_FALSE(extracted.first[0]->NullCount());
    ASSERT_FALSE(extracted.first[1]->NullCount());
}

TEST_F(NimbleFileFormatTest, KeepsStripesWithSignedZerosAndNaN) {
    const auto schema = arrow::schema({arrow::field("x", arrow::float64())});
    // Stripes of two rows: [-0.0, +0.0], [1.0, NaN] and [5.0, 6.0].
    arrow::DoubleBuilder builder;
    ASSERT_TRUE(
        builder.AppendValues({-0.0, 0.0, 1.0, std::numeric_limits<double>::quiet_NaN(), 5.0, 6.0})
            .ok());
    std::shared_ptr<arrow::Array> values;
    ASSERT_TRUE(builder.Finish(&values).ok());
    std::shared_ptr<arrow::Array> written =
        arrow::StructArray::Make({values}, schema->fields()).ValueOrDie();
    const std::string path = Path("floating-point.nimble");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FormatWriter> writer,
                         WriteFile(path, schema, written, /*batch_size=*/2, "zstd",
                                   {{NIMBLE_WRITE_STRIPE_MAX_ROWS, "2"}}));
    auto stripes_after_filter =
        [&](const std::shared_ptr<Predicate>& predicate) -> Result<uint64_t> {
        PAIMON_ASSIGN_OR_RAISE(ReadResult result, ReadAll(path, schema, 8, predicate));
        return result.metrics->GetCounter(NimbleMetrics::READ_STRIPES_AFTER_FILTER);
    };

    // Paimon orders -0.0 before +0.0, so the first stripe's bounds must cover both zeros. A stripe
    // holding NaN, which Paimon orders after every number, records no bounds and is always kept.
    ASSERT_OK_AND_ASSIGN(uint64_t after_filter, stripes_after_filter(PredicateBuilder::Equal(
                                                    0, "x", FieldType::DOUBLE, Literal(0.0))));
    ASSERT_EQ(2u, after_filter);
    ASSERT_OK_AND_ASSIGN(after_filter, stripes_after_filter(PredicateBuilder::GreaterThan(
                                           0, "x", FieldType::DOUBLE, Literal(1.0))));
    ASSERT_EQ(2u, after_filter);
    ASSERT_OK_AND_ASSIGN(after_filter, stripes_after_filter(PredicateBuilder::LessThan(
                                           0, "x", FieldType::DOUBLE, Literal(-1.0))));
    ASSERT_EQ(1u, after_filter);

    // File-level statistics follow the same rules: the NaN leaves the bounds unknown.
    auto* provider = dynamic_cast<WrittenFileStatsProvider*>(writer.get());
    ASSERT_NE(provider, nullptr);
    ASSERT_OK_AND_ASSIGN(ColumnStatsVector written_stats, provider->ExtractWrittenFileStats(pool_));
    ASSERT_OK_AND_ASSIGN(ExtractResult extracted, ExtractStats(path, schema));
    ASSERT_EQ(written_stats[0]->ToString(), extracted.first[0]->ToString());
    const auto& doubles = dynamic_cast<const DoubleColumnStats&>(*extracted.first[0]);
    ASSERT_FALSE(doubles.Min());
    ASSERT_FALSE(doubles.Max());
}

TEST_F(NimbleFileFormatTest, ExtractsStatistics) {
    const auto schema = AllTypesSchema();
    const std::shared_ptr<arrow::Array> written = FromJson(schema, kAllTypesJson);
    const std::string path = Path("stats.nimble");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FormatWriter> writer,
                         WriteFile(path, schema, written, /*batch_size=*/2, "zstd",
                                   {{NIMBLE_WRITE_STRIPE_MAX_ROWS, "2"}}));
    auto* provider = dynamic_cast<WrittenFileStatsProvider*>(writer.get());
    ASSERT_NE(provider, nullptr);
    ASSERT_OK_AND_ASSIGN(ColumnStatsVector written_stats, provider->ExtractWrittenFileStats(pool_));
    // A finished writer takes no more batches or metadata.
    ::ArrowArray ffi_array = {};
    ASSERT_TRUE(arrow::ExportArray(*written, &ffi_array).ok());
    ASSERT_NOK(writer->AddBatch(&ffi_array));
    ASSERT_NOK(writer->AddMetadata({{"key", "value"}}));

    ASSERT_OK_AND_ASSIGN(ExtractResult extracted, ExtractStats(path, schema));
    ASSERT_EQ(5, extracted.second.GetRowCount());
    ASSERT_EQ(written_stats.size(), extracted.first.size());
    for (size_t i = 0; i < written_stats.size(); ++i) {
        ASSERT_EQ(written_stats[i]->ToString(), extracted.first[i]->ToString()) << i;
        // Row 2 is null everywhere; row 4 also has a null list, map and row.
        const int64_t expected_nulls = i >= 15 ? 2 : 1;
        ASSERT_EQ(std::optional<int64_t>(expected_nulls), extracted.first[i]->NullCount()) << i;
    }
    const auto& ints = dynamic_cast<const IntColumnStats&>(*extracted.first[3]);
    ASSERT_EQ(std::optional<int32_t>(-2147483648), ints.Min());
    ASSERT_EQ(std::optional<int32_t>(2147483647), ints.Max());
    const auto& strings = dynamic_cast<const StringColumnStats&>(*extracted.first[7]);
    ASSERT_EQ(std::optional<std::string>(""), strings.Min());
    ASSERT_EQ(std::optional<std::string>("alpha"), strings.Max());
    const auto& bools = dynamic_cast<const BooleanColumnStats&>(*extracted.first[0]);
    ASSERT_EQ(std::optional<bool>(false), bools.Min());
    ASSERT_EQ(std::optional<bool>(true), bools.Max());
    // Decimals are rebuilt from their int64 unscaled values.
    const auto& decimals = dynamic_cast<const DecimalColumnStats&>(*extracted.first[11]);
    ASSERT_EQ(std::optional<Decimal>(Decimal::FromUnscaledLong(-9999999999, 10, 2)),
              decimals.Min());
    ASSERT_EQ(std::optional<Decimal>(Decimal::FromUnscaledLong(9999999999, 10, 2)), decimals.Max());
    // Timestamp bounds come from the microsecond stream: -1500 ns floors to -2 us, and the
    // nanosecond maximum is rounded up to the end of its microsecond.
    const auto& millis = dynamic_cast<const TimestampColumnStats&>(*extracted.first[12]);
    ASSERT_EQ(std::optional<Timestamp>(Timestamp(-1, 0)), millis.Min());
    ASSERT_EQ(std::optional<Timestamp>(Timestamp(253402300799999, 0)), millis.Max());
    const auto& nanos = dynamic_cast<const TimestampColumnStats&>(*extracted.first[13]);
    ASSERT_EQ(std::optional<Timestamp>(Timestamp(-1, 998000)), nanos.Min());
    ASSERT_EQ(std::optional<Timestamp>(Timestamp(1700000000123, 456999)), nanos.Max());
}

TEST_F(NimbleFileFormatTest, ExtractsVectorizedStatistics) {
    // The reference writer records file statistics in the vectorized statistics section by
    // default and chunk statistics only on request. The section holds an entry per node of the
    // engine type of the schema in pre-order, here root, id, s, s.x, ts, name, note, score and
    // ratio: a timestamp is one node though its nanoseconds take a second Nimble schema node.
    // Bound streams index the nodes of their kind: integral id and s.x, string name and note,
    // floating point score and ratio. The writer records no bounds for timestamps, nor for note,
    // whose values exceed its string length limit, nor for score, which holds NaN.
    const auto schema = arrow::schema(
        {arrow::field("id", arrow::int32()),
         arrow::field("s", arrow::struct_({arrow::field("x", arrow::int64())})),
         arrow::field("ts", arrow::timestamp(arrow::TimeUnit::MICRO)),
         arrow::field("name", arrow::utf8()), arrow::field("note", arrow::utf8()),
         arrow::field("score", arrow::float64()), arrow::field("ratio", arrow::float32())});
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<SchemaNode> root, BuildSchemaTree(*schema));
    const StatEntries value_counts = {3, 2, 3, 2, 2, 3, 3, 3, 3};
    const StatEntries null_counts = {0, 1, 0, 1, 1, 0, 0, 0, 0};
    const StatEntries integral_mins = {static_cast<uint64_t>(int64_t{-5}), 10};
    const StatEntries integral_maxs = {7, 20};
    const StatEntries floating_mins = {std::nullopt, DoubleBits(0.5)};
    const StatEntries floating_maxs = {std::nullopt, DoubleBits(2.5)};
    const StringStatEntries string_mins = {"apple", std::nullopt};
    const StringStatEntries string_maxs = {"pear", std::nullopt};
    StatStreams streams;
    auto add_stream = [&](uint8_t type, DataType data_type, const auto& entries) -> Status {
        PAIMON_ASSIGN_OR_RAISE(std::string encoded, EncodeStatEntries(data_type, entries));
        streams.emplace_back(type, std::move(encoded));
        return Status::OK();
    };
    ASSERT_OK(add_stream(stat_streams::kValueCount, DataType::kUint64, value_counts));
    ASSERT_OK(add_stream(stat_streams::kNullCount, DataType::kUint64, null_counts));
    ASSERT_OK(add_stream(stat_streams::kIntegralMin, DataType::kInt64, integral_mins));
    ASSERT_OK(add_stream(stat_streams::kIntegralMax, DataType::kInt64, integral_maxs));
    ASSERT_OK(add_stream(stat_streams::kFloatingPointMin, DataType::kDouble, floating_mins));
    ASSERT_OK(add_stream(stat_streams::kFloatingPointMax, DataType::kDouble, floating_maxs));
    ASSERT_OK(add_stream(stat_streams::kStringMin, DataType::kString, string_mins));
    ASSERT_OK(add_stream(stat_streams::kStringMax, DataType::kString, string_maxs));
    const std::string stats = SerializeVectorizedStats(streams);

    const std::string path = Path("vectorized-stats.nimble");
    ASSERT_OK(WriteVectorizedStatsFile(path, FlattenSchemaTree(*root), 3, stats));
    ASSERT_OK_AND_ASSIGN(ExtractResult extracted, ExtractStats(path, schema));
    ASSERT_EQ(3, extracted.second.GetRowCount());
    ASSERT_EQ(7u, extracted.first.size());
    const std::vector<int64_t> expected_nulls = {1, 0, 1, 0, 0, 0, 0};
    for (size_t i = 0; i < expected_nulls.size(); ++i) {
        ASSERT_EQ(std::optional<int64_t>(expected_nulls[i]), extracted.first[i]->NullCount()) << i;
    }
    const auto& ids = dynamic_cast<const IntColumnStats&>(*extracted.first[0]);
    ASSERT_EQ(std::optional<int32_t>(-5), ids.Min());
    ASSERT_EQ(std::optional<int32_t>(7), ids.Max());
    const auto& timestamps = dynamic_cast<const TimestampColumnStats&>(*extracted.first[2]);
    ASSERT_FALSE(timestamps.Min());
    ASSERT_FALSE(timestamps.Max());
    const auto& names = dynamic_cast<const StringColumnStats&>(*extracted.first[3]);
    ASSERT_EQ(std::optional<std::string>("apple"), names.Min());
    ASSERT_EQ(std::optional<std::string>("pear"), names.Max());
    const auto& notes = dynamic_cast<const StringColumnStats&>(*extracted.first[4]);
    ASSERT_FALSE(notes.Min());
    ASSERT_FALSE(notes.Max());
    const auto& scores = dynamic_cast<const DoubleColumnStats&>(*extracted.first[5]);
    ASSERT_FALSE(scores.Min());
    ASSERT_FALSE(scores.Max());
    const auto& ratios = dynamic_cast<const FloatColumnStats&>(*extracted.first[6]);
    ASSERT_EQ(std::optional<float>(0.5f), ratios.Min());
    ASSERT_EQ(std::optional<float>(2.5f), ratios.Max());

    // Chunk statistics v2, which Paimon always writes, take precedence. These record no stream,
    // so every row of a value column is null, and no row of the ROW s, whose nulls stream is
    // absent.
    const std::string chunked = Path("vectorized-stats-and-chunk-stats.nimble");
    ASSERT_OK(WriteVectorizedStatsFile(chunked, FlattenSchemaTree(*root), 3, stats,
                                       /*chunk_stats=*/true));
    ASSERT_OK_AND_ASSIGN(extracted, ExtractStats(chunked, schema));
    const std::vector<int64_t> chunk_nulls = {3, 0, 3, 3, 3, 3, 3};
    for (size_t i = 0; i < chunk_nulls.size(); ++i) {
        ASSERT_EQ(std::optional<int64_t>(chunk_nulls[i]), extracted.first[i]->NullCount()) << i;
    }
    ASSERT_FALSE(dynamic_cast<const IntColumnStats&>(*extracted.first[0]).Min());

    // A flat map's engine type is a MAP of its key kind and the type of its first value, so its
    // keys take a node, which the Nimble schema lacks: root, id, m, the keys of m, the values of
    // m and v. Flat maps cannot be read, but the statistics of the other columns can.
    auto node = [](Kind kind, uint32_t children, std::optional<std::string> name, uint32_t offset) {
        SchemaNodeInfo info;
        info.kind = kind;
        info.children = children;
        info.name = std::move(name);
        info.offset = offset;
        return info;
    };
    const auto int32_keys = static_cast<Kind>(static_cast<uint8_t>(Kind::kFlatMapFirst) +
                                              static_cast<uint8_t>(Kind::kInt32));
    const std::vector<SchemaNodeInfo> flat_map_nodes = {
        node(Kind::kRow, 3, std::nullopt, 0), node(Kind::kInt32, 0, "id", 1),
        node(int32_keys, 1, "m", 2),          node(Kind::kBool, 0, std::nullopt, 3),
        node(Kind::kInt64, 0, "7", 4),        node(Kind::kString, 0, "v", 5)};
    const StatEntries flat_map_counts = {2, 2, 2, 2, 2, 2};
    const StatEntries no_nulls = {0, 0, 0, 0, 0, 0};
    const StatEntries flat_map_mins = {1, 7, 100};
    const StatEntries flat_map_maxs = {2, 7, 200};
    const StringStatEntries flat_map_string_mins = {"apple"};
    const StringStatEntries flat_map_string_maxs = {"pear"};
    streams.clear();
    ASSERT_OK(add_stream(stat_streams::kValueCount, DataType::kUint64, flat_map_counts));
    ASSERT_OK(add_stream(stat_streams::kNullCount, DataType::kUint64, no_nulls));
    ASSERT_OK(add_stream(stat_streams::kIntegralMin, DataType::kInt64, flat_map_mins));
    ASSERT_OK(add_stream(stat_streams::kIntegralMax, DataType::kInt64, flat_map_maxs));
    ASSERT_OK(add_stream(stat_streams::kStringMin, DataType::kString, flat_map_string_mins));
    ASSERT_OK(add_stream(stat_streams::kStringMax, DataType::kString, flat_map_string_maxs));
    const std::string flat_map = Path("vectorized-stats-flat-map.nimble");
    ASSERT_OK(
        WriteVectorizedStatsFile(flat_map, flat_map_nodes, 2, SerializeVectorizedStats(streams)));
    const auto flat_map_schema =
        arrow::schema({arrow::field("id", arrow::int32()), arrow::field("v", arrow::utf8())});
    ASSERT_OK_AND_ASSIGN(extracted, ExtractStats(flat_map, flat_map_schema));
    ASSERT_EQ(std::optional<int64_t>(0), extracted.first[0]->NullCount());
    const auto& flat_map_ids = dynamic_cast<const IntColumnStats&>(*extracted.first[0]);
    ASSERT_EQ(std::optional<int32_t>(1), flat_map_ids.Min());
    ASSERT_EQ(std::optional<int32_t>(2), flat_map_ids.Max());
    const auto& flat_map_values = dynamic_cast<const StringColumnStats&>(*extracted.first[1]);
    ASSERT_EQ(std::optional<std::string>("apple"), flat_map_values.Min());
    ASSERT_EQ(std::optional<std::string>("pear"), flat_map_values.Max());
}

TEST_F(NimbleFileFormatTest, FallsBackToVectorizedStatisticsWhereChunkStatisticsAreMissing) {
    // The reference writer may record chunk statistics v2 for some stripe groups only. A column
    // they do not cover in every stripe takes the vectorized statistics of the whole file, here
    // recording no null in 4 rows and ids from 5 to 9.
    const auto schema = arrow::schema({arrow::field("id", arrow::int32())});
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<SchemaNode> root, BuildSchemaTree(*schema));
    StatStreams streams;
    auto add_stream = [&](uint8_t type, DataType data_type, const StatEntries& entries) -> Status {
        PAIMON_ASSIGN_OR_RAISE(std::string encoded, EncodeStatEntries(data_type, entries));
        streams.emplace_back(type, std::move(encoded));
        return Status::OK();
    };
    // One entry per node, root and id, and one bound per integral node.
    ASSERT_OK(add_stream(stat_streams::kValueCount, DataType::kUint64, {4, 4}));
    ASSERT_OK(add_stream(stat_streams::kNullCount, DataType::kUint64, {0, 0}));
    ASSERT_OK(add_stream(stat_streams::kIntegralMin, DataType::kInt64, {5}));
    ASSERT_OK(add_stream(stat_streams::kIntegralMax, DataType::kInt64, {9}));
    const std::string stats = SerializeVectorizedStats(streams);

    // Two stripes of 2 rows, each in a stripe group of its own; only the first group has chunk
    // statistics, and with them the file has a chunk statistics v2 section.
    auto write = [&](const std::string& path, bool vectorized) {
        const Encoder encoder{CompressionOptions()};
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<OutputStream> output,
                             file_system_->Create(path, /*overwrite=*/false));
        TabletWriter tablet(output, &encoder);
        tablet.SetWriteChunkStats(true);
        ASSERT_OK(tablet.WriteStripe(2, {}));
        // Private: the test target is built without access control.
        ASSERT_OK(tablet.FlushStripeGroup());
        tablet.SetWriteChunkStats(false);
        ASSERT_OK(tablet.WriteStripe(2, {}));
        ASSERT_OK(tablet.FlushStripeGroup());
        ASSERT_OK(tablet.WriteOptionalSection(std::string(kSchemaSection),
                                              SerializeSchema(FlattenSchemaTree(*root))));
        if (vectorized) {
            ASSERT_OK(tablet.WriteOptionalSection(std::string(kVectorizedStatsSection), stats));
        }
        ASSERT_OK(tablet.Close());
        ASSERT_OK(output->Close());
    };
    const std::string path = Path("partial-chunk-stats.nimble");
    ASSERT_NO_FATAL_FAILURE(write(path, /*vectorized=*/true));
    ASSERT_OK_AND_ASSIGN(ExtractResult extracted, ExtractStats(path, schema));
    ASSERT_EQ(4, extracted.second.GetRowCount());
    const auto& ids = dynamic_cast<const IntColumnStats&>(*extracted.first[0]);
    ASSERT_EQ(std::optional<int64_t>(0), ids.NullCount());
    ASSERT_EQ(std::optional<int32_t>(5), ids.Min());
    ASSERT_EQ(std::optional<int32_t>(9), ids.Max());

    // Without vectorized statistics the column covered by part of the file stays unknown.
    const std::string partial_only = Path("partial-chunk-stats-only.nimble");
    ASSERT_NO_FATAL_FAILURE(write(partial_only, /*vectorized=*/false));
    ASSERT_OK_AND_ASSIGN(extracted, ExtractStats(partial_only, schema));
    const auto& unknown = dynamic_cast<const IntColumnStats&>(*extracted.first[0]);
    ASSERT_FALSE(unknown.NullCount());
    ASSERT_FALSE(unknown.Min());
    ASSERT_FALSE(unknown.Max());
}

TEST_F(NimbleFileFormatTest, DegradesVectorizedStatisticsThatDisagreeWithTheFile) {
    // Files of three rows with columns id and name, so the section holds entries for root, id
    // and name, and one entry in each bound stream.
    const auto schema =
        arrow::schema({arrow::field("id", arrow::int32()), arrow::field("name", arrow::utf8())});
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<SchemaNode> root, BuildSchemaTree(*schema));
    const StatEntries null_counts = {0, 1, 0};
    const StringStatEntries names = {"apple"};
    // Extracts the statistics of a file whose section, of `version`, records `value_counts` and
    // the integral bounds `bounds`, both minimum and maximum.
    auto extract = [&](const std::string& file_name, const StatEntries& value_counts,
                       const StatEntries& bounds, uint16_t version) -> Result<ExtractResult> {
        PAIMON_ASSIGN_OR_RAISE(std::string values,
                               EncodeStatEntries(DataType::kUint64, value_counts));
        PAIMON_ASSIGN_OR_RAISE(std::string nulls,
                               EncodeStatEntries(DataType::kUint64, null_counts));
        PAIMON_ASSIGN_OR_RAISE(std::string integrals, EncodeStatEntries(DataType::kInt64, bounds));
        PAIMON_ASSIGN_OR_RAISE(std::string strings, EncodeStatEntries(DataType::kString, names));
        const StatStreams streams = {
            {stat_streams::kValueCount, values},     {stat_streams::kNullCount, nulls},
            {stat_streams::kIntegralMin, integrals}, {stat_streams::kIntegralMax, integrals},
            {stat_streams::kStringMin, strings},     {stat_streams::kStringMax, strings}};
        const std::string path = Path(file_name);
        PAIMON_RETURN_NOT_OK(WriteVectorizedStatsFile(path, FlattenSchemaTree(*root), 3,
                                                      SerializeVectorizedStats(streams, version)));
        return ExtractStats(path, schema);
    };
    const StatEntries counts = {3, 2, 3};
    const StatEntries bound = {7};

    ASSERT_OK_AND_ASSIGN(ExtractResult extracted, extract("consistent.nimble", counts, bound, 0));
    ASSERT_EQ(std::optional<int64_t>(1), extracted.first[0]->NullCount());
    ASSERT_EQ(std::optional<int32_t>(7),
              dynamic_cast<const IntColumnStats&>(*extracted.first[0]).Min());
    ASSERT_EQ(std::optional<std::string>("apple"),
              dynamic_cast<const StringColumnStats&>(*extracted.first[1]).Min());

    // Integral bounds for two nodes, as when the writer collected another kind of statistics for
    // a column, leave the integral bounds unknown, but not the null counts or other bounds.
    const StatEntries two_bounds = {7, 8};
    ASSERT_OK_AND_ASSIGN(extracted, extract("two-bounds.nimble", counts, two_bounds, 0));
    ASSERT_EQ(std::optional<int64_t>(1), extracted.first[0]->NullCount());
    ASSERT_FALSE(dynamic_cast<const IntColumnStats&>(*extracted.first[0]).Min());
    ASSERT_EQ(std::optional<std::string>("apple"),
              dynamic_cast<const StringColumnStats&>(*extracted.first[1]).Min());

    // Counts disagreeing with the row count leave the null counts unknown, but not the bounds.
    const StatEntries four_rows = {4, 2, 3};
    ASSERT_OK_AND_ASSIGN(extracted, extract("four-rows.nimble", four_rows, bound, 0));
    ASSERT_FALSE(extracted.first[0]->NullCount());
    ASSERT_FALSE(extracted.first[1]->NullCount());
    ASSERT_EQ(std::optional<int32_t>(7),
              dynamic_cast<const IntColumnStats&>(*extracted.first[0]).Min());

    // Counts for two nodes, which mean another engine type than the schema's, or an unknown
    // version leave the section unused, and a file without chunk statistics has none.
    const StatEntries two_nodes = {3, 2};
    ASSERT_OK_AND_ASSIGN(extracted, extract("two-nodes.nimble", two_nodes, bound, 0));
    ASSERT_FALSE(extracted.first[0]->NullCount());
    ASSERT_FALSE(dynamic_cast<const IntColumnStats&>(*extracted.first[0]).Min());
    ASSERT_OK_AND_ASSIGN(extracted, extract("version-1.nimble", counts, bound, 1));
    ASSERT_FALSE(extracted.first[0]->NullCount());
    ASSERT_FALSE(dynamic_cast<const StringColumnStats&>(*extracted.first[1]).Min());
}

TEST_F(NimbleFileFormatTest, KeepsTheNullCountsOfStripesWithoutStreams) {
    // A stripe in which every column is null writes no stream. Its chunk statistics are written
    // all the same, so the null counts read back from the file are those the writer reported, and
    // IS NOT NULL drops the stripe, as it cannot for a file without chunk statistics.
    const auto schema = arrow::schema({arrow::field("v", arrow::int32())});
    const std::shared_ptr<arrow::Array> written = FromJson(schema, "[[null], [null], [null]]");
    const std::string path = Path("all-null.nimble");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FormatWriter> writer,
                         WriteFile(path, schema, written, /*batch_size=*/8));
    auto* provider = dynamic_cast<WrittenFileStatsProvider*>(writer.get());
    ASSERT_NE(provider, nullptr);
    ASSERT_OK_AND_ASSIGN(ColumnStatsVector written_stats, provider->ExtractWrittenFileStats(pool_));
    ASSERT_EQ(1u, written_stats.size());
    ASSERT_EQ(std::optional<int64_t>(3), written_stats[0]->NullCount());

    ASSERT_OK_AND_ASSIGN(ExtractResult extracted, ExtractStats(path, schema));
    ASSERT_EQ(3, extracted.second.GetRowCount());
    ASSERT_EQ(1u, extracted.first.size());
    ASSERT_EQ(written_stats[0]->ToString(), extracted.first[0]->ToString());
    ASSERT_EQ(std::optional<int64_t>(3), extracted.first[0]->NullCount());

    ASSERT_OK_AND_ASSIGN(
        ReadResult result,
        ReadAll(path, schema, 8, PredicateBuilder::IsNotNull(0, "v", FieldType::INT)));
    ASSERT_EQ(0, result.array->length());
    ASSERT_OK_AND_ASSIGN(uint64_t after_filter,
                         result.metrics->GetCounter(NimbleMetrics::READ_STRIPES_AFTER_FILTER));
    ASSERT_EQ(0u, after_filter);
    ASSERT_OK_AND_ASSIGN(
        result, ReadAll(path, schema, 8, PredicateBuilder::IsNull(0, "v", FieldType::INT)));
    ASSERT_TRUE(result.array->Equals(written)) << result.array->ToString();
}

TEST_F(NimbleFileFormatTest, WritesAndReadsEmptyFile) {
    const auto schema = arrow::schema({arrow::field("id", arrow::int64())});
    const std::shared_ptr<arrow::Array> empty = FromJson(schema, "[]");
    const std::string path = Path("empty.nimble");
    ASSERT_OK(WriteFile(path, schema, empty, /*batch_size=*/8).status());
    ASSERT_OK_AND_ASSIGN(ReadResult result, ReadAll(path, schema, 8));
    ASSERT_EQ(0, result.array->length());
    // An empty read still reports zero rows and batches.
    for (const char* counter : {NimbleMetrics::READ_ROWS, NimbleMetrics::READ_STRIPE_ROWS_READ,
                                NimbleMetrics::READ_BATCH_COUNT}) {
        ASSERT_OK_AND_ASSIGN(uint64_t value, result.metrics->GetCounter(counter));
        ASSERT_EQ(0u, value) << counter;
    }
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileBatchReader> reader, OpenReader(path, 8));
    ASSERT_OK_AND_ASSIGN(uint64_t rows, reader->GetNumberOfRows());
    ASSERT_EQ(0u, rows);

    ASSERT_OK_AND_ASSIGN(ExtractResult extracted, ExtractStats(path, schema));
    ASSERT_EQ(0, extracted.second.GetRowCount());
    ASSERT_EQ(1u, extracted.first.size());
    ASSERT_EQ(std::optional<int64_t>(0), extracted.first[0]->NullCount());
    const auto& longs = dynamic_cast<const BigIntColumnStats&>(*extracted.first[0]);
    ASSERT_FALSE(longs.Min());
    ASSERT_FALSE(longs.Max());
}

TEST_F(NimbleFileFormatTest, BuffersStripesInTheWriterMemoryPool) {
    // A wide table written into one stripe that stays open until Finish(), as the stripe size and
    // row limit exceed what is written, so the writer holds every value at once.
    constexpr int32_t kColumns = 64;
    constexpr int64_t kRows = 4096;
    arrow::FieldVector fields;
    arrow::ArrayVector columns;
    for (int32_t column = 0; column < kColumns; ++column) {
        fields.push_back(arrow::field("c" + std::to_string(column), arrow::int64()));
        arrow::Int64Builder builder;
        for (int64_t row = 0; row < kRows; ++row) {
            ASSERT_TRUE(builder.Append(row * kColumns + column).ok());
        }
        std::shared_ptr<arrow::Array> values;
        ASSERT_TRUE(builder.Finish(&values).ok());
        columns.push_back(std::move(values));
    }
    const auto schema = arrow::schema(fields);
    const std::shared_ptr<arrow::Array> rows =
        arrow::StructArray::Make(columns, fields).ValueOrDie();

    std::shared_ptr<MemoryPool> writer_pool = GetMemoryPool();
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<FileFormat> format,
                         Format({{NIMBLE_WRITE_STRIPE_SIZE, "1 gb"},
                                 {NIMBLE_WRITE_STRIPE_MAX_ROWS, std::to_string(kRows * 2)}}));
    ::ArrowSchema ffi_schema = {};
    ASSERT_TRUE(arrow::ExportSchema(*schema, &ffi_schema).ok());
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<WriterBuilder> builder,
                         format->CreateWriterBuilder(&ffi_schema, 1024));
    builder->WithMemoryPool(writer_pool);
    const std::string path = Path("pooled.nimble");
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<OutputStream> output,
                         file_system_->Create(path, /*overwrite=*/false));
    const uint64_t raw_bytes = kColumns * kRows * sizeof(int64_t);
    {
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<FormatWriter> writer, builder->Build(output, "zstd"));
        ::ArrowArray ffi_array = {};
        ASSERT_TRUE(arrow::ExportArray(*rows, &ffi_array).ok());
        ASSERT_OK(writer->AddBatch(&ffi_array));
        // The values of the open stripe are counted in the caller's pool.
        ASSERT_GE(writer_pool->CurrentUsage(), raw_bytes);
        ASSERT_OK(writer->Finish());
        ASSERT_OK(output->Close());
    }
    ASSERT_GE(writer_pool->MaxMemoryUsage(), raw_bytes);
    // The writer returns every buffer to the pool, with the sizes it took.
    ASSERT_EQ(0u, writer_pool->CurrentUsage());
    ASSERT_OK_AND_ASSIGN(ReadResult result, ReadAll(path, schema, 1024));
    ASSERT_TRUE(result.array->Equals(rows));
}

TEST_F(NimbleFileFormatTest, FailsWithOutOfMemoryWhenThePoolRejectsAnAllocation) {
    // 2 MiB of strings in one batch, buffered in a pool that allows 1 MiB: the string buffer of
    // the open stripe outgrows the pool before the stripe is written.
    constexpr int64_t kRows = 64;
    constexpr uint64_t kBudget = 1024 * 1024;
    const auto schema =
        arrow::schema({arrow::field("id", arrow::int64()), arrow::field("s", arrow::utf8())});
    arrow::Int64Builder ids;
    arrow::StringBuilder strings;
    for (int64_t row = 0; row < kRows; ++row) {
        ASSERT_TRUE(ids.Append(row).ok());
        ASSERT_TRUE(strings.Append(std::string(32 * 1024, static_cast<char>('a' + row % 26))).ok());
    }
    std::shared_ptr<arrow::Array> id_values;
    std::shared_ptr<arrow::Array> string_values;
    ASSERT_TRUE(ids.Finish(&id_values).ok());
    ASSERT_TRUE(strings.Finish(&string_values).ok());
    const std::shared_ptr<arrow::Array> rows =
        arrow::StructArray::Make({id_values, string_values}, schema->fields()).ValueOrDie();

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<FileFormat> format,
                         Format({{NIMBLE_WRITE_STRIPE_SIZE, "1 gb"}}));
    for (auto mode : {RejectingMemoryPool::FailureMode::kThrowBadAlloc,
                      RejectingMemoryPool::FailureMode::kReturnNull}) {
        const bool throws = mode == RejectingMemoryPool::FailureMode::kThrowBadAlloc;
        SCOPED_TRACE(throws ? "pool throws std::bad_alloc" : "pool returns nullptr");
        auto pool = std::make_shared<RejectingMemoryPool>(kBudget, mode);
        ::ArrowSchema ffi_schema = {};
        ASSERT_TRUE(arrow::ExportSchema(*schema, &ffi_schema).ok());
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<WriterBuilder> builder,
                             format->CreateWriterBuilder(&ffi_schema, kRows));
        builder->WithMemoryPool(pool);
        const std::string name = throws ? "rejected-throw.nimble" : "rejected-null.nimble";
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<OutputStream> output,
                             file_system_->Create(Path(name), /*overwrite=*/false));
        {
            ASSERT_OK_AND_ASSIGN(std::unique_ptr<FormatWriter> writer,
                                 builder->Build(output, "zstd"));
            ::ArrowArray ffi_array = {};
            ASSERT_TRUE(arrow::ExportArray(*rows, &ffi_array).ok());
            const Status status = writer->AddBatch(&ffi_array);
            ASSERT_TRUE(status.IsOutOfMemory()) << status.ToString();
            ASSERT_NOK_WITH_MSG(status, name);

            // The columns buffered different numbers of rows, so the writer refuses further
            // batches and Finish() rather than writing a file whose columns disagree.
            ::ArrowArray next = {};
            ASSERT_TRUE(arrow::ExportArray(*rows->Slice(0, 1), &next).ok());
            ASSERT_NOK_WITH_MSG(writer->AddBatch(&next), "failed Nimble writer");
            ASSERT_NOK_WITH_MSG(writer->Finish(), "failed Nimble writer");
        }
        // The failed writer still returns every buffer to the pool.
        ASSERT_EQ(0u, pool->CurrentUsage());
        ASSERT_OK(output->Close());
    }
}

TEST_F(NimbleFileFormatTest, RejectsDuplicateFieldNames) {
    // The reader matches fields by name at every level, so a schema repeating a name within a row
    // is rejected when the writer builder is created, before a file the reader would refuse to
    // open is written.
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<FileFormat> format, Format());
    const auto duplicate_row =
        arrow::struct_({arrow::field("x", arrow::int32()), arrow::field("x", arrow::utf8())});
    const std::vector<std::pair<std::string, std::shared_ptr<arrow::Schema>>> invalid_schemas = {
        {"top level",
         arrow::schema({arrow::field("a", arrow::int32()), arrow::field("a", arrow::int64())})},
        {"nested row", arrow::schema({arrow::field("p", duplicate_row)})},
        {"row in a list", arrow::schema({arrow::field("l", arrow::list(duplicate_row))})},
        {"row in a map",
         arrow::schema({arrow::field("m", arrow::map(arrow::utf8(), duplicate_row))})},
    };
    for (const auto& [name, schema] : invalid_schemas) {
        SCOPED_TRACE(name);
        ::ArrowSchema ffi_schema = {};
        ASSERT_TRUE(arrow::ExportSchema(*schema, &ffi_schema).ok());
        ASSERT_NOK_WITH_MSG(format->CreateWriterBuilder(&ffi_schema, 8), "duplicate field");
        ASSERT_NOK_WITH_MSG(BuildSchemaTree(*schema).status(), "duplicate field");
    }

    // A name may repeat in different rows, such as a field and a field of a struct beside it.
    const auto schema =
        arrow::schema({arrow::field("x", arrow::int32()),
                       arrow::field("p", arrow::struct_({arrow::field("x", arrow::int32())}))});
    const std::shared_ptr<arrow::Array> written = FromJson(schema, R"([[1, [2]], [3, [4]]])");
    const std::string path = Path("same-names-in-different-rows.nimble");
    ASSERT_OK(WriteFile(path, schema, written, /*batch_size=*/8).status());
    ASSERT_OK_AND_ASSIGN(ReadResult result, ReadAll(path, schema, 8));
    ASSERT_TRUE(result.array->Equals(written)) << result.array->ToString();
}

TEST_F(NimbleFileFormatTest, RejectsInvalidInputs) {
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<FileFormat> format, Format());
    const auto schema = arrow::schema({arrow::field("d", arrow::decimal128(38, 4))});
    ::ArrowSchema ffi_schema = {};
    ASSERT_TRUE(arrow::ExportSchema(*schema, &ffi_schema).ok());
    ASSERT_NOK_WITH_MSG(format->CreateWriterBuilder(&ffi_schema, 8), "DECIMAL");

    // Invalid compressions and writer options are rejected when the writer is built.
    const auto int_schema = arrow::schema({arrow::field("id", arrow::int64())});
    const std::shared_ptr<arrow::Array> ints = FromJson(int_schema, "[[1],[2],[3]]");
    ASSERT_NOK_WITH_MSG(WriteFile(Path("snappy.nimble"), int_schema, ints, 8, "snappy").status(),
                        "snappy");
    const std::vector<std::pair<std::string, std::string>> invalid_options = {
        {NIMBLE_WRITE_COMPRESSION_ACCEPT_RATIO, "0"},
        {NIMBLE_WRITE_COMPRESSION_ACCEPT_RATIO, "1.5"},
        {NIMBLE_WRITE_STRIPE_SIZE, "0 b"},
        {NIMBLE_WRITE_STRIPE_MAX_ROWS, "0"},
    };
    for (size_t i = 0; i < invalid_options.size(); ++i) {
        const auto& [key, value] = invalid_options[i];
        SCOPED_TRACE(key + "=" + value);
        ASSERT_NOK(WriteFile(Path("option-" + std::to_string(i) + ".nimble"), int_schema, ints, 8,
                             "zstd", {{key, value}})
                       .status());
    }

    // Batches are rows, so a batch must not mark rows null at its top level.
    const auto& int_rows = checked_cast<const arrow::StructArray&>(*ints);
    std::shared_ptr<arrow::Array> null_rows =
        arrow::StructArray::Make({int_rows.field(0)}, int_schema->fields(),
                                 arrow::AllocateEmptyBitmap(3).ValueOrDie(), /*null_count=*/3)
            .ValueOrDie();
    ASSERT_NOK_WITH_MSG(WriteFile(Path("null-rows.nimble"), int_schema, null_rows, 8).status(),
                        "null rows");

    // Read fields must exist in the file and be unique.
    const std::string good = Path("good.nimble");
    ASSERT_OK(WriteFile(good, int_schema, ints, 8).status());
    ASSERT_NOK_WITH_MSG(
        ReadAll(good, arrow::schema({arrow::field("missing", arrow::int64())}), 8).status(),
        "missing");
    ASSERT_NOK(
        ReadAll(good, arrow::schema({int_schema->field(0), int_schema->field(0)}), 8).status());

    // A file without a Nimble postscript is rejected when opened, naming the file and the
    // metadata section that failed, also when its statistics are extracted.
    const std::string path = Path("not-nimble.nimble");
    ASSERT_OK(WriteFileBytes(path, std::string(64, 'x')));
    ASSERT_NOK_WITH_MSG(OpenReader(path, 8).status(), "not-nimble.nimble");
    ASSERT_NOK_WITH_MSG(OpenReader(path, 8).status(), "section 'postscript'");
    ASSERT_NOK_WITH_MSG(ExtractStats(path, int_schema).status(), "not-nimble.nimble");

    // A truncated file fails cleanly.
    ASSERT_OK_AND_ASSIGN(std::string bytes, ReadFileBytes(good));
    const std::string truncated = Path("truncated.nimble");
    // Drop the last byte, which loses the magic number.
    ASSERT_OK(WriteFileBytes(truncated, bytes.substr(0, bytes.size() - 1)));
    ASSERT_NOK(ReadAll(truncated, int_schema, 8).status());

    // A corrupt stream fails when its stripe is decoded, naming the stripe and the file. The first
    // stripe starts the file, so its first bytes are the length of a chunk, which now exceeds the
    // stream.
    const std::string corrupt = Path("corrupt.nimble");
    ASSERT_OK(WriteFileBytes(corrupt, std::string(4, '\xff') + bytes.substr(4)));
    ASSERT_NOK_WITH_MSG(ReadAll(corrupt, int_schema, 8).status(), "Nimble stripe 0 of ");
    ASSERT_NOK_WITH_MSG(ReadAll(corrupt, int_schema, 8).status(), "corrupt.nimble");
}

}  // namespace paimon::nimble::test
