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

// Smoke test for the assumptions nimble_format_benchmark.cpp is built on.
//
// The benchmark itself is only compiled under PAIMON_BUILD_BENCHMARKS, which CI does not set, so no
// benchmark runs there. Every assumption it makes about the format layer - that a codec name is
// accepted, that a decimal or nested column survives a round trip, that each data shape steers the
// encoder the way the shape sweep claims, that the stripe options cut the stripes the benchmark
// reports, that a predicate and a selection bitmap return the rows the benchmark asserts on, that
// the reader metrics it reports exist - is checked here instead, at a row count small enough to
// stay a test. A regression in any of them would otherwise surface as a benchmark that quietly
// measures the wrong thing.

#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "arrow/api.h"
#include "arrow/array/concatenate.h"
#include "arrow/c/abi.h"
#include "arrow/c/bridge.h"
#include "gtest/gtest.h"
#include "paimon/common/utils/arrow/mem_utils.h"
#include "paimon/common/utils/arrow/status_utils.h"
#include "paimon/common/utils/checked_cast.h"
#include "paimon/common/utils/path_util.h"
#include "paimon/defs.h"
#include "paimon/format/format_writer.h"
#include "paimon/format/nimble/nimble_file_batch_reader.h"
#include "paimon/format/nimble/nimble_format_defs.h"
#include "paimon/format/nimble/nimble_writer_builder.h"
#include "paimon/fs/file_system.h"
#include "paimon/memory/memory_pool.h"
#include "paimon/metrics.h"
#include "paimon/predicate/literal.h"
#include "paimon/predicate/predicate.h"
#include "paimon/predicate/predicate_builder.h"
#include "paimon/reader/batch_reader.h"
#include "paimon/result.h"
#include "paimon/status.h"
#include "paimon/testing/utils/testharness.h"
#include "paimon/utils/roaring_bitmap32.h"

namespace paimon::nimble {
namespace {

// Small enough to stay a test, large enough to span several batches and stripes.
constexpr int64_t kRows = 2'000;
constexpr int32_t kBatchSize = 256;
constexpr int64_t kStripeRows = 500;

class NimbleFormatBenchmarkTest : public ::testing::Test {
 protected:
    void SetUp() override {
        dir_ = test::UniqueTestDirectory::Create();
        ASSERT_TRUE(dir_);
        fs_ = dir_->GetFileSystem();
        pool_ = GetArrowPool(GetDefaultPool());
    }

    std::string PathOf(const std::string& name) const {
        return PathUtil::JoinPath(dir_->Str(), name);
    }

    // Writes the same struct array `batch_count` times through the builder the benchmark uses,
    // cutting a stripe every kStripeRows rows unless the caller sets its own stripe options.
    Status Write(const std::string& path, const std::shared_ptr<arrow::Schema>& schema,
                 const std::shared_ptr<arrow::Array>& batch, const std::string& compression,
                 const std::map<std::string, std::string>& extra_options = {},
                 int32_t batch_count = 1) {
        std::map<std::string, std::string> options = extra_options;
        if (options.count(NIMBLE_WRITE_STRIPE_SIZE) == 0) {
            // emplace, not assignment: a caller that set its own row limit is testing that.
            options.emplace(NIMBLE_WRITE_STRIPE_MAX_ROWS, std::to_string(kStripeRows));
        }
        NimbleWriterBuilder writer_builder(schema, options);
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<OutputStream> out,
                               fs_->Create(path, /*overwrite=*/true));
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<FormatWriter> writer,
                               writer_builder.Build(out, compression));
        for (int32_t i = 0; i < batch_count; ++i) {
            ArrowArray c_array;
            PAIMON_RETURN_NOT_OK_FROM_ARROW(arrow::ExportArray(*batch, &c_array));
            PAIMON_RETURN_NOT_OK(writer->AddBatch(&c_array));
        }
        PAIMON_RETURN_NOT_OK(writer->Finish());
        return out->Close();
    }

    Result<int64_t> FileBytes(const std::string& path) const {
        PAIMON_ASSIGN_OR_RAISE(FileStatus file_status, fs_->GetFileStatus(path));
        return file_status.GetLen();
    }

    // The expected value of a multi-batch write: the same array once per batch.
    static Result<std::shared_ptr<arrow::Array>> Repeat(const std::shared_ptr<arrow::Array>& array,
                                                        int32_t times) {
        PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(
            std::shared_ptr<arrow::Array> concatenated,
            arrow::Concatenate(std::vector<std::shared_ptr<arrow::Array>>(times, array)));
        return concatenated;
    }

    struct ReadResult {
        int64_t rows = 0;
        uint64_t stripes_total = 0;
        uint64_t stripes_after_filter = 0;
        uint64_t batches = 0;
        uint64_t read_rows = 0;
        uint64_t stripe_rows_read = 0;
        uint64_t storage_bytes = 0;
        // Every batch, imported and concatenated. Row counts alone would let a decoding bug
        // through, so the tests compare this against what was written.
        std::shared_ptr<arrow::Array> data;
    };

    // Reads the file back the way the benchmark does, reporting what the benchmark reports on.
    Result<ReadResult> Read(const std::string& path,
                            const std::shared_ptr<arrow::Schema>& read_schema,
                            const std::shared_ptr<Predicate>& predicate = nullptr,
                            const std::optional<RoaringBitmap32>& selection = std::nullopt) {
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<InputStream> input, fs_->Open(path));
        PAIMON_ASSIGN_OR_RAISE(
            std::unique_ptr<NimbleFileBatchReader> reader,
            NimbleFileBatchReader::Create(input, kBatchSize, GetDefaultPool(), pool_));
        ArrowSchema c_schema;
        PAIMON_RETURN_NOT_OK_FROM_ARROW(arrow::ExportSchema(*read_schema, &c_schema));
        PAIMON_RETURN_NOT_OK(reader->SetReadSchema(&c_schema, predicate, selection));

        ReadResult result;
        std::vector<std::shared_ptr<arrow::Array>> chunks;
        while (true) {
            PAIMON_ASSIGN_OR_RAISE(BatchReader::ReadBatch batch, reader->NextBatch());
            if (BatchReader::IsEofBatch(batch)) {
                break;
            }
            // ImportArray takes ownership of both C structs, so nothing is released by hand here.
            PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(
                std::shared_ptr<arrow::Array> chunk,
                arrow::ImportArray(batch.first.get(), batch.second.get()));
            result.rows += chunk->length();
            chunks.push_back(std::move(chunk));
        }
        if (!chunks.empty()) {
            PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(result.data, arrow::Concatenate(chunks));
        }

        std::shared_ptr<Metrics> metrics = reader->GetReaderMetrics();
        PAIMON_ASSIGN_OR_RAISE(result.stripes_total,
                               metrics->GetCounter(NimbleMetrics::READ_STRIPES_TOTAL));
        PAIMON_ASSIGN_OR_RAISE(result.stripes_after_filter,
                               metrics->GetCounter(NimbleMetrics::READ_STRIPES_AFTER_FILTER));
        PAIMON_ASSIGN_OR_RAISE(result.storage_bytes,
                               metrics->GetCounter(NimbleMetrics::READ_STORAGE_BYTES));
        PAIMON_ASSIGN_OR_RAISE(result.batches,
                               metrics->GetCounter(NimbleMetrics::READ_BATCH_COUNT));
        PAIMON_ASSIGN_OR_RAISE(result.read_rows, metrics->GetCounter(NimbleMetrics::READ_ROWS));
        PAIMON_ASSIGN_OR_RAISE(result.stripe_rows_read,
                               metrics->GetCounter(NimbleMetrics::READ_STRIPE_ROWS_READ));
        reader->Close();
        return result;
    }

    static Result<std::shared_ptr<arrow::Array>> Wrap(
        const std::shared_ptr<arrow::Schema>& schema,
        const std::vector<std::shared_ptr<arrow::Array>>& columns) {
        PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(std::shared_ptr<arrow::StructArray> array,
                                          arrow::StructArray::Make(columns, schema->fields()));
        return checked_pointer_cast<arrow::Array>(array);
    }

    // An ordered `id` column over kRows, the shape the filtered and skip-heavy cases read.
    static Result<std::shared_ptr<arrow::Array>> MakeIds() {
        arrow::Int64Builder builder;
        PAIMON_RETURN_NOT_OK_FROM_ARROW(builder.Reserve(kRows));
        for (int64_t i = 0; i < kRows; ++i) {
            builder.UnsafeAppend(i);
        }
        std::shared_ptr<arrow::Array> ids;
        PAIMON_RETURN_NOT_OK_FROM_ARROW(builder.Finish(&ids));
        return ids;
    }

    std::unique_ptr<test::UniqueTestDirectory> dir_;
    std::shared_ptr<FileSystem> fs_;
    std::shared_ptr<arrow::MemoryPool> pool_;
};

// Every codec name the benchmark registers has to be one Nimble accepts, and the Parquet names it
// deliberately does not register have to stay rejected; if Nimble ever starts accepting one, the
// codec sweep is missing a point.
TEST_F(NimbleFormatBenchmarkTest, RegisteredCodecsWrite) {
    std::shared_ptr<arrow::Schema> schema = arrow::schema({arrow::field("id", arrow::int64())});
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::Array> ids, MakeIds());
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::Array> batch, Wrap(schema, {ids}));

    for (const std::string codec : {"none", "lz4", "zstd"}) {
        const std::string path = PathOf("codec_" + codec + ".nimble");
        ASSERT_OK(Write(path, schema, batch, codec)) << "codec " << codec;
        ASSERT_OK_AND_ASSIGN(ReadResult result, Read(path, schema));
        EXPECT_EQ(kRows, result.rows) << "codec " << codec;
        ASSERT_TRUE(result.data);
        EXPECT_TRUE(result.data->Equals(*batch)) << "codec " << codec;
    }

    for (const std::string codec : {"snappy", "gzip", "brotli", "lz4_raw"}) {
        EXPECT_FALSE(Write(PathOf("codec_" + codec + ".nimble"), schema, batch, codec).ok())
            << "codec " << codec;
    }
}

// The benchmark sweeps DECIMAL precision 9 and 18 on both sides, so both have to survive a round
// trip with their type intact; precision 38 is left out because the writer rejects it, and if that
// ever changes the sweep is missing its widest point.
TEST_F(NimbleFormatBenchmarkTest, DecimalPrecisionRoundTrip) {
    for (int32_t precision : {9, 18}) {
        std::shared_ptr<arrow::DataType> type = arrow::decimal128(precision, 4);
        std::shared_ptr<arrow::Schema> schema = arrow::schema({arrow::field("amount", type)});
        arrow::Decimal128Builder builder(type);
        ASSERT_TRUE(builder.Reserve(kRows).ok());
        for (int64_t i = 0; i < kRows; ++i) {
            ASSERT_TRUE(builder.Append(arrow::Decimal128(i)).ok());
        }
        std::shared_ptr<arrow::Array> amounts;
        ASSERT_TRUE(builder.Finish(&amounts).ok());
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::Array> batch, Wrap(schema, {amounts}));

        const std::string path = PathOf("decimal_" + std::to_string(precision) + ".nimble");
        ASSERT_OK(Write(path, schema, batch, "zstd")) << "precision " << precision;
        ASSERT_OK_AND_ASSIGN(ReadResult result, Read(path, schema));
        EXPECT_EQ(kRows, result.rows) << "precision " << precision;
        ASSERT_TRUE(result.data);
        EXPECT_TRUE(result.data->type()->field(0)->type()->Equals(*type))
            << "precision " << precision;
        EXPECT_TRUE(result.data->Equals(*batch)) << "precision " << precision;
    }

    std::shared_ptr<arrow::Schema> wide =
        arrow::schema({arrow::field("amount", arrow::decimal128(38, 4))});
    NimbleWriterBuilder writer_builder(wide, /*options=*/{});
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<OutputStream> out,
                         fs_->Create(PathOf("decimal_38.nimble"), /*overwrite=*/true));
    EXPECT_FALSE(writer_builder.Build(out, "zstd").ok());
    ASSERT_OK(out->Close());
}

// The nested fixture the benchmark reads is only meaningful if STRUCT, LIST and MAP survive the
// round trip, as a whole and one column at a time.
TEST_F(NimbleFormatBenchmarkTest, NestedRoundTrip) {
    constexpr int32_t kEntries = 4;
    arrow::Int64Builder a_builder;
    arrow::StringBuilder b_builder;
    arrow::ListBuilder list_builder(arrow::default_memory_pool(),
                                    std::make_shared<arrow::Int64Builder>(),
                                    arrow::list(arrow::int64()));
    auto* list_values = checked_cast<arrow::Int64Builder*>(list_builder.value_builder());
    arrow::MapBuilder map_builder(
        arrow::default_memory_pool(), std::make_shared<arrow::StringBuilder>(),
        std::make_shared<arrow::Int64Builder>(), arrow::map(arrow::utf8(), arrow::int64()));
    auto* key_builder = checked_cast<arrow::StringBuilder*>(map_builder.key_builder());
    auto* item_builder = checked_cast<arrow::Int64Builder*>(map_builder.item_builder());
    for (int64_t i = 0; i < kRows; ++i) {
        ASSERT_TRUE(a_builder.Append(i).ok());
        ASSERT_TRUE(b_builder.Append("value_" + std::to_string(i % 16)).ok());
        ASSERT_TRUE(list_builder.Append().ok());
        ASSERT_TRUE(map_builder.Append().ok());
        for (int32_t j = 0; j < kEntries; ++j) {
            ASSERT_TRUE(list_values->Append(i + j).ok());
            ASSERT_TRUE(key_builder->Append("key_" + std::to_string(j)).ok());
            ASSERT_TRUE(item_builder->Append(i + j).ok());
        }
    }
    std::shared_ptr<arrow::Array> a;
    std::shared_ptr<arrow::Array> b;
    std::shared_ptr<arrow::Array> tags;
    std::shared_ptr<arrow::Array> attrs;
    ASSERT_TRUE(a_builder.Finish(&a).ok());
    ASSERT_TRUE(b_builder.Finish(&b).ok());
    ASSERT_TRUE(list_builder.Finish(&tags).ok());
    ASSERT_TRUE(map_builder.Finish(&attrs).ok());
    std::shared_ptr<arrow::DataType> info_type =
        arrow::struct_({arrow::field("a", arrow::int64()), arrow::field("b", arrow::utf8())});
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::Array> info,
                         Wrap(arrow::schema(info_type->fields()), {a, b}));

    std::shared_ptr<arrow::Schema> schema = arrow::schema(
        {arrow::field("info", info_type), arrow::field("tags", arrow::list(arrow::int64())),
         arrow::field("attrs", arrow::map(arrow::utf8(), arrow::int64()))});
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::Array> batch, Wrap(schema, {info, tags, attrs}));
    const std::string path = PathOf("nested.nimble");
    ASSERT_OK(Write(path, schema, batch, "zstd"));

    ASSERT_OK_AND_ASSIGN(ReadResult result, Read(path, schema));
    EXPECT_EQ(kRows, result.rows);
    ASSERT_TRUE(result.data);
    EXPECT_TRUE(result.data->Equals(*batch));

    // Each nested column also has to be readable on its own, which is what the projected nested
    // cases do.
    const auto& written = checked_cast<const arrow::StructArray&>(*batch);
    for (const std::string column : {"info", "tags", "attrs"}) {
        std::shared_ptr<arrow::Schema> projected = arrow::schema({schema->GetFieldByName(column)});
        ASSERT_OK_AND_ASSIGN(ReadResult projected_result, Read(path, projected));
        EXPECT_EQ(kRows, projected_result.rows) << "column " << column;
        ASSERT_TRUE(projected_result.data) << "column " << column;
        EXPECT_TRUE(checked_cast<const arrow::StructArray&>(*projected_result.data)
                        .field(0)
                        ->Equals(*written.GetFieldByName(column)))
            << "column " << column;
    }
}

// The read cases assert on row counts and report the reader metrics, so both have to mean what
// the benchmark assumes: the metrics agree with what was returned, a predicate keeps at least the
// matching rows and no more than the stripes that could hold them, and a selection bitmap keeps
// exactly the rows it selected, reading only the stripes that hold one.
TEST_F(NimbleFormatBenchmarkTest, FilteredAndBitmapRowCounts) {
    std::shared_ptr<arrow::Schema> schema = arrow::schema({arrow::field("id", arrow::int64())});
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::Array> ids, MakeIds());
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::Array> batch, Wrap(schema, {ids}));
    const std::string path = PathOf("filtered.nimble");
    ASSERT_OK(Write(path, schema, batch, "zstd"));

    ASSERT_OK_AND_ASSIGN(int64_t file_bytes, FileBytes(path));

    // The read cases report the reader's row, batch and storage counters rather than their own
    // counts, so those counters have to exist and agree with what was returned.
    ASSERT_OK_AND_ASSIGN(ReadResult full, Read(path, schema));
    EXPECT_EQ(kRows, full.rows);
    EXPECT_EQ(static_cast<uint64_t>(kRows / kStripeRows), full.stripes_total);
    EXPECT_EQ(full.stripes_total, full.stripes_after_filter);
    EXPECT_EQ(static_cast<uint64_t>(kRows), full.read_rows);
    EXPECT_EQ(static_cast<uint64_t>(kRows), full.stripe_rows_read);
    // Batches never span stripes, so each stripe ends in its own short batch.
    EXPECT_EQ(
        static_cast<uint64_t>((kStripeRows + kBatchSize - 1) / kBatchSize * (kRows / kStripeRows)),
        full.batches);
    EXPECT_GT(full.storage_bytes, 0u);
    EXPECT_LE(full.storage_bytes, static_cast<uint64_t>(file_bytes));

    // `id` is ordered, so chunk statistics alone must discard every stripe past the threshold.
    // This is the bound BM_NimbleRead_Filtered asserts on.
    constexpr int64_t kThreshold = 300;
    std::shared_ptr<Predicate> predicate = PredicateBuilder::LessThan(
        /*field_index=*/0, /*field_name=*/"id", FieldType::BIGINT, Literal(kThreshold));
    ASSERT_OK_AND_ASSIGN(ReadResult filtered, Read(path, schema, predicate));
    EXPECT_GE(filtered.rows, kThreshold);
    EXPECT_LE(filtered.rows, kStripeRows);
    EXPECT_EQ(1u, filtered.stripes_after_filter);

    // Selection is precise, which is why BM_NimbleRead_SkipHeavy expects exactly the selected
    // rows. Every stripe holds a selected row at this stride.
    RoaringBitmap32 bitmap;
    int64_t selected = 0;
    for (int64_t row = 0; row < kRows; row += 64) {
        bitmap.Add(static_cast<int32_t>(row));
        ++selected;
    }
    ASSERT_OK_AND_ASSIGN(ReadResult skipped, Read(path, schema, /*predicate=*/nullptr, bitmap));
    EXPECT_EQ(selected, skipped.rows);
    EXPECT_EQ(full.stripes_total, skipped.stripes_after_filter);

    // The largest skip-heavy stride selects rows in the first and third stripes only, so the
    // stripes in between are never read.
    RoaringBitmap32 sparse;
    sparse.Add(0);
    sparse.Add(static_cast<int32_t>(kStripeRows * 2));
    ASSERT_OK_AND_ASSIGN(ReadResult sparse_result,
                         Read(path, schema, /*predicate=*/nullptr, sparse));
    EXPECT_EQ(2, sparse_result.rows);
    EXPECT_EQ(2u, sparse_result.stripes_after_filter);
    // Both stripes are read whole for their one selected row each, which the stripe_rows_read
    // counter of the read cases reports apart from rows_read.
    EXPECT_EQ(static_cast<uint64_t>(kStripeRows * 2), sparse_result.stripe_rows_read);
    ASSERT_TRUE(sparse_result.data);
    arrow::Int64Builder expected_builder;
    ASSERT_TRUE(expected_builder.AppendValues({0, kStripeRows * 2}).ok());
    std::shared_ptr<arrow::Array> expected_column;
    ASSERT_TRUE(expected_builder.Finish(&expected_column).ok());
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::Array> expected_ids,
                         Wrap(schema, {expected_column}));
    EXPECT_TRUE(sparse_result.data->Equals(*expected_ids));
}

// The shape sweep claims each data shape steers the encoder to a different encoding. The encoding
// is not observable from outside the reader, but its size is: a shape that won Constant, RLE,
// Dictionary, MainlyConstant or Varint has to come out far smaller than the full-width values that
// only Trivial can hold. If the encoder stopped picking them, the sweep would measure one encoding
// seven times.
TEST_F(NimbleFormatBenchmarkTest, Int64ShapesSteerTheEncoder) {
    // Mirrors MixRow and ShapedValue in the benchmark, which this target does not compile in: the
    // premise is what is pinned, not the factories.
    auto mix = [](int64_t row) {
        uint64_t z = static_cast<uint64_t>(row) + 0x9E3779B97F4A7C15ULL;
        z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9ULL;
        z = (z ^ (z >> 27)) * 0x94D049BB133111EBULL;
        return static_cast<int64_t>(z ^ (z >> 31));
    };
    struct Shape {
        const char* name;
        std::function<int64_t(int64_t)> value;
    };
    const std::vector<Shape> shapes = {
        {"constant", [](int64_t) { return int64_t{42}; }},
        {"runs", [](int64_t row) { return (row / 1'000) * 1'000'003; }},
        {"dictionary", [](int64_t row) { return (row % 16) * 1'000'000'007LL; }},
        {"mainly_constant", [mix](int64_t row) { return row % 100 == 0 ? mix(row) : 0; }},
        {"skewed",
         [](int64_t row) { return row % 100 == 0 ? (int64_t{1} << 60) + row : row % 100; }},
        {"sequential", [](int64_t row) { return row; }},
        {"random", mix},
    };
    // One stripe of the benchmark's 25'000 rows, so the runs shape has runs to exploit.
    constexpr int64_t kShapeRows = 25'000;
    std::shared_ptr<arrow::Schema> schema = arrow::schema({arrow::field("value", arrow::int64())});
    std::map<std::string, int64_t> sizes;
    for (const Shape& shape : shapes) {
        arrow::Int64Builder builder;
        ASSERT_TRUE(builder.Reserve(kShapeRows).ok());
        for (int64_t i = 0; i < kShapeRows; ++i) {
            builder.UnsafeAppend(shape.value(i));
        }
        std::shared_ptr<arrow::Array> column;
        ASSERT_TRUE(builder.Finish(&column).ok());
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::Array> batch, Wrap(schema, {column}));
        const std::string path = PathOf(std::string("shape_") + shape.name + ".nimble");
        // Uncompressed, so the size reflects the encoding rather than what zstd recovered.
        ASSERT_OK(Write(path, schema, batch, "none",
                        {{NIMBLE_WRITE_STRIPE_MAX_ROWS, std::to_string(kShapeRows)}}))
            << shape.name;
        ASSERT_OK_AND_ASSIGN(ReadResult result, Read(path, schema));
        ASSERT_TRUE(result.data) << shape.name;
        EXPECT_TRUE(result.data->Equals(*batch)) << shape.name;
        ASSERT_OK_AND_ASSIGN(sizes[shape.name], FileBytes(path));
    }

    // Trivial holds 8 bytes per value, plus the file's fixed sections.
    const int64_t random = sizes.at("random");
    EXPECT_GT(random, kShapeRows * 8);
    for (const char* name : {"constant", "runs", "dictionary", "mainly_constant", "skewed"}) {
        EXPECT_LT(sizes.at(name) * 4, random) << name << ": " << sizes.at(name) << " bytes";
    }
    // 25'000 ascending ids fit in 15 bits each, a quarter of Trivial's width.
    EXPECT_LT(sizes.at("sequential") * 3, random) << sizes.at("sequential") << " bytes";
}

// BM_NimbleWrite_StripeRows and BM_NimbleWrite_StripeSize report the stripes the writer cut, and
// the read fixtures rely on kStripeRows giving four of them. Both options have to cut where the
// benchmark says, and stripe boundaries must not change the data.
TEST_F(NimbleFormatBenchmarkTest, StripeOptionsCutStripes) {
    constexpr int32_t kBatches = 4;
    std::shared_ptr<arrow::Schema> schema = arrow::schema({arrow::field("name", arrow::utf8())});
    arrow::StringBuilder builder;
    ASSERT_TRUE(builder.Reserve(kRows).ok());
    for (int64_t i = 0; i < kRows; ++i) {
        ASSERT_TRUE(builder.Append("value_" + std::to_string(i)).ok());
    }
    std::shared_ptr<arrow::Array> names;
    ASSERT_TRUE(builder.Finish(&names).ok());
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::Array> batch, Wrap(schema, {names}));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::Array> expected, Repeat(batch, kBatches));

    // The row limit splits inside a batch.
    const std::string rows_path = PathOf("stripe_rows.nimble");
    ASSERT_OK(Write(rows_path, schema, batch, "zstd", /*extra_options=*/{}, kBatches));
    ASSERT_OK_AND_ASSIGN(ReadResult by_rows, Read(rows_path, schema));
    EXPECT_EQ(static_cast<uint64_t>(kRows * kBatches / kStripeRows), by_rows.stripes_total);

    // The size limit is checked once per AddBatch call, so a tiny one cuts at every batch.
    const std::string small_path = PathOf("stripe_size_small.nimble");
    ASSERT_OK(
        Write(small_path, schema, batch, "zstd", {{NIMBLE_WRITE_STRIPE_SIZE, "1024"}}, kBatches));
    ASSERT_OK_AND_ASSIGN(ReadResult small, Read(small_path, schema));
    EXPECT_EQ(static_cast<uint64_t>(kBatches), small.stripes_total);

    // And the default never cuts at this size.
    const std::string large_path = PathOf("stripe_size_default.nimble");
    ASSERT_OK(Write(large_path, schema, batch, "zstd",
                    {{NIMBLE_WRITE_STRIPE_SIZE, std::to_string(DEFAULT_NIMBLE_WRITE_STRIPE_SIZE)}},
                    kBatches));
    ASSERT_OK_AND_ASSIGN(ReadResult large, Read(large_path, schema));
    EXPECT_EQ(1u, large.stripes_total);

    for (const ReadResult* result : {&by_rows, &small, &large}) {
        EXPECT_EQ(kRows * kBatches, result->rows);
        ASSERT_TRUE(result->data);
        EXPECT_TRUE(result->data->Equals(*expected));
    }
}

}  // namespace
}  // namespace paimon::nimble
