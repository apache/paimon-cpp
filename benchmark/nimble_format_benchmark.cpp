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

// Format-level micro-benchmarks for the Nimble reader and writer, the counterpart of
// parquet_format_benchmark.cpp. These drive NimbleWriterBuilder / NimbleFileBatchReader directly,
// so a format-layer change can be attributed without the catalog lookup, split planning,
// merge/sort and commit that the table-level read_write_benchmark includes. Each case comment says
// what that case answers.
//
// Every axis - type, cardinality, null density, batch size, data shape, selectivity - is swept on
// its own rather than as a combined matrix, because the point is attributing one change rather
// than describing a workload. The cases mirror the Parquet ones where Nimble has the same concept
// (a stripe stands in for a row group) and drop the ones it has no counterpart for: Nimble has no
// page index, no dictionary toggle, no dictionary-encoded input, no VECTOR type and no DECIMAL
// above precision 18. Nimble picks each chunk's encoding from the data, so the encoding axis is a
// sweep over data shapes instead of a writer option.
//
// Data is generated outside the timed region and on Arrow's default pool.
//
// IO goes through the local FileSystem into a temporary directory - the project has no in-memory
// FileSystem - so absolute numbers are only meaningful relative to each other.

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "arrow/api.h"
#include "arrow/c/abi.h"
#include "arrow/c/bridge.h"
#include "arrow/c/helpers.h"
#include "arrow/util/bit_util.h"
#include "benchmark/benchmark.h"
#include "fmt/format.h"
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

namespace {

using ::paimon::BatchReader;
using ::paimon::FieldType;
using ::paimon::FileStatus;
using ::paimon::FileSystem;
using ::paimon::FormatWriter;
using ::paimon::InputStream;
using ::paimon::Literal;
using ::paimon::OutputStream;
using ::paimon::PathUtil;
using ::paimon::Predicate;
using ::paimon::PredicateBuilder;
using ::paimon::Result;
using ::paimon::RoaringBitmap32;
using ::paimon::Status;
using ::paimon::nimble::NimbleFileBatchReader;
using ::paimon::nimble::NimbleMetrics;
using ::paimon::nimble::NimbleWriterBuilder;

constexpr int64_t kRowsPerFile = 100'000;
constexpr int64_t kRowsPerBatch = 10'000;
constexpr int32_t kReadBatchSize = 4096;
// Four stripes per read fixture, so stripe pruning by chunk statistics and by selection is in play.
constexpr int64_t kStripeRows = 25'000;
constexpr int64_t kStringCardinality = 1'000;
// Few enough distinct values that every chunk is dictionary-encoded, which is the shape the
// wide-schema case wants: per-column work small, per-batch cost visible.
constexpr int64_t kLowStringCardinality = 10;
constexpr int32_t kListLength = 4;
// Same as kListLength, so the MAP and LIST cases differ only in the extra key stream.
constexpr int32_t kMapEntries = kListLength;
constexpr char kDefaultCompression[] = "zstd";
// Nulls are placed over a 100-row window, so a requested density is exact, not statistical.
constexpr int64_t kNullWindow = 100;

std::shared_ptr<arrow::DataType> StructColumnType() {
    return arrow::struct_({arrow::field("a", arrow::int64()), arrow::field("b", arrow::utf8())});
}

std::shared_ptr<arrow::DataType> ListColumnType() {
    return arrow::list(arrow::int64());
}

std::shared_ptr<arrow::DataType> MapColumnType() {
    return arrow::map(arrow::utf8(), arrow::int64());
}

// The three-column file the flat read cases scan. `id` is ordered so a range predicate maps onto a
// contiguous row range, which is what makes stripe pruning by chunk statistics measurable.
std::shared_ptr<arrow::Schema> FlatSchema() {
    return arrow::schema({arrow::field("id", arrow::int64()), arrow::field("name", arrow::utf8()),
                          arrow::field("amount", arrow::decimal128(18, 4))});
}

std::shared_ptr<arrow::Schema> DecimalSchema(int32_t precision) {
    return arrow::schema({arrow::field("amount", arrow::decimal128(precision, 4))});
}

// One STRING column, so a cardinality case measures one encoder and nothing else.
std::shared_ptr<arrow::Schema> StringSchema() {
    return arrow::schema({arrow::field("name", arrow::utf8())});
}

std::shared_ptr<arrow::Schema> Int64Schema() {
    return arrow::schema({arrow::field("value", arrow::int64())});
}

std::shared_ptr<arrow::Schema> DoubleSchema() {
    return arrow::schema({arrow::field("value", arrow::float64())});
}

// Nimble reads back the types it wrote, so unlike Parquet there is no separate read schema.
std::shared_ptr<arrow::Schema> NestedSchema() {
    return arrow::schema(
        {arrow::field("id", arrow::int64()), arrow::field("info", StructColumnType()),
         arrow::field("tags", ListColumnType()), arrow::field("attrs", MapColumnType())});
}

Result<std::shared_ptr<arrow::Array>> MakeInt64Column(int64_t num_rows, int64_t offset) {
    arrow::Int64Builder builder;
    PAIMON_RETURN_NOT_OK_FROM_ARROW(builder.Reserve(num_rows));
    for (int64_t i = 0; i < num_rows; ++i) {
        builder.UnsafeAppend(offset + i);
    }
    std::shared_ptr<arrow::Array> array;
    PAIMON_RETURN_NOT_OK_FROM_ARROW(builder.Finish(&array));
    return array;
}

Result<std::shared_ptr<arrow::Array>> MakeDoubleColumn(int64_t num_rows, int64_t offset) {
    arrow::DoubleBuilder builder;
    PAIMON_RETURN_NOT_OK_FROM_ARROW(builder.Reserve(num_rows));
    for (int64_t i = 0; i < num_rows; ++i) {
        builder.UnsafeAppend(static_cast<double>(offset + i) * 1.5);
    }
    std::shared_ptr<arrow::Array> array;
    PAIMON_RETURN_NOT_OK_FROM_ARROW(builder.Finish(&array));
    return array;
}

Result<std::shared_ptr<arrow::Array>> MakeBooleanColumn(int64_t num_rows, int64_t offset) {
    arrow::BooleanBuilder builder;
    PAIMON_RETURN_NOT_OK_FROM_ARROW(builder.Reserve(num_rows));
    for (int64_t i = 0; i < num_rows; ++i) {
        builder.UnsafeAppend(((offset + i) & 1) == 0);
    }
    std::shared_ptr<arrow::Array> array;
    PAIMON_RETURN_NOT_OK_FROM_ARROW(builder.Finish(&array));
    return array;
}

// The encoder considers a dictionary only while at most half of a chunk's values are distinct, so
// low cardinality is dictionary-encoded and high cardinality falls back to Trivial.
Result<std::shared_ptr<arrow::Array>> MakeStringColumn(int64_t num_rows, int64_t offset,
                                                       int64_t cardinality) {
    arrow::StringBuilder builder;
    PAIMON_RETURN_NOT_OK_FROM_ARROW(builder.Reserve(num_rows));
    for (int64_t i = 0; i < num_rows; ++i) {
        const int64_t value = (offset + i) % cardinality;
        PAIMON_RETURN_NOT_OK_FROM_ARROW(builder.Append("value_" + std::to_string(value)));
    }
    std::shared_ptr<arrow::Array> array;
    PAIMON_RETURN_NOT_OK_FROM_ARROW(builder.Finish(&array));
    return array;
}

// A deterministic, well-mixed 64-bit value per row (splitmix64), so "random" data is the same on
// every run and in every batch split.
int64_t MixRow(int64_t row) {
    uint64_t z = static_cast<uint64_t>(row) + 0x9E3779B97F4A7C15ULL;
    z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9ULL;
    z = (z ^ (z >> 27)) * 0x94D049BB133111EBULL;
    return static_cast<int64_t>(z ^ (z >> 31));
}

// BIGINT data shaped to steer the encoder toward one encoding each. The encoder picks the cheapest
// estimate per chunk, so a shape names the encoding it is built to win, not one it is forced to.
enum class Int64Shape {
    // One value: Constant.
    kConstant,
    // Runs of 1'000 equal values: RLE.
    kRuns,
    // 16 distinct values spread over a wide range, so bit-packing them directly needs far more bits
    // than the 4-bit indices of a Dictionary.
    kDictionary,
    // Zero except one row in 100: MainlyConstant.
    kMainlyConstant,
    // Values below 100 except a distinct 60-bit one in 100 rows: Varint, a byte for most values
    // where packing every value needs 61 bits and a Dictionary needs an entry per large value.
    kSkewed,
    // Ascending ids, a narrow span per chunk: FixedBitWidth.
    kSequential,
    // Full-width values: Trivial, the incompressible baseline.
    kRandom,
};

int64_t ShapedValue(Int64Shape shape, int64_t row) {
    switch (shape) {
        case Int64Shape::kConstant:
            return 42;
        case Int64Shape::kRuns:
            return (row / 1'000) * 1'000'003;
        case Int64Shape::kDictionary:
            return (row % 16) * 1'000'000'007LL;
        case Int64Shape::kMainlyConstant:
            return row % 100 == 0 ? MixRow(row) : 0;
        case Int64Shape::kSkewed:
            return row % 100 == 0 ? (int64_t{1} << 60) + row : row % 100;
        case Int64Shape::kSequential:
            return row;
        case Int64Shape::kRandom:
        default:
            return MixRow(row);
    }
}

Result<std::shared_ptr<arrow::Array>> MakeShapedInt64Column(int64_t num_rows, int64_t offset,
                                                            Int64Shape shape) {
    arrow::Int64Builder builder;
    PAIMON_RETURN_NOT_OK_FROM_ARROW(builder.Reserve(num_rows));
    for (int64_t i = 0; i < num_rows; ++i) {
        builder.UnsafeAppend(ShapedValue(shape, offset + i));
    }
    std::shared_ptr<arrow::Array> array;
    PAIMON_RETURN_NOT_OK_FROM_ARROW(builder.Finish(&array));
    return array;
}

// Nimble stores DECIMAL up to precision 18 as a 64-bit integer stream; precision 9 and 18 take the
// same stream with different value ranges, and higher precisions are rejected at writer creation.
Result<std::shared_ptr<arrow::Array>> MakeDecimalColumn(int64_t num_rows, int64_t offset,
                                                        int32_t precision, int32_t scale) {
    arrow::Decimal128Builder builder(arrow::decimal128(precision, scale));
    PAIMON_RETURN_NOT_OK_FROM_ARROW(builder.Reserve(num_rows));
    for (int64_t i = 0; i < num_rows; ++i) {
        PAIMON_RETURN_NOT_OK_FROM_ARROW(builder.Append(arrow::Decimal128(offset + i)));
    }
    std::shared_ptr<arrow::Array> array;
    PAIMON_RETURN_NOT_OK_FROM_ARROW(builder.Finish(&array));
    return array;
}

Result<std::shared_ptr<arrow::Array>> MakeStructArray(
    const arrow::FieldVector& fields, const std::vector<std::shared_ptr<arrow::Array>>& columns) {
    PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(std::shared_ptr<arrow::StructArray> array,
                                      arrow::StructArray::Make(columns, fields));
    return paimon::checked_pointer_cast<arrow::Array>(array);
}

Result<std::shared_ptr<arrow::Array>> MakeStructColumn(int64_t num_rows, int64_t offset) {
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::Array> a, MakeInt64Column(num_rows, offset));
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::Array> b,
                           MakeStringColumn(num_rows, offset, kStringCardinality));
    return MakeStructArray(StructColumnType()->fields(), {a, b});
}

// Constant element count per row, so the delta against a flat BIGINT column is the lengths stream.
Result<std::shared_ptr<arrow::Array>> MakeListColumn(int64_t num_rows, int64_t offset) {
    auto value_builder = std::make_shared<arrow::Int64Builder>();
    arrow::ListBuilder builder(arrow::default_memory_pool(), value_builder, ListColumnType());
    PAIMON_RETURN_NOT_OK_FROM_ARROW(builder.Reserve(num_rows));
    PAIMON_RETURN_NOT_OK_FROM_ARROW(value_builder->Reserve(num_rows * kListLength));
    for (int64_t i = 0; i < num_rows; ++i) {
        PAIMON_RETURN_NOT_OK_FROM_ARROW(builder.Append());
        for (int32_t j = 0; j < kListLength; ++j) {
            value_builder->UnsafeAppend(offset + i + j);
        }
    }
    std::shared_ptr<arrow::Array> array;
    PAIMON_RETURN_NOT_OK_FROM_ARROW(builder.Finish(&array));
    return array;
}

// A Nimble MAP is a lengths stream plus a key and a value stream, so against LIST the difference
// is the key stream.
Result<std::shared_ptr<arrow::Array>> MakeMapColumn(int64_t num_rows, int64_t offset,
                                                    int32_t entries) {
    arrow::MapBuilder builder(arrow::default_memory_pool(),
                              std::make_shared<arrow::StringBuilder>(),
                              std::make_shared<arrow::Int64Builder>(), MapColumnType());
    auto* key_builder = paimon::checked_cast<arrow::StringBuilder*>(builder.key_builder());
    auto* item_builder = paimon::checked_cast<arrow::Int64Builder*>(builder.item_builder());
    PAIMON_RETURN_NOT_OK_FROM_ARROW(builder.Reserve(num_rows));
    PAIMON_RETURN_NOT_OK_FROM_ARROW(key_builder->Reserve(num_rows * entries));
    PAIMON_RETURN_NOT_OK_FROM_ARROW(item_builder->Reserve(num_rows * entries));
    for (int64_t i = 0; i < num_rows; ++i) {
        PAIMON_RETURN_NOT_OK_FROM_ARROW(builder.Append());
        for (int32_t j = 0; j < entries; ++j) {
            PAIMON_RETURN_NOT_OK_FROM_ARROW(key_builder->Append("key_" + std::to_string(j)));
            item_builder->UnsafeAppend(offset + i + j);
        }
    }
    std::shared_ptr<arrow::Array> array;
    PAIMON_RETURN_NOT_OK_FROM_ARROW(builder.Finish(&array));
    return array;
}

// Masks `null_pct` percent of the slots null. Doing it after the fact rather than in every
// generator keeps the values identical across densities, so the delta between two settings is the
// Nullable encoding alone. Only the top level is masked: a STRUCT or LIST row, not its children.
Result<std::shared_ptr<arrow::Array>> WithNulls(const std::shared_ptr<arrow::Array>& array,
                                                int64_t offset, int64_t null_pct) {
    if (null_pct <= 0) {
        return array;
    }
    // Builder output starts at slot 0, so the bitmap below can be indexed by position.
    if (array->data()->offset != 0) {
        return Status::Invalid("WithNulls expects an unsliced array");
    }
    const int64_t length = array->length();
    PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(
        std::shared_ptr<arrow::Buffer> validity,
        arrow::AllocateEmptyBitmap(length, arrow::default_memory_pool()));
    int64_t null_count = 0;
    for (int64_t i = 0; i < length; ++i) {
        if ((offset + i) % kNullWindow < null_pct) {
            ++null_count;
        } else {
            arrow::bit_util::SetBit(validity->mutable_data(), i);
        }
    }
    std::shared_ptr<arrow::ArrayData> data = array->data()->Copy();
    data->buffers[0] = std::move(validity);
    data->SetNullCount(null_count);
    return arrow::MakeArray(data);
}

using BatchFactory = std::function<Result<std::shared_ptr<arrow::Array>>(
    const std::shared_ptr<arrow::Schema>& schema, int64_t offset, int64_t rows)>;

using ColumnFactory =
    std::function<Result<std::shared_ptr<arrow::Array>>(int64_t rows, int64_t offset)>;

ColumnFactory NullableColumnFactory(const ColumnFactory& make_column, int64_t null_pct) {
    return [make_column, null_pct](int64_t rows,
                                   int64_t offset) -> Result<std::shared_ptr<arrow::Array>> {
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::Array> column, make_column(rows, offset));
        return WithNulls(column, offset, null_pct);
    };
}

ColumnFactory ShapedInt64ColumnFactory(Int64Shape shape) {
    return [shape](int64_t rows, int64_t offset) {
        return MakeShapedInt64Column(rows, offset, shape);
    };
}

// Lifts a one-column generator into a batch factory for a one-field schema.
BatchFactory SingleColumnBatch(const ColumnFactory& make_column) {
    return [make_column](const std::shared_ptr<arrow::Schema>& schema, int64_t offset,
                         int64_t rows) -> Result<std::shared_ptr<arrow::Array>> {
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::Array> column, make_column(rows, offset));
        return MakeStructArray(schema->fields(), {column});
    };
}

Result<std::shared_ptr<arrow::Array>> MakeNullableFlatBatch(
    const std::shared_ptr<arrow::Schema>& schema, int64_t offset, int64_t rows, int64_t null_pct) {
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::Array> ids, MakeInt64Column(rows, offset));
    PAIMON_ASSIGN_OR_RAISE(ids, WithNulls(ids, offset, null_pct));
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::Array> names,
                           MakeStringColumn(rows, offset, kStringCardinality));
    PAIMON_ASSIGN_OR_RAISE(names, WithNulls(names, offset, null_pct));
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::Array> amounts,
                           MakeDecimalColumn(rows, offset, /*precision=*/18, /*scale=*/4));
    PAIMON_ASSIGN_OR_RAISE(amounts, WithNulls(amounts, offset, null_pct));
    return MakeStructArray(schema->fields(), {ids, names, amounts});
}

Result<std::shared_ptr<arrow::Array>> MakeFlatBatch(const std::shared_ptr<arrow::Schema>& schema,
                                                    int64_t offset, int64_t rows) {
    return MakeNullableFlatBatch(schema, offset, rows, /*null_pct=*/0);
}

// One low-cardinality VARCHAR per field, cheap enough that a wide schema leaves the per-column
// setup holding the measurement. The staggered offset keeps the columns from being identical.
Result<std::shared_ptr<arrow::Array>> MakeWideBatch(const std::shared_ptr<arrow::Schema>& schema,
                                                    int64_t offset, int64_t rows) {
    std::vector<std::shared_ptr<arrow::Array>> columns;
    columns.reserve(schema->num_fields());
    for (int32_t i = 0; i < schema->num_fields(); ++i) {
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::Array> column,
                               MakeStringColumn(rows, offset + i, kLowStringCardinality));
        columns.push_back(std::move(column));
    }
    return MakeStructArray(schema->fields(), columns);
}

Result<std::shared_ptr<arrow::Array>> MakeNestedBatch(const std::shared_ptr<arrow::Schema>& schema,
                                                      int64_t offset, int64_t rows) {
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::Array> ids, MakeInt64Column(rows, offset));
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::Array> info, MakeStructColumn(rows, offset));
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::Array> tags, MakeListColumn(rows, offset));
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::Array> attrs,
                           MakeMapColumn(rows, offset, kMapEntries));
    return MakeStructArray(schema->fields(), {ids, info, tags, attrs});
}

Result<std::vector<std::shared_ptr<arrow::Array>>> MakeBatches(
    const std::shared_ptr<arrow::Schema>& schema, const BatchFactory& make_batch,
    int64_t rows_per_batch, int64_t total_rows = kRowsPerFile) {
    std::vector<std::shared_ptr<arrow::Array>> batches;
    for (int64_t offset = 0; offset < total_rows; offset += rows_per_batch) {
        const int64_t rows = std::min<int64_t>(rows_per_batch, total_rows - offset);
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::Array> batch,
                               make_batch(schema, offset, rows));
        batches.push_back(std::move(batch));
    }
    return batches;
}

Result<int64_t> WriteNimbleFile(const std::shared_ptr<FileSystem>& fs, const std::string& path,
                                const std::shared_ptr<arrow::Schema>& schema,
                                const std::vector<std::shared_ptr<arrow::Array>>& batches,
                                const std::map<std::string, std::string>& options,
                                const std::string& compression) {
    NimbleWriterBuilder writer_builder(schema, options);
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<OutputStream> out, fs->Create(path, /*overwrite=*/true));
    PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<FormatWriter> writer,
                           writer_builder.Build(out, compression));
    for (const auto& batch : batches) {
        // AddBatch imports - and so consumes - the C array, so each batch needs a fresh export.
        ArrowArray c_array;
        PAIMON_RETURN_NOT_OK_FROM_ARROW(arrow::ExportArray(*batch, &c_array));
        PAIMON_RETURN_NOT_OK(writer->AddBatch(&c_array));
    }
    PAIMON_RETURN_NOT_OK(writer->Finish());
    PAIMON_RETURN_NOT_OK(out->Close());
    PAIMON_ASSIGN_OR_RAISE(FileStatus file_status, fs->GetFileStatus(path));
    return file_status.GetLen();
}

struct ReadStats {
    // Rows returned.
    int64_t rows = 0;
    // Rows of the stripes read. The reader counts whole stripes and returns only the selected
    // rows, while the Parquet reader returns whole pages, so rows alone do not compare the work of
    // the two formats on the same selection.
    uint64_t stripe_rows_read = 0;
    double first_batch_ns = 0;
    // The peak of the Arrow pool, which holds the returned arrays. Nimble's stream buffers and
    // decompression scratch are allocated outside it, so they are not counted.
    int64_t peak_arrow_memory_bytes = 0;
    // Reader-side counterpart of file size: makes pruning and skipping visible apart from CPU.
    uint64_t storage_bytes = 0;
    // Without these a filtered case shows only that it got faster, not that pruning is why.
    uint64_t stripes_total = 0;
    uint64_t stripes_after_filter = 0;
    uint64_t batches = 0;
};

// Every counter read below is set by the reader from its creation - and refreshed by
// SetReadSchema, every returned batch and GetReaderMetrics - so an absent one means the metric
// moved or stopped being recorded. Reporting
// that as a zero would hide the regression behind a plausible number, so the error propagates and
// fails the case instead.
Result<uint64_t> ReadCounter(const std::shared_ptr<paimon::Metrics>& metrics,
                             const std::string& name) {
    return metrics->GetCounter(name);
}

Result<ReadStats> ReadNimbleFile(const std::shared_ptr<FileSystem>& fs, const std::string& path,
                                 const std::shared_ptr<arrow::Schema>& read_schema,
                                 const std::shared_ptr<Predicate>& predicate,
                                 const std::optional<RoaringBitmap32>& selection_bitmap,
                                 int32_t batch_size,
                                 const std::shared_ptr<arrow::MemoryPool>& pool) {
    const auto started = std::chrono::steady_clock::now();
    auto read_pool = std::make_shared<arrow::ProxyMemoryPool>(pool.get());
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<InputStream> input, fs->Open(path));
    PAIMON_ASSIGN_OR_RAISE(
        std::unique_ptr<NimbleFileBatchReader> reader,
        NimbleFileBatchReader::Create(input, batch_size, paimon::GetDefaultPool(), read_pool));

    // SetReadSchema imports the C schema and takes ownership of it.
    ArrowSchema c_schema;
    PAIMON_RETURN_NOT_OK_FROM_ARROW(arrow::ExportSchema(*read_schema, &c_schema));
    PAIMON_RETURN_NOT_OK(reader->SetReadSchema(&c_schema, predicate, selection_bitmap));

    ReadStats stats;
    while (true) {
        PAIMON_ASSIGN_OR_RAISE(BatchReader::ReadBatch batch, reader->NextBatch());
        if (BatchReader::IsEofBatch(batch)) {
            break;
        }
        if (stats.batches == 0) {
            stats.first_batch_ns =
                std::chrono::duration<double, std::nano>(std::chrono::steady_clock::now() - started)
                    .count();
        }
        ++stats.batches;
        stats.rows += batch.first->length;
        ArrowArrayRelease(batch.first.get());
        ArrowSchemaRelease(batch.second.get());
    }

    std::shared_ptr<paimon::Metrics> metrics = reader->GetReaderMetrics();
    PAIMON_ASSIGN_OR_RAISE(stats.stripes_total,
                           ReadCounter(metrics, NimbleMetrics::READ_STRIPES_TOTAL));
    PAIMON_ASSIGN_OR_RAISE(stats.stripes_after_filter,
                           ReadCounter(metrics, NimbleMetrics::READ_STRIPES_AFTER_FILTER));
    PAIMON_ASSIGN_OR_RAISE(stats.batches, ReadCounter(metrics, NimbleMetrics::READ_BATCH_COUNT));
    PAIMON_ASSIGN_OR_RAISE(stats.stripe_rows_read,
                           ReadCounter(metrics, NimbleMetrics::READ_STRIPE_ROWS_READ));
    PAIMON_ASSIGN_OR_RAISE(stats.storage_bytes,
                           ReadCounter(metrics, NimbleMetrics::READ_STORAGE_BYTES));
    reader->Close();
    stats.peak_arrow_memory_bytes = read_pool->max_memory();
    return stats;
}

// Stripes the written file actually ended up with. The writer decides that itself - by row count,
// or by its buffered size crossing nimble.write.stripe-size - so the footer is the only reliable
// source. The file's own schema is the read schema, so nothing is decoded: SetReadSchema sets the
// stripe counters from the footer alone.
Result<uint64_t> ReadStripeCount(const std::shared_ptr<FileSystem>& fs, const std::string& path,
                                 const std::shared_ptr<arrow::MemoryPool>& pool) {
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<InputStream> input, fs->Open(path));
    PAIMON_ASSIGN_OR_RAISE(
        std::unique_ptr<NimbleFileBatchReader> reader,
        NimbleFileBatchReader::Create(input, kReadBatchSize, paimon::GetDefaultPool(), pool));
    PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<ArrowSchema> file_schema, reader->GetFileSchema());
    PAIMON_RETURN_NOT_OK(reader->SetReadSchema(file_schema.get(), /*predicate=*/nullptr,
                                               /*selection_bitmap=*/std::nullopt));
    PAIMON_ASSIGN_OR_RAISE(uint64_t stripes, ReadCounter(reader->GetReaderMetrics(),
                                                         NimbleMetrics::READ_STRIPES_TOTAL));
    reader->Close();
    return stripes;
}

// Owns a temporary directory plus the shared FileSystem / MemoryPool, removed on destruction.
class BenchmarkEnv {
 public:
    static Result<std::unique_ptr<BenchmarkEnv>> Create() {
        std::unique_ptr<paimon::test::UniqueTestDirectory> dir =
            paimon::test::UniqueTestDirectory::Create();
        if (!dir) {
            return Status::IOError("failed to create a temporary benchmark directory");
        }
        return std::unique_ptr<BenchmarkEnv>(new BenchmarkEnv(std::move(dir)));
    }

    const std::shared_ptr<FileSystem>& fs() const {
        return fs_;
    }

    const std::shared_ptr<arrow::MemoryPool>& arrow_pool() const {
        return arrow_pool_;
    }

    std::string PathOf(const std::string& file_name) const {
        return PathUtil::JoinPath(dir_->Str(), file_name);
    }

 private:
    explicit BenchmarkEnv(std::unique_ptr<paimon::test::UniqueTestDirectory> dir)
        : dir_(std::move(dir)),
          fs_(dir_->GetFileSystem()),
          arrow_pool_(paimon::GetArrowPool(paimon::GetDefaultPool())) {}

    std::unique_ptr<paimon::test::UniqueTestDirectory> dir_;
    std::shared_ptr<FileSystem> fs_;
    std::shared_ptr<arrow::MemoryPool> arrow_pool_;
};

// A file the read cases scan, built once per configuration; rebuilding it would dominate.
class ReadFixture {
 public:
    ReadFixture(const std::string& file_name, const std::shared_ptr<arrow::Schema>& schema,
                const BatchFactory& make_batch,
                const std::string& compression = kDefaultCompression, int64_t rows = kRowsPerFile)
        : rows_(rows) {
        status_ = Build(file_name, schema, make_batch, compression);
    }

    const Status& status() const {
        return status_;
    }

    const std::string& path() const {
        return path_;
    }

    const std::shared_ptr<FileSystem>& fs() const {
        return env_->fs();
    }

    const std::shared_ptr<arrow::MemoryPool>& arrow_pool() const {
        return env_->arrow_pool();
    }

    int64_t file_bytes() const {
        return file_bytes_;
    }

    int64_t rows() const {
        return rows_;
    }

 private:
    Status Build(const std::string& file_name, const std::shared_ptr<arrow::Schema>& schema,
                 const BatchFactory& make_batch, const std::string& compression) {
        PAIMON_ASSIGN_OR_RAISE(env_, BenchmarkEnv::Create());
        path_ = env_->PathOf(file_name);
        PAIMON_ASSIGN_OR_RAISE(std::vector<std::shared_ptr<arrow::Array>> batches,
                               MakeBatches(schema, make_batch, kRowsPerBatch, rows_));
        std::map<std::string, std::string> options;
        options[paimon::nimble::NIMBLE_WRITE_STRIPE_MAX_ROWS] = std::to_string(kStripeRows);
        PAIMON_ASSIGN_OR_RAISE(
            file_bytes_, WriteNimbleFile(env_->fs(), path_, schema, batches, options, compression));
        return Status::OK();
    }

    int64_t rows_;
    std::unique_ptr<BenchmarkEnv> env_;
    std::string path_;
    int64_t file_bytes_ = 0;
    Status status_;
};

std::map<std::string, std::unique_ptr<ReadFixture>>& ReadFixtures() {
    static std::map<std::string, std::unique_ptr<ReadFixture>> fixtures;
    return fixtures;
}

// Built on first use, so a case excluded by --benchmark_filter never pays to write its file.
// google/benchmark may report from a different thread than it registered on, hence the lock.
const ReadFixture& GetFixture(const std::string& key,
                              const std::function<std::unique_ptr<ReadFixture>()>& build) {
    static std::mutex mutex;
    auto& fixtures = ReadFixtures();
    std::lock_guard<std::mutex> guard(mutex);
    std::unique_ptr<ReadFixture>& fixture = fixtures[key];
    if (!fixture) {
        fixture = build();
    }
    return *fixture;
}

const ReadFixture& FlatFixture() {
    return GetFixture("flat", [] {
        return std::make_unique<ReadFixture>("flat.nimble", FlatSchema(), &MakeFlatBatch);
    });
}

// A file far smaller than the tail the reader reads when it opens a file, the shape of the many
// small files a streaming job leaves behind.
constexpr int64_t kSmallFileRows = 1'000;

const ReadFixture& SmallFlatFixture() {
    return GetFixture("small_flat", [] {
        return std::make_unique<ReadFixture>("small_flat.nimble", FlatSchema(), &MakeFlatBatch,
                                             kDefaultCompression, kSmallFileRows);
    });
}

// Ten times the rows of the other read cases, so the file is several times larger than the tail
// the reader reads when it opens a file, and read_bytes shows the I/O that pruning saves. The
// other cases keep the row count of the Parquet benchmark's so the two stay comparable.
constexpr int64_t kLargeFileRows = 1'000'000;

const ReadFixture& LargeFlatFixture() {
    return GetFixture("large_flat", [] {
        return std::make_unique<ReadFixture>("large_flat.nimble", FlatSchema(), &MakeFlatBatch,
                                             kDefaultCompression, kLargeFileRows);
    });
}

const ReadFixture& NestedFixture() {
    return GetFixture("nested", [] {
        return std::make_unique<ReadFixture>("nested.nimble", NestedSchema(), &MakeNestedBatch);
    });
}

const ReadFixture& NullableFlatFixture(int64_t null_pct) {
    const std::string key = "flat_nulls_" + std::to_string(null_pct);
    return GetFixture(key, [key, null_pct] {
        return std::make_unique<ReadFixture>(
            key + ".nimble", FlatSchema(),
            [null_pct](const std::shared_ptr<arrow::Schema>& schema, int64_t offset, int64_t rows) {
                return MakeNullableFlatBatch(schema, offset, rows, null_pct);
            });
    });
}

// The flat data written with another codec, so decompression cost is measurable on its own.
const ReadFixture& CompressedFlatFixture(const std::string& compression) {
    if (compression == kDefaultCompression) {
        return FlatFixture();
    }
    const std::string key = "flat_" + compression;
    return GetFixture(key, [key, compression] {
        return std::make_unique<ReadFixture>(key + ".nimble", FlatSchema(), &MakeFlatBatch,
                                             compression);
    });
}

// A one-column file, for read cases that isolate a single decoder.
const ReadFixture& ColumnFixture(const std::string& key,
                                 const std::shared_ptr<arrow::Schema>& schema,
                                 const ColumnFactory& make_column) {
    return GetFixture(key, [key, schema, make_column] {
        return std::make_unique<ReadFixture>(key + ".nimble", schema,
                                             SingleColumnBatch(make_column));
    });
}

// The flat fixture only carries precision 18, so the precision-9 value range needs its own file.
const ReadFixture& DecimalFixture(int32_t precision) {
    return ColumnFixture("decimal_" + std::to_string(precision), DecimalSchema(precision),
                         [precision](int64_t rows, int64_t offset) {
                             return MakeDecimalColumn(rows, offset, precision, /*scale=*/4);
                         });
}

// The flat schema carries no floating-point column, so a DOUBLE read needs a file of its own.
const ReadFixture& DoubleFixture() {
    return ColumnFixture("double", DoubleSchema(), &MakeDoubleColumn);
}

// A one-column STRING file at a chosen cardinality. With kStripeRows rows per stripe, 10 and 1'000
// distinct values are dictionary-encoded and kRowsPerFile distinct values fall back to Trivial.
const ReadFixture& StringFixture(int64_t cardinality) {
    return ColumnFixture(fmt::format("string_{}", cardinality), StringSchema(),
                         [cardinality](int64_t rows, int64_t offset) {
                             return MakeStringColumn(rows, offset, cardinality);
                         });
}

const ReadFixture& ShapedInt64Fixture(const std::string& name, Int64Shape shape) {
    return ColumnFixture("int64_" + name, Int64Schema(), ShapedInt64ColumnFactory(shape));
}

// google/benchmark's own main exits 0 whatever happened, so a case that called SkipWithError
// prints as skipped while `ctest -L benchmark` still passes. Nothing here skips on purpose, so
// the flag every error sets becomes the process exit code. It is recorded here rather than in a
// custom reporter because passing one to RunSpecifiedBenchmarks would bypass
// CreateDefaultDisplayReporter and with it --benchmark_format, --benchmark_color and
// --benchmark_counters_tabular.
std::atomic<bool> g_failed{false};

bool FailBenchmark(::benchmark::State& state, const Status& status) {
    if (status.ok()) {
        return false;
    }
    g_failed.store(true);
    state.SkipWithError(status.ToString().c_str());
    return true;
}

class Timer {
 public:
    double ElapsedNanos() const {
        return std::chrono::duration<double, std::nano>(std::chrono::steady_clock::now() - started_)
            .count();
    }

 private:
    std::chrono::steady_clock::time_point started_ = std::chrono::steady_clock::now();
};

// google/benchmark reports items/s; ns per row is the comparable unit, so the timed region is also
// measured directly and divided by the row count.
void ReportRowRate(::benchmark::State& state, int64_t rows, double elapsed_ns) {
    state.SetItemsProcessed(static_cast<int64_t>(state.iterations()) * rows);
    const double total_rows = static_cast<double>(state.iterations()) * static_cast<double>(rows);
    if (total_rows > 0) {
        state.counters["ns_per_row"] = ::benchmark::Counter(elapsed_ns / total_rows);
    }
}

// Bytes per iteration, plus the per-row form that shows a CPU-for-size trade next to ns_per_row.
void ReportBytes(::benchmark::State& state, const std::string& name, int64_t bytes, int64_t rows) {
    state.counters[name] = ::benchmark::Counter(static_cast<double>(bytes));
    if (rows > 0) {
        state.counters["bytes_per_row"] =
            ::benchmark::Counter(static_cast<double>(bytes) / static_cast<double>(rows));
    }
}

// Everything the writer needs per file - schema conversion, output stream, stripe encoding,
// metadata sections, footer - is inside the timed region, because that is what a caller pays per
// data file.
void RunWriteBenchmark(::benchmark::State& state, const std::shared_ptr<arrow::Schema>& schema,
                       const BatchFactory& make_batch, int64_t rows_per_batch,
                       const std::map<std::string, std::string>& options,
                       const std::string& compression, int64_t total_rows = kRowsPerFile) {
    Result<std::unique_ptr<BenchmarkEnv>> env = BenchmarkEnv::Create();
    if (FailBenchmark(state, env.status())) {
        return;
    }
    Result<std::vector<std::shared_ptr<arrow::Array>>> batches =
        MakeBatches(schema, make_batch, rows_per_batch, total_rows);
    if (FailBenchmark(state, batches.status())) {
        return;
    }
    const std::string path = env.value()->PathOf("write_case.nimble");

    int64_t file_bytes = 0;
    Timer timer;
    for (auto _ : state) {
        Result<int64_t> written =
            WriteNimbleFile(env.value()->fs(), path, schema, batches.value(), options, compression);
        if (FailBenchmark(state, written.status())) {
            return;
        }
        file_bytes = written.value();
    }
    // Captured before the read-back below, which reopens the file and parses its footer. Reading
    // the timer after would put that inside ns_per_row but not inside google/benchmark's own
    // real_time, leaving the two disagreeing by a fixed amount that matters at low iteration
    // counts.
    const double elapsed_ns = timer.ElapsedNanos();

    // Read back rather than computed: with a size-triggered stripe the count is not predictable
    // from the arguments, and where a row limit does make it predictable, reporting the real
    // number is what would catch the prediction being wrong.
    Result<uint64_t> stripes = ReadStripeCount(env.value()->fs(), path, env.value()->arrow_pool());
    if (FailBenchmark(state, stripes.status())) {
        return;
    }

    ReportRowRate(state, total_rows, elapsed_ns);
    ReportBytes(state, "file_bytes", file_bytes, total_rows);
    state.counters["batches"] = ::benchmark::Counter(
        static_cast<double>((total_rows + rows_per_batch - 1) / rows_per_batch));
    state.counters["stripes"] = ::benchmark::Counter(static_cast<double>(stripes.value()));
}

// Single-column variant: one column isolates one encoder.
void RunColumnWriteBenchmark(::benchmark::State& state, const std::shared_ptr<arrow::Field>& field,
                             const ColumnFactory& make_column, int64_t rows_per_batch,
                             const std::map<std::string, std::string>& options) {
    RunWriteBenchmark(state, arrow::schema({field}), SingleColumnBatch(make_column), rows_per_batch,
                      options, kDefaultCompression);
}

void BM_NimbleWrite_Int64(::benchmark::State& state) {
    RunColumnWriteBenchmark(state, arrow::field("id", arrow::int64()), &MakeInt64Column,
                            kRowsPerBatch, /*options=*/{});
}

void BM_NimbleWrite_Double(::benchmark::State& state) {
    RunColumnWriteBenchmark(state, arrow::field("value", arrow::float64()), &MakeDoubleColumn,
                            kRowsPerBatch, /*options=*/{});
}

void BM_NimbleWrite_Boolean(::benchmark::State& state) {
    RunColumnWriteBenchmark(state, arrow::field("flag", arrow::boolean()), &MakeBooleanColumn,
                            kRowsPerBatch, /*options=*/{});
}

// arg: number of distinct values. Low cardinality is dictionary-encoded, high falls back to
// Trivial; at the high end a sample of the rows, none of them repeating, spares the encoder
// counting the distinct values, so that end shows what the sample and Trivial cost.
void BM_NimbleWrite_String(::benchmark::State& state) {
    const int64_t cardinality = state.range(0);
    RunColumnWriteBenchmark(state, arrow::field("name", arrow::utf8()),
                            [cardinality](int64_t rows, int64_t offset) {
                                return MakeStringColumn(rows, offset, cardinality);
                            },
                            kRowsPerBatch, /*options=*/{});
}

// The encoding axis. Nimble has no writer option to pick an encoding: it estimates the size of
// every candidate per chunk and keeps the cheapest, weighted by read factors, so the data shape
// decides. Each shape is built to win one encoding, and the sweep shows both what estimating costs
// and what each winner costs to produce. file_bytes says whether the intended encoding actually
// won.
void BM_NimbleWrite_Int64Shape(::benchmark::State& state, Int64Shape shape) {
    RunColumnWriteBenchmark(state, arrow::field("value", arrow::int64()),
                            ShapedInt64ColumnFactory(shape), kRowsPerBatch, /*options=*/{});
}

void BM_NimbleWrite_Decimal(::benchmark::State& state) {
    const auto precision = static_cast<int32_t>(state.range(0));
    RunColumnWriteBenchmark(state, arrow::field("amount", arrow::decimal128(precision, 4)),
                            [precision](int64_t rows, int64_t offset) {
                                return MakeDecimalColumn(rows, offset, precision, /*scale=*/4);
                            },
                            kRowsPerBatch, /*options=*/{});
}

void BM_NimbleWrite_Struct(::benchmark::State& state) {
    RunColumnWriteBenchmark(state, arrow::field("info", StructColumnType()), &MakeStructColumn,
                            kRowsPerBatch, /*options=*/{});
}

void BM_NimbleWrite_List(::benchmark::State& state) {
    RunColumnWriteBenchmark(state, arrow::field("tags", ListColumnType()), &MakeListColumn,
                            kRowsPerBatch, /*options=*/{});
}

// arg: entries per map row.
void BM_NimbleWrite_Map(::benchmark::State& state) {
    const auto entries = static_cast<int32_t>(state.range(0));
    RunColumnWriteBenchmark(
        state, arrow::field("attrs", MapColumnType()),
        [entries](int64_t rows, int64_t offset) { return MakeMapColumn(rows, offset, entries); },
        kRowsPerBatch, /*options=*/{});
}

// arg: percentage of nulls. A chunk with nulls is wrapped in the Nullable encoding - a validity
// stream plus the non-null values - and a chunk without stays bare, so the zero point is the
// null-free path and the 100 point is a chunk with no values at all. BIGINT is the narrowest
// column, so the validity stream is the largest share of what is left.
void BM_NimbleWrite_Nulls(::benchmark::State& state) {
    const int64_t null_pct = state.range(0);
    RunColumnWriteBenchmark(state, arrow::field("id", arrow::int64()),
                            NullableColumnFactory(&MakeInt64Column, null_pct), kRowsPerBatch,
                            /*options=*/{});
}

// arg: rows per AddBatch call, at a fixed total row count. Smaller batches mean the same data
// carries more per-batch fixed cost - the C import plus the stripe-cut check that sums every
// column's buffered size - while encoding still happens once per stripe.
void BM_NimbleWrite_BatchSize(::benchmark::State& state) {
    RunColumnWriteBenchmark(state, arrow::field("id", arrow::int64()), &MakeInt64Column,
                            state.range(0), /*options=*/{});
}

// arg: number of columns at a fixed row count. With BM_NimbleWrite_BatchSize this separates the
// two ways per-AddBatch work grows - more calls, or more columns per call.
void BM_NimbleWrite_ColumnCount(::benchmark::State& state) {
    const auto columns = static_cast<int32_t>(state.range(0));
    arrow::FieldVector fields;
    fields.reserve(columns);
    for (int32_t i = 0; i < columns; ++i) {
        fields.push_back(arrow::field("c" + std::to_string(i), arrow::utf8()));
    }
    RunWriteBenchmark(state, arrow::schema(fields), &MakeWideBatch, kRowsPerBatch, /*options=*/{},
                      kDefaultCompression);
    state.counters["columns"] = ::benchmark::Counter(static_cast<double>(columns));
}

// arg: nimble.write.stripe-max-rows, the write-side half of BM_NimbleRead_Filtered - a stripe is
// the unit the reader prunes, so more of them buys finer pruning at the cost of footer metadata,
// shorter chunks for the encoder to exploit, and codec setup. The size-triggered counterpart is
// BM_NimbleWrite_StripeSize.
void BM_NimbleWrite_StripeRows(::benchmark::State& state) {
    std::map<std::string, std::string> options;
    options[paimon::nimble::NIMBLE_WRITE_STRIPE_MAX_ROWS] = std::to_string(state.range(0));
    RunWriteBenchmark(state, FlatSchema(), &MakeFlatBatch, kRowsPerBatch, options,
                      kDefaultCompression);
}

// arg: nimble.write.stripe-size in KiB. Nothing here sets a stripe row limit, so the buffered size
// is the only thing that can cut a stripe. The writer checks it once per AddBatch call, so a stripe
// is never smaller than one batch: the smallest setting cuts at every batch and the default cuts
// none. stripes reports where each setting landed; if it reads 1 everywhere the sweep measured
// nothing.
void BM_NimbleWrite_StripeSize(::benchmark::State& state) {
    std::map<std::string, std::string> options;
    options[paimon::nimble::NIMBLE_WRITE_STRIPE_SIZE] = std::to_string(state.range(0) * 1024);
    RunWriteBenchmark(state, FlatSchema(), &MakeFlatBatch, kRowsPerBatch, options,
                      kDefaultCompression);
}

// Codec sweep over the mixed flat schema, so the CPU-versus-size trade shows on data that is not
// uniformly one type. These are the only three names NimbleWriterBuilder accepts; a compressed
// payload is kept only when it beats nimble.write.compression-accept-ratio, so a codec that does
// not pay off on some stream costs its CPU and saves nothing there.
void BM_NimbleWrite_Compression(::benchmark::State& state, const char* compression) {
    RunWriteBenchmark(state, FlatSchema(), &MakeFlatBatch, kRowsPerBatch, /*options=*/{},
                      compression);
}

// Rows a read case has to materialize for its number to mean anything. Stripe pruning is not
// precise, so a filtered case gets a range rather than an exact count. Without the bound, a
// fixture that silently stopped producing rows would just look fast.
struct RowExpectation {
    int64_t min = kRowsPerFile;
    int64_t max = kRowsPerFile;
};

void RunReadBenchmark(::benchmark::State& state, const ReadFixture& fixture,
                      const std::shared_ptr<arrow::Schema>& read_schema,
                      const std::shared_ptr<Predicate>& predicate,
                      const std::optional<RoaringBitmap32>& selection_bitmap, int32_t batch_size,
                      const RowExpectation& expected = {}) {
    if (FailBenchmark(state, fixture.status())) {
        return;
    }

    ReadStats stats;
    double first_batch_ns = 0;
    int64_t peak_arrow_memory_bytes = 0;
    Timer timer;
    for (auto _ : state) {
        Result<ReadStats> result =
            ReadNimbleFile(fixture.fs(), fixture.path(), read_schema, predicate, selection_bitmap,
                           batch_size, fixture.arrow_pool());
        if (FailBenchmark(state, result.status())) {
            return;
        }
        stats = result.value();
        first_batch_ns += stats.first_batch_ns;
        peak_arrow_memory_bytes = std::max(peak_arrow_memory_bytes, stats.peak_arrow_memory_bytes);
    }
    if (stats.rows < expected.min || stats.rows > expected.max) {
        FailBenchmark(state, Status::Invalid("read " + std::to_string(stats.rows) +
                                             " rows, expected " + std::to_string(expected.min) +
                                             " to " + std::to_string(expected.max)));
        return;
    }

    const double elapsed_ns = timer.ElapsedNanos();
    ReportRowRate(state, stats.rows, elapsed_ns);
    // Normalized by what the file holds, not what this case materialized: pruning drops the
    // per-materialized-row numerator and denominator together, so ns_per_row and bytes_per_row can
    // rise while the run gets faster. Only a denominator every setting shares is comparable across
    // settings that prune by different amounts.
    const double total_input_rows =
        static_cast<double>(state.iterations()) * static_cast<double>(fixture.rows());
    if (total_input_rows > 0) {
        state.counters["ns_per_input_row"] = ::benchmark::Counter(elapsed_ns / total_input_rows);
        state.counters["bytes_per_input_row"] = ::benchmark::Counter(
            static_cast<double>(stats.storage_bytes) / static_cast<double>(fixture.rows()));
    }
    ReportBytes(state, "read_bytes", static_cast<int64_t>(stats.storage_bytes), stats.rows);
    // Rows the file holds, rows of the stripes read and rows returned, named rows_read like the
    // Parquet benchmark's.
    state.counters["input_rows"] = ::benchmark::Counter(static_cast<double>(fixture.rows()));
    state.counters["stripe_rows_read"] =
        ::benchmark::Counter(static_cast<double>(stats.stripe_rows_read));
    state.counters["rows_read"] = ::benchmark::Counter(static_cast<double>(stats.rows));
    state.counters["file_bytes"] = ::benchmark::Counter(static_cast<double>(fixture.file_bytes()));
    state.counters["stripes"] = ::benchmark::Counter(static_cast<double>(stats.stripes_total));
    state.counters["stripes_after_filter"] =
        ::benchmark::Counter(static_cast<double>(stats.stripes_after_filter));
    state.counters["batches"] = ::benchmark::Counter(static_cast<double>(stats.batches));
    // The reader decodes a whole stripe before it returns the first batch, so this is the latency
    // of opening the file plus decoding one stripe.
    state.counters["first_batch_ns"] =
        ::benchmark::Counter(first_batch_ns / static_cast<double>(state.iterations()));
    state.counters["peak_arrow_memory_bytes"] =
        ::benchmark::Counter(static_cast<double>(peak_arrow_memory_bytes));
}

void BM_NimbleRead_FullScan(::benchmark::State& state) {
    RunReadBenchmark(state, FlatFixture(), FlatSchema(), /*predicate=*/nullptr,
                     /*selection_bitmap=*/std::nullopt, kReadBatchSize);
}

// A whole small file. The reader reads the tail of a file when it opens it and serves later reads
// from it, so read_bytes equals file_bytes and the case is dominated by opening the file.
void BM_NimbleRead_SmallFile(::benchmark::State& state) {
    RunReadBenchmark(state, SmallFlatFixture(), FlatSchema(), /*predicate=*/nullptr,
                     /*selection_bitmap=*/std::nullopt, kReadBatchSize,
                     RowExpectation{kSmallFileRows, kSmallFileRows});
}

// One column at a time. Nimble reads only the projected streams of each stripe, so this separates
// per-column decoding and IO from materializing the whole row.
void BM_NimbleRead_Projection(::benchmark::State& state, const char* column) {
    std::shared_ptr<arrow::Field> field = FlatSchema()->GetFieldByName(column);
    if (!field) {
        FailBenchmark(state, Status::Invalid("unknown projection column"));
        return;
    }
    RunReadBenchmark(state, FlatFixture(), arrow::schema({field}), /*predicate=*/nullptr,
                     /*selection_bitmap=*/std::nullopt, kReadBatchSize);
}

// arg: percentage of rows the predicate keeps. The `id` column is ordered, so the surviving rows
// form a prefix and chunk statistics discard every stripe past the threshold. Nimble has no page
// index: a stripe that may match is returned whole, so rows_read moves in steps of kStripeRows.
void BM_NimbleRead_Filtered(::benchmark::State& state) {
    const int64_t threshold = kRowsPerFile * state.range(0) / 100;
    // Bounding at the stripe grain rather than at kRowsPerFile is what makes a pruning regression
    // fail the case instead of quietly reading the whole file.
    const int64_t stripe_bound = ((threshold + kStripeRows - 1) / kStripeRows) * kStripeRows;
    std::shared_ptr<Predicate> predicate = PredicateBuilder::LessThan(
        /*field_index=*/0, /*field_name=*/"id", FieldType::BIGINT, Literal(threshold));
    RunReadBenchmark(state, FlatFixture(), FlatSchema(), predicate,
                     /*selection_bitmap=*/std::nullopt, kReadBatchSize,
                     RowExpectation{threshold, stripe_bound});
}

// arg: percentage of rows the predicate keeps, as in BM_NimbleRead_Filtered, on a file larger than
// the tail the reader reads when it opens it. keep_pct:100 is a full scan through the predicate
// path, the baseline read_bytes of keep_pct:1 is compared with.
void BM_NimbleRead_LargeFileFiltered(::benchmark::State& state) {
    const int64_t threshold = kLargeFileRows * state.range(0) / 100;
    const int64_t stripe_bound = ((threshold + kStripeRows - 1) / kStripeRows) * kStripeRows;
    std::shared_ptr<Predicate> predicate = PredicateBuilder::LessThan(
        /*field_index=*/0, /*field_name=*/"id", FieldType::BIGINT, Literal(threshold));
    RunReadBenchmark(state, LargeFlatFixture(), FlatSchema(), predicate,
                     /*selection_bitmap=*/std::nullopt, kReadBatchSize,
                     RowExpectation{threshold, stripe_bound});
}

// arg: distance between selected rows. The reader reads every stripe that holds a selected row
// and decodes only the selected rows of its flat columns, so selection is precise - rows_read
// equals selected_rows - and the decoding cost falls with the selection, while decompression and
// I/O only drop once a whole stripe holds no selected row. Strides up to 4096 are those of
// BM_ParquetRead_SkipHeavy; the largest leaves two of the four stripes unselected, which
// stripes_after_filter shows.
void BM_NimbleRead_SkipHeavy(::benchmark::State& state) {
    const int64_t stride = state.range(0);
    RoaringBitmap32 bitmap;
    for (int64_t row = 0; row < kRowsPerFile; row += stride) {
        bitmap.Add(static_cast<int32_t>(row));
    }
    const int64_t selected = bitmap.Cardinality();
    state.counters["selected_rows"] = ::benchmark::Counter(static_cast<double>(selected));
    RunReadBenchmark(state, FlatFixture(), FlatSchema(), /*predicate=*/nullptr, bitmap,
                     kReadBatchSize, RowExpectation{selected, selected});
}

// arg: whole stripes selected out of the four of the file, spread evenly: 1 selects the first,
// 2 the first and third, 4 all of them. The paired counterpart of BM_ParquetRead_GroupSelection,
// whose row groups are the same 25'000 rows: both formats then read the same groups and return the
// same rows, so their times compare the same work, unlike BM_NimbleRead_SkipHeavy, where Parquet
// returns the pages of the selected rows and Nimble the selected rows alone.
void BM_NimbleRead_GroupSelection(::benchmark::State& state) {
    const int64_t groups = state.range(0);
    constexpr int64_t kGroups = kRowsPerFile / kStripeRows;
    RoaringBitmap32 bitmap;
    for (int64_t group = 0; group < kGroups; ++group) {
        if ((group * groups) % kGroups != 0) {
            continue;
        }
        bitmap.AddRange(static_cast<int32_t>(group * kStripeRows),
                        static_cast<int32_t>((group + 1) * kStripeRows));
    }
    const int64_t selected = bitmap.Cardinality();
    state.counters["selected_rows"] = ::benchmark::Counter(static_cast<double>(selected));
    RunReadBenchmark(state, FlatFixture(), FlatSchema(), /*predicate=*/nullptr, bitmap,
                     kReadBatchSize, RowExpectation{selected, selected});
}

// arg: percentage of nulls, the read side of BM_NimbleWrite_Nulls: the Nullable encoding has to be
// decoded back into a validity bitmap and the non-null values scattered into place.
void BM_NimbleRead_Nulls(::benchmark::State& state) {
    RunReadBenchmark(state, NullableFlatFixture(state.range(0)), FlatSchema(),
                     /*predicate=*/nullptr, /*selection_bitmap=*/std::nullopt, kReadBatchSize);
}

// arg: string cardinality, the read side of BM_NimbleWrite_String. Dictionary-encoded chunks are
// decoded by looking every index up in the alphabet; the Trivial chunks at kRowsPerFile copy a
// lengths stream and a blob.
void BM_NimbleRead_String(::benchmark::State& state) {
    RunReadBenchmark(state, StringFixture(state.range(0)), StringSchema(), /*predicate=*/nullptr,
                     /*selection_bitmap=*/std::nullopt, kReadBatchSize);
}

// The read side of BM_NimbleWrite_Int64Shape: what each encoding costs to decode back into a flat
// BIGINT array.
void BM_NimbleRead_Int64Shape(::benchmark::State& state, const char* name, Int64Shape shape) {
    RunReadBenchmark(state, ShapedInt64Fixture(name, shape), Int64Schema(),
                     /*predicate=*/nullptr, /*selection_bitmap=*/std::nullopt, kReadBatchSize);
}

// The read side of BM_NimbleWrite_Compression: the same flat data, decompressed with each codec.
void BM_NimbleRead_Compression(::benchmark::State& state, const char* compression) {
    RunReadBenchmark(state, CompressedFlatFixture(compression), FlatSchema(),
                     /*predicate=*/nullptr, /*selection_bitmap=*/std::nullopt, kReadBatchSize);
}

// arg: decimal precision, the read side of BM_NimbleWrite_Decimal. Both precisions are a 64-bit
// integer stream widened back into a Decimal128Array.
void BM_NimbleRead_Decimal(::benchmark::State& state) {
    const auto precision = static_cast<int32_t>(state.range(0));
    RunReadBenchmark(state, DecimalFixture(precision), DecimalSchema(precision),
                     /*predicate=*/nullptr, /*selection_bitmap=*/std::nullopt, kReadBatchSize);
}

void BM_NimbleRead_Double(::benchmark::State& state) {
    RunReadBenchmark(state, DoubleFixture(), DoubleSchema(), /*predicate=*/nullptr,
                     /*selection_bitmap=*/std::nullopt, kReadBatchSize);
}

// arg: rows per NextBatch call. The reader decodes a stripe once and slices it, so at a fixed row
// count this isolates the per-batch fixed cost of NimbleFileBatchReader::NextBatch - the slice,
// offset normalization, read-schema alignment and the C export - from decoding.
void BM_NimbleRead_BatchSize(::benchmark::State& state) {
    RunReadBenchmark(state, FlatFixture(), FlatSchema(), /*predicate=*/nullptr,
                     /*selection_bitmap=*/std::nullopt, static_cast<int32_t>(state.range(0)));
}

// Each nested column costs lengths or validity streams a flat column does not pay.
void BM_NimbleRead_Nested(::benchmark::State& state, const char* column) {
    std::shared_ptr<arrow::Schema> full_schema = NestedSchema();
    std::shared_ptr<arrow::Schema> read_schema = full_schema;
    if (column != nullptr) {
        std::shared_ptr<arrow::Field> field = full_schema->GetFieldByName(column);
        if (!field) {
            FailBenchmark(state, Status::Invalid("unknown nested column"));
            return;
        }
        read_schema = arrow::schema({field});
    }
    RunReadBenchmark(state, NestedFixture(), read_schema, /*predicate=*/nullptr,
                     /*selection_bitmap=*/std::nullopt, kReadBatchSize);
}

}  // namespace

BENCHMARK(BM_NimbleWrite_Int64)->Unit(benchmark::kMillisecond)->UseRealTime();
BENCHMARK(BM_NimbleWrite_Double)->Unit(benchmark::kMillisecond)->UseRealTime();
BENCHMARK(BM_NimbleWrite_Boolean)->Unit(benchmark::kMillisecond)->UseRealTime();
BENCHMARK(BM_NimbleWrite_String)
    ->ArgName("cardinality")
    ->Arg(10)
    ->Arg(1000)
    ->Arg(kRowsPerFile)
    ->Unit(benchmark::kMillisecond)
    ->UseRealTime();
BENCHMARK_CAPTURE(BM_NimbleWrite_Int64Shape, constant, Int64Shape::kConstant)
    ->Unit(benchmark::kMillisecond)
    ->UseRealTime();
BENCHMARK_CAPTURE(BM_NimbleWrite_Int64Shape, runs, Int64Shape::kRuns)
    ->Unit(benchmark::kMillisecond)
    ->UseRealTime();
BENCHMARK_CAPTURE(BM_NimbleWrite_Int64Shape, dictionary, Int64Shape::kDictionary)
    ->Unit(benchmark::kMillisecond)
    ->UseRealTime();
BENCHMARK_CAPTURE(BM_NimbleWrite_Int64Shape, mainly_constant, Int64Shape::kMainlyConstant)
    ->Unit(benchmark::kMillisecond)
    ->UseRealTime();
BENCHMARK_CAPTURE(BM_NimbleWrite_Int64Shape, skewed, Int64Shape::kSkewed)
    ->Unit(benchmark::kMillisecond)
    ->UseRealTime();
BENCHMARK_CAPTURE(BM_NimbleWrite_Int64Shape, sequential, Int64Shape::kSequential)
    ->Unit(benchmark::kMillisecond)
    ->UseRealTime();
BENCHMARK_CAPTURE(BM_NimbleWrite_Int64Shape, random, Int64Shape::kRandom)
    ->Unit(benchmark::kMillisecond)
    ->UseRealTime();
BENCHMARK(BM_NimbleWrite_Decimal)
    ->ArgName("precision")
    ->Arg(9)
    ->Arg(18)
    ->Unit(benchmark::kMillisecond)
    ->UseRealTime();
BENCHMARK(BM_NimbleWrite_Struct)->Unit(benchmark::kMillisecond)->UseRealTime();
BENCHMARK(BM_NimbleWrite_List)->Unit(benchmark::kMillisecond)->UseRealTime();
BENCHMARK(BM_NimbleWrite_Map)
    ->ArgName("entries")
    ->Arg(3)
    ->Arg(5)
    ->Arg(10)
    ->Unit(benchmark::kMillisecond)
    ->UseRealTime();
BENCHMARK(BM_NimbleWrite_Nulls)
    ->ArgName("null_pct")
    ->Arg(0)
    ->Arg(20)
    ->Arg(50)
    ->Arg(70)
    ->Arg(100)
    ->Unit(benchmark::kMillisecond)
    ->UseRealTime();
BENCHMARK(BM_NimbleWrite_BatchSize)
    ->ArgName("rows_per_batch")
    ->Arg(100)
    ->Arg(1000)
    ->Arg(10000)
    ->Unit(benchmark::kMillisecond)
    ->UseRealTime();
BENCHMARK(BM_NimbleWrite_ColumnCount)
    ->ArgName("columns")
    ->Arg(1)
    ->Arg(5)
    ->Arg(10)
    ->Arg(20)
    ->Unit(benchmark::kMillisecond)
    ->UseRealTime();
BENCHMARK(BM_NimbleWrite_StripeRows)
    ->ArgName("stripe_rows")
    ->Arg(5000)
    ->Arg(25000)
    ->Arg(kRowsPerFile)
    ->Unit(benchmark::kMillisecond)
    ->UseRealTime();
// One flat batch buffers roughly 300 KiB, so 128 KiB cuts at every batch, 512 KiB at every second
// one, 2 MiB at every seventh, and the 64 MiB default never.
BENCHMARK(BM_NimbleWrite_StripeSize)
    ->ArgName("stripe_kib")
    ->Arg(128)
    ->Arg(512)
    ->Arg(2048)
    ->Arg(65536)
    ->Unit(benchmark::kMillisecond)
    ->UseRealTime();
BENCHMARK_CAPTURE(BM_NimbleWrite_Compression, none, "none")
    ->Unit(benchmark::kMillisecond)
    ->UseRealTime();
BENCHMARK_CAPTURE(BM_NimbleWrite_Compression, lz4, "lz4")
    ->Unit(benchmark::kMillisecond)
    ->UseRealTime();
BENCHMARK_CAPTURE(BM_NimbleWrite_Compression, zstd, "zstd")
    ->Unit(benchmark::kMillisecond)
    ->UseRealTime();

BENCHMARK(BM_NimbleRead_FullScan)->Unit(benchmark::kMillisecond)->UseRealTime();
BENCHMARK(BM_NimbleRead_SmallFile)->Unit(benchmark::kMicrosecond)->UseRealTime();
BENCHMARK_CAPTURE(BM_NimbleRead_Projection, id, "id")->Unit(benchmark::kMillisecond)->UseRealTime();
BENCHMARK_CAPTURE(BM_NimbleRead_Projection, name, "name")
    ->Unit(benchmark::kMillisecond)
    ->UseRealTime();
BENCHMARK_CAPTURE(BM_NimbleRead_Projection, amount, "amount")
    ->Unit(benchmark::kMillisecond)
    ->UseRealTime();
BENCHMARK(BM_NimbleRead_Filtered)
    ->ArgName("keep_pct")
    ->Arg(1)
    ->Arg(10)
    ->Arg(50)
    ->Unit(benchmark::kMillisecond)
    ->UseRealTime();
BENCHMARK(BM_NimbleRead_LargeFileFiltered)
    ->ArgName("keep_pct")
    ->Arg(1)
    ->Arg(100)
    ->Unit(benchmark::kMillisecond)
    ->UseRealTime();
BENCHMARK(BM_NimbleRead_GroupSelection)
    ->ArgName("groups")
    ->Arg(1)
    ->Arg(2)
    ->Arg(4)
    ->Unit(benchmark::kMillisecond)
    ->UseRealTime();
BENCHMARK(BM_NimbleRead_SkipHeavy)
    ->ArgName("stride")
    ->Arg(8)
    ->Arg(32)
    ->Arg(64)
    ->Arg(512)
    ->Arg(4096)
    ->Arg(50000)
    ->Unit(benchmark::kMillisecond)
    ->UseRealTime();
BENCHMARK(BM_NimbleRead_Nulls)
    ->ArgName("null_pct")
    ->Arg(0)
    ->Arg(20)
    ->Arg(50)
    ->Arg(70)
    ->Arg(100)
    ->Unit(benchmark::kMillisecond)
    ->UseRealTime();
// The same cardinality axis the write case uses, so the two halves line up point for point.
BENCHMARK(BM_NimbleRead_String)
    ->ArgName("cardinality")
    ->Arg(10)
    ->Arg(1000)
    ->Arg(kRowsPerFile)
    ->Unit(benchmark::kMillisecond)
    ->UseRealTime();
BENCHMARK_CAPTURE(BM_NimbleRead_Int64Shape, constant, "constant", Int64Shape::kConstant)
    ->Unit(benchmark::kMillisecond)
    ->UseRealTime();
BENCHMARK_CAPTURE(BM_NimbleRead_Int64Shape, runs, "runs", Int64Shape::kRuns)
    ->Unit(benchmark::kMillisecond)
    ->UseRealTime();
BENCHMARK_CAPTURE(BM_NimbleRead_Int64Shape, dictionary, "dictionary", Int64Shape::kDictionary)
    ->Unit(benchmark::kMillisecond)
    ->UseRealTime();
BENCHMARK_CAPTURE(BM_NimbleRead_Int64Shape, mainly_constant, "mainly_constant",
                  Int64Shape::kMainlyConstant)
    ->Unit(benchmark::kMillisecond)
    ->UseRealTime();
BENCHMARK_CAPTURE(BM_NimbleRead_Int64Shape, skewed, "skewed", Int64Shape::kSkewed)
    ->Unit(benchmark::kMillisecond)
    ->UseRealTime();
BENCHMARK_CAPTURE(BM_NimbleRead_Int64Shape, sequential, "sequential", Int64Shape::kSequential)
    ->Unit(benchmark::kMillisecond)
    ->UseRealTime();
BENCHMARK_CAPTURE(BM_NimbleRead_Int64Shape, random, "random", Int64Shape::kRandom)
    ->Unit(benchmark::kMillisecond)
    ->UseRealTime();
BENCHMARK_CAPTURE(BM_NimbleRead_Compression, none, "none")
    ->Unit(benchmark::kMillisecond)
    ->UseRealTime();
BENCHMARK_CAPTURE(BM_NimbleRead_Compression, lz4, "lz4")
    ->Unit(benchmark::kMillisecond)
    ->UseRealTime();
BENCHMARK_CAPTURE(BM_NimbleRead_Compression, zstd, "zstd")
    ->Unit(benchmark::kMillisecond)
    ->UseRealTime();
BENCHMARK(BM_NimbleRead_Decimal)
    ->ArgName("precision")
    ->Arg(9)
    ->Arg(18)
    ->Unit(benchmark::kMillisecond)
    ->UseRealTime();
BENCHMARK(BM_NimbleRead_Double)->Unit(benchmark::kMillisecond)->UseRealTime();
BENCHMARK(BM_NimbleRead_BatchSize)
    ->ArgName("batch_size")
    ->Arg(512)
    ->Arg(4096)
    ->Arg(16384)
    ->Unit(benchmark::kMillisecond)
    ->UseRealTime();
BENCHMARK_CAPTURE(BM_NimbleRead_Nested, info_struct, "info")
    ->Unit(benchmark::kMillisecond)
    ->UseRealTime();
BENCHMARK_CAPTURE(BM_NimbleRead_Nested, tags_list, "tags")
    ->Unit(benchmark::kMillisecond)
    ->UseRealTime();
BENCHMARK_CAPTURE(BM_NimbleRead_Nested, attrs_map, "attrs")
    ->Unit(benchmark::kMillisecond)
    ->UseRealTime();
BENCHMARK_CAPTURE(BM_NimbleRead_Nested, all_columns, nullptr)
    ->Unit(benchmark::kMillisecond)
    ->UseRealTime();

int main(int argc, char** argv) {
    ::benchmark::Initialize(&argc, argv);
    if (::benchmark::ReportUnrecognizedArguments(argc, argv)) {
        return 1;
    }
    ::benchmark::RunSpecifiedBenchmarks();
    // Delete temporary files before filesystem singletons (including IOHook) are destroyed.
    ReadFixtures().clear();
    ::benchmark::Shutdown();
    return g_failed.load() ? 1 : 0;
}
