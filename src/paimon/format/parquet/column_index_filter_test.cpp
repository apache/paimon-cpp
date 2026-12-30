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

#include "paimon/format/parquet/column_index_filter.h"

#include <cmath>
#include <cstdint>
#include <cstring>
#include <limits>
#include <map>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "arrow/api.h"
#include "arrow/c/abi.h"
#include "arrow/c/bridge.h"
#include "gtest/gtest.h"
#include "paimon/common/predicate/equal.h"
#include "paimon/common/predicate/in.h"
#include "paimon/common/predicate/leaf_predicate_impl.h"
#include "paimon/common/utils/arrow/arrow_input_stream_adapter.h"
#include "paimon/common/utils/arrow/mem_utils.h"
#include "paimon/data/decimal.h"
#include "paimon/defs.h"
#include "paimon/format/parquet/parquet_format_defs.h"
#include "paimon/format/parquet/parquet_format_writer.h"
#include "paimon/format/parquet/row_ranges.h"
#include "paimon/fs/file_system.h"
#include "paimon/memory/memory_pool.h"
#include "paimon/predicate/literal.h"
#include "paimon/predicate/predicate_builder.h"
#include "paimon/testing/utils/testharness.h"
#include "parquet/file_reader.h"

namespace paimon::parquet::test {

// =====================================================================
// RowRanges unit tests
// =====================================================================

class RowRangesTest : public ::testing::Test {
 protected:
    void SetUp() override {}
    void TearDown() override {}
};

TEST_F(RowRangesTest, TestCreateSingle) {
    RowRanges ranges = RowRanges::CreateSingle(100);
    EXPECT_FALSE(ranges.IsEmpty());
    EXPECT_EQ(100, ranges.RowCount());
    EXPECT_EQ(1, ranges.GetRanges().size());
    EXPECT_EQ(0, ranges.GetRanges()[0].from);
    EXPECT_EQ(99, ranges.GetRanges()[0].to);
}

TEST_F(RowRangesTest, TestCreateEmpty) {
    RowRanges ranges = RowRanges::CreateEmpty();
    EXPECT_TRUE(ranges.IsEmpty());
    EXPECT_EQ(0, ranges.RowCount());
    EXPECT_EQ(0, ranges.GetRanges().size());
}

TEST_F(RowRangesTest, TestAddRange) {
    RowRanges ranges;
    ranges.Add(RowRanges::Range(10, 20));
    EXPECT_FALSE(ranges.IsEmpty());
    EXPECT_EQ(11, ranges.RowCount());
    EXPECT_EQ(1, ranges.GetRanges().size());
}

TEST_F(RowRangesTest, TestAddOverlappingRanges) {
    RowRanges ranges;
    ranges.Add(RowRanges::Range(10, 20));
    ranges.Add(RowRanges::Range(15, 25));  // overlaps with [10, 20]
    EXPECT_EQ(1, ranges.GetRanges().size());
    EXPECT_EQ(10, ranges.GetRanges()[0].from);
    EXPECT_EQ(25, ranges.GetRanges()[0].to);
    EXPECT_EQ(16, ranges.RowCount());
}

TEST_F(RowRangesTest, TestAddAdjacentRanges) {
    RowRanges ranges;
    ranges.Add(RowRanges::Range(10, 20));
    ranges.Add(RowRanges::Range(21, 30));  // adjacent to [10, 20]
    EXPECT_EQ(1, ranges.GetRanges().size());
    EXPECT_EQ(10, ranges.GetRanges()[0].from);
    EXPECT_EQ(30, ranges.GetRanges()[0].to);
    EXPECT_EQ(21, ranges.RowCount());
}

TEST_F(RowRangesTest, TestAddNonOverlappingRanges) {
    RowRanges ranges;
    ranges.Add(RowRanges::Range(10, 20));
    ranges.Add(RowRanges::Range(30, 40));
    EXPECT_EQ(2, ranges.GetRanges().size());
    EXPECT_EQ(10, ranges.GetRanges()[0].from);
    EXPECT_EQ(20, ranges.GetRanges()[0].to);
    EXPECT_EQ(30, ranges.GetRanges()[1].from);
    EXPECT_EQ(40, ranges.GetRanges()[1].to);
    EXPECT_EQ(22, ranges.RowCount());
}

TEST_F(RowRangesTest, TestUnion) {
    RowRanges left;
    left.Add(RowRanges::Range(10, 20));
    left.Add(RowRanges::Range(40, 50));

    RowRanges right;
    right.Add(RowRanges::Range(15, 25));
    right.Add(RowRanges::Range(60, 70));

    RowRanges result = RowRanges::Union(left, right);
    EXPECT_EQ(3, result.GetRanges().size());
    EXPECT_EQ(10, result.GetRanges()[0].from);
    EXPECT_EQ(25, result.GetRanges()[0].to);
    EXPECT_EQ(40, result.GetRanges()[1].from);
    EXPECT_EQ(50, result.GetRanges()[1].to);
    EXPECT_EQ(60, result.GetRanges()[2].from);
    EXPECT_EQ(70, result.GetRanges()[2].to);
}

TEST_F(RowRangesTest, TestUnionWithOverlap) {
    RowRanges left;
    left.Add(RowRanges::Range(10, 30));

    RowRanges right;
    right.Add(RowRanges::Range(20, 40));

    RowRanges result = RowRanges::Union(left, right);
    EXPECT_EQ(1, result.GetRanges().size());
    EXPECT_EQ(10, result.GetRanges()[0].from);
    EXPECT_EQ(40, result.GetRanges()[0].to);
}

TEST_F(RowRangesTest, TestIntersection) {
    RowRanges left;
    left.Add(RowRanges::Range(10, 30));
    left.Add(RowRanges::Range(50, 70));

    RowRanges right;
    right.Add(RowRanges::Range(20, 40));
    right.Add(RowRanges::Range(60, 80));

    RowRanges result = RowRanges::Intersection(left, right);
    EXPECT_EQ(2, result.GetRanges().size());
    EXPECT_EQ(20, result.GetRanges()[0].from);
    EXPECT_EQ(30, result.GetRanges()[0].to);
    EXPECT_EQ(60, result.GetRanges()[1].from);
    EXPECT_EQ(70, result.GetRanges()[1].to);
}

TEST_F(RowRangesTest, TestIntersectionNoOverlap) {
    RowRanges left;
    left.Add(RowRanges::Range(10, 20));

    RowRanges right;
    right.Add(RowRanges::Range(30, 40));

    RowRanges result = RowRanges::Intersection(left, right);
    EXPECT_TRUE(result.IsEmpty());
}

TEST_F(RowRangesTest, TestIntersectionEmptyLeft) {
    RowRanges left = RowRanges::CreateEmpty();

    RowRanges right;
    right.Add(RowRanges::Range(10, 20));

    RowRanges result = RowRanges::Intersection(left, right);
    EXPECT_TRUE(result.IsEmpty());
}

TEST_F(RowRangesTest, TestIsOverlapping) {
    RowRanges ranges;
    ranges.Add(RowRanges::Range(10, 20));
    ranges.Add(RowRanges::Range(30, 40));

    EXPECT_TRUE(ranges.IsOverlapping(10, 20));
    EXPECT_TRUE(ranges.IsOverlapping(15, 25));
    EXPECT_TRUE(ranges.IsOverlapping(30, 40));
    EXPECT_FALSE(ranges.IsOverlapping(21, 29));
    EXPECT_FALSE(ranges.IsOverlapping(5, 9));
    EXPECT_FALSE(ranges.IsOverlapping(41, 50));
}

TEST_F(RowRangesTest, TestRowCount) {
    RowRanges ranges;
    ranges.Add(RowRanges::Range(0, 9));
    ranges.Add(RowRanges::Range(20, 29));
    EXPECT_EQ(20, ranges.RowCount());

    ranges.Add(RowRanges::Range(10, 19));  // Fill the gap
    EXPECT_EQ(30, ranges.RowCount());
}

TEST_F(RowRangesTest, TestToString) {
    RowRanges ranges;
    ranges.Add(RowRanges::Range(10, 20));
    ranges.Add(RowRanges::Range(30, 40));
    EXPECT_EQ("[[10, 20], [30, 40]]", ranges.ToString());
}

TEST_F(RowRangesTest, TestRangeOperations) {
    RowRanges::Range r1(10, 20);
    RowRanges::Range r2(30, 40);
    RowRanges::Range r3(15, 25);

    // r1 lies entirely before r2; r3 overlaps r1.
    EXPECT_TRUE(r1.to < r2.from);
    EXPECT_FALSE(r1.from > r2.to);
    EXPECT_FALSE(r1.to < r3.from);
    EXPECT_FALSE(r1.from > r3.to);
    EXPECT_EQ(11, r1.Count());
}

// =====================================================================
// ColumnIndexFilter integration tests
// =====================================================================

/// Test fixture that creates real Parquet files with page index for testing
/// ColumnIndexFilter::CalculateRowRanges end-to-end.
///
/// Data layout: 100 rows, 10 pages of 10 rows each.
///   Page 0: val [0, 9]
///   Page 1: val [10, 19]
///   ...
///   Page 9: val [90, 99]
class ColumnIndexFilterTest : public ::testing::Test {
 protected:
    void SetUp() override {
        pool_ = GetDefaultPool();
        arrow_pool_ = GetArrowPool(pool_);
        dir_ = paimon::test::UniqueTestDirectory::Create();
        ASSERT_TRUE(dir_);
        fs_ = dir_->GetFileSystem();

        // Write the test file once for all tests
        file_name_ = dir_->Str() + "/col_index_filter.parquet";
        auto data = MakeSequentialIntData(100);
        WriteTestFile(file_name_, data, /*write_batch_size=*/10, /*max_row_group_length=*/100);

        // Open as raw ParquetFileReader
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<InputStream> in, fs_->Open(file_name_));
        ASSERT_OK_AND_ASSIGN(int64_t length, in->Length());
        auto in_stream = std::make_shared<ArrowInputStreamAdapter>(in, length, arrow_pool_);
        parquet_reader_ = ::parquet::ParquetFileReader::Open(in_stream);
        ASSERT_TRUE(parquet_reader_);

        page_index_reader_ = parquet_reader_->GetPageIndexReader();
        ASSERT_TRUE(page_index_reader_);

        column_name_to_index_["val"] = 0;
        row_group_row_count_ = parquet_reader_->metadata()->RowGroup(0)->num_rows();
    }

    static std::shared_ptr<arrow::StructArray> MakeSequentialIntData(int32_t num_rows) {
        arrow::Int32Builder builder;
        EXPECT_TRUE(builder.Reserve(num_rows).ok());
        for (int32_t i = 0; i < num_rows; ++i) {
            builder.UnsafeAppend(i);
        }
        auto array = builder.Finish().ValueOrDie();
        auto field = arrow::field("val", arrow::int32());
        return arrow::StructArray::Make({array}, {field}).ValueOrDie();
    }

    void WriteTestFile(const std::string& file_name,
                       const std::shared_ptr<arrow::StructArray>& struct_array,
                       int32_t write_batch_size, int64_t max_row_group_length) {
        auto data_type = struct_array->struct_type();
        auto data_schema = arrow::schema(data_type->fields());
        auto data_arrow_array = std::make_unique<ArrowArray>();
        ASSERT_TRUE(arrow::ExportArray(*struct_array, data_arrow_array.get()).ok());
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<OutputStream> out,
                             fs_->Create(file_name, /*overwrite=*/false));
        ::parquet::WriterProperties::Builder wp_builder;
        wp_builder.write_batch_size(write_batch_size);
        wp_builder.max_row_group_length(max_row_group_length);
        wp_builder.disable_dictionary();
        wp_builder.enable_write_page_index();
        wp_builder.data_pagesize(1);
        auto writer_properties = wp_builder.build();
        ASSERT_OK_AND_ASSIGN(
            auto format_writer,
            ParquetFormatWriter::Create(out, data_schema, writer_properties,
                                        DEFAULT_PARQUET_WRITER_MAX_MEMORY_USE, arrow_pool_));
        ASSERT_OK(format_writer->AddBatch(data_arrow_array.get()));
        ASSERT_OK(format_writer->Finish());
        ASSERT_OK(out->Close());
    }

    Result<RowRanges> Filter(const std::shared_ptr<Predicate>& predicate) {
        return ColumnIndexFilter::CalculateRowRanges(
            predicate, page_index_reader_->RowGroup(0), column_name_to_index_,
            parquet_reader_->metadata()->schema(), row_group_row_count_);
    }

    std::shared_ptr<arrow::MemoryPool> arrow_pool_;
    std::shared_ptr<MemoryPool> pool_;
    std::shared_ptr<FileSystem> fs_;
    std::unique_ptr<paimon::test::UniqueTestDirectory> dir_;
    std::string file_name_;
    std::unique_ptr<::parquet::ParquetFileReader> parquet_reader_;
    std::shared_ptr<::parquet::PageIndexReader> page_index_reader_;
    std::map<std::string, int32_t> column_name_to_index_;
    int64_t row_group_row_count_ = 0;
};

// Supply optional or malformed statistics while keeping the real file's offset index.
class TestColumnIndex : public ::parquet::ColumnIndex {
 public:
    const std::vector<bool>& null_pages() const override {
        return null_pages_;
    }

    const std::vector<std::string>& encoded_min_values() const override {
        return min_values_;
    }

    const std::vector<std::string>& encoded_max_values() const override {
        return max_values_;
    }

    const std::vector<int64_t>& null_counts() const override {
        return null_counts_;
    }

    const std::vector<int32_t>& non_null_page_indices() const override {
        return non_null_pages_;
    }

    ::parquet::BoundaryOrder::type boundary_order() const override {
        return ::parquet::BoundaryOrder::Unordered;
    }
    bool has_null_counts() const override {
        return has_null_counts_;
    }

    bool has_definition_level_histograms() const override {
        return false;
    }

    bool has_repetition_level_histograms() const override {
        return false;
    }

    const std::vector<int64_t>& definition_level_histograms() const override {
        return empty_histogram_;
    }

    const std::vector<int64_t>& repetition_level_histograms() const override {
        return empty_histogram_;
    }

    std::vector<bool> null_pages_ = std::vector<bool>(10, false);
    std::vector<std::string> min_values_ = std::vector<std::string>(10, std::string(4, '\0'));
    std::vector<std::string> max_values_ = min_values_;
    std::vector<int64_t> null_counts_ = std::vector<int64_t>(10, 0);
    std::vector<int32_t> non_null_pages_{0, 1, 2, 3, 4, 5, 6, 7, 8, 9};
    bool has_null_counts_ = true;

 private:
    std::vector<int64_t> empty_histogram_;
};

class TestRowGroupPageIndexReader : public ::parquet::RowGroupPageIndexReader {
 public:
    TestRowGroupPageIndexReader(const std::shared_ptr<TestColumnIndex>& column_index,
                                const std::shared_ptr<::parquet::OffsetIndex>& offset_index)
        : column_index_(column_index), offset_index_(offset_index) {}

    std::shared_ptr<::parquet::ColumnIndex> GetColumnIndex(int32_t) override {
        return column_index_;
    }
    std::shared_ptr<::parquet::OffsetIndex> GetOffsetIndex(int32_t) override {
        offset_index_requested_ = true;
        return offset_index_;
    }

    bool offset_index_requested_ = false;

 private:
    std::shared_ptr<TestColumnIndex> column_index_;
    std::shared_ptr<::parquet::OffsetIndex> offset_index_;
};

TEST_F(ColumnIndexFilterTest, MissingColumnIndexSkipsOffsetIndex) {
    auto offset_index = page_index_reader_->RowGroup(0)->GetOffsetIndex(0);
    ASSERT_TRUE(offset_index);
    auto page_reader = std::make_shared<TestRowGroupPageIndexReader>(nullptr, offset_index);
    auto predicate = PredicateBuilder::Equal(0, "val", FieldType::INT, Literal(int32_t{42}));
    ASSERT_OK_AND_ASSIGN(auto ranges,
                         ColumnIndexFilter::CalculateRowRanges(
                             predicate, page_reader, column_name_to_index_,
                             parquet_reader_->metadata()->schema(), row_group_row_count_));
    ASSERT_EQ(row_group_row_count_, ranges.RowCount());
    ASSERT_FALSE(page_reader->offset_index_requested_);
}

TEST_F(ColumnIndexFilterTest, GeospatialColumnsIgnoreBinaryPageBounds) {
    using ::parquet::LogicalType;
    using ::parquet::Repetition;
    auto index = std::make_shared<TestColumnIndex>();
    index->null_pages_[0] = true;
    index->null_counts_[0] = 10;
    index->null_counts_[1] = 1;
    index->non_null_pages_.erase(index->non_null_pages_.begin());
    auto page_reader = std::make_shared<TestRowGroupPageIndexReader>(
        index, page_index_reader_->RowGroup(0)->GetOffsetIndex(0));
    auto comparison =
        PredicateBuilder::Equal(0, "val", FieldType::BINARY, Literal(FieldType::BINARY, "z", 1));
    const std::pair<FieldType, std::shared_ptr<const LogicalType>> types[] = {
        {FieldType::BINARY, LogicalType::None()},
        {FieldType::GEOMETRY, LogicalType::Geometry()},
        {FieldType::GEOGRAPHY, LogicalType::Geography()}};
    for (const auto& [type, logical] : types) {
        auto leaf = ::parquet::schema::PrimitiveNode::Make("val", Repetition::OPTIONAL, logical,
                                                           ::parquet::Type::BYTE_ARRAY);
        ::parquet::SchemaDescriptor schema;
        schema.Init(::parquet::schema::GroupNode::Make("root", Repetition::REQUIRED, {leaf}));
        ASSERT_OK_AND_ASSIGN(auto matches, ColumnIndexFilter::CalculateRowRanges(
                                               comparison, page_reader, column_name_to_index_,
                                               &schema, row_group_row_count_));
        ASSERT_EQ(matches.RowCount(), type == FieldType::BINARY ? 0 : row_group_row_count_);
        ASSERT_OK_AND_ASSIGN(matches, ColumnIndexFilter::CalculateRowRanges(
                                          PredicateBuilder::IsNull(0, "val", type), page_reader,
                                          column_name_to_index_, &schema, row_group_row_count_));
        ASSERT_EQ(matches.GetRanges().size(), 1u);
        ASSERT_EQ(matches.GetRanges()[0].from, 0);
        ASSERT_EQ(matches.GetRanges()[0].to, 19);
        ASSERT_OK_AND_ASSIGN(matches, ColumnIndexFilter::CalculateRowRanges(
                                          PredicateBuilder::IsNotNull(0, "val", type), page_reader,
                                          column_name_to_index_, &schema, row_group_row_count_));
        ASSERT_EQ(matches.GetRanges().size(), 1u);
        ASSERT_EQ(matches.GetRanges()[0].from, 10);
        ASSERT_EQ(matches.GetRanges()[0].to, row_group_row_count_ - 1);
    }
}

TEST_F(ColumnIndexFilterTest, InWithNullKeepsPagesWithPossibleNulls) {
    auto index = std::make_shared<TestColumnIndex>();
    index->null_pages_[0] = true;
    index->null_counts_[0] = 10;
    index->null_counts_[1] = 1;
    index->non_null_pages_.erase(index->non_null_pages_.begin());
    auto page_reader = std::make_shared<TestRowGroupPageIndexReader>(
        index, page_index_reader_->RowGroup(0)->GetOffsetIndex(0));
    auto predicate = PredicateBuilder::In(0, "val", FieldType::INT,
                                          {Literal(FieldType::INT), Literal(int32_t{999})});
    ASSERT_OK_AND_ASSIGN(auto ranges, ColumnIndexFilter::CalculateRowRanges(
                                          predicate, page_reader, column_name_to_index_,
                                          parquet_reader_->metadata()->schema(), 100));
    ASSERT_EQ(ranges.RowCount(), 20);
    ASSERT_EQ(ranges.GetRanges().size(), 1u);
    ASSERT_EQ(ranges.GetRanges()[0].from, 0);
    ASSERT_EQ(ranges.GetRanges()[0].to, 19);

    // Without null counts every non-null page may still contain nulls.
    index->has_null_counts_ = false;
    index->null_counts_.clear();
    ASSERT_OK_AND_ASSIGN(
        ranges, ColumnIndexFilter::CalculateRowRanges(predicate, page_reader, column_name_to_index_,
                                                      parquet_reader_->metadata()->schema(), 100));
    ASSERT_EQ(ranges.RowCount(), 100);
}

TEST_F(ColumnIndexFilterTest, InWithNaNKeepsPagesWithFiniteBounds) {
    const float nan = std::numeric_limits<float>::quiet_NaN();
    arrow::FloatBuilder floats;
    arrow::DoubleBuilder doubles;
    ASSERT_TRUE(floats.AppendValues({1.0f, nan}).ok());
    ASSERT_TRUE(doubles.AppendValues({1.0, static_cast<double>(nan)}).ok());
    auto data = arrow::StructArray::Make(
                    {floats.Finish().ValueOrDie(), doubles.Finish().ValueOrDie()},
                    {arrow::field("f", arrow::float32()), arrow::field("d", arrow::float64())})
                    .ValueOrDie();
    auto path = dir_->Str() + "/nan.parquet";
    WriteTestFile(path, data, /*write_batch_size=*/2, /*max_row_group_length=*/2);
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<InputStream> in, fs_->Open(path));
    ASSERT_OK_AND_ASSIGN(int64_t length, in->Length());
    auto reader = ::parquet::ParquetFileReader::Open(
        std::make_shared<ArrowInputStreamAdapter>(in, length, arrow_pool_));
    auto page_index = reader->GetPageIndexReader();
    ASSERT_TRUE(page_index);
    auto pages = page_index->RowGroup(0);
    ASSERT_TRUE(pages);
    const std::map<std::string, int32_t> columns = {{"f", 0}, {"d", 1}};
    auto filter = [&](const std::shared_ptr<Predicate>& predicate) {
        return ColumnIndexFilter::CalculateRowRanges(predicate, pages, columns,
                                                     reader->metadata()->schema(),
                                                     /*row_group_row_count=*/2);
    };
    for (const auto& [name, index] : columns) {
        const FieldType type = index == 0 ? FieldType::FLOAT : FieldType::DOUBLE;
        const Literal finite = index == 0 ? Literal(2.0f) : Literal(2.0);
        const Literal nan_literal = index == 0 ? Literal(nan) : Literal(static_cast<double>(nan));
        ASSERT_OK_AND_ASSIGN(auto finite_only,
                             filter(PredicateBuilder::In(index, name, type, {finite})));
        ASSERT_TRUE(finite_only.IsEmpty());
        ASSERT_OK_AND_ASSIGN(auto nan_only,
                             filter(PredicateBuilder::In(index, name, type, {nan_literal})));
        ASSERT_EQ(2, nan_only.RowCount());
        ASSERT_OK_AND_ASSIGN(
            auto mixed, filter(PredicateBuilder::In(index, name, type, {finite, nan_literal})));
        ASSERT_EQ(2, mixed.RowCount());
    }
}

TEST_F(ColumnIndexFilterTest, NotInWithNullRejectsEveryPage) {
    auto predicate = PredicateBuilder::NotIn(0, "val", FieldType::INT,
                                             {Literal(int32_t{55}), Literal(FieldType::INT)});
    ASSERT_OK_AND_ASSIGN(auto ranges, Filter(predicate));
    ASSERT_TRUE(ranges.IsEmpty());
}

TEST_F(ColumnIndexFilterTest, TruncatedIntegerBoundsKeepPages) {
    for (bool truncate_min : {true, false}) {
        SCOPED_TRACE(truncate_min);
        auto index = std::make_shared<TestColumnIndex>();
        auto& bounds = truncate_min ? index->min_values_ : index->max_values_;
        bounds.assign(10, std::string(3, '\0'));
        auto page_reader = std::make_shared<TestRowGroupPageIndexReader>(
            index, page_index_reader_->RowGroup(0)->GetOffsetIndex(0));
        auto predicate = PredicateBuilder::Equal(0, "val", FieldType::INT, Literal(int32_t{999}));
        ASSERT_OK_AND_ASSIGN(auto ranges, ColumnIndexFilter::CalculateRowRanges(
                                              predicate, page_reader, column_name_to_index_,
                                              parquet_reader_->metadata()->schema(), 100));
        ASSERT_EQ(ranges.RowCount(), 100);
    }
}

/// EQUAL: val = 55 → should match only page 5 (rows [50,59])
TEST_F(ColumnIndexFilterTest, EqualMatchSinglePage) {
    auto pred =
        PredicateBuilder::Equal(0, "val", FieldType::INT, Literal(static_cast<int32_t>(55)));
    ASSERT_OK_AND_ASSIGN(auto ranges, Filter(pred));
    EXPECT_FALSE(ranges.IsEmpty());
    // Page 5 covers rows [50, 59]
    EXPECT_EQ(10, ranges.RowCount());
    EXPECT_EQ(50, ranges.GetRanges()[0].from);
    EXPECT_EQ(59, ranges.GetRanges()[0].to);
}

/// EQUAL: val = 0 → should match page 0 (rows [0,9])
TEST_F(ColumnIndexFilterTest, EqualMatchFirstPage) {
    auto pred = PredicateBuilder::Equal(0, "val", FieldType::INT, Literal(static_cast<int32_t>(0)));
    ASSERT_OK_AND_ASSIGN(auto ranges, Filter(pred));
    EXPECT_FALSE(ranges.IsEmpty());
    EXPECT_EQ(10, ranges.RowCount());
    EXPECT_EQ(0, ranges.GetRanges()[0].from);
    EXPECT_EQ(9, ranges.GetRanges()[0].to);
}

/// EQUAL: val = 999 → should match no pages (value out of range)
TEST_F(ColumnIndexFilterTest, EqualNoMatch) {
    auto pred =
        PredicateBuilder::Equal(0, "val", FieldType::INT, Literal(static_cast<int32_t>(999)));
    ASSERT_OK_AND_ASSIGN(auto ranges, Filter(pred));
    EXPECT_TRUE(ranges.IsEmpty());
}

/// LESS_THAN: val < 25 → should match pages 0,1,2 (rows [0,29])
/// Page 0: [0,9], Page 1: [10,19], Page 2: [20,29] — page 2 has min=20 < 25
TEST_F(ColumnIndexFilterTest, LessThanMatchMultiplePages) {
    auto pred =
        PredicateBuilder::LessThan(0, "val", FieldType::INT, Literal(static_cast<int32_t>(25)));
    ASSERT_OK_AND_ASSIGN(auto ranges, Filter(pred));
    EXPECT_FALSE(ranges.IsEmpty());
    // Pages 0-2 match (min < 25)
    EXPECT_EQ(30, ranges.RowCount());
    EXPECT_EQ(0, ranges.GetRanges()[0].from);
    EXPECT_EQ(29, ranges.GetRanges()[0].to);
}

/// LESS_THAN: val < 0 → no pages match (min of page 0 is 0, which is not < 0)
TEST_F(ColumnIndexFilterTest, LessThanNoMatch) {
    auto pred =
        PredicateBuilder::LessThan(0, "val", FieldType::INT, Literal(static_cast<int32_t>(0)));
    ASSERT_OK_AND_ASSIGN(auto ranges, Filter(pred));
    EXPECT_TRUE(ranges.IsEmpty());
}

/// GREATER_THAN: val > 85 → should match pages 8,9
/// Page 8: max=89 > 85, Page 9: max=99 > 85
TEST_F(ColumnIndexFilterTest, GreaterThanMatchLastPages) {
    auto pred =
        PredicateBuilder::GreaterThan(0, "val", FieldType::INT, Literal(static_cast<int32_t>(85)));
    ASSERT_OK_AND_ASSIGN(auto ranges, Filter(pred));
    EXPECT_FALSE(ranges.IsEmpty());
    EXPECT_EQ(20, ranges.RowCount());
    EXPECT_EQ(80, ranges.GetRanges()[0].from);
    EXPECT_EQ(99, ranges.GetRanges()[0].to);
}

/// GREATER_THAN: val > 99 → no pages match
TEST_F(ColumnIndexFilterTest, GreaterThanNoMatch) {
    auto pred =
        PredicateBuilder::GreaterThan(0, "val", FieldType::INT, Literal(static_cast<int32_t>(99)));
    ASSERT_OK_AND_ASSIGN(auto ranges, Filter(pred));
    EXPECT_TRUE(ranges.IsEmpty());
}

/// LESS_OR_EQUAL: val <= 9 → page 0 only (max=9 <= 9, but page 1 min=10 > 9)
TEST_F(ColumnIndexFilterTest, LessOrEqualBoundary) {
    auto pred =
        PredicateBuilder::LessOrEqual(0, "val", FieldType::INT, Literal(static_cast<int32_t>(9)));
    ASSERT_OK_AND_ASSIGN(auto ranges, Filter(pred));
    EXPECT_EQ(10, ranges.RowCount());
    EXPECT_EQ(0, ranges.GetRanges()[0].from);
    EXPECT_EQ(9, ranges.GetRanges()[0].to);
}

/// GREATER_OR_EQUAL: val >= 90 → page 9 only
TEST_F(ColumnIndexFilterTest, GreaterOrEqualBoundary) {
    auto pred = PredicateBuilder::GreaterOrEqual(0, "val", FieldType::INT,
                                                 Literal(static_cast<int32_t>(90)));
    ASSERT_OK_AND_ASSIGN(auto ranges, Filter(pred));
    EXPECT_EQ(10, ranges.RowCount());
    EXPECT_EQ(90, ranges.GetRanges()[0].from);
    EXPECT_EQ(99, ranges.GetRanges()[0].to);
}

/// IN: val IN (5, 55, 95) → pages 0, 5, 9
TEST_F(ColumnIndexFilterTest, InMatchMultiplePages) {
    auto pred =
        PredicateBuilder::In(0, "val", FieldType::INT,
                             {Literal(static_cast<int32_t>(5)), Literal(static_cast<int32_t>(55)),
                              Literal(static_cast<int32_t>(95))});
    ASSERT_OK_AND_ASSIGN(auto ranges, Filter(pred));
    EXPECT_FALSE(ranges.IsEmpty());
    // Pages 0, 5, 9
    EXPECT_EQ(3, ranges.GetRanges().size());
    EXPECT_EQ(0, ranges.GetRanges()[0].from);
    EXPECT_EQ(9, ranges.GetRanges()[0].to);
    EXPECT_EQ(50, ranges.GetRanges()[1].from);
    EXPECT_EQ(59, ranges.GetRanges()[1].to);
    EXPECT_EQ(90, ranges.GetRanges()[2].from);
    EXPECT_EQ(99, ranges.GetRanges()[2].to);
}

/// IN: val IN (999) → no match
TEST_F(ColumnIndexFilterTest, InNoMatch) {
    auto pred =
        PredicateBuilder::In(0, "val", FieldType::INT, {Literal(static_cast<int32_t>(999))});
    ASSERT_OK_AND_ASSIGN(auto ranges, Filter(pred));
    EXPECT_TRUE(ranges.IsEmpty());
}

/// IS_NOT_NULL on non-nullable column → all pages match
TEST_F(ColumnIndexFilterTest, IsNotNullAllPages) {
    auto pred = PredicateBuilder::IsNotNull(0, "val", FieldType::INT);
    ASSERT_OK_AND_ASSIGN(auto ranges, Filter(pred));
    EXPECT_EQ(row_group_row_count_, ranges.RowCount());
}

/// AND: val >= 30 AND val < 50 → pages 3, 4
TEST_F(ColumnIndexFilterTest, AndCompound) {
    auto ge = PredicateBuilder::GreaterOrEqual(0, "val", FieldType::INT,
                                               Literal(static_cast<int32_t>(30)));
    auto lt =
        PredicateBuilder::LessThan(0, "val", FieldType::INT, Literal(static_cast<int32_t>(50)));
    ASSERT_OK_AND_ASSIGN(auto pred, PredicateBuilder::And({ge, lt}));
    ASSERT_OK_AND_ASSIGN(auto ranges, Filter(pred));
    EXPECT_EQ(20, ranges.RowCount());
    EXPECT_EQ(30, ranges.GetRanges()[0].from);
    EXPECT_EQ(49, ranges.GetRanges()[0].to);
}

/// OR: val < 10 OR val >= 90 → pages 0, 9
TEST_F(ColumnIndexFilterTest, OrCompound) {
    auto lt =
        PredicateBuilder::LessThan(0, "val", FieldType::INT, Literal(static_cast<int32_t>(10)));
    auto ge = PredicateBuilder::GreaterOrEqual(0, "val", FieldType::INT,
                                               Literal(static_cast<int32_t>(90)));
    ASSERT_OK_AND_ASSIGN(auto pred, PredicateBuilder::Or({lt, ge}));
    ASSERT_OK_AND_ASSIGN(auto ranges, Filter(pred));
    EXPECT_EQ(2, ranges.GetRanges().size());
    EXPECT_EQ(0, ranges.GetRanges()[0].from);
    EXPECT_EQ(9, ranges.GetRanges()[0].to);
    EXPECT_EQ(90, ranges.GetRanges()[1].from);
    EXPECT_EQ(99, ranges.GetRanges()[1].to);
}

TEST_F(ColumnIndexFilterTest, SignedZeroUsesJavaOrderForFloatingPointPages) {
    for (FieldType field_type : {FieldType::FLOAT, FieldType::DOUBLE}) {
        std::shared_ptr<arrow::Array> values;
        if (field_type == FieldType::FLOAT) {
            arrow::FloatBuilder builder;
            ASSERT_TRUE(builder.Reserve(30).ok());
            for (int32_t i = 0; i < 10; ++i) {
                builder.UnsafeAppend(-0.0f);
            }
            for (int32_t i = 0; i < 10; ++i) {
                builder.UnsafeAppend(0.0f);
            }
            for (int32_t i = 0; i < 10; ++i) {
                builder.UnsafeAppend(1.0f);
            }
            values = builder.Finish().ValueOrDie();
        } else {
            arrow::DoubleBuilder builder;
            ASSERT_TRUE(builder.Reserve(30).ok());
            for (int32_t i = 0; i < 10; ++i) {
                builder.UnsafeAppend(-0.0);
            }
            for (int32_t i = 0; i < 10; ++i) {
                builder.UnsafeAppend(0.0);
            }
            for (int32_t i = 0; i < 10; ++i) {
                builder.UnsafeAppend(1.0);
            }
            values = builder.Finish().ValueOrDie();
        }

        auto field = arrow::field(
            "value", field_type == FieldType::FLOAT ? arrow::float32() : arrow::float64());
        auto data = arrow::StructArray::Make({values}, {field}).ValueOrDie();
        std::string file_name =
            dir_->Str() + (field_type == FieldType::FLOAT ? "/float_signed_zero.parquet"
                                                          : "/double_signed_zero.parquet");
        WriteTestFile(file_name, data, /*write_batch_size=*/10,
                      /*max_row_group_length=*/30);

        ASSERT_OK_AND_ASSIGN(std::shared_ptr<InputStream> in, fs_->Open(file_name));
        ASSERT_OK_AND_ASSIGN(int64_t length, in->Length());
        auto in_stream = std::make_shared<ArrowInputStreamAdapter>(in, length, arrow_pool_);
        auto reader = ::parquet::ParquetFileReader::Open(in_stream);
        ASSERT_TRUE(reader);
        auto page_index_reader = reader->GetPageIndexReader();
        ASSERT_TRUE(page_index_reader);
        auto row_group_page_index = page_index_reader->RowGroup(0);
        ASSERT_TRUE(row_group_page_index);
        auto column_index = row_group_page_index->GetColumnIndex(0);
        ASSERT_TRUE(column_index);
        // Pages 0 and 1 contain only -0.0 and +0.0 respectively. Parquet normalizes both
        // zero-only page bounds to [-0.0, +0.0], so page pruning must remain a safe superset.
        ASSERT_EQ(3, column_index->encoded_min_values().size());
        ASSERT_EQ(3, column_index->encoded_max_values().size());
        for (int32_t page_index : {0, 1}) {
            if (field_type == FieldType::FLOAT) {
                float min_value;
                float max_value;
                std::memcpy(&min_value, column_index->encoded_min_values()[page_index].data(),
                            sizeof(float));
                std::memcpy(&max_value, column_index->encoded_max_values()[page_index].data(),
                            sizeof(float));
                ASSERT_TRUE(std::signbit(min_value));
                ASSERT_FALSE(std::signbit(max_value));
            } else {
                double min_value;
                double max_value;
                std::memcpy(&min_value, column_index->encoded_min_values()[page_index].data(),
                            sizeof(double));
                std::memcpy(&max_value, column_index->encoded_max_values()[page_index].data(),
                            sizeof(double));
                ASSERT_TRUE(std::signbit(min_value));
                ASSERT_FALSE(std::signbit(max_value));
            }
        }

        auto less_negative_zero = PredicateBuilder::LessThan(
            /*field_index=*/0, /*field_name=*/"value", field_type,
            field_type == FieldType::FLOAT ? Literal(-0.0f) : Literal(-0.0));
        ASSERT_OK_AND_ASSIGN(auto ranges, ColumnIndexFilter::CalculateRowRanges(
                                              less_negative_zero, page_index_reader->RowGroup(0),
                                              {{"value", 0}}, reader->metadata()->schema(),
                                              reader->metadata()->RowGroup(0)->num_rows()));
        ASSERT_TRUE(ranges.IsEmpty()) << "field type: " << static_cast<int32_t>(field_type);

        auto less_positive_zero = PredicateBuilder::LessThan(
            /*field_index=*/0, /*field_name=*/"value", field_type,
            field_type == FieldType::FLOAT ? Literal(0.0f) : Literal(0.0));
        ASSERT_OK_AND_ASSIGN(
            ranges, ColumnIndexFilter::CalculateRowRanges(
                        less_positive_zero, page_index_reader->RowGroup(0), {{"value", 0}},
                        reader->metadata()->schema(), reader->metadata()->RowGroup(0)->num_rows()));
        ASSERT_EQ(20, ranges.RowCount());
        ASSERT_EQ(1, ranges.GetRanges().size());
        ASSERT_EQ(0, ranges.GetRanges()[0].from);
        ASSERT_EQ(19, ranges.GetRanges()[0].to);

        auto greater_negative_zero = PredicateBuilder::GreaterThan(
            /*field_index=*/0, /*field_name=*/"value", field_type,
            field_type == FieldType::FLOAT ? Literal(-0.0f) : Literal(-0.0));
        ASSERT_OK_AND_ASSIGN(
            ranges, ColumnIndexFilter::CalculateRowRanges(
                        greater_negative_zero, page_index_reader->RowGroup(0), {{"value", 0}},
                        reader->metadata()->schema(), reader->metadata()->RowGroup(0)->num_rows()));
        ASSERT_EQ(30, ranges.RowCount());

        auto not_equal_negative_zero = PredicateBuilder::NotEqual(
            /*field_index=*/0, /*field_name=*/"value", field_type,
            field_type == FieldType::FLOAT ? Literal(-0.0f) : Literal(-0.0));
        ASSERT_OK_AND_ASSIGN(
            ranges, ColumnIndexFilter::CalculateRowRanges(
                        not_equal_negative_zero, page_index_reader->RowGroup(0), {{"value", 0}},
                        reader->metadata()->schema(), reader->metadata()->RowGroup(0)->num_rows()));
        ASSERT_EQ(30, ranges.RowCount());

        auto greater_finite = PredicateBuilder::GreaterThan(
            /*field_index=*/0, /*field_name=*/"value", field_type,
            field_type == FieldType::FLOAT ? Literal(2.0f) : Literal(2.0));
        ASSERT_OK_AND_ASSIGN(
            ranges, ColumnIndexFilter::CalculateRowRanges(
                        greater_finite, page_index_reader->RowGroup(0), {{"value", 0}},
                        reader->metadata()->schema(), reader->metadata()->RowGroup(0)->num_rows()));
        ASSERT_TRUE(ranges.IsEmpty());

        auto greater_between_pages = PredicateBuilder::GreaterThan(
            /*field_index=*/0, /*field_name=*/"value", field_type,
            field_type == FieldType::FLOAT ? Literal(0.5f) : Literal(0.5));
        ASSERT_OK_AND_ASSIGN(
            ranges, ColumnIndexFilter::CalculateRowRanges(
                        greater_between_pages, page_index_reader->RowGroup(0), {{"value", 0}},
                        reader->metadata()->schema(), reader->metadata()->RowGroup(0)->num_rows()));
        ASSERT_EQ(10, ranges.RowCount());
        ASSERT_EQ(1, ranges.GetRanges().size());
        ASSERT_EQ(20, ranges.GetRanges()[0].from);
        ASSERT_EQ(29, ranges.GetRanges()[0].to);

        auto equal_finite = PredicateBuilder::Equal(
            /*field_index=*/0, /*field_name=*/"value", field_type,
            field_type == FieldType::FLOAT ? Literal(2.0f) : Literal(2.0));
        ASSERT_OK_AND_ASSIGN(
            ranges, ColumnIndexFilter::CalculateRowRanges(
                        equal_finite, page_index_reader->RowGroup(0), {{"value", 0}},
                        reader->metadata()->schema(), reader->metadata()->RowGroup(0)->num_rows()));
        ASSERT_TRUE(ranges.IsEmpty());
    }
}

/// Arrow writes DECIMAL as FIXED_LEN_BYTE_ARRAY unless store_decimal_as_integer is set,
/// and those page bounds are big-endian two's complement. Precision 7-9 encodes into
/// exactly 4 bytes and precision 17-18 into exactly 8 bytes, so the encoded length alone
/// cannot tell them apart from INT32/INT64 decimals; decoding them little-endian turns
/// min 1.00 into 1,677,721,600 and prunes away pages that do match.
TEST_F(ColumnIndexFilterTest, DecimalFixedLenByteArrayPages) {
    // Page 0: 1.00, page 1: 10.00, page 2: 100.00 (10 rows each).
    constexpr int32_t kScale = 2;
    const std::vector<int64_t> page_unscaled_values = {100, 1000, 10000};

    for (int32_t precision : {9, 18}) {
        auto decimal_type = arrow::decimal128(precision, kScale);
        arrow::Decimal128Builder builder(decimal_type);
        for (int64_t unscaled : page_unscaled_values) {
            for (int32_t i = 0; i < 10; ++i) {
                ASSERT_TRUE(builder.Append(arrow::Decimal128(unscaled)).ok());
            }
        }
        std::shared_ptr<arrow::Array> values = builder.Finish().ValueOrDie();
        auto field = arrow::field("value", decimal_type);
        auto data = arrow::StructArray::Make({values}, {field}).ValueOrDie();

        std::string file_name =
            dir_->Str() + "/decimal_flba_p" + std::to_string(precision) + ".parquet";
        WriteTestFile(file_name, data, /*write_batch_size=*/10, /*max_row_group_length=*/30);

        ASSERT_OK_AND_ASSIGN(std::shared_ptr<InputStream> in, fs_->Open(file_name));
        ASSERT_OK_AND_ASSIGN(int64_t length, in->Length());
        auto in_stream = std::make_shared<ArrowInputStreamAdapter>(in, length, arrow_pool_);
        auto reader = ::parquet::ParquetFileReader::Open(in_stream);
        ASSERT_TRUE(reader);
        const auto* schema = reader->metadata()->schema();
        // The fix is only exercised if the writer really chose the byte-array encoding
        // with a length that collides with INT32 (precision 9) or INT64 (precision 18).
        ASSERT_EQ(::parquet::Type::FIXED_LEN_BYTE_ARRAY, schema->Column(0)->physical_type());
        ASSERT_EQ(precision == 9 ? 4 : 8, schema->Column(0)->type_length());

        auto page_index_reader = reader->GetPageIndexReader();
        ASSERT_TRUE(page_index_reader);
        auto row_group_page_index = page_index_reader->RowGroup(0);
        ASSERT_TRUE(row_group_page_index);
        auto column_index = row_group_page_index->GetColumnIndex(0);
        ASSERT_TRUE(column_index);
        ASSERT_EQ(3, column_index->encoded_min_values().size());

        int64_t row_count = reader->metadata()->RowGroup(0)->num_rows();
        auto filter = [&](const std::shared_ptr<Predicate>& predicate) {
            return ColumnIndexFilter::CalculateRowRanges(predicate, page_index_reader->RowGroup(0),
                                                         {{"value", 0}}, schema, row_count);
        };

        // value < 5.00 → only page 0 (rows [0, 9]).
        auto less_than = PredicateBuilder::LessThan(
            /*field_index=*/0, /*field_name=*/"value", FieldType::DECIMAL,
            Literal(Decimal(precision, kScale, 500)));
        ASSERT_OK_AND_ASSIGN(auto ranges, filter(less_than));
        ASSERT_EQ(1, ranges.GetRanges().size()) << "precision: " << precision;
        EXPECT_EQ(0, ranges.GetRanges()[0].from);
        EXPECT_EQ(9, ranges.GetRanges()[0].to);

        // value > 50.00 → only page 2 (rows [20, 29]).
        auto greater_than = PredicateBuilder::GreaterThan(
            /*field_index=*/0, /*field_name=*/"value", FieldType::DECIMAL,
            Literal(Decimal(precision, kScale, 5000)));
        ASSERT_OK_AND_ASSIGN(ranges, filter(greater_than));
        ASSERT_EQ(1, ranges.GetRanges().size()) << "precision: " << precision;
        EXPECT_EQ(20, ranges.GetRanges()[0].from);
        EXPECT_EQ(29, ranges.GetRanges()[0].to);

        // value = 10.00 → only page 1 (rows [10, 19]).
        auto equal = PredicateBuilder::Equal(
            /*field_index=*/0, /*field_name=*/"value", FieldType::DECIMAL,
            Literal(Decimal(precision, kScale, 1000)));
        ASSERT_OK_AND_ASSIGN(ranges, filter(equal));
        ASSERT_EQ(1, ranges.GetRanges().size()) << "precision: " << precision;
        EXPECT_EQ(10, ranges.GetRanges()[0].from);
        EXPECT_EQ(19, ranges.GetRanges()[0].to);

        // value > 1000.00 → no page matches.
        auto greater_than_all = PredicateBuilder::GreaterThan(
            /*field_index=*/0, /*field_name=*/"value", FieldType::DECIMAL,
            Literal(Decimal(precision, kScale, 100000)));
        ASSERT_OK_AND_ASSIGN(ranges, filter(greater_than_all));
        EXPECT_TRUE(ranges.IsEmpty()) << "precision: " << precision;
    }
}

/// Without a schema descriptor the physical type of a DECIMAL column is unknown, so no
/// page may be pruned on its statistics.
TEST_F(ColumnIndexFilterTest, DecimalWithoutSchemaKeepsAllPages) {
    auto decimal_type = arrow::decimal128(9, 2);
    arrow::Decimal128Builder builder(decimal_type);
    for (int64_t unscaled : {100, 1000, 10000}) {
        for (int32_t i = 0; i < 10; ++i) {
            ASSERT_TRUE(builder.Append(arrow::Decimal128(unscaled)).ok());
        }
    }
    std::shared_ptr<arrow::Array> values = builder.Finish().ValueOrDie();
    auto field = arrow::field("value", decimal_type);
    auto data = arrow::StructArray::Make({values}, {field}).ValueOrDie();

    std::string file_name = dir_->Str() + "/decimal_no_schema.parquet";
    WriteTestFile(file_name, data, /*write_batch_size=*/10, /*max_row_group_length=*/30);

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<InputStream> in, fs_->Open(file_name));
    ASSERT_OK_AND_ASSIGN(int64_t length, in->Length());
    auto in_stream = std::make_shared<ArrowInputStreamAdapter>(in, length, arrow_pool_);
    auto reader = ::parquet::ParquetFileReader::Open(in_stream);
    ASSERT_TRUE(reader);
    auto page_index_reader = reader->GetPageIndexReader();
    ASSERT_TRUE(page_index_reader);

    int64_t row_count = reader->metadata()->RowGroup(0)->num_rows();
    auto less_than = PredicateBuilder::LessThan(
        /*field_index=*/0, /*field_name=*/"value", FieldType::DECIMAL, Literal(Decimal(9, 2, 500)));
    ASSERT_OK_AND_ASSIGN(auto ranges, ColumnIndexFilter::CalculateRowRanges(
                                          less_than, page_index_reader->RowGroup(0), {{"value", 0}},
                                          /*schema=*/nullptr, row_count));
    EXPECT_EQ(row_count, ranges.RowCount());
}

TEST_F(ColumnIndexFilterTest, TimePages) {
    auto time_type = arrow::time32(arrow::TimeUnit::MILLI);
    arrow::Time32Builder builder(time_type, arrow::default_memory_pool());
    for (int32_t millis : {0, 45296123, 86399999}) {
        for (int32_t i = 0; i < 10; ++i) {
            ASSERT_TRUE(builder.Append(millis).ok());
        }
    }
    std::shared_ptr<arrow::Array> values = builder.Finish().ValueOrDie();
    auto data = arrow::StructArray::Make({values}, {arrow::field("value", time_type)}).ValueOrDie();
    std::string file_name = dir_->Str() + "/time.parquet";
    WriteTestFile(file_name, data, /*write_batch_size=*/10, /*max_row_group_length=*/30);

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<InputStream> in, fs_->Open(file_name));
    ASSERT_OK_AND_ASSIGN(int64_t length, in->Length());
    auto in_stream = std::make_shared<ArrowInputStreamAdapter>(in, length, arrow_pool_);
    auto reader = ::parquet::ParquetFileReader::Open(in_stream);
    ASSERT_TRUE(reader);
    auto page_index_reader = reader->GetPageIndexReader();
    ASSERT_TRUE(page_index_reader);
    int64_t row_count = reader->metadata()->RowGroup(0)->num_rows();
    auto filter = [&](const std::shared_ptr<Predicate>& predicate) {
        return ColumnIndexFilter::CalculateRowRanges(predicate, page_index_reader->RowGroup(0),
                                                     {{"value", 0}}, reader->metadata()->schema(),
                                                     row_count);
    };

    auto equal = PredicateBuilder::Equal(/*field_index=*/0, /*field_name=*/"value", FieldType::TIME,
                                         Literal(FieldType::TIME, 45296123));
    ASSERT_OK_AND_ASSIGN(auto ranges, filter(equal));
    ASSERT_EQ(1, ranges.GetRanges().size());
    EXPECT_EQ(10, ranges.GetRanges()[0].from);
    EXPECT_EQ(19, ranges.GetRanges()[0].to);

    auto less_than = PredicateBuilder::LessThan(/*field_index=*/0, /*field_name=*/"value",
                                                FieldType::TIME, Literal(FieldType::TIME, 1000));
    ASSERT_OK_AND_ASSIGN(ranges, filter(less_than));
    ASSERT_EQ(1, ranges.GetRanges().size());
    EXPECT_EQ(0, ranges.GetRanges()[0].from);
    EXPECT_EQ(9, ranges.GetRanges()[0].to);

    auto greater_or_equal =
        PredicateBuilder::GreaterOrEqual(/*field_index=*/0, /*field_name=*/"value", FieldType::TIME,
                                         Literal(FieldType::TIME, 86399999));
    ASSERT_OK_AND_ASSIGN(ranges, filter(greater_or_equal));
    ASSERT_EQ(1, ranges.GetRanges().size());
    EXPECT_EQ(20, ranges.GetRanges()[0].from);
    EXPECT_EQ(29, ranges.GetRanges()[0].to);
}

/// Predicates referencing fields absent from the data file are stripped upstream
/// by FieldMappingBuilder, so reaching ColumnIndexFilter with such a predicate is
/// a contract violation and surfaces as an error.
TEST_F(ColumnIndexFilterTest, UnknownColumnReturnsError) {
    auto pred = PredicateBuilder::Equal(0, "nonexistent", FieldType::INT,
                                        Literal(static_cast<int32_t>(42)));
    EXPECT_FALSE(Filter(pred).ok());
}

/// Null predicate → all rows
TEST_F(ColumnIndexFilterTest, NullPredicateReturnsAllRows) {
    ASSERT_OK_AND_ASSIGN(auto ranges, Filter(nullptr));
    EXPECT_EQ(row_group_row_count_, ranges.RowCount());
}

/// Predicates other than IsNull/IsNotNull are not allowed without a literal.
/// PredicateBuilder (public API) does not support constructing them without
/// a literal, so the filter should return an error for this invalid input.
TEST_F(ColumnIndexFilterTest, EmptyLiteralsReturnsError) {
    auto pred = std::make_shared<paimon::LeafPredicateImpl>(paimon::Equal::Instance(), 0, "val",
                                                            FieldType::INT, std::vector<Literal>());
    auto result = Filter(pred);
    EXPECT_FALSE(result.ok());
}

/// Empty literals for IN predicate — same rule applies: non-IS_NULL/IS_NOT_NULL
/// predicates without literals are invalid and should return an error.
TEST_F(ColumnIndexFilterTest, EmptyLiteralsInReturnsError) {
    auto pred = std::make_shared<paimon::LeafPredicateImpl>(paimon::In::Instance(), 0, "val",
                                                            FieldType::INT, std::vector<Literal>());
    auto result = Filter(pred);
    EXPECT_FALSE(result.ok());
}

}  // namespace paimon::parquet::test
