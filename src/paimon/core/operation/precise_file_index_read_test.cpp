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

#include "paimon/core/operation/precise_file_index_read.h"

#include <limits>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "arrow/api.h"
#include "arrow/c/bridge.h"
#include "arrow/ipc/json_simple.h"
#include "gtest/gtest.h"
#include "paimon/common/data/binary_row.h"
#include "paimon/common/file_index/bitmap/bitmap_file_index.h"
#include "paimon/common/file_index/bsi/bit_slice_index_bitmap_file_index.h"
#include "paimon/common/file_index/bsi/bit_slice_index_roaring_bitmap.h"
#include "paimon/common/index/index_reader_utils.h"
#include "paimon/common/index/index_result_utils.h"
#include "paimon/common/predicate/leaf_predicate_impl.h"
#include "paimon/common/types/data_field.h"
#include "paimon/core/deletionvectors/bitmap64_deletion_vector.h"
#include "paimon/core/deletionvectors/bitmap_deletion_vector.h"
#include "paimon/core/io/data_file_meta.h"
#include "paimon/core/io/data_file_path_factory.h"
#include "paimon/core/io/file_index_evaluator.h"
#include "paimon/core/manifest/file_source.h"
#include "paimon/core/operation/internal_read_context.h"
#include "paimon/core/operation/raw_file_split_read.h"
#include "paimon/core/schema/schema_manager.h"
#include "paimon/core/schema/table_schema.h"
#include "paimon/core/stats/simple_stats.h"
#include "paimon/core/table/source/topk_batch_reader.h"
#include "paimon/core/utils/field_mapping.h"
#include "paimon/core/utils/file_store_path_factory.h"
#include "paimon/data/timestamp.h"
#include "paimon/factories/factory_creator.h"
#include "paimon/file_index/file_index_result.h"
#include "paimon/fs/local/local_file_system.h"
#include "paimon/memory/bytes.h"
#include "paimon/memory/memory_pool.h"
#include "paimon/predicate/full_text_match.h"
#include "paimon/predicate/full_text_search.h"
#include "paimon/predicate/predicate_builder.h"
#include "paimon/predicate/vector_search.h"
#include "paimon/read_context.h"
#include "paimon/status.h"
#include "paimon/testing/mock/mock_search_file_index.h"
#include "paimon/testing/utils/binary_row_generator.h"
#include "paimon/testing/utils/counting_reader_file_system.h"
#include "paimon/testing/utils/read_result_collector.h"
#include "paimon/testing/utils/testharness.h"

namespace paimon::test {
namespace {

class TestScalarFileIndexReader : public FileIndexReader {
 public:
    explicit TestScalarFileIndexReader(std::shared_ptr<FileIndexResult> result)
        : result_(std::move(result)) {}

    ~TestScalarFileIndexReader() override {
        EXPECT_EQ(evaluate_count_, 1);
    }

    Result<std::shared_ptr<FileIndexResult>> Evaluate(const std::shared_ptr<LeafPredicate>&,
                                                      const RoaringBitmap32* candidates) override {
        ++evaluate_count_;
        return IndexResultUtils::FilterScalarResult(result_, candidates);
    }

 private:
    std::shared_ptr<FileIndexResult> result_;
    int32_t evaluate_count_ = 0;
};

class RecordingDoubleFunction final : public LeafFunction {
 public:
    RecordingDoubleFunction(const LeafFunction& function, std::vector<double>* evaluated)
        : function_(function), evaluated_(evaluated) {}

    Type GetType() const override {
        return function_.GetType();
    }

    std::string ToString() const override {
        return function_.ToString();
    }

    const LeafFunction* Negate() const override {
        return function_.Negate();
    }

    Result<std::vector<char>> Test(const arrow::Array& array, const std::vector<Literal>& literals,
                                   arrow::MemoryPool* pool) const override {
        const auto* values = dynamic_cast<const arrow::DoubleArray*>(&array);
        if (!values) {
            return Status::Invalid("Recording function expects a double field");
        }
        for (int64_t i = 0; i < values->length(); ++i) {
            evaluated_->push_back(values->Value(i));
        }
        return function_.Test(array, literals, pool);
    }

    Result<bool> Test(const Literal& value, const std::vector<Literal>& literals) const override {
        return function_.Test(value, literals);
    }

    Result<bool> Test(int64_t row_count, const Literal& min_value, const Literal& max_value,
                      const std::optional<int64_t>& null_count,
                      const std::vector<Literal>& literals) const override {
        return function_.Test(row_count, min_value, max_value, null_count, literals);
    }

 private:
    const LeafFunction& function_;
    std::vector<double>* evaluated_;
};

}  // namespace

class PreciseFileIndexReadTest : public ::testing::Test {
 protected:
    void SetUp() override {
        auto factory = std::make_unique<MockFullTextSearchFileIndexFactory>(statistics_);
        FactoryCreator::GetInstance()->Register(statistics_index_type_, factory.release());
    }

    void TearDown() override {
        FactoryCreator::GetInstance()->TEST_Unregister(statistics_index_type_);
    }

    static std::string SearchTablePath() {
        return GetDataDir() + "/orc/multi_partition_append_table.db/multi_partition_append_table";
    }

    std::shared_ptr<DataFileMeta> PrepareDataFile() const {
        return std::make_shared<DataFileMeta>(
            "data-01b6a930-6564-409b-b8f4-ed1307790d72-0.orc", /*file_size=*/575, /*row_count=*/3,
            /*min_key=*/BinaryRow::EmptyRow(), /*max_key=*/BinaryRow::EmptyRow(),
            /*key_stats=*/SimpleStats::EmptyStats(),
            BinaryRowGenerator::GenerateStats({std::string("Bob"), 10, 0, 12.1},
                                              {std::string("Tony"), 10, 0, 14.1}, {0, 0, 0, 0},
                                              pool_.get()),
            /*min_sequence_number=*/0, /*max_sequence_number=*/2, /*schema_id=*/0,
            /*level=*/0, /*extra_files=*/std::vector<std::optional<std::string>>(),
            /*creation_time=*/Timestamp(1728497439433ll, 0),
            /*delete_row_count=*/0, /*embedded_index=*/nullptr, FileSource::Append(),
            /*value_stats_cols=*/std::nullopt, /*external_path=*/std::nullopt,
            /*first_row_id=*/std::nullopt,
            /*write_cols=*/std::nullopt, /*column_max_sequence_numbers=*/std::nullopt);
    }

    Result<std::unique_ptr<RawFileSplitRead>> CreateSplitRead(
        const std::shared_ptr<ReadContext>& read_context,
        std::shared_ptr<TableSchema> table_schema = nullptr) const {
        if (!table_schema) {
            SchemaManager schema_manager(std::make_shared<LocalFileSystem>(),
                                         read_context->GetPath());
            PAIMON_ASSIGN_OR_RAISE(table_schema, schema_manager.ReadSchema(0));
        }
        auto options = table_schema->Options();
        for (const auto& [key, value] : read_context->GetOptions()) {
            options[key] = value;
        }
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<InternalReadContext> context,
                               InternalReadContext::Create(read_context, table_schema, options));
        const auto& core_options = context->GetCoreOptions();
        PAIMON_ASSIGN_OR_RAISE(
            std::shared_ptr<FileStorePathFactory> paths,
            FileStorePathFactory::Create(
                read_context->GetPath(), table_schema->LogicalArrowSchema(),
                table_schema->PartitionKeys(), core_options.GetPartitionDefaultName(), "orc",
                core_options.DataFilePrefix(), core_options.LegacyPartitionNameEnabled(), {}, {},
                core_options.IndexFileInDataFileDir(), {}, pool_));
        return std::make_unique<RawFileSplitRead>(paths, context, pool_,
                                                  read_context->GetExecutor());
    }

    Result<std::shared_ptr<arrow::ChunkedArray>> ReadWithFileIndex(
        const std::shared_ptr<ReadContext>& read_context, const std::shared_ptr<Bytes>& index,
        const RoaringBitmap32& deleted_rows = RoaringBitmap32(),
        std::shared_ptr<TableSchema> table_schema = nullptr,
        const std::optional<std::vector<Range>>& row_ranges = std::nullopt,
        std::shared_ptr<DeletionVector> deletion_vector = nullptr,
        const std::optional<int64_t>& row_count = std::nullopt) const {
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<RawFileSplitRead> split_read,
                               CreateSplitRead(read_context, std::move(table_schema)));
        auto file = PrepareDataFile();
        file->embedded_index = index;
        if (row_count) {
            file->row_count = *row_count;
        }
        const std::string bucket_path = SearchTablePath() + "/f1=10/f2=0/bucket-0";
        auto path_factory = std::make_shared<DataFilePathFactory>();
        PAIMON_RETURN_NOT_OK(path_factory->Init(bucket_path, "orc", "data-", nullptr));
        const auto& context = split_read->context_;
        PAIMON_ASSIGN_OR_RAISE(
            std::unique_ptr<FieldMappingBuilder> field_mapping_builder,
            FieldMappingBuilder::Create(context->GetReadSchemaPlan()->GetSourceSchema(),
                                        context->GetReadSchema(), context->GetPartitionKeys(),
                                        /*predicate=*/nullptr));
        const BinaryRow partition = BinaryRowGenerator::GenerateRow({10, 0}, pool_.get());
        PAIMON_ASSIGN_OR_RAISE(
            std::unique_ptr<PreciseFileIndexRead> precise_read,
            PreciseFileIndexRead::Create(*split_read, partition, file, context->GetReadSchema(),
                                         context->GetPredicate(), field_mapping_builder.get(),
                                         path_factory, {}));
        if (scalar_index_result_) {
            auto reader = std::make_shared<TestScalarFileIndexReader>(scalar_index_result_);
            precise_read->indexes_->field_readers_["f3"] = {std::move(reader)};
        }
        for (const auto& [field, reader] : window_scalar_readers_) {
            precise_read->indexes_->field_readers_[field].push_back(reader);
        }
        if (!deletion_vector) {
            deletion_vector = std::make_shared<BitmapDeletionVector>(deleted_rows);
        }
        DeletionVector::Factory dv_factory =
            [deletion_vector](const std::string&) -> Result<std::shared_ptr<DeletionVector>> {
            return deletion_vector;
        };
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<FileBatchReader> reader,
                               precise_read->CreateReader(dv_factory, row_ranges));
        if (!reader) {
            return std::shared_ptr<arrow::ChunkedArray>();
        }
        return ReadResultCollector::CollectResult(std::move(reader));
    }

    void CheckScalarScans(const std::shared_ptr<Predicate>& predicate,
                          const std::shared_ptr<Bytes>& index, const std::string& expected,
                          size_t scans) const {
        auto fs = std::make_shared<CountingReaderFileSystem>(".orc");
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<ReadContext> context,
                             ReadContextBuilder(SearchTablePath())
                                 .WithFileSystem(fs)
                                 .EnablePrefetch(false)
                                 .EnablePreciseFileIndexEvaluate(true)
                                 .SetReadFieldNames({"f0", "f3"})
                                 .SetPredicate(predicate)
                                 .Finish());
        ASSERT_OK_AND_ASSIGN(auto result, ReadWithFileIndex(context, index));
        if (expected == "[]") {
            ASSERT_FALSE(result);
            ASSERT_EQ(fs->counts->opens.load(), scans);
        } else {
            CheckSearchResult(
                result, {arrow::field("f0", arrow::utf8()), arrow::field("f3", arrow::float64())},
                expected);
            // One additional reader materializes the matching rows.
            ASSERT_EQ(fs->counts->opens.load(), scans + 1);
        }
    }

    Result<std::shared_ptr<arrow::ChunkedArray>> ReadQueryPredicate(
        const std::shared_ptr<Predicate>& predicate,
        const MockSearchFileIndex::QueryMatches& matches) const {
        PAIMON_ASSIGN_OR_RAISE(
            std::shared_ptr<Bytes> index,
            MockSearchFileIndex::MakeQueryIndex("f0", statistics_index_type_, matches, pool_));
        ReadContextBuilder builder(SearchTablePath());
        builder.SetReadFieldNames({"f0"}).SetPredicate(predicate).EnablePreciseFileIndexEvaluate(
            true);
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<ReadContext> context, builder.Finish());
        return ReadWithFileIndex(context, index);
    }

    static void CheckSearchResult(const std::shared_ptr<arrow::ChunkedArray>& actual,
                                  const arrow::FieldVector& fields, const std::string& json) {
        ASSERT_TRUE(actual);
        std::shared_ptr<arrow::ChunkedArray> expected;
        ASSERT_TRUE(arrow::ipc::internal::json::ChunkedArrayFromJSON(arrow::struct_(fields), {json},
                                                                     &expected)
                        .ok());
        ASSERT_TRUE(actual->Equals(expected)) << actual->ToString();
    }

    std::shared_ptr<FileIndexResult> scalar_index_result_;
    std::map<std::string, std::shared_ptr<FileIndexReader>> window_scalar_readers_;
    std::shared_ptr<MemoryPool> pool_ = GetDefaultPool();
    const std::string statistics_index_type_ = "precise-read-statistics-full-text";
    std::shared_ptr<MockSearchFileIndex::Statistics> statistics_ =
        std::make_shared<MockSearchFileIndex::Statistics>();
};

TEST_F(PreciseFileIndexReadTest, SearchSkipsRedundantCandidateFilters) {
    struct RecordingReader final : FileIndexReader {
        Result<std::shared_ptr<ScoredFileIndexResult>> VisitVectorSearch(
            const std::shared_ptr<VectorSearch>& search) override {
            pre_filter = search->pre_filter;
            return ScoredFileIndexResult::Create(RoaringBitmap32(), {}, /*is_exact=*/true);
        }
        Result<std::shared_ptr<ScoredFileIndexResult>> VisitFullTextSearch(
            const std::shared_ptr<FullTextSearch>& search) override {
            include_row_ids = search->include_row_ids;
            return ScoredFileIndexResult::Create(RoaringBitmap32(), {}, /*is_exact=*/true);
        }
        VectorSearch::PreFilter pre_filter;
        std::optional<RoaringBitmap64> include_row_ids;
    };
    auto reader = std::make_shared<RecordingReader>();
    auto rows = RoaringBitmap32::From({0, 1});
    auto vector = std::make_shared<VectorSearch>("f3", 1, std::vector<float>{1.0f}, nullptr,
                                                 nullptr, VectorSearch::DistanceType::EUCLIDEAN,
                                                 std::map<std::string, std::string>{});
    ASSERT_OK(IndexReaderUtils::Search(reader, vector, nullptr, rows, 2));
    ASSERT_FALSE(reader->pre_filter);
    vector->pre_filter = [](int64_t row) { return row != 1; };
    ASSERT_OK(IndexReaderUtils::Search(reader, vector, nullptr, rows, 3));
    ASSERT_TRUE(reader->pre_filter);
    ASSERT_TRUE(reader->pre_filter(0));
    ASSERT_FALSE(reader->pre_filter(1));
    ASSERT_FALSE(reader->pre_filter(2));

    auto text = std::make_shared<FullTextSearch>("f0", "all", 1);
    ASSERT_OK(IndexReaderUtils::Search(reader, nullptr, text, rows, 2));
    ASSERT_FALSE(reader->include_row_ids);
    ASSERT_OK(IndexReaderUtils::Search(reader, nullptr, text, rows, 3));
    ASSERT_EQ(reader->include_row_ids, RoaringBitmap64::From({0, 1}));
    text->include_row_ids = RoaringBitmap64::From({1, 2});
    ASSERT_OK(IndexReaderUtils::Search(reader, nullptr, text, rows, 3));
    ASSERT_EQ(reader->include_row_ids, RoaringBitmap64::From({1}));
    ASSERT_EQ(text->include_row_ids, RoaringBitmap64::From({1, 2}));
}

TEST_F(PreciseFileIndexReadTest, FullTextMatchPushesDownCandidates) {
    auto reader = std::make_shared<MockSearchFileIndexReader>(
        "f0", SearchIndexType::FULL_TEXT,
        MockSearchFileIndex::ScoredRows{{2, 0.9f}, {0, 0.8f}, {1, 0.7f}}, statistics_);
    auto match = std::make_shared<FullTextMatch>("f0", "all", RoaringBitmap64::From({0, 1}));
    auto candidates = RoaringBitmap32::From({0, 2});
    for (bool needs_scores : {false, true}) {
        ASSERT_OK_AND_ASSIGN(auto result_indexed, IndexReaderUtils::VisitFullTextMatch(
                                                      reader, match, candidates, needs_scores));
        ASSERT_OK_AND_ASSIGN(std::optional<RoaringBitmap32> rows,
                             IndexResultUtils::GetRows(result_indexed));
        auto scored = std::dynamic_pointer_cast<ScoredIndexResult<RoaringBitmap32>>(result_indexed);
        // Inspect the adapter result before the evaluator's final intersection.
        ASSERT_TRUE(rows);
        ASSERT_EQ(*rows, RoaringBitmap32::From({0}));
        if (needs_scores) {
            ASSERT_NE(scored, nullptr);
            ASSERT_EQ(scored->GetScores(), (std::vector<float>{0.8f}));
        } else {
            ASSERT_EQ(scored, nullptr);
        }
        ASSERT_EQ(*match->include_row_ids, RoaringBitmap64::From({0, 1}));
    }
    auto unrestricted = std::make_shared<FullTextMatch>("f0", "all", std::nullopt);
    ASSERT_OK_AND_ASSIGN(auto result_indexed, IndexReaderUtils::VisitFullTextMatch(
                                                  reader, unrestricted, candidates, true));
    ASSERT_OK_AND_ASSIGN(std::optional<RoaringBitmap32> rows,
                         IndexResultUtils::GetRows(result_indexed));
    auto scored = std::dynamic_pointer_cast<ScoredIndexResult<RoaringBitmap32>>(result_indexed);
    ASSERT_TRUE(rows);
    ASSERT_EQ(*rows, candidates);
    ASSERT_NE(scored, nullptr);
    ASSERT_EQ(scored->GetScores(), (std::vector<float>{0.8f, 0.9f}));
    ASSERT_FALSE(unrestricted->include_row_ids.has_value());
    ASSERT_OK_AND_ASSIGN(auto empty_indexed, IndexReaderUtils::VisitFullTextMatch(
                                                 reader, match, RoaringBitmap32(), true));
    ASSERT_OK_AND_ASSIGN(std::optional<RoaringBitmap32> empty_rows,
                         IndexResultUtils::GetRows(empty_indexed));
    auto empty_scored =
        std::dynamic_pointer_cast<ScoredIndexResult<RoaringBitmap32>>(empty_indexed);
    ASSERT_TRUE(empty_rows);
    ASSERT_TRUE(empty_rows->IsEmpty());
    ASSERT_NE(empty_scored, nullptr);
    ASSERT_TRUE(empty_scored->GetScores().empty());
}

TEST_F(PreciseFileIndexReadTest, ScansBothRangeBoundsOnce) {
    auto range =
        PredicateBuilder::Between(3, "f3", FieldType::DOUBLE, Literal(13.1), Literal(13.1));
    CheckScalarScans(range, nullptr, R"([["Emily",13.1]])", 1);
}

TEST_F(PreciseFileIndexReadTest, ScansNestedAndWithBetweenOnce) {
    auto range =
        PredicateBuilder::Between(3, "f3", FieldType::DOUBLE, Literal(13.0), Literal(15.0));
    auto name = PredicateBuilder::NotEqual(0, "f0", FieldType::STRING,
                                           Literal(FieldType::STRING, "Tony", 4));
    ASSERT_OK_AND_ASSIGN(auto predicate, PredicateBuilder::And({name, range}));
    CheckScalarScans(predicate, nullptr, R"([["Emily",13.1]])", 1);
}

TEST_F(PreciseFileIndexReadTest, ScansMultipleFieldsOnceAlongsideFullTextMatch) {
    ASSERT_OK_AND_ASSIGN(
        auto text, PredicateBuilder::FullTextMatch(0, FieldType::STRING,
                                                   std::make_shared<FullTextMatch>("f0", "match")));
    ASSERT_OK_AND_ASSIGN(auto index,
                         MockSearchFileIndex::MakeQueryIndex(
                             "f0", statistics_index_type_,
                             {{"match", {{{0, 0.2f}, {1, 0.5f}, {2, 0.8f}}, 0.5}}}, pool_));
    auto price = PredicateBuilder::GreaterThan(3, "f3", FieldType::DOUBLE, Literal(12.5));
    auto name = PredicateBuilder::NotEqual(0, "f0", FieldType::STRING,
                                           Literal(FieldType::STRING, "Tony", 4));
    ASSERT_OK_AND_ASSIGN(auto predicate, PredicateBuilder::And({price, text, name}));
    // The scalar conditions independently reject Bob and Tony.
    CheckScalarScans(predicate, index, R"([["Emily",13.1]])", 1);
    ASSERT_EQ(statistics_->executions.size(), 1u);

    // Removing Emily from the text matches must eliminate the last row.
    ASSERT_OK_AND_ASSIGN(index, MockSearchFileIndex::MakeQueryIndex(
                                    "f0", statistics_index_type_,
                                    {{"match", {{{0, 0.2f}, {2, 0.8f}}, 0.5}}}, pool_));
    CheckScalarScans(predicate, index, "[]", 1);
}

TEST_F(PreciseFileIndexReadTest, ScansOrBranchesSeparatelyAlongsideFullTextMatch) {
    auto low = PredicateBuilder::LessThan(3, "f3", FieldType::DOUBLE, Literal(13.0));
    auto high = PredicateBuilder::GreaterThan(3, "f3", FieldType::DOUBLE, Literal(14.0));
    ASSERT_OK_AND_ASSIGN(auto outside, PredicateBuilder::Or({low, high}));
    CheckScalarScans(outside, nullptr, R"([["Bob",12.1],["Tony",14.1]])", 2);

    ASSERT_OK_AND_ASSIGN(
        auto text, PredicateBuilder::FullTextMatch(0, FieldType::STRING,
                                                   std::make_shared<FullTextMatch>("f0", "match")));
    ASSERT_OK_AND_ASSIGN(
        auto index, MockSearchFileIndex::MakeQueryIndex("f0", statistics_index_type_,
                                                        {{"match", {{{1, 0.5f}}, 0.5}}}, pool_));
    auto bob =
        PredicateBuilder::Equal(0, "f0", FieldType::STRING, Literal(FieldType::STRING, "Bob", 3));
    ASSERT_OK_AND_ASSIGN(auto inner, PredicateBuilder::Or({text, high}));
    ASSERT_OK_AND_ASSIGN(auto predicate, PredicateBuilder::Or({bob, inner}));
    CheckScalarScans(predicate, index, R"([["Bob",12.1],["Emily",13.1],["Tony",14.1]])", 2);
}

TEST_F(PreciseFileIndexReadTest, AppliesPendingAndFiltersBeforeNestedOr) {
    auto bob =
        PredicateBuilder::Equal(0, "f0", FieldType::STRING, Literal(FieldType::STRING, "Bob", 3));
    auto high = PredicateBuilder::GreaterThan(3, "f3", FieldType::DOUBLE, Literal(14.0));
    ASSERT_OK_AND_ASSIGN(auto alternatives, PredicateBuilder::Or({bob, high}));

    // Discarding all rows should avoid opening a reader for the OR.
    auto none = PredicateBuilder::GreaterThan(3, "f3", FieldType::DOUBLE, Literal(100.0));
    ASSERT_OK_AND_ASSIGN(auto predicate, PredicateBuilder::And({none, alternatives}));
    CheckScalarScans(predicate, nullptr, "[]", 1);

    // An OR branch cannot bring Bob back after the first scalar scan excluded him.
    auto price = PredicateBuilder::GreaterThan(3, "f3", FieldType::DOUBLE, Literal(13.0));
    ASSERT_OK_AND_ASSIGN(predicate, PredicateBuilder::And({price, alternatives}));
    CheckScalarScans(predicate, nullptr, R"([["Tony",14.1]])", 3);
}

TEST_F(PreciseFileIndexReadTest, TestMixedPredicateNestedAndOrWithPartitionConstants) {
    const std::string first_query = R"({"match":{"query":"first"}})";
    const std::string second_query = R"({"match":{"query":"second"}})";
    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<Predicate> first,
        PredicateBuilder::FullTextMatch(0, FieldType::STRING,
                                        std::make_shared<FullTextMatch>("f0", first_query)));
    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<Predicate> second,
        PredicateBuilder::FullTextMatch(0, FieldType::STRING,
                                        std::make_shared<FullTextMatch>("f0", second_query)));
    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<Predicate> first_branch,
        PredicateBuilder::And(
            {first, PredicateBuilder::GreaterThan(3, "f3", FieldType::DOUBLE, Literal(12.5))}));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> second_branch,
                         PredicateBuilder::And({second, PredicateBuilder::Equal(
                                                            2, "f2", FieldType::INT, Literal(0))}));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> alternatives,
                         PredicateBuilder::Or({first_branch, second_branch}));
    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<Predicate> predicate,
        PredicateBuilder::And(
            {PredicateBuilder::Equal(1, "f1", FieldType::INT, Literal(10)), alternatives}));
    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<Bytes> index,
        MockSearchFileIndex::MakeQueryIndex(
            "f0", statistics_index_type_,
            {{first_query, {{{0, 0.2f}, {1, 0.4f}}, 0.2}}, {second_query, {{{2, 0.6f}}, 0.1}}},
            pool_));
    ReadContextBuilder builder(SearchTablePath());
    builder.EnablePreciseFileIndexEvaluate(true);
    builder.SetReadFieldNames({"f0", "f1", "f2", "f3"})
        .SetPredicate(predicate)
        .AddOption(Options::READ_BATCH_SIZE, "1");
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<ReadContext> context, builder.Finish());
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::ChunkedArray> result,
                         ReadWithFileIndex(context, index));
    CheckSearchResult(result,
                      {arrow::field("f0", arrow::utf8()), arrow::field("f1", arrow::int32()),
                       arrow::field("f2", arrow::int32()), arrow::field("f3", arrow::float64())},
                      R"([["Emily",10,0,13.1],["Tony",10,0,14.1]])");
    ASSERT_EQ(statistics_->executions.size(), 2);
    ASSERT_EQ(statistics_->executions[0].query, first_query);
    ASSERT_EQ(statistics_->executions[1].query, second_query);
    for (const auto& execution : statistics_->executions) {
        ASSERT_FALSE(execution.needs_scores);
    }
}

TEST_F(PreciseFileIndexReadTest, TestMixedPredicateReordersQueries) {
    const std::string wide_query = R"({"match":{"query":"wide"}})";
    const std::string narrow_query = R"({"match":{"query":"narrow"}})";
    auto wide_match =
        std::make_shared<FullTextMatch>("f0", wide_query, RoaringBitmap64::From({1, 2}));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> wide,
                         PredicateBuilder::FullTextMatch(0, FieldType::STRING, wide_match));
    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<Predicate> narrow,
        PredicateBuilder::FullTextMatch(0, FieldType::STRING,
                                        std::make_shared<FullTextMatch>("f0", narrow_query)));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> predicate,
                         PredicateBuilder::And({wide, narrow,
                                                PredicateBuilder::GreaterThan(
                                                    1, "f3", FieldType::DOUBLE, Literal(12.0))}));
    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<Bytes> index,
        MockSearchFileIndex::MakeQueryIndex("f0", statistics_index_type_,
                                            {{wide_query, {{{0, 0.1f}, {1, 0.2f}, {2, 0.3f}}, 0.9}},
                                             {narrow_query, {{{0, 0.4f}, {2, 0.5f}}, 0.1}}},
                                            pool_));
    ReadContextBuilder builder(SearchTablePath());
    builder.EnablePreciseFileIndexEvaluate(true);
    builder.SetReadFieldNames({"f0", "f3"}).SetPredicate(predicate);
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<ReadContext> context, builder.Finish());
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::ChunkedArray> result,
                         ReadWithFileIndex(context, index));
    CheckSearchResult(result,
                      {arrow::field("f0", arrow::utf8()), arrow::field("f3", arrow::float64())},
                      R"([["Tony",14.1]])");
    ASSERT_EQ(statistics_->executions.size(), 2);
    ASSERT_EQ(statistics_->executions[0].query, narrow_query);
    ASSERT_EQ(statistics_->executions[1].query, wide_query);
    ASSERT_EQ(wide_match->include_row_ids, RoaringBitmap64::From({1, 2}));
}

TEST_F(PreciseFileIndexReadTest, TestMixedPredicateSelectivityOrder) {
    const std::vector<std::string> queries = {
        R"({"match":{"query":"a"}})", R"({"match":{"query":"b"}})", R"({"match":{"query":"c"}})",
        R"({"match":{"query":"d"}})", R"({"match":{"query":"e"}})"};
    std::vector<std::shared_ptr<Predicate>> leaves;
    for (const auto& query : queries) {
        ASSERT_OK_AND_ASSIGN(
            std::shared_ptr<Predicate> leaf,
            PredicateBuilder::FullTextMatch(0, FieldType::STRING,
                                            std::make_shared<FullTextMatch>("f0", query)));
        leaves.push_back(leaf);
    }
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> predicate, PredicateBuilder::And(leaves));
    struct Case {
        std::vector<std::optional<double>> estimates;
        std::vector<int32_t> order;
    };
    const std::vector<Case> cases = {
        {{std::nullopt, 0.8, 0.2, 0.2, std::nullopt}, {2, 3, 1, 0, 4}},
        {{std::nullopt, std::nullopt, std::nullopt, std::nullopt, std::nullopt}, {0, 1, 2, 3, 4}},
        {{std::numeric_limits<double>::quiet_NaN(), -0.1, 1.1, 0.5,
          std::numeric_limits<double>::infinity()},
         {3, 0, 1, 2, 4}}};
    for (const auto& test_case : cases) {
        MockSearchFileIndex::QueryMatches matches;
        for (size_t i = 0; i < queries.size(); ++i) {
            matches.emplace(queries[i],
                            MockSearchFileIndex::QueryResult{{{0, 0.1f}, {1, 0.2f}, {2, 0.3f}},
                                                             test_case.estimates[i]});
        }
        statistics_->executions.clear();
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::ChunkedArray> result,
                             ReadQueryPredicate(predicate, matches));
        CheckSearchResult(result, {arrow::field("f0", arrow::utf8())},
                          R"([["Bob"],["Emily"],["Tony"]])");
        ASSERT_EQ(statistics_->executions.size(), queries.size());
        for (size_t i = 0; i < queries.size(); ++i) {
            ASSERT_EQ(statistics_->executions[i].query, queries[test_case.order[i]]);
        }
    }
}

TEST_F(PreciseFileIndexReadTest, TestMixedPredicateZeroEstimateOnlyChangesOrder) {
    const std::string a_query = R"({"match":{"query":"a"}})";
    const std::string b_query = R"({"match":{"query":"b"}})";
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> a,
                         PredicateBuilder::FullTextMatch(
                             0, FieldType::STRING, std::make_shared<FullTextMatch>("f0", a_query)));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> b,
                         PredicateBuilder::FullTextMatch(
                             0, FieldType::STRING, std::make_shared<FullTextMatch>("f0", b_query)));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> predicate, PredicateBuilder::And({a, b}));
    for (bool a_first : {true, false}) {
        MockSearchFileIndex::QueryMatches matches = {
            {a_query, {{{0, 0.1f}, {1, 0.2f}}, a_first ? 0.0 : 0.9}},
            {b_query, {{{1, 0.3f}, {2, 0.4f}}, a_first ? 0.9 : 0.0}}};
        statistics_->executions.clear();
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::ChunkedArray> result,
                             ReadQueryPredicate(predicate, matches));
        CheckSearchResult(result, {arrow::field("f0", arrow::utf8())}, R"([["Emily"]])");
        ASSERT_EQ(statistics_->executions.size(), 2);
        ASSERT_EQ(statistics_->executions[0].query, a_first ? a_query : b_query);
        ASSERT_EQ(statistics_->executions[1].query, a_first ? b_query : a_query);
    }
}

TEST_F(PreciseFileIndexReadTest, TestMixedPredicateCompoundSelectivity) {
    const std::string a_query = R"({"match":{"query":"a"}})";
    const std::string b_query = R"({"match":{"query":"b"}})";
    const std::string c_query = R"({"match":{"query":"c"}})";
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> a,
                         PredicateBuilder::FullTextMatch(
                             0, FieldType::STRING, std::make_shared<FullTextMatch>("f0", a_query)));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> b,
                         PredicateBuilder::FullTextMatch(
                             0, FieldType::STRING, std::make_shared<FullTextMatch>("f0", b_query)));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> c,
                         PredicateBuilder::FullTextMatch(
                             0, FieldType::STRING, std::make_shared<FullTextMatch>("f0", c_query)));
    struct Case {
        bool inner_and;
        std::optional<double> a_estimate;
        std::optional<double> b_estimate;
        double c_estimate;
        std::vector<std::string> order;
    };
    const std::vector<Case> cases = {
        {true, 0.2, 0.3, 0.1, {c_query, a_query, b_query}},
        {true, 0.2, 0.3, 0.4, {a_query, b_query, c_query}},
        // Nested ANDs are flattened before sorting, so known estimates precede unknown ones.
        {true, 0.2, std::nullopt, 0.3, {a_query, c_query, b_query}},
        {true, std::nullopt, 0.2, 0.3, {b_query, c_query, a_query}},
        {true, std::nullopt, std::nullopt, 0.3, {c_query, a_query, b_query}},
        {true, 0.0, std::nullopt, 0.1, {a_query, c_query, b_query}},
        {false, 0.2, 0.3, 0.6, {a_query, b_query, c_query}},
        {false, 0.6, 0.8, 1.0, {a_query, b_query, c_query}},
        {false, 0.2, std::nullopt, 0.6, {c_query, a_query, b_query}},
        {false, std::nullopt, 0.2, 0.6, {c_query, a_query, b_query}},
        {false, std::nullopt, std::nullopt, 0.6, {c_query, a_query, b_query}}};
    for (const auto& test_case : cases) {
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> inner, test_case.inner_and
                                                                   ? PredicateBuilder::And({a, b})
                                                                   : PredicateBuilder::Or({a, b}));
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> predicate,
                             PredicateBuilder::And({inner, c}));
        MockSearchFileIndex::QueryMatches matches = {
            {a_query, {{{0, 0.1f}, {1, 0.2f}}, test_case.a_estimate}},
            {b_query, {{{1, 0.3f}, {2, 0.4f}}, test_case.b_estimate}},
            {c_query, {{{0, 0.5f}, {1, 0.6f}, {2, 0.7f}}, test_case.c_estimate}}};
        statistics_->executions.clear();
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::ChunkedArray> result,
                             ReadQueryPredicate(predicate, matches));
        CheckSearchResult(
            result, {arrow::field("f0", arrow::utf8())},
            test_case.inner_and ? R"([["Emily"]])" : R"([["Bob"],["Emily"],["Tony"]])");
        ASSERT_EQ(statistics_->executions.size(), 3);
        for (size_t i = 0; i < test_case.order.size(); ++i) {
            ASSERT_EQ(statistics_->executions[i].query, test_case.order[i]);
        }
    }
}

TEST_F(PreciseFileIndexReadTest, TestMixedPredicateEmptyRowsShortCircuitExecution) {
    const std::string empty_query = R"({"match":{"query":"empty"}})";
    const std::string all_query = R"({"match":{"query":"all"}})";
    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<Predicate> empty,
        PredicateBuilder::FullTextMatch(0, FieldType::STRING,
                                        std::make_shared<FullTextMatch>("f0", empty_query)));
    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<Predicate> all,
        PredicateBuilder::FullTextMatch(0, FieldType::STRING,
                                        std::make_shared<FullTextMatch>("f0", all_query)));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> predicate, PredicateBuilder::And({empty, all}));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Bytes> index,
                         MockSearchFileIndex::MakeQueryIndex(
                             "f0", statistics_index_type_,
                             {{empty_query, {{}, std::nullopt}},
                              {all_query, {{{0, 0.1f}, {1, 0.2f}, {2, 0.3f}}, std::nullopt}}},
                             pool_));
    ReadContextBuilder builder(SearchTablePath());
    builder.EnablePreciseFileIndexEvaluate(true);
    builder.SetReadFieldNames({"f0"}).SetPredicate(predicate);
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<ReadContext> context, builder.Finish());
    for (bool all_deleted : {false, true}) {
        statistics_->executions.clear();
        ASSERT_OK_AND_ASSIGN(
            std::shared_ptr<arrow::ChunkedArray> result,
            ReadWithFileIndex(context, index,
                              all_deleted ? RoaringBitmap32::From({0, 1, 2}) : RoaringBitmap32()));
        ASSERT_TRUE(!result || result->length() == 0);
        ASSERT_EQ(statistics_->executions.size(), all_deleted ? 0 : 1);
        if (!all_deleted) {
            ASSERT_EQ(statistics_->executions[0].query, empty_query);
        }
    }
}

TEST_F(PreciseFileIndexReadTest, TestMixedPredicateOrEvaluatesAllBranches) {
    const std::string all_query = R"({"match":{"query":"all"}})";
    const std::string one_query = R"({"match":{"query":"one"}})";
    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<Predicate> all,
        PredicateBuilder::FullTextMatch(0, FieldType::STRING,
                                        std::make_shared<FullTextMatch>("f0", all_query)));
    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<Predicate> one,
        PredicateBuilder::FullTextMatch(0, FieldType::STRING,
                                        std::make_shared<FullTextMatch>("f0", one_query)));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> predicate, PredicateBuilder::Or({all, one}));
    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<arrow::ChunkedArray> result,
        ReadQueryPredicate(predicate, {{all_query, {{{0, 0.1f}, {1, 0.2f}, {2, 0.3f}}, 0.9}},
                                       {one_query, {{{1, 0.4f}}, 0.1}}}));
    CheckSearchResult(result, {arrow::field("f0", arrow::utf8())},
                      R"([["Bob"],["Emily"],["Tony"]])");
    ASSERT_EQ(statistics_->executions.size(), 2);
    ASSERT_EQ(statistics_->executions[0].query, all_query);
    ASSERT_EQ(statistics_->executions[1].query, one_query);
}

TEST_F(PreciseFileIndexReadTest, TestMixedPredicateIndexedLeafSkipsUnselectedScalarBatches) {
    const std::string query = R"({"match":{"query":"selected"}})";
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> indexed,
                         PredicateBuilder::FullTextMatch(
                             0, FieldType::STRING, std::make_shared<FullTextMatch>("f0", query)));
    auto scalar = std::dynamic_pointer_cast<LeafPredicateImpl>(
        PredicateBuilder::GreaterThan(1, "f3", FieldType::DOUBLE, Literal(13.0)));
    ASSERT_TRUE(scalar);
    std::vector<double> evaluated;
    RecordingDoubleFunction scalar_function(scalar->GetLeafFunction(), &evaluated);
    auto unindexed = std::make_shared<LeafPredicateImpl>(
        scalar_function, scalar->FieldIndex(), scalar->FieldName(), scalar->GetFieldType(),
        scalar->Literals());
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> predicate,
                         PredicateBuilder::And({unindexed, indexed}));
    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<Bytes> index,
        MockSearchFileIndex::MakeQueryIndex("f0", statistics_index_type_,
                                            {{query, {{{0, 0.25f}, {2, 0.75f}}, 0.1}}}, pool_));
    ReadContextBuilder builder(SearchTablePath());
    builder.EnablePreciseFileIndexEvaluate(true);
    // Single-row batches let bitmap selection skip the unselected scalar evaluation batch.
    builder.SetReadFieldNames({"f0", "f3"})
        .SetPredicate(predicate)
        .AddOption(Options::READ_BATCH_SIZE, "1");
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<ReadContext> context, builder.Finish());
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::ChunkedArray> result,
                         ReadWithFileIndex(context, index));
    CheckSearchResult(result,
                      {arrow::field("f0", arrow::utf8()), arrow::field("f3", arrow::float64())},
                      R"([["Tony",14.1]])");
    ASSERT_EQ(evaluated, std::vector<double>({12.1, 14.1}));
    ASSERT_EQ(statistics_->executions.size(), 1);
}

TEST_F(PreciseFileIndexReadTest, TestMixedPredicateRechecksScalarIndexCandidates) {
    scalar_index_result_ = std::make_shared<BitmapIndexResult>(
        []() -> Result<RoaringBitmap32> { return RoaringBitmap32::From({0, 1}); },
        /*is_exact=*/false);
    auto field = arrow::field("f3", arrow::float64());
    ASSERT_OK_AND_ASSIGN(auto writer, BitmapFileIndexWriter::Create(field, {}, pool_));
    // Include Bob as a false positive: the data file contains 12.1 for row 0.
    auto indexed_values = arrow::ipc::internal::json::ArrayFromJSON(arrow::struct_({field}),
                                                                    R"([[13.1], [13.1], [14.1]])");
    ASSERT_TRUE(indexed_values.ok()) << indexed_values.status().ToString();
    ::ArrowArray c_array;
    ASSERT_TRUE(arrow::ExportArray(*indexed_values.ValueUnsafe(), &c_array).ok());
    ASSERT_OK(writer->AddBatch(&c_array));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Bytes> scalar_payload, writer->SerializedBytes());

    const std::string query = R"({"match":{"query":"all"}})";
    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<Bytes> text_payload,
        MockSearchFileIndex::MakeQueryPayload(
            {{query, {{{0, 0.25f}, {1, 0.5f}, {2, 0.75f}}, std::nullopt}}}, pool_));
    FileIndexFormat::ColumnIndexes indexes;
    indexes["f3"]["bitmap"] = scalar_payload;
    indexes["f0"][statistics_index_type_] = text_payload;
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Bytes> index,
                         MockSearchFileIndex::Serialize(indexes, pool_));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> text,
                         PredicateBuilder::FullTextMatch(
                             0, FieldType::STRING, std::make_shared<FullTextMatch>("f0", query)));
    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<Predicate> predicate,
        PredicateBuilder::And(
            {PredicateBuilder::Equal(1, "f3", FieldType::DOUBLE, Literal(13.1)), text}));
    ReadContextBuilder builder(SearchTablePath());
    builder.EnablePreciseFileIndexEvaluate(true);
    builder.SetReadFieldNames({"f0", "f3", "_f0_INDEX_SCORE"})
        .SetPredicate(predicate)
        .AddOption(Options::READ_BATCH_SIZE, "1");
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<ReadContext> context, builder.Finish());
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::ChunkedArray> result,
                         ReadWithFileIndex(context, index));
    CheckSearchResult(result,
                      {arrow::field("f0", arrow::utf8()), field,
                       arrow::field("_f0_INDEX_SCORE", arrow::float32())},
                      R"([["Emily",13.1,0.5]])");
    ASSERT_EQ(statistics_->executions.size(), 1);
    ASSERT_TRUE(statistics_->executions.front().needs_scores);
}

TEST_F(PreciseFileIndexReadTest, TestInexactScalarIndexRechecksCandidates) {
    auto field = arrow::field("f3", arrow::float64());
    auto scalar = std::dynamic_pointer_cast<LeafPredicateImpl>(
        PredicateBuilder::NotEqual(1, "f3", FieldType::DOUBLE, Literal(13.1)));
    ASSERT_TRUE(scalar);
    std::vector<double> evaluated;
    RecordingDoubleFunction function(scalar->GetLeafFunction(), &evaluated);
    auto predicate =
        std::make_shared<LeafPredicateImpl>(function, scalar->FieldIndex(), scalar->FieldName(),
                                            scalar->GetFieldType(), scalar->Literals());
    ReadContextBuilder builder(SearchTablePath());
    builder.EnablePreciseFileIndexEvaluate(true)
        .SetReadFieldNames({"f0", "f3"})
        .SetPredicate(predicate)
        .AddOption(Options::READ_BATCH_SIZE, "1");
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<ReadContext> context, builder.Finish());

    const std::string query = R"({"match":{"query":"first-two"}})";
    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<Bytes> text_payload,
        MockSearchFileIndex::MakeQueryPayload({{query, {{{0, 0.25f}, {1, 0.5f}}, 0.1}}}, pool_));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> text,
                         PredicateBuilder::FullTextMatch(
                             0, FieldType::STRING, std::make_shared<FullTextMatch>("f0", query)));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> conjunction,
                         PredicateBuilder::And({text, predicate}));
    ReadContextBuilder and_builder(SearchTablePath());
    and_builder.EnablePreciseFileIndexEvaluate(true)
        .SetReadFieldNames({"f0", "f3"})
        .SetPredicate(conjunction)
        .AddOption(Options::READ_BATCH_SIZE, "1");
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<ReadContext> and_context, and_builder.Finish());

    FileIndexFormat::ColumnIndexes indexes;
    indexes["f0"][statistics_index_type_] = text_payload;
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Bytes> index,
                         MockSearchFileIndex::Serialize(indexes, pool_));
    // Both candidate sets contain all matches; the first also contains a false positive.
    for (const auto& rows : {RoaringBitmap32::From({0, 1, 2}), RoaringBitmap32::From({0, 2})}) {
        scalar_index_result_ = std::make_shared<BitmapIndexResult>(
            [rows]() -> Result<RoaringBitmap32> { return rows; }, /*is_exact=*/false);
        evaluated.clear();
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::ChunkedArray> result,
                             ReadWithFileIndex(context, index));
        CheckSearchResult(result, {arrow::field("f0", arrow::utf8()), field},
                          R"([["Bob",12.1],["Tony",14.1]])");
        ASSERT_FALSE(evaluated.empty());
        if (rows == RoaringBitmap32::From({0, 2})) {
            for (double value : evaluated) {
                ASSERT_NE(value, 13.1);
            }
        }

        ASSERT_OK_AND_ASSIGN(result, ReadWithFileIndex(context, index, RoaringBitmap32::From({2})));
        CheckSearchResult(result, {arrow::field("f0", arrow::utf8()), field}, R"([["Bob",12.1]])");
        ASSERT_OK_AND_ASSIGN(result, ReadWithFileIndex(context, index, RoaringBitmap32(), nullptr,
                                                       std::vector<Range>{Range(1, 2)}));
        CheckSearchResult(result, {arrow::field("f0", arrow::utf8()), field}, R"([["Tony",14.1]])");

        // Rechecking must preserve the exact result of the preceding full-text predicate.
        ASSERT_OK_AND_ASSIGN(result, ReadWithFileIndex(and_context, index));
        CheckSearchResult(result, {arrow::field("f0", arrow::utf8()), field}, R"([["Bob",12.1]])");
    }
}

TEST_F(PreciseFileIndexReadTest, TestExactScalarIndexAvoidsRecheckingRows) {
    auto field = arrow::field("f3", arrow::float64());
    ASSERT_OK_AND_ASSIGN(auto writer, BitmapFileIndexWriter::Create(field, {}, pool_));
    auto values = arrow::ipc::internal::json::ArrayFromJSON(arrow::struct_({field}),
                                                            R"([[12.1], [13.1], [14.1]])");
    ASSERT_TRUE(values.ok()) << values.status().ToString();
    ::ArrowArray c_array;
    ASSERT_TRUE(arrow::ExportArray(*values.ValueUnsafe(), &c_array).ok());
    ASSERT_OK(writer->AddBatch(&c_array));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Bytes> payload, writer->SerializedBytes());
    FileIndexFormat::ColumnIndexes indexes;
    indexes["f3"]["bitmap"] = payload;
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Bytes> index,
                         MockSearchFileIndex::Serialize(indexes, pool_));

    auto scalar = std::dynamic_pointer_cast<LeafPredicateImpl>(
        PredicateBuilder::Equal(1, "f3", FieldType::DOUBLE, Literal(13.1)));
    ASSERT_TRUE(scalar);
    std::vector<double> evaluated;
    RecordingDoubleFunction function(scalar->GetLeafFunction(), &evaluated);
    auto predicate =
        std::make_shared<LeafPredicateImpl>(function, scalar->FieldIndex(), scalar->FieldName(),
                                            scalar->GetFieldType(), scalar->Literals());
    ReadContextBuilder builder(SearchTablePath());
    builder.EnablePreciseFileIndexEvaluate(true)
        .SetReadFieldNames({"f0", "f3"})
        .SetPredicate(predicate);
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<ReadContext> context, builder.Finish());
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::ChunkedArray> actual,
                         ReadWithFileIndex(context, index));
    CheckSearchResult(actual, {arrow::field("f0", arrow::utf8()), field}, R"([["Emily",13.1]])");
    ASSERT_TRUE(evaluated.empty());

    ASSERT_OK_AND_ASSIGN(actual, ReadWithFileIndex(context, nullptr));
    CheckSearchResult(actual, {arrow::field("f0", arrow::utf8()), field}, R"([["Emily",13.1]])");
    ASSERT_FALSE(evaluated.empty());
}

TEST_F(PreciseFileIndexReadTest, TestMixedPredicatePrechecksSearchBeforeEmptyCandidates) {
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> text,
                         PredicateBuilder::FullTextMatch(
                             0, FieldType::STRING,
                             std::make_shared<FullTextMatch>("f0", R"({"match":{"query":"q"}})")));
    for (int32_t case_id : {0, 1, 2}) {
        auto scalar =
            PredicateBuilder::Equal(1, "f1", FieldType::INT, Literal(case_id == 0 ? 20 : 10));
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> predicate,
                             PredicateBuilder::And({scalar, text}));
        ReadContextBuilder builder(SearchTablePath());
        builder.EnablePreciseFileIndexEvaluate(true);
        builder.SetReadFieldNames({"f0", "f1"}).SetPredicate(predicate);
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<ReadContext> context, builder.Finish());
        const auto deleted = case_id == 1 ? RoaringBitmap32::From({0, 1, 2}) : RoaringBitmap32();
        const std::optional<std::vector<Range>> ranges =
            case_id == 2 ? std::make_optional(std::vector<Range>()) : std::nullopt;
        ASSERT_NOK_WITH_MSG(ReadWithFileIndex(context, nullptr, deleted, nullptr, ranges),
                            "has no File Index for search field 'f0'");
    }
}

TEST_F(PreciseFileIndexReadTest, TestMixedPredicateRenamedTextAndMissingScalarColumn) {
    SchemaManager schemas(std::make_shared<LocalFileSystem>(), SearchTablePath());
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<TableSchema> original, schemas.ReadSchema(0));
    auto fields = original->Fields();
    fields[0] = DataField(fields[0].Id(), fields[0].ArrowField()->WithName("renamed_f0"));
    fields.emplace_back(4, arrow::field("new_value", arrow::int32()));
    auto options = original->Options();
    options[Options::READ_BATCH_SIZE] = "1";
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<TableSchema> current,
                         TableSchema::Create(1, DataField::ConvertDataFieldsToArrowSchema(fields),
                                             original->PartitionKeys(), {}, options));
    const std::string query = R"({"match":{"query":"all"}})";
    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<Predicate> text,
        PredicateBuilder::FullTextMatch(0, FieldType::STRING,
                                        std::make_shared<FullTextMatch>("renamed_f0", query)));
    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<Predicate> predicate,
        PredicateBuilder::And(
            {text, PredicateBuilder::IsNull(1, "new_value", FieldType::INT),
             PredicateBuilder::GreaterThan(2, "f3", FieldType::DOUBLE, Literal(13.5))}));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Bytes> index,
                         MockSearchFileIndex::MakeQueryIndex(
                             "f0", MockSearchFileIndex::FULL_TEXT_IDENTIFIER,
                             {{query, {{{0, 0.25f}, {1, 0.5f}, {2, 0.75f}}, 0.5}}}, pool_));
    ReadContextBuilder builder(SearchTablePath());
    builder.EnablePreciseFileIndexEvaluate(true);
    builder.SetReadFieldNames({"renamed_f0", "new_value", "f3", "_renamed_f0_INDEX_SCORE"})
        .SetOptions(options)
        .SetPredicate(predicate);
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<ReadContext> context, builder.Finish());
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::ChunkedArray> result,
                         ReadWithFileIndex(context, index, RoaringBitmap32(), current));
    CheckSearchResult(
        result,
        {arrow::field("renamed_f0", arrow::utf8()), arrow::field("new_value", arrow::int32()),
         arrow::field("f3", arrow::float64()),
         arrow::field("_renamed_f0_INDEX_SCORE", arrow::float32())},
        R"([["Tony",null,14.1,0.75]])");

    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<Predicate> nonnull,
        PredicateBuilder::And({text, PredicateBuilder::IsNotNull(1, "new_value", FieldType::INT)}));
    ReadContextBuilder nonnull_builder(SearchTablePath());
    nonnull_builder.EnablePreciseFileIndexEvaluate(true);
    nonnull_builder.SetReadFieldNames({"renamed_f0", "new_value", "f3", "_renamed_f0_INDEX_SCORE"})
        .SetOptions(options)
        .SetPredicate(nonnull);
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<ReadContext> nonnull_context, nonnull_builder.Finish());
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::ChunkedArray> empty,
                         ReadWithFileIndex(nonnull_context, index, RoaringBitmap32(), current));
    ASSERT_TRUE(!empty || empty->length() == 0);
}

TEST_F(PreciseFileIndexReadTest, TestMixedPredicateFullTextAndVectorScoresAfterFiltering) {
    const std::string query = R"({"match":{"query":"all"}})";
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> text,
                         PredicateBuilder::FullTextMatch(
                             1, FieldType::STRING, std::make_shared<FullTextMatch>("f0", query)));
    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<Predicate> predicate,
        PredicateBuilder::And(
            {text, PredicateBuilder::GreaterThan(2, "f3", FieldType::DOUBLE, Literal(12.5))}));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Bytes> text_payload,
                         MockSearchFileIndex::MakeQueryPayload(
                             {{query, {{{0, 0.25f}, {1, 0.5f}, {2, 0.75f}}, 0.5}}}, pool_));
    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<Bytes> vector_payload,
        MockSearchFileIndex::MakePayload({{0, 0.125f}, {1, 0.25f}, {2, 0.5f}}, pool_));
    FileIndexFormat::ColumnIndexes indexes;
    indexes["f0"][MockSearchFileIndex::FULL_TEXT_IDENTIFIER] = text_payload;
    indexes["f3"][MockSearchFileIndex::VECTOR_IDENTIFIER] = vector_payload;
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Bytes> index,
                         MockSearchFileIndex::Serialize(indexes, pool_));
    auto search = std::make_shared<VectorSearch>("f3", 1, std::vector<float>{1.0f}, nullptr,
                                                 nullptr, VectorSearch::DistanceType::EUCLIDEAN,
                                                 std::map<std::string, std::string>{});
    ReadContextBuilder builder(SearchTablePath());
    builder.EnablePreciseFileIndexEvaluate(true);
    builder.SetReadFieldNames({"_f3_INDEX_SCORE", "f0", "f3", "_f0_INDEX_SCORE"})
        .SetPredicate(predicate)
        .SetVectorSearch(search)
        .AddOption(Options::READ_BATCH_SIZE, "1");
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<ReadContext> context, builder.Finish());
    for (int32_t case_id : {0, 1, 2}) {
        const auto deleted = case_id == 1 ? RoaringBitmap32::From({1}) : RoaringBitmap32();
        const std::optional<std::vector<Range>> ranges =
            case_id == 2 ? std::make_optional(std::vector<Range>{Range(2, 2)}) : std::nullopt;
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::ChunkedArray> result,
                             ReadWithFileIndex(context, index, deleted, nullptr, ranges));
        CheckSearchResult(
            result,
            {arrow::field("_f3_INDEX_SCORE", arrow::float32()), arrow::field("f0", arrow::utf8()),
             arrow::field("f3", arrow::float64()),
             arrow::field("_f0_INDEX_SCORE", arrow::float32())},
            case_id == 0 ? R"([[0.25,"Emily",13.1,0.5]])" : R"([[0.5,"Tony",14.1,0.75]])");
    }
}

TEST_F(PreciseFileIndexReadTest, TestPredicateProviderFiltersExtraFieldsBeforeRootSearch) {
    const std::string query = R"({"match":{"query":"ranked"}})";
    for (bool vector_search : {false, true}) {
        SCOPED_TRACE(vector_search);
        const std::string score_field = vector_search ? "_f3_INDEX_SCORE" : "_f0_INDEX_SCORE";
        ReadContextBuilder builder(SearchTablePath());
        builder.EnablePreciseFileIndexEvaluate(true)
            .SetReadFieldNames({"f0", score_field})
            .SetPredicate(PredicateBuilder::Equal(0, "f0", FieldType::STRING,
                                                  Literal(FieldType::STRING, "Bob", 3)));
        if (vector_search) {
            builder.SetVectorSearch(std::make_shared<VectorSearch>(
                "f3", 1, std::vector<float>{1.0f}, nullptr, nullptr,
                VectorSearch::DistanceType::EUCLIDEAN, std::map<std::string, std::string>{}));
        } else {
            builder.SetFullTextSearch(std::make_shared<FullTextSearch>("f0", query, 1));
        }
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<ReadContext> read_context, builder.Finish());
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<RawFileSplitRead> split_read,
                             CreateSplitRead(read_context));
        const auto& context = split_read->context_;
        ASSERT_EQ(-1, context->GetReadSchema()->GetFieldIndex("f3"));
        arrow::FieldVector fields = context->GetReadSchema()->fields();
        fields.push_back(DataField::ConvertDataFieldToArrowField(
            DataField(3, arrow::field("f3", arrow::float64()))));
        const auto read_schema = arrow::schema(fields, context->GetReadSchema()->metadata());
        const MockSearchFileIndex::ScoredRows matches{{0, 0.9f}, {1, 0.8f}, {2, 0.7f}};
        std::shared_ptr<Bytes> index;
        if (vector_search) {
            ASSERT_OK_AND_ASSIGN(
                index, MockSearchFileIndex::MakeIndex("f3", MockSearchFileIndex::VECTOR_IDENTIFIER,
                                                      matches, pool_));
        } else {
            ASSERT_OK_AND_ASSIGN(index, MockSearchFileIndex::MakeQueryIndex(
                                            "f0", MockSearchFileIndex::FULL_TEXT_IDENTIFIER,
                                            {{query, {matches, std::nullopt}}}, pool_));
        }
        auto first = PrepareDataFile();
        first->embedded_index = index;
        auto second = std::make_shared<DataFileMeta>(*first);
        auto unfiltered = std::make_shared<DataFileMeta>(*first);
        AbstractSplitRead::PredicateProvider provider =
            [first, second](
                const std::shared_ptr<DataFileMeta>& file) -> Result<std::shared_ptr<Predicate>> {
            if (file == first) {
                return PredicateBuilder::NotIn(2, "f3", FieldType::DOUBLE, {Literal(12.1)});
            }
            if (file == second) {
                return PredicateBuilder::NotIn(2, "f3", FieldType::DOUBLE,
                                               {Literal(12.1), Literal(13.1)});
            }
            return std::shared_ptr<Predicate>();
        };
        std::shared_ptr<DeletionVector> dv =
            std::make_shared<BitmapDeletionVector>(RoaringBitmap32::From({0}));
        DeletionVector::Factory dv_factory =
            [dv](const std::string&) -> Result<std::shared_ptr<DeletionVector>> { return dv; };
        auto paths = std::make_shared<DataFilePathFactory>();
        ASSERT_OK(paths->Init(SearchTablePath() + "/f1=10/f2=0/bucket-0", "orc", "data-", nullptr));
        const BinaryRow partition = BinaryRowGenerator::GenerateRow({10, 0}, pool_.get());
        ASSERT_OK_AND_ASSIGN(std::vector<std::unique_ptr<FileBatchReader>> readers,
                             split_read->CreateRawFileReadersWithPredicateProvider(
                                 partition, {first, second, unfiltered}, read_schema, provider,
                                 dv_factory, std::nullopt, paths, {}));
        ASSERT_EQ(3, readers.size());
        const std::vector<std::string> expected{R"([["Emily",0.8]])", R"([["Tony",0.7]])",
                                                R"([["Emily",0.8]])"};
        for (size_t i = 0; i < readers.size(); ++i) {
            ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::ChunkedArray> result,
                                 ReadResultCollector::CollectResult(std::move(readers[i])));
            CheckSearchResult(result, context->GetReadSchemaPlan()->GetOutputSchema()->fields(),
                              expected[i]);
        }
    }
}

TEST_F(PreciseFileIndexReadTest, TestFullTextRootScoresAndLimitAfterScalarDvAndRanges) {
    const std::string query = R"({"match":{"query":"ranked"}})";
    auto search = std::make_shared<FullTextSearch>("f0", query, 1, RoaringBitmap64::From({0, 2}));
    ReadContextBuilder builder(SearchTablePath());
    builder.EnablePreciseFileIndexEvaluate(true);
    builder.SetReadFieldNames({"f0", "f3", "_f0_INDEX_SCORE"})
        .SetFullTextSearch(search)
        .SetPredicate(PredicateBuilder::GreaterThan(1, "f3", FieldType::DOUBLE, Literal(13.5)))
        .AddOption(Options::READ_BATCH_SIZE, "1");
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<ReadContext> context, builder.Finish());
    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<Bytes> index,
        MockSearchFileIndex::MakeQueryIndex(
            "f0", MockSearchFileIndex::FULL_TEXT_IDENTIFIER,
            {{query, {{{0, 0.25f}, {1, 0.5f}, {2, 0.75f}}, std::nullopt}}}, pool_));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::ChunkedArray> result,
                         ReadWithFileIndex(context, index, RoaringBitmap32::From({0}), nullptr,
                                           std::vector<Range>{Range(1, 2)}));
    CheckSearchResult(result,
                      {arrow::field("f0", arrow::utf8()), arrow::field("f3", arrow::float64()),
                       arrow::field("_f0_INDEX_SCORE", arrow::float32())},
                      R"([["Tony",14.1,0.75]])");
    ASSERT_EQ(search->include_row_ids, RoaringBitmap64::From({0, 2}));
}

TEST_F(PreciseFileIndexReadTest, TestPreciseEvaluationRejectsBitmap64DeletionVectors) {
    const std::string query = R"({"match":{"query":"all"}})";
    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<Bytes> text,
        MockSearchFileIndex::MakeQueryPayload(
            {{query, {{{0, 0.25f}, {1, 0.5f}, {2, 0.75f}}, std::nullopt}}}, pool_));
    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<Bytes> vector,
        MockSearchFileIndex::MakePayload({{0, 0.25f}, {1, 0.5f}, {2, 0.75f}}, pool_));
    FileIndexFormat::ColumnIndexes indexes;
    indexes["f0"][MockSearchFileIndex::FULL_TEXT_IDENTIFIER] = text;
    indexes["f3"][MockSearchFileIndex::VECTOR_IDENTIFIER] = vector;
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Bytes> index,
                         MockSearchFileIndex::Serialize(indexes, pool_));
    for (const std::string& query_type :
         std::vector<std::string>{"none", "scalar", "match", "full-text", "vector"}) {
        ReadContextBuilder builder(SearchTablePath());
        builder.SetReadFieldNames({"f0", "f3"}).EnablePreciseFileIndexEvaluate(true);
        if (query_type == "scalar") {
            builder.SetPredicate(
                PredicateBuilder::GreaterThan(1, "f3", FieldType::DOUBLE, Literal(13.0)));
        } else if (query_type == "match") {
            ASSERT_OK_AND_ASSIGN(
                std::shared_ptr<Predicate> predicate,
                PredicateBuilder::FullTextMatch(0, FieldType::STRING,
                                                std::make_shared<FullTextMatch>("f0", query)));
            builder.SetPredicate(predicate);
        } else if (query_type == "full-text") {
            builder.SetFullTextSearch(std::make_shared<FullTextSearch>("f0", query, /*limit=*/1));
        } else if (query_type == "vector") {
            builder.SetVectorSearch(std::make_shared<VectorSearch>(
                "f3", /*limit=*/1, std::vector<float>{1.0f}, nullptr, nullptr,
                VectorSearch::DistanceType::EUCLIDEAN, std::map<std::string, std::string>{}));
        }
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<ReadContext> context, builder.Finish());
        for (bool empty_dv : {false, true}) {
            auto dv = std::make_shared<Bitmap64DeletionVector>();
            if (!empty_dv) {
                ASSERT_OK(dv->Delete(1));
            }
            for (bool empty_candidates : {false, true}) {
                const std::optional<std::vector<Range>> ranges =
                    empty_candidates ? std::make_optional(std::vector<Range>()) : std::nullopt;
                ASSERT_NOK_WITH_MSG(
                    ReadWithFileIndex(context, index, RoaringBitmap32(), nullptr, ranges, dv),
                    "Precise file-index evaluation requires bitmap32 deletion vectors");
            }
        }
    }
}

TEST_F(PreciseFileIndexReadTest, TestPreciseEvaluationRejectsRowsAboveBitmap32Limit) {
    for (const std::string& search_type :
         std::vector<std::string>{"none", "scalar", "match", "full-text", "vector"}) {
        ReadContextBuilder builder(SearchTablePath());
        builder.EnablePreciseFileIndexEvaluate(true);
        builder.SetReadFieldNames({"f0", "f3"});
        if (search_type == "scalar") {
            builder.SetPredicate(PredicateBuilder::IsNotNull(0, "f0", FieldType::STRING));
        } else if (search_type == "match") {
            ASSERT_OK_AND_ASSIGN(
                std::shared_ptr<Predicate> predicate,
                PredicateBuilder::FullTextMatch(
                    0, FieldType::STRING,
                    std::make_shared<FullTextMatch>("f0", R"({"match":{"query":"all"}})")));
            builder.SetPredicate(predicate);
        } else if (search_type == "full-text") {
            builder.SetFullTextSearch(std::make_shared<FullTextSearch>(
                "f0", R"({"match":{"query":"all"}})", /*limit=*/1));
        } else if (search_type == "vector") {
            builder.SetVectorSearch(std::make_shared<VectorSearch>(
                "f3", /*limit=*/1, std::vector<float>{1.0f}, nullptr, nullptr,
                VectorSearch::DistanceType::EUCLIDEAN, std::map<std::string, std::string>{}));
        }
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<ReadContext> context, builder.Finish());
        ASSERT_NOK_WITH_MSG(
            ReadWithFileIndex(context, /*index=*/nullptr, RoaringBitmap32(), nullptr,
                              /*row_ranges=*/std::nullopt,
                              /*deletion_vector=*/nullptr, int64_t{RoaringBitmap32::MAX_VALUE} + 1),
            "Precise file-index evaluation requires bitmap32 physical row positions");
    }
}

TEST_F(PreciseFileIndexReadTest, TestPreciseEvaluationAtBitmap32Limit) {
    for (bool has_predicate : {false, true}) {
        ReadContextBuilder builder(SearchTablePath());
        builder.SetReadFieldNames({"f0", "f3"}).EnablePreciseFileIndexEvaluate(true);
        if (has_predicate) {
            builder.SetPredicate(
                PredicateBuilder::GreaterThan(1, "f3", FieldType::DOUBLE, Literal(13.0)));
        }
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<ReadContext> context, builder.Finish());
        ASSERT_OK_AND_ASSIGN(
            std::shared_ptr<arrow::ChunkedArray> result,
            ReadWithFileIndex(context, /*index=*/nullptr, RoaringBitmap32(), nullptr,
                              std::vector<Range>{Range(0, 2)},
                              /*deletion_vector=*/nullptr, RoaringBitmap32::MAX_VALUE));
        CheckSearchResult(result,
                          {arrow::field("f0", arrow::utf8()), arrow::field("f3", arrow::float64())},
                          has_predicate ? R"([["Emily",13.1],["Tony",14.1]])"
                                        : R"([["Bob",12.1],["Emily",13.1],["Tony",14.1]])");
    }
}

TEST_F(PreciseFileIndexReadTest, TestEvaluateWindowWithLimit) {
    auto match = std::make_shared<FullTextMatch>("f0", "all");
    ASSERT_OK_AND_ASSIGN(auto predicate,
                         PredicateBuilder::FullTextMatch(0, FieldType::STRING, match));
    ASSERT_OK_AND_ASSIGN(auto index,
                         MockSearchFileIndex::MakeQueryIndex(
                             "f0", statistics_index_type_,
                             {{"all", {{{2, 0.9f}, {0, 0.2f}, {1, 0.5f}}, 0.5}}}, pool_));
    for (int32_t window_size : {1, 2, 3}) {
        for (int32_t limit : {0, 1, 2, 3, 10}) {
            statistics_->executions.clear();
            ASSERT_OK_AND_ASSIGN(
                std::shared_ptr<ReadContext> context,
                ReadContextBuilder(SearchTablePath())
                    .EnablePreciseFileIndexEvaluate(true)
                    .SetReadFieldNames({"f0", "_f0_INDEX_SCORE"})
                    .SetPredicate(predicate)
                    .AddOption(Options::PRECISE_FILE_INDEX_LIMIT_PER_FILE, std::to_string(limit))
                    .AddOption(Options::PRECISE_FILE_INDEX_WINDOW_SIZE, std::to_string(window_size))
                    .Finish());
            ASSERT_OK_AND_ASSIGN(auto result, ReadWithFileIndex(context, index));
            if (limit == 0) {
                ASSERT_FALSE(result);
                ASSERT_TRUE(statistics_->executions.empty());
                continue;
            }
            std::string json = limit == 1   ? R"([["Bob",0.2]])"
                               : limit == 2 ? R"([["Bob",0.2],["Emily",0.5]])"
                                            : R"([["Bob",0.2],["Emily",0.5],["Tony",0.9]])";
            CheckSearchResult(result,
                              {arrow::field("f0", arrow::utf8()),
                               arrow::field("_f0_INDEX_SCORE", arrow::float32())},
                              json);
            for (const auto& execution : statistics_->executions) {
                ASSERT_TRUE(execution.window);
                ASSERT_TRUE(execution.needs_scores);
            }
        }
    }
}

TEST_F(PreciseFileIndexReadTest, EvaluatesBsiOnceWhenNoRowsMatchLimit) {
    ASSERT_OK_AND_ASSIGN(auto appender, BitSliceIndexRoaringBitmap::Appender::Create(1, 3));
    ASSERT_OK(appender->Append(0, 1));
    ASSERT_OK(appender->Append(1, 2));
    ASSERT_OK(appender->Append(2, 3));
    int32_t evaluations = 0;
    // VisitGreaterThan maps the literal once per full-file bitmap computation.
    window_scalar_readers_["f3"] = std::make_shared<BitSliceIndexBitmapFileIndexReader>(
        /*row_number=*/3, FieldType::INT,
        [&evaluations](const Literal& literal) -> Result<int64_t> {
            ++evaluations;
            return static_cast<int64_t>(literal.GetValue<int32_t>());
        },
        appender->Build(), BitSliceIndexRoaringBitmap::Empty());
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<TableSchema> schema,
                         TableSchema::Create(0, arrow::schema({arrow::field("f3", arrow::int32())}),
                                             {}, {}, {{Options::FILE_FORMAT, "orc"}}));
    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<ReadContext> context,
        ReadContextBuilder(SearchTablePath())
            .EnablePreciseFileIndexEvaluate(true)
            .SetPredicate(PredicateBuilder::GreaterThan(0, "f3", FieldType::INT, Literal(3)))
            .AddOption(Options::PRECISE_FILE_INDEX_LIMIT_PER_FILE, "1")
            .Finish());
    ASSERT_OK_AND_ASSIGN(auto result, ReadWithFileIndex(context, nullptr, {}, schema));
    ASSERT_FALSE(result);
    ASSERT_EQ(evaluations, 1);
}

TEST_F(PreciseFileIndexReadTest, AppliesLimitIndependentlyToEachFileInSplit) {
    ASSERT_OK_AND_ASSIGN(auto predicate,
                         PredicateBuilder::FullTextMatch(
                             0, FieldType::STRING, std::make_shared<FullTextMatch>("f0", "all")));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<ReadContext> context,
                         ReadContextBuilder(SearchTablePath())
                             .EnablePreciseFileIndexEvaluate(true)
                             .SetReadFieldNames({"f0"})
                             .SetPredicate(predicate)
                             .AddOption(Options::PRECISE_FILE_INDEX_LIMIT_PER_FILE, "1")
                             .Finish());
    ASSERT_OK_AND_ASSIGN(auto split_read, CreateSplitRead(context));
    auto first = PrepareDataFile();
    ASSERT_OK_AND_ASSIGN(auto second, DataFileMeta::ForAppend(
                                          "data-1c547e5f-48b2-4917-a996-71d306377661-0.orc", 589, 3,
                                          SimpleStats::EmptyStats(), 3, 5, 0, FileSource::Append(),
                                          std::nullopt, std::nullopt, std::nullopt, std::nullopt));
    ASSERT_OK_AND_ASSIGN(first->embedded_index, MockSearchFileIndex::MakeIndex(
                                                    "f0", MockSearchFileIndex::FULL_TEXT_IDENTIFIER,
                                                    {{0, 0.2f}, {1, 0.5f}, {2, 0.9f}}, pool_));
    second->embedded_index = first->embedded_index;
    auto partition = BinaryRowGenerator::GenerateRow({10, 0}, pool_.get());
    ASSERT_OK_AND_ASSIGN(auto reader,
                         split_read->CreateReader(partition, /*bucket=*/0, {first, second},
                                                  /*dv_factory=*/nullptr, std::nullopt));
    ASSERT_OK_AND_ASSIGN(auto result, ReadResultCollector::CollectResult(std::move(reader)));
    CheckSearchResult(
        result, {arrow::field("_VALUE_KIND", arrow::int8()), arrow::field("f0", arrow::utf8())},
        R"([[0,"Bob"],[0,"Emily"]])");
}

TEST_F(PreciseFileIndexReadTest, OnlyFullTextWindowRequestsScoresOnSharedField) {
    class ScalarWindowReader : public FileIndexReader {
     public:
        Result<FileIndexWindowResult> EvaluateWindow(const std::shared_ptr<LeafPredicate>&,
                                                     const RoaringBitmap32*, int32_t, int32_t,
                                                     bool needs_scores) override {
            score_requests.push_back(needs_scores);
            return FileIndexWindowResult{FileIndexResult::Remain(), std::nullopt};
        }
        std::vector<bool> score_requests;
    };
    auto scalar = std::make_shared<ScalarWindowReader>();
    window_scalar_readers_["f0"] = scalar;
    ASSERT_OK_AND_ASSIGN(
        auto text, PredicateBuilder::FullTextMatch(0, FieldType::STRING,
                                                   std::make_shared<FullTextMatch>("f0", "Tony")));
    ASSERT_OK_AND_ASSIGN(
        auto predicate,
        PredicateBuilder::And({text, PredicateBuilder::IsNotNull(0, "f0", FieldType::STRING)}));
    ASSERT_OK_AND_ASSIGN(auto index,
                         MockSearchFileIndex::MakeQueryIndex("f0", statistics_index_type_,
                                                             {{"Tony", {{{2, 0.9f}}}}}, pool_));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<ReadContext> context,
                         ReadContextBuilder(SearchTablePath())
                             .EnablePreciseFileIndexEvaluate(true)
                             .SetReadFieldNames({"f0", "_f0_INDEX_SCORE"})
                             .SetPredicate(predicate)
                             .AddOption(Options::PRECISE_FILE_INDEX_LIMIT_PER_FILE, "1")
                             .AddOption(Options::PRECISE_FILE_INDEX_WINDOW_SIZE, "3")
                             .Finish());
    ASSERT_OK_AND_ASSIGN(auto result, ReadWithFileIndex(context, index));
    ASSERT_EQ(scalar->score_requests, std::vector<bool>{false});
    ASSERT_EQ(statistics_->executions.size(), 1u);
    ASSERT_TRUE(statistics_->executions.front().window);
    ASSERT_TRUE(statistics_->executions.front().needs_scores);
    CheckSearchResult(
        result,
        {arrow::field("f0", arrow::utf8()), arrow::field("_f0_INDEX_SCORE", arrow::float32())},
        R"([["Tony",0.9]])");
}

TEST_F(PreciseFileIndexReadTest, MergesFullTextScoresByFieldAcrossWindows) {
    std::string path =
        GetDataDir() +
        "/orc/append_table_alter_table_with_cast.db/append_table_alter_table_with_cast";
    ASSERT_OK_AND_ASSIGN(
        auto first, PredicateBuilder::FullTextMatch(0, FieldType::STRING,
                                                    std::make_shared<FullTextMatch>("f0", "all")));
    ASSERT_OK_AND_ASSIGN(auto second,
                         PredicateBuilder::FullTextMatch(
                             1, FieldType::STRING, std::make_shared<FullTextMatch>("f3", "even")));
    ASSERT_OK_AND_ASSIGN(auto predicate, PredicateBuilder::And({first, second}));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<ReadContext> context,
                         ReadContextBuilder(path)
                             .EnablePreciseFileIndexEvaluate(true)
                             .SetReadFieldNames({"f0", "_f3_INDEX_SCORE", "_f0_INDEX_SCORE"})
                             .SetPredicate(predicate)
                             .AddOption(Options::PRECISE_FILE_INDEX_LIMIT_PER_FILE, "2")
                             .AddOption(Options::PRECISE_FILE_INDEX_WINDOW_SIZE, "2")
                             .Finish());
    ASSERT_OK_AND_ASSIGN(auto split_read, CreateSplitRead(context));
    ASSERT_OK_AND_ASSIGN(auto file, DataFileMeta::ForAppend(
                                        "data-2bcdce58-3846-4ec5-a3b4-e526d89c343b-0.orc", 979, 3,
                                        SimpleStats::EmptyStats(), 0, 2, 0, FileSource::Append(),
                                        std::nullopt, std::nullopt, std::nullopt, std::nullopt));
    FileIndexFormat::ColumnIndexes indexes;
    ASSERT_OK_AND_ASSIGN(
        indexes["f0"][statistics_index_type_],
        MockSearchFileIndex::MakePayload({{0, 0.1f}, {1, 0.2f}, {2, 0.3f}}, pool_));
    ASSERT_OK_AND_ASSIGN(indexes["f3"][statistics_index_type_],
                         MockSearchFileIndex::MakePayload({{0, 0.8f}, {2, 0.6f}}, pool_));
    ASSERT_OK_AND_ASSIGN(file->embedded_index, MockSearchFileIndex::Serialize(indexes, pool_));
    auto partition = BinaryRowGenerator::GenerateRow({0, 1}, pool_.get());
    ASSERT_OK_AND_ASSIGN(auto reader,
                         split_read->CreateReader(partition, /*bucket=*/0, {file},
                                                  /*dv_factory=*/nullptr, std::nullopt));
    ASSERT_OK_AND_ASSIGN(auto result, ReadResultCollector::CollectResult(std::move(reader)));
    CheckSearchResult(
        result,
        {arrow::field("_VALUE_KIND", arrow::int8()), arrow::field("f0", arrow::utf8()),
         arrow::field("_f3_INDEX_SCORE", arrow::float32()),
         arrow::field("_f0_INDEX_SCORE", arrow::float32())},
        R"([[0,"100",0.8,0.1],[0,"120",0.6,0.3]])");
    ASSERT_EQ(statistics_->executions.size(), 4u);
}

TEST_F(PreciseFileIndexReadTest, RejectsInexactFullTextHitsBeforeLimit) {
    ASSERT_OK_AND_ASSIGN(auto predicate,
                         PredicateBuilder::FullTextMatch(
                             0, FieldType::STRING, std::make_shared<FullTextMatch>("f0", "Tony")));
    // Row 0 (Bob) is a false positive before the actual match at row 2 (Tony).
    MockSearchFileIndex::QueryMatches matches = {{"Tony", {{{0, 0.2f}, {2, 0.9f}}}}};
    ASSERT_OK_AND_ASSIGN(auto index, MockSearchFileIndex::MakeQueryIndex(
                                         "f0", statistics_index_type_, matches, pool_));
    statistics_->is_exact = false;
    const std::string message = "Precise evaluation requires exact full-text index results";
    auto make_context = [&](const std::string& field) {
        return ReadContextBuilder(SearchTablePath())
            .EnablePreciseFileIndexEvaluate(true)
            .SetPredicate(predicate)
            .SetReadFieldNames({field})
            .AddOption(Options::PRECISE_FILE_INDEX_LIMIT_PER_FILE, "1")
            .Finish();
    };
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<ReadContext> context, make_context("_f0_INDEX_SCORE"));
    ASSERT_NOK_WITH_MSG(ReadWithFileIndex(context, index), message);
    ASSERT_EQ(statistics_->executions.size(), 1u);
    ASSERT_TRUE(statistics_->executions.front().window);

    statistics_->supports_windows = false;
    ASSERT_OK_AND_ASSIGN(context, make_context("f0"));
    ASSERT_NOK_WITH_MSG(ReadWithFileIndex(context, index), message);
    ASSERT_NOK_WITH_MSG(ReadQueryPredicate(predicate, matches), message);
    ASSERT_OK_AND_ASSIGN(auto empty, ReadQueryPredicate(predicate, {{"Tony", {}}}));
    ASSERT_FALSE(empty);
}

TEST_F(PreciseFileIndexReadTest, TestEvaluateWindowWithCompoundPredicate) {
    auto match = std::make_shared<FullTextMatch>("f0", "first");
    ASSERT_OK_AND_ASSIGN(auto first, PredicateBuilder::FullTextMatch(0, FieldType::STRING, match));
    match = std::make_shared<FullTextMatch>("f0", "second", RoaringBitmap64::From({1, 2}));
    ASSERT_OK_AND_ASSIGN(auto second, PredicateBuilder::FullTextMatch(0, FieldType::STRING, match));
    ASSERT_OK_AND_ASSIGN(auto predicate, PredicateBuilder::And({first, second}));
    ASSERT_OK_AND_ASSIGN(
        auto index, MockSearchFileIndex::MakeQueryIndex("f0", statistics_index_type_,
                                                        {{"first", {{{0, 0.2f}, {2, 0.9f}}, 0.1}},
                                                         {"second", {{{1, 0.3f}, {2, 0.8f}}, 0.5}}},
                                                        pool_));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<ReadContext> context,
                         ReadContextBuilder(SearchTablePath())
                             .EnablePreciseFileIndexEvaluate(true)
                             .SetReadFieldNames({"f0"})
                             .SetPredicate(predicate)
                             .AddOption(Options::PRECISE_FILE_INDEX_LIMIT_PER_FILE, "1")
                             .AddOption(Options::PRECISE_FILE_INDEX_WINDOW_SIZE, "2")
                             .Finish());
    ASSERT_OK_AND_ASSIGN(auto result, ReadWithFileIndex(context, index));
    CheckSearchResult(result, {arrow::field("f0", arrow::utf8())}, R"([["Tony"]])");
    ASSERT_EQ(statistics_->executions.size(), 4u);
    ASSERT_EQ(statistics_->executions[1].include_row_ids, RoaringBitmap64::From({0}));
    ASSERT_EQ(statistics_->executions[2].window->first, 2);
    ASSERT_EQ(match->include_row_ids, RoaringBitmap64::From({1, 2}));
}

TEST_F(PreciseFileIndexReadTest, FallsBackToWholePredicateWithLimitAndDeletionVector) {
    ASSERT_OK_AND_ASSIGN(
        auto text, PredicateBuilder::FullTextMatch(0, FieldType::STRING,
                                                   std::make_shared<FullTextMatch>("f0", "all")));
    auto scalar = PredicateBuilder::GreaterThan(1, "f3", FieldType::DOUBLE, Literal(12.5));
    ASSERT_OK_AND_ASSIGN(auto predicate, PredicateBuilder::And({text, scalar}));
    ASSERT_OK_AND_ASSIGN(auto index,
                         MockSearchFileIndex::MakeQueryIndex(
                             "f0", statistics_index_type_,
                             {{"all", {{{0, 0.2f}, {1, 0.5f}, {2, 0.9f}}, 0.1}}}, pool_));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<ReadContext> context,
                         ReadContextBuilder(SearchTablePath())
                             .EnablePreciseFileIndexEvaluate(true)
                             .SetReadFieldNames({"f0", "f3", "_f0_INDEX_SCORE"})
                             .SetPredicate(predicate)
                             .AddOption(Options::PRECISE_FILE_INDEX_LIMIT_PER_FILE, "1")
                             .AddOption(Options::PRECISE_FILE_INDEX_WINDOW_SIZE, "1")
                             .Finish());
    ASSERT_OK_AND_ASSIGN(auto result, ReadWithFileIndex(context, index));
    CheckSearchResult(result,
                      {arrow::field("f0", arrow::utf8()), arrow::field("f3", arrow::float64()),
                       arrow::field("_f0_INDEX_SCORE", arrow::float32())},
                      R"([["Emily",13.1,0.5]])");
    ASSERT_EQ(statistics_->executions.size(), 2u);
    ASSERT_TRUE(statistics_->executions[0].window);
    ASSERT_FALSE(statistics_->executions[1].window);
    ASSERT_EQ(statistics_->executions[1].include_row_ids, RoaringBitmap64::From({0, 1, 2}));
    ASSERT_OK_AND_ASSIGN(result, ReadWithFileIndex(context, index, RoaringBitmap32::From({1}),
                                                   nullptr, std::vector<Range>{Range(1, 2)}));
    CheckSearchResult(result,
                      {arrow::field("f0", arrow::utf8()), arrow::field("f3", arrow::float64()),
                       arrow::field("_f0_INDEX_SCORE", arrow::float32())},
                      R"([["Tony",14.1,0.9]])");
}

TEST_F(PreciseFileIndexReadTest, RechecksInexactScalarHitsBeforeLimit) {
    class InexactWindowReader : public FileIndexReader {
     public:
        Result<FileIndexWindowResult> EvaluateWindow(const std::shared_ptr<LeafPredicate>&,
                                                     const RoaringBitmap32* candidates,
                                                     int32_t start, int32_t end,
                                                     bool needs_scores) override {
            starts.push_back(start);
            if (needs_scores) {
                return Status::Invalid("Scalar window must not request scores");
            }
            PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<BitmapIndexResult> result,
                                   BitmapIndexResult::Create(*candidates, /*is_exact=*/false));
            return FileIndexWindowResult{std::move(result),
                                         end < 3 ? std::optional<uint64_t>(end) : std::nullopt};
        }
        std::vector<int32_t> starts;
    };
    auto price_index = std::make_shared<InexactWindowReader>();
    window_scalar_readers_["f3"] = price_index;
    window_scalar_readers_["f0"] = std::make_shared<InexactWindowReader>();

    auto check = [&](const std::shared_ptr<Predicate>& predicate, size_t verification_readers) {
        price_index->starts.clear();
        auto fs = std::make_shared<CountingReaderFileSystem>(".orc");
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<ReadContext> context,
                             ReadContextBuilder(SearchTablePath())
                                 .WithFileSystem(fs)
                                 .EnablePrefetch(false)
                                 .EnablePreciseFileIndexEvaluate(true)
                                 .SetReadFieldNames({"f0", "f3"})
                                 .SetPredicate(predicate)
                                 .AddOption(Options::PRECISE_FILE_INDEX_LIMIT_PER_FILE, "1")
                                 .AddOption(Options::PRECISE_FILE_INDEX_WINDOW_SIZE, "1")
                                 .Finish());
        ASSERT_OK_AND_ASSIGN(auto result, ReadWithFileIndex(context, nullptr));
        CheckSearchResult(result,
                          {arrow::field("f0", arrow::utf8()), arrow::field("f3", arrow::float64())},
                          R"([["Tony",14.1]])");
        ASSERT_EQ(price_index->starts, (std::vector<int32_t>{0, 1, 2}));
        // Verification readers close before the output reader opens.
        ASSERT_EQ(fs->counts->opens.load(), verification_readers + 1);
        ASSERT_EQ(fs->counts->peak.load(), verification_readers);
        ASSERT_EQ(fs->counts->live.load(), 0u);
    };

    auto high = PredicateBuilder::GreaterThan(1, "f3", FieldType::DOUBLE, Literal(13.5));
    check(high, 1);
    auto name =
        PredicateBuilder::Equal(0, "f0", FieldType::STRING, Literal(FieldType::STRING, "Tony", 4));
    auto price = PredicateBuilder::GreaterThan(1, "f3", FieldType::DOUBLE, Literal(12.5));
    ASSERT_OK_AND_ASSIGN(auto both, PredicateBuilder::And({price, name}));
    ASSERT_OK_AND_ASSIGN(auto either, PredicateBuilder::Or({high, name}));
    check(both, 1);
    check(either, 2);
}

TEST_F(PreciseFileIndexReadTest, TestFullTextSearchPreservesRootScoresAfterFiltering) {
    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<Predicate> text,
        PredicateBuilder::FullTextMatch(0, FieldType::STRING,
                                        std::make_shared<FullTextMatch>("f0", "eligible")));
    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<Predicate> predicate,
        PredicateBuilder::And(
            {text, PredicateBuilder::GreaterThan(1, "f3", FieldType::DOUBLE, Literal(12.5))}));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Bytes> index,
                         MockSearchFileIndex::MakeQueryIndex(
                             "f0", statistics_index_type_,
                             {{"eligible", {{{0, 0.2f}, {1, 0.5f}, {2, 0.9f}}, 0.1}},
                              {"ranked", {{{0, 0.9f}, {2, 0.8f}, {1, 0.7f}}, std::nullopt}}},
                             pool_));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<ReadContext> context,
                         ReadContextBuilder(SearchTablePath())
                             .EnablePreciseFileIndexEvaluate(true)
                             .SetReadFieldNames({"f0", "f3"})
                             .SetPredicate(predicate)
                             .SetFullTextSearch(std::make_shared<FullTextSearch>("f0", "ranked", 2))
                             .Finish());
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::ChunkedArray> result,
                         ReadWithFileIndex(context, index));
    // The internal reader retains root search scores for the downstream TopK reader.
    CheckSearchResult(result,
                      {arrow::field("f0", arrow::utf8()), arrow::field("f3", arrow::float64()),
                       arrow::field("_f0_INDEX_SCORE", arrow::float32())},
                      R"([["Emily",13.1,0.7],["Tony",14.1,0.8]])");
    ASSERT_EQ(statistics_->executions.size(), 2u);
    ASSERT_EQ(statistics_->executions.back().include_row_ids, RoaringBitmap64::From({1, 2}));
}

}  // namespace paimon::test
