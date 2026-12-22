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

#include "paimon/core/io/file_index_evaluator.h"

#include <cstdint>
#include <cstring>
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
#include "paimon/common/fs/external_path_provider.h"
#include "paimon/common/index/index_reader_utils.h"
#include "paimon/common/index/index_result_utils.h"
#include "paimon/common/types/data_field.h"
#include "paimon/common/utils/date_time_utils.h"
#include "paimon/common/utils/scope_guard.h"
#include "paimon/core/core_options.h"
#include "paimon/core/io/data_file_meta.h"
#include "paimon/core/io/data_file_path_factory.h"
#include "paimon/core/manifest/file_source.h"
#include "paimon/core/stats/simple_stats.h"
#include "paimon/data/timestamp.h"
#include "paimon/defs.h"
#include "paimon/factories/factory_creator.h"
#include "paimon/file_index/file_index_format.h"
#include "paimon/file_index/file_index_result.h"
#include "paimon/file_index/file_indexer_factory.h"
#include "paimon/fs/local/local_file_system.h"
#include "paimon/memory/bytes.h"
#include "paimon/memory/memory_pool.h"
#include "paimon/predicate/full_text_match.h"
#include "paimon/predicate/full_text_search.h"
#include "paimon/predicate/leaf_predicate.h"
#include "paimon/predicate/literal.h"
#include "paimon/predicate/predicate_builder.h"
#include "paimon/predicate/vector_search.h"
#include "paimon/status.h"
#include "paimon/testing/mock/mock_search_file_index.h"
#include "paimon/testing/utils/counting_cache_test_utils.h"
#include "paimon/testing/utils/testharness.h"
#include "paimon/utils/roaring_bitmap32.h"

namespace arrow {
class Schema;
}  // namespace arrow

namespace paimon::test {
namespace {
struct CandidateIndexState {
    std::shared_ptr<FileIndexResult> result = FileIndexResult::Remain();
    std::vector<std::optional<RoaringBitmap32>> candidates;
    bool supports_windows = false;
    std::optional<uint64_t> next_start;
    Status window_status = Status::OK();
};

class CandidateIndexReader : public FileIndexReader {
 public:
    explicit CandidateIndexReader(std::shared_ptr<CandidateIndexState> state)
        : state_(std::move(state)) {}

    Result<std::shared_ptr<FileIndexResult>> Evaluate(
        const std::shared_ptr<LeafPredicate>& predicate,
        const RoaringBitmap32* candidates) override {
        state_->candidates.push_back(candidates ? std::optional<RoaringBitmap32>(*candidates)
                                                : std::nullopt);
        return FileIndexReader::Evaluate(predicate, candidates);
    }

    Result<FileIndexWindowResult> EvaluateWindow(const std::shared_ptr<LeafPredicate>& predicate,
                                                 const RoaringBitmap32* candidates, int32_t start,
                                                 int32_t end, bool needs_scores) override {
        if (!state_->supports_windows) {
            return FileIndexReader::EvaluateWindow(predicate, candidates, start, end, needs_scores);
        }
        PAIMON_RETURN_NOT_OK(state_->window_status);
        return FileIndexWindowResult{state_->result, state_->next_start};
    }

    Result<std::shared_ptr<FileIndexResult>> VisitEqual(const Literal&) override {
        return state_->result;
    }

    bool SupportsSearch(SearchType type) const override {
        return type == SearchType::FULL_TEXT_MATCH && state_->result;
    }

    Result<std::shared_ptr<FileIndexResult>> VisitFullTextMatch(
        const std::shared_ptr<FullTextMatch>&, bool) override {
        return state_->result;
    }

 private:
    std::shared_ptr<CandidateIndexState> state_;
};

class CandidateIndexer : public FileIndexer {
 public:
    explicit CandidateIndexer(std::shared_ptr<CandidateIndexState> state)
        : state_(std::move(state)) {}

    bool SupportsExactPredicate(Function::Type, FieldType) const override {
        return state_->result->IsExact();
    }

    Result<std::shared_ptr<FileIndexReader>> CreateReader(
        ::ArrowSchema*, int64_t, int64_t, const std::shared_ptr<InputStream>&,
        const std::shared_ptr<MemoryPool>&) const override {
        return std::make_shared<CandidateIndexReader>(state_);
    }

    Result<std::shared_ptr<FileIndexWriter>> CreateWriter(
        ::ArrowSchema*, const std::shared_ptr<MemoryPool>&) const override {
        return Status::NotImplemented("Candidate index is read-only");
    }

 private:
    std::shared_ptr<CandidateIndexState> state_;
};

class CandidateIndexFactory : public FileIndexerFactory {
 public:
    CandidateIndexFactory(std::string identifier, std::shared_ptr<CandidateIndexState> state)
        : identifier_(std::move(identifier)), state_(std::move(state)) {}

    const char* Identifier() const override {
        return identifier_.c_str();
    }

    Result<std::unique_ptr<FileIndexer>> Create(
        const std::map<std::string, std::string>&) const override {
        return std::make_unique<CandidateIndexer>(state_);
    }

 private:
    std::string identifier_;
    std::shared_ptr<CandidateIndexState> state_;
};
}  // namespace

class FileIndexEvaluatorTest : public ::testing::Test {
 public:
    void SetUp() override {
        std::vector<DataField> read_fields = {DataField(0, arrow::field("f0", arrow::utf8())),
                                              DataField(1, arrow::field("f1", arrow::int32())),
                                              DataField(2, arrow::field("f2", arrow::int32())),
                                              DataField(3, arrow::field("f3", arrow::float64()))};
        data_schema_ = DataField::ConvertDataFieldsToArrowSchema(read_fields);
        pool_ = GetDefaultPool();
        fs_ = std::make_shared<LocalFileSystem>();
    }
    void TearDown() override {
        pool_.reset();
        fs_.reset();
        data_schema_.reset();
    }

    void CheckResult(const std::shared_ptr<FileIndexResult>& result,
                     const std::vector<int32_t>& expected) const {
        auto typed_result = std::dynamic_pointer_cast<BitmapIndexResult>(result);
        ASSERT_TRUE(typed_result);
        ASSERT_OK_AND_ASSIGN(const RoaringBitmap32* bitmap, typed_result->GetBitmap());
        ASSERT_TRUE(bitmap);
        ASSERT_EQ(*(typed_result->GetBitmap().value()), RoaringBitmap32::From(expected))
            << "result:" << typed_result->GetBitmap().value()->ToString()
            << ", expected:" << RoaringBitmap32::From(expected).ToString();
    }

    void CheckResult(const std::shared_ptr<DataFilePathFactory>& data_file_path_factory,
                     const std::shared_ptr<DataFileMeta>& data_file_meta) const {
        ASSERT_OK_AND_ASSIGN(
            auto evaluator,
            FileIndexEvaluator::Create(data_schema_, core_options_.ToMap(), data_file_path_factory,
                                       data_file_meta, fs_, /*cache=*/nullptr, pool_));
        {
            auto predicate =
                PredicateBuilder::IsNull(/*field_index=*/2, /*field_name=*/"f2", FieldType::INT);
            ASSERT_OK_AND_ASSIGN(auto file_index_result, evaluator->Evaluate(predicate));
            ASSERT_TRUE(file_index_result->IsRemain().value());
            CheckResult(file_index_result, {7});
        }
        {
            auto predicate =
                PredicateBuilder::IsNotNull(/*field_index=*/2, /*field_name=*/"f2", FieldType::INT);
            ASSERT_OK_AND_ASSIGN(auto file_index_result, evaluator->Evaluate(predicate));
            ASSERT_TRUE(file_index_result->IsRemain().value());
            CheckResult(file_index_result, {0, 1, 2, 3, 4, 5, 6});
        }
        {
            auto predicate =
                PredicateBuilder::Equal(/*field_index=*/0, /*field_name=*/"f0", FieldType::STRING,
                                        Literal(FieldType::STRING, "Alice", 5));
            ASSERT_OK_AND_ASSIGN(auto file_index_result, evaluator->Evaluate(predicate));
            ASSERT_TRUE(file_index_result->IsRemain().value());
            CheckResult(file_index_result, {0, 7});
        }
        {
            auto predicate = PredicateBuilder::NotEqual(/*field_index=*/0, /*field_name=*/"f0",
                                                        FieldType::STRING,
                                                        Literal(FieldType::STRING, "Alice", 5));
            ASSERT_OK_AND_ASSIGN(auto file_index_result, evaluator->Evaluate(predicate));
            ASSERT_TRUE(file_index_result->IsRemain().value());
            CheckResult(file_index_result, {1, 2, 3, 4, 5, 6});
        }
        {
            auto predicate = PredicateBuilder::GreaterThan(/*field_index=*/1, /*field_name=*/"f1",
                                                           FieldType::INT, Literal(10));
            ASSERT_OK_AND_ASSIGN(auto file_index_result, evaluator->Evaluate(predicate));
            ASSERT_TRUE(file_index_result->IsRemain().value());
            ASSERT_EQ(file_index_result, FileIndexResult::Remain());
            ASSERT_FALSE(file_index_result->IsExact());
        }
        {
            auto predicate = PredicateBuilder::GreaterOrEqual(
                /*field_index=*/1, /*field_name=*/"f1", FieldType::INT, Literal(10));
            ASSERT_OK_AND_ASSIGN(auto file_index_result, evaluator->Evaluate(predicate));
            ASSERT_TRUE(file_index_result->IsRemain().value());
            ASSERT_EQ(file_index_result, FileIndexResult::Remain());
            ASSERT_FALSE(file_index_result->IsExact());
        }
        {
            auto predicate = PredicateBuilder::LessThan(/*field_index=*/1, /*field_name=*/"f1",
                                                        FieldType::INT, Literal(10));
            ASSERT_OK_AND_ASSIGN(auto file_index_result, evaluator->Evaluate(predicate));
            ASSERT_TRUE(file_index_result->IsRemain().value());
            ASSERT_EQ(file_index_result, FileIndexResult::Remain());
            ASSERT_FALSE(file_index_result->IsExact());
        }
        {
            auto predicate = PredicateBuilder::LessOrEqual(/*field_index=*/1, /*field_name=*/"f1",
                                                           FieldType::INT, Literal(10));
            ASSERT_OK_AND_ASSIGN(auto file_index_result, evaluator->Evaluate(predicate));
            ASSERT_TRUE(file_index_result->IsRemain().value());
            ASSERT_EQ(file_index_result, FileIndexResult::Remain());
            ASSERT_FALSE(file_index_result->IsExact());
        }
        {
            auto predicate = PredicateBuilder::In(
                /*field_index=*/0, /*field_name=*/"f0", FieldType::STRING,
                {Literal(FieldType::STRING, "Alice", 5), Literal(FieldType::STRING, "Bob", 3),
                 Literal(FieldType::STRING, "Lucy", 4)});
            ASSERT_OK_AND_ASSIGN(auto file_index_result, evaluator->Evaluate(predicate));
            ASSERT_TRUE(file_index_result->IsRemain().value());
            CheckResult(file_index_result, {0, 1, 4, 5, 7});
        }
        {
            auto predicate = PredicateBuilder::NotIn(
                /*field_index=*/0, /*field_name=*/"f0", FieldType::STRING,
                {Literal(FieldType::STRING, "Alice", 5), Literal(FieldType::STRING, "Bob", 3),
                 Literal(FieldType::STRING, "Lucy", 4)});
            ASSERT_OK_AND_ASSIGN(auto file_index_result, evaluator->Evaluate(predicate));
            ASSERT_TRUE(file_index_result->IsRemain().value());
            CheckResult(file_index_result, {2, 3, 6});
        }
        {
            auto f0_predicate =
                PredicateBuilder::Equal(/*field_index=*/0, /*field_name=*/"f0", FieldType::STRING,
                                        Literal(FieldType::STRING, "Alice", 5));
            auto f1_predicate = PredicateBuilder::Equal(/*field_index=*/1, /*field_name=*/"f1",
                                                        FieldType::INT, Literal(20));
            ASSERT_OK_AND_ASSIGN(auto predicate,
                                 PredicateBuilder::And({f0_predicate, f1_predicate}));
            ASSERT_OK_AND_ASSIGN(auto file_index_result, evaluator->Evaluate(predicate));
            ASSERT_TRUE(file_index_result->IsRemain().value());
            CheckResult(file_index_result, {7});
        }
        {
            auto f0_predicate =
                PredicateBuilder::Equal(/*field_index=*/0, /*field_name=*/"f0", FieldType::STRING,
                                        Literal(FieldType::STRING, "Alice", 5));
            auto f1_predicate = PredicateBuilder::Equal(/*field_index=*/1, /*field_name=*/"f1",
                                                        FieldType::INT, Literal(20));
            ASSERT_OK_AND_ASSIGN(auto predicate,
                                 PredicateBuilder::Or({f0_predicate, f1_predicate}));
            ASSERT_OK_AND_ASSIGN(auto file_index_result, evaluator->Evaluate(predicate));
            ASSERT_TRUE(file_index_result->IsRemain().value());
            CheckResult(file_index_result, {0, 4, 6, 7});
        }
        {
            // test non result
            auto predicate =
                PredicateBuilder::Equal(/*field_index=*/0, /*field_name=*/"f0", FieldType::STRING,
                                        Literal(FieldType::STRING, "unknown", 7));
            ASSERT_OK_AND_ASSIGN(auto file_index_result, evaluator->Evaluate(predicate));
            ASSERT_FALSE(file_index_result->IsRemain().value());
        }
        {
            // test early stop
            auto f1_predicate = PredicateBuilder::Equal(/*field_index=*/1, /*field_name=*/"f1",
                                                        FieldType::INT, Literal(10));
            auto f2_predicate = PredicateBuilder::Equal(/*field_index=*/2, /*field_name=*/"f2",
                                                        FieldType::INT, Literal(6));
            auto f0_predicate =
                PredicateBuilder::Equal(/*field_index=*/0, /*field_name=*/"f0", FieldType::STRING,
                                        Literal(FieldType::STRING, "Alice", 5));

            ASSERT_OK_AND_ASSIGN(auto predicate,
                                 PredicateBuilder::And({f1_predicate, f2_predicate, f0_predicate}));
            ASSERT_OK_AND_ASSIGN(auto file_index_result, evaluator->Evaluate(predicate));
            ASSERT_FALSE(file_index_result->IsRemain().value());
        }
        {
            // test no predicate
            ASSERT_OK_AND_ASSIGN(auto file_index_result, evaluator->Evaluate(nullptr));
            ASSERT_TRUE(file_index_result->IsRemain().value());
            ASSERT_FALSE(dynamic_cast<BitmapIndexResult*>(file_index_result.get()));
        }
        {
            // test predicate on f3 (do not have index)
            auto predicate = PredicateBuilder::Equal(/*field_index=*/3, /*field_name=*/"f3",
                                                     FieldType::DOUBLE, Literal(14.1));
            ASSERT_OK_AND_ASSIGN(auto file_index_result, evaluator->Evaluate(predicate));
            ASSERT_TRUE(file_index_result->IsRemain().value());
            ASSERT_EQ(file_index_result, FileIndexResult::Remain());
            ASSERT_FALSE(file_index_result->IsExact());
        }
    }

 protected:
    std::shared_ptr<MemoryPool> pool_;
    std::shared_ptr<FileSystem> fs_;
    std::shared_ptr<arrow::Schema> data_schema_;
    CoreOptions core_options_;
};

TEST_F(FileIndexEvaluatorTest, TestEvaluateEmbeddingIndex) {
    std::string path =
        paimon::test::GetDataDir() + "/orc/append_with_bitmap.db/append_with_bitmap/";
    std::vector<uint8_t> embedded_bytes = {
        0,  5,   78,  78,  208, 26,  53,  174, 0,   0,   0,   1,   0,   0,   0,   96,  0,   0,
        0,  3,   0,   2,   102, 48,  0,   0,   0,   1,   0,   6,   98,  105, 116, 109, 97,  112,
        0,  0,   0,   96,  0,   0,   0,   176, 0,   2,   102, 49,  0,   0,   0,   1,   0,   6,
        98, 105, 116, 109, 97,  112, 0,   0,   1,   16,  0,   0,   0,   102, 0,   2,   102, 50,
        0,  0,   0,   1,   0,   6,   98,  105, 116, 109, 97,  112, 0,   0,   1,   118, 0,   0,
        0,  108, 0,   0,   0,   0,   2,   0,   0,   0,   8,   0,   0,   0,   5,   0,   0,   0,
        0,  1,   0,   0,   0,   5,   65,  108, 105, 99,  101, 0,   0,   0,   0,   0,   0,   0,
        85, 0,   0,   0,   5,   0,   0,   0,   5,   65,  108, 105, 99,  101, 0,   0,   0,   0,
        0,  0,   0,   20,  0,   0,   0,   3,   66,  111, 98,  0,   0,   0,   20,  0,   0,   0,
        20, 0,   0,   0,   5,   69,  109, 105, 108, 121, 255, 255, 255, 253, 255, 255, 255, 255,
        0,  0,   0,   4,   76,  117, 99,  121, 255, 255, 255, 251, 255, 255, 255, 255, 0,   0,
        0,  4,   84,  111, 110, 121, 0,   0,   0,   40,  0,   0,   0,   20,  58,  48,  0,   0,
        1,  0,   0,   0,   0,   0,   1,   0,   16,  0,   0,   0,   0,   0,   7,   0,   58,  48,
        0,  0,   1,   0,   0,   0,   0,   0,   1,   0,   16,  0,   0,   0,   1,   0,   5,   0,
        58, 48,  0,   0,   1,   0,   0,   0,   0,   0,   1,   0,   16,  0,   0,   0,   3,   0,
        6,  0,   2,   0,   0,   0,   8,   0,   0,   0,   2,   0,   0,   0,   0,   1,   0,   0,
        0,  10,  0,   0,   0,   0,   0,   0,   0,   28,  0,   0,   0,   2,   0,   0,   0,   10,
        0,  0,   0,   22,  0,   0,   0,   26,  0,   0,   0,   20,  0,   0,   0,   0,   0,   0,
        0,  22,  58,  48,  0,   0,   1,   0,   0,   0,   0,   0,   2,   0,   16,  0,   0,   0,
        4,  0,   6,   0,   7,   0,   58,  48,  0,   0,   1,   0,   0,   0,   0,   0,   4,   0,
        16, 0,   0,   0,   0,   0,   1,   0,   2,   0,   3,   0,   5,   0,   2,   0,   0,   0,
        8,  0,   0,   0,   2,   1,   255, 255, 255, 248, 0,   0,   0,   18,  0,   0,   0,   1,
        0,  0,   0,   0,   0,   0,   0,   0,   0,   0,   0,   28,  0,   0,   0,   2,   0,   0,
        0,  0,   0,   0,   0,   0,   0,   0,   0,   22,  0,   0,   0,   1,   0,   0,   0,   22,
        0,  0,   0,   24,  58,  48,  0,   0,   1,   0,   0,   0,   0,   0,   2,   0,   16,  0,
        0,  0,   2,   0,   3,   0,   6,   0,   58,  48,  0,   0,   1,   0,   0,   0,   0,   0,
        3,  0,   16,  0,   0,   0,   0,   0,   1,   0,   4,   0,   5,   0};
    auto embedded_index = std::make_shared<Bytes>(embedded_bytes.size(), pool_.get());
    memcpy(embedded_index->data(), reinterpret_cast<char*>(embedded_bytes.data()),
           embedded_bytes.size());
    auto data_file_meta = std::make_shared<DataFileMeta>(
        "data-62feb610-c83f-4217-9b50-bbad9cd08eb4-0.orc", /*file_size=*/689,
        /*row_count=*/8, /*min_key=*/BinaryRow::EmptyRow(),
        /*max_key=*/BinaryRow::EmptyRow(), /*key_stats=*/SimpleStats::EmptyStats(),
        /*value_stats=*/SimpleStats::EmptyStats(), /*min_sequence_number=*/0,
        /*max_sequence_number=*/7, /*schema_id=*/0,
        /*level=*/0,
        /*extra_files=*/std::vector<std::optional<std::string>>(),
        /*creation_time=*/Timestamp(0ll, 0), /*delete_row_count=*/0,
        /*embedded_index=*/embedded_index, FileSource::Append(),
        /*value_stats_cols=*/std::nullopt,
        /*external_path=*/std::nullopt, /*first_row_id=*/std::nullopt, /*write_cols=*/std::nullopt,
        /*column_max_sequence_numbers=*/std::nullopt);
    CheckResult(/*data_file_path_factory=*/nullptr, data_file_meta);
}

TEST_F(FileIndexEvaluatorTest, TestEvaluateNoEmbeddingIndex) {
    std::string path = paimon::test::GetDataDir() +
                       "/orc/append_with_bitmap_no_embedding.db/append_with_bitmap_no_embedding/";
    auto data_file_meta = std::make_shared<DataFileMeta>(
        "data-414509f5-e40c-4245-b992-bbf486778ac9-0.orc", /*file_size=*/689,
        /*row_count=*/8, /*min_key=*/BinaryRow::EmptyRow(),
        /*max_key=*/BinaryRow::EmptyRow(), /*key_stats=*/SimpleStats::EmptyStats(),
        /*value_stats=*/SimpleStats::EmptyStats(), /*min_sequence_number=*/0,
        /*max_sequence_number=*/7, /*schema_id=*/0,
        /*level=*/0,
        /*extra_files=*/
        std::vector<std::optional<std::string>>(
            {"data-414509f5-e40c-4245-b992-bbf486778ac9-0.orc.index"}),
        /*creation_time=*/Timestamp(0ll, 0), /*delete_row_count=*/0,
        /*embedded_index=*/nullptr, FileSource::Append(),
        /*value_stats_cols=*/std::nullopt,
        /*external_path=*/std::nullopt, /*first_row_id=*/std::nullopt, /*write_cols=*/std::nullopt,
        /*column_max_sequence_numbers=*/std::nullopt);
    auto data_file_path_factory = std::make_shared<DataFilePathFactory>();
    ASSERT_OK(data_file_path_factory->Init(path + "/bucket-0/", /*format_identifier=*/"orc",
                                           /*data_file_prefix=*/"data-", nullptr));
    CheckResult(data_file_path_factory, data_file_meta);
}

TEST_F(FileIndexEvaluatorTest, TestTimestampType) {
    auto timezone = DateTimeUtils::GetLocalTimezoneName();
    arrow::FieldVector fields = {
        arrow::field("ts_sec", arrow::timestamp(arrow::TimeUnit::SECOND)),
        arrow::field("ts_milli", arrow::timestamp(arrow::TimeUnit::MILLI)),
        arrow::field("ts_micro", arrow::timestamp(arrow::TimeUnit::MICRO)),
        arrow::field("ts_nano", arrow::timestamp(arrow::TimeUnit::NANO)),
        arrow::field("ts_tz_sec", arrow::timestamp(arrow::TimeUnit::SECOND, timezone)),
        arrow::field("ts_tz_milli", arrow::timestamp(arrow::TimeUnit::MILLI, timezone)),
        arrow::field("ts_tz_micro", arrow::timestamp(arrow::TimeUnit::MICRO, timezone)),
        arrow::field("ts_tz_nano", arrow::timestamp(arrow::TimeUnit::NANO, timezone)),
    };
    auto data_schema = arrow::schema(fields);

    std::string path = paimon::test::GetDataDir() + "/orc/timestamp_index.db/timestamp_index/";
    auto data_file_meta = std::make_shared<DataFileMeta>(
        "data-18569866-0c37-45e9-9d88-2eaf6dd084b0-0.orc", /*file_size=*/689,
        /*row_count=*/8, /*min_key=*/BinaryRow::EmptyRow(),
        /*max_key=*/BinaryRow::EmptyRow(), /*key_stats=*/SimpleStats::EmptyStats(),
        /*value_stats=*/SimpleStats::EmptyStats(), /*min_sequence_number=*/0,
        /*max_sequence_number=*/7, /*schema_id=*/0,
        /*level=*/0,
        /*extra_files=*/
        std::vector<std::optional<std::string>>(
            {"data-18569866-0c37-45e9-9d88-2eaf6dd084b0-0.orc.index"}),
        /*creation_time=*/Timestamp(0ll, 0), /*delete_row_count=*/0,
        /*embedded_index=*/nullptr, FileSource::Append(),
        /*value_stats_cols=*/std::nullopt,
        /*external_path=*/std::nullopt, /*first_row_id=*/std::nullopt, /*write_cols=*/std::nullopt,
        /*column_max_sequence_numbers=*/std::nullopt);
    auto data_file_path_factory = std::make_shared<DataFilePathFactory>();
    ASSERT_OK(data_file_path_factory->Init(path + "/bucket-0/", /*format_identifier=*/"orc",
                                           /*data_file_prefix=*/"data-", nullptr));
    // {0,2,3,6}
    auto in_predicate = PredicateBuilder::In(
        /*field_index=*/0, /*field_name=*/"ts_sec", FieldType::TIMESTAMP,
        {Literal(Timestamp(1745542802000l, 0)), Literal(Timestamp(-1745000l, 0)),
         Literal(Timestamp(1745542602000l, 0))});
    // {0, 6}
    auto greater_than = PredicateBuilder::GreaterThan(
        /*field_index=*/6, /*field_name=*/"ts_tz_micro", FieldType::TIMESTAMP,
        Literal(Timestamp(1745542602001l, 1000)));
    ASSERT_OK_AND_ASSIGN(auto predicate, PredicateBuilder::And({in_predicate, greater_than}));
    ASSERT_OK_AND_ASSIGN(
        auto evaluator,
        FileIndexEvaluator::Create(data_schema, core_options_.ToMap(), data_file_path_factory,
                                   data_file_meta, /*file_system=*/fs_, /*cache=*/nullptr, pool_));
    ASSERT_OK_AND_ASSIGN(auto file_index_result, evaluator->Evaluate(predicate));
    // Intersect the inexact timestamp candidates before rechecking the data.
    CheckResult(file_index_result, {0, 6});
    ASSERT_FALSE(file_index_result->IsExact());
}

TEST_F(FileIndexEvaluatorTest, TestCreateRequiresExternalIndexDependencies) {
    auto data_file_meta = std::make_shared<DataFileMeta>(
        "data-414509f5-e40c-4245-b992-bbf486778ac9-0.orc", /*file_size=*/689,
        /*row_count=*/8, /*min_key=*/BinaryRow::EmptyRow(),
        /*max_key=*/BinaryRow::EmptyRow(), /*key_stats=*/SimpleStats::EmptyStats(),
        /*value_stats=*/SimpleStats::EmptyStats(), /*min_sequence_number=*/0,
        /*max_sequence_number=*/7, /*schema_id=*/0,
        /*level=*/0,
        /*extra_files=*/
        std::vector<std::optional<std::string>>(
            {"data-414509f5-e40c-4245-b992-bbf486778ac9-0.orc.index"}),
        /*creation_time=*/Timestamp(0ll, 0), /*delete_row_count=*/0,
        /*embedded_index=*/nullptr, FileSource::Append(),
        /*value_stats_cols=*/std::nullopt,
        /*external_path=*/std::nullopt, /*first_row_id=*/std::nullopt, /*write_cols=*/std::nullopt,
        /*column_max_sequence_numbers=*/std::nullopt);
    ASSERT_NOK_WITH_MSG(
        FileIndexEvaluator::Create(data_schema_, core_options_.ToMap(), /*path_factory=*/nullptr,
                                   data_file_meta, /*file_system=*/nullptr, /*cache=*/nullptr,
                                   pool_),
        "read process for FileIndexEvaluator must have data_file_path_factory and file_system");
}

class FileIndexSearchEvaluatorTest : public FileIndexEvaluatorTest,
                                     public ::testing::WithParamInterface<bool> {
 protected:
    void SetUp() override {
        FileIndexEvaluatorTest::SetUp();
        auto factory = std::make_unique<MockFullTextSearchFileIndexFactory>(statistics_);
        FactoryCreator::GetInstance()->Register(statistics_index_type_, factory.release());
        auto vector_factory = std::make_unique<MockVectorSearchFileIndexFactory>(statistics_);
        FactoryCreator::GetInstance()->Register(vector_statistics_index_type_,
                                                vector_factory.release());
        data_schema_ = arrow::schema({arrow::field("embedding", arrow::list(arrow::float32())),
                                      arrow::field("title", arrow::utf8())});
        dir_ = UniqueTestDirectory::Create();
        path_factory_ = std::make_shared<DataFilePathFactory>();
        ASSERT_OK(path_factory_->Init(dir_->Str(), /*format_identifier=*/"orc",
                                      /*data_file_prefix=*/"data-", nullptr));
    }

    void TearDown() override {
        FactoryCreator::GetInstance()->TEST_Unregister(statistics_index_type_);
        FactoryCreator::GetInstance()->TEST_Unregister(vector_statistics_index_type_);
        FileIndexEvaluatorTest::TearDown();
    }

    Result<std::shared_ptr<DataFileMeta>> MakeIndex(const std::shared_ptr<Bytes>& bytes) const {
        PAIMON_ASSIGN_OR_RAISE(
            std::shared_ptr<DataFileMeta> meta,
            DataFileMeta::ForAppend(
                "data-search.orc", /*file_size=*/0, /*row_count=*/4, SimpleStats::EmptyStats(),
                /*min_sequence_number=*/0,
                /*max_sequence_number=*/3, /*schema_id=*/0, FileSource::Append(),
                /*value_stats_cols=*/std::nullopt, /*external_path=*/std::nullopt,
                /*first_row_id=*/std::nullopt, /*write_cols=*/std::nullopt));
        bool is_embedded = GetParam();
        if (is_embedded) {
            meta->embedded_index = bytes;
        } else {
            const std::string index_name = meta->file_name + ".index";
            PAIMON_ASSIGN_OR_RAISE(
                std::unique_ptr<OutputStream> file,
                fs_->Create(path_factory_->ToAlignedPath(index_name, meta), /*overwrite=*/true));
            PAIMON_RETURN_NOT_OK(file->Write(bytes->data(), bytes->size()));
            PAIMON_RETURN_NOT_OK(file->Close());
            meta->extra_files = {index_name};
        }
        return meta;
    }

    std::shared_ptr<VectorSearch> MakeVectorSearch(const std::string& field) const {
        return std::make_shared<VectorSearch>(
            field, /*limit=*/2, std::vector<float>{1.0f, 2.0f}, /*pre_filter=*/nullptr,
            /*predicate=*/nullptr, VectorSearch::DistanceType::EUCLIDEAN,
            std::map<std::string, std::string>{});
    }

    std::shared_ptr<FullTextSearch> MakeFullTextSearch(const std::string& field) const {
        return std::make_shared<FullTextSearch>(field, R"({"match":{"query":"paimon"}})",
                                                /*limit=*/2);
    }

    Result<std::shared_ptr<ScoredFileIndexResult>> SearchEmbedding(
        FileIndexEvaluator* evaluator) const {
        auto search = MakeVectorSearch("embedding");
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<FileIndexReader> reader,
                               evaluator->GetSearchReader(
                                   search->field_name, FileIndexReader::SearchType::VECTOR_SEARCH));
        return reader->VisitVectorSearch(search);
    }

    Result<std::shared_ptr<ScoredFileIndexResult>> SearchTitle(
        FileIndexEvaluator* evaluator) const {
        auto search = MakeFullTextSearch("title");
        PAIMON_ASSIGN_OR_RAISE(
            std::shared_ptr<FileIndexReader> reader,
            evaluator->GetSearchReader(search->field_name,
                                       FileIndexReader::SearchType::FULL_TEXT_SEARCH));
        return reader->VisitFullTextSearch(search);
    }

    void CheckSearchError(SearchIndexType index_type, const std::shared_ptr<DataFileMeta>& meta,
                          const std::string& field, const std::string& message) const {
        ASSERT_OK_AND_ASSIGN(auto evaluator, FileIndexEvaluator::Create(
                                                 data_schema_, core_options_.ToMap(), path_factory_,
                                                 meta, fs_, /*cache=*/nullptr, pool_));
        auto type = index_type == SearchIndexType::VECTOR
                        ? FileIndexReader::SearchType::VECTOR_SEARCH
                        : FileIndexReader::SearchType::FULL_TEXT_SEARCH;
        ASSERT_NOK_WITH_MSG(evaluator->GetSearchReader(field, type), message);
    }

    void CheckInvalidSearchIndexes(SearchIndexType index_type) const {
        const std::string field = index_type == SearchIndexType::VECTOR ? "embedding" : "title";
        const std::string search_type =
            index_type == SearchIndexType::VECTOR ? "VECTOR_SEARCH" : "FULL_TEXT_SEARCH";
        const std::string identifier = index_type == SearchIndexType::VECTOR
                                           ? MockSearchFileIndex::VECTOR_IDENTIFIER
                                           : MockSearchFileIndex::FULL_TEXT_IDENTIFIER;
        ASSERT_OK_AND_ASSIGN(
            std::shared_ptr<Bytes> bytes,
            MockSearchFileIndex::MakeIndex(field, identifier, {{3, 0.75f}, {1, 0.25f}}, pool_));
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<DataFileMeta> meta, MakeIndex(bytes));
        CheckSearchError(index_type, meta, "missing",
                         "Search field 'missing' does not exist in data schema");

        ASSERT_OK_AND_ASSIGN(bytes,
                             MockSearchFileIndex::MakeIndex("another-field", identifier,
                                                            {{3, 0.75f}, {1, 0.25f}}, pool_));
        ASSERT_OK_AND_ASSIGN(meta, MakeIndex(bytes));
        CheckSearchError(index_type, meta, field,
                         "No File Index reader supports " + search_type + " for field '" + field +
                             "' in data file '" + meta->file_name + "'");

        FileIndexFormat::ColumnIndexes indexes;
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<Bytes> payload,
                             MockSearchFileIndex::MakePayload({{3, 0.75f}, {1, 0.25f}}, pool_));
        const std::string another_identifier = "another-" + identifier;
        auto* factories = FactoryCreator::GetInstance();
        if (!factories->Create(another_identifier)) {
            std::unique_ptr<FileIndexerFactory> factory;
            if (index_type == SearchIndexType::VECTOR) {
                factory = std::make_unique<MockVectorSearchFileIndexFactory>();
            } else {
                factory = std::make_unique<MockFullTextSearchFileIndexFactory>();
            }
            factories->Register(another_identifier, factory.release());
        }
        indexes[field][identifier] = payload;
        indexes[field][another_identifier] = nullptr;
        ASSERT_OK_AND_ASSIGN(bytes, MockSearchFileIndex::Serialize(indexes, pool_));
        ASSERT_OK_AND_ASSIGN(meta, MakeIndex(bytes));
        CheckSearchError(index_type, meta, field,
                         "Multiple File Index readers support " + search_type + " for field '" +
                             field + "' in data file '" + meta->file_name + "'");

        meta->embedded_index.reset();
        meta->extra_files.clear();
        CheckSearchError(index_type, meta, field,
                         "has no File Index for search field '" + field + "'");
    }

    std::unique_ptr<UniqueTestDirectory> dir_;
    std::shared_ptr<DataFilePathFactory> path_factory_;
    const std::string statistics_index_type_ = "evaluator-statistics-full-text";
    const std::string vector_statistics_index_type_ = "evaluator-statistics-vector";
    std::shared_ptr<MockSearchFileIndex::Statistics> statistics_ =
        std::make_shared<MockSearchFileIndex::Statistics>();
};

TEST_P(FileIndexSearchEvaluatorTest, TestVectorSearchReadsIndexWithScores) {
    FileIndexFormat::ColumnIndexes indexes;
    ASSERT_OK_AND_ASSIGN(indexes["embedding"][vector_statistics_index_type_],
                         MockSearchFileIndex::MakePayload({{3, 0.75f}, {1, 0.25f}}, pool_));
    indexes["embedding"]["bitmap"] = nullptr;
    indexes["embedding"]["unregistered-empty-index"] = nullptr;
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Bytes> bytes,
                         MockSearchFileIndex::Serialize(indexes, pool_));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<DataFileMeta> meta, MakeIndex(bytes));
    ASSERT_OK_AND_ASSIGN(auto evaluator, FileIndexEvaluator::Create(
                                             data_schema_, core_options_.ToMap(), path_factory_,
                                             meta, fs_, /*cache=*/nullptr, pool_));
    ASSERT_OK_AND_ASSIGN(auto result, SearchEmbedding(evaluator.get()));
    ASSERT_TRUE(result);
    EXPECT_EQ(RoaringBitmap32::From({1, 3}), result->GetRowPositions());
    EXPECT_EQ(std::vector<float>({0.25f, 0.75f}), result->GetScores());
    ASSERT_EQ(statistics_->executions.size(), 1);
    ASSERT_EQ(statistics_->executions.front().field_name, "embedding");
    ASSERT_TRUE(statistics_->executions.front().needs_scores);
}

TEST_P(FileIndexSearchEvaluatorTest, TestFullTextSearchReadsIndexWithScores) {
    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<Bytes> bytes,
        MockSearchFileIndex::MakeIndex("title", MockSearchFileIndex::FULL_TEXT_IDENTIFIER,
                                       {{3, 0.75f}, {1, 0.25f}}, pool_));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<DataFileMeta> meta, MakeIndex(bytes));
    ASSERT_OK_AND_ASSIGN(auto evaluator, FileIndexEvaluator::Create(
                                             data_schema_, core_options_.ToMap(), path_factory_,
                                             meta, fs_, /*cache=*/nullptr, pool_));
    ASSERT_OK_AND_ASSIGN(auto result, SearchTitle(evaluator.get()));
    ASSERT_TRUE(result);
    ASSERT_EQ(result->GetRowPositions(), RoaringBitmap32::From({1, 3}));
    ASSERT_EQ(result->GetScores(), std::vector<float>({0.25f, 0.75f}));
}

TEST_P(FileIndexSearchEvaluatorTest, TestEmptyVectorSearchIndex) {
    FileIndexFormat::ColumnIndexes indexes;
    indexes["embedding"][MockSearchFileIndex::VECTOR_IDENTIFIER] = nullptr;
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Bytes> bytes,
                         MockSearchFileIndex::Serialize(indexes, pool_));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<DataFileMeta> meta, MakeIndex(bytes));
    ASSERT_OK_AND_ASSIGN(auto evaluator, FileIndexEvaluator::Create(
                                             data_schema_, core_options_.ToMap(), path_factory_,
                                             meta, fs_, /*cache=*/nullptr, pool_));
    ASSERT_OK_AND_ASSIGN(auto vector_result, SearchEmbedding(evaluator.get()));
    ASSERT_TRUE(vector_result);
    EXPECT_TRUE(vector_result->IsEmpty());
    EXPECT_TRUE(vector_result->GetScores().empty());
}

TEST_P(FileIndexSearchEvaluatorTest, TestEmptyFullTextSearchIndex) {
    FileIndexFormat::ColumnIndexes indexes;
    indexes["title"][MockSearchFileIndex::FULL_TEXT_IDENTIFIER] = nullptr;
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Bytes> bytes,
                         MockSearchFileIndex::Serialize(indexes, pool_));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<DataFileMeta> meta, MakeIndex(bytes));
    ASSERT_OK_AND_ASSIGN(auto evaluator, FileIndexEvaluator::Create(
                                             data_schema_, core_options_.ToMap(), path_factory_,
                                             meta, fs_, /*cache=*/nullptr, pool_));
    ASSERT_OK_AND_ASSIGN(auto text_result, SearchTitle(evaluator.get()));
    ASSERT_TRUE(text_result);
    ASSERT_TRUE(text_result->IsEmpty());
    ASSERT_TRUE(text_result->GetScores().empty());
}

TEST_P(FileIndexSearchEvaluatorTest, TestInvalidVectorSearchIndexes) {
    CheckInvalidSearchIndexes(SearchIndexType::VECTOR);
}

TEST_P(FileIndexSearchEvaluatorTest, TestInvalidFullTextSearchIndexes) {
    CheckInvalidSearchIndexes(SearchIndexType::FULL_TEXT);
}

TEST_P(FileIndexSearchEvaluatorTest, TestEvaluateNullPredicateAndMissingIndex) {
    FileIndexFormat::ColumnIndexes indexes;
    indexes["title"]["bitmap"] = nullptr;
    ASSERT_OK_AND_ASSIGN(auto bytes, MockSearchFileIndex::Serialize(indexes, pool_));
    ASSERT_OK_AND_ASSIGN(auto meta, MakeIndex(bytes));
    ASSERT_OK_AND_ASSIGN(auto evaluator, FileIndexEvaluator::Create(
                                             data_schema_, core_options_.ToMap(), path_factory_,
                                             meta, fs_, /*cache=*/nullptr, pool_));
    ASSERT_OK_AND_ASSIGN(auto result, evaluator->Evaluate(nullptr));
    ASSERT_EQ(result, FileIndexResult::Remain());

    meta->embedded_index.reset();
    meta->extra_files.clear();
    auto missing = PredicateBuilder::IsNull(2, "missing", FieldType::INT);
    ASSERT_OK_AND_ASSIGN(
        evaluator, FileIndexEvaluator::Create(data_schema_, core_options_.ToMap(), path_factory_,
                                              meta, fs_, /*cache=*/nullptr, pool_));
    ASSERT_OK_AND_ASSIGN(result, evaluator->Evaluate(missing));
    ASSERT_EQ(result, FileIndexResult::Remain());
    ASSERT_OK_AND_ASSIGN(result, evaluator->Evaluate(nullptr));
    ASSERT_EQ(result, FileIndexResult::Remain());
}

TEST_P(FileIndexSearchEvaluatorTest, TestEvaluateValidatesFieldsBeforeAndShortCircuit) {
    FileIndexFormat::ColumnIndexes indexes;
    indexes["title"]["bitmap"] = nullptr;
    ASSERT_OK_AND_ASSIGN(auto bytes, MockSearchFileIndex::Serialize(indexes, pool_));
    ASSERT_OK_AND_ASSIGN(auto meta, MakeIndex(bytes));
    ASSERT_OK_AND_ASSIGN(auto evaluator, FileIndexEvaluator::Create(
                                             data_schema_, core_options_.ToMap(), path_factory_,
                                             meta, fs_, /*cache=*/nullptr, pool_));
    auto empty = PredicateBuilder::IsNotNull(1, "title", FieldType::STRING);
    ASSERT_OK_AND_ASSIGN(auto result, evaluator->Evaluate(empty));
    ASSERT_OK_AND_ASSIGN(bool remain, result->IsRemain());
    ASSERT_FALSE(remain);

    auto missing = PredicateBuilder::IsNull(2, "z_missing", FieldType::INT);
    ASSERT_OK_AND_ASSIGN(auto predicate, PredicateBuilder::And({empty, missing}));
    ASSERT_NOK_WITH_MSG(evaluator->Evaluate(predicate), "z_missing");
}

TEST_P(FileIndexSearchEvaluatorTest, TestSessionReturnsQueryScores) {
    MockSearchFileIndex::QueryMatches queries = {
        {"apple", {{{3, 0.9f}, {1, 0.5f}, {2, 0.3f}}, 0.75}},
        {"pear", {{{0, 0.8f}, {2, 0.2f}}, std::nullopt}}};
    ASSERT_OK_AND_ASSIGN(auto bytes, MockSearchFileIndex::MakeQueryIndex(
                                         "title", statistics_index_type_, queries, pool_));
    ASSERT_OK_AND_ASSIGN(auto meta, MakeIndex(bytes));
    ASSERT_OK_AND_ASSIGN(auto evaluator, FileIndexEvaluator::Create(
                                             data_schema_, core_options_.ToMap(), path_factory_,
                                             meta, fs_, /*cache=*/nullptr, pool_));
    ASSERT_OK(evaluator->GetSearchReader("title", FileIndexReader::SearchType::FULL_TEXT_MATCH));
    ASSERT_OK_AND_ASSIGN(
        auto search_reader,
        evaluator->GetSearchReader("title", FileIndexReader::SearchType::FULL_TEXT_SEARCH));
    ASSERT_TRUE(statistics_->executions.empty());
    ASSERT_OK_AND_ASSIGN(auto predicate, PredicateBuilder::FullTextMatch(
                                             1, FieldType::STRING,
                                             std::make_shared<FullTextMatch>("title", "apple")));
    auto leaf = std::dynamic_pointer_cast<LeafPredicate>(predicate);
    ASSERT_TRUE(leaf);
    ASSERT_OK_AND_ASSIGN(auto estimate, evaluator->EstimateSelectivity(leaf));
    ASSERT_EQ(estimate, 0.75);
    ASSERT_OK_AND_ASSIGN(auto result, evaluator->QueryLeaf(leaf, true, nullptr));
    auto scored = std::dynamic_pointer_cast<ScoredFileIndexResult>(result);
    ASSERT_TRUE(scored);
    ASSERT_EQ(scored->GetRowPositions(), RoaringBitmap32::From({1, 2, 3}));
    ASSERT_TRUE(scored->IsExact());
    ASSERT_EQ(scored->GetScores(), std::vector<float>({0.5f, 0.3f, 0.9f}));
    ASSERT_EQ(statistics_->executions.size(), 1);
    ASSERT_TRUE(statistics_->executions.back().needs_scores);
    ASSERT_OK_AND_ASSIGN(result, evaluator->QueryLeaf(leaf, false, nullptr));
    CheckResult(result, {1, 2, 3});
    ASSERT_TRUE(result->IsExact());
    ASSERT_FALSE(statistics_->executions.back().needs_scores);

    auto include = RoaringBitmap64::From({0, 2});
    auto search = std::make_shared<FullTextSearch>("title", "pear", 1, include);
    ASSERT_OK_AND_ASSIGN(scored, search_reader->VisitFullTextSearch(search));
    ASSERT_TRUE(scored);
    ASSERT_EQ(scored->GetRowPositions(), RoaringBitmap32::From({0}));
    ASSERT_EQ(scored->GetScores(), std::vector<float>({0.8f}));
    ASSERT_TRUE(statistics_->executions.back().needs_scores);
    ASSERT_EQ(statistics_->executions.size(), 3);

    ASSERT_OK_AND_ASSIGN(
        auto pear, PredicateBuilder::FullTextMatch(
                       1, FieldType::STRING, std::make_shared<FullTextMatch>("title", "pear")));
    ASSERT_OK_AND_ASSIGN(auto conjunction, PredicateBuilder::And({predicate, pear}));
    ASSERT_OK_AND_ASSIGN(result, evaluator->Evaluate(conjunction));
    CheckResult(result, {2});
    ASSERT_EQ(statistics_->executions.size(), 5);
    ASSERT_FALSE(statistics_->executions[3].include_row_ids);
    ASSERT_EQ(statistics_->executions[4].include_row_ids, RoaringBitmap64::From({1, 2, 3}));
    ASSERT_OK_AND_ASSIGN(auto disjunction, PredicateBuilder::Or({predicate, pear}));
    ASSERT_OK_AND_ASSIGN(result, evaluator->Evaluate(disjunction));
    CheckResult(result, {0, 1, 2, 3});
    ASSERT_EQ(statistics_->executions.size(), 7);
    ASSERT_FALSE(statistics_->executions[5].include_row_ids);
    ASSERT_FALSE(statistics_->executions[6].include_row_ids);

    ASSERT_OK_AND_ASSIGN(
        auto restricted,
        PredicateBuilder::FullTextMatch(
            1, FieldType::STRING,
            std::make_shared<FullTextMatch>("title", "apple", RoaringBitmap64::From({1, 3}))));
    auto restricted_leaf = std::dynamic_pointer_cast<LeafPredicate>(restricted);
    ASSERT_TRUE(restricted_leaf);
    ASSERT_OK_AND_ASSIGN(result, evaluator->QueryLeaf(restricted_leaf, false, nullptr));
    CheckResult(result, {1, 3});
    ASSERT_FALSE(statistics_->executions.back().needs_scores);
    ASSERT_OK_AND_ASSIGN(result, evaluator->QueryLeaf(restricted_leaf, true, nullptr));
    scored = std::dynamic_pointer_cast<ScoredFileIndexResult>(result);
    ASSERT_TRUE(scored);
    ASSERT_EQ(scored->GetRowPositions(), RoaringBitmap32::From({1, 3}));
    ASSERT_EQ(scored->GetScores(), std::vector<float>({0.5f, 0.9f}));
    ASSERT_TRUE(statistics_->executions.back().needs_scores);
    ASSERT_EQ(statistics_->executions.size(), 9);
    auto candidates = RoaringBitmap32::From({0, 3});
    ASSERT_OK_AND_ASSIGN(result, evaluator->QueryLeaf(restricted_leaf, true, &candidates));
    scored = std::dynamic_pointer_cast<ScoredFileIndexResult>(result);
    ASSERT_TRUE(scored);
    ASSERT_TRUE(result->IsExact());
    ASSERT_EQ(scored->GetRowPositions(), RoaringBitmap32::From({3}));
    ASSERT_EQ(scored->GetScores(), std::vector<float>({0.9f}));
    ASSERT_EQ(statistics_->executions.back().include_row_ids, RoaringBitmap64::From({3}));

    // Siblings in OR receive the same outer candidates, never each other's matches.
    ASSERT_OK_AND_ASSIGN(auto nested, PredicateBuilder::And({restricted, disjunction}));
    ASSERT_OK_AND_ASSIGN(result, evaluator->Evaluate(nested));
    CheckResult(result, {1, 3});
    ASSERT_EQ(statistics_->executions.size(), 13);
    ASSERT_EQ(statistics_->executions[11].include_row_ids, RoaringBitmap64::From({1, 3}));
    ASSERT_EQ(statistics_->executions[12].include_row_ids, RoaringBitmap64::From({1, 3}));
}

TEST_P(FileIndexSearchEvaluatorTest, TestSessionScalarAndSearchReadersCanCoexist) {
    auto field = arrow::field("title", arrow::utf8());
    ASSERT_OK_AND_ASSIGN(auto writer, BitmapFileIndexWriter::Create(field, {}, pool_));
    auto array_result = arrow::ipc::internal::json::ArrayFromJSON(
        arrow::struct_({field}), R"([["a"], ["b"], ["a"], ["b"]])");
    ASSERT_TRUE(array_result.ok()) << array_result.status().ToString();
    auto array = array_result.ValueUnsafe();
    ::ArrowArray c_array;
    ASSERT_TRUE(arrow::ExportArray(*array, &c_array).ok());
    ASSERT_OK(writer->AddBatch(&c_array));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Bytes> bitmap_payload, writer->SerializedBytes());
    ASSERT_OK_AND_ASSIGN(auto search_payload,
                         MockSearchFileIndex::MakePayload({{3, 0.9f}, {1, 0.5f}}, pool_));
    FileIndexFormat::ColumnIndexes indexes;
    indexes["title"]["bitmap"] = bitmap_payload;
    indexes["title"][statistics_index_type_] = search_payload;
    ASSERT_OK_AND_ASSIGN(auto bytes, MockSearchFileIndex::Serialize(indexes, pool_));
    ASSERT_OK_AND_ASSIGN(auto meta, MakeIndex(bytes));
    ASSERT_OK_AND_ASSIGN(auto evaluator, FileIndexEvaluator::Create(
                                             data_schema_, core_options_.ToMap(), path_factory_,
                                             meta, fs_, /*cache=*/nullptr, pool_));
    ASSERT_OK(evaluator->GetSearchReader("title", FileIndexReader::SearchType::FULL_TEXT_MATCH));
    ASSERT_NOK_WITH_MSG(
        evaluator->GetSearchReader("title", FileIndexReader::SearchType::VECTOR_SEARCH),
        "No File Index reader supports");
    ASSERT_TRUE(statistics_->executions.empty());
    auto scalar = std::dynamic_pointer_cast<LeafPredicate>(
        PredicateBuilder::Equal(1, "title", FieldType::STRING, Literal(FieldType::STRING, "a", 1)));
    ASSERT_TRUE(scalar);
    ASSERT_OK_AND_ASSIGN(auto estimate, evaluator->EstimateSelectivity(scalar));
    ASSERT_FALSE(estimate.has_value());
    ASSERT_OK_AND_ASSIGN(auto result, evaluator->QueryLeaf(scalar, false, nullptr));
    CheckResult(result, {0, 2});
    ASSERT_TRUE(result->IsExact());
    ASSERT_OK_AND_ASSIGN(auto contains,
                         PredicateBuilder::Contains(1, "title", FieldType::STRING,
                                                    Literal(FieldType::STRING, "a", 1)));
    auto unsupported = std::dynamic_pointer_cast<LeafPredicate>(contains);
    ASSERT_TRUE(unsupported);
    ASSERT_OK_AND_ASSIGN(result, evaluator->QueryLeaf(unsupported, false, nullptr));
    ASSERT_EQ(result, FileIndexResult::Remain());
    ASSERT_FALSE(result->IsExact());
    auto other =
        PredicateBuilder::Equal(1, "title", FieldType::STRING, Literal(FieldType::STRING, "b", 1));
    ASSERT_OK_AND_ASSIGN(auto disjunction, PredicateBuilder::Or({scalar, other}));
    ASSERT_OK_AND_ASSIGN(result, evaluator->Evaluate(disjunction));
    CheckResult(result, {0, 1, 2, 3});
    ASSERT_TRUE(result->IsExact());

    // An exact leaf must not make an unsupported sibling exact, in either order.
    for (const auto& children : {std::vector<std::shared_ptr<Predicate>>{scalar, unsupported},
                                 std::vector<std::shared_ptr<Predicate>>{unsupported, scalar}}) {
        ASSERT_OK_AND_ASSIGN(auto conjunction, PredicateBuilder::And(children));
        ASSERT_OK_AND_ASSIGN(result, evaluator->Evaluate(conjunction));
        CheckResult(result, {0, 2});
        ASSERT_FALSE(result->IsExact());
        ASSERT_OK_AND_ASSIGN(auto mixed_disjunction, PredicateBuilder::Or(children));
        ASSERT_OK_AND_ASSIGN(result, evaluator->Evaluate(mixed_disjunction));
        ASSERT_EQ(result, FileIndexResult::Remain());
        ASSERT_FALSE(result->IsExact());
    }
    ASSERT_OK_AND_ASSIGN(auto search_result, SearchTitle(evaluator.get()));
    ASSERT_EQ(search_result->GetRowPositions(), RoaringBitmap32::From({1, 3}));
    ASSERT_EQ(search_result->GetScores(), std::vector<float>({0.5f, 0.9f}));
    ASSERT_EQ(statistics_->executions.size(), 1);
    ASSERT_TRUE(statistics_->executions.back().needs_scores);
}

TEST_P(FileIndexSearchEvaluatorTest, TestScalarIndexesUseFirstExactResult) {
    auto make_bitmap_result = [](const RoaringBitmap32& rows, bool is_exact) {
        return std::make_shared<BitmapIndexResult>(
            [rows]() -> Result<RoaringBitmap32> { return rows; }, is_exact);
    };
    auto first = std::make_shared<CandidateIndexState>();
    first->result = make_bitmap_result(RoaringBitmap32::From({0, 2, 3}), /*is_exact=*/true);
    auto second = std::make_shared<CandidateIndexState>();
    second->result = first->result;
    auto* factories = FactoryCreator::GetInstance();
    auto first_factory = std::make_unique<CandidateIndexFactory>("candidate-first", first);
    auto second_factory = std::make_unique<CandidateIndexFactory>("candidate-second", second);
    factories->Register("candidate-first", first_factory.release());
    factories->Register("candidate-second", second_factory.release());
    ScopeGuard unregister([factories]() {
        factories->TEST_Unregister("candidate-first");
        factories->TEST_Unregister("candidate-second");
    });
    ASSERT_OK_AND_ASSIGN(auto payload, MockSearchFileIndex::MakePayload({{0, 0.0f}}, pool_));
    FileIndexFormat::ColumnIndexes indexes;
    indexes["title"]["candidate-first"] = payload;
    indexes["title"]["candidate-second"] = payload;
    ASSERT_OK_AND_ASSIGN(auto bytes, MockSearchFileIndex::Serialize(indexes, pool_));
    ASSERT_OK_AND_ASSIGN(auto meta, MakeIndex(bytes));
    ASSERT_OK_AND_ASSIGN(auto evaluator, FileIndexEvaluator::Create(
                                             data_schema_, core_options_.ToMap(), path_factory_,
                                             meta, fs_, /*cache=*/nullptr, pool_));
    auto predicate = std::dynamic_pointer_cast<LeafPredicate>(
        PredicateBuilder::Equal(1, "title", FieldType::STRING, Literal(FieldType::STRING, "a", 1)));
    auto candidates = RoaringBitmap32::From({0, 1, 2});
    ASSERT_OK_AND_ASSIGN(auto result, evaluator->QueryLeaf(predicate, false, &candidates));
    CheckResult(result, {0, 2});
    ASSERT_TRUE(result->IsExact());
    ASSERT_EQ(first->candidates.size(), 1);
    ASSERT_EQ(first->candidates.back(), candidates);
    ASSERT_TRUE(second->candidates.empty());

    // An exact empty result also stops evaluation of subsequent indexes.
    first->result = make_bitmap_result(RoaringBitmap32(), /*is_exact=*/true);
    ASSERT_OK_AND_ASSIGN(result, evaluator->QueryLeaf(predicate, false, &candidates));
    CheckResult(result, {});
    ASSERT_TRUE(result->IsExact());
    ASSERT_TRUE(second->candidates.empty());

    first->result = FileIndexResult::Skip();
    ASSERT_OK_AND_ASSIGN(result, evaluator->QueryLeaf(predicate, false, &candidates));
    ASSERT_EQ(result, FileIndexResult::Skip());
    ASSERT_TRUE(result->IsExact());
    ASSERT_TRUE(second->candidates.empty());

    // Prefer an exact result over earlier candidate supersets.
    second->result = make_bitmap_result(RoaringBitmap32::From({2, 3}), /*is_exact=*/true);
    for (const RoaringBitmap32& rows :
         {RoaringBitmap32::From({0, 2}), RoaringBitmap32::From({0, 1, 2})}) {
        first->result = make_bitmap_result(rows, /*is_exact=*/false);
        const size_t executions = second->candidates.size();
        ASSERT_OK_AND_ASSIGN(result, evaluator->QueryLeaf(predicate, false, &candidates));
        CheckResult(result, {2});
        ASSERT_TRUE(result->IsExact());
        ASSERT_EQ(second->candidates.size(), executions + 1);
        ASSERT_EQ(second->candidates.back(), candidates);
    }

    // An unsupported first index leaves the full input scope for the next index.
    first->result = FileIndexResult::Remain();
    ASSERT_OK_AND_ASSIGN(result, evaluator->QueryLeaf(predicate, false, &candidates));
    CheckResult(result, {2});
    ASSERT_TRUE(result->IsExact());
    ASSERT_EQ(second->candidates.back(), candidates);

    // Without an exact result, intersect all candidate supersets.
    second->result = make_bitmap_result(RoaringBitmap32::From({2, 3}), /*is_exact=*/false);
    for (bool remain : {false, true}) {
        if (remain) {
            first->result = FileIndexResult::Remain();
        } else {
            first->result = make_bitmap_result(RoaringBitmap32::From({0, 2}), /*is_exact=*/false);
        }
        for (const RoaringBitmap32* scope :
             std::vector<const RoaringBitmap32*>{&candidates, nullptr}) {
            ASSERT_OK_AND_ASSIGN(result, evaluator->QueryLeaf(predicate, false, scope));
            if (remain && !scope) {
                CheckResult(result, {2, 3});
            } else {
                CheckResult(result, {2});
            }
            ASSERT_FALSE(result->IsExact());
            ASSERT_EQ(first->candidates.back(), second->candidates.back());
        }
    }
    second->result = FileIndexResult::Remain();
    ASSERT_OK_AND_ASSIGN(result, evaluator->QueryLeaf(predicate, false, &candidates));
    CheckResult(result, {0, 1, 2});
    ASSERT_FALSE(result->IsExact());

    ASSERT_OK_AND_ASSIGN(result, evaluator->QueryLeaf(predicate, false, nullptr));
    ASSERT_EQ(result, FileIndexResult::Remain());

    // An empty superset proves that there are no matches and stops later readers.
    first->result = make_bitmap_result(RoaringBitmap32(), /*is_exact=*/false);
    const size_t executions = second->candidates.size();
    ASSERT_OK_AND_ASSIGN(result, evaluator->QueryLeaf(predicate, false, &candidates));
    ASSERT_EQ(result, FileIndexResult::Skip());
    ASSERT_EQ(second->candidates.size(), executions);

    first->result = make_bitmap_result(RoaringBitmap32::From({0}), /*is_exact=*/false);
    second->result = make_bitmap_result(RoaringBitmap32::From({2}), /*is_exact=*/false);
    ASSERT_OK_AND_ASSIGN(result, evaluator->QueryLeaf(predicate, false, &candidates));
    ASSERT_EQ(result, FileIndexResult::Skip());

    RoaringBitmap32 empty_candidates;
    const size_t first_executions = first->candidates.size();
    const size_t second_executions = second->candidates.size();
    ASSERT_OK_AND_ASSIGN(result, evaluator->QueryLeaf(predicate, false, &empty_candidates));
    ASSERT_EQ(result, FileIndexResult::Skip());
    ASSERT_TRUE(result->IsExact());
    ASSERT_EQ(first->candidates.size(), first_executions);
    ASSERT_EQ(second->candidates.size(), second_executions);
}

TEST_P(FileIndexSearchEvaluatorTest, TestPreservesReaderResultAndExactness) {
    auto state = std::make_shared<CandidateIndexState>();
    auto* factories = FactoryCreator::GetInstance();
    auto factory = std::make_unique<CandidateIndexFactory>("provided-result", state);
    factories->Register("provided-result", factory.release());
    ScopeGuard unregister([factories]() { factories->TEST_Unregister("provided-result"); });
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Bytes> payload,
                         MockSearchFileIndex::MakePayload({{0, 0.0f}}, pool_));
    FileIndexFormat::ColumnIndexes indexes;
    indexes["title"]["provided-result"] = payload;
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Bytes> bytes,
                         MockSearchFileIndex::Serialize(indexes, pool_));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<DataFileMeta> meta, MakeIndex(bytes));
    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<FileIndexEvaluator> evaluator,
        FileIndexEvaluator::Create(data_schema_, core_options_.ToMap(), path_factory_, meta, fs_,
                                   /*cache=*/nullptr, pool_));
    auto scalar = std::dynamic_pointer_cast<LeafPredicate>(
        PredicateBuilder::Equal(1, "title", FieldType::STRING, Literal(FieldType::STRING, "a", 1)));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> predicate,
                         PredicateBuilder::FullTextMatch(
                             1, FieldType::STRING, std::make_shared<FullTextMatch>("title", "a")));
    auto full_text = std::dynamic_pointer_cast<LeafPredicate>(predicate);
    ASSERT_TRUE(scalar);
    ASSERT_TRUE(full_text);
    for (bool empty : {false, true}) {
        const RoaringBitmap32 rows = empty ? RoaringBitmap32() : RoaringBitmap32::From({1, 3});
        for (bool is_exact : {false, true}) {
            state->result = std::make_shared<BitmapIndexResult>(
                [rows]() -> Result<RoaringBitmap32> { return rows; }, is_exact);
            for (const auto& leaf : {scalar, full_text}) {
                ASSERT_OK_AND_ASSIGN(std::shared_ptr<FileIndexResult> result,
                                     evaluator->QueryLeaf(leaf, false, nullptr));
                if (leaf == scalar && !is_exact && empty) {
                    ASSERT_EQ(result, FileIndexResult::Skip());
                    ASSERT_TRUE(result->IsExact());
                } else {
                    if (leaf == scalar && !is_exact) {
                        // Combining inexact scalar results may materialize a new bitmap result.
                        CheckResult(result, {1, 3});
                    } else {
                        ASSERT_EQ(result, state->result);
                    }
                    ASSERT_EQ(result->IsExact(), is_exact);
                }
            }
            std::vector<float> scores =
                empty ? std::vector<float>() : std::vector<float>({0.5f, 0.9f});
            ASSERT_OK_AND_ASSIGN(
                state->result,
                ScoredFileIndexResult::Create(RoaringBitmap32(rows), std::move(scores), is_exact));
            ASSERT_OK_AND_ASSIGN(std::shared_ptr<FileIndexResult> result,
                                 evaluator->QueryLeaf(full_text, true, nullptr));
            ASSERT_EQ(result, state->result);
            ASSERT_EQ(result->IsExact(), is_exact);
        }
    }
    state->supports_windows = true;
    ASSERT_OK_AND_ASSIGN(state->result,
                         BitmapIndexResult::Create(RoaringBitmap32::From({1}), true));
    ASSERT_NOK_WITH_MSG(evaluator->QueryLeafWindow(full_text, true, nullptr, 0, 2),
                        "did not return requested scores");
    state->result = FileIndexResult::Remain();
    ASSERT_NOK_WITH_MSG(evaluator->QueryLeafWindow(full_text, false, nullptr, 0, 2),
                        "did not return row positions");
}

TEST_P(FileIndexSearchEvaluatorTest, TestSessionPrecheckAndMissingScalarIndex) {
    ASSERT_OK_AND_ASSIGN(auto bytes, MockSearchFileIndex::MakeIndex("title", statistics_index_type_,
                                                                    {{1, 0.5f}}, pool_));
    ASSERT_OK_AND_ASSIGN(auto meta, MakeIndex(bytes));
    ASSERT_OK_AND_ASSIGN(auto evaluator, FileIndexEvaluator::Create(
                                             data_schema_, core_options_.ToMap(), path_factory_,
                                             meta, fs_, /*cache=*/nullptr, pool_));
    ASSERT_NOK_WITH_MSG(
        evaluator->GetSearchReader("embedding", FileIndexReader::SearchType::VECTOR_SEARCH),
        "No File Index reader supports");
    ASSERT_NOK_WITH_MSG(
        evaluator->GetSearchReader("missing", FileIndexReader::SearchType::FULL_TEXT_MATCH),
        "does not exist in data schema");
    ASSERT_OK(evaluator->GetSearchReader("title", FileIndexReader::SearchType::FULL_TEXT_MATCH));
    ASSERT_TRUE(statistics_->executions.empty());
    auto scalar = std::dynamic_pointer_cast<LeafPredicate>(
        PredicateBuilder::IsNull(0, "embedding", FieldType::ARRAY));
    ASSERT_TRUE(scalar);
    ASSERT_OK_AND_ASSIGN(auto result, evaluator->QueryLeaf(scalar, false, nullptr));
    ASSERT_EQ(result, FileIndexResult::Remain());
    ASSERT_FALSE(result->IsExact());
    ASSERT_OK_AND_ASSIGN(auto estimate, evaluator->EstimateSelectivity(scalar));
    ASSERT_FALSE(estimate.has_value());

    meta->embedded_index.reset();
    meta->extra_files.clear();
    ASSERT_OK_AND_ASSIGN(
        evaluator, FileIndexEvaluator::Create(data_schema_, core_options_.ToMap(), path_factory_,
                                              meta, fs_, /*cache=*/nullptr, pool_));
    ASSERT_NOK_WITH_MSG(
        evaluator->GetSearchReader("title", FileIndexReader::SearchType::FULL_TEXT_MATCH),
        "has no File Index");
    ASSERT_OK_AND_ASSIGN(result, evaluator->QueryLeaf(scalar, false, nullptr));
    ASSERT_EQ(result, FileIndexResult::Remain());
    ASSERT_FALSE(result->IsExact());
}

TEST_P(FileIndexSearchEvaluatorTest, TestEmptyScalarIndexDoesNotProvideSearchCapability) {
    FileIndexFormat::ColumnIndexes indexes;
    indexes["title"]["bitmap"] = nullptr;
    ASSERT_OK_AND_ASSIGN(auto bytes, MockSearchFileIndex::Serialize(indexes, pool_));
    ASSERT_OK_AND_ASSIGN(auto meta, MakeIndex(bytes));
    ASSERT_OK_AND_ASSIGN(auto evaluator, FileIndexEvaluator::Create(
                                             data_schema_, core_options_.ToMap(), path_factory_,
                                             meta, fs_, /*cache=*/nullptr, pool_));
    ASSERT_NOK_WITH_MSG(
        evaluator->GetSearchReader("title", FileIndexReader::SearchType::FULL_TEXT_MATCH),
        "No File Index reader supports FULL_TEXT_MATCH for field 'title' in data file "
        "'data-search.orc'");
    ASSERT_NOK_WITH_MSG(
        evaluator->GetSearchReader("title", FileIndexReader::SearchType::FULL_TEXT_SEARCH),
        "No File Index reader supports FULL_TEXT_SEARCH for field 'title' in data file "
        "'data-search.orc'");
    ASSERT_NOK_WITH_MSG(
        evaluator->GetSearchReader("title", FileIndexReader::SearchType::VECTOR_SEARCH),
        "No File Index reader supports VECTOR_SEARCH for field 'title' in data file "
        "'data-search.orc'");

    ASSERT_OK_AND_ASSIGN(indexes["title"][MockSearchFileIndex::FULL_TEXT_IDENTIFIER],
                         MockSearchFileIndex::MakePayload({{1, 0.5f}}, pool_));
    ASSERT_OK_AND_ASSIGN(bytes, MockSearchFileIndex::Serialize(indexes, pool_));
    ASSERT_OK_AND_ASSIGN(meta, MakeIndex(bytes));
    ASSERT_OK_AND_ASSIGN(
        evaluator, FileIndexEvaluator::Create(data_schema_, core_options_.ToMap(), path_factory_,
                                              meta, fs_, /*cache=*/nullptr, pool_));
    ASSERT_OK(evaluator->GetSearchReader("title", FileIndexReader::SearchType::FULL_TEXT_MATCH));
    ASSERT_OK_AND_ASSIGN(auto result, SearchTitle(evaluator.get()));
    ASSERT_EQ(result->GetRowPositions(), RoaringBitmap32::From({1}));
    ASSERT_EQ(result->GetScores(), std::vector<float>({0.5f}));
}

TEST_P(FileIndexSearchEvaluatorTest, TestEmptySearchIndexPreservesCapabilityAndScores) {
    FileIndexFormat::ColumnIndexes indexes;
    indexes["title"][MockSearchFileIndex::FULL_TEXT_IDENTIFIER] = nullptr;
    indexes["embedding"][MockSearchFileIndex::VECTOR_IDENTIFIER] = nullptr;
    ASSERT_OK_AND_ASSIGN(auto bytes, MockSearchFileIndex::Serialize(indexes, pool_));
    ASSERT_OK_AND_ASSIGN(auto meta, MakeIndex(bytes));
    ASSERT_OK_AND_ASSIGN(auto evaluator, FileIndexEvaluator::Create(
                                             data_schema_, core_options_.ToMap(), path_factory_,
                                             meta, fs_, /*cache=*/nullptr, pool_));
    ASSERT_OK(evaluator->GetSearchReader("title", FileIndexReader::SearchType::FULL_TEXT_MATCH));
    ASSERT_OK_AND_ASSIGN(
        auto search_reader,
        evaluator->GetSearchReader("title", FileIndexReader::SearchType::FULL_TEXT_SEARCH));
    ASSERT_NOK_WITH_MSG(
        evaluator->GetSearchReader("title", FileIndexReader::SearchType::VECTOR_SEARCH),
        "No File Index reader supports");
    ASSERT_OK(evaluator->GetSearchReader("embedding", FileIndexReader::SearchType::VECTOR_SEARCH));
    ASSERT_NOK_WITH_MSG(
        evaluator->GetSearchReader("embedding", FileIndexReader::SearchType::FULL_TEXT_MATCH),
        "No File Index reader supports");
    ASSERT_OK_AND_ASSIGN(auto predicate, PredicateBuilder::FullTextMatch(
                                             1, FieldType::STRING,
                                             std::make_shared<FullTextMatch>("title", "apple")));
    auto leaf = std::dynamic_pointer_cast<LeafPredicate>(predicate);
    ASSERT_TRUE(leaf);
    ASSERT_OK_AND_ASSIGN(auto result, evaluator->QueryLeaf(leaf, true, nullptr));
    auto scored = std::dynamic_pointer_cast<ScoredFileIndexResult>(result);
    ASSERT_TRUE(scored);
    ASSERT_TRUE(scored->IsEmpty());
    ASSERT_TRUE(scored->GetScores().empty());
    ASSERT_OK_AND_ASSIGN(scored, search_reader->VisitFullTextSearch(MakeFullTextSearch("title")));
    ASSERT_TRUE(scored);
    ASSERT_TRUE(scored->IsExact());
    ASSERT_TRUE(scored->IsEmpty());
}

namespace {

struct SearchReaderOpenState {
    int32_t count = 0;
    bool fail = false;
    std::weak_ptr<MemoryPool> pool;
};

class CacheableSearchReader final : public FileIndexReader {
 public:
    static constexpr int64_t kMemoryUsage = 256;

    CacheableSearchReader(std::shared_ptr<FileIndexReader> delegate,
                          const std::shared_ptr<MemoryPool>& pool)
        : pool_(pool), delegate_(std::move(delegate)), retained_(kMemoryUsage, pool.get()) {}

    bool SupportsSearch(SearchType search_type) const override {
        return delegate_->SupportsSearch(search_type);
    }

    Result<std::shared_ptr<ScoredFileIndexResult>> VisitVectorSearch(
        const std::shared_ptr<VectorSearch>& search) override {
        if (search->query.empty()) {
            return Status::Invalid("Mock vector query cannot be empty");
        }
        return delegate_->VisitVectorSearch(search);
    }

 private:
    std::shared_ptr<MemoryPool> pool_;
    std::shared_ptr<FileIndexReader> delegate_;
    Bytes retained_;
};

class CacheableSearchIndexer final : public FileIndexer {
 public:
    explicit CacheableSearchIndexer(std::shared_ptr<SearchReaderOpenState> state)
        : state_(std::move(state)), delegate_(SearchIndexType::VECTOR, nullptr) {}

    std::shared_ptr<FileIndexReader> CreateEmptyReader() const override {
        return delegate_.CreateEmptyReader();
    }

    Result<std::shared_ptr<FileIndexReader>> CreateReader(
        ::ArrowSchema* schema, int64_t start, int64_t length,
        const std::shared_ptr<InputStream>& input,
        const std::shared_ptr<MemoryPool>& pool) const override {
        ++state_->count;
        state_->pool = pool;
        if (state_->fail) {
            return Status::IOError("Cannot open mock vector index");
        }
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<FileIndexReader> reader,
                               delegate_.CreateReader(schema, start, length, input, pool));
        return std::make_shared<CacheableSearchReader>(std::move(reader), pool);
    }

    Result<std::shared_ptr<FileIndexWriter>> CreateWriter(
        ::ArrowSchema* schema, const std::shared_ptr<MemoryPool>& pool) const override {
        return delegate_.CreateWriter(schema, pool);
    }

 private:
    std::shared_ptr<SearchReaderOpenState> state_;
    MockSearchFileIndexer delegate_;
};

class CacheableSearchFactory final : public FileIndexerFactory {
 public:
    explicit CacheableSearchFactory(std::shared_ptr<SearchReaderOpenState> state)
        : state_(std::move(state)) {}

    const char* Identifier() const override {
        return "mock-cacheable-vector";
    }

    Result<std::unique_ptr<FileIndexer>> Create(
        const std::map<std::string, std::string>&) const override {
        return std::make_unique<CacheableSearchIndexer>(state_);
    }

 private:
    std::shared_ptr<SearchReaderOpenState> state_;
};

class InvalidSearchReaderCache final : public CountingRoutingCache {
 public:
    InvalidSearchReaderCache() : CountingRoutingCache(CacheKind::INDEX_READER, 4096) {}

    Result<std::shared_ptr<CacheValue>> Get(
        const std::shared_ptr<CacheKey>&,
        std::function<Result<std::shared_ptr<CacheValue>>(const std::shared_ptr<CacheKey>&)>)
        override {
        return std::make_shared<ObjectCacheValue<int32_t>>(std::make_shared<int32_t>(7), nullptr,
                                                           sizeof(int32_t));
    }
};

}  // namespace

class FileIndexCacheEvaluatorTest : public FileIndexSearchEvaluatorTest {
 protected:
    void SetUp() override {
        FileIndexSearchEvaluatorTest::SetUp();
        open_state_ = std::make_shared<SearchReaderOpenState>();
        auto factory = std::make_unique<CacheableSearchFactory>(open_state_);
        identifier_ = factory->Identifier();
        auto* factories = FactoryCreator::GetInstance();
        factories->Register(identifier_, factory.release());
        cache_ = std::make_shared<CountingRoutingCache>(CacheKind::INDEX_READER, 1024 * 1024);
    }

    void TearDown() override {
        auto* factories = FactoryCreator::GetInstance();
        factories->TEST_Unregister(identifier_);
        FileIndexSearchEvaluatorTest::TearDown();
    }

    Result<std::shared_ptr<DataFileMeta>> MakeCacheableIndex() const {
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<Bytes> bytes,
                               MockSearchFileIndex::MakeIndex("embedding", identifier_,
                                                              {{3, 0.75f}, {1, 0.25f}}, pool_));
        return MakeIndex(bytes);
    }

    Result<std::shared_ptr<ScoredFileIndexResult>> Search(
        const std::shared_ptr<DataFileMeta>& meta,
        const std::shared_ptr<VectorSearch>& search) const {
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<FileIndexEvaluator> evaluator,
                               FileIndexEvaluator::Create(data_schema_, core_options_.ToMap(),
                                                          path_factory_, meta, fs_, cache_, pool_));
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<FileIndexReader> reader,
                               evaluator->GetSearchReader(
                                   search->field_name, FileIndexReader::SearchType::VECTOR_SEARCH));
        return reader->VisitVectorSearch(search);
    }

    Status PopulateCache(const std::shared_ptr<DataFileMeta>& meta, const std::string& field) {
        if (GetParam()) {
            return Status::OK();
        }
        PAIMON_ASSIGN_OR_RAISE(
            std::unique_ptr<FileIndexEvaluator> evaluator,
            FileIndexEvaluator::Create(data_schema_, core_options_.ToMap(), path_factory_, meta,
                                       fs_, /*cache=*/nullptr, pool_));
        PAIMON_ASSIGN_OR_RAISE(
            std::shared_ptr<FileIndexReader> reader,
            evaluator->GetSearchReader(field, FileIndexReader::SearchType::VECTOR_SEARCH));
        PAIMON_ASSIGN_OR_RAISE(
            std::shared_ptr<InputStream> input,
            FileIndexEvaluator::ExtractIndexInputStream(path_factory_, meta, fs_));
        PAIMON_ASSIGN_OR_RAISE(std::string uri, input->GetUri());
        return cache_->Put(CacheKey::ForIndexReader(uri, field, identifier_),
                           std::make_shared<ObjectCacheValue<FileIndexReader>>(
                               std::move(reader), nullptr, CacheableSearchReader::kMemoryUsage));
    }

    std::shared_ptr<SearchReaderOpenState> open_state_;
    std::string identifier_;
    std::shared_ptr<CountingRoutingCache> cache_;
};

TEST_P(FileIndexCacheEvaluatorTest, ReusesReaderWithIndependentQueries) {
    ASSERT_OK_AND_ASSIGN(auto meta, MakeCacheableIndex());
    ASSERT_OK(PopulateCache(meta, "embedding"));
    ASSERT_OK_AND_ASSIGN(auto first, Search(meta, MakeVectorSearch("embedding")));
    ASSERT_EQ(first->GetRowPositions(), RoaringBitmap32::From({1, 3}));
    ASSERT_EQ(first->GetScores(), std::vector<float>({0.25f, 0.75f}));

    auto filtered = MakeVectorSearch("embedding");
    filtered->limit = 1;
    filtered->query = {5.0f, 6.0f};
    filtered->pre_filter = [](int64_t row_id) { return row_id != 3; };
    ASSERT_OK_AND_ASSIGN(auto second, Search(meta, filtered));
    ASSERT_EQ(second->GetRowPositions(), RoaringBitmap32::From({1}));
    ASSERT_EQ(second->GetScores(), std::vector<float>({0.25f}));

    auto invalid = MakeVectorSearch("embedding");
    invalid->query.clear();
    ASSERT_NOK_WITH_MSG(Search(meta, invalid), "Mock vector query cannot be empty");
    ASSERT_OK_AND_ASSIGN(auto last, Search(meta, MakeVectorSearch("embedding")));
    ASSERT_EQ(last->GetRowPositions(), first->GetRowPositions());
    ASSERT_EQ(last->GetScores(), first->GetScores());
    ASSERT_EQ(open_state_->count, GetParam() ? 4 : 1);
    ASSERT_EQ(cache_->GetCount(), GetParam() ? 0 : 4);
    ASSERT_EQ(cache_->SupplierCallCount(), 0);
    ASSERT_EQ(cache_->Size(), GetParam() ? 0 : 1);
}

TEST_P(FileIndexCacheEvaluatorTest, DisablesCache) {
    ASSERT_OK_AND_ASSIGN(auto meta, MakeCacheableIndex());
    for (int32_t i = 0; i < 2; ++i) {
        ASSERT_OK_AND_ASSIGN(
            std::unique_ptr<FileIndexEvaluator> evaluator,
            FileIndexEvaluator::Create(data_schema_, core_options_.ToMap(), path_factory_, meta,
                                       fs_, /*cache=*/nullptr, pool_));
        ASSERT_OK_AND_ASSIGN(auto result, SearchEmbedding(evaluator.get()));
        evaluator.reset();
        ASSERT_EQ(result->GetRowPositions(), RoaringBitmap32::From({1, 3}));
    }
    ASSERT_EQ(open_state_->count, 2);
    ASSERT_EQ(cache_->GetCount(), 0);
    ASSERT_EQ(cache_->Size(), 0);
}

TEST_P(FileIndexCacheEvaluatorTest, CacheMissUsesSuppliedPoolWithoutPopulatingCache) {
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<DataFileMeta> meta, MakeCacheableIndex());
    for (int32_t i = 0; i < 2; ++i) {
        std::shared_ptr<MemoryPool> query_pool = GetMemoryPool();
        ASSERT_OK_AND_ASSIGN(
            std::unique_ptr<FileIndexEvaluator> evaluator,
            FileIndexEvaluator::Create(data_schema_, core_options_.ToMap(), path_factory_, meta,
                                       fs_, cache_, query_pool));
        ASSERT_OK_AND_ASSIGN(auto result, SearchEmbedding(evaluator.get()));
        ASSERT_EQ(query_pool, open_state_->pool.lock());
        ASSERT_GE(query_pool->CurrentUsage(), CacheableSearchReader::kMemoryUsage);
        evaluator.reset();
        ASSERT_EQ(RoaringBitmap32::From({1, 3}), result->GetRowPositions());
        ASSERT_EQ(std::vector<float>({0.25f, 0.75f}), result->GetScores());
        ASSERT_EQ(0, query_pool->CurrentUsage());
        ASSERT_EQ(0, cache_->Size());
    }
    ASSERT_EQ(2, open_state_->count);
    ASSERT_EQ(GetParam() ? 0 : 2, cache_->SupplierCallCount());
    ASSERT_TRUE(open_state_->pool.expired());
}

TEST_P(FileIndexCacheEvaluatorTest, DoesNotCacheEmptyIndex) {
    FileIndexFormat::ColumnIndexes indexes = {{"embedding", {{identifier_, nullptr}}}};
    ASSERT_OK_AND_ASSIGN(auto bytes, MockSearchFileIndex::Serialize(indexes, pool_));
    ASSERT_OK_AND_ASSIGN(auto meta, MakeIndex(bytes));
    for (int32_t i = 0; i < 2; ++i) {
        ASSERT_OK_AND_ASSIGN(auto result, Search(meta, MakeVectorSearch("embedding")));
        ASSERT_EQ(result->GetRowPositions(), RoaringBitmap32());
        ASSERT_EQ(result->GetScores(), std::vector<float>());
    }
    ASSERT_EQ(open_state_->count, 0);
    ASSERT_EQ(cache_->Size(), 0);
    ASSERT_EQ(cache_->SupplierCallCount(), GetParam() ? 0 : 2);
}

TEST_P(FileIndexCacheEvaluatorTest, BypassesCacheWithMultipleIndexTypes) {
    cache_ = std::make_shared<InvalidSearchReaderCache>();
    ASSERT_OK_AND_ASSIGN(auto payload, MockSearchFileIndex::MakePayload({{1, 0.25f}}, pool_));
    FileIndexFormat::ColumnIndexes indexes = {
        {"embedding",
         {{identifier_, payload}, {"bitmap", nullptr}, {"unregistered-index", payload}}}};
    ASSERT_OK_AND_ASSIGN(auto bytes, MockSearchFileIndex::Serialize(indexes, pool_));
    ASSERT_OK_AND_ASSIGN(auto meta, MakeIndex(bytes));
    for (int32_t i = 0; i < 2; ++i) {
        ASSERT_OK_AND_ASSIGN(auto result, Search(meta, MakeVectorSearch("embedding")));
        ASSERT_EQ(result->GetRowPositions(), RoaringBitmap32::From({1}));
        ASSERT_EQ(result->GetScores(), std::vector<float>({0.25f}));
    }
    ASSERT_EQ(open_state_->count, 2);
    ASSERT_EQ(cache_->Size(), 0);
    ASSERT_EQ(cache_->SupplierCallCount(), 0);
}

TEST_P(FileIndexCacheEvaluatorTest, FallsBackOnCacheMissForOtherVectorIndexTypes) {
    ASSERT_OK_AND_ASSIGN(
        auto bytes, MockSearchFileIndex::MakeIndex(
                        "embedding", MockSearchFileIndex::VECTOR_IDENTIFIER, {{1, 0.25f}}, pool_));
    ASSERT_OK_AND_ASSIGN(auto meta, MakeIndex(bytes));
    ASSERT_OK_AND_ASSIGN(auto result, Search(meta, MakeVectorSearch("embedding")));
    ASSERT_EQ(result->GetRowPositions(), RoaringBitmap32::From({1}));
    ASSERT_EQ(result->GetScores(), std::vector<float>({0.25f}));
    ASSERT_EQ(open_state_->count, 0);
    ASSERT_EQ(cache_->Size(), 0);
    ASSERT_EQ(cache_->SupplierCallCount(), GetParam() ? 0 : 1);
}

TEST_P(FileIndexCacheEvaluatorTest, LoadsReaderAfterExternalEntryIsEvicted) {
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<DataFileMeta> meta, MakeCacheableIndex());
    ASSERT_OK(PopulateCache(meta, "embedding"));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileIndexEvaluator> evaluator,
                         FileIndexEvaluator::Create(data_schema_, core_options_.ToMap(),
                                                    path_factory_, meta, fs_, cache_, pool_));
    ASSERT_OK(evaluator->GetSearchReader("embedding", FileIndexReader::SearchType::VECTOR_SEARCH));
    cache_->InvalidateAll();
    for (int32_t i = 0; i < 2; ++i) {
        ASSERT_OK_AND_ASSIGN(auto result, SearchEmbedding(evaluator.get()));
        ASSERT_EQ(RoaringBitmap32::From({1, 3}), result->GetRowPositions());
        ASSERT_EQ(std::vector<float>({0.25f, 0.75f}), result->GetScores());
    }
    ASSERT_EQ(GetParam() ? 1 : 2, open_state_->count);
    ASSERT_EQ(GetParam() ? 0 : 3, cache_->GetCount());
    ASSERT_EQ(GetParam() ? 0 : 2, cache_->SupplierCallCount());
    ASSERT_EQ(0, cache_->Size());
}

TEST_P(FileIndexCacheEvaluatorTest, RejectsMultipleReaders) {
    cache_ = std::make_shared<InvalidSearchReaderCache>();
    ASSERT_OK_AND_ASSIGN(auto payload, MockSearchFileIndex::MakePayload({{1, 0.25f}}, pool_));
    FileIndexFormat::ColumnIndexes indexes = {
        {"embedding", {{identifier_, payload}, {MockSearchFileIndex::VECTOR_IDENTIFIER, nullptr}}}};
    ASSERT_OK_AND_ASSIGN(auto bytes, MockSearchFileIndex::Serialize(indexes, pool_));
    ASSERT_OK_AND_ASSIGN(auto meta, MakeIndex(bytes));
    ASSERT_NOK_WITH_MSG(Search(meta, MakeVectorSearch("embedding")),
                        "Multiple File Index readers support VECTOR_SEARCH for field 'embedding'");
    ASSERT_EQ(cache_->Size(), 0);
    ASSERT_EQ(cache_->SupplierCallCount(), 0);
}

TEST_P(FileIndexCacheEvaluatorTest, RetriesFailedLoadsWithoutPopulatingCache) {
    ASSERT_OK_AND_ASSIGN(auto meta, MakeCacheableIndex());
    open_state_->fail = true;
    ASSERT_NOK_WITH_MSG(Search(meta, MakeVectorSearch("embedding")),
                        "Cannot open mock vector index");
    ASSERT_EQ(cache_->Size(), 0);
    open_state_->fail = false;
    for (int32_t i = 0; i < 2; ++i) {
        ASSERT_OK_AND_ASSIGN(auto result, Search(meta, MakeVectorSearch("embedding")));
        ASSERT_EQ(result->GetRowPositions(), RoaringBitmap32::From({1, 3}));
        ASSERT_EQ(cache_->Size(), 0);
    }
    ASSERT_EQ(open_state_->count, 3);
    ASSERT_EQ(cache_->SupplierCallCount(), GetParam() ? 0 : 3);
}

TEST_P(FileIndexCacheEvaluatorTest, KeysReadersByFileAndField) {
    ASSERT_OK_AND_ASSIGN(auto payload, MockSearchFileIndex::MakePayload({{1, 0.25f}}, pool_));
    FileIndexFormat::ColumnIndexes indexes;
    indexes["embedding"][identifier_] = payload;
    indexes["title"][identifier_] = payload;
    ASSERT_OK_AND_ASSIGN(auto bytes, MockSearchFileIndex::Serialize(indexes, pool_));
    ASSERT_OK_AND_ASSIGN(auto meta, MakeIndex(bytes));
    ASSERT_OK(PopulateCache(meta, "embedding"));
    ASSERT_OK(PopulateCache(meta, "title"));
    ASSERT_OK(Search(meta, MakeVectorSearch("embedding")));
    ASSERT_OK(Search(meta, MakeVectorSearch("title")));
    ASSERT_EQ(open_state_->count, 2);
    auto options = core_options_.ToMap();
    options["file-index." + identifier_ + ".columns"] = "embedding";
    options["file-index." + identifier_ + ".embedding.variant"] = "second";
    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<FileIndexEvaluator> options_evaluator,
        FileIndexEvaluator::Create(data_schema_, options, path_factory_, meta, fs_, cache_, pool_));
    ASSERT_OK(options_evaluator->GetSearchReader("embedding",
                                                 FileIndexReader::SearchType::VECTOR_SEARCH));
    options_evaluator.reset();
    ASSERT_EQ(open_state_->count, GetParam() ? 3 : 2);
    auto schema = arrow::schema({arrow::field("embedding", arrow::list(arrow::float64()))});
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileIndexEvaluator> schema_evaluator,
                         FileIndexEvaluator::Create(schema, core_options_.ToMap(), path_factory_,
                                                    meta, fs_, cache_, pool_));
    ASSERT_OK(
        schema_evaluator->GetSearchReader("embedding", FileIndexReader::SearchType::VECTOR_SEARCH));
    schema_evaluator.reset();
    ASSERT_EQ(open_state_->count, GetParam() ? 4 : 2);
    if (!GetParam()) {
        const std::string copy_name = "another-data.orc.index";
        ASSERT_OK(fs_->WriteFile(path_factory_->ToAlignedPath(copy_name, meta),
                                 std::string(bytes->data(), bytes->size()), /*overwrite=*/true));
        meta->extra_files = {copy_name};
    }
    ASSERT_OK(Search(meta, MakeVectorSearch("embedding")));
    ASSERT_EQ(open_state_->count, GetParam() ? 5 : 3);
    ASSERT_EQ(cache_->Size(), GetParam() ? 0 : 2);
}

TEST_P(FileIndexCacheEvaluatorTest, RejectsReaderWithoutVectorSearchSupport) {
    FileIndexFormat::ColumnIndexes indexes = {{"embedding", {{"bitmap", nullptr}}}};
    ASSERT_OK_AND_ASSIGN(auto bytes, MockSearchFileIndex::Serialize(indexes, pool_));
    ASSERT_OK_AND_ASSIGN(auto meta, MakeIndex(bytes));
    ASSERT_OK_AND_ASSIGN(auto evaluator,
                         FileIndexEvaluator::Create(data_schema_, core_options_.ToMap(),
                                                    path_factory_, meta, fs_, cache_, pool_));
    if (!GetParam()) {
        ASSERT_OK_AND_ASSIGN(auto input,
                             FileIndexEvaluator::ExtractIndexInputStream(path_factory_, meta, fs_));
        ASSERT_OK_AND_ASSIGN(auto uri, input->GetUri());
        ASSERT_OK(cache_->Put(CacheKey::ForIndexReader(uri, "embedding", "bitmap"),
                              std::make_shared<ObjectCacheValue<FileIndexReader>>(
                                  std::make_shared<FileIndexReader>(), nullptr, 1)));
    }
    auto result =
        evaluator->GetSearchReader("embedding", FileIndexReader::SearchType::VECTOR_SEARCH);
    ASSERT_FALSE(result.ok());
    ASSERT_TRUE(result.status().IsNotImplemented());
    ASSERT_NOK_WITH_MSG(result,
                        "No File Index reader supports VECTOR_SEARCH for field 'embedding'");
    ASSERT_EQ(cache_->GetCount(), GetParam() ? 0 : 1);
    ASSERT_EQ(cache_->SupplierCallCount(), 0);
}

TEST_P(FileIndexCacheEvaluatorTest, RejectsWrongCacheValue) {
    ASSERT_OK_AND_ASSIGN(auto meta, MakeCacheableIndex());
    cache_ = std::make_shared<InvalidSearchReaderCache>();
    auto result = Search(meta, MakeVectorSearch("embedding"));
    if (GetParam()) {
        ASSERT_OK(result);
        ASSERT_EQ(result.value()->GetRowPositions(), RoaringBitmap32::From({1, 3}));
        ASSERT_EQ(open_state_->count, 1);
    } else {
        ASSERT_FALSE(result.ok());
        ASSERT_TRUE(result.status().IsInvalid());
        ASSERT_EQ(open_state_->count, 0);
    }
}

INSTANTIATE_TEST_SUITE_P(IndexStorage, FileIndexCacheEvaluatorTest, ::testing::Bool(),
                         [](const ::testing::TestParamInfo<bool>& info) {
                             return info.param ? "Embedded" : "External";
                         });

TEST_F(FileIndexEvaluatorTest, NativeWindowValidationAndScalarCandidateIntersection) {
    ASSERT_OK_AND_ASSIGN(
        auto meta, DataFileMeta::ForAppend("data-window.orc", 0, 4, SimpleStats::EmptyStats(), 0, 3,
                                           0, FileSource::Append(), std::nullopt, std::nullopt,
                                           std::nullopt, std::nullopt));
    auto path_factory = std::make_shared<DataFilePathFactory>();
    ASSERT_OK(path_factory->Init("unused-bucket", "orc", "data-", nullptr));
    ASSERT_OK_AND_ASSIGN(auto evaluator, FileIndexEvaluator::Create(data_schema_, {}, path_factory,
                                                                    meta, fs_, nullptr, pool_));
    auto predicate = std::dynamic_pointer_cast<LeafPredicate>(
        PredicateBuilder::Equal(0, "f0", FieldType::STRING, Literal(FieldType::STRING, "a", 1)));
    auto first = std::make_shared<CandidateIndexState>();
    first->supports_windows = true;
    first->next_start = 2;
    auto second = std::make_shared<CandidateIndexState>();
    second->supports_windows = true;
    second->next_start = 3;
    evaluator->field_readers_["f0"] = {std::make_shared<CandidateIndexReader>(first),
                                       std::make_shared<CandidateIndexReader>(second)};
    auto candidates = RoaringBitmap32::From({0, 1});
    ASSERT_OK_AND_ASSIGN(first->result, BitmapIndexResult::Create(candidates, false));
    ASSERT_OK_AND_ASSIGN(second->result,
                         BitmapIndexResult::Create(RoaringBitmap32::From({1}), false));
    ASSERT_OK_AND_ASSIGN(auto window,
                         evaluator->QueryLeafWindow(predicate, false, &candidates, 0, 2));
    CheckResult(window.result, {1});
    ASSERT_FALSE(window.result->IsExact());
    ASSERT_EQ(window.next_start, 3);

    second->next_start.reset();
    ASSERT_OK_AND_ASSIGN(window, evaluator->QueryLeafWindow(predicate, false, &candidates, 0, 2));
    ASSERT_FALSE(window.next_start);
    CheckResult(window.result, {1});

    ASSERT_OK_AND_ASSIGN(second->result,
                         BitmapIndexResult::Create(RoaringBitmap32::From({0}), true));
    ASSERT_OK_AND_ASSIGN(window, evaluator->QueryLeafWindow(predicate, false, &candidates, 0, 2));
    CheckResult(window.result, {0});
    ASSERT_TRUE(window.result->IsExact());

    evaluator->field_readers_["f0"].resize(1);
    first->result = FileIndexResult::Skip();
    ASSERT_OK_AND_ASSIGN(window, evaluator->QueryLeafWindow(predicate, false, &candidates, 0, 2));
    ASSERT_EQ(window.next_start, 2);  // Empty current window is not EOF.
    for (uint64_t next : {1, 4}) {
        first->next_start = next;
        ASSERT_NOK_WITH_MSG(evaluator->QueryLeafWindow(predicate, false, &candidates, 0, 2),
                            "invalid next_start");
    }
    first->next_start.reset();
    ASSERT_OK_AND_ASSIGN(first->result, BitmapIndexResult::Create(candidates, true));
    ASSERT_OK_AND_ASSIGN(window, evaluator->QueryLeafWindow(predicate, false, &candidates, 0, 2));
    ASSERT_FALSE(window.next_start);
    CheckResult(window.result, {0, 1});
    ASSERT_NOK_WITH_MSG(evaluator->QueryLeafWindow(predicate, false, &candidates, -1, 2),
                        "window bounds");
    ASSERT_NOK_WITH_MSG(evaluator->QueryLeafWindow(predicate, false, &candidates, 2, 2),
                        "window bounds");
    ASSERT_NOK_WITH_MSG(evaluator->QueryLeafWindow(predicate, false, &candidates, 0, 5),
                        "window bounds");
    ASSERT_OK_AND_ASSIGN(first->result,
                         BitmapIndexResult::Create(RoaringBitmap32::From({2}), true));
    ASSERT_NOK_WITH_MSG(evaluator->QueryLeafWindow(predicate, false, &candidates, 0, 2),
                        "outside its candidates");
    first->result.reset();
    ASSERT_NOK_WITH_MSG(evaluator->QueryLeafWindow(predicate, false, &candidates, 0, 2),
                        "null result");
    first->window_status = Status::IOError("window index read failed");
    ASSERT_NOK_WITH_MSG(evaluator->QueryLeafWindow(predicate, false, &candidates, 0, 2),
                        "window index read failed");
    first->supports_windows = false;
    auto unsupported = evaluator->QueryLeafWindow(predicate, false, &candidates, 0, 2);
    ASSERT_TRUE(unsupported.status().IsNotImplemented());
    ASSERT_TRUE(first->candidates.empty());

    // A second reader for the same leaf can still serve the window.
    evaluator->field_readers_["f0"].push_back(std::make_shared<CandidateIndexReader>(second));
    ASSERT_OK_AND_ASSIGN(window, evaluator->QueryLeafWindow(predicate, false, &candidates, 0, 2));
    CheckResult(window.result, {0});
    ASSERT_TRUE(first->candidates.empty());
}

INSTANTIATE_TEST_SUITE_P(IndexStorage, FileIndexSearchEvaluatorTest, ::testing::Bool(),
                         [](const ::testing::TestParamInfo<bool>& info) {
                             return info.param ? "Embedded" : "External";
                         });

TEST_F(FileIndexEvaluatorTest, TestUnsupportedRowCountSkips32BitIndex) {
    auto data_file_meta = std::make_shared<DataFileMeta>(
        "data-414509f5-e40c-4245-b992-bbf486778ac9-0.orc", /*file_size=*/689,
        /*row_count=*/(1LL << 32), /*min_key=*/BinaryRow::EmptyRow(),
        /*max_key=*/BinaryRow::EmptyRow(), /*key_stats=*/SimpleStats::EmptyStats(),
        /*value_stats=*/SimpleStats::EmptyStats(), /*min_sequence_number=*/0,
        /*max_sequence_number=*/7, /*schema_id=*/0,
        /*level=*/0,
        /*extra_files=*/
        std::vector<std::optional<std::string>>(
            {"data-414509f5-e40c-4245-b992-bbf486778ac9-0.orc.index"}),
        /*creation_time=*/Timestamp(0ll, 0), /*delete_row_count=*/0,
        /*embedded_index=*/nullptr, FileSource::Append(),
        /*value_stats_cols=*/std::nullopt,
        /*external_path=*/std::nullopt, /*first_row_id=*/std::nullopt, /*write_cols=*/std::nullopt,
        /*column_max_sequence_numbers=*/std::nullopt);
    auto predicate =
        PredicateBuilder::IsNull(/*field_index=*/2, /*field_name=*/"f2", FieldType::INT);
    ASSERT_OK_AND_ASSIGN(auto evaluator, FileIndexEvaluator::Create(
                                             data_schema_, core_options_.ToMap(), nullptr,
                                             data_file_meta, nullptr, /*cache=*/nullptr, pool_));
    ASSERT_OK_AND_ASSIGN(auto result, evaluator->Evaluate(predicate));
    ASSERT_TRUE(result->IsRemain().value());
    ASSERT_EQ(dynamic_cast<BitmapIndexResult*>(result.get()), nullptr);

    data_file_meta->row_count = -1;
    ASSERT_OK_AND_ASSIGN(
        evaluator, FileIndexEvaluator::Create(data_schema_, core_options_.ToMap(), nullptr,
                                              data_file_meta, nullptr, /*cache=*/nullptr, pool_));
    ASSERT_OK_AND_ASSIGN(result, evaluator->Evaluate(predicate));
    ASSERT_EQ(result, FileIndexResult::Remain());

    FileIndexFormat::ColumnIndexes indexes;
    indexes["f2"]["bitmap"] = nullptr;
    ASSERT_OK_AND_ASSIGN(data_file_meta->embedded_index,
                         MockSearchFileIndex::Serialize(indexes, pool_));
    ASSERT_OK_AND_ASSIGN(
        evaluator, FileIndexEvaluator::Create(data_schema_, core_options_.ToMap(), nullptr,
                                              data_file_meta, nullptr, /*cache=*/nullptr, pool_));
    auto missing = PredicateBuilder::IsNull(4, "missing", FieldType::INT);
    ASSERT_OK_AND_ASSIGN(result, evaluator->Evaluate(missing));
    ASSERT_EQ(result, FileIndexResult::Remain());
}

}  // namespace paimon::test
