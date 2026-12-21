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

#include "paimon/core/global_index/global_index_evaluator_impl.h"

#include <cstdint>
#include <initializer_list>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <utility>
#include <vector>

#include "arrow/api.h"
#include "gtest/gtest.h"
#include "paimon/common/global_index/union_global_index_reader.h"
#include "paimon/common/types/data_field.h"
#include "paimon/global_index/bitmap_global_index_result.h"
#include "paimon/predicate/leaf_predicate.h"
#include "paimon/predicate/predicate_builder.h"
#include "paimon/testing/mock/mock_global_index_reader.h"
#include "paimon/testing/utils/testharness.h"

namespace paimon::test {
namespace {
class RecordingGlobalIndexReader : public MockGlobalIndexReader {
 public:
    RecordingGlobalIndexReader() : MockGlobalIndexReader(/*supports_search=*/false) {}

    Result<std::shared_ptr<GlobalIndexResult>> VisitIsNotNull() override {
        is_not_null_calls_++;
        return Bitmap({0, 1});
    }

    Result<std::shared_ptr<GlobalIndexResult>> VisitIsNull() override {
        is_null_calls_++;
        return Bitmap({2});
    }

    Result<std::shared_ptr<GlobalIndexResult>> VisitEqual(const Literal& literal) override {
        equal_calls_++;
        return Bitmap({1, 3});
    }

    Result<std::shared_ptr<GlobalIndexResult>> VisitNotEqual(const Literal& literal) override {
        return NotEvaluable();
    }

    Result<std::shared_ptr<GlobalIndexResult>> VisitLessThan(const Literal& literal) override {
        return NotEvaluable();
    }

    Result<std::shared_ptr<GlobalIndexResult>> VisitLessOrEqual(const Literal& literal) override {
        return NotEvaluable();
    }

    Result<std::shared_ptr<GlobalIndexResult>> VisitGreaterThan(const Literal& literal) override {
        return NotEvaluable();
    }

    Result<std::shared_ptr<GlobalIndexResult>> VisitGreaterOrEqual(
        const Literal& literal) override {
        return NotEvaluable();
    }

    Result<std::shared_ptr<GlobalIndexResult>> VisitIn(
        const std::vector<Literal>& literals) override {
        return NotEvaluable();
    }

    Result<std::shared_ptr<GlobalIndexResult>> VisitNotIn(
        const std::vector<Literal>& literals) override {
        return NotEvaluable();
    }

    Result<std::shared_ptr<GlobalIndexResult>> VisitStartsWith(const Literal& prefix) override {
        return NotEvaluable();
    }

    Result<std::shared_ptr<GlobalIndexResult>> VisitEndsWith(const Literal& suffix) override {
        return NotEvaluable();
    }

    Result<std::shared_ptr<GlobalIndexResult>> VisitContains(const Literal& literal) override {
        return NotEvaluable();
    }

    Result<std::shared_ptr<GlobalIndexResult>> VisitLike(const Literal& literal) override {
        return NotEvaluable();
    }

    bool IsThreadSafe() const override {
        return false;
    }

    std::string GetIndexType() const override {
        return "test";
    }

    int32_t EqualCalls() const {
        return equal_calls_;
    }

    int32_t IsNullCalls() const {
        return is_null_calls_;
    }

    int32_t IsNotNullCalls() const {
        return is_not_null_calls_;
    }

 private:
    static std::shared_ptr<GlobalIndexResult> Bitmap(std::initializer_list<int64_t> positions,
                                                     bool is_exact = true) {
        RoaringBitmap64 bitmap;
        for (int64_t position : positions) {
            bitmap.Add(position);
        }
        return std::make_shared<BitmapGlobalIndexResult>(std::move(bitmap), is_exact);
    }

    static std::shared_ptr<GlobalIndexResult> NotEvaluable() {
        return nullptr;
    }

    int32_t equal_calls_ = 0;
    int32_t is_null_calls_ = 0;
    int32_t is_not_null_calls_ = 0;
};

std::set<int64_t> CollectPositions(const std::shared_ptr<GlobalIndexResult>& result) {
    std::set<int64_t> positions;
    EXPECT_TRUE(result != nullptr);
    if (result == nullptr) {
        return positions;
    }
    EXPECT_OK_AND_ASSIGN(std::unique_ptr<GlobalIndexResult::Iterator> iterator,
                         result->CreateIterator());
    while (iterator->HasNext()) {
        positions.insert(iterator->Next());
    }
    return positions;
}
}  // namespace

class GlobalIndexEvaluatorImplTest : public ::testing::Test {
 protected:
    void SetUp() override {
        std::vector<DataField> fields = {
            DataField(0, arrow::field("a", arrow::int64())),
            DataField(1, arrow::field("b", arrow::int64())),
            DataField(2, arrow::field("c", arrow::int64())),
        };
        table_schema_ = std::make_shared<TableSchema>(
            /*version=*/1, /*id=*/0, fields, /*highest_field_id=*/2,
            /*partition_keys=*/std::vector<std::string>(),
            /*primary_keys=*/std::vector<std::string>(),
            /*options=*/std::map<std::string, std::string>(), /*comment=*/std::nullopt,
            /*time_millis=*/0);
        reader_ = std::make_shared<RecordingGlobalIndexReader>();
    }

    GlobalIndexEvaluatorImpl CreateEvaluator() const {
        std::shared_ptr<RecordingGlobalIndexReader> reader = reader_;
        return GlobalIndexEvaluatorImpl(
            table_schema_,
            [reader](int32_t field_id) -> Result<std::vector<std::shared_ptr<GlobalIndexReader>>> {
                if (field_id == 0 || field_id == 2) {
                    return std::vector<std::shared_ptr<GlobalIndexReader>>{reader};
                }
                return std::vector<std::shared_ptr<GlobalIndexReader>>();
            });
    }

    std::shared_ptr<Predicate> Equal(const std::string& field_name, int32_t field_index) const {
        return PredicateBuilder::Equal(field_index, field_name, FieldType::BIGINT,
                                       Literal(static_cast<int64_t>(42)));
    }

    std::shared_ptr<TableSchema> table_schema_;
    std::shared_ptr<RecordingGlobalIndexReader> reader_;
};

TEST_F(GlobalIndexEvaluatorImplTest, SupportedAndUnsupportedLeavesCombineSafely) {
    GlobalIndexEvaluatorImpl evaluator = CreateEvaluator();
    std::shared_ptr<Predicate> indexed = Equal("a", 0);
    std::shared_ptr<Predicate> unindexed = Equal("b", 1);

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<GlobalIndexResult> leaf_result,
                         evaluator.Evaluate(indexed));
    ASSERT_EQ((std::set<int64_t>{1, 3}), CollectPositions(leaf_result));
    ASSERT_TRUE(leaf_result->IsExact());
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<GlobalIndexResult> unsupported_result,
                         evaluator.Evaluate(unindexed));
    ASSERT_EQ(nullptr, unsupported_result);

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> and_predicate,
                         PredicateBuilder::And({indexed, unindexed}));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<GlobalIndexResult> and_result,
                         evaluator.Evaluate(and_predicate));
    ASSERT_EQ((std::set<int64_t>{1, 3}), CollectPositions(and_result));
    ASSERT_FALSE(and_result->IsExact());

    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<Predicate> empty_and_predicate,
        PredicateBuilder::And(
            {indexed, PredicateBuilder::IsNull(0, "a", FieldType::BIGINT), unindexed}));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<GlobalIndexResult> empty_and_result,
                         evaluator.Evaluate(empty_and_predicate));
    ASSERT_TRUE(CollectPositions(empty_and_result).empty());
    ASSERT_TRUE(empty_and_result->IsExact());

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> or_predicate,
                         PredicateBuilder::Or({indexed, unindexed}));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<GlobalIndexResult> or_result,
                         evaluator.Evaluate(or_predicate));
    ASSERT_EQ(nullptr, or_result);
}

TEST_F(GlobalIndexEvaluatorImplTest, ReportsExactnessAndUncertainRows) {
    GlobalIndexEvaluatorImpl evaluator = CreateEvaluator();
    std::shared_ptr<Predicate> indexed = Equal("a", 0);
    std::shared_ptr<Predicate> unindexed = Equal("b", 1);

    ASSERT_OK_AND_ASSIGN(std::optional<GlobalIndexEvaluatorImpl::Evaluation> evaluation,
                         evaluator.EvaluateWithExactness(nullptr));
    ASSERT_FALSE(evaluation);
    ASSERT_OK_AND_ASSIGN(evaluation, evaluator.EvaluateWithExactness(unindexed));
    ASSERT_FALSE(evaluation);

    ASSERT_OK_AND_ASSIGN(evaluation, evaluator.EvaluateWithExactness(indexed));
    ASSERT_TRUE(evaluation);
    ASSERT_EQ((std::set<int64_t>{1, 3}), CollectPositions(evaluation->result));
    ASSERT_TRUE(evaluation->IsExact());
    ASSERT_TRUE(evaluation->uncertain_rows.IsEmpty());

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> and_predicate,
                         PredicateBuilder::And({indexed, unindexed}));
    ASSERT_OK_AND_ASSIGN(evaluation, evaluator.EvaluateWithExactness(and_predicate));
    ASSERT_TRUE(evaluation);
    ASSERT_EQ((std::set<int64_t>{1, 3}), CollectPositions(evaluation->result));
    ASSERT_FALSE(evaluation->IsExact());
    ASSERT_FALSE(evaluation->result->IsExact());
    ASSERT_EQ(RoaringBitmap64::From({1, 3}), evaluation->uncertain_rows);

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> or_predicate,
                         PredicateBuilder::Or({indexed, unindexed}));
    ASSERT_OK_AND_ASSIGN(evaluation, evaluator.EvaluateWithExactness(or_predicate));
    ASSERT_FALSE(evaluation);

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> discarded_or,
                         PredicateBuilder::And({or_predicate, Equal("c", 2)}));
    ASSERT_OK_AND_ASSIGN(evaluation, evaluator.EvaluateWithExactness(discarded_or));
    ASSERT_TRUE(evaluation);
    ASSERT_EQ((std::set<int64_t>{1, 3}), CollectPositions(evaluation->result));
    ASSERT_FALSE(evaluation->IsExact());
    ASSERT_EQ(RoaringBitmap64::From({1, 3}), evaluation->uncertain_rows);

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> unvisited_or,
                         PredicateBuilder::Or({unindexed, Equal("missing", 0)}));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> discarded_unvisited_or,
                         PredicateBuilder::And({unvisited_or, indexed}));
    ASSERT_OK_AND_ASSIGN(evaluation, evaluator.EvaluateWithExactness(discarded_unvisited_or));
    ASSERT_TRUE(evaluation);
    ASSERT_EQ((std::set<int64_t>{1, 3}), CollectPositions(evaluation->result));
    ASSERT_FALSE(evaluation->IsExact());

    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<Predicate> indexed_or,
        PredicateBuilder::Or({indexed, PredicateBuilder::IsNull(0, "a", FieldType::BIGINT)}));
    ASSERT_OK_AND_ASSIGN(evaluation, evaluator.EvaluateWithExactness(indexed_or));
    ASSERT_TRUE(evaluation);
    ASSERT_EQ((std::set<int64_t>{1, 2, 3}), CollectPositions(evaluation->result));
    ASSERT_TRUE(evaluation->IsExact());

    std::shared_ptr<Predicate> declined =
        PredicateBuilder::NotEqual(0, "a", FieldType::BIGINT, Literal(static_cast<int64_t>(1)));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> partly_declined,
                         PredicateBuilder::And({indexed, declined}));
    ASSERT_OK_AND_ASSIGN(evaluation, evaluator.EvaluateWithExactness(partly_declined));
    ASSERT_TRUE(evaluation);
    ASSERT_EQ((std::set<int64_t>{1, 3}), CollectPositions(evaluation->result));
    ASSERT_FALSE(evaluation->IsExact());

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> nested_declined,
                         PredicateBuilder::Or({indexed, partly_declined}));
    ASSERT_OK_AND_ASSIGN(evaluation, evaluator.EvaluateWithExactness(nested_declined));
    ASSERT_TRUE(evaluation);
    ASSERT_EQ((std::set<int64_t>{1, 3}), CollectPositions(evaluation->result));
    ASSERT_TRUE(evaluation->IsExact());
    ASSERT_TRUE(evaluation->result->IsExact());

    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<Predicate> partly_declined_extra,
        PredicateBuilder::And({PredicateBuilder::IsNull(0, "a", FieldType::BIGINT), declined}));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> nested_uncertain,
                         PredicateBuilder::Or({indexed, partly_declined_extra}));
    ASSERT_OK_AND_ASSIGN(evaluation, evaluator.EvaluateWithExactness(nested_uncertain));
    ASSERT_TRUE(evaluation);
    ASSERT_EQ((std::set<int64_t>{1, 2, 3}), CollectPositions(evaluation->result));
    ASSERT_FALSE(evaluation->IsExact());
    ASSERT_EQ(RoaringBitmap64::From({2}), evaluation->uncertain_rows);
}

TEST_F(GlobalIndexEvaluatorImplTest, AndWithEmptyResultShortCircuits) {
    GlobalIndexEvaluatorImpl evaluator = CreateEvaluator();
    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<Predicate> predicate,
        PredicateBuilder::And(
            {Equal("a", 0), PredicateBuilder::IsNull(0, "a", FieldType::BIGINT), Equal("c", 2)}));
    ASSERT_OK_AND_ASSIGN(std::optional<GlobalIndexEvaluatorImpl::Evaluation> evaluation,
                         evaluator.EvaluateWithExactness(predicate));
    ASSERT_TRUE(evaluation);
    ASSERT_TRUE(CollectPositions(evaluation->result).empty());
    ASSERT_TRUE(evaluation->IsExact());
    ASSERT_EQ(1, reader_->EqualCalls());

    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<Predicate> empty_and_unindexed,
        PredicateBuilder::And(
            {Equal("b", 1), Equal("a", 0), PredicateBuilder::IsNull(0, "a", FieldType::BIGINT)}));
    for (const auto& pair : std::vector<std::vector<std::shared_ptr<Predicate>>>{
             {empty_and_unindexed, Equal("a", 0)}, {Equal("a", 0), empty_and_unindexed}}) {
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> or_pred, PredicateBuilder::Or(pair));
        ASSERT_OK_AND_ASSIGN(evaluation, evaluator.EvaluateWithExactness(or_pred));
        ASSERT_TRUE(evaluation);
        ASSERT_EQ((std::set<int64_t>{1, 3}), CollectPositions(evaluation->result));
        ASSERT_TRUE(evaluation->IsExact());
    }

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> deleted_branch,
                         PredicateBuilder::And(
                             {Equal("b", 1), PredicateBuilder::IsNull(0, "a", FieldType::BIGINT)}));
    ASSERT_OK_AND_ASSIGN(RowRangeIndex range_1_to_1, RowRangeIndex::Create({Range(1, 1)}));
    RoaringBitmap64 live_only_1 = RoaringBitmap64::From({1});
    for (const auto& pair : std::vector<std::vector<std::shared_ptr<Predicate>>>{
             {deleted_branch, Equal("a", 0)}, {Equal("a", 0), deleted_branch}}) {
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> or_pred, PredicateBuilder::Or(pair));
        ASSERT_OK_AND_ASSIGN(evaluation,
                             evaluator.EvaluateWithExactness(or_pred, range_1_to_1, nullptr));
        ASSERT_TRUE(evaluation);
        ASSERT_EQ((std::set<int64_t>{1}), CollectPositions(evaluation->result));
        ASSERT_TRUE(evaluation->IsExact());
        ASSERT_OK_AND_ASSIGN(evaluation,
                             evaluator.EvaluateWithExactness(or_pred, std::nullopt, &live_only_1));
        ASSERT_TRUE(evaluation);
        ASSERT_EQ((std::set<int64_t>{1}), CollectPositions(evaluation->result));
        ASSERT_TRUE(evaluation->IsExact());
    }
}

TEST_F(GlobalIndexEvaluatorImplTest, CollectFieldIds) {
    ASSERT_OK_AND_ASSIGN(std::set<int32_t> field_ids,
                         GlobalIndexEvaluatorImpl::CollectFieldIds(*table_schema_, nullptr));
    ASSERT_TRUE(field_ids.empty());
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> predicate,
                         PredicateBuilder::Or({Equal("a", 0), Equal("b", 1)}));
    ASSERT_OK_AND_ASSIGN(field_ids,
                         GlobalIndexEvaluatorImpl::CollectFieldIds(*table_schema_, predicate));
    ASSERT_EQ((std::set<int32_t>{0, 1}), field_ids);
    ASSERT_OK_AND_ASSIGN(
        field_ids, GlobalIndexEvaluatorImpl::CollectFieldIds(*table_schema_, Equal("missing", 0)));
    ASSERT_TRUE(field_ids.empty());
}

TEST_F(GlobalIndexEvaluatorImplTest, NormalizationFlattensNestedCompounds) {
    std::shared_ptr<Predicate> first = Equal("a", 0);
    std::shared_ptr<Predicate> second = PredicateBuilder::IsNull(0, "a", FieldType::BIGINT);
    std::shared_ptr<Predicate> third = Equal("b", 1);
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> nested, PredicateBuilder::And({first, second}));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> predicate,
                         PredicateBuilder::And({nested, third}));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> normalized,
                         GlobalIndexEvaluatorImpl::NormalizePredicate(predicate));
    auto compound = std::dynamic_pointer_cast<CompoundPredicate>(normalized);
    ASSERT_TRUE(compound != nullptr);
    ASSERT_EQ(Function::Type::AND, compound->GetFunction().GetType());
    ASSERT_EQ(3, compound->Children().size());
}

TEST_F(GlobalIndexEvaluatorImplTest, RedundantIsNotNullIsPrunedFromAnd) {
    std::shared_ptr<Predicate> equal = Equal("a", 0);
    std::shared_ptr<Predicate> is_not_null = PredicateBuilder::IsNotNull(0, "a", FieldType::BIGINT);
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> predicate,
                         PredicateBuilder::And({equal, is_not_null}));

    GlobalIndexEvaluatorImpl evaluator = CreateEvaluator();
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<GlobalIndexResult> result, evaluator.Evaluate(predicate));
    ASSERT_EQ((std::set<int64_t>{1, 3}), CollectPositions(result));
    ASSERT_EQ(1, reader_->EqualCalls());
    ASSERT_EQ(0, reader_->IsNotNullCalls());
}

TEST_F(GlobalIndexEvaluatorImplTest, IsNullDoesNotMakeIsNotNullRedundant) {
    std::shared_ptr<Predicate> is_null = PredicateBuilder::IsNull(0, "a", FieldType::BIGINT);
    std::shared_ptr<Predicate> is_not_null = PredicateBuilder::IsNotNull(0, "a", FieldType::BIGINT);
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> predicate,
                         PredicateBuilder::And({is_null, is_not_null}));

    GlobalIndexEvaluatorImpl evaluator = CreateEvaluator();
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<GlobalIndexResult> result, evaluator.Evaluate(predicate));
    ASSERT_TRUE(CollectPositions(result).empty());
    ASSERT_EQ(1, reader_->IsNullCalls());
    ASSERT_EQ(1, reader_->IsNotNullCalls());
}

TEST_F(GlobalIndexEvaluatorImplTest, OrDoesNotPruneIsNotNull) {
    std::shared_ptr<Predicate> equal = Equal("a", 0);
    std::shared_ptr<Predicate> is_not_null = PredicateBuilder::IsNotNull(0, "a", FieldType::BIGINT);
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> predicate,
                         PredicateBuilder::Or({equal, is_not_null}));

    GlobalIndexEvaluatorImpl evaluator = CreateEvaluator();
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<GlobalIndexResult> result, evaluator.Evaluate(predicate));
    ASSERT_EQ((std::set<int64_t>{0, 1, 3}), CollectPositions(result));
    ASSERT_EQ(1, reader_->EqualCalls());
    ASSERT_EQ(1, reader_->IsNotNullCalls());
}

TEST_F(GlobalIndexEvaluatorImplTest, NullPredicateIsNotEvaluated) {
    GlobalIndexEvaluatorImpl evaluator = CreateEvaluator();
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<GlobalIndexResult> result,
                         evaluator.Evaluate(/*predicate=*/nullptr));
    ASSERT_EQ(nullptr, result);
}

TEST_F(GlobalIndexEvaluatorImplTest, TracksOnlyContributingSubReaderExactness) {
    class ExactnessRangeReader : public RecordingGlobalIndexReader {
     public:
        ExactnessRangeReader(bool is_exact, RoaringBitmap64 matches)
            : is_exact_(is_exact), matches_(std::move(matches)) {}
        Result<std::shared_ptr<GlobalIndexResult>> VisitEqual(const Literal&) override {
            return std::make_shared<BitmapGlobalIndexResult>(matches_, is_exact_);
        }

     private:
        bool is_exact_;
        RoaringBitmap64 matches_;
    };
    auto exact_reader = std::make_shared<ExactnessRangeReader>(true, RoaringBitmap64::From({0}));
    auto inexact_reader = std::make_shared<ExactnessRangeReader>(false, RoaringBitmap64::From({2}));
    auto union_reader = std::make_shared<UnionGlobalIndexReader>(
        std::vector<std::shared_ptr<GlobalIndexReader>>{exact_reader, inexact_reader},
        std::vector<Range>{Range(0, 1), Range(2, 3)},
        std::vector<std::optional<Range>>{Range(0, 1), Range(2, 3)}, nullptr);
    GlobalIndexEvaluatorImpl evaluator(
        table_schema_,
        [union_reader](
            int32_t field_id) -> Result<std::vector<std::shared_ptr<GlobalIndexReader>>> {
            if (field_id == 0) {
                return std::vector<std::shared_ptr<GlobalIndexReader>>{union_reader};
            }
            return std::vector<std::shared_ptr<GlobalIndexReader>>{};
        });
    std::shared_ptr<Predicate> pred = Equal("a", 0);

    ASSERT_OK_AND_ASSIGN(std::optional<GlobalIndexEvaluatorImpl::Evaluation> full_eval,
                         evaluator.EvaluateWithExactness(pred));
    ASSERT_TRUE(full_eval);
    ASSERT_EQ((std::set<int64_t>{0, 2}), CollectPositions(full_eval->result));
    ASSERT_FALSE(full_eval->IsExact());
    ASSERT_EQ(RoaringBitmap64::From({2}), full_eval->uncertain_rows);

    ASSERT_OK_AND_ASSIGN(RowRangeIndex range_0_to_1, RowRangeIndex::Create({Range(0, 1)}));
    ASSERT_OK_AND_ASSIGN(
        std::optional<GlobalIndexEvaluatorImpl::Evaluation> range_eval,
        evaluator.EvaluateWithExactness(pred, range_0_to_1, /*live_rows=*/nullptr));
    ASSERT_TRUE(range_eval);
    ASSERT_EQ((std::set<int64_t>{0}), CollectPositions(range_eval->result));
    ASSERT_TRUE(range_eval->IsExact());

    RoaringBitmap64 live_only_0 = RoaringBitmap64::From({0});
    ASSERT_OK_AND_ASSIGN(
        std::optional<GlobalIndexEvaluatorImpl::Evaluation> live_eval,
        evaluator.EvaluateWithExactness(pred, /*row_ranges=*/std::nullopt, &live_only_0));
    ASSERT_TRUE(live_eval);
    ASSERT_EQ((std::set<int64_t>{0}), CollectPositions(live_eval->result));
    ASSERT_TRUE(live_eval->IsExact());

    auto filter_reader =
        std::make_shared<ExactnessRangeReader>(true, RoaringBitmap64::From({0, 2}));
    GlobalIndexEvaluatorImpl multi_reader_evaluator(
        table_schema_,
        [union_reader, filter_reader](
            int32_t field_id) -> Result<std::vector<std::shared_ptr<GlobalIndexReader>>> {
            if (field_id == 0) {
                return std::vector<std::shared_ptr<GlobalIndexReader>>{union_reader, filter_reader};
            }
            return std::vector<std::shared_ptr<GlobalIndexReader>>{};
        });
    ASSERT_OK_AND_ASSIGN(std::optional<GlobalIndexEvaluatorImpl::Evaluation> intersected_eval,
                         multi_reader_evaluator.EvaluateWithExactness(pred));
    ASSERT_TRUE(intersected_eval);
    ASSERT_EQ((std::set<int64_t>{0, 2}), CollectPositions(intersected_eval->result));
    ASSERT_TRUE(intersected_eval->IsExact());

    auto inexact_filter_reader =
        std::make_shared<ExactnessRangeReader>(false, RoaringBitmap64::From({0, 2}));
    GlobalIndexEvaluatorImpl inexact_multi_reader_evaluator(
        table_schema_,
        [union_reader, inexact_filter_reader](
            int32_t field_id) -> Result<std::vector<std::shared_ptr<GlobalIndexReader>>> {
            if (field_id == 0) {
                return std::vector<std::shared_ptr<GlobalIndexReader>>{union_reader,
                                                                       inexact_filter_reader};
            }
            return std::vector<std::shared_ptr<GlobalIndexReader>>{};
        });
    ASSERT_OK_AND_ASSIGN(std::optional<GlobalIndexEvaluatorImpl::Evaluation> inexact_intersected,
                         inexact_multi_reader_evaluator.EvaluateWithExactness(pred));
    ASSERT_TRUE(inexact_intersected);
    ASSERT_EQ((std::set<int64_t>{0, 2}), CollectPositions(inexact_intersected->result));
    ASSERT_FALSE(inexact_intersected->IsExact());
    ASSERT_EQ(RoaringBitmap64::From({2}), inexact_intersected->uncertain_rows);

    auto field_c_reader = std::make_shared<ExactnessRangeReader>(true, RoaringBitmap64::From({0}));
    GlobalIndexEvaluatorImpl and_evaluator(
        table_schema_,
        [union_reader, field_c_reader](
            int32_t field_id) -> Result<std::vector<std::shared_ptr<GlobalIndexReader>>> {
            if (field_id == 0) {
                return std::vector<std::shared_ptr<GlobalIndexReader>>{union_reader};
            }
            if (field_id == 2) {
                return std::vector<std::shared_ptr<GlobalIndexReader>>{field_c_reader};
            }
            return std::vector<std::shared_ptr<GlobalIndexReader>>{};
        });
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> and_pred,
                         PredicateBuilder::And({pred, Equal("c", 2)}));
    ASSERT_OK_AND_ASSIGN(std::optional<GlobalIndexEvaluatorImpl::Evaluation> and_eval,
                         and_evaluator.EvaluateWithExactness(and_pred));
    ASSERT_TRUE(and_eval);
    ASSERT_EQ((std::set<int64_t>{0}), CollectPositions(and_eval->result));
    ASSERT_TRUE(and_eval->IsExact());

    auto inexact_only_reader =
        std::make_shared<ExactnessRangeReader>(false, RoaringBitmap64::From({1, 2}));
    auto exact_c_1 = std::make_shared<ExactnessRangeReader>(true, RoaringBitmap64::From({1}));
    auto exact_b_01 = std::make_shared<ExactnessRangeReader>(true, RoaringBitmap64::From({0, 1}));
    GlobalIndexEvaluatorImpl nested_evaluator(
        table_schema_,
        [inexact_only_reader, exact_c_1,
         exact_b_01](int32_t field_id) -> Result<std::vector<std::shared_ptr<GlobalIndexReader>>> {
            if (field_id == 0) {
                return std::vector<std::shared_ptr<GlobalIndexReader>>{inexact_only_reader};
            }
            if (field_id == 1) {
                return std::vector<std::shared_ptr<GlobalIndexReader>>{exact_b_01};
            }
            if (field_id == 2) {
                return std::vector<std::shared_ptr<GlobalIndexReader>>{exact_c_1};
            }
            return std::vector<std::shared_ptr<GlobalIndexReader>>{};
        });
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> or_pred,
                         PredicateBuilder::Or({pred, Equal("c", 2)}));
    ASSERT_OK_AND_ASSIGN(std::optional<GlobalIndexEvaluatorImpl::Evaluation> or_eval,
                         nested_evaluator.EvaluateWithExactness(or_pred));
    ASSERT_TRUE(or_eval);
    ASSERT_EQ((std::set<int64_t>{1, 2}), CollectPositions(or_eval->result));
    ASSERT_FALSE(or_eval->IsExact());
    ASSERT_EQ(RoaringBitmap64::From({2}), or_eval->uncertain_rows);

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> nested_pred,
                         PredicateBuilder::And({or_pred, Equal("b", 1)}));
    ASSERT_OK_AND_ASSIGN(std::optional<GlobalIndexEvaluatorImpl::Evaluation> nested_eval,
                         nested_evaluator.EvaluateWithExactness(nested_pred));
    ASSERT_TRUE(nested_eval);
    ASSERT_EQ((std::set<int64_t>{1}), CollectPositions(nested_eval->result));
    ASSERT_TRUE(nested_eval->IsExact());

    GlobalIndexEvaluatorImpl partial_nested_evaluator(
        table_schema_,
        [](int32_t field_id) -> Result<std::vector<std::shared_ptr<GlobalIndexReader>>> {
            if (field_id == 0) {
                class MultiLiteralExactReader : public RecordingGlobalIndexReader {
                 public:
                    Result<std::shared_ptr<GlobalIndexResult>> VisitEqual(
                        const Literal& literal) override {
                        return std::make_shared<BitmapGlobalIndexResult>(
                            RoaringBitmap64::From({literal.GetValue<int64_t>()}),
                            /*is_exact=*/true);
                    }
                    Result<std::shared_ptr<GlobalIndexResult>> VisitLessThan(
                        const Literal& literal) override {
                        RoaringBitmap64 bm;
                        for (int64_t i = 0; i < literal.GetValue<int64_t>(); ++i) {
                            bm.Add(i);
                        }
                        return std::make_shared<BitmapGlobalIndexResult>(std::move(bm),
                                                                         /*is_exact=*/true);
                    }
                };
                return std::vector<std::shared_ptr<GlobalIndexReader>>{
                    std::make_shared<MultiLiteralExactReader>()};
            }
            return std::vector<std::shared_ptr<GlobalIndexReader>>{};
        });
    auto a_eq_0 = PredicateBuilder::Equal(0, "a", FieldType::BIGINT, Literal(int64_t{0}));
    auto a_eq_1 = PredicateBuilder::Equal(0, "a", FieldType::BIGINT, Literal(int64_t{1}));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> partial_branch,
                         PredicateBuilder::And({a_eq_1, Equal("b", 1)}));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> partial_or,
                         PredicateBuilder::Or({a_eq_0, partial_branch}));
    auto a_lt_1 = PredicateBuilder::LessThan(0, "a", FieldType::BIGINT, Literal(int64_t{1}));
    auto a_lt_2 = PredicateBuilder::LessThan(0, "a", FieldType::BIGINT, Literal(int64_t{2}));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> pruned_partial_and,
                         PredicateBuilder::And({partial_or, a_lt_1}));
    ASSERT_OK_AND_ASSIGN(std::optional<GlobalIndexEvaluatorImpl::Evaluation> pruned_partial_eval,
                         partial_nested_evaluator.EvaluateWithExactness(pruned_partial_and));
    ASSERT_TRUE(pruned_partial_eval);
    ASSERT_EQ((std::set<int64_t>{0}), CollectPositions(pruned_partial_eval->result));
    ASSERT_TRUE(pruned_partial_eval->IsExact());
    ASSERT_TRUE(pruned_partial_eval->uncertain_rows.IsEmpty());

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> surviving_partial_and,
                         PredicateBuilder::And({partial_or, a_lt_2}));
    ASSERT_OK_AND_ASSIGN(std::optional<GlobalIndexEvaluatorImpl::Evaluation> surviving_partial_eval,
                         partial_nested_evaluator.EvaluateWithExactness(surviving_partial_and));
    ASSERT_TRUE(surviving_partial_eval);
    ASSERT_EQ((std::set<int64_t>{0, 1}), CollectPositions(surviving_partial_eval->result));
    ASSERT_FALSE(surviving_partial_eval->IsExact());
    ASSERT_EQ(RoaringBitmap64::From({1}), surviving_partial_eval->uncertain_rows);

    ASSERT_OK_AND_ASSIGN(RowRangeIndex range_0_only, RowRangeIndex::Create({Range(0, 0)}));
    ASSERT_OK_AND_ASSIGN(std::optional<GlobalIndexEvaluatorImpl::Evaluation> range_pruned_partial,
                         partial_nested_evaluator.EvaluateWithExactness(partial_or, range_0_only,
                                                                        /*live_rows=*/nullptr));
    ASSERT_TRUE(range_pruned_partial);
    ASSERT_EQ((std::set<int64_t>{0}), CollectPositions(range_pruned_partial->result));
    ASSERT_TRUE(range_pruned_partial->IsExact());
    ASSERT_TRUE(range_pruned_partial->uncertain_rows.IsEmpty());

    ASSERT_OK_AND_ASSIGN(std::optional<GlobalIndexEvaluatorImpl::Evaluation> live_pruned_partial,
                         partial_nested_evaluator.EvaluateWithExactness(
                             partial_or, /*row_ranges=*/std::nullopt, &live_only_0));
    ASSERT_TRUE(live_pruned_partial);
    ASSERT_EQ((std::set<int64_t>{0}), CollectPositions(live_pruned_partial->result));
    ASSERT_TRUE(live_pruned_partial->IsExact());
    ASSERT_TRUE(live_pruned_partial->uncertain_rows.IsEmpty());

    auto empty_inexact_reader = std::make_shared<ExactnessRangeReader>(false, RoaringBitmap64());
    GlobalIndexEvaluatorImpl single_reader_evaluator(
        table_schema_,
        [exact_reader, inexact_reader, empty_inexact_reader](
            int32_t field_id) -> Result<std::vector<std::shared_ptr<GlobalIndexReader>>> {
            if (field_id == 0) {
                return std::vector<std::shared_ptr<GlobalIndexReader>>{exact_reader};
            }
            if (field_id == 1) {
                return std::vector<std::shared_ptr<GlobalIndexReader>>{inexact_reader};
            }
            if (field_id == 2) {
                return std::vector<std::shared_ptr<GlobalIndexReader>>{empty_inexact_reader};
            }
            return std::vector<std::shared_ptr<GlobalIndexReader>>{};
        });
    ASSERT_OK_AND_ASSIGN(std::optional<GlobalIndexEvaluatorImpl::Evaluation> single_hit,
                         single_reader_evaluator.EvaluateWithExactness(pred));
    ASSERT_TRUE(single_hit);
    ASSERT_EQ((std::set<int64_t>{0}), CollectPositions(single_hit->result));
    ASSERT_TRUE(single_hit->IsExact());

    ASSERT_OK_AND_ASSIGN(std::optional<GlobalIndexEvaluatorImpl::Evaluation> single_inexact,
                         single_reader_evaluator.EvaluateWithExactness(Equal("b", 1)));
    ASSERT_TRUE(single_inexact);
    ASSERT_EQ((std::set<int64_t>{2}), CollectPositions(single_inexact->result));
    ASSERT_FALSE(single_inexact->IsExact());
    ASSERT_EQ(RoaringBitmap64::From({2}), single_inexact->uncertain_rows);

    ASSERT_OK_AND_ASSIGN(std::optional<GlobalIndexEvaluatorImpl::Evaluation> single_empty,
                         single_reader_evaluator.EvaluateWithExactness(Equal("c", 2)));
    ASSERT_TRUE(single_empty);
    ASSERT_TRUE(CollectPositions(single_empty->result).empty());
    ASSERT_TRUE(single_empty->IsExact());
    ASSERT_TRUE(single_empty->result->IsExact());

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<GlobalIndexResult> eval_single_empty,
                         single_reader_evaluator.Evaluate(Equal("c", 2)));
    ASSERT_TRUE(eval_single_empty);
    ASSERT_TRUE(CollectPositions(eval_single_empty).empty());
    ASSERT_TRUE(eval_single_empty->IsExact());

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<GlobalIndexResult> eval_multi_exact,
                         multi_reader_evaluator.Evaluate(pred));
    ASSERT_TRUE(eval_multi_exact);
    ASSERT_EQ((std::set<int64_t>{0, 2}), CollectPositions(eval_multi_exact));
    ASSERT_TRUE(eval_multi_exact->IsExact());

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> disjoint_inexact_and,
                         PredicateBuilder::And({pred, Equal("b", 1)}));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<GlobalIndexResult> eval_disjoint_and,
                         single_reader_evaluator.Evaluate(disjoint_inexact_and));
    ASSERT_TRUE(eval_disjoint_and);
    ASSERT_TRUE(CollectPositions(eval_disjoint_and).empty());
    ASSERT_TRUE(eval_disjoint_and->IsExact());
}

}  // namespace paimon::test
