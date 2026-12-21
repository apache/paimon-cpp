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
    static std::shared_ptr<GlobalIndexResult> Bitmap(std::initializer_list<int64_t> positions) {
        RoaringBitmap64 bitmap;
        for (int64_t position : positions) {
            bitmap.Add(position);
        }
        return std::make_shared<BitmapGlobalIndexResult>(std::move(bitmap));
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
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<GlobalIndexResult> unsupported_result,
                         evaluator.Evaluate(unindexed));
    ASSERT_EQ(nullptr, unsupported_result);

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> and_predicate,
                         PredicateBuilder::And({indexed, unindexed}));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<GlobalIndexResult> and_result,
                         evaluator.Evaluate(and_predicate));
    ASSERT_EQ((std::set<int64_t>{1, 3}), CollectPositions(and_result));

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> or_predicate,
                         PredicateBuilder::Or({indexed, unindexed}));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<GlobalIndexResult> or_result,
                         evaluator.Evaluate(or_predicate));
    ASSERT_EQ(nullptr, or_result);
}

TEST_F(GlobalIndexEvaluatorImplTest, ReportsContributingFields) {
    GlobalIndexEvaluatorImpl evaluator = CreateEvaluator();
    std::shared_ptr<Predicate> indexed = Equal("a", 0);
    std::shared_ptr<Predicate> unindexed = Equal("b", 1);

    ASSERT_OK_AND_ASSIGN(std::optional<GlobalIndexEvaluatorImpl::Evaluation> evaluation,
                         evaluator.EvaluateWithContributingFields(nullptr));
    ASSERT_FALSE(evaluation);
    ASSERT_OK_AND_ASSIGN(evaluation, evaluator.EvaluateWithContributingFields(unindexed));
    ASSERT_FALSE(evaluation);

    ASSERT_OK_AND_ASSIGN(evaluation, evaluator.EvaluateWithContributingFields(indexed));
    ASSERT_TRUE(evaluation);
    ASSERT_EQ((std::set<int64_t>{1, 3}), CollectPositions(evaluation->result));
    ASSERT_EQ((std::set<int32_t>{0}), evaluation->contributing_field_ids);

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> and_predicate,
                         PredicateBuilder::And({indexed, unindexed}));
    ASSERT_OK_AND_ASSIGN(evaluation, evaluator.EvaluateWithContributingFields(and_predicate));
    ASSERT_TRUE(evaluation);
    ASSERT_EQ((std::set<int64_t>{1, 3}), CollectPositions(evaluation->result));
    ASSERT_EQ((std::set<int32_t>{0}), evaluation->contributing_field_ids);

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> or_predicate,
                         PredicateBuilder::Or({indexed, unindexed}));
    ASSERT_OK_AND_ASSIGN(evaluation, evaluator.EvaluateWithContributingFields(or_predicate));
    ASSERT_FALSE(evaluation);

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> discarded_or,
                         PredicateBuilder::And({or_predicate, Equal("c", 2)}));
    ASSERT_OK_AND_ASSIGN(evaluation, evaluator.EvaluateWithContributingFields(discarded_or));
    ASSERT_TRUE(evaluation);
    ASSERT_EQ((std::set<int64_t>{1, 3}), CollectPositions(evaluation->result));
    ASSERT_EQ((std::set<int32_t>{2}), evaluation->contributing_field_ids);

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> unvisited_or,
                         PredicateBuilder::Or({unindexed, Equal("missing", 0)}));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> discarded_unvisited_or,
                         PredicateBuilder::And({unvisited_or, indexed}));
    ASSERT_OK_AND_ASSIGN(evaluation,
                         evaluator.EvaluateWithContributingFields(discarded_unvisited_or));
    ASSERT_TRUE(evaluation);
    ASSERT_EQ((std::set<int64_t>{1, 3}), CollectPositions(evaluation->result));
    ASSERT_EQ((std::set<int32_t>{0}), evaluation->contributing_field_ids);

    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<Predicate> indexed_or,
        PredicateBuilder::Or({indexed, PredicateBuilder::IsNull(0, "a", FieldType::BIGINT)}));
    ASSERT_OK_AND_ASSIGN(evaluation, evaluator.EvaluateWithContributingFields(indexed_or));
    ASSERT_TRUE(evaluation);
    ASSERT_EQ((std::set<int64_t>{1, 2, 3}), CollectPositions(evaluation->result));
    ASSERT_EQ((std::set<int32_t>{0}), evaluation->contributing_field_ids);

    std::shared_ptr<Predicate> declined =
        PredicateBuilder::NotEqual(0, "a", FieldType::BIGINT, Literal(static_cast<int64_t>(1)));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> partly_declined,
                         PredicateBuilder::And({indexed, declined}));
    ASSERT_OK_AND_ASSIGN(evaluation, evaluator.EvaluateWithContributingFields(partly_declined));
    ASSERT_TRUE(evaluation);
    ASSERT_EQ((std::set<int64_t>{1, 3}), CollectPositions(evaluation->result));
    ASSERT_TRUE(evaluation->contributing_field_ids.empty());

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> nested_declined,
                         PredicateBuilder::Or({indexed, partly_declined}));
    ASSERT_OK_AND_ASSIGN(evaluation, evaluator.EvaluateWithContributingFields(nested_declined));
    ASSERT_TRUE(evaluation);
    ASSERT_EQ((std::set<int64_t>{1, 3}), CollectPositions(evaluation->result));
    ASSERT_TRUE(evaluation->contributing_field_ids.empty());
}

TEST_F(GlobalIndexEvaluatorImplTest, AndWithEmptyResultShortCircuits) {
    GlobalIndexEvaluatorImpl evaluator = CreateEvaluator();
    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<Predicate> predicate,
        PredicateBuilder::And(
            {Equal("a", 0), PredicateBuilder::IsNull(0, "a", FieldType::BIGINT), Equal("c", 2)}));
    ASSERT_OK_AND_ASSIGN(std::optional<GlobalIndexEvaluatorImpl::Evaluation> evaluation,
                         evaluator.EvaluateWithContributingFields(predicate));
    ASSERT_TRUE(evaluation);
    ASSERT_TRUE(CollectPositions(evaluation->result).empty());
    ASSERT_EQ((std::set<int32_t>{0}), evaluation->contributing_field_ids);
    ASSERT_EQ(1, reader_->EqualCalls());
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

TEST_F(GlobalIndexEvaluatorImplTest, ArrayFieldPartialCoverageUnionsUncoveredAndMarksDeclined) {
    class StubArrayFieldReader : public RecordingGlobalIndexReader {
     public:
        explicit StubArrayFieldReader(std::map<int32_t, std::vector<int64_t>> hits)
            : hits_(std::move(hits)) {}

        Result<std::shared_ptr<GlobalIndexResult>> VisitArrayField(
            int32_t field_id, Function::Type /*function_type*/,
            const std::vector<Literal>& /*literals*/) override {
            auto iter = hits_.find(field_id);
            if (iter == hits_.end()) {
                return std::shared_ptr<GlobalIndexResult>(nullptr);
            }
            RoaringBitmap64 bitmap;
            for (int64_t id : iter->second) {
                bitmap.Add(id);
            }
            return std::make_shared<BitmapGlobalIndexResult>(std::move(bitmap));
        }

     private:
        std::map<int32_t, std::vector<int64_t>> hits_;
    };

    auto child_struct = DataField::ConvertDataFieldsToArrowStructType(
        {DataField(11, arrow::field("tag_id", arrow::int64())),
         DataField(12, arrow::field("tag_key", arrow::utf8()))});
    auto schema = std::make_shared<TableSchema>(
        /*version=*/1, /*id=*/0,
        std::vector<DataField>{DataField(0, arrow::field("tags", arrow::list(child_struct)))},
        /*highest_field_id=*/12, /*partition_keys=*/std::vector<std::string>(),
        /*primary_keys=*/std::vector<std::string>(), std::map<std::string, std::string>(),
        std::nullopt, 0);

    // Universe is [0, 5]:
    // - tag_id (11) is covered only on [0, 2] with hit {1} -> candidate superset {1, 3, 4, 5}.
    // - tag_key (12) is covered on all [0, 5] with hits {1, 4} -> exact {1, 4}.
    auto reader_id =
        std::make_shared<StubArrayFieldReader>(std::map<int32_t, std::vector<int64_t>>{{11, {1}}});
    auto reader_key = std::make_shared<StubArrayFieldReader>(
        std::map<int32_t, std::vector<int64_t>>{{12, {1, 4}}});

    GlobalIndexEvaluatorImpl evaluator(
        schema,
        [](int32_t) -> Result<std::vector<std::shared_ptr<GlobalIndexReader>>> {
            return std::vector<std::shared_ptr<GlobalIndexReader>>();
        },
        [reader_id, reader_key](int32_t field_id, int32_t child_field_id)
            -> Result<GlobalIndexEvaluatorImpl::ArrayFieldReaders> {
            if (field_id != 0) {
                return GlobalIndexEvaluatorImpl::ArrayFieldReaders{};
            }
            if (child_field_id == 11) {
                return GlobalIndexEvaluatorImpl::ArrayFieldReaders{
                    {reader_id}, {Range(0, 2)}, {Range(0, 5)}};
            }
            if (child_field_id == 12) {
                return GlobalIndexEvaluatorImpl::ArrayFieldReaders{
                    {reader_key}, {Range(0, 5)}, {Range(0, 5)}};
            }
            return GlobalIndexEvaluatorImpl::ArrayFieldReaders{};
        });

    auto p_id = PredicateBuilder::ArrayFieldContains(0, "tags", "tag_id", FieldType::BIGINT,
                                                     Literal(static_cast<int64_t>(10)));
    auto p_key = PredicateBuilder::ArrayFieldContains(0, "tags", "tag_key", FieldType::STRING,
                                                      Literal(FieldType::STRING, "room", 4));
    auto p_not_null = PredicateBuilder::IsNotNull(0, "tags", FieldType::ARRAY);

    // Partial coverage on tag_id preserves uncovered rows {3, 4, 5} and marks field 0 declined.
    ASSERT_OK_AND_ASSIGN(auto eval_id, evaluator.EvaluateWithContributingFields(p_id));
    ASSERT_TRUE(eval_id);
    ASSERT_EQ(CollectPositions(eval_id->result), (std::set<int64_t>{1, 3, 4, 5}));
    ASSERT_TRUE(eval_id->contributing_field_ids.empty());
    ASSERT_EQ(eval_id->declined_field_ids, (std::set<int32_t>{0}));

    // Full coverage on tag_key yields exact {1, 4} and marks field 0 contributing.
    ASSERT_OK_AND_ASSIGN(auto eval_key, evaluator.EvaluateWithContributingFields(p_key));
    ASSERT_TRUE(eval_key);
    ASSERT_EQ(CollectPositions(eval_key->result), (std::set<int64_t>{1, 4}));
    ASSERT_EQ(eval_key->contributing_field_ids, (std::set<int32_t>{0}));
    ASSERT_TRUE(eval_key->declined_field_ids.empty());

    // AND(tag_id, tag_key, tags IS NOT NULL): tag_key still prunes row 3 and 5 in shard [3, 5],
    // redundant IS NOT NULL is pruned, and field 0 remains declined so post-filter checks row 4.
    ASSERT_OK_AND_ASSIGN(auto p_and, PredicateBuilder::And({p_id, p_key, p_not_null}));
    ASSERT_OK_AND_ASSIGN(auto eval_and, evaluator.EvaluateWithContributingFields(p_and));
    ASSERT_TRUE(eval_and);
    ASSERT_EQ(CollectPositions(eval_and->result), (std::set<int64_t>{1, 4}));
    ASSERT_TRUE(eval_and->contributing_field_ids.empty());
    ASSERT_EQ(eval_and->declined_field_ids, (std::set<int32_t>{0}));
}

}  // namespace paimon::test
