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

#include "paimon/core/operation/precise_index_evaluator.h"

#include <limits>
#include <map>
#include <string>
#include <type_traits>
#include <vector>

#include "gtest/gtest.h"
#include "paimon/file_index/file_index_result.h"
#include "paimon/predicate/full_text_match.h"
#include "paimon/predicate/predicate_builder.h"
#include "paimon/testing/utils/testharness.h"
#include "paimon/utils/roaring_bitmap32.h"

namespace paimon::test {
namespace {
using Evaluator = PreciseIndexEvaluator<RoaringBitmap32>;
using Evaluation = Evaluator::Evaluation;
using WindowEvaluation = Evaluator::WindowEvaluation;

class WindowPredicateTest : public ::testing::Test {
 protected:
    std::shared_ptr<Predicate> Leaf(const std::string& name) {
        return PredicateBuilder::Equal(0, name, FieldType::INT, Literal(1));
    }

    Evaluator MakeEvaluator() {
        return Evaluator(
            [this](const std::shared_ptr<LeafPredicate>& leaf, const RoaringBitmap32& candidates,
                   std::optional<uint64_t> start,
                   std::optional<uint64_t> end) -> Result<FileIndexWindowResult> {
                const auto& matches = matches_[leaf->FieldName()];
                RoaringBitmap32 selected = RoaringBitmap32::And(matches, candidates);
                std::optional<uint64_t> next_start;
                if (start && end) {
                    calls_.push_back(leaf->FieldName());
                    RoaringBitmap32 within;
                    within.AddRange(static_cast<int32_t>(*start), static_cast<int32_t>(*end));
                    selected &= within;
                    auto next = matches.NextValue(static_cast<int32_t>(*end));
                    if (next) {
                        next_start = *next;
                    }
                }
                PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<BitmapIndexResult> result,
                                       BitmapIndexResult::Create(std::move(selected), true));
                return FileIndexWindowResult{std::move(result), next_start};
            },
            [](const std::shared_ptr<Predicate>&,
               const RoaringBitmap32&) -> Result<RoaringBitmap32> {
                return Status::Invalid("Exact indexes must not trigger a value scan");
            },
            [](const std::shared_ptr<LeafPredicate>&) -> Result<std::optional<double>> {
                return std::optional<double>();
            });
    }

    std::map<std::string, RoaringBitmap32> matches_;
    std::vector<std::string> calls_;
};

TEST_F(WindowPredicateTest, AndAndOrMergeFuturePositions) {
    matches_["a"] = RoaringBitmap32::From({1, 6000, 12000});
    matches_["b"] = RoaringBitmap32::From({1, 10000, 12000});
    auto evaluator = MakeEvaluator();
    ASSERT_OK_AND_ASSIGN(auto conjunction, PredicateBuilder::And({Leaf("a"), Leaf("b")}));
    ASSERT_OK_AND_ASSIGN(auto disjunction, PredicateBuilder::Or({Leaf("a"), Leaf("b")}));
    auto candidates = RoaringBitmap32::From({1});
    ASSERT_OK_AND_ASSIGN(auto result, evaluator.EvaluateWindow(conjunction, candidates, 0, 4096));
    ASSERT_EQ(result.evaluation.rows, candidates);
    ASSERT_EQ(result.next_start, 10000);
    ASSERT_OK_AND_ASSIGN(result, evaluator.EvaluateWindow(disjunction, candidates, 0, 4096));
    ASSERT_EQ(result.evaluation.rows, candidates);
    ASSERT_EQ(result.next_start, 6000);

    matches_["a"] = candidates;  // Last window may still contain matches.
    ASSERT_OK_AND_ASSIGN(result, evaluator.EvaluateWindow(conjunction, candidates, 0, 4096));
    ASSERT_EQ(result.evaluation.rows, candidates);
    ASSERT_FALSE(result.next_start);
    ASSERT_OK_AND_ASSIGN(result, evaluator.EvaluateWindow(disjunction, candidates, 0, 4096));
    ASSERT_EQ(result.next_start, 10000);
    matches_["b"] = candidates;
    ASSERT_OK_AND_ASSIGN(result, evaluator.EvaluateWindow(disjunction, candidates, 0, 4096));
    ASSERT_FALSE(result.next_start);
}

TEST_F(WindowPredicateTest, EmptyCurrentIntersectionDoesNotExhaustFutureWindows) {
    matches_["a"] = RoaringBitmap32::From({1, 8000});
    matches_["b"] = RoaringBitmap32::From({2, 8000});
    matches_["c"] = RoaringBitmap32::From({8000});
    auto evaluator = MakeEvaluator();
    ASSERT_OK_AND_ASSIGN(auto predicate, PredicateBuilder::And({Leaf("a"), Leaf("b"), Leaf("c")}));
    auto candidates = RoaringBitmap32::From({1, 2});
    ASSERT_OK_AND_ASSIGN(auto result, evaluator.EvaluateWindow(predicate, candidates, 0, 4096));
    ASSERT_TRUE(result.evaluation.rows.IsEmpty());
    ASSERT_EQ(result.next_start, 8000);
    ASSERT_EQ(calls_, (std::vector<std::string>{"a", "b"}));
    ASSERT_OK_AND_ASSIGN(
        result, evaluator.EvaluateWindow(predicate, RoaringBitmap32::From({8000}), 8000, 9000));
    ASSERT_EQ(result.evaluation.rows, RoaringBitmap32::From({8000}));
    ASSERT_FALSE(result.next_start);
}

TEST_F(WindowPredicateTest, WindowTraversalMatchesWholePredicateWithRestrictedCandidates) {
    matches_["a"] = RoaringBitmap32::From({0, 2, 5, 8, 13, 18, 25});
    matches_["b"] = RoaringBitmap32::From({1, 2, 8, 12, 18, 24});
    matches_["c"] = RoaringBitmap32::From({0, 1, 7, 8, 13, 24, 25});
    ASSERT_OK_AND_ASSIGN(auto either, PredicateBuilder::Or({Leaf("a"), Leaf("b")}));
    ASSERT_OK_AND_ASSIGN(auto both, PredicateBuilder::And({Leaf("a"), Leaf("b")}));
    ASSERT_OK_AND_ASSIGN(auto nested_and, PredicateBuilder::And({either, Leaf("c")}));
    ASSERT_OK_AND_ASSIGN(auto nested_or, PredicateBuilder::Or({both, Leaf("c")}));
    auto evaluator = MakeEvaluator();
    for (const auto& predicate : {either, both, nested_and, nested_or}) {
        for (bool restrict_candidates : {false, true}) {
            RoaringBitmap32 candidates;
            candidates.AddRange(0, 30);
            if (restrict_candidates) {
                candidates -= RoaringBitmap32::From({0, 2, 8, 13, 24});
            }
            ASSERT_OK_AND_ASSIGN(auto expected, evaluator.Evaluate(predicate, candidates));
            for (uint64_t size : {1, 3, 8, 30}) {
                RoaringBitmap32 actual;
                uint64_t start = 0;
                while (start < 30) {
                    uint64_t end = std::min(uint64_t{30}, start + size);
                    RoaringBitmap32 window;
                    window.AddRange(static_cast<int32_t>(start), static_cast<int32_t>(end));
                    window &= candidates;
                    ASSERT_OK_AND_ASSIGN(auto result,
                                         evaluator.EvaluateWindow(predicate, window, start, end));
                    actual |= result.evaluation.rows;
                    if (!result.next_start) {
                        break;
                    }
                    ASSERT_GE(*result.next_start, end);
                    start = *result.next_start;
                }
                ASSERT_EQ(actual, expected.rows);
            }
        }
    }
}

TEST_F(WindowPredicateTest, EmptyCandidatesAndNoPredicateDoNotClaimFutureExhaustion) {
    auto evaluator = MakeEvaluator();
    ASSERT_OK_AND_ASSIGN(auto empty, evaluator.EvaluateWindow(Leaf("a"), RoaringBitmap32(), 0, 4));
    ASSERT_TRUE(empty.evaluation.rows.IsEmpty());
    ASSERT_EQ(empty.next_start, 4);
    ASSERT_TRUE(calls_.empty());
    auto candidates = RoaringBitmap32::From({1, 2});
    ASSERT_OK_AND_ASSIGN(auto all, evaluator.EvaluateWindow(nullptr, candidates, 0, 4));
    ASSERT_EQ(all.evaluation.rows, candidates);
    ASSERT_EQ(all.next_start, 4);
    ASSERT_NOK(evaluator.EvaluateWindow(nullptr, candidates, 4, 4));
}

TEST(PrecisePredicateTest, SharedResultToolsPreserveRowAvailability) {
    std::shared_ptr<FileIndexResult> result = FileIndexResult::Remain();
    ASSERT_OK_AND_ASSIGN(std::optional<RoaringBitmap32> rows, IndexResultUtils::GetRows(result));
    ASSERT_FALSE(rows);

    result = FileIndexResult::Skip();
    ASSERT_OK_AND_ASSIGN(rows, IndexResultUtils::GetRows(result));
    ASSERT_TRUE(rows);
    ASSERT_TRUE(rows->IsEmpty());

    RoaringBitmap32 expected;
    expected.Add(1);
    ASSERT_OK_AND_ASSIGN(result, ScoredFileIndexResult::Create(expected, {0.5f}, true));
    ASSERT_OK_AND_ASSIGN(rows, IndexResultUtils::GetRows(result));
    ASSERT_TRUE(rows);
    ASSERT_EQ(*rows, expected);
    ASSERT_NOK(IndexResultUtils::GetUnscoredRows(result));
}

TEST(PrecisePredicateTest, ExactAndInexactIndexesShareWholeAndWindowFiltering) {
    RoaringBitmap32 candidates;
    candidates.Add(1);
    candidates.Add(2);
    candidates.Add(3);
    candidates.Add(4);
    RoaringBitmap32 matches;
    matches.Add(1);
    matches.Add(3);
    auto predicate = PredicateBuilder::Equal(0, "value", FieldType::INT, Literal(1));
    std::shared_ptr<FileIndexResult> indexed;
    int32_t scans = 0;
    RoaringBitmap32 scanned;
    Evaluator evaluator(
        [&](const std::shared_ptr<LeafPredicate>&, const RoaringBitmap32&,
            std::optional<uint64_t> start,
            std::optional<uint64_t> end) -> Result<FileIndexWindowResult> {
            return FileIndexWindowResult{indexed,
                                         start && end ? std::optional<uint64_t>(10) : std::nullopt};
        },
        [&](const std::shared_ptr<Predicate>&,
            const RoaringBitmap32& rows) -> Result<RoaringBitmap32> {
            ++scans;
            scanned = rows;
            return RoaringBitmap32::And(rows, matches);
        },
        [](const std::shared_ptr<LeafPredicate>&) -> Result<std::optional<double>> {
            return std::optional<double>();
        });

    for (int32_t mode = 0; mode < 3; ++mode) {
        if (mode == 0) {
            ASSERT_OK_AND_ASSIGN(indexed, BitmapIndexResult::Create(matches, true));
        } else if (mode == 1) {
            RoaringBitmap32 approximate;
            approximate.Add(1);
            approximate.Add(2);
            approximate.Add(3);
            ASSERT_OK_AND_ASSIGN(indexed, BitmapIndexResult::Create(approximate, false));
        } else {
            indexed = FileIndexResult::Remain();
        }
        scans = 0;
        ASSERT_OK_AND_ASSIGN(auto whole, evaluator.Evaluate(predicate, candidates));
        ASSERT_OK_AND_ASSIGN(auto window, evaluator.EvaluateWindow(predicate, candidates, 0, 5));
        RoaringBitmap32 expected = matches;
        if (mode == 1) {
            ASSERT_FALSE(scanned.Contains(4));
        }
        ASSERT_EQ(whole.rows, expected);
        ASSERT_EQ(window.evaluation.rows, expected);
        ASSERT_EQ(window.next_start, 10);
        ASSERT_EQ(scans, mode == 0 ? 0 : 2);
    }
    indexed.reset();
    ASSERT_NOK_WITH_MSG(evaluator.Evaluate(predicate, candidates), "null result");
}

TEST(PrecisePredicateTest, CombinesInexactLeavesByOperator) {
    auto a = PredicateBuilder::Equal(0, "a", FieldType::INT, Literal(1));
    auto b = PredicateBuilder::Equal(1, "b", FieldType::INT, Literal(2));
    auto exact = PredicateBuilder::Equal(2, "c", FieldType::INT, Literal(3));
    auto missing = PredicateBuilder::Equal(3, "d", FieldType::INT, Literal(4));
    auto candidates = RoaringBitmap32::From({0, 1, 2, 3, 4, 5});
    std::map<std::string, RoaringBitmap32> hits{{"a", RoaringBitmap32::From({0, 1, 2})},
                                                {"b", RoaringBitmap32::From({1, 2, 3})},
                                                {"c", RoaringBitmap32::From({1, 4})}};
    std::vector<RoaringBitmap32> scans;
    std::shared_ptr<Predicate> filter;
    Evaluator evaluator(
        [&](const std::shared_ptr<LeafPredicate>& leaf, const RoaringBitmap32& rows,
            std::optional<uint64_t>, std::optional<uint64_t> end) -> Result<FileIndexWindowResult> {
            if (leaf == missing) {
                return FileIndexWindowResult{FileIndexResult::Remain(), end};
            }
            PAIMON_ASSIGN_OR_RAISE(
                std::shared_ptr<BitmapIndexResult> result,
                BitmapIndexResult::Create(RoaringBitmap32::And(rows, hits.at(leaf->FieldName())),
                                          leaf == exact));
            // The two inexact leaves determine both the earliest OR and latest AND continuation.
            std::optional<uint64_t> next;
            if (end) {
                next = leaf == a ? 8 : (leaf == b ? 12 : 10);
            }
            return FileIndexWindowResult{std::move(result), next};
        },
        [&](const std::shared_ptr<Predicate>& predicate,
            const RoaringBitmap32& rows) -> Result<RoaringBitmap32> {
            filter = predicate;
            scans.push_back(rows);
            return RoaringBitmap32::And(rows, RoaringBitmap32::From({1, 2}));
        },
        [](const std::shared_ptr<LeafPredicate>&) -> Result<std::optional<double>> {
            return std::optional<double>();
        });

    ASSERT_OK_AND_ASSIGN(auto conjunction, PredicateBuilder::And({a, exact, b}));
    ASSERT_OK_AND_ASSIGN(auto result, evaluator.Evaluate(conjunction, candidates));
    ASSERT_EQ(scans.size(), 1u);
    ASSERT_EQ(scans.front(), RoaringBitmap32::From({1}));
    ASSERT_OK_AND_ASSIGN(auto expected, PredicateBuilder::And({a, b}));
    ASSERT_TRUE(filter);
    ASSERT_EQ(*filter, *expected);
    ASSERT_EQ(result.rows, RoaringBitmap32::From({1}));

    scans.clear();
    ASSERT_OK_AND_ASSIGN(auto window, evaluator.EvaluateWindow(conjunction, candidates, 0, 6));
    ASSERT_EQ(window.evaluation.rows, result.rows);
    ASSERT_EQ(window.next_start, 12u);
    ASSERT_EQ(scans, (std::vector<RoaringBitmap32>{RoaringBitmap32::From({1})}));
    ASSERT_EQ(*filter, *expected);

    scans.clear();
    ASSERT_OK_AND_ASSIGN(auto disjunction, PredicateBuilder::Or({exact, a, b}));
    ASSERT_OK_AND_ASSIGN(result, evaluator.Evaluate(disjunction, candidates));
    // Recheck the union of possible hits, including row 1, also matched by the exact index.
    ASSERT_EQ(scans.size(), 1u);
    ASSERT_EQ(scans.front(), RoaringBitmap32::From({0, 1, 2, 3}));
    ASSERT_OK_AND_ASSIGN(expected, PredicateBuilder::Or({a, b}));
    ASSERT_EQ(*filter, *expected);
    ASSERT_EQ(result.rows, RoaringBitmap32::From({1, 2, 4}));

    scans.clear();
    ASSERT_OK_AND_ASSIGN(window, evaluator.EvaluateWindow(disjunction, candidates, 0, 6));
    ASSERT_EQ(window.evaluation.rows, result.rows);
    ASSERT_EQ(window.next_start, 8u);
    ASSERT_EQ(scans, (std::vector<RoaringBitmap32>{RoaringBitmap32::From({0, 1, 2, 3})}));
    ASSERT_EQ(*filter, *expected);

    // An empty scalar recheck skips the nested OR but does not exhaust future windows.
    ASSERT_OK_AND_ASSIGN(auto nested, PredicateBuilder::And({a, disjunction}));
    scans.clear();
    ASSERT_OK_AND_ASSIGN(window,
                         evaluator.EvaluateWindow(nested, RoaringBitmap32::From({0}), 0, 6));
    ASSERT_TRUE(window.evaluation.rows.IsEmpty());
    ASSERT_EQ(window.next_start, 8u);
    ASSERT_EQ(scans.size(), 1u);
    ASSERT_EQ(*filter, *a);

    scans.clear();
    ASSERT_OK_AND_ASSIGN(auto with_missing, PredicateBuilder::Or({exact, a, missing}));
    ASSERT_OK_AND_ASSIGN(result, evaluator.Evaluate(with_missing, candidates));
    ASSERT_EQ(scans.size(), 1u);
    ASSERT_EQ(scans.front(), candidates);
    ASSERT_OK_AND_ASSIGN(expected, PredicateBuilder::Or({a, missing}));
    ASSERT_EQ(*filter, *expected);
    ASSERT_EQ(result.rows, RoaringBitmap32::From({1, 2, 4}));

    scans.clear();
    hits["a"] = RoaringBitmap32();
    hits["b"] = RoaringBitmap32();
    ASSERT_OK_AND_ASSIGN(result, evaluator.Evaluate(disjunction, candidates));
    ASSERT_TRUE(scans.empty());
    ASSERT_EQ(result.rows, hits.at("c"));

    hits["a"] = candidates;
    hits["c"] = RoaringBitmap32();
    ASSERT_OK_AND_ASSIGN(result, evaluator.Evaluate(conjunction, candidates));
    ASSERT_TRUE(scans.empty());
    ASSERT_TRUE(result.rows.IsEmpty());
}

TEST(PrecisePredicateTest, SharedResultToolsProjectScoresAfterFiltering) {
    RoaringBitmap32 indexed_rows;
    indexed_rows.Add(1);
    indexed_rows.Add(3);
    RoaringBitmap32 selected;
    selected.Add(3);
    ASSERT_OK_AND_ASSIGN(auto scored,
                         ScoredFileIndexResult::Create(indexed_rows, {0.2f, 0.8f}, true));
    ASSERT_OK_AND_ASSIGN(auto full_text, PredicateBuilder::FullTextMatch(
                                             0, std::make_shared<FullTextMatch>("text", "match")));
    auto scalar = PredicateBuilder::Equal(1, "value", FieldType::INT, Literal(1));
    ASSERT_OK_AND_ASSIGN(auto predicate, PredicateBuilder::And({full_text, scalar}));
    Evaluator evaluator(
        [&](const std::shared_ptr<LeafPredicate>& leaf, const RoaringBitmap32&,
            std::optional<uint64_t>, std::optional<uint64_t>) -> Result<FileIndexWindowResult> {
            if (leaf->FieldName() == "value") {
                PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<BitmapIndexResult> filtered,
                                       BitmapIndexResult::Create(selected, true));
                return FileIndexWindowResult{std::move(filtered), std::nullopt};
            }
            return FileIndexWindowResult{scored, std::nullopt};
        },
        [](const std::shared_ptr<Predicate>&, const RoaringBitmap32&) -> Result<RoaringBitmap32> {
            return Status::Invalid("Full-text matches must not scan scalar values");
        },
        [](const std::shared_ptr<LeafPredicate>&) -> Result<std::optional<double>> {
            return std::optional<double>();
        });
    ASSERT_OK_AND_ASSIGN(auto whole, evaluator.Evaluate(predicate, indexed_rows));
    ASSERT_OK_AND_ASSIGN(auto window, evaluator.EvaluateWindow(predicate, indexed_rows, 0, 4));
    ASSERT_EQ(whole.rows, selected);
    ASSERT_EQ(window.evaluation.rows, selected);
    ASSERT_FALSE(window.next_start);
    struct ScoreBinding {
        std::string field_name;
    };
    std::map<int32_t, ScoreBinding> bindings{{0, {"text"}}};
    auto schema = arrow::schema({arrow::field("score", arrow::float32())});
    for (const auto& evaluation : {whole, window.evaluation}) {
        ASSERT_OK_AND_ASSIGN(auto projected, IndexResultUtils::CreateOutputScores(
                                                 evaluation.rows, evaluation.scores, bindings,
                                                 schema, std::make_optional<std::string>("text")));
        ASSERT_EQ(projected.at("score"), std::vector<float>{0.8f});
        ASSERT_EQ(projected.at(SpecialFields::IndexScoreFieldName("text")),
                  std::vector<float>{0.8f});
    }
    RoaringBitmap32 missing;
    missing.Add(2);
    ASSERT_NOK_WITH_MSG(IndexResultUtils::AlignScores(scored, missing), "do not cover");
    bindings[0].field_name = "missing";
    ASSERT_NOK_WITH_MSG(IndexResultUtils::CreateOutputScores(whole.rows, whole.scores, bindings,
                                                             schema, std::nullopt),
                        "did not return scores");
}
}  // namespace
}  // namespace paimon::test
