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

#pragma once

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "fmt/format.h"
#include "paimon/common/index/index_result_utils.h"
#include "paimon/macros.h"
#include "paimon/predicate/compound_predicate.h"
#include "paimon/predicate/full_text_match_predicate.h"
#include "paimon/predicate/leaf_predicate.h"

namespace paimon {

/// Shared precise evaluation over file row positions or real-time offsets.
/// Storage adapters query indexes and scan values; this class owns all exact predicate semantics.
template <typename Bitmap>
class PreciseIndexEvaluator {
 public:
    struct Evaluation {
        Bitmap rows;
        // Sources retain physical row positions or real-time offsets until all filtering and
        // root TopK are complete.
        std::map<std::string, std::shared_ptr<ScoredIndexResult<Bitmap>>> scores;
    };
    struct WindowEvaluation {
        Evaluation evaluation;
        std::optional<uint64_t> next_start;
    };
    using IndexEvaluator = std::function<Result<IndexWindowResult<Bitmap>>(
        const std::shared_ptr<LeafPredicate>&, const Bitmap&, std::optional<uint64_t>,
        std::optional<uint64_t>)>;
    using ScalarScanner =
        std::function<Result<Bitmap>(const std::shared_ptr<LeafPredicate>&, const Bitmap&)>;
    using LeafEstimator =
        std::function<Result<std::optional<double>>(const std::shared_ptr<LeafPredicate>&)>;

    PreciseIndexEvaluator(IndexEvaluator evaluate_index, ScalarScanner scan_scalar,
                          LeafEstimator estimate_leaf)
        : evaluate_index_(std::move(evaluate_index)),
          scan_scalar_(std::move(scan_scalar)),
          estimate_leaf_(std::move(estimate_leaf)) {}

    template <typename PrepareLeaf>
    static Status Prepare(const std::shared_ptr<Predicate>& predicate, PrepareLeaf prepare_leaf) {
        if (!predicate) {
            return Status::OK();
        }
        if (auto compound = std::dynamic_pointer_cast<CompoundPredicate>(predicate)) {
            const Function::Type type = compound->GetFunction().GetType();
            if (type != Function::Type::AND && type != Function::Type::OR) {
                return Status::Invalid("Unsupported compound predicate: ", predicate->ToString());
            }
            for (const auto& child : compound->Children()) {
                PAIMON_RETURN_NOT_OK(Prepare(child, prepare_leaf));
            }
            return Status::OK();
        }
        auto leaf = std::dynamic_pointer_cast<LeafPredicate>(predicate);
        if (!leaf) {
            return Status::Invalid("Predicate must contain leaf or compound predicates");
        }
        if (leaf->GetFunction().GetType() == Function::Type::FULL_TEXT_MATCH &&
            !std::dynamic_pointer_cast<FullTextMatchPredicate>(leaf)) {
            return Status::Invalid("FullTextMatch requires a full-text match predicate");
        }
        return prepare_leaf(leaf);
    }

    Result<Evaluation> Evaluate(const std::shared_ptr<Predicate>& predicate,
                                const Bitmap& candidates) const {
        if (!predicate || candidates.IsEmpty()) {
            return Evaluation{candidates, {}};
        }
        if (auto leaf = std::dynamic_pointer_cast<LeafPredicate>(predicate)) {
            PAIMON_ASSIGN_OR_RAISE(WindowEvaluation result,
                                   EvaluateLeaf(leaf, candidates, std::nullopt, std::nullopt));
            return std::move(result.evaluation);
        }
        if (auto compound = std::dynamic_pointer_cast<CompoundPredicate>(predicate)) {
            return EvaluateCompound(compound, candidates);
        }
        return Status::Invalid(fmt::format("unsupported predicate {}", predicate->ToString()));
    }

    Result<Evaluation> EvaluateCompound(const std::shared_ptr<CompoundPredicate>& predicate,
                                        const Bitmap& candidates) const {
        const Function::Type type = predicate->GetFunction().GetType();
        if (type == Function::Type::OR) {
            Evaluation result;
            for (const auto& child : predicate->Children()) {
                // Every branch must see the same input, including rows matched by earlier branches.
                PAIMON_ASSIGN_OR_RAISE(Evaluation child_result, Evaluate(child, candidates));
                result.rows |= child_result.rows;
                result.scores.insert(child_result.scores.begin(), child_result.scores.end());
            }
            return result;
        }
        if (type != Function::Type::AND) {
            return Status::Invalid(
                fmt::format("unsupported compound predicate {}", predicate->ToString()));
        }

        PAIMON_ASSIGN_OR_RAISE(std::vector<std::shared_ptr<Predicate>> children,
                               SortPredicatesBySelectivity(predicate->Children()));

        Evaluation result{candidates, {}};
        for (const auto& child : children) {
            PAIMON_ASSIGN_OR_RAISE(Evaluation child_result, Evaluate(child, result.rows));
            result.rows = std::move(child_result.rows);
            result.scores.insert(child_result.scores.begin(), child_result.scores.end());
            if (result.rows.IsEmpty()) {
                break;
            }
        }
        return result;
    }

    Result<WindowEvaluation> EvaluateWindow(const std::shared_ptr<Predicate>& predicate,
                                            const Bitmap& candidates, uint64_t start,
                                            uint64_t end) const {
        if (start >= end) {
            return Status::Invalid("Invalid precise index window bounds");
        }
        if (!predicate || candidates.IsEmpty()) {
            return WindowEvaluation{Evaluation{candidates, {}}, end};
        }
        if (auto leaf = std::dynamic_pointer_cast<LeafPredicate>(predicate)) {
            return EvaluateLeaf(leaf, candidates, start, end);
        }
        auto compound = std::dynamic_pointer_cast<CompoundPredicate>(predicate);
        if (!compound) {
            return Status::Invalid(
                fmt::format("Unsupported predicate {} in EvaluateWindow", predicate->ToString()));
        }
        Function::Type type = compound->GetFunction().GetType();
        if (type == Function::Type::OR) {
            WindowEvaluation result{Evaluation{}, std::nullopt};
            for (const auto& child : compound->Children()) {
                PAIMON_ASSIGN_OR_RAISE(WindowEvaluation evaluated,
                                       EvaluateWindow(child, candidates, start, end));
                result.evaluation.rows |= evaluated.evaluation.rows;
                result.evaluation.scores.insert(evaluated.evaluation.scores.begin(),
                                                evaluated.evaluation.scores.end());
                if (evaluated.next_start &&
                    (!result.next_start || *evaluated.next_start < *result.next_start)) {
                    result.next_start = evaluated.next_start;
                }
            }
            return result;
        }
        if (type != Function::Type::AND) {
            return Status::Invalid("Unsupported predicate, only support And/Or functions");
        }
        PAIMON_ASSIGN_OR_RAISE(std::vector<std::shared_ptr<Predicate>> children,
                               SortPredicatesBySelectivity(compound->Children()));
        WindowEvaluation result{Evaluation{candidates, {}}, end};
        for (const auto& child : children) {
            PAIMON_ASSIGN_OR_RAISE(WindowEvaluation evaluated,
                                   EvaluateWindow(child, result.evaluation.rows, start, end));
            result.evaluation.rows = std::move(evaluated.evaluation.rows);
            result.evaluation.scores.insert(evaluated.evaluation.scores.begin(),
                                            evaluated.evaluation.scores.end());
            if (!result.next_start || !evaluated.next_start) {
                result.next_start.reset();
            } else {
                result.next_start = std::max(*result.next_start, *evaluated.next_start);
            }
            if (result.evaluation.rows.IsEmpty()) {
                break;
            }
        }
        return result;
    }

    Result<std::optional<double>> EstimateSelectivity(
        const std::shared_ptr<Predicate>& predicate) const {
        if (!predicate) {
            return std::optional<double>();
        }
        if (auto leaf = std::dynamic_pointer_cast<LeafPredicate>(predicate)) {
            PAIMON_ASSIGN_OR_RAISE(std::optional<double> estimate, estimate_leaf_(leaf));
            if (estimate && (!std::isfinite(*estimate) || *estimate < 0.0 || *estimate > 1.0)) {
                return std::optional<double>();
            }
            return estimate;
        }
        auto compound = std::dynamic_pointer_cast<CompoundPredicate>(predicate);
        if (!compound) {
            return Status::Invalid(fmt::format("unsupported predicate {}", predicate->ToString()));
        }
        const Function::Type type = compound->GetFunction().GetType();
        if (type != Function::Type::AND && type != Function::Type::OR) {
            return Status::Invalid(
                fmt::format("unsupported compound predicate {}", predicate->ToString()));
        }
        std::optional<double> estimate =
            type == Function::Type::AND ? std::nullopt : std::make_optional(0.0);
        // These are scheduling hints. Continue visiting all children to propagate errors.
        for (const auto& child : compound->Children()) {
            PAIMON_ASSIGN_OR_RAISE(std::optional<double> child_estimate,
                                   EstimateSelectivity(child));
            if (type == Function::Type::AND) {
                if (child_estimate) {
                    if (estimate.has_value()) {
                        estimate = std::min(*estimate, *child_estimate);
                    } else {
                        estimate = *child_estimate;
                    }
                }
            } else if (estimate && child_estimate) {
                estimate = std::min(1.0, *estimate + *child_estimate);
            } else {
                estimate = std::nullopt;
            }
        }
        return estimate;
    }

 private:
    Result<WindowEvaluation> EvaluateLeaf(const std::shared_ptr<LeafPredicate>& predicate,
                                          const Bitmap& candidates, std::optional<uint64_t> start,
                                          std::optional<uint64_t> end) const {
        PAIMON_ASSIGN_OR_RAISE(IndexWindowResult<Bitmap> indexed,
                               evaluate_index_(predicate, candidates, start, end));
        if (end && indexed.next_start && *indexed.next_start < *end) {
            return Status::Invalid("Index query returned a non-advancing window position");
        }
        Evaluation evaluated{candidates, {}};
        bool full_text = predicate->GetFunction().GetType() == Function::Type::FULL_TEXT_MATCH;
        if (full_text) {
            // The source adapter validates requested scores. Preserve any returned score source
            // under the logical field name, independently of storage field mapping.
            PAIMON_ASSIGN_OR_RAISE(std::optional<Bitmap> rows,
                                   IndexResultUtils::GetRows(indexed.result));
            if (!rows) {
                return Status::Invalid("Full-text index did not return row positions");
            }
            evaluated.rows &= *rows;
            if (auto scored =
                    std::dynamic_pointer_cast<ScoredIndexResult<Bitmap>>(indexed.result)) {
                evaluated.scores.emplace(predicate->FieldName(), std::move(scored));
            }
        } else {
            PAIMON_ASSIGN_OR_RAISE(std::optional<Bitmap> rows,
                                   IndexResultUtils::GetUnscoredRows(indexed.result));
            if (rows) {
                evaluated.rows &= *rows;
            }
        }
        if (!indexed.result->IsExact() && !evaluated.rows.IsEmpty()) {
            if (full_text) {
                return Status::Invalid("Precise evaluation requires exact full-text index results");
            }
            PAIMON_ASSIGN_OR_RAISE(evaluated.rows, scan_scalar_(predicate, evaluated.rows));
        }
        return WindowEvaluation{std::move(evaluated), indexed.next_start};
    }

    Result<std::vector<std::shared_ptr<Predicate>>> SortPredicatesBySelectivity(
        const std::vector<std::shared_ptr<Predicate>>& predicates) const {
        struct Child {
            std::shared_ptr<Predicate> predicate;
            std::optional<double> selectivity;
        };
        std::vector<Child> children;
        children.reserve(predicates.size());
        for (const auto& child : predicates) {
            PAIMON_ASSIGN_OR_RAISE(std::optional<double> selectivity, EstimateSelectivity(child));
            children.push_back({child, selectivity});
        }
        std::stable_sort(children.begin(), children.end(), [](const Child& lhs, const Child& rhs) {
            if (!lhs.selectivity) {
                return false;
            }
            return !rhs.selectivity || *lhs.selectivity < *rhs.selectivity;
        });

        std::vector<std::shared_ptr<Predicate>> ordered;
        ordered.reserve(children.size());
        for (auto& child : children) {
            ordered.push_back(std::move(child.predicate));
        }
        return ordered;
    }

    IndexEvaluator evaluate_index_;
    ScalarScanner scan_scalar_;
    LeafEstimator estimate_leaf_;
};

}  // namespace paimon
