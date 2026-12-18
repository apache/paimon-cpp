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
#include "paimon/predicate/predicate_builder.h"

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

        void MergeAndNextStart(std::optional<uint64_t> next) {
            if (next_start && next) {
                next_start = std::max(*next_start, *next);
            } else {
                next_start.reset();
            }
        }

        void MergeOrNextStart(std::optional<uint64_t> next) {
            if (next && (!next_start || *next < *next_start)) {
                next_start = next;
            }
        }
    };
    using IndexEvaluator = std::function<Result<IndexWindowResult<Bitmap>>(
        const std::shared_ptr<LeafPredicate>&, const Bitmap&, std::optional<uint64_t>,
        std::optional<uint64_t>)>;
    using ScalarScanner =
        std::function<Result<Bitmap>(const std::shared_ptr<Predicate>&, const Bitmap&)>;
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
        PAIMON_ASSIGN_OR_RAISE(WindowEvaluation result,
                               EvaluateInternal(predicate, candidates, std::nullopt));
        return std::move(result.evaluation);
    }

    Result<WindowEvaluation> EvaluateWindow(const std::shared_ptr<Predicate>& predicate,
                                            const Bitmap& candidates, uint64_t start,
                                            uint64_t end) const {
        if (start >= end) {
            return Status::Invalid("Invalid precise index window bounds");
        }
        return EvaluateInternal(predicate, candidates, Window{start, end});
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
    struct Window {
        uint64_t start;
        uint64_t end;
    };

    struct LeafEvaluation {
        WindowEvaluation result;
        bool needs_scan;
    };

    Result<WindowEvaluation> EvaluateInternal(const std::shared_ptr<Predicate>& predicate,
                                              const Bitmap& candidates,
                                              const std::optional<Window>& window) const {
        if (!predicate || candidates.IsEmpty()) {
            return WindowEvaluation{Evaluation{candidates, {}},
                                    window ? std::make_optional(window->end) : std::nullopt};
        }
        if (auto leaf = std::dynamic_pointer_cast<LeafPredicate>(predicate)) {
            PAIMON_ASSIGN_OR_RAISE(LeafEvaluation indexed,
                                   EvaluateLeafIndex(leaf, candidates, window));
            if (indexed.needs_scan) {
                auto& rows = indexed.result.evaluation.rows;
                PAIMON_ASSIGN_OR_RAISE(rows, scan_scalar_(leaf, rows));
            }
            return std::move(indexed.result);
        }
        auto compound = std::dynamic_pointer_cast<CompoundPredicate>(predicate);
        if (!compound) {
            return Status::Invalid(fmt::format("unsupported predicate {}", predicate->ToString()));
        }
        switch (compound->GetFunction().GetType()) {
            case Function::Type::AND:
                return EvaluateAnd(compound->Children(), candidates, window);
            case Function::Type::OR:
                return EvaluateOr(compound->Children(), candidates, window);
            default:
                return Status::Invalid("Unsupported compound predicate: ", predicate->ToString());
        }
    }

    Result<WindowEvaluation> EvaluateAnd(const std::vector<std::shared_ptr<Predicate>>& predicates,
                                         const Bitmap& candidates,
                                         const std::optional<Window>& window) const {
        PAIMON_ASSIGN_OR_RAISE(std::vector<std::shared_ptr<Predicate>> children,
                               SortPredicatesBySelectivity(predicates));
        WindowEvaluation result{Evaluation{candidates, {}},
                                window ? std::make_optional(window->end) : std::nullopt};
        auto& [rows, scores] = result.evaluation;
        std::vector<std::shared_ptr<Predicate>> residuals;
        auto scan_residuals = [&]() -> Status {
            if (!residuals.empty()) {
                PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<Predicate> filter,
                                       PredicateBuilder::And(residuals));
                PAIMON_ASSIGN_OR_RAISE(rows, scan_scalar_(filter, rows));
                residuals.clear();
            }
            return Status::OK();
        };
        for (const auto& child : children) {
            WindowEvaluation child_result;
            if (auto leaf = std::dynamic_pointer_cast<LeafPredicate>(child)) {
                PAIMON_ASSIGN_OR_RAISE(LeafEvaluation indexed,
                                       EvaluateLeafIndex(leaf, rows, window));
                if (indexed.needs_scan) {
                    residuals.push_back(leaf);
                }
                child_result = std::move(indexed.result);
            } else {
                // Resolve pending filters before entering an OR so it can be skipped entirely.
                PAIMON_RETURN_NOT_OK(scan_residuals());
                if (rows.IsEmpty()) {
                    return result;
                }
                PAIMON_ASSIGN_OR_RAISE(child_result, EvaluateInternal(child, rows, window));
            }
            result.MergeAndNextStart(child_result.next_start);
            rows = std::move(child_result.evaluation.rows);
            scores.merge(child_result.evaluation.scores);
            if (rows.IsEmpty()) {
                return result;
            }
        }
        PAIMON_RETURN_NOT_OK(scan_residuals());
        return result;
    }

    Result<WindowEvaluation> EvaluateOr(const std::vector<std::shared_ptr<Predicate>>& children,
                                        const Bitmap& candidates,
                                        const std::optional<Window>& window) const {
        WindowEvaluation result;
        Bitmap scan_rows;
        std::vector<std::shared_ptr<Predicate>> residuals;
        for (const auto& child : children) {
            // All branches see the original candidates, even after an exact match.
            WindowEvaluation child_result;
            bool needs_scan = false;
            if (auto leaf = std::dynamic_pointer_cast<LeafPredicate>(child)) {
                PAIMON_ASSIGN_OR_RAISE(LeafEvaluation indexed,
                                       EvaluateLeafIndex(leaf, candidates, window));
                needs_scan = indexed.needs_scan;
                child_result = std::move(indexed.result);
            } else {
                PAIMON_ASSIGN_OR_RAISE(child_result, EvaluateInternal(child, candidates, window));
            }
            result.MergeOrNextStart(child_result.next_start);
            if (needs_scan) {
                scan_rows |= child_result.evaluation.rows;
                residuals.push_back(child);
                continue;
            }
            result.evaluation.rows |= child_result.evaluation.rows;
            result.evaluation.scores.merge(child_result.evaluation.scores);
        }
        if (!residuals.empty()) {
            PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<Predicate> filter,
                                   PredicateBuilder::Or(residuals));
            PAIMON_ASSIGN_OR_RAISE(Bitmap matched, scan_scalar_(filter, scan_rows));
            result.evaluation.rows |= matched;
        }
        return result;
    }

    Result<LeafEvaluation> EvaluateLeafIndex(const std::shared_ptr<LeafPredicate>& predicate,
                                             const Bitmap& candidates,
                                             const std::optional<Window>& window) const {
        PAIMON_ASSIGN_OR_RAISE(
            IndexWindowResult<Bitmap> indexed,
            window ? evaluate_index_(predicate, candidates, window->start, window->end)
                   : evaluate_index_(predicate, candidates, std::nullopt, std::nullopt));
        if (window && indexed.next_start && *indexed.next_start < window->end) {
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
        bool needs_scan = !indexed.result->IsExact() && !evaluated.rows.IsEmpty();
        if (needs_scan && full_text) {
            return Status::Invalid("Precise evaluation requires exact full-text index results");
        }
        return LeafEvaluation{{std::move(evaluated), indexed.next_start}, needs_scan};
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
