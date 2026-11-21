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

#include <set>
#include <utility>

#include "fmt/format.h"
#include "paimon/common/global_index/global_index_utils.h"
#include "paimon/common/global_index/union_global_index_reader.h"
#include "paimon/global_index/bitmap_global_index_result.h"
#include "paimon/predicate/leaf_predicate.h"
#include "paimon/predicate/predicate_builder.h"
#include "paimon/predicate/predicate_utils.h"

namespace paimon {
namespace {
void FlattenChildren(const std::shared_ptr<CompoundPredicate>& compound_predicate,
                     std::vector<std::shared_ptr<Predicate>>* flattened) {
    for (const std::shared_ptr<Predicate>& child : compound_predicate->Children()) {
        auto compound_child = std::dynamic_pointer_cast<CompoundPredicate>(child);
        if (compound_child != nullptr && compound_child->GetFunction().GetType() ==
                                             compound_predicate->GetFunction().GetType()) {
            FlattenChildren(compound_child, flattened);
        } else {
            flattened->push_back(child);
        }
    }
}

/// A predicate is null-rejecting when it cannot match a row whose tested field is null.
/// Under SQL three-valued logic every comparison and match predicate rejects null; only
/// IS NULL accepts it, and IS NOT NULL is the predicate being pruned.
bool IsNullRejecting(const std::shared_ptr<Predicate>& predicate) {
    auto leaf_predicate = std::dynamic_pointer_cast<LeafPredicate>(predicate);
    if (leaf_predicate == nullptr) {
        return false;
    }
    switch (leaf_predicate->GetFunction().GetType()) {
        case Function::Type::EQUAL:
        case Function::Type::NOT_EQUAL:
        case Function::Type::GREATER_THAN:
        case Function::Type::GREATER_OR_EQUAL:
        case Function::Type::LESS_THAN:
        case Function::Type::LESS_OR_EQUAL:
        case Function::Type::IN:
        case Function::Type::NOT_IN:
        case Function::Type::STARTS_WITH:
        case Function::Type::ENDS_WITH:
        case Function::Type::CONTAINS:
        case Function::Type::LIKE:
            return true;
        default:
            return false;
    }
}

bool IsIsNotNull(const std::shared_ptr<Predicate>& predicate) {
    auto leaf_predicate = std::dynamic_pointer_cast<LeafPredicate>(predicate);
    return leaf_predicate != nullptr &&
           leaf_predicate->GetFunction().GetType() == Function::Type::IS_NOT_NULL;
}

Result<GlobalIndexEvaluatorImpl::Evaluation> RestrictToEligibleRows(
    GlobalIndexEvaluatorImpl::Evaluation evaluation, const std::optional<RowRangeIndex>& row_ranges,
    const RoaringBitmap64* live_rows) {
    if (!row_ranges && !live_rows) {
        return evaluation;
    }
    PAIMON_ASSIGN_OR_RAISE(RoaringBitmap64 matches, GlobalIndexUtils::ToBitmap(evaluation.result));
    if (row_ranges) {
        matches = GlobalIndexUtils::RowIdsWithin(matches, row_ranges->Ranges());
    }
    if (live_rows) {
        matches &= *live_rows;
    }
    const bool is_empty = matches.IsEmpty();
    if (is_empty) {
        evaluation.all_predicates_evaluated = true;
        evaluation.evaluated_predicates.clear();
        evaluation.uncertain_rows = RoaringBitmap64();
    } else if (!evaluation.uncertain_rows.IsEmpty()) {
        evaluation.uncertain_rows &= matches;
        if (evaluation.uncertain_rows.IsEmpty()) {
            evaluation.all_predicates_evaluated = true;
        }
    }
    evaluation.result = std::make_shared<BitmapGlobalIndexResult>(std::move(matches));
    return evaluation;
}
}  // namespace

Result<std::shared_ptr<GlobalIndexResult>> GlobalIndexEvaluatorImpl::Evaluate(
    const std::shared_ptr<Predicate>& predicate) {
    if (!predicate) {
        return std::shared_ptr<GlobalIndexResult>(nullptr);
    }
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<Predicate> normalized_predicate,
                           NormalizePredicate(predicate));
    PAIMON_ASSIGN_OR_RAISE(std::optional<Evaluation> evaluation,
                           EvaluatePredicate(normalized_predicate, std::nullopt, nullptr,
                                             /*track_evaluated_predicates=*/false));
    if (!evaluation) {
        return std::shared_ptr<GlobalIndexResult>(nullptr);
    }
    return evaluation->result;
}

Result<std::optional<GlobalIndexEvaluatorImpl::Evaluation>>
GlobalIndexEvaluatorImpl::EvaluateWithContributingFields(
    const std::shared_ptr<Predicate>& predicate) {
    return EvaluateWithContributingFields(predicate, std::nullopt, nullptr);
}

Result<std::optional<GlobalIndexEvaluatorImpl::Evaluation>>
GlobalIndexEvaluatorImpl::EvaluateWithContributingFields(
    const std::shared_ptr<Predicate>& predicate, const std::optional<RowRangeIndex>& row_ranges,
    const RoaringBitmap64* live_rows) {
    if (!predicate) {
        return std::optional<Evaluation>();
    }
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<Predicate> normalized_predicate,
                           NormalizePredicate(predicate));
    return EvaluatePredicate(normalized_predicate, row_ranges, live_rows,
                             /*track_evaluated_predicates=*/true);
}

Result<std::set<int32_t>> GlobalIndexEvaluatorImpl::CollectFieldIds(
    const TableSchema& table_schema, const std::shared_ptr<Predicate>& predicate) {
    std::set<int32_t> field_ids;
    if (!predicate) {
        return field_ids;
    }
    std::set<std::string> field_names;
    PAIMON_RETURN_NOT_OK(PredicateUtils::GetAllNames(predicate, &field_names));
    for (const DataField& field : table_schema.Fields()) {
        if (field_names.count(field.Name()) > 0) {
            field_ids.insert(field.Id());
        }
    }
    return field_ids;
}

Result<std::shared_ptr<Predicate>> GlobalIndexEvaluatorImpl::NormalizePredicate(
    const std::shared_ptr<Predicate>& predicate) {
    auto compound_predicate = std::dynamic_pointer_cast<CompoundPredicate>(predicate);
    if (compound_predicate == nullptr) {
        return predicate;
    }
    std::vector<std::shared_ptr<Predicate>> children;
    FlattenChildren(compound_predicate, &children);

    bool is_and = compound_predicate->GetFunction().GetType() == Function::Type::AND;
    if (is_and) {
        std::set<std::string> constrained_fields;
        for (const std::shared_ptr<Predicate>& child : children) {
            auto leaf = std::dynamic_pointer_cast<LeafPredicate>(child);
            if (leaf != nullptr && IsNullRejecting(child)) {
                constrained_fields.insert(leaf->FieldName());
            }
        }
        if (!constrained_fields.empty()) {
            std::vector<std::shared_ptr<Predicate>> pruned;
            pruned.reserve(children.size());
            for (const std::shared_ptr<Predicate>& child : children) {
                auto leaf = std::dynamic_pointer_cast<LeafPredicate>(child);
                if (leaf != nullptr && IsIsNotNull(child) &&
                    constrained_fields.count(leaf->FieldName()) > 0) {
                    continue;
                }
                pruned.push_back(child);
            }
            children = std::move(pruned);
        }
    }

    std::vector<std::shared_ptr<Predicate>> normalized_children;
    normalized_children.reserve(children.size());
    for (const std::shared_ptr<Predicate>& child : children) {
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<Predicate> normalized_child,
                               NormalizePredicate(child));
        normalized_children.push_back(std::move(normalized_child));
    }
    if (normalized_children.size() == 1) {
        return normalized_children[0];
    }
    if (is_and) {
        return PredicateBuilder::And(normalized_children);
    }
    return PredicateBuilder::Or(normalized_children);
}

Result<std::vector<std::shared_ptr<GlobalIndexReader>>> GlobalIndexEvaluatorImpl::GetIndexReaders(
    int32_t field_id) {
    // get or create global index readers for current field
    std::vector<std::shared_ptr<GlobalIndexReader>> readers;
    auto iter = index_readers_cache_.find(field_id);
    if (iter != index_readers_cache_.end()) {
        readers = iter->second;
    } else {
        PAIMON_ASSIGN_OR_RAISE(readers, create_index_readers_(field_id));
        index_readers_cache_.insert({field_id, readers});
    }
    return readers;
}

Result<std::optional<GlobalIndexEvaluatorImpl::Evaluation>>
GlobalIndexEvaluatorImpl::EvaluatePredicate(const std::shared_ptr<Predicate>& predicate,
                                            const std::optional<RowRangeIndex>& row_ranges,
                                            const RoaringBitmap64* live_rows,
                                            bool track_evaluated_predicates) {
    if (predicate == nullptr) {
        return std::optional<Evaluation>();
    }

    if (auto compound_predicate = std::dynamic_pointer_cast<CompoundPredicate>(predicate)) {
        PAIMON_ASSIGN_OR_RAISE(std::optional<Evaluation> evaluation,
                               EvaluateCompoundPredicate(compound_predicate, row_ranges, live_rows,
                                                         track_evaluated_predicates));
        if (!evaluation) {
            return evaluation;
        }
        PAIMON_ASSIGN_OR_RAISE(
            Evaluation restricted,
            RestrictToEligibleRows(std::move(*evaluation), row_ranges, live_rows));
        return std::optional<Evaluation>(std::move(restricted));
    } else if (auto leaf_predicate = std::dynamic_pointer_cast<LeafPredicate>(predicate)) {
        PAIMON_ASSIGN_OR_RAISE(DataField field,
                               table_schema_->GetField(leaf_predicate->FieldName()));
        PAIMON_ASSIGN_OR_RAISE(std::vector<std::shared_ptr<GlobalIndexReader>> readers,
                               GetIndexReaders(field.Id()));
        if (readers.empty()) {
            // No usable index for this field within the requested range. Treat as "no
            // pushdown available" so the upstream falls back to a full scan instead of
            // wrongly producing an empty result.
            return std::optional<Evaluation>();
        }
        auto visit_leaf = [&leaf_predicate](const std::shared_ptr<GlobalIndexReader>& reader) {
            return PredicateUtils::VisitPredicate<std::shared_ptr<GlobalIndexResult>>(
                leaf_predicate, reader);
        };
        if (!track_evaluated_predicates && !row_ranges && !live_rows) {
            std::shared_ptr<GlobalIndexResult> leaf_result;
            for (const auto& index_reader : readers) {
                PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<GlobalIndexResult> sub_result,
                                       visit_leaf(index_reader));
                if (!sub_result) {
                    continue;
                }
                if (!leaf_result) {
                    leaf_result = std::move(sub_result);
                } else {
                    PAIMON_ASSIGN_OR_RAISE(leaf_result, leaf_result->And(sub_result));
                }
                PAIMON_ASSIGN_OR_RAISE(bool is_empty, leaf_result->IsEmpty());
                if (is_empty) {
                    break;
                }
            }
            if (!leaf_result) {
                return std::optional<Evaluation>();
            }
            return std::optional<Evaluation>(
                Evaluation{std::move(leaf_result), {field.Id()}, {}, true, {}, RoaringBitmap64()});
        }
        if (!row_ranges && !live_rows && readers.size() == 1 &&
            !std::dynamic_pointer_cast<UnionGlobalIndexReader>(readers[0])) {
            PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<GlobalIndexResult> sub_result,
                                   visit_leaf(readers[0]));
            if (!sub_result) {
                return std::optional<Evaluation>();
            }
            PAIMON_ASSIGN_OR_RAISE(bool is_empty, sub_result->IsEmpty());
            std::vector<Evaluation::EvaluatedPredicate> evaluated_predicates;
            if (!is_empty) {
                std::string index_type = readers[0]->GetIndexType();
                PAIMON_ASSIGN_OR_RAISE(RoaringBitmap64 leaf_bitmap,
                                       GlobalIndexUtils::ToBitmap(sub_result));
                evaluated_predicates.push_back(Evaluation::EvaluatedPredicate{
                    leaf_predicate, {index_type}, {{index_type, std::move(leaf_bitmap)}}});
            }
            return std::optional<Evaluation>(Evaluation{std::move(sub_result),
                                                        {field.Id()},
                                                        {},
                                                        true,
                                                        std::move(evaluated_predicates),
                                                        RoaringBitmap64()});
        }

        // Evaluate each reader per contributing leaf index type after restricting to eligible
        // rows so sub-readers that only match deleted or out-of-range rows do not force
        // refinement.
        auto restrict_bitmap =
            [&row_ranges, live_rows](
                const std::shared_ptr<GlobalIndexResult>& result) -> Result<RoaringBitmap64> {
            PAIMON_ASSIGN_OR_RAISE(RoaringBitmap64 bitmap, GlobalIndexUtils::ToBitmap(result));
            if (row_ranges) {
                bitmap = GlobalIndexUtils::RowIdsWithin(bitmap, row_ranges->Ranges());
            }
            if (live_rows) {
                bitmap &= *live_rows;
            }
            return bitmap;
        };
        struct RestrictedSubResult {
            RoaringBitmap64 bitmap;
            std::set<std::string> index_types;
        };
        std::optional<RoaringBitmap64> leaf_matches;
        std::vector<RestrictedSubResult> matches_by_index_type;
        for (const auto& index_reader : readers) {
            std::vector<UnionGlobalIndexReader::EvaluatedReader> evaluated_readers;
            if (auto union_reader =
                    std::dynamic_pointer_cast<UnionGlobalIndexReader>(index_reader)) {
                PAIMON_ASSIGN_OR_RAISE(
                    std::optional<std::vector<UnionGlobalIndexReader::EvaluatedReader>> evaluated,
                    union_reader->EvaluateReaders(visit_leaf));
                if (!evaluated) {
                    continue;
                }
                evaluated_readers = std::move(*evaluated);
            } else {
                PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<GlobalIndexResult> sub_result,
                                       visit_leaf(index_reader));
                if (!sub_result) {
                    continue;
                }
                evaluated_readers.push_back(UnionGlobalIndexReader::EvaluatedReader{
                    std::move(sub_result), {index_reader->GetIndexType()}});
            }
            RoaringBitmap64 reader_bitmap;
            for (const auto& sub : evaluated_readers) {
                PAIMON_ASSIGN_OR_RAISE(RoaringBitmap64 sub_bitmap, restrict_bitmap(sub.result));
                if (!sub_bitmap.IsEmpty()) {
                    reader_bitmap |= sub_bitmap;
                    matches_by_index_type.push_back(
                        RestrictedSubResult{std::move(sub_bitmap), sub.index_types});
                }
            }
            if (!leaf_matches) {
                leaf_matches = std::move(reader_bitmap);
            } else {
                *leaf_matches &= reader_bitmap;
            }
            if (leaf_matches->IsEmpty()) {
                break;
            }
        }
        if (!leaf_matches) {
            return std::optional<Evaluation>();
        }
        std::vector<Evaluation::EvaluatedPredicate> evaluated_predicates;
        if (!leaf_matches->IsEmpty()) {
            std::set<std::string> index_types;
            std::map<std::string, RoaringBitmap64> rows_by_index_type;
            for (const auto& sub : matches_by_index_type) {
                RoaringBitmap64 surviving = sub.bitmap;
                surviving &= *leaf_matches;
                if (!surviving.IsEmpty()) {
                    for (const std::string& type : sub.index_types) {
                        index_types.insert(type);
                        rows_by_index_type[type] |= surviving;
                    }
                }
            }
            evaluated_predicates.push_back(Evaluation::EvaluatedPredicate{
                leaf_predicate, std::move(index_types), std::move(rows_by_index_type)});
        }
        return std::optional<Evaluation>(
            Evaluation{std::make_shared<BitmapGlobalIndexResult>(std::move(*leaf_matches)),
                       {field.Id()},
                       {},
                       true,
                       std::move(evaluated_predicates),
                       RoaringBitmap64()});
    }
    return Status::Invalid(fmt::format(
        "cannot cast predicate {} to CompoundPredicate or LeafPredicate", predicate->ToString()));
}

Result<std::optional<GlobalIndexEvaluatorImpl::Evaluation>>
GlobalIndexEvaluatorImpl::EvaluateCompoundPredicate(
    const std::shared_ptr<CompoundPredicate>& compound_predicate,
    const std::optional<RowRangeIndex>& row_ranges, const RoaringBitmap64* live_rows,
    bool track_evaluated_predicates) {
    std::shared_ptr<GlobalIndexResult> compound_result;
    std::set<int32_t> contributing_field_ids;
    std::set<int32_t> declined_field_ids;
    bool all_predicates_evaluated = true;
    std::vector<Evaluation::EvaluatedPredicate> evaluated_predicates;
    RoaringBitmap64 uncertain_rows;
    auto merge_fields = [&](const Evaluation& evaluation) {
        contributing_field_ids.insert(evaluation.contributing_field_ids.begin(),
                                      evaluation.contributing_field_ids.end());
        declined_field_ids.insert(evaluation.declined_field_ids.begin(),
                                  evaluation.declined_field_ids.end());
    };
    if (compound_predicate->GetFunction().GetType() == Function::Type::OR) {
        std::vector<Evaluation> child_evaluations;
        bool any_child_uncertain = false;
        for (const auto& child : compound_predicate->Children()) {
            PAIMON_ASSIGN_OR_RAISE(
                std::optional<Evaluation> sub_evaluation,
                EvaluatePredicate(child, row_ranges, live_rows, track_evaluated_predicates));
            if (!sub_evaluation) {
                return std::optional<Evaluation>();
            }
            if (!compound_result) {
                compound_result = sub_evaluation->result;
            } else {
                PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<GlobalIndexResult> or_result,
                                       compound_result->Or(sub_evaluation->result));
                compound_result = or_result;
            }
            merge_fields(*sub_evaluation);
            if (track_evaluated_predicates) {
                PAIMON_ASSIGN_OR_RAISE(bool child_empty, sub_evaluation->result->IsEmpty());
                if (!child_empty) {
                    evaluated_predicates.insert(evaluated_predicates.end(),
                                                sub_evaluation->evaluated_predicates.begin(),
                                                sub_evaluation->evaluated_predicates.end());
                }
                if (!sub_evaluation->all_predicates_evaluated) {
                    any_child_uncertain = true;
                }
                child_evaluations.push_back(std::move(*sub_evaluation));
            } else {
                all_predicates_evaluated &= sub_evaluation->all_predicates_evaluated;
            }
        }
        if (track_evaluated_predicates && any_child_uncertain) {
            RoaringBitmap64 union_rows;
            RoaringBitmap64 certain_rows;
            for (const Evaluation& child_eval : child_evaluations) {
                PAIMON_ASSIGN_OR_RAISE(RoaringBitmap64 child_rows,
                                       GlobalIndexUtils::ToBitmap(child_eval.result));
                union_rows |= child_rows;
                if (child_eval.all_predicates_evaluated) {
                    certain_rows |= child_rows;
                } else {
                    child_rows -= child_eval.uncertain_rows;
                    certain_rows |= child_rows;
                }
            }
            uncertain_rows = std::move(union_rows);
            uncertain_rows -= certain_rows;
            all_predicates_evaluated = uncertain_rows.IsEmpty();
        }
    } else if (compound_predicate->GetFunction().GetType() == Function::Type::AND) {
        bool has_declined_child = false;
        RoaringBitmap64 child_uncertain_union;
        for (const auto& child : compound_predicate->Children()) {
            PAIMON_ASSIGN_OR_RAISE(
                std::optional<Evaluation> sub_evaluation,
                EvaluatePredicate(child, row_ranges, live_rows, track_evaluated_predicates));
            if (sub_evaluation) {
                if (!compound_result) {
                    compound_result = sub_evaluation->result;
                } else {
                    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<GlobalIndexResult> and_result,
                                           compound_result->And(sub_evaluation->result));
                    compound_result = and_result;
                }
                merge_fields(*sub_evaluation);
                if (track_evaluated_predicates) {
                    evaluated_predicates.insert(evaluated_predicates.end(),
                                                sub_evaluation->evaluated_predicates.begin(),
                                                sub_evaluation->evaluated_predicates.end());
                    if (!sub_evaluation->all_predicates_evaluated) {
                        child_uncertain_union |= sub_evaluation->uncertain_rows;
                    }
                }
                all_predicates_evaluated &= sub_evaluation->all_predicates_evaluated;
            } else {
                has_declined_child = true;
                all_predicates_evaluated = false;
                PAIMON_ASSIGN_OR_RAISE(std::set<int32_t> child_field_ids,
                                       CollectFieldIds(*table_schema_, child));
                declined_field_ids.insert(child_field_ids.begin(), child_field_ids.end());
            }

            if (compound_result) {
                PAIMON_ASSIGN_OR_RAISE(bool is_empty, compound_result->IsEmpty());
                if (is_empty) {
                    // An empty intersection decides this branch regardless of other conjuncts.
                    all_predicates_evaluated = true;
                    evaluated_predicates.clear();
                    has_declined_child = false;
                    child_uncertain_union = RoaringBitmap64();
                    break;
                }
            }
        }
        if (track_evaluated_predicates && compound_result &&
            (has_declined_child || !child_uncertain_union.IsEmpty() ||
             !evaluated_predicates.empty())) {
            PAIMON_ASSIGN_OR_RAISE(RoaringBitmap64 surviving_rows,
                                   GlobalIndexUtils::ToBitmap(compound_result));
            if (has_declined_child) {
                uncertain_rows = surviving_rows;
                all_predicates_evaluated = surviving_rows.IsEmpty();
            } else if (!child_uncertain_union.IsEmpty()) {
                uncertain_rows = std::move(child_uncertain_union);
                uncertain_rows &= surviving_rows;
                all_predicates_evaluated = uncertain_rows.IsEmpty();
            }
            for (auto iter = evaluated_predicates.begin(); iter != evaluated_predicates.end();) {
                if (iter->rows_by_index_type.empty()) {
                    ++iter;
                    continue;
                }
                std::set<std::string> narrowed_types;
                for (auto type_iter = iter->rows_by_index_type.begin();
                     type_iter != iter->rows_by_index_type.end();) {
                    type_iter->second &= surviving_rows;
                    if (type_iter->second.IsEmpty()) {
                        type_iter = iter->rows_by_index_type.erase(type_iter);
                    } else {
                        narrowed_types.insert(type_iter->first);
                        ++type_iter;
                    }
                }
                iter->index_types = std::move(narrowed_types);
                if (iter->index_types.empty()) {
                    iter = evaluated_predicates.erase(iter);
                } else {
                    ++iter;
                }
            }
        }
    } else {
        return Status::Invalid("CompoundPredicate only support And/Or function");
    }
    if (!compound_result) {
        return std::optional<Evaluation>();
    }
    for (int32_t declined_field_id : declined_field_ids) {
        contributing_field_ids.erase(declined_field_id);
    }
    return std::optional<Evaluation>(
        Evaluation{std::move(compound_result), std::move(contributing_field_ids),
                   std::move(declined_field_ids), all_predicates_evaluated,
                   std::move(evaluated_predicates), std::move(uncertain_rows)});
}

}  // namespace paimon
