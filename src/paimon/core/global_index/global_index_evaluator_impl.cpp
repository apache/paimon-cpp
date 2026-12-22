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
#include "paimon/common/predicate/predicate_normalizer.h"
#include "paimon/global_index/bitmap_global_index_result.h"
#include "paimon/predicate/leaf_predicate.h"
#include "paimon/predicate/predicate_utils.h"

namespace paimon {
namespace {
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
    evaluation.uncertain_rows &= matches;
    evaluation.result = std::make_shared<BitmapGlobalIndexResult>(
        std::move(matches), evaluation.uncertain_rows.IsEmpty());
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
                                             /*track_exactness=*/false));
    if (!evaluation) {
        return std::shared_ptr<GlobalIndexResult>(nullptr);
    }
    return evaluation->result;
}

Result<std::optional<GlobalIndexEvaluatorImpl::Evaluation>>
GlobalIndexEvaluatorImpl::EvaluateWithExactness(const std::shared_ptr<Predicate>& predicate) {
    return EvaluateWithExactness(predicate, std::nullopt, nullptr);
}

Result<std::optional<GlobalIndexEvaluatorImpl::Evaluation>>
GlobalIndexEvaluatorImpl::EvaluateWithExactness(const std::shared_ptr<Predicate>& predicate,
                                                const std::optional<RowRangeIndex>& row_ranges,
                                                const RoaringBitmap64* live_rows) {
    if (!predicate) {
        return std::optional<Evaluation>();
    }
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<Predicate> normalized_predicate,
                           NormalizePredicate(predicate));
    return EvaluatePredicate(normalized_predicate, row_ranges, live_rows,
                             /*track_exactness=*/true);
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
    return PredicateNormalizer::Normalize(predicate, /*prune_redundant_is_not_null=*/true);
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
                                            bool track_exactness) {
    if (predicate == nullptr) {
        return std::optional<Evaluation>();
    }

    if (auto compound_predicate = std::dynamic_pointer_cast<CompoundPredicate>(predicate)) {
        PAIMON_ASSIGN_OR_RAISE(
            std::optional<Evaluation> evaluation,
            EvaluateCompoundPredicate(compound_predicate, row_ranges, live_rows, track_exactness));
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
        if (!track_exactness && !row_ranges && !live_rows) {
            std::shared_ptr<GlobalIndexResult> leaf_result;
            bool any_exact = false;
            for (const auto& index_reader : readers) {
                PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<GlobalIndexResult> sub_result,
                                       visit_leaf(index_reader));
                if (!sub_result) {
                    continue;
                }
                any_exact = any_exact || sub_result->IsExact();
                if (!leaf_result) {
                    leaf_result = std::move(sub_result);
                } else {
                    PAIMON_ASSIGN_OR_RAISE(leaf_result, leaf_result->And(sub_result));
                }
                PAIMON_ASSIGN_OR_RAISE(bool is_empty, leaf_result->IsEmpty());
                if (is_empty) {
                    if (!leaf_result->IsExact()) {
                        leaf_result = std::make_shared<BitmapGlobalIndexResult>(RoaringBitmap64(),
                                                                                /*is_exact=*/true);
                    }
                    break;
                }
            }
            if (!leaf_result) {
                return std::optional<Evaluation>();
            }
            if (any_exact && !leaf_result->IsExact()) {
                PAIMON_ASSIGN_OR_RAISE(RoaringBitmap64 rows,
                                       GlobalIndexUtils::ToBitmap(leaf_result));
                leaf_result =
                    std::make_shared<BitmapGlobalIndexResult>(std::move(rows), /*is_exact=*/true);
            }
            return std::optional<Evaluation>(Evaluation{std::move(leaf_result), RoaringBitmap64()});
        }
        if (!row_ranges && !live_rows && readers.size() == 1 &&
            !std::dynamic_pointer_cast<UnionGlobalIndexReader>(readers[0])) {
            PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<GlobalIndexResult> sub_result,
                                   visit_leaf(readers[0]));
            if (!sub_result) {
                return std::optional<Evaluation>();
            }
            RoaringBitmap64 uncertain_rows;
            if (!sub_result->IsExact()) {
                PAIMON_ASSIGN_OR_RAISE(uncertain_rows, GlobalIndexUtils::ToBitmap(sub_result));
                if (uncertain_rows.IsEmpty()) {
                    sub_result = std::make_shared<BitmapGlobalIndexResult>(RoaringBitmap64(),
                                                                           /*is_exact=*/true);
                }
            }
            return std::optional<Evaluation>(
                Evaluation{std::move(sub_result), std::move(uncertain_rows)});
        }

        // Evaluate each reader after restricting to eligible rows so inexact sub-readers that only
        // match deleted or out-of-range rows do not force refinement.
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
        std::optional<RoaringBitmap64> leaf_matches;
        RoaringBitmap64 leaf_uncertain;
        for (const auto& index_reader : readers) {
            std::vector<std::shared_ptr<GlobalIndexResult>> evaluated_results;
            if (auto union_reader =
                    std::dynamic_pointer_cast<UnionGlobalIndexReader>(index_reader)) {
                PAIMON_ASSIGN_OR_RAISE(
                    std::optional<std::vector<std::shared_ptr<GlobalIndexResult>>> evaluated,
                    union_reader->EvaluateReaders(visit_leaf));
                if (!evaluated) {
                    continue;
                }
                evaluated_results = std::move(*evaluated);
            } else {
                PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<GlobalIndexResult> sub_result,
                                       visit_leaf(index_reader));
                if (!sub_result) {
                    continue;
                }
                evaluated_results.push_back(std::move(sub_result));
            }
            RoaringBitmap64 reader_matches;
            RoaringBitmap64 reader_certain;
            for (const auto& sub : evaluated_results) {
                PAIMON_ASSIGN_OR_RAISE(RoaringBitmap64 sub_bitmap, restrict_bitmap(sub));
                if (!sub_bitmap.IsEmpty()) {
                    reader_matches |= sub_bitmap;
                    if (sub->IsExact()) {
                        reader_certain |= sub_bitmap;
                    }
                }
            }
            RoaringBitmap64 reader_uncertain = reader_matches;
            reader_uncertain -= reader_certain;
            if (!leaf_matches) {
                leaf_matches = std::move(reader_matches);
                leaf_uncertain = std::move(reader_uncertain);
            } else {
                *leaf_matches &= reader_matches;
                // A row proved by either reader for the same leaf predicate is certain.
                leaf_uncertain &= reader_uncertain;
            }
            if (leaf_matches->IsEmpty()) {
                leaf_uncertain = RoaringBitmap64();
                break;
            }
        }
        if (!leaf_matches) {
            return std::optional<Evaluation>();
        }
        const bool is_exact = leaf_uncertain.IsEmpty();
        return std::optional<Evaluation>(Evaluation{
            std::make_shared<BitmapGlobalIndexResult>(std::move(*leaf_matches), is_exact),
            std::move(leaf_uncertain)});
    }
    return Status::Invalid(fmt::format(
        "cannot cast predicate {} to CompoundPredicate or LeafPredicate", predicate->ToString()));
}

Result<std::optional<GlobalIndexEvaluatorImpl::Evaluation>>
GlobalIndexEvaluatorImpl::EvaluateCompoundPredicate(
    const std::shared_ptr<CompoundPredicate>& compound_predicate,
    const std::optional<RowRangeIndex>& row_ranges, const RoaringBitmap64* live_rows,
    bool track_exactness) {
    std::shared_ptr<GlobalIndexResult> compound_result;
    RoaringBitmap64 uncertain_rows;
    if (compound_predicate->GetFunction().GetType() == Function::Type::OR) {
        std::vector<Evaluation> child_evaluations;
        bool any_child_uncertain = false;
        for (const auto& child : compound_predicate->Children()) {
            PAIMON_ASSIGN_OR_RAISE(
                std::optional<Evaluation> sub_evaluation,
                EvaluatePredicate(child, row_ranges, live_rows, track_exactness));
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
            if (track_exactness) {
                if (!sub_evaluation->uncertain_rows.IsEmpty()) {
                    any_child_uncertain = true;
                }
                child_evaluations.push_back(std::move(*sub_evaluation));
            }
        }
        if (track_exactness && any_child_uncertain) {
            RoaringBitmap64 union_rows;
            RoaringBitmap64 certain_rows;
            for (const Evaluation& child_eval : child_evaluations) {
                PAIMON_ASSIGN_OR_RAISE(RoaringBitmap64 child_rows,
                                       GlobalIndexUtils::ToBitmap(child_eval.result));
                union_rows |= child_rows;
                if (!child_eval.uncertain_rows.IsEmpty()) {
                    child_rows -= child_eval.uncertain_rows;
                }
                certain_rows |= child_rows;
            }
            uncertain_rows = std::move(union_rows);
            uncertain_rows -= certain_rows;
        }
    } else if (compound_predicate->GetFunction().GetType() == Function::Type::AND) {
        bool has_declined_child = false;
        RoaringBitmap64 child_uncertain_union;
        for (const auto& child : compound_predicate->Children()) {
            PAIMON_ASSIGN_OR_RAISE(
                std::optional<Evaluation> sub_evaluation,
                EvaluatePredicate(child, row_ranges, live_rows, track_exactness));
            if (sub_evaluation) {
                if (!compound_result) {
                    compound_result = sub_evaluation->result;
                } else {
                    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<GlobalIndexResult> and_result,
                                           compound_result->And(sub_evaluation->result));
                    compound_result = and_result;
                }
                if (track_exactness) {
                    child_uncertain_union |= sub_evaluation->uncertain_rows;
                }
            } else {
                has_declined_child = true;
            }

            if (compound_result) {
                PAIMON_ASSIGN_OR_RAISE(bool is_empty, compound_result->IsEmpty());
                if (is_empty) {
                    // An empty intersection decides this branch regardless of other conjuncts.
                    has_declined_child = false;
                    child_uncertain_union = RoaringBitmap64();
                    if (!compound_result->IsExact()) {
                        compound_result = std::make_shared<BitmapGlobalIndexResult>(
                            RoaringBitmap64(), /*is_exact=*/true);
                    }
                    break;
                }
            }
        }
        if (compound_result && (has_declined_child || !child_uncertain_union.IsEmpty())) {
            if (track_exactness) {
                PAIMON_ASSIGN_OR_RAISE(RoaringBitmap64 surviving_rows,
                                       GlobalIndexUtils::ToBitmap(compound_result));
                if (has_declined_child) {
                    uncertain_rows = std::move(surviving_rows);
                } else {
                    uncertain_rows = std::move(child_uncertain_union);
                    uncertain_rows &= surviving_rows;
                }
            } else if (has_declined_child && compound_result->IsExact()) {
                PAIMON_ASSIGN_OR_RAISE(RoaringBitmap64 surviving_rows,
                                       GlobalIndexUtils::ToBitmap(compound_result));
                compound_result = std::make_shared<BitmapGlobalIndexResult>(
                    std::move(surviving_rows), /*is_exact=*/false);
            }
        }
    } else {
        return Status::Invalid("CompoundPredicate only support And/Or function");
    }
    if (!compound_result) {
        return std::optional<Evaluation>();
    }
    if (track_exactness && compound_result->IsExact() != uncertain_rows.IsEmpty()) {
        PAIMON_ASSIGN_OR_RAISE(RoaringBitmap64 rows, GlobalIndexUtils::ToBitmap(compound_result));
        compound_result =
            std::make_shared<BitmapGlobalIndexResult>(std::move(rows), uncertain_rows.IsEmpty());
    }
    return std::optional<Evaluation>(
        Evaluation{std::move(compound_result), std::move(uncertain_rows)});
}

}  // namespace paimon
