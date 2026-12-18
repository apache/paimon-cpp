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

#include "paimon/core/global_index/data_evolution_global_index_coverage.h"

#include <map>
#include <optional>
#include <utility>

#include "arrow/type.h"
#include "fmt/format.h"
#include "paimon/common/global_index/multivalue/multi_value_index_file_meta.h"
#include "paimon/common/types/data_field.h"
#include "paimon/common/utils/checked_cast.h"
#include "paimon/predicate/compound_predicate.h"
#include "paimon/predicate/leaf_predicate.h"

namespace paimon {
namespace {

Status CollectFieldTargetsImpl(const TableSchema& table_schema,
                               const std::shared_ptr<Predicate>& predicate,
                               std::set<DataEvolutionGlobalIndexCoverage::FieldTarget>* targets) {
    if (!predicate) {
        return Status::OK();
    }
    if (auto compound = std::dynamic_pointer_cast<CompoundPredicate>(predicate)) {
        for (const auto& child : compound->Children()) {
            PAIMON_RETURN_NOT_OK(CollectFieldTargetsImpl(table_schema, child, targets));
        }
        return Status::OK();
    }
    if (auto leaf = std::dynamic_pointer_cast<LeafPredicate>(predicate)) {
        Result<DataField> field_result = table_schema.GetField(leaf->FieldName());
        if (!field_result.ok()) {
            return Status::OK();
        }
        const DataField& field = field_result.value();
        if (leaf->ChildFieldName().has_value()) {
            if (field.Type()->id() != arrow::Type::LIST) {
                return Status::Invalid(
                    fmt::format("Field '{}' is not an ARRAY column", field.Name()));
            }
            const auto& list_type = checked_cast<const arrow::ListType&>(*field.Type());
            if (list_type.value_type()->id() != arrow::Type::STRUCT) {
                return Status::Invalid(
                    fmt::format("Field '{}' is not an ARRAY<ROW> column", field.Name()));
            }
            const auto& struct_type =
                checked_cast<const arrow::StructType&>(*list_type.value_type());
            std::shared_ptr<arrow::Field> child_arrow_field =
                struct_type.GetFieldByName(leaf->ChildFieldName().value());
            if (child_arrow_field == nullptr) {
                return Status::Invalid(fmt::format("Child field '{}' does not exist in '{}'",
                                                   leaf->ChildFieldName().value(), field.Name()));
            }
            PAIMON_ASSIGN_OR_RAISE(DataField child_field,
                                   DataField::ConvertArrowFieldToDataField(child_arrow_field));
            targets->insert(DataEvolutionGlobalIndexCoverage::FieldTarget{
                field.Id(), std::optional<int32_t>(child_field.Id())});
        } else {
            targets->insert(
                DataEvolutionGlobalIndexCoverage::FieldTarget{field.Id(), std::nullopt});
        }
        return Status::OK();
    }
    return Status::Invalid(fmt::format(
        "cannot cast predicate {} to CompoundPredicate or LeafPredicate", predicate->ToString()));
}

}  // namespace

std::vector<Range> DataEvolutionGlobalIndexCoverage::IndexedRanges(
    const std::vector<std::shared_ptr<IndexFileMeta>>& index_files,
    const std::set<int32_t>& field_ids) {
    std::map<int32_t, std::vector<Range>> coverage_by_field;
    for (const auto& file : index_files) {
        const std::optional<GlobalIndexMeta>& meta = file->GetGlobalIndexMeta();
        if (!meta || (meta->extra_field_ids && !meta->extra_field_ids->empty())) {
            continue;
        }
        coverage_by_field[meta->index_field_id].emplace_back(meta->row_range_start,
                                                             meta->row_range_end);
    }

    std::vector<Range> indexed;
    for (int32_t field_id : field_ids) {
        auto iter = coverage_by_field.find(field_id);
        if (iter == coverage_by_field.end()) {
            return {};
        }
        std::vector<Range> field_ranges = Range::SortAndMergeOverlap(iter->second, true);
        indexed = indexed.empty() ? std::move(field_ranges) : Range::And(indexed, field_ranges);
        if (indexed.empty()) {
            break;
        }
    }
    return indexed;
}

Result<std::vector<Range>> DataEvolutionGlobalIndexCoverage::IndexedRangesForTargets(
    const std::vector<std::shared_ptr<IndexFileMeta>>& index_files,
    const std::set<FieldTarget>& targets) {
    if (targets.empty()) {
        return std::vector<Range>();
    }
    std::vector<Range> indexed;
    bool first = true;
    for (const FieldTarget& target : targets) {
        std::vector<Range> target_ranges;
        for (const auto& file : index_files) {
            const std::optional<GlobalIndexMeta>& meta = file->GetGlobalIndexMeta();
            if (!meta || (meta->extra_field_ids && !meta->extra_field_ids->empty())) {
                continue;
            }
            if (meta->index_field_id != target.field_id) {
                continue;
            }
            if (target.child_field_id.has_value()) {
                if (file->IndexType() != "multivalue") {
                    continue;
                }
                Result<bool> covers = MultiValueIndexFileMeta::ContainsChild(
                    meta->index_meta, target.child_field_id.value());
                if (!covers.ok() || !covers.value()) {
                    continue;
                }
            }
            target_ranges.emplace_back(meta->row_range_start, meta->row_range_end);
        }
        if (target_ranges.empty()) {
            return std::vector<Range>();
        }
        std::vector<Range> merged = Range::SortAndMergeOverlap(target_ranges, true);
        if (first) {
            indexed = std::move(merged);
            first = false;
        } else {
            indexed = Range::And(indexed, merged);
        }
        if (indexed.empty()) {
            break;
        }
    }
    return indexed;
}

Result<std::set<DataEvolutionGlobalIndexCoverage::FieldTarget>>
DataEvolutionGlobalIndexCoverage::CollectFieldTargets(const TableSchema& table_schema,
                                                      const std::shared_ptr<Predicate>& predicate) {
    std::set<FieldTarget> targets;
    PAIMON_RETURN_NOT_OK(CollectFieldTargetsImpl(table_schema, predicate, &targets));
    return targets;
}

Result<std::vector<Range>> DataEvolutionGlobalIndexCoverage::UnindexedRanges(
    GlobalIndexSearchMode mode, std::optional<int64_t> next_row_id,
    const std::vector<Range>& indexed_ranges, const DataRangesSupplier& data_ranges) {
    if (mode == GlobalIndexSearchMode::FAST || !next_row_id || next_row_id.value() <= 0) {
        return std::vector<Range>();
    }
    std::vector<Range> all_data_ranges;
    if (mode == GlobalIndexSearchMode::DETAIL) {
        PAIMON_ASSIGN_OR_RAISE(all_data_ranges, data_ranges());
    } else {
        all_data_ranges.emplace_back(0, next_row_id.value() - 1);
    }
    PAIMON_ASSIGN_OR_RAISE(RowRangeIndex covered, RowRangeIndex::Create(indexed_ranges));
    return ExcludeRanges(Range::SortAndMergeOverlap(all_data_ranges, /*adjacent=*/true), covered);
}

std::vector<Range> DataEvolutionGlobalIndexCoverage::ExcludeRanges(const std::vector<Range>& ranges,
                                                                   const RowRangeIndex& covered) {
    std::vector<Range> uncovered;
    for (const Range& range : ranges) {
        std::vector<Range> remaining =
            range.Exclude(covered.IntersectedRanges(range.from, range.to));
        uncovered.insert(uncovered.end(), remaining.begin(), remaining.end());
    }
    return uncovered;
}

}  // namespace paimon
