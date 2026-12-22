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

#include "paimon/core/table/source/topk_batch_reader.h"

#include <algorithm>
#include <cstdint>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "arrow/api.h"
#include "arrow/array/concatenate.h"
#include "arrow/c/bridge.h"
#include "arrow/compute/api.h"
#include "paimon/common/table/special_fields.h"
#include "paimon/common/utils/arrow/arrow_utils.h"
#include "paimon/common/utils/arrow/mem_utils.h"
#include "paimon/common/utils/arrow/status_utils.h"
#include "paimon/common/utils/checked_cast.h"
#include "paimon/common/utils/fields_comparator.h"
#include "paimon/core/operation/internal_read_context.h"
#include "paimon/core/utils/nested_projection_utils.h"
#include "paimon/predicate/full_text_search.h"
#include "paimon/predicate/vector_search.h"

namespace paimon {

namespace {

Result<std::shared_ptr<arrow::Array>> TakeRows(const arrow::Array& values,
                                               arrow::Int64Builder* indices,
                                               arrow::MemoryPool* pool) {
    PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(std::shared_ptr<arrow::Array> rows, indices->Finish());
    arrow::compute::ExecContext context(pool);
    PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(
        std::shared_ptr<arrow::Array> result,
        arrow::compute::Take(values, *rows, arrow::compute::TakeOptions::BoundsCheck(), &context));
    return result;
}

}  // namespace

std::unique_ptr<BatchReader> TopKBatchReader::ApplyTopkReaderIfNeeded(
    std::unique_ptr<BatchReader> reader, const InternalReadContext& context) {
    if (!context.HasVectorOrFullTextSearch()) {
        return reader;
    }
    const auto& vector_search = context.GetVectorSearch();
    const auto& full_text_search = context.GetFullTextSearch();
    std::string score_name = SpecialFields::IndexScoreFieldName(
        vector_search ? vector_search->field_name : full_text_search->field_name);
    int32_t limit = vector_search ? vector_search->limit : full_text_search->limit;
    ScoreOrder score_order =
        vector_search && *vector_search->distance_type != VectorSearch::DistanceType::INNER_PRODUCT
            ? ScoreOrder::ASCENDING
            : ScoreOrder::DESCENDING;
    return std::make_unique<TopKBatchReader>(std::move(reader), score_name, score_order, limit,
                                             context.GetCoreOptions().GetReadBatchSize(),
                                             context.GetReadSchema(), context.GetArrowMemoryPool());
}

TopKBatchReader::TopKBatchReader(std::unique_ptr<BatchReader> reader,
                                 const std::string& score_field_name, ScoreOrder score_order,
                                 int32_t limit, int32_t batch_size,
                                 const std::shared_ptr<arrow::Schema>& read_schema,
                                 const std::shared_ptr<arrow::MemoryPool>& pool)
    : pool_(pool),
      reader_(std::move(reader)),
      score_name_(score_field_name),
      score_order_(score_order),
      limit_(limit),
      batch_size_(batch_size),
      read_type_(arrow::struct_(read_schema->fields())) {}

Result<BatchReader::ReadBatch> TopKBatchReader::NextBatch() {
    if (!initialized_) {
        initialized_ = true;
        PAIMON_RETURN_NOT_OK(ReadTopK());
    }
    if (!output_ || position_ == output_->length()) {
        return MakeEofBatch();
    }
    return ReadOutput();
}

std::shared_ptr<Metrics> TopKBatchReader::GetReaderMetrics() const {
    return reader_->GetReaderMetrics();
}

void TopKBatchReader::Close() {
    reader_->Close();
    output_.reset();
}

// All entries refer to the same batch. Keep their heap positions and assign local
// row numbers in the selected array.
Status TopKBatchReader::CompactBatch(const std::vector<Candidate*>& group) const {
    const auto& values = group.front()->values;
    if (static_cast<int64_t>(group.size()) == values->length()) {
        return Status::OK();
    }
    arrow::Int64Builder indices(pool_.get());
    PAIMON_RETURN_NOT_OK_FROM_ARROW(indices.Reserve(group.size()));
    for (const auto* candidate : group) {
        indices.UnsafeAppend(candidate->row);
    }
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::Array> selected,
                           TakeRows(*values, &indices, pool_.get()));
    for (size_t i = 0; i < group.size(); ++i) {
        group[i]->values = selected;
        group[i]->row = static_cast<int64_t>(i);
    }
    return Status::OK();
}

Status TopKBatchReader::CompactCandidates(std::vector<Candidate>* candidates) const {
    // Keep rows local to each source batch until BuildOutput combines them in rank order.
    std::unordered_map<const arrow::Array*, std::vector<Candidate*>> groups;
    for (auto& candidate : *candidates) {
        groups[candidate.values.get()].push_back(&candidate);
    }

    for (const auto& [_, group] : groups) {
        PAIMON_RETURN_NOT_OK(CompactBatch(group));
    }
    return Status::OK();
}

Status TopKBatchReader::BuildOutput(std::vector<Candidate> candidates) {
    // Ranked rows may interleave batches. Translate local rows to indices in the
    // concatenation without changing the order of the sorted candidates.
    arrow::ArrayVector batches;
    arrow::Int64Builder indices(pool_.get());
    PAIMON_RETURN_NOT_OK_FROM_ARROW(indices.Reserve(candidates.size()));
    std::unordered_map<const arrow::Array*, int64_t> offsets;
    int64_t offset = 0;
    for (const auto& candidate : candidates) {
        auto [it, inserted] = offsets.try_emplace(candidate.values.get(), offset);
        if (inserted) {
            batches.push_back(candidate.values);
            offset += candidate.values->length();
        }
        indices.UnsafeAppend(it->second + candidate.row);
    }
    // Release the heap before concatenation and the source batches before the final Take.
    std::vector<Candidate>().swap(candidates);
    std::shared_ptr<arrow::Array> values;
    if (batches.size() == 1) {
        values = std::move(batches.front());
    } else {
        PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(values, arrow::Concatenate(batches, pool_.get()));
        batches.clear();
    }
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::Array> sorted,
                           TakeRows(*values, &indices, pool_.get()));
    output_ = checked_pointer_cast<arrow::StructArray>(sorted);
    return Status::OK();
}

Status TopKBatchReader::ReadTopK() {
    std::vector<Candidate> candidates;
    int64_t delta_rows = 0;
    uint64_t ordinal = 0;
    bool ascending = score_order_ == ScoreOrder::ASCENDING;
    auto better = [ascending](const Candidate& left, const Candidate& right) {
        int32_t comparison = FieldsComparator::CompareFloatingPoint(left.score, right.score);
        if (comparison == 0) {
            return left.ordinal < right.ordinal;
        }
        return ascending ? comparison < 0 : comparison > 0;
    };
    while (true) {
        PAIMON_ASSIGN_OR_RAISE(ReadBatchWithBitmap batch_with_bitmap,
                               reader_->NextBatchWithBitmap());
        if (IsEofBatch(batch_with_bitmap)) {
            break;
        }
        auto& [batch, bitmap] = batch_with_bitmap;
        PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(
            std::shared_ptr<arrow::Array> array,
            arrow::ImportArray(batch.first.get(), batch.second.get()));
        if (array->type_id() != arrow::Type::STRUCT) {
            return Status::Invalid("TopK reader requires a StructArray");
        }
        if (array->length() == 0) {
            continue;
        }
        auto values = checked_pointer_cast<arrow::StructArray>(array);
        // Align nested nullability across sources while retaining implicit columns.
        const auto& logical_type = checked_cast<const arrow::StructType&>(*read_type_);
        arrow::FieldVector fields = values->struct_type()->fields();
        for (auto& field : fields) {
            auto logical_field = logical_type.GetFieldByName(field->name());
            field = logical_field ? logical_field : field->WithNullable(true);
        }
        PAIMON_ASSIGN_OR_RAISE(array, NestedProjectionUtils::AlignArrayToReadType(
                                          values, arrow::struct_(std::move(fields)), pool_.get()));
        values = checked_pointer_cast<arrow::StructArray>(array);
        auto scores =
            std::dynamic_pointer_cast<arrow::FloatArray>(values->GetFieldByName(score_name_));
        if (!scores) {
            return Status::Invalid("TopK reader requires non-null float search scores");
        }
        int64_t current_rows = 0;
        // Filtered rows may have null scores. Only valid rows participate in TopK.
        for (auto iter = bitmap.Begin(); iter != bitmap.End(); ++iter) {
            int64_t row = *iter;
            if (scores->IsNull(row)) {
                return Status::Invalid("TopK reader requires non-null float search scores");
            }
            Candidate candidate{scores->Value(row), ordinal++, values, row};
            if (candidates.size() < static_cast<size_t>(limit_)) {
                candidates.push_back(std::move(candidate));
                ++current_rows;
            } else if (better(candidate, candidates.front())) {
                // Replacing a row from this batch leaves its survivor count unchanged.
                // Only evictions from earlier batches can leave stale rows in memory.
                if (candidates.front().values != values) {
                    ++current_rows;
                    ++delta_rows;
                }
                std::pop_heap(candidates.begin(), candidates.end(), better);
                candidates.back() = std::move(candidate);
            } else {
                continue;
            }
            std::push_heap(candidates.begin(), candidates.end(), better);
        }
        if (delta_rows >= limit_) {
            PAIMON_RETURN_NOT_OK(CompactCandidates(&candidates));
            delta_rows = 0;
        } else if (current_rows > 0 && current_rows < values->length()) {
            // Avoid retaining filtered rows without copying any earlier batches.
            std::vector<Candidate*> current;
            current.reserve(current_rows);
            for (auto& candidate : candidates) {
                if (candidate.values == values) {
                    current.push_back(&candidate);
                }
            }
            PAIMON_RETURN_NOT_OK(CompactBatch(current));
        }
    }
    if (candidates.empty()) {
        return Status::OK();
    }
    std::sort(candidates.begin(), candidates.end(), better);
    return BuildOutput(std::move(candidates));
}

Result<BatchReader::ReadBatch> TopKBatchReader::ReadOutput() {
    const int64_t length = std::min<int64_t>(batch_size_, output_->length() - position_);
    PAIMON_ASSIGN_OR_RAISE(
        std::shared_ptr<arrow::Array> array,
        ArrowUtils::NormalizeArrayOffsets(output_->Slice(position_, length), pool_.get()));
    auto c_array = std::make_unique<ArrowArray>();
    auto c_schema = std::make_unique<ArrowSchema>();
    PAIMON_RETURN_NOT_OK_FROM_ARROW(arrow::ExportArray(*array, c_array.get(), c_schema.get()));
    PAIMON_RETURN_NOT_OK(AddArrowArrayLifetime(c_array.get(), c_schema.get(), pool_));
    position_ += length;
    return std::make_pair(std::move(c_array), std::move(c_schema));
}

}  // namespace paimon
