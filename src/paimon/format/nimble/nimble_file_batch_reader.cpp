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
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

#include "paimon/format/nimble/nimble_file_batch_reader.h"

#include <algorithm>
#include <limits>
#include <map>
#include <set>
#include <string>
#include <utility>

#include "arrow/api.h"
#include "arrow/c/bridge.h"
#include "arrow/compute/api.h"
#include "arrow/io/memory.h"
#include "arrow/ipc/api.h"
#include "arrow/util/base64.h"
#include "paimon/common/metrics/metrics_impl.h"
#include "paimon/common/predicate/predicate_filter.h"
#include "paimon/common/utils/arrow/arrow_utils.h"
#include "paimon/common/utils/arrow/mem_utils.h"
#include "paimon/common/utils/arrow/status_utils.h"
#include "paimon/common/utils/checked_cast.h"
#include "paimon/common/utils/scope_guard.h"
#include "paimon/core/schema/arrow_schema_validator.h"
#include "paimon/core/stats/simple_stats.h"
#include "paimon/core/stats/simple_stats_converter.h"
#include "paimon/core/utils/nested_projection_utils.h"
#include "paimon/format/nimble/nimble_format_defs.h"
#include "paimon/fs/file_system.h"
#include "paimon/predicate/predicate_utils.h"

namespace paimon::nimble {

namespace {

std::unique_ptr<SchemaNode> CloneNode(const SchemaNode& node) {
    auto clone = std::make_unique<SchemaNode>();
    clone->kind = node.kind;
    clone->name = node.name;
    clone->offset = node.offset;
    clone->nanos_offset = node.nanos_offset;
    clone->supported = node.supported;
    for (const auto& child : node.children) {
        clone->children.push_back(CloneNode(*child));
    }
    return clone;
}

/// `node`, the node of a column of `file_type`, with the children of every ROW reduced to the
/// fields `decode_type`, a ResolveDecodeType() of `file_type`, keeps, in its order, so the column
/// reader pairs field i of a struct with child i as it does for the file schema. Field i of the
/// file type is child i of its node at every level (see AlignArrowSchema()).
std::unique_ptr<SchemaNode> ProjectNode(const SchemaNode& node,
                                        const std::shared_ptr<arrow::DataType>& file_type,
                                        const std::shared_ptr<arrow::DataType>& decode_type) {
    if (node.kind == Kind::kRow && file_type->id() == arrow::Type::STRUCT &&
        decode_type->id() == arrow::Type::STRUCT &&
        static_cast<size_t>(file_type->num_fields()) == node.children.size()) {
        auto projected = std::make_unique<SchemaNode>();
        projected->kind = node.kind;
        projected->name = node.name;
        projected->offset = node.offset;
        projected->supported = node.supported;
        const auto& file_struct = checked_cast<const arrow::StructType&>(*file_type);
        for (const auto& field : decode_type->fields()) {
            const int32_t index = file_struct.GetFieldIndex(field->name());
            if (index < 0) {
                // Not expected, as the decode type is derived from the file type: keep the node
                // whole rather than misread it.
                return CloneNode(node);
            }
            projected->children.push_back(ProjectNode(
                *node.children[index], file_struct.field(index)->type(), field->type()));
        }
        return projected;
    }
    if (node.kind == Kind::kArray && file_type->id() == arrow::Type::LIST &&
        decode_type->id() == arrow::Type::LIST && node.children.size() == 1) {
        auto projected = CloneNode(node);
        projected->children[0] = ProjectNode(
            *node.children[0], checked_cast<const arrow::ListType&>(*file_type).value_type(),
            checked_cast<const arrow::ListType&>(*decode_type).value_type());
        return projected;
    }
    if (node.kind == Kind::kMap && file_type->id() == arrow::Type::MAP &&
        decode_type->id() == arrow::Type::MAP && node.children.size() == 2) {
        const auto& file_map = checked_cast<const arrow::MapType&>(*file_type);
        const auto& decode_map = checked_cast<const arrow::MapType&>(*decode_type);
        auto projected = CloneNode(node);
        projected->children[0] =
            ProjectNode(*node.children[0], file_map.key_type(), decode_map.key_type());
        projected->children[1] =
            ProjectNode(*node.children[1], file_map.item_type(), decode_map.item_type());
        return projected;
    }
    return CloneNode(node);
}

void CollectStreamIds(const SchemaNode& node, std::vector<uint32_t>* stream_ids) {
    stream_ids->push_back(node.offset);
    if (node.kind == Kind::kTimestampMicroNano) {
        stream_ids->push_back(node.nanos_offset);
    }
    for (const auto& child : node.children) {
        CollectStreamIds(*child, stream_ids);
    }
}

/// The type to decode a column of `file_type` into for a read asking for `read_type`: the file type
/// with each timestamp in the unit the read asks for, and each struct reduced to the fields the
/// read names, so the streams of the others are neither read nor decoded. A struct keeps its own
/// nulls stream whatever fields remain. Nimble stores every timestamp as microseconds
/// plus nanoseconds, so any unit can be decoded, such as the nanoseconds inferred for a file
/// without an Arrow schema read into a microsecond column. Coarser units are floored and a
/// nanosecond timestamp outside int64 fails the read.
///
/// A struct field the read names takes the metadata of the read field, its paimon field id
/// included. Fields are matched by name at every level, like the projection, so the alignment to
/// the read schema must not drop a field whose id differs: a format table reads a file another
/// table wrote, whose ids are its own. A managed table asks for the data file's own fields, whose
/// ids already agree with the file.
std::shared_ptr<arrow::DataType> ResolveDecodeType(
    const std::shared_ptr<arrow::DataType>& file_type,
    const std::shared_ptr<arrow::DataType>& read_type) {
    if (file_type->id() != read_type->id()) {
        return file_type;
    }
    switch (file_type->id()) {
        case arrow::Type::TIMESTAMP: {
            const auto& file_timestamp = checked_cast<const arrow::TimestampType&>(*file_type);
            const auto& read_timestamp = checked_cast<const arrow::TimestampType&>(*read_type);
            return arrow::timestamp(read_timestamp.unit(), file_timestamp.timezone());
        }
        case arrow::Type::STRUCT: {
            const auto& read_struct = checked_cast<const arrow::StructType&>(*read_type);
            arrow::FieldVector fields;
            for (const auto& field : file_type->fields()) {
                const std::shared_ptr<arrow::Field> read_field =
                    read_struct.GetFieldByName(field->name());
                // A field the read does not name is not decoded: aligning the batch to the read
                // schema drops it anyway.
                if (read_field == nullptr) {
                    continue;
                }
                fields.push_back(
                    field->WithType(ResolveDecodeType(field->type(), read_field->type()))
                        ->WithMetadata(read_field->metadata()));
            }
            return arrow::struct_(fields);
        }
        case arrow::Type::LIST: {
            const auto& file_list = checked_cast<const arrow::ListType&>(*file_type);
            const auto& read_list = checked_cast<const arrow::ListType&>(*read_type);
            return arrow::list(file_list.value_field()->WithType(
                ResolveDecodeType(file_list.value_type(), read_list.value_type())));
        }
        case arrow::Type::MAP: {
            const auto& file_map = checked_cast<const arrow::MapType&>(*file_type);
            const auto& read_map = checked_cast<const arrow::MapType&>(*read_type);
            return std::make_shared<arrow::MapType>(
                file_map.key_field()->WithType(
                    ResolveDecodeType(file_map.key_type(), read_map.key_type())),
                file_map.item_field()->WithType(
                    ResolveDecodeType(file_map.item_type(), read_map.item_type())),
                file_map.keys_sorted());
        }
        default:
            return file_type;
    }
}

/// The file schema: the Arrow schema the writer stored, or one inferred from the Nimble schema
/// for files written without it, such as by other writers.
Result<std::shared_ptr<arrow::Schema>> ResolveFileSchema(const TabletReader& tablet,
                                                         const SchemaNode& root) {
    for (const auto& [key, value] : tablet.metadata()) {
        if (key != ArrowUtils::kArrowSchemaMetadataKey) {
            continue;
        }
        PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(std::string decoded, arrow::util::base64_decode(value));
        auto buffer = arrow::Buffer::FromString(std::move(decoded));
        arrow::io::BufferReader reader(buffer);
        PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(std::shared_ptr<arrow::Schema> stored,
                                          arrow::ipc::ReadSchema(&reader, nullptr));
        // Field i of the file schema is then child i of the Nimble row at every level, the one
        // mapping projection, decoding and chunk statistics all use.
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::Schema> schema,
                               AlignArrowSchema(*stored, root));
        PAIMON_RETURN_NOT_OK(CheckArrowType(arrow::struct_(schema->fields()), root));
        return schema;
    }
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::Schema> schema, InferArrowSchema(root));
    return schema;
}

}  // namespace

NimbleFileBatchReader::NimbleFileBatchReader(int32_t batch_size,
                                             std::unique_ptr<TabletReader> tablet,
                                             std::unique_ptr<SchemaNode> root,
                                             const std::shared_ptr<arrow::Schema>& file_schema,
                                             const std::shared_ptr<MemoryPool>& pool,
                                             const std::shared_ptr<arrow::MemoryPool>& arrow_pool)
    : batch_size_(batch_size),
      tablet_(std::move(tablet)),
      root_(std::move(root)),
      file_schema_(file_schema),
      pool_(pool),
      arrow_pool_(arrow_pool),
      metrics_(std::make_shared<MetricsImpl>()),
      decoder_(tablet_->properties().compact_row_count, &arena_),
      row_count_(tablet_->RowCount()),
      logger_(Logger::GetLogger("NimbleFileBatchReader")) {
    uint64_t first_row = 0;
    stripe_first_row_.reserve(tablet_->StripeCount());
    for (uint32_t stripe = 0; stripe < tablet_->StripeCount(); ++stripe) {
        stripe_first_row_.push_back(first_row);
        first_row += tablet_->StripeRows(stripe);
        if (tablet_->StripeRows(stripe) > 0) {
            target_stripes_.push_back(stripe);
        }
    }
    read_ranges_ = AllStripeRowRanges();
    for (int32_t i = 0; i < file_schema_->num_fields(); ++i) {
        projection_.push_back(i);
    }
    decode_fields_ = file_schema_->fields();
    for (const auto& child : root_->children) {
        projected_nodes_.push_back(CloneNode(*child));
    }
    stats_schema_ = file_schema_;
    projected_stream_ids_ = ComputeProjectedStreamIds();
    // Every counter is reported from the start, so a read without SetReadSchema() or one that
    // returns no rows reports its stripes and zero rows and batches.
    UpdateReadableStripes();
    metrics_->SetCounter(NimbleMetrics::READ_ROWS, 0);
    metrics_->SetCounter(NimbleMetrics::READ_STRIPE_ROWS_READ, 0);
    metrics_->SetCounter(NimbleMetrics::READ_BATCH_COUNT, 0);
}

NimbleFileBatchReader::~NimbleFileBatchReader() {
    CloseInternal();
}

Result<std::unique_ptr<NimbleFileBatchReader>> NimbleFileBatchReader::Create(
    const std::shared_ptr<InputStream>& input, int32_t batch_size,
    const std::shared_ptr<MemoryPool>& pool, const std::shared_ptr<arrow::MemoryPool>& arrow_pool) {
    if (input == nullptr || pool == nullptr || arrow_pool == nullptr || batch_size <= 0) {
        return Status::Invalid(
            "Nimble reader requires non-null input and memory pools, and a positive batch size");
    }
    PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<TabletReader> tablet, TabletReader::Open(input));
    Result<std::unique_ptr<SchemaNode>> root = ParseSchemaTree(tablet->schema_nodes());
    if (!root.ok()) {
        return root.status().WithMessage("Nimble file ", tablet->FileUri(), ", section '",
                                         kSchemaSection, "': ", root.status().message());
    }
    Result<std::shared_ptr<arrow::Schema>> file_schema = ResolveFileSchema(*tablet, *root.value());
    if (!file_schema.ok()) {
        return file_schema.status().WithMessage("Nimble file ", tablet->FileUri(),
                                                ", file schema: ", file_schema.status().message());
    }
    return std::unique_ptr<NimbleFileBatchReader>(
        new NimbleFileBatchReader(batch_size, std::move(tablet), std::move(root).value(),
                                  file_schema.value(), pool, arrow_pool));
}

std::pair<uint64_t, uint64_t> NimbleFileBatchReader::StripeRowRange(uint32_t stripe) const {
    const uint64_t first = stripe_first_row_[stripe];
    return {first, first + tablet_->StripeRows(stripe)};
}

std::vector<std::pair<uint64_t, uint64_t>> NimbleFileBatchReader::AllStripeRowRanges() const {
    std::vector<std::pair<uint64_t, uint64_t>> ranges;
    for (uint32_t stripe = 0; stripe < tablet_->StripeCount(); ++stripe) {
        if (tablet_->StripeRows(stripe) > 0) {
            ranges.push_back(StripeRowRange(stripe));
        }
    }
    return ranges;
}

void NimbleFileBatchReader::UpdateReadableStripes() {
    // Like Parquet row groups, a stripe is read only when its exact row range is a read range.
    const std::set<std::pair<uint64_t, uint64_t>> ranges(read_ranges_.begin(), read_ranges_.end());
    readable_stripes_.clear();
    for (uint32_t stripe : target_stripes_) {
        if (ranges.count(StripeRowRange(stripe)) > 0) {
            readable_stripes_.push_back(stripe);
        }
    }
    // The parallel readers of a file split its read ranges between them and the prefetch reader
    // sums their counters, so each reader counts the stripes of its own read ranges, and the
    // file's stripes are counted once, as by a single reader, which reads them all. The prefetch
    // reader first drops the read ranges a selection bitmap leaves no row in, so no reader holds
    // those stripes, and a selection leaving no row in any stripe leaves every reader without a
    // range. The reader that generated the file's read ranges, the only one the prefetch reader
    // asks for them before dispatching them, counts those stripes too, so stripes.total stays
    // the file's count whatever the selection and the parallelism.
    uint64_t total_stripes = 0;
    for (uint32_t stripe = 0; stripe < tablet_->StripeCount(); ++stripe) {
        if (tablet_->StripeRows(stripe) == 0) {
            continue;
        }
        if (ranges.count(StripeRowRange(stripe)) > 0 ||
            (generated_read_ranges_ && !HasSelectedRows(stripe))) {
            ++total_stripes;
        }
    }
    metrics_->SetCounter(NimbleMetrics::READ_STRIPES_TOTAL, total_stripes);
    metrics_->SetCounter(NimbleMetrics::READ_STRIPES_AFTER_FILTER, readable_stripes_.size());
}

std::vector<uint32_t> NimbleFileBatchReader::ComputeProjectedStreamIds() const {
    std::vector<uint32_t> stream_ids = {root_->offset};
    for (const auto& node : projected_nodes_) {
        CollectStreamIds(*node, &stream_ids);
    }
    return stream_ids;
}

void NimbleFileBatchReader::ResetPosition() {
    next_readable_stripe_ = 0;
    current_stripe_array_.reset();
    current_offset_ = 0;
    current_first_row_ = 0;
    current_row_ids_.clear();
    previous_first_row_ = 0;
    previous_row_ids_.clear();
    previous_batch_rows_ = 0;
    any_batch_read_ = false;
}

Result<std::optional<std::vector<uint32_t>>> NimbleFileBatchReader::CollectSelectedRowOffsets(
    uint32_t stripe) const {
    using Selected = std::optional<std::vector<uint32_t>>;
    if (!selection_) {
        return Selected();
    }
    const uint64_t first = stripe_first_row_[stripe];
    const uint64_t rows = tablet_->StripeRows(stripe);
    std::vector<uint32_t> selected;
    // The bitmap holds non-negative int32 row ids, so later rows can never be selected.
    if (first <= static_cast<uint64_t>(std::numeric_limits<int32_t>::max())) {
        const auto end = selection_->End();
        for (auto it = selection_->EqualOrLarger(static_cast<int32_t>(first)); it != end; ++it) {
            const int32_t row = *it;
            if (row < 0 || static_cast<uint64_t>(row) >= first + rows) {
                break;
            }
            selected.push_back(static_cast<uint32_t>(static_cast<uint64_t>(row) - first));
        }
    }
    if (selected.size() == rows) {
        return Selected();
    }
    return Selected(std::move(selected));
}

bool NimbleFileBatchReader::HasSelectedRows(uint32_t stripe) const {
    if (!selection_) {
        return true;
    }
    const uint64_t first = stripe_first_row_[stripe];
    if (first > static_cast<uint64_t>(std::numeric_limits<int32_t>::max())) {
        return false;
    }
    const auto it = selection_->EqualOrLarger(static_cast<int32_t>(first));
    return it != selection_->End() &&
           static_cast<uint64_t>(*it) < first + tablet_->StripeRows(stripe);
}

Result<bool> NimbleFileBatchReader::StripeMayMatch(uint32_t stripe) {
    if (predicate_filter_ == nullptr) {
        return true;
    }
    // An I/O error is returned, so the read can be retried. Chunk statistics are optional, so
    // ones this reader cannot decode, such as in an encoding it does not support, only stop
    // pruning instead of failing a read that works without a predicate.
    if (!stats_checked_) {
        Result<bool> has_stats = tablet_->HasChunkStats();
        if (!has_stats.ok() && has_stats.status().IsIOError()) {
            return has_stats.status();
        }
        stats_checked_ = true;
        if (!has_stats.ok()) {
            DisableStatsPruning(
                stripe, "its chunk statistics cannot be decoded: " + has_stats.status().ToString());
        } else if (!has_stats.value()) {
            DisableStatsPruning(stripe, "the file has no chunk statistics");
        }
    }
    if (stats_pruning_disabled_) {
        return true;
    }
    // Only the statistics group of a stripe left by the selection is loaded, once for the
    // stripes it holds.
    Result<const StripeStats*> stripe_stats = tablet_->ReadStripeStats(stripe);
    if (!stripe_stats.ok()) {
        if (stripe_stats.status().IsIOError()) {
            return stripe_stats.status();
        }
        DisableStatsPruning(
            stripe, "its chunk statistics cannot be decoded: " + stripe_stats.status().ToString());
        return true;
    }
    if (!stripe_stats.value()->available) {
        return true;
    }
    // Statistics fail only for field types without paimon statistics, so in every stripe.
    ChunkStatsGaps gaps;
    Result<ColumnStatsVector> column_stats =
        BuildColumnStats(*stats_schema_, *root_, {*stripe_stats.value()}, &gaps);
    if (!column_stats.ok()) {
        DisableStatsPruning(stripe, "its chunk statistics cannot be converted: " +
                                        column_stats.status().ToString());
        return true;
    }
    // Statistics that disagree with the stripe are left unknown for their column, so the
    // predicate keeps the rows they describe.
    for (const InconsistentStreamStats& inconsistent : gaps.inconsistent) {
        PAIMON_LOG_DEBUG(logger_,
                         "Nimble file %s (chunk statistics version %u), stripe %u, stream %u: %s; "
                         "the statistics are not used",
                         FileUri().c_str(), tablet_->ChunkStatsVersion(), stripe,
                         inconsistent.stream, inconsistent.reason.c_str());
    }
    PAIMON_ASSIGN_OR_RAISE(SimpleStats simple_stats,
                           SimpleStatsConverter::ToBinary(column_stats.value(), pool_.get()));
    return predicate_filter_->Test(stats_schema_, tablet_->StripeRows(stripe),
                                   simple_stats.MinValues(), simple_stats.MaxValues(),
                                   simple_stats.NullCounts());
}

void NimbleFileBatchReader::DisableStatsPruning(uint32_t stripe, const std::string& reason) {
    if (stats_pruning_disabled_) {
        return;
    }
    stats_pruning_disabled_ = true;
    // Stripes before `stripe` were evaluated already, and those the statistics ruled out stay
    // skipped.
    PAIMON_LOG_DEBUG(logger_,
                     "Nimble file %s (chunk statistics version %u) stops pruning by chunk "
                     "statistics at stripe %u of %u, keeping it and every later stripe for the "
                     "predicate: %s",
                     FileUri().c_str(), tablet_->ChunkStatsVersion(), stripe,
                     tablet_->StripeCount(), reason.c_str());
}

std::string NimbleFileBatchReader::FileUri() const {
    return tablet_->FileUri();
}

Result<std::shared_ptr<arrow::Array>> NimbleFileBatchReader::DecodeStripe(
    uint32_t stripe, const std::optional<std::vector<uint32_t>>& selected) {
    // The decoded arrays own their buffers, so the decompression scratch is released once the
    // stripe is decoded, and also when it fails, before the read is retried.
    ScopeGuard clear_arena([this] { arena_.Clear(); });
    const uint64_t rows = tablet_->StripeRows(stripe);
    StripeStreams streams;
    Status status = tablet_->ReadStreams(stripe, projected_stream_ids_, &streams);
    if (!status.ok()) {
        return status.WithMessage("Nimble stripe ", stripe, " of ", FileUri(), ": ",
                                  status.message());
    }
    ColumnReader reader(&decoder_, arrow_pool_.get());
    // Rows the root nulls stream marks null (possible in files from other writers) read as null
    // in every column.
    std::vector<uint8_t> root_present;
    const std::vector<uint8_t>* present = nullptr;
    if (const std::string* nulls = streams.Get(root_->offset)) {
        status = reader.ReadNullsStream(*nulls, rows, &root_present);
        if (!status.ok()) {
            return status.WithMessage("Nimble stripe ", stripe, " of ", FileUri(),
                                      ", root nulls stream ", root_->offset, ": ",
                                      status.message());
        }
        present = &root_present;
    }
    // Indices of the selected rows for the columns decoded whole, built on first use.
    std::shared_ptr<arrow::Array> take_indices;
    arrow::FieldVector fields;
    std::vector<std::shared_ptr<arrow::ArrayData>> columns;
    for (size_t i = 0; i < projection_.size(); ++i) {
        const std::shared_ptr<arrow::Field>& field = decode_fields_[i];
        const SchemaNode& node = *projected_nodes_[i];
        // A flat column decodes the selected rows alone; other columns, and every column under
        // a root nulls stream, are decoded whole and then the selected rows taken.
        const bool read_selected =
            selected && present == nullptr && ColumnReader::CanReadSelected(*field->type());
        Result<std::shared_ptr<arrow::Array>> column =
            read_selected ? reader.ReadSelected(node, field->type(), streams, rows, *selected)
                          : reader.Read(node, field->type(), streams, rows, present);
        if (!column.ok()) {
            // The column reader prefixes errors of nested fields with their names and streams.
            return column.status().WithMessage("Nimble stripe ", stripe, " of ", FileUri(),
                                               ", field '", field->name(), "' (stream ",
                                               node.offset, "): ", column.status().message());
        }
        std::shared_ptr<arrow::Array> array = std::move(column).value();
        if (selected && !read_selected) {
            if (take_indices == nullptr) {
                arrow::UInt32Builder builder(arrow_pool_.get());
                PAIMON_RETURN_NOT_OK_FROM_ARROW(builder.AppendValues(*selected));
                PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(take_indices, builder.Finish());
            }
            arrow::compute::ExecContext context(arrow_pool_.get());
            PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(
                arrow::Datum taken,
                arrow::compute::Take(arrow::Datum(array), arrow::Datum(take_indices),
                                     arrow::compute::TakeOptions::NoBoundsCheck(), &context));
            array = taken.make_array();
        }
        fields.push_back(field);
        columns.push_back(array->data());
    }
    const auto out_rows = static_cast<int64_t>(selected ? selected->size() : rows);
    return arrow::MakeArray(
        arrow::ArrayData::Make(arrow::struct_(fields), out_rows, {nullptr}, std::move(columns), 0));
}

Result<std::vector<uint32_t>> NimbleFileBatchReader::FilterStripes() {
    std::vector<uint32_t> target_stripes;
    for (uint32_t stripe = 0; stripe < tablet_->StripeCount(); ++stripe) {
        // Prune by the selection before evaluating the chunk statistics of the stripe.
        if (tablet_->StripeRows(stripe) == 0 || !HasSelectedRows(stripe)) {
            continue;
        }
        PAIMON_ASSIGN_OR_RAISE(bool may_match, StripeMayMatch(stripe));
        if (may_match) {
            target_stripes.push_back(stripe);
        }
    }
    return target_stripes;
}

Result<bool> NimbleFileBatchReader::LoadNextStripe() {
    if (next_readable_stripe_ >= readable_stripes_.size()) {
        return false;
    }
    // The position moves only once the stripe is decoded, so a read retried after a failure, such
    // as a transient I/O error, starts again at the same stripe.
    const uint32_t stripe = readable_stripes_[next_readable_stripe_];
    PAIMON_ASSIGN_OR_RAISE(std::optional<std::vector<uint32_t>> selected,
                           CollectSelectedRowOffsets(stripe));
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::Array> array, DecodeStripe(stripe, selected));
    const uint64_t first_row = stripe_first_row_[stripe];
    std::vector<uint64_t> row_ids;
    if (selected) {
        row_ids.reserve(selected->size());
        for (uint32_t row : *selected) {
            row_ids.push_back(first_row + row);
        }
    }
    ++next_readable_stripe_;
    stripe_rows_read_ += tablet_->StripeRows(stripe);
    metrics_->SetCounter(NimbleMetrics::READ_STRIPE_ROWS_READ, stripe_rows_read_);
    current_first_row_ = first_row;
    current_row_ids_ = std::move(row_ids);
    current_stripe_array_ = std::move(array);
    current_offset_ = 0;
    return true;
}

Result<std::shared_ptr<arrow::Array>> NimbleFileBatchReader::AlignToReadSchema(
    const std::shared_ptr<arrow::Array>& array) const {
    if (read_schema_ == nullptr) {
        return array;
    }
    std::shared_ptr<arrow::DataType> read_type = arrow::struct_(read_schema_->fields());
    return NestedProjectionUtils::AlignArrayToReadType(
        NestedProjectionUtils::AlignTimestampTimezones(array, read_type), read_type,
        arrow_pool_.get());
}

Result<BatchReader::ReadBatch> NimbleFileBatchReader::NextBatch() {
    if (closed_) {
        return Status::Invalid("Nimble reader is closed");
    }
    any_batch_read_ = true;
    while (current_stripe_array_ == nullptr || current_offset_ >= current_stripe_array_->length()) {
        current_stripe_array_.reset();
        PAIMON_ASSIGN_OR_RAISE(bool loaded, LoadNextStripe());
        if (!loaded) {
            previous_batch_rows_ = 0;
            previous_row_ids_.clear();
            return BatchReader::MakeEofBatch();
        }
    }
    const int64_t rows =
        std::min<int64_t>(batch_size_, current_stripe_array_->length() - current_offset_);
    std::shared_ptr<arrow::Array> sliced = current_stripe_array_->Slice(current_offset_, rows);
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::Array> normalized,
                           ArrowUtils::NormalizeArrayOffsets(sliced, arrow_pool_.get()));
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::Array> aligned, AlignToReadSchema(normalized));

    previous_batch_rows_ = static_cast<uint64_t>(rows);
    if (current_row_ids_.empty()) {
        previous_row_ids_.clear();
        previous_first_row_ = current_first_row_ + static_cast<uint64_t>(current_offset_);
    } else {
        previous_row_ids_.assign(current_row_ids_.begin() + current_offset_,
                                 current_row_ids_.begin() + current_offset_ + rows);
    }
    current_offset_ += rows;
    read_rows_ += static_cast<uint64_t>(rows);
    ++read_batch_count_;
    metrics_->SetCounter(NimbleMetrics::READ_ROWS, read_rows_);
    metrics_->SetCounter(NimbleMetrics::READ_BATCH_COUNT, read_batch_count_);

    auto ffi_array = std::make_unique<::ArrowArray>();
    auto ffi_schema = std::make_unique<::ArrowSchema>();
    PAIMON_RETURN_NOT_OK_FROM_ARROW(
        arrow::ExportArray(*aligned, ffi_array.get(), ffi_schema.get()));
    PAIMON_RETURN_NOT_OK(AddArrowArrayLifetime(ffi_array.get(), ffi_schema.get(), arrow_pool_));
    return std::make_pair(std::move(ffi_array), std::move(ffi_schema));
}

Result<std::unique_ptr<::ArrowSchema>> NimbleFileBatchReader::GetFileSchema() const {
    auto schema = std::make_unique<::ArrowSchema>();
    PAIMON_RETURN_NOT_OK_FROM_ARROW(arrow::ExportSchema(*file_schema_, schema.get()));
    return schema;
}

Status NimbleFileBatchReader::SetReadSchema(
    ::ArrowSchema* read_schema, const std::shared_ptr<Predicate>& predicate,
    const std::optional<RoaringBitmap32>& selection_bitmap) {
    if (closed_) {
        return Status::Invalid("Nimble reader is closed");
    }
    if (read_schema == nullptr) {
        return Status::Invalid("Nimble read schema is nullptr");
    }
    PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(std::shared_ptr<arrow::Schema> schema,
                                      arrow::ImportSchema(read_schema));
    PAIMON_RETURN_NOT_OK(ArrowSchemaValidator::ValidateNoRedundantFields(schema->fields()));
    std::vector<int32_t> projection;
    arrow::FieldVector decode_fields;
    std::vector<std::unique_ptr<SchemaNode>> projected_nodes;
    projection.reserve(schema->num_fields());
    decode_fields.reserve(schema->num_fields());
    for (const auto& field : schema->fields()) {
        const int32_t index = file_schema_->GetFieldIndex(field->name());
        if (index < 0) {
            return Status::Invalid("field '", field->name(), "' does not exist in the Nimble file");
        }
        projection.push_back(index);
        const std::shared_ptr<arrow::Field>& file_field = file_schema_->field(index);
        // The field takes the read field's metadata, for the reason ResolveDecodeType() gives.
        decode_fields.push_back(
            file_field->WithType(ResolveDecodeType(file_field->type(), field->type()))
                ->WithMetadata(field->metadata()));
        projected_nodes.push_back(
            ProjectNode(*root_->children[index], file_field->type(), decode_fields.back()->type()));
    }
    if (selection_bitmap) {
        const uint64_t total_rows = tablet_->RowCount();
        if (total_rows <= static_cast<uint64_t>(std::numeric_limits<int32_t>::max()) &&
            selection_bitmap->EqualOrLarger(static_cast<int32_t>(total_rows)) !=
                selection_bitmap->End()) {
            return Status::Invalid("Nimble selection bitmap selects rows beyond the ", total_rows,
                                   " rows of the file");
        }
    }
    // Like Parquet, predicate fields are resolved by name against the file schema. Conjuncts on
    // fields the file lacks are dropped, leaving the others to prune stripes.
    std::shared_ptr<PredicateFilter> predicate_filter;
    if (predicate != nullptr) {
        std::map<std::string, int32_t> file_field_indices;
        for (int32_t i = 0; i < file_schema_->num_fields(); ++i) {
            file_field_indices.emplace(file_schema_->field(i)->name(), i);
        }
        PAIMON_ASSIGN_OR_RAISE(
            std::shared_ptr<Predicate> file_predicate,
            PredicateUtils::CreatePickedFieldFilter(predicate, file_field_indices));
        predicate_filter = std::dynamic_pointer_cast<PredicateFilter>(file_predicate);
    }
    read_schema_ = std::move(schema);
    // Chunk statistics are converted in the types the columns are decoded in, so timestamp bounds
    // are floored to the read unit like the values, and a predicate on the values read matches
    // them.
    arrow::FieldVector stats_fields = file_schema_->fields();
    for (size_t i = 0; i < projection.size(); ++i) {
        stats_fields[projection[i]] = decode_fields[i];
    }
    stats_schema_ = arrow::schema(std::move(stats_fields));
    projection_ = std::move(projection);
    decode_fields_ = std::move(decode_fields);
    projected_nodes_ = std::move(projected_nodes);
    projected_stream_ids_ = ComputeProjectedStreamIds();
    predicate_filter_ = std::move(predicate_filter);
    selection_ = selection_bitmap;
    PAIMON_ASSIGN_OR_RAISE(target_stripes_, FilterStripes());
    UpdateReadableStripes();
    ResetPosition();
    return Status::OK();
}

Status NimbleFileBatchReader::SeekToRow(uint64_t row_number) {
    if (closed_) {
        return Status::Invalid("Nimble reader is closed");
    }
    size_t index = 0;
    for (; index < readable_stripes_.size(); ++index) {
        const auto [first, end] = StripeRowRange(readable_stripes_[index]);
        if (row_number > first && row_number < end) {
            return Status::Invalid("cannot seek to row ", row_number,
                                   " in the middle of Nimble stripe ", readable_stripes_[index]);
        }
        if (first >= row_number) {
            break;
        }
    }
    next_readable_stripe_ = index;
    current_stripe_array_.reset();
    current_offset_ = 0;
    current_row_ids_.clear();
    return Status::OK();
}

Result<uint64_t> NimbleFileBatchReader::GetNextRowToRead() const {
    if (closed_) {
        return Status::Invalid("Nimble reader is closed");
    }
    if (current_stripe_array_ != nullptr && current_offset_ < current_stripe_array_->length()) {
        if (current_row_ids_.empty()) {
            return current_first_row_ + static_cast<uint64_t>(current_offset_);
        }
        return current_row_ids_[static_cast<size_t>(current_offset_)];
    }
    if (next_readable_stripe_ < readable_stripes_.size()) {
        return stripe_first_row_[readable_stripes_[next_readable_stripe_]];
    }
    return row_count_;
}

Result<std::vector<std::pair<uint64_t, uint64_t>>> NimbleFileBatchReader::GenReadRanges(
    bool* need_prefetch) const {
    if (closed_) {
        return Status::Invalid("Nimble reader is closed");
    }
    *need_prefetch = true;
    // Called before the ranges are dispatched: from then on UpdateReadableStripes() counts the
    // stripes the selection drops in this reader, so the file's stripe total survives even a
    // selection that drops every range.
    generated_read_ranges_ = true;
    return AllStripeRowRanges();
}

Status NimbleFileBatchReader::SetReadRanges(
    const std::vector<std::pair<uint64_t, uint64_t>>& read_ranges) {
    if (closed_) {
        return Status::Invalid("Nimble reader is closed");
    }
    read_ranges_ = read_ranges;
    UpdateReadableStripes();
    ResetPosition();
    return Status::OK();
}

Result<std::vector<std::pair<uint64_t, uint64_t>>> NimbleFileBatchReader::PreBufferRange() {
    if (closed_) {
        return Status::Invalid("Nimble reader is closed");
    }
    // Like Parquet's target row groups, every stripe left after filtering, not only those in this
    // reader's read ranges: the shared prefetch cache asks one of the parallel readers of a file
    // for the ranges of all of them.
    std::vector<std::pair<uint64_t, uint64_t>> ranges;
    for (uint32_t stripe : target_stripes_) {
        Result<ByteRanges> stripe_ranges = tablet_->StreamReadRanges(stripe, projected_stream_ids_);
        if (!stripe_ranges.ok()) {
            // Named like the errors of decoding the stripe; the status code is kept, so an I/O
            // error still reads as one.
            return stripe_ranges.status().WithMessage(
                "Nimble stripe ", stripe, " of ", FileUri(),
                ", planning its pre-buffered reads: ", stripe_ranges.status().message());
        }
        ranges.insert(ranges.end(), stripe_ranges.value().begin(), stripe_ranges.value().end());
    }
    return ranges;
}

Result<uint64_t> NimbleFileBatchReader::GetPreviousBatchFileRowId(uint64_t batch_row_id) const {
    if (closed_) {
        return Status::Invalid("Nimble reader is closed");
    }
    if (previous_batch_rows_ == 0) {
        return Status::Invalid(any_batch_read_ ? "last Nimble batch was EOF"
                                               : "no Nimble batch has been read yet");
    }
    if (batch_row_id >= previous_batch_rows_) {
        return Status::Invalid("batch row id ", batch_row_id, " is out of range ",
                               previous_batch_rows_);
    }
    if (previous_row_ids_.empty()) {
        return previous_first_row_ + batch_row_id;
    }
    return previous_row_ids_[batch_row_id];
}

Result<uint64_t> NimbleFileBatchReader::GetNumberOfRows() const {
    return row_count_;
}

std::shared_ptr<Metrics> NimbleFileBatchReader::GetReaderMetrics() const {
    // A closed reader keeps the counters Close() recorded, the tablet being released.
    if (!closed_) {
        metrics_->SetCounter(NimbleMetrics::READ_STORAGE_BYTES, tablet_->InputStreamBytes());
    }
    return metrics_;
}

void NimbleFileBatchReader::Close() {
    CloseInternal();
}

void NimbleFileBatchReader::CloseInternal() {
    if (closed_) {
        return;
    }
    // Metrics stay readable after close, so record the bytes read before releasing the tablet.
    metrics_->SetCounter(NimbleMetrics::READ_STORAGE_BYTES, tablet_->InputStreamBytes());
    current_stripe_array_.reset();
    current_row_ids_.clear();
    previous_row_ids_.clear();
    previous_batch_rows_ = 0;
    arena_.Clear();
    // Like Parquet, release the input stream, together with the file tail and the stripe group
    // metadata the tablet keeps.
    tablet_.reset();
    closed_ = true;
}

}  // namespace paimon::nimble
