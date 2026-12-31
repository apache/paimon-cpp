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

#include "paimon/format/vortex/vortex_file_batch_reader.h"

#include <algorithm>
#include <limits>
#include <string>
#include <utility>
#include <vector>

#include "arrow/api.h"
#include "arrow/c/bridge.h"
#include "fmt/format.h"
#include "paimon/common/metrics/metrics_impl.h"
#include "paimon/common/predicate/predicate_filter.h"
#include "paimon/common/types/geospatial_type.h"
#include "paimon/common/utils/arrow/arrow_utils.h"
#include "paimon/common/utils/arrow/mem_utils.h"
#include "paimon/common/utils/arrow/status_utils.h"
#include "paimon/common/utils/checked_cast.h"
#include "paimon/core/schema/arrow_schema_validator.h"
#include "paimon/core/utils/nested_projection_utils.h"
#include "paimon/format/vortex/vortex_ffi_util.h"
#include "paimon/format/vortex/vortex_predicate_converter.h"
#include "paimon/utils/roaring_bitmap32.h"
#include "paimon/utils/roaring_bitmap64.h"

namespace paimon::vortex {

namespace {

// Validate field references without changing read-side types or metadata. Type conversion
// remains the responsibility of AlignToReadSchema.
Status ValidateReadFieldReferences(const std::shared_ptr<arrow::DataType>& file_type,
                                   const std::shared_ptr<arrow::DataType>& read_type) {
    if (file_type->id() != read_type->id()) {
        return Status::OK();
    }
    switch (read_type->id()) {
        case arrow::Type::STRUCT: {
            PAIMON_ASSIGN_OR_RAISE(std::vector<int32_t> projection,
                                   ArrowUtils::CreateProjection(arrow::schema(file_type->fields()),
                                                                read_type->fields()));
            for (int32_t i = 0; i < read_type->num_fields(); ++i) {
                PAIMON_RETURN_NOT_OK(ValidateReadFieldReferences(
                    file_type->field(projection[i])->type(), read_type->field(i)->type()));
            }
            return Status::OK();
        }
        case arrow::Type::LIST:
        case arrow::Type::FIXED_SIZE_LIST:
            // Container field names (for example item/element) need not match.
            return ValidateReadFieldReferences(file_type->field(0)->type(),
                                               read_type->field(0)->type());
        case arrow::Type::MAP: {
            const auto& file_map = checked_cast<const arrow::MapType&>(*file_type);
            const auto& read_map = checked_cast<const arrow::MapType&>(*read_type);
            PAIMON_RETURN_NOT_OK(
                ValidateReadFieldReferences(file_map.key_type(), read_map.key_type()));
            return ValidateReadFieldReferences(file_map.item_type(), read_map.item_type());
        }
        default:
            return Status::OK();
    }
}

Result<std::shared_ptr<arrow::Schema>> ImportFileSchema(const vx_session* session,
                                                        const vx_dtype* dtype) {
    vx_error* error = nullptr;
    ::ArrowSchema ffi_schema = {};
    if (vx_dtype_to_arrow_schema(session, dtype, &ffi_schema, &error) != 0) {
        return VortexFfiError("convert Vortex dtype to Arrow schema", error);
    }
    PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(std::shared_ptr<arrow::Schema> schema,
                                      arrow::ImportSchema(&ffi_schema));
    return schema;
}

}  // namespace

Result<std::shared_ptr<const VortexFileMeta>> VortexFileMeta::Load(
    const std::shared_ptr<VortexInputContext>& input_context, uint64_t file_size,
    const VortexIoCoalesceOptions& coalesce_options) {
    VxSessionPtr session(vx_paimon_read_session_new());
    vx_error* error = nullptr;
    auto meta = std::make_shared<VortexFileMeta>();
    meta->file_size = file_size;
    meta->handle.reset(
        vx_file_meta_new_callback(session.get(), VortexInputContext::MakeCallbacks(input_context),
                                  file_size, coalesce_options.max_gap, coalesce_options.max_size,
                                  &meta->total_rows, &meta->estimated_size_bytes, &error));
    PAIMON_RETURN_NOT_OK(
        VortexCallbackError("preload Vortex metadata", error, input_context->GetCallbackStatus()));
    VxDtypePtr dtype(vx_file_meta_dtype(meta->handle.get()));
    PAIMON_ASSIGN_OR_RAISE(meta->file_schema, ImportFileSchema(session.get(), dtype.get()));
    return meta;
}

VortexFileBatchReader::BitmapSelection::BitmapSelection(const RoaringBitmap32& bitmap,
                                                        MemoryPool* pool) {
    if (bitmap.IsEmpty()) {
        return;
    }
    begin_ = static_cast<uint32_t>(*bitmap.Min());
    end_ = static_cast<uint32_t>(*bitmap.Max()) + uint64_t{1};
    bytes_ = RoaringBitmap64(bitmap).Serialize(pool);
}

void VortexFileBatchReader::BitmapSelection::ApplyTo(vx_scan_options* options) const {
    // Vortex prunes partitions by the half-open range before applying the exact bitmap.
    options->row_range_begin = begin_;
    options->row_range_end = end_;
    options->selection.include = VX_SELECTION_INCLUDE_ROARING;
    options->selection.roaring_bitmap = vx_view{bytes_->data(), bytes_->size()};
}

VxExpressionPtr VortexFileBatchReader::RowPositionState::AppendRowIndex(
    const arrow::Schema& file_schema, const vx_expression* projection) {
    row_idx_name_ = "_row_idx";
    for (int32_t i = 0; !file_schema.GetAllFieldIndices(row_idx_name_).empty(); ++i) {
        row_idx_name_ = fmt::format("_row_idx_{}", i);
    }

    // Merge a non-nullable struct so the physical row index is the last projected field.
    const vx_view name{row_idx_name_.data(), row_idx_name_.size()};
    VxExpressionPtr row_idx(vx_expression_row_idx());
    const vx_expression* row = row_idx.get();
    VxExpressionPtr packed(vx_expression_pack(&name, &row, 1, /*is_nullable=*/false));
    const vx_expression* parts[] = {projection, packed.get()};
    return VxExpressionPtr(vx_expression_merge(parts, 2));
}

Status VortexFileBatchReader::RowPositionState::CaptureRowIndices(
    const std::shared_ptr<arrow::Array>& array) {
    if (!row_idx_name_.empty()) {
        // Capture physical row indices before AlignToReadSchema removes the hidden column.
        const auto& struct_type = checked_cast<const arrow::StructType&>(*array->type());
        const int32_t row_idx_pos = struct_type.num_fields() - 1;
        if (row_idx_pos < 0 || struct_type.field(row_idx_pos)->name() != row_idx_name_) {
            return Status::Invalid("Vortex scan did not append the row index column");
        }
        previous_batch_row_idx_ =
            checked_cast<const arrow::StructArray&>(*array).field(row_idx_pos);
    }
    return Status::OK();
}

void VortexFileBatchReader::RowPositionState::RecordBatch(uint64_t row_count) {
    previous_first_row_ = rows_emitted_;
    previous_batch_row_count_ = row_count;
    rows_emitted_ += row_count;
}

Result<uint64_t> VortexFileBatchReader::RowPositionState::GetPhysicalRowId(
    uint64_t batch_row_id) const {
    if (previous_batch_row_count_ == 0) {
        return Status::Invalid(previous_first_row_ == std::numeric_limits<uint64_t>::max()
                                   ? "no Vortex batch has been read yet"
                                   : "last Vortex batch was EOF");
    }
    if (batch_row_id >= previous_batch_row_count_) {
        return Status::Invalid(fmt::format("batch row id {} is out of range {}", batch_row_id,
                                           previous_batch_row_count_));
    }
    if (previous_batch_row_idx_ != nullptr) {
        return checked_cast<const arrow::UInt64Array&>(*previous_batch_row_idx_)
            .Value(static_cast<int64_t>(batch_row_id));
    }
    return previous_first_row_ + batch_row_id;
}

VortexFileBatchReader::VortexFileBatchReader(int32_t batch_size, uint32_t prefetch_workers,
                                             std::shared_ptr<VortexInputContext> input_context,
                                             VxSessionPtr session, VxDataSourceHandle data_source,
                                             VxScanPtr scan,
                                             const std::shared_ptr<arrow::Schema>& file_schema,
                                             uint64_t total_rows,
                                             const VortexPredicateOptions& predicate_options,
                                             const std::shared_ptr<MemoryPool>& pool,
                                             const std::shared_ptr<arrow::MemoryPool>& arrow_pool)
    : batch_size_(batch_size),
      prefetch_workers_(prefetch_workers),
      input_context_(std::move(input_context)),
      session_(std::move(session)),
      data_source_(std::move(data_source)),
      scan_(std::move(scan)),
      file_schema_(file_schema),
      total_rows_(total_rows),
      pool_(pool),
      arrow_pool_(arrow_pool),
      predicate_options_(predicate_options),
      metrics_(std::make_shared<MetricsImpl>()) {}

Result<std::unique_ptr<VortexFileBatchReader>> VortexFileBatchReader::Create(
    std::shared_ptr<VortexInputContext> input_context, uint64_t file_size,
    const std::shared_ptr<const VortexFileMeta>& meta, int32_t batch_size,
    const VortexPredicateOptions& predicate_options,
    const VortexIoCoalesceOptions& coalesce_options, uint32_t prefetch_workers,
    const std::shared_ptr<MemoryPool>& pool, const std::shared_ptr<arrow::MemoryPool>& arrow_pool) {
    VxSessionPtr session(vx_paimon_read_session_new());
    vx_error* error = nullptr;
    VxDataSourceHandle data_source =
        OpenVxCallbackDataSource(session.get(), VortexInputContext::MakeCallbacks(input_context),
                                 file_size, coalesce_options.max_gap, coalesce_options.max_size,
                                 meta ? meta->handle.get() : nullptr, &error);
    PAIMON_RETURN_NOT_OK(VortexCallbackError("open Vortex callback data source", error,
                                             input_context->GetCallbackStatus()));

    std::shared_ptr<arrow::Schema> file_schema;
    uint64_t total_rows;
    if (meta) {
        file_schema = meta->file_schema;
        total_rows = meta->total_rows;
    } else {
        VxDtypePtr dtype(vx_data_source_dtype(data_source.get()));
        PAIMON_ASSIGN_OR_RAISE(file_schema, ImportFileSchema(session.get(), dtype.get()));
        vx_estimate row_count{};
        vx_data_source_get_row_count(data_source.get(), &row_count);
        if (row_count.type == VX_ESTIMATE_UNKNOWN) {
            return Status::Invalid("Vortex data source did not report a row count");
        }
        total_rows = row_count.estimate;
    }

    // The scan is created lazily on first read (and re-created by SetReadSchema), since a Vortex
    // scan may be consumed only once.
    return std::unique_ptr<VortexFileBatchReader>(
        new VortexFileBatchReader(batch_size, prefetch_workers, std::move(input_context),
                                  std::move(session), std::move(data_source), VxScanPtr(),
                                  file_schema, total_rows, predicate_options, pool, arrow_pool));
}

VortexFileBatchReader::~VortexFileBatchReader() {
    CloseInternal();
}

Status VortexFileBatchReader::CreateScan() {
    vx_error* error = nullptr;
    // Scan in storage order: Vortex defaults to ordered=false and may emit chunks out of order,
    // which would misalign the physical row positions NextBatch assigns.
    vx_scan_options options{};
    options.ordered = true;
    VxExpressionPtr projection;
    if (read_schema_ != nullptr) {
        // TODO(jinli.zjw): Push nested field projections into Vortex. We currently select
        // whole top-level structs and drop unrequested children in AlignArrayToReadType.
        std::vector<vx_view> name_views;
        name_views.reserve(read_schema_->num_fields());
        // The schema owns these names; Vortex copies them when creating the projection.
        for (const std::shared_ptr<arrow::Field>& field : read_schema_->fields()) {
            name_views.push_back(vx_view{field->name().data(), field->name().size()});
        }
        VxExpressionPtr root(vx_expression_root());
        projection =
            VxExpressionPtr(vx_expression_select(name_views.data(), name_views.size(), root.get()));
    }
    if (pending_selection_) {
        pending_selection_->ApplyTo(&options);
    }
    PAIMON_ASSIGN_OR_RAISE(
        VxExpressionPtr filter,
        VortexPredicateConverter::Convert(predicate_filter_, file_schema_, predicate_options_));
    options.filter = filter.get();
    options.pruning_only = filter && !predicate_options_.row_filter_enabled;
    if (filter || pending_selection_) {
        projection = row_position_.AppendRowIndex(*file_schema_, projection.get());
    }
    options.projection = projection.get();
    VxScanPtr scan(vx_data_source_scan(data_source_.get(), &options, /*estimate=*/nullptr, &error));
    PAIMON_RETURN_NOT_OK(VortexFfiError("create Vortex scan", error));
    // Vortex owns the deserialized bitmap once the scan has been created.
    pending_selection_.reset();
    scan_ = std::move(scan);
    return Status::OK();
}

Result<bool> VortexFileBatchReader::OpenNextPartitionStream() {
    if (pending_selection_ && pending_selection_->IsEmpty()) {
        return false;
    }
    if (scan_ == nullptr) {
        PAIMON_RETURN_NOT_OK(CreateScan());
    }
    vx_error* error = nullptr;
    VxPartitionPtr partition(vx_scan_next_partition(scan_.get(), &error));
    PAIMON_RETURN_NOT_OK(VortexCallbackError("advance Vortex scan partition", error,
                                             input_context_->GetCallbackStatus()));
    if (partition == nullptr) {
        return false;  // Scan exhausted.
    }
    // Arrow stream export consumes the partition (even on error), so release ownership here.
    ::ArrowArrayStream stream{};
    if (vx_paimon_partition_scan_arrow(session_.get(), partition.release(),
                                       static_cast<size_t>(batch_size_), prefetch_workers_, &stream,
                                       &error) != 0) {
        return VortexFfiError("scan Vortex partition to Arrow", error);
    }
    PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(current_reader_, arrow::ImportRecordBatchReader(&stream));
    return true;
}

Result<std::shared_ptr<arrow::Array>> VortexFileBatchReader::ReadNextArray() {
    while (true) {
        if (current_reader_ == nullptr) {
            PAIMON_ASSIGN_OR_RAISE(bool opened, OpenNextPartitionStream());
            if (!opened) {
                return std::shared_ptr<arrow::Array>();  // End of scan.
            }
        }
        std::shared_ptr<arrow::RecordBatch> batch;
        const arrow::Status status = current_reader_->ReadNext(&batch);
        if (!status.ok()) {
            // Prefer the original filesystem error over the Arrow stream's error wrapper.
            Status callback_status = input_context_->GetCallbackStatus();
            current_reader_.reset();
            if (!callback_status.ok()) {
                return callback_status.WithMessage("read Vortex batch", ": ",
                                                   callback_status.message());
            }
            return Status::IOError("Vortex Arrow stream error: ", status.message());
        }
        if (batch == nullptr) {
            current_reader_.reset();  // Partition exhausted; try the next one.
            continue;
        }
        if (batch->num_rows() == 0) {
            continue;  // Skip empty batches.
        }
        PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(std::shared_ptr<arrow::Array> array,
                                          batch->ToStructArray());
        return array;
    }
}

Result<std::shared_ptr<arrow::Array>> VortexFileBatchReader::AlignToReadSchema(
    const std::shared_ptr<arrow::Array>& array) const {
    if (read_schema_ == nullptr) {
        return array;
    }
    std::shared_ptr<arrow::DataType> read_type = arrow::struct_(read_schema_->fields());
    // Vortex reports the file's zone and paimon asks for the reader's; the instants are the same.
    return NestedProjectionUtils::AlignArrayToReadType(
        NestedProjectionUtils::AlignTimestampTimezones(array, read_type), read_type,
        arrow_pool_.get());
}

Result<BatchReader::ReadBatch> VortexFileBatchReader::NextBatch() {
    if (closed_) {
        return Status::Invalid("Vortex reader is closed");
    }
    if (current_batch_ == nullptr || current_batch_offset_ == current_batch_->length()) {
        PAIMON_ASSIGN_OR_RAISE(current_batch_, ReadNextArray());
        current_batch_offset_ = 0;
    }
    if (current_batch_ == nullptr) {
        row_position_.SetEof();
        return BatchReader::MakeEofBatch();
    }

    const int64_t row_count =
        std::min<int64_t>(batch_size_, current_batch_->length() - current_batch_offset_);
    std::shared_ptr<arrow::Array> sliced_array =
        current_batch_->Slice(current_batch_offset_, row_count);
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::Array> normalized_array,
                           ArrowUtils::NormalizeArrayOffsets(sliced_array, arrow_pool_.get()));
    PAIMON_RETURN_NOT_OK(row_position_.CaptureRowIndices(normalized_array));
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::Array> projected_array,
                           AlignToReadSchema(normalized_array));

    row_position_.RecordBatch(static_cast<uint64_t>(row_count));
    current_batch_offset_ += row_count;

    auto ffi_array = std::make_unique<::ArrowArray>();
    auto ffi_schema = std::make_unique<::ArrowSchema>();
    PAIMON_RETURN_NOT_OK_FROM_ARROW(
        arrow::ExportArray(*projected_array, ffi_array.get(), ffi_schema.get()));
    PAIMON_RETURN_NOT_OK(AddArrowArrayLifetime(ffi_array.get(), ffi_schema.get(), arrow_pool_));
    return std::make_pair(std::move(ffi_array), std::move(ffi_schema));
}

Result<std::unique_ptr<::ArrowSchema>> VortexFileBatchReader::GetFileSchema() const {
    auto schema = std::make_unique<::ArrowSchema>();
    PAIMON_RETURN_NOT_OK_FROM_ARROW(arrow::ExportSchema(*file_schema_, schema.get()));
    return schema;
}

Status VortexFileBatchReader::SetReadSchema(
    ::ArrowSchema* read_schema, const std::shared_ptr<Predicate>& predicate,
    const std::optional<RoaringBitmap32>& selection_bitmap) {
    if (closed_) {
        return Status::Invalid("Vortex reader is closed");
    }
    if (read_schema == nullptr) {
        return Status::Invalid("Vortex read schema is nullptr");
    }
    // Leave the active scan and its row mapping unchanged if validation or import fails.
    PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(std::shared_ptr<arrow::Schema> imported_read_schema,
                                      arrow::ImportSchema(read_schema));
    PAIMON_RETURN_NOT_OK(GeospatialType::ValidateFileFormat(*imported_read_schema, "vortex"));
    PAIMON_RETURN_NOT_OK(
        ArrowSchemaValidator::ValidateNoRedundantFields(imported_read_schema->fields()));
    PAIMON_RETURN_NOT_OK(ValidateReadFieldReferences(
        arrow::struct_(file_schema_->fields()), arrow::struct_(imported_read_schema->fields())));
    // Recreate the single-use scan on the next read with the new projection and predicates.
    read_schema_ = std::move(imported_read_schema);
    predicate_filter_ = std::dynamic_pointer_cast<PredicateFilter>(predicate);
    if (selection_bitmap) {
        pending_selection_.emplace(*selection_bitmap, pool_.get());
    } else {
        pending_selection_.reset();
    }
    current_reader_.reset();
    current_batch_.reset();
    current_batch_offset_ = 0;
    scan_.reset();
    input_context_->ClearCallbackStatus();
    row_position_.Reset();
    return Status::OK();
}

Result<uint64_t> VortexFileBatchReader::GetPreviousBatchFileRowId(uint64_t batch_row_id) const {
    return row_position_.GetPhysicalRowId(batch_row_id);
}

Result<uint64_t> VortexFileBatchReader::GetNumberOfRows() const {
    return total_rows_;
}

std::shared_ptr<Metrics> VortexFileBatchReader::GetReaderMetrics() const {
    return metrics_;
}

void VortexFileBatchReader::Close() {
    CloseInternal();
}

void VortexFileBatchReader::CloseInternal() {
    if (closed_) {
        return;
    }
    // Release in dependency order: the Arrow stream needs the session alive, and the scan borrows
    // the data source, which reads through the input context.
    current_reader_.reset();
    current_batch_.reset();
    scan_.reset();
    pending_selection_.reset();
    row_position_.Reset();
    data_source_.reset();
    session_.reset();
    input_context_.reset();
    closed_ = true;
}

}  // namespace paimon::vortex
