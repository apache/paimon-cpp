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
#include "paimon/common/utils/arrow/arrow_utils.h"
#include "paimon/common/utils/arrow/mem_utils.h"
#include "paimon/common/utils/arrow/status_utils.h"
#include "paimon/common/utils/checked_cast.h"
#include "paimon/common/utils/math.h"
#include "paimon/core/schema/arrow_schema_validator.h"
#include "paimon/core/utils/nested_projection_utils.h"
#include "paimon/format/vortex/vortex_ffi_util.h"
#include "paimon/format/vortex/vortex_predicate_converter.h"
#include "paimon/fs/file_system.h"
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

}  // namespace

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

// Shared by scans of the same immutable file. The data source owns the I/O callbacks.
struct VortexFileSource final : public CacheValue {
    explicit VortexFileSource(int64_t weight) : CacheValue(CacheCallback(), weight) {}

    bool operator==(const CacheValue& other) const override {
        return this == &other;
    }

    std::shared_ptr<InputStream> input;
    VortexIoCoalesceOptions coalesce_options;
    VxSessionPtr session;
    VxDataSourcePtr data_source;
    std::shared_ptr<arrow::Schema> schema;
    uint64_t total_rows;
};

namespace {

Result<std::shared_ptr<CacheKey>> MakeSourceCacheKey(const InputStream& input,
                                                     const VortexIoCoalesceOptions& options) {
    PAIMON_ASSIGN_OR_RAISE(std::string uri, input.GetUri());
    if (uri.empty()) {
        return Status::Invalid("Vortex reader cache requires a non-empty input URI");
    }
    // The source captures the coalescing options at open. Projection and bitmap belong to scans.
    return CacheKey::ForKind(fmt::format("{}:{}:{}", options.max_gap, options.max_size, uri), -1,
                             -1, CacheKind::DATA_FILE_SOURCE);
}

Result<std::shared_ptr<VortexFileSource>> OpenSource(
    const std::shared_ptr<InputStream>& input, const VortexIoCoalesceOptions& coalesce_options) {
    PAIMON_ASSIGN_OR_RAISE(int64_t signed_length, input->Length());
    PAIMON_RETURN_NOT_OK(ValidateValueNonNegative(signed_length, "Vortex input length"));
    auto length = static_cast<uint64_t>(signed_length);
    auto input_context = std::make_shared<VortexInputContext>(input);

    VxSessionPtr session(vx_paimon_read_session_new());
    vx_error* error = nullptr;
    size_t footer_bytes = 0;
    VxDataSourcePtr data_source(vx_data_source_new_callback_with_coalesce(
        session.get(), VortexInputContext::MakeCallbacks(input_context), length,
        coalesce_options.max_gap, coalesce_options.max_size, &footer_bytes, &error));
    PAIMON_RETURN_NOT_OK(VortexFfiError("open Vortex callback data source", error));

    // The data source dtype is available without consuming a scan.
    VxDtypePtr dtype(vx_data_source_dtype(data_source.get()));
    ::ArrowSchema ffi_schema = {};
    if (vx_dtype_to_arrow_schema(session.get(), dtype.get(), &ffi_schema, &error) != 0) {
        return VortexFfiError("convert Vortex dtype to Arrow schema", error);
    }
    PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(std::shared_ptr<arrow::Schema> file_schema,
                                      arrow::ImportSchema(&ffi_schema));

    vx_estimate row_count{};
    vx_data_source_get_row_count(data_source.get(), &row_count);
    if (row_count.type == VX_ESTIMATE_UNKNOWN) {
        return Status::Invalid("Vortex data source did not report a row count");
    }
    const int64_t weight = sizeof(VortexFileSource) +
                           std::min<uint64_t>(footer_bytes, std::numeric_limits<int64_t>::max() -
                                                                sizeof(VortexFileSource));
    auto source = std::make_shared<VortexFileSource>(weight);
    source->input = input;
    source->coalesce_options = coalesce_options;
    source->session = std::move(session);
    source->data_source = std::move(data_source);
    source->schema = std::move(file_schema);
    source->total_rows = row_count.estimate;
    return source;
}

Result<std::shared_ptr<VortexFileSource>> GetOrOpenSource(const std::shared_ptr<InputStream>& input,
                                                          const VortexIoCoalesceOptions& options,
                                                          const std::shared_ptr<Cache>& cache) {
    if (!cache) {
        return OpenSource(input, options);
    }
    auto key = MakeSourceCacheKey(*input, options);
    if (!key.ok()) {
        // Streams without an immutable file URI can still be scanned directly.
        return OpenSource(input, options);
    }
    auto value = cache->Get(
        key.value(), [](const std::shared_ptr<CacheKey>&) -> Result<std::shared_ptr<CacheValue>> {
            // Get only inserts when its supplier succeeds.
            return Status::NotExist("Vortex file source is not cached");
        });
    if (!value.ok() && !value.status().IsNotExist()) {
        return value.status();
    }
    if (!value.ok() || !value.value()) {
        return OpenSource(input, options);
    }
    auto source = std::dynamic_pointer_cast<VortexFileSource>(value.value());
    if (!source) {
        return Status::Invalid("Vortex reader cache returned an invalid value type");
    }
    return source;
}

}  // namespace

Result<ReaderCacheEntry> GetReaderCacheEntry(const FileBatchReader& reader) {
    const auto* vortex = dynamic_cast<const VortexFileBatchReader*>(&reader);
    if (!vortex || !vortex->source_) {
        return Status::Invalid("GetReaderCacheEntry requires an open Vortex reader");
    }
    const auto& source = vortex->source_;
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<CacheKey> key,
                           MakeSourceCacheKey(*source->input, source->coalesce_options));
    return ReaderCacheEntry{std::move(key), source};
}

VortexFileBatchReader::VortexFileBatchReader(std::shared_ptr<VortexFileSource> source,
                                             int32_t batch_size, uint32_t prefetch_workers,
                                             const VortexPredicateOptions& predicate_options,
                                             const std::shared_ptr<MemoryPool>& pool,
                                             const std::shared_ptr<arrow::MemoryPool>& arrow_pool)
    : source_(std::move(source)),
      batch_size_(batch_size),
      prefetch_workers_(prefetch_workers),
      file_schema_(source_->schema),
      total_rows_(source_->total_rows),
      pool_(pool),
      arrow_pool_(arrow_pool),
      predicate_options_(predicate_options),
      metrics_(std::make_shared<MetricsImpl>()) {}

Result<std::unique_ptr<VortexFileBatchReader>> VortexFileBatchReader::Create(
    const std::shared_ptr<InputStream>& input, int32_t batch_size,
    const VortexPredicateOptions& predicate_options,
    const VortexIoCoalesceOptions& coalesce_options, uint32_t prefetch_workers,
    const std::shared_ptr<Cache>& cache, const std::shared_ptr<MemoryPool>& pool,
    const std::shared_ptr<arrow::MemoryPool>& arrow_pool) {
    if (input == nullptr || pool == nullptr || arrow_pool == nullptr || batch_size <= 0) {
        return Status::Invalid(
            "Vortex reader requires non-null input and memory pools, and positive batch size");
    }
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<VortexFileSource> source,
                           GetOrOpenSource(input, coalesce_options, cache));
    return std::unique_ptr<VortexFileBatchReader>(new VortexFileBatchReader(
        std::move(source), batch_size, prefetch_workers, predicate_options, pool, arrow_pool));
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
    if (selection_bytes_) {
        options.selection.include = VX_SELECTION_INCLUDE_ROARING;
        options.selection.roaring_bitmap =
            vx_view{selection_bytes_->data(), selection_bytes_->size()};
    }
    PAIMON_ASSIGN_OR_RAISE(
        VxExpressionPtr filter,
        VortexPredicateConverter::Convert(predicate_filter_, file_schema_, predicate_options_));
    options.filter = filter.get();
    if (filter || selection_bytes_) {
        projection = row_position_.AppendRowIndex(*file_schema_, projection.get());
    }
    options.projection = projection.get();
    VxScanPtr scan(
        vx_data_source_scan(source_->data_source.get(), &options, /*estimate=*/nullptr, &error));
    PAIMON_RETURN_NOT_OK(VortexFfiError("create Vortex scan", error));
    // Vortex owns the deserialized bitmap once the scan has been created.
    selection_bytes_.reset();
    scan_ = std::move(scan);
    return Status::OK();
}

Result<bool> VortexFileBatchReader::OpenNextPartitionStream() {
    if (empty_selection_) {
        return false;
    }
    if (scan_ == nullptr) {
        PAIMON_RETURN_NOT_OK(CreateScan());
    }
    vx_error* error = nullptr;
    VxPartitionPtr partition(vx_scan_next_partition(scan_.get(), &error));
    PAIMON_RETURN_NOT_OK(VortexFfiError("advance Vortex scan partition", error));
    if (partition == nullptr) {
        return false;  // Scan exhausted.
    }
    // Arrow stream export consumes the partition (even on error), so release ownership here.
    ::ArrowArrayStream stream{};
    if (vx_paimon_partition_scan_arrow(source_->session.get(), partition.release(),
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
            current_reader_.reset();
            return Status::Invalid("Vortex Arrow stream error: ", status.message());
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
    PAIMON_RETURN_NOT_OK(
        ArrowSchemaValidator::ValidateNoRedundantFields(imported_read_schema->fields()));
    PAIMON_RETURN_NOT_OK(ValidateReadFieldReferences(
        arrow::struct_(file_schema_->fields()), arrow::struct_(imported_read_schema->fields())));
    // Recreate the single-use scan on the next read with the new projection and predicates.
    read_schema_ = std::move(imported_read_schema);
    predicate_filter_ = std::dynamic_pointer_cast<PredicateFilter>(predicate);
    empty_selection_ = selection_bitmap && selection_bitmap->IsEmpty();
    selection_bytes_.reset();
    if (selection_bitmap && !empty_selection_) {
        // Vortex expects a serialized Roaring64 bitmap.
        selection_bytes_ = RoaringBitmap64(*selection_bitmap).Serialize(pool_.get());
    }
    current_reader_.reset();
    current_batch_.reset();
    current_batch_offset_ = 0;
    scan_.reset();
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
    selection_bytes_.reset();
    row_position_.Reset();
    source_.reset();
    closed_ = true;
}

}  // namespace paimon::vortex
