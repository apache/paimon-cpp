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

#include "paimon/format/vortex/vortex_format_writer.h"

#include <utility>

#include "arrow/array/array_nested.h"
#include "arrow/array/data.h"
#include "arrow/c/bridge.h"
#include "arrow/c/helpers.h"
#include "arrow/compute/api.h"
#include "arrow/memory_pool.h"
#include "arrow/scalar.h"
#include "arrow/type.h"
#include "arrow/util/byte_size.h"
#include "paimon/common/metrics/metrics_impl.h"
#include "paimon/common/utils/arrow/arrow_utils.h"
#include "paimon/common/utils/arrow/mem_utils.h"
#include "paimon/common/utils/arrow/status_utils.h"
#include "paimon/common/utils/arrow/vector_utils.h"
#include "paimon/common/utils/checked_cast.h"
#include "paimon/common/utils/scope_guard.h"
#include "paimon/core/schema/schema_validation.h"
#include "paimon/format/vortex/vortex_ffi_util.h"
#include "paimon/fs/file_system.h"

namespace paimon::vortex {
namespace {

constexpr double COMPRESSION_RATIO = 0.25;

struct BatchLifetime {
    VxUniquePtr<const vx_callback_sink_lifetime, vx_callback_sink_lifetime_free> sink_lifetime;
    std::shared_ptr<arrow::MemoryPool> pool;
};

// Match Java's UTC LTZ storage without changing the epoch values or timestamp units.
std::shared_ptr<arrow::DataType> NormalizeTimestampTimezones(
    const std::shared_ptr<arrow::DataType>& type) {
    if (type->id() == arrow::Type::TIMESTAMP) {
        const auto& timestamp = checked_cast<const arrow::TimestampType&>(*type);
        return timestamp.timezone().empty() || timestamp.timezone() == "UTC"
                   ? type
                   : arrow::timestamp(timestamp.unit(), "UTC");
    }
    if (type->id() != arrow::Type::STRUCT && type->id() != arrow::Type::LIST &&
        type->id() != arrow::Type::FIXED_SIZE_LIST) {
        return type;
    }
    arrow::FieldVector fields = type->fields();
    bool changed = false;
    for (auto& field : fields) {
        std::shared_ptr<arrow::DataType> normalized = NormalizeTimestampTimezones(field->type());
        if (normalized != field->type()) {
            field = field->WithType(normalized);
            changed = true;
        }
    }
    if (!changed) {
        return type;
    }
    switch (type->id()) {
        case arrow::Type::STRUCT:
            return arrow::struct_(fields);
        case arrow::Type::LIST:
            return arrow::list(fields[0]);
        default:
            return arrow::fixed_size_list(
                fields[0], checked_cast<const arrow::FixedSizeListType&>(*type).list_size());
    }
}

Status ValidateVisibleVectorElements(const std::shared_ptr<arrow::Array>& array,
                                     arrow::MemoryPool* pool) {
    if (!VectorUtils::ContainsVectorType(array->type())) {
        return Status::OK();
    }
    switch (array->type_id()) {
        case arrow::Type::STRUCT: {
            const auto& rows = checked_cast<const arrow::StructArray&>(*array);
            PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(arrow::ArrayVector fields, rows.Flatten(pool));
            for (const auto& field : fields) {
                PAIMON_RETURN_NOT_OK(ValidateVisibleVectorElements(field, pool));
            }
            return Status::OK();
        }
        case arrow::Type::LIST: {
            const auto& list = checked_cast<const arrow::ListArray&>(*array);
            PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(std::shared_ptr<arrow::Array> values,
                                              list.Flatten(pool));
            return ValidateVisibleVectorElements(values, pool);
        }
        case arrow::Type::FIXED_SIZE_LIST: {
            const auto& list = checked_cast<const arrow::FixedSizeListArray&>(*array);
            if (!array->type()->field(0)->nullable()) {
                PAIMON_RETURN_NOT_OK(VectorUtils::ValidateVectorElements(list));
            }
            if (!VectorUtils::ContainsVectorType(list.value_type())) {
                return Status::OK();
            }
            PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(std::shared_ptr<arrow::Array> values,
                                              list.Flatten(pool));
            return ValidateVisibleVectorElements(values, pool);
        }
        default:
            return Status::OK();
    }
}

Result<std::shared_ptr<arrow::ArrayData>> NormalizeVectorNullElements(
    const std::shared_ptr<arrow::ArrayData>& data, arrow::compute::ExecContext* context) {
    std::shared_ptr<arrow::ArrayData> normalized = data;
    for (size_t i = 0; i < data->child_data.size(); ++i) {
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::ArrayData> child,
                               NormalizeVectorNullElements(data->child_data[i], context));
        if (data->type->id() == arrow::Type::FIXED_SIZE_LIST && !data->type->field(0)->nullable() &&
            child->GetNullCount() != 0) {
            // Null VECTORs or ancestors may own null slots. Vortex imports these masked slots too.
            PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(std::shared_ptr<arrow::Scalar> zero,
                                              arrow::MakeScalar(child->type, 0));
            PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(
                arrow::Datum filled,
                arrow::compute::CallFunction("coalesce", {arrow::MakeArray(child), zero}, context));
            child = filled.make_array()->data();
        }
        if (child != data->child_data[i]) {
            if (normalized == data) {
                normalized = data->Copy();
            }
            normalized->child_data[i] = child;
        }
    }
    return normalized;
}

}  // namespace

VortexFormatWriter::VortexFormatWriter(std::shared_ptr<OutputStream> output,
                                       std::shared_ptr<arrow::Schema> schema, VxSessionPtr session,
                                       std::shared_ptr<VortexOutputContext> output_context,
                                       std::shared_ptr<arrow::MemoryPool> arrow_pool)
    : output_(std::move(output)),
      schema_(std::move(schema)),
      arrow_pool_(std::move(arrow_pool)),
      session_(std::move(session)),
      output_context_(std::move(output_context)),
      metrics_(std::make_shared<MetricsImpl>()) {}

Result<std::unique_ptr<VortexFormatWriter>> VortexFormatWriter::Create(
    const std::shared_ptr<OutputStream>& output, const std::shared_ptr<arrow::Schema>& schema,
    const VortexWriteOptions& options, const std::shared_ptr<arrow::MemoryPool>& arrow_pool) {
    if (output == nullptr || schema == nullptr || arrow_pool == nullptr) {
        return Status::Invalid("Vortex writer requires non-null output, schema and arrow pool");
    }
    PAIMON_RETURN_NOT_OK(SchemaValidation::ValidateVortexArrowSchema(schema));
    arrow::FieldVector fields = schema->fields();
    for (auto& field : fields) {
        field = field->WithType(NormalizeTimestampTimezones(field->type()));
    }
    const auto write_schema = arrow::schema(std::move(fields), schema->metadata());
    VxSessionPtr session(vx_session_new());
    vx_error* error = nullptr;
    if (vx_session_enable_edition(
            session.get(), vx_view{options.edition.data(), options.edition.size()}, &error) != 0) {
        return VortexFfiError("configure Vortex write edition", error);
    }
    ::ArrowSchema ffi_schema = {};
    PAIMON_RETURN_NOT_OK_FROM_ARROW(arrow::ExportSchema(*write_schema, &ffi_schema));
    // vx_dtype_from_arrow_schema consumes ffi_schema on both success and failure.
    VxDtypePtr dtype(vx_dtype_from_arrow_schema(session.get(), &ffi_schema, &error));
    PAIMON_RETURN_NOT_OK(VortexFfiError("convert Arrow schema to Vortex dtype", error));
    auto writer = std::unique_ptr<VortexFormatWriter>(
        new VortexFormatWriter(output, write_schema, std::move(session),
                               std::make_shared<VortexOutputContext>(output), arrow_pool));
    writer->sink_.reset(vx_callback_sink_open(
        writer->session_.get(), VortexOutputContext::MakeCallbacks(writer->output_context_),
        dtype.get(), options.worker_threads, options.columns.data(), options.columns.size(),
        &error));
    PAIMON_RETURN_NOT_OK(VortexCallbackError("open Vortex callback sink", error,
                                             writer->output_context_->GetCallbackStatus()));
    writer->batch_lifetime_ = std::make_shared<BatchLifetime>(
        BatchLifetime{VxUniquePtr<const vx_callback_sink_lifetime, vx_callback_sink_lifetime_free>(
                          vx_callback_sink_retain(writer->sink_.get())),
                      arrow_pool});
    return writer;
}

VortexFormatWriter::~VortexFormatWriter() {
    if (sink_ != nullptr) {
        // Not finished: abort so Vortex drops the sink without a footer; the caller discards the
        // partial output.
        output_context_->MarkAborted();
        batch_lifetime_.reset();
        sink_.reset();
    }
}

Status VortexFormatWriter::AddBatch(::ArrowArray* batch) {
    if (batch == nullptr) {
        return Status::Invalid("Vortex writer batch is nullptr");
    }
    if (finished_ || sink_ == nullptr) {
        return Status::Invalid("cannot add a batch after Vortex writer is finished");
    }
    // arrow-rs rejects sliced arrays at any nesting level with an assertion that aborts, and a
    // sliced child hides inside an offset-0 batch, so rebase every batch to offset 0 first.
    ::ArrowArray rebased_batch{};
    PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(std::shared_ptr<arrow::Array> imported,
                                      arrow::ImportArray(batch, arrow::struct_(schema_->fields())));
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::Array> normalized,
                           ArrowUtils::NormalizeArrayOffsets(imported, arrow_pool_.get()));
    PAIMON_RETURN_NOT_OK(ValidateVisibleVectorElements(normalized, arrow_pool_.get()));
    arrow::compute::ExecContext context(arrow_pool_.get());
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::ArrayData> normalized_data,
                           NormalizeVectorNullElements(normalized->data(), &context));
    normalized = arrow::MakeArray(normalized_data);
    PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(int64_t batch_bytes,
                                      arrow::util::ReferencedBufferSize(*normalized));
    ::ArrowSchema ffi_schema{};
    ScopeGuard release([&]() {
        ArrowArrayRelease(&rebased_batch);
        ArrowSchemaRelease(&ffi_schema);
    });
    PAIMON_RETURN_NOT_OK_FROM_ARROW(arrow::ExportArray(*normalized, &rebased_batch));
    PAIMON_RETURN_NOT_OK_FROM_ARROW(arrow::ExportSchema(*schema_, &ffi_schema));
    PAIMON_RETURN_NOT_OK(AddArrowArrayLifetime(&rebased_batch, &ffi_schema, batch_lifetime_));
    vx_error* error = nullptr;
    // vx_array_from_arrow consumes both C Data handles, even on failure.
    release.Release();
    VxArrayPtr array(vx_array_from_arrow(session_.get(), &rebased_batch, &ffi_schema,
                                         /*nullable=*/false, &error));
    PAIMON_RETURN_NOT_OK(VortexFfiError("convert Arrow batch to Vortex array", error));
    vx_callback_sink_push(sink_.get(), array.get(), &error);
    PAIMON_RETURN_NOT_OK(VortexCallbackError("push batch to Vortex sink", error,
                                             output_context_->GetCallbackStatus()));
    ffi_bytes_ += batch_bytes;
    return Status::OK();
}

Status VortexFormatWriter::Flush() {
    // Vortex drains and flushes when the sink closes in Finish(); nothing to do mid-write.
    return Status::OK();
}

Status VortexFormatWriter::Finish() {
    if (finished_) {
        return Status::OK();
    }
    if (sink_ == nullptr) {
        return Status::Invalid("Vortex writer sink is not open");
    }
    batch_lifetime_.reset();
    vx_error* error = nullptr;
    vx_callback_sink_close(sink_.release(), &error);
    PAIMON_RETURN_NOT_OK(
        VortexCallbackError("close Vortex writer", error, output_context_->GetCallbackStatus()));
    finished_ = true;
    return Status::OK();
}

Result<bool> VortexFormatWriter::ReachTargetSize(bool suggested_check, int64_t target_size) const {
    if (!suggested_check || output_context_ == nullptr) {
        return false;
    }
    // Match Java's estimate: background writes may still be buffered when rolling is checked.
    return static_cast<int64_t>(ffi_bytes_ * COMPRESSION_RATIO) >= target_size;
}

std::shared_ptr<Metrics> VortexFormatWriter::GetWriterMetrics() const {
    return metrics_;
}

Status VortexFormatWriter::AddMetadata(const std::map<std::string, std::string>& metadata) {
    (void)metadata;
    return Status::NotImplemented("Vortex writer metadata is not supported");
}

}  // namespace paimon::vortex
