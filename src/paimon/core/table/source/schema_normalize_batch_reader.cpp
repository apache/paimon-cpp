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
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include "paimon/core/table/source/schema_normalize_batch_reader.h"

#include <string_view>
#include <utility>
#include <vector>

#include "arrow/array.h"
#include "arrow/c/abi.h"
#include "arrow/c/bridge.h"
#include "arrow/c/helpers.h"
#include "arrow/type.h"
#include "arrow/util/bitmap_ops.h"
#include "arrow/util/key_value_metadata.h"
#include "paimon/common/reader/reader_utils.h"
#include "paimon/common/table/special_fields.h"
#include "paimon/common/types/data_field.h"
#include "paimon/common/utils/arrow/arrow_utils.h"
#include "paimon/common/utils/arrow/status_utils.h"
#include "paimon/common/utils/checked_cast.h"
#include "paimon/common/utils/scope_guard.h"
#include "paimon/utils/roaring_bitmap32.h"

namespace paimon {
namespace {

constexpr std::string_view kParquetMetadataPrefix = "PARQUET:";

bool IsPhysicalMetadataKey(std::string_view key) {
    return key == ArrowUtils::kArrowSchemaMetadataKey || key.starts_with(kParquetMetadataPrefix);
}

std::shared_ptr<const arrow::KeyValueMetadata> StripPhysicalMetadata(
    const std::shared_ptr<const arrow::KeyValueMetadata>& metadata) {
    if (!metadata || metadata->size() == 0) {
        return nullptr;
    }
    bool needs_strip = false;
    for (int64_t i = 0; i < metadata->size(); ++i) {
        if (IsPhysicalMetadataKey(metadata->key(i))) {
            needs_strip = true;
            break;
        }
    }
    if (!needs_strip) {
        return metadata;
    }
    std::vector<std::string> keys;
    std::vector<std::string> values;
    keys.reserve(static_cast<size_t>(metadata->size()));
    values.reserve(static_cast<size_t>(metadata->size()));
    for (int64_t i = 0; i < metadata->size(); ++i) {
        if (!IsPhysicalMetadataKey(metadata->key(i))) {
            keys.push_back(metadata->key(i));
            values.push_back(metadata->value(i));
        }
    }
    return keys.empty() ? nullptr : arrow::key_value_metadata(std::move(keys), std::move(values));
}

std::shared_ptr<arrow::Field> StripFieldPhysicalMetadata(
    const std::shared_ptr<arrow::Field>& field) {
    auto clean_meta = StripPhysicalMetadata(field->metadata());
    const auto& type = field->type();
    std::shared_ptr<arrow::DataType> clean_type = type;
    if (type->id() == arrow::Type::STRUCT) {
        arrow::FieldVector children;
        children.reserve(type->num_fields());
        for (const auto& child : type->fields()) {
            children.push_back(StripFieldPhysicalMetadata(child));
        }
        clean_type = arrow::struct_(std::move(children));
    } else if (type->id() == arrow::Type::LIST) {
        clean_type = arrow::list(StripFieldPhysicalMetadata(type->field(0)));
    } else if (type->id() == arrow::Type::LARGE_LIST) {
        clean_type = arrow::large_list(StripFieldPhysicalMetadata(type->field(0)));
    } else if (type->id() == arrow::Type::FIXED_SIZE_LIST) {
        const auto& fsl = checked_cast<const arrow::FixedSizeListType&>(*type);
        clean_type =
            arrow::fixed_size_list(StripFieldPhysicalMetadata(type->field(0)), fsl.list_size());
    } else if (type->id() == arrow::Type::MAP) {
        const auto& mt = checked_cast<const arrow::MapType&>(*type);
        // Arrow MapType fingerprint ignores key->nullable(), so force both entries and key
        // non-nullable up front via MapType::Make().
        auto entries = arrow::field(
            mt.value_field()->name(),
            arrow::struct_({StripFieldPhysicalMetadata(mt.key_field())->WithNullable(false),
                            StripFieldPhysicalMetadata(mt.item_field())}),
            /*nullable=*/false, StripPhysicalMetadata(mt.value_field()->metadata()));
        auto map_res = arrow::MapType::Make(std::move(entries), mt.keys_sorted());
        if (map_res.ok()) {
            clean_type = std::move(map_res).ValueOrDie();
        }
    }
    return arrow::field(field->name(), std::move(clean_type), field->nullable(),
                        std::move(clean_meta));
}

Result<std::shared_ptr<arrow::Field>> NormalizeField(const std::shared_ptr<arrow::Field>& src_field,
                                                     const std::shared_ptr<arrow::Field>& target,
                                                     bool is_root, bool force_non_nullable,
                                                     bool* needs_null_check) {
    const bool is_dynamic_score =
        is_root && !target &&
        SpecialFields::ParseIndexScoreFieldName(src_field->name()).has_value();
    const bool out_nullable = force_non_nullable ? false
                              : target           ? target->nullable()
                              : is_dynamic_score ? true
                                                 : src_field->nullable();
    if (src_field->nullable() && !out_nullable) {
        *needs_null_check = true;
    }
    const std::string& out_name = target ? target->name() : src_field->name();
    const auto& src_type = src_field->type();

    std::shared_ptr<arrow::DataType> out_type = src_type;
    // Preserve DictionaryType (index/value/ordered) and leaf physical types (e.g. inline BLOB
    // LARGE_BINARY) verbatim without decoding or rewriting.
    if (src_type->id() == arrow::Type::STRUCT) {
        const auto& src_st = checked_cast<const arrow::StructType&>(*src_type);
        const auto* target_st = (target && target->type()->id() == arrow::Type::STRUCT)
                                    ? checked_cast<const arrow::StructType*>(target->type().get())
                                    : nullptr;
        arrow::FieldVector children;
        children.reserve(src_st.num_fields());
        for (int32_t i = 0; i < src_st.num_fields(); ++i) {
            const auto& child = src_st.field(i);
            auto child_target = target_st ? target_st->GetFieldByName(child->name()) : nullptr;
            PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::Field> norm_child,
                                   NormalizeField(child, child_target, /*is_root=*/false,
                                                  /*force_non_nullable=*/false, needs_null_check));
            children.push_back(std::move(norm_child));
        }
        out_type = arrow::struct_(std::move(children));
    } else if (src_type->id() == arrow::Type::LIST || src_type->id() == arrow::Type::LARGE_LIST ||
               src_type->id() == arrow::Type::FIXED_SIZE_LIST) {
        auto elem_target =
            (target && target->type()->id() == src_type->id()) ? target->type()->field(0) : nullptr;
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::Field> norm_elem,
                               NormalizeField(src_type->field(0), elem_target, /*is_root=*/false,
                                              /*force_non_nullable=*/false, needs_null_check));
        if (src_type->id() == arrow::Type::LIST) {
            out_type = arrow::list(std::move(norm_elem));
        } else if (src_type->id() == arrow::Type::LARGE_LIST) {
            out_type = arrow::large_list(std::move(norm_elem));
        } else {
            out_type = arrow::fixed_size_list(
                std::move(norm_elem),
                checked_cast<const arrow::FixedSizeListType&>(*src_type).list_size());
        }
    } else if (src_type->id() == arrow::Type::MAP) {
        const auto& src_mt = checked_cast<const arrow::MapType&>(*src_type);
        const auto* target_mt = (target && target->type()->id() == arrow::Type::MAP)
                                    ? checked_cast<const arrow::MapType*>(target->type().get())
                                    : nullptr;
        if (src_mt.value_field()->nullable()) {
            *needs_null_check = true;
        }
        PAIMON_ASSIGN_OR_RAISE(
            std::shared_ptr<arrow::Field> norm_key,
            NormalizeField(src_mt.key_field(), target_mt ? target_mt->key_field() : nullptr,
                           /*is_root=*/false, /*force_non_nullable=*/true, needs_null_check));
        PAIMON_ASSIGN_OR_RAISE(
            std::shared_ptr<arrow::Field> norm_item,
            NormalizeField(src_mt.item_field(), target_mt ? target_mt->item_field() : nullptr,
                           /*is_root=*/false, /*force_non_nullable=*/false, needs_null_check));
        const std::string& entries_name =
            target_mt ? target_mt->value_field()->name() : src_mt.value_field()->name();
        auto entries_meta = target_mt ? target_mt->value_field()->metadata()
                                      : StripPhysicalMetadata(src_mt.value_field()->metadata());
        auto entries_field =
            arrow::field(entries_name, arrow::struct_({std::move(norm_key), std::move(norm_item)}),
                         /*nullable=*/false, std::move(entries_meta));
        const bool keys_sorted =
            target_mt ? (src_mt.keys_sorted() && target_mt->keys_sorted()) : src_mt.keys_sorted();
        PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(
            out_type, arrow::MapType::Make(std::move(entries_field), keys_sorted));
    }

    if (target) {
        if (out_type->Equals(*target->type(), /*check_metadata=*/true) &&
            out_nullable == target->nullable()) {
            return target;
        }
        return target->WithType(std::move(out_type))->WithNullable(out_nullable);
    }
    auto out_meta = is_dynamic_score ? nullptr : StripPhysicalMetadata(src_field->metadata());
    return arrow::field(out_name, std::move(out_type), out_nullable, std::move(out_meta));
}

bool HasPhysicalNulls(const ArrowArray& array) {
    if (array.null_count > 0) {
        return true;
    }
    if (array.null_count == -1 && array.length > 0 && array.n_buffers >= 1 &&
        array.buffers != nullptr && array.buffers[0] != nullptr) {
        return arrow::internal::CountSetBits(static_cast<const uint8_t*>(array.buffers[0]),
                                             array.offset, array.length) != array.length;
    }
    return false;
}

// Guard against Arrow MapArray::SetData() aborting via ARROW_CHECK_OK when importing a raw C
// ArrowArray whose MAP entries or keys carry nulls.
Status ValidateMapInvariants(const arrow::DataType& type, const ArrowArray& array) {
    if (type.id() == arrow::Type::MAP) {
        if (array.n_children != 1 || array.children == nullptr || array.children[0] == nullptr) {
            return Status::Invalid("Map array must have one entries child array");
        }
        const ArrowArray& entries = *array.children[0];
        if (HasPhysicalNulls(entries)) {
            return Status::Invalid("Map entries array must not contain nulls");
        }
        if (entries.n_children != 2 || entries.children == nullptr ||
            entries.children[0] == nullptr || entries.children[1] == nullptr) {
            return Status::Invalid("Map entries array must have key and value children");
        }
        if (HasPhysicalNulls(*entries.children[0])) {
            return Status::Invalid("Map key array must not contain nulls");
        }
        const auto& mt = checked_cast<const arrow::MapType&>(type);
        PAIMON_RETURN_NOT_OK(ValidateMapInvariants(*mt.key_field()->type(), *entries.children[0]));
        return ValidateMapInvariants(*mt.item_field()->type(), *entries.children[1]);
    }
    if (type.id() == arrow::Type::STRUCT || type.id() == arrow::Type::LIST ||
        type.id() == arrow::Type::LARGE_LIST || type.id() == arrow::Type::FIXED_SIZE_LIST) {
        if (array.children == nullptr || array.n_children != type.num_fields()) {
            return Status::OK();
        }
        for (int32_t i = 0; i < type.num_fields(); ++i) {
            if (array.children[i] != nullptr) {
                PAIMON_RETURN_NOT_OK(
                    ValidateMapInvariants(*type.field(i)->type(), *array.children[i]));
            }
        }
    }
    return Status::OK();
}

}  // namespace

std::unique_ptr<BatchReader> SchemaNormalizeBatchReader::Unwrap(
    std::unique_ptr<BatchReader> reader) {
    if (auto* existing = dynamic_cast<SchemaNormalizeBatchReader*>(reader.get())) {
        return std::move(existing->reader_);
    }
    return reader;
}

SchemaNormalizeBatchReader::SchemaNormalizeBatchReader(std::unique_ptr<BatchReader> reader,
                                                       std::shared_ptr<arrow::Schema> target_schema)
    : reader_(std::move(reader)), target_schema_(std::move(target_schema)) {
    root_metadata_ = StripPhysicalMetadata(target_schema_->metadata());
    for (const auto& field : target_schema_->fields()) {
        root_fields_.emplace(field->name(), StripFieldPhysicalMetadata(field));
    }
    // Register standard system columns; table fields with the same name take precedence.
    for (const DataField* df : {&SpecialFields::ValueKind(), &SpecialFields::RowId(),
                                &SpecialFields::SequenceNumber(), &SpecialFields::IndexScore()}) {
        root_fields_.emplace(df->Name(), DataField::ConvertDataFieldToArrowField(*df));
    }
}

std::unique_ptr<BatchReader> SchemaNormalizeBatchReader::ApplyIfNeeded(
    std::unique_ptr<BatchReader> reader, const std::shared_ptr<arrow::Schema>& target_schema) {
    if (!reader || !target_schema) {
        return reader;
    }
    if (auto* existing = dynamic_cast<SchemaNormalizeBatchReader*>(reader.get())) {
        if (existing->target_schema_ == target_schema ||
            existing->target_schema_->Equals(*target_schema, /*check_metadata=*/true)) {
            return reader;
        }
        reader = Unwrap(std::move(reader));
    }
    return std::unique_ptr<BatchReader>(
        new SchemaNormalizeBatchReader(std::move(reader), target_schema));
}

std::shared_ptr<Metrics> SchemaNormalizeBatchReader::GetReaderMetrics() const {
    return reader_->GetReaderMetrics();
}

void SchemaNormalizeBatchReader::Close() {
    if (!closed_) {
        closed_ = true;
        reader_->Close();
    }
}

Result<BatchReader::ReadBatch> SchemaNormalizeBatchReader::NextBatch() {
    if (!failure_.ok()) {
        return failure_;
    }
    Result<ReadBatch> res = reader_->NextBatch();
    if (!res.ok()) {
        failure_ = res.status();
        Close();
        return failure_;
    }
    ReadBatch batch = std::move(res).value();
    if (!IsEofBatch(batch)) {
        PAIMON_RETURN_NOT_OK(Normalize(&batch));
    }
    return batch;
}

Result<BatchReader::ReadBatchWithBitmap> SchemaNormalizeBatchReader::NextBatchWithBitmap() {
    if (!failure_.ok()) {
        return failure_;
    }
    Result<ReadBatchWithBitmap> res = reader_->NextBatchWithBitmap();
    if (!res.ok()) {
        failure_ = res.status();
        Close();
        return failure_;
    }
    ReadBatchWithBitmap batch_with_bitmap = std::move(res).value();
    if (!IsEofBatch(batch_with_bitmap)) {
        PAIMON_RETURN_NOT_OK(Normalize(&batch_with_bitmap.first, &batch_with_bitmap.second));
    }
    return batch_with_bitmap;
}

Status SchemaNormalizeBatchReader::Normalize(ReadBatch* batch,
                                             const RoaringBitmap32* valid_bitmap) {
    ScopeGuard release_guard([batch]() { ReaderUtils::ReleaseReadBatch(std::move(*batch)); });
    auto normalize_inner = [&]() -> Status {
        if (!batch->first || !batch->second || batch->first->release == nullptr ||
            batch->second->release == nullptr) {
            return Status::Invalid(
                "SchemaNormalizeBatchReader received an invalid or released batch");
        }
        PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(std::shared_ptr<arrow::Schema> src_schema,
                                          arrow::ImportSchema(batch->second.get()));
        bool needs_null_check = false;
        arrow::FieldVector fields;
        fields.reserve(src_schema->num_fields());
        for (int32_t i = 0; i < src_schema->num_fields(); ++i) {
            const auto& src_field = src_schema->field(i);
            auto it = root_fields_.find(src_field->name());
            auto target = it != root_fields_.end() ? it->second : nullptr;
            PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::Field> norm_field,
                                   NormalizeField(src_field, target, /*is_root=*/true,
                                                  /*force_non_nullable=*/false, &needs_null_check));
            fields.push_back(std::move(norm_field));
        }
        auto normalized_schema = arrow::schema(std::move(fields), root_metadata_);
        if (needs_null_check) {
            if (batch->first->children != nullptr &&
                batch->first->n_children == src_schema->num_fields()) {
                for (int32_t i = 0; i < src_schema->num_fields(); ++i) {
                    if (batch->first->children[i] != nullptr) {
                        PAIMON_RETURN_NOT_OK(ValidateMapInvariants(*src_schema->field(i)->type(),
                                                                   *batch->first->children[i]));
                    }
                }
            }
            ArrowSchema tmp_src_schema;
            ArrowSchemaMarkReleased(&tmp_src_schema);
            ScopeGuard src_guard([&tmp_src_schema]() { ArrowSchemaRelease(&tmp_src_schema); });
            PAIMON_RETURN_NOT_OK_FROM_ARROW(arrow::ExportSchema(*src_schema, &tmp_src_schema));
            PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(
                std::shared_ptr<arrow::Array> imported,
                arrow::ImportArray(batch->first.get(), &tmp_src_schema));
            const int64_t len = imported->length();
            if (valid_bitmap == nullptr || len == 0 ||
                (len <= static_cast<int64_t>(RoaringBitmap32::MAX_VALUE) + 1 &&
                 valid_bitmap->ContainsRange(0, static_cast<uint64_t>(len)))) {
                PAIMON_RETURN_NOT_OK(
                    ArrowUtils::CheckNullabilityMatch(normalized_schema, imported));
            } else {
                const auto end = valid_bitmap->End();
                auto it = valid_bitmap->EqualOrLarger(0);
                while (it != end && static_cast<int64_t>(*it) < len) {
                    const int64_t start = *it;
                    int64_t run_end = start + 1;
                    for (++it; it != end && static_cast<int64_t>(*it) == run_end && run_end < len;
                         ++it, ++run_end) {
                    }
                    PAIMON_RETURN_NOT_OK(ArrowUtils::CheckNullabilityMatch(
                        normalized_schema, imported->Slice(start, run_end - start)));
                }
            }
            ArrowSchema tmp_out_schema;
            ArrowSchemaMarkReleased(&tmp_out_schema);
            ScopeGuard out_guard([&tmp_out_schema]() { ArrowSchemaRelease(&tmp_out_schema); });
            PAIMON_RETURN_NOT_OK_FROM_ARROW(
                arrow::ExportArray(*imported, batch->first.get(), &tmp_out_schema));
        }
        PAIMON_RETURN_NOT_OK_FROM_ARROW(
            arrow::ExportSchema(*normalized_schema, batch->second.get()));
        return Status::OK();
    };
    Status status = normalize_inner();
    if (!status.ok()) {
        failure_ = status;
        Close();
        return status;
    }
    release_guard.Release();
    return Status::OK();
}

}  // namespace paimon
