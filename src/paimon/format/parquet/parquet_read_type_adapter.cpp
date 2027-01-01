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

#include "paimon/format/parquet/parquet_read_type_adapter.h"

#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "arrow/type.h"
#include "fmt/format.h"
#include "paimon/common/data/blob_utils.h"
#include "paimon/common/types/geospatial_type.h"
#include "paimon/common/utils/arrow/arrow_utils.h"
#include "paimon/common/utils/arrow/status_utils.h"
#include "paimon/common/utils/checked_cast.h"
#include "paimon/common/utils/date_time_utils.h"
#include "paimon/core/casting/timestamp_to_timestamp_cast_executor.h"

namespace paimon::parquet {

bool ParquetReadTypeAdapter::IsCompatibleBlob(const std::shared_ptr<arrow::Field>& src_field,
                                              const std::shared_ptr<arrow::Field>& target_field) {
    // ARROW:schema may restore an inline BLOB's physical binary column to its logical
    // large_binary representation before this compatibility check runs.
    return src_field->type()->id() == arrow::Type::LARGE_BINARY &&
           target_field->type()->id() == arrow::Type::BINARY &&
           BlobUtils::IsBlobMetadata(target_field->metadata());
}

Result<std::shared_ptr<arrow::DataType>> ParquetReadTypeAdapter::NormalizeFileType(
    const std::shared_ptr<arrow::DataType>& src_data_type) {
    arrow::Type::type type = src_data_type->id();
    switch (type) {
        case arrow::Type::type::STRUCT: {
            auto* src_struct_type = checked_cast<arrow::StructType*>(src_data_type.get());
            arrow::FieldVector new_fields;
            bool changed = false;
            const int32_t num_fields = src_struct_type->num_fields();
            for (int32_t i = 0; i < num_fields; ++i) {
                const auto& orig_field = src_struct_type->field(i);
                PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::DataType> sub_type,
                                       NormalizeFileType(orig_field->type()));
                if (sub_type != orig_field->type()) {
                    if (!changed) {
                        new_fields.reserve(num_fields);
                        for (int32_t j = 0; j < i; ++j) {
                            new_fields.push_back(src_struct_type->field(j));
                        }
                        changed = true;
                    }
                    new_fields.push_back(orig_field->WithType(std::move(sub_type)));
                } else if (changed) {
                    new_fields.push_back(orig_field);
                }
            }
            if (!changed) {
                return src_data_type;
            }
            return arrow::struct_(std::move(new_fields));
        }
        case arrow::Type::type::MAP: {
            auto* src_map_type = checked_cast<arrow::MapType*>(src_data_type.get());
            PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::DataType> key_type,
                                   NormalizeFileType(src_map_type->key_type()));
            PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::DataType> item_type,
                                   NormalizeFileType(src_map_type->item_type()));
            if (key_type == src_map_type->key_type() && item_type == src_map_type->item_type()) {
                return src_data_type;
            }
            return std::make_shared<arrow::MapType>(
                src_map_type->key_field()->WithType(std::move(key_type)),
                src_map_type->item_field()->WithType(std::move(item_type)),
                src_map_type->keys_sorted());
        }
        case arrow::Type::type::LIST: {
            auto* src_list_type = checked_cast<arrow::ListType*>(src_data_type.get());
            PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::DataType> value_type,
                                   NormalizeFileType(src_list_type->value_type()));
            if (value_type == src_list_type->value_type()) {
                return src_data_type;
            }
            return arrow::list(src_list_type->value_field()->WithType(std::move(value_type)));
        }
        case arrow::Type::type::TIMESTAMP: {
            auto* src_ts_type = checked_cast<arrow::TimestampType*>(src_data_type.get());
            if (!src_ts_type->timezone().empty()) {
                const std::string local_tz = DateTimeUtils::GetLocalTimezoneName();
                if (src_ts_type->timezone() != local_tz) {
                    return arrow::timestamp(src_ts_type->unit(), local_tz);
                }
            }
            return src_data_type;
        }
        default:
            return src_data_type;
    }
}

Result<bool> ParquetReadTypeAdapter::NeedsArrayConversion(
    const std::shared_ptr<arrow::DataType>& src_data_type,
    const std::shared_ptr<arrow::DataType>& target_data_type) {
    return NeedsArrayConversionImpl(arrow::field("", src_data_type),
                                    arrow::field("", target_data_type));
}

Result<bool> ParquetReadTypeAdapter::NeedsArrayConversionImpl(
    const std::shared_ptr<arrow::Field>& src_field,
    const std::shared_ptr<arrow::Field>& target_field) {
    if (GeospatialType::IsGeospatial(*src_field) || GeospatialType::IsGeospatial(*target_field)) {
        PAIMON_RETURN_NOT_OK(GeospatialType::ValidateEvolution(*src_field, *target_field));
    }
    if (IsCompatibleBlob(src_field, target_field)) {
        return false;
    }

    const std::shared_ptr<arrow::DataType>& src_data_type = src_field->type();
    const std::shared_ptr<arrow::DataType>& target_data_type = target_field->type();
    arrow::Type::type type = src_data_type->id();
    if (type == arrow::Type::DICTIONARY) {
        // ARROW:schema may restore a Parquet leaf as a dictionary even though the Paimon schema
        // describes its logical value type. Keep the encoded representation when its value
        // layout is supported and already matches that logical type.
        const auto& dictionary_type = checked_cast<const arrow::DictionaryType&>(*src_data_type);
        const std::shared_ptr<arrow::DataType>& value_type = dictionary_type.value_type();
        if (ArrowUtils::IsDictionaryLayoutRecoverableValueType(*value_type) &&
            value_type->Equals(target_data_type)) {
            return false;
        }
    }
    if (type != target_data_type->id()) {
        return Status::Invalid(fmt::format("source type {} and target type {} mismatch",
                                           src_data_type->ToString(),
                                           target_data_type->ToString()));
    }
    switch (type) {
        case arrow::Type::type::STRUCT: {
            auto* src_struct_type = checked_cast<arrow::StructType*>(src_data_type.get());
            auto* target_struct_type = checked_cast<arrow::StructType*>(target_data_type.get());
            if (src_struct_type->num_fields() != target_struct_type->num_fields()) {
                return Status::Invalid(
                    fmt::format("source type {} and target type {} number of fields mismatch",
                                src_data_type->ToString(), target_data_type->ToString()));
            }
            bool needs_conversion = false;
            for (int32_t i = 0; i < src_struct_type->num_fields(); ++i) {
                PAIMON_ASSIGN_OR_RAISE(bool child_needs_conversion,
                                       NeedsArrayConversionImpl(src_struct_type->field(i),
                                                                target_struct_type->field(i)));
                needs_conversion |= child_needs_conversion;
            }
            return needs_conversion;
        }
        case arrow::Type::type::MAP: {
            auto* src_map_type = checked_cast<arrow::MapType*>(src_data_type.get());
            auto* target_map_type = checked_cast<arrow::MapType*>(target_data_type.get());
            PAIMON_ASSIGN_OR_RAISE(
                bool key_needs_conversion,
                NeedsArrayConversionImpl(src_map_type->key_field(), target_map_type->key_field()));
            PAIMON_ASSIGN_OR_RAISE(bool value_needs_conversion,
                                   NeedsArrayConversionImpl(src_map_type->item_field(),
                                                            target_map_type->item_field()));
            return key_needs_conversion || value_needs_conversion;
        }
        case arrow::Type::type::LIST: {
            auto* src_list_type = checked_cast<arrow::ListType*>(src_data_type.get());
            auto* target_list_type = checked_cast<arrow::ListType*>(target_data_type.get());
            return NeedsArrayConversionImpl(src_list_type->value_field(),
                                            target_list_type->value_field());
        }
        case arrow::Type::type::TIMESTAMP: {
            auto* src_ts_type = checked_cast<arrow::TimestampType*>(src_data_type.get());
            auto* target_ts_type = checked_cast<arrow::TimestampType*>(target_data_type.get());
            return src_ts_type->unit() != target_ts_type->unit() ||
                   src_ts_type->timezone() != target_ts_type->timezone();
        }
        default:
            return false;
    }
}

Result<std::shared_ptr<arrow::Array>> ParquetReadTypeAdapter::AdaptArray(
    const std::shared_ptr<arrow::Array>& array,
    const std::shared_ptr<arrow::DataType>& target_data_type,
    const std::shared_ptr<arrow::MemoryPool>& arrow_pool) {
    PAIMON_ASSIGN_OR_RAISE(bool need_cast, NeedsArrayConversion(array->type(), target_data_type));
    if (!need_cast && (!GeospatialType::ContainsGeospatial(target_data_type->fields()) ||
                       array->type()->Equals(*target_data_type, /*check_metadata=*/true))) {
        return array;
    }

    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::Array> result,
                           AdaptArrayImpl(array, target_data_type, arrow_pool));
    PAIMON_ASSIGN_OR_RAISE(need_cast, NeedsArrayConversion(result->type(), target_data_type));
    if (need_cast) {
        return Status::Invalid(fmt::format(
            "unexpected: in parquet, after AdaptArray, output type {} does not match target "
            "type {}",
            result->type()->ToString(), target_data_type->ToString()));
    }
    return result;
}

Result<std::shared_ptr<arrow::Array>> ParquetReadTypeAdapter::AdaptArrayImpl(
    const std::shared_ptr<arrow::Array>& array,
    const std::shared_ptr<arrow::DataType>& target_data_type,
    const std::shared_ptr<arrow::MemoryPool>& arrow_pool) {
    arrow::Type::type type = array->type()->id();
    switch (type) {
        case arrow::Type::type::STRUCT: {
            // The parent's offset already applies to its children. Adapt unsliced child data
            // so a sliced batch keeps its original offsets and validity bitmap.
            auto data = array->data()->Copy();
            arrow::FieldVector target_fields;
            target_fields.reserve(target_data_type->num_fields());
            for (int32_t i = 0; i < target_data_type->num_fields(); ++i) {
                const auto& field = target_data_type->field(i);
                PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::Array> sub_array,
                                       AdaptArrayImpl(arrow::MakeArray(data->child_data[i]),
                                                      field->type(), arrow_pool));
                data->child_data[i] = sub_array->data();
                target_fields.push_back(field->WithType(sub_array->type()));
            }
            data->type = arrow::struct_(std::move(target_fields));
            return arrow::MakeArray(data);
        }
        case arrow::Type::type::MAP: {
            auto* map_array = checked_cast<arrow::MapArray*>(array.get());
            auto* map_type = checked_cast<arrow::MapType*>(target_data_type.get());
            PAIMON_ASSIGN_OR_RAISE(
                std::shared_ptr<arrow::Array> key_array,
                AdaptArrayImpl(map_array->keys(), map_type->key_type(), arrow_pool));
            PAIMON_ASSIGN_OR_RAISE(
                std::shared_ptr<arrow::Array> item_array,
                AdaptArrayImpl(map_array->items(), map_type->item_type(), arrow_pool));
            return std::make_shared<arrow::MapArray>(
                std::make_shared<arrow::MapType>(
                    map_type->key_field()->WithType(key_array->type()),
                    map_type->item_field()->WithType(item_array->type()), map_type->keys_sorted()),
                map_array->length(), map_array->value_offsets(), key_array, item_array,
                map_array->null_bitmap(), map_array->null_count(), map_array->offset());
        }
        case arrow::Type::type::LIST: {
            auto* list_array = checked_cast<arrow::ListArray*>(array.get());
            auto* list_type = checked_cast<arrow::ListType*>(target_data_type.get());
            PAIMON_ASSIGN_OR_RAISE(
                std::shared_ptr<arrow::Array> value_array,
                AdaptArrayImpl(list_array->values(), list_type->value_type(), arrow_pool));
            return std::make_shared<arrow::ListArray>(
                arrow::list(list_type->value_field()->WithType(value_array->type())),
                list_array->length(), list_array->value_offsets(), value_array,
                list_array->null_bitmap(), list_array->null_count(), list_array->offset());
        }
        case arrow::Type::type::TIMESTAMP: {
            auto* ts_array = checked_cast<arrow::TimestampArray*>(array.get());
            auto* src_type = checked_cast<arrow::TimestampType*>(ts_array->type().get());
            auto* ts_target_type = checked_cast<arrow::TimestampType*>(target_data_type.get());
            if (src_type->unit() == arrow::TimeUnit::type::MILLI &&
                ts_target_type->unit() == arrow::TimeUnit::type::SECOND) {
                // Parquet does not support second-precision timestamps, so the writer stores
                // them as milliseconds. Convert them back to seconds for the Paimon read type.
                auto cast_executor = std::make_shared<TimestampToTimestampCastExecutor>();
                PAIMON_ASSIGN_OR_RAISE(
                    std::shared_ptr<arrow::Array> target_array,
                    cast_executor->Cast(array, target_data_type, arrow_pool.get()));
                return target_array;
            }
            if (src_type->timezone() != ts_target_type->timezone()) {
                // INT96 carries no timezone, while other Parquet timestamps may be exposed as
                // UTC. Attach the timezone required by the Paimon read type without changing
                // the underlying values.
                PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(std::shared_ptr<arrow::Array> target_array,
                                                  ts_array->View(target_data_type));
                return target_array;
            }
        }
        default:
            return array;
    }
}

}  // namespace paimon::parquet
