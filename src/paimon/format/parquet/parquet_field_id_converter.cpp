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

#include "paimon/format/parquet/parquet_field_id_converter.h"

#include <algorithm>
#include <cstdint>
#include <string>
#include <string_view>
#include <unordered_set>
#include <utility>
#include <vector>

#include "arrow/api.h"
#include "paimon/common/types/data_field.h"
#include "paimon/common/utils/arrow/status_utils.h"
#include "paimon/common/utils/checked_cast.h"

namespace paimon::parquet {

using arrow::Field;
using arrow::KeyValueMetadata;

namespace {

bool HasDuplicateKeys(const KeyValueMetadata& metadata) {
    const int64_t size = metadata.size();
    if (size <= 1) {
        return false;
    }
    if (size <= 8) {
        for (int64_t i = 0; i < size; ++i) {
            const std::string& key = metadata.key(i);
            for (int64_t j = i + 1; j < size; ++j) {
                if (key == metadata.key(j)) {
                    return true;
                }
            }
        }
        return false;
    }
    std::unordered_set<std::string_view> seen;
    seen.reserve(static_cast<size_t>(size));
    for (int64_t i = 0; i < size; ++i) {
        if (!seen.emplace(metadata.key(i)).second) {
            return true;
        }
    }
    return false;
}

}  // namespace

const char ParquetFieldIdConverter::PARQUET_FIELD_ID[] = "PARQUET:field_id";

Result<std::shared_ptr<arrow::Schema>> ParquetFieldIdConverter::AddParquetIdsFromPaimonIds(
    const std::shared_ptr<arrow::Schema>& schema) {
    std::vector<std::shared_ptr<Field>> new_fields;
    new_fields.reserve(schema->num_fields());
    bool changed = false;
    for (const auto& field : schema->fields()) {
        PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(
            std::shared_ptr<Field> new_field,
            ProcessField(field, ParquetFieldIdConverter::IdConvertType::PAIMON_TO_PARQUET_ID));
        if (new_field != field) {
            changed = true;
        }
        new_fields.push_back(std::move(new_field));
    }
    if (!changed) {
        return schema;
    }
    return arrow::schema(std::move(new_fields), schema->metadata());
}

Result<std::shared_ptr<arrow::Schema>> ParquetFieldIdConverter::GetPaimonIdsFromParquetIds(
    const std::shared_ptr<arrow::Schema>& schema) {
    std::vector<std::shared_ptr<Field>> new_fields;
    new_fields.reserve(schema->num_fields());
    bool changed = false;
    for (const auto& field : schema->fields()) {
        PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(
            std::shared_ptr<Field> new_field,
            ProcessField(field, ParquetFieldIdConverter::IdConvertType::PARQUET_TO_PAIMON_ID));
        if (new_field != field) {
            changed = true;
        }
        new_fields.push_back(std::move(new_field));
    }
    if (!changed) {
        return schema;
    }
    return arrow::schema(std::move(new_fields), schema->metadata());
}

arrow::Result<std::shared_ptr<const KeyValueMetadata>> ParquetFieldIdConverter::CopyId(
    const std::shared_ptr<const KeyValueMetadata>& metadata,
    ParquetFieldIdConverter::IdConvertType convert_type) {
    auto copy =
        [&](const std::string& from,
            const std::string& to) -> arrow::Result<std::shared_ptr<const KeyValueMetadata>> {
        if (!metadata) {
            return metadata;
        }
        const int32_t from_idx = metadata->FindKey(from);
        if (from_idx < 0) {
            return metadata;
        }
        const std::string& paimon_id = metadata->value(from_idx);
        const int32_t to_idx = metadata->FindKey(to);
        if (!HasDuplicateKeys(*metadata)) {
            if (to_idx >= 0) {
                if (metadata->value(to_idx) == paimon_id) {
                    return metadata;
                }
            } else {
                std::shared_ptr<KeyValueMetadata> copied = metadata->Copy();
                copied->Append(to, paimon_id);
                return copied;
            }
        }
        auto new_meta = KeyValueMetadata::Make({to}, {paimon_id});
        return metadata->Merge(*new_meta);
    };

    if (convert_type == ParquetFieldIdConverter::IdConvertType::PAIMON_TO_PARQUET_ID) {
        // in write process
        return copy(DataField::FIELD_ID, PARQUET_FIELD_ID);
    } else if (convert_type == ParquetFieldIdConverter::IdConvertType::PARQUET_TO_PAIMON_ID) {
        // in read process
        return copy(PARQUET_FIELD_ID, DataField::FIELD_ID);
    }
    return arrow::Status::Invalid("only support PAIMON_TO_PARQUET_ID and PARQUET_TO_PAIMON_ID");
}

arrow::Result<std::shared_ptr<Field>> ParquetFieldIdConverter::ProcessField(
    const std::shared_ptr<Field>& field, ParquetFieldIdConverter::IdConvertType convert_type) {
    ARROW_ASSIGN_OR_RAISE(std::shared_ptr<const KeyValueMetadata> updated_metadata,
                          CopyId(field->metadata(), convert_type));
    const bool meta_changed = (updated_metadata != field->metadata());
    auto type = field->type();
    if (type->id() == arrow::Type::STRUCT) {
        auto struct_type = checked_pointer_cast<arrow::StructType>(type);
        std::vector<std::shared_ptr<Field>> new_fields;
        new_fields.reserve(struct_type->num_fields());
        bool child_changed = false;
        for (const auto& child : struct_type->fields()) {
            ARROW_ASSIGN_OR_RAISE(std::shared_ptr<Field> new_child,
                                  ProcessField(child, convert_type));
            if (new_child != child) {
                child_changed = true;
            }
            new_fields.push_back(std::move(new_child));
        }
        if (!child_changed && !meta_changed) {
            return field;
        }
        std::shared_ptr<Field> result =
            child_changed ? field->WithType(arrow::struct_(std::move(new_fields))) : field;
        return meta_changed ? result->WithMetadata(updated_metadata) : result;
    } else if (type->id() == arrow::Type::LIST) {
        auto list_type = checked_pointer_cast<arrow::ListType>(type);
        const auto& value_field = list_type->value_field();
        ARROW_ASSIGN_OR_RAISE(std::shared_ptr<Field> new_value_field,
                              ProcessField(value_field, convert_type));
        const bool child_changed = (new_value_field != value_field);
        if (!child_changed && !meta_changed) {
            return field;
        }
        std::shared_ptr<Field> result =
            child_changed ? field->WithType(arrow::list(std::move(new_value_field))) : field;
        return meta_changed ? result->WithMetadata(updated_metadata) : result;
    } else if (type->id() == arrow::Type::FIXED_SIZE_LIST) {
        auto vector_type = checked_pointer_cast<arrow::FixedSizeListType>(type);
        const auto& value_field = vector_type->value_field();
        ARROW_ASSIGN_OR_RAISE(std::shared_ptr<Field> new_value_field,
                              ProcessField(value_field, convert_type));
        const bool child_changed = (new_value_field != value_field);
        if (!child_changed && !meta_changed) {
            return field;
        }
        std::shared_ptr<Field> result =
            child_changed ? field->WithType(arrow::fixed_size_list(std::move(new_value_field),
                                                                   vector_type->list_size()))
                          : field;
        return meta_changed ? result->WithMetadata(updated_metadata) : result;
    } else if (type->id() == arrow::Type::MAP) {
        auto map_type = checked_pointer_cast<arrow::MapType>(type);
        const auto& key_field = map_type->key_field();
        const auto& item_field = map_type->item_field();
        ARROW_ASSIGN_OR_RAISE(std::shared_ptr<Field> new_key_field,
                              ProcessField(key_field, convert_type));
        ARROW_ASSIGN_OR_RAISE(std::shared_ptr<Field> new_item_field,
                              ProcessField(item_field, convert_type));
        const bool child_changed = (new_key_field != key_field || new_item_field != item_field);
        if (!child_changed && !meta_changed) {
            return field;
        }
        std::shared_ptr<Field> result =
            child_changed
                ? field->WithType(std::make_shared<arrow::MapType>(
                      std::move(new_key_field), std::move(new_item_field), map_type->keys_sorted()))
                : field;
        return meta_changed ? result->WithMetadata(updated_metadata) : result;
    }

    return meta_changed ? field->WithMetadata(updated_metadata) : field;
}

}  // namespace paimon::parquet
