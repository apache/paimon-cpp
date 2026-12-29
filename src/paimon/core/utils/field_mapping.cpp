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

#include "paimon/core/utils/field_mapping.h"

#include <cstddef>
#include <set>
#include <string_view>
#include <unordered_map>
#include <vector>

#include "arrow/type.h"
#include "fmt/format.h"
#include "paimon/common/predicate/compound_predicate_impl.h"
#include "paimon/common/predicate/leaf_predicate_impl.h"
#include "paimon/common/types/geospatial_type.h"
#include "paimon/common/utils/field_type_utils.h"
#include "paimon/common/utils/object_utils.h"
#include "paimon/core/casting/cast_executor_factory.h"
#include "paimon/core/casting/casting_utils.h"
#include "paimon/core/utils/nested_projection_utils.h"
#include "paimon/defs.h"
#include "paimon/predicate/full_text_match.h"
#include "paimon/predicate/full_text_match_predicate.h"
#include "paimon/predicate/literal.h"
#include "paimon/predicate/predicate_builder.h"
#include "paimon/predicate/predicate_utils.h"
#include "paimon/status.h"

namespace paimon {

Result<std::shared_ptr<arrow::Schema>> FieldMapping::GetPartitionSchema(
    const std::shared_ptr<arrow::Schema>& schema, const std::vector<std::string>& partition_keys) {
    arrow::FieldVector partition_fields;
    partition_fields.reserve(partition_keys.size());
    for (const auto& partition_key : partition_keys) {
        auto field = schema->GetFieldByName(partition_key);
        if (!field) {
            return Status::Invalid(
                fmt::format("get partition schema failed, cannot find partition key {} in schema",
                            partition_key));
        }
        partition_fields.push_back(field);
    }
    return arrow::schema(partition_fields);
}

FieldMappingBuilder::FieldMappingBuilder(const std::vector<DataField>& read_fields,
                                         const std::vector<std::string>& partition_keys,
                                         const std::shared_ptr<Predicate>& predicate,
                                         const std::map<std::string, DataField>& predicate_fields)
    : read_fields_(read_fields),
      num_mapped_fields_(static_cast<int32_t>(read_fields.size())),
      partition_keys_(partition_keys),
      predicate_(predicate),
      predicate_fields_(predicate_fields) {
    field_id_to_target_idx_.reserve(read_fields_.size() + predicate_fields_.size());
    for (size_t i = 0; i < read_fields_.size(); ++i) {
        field_id_to_target_idx_.emplace(read_fields_[i].Id(), static_cast<int32_t>(i));
    }
    // Match predicate-only fields after the read fields so they never enter the projection.
    for (const auto& [name, field] : predicate_fields_) {
        if (field_id_to_target_idx_.emplace(field.Id(), num_mapped_fields_).second) {
            ++num_mapped_fields_;
        }
    }
}

Result<std::unique_ptr<FieldMappingBuilder>> FieldMappingBuilder::Create(
    const std::shared_ptr<arrow::Schema>& source_schema,
    const std::shared_ptr<arrow::Schema>& read_schema,
    const std::vector<std::string>& partition_keys, const std::shared_ptr<Predicate>& predicate) {
    if (!source_schema || !read_schema) {
        return Status::Invalid("FieldMappingBuilder requires non-null source and read schemas");
    }
    PAIMON_ASSIGN_OR_RAISE(std::vector<DataField> read_fields,
                           DataField::ConvertArrowSchemaToDataFields(read_schema));
    std::map<std::string, DataField> predicate_fields;
    if (predicate) {
        std::set<std::string> names;
        PAIMON_RETURN_NOT_OK(PredicateUtils::GetAllNames(predicate, &names));
        for (const auto& name : names) {
            auto field = source_schema->GetFieldByName(name);
            if (!field) {
                return Status::Invalid("invalid predicate, cannot find field ", name);
            }
            PAIMON_ASSIGN_OR_RAISE(DataField predicate_field,
                                   DataField::ConvertArrowFieldToDataField(field));
            predicate_fields.emplace(name, std::move(predicate_field));
        }
    }
    return std::unique_ptr<FieldMappingBuilder>(
        new FieldMappingBuilder(read_fields, partition_keys, predicate, predicate_fields));
}

Result<std::unique_ptr<FieldMapping>> FieldMappingBuilder::CreateFieldMapping(
    const std::shared_ptr<arrow::Schema>& data_schema) const {
    PAIMON_ASSIGN_OR_RAISE(std::vector<DataField> data_fields,
                           DataField::ConvertArrowSchemaToDataFields(data_schema));
    return CreateFieldMapping(data_fields);
}

Result<std::unique_ptr<FieldMapping>> FieldMappingBuilder::CreateFieldMapping(
    const std::vector<DataField>& data_fields) const {
    const std::vector<DataField> empty_prefix;
    return CreateFieldMappingWithPrefixFields(empty_prefix, data_fields);
}

Result<std::unique_ptr<FieldMapping>> FieldMappingBuilder::CreateFieldMappingWithPrefixFields(
    const std::vector<DataField>& prefix_fields, const std::vector<DataField>& data_fields) const {
    std::vector<const DataField*> matched_data_fields(num_mapped_fields_, nullptr);
    std::vector<int32_t> matched_data_indices(num_mapped_fields_, -1);
    std::vector<bool> projected_in_exist(read_fields_.size(), false);
    ExistFieldInfo exist_field_info;
    exist_field_info.exist_read_schema.reserve(read_fields_.size());
    exist_field_info.exist_data_schema.reserve(read_fields_.size());
    exist_field_info.idx_in_target_read_schema.reserve(read_fields_.size());

    auto process_data_field = [&](const DataField& data_field, int32_t logical_idx) -> Status {
        auto iter = field_id_to_target_idx_.find(data_field.Id());
        if (iter == field_id_to_target_idx_.end()) {
            return Status::OK();
        }
        const int32_t target_idx = iter->second;
        if (matched_data_fields[target_idx] == nullptr) {
            matched_data_fields[target_idx] = &data_field;
            matched_data_indices[target_idx] = logical_idx;
        }
        if (static_cast<size_t>(target_idx) >= read_fields_.size()) {
            return Status::OK();
        }
        const DataField& read_field = read_fields_[target_idx];

        // Recursively prune nested types in data_field to match read_field's
        // projection. For atomic types this is a no-op.
        std::optional<std::shared_ptr<arrow::DataType>> pruned_type;
        if (NestedProjectionUtils::IsMapSharedShreddingAccessField(read_field.ArrowField())) {
            PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::DataType> map_access_data_type,
                                   NestedProjectionUtils::BuildMapSharedShreddingAccessDataType(
                                       read_field.ArrowField(), data_field.Type()));
            pruned_type = std::move(map_access_data_type);
        } else {
            // Pruning can substitute the projected LIST/MAP type, so compare the original
            // fields before their child metadata is replaced.
            PAIMON_RETURN_NOT_OK(GeospatialType::ValidateEvolution(*data_field.ArrowField(),
                                                                   *read_field.ArrowField()));
            PAIMON_ASSIGN_OR_RAISE(pruned_type, NestedProjectionUtils::PruneDataType(
                                                    read_field.Type(), data_field.Type()));
        }
        if (!pruned_type.has_value()) {
            // All sub-fields pruned away — treat as non-existent.
            return Status::OK();
        }

        exist_field_info.exist_read_schema.push_back(read_field);
        if (pruned_type.value() == data_field.Type()) {
            exist_field_info.exist_data_schema.push_back(data_field);
        } else {
            exist_field_info.exist_data_schema.emplace_back(
                data_field.Id(), data_field.ArrowField()->WithType(pruned_type.value()),
                data_field.Description());
        }
        exist_field_info.idx_in_target_read_schema.push_back(target_idx);
        projected_in_exist[target_idx] = true;
        return Status::OK();
    };

    int32_t logical_idx = 0;
    for (const auto& field : prefix_fields) {
        PAIMON_RETURN_NOT_OK(process_data_field(field, logical_idx++));
    }
    for (const auto& field : data_fields) {
        PAIMON_RETURN_NOT_OK(process_data_field(field, logical_idx++));
    }

    // Generate non-exist field info for any read field not projected into exist_field_info
    // (either absent from data_fields or recursively pruned to empty, e.g., STRUCT<a STRUCT<>>).
    std::optional<NonExistFieldInfo> non_exist_field_info;
    {
        NonExistFieldInfo info;
        for (size_t i = 0; i < read_fields_.size(); ++i) {
            if (!projected_in_exist[i]) {
                info.non_exist_read_schema.push_back(read_fields_[i]);
                info.idx_in_target_read_schema.push_back(static_cast<int32_t>(i));
            }
        }
        if (!info.idx_in_target_read_schema.empty()) {
            non_exist_field_info = std::move(info);
        }
    }

    // key: partition key, value: partition idx
    std::map<std::string, int32_t> partition_key_to_idx =
        ObjectUtils::CreateIdentifierToIndexMap(partition_keys_);

    PAIMON_ASSIGN_OR_RAISE(NonPartitionInfo non_partition_info,
                           CreateNonPartitionInfo(matched_data_fields, matched_data_indices,
                                                  exist_field_info, partition_key_to_idx));
    PAIMON_ASSIGN_OR_RAISE(std::optional<PartitionInfo> partition_info,
                           CreatePartitionInfo(exist_field_info, partition_key_to_idx));
    return std::make_unique<FieldMapping>(partition_info, non_partition_info, non_exist_field_info);
}

std::map<std::string, std::string> FieldMappingBuilder::CreateFieldNameMapping(
    const std::vector<DataField>& table_fields, const std::vector<DataField>& data_fields) {
    std::unordered_map<int32_t, std::string_view> field_id_to_data_name;
    field_id_to_data_name.reserve(data_fields.size() * 2 + 1);
    for (const auto& field : data_fields) {
        field_id_to_data_name.emplace(field.Id(), field.Name());
    }
    std::map<std::string, std::string> field_name_mapping;
    for (const auto& field : table_fields) {
        auto iter = field_id_to_data_name.find(field.Id());
        if (iter != field_id_to_data_name.end()) {
            field_name_mapping.emplace(field.Name(), std::string(iter->second));
        }
    }
    return field_name_mapping;
}

Result<std::vector<std::shared_ptr<CastExecutor>>> FieldMappingBuilder::CreateDataCastExecutors(
    const std::vector<DataField>& read_fields, const std::vector<DataField>& data_fields) {
    assert(read_fields.size() == data_fields.size());
    std::vector<std::shared_ptr<CastExecutor>> cast_executors;
    cast_executors.reserve(read_fields.size());
    for (size_t i = 0; i < read_fields.size(); i++) {
        PAIMON_RETURN_NOT_OK(GeospatialType::ValidateEvolution(*data_fields[i].ArrowField(),
                                                               *read_fields[i].ArrowField()));
        if (!read_fields[i].Type()->Equals(data_fields[i].Type())) {
            auto read_type_id = read_fields[i].Type()->id();
            if (read_type_id == arrow::Type::STRUCT || read_type_id == arrow::Type::LIST ||
                read_type_id == arrow::Type::MAP || read_type_id == arrow::Type::FIXED_SIZE_LIST) {
                // Nested type differs by pruning/evolution; the reader's reshape
                // handles it, no scalar cast.
                cast_executors.push_back(nullptr);
                continue;
            }
            PAIMON_ASSIGN_OR_RAISE(FieldType read_type,
                                   FieldTypeUtils::ConvertToFieldType(read_fields[i].ArrowField()));
            PAIMON_ASSIGN_OR_RAISE(FieldType data_type,
                                   FieldTypeUtils::ConvertToFieldType(data_fields[i].ArrowField()));
            auto executor_factory = CastExecutorFactory::GetCastExecutorFactory();
            PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<CastExecutor> cast_executor,
                                   executor_factory->GetCastExecutor(/*src_field=*/data_fields[i],
                                                                     /*target=*/read_type));
            if (!cast_executor) {
                return Status::Invalid(
                    fmt::format("CreateDataCastExecutors failed: cannot find cast "
                                "executor for field {} from type {} to {}",
                                read_fields[i].Name(), FieldTypeUtils::FieldTypeToString(data_type),
                                FieldTypeUtils::FieldTypeToString(read_type)));
            }
            cast_executors.push_back(cast_executor);
        } else {
            cast_executors.push_back(nullptr);
        }
    }
    return cast_executors;
}

Result<NonPartitionInfo> FieldMappingBuilder::CreateNonPartitionInfo(
    const std::vector<const DataField*>& matched_data_fields,
    const std::vector<int32_t>& matched_data_indices, const ExistFieldInfo& exist_field_info,
    const std::map<std::string, int32_t>& partition_keys) const {
    NonPartitionInfo non_partition_info;
    non_partition_info.non_partition_read_schema.reserve(exist_field_info.exist_data_schema.size());
    non_partition_info.non_partition_data_schema.reserve(exist_field_info.exist_data_schema.size());
    non_partition_info.idx_in_target_read_schema.reserve(exist_field_info.exist_data_schema.size());
    const std::vector<std::string> propagated_metadata_keys = {DataField::MAP_SELECTED_KEYS};
    for (size_t i = 0; i < exist_field_info.exist_data_schema.size(); i++) {
        const auto& data_field = exist_field_info.exist_data_schema[i];
        const auto& read_field = exist_field_info.exist_read_schema[i];
        auto iter = partition_keys.find(read_field.Name());
        if (iter == partition_keys.end()) {
            non_partition_info.non_partition_read_schema.push_back(read_field);
            non_partition_info.non_partition_data_schema.push_back(
                DataField::MergeFieldMetadataByWhitelist(data_field, read_field,
                                                         propagated_metadata_keys));
            non_partition_info.idx_in_target_read_schema.push_back(
                exist_field_info.idx_in_target_read_schema[i]);
        }
    }
    PAIMON_ASSIGN_OR_RAISE(non_partition_info.cast_executors,
                           CreateDataCastExecutors(non_partition_info.non_partition_read_schema,
                                                   non_partition_info.non_partition_data_schema));
    // prepare predicate: exclude the push down predicate with partition key and non-exist fields
    PAIMON_ASSIGN_OR_RAISE(non_partition_info.non_partition_filter,
                           CreateDataFilters(matched_data_fields, matched_data_indices));
    return non_partition_info;
}

Result<std::shared_ptr<Predicate>> FieldMappingBuilder::CreateDataFilters(
    const std::vector<DataField>& data_fields) const {
    if (!predicate_) {
        return predicate_;
    }
    std::vector<const DataField*> matched_data_fields(num_mapped_fields_, nullptr);
    std::vector<int32_t> matched_data_indices(num_mapped_fields_, -1);
    for (size_t i = 0; i < data_fields.size(); ++i) {
        auto iter = field_id_to_target_idx_.find(data_fields[i].Id());
        if (iter != field_id_to_target_idx_.end() && matched_data_fields[iter->second] == nullptr) {
            matched_data_fields[iter->second] = &data_fields[i];
            matched_data_indices[iter->second] = static_cast<int32_t>(i);
        }
    }
    return CreateDataFilters(matched_data_fields, matched_data_indices);
}

Result<std::shared_ptr<Predicate>> FieldMappingBuilder::CreateDataFilters(
    const std::vector<const DataField*>& matched_data_fields,
    const std::vector<int32_t>& matched_data_indices) const {
    if (!predicate_) {
        return predicate_;
    }
    std::map<int32_t, std::pair<int32_t, DataField>> field_id_to_data_fields;
    for (size_t i = 0; i < matched_data_fields.size(); ++i) {
        if (matched_data_fields[i] != nullptr) {
            field_id_to_data_fields.emplace(
                matched_data_fields[i]->Id(),
                std::make_pair(matched_data_indices[i], *matched_data_fields[i]));
        }
    }
    // reconstruct predicate (e.g., modify field idx, cast literal)
    auto split_predicates = PredicateUtils::SplitAnd(predicate_);
    std::vector<std::shared_ptr<Predicate>> converted_predicates;
    converted_predicates.reserve(split_predicates.size());
    for (const auto& predicate : split_predicates) {
        PAIMON_ASSIGN_OR_RAISE(std::optional<std::shared_ptr<Predicate>> converted,
                               ReconstructPredicateWithDataFields(predicate, predicate_fields_,
                                                                  field_id_to_data_fields));
        if (converted != std::nullopt) {
            converted_predicates.push_back(converted.value());
        }
    }
    // exclude partition fields in predicate
    std::set<std::string> partition_key_field_name_set(partition_keys_.begin(),
                                                       partition_keys_.end());
    PAIMON_ASSIGN_OR_RAISE(std::vector<std::shared_ptr<Predicate>> remain_predicates,
                           PredicateUtils::ExcludePredicateWithFields(
                               converted_predicates, partition_key_field_name_set));
    if (remain_predicates.empty()) {
        return std::shared_ptr<Predicate>();
    }
    return PredicateBuilder::And(remain_predicates);
}

Result<std::optional<std::shared_ptr<Predicate>>> FieldMappingBuilder::ReconstructLeafPredicate(
    const std::shared_ptr<LeafPredicateImpl>& leaf_predicate,
    const std::map<std::string, DataField>& field_name_to_read_fields,
    const std::map<int32_t, std::pair<int32_t, DataField>>& field_id_to_data_fields) {
    auto read_field_iter = field_name_to_read_fields.find(leaf_predicate->FieldName());
    if (read_field_iter == field_name_to_read_fields.end()) {
        return Status::Invalid(
            fmt::format("invalid predicate, cannot find field {}", leaf_predicate->FieldName()));
    }
    auto data_field_iter = field_id_to_data_fields.find(read_field_iter->second.Id());
    if (data_field_iter == field_id_to_data_fields.end()) {
        return std::optional<std::shared_ptr<Predicate>>();
    }
    std::vector<Literal> new_literals;
    const auto& read_field = read_field_iter->second;
    const auto& [data_field_idx, data_field] = data_field_iter->second;
    PAIMON_RETURN_NOT_OK(
        GeospatialType::ValidateEvolution(*data_field.ArrowField(), *read_field.ArrowField()));
    PAIMON_ASSIGN_OR_RAISE(FieldType read_type,
                           FieldTypeUtils::ConvertToFieldType(read_field.ArrowField()));
    PAIMON_ASSIGN_OR_RAISE(FieldType data_type,
                           FieldTypeUtils::ConvertToFieldType(data_field.ArrowField()));
    if (read_type != data_type || !read_field.Type()->Equals(data_field.Type())) {
        // read type and data type are different, only push down integer predicates
        if (FieldTypeUtils::IsIntegerNumeric(read_type) &&
            FieldTypeUtils::IsIntegerNumeric(data_type) &&
            FieldTypeUtils::IntegerScaleLargerThan(read_type, data_type)) {
            auto executor_factory = CastExecutorFactory::GetCastExecutorFactory();
            auto cast_executor =
                executor_factory->GetCastExecutor(/*src=*/read_type, /*target=*/data_type);
            if (!cast_executor) {
                return Status::Invalid(
                    fmt::format("ReconstructLeafPredicate failed: cannot find cast "
                                "executor for field {} from type {} to {}",
                                read_field.Name(), FieldTypeUtils::FieldTypeToString(read_type),
                                FieldTypeUtils::FieldTypeToString(data_type)));
            }
            new_literals.reserve(leaf_predicate->Literals().size());
            for (const auto& literal : leaf_predicate->Literals()) {
                PAIMON_ASSIGN_OR_RAISE(Literal casted,
                                       cast_executor->Cast(literal, data_field.Type()));
                // ignore if any literal is overflowed.
                if (CastingUtils::IsIntegerLiteralCastedOverflow(literal, casted)) {
                    return std::optional<std::shared_ptr<Predicate>>();
                }
                new_literals.push_back(casted);
            }
        } else {
            return std::optional<std::shared_ptr<Predicate>>();
        }
    } else {
        new_literals = leaf_predicate->Literals();
    }

    return std::optional<std::shared_ptr<Predicate>>(std::make_shared<LeafPredicateImpl>(
        leaf_predicate->GetLeafFunction(), /*data_field_idx=*/data_field_idx,
        /*data_field_name=*/data_field.Name(), /*data_field_type=*/data_type, new_literals));
}

Result<std::optional<std::shared_ptr<Predicate>>>
FieldMappingBuilder::ReconstructPredicateWithDataFields(
    const std::shared_ptr<Predicate>& predicate,
    const std::map<std::string, DataField>& field_name_to_read_fields,
    const std::map<int32_t, std::pair<int32_t, DataField>>& field_id_to_data_fields) {
    if (auto full_text = std::dynamic_pointer_cast<FullTextMatchPredicate>(predicate)) {
        auto read_field = field_name_to_read_fields.find(full_text->FieldName());
        if (read_field == field_name_to_read_fields.end()) {
            return Status::Invalid(
                fmt::format("FullTextMatch field '{}' is not projected", full_text->FieldName()));
        }
        auto data_field = field_id_to_data_fields.find(read_field->second.Id());
        if (data_field == field_id_to_data_fields.end()) {
            return Status::Invalid(fmt::format(
                "FullTextMatch field '{}' does not exist in file schema", full_text->FieldName()));
        }
        const auto& [field_index, field] = data_field->second;
        const auto type_id = field.Type()->id();
        if ((type_id != arrow::Type::STRING && type_id != arrow::Type::BINARY) ||
            GeospatialType::IsGeospatial(*field.ArrowField())) {
            return Status::Invalid(fmt::format(
                "FullTextMatch field '{}' must have STRING or BINARY type", field.Name()));
        }
        PAIMON_ASSIGN_OR_RAISE(FieldType field_type, FieldTypeUtils::ConvertToFieldType(type_id));
        auto match = std::make_shared<FullTextMatch>(*full_text->GetFullTextMatch());
        match->field_name = field.Name();
        return std::optional<std::shared_ptr<Predicate>>(
            std::make_shared<FullTextMatchPredicate>(field_index, field_type, match));
    } else if (auto leaf_predicate = std::dynamic_pointer_cast<LeafPredicateImpl>(predicate)) {
        return ReconstructLeafPredicate(leaf_predicate, field_name_to_read_fields,
                                        field_id_to_data_fields);
    } else if (auto compound_predicate =
                   std::dynamic_pointer_cast<CompoundPredicateImpl>(predicate)) {
        std::vector<std::shared_ptr<Predicate>> converted_children;
        for (const auto& child : compound_predicate->Children()) {
            PAIMON_ASSIGN_OR_RAISE(std::optional<std::shared_ptr<Predicate>> converted_child,
                                   ReconstructPredicateWithDataFields(
                                       child, field_name_to_read_fields, field_id_to_data_fields));
            if (converted_child == std::nullopt) {
                return std::optional<std::shared_ptr<Predicate>>();
            }
            assert(converted_child.value());
            converted_children.push_back(converted_child.value());
        }
        return std::optional<std::shared_ptr<Predicate>>(
            compound_predicate->NewCompoundPredicate(converted_children));
    }
    return Status::Invalid(
        "invalid predicate, cannot convert to leaf predicate or compound predicate");
}

Result<std::optional<PartitionInfo>> FieldMappingBuilder::CreatePartitionInfo(
    const ExistFieldInfo& exist_field_info,
    const std::map<std::string, int32_t>& partition_keys) const {
    if (partition_keys.empty()) {
        return std::optional<PartitionInfo>();
    }
    PartitionInfo partition_info;
    for (size_t i = 0; i < exist_field_info.exist_read_schema.size(); i++) {
        const auto& read_field = exist_field_info.exist_read_schema[i];
        auto iter = partition_keys.find(read_field.Name());
        if (iter != partition_keys.end()) {
            partition_info.partition_read_schema.push_back(read_field);
            partition_info.idx_in_target_read_schema.push_back(
                exist_field_info.idx_in_target_read_schema[i]);
            partition_info.idx_in_partition.push_back(iter->second);
        }
    }
    if (partition_info.idx_in_target_read_schema.empty()) {
        return std::optional<PartitionInfo>();
    }
    PAIMON_ASSIGN_OR_RAISE(partition_info.partition_filter,
                           PredicateUtils::CreatePickedFieldFilter(predicate_, partition_keys));
    return std::optional<PartitionInfo>(partition_info);
}

}  // namespace paimon
