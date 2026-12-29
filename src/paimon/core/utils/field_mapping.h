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

#pragma once
#include <cstdint>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "arrow/type.h"
#include "paimon/common/types/data_field.h"
#include "paimon/core/casting/cast_executor.h"
#include "paimon/core/partition/partition_info.h"
#include "paimon/predicate/predicate.h"
#include "paimon/result.h"

namespace paimon {
struct FieldMapping {
    FieldMapping(const std::optional<PartitionInfo>& _partition_info,
                 const NonPartitionInfo& _non_partition_info,
                 const std::optional<NonExistFieldInfo>& _non_exist_field_info)
        : partition_info(_partition_info),
          non_partition_info(_non_partition_info),
          non_exist_field_info(_non_exist_field_info) {}

    static Result<std::shared_ptr<arrow::Schema>> GetPartitionSchema(
        const std::shared_ptr<arrow::Schema>& schema,
        const std::vector<std::string>& partition_keys);

    std::optional<PartitionInfo> partition_info = std::nullopt;
    NonPartitionInfo non_partition_info;
    std::optional<NonExistFieldInfo> non_exist_field_info = std::nullopt;
};
class LeafPredicateImpl;

class FieldMappingBuilder {
 public:
    static Result<std::unique_ptr<FieldMappingBuilder>> Create(
        const std::shared_ptr<arrow::Schema>& source_schema,
        const std::shared_ptr<arrow::Schema>& read_schema,
        const std::vector<std::string>& partition_keys,
        const std::shared_ptr<Predicate>& predicate);

    Result<std::unique_ptr<FieldMapping>> CreateFieldMapping(
        const std::vector<DataField>& data_fields) const;

    /// Builds a field mapping as if `prefix_fields` were prepended to `data_fields`, without
    /// copying `data_fields`.
    Result<std::unique_ptr<FieldMapping>> CreateFieldMappingWithPrefixFields(
        const std::vector<DataField>& prefix_fields,
        const std::vector<DataField>& data_fields) const;
    Result<std::unique_ptr<FieldMapping>> CreateFieldMapping(
        const std::shared_ptr<arrow::Schema>& data_schema) const;

    /// Maps the predicate to physical fields for pushdown without building a read projection.
    Result<std::shared_ptr<Predicate>> CreateDataFilters(
        const std::vector<DataField>& data_fields) const;

    /// Map current table field names to file field names by field ID, independently of projection.
    /// Fields absent from the file schema are omitted.
    static std::map<std::string, std::string> CreateFieldNameMapping(
        const std::vector<DataField>& table_fields, const std::vector<DataField>& data_fields);

    int32_t GetReadFieldCount() const {
        return read_fields_.size();
    }

    static Result<std::vector<std::shared_ptr<CastExecutor>>> CreateDataCastExecutors(
        const std::vector<DataField>& read_fields, const std::vector<DataField>& data_fields);

    static Result<std::optional<std::shared_ptr<Predicate>>> ReconstructPredicateWithDataFields(
        const std::shared_ptr<Predicate>& predicate,
        const std::map<std::string, DataField>& field_name_to_read_fields,
        const std::map<int32_t, std::pair<int32_t, DataField>>& field_id_to_data_fields);

 private:
    FieldMappingBuilder(const std::vector<DataField>& read_fields,
                        const std::vector<std::string>& partition_keys,
                        const std::shared_ptr<Predicate>& predicate,
                        const std::map<std::string, DataField>& predicate_fields);

    Result<NonPartitionInfo> CreateNonPartitionInfo(
        const std::vector<const DataField*>& matched_data_fields,
        const std::vector<int32_t>& matched_data_indices, const ExistFieldInfo& exist_field_info,
        const std::map<std::string, int32_t>& partition_keys) const;
    Result<std::shared_ptr<Predicate>> CreateDataFilters(
        const std::vector<const DataField*>& matched_data_fields,
        const std::vector<int32_t>& matched_data_indices) const;

    static Result<std::optional<std::shared_ptr<Predicate>>> ReconstructLeafPredicate(
        const std::shared_ptr<LeafPredicateImpl>& leaf_predicate,
        const std::map<std::string, DataField>& field_name_to_read_fields,
        const std::map<int32_t, std::pair<int32_t, DataField>>& field_id_to_data_fields);

    Result<std::optional<PartitionInfo>> CreatePartitionInfo(
        const ExistFieldInfo& exist_field_info,
        const std::map<std::string, int32_t>& partition_keys) const;

 private:
    std::vector<DataField> read_fields_;
    std::unordered_map<int32_t, int32_t> field_id_to_target_idx_;
    int32_t num_mapped_fields_;
    std::vector<std::string> partition_keys_;
    std::shared_ptr<Predicate> predicate_;
    std::map<std::string, DataField> predicate_fields_;
};

}  // namespace paimon
