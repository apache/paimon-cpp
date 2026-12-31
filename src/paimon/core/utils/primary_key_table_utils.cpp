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

#include "paimon/core/utils/primary_key_table_utils.h"

#include <algorithm>
#include <cstdint>
#include <map>
#include <optional>
#include <set>
#include <utility>

#include "fmt/format.h"
#include "paimon/common/types/data_field.h"
#include "paimon/common/utils/fields_comparator.h"
#include "paimon/common/utils/object_utils.h"
#include "paimon/core/core_options.h"
#include "paimon/core/index/pk/primary_key_index_definitions.h"
#include "paimon/core/mergetree/compact/aggregate/aggregate_merge_function.h"
#include "paimon/core/mergetree/compact/deduplicate_merge_function.h"
#include "paimon/core/mergetree/compact/first_row_merge_function.h"
#include "paimon/core/mergetree/compact/merge_function.h"
#include "paimon/core/mergetree/compact/partial_update_merge_function.h"
#include "paimon/core/schema/table_schema.h"
#include "paimon/core/table/source/data_split_impl.h"
#include "paimon/options/merge_engine.h"
#include "paimon/predicate/predicate_utils.h"
#include "paimon/status.h"

namespace arrow {
class Schema;
}  // namespace arrow

namespace paimon {

bool PrimaryKeyTableUtils::CanReadRaw(const DataSplitImpl& split, bool is_indexed_split,
                                      bool force_keep_delete) {
    bool matched =
        !force_keep_delete && !split.IsStreaming() && (is_indexed_split || split.RawConvertible());
    if (matched) {
        // for legacy version, we are not sure if there are delete rows, but in order to be
        // compatible with the query acceleration of the OLAP engine, we have generated raw
        // files.
        // Here, for the sake of correctness, we still need to perform drop delete filtering.
        for (const auto& file : split.DataFiles()) {
            if (file == nullptr || file->delete_row_count == std::nullopt ||
                file->delete_row_count.value() != 0) {
                return false;
            }
        }
    }
    return matched;
}

Result<std::shared_ptr<Predicate>> PrimaryKeyTableUtils::ExtractKeyPredicate(
    const TableSchema& table_schema, const std::shared_ptr<Predicate>& predicate) {
    if (!predicate) {
        return predicate;
    }
    PAIMON_ASSIGN_OR_RAISE(std::vector<std::string> trimmed_primary_key_names,
                           table_schema.TrimmedPrimaryKeys());
    // Only key predicates are safe before merging. Virtual fields such as _SEQUENCE_NUMBER
    // are absent from the table schema and must also be excluded from pre-merge filtering.
    return PredicateUtils::CreatePickedFieldFilter(
        predicate, ObjectUtils::CreateIdentifierToIndexMap(trimmed_primary_key_names));
}

Status PrimaryKeyTableUtils::CompleteSequenceFields(const TableSchema& table_schema,
                                                    const CoreOptions& options,
                                                    std::vector<DataField>* read_fields) {
    const auto& sequence_field_names = options.GetSequenceField();
    if (!sequence_field_names.empty()) {
        std::set<std::string> read_field_names;
        for (const auto& field : *read_fields) {
            read_field_names.insert(field.Name());
        }
        for (const auto& sequence_field_name : sequence_field_names) {
            if (read_field_names.insert(sequence_field_name).second) {
                PAIMON_ASSIGN_OR_RAISE(DataField sequence_field,
                                       table_schema.GetField(sequence_field_name));
                read_fields->push_back(std::move(sequence_field));
            }
        }
    }
    if (options.GetMergeEngine() == MergeEngine::PARTIAL_UPDATE) {
        std::map<std::string, std::vector<std::string>> value_field_to_seq_group_field;
        std::set<std::string> seq_group_key_set;
        PAIMON_RETURN_NOT_OK(PartialUpdateMergeFunction::ParseSequenceGroupFields(
            options, &value_field_to_seq_group_field, &seq_group_key_set));
        PAIMON_RETURN_NOT_OK(PartialUpdateMergeFunction::CompleteSequenceGroupFields(
            table_schema, options, value_field_to_seq_group_field, read_fields));
    }
    return Status::OK();
}

Result<std::unique_ptr<MergeFunction>> PrimaryKeyTableUtils::CreateMergeFunction(
    const std::shared_ptr<arrow::Schema>& value_schema,
    const std::vector<std::string>& primary_keys, const CoreOptions& options,
    const std::shared_ptr<MemoryPool>& pool) {
    auto merge_engine = options.GetMergeEngine();
    std::unique_ptr<MergeFunction> merge_function;
    if (merge_engine == MergeEngine::DEDUPLICATE) {
        merge_function = std::make_unique<DeduplicateMergeFunction>(options.IgnoreDelete());
    } else if (merge_engine == MergeEngine::FIRST_ROW) {
        merge_function = std::make_unique<FirstRowMergeFunction>(options.IgnoreDelete());
    } else if (merge_engine == MergeEngine::AGGREGATE) {
        PAIMON_ASSIGN_OR_RAISE(merge_function, AggregateMergeFunction::Create(
                                                   value_schema, primary_keys, options, pool));
    } else if (merge_engine == MergeEngine::PARTIAL_UPDATE) {
        std::map<std::string, std::vector<std::string>> value_field_to_seq_group_field;
        std::set<std::string> seq_group_key_set;
        PAIMON_RETURN_NOT_OK(PartialUpdateMergeFunction::ParseSequenceGroupFields(
            options, &value_field_to_seq_group_field, &seq_group_key_set));
        PAIMON_ASSIGN_OR_RAISE(
            merge_function, PartialUpdateMergeFunction::Create(value_schema, primary_keys, options,
                                                               value_field_to_seq_group_field,
                                                               seq_group_key_set, pool));
    } else {
        return Status::Invalid(
            "only support deduplicate/partial-update/aggregation/first-row merge engine.");
    }
    return merge_function;
}

Result<std::unique_ptr<FieldsComparator>> PrimaryKeyTableUtils::CreateSequenceFieldsComparator(
    const std::vector<DataField>& value_fields, const CoreOptions& options) {
    auto sequence_field_names = options.GetSequenceField();
    if (sequence_field_names.empty()) {
        return std::unique_ptr<FieldsComparator>();
    }
    std::map<std::string, int32_t> value_field_name_to_idx =
        ObjectUtils::CreateIdentifierToIndexMap(
            value_fields, [](const DataField& field) -> std::string { return field.Name(); });

    std::vector<int32_t> sort_field_idxs;
    for (const auto& seq_field_name : sequence_field_names) {
        auto iter = value_field_name_to_idx.find(seq_field_name);
        if (iter == value_field_name_to_idx.end()) {
            return Status::Invalid(
                fmt::format("sequence field {} does not in value fields", seq_field_name));
        } else {
            sort_field_idxs.push_back(iter->second);
        }
    }
    return FieldsComparator::Create(value_fields, sort_field_idxs,
                                    options.SequenceFieldSortOrderIsAscending());
}

Status PrimaryKeyTableUtils::ValidateRealtimeOptions(const CoreOptions& options,
                                                     const TableSchema& schema) {
    if (options.GetBucket() <= 0) {
        return Status::NotImplemented("PK realtime requires fixed buckets");
    }
    if (options.GetMergeEngine() != MergeEngine::DEDUPLICATE &&
        options.GetMergeEngine() != MergeEngine::PARTIAL_UPDATE) {
        return Status::NotImplemented(
            "PK realtime supports only the DEDUPLICATE and PARTIAL_UPDATE merge engines");
    }
    if (options.GetMergeEngine() == MergeEngine::PARTIAL_UPDATE &&
        options.DeletionVectorsEnabled()) {
        return Status::NotImplemented(
            "PK realtime partial-update does not support deletion vectors");
    }
    if (options.DataEvolutionEnabled()) {
        return Status::NotImplemented("PK realtime does not support data evolution");
    }
    if (options.GetMergeEngine() == MergeEngine::DEDUPLICATE && options.IgnoreDelete()) {
        return Status::NotImplemented("PK realtime requires default delete behavior");
    }
    if (!options.GetSequenceField().empty()) {
        return Status::NotImplemented("PK realtime does not support sequence.field");
    }
    if (!options.SequenceFieldSortOrderIsAscending()) {
        return Status::NotImplemented(
            "PK realtime supports only ascending sequence.field.sort-order");
    }
    if (options.GetChangelogProducer() != ChangelogProducer::NONE) {
        return Status::NotImplemented("PK realtime supports only the NONE changelog producer");
    }
    if (options.NeedLookup() && !options.DeletionVectorsEnabled()) {
        return Status::NotImplemented("PK realtime does not support lookup");
    }
    PAIMON_ASSIGN_OR_RAISE(std::vector<DataField> primary_key_fields,
                           schema.TrimmedPrimaryKeyFields());
    for (const DataField& field : primary_key_fields) {
        if (field.Type()->id() == arrow::Type::FLOAT || field.Type()->id() == arrow::Type::DOUBLE) {
            return Status::NotImplemented(
                "PK realtime does not support FLOAT or DOUBLE primary keys");
        }
    }
    if (options.GlobalIndexEnabled()) {
        PAIMON_ASSIGN_OR_RAISE(PrimaryKeyIndexDefinitions definitions,
                               PrimaryKeyIndexDefinitions::Create(schema));
        if (!definitions.Definitions().empty()) {
            return Status::NotImplemented("PK realtime does not support global indexes");
        }
    }
    return Status::OK();
}

}  // namespace paimon
