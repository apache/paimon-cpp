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

#include "paimon/core/partition/range_partition.h"

#include <algorithm>
#include <iterator>
#include <limits>
#include <optional>

#include "fmt/format.h"
#include "paimon/common/data/binary_row.h"
#include "paimon/common/utils/options_utils.h"
#include "paimon/common/utils/string_utils.h"
#include "paimon/defs.h"
#include "paimon/predicate/compound_predicate.h"
#include "paimon/predicate/function.h"
#include "paimon/predicate/leaf_predicate.h"
#include "paimon/predicate/literal.h"
#include "paimon/status.h"
#include "rapidjson/document.h"

namespace paimon {
namespace {

constexpr char kDynamicConfPrefix[] = "paimon.dynamic.range.partition.conf.";
constexpr char kStaticConfPrefix[] = "paimon.static.range.partition.conf.";
constexpr char kRuleBasedPruningEnabled[] = "range-partition.rule-based-pruning.enabled";

struct RangeColumn {
    std::string name;
    std::string label_prefix;
};

/// Join the pieces `<prefix><n>` in the order of n and parse them, nullopt if there is none.
Result<std::optional<rapidjson::Document>> ParseConf(
    const std::map<std::string, std::string>& options, const std::string& prefix) {
    std::multimap<int32_t, std::string> pieces;
    for (auto iter = options.lower_bound(prefix);
         iter != options.end() && StringUtils::StartsWith(iter->first, prefix); ++iter) {
        // Like Java, put pieces without a numeric suffix last.
        std::optional<int32_t> idx =
            StringUtils::StringToValue<int32_t>(iter->first.substr(prefix.size()));
        pieces.emplace(idx.value_or(std::numeric_limits<int32_t>::max()), iter->second);
    }
    if (pieces.empty()) {
        return std::optional<rapidjson::Document>();
    }
    std::string json;
    for (const auto& [_, piece] : pieces) {
        json += piece;
    }
    rapidjson::Document conf;
    conf.Parse(json);
    if (conf.HasParseError() || !conf.IsObject()) {
        return Status::Invalid(fmt::format("invalid range partition conf {}*: {}", prefix, json));
    }
    return std::optional<rapidjson::Document>(std::move(conf));
}

Result<std::vector<RangeColumn>> ParseColumns(const rapidjson::Document& conf) {
    auto cols = conf.FindMember("cols");
    if (cols == conf.MemberEnd() || !cols->value.IsArray()) {
        return Status::Invalid("range partition conf needs an array 'cols'");
    }
    std::vector<RangeColumn> columns;
    for (const auto& col : cols->value.GetArray()) {
        if (!col.IsObject() || col.MemberCount() != 1 || !col.MemberBegin()->value.IsString()) {
            return Status::Invalid("range partition conf needs one {column: prefix} per col");
        }
        columns.push_back(
            {col.MemberBegin()->name.GetString(), col.MemberBegin()->value.GetString()});
    }
    return columns;
}

/// Parse the raw values of a rule for a single range column, e.g. `[["a","b"]]`.
Result<std::set<std::string>> ParseRule(const rapidjson::Value& rule) {
    if (!rule.IsArray() || rule.Size() != 1 || !rule[0].IsArray() || rule[0].Empty()) {
        return Status::Invalid("range partition rule needs one non-empty value set per column");
    }
    std::set<std::string> values;
    for (const auto& value : rule[0].GetArray()) {
        if (!value.IsString()) {
            return Status::Invalid("range partition rule needs string values");
        }
        values.insert(value.GetString());
    }
    return values;
}

/// Raw values of `column` that can satisfy `predicate`, nullopt if they are not a finite set.
std::optional<std::set<std::string>> GetMatchingValues(const std::shared_ptr<Predicate>& predicate,
                                                       const std::string& column) {
    std::optional<std::set<std::string>> result;
    if (auto leaf = std::dynamic_pointer_cast<LeafPredicate>(predicate)) {
        Function::Type type = leaf->GetFunction().GetType();
        if (leaf->FieldName() != column || leaf->GetFieldType() != FieldType::STRING ||
            (type != Function::Type::EQUAL && type != Function::Type::IN)) {
            return std::nullopt;
        }
        result.emplace();
        for (const auto& literal : leaf->Literals()) {
            if (!literal.IsNull()) {
                result->insert(literal.GetValue<std::string>());
            }
        }
    } else if (auto compound = std::dynamic_pointer_cast<CompoundPredicate>(predicate)) {
        bool is_or = compound->GetFunction().GetType() == Function::Type::OR;
        for (const auto& child : compound->Children()) {
            std::optional<std::set<std::string>> values = GetMatchingValues(child, column);
            if (!values) {
                if (is_or) {
                    return std::nullopt;
                }
            } else if (!result) {
                result = std::move(values);
            } else if (is_or) {
                result->merge(*values);
            } else {
                std::set<std::string> intersection;
                std::set_intersection(result->begin(), result->end(), values->begin(),
                                      values->end(),
                                      std::inserter(intersection, intersection.end()));
                result = std::move(intersection);
            }
        }
    }
    return result;
}

}  // namespace

Result<std::set<std::string>> RangePartition::GetPartitionKeys(
    const std::map<std::string, std::string>& options) {
    PAIMON_ASSIGN_OR_RAISE(std::optional<rapidjson::Document> conf,
                           ParseConf(options, kDynamicConfPrefix));
    if (!conf) {
        PAIMON_ASSIGN_OR_RAISE(conf, ParseConf(options, kStaticConfPrefix));
    }
    std::set<std::string> partition_keys;
    if (conf) {
        PAIMON_ASSIGN_OR_RAISE(std::vector<RangeColumn> columns, ParseColumns(*conf));
        for (const auto& column : columns) {
            partition_keys.insert(column.name);
        }
    }
    return partition_keys;
}

Result<std::unique_ptr<RangePartitionPruner>> RangePartitionPruner::Create(
    const std::map<std::string, std::string>& options,
    const std::vector<std::string>& partition_keys, const std::shared_ptr<Predicate>& predicate) {
    PAIMON_ASSIGN_OR_RAISE(bool enabled, OptionsUtils::GetValueFromMap<bool>(
                                             options, kRuleBasedPruningEnabled, false));
    if (!enabled) {
        return std::unique_ptr<RangePartitionPruner>();
    }
    PAIMON_ASSIGN_OR_RAISE(std::optional<rapidjson::Document> conf,
                           ParseConf(options, kDynamicConfPrefix));
    if (!conf) {
        return std::unique_ptr<RangePartitionPruner>();
    }
    PAIMON_ASSIGN_OR_RAISE(std::vector<RangeColumn> columns, ParseColumns(*conf));
    // With several range columns, the label of a column also depends on the columns before it.
    if (columns.size() != 1) {
        return std::unique_ptr<RangePartitionPruner>();
    }
    const auto& [name, label_prefix] = columns[0];
    auto key_iter = std::find(partition_keys.begin(), partition_keys.end(), name);
    std::optional<std::set<std::string>> matching_values = GetMatchingValues(predicate, name);
    auto rules = conf->FindMember("rules");
    if (key_iter == partition_keys.end() || !matching_values || rules == conf->MemberEnd() ||
        !rules->value.IsArray()) {
        return std::unique_ptr<RangePartitionPruner>();
    }

    std::set<std::string> values_without_rule = *matching_values;
    std::set<std::string> labels = {label_prefix};
    std::set<std::string> matching_labels;
    for (const auto& rule : rules->value.GetArray()) {
        PAIMON_ASSIGN_OR_RAISE(std::set<std::string> values, ParseRule(rule));
        std::string label = label_prefix + *values.rbegin();
        for (const auto& value : values) {
            if (matching_values->count(value) > 0) {
                matching_labels.insert(label);
                values_without_rule.erase(value);
            }
        }
        labels.insert(std::move(label));
    }
    if (!values_without_rule.empty()) {
        matching_labels.insert(label_prefix);
    }
    for (const auto& label : matching_labels) {
        labels.erase(label);
    }
    return std::unique_ptr<RangePartitionPruner>(new RangePartitionPruner(
        static_cast<int32_t>(key_iter - partition_keys.begin()), std::move(labels)));
}

bool RangePartitionPruner::ShouldRead(const BinaryRow& partition) const {
    return partition.IsNullAt(partition_idx_) ||
           pruned_labels_.count(partition.GetString(partition_idx_).ToString()) == 0;
}

}  // namespace paimon
