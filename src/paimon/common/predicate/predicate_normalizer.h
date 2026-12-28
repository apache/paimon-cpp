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

#include <algorithm>
#include <memory>
#include <set>
#include <string>
#include <utility>
#include <vector>

#include "arrow/type.h"
#include "paimon/predicate/compound_predicate.h"
#include "paimon/predicate/leaf_predicate.h"
#include "paimon/predicate/predicate_builder.h"
#include "paimon/predicate/predicate_utils.h"
#include "paimon/result.h"

namespace paimon {

/// Flattens nested AND or OR predicates with the same operator while preserving mixed subtrees.
/// Optionally removes redundant IS NOT NULL checks from conjunctions.
class PredicateNormalizer {
 public:
    PredicateNormalizer() = delete;
    ~PredicateNormalizer() = delete;

    static Result<std::shared_ptr<Predicate>> Normalize(const std::shared_ptr<Predicate>& predicate,
                                                        bool prune_redundant_is_not_null) {
        auto compound = std::dynamic_pointer_cast<CompoundPredicate>(predicate);
        if (!compound) {
            return predicate;
        }
        auto type = compound->GetFunction().GetType();
        if (type != Function::Type::AND && type != Function::Type::OR) {
            return Status::Invalid("Unsupported compound predicate: ", predicate->ToString());
        }

        std::vector<std::shared_ptr<Predicate>> children;
        children.reserve(compound->Children().size());
        PredicateUtils::SplitCompound(type, predicate, &children);
        if (prune_redundant_is_not_null && type == Function::Type::AND) {
            PruneRedundantIsNotNull(&children);
        }
        for (auto& child : children) {
            PAIMON_ASSIGN_OR_RAISE(child, Normalize(child, prune_redundant_is_not_null));
        }
        if (children.size() > 1 && children == compound->Children()) {
            return predicate;
        }
        return type == Function::Type::AND ? PredicateBuilder::And(children)
                                           : PredicateBuilder::Or(children);
    }

    /// Resolve each field referenced by the predicate once, in field name order.
    static Result<arrow::FieldVector> GetPredicateFields(
        const std::shared_ptr<Predicate>& predicate,
        const std::shared_ptr<arrow::Schema>& read_schema) {
        std::set<std::string> names;
        PAIMON_RETURN_NOT_OK(PredicateUtils::GetAllNames(predicate, &names));
        arrow::FieldVector fields;
        fields.reserve(names.size());
        for (const auto& name : names) {
            auto field = read_schema->GetFieldByName(name);
            if (!field) {
                return Status::Invalid("Predicate field ", name,
                                       " is missing from the read schema");
            }
            fields.push_back(std::move(field));
        }
        return fields;
    }

 private:
    static void PruneRedundantIsNotNull(std::vector<std::shared_ptr<Predicate>>* children) {
        std::set<std::string> constrained_fields;
        for (const auto& child : *children) {
            auto leaf = std::dynamic_pointer_cast<LeafPredicate>(child);
            if (leaf && IsNullRejecting(leaf->GetFunction().GetType())) {
                constrained_fields.insert(leaf->FieldName());
            }
        }
        if (!constrained_fields.empty()) {
            std::erase_if(*children, [&](const auto& child) {
                auto leaf = std::dynamic_pointer_cast<LeafPredicate>(child);
                return leaf && leaf->GetFunction().GetType() == Function::Type::IS_NOT_NULL &&
                       constrained_fields.count(leaf->FieldName()) > 0;
            });
        }
    }

    // These predicates cannot match a row whose tested field is null.
    static bool IsNullRejecting(Function::Type type) {
        switch (type) {
            case Function::Type::EQUAL:
            case Function::Type::NOT_EQUAL:
            case Function::Type::GREATER_THAN:
            case Function::Type::GREATER_OR_EQUAL:
            case Function::Type::LESS_THAN:
            case Function::Type::LESS_OR_EQUAL:
            case Function::Type::IN:
            case Function::Type::NOT_IN:
            case Function::Type::STARTS_WITH:
            case Function::Type::ENDS_WITH:
            case Function::Type::CONTAINS:
            case Function::Type::LIKE:
            case Function::Type::ARRAY_CONTAINS:
            case Function::Type::ARRAYS_OVERLAP:
            case Function::Type::ARRAY_CONTAINS_ALL:
                return true;
            default:
                return false;
        }
    }
};

}  // namespace paimon
