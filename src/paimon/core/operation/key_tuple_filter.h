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

#pragma once

#include <cstdint>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "paimon/common/data/binary_row.h"
#include "paimon/defs.h"
#include "paimon/result.h"

namespace paimon {
class FieldsComparator;
class ManifestEntry;
class MemoryPool;
class Predicate;
class TableSchema;

/// Filters key-value data files by comparing a target primary-key equality prefix tuple
/// against each file's lexicographic `[min_key, max_key]` bounds.
class KeyTupleFilter {
 public:
    /// Build a `KeyTupleFilter` from a key predicate and table schema.
    ///
    /// Extracts non-null EQUAL leaf predicates from top-level AND conjuncts that form a contiguous
    /// leading prefix of `trimmed_pk`. Returns `nullptr` when tuple pruning does not apply or
    /// cannot be performed safely.
    ///
    /// @param key_predicate The key predicate on trimmed primary key fields.
    /// @param table_schema The current table schema.
    /// @param trimmed_pk Ordered trimmed primary key column names.
    /// @param pool Memory pool used to allocate the target tuple `BinaryRow`.
    /// @return A `KeyTupleFilter`, `nullptr` when tuple pruning is not applicable, or an error
    ///         Status if schema lookup fails.
    static Result<std::unique_ptr<KeyTupleFilter>> Create(
        const std::shared_ptr<Predicate>& key_predicate,
        const std::shared_ptr<TableSchema>& table_schema,
        const std::vector<std::string>& trimmed_pk, const std::shared_ptr<MemoryPool>& pool);

    ~KeyTupleFilter();

    /// Returns true if `entry` may contain rows matching the target key prefix, or false if
    /// `entry` can be safely pruned using its `[min_key, max_key]` bounds.
    /// @note Thread-safe.
    bool Test(const ManifestEntry& entry) const;

 private:
    KeyTupleFilter(int64_t schema_id, int32_t trimmed_pk_count, std::shared_ptr<MemoryPool> pool,
                   std::unique_ptr<FieldsComparator> comparator, BinaryRow target_key_tuple,
                   std::vector<std::pair<int32_t, FieldType>> float_prefix_fields);

    static bool HasNaNInFields(const BinaryRow& row,
                               const std::vector<std::pair<int32_t, FieldType>>& float_fields);

    int64_t schema_id_;
    int32_t trimmed_pk_count_;
    // Keep pool_ before target_key_tuple_ so target_key_tuple_'s Bytes outlive nothing in pool_.
    std::shared_ptr<MemoryPool> pool_;
    std::unique_ptr<FieldsComparator> comparator_;
    BinaryRow target_key_tuple_;
    std::vector<std::pair<int32_t, FieldType>> float_prefix_fields_;
};

}  // namespace paimon
