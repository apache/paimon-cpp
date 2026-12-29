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
#include <set>
#include <string>
#include <utility>
#include <vector>

#include "paimon/predicate/predicate.h"
#include "paimon/result.h"

namespace paimon {
class BinaryRow;
class CoreOptions;

/// Range partitioning stores an encoded label instead of the raw value in the partition of a file,
/// while the file itself keeps the raw value. For example, rows with `event` = `a` or `b` may share
/// the partition `event=~b`.
///
/// The table options declare it as a JSON document, split into pieces `<prefix>0`, `<prefix>1`, ...
/// where `<prefix>` is `paimon.dynamic.range.partition.conf.` or
/// `paimon.static.range.partition.conf.`:
/// `{"cols":[{"event":"~"}],"rules":[[["a","b"]],[["c"]]]}`.
/// Each dynamic rule groups raw values under the label prefix + largest value (`~b`, `~c`). Values
/// without a rule go to the label that is the prefix alone (`~`).
class RangePartition {
 public:
    RangePartition() = delete;
    ~RangePartition() = delete;

    /// Partition keys whose raw values must be read from data files.
    ///
    /// @param options The table options.
    /// @return The range partition keys, empty if the table declares none.
    static Result<std::set<std::string>> GetPartitionKeys(
        const std::map<std::string, std::string>& options);
};

/// Skips partitions whose label cannot hold a raw value that matches the predicate.
///
/// Labels are decoded with the current rules, which is only valid if the rules have not changed
/// since the partitions were written. Pruning therefore has to be enabled explicitly with
/// `range-partition.rule-based-pruning.enabled`.
class RangePartitionPruner {
 public:
    /// @param options The core options of the table.
    /// @param partition_keys All partition keys, in partition row order.
    /// @param predicate The predicate on raw values, nullable.
    /// @return A pruner, or nullptr if nothing can be pruned.
    static Result<std::unique_ptr<RangePartitionPruner>> Create(
        const CoreOptions& options, const std::vector<std::string>& partition_keys,
        const std::shared_ptr<Predicate>& predicate);

    /// @param partition A partition row with all partition keys.
    /// @return Whether the partition may contain matching rows.
    bool ShouldRead(const BinaryRow& partition) const;

 private:
    RangePartitionPruner(int32_t partition_idx, std::set<std::string> pruned_labels)
        : partition_idx_(partition_idx), pruned_labels_(std::move(pruned_labels)) {}

    int32_t partition_idx_;
    std::set<std::string> pruned_labels_;
};

}  // namespace paimon
