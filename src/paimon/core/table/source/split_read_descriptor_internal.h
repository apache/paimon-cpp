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
#include <string>
#include <unordered_set>
#include <vector>

#include "paimon/core/table/source/plan_impl.h"
#include "paimon/status.h"

namespace paimon {
class CoreOptions;
class FileSystem;
class ManifestEntry;
class ScanContext;
class Snapshot;
class TableSchema;

/// Provenance retained only by an eligible, ordinary batch scan. Filters, restricted
/// views, wrappers and arbitrary user implementations of Plan cannot opt into it.
struct PhysicalReadBinding {
    static std::shared_ptr<const PhysicalReadBinding> Bind(
        const ScanContext& scan, const std::string& root,
        const std::shared_ptr<TableSchema>& schema, const CoreOptions& options);
    Status Validate(const Snapshot& snapshot, const std::vector<ManifestEntry>& entries,
                    int32_t buckets) const;

    std::string root;
    std::string schema_json;
    std::shared_ptr<TableSchema> schema;
    std::map<std::string, std::string> options;
    std::shared_ptr<FileSystem> file_system;
    int64_t snapshot_id;
    std::unordered_set<int32_t> field_ids;
};

class PhysicalReadPlanImpl final : public PlanImpl {
 public:
    PhysicalReadPlanImpl(int64_t id, const std::vector<std::shared_ptr<Split>>& splits,
                         const std::shared_ptr<const PhysicalReadBinding>& binding)
        : PlanImpl(id, splits), binding(binding) {}

    const std::shared_ptr<const PhysicalReadBinding> binding;
};
}  // namespace paimon
