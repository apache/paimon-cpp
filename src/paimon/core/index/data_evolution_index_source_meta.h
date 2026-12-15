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

#include <cstddef>
#include <cstdint>
#include <memory>

#include "paimon/result.h"

namespace paimon {
class Bytes;
class IndexFileMeta;
class MemoryPool;

/// Snapshot and table schema used to build a Data Evolution global index.
class DataEvolutionIndexSourceMeta final {
 public:
    static constexpr int64_t kUnknownSchemaId = -1;

    static Result<DataEvolutionIndexSourceMeta> Create(int64_t scan_snapshot_id);
    static Result<DataEvolutionIndexSourceMeta> Create(int64_t scan_snapshot_id,
                                                       int64_t source_schema_id);

    int64_t ScanSnapshotId() const {
        return scan_snapshot_id_;
    }

    int64_t SourceSchemaId() const {
        return source_schema_id_;
    }

    Result<std::shared_ptr<Bytes>> Serialize(const std::shared_ptr<MemoryPool>& pool) const;
    static bool IsDataEvolutionMeta(const char* data, size_t length);
    static Result<DataEvolutionIndexSourceMeta> Deserialize(const char* data, size_t length);
    static Result<DataEvolutionIndexSourceMeta> FromIndexFile(const IndexFileMeta& index_file);

 private:
    DataEvolutionIndexSourceMeta(int64_t scan_snapshot_id, int64_t source_schema_id)
        : scan_snapshot_id_(scan_snapshot_id), source_schema_id_(source_schema_id) {}

    int64_t scan_snapshot_id_;
    int64_t source_schema_id_;
};

}  // namespace paimon
