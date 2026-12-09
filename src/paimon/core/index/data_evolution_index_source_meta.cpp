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

#include "paimon/core/index/data_evolution_index_source_meta.h"

#include <string_view>

#include "fmt/format.h"
#include "paimon/common/io/byte_array_output_stream.h"
#include "paimon/common/io/data_output_stream.h"
#include "paimon/core/index/index_file_meta.h"
#include "paimon/io/byte_array_input_stream.h"
#include "paimon/io/data_input_stream.h"

namespace paimon {
namespace {
constexpr std::string_view kMagic = "DEIX";
constexpr int32_t kLegacyVersion = 1;
constexpr int32_t kVersion = 2;
constexpr size_t kLegacySize = kMagic.size() + sizeof(int32_t) + sizeof(int64_t);
constexpr size_t kSize = kLegacySize + sizeof(int64_t);
}  // namespace

Result<DataEvolutionIndexSourceMeta> DataEvolutionIndexSourceMeta::Create(
    int64_t scan_snapshot_id) {
    return Create(scan_snapshot_id, kUnknownSchemaId);
}

Result<DataEvolutionIndexSourceMeta> DataEvolutionIndexSourceMeta::Create(
    int64_t scan_snapshot_id, int64_t source_schema_id) {
    if (scan_snapshot_id <= 0) {
        return Status::Invalid("Scan snapshot id must be positive.");
    }
    if (source_schema_id < kUnknownSchemaId) {
        return Status::Invalid("Source schema id must be -1 or non-negative.");
    }
    return DataEvolutionIndexSourceMeta(scan_snapshot_id, source_schema_id);
}

Result<std::shared_ptr<Bytes>> DataEvolutionIndexSourceMeta::Serialize(
    const std::shared_ptr<MemoryPool>& pool) const {
    if (!pool) {
        return Status::Invalid("Cannot serialize index source metadata with a null memory pool.");
    }
    ByteArrayOutputStream buffer(std::make_unique<MemorySegmentOutputStream>(kSize, pool));
    DataOutputStream output(&buffer);
    PAIMON_RETURN_NOT_OK(buffer.Write(kMagic.data(), kMagic.size()));
    PAIMON_RETURN_NOT_OK(output.WriteValue(kVersion));
    PAIMON_RETURN_NOT_OK(output.WriteValue(scan_snapshot_id_));
    PAIMON_RETURN_NOT_OK(output.WriteValue(source_schema_id_));
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<Bytes> bytes, buffer.Finish(pool.get()));
    return bytes;
}

bool DataEvolutionIndexSourceMeta::IsDataEvolutionMeta(const char* data, size_t length) {
    return data && length >= kMagic.size() && std::string_view(data, kMagic.size()) == kMagic;
}

Result<DataEvolutionIndexSourceMeta> DataEvolutionIndexSourceMeta::Deserialize(const char* data,
                                                                               size_t length) {
    if (!IsDataEvolutionMeta(data, length)) {
        return Status::Invalid("Not data-evolution index source metadata.");
    }
    if (length > kSize) {
        return Status::Invalid(
            "Unexpected trailing bytes in data-evolution index source metadata.");
    }
    DataInputStream input(
        std::make_shared<ByteArrayInputStream>(data + kMagic.size(), length - kMagic.size()));
    PAIMON_ASSIGN_OR_RAISE(int32_t version, input.ReadValue<int32_t>());
    if (version != kLegacyVersion && version != kVersion) {
        return Status::Invalid(
            fmt::format("Unsupported data-evolution index source version: {}.", version));
    }
    if (length != (version == kVersion ? kSize : kLegacySize)) {
        return Status::Invalid("Invalid data-evolution index source metadata length.");
    }
    PAIMON_ASSIGN_OR_RAISE(int64_t scan_snapshot_id, input.ReadValue<int64_t>());
    int64_t source_schema_id = kUnknownSchemaId;
    if (version == kVersion) {
        PAIMON_ASSIGN_OR_RAISE(source_schema_id, input.ReadValue<int64_t>());
    }
    return Create(scan_snapshot_id, source_schema_id);
}

Result<DataEvolutionIndexSourceMeta> DataEvolutionIndexSourceMeta::FromIndexFile(
    const IndexFileMeta& index_file) {
    const auto& meta = index_file.GetGlobalIndexMeta();
    if (!meta || !meta->source_meta ||
        !IsDataEvolutionMeta(meta->source_meta->data(), meta->source_meta->size())) {
        return Status::Invalid(fmt::format("Index file {} has no data-evolution source metadata.",
                                           index_file.FileName()));
    }
    return Deserialize(meta->source_meta->data(), meta->source_meta->size());
}

}  // namespace paimon
