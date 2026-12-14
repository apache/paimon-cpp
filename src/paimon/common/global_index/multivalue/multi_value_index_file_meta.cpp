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
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include "paimon/common/global_index/multivalue/multi_value_index_file_meta.h"

#include <cstring>
#include <utility>

#include "fmt/format.h"
#include "paimon/status.h"

namespace paimon {
namespace {

int32_t ReadBigEndianInt32(const char* data) {
    uint32_t b0 = static_cast<uint8_t>(data[0]);
    uint32_t b1 = static_cast<uint8_t>(data[1]);
    uint32_t b2 = static_cast<uint8_t>(data[2]);
    uint32_t b3 = static_cast<uint8_t>(data[3]);
    return static_cast<int32_t>((b0 << 24) | (b1 << 16) | (b2 << 8) | b3);
}

void WriteBigEndianInt32(char* data, int32_t value) {
    auto uval = static_cast<uint32_t>(value);
    data[0] = static_cast<char>((uval >> 24) & 0xFF);
    data[1] = static_cast<char>((uval >> 16) & 0xFF);
    data[2] = static_cast<char>((uval >> 8) & 0xFF);
    data[3] = static_cast<char>(uval & 0xFF);
}

Result<int32_t> ReadHeaderAndCount(const std::shared_ptr<Bytes>& data) {
    constexpr size_t kHeaderSize = 2 * sizeof(int32_t);
    if (data == nullptr || data->size() < kHeaderSize) {
        return Status::Invalid("Truncated multivalue metadata");
    }
    const char* raw = data->data();
    int32_t version = ReadBigEndianInt32(raw);
    if (version != MultiValueIndexFileMeta::kVersion) {
        return Status::Invalid(fmt::format("Unsupported multivalue metadata version: {}", version));
    }
    int32_t count = ReadBigEndianInt32(raw + sizeof(int32_t));
    size_t remaining = data->size() - kHeaderSize;
    if (count <= 0 || static_cast<size_t>(count) * sizeof(int32_t) >= remaining) {
        return Status::Invalid(fmt::format("Invalid multivalue field count: {}", count));
    }
    return count;
}

}  // namespace

MultiValueIndexFileMeta::MultiValueIndexFileMeta(std::vector<int32_t> indexed_child_field_ids,
                                                 std::shared_ptr<Bytes> bounds)
    : indexed_child_field_ids_(std::move(indexed_child_field_ids)), bounds_(std::move(bounds)) {}

Result<std::shared_ptr<Bytes>> MultiValueIndexFileMeta::Serialize(MemoryPool* pool) const {
    if (pool == nullptr) {
        return Status::Invalid("Cannot serialize MultiValueIndexFileMeta with a null memory pool");
    }
    if (indexed_child_field_ids_.empty()) {
        return Status::Invalid("MultiValueIndexFileMeta requires at least one child field id");
    }
    if (bounds_ == nullptr || bounds_->size() == 0) {
        return Status::Invalid("MultiValueIndexFileMeta requires non-empty sorted bounds");
    }
    const size_t header_bytes = (2 + indexed_child_field_ids_.size()) * sizeof(int32_t);
    std::shared_ptr<Bytes> out = Bytes::AllocateBytes(header_bytes + bounds_->size(), pool);
    char* cursor = out->data();
    WriteBigEndianInt32(cursor, kVersion);
    cursor += sizeof(int32_t);
    WriteBigEndianInt32(cursor, static_cast<int32_t>(indexed_child_field_ids_.size()));
    cursor += sizeof(int32_t);
    for (int32_t id : indexed_child_field_ids_) {
        WriteBigEndianInt32(cursor, id);
        cursor += sizeof(int32_t);
    }
    std::memcpy(cursor, bounds_->data(), bounds_->size());
    return out;
}

Result<MultiValueIndexFileMeta> MultiValueIndexFileMeta::Deserialize(
    const std::shared_ptr<Bytes>& data, MemoryPool* pool) {
    if (pool == nullptr) {
        return Status::Invalid(
            "Cannot deserialize MultiValueIndexFileMeta with a null memory pool");
    }
    PAIMON_ASSIGN_OR_RAISE(int32_t count, ReadHeaderAndCount(data));
    const char* cursor = data->data() + 2 * sizeof(int32_t);
    std::vector<int32_t> ids;
    ids.reserve(count);
    for (int32_t i = 0; i < count; ++i) {
        ids.push_back(ReadBigEndianInt32(cursor));
        cursor += sizeof(int32_t);
    }
    const size_t prefix_size = (2 + static_cast<size_t>(count)) * sizeof(int32_t);
    const size_t bounds_size = data->size() - prefix_size;
    std::shared_ptr<Bytes> bounds = Bytes::AllocateBytes(bounds_size, pool);
    std::memcpy(bounds->data(), cursor, bounds_size);
    return MultiValueIndexFileMeta(std::move(ids), std::move(bounds));
}

Result<bool> MultiValueIndexFileMeta::ContainsChild(const std::shared_ptr<Bytes>& data,
                                                    int32_t field_id) {
    PAIMON_ASSIGN_OR_RAISE(int32_t count, ReadHeaderAndCount(data));
    const char* cursor = data->data() + 2 * sizeof(int32_t);
    for (int32_t i = 0; i < count; ++i) {
        if (ReadBigEndianInt32(cursor) == field_id) {
            return true;
        }
        cursor += sizeof(int32_t);
    }
    return false;
}

}  // namespace paimon
