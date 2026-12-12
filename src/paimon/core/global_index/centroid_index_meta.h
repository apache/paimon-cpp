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

#include <cstring>
#include <limits>
#include <memory>
#include <string>
#include <string_view>
#include <utility>

#include "fmt/format.h"
#include "paimon/common/io/byte_array_output_stream.h"
#include "paimon/common/io/data_output_stream.h"
#include "paimon/global_index/global_index_io_meta.h"
#include "paimon/io/byte_array_input_stream.h"
#include "paimon/io/data_input_stream.h"
#include "paimon/memory/bytes.h"
#include "paimon/result.h"

namespace paimon {
/// Java CentroidIndexMeta v1 descriptor in GlobalIndexMeta.indexMeta.
struct CentroidIndexMeta {
    static constexpr std::string_view kMagic = "PAIMCENT";
    static constexpr char kVersion = 1;
    static constexpr char kRouter = 'R';
    static constexpr char kShard = 'S';
    static constexpr char kBitmap = 'B';
    static constexpr size_t kHeaderSize = kMagic.size() + 2 + sizeof(int32_t) + 2 * sizeof(int64_t);

    char role;
    int32_t count_or_id;       // nlist for R, centroid ID for S, field ID for B.
    int64_t row_id_offset;     // Relative to the enclosing index range.
    int64_t row_range_size;    // Number of row positions covered by the file.
    std::string_view payload;  // Borrowed from the descriptor.

    static bool IsWrapped(const std::shared_ptr<Bytes>& meta) {
        return meta && meta->size() >= kMagic.size() &&
               std::memcmp(meta->data(), kMagic.data(), kMagic.size()) == 0;
    }

    /// Reads the role, count or ID, and original payload of a wrapped file.
    static Result<CentroidIndexMeta> File(const Bytes& meta) {
        std::string_view bytes(meta.data(), meta.size());
        if (bytes.size() < kHeaderSize || bytes.substr(0, kMagic.size()) != kMagic) {
            return Status::Invalid("Invalid centroid descriptor header");
        }
        DataInputStream input(std::make_shared<ByteArrayInputStream>(bytes.data() + kMagic.size(),
                                                                     kHeaderSize - kMagic.size()));
        PAIMON_ASSIGN_OR_RAISE(char role, Role(input));
        PAIMON_ASSIGN_OR_RAISE(int32_t count_or_id, input.ReadValue<int32_t>());
        if (count_or_id < 0) {
            return Status::Invalid("Invalid centroid descriptor count or ID");
        }
        PAIMON_ASSIGN_OR_RAISE(int64_t offset, input.ReadValue<int64_t>());
        PAIMON_ASSIGN_OR_RAISE(int64_t size, input.ReadValue<int64_t>());
        PAIMON_RETURN_NOT_OK(CheckFileRange(role, offset, size));
        return CentroidIndexMeta{role, count_or_id, offset, size, bytes.substr(kHeaderSize)};
    }

    GlobalIndexIOMeta Unwrap(GlobalIndexIOMeta file, MemoryPool* pool) const {
        file.metadata =
            payload.empty() ? nullptr : std::make_shared<Bytes>(std::string(payload), pool);
        return file;
    }

    static Result<GlobalIndexIOMeta> Shard(GlobalIndexIOMeta file, int32_t centroid,
                                           int64_t row_id_offset, int64_t row_range_size,
                                           const std::shared_ptr<MemoryPool>& pool) {
        return Wrap(std::move(file), kShard, centroid, row_id_offset, row_range_size, pool);
    }

 private:
    static Status CheckFileRange(char role, int64_t offset, int64_t size) {
        if (role == kRouter ? (offset != 0 || size != 0)
                            : (offset < 0 || size <= 0 ||
                               offset > std::numeric_limits<int64_t>::max() - size)) {
            return Status::Invalid(
                fmt::format("Invalid centroid file range: offset {}, size {}.", offset, size));
        }
        return Status::OK();
    }

    static Result<char> Role(const DataInputStream& input) {
        PAIMON_ASSIGN_OR_RAISE(char version, input.ReadValue<char>());
        if (version != kVersion) {
            return Status::Invalid("Unsupported centroid metadata version");
        }
        PAIMON_ASSIGN_OR_RAISE(char role, input.ReadValue<char>());
        if (role != kRouter && role != kShard && role != kBitmap) {
            return Status::Invalid("Invalid centroid file role");
        }
        return role;
    }

    static Result<GlobalIndexIOMeta> Wrap(GlobalIndexIOMeta file, char role, int32_t count_or_id,
                                          int64_t row_id_offset, int64_t row_range_size,
                                          const std::shared_ptr<MemoryPool>& pool) {
        if (count_or_id < 0) {
            return Status::Invalid("Invalid centroid descriptor count or ID");
        }
        PAIMON_RETURN_NOT_OK(CheckFileRange(role, row_id_offset, row_range_size));
        const size_t payload_size = file.metadata ? file.metadata->size() : 0;
        if (payload_size > std::numeric_limits<int32_t>::max() - kHeaderSize) {
            return Status::Invalid("Centroid descriptor exceeds the maximum byte array size");
        }
        ByteArrayOutputStream buffer(std::make_unique<MemorySegmentOutputStream>(
            static_cast<int32_t>(kHeaderSize + payload_size), pool));
        DataOutputStream output(&buffer);
        PAIMON_RETURN_NOT_OK(buffer.Write(kMagic.data(), kMagic.size()));
        PAIMON_RETURN_NOT_OK(output.WriteValue(kVersion));
        PAIMON_RETURN_NOT_OK(output.WriteValue(role));
        PAIMON_RETURN_NOT_OK(output.WriteValue(count_or_id));
        PAIMON_RETURN_NOT_OK(output.WriteValue(row_id_offset));
        PAIMON_RETURN_NOT_OK(output.WriteValue(row_range_size));
        if (payload_size > 0) {
            PAIMON_RETURN_NOT_OK(output.WriteBytes(file.metadata));
        }
        PAIMON_ASSIGN_OR_RAISE(file.metadata, buffer.Finish(pool.get()));
        return file;
    }
};

}  // namespace paimon
