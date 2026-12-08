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
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

#include "paimon/format/nimble/nimble_compression.h"

#include <lz4.h>
#include <zstd.h>
#include <zstd_errors.h>

#include <cstring>
#include <limits>

#include "paimon/common/utils/string_utils.h"
#include "paimon/format/nimble/nimble_bytes.h"
#include "paimon/status.h"

// xxHash is compiled into this file with internal linkage, so the plugin exports no XXH symbols to
// collide with the copies other static libraries, such as liblz4, carry.
#define XXH_INLINE_ALL
#include "xxhash.h"  // NOLINT(build/include_subdir)

namespace paimon::nimble {

namespace {

constexpr size_t kSizePrefix = sizeof(uint32_t);
/// Decompressed blocks larger than this are rejected as corrupt rather than allocated.
constexpr uint32_t kMaxBlockSize = std::numeric_limits<int32_t>::max();
/// Inputs smaller than these are stored uncompressed without trying, like the reference writer:
/// the frame overhead leaves too little to save.
constexpr size_t kZstdMinCompressionSize = 25;
constexpr size_t kLz4MinCompressionSize = 12;

}  // namespace

Result<std::optional<std::string>> TryCompress(const CompressionOptions& options,
                                               std::string_view data) {
    if (options.type == CompressionType::kUncompressed || data.empty()) {
        return std::optional<std::string>();
    }
    if ((options.type == CompressionType::kZstd && data.size() < kZstdMinCompressionSize) ||
        (options.type == CompressionType::kLz4 && data.size() < kLz4MinCompressionSize)) {
        return std::optional<std::string>();
    }
    if (data.size() > kMaxBlockSize) {
        return std::optional<std::string>();
    }
    // Like the reference writer, the output buffer is capped at the input size: a block that
    // does not shrink is not worth storing compressed.
    std::string output(kSizePrefix + data.size(), '\0');
    const auto uncompressed_size = static_cast<uint32_t>(data.size());
    std::memcpy(output.data(), &uncompressed_size, kSizePrefix);
    size_t compressed_size = 0;
    switch (options.type) {
        case CompressionType::kZstd: {
            const size_t ret = ZSTD_compress(output.data() + kSizePrefix, data.size(), data.data(),
                                             data.size(), options.zstd_level);
            if (ZSTD_isError(ret)) {
                if (ZSTD_getErrorCode(ret) == ZSTD_error_dstSize_tooSmall) {
                    return std::optional<std::string>();
                }
                return Status::Invalid("Nimble zstd compression failed: ", ZSTD_getErrorName(ret));
            }
            compressed_size = ret;
            break;
        }
        case CompressionType::kLz4: {
            const int32_t ret = LZ4_compress_default(data.data(), output.data() + kSizePrefix,
                                                     static_cast<int32_t>(data.size()),
                                                     static_cast<int32_t>(data.size()));
            if (ret <= 0) {
                return std::optional<std::string>();
            }
            compressed_size = static_cast<size_t>(ret);
            break;
        }
        default:
            return Status::NotImplemented("Nimble writer does not support compression type ",
                                          static_cast<int32_t>(options.type));
    }
    const size_t total = kSizePrefix + compressed_size;
    if (static_cast<double>(total) > static_cast<double>(data.size()) * options.accept_ratio) {
        return std::optional<std::string>();
    }
    output.resize(total);
    return std::optional<std::string>(std::move(output));
}

Result<std::string> Decompress(CompressionType type, std::string_view data) {
    ByteReader reader(data);
    PAIMON_ASSIGN_OR_RAISE(uint32_t uncompressed_size, reader.Read<uint32_t>());
    if (uncompressed_size > kMaxBlockSize) {
        return Status::Invalid("corrupt Nimble data: compressed block claims ", uncompressed_size,
                               " bytes");
    }
    std::string_view payload = reader.Rest();
    std::string output(uncompressed_size, '\0');
    switch (type) {
        case CompressionType::kZstd: {
            const size_t ret =
                ZSTD_decompress(output.data(), output.size(), payload.data(), payload.size());
            if (ZSTD_isError(ret)) {
                return Status::Invalid("corrupt Nimble data: zstd decompression failed: ",
                                       ZSTD_getErrorName(ret));
            }
            if (ret != uncompressed_size) {
                return Status::Invalid("corrupt Nimble data: zstd block decompressed to ", ret,
                                       " bytes, expected ", uncompressed_size);
            }
            break;
        }
        case CompressionType::kLz4: {
            if (payload.size() > static_cast<size_t>(std::numeric_limits<int32_t>::max())) {
                return Status::Invalid("corrupt Nimble data: LZ4 block is too large");
            }
            const int32_t ret = LZ4_decompress_safe(payload.data(), output.data(),
                                                    static_cast<int32_t>(payload.size()),
                                                    static_cast<int32_t>(output.size()));
            if (ret < 0 || static_cast<uint32_t>(ret) != uncompressed_size) {
                return Status::Invalid("corrupt Nimble data: LZ4 decompression failed");
            }
            break;
        }
        case CompressionType::kUncompressed:
            return std::string(data);
        default:
            return Status::NotImplemented("Nimble compression type ", static_cast<int32_t>(type),
                                          " is not supported");
    }
    return output;
}

Result<CompressionType> ParseCompressionType(const std::string& compression) {
    const std::string normalized = StringUtils::ToLowerCase(compression);
    if (normalized.empty() || normalized == "none" || normalized == "null" ||
        normalized == "uncompressed") {
        return CompressionType::kUncompressed;
    }
    if (normalized == "zstd" || normalized == "zstandard") {
        return CompressionType::kZstd;
    }
    if (normalized == "lz4") {
        return CompressionType::kLz4;
    }
    return Status::Invalid("unsupported Nimble compression '", compression,
                           "', expected one of none, zstd or lz4");
}

Xxh3Checksum::Xxh3Checksum() : state_(XXH3_createState()) {
    XXH3_64bits_reset(static_cast<XXH3_state_t*>(state_));
}

Xxh3Checksum::~Xxh3Checksum() {
    XXH3_freeState(static_cast<XXH3_state_t*>(state_));
}

void Xxh3Checksum::Update(std::string_view data) {
    if (!data.empty()) {
        XXH3_64bits_update(static_cast<XXH3_state_t*>(state_), data.data(), data.size());
    }
}

uint64_t Xxh3Checksum::Digest() const {
    return static_cast<uint64_t>(XXH3_64bits_digest(static_cast<XXH3_state_t*>(state_)));
}

}  // namespace paimon::nimble
