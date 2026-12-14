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

#pragma once

#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <string_view>

#include "paimon/format/nimble/nimble_format_defs.h"
#include "paimon/format/nimble/nimble_types.h"
#include "paimon/result.h"

// Nimble compressed blocks are a uint32 uncompressed size followed by a raw zstd frame or LZ4
// block. The same layout is used for chunks, encoding payloads and metadata sections.

namespace paimon::nimble {

/// Compression applied by the writer.
struct CompressionOptions {
    CompressionType type = CompressionType::kUncompressed;
    int32_t zstd_level = 1;
    /// A compressed block is kept only when it is at most this fraction of the input.
    double accept_ratio = DEFAULT_NIMBLE_WRITE_COMPRESSION_ACCEPT_RATIO;
};

/// Compresses `data`. Returns nullopt when compression is disabled, `data` is too small to be
/// worth compressing or the result does not reach the accept ratio, in which case the caller
/// stores the data uncompressed.
Result<std::optional<std::string>> TryCompress(const CompressionOptions& options,
                                               std::string_view data);

/// Decompresses a block written with `type`.
Result<std::string> Decompress(CompressionType type, std::string_view data);

/// Maps a paimon `file.compression` value to a Nimble compression type.
Result<CompressionType> ParseCompressionType(const std::string& compression);

/// Incremental XXH3-64 checksum of the bytes written to a file.
class Xxh3Checksum {
 public:
    Xxh3Checksum();
    ~Xxh3Checksum();
    Xxh3Checksum(const Xxh3Checksum&) = delete;
    Xxh3Checksum& operator=(const Xxh3Checksum&) = delete;

    void Update(std::string_view data);
    uint64_t Digest() const;

 private:
    void* state_;
};

}  // namespace paimon::nimble
