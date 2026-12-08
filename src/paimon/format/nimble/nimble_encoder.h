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
#include <string>
#include <string_view>

#include "paimon/format/nimble/nimble_compression.h"
#include "paimon/format/nimble/nimble_types.h"
#include "paimon/result.h"

namespace paimon::nimble {

/// The smallest and largest of a string array, ordered like std::string_view, as views of the
/// values they were found among.
struct StringBounds {
    std::string_view min;
    std::string_view max;
};

/// Encodes arrays with the Nimble encodings. Each array is encoded with the cheapest of
/// Constant, Trivial, FixedBitWidth, Varint (for 4 and 8 byte integers), RLE, Dictionary,
/// MainlyConstant and (for bools) SparseBool, by estimated size weighted by the reference writer's
/// read factors. Nested arrays such as run lengths or dictionary indices are encoded recursively
/// with Constant, Trivial, FixedBitWidth or, for bools, SparseBool. Trivial and
/// FixedBitWidth payloads are compressed when compression is enabled and pays off.
///
/// Per-value loops make no calls, which dominate their cost in unoptimized builds, and bools are
/// processed a word of their bitmap at a time.
class Encoder {
 public:
    explicit Encoder(const CompressionOptions& compression) : compression_(compression) {}

    /// Encodes `count` numeric values. `values` holds the raw bits in the unsigned type of the
    /// width of `data_type`, which is the logical type recorded in the encoding.
    template <typename T>
    Result<std::string> EncodeNumeric(DataType data_type, const T* values, uint32_t count) const;

    /// Encodes bools stored one per byte (0 or 1).
    Result<std::string> EncodeBool(const uint8_t* values, uint32_t count) const;

    /// Encodes the first `count` bits of `bitmap`, least significant bit first, as EncodeBool()
    /// encodes the same bools stored one per byte.
    Result<std::string> EncodeBoolBitmap(const uint8_t* bitmap, uint32_t count) const;

    Result<std::string> EncodeString(const std::string_view* values, uint32_t count) const;

    /// Encodes `count` strings stored back to back in `data`, value i being `lengths[i]` bytes
    /// long, as EncodeString() encodes views of them. When they are stored as Trivial, `data`
    /// and `lengths` are used as they are rather than copied.
    ///
    /// When `bounds` is given and `count` is positive, it receives the smallest and largest of
    /// the values, found in the pass that chooses the encoding.
    Result<std::string> EncodeStringBlob(std::string_view data, const uint32_t* lengths,
                                         uint32_t count, StringBounds* bounds = nullptr) const;

    /// Wraps the encoded non-null values of a `rows` row array of `data_type`, together with
    /// its validity flags, into a Nullable encoding.
    Result<std::string> EncodeNullable(DataType data_type, std::string_view encoded_values,
                                       const uint8_t* non_nulls, uint32_t rows) const;

    /// EncodeNullable() with the validity flags as the first `rows` bits of a bitmap.
    Result<std::string> EncodeNullableBitmap(DataType data_type, std::string_view encoded_values,
                                             const uint8_t* non_null_bitmap, uint32_t rows) const;

 private:
    const CompressionOptions compression_;
};

}  // namespace paimon::nimble
