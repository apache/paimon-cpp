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
#include <deque>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "paimon/format/nimble/nimble_types.h"
#include "paimon/result.h"
#include "paimon/status.h"

namespace paimon::nimble {

/// Owns buffers that decoded string values point into, such as decompressed string blobs and
/// strings rebuilt by prefix encoding.
class DecodeArena {
 public:
    std::string_view Add(std::string data) {
        buffers_.push_back(std::move(data));
        return buffers_.back();
    }

    void Clear() {
        buffers_.clear();
    }

 private:
    std::deque<std::string> buffers_;
};

/// The common prefix of an encoded array.
struct EncodingPrefix {
    EncodingType encoding = EncodingType::kTrivial;
    DataType data_type = DataType::kUndefined;
    uint32_t row_count = 0;
    /// The bytes after the prefix.
    std::string_view body;
};

/// Rows of an encoded array, as `count` ascending row indices below its row count.
struct RowSelection {
    const uint32_t* rows = nullptr;
    size_t count = 0;
};

/// Decodes Nimble encoded arrays: Trivial, RLE, Dictionary, FixedBitWidth, Sentinel, Nullable,
/// SparseBool, Varint, Delta, Constant, MainlyConstant, Prefix and ALP, nested arbitrarily.
///
/// All decode methods append `row_count` values to `values` and, when `non_nulls` is not null,
/// `row_count` validity bytes (1 for a present value) to `non_nulls`. Values of null rows are
/// default-initialized. Numeric values are returned as raw bits in the unsigned integer type of
/// the stream's width, so a float stream decodes to uint32_t. A decoded array may hold at most
/// `max_rows` rows; a larger row count is reported as corrupt data, which bounds allocations.
/// String values point into the encoded input or into the decoder's arena, both of which must
/// outlive them.
class Decoder {
 public:
    /// `varint_row_count` is the file's compact row count property.
    Decoder(bool varint_row_count, DecodeArena* arena)
        : varint_row_count_(varint_row_count), arena_(arena) {}

    Result<EncodingPrefix> ReadPrefix(std::string_view data) const;

    /// T is uint8_t, uint16_t, uint32_t or uint64_t and must match the stream width.
    template <typename T>
    Status DecodeNumeric(std::string_view data, uint32_t max_rows, std::vector<T>* values,
                         std::vector<uint8_t>* non_nulls) const;

    Status DecodeBool(std::string_view data, uint32_t max_rows, std::vector<uint8_t>* values,
                      std::vector<uint8_t>* non_nulls) const;

    Status DecodeString(std::string_view data, uint32_t max_rows,
                        std::vector<std::string_view>* values,
                        std::vector<uint8_t>* non_nulls) const;

    /// Like DecodeNumeric(), DecodeBool() and DecodeString(), but append the values and validity
    /// flags of the rows in `selection` only. Trivial, Constant, FixedBitWidth, Dictionary and
    /// Nullable arrays are read at the selected rows alone, so unselected values are neither
    /// materialized nor checked; other encodings are decoded whole and then gathered.
    template <typename T>
    Status DecodeNumericSelected(std::string_view data, uint32_t max_rows, RowSelection selection,
                                 std::vector<T>* values, std::vector<uint8_t>* non_nulls) const;

    Status DecodeBoolSelected(std::string_view data, uint32_t max_rows, RowSelection selection,
                              std::vector<uint8_t>* values, std::vector<uint8_t>* non_nulls) const;

    Status DecodeStringSelected(std::string_view data, uint32_t max_rows, RowSelection selection,
                                std::vector<std::string_view>* values,
                                std::vector<uint8_t>* non_nulls) const;

    /// Decodes a non-nullable array of any integer type and converts it to T, rejecting values
    /// that do not fit.
    template <typename T>
    Status DecodeIntegers(std::string_view data, uint32_t max_rows, std::vector<T>* values) const;

    DecodeArena* arena() const {
        return arena_;
    }

 private:
    bool varint_row_count_;
    DecodeArena* arena_;
};

}  // namespace paimon::nimble
