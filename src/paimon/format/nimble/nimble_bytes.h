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

#include <algorithm>
#include <array>
#include <cstdint>
#include <cstring>
#include <string>
#include <string_view>
#include <type_traits>

#include "paimon/result.h"
#include "paimon/status.h"

// Little-endian byte helpers shared by the Nimble reader and writer. Nimble stores integers in
// the host order of a little-endian machine, so values are copied without byte swapping; the
// reader never trusts a length or offset read from a file without checking it against the
// remaining input first.

namespace paimon::nimble {

static_assert(sizeof(float) == 4 && sizeof(double) == 8, "Nimble requires IEEE-754 floats");

/// Sequential reader over an untrusted byte range. Every read checks the remaining size and
/// reports a truncated or malformed input as an `Invalid` status.
class ByteReader {
 public:
    explicit ByteReader(std::string_view data) : data_(data) {}

    size_t Remaining() const {
        return data_.size() - pos_;
    }

    std::string_view Rest() const {
        return data_.substr(pos_);
    }

    template <typename T>
    Result<T> Read() {
        static_assert(std::is_trivially_copyable_v<T>);
        if (Remaining() < sizeof(T)) {
            return Status::Invalid("corrupt Nimble data: truncated value at offset ", pos_);
        }
        T value;
        std::memcpy(&value, data_.data() + pos_, sizeof(T));
        pos_ += sizeof(T);
        return value;
    }

    Result<std::string_view> ReadBytes(uint64_t size) {
        if (Remaining() < size) {
            return Status::Invalid("corrupt Nimble data: ", size, " bytes requested at offset ",
                                   pos_, " but only ", Remaining(), " remain");
        }
        std::string_view result = data_.substr(pos_, static_cast<size_t>(size));
        pos_ += static_cast<size_t>(size);
        return result;
    }

    /// Reads a uint32 length followed by that many bytes.
    Result<std::string_view> ReadLengthPrefixed() {
        PAIMON_ASSIGN_OR_RAISE(uint32_t size, Read<uint32_t>());
        return ReadBytes(size);
    }

    /// Reads an unsigned LEB128 varint of at most 32 bits.
    Result<uint32_t> ReadVarint32() {
        PAIMON_ASSIGN_OR_RAISE(uint64_t value, ReadVarint(/*max_bytes=*/5));
        if (value > UINT32_MAX) {
            return Status::Invalid("corrupt Nimble data: varint exceeds 32 bits");
        }
        return static_cast<uint32_t>(value);
    }

    /// Reads an unsigned LEB128 varint of at most 64 bits.
    Result<uint64_t> ReadVarint64() {
        return ReadVarint(/*max_bytes=*/10);
    }

 private:
    Result<uint64_t> ReadVarint(int32_t max_bytes) {
        uint64_t value = 0;
        for (int32_t i = 0; i < max_bytes; ++i) {
            if (pos_ >= data_.size()) {
                return Status::Invalid("corrupt Nimble data: truncated varint");
            }
            const auto byte = static_cast<uint8_t>(data_[pos_++]);
            value |= static_cast<uint64_t>(byte & 0x7f) << (7 * i);
            if ((byte & 0x80) == 0) {
                return value;
            }
        }
        return Status::Invalid("corrupt Nimble data: varint is too long");
    }

    std::string_view data_;
    size_t pos_ = 0;
};

template <typename T>
inline void AppendValue(std::string* out, T value) {
    static_assert(std::is_trivially_copyable_v<T>);
    out->append(reinterpret_cast<const char*>(&value), sizeof(T));
}

inline void AppendVarint(std::string* out, uint64_t value) {
    while (value >= 0x80) {
        out->push_back(static_cast<char>(0x80 | (value & 0x7f)));
        value >>= 7;
    }
    out->push_back(static_cast<char>(value));
}

/// Appends a uint32 length followed by the bytes.
inline Status AppendLengthPrefixed(std::string* out, std::string_view bytes) {
    if (bytes.size() > UINT32_MAX) {
        return Status::Invalid("Nimble value of ", bytes.size(), " bytes exceeds 4 GiB");
    }
    AppendValue<uint32_t>(out, static_cast<uint32_t>(bytes.size()));
    out->append(bytes.data(), bytes.size());
    return Status::OK();
}

namespace detail {

constexpr std::array<uint64_t, 256> MakeBoolUnpackTable() {
    std::array<uint64_t, 256> table{};
    for (uint32_t byte = 0; byte < 256; ++byte) {
        uint64_t entry = 0;
        for (uint32_t bit = 0; bit < 8; ++bit) {
            entry |= static_cast<uint64_t>((byte >> bit) & 1) << (8 * bit);
        }
        table[byte] = entry;
    }
    return table;
}

}  // namespace detail

/// Entry b holds bit k of b in its byte k, so copying an entry unpacks the 8 bools of a bitmap
/// byte, one 0 or 1 byte each.
inline constexpr std::array<uint64_t, 256> kBoolUnpackTable = detail::MakeBoolUnpackTable();

/// Writes the `count` bits of `bitmap` from bit `bit_offset` on, least significant bit first as
/// Arrow and Nimble store them, to `out` as one 0 or 1 byte each. Whole bitmap bytes are unpacked
/// with one table lookup.
inline void UnpackBools(const uint8_t* bitmap, uint64_t bit_offset, uint64_t count, uint8_t* out) {
    uint64_t i = 0;
    for (; i < count && ((bit_offset + i) & 7) != 0; ++i) {
        const uint64_t bit = bit_offset + i;
        out[i] = static_cast<uint8_t>((bitmap[bit >> 3] >> (bit & 7)) & 1);
    }
    const uint64_t* table = kBoolUnpackTable.data();
    for (; i + 8 <= count; i += 8) {
        const uint64_t entry = table[bitmap[(bit_offset + i) >> 3]];
        std::memcpy(out + i, &entry, sizeof(entry));
    }
    for (; i < count; ++i) {
        const uint64_t bit = bit_offset + i;
        out[i] = static_cast<uint8_t>((bitmap[bit >> 3] >> (bit & 7)) & 1);
    }
}

/// Packs `count` bools stored one byte each, any non-zero byte being true, into the bitmap `out`,
/// least significant bit first. Writes all (count + 7) / 8 bytes of `out`.
inline void PackBools(const uint8_t* values, uint64_t count, uint8_t* out) {
    for (uint64_t i = 0; i < count; i += 8) {
        const uint64_t end = std::min<uint64_t>(count, i + 8);
        uint32_t byte = 0;
        for (uint64_t j = i; j < end; ++j) {
            byte |= (values[j] != 0 ? 1u : 0u) << (j - i);
        }
        out[i >> 3] = static_cast<uint8_t>(byte);
    }
}

/// Number of bits needed to represent `value`; 0 for 0.
inline int32_t BitsRequired(uint64_t value) {
    int32_t bits = 0;
    while (value != 0) {
        ++bits;
        value >>= 1;
    }
    return bits;
}

}  // namespace paimon::nimble
