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
#include <cstring>
#include <optional>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

#include "paimon/result.h"
#include "paimon/status.h"

// A minimal implementation of the FlatBuffers binary format, limited to what Nimble metadata
// needs: tables with scalar, string, table, vector-of-scalar, vector-of-string and
// vector-of-table fields, plus file identifiers.
//
// The reader checks every offset against the buffer, so a corrupt or truncated file yields an
// error status rather than an out-of-bounds read. The builder lays out data back to front with
// the same alignment rules as the reference FlatBufferBuilder, so its output passes the
// FlatBuffers verifier used by other Nimble readers.

namespace paimon::nimble {

/// A table inside a FlatBuffers buffer. Fields are addressed by their zero-based declaration
/// index in the schema, deprecated fields included.
class FlatTable {
 public:
    FlatTable() = default;

    /// Returns the root table of `buffer`.
    static Result<FlatTable> GetRoot(std::string_view buffer);

    /// Returns whether `buffer` carries the 4-byte file identifier `identifier`.
    static bool HasIdentifier(std::string_view buffer, std::string_view identifier);

    template <typename T>
    Result<T> GetScalar(int32_t field, T default_value) const {
        static_assert(std::is_trivially_copyable_v<T>);
        PAIMON_ASSIGN_OR_RAISE(std::optional<uint32_t> pos, FieldPosition(field));
        if (!pos) {
            return default_value;
        }
        PAIMON_RETURN_NOT_OK(CheckRange(*pos, sizeof(T)));
        T value;
        std::memcpy(&value, buffer_.data() + *pos, sizeof(T));
        return value;
    }

    Result<std::optional<FlatTable>> GetTable(int32_t field) const;
    Result<std::optional<std::string_view>> GetString(int32_t field) const;
    /// A `[ubyte]` field returned as raw bytes.
    Result<std::optional<std::string_view>> GetBytes(int32_t field) const;

    template <typename T>
    Result<std::optional<std::vector<T>>> GetScalarVector(int32_t field) const {
        static_assert(std::is_trivially_copyable_v<T>);
        using VectorInfo = std::optional<std::pair<uint32_t, uint32_t>>;
        PAIMON_ASSIGN_OR_RAISE(VectorInfo vec, VectorPosition(field, sizeof(T)));
        if (!vec) {
            return std::optional<std::vector<T>>();
        }
        std::vector<T> result(vec->second);
        if (vec->second > 0) {
            std::memcpy(result.data(), buffer_.data() + vec->first,
                        static_cast<size_t>(vec->second) * sizeof(T));
        }
        return std::optional<std::vector<T>>(std::move(result));
    }

    Result<std::optional<std::vector<FlatTable>>> GetTableVector(int32_t field) const;
    Result<std::optional<std::vector<std::string_view>>> GetStringVector(int32_t field) const;

 private:
    FlatTable(std::string_view buffer, uint32_t table_pos, uint32_t vtable_pos,
              uint16_t vtable_size)
        : buffer_(buffer),
          table_pos_(table_pos),
          vtable_pos_(vtable_pos),
          vtable_size_(vtable_size) {}

    static Result<FlatTable> Make(std::string_view buffer, uint64_t table_pos);

    Status CheckRange(uint64_t pos, uint64_t size) const;
    /// Absolute position of `field`, or nullopt when the field is absent.
    Result<std::optional<uint32_t>> FieldPosition(int32_t field) const;
    /// Absolute position of the object an offset field points to.
    Result<std::optional<uint32_t>> FollowOffset(int32_t field) const;
    Result<uint32_t> FollowOffsetAt(uint32_t pos) const;
    /// Position of the first element and the element count of a vector field.
    Result<std::optional<std::pair<uint32_t, uint32_t>>> VectorPosition(int32_t field,
                                                                        uint32_t elem_size) const;

    std::string_view buffer_;
    uint32_t table_pos_ = 0;
    uint32_t vtable_pos_ = 0;
    uint16_t vtable_size_ = 0;
};

/// Builds a FlatBuffers buffer back to front. Offsets returned by the Create/End methods are
/// distances from the end of the buffer and stay valid as the buffer grows.
class FlatBuilder {
 public:
    using Offset = uint32_t;

    FlatBuilder();

    Offset CreateString(std::string_view value);
    Offset CreateBytes(std::string_view value);

    template <typename T>
    Offset CreateVector(const std::vector<T>& values) {
        return CreateVector(values.data(), values.size());
    }

    template <typename T>
    Offset CreateVector(const T* values, size_t count) {
        static_assert(std::is_arithmetic_v<T>);
        StartVector(count, sizeof(T), sizeof(T));
        for (size_t i = count; i > 0; --i) {
            PushScalar<T>(values[i - 1]);
        }
        return EndVector(count);
    }

    Offset CreateOffsetVector(const std::vector<Offset>& offsets);
    Offset CreateStringVector(const std::vector<std::string>& values);

    void StartTable();

    /// Adds a scalar field. Like the reference builder, values equal to the default are omitted.
    template <typename T>
    void AddScalar(int32_t field, T value, T default_value) {
        static_assert(std::is_arithmetic_v<T>);
        if (value == default_value) {
            return;
        }
        PushScalar<T>(value);
        TrackField(field, Size());
    }

    /// Adds an offset field; offset 0 means absent.
    void AddOffset(int32_t field, Offset offset);

    Offset EndTable();

    /// Finishes the buffer with `root` as its root table and an optional 4-byte identifier.
    void Finish(Offset root, std::string_view file_identifier = {});

    /// The finished buffer.
    std::string_view Data() const {
        return std::string_view(reinterpret_cast<const char*>(buf_.data()) + head_, Size());
    }

    std::string Release() const {
        return std::string(Data());
    }

 private:
    uint32_t Size() const {
        return static_cast<uint32_t>(buf_.size() - head_);
    }

    void Grow(size_t needed);
    void PushBytes(const void* data, size_t size);
    void PushZeros(size_t size);
    void Align(size_t elem_size);
    void PreAlign(size_t len, size_t alignment);

    template <typename T>
    void PushScalar(T value) {
        Align(sizeof(T));
        PushBytes(&value, sizeof(T));
    }

    /// Converts an offset to a uoffset_t relative to the location about to be written.
    uint32_t ReferTo(Offset offset);
    void StartVector(size_t count, size_t elem_size, size_t alignment);
    Offset EndVector(size_t count);
    void TrackField(int32_t field, uint32_t offset);

    std::vector<uint8_t> buf_;
    size_t head_;
    size_t min_align_ = 1;
    uint32_t table_start_ = 0;
    std::vector<std::pair<uint16_t, uint32_t>> fields_;
    uint16_t max_voffset_ = 0;
};

}  // namespace paimon::nimble
