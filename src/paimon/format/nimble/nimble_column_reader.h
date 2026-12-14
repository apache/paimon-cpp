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
#include <map>
#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "paimon/format/nimble/nimble_decoder.h"
#include "paimon/format/nimble/nimble_schema.h"
#include "paimon/result.h"

namespace arrow {
class Array;
class DataType;
class MemoryPool;
}  // namespace arrow

namespace paimon::nimble {

/// The raw bytes of the streams of one stripe, by stream id (the `offset` of a SchemaNode).
class StripeStreams {
 public:
    void Set(uint32_t stream_id, std::string data) {
        streams_[stream_id] = std::move(data);
    }

    /// The stream's bytes, or nullptr when the stream is absent from the stripe.
    const std::string* Get(uint32_t stream_id) const {
        auto it = streams_.find(stream_id);
        return it == streams_.end() ? nullptr : &it->second;
    }

 private:
    std::map<uint32_t, std::string> streams_;
};

/// Decodes the streams of a stripe into Arrow arrays.
class ColumnReader {
 public:
    ColumnReader(const Decoder* decoder, arrow::MemoryPool* pool)
        : decoder_(decoder), pool_(pool) {}

    /// Reads `rows` rows of `node` as `type`. `present`, when not null, holds one flag per row
    /// and marks the rows stored in the node's streams; the other rows are null, because a
    /// parent row is null. Without it every row is stored.
    Result<std::shared_ptr<arrow::Array>> Read(const SchemaNode& node,
                                               const std::shared_ptr<arrow::DataType>& type,
                                               const StripeStreams& streams, uint64_t rows,
                                               const std::vector<uint8_t>* present) const;

    /// Whether ReadSelected() can read `type`: booleans, fixed-width numbers and strings.
    static bool CanReadSelected(const arrow::DataType& type);

    /// Reads the rows `selected` of `node` as `type`, which CanReadSelected() accepts. The
    /// node's streams hold `rows` rows, none hidden by a null parent, and `selected` holds
    /// ascending row indices below `rows`. Chunks without selected rows are not decoded, and
    /// within the others only the selected values are where the encoding allows it.
    Result<std::shared_ptr<arrow::Array>> ReadSelected(const SchemaNode& node,
                                                       const std::shared_ptr<arrow::DataType>& type,
                                                       const StripeStreams& streams, uint64_t rows,
                                                       const std::vector<uint32_t>& selected) const;

    /// Decodes the bools of a nulls stream (true for a non-null row), `rows` of them.
    Status ReadNullsStream(const std::string& stream, uint64_t rows,
                           std::vector<uint8_t>* non_nulls) const;

 private:
    /// The Decode*Stream() functions decode the `rows` rows of a stream or, when `selected` is
    /// not null, only the rows it lists.
    template <typename T>
    Status DecodeNumericStream(const std::string* stream, uint64_t rows,
                               const std::vector<uint32_t>* selected, std::vector<T>* values,
                               std::vector<uint8_t>* non_nulls) const;
    Status DecodeBoolStream(const std::string* stream, uint64_t rows,
                            const std::vector<uint32_t>* selected, std::vector<uint8_t>* values,
                            std::vector<uint8_t>* non_nulls) const;
    Status DecodeStringStream(const std::string* stream, uint64_t rows,
                              const std::vector<uint32_t>* selected,
                              std::vector<std::string_view>* values,
                              std::vector<uint8_t>* non_nulls) const;
    /// Calls `decode` with each chunk's encoded array and the rows still expected.
    template <typename Fn>
    Status ForEachChunk(const std::string& stream, uint64_t rows, Fn&& decode) const;
    /// Decodes the rows `selected` of the `rows` rows of `stream`, calling `decode` with the
    /// encoded array and the selected rows of each chunk that holds any.
    template <typename V, typename Fn>
    Status DecodeSelectedChunks(const std::string& stream, uint64_t rows,
                                const std::vector<uint32_t>& selected, std::vector<V>* values,
                                Fn&& decode) const;

    /// The Read*() functions of flat types read `rows` rows or, when `selected` is not null, the
    /// rows it lists; `present` is null then.
    Result<std::shared_ptr<arrow::Array>> ReadFixedWidth(
        const SchemaNode& node, const std::shared_ptr<arrow::DataType>& type,
        const StripeStreams& streams, uint64_t rows, const std::vector<uint8_t>* present,
        const std::vector<uint32_t>* selected) const;
    Result<std::shared_ptr<arrow::Array>> ReadBool(const SchemaNode& node,
                                                   const StripeStreams& streams, uint64_t rows,
                                                   const std::vector<uint8_t>* present,
                                                   const std::vector<uint32_t>* selected) const;
    Result<std::shared_ptr<arrow::Array>> ReadString(const SchemaNode& node,
                                                     const std::shared_ptr<arrow::DataType>& type,
                                                     const StripeStreams& streams, uint64_t rows,
                                                     const std::vector<uint8_t>* present,
                                                     const std::vector<uint32_t>* selected) const;
    Result<std::shared_ptr<arrow::Array>> ReadTimestamp(
        const SchemaNode& node, const std::shared_ptr<arrow::DataType>& type,
        const StripeStreams& streams, uint64_t rows, const std::vector<uint8_t>* present) const;
    Result<std::shared_ptr<arrow::Array>> ReadStruct(const SchemaNode& node,
                                                     const std::shared_ptr<arrow::DataType>& type,
                                                     const StripeStreams& streams, uint64_t rows,
                                                     const std::vector<uint8_t>* present) const;
    Result<std::shared_ptr<arrow::Array>> ReadList(const SchemaNode& node,
                                                   const std::shared_ptr<arrow::DataType>& type,
                                                   const StripeStreams& streams, uint64_t rows,
                                                   const std::vector<uint8_t>* present) const;

    const Decoder* decoder_;
    arrow::MemoryPool* pool_;
};

}  // namespace paimon::nimble
