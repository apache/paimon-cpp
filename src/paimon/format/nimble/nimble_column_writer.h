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
#include <utility>
#include <vector>

#include "paimon/format/nimble/nimble_schema.h"
#include "paimon/format/nimble/nimble_tablet_writer.h"
#include "paimon/result.h"
#include "paimon/status.h"

namespace arrow {
class Array;
class DataType;
}  // namespace arrow

namespace paimon {
class MemoryPool;
}  // namespace paimon

namespace paimon::nimble {

class Encoder;

/// Row ranges of an Arrow array, as (offset, length) pairs in its logical index space.
using RowRanges = std::vector<std::pair<int64_t, int64_t>>;

/// Buffers the values of one field for the current stripe and encodes them into Nimble streams,
/// following the stream layout of the reference writer: nested fields only receive the values
/// of non-null parents, and streams that would only hold nulls are omitted.
class FieldWriter {
 public:
    virtual ~FieldWriter() = default;

    /// Creates the writer for `type`, stored as `node` (see `BuildSchemaTree`), buffering the
    /// values of a stripe in memory from `pool`, which must outlive the writer.
    static Result<std::unique_ptr<FieldWriter>> Create(const SchemaNode& node,
                                                       const std::shared_ptr<arrow::DataType>& type,
                                                       MemoryPool* pool);

    /// Buffers the rows of `array` in `ranges`.
    virtual Status Write(const arrow::Array& array, const RowRanges& ranges) = 0;

    /// Encodes the buffered rows into one chunk per stream, appends the streams to `streams` and
    /// clears the buffers.
    virtual Status Flush(const Encoder& encoder, std::vector<EncodedStream>* streams) = 0;

    /// Approximate in-memory size of the buffered values in bytes.
    virtual uint64_t BufferedBytes() const = 0;

    /// Raw (logical) size of all values written so far, flushed or not: the value sizes plus one
    /// byte per null, like the reference writer.
    virtual uint64_t RawBytes() const = 0;
};

}  // namespace paimon::nimble
