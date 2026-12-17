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

#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#include "paimon/read_context.h"
#include "paimon/result.h"
#include "paimon/schema/schema.h"
#include "paimon/table/source/plan.h"
#include "paimon/visibility.h"

namespace paimon {

/// Describes the work left for a reader of one planned split.
/// Inspect all routes before starting any external reads.
class PAIMON_EXPORT SplitReadDescriptor final {
 public:
    enum class Route : int32_t {
        SDK_PLAN = 0,   ///< Keep the entire plan in Paimon. Overrides other routes.
        SDK_SPLIT = 1,  ///< Use the Paimon reader for this split.
        RAW = 2,        ///< Read all rows, preserving duplicates. No merge or mask is needed.
    };

    struct File {
        std::string path;    ///< Managed path in the scan's file system.
        int64_t file_size;   ///< Size of the containing file in bytes.
        int64_t offset;      ///< First byte to read. Currently zero.
        int64_t length;      ///< Number of bytes to read. Currently file_size.
        std::string format;  ///< File format identifier, currently "parquet".
        int64_t schema_id;   ///< Lookup key for WriterSchema().
        int64_t row_count;   ///< Expected number of physical rows.
    };

    /// Borrow a plan from TableScan::CreateForExternalRead() and the original read request.
    /// RAW requires a pinned, unfiltered batch scan of managed, unpartitioned append data.
    /// Supply the same authorized table schema, options and file system to both builders.
    /// SetTableSchema() is trusted input. Matching requests do not validate its origin.
    /// This call performs no file I/O. Verify the file, row count and physical fields before
    /// decoding. An unsupported request returns an SDK route. Propagate failed results.
    static Result<std::unique_ptr<SplitReadDescriptor>> Describe(const Plan& plan,
                                                                 std::size_t split_index,
                                                                 const ReadContext& read);
    ~SplitReadDescriptor();

    Route GetRoute() const;
    /// Empty for SDK routes. References remain valid for the lifetime of the descriptor.
    const std::vector<File>& Files() const;
    /// Borrow the full writer schema. Arrow field metadata "paimon.id" identifies a column.
    /// Returns null for unreferenced IDs. The descriptor owns the returned view.
    const DataSchema* WriterSchema(int64_t schema_id) const;

 private:
    class Impl;
    explicit SplitReadDescriptor(std::unique_ptr<Impl> impl);
    std::unique_ptr<Impl> impl_;
};
}  // namespace paimon
