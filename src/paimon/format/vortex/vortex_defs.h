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
#include <vector>

#include "paimon/format/vortex/vortex_ffi.h"

namespace paimon::vortex {

inline constexpr char kVortexWriteEdition[] = "vortex.write.edition";
inline constexpr char kDefaultVortexWriteEdition[] = VX_EDITION_CORE_2025_10_0;

inline constexpr char kVortexReadInPushdownMaxValues[] = "vortex.read.in-pushdown.max-values";
inline constexpr uint32_t kDefaultVortexReadInPushdownMaxValues = 32;

inline constexpr char kVortexReadRowFilterEnabled[] = "vortex.read.row-filter-enabled";
inline constexpr bool kDefaultVortexReadRowFilterEnabled = true;

/// Split batches before a top-level string or binary column exceeds Arrow's 32-bit offsets.
inline constexpr char kVortexReadAutoSplitBatchEnabled[] = "vortex.read.auto-split-batch-enabled";
inline constexpr bool kDefaultVortexReadAutoSplitBatchEnabled = false;

inline constexpr char kVortexWorkerThreads[] = "vortex.worker-threads";
inline constexpr uint32_t kDefaultVortexWorkerThreads = 4;

/// @name Vortex column write options
/// Each key requires kVortexColumnPrefix followed by the exact top-level field name,
/// a dot, and one of the suffixes below. Field names may contain dots, so only the
/// last dot separates the suffix.
///
/// Examples
/// - `vortex.write.column.message.body.compression=zstd`
/// - `vortex.write.column.id.row-block-size=4096`
/// - `vortex.write.column.id.zone-statistics-enabled=false`
/// - `vortex.write.column.id.file-statistics-enabled=false`
/// - `vortex.write.column.message.body.data-block-target-bytes=64 kb`
///
/// @{

/// Prefix for options scoped to a single top-level field.
inline constexpr char kVortexColumnPrefix[] = "vortex.write.column.";

/// Selects the column's compression codec: zstd or none.
/// Omit the option to let Vortex choose encodings adaptively.
inline constexpr char kVortexColumnCompression[] = "compression";

/// Rows per block for repartitioning and computing zone statistics. Defaults to 8192.
inline constexpr char kVortexColumnRowBlockSize[] = "row-block-size";

/// Compute per-block statistics for predicate pruning. Defaults to true.
inline constexpr char kVortexColumnZoneStatisticsEnabled[] = "zone-statistics-enabled";

/// Compute file-level statistics for this column in the footer. Defaults to true.
inline constexpr char kVortexColumnFileStatisticsEnabled[] = "file-statistics-enabled";

/// Target uncompressed block size for this column. Defaults to 1 MiB.
/// Accepts bytes or a memory size such as "64 kb". Compressed segments can differ in size.
inline constexpr char kVortexColumnDataBlockTargetBytes[] = "data-block-target-bytes";
/// @}

// Column write defaults.
inline constexpr uint32_t kDefaultVortexRowBlockSize = 8192;
inline constexpr uint64_t kDefaultVortexDataBlockTargetBytes = 1024 * 1024;

/// Compression level for zstd columns when file.compression.zstd-level is omitted.
inline constexpr int32_t kDefaultVortexCompressionLevel = 1;

inline constexpr vx_column_write_options kDefaultVortexColumnWriteOptions{
    .data_block_target_bytes = kDefaultVortexDataBlockTargetBytes,
    .row_block_size = kDefaultVortexRowBlockSize,
    .compression_level = kDefaultVortexCompressionLevel,
    .compression = vx_column_compression::ADAPTIVE,
    .has_override = false,
    .zone_statistics_enabled = true,
    .file_statistics_enabled = true,
};

struct VortexWriteOptions {
    std::string edition;
    uint32_t worker_threads = kDefaultVortexWorkerThreads;
    // Empty when there are no overrides, otherwise indexed by physical schema position.
    std::vector<vx_column_write_options> columns;
};

/// Predicate pushdown and row filtering settings.
struct VortexPredicateOptions {
    /// Maximum number of input literals, including duplicates; zero disables membership pushdown.
    uint32_t max_in_values = kDefaultVortexReadInPushdownMaxValues;
    /// When false, return candidate rows after statistics pruning and bitmap selection.
    bool row_filter_enabled = kDefaultVortexReadRowFilterEnabled;
};

inline constexpr char kVortexReadIoCoalesceMaxGap[] = "vortex.read.io-coalesce.max-gap";
inline constexpr char kVortexReadIoCoalesceMaxSize[] = "vortex.read.io-coalesce.max-size";

// Preserve Vortex's object-storage defaults when no explicit values are supplied.
inline constexpr uint64_t kDefaultVortexReadIoCoalesceMaxGap = 1ULL << 20;
inline constexpr uint64_t kDefaultVortexReadIoCoalesceMaxSize = 16ULL << 20;

/// I/O range coalescing limits, measured in bytes.
struct VortexIoCoalesceOptions {
    /// Maximum gap between ranges considered for merging.
    uint64_t max_gap = kDefaultVortexReadIoCoalesceMaxGap;
    /// Maximum merged span; a single original request may exceed this threshold.
    uint64_t max_size = kDefaultVortexReadIoCoalesceMaxSize;
};

}  // namespace paimon::vortex
