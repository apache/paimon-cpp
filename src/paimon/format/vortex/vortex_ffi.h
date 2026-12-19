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

#include <cstddef>
#include <cstdint>

// vortex.h can define the Arrow C-data-interface structs (ArrowSchema /
// ArrowArray / ArrowArrayStream) itself, which would collide with
// arrow/c/abi.h. vortex.h guards its own copies with USE_OWN_ARROW, so include
// Arrow's abi.h first (canonical definitions) and define USE_OWN_ARROW to make
// vortex.h reuse them. The vx_* API references `struct Arrow*` directly, so the
// skipped FFI_* typedefs are not needed.
#include "arrow/c/abi.h"

#ifndef USE_OWN_ARROW
#define USE_OWN_ARROW
#endif

// vortex.h's API refers to the Arrow C-data-interface structs via these typedef
// names, which it skips defining under USE_OWN_ARROW. Provide them from Arrow's
// definitions, exactly as vortex.h's own header comment instructs.
using FFI_ArrowSchema = struct ArrowSchema;
using FFI_ArrowArray = struct ArrowArray;
using FFI_ArrowArrayStream = struct ArrowArrayStream;

extern "C" {
#include "vortex.h"  // NOLINT(build/include_subdir)
}

// Declarations for the callback data source this repository injects into vortex-ffi (see
// crates/vortex_callback_io/callback_io.rs); keep in sync with the Rust definitions.
extern "C" {

/// Create an owned handle to the shared, fixed-runtime Paimon callback-reader session.
/// Free it with vx_session_free. Do not configure/register against this session or use it
/// for writers/multi-file sources; those require the fresh vx_session_new API.
vx_session* vx_paimon_read_session_new();

/// Fill `length` bytes starting at `offset` into `dst`. Returns 0 on success and non-zero on
/// failure; a partial read must be reported as a failure. Only the status code crosses the
/// boundary, so the callback is expected to keep its error detail on `ctx`.
///
/// Must be thread-safe: Vortex issues concurrent positional reads for the same context.
using vx_read_at_fn = int32_t (*)(void* ctx, uint64_t offset, uint8_t* dst, size_t length);

/// Release `ctx`. Called exactly once, when the owning data source is freed (including when it
/// fails to open).
using vx_release_fn = void (*)(void* ctx);

/// Host callbacks backing a positional reader.
struct vx_input_callbacks {
    /// Opaque host context, passed back to every callback.
    void* ctx;
    /// Positional read. Required.
    vx_read_at_fn read_at_fn;
    /// Context destructor. Optional; may be null.
    vx_release_fn release_fn;
};

/// Create a callback data source with explicit I/O coalescing. `size` is the total file length
/// in bytes. `max_size` must be in [1, INT64_MAX] and `max_gap` must not exceed it. Returns null
/// and sets `err` on failure. The callback context is released exactly once, even on error.
const vx_data_source* vx_data_source_new_callback_with_coalesce(const vx_session* session,
                                                                vx_input_callbacks callbacks,
                                                                uint64_t size, uint64_t max_gap,
                                                                uint64_t max_size, vx_error** err);

/// Immutable layout and statistics for one file. The input callbacks are released after loading.
struct vx_file_meta;
const vx_file_meta* vx_file_meta_new_callback(const vx_session* session,
                                              vx_input_callbacks callbacks, uint64_t size,
                                              uint64_t max_gap, uint64_t max_size, uint64_t* rows,
                                              int64_t* weight, vx_error** err);
void vx_file_meta_free(const vx_file_meta* meta);
const vx_dtype* vx_file_meta_dtype(const vx_file_meta* meta);

/// Borrows meta for this call. The returned source owns its callbacks and a clone of the footer.
const vx_data_source* vx_data_source_new_callback_with_meta(
    const vx_session* session, vx_input_callbacks callbacks, uint64_t size, uint64_t max_gap,
    uint64_t max_size, const vx_file_meta* meta, vx_error** err);

/// Export standard Arrow batches with at most `batch_size` rows, slicing encoded arrays before
/// materializing string/binary data. `batch_size` must be positive. Consumes `partition` on both
/// success and error; do not free or reuse it afterwards. Returns 0 on success, or 1 and sets
/// `err`. The stream keeps at most one converted batch ahead.
/// Vortex readers and writers share one worker pool. If it has fewer than `prefetch_workers`
/// threads, Vortex grows it to that size. Passing zero uses any workers already in the pool.
int vx_paimon_partition_scan_arrow(const vx_session* session, vx_partition* partition,
                                   size_t batch_size, uint32_t prefetch_workers,
                                   FFI_ArrowArrayStream* stream, vx_error** err);

/// Append `length` bytes from `src` to the host sink. Returns 0 on success and non-zero on failure;
/// a partial write must be reported as a failure. Writes for one sink are sequential, never
/// concurrent.
using vx_write_fn = int32_t (*)(void* ctx, const uint8_t* src, size_t length);

/// Flush whatever the host has buffered. Returns 0 on success and non-zero on failure.
using vx_flush_fn = int32_t (*)(void* ctx);

/// Host callbacks backing a sequential writer.
struct vx_output_callbacks {
    /// Opaque host context, passed back to every callback.
    void* ctx;
    /// Sequential write. Required.
    vx_write_fn write_fn;
    /// Flush. Optional; may be null, in which case flush requests are ignored.
    vx_flush_fn flush_fn;
    /// Context destructor. Optional; may be null.
    vx_release_fn release_fn;
};

enum class vx_column_compression : uint8_t {
    ADAPTIVE = 0,
    NONE = 1,
    ZSTD = 2,
};

struct vx_column_write_options {
    uint64_t data_block_target_bytes;
    uint32_t row_block_size;
    int32_t compression_level;
    vx_column_compression compression;
    bool has_override;
    bool zone_statistics_enabled;
    bool file_statistics_enabled;
};

/// A sink writing a Vortex file through host callbacks.
struct vx_callback_sink;

/// Open a sink writing through `callbacks`. Returns null and sets `err` on failure. Write errors
/// are reported by `vx_callback_sink_close`, since the bytes are produced by a background task.
/// Opening the sink grows the shared worker pool to `worker_threads` if needed.
vx_callback_sink* vx_callback_sink_open(const vx_session* session, vx_output_callbacks callbacks,
                                        const vx_dtype* dtype, uint32_t worker_threads,
                                        const vx_column_write_options* columns, size_t column_count,
                                        vx_error** err);

/// Push an array into the sink. Does not take ownership of `array`.
void vx_callback_sink_push(vx_callback_sink* sink, const vx_array* array, vx_error** error_out);

/// Flush everything pushed so far and write the file footer. Consumes `sink` even on error.
void vx_callback_sink_close(vx_callback_sink* sink, vx_error** error_out);

/// Discard the sink without writing a footer, leaving whatever the host received invalid.
void vx_callback_sink_abort(vx_callback_sink* sink);
}
