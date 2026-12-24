// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#![allow(non_camel_case_types)]

//! Callback I/O for Vortex using Paimon's `InputStream` and `OutputStream`.
//!
//! Copied into `vortex-ffi/src/` at build time; see `cmake_modules/vortex.diff`.
//! Keep FFI types and signatures in sync with `src/paimon/format/vortex/vortex_ffi.h`.
//!
//! Sink entry points are adapted from Vortex's `vortex-ffi/src/sink.rs`
//! (SPDX-License-Identifier: Apache-2.0, Copyright the Vortex contributors).

use std::collections::HashSet;
use std::ffi::c_int;
use std::ffi::c_void;
use std::io;
use std::ptr::write;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};

use arrow_array::RecordBatch;
use arrow_array::cast::AsArray;
use arrow_array::ffi_stream::FFI_ArrowArrayStream;
use arrow_schema::ArrowError;
use arrow_schema::Field;
use futures::FutureExt;
use futures::SinkExt;
use futures::TryStreamExt;
use futures::channel::mpsc;
use futures::channel::mpsc::Sender;
use futures::future::BoxFuture;
use vortex::array::Array;
use vortex::array::ArrayParts;
use vortex::array::ArrayRef;
use vortex::array::ExecutionCtx;
use vortex::array::IntoArray;
use vortex::array::RecursiveCanonical;
use vortex::array::VortexSessionExecute;
use vortex::array::buffer::BufferHandle;
use vortex::array::stream::ArrayStreamAdapter;
use vortex::buffer::Alignment;
use vortex::buffer::ByteBufferMut;
use vortex::dtype::DType;
use vortex::dtype::FieldPath;
use vortex::editions::EditionSessionExt;
use vortex::encodings::zstd::ZstdBuffers;
use vortex::encodings::zstd::editions::ZSTD_2026_02;
use vortex::error::VortexResult;
use vortex::error::vortex_bail;
use vortex::error::vortex_ensure;
use vortex::error::vortex_err;
use vortex::file::Footer;
use vortex::file::OpenOptionsSessionExt;
use vortex::file::VortexFile;
use vortex::file::VortexWriteOptions;
use vortex::file::WriteOptionsSessionExt;
use vortex::file::WriteStrategyBuilder;
use vortex::file::WriteSummary;
use vortex::io::CoalesceConfig;
use vortex::io::IoBuf;
use vortex::io::VortexReadAt;
use vortex::io::VortexWrite;
use vortex::io::runtime::BlockingRuntime;
use vortex::io::runtime::Handle;
use vortex::io::runtime::Task;
use vortex::io::session::RuntimeSessionExt;
use vortex::layout::layouts::zoned::LegacyStats;
use vortex::layout::layouts::zoned::Zoned;
use vortex::layout::scan::arrow::RecordBatchIteratorAdapter;
use vortex::layout::scan::multi::MultiLayoutDataSource;
use vortex_arrow::ArrowSessionExt;
use vortex_arrow::ExecuteArrowExt;

use crate::data_source::vx_data_source;
use crate::dtype::vx_dtype;
use crate::error::try_or;
use crate::error::try_or_default;
use crate::error::vx_error;
use crate::ffi_runtime;
use crate::scan::vx_partition_free;
use crate::vx_array;
use crate::vx_array_ref;
use crate::vx_partition;
use crate::vx_partition_into_array_stream;
use crate::vx_session;
use crate::vx_session_ref;

/// Fill `length` bytes starting at `offset` into `dst`.
///
/// Returns 0 on success and non-zero on failure; a partial read must be reported as a failure.
/// The host is expected to keep its own error detail on the context, since only a status code
/// crosses the boundary.
pub type vx_read_at_fn =
    unsafe extern "C" fn(ctx: *mut c_void, offset: u64, dst: *mut u8, length: usize) -> i32;

/// Release the host context. Called exactly once, when the owning handle is freed.
pub type vx_release_fn = unsafe extern "C" fn(ctx: *mut c_void);

/// Append `length` bytes from `src` to the host sink.
///
/// Returns 0 on success and non-zero on failure; a partial write must be reported as a failure.
/// Unlike reads, writes are sequential and never concurrent for one sink.
pub type vx_write_fn = unsafe extern "C" fn(ctx: *mut c_void, src: *const u8, length: usize) -> i32;

/// Flush whatever the host has buffered. Returns 0 on success and non-zero on failure.
pub type vx_flush_fn = unsafe extern "C" fn(ctx: *mut c_void) -> i32;

/// Host callbacks backing a positional reader.
#[repr(C)]
#[derive(Clone, Copy)]
pub struct vx_input_callbacks {
    /// Opaque host context, passed back to every callback.
    pub ctx: *mut c_void,
    /// Positional read. Required.
    ///
    /// Must be thread-safe: Vortex issues concurrent positional reads, so this is called from
    /// several blocking threads at once for the same context.
    pub read_at_fn: Option<vx_read_at_fn>,
    /// Context destructor. Optional; when set, it is the last callback invoked.
    pub release_fn: Option<vx_release_fn>,
}

/// Host callbacks backing a sequential writer.
#[repr(C)]
#[derive(Clone, Copy)]
pub struct vx_output_callbacks {
    /// Opaque host context, passed back to every callback.
    pub ctx: *mut c_void,
    /// Sequential write. Required.
    pub write_fn: Option<vx_write_fn>,
    /// Flush. Optional; when null, flush requests are ignored.
    pub flush_fn: Option<vx_flush_fn>,
    /// Context destructor. Optional; when set, it is the last callback invoked.
    pub release_fn: Option<vx_release_fn>,
}

/// Shared host context, released when the last reader or writer reference is dropped.
struct CallbackTarget {
    ctx: *mut c_void,
    release_fn: Option<vx_release_fn>,
}

// SAFETY: the host contract for `vx_input_callbacks` requires `read_at_fn` to be thread-safe for
// concurrent calls on the same `ctx`, which is what makes it sound to move the context across
// threads and share it between concurrent reads.
unsafe impl Send for CallbackTarget {}
// SAFETY: see the `Send` impl above.
unsafe impl Sync for CallbackTarget {}

impl Drop for CallbackTarget {
    fn drop(&mut self) {
        if let Some(release) = self.release_fn {
            // SAFETY: `ctx` was supplied by the host together with `release_fn`, and an `Arc`
            // guarantees this runs once, after every in-flight read has finished.
            unsafe { release(self.ctx) };
        }
    }
}

/// A [`VortexReadAt`] that runs host callbacks on the blocking pool.
struct CallbackReadAt {
    target: Arc<CallbackTarget>,
    read_at_fn: vx_read_at_fn,
    len: u64,
    handle: Handle,
    concurrency: usize,
    coalesce_config: CoalesceConfig,
}

/// Maximum concurrent host reads per file, also bounding blocking-pool usage.
const DEFAULT_CONCURRENCY: usize = 16;

impl VortexReadAt for CallbackReadAt {
    fn coalesce_config(&self) -> Option<CoalesceConfig> {
        // Coalesce reads to reduce remote I/O and blocking-pool overhead.
        Some(self.coalesce_config)
    }

    fn concurrency(&self) -> usize {
        self.concurrency
    }

    fn size(&self) -> BoxFuture<'static, VortexResult<u64>> {
        let len = self.len;
        async move { Ok(len) }.boxed()
    }

    fn read_at(
        &self,
        offset: u64,
        length: usize,
        alignment: Alignment,
    ) -> BoxFuture<'static, VortexResult<BufferHandle>> {
        let target = Arc::clone(&self.target);
        let read_at_fn = self.read_at_fn;
        let len = self.len;
        let handle = self.handle.clone();

        async move {
            handle
                .spawn_blocking(move || {
                    let end = offset
                        .checked_add(length as u64)
                        .ok_or_else(|| vortex_err!("read {offset}+{length} overflows u64"))?;
                    if end > len {
                        vortex_bail!("read {offset}..{end} out of bounds for file of length {len}");
                    }

                    let mut buffer = ByteBufferMut::with_capacity_aligned(length, alignment);
                    if length > 0 {
                        // SAFETY: the spare capacity covers `length` bytes of live allocation, and
                        // the host contract requires the callback to fill exactly that many bytes
                        // before returning success.
                        let status = unsafe {
                            read_at_fn(
                                target.ctx,
                                offset,
                                buffer.spare_capacity_mut().as_mut_ptr().cast::<u8>(),
                                length,
                            )
                        };
                        if status != 0 {
                            vortex_bail!(
                                "host read callback failed with status {status} for {offset}..{end}"
                            );
                        }
                    }
                    // SAFETY: the callback reported success, which per its contract means all
                    // `length` bytes were written.
                    unsafe { buffer.set_len(length) };
                    Ok(BufferHandle::new_host(buffer.freeze()))
                })
                .await
        }
        .boxed()
    }
}

unsafe fn open_callback_file(
    session: *const vx_session,
    callbacks: vx_input_callbacks,
    size: u64,
    coalesce_config: CoalesceConfig,
    footer: Option<&Footer>,
) -> VortexResult<VortexFile> {
    // Take ownership before validation so errors also release the context.
    let target = Arc::new(CallbackTarget {
        ctx: callbacks.ctx,
        release_fn: callbacks.release_fn,
    });

    let session = unsafe { vx_session_ref(session) }?;
    vortex_ensure!(
        coalesce_config.max_size > 0,
        "coalesced max_size must be positive"
    );
    // Vortex adds the distance to file offsets, which are bounded by i64::MAX in Paimon.
    vortex_ensure!(
        coalesce_config.max_size <= i64::MAX as u64,
        "coalesced max_size must not exceed INT64_MAX"
    );
    vortex_ensure!(
        coalesce_config.distance <= coalesce_config.max_size,
        "coalesced max_gap must not exceed max_size"
    );
    let read_at_fn = callbacks
        .read_at_fn
        .ok_or_else(|| vortex_err!("vx_input_callbacks.read_at_fn is required"))?;

    let reader: Arc<dyn VortexReadAt> = Arc::new(CallbackReadAt {
        target,
        read_at_fn,
        len: size,
        handle: session.handle(),
        concurrency: DEFAULT_CONCURRENCY,
        coalesce_config,
    });

    let mut options = session.open_options();
    if let Some(footer) = footer {
        options = options.with_footer(footer.clone()).with_file_size(size);
    }
    ffi_runtime().block_on(async { options.open(reader).await })
}

/// Load the fixed layout tree and statistics tables. A dictionary's values and codes
/// have layouts too, but only the zone statistics subtrees need segment reads.
async fn preload_metadata(file: &VortexFile, size: u64) -> VortexResult<(Footer, i64)> {
    let mut footer = file.footer().clone();
    footer.preload_locations();
    let mut stack = vec![(footer.layout().clone(), false)];
    let mut zone_segments = HashSet::new();
    let mut zoned = Vec::new();
    while let Some((node, in_zone)) = stack.pop() {
        if in_zone {
            zone_segments.extend(node.segment_ids());
        }
        // An unknown aggregate disables the zone map. Its statistics schema cannot be read.
        if node
            .as_opt::<Zoned>()
            .is_some_and(|layout| layout.zone_len() == 0)
        {
            if let Some(data) = node.slot(0)? {
                stack.push((data, in_zone));
            }
            continue;
        }
        let has_zones = node.is::<Zoned>() || node.is::<LegacyStats>();
        for (i, child) in node.children()?.into_iter().enumerate() {
            stack.push((child, in_zone || (has_zones && i == 1)));
        }
        if has_zones {
            zoned.push(node);
        }
    }

    // Charge the serialized tail and distinct statistics segments, independent of I/O coalescing.
    let mut bytes = footer
        .segments_end()
        .and_then(|end| size.checked_sub(end))
        .ok_or_else(|| vortex_err!("Invalid Vortex segment bounds"))?;
    for id in zone_segments {
        let segment = footer
            .segment_map()
            .get(*id as usize)
            .ok_or_else(|| vortex_err!("Invalid zone statistics segment {id}"))?;
        bytes = bytes
            .checked_add(u64::from(segment.length))
            .ok_or_else(|| vortex_err!("Vortex metadata size overflow"))?;
    }

    futures::stream::iter(zoned.into_iter().map(Ok))
        .try_for_each_concurrent(DEFAULT_CONCURRENCY, |node| async move {
            if let Some(layout) = node.as_opt::<Zoned>() {
                layout
                    .preload_zones(file.segment_source(), file.session())
                    .await
            } else {
                node.as_::<LegacyStats>()
                    .preload_zones(file.segment_source(), file.session())
                    .await
            }
        })
        .await?;
    Ok((footer, i64::try_from(bytes)?))
}

crate::box_wrapper!(Footer, vx_file_meta);

/// Preload an immutable footer without retaining the callback source.
///
/// # Safety
///
/// The session and callbacks follow the same contract as `vx_data_source_new_callback_with_coalesce`.
/// The two output pointers must be writable. Free the returned handle with `vx_file_meta_free`.
#[unsafe(no_mangle)]
pub unsafe extern "C-unwind" fn vx_file_meta_new_callback(
    session: *const vx_session,
    callbacks: vx_input_callbacks,
    size: u64,
    max_gap: u64,
    max_size: u64,
    rows: *mut u64,
    weight: *mut i64,
    err: *mut *mut vx_error,
) -> *const vx_file_meta {
    try_or(err, std::ptr::null(), || unsafe {
        let file = open_callback_file(
            session,
            callbacks,
            size,
            CoalesceConfig::new(max_gap, max_size),
            None,
        )?;
        let (footer, bytes) = ffi_runtime().block_on(preload_metadata(&file, size))?;
        write(rows, footer.row_count());
        write(weight, bytes);
        Ok(vx_file_meta::new(footer))
    })
}

/// # Safety
///
/// `meta` must be a live metadata handle. Free the result with `vx_dtype_free`.
#[unsafe(no_mangle)]
pub unsafe extern "C-unwind" fn vx_file_meta_dtype(meta: *const vx_file_meta) -> *const vx_dtype {
    vx_dtype::new(vx_file_meta::as_ref(meta).dtype().clone())
}

fn callback_data_source(file: VortexFile, size: u64) -> VortexResult<*const vx_data_source> {
    Ok(vx_data_source::new(MultiLayoutDataSource::new_with_first(
        file.layout_reader()?,
        Vec::new(),
        vec![Some(size)],
        file.session(),
    )))
}

/// # Safety
///
/// Same contract as `vx_data_source_new_callback_with_coalesce`. The metadata must refer to
/// this file and remain live for the duration of the call.
#[unsafe(no_mangle)]
pub unsafe extern "C-unwind" fn vx_data_source_new_callback_with_meta(
    session: *const vx_session,
    callbacks: vx_input_callbacks,
    size: u64,
    max_gap: u64,
    max_size: u64,
    meta: *const vx_file_meta,
    err: *mut *mut vx_error,
) -> *const vx_data_source {
    try_or(err, std::ptr::null(), || unsafe {
        let file = open_callback_file(
            session,
            callbacks,
            size,
            CoalesceConfig::new(max_gap, max_size),
            Some(vx_file_meta::as_ref(meta)),
        )?;
        callback_data_source(file, size)
    })
}

/// Create a data source that reads through host callbacks with explicit I/O coalescing.
///
/// `size` is the total file length in bytes. `max_size` must be in `1..=i64::MAX`, and `max_gap`
/// must not exceed it. A smaller gap avoids reading unrelated bytes between sparse requests.
///
/// The callbacks and their context are owned by the returned data source and released when
/// it is freed. They are consumed and released even when this call fails, including invalid
/// coalescing options. On error, returns NULL and sets `err`.
///
/// # Safety
///
/// `session` must be a valid `vx_session`. `callbacks.read_at_fn` must be non-null, thread-safe,
/// and valid for as long as the data source lives. `callbacks.ctx` must be valid for the supplied
/// callbacks until `release_fn` is called. `err` must be null or point to a null `*mut vx_error`.
#[unsafe(no_mangle)]
pub unsafe extern "C-unwind" fn vx_data_source_new_callback_with_coalesce(
    session: *const vx_session,
    callbacks: vx_input_callbacks,
    size: u64,
    max_gap: u64,
    max_size: u64,
    err: *mut *mut vx_error,
) -> *const vx_data_source {
    try_or(err, std::ptr::null(), || unsafe {
        let file = open_callback_file(
            session,
            callbacks,
            size,
            CoalesceConfig::new(max_gap, max_size),
            None,
        )?;
        callback_data_source(file, size)
    })
}

/// A [`VortexWrite`] that calls host callbacks inline on the writer's runtime thread.
struct CallbackWrite {
    target: Arc<CallbackTarget>,
    write_fn: vx_write_fn,
    flush_fn: Option<vx_flush_fn>,
}

impl CallbackWrite {
    fn write_slice(&self, bytes: &[u8]) -> io::Result<()> {
        if bytes.is_empty() {
            return Ok(());
        }
        // SAFETY: `bytes` points at a live slice for the duration of the call, and the host
        // contract forbids retaining it afterwards.
        let status = unsafe { (self.write_fn)(self.target.ctx, bytes.as_ptr(), bytes.len()) };
        if status != 0 {
            return Err(io::Error::other(format!(
                "host write callback failed with status {status}"
            )));
        }
        Ok(())
    }

    fn flush_host(&self) -> io::Result<()> {
        let Some(flush) = self.flush_fn else {
            return Ok(());
        };
        // SAFETY: the context is kept alive by `target`.
        let status = unsafe { flush(self.target.ctx) };
        if status != 0 {
            return Err(io::Error::other(format!(
                "host flush callback failed with status {status}"
            )));
        }
        Ok(())
    }
}

impl VortexWrite for CallbackWrite {
    async fn write_all<B: IoBuf>(&mut self, buffer: B) -> io::Result<B> {
        self.write_slice(buffer.as_slice())?;
        Ok(buffer)
    }

    async fn flush(&mut self) -> io::Result<()> {
        self.flush_host()
    }

    async fn shutdown(&mut self) -> io::Result<()> {
        // The host owns its stream and closes it itself, so this only flushes.
        self.flush_host()
    }
}

/// A Vortex file sink backed by host callbacks and a background write task.
pub struct vx_callback_sink {
    sink: Sender<VortexResult<ArrayRef>>,
    writer: Task<VortexResult<WriteSummary>>,
    dtype: DType,
}

#[repr(u8)]
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum vx_column_compression {
    ADAPTIVE = 0,
    NONE = 1,
    ZSTD = 2,
}

/// Top-level column overrides, in the same order as the sink schema.
#[repr(C)]
pub struct vx_column_write_options {
    data_block_target_bytes: u64,
    row_block_size: u32,
    compression_level: i32,
    compression: vx_column_compression,
    has_override: bool,
    zone_statistics_enabled: bool,
    file_statistics_enabled: bool,
}

fn uncompressed(chunk: &ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
    Ok(chunk
        .clone()
        .execute::<RecursiveCanonical>(ctx)?
        .0
        .into_array())
}

// ZstdBuffers compresses the node's own serialized buffers. Nested arrays can store
// their payload in children (for example list elements), so encode those slots too.
fn zstd_buffers(
    chunk: &ArrayRef,
    level: i32,
    session: &vortex::session::VortexSession,
) -> VortexResult<ArrayRef> {
    let compressed = ZstdBuffers::compress(chunk, level, session)?;
    if compressed.slots().is_empty() {
        return Ok(compressed.into_array());
    }
    let mut slots = vortex::array::ArraySlots::new();
    for slot in compressed.slots() {
        slots.push(
            slot.as_ref()
                .map(|child| zstd_buffers(child, level, session))
                .transpose()?,
        );
    }
    Ok(Array::try_from_parts(ArrayParts::new(
        ZstdBuffers,
        compressed.dtype().clone(),
        compressed.len(),
        compressed.data().clone(),
        slots,
    ))?
    .into_array())
}

fn build_write_options(
    session: &vortex::session::VortexSession,
    dtype: &DType,
    columns: &[vx_column_write_options],
) -> VortexResult<VortexWriteOptions> {
    if columns
        .iter()
        .any(|c| c.compression == vx_column_compression::ZSTD)
    {
        session.enable_edition(ZSTD_2026_02)?;
    }
    let mut options = session.write_options();
    let mut builder = WriteStrategyBuilder::from_session(session);
    if !columns.is_empty() {
        let fields = dtype
            .as_struct_fields_opt()
            .ok_or_else(|| vortex_err!("column write options require a struct dtype"))?;
        vortex_ensure!(
            fields.names().len() == columns.len(),
            "column option count mismatch"
        );
        for (name, column) in fields.names().iter().zip(columns) {
            if !column.file_statistics_enabled {
                options =
                    options.with_field_file_statistics(FieldPath::from_name(name.clone()), vec![]);
            }
            if !column.has_override {
                continue;
            }
            vortex_ensure!(
                column.row_block_size > 0 && column.data_block_target_bytes > 0,
                "column block sizes must be positive"
            );
            let mut field = WriteStrategyBuilder::from_session(session)
                .with_row_block_size(column.row_block_size as usize)
                .with_data_block_target_bytes(Some(column.data_block_target_bytes));
            field = match column.compression {
                vx_column_compression::ADAPTIVE => field,
                vx_column_compression::NONE => field.with_compressor(uncompressed),
                vx_column_compression::ZSTD => {
                    let level = column.compression_level;
                    field.with_probe_compressor(uncompressed).with_compressor(
                        move |chunk: &ArrayRef, ctx: &mut ExecutionCtx| {
                            let canonical = uncompressed(chunk, ctx)?;
                            zstd_buffers(&canonical, level, ctx.session())
                        },
                    )
                }
            };
            builder = builder.with_field_writer(
                FieldPath::from_name(name.clone()),
                field.build_with_zone_statistics(column.zone_statistics_enabled),
            );
        }
    }
    Ok(options.with_strategy(builder.build()))
}

unsafe fn callback_sink_open(
    session: *const vx_session,
    callbacks: vx_output_callbacks,
    dtype: *const vx_dtype,
    worker_threads: u32,
    columns: *const vx_column_write_options,
    column_count: usize,
) -> VortexResult<*mut vx_callback_sink> {
    // Take ownership before validation so errors also release the context.
    let target = Arc::new(CallbackTarget {
        ctx: callbacks.ctx,
        release_fn: callbacks.release_fn,
    });

    let session = unsafe { vx_session_ref(session) }?;
    vortex_ensure!(!dtype.is_null());
    let write_fn = callbacks
        .write_fn
        .ok_or_else(|| vortex_err!("vx_output_callbacks.write_fn is required"))?;

    let dtype = vx_dtype::as_ref(dtype).clone();
    let write = CallbackWrite {
        target,
        write_fn,
        flush_fn: callbacks.flush_fn,
    };

    // Limit queued arrays to apply backpressure to the producer.
    let (sink, rx) = mpsc::channel(4);
    let array_stream = ArrayStreamAdapter::new(dtype.clone(), rx.into_stream());

    let columns = if column_count == 0 {
        &[]
    } else {
        vortex_ensure!(!columns.is_null(), "null column write options");
        // SAFETY: the caller keeps this array valid for the duration of sink open.
        unsafe { std::slice::from_raw_parts(columns, column_count) }
    };
    let options = build_write_options(session, &dtype, columns)?;
    ensure_runtime_workers(worker_threads as usize);
    let writer = session
        .handle()
        .spawn(async move { options.write(write, array_stream).await });

    Ok(Box::into_raw(Box::new(vx_callback_sink {
        sink,
        writer,
        dtype,
    })))
}

/// Open a sink that writes a Vortex file through `callbacks`.
///
/// The callbacks (and the context they carry) are owned by the returned sink and released when it is
/// closed or aborted, including when this call fails. Write errors are reported when the sink is
/// closed, since the bytes are produced by a background task. Opening the sink grows the shared
/// worker pool to `worker_threads` if needed.
///
/// On error, returns NULL and sets "err".
///
/// # Safety
///
/// `session` and `dtype` must be valid. `callbacks.write_fn` must be non-null and valid for as long
/// as the sink lives. When `column_count` is positive, `columns` must point to that many
/// initialized entries for the duration of this call.
#[unsafe(no_mangle)]
pub unsafe extern "C-unwind" fn vx_callback_sink_open(
    session: *const vx_session,
    callbacks: vx_output_callbacks,
    dtype: *const vx_dtype,
    worker_threads: u32,
    columns: *const vx_column_write_options,
    column_count: usize,
    err: *mut *mut vx_error,
) -> *mut vx_callback_sink {
    try_or(err, std::ptr::null_mut(), || unsafe {
        callback_sink_open(
            session,
            callbacks,
            dtype,
            worker_threads,
            columns,
            column_count,
        )
    })
}

/// Push an array into a callback sink. Does not take ownership of `array`.
///
/// Errors if the array's DType does not match the sink's.
///
/// # Safety
///
/// `sink` must come from `vx_callback_sink_open` and must not have been closed or aborted.
#[unsafe(no_mangle)]
pub unsafe extern "C-unwind" fn vx_callback_sink_push(
    sink: *mut vx_callback_sink,
    array: *const vx_array,
    error_out: *mut *mut vx_error,
) {
    try_or_default(error_out, || {
        vortex_ensure!(!sink.is_null());

        let array = unsafe { vx_array_ref(array) }?;
        let sink = unsafe { &mut *sink };

        vortex_ensure!(
            *array.dtype() == sink.dtype,
            "array dtype {} does not match sink dtype {}",
            array.dtype(),
            sink.dtype
        );
        ffi_runtime()
            .block_on(sink.sink.send(Ok(array.clone())))
            .map_err(|e| vortex_err!("Send error: {e}"))
    })
}

/// Close a callback sink, flushing everything pushed so far and writing the file footer.
///
/// Consumes `sink` even when it reports an error; do not use it afterwards.
///
/// # Safety
///
/// `sink` must come from `vx_callback_sink_open` and must not have been closed or aborted.
#[unsafe(no_mangle)]
pub unsafe extern "C-unwind" fn vx_callback_sink_close(
    sink: *mut vx_callback_sink,
    error_out: *mut *mut vx_error,
) {
    try_or_default(error_out, || {
        vortex_ensure!(!sink.is_null());
        let vx_callback_sink {
            sink,
            writer,
            dtype: _,
        } = *unsafe { Box::from_raw(sink) };
        // Dropping the sender signals end of input to the write task.
        drop(sink);

        ffi_runtime().block_on(async {
            let _summary = writer.await?;
            VortexResult::Ok(())
        })?;

        Ok(())
    })
}

/// Abort a callback sink. No footer is written, so whatever the host received is not a valid Vortex
/// file. Do not use `sink` afterwards.
///
/// # Safety
///
/// `sink` must come from `vx_callback_sink_open` and must not have been closed or aborted.
#[unsafe(no_mangle)]
pub unsafe extern "C-unwind" fn vx_callback_sink_abort(sink: *mut vx_callback_sink) {
    if sink.is_null() {
        return;
    }
    drop(unsafe { Box::from_raw(sink) });
}

/// Releasing the Arrow stream waits for an active conversion and discards the ready batch.
struct PrefetchedBatches<I: Iterator> {
    inner: I,
    stopped: Arc<AtomicBool>,
}

impl<I: Iterator> Iterator for PrefetchedBatches<I> {
    type Item = I::Item;

    fn next(&mut self) -> Option<Self::Item> {
        self.inner.next()
    }
}

impl<I: Iterator> Drop for PrefetchedBatches<I> {
    fn drop(&mut self) {
        self.stopped.store(true, Ordering::Release);
        self.inner.by_ref().for_each(drop);
    }
}

fn ensure_runtime_workers(requested: usize) {
    // Serialize the check and resize so concurrent requests cannot shrink the shared pool.
    static RESIZE: Mutex<()> = Mutex::new(());
    let _guard = RESIZE.lock().unwrap_or_else(|err| err.into_inner());
    if requested > crate::POOL.worker_count() {
        // Call Rust directly so the enclosing try_or can catch a worker spawn panic.
        crate::POOL.set_workers(requested);
    }
}

fn bounded_arrow_batches(
    input: impl futures::Stream<Item = VortexResult<ArrayRef>> + Unpin + Send + 'static,
    batch_size: usize,
    convert: impl FnMut(ArrayRef) -> VortexResult<RecordBatch> + Send + 'static,
) -> impl Iterator<Item = VortexResult<RecordBatch>> + Send {
    // Keep the compressed input chunk until its last slice is consumed. Large dictionaries
    // can exceed Arrow's offset limit if expanded before applying the host's row limit.
    let slices = input
        .map_ok(move |chunk| {
            futures::stream::iter((0..chunk.len()).step_by(batch_size).map(move |start| {
                chunk.slice(start..start.saturating_add(batch_size).min(chunk.len()))
            }))
        })
        .try_flatten();
    let stopped = Arc::new(AtomicBool::new(false));
    let batches = futures::stream::try_unfold(
        (slices, convert, Arc::clone(&stopped)),
        |(mut slices, mut convert, stopped)| async move {
            if stopped.load(Ordering::Acquire) {
                return Ok(None);
            }
            let Some(slice) = slices.try_next().await? else {
                return Ok(None);
            };
            Ok(Some((convert(slice)?, (slices, convert, stopped))))
        },
    );

    PrefetchedBatches {
        inner: ffi_runtime().block_on_stream_prefetch(batches),
        stopped,
    }
}

/// Scan a partition to standard Arrow arrays, slicing compressed chunks before conversion.
///
/// Each batch contains at most `batch_size` rows and must fit Arrow's Utf8/Binary offsets.
/// The stream keeps at most one converted batch ahead.
///
/// Vortex readers and writers share one worker pool. If it has fewer than `prefetch_workers`
/// threads, Vortex grows it to that size. Passing zero uses any workers already in the pool.
///
/// A non-null `partition` is consumed on success and failure, including a zero batch size. The
/// caller must release a successful `stream` through the Arrow C stream release callback.
///
/// # Safety
///
/// `partition` must be null or a valid, unconsumed partition handle. `session` must be null or
/// a valid session handle. `stream` must be null or point to writable, uninitialized/released storage.
/// On failure the stream storage is unchanged; error ownership follows the other Vortex FFI calls.
#[unsafe(no_mangle)]
pub unsafe extern "C-unwind" fn vx_paimon_partition_scan_arrow(
    session: *const vx_session,
    partition: *mut vx_partition,
    batch_size: usize,
    prefetch_workers: u32,
    stream: *mut FFI_ArrowArrayStream,
    err: *mut *mut vx_error,
) -> c_int {
    try_or(err, 1, || {
        vortex_ensure!(!partition.is_null(), "Vortex partition is null");
        // Reject invalid arguments before executing the partition, but still consume its handle
        // on failure, matching the successful stream conversion's ownership contract.
        let session = (|| {
            vortex_ensure!(batch_size > 0, "Vortex Arrow batch size must be positive");
            let session = unsafe { vx_session_ref(session) }?;
            vortex_ensure!(!stream.is_null(), "Vortex Arrow stream output is null");
            Ok(session.clone())
        })()
        .inspect_err(|_| unsafe { vx_partition_free(partition) })?;
        let array_stream = unsafe { vx_partition_into_array_stream(partition) }?;
        let schema = Arc::new(normalize_arrow_schema_views(
            session.arrow().to_arrow_schema(array_stream.dtype())?,
        ));
        let target = Field::new_struct("", schema.fields().clone(), false);
        ensure_runtime_workers(prefetch_workers as usize);
        let batches = bounded_arrow_batches(array_stream, batch_size, move |slice| {
            let mut ctx = session.create_execution_ctx();
            let arrow = slice.execute_arrow(Some(&target), &mut ctx)?;
            Ok(RecordBatch::from(arrow.as_struct().clone()))
        });
        let iter =
            batches.map(|batch| batch.map_err(|error| ArrowError::ExternalError(Box::new(error))));
        let reader = RecordBatchIteratorAdapter::new(iter, schema);
        unsafe { write(stream, FFI_ArrowArrayStream::new(Box::new(reader))) };
        Ok(0)
    })
}

/// Export standard Arrow string/binary types recursively so the declared schema matches the
/// buffer layout expected by Paimon's C++ reader.
pub(crate) fn normalize_arrow_schema_views(schema: arrow_schema::Schema) -> arrow_schema::Schema {
    let fields = schema
        .fields()
        .iter()
        .cloned()
        .map(normalize_field_views)
        .collect::<arrow_schema::Fields>();
    arrow_schema::Schema::new_with_metadata(fields, schema.metadata)
}

fn normalize_field_views(field: arrow_schema::FieldRef) -> arrow_schema::FieldRef {
    Arc::new(
        field
            .as_ref()
            .clone()
            .with_data_type(normalize_dtype_views(field.data_type())),
    )
}

fn normalize_dtype_views(dtype: &arrow_schema::DataType) -> arrow_schema::DataType {
    use arrow_schema::DataType;
    match dtype {
        DataType::Utf8View => DataType::Utf8,
        DataType::BinaryView => DataType::Binary,
        DataType::Struct(fields) => {
            DataType::Struct(fields.iter().cloned().map(normalize_field_views).collect())
        }
        DataType::List(field) => DataType::List(normalize_field_views(Arc::clone(field))),
        DataType::LargeList(field) => DataType::LargeList(normalize_field_views(Arc::clone(field))),
        DataType::FixedSizeList(field, size) => {
            DataType::FixedSizeList(normalize_field_views(Arc::clone(field)), *size)
        }
        other => other.clone(),
    }
}

#[cfg(test)]
#[cfg(unix)]
mod tests {
    use std::any::Any;
    use std::fs::File;
    use std::os::unix::fs::FileExt;
    use std::ptr;
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use tempfile::NamedTempFile;
    use vortex::array::IntoArray;
    use vortex::array::arrays::PrimitiveArray;
    use vortex::array::stream::SendableArrayStream;
    use vortex::array::validity::Validity;
    use vortex::buffer::buffer;
    use vortex::dtype::DType;
    use vortex::dtype::PType;
    use vortex::expr::stats::Precision;
    use vortex::scan::Partition;

    use super::*;
    use crate::array::vx_array;
    use crate::array::vx_array_free;
    use crate::data_source::vx_data_source_free;
    use crate::data_source::vx_data_source_get_row_count;
    use crate::dtype::vx_dtype;
    use crate::dtype::vx_dtype_free;
    use crate::error::vx_error_free;
    use crate::error::vx_error_message;
    use crate::scan::VxPartitionScan;
    use crate::scan::vx_estimate;
    use crate::scan::vx_estimate_type;
    use crate::session::vx_session_free;
    use crate::session::vx_session_new;
    use crate::sink::vx_array_sink_close;
    use crate::sink::vx_array_sink_open_file;
    use crate::sink::vx_array_sink_push;

    #[test]
    fn column_options_control_written_blocks() -> VortexResult<()> {
        use vortex::VortexSessionDefault;
        use vortex::array::arrays::StructArray;
        use vortex::layout::layouts::chunked::Chunked;
        use vortex::session::VortexSession;

        let session = VortexSession::default().with_handle(ffi_runtime().handle());
        let values = PrimitiveArray::from_iter(0..1024i64).into_array();
        let rows =
            StructArray::from_fields(&[("small", values.clone()), ("large", values)])?.into_array();
        let columns = [
            vx_column_write_options {
                row_block_size: 16,
                data_block_target_bytes: 128,
                compression_level: 1,
                compression: vx_column_compression::NONE,
                has_override: true,
                zone_statistics_enabled: true,
                file_statistics_enabled: true,
            },
            vx_column_write_options {
                row_block_size: 64,
                data_block_target_bytes: 65536,
                compression_level: 1,
                compression: vx_column_compression::ZSTD,
                has_override: true,
                zone_statistics_enabled: true,
                file_statistics_enabled: true,
            },
        ];
        let options = build_write_options(&session, rows.dtype(), &columns)?;
        let mut bytes = ByteBufferMut::empty();
        let summary = ffi_runtime().block_on(options.write(&mut bytes, rows.to_array_stream()))?;
        let root = summary.footer().layout();
        let small = root.slot(1)?.unwrap();
        let large = root.slot(2)?.unwrap();
        // A zoned layout stores data in slot 0 and one statistics row per zone in slot 1.
        assert_eq!(small.slot(1)?.unwrap().row_count(), 64);
        assert_eq!(large.slot(1)?.unwrap().row_count(), 16);
        let small_data = small.slot(0)?.unwrap();
        let large_data = large.slot(0)?.unwrap();
        assert!(small_data.is::<Chunked>());
        assert!(!large_data.is::<Chunked>());
        // Check the actual column payloads, excluding both zone-statistics segments.
        let has_zstd_frame = |leaf: &vortex::layout::LayoutRef| {
            let segment = &summary.footer().segment_map()[*leaf.segment_ids()[0] as usize];
            let start = segment.offset as usize;
            bytes[start..start + segment.length as usize]
                .windows(4)
                .any(|window| window == [0x28, 0xb5, 0x2f, 0xfd])
        };
        assert!(!has_zstd_frame(&small_data.slot(0)?.unwrap()));
        assert!(has_zstd_frame(&large_data));
        Ok(())
    }

    #[test]
    fn file_and_zone_statistics_control_predicate_pruning_independently() -> VortexResult<()> {
        use vortex::VortexSessionDefault;
        use vortex::array::arrays::StructArray;
        use vortex::expr::{col, eq, lit};
        use vortex::layout::scan::metrics::ScanUsage;
        use vortex::layout::scan::split_by::SplitBy;
        use vortex::session::VortexSession;

        let session = VortexSession::default().with_handle(ffi_runtime().handle());
        // Two default-sized zones. Only the first contains 123, so the footer cannot prune.
        let values = PrimitiveArray::from_iter(0..16384i32).into_array();
        let rows = StructArray::from_fields(&[
            ("default", values.clone()),
            ("enabled", values.clone()),
            ("no_zone", values.clone()),
            ("no_file", values.clone()),
            ("neither", values),
        ])?
        .into_array();
        let column = |has_override, zone_statistics_enabled, file_statistics_enabled| {
            vx_column_write_options {
                row_block_size: 8192,
                data_block_target_bytes: 1024 * 1024,
                compression_level: 1,
                compression: vx_column_compression::ADAPTIVE,
                has_override,
                zone_statistics_enabled,
                file_statistics_enabled,
            }
        };
        let columns = [
            column(false, true, true),
            column(true, true, true),
            column(true, false, true),
            column(false, true, false),
            column(true, false, false),
        ];
        let options = build_write_options(&session, rows.dtype(), &columns)?;
        ffi_runtime().block_on(async {
            let mut bytes = ByteBufferMut::empty();
            options.write(&mut bytes, rows.to_array_stream()).await?;
            let file = session.open_options().open_buffer(bytes)?;
            let stats = file.file_stats().unwrap();
            for (field, has_file_stats, pruned) in [
                ("default", true, 1),
                ("enabled", true, 1),
                ("no_zone", true, 0),
                ("no_file", false, 1),
                ("neither", false, 0),
            ] {
                let (entry, _) = stats.get_by_path(&FieldPath::from_name(field)).unwrap();
                assert_eq!(!entry.is_empty(), has_file_stats, "{field}");
                let outside = eq(col(field), lit(16384i32));
                assert_eq!(file.can_prune(&outside)?, has_file_stats, "{field}");

                let predicate = eq(col(field), lit(123i32));
                assert!(!file.can_prune(&predicate)?);
                for pruning_only in [false, true] {
                    let usage = Arc::new(ScanUsage::default());
                    let rows = file
                        .scan()?
                        .with_split_by(SplitBy::RowCount(8192))
                        .with_filter(predicate.bind(file.dtype())?)
                        .with_pruning_only(pruning_only)
                        .with_usage(Arc::clone(&usage))
                        .into_stream()?
                        .try_fold(0, |rows, batch| async move { Ok(rows + batch.len()) })
                        .await?;
                    let counts = usage.snapshot();
                    assert_eq!(counts.splits_attempted, 2, "{field}");
                    assert_eq!(counts.splits_pruned, pruned, "{field}");
                    if pruning_only {
                        assert_eq!(rows as u64, (2 - pruned) * 8192, "{field}");
                        assert_eq!(counts.splits_empty_after_predicate, 0, "{field}");
                    } else {
                        assert_eq!(rows, 1, "{field}");
                        assert_eq!(counts.splits_empty_after_predicate, 1 - pruned, "{field}");
                    }
                }
            }
            Ok(())
        })
    }

    #[test]
    fn test_bounded_arrow_batch_lookahead() {
        use std::sync::mpsc::{self, RecvTimeoutError};
        use std::time::Duration;

        let pool = ffi_runtime().new_pool();
        pool.set_workers(1);
        let (converted, observed) = mpsc::channel();
        let chunk = PrimitiveArray::new(buffer![1i32, 2, 3, 4, 5], Validity::NonNullable);
        let input = futures::stream::iter([Ok(chunk.into_array())]);
        let mut batches = bounded_arrow_batches(input, 2, move |slice| {
            let batch = RecordBatch::new_empty(Arc::new(arrow_schema::Schema::empty()));
            converted.send(slice.len()).unwrap();
            Ok(batch)
        });
        assert_eq!(observed.recv_timeout(Duration::from_secs(5)).unwrap(), 2);
        assert_eq!(
            observed.recv_timeout(Duration::from_millis(50)),
            Err(RecvTimeoutError::Timeout)
        );
        batches.next().unwrap().unwrap();
        assert_eq!(observed.recv_timeout(Duration::from_secs(5)).unwrap(), 2);
        // The last slice must not be converted when the consumer stops early.
        drop(batches);
        assert_eq!(observed.try_recv(), Err(mpsc::TryRecvError::Disconnected));
    }

    #[test]
    fn test_bounded_arrow_batch_error_ends_stream() {
        let chunk = PrimitiveArray::new(buffer![1i32, 2, 3], Validity::NonNullable);
        let input = futures::stream::iter([Ok(chunk.into_array())]);
        let mut count = 0;
        let mut batches = bounded_arrow_batches(input, 1, move |_| {
            count += 1;
            match count {
                1 => Ok(RecordBatch::new_empty(Arc::new(
                    arrow_schema::Schema::empty(),
                ))),
                2 => vortex_bail!("conversion failed"),
                _ => panic!("converted a slice after an error"),
            }
        });
        batches.next().unwrap().unwrap();
        assert!(
            batches
                .next()
                .unwrap()
                .unwrap_err()
                .to_string()
                .contains("conversion failed")
        );
        assert!(batches.next().is_none());
    }

    #[test]
    fn test_arrow_export_failures_consume_partition() {
        struct TrackedPartition {
            executions: Arc<AtomicUsize>,
            drops: Arc<AtomicUsize>,
        }

        impl Drop for TrackedPartition {
            fn drop(&mut self) {
                self.drops.fetch_add(1, Ordering::SeqCst);
            }
        }

        impl Partition for TrackedPartition {
            fn as_any(&self) -> &dyn Any {
                self
            }

            fn index(&self) -> usize {
                0
            }

            fn row_count(&self) -> Precision<u64> {
                Precision::Exact(0)
            }

            fn byte_size(&self) -> Precision<u64> {
                Precision::Exact(0)
            }

            fn execute(self: Box<Self>) -> VortexResult<SendableArrayStream> {
                self.executions.fetch_add(1, Ordering::SeqCst);
                vortex_bail!("partition execution failed")
            }
        }

        unsafe {
            let session = vx_session_new();
            for (batch_size, null_session, null_stream, expected_error, expected_executions) in [
                (0, false, false, "batch size must be positive", 0),
                (1, true, false, "null vx_session", 0),
                (1, false, true, "stream output is null", 0),
                (1, false, false, "partition execution failed", 1),
            ] {
                let executions = Arc::new(AtomicUsize::new(0));
                let drops = Arc::new(AtomicUsize::new(0));
                let partition =
                    vx_partition::new(VxPartitionScan::Pending(Box::new(TrackedPartition {
                        executions: Arc::clone(&executions),
                        drops: Arc::clone(&drops),
                    })));
                let mut stream = FFI_ArrowArrayStream::empty();
                let mut error = ptr::null_mut();
                let status = vx_paimon_partition_scan_arrow(
                    if null_session { ptr::null() } else { session },
                    partition,
                    batch_size,
                    0,
                    if null_stream {
                        ptr::null_mut()
                    } else {
                        &raw mut stream
                    },
                    &raw mut error,
                );
                assert_eq!(status, 1);
                assert!(!error.is_null());
                assert!(
                    vx_error_message(error)
                        .as_str()
                        .unwrap()
                        .contains(expected_error)
                );
                vx_error_free(error);
                assert_eq!(executions.load(Ordering::SeqCst), expected_executions);
                assert_eq!(drops.load(Ordering::SeqCst), 1);
                assert!(stream.release().is_none());
            }
            vx_session_free(session);
        }
    }

    struct FileContext {
        file: File,
    }

    unsafe extern "C" fn file_read_at(
        ctx: *mut c_void,
        offset: u64,
        dst: *mut u8,
        length: usize,
    ) -> i32 {
        // SAFETY: `ctx` is the `FileContext` handed to the callback data source, and `dst`
        // covers `length` bytes, per the callback contract.
        let context = unsafe { &*ctx.cast::<FileContext>() };
        let buffer = unsafe { std::slice::from_raw_parts_mut(dst, length) };
        match context.file.read_exact_at(buffer, offset) {
            Ok(()) => 0,
            Err(_) => -1,
        }
    }

    unsafe extern "C" fn file_release(ctx: *mut c_void) {
        // SAFETY: the context was leaked from a `Box` when the callbacks were built, and this runs
        // exactly once.
        drop(unsafe { Box::from_raw(ctx.cast::<FileContext>()) });
    }

    // Read a file written by the standard sink through host callbacks.
    #[test]
    #[cfg_attr(miri, ignore)]
    fn test_callback_data_source_round_trip() {
        let temp_file = NamedTempFile::new().unwrap();
        let path = temp_file.path().to_str().unwrap().to_string();
        let dtype = DType::Primitive(PType::I32, false.into());

        unsafe {
            let session = vx_session_new();
            let vx_dtype_ptr = vx_dtype::new(dtype);
            let mut error = ptr::null_mut();

            let sink = vx_array_sink_open_file(
                session,
                crate::string::vx_view::from_str(&path),
                vx_dtype_ptr,
                &raw mut error,
            );
            assert!(error.is_null());
            let array = PrimitiveArray::new(buffer![1i32, 2i32, 3i32], Validity::NonNullable);
            let vx_array_ptr = vx_array::new(array.into_array());
            vx_array_sink_push(sink, vx_array_ptr, &raw mut error);
            assert!(error.is_null());
            vx_array_sink_close(sink, &raw mut error);
            assert!(error.is_null());
            vx_array_free(vx_array_ptr);
            vx_dtype_free(vx_dtype_ptr);

            let file = File::open(&path).unwrap();
            let size = file.metadata().unwrap().len();
            let context = Box::into_raw(Box::new(FileContext { file }));
            let callbacks = vx_input_callbacks {
                ctx: context.cast::<c_void>(),
                read_at_fn: Some(file_read_at),
                release_fn: Some(file_release),
            };

            let config = CoalesceConfig::object_storage();
            let data_source = vx_data_source_new_callback_with_coalesce(
                session,
                callbacks,
                size,
                config.distance,
                config.max_size,
                &raw mut error,
            );
            assert!(error.is_null());
            assert!(!data_source.is_null());

            let mut row_count = vx_estimate::default();
            vx_data_source_get_row_count(data_source, &raw mut row_count);
            assert_eq!(row_count.r#type, vx_estimate_type::VX_ESTIMATE_EXACT);
            assert_eq!(row_count.estimate, 3);

            vx_data_source_free(data_source);
            vx_session_free(session);
        }
    }

    #[test]
    #[cfg_attr(miri, ignore)]
    fn test_rejected_callbacks_release_context() {
        static RELEASED: AtomicBool = AtomicBool::new(false);

        unsafe extern "C" fn mark_released(_ctx: *mut c_void) {
            RELEASED.store(true, Ordering::SeqCst);
        }

        unsafe {
            let session = vx_session_new();
            let mut error = ptr::null_mut();
            let config = CoalesceConfig::object_storage();
            for input_session in [session.cast_const(), ptr::null()] {
                RELEASED.store(false, Ordering::SeqCst);
                let data_source = vx_data_source_new_callback_with_coalesce(
                    input_session,
                    vx_input_callbacks {
                        ctx: ptr::null_mut(),
                        read_at_fn: None,
                        release_fn: Some(mark_released),
                    },
                    0,
                    config.distance,
                    config.max_size,
                    &raw mut error,
                );
                assert!(data_source.is_null());
                assert!(!error.is_null());
                if input_session.is_null() {
                    assert!(
                        vx_error_message(error)
                            .as_str()
                            .unwrap()
                            .contains("null vx_session")
                    );
                }
                vx_error_free(error);
                error = ptr::null_mut();
                assert!(RELEASED.load(Ordering::SeqCst));
            }

            RELEASED.store(false, Ordering::SeqCst);
            let sink = vx_callback_sink_open(
                ptr::null(),
                vx_output_callbacks {
                    ctx: ptr::null_mut(),
                    write_fn: None,
                    flush_fn: None,
                    release_fn: Some(mark_released),
                },
                ptr::null(),
                0,
                ptr::null(),
                0,
                &raw mut error,
            );
            assert!(sink.is_null());
            assert!(!error.is_null());
            assert!(
                vx_error_message(error)
                    .as_str()
                    .unwrap()
                    .contains("null vx_session")
            );
            vx_error_free(error);
            assert!(RELEASED.load(Ordering::SeqCst));

            vx_session_free(session);
        }
    }

    // Round-trip through an in-memory buffer using only callbacks.
    #[test]
    #[cfg_attr(miri, ignore)]
    fn test_callback_sink_round_trip() {
        struct BufferContext {
            data: Mutex<Vec<u8>>,
        }

        unsafe extern "C" fn buffer_write(ctx: *mut c_void, src: *const u8, length: usize) -> i32 {
            // SAFETY: `ctx` is the `Arc<BufferContext>` handed to the sink, and `src` covers
            // `length` bytes, per the callback contract.
            let holder = unsafe { &*ctx.cast::<Arc<BufferContext>>() };
            let bytes = unsafe { std::slice::from_raw_parts(src, length) };
            holder.data.lock().unwrap().extend_from_slice(bytes);
            0
        }

        unsafe extern "C" fn buffer_read_at(
            ctx: *mut c_void,
            offset: u64,
            dst: *mut u8,
            length: usize,
        ) -> i32 {
            // SAFETY: as above; `dst` covers `length` writable bytes.
            let holder = unsafe { &*ctx.cast::<Arc<BufferContext>>() };
            let data = holder.data.lock().unwrap();
            let Ok(start) = usize::try_from(offset) else {
                return -1;
            };
            let Some(end) = start.checked_add(length) else {
                return -1;
            };
            if end > data.len() {
                return -1;
            }
            let dst = unsafe { std::slice::from_raw_parts_mut(dst, length) };
            dst.copy_from_slice(&data[start..end]);
            0
        }

        unsafe extern "C" fn buffer_release(ctx: *mut c_void) {
            // SAFETY: each handle was given its own leaked `Arc` clone, released exactly once.
            drop(unsafe { Box::from_raw(ctx.cast::<Arc<BufferContext>>()) });
        }

        let shared = Arc::new(BufferContext {
            data: Mutex::new(Vec::new()),
        });
        let dtype = DType::Primitive(PType::I32, false.into());

        unsafe {
            let session = vx_session_new();
            let vx_dtype_ptr = vx_dtype::new(dtype);
            let mut error = ptr::null_mut();

            let out_ctx = Box::into_raw(Box::new(Arc::clone(&shared)));
            let sink = vx_callback_sink_open(
                session,
                vx_output_callbacks {
                    ctx: out_ctx.cast::<c_void>(),
                    write_fn: Some(buffer_write),
                    flush_fn: None,
                    release_fn: Some(buffer_release),
                },
                vx_dtype_ptr,
                0,
                ptr::null(),
                0,
                &raw mut error,
            );
            assert!(error.is_null());
            assert!(!sink.is_null());

            // A rejected null array must leave the sink usable for subsequent writes.
            vx_callback_sink_push(sink, ptr::null(), &raw mut error);
            assert!(!error.is_null());
            assert!(
                vx_error_message(error)
                    .as_str()
                    .unwrap()
                    .contains("null vx_array")
            );
            vx_error_free(error);
            error = ptr::null_mut();

            let array =
                PrimitiveArray::new(buffer![10i32, 20i32, 30i32, 40i32], Validity::NonNullable);
            let vx_array_ptr = vx_array::new(array.into_array());
            vx_callback_sink_push(sink, vx_array_ptr, &raw mut error);
            assert!(error.is_null());
            vx_callback_sink_close(sink, &raw mut error);
            assert!(error.is_null());
            vx_array_free(vx_array_ptr);

            let size = shared.data.lock().unwrap().len() as u64;
            assert!(size > 0, "the sink must have written through the callback");

            let in_ctx = Box::into_raw(Box::new(Arc::clone(&shared)));
            let config = CoalesceConfig::object_storage();
            let data_source = vx_data_source_new_callback_with_coalesce(
                session,
                vx_input_callbacks {
                    ctx: in_ctx.cast::<c_void>(),
                    read_at_fn: Some(buffer_read_at),
                    release_fn: Some(buffer_release),
                },
                size,
                config.distance,
                config.max_size,
                &raw mut error,
            );
            assert!(error.is_null());
            assert!(!data_source.is_null());

            let mut row_count = vx_estimate::default();
            vx_data_source_get_row_count(data_source, &raw mut row_count);
            assert_eq!(row_count.r#type, vx_estimate_type::VX_ESTIMATE_EXACT);
            assert_eq!(row_count.estimate, 4);

            vx_data_source_free(data_source);
            vx_dtype_free(vx_dtype_ptr);
            vx_session_free(session);
        }
    }
}
