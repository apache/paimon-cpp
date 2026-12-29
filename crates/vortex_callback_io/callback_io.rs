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

use arrow_array::GenericByteArray;
use arrow_array::RecordBatch;
use arrow_array::builder::OffsetBufferBuilder;
use arrow_array::cast::AsArray;
use arrow_array::ffi_stream::FFI_ArrowArrayStream;
use arrow_array::types::BinaryType;
use arrow_array::types::ByteArrayType;
use arrow_array::types::Utf8Type;
use arrow_schema::ArrowError;
use arrow_schema::DataType;
use arrow_schema::Field;
use futures::FutureExt;
use futures::SinkExt;
use futures::TryStreamExt;
use futures::channel::mpsc;
use futures::channel::mpsc::Sender;
use futures::channel::oneshot;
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
use vortex::buffer::ByteBuffer;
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
use vortex::io::segments::SegmentFuture;
use vortex::io::segments::SegmentId;
use vortex::io::segments::SegmentSource;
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

/// Release the host context exactly once, after the last callback reference is dropped.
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
    release_done: Option<oneshot::Sender<()>>,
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
            // guarantees this runs once, after every in-flight callback has finished.
            unsafe { release(self.ctx) };
        }
        if let Some(done) = self.release_done.take() {
            let _ = done.send(());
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

fn input_target(callbacks: &vx_input_callbacks) -> (Arc<CallbackTarget>, oneshot::Receiver<()>) {
    let (done, receiver) = oneshot::channel();
    let target = Arc::new(CallbackTarget {
        ctx: callbacks.ctx,
        release_fn: callbacks.release_fn,
        release_done: Some(done),
    });
    (target, receiver)
}

unsafe fn open_callback_file(
    session: *const vx_session,
    target: Arc<CallbackTarget>,
    read_at_fn: Option<vx_read_at_fn>,
    size: u64,
    coalesce_config: CoalesceConfig,
    footer: Option<&Footer>,
) -> VortexResult<VortexFile> {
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
    let read_at_fn =
        read_at_fn.ok_or_else(|| vortex_err!("vx_input_callbacks.read_at_fn is required"))?;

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

/// Uncompressed zone arrays can reference their input directly. Detach each statistics
/// segment so a cached array cannot pin unrelated data from a coalesced read.
struct ZoneSegmentSource(Arc<dyn SegmentSource>);

impl SegmentSource for ZoneSegmentSource {
    fn request(&self, id: SegmentId) -> SegmentFuture {
        let request = self.0.request(id);
        async move {
            let bytes = request.await?.try_into_host()?.await?;
            Ok(BufferHandle::new_host(ByteBuffer::copy_from_aligned(
                bytes.as_slice(),
                bytes.alignment(),
            )))
        }
        .boxed()
    }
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

    let source: Arc<dyn SegmentSource> = Arc::new(ZoneSegmentSource(file.segment_source()));
    futures::stream::iter(zoned.into_iter().map(Ok))
        .try_for_each_concurrent(DEFAULT_CONCURRENCY, |node| {
            let source = Arc::clone(&source);
            async move {
                if let Some(layout) = node.as_opt::<Zoned>() {
                    layout.preload_zones(source, file.session()).await
                } else {
                    node.as_::<LegacyStats>()
                        .preload_zones(source, file.session())
                        .await
                }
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
    estimated_size_bytes: *mut i64,
    err: *mut *mut vx_error,
) -> *const vx_file_meta {
    let (target, receiver) = input_target(&callbacks);
    let meta = try_or(err, std::ptr::null(), || unsafe {
        let file = open_callback_file(
            session,
            target,
            callbacks.read_at_fn,
            size,
            CoalesceConfig::new(max_gap, max_size),
            None,
        )?;
        let (footer, bytes) = ffi_runtime().block_on(preload_metadata(&file, size))?;
        write(rows, footer.row_count());
        write(estimated_size_bytes, bytes);
        Ok(vx_file_meta::new(footer))
    });
    // The footer owns no source. Drain the temporary file's I/O driver before returning.
    wait_for_release(receiver);
    meta
}

/// # Safety
///
/// `meta` must be a live metadata handle. Free the result with `vx_dtype_free`.
#[unsafe(no_mangle)]
pub unsafe extern "C-unwind" fn vx_file_meta_dtype(meta: *const vx_file_meta) -> *const vx_dtype {
    vx_dtype::new(vx_file_meta::as_ref(meta).dtype().clone())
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
    release: *mut *mut vx_callback_release,
    err: *mut *mut vx_error,
) -> *const vx_data_source {
    unsafe {
        data_source_new_callback(
            session,
            callbacks,
            size,
            CoalesceConfig::new(max_gap, max_size),
            Some(vx_file_meta::as_ref(meta)),
            release,
            err,
        )
    }
}

/// Create a data source that reads through host callbacks with explicit I/O coalescing.
///
/// `size` is the total file length in bytes. `max_size` must be in `1..=i64::MAX`, and `max_gap`
/// must not exceed it. A smaller gap avoids reading unrelated bytes between sparse requests.
///
/// On success, writes a completion handle to `release` to consume after freeing the source.
/// On error, waits for callback release, writes NULL to `release`, and sets `err`.
///
/// # Safety
///
/// `release` must point to writable storage.
/// `session` must be a valid `vx_session`. `callbacks.read_at_fn` must be non-null and thread-safe.
/// `callbacks.ctx` must remain valid until `release_fn` runs. `err` must be null or point to a null
/// `*mut vx_error`.
#[unsafe(no_mangle)]
pub unsafe extern "C-unwind" fn vx_data_source_new_callback_with_coalesce(
    session: *const vx_session,
    callbacks: vx_input_callbacks,
    size: u64,
    max_gap: u64,
    max_size: u64,
    release: *mut *mut vx_callback_release,
    err: *mut *mut vx_error,
) -> *const vx_data_source {
    unsafe {
        data_source_new_callback(
            session,
            callbacks,
            size,
            CoalesceConfig::new(max_gap, max_size),
            None,
            release,
            err,
        )
    }
}

unsafe fn data_source_new_callback(
    session: *const vx_session,
    callbacks: vx_input_callbacks,
    size: u64,
    coalesce_config: CoalesceConfig,
    footer: Option<&Footer>,
    release: *mut *mut vx_callback_release,
    err: *mut *mut vx_error,
) -> *const vx_data_source {
    let (target, receiver) = input_target(&callbacks);
    let source = try_or(err, std::ptr::null(), || unsafe {
        let file = open_callback_file(
            session,
            target,
            callbacks.read_at_fn,
            size,
            coalesce_config,
            footer,
        )?;
        Ok(vx_data_source::new(MultiLayoutDataSource::new_with_first(
            file.layout_reader()?,
            Vec::new(),
            vec![Some(size)],
            file.session(),
        )))
    });
    let completion = if source.is_null() {
        wait_for_release(receiver);
        std::ptr::null_mut()
    } else {
        Box::into_raw(Box::new(vx_callback_release(receiver)))
    };
    unsafe { release.write(completion) };
    source
}

pub struct vx_callback_release(oneshot::Receiver<()>);

fn wait_for_release(receiver: oneshot::Receiver<()>) {
    // The driver may have to run on this thread when there are no background workers.
    let _ = ffi_runtime().block_on(receiver);
}

/// Consume the completion handle after all handles retaining the data source are freed.
///
/// # Safety
/// `release` must be an unconsumed handle returned by a callback data source constructor.
#[unsafe(no_mangle)]
pub unsafe extern "C-unwind" fn vx_callback_release_wait(release: *mut vx_callback_release) {
    let vx_callback_release(receiver) = *unsafe { Box::from_raw(release) };
    wait_for_release(receiver);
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
    target: Arc<CallbackTarget>,
    release: oneshot::Receiver<()>,
}

pub struct vx_callback_sink_lifetime {
    _target: Arc<CallbackTarget>,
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
    let (done, release) = oneshot::channel();
    let target = Arc::new(CallbackTarget {
        ctx: callbacks.ctx,
        release_fn: callbacks.release_fn,
        release_done: Some(done),
    });

    let session = unsafe { vx_session_ref(session) }?;
    vortex_ensure!(!dtype.is_null());
    let write_fn = callbacks
        .write_fn
        .ok_or_else(|| vortex_err!("vx_output_callbacks.write_fn is required"))?;

    let dtype = vx_dtype::as_ref(dtype).clone();
    let write = CallbackWrite {
        target: Arc::clone(&target),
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
        target,
        release,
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

/// Keep the sink's release barrier pending until the exported arrays are released.
///
/// # Safety
/// `sink` must be live. The host must drop its own lifetime reference before shutting down.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn vx_callback_sink_retain(
    sink: *const vx_callback_sink,
) -> *const vx_callback_sink_lifetime {
    Box::into_raw(Box::new(vx_callback_sink_lifetime {
        _target: Arc::clone(&unsafe { &*sink }.target),
    }))
}

/// # Safety
/// `lifetime` must be an unconsumed handle from `vx_callback_sink_retain`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn vx_callback_sink_lifetime_free(
    lifetime: *const vx_callback_sink_lifetime,
) {
    drop(unsafe { Box::from_raw(lifetime.cast_mut()) });
}

/// Close a callback sink, writing the footer and waiting for retained arrays and callbacks.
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
    let mut release_done = None;
    try_or_default(error_out, || {
        vortex_ensure!(!sink.is_null());
        let vx_callback_sink {
            sink,
            writer,
            target,
            release,
            ..
        } = *unsafe { Box::from_raw(sink) };
        release_done = Some(release);
        drop(target);
        drop(sink);
        ffi_runtime().block_on(async { writer.await.map(|_| ()) })
    });
    // The join may report an error or panic before descendant tasks release their arrays.
    if let Some(release) = release_done {
        wait_for_release(release);
    }
}

/// Abort without finalizing the file and wait for retained arrays and callbacks to be released.
///
/// # Safety
///
/// `sink` must come from `vx_callback_sink_open` and must not have been closed or aborted.
#[unsafe(no_mangle)]
pub unsafe extern "C-unwind" fn vx_callback_sink_abort(sink: *mut vx_callback_sink) {
    if sink.is_null() {
        return;
    }
    let vx_callback_sink {
        sink,
        writer,
        target,
        release,
        ..
    } = *unsafe { Box::from_raw(sink) };
    // Keep the sender open during cancellation so a still-running poll never sees EOF.
    drop(writer);
    drop(target);
    wait_for_release(release);
    drop(sink);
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

// Only the temporary Arrow window uses 64-bit offsets. The stream schema remains
// Utf8/Binary, including for readers that discover the schema before reading any rows.
struct ArrowBatchConverter {
    schema: arrow_schema::SchemaRef,
    target: Field,
    byte_columns: Vec<usize>,
}

impl ArrowBatchConverter {
    fn new(schema: arrow_schema::Schema) -> Self {
        let mut byte_columns = Vec::new();
        let fields = schema
            .fields()
            .iter()
            .enumerate()
            .map(|(index, field)| {
                let dtype = match field.data_type() {
                    DataType::Utf8 => DataType::LargeUtf8,
                    DataType::Binary => DataType::LargeBinary,
                    _ => return Arc::clone(field),
                };
                byte_columns.push(index);
                Arc::new(field.as_ref().clone().with_data_type(dtype))
            })
            .collect::<arrow_schema::Fields>();
        Self {
            schema: Arc::new(schema),
            target: Field::new_struct("", fields, false),
            byte_columns,
        }
    }

    fn batches_for_window(
        &self,
        window: ArrayRef,
        mut ctx: ExecutionCtx,
        max_bytes: i64,
    ) -> VortexResult<impl Iterator<Item = VortexResult<RecordBatch>> + use<>> {
        // Decode once per row window. Nested fields keep their checked Arrow conversion.
        let arrow = window.execute_arrow(Some(&self.target), &mut ctx)?;
        let batch = RecordBatch::from(arrow.as_struct());
        // Move the original batch straight through when no offsets need narrowing.
        let (single, split) = if self.byte_columns.is_empty() {
            (Some(Ok(batch)), None)
        } else {
            (None, Some(self.split_batch(batch, max_bytes)?))
        };
        Ok(single.into_iter().chain(split.into_iter().flatten()))
    }

    fn split_batch(
        &self,
        batch: RecordBatch,
        max_bytes: i64,
    ) -> VortexResult<impl Iterator<Item = VortexResult<RecordBatch>> + use<>> {
        let schema = Arc::clone(&self.schema);
        let byte_columns = self
            .byte_columns
            .iter()
            .map(|&index| {
                let column = batch.column(index);
                let offsets = match column.data_type() {
                    DataType::LargeUtf8 => column.as_string::<i64>().value_offsets(),
                    DataType::LargeBinary => column.as_binary::<i64>().value_offsets(),
                    dtype => vortex_bail!("Unexpected type {dtype} for byte column {index}"),
                };
                Ok((schema.field(index).name().as_str(), offsets))
            })
            .collect::<VortexResult<Vec<_>>>()?;
        let ends = batch_ends(batch.num_rows(), &byte_columns, max_bytes)?;
        let mut start = 0;
        Ok(ends.into_iter().map(move |end| {
            let offset = std::mem::replace(&mut start, end);
            let len = end - offset;
            let columns = batch
                .columns()
                .iter()
                .map(|column| match column.data_type() {
                    DataType::LargeUtf8 => {
                        narrow_bytes::<_, Utf8Type>(column.as_string::<i64>(), offset, len)
                    }
                    DataType::LargeBinary => {
                        narrow_bytes::<_, BinaryType>(column.as_binary::<i64>(), offset, len)
                    }
                    _ if len == batch.num_rows() => Ok(Arc::clone(column)),
                    _ => Ok(column.slice(offset, len)),
                })
                .collect::<VortexResult<Vec<_>>>()?;
            Ok(RecordBatch::try_new(Arc::clone(&schema), columns)?)
        }))
    }
}

// Find the largest common row range that fits every column. Absolute offsets can
// exceed i32::MAX even for a small slice. Null slots can also span physical bytes.
fn batch_ends(
    num_rows: usize,
    columns: &[(&str, &[i64])],
    max_bytes: i64,
) -> VortexResult<Vec<usize>> {
    let mut ends = Vec::new();
    let mut start = 0;
    loop {
        let mut end = num_rows;
        for &(name, offsets) in columns {
            let base = offsets[start];
            if offsets[end] - base <= max_bytes {
                continue;
            }
            end = start + offsets[start + 1..=end].partition_point(|&o| o - base <= max_bytes);
            vortex_ensure!(
                end > start,
                "Value in column '{name}' has {} bytes, exceeding the Arrow offset limit of {max_bytes}",
                offsets[start + 1] - base
            );
        }
        ends.push(end);
        if end == num_rows {
            return Ok(ends);
        }
        start = end;
    }
}

fn narrow_bytes<From, To>(
    array: &GenericByteArray<From>,
    start: usize,
    len: usize,
) -> VortexResult<arrow_array::ArrayRef>
where
    From: ByteArrayType<Offset = i64>,
    To: ByteArrayType<Offset = i32, Native = From::Native>,
{
    let (offsets, values, nulls) = array.slice(start, len).into_parts();
    let base = offsets.first() as usize;
    let values = values.slice_with_length(base, offsets.last() as usize - base);
    let mut shifted = OffsetBufferBuilder::<i32>::new(len);
    for length in offsets.lengths() {
        shifted.push_length(length);
    }
    let shifted = shifted.try_finish().map_err(|err| vortex_err!("{err}"))?;
    // SAFETY: the checked offsets describe the same byte ranges relative to the sliced
    // buffer. The native type, UTF-8 boundaries and sliced validity are unchanged.
    Ok(Arc::new(unsafe {
        GenericByteArray::<To>::new_unchecked(shifted, values, nulls)
    }))
}

fn bounded_arrow_batches<I>(
    input: impl futures::Stream<Item = VortexResult<ArrayRef>> + Unpin + Send + 'static,
    batch_size: usize,
    mut convert: impl FnMut(ArrayRef) -> VortexResult<I> + Send + 'static,
) -> impl Iterator<Item = VortexResult<RecordBatch>> + Send
where
    I: Iterator<Item = VortexResult<RecordBatch>> + Send + Unpin + 'static,
{
    // Keep the compressed input chunk until its last slice is consumed. Large dictionaries
    // can exceed Arrow's offset limit if expanded before applying the host's row limit.
    let batches = input
        .map_ok(move |chunk| {
            futures::stream::iter((0..chunk.len()).step_by(batch_size).map(move |start| {
                chunk.slice(start..start.saturating_add(batch_size).min(chunk.len()))
            }))
        })
        .try_flatten()
        .and_then(move |window| futures::future::ready(convert(window).map(futures::stream::iter)))
        .try_flatten();
    let stopped = Arc::new(AtomicBool::new(false));
    let batches = futures::stream::try_unfold(
        (batches, Arc::clone(&stopped)),
        |(mut batches, stopped)| async move {
            if stopped.load(Ordering::Acquire) {
                return Ok(None);
            }
            let Some(batch) = batches.try_next().await? else {
                return Ok(None);
            };
            Ok(Some((batch, (batches, stopped))))
        },
    );

    PrefetchedBatches {
        inner: ffi_runtime().block_on_stream_prefetch(batches),
        stopped,
    }
}

/// Scan a partition to standard Arrow arrays, slicing compressed chunks before conversion.
///
/// Each window contains at most `batch_size` rows. Decode top-level strings and binary
/// with 64-bit offsets, then split into standard Arrow batches at the 32-bit offset limit.
/// A single oversized value or nested offset overflow fails the stream.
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
        let converter = ArrowBatchConverter::new(normalize_arrow_schema_views(
            session.arrow().to_arrow_schema(array_stream.dtype())?,
        ));
        let schema = Arc::clone(&converter.schema);
        ensure_runtime_workers(prefetch_workers as usize);
        let batches = bounded_arrow_batches(array_stream, batch_size, move |window| {
            converter.batches_for_window(
                window,
                session.create_execution_ctx(),
                i64::from(i32::MAX),
            )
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

fn normalize_dtype_views(dtype: &DataType) -> DataType {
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
    use vortex::array::arrays::ChunkedArray;
    use vortex::array::arrays::DictArray;
    use vortex::array::arrays::PrimitiveArray;
    use vortex::array::arrays::StructArray;
    use vortex::array::arrays::VarBinArray;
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
    fn numeric_and_vector_projection_returns_one_batch() -> VortexResult<()> {
        use arrow_array::types::Float32Type;
        use arrow_array::types::Int64Type;
        use vortex::VortexSessionDefault;
        use vortex::array::arrays::FixedSizeListArray;
        use vortex::session::VortexSession;

        let session = VortexSession::default();
        let ids = PrimitiveArray::from_iter([10i64, 11]).into_array();
        let values = PrimitiveArray::from_iter([1.0f32, 2.0, 3.0, 4.0]).into_array();
        let vectors = FixedSizeListArray::try_new(values, 2, Validity::NonNullable, 2)?;
        let rows =
            StructArray::from_fields(&[("id", ids), ("vec", vectors.into_array())])?.into_array();
        let schema = normalize_arrow_schema_views(session.arrow().to_arrow_schema(rows.dtype())?);
        let converter = ArrowBatchConverter::new(schema);
        assert!(converter.byte_columns.is_empty());
        let mut batches = converter.batches_for_window(rows, session.create_execution_ctx(), 1)?;
        let batch = batches.next().unwrap()?;
        assert!(batches.next().is_none());
        assert_eq!(batch.num_rows(), 2);
        let ids = batch.column(0).as_primitive::<Int64Type>();
        let vectors = batch.column(1).as_fixed_size_list();
        let values = vectors.values().as_primitive::<Float32Type>();
        assert_eq!(ids.values(), &[10, 11]);
        assert_eq!(values.values(), &[1.0, 2.0, 3.0, 4.0]);
        Ok(())
    }

    #[test]
    fn arrow_byte_splits_at_i32_limit() -> VortexResult<()> {
        // Exercise the real limit without allocating the multi-GiB values buffer.
        let limit = i64::from(i32::MAX);
        let offsets = [0, limit, limit, limit + 1, 2 * limit, 2 * limit + 1];
        assert_eq!(batch_ends(5, &[("text", &offsets)], limit)?, [2, 4, 5]);
        let oversized = [limit, 2 * limit + 1];
        let err = batch_ends(1, &[("bytes", &oversized)], limit).unwrap_err();
        assert!(
            err.to_string()
                .contains("column 'bytes' has 2147483648 bytes")
        );
        Ok(())
    }

    #[test]
    fn arrow_byte_splits_keep_columns_and_row_indices_aligned() -> VortexResult<()> {
        use arrow_array::types::Int64Type;
        use vortex::VortexSessionDefault;
        use vortex::array::arrays::VarBinViewArray;
        use vortex::session::VortexSession;

        let session = VortexSession::default().with_handle(ffi_runtime().handle());
        session.enable_edition(ZSTD_2026_02)?;
        let long = "abcdefghijklmn";
        let values =
            VarBinViewArray::from_iter_nullable_str([Some(long), Some("xy"), Some("xyz"), None]);
        let codes = PrimitiveArray::from_option_iter([
            Some(0u8),
            Some(1),
            None,
            Some(2),
            Some(3),
            Some(0),
            Some(1),
            Some(0),
        ]);
        let dict = DictArray::try_new(
            zstd_buffers(&codes.into_array(), 1, &session)?,
            zstd_buffers(&values.into_array(), 1, &session)?,
        )?;
        let binary = ["ab", long, "c", "defg", "h", "ij", "k", "l"];
        let bytes = VarBinViewArray::from_iter_bin(binary).into_array();
        let rows = StructArray::from_fields(&[
            ("text", dict.into_array()),
            ("bytes", zstd_buffers(&bytes, 1, &session)?),
            (
                "_row_idx",
                PrimitiveArray::from_iter(10..18i64).into_array(),
            ),
        ])?
        .into_array();
        let schema = normalize_arrow_schema_views(session.arrow().to_arrow_schema(rows.dtype())?);
        let converter = ArrowBatchConverter::new(schema);
        let DataType::Struct(fields) = converter.target.data_type() else {
            unreachable!();
        };
        assert_eq!(fields[0].data_type(), &DataType::LargeUtf8);
        assert_eq!(fields[1].data_type(), &DataType::LargeBinary);
        let input = futures::stream::iter([Ok(rows)]);
        // With a 16-byte limit, binary forces the first cut and text forces the second.
        // The six-row window ends before the last two rows.
        let batches = bounded_arrow_batches(input, 6, move |window| {
            converter.batches_for_window(window, session.create_execution_ctx(), 16)
        })
        .collect::<VortexResult<Vec<_>>>()?;
        assert_eq!(
            batches
                .iter()
                .map(RecordBatch::num_rows)
                .collect::<Vec<_>>(),
            [2, 3, 1, 2]
        );
        let text = [
            Some(long),
            Some("xy"),
            None,
            Some("xyz"),
            None,
            Some(long),
            Some("xy"),
            Some(long),
        ];
        let mut row = 0;
        for batch in batches {
            let ids = batch.column(2).as_primitive::<Int64Type>();
            for (i, value) in batch.column(0).as_string::<i32>().iter().enumerate() {
                assert_eq!(value, text[row]);
                assert_eq!(
                    batch.column(1).as_binary::<i32>().value(i),
                    binary[row].as_bytes()
                );
                assert_eq!(ids.value(i), 10 + row as i64);
                row += 1;
            }
        }
        Ok(())
    }

    #[test]
    fn arrow_byte_splits_cross_chunk_boundaries_and_keep_row_indices() -> VortexResult<()> {
        use arrow_array::types::Int64Type;
        use vortex::VortexSessionDefault;
        use vortex::session::VortexSession;

        let session = VortexSession::default();
        let first = VarBinArray::from_nullable_strs(vec![Some("skip"), Some("ab"), None]);
        let second = VarBinArray::from_nullable_strs(vec![Some("xyz"), Some("b"), None]);
        let last =
            VarBinArray::from_nullable_strs(vec![Some("ab"), Some("12345"), Some("uv"), None]);
        let dtype = last.dtype().clone();
        let chunks = [first.into_array(), second.into_array(), last.into_array()];
        let text = ChunkedArray::try_new(chunks, dtype)?.into_array();
        let ids = PrimitiveArray::from_iter(10..20i64).into_array();
        let rows = StructArray::from_fields(&[("_row_idx", ids), ("text", text)])?
            .into_array()
            .slice(1..9)?;
        let schema = normalize_arrow_schema_views(session.arrow().to_arrow_schema(rows.dtype())?);
        let converter = ArrowBatchConverter::new(schema);
        let batches = converter
            .batches_for_window(rows, session.create_execution_ctx(), 5)?
            .collect::<VortexResult<Vec<_>>>()?;
        let counts = batches
            .iter()
            .map(RecordBatch::num_rows)
            .collect::<Vec<_>>();
        assert_eq!(counts, [3, 3, 1, 1]);
        let expected = [
            Some("ab"),
            None,
            Some("xyz"),
            Some("b"),
            None,
            Some("ab"),
            Some("12345"),
            Some("uv"),
        ];
        let mut row = 0;
        for batch in &batches {
            let ids = batch.column(0).as_primitive::<Int64Type>();
            for (i, value) in batch.column(1).as_string::<i32>().iter().enumerate() {
                assert_eq!(value, expected[row]);
                assert_eq!(ids.value(i), 11 + row as i64);
                row += 1;
            }
        }
        Ok(())
    }

    #[test]
    fn arrow_byte_splits_rebase_sliced_strings_without_copying_bytes() -> VortexResult<()> {
        use vortex::VortexSessionDefault;
        use vortex::session::VortexSession;

        let session = VortexSession::default();
        let text = VarBinArray::from_nullable_strs(vec![
            Some("skip"),
            Some("ab"),
            None,
            Some("你好"),
            Some(""),
            Some("xyz"),
        ]);
        let bytes = text.bytes().clone();
        let rows = StructArray::from_fields(&[("text", text.into_array())])?.into_array();
        let schema = normalize_arrow_schema_views(session.arrow().to_arrow_schema(rows.dtype())?);
        let converter = ArrowBatchConverter::new(schema);
        let read = |start, end, limit| {
            converter
                .batches_for_window(
                    rows.slice(start..end)?,
                    session.create_execution_ctx(),
                    limit,
                )?
                .collect::<VortexResult<Vec<_>>>()
        };

        let batches = read(1, 6, 6)?;
        assert_eq!(batches.len(), 3);
        for (batch, start) in batches.iter().zip([4, 6, 12]) {
            let array = batch.column(0).as_string::<i32>();
            assert_eq!(array.value_offsets()[0], 0);
            assert_eq!(array.value_data().as_ptr(), bytes[start..].as_ptr());
        }
        let actual = batches
            .iter()
            .flat_map(|batch| batch.column(0).as_string::<i32>().iter())
            .collect::<Vec<_>>();
        assert_eq!(
            actual,
            [Some("ab"), None, Some("你好"), Some(""), Some("xyz")]
        );

        // Even a single batch needs rebasing when its absolute offsets exceed the limit.
        let batches = read(5, 6, 6)?;
        assert_eq!(batches.len(), 1);
        let last = batches[0].column(0).as_string::<i32>();
        assert_eq!(last.value_offsets(), &[0, 3]);
        assert_eq!(last.value_data().as_ptr(), bytes[12..].as_ptr());

        // Even without a split, narrow the offsets relative to the visible bytes.
        let batches = read(1, 6, bytes.len() as i64)?;
        let full = batches[0].column(0).as_string::<i32>();
        assert_eq!(full.value_offsets(), &[0, 2, 2, 8, 8, 11]);
        assert_eq!(full.value_data().as_ptr(), bytes[4..].as_ptr());
        Ok(())
    }

    #[test]
    fn arrow_byte_splits_count_physical_binary_null_spans() -> VortexResult<()> {
        use vortex::VortexSessionDefault;
        use vortex::dtype::Nullability;
        use vortex::session::VortexSession;

        let session = VortexSession::default();
        let mut ctx = session.create_execution_ctx();
        // The null row still spans two bytes that must fit in the zero-copy slice.
        let bytes = buffer![0xffu8, 0, 1, 2, 3, 4];
        let binary = VarBinArray::try_new(
            PrimitiveArray::from_iter([0i64, 2, 4, 6]).into_array(),
            bytes.clone(),
            DType::Binary(Nullability::Nullable),
            Validity::from_iter([true, false, true]),
            &mut ctx,
        )?;
        let rows = StructArray::from_fields(&[("bytes", binary.into_array())])?.into_array();
        let schema = normalize_arrow_schema_views(session.arrow().to_arrow_schema(rows.dtype())?);
        let converter = ArrowBatchConverter::new(schema);
        let batches = converter
            .batches_for_window(rows, ctx, 4)?
            .collect::<VortexResult<Vec<_>>>()?;
        assert_eq!(batches.len(), 2);
        let first = batches[0].column(0).as_binary::<i32>();
        assert_eq!(first.value_offsets(), &[0, 2, 4]);
        assert_eq!(first.iter().collect::<Vec<_>>(), [Some(&bytes[..2]), None]);
        let last = batches[1].column(0).as_binary::<i32>();
        assert_eq!(last.value_offsets(), &[0, 2]);
        assert_eq!(last.value_data().as_ptr(), bytes[4..].as_ptr());
        Ok(())
    }

    #[test]
    fn arrow_byte_splits_reject_oversized_values_and_nested_overflow() -> VortexResult<()> {
        use vortex::VortexSessionDefault;
        use vortex::array::arrays::ConstantArray;
        use vortex::session::VortexSession;

        let session = VortexSession::default();
        let convert = |rows: ArrayRef, limit| -> VortexResult<Vec<RecordBatch>> {
            let schema =
                normalize_arrow_schema_views(session.arrow().to_arrow_schema(rows.dtype())?);
            ArrowBatchConverter::new(schema)
                .batches_for_window(rows, session.create_execution_ctx(), limit)?
                .collect()
        };
        let text = VarBinArray::from_strs(vec!["abc", "你好"]).into_array();
        let rows = StructArray::from_fields(&[("text", text)])?.into_array();
        let err = convert(rows, 5).unwrap_err();
        assert!(err.to_string().contains("column 'text' has 6 bytes"));

        // Nested fields retain the standard offset width. Vortex rejects the repeated
        // value's total size before allocating its output buffer.
        let values = ConstantArray::new("x".repeat(1 << 20), 2048).into_array();
        let nested = StructArray::from_fields(&[("text", values)])?.into_array();
        let rows = StructArray::from_fields(&[("nested", nested)])?.into_array();
        let err = convert(rows, i64::from(i32::MAX)).unwrap_err();
        assert!(err.to_string().contains("does not fit in i32"), "{err}");
        Ok(())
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
            Ok(std::iter::once(Ok(batch)))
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
                1 => {
                    let batch = RecordBatch::new_empty(Arc::new(arrow_schema::Schema::empty()));
                    Ok(std::iter::once(Ok(batch)))
                }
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
            let mut release = ptr::null_mut();
            let data_source = vx_data_source_new_callback_with_coalesce(
                session,
                callbacks,
                size,
                config.distance,
                config.max_size,
                &raw mut release,
                &raw mut error,
            );
            assert!(error.is_null());
            assert!(!data_source.is_null());
            assert!(!release.is_null());

            let mut row_count = vx_estimate::default();
            vx_data_source_get_row_count(data_source, &raw mut row_count);
            assert_eq!(row_count.r#type, vx_estimate_type::VX_ESTIMATE_EXACT);
            assert_eq!(row_count.estimate, 3);

            vx_data_source_free(data_source);
            vx_callback_release_wait(release);
            vx_session_free(session);
        }
    }

    #[test]
    fn test_release_completion_follows_host_callback() {
        struct Gate {
            entered: std::sync::mpsc::Sender<()>,
            proceed: std::sync::mpsc::Receiver<()>,
        }

        unsafe extern "C" fn release(ctx: *mut c_void) {
            let gate = unsafe { Box::from_raw(ctx.cast::<Gate>()) };
            let _ = gate.entered.send(());
            let _ = gate.proceed.recv();
        }

        let (entered, host_entered) = std::sync::mpsc::channel();
        let (host_proceed, proceed) = std::sync::mpsc::channel();
        let (done, mut receiver) = oneshot::channel();
        let target = Arc::new(CallbackTarget {
            ctx: Box::into_raw(Box::new(Gate { entered, proceed })).cast(),
            release_fn: Some(release),
            release_done: Some(done),
        });
        let worker = std::thread::spawn(move || drop(target));
        host_entered.recv().unwrap();
        let pending = receiver.try_recv();
        host_proceed.send(()).unwrap();
        worker.join().unwrap();
        assert_eq!(pending, Ok(None));
        assert_eq!(receiver.try_recv(), Ok(Some(())));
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
            let mut release = ptr::null_mut();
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
                    &raw mut release,
                    &raw mut error,
                );
                assert!(data_source.is_null());
                assert!(release.is_null());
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
            let mut release = ptr::null_mut();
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
                &raw mut release,
                &raw mut error,
            );
            assert!(error.is_null());
            assert!(!data_source.is_null());
            assert!(!release.is_null());

            let mut row_count = vx_estimate::default();
            vx_data_source_get_row_count(data_source, &raw mut row_count);
            assert_eq!(row_count.r#type, vx_estimate_type::VX_ESTIMATE_EXACT);
            assert_eq!(row_count.estimate, 4);

            vx_data_source_free(data_source);
            vx_callback_release_wait(release);
            vx_dtype_free(vx_dtype_ptr);
            vx_session_free(session);
        }
    }
}
