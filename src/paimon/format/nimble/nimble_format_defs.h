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

namespace paimon::nimble {

/// "nimble.write.stripe-size": the buffered (uncompressed) size at which the writer encodes and
/// writes a stripe. Overrides `file.block-size` for Nimble. Accepts memory sizes such as "64 mb".
/// The default is ORC's stripe size rather than the reference writer's 256 MiB, as the open stripe
/// is buffered in memory.
static inline const char NIMBLE_WRITE_STRIPE_SIZE[] = "nimble.write.stripe-size";
static constexpr int64_t DEFAULT_NIMBLE_WRITE_STRIPE_SIZE = 64 * 1024 * 1024;

/// "nimble.write.stripe-max-rows": the largest number of rows in a stripe.
static inline const char NIMBLE_WRITE_STRIPE_MAX_ROWS[] = "nimble.write.stripe-max-rows";
static constexpr int64_t DEFAULT_NIMBLE_WRITE_STRIPE_MAX_ROWS = 1024 * 1024 * 1024;

/// "nimble.write.compression-accept-ratio": a compressed payload is kept only when it is at most
/// this fraction of its uncompressed size. The default is the reference writer's
/// `compressionAcceptRatio`.
static inline const char NIMBLE_WRITE_COMPRESSION_ACCEPT_RATIO[] =
    "nimble.write.compression-accept-ratio";
static constexpr double DEFAULT_NIMBLE_WRITE_COMPRESSION_ACCEPT_RATIO = 0.98;

/// Metrics of the Nimble reader and writer, named like the Parquet ones with stripes in place of
/// row groups.
class NimbleMetrics {
 public:
    static inline const char WRITE_RECORD_COUNT[] = "nimble.write.record.count";

    // read
    // stripes.total: the file's stripes with rows; a reader given read ranges counts those of its
    // ranges, and the parallel readers of a prefetch reader count each of the file's stripes once
    // between them. stripes.after-filter: the stripes of the read ranges left after the selection
    // bitmap and chunk statistics.
    static inline const char READ_STRIPES_TOTAL[] = "nimble.read.stripes.total";
    static inline const char READ_STRIPES_AFTER_FILTER[] = "nimble.read.stripes.after-filter";
    // rows: rows returned. stripe-rows-read: rows of the stripes read, every row of a stripe,
    // before the selection bitmap drops rows. It counts rows, not decoding work: columns that
    // decode the selected rows alone decode fewer.
    static inline const char READ_ROWS[] = "nimble.read.rows";
    static inline const char READ_STRIPE_ROWS_READ[] = "nimble.read.stripe-rows-read";
    static inline const char READ_BATCH_COUNT[] = "nimble.read.batch-count";
    // Byte-level read metric. storage-read-bytes: bytes the reader requests from its input stream,
    // metadata included. Bytes the shared prefetch cache serves count too, so it is not the I/O
    // done on storage, which the io.* prefetch metrics report.
    static inline const char READ_STORAGE_BYTES[] = "nimble.read.storage-read-bytes";
};

}  // namespace paimon::nimble
