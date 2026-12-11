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
#include <optional>
#include <string>
#include <string_view>
#include <variant>
#include <vector>

#include "paimon/format/nimble/nimble_metadata.h"
#include "paimon/format/nimble/nimble_schema.h"
#include "paimon/result.h"
#include "paimon/type_fwd.h"

namespace arrow {
class Schema;
}  // namespace arrow

// Chunk statistics (the `columnar.chunk.stats` and `columnar.chunk.stats.v2` sections defined in
// the format's ChunkStats.fbs), vectorized file statistics (the `columnar.vectorized_stats`
// section) and their conversion to paimon column statistics.

namespace paimon::nimble {

class Decoder;
class Encoder;

/// A chunk's minimum or maximum, typed like the stream's values.
using ChunkBound = std::variant<int8_t, uint8_t, int16_t, uint16_t, int32_t, uint32_t, int64_t,
                                uint64_t, float, double, bool, std::string>;

/// Statistics of one chunk of a stream.
struct ChunkInfo {
    uint32_t rows = 0;
    /// Unknown in files written before per-chunk null counts were added.
    std::optional<uint32_t> null_count = 0;
    /// Size of the chunk in bytes, header included.
    uint32_t size = 0;
    /// Both present, or both absent when the chunk has no usable bounds.
    std::optional<ChunkBound> min;
    std::optional<ChunkBound> max;
};

/// Statistics of one stream in one stripe, merged over its chunks.
struct StreamStripeStats {
    /// Whether the stream has data in the stripe.
    bool present = false;
    uint64_t rows = 0;
    /// Unknown when a chunk's null count is unknown.
    std::optional<uint64_t> null_count = 0;
    /// False when a chunk that may hold non-null values has no bounds.
    bool bounds_complete = true;
    std::optional<ChunkBound> min;
    std::optional<ChunkBound> max;
};

/// Statistics of one stripe, indexed by stream offset.
struct StripeStats {
    uint64_t rows = 0;
    /// False when the file has no chunk statistics for the stripe.
    bool available = false;
    std::vector<StreamStripeStats> streams;
};

/// Truncates string bounds to `kMaxChunkStringStatSize` bytes, keeping them valid bounds: the
/// minimum keeps its prefix and the maximum is rounded up. Returns false when the maximum cannot
/// be rounded up, in which case the chunk must not record bounds.
bool TruncateStringBounds(std::string* min, std::string* max);

/// Merges the chunks of a stream in a stripe.
StreamStripeStats MergeChunks(const std::vector<ChunkInfo>& chunks);

/// Serializes the chunk statistics of a stripe group, indexed by stripe then stream offset, as
/// a StripeChunkStatsV2 table.
Result<std::string> SerializeChunkStatsGroup(
    const std::vector<std::vector<std::vector<ChunkInfo>>>& group, uint32_t stream_count,
    const Encoder& encoder);

/// Parses the chunk statistics of a stripe group of `stripe_count` stripes into per-stripe,
/// per-stream statistics. Version 1 carries null counts only.
Result<std::vector<std::vector<StreamStripeStats>>> ParseChunkStatsGroup(std::string_view data,
                                                                         bool v2,
                                                                         uint32_t stripe_count,
                                                                         const Decoder& decoder);

/// Chunk statistics of a stream that disagree with its stripe, and so were not used.
struct InconsistentStreamStats {
    /// The index of the stripe in the statistics given to BuildColumnStats().
    size_t stripe = 0;
    uint32_t stream = 0;
    std::string reason;
};

/// What BuildColumnStats() could not take from the chunk statistics.
struct ChunkStatsGaps {
    /// Per field of the schema, whether a stripe has no usable chunk statistics for it, because
    /// the file records none for the stripe or records ones that disagree with it: its null count
    /// and bounds are then unknown, and other statistics of the file may serve instead.
    std::vector<bool> incomplete;
    std::vector<InconsistentStreamStats> inconsistent;
};

/// Builds the paimon statistics of the top-level columns of `schema` from the statistics of the
/// stripes in `stripes`. Statistics are unknown when a stripe has no chunk statistics.
///
/// The statistics of a stripe are used for a column only when they cover its rows: the streams
/// of a top-level column hold a row for every row of the stripe the root nulls stream does not
/// mark null, and a stream counts no more nulls than rows. Statistics that disagree, or whose
/// coverage cannot be confirmed because the root null count is unknown, leave the column's null
/// count and bounds unknown, so a predicate keeps the stripe rather than drop rows it holds.
/// `gaps`, when given, receives what was not used.
Result<ColumnStatsVector> BuildColumnStats(const arrow::Schema& schema, const SchemaNode& root,
                                           const std::vector<StripeStats>& stripes,
                                           ChunkStatsGaps* gaps = nullptr);

/// Builds the paimon statistics of the top-level columns of `schema` from `data`, the
/// `columnar.vectorized_stats` section of a file of `row_count` rows, which holds an entry per
/// node of the engine type of the schema rooted at `root`, the type the reference reader reads
/// it as, in pre-order. Bounds the section lacks, or whose streams hold another number of entries
/// than the schema has nodes of their kind, are unknown, and so are null counts that disagree
/// with `row_count`. Fails with NotImplemented on a
/// schema whose engine type is unknown, such as one holding a hybrid flat map, and with Invalid on
/// a corrupt section or on counts for another number of nodes.
Result<ColumnStatsVector> BuildColumnStatsFromVectorizedStats(const arrow::Schema& schema,
                                                              const SchemaNode& root,
                                                              uint64_t row_count,
                                                              std::string_view data,
                                                              const Decoder& decoder);

/// Maps each field of `schema` to the child of `root` with the same name.
Result<std::vector<const SchemaNode*>> MatchTopLevelFields(const arrow::Schema& schema,
                                                           const SchemaNode& root);

}  // namespace paimon::nimble
