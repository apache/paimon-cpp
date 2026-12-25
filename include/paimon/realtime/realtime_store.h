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
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "paimon/reader/batch_reader.h"
#include "paimon/realtime/offset_range.h"
#include "paimon/record_batch.h"
#include "paimon/result.h"
#include "paimon/statistics_mode.h"
#include "paimon/visibility.h"

struct ArrowSchema;

namespace paimon {

class FileSystem;
class MemoryPool;
class Predicate;
class RoaringBitmap64;

enum class PAIMON_EXPORT RealtimeStoreMode {
    APPEND_ONLY,
    PRIMARY_KEY,
    /// Experimental mode whose persisted data and index formats may change in future releases.
    DEDUPLICATE,
};

/// Parameters used to create a real-time store.
struct PAIMON_EXPORT RealtimeStoreCreateRequest {
    /// Physical write schema whose ownership is transferred to the consumer. Its layout is
    /// mode-specific and contains a non-null int64 `_REALTIME_OFFSET` field.
    std::unique_ptr<::ArrowSchema> write_schema;
    /// Table options available to the store implementation.
    std::map<std::string, std::string> options;
    /// Memory pool for allocations retained by the store.
    std::shared_ptr<MemoryPool> memory_pool;
    /// Requested store mode.
    RealtimeStoreMode mode = RealtimeStoreMode::APPEND_ONLY;
    /// Statistics collected by the store for query pruning.
    StatisticsMode statistics_mode = StatisticsMode::NONE;
    /// Directory used by the default store for immutable spill files when
    /// `realtime.spill-enabled` is true. Custom stores may ignore this hint.
    std::string temp_directory = "";
    /// File system used to access `temp_directory`. The default store retains shared ownership
    /// for its lifetime. Custom stores may ignore this hint.
    std::shared_ptr<FileSystem> file_system = nullptr;
    /// User-defined deduplicate key field names when key-based deduplication is configured; empty
    /// otherwise.
    std::vector<std::string> deduplicate_key_fields = {};
};

/// A record batch and its application-assigned offset bounds.
///
/// Append-mode batches use the append store-write schema
/// [_REALTIME_OFFSET, table write fields], and offsets are strictly increasing before the batch
/// enters the store. Primary-key batches use the real-time primary-key store-write schema, are
/// sorted by full primary key then sequence number, and retain the original offset in
/// `_REALTIME_OFFSET`.
/// `offset_range` is the left-closed, right-open envelope from the first application offset through
/// one past the last; offsets may have gaps, so its count is not the batch row count.
struct PAIMON_EXPORT RealtimeWriteBatch {
    /// Input batch whose ownership is transferred to `RealtimeStore::Write`.
    std::unique_ptr<RecordBatch> batch;
    /// Left-closed, right-open offset envelope covered by `batch`.
    OffsetRange offset_range;
};

/// Current memory and row counts tracked by a `RealtimeStore`.
///
/// Row counts are physical stored rows. For primary-key stores they include old versions and
/// delete records, rather than the rows visible after merge-on-read. A segment removed by
/// `AdvanceCommittedOffset` is no longer included, even if an older read view still pins it.
/// Deduplicate stores also include retained in-memory key-index buffers and offset bitmaps.
struct PAIMON_EXPORT RealtimeStoreDataUsage {
    uint64_t building_memory_bytes = 0;
    uint64_t sealed_memory_bytes = 0;
    uint64_t building_row_count = 0;
    uint64_t sealed_row_count = 0;
};

/// Opaque handle to an immutable segment returned by `RealtimeStore::SealForCommit`.
///
/// A plugin may store the segment in memory or in spill files. Callers use this handle only to
/// request commit readers and inspect its offset range and row count.
class PAIMON_EXPORT RealtimeSegmentHandle {
 public:
    virtual ~RealtimeSegmentHandle() = default;

    /// Returns the left-closed, right-open offset range covered by this segment.
    virtual OffsetRange GetOffsetRange() const = 0;

    /// Returns the number of rows represented by this segment.
    virtual int64_t GetRowCount() const = 0;
};

/// Opaque immutable view of the rows visible from one `RealtimeStore`.
///
/// A view pins all referenced resources until the readers created from it are closed. Later
/// writes, seals, and committed-offset reclamation do not change the contents of an existing view.
class PAIMON_EXPORT RealtimeReadView {
 public:
    virtual ~RealtimeReadView() = default;

    /// Returns the left-closed, right-open offset range visible in this view, or no range when it
    /// is empty.
    virtual std::optional<OffsetRange> GetOffsetRange() const = 0;
};

/// Parameters used by a `RealtimeStore` to create readers for a query.
struct PAIMON_EXPORT RealtimeQueryContext {
    /// Physical source schema the store must materialize. Every returned batch must match this
    /// schema exactly. Paimon may subsequently add framework fields or convert physical fields into
    /// the query's logical output schema, for example for selected-key MAP or VARIANT access. This
    /// schema is borrowed and remains valid only during `CreateQueryReaders`; plugins must import
    /// or copy it synchronously.
    ::ArrowSchema* read_schema;
    /// Optional predicate for pruning candidates. Field indexes refer to the physical write
    /// schema supplied when the store was created. Predicate fields may be absent from
    /// `read_schema`. The Paimon read framework handles exact filtering.
    std::shared_ptr<Predicate> predicate;
    /// Required visible bounds within [disk snapshot committed end, pinned memory end).
    /// Source-local reads may narrow this range. Pin memory before selecting the disk snapshot.
    OffsetRange offset_range;
    /// Maximum number of rows in a returned query batch.
    int32_t read_batch_size = 1024;
    /// Optional real-time offsets to materialize. Null means no additional offset restriction;
    /// an empty bitmap selects no rows. Stores must honor this selection before returning rows.
    /// Offset selection is currently unsupported for primary-key merge.
    std::shared_ptr<const RoaringBitmap64> selection;
    /// Optional real-time offsets to exclude independently of selection. Null or an empty bitmap
    /// excludes no additional rows. Stores must apply these deletions before returning rows.
    /// Offset deletions are currently unsupported for primary-key merge.
    std::shared_ptr<const RoaringBitmap64> offset_deletions;
    /// Whether the store should evaluate scalar indexes. Statistics pruning remains available
    /// when false; precise reads already perform index evaluation in the framework.
    bool enable_index_pruning;
};

/// Customizable plugin interface for storing and querying real-time rows before Paimon data-file
/// generation.
///
/// Calls to `Write` and `SealForCommit` can overlap for the same store. Store implementations must
/// synchronize segment rotation. After rotation, subsequent writes go to the new building segment
/// while the sealed segment may be spilled. After sealing,
/// `CreateCommitReaders` may read the immutable sealed segment while later `Write` calls append to
/// a new building segment. Paimon retains control of file format, rolling, indexes, and
/// commit-message generation. A store may choose its own in-memory representation, indexes, and
/// spill strategy. It may outlive an individual writer because the shared real-time context and
/// active read views retain it.
class PAIMON_EXPORT RealtimeStore {
 public:
    virtual ~RealtimeStore() = default;

    /// Adds a batch to the current building segment.
    ///
    /// The offset envelope may contain gaps.
    virtual Status Write(RealtimeWriteBatch&& batch) = 0;

    /// Seals the current building data and opens a new building segment.
    ///
    /// Returns an immutable segment handle, or `std::nullopt` when there is no data to seal.
    virtual Result<std::optional<std::shared_ptr<RealtimeSegmentHandle>>> SealForCommit() = 0;

    /// Creates readers that expose all rows in a sealed segment for Paimon file writing.
    ///
    /// The returned readers collectively expose every sealed row exactly once. Append-mode readers
    /// preserve write order. Primary-key reader streams are sorted by full primary key then
    /// sequence number. Returned batches match the mode-specific physical write schema.
    /// Returned readers have independent mutable read state and may be operated concurrently with
    /// one another without external synchronization.
    virtual Result<std::vector<std::unique_ptr<BatchReader>>> CreateCommitReaders(
        const std::shared_ptr<RealtimeSegmentHandle>& segment) = 0;

    /// Acquires an immutable view containing the current sealed and building rows.
    ///
    /// This method may be called concurrently with query-reader creation and reclamation. It must
    /// also provide a consistent snapshot when a write or seal is in progress.
    virtual Result<std::shared_ptr<RealtimeReadView>> AcquireReadView() = 0;

    /// Creates readers over rows in `view`. The readers collectively expose every candidate row
    /// exactly once. Primary-key reader streams are sorted by full primary key then sequence
    /// number. Every returned batch contains at most `context.read_batch_size` rows. Paimon retains
    /// `view` for the lifetime of the resulting framework reader.
    /// Returned readers have independent mutable read state and may be operated concurrently with
    /// one another without external synchronization.
    virtual Result<std::vector<std::unique_ptr<BatchReader>>> CreateQueryReaders(
        const std::shared_ptr<RealtimeReadView>& view, const RealtimeQueryContext& context) = 0;

    /// Notifies the store that its partition-bucket committed end offset has advanced.
    ///
    /// Calls are monotonic and may repeat the same offset after a previous call reports an error,
    /// so implementations must apply this notification idempotently.
    ///
    /// An implementation may reclaim covered segments immediately, defer destruction, spill them,
    /// or retain them. Existing read views continue to keep referenced resources alive.
    virtual Status AdvanceCommittedOffset(int64_t committed_end_offset) = 0;

    /// Returns one consistent snapshot of current building and sealed data usage.
    virtual RealtimeStoreDataUsage GetDataUsage() const = 0;

    /// Returns the number of bytes currently retained by building and sealed segments.
    virtual uint64_t GetMemoryUsage() const = 0;
};

/// Optional capability for `RealtimeStore` implementations to separate segment freezing from spill
/// I/O.
class PAIMON_EXPORT TwoPhaseSealableRealtimeStore : public RealtimeStore {
 public:
    ~TwoPhaseSealableRealtimeStore() override = default;

    /// Freezes the building segment without spill I/O.
    virtual Result<std::optional<std::shared_ptr<RealtimeSegmentHandle>>>
    FreezeBuildingSegment() = 0;

    /// Spills a frozen segment when enabled and returns its commit handle.
    virtual Result<std::shared_ptr<RealtimeSegmentHandle>> SpillFrozenSegment(
        const std::shared_ptr<RealtimeSegmentHandle>& segment) = 0;

    /// Advances the committed offset without destroying retired storage. The returned view owns
    /// exactly the segments removed in this operation, including concurrent spill replacements.
    /// The caller releases it after unlocking its write mutex, so cleanup never runs under that
    /// mutex. This operation must not perform I/O.
    virtual Result<std::shared_ptr<RealtimeReadView>> RetireCommittedSegments(
        int64_t committed_end_offset) = 0;
};

/// Factory for application-provided `RealtimeStore` implementations.
class PAIMON_EXPORT RealtimeStoreFactory {
 public:
    virtual ~RealtimeStoreFactory() = default;

    /// Creates a store configured with the supplied schema, statistics, options, and memory pool.
    /// The factory consumes `request`, including ownership of `request.write_schema`.
    virtual Result<std::shared_ptr<RealtimeStore>> Create(RealtimeStoreCreateRequest&& request) = 0;
};

}  // namespace paimon
