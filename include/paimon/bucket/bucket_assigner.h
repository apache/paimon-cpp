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

#include <cstdint>
#include <cstdlib>
#include <map>
#include <memory>
#include <string>

#include "paimon/result.h"
#include "paimon/status.h"
#include "paimon/visibility.h"

struct ArrowArray;
struct ArrowSchema;

namespace paimon {
class MemoryPool;
class WriteContext;

/// Assigns dynamic bucket IDs for records in a `HASH_DYNAMIC` primary-key table (`bucket = -1`
/// where primary keys include all partition fields), mirroring Paimon Java's `BucketAssigner`.
///
/// Execution engines manage assigner parallelism, lifecycle, and shuffles outside
/// `FileStoreWrite`:
///   1. Shuffle input records by partition hash and trimmed primary-key hash using
///      `ComputeKeyHashes()` and `ComputeAssigner()`.
///   2. Call `Assign()` on each task's `BucketAssigner` instance (and `PrepareCommit()` on
///      checkpoint boundaries to evict committed partitions).
///   3. Shuffle records by `(partition, bucket)` and write them to `FileStoreWrite` with an
///      explicit `RecordBatchBuilder::SetBucket(bucket)`.
class PAIMON_EXPORT BucketAssigner {
 public:
    /// Create a `HashBucketAssigner` that lazily restores committed `HASH` index files per
    /// partition for a `HASH_DYNAMIC` primary-key table.
    ///
    /// @param context Write configuration identifying the table, commit user, options, file
    ///                system, and memory pool.
    /// @param num_channels Total number of physical assigner channels/tasks (must be > 0; engines
    ///                     typically derive this from `dynamic-bucket.assigner-parallelism` and
    ///                     `dynamic-bucket.max-buckets`).
    /// @param num_assigners Number of logical assigner slots in `[0, num_assigners)` (must be > 0;
    ///                      engines typically derive this from `min(dynamic-bucket.initial-buckets,
    ///                      num_channels)`). Each physical channel `assign_id` owns bucket IDs
    ///                      satisfying `bucket % num_assigners == assign_id % num_assigners`.
    /// @param assign_id Zero-based physical channel index in `[0, num_channels)`.
    static Result<std::unique_ptr<BucketAssigner>> CreateHashBucketAssigner(
        std::unique_ptr<WriteContext> context, int32_t num_channels, int32_t num_assigners,
        int32_t assign_id);

    /// Create a `SimpleHashBucketAssigner` that allocates buckets fresh without loading committed
    /// `HASH` index files (for example, for batch overwrite or initial bootstrap).
    ///
    /// @param context Write configuration identifying the table, options, file system, and memory
    ///                pool.
    /// @param num_assigners Number of logical assigner slots in `[0, num_assigners)` (must be > 0).
    ///                      Channel `assign_id` owns bucket IDs where
    ///                      `bucket % num_assigners == assign_id % num_assigners`.
    /// @param assign_id Zero-based physical channel index (must be >= 0).
    static Result<std::unique_ptr<BucketAssigner>> CreateSimpleHashBucketAssigner(
        std::unique_ptr<WriteContext> context, int32_t num_assigners, int32_t assign_id);

    virtual ~BucketAssigner() = default;

    /// Assign a bucket ID for a single `(partition, key_hash)` pair.
    /// @param partition Partition values matching the table's partition keys (empty for
    ///                  unpartitioned tables).
    /// @param key_hash Java-compatible `BinaryRow::HashCode()` of the row's trimmed primary key.
    virtual Result<int32_t> Assign(const std::map<std::string, std::string>& partition,
                                   int32_t key_hash) = 0;

    /// Assign bucket IDs for all rows in an Arrow struct batch belonging to `partition`.
    /// @param partition Partition values matching the table's partition keys (empty for
    ///                  unpartitioned tables).
    /// @param records Arrow struct array containing at least the table's trimmed primary-key
    ///                columns. Released on return.
    /// @param schema Arrow schema describing `records`. Released on return.
    /// @param bucket_ids Output array of at least `records->length` elements receiving the
    ///                   assigned bucket ID per row.
    virtual Status Assign(const std::map<std::string, std::string>& partition, ArrowArray* records,
                          ArrowSchema* schema, int32_t* bucket_ids) = 0;

    /// Assign bucket IDs for all rows in an Arrow struct batch that may span multiple partitions.
    /// Partition columns and trimmed primary-key columns are extracted from `records` by column
    /// name according to the table schema.
    /// @param records Arrow struct array containing at least the table's partition and trimmed
    ///                primary-key columns. Released on return.
    /// @param schema Arrow schema describing `records`. Released on return.
    /// @param bucket_ids Output array of at least `records->length` elements receiving the
    ///                   assigned bucket ID per row.
    virtual Status Assign(ArrowArray* records, ArrowSchema* schema, int32_t* bucket_ids) = 0;

    /// Notify the assigner of a checkpoint/commit boundary so idle partitions whose last accessed
    /// commit identifier is durable in storage can be evicted.
    virtual Status PrepareCommit(int64_t commit_identifier) = 0;

    /// Compute Java-compatible `BinaryRow::HashCode()` values for a struct array of projected
    /// key or partition columns (fields ordered as in the key/partition tuple).
    /// @param keys Arrow struct array of key columns (may have 0 fields for unpartitioned tables).
    ///             Released on return.
    /// @param key_schema Arrow schema describing `keys`. Released on return.
    /// @param pool Memory pool for temporary row encoding.
    /// @param hashes Output array of at least `keys->length` elements receiving the hash per row.
    static Status ComputeKeyHashes(ArrowArray* keys, ArrowSchema* key_schema,
                                   const std::shared_ptr<MemoryPool>& pool, int32_t* hashes);

    /// Return whether `bucket` belongs to the logical assigner slot `assign_id % num_assigners`
    /// among `num_assigners` slots.
    /// @pre `num_assigners > 0`.
    static bool IsMyBucket(int32_t bucket, int32_t num_assigners, int32_t assign_id) {
        return bucket % num_assigners == assign_id % num_assigners;
    }

    /// Compute the shuffle hash key for routing a record to an assigner channel, matching Java
    /// `BucketAssigner.computeHashKey()`.
    /// @pre `num_channels > 0` and `num_assigners > 0`.
    static int32_t ComputeHashKey(int32_t partition_hash, int32_t key_hash, int32_t num_channels,
                                  int32_t num_assigners) {
        return static_cast<int32_t>(
            ComputeHashKeyWide(partition_hash, key_hash, num_channels, num_assigners));
    }

    /// Compute the target assigner channel in `[0, num_channels)`, matching Java
    /// `BucketAssigner.computeAssigner()`.
    /// @pre `num_channels > 0` and `num_assigners > 0`.
    static int32_t ComputeAssigner(int32_t partition_hash, int32_t key_hash, int32_t num_channels,
                                   int32_t num_assigners) {
        return static_cast<int32_t>(
            ComputeHashKeyWide(partition_hash, key_hash, num_channels, num_assigners) %
            num_channels);
    }

 private:
    static int64_t ComputeHashKeyWide(int32_t partition_hash, int32_t key_hash,
                                      int32_t num_channels, int32_t num_assigners) {
        int64_t start = std::abs(static_cast<int64_t>(partition_hash) % num_channels);
        int64_t id = std::abs(static_cast<int64_t>(key_hash) % num_assigners);
        return start + id;
    }
};

}  // namespace paimon
