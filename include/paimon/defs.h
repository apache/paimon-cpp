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
#include <limits>

#include "paimon/visibility.h"

namespace paimon {

/// Enumeration of supported data types in Paimon tables.
enum class FieldType {
    BOOLEAN = 1,
    TINYINT = 2,
    SMALLINT = 3,
    INT = 4,
    BIGINT = 5,
    FLOAT = 6,
    DOUBLE = 7,
    STRING = 8,
    BINARY = 9,
    /// timestamp type only supports precision values of 0, 3, 6, 9:
    /// - 0: second precision
    /// - 3: millisecond precision
    /// - 6: microsecond precision
    /// - 9: nanosecond precision
    TIMESTAMP = 10,
    DECIMAL = 11,
    DATE = 12,
    ARRAY = 13,
    MAP = 14,
    STRUCT = 15,
    BLOB = 16,
    VARIANT = 17,
    /// Fixed-length dense vector represented by Arrow FixedSizeList.
    VECTOR = 18,
    /// TIME(p) without time zone, stored as milliseconds of the day in an int32 (Arrow
    /// `time32[ms]`) whatever p is, matching Paimon Java.
    TIME = 19,
    /// Planar OGC WKB in Arrow Binary with geoarrow.wkb field metadata.
    GEOMETRY = 20,
    /// Geodetic OGC WKB, including CRS and edge interpolation metadata.
    GEOGRAPHY = 21,
    UNKNOWN = 128,
};

/// Configuration options and constants for Paimon table operations.
///
/// The Options struct contains static string constants that define configuration keys
/// used throughout the Paimon system.
struct PAIMON_EXPORT Options {
    /// @name merge-on-read configurations
    /// The 5 constants are the prefixes or suffixes for merge on read configuration.
    /// The complete configuration keys can be:
    /// - fields.$field_name.aggregate-function
    /// - fields.$field_name.ignore-retract
    /// - fields.$field_names.sequence-group ($field_names support one or more field_name, split
    /// with FIELDS_SEPARATOR)
    ///
    /// examples:
    /// - fields.f1.aggregate-function
    /// - fields.f2.sequence-group
    /// - fields.f3,f4.sequence-group
    ///
    /// @{

    /// FIELDS_SEPARATOR is ","
    static const char FIELDS_SEPARATOR[];
    /// FIELDS_PREFIX is "fields"
    static const char FIELDS_PREFIX[];
    /// AGG_FUNCTION is "aggregate-function"
    static const char AGG_FUNCTION[];
    /// DEFAULT_AGG_FUNCTION is "default-aggregate-function"
    static const char DEFAULT_AGG_FUNCTION[];
    /// IGNORE_RETRACT is "ignore-retract"
    static const char IGNORE_RETRACT[];
    /// NESTED_KEY is "nested-key"
    static const char NESTED_KEY[];
    /// NESTED_KEY_NULL_STRATEGY is "nested-key-null-strategy"
    static const char NESTED_KEY_NULL_STRATEGY[];
    /// NESTED_SEQUENCE_FIELD is "nested-sequence-field"
    static const char NESTED_SEQUENCE_FIELD[];
    /// COUNT_LIMIT is "count-limit"
    static const char COUNT_LIMIT[];
    /// "distinct" - Distinct option for aggregate functions like listagg. Default value is false.
    /// Example: fields.f.distinct=true to deduplicate values during aggregation.
    static const char DISTINCT[];
    /// "list-agg-delimiter" - Delimiter for listagg aggregate function. Default value is ",".
    /// Example: fields.f.list-agg-delimiter="-" to concatenate values with "-".
    static const char LIST_AGG_DELIMITER[];
    /// SEQUENCE_GROUP is "sequence-group"
    static const char SEQUENCE_GROUP[];
    /// @}

    /// "bucket" - Bucket mode or bucket count for file store. Append tables support -1
    /// (unaware-bucket mode), primary-key tables support -1 (dynamic-bucket mode: HASH_DYNAMIC
    /// when primary keys contain all partition fields, KEY_DYNAMIC otherwise) and -2
    /// (postpone-bucket mode), and both table types support values greater than 0 (fixed-bucket
    /// mode).
    static const char BUCKET[];

    /// "bucket-key" - Specify the paimon distribution policy. Data is assigned to each bucket
    /// according to the hash value of bucket-key. If you specify multiple fields, delimiter is ','.
    /// If not specified, the primary key will be used, if there is no primary key, the full row
    /// will be used.
    static const char BUCKET_KEY[];

    // TODO(yonghao.fyh): This option has not been used yet
    /// "page-size" - Memory page size, default value 64 kb.
    static const char PAGE_SIZE[];

    /// "type" - Type of the table. Default value is "table" (a managed paimon table);
    /// "format-table" declares a directory of plain data files laid out like a Hive table.
    static const char TYPE[];

    /// "file.format" - Specify the message format of data files.
    /// Default value is parquet.
    static const char FILE_FORMAT[];

    /// "format-table.file.compression" - File compression of a format table. It is consulted
    /// after "file.compression" and before the bare "compression" key an engine's own writer
    /// reads; when none of the three is set, the format decides.
    static const char FORMAT_TABLE_FILE_COMPRESSION[];

    /// "format-table.partition-path-only-value" - Whether a format table names a partition
    /// directory by its value alone ("2025/01/") instead of "key=value"
    /// ("year=2025/month=01/"). Default false.
    static const char FORMAT_TABLE_PARTITION_PATH_ONLY_VALUE[];

    /// "metastore.partitioned-table" - Whether a table's partitions are registered with the
    /// catalog, which then decides their visibility. Default false; paimon-cpp reads partitions
    /// from the directory layout and rejects a table that sets it.
    static const char METASTORE_PARTITIONED_TABLE[];

    /// "file.suffix.include.compression" - Whether a data file's name carries the compression it
    /// was written with, for a format that records it inside the file. Default false.
    static const char FILE_SUFFIX_INCLUDE_COMPRESSION[];

    /// "file-system" - Specify the file system.
    /// Default value is local.
    static const char FILE_SYSTEM[];

    /// "target-file-size" - Target size of a file. primary key table: the default value is 128 MB.
    /// append table: the default value is 256 MB.
    static const char TARGET_FILE_SIZE[];

    /// "target-file-row-num" - Target number of rows per newly written data file. Disabled by
    /// default. A file rolls when this or target-file-size is reached, whichever comes first.
    /// This limit is enforced at write-batch granularity, so a file may exceed the target by up
    /// to one batch.
    static const char TARGET_FILE_ROW_NUM[];

    /// "blob.target-file-size" - Target size of a blob file. Default is TARGET_FILE_SIZE.
    static const char BLOB_TARGET_FILE_SIZE[];

    /// "vector.file.format" - Optional dedicated VECTOR storage format (parquet, lance or vortex)
    /// for a single top-level VECTOR column in row-tracking append-only tables.
    static const char VECTOR_FILE_FORMAT[];

    /// "vector.target-file-size" - Target size of the vector file. Defaults to TARGET_FILE_SIZE.
    /// VECTOR files roll independently; rolling a main file also closes the current VECTOR file.
    static const char VECTOR_TARGET_FILE_SIZE[];

    /// "blob.split-by-file-size" - Whether to consider blob file size as a factor when performing
    /// scan splitting. When unset, defaults to the negation of BLOB_AS_DESCRIPTOR.
    static const char BLOB_SPLIT_BY_FILE_SIZE[];

    /// "partition.default-name" - The default partition name in case the dynamic partition column
    /// value is null/empty string. Default is "__DEFAULT_PARTITION__".
    static const char PARTITION_DEFAULT_NAME[];

    /// "file.compression" - The default file compression is zstd. For faster read and write, it is
    /// recommended to use zstd.
    static const char FILE_COMPRESSION[];

    /// "file.compression.zstd-level"
    /// Default file compression zstd level. For higher compression rates, it can be configured to
    /// 9, but the read and write speed will significantly decrease. Default value is 1.
    static const char FILE_COMPRESSION_ZSTD_LEVEL[];

    /// "file.block-size" - File block size of format, default value of orc stripe is 64 MB,
    /// parquet row group is 128 MB, and Mosaic row group is 256 MB.
    static const char FILE_BLOCK_SIZE[];

    /// "manifest.target-file-size" - Suggested file size of a manifest file.
    /// Default value is 8MB.
    static const char MANIFEST_TARGET_FILE_SIZE[];

    /// "manifest.compression" - File compression for manifest, default value is zstd.
    static const char MANIFEST_COMPRESSION[];

    /// "manifest.merge-min-count" - To avoid frequent manifest merges, this parameter specifies the
    /// minimum number of ManifestFileMeta to merge, default value is 30.
    static const char MANIFEST_MERGE_MIN_COUNT[];

    /// "manifest.full-compaction-threshold-size" - The size threshold for triggering full
    /// compaction of manifest, default value is 16MB.
    static const char MANIFEST_FULL_COMPACTION_FILE_SIZE[];

    /// "manifest.delete-file-drop-stats" - Whether final DELETE manifest entries should omit
    /// value statistics. Default is false only for compatibility with old readers.
    static const char MANIFEST_DELETE_FILE_DROP_STATS[];

    /// "source.split.target-size" - Target size of a source split when scanning a bucket. Default
    /// value is 128MB.
    static const char SOURCE_SPLIT_TARGET_SIZE[];

    /// "source.split.open-file-cost" - Open file cost of a source file. It is used to avoid reading
    /// too many files with a source split, which can be very slow. Default value is 4MB.
    static const char SOURCE_SPLIT_OPEN_FILE_COST[];

    /// "scan.snapshot-id" - Optional snapshot id used in case of "from-snapshot" or
    /// "from-snapshot-full" scan mode
    static const char SCAN_SNAPSHOT_ID[];

    /// "scan.mode" - Specify the scanning behavior of the source. Values can be: "default",
    /// "latest-full", "latest", "from-snapshot", "from-snapshot-full". Default value is "default".
    static const char SCAN_MODE[];

    /// "scan.manifest-entry-cache.max-snapshots" - Maximum number of snapshot live manifest entry
    /// results retained per table, branch, and bucket. Setting it to 0 disables manifest entry
    /// cache. Default value is 0.
    static const char SCAN_MANIFEST_ENTRY_CACHE_MAX_SNAPSHOTS[];

    /// "scan.manifest-entry.lazy-decode.enabled" - Whether to deserialize only manifest entries
    /// selected by bucket, partition, and row-range pruning before constructing file metadata.
    /// Applies to supported manifest read paths with or without caching. Default value is true.
    static const char SCAN_MANIFEST_ENTRY_LAZY_DECODE_ENABLED[];

    /// "prefetch.io-metrics.enabled" - Whether to collect per-I/O metrics for prefetch reads.
    /// Default value is false.
    static const char PREFETCH_IO_METRICS_ENABLED[];

    /// "read.batch-size" - Read batch size for any file format if it supports.
    /// The default value is 1024.
    static const char READ_BATCH_SIZE[];

    /// "read.preparation-window" - C++-specific limit on file readers per append/raw split,
    /// including readers under construction. Accepts positive 32-bit integers and defaults to 4.
    /// Build parallelism, batch prefetch and warmup are configured independently.
    static const char READ_PREPARATION_WINDOW[];

    /// "write.batch-size" - Write batch size for any file format if it supports.
    /// The default value is 1024.
    static const char WRITE_BATCH_SIZE[];

    /// "write-buffer-size" - Amount of data to build up in memory before converting to a sorted
    /// on-disk file. For an append-only table with write buffers, the estimated memory shared by
    /// the write buffers of one write before the largest one spills or flushes data files. The
    /// default value is 256 mb
    static const char WRITE_BUFFER_SIZE[];

    /// "write-buffer-spillable" - Whether the write buffer can be spillable. Default value is true.
    static const char WRITE_BUFFER_SPILLABLE[];

    /// "write-buffer-spill.max-disk-size" - The max disk to use for write buffer spill. This only
    /// works when the write buffer spill is enabled. Default value is unlimited.
    static const char WRITE_BUFFER_SPILL_MAX_DISK_SIZE[];

    /// "write-buffer-for-append" - This option only works for append-only tables. Whether the write
    /// uses a write buffer to avoid out-of-memory errors. Default value is false.
    static const char WRITE_BUFFER_FOR_APPEND[];

    /// "write-max-writers-to-spill" - When writing to an append-only table, if the number of
    /// active writers is greater than this option, all writers switch to spillable write buffers
    /// to avoid out-of-memory errors, even with `write-buffer-spillable` = false. This requires a
    /// temporary directory for spill files. Default value is 10.
    static const char WRITE_MAX_WRITERS_TO_SPILL[];

    /// "local-sort.max-num-file-handles" - The maximal fan-in for external merge sort. It limits
    /// the number of file handles. If it is too small, may cause intermediate merging. But if it is
    /// too large, it will cause too many files opened at the same time, consume memory and lead to
    /// random reading. Default value is 128.
    static const char LOCAL_SORT_MAX_NUM_FILE_HANDLES[];

    /// "spill-compression" - Compression for spill. Default value is zstd.
    static const char SPILL_COMPRESSION[];

    /// "spill-compression.zstd-level" - Default spill compression zstd level. For higher
    /// compression rates, it can be configured to 9, but the read and write speed will
    /// significantly decrease. Default value is 1.
    static const char SPILL_COMPRESSION_ZSTD_LEVEL[];

    /// "snapshot.num-retained.min" - The minimum number of completed snapshots to retain. Should be
    /// greater than or equal to 1. Default value is 10
    static const char SNAPSHOT_NUM_RETAINED_MIN[];

    /// "snapshot.num-retained.max" - The maximum number of completed snapshots to retain. Should be
    /// greater than or equal to the minimum number. Default value is int32 max value.
    static const char SNAPSHOT_NUM_RETAINED_MAX[];

    /// "snapshot.time-retained" - The maximum time of completed snapshots to retain. Default value
    /// is 1 hour.
    static const char SNAPSHOT_TIME_RETAINED[];

    /// "snapshot.expire.limit" - The maximum number of snapshots allowed to expire at a time.
    /// Default value is 50.
    static const char SNAPSHOT_EXPIRE_LIMIT[];

    /// "snapshot.clean-empty-directories" - Whether to try to clean empty directories when expiring
    /// snapshots, if enabled, please note: hdfs: may print exceptions in NameNode. oss/s3: may
    /// cause performance issue. Default value is false.
    static const char SNAPSHOT_CLEAN_EMPTY_DIRECTORIES[];

    /// "commit.force-compact" - Whether to force a compaction before commit. Default value is
    /// "false".
    static const char COMMIT_FORCE_COMPACT[];

    /// "commit.timeout" - Timeout duration of retry when commit failed. No default value.
    static const char COMMIT_TIMEOUT[];

    /// "commit.max-retries" - Maximum number of retries when commit failed. Default value is 10.
    static const char COMMIT_MAX_RETRIES[];

    /// "commit.min-retry-wait" - Min retry wait time when commit failed. Default value is 10ms.
    static const char COMMIT_MIN_RETRY_WAIT[];

    /// "commit.max-retry-wait" - Max retry wait time when commit failed. Default value is 10s.
    static const char COMMIT_MAX_RETRY_WAIT[];

    /// "commit.discard-duplicate-files" - Whether to discard duplicate files in commit.
    /// Default value is "false".
    static const char COMMIT_DISCARD_DUPLICATE_FILES[];

    /// "rest.commit.lock-enabled" - Enable the REST catalog's server-side table commit lease
    /// capability. Writers acquire a lease only when "rest.commit.acquire-lock" is enabled.
    /// Default value is "false".
    static const char REST_COMMIT_LOCK_ENABLED[];

    /// "rest.commit.acquire-lock" - Whether this writer acquires a REST commit lease for each
    /// publication attempt. Can be set dynamically for a writer and requires
    /// "rest.commit.lock-enabled" on the table. Default value is "false".
    static const char REST_COMMIT_ACQUIRE_LOCK[];

    /// "query-auth.enabled" - Whether the catalog enforces row filters and column masks on reads
    /// of the table. A scan of such a table asks the catalog built into its context for the rules
    /// and attaches them to its splits, and a read applies them; a read path that would not apply
    /// them is refused. The options of a read cannot disable it. Default value is "false".
    static const char QUERY_AUTH_ENABLED[];

    /// "compaction.max-size-amplification-percent" - The size amplification is defined as the
    /// amount (in percentage) of additional storage needed to store a single byte of data in the
    /// merge tree for changelog mode table. Default value is 200.
    static const char COMPACTION_MAX_SIZE_AMPLIFICATION_PERCENT[];

    /// "compaction.size-ratio" - Percentage flexibility while comparing sorted run size for
    /// changelog mode table. If the candidate sorted run(s) size is 1% smaller than the next
    /// sorted run's size, then include next sorted run into this candidate set. Default value is 1.
    static const char COMPACTION_SIZE_RATIO[];

    /// "num-sorted-run.compaction-trigger" - The sorted run number to trigger compaction. Includes
    /// level0 files (one file one sorted run) and high-level runs (one level one sorted run).
    /// Default value is 5.
    static const char NUM_SORTED_RUNS_COMPACTION_TRIGGER[];

    /// "num-sorted-run.stop-trigger" - The number of sorted runs that trigger the stopping of
    /// writes, the default value is 'num-sorted-run.compaction-trigger' + 3.
    static const char NUM_SORTED_RUNS_STOP_TRIGGER[];

    /// "num-levels" - Total level number, for example, there are 3 levels, including 0,1,2 levels.
    /// No default value.
    static const char NUM_LEVELS[];

    /// "lookup-wait" - When need to lookup, commit will wait for compaction by lookup. Default
    /// value is "true".
    static const char LOOKUP_WAIT[];

    /// "lookup-compact" - Lookup compact mode used for lookup compaction. Default value is
    /// LookupCompactMode::RADICAL.
    static const char LOOKUP_COMPACT[];

    /// "compaction.force-up-level-0" - If set to true, compaction strategy will always include all
    /// level 0 files in candidates. Default value is false.
    static const char COMPACTION_FORCE_UP_LEVEL_0[];

    /// "overwrite-upgrade" - Whether to try upgrading the data files after overwriting a
    /// primary key table. Default value is true.
    static const char OVERWRITE_UPGRADE[];

    /// "dynamic-partition-overwrite" - Whether only overwrite dynamic partition when
    /// overwriting a partitioned table with dynamic partition columns. Works only when
    /// the table has partition keys. Default value is true.
    static const char DYNAMIC_PARTITION_OVERWRITE[];

    /// "dynamic-bucket.target-row-num" - If the bucket is -1 for a primary-key table (dynamic
    /// bucket mode), this option controls the target number of distinct primary-key HASH index
    /// entries per bucket (keys that collide on the same 32-bit hash share one entry, and deleted
    /// keys retain theirs, so the live row count in a bucket may differ). Default value is
    /// 2000000.
    static const char DYNAMIC_BUCKET_TARGET_ROW_NUM[];

    /// "dynamic-bucket.initial-buckets" - Initial buckets for a partition in assigner operator
    /// for dynamic bucket mode. No default value. Used by execution engines to configure the
    /// logical assigner count passed to `BucketAssigner`.
    static const char DYNAMIC_BUCKET_INITIAL_BUCKETS[];

    /// "dynamic-bucket.max-buckets" - Max buckets for a partition in dynamic bucket mode. It should
    /// either be -1 (no custom limit, still bounded by the 32768 buckets-per-partition hard limit)
    /// or between 1 and 32768. Default value is -1.
    static const char DYNAMIC_BUCKET_MAX_BUCKETS[];

    /// "dynamic-bucket.assigner-parallelism" - Parallelism of assigner operator for dynamic bucket
    /// mode. No default value. Used by execution engines to configure the number of assigner
    /// channels passed to `BucketAssigner::CreateHashBucketAssigner()`.
    static const char DYNAMIC_BUCKET_ASSIGNER_PARALLELISM[];

    /// "lookup-compact.max-interval" - The max interval for a gentle mode lookup compaction to be
    /// triggered. For every interval, a forced lookup compaction will be performed to flush L0
    /// files to higher level. This option is only valid when lookup-compact mode is gentle. No
    /// default value.
    static const char LOOKUP_COMPACT_MAX_INTERVAL[];

    /// "sequence.field" - The field that generates the sequence number for primary key table, the
    /// sequence number determines which data is the most recent. Value use "," as delimiter.
    static const char SEQUENCE_FIELD[];

    /// "sequence.field.sort-order" - Specify the order of sequence.field. Values can be:
    /// "ascending", "descending". Default value is "ascending".
    static const char SEQUENCE_FIELD_SORT_ORDER[];

    /// "merge-engine" - Specify the merge engine for table with primary key. Values can be:
    /// "deduplicate", "partial-update", "aggregation", "first-row". Default value is "deduplicate".
    static const char MERGE_ENGINE[];

    /// "sort-engine" - Specify the sort engine for table with primary key. Values can be:
    /// "min-heap", "loser-tree". Default value is "loser-tree".
    static const char SORT_ENGINE[];

    /// "ignore-delete" - Whether to ignore delete records. Default value is "false".
    static const char IGNORE_DELETE[];

    /// "first-row.ignore-delete" deprecated as a fallback for `IGNORE_DELETE`.
    static const char FALLBACK_FIRST_ROW_IGNORE_DELETE[];

    /// "deduplicate.ignore-delete" deprecated as a fallback for `IGNORE_DELETE`.
    static const char FALLBACK_DEDUPLICATE_IGNORE_DELETE[];

    /// "partial-update.ignore-delete" deprecated as a fallback for `IGNORE_DELETE`.
    static const char FALLBACK_PARTIAL_UPDATE_IGNORE_DELETE[];

    /// "fields.default-aggregate-function" - Default aggregate function of all fields for
    /// partial-update and aggregate merge function.
    static const char FIELDS_DEFAULT_AGG_FUNC[];

    /// "deletion-vectors.enabled" - Whether to enable deletion vectors mode. In this mode, index
    /// files containing deletion vectors are generated when data is written, which marks the data
    /// for deletion. During read operations, by applying these index files, merging can be avoided.
    /// Default value is false.
    /// @note On a data-evolution table (`DATA_EVOLUTION_ENABLED`), Paimon C++ reads deletion
    /// vectors but does not write them: the deletes have to be issued by another engine, and such
    /// a table is never compacted.
    static const char DELETION_VECTORS_ENABLED[];

    /// "deletion-vectors.merge-on-read" - When deletion vectors are enabled, uncompacted files
    /// are not visible by default. Set this to true to enable merge-on-read, which makes
    /// uncompacted data visible at the cost of read performance. This option only affects batch
    /// scan visibility of DV level-0 files. It does not change streaming scan or changelog
    /// behavior. Default value is false.
    static const char DELETION_VECTORS_MERGE_ON_READ[];

    /// "pk-clustering-override" - Enables clustering by non-primary key fields. When set to true,
    /// the physical sort order of data files is determined by the configured 'clustering.columns'
    /// instead of the primary key, optimizing query performance for non-PK columns.
    /// Default value is false. Paimon C++ currently only supports false.
    static const char PK_CLUSTERING_OVERRIDE[];

    /// "deletion-vector.index-file.target-size" - The target size of deletion vector index file.
    /// Default value is 2MB.
    static const char DELETION_VECTOR_INDEX_FILE_TARGET_SIZE[];

    /// "deletion-vectors.bitmap64" - Enable 64 bit bitmap implementation. Note that only 64 bit
    /// bitmap implementation is compatible with Iceberg. Default value is "false".
    static const char DELETION_VECTOR_BITMAP64[];

    /// "changelog-producer" - Whether to double write to a changelog file. This changelog file
    /// keeps the details of data changes, it can be read directly during stream reads. This can be
    /// applied to tables with primary keys. Values can be "none", "input", "lookup",
    /// "full-compaction". Default value is "none".
    static const char CHANGELOG_PRODUCER[];

    /// "changelog-producer.row-deduplicate" - Whether to generate update-before and update-after
    /// changelog records when the row has not changed. This option is only valid for "lookup" or
    /// "full-compaction" changelog producers. Default value is "false".
    static const char CHANGELOG_PRODUCER_ROW_DEDUPLICATE[];

    /// "changelog-producer.row-deduplicate-ignore-fields" - Comma-separated fields to ignore when
    /// comparing rows for changelog deduplication. This option is only valid when
    /// "changelog-producer.row-deduplicate" is "true".
    static const char CHANGELOG_PRODUCER_ROW_DEDUPLICATE_IGNORE_FIELDS[];

    /// "changelog-producer.input.parallel-write" - Whether data and changelog files are
    /// written in parallel for input mode changelog producer. Default value is "true".This
    /// configuration is specific to cpp paimon.
    static const char CHANGELOG_PRODUCER_INPUT_PARALLEL_WRITE[];

    /// "changelog-file.prefix" - Specify the file name prefix of changelog files. Default value is
    /// "changelog-".
    static const char CHANGELOG_FILE_PREFIX[];

    /// "changelog-file.format" - Specify the file format of changelog files. No default value.
    static const char CHANGELOG_FILE_FORMAT[];

    /// "changelog-file.compression" - Specify the compression of changelog files. No default
    /// value.
    static const char CHANGELOG_FILE_COMPRESSION[];

    /// "force-lookup" - Whether to force the use of lookup for compaction. Default value is
    /// "false".
    static const char FORCE_LOOKUP[];

    /// "partial-update.remove-record-on-delete" - Whether to remove the whole row in partial-update
    /// engine when records are received. Default value is "false".
    static const char PARTIAL_UPDATE_REMOVE_RECORD_ON_DELETE[];

    /// "partial-update.remove-record-on-sequence-group" - When records of the given sequence groups
    /// are received, remove the whole row.
    static const char PARTIAL_UPDATE_REMOVE_RECORD_ON_SEQUENCE_GROUP[];

    /// "scan.fallback-branch" - When a batch job queries from a table, if a partition does not
    /// exist in the current branch, the reader will try to get this partition from this fallback
    /// branch.
    static const char SCAN_FALLBACK_BRANCH[];

    /// "branch" - Specify branch name. Default value is "main".
    static const char BRANCH[];

    /// "file-index.read.enabled" - Whether enabled read file index. Default value is "true".
    static const char FILE_INDEX_READ_ENABLED[];

    /// "file-index.write.enabled" - Build configured file indexes during data writes. Default true.
    static const char FILE_INDEX_WRITE_ENABLED[];

    /// "file-index.in-manifest-threshold" - The threshold to store file index bytes in the
    /// manifest. Default value is 500B.
    static const char FILE_INDEX_IN_MANIFEST_THRESHOLD[];

    /// "file-index.format.version" - File index container write version, 1 or 2. Defaults to 1.
    static const char FILE_INDEX_FORMAT_VERSION[];

    /// "file-index.payload-alignment" - C++ writer only. Aligns each file index payload's start
    /// offset to a multiple of this positive number of bytes (e.g. 4096). No default value.
    /// When unset, payloads are packed. Java readers can read the aligned V1 and V2 containers.
    static const char FILE_INDEX_PAYLOAD_ALIGNMENT[];

    /// "precise-file-index.limit-per-file" - C++ precise reads only. Optional maximum number of
    /// exact matches returned per data file. Incompatible with VectorSearch and FullTextSearch.
    /// Unset means no additional limit.
    static const char PRECISE_FILE_INDEX_LIMIT_PER_FILE[];

    /// "precise-file-index.window-size" - C++ precise reads only. Positive number of physical
    /// rows per file-index query window. Requires "precise-file-index.limit-per-file" and defaults
    /// to its value.
    static const char PRECISE_FILE_INDEX_WINDOW_SIZE[];

    /// "data-file.external-paths" - The external paths where the data of this table will be
    /// written, multiple elements separated by commas.
    static const char DATA_FILE_EXTERNAL_PATHS[];
    /// "data-file.external-paths.strategy" - The strategy of selecting an external path when
    /// writing data. Values: "none", "specific-fs", "round-robin", "weight-robin". Default is
    /// "none".
    static const char DATA_FILE_EXTERNAL_PATHS_STRATEGY[];
    /// "data-file.external-paths.weights" - The weights for external paths when
    /// data-file.external-paths.strategy is set to weight-robin.
    /// Format: 'weight1,weight2,...' with weights corresponding to paths in
    /// data-file.external-paths by order.
    /// Example: '10,5,15' means first path has weight 10, second 5, third 15.
    /// Weights must be positive integers.
    static const char DATA_FILE_EXTERNAL_PATHS_WEIGHTS[];
    /// "data-file.prefix" - Specify the file name prefix of data files. Default value is "data-".
    static const char DATA_FILE_PREFIX[];
    /// "index-file-in-data-file-dir" - Whether index file in data file directory. Default value is
    /// "false".
    static const char INDEX_FILE_IN_DATA_FILE_DIR[];
    /// "row-tracking.enabled" - Whether enable unique row id for append table. Default value is
    /// "false".
    static const char ROW_TRACKING_ENABLED[];
    /// "row-tracking.partition-group-on-commit" - When row-tracking is enabled, whether to group
    /// new file metas by partition before commit, so that assigned row IDs are contiguous within
    /// each partition. This is useful if you want to build global indices on this table. Default
    /// value is "true".
    static const char ROW_TRACKING_PARTITION_GROUP_ON_COMMIT[];
    /// "data-evolution.enabled" - Whether enable data evolution for row tracking table. Default
    /// value is "false".
    static const char DATA_EVOLUTION_ENABLED[];
    /// "data-evolution.nested-field.enabled" - Enable sub-field updates for nested columns.
    /// Paimon C++ only supports the default value "false".
    static const char DATA_EVOLUTION_NESTED_FIELD_ENABLED[];
    /// "data-evolution.write-cols-optimization.enabled" - Omit write columns from file metadata
    /// when a data file contains all non-dedicated columns. C++ only supports the default "false".
    static const char DATA_EVOLUTION_WRITE_COLS_OPTIMIZATION_ENABLED[];
    /// "data-evolution.merged-read.stats-pushdown.enabled" - Use file statistics to select
    /// candidate rows shared by the files of a merged data-evolution group. Default is "true".
    static const char DATA_EVOLUTION_MERGED_READ_STATS_PUSHDOWN_ENABLED[];
    /// "partition.legacy-name" - The legacy partition name is using `ToString` for all types. If
    /// false, using casting to string for all types. Default value is "true".
    static const char PARTITION_GENERATE_LEGACY_NAME[];
    /// "map.storage-layout" - Suffix for per-column MAP storage layout configuration.
    /// Used as `fields.<column>.map.storage-layout`. Values: "default" (standard KV arrays)
    /// or "shared-shredding" (columnar shredding with column reuse). Default is "default".
    /// If set "shared-shredding", the column must be of type MAP<STRING, T>. Each column must be
    /// configured individually. For example, to enable shared-shredding layout for two columns
    /// "metrics" and "tags":
    ///   fields.metrics.map.storage-layout = shared-shredding
    ///   fields.tags.map.storage-layout = shared-shredding
    static const char MAP_STORAGE_LAYOUT[];
    /// "map.shared-shredding.max-columns" - Suffix for per-column upper bound K_max configuration.
    /// Used as `fields.<column>.map.shared-shredding.max-columns`. Only effective when
    /// map.storage-layout = shared-shredding. Rows with more fields than K_max spill to
    /// __overflow. Default value is 256. Each column can have its own max-columns setting.
    static const char MAP_SHARED_SHREDDING_MAX_COLUMNS[];
    /// "map.shared-shredding.column-placement-policy" - Suffix for per-column shared-shredding
    /// physical column placement policy.
    /// Used as `fields.<column>.map.shared-shredding.column-placement-policy`.
    /// Values: "plain", "sequential" and "lru". Default value is "lru".
    /// Only effective when map.storage-layout = shared-shredding.
    static const char MAP_SHARED_SHREDDING_COLUMN_PLACEMENT_POLICY[];

    /// "variant.shreddingSchema" - The Variant shredding schema for writing: a ROW type JSON
    /// whose fields map variant column names to their shredding types. All ROW fields, including
    /// nested fields, must all specify 'id' or all omit it. Omitted IDs are assigned in preorder
    /// starting at 0. No default value.
    static const char VARIANT_SHREDDING_SCHEMA[];
    /// "parquet.variant.shreddingSchema" - Fallback key of "variant.shreddingSchema".
    static const char PARQUET_VARIANT_SHREDDING_SCHEMA[];
    /// "variant.inferShreddingSchema" - Whether to automatically infer the shredding schema when
    /// writing Variant columns. Default value is "false".
    static const char VARIANT_INFER_SHREDDING_SCHEMA[];
    /// "variant.shredding.inferenceMode" - "per-file" or "adaptive". Default is "per-file".
    static const char VARIANT_SHREDDING_INFERENCE_MODE[];
    /// "variant.shredding.maxSchemaWidth" - Maximum number of shredded fields allowed in an
    /// inferred schema. Default value is 300.
    static const char VARIANT_SHREDDING_MAX_SCHEMA_WIDTH[];
    /// "variant.shredding.maxSchemaDepth" - Maximum traversal depth in Variant values during
    /// schema inference. Default value is 50.
    static const char VARIANT_SHREDDING_MAX_SCHEMA_DEPTH[];
    /// "variant.shredding.minFieldCardinalityRatio" - Minimum fraction of rows that must contain
    /// a field for it to be shredded. Fields below this threshold stay in the un-shredded
    /// Variant binary. Default value is 0.1.
    static const char VARIANT_SHREDDING_MIN_FIELD_CARDINALITY_RATIO[];
    /// "variant.shredding.maxInferBufferRow" - Maximum number of rows to buffer for schema
    /// inference. Default value is 4096.
    static const char VARIANT_SHREDDING_MAX_INFER_BUFFER_ROW[];
    /// "variant.shredding.adaptive.maxInferBufferRow" - Maximum prefix rows sampled after the
    /// first file in an adaptive session. Default value is 256.
    static const char VARIANT_SHREDDING_ADAPTIVE_MAX_INFER_BUFFER_ROW[];
    /// "variant.shredding.adaptive.retentionRatio" - Minimum combined ratio for retaining a
    /// previously selected path. Default value is 0.05.
    static const char VARIANT_SHREDDING_ADAPTIVE_RETENTION_RATIO[];

    /// "blob-as-descriptor" - Read blob field using blob descriptor rather than blob
    /// bytes. Default value is "false".
    static const char BLOB_AS_DESCRIPTOR[];
    /// "blob-field" - Specifies column names that should be stored as blob type. This is used
    /// when you want to treat a BYTES column as a BLOB. Fields listed in blob-descriptor-field or
    /// blob-view-field are also treated as BLOB fields. Comma-separated field names. Multiple blob
    /// fields are supported. No default value.
    static const char BLOB_FIELD[];
    /// "blob-descriptor-field" - Comma-separated field names to treat as BLOB fields and store as
    /// serialized BlobDescriptor bytes inline in data files. No default value.
    static const char BLOB_DESCRIPTOR_FIELD[];
    /// "blob.stored-descriptor-fields" deprecated as a fallback for `BLOB_DESCRIPTOR_FIELD`.
    static const char FALLBACK_BLOB_DESCRIPTOR_FIELD[];
    /// "blob-view-field" - Comma-separated field names to treat as BLOB fields and store as
    /// serialized BlobViewStruct bytes inline in data files and resolve from upstream tables at
    /// read time. No default value.
    static const char BLOB_VIEW_FIELD[];
    /// Scalar BLOB columns that store video frame descriptors.
    static const char VIDEO_FRAME_FIELD[];
    /// "blob-view.resolve.enabled" - Whether to resolve blob-view-field values from upstream
    /// tables at read time. Set to false to preserve serialized BlobViewStruct bytes when
    /// forwarding blob view values to another blob-view table. Default value is "true".
    static const char BLOB_VIEW_RESOLVE_ENABLED[];
    /// "blob-write-null-on-missing-file" - Whether to write NULL for a descriptor BLOB value,
    /// including an ARRAY<BLOB> element or a MAP<..., BLOB> value, when the referenced file does
    /// not exist at write time.
    /// When false, a missing file is treated like any other fetch failure, following
    /// "blob-write-null-on-fetch-failure". Default value is "false".
    static const char BLOB_WRITE_NULL_ON_MISSING_FILE[];
    /// "blob-write-null-on-fetch-failure" - Whether to write NULL for a descriptor BLOB value,
    /// including an ARRAY<BLOB> element or a MAP<..., BLOB> value, when the referenced data cannot
    /// be reached at write time, i.e. the descriptor cannot be deserialized or the data cannot be
    /// opened (e.g. the offset of a descriptor with dynamic length -1 is past the end of the
    /// file). A missing file is handled by "blob-write-null-on-missing-file" when that option is
    /// enabled. When false, such a failure fails the write. A failure while copying the data, such
    /// as a read error or a file too short for the range of a descriptor with a known length,
    /// always fails the write.
    /// Default value is "false".
    static const char BLOB_WRITE_NULL_ON_FETCH_FAILURE[];
    /// "global-index.enabled" - Whether to enable global index for scan. Default value is "true".
    static const char GLOBAL_INDEX_ENABLED[];
    /// "global-index.thread-num" - The maximum number of concurrent scanner for global index. No
    /// default value. By default is the number of processors available to the machine.
    static const char GLOBAL_INDEX_THREAD_NUM[];
    /// "global-index.external-path" - A single global index root URI, including literal commas.
    /// Used when "global-index.external-paths" is absent. If neither option is set, global index
    /// files are stored under the table index directory.
    static const char GLOBAL_INDEX_EXTERNAL_PATH[];
    /// "global-index.external-paths" - Comma-separated global index root directories. New files
    /// and checkpoints use independent round robin. Takes precedence over
    /// "global-index.external-path", including when empty; an empty value uses the table index
    /// directory.
    static const char GLOBAL_INDEX_EXTERNAL_PATHS[];
    /// "global-index.search-mode" - Fallback for full-text, scalar and vector index search modes.
    /// Accepts "fast", "full" or "detail". Families default to "fast" when neither option is set.
    static const char GLOBAL_INDEX_SEARCH_MODE[];
    /// "full-text-index.search-mode" - "fast" searches indexed rows. "full" finds gaps below the
    /// snapshot's next row id. "detail" finds gaps in the selected partitions' data files. Both
    /// search the gaps if a selected partition has a full-text index for the column.
    /// Defaults to "global-index.search-mode", then "fast".
    static const char FULL_TEXT_INDEX_SEARCH_MODE[];
    /// "scalar-index.search-mode" - Controls the scalar prefilter for vector and full-text
    /// searches when "scalar-index.prefilter.search-mode" is unset. "fast" uses scalar index
    /// candidates; for full-text search, "full" and "detail" also read the filter columns for gaps
    /// in scalar index coverage. Filtered vector searches currently support "fast".
    /// Defaults to "global-index.search-mode", then "fast".
    static const char SCALAR_INDEX_SEARCH_MODE[];
    /// "scalar-index.prefilter.search-mode" - Controls the scalar prefilter for vector and
    /// full-text searches. Falls back to an explicit "scalar-index.search-mode", then an explicit
    /// "global-index.search-mode", then "fast". For full-text search, "full" and "detail" also
    /// read the filter columns for gaps in scalar index coverage; filtered vector searches
    /// currently support "fast".
    static const char SCALAR_INDEX_PREFILTER_SEARCH_MODE[];
    /// "vector-index.search-mode" - Vector search coverage. Defaults to "global-index.search-mode"
    /// or "fast". Table-level vector searches currently support "fast".
    static const char VECTOR_INDEX_SEARCH_MODE[];
    /// "vector-index.post-filter.candidates-factor" - Positive multiplier of the original Top-K
    /// for a single ANN query when scalar indexes cannot evaluate a data-evolution vector search
    /// filter. The candidate count is capped by the shard size and integer limit. Candidates are
    /// checked against the pinned data; fewer than Top-K matches are returned without retry or raw
    /// scoring of indexed ranges. Defaults to 10.
    static const char VECTOR_INDEX_POST_FILTER_CANDIDATES_FACTOR[];
    /// "global-index.filter.refine-from-data" - Whether a vector, hybrid or full-text search may
    /// read the filter columns of candidate rows to verify a row filter that the scalar global
    /// index can only answer with a superset, such as contains, ends-with or like on a BTree index
    /// or a conjunction with a member no index can evaluate. When false, such candidates are
    /// excluded from the search, which never returns a non-matching row but may return fewer than
    /// the requested top-k. When true, the read runs on the caller and may cover every candidate
    /// row. Default value is "false".
    static const char GLOBAL_INDEX_FILTER_REFINE_FROM_DATA[];
    /// "pk-btree.index.columns" - Comma-separated columns indexed by primary-key BTree indexes.
    /// No default value.
    static const char PK_BTREE_INDEX_COLUMNS[];
    /// "pk-bitmap.index.columns" - Comma-separated columns indexed by primary-key Bitmap indexes.
    /// No default value.
    static const char PK_BITMAP_INDEX_COLUMNS[];
    /// "pk-vector.index.columns" - Comma-separated VECTOR columns indexed by primary-key vector
    /// indexes. No default value.
    static const char PK_VECTOR_INDEX_COLUMNS[];
    /// "pk-full-text.index.columns" - Comma-separated character columns indexed by primary-key
    /// full-text indexes. No default value.
    static const char PK_FULL_TEXT_INDEX_COLUMNS[];
    /// "aggregation.remove-record-on-delete" - Whether to remove the whole row in aggregation
    /// engine when delete records are received. Default value is "false".
    static const char AGGREGATION_REMOVE_RECORD_ON_DELETE[];
    /// "table-read.sequence-number.enabled" - Whether to include the _SEQUENCE_NUMBER field when
    /// reading the audit_log or binlog system tables. This is only valid for primary key tables.
    /// Default value is "false".
    static const char TABLE_READ_SEQUENCE_NUMBER_ENABLED[];
    /// "key-value.sequence_number.enabled" - Whether to include the _SEQUENCE_NUMBER field when
    /// reading key-value data. This is an internal option used by AuditLogTable and BinlogTable
    /// when table-read.sequence-number.enabled is set to true. Default value is "false".
    static const char KEY_VALUE_SEQUENCE_NUMBER_ENABLED[];

    /// "scan.timestamp-millis" - Optional timestamp used in case of "from-timestamp" scan mode.
    /// For batch sources, produces the latest snapshot earlier than or equal to the timestamp.
    /// For streaming sources, starts from the first snapshot at or after the timestamp.
    /// "scan.timestamp" can be used as an alternative string input for the same mode.
    static const char SCAN_TIMESTAMP_MILLIS[];

    /// "realtime.enabled" - Whether real-time write, commit, and read operations are enabled.
    /// Default value is "false".
    static const char REALTIME_ENABLED[];

    /// "realtime.spill-enabled" - Whether the default real-time store spills sealed segments to
    /// the local temporary directory. Default value is "false".
    static const char REALTIME_SPILL_ENABLED[];

    /// "realtime.read-view-ttl" - Lifetime of a real-time memory view pinned by scan planning
    /// before reader creation. Default value is "5 min".
    static const char REALTIME_READ_VIEW_TTL[];

    /// "realtime.store.stats-mode" - Statistics collected by the default real-time store.
    /// Supported values are "none" and "full". Default value is "none".
    static const char REALTIME_STORE_STATS_MODE[];

    /// "realtime.deduplicate-key-fields" - Comma-separated user-defined deduplicate key fields
    /// used for last-write-wins deduplication on an append table. No default value.
    static const char REALTIME_DEDUPLICATE_KEY_FIELDS[];

    /// "scan.timestamp" - Optional timestamp string used in case of "from-timestamp" scan mode,
    /// as an alternative to "scan.timestamp-millis".
    /// It will be automatically converted to timestamp in unix milliseconds, using local time zone.
    /// Supported formats: yyyy-MM-dd, yyyy-MM-dd HH:mm:ss, yyyy-MM-dd HH:mm:ss.SSS.
    static const char SCAN_TIMESTAMP[];

    /// "scan.tag-name" - Optional tag name used in case of "from-snapshot" scan mode.
    static const char SCAN_TAG_NAME[];
    /// "write-only" - If set to "true", compactions and snapshot expiration will be skipped. This
    /// option is used along with dedicated compact jobs. Default value is "false".
    static const char WRITE_ONLY[];
    /// "bucket-append-ordered" - Whether append writes in fixed bucket mode preserve append order.
    /// Set to "false" to allow unordered writes and custom compaction. Default value is "true".
    static const char BUCKET_APPEND_ORDERED[];
    /// "write.sequence-number-init-mode" - Specify how to initialize the next sequence number for
    /// primary key table writers. Values can be: "scan", "snapshot". Default value is "scan".
    static const char WRITE_SEQUENCE_NUMBER_INIT_MODE[];
    /// "compaction.min.file-num" - For file set [f_0,...,f_N], the minimum file number to trigger a
    /// compaction for append-only table. Default value is 5.
    static const char COMPACTION_MIN_FILE_NUM[];
    /// "compaction.prefetch.batch-count" - Number of batches to buffer per file during
    /// compaction. Defaults to 3 and must be at least "compaction.prefetch.max-parallel-num".
    /// C++ only. Java Paimon does not support this option.
    static const char COMPACTION_PREFETCH_BATCH_COUNT[];
    /// "compaction.prefetch.max-parallel-num" - Maximum number of parallel prefetch threads per
    /// compaction read context. Must be positive and defaults to 1.
    /// C++ only. Java Paimon does not support this option.
    static const char COMPACTION_PREFETCH_MAX_PARALLEL_NUM[];
    /// "compaction.force-rewrite-all-files" - Whether to force pick all files for a full
    /// compaction. Usually seen in a compaction task to external paths. Default value is "false".
    static const char COMPACTION_FORCE_REWRITE_ALL_FILES[];
    /// "compaction.optimization-interval" - Implying how often to perform an optimization
    /// compaction, this configuration is used to ensure the query timeliness of the read-optimized
    /// system table. No default value.
    static const char COMPACTION_OPTIMIZATION_INTERVAL[];
    /// "compaction.total-size-threshold" - When total size is smaller than this threshold, force a
    /// full compaction. No default value.
    static const char COMPACTION_TOTAL_SIZE_THRESHOLD[];
    /// "compaction.incremental-size-threshold" - When incremental size is bigger than this
    /// threshold, force a full compaction. No default value.
    static const char COMPACTION_INCREMENTAL_SIZE_THRESHOLD[];
    /// "compaction.offpeak.start.hour" - The start of off-peak hours, expressed as an integer
    /// between 0 and 23, inclusive. Set to -1 to disable off-peak. Default is -1.
    static const char COMPACT_OFFPEAK_START_HOUR[];
    /// "compaction.offpeak.end.hour" - The end of off-peak hours, expressed as an integer between 0
    /// and 23, exclusive. Set to -1 to disable off-peak. Default is -1.
    static const char COMPACT_OFFPEAK_END_HOUR[];
    /// "compaction.offpeak-ratio" - Allows you to set a different (by default, more aggressive)
    /// percentage ratio for determining whether larger sorted run's size are included in
    /// compactions during off-peak hours. Works in the same way as compaction.size-ratio. Only
    /// applies if offpeak.start.hour and offpeak.end.hour are also enabled.
    /// For instance, if your cluster experiences low pressure between 2 AM  and 6 PM , you can
    /// configure `compaction.offpeak.start.hour=2` and `compaction.offpeak.end.hour=18` to define
    /// this period as off-peak hours.  During these hours, you can increase the off-peak compaction
    /// ratio (e.g. `compaction.offpeak-ratio=20`) to enable more aggressive data compaction.
    /// Default is 0.
    static const char COMPACTION_OFFPEAK_RATIO[];
    /// "lookup.cache.bloom.filter.enabled" - Whether to enable the bloom filter for lookup cache.
    /// Default value is true.
    static const char LOOKUP_CACHE_BLOOM_FILTER_ENABLED[];
    /// "lookup.cache.bloom.filter.fpp" - Define the default false positive probability for lookup
    /// cache bloom filters. Default value is 0.05.
    static const char LOOKUP_CACHE_BLOOM_FILTER_FPP[];
    /// "lookup.remote-file.enabled" - Whether to enable the remote file for lookup.
    /// Default value is false.
    static const char LOOKUP_REMOTE_FILE_ENABLED[];
    /// "lookup.remote-file.level-threshold" - Level threshold of lookup to generate remote lookup
    /// files. Level files below this threshold will not generate remote lookup files.
    /// Default value is INT32_MIN.
    static const char LOOKUP_REMOTE_LEVEL_THRESHOLD[];
    /// "lookup.cache-spill-compression" - Spill compression for lookup cache, currently zstd, none,
    /// lz4 are supported. Default value is zstd.
    /// Noted that java paimon also supports lzo which paimon-cpp does not support for now.
    static const char LOOKUP_CACHE_SPILL_COMPRESSION[];
    /// "cache-page-size" - Memory page size for caching. Default value is 64 kb.
    static const char CACHE_PAGE_SIZE[];
    /// "file.format.per.level" - Define different file format for different level, you can add the
    /// conf like this:  'file.format.per.level' = '0:avro,3:parquet', if the file format for level
    /// is not provided, the default format which set by FILE_FORMAT will be used.
    static const char FILE_FORMAT_PER_LEVEL[];
    /// "file.compression.per.level" - Define different compression policies for different level,
    /// you can add the conf like this: 'file.compression.per.level' = '0:lz4,1:zstd'.
    /// If a level is not configured, the default compression set by FILE_COMPRESSION will be used.
    static const char FILE_COMPRESSION_PER_LEVEL[];
    /// "lookup.cache-max-memory-size" - Max memory size for lookup cache. Default value is 256 mb.
    static const char LOOKUP_CACHE_MAX_MEMORY_SIZE[];
    /// "lookup.cache.high-priority-pool-ratio" - The fraction of cache memory that is reserved for
    /// high-priority data like index, filter. Default value is 0.25.
    static const char LOOKUP_CACHE_HIGH_PRIO_POOL_RATIO[];
    /// "bucket-function.type" - The bucket function type for paimon bucket.
    /// Values can be: "default", "mod", "hive". Default value is "default".
    static const char BUCKET_FUNCTION_TYPE[];
    /// "lookup.cache-file-retention" - The cached files retention time for lookup.
    /// After the file expires, if there is a need for access, it will be re-read from the DFS
    /// to build an index on the local disk. Default value is 1 hour.
    static const char LOOKUP_CACHE_FILE_RETENTION[];
    /// "lookup.cache-max-disk-size" - Max disk size for lookup cache, you can use this option
    /// to limit the use of local disks. Default value is unlimited (INT64_MAX).
    static const char LOOKUP_CACHE_MAX_DISK_SIZE[];
};

static constexpr int64_t BATCH_WRITE_COMMIT_IDENTIFIER = std::numeric_limits<int64_t>::max();

}  // namespace paimon
