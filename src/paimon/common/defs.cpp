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

#include "paimon/defs.h"

namespace paimon {

const char Options::FIELDS_SEPARATOR[] = ",";
const char Options::FIELDS_PREFIX[] = "fields";
const char Options::AGG_FUNCTION[] = "aggregate-function";
const char Options::DEFAULT_AGG_FUNCTION[] = "default-aggregate-function";
const char Options::IGNORE_RETRACT[] = "ignore-retract";
const char Options::NESTED_KEY[] = "nested-key";
const char Options::NESTED_KEY_NULL_STRATEGY[] = "nested-key-null-strategy";
const char Options::NESTED_SEQUENCE_FIELD[] = "nested-sequence-field";
const char Options::COUNT_LIMIT[] = "count-limit";
const char Options::DISTINCT[] = "distinct";
const char Options::LIST_AGG_DELIMITER[] = "list-agg-delimiter";
const char Options::SEQUENCE_GROUP[] = "sequence-group";

const char Options::BUCKET[] = "bucket";
const char Options::BUCKET_KEY[] = "bucket-key";
const char Options::TYPE[] = "type";
const char Options::FILE_FORMAT[] = "file.format";
const char Options::FORMAT_TABLE_FILE_COMPRESSION[] = "format-table.file.compression";
const char Options::FORMAT_TABLE_PARTITION_PATH_ONLY_VALUE[] =
    "format-table.partition-path-only-value";
const char Options::METASTORE_PARTITIONED_TABLE[] = "metastore.partitioned-table";
const char Options::FILE_SUFFIX_INCLUDE_COMPRESSION[] = "file.suffix.include.compression";
const char Options::FILE_SYSTEM[] = "file-system";
const char Options::TARGET_FILE_SIZE[] = "target-file-size";
const char Options::TARGET_FILE_ROW_NUM[] = "target-file-row-num";
const char Options::BLOB_TARGET_FILE_SIZE[] = "blob.target-file-size";
const char Options::VECTOR_FILE_FORMAT[] = "vector.file.format";
const char Options::VECTOR_TARGET_FILE_SIZE[] = "vector.target-file-size";
const char Options::BLOB_SPLIT_BY_FILE_SIZE[] = "blob.split-by-file-size";
const char Options::PAGE_SIZE[] = "page-size";
const char Options::PARTITION_DEFAULT_NAME[] = "partition.default-name";
const char Options::FILE_COMPRESSION[] = "file.compression";
const char Options::FILE_COMPRESSION_ZSTD_LEVEL[] = "file.compression.zstd-level";
const char Options::FILE_BLOCK_SIZE[] = "file.block-size";
const char Options::MANIFEST_TARGET_FILE_SIZE[] = "manifest.target-file-size";
const char Options::MANIFEST_COMPRESSION[] = "manifest.compression";
const char Options::MANIFEST_MERGE_MIN_COUNT[] = "manifest.merge-min-count";
const char Options::MANIFEST_FULL_COMPACTION_FILE_SIZE[] =
    "manifest.full-compaction-threshold-size";
const char Options::MANIFEST_DELETE_FILE_DROP_STATS[] = "manifest.delete-file-drop-stats";
const char Options::SOURCE_SPLIT_TARGET_SIZE[] = "source.split.target-size";
const char Options::SOURCE_SPLIT_OPEN_FILE_COST[] = "source.split.open-file-cost";
const char Options::SCAN_SNAPSHOT_ID[] = "scan.snapshot-id";
const char Options::SCAN_MODE[] = "scan.mode";
const char Options::SCAN_MANIFEST_ENTRY_CACHE_MAX_SNAPSHOTS[] =
    "scan.manifest-entry-cache.max-snapshots";
const char Options::SCAN_MANIFEST_ENTRY_LAZY_DECODE_ENABLED[] =
    "scan.manifest-entry.lazy-decode.enabled";
const char Options::PREFETCH_IO_METRICS_ENABLED[] = "prefetch.io-metrics.enabled";
const char Options::READ_BATCH_SIZE[] = "read.batch-size";
const char Options::READ_PREPARATION_WINDOW[] = "read.preparation-window";
const char Options::WRITE_BATCH_SIZE[] = "write.batch-size";
const char Options::WRITE_BUFFER_SIZE[] = "write-buffer-size";
const char Options::WRITE_BUFFER_SPILLABLE[] = "write-buffer-spillable";
const char Options::WRITE_BUFFER_SPILL_MAX_DISK_SIZE[] = "write-buffer-spill.max-disk-size";
const char Options::WRITE_BUFFER_FOR_APPEND[] = "write-buffer-for-append";
const char Options::WRITE_MAX_WRITERS_TO_SPILL[] = "write-max-writers-to-spill";
const char Options::LOCAL_SORT_MAX_NUM_FILE_HANDLES[] = "local-sort.max-num-file-handles";
const char Options::SPILL_COMPRESSION[] = "spill-compression";
const char Options::SPILL_COMPRESSION_ZSTD_LEVEL[] = "spill-compression.zstd-level";
const char Options::SNAPSHOT_NUM_RETAINED_MIN[] = "snapshot.num-retained.min";
const char Options::SNAPSHOT_NUM_RETAINED_MAX[] = "snapshot.num-retained.max";
const char Options::SNAPSHOT_TIME_RETAINED[] = "snapshot.time-retained";
const char Options::SNAPSHOT_EXPIRE_LIMIT[] = "snapshot.expire.limit";
const char Options::SNAPSHOT_CLEAN_EMPTY_DIRECTORIES[] = "snapshot.clean-empty-directories";
const char Options::COMMIT_FORCE_COMPACT[] = "commit.force-compact";
const char Options::COMMIT_TIMEOUT[] = "commit.timeout";
const char Options::COMMIT_MAX_RETRIES[] = "commit.max-retries";
const char Options::COMMIT_MIN_RETRY_WAIT[] = "commit.min-retry-wait";
const char Options::COMMIT_MAX_RETRY_WAIT[] = "commit.max-retry-wait";
const char Options::COMMIT_DISCARD_DUPLICATE_FILES[] = "commit.discard-duplicate-files";
const char Options::REST_COMMIT_LOCK_ENABLED[] = "rest.commit.lock-enabled";
const char Options::REST_COMMIT_ACQUIRE_LOCK[] = "rest.commit.acquire-lock";
const char Options::QUERY_AUTH_ENABLED[] = "query-auth.enabled";
const char Options::SEQUENCE_FIELD[] = "sequence.field";
const char Options::SEQUENCE_FIELD_SORT_ORDER[] = "sequence.field.sort-order";
const char Options::MERGE_ENGINE[] = "merge-engine";
const char Options::SORT_ENGINE[] = "sort-engine";
const char Options::IGNORE_DELETE[] = "ignore-delete";
const char Options::FALLBACK_FIRST_ROW_IGNORE_DELETE[] = "first-row.ignore-delete";
const char Options::FALLBACK_DEDUPLICATE_IGNORE_DELETE[] = "deduplicate.ignore-delete";
const char Options::FALLBACK_PARTIAL_UPDATE_IGNORE_DELETE[] = "partial-update.ignore-delete";
const char Options::FIELDS_DEFAULT_AGG_FUNC[] = "fields.default-aggregate-function";
const char Options::DELETION_VECTORS_ENABLED[] = "deletion-vectors.enabled";
const char Options::DELETION_VECTORS_MERGE_ON_READ[] = "deletion-vectors.merge-on-read";
const char Options::PK_CLUSTERING_OVERRIDE[] = "pk-clustering-override";
const char Options::DELETION_VECTOR_INDEX_FILE_TARGET_SIZE[] =
    "deletion-vector.index-file.target-size";
const char Options::DELETION_VECTOR_BITMAP64[] = "deletion-vectors.bitmap64";
const char Options::CHANGELOG_PRODUCER[] = "changelog-producer";
const char Options::CHANGELOG_PRODUCER_ROW_DEDUPLICATE[] = "changelog-producer.row-deduplicate";
const char Options::CHANGELOG_PRODUCER_ROW_DEDUPLICATE_IGNORE_FIELDS[] =
    "changelog-producer.row-deduplicate-ignore-fields";
const char Options::CHANGELOG_PRODUCER_INPUT_PARALLEL_WRITE[] =
    "changelog-producer.input.parallel-write";
const char Options::CHANGELOG_FILE_PREFIX[] = "changelog-file.prefix";
const char Options::CHANGELOG_FILE_FORMAT[] = "changelog-file.format";
const char Options::CHANGELOG_FILE_COMPRESSION[] = "changelog-file.compression";
const char Options::FORCE_LOOKUP[] = "force-lookup";
const char Options::PARTIAL_UPDATE_REMOVE_RECORD_ON_DELETE[] =
    "partial-update.remove-record-on-delete";
const char Options::PARTIAL_UPDATE_REMOVE_RECORD_ON_SEQUENCE_GROUP[] =
    "partial-update.remove-record-on-sequence-group";
const char Options::SCAN_FALLBACK_BRANCH[] = "scan.fallback-branch";
const char Options::BRANCH[] = "branch";
const char Options::FILE_INDEX_READ_ENABLED[] = "file-index.read.enabled";
const char Options::PRECISE_FILE_INDEX_LIMIT_PER_FILE[] = "precise-file-index.limit-per-file";
const char Options::PRECISE_FILE_INDEX_WINDOW_SIZE[] = "precise-file-index.window-size";
const char Options::FILE_INDEX_WRITE_ENABLED[] = "file-index.write.enabled";
const char Options::FILE_INDEX_FORMAT_VERSION[] = "file-index.format.version";
const char Options::FILE_INDEX_PAYLOAD_ALIGNMENT[] = "file-index.payload-alignment";
const char Options::FILE_INDEX_IN_MANIFEST_THRESHOLD[] = "file-index.in-manifest-threshold";
const char Options::DATA_FILE_EXTERNAL_PATHS[] = "data-file.external-paths";
const char Options::DATA_FILE_EXTERNAL_PATHS_STRATEGY[] = "data-file.external-paths.strategy";
const char Options::DATA_FILE_EXTERNAL_PATHS_WEIGHTS[] = "data-file.external-paths.weights";
const char Options::DATA_FILE_PREFIX[] = "data-file.prefix";
const char Options::INDEX_FILE_IN_DATA_FILE_DIR[] = "index-file-in-data-file-dir";
const char Options::ROW_TRACKING_ENABLED[] = "row-tracking.enabled";
const char Options::ROW_TRACKING_PARTITION_GROUP_ON_COMMIT[] =
    "row-tracking.partition-group-on-commit";
const char Options::DATA_EVOLUTION_ENABLED[] = "data-evolution.enabled";
const char Options::DATA_EVOLUTION_NESTED_FIELD_ENABLED[] = "data-evolution.nested-field.enabled";
const char Options::DATA_EVOLUTION_WRITE_COLS_OPTIMIZATION_ENABLED[] =
    "data-evolution.write-cols-optimization.enabled";
const char Options::DATA_EVOLUTION_MERGED_READ_STATS_PUSHDOWN_ENABLED[] =
    "data-evolution.merged-read.stats-pushdown.enabled";
const char Options::PARTITION_GENERATE_LEGACY_NAME[] = "partition.legacy-name";
const char Options::MAP_STORAGE_LAYOUT[] = "map.storage-layout";
const char Options::MAP_SHARED_SHREDDING_MAX_COLUMNS[] = "map.shared-shredding.max-columns";
const char Options::MAP_SHARED_SHREDDING_COLUMN_PLACEMENT_POLICY[] =
    "map.shared-shredding.column-placement-policy";
const char Options::VARIANT_SHREDDING_SCHEMA[] = "variant.shreddingSchema";
const char Options::PARQUET_VARIANT_SHREDDING_SCHEMA[] = "parquet.variant.shreddingSchema";
const char Options::VARIANT_INFER_SHREDDING_SCHEMA[] = "variant.inferShreddingSchema";
const char Options::VARIANT_SHREDDING_INFERENCE_MODE[] = "variant.shredding.inferenceMode";
const char Options::VARIANT_SHREDDING_MAX_SCHEMA_WIDTH[] = "variant.shredding.maxSchemaWidth";
const char Options::VARIANT_SHREDDING_MAX_SCHEMA_DEPTH[] = "variant.shredding.maxSchemaDepth";
const char Options::VARIANT_SHREDDING_MIN_FIELD_CARDINALITY_RATIO[] =
    "variant.shredding.minFieldCardinalityRatio";
const char Options::VARIANT_SHREDDING_MAX_INFER_BUFFER_ROW[] =
    "variant.shredding.maxInferBufferRow";
const char Options::VARIANT_SHREDDING_ADAPTIVE_MAX_INFER_BUFFER_ROW[] =
    "variant.shredding.adaptive.maxInferBufferRow";
const char Options::VARIANT_SHREDDING_ADAPTIVE_RETENTION_RATIO[] =
    "variant.shredding.adaptive.retentionRatio";
const char Options::BLOB_AS_DESCRIPTOR[] = "blob-as-descriptor";
const char Options::BLOB_FIELD[] = "blob-field";
const char Options::BLOB_DESCRIPTOR_FIELD[] = "blob-descriptor-field";
const char Options::FALLBACK_BLOB_DESCRIPTOR_FIELD[] = "blob.stored-descriptor-fields";
const char Options::VIDEO_FRAME_FIELD[] = "video-frame-field";
const char Options::BLOB_VIEW_FIELD[] = "blob-view-field";
const char Options::BLOB_VIEW_RESOLVE_ENABLED[] = "blob-view.resolve.enabled";
const char Options::BLOB_WRITE_NULL_ON_MISSING_FILE[] = "blob-write-null-on-missing-file";
const char Options::BLOB_WRITE_NULL_ON_FETCH_FAILURE[] = "blob-write-null-on-fetch-failure";
const char Options::GLOBAL_INDEX_ENABLED[] = "global-index.enabled";
const char Options::GLOBAL_INDEX_THREAD_NUM[] = "global-index.thread-num";
const char Options::GLOBAL_INDEX_EXTERNAL_PATH[] = "global-index.external-path";
const char Options::GLOBAL_INDEX_EXTERNAL_PATHS[] = "global-index.external-paths";
const char Options::GLOBAL_INDEX_SEARCH_MODE[] = "global-index.search-mode";
const char Options::FULL_TEXT_INDEX_SEARCH_MODE[] = "full-text-index.search-mode";
const char Options::SCALAR_INDEX_SEARCH_MODE[] = "scalar-index.search-mode";
const char Options::SCALAR_INDEX_PREFILTER_SEARCH_MODE[] = "scalar-index.prefilter.search-mode";
const char Options::VECTOR_INDEX_SEARCH_MODE[] = "vector-index.search-mode";
const char Options::VECTOR_INDEX_POST_FILTER_CANDIDATES_FACTOR[] =
    "vector-index.post-filter.candidates-factor";
const char Options::GLOBAL_INDEX_FILTER_REFINE_FROM_DATA[] = "global-index.filter.refine-from-data";
const char Options::PK_BTREE_INDEX_COLUMNS[] = "pk-btree.index.columns";
const char Options::PK_BITMAP_INDEX_COLUMNS[] = "pk-bitmap.index.columns";
const char Options::PK_VECTOR_INDEX_COLUMNS[] = "pk-vector.index.columns";
const char Options::PK_FULL_TEXT_INDEX_COLUMNS[] = "pk-full-text.index.columns";
const char Options::AGGREGATION_REMOVE_RECORD_ON_DELETE[] = "aggregation.remove-record-on-delete";
const char Options::TABLE_READ_SEQUENCE_NUMBER_ENABLED[] = "table-read.sequence-number.enabled";
const char Options::KEY_VALUE_SEQUENCE_NUMBER_ENABLED[] = "key-value.sequence_number.enabled";
const char Options::SCAN_TIMESTAMP_MILLIS[] = "scan.timestamp-millis";
const char Options::REALTIME_ENABLED[] = "realtime.enabled";
const char Options::REALTIME_SPILL_ENABLED[] = "realtime.spill-enabled";
const char Options::REALTIME_READ_VIEW_TTL[] = "realtime.read-view-ttl";
const char Options::REALTIME_STORE_STATS_MODE[] = "realtime.store.stats-mode";
const char Options::REALTIME_DEDUPLICATE_KEY_FIELDS[] = "realtime.deduplicate-key-fields";
const char Options::SCAN_TIMESTAMP[] = "scan.timestamp";
const char Options::SCAN_TAG_NAME[] = "scan.tag-name";
const char Options::WRITE_ONLY[] = "write-only";
const char Options::BUCKET_APPEND_ORDERED[] = "bucket-append-ordered";
const char Options::WRITE_SEQUENCE_NUMBER_INIT_MODE[] = "write.sequence-number-init-mode";
const char Options::COMPACTION_MIN_FILE_NUM[] = "compaction.min.file-num";
const char Options::COMPACTION_PREFETCH_BATCH_COUNT[] = "compaction.prefetch.batch-count";
const char Options::COMPACTION_PREFETCH_MAX_PARALLEL_NUM[] = "compaction.prefetch.max-parallel-num";
const char Options::COMPACTION_FORCE_REWRITE_ALL_FILES[] = "compaction.force-rewrite-all-files";
const char Options::COMPACTION_OPTIMIZATION_INTERVAL[] = "compaction.optimization-interval";
const char Options::COMPACTION_TOTAL_SIZE_THRESHOLD[] = "compaction.total-size-threshold";
const char Options::COMPACTION_INCREMENTAL_SIZE_THRESHOLD[] =
    "compaction.incremental-size-threshold";
const char Options::COMPACT_OFFPEAK_START_HOUR[] = "compaction.offpeak.start.hour";
const char Options::COMPACT_OFFPEAK_END_HOUR[] = "compaction.offpeak.end.hour";
const char Options::COMPACTION_OFFPEAK_RATIO[] = "compaction.offpeak-ratio";
const char Options::LOOKUP_CACHE_BLOOM_FILTER_ENABLED[] = "lookup.cache.bloom.filter.enabled";
const char Options::LOOKUP_CACHE_BLOOM_FILTER_FPP[] = "lookup.cache.bloom.filter.fpp";
const char Options::LOOKUP_REMOTE_FILE_ENABLED[] = "lookup.remote-file.enabled";
const char Options::LOOKUP_REMOTE_LEVEL_THRESHOLD[] = "lookup.remote-file.level-threshold";
const char Options::LOOKUP_CACHE_SPILL_COMPRESSION[] = "lookup.cache-spill-compression";
const char Options::CACHE_PAGE_SIZE[] = "cache-page-size";
const char Options::FILE_FORMAT_PER_LEVEL[] = "file.format.per.level";
const char Options::FILE_COMPRESSION_PER_LEVEL[] = "file.compression.per.level";
const char Options::COMPACTION_MAX_SIZE_AMPLIFICATION_PERCENT[] =
    "compaction.max-size-amplification-percent";
const char Options::COMPACTION_SIZE_RATIO[] = "compaction.size-ratio";
const char Options::NUM_SORTED_RUNS_COMPACTION_TRIGGER[] = "num-sorted-run.compaction-trigger";
const char Options::NUM_SORTED_RUNS_STOP_TRIGGER[] = "num-sorted-run.stop-trigger";
const char Options::NUM_LEVELS[] = "num-levels";
const char Options::COMPACTION_FORCE_UP_LEVEL_0[] = "compaction.force-up-level-0";
const char Options::OVERWRITE_UPGRADE[] = "overwrite-upgrade";
const char Options::DYNAMIC_PARTITION_OVERWRITE[] = "dynamic-partition-overwrite";
const char Options::DYNAMIC_BUCKET_TARGET_ROW_NUM[] = "dynamic-bucket.target-row-num";
const char Options::DYNAMIC_BUCKET_INITIAL_BUCKETS[] = "dynamic-bucket.initial-buckets";
const char Options::DYNAMIC_BUCKET_MAX_BUCKETS[] = "dynamic-bucket.max-buckets";
const char Options::DYNAMIC_BUCKET_ASSIGNER_PARALLELISM[] = "dynamic-bucket.assigner-parallelism";
const char Options::LOOKUP_WAIT[] = "lookup-wait";
const char Options::LOOKUP_COMPACT[] = "lookup-compact";
const char Options::LOOKUP_COMPACT_MAX_INTERVAL[] = "lookup-compact.max-interval";
const char Options::LOOKUP_CACHE_MAX_MEMORY_SIZE[] = "lookup.cache-max-memory-size";
const char Options::LOOKUP_CACHE_HIGH_PRIO_POOL_RATIO[] = "lookup.cache.high-priority-pool-ratio";
const char Options::BUCKET_FUNCTION_TYPE[] = "bucket-function.type";
const char Options::LOOKUP_CACHE_FILE_RETENTION[] = "lookup.cache-file-retention";
const char Options::LOOKUP_CACHE_MAX_DISK_SIZE[] = "lookup.cache-max-disk-size";
}  // namespace paimon
