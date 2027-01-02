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
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include "paimon/core/core_options.h"

#include <limits>
#include <map>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "gtest/gtest.h"
#include "paimon/bucket/bucket_function_type.h"
#include "paimon/common/fs/resolving_file_system.h"
#include "paimon/core/options/expire_config.h"
#include "paimon/core/schema/table_schema.h"
#include "paimon/defs.h"
#include "paimon/fs/local/local_file_system.h"
#include "paimon/statistics_mode.h"
#include "paimon/testing/mock/mock_file_system.h"
#include "paimon/testing/utils/counting_cache_test_utils.h"
#include "paimon/testing/utils/testharness.h"
#include "paimon/testing/utils/timezone_guard.h"
namespace paimon::test {

TEST(CoreOptionsTest, TestCopiesKeepIndependentCaches) {
    ASSERT_OK_AND_ASSIGN(CoreOptions options, CoreOptions::FromMap({{Options::BUCKET, "3"}}));
    auto cache = std::make_shared<CountingRoutingCache>(CacheKind::MANIFEST, 1024);
    options.WithCache(cache);
    CoreOptions copy = options;
    ASSERT_EQ(cache, copy.GetCache());
    copy.WithCache(nullptr);
    ASSERT_EQ(cache, options.GetCache());
    ASSERT_EQ(nullptr, copy.GetCache());
    ASSERT_EQ(3, copy.GetBucket());
}

TEST(CoreOptionsTest, TestPrimaryKeyIndexOptions) {
    ASSERT_OK_AND_ASSIGN(CoreOptions defaults, CoreOptions::FromMap({}));
    ASSERT_FALSE(defaults.PkClusteringOverrideEnabled());
    ASSERT_TRUE(defaults.GetPrimaryKeyBTreeIndexColumns().empty());
    ASSERT_OK_AND_ASSIGN(CoreOptions options,
                         CoreOptions::FromMap({{Options::PK_CLUSTERING_OVERRIDE, "true"},
                                               {Options::PK_BTREE_INDEX_COLUMNS, " a , b,a "}}));
    ASSERT_TRUE(options.PkClusteringOverrideEnabled());
    ASSERT_EQ(options.GetPrimaryKeyBTreeIndexColumns(), (std::vector<std::string>{"a", "b", "a"}));
    ASSERT_NOK(CoreOptions::FromMap({{Options::PK_CLUSTERING_OVERRIDE, "invalid"}}));
}

TEST(CoreOptionsTest, TestBatchScanSkipLevel0) {
    ASSERT_OK_AND_ASSIGN(CoreOptions defaults, CoreOptions::FromMap({}));
    ASSERT_FALSE(defaults.DeletionVectorsMergeOnRead());
    ASSERT_FALSE(defaults.BatchScanSkipLevel0());

    ASSERT_OK_AND_ASSIGN(CoreOptions dv,
                         CoreOptions::FromMap({{Options::DELETION_VECTORS_ENABLED, "true"}}));
    ASSERT_TRUE(dv.BatchScanSkipLevel0());
    ASSERT_OK_AND_ASSIGN(CoreOptions mor,
                         CoreOptions::FromMap({{Options::DELETION_VECTORS_ENABLED, "true"},
                                               {Options::DELETION_VECTORS_MERGE_ON_READ, "true"}}));
    ASSERT_TRUE(mor.DeletionVectorsMergeOnRead());
    ASSERT_FALSE(mor.BatchScanSkipLevel0());

    // Without deletion vectors the merge engine alone determines L0 visibility.
    ASSERT_OK_AND_ASSIGN(CoreOptions first_row,
                         CoreOptions::FromMap({{Options::MERGE_ENGINE, "first-row"},
                                               {Options::DELETION_VECTORS_MERGE_ON_READ, "true"}}));
    ASSERT_TRUE(first_row.BatchScanSkipLevel0());
    ASSERT_NOK(CoreOptions::FromMap({{Options::DELETION_VECTORS_MERGE_ON_READ, "invalid"}}));
}

TEST(CoreOptionsTest, TestDefaultValue) {
    ASSERT_OK_AND_ASSIGN(CoreOptions core_options, CoreOptions::FromMap({}));
    std::shared_ptr<FileFormat> manifest_format = core_options.GetManifestFormat();
    ASSERT_EQ(manifest_format->Identifier(), "avro");
    ASSERT_EQ(core_options.GetFileFormat()->Identifier(), "parquet");
    ASSERT_EQ(nullptr, core_options.GetChangelogFileFormat());
    ASSERT_EQ(nullptr, core_options.GetVectorFileFormat());
    ASSERT_EQ(core_options.GetWriteFileFormat(0)->Identifier(), "parquet");
    ASSERT_EQ(core_options.GetWriteFileFormat(3)->Identifier(), "parquet");
    ASSERT_TRUE(core_options.GetFileSystem());
    ASSERT_EQ(-1, core_options.GetBucket());
    ASSERT_EQ(64 * 1024L, core_options.GetPageSize());
    ASSERT_EQ(256 * 1024 * 1024L, core_options.GetTargetFileSize(/*has_primary_key=*/false));
    ASSERT_EQ(128 * 1024 * 1024L, core_options.GetTargetFileSize(/*has_primary_key=*/true));
    ASSERT_EQ(std::numeric_limits<int64_t>::max(), core_options.GetTargetFileRowNum());
    ASSERT_EQ(256 * 1024 * 1024L, core_options.GetBlobTargetFileSize());
    ASSERT_EQ(256 * 1024 * 1024L, core_options.GetVectorTargetFileSize());
    ASSERT_TRUE(core_options.BlobSplitByFileSize());
    ASSERT_EQ(187904815, core_options.GetCompactionFileSize(/*has_primary_key=*/false));
    ASSERT_EQ(93952404, core_options.GetCompactionFileSize(/*has_primary_key=*/true));

    ASSERT_EQ("__DEFAULT_PARTITION__", core_options.GetPartitionDefaultName());
    ASSERT_EQ(std::nullopt, core_options.GetScanSnapshotId());
    ASSERT_EQ(5 * 60 * 1000, core_options.GetRealtimeReadViewTtlMillis());
    ASSERT_FALSE(core_options.RealtimeEnabled());
    ASSERT_FALSE(core_options.RealtimeSpillEnabled());
    ASSERT_EQ(StatisticsMode::NONE, core_options.GetRealtimeStoreStatisticsMode());
    ASSERT_TRUE(core_options.GetRealtimeDeduplicateKeyFields().empty());
    ASSERT_EQ("zstd", core_options.GetFileCompression());
    ASSERT_EQ(std::nullopt, core_options.GetChangelogFileCompression());
    ASSERT_EQ("zstd", core_options.GetWriteFileCompression(0));
    ASSERT_EQ("zstd", core_options.GetWriteFileCompression(3));
    ASSERT_EQ("zstd", core_options.GetManifestCompression());
    ASSERT_EQ(1, core_options.GetFileCompressionZstdLevel());
    ASSERT_EQ(StartupMode::LatestFull(), core_options.GetStartupMode());
    ASSERT_EQ(8 * 1024 * 1024L, core_options.GetManifestTargetFileSize());
    ASSERT_EQ(16 * 1024 * 1024L, core_options.GetManifestFullCompactionThresholdSize());
    ASSERT_EQ(30, core_options.GetManifestMergeMinCount());
    ASSERT_FALSE(core_options.ManifestDeleteFileDropStats());
    ASSERT_EQ(0, core_options.GetScanManifestEntryCacheMaxSnapshots());
    ASSERT_TRUE(core_options.ScanManifestEntryLazyDecodeEnabled());
    ASSERT_EQ(nullptr, core_options.GetCache());
    ASSERT_EQ(128 * 1024 * 1024L, core_options.GetSourceSplitTargetSize());
    ASSERT_EQ(4 * 1024 * 1024L, core_options.GetSourceSplitOpenFileCost());
    ASSERT_EQ(1024, core_options.GetReadBatchSize());
    ASSERT_EQ(4, core_options.GetReadPreparationWindow());
    ASSERT_EQ(1024, core_options.GetWriteBatchSize());
    ASSERT_EQ(256 * 1024 * 1024, core_options.GetWriteBufferSize());
    ASSERT_TRUE(core_options.GetWriteBufferSpillable());
    ASSERT_EQ(std::numeric_limits<int64_t>::max(), core_options.GetWriteBufferSpillMaxDiskSize());
    ASSERT_FALSE(core_options.GetWriteBufferForAppend());
    ASSERT_EQ(10, core_options.GetWriteMaxWritersToSpill());
    ASSERT_EQ(128, core_options.GetLocalSortMaxNumFileHandles());
    ASSERT_EQ("zstd", core_options.GetSpillCompressOptions().compress);
    ASSERT_EQ(1, core_options.GetSpillCompressOptions().zstd_level);
    ASSERT_FALSE(core_options.CommitForceCompact());
    ASSERT_TRUE(core_options.DynamicPartitionOverwrite());
    ASSERT_TRUE(core_options.OverwriteUpgrade());
    ASSERT_EQ(std::numeric_limits<int64_t>::max(), core_options.GetCommitTimeout());
    ASSERT_EQ(10, core_options.GetCommitMaxRetries());
    ASSERT_EQ(10, core_options.GetCommitMinRetryWait());
    ASSERT_EQ(10 * 1000, core_options.GetCommitMaxRetryWait());
    ASSERT_FALSE(core_options.CommitDiscardDuplicateFiles());
    ASSERT_FALSE(core_options.RestCommitLockEnabled());
    ASSERT_FALSE(core_options.RestCommitAcquireLock());
    ASSERT_FALSE(core_options.QueryAuthEnabled());
    ExpireConfig expire_config = core_options.GetExpireConfig();
    ASSERT_EQ(10, expire_config.GetSnapshotRetainMin());
    ASSERT_EQ(std::numeric_limits<int32_t>::max(), expire_config.GetSnapshotRetainMax());
    ASSERT_EQ(50, expire_config.GetSnapshotMaxDeletes());
    ASSERT_FALSE(expire_config.CleanEmptyDirectories());
    ASSERT_EQ(1 * 3600 * 1000L, expire_config.GetSnapshotTimeRetainMs());
    ASSERT_EQ(std::vector<std::string>(), core_options.GetSequenceField());
    ASSERT_EQ(SortOrder::ASCENDING, core_options.GetSequenceFieldSortOrder());
    ASSERT_TRUE(core_options.SequenceFieldSortOrderIsAscending());
    ASSERT_EQ(MergeEngine::DEDUPLICATE, core_options.GetMergeEngine());
    ASSERT_EQ(SortEngine::LOSER_TREE, core_options.GetSortEngine());
    ASSERT_FALSE(core_options.IgnoreDelete());
    ASSERT_FALSE(core_options.WriteOnly());
    ASSERT_TRUE(core_options.BucketAppendOrdered());
    ASSERT_EQ(CoreOptions::SequenceNumberInitMode::SCAN,
              core_options.WriteSequenceNumberInitMode());
    ASSERT_EQ(5, core_options.GetCompactionMinFileNum());
    ASSERT_EQ(3, core_options.GetCompactionPrefetchBatchCount());
    ASSERT_EQ(1, core_options.GetCompactionPrefetchMaxParallelNum());
    ASSERT_FALSE(core_options.CompactionForceRewriteAllFiles());
    ASSERT_FALSE(core_options.CompactionForceUpLevel0());
    ASSERT_EQ(std::nullopt, core_options.GetFieldsDefaultFunc());
    ASSERT_EQ(std::nullopt, core_options.GetFieldAggFunc("f0").value());
    ASSERT_FALSE(core_options.FieldAggIgnoreRetract("f1").value());
    ASSERT_EQ(",", core_options.FieldListAggDelimiter("f1").value());
    ASSERT_FALSE(core_options.FieldCollectAggDistinct("f1").value());
    ASSERT_TRUE(core_options.FieldNestedUpdateAggNestedKey("f1").value().empty());
    ASSERT_EQ(CoreOptions::NestedKeyNullStrategy::MERGE,
              core_options.FieldNestedUpdateAggNestedKeyNullStrategy("f1").value());
    ASSERT_TRUE(core_options.FieldNestedUpdateAggNestedSequenceField("f1").value().empty());
    ASSERT_EQ(std::numeric_limits<int32_t>::max(),
              core_options.FieldNestedUpdateAggCountLimit("f1").value());
    ASSERT_EQ(MapStorageLayout::DEFAULT, core_options.GetMapStorageLayout("any_col").value());
    ASSERT_EQ(256, core_options.GetMapSharedShreddingMaxColumns("any_col").value());
    ASSERT_EQ(MapSharedShreddingColumnPlacementPolicy::LRU,
              core_options.GetMapSharedShreddingColumnPlacementPolicy("any_col").value());
    ASSERT_FALSE(core_options.DeletionVectorsEnabled());
    ASSERT_FALSE(core_options.DeletionVectorsBitmap64());
    ASSERT_EQ(2 * 1024 * 1024, core_options.DeletionVectorTargetFileSize());
    ASSERT_EQ(ChangelogProducer::NONE, core_options.GetChangelogProducer());
    ASSERT_FALSE(core_options.ChangelogRowDeduplicate());
    ASSERT_TRUE(core_options.GetChangelogRowDeduplicateIgnoreFields().empty());
    ASSERT_TRUE(core_options.InputChangelogParallelWriteEnabled());
    ASSERT_EQ("changelog-", core_options.ChangelogFilePrefix());
    ASSERT_FALSE(core_options.NeedLookup());
    ASSERT_FALSE(core_options.PrepareCommitWaitCompaction());
    LookupStrategy expected_lookup_strategy = {/*is_first_row=*/false,
                                               /*produce_changelog=*/false,
                                               /*deletion_vector=*/false, /*force_lookup=*/false};
    ASSERT_EQ(expected_lookup_strategy, core_options.GetLookupStrategy());
    ASSERT_TRUE(core_options.GetFieldsSequenceGroups().empty());
    ASSERT_FALSE(core_options.AggregationRemoveRecordOnDelete());
    ASSERT_FALSE(core_options.PartialUpdateRemoveRecordOnDelete());
    ASSERT_TRUE(core_options.GetPartialUpdateRemoveRecordOnSequenceGroup().empty());
    ASSERT_EQ(std::nullopt, core_options.GetScanFallbackBranch());
    ASSERT_EQ("main", core_options.GetBranch());
    ASSERT_TRUE(core_options.FileIndexReadEnabled());
    ASSERT_TRUE(core_options.FileIndexWriteEnabled());
    ASSERT_EQ(500, core_options.FileIndexInManifestThreshold());
    ASSERT_EQ(1, core_options.FileIndexFormatVersion());
    ASSERT_FALSE(core_options.FileIndexPayloadAlignment().has_value());
    ASSERT_FALSE(core_options.GetPreciseFileIndexLimitPerFile());
    ASSERT_FALSE(core_options.GetPreciseFileIndexWindowSize());
    ASSERT_EQ(std::nullopt, core_options.GetDataFileExternalPaths());
    ASSERT_EQ(ExternalPathStrategy::NONE, core_options.GetExternalPathStrategy());
    ASSERT_TRUE(core_options.EnableAdaptivePrefetchStrategy());
    ASSERT_FALSE(core_options.PrefetchIoMetricsEnabled());
    ASSERT_EQ(core_options.DataFilePrefix(), "data-");
    ASSERT_FALSE(core_options.IndexFileInDataFileDir());
    ASSERT_FALSE(core_options.RowTrackingEnabled());
    ASSERT_TRUE(core_options.RowTrackingPartitionGroupOnCommit());
    ASSERT_FALSE(core_options.DataEvolutionEnabled());
    ASSERT_FALSE(core_options.DataEvolutionNestedFieldEnabled());
    ASSERT_FALSE(core_options.DataEvolutionWriteColsOptimizationEnabled());
    ASSERT_TRUE(core_options.DataEvolutionMergedReadStatsPushdownEnabled());
    ASSERT_TRUE(core_options.GetBlobFields().empty());
    ASSERT_TRUE(core_options.GetBlobDescriptorFields().empty());
    ASSERT_TRUE(core_options.GetBlobViewFields().empty());
    ASSERT_TRUE(core_options.GetBlobInlineFields().empty());
    ASSERT_TRUE(core_options.BlobViewResolveEnabled());
    ASSERT_TRUE(core_options.LegacyPartitionNameEnabled());
    ASSERT_TRUE(core_options.GlobalIndexEnabled());
    ASSERT_FALSE(core_options.GlobalIndexFilterRefineFromData());
    ASSERT_EQ(std::nullopt, core_options.GetGlobalIndexExternalPaths());
    ASSERT_EQ(std::nullopt, core_options.GetGlobalIndexThreadNum());
    ASSERT_EQ(std::nullopt, core_options.GetScanTagName());
    ASSERT_EQ(std::nullopt, core_options.GetOptimizedCompactionInterval());
    ASSERT_EQ(std::nullopt, core_options.GetCompactionTotalSizeThreshold());
    ASSERT_EQ(std::nullopt, core_options.GetCompactionIncrementalSizeThreshold());
    ASSERT_EQ(-1, core_options.GetCompactOffPeakStartHour());
    ASSERT_EQ(-1, core_options.GetCompactOffPeakEndHour());
    ASSERT_EQ(0, core_options.GetCompactOffPeakRatio());
    ASSERT_TRUE(core_options.LookupCacheBloomFilterEnabled());
    ASSERT_EQ(0.05, core_options.GetLookupCacheBloomFilterFpp());
    ASSERT_EQ("zstd", core_options.GetLookupCompressOptions().compress);
    ASSERT_EQ(1, core_options.GetLookupCompressOptions().zstd_level);
    ASSERT_EQ(64 * 1024, core_options.GetCachePageSize());
    ASSERT_EQ(200, core_options.GetCompactionMaxSizeAmplificationPercent());
    ASSERT_EQ(1, core_options.GetCompactionSizeRatio());
    ASSERT_EQ(5, core_options.GetNumSortedRunsCompactionTrigger());
    ASSERT_EQ(8, core_options.GetNumSortedRunsStopTrigger());
    ASSERT_EQ(6, core_options.GetNumLevels());
    ASSERT_EQ(LookupCompactMode::RADICAL, core_options.GetLookupCompactMode());
    ASSERT_EQ(10, core_options.GetLookupCompactMaxInterval());
    ASSERT_EQ(256 * 1024 * 1024, core_options.GetLookupCacheMaxMemory());
    ASSERT_EQ(0.25, core_options.GetLookupCacheHighPrioPoolRatio());
    ASSERT_EQ(1 * 3600 * 1000, core_options.GetLookupCacheFileRetentionMs());
    ASSERT_FALSE(core_options.TableReadSequenceNumberEnabled());
    ASSERT_FALSE(core_options.KeyValueSequenceNumberEnabled());
    ASSERT_EQ(INT64_MAX, core_options.GetLookupCacheMaxDiskSize());
    ASSERT_FALSE(core_options.LookupRemoteFileEnabled());
    ASSERT_EQ(core_options.GetLookupRemoteLevelThreshold(), INT32_MIN);
    ASSERT_EQ(BucketFunctionType::DEFAULT, core_options.GetBucketFunctionType());
}

TEST(CoreOptionsTest, TestFromMap) {
    std::map<std::string, std::string> options = {
        {Options::FILE_SYSTEM, "Local"},
        {Options::FILE_FORMAT, "ORC"},
        {Options::CHANGELOG_FILE_FORMAT, "avro"},
        {Options::VECTOR_FILE_FORMAT, "parquet"},
        {"manifest.format", "ORC"},
        {Options::BUCKET, "3"},
        {Options::PAGE_SIZE, "128 kb"},
        {Options::TARGET_FILE_SIZE, "512MB"},
        {Options::TARGET_FILE_ROW_NUM, "123"},
        {Options::BLOB_TARGET_FILE_SIZE, "1G"},
        {Options::VECTOR_TARGET_FILE_SIZE, "2MB"},
        {Options::PARTITION_DEFAULT_NAME, "foo"},
        {Options::MANIFEST_TARGET_FILE_SIZE, "16MB"},
        {Options::MANIFEST_FULL_COMPACTION_FILE_SIZE, "32MB"},
        {Options::MANIFEST_MERGE_MIN_COUNT, "2"},
        {Options::MANIFEST_DELETE_FILE_DROP_STATS, "true"},
        {Options::SOURCE_SPLIT_TARGET_SIZE, "24MB"},
        {Options::SOURCE_SPLIT_OPEN_FILE_COST, "32MB"},
        {Options::READ_BATCH_SIZE, "2048"},
        {Options::READ_PREPARATION_WINDOW, "8"},
        {Options::WRITE_BUFFER_SIZE, "16MB"},
        {Options::WRITE_BATCH_SIZE, "1234"},
        {Options::WRITE_BUFFER_SPILLABLE, "false"},
        {Options::WRITE_BUFFER_SPILL_MAX_DISK_SIZE, "7GB"},
        {Options::WRITE_BUFFER_FOR_APPEND, "true"},
        {Options::WRITE_MAX_WRITERS_TO_SPILL, "3"},
        {Options::LOCAL_SORT_MAX_NUM_FILE_HANDLES, "64"},
        {Options::SPILL_COMPRESSION, "lz4"},
        {Options::COMMIT_FORCE_COMPACT, "true"},
        {Options::COMMIT_TIMEOUT, "120s"},
        {Options::COMMIT_MAX_RETRIES, "20"},
        {Options::COMMIT_MIN_RETRY_WAIT, "5ms"},
        {Options::COMMIT_MAX_RETRY_WAIT, "3s"},
        {Options::COMMIT_DISCARD_DUPLICATE_FILES, "true"},
        {Options::REST_COMMIT_LOCK_ENABLED, "true"},
        {Options::REST_COMMIT_ACQUIRE_LOCK, "true"},
        {Options::QUERY_AUTH_ENABLED, "true"},
        {Options::DYNAMIC_PARTITION_OVERWRITE, "false"},
        {Options::OVERWRITE_UPGRADE, "false"},
        {Options::SCAN_SNAPSHOT_ID, "5"},
        {Options::SCAN_MODE, "from-snapshot-full"},
        {Options::SCAN_MANIFEST_ENTRY_CACHE_MAX_SNAPSHOTS, "7"},
        {Options::SCAN_MANIFEST_ENTRY_LAZY_DECODE_ENABLED, "false"},
        {Options::PREFETCH_IO_METRICS_ENABLED, "true"},
        {Options::SNAPSHOT_NUM_RETAINED_MIN, "15"},
        {Options::SNAPSHOT_NUM_RETAINED_MAX, "30"},
        {Options::SNAPSHOT_EXPIRE_LIMIT, "20"},
        {Options::SNAPSHOT_TIME_RETAINED, "2h"},
        {Options::SNAPSHOT_CLEAN_EMPTY_DIRECTORIES, "true"},
        {Options::SEQUENCE_FIELD, "f1,f2,f3"},
        {Options::SEQUENCE_FIELD_SORT_ORDER, "descending"},
        {Options::MERGE_ENGINE, "partial-update"},
        {Options::SORT_ENGINE, "min-heap"},
        {Options::IGNORE_DELETE, "true"},
        {Options::FIELDS_DEFAULT_AGG_FUNC, "sum"},
        {"fields.f0.aggregate-function", "min"},
        {"fields.f1.ignore-retract", "true"},
        {"fields.f2.list-agg-delimiter", " | "},
        {"fields.f2.distinct", "true"},
        {"fields.f3.nested-key", "pk0,pk1"},
        {"fields.f3.nested-key-null-strategy", "ignore"},
        {"fields.f3.nested-sequence-field", "seq0,seq1"},
        {"fields.f3.count-limit", "10"},
        {Options::DELETION_VECTORS_ENABLED, "true"},
        {Options::DELETION_VECTOR_BITMAP64, "true"},
        {Options::DELETION_VECTOR_INDEX_FILE_TARGET_SIZE, "4MB"},
        {Options::CHANGELOG_PRODUCER, "full-compaction"},
        {Options::CHANGELOG_PRODUCER_ROW_DEDUPLICATE, "true"},
        {Options::CHANGELOG_PRODUCER_ROW_DEDUPLICATE_IGNORE_FIELDS, "f0, f2"},
        {Options::CHANGELOG_PRODUCER_INPUT_PARALLEL_WRITE, "false"},
        {Options::CHANGELOG_FILE_PREFIX, "test-changelog-"},
        {Options::CHANGELOG_FILE_COMPRESSION, "lz4"},
        {Options::FORCE_LOOKUP, "true"},
        {"fields.g_1,g_3.sequence-group", "c,d"},
        {Options::AGGREGATION_REMOVE_RECORD_ON_DELETE, "true"},
        {Options::PARTIAL_UPDATE_REMOVE_RECORD_ON_DELETE, "true"},
        {Options::PARTIAL_UPDATE_REMOVE_RECORD_ON_SEQUENCE_GROUP, "a,b"},
        {Options::SCAN_FALLBACK_BRANCH, "fallback"},
        {Options::BRANCH, "rt"},
        {Options::FILE_INDEX_READ_ENABLED, "false"},
        {Options::FILE_INDEX_WRITE_ENABLED, "false"},
        {Options::FILE_INDEX_IN_MANIFEST_THRESHOLD, "2KB"},
        {Options::FILE_INDEX_FORMAT_VERSION, "2"},
        {Options::FILE_INDEX_PAYLOAD_ALIGNMENT, "4096"},
        {Options::PRECISE_FILE_INDEX_LIMIT_PER_FILE, "100"},
        {Options::PRECISE_FILE_INDEX_WINDOW_SIZE, "4096"},
        {Options::DATA_FILE_EXTERNAL_PATHS, "FILE:///tmp/index"},
        {Options::DATA_FILE_EXTERNAL_PATHS_STRATEGY, "round-robin"},
        {Options::FILE_COMPRESSION, "snappy"},
        {Options::MANIFEST_COMPRESSION, "zlib"},
        {Options::FILE_COMPRESSION_ZSTD_LEVEL, "2"},
        {"test.enable-adaptive-prefetch-strategy", "false"},
        {Options::DATA_FILE_PREFIX, "test-data-"},
        {Options::INDEX_FILE_IN_DATA_FILE_DIR, "true"},
        {Options::ROW_TRACKING_ENABLED, "true"},
        {Options::ROW_TRACKING_PARTITION_GROUP_ON_COMMIT, "false"},
        {Options::DATA_EVOLUTION_ENABLED, "true"},
        {Options::DATA_EVOLUTION_NESTED_FIELD_ENABLED, "true"},
        {Options::DATA_EVOLUTION_WRITE_COLS_OPTIMIZATION_ENABLED, "true"},
        {Options::DATA_EVOLUTION_MERGED_READ_STATS_PUSHDOWN_ENABLED, "false"},
        {Options::BLOB_FIELD, "blob1,blob2"},
        {Options::BLOB_DESCRIPTOR_FIELD, "blob3,blob4"},
        {Options::BLOB_AS_DESCRIPTOR, "true"},
        {Options::BLOB_VIEW_FIELD, "blob5"},
        {Options::BLOB_VIEW_RESOLVE_ENABLED, "false"},
        {Options::PARTITION_GENERATE_LEGACY_NAME, "false"},
        {Options::GLOBAL_INDEX_ENABLED, "false"},
        {Options::GLOBAL_INDEX_FILTER_REFINE_FROM_DATA, "true"},
        {Options::GLOBAL_INDEX_THREAD_NUM, "4"},
        {Options::GLOBAL_INDEX_EXTERNAL_PATH, "FILE:///tmp/global_index/"},
        {Options::SCAN_TAG_NAME, "test-tag"},
        {Options::WRITE_ONLY, "true"},
        {Options::BUCKET_APPEND_ORDERED, "false"},
        {Options::WRITE_SEQUENCE_NUMBER_INIT_MODE, "snapshot"},
        {Options::COMPACTION_MIN_FILE_NUM, "10"},
        {Options::COMPACTION_PREFETCH_BATCH_COUNT, "8"},
        {Options::COMPACTION_PREFETCH_MAX_PARALLEL_NUM, "4"},
        {Options::COMPACTION_FORCE_REWRITE_ALL_FILES, "true"},
        {Options::COMPACTION_FORCE_UP_LEVEL_0, "true"},
        {Options::COMPACTION_MAX_SIZE_AMPLIFICATION_PERCENT, "123"},
        {Options::COMPACTION_SIZE_RATIO, "9"},
        {Options::NUM_SORTED_RUNS_COMPACTION_TRIGGER, "11"},
        {Options::NUM_SORTED_RUNS_STOP_TRIGGER, "17"},
        {Options::NUM_LEVELS, "9"},
        {Options::LOOKUP_COMPACT, "gentle"},
        {Options::LOOKUP_COMPACT_MAX_INTERVAL, "7"},
        {Options::COMPACTION_OPTIMIZATION_INTERVAL, "2s"},
        {Options::COMPACTION_TOTAL_SIZE_THRESHOLD, "5 GB"},
        {Options::COMPACTION_INCREMENTAL_SIZE_THRESHOLD, "12 kB"},
        {Options::COMPACT_OFFPEAK_START_HOUR, "3"},
        {Options::COMPACT_OFFPEAK_END_HOUR, "16"},
        {Options::COMPACTION_OFFPEAK_RATIO, "8"},
        {Options::LOOKUP_CACHE_BLOOM_FILTER_ENABLED, "false"},
        {Options::LOOKUP_CACHE_BLOOM_FILTER_FPP, "0.5"},
        {Options::LOOKUP_CACHE_SPILL_COMPRESSION, "lz4"},
        {Options::SPILL_COMPRESSION_ZSTD_LEVEL, "2"},
        {Options::CACHE_PAGE_SIZE, "6MB"},
        {Options::FILE_FORMAT_PER_LEVEL, "0:AVRO,3:parquet"},
        {Options::FILE_COMPRESSION_PER_LEVEL, "0:lz4,3:none"},
        {Options::LOOKUP_CACHE_MAX_MEMORY_SIZE, "1MB"},
        {Options::LOOKUP_CACHE_HIGH_PRIO_POOL_RATIO, "0.35"},
        {Options::LOOKUP_CACHE_FILE_RETENTION, "30min"},
        {Options::LOOKUP_CACHE_MAX_DISK_SIZE, "10GB"},
        {Options::LOOKUP_REMOTE_FILE_ENABLED, "True"},
        {Options::LOOKUP_REMOTE_LEVEL_THRESHOLD, "2"},
        {Options::TABLE_READ_SEQUENCE_NUMBER_ENABLED, "true"},
        {Options::KEY_VALUE_SEQUENCE_NUMBER_ENABLED, "true"},
        {Options::REALTIME_ENABLED, "true"},
        {Options::REALTIME_SPILL_ENABLED, "true"},
        {Options::REALTIME_DEDUPLICATE_KEY_FIELDS, " id, tenant_id "},
        {Options::BUCKET_FUNCTION_TYPE, "mod"},
        {"fields.metrics.map.storage-layout", "shared-shredding"},
        {"fields.metrics.map.shared-shredding.max-columns", "128"},
        {"fields.metrics.map.shared-shredding.column-placement-policy", "lru"}};

    ASSERT_OK_AND_ASSIGN(CoreOptions core_options, CoreOptions::FromMap(options));
    auto fs = core_options.GetFileSystem();
    ASSERT_TRUE(fs);

    ASSERT_EQ(core_options.GetFileFormat()->Identifier(), "orc");
    ASSERT_EQ(core_options.GetChangelogFileFormat()->Identifier(), "avro");
    ASSERT_NE(nullptr, core_options.GetVectorFileFormat());
    ASSERT_EQ(core_options.GetVectorFileFormat()->Identifier(), "parquet");
    ASSERT_EQ(core_options.GetWriteFileFormat(0)->Identifier(), "avro");
    ASSERT_EQ(core_options.GetWriteFileFormat(1)->Identifier(), "orc");
    ASSERT_EQ(core_options.GetWriteFileFormat(3)->Identifier(), "parquet");

    std::shared_ptr<FileFormat> manifest_format = core_options.GetManifestFormat();
    ASSERT_EQ(manifest_format->Identifier(), "orc");

    ASSERT_EQ(3, core_options.GetBucket());
    ASSERT_EQ(128 * 1024L, core_options.GetPageSize());
    ASSERT_EQ(512 * 1024 * 1024L, core_options.GetTargetFileSize(/*has_primary_key=*/true));
    ASSERT_EQ(512 * 1024 * 1024L, core_options.GetTargetFileSize(/*has_primary_key=*/false));
    ASSERT_EQ(123, core_options.GetTargetFileRowNum());
    ASSERT_EQ(1024 * 1024 * 1024L, core_options.GetBlobTargetFileSize());
    ASSERT_EQ(2 * 1024 * 1024L, core_options.GetVectorTargetFileSize());
    ASSERT_EQ("foo", core_options.GetPartitionDefaultName());
    ASSERT_EQ(16 * 1024 * 1024L, core_options.GetManifestTargetFileSize());
    ASSERT_EQ(32 * 1024 * 1024L, core_options.GetManifestFullCompactionThresholdSize());
    ASSERT_EQ(2, core_options.GetManifestMergeMinCount());
    ASSERT_TRUE(core_options.ManifestDeleteFileDropStats());
    ASSERT_EQ(nullptr, core_options.GetCache());
    ASSERT_EQ(24 * 1024 * 1024L, core_options.GetSourceSplitTargetSize());
    ASSERT_EQ(32 * 1024 * 1024L, core_options.GetSourceSplitOpenFileCost());
    ASSERT_EQ(2048, core_options.GetReadBatchSize());
    ASSERT_EQ(8, core_options.GetReadPreparationWindow());
    ASSERT_EQ(1234, core_options.GetWriteBatchSize());
    ASSERT_EQ(16 * 1024 * 1024, core_options.GetWriteBufferSize());
    ASSERT_FALSE(core_options.GetWriteBufferSpillable());
    ASSERT_EQ(7L * 1024 * 1024 * 1024, core_options.GetWriteBufferSpillMaxDiskSize());
    ASSERT_TRUE(core_options.GetWriteBufferForAppend());
    ASSERT_EQ(3, core_options.GetWriteMaxWritersToSpill());
    ASSERT_EQ(64, core_options.GetLocalSortMaxNumFileHandles());
    ASSERT_EQ("lz4", core_options.GetSpillCompressOptions().compress);
    ASSERT_EQ(2, core_options.GetSpillCompressOptions().zstd_level);
    ASSERT_TRUE(core_options.CommitForceCompact());
    ASSERT_FALSE(core_options.DynamicPartitionOverwrite());
    ASSERT_FALSE(core_options.OverwriteUpgrade());
    ASSERT_EQ(120 * 1000, core_options.GetCommitTimeout());
    ASSERT_EQ(20, core_options.GetCommitMaxRetries());
    ASSERT_EQ(5, core_options.GetCommitMinRetryWait());
    ASSERT_EQ(3 * 1000, core_options.GetCommitMaxRetryWait());
    ASSERT_TRUE(core_options.CommitDiscardDuplicateFiles());
    ASSERT_TRUE(core_options.RestCommitLockEnabled());
    ASSERT_TRUE(core_options.RestCommitAcquireLock());
    ASSERT_TRUE(core_options.QueryAuthEnabled());
    ASSERT_EQ(5, core_options.GetScanSnapshotId().value_or(-1));
    ASSERT_EQ(7, core_options.GetScanManifestEntryCacheMaxSnapshots());
    ASSERT_FALSE(core_options.ScanManifestEntryLazyDecodeEnabled());
    ASSERT_TRUE(core_options.PrefetchIoMetricsEnabled());
    ExpireConfig expire_config = core_options.GetExpireConfig();
    ASSERT_EQ(15, expire_config.GetSnapshotRetainMin());
    ASSERT_EQ(30, expire_config.GetSnapshotRetainMax());
    ASSERT_EQ(20, expire_config.GetSnapshotMaxDeletes());
    ASSERT_EQ(2 * 3600 * 1000L, expire_config.GetSnapshotTimeRetainMs());
    ASSERT_TRUE(expire_config.CleanEmptyDirectories());
    ASSERT_EQ(std::vector<std::string>({"f1", "f2", "f3"}), core_options.GetSequenceField());
    ASSERT_EQ(SortOrder::DESCENDING, core_options.GetSequenceFieldSortOrder());
    ASSERT_FALSE(core_options.SequenceFieldSortOrderIsAscending());
    ASSERT_EQ(MergeEngine::PARTIAL_UPDATE, core_options.GetMergeEngine());
    ASSERT_EQ(SortEngine::MIN_HEAP, core_options.GetSortEngine());
    ASSERT_TRUE(core_options.IgnoreDelete());
    ASSERT_EQ("sum", core_options.GetFieldsDefaultFunc().value());
    ASSERT_EQ("min", core_options.GetFieldAggFunc("f0").value().value());
    ASSERT_TRUE(core_options.FieldAggIgnoreRetract("f1").value());
    ASSERT_TRUE(core_options.FieldAggIgnoreRetract("f1").value());
    ASSERT_EQ(" | ", core_options.FieldListAggDelimiter("f2").value());
    ASSERT_TRUE(core_options.FieldCollectAggDistinct("f2").value());
    ASSERT_EQ((std::vector<std::string>{"pk0", "pk1"}),
              core_options.FieldNestedUpdateAggNestedKey("f3").value());
    ASSERT_EQ(CoreOptions::NestedKeyNullStrategy::IGNORE,
              core_options.FieldNestedUpdateAggNestedKeyNullStrategy("f3").value());
    ASSERT_EQ((std::vector<std::string>{"seq0", "seq1"}),
              core_options.FieldNestedUpdateAggNestedSequenceField("f3").value());
    ASSERT_EQ(10, core_options.FieldNestedUpdateAggCountLimit("f3").value());
    ASSERT_TRUE(core_options.DeletionVectorsEnabled());
    ASSERT_TRUE(core_options.DeletionVectorsBitmap64());
    ASSERT_EQ(4 * 1024 * 1024, core_options.DeletionVectorTargetFileSize());
    ASSERT_EQ(ChangelogProducer::FULL_COMPACTION, core_options.GetChangelogProducer());
    ASSERT_TRUE(core_options.ChangelogRowDeduplicate());
    ASSERT_EQ(std::vector<std::string>({"f0", "f2"}),
              core_options.GetChangelogRowDeduplicateIgnoreFields());
    ASSERT_FALSE(core_options.InputChangelogParallelWriteEnabled());
    ASSERT_EQ("test-changelog-", core_options.ChangelogFilePrefix());
    ASSERT_EQ(std::optional<std::string>("lz4"), core_options.GetChangelogFileCompression());
    ASSERT_TRUE(core_options.NeedLookup());
    ASSERT_TRUE(core_options.PrepareCommitWaitCompaction());
    LookupStrategy expected_lookup_strategy = {/*is_first_row=*/false,
                                               /*produce_changelog=*/false,
                                               /*deletion_vector=*/true, /*force_lookup=*/true};
    ASSERT_EQ(expected_lookup_strategy, core_options.GetLookupStrategy());

    std::map<std::string, std::string> seq_grp;
    seq_grp["g_1,g_3"] = "c,d";
    ASSERT_EQ(core_options.GetFieldsSequenceGroups(), seq_grp);
    ASSERT_TRUE(core_options.AggregationRemoveRecordOnDelete());
    ASSERT_TRUE(core_options.PartialUpdateRemoveRecordOnDelete());
    ASSERT_EQ(core_options.GetPartialUpdateRemoveRecordOnSequenceGroup(),
              std::vector<std::string>({"a", "b"}));
    ASSERT_EQ(core_options.GetScanFallbackBranch(), std::optional<std::string>("fallback"));
    ASSERT_EQ(core_options.GetBranch(), "rt");
    ASSERT_FALSE(core_options.FileIndexReadEnabled());
    ASSERT_FALSE(core_options.FileIndexWriteEnabled());
    ASSERT_EQ(2 * 1024, core_options.FileIndexInManifestThreshold());
    ASSERT_EQ(2, core_options.FileIndexFormatVersion());
    ASSERT_EQ(4096, core_options.FileIndexPayloadAlignment());
    ASSERT_EQ(core_options.GetPreciseFileIndexLimitPerFile(), 100);
    ASSERT_EQ(core_options.GetPreciseFileIndexWindowSize(), 4096);
    ASSERT_EQ(core_options.GetDataFileExternalPaths(),
              std::optional<std::string>("FILE:///tmp/index"));
    ASSERT_EQ(core_options.GetExternalPathStrategy(), ExternalPathStrategy::ROUND_ROBIN);
    ASSERT_EQ("snappy", core_options.GetFileCompression());
    ASSERT_EQ("lz4", core_options.GetWriteFileCompression(0));
    ASSERT_EQ("snappy", core_options.GetWriteFileCompression(1));
    ASSERT_EQ("none", core_options.GetWriteFileCompression(3));
    ASSERT_EQ("snappy", core_options.GetWriteFileCompression(5));
    ASSERT_EQ("zlib", core_options.GetManifestCompression());
    ASSERT_EQ(2, core_options.GetFileCompressionZstdLevel());
    ASSERT_FALSE(core_options.EnableAdaptivePrefetchStrategy());
    ASSERT_EQ(core_options.DataFilePrefix(), "test-data-");
    ASSERT_TRUE(core_options.IndexFileInDataFileDir());
    ASSERT_TRUE(core_options.RowTrackingEnabled());
    ASSERT_FALSE(core_options.RowTrackingPartitionGroupOnCommit());
    ASSERT_TRUE(core_options.DataEvolutionEnabled());
    ASSERT_TRUE(core_options.DataEvolutionNestedFieldEnabled());
    ASSERT_TRUE(core_options.DataEvolutionWriteColsOptimizationEnabled());
    ASSERT_FALSE(core_options.DataEvolutionMergedReadStatsPushdownEnabled());
    ASSERT_EQ(core_options.GetBlobFields(), std::vector<std::string>({"blob1", "blob2"}));
    ASSERT_EQ(core_options.GetBlobDescriptorFields(), std::vector<std::string>({"blob3", "blob4"}));
    ASSERT_FALSE(core_options.BlobSplitByFileSize());
    ASSERT_EQ(core_options.GetBlobViewFields(), std::vector<std::string>({"blob5"}));
    ASSERT_EQ(core_options.GetBlobInlineFields(),
              std::vector<std::string>({"blob3", "blob4", "blob5"}));
    ASSERT_OK_AND_ASSIGN(std::vector<std::string> inline_fields,
                         CoreOptions::ResolveBlobInlineFields(options));
    ASSERT_EQ(core_options.GetBlobInlineFields(), inline_fields);
    ASSERT_OK_AND_ASSIGN(inline_fields,
                         CoreOptions::ResolveBlobInlineFields(
                             {{Options::FALLBACK_BLOB_DESCRIPTOR_FIELD, " old1, old2 "},
                              {Options::BLOB_VIEW_FIELD, " view "}}));
    ASSERT_EQ((std::vector<std::string>{"old1", "old2", "view"}), inline_fields);
    ASSERT_FALSE(core_options.BlobViewResolveEnabled());
    ASSERT_FALSE(core_options.LegacyPartitionNameEnabled());
    ASSERT_FALSE(core_options.GlobalIndexEnabled());
    ASSERT_TRUE(core_options.GlobalIndexFilterRefineFromData());
    ASSERT_EQ(core_options.GetGlobalIndexThreadNum(), 4);
    ASSERT_OK_AND_ASSIGN(std::optional<std::string> global_index_path,
                         core_options.CreateGlobalIndexExternalPath());
    ASSERT_EQ(global_index_path, "file:/tmp/global_index");
    ASSERT_EQ("test-tag", core_options.GetScanTagName().value());
    ASSERT_EQ(StartupMode::FromSnapshotFull(), core_options.GetStartupMode());
    ASSERT_EQ(375809637, core_options.GetCompactionFileSize(/*has_primary_key=*/true));
    ASSERT_EQ(375809637, core_options.GetCompactionFileSize(/*has_primary_key=*/false));
    ASSERT_TRUE(core_options.WriteOnly());
    ASSERT_FALSE(core_options.BucketAppendOrdered());
    ASSERT_EQ(CoreOptions::SequenceNumberInitMode::SNAPSHOT,
              core_options.WriteSequenceNumberInitMode());
    ASSERT_EQ(10, core_options.GetCompactionMinFileNum());
    ASSERT_EQ(8, core_options.GetCompactionPrefetchBatchCount());
    ASSERT_EQ(4, core_options.GetCompactionPrefetchMaxParallelNum());
    ASSERT_OK(CoreOptions::FromMap({{Options::COMPACTION_PREFETCH_MAX_PARALLEL_NUM, "3"}}));
    ASSERT_EQ(123, core_options.GetCompactionMaxSizeAmplificationPercent());
    ASSERT_EQ(9, core_options.GetCompactionSizeRatio());
    ASSERT_EQ(11, core_options.GetNumSortedRunsCompactionTrigger());
    ASSERT_EQ(17, core_options.GetNumSortedRunsStopTrigger());
    ASSERT_EQ(9, core_options.GetNumLevels());
    ASSERT_EQ(LookupCompactMode::GENTLE, core_options.GetLookupCompactMode());
    ASSERT_EQ(11, core_options.GetLookupCompactMaxInterval());
    ASSERT_TRUE(core_options.CompactionForceRewriteAllFiles());
    ASSERT_TRUE(core_options.CompactionForceUpLevel0());
    ASSERT_EQ(2000, core_options.GetOptimizedCompactionInterval().value());
    ASSERT_EQ(5l * 1024 * 1024 * 1024, core_options.GetCompactionTotalSizeThreshold().value());
    ASSERT_EQ(12l * 1024, core_options.GetCompactionIncrementalSizeThreshold().value());
    ASSERT_EQ(3, core_options.GetCompactOffPeakStartHour());
    ASSERT_EQ(16, core_options.GetCompactOffPeakEndHour());
    ASSERT_EQ(8, core_options.GetCompactOffPeakRatio());
    ASSERT_FALSE(core_options.LookupCacheBloomFilterEnabled());
    ASSERT_EQ(0.5, core_options.GetLookupCacheBloomFilterFpp());
    ASSERT_EQ("lz4", core_options.GetLookupCompressOptions().compress);
    ASSERT_EQ(2, core_options.GetLookupCompressOptions().zstd_level);
    ASSERT_EQ(6 * 1024 * 1024, core_options.GetCachePageSize());
    ASSERT_EQ(1024 * 1024, core_options.GetLookupCacheMaxMemory());
    ASSERT_EQ(0.35, core_options.GetLookupCacheHighPrioPoolRatio());
    ASSERT_EQ(30 * 60 * 1000, core_options.GetLookupCacheFileRetentionMs());
    ASSERT_EQ(10L * 1024 * 1024 * 1024, core_options.GetLookupCacheMaxDiskSize());
    ASSERT_TRUE(core_options.TableReadSequenceNumberEnabled());
    ASSERT_TRUE(core_options.KeyValueSequenceNumberEnabled());
    ASSERT_TRUE(core_options.RealtimeEnabled());
    ASSERT_TRUE(core_options.RealtimeSpillEnabled());
    ASSERT_EQ((std::vector<std::string>{"id", "tenant_id"}),
              core_options.GetRealtimeDeduplicateKeyFields());
    ASSERT_TRUE(core_options.LookupRemoteFileEnabled());
    ASSERT_EQ(core_options.GetLookupRemoteLevelThreshold(), 2);
    ASSERT_EQ(BucketFunctionType::MOD, core_options.GetBucketFunctionType());
    ASSERT_EQ(MapStorageLayout::SHARED_SHREDDING,
              core_options.GetMapStorageLayout("metrics").value());
    ASSERT_EQ(128, core_options.GetMapSharedShreddingMaxColumns("metrics").value());
    ASSERT_EQ(MapSharedShreddingColumnPlacementPolicy::LRU,
              core_options.GetMapSharedShreddingColumnPlacementPolicy("metrics").value());

    for (int32_t limit : {0, 100, std::numeric_limits<int32_t>::max()}) {
        ASSERT_OK_AND_ASSIGN(CoreOptions options,
                             CoreOptions::FromMap({{Options::PRECISE_FILE_INDEX_LIMIT_PER_FILE,
                                                    std::to_string(limit)}}));
        ASSERT_EQ(options.GetPreciseFileIndexLimitPerFile(), limit);
        ASSERT_EQ(options.GetPreciseFileIndexWindowSize(), limit);
    }
}

TEST(CoreOptionsTest, TestInvalidCase) {
    for (const std::string value : {"0", "-1"}) {
        SCOPED_TRACE(value);
        ASSERT_NOK_WITH_MSG(
            CoreOptions::FromMap({{Options::COMPACTION_PREFETCH_MAX_PARALLEL_NUM, value}}),
            "compaction.prefetch.max-parallel-num must be positive");
        ASSERT_NOK_WITH_MSG(
            CoreOptions::FromMap({{Options::COMPACTION_PREFETCH_BATCH_COUNT, value}}),
            "compaction.prefetch.batch-count must be greater than or equal to "
            "compaction.prefetch.max-parallel-num");
    }
    ASSERT_NOK_WITH_MSG(
        CoreOptions::FromMap({{Options::COMPACTION_PREFETCH_BATCH_COUNT, "2"},
                              {Options::COMPACTION_PREFETCH_MAX_PARALLEL_NUM, "3"}}),
        "compaction.prefetch.batch-count must be greater than or equal to "
        "compaction.prefetch.max-parallel-num");
    for (const std::string value : {"invalid", "1.5", "2147483648"}) {
        SCOPED_TRACE(value);
        ASSERT_NOK_WITH_MSG(
            CoreOptions::FromMap({{Options::COMPACTION_PREFETCH_BATCH_COUNT, value}}),
            "Invalid Config [compaction.prefetch.batch-count:");
        ASSERT_NOK_WITH_MSG(
            CoreOptions::FromMap({{Options::COMPACTION_PREFETCH_MAX_PARALLEL_NUM, value}}),
            "Invalid Config [compaction.prefetch.max-parallel-num:");
    }
    ASSERT_NOK_WITH_MSG(
        CoreOptions::FromMap({{Options::FILE_INDEX_IN_MANIFEST_THRESHOLD, "2147483648B"}}),
        "file index inline threshold");
    for (const std::string version : {"0", "3", "-1"}) {
        ASSERT_NOK_WITH_MSG(CoreOptions::FromMap({{"file-index.format.version", version}}),
                            "file-index.format.version must be 1 or 2");
    }
    ASSERT_NOK_WITH_MSG(CoreOptions::FromMap({{"file-index.format.version", "invalid"}}),
                        "Invalid Config [file-index.format.version: invalid]");
    for (const std::string alignment : {"0", "-1", "invalid", "2147483648"}) {
        ASSERT_NOK(CoreOptions::FromMap({{Options::FILE_INDEX_PAYLOAD_ALIGNMENT, alignment}}));
    }
    ASSERT_NOK_WITH_MSG(CoreOptions::FromMap({{Options::TARGET_FILE_ROW_NUM, "0"}}),
                        "target-file-row-num should be at least 1");
    ASSERT_NOK_WITH_MSG(CoreOptions::FromMap({{Options::BUCKET, "3.5"}}),
                        "Invalid Config [bucket: 3.5]");
    ASSERT_NOK_WITH_MSG(CoreOptions::FromMap({{Options::SCAN_SNAPSHOT_ID, "3.5"}}),
                        "Invalid Config [scan.snapshot-id: 3.5]");
    ASSERT_NOK_WITH_MSG(CoreOptions::FromMap({{Options::SEQUENCE_FIELD_SORT_ORDER, "invalid"}}),
                        "invalid sort order: invalid");
    ASSERT_NOK_WITH_MSG(CoreOptions::FromMap({{Options::SORT_ENGINE, "invalid"}}),
                        "invalid sort engine: invalid");
    ASSERT_NOK_WITH_MSG(CoreOptions::FromMap({{Options::MERGE_ENGINE, "invalid"}}),
                        "invalid merge engine: invalid");
    ASSERT_NOK_WITH_MSG(CoreOptions::FromMap({{Options::CHANGELOG_PRODUCER, "invalid"}}),
                        "invalid changelog producer: invalid");
    ASSERT_NOK_WITH_MSG(CoreOptions::FromMap({{Options::LOOKUP_COMPACT, "invalid"}}),
                        "invalid lookup mode: invalid");
    ASSERT_NOK_WITH_MSG(CoreOptions::FromMap({{Options::LOOKUP_COMPACT_MAX_INTERVAL, "invalid"}}),
                        "Invalid Config [lookup-compact.max-interval: invalid]");
    ASSERT_NOK(CoreOptions::FromMap({{Options::REALTIME_ENABLED, "invalid"}}));
    ASSERT_NOK_WITH_MSG(
        CoreOptions::FromMap({{Options::SCAN_MANIFEST_ENTRY_CACHE_MAX_SNAPSHOTS, "-1"}}),
        "scan.manifest-entry-cache.max-snapshots must be non-negative");
    ASSERT_NOK_WITH_MSG(
        CoreOptions::FromMap({{Options::LOOKUP_CACHE_HIGH_PRIO_POOL_RATIO, "1.1"}}),
        "The high priority pool ratio should in the range [0, 1), while input is 1.1");
    ASSERT_NOK_WITH_MSG(CoreOptions::FromMap({{Options::BUCKET_FUNCTION_TYPE, "invalid"}}),
                        "invalid bucket function type: invalid");
    ASSERT_NOK_WITH_MSG(
        CoreOptions::FromMap({{Options::WRITE_SEQUENCE_NUMBER_INIT_MODE, "invalid"}}),
        "invalid write sequence number init mode: invalid");

    ASSERT_OK_AND_ASSIGN(CoreOptions invalid_strategy,
                         CoreOptions::FromMap({{"fields.f0.nested-key-null-strategy", "invalid"}}));
    ASSERT_NOK_WITH_MSG(invalid_strategy.FieldNestedUpdateAggNestedKeyNullStrategy("f0"),
                        "supported values are merge, ignore and error");
    ASSERT_OK_AND_ASSIGN(CoreOptions negative_limit,
                         CoreOptions::FromMap({{"fields.f0.count-limit", "-1"}}));
    ASSERT_NOK_WITH_MSG(negative_limit.FieldNestedUpdateAggCountLimit("f0"),
                        "must not be negative");
}

TEST(CoreOptionsTest, TestReadPreparationWindow) {
    for (int32_t window : {1, std::numeric_limits<int32_t>::max()}) {
        SCOPED_TRACE(window);
        ASSERT_OK_AND_ASSIGN(
            CoreOptions options,
            CoreOptions::FromMap({{Options::READ_PREPARATION_WINDOW, std::to_string(window)}}));
        ASSERT_EQ(window, options.GetReadPreparationWindow());
    }
    for (const std::string value : {"0", "-1", "-2147483648"}) {
        SCOPED_TRACE(value);
        ASSERT_NOK_WITH_MSG(CoreOptions::FromMap({{Options::READ_PREPARATION_WINDOW, value}}),
                            "read.preparation-window must be positive");
    }
    for (const std::string value : {"invalid", "1.5", "2147483648"}) {
        SCOPED_TRACE(value);
        ASSERT_NOK_WITH_MSG(CoreOptions::FromMap({{Options::READ_PREPARATION_WINDOW, value}}),
                            "Invalid Config [read.preparation-window:");
    }
}

TEST(CoreOptionsTest, TestRejectBranchLeavingTableRoot) {
    // Both branch options name a directory under the table root, so a value that is not a single
    // path component is rejected before it can be joined into a path.
    ASSERT_NOK_WITH_MSG(CoreOptions::FromMap({{Options::BRANCH, "rt/../../../../../outside"}}),
                        "branch name cannot contain path separators");
    ASSERT_NOK_WITH_MSG(CoreOptions::FromMap({{Options::BRANCH, ".."}}),
                        "branch name cannot be '.' or '..'");
    ASSERT_NOK_WITH_MSG(
        CoreOptions::FromMap({{Options::SCAN_FALLBACK_BRANCH, "rt/../../../../../outside"}}),
        "branch name cannot contain path separators");

    // An empty branch selects the main branch and stays accepted.
    ASSERT_OK(CoreOptions::FromMap({{Options::BRANCH, ""}}));
    ASSERT_OK(CoreOptions::FromMap({{Options::BRANCH, "rt"}}));
    ASSERT_OK(CoreOptions::FromMap({{Options::SCAN_FALLBACK_BRANCH, "rt"}}));
}

TEST(CoreOptionsTest, TestNestedKeyNullStrategyIsCaseInsensitive) {
    const std::vector<std::pair<std::string, CoreOptions::NestedKeyNullStrategy>> cases = {
        {"MERGE", CoreOptions::NestedKeyNullStrategy::MERGE},
        {"Merge", CoreOptions::NestedKeyNullStrategy::MERGE},
        {"IGNORE", CoreOptions::NestedKeyNullStrategy::IGNORE},
        {"Ignore", CoreOptions::NestedKeyNullStrategy::IGNORE},
        {"ERROR", CoreOptions::NestedKeyNullStrategy::ERROR},
        {"eRrOr", CoreOptions::NestedKeyNullStrategy::ERROR},
    };
    for (const auto& [value, expected] : cases) {
        ASSERT_OK_AND_ASSIGN(CoreOptions core_options,
                             CoreOptions::FromMap({{"fields.f0.nested-key-null-strategy", value}}));
        ASSERT_EQ(expected, core_options.FieldNestedUpdateAggNestedKeyNullStrategy("f0").value())
            << "value: " << value;
    }

    // The rejection message keeps the value exactly as the user wrote it.
    ASSERT_OK_AND_ASSIGN(CoreOptions invalid,
                         CoreOptions::FromMap({{"fields.f0.nested-key-null-strategy", "InVaLid"}}));
    ASSERT_NOK_WITH_MSG(invalid.FieldNestedUpdateAggNestedKeyNullStrategy("f0"),
                        "nested-key-null-strategy: InVaLid");

    // An absent option keeps the default, but an explicitly empty one is a config error: the
    // std::string overload of StringToValue passes "" through, so it reaches the strategy match.
    ASSERT_OK_AND_ASSIGN(CoreOptions absent, CoreOptions::FromMap({}));
    ASSERT_EQ(CoreOptions::NestedKeyNullStrategy::MERGE,
              absent.FieldNestedUpdateAggNestedKeyNullStrategy("f0").value());
    ASSERT_OK_AND_ASSIGN(CoreOptions empty,
                         CoreOptions::FromMap({{"fields.f0.nested-key-null-strategy", ""}}));
    ASSERT_NOK_WITH_MSG(empty.FieldNestedUpdateAggNestedKeyNullStrategy("f0"),
                        "supported values are merge, ignore and error");
}

TEST(CoreOptionsTest, TestLookupCompactMaxIntervalComputedValue) {
    std::map<std::string, std::string> options = {
        {Options::NUM_SORTED_RUNS_COMPACTION_TRIGGER, "11"},
        {Options::LOOKUP_COMPACT_MAX_INTERVAL, "13"},
    };
    ASSERT_OK_AND_ASSIGN(CoreOptions core_options, CoreOptions::FromMap(options));
    ASSERT_EQ(13, core_options.GetLookupCompactMaxInterval());
}

TEST(CoreOptionsTest, TestFormatTableOptions) {
    // A format table reads these through `CoreOptions` like every other option, so their defaults
    // are asserted here rather than a second time in the format table tests.
    {
        ASSERT_OK_AND_ASSIGN(CoreOptions core_options, CoreOptions::FromMap({}));
        ASSERT_FALSE(core_options.FileSuffixIncludeCompression());
        ASSERT_FALSE(core_options.FormatTablePartitionOnlyValueInPath());
        ASSERT_FALSE(core_options.MetastorePartitionedTable());
    }
    {
        ASSERT_OK_AND_ASSIGN(
            CoreOptions core_options,
            CoreOptions::FromMap({{Options::FILE_SUFFIX_INCLUDE_COMPRESSION, "true"},
                                  {Options::FORMAT_TABLE_PARTITION_PATH_ONLY_VALUE, "true"},
                                  {Options::METASTORE_PARTITIONED_TABLE, "true"}}));
        ASSERT_TRUE(core_options.FileSuffixIncludeCompression());
        ASSERT_TRUE(core_options.FormatTablePartitionOnlyValueInPath());
        ASSERT_TRUE(core_options.MetastorePartitionedTable());
    }
}

TEST(CoreOptionsTest, TestFormatTableFileCompression) {
    // One chain, in the order the rest of the paimon ecosystem resolves it: `file.compression`,
    // then `format-table.file.compression`, then the bare `compression` key an engine's own
    // writer reads, then what the format itself writes.
    {
        ASSERT_OK_AND_ASSIGN(CoreOptions core_options,
                             CoreOptions::FromMap({{Options::FILE_COMPRESSION, "lz4"},
                                                   {Options::FORMAT_TABLE_FILE_COMPRESSION, "none"},
                                                   {"compression", "zstd"}}));
        ASSERT_EQ(core_options.FormatTableFileCompression(), "lz4");
    }
    {
        ASSERT_OK_AND_ASSIGN(CoreOptions core_options,
                             CoreOptions::FromMap({{Options::FORMAT_TABLE_FILE_COMPRESSION, "lz4"},
                                                   {"compression", "zstd"}}));
        ASSERT_EQ(core_options.FormatTableFileCompression(), "lz4");
    }
    {
        ASSERT_OK_AND_ASSIGN(CoreOptions core_options,
                             CoreOptions::FromMap({{"compression", "lz4"}}));
        ASSERT_EQ(core_options.FormatTableFileCompression(), "lz4");
    }
    // Left to the format: parquet writes snappy, orc zstd. This differs from
    // `GetFileCompression()`, a managed table's `file.compression`, which defaults to zstd.
    {
        ASSERT_OK_AND_ASSIGN(CoreOptions core_options, CoreOptions::FromMap({}));
        ASSERT_EQ(core_options.FormatTableFileCompression(), "snappy");
        ASSERT_EQ(core_options.GetFileCompression(), "zstd");
    }
    {
        ASSERT_OK_AND_ASSIGN(CoreOptions core_options,
                             CoreOptions::FromMap({{Options::FILE_FORMAT, "orc"}}));
        ASSERT_EQ(core_options.FormatTableFileCompression(), "zstd");
    }
}

TEST(CoreOptionsTest, TestDynamicPartitionOverwriteOption) {
    {
        ASSERT_OK_AND_ASSIGN(CoreOptions core_options, CoreOptions::FromMap({}));
        ASSERT_TRUE(core_options.DynamicPartitionOverwrite());
    }

    {
        ASSERT_OK_AND_ASSIGN(
            CoreOptions core_options,
            CoreOptions::FromMap({{Options::DYNAMIC_PARTITION_OVERWRITE, "false"}}));
        ASSERT_FALSE(core_options.DynamicPartitionOverwrite());
    }

    {
        ASSERT_OK_AND_ASSIGN(
            CoreOptions core_options,
            CoreOptions::FromMap({{Options::DYNAMIC_PARTITION_OVERWRITE, "true"}}));
        ASSERT_TRUE(core_options.DynamicPartitionOverwrite());
    }
}

TEST(CoreOptionsTest, TestDynamicBucketOptions) {
    {
        ASSERT_OK_AND_ASSIGN(CoreOptions core_options, CoreOptions::FromMap({}));
        ASSERT_EQ(core_options.GetDynamicBucketTargetRowNum(), 2000000L);
        ASSERT_EQ(core_options.GetDynamicBucketMaxBuckets(), -1);
        ASSERT_FALSE(core_options.GetDynamicBucketInitialBuckets().has_value());
        ASSERT_FALSE(core_options.GetDynamicBucketAssignerParallelism().has_value());
    }
    {
        ASSERT_OK_AND_ASSIGN(CoreOptions core_options,
                             CoreOptions::FromMap({
                                 {Options::DYNAMIC_BUCKET_TARGET_ROW_NUM, "128"},
                                 {Options::DYNAMIC_BUCKET_MAX_BUCKETS, "16"},
                                 {Options::DYNAMIC_BUCKET_INITIAL_BUCKETS, "50000"},
                                 {Options::DYNAMIC_BUCKET_ASSIGNER_PARALLELISM, "2"},
                             }));
        ASSERT_EQ(core_options.GetDynamicBucketTargetRowNum(), 128L);
        ASSERT_EQ(core_options.GetDynamicBucketMaxBuckets(), 16);
        ASSERT_EQ(core_options.GetDynamicBucketInitialBuckets(), 50000);
        ASSERT_EQ(core_options.GetDynamicBucketAssignerParallelism(), 2);
    }
    auto arrow_schema = arrow::schema({arrow::field("id", arrow::int32(), /*nullable=*/false)});
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<TableSchema> append_schema,
                         TableSchema::Create(/*schema_id=*/0, arrow_schema, /*partition_keys=*/{},
                                             /*primary_keys=*/{}, /*options=*/{}));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<TableSchema> pk_schema,
                         TableSchema::Create(/*schema_id=*/0, arrow_schema, /*partition_keys=*/{},
                                             /*primary_keys=*/{"id"}, /*options=*/{}));
    auto from_pk_map = [&pk_schema](const std::map<std::string, std::string>& opts) {
        return CoreOptions::FromMap(opts, /*specified_file_system=*/nullptr,
                                    /*fs_scheme_to_identifier_map=*/{}, pk_schema.get());
    };
    ASSERT_NOK_WITH_MSG(from_pk_map({{Options::DYNAMIC_BUCKET_TARGET_ROW_NUM, "0"}}),
                        "dynamic-bucket.target-row-num");
    ASSERT_NOK_WITH_MSG(from_pk_map({{Options::DYNAMIC_BUCKET_TARGET_ROW_NUM, "-1"}}),
                        "dynamic-bucket.target-row-num");
    ASSERT_NOK_WITH_MSG(from_pk_map({{Options::DYNAMIC_BUCKET_MAX_BUCKETS, "0"}}),
                        "dynamic-bucket.max-buckets");
    ASSERT_NOK_WITH_MSG(from_pk_map({{Options::DYNAMIC_BUCKET_MAX_BUCKETS, "-2"}}),
                        "dynamic-bucket.max-buckets");
    ASSERT_NOK_WITH_MSG(from_pk_map({{Options::DYNAMIC_BUCKET_MAX_BUCKETS, "32769"}}),
                        "dynamic-bucket.max-buckets");
    ASSERT_OK_AND_ASSIGN(CoreOptions max_bucket_boundary,
                         from_pk_map({{Options::DYNAMIC_BUCKET_MAX_BUCKETS, "32768"}}));
    ASSERT_EQ(max_bucket_boundary.GetDynamicBucketMaxBuckets(), 32768);
    ASSERT_NOK_WITH_MSG(from_pk_map({{Options::DYNAMIC_BUCKET_INITIAL_BUCKETS, "0"}}),
                        "dynamic-bucket.initial-buckets");
    ASSERT_NOK_WITH_MSG(from_pk_map({{Options::DYNAMIC_BUCKET_ASSIGNER_PARALLELISM, "0"}}),
                        "dynamic-bucket.assigner-parallelism");

    const std::map<std::string, std::string> out_of_range_dynamic = {
        {Options::DYNAMIC_BUCKET_TARGET_ROW_NUM, "0"},
        {Options::DYNAMIC_BUCKET_MAX_BUCKETS, "0"},
        {Options::DYNAMIC_BUCKET_INITIAL_BUCKETS, "0"},
        {Options::DYNAMIC_BUCKET_ASSIGNER_PARALLELISM, "0"},
    };
    ASSERT_OK(CoreOptions::FromMap(out_of_range_dynamic));
    ASSERT_OK(CoreOptions::FromMap(out_of_range_dynamic, /*specified_file_system=*/nullptr,
                                   /*fs_scheme_to_identifier_map=*/{}, append_schema.get()));
    std::map<std::string, std::string> fixed_bucket_opts = out_of_range_dynamic;
    fixed_bucket_opts[Options::BUCKET] = "2";
    ASSERT_OK(from_pk_map(fixed_bucket_opts));
    ASSERT_OK(CoreOptions::FromMap(fixed_bucket_opts));
    std::map<std::string, std::string> postpone_bucket_opts = out_of_range_dynamic;
    postpone_bucket_opts[Options::BUCKET] = "-2";
    ASSERT_OK(from_pk_map(postpone_bucket_opts));
    ASSERT_NOK_WITH_MSG(from_pk_map(out_of_range_dynamic), "dynamic-bucket.target-row-num");
    ASSERT_NOK_WITH_MSG(
        CoreOptions::FromMap({{Options::BUCKET, "2"}, {Options::DYNAMIC_BUCKET_MAX_BUCKETS, "bad"}},
                             /*specified_file_system=*/nullptr, /*fs_scheme_to_identifier_map=*/{},
                             pk_schema.get()),
        "dynamic-bucket.max-buckets");
    auto cross_part_arrow = arrow::schema({arrow::field("pt", arrow::int32(), /*nullable=*/false),
                                           arrow::field("id", arrow::int32(), /*nullable=*/false)});
    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<TableSchema> key_dynamic_schema,
        TableSchema::Create(/*schema_id=*/0, cross_part_arrow, /*partition_keys=*/{"pt"},
                            /*primary_keys=*/{"id"}, /*options=*/{}));
    ASSERT_NOK_WITH_MSG(
        CoreOptions::FromMap({{Options::DYNAMIC_BUCKET_MAX_BUCKETS, "0"}},
                             /*specified_file_system=*/nullptr, /*fs_scheme_to_identifier_map=*/{},
                             key_dynamic_schema.get()),
        "dynamic-bucket.max-buckets");
}

TEST(CoreOptionsTest, TestNumSortedRunsStopTriggerFloorAndDefault) {
    {
        std::map<std::string, std::string> options = {
            {Options::NUM_SORTED_RUNS_COMPACTION_TRIGGER, "11"},
        };
        ASSERT_OK_AND_ASSIGN(CoreOptions core_options, CoreOptions::FromMap(options));
        ASSERT_EQ(14, core_options.GetNumSortedRunsStopTrigger());
    }

    {
        std::map<std::string, std::string> options = {
            {Options::NUM_SORTED_RUNS_COMPACTION_TRIGGER, "11"},
            {Options::NUM_SORTED_RUNS_STOP_TRIGGER, "7"},
        };
        ASSERT_OK_AND_ASSIGN(CoreOptions core_options, CoreOptions::FromMap(options));
        ASSERT_EQ(11, core_options.GetNumSortedRunsStopTrigger());
    }
}

TEST(CoreOptionsTest, TestLookupStrategy) {
    {
        ASSERT_OK_AND_ASSIGN(CoreOptions core_options, CoreOptions::FromMap({}));
        auto strategy = core_options.GetLookupStrategy();
        ASSERT_FALSE(strategy.is_first_row);
        ASSERT_FALSE(strategy.produce_changelog);
        ASSERT_FALSE(strategy.deletion_vector);
        ASSERT_FALSE(strategy.need_lookup);
    }
    {
        std::map<std::string, std::string> options = {
            {Options::MERGE_ENGINE, "first-row"},
            {Options::CHANGELOG_PRODUCER, "lookup"},
            {Options::DELETION_VECTORS_ENABLED, "true"},
            {Options::FORCE_LOOKUP, "true"},
        };
        ASSERT_OK_AND_ASSIGN(CoreOptions core_options, CoreOptions::FromMap(options));
        auto strategy = core_options.GetLookupStrategy();
        ASSERT_TRUE(strategy.is_first_row);
        ASSERT_TRUE(strategy.produce_changelog);
        ASSERT_TRUE(strategy.deletion_vector);
        ASSERT_TRUE(strategy.need_lookup);
    }
}

TEST(CoreOptionsTest, TestPrepareCommitWaitCompaction) {
    {
        std::map<std::string, std::string> options = {
            {Options::FORCE_LOOKUP, "true"},
            {Options::LOOKUP_WAIT, "false"},
        };
        ASSERT_OK_AND_ASSIGN(CoreOptions core_options, CoreOptions::FromMap(options));
        ASSERT_TRUE(core_options.NeedLookup());
        ASSERT_FALSE(core_options.PrepareCommitWaitCompaction());
    }

    {
        std::map<std::string, std::string> options = {
            {Options::FORCE_LOOKUP, "true"},
            {Options::LOOKUP_WAIT, "true"},
        };
        ASSERT_OK_AND_ASSIGN(CoreOptions core_options, CoreOptions::FromMap(options));
        ASSERT_TRUE(core_options.NeedLookup());
        ASSERT_TRUE(core_options.PrepareCommitWaitCompaction());
    }

    {
        std::map<std::string, std::string> options = {
            {Options::LOOKUP_WAIT, "true"},
        };
        ASSERT_OK_AND_ASSIGN(CoreOptions core_options, CoreOptions::FromMap(options));
        ASSERT_FALSE(core_options.NeedLookup());
        ASSERT_FALSE(core_options.PrepareCommitWaitCompaction());
    }
}

TEST(CoreOptionsTest, TestInvalidFileFormatPerLevel) {
    ASSERT_NOK_WITH_MSG(CoreOptions::FromMap({{Options::FILE_FORMAT_PER_LEVEL, "0:AVRO:parquet"}}),
                        "fail to parse key file.format.per.level, value 0:AVRO:parquet");
    ASSERT_NOK_WITH_MSG(CoreOptions::FromMap({{Options::FILE_FORMAT_PER_LEVEL, "aaa:avro"}}),
                        "fail to parse level aaa from string to int in file.format.per.level");
}

TEST(CoreOptionsTest, TestInvalidFileCompressionPerLevel) {
    ASSERT_NOK_WITH_MSG(CoreOptions::FromMap({{Options::FILE_COMPRESSION_PER_LEVEL, "0:lz4:zstd"}}),
                        "fail to parse key file.compression.per.level, value 0:lz4:zstd");
    ASSERT_NOK_WITH_MSG(CoreOptions::FromMap({{Options::FILE_COMPRESSION_PER_LEVEL, "abc:lz4"}}),
                        "fail to parse level abc from string to int in file.compression.per.level");
}

TEST(CoreOptionsTest, TestCreateExternalPath) {
    std::map<std::string, std::string> options = {
        {Options::DATA_FILE_EXTERNAL_PATHS,
         " FILE:///tmp/index1 ,FILE:///tmp/index2,FILE:///tmp/index3,,"},
        {Options::DATA_FILE_EXTERNAL_PATHS_STRATEGY, "round-robin"},
    };
    ASSERT_OK_AND_ASSIGN(CoreOptions core_options, CoreOptions::FromMap(options));
    ASSERT_OK_AND_ASSIGN(std::vector<std::string> external_paths,
                         core_options.CreateExternalPaths());
    ASSERT_EQ("file:/tmp/index1", external_paths[0]);
    ASSERT_EQ("file:/tmp/index2", external_paths[1]);
    ASSERT_EQ("file:/tmp/index3", external_paths[2]);
}

TEST(CoreOptionsTest, TestInvalidCreateExternalPath) {
    {
        std::map<std::string, std::string> options = {
            {Options::DATA_FILE_EXTERNAL_PATHS,
             "/tmp/index1,FILE:///tmp/index2,FILE:///tmp/index3, "},
            {Options::DATA_FILE_EXTERNAL_PATHS_STRATEGY, "round-robin"},
        };
        ASSERT_OK_AND_ASSIGN(CoreOptions core_options, CoreOptions::FromMap(options));
        ASSERT_NOK_WITH_MSG(core_options.CreateExternalPaths(),
                            "scheme is null, path is /tmp/index1");
    }
    {
        std::map<std::string, std::string> options = {
            {Options::DATA_FILE_EXTERNAL_PATHS, "FILE:///tmp/index"},
            {Options::DATA_FILE_EXTERNAL_PATHS_STRATEGY, "specific-fs"},
        };
        ASSERT_OK_AND_ASSIGN(CoreOptions core_options, CoreOptions::FromMap(options));
        ASSERT_NOK_WITH_MSG(core_options.CreateExternalPaths(),
                            "do not support specific-fs external path strategy for now");
    }
    {
        std::map<std::string, std::string> options = {
            {Options::DATA_FILE_EXTERNAL_PATHS, ","},
            {Options::DATA_FILE_EXTERNAL_PATHS_STRATEGY, "round-robin"},
        };
        ASSERT_OK_AND_ASSIGN(CoreOptions core_options, CoreOptions::FromMap(options));
        ASSERT_NOK_WITH_MSG(core_options.CreateExternalPaths(), "external paths is empty");
    }
}

TEST(CoreOptionsTest, TestCreateGlobalIndexExternalPaths) {
    std::map<std::string, std::string> options = {
        {Options::GLOBAL_INDEX_EXTERNAL_PATH, " FILE:///tmp/index1"},
    };
    ASSERT_OK_AND_ASSIGN(CoreOptions core_options, CoreOptions::FromMap(options));
    ASSERT_OK_AND_ASSIGN(std::vector<std::string> external_paths,
                         core_options.CreateGlobalIndexExternalPaths());
    ASSERT_EQ(std::vector<std::string>({"file:/tmp/index1"}), external_paths);
}

TEST(CoreOptionsTest, GlobalIndexExternalPathsList) {
    for (const std::string value :
         {"FILE:///a, FILE:///b", " FILE:///a/ , FILE:///b/ ", "FILE:///a,FILE:///b,",
          "FILE:///a,FILE:///b,,", ",FILE:///a,FILE:///b", "FILE:///a,,FILE:///b",
          ",FILE:///a,,FILE:///b,"}) {
        ASSERT_OK_AND_ASSIGN(CoreOptions options,
                             CoreOptions::FromMap({{Options::GLOBAL_INDEX_EXTERNAL_PATHS, value}}));
        ASSERT_OK_AND_ASSIGN(std::vector<std::string> paths,
                             options.CreateGlobalIndexExternalPaths());
        ASSERT_EQ(paths, std::vector<std::string>({"file:/a", "file:/b"}));
    }
    for (const std::string value :
         {"FILE:///a", " FILE:///a/ ", ",FILE:///a", "FILE:///a,", ",,FILE:///a,,"}) {
        ASSERT_OK_AND_ASSIGN(CoreOptions options,
                             CoreOptions::FromMap({{Options::GLOBAL_INDEX_EXTERNAL_PATHS, value}}));
        ASSERT_OK_AND_ASSIGN(std::vector<std::string> paths,
                             options.CreateGlobalIndexExternalPaths());
        ASSERT_EQ(paths, std::vector<std::string>({"file:/a"}));
    }
    for (const std::string value : {",", ",,", " ", "a", " ,FILE:///a", "FILE:///a, ",
                                    "FILE:///a,/b", "FILE:///a, ,FILE:///b"}) {
        ASSERT_OK_AND_ASSIGN(CoreOptions options,
                             CoreOptions::FromMap({{Options::GLOBAL_INDEX_EXTERNAL_PATHS, value}}));
        ASSERT_NOK(options.CreateGlobalIndexExternalPaths());
    }
    ASSERT_OK_AND_ASSIGN(CoreOptions options, CoreOptions::FromMap({}));
    ASSERT_OK_AND_ASSIGN(std::vector<std::string> paths, options.CreateGlobalIndexExternalPaths());
    ASSERT_TRUE(paths.empty());
    ASSERT_OK_AND_ASSIGN(options,
                         CoreOptions::FromMap({{Options::GLOBAL_INDEX_EXTERNAL_PATHS, ""}}));
    ASSERT_OK_AND_ASSIGN(paths, options.CreateGlobalIndexExternalPaths());
    ASSERT_TRUE(paths.empty());
}

TEST(CoreOptionsTest, LegacyGlobalIndexExternalPath) {
    for (const auto& [value, expected] :
         std::map<std::string, std::string>{{"FILE:///a", "file:/a"},
                                            {" FILE:///a/ ", "file:/a"},
                                            {"FILE:///index,archive", "file:/index,archive"},
                                            {"FILE:///a,", "file:/a,"},
                                            {"FILE:///a,,", "file:/a,,"}}) {
        ASSERT_OK_AND_ASSIGN(CoreOptions options,
                             CoreOptions::FromMap({{Options::GLOBAL_INDEX_EXTERNAL_PATH, value}}));
        ASSERT_OK_AND_ASSIGN(std::optional<std::string> path,
                             options.CreateGlobalIndexExternalPath());
        ASSERT_EQ(path, expected);
        ASSERT_OK_AND_ASSIGN(std::vector<std::string> paths,
                             options.CreateGlobalIndexExternalPaths());
        ASSERT_EQ(paths, std::vector<std::string>({expected}));
    }
    for (const std::string value : {" ", "a", "/index", ",", ",,"}) {
        ASSERT_OK_AND_ASSIGN(CoreOptions options,
                             CoreOptions::FromMap({{Options::GLOBAL_INDEX_EXTERNAL_PATH, value}}));
        ASSERT_NOK(options.CreateGlobalIndexExternalPath());
        ASSERT_NOK(options.CreateGlobalIndexExternalPaths());
    }
}

TEST(CoreOptionsTest, GlobalIndexExternalPathsPrecedence) {
    for (const std::string legacy : {"FILE:///index,archive", "/invalid-legacy-root"}) {
        std::map<std::string, std::string> raw_options = {
            {Options::GLOBAL_INDEX_EXTERNAL_PATH, legacy},
            {Options::GLOBAL_INDEX_EXTERNAL_PATHS, "FILE:///a,FILE:///b"},
            {Options::DATA_FILE_EXTERNAL_PATHS_STRATEGY, "round-robin"},
            {Options::DATA_FILE_EXTERNAL_PATHS_WEIGHTS, "1,99"}};
        ASSERT_OK_AND_ASSIGN(CoreOptions options, CoreOptions::FromMap(raw_options));
        ASSERT_OK_AND_ASSIGN(std::vector<std::string> paths,
                             options.CreateGlobalIndexExternalPaths());
        ASSERT_EQ(paths, std::vector<std::string>({"file:/a", "file:/b"}));
        raw_options[Options::GLOBAL_INDEX_EXTERNAL_PATHS] = "";
        ASSERT_OK_AND_ASSIGN(options, CoreOptions::FromMap(raw_options));
        ASSERT_OK_AND_ASSIGN(paths, options.CreateGlobalIndexExternalPaths());
        ASSERT_TRUE(paths.empty());
        raw_options[Options::GLOBAL_INDEX_EXTERNAL_PATHS] = "FILE:///a,/b";
        ASSERT_OK_AND_ASSIGN(options, CoreOptions::FromMap(raw_options));
        ASSERT_NOK(options.CreateGlobalIndexExternalPaths());
    }
}

TEST(CoreOptionsTest, ExternalPathWeights) {
    for (const std::string value : {"1, 3", "1,3,", "+1,3,,", "1,,3", ",1,3", "1,,3,"}) {
        ASSERT_OK_AND_ASSIGN(
            CoreOptions options,
            CoreOptions::FromMap({{Options::DATA_FILE_EXTERNAL_PATHS, "FILE:///a,FILE:///b"},
                                  {Options::DATA_FILE_EXTERNAL_PATHS_STRATEGY, "weight-robin"},
                                  {Options::DATA_FILE_EXTERNAL_PATHS_WEIGHTS, value}}));
        ASSERT_EQ(options.GetExternalPathStrategy(), ExternalPathStrategy::WEIGHTED);
        ASSERT_OK_AND_ASSIGN(std::vector<int32_t> weights, options.GetExternalPathWeights());
        ASSERT_EQ(weights, std::vector<int32_t>({1, 3}));
    }
    for (const std::string value : {"0", "-1", " ", "1, ,", "2147483648", "1.5", "abc"}) {
        ASSERT_OK_AND_ASSIGN(
            CoreOptions options,
            CoreOptions::FromMap({{Options::DATA_FILE_EXTERNAL_PATHS, "FILE:///a,FILE:///b"},
                                  {Options::DATA_FILE_EXTERNAL_PATHS_STRATEGY, "weight-robin"},
                                  {Options::DATA_FILE_EXTERNAL_PATHS_WEIGHTS, value}}));
        ASSERT_NOK_WITH_MSG(options.GetExternalPathWeights(),
                            "External path weight must be a positive integer:");
    }
    for (const std::string value : {"", ",", ",,"}) {
        ASSERT_OK_AND_ASSIGN(
            CoreOptions options,
            CoreOptions::FromMap({{Options::DATA_FILE_EXTERNAL_PATHS, "FILE:///a,FILE:///b"},
                                  {Options::DATA_FILE_EXTERNAL_PATHS_STRATEGY, "weight-robin"},
                                  {Options::DATA_FILE_EXTERNAL_PATHS_WEIGHTS, value}}));
        ASSERT_OK_AND_ASSIGN(std::vector<int32_t> weights, options.GetExternalPathWeights());
        ASSERT_TRUE(weights.empty());
    }
    ASSERT_OK_AND_ASSIGN(
        CoreOptions options,
        CoreOptions::FromMap({{Options::DATA_FILE_EXTERNAL_PATHS, "FILE:///a,FILE:///b"},
                              {Options::DATA_FILE_EXTERNAL_PATHS_STRATEGY, "weight-robin"}}));
    ASSERT_OK_AND_ASSIGN(std::vector<int32_t> weights, options.GetExternalPathWeights());
    ASSERT_TRUE(weights.empty());
}

TEST(CoreOptionsTest, ExternalPathWeightsIgnoredForOtherStrategies) {
    for (const std::string strategy : {"none", "round-robin"}) {
        for (const std::string value : {"1,99", "1", "1,2,3", "0", "abc"}) {
            ASSERT_OK_AND_ASSIGN(
                CoreOptions options,
                CoreOptions::FromMap({{Options::DATA_FILE_EXTERNAL_PATHS, "FILE:///a,FILE:///b"},
                                      {Options::DATA_FILE_EXTERNAL_PATHS_STRATEGY, strategy},
                                      {Options::DATA_FILE_EXTERNAL_PATHS_WEIGHTS, value}}));
            ASSERT_OK_AND_ASSIGN(std::vector<int32_t> weights, options.GetExternalPathWeights());
            ASSERT_TRUE(weights.empty()) << strategy << ": " << value;
        }
    }
}

TEST(CoreOptionsTest, TestInvalidCreateGlobalIndexExternalPaths) {
    std::map<std::string, std::string> options = {
        {Options::GLOBAL_INDEX_EXTERNAL_PATH, "/tmp/index1"},
    };
    ASSERT_OK_AND_ASSIGN(CoreOptions core_options, CoreOptions::FromMap(options));
    ASSERT_NOK_WITH_MSG(core_options.CreateGlobalIndexExternalPaths(),
                        "scheme is null, path is /tmp/index1");
}

TEST(CoreOptionsTest, TestFileSystem) {
    {
        auto mock_fs = std::make_shared<MockFileSystem>();
        ASSERT_OK_AND_ASSIGN(CoreOptions core_options,
                             CoreOptions::FromMap({},
                                                  /*specified_file_system=*/mock_fs));
        auto fs = core_options.GetFileSystem();
        ASSERT_TRUE(std::dynamic_pointer_cast<MockFileSystem>(fs));
    }
    {
        ASSERT_OK_AND_ASSIGN(CoreOptions core_options,
                             CoreOptions::FromMap({},
                                                  /*specified_file_system=*/nullptr));
        auto fs = core_options.GetFileSystem();
        auto typed_fs = std::dynamic_pointer_cast<ResolvingFileSystem>(fs);
        ASSERT_TRUE(typed_fs);
        ASSERT_TRUE(std::dynamic_pointer_cast<LocalFileSystem>(
            typed_fs->GetRealFileSystem("/tmp").value_or(nullptr)));
    }
    {
        ASSERT_OK_AND_ASSIGN(
            CoreOptions core_options,
            CoreOptions::FromMap(
                {}, /*specified_file_system=*/nullptr,
                /*fs_scheme_to_identifier_map=*/{{"hdfs", "mock_fs"}, {"oss", "local"}}));
        auto fs = core_options.GetFileSystem();
        auto typed_fs = std::dynamic_pointer_cast<ResolvingFileSystem>(fs);
        ASSERT_TRUE(typed_fs);
        ASSERT_TRUE(std::dynamic_pointer_cast<LocalFileSystem>(
            typed_fs->GetRealFileSystem("/tmp").value_or(nullptr)));
        ASSERT_TRUE(std::dynamic_pointer_cast<MockFileSystem>(
            typed_fs->GetRealFileSystem("hdfs:///tmp/").value_or(nullptr)));
        ASSERT_TRUE(std::dynamic_pointer_cast<LocalFileSystem>(
            typed_fs->GetRealFileSystem("oss:///tmp/").value_or(nullptr)));
    }
}

TEST(CoreOptionsTest, TestNormalizeValueInCoreOption) {
    std::map<std::string, std::string> options = {
        {Options::SEQUENCE_FIELD_SORT_ORDER, "ASCENDING"},
        {Options::SORT_ENGINE, "MIN-heap"},
        {Options::MERGE_ENGINE, "first-ROW"},
        {Options::CHANGELOG_PRODUCER, "LOOKUP"},
        {Options::DATA_FILE_EXTERNAL_PATHS_STRATEGY, "ROUND-ROBIN"},
        {Options::LOOKUP_COMPACT, "GENTLE"},
        {Options::SCAN_MODE, "DEFAULT"},
        {Options::BUCKET_FUNCTION_TYPE, "MOD"},
    };
    ASSERT_OK_AND_ASSIGN(CoreOptions core_options, CoreOptions::FromMap(options));

    ASSERT_EQ(StartupMode::LatestFull(), core_options.GetStartupMode());
    ASSERT_EQ(ExternalPathStrategy::ROUND_ROBIN, core_options.GetExternalPathStrategy());
    ASSERT_EQ(ChangelogProducer::LOOKUP, core_options.GetChangelogProducer());
    ASSERT_EQ(MergeEngine::FIRST_ROW, core_options.GetMergeEngine());
    ASSERT_EQ(SortEngine::MIN_HEAP, core_options.GetSortEngine());
    ASSERT_EQ(LookupCompactMode::GENTLE, core_options.GetLookupCompactMode());
    ASSERT_EQ(SortOrder::ASCENDING, core_options.GetSequenceFieldSortOrder());
    ASSERT_TRUE(core_options.SequenceFieldSortOrderIsAscending());
    ASSERT_EQ(BucketFunctionType::MOD, core_options.GetBucketFunctionType());
}

TEST(CoreOptionsTest, TestScanTimestampMillis) {
    ASSERT_OK_AND_ASSIGN(CoreOptions core_options,
                         CoreOptions::FromMap({{Options::SCAN_TIMESTAMP_MILLIS, "1721614515032"}}));
    ASSERT_EQ(1721614515032, core_options.GetScanTimestampMillis().value());
    ASSERT_EQ(StartupMode::FromTimestamp(), core_options.GetStartupMode());
}

TEST(CoreOptionsTest, TestRealtimeReadViewTtlMillis) {
    ASSERT_OK_AND_ASSIGN(CoreOptions core_options,
                         CoreOptions::FromMap({{Options::REALTIME_READ_VIEW_TTL, "1234 ms"}}));
    ASSERT_EQ(1234, core_options.GetRealtimeReadViewTtlMillis());
    ASSERT_NOK_WITH_MSG(CoreOptions::FromMap({{Options::REALTIME_READ_VIEW_TTL, "0 ms"}}),
                        "realtime.read-view-ttl must be positive");
}

TEST(CoreOptionsTest, TestRealtimeStoreStatisticsMode) {
    ASSERT_OK_AND_ASSIGN(CoreOptions full_options,
                         CoreOptions::FromMap({{Options::REALTIME_STORE_STATS_MODE, "full"}}));
    ASSERT_EQ(StatisticsMode::FULL, full_options.GetRealtimeStoreStatisticsMode());

    ASSERT_OK_AND_ASSIGN(CoreOptions none_options,
                         CoreOptions::FromMap({{Options::REALTIME_STORE_STATS_MODE, "none"}}));
    ASSERT_EQ(StatisticsMode::NONE, none_options.GetRealtimeStoreStatisticsMode());

    ASSERT_NOK_WITH_MSG(CoreOptions::FromMap({{Options::REALTIME_STORE_STATS_MODE, "invalid"}}),
                        "realtime.store.stats-mode must be 'none' or 'full'");
}

TEST(CoreOptionsTest, TestScanTimestampMillisExplicitMode) {
    ASSERT_OK_AND_ASSIGN(CoreOptions core_options,
                         CoreOptions::FromMap({{Options::SCAN_MODE, "from-timestamp"},
                                               {Options::SCAN_TIMESTAMP_MILLIS, "1721614515032"}}));
    ASSERT_EQ(StartupMode::FromTimestamp(), core_options.GetStartupMode());
    ASSERT_EQ(1721614515032, core_options.GetScanTimestampMillis().value());
}

TEST(CoreOptionsTest, TestScanTimestampMillisNotSet) {
    ASSERT_OK_AND_ASSIGN(CoreOptions core_options, CoreOptions::FromMap({}));
    ASSERT_EQ(std::nullopt, core_options.GetScanTimestampMillis());
    ASSERT_EQ(StartupMode::LatestFull(), core_options.GetStartupMode());
}

TEST(CoreOptionsTest, TestScanTimestampString) {
    TimezoneGuard tz_guard("Asia/Shanghai");
    ASSERT_OK_AND_ASSIGN(CoreOptions core_options,
                         CoreOptions::FromMap({{Options::SCAN_TIMESTAMP, "2023-06-01 00:00:00"}}));
    ASSERT_EQ(core_options.GetScanTimestampMillis().value(), 1685548800000);
    ASSERT_EQ(StartupMode::FromTimestamp(), core_options.GetStartupMode());
}

TEST(CoreOptionsTest, TestScanTimestampStringDateOnly) {
    ASSERT_OK_AND_ASSIGN(CoreOptions opts1,
                         CoreOptions::FromMap({{Options::SCAN_TIMESTAMP, "2023-06-01"}}));
    ASSERT_OK_AND_ASSIGN(CoreOptions opts2,
                         CoreOptions::FromMap({{Options::SCAN_TIMESTAMP, "2023-06-01 00:00:00"}}));
    ASSERT_EQ(opts1.GetScanTimestampMillis().value(), opts2.GetScanTimestampMillis().value());
}

TEST(CoreOptionsTest, TestScanTimestampMillisAndStringMutuallyExclusive) {
    ASSERT_NOK_WITH_MSG(CoreOptions::FromMap({{Options::SCAN_TIMESTAMP_MILLIS, "1721614515032"},
                                              {Options::SCAN_TIMESTAMP, "2023-06-01 00:00:00"}}),
                        "scan.timestamp-millis and scan.timestamp cannot be set at the same time");
}

TEST(CoreOptionsTest, TestScanTimestampInvalidString) {
    ASSERT_NOK(CoreOptions::FromMap({{Options::SCAN_TIMESTAMP, "not-a-date"}}));
}

TEST(CoreOptionsTest, TestOverflowProtection) {
    std::string max_val = std::to_string(std::numeric_limits<int32_t>::max());
    ASSERT_OK_AND_ASSIGN(
        CoreOptions options,
        CoreOptions::FromMap({{Options::NUM_SORTED_RUNS_COMPACTION_TRIGGER, max_val}}));

    ASSERT_EQ(options.GetNumSortedRunsStopTrigger(), std::numeric_limits<int32_t>::max());
    ASSERT_EQ(options.GetNumLevels(), std::numeric_limits<int32_t>::max());
    ASSERT_EQ(options.GetLookupCompactMaxInterval(), std::numeric_limits<int32_t>::max());
}

TEST(CoreOptionsTest, TestExplicitNumLevels) {
    ASSERT_OK_AND_ASSIGN(CoreOptions options, CoreOptions::FromMap({{Options::NUM_LEVELS, "10"}}));
    ASSERT_EQ(options.GetNumLevels(), 10);
}

TEST(CoreOptionsTest, TestParseChangelogProducer) {
    {
        ASSERT_OK_AND_ASSIGN(CoreOptions options,
                             CoreOptions::FromMap({{Options::CHANGELOG_PRODUCER, "none"}}));
        ASSERT_EQ(options.GetChangelogProducer(), ChangelogProducer::NONE);
    }
    {
        ASSERT_OK_AND_ASSIGN(CoreOptions options,
                             CoreOptions::FromMap({{Options::CHANGELOG_PRODUCER, "input"}}));
        ASSERT_EQ(options.GetChangelogProducer(), ChangelogProducer::INPUT);
    }
    {
        ASSERT_OK_AND_ASSIGN(
            CoreOptions options,
            CoreOptions::FromMap({{Options::CHANGELOG_PRODUCER, "full-compaction"}}));
        ASSERT_EQ(options.GetChangelogProducer(), ChangelogProducer::FULL_COMPACTION);
    }
    {
        ASSERT_OK_AND_ASSIGN(CoreOptions options,
                             CoreOptions::FromMap({{Options::CHANGELOG_PRODUCER, "lookup"}}));
        ASSERT_EQ(options.GetChangelogProducer(), ChangelogProducer::LOOKUP);
    }
    {
        // case insensitive
        ASSERT_OK_AND_ASSIGN(CoreOptions options,
                             CoreOptions::FromMap({{Options::CHANGELOG_PRODUCER, "LOOKUP"}}));
        ASSERT_EQ(options.GetChangelogProducer(), ChangelogProducer::LOOKUP);
    }
    ASSERT_NOK_WITH_MSG(CoreOptions::FromMap({{Options::CHANGELOG_PRODUCER, "invalid"}}),
                        "invalid changelog producer: invalid");
}

TEST(CoreOptionsTest, TestParseIndexSearchMode) {
    struct IndexFamily {
        std::string key;
        GlobalIndexSearchMode (CoreOptions::*get_search_mode)() const;
    };
    const std::vector<IndexFamily> families = {
        {Options::FULL_TEXT_INDEX_SEARCH_MODE, &CoreOptions::GetFullTextIndexSearchMode},
        {Options::SCALAR_INDEX_SEARCH_MODE, &CoreOptions::GetScalarIndexSearchMode},
        {Options::SCALAR_INDEX_PREFILTER_SEARCH_MODE,
         &CoreOptions::GetScalarIndexPrefilterSearchMode},
        {Options::VECTOR_INDEX_SEARCH_MODE, &CoreOptions::GetVectorIndexSearchMode}};
    for (const IndexFamily& family : families) {
        SCOPED_TRACE(family.key);
        auto search_mode = [&family](const std::map<std::string, std::string>& options)
            -> Result<GlobalIndexSearchMode> {
            PAIMON_ASSIGN_OR_RAISE(CoreOptions core_options, CoreOptions::FromMap(options));
            return (core_options.*family.get_search_mode)();
        };
        ASSERT_OK_AND_ASSIGN(GlobalIndexSearchMode mode, search_mode({}));
        ASSERT_EQ(mode, GlobalIndexSearchMode::FAST);
        ASSERT_OK_AND_ASSIGN(mode, search_mode({{Options::GLOBAL_INDEX_SEARCH_MODE, "full"}}));
        ASSERT_EQ(mode, GlobalIndexSearchMode::FULL);
        ASSERT_OK_AND_ASSIGN(mode, search_mode({{family.key, "DETAIL"}}));
        ASSERT_EQ(mode, GlobalIndexSearchMode::DETAIL);
        ASSERT_OK_AND_ASSIGN(
            mode, search_mode({{family.key, "fast"}, {Options::GLOBAL_INDEX_SEARCH_MODE, "full"}}));
        ASSERT_EQ(mode, GlobalIndexSearchMode::FAST);
        ASSERT_NOK_WITH_MSG(
            search_mode({{family.key, "invalid"}, {Options::GLOBAL_INDEX_SEARCH_MODE, "fast"}}),
            "invalid " + family.key + ": invalid");
        ASSERT_NOK_WITH_MSG(search_mode({{Options::GLOBAL_INDEX_SEARCH_MODE, "invalid"}}),
                            "invalid global-index.search-mode: invalid");
    }
    {
        ASSERT_OK_AND_ASSIGN(CoreOptions options,
                             CoreOptions::FromMap({{Options::SCALAR_INDEX_SEARCH_MODE, "full"}}));
        ASSERT_EQ(options.GetScalarIndexPrefilterSearchMode(), GlobalIndexSearchMode::FULL);
    }
    {
        ASSERT_OK_AND_ASSIGN(
            CoreOptions options,
            CoreOptions::FromMap({{Options::GLOBAL_INDEX_SEARCH_MODE, "detail"},
                                  {Options::SCALAR_INDEX_SEARCH_MODE, "full"},
                                  {Options::SCALAR_INDEX_PREFILTER_SEARCH_MODE, "fast"}}));
        ASSERT_EQ(options.GetScalarIndexSearchMode(), GlobalIndexSearchMode::FULL);
        ASSERT_EQ(options.GetScalarIndexPrefilterSearchMode(), GlobalIndexSearchMode::FAST);
    }
    {
        ASSERT_OK_AND_ASSIGN(
            CoreOptions options,
            CoreOptions::FromMap({{Options::SCALAR_INDEX_PREFILTER_SEARCH_MODE, "full"}}));
        ASSERT_EQ(options.GetScalarIndexSearchMode(), GlobalIndexSearchMode::FAST);
        ASSERT_EQ(options.GetScalarIndexPrefilterSearchMode(), GlobalIndexSearchMode::FULL);
    }
}

TEST(CoreOptionsTest, TestParseExternalPathStrategy) {
    {
        ASSERT_OK_AND_ASSIGN(
            CoreOptions options,
            CoreOptions::FromMap({{Options::DATA_FILE_EXTERNAL_PATHS_STRATEGY, "none"}}));
        ASSERT_EQ(options.GetExternalPathStrategy(), ExternalPathStrategy::NONE);
    }
    {
        ASSERT_OK_AND_ASSIGN(
            CoreOptions options,
            CoreOptions::FromMap({{Options::DATA_FILE_EXTERNAL_PATHS_STRATEGY, "specific-fs"}}));
        ASSERT_EQ(options.GetExternalPathStrategy(), ExternalPathStrategy::SPECIFIC_FS);
    }
    {
        ASSERT_OK_AND_ASSIGN(
            CoreOptions options,
            CoreOptions::FromMap({{Options::DATA_FILE_EXTERNAL_PATHS_STRATEGY, "round-robin"}}));
        ASSERT_EQ(options.GetExternalPathStrategy(), ExternalPathStrategy::ROUND_ROBIN);
    }
    {
        // case insensitive
        ASSERT_OK_AND_ASSIGN(
            CoreOptions options,
            CoreOptions::FromMap({{Options::DATA_FILE_EXTERNAL_PATHS_STRATEGY, "ROUND-ROBIN"}}));
        ASSERT_EQ(options.GetExternalPathStrategy(), ExternalPathStrategy::ROUND_ROBIN);
    }
    ASSERT_NOK_WITH_MSG(
        CoreOptions::FromMap({{Options::DATA_FILE_EXTERNAL_PATHS_STRATEGY, "invalid"}}),
        "invalid external path strategy: invalid");
}

TEST(CoreOptionsTest, TestCopyAssignmentOperator) {
    // Build a CoreOptions with non-default values
    std::map<std::string, std::string> options = {
        {Options::BUCKET, "3"},
        {Options::PAGE_SIZE, "128 kb"},
        {Options::TARGET_FILE_SIZE, "512MB"},
        {Options::TARGET_FILE_ROW_NUM, "4321"},
        {Options::FILE_FORMAT, "ORC"},
        {Options::FILE_COMPRESSION, "lz4"},
        {Options::FILE_COMPRESSION_ZSTD_LEVEL, "5"},
        {Options::PARTITION_DEFAULT_NAME, "foo"},
        {Options::MANIFEST_MERGE_MIN_COUNT, "2"},
        {Options::READ_BATCH_SIZE, "2048"},
        {Options::READ_PREPARATION_WINDOW, "8"},
        {Options::WRITE_BATCH_SIZE, "1234"},
        {Options::WRITE_BUFFER_SIZE, "16MB"},
        {Options::WRITE_BUFFER_SPILLABLE, "false"},
        {Options::COMMIT_FORCE_COMPACT, "true"},
        {Options::COMMIT_MAX_RETRIES, "20"},
        {Options::SEQUENCE_FIELD, "f1,f2"},
        {Options::MERGE_ENGINE, "first-row"},
        {Options::SORT_ENGINE, "min-heap"},
        {Options::CHANGELOG_PRODUCER, "lookup"},
        {Options::DELETION_VECTORS_ENABLED, "true"},
        {Options::FORCE_LOOKUP, "true"},
        {Options::IGNORE_DELETE, "true"},
        {Options::WRITE_ONLY, "true"},
        {Options::COMPACTION_MIN_FILE_NUM, "10"},
        {Options::COMPACTION_FORCE_REWRITE_ALL_FILES, "true"},
        {Options::NUM_SORTED_RUNS_COMPACTION_TRIGGER, "11"},
        {Options::NUM_SORTED_RUNS_STOP_TRIGGER, "17"},
        {Options::NUM_LEVELS, "9"},
        {Options::LOOKUP_COMPACT, "gentle"},
        {Options::DATA_FILE_PREFIX, "test-data-"},
        {Options::ROW_TRACKING_ENABLED, "true"},
        {Options::DATA_EVOLUTION_ENABLED, "true"},
        {Options::VARIANT_SHREDDING_INFERENCE_MODE, "adaptive"},
        {Options::VARIANT_SHREDDING_ADAPTIVE_MAX_INFER_BUFFER_ROW, "77"},
        {Options::VARIANT_SHREDDING_ADAPTIVE_RETENTION_RATIO, "0.02"},
        {Options::BUCKET_FUNCTION_TYPE, "mod"},
    };
    ASSERT_OK_AND_ASSIGN(CoreOptions source, CoreOptions::FromMap(options));

    // Default-constructed target with different values
    CoreOptions target;

    // Perform copy assignment
    target = source;

    // Verify all fields are correctly copied
    ASSERT_EQ(3, target.GetBucket());
    ASSERT_EQ(128 * 1024L, target.GetPageSize());
    ASSERT_EQ(4321, target.GetTargetFileRowNum());
    ASSERT_EQ("orc", target.GetFileFormat()->Identifier());
    ASSERT_EQ("lz4", target.GetFileCompression());
    ASSERT_EQ(5, target.GetFileCompressionZstdLevel());
    ASSERT_EQ("foo", target.GetPartitionDefaultName());
    ASSERT_EQ(2, target.GetManifestMergeMinCount());
    ASSERT_EQ(2048, target.GetReadBatchSize());
    ASSERT_EQ(8, target.GetReadPreparationWindow());
    ASSERT_EQ(1234, target.GetWriteBatchSize());
    ASSERT_EQ(16 * 1024 * 1024L, target.GetWriteBufferSize());
    ASSERT_FALSE(target.GetWriteBufferSpillable());
    ASSERT_TRUE(target.CommitForceCompact());
    ASSERT_EQ(20, target.GetCommitMaxRetries());
    ASSERT_EQ(std::vector<std::string>({"f1", "f2"}), target.GetSequenceField());
    ASSERT_EQ(MergeEngine::FIRST_ROW, target.GetMergeEngine());
    ASSERT_EQ(SortEngine::MIN_HEAP, target.GetSortEngine());
    ASSERT_EQ(ChangelogProducer::LOOKUP, target.GetChangelogProducer());
    ASSERT_TRUE(target.DeletionVectorsEnabled());
    ASSERT_TRUE(target.NeedLookup());
    ASSERT_TRUE(target.IgnoreDelete());
    ASSERT_TRUE(target.WriteOnly());
    ASSERT_EQ(10, target.GetCompactionMinFileNum());
    ASSERT_TRUE(target.CompactionForceRewriteAllFiles());
    ASSERT_EQ(11, target.GetNumSortedRunsCompactionTrigger());
    ASSERT_EQ(17, target.GetNumSortedRunsStopTrigger());
    ASSERT_EQ(9, target.GetNumLevels());
    ASSERT_EQ(LookupCompactMode::GENTLE, target.GetLookupCompactMode());
    ASSERT_EQ("test-data-", target.DataFilePrefix());
    ASSERT_TRUE(target.RowTrackingEnabled());
    ASSERT_TRUE(target.DataEvolutionEnabled());
    ASSERT_EQ(VariantShreddingInferenceMode::ADAPTIVE, target.GetVariantShreddingInferenceMode());
    ASSERT_EQ(77, target.GetVariantShreddingAdaptiveMaxInferBufferRow());
    ASSERT_DOUBLE_EQ(0.02, target.GetVariantShreddingAdaptiveRetentionRatio());
    ASSERT_EQ(BucketFunctionType::MOD, target.GetBucketFunctionType());

    // Verify the target's ToMap matches the source's ToMap
    ASSERT_EQ(source.ToMap(), target.ToMap());
    ASSERT_EQ(source.GetCache(), target.GetCache());

    CoreOptions target2 = source;
    ASSERT_EQ(source.ToMap(), target2.ToMap());
    ASSERT_EQ(source.GetCache(), target2.GetCache());
}

TEST(CoreOptionsTest, TestAssignmentIndependence) {
    std::map<std::string, std::string> options = {
        {Options::BUCKET, "5"},
        {Options::MERGE_ENGINE, "first-row"},
    };
    ASSERT_OK_AND_ASSIGN(CoreOptions source, CoreOptions::FromMap(options));

    CoreOptions target;
    target = source;

    // Verify target matches source
    ASSERT_EQ(5, target.GetBucket());
    ASSERT_EQ(MergeEngine::FIRST_ROW, target.GetMergeEngine());

    // Modify source by reassigning a different config
    std::map<std::string, std::string> new_options = {
        {Options::BUCKET, "99"},
        {Options::MERGE_ENGINE, "deduplicate"},
    };
    ASSERT_OK_AND_ASSIGN(source, CoreOptions::FromMap(new_options));

    // Target should be unaffected (deep copy)
    ASSERT_EQ(5, target.GetBucket());
    ASSERT_EQ(MergeEngine::FIRST_ROW, target.GetMergeEngine());

    // Source should have new values
    ASSERT_EQ(99, source.GetBucket());
    ASSERT_EQ(MergeEngine::DEDUPLICATE, source.GetMergeEngine());
}

TEST(CoreOptionsTest, TestFallback) {
    {
        ASSERT_OK_AND_ASSIGN(
            CoreOptions options,
            CoreOptions::FromMap({{Options::FALLBACK_BLOB_DESCRIPTOR_FIELD, "b1,b2"}}));
        ASSERT_EQ(options.GetBlobDescriptorFields(), std::vector<std::string>({"b1", "b2"}));
    }
    {
        ASSERT_OK_AND_ASSIGN(
            CoreOptions options,
            CoreOptions::FromMap({{Options::FALLBACK_BLOB_DESCRIPTOR_FIELD, "b1,b2"},
                                  {Options::BLOB_DESCRIPTOR_FIELD, "new_b1 , new_b2"}}));
        ASSERT_EQ(options.GetBlobDescriptorFields(),
                  std::vector<std::string>({"new_b1", "new_b2"}));
    }
    {
        ASSERT_OK_AND_ASSIGN(CoreOptions options,
                             CoreOptions::FromMap({{Options::BLOB_AS_DESCRIPTOR, "true"},
                                                   {Options::BLOB_SPLIT_BY_FILE_SIZE, "true"}}));
        ASSERT_TRUE(options.BlobSplitByFileSize());
    }
}

TEST(CoreOptionsTest, TestIgnoreDeleteFallbackKeys) {
    {
        // Tables written by Java may carry first-row.ignore-delete instead of ignore-delete.
        ASSERT_OK_AND_ASSIGN(
            CoreOptions options,
            CoreOptions::FromMap({{Options::MERGE_ENGINE, "first-row"},
                                  {Options::FALLBACK_FIRST_ROW_IGNORE_DELETE, "true"}}));
        ASSERT_TRUE(options.IgnoreDelete());
    }
    {
        ASSERT_OK_AND_ASSIGN(
            CoreOptions options,
            CoreOptions::FromMap({{Options::FALLBACK_DEDUPLICATE_IGNORE_DELETE, "true"}}));
        ASSERT_TRUE(options.IgnoreDelete());
    }
    {
        ASSERT_OK_AND_ASSIGN(
            CoreOptions options,
            CoreOptions::FromMap({{Options::FALLBACK_PARTIAL_UPDATE_IGNORE_DELETE, "true"}}));
        ASSERT_TRUE(options.IgnoreDelete());
    }
    {
        // The primary key takes precedence over fallback keys, matching Java CoreOptions.
        ASSERT_OK_AND_ASSIGN(
            CoreOptions options,
            CoreOptions::FromMap({{Options::IGNORE_DELETE, "false"},
                                  {Options::FALLBACK_FIRST_ROW_IGNORE_DELETE, "true"}}));
        ASSERT_FALSE(options.IgnoreDelete());
    }
    {
        // Fallback keys are checked in declaration order.
        ASSERT_OK_AND_ASSIGN(
            CoreOptions options,
            CoreOptions::FromMap({{Options::FALLBACK_FIRST_ROW_IGNORE_DELETE, "false"},
                                  {Options::FALLBACK_DEDUPLICATE_IGNORE_DELETE, "true"}}));
        ASSERT_FALSE(options.IgnoreDelete());
    }
    {
        ASSERT_NOK_WITH_MSG(
            CoreOptions::FromMap({{Options::FALLBACK_FIRST_ROW_IGNORE_DELETE, "invalid"}}),
            "Invalid Config [first-row.ignore-delete: invalid]");
    }
}

TEST(CoreOptionsTest, TestMapStorageLayout) {
    // Test shared-shredding layout configured for a specific column
    {
        ASSERT_OK_AND_ASSIGN(
            CoreOptions options,
            CoreOptions::FromMap({{"fields.ext_map.map.storage-layout", "shared-shredding"},
                                  {"fields.ext_map.map.shared-shredding.max-columns", "64"},
                                  {"fields.normal_map.map.storage-layout", "default"}}));
        ASSERT_EQ(MapStorageLayout::SHARED_SHREDDING,
                  options.GetMapStorageLayout("ext_map").value());
        ASSERT_EQ(64, options.GetMapSharedShreddingMaxColumns("ext_map").value());
        ASSERT_EQ(MapSharedShreddingColumnPlacementPolicy::LRU,
                  options.GetMapSharedShreddingColumnPlacementPolicy("ext_map").value());
        ASSERT_EQ(MapStorageLayout::DEFAULT, options.GetMapStorageLayout("normal_map").value());
        // Unconfigured column falls back to default
        ASSERT_EQ(MapStorageLayout::DEFAULT, options.GetMapStorageLayout("other").value());
        ASSERT_EQ(256, options.GetMapSharedShreddingMaxColumns("other").value());
        ASSERT_EQ(MapSharedShreddingColumnPlacementPolicy::LRU,
                  options.GetMapSharedShreddingColumnPlacementPolicy("other").value());
    }
    // Test case-insensitive layout value
    {
        ASSERT_OK_AND_ASSIGN(
            CoreOptions options,
            CoreOptions::FromMap({{"fields.metrics.map.storage-layout", "Shared-Shredding"}}));
        ASSERT_EQ(MapStorageLayout::SHARED_SHREDDING,
                  options.GetMapStorageLayout("metrics").value());
    }
    // Test invalid layout value
    {
        ASSERT_OK_AND_ASSIGN(CoreOptions options,
                             CoreOptions::FromMap({{"fields.col.map.storage-layout", "invalid"}}));
        ASSERT_NOK_WITH_MSG(options.GetMapStorageLayout("col"),
                            "invalid map.storage-layout: invalid");
    }
    // Test invalid max-columns value
    {
        ASSERT_OK_AND_ASSIGN(
            CoreOptions options,
            CoreOptions::FromMap({{"fields.col.map.shared-shredding.max-columns", "0"}}));
        ASSERT_NOK_WITH_MSG(options.GetMapSharedShreddingMaxColumns("col"),
                            "options map.shared-shredding.max-columns must > 0");
    }
    {
        ASSERT_OK_AND_ASSIGN(
            CoreOptions options,
            CoreOptions::FromMap({{"fields.col.map.shared-shredding.max-columns", "-1"}}));
        ASSERT_NOK_WITH_MSG(options.GetMapSharedShreddingMaxColumns("col"),
                            "options map.shared-shredding.max-columns must > 0");
    }
    // Test placement policy values
    {
        ASSERT_OK_AND_ASSIGN(
            CoreOptions options,
            CoreOptions::FromMap(
                {{"fields.col.map.shared-shredding.column-placement-policy", "PLAIN"}}));
        ASSERT_EQ(MapSharedShreddingColumnPlacementPolicy::PLAIN,
                  options.GetMapSharedShreddingColumnPlacementPolicy("col").value());
    }
    {
        ASSERT_OK_AND_ASSIGN(
            CoreOptions options,
            CoreOptions::FromMap(
                {{"fields.col.map.shared-shredding.column-placement-policy", "sequential"}}));
        ASSERT_EQ(MapSharedShreddingColumnPlacementPolicy::SEQUENTIAL,
                  options.GetMapSharedShreddingColumnPlacementPolicy("col").value());
    }
    {
        ASSERT_OK_AND_ASSIGN(
            CoreOptions options,
            CoreOptions::FromMap(
                {{"fields.col.map.shared-shredding.column-placement-policy", "LRU"}}));
        ASSERT_EQ(MapSharedShreddingColumnPlacementPolicy::LRU,
                  options.GetMapSharedShreddingColumnPlacementPolicy("col").value());
    }
    {
        ASSERT_OK_AND_ASSIGN(
            CoreOptions options,
            CoreOptions::FromMap(
                {{"fields.col.map.shared-shredding.column-placement-policy", "invalid"}}));
        ASSERT_NOK_WITH_MSG(options.GetMapSharedShreddingColumnPlacementPolicy("col"),
                            "invalid map.shared-shredding.column-placement-policy: invalid");
    }
}

TEST(CoreOptionsTest, TestVariantOptions) {
    {
        // Defaults.
        ASSERT_OK_AND_ASSIGN(CoreOptions options, CoreOptions::FromMap({}));
        ASSERT_EQ(options.GetVariantShreddingSchema(), std::nullopt);
        ASSERT_FALSE(options.VariantInferShreddingSchemaEnabled());
        ASSERT_EQ(options.GetVariantShreddingInferenceMode(),
                  VariantShreddingInferenceMode::PER_FILE);
        ASSERT_EQ(options.GetVariantShreddingMaxSchemaWidth(), 300);
        ASSERT_EQ(options.GetVariantShreddingMaxSchemaDepth(), 50);
        ASSERT_DOUBLE_EQ(options.GetVariantShreddingMinFieldCardinalityRatio(), 0.1);
        ASSERT_EQ(options.GetVariantShreddingMaxInferBufferRow(), 4096);
        ASSERT_EQ(options.GetVariantShreddingAdaptiveMaxInferBufferRow(), 256);
        ASSERT_DOUBLE_EQ(options.GetVariantShreddingAdaptiveRetentionRatio(), 0.05);
    }
    {
        // Configured values.
        ASSERT_OK_AND_ASSIGN(
            CoreOptions options,
            CoreOptions::FromMap({{"variant.shreddingSchema", "{\"type\": \"ROW\"}"},
                                  {"variant.inferShreddingSchema", "true"},
                                  {"variant.shredding.inferenceMode", "ADAPTIVE"},
                                  {"variant.shredding.maxSchemaWidth", "20"},
                                  {"variant.shredding.maxSchemaDepth", "5"},
                                  {"variant.shredding.minFieldCardinalityRatio", "0.25"},
                                  {"variant.shredding.maxInferBufferRow", "128"},
                                  {"variant.shredding.adaptive.maxInferBufferRow", "64"},
                                  {"variant.shredding.adaptive.retentionRatio", "0.2"}}));
        ASSERT_EQ(options.GetVariantShreddingSchema(), "{\"type\": \"ROW\"}");
        ASSERT_TRUE(options.VariantInferShreddingSchemaEnabled());
        ASSERT_EQ(options.GetVariantShreddingInferenceMode(),
                  VariantShreddingInferenceMode::ADAPTIVE);
        ASSERT_EQ(options.GetVariantShreddingMaxSchemaWidth(), 20);
        ASSERT_EQ(options.GetVariantShreddingMaxSchemaDepth(), 5);
        ASSERT_DOUBLE_EQ(options.GetVariantShreddingMinFieldCardinalityRatio(), 0.25);
        ASSERT_EQ(options.GetVariantShreddingMaxInferBufferRow(), 128);
        ASSERT_EQ(options.GetVariantShreddingAdaptiveMaxInferBufferRow(), 64);
        ASSERT_DOUBLE_EQ(options.GetVariantShreddingAdaptiveRetentionRatio(), 0.2);
    }
    {
        // The legacy parquet-prefixed key is a fallback for the shredding schema.
        ASSERT_OK_AND_ASSIGN(CoreOptions options,
                             CoreOptions::FromMap({{"parquet.variant.shreddingSchema", "{}"}}));
        ASSERT_EQ(options.GetVariantShreddingSchema(), "{}");
    }
    // Invalid values fail when the options are parsed, not when they are used.
    ASSERT_NOK_WITH_MSG(CoreOptions::FromMap({{"variant.inferShreddingSchema", "not_a_bool"}}),
                        "variant.inferShreddingSchema");
    ASSERT_NOK_WITH_MSG(CoreOptions::FromMap({{"variant.shredding.inferenceMode", "invalid"}}),
                        "invalid variant shredding inference mode: invalid");
    ASSERT_NOK_WITH_MSG(CoreOptions::FromMap({{"variant.shredding.maxSchemaWidth", "abc"}}),
                        "variant.shredding.maxSchemaWidth");
    ASSERT_NOK_WITH_MSG(CoreOptions::FromMap({{"variant.shredding.maxSchemaWidth", "0"}}),
                        "should be positive");
    ASSERT_NOK_WITH_MSG(CoreOptions::FromMap({{"variant.shredding.maxSchemaDepth", "-1"}}),
                        "should be positive");
    ASSERT_NOK_WITH_MSG(
        CoreOptions::FromMap({{"variant.shredding.minFieldCardinalityRatio", "1.5"}}),
        "should be in the range [0, 1]");
    ASSERT_NOK_WITH_MSG(CoreOptions::FromMap({{"variant.shredding.maxInferBufferRow", "0"}}),
                        "should be positive");
    ASSERT_NOK_WITH_MSG(
        CoreOptions::FromMap({{"variant.shredding.inferenceMode", "adaptive"},
                              {"variant.shredding.adaptive.maxInferBufferRow", "0"}}),
        "variant.shredding.adaptive.maxInferBufferRow");
    ASSERT_NOK_WITH_MSG(
        CoreOptions::FromMap({{"variant.shredding.inferenceMode", "adaptive"},
                              {"variant.shredding.adaptive.retentionRatio", "-0.01"}}),
        "variant.shredding.adaptive.retentionRatio");
    ASSERT_NOK_WITH_MSG(
        CoreOptions::FromMap({{"variant.shredding.inferenceMode", "adaptive"},
                              {"variant.shredding.adaptive.retentionRatio", "0.11"}}),
        "should be in the range [0, variant.shredding.minFieldCardinalityRatio]");
}

}  // namespace paimon::test
