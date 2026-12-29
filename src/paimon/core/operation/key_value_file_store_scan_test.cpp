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

#include "paimon/core/operation/key_value_file_store_scan.h"

#include <cstdint>
#include <limits>
#include <map>
#include <optional>
#include <utility>

#include "gtest/gtest.h"
#include "paimon/common/data/binary_row.h"
#include "paimon/common/predicate/predicate_filter.h"
#include "paimon/common/types/data_field.h"
#include "paimon/core/bucket/default_bucket_function.h"
#include "paimon/core/core_options.h"
#include "paimon/core/io/data_file_meta.h"
#include "paimon/core/manifest/file_kind.h"
#include "paimon/core/manifest/file_source.h"
#include "paimon/core/manifest/manifest_file.h"
#include "paimon/core/manifest/manifest_list.h"
#include "paimon/core/schema/schema_manager.h"
#include "paimon/core/schema/table_schema.h"
#include "paimon/core/snapshot.h"
#include "paimon/core/stats/simple_stats.h"
#include "paimon/core/table/bucket_mode.h"
#include "paimon/core/table/source/scan_mode.h"
#include "paimon/core/utils/field_mapping.h"
#include "paimon/core/utils/file_store_path_factory.h"
#include "paimon/core/utils/snapshot_manager.h"
#include "paimon/data/timestamp.h"
#include "paimon/defs.h"
#include "paimon/executor.h"
#include "paimon/format/file_format.h"
#include "paimon/fs/local/local_file_system.h"
#include "paimon/memory/memory_pool.h"
#include "paimon/metrics.h"
#include "paimon/predicate/literal.h"
#include "paimon/predicate/predicate_builder.h"
#include "paimon/scan_context.h"
#include "paimon/table/source/scan_metrics.h"
#include "paimon/testing/utils/binary_row_generator.h"
#include "paimon/testing/utils/testharness.h"

namespace arrow {
class Schema;
}  // namespace arrow

namespace paimon::test {
TEST(KeyValueBucketPruningTest, UsesEachEntriesBucketCount) {
    auto pool = GetDefaultPool();
    auto arrow_schema = DataField::ConvertDataFieldsToArrowSchema(
        {DataField(0, arrow::field("rowkey", arrow::utf8()))});
    std::map<std::string, std::string> options = {{Options::BUCKET, "4"}};
    auto test_dir = UniqueTestDirectory::Create("local");
    auto manager =
        std::make_shared<SchemaManager>(std::make_shared<LocalFileSystem>(), test_dir->Str());
    ASSERT_OK(manager->CreateTable(arrow_schema, {}, {"rowkey"}, options));
    for (int64_t current_schema_id : {0, 1}) {
        ASSERT_OK_AND_ASSIGN(
            std::shared_ptr<TableSchema> schema,
            TableSchema::Create(current_schema_id, arrow_schema, {}, {"rowkey"}, options));
        ASSERT_OK_AND_ASSIGN(auto core_options, CoreOptions::FromMap(options));
        auto predicate = PredicateBuilder::Equal(0, "rowkey", FieldType::STRING,
                                                 Literal(FieldType::STRING, "key", 3));
        auto filters = std::make_shared<ScanFilter>(
            predicate, std::vector<std::map<std::string, std::string>>(), std::nullopt);
        ASSERT_OK_AND_ASSIGN(
            auto scan,
            KeyValueFileStoreScan::Create(nullptr, manager, nullptr, nullptr, schema, arrow_schema,
                                          filters, core_options, CreateDefaultExecutor(), pool));
        SimpleStats stats = BinaryRowGenerator::GenerateStats({std::string("a")},
                                                              {std::string("z")}, {0}, pool.get());
        ASSERT_OK_AND_ASSIGN(
            auto file,
            DataFileMeta::ForAppend("data.parquet", 100, 10, stats, 0, 9, 0, std::nullopt,
                                    std::nullopt, std::nullopt, std::nullopt, std::nullopt));
        file->key_stats = stats;
        BinaryRow key = BinaryRowGenerator::GenerateRow({std::string("key")}, pool.get());
        for (int32_t total_buckets : {2, 4, 8, 17}) {
            int32_t expected = DefaultBucketFunction().Bucket(key, total_buckets);
            for (int32_t bucket = 0; bucket < total_buckets; ++bucket) {
                ManifestEntry entry(FileKind::Add(), BinaryRow::EmptyRow(), bucket, total_buckets,
                                    file);
                ASSERT_OK_AND_ASSIGN(bool stats_match, scan->FilterByStats(entry));
                ASSERT_TRUE(stats_match);
                ASSERT_OK_AND_ASSIGN(bool keep, scan->FilterManifestEntry(entry));
                ASSERT_EQ(keep, bucket == expected)
                    << "bucket=" << bucket << " total=" << total_buckets;
            }
        }
    }
}

class KeyValueFileStoreScanTest : public testing::Test {
 public:
    void SetUp() override {
        pool_ = GetDefaultPool();
    }
    void TearDown() override {
        pool_.reset();
    }

    Result<std::unique_ptr<KeyValueFileStoreScan>> CreateFileStoreScan(
        const std::string& table_path, const std::shared_ptr<ScanFilter>& scan_filter,
        int32_t table_schema_id, int32_t snapshot_id) const {
        PAIMON_ASSIGN_OR_RAISE(CoreOptions bootstrap_options, CoreOptions::FromMap({}));
        auto fs = bootstrap_options.GetFileSystem();
        auto schema_manager = std::make_shared<SchemaManager>(fs, table_path);
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<TableSchema> table_schema,
                               schema_manager->ReadSchema(table_schema_id));
        PAIMON_ASSIGN_OR_RAISE(CoreOptions core_options,
                               CoreOptions::FromMap(table_schema->Options()));

        auto arrow_schema = DataField::ConvertDataFieldsToArrowSchema(table_schema->Fields());
        PAIMON_ASSIGN_OR_RAISE(std::vector<std::string> external_paths,
                               core_options.CreateExternalPaths());
        PAIMON_ASSIGN_OR_RAISE(std::vector<std::string> global_index_external_paths,
                               core_options.CreateGlobalIndexExternalPaths());

        PAIMON_ASSIGN_OR_RAISE(
            std::shared_ptr<FileStorePathFactory> path_factory,
            FileStorePathFactory::Create(
                table_path, arrow_schema, table_schema->PartitionKeys(),
                core_options.GetPartitionDefaultName(), core_options.GetFileFormat()->Identifier(),
                core_options.DataFilePrefix(), core_options.LegacyPartitionNameEnabled(),
                external_paths, global_index_external_paths, core_options.IndexFileInDataFileDir(),
                /*external_path_weights=*/{}, pool_));
        auto manifest_file_format = core_options.GetManifestFormat();
        auto snapshot_manager = std::make_shared<SnapshotManager>(fs, table_path);

        PAIMON_ASSIGN_OR_RAISE(
            std::shared_ptr<ManifestList> manifest_list,
            ManifestList::Create(fs, manifest_file_format, core_options.GetManifestCompression(),
                                 path_factory, core_options.GetCache(), pool_));
        PAIMON_ASSIGN_OR_RAISE(
            std::shared_ptr<arrow::Schema> partition_schema,
            FieldMapping::GetPartitionSchema(arrow_schema, table_schema->PartitionKeys()));
        PAIMON_ASSIGN_OR_RAISE(
            std::shared_ptr<ManifestFile> manifest_file,
            ManifestFile::Create(fs, manifest_file_format, core_options.GetManifestCompression(),
                                 path_factory, core_options.GetManifestTargetFileSize(), pool_,
                                 core_options, partition_schema));
        if (table_schema->PrimaryKeys().empty()) {
            return Status::Invalid("not a pk table in KeyValueFileStoreScan");
        }
        PAIMON_ASSIGN_OR_RAISE(auto trimmed_pk, table_schema->TrimmedPrimaryKeys());
        PAIMON_ASSIGN_OR_RAISE(
            std::unique_ptr<KeyValueFileStoreScan> scan,
            KeyValueFileStoreScan::Create(snapshot_manager, schema_manager, manifest_list,
                                          manifest_file, table_schema, arrow_schema, scan_filter,
                                          core_options, CreateDefaultExecutor(), pool_));
        PAIMON_ASSIGN_OR_RAISE(Snapshot snapshot, snapshot_manager->LoadSnapshot(snapshot_id));
        scan->WithSnapshot(snapshot);
        return scan;
    }

    static int64_t GetMaxSequenceNumberOfRawPlan(
        const std::shared_ptr<FileStoreScan::RawPlan>& raw_plan) {
        std::vector<std::shared_ptr<DataFileMeta>> metas;
        const std::vector<ManifestEntry>& files = raw_plan->Files();
        for (const auto& file : files) {
            metas.push_back(file.File());
        }
        return DataFileMeta::GetMaxSequenceNumber(metas);
    }

 private:
    std::shared_ptr<MemoryPool> pool_;
};

TEST_F(KeyValueFileStoreScanTest, TestMaxSequenceNumber) {
    {
        // test with single partition field, scan multiple times with snapshot2 and 4
        std::string table_path = paimon::test::GetDataDir() +
                                 "orc/pk_table_with_dv_cardinality.db/pk_table_with_dv_cardinality";
        std::vector<std::map<std::string, std::string>> partition_filters = {{{"f1", "10"}}};
        auto scan_filter = std::make_shared<ScanFilter>(/*predicate=*/nullptr,
                                                        /*partition_filters=*/partition_filters,
                                                        /*bucket_filter=*/0);
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreScan> scan,
                             CreateFileStoreScan(table_path, scan_filter,
                                                 /*table_schema_id=*/0, /*snapshot_id=*/2));

        const auto started = std::chrono::high_resolution_clock::now();
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<FileStoreScan::RawPlan> raw_plan, scan->CreatePlan());
        std::shared_ptr<Metrics> metrics = scan->GetScanMetrics();
        ASSERT_TRUE(metrics);
        ASSERT_OK_AND_ASSIGN(uint64_t last_scan_duration,
                             metrics->GetCounter(ScanMetrics::LAST_SCAN_DURATION));
        ASSERT_LE(last_scan_duration, std::chrono::duration_cast<std::chrono::milliseconds>(
                                          std::chrono::high_resolution_clock::now() - started)
                                          .count());
        ASSERT_OK_AND_ASSIGN(uint64_t last_scanned_snapshot_id,
                             metrics->GetCounter(ScanMetrics::LAST_SCANNED_SNAPSHOT_ID));
        ASSERT_EQ(last_scanned_snapshot_id, 2u);
        ASSERT_OK_AND_ASSIGN(uint64_t last_scanned_manifests,
                             metrics->GetCounter(ScanMetrics::LAST_SCANNED_MANIFESTS));
        ASSERT_EQ(last_scanned_manifests, 2u);
        ASSERT_OK_AND_ASSIGN(uint64_t last_scan_skipped_table_files,
                             metrics->GetCounter(ScanMetrics::LAST_SCAN_SKIPPED_TABLE_FILES));
        ASSERT_EQ(last_scan_skipped_table_files, 1u);
        ASSERT_OK_AND_ASSIGN(uint64_t last_scan_resulted_table_files,
                             metrics->GetCounter(ScanMetrics::LAST_SCAN_RESULTED_TABLE_FILES));
        ASSERT_EQ(last_scan_resulted_table_files, 1u);
        int64_t max_sequence_num = GetMaxSequenceNumberOfRawPlan(raw_plan);
        ASSERT_EQ(max_sequence_num, 1);
        // test multiple scan
        ASSERT_OK_AND_ASSIGN(Snapshot snapshot, scan->GetSnapshotManager()->LoadSnapshot(4));
        scan->WithSnapshot(snapshot);
        ASSERT_OK_AND_ASSIGN(raw_plan, scan->CreatePlan());
        max_sequence_num = GetMaxSequenceNumberOfRawPlan(raw_plan);
        ASSERT_EQ(max_sequence_num, 2);
    }
    {
        // test with single partition field with bucket 1, latest snapshot is snapshot4
        std::string table_path = paimon::test::GetDataDir() +
                                 "orc/pk_table_with_dv_cardinality.db/"
                                 "pk_table_with_dv_cardinality";
        std::vector<std::map<std::string, std::string>> partition_filters = {{{"f1", "10"}}};
        auto scan_filter = std::make_shared<ScanFilter>(/*predicate=*/nullptr,
                                                        /*partition_filters=*/partition_filters,
                                                        /*bucket_filter=*/1);
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreScan> scan,
                             CreateFileStoreScan(table_path, scan_filter,
                                                 /*table_schema_id=*/0, /*snapshot_id=*/4));

        ASSERT_OK_AND_ASSIGN(std::shared_ptr<FileStoreScan::RawPlan> raw_plan, scan->CreatePlan());
        int64_t max_sequence_num = GetMaxSequenceNumberOfRawPlan(raw_plan);
        ASSERT_EQ(max_sequence_num, 6);
    }
    {
        // test with multi partition field, latest snapshot is snapshot1
        std::string table_path =
            paimon::test::GetDataDir() + "orc/pk_table_with_mor.db/pk_table_with_mor";
        std::vector<std::map<std::string, std::string>> partition_filters = {
            {{"p0", "1"}, {"p1", "0"}}};
        auto scan_filter = std::make_shared<ScanFilter>(/*predicate=*/nullptr,
                                                        /*partition_filters=*/partition_filters,
                                                        /*bucket_filter=*/0);
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreScan> scan,
                             CreateFileStoreScan(table_path, scan_filter,
                                                 /*table_schema_id=*/0, /*snapshot_id=*/1));

        ASSERT_OK_AND_ASSIGN(std::shared_ptr<FileStoreScan::RawPlan> raw_plan, scan->CreatePlan());
        int64_t max_sequence_num = GetMaxSequenceNumberOfRawPlan(raw_plan);
        ASSERT_EQ(max_sequence_num, 0);
    }
    {
        // test with multi partition field, latest snapshot is snapshot2
        std::string table_path =
            paimon::test::GetDataDir() + "orc/pk_table_with_mor.db/pk_table_with_mor";
        std::vector<std::map<std::string, std::string>> partition_filters = {
            {{"p0", "0"}, {"p1", "0"}}};
        auto scan_filter = std::make_shared<ScanFilter>(/*predicate=*/nullptr,
                                                        /*partition_filters=*/partition_filters,
                                                        /*bucket_filter=*/0);
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreScan> scan,
                             CreateFileStoreScan(table_path, scan_filter,
                                                 /*table_schema_id=*/0, /*snapshot_id=*/2));

        ASSERT_OK_AND_ASSIGN(std::shared_ptr<FileStoreScan::RawPlan> raw_plan, scan->CreatePlan());
        int64_t max_sequence_num = GetMaxSequenceNumberOfRawPlan(raw_plan);
        ASSERT_EQ(max_sequence_num, 7);
    }
    {
        // test without partition field
        std::string table_path =
            paimon::test::GetDataDir() + "orc/pk_table_partial_update.db/pk_table_partial_update";
        std::vector<std::map<std::string, std::string>> partition_filters = {};
        auto scan_filter = std::make_shared<ScanFilter>(/*predicate=*/nullptr,
                                                        /*partition_filters=*/partition_filters,
                                                        /*bucket_filter=*/0);
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreScan> scan,
                             CreateFileStoreScan(table_path, scan_filter,
                                                 /*table_schema_id=*/0, /*snapshot_id=*/2));

        ASSERT_OK_AND_ASSIGN(std::shared_ptr<FileStoreScan::RawPlan> raw_plan, scan->CreatePlan());
        int64_t max_sequence_num = GetMaxSequenceNumberOfRawPlan(raw_plan);
        ASSERT_EQ(max_sequence_num, 7);
    }
}

TEST_F(KeyValueFileStoreScanTest, TestScanDurationMetric) {
    std::string table_path = paimon::test::GetDataDir() +
                             "orc/pk_table_with_dv_cardinality.db/pk_table_with_dv_cardinality";
    std::vector<std::map<std::string, std::string>> partition_filters = {{{"f1", "10"}}};
    auto scan_filter = std::make_shared<ScanFilter>(/*predicate=*/nullptr,
                                                    /*partition_filters=*/partition_filters,
                                                    /*bucket_filter=*/0);
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreScan> scan,
                         CreateFileStoreScan(table_path, scan_filter,
                                             /*table_schema_id=*/0, /*snapshot_id=*/2));

    constexpr uint64_t kPlanCountPerSnapshot = 3;
    const uint64_t kPlanCount = kPlanCountPerSnapshot * 2;
    for (uint64_t i = 0; i < kPlanCountPerSnapshot; ++i) {
        ASSERT_OK_AND_ASSIGN(Snapshot snapshot2, scan->GetSnapshotManager()->LoadSnapshot(2));
        scan->WithSnapshot(snapshot2);
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<FileStoreScan::RawPlan> raw_plan, scan->CreatePlan());
        (void)raw_plan;

        ASSERT_OK_AND_ASSIGN(Snapshot snapshot4, scan->GetSnapshotManager()->LoadSnapshot(4));
        scan->WithSnapshot(snapshot4);
        ASSERT_OK_AND_ASSIGN(raw_plan, scan->CreatePlan());
        (void)raw_plan;
    }

    std::shared_ptr<Metrics> metrics = scan->GetScanMetrics();
    ASSERT_TRUE(metrics);

    ASSERT_OK_AND_ASSIGN(uint64_t last_scan_duration,
                         metrics->GetCounter(ScanMetrics::LAST_SCAN_DURATION));
    ASSERT_OK_AND_ASSIGN(HistogramStats stats,
                         metrics->GetHistogramStats(ScanMetrics::SCAN_DURATION));
    ASSERT_EQ(stats.count, kPlanCount);
    ASSERT_LE(stats.min, stats.max);
    ASSERT_LE(stats.min, static_cast<double>(last_scan_duration));
    ASSERT_LE(static_cast<double>(last_scan_duration), stats.max);
    ASSERT_LE(stats.min, stats.p99);
    ASSERT_LE(stats.p50, stats.p99);
    ASSERT_LE(stats.p99, stats.max);
}

TEST_F(KeyValueFileStoreScanTest, TestSplitAndSetKeyValueFilter) {
    std::string table_path =
        paimon::test::GetDataDir() + "orc/pk_table_with_mor.db/pk_table_with_mor";
    std::vector<std::map<std::string, std::string>> partition_filters = {
        {{"p0", "1"}, {"p1", "0"}}};
    auto not_equal = PredicateBuilder::NotEqual(/*field_index=*/0, /*field_name=*/"k1",
                                                FieldType::INT, Literal(20));
    auto equal = PredicateBuilder::Equal(/*field_index=*/1, /*field_name=*/"k0", FieldType::INT,
                                         Literal(10));
    auto greater_than = PredicateBuilder::GreaterThan(/*field_index=*/2, /*field_name=*/"v0",
                                                      FieldType::DOUBLE, Literal(30.1));
    auto less_than =
        PredicateBuilder::LessThan(/*field_index=*/3, "p0", FieldType::INT, Literal(40));
    ASSERT_OK_AND_ASSIGN(auto predicate,
                         PredicateBuilder::And({not_equal, equal, greater_than, less_than}));
    auto scan_filter = std::make_shared<ScanFilter>(/*predicate=*/predicate,
                                                    /*partition_filters=*/partition_filters,
                                                    /*bucket_filter=*/0);
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<KeyValueFileStoreScan> scan,
                         CreateFileStoreScan(table_path, scan_filter,
                                             /*table_schema_id=*/0, /*snapshot_id=*/1));
    // check key filter
    auto key_not_equal = PredicateBuilder::NotEqual(/*field_index=*/1, /*field_name=*/"k1",
                                                    FieldType::INT, Literal(20));
    auto key_equal = PredicateBuilder::Equal(/*field_index=*/0, /*field_name=*/"k0", FieldType::INT,
                                             Literal(10));
    ASSERT_OK_AND_ASSIGN(auto expected_key_filter,
                         PredicateBuilder::And({key_not_equal, key_equal}));
    ASSERT_EQ(*expected_key_filter, *(scan->key_filter_));

    // check value filter
    auto value_greater_than = PredicateBuilder::GreaterThan(/*field_index=*/6, /*field_name=*/"v0",
                                                            FieldType::DOUBLE, Literal(30.1));
    ASSERT_OK_AND_ASSIGN(auto expected_value_filter,
                         PredicateBuilder::And({key_not_equal, key_equal, value_greater_than}));
    ASSERT_EQ(*expected_value_filter, *(scan->value_filter_)) << scan->value_filter_->ToString();

    // check partition filter, less_than is removed as partition_filters overlaps predicates
    auto equal_p0 =
        PredicateBuilder::Equal(/*field_index=*/0, /*field_name=*/"p0", FieldType::INT, Literal(1));
    auto equal_p1 =
        PredicateBuilder::Equal(/*field_index=*/1, /*field_name=*/"p1", FieldType::INT, Literal(0));
    ASSERT_OK_AND_ASSIGN(auto expected_partition_filter,
                         PredicateBuilder::And({equal_p0, equal_p1}));
    ASSERT_EQ(*expected_partition_filter, *(scan->partition_filter_));
}

TEST_F(KeyValueFileStoreScanTest, TestNoOverlapping) {
    auto generate_manifest_entries = [](const std::vector<int32_t>& levels) {
        std::vector<ManifestEntry> entries;
        for (const auto& level : levels) {
            entries.emplace_back(
                /*kind=*/FileKind::Add(), /*partition=*/BinaryRow::EmptyRow(), /*bucket=*/0,
                /*total_buckets=*/1,
                std::make_shared<DataFileMeta>(
                    /*file_name=*/"name", /*file_size=*/1024, /*row_count=*/10,
                    /*min_key=*/BinaryRow::EmptyRow(), /*max_key=*/BinaryRow::EmptyRow(),
                    /*key_stats=*/SimpleStats::EmptyStats(),
                    /*value_stats=*/SimpleStats::EmptyStats(), /*min_sequence_number=*/0,
                    /*max_sequence_number=*/10, /*schema_id=*/0, level,
                    /*extra_files=*/std::vector<std::optional<std::string>>(),
                    /*creation_time=*/Timestamp(0, 0),
                    /*delete_row_count */ std::nullopt,
                    /*embedded_index=*/nullptr,
                    /*file_source=*/FileSource::Append(), /*external_path=*/std::nullopt,
                    /*value_stats_cols=*/std::nullopt,
                    /*first_row_id=*/std::nullopt, /*write_cols=*/std::nullopt,
                    /*column_max_sequence_numbers=*/std::nullopt));
        }
        return entries;
    };
    ASSERT_TRUE(KeyValueFileStoreScan::NoOverlapping(generate_manifest_entries({0})));
    ASSERT_FALSE(KeyValueFileStoreScan::NoOverlapping(generate_manifest_entries({0, 0, 0})));
    ASSERT_TRUE(KeyValueFileStoreScan::NoOverlapping(generate_manifest_entries({1, 1, 1})));
    ASSERT_FALSE(KeyValueFileStoreScan::NoOverlapping(generate_manifest_entries({0, 1, 1})));
    ASSERT_FALSE(KeyValueFileStoreScan::NoOverlapping(generate_manifest_entries({2, 1, 1})));
}

TEST_F(KeyValueFileStoreScanTest, TestFilterByValueFilterWithValueStatsCols) {
    std::string table_path =
        paimon::test::GetDataDir() + "orc/pk_table_with_mor.db/pk_table_with_mor";
    std::vector<std::map<std::string, std::string>> partition_filters = {};

    // `v0` is at index 6 in schema-0 of pk_table_with_mor.
    auto greater_than = PredicateBuilder::GreaterThan(/*field_index=*/6, /*field_name=*/"v0",
                                                      FieldType::DOUBLE, Literal(30.1));
    auto scan_filter = std::make_shared<ScanFilter>(/*predicate=*/greater_than,
                                                    /*partition_filters=*/partition_filters,
                                                    /*bucket_filter=*/0);
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<KeyValueFileStoreScan> scan,
                         CreateFileStoreScan(table_path, scan_filter,
                                             /*table_schema_id=*/0, /*snapshot_id=*/1));
    scan->EnableValueFilter();

    // Build dense stats for only one column `v0`.
    auto pool = GetDefaultPool();
    SimpleStats value_stats = BinaryRowGenerator::GenerateStats(
        /*min=*/{10.0}, /*max=*/{20.0}, /*null=*/{0}, pool.get());
    std::vector<std::string> value_stats_cols = {"v0"};
    ManifestEntry entry(
        /*kind=*/FileKind::Add(), /*partition=*/BinaryRow::EmptyRow(), /*bucket=*/0,
        /*total_buckets=*/1,
        std::make_shared<DataFileMeta>(
            /*file_name=*/"name", /*file_size=*/1024, /*row_count=*/10,
            /*min_key=*/BinaryRow::EmptyRow(), /*max_key=*/BinaryRow::EmptyRow(),
            /*key_stats=*/SimpleStats::EmptyStats(),
            /*value_stats=*/value_stats,
            /*min_sequence_number=*/0,
            /*max_sequence_number=*/10,
            /*schema_id=*/0,
            /*level=*/1,
            /*extra_files=*/std::vector<std::optional<std::string>>(),
            /*creation_time=*/Timestamp(0, 0),
            /*delete_row_count=*/std::nullopt,
            /*embedded_index=*/nullptr,
            /*file_source=*/FileSource::Append(),
            /*value_stats_cols=*/value_stats_cols,
            /*external_path=*/std::nullopt,
            /*first_row_id=*/std::nullopt,
            /*write_cols=*/std::nullopt, /*column_max_sequence_numbers=*/std::nullopt));

    // max(v0)=50 > 30.1, should be kept.
    SimpleStats value_stats_keep = BinaryRowGenerator::GenerateStats(
        /*min=*/{40.0}, /*max=*/{50.0}, /*null=*/{0}, pool.get());
    ManifestEntry entry_keep(
        /*kind=*/FileKind::Add(), /*partition=*/BinaryRow::EmptyRow(), /*bucket=*/0,
        /*total_buckets=*/1,
        std::make_shared<DataFileMeta>(
            /*file_name=*/"name_keep", /*file_size=*/1024, /*row_count=*/10,
            /*min_key=*/BinaryRow::EmptyRow(), /*max_key=*/BinaryRow::EmptyRow(),
            /*key_stats=*/SimpleStats::EmptyStats(),
            /*value_stats=*/value_stats_keep,
            /*min_sequence_number=*/0,
            /*max_sequence_number=*/10,
            /*schema_id=*/0,
            /*level=*/1,
            /*extra_files=*/std::vector<std::optional<std::string>>(),
            /*creation_time=*/Timestamp(0, 0),
            /*delete_row_count=*/std::nullopt,
            /*embedded_index=*/nullptr,
            /*file_source=*/FileSource::Append(),
            /*value_stats_cols=*/value_stats_cols,
            /*external_path=*/std::nullopt,
            /*first_row_id=*/std::nullopt,
            /*write_cols=*/std::nullopt, /*column_max_sequence_numbers=*/std::nullopt));

    // max(v0)=20 <= 30.1, should be filtered out.
    ASSERT_OK_AND_ASSIGN(bool keep, scan->FilterByStats(entry));
    ASSERT_FALSE(keep);

    ASSERT_OK_AND_ASSIGN(keep, scan->FilterByStats(entry_keep));
    ASSERT_TRUE(keep);

    scan->EnableValueFilterForLevels([](int32_t level) -> bool { return level > 0; });
    ASSERT_FALSE(scan->WholeBucketFilterEnabled());
    entry.File()->level = 0;
    ASSERT_OK_AND_ASSIGN(keep, scan->FilterByStats(entry));
    ASSERT_TRUE(keep);
    entry.File()->level = 1;
    ASSERT_OK_AND_ASSIGN(keep, scan->FilterByStats(entry));
    ASSERT_FALSE(keep);
}

TEST_F(KeyValueFileStoreScanTest, TestChangelogValueFilterByProducer) {
    auto schema = DataField::ConvertDataFieldsToArrowSchema(
        {DataField(0, arrow::field("id", arrow::int32())),
         DataField(1, arrow::field("value", arrow::int32()))});
    auto predicate = PredicateBuilder::GreaterThan(1, "value", FieldType::INT, Literal(30));
    auto scan_filter = std::make_shared<ScanFilter>(
        predicate, std::vector<std::map<std::string, std::string>>(), std::nullopt);
    std::shared_ptr<Executor> executor = CreateDefaultExecutor();
    std::vector<std::pair<std::string, bool>> producers = {
        {"lookup", true}, {"full-compaction", true}, {"input", false}};
    for (const auto& [producer, value_filter_enabled] : producers) {
        std::map<std::string, std::string> options = {{Options::CHANGELOG_PRODUCER, producer}};
        ASSERT_OK_AND_ASSIGN(CoreOptions core_options, CoreOptions::FromMap(options));
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<TableSchema> table_schema,
                             TableSchema::Create(0, schema, {}, {"id"}, options));
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<KeyValueFileStoreScan> scan,
                             KeyValueFileStoreScan::Create(
                                 /*snapshot_manager=*/nullptr, /*schema_manager=*/nullptr,
                                 /*manifest_list=*/nullptr, /*manifest_file=*/nullptr, table_schema,
                                 schema, scan_filter, core_options, executor, pool_));
        scan->WithKind(ScanMode::CHANGELOG);

        // Lookup/full-compaction prune nonmatching files without EnableValueFilter().
        // Input changelogs must retain them; matching files are kept for every producer.
        for (int32_t value : {20, 40}) {
            SimpleStats stats = BinaryRowGenerator::GenerateStats(
                /*min=*/{1, value}, /*max=*/{1, value}, /*null=*/{0, 0}, pool_.get());
            ASSERT_OK_AND_ASSIGN(
                std::shared_ptr<DataFileMeta> file,
                DataFileMeta::ForAppend("changelog.parquet", 100, 1, stats, 0, 0, 0, std::nullopt,
                                        std::nullopt, std::nullopt, std::nullopt, std::nullopt));
            ManifestEntry entry(FileKind::Add(), BinaryRow::EmptyRow(), /*bucket=*/0,
                                /*total_buckets=*/1, file);
            ASSERT_OK_AND_ASSIGN(bool keep, scan->FilterByStats(entry));
            ASSERT_EQ(keep, !value_filter_enabled || value > 30);
        }
    }
}

TEST_F(KeyValueFileStoreScanTest, TestFilterByValueFilterWithSchemaEvolution) {
    std::string table_path =
        paimon::test::GetDataDir() + "orc/pk_table_with_alter_table.db/pk_table_with_alter_table";
    std::vector<std::map<std::string, std::string>> partition_filters = {};

    // In schema-1, `c` is renamed from schema-0 field `b` and moves to index 3.
    auto greater_than = PredicateBuilder::GreaterThan(/*field_index=*/3, /*field_name=*/"c",
                                                      FieldType::INT, Literal(30));
    auto scan_filter = std::make_shared<ScanFilter>(/*predicate=*/greater_than,
                                                    /*partition_filters=*/partition_filters,
                                                    /*bucket_filter=*/0);
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<KeyValueFileStoreScan> scan,
                         CreateFileStoreScan(table_path, scan_filter,
                                             /*table_schema_id=*/1, /*snapshot_id=*/6));
    scan->EnableValueFilter();

    auto pool = GetDefaultPool();
    // Build schema-0 dense stats for field `b`; after evolution they are tested against
    // schema-1 field `c`.
    SimpleStats value_stats = BinaryRowGenerator::GenerateStats(
        /*min=*/{10}, /*max=*/{20}, /*null=*/{0}, pool.get());
    std::vector<std::string> value_stats_cols = {"b"};
    ManifestEntry entry(
        /*kind=*/FileKind::Add(), /*partition=*/BinaryRow::EmptyRow(), /*bucket=*/0,
        /*total_buckets=*/1,
        std::make_shared<DataFileMeta>(
            /*file_name=*/"schema0_name", /*file_size=*/1024, /*row_count=*/10,
            /*min_key=*/BinaryRow::EmptyRow(), /*max_key=*/BinaryRow::EmptyRow(),
            /*key_stats=*/SimpleStats::EmptyStats(),
            /*value_stats=*/value_stats,
            /*min_sequence_number=*/0,
            /*max_sequence_number=*/10,
            /*schema_id=*/0,
            /*level=*/1,
            /*extra_files=*/std::vector<std::optional<std::string>>(),
            /*creation_time=*/Timestamp(0, 0),
            /*delete_row_count=*/std::nullopt,
            /*embedded_index=*/nullptr,
            /*file_source=*/FileSource::Append(),
            /*value_stats_cols=*/value_stats_cols,
            /*external_path=*/std::nullopt,
            /*first_row_id=*/std::nullopt,
            /*write_cols=*/std::nullopt, /*column_max_sequence_numbers=*/std::nullopt));

    SimpleStats value_stats_keep = BinaryRowGenerator::GenerateStats(
        /*min=*/{40}, /*max=*/{50}, /*null=*/{0}, pool.get());
    ManifestEntry entry_keep(
        /*kind=*/FileKind::Add(), /*partition=*/BinaryRow::EmptyRow(), /*bucket=*/0,
        /*total_buckets=*/1,
        std::make_shared<DataFileMeta>(
            /*file_name=*/"schema0_name_keep", /*file_size=*/1024, /*row_count=*/10,
            /*min_key=*/BinaryRow::EmptyRow(), /*max_key=*/BinaryRow::EmptyRow(),
            /*key_stats=*/SimpleStats::EmptyStats(),
            /*value_stats=*/value_stats_keep,
            /*min_sequence_number=*/0,
            /*max_sequence_number=*/10,
            /*schema_id=*/0,
            /*level=*/1,
            /*extra_files=*/std::vector<std::optional<std::string>>(),
            /*creation_time=*/Timestamp(0, 0),
            /*delete_row_count=*/std::nullopt,
            /*embedded_index=*/nullptr,
            /*file_source=*/FileSource::Append(),
            /*value_stats_cols=*/value_stats_cols,
            /*external_path=*/std::nullopt,
            /*first_row_id=*/std::nullopt,
            /*write_cols=*/std::nullopt, /*column_max_sequence_numbers=*/std::nullopt));

    ASSERT_OK_AND_ASSIGN(bool keep, scan->FilterByStats(entry));
    ASSERT_FALSE(keep);

    ASSERT_OK_AND_ASSIGN(keep, scan->FilterByStats(entry_keep));
    ASSERT_TRUE(keep);
}

TEST_F(KeyValueFileStoreScanTest, TestFilterByValueFilterWithNewFieldUsesNullStats) {
    std::string table_path =
        paimon::test::GetDataDir() + "orc/pk_table_with_alter_table.db/pk_table_with_alter_table";
    std::vector<std::map<std::string, std::string>> partition_filters = {};

    // `e` only exists in schema-1. Schema-0 files expose it to stats filtering as all NULL.
    auto greater_than = PredicateBuilder::GreaterThan(/*field_index=*/7, /*field_name=*/"e",
                                                      FieldType::INT, Literal(30));
    auto scan_filter = std::make_shared<ScanFilter>(/*predicate=*/greater_than,
                                                    /*partition_filters=*/partition_filters,
                                                    /*bucket_filter=*/0);
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<KeyValueFileStoreScan> scan,
                         CreateFileStoreScan(table_path, scan_filter,
                                             /*table_schema_id=*/1, /*snapshot_id=*/6));
    scan->EnableValueFilter();

    auto pool = GetDefaultPool();
    SimpleStats value_stats = BinaryRowGenerator::GenerateStats(
        /*min=*/{10}, /*max=*/{20}, /*null=*/{0}, pool.get());
    std::vector<std::string> value_stats_cols = {"b"};
    ManifestEntry old_schema_entry(
        /*kind=*/FileKind::Add(), /*partition=*/BinaryRow::EmptyRow(), /*bucket=*/0,
        /*total_buckets=*/1,
        std::make_shared<DataFileMeta>(
            /*file_name=*/"schema0_missing_e", /*file_size=*/1024, /*row_count=*/10,
            /*min_key=*/BinaryRow::EmptyRow(), /*max_key=*/BinaryRow::EmptyRow(),
            /*key_stats=*/SimpleStats::EmptyStats(),
            /*value_stats=*/value_stats,
            /*min_sequence_number=*/0,
            /*max_sequence_number=*/10,
            /*schema_id=*/0,
            /*level=*/1,
            /*extra_files=*/std::vector<std::optional<std::string>>(),
            /*creation_time=*/Timestamp(0, 0),
            /*delete_row_count=*/std::nullopt,
            /*embedded_index=*/nullptr,
            /*file_source=*/FileSource::Append(),
            /*value_stats_cols=*/value_stats_cols,
            /*external_path=*/std::nullopt,
            /*first_row_id=*/std::nullopt,
            /*write_cols=*/std::nullopt, /*column_max_sequence_numbers=*/std::nullopt));

    ASSERT_OK_AND_ASSIGN(bool keep, scan->FilterByStats(old_schema_entry));
    ASSERT_FALSE(keep);

    auto is_null = PredicateBuilder::IsNull(/*field_index=*/7, /*field_name=*/"e", FieldType::INT);
    scan_filter = std::make_shared<ScanFilter>(/*predicate=*/is_null,
                                               /*partition_filters=*/partition_filters,
                                               /*bucket_filter=*/0);
    ASSERT_OK_AND_ASSIGN(scan, CreateFileStoreScan(table_path, scan_filter,
                                                   /*table_schema_id=*/1, /*snapshot_id=*/6));
    scan->EnableValueFilter();
    ASSERT_OK_AND_ASSIGN(keep, scan->FilterByStats(old_schema_entry));
    ASSERT_TRUE(keep);
}

TEST_F(KeyValueFileStoreScanTest, TestCompositePrimaryKeyTuplePruning) {
    auto schema = DataField::ConvertDataFieldsToArrowSchema(
        {DataField(0, arrow::field("pk_prefix", arrow::utf8(), /*nullable=*/false)),
         DataField(1, arrow::field("pk_id", arrow::utf8(), /*nullable=*/false)),
         DataField(2, arrow::field("v", arrow::int64()))});
    std::map<std::string, std::string> options = {{"bucket", "4"}};
    ASSERT_OK_AND_ASSIGN(CoreOptions core_options, CoreOptions::FromMap(options));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<TableSchema> table_schema,
                         TableSchema::Create(/*schema_id=*/0, schema, /*partition_keys=*/{},
                                             /*primary_keys=*/{"pk_prefix", "pk_id"}, options));
    std::shared_ptr<Executor> executor = CreateDefaultExecutor();

    auto make_entry = [&](const std::string& file_name, const BinaryRow& min_key,
                          const BinaryRow& max_key, const std::string& stat_min_prefix,
                          const std::string& stat_max_prefix, const std::string& stat_min_id,
                          const std::string& stat_max_id, int32_t bucket = 0,
                          int64_t schema_id = 0) {
        SimpleStats key_stats = BinaryRowGenerator::GenerateStats(
            {stat_min_prefix, stat_min_id}, {stat_max_prefix, stat_max_id}, {0, 0}, pool_.get());
        return ManifestEntry(
            /*kind=*/FileKind::Add(), /*partition=*/BinaryRow::EmptyRow(), /*bucket=*/bucket,
            /*total_buckets=*/4,
            std::make_shared<DataFileMeta>(
                file_name, /*file_size=*/1024, /*row_count=*/100, min_key, max_key, key_stats,
                /*value_stats=*/SimpleStats::EmptyStats(), /*min_sequence_number=*/0,
                /*max_sequence_number=*/99, /*schema_id=*/schema_id, /*level=*/5,
                /*extra_files=*/std::vector<std::optional<std::string>>(),
                /*creation_time=*/Timestamp(0, 0), /*delete_row_count=*/0,
                /*embedded_index=*/nullptr, /*file_source=*/FileSource::Compact(),
                /*value_stats_cols=*/std::nullopt, /*external_path=*/std::nullopt,
                /*first_row_id=*/std::nullopt, /*write_cols=*/std::nullopt,
                /*column_max_sequence_numbers=*/std::nullopt));
    };

    // Three L5 files with a cross-prefix boundary file (-13) whose per-column key_stats cover
    // both prefixes ["", "canary"] and wide ids ["1000", "9999"].
    ManifestEntry file_12 = make_entry(
        "data-12.parquet",
        BinaryRowGenerator::GenerateRow({std::string(""), std::string("7700")}, pool_.get()),
        BinaryRowGenerator::GenerateRow({std::string(""), std::string("7709")}, pool_.get()), "",
        "", "7700", "7709");
    ManifestEntry file_13 = make_entry(
        "data-13.parquet",
        BinaryRowGenerator::GenerateRow({std::string(""), std::string("7709")}, pool_.get()),
        BinaryRowGenerator::GenerateRow({std::string("canary"), std::string("7667")}, pool_.get()),
        "", "canary", "1000", "9999");
    ManifestEntry file_14 = make_entry(
        "data-14.parquet",
        BinaryRowGenerator::GenerateRow({std::string("canary"), std::string("7667")}, pool_.get()),
        BinaryRowGenerator::GenerateRow({std::string("canary"), std::string("9487")}, pool_.get()),
        "canary", "canary", "7667", "9487");

    auto make_scan = [&](const std::shared_ptr<Predicate>& predicate)
        -> Result<std::unique_ptr<KeyValueFileStoreScan>> {
        auto scan_filter = std::make_shared<ScanFilter>(
            predicate, std::vector<std::map<std::string, std::string>>(), std::nullopt);
        return KeyValueFileStoreScan::Create(
            /*snapshot_manager=*/nullptr, /*schema_manager=*/nullptr,
            /*manifest_list=*/nullptr, /*manifest_file=*/nullptr, table_schema, schema, scan_filter,
            core_options, executor, pool_);
    };

    auto make_point_predicate = [](const std::string& prefix, const std::string& id,
                                   bool reversed = false) {
        auto eq_prefix = PredicateBuilder::Equal(
            0, "pk_prefix", FieldType::STRING,
            Literal(FieldType::STRING, prefix.data(), static_cast<int32_t>(prefix.size())));
        auto eq_id = PredicateBuilder::Equal(
            1, "pk_id", FieldType::STRING,
            Literal(FieldType::STRING, id.data(), static_cast<int32_t>(id.size())));
        if (reversed) {
            return PredicateBuilder::And({eq_id, eq_prefix}).value();
        }
        return PredicateBuilder::And({eq_prefix, eq_id}).value();
    };

    // ("", "7705") -> ONLY -12 survives; -13 is pruned by tuple bounds, -14 is pruned by key_stats.
    {
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<KeyValueFileStoreScan> scan,
                             make_scan(make_point_predicate("", "7705")));
        ASSERT_OK_AND_ASSIGN(bool keep_12, scan->FilterByStats(file_12));
        ASSERT_OK_AND_ASSIGN(bool keep_13, scan->FilterByStats(file_13));
        ASSERT_OK_AND_ASSIGN(bool keep_14, scan->FilterByStats(file_14));
        ASSERT_TRUE(keep_12);
        ASSERT_FALSE(keep_13);
        ASSERT_FALSE(keep_14);

        // Replacing key_filter_ via WithKeyFilter() must reset key_tuple_filter_ so stale tuple
        // bounds from ("", "7705") cannot falsely prune file_13 for a new predicate.
        auto new_key_filter =
            std::dynamic_pointer_cast<PredicateFilter>(make_point_predicate("canary", "5000"));
        ASSERT_NE(new_key_filter, nullptr);
        scan->WithKeyFilter(new_key_filter);
        ASSERT_EQ(scan->key_tuple_filter_, nullptr);
        ASSERT_OK_AND_ASSIGN(bool keep_13_after_replace, scan->FilterByStats(file_13));
        ASSERT_TRUE(keep_13_after_replace);
    }

    // Clearing key_filter_ via WithKeyFilter(nullptr) must also reset key_tuple_filter_.
    {
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<KeyValueFileStoreScan> scan,
                             make_scan(make_point_predicate("", "7705")));
        ASSERT_NE(scan->key_tuple_filter_, nullptr);
        ASSERT_OK_AND_ASSIGN(bool keep_13_before_clear, scan->FilterByStats(file_13));
        ASSERT_FALSE(keep_13_before_clear);
        scan->WithKeyFilter(nullptr);
        ASSERT_EQ(scan->key_tuple_filter_, nullptr);
        ASSERT_OK_AND_ASSIGN(bool keep_13_after_clear, scan->FilterByStats(file_13));
        ASSERT_TRUE(keep_13_after_clear);
    }

    // Reversed AND operand order (eq_id AND eq_prefix) must produce identical tuple pruning.
    {
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<KeyValueFileStoreScan> scan,
                             make_scan(make_point_predicate("", "7705", /*reversed=*/true)));
        ASSERT_OK_AND_ASSIGN(bool keep_12, scan->FilterByStats(file_12));
        ASSERT_OK_AND_ASSIGN(bool keep_13, scan->FilterByStats(file_13));
        ASSERT_OK_AND_ASSIGN(bool keep_14, scan->FilterByStats(file_14));
        ASSERT_TRUE(keep_12);
        ASSERT_FALSE(keep_13);
        ASSERT_FALSE(keep_14);
    }

    // ("canary", "8000") -> ONLY -14 survives; -12 is pruned by key_stats, -13 by tuple bounds.
    {
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<KeyValueFileStoreScan> scan,
                             make_scan(make_point_predicate("canary", "8000")));
        ASSERT_OK_AND_ASSIGN(bool keep_12, scan->FilterByStats(file_12));
        ASSERT_OK_AND_ASSIGN(bool keep_13, scan->FilterByStats(file_13));
        ASSERT_OK_AND_ASSIGN(bool keep_14, scan->FilterByStats(file_14));
        ASSERT_FALSE(keep_12);
        ASSERT_FALSE(keep_13);
        ASSERT_TRUE(keep_14);
    }

    // ("", "7709") -> inclusive boundary: -12 and -13 survive, -14 pruned.
    {
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<KeyValueFileStoreScan> scan,
                             make_scan(make_point_predicate("", "7709")));
        ASSERT_OK_AND_ASSIGN(bool keep_12, scan->FilterByStats(file_12));
        ASSERT_OK_AND_ASSIGN(bool keep_13, scan->FilterByStats(file_13));
        ASSERT_OK_AND_ASSIGN(bool keep_14, scan->FilterByStats(file_14));
        ASSERT_TRUE(keep_12);
        ASSERT_TRUE(keep_13);
        ASSERT_FALSE(keep_14);
    }

    // ("canary", "5000") -> inside cross-prefix file -13 only.
    {
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<KeyValueFileStoreScan> scan,
                             make_scan(make_point_predicate("canary", "5000")));
        ASSERT_OK_AND_ASSIGN(bool keep_12, scan->FilterByStats(file_12));
        ASSERT_OK_AND_ASSIGN(bool keep_13, scan->FilterByStats(file_13));
        ASSERT_OK_AND_ASSIGN(bool keep_14, scan->FilterByStats(file_14));
        ASSERT_FALSE(keep_12);
        ASSERT_TRUE(keep_13);
        ASSERT_FALSE(keep_14);
    }

    // ("canary", "7667") -> inclusive boundary: -13 and -14 survive, -12 pruned.
    {
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<KeyValueFileStoreScan> scan,
                             make_scan(make_point_predicate("canary", "7667")));
        ASSERT_OK_AND_ASSIGN(bool keep_12, scan->FilterByStats(file_12));
        ASSERT_OK_AND_ASSIGN(bool keep_13, scan->FilterByStats(file_13));
        ASSERT_OK_AND_ASSIGN(bool keep_14, scan->FilterByStats(file_14));
        ASSERT_FALSE(keep_12);
        ASSERT_TRUE(keep_13);
        ASSERT_TRUE(keep_14);
    }

    // OR predicate must safely fall back to key_stats without over-pruning.
    {
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> or_pred,
                             PredicateBuilder::Or({make_point_predicate("", "7705"),
                                                   make_point_predicate("canary", "8000")}));
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<KeyValueFileStoreScan> scan, make_scan(or_pred));
        ASSERT_OK_AND_ASSIGN(bool keep_12, scan->FilterByStats(file_12));
        ASSERT_OK_AND_ASSIGN(bool keep_13, scan->FilterByStats(file_13));
        ASSERT_OK_AND_ASSIGN(bool keep_14, scan->FilterByStats(file_14));
        ASSERT_TRUE(keep_12);
        ASSERT_TRUE(keep_13);
        ASSERT_TRUE(keep_14);
    }

    // Missing leading key column (only pk_id = "7705") falls back safely to key_stats.
    {
        auto id_only = PredicateBuilder::Equal(1, "pk_id", FieldType::STRING,
                                               Literal(FieldType::STRING, "7705", 4));
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<KeyValueFileStoreScan> scan, make_scan(id_only));
        ASSERT_OK_AND_ASSIGN(bool keep_12, scan->FilterByStats(file_12));
        ASSERT_OK_AND_ASSIGN(bool keep_13, scan->FilterByStats(file_13));
        ASSERT_OK_AND_ASSIGN(bool keep_14, scan->FilterByStats(file_14));
        ASSERT_TRUE(keep_12);
        ASSERT_TRUE(keep_13);
        ASSERT_TRUE(keep_14);
    }

    // Empty min_key / max_key safely falls back to key_stats without pruning.
    {
        ManifestEntry empty_minmax =
            make_entry("data-empty-minmax.parquet", BinaryRow::EmptyRow(), BinaryRow::EmptyRow(),
                       "", "canary", "1000", "9999");
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<KeyValueFileStoreScan> scan,
                             make_scan(make_point_predicate("", "7705")));
        ASSERT_OK_AND_ASSIGN(bool keep_empty, scan->FilterByStats(empty_minmax));
        ASSERT_TRUE(keep_empty);
    }

    // Descending sequence.field.sort-order disables tuple pruning safely (falls back to key_stats),
    // because cross-batch primary-key merges are not ordered ascending.
    {
        std::map<std::string, std::string> desc_options = {
            {"bucket", "4"}, {Options::SEQUENCE_FIELD_SORT_ORDER, "descending"}};
        ASSERT_OK_AND_ASSIGN(CoreOptions desc_core_options, CoreOptions::FromMap(desc_options));
        ASSERT_OK_AND_ASSIGN(
            std::shared_ptr<TableSchema> desc_table_schema,
            TableSchema::Create(/*schema_id=*/0, schema, /*partition_keys=*/{},
                                /*primary_keys=*/{"pk_prefix", "pk_id"}, desc_options));
        auto desc_filter = std::make_shared<ScanFilter>(
            make_point_predicate("", "7705"), std::vector<std::map<std::string, std::string>>(),
            std::nullopt);
        ASSERT_OK_AND_ASSIGN(
            std::unique_ptr<KeyValueFileStoreScan> desc_scan,
            KeyValueFileStoreScan::Create(
                /*snapshot_manager=*/nullptr, /*schema_manager=*/nullptr,
                /*manifest_list=*/nullptr, /*manifest_file=*/nullptr, desc_table_schema, schema,
                desc_filter, desc_core_options, executor, pool_));
        // file_13 would be pruned by ascending tuple bounds, but must be kept via key_stats.
        ASSERT_OK_AND_ASSIGN(bool keep_desc_13, desc_scan->FilterByStats(file_13));
        // file_14 is still pruned by key_stats (pk_prefix stats ["canary", "canary"] exclude "").
        ASSERT_OK_AND_ASSIGN(bool keep_desc_14, desc_scan->FilterByStats(file_14));
        ASSERT_TRUE(keep_desc_13);
        ASSERT_FALSE(keep_desc_14);
    }

    // Mismatched schema_id must skip tuple pruning safely and fall back to key_stats.
    {
        ManifestEntry old_schema_file = make_entry(
            "data-old-schema.parquet",
            BinaryRowGenerator::GenerateRow({std::string(""), std::string("7709")}, pool_.get()),
            BinaryRowGenerator::GenerateRow({std::string("canary"), std::string("7667")},
                                            pool_.get()),
            "", "canary", "1000", "9999", /*bucket=*/0, /*schema_id=*/1);
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<KeyValueFileStoreScan> scan,
                             make_scan(make_point_predicate("", "7705")));
        ASSERT_OK_AND_ASSIGN(bool keep_old_schema, scan->FilterByStats(old_schema_file));
        ASSERT_TRUE(keep_old_schema);
    }

    // 3-column composite PK (pk0, pk1, pk2): leading 2-column equality prefix prunes boundary file.
    {
        auto schema3 = DataField::ConvertDataFieldsToArrowSchema(
            {DataField(0, arrow::field("pk0", arrow::utf8(), /*nullable=*/false)),
             DataField(1, arrow::field("pk1", arrow::utf8(), /*nullable=*/false)),
             DataField(2, arrow::field("pk2", arrow::int64(), /*nullable=*/false)),
             DataField(3, arrow::field("v", arrow::int64()))});
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<TableSchema> table_schema3,
                             TableSchema::Create(/*schema_id=*/0, schema3, /*partition_keys=*/{},
                                                 /*primary_keys=*/{"pk0", "pk1", "pk2"}, options));
        SimpleStats matching_key_stats = BinaryRowGenerator::GenerateStats(
            {std::string("a"), std::string("05"), static_cast<int64_t>(1)},
            {std::string("b"), std::string("99"), static_cast<int64_t>(1000)}, {0, 0, 0},
            pool_.get());
        ManifestEntry cross_boundary_3pk(
            /*kind=*/FileKind::Add(), /*partition=*/BinaryRow::EmptyRow(), /*bucket=*/0,
            /*total_buckets=*/4,
            std::make_shared<DataFileMeta>(
                "data-3pk-boundary.parquet", /*file_size=*/1024, /*row_count=*/100,
                BinaryRowGenerator::GenerateRow(
                    {std::string("a"), std::string("20"), static_cast<int64_t>(1)}, pool_.get()),
                BinaryRowGenerator::GenerateRow(
                    {std::string("b"), std::string("05"), static_cast<int64_t>(1000)}, pool_.get()),
                matching_key_stats, /*value_stats=*/SimpleStats::EmptyStats(),
                /*min_sequence_number=*/0, /*max_sequence_number=*/99, /*schema_id=*/0,
                /*level=*/5, /*extra_files=*/std::vector<std::optional<std::string>>(),
                /*creation_time=*/Timestamp(0, 0), /*delete_row_count=*/0,
                /*embedded_index=*/nullptr, /*file_source=*/FileSource::Compact(),
                /*value_stats_cols=*/std::nullopt, /*external_path=*/std::nullopt,
                /*first_row_id=*/std::nullopt, /*write_cols=*/std::nullopt,
                /*column_max_sequence_numbers=*/std::nullopt));
        ManifestEntry matching_3pk(
            /*kind=*/FileKind::Add(), /*partition=*/BinaryRow::EmptyRow(), /*bucket=*/0,
            /*total_buckets=*/4,
            std::make_shared<DataFileMeta>(
                "data-3pk-hit.parquet", /*file_size=*/1024, /*row_count=*/100,
                BinaryRowGenerator::GenerateRow(
                    {std::string("a"), std::string("05"), static_cast<int64_t>(1)}, pool_.get()),
                BinaryRowGenerator::GenerateRow(
                    {std::string("a"), std::string("20"), static_cast<int64_t>(1000)}, pool_.get()),
                matching_key_stats, /*value_stats=*/SimpleStats::EmptyStats(),
                /*min_sequence_number=*/0, /*max_sequence_number=*/99, /*schema_id=*/0,
                /*level=*/5, /*extra_files=*/std::vector<std::optional<std::string>>(),
                /*creation_time=*/Timestamp(0, 0), /*delete_row_count=*/0,
                /*embedded_index=*/nullptr, /*file_source=*/FileSource::Compact(),
                /*value_stats_cols=*/std::nullopt, /*external_path=*/std::nullopt,
                /*first_row_id=*/std::nullopt, /*write_cols=*/std::nullopt,
                /*column_max_sequence_numbers=*/std::nullopt));

        auto eq_pk0 = PredicateBuilder::Equal(0, "pk0", FieldType::STRING,
                                              Literal(FieldType::STRING, "a", 1));
        auto eq_pk1 = PredicateBuilder::Equal(1, "pk1", FieldType::STRING,
                                              Literal(FieldType::STRING, "10", 2));
        auto ge_pk2 = PredicateBuilder::GreaterOrEqual(2, "pk2", FieldType::BIGINT,
                                                       Literal(static_cast<int64_t>(50)));
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> prefix2_pred,
                             PredicateBuilder::And({eq_pk0, eq_pk1, ge_pk2}));
        auto scan_filter3 = std::make_shared<ScanFilter>(
            prefix2_pred, std::vector<std::map<std::string, std::string>>(), std::nullopt);
        ASSERT_OK_AND_ASSIGN(
            std::unique_ptr<KeyValueFileStoreScan> scan3,
            KeyValueFileStoreScan::Create(
                /*snapshot_manager=*/nullptr, /*schema_manager=*/nullptr,
                /*manifest_list=*/nullptr, /*manifest_file=*/nullptr, table_schema3, schema3,
                scan_filter3, core_options, executor, pool_));
        ASSERT_OK_AND_ASSIGN(bool keep_boundary, scan3->FilterByStats(cross_boundary_3pk));
        ASSERT_OK_AND_ASSIGN(bool keep_hit, scan3->FilterByStats(matching_3pk));
        ASSERT_FALSE(keep_boundary);
        ASSERT_TRUE(keep_hit);
    }

    // TIME composite primary key tuple pruning.
    {
        auto time_schema = DataField::ConvertDataFieldsToArrowSchema(
            {DataField(0, arrow::field("k0", arrow::int32(), /*nullable=*/false)),
             DataField(1, arrow::field("t0", arrow::time32(arrow::TimeUnit::MILLI),
                                       /*nullable=*/false)),
             DataField(2, arrow::field("v", arrow::int64()))});
        ASSERT_OK_AND_ASSIGN(
            std::shared_ptr<TableSchema> time_table_schema,
            TableSchema::Create(/*schema_id=*/0, time_schema, /*partition_keys=*/{},
                                /*primary_keys=*/{"k0", "t0"}, options));
        SimpleStats time_key_stats = BinaryRowGenerator::GenerateStats(
            {static_cast<int32_t>(1), static_cast<int32_t>(100)},
            {static_cast<int32_t>(2), static_cast<int32_t>(900)}, {0, 0}, pool_.get());
        ManifestEntry time_boundary(
            /*kind=*/FileKind::Add(), /*partition=*/BinaryRow::EmptyRow(), /*bucket=*/0,
            /*total_buckets=*/4,
            std::make_shared<DataFileMeta>(
                "data-time-boundary.parquet", /*file_size=*/1024, /*row_count=*/10,
                BinaryRowGenerator::GenerateRow(
                    {static_cast<int32_t>(1), static_cast<int32_t>(500)}, pool_.get()),
                BinaryRowGenerator::GenerateRow(
                    {static_cast<int32_t>(2), static_cast<int32_t>(100)}, pool_.get()),
                time_key_stats, /*value_stats=*/SimpleStats::EmptyStats(),
                /*min_sequence_number=*/0, /*max_sequence_number=*/9, /*schema_id=*/0, /*level=*/5,
                /*extra_files=*/std::vector<std::optional<std::string>>(),
                /*creation_time=*/Timestamp(0, 0), /*delete_row_count=*/0,
                /*embedded_index=*/nullptr, /*file_source=*/FileSource::Compact(),
                /*value_stats_cols=*/std::nullopt, /*external_path=*/std::nullopt,
                /*first_row_id=*/std::nullopt, /*write_cols=*/std::nullopt,
                /*column_max_sequence_numbers=*/std::nullopt));
        auto eq_k0 = PredicateBuilder::Equal(0, "k0", FieldType::INT, Literal(1));
        auto eq_t0 =
            PredicateBuilder::Equal(1, "t0", FieldType::TIME, Literal(FieldType::TIME, 200));
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> time_pred,
                             PredicateBuilder::And({eq_k0, eq_t0}));
        auto time_scan_filter = std::make_shared<ScanFilter>(
            time_pred, std::vector<std::map<std::string, std::string>>(), std::nullopt);
        ASSERT_OK_AND_ASSIGN(
            std::unique_ptr<KeyValueFileStoreScan> time_scan,
            KeyValueFileStoreScan::Create(
                /*snapshot_manager=*/nullptr, /*schema_manager=*/nullptr,
                /*manifest_list=*/nullptr, /*manifest_file=*/nullptr, time_table_schema,
                time_schema, time_scan_filter, core_options, executor, pool_));
        ASSERT_OK_AND_ASSIGN(bool keep_time_boundary, time_scan->FilterByStats(time_boundary));
        ASSERT_FALSE(keep_time_boundary);
    }

    // POSTPONE_BUCKET (-2) files are written unsorted, so tuple pruning must be skipped safely.
    {
        ManifestEntry postpone_entry = make_entry(
            "data-postpone.parquet",
            BinaryRowGenerator::GenerateRow({std::string("canary"), std::string("9487")},
                                            pool_.get()),
            BinaryRowGenerator::GenerateRow({std::string(""), std::string("1000")}, pool_.get()),
            "", "canary", "1000", "9487", BucketModeDefine::POSTPONE_BUCKET);
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<KeyValueFileStoreScan> scan_empty_prefix,
                             make_scan(make_point_predicate("", "7705")));
        ASSERT_OK_AND_ASSIGN(bool keep_empty_prefix,
                             scan_empty_prefix->FilterByStats(postpone_entry));
        ASSERT_TRUE(keep_empty_prefix);

        ASSERT_OK_AND_ASSIGN(std::unique_ptr<KeyValueFileStoreScan> scan_canary,
                             make_scan(make_point_predicate("canary", "8000")));
        ASSERT_OK_AND_ASSIGN(bool keep_canary, scan_canary->FilterByStats(postpone_entry));
        ASSERT_TRUE(keep_canary);
    }

    // NULL values in min_key / max_key compared prefix fields must skip tuple pruning safely.
    {
        ManifestEntry null_in_min = make_entry(
            "data-null-min.parquet",
            BinaryRowGenerator::GenerateRow({std::string(""), NullType()}, pool_.get()),
            BinaryRowGenerator::GenerateRow({std::string(""), std::string("7700")}, pool_.get()),
            "", "canary", "1000", "9999");
        ManifestEntry null_in_max = make_entry(
            "data-null-max.parquet",
            BinaryRowGenerator::GenerateRow({std::string("canary"), std::string("7667")},
                                            pool_.get()),
            BinaryRowGenerator::GenerateRow({NullType(), std::string("9487")}, pool_.get()), "",
            "canary", "1000", "9999");
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<KeyValueFileStoreScan> scan,
                             make_scan(make_point_predicate("", "7705")));
        ASSERT_OK_AND_ASSIGN(bool keep_null_min, scan->FilterByStats(null_in_min));
        ASSERT_OK_AND_ASSIGN(bool keep_null_max, scan->FilterByStats(null_in_max));
        ASSERT_TRUE(keep_null_min);
        ASSERT_TRUE(keep_null_max);
    }

    // Leading floating-point PK disables tuple pruning (including finite queries where an interior
    // NaN can leave min_key/max_key non-monotonic), and mid-key FLOAT/DOUBLE stops the prefix
    // before the floating-point column while still pruning on the preceding safe prefix.
    {
        auto float_schema = DataField::ConvertDataFieldsToArrowSchema(
            {DataField(0, arrow::field("fk", arrow::float64(), /*nullable=*/false)),
             DataField(1, arrow::field("ik", arrow::int32(), /*nullable=*/false)),
             DataField(2, arrow::field("v", arrow::int64()))});
        ASSERT_OK_AND_ASSIGN(
            std::shared_ptr<TableSchema> float_table_schema,
            TableSchema::Create(/*schema_id=*/0, float_schema, /*partition_keys=*/{},
                                /*primary_keys=*/{"fk", "ik"}, options));
        const double kNan = std::numeric_limits<double>::quiet_NaN();
        SimpleStats float_key_stats = BinaryRowGenerator::GenerateStats(
            {static_cast<double>(0.0), static_cast<int32_t>(0)},
            {static_cast<double>(5.0), static_cast<int32_t>(10)}, {0, 0}, pool_.get());
        auto make_float_entry = [&](const std::string& name, const BinaryRow& min_key,
                                    const BinaryRow& max_key, const SimpleStats& key_stats) {
            return ManifestEntry(
                /*kind=*/FileKind::Add(), /*partition=*/BinaryRow::EmptyRow(), /*bucket=*/0,
                /*total_buckets=*/4,
                std::make_shared<DataFileMeta>(
                    name, /*file_size=*/1024, /*row_count=*/3, min_key, max_key, key_stats,
                    /*value_stats=*/SimpleStats::EmptyStats(), /*min_sequence_number=*/0,
                    /*max_sequence_number=*/2, /*schema_id=*/0, /*level=*/5,
                    /*extra_files=*/std::vector<std::optional<std::string>>(),
                    /*creation_time=*/Timestamp(0, 0), /*delete_row_count=*/0,
                    /*embedded_index=*/nullptr, /*file_source=*/FileSource::Compact(),
                    /*value_stats_cols=*/std::nullopt, /*external_path=*/std::nullopt,
                    /*first_row_id=*/std::nullopt, /*write_cols=*/std::nullopt,
                    /*column_max_sequence_numbers=*/std::nullopt));
        };

        auto eq_fk = PredicateBuilder::Equal(0, "fk", FieldType::DOUBLE, Literal(1.0));
        auto eq_ik = PredicateBuilder::Equal(1, "ik", FieldType::INT, Literal(0));
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> float_pred,
                             PredicateBuilder::And({eq_fk, eq_ik}));
        auto float_scan_filter = std::make_shared<ScanFilter>(
            float_pred, std::vector<std::map<std::string, std::string>>(), std::nullopt);
        ASSERT_OK_AND_ASSIGN(
            std::unique_ptr<KeyValueFileStoreScan> float_scan,
            KeyValueFileStoreScan::Create(
                /*snapshot_manager=*/nullptr, /*schema_manager=*/nullptr,
                /*manifest_list=*/nullptr, /*manifest_file=*/nullptr, float_table_schema,
                float_schema, float_scan_filter, core_options, executor, pool_));

        // Interior-NaN safety: even with finite endpoints min_key=(2.0, 0), max_key=(4.0, 0) and
        // finite query fk=1.0, tuple pruning is disabled so broad key_stats keeps the file.
        ManifestEntry interior_nan_entry =
            make_float_entry("data-interior-nan.parquet",
                             BinaryRowGenerator::GenerateRow(
                                 {static_cast<double>(2.0), static_cast<int32_t>(0)}, pool_.get()),
                             BinaryRowGenerator::GenerateRow(
                                 {static_cast<double>(4.0), static_cast<int32_t>(0)}, pool_.get()),
                             float_key_stats);
        ASSERT_OK_AND_ASSIGN(bool keep_interior_nan, float_scan->FilterByStats(interior_nan_entry));
        ASSERT_TRUE(keep_interior_nan);

        // NaN endpoints, NaN query literal, and signed zero (-0.0 / +0.0) also skip safely.
        ManifestEntry nan_min_entry = make_float_entry(
            "data-nan-min.parquet",
            BinaryRowGenerator::GenerateRow({kNan, static_cast<int32_t>(0)}, pool_.get()),
            BinaryRowGenerator::GenerateRow({static_cast<double>(2.0), static_cast<int32_t>(0)},
                                            pool_.get()),
            float_key_stats);
        ASSERT_OK_AND_ASSIGN(bool keep_nan_min, float_scan->FilterByStats(nan_min_entry));
        ASSERT_TRUE(keep_nan_min);

        ManifestEntry nan_max_entry = make_float_entry(
            "data-nan-max.parquet",
            BinaryRowGenerator::GenerateRow({static_cast<double>(2.0), static_cast<int32_t>(0)},
                                            pool_.get()),
            BinaryRowGenerator::GenerateRow({kNan, static_cast<int32_t>(0)}, pool_.get()),
            float_key_stats);
        ASSERT_OK_AND_ASSIGN(bool keep_nan_max, float_scan->FilterByStats(nan_max_entry));
        ASSERT_TRUE(keep_nan_max);

        SimpleStats unknown_float_key_stats = BinaryRowGenerator::GenerateStats(
            {NullType(), NullType()}, {NullType(), NullType()}, {0, 0}, pool_.get());
        ManifestEntry nan_query_entry =
            make_float_entry("data-nan-query.parquet",
                             BinaryRowGenerator::GenerateRow(
                                 {static_cast<double>(1.0), static_cast<int32_t>(0)}, pool_.get()),
                             BinaryRowGenerator::GenerateRow(
                                 {static_cast<double>(2.0), static_cast<int32_t>(0)}, pool_.get()),
                             unknown_float_key_stats);
        ASSERT_OK_AND_ASSIGN(
            std::shared_ptr<Predicate> nan_query_pred,
            PredicateBuilder::And(
                {PredicateBuilder::Equal(0, "fk", FieldType::DOUBLE, Literal(kNan)),
                 PredicateBuilder::Equal(1, "ik", FieldType::INT, Literal(0))}));
        auto nan_query_filter = std::make_shared<ScanFilter>(
            nan_query_pred, std::vector<std::map<std::string, std::string>>(), std::nullopt);
        ASSERT_OK_AND_ASSIGN(
            std::unique_ptr<KeyValueFileStoreScan> nan_query_scan,
            KeyValueFileStoreScan::Create(
                /*snapshot_manager=*/nullptr, /*schema_manager=*/nullptr,
                /*manifest_list=*/nullptr, /*manifest_file=*/nullptr, float_table_schema,
                float_schema, nan_query_filter, core_options, executor, pool_));
        ASSERT_OK_AND_ASSIGN(bool keep_nan_query, nan_query_scan->FilterByStats(nan_query_entry));
        ASSERT_TRUE(keep_nan_query);

        SimpleStats zero_key_stats = BinaryRowGenerator::GenerateStats(
            {static_cast<double>(-1.0), static_cast<int32_t>(0)},
            {static_cast<double>(1.0), static_cast<int32_t>(10)}, {0, 0}, pool_.get());
        ManifestEntry pos_zero_entry =
            make_float_entry("data-pos-zero.parquet",
                             BinaryRowGenerator::GenerateRow(
                                 {static_cast<double>(0.0), static_cast<int32_t>(5)}, pool_.get()),
                             BinaryRowGenerator::GenerateRow(
                                 {static_cast<double>(1.0), static_cast<int32_t>(0)}, pool_.get()),
                             zero_key_stats);
        ASSERT_OK_AND_ASSIGN(
            std::shared_ptr<Predicate> neg_zero_pred,
            PredicateBuilder::And(
                {PredicateBuilder::Equal(0, "fk", FieldType::DOUBLE, Literal(-0.0)),
                 PredicateBuilder::Equal(1, "ik", FieldType::INT, Literal(5))}));
        auto neg_zero_filter = std::make_shared<ScanFilter>(
            neg_zero_pred, std::vector<std::map<std::string, std::string>>(), std::nullopt);
        ASSERT_OK_AND_ASSIGN(
            std::unique_ptr<KeyValueFileStoreScan> neg_zero_scan,
            KeyValueFileStoreScan::Create(
                /*snapshot_manager=*/nullptr, /*schema_manager=*/nullptr,
                /*manifest_list=*/nullptr, /*manifest_file=*/nullptr, float_table_schema,
                float_schema, neg_zero_filter, core_options, executor, pool_));
        ASSERT_OK_AND_ASSIGN(bool keep_zero, neg_zero_scan->FilterByStats(pos_zero_entry));
        ASSERT_TRUE(keep_zero);

        // Composite PK (STRING, DOUBLE, BIGINT): k0='a' still prunes [("b", 0.0, 0), ("c", 9.0,
        // 99)], while [("a", 2.0, 0), ("a", 4.0, 99)] is kept because DOUBLE stops the prefix.
        auto mid_float_schema = DataField::ConvertDataFieldsToArrowSchema(
            {DataField(0, arrow::field("k0", arrow::utf8(), /*nullable=*/false)),
             DataField(1, arrow::field("k1", arrow::float64(), /*nullable=*/false)),
             DataField(2, arrow::field("k2", arrow::int64(), /*nullable=*/false)),
             DataField(3, arrow::field("v", arrow::int64()))});
        ASSERT_OK_AND_ASSIGN(
            std::shared_ptr<TableSchema> mid_float_table_schema,
            TableSchema::Create(/*schema_id=*/0, mid_float_schema, /*partition_keys=*/{},
                                /*primary_keys=*/{"k0", "k1", "k2"}, options));
        SimpleStats mid_float_stats = BinaryRowGenerator::GenerateStats(
            {std::string("0"), static_cast<double>(0.0), static_cast<int64_t>(0)},
            {std::string("z"), static_cast<double>(10.0), static_cast<int64_t>(100)}, {0, 0, 0},
            pool_.get());
        auto make_mid_float_entry = [&](const std::string& name, const BinaryRow& min_key,
                                        const BinaryRow& max_key) {
            return ManifestEntry(
                /*kind=*/FileKind::Add(), /*partition=*/BinaryRow::EmptyRow(), /*bucket=*/0,
                /*total_buckets=*/4,
                std::make_shared<DataFileMeta>(
                    name, /*file_size=*/1024, /*row_count=*/10, min_key, max_key, mid_float_stats,
                    /*value_stats=*/SimpleStats::EmptyStats(), /*min_sequence_number=*/0,
                    /*max_sequence_number=*/9, /*schema_id=*/0, /*level=*/5,
                    /*extra_files=*/std::vector<std::optional<std::string>>(),
                    /*creation_time=*/Timestamp(0, 0), /*delete_row_count=*/0,
                    /*embedded_index=*/nullptr, /*file_source=*/FileSource::Compact(),
                    /*value_stats_cols=*/std::nullopt, /*external_path=*/std::nullopt,
                    /*first_row_id=*/std::nullopt, /*write_cols=*/std::nullopt,
                    /*column_max_sequence_numbers=*/std::nullopt));
        };
        ManifestEntry mid_float_pruned = make_mid_float_entry(
            "data-mid-float-pruned.parquet",
            BinaryRowGenerator::GenerateRow(
                {std::string("b"), static_cast<double>(0.0), static_cast<int64_t>(0)}, pool_.get()),
            BinaryRowGenerator::GenerateRow(
                {std::string("c"), static_cast<double>(9.0), static_cast<int64_t>(99)},
                pool_.get()));
        ManifestEntry mid_float_kept = make_mid_float_entry(
            "data-mid-float-kept.parquet",
            BinaryRowGenerator::GenerateRow(
                {std::string("a"), static_cast<double>(2.0), static_cast<int64_t>(0)}, pool_.get()),
            BinaryRowGenerator::GenerateRow(
                {std::string("a"), static_cast<double>(4.0), static_cast<int64_t>(99)},
                pool_.get()));
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> mid_float_pred,
                             PredicateBuilder::And(
                                 {PredicateBuilder::Equal(0, "k0", FieldType::STRING,
                                                          Literal(FieldType::STRING, "a", 1)),
                                  PredicateBuilder::Equal(1, "k1", FieldType::DOUBLE, Literal(1.0)),
                                  PredicateBuilder::Equal(2, "k2", FieldType::BIGINT,
                                                          Literal(static_cast<int64_t>(42)))}));
        auto mid_float_filter = std::make_shared<ScanFilter>(
            mid_float_pred, std::vector<std::map<std::string, std::string>>(), std::nullopt);
        ASSERT_OK_AND_ASSIGN(
            std::unique_ptr<KeyValueFileStoreScan> mid_float_scan,
            KeyValueFileStoreScan::Create(
                /*snapshot_manager=*/nullptr, /*schema_manager=*/nullptr,
                /*manifest_list=*/nullptr, /*manifest_file=*/nullptr, mid_float_table_schema,
                mid_float_schema, mid_float_filter, core_options, executor, pool_));
        ASSERT_OK_AND_ASSIGN(bool keep_mid_pruned, mid_float_scan->FilterByStats(mid_float_pruned));
        ASSERT_OK_AND_ASSIGN(bool keep_mid_kept, mid_float_scan->FilterByStats(mid_float_kept));
        ASSERT_FALSE(keep_mid_pruned);
        ASSERT_TRUE(keep_mid_kept);
    }

    // Missing intermediate primary key field: with composite PK (pk0, pk1, pk2) and predicate
    // pk0 = 'a' AND pk2 = 50, only pk0 is used for tuple pruning and pk2 is excluded because pk1
    // is missing.
    {
        auto schema3 = DataField::ConvertDataFieldsToArrowSchema(
            {DataField(0, arrow::field("pk0", arrow::utf8(), /*nullable=*/false)),
             DataField(1, arrow::field("pk1", arrow::utf8(), /*nullable=*/false)),
             DataField(2, arrow::field("pk2", arrow::int64(), /*nullable=*/false)),
             DataField(3, arrow::field("v", arrow::int64()))});
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<TableSchema> table_schema3,
                             TableSchema::Create(/*schema_id=*/0, schema3, /*partition_keys=*/{},
                                                 /*primary_keys=*/{"pk0", "pk1", "pk2"}, options));
        SimpleStats wide_key_stats = BinaryRowGenerator::GenerateStats(
            {std::string("0"), std::string("01"), static_cast<int64_t>(0)},
            {std::string("z"), std::string("99"), static_cast<int64_t>(100)}, {0, 0, 0},
            pool_.get());
        auto make_3pk_entry = [&](const std::string& name, const BinaryRow& min_key,
                                  const BinaryRow& max_key) {
            return ManifestEntry(
                /*kind=*/FileKind::Add(), /*partition=*/BinaryRow::EmptyRow(), /*bucket=*/0,
                /*total_buckets=*/4,
                std::make_shared<DataFileMeta>(
                    name, /*file_size=*/1024, /*row_count=*/100, min_key, max_key, wide_key_stats,
                    /*value_stats=*/SimpleStats::EmptyStats(), /*min_sequence_number=*/0,
                    /*max_sequence_number=*/99, /*schema_id=*/0, /*level=*/5,
                    /*extra_files=*/std::vector<std::optional<std::string>>(),
                    /*creation_time=*/Timestamp(0, 0), /*delete_row_count=*/0,
                    /*embedded_index=*/nullptr, /*file_source=*/FileSource::Compact(),
                    /*value_stats_cols=*/std::nullopt, /*external_path=*/std::nullopt,
                    /*first_row_id=*/std::nullopt, /*write_cols=*/std::nullopt,
                    /*column_max_sequence_numbers=*/std::nullopt));
        };

        // File spans [('a', '01', 100), ('a', '99', 10)]: pk2=50 lies below min_key.pk2 (100) and
        // above max_key.pk2 (10), yet ('a', '50', 50) lies inside the file. Must be kept.
        ManifestEntry gap_keep = make_3pk_entry(
            "data-3pk-gap-keep.parquet",
            BinaryRowGenerator::GenerateRow(
                {std::string("a"), std::string("01"), static_cast<int64_t>(100)}, pool_.get()),
            BinaryRowGenerator::GenerateRow(
                {std::string("a"), std::string("99"), static_cast<int64_t>(10)}, pool_.get()));
        // Wide key_stats pass, so these two files are pruned solely by the 1-column prefix pk0='a'.
        ManifestEntry gap_pruned_below = make_3pk_entry(
            "data-3pk-gap-pruned-below.parquet",
            BinaryRowGenerator::GenerateRow(
                {std::string("b"), std::string("01"), static_cast<int64_t>(50)}, pool_.get()),
            BinaryRowGenerator::GenerateRow(
                {std::string("c"), std::string("99"), static_cast<int64_t>(50)}, pool_.get()));
        ManifestEntry gap_pruned_above = make_3pk_entry(
            "data-3pk-gap-pruned-above.parquet",
            BinaryRowGenerator::GenerateRow(
                {std::string("0"), std::string("01"), static_cast<int64_t>(50)}, pool_.get()),
            BinaryRowGenerator::GenerateRow(
                {std::string("9"), std::string("99"), static_cast<int64_t>(50)}, pool_.get()));

        auto eq_pk0 = PredicateBuilder::Equal(0, "pk0", FieldType::STRING,
                                              Literal(FieldType::STRING, "a", 1));
        auto eq_pk2 =
            PredicateBuilder::Equal(2, "pk2", FieldType::BIGINT, Literal(static_cast<int64_t>(50)));
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> gap_pred,
                             PredicateBuilder::And({eq_pk0, eq_pk2}));
        auto gap_filter = std::make_shared<ScanFilter>(
            gap_pred, std::vector<std::map<std::string, std::string>>(), std::nullopt);
        ASSERT_OK_AND_ASSIGN(
            std::unique_ptr<KeyValueFileStoreScan> gap_scan,
            KeyValueFileStoreScan::Create(
                /*snapshot_manager=*/nullptr, /*schema_manager=*/nullptr,
                /*manifest_list=*/nullptr, /*manifest_file=*/nullptr, table_schema3, schema3,
                gap_filter, core_options, executor, pool_));
        ASSERT_OK_AND_ASSIGN(bool keep_gap, gap_scan->FilterByStats(gap_keep));
        ASSERT_OK_AND_ASSIGN(bool keep_below, gap_scan->FilterByStats(gap_pruned_below));
        ASSERT_OK_AND_ASSIGN(bool keep_above, gap_scan->FilterByStats(gap_pruned_above));
        ASSERT_TRUE(keep_gap);
        ASSERT_FALSE(keep_below);
        ASSERT_FALSE(keep_above);
    }

    // Partitioned table with non-leading primary key columns (pt, ts, dec, v) where trimmed_pk
    // (ts, dec) does not start at index 0 in the table schema. Covers key_stats evaluation using
    // TrimmedPrimaryKeySchema(), TIMESTAMP precision<=3 nano guard, and DECIMAL lossless rescale
    // vs lossy skip.
    {
        auto dt_schema = DataField::ConvertDataFieldsToArrowSchema(
            {DataField(0, arrow::field("pt", arrow::utf8(), /*nullable=*/false)),
             DataField(1, arrow::field("ts", arrow::timestamp(arrow::TimeUnit::MILLI),
                                       /*nullable=*/false)),
             DataField(2, arrow::field("dec", arrow::decimal128(10, 2), /*nullable=*/false)),
             DataField(3, arrow::field("v", arrow::int64()))});
        ASSERT_OK_AND_ASSIGN(
            std::shared_ptr<TableSchema> dt_table_schema,
            TableSchema::Create(/*schema_id=*/0, dt_schema, /*partition_keys=*/{"pt"},
                                /*primary_keys=*/{"pt", "ts", "dec"}, options));
        SimpleStats dt_key_stats = BinaryRowGenerator::GenerateStats(
            {TimestampType(Timestamp(1000, 0), 3), Decimal(10, 2, 100)},
            {TimestampType(Timestamp(2000, 0), 3), Decimal(10, 2, 900)}, {0, 0}, pool_.get());
        auto make_dt_entry = [&](const std::string& name, const BinaryRow& min_key,
                                 const BinaryRow& max_key, const SimpleStats& key_stats) {
            return ManifestEntry(
                /*kind=*/FileKind::Add(), /*partition=*/BinaryRow::EmptyRow(), /*bucket=*/0,
                /*total_buckets=*/4,
                std::make_shared<DataFileMeta>(
                    name, /*file_size=*/1024, /*row_count=*/10, min_key, max_key, key_stats,
                    /*value_stats=*/SimpleStats::EmptyStats(), /*min_sequence_number=*/0,
                    /*max_sequence_number=*/9, /*schema_id=*/0, /*level=*/5,
                    /*extra_files=*/std::vector<std::optional<std::string>>(),
                    /*creation_time=*/Timestamp(0, 0), /*delete_row_count=*/0,
                    /*embedded_index=*/nullptr, /*file_source=*/FileSource::Compact(),
                    /*value_stats_cols=*/std::nullopt, /*external_path=*/std::nullopt,
                    /*first_row_id=*/std::nullopt, /*write_cols=*/std::nullopt,
                    /*column_max_sequence_numbers=*/std::nullopt));
        };
        // File starts at (ts=1000, dec=5.00) and ends at (ts=2000, dec=1.00).
        ManifestEntry dt_boundary = make_dt_entry(
            "data-dt-boundary.parquet",
            BinaryRowGenerator::GenerateRow(
                {TimestampType(Timestamp(1000, 0), 3), Decimal(10, 2, 500)}, pool_.get()),
            BinaryRowGenerator::GenerateRow(
                {TimestampType(Timestamp(2000, 0), 3), Decimal(10, 2, 100)}, pool_.get()),
            dt_key_stats);
        ManifestEntry dt_hit = make_dt_entry(
            "data-dt-hit.parquet",
            BinaryRowGenerator::GenerateRow(
                {TimestampType(Timestamp(1000, 0), 3), Decimal(10, 2, 100)}, pool_.get()),
            BinaryRowGenerator::GenerateRow(
                {TimestampType(Timestamp(1000, 0), 3), Decimal(10, 2, 500)}, pool_.get()),
            dt_key_stats);
        SimpleStats dt_out_of_range_stats = BinaryRowGenerator::GenerateStats(
            {TimestampType(Timestamp(3000, 0), 3), Decimal(10, 2, 100)},
            {TimestampType(Timestamp(4000, 0), 3), Decimal(10, 2, 900)}, {0, 0}, pool_.get());
        // Empty min_key/max_key bypasses KeyTupleFilter so ASSERT_FALSE proves
        // key_filter_->Test(trimmed_primary_key_schema_, ...) independently pruned the file.
        ManifestEntry dt_stats_miss =
            make_dt_entry("data-dt-stats-miss.parquet", BinaryRow::EmptyRow(),
                          BinaryRow::EmptyRow(), dt_out_of_range_stats);

        // Exact lossless decimal rescale (scale 1 -> scale 2: 2.0 -> 2.00) prunes boundary file.
        ASSERT_OK_AND_ASSIGN(
            std::shared_ptr<Predicate> exact_pred,
            PredicateBuilder::And({PredicateBuilder::Equal(1, "ts", FieldType::TIMESTAMP,
                                                           Literal(Timestamp(1000, 0))),
                                   PredicateBuilder::Equal(2, "dec", FieldType::DECIMAL,
                                                           Literal(Decimal(10, 1, 20)))}));
        auto exact_filter = std::make_shared<ScanFilter>(
            exact_pred, std::vector<std::map<std::string, std::string>>(), std::nullopt);
        ASSERT_OK_AND_ASSIGN(
            std::unique_ptr<KeyValueFileStoreScan> exact_scan,
            KeyValueFileStoreScan::Create(
                /*snapshot_manager=*/nullptr, /*schema_manager=*/nullptr,
                /*manifest_list=*/nullptr, /*manifest_file=*/nullptr, dt_table_schema, dt_schema,
                exact_filter, core_options, executor, pool_));
        ASSERT_OK_AND_ASSIGN(bool keep_exact, exact_scan->FilterByStats(dt_boundary));
        ASSERT_OK_AND_ASSIGN(bool keep_hit, exact_scan->FilterByStats(dt_hit));
        ASSERT_OK_AND_ASSIGN(bool keep_stats_miss, exact_scan->FilterByStats(dt_stats_miss));
        ASSERT_FALSE(keep_exact);
        ASSERT_TRUE(keep_hit);
        ASSERT_FALSE(keep_stats_miss);

        // Non-zero nanoOfMillisecond on precision<=3 timestamp skips tuple pruning safely.
        ASSERT_OK_AND_ASSIGN(
            std::shared_ptr<Predicate> nano_pred,
            PredicateBuilder::And({PredicateBuilder::Equal(1, "ts", FieldType::TIMESTAMP,
                                                           Literal(Timestamp(1000, 500))),
                                   PredicateBuilder::Equal(2, "dec", FieldType::DECIMAL,
                                                           Literal(Decimal(10, 2, 200)))}));
        auto nano_filter = std::make_shared<ScanFilter>(
            nano_pred, std::vector<std::map<std::string, std::string>>(), std::nullopt);
        ASSERT_OK_AND_ASSIGN(
            std::unique_ptr<KeyValueFileStoreScan> nano_scan,
            KeyValueFileStoreScan::Create(
                /*snapshot_manager=*/nullptr, /*schema_manager=*/nullptr,
                /*manifest_list=*/nullptr, /*manifest_file=*/nullptr, dt_table_schema, dt_schema,
                nano_filter, core_options, executor, pool_));
        ASSERT_OK_AND_ASSIGN(bool keep_nano, nano_scan->FilterByStats(dt_boundary));
        ASSERT_TRUE(keep_nano);

        // Lossy decimal literal (scale 3 -> scale 2: 2.005) skips tuple pruning safely.
        ASSERT_OK_AND_ASSIGN(
            std::shared_ptr<Predicate> lossy_pred,
            PredicateBuilder::And({PredicateBuilder::Equal(1, "ts", FieldType::TIMESTAMP,
                                                           Literal(Timestamp(1000, 0))),
                                   PredicateBuilder::Equal(2, "dec", FieldType::DECIMAL,
                                                           Literal(Decimal(10, 3, 2005)))}));
        auto lossy_filter = std::make_shared<ScanFilter>(
            lossy_pred, std::vector<std::map<std::string, std::string>>(), std::nullopt);
        ASSERT_OK_AND_ASSIGN(
            std::unique_ptr<KeyValueFileStoreScan> lossy_scan,
            KeyValueFileStoreScan::Create(
                /*snapshot_manager=*/nullptr, /*schema_manager=*/nullptr,
                /*manifest_list=*/nullptr, /*manifest_file=*/nullptr, dt_table_schema, dt_schema,
                lossy_filter, core_options, executor, pool_));
        ASSERT_OK_AND_ASSIGN(bool keep_lossy, lossy_scan->FilterByStats(dt_boundary));
        ASSERT_TRUE(keep_lossy);

        // Primary key columns in a different relative order from the table schema:
        // table schema is (pt, v, dec, ts), while primary keys are (pt, ts, dec) -> trimmed_pk is
        // (ts, dec).
        auto reordered_schema = DataField::ConvertDataFieldsToArrowSchema(
            {DataField(0, arrow::field("pt", arrow::utf8(), /*nullable=*/false)),
             DataField(1, arrow::field("v", arrow::int64())),
             DataField(2, arrow::field("dec", arrow::decimal128(10, 2), /*nullable=*/false)),
             DataField(3, arrow::field("ts", arrow::timestamp(arrow::TimeUnit::MILLI),
                                       /*nullable=*/false))});
        ASSERT_OK_AND_ASSIGN(
            std::shared_ptr<TableSchema> reordered_table_schema,
            TableSchema::Create(/*schema_id=*/0, reordered_schema, /*partition_keys=*/{"pt"},
                                /*primary_keys=*/{"pt", "ts", "dec"}, options));
        ASSERT_OK_AND_ASSIGN(
            std::shared_ptr<Predicate> reordered_pred,
            PredicateBuilder::And({PredicateBuilder::Equal(3, "ts", FieldType::TIMESTAMP,
                                                           Literal(Timestamp(1000, 0))),
                                   PredicateBuilder::Equal(2, "dec", FieldType::DECIMAL,
                                                           Literal(Decimal(10, 2, 200)))}));
        auto reordered_filter = std::make_shared<ScanFilter>(
            reordered_pred, std::vector<std::map<std::string, std::string>>(), std::nullopt);
        ASSERT_OK_AND_ASSIGN(
            std::unique_ptr<KeyValueFileStoreScan> reordered_scan,
            KeyValueFileStoreScan::Create(
                /*snapshot_manager=*/nullptr, /*schema_manager=*/nullptr,
                /*manifest_list=*/nullptr, /*manifest_file=*/nullptr, reordered_table_schema,
                reordered_schema, reordered_filter, core_options, executor, pool_));
        ASSERT_OK_AND_ASSIGN(bool keep_reordered_boundary,
                             reordered_scan->FilterByStats(dt_boundary));
        ASSERT_OK_AND_ASSIGN(bool keep_reordered_hit, reordered_scan->FilterByStats(dt_hit));
        ASSERT_OK_AND_ASSIGN(bool keep_reordered_stats_miss,
                             reordered_scan->FilterByStats(dt_stats_miss));
        ASSERT_FALSE(keep_reordered_boundary);
        ASSERT_TRUE(keep_reordered_hit);
        ASSERT_FALSE(keep_reordered_stats_miss);

        // Two reordered DECIMAL primary-key columns with different scales:
        // table = (d1: decimal(10, 4), d2: decimal(10, 2), v: int32), pk = (d2, d1).
        // Empty min_key/max_key isolates key_filter_->Test(trimmed_primary_key_schema_, ...),
        // proving TrimmedPrimaryKeySchema() avoids silent decimal scale misinterpretation.
        auto dec_schema = DataField::ConvertDataFieldsToArrowSchema(
            {DataField(0, arrow::field("d1", arrow::decimal128(10, 4), /*nullable=*/false)),
             DataField(1, arrow::field("d2", arrow::decimal128(10, 2), /*nullable=*/false)),
             DataField(2, arrow::field("v", arrow::int32()))});
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<TableSchema> dec_table_schema,
                             TableSchema::Create(/*schema_id=*/0, dec_schema, /*partition_keys=*/{},
                                                 /*primary_keys=*/{"d2", "d1"}, options));
        SimpleStats dec_key_stats = BinaryRowGenerator::GenerateStats(
            {Decimal(10, 2, 100), Decimal(10, 4, 50000)},
            {Decimal(10, 2, 200), Decimal(10, 4, 60000)}, {0, 0}, pool_.get());
        ManifestEntry dec_entry =
            make_dt_entry("data-reordered-decimal.parquet", BinaryRow::EmptyRow(),
                          BinaryRow::EmptyRow(), dec_key_stats);

        ASSERT_OK_AND_ASSIGN(
            std::shared_ptr<Predicate> dec_hit_pred,
            PredicateBuilder::And(
                {PredicateBuilder::Equal(1, "d2", FieldType::DECIMAL, Literal(Decimal(10, 2, 150))),
                 PredicateBuilder::Equal(0, "d1", FieldType::DECIMAL,
                                         Literal(Decimal(10, 4, 55000)))}));
        auto dec_hit_filter = std::make_shared<ScanFilter>(
            dec_hit_pred, std::vector<std::map<std::string, std::string>>(), std::nullopt);
        ASSERT_OK_AND_ASSIGN(
            std::unique_ptr<KeyValueFileStoreScan> dec_hit_scan,
            KeyValueFileStoreScan::Create(
                /*snapshot_manager=*/nullptr, /*schema_manager=*/nullptr,
                /*manifest_list=*/nullptr, /*manifest_file=*/nullptr, dec_table_schema, dec_schema,
                dec_hit_filter, core_options, executor, pool_));
        ASSERT_OK_AND_ASSIGN(bool keep_dec_hit, dec_hit_scan->FilterByStats(dec_entry));
        ASSERT_TRUE(keep_dec_hit);

        // d2=0.02 would falsely match if d2's scale-2 stats [100, 200] were read at d1's scale 4.
        ASSERT_OK_AND_ASSIGN(
            std::shared_ptr<Predicate> dec_miss_pred,
            PredicateBuilder::And(
                {PredicateBuilder::Equal(1, "d2", FieldType::DECIMAL, Literal(Decimal(10, 2, 2))),
                 PredicateBuilder::Equal(0, "d1", FieldType::DECIMAL,
                                         Literal(Decimal(10, 4, 55000)))}));
        auto dec_miss_filter = std::make_shared<ScanFilter>(
            dec_miss_pred, std::vector<std::map<std::string, std::string>>(), std::nullopt);
        ASSERT_OK_AND_ASSIGN(
            std::unique_ptr<KeyValueFileStoreScan> dec_miss_scan,
            KeyValueFileStoreScan::Create(
                /*snapshot_manager=*/nullptr, /*schema_manager=*/nullptr,
                /*manifest_list=*/nullptr, /*manifest_file=*/nullptr, dec_table_schema, dec_schema,
                dec_miss_filter, core_options, executor, pool_));
        ASSERT_OK_AND_ASSIGN(bool keep_dec_miss, dec_miss_scan->FilterByStats(dec_entry));
        ASSERT_FALSE(keep_dec_miss);
    }
}
}  // namespace paimon::test
