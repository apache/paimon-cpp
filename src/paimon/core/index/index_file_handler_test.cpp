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

#include "paimon/core/index/index_file_handler.h"

#include <map>
#include <optional>
#include <variant>

#include "gtest/gtest.h"
#include "paimon/common/types/data_field.h"
#include "paimon/common/utils/linked_hash_map.h"
#include "paimon/common/utils/object_utils.h"
#include "paimon/common/utils/path_util.h"
#include "paimon/core/core_options.h"
#include "paimon/core/deletionvectors/deletion_vectors_index_file.h"
#include "paimon/core/index/deletion_vector_meta.h"
#include "paimon/core/index/global_index_meta.h"
#include "paimon/core/schema/schema_manager.h"
#include "paimon/core/schema/table_schema.h"
#include "paimon/core/snapshot.h"
#include "paimon/core/table/bucket_mode.h"
#include "paimon/core/utils/file_store_path_factory.h"
#include "paimon/core/utils/snapshot_manager.h"
#include "paimon/defs.h"
#include "paimon/memory/memory_pool.h"
#include "paimon/status.h"
#include "paimon/testing/utils/binary_row_generator.h"
#include "paimon/testing/utils/testharness.h"

namespace paimon::test {
class IndexFileHandlerTest : public testing::Test {
 public:
    void SetUp() override {
        memory_pool_ = GetDefaultPool();
    }

    Result<std::unique_ptr<IndexFileHandler>> CreateIndexFileHandler(
        const std::string& table_path, const CoreOptions& override_options) const {
        SchemaManager schema_manager(override_options.GetFileSystem(), table_path);
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<TableSchema> table_schema,
                               schema_manager.ReadSchema(/*schema_id=*/0));
        std::map<std::string, std::string> options = table_schema->Options();
        for (const auto& [key, value] : override_options.ToMap()) {
            options[key] = value;
        }
        PAIMON_ASSIGN_OR_RAISE(CoreOptions core_options,
                               CoreOptions::FromMap(options, override_options.GetFileSystem()));
        auto schema = DataField::ConvertDataFieldsToArrowSchema(table_schema->Fields());
        PAIMON_ASSIGN_OR_RAISE(std::vector<std::string> external_paths,
                               core_options.CreateExternalPaths());
        PAIMON_ASSIGN_OR_RAISE(std::vector<std::string> global_index_external_paths,
                               core_options.CreateGlobalIndexExternalPaths());

        PAIMON_ASSIGN_OR_RAISE(
            std::shared_ptr<FileStorePathFactory> path_factory,
            FileStorePathFactory::Create(
                table_path, schema, table_schema->PartitionKeys(),
                core_options.GetPartitionDefaultName(),
                /*identifier=*/"orc", core_options.DataFilePrefix(),
                core_options.LegacyPartitionNameEnabled(), external_paths,
                global_index_external_paths,
                /*index_file_in_data_file_dir=*/core_options.IndexFileInDataFileDir(),
                /*external_path_weights=*/{}, memory_pool_));
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<IndexManifestFile> index_manifest_file,
                               IndexManifestFile::Create(
                                   core_options.GetFileSystem(), core_options.GetManifestFormat(),
                                   core_options.GetManifestCompression(), path_factory,
                                   ResolveBucketMode(core_options.GetBucket(), table_schema),
                                   memory_pool_, core_options));
        auto path_factories = std::make_shared<IndexFilePathFactories>(path_factory);
        return std::make_unique<IndexFileHandler>(
            core_options.GetFileSystem(), std::move(index_manifest_file), path_factories,
            core_options.DeletionVectorsBitmap64(), memory_pool_);
    }
    std::shared_ptr<MemoryPool> memory_pool_;
};

TEST_F(IndexFileHandlerTest, TestFilePath) {
    std::string table_path = paimon::test::GetDataDir() +
                             "/orc/pk_table_with_dv_cardinality.db/pk_table_with_dv_cardinality/";
    {
        // test without external path & index-file-in-data-file-dir" = false
        ASSERT_OK_AND_ASSIGN(CoreOptions core_options, CoreOptions::FromMap({}));
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<IndexFileHandler> index_file_handler,
                             CreateIndexFileHandler(table_path, core_options));
        auto index_file_meta = std::make_shared<IndexFileMeta>(
            /*index_type=*/"DELETION_VECTOR", /*file_name=*/"deletion-file", /*file_size=*/1000,
            /*row_count=*/100, /*dv_ranges=*/std::nullopt, /*external_path=*/std::nullopt);
        auto partition = BinaryRowGenerator::GenerateRow({10}, memory_pool_.get());
        ASSERT_OK_AND_ASSIGN(std::string file_path, index_file_handler->FilePath(
                                                        partition, /*bucket=*/1, index_file_meta));
        ASSERT_EQ(file_path, table_path + "index/deletion-file");
    }
    {
        // test with external path & index-file-in-data-file-dir" = false
        ASSERT_OK_AND_ASSIGN(
            CoreOptions core_options,
            CoreOptions::FromMap({{Options::DATA_FILE_EXTERNAL_PATHS, "FILE:///tmp/"}}));
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<IndexFileHandler> index_file_handler,
                             CreateIndexFileHandler(table_path, core_options));
        auto index_file_meta = std::make_shared<IndexFileMeta>(
            /*index_type=*/"DELETION_VECTOR", /*file_name=*/"deletion-file", /*file_size=*/1000,
            /*row_count=*/100, /*dv_ranges=*/std::nullopt, /*external_path=*/std::nullopt);
        auto partition = BinaryRowGenerator::GenerateRow({10}, memory_pool_.get());
        ASSERT_OK_AND_ASSIGN(std::string file_path, index_file_handler->FilePath(
                                                        partition, /*bucket=*/1, index_file_meta));
        ASSERT_EQ(file_path, table_path + "index/deletion-file");
    }
    {
        // test without external path & index-file-in-data-file-dir" = true
        ASSERT_OK_AND_ASSIGN(
            CoreOptions core_options,
            CoreOptions::FromMap({{Options::INDEX_FILE_IN_DATA_FILE_DIR, "true"}}));
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<IndexFileHandler> index_file_handler,
                             CreateIndexFileHandler(table_path, core_options));
        auto index_file_meta = std::make_shared<IndexFileMeta>(
            /*index_type=*/"DELETION_VECTOR", /*file_name=*/"deletion-file", /*file_size=*/1000,
            /*row_count=*/100, /*dv_ranges=*/std::nullopt, /*external_path=*/std::nullopt);
        auto partition = BinaryRowGenerator::GenerateRow({10}, memory_pool_.get());
        ASSERT_OK_AND_ASSIGN(std::string file_path, index_file_handler->FilePath(
                                                        partition, /*bucket=*/1, index_file_meta));
        ASSERT_EQ(file_path, table_path + "f1=10/bucket-1/deletion-file");
    }
    {
        // test with external path & index-file-in-data-file-dir" = true
        ASSERT_OK_AND_ASSIGN(
            CoreOptions core_options,
            CoreOptions::FromMap({{Options::INDEX_FILE_IN_DATA_FILE_DIR, "true"},
                                  {Options::DATA_FILE_EXTERNAL_PATHS, "FILE:///tmp/"}}));
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<IndexFileHandler> index_file_handler,
                             CreateIndexFileHandler(table_path, core_options));
        auto index_file_meta = std::make_shared<IndexFileMeta>(
            /*index_type=*/"DELETION_VECTOR", /*file_name=*/"deletion-file", /*file_size=*/1000,
            /*row_count=*/100, /*dv_ranges=*/std::nullopt,
            /*external_path=*/"FILE:///tmp/f1=10/bucket-1/deletion-file");
        auto partition = BinaryRowGenerator::GenerateRow({10}, memory_pool_.get());
        ASSERT_OK_AND_ASSIGN(std::string file_path, index_file_handler->FilePath(
                                                        partition, /*bucket=*/1, index_file_meta));
        ASSERT_EQ(file_path, "FILE:///tmp/f1=10/bucket-1/deletion-file");
    }
}
TEST_F(IndexFileHandlerTest, TestScan) {
    std::string table_path = paimon::test::GetDataDir() +
                             "/orc/pk_table_with_dv_cardinality.db/pk_table_with_dv_cardinality/";

    ASSERT_OK_AND_ASSIGN(CoreOptions core_options, CoreOptions::FromMap({}));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<IndexFileHandler> index_file_handler,
                         CreateIndexFileHandler(table_path, core_options));

    SnapshotManager snapshot_manager(core_options.GetFileSystem(), table_path);
    ASSERT_OK_AND_ASSIGN(Snapshot snapshot, snapshot_manager.LoadSnapshot(/*snapshot_id=*/4));

    auto partition = BinaryRowGenerator::GenerateRow({10}, memory_pool_.get());
    std::unordered_set<BinaryRow> partitions = {partition};
    ASSERT_OK_AND_ASSIGN(
        auto index_file_metas,
        index_file_handler->Scan(
            snapshot, std::string(DeletionVectorsIndexFile::DELETION_VECTORS_INDEX), partitions));
    ASSERT_EQ(2, index_file_metas.size());

    // check index metas equal
    LinkedHashMap<std::string, DeletionVectorMeta> dv_meta_p10_b0;
    dv_meta_p10_b0.insert_or_assign(
        "data-0d0f29cc-63c6-4fab-a594-71bd7d06fcde-0.orc",
        DeletionVectorMeta("data-0d0f29cc-63c6-4fab-a594-71bd7d06fcde-0.orc", /*offset=*/1,
                           /*length=*/22, /*cardinality=*/1));
    std::vector<std::shared_ptr<IndexFileMeta>> index_meta_p10_b0 = {
        std::make_shared<IndexFileMeta>(
            std::string(DeletionVectorsIndexFile::DELETION_VECTORS_INDEX),
            "index-86356766-3238-46e6-990b-656cd7409eaa-0",
            /*file_size=*/31, /*row_count=*/1, dv_meta_p10_b0, /*external_path=*/std::nullopt)};

    LinkedHashMap<std::string, DeletionVectorMeta> dv_meta_p10_b1;
    dv_meta_p10_b1.insert_or_assign(
        "data-2ffe7ae9-2cf7-41e9-944b-2065585cde31-0.orc",
        DeletionVectorMeta("data-2ffe7ae9-2cf7-41e9-944b-2065585cde31-0.orc", /*offset=*/1,
                           /*length=*/24, /*cardinality=*/2));
    std::vector<std::shared_ptr<IndexFileMeta>> index_meta_p10_b1 = {
        std::make_shared<IndexFileMeta>(
            std::string(DeletionVectorsIndexFile::DELETION_VECTORS_INDEX),
            "index-86356766-3238-46e6-990b-656cd7409eaa-1",
            /*file_size=*/33, /*row_count=*/1, dv_meta_p10_b1, /*external_path=*/std::nullopt)};
    ASSERT_TRUE(
        ObjectUtils::Equal(index_file_metas[std::make_pair(partition, 0)], index_meta_p10_b0));
    ASSERT_TRUE(
        ObjectUtils::Equal(index_file_metas[std::make_pair(partition, 1)], index_meta_p10_b1));

    // test FilePath
    ASSERT_OK_AND_ASSIGN(auto index_file_path, index_file_handler->FilePath(partition, /*bucket=*/0,
                                                                            index_meta_p10_b0[0]));
    ASSERT_EQ(index_file_path,
              PathUtil::JoinPath(table_path, "/index/" + index_meta_p10_b0[0]->FileName()));
}

TEST_F(IndexFileHandlerTest, Test09VersionScan) {
    std::string table_path = paimon::test::GetDataDir() + "/orc/pk_09.db/pk_09/";
    ASSERT_OK_AND_ASSIGN(CoreOptions core_options, CoreOptions::FromMap({}));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<IndexFileHandler> index_file_handler,
                         CreateIndexFileHandler(table_path, core_options));

    SnapshotManager snapshot_manager(core_options.GetFileSystem(), table_path);
    ASSERT_OK_AND_ASSIGN(Snapshot snapshot, snapshot_manager.LoadSnapshot(/*snapshot_id=*/6));

    auto partition = BinaryRowGenerator::GenerateRow({10}, memory_pool_.get());
    std::unordered_set<BinaryRow> partitions = {partition};
    ASSERT_OK_AND_ASSIGN(
        auto index_file_metas,
        index_file_handler->Scan(
            snapshot, std::string(DeletionVectorsIndexFile::DELETION_VECTORS_INDEX), partitions));

    ASSERT_EQ(2, index_file_metas.size());

    // check index metas equal
    LinkedHashMap<std::string, DeletionVectorMeta> dv_meta_p10_b0;
    dv_meta_p10_b0.insert_or_assign(
        "data-1c7a85f1-55bd-424f-b503-34a33be0fb96-0.orc",
        DeletionVectorMeta("data-1c7a85f1-55bd-424f-b503-34a33be0fb96-0.orc", /*offset=*/1,
                           /*length=*/22, /*cardinality=*/std::nullopt));
    dv_meta_p10_b0.insert_or_assign(
        "data-980e82b4-2345-4976-bc1d-ea989fcdbffa-0.orc",
        DeletionVectorMeta("data-980e82b4-2345-4976-bc1d-ea989fcdbffa-0.orc", /*offset=*/31,
                           /*length=*/22, /*cardinality=*/std::nullopt));
    std::vector<std::shared_ptr<IndexFileMeta>> index_meta_p10_b0 = {
        std::make_shared<IndexFileMeta>(
            std::string(DeletionVectorsIndexFile::DELETION_VECTORS_INDEX),
            "index-7badd250-6c0b-49e9-8e40-2449ae9a2539-0",
            /*file_size=*/61, /*row_count=*/2, dv_meta_p10_b0, /*external_path=*/std::nullopt)};

    LinkedHashMap<std::string, DeletionVectorMeta> dv_meta_p10_b1;
    dv_meta_p10_b1.insert_or_assign(
        "data-6871b960-edd9-40fc-9859-aaca9ea205cf-0.orc",
        DeletionVectorMeta("data-6871b960-edd9-40fc-9859-aaca9ea205cf-0.orc", /*offset=*/1,
                           /*length=*/22, /*cardinality=*/std::nullopt));
    std::vector<std::shared_ptr<IndexFileMeta>> index_meta_p10_b1 = {
        std::make_shared<IndexFileMeta>(
            std::string(DeletionVectorsIndexFile::DELETION_VECTORS_INDEX),
            "index-7badd250-6c0b-49e9-8e40-2449ae9a2539-1",
            /*file_size=*/31, /*row_count=*/1, dv_meta_p10_b1, /*external_path=*/std::nullopt)};
    ASSERT_TRUE(
        ObjectUtils::Equal(index_file_metas[std::make_pair(partition, 0)], index_meta_p10_b0));
    ASSERT_TRUE(
        ObjectUtils::Equal(index_file_metas[std::make_pair(partition, 1)], index_meta_p10_b1));
}

TEST_F(IndexFileHandlerTest, TestScanWithNoIndexManifest) {
    std::string table_path = paimon::test::GetDataDir() + "/orc/pk_09.db/pk_09/";
    ASSERT_OK_AND_ASSIGN(CoreOptions core_options, CoreOptions::FromMap({}));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<IndexFileHandler> index_file_handler,
                         CreateIndexFileHandler(table_path, core_options));

    SnapshotManager snapshot_manager(core_options.GetFileSystem(), table_path);
    ASSERT_OK_AND_ASSIGN(Snapshot snapshot, snapshot_manager.LoadSnapshot(/*snapshot_id=*/6));

    Snapshot no_index_manifest_snapshot(
        std::optional<int32_t>(snapshot.Version()), snapshot.Id(), snapshot.SchemaId(),
        snapshot.BaseManifestList(), snapshot.BaseManifestListSize(), snapshot.DeltaManifestList(),
        snapshot.DeltaManifestListSize(), snapshot.ChangelogManifestList(),
        snapshot.ChangelogManifestListSize(), /*index_manifest=*/std::nullopt,
        snapshot.CommitUser(), snapshot.CommitIdentifier(), snapshot.GetCommitKind(),
        snapshot.TimeMillis(), snapshot.TotalRecordCount(), snapshot.DeltaRecordCount(),
        snapshot.ChangelogRecordCount(), snapshot.Watermark(), snapshot.Statistics(),
        snapshot.Properties(), snapshot.NextRowId());

    auto partition = BinaryRowGenerator::GenerateRow({10}, memory_pool_.get());
    std::unordered_set<BinaryRow> partitions = {partition};
    ASSERT_OK_AND_ASSIGN(
        auto index_file_metas,
        index_file_handler->Scan(no_index_manifest_snapshot,
                                 std::string(DeletionVectorsIndexFile::DELETION_VECTORS_INDEX),
                                 partitions));
    ASSERT_TRUE(index_file_metas.empty());

    ASSERT_OK_AND_ASSIGN(
        auto index_entries,
        index_file_handler->Scan(no_index_manifest_snapshot,
                                 [](const IndexManifestEntry&) -> Result<bool> { return true; }));
    ASSERT_TRUE(index_entries.empty());
}

TEST_F(IndexFileHandlerTest, TestScanPrimaryKeyIndexesBySourceMetadata) {
    std::string table_path =
        paimon::test::GetDataDir() + "/orc/pk_btree_source_meta.db/pk_btree_source_meta/";
    ASSERT_OK_AND_ASSIGN(CoreOptions core_options,
                         CoreOptions::FromMap({{"manifest.format", "orc"}}));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<IndexFileHandler> index_file_handler,
                         CreateIndexFileHandler(table_path, core_options));

    SnapshotManager snapshot_manager(core_options.GetFileSystem(), table_path);
    ASSERT_OK_AND_ASSIGN(Snapshot snapshot, snapshot_manager.LoadSnapshot(/*snapshot_id=*/5));
    ASSERT_OK_AND_ASSIGN(
        std::vector<std::shared_ptr<IndexFileMeta>> source_indexes,
        index_file_handler->ScanPrimaryKeyIndexes(snapshot, BinaryRow::EmptyRow(), /*bucket=*/0));

    ASSERT_EQ(source_indexes.size(), 1);
    const std::optional<GlobalIndexMeta>& global_index_meta =
        source_indexes[0]->GetGlobalIndexMeta();
    ASSERT_TRUE(global_index_meta.has_value());
    ASSERT_NE(global_index_meta->source_meta, nullptr);

    ASSERT_OK_AND_ASSIGN(source_indexes, index_file_handler->ScanPrimaryKeyIndexes(
                                             snapshot, BinaryRow::EmptyRow(), /*bucket=*/1));
    ASSERT_TRUE(source_indexes.empty());
}

TEST_F(IndexFileHandlerTest, TestScanByPartitionBucketAndReadAllDeletionVectors) {
    std::string table_path = paimon::test::GetDataDir() +
                             "/orc/pk_table_with_dv_cardinality.db/pk_table_with_dv_cardinality/";

    ASSERT_OK_AND_ASSIGN(CoreOptions core_options, CoreOptions::FromMap({}));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<IndexFileHandler> index_file_handler,
                         CreateIndexFileHandler(table_path, core_options));

    SnapshotManager snapshot_manager(core_options.GetFileSystem(), table_path);
    ASSERT_OK_AND_ASSIGN(Snapshot snapshot, snapshot_manager.LoadSnapshot(/*snapshot_id=*/4));

    auto partition = BinaryRowGenerator::GenerateRow({10}, memory_pool_.get());
    ASSERT_OK_AND_ASSIGN(
        auto index_file_metas,
        index_file_handler->Scan(
            snapshot, std::string(DeletionVectorsIndexFile::DELETION_VECTORS_INDEX), partition,
            /*bucket=*/0));
    ASSERT_EQ(index_file_metas.size(), 1);

    ASSERT_OK_AND_ASSIGN(auto deletion_vectors, index_file_handler->ReadAllDeletionVectors(
                                                    partition, /*bucket=*/0, index_file_metas));
    ASSERT_EQ(deletion_vectors.size(), 1);
    ASSERT_TRUE(deletion_vectors.find("data-0d0f29cc-63c6-4fab-a594-71bd7d06fcde-0.orc") !=
                deletion_vectors.end());
    ASSERT_EQ(deletion_vectors["data-0d0f29cc-63c6-4fab-a594-71bd7d06fcde-0.orc"]
                  ->GetCardinality()
                  .value(),
              1);
}

TEST_F(IndexFileHandlerTest, TestScanHashIndexAndEntries) {
    std::string table_path =
        paimon::test::GetDataDir() + "/parquet/pk_dynamic_bucket_dv.db/pk_dynamic_bucket_dv/";
    ASSERT_OK_AND_ASSIGN(CoreOptions core_options,
                         CoreOptions::FromMap({{Options::FILE_FORMAT, "parquet"}}));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<IndexFileHandler> index_file_handler,
                         CreateIndexFileHandler(table_path, core_options));

    SnapshotManager snapshot_manager(core_options.GetFileSystem(), table_path);
    ASSERT_OK_AND_ASSIGN(Snapshot snapshot, snapshot_manager.LoadSnapshot(/*snapshot_id=*/6));

    ASSERT_OK_AND_ASSIGN(
        std::vector<IndexManifestEntry> entries,
        index_file_handler->ScanEntries(snapshot, std::string(HashIndexFile::HASH_INDEX),
                                        BinaryRow::EmptyRow()));
    ASSERT_EQ(entries.size(), 2u);

    ASSERT_OK_AND_ASSIGN(
        std::optional<std::shared_ptr<IndexFileMeta>> b0_hash,
        index_file_handler->ScanHashIndex(snapshot, BinaryRow::EmptyRow(), /*bucket=*/0));
    ASSERT_TRUE(b0_hash.has_value());
    EXPECT_EQ((*b0_hash)->IndexType(), HashIndexFile::HASH_INDEX);
    EXPECT_EQ((*b0_hash)->RowCount(), 3);

    ASSERT_OK_AND_ASSIGN(
        std::optional<std::shared_ptr<IndexFileMeta>> b1_hash,
        index_file_handler->ScanHashIndex(snapshot, BinaryRow::EmptyRow(), /*bucket=*/1));
    ASSERT_TRUE(b1_hash.has_value());
    EXPECT_EQ((*b1_hash)->RowCount(), 3);

    ASSERT_OK_AND_ASSIGN(
        std::optional<std::shared_ptr<IndexFileMeta>> b2_hash,
        index_file_handler->ScanHashIndex(snapshot, BinaryRow::EmptyRow(), /*bucket=*/2));
    EXPECT_FALSE(b2_hash.has_value());

    auto tmp_dir = UniqueTestDirectory::Create("local");
    ASSERT_NE(tmp_dir, nullptr);
    auto arrow_schema = arrow::schema({arrow::field("id", arrow::int32(), /*nullable=*/false)});
    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<FileStorePathFactory> tmp_path_factory,
        FileStorePathFactory::Create(
            tmp_dir->Str(), arrow_schema, /*partition_keys=*/{},
            core_options.GetPartitionDefaultName(), /*identifier=*/"parquet",
            core_options.DataFilePrefix(), core_options.LegacyPartitionNameEnabled(),
            /*external_paths=*/{}, /*global_index_external_paths=*/{},
            /*index_file_in_data_file_dir=*/false, /*external_path_weights=*/{}, memory_pool_));
    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<IndexManifestFile> dup_manifest_file,
        IndexManifestFile::Create(core_options.GetFileSystem(), core_options.GetManifestFormat(),
                                  core_options.GetManifestCompression(), tmp_path_factory,
                                  BucketMode::HASH_DYNAMIC, memory_pool_, core_options));
    BinaryRow part1 = BinaryRowGenerator::GenerateRow({10}, memory_pool_.get());
    std::vector<IndexManifestEntry> dup_entries = {
        IndexManifestEntry(
            FileKind::Add(), BinaryRow::EmptyRow(), /*bucket=*/0,
            std::make_shared<IndexFileMeta>(std::string(HashIndexFile::HASH_INDEX), "index-hash-a",
                                            /*file_size=*/4, /*row_count=*/1,
                                            /*dv_ranges=*/std::nullopt,
                                            /*external_path=*/std::nullopt)),
        IndexManifestEntry(
            FileKind::Add(), BinaryRow::EmptyRow(), /*bucket=*/0,
            std::make_shared<IndexFileMeta>(std::string(HashIndexFile::HASH_INDEX), "index-hash-b",
                                            /*file_size=*/4, /*row_count=*/1,
                                            /*dv_ranges=*/std::nullopt,
                                            /*external_path=*/std::nullopt)),
        IndexManifestEntry(
            FileKind::Add(), part1, /*bucket=*/0,
            std::make_shared<IndexFileMeta>(std::string(HashIndexFile::HASH_INDEX), "index-hash-p1",
                                            /*file_size=*/8, /*row_count=*/2,
                                            /*dv_ranges=*/std::nullopt,
                                            /*external_path=*/std::nullopt)),
        IndexManifestEntry(
            FileKind::Add(), part1, /*bucket=*/0,
            std::make_shared<IndexFileMeta>(
                std::string(DeletionVectorsIndexFile::DELETION_VECTORS_INDEX), "index-dv-p1",
                /*file_size=*/16, /*row_count=*/1, /*dv_ranges=*/std::nullopt,
                /*external_path=*/std::nullopt)),
    };
    ASSERT_OK_AND_ASSIGN(auto dup_manifest_written,
                         dup_manifest_file->WriteWithoutRolling(dup_entries));
    IndexFileHandler dup_handler(core_options.GetFileSystem(), std::move(dup_manifest_file),
                                 std::make_shared<IndexFilePathFactories>(tmp_path_factory),
                                 core_options.DeletionVectorsBitmap64(), memory_pool_);
    Snapshot dup_snapshot(
        std::optional<int32_t>(snapshot.Version()), snapshot.Id(), snapshot.SchemaId(),
        snapshot.BaseManifestList(), snapshot.BaseManifestListSize(), snapshot.DeltaManifestList(),
        snapshot.DeltaManifestListSize(), snapshot.ChangelogManifestList(),
        snapshot.ChangelogManifestListSize(),
        std::optional<std::string>(dup_manifest_written.first), snapshot.CommitUser(),
        snapshot.CommitIdentifier(), snapshot.GetCommitKind(), snapshot.TimeMillis(),
        snapshot.TotalRecordCount(), snapshot.DeltaRecordCount(), snapshot.ChangelogRecordCount(),
        snapshot.Watermark(), snapshot.Statistics(), snapshot.Properties(), snapshot.NextRowId());
    ASSERT_NOK_WITH_MSG(
        dup_handler.ScanHashIndex(dup_snapshot, BinaryRow::EmptyRow(), /*bucket=*/0),
        "Find multiple hash index files (2)");
    ASSERT_OK_AND_ASSIGN(
        std::vector<IndexManifestEntry> part1_hash_entries,
        dup_handler.ScanEntries(dup_snapshot, std::string(HashIndexFile::HASH_INDEX), part1));
    ASSERT_EQ(part1_hash_entries.size(), 1u);
    EXPECT_EQ(part1_hash_entries[0].index_file->FileName(), "index-hash-p1");
    ASSERT_OK_AND_ASSIGN(std::optional<std::shared_ptr<IndexFileMeta>> part1_hash,
                         dup_handler.ScanHashIndex(dup_snapshot, part1, /*bucket=*/0));
    ASSERT_TRUE(part1_hash.has_value());
    EXPECT_EQ((*part1_hash)->FileName(), "index-hash-p1");
}

}  // namespace paimon::test
