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

#include "paimon/core/operation/file_system_write_restore.h"

#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "gtest/gtest.h"
#include "paimon/common/types/data_field.h"
#include "paimon/core/core_options.h"
#include "paimon/core/index/index_file_handler.h"
#include "paimon/core/manifest/index_manifest_file.h"
#include "paimon/core/manifest/manifest_file.h"
#include "paimon/core/manifest/manifest_list.h"
#include "paimon/core/operation/key_value_file_store_scan.h"
#include "paimon/core/schema/schema_manager.h"
#include "paimon/core/schema/table_schema.h"
#include "paimon/core/utils/field_mapping.h"
#include "paimon/core/utils/file_store_path_factory.h"
#include "paimon/core/utils/index_file_path_factories.h"
#include "paimon/core/utils/snapshot_manager.h"
#include "paimon/executor.h"
#include "paimon/fs/local/local_file_system.h"
#include "paimon/memory/memory_pool.h"
#include "paimon/scan_context.h"
#include "paimon/testing/utils/testharness.h"

namespace paimon::test {
namespace {

Result<std::unique_ptr<FileSystemWriteRestore>> CreateRestore(
    const std::string& table_path, const std::shared_ptr<MemoryPool>& pool,
    std::optional<int64_t> snapshot_id = std::nullopt,
    std::optional<int32_t> bucket_filter = std::nullopt, bool include_index_handler = true) {
    auto fs = std::make_shared<LocalFileSystem>();
    auto schema_manager = std::make_shared<SchemaManager>(fs, table_path);
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<TableSchema> table_schema,
                           schema_manager->ReadSchema(/*schema_id=*/0));
    PAIMON_ASSIGN_OR_RAISE(CoreOptions options, CoreOptions::FromMap(table_schema->Options()));
    std::shared_ptr<arrow::Schema> arrow_schema =
        DataField::ConvertDataFieldsToArrowSchema(table_schema->Fields());
    PAIMON_ASSIGN_OR_RAISE(std::vector<std::string> external_paths, options.CreateExternalPaths());
    PAIMON_ASSIGN_OR_RAISE(std::vector<std::string> global_index_external_paths,
                           options.CreateGlobalIndexExternalPaths());
    PAIMON_ASSIGN_OR_RAISE(
        std::shared_ptr<FileStorePathFactory> path_factory,
        FileStorePathFactory::Create(
            table_path, arrow_schema, table_schema->PartitionKeys(),
            options.GetPartitionDefaultName(), options.GetFileFormat()->Identifier(),
            options.DataFilePrefix(), options.LegacyPartitionNameEnabled(), external_paths,
            global_index_external_paths, options.IndexFileInDataFileDir(),
            /*external_path_weights=*/{}, pool));
    auto snapshot_manager = std::make_shared<SnapshotManager>(fs, table_path);
    PAIMON_ASSIGN_OR_RAISE(
        std::shared_ptr<ManifestList> manifest_list,
        ManifestList::Create(fs, options.GetManifestFormat(), options.GetManifestCompression(),
                             path_factory, options.GetCache(), pool));
    PAIMON_ASSIGN_OR_RAISE(
        std::shared_ptr<arrow::Schema> partition_schema,
        FieldMapping::GetPartitionSchema(arrow_schema, table_schema->PartitionKeys()));
    PAIMON_ASSIGN_OR_RAISE(
        std::shared_ptr<ManifestFile> manifest_file,
        ManifestFile::Create(fs, options.GetManifestFormat(), options.GetManifestCompression(),
                             path_factory, options.GetManifestTargetFileSize(), pool, options,
                             partition_schema));
    auto scan_filter = std::make_shared<ScanFilter>(
        /*predicate=*/nullptr,
        /*partition_filters=*/std::vector<std::map<std::string, std::string>>{}, bucket_filter);
    PAIMON_ASSIGN_OR_RAISE(
        std::unique_ptr<KeyValueFileStoreScan> scan,
        KeyValueFileStoreScan::Create(snapshot_manager, schema_manager, manifest_list,
                                      manifest_file, table_schema, arrow_schema, scan_filter,
                                      options, CreateDefaultExecutor(), pool));
    std::shared_ptr<IndexFileHandler> index_file_handler;
    if (include_index_handler) {
        PAIMON_ASSIGN_OR_RAISE(
            std::unique_ptr<IndexManifestFile> index_manifest_file,
            IndexManifestFile::Create(
                fs, options.GetManifestFormat(), options.GetManifestCompression(), path_factory,
                ResolveBucketMode(options.GetBucket(), table_schema), pool, options));
        index_file_handler = std::make_shared<IndexFileHandler>(
            fs, std::move(index_manifest_file),
            std::make_shared<IndexFilePathFactories>(path_factory),
            options.DeletionVectorsBitmap64(), pool);
    }
    return std::make_unique<FileSystemWriteRestore>(snapshot_manager, std::move(scan),
                                                    index_file_handler, snapshot_id);
}

}  // namespace

TEST(FileSystemWriteRestoreTest, LatestCommittedIdentifierNoSnapshot) {
    auto fs = std::make_shared<LocalFileSystem>();
    auto snapshot_manager = std::make_shared<SnapshotManager>(
        fs, paimon::test::GetDataDir() + "/orc/append_09.db/not_exist");

    FileSystemWriteRestore restore(snapshot_manager, /*scan=*/nullptr,
                                   /*index_file_handler=*/nullptr, /*snapshot_id=*/std::nullopt);

    ASSERT_OK_AND_ASSIGN(int64_t latest_identifier,
                         restore.LatestCommittedIdentifier("unknown_user"));
    ASSERT_EQ(latest_identifier, std::numeric_limits<int64_t>::min());
}

TEST(FileSystemWriteRestoreTest, LatestCommittedIdentifierWithSnapshot) {
    auto fs = std::make_shared<LocalFileSystem>();
    auto snapshot_manager = std::make_shared<SnapshotManager>(
        fs, paimon::test::GetDataDir() + "/orc/append_09.db/append_09");

    FileSystemWriteRestore restore(snapshot_manager, /*scan=*/nullptr,
                                   /*index_file_handler=*/nullptr, /*snapshot_id=*/std::nullopt);

    ASSERT_OK_AND_ASSIGN(int64_t latest_identifier,
                         restore.LatestCommittedIdentifier("b02e4322-9c5f-41e1-a560-c0156fdf7b9c"));
    ASSERT_EQ(latest_identifier, std::numeric_limits<int64_t>::max());
}

TEST(FileSystemWriteRestoreTest, GetRestoreFilesReturnsEmptyWhenNoLatestSnapshot) {
    auto fs = std::make_shared<LocalFileSystem>();
    auto snapshot_manager = std::make_shared<SnapshotManager>(
        fs, paimon::test::GetDataDir() + "/orc/append_09.db/not_exist");

    FileSystemWriteRestore restore(snapshot_manager, /*scan=*/nullptr,
                                   /*index_file_handler=*/nullptr, /*snapshot_id=*/std::nullopt);

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<RestoreFiles> files,
                         restore.GetRestoreFiles(BinaryRow::EmptyRow(), /*bucket=*/0,
                                                 /*scan_dynamic_bucket_index=*/false,
                                                 /*scan_deletion_vectors_index=*/true,
                                                 /*scan_source_index_payloads=*/false));
    ASSERT_FALSE(files->GetSnapshot().has_value());
    ASSERT_FALSE(files->TotalBuckets().has_value());
    ASSERT_TRUE(files->DataFiles().empty());
    ASSERT_TRUE(files->DeleteVectorsIndex().empty());
}

TEST(FileSystemWriteRestoreTest, RestoresSourceBackedIndexPayloads) {
    const std::string table_path =
        paimon::test::GetDataDir() + "/orc/pk_btree_source_meta.db/pk_btree_source_meta/";
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileSystemWriteRestore> restore,
                         CreateRestore(table_path, GetDefaultPool()));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<RestoreFiles> files,
                         restore->GetRestoreFiles(BinaryRow::EmptyRow(), /*bucket=*/0,
                                                  /*scan_dynamic_bucket_index=*/false,
                                                  /*scan_deletion_vectors_index=*/false,
                                                  /*scan_source_index_payloads=*/true));

    ASSERT_EQ(files->PrimaryKeyIndexPayloads().size(), 1);
    const std::optional<GlobalIndexMeta>& global_index_meta =
        files->PrimaryKeyIndexPayloads()[0]->GetGlobalIndexMeta();
    ASSERT_TRUE(global_index_meta.has_value());
    ASSERT_NE(global_index_meta->source_meta, nullptr);
}

TEST(FileSystemWriteRestoreTest, RestoresDynamicBucketAndDeletionVectorIndexesBySnapshot) {
    const std::string table_path =
        paimon::test::GetDataDir() + "/parquet/pk_dynamic_bucket_dv.db/pk_dynamic_bucket_dv/";

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileSystemWriteRestore> restore_s2,
                         CreateRestore(table_path, GetDefaultPool(), /*snapshot_id=*/2,
                                       /*bucket_filter=*/0));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<RestoreFiles> files_s2,
                         restore_s2->GetRestoreFiles(BinaryRow::EmptyRow(), /*bucket=*/0,
                                                     /*scan_dynamic_bucket_index=*/true,
                                                     /*scan_deletion_vectors_index=*/true,
                                                     /*scan_source_index_payloads=*/false));
    ASSERT_TRUE(files_s2->GetSnapshot().has_value());
    EXPECT_EQ(files_s2->GetSnapshot()->Id(), 2);
    ASSERT_NE(files_s2->DynamicBucketIndex(), nullptr);
    EXPECT_EQ(files_s2->DynamicBucketIndex()->IndexType(), HashIndexFile::HASH_INDEX);
    EXPECT_EQ(files_s2->DynamicBucketIndex()->RowCount(), 3);
    EXPECT_TRUE(files_s2->DeleteVectorsIndex().empty());

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileSystemWriteRestore> restore_s6,
                         CreateRestore(table_path, GetDefaultPool(), /*snapshot_id=*/6,
                                       /*bucket_filter=*/1));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<RestoreFiles> files_s6,
                         restore_s6->GetRestoreFiles(BinaryRow::EmptyRow(), /*bucket=*/1,
                                                     /*scan_dynamic_bucket_index=*/true,
                                                     /*scan_deletion_vectors_index=*/true,
                                                     /*scan_source_index_payloads=*/false));
    ASSERT_TRUE(files_s6->GetSnapshot().has_value());
    EXPECT_EQ(files_s6->GetSnapshot()->Id(), 6);
    ASSERT_NE(files_s6->DynamicBucketIndex(), nullptr);
    EXPECT_EQ(files_s6->DynamicBucketIndex()->IndexType(), HashIndexFile::HASH_INDEX);
    EXPECT_EQ(files_s6->DynamicBucketIndex()->RowCount(), 3);
    ASSERT_EQ(files_s6->DeleteVectorsIndex().size(), 1u);
    EXPECT_EQ(files_s6->DeleteVectorsIndex()[0]->IndexType(),
              DeletionVectorsIndexFile::DELETION_VECTORS_INDEX);

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileSystemWriteRestore> restore_latest,
                         CreateRestore(table_path, GetDefaultPool(), /*snapshot_id=*/std::nullopt,
                                       /*bucket_filter=*/99));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<RestoreFiles> files_missing_bucket,
                         restore_latest->GetRestoreFiles(BinaryRow::EmptyRow(), /*bucket=*/99,
                                                         /*scan_dynamic_bucket_index=*/true,
                                                         /*scan_deletion_vectors_index=*/true,
                                                         /*scan_source_index_payloads=*/false));
    ASSERT_TRUE(files_missing_bucket->GetSnapshot().has_value());
    EXPECT_EQ(files_missing_bucket->DynamicBucketIndex(), nullptr);
    EXPECT_TRUE(files_missing_bucket->DeleteVectorsIndex().empty());

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileSystemWriteRestore> restore_no_handler,
                         CreateRestore(table_path, GetDefaultPool(), /*snapshot_id=*/6,
                                       /*bucket_filter=*/0, /*include_index_handler=*/false));
    ASSERT_NOK_WITH_MSG(restore_no_handler->GetRestoreFiles(BinaryRow::EmptyRow(), /*bucket=*/0,
                                                            /*scan_dynamic_bucket_index=*/true,
                                                            /*scan_deletion_vectors_index=*/false,
                                                            /*scan_source_index_payloads=*/false),
                        "Dynamic bucket index restore requires an index file handler");
    ASSERT_NOK_WITH_MSG(restore_no_handler->GetRestoreFiles(BinaryRow::EmptyRow(), /*bucket=*/0,
                                                            /*scan_dynamic_bucket_index=*/false,
                                                            /*scan_deletion_vectors_index=*/true,
                                                            /*scan_source_index_payloads=*/false),
                        "Deletion vector index restore requires an index file handler");
}

}  // namespace paimon::test
