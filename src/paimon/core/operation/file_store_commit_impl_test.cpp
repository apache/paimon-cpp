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

#include "paimon/core/operation/file_store_commit_impl.h"

#include <algorithm>
#include <cassert>
#include <cstddef>
#include <filesystem>
#include <iostream>
#include <optional>
#include <set>
#include <tuple>
#include <utility>

#include "arrow/c/abi.h"
#include "arrow/c/bridge.h"
#include "arrow/status.h"
#include "arrow/type.h"
#include "fmt/format.h"
#include "gmock/gmock.h"
#include "gtest/gtest.h"
#include "paimon/catalog/catalog.h"
#include "paimon/catalog/identifier.h"
#include "paimon/commit_context.h"
#include "paimon/commit_message.h"
#include "paimon/common/data/binary_row.h"
#include "paimon/common/data/binary_row_writer.h"
#include "paimon/common/factories/io_hook.h"
#include "paimon/common/utils/linked_hash_map.h"
#include "paimon/common/utils/path_util.h"
#include "paimon/common/utils/scope_guard.h"
#include "paimon/core/catalog/commit_lock.h"
#include "paimon/core/catalog/commit_table_request.h"
#include "paimon/core/core_options.h"
#include "paimon/core/deletionvectors/deletion_vectors_index_file.h"
#include "paimon/core/index/data_evolution_index_source_meta.h"
#include "paimon/core/index/deletion_vector_meta.h"
#include "paimon/core/index/global_index_meta.h"
#include "paimon/core/index/hash_index_file.h"
#include "paimon/core/index/index_file_meta.h"
#include "paimon/core/index/index_path_factory.h"
#include "paimon/core/io/compact_increment.h"
#include "paimon/core/io/data_file_meta.h"
#include "paimon/core/io/data_file_path_factory.h"
#include "paimon/core/io/data_increment.h"
#include "paimon/core/manifest/file_kind.h"
#include "paimon/core/manifest/file_source.h"
#include "paimon/core/manifest/index_manifest_entry.h"
#include "paimon/core/manifest/index_manifest_file.h"
#include "paimon/core/manifest/manifest_committable.h"
#include "paimon/core/manifest/manifest_entry.h"
#include "paimon/core/manifest/manifest_file.h"
#include "paimon/core/manifest/manifest_file_meta.h"
#include "paimon/core/manifest/manifest_list.h"
#include "paimon/core/operation/commit/realtime_commit_properties.h"
#include "paimon/core/operation/commit/row_id_column_conflict_checker.h"
#include "paimon/core/operation/metrics/commit_metrics.h"
#include "paimon/core/partition/partition_statistics.h"
#include "paimon/core/schema/schema_manager.h"
#include "paimon/core/schema/table_schema.h"
#include "paimon/core/stats/simple_stats.h"
#include "paimon/core/table/sink/commit_message_impl.h"
#include "paimon/core/table/system/system_table_schema.h"
#include "paimon/core/utils/branch_manager.h"
#include "paimon/core/utils/file_store_path_factory.h"
#include "paimon/core/utils/file_utils.h"
#include "paimon/core/utils/snapshot_manager.h"
#include "paimon/data/timestamp.h"
#include "paimon/defs.h"
#include "paimon/factories/factory_creator.h"
#include "paimon/fs/file_system.h"
#include "paimon/fs/local/local_file_system.h"
#include "paimon/fs/local/local_file_system_factory.h"
#include "paimon/memory/bytes.h"
#include "paimon/memory/memory_pool.h"
#include "paimon/metrics.h"
#include "paimon/testing/mock/mock_catalog.h"
#include "paimon/testing/utils/binary_row_generator.h"
#include "paimon/testing/utils/io_exception_helper.h"
#include "paimon/testing/utils/snapshot_test_helper.h"
#include "paimon/testing/utils/testharness.h"
#include "paimon/testing/utils/timezone_guard.h"

namespace paimon::test {

class GmockFileSystem : public LocalFileSystem {
 public:
    MOCK_METHOD(Status, ReadFile, (const std::string& path, std::string* content), (override));
    MOCK_METHOD(Status, ListDir,
                (const std::string& directory, std::vector<BasicFileStatus>* file_status_list),
                (const, override));
    MOCK_METHOD(Status, AtomicStore, (const std::string& path, const std::string& content),
                (override));
    MOCK_METHOD(Result<bool>, Exists, (const std::string& path), (const, override));
};

class GmockFileSystemFactory : public LocalFileSystemFactory {
 public:
    const char* Identifier() const override {
        return "gmock_fs";
    }

    Result<std::unique_ptr<FileSystem>> Create(
        const std::string& path, const std::map<std::string, std::string>& options) const override {
        auto fs = std::make_unique<testing::NiceMock<GmockFileSystem>>();
        auto fs_ptr = fs.get();
        using ::testing::A;
        using ::testing::Invoke;

        ON_CALL(*fs, ListDir(A<const std::string&>(), A<std::vector<BasicFileStatus>*>()))
            .WillByDefault(Invoke([fs_ptr](const std::string& directory,
                                           std::vector<BasicFileStatus>* file_status_list) {
                return fs_ptr->LocalFileSystem::ListDir(directory, file_status_list);
            }));

        ON_CALL(*fs, ReadFile(A<const std::string&>(), A<std::string*>()))
            .WillByDefault(Invoke([fs_ptr](const std::string& path, std::string* content) {
                return fs_ptr->FileSystem::ReadFile(path, content);
            }));

        ON_CALL(*fs, AtomicStore(A<const std::string&>(), A<const std::string&>()))
            .WillByDefault(Invoke([fs_ptr](const std::string& path, const std::string& content) {
                return fs_ptr->FileSystem::AtomicStore(path, content);
            }));

        ON_CALL(*fs, Exists(A<const std::string&>()))
            .WillByDefault(Invoke([fs_ptr](const std::string& path) {
                return fs_ptr->LocalFileSystem::Exists(path);
            }));

        return fs;
    }
};

class FileStoreCommitImplTest : public testing::Test {
 public:
    void SetUp() override {
        auto factory_creator = paimon::FactoryCreator::GetInstance();
        factory_creator->Register("gmock_fs", (new GmockFileSystemFactory));
        dir_ = UniqueTestDirectory::Create();
        ASSERT_TRUE(dir_);
        test_root_ = dir_->Str();
        file_system_ = std::make_shared<LocalFileSystem>();
        fields_ = {arrow::field("f0", arrow::utf8()), arrow::field("f1", arrow::int32()),
                   arrow::field("f2", arrow::int32()), arrow::field("f3", arrow::float64())};
        ASSERT_OK_AND_ASSIGN(auto catalog, Catalog::Create(test_root_, {}));
        ASSERT_OK(catalog->CreateDatabase("foo", {}, /*ignore_if_exists=*/false));
        arrow::Schema typed_schema(fields_);
        ::ArrowSchema schema;
        ASSERT_TRUE(arrow::ExportSchema(typed_schema, &schema).ok());
        ASSERT_OK(catalog->CreateTable(Identifier("foo", "bar"), &schema,
                                       /*partition_keys=*/{"f1"},
                                       /*primary_keys=*/{}, {},
                                       /*ignore_if_exists=*/false));
        table_path_ = PathUtil::JoinPath(test_root_, "foo.db/bar");
        ASSERT_OK_AND_ASSIGN(table_schema_, catalog->LoadTableSchema(Identifier("foo", "bar")));
    }
    void TearDown() override {
        auto factory_creator = paimon::FactoryCreator::GetInstance();
        factory_creator->TEST_Unregister("gmock_fs");
    }

    void Print(const std::vector<ManifestEntry>& entries) {
        for (const auto& entry : entries) {
            std::cout << entry.FileName() << " ";
        }
        std::cout << std::endl;
    }

    ManifestEntry CreateManifestEntry(const std::string& file_name, const FileKind& kind) const {
        int32_t arity = 1;
        BinaryRow row(arity);
        BinaryRowWriter writer(&row, 20, GetDefaultPool().get());
        writer.WriteInt(0, 10);
        writer.Complete();
        return CreateManifestEntry(file_name, row, kind);
    }

    ManifestEntry CreateManifestEntry(const std::string& file_name, const BinaryRow& partition,
                                      const FileKind& kind) const {
        return CreateManifestEntry(file_name, partition, kind, DataFileMeta::EmptyMinKey(),
                                   DataFileMeta::EmptyMaxKey(), /*level=*/2, /*bucket=*/0);
    }

    ManifestEntry CreateManifestEntry(const std::string& file_name, const BinaryRow& partition,
                                      const FileKind& kind, const BinaryRow& min_key,
                                      const BinaryRow& max_key, int32_t level, int32_t bucket = 0,
                                      int32_t total_buckets = 2) const {
        auto data_file_meta = std::make_shared<DataFileMeta>(
            file_name, 1024, 8, min_key, max_key, SimpleStats::EmptyStats(),
            SimpleStats::EmptyStats(), /*min_seq_no=*/16, /*max_seq_no=*/32,
            /*schema_id=*/1, level,
            /*extra_files=*/std::vector<std::optional<std::string>>(),
            /*creation_time=*/Timestamp(0, 0),
            /*delete_row_count=*/3,
            /*embedded_index=*/nullptr, /*file_source=*/std::nullopt,
            /*external_path=*/std::nullopt,
            /*value_stats_cols=*/std::nullopt, /*first_row_id=*/std::nullopt,
            /*write_cols=*/std::nullopt, /*column_max_sequence_numbers=*/std::nullopt);
        return ManifestEntry(kind, partition, bucket, total_buckets, data_file_meta);
    }

    BinaryRow CreateIntRow(int32_t value) const {
        BinaryRow row(1);
        BinaryRowWriter writer(&row, 20, GetDefaultPool().get());
        writer.WriteInt(0, value);
        writer.Complete();
        return row;
    }

    ManifestEntry CreateManifestEntryWithNoPartition(const std::string& file_name,
                                                     const FileKind& kind) const {
        auto data_file_meta = std::make_shared<DataFileMeta>(
            file_name, 1024, 8, DataFileMeta::EmptyMinKey(), DataFileMeta::EmptyMaxKey(),
            SimpleStats::EmptyStats(), SimpleStats::EmptyStats(), /*min_seq_no=*/16,
            /*max_seq_no=*/32,
            /*schema_id=*/1, /*level=*/2,
            /*extra_files=*/std::vector<std::optional<std::string>>(),
            /*creation_time=*/Timestamp(0, 0),
            /*delete_row_count=*/3,
            /*embedded_index=*/nullptr, /*file_source=*/std::nullopt,
            /*external_path=*/std::nullopt,
            /*value_stats_cols=*/std::nullopt, /*first_row_id=*/std::nullopt,
            /*write_cols=*/std::nullopt, /*column_max_sequence_numbers=*/std::nullopt);
        return ManifestEntry(kind, BinaryRow::EmptyRow(), 0, 2, data_file_meta);
    }

    std::set<std::string> CollectFileNames(const std::vector<ManifestEntry>& entries) {
        std::set<std::string> result;
        for (const auto& entry : entries) {
            result.insert(entry.FileName());
        }
        return result;
    }

    std::set<std::string> NewFileNames(const std::vector<std::shared_ptr<CommitMessage>>& msgs) {
        std::set<std::string> names;
        for (const std::shared_ptr<CommitMessage>& msg : msgs) {
            std::shared_ptr<CommitMessageImpl> impl =
                std::dynamic_pointer_cast<CommitMessageImpl>(msg);
            if (impl == nullptr) {
                ADD_FAILURE() << "commit message is not a CommitMessageImpl";
                continue;
            }
            for (const std::shared_ptr<DataFileMeta>& file :
                 impl->GetNewFilesIncrement().NewFiles()) {
                names.insert(file->file_name);
            }
        }
        EXPECT_FALSE(names.empty()) << "these commit messages add no data file";
        return names;
    }

    std::shared_ptr<MockVersionManagedCatalog> CreateCatalog(
        Result<bool> answer = true, const std::string& table_uuid = "mock-table-uuid") const {
        auto catalog = std::make_shared<MockVersionManagedCatalog>(std::move(answer), table_uuid);
        catalog->SetTableSchema(table_schema_);
        return catalog;
    }

    std::shared_ptr<Schema> TableSchemaWithId(int64_t schema_id) const {
        EXPECT_OK_AND_ASSIGN(
            std::unique_ptr<TableSchema> evolved,
            TableSchema::Create(schema_id, arrow::schema(fields_), {"f1"}, {}, {}));
        return std::shared_ptr<Schema>(std::move(evolved));
    }

    std::shared_ptr<MockVersionManagedCatalog> CreateCatalogServingSchemaId(
        int64_t schema_id) const {
        std::shared_ptr<MockVersionManagedCatalog> catalog = CreateCatalog();
        catalog->SetTableSchema(TableSchemaWithId(schema_id));
        return catalog;
    }

    static std::vector<std::string> FirstCommitMessageFiles() {
        return {"/f1=10/bucket-0/data-51a45441-6037-4af3-b67b-5cefd75dc6f2-0.orc",
                "/f1=10/bucket-1/data-6828284c-e707-49b5-af6b-69be79af120c-0.orc",
                "/f1=20/bucket-0/data-8dc7f04c-3c98-48b2-9d56-834d746c4a40-0.orc",
                "/f1=10/bucket-1/data-fd1d2255-43f2-4534-b4cc-08b29e662940-0.orc",
                "/f1=20/bucket-0/data-7b3f4cc7-116b-4d2f-9c62-5dadc1f11bcb-0.orc"};
    }

    Status PrepareFirstCommitMessageFiles() {
        return PrepareFakeFiles(FirstCommitMessageFiles());
    }

    void PublishAcceptedSnapshots(const std::shared_ptr<MockVersionManagedCatalog>& catalog) {
        MockVersionManagedCatalog* raw = catalog.get();
        std::shared_ptr<FileSystem> fs = file_system_;
        std::string table_path = table_path_;
        catalog->SetOnCommit([raw, fs, table_path]() {
            if (raw->AcceptedSnapshots().empty()) {
                return;
            }
            const Snapshot& taken = raw->AcceptedSnapshots().back();
            SnapshotManager manager(fs, table_path);
            ASSERT_OK(fs->Mkdirs(manager.SnapshotDirectory()));
            ASSERT_OK_AND_ASSIGN(std::string json, taken.ToJsonString());
            ASSERT_OK(fs->WriteFile(manager.SnapshotPath(taken.Id()), json, true));
        });
    }

    std::vector<std::shared_ptr<CommitMessage>> CommitMessagesOfRound(int32_t round) const {
        std::vector<std::shared_ptr<CommitMessage>> msgs = GetCommitMessages(
            paimon::test::GetDataDir() + "/orc/append_09.db/append_09/commit_messages/" +
                "commit_messages-0" + std::to_string(round),
            3);
        EXPECT_GT(msgs.size(), 0u) << "no commit messages in fixture commit_messages-0" << round;
        return msgs;
    }

    void CommitAsCompetitor(int32_t round, int64_t commit_identifier) {
        CommitContextBuilder builder(table_path_, "competitor");
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> context,
                             builder.AddOption(Options::FILE_SYSTEM, "local").Finish());
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreCommit> competitor,
                             FileStoreCommit::Create(std::move(context)));
        ASSERT_OK(competitor->Commit(CommitMessagesOfRound(round), commit_identifier));
    }

    Result<Snapshot> MakeHistorySnapshot(int64_t id, const Snapshot::CommitKind& kind,
                                         const std::vector<ManifestEntry>& entries,
                                         FileStoreCommitImpl* impl) {
        PAIMON_ASSIGN_OR_RAISE(std::vector<ManifestFileMeta> manifests,
                               impl->manifest_file_->Write(entries));
        std::pair<std::string, int64_t> delta_list;
        PAIMON_ASSIGN_OR_RAISE(delta_list, impl->manifest_list_->Write(manifests));
        return Snapshot(id, /*schema_id=*/0, /*base_manifest_list=*/"", std::nullopt,
                        delta_list.first, delta_list.second, std::nullopt, std::nullopt,
                        std::nullopt, "history-writer", id, kind, /*time_millis=*/0,
                        /*total_record_count=*/100,
                        /*delta_record_count=*/0, std::nullopt, std::nullopt, std::nullopt,
                        std::nullopt, /*next_row_id=*/100);
    }

    struct CatalogCommitSpec {
        std::shared_ptr<Catalog> catalog;
        std::string commit_user = "commit_user_1";
        std::string root_path;
        std::optional<Identifier> identifier = Identifier("db", "tbl");
        std::optional<std::string> table_id;
        bool append_commit_check_conflict = false;
        std::map<std::string, std::string> options;
    };

    Result<std::unique_ptr<FileStoreCommit>> CreateCatalogCommit(
        const CatalogCommitSpec& spec) const {
        CommitContextBuilder builder(spec.root_path.empty() ? table_path_ : spec.root_path,
                                     spec.commit_user);
        builder.AddOption(Options::FILE_SYSTEM, "local")
            .WithCatalog(spec.catalog, spec.identifier.value())
            .AppendCommitCheckConflict(spec.append_commit_check_conflict);
        if (spec.table_id) {
            builder.WithTableId(spec.table_id.value());
        }
        for (const auto& [key, value] : spec.options) {
            builder.AddOption(key, value);
        }
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<CommitContext> context, builder.Finish());
        return FileStoreCommit::Create(std::move(context));
    }

    Result<std::unique_ptr<FileStoreCommit>> CreateCatalogCommit(
        const std::shared_ptr<Catalog>& catalog) const {
        CatalogCommitSpec spec;
        spec.catalog = catalog;
        return CreateCatalogCommit(spec);
    }

    void BuildRealtimeProgress(FileStoreCommitImpl* commit_impl,
                               const std::vector<std::shared_ptr<CommitMessage>>& msgs,
                               std::vector<RealtimeCommitProgress>* progress) {
        for (const std::shared_ptr<CommitMessage>& message : msgs) {
            std::shared_ptr<CommitMessageImpl> message_impl =
                std::dynamic_pointer_cast<CommitMessageImpl>(message);
            ASSERT_NE(nullptr, message_impl);
            std::map<std::string, std::string> partition;
            ASSERT_OK_AND_ASSIGN(partition, commit_impl->PartitionToMap(message_impl->Partition()));
            progress->push_back(RealtimeCommitProgress{
                message, RealtimePartitionBucket(std::move(partition), message_impl->Bucket()),
                OffsetRange(0, 1)});
        }
    }

    struct TwoWriterRecovery {
        std::shared_ptr<MockVersionManagedCatalog> catalog;
        std::unique_ptr<FileStoreCommit> first_commit;
        std::map<int64_t, std::vector<std::shared_ptr<CommitMessage>>> inputs;
    };

    void SetUpTwoWriterRecovery(bool publish_snapshots, TwoWriterRecovery* recovery) {
        recovery->catalog = CreateCatalog();
        recovery->catalog->CheckBaseSnapshotUuid();
        if (publish_snapshots) {
            PublishAcceptedSnapshots(recovery->catalog);
        }

        ASSERT_OK_AND_ASSIGN(recovery->first_commit, CreateCatalogCommit(recovery->catalog));
        ASSERT_OK(PrepareFirstCommitMessageFiles());
        recovery->inputs[7] = CommitMessagesOfRound(1);
        ASSERT_OK_AND_ASSIGN(int32_t committed,
                             recovery->first_commit->FilterAndCommit(recovery->inputs, 5));
        ASSERT_EQ(1, committed);

        CatalogCommitSpec other_spec;
        other_spec.catalog = recovery->catalog;
        other_spec.commit_user = "commit_user_2";
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreCommit> other_commit,
                             CreateCatalogCommit(other_spec));
        ASSERT_OK(other_commit->Commit(CommitMessagesOfRound(2), 1));
        ASSERT_EQ(recovery->catalog->AcceptedSnapshots().size(), 2u);
        ASSERT_EQ(recovery->catalog->AcceptedSnapshots().back().CommitUser(), "commit_user_2");
    }

    void CheckExpireIsRefusedWithoutDeleting(const std::string& branch,
                                             const std::string& expected_msg) {
        CommitContextBuilder builder(table_path_, "commit_user_1");
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> context,
                             builder.AddOption(Options::FILE_SYSTEM, "local")
                                 .AddOption(Options::BRANCH, branch)
                                 .AddOption(Options::SNAPSHOT_NUM_RETAINED_MIN, "1")
                                 .AddOption(Options::SNAPSHOT_NUM_RETAINED_MAX, "1")
                                 .AddOption(Options::SNAPSHOT_TIME_RETAINED, "1ms")
                                 .Finish());
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreCommit> commit,
                             FileStoreCommit::Create(std::move(context)));
        ASSERT_OK(PrepareFirstCommitMessageFiles());
        ASSERT_OK(commit->Commit(CommitMessagesOfRound(1), /*commit_identifier=*/1));
        ASSERT_OK(commit->DropPartition({{{"f1", "10"}}}, /*commit_identifier=*/2));

        SnapshotManager snapshot_manager(file_system_, table_path_, branch);
        ASSERT_OK_AND_ASSIGN(Snapshot first, snapshot_manager.LoadSnapshot(1));
        const std::string manifest_dir = PathUtil::JoinPath(table_path_, "manifest");
        size_t manifest_count = CountFiles(manifest_dir);
        ASSERT_GT(manifest_count, 0u);

        Result<int32_t> expired = commit->Expire();
        ASSERT_TRUE(expired.status().IsNotImplemented()) << expired.status().ToString();
        ASSERT_NOK_WITH_MSG(expired, expected_msg);

        ASSERT_OK_AND_ASSIGN(bool snapshot_exists, snapshot_manager.SnapshotExists(1));
        ASSERT_TRUE(snapshot_exists);
        ASSERT_OK_AND_ASSIGN(std::optional<int64_t> earliest_id,
                             snapshot_manager.EarliestSnapshotId());
        ASSERT_EQ(earliest_id, std::optional<int64_t>(1));
        for (const std::string& manifest_list :
             {first.BaseManifestList(), first.DeltaManifestList()}) {
            ASSERT_OK_AND_ASSIGN(bool manifest_list_exists, file_system_->Exists(PathUtil::JoinPath(
                                                                manifest_dir, manifest_list)));
            ASSERT_TRUE(manifest_list_exists) << manifest_list;
        }
        ASSERT_EQ(CountFiles(manifest_dir), manifest_count);
        for (const std::string& data_file : FirstCommitMessageFiles()) {
            ASSERT_OK_AND_ASSIGN(bool data_file_exists,
                                 file_system_->Exists(PathUtil::JoinPath(table_path_, data_file)));
            ASSERT_TRUE(data_file_exists) << data_file;
        }
    }

    size_t CountFiles(const std::string& dir) const {
        size_t count = 0;
        std::error_code ec;
        for (std::filesystem::directory_iterator it(dir, ec), end; it != end; it.increment(ec)) {
            if (it->is_regular_file(ec)) {
                ++count;
            }
        }
        return count;
    }

    std::shared_ptr<IndexFileMeta> CreateIndexFileMeta(const std::string& file_name,
                                                       const std::string& index_type = "bitmap") {
        return std::make_shared<IndexFileMeta>(index_type, file_name, /*file_size=*/100,
                                               /*row_count=*/5, /*dv_ranges=*/std::nullopt,
                                               /*external_path=*/std::nullopt,
                                               /*global_index_meta=*/std::nullopt);
    }

    std::shared_ptr<IndexFileMeta> CreateGlobalIndexFileMeta(const std::string& file_name,
                                                             int64_t row_range_start,
                                                             int64_t row_range_end) {
        GlobalIndexMeta global_index(row_range_start, row_range_end, /*index_field_id=*/1,
                                     /*extra_field_ids=*/std::nullopt,
                                     std::make_shared<Bytes>("meta", GetDefaultPool().get()));
        return std::make_shared<IndexFileMeta>(
            "HASH", file_name, /*file_size=*/100, /*row_count=*/5,
            /*dv_ranges=*/std::nullopt, /*external_path=*/std::nullopt, global_index);
    }

    std::shared_ptr<DataFileMeta> CreateLeveledDataFileMeta(const std::string& file_name,
                                                            const BinaryRow& min_key,
                                                            const BinaryRow& max_key, int32_t level,
                                                            int32_t schema_id = 0) {
        return std::make_shared<DataFileMeta>(
            file_name, 1024, 8, min_key, max_key, SimpleStats::EmptyStats(),
            SimpleStats::EmptyStats(), /*min_seq_no=*/16, /*max_seq_no=*/32, schema_id, level,
            /*extra_files=*/std::vector<std::optional<std::string>>(),
            /*creation_time=*/Timestamp(0, 0),
            /*delete_row_count=*/std::nullopt,
            /*embedded_index=*/nullptr, FileSource::Append(),
            /*value_stats_cols=*/std::nullopt,
            /*external_path=*/std::nullopt, /*first_row_id=*/std::nullopt,
            /*write_cols=*/std::nullopt, /*column_max_sequence_numbers=*/std::nullopt);
    }

    std::shared_ptr<DataFileMeta> CreateAppendDataFileMeta(const std::string& file_name,
                                                           int64_t row_count) {
        return std::make_shared<DataFileMeta>(
            file_name, 1024, row_count, DataFileMeta::EmptyMinKey(), DataFileMeta::EmptyMaxKey(),
            SimpleStats::EmptyStats(), SimpleStats::EmptyStats(), /*min_seq_no=*/16,
            /*max_seq_no=*/32,
            /*schema_id=*/1, /*level=*/2,
            /*extra_files=*/std::vector<std::optional<std::string>>(),
            /*creation_time=*/Timestamp(0, 0),
            /*delete_row_count=*/std::nullopt,
            /*embedded_index=*/nullptr, FileSource::Append(),
            /*value_stats_cols=*/std::nullopt,
            /*external_path=*/std::nullopt, /*first_row_id=*/std::nullopt,
            /*write_cols=*/std::nullopt, /*column_max_sequence_numbers=*/std::nullopt);
    }

    std::shared_ptr<CommitMessage> CreateRowIdCommitMessage(const std::string& file_name,
                                                            std::optional<int64_t> first_row_id,
                                                            int64_t schema_id = 0) {
        auto file = CreateAppendDataFileMeta(file_name, 10);
        file->schema_id = schema_id;
        if (first_row_id) {
            file->AssignFirstRowId(first_row_id.value());
        }
        return std::make_shared<CommitMessageImpl>(
            CreateIntRow(10), 0, 2, DataIncrement({file}, {}, {}), CompactIncrement({}, {}, {}));
    }

    bool IsStringInSet(const std::set<std::string>& strSet, const std::string& target) {
        return strSet.find(target) != strSet.end();
    }

    bool HitIOHook(const Status& status) {
        if (status.ToString().find("io hook triggered io error") != std::string::npos) {
            return true;
        }
        return false;
    }

    bool HitIOHookInCommitHint(const Status& status) {
        if (status.ToString().find("io hook triggered io error at position") != std::string::npos &&
            (status.ToString().find("snapshot/LATEST") != std::string::npos ||
             status.ToString().find("snapshot/EARLIEST") != std::string::npos)) {
            return true;
        }
        return false;
    }

 private:
    Status PrepareFakeFiles(const std::vector<std::string>& files) {
        for (const auto& file : files) {
            auto path = PathUtil::JoinPath(table_path_, file);
            PAIMON_RETURN_NOT_OK(
                file_system_->WriteFile(path, /*content=*/"", /*overwrite=*/false));
        }
        return Status::OK();
    }

    bool IsEqualMsgs(const std::vector<std::shared_ptr<CommitMessage>>& expected_msgs,
                     const std::vector<std::shared_ptr<CommitMessage>>& actual_msgs) {
        if (expected_msgs.size() != actual_msgs.size()) {
            return false;
        }
        for (size_t i = 0; i < expected_msgs.size(); i++) {
            auto actual = std::dynamic_pointer_cast<CommitMessageImpl>(actual_msgs[i]);
            auto expected = std::dynamic_pointer_cast<CommitMessageImpl>(expected_msgs[i]);
            if (*actual == *expected) {
                continue;
            } else {
                return false;
            }
        }
        return true;
    }

    std::vector<std::shared_ptr<CommitMessage>> GetCommitMessages(const std::string& path,
                                                                  int32_t version) const {
        auto file_system = GetFileSystem();
        EXPECT_OK_AND_ASSIGN(FileStatus file, file_system->GetFileStatus(path));
        std::vector<uint8_t> buffer(file.GetLen(), 0);

        EXPECT_OK_AND_ASSIGN(std::unique_ptr<InputStream> in_stream, file_system->Open(path));
        EXPECT_TRUE(in_stream);
        EXPECT_OK_AND_ASSIGN(
            [[maybe_unused]] int64_t length,
            in_stream->Read(reinterpret_cast<char*>(buffer.data()), buffer.size()));
        EXPECT_OK(in_stream->Close());
        auto pool = GetDefaultPool();

        EXPECT_OK_AND_ASSIGN(
            std::vector<std::shared_ptr<CommitMessage>> ret,
            CommitMessage::DeserializeList(version, reinterpret_cast<char*>(buffer.data()),
                                           buffer.size(), pool));
        return ret;
    }

    std::shared_ptr<FileSystem> GetFileSystem() const {
        return file_system_;
    }

    std::unique_ptr<UniqueTestDirectory> dir_;
    std::string test_root_;
    std::string table_path_;
    std::shared_ptr<Schema> table_schema_;
    std::shared_ptr<FileSystem> file_system_;
    arrow::FieldVector fields_;
};

TEST_F(FileStoreCommitImplTest, TestCommit) {
    CommitContextBuilder context_builder(table_path_, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> commit_context,
                         context_builder.AddOption(Options::MANIFEST_TARGET_FILE_SIZE, "8mb")
                             .AddOption(Options::FILE_SYSTEM, "local")
                             .Finish());

    ASSERT_OK_AND_ASSIGN(auto commit, FileStoreCommit::Create(std::move(commit_context)));

    std::vector<std::shared_ptr<CommitMessage>> msgs =
        GetCommitMessages(paimon::test::GetDataDir() +
                              "/orc/append_09.db/append_09/commit_messages/commit_messages-01",
                          /*version=*/3);
    ASSERT_GT(msgs.size(), 0);
    ASSERT_OK(commit->Commit(msgs));
    ASSERT_NOK_WITH_MSG(commit->GetLastCommitTableRequest(),
                        "renaming snapshot commit do not support get last commit table request");
    std::shared_ptr<Metrics> metrics = commit->GetCommitMetrics();
    ASSERT_TRUE(metrics);
    ASSERT_OK_AND_ASSIGN(uint64_t counter,
                         metrics->GetCounter(CommitMetrics::LAST_COMMIT_ATTEMPTS));
    ASSERT_EQ(1u, counter);
    ASSERT_OK_AND_ASSIGN(
        bool exist, file_system_->Exists(PathUtil::JoinPath(table_path_, "snapshot/snapshot-1")));
    ASSERT_TRUE(exist);
}

TEST_F(FileStoreCommitImplTest, TestRESTCatalogCommit) {
    TimezoneGuard guard("Asia/Shanghai");
    CommitContextBuilder context_builder(table_path_, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> commit_context,
                         context_builder.AddOption(Options::MANIFEST_TARGET_FILE_SIZE, "8mb")
                             .AddOption(Options::FILE_SYSTEM, "local")
                             .UseRESTCatalogCommit(true)
                             .WithTableId("table-uuid")
                             .Finish());

    ASSERT_OK_AND_ASSIGN(auto commit, FileStoreCommit::Create(std::move(commit_context)));

    std::vector<std::shared_ptr<CommitMessage>> msgs = CommitMessagesOfRound(1);
    ASSERT_NOK_WITH_MSG(commit->GetLastCommitTableRequest(),
                        "Should call Commit first before GetLastCommitTableRequest.");
    ASSERT_OK(commit->Commit(msgs));

    ASSERT_OK_AND_ASSIGN(std::string commit_table_request_str, commit->GetLastCommitTableRequest());
    ASSERT_OK_AND_ASSIGN(CommitTableRequest commit_table_request,
                         CommitTableRequest::FromJsonString(commit_table_request_str));
    Snapshot expected_snapshot(
        /*version=*/3, /*id=*/1, /*schema_id=*/0,
        /*base_manifest_list=*/"manifest-list-3879e56f-2f27-49ae-a2f3-3dcbb8eb0beb-0",
        /*base_manifest_list_size=*/291,
        /*delta_manifest_list=*/"manifest-list-3879e56f-2f27-49ae-a2f3-3dcbb8eb0beb-1",
        /*delta_manifest_list_size=*/1342, /*changelog_manifest_list=*/std::nullopt,
        /*changelog_manifest_list_size=*/std::nullopt, /*index_manifest=*/std::nullopt,
        /*commit_user=*/"commit_user_1", /*commit_identifier=*/9223372036854775807,
        /*commit_kind=*/Snapshot::CommitKind::Append(), /*time_millis=*/1758097357597,
        /*total_record_count=*/5, /*delta_record_count=*/5, /*changelog_record_count=*/std::nullopt,
        /*watermark=*/std::nullopt, /*statistics=*/std::nullopt, /*properties=*/std::nullopt,
        /*next_row_id=*/0);
    std::vector<PartitionStatistics> expected_partition_statistics = {
        PartitionStatistics(/*spec=*/{{"f1", "20"}}, /*record_count=*/1, /*file_size_in_bytes=*/541,
                            /*file_count=*/1,
                            /*last_file_creation_time=*/1724090888743l - 28800000l,
                            /*total_buckets=*/-1),
        PartitionStatistics(/*spec=*/{{"f1", "10"}}, /*record_count=*/4,
                            /*file_size_in_bytes=*/1118, /*file_count=*/2,
                            /*last_file_creation_time=*/1724090888727l - 28800000l,
                            /*total_buckets=*/-1)};
    CommitTableRequest expected_commit_table_request("table-uuid", std::nullopt, expected_snapshot,
                                                     expected_partition_statistics);
    ASSERT_TRUE(commit_table_request.TEST_Equal(expected_commit_table_request));
    ASSERT_TRUE(commit_table_request.GetSnapshot().Uuid().has_value());
    ASSERT_EQ(commit_table_request.GetSnapshot().Uuid().value().size(), 36u);

    std::shared_ptr<Metrics> metrics = commit->GetCommitMetrics();
    ASSERT_TRUE(metrics);
    ASSERT_OK_AND_ASSIGN(uint64_t counter,
                         metrics->GetCounter(CommitMetrics::LAST_COMMIT_ATTEMPTS));
    ASSERT_EQ(1u, counter);
    ASSERT_OK_AND_ASSIGN(
        bool exist, file_system_->Exists(PathUtil::JoinPath(table_path_, "snapshot/snapshot-1")));
    ASSERT_FALSE(exist);
}

TEST_F(FileStoreCommitImplTest, TestCommitCarriesBaseSnapshotUuid) {
    std::vector<std::shared_ptr<CommitMessage>> msgs = CommitMessagesOfRound(1);

    CommitContextBuilder base_builder(table_path_, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> base_context,
                         base_builder.AddOption(Options::FILE_SYSTEM, "local").Finish());
    ASSERT_OK_AND_ASSIGN(auto base_commit, FileStoreCommit::Create(std::move(base_context)));
    ASSERT_OK(base_commit->Commit(msgs, 1));

    std::string snapshot_path = PathUtil::JoinPath(table_path_, "snapshot/snapshot-1");
    ASSERT_OK_AND_ASSIGN(Snapshot base_snapshot, Snapshot::FromPath(file_system_, snapshot_path));
    ASSERT_TRUE(base_snapshot.Uuid().has_value());
    const std::string base_uuid = base_snapshot.Uuid().value();

    CommitContextBuilder rest_builder(table_path_, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> rest_context,
                         rest_builder.AddOption(Options::FILE_SYSTEM, "local")
                             .UseRESTCatalogCommit(true)
                             .WithTableId("table-uuid")
                             .Finish());
    ASSERT_OK_AND_ASSIGN(auto rest_commit, FileStoreCommit::Create(std::move(rest_context)));
    ASSERT_OK(rest_commit->Commit(msgs, 2));

    ASSERT_OK_AND_ASSIGN(std::string request_str, rest_commit->GetLastCommitTableRequest());
    ASSERT_OK_AND_ASSIGN(CommitTableRequest request,
                         CommitTableRequest::FromJsonString(request_str));
    ASSERT_EQ(request.GetTableId(), std::optional<std::string>("table-uuid"));
    ASSERT_EQ(request.GetBaseSnapshotUuid(), std::optional<std::string>(base_uuid));
    ASSERT_EQ(request.GetSnapshot().Id(), 2);
    ASSERT_TRUE(request.GetSnapshot().Uuid().has_value());
    ASSERT_EQ(request.GetSnapshot().Uuid().value().size(), 36u);
    ASSERT_NE(request.GetSnapshot().Uuid(), request.GetBaseSnapshotUuid());

    auto catalog = CreateCatalog();
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreCommit> catalog_commit,
                         CreateCatalogCommit(catalog));
    ASSERT_OK(catalog_commit->Commit(msgs, 3));

    ASSERT_EQ(catalog->CommitCalls().size(), 1u);
    ASSERT_EQ(catalog->CommitCalls().front().base_snapshot_uuid,
              std::optional<std::string>(base_uuid));
    ASSERT_EQ(catalog->CommitCalls().front().snapshot.Id(), 2);
}

TEST_F(FileStoreCommitImplTest, TestCatalogCommitTakesTheSnapshot) {
    auto catalog = CreateCatalog();
    CatalogCommitSpec spec;
    spec.catalog = catalog;
    spec.table_id = "table-uuid-1";
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreCommit> commit, CreateCatalogCommit(spec));

    std::vector<std::shared_ptr<CommitMessage>> msgs = CommitMessagesOfRound(1);
    ASSERT_OK(commit->Commit(msgs));

    ASSERT_EQ(catalog->CommitCalls().size(), 1u);
    const MockVersionManagedCatalog::CommitCall& call = catalog->CommitCalls().front();
    ASSERT_EQ(call.identifier, Identifier("db", "tbl"));
    ASSERT_EQ(call.table_uuid, std::optional<std::string>("table-uuid-1"));
    ASSERT_EQ(call.base_snapshot_uuid, std::nullopt);
    ASSERT_EQ(call.snapshot.Id(), 1);
    ASSERT_EQ(catalog->GetTableCalls(), 0u);
    ASSERT_GT(catalog->LoadTableSchemaCalls(), 0u);

    ASSERT_OK_AND_ASSIGN(std::string request_str, commit->GetLastCommitTableRequest());
    ASSERT_OK_AND_ASSIGN(CommitTableRequest request,
                         CommitTableRequest::FromJsonString(request_str));
    ASSERT_EQ(request.GetTableId(), std::optional<std::string>("table-uuid-1"));
    ASSERT_EQ(request.GetBaseSnapshotUuid(), std::nullopt);
    ASSERT_EQ(request.GetSnapshot().Id(), 1);

    ASSERT_OK_AND_ASSIGN(
        bool exist, file_system_->Exists(PathUtil::JoinPath(table_path_, "snapshot/snapshot-1")));
    ASSERT_FALSE(exist);
    ASSERT_OK_AND_ASSIGN(bool hint_exist,
                         file_system_->Exists(PathUtil::JoinPath(table_path_, "snapshot/LATEST")));
    ASSERT_FALSE(hint_exist);
    ASSERT_GT(CountFiles(PathUtil::JoinPath(table_path_, "manifest")), 0u);
}

TEST_F(FileStoreCommitImplTest, TestCommitToBranch) {
    CommitContextBuilder missing_builder(table_path_, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> missing_context,
                         missing_builder.AddOption(Options::FILE_SYSTEM, "local")
                             .AddOption(Options::BRANCH, "dev")
                             .Finish());
    ASSERT_NOK_WITH_MSG(FileStoreCommit::Create(std::move(missing_context)),
                        "not found latest schema in branch dev");

    SchemaManager branch_schema_manager(file_system_, table_path_, "dev");
    ASSERT_OK(branch_schema_manager.CreateTable(arrow::schema(fields_), /*partition_keys=*/{"f1"},
                                                /*primary_keys=*/{}, /*options=*/{}));

    CommitContextBuilder builder(table_path_, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> context,
                         builder.AddOption(Options::FILE_SYSTEM, "local")
                             .AddOption(Options::BRANCH, "dev")
                             .Finish());
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreCommit> commit,
                         FileStoreCommit::Create(std::move(context)));
    ASSERT_OK(commit->Commit(CommitMessagesOfRound(1), /*commit_identifier=*/1));

    std::string branch_snapshots = PathUtil::JoinPath(table_path_, "branch/branch-dev/snapshot");
    ASSERT_OK_AND_ASSIGN(bool branch_snapshot_exists,
                         file_system_->Exists(PathUtil::JoinPath(branch_snapshots, "snapshot-1")));
    ASSERT_TRUE(branch_snapshot_exists);
    ASSERT_OK_AND_ASSIGN(bool hint_exist,
                         file_system_->Exists(PathUtil::JoinPath(branch_snapshots, "LATEST")));
    ASSERT_TRUE(hint_exist);
    ASSERT_OK_AND_ASSIGN(bool main_snapshot_exists, file_system_->Exists(PathUtil::JoinPath(
                                                        table_path_, "snapshot/snapshot-1")));
    ASSERT_FALSE(main_snapshot_exists);
    ASSERT_GT(CountFiles(PathUtil::JoinPath(table_path_, "manifest")), 0u);

    SnapshotManager branch_snapshot_manager(file_system_, table_path_, "dev");
    ASSERT_OK_AND_ASSIGN(std::optional<Snapshot> latest, branch_snapshot_manager.LatestSnapshot());
    ASSERT_TRUE(latest);
    ASSERT_EQ(latest.value().Id(), 1);
}

TEST_F(FileStoreCommitImplTest, TestRequestOnlyCommitToBranch) {
    SchemaManager branch_schema_manager(file_system_, table_path_, "dev");
    ASSERT_OK(branch_schema_manager.CreateTable(arrow::schema(fields_), /*partition_keys=*/{"f1"},
                                                /*primary_keys=*/{}, /*options=*/{}));

    CommitContextBuilder builder(table_path_, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> context,
                         builder.AddOption(Options::FILE_SYSTEM, "local")
                             .AddOption(Options::BRANCH, "dev")
                             .UseRESTCatalogCommit(true)
                             .WithTableId("table-uuid")
                             .Finish());
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreCommit> commit,
                         FileStoreCommit::Create(std::move(context)));
    ASSERT_OK(commit->Commit(CommitMessagesOfRound(1), /*commit_identifier=*/1));

    ASSERT_OK_AND_ASSIGN(std::string request_str, commit->GetLastCommitTableRequest());
    ASSERT_OK_AND_ASSIGN(CommitTableRequest request,
                         CommitTableRequest::FromJsonString(request_str));
    ASSERT_EQ(request.GetTableId(), std::optional<std::string>("table-uuid"));
    ASSERT_EQ(request.GetSnapshot().Id(), 1);
    ASSERT_EQ(request.GetSnapshot().SchemaId(), 0);

    ASSERT_OK_AND_ASSIGN(bool branch_snapshot_exists,
                         file_system_->Exists(PathUtil::JoinPath(
                             table_path_, "branch/branch-dev/snapshot/snapshot-1")));
    ASSERT_FALSE(branch_snapshot_exists);
    ASSERT_OK_AND_ASSIGN(bool main_snapshot_exists, file_system_->Exists(PathUtil::JoinPath(
                                                        table_path_, "snapshot/snapshot-1")));
    ASSERT_FALSE(main_snapshot_exists);
    ASSERT_GT(CountFiles(PathUtil::JoinPath(table_path_, "manifest")), 0u);
}

namespace {

struct CommitLockLog {
    struct Event {
        std::string name;
        size_t loads;
        size_t commits;
    };

    void Record(const std::string& name) {
        events.push_back(Event{name, catalog->LoadSnapshotCalls(), catalog->CommitCalls().size()});
    }

    std::vector<std::string> Names() const {
        std::vector<std::string> names;
        for (const Event& event : events) {
            names.push_back(event.name);
        }
        return names;
    }

    const MockVersionManagedCatalog* catalog = nullptr;
    std::vector<Event> events;
    std::vector<Identifier> identifiers;
    std::vector<std::optional<std::string>> table_uuids;
    std::vector<std::string> commit_users;
    int32_t failed_acquires = 0;
    Status acquire_failure = Status::IOError("lock service unavailable");
    int32_t failed_checks = 0;
    Status check_failure = Status::Invalid("the commit lease has expired");
};

class FakeCommitLock : public CommitLock {
 public:
    explicit FakeCommitLock(std::shared_ptr<CommitLockLog> log) : log_(std::move(log)) {}

    Result<std::unique_ptr<CommitLockScope>> Acquire() override {
        log_->Record("acquire");
        if (log_->failed_acquires > 0) {
            --log_->failed_acquires;
            return log_->acquire_failure;
        }
        return std::unique_ptr<CommitLockScope>(std::make_unique<Scope>(log_));
    }

 private:
    class Scope : public CommitLockScope {
     public:
        explicit Scope(std::shared_ptr<CommitLockLog> log) : log_(std::move(log)) {}

        ~Scope() override {
            log_->Record("release");
        }

        Status EnsureValid() override {
            log_->Record("check");
            if (log_->failed_checks > 0) {
                --log_->failed_checks;
                return log_->check_failure;
            }
            return Status::OK();
        }

     private:
        std::shared_ptr<CommitLockLog> log_;
    };

    std::shared_ptr<CommitLockLog> log_;
};

std::shared_ptr<CommitLockLog> InstallCommitLock(MockVersionManagedCatalog* catalog) {
    auto log = std::make_shared<CommitLockLog>();
    log->catalog = catalog;
    catalog->SetCommitLockFactory(
        [log](const Identifier& identifier, const std::optional<std::string>& table_uuid,
              const std::string& commit_user) -> Result<std::unique_ptr<CommitLock>> {
            log->identifiers.push_back(identifier);
            log->table_uuids.push_back(table_uuid);
            log->commit_users.push_back(commit_user);
            return std::unique_ptr<CommitLock>(std::make_unique<FakeCommitLock>(log));
        });
    return log;
}

}  // namespace

TEST_F(FileStoreCommitImplTest, TestCatalogCommitToBranchTakesTheBranchSnapshot) {
    SchemaManager branch_schema_manager(file_system_, table_path_, "dev");
    ASSERT_OK(branch_schema_manager.CreateTable(arrow::schema(fields_), /*partition_keys=*/{"f1"},
                                                /*primary_keys=*/{}, /*options=*/{}));

    CommitContextBuilder base_builder(table_path_, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> base_context,
                         base_builder.AddOption(Options::FILE_SYSTEM, "local")
                             .AddOption(Options::BRANCH, "dev")
                             .Finish());
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreCommit> base_commit,
                         FileStoreCommit::Create(std::move(base_context)));
    ASSERT_OK(base_commit->Commit(CommitMessagesOfRound(1), /*commit_identifier=*/1));
    SnapshotManager branch_snapshot_manager(file_system_, table_path_, "dev");
    ASSERT_OK_AND_ASSIGN(std::optional<Snapshot> base_snapshot,
                         branch_snapshot_manager.LatestSnapshot());
    ASSERT_TRUE(base_snapshot);
    ASSERT_EQ(base_snapshot.value().Id(), 1);
    ASSERT_TRUE(base_snapshot.value().Uuid().has_value());

    auto catalog = CreateCatalog();
    catalog->SetHeldSnapshot(base_snapshot.value());
    std::shared_ptr<CommitLockLog> log = InstallCommitLock(catalog.get());
    CatalogCommitSpec spec;
    spec.catalog = catalog;
    spec.identifier.emplace("db", "tbl$branch_dev");
    spec.table_id = "table-uuid-1";
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreCommit> commit, CreateCatalogCommit(spec));
    ASSERT_OK(commit->Commit(CommitMessagesOfRound(2), /*commit_identifier=*/2));
    ASSERT_EQ(std::vector<Identifier>{Identifier("db", "tbl$branch_dev")}, log->identifiers);
    ASSERT_EQ((std::vector<std::string>{"acquire", "check", "release"}), log->Names());

    ASSERT_GT(catalog->LoadSnapshotCalls(), 0u);
    for (const Identifier& asked : catalog->LoadSnapshotIdentifiers()) {
        ASSERT_EQ(asked, Identifier("db", "tbl$branch_dev"));
    }
    ASSERT_EQ(catalog->CommitCalls().size(), 1u);
    const MockVersionManagedCatalog::CommitCall& call = catalog->CommitCalls().front();
    ASSERT_EQ(call.identifier, Identifier("db", "tbl$branch_dev"));
    ASSERT_EQ(call.base_snapshot_uuid, base_snapshot.value().Uuid());
    ASSERT_EQ(call.snapshot.Id(), 2);

    ASSERT_OK_AND_ASSIGN(bool base_published,
                         file_system_->Exists(PathUtil::JoinPath(
                             table_path_, "branch/branch-dev/snapshot/snapshot-1")));
    ASSERT_TRUE(base_published);
    ASSERT_OK_AND_ASSIGN(bool branch_snapshot_exists,
                         file_system_->Exists(PathUtil::JoinPath(
                             table_path_, "branch/branch-dev/snapshot/snapshot-2")));
    ASSERT_FALSE(branch_snapshot_exists);
}

TEST_F(FileStoreCommitImplTest, TestBranchCommitReadsTheSchemaFromTheBranch) {
    SchemaManager branch_schema_manager(file_system_, table_path_, "dev");
    ASSERT_OK(branch_schema_manager.CreateTable(arrow::schema(fields_), /*partition_keys=*/{"f1"},
                                                /*primary_keys=*/{}, /*options=*/{}));

    std::shared_ptr<MockVersionManagedCatalog> catalog = CreateCatalogServingSchemaId(7);
    CatalogCommitSpec spec;
    spec.catalog = catalog;
    spec.identifier.emplace("db", "tbl$branch_dev");
    spec.table_id = "table-uuid-1";
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreCommit> commit, CreateCatalogCommit(spec));
    ASSERT_OK(commit->Commit(CommitMessagesOfRound(1), /*commit_identifier=*/1));

    ASSERT_EQ(catalog->CommitCalls().size(), 1u);
    ASSERT_EQ(catalog->CommitCalls().front().identifier, Identifier("db", "tbl$branch_dev"));
    ASSERT_EQ(catalog->CommitCalls().front().snapshot.SchemaId(), 0);
    ASSERT_EQ(catalog->LoadTableSchemaCalls(), 0u);

    catalog->SetTableSchema(nullptr);
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreCommit> next_commit, CreateCatalogCommit(spec));
    ASSERT_OK(next_commit->Commit(CommitMessagesOfRound(2), /*commit_identifier=*/2));

    ASSERT_EQ(catalog->CommitCalls().size(), 2u);
    ASSERT_EQ(catalog->CommitCalls().back().snapshot.SchemaId(), 0);
    ASSERT_EQ(catalog->LoadTableSchemaCalls(), 0u);
}

TEST_F(FileStoreCommitImplTest, TestBranchCommitNamesTheBranchWhenItFails) {
    SchemaManager branch_schema_manager(file_system_, table_path_, "dev");
    ASSERT_OK(branch_schema_manager.CreateTable(arrow::schema(fields_), /*partition_keys=*/{"f1"},
                                                /*primary_keys=*/{}, /*options=*/{}));

    auto catalog = CreateCatalog(Status::IOError("catalog unreachable"));
    CatalogCommitSpec spec;
    spec.catalog = catalog;
    spec.identifier.emplace("db", "tbl$branch_dev");
    spec.table_id = "table-uuid";
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreCommit> commit, CreateCatalogCommit(spec));

    Status failed = commit->Commit(CommitMessagesOfRound(1));
    ASSERT_NOK_WITH_MSG(failed, "catalog unreachable");
    ASSERT_NOK_WITH_MSG(failed, "(branch dev, through catalog");
}

TEST_F(FileStoreCommitImplTest, TestCatalogCommitCanonicalizesTheMainBranchIdentifier) {
    auto catalog = CreateCatalog();
    CatalogCommitSpec spec;
    spec.catalog = catalog;
    spec.identifier.emplace("db", "tbl$branch_main");
    spec.table_id = "table-uuid-1";
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreCommit> commit, CreateCatalogCommit(spec));
    ASSERT_OK(commit->Commit(CommitMessagesOfRound(1), /*commit_identifier=*/1));

    ASSERT_GT(catalog->LoadTableSchemaCalls(), 0u);
    for (const Identifier& asked : catalog->LoadTableSchemaIdentifiers()) {
        ASSERT_EQ(asked, Identifier("db", "tbl"));
    }
    ASSERT_GT(catalog->LoadSnapshotCalls(), 0u);
    for (const Identifier& asked : catalog->LoadSnapshotIdentifiers()) {
        ASSERT_EQ(asked, Identifier("db", "tbl"));
    }
    ASSERT_EQ(catalog->CommitCalls().size(), 1u);
    ASSERT_EQ(catalog->CommitCalls().front().identifier, Identifier("db", "tbl"));
}

TEST_F(FileStoreCommitImplTest, TestCommitIsRefusedForATableRecreatedUnderTheSameName) {
    auto catalog = CreateCatalog(true, "table-uuid-of-the-new-table");
    catalog->CheckTableUuid();
    CatalogCommitSpec spec;
    spec.catalog = catalog;
    spec.table_id = "table-uuid-of-the-dropped-table";
    spec.options = {{Options::COMMIT_MAX_RETRIES, "2"}, {Options::COMMIT_MIN_RETRY_WAIT, "1ms"}};
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreCommit> commit, CreateCatalogCommit(spec));

    std::vector<std::shared_ptr<CommitMessage>> msgs = CommitMessagesOfRound(1);
    ASSERT_NOK_WITH_MSG(commit->Commit(msgs), "no table with id table-uuid-of-the-dropped-table");
    ASSERT_EQ(catalog->CommitCalls().size(), 1u);
    ASSERT_EQ(catalog->CommitCalls().front().table_uuid,
              std::optional<std::string>("table-uuid-of-the-dropped-table"));

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreCommit> unchecked_commit,
                         CreateCatalogCommit(catalog));
    ASSERT_OK(unchecked_commit->Commit(msgs, 2));
    ASSERT_EQ(catalog->CommitCalls().size(), 2u);
    ASSERT_EQ(catalog->CommitCalls().back().table_uuid, std::nullopt);
    ASSERT_EQ(catalog->GetTableCalls(), 0u);
    ASSERT_OK_AND_ASSIGN(std::string request_str, unchecked_commit->GetLastCommitTableRequest());
    ASSERT_OK_AND_ASSIGN(CommitTableRequest request,
                         CommitTableRequest::FromJsonString(request_str));
    ASSERT_EQ(request.GetTableId(), std::nullopt);
}

TEST_F(FileStoreCommitImplTest, TestCatalogServesTheSchemaOfTheTableItNames) {
    auto dir = UniqueTestDirectory::Create();
    ASSERT_TRUE(dir);
    std::shared_ptr<MockVersionManagedCatalog> catalog = CreateCatalogServingSchemaId(7);
    CatalogCommitSpec spec;
    spec.catalog = catalog;
    spec.root_path = dir->Str();
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreCommit> commit, CreateCatalogCommit(spec));
    ASSERT_GT(catalog->LoadTableSchemaCalls(), 0u);

    std::vector<std::shared_ptr<CommitMessage>> msgs = CommitMessagesOfRound(1);
    ASSERT_OK(commit->Commit(msgs));
    ASSERT_EQ(catalog->CommitCalls().size(), 1u);
    ASSERT_EQ(catalog->CommitCalls().front().snapshot.Id(), 1);
    ASSERT_EQ(catalog->CommitCalls().front().snapshot.SchemaId(), 7);
}

TEST_F(FileStoreCommitImplTest, TestCatalogWhichDoesNotKnowTheTableFailsCreate) {
    auto dir = UniqueTestDirectory::Create();
    ASSERT_TRUE(dir);
    auto empty_catalog = std::make_shared<MockVersionManagedCatalog>();
    CatalogCommitSpec spec;
    spec.catalog = empty_catalog;
    spec.root_path = dir->Str();
    ASSERT_NOK_WITH_MSG(CreateCatalogCommit(spec), "not exist");
}

TEST_F(FileStoreCommitImplTest, TestCatalogSchemaWinsOverTheOneUnderTheTablePath) {
    std::shared_ptr<MockVersionManagedCatalog> catalog = CreateCatalogServingSchemaId(7);
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreCommit> commit, CreateCatalogCommit(catalog));

    std::vector<std::shared_ptr<CommitMessage>> msgs = CommitMessagesOfRound(1);
    ASSERT_OK(commit->Commit(msgs));
    ASSERT_EQ(catalog->CommitCalls().size(), 1u);
    ASSERT_EQ(catalog->CommitCalls().front().snapshot.SchemaId(), 7);

    CommitContextBuilder path_builder(table_path_, "commit_user_2");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> path_context,
                         path_builder.AddOption(Options::FILE_SYSTEM, "local").Finish());
    ASSERT_OK_AND_ASSIGN(auto path_commit, FileStoreCommit::Create(std::move(path_context)));
    std::vector<std::shared_ptr<CommitMessage>> other_msgs = CommitMessagesOfRound(2);
    ASSERT_OK(path_commit->Commit(other_msgs, 2));
    ASSERT_OK_AND_ASSIGN(
        Snapshot written,
        Snapshot::FromPath(file_system_, PathUtil::JoinPath(table_path_, "snapshot/snapshot-1")));
    ASSERT_EQ(written.SchemaId(), 0);
}

TEST_F(FileStoreCommitImplTest, TestCatalogSchemaIsRereadOnEveryCommit) {
    std::shared_ptr<MockVersionManagedCatalog> catalog = CreateCatalogServingSchemaId(7);
    catalog->CheckBaseSnapshotUuid();
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreCommit> commit, CreateCatalogCommit(catalog));
    for (int32_t round : {1, 2}) {
        SCOPED_TRACE(round);
        catalog->SetTableSchema(TableSchemaWithId(7 + round));
        ASSERT_OK(commit->Commit(CommitMessagesOfRound(round), round));
        ASSERT_EQ(catalog->AcceptedSnapshots().size(), static_cast<size_t>(round));
        ASSERT_EQ(catalog->AcceptedSnapshots().back().Id(), round);
        ASSERT_EQ(catalog->AcceptedSnapshots().back().SchemaId(), 7 + round);
    }
}

TEST_F(FileStoreCommitImplTest, TestStatisticsAreInheritedOnlyForTheSameSchema) {
    for (int64_t next_schema_id : {7, 8}) {
        SCOPED_TRACE(next_schema_id);
        auto catalog = CreateCatalogServingSchemaId(7);
        catalog->CheckBaseSnapshotUuid();
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreCommit> commit, CreateCatalogCommit(catalog));
        ASSERT_OK(commit->Commit(CommitMessagesOfRound(1), 1));
        ASSERT_EQ(catalog->AcceptedSnapshots().size(), 1u);
        const Snapshot& first = catalog->AcceptedSnapshots().front();
        Snapshot with_statistics(
            first.Version(), first.Id(), first.SchemaId(), first.BaseManifestList(),
            first.BaseManifestListSize(), first.DeltaManifestList(), first.DeltaManifestListSize(),
            first.ChangelogManifestList(), first.ChangelogManifestListSize(), first.IndexManifest(),
            first.CommitUser(), first.CommitIdentifier(), first.GetCommitKind(), first.TimeMillis(),
            first.TotalRecordCount(), first.DeltaRecordCount(), first.ChangelogRecordCount(),
            first.Watermark(), std::string("statistics-1"), first.Properties(), first.NextRowId(),
            first.Uuid());
        catalog->SetHeldSnapshot(with_statistics);
        catalog->SetTableSchema(TableSchemaWithId(next_schema_id));

        ASSERT_OK(commit->Commit(CommitMessagesOfRound(2), 2));
        ASSERT_EQ(catalog->CommitCalls().size(), 2u);
        const Snapshot& second = catalog->AcceptedSnapshots().back();
        ASSERT_EQ(second.Id(), 2);
        ASSERT_EQ(second.SchemaId(), next_schema_id);
        if (next_schema_id == with_statistics.SchemaId()) {
            ASSERT_EQ(second.Statistics(), std::optional<std::string>("statistics-1"));
        } else {
            ASSERT_FALSE(second.Statistics().has_value());
        }
    }
}

TEST_F(FileStoreCommitImplTest, TestCatalogSchemaWhichIsNotADataTableSchemaIsRefused) {
    std::shared_ptr<MockVersionManagedCatalog> catalog = CreateCatalogServingSchemaId(7);
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreCommit> commit, CreateCatalogCommit(catalog));

    catalog->SetTableSchema(std::make_shared<SystemTableSchema>(arrow::schema(fields_)));
    ASSERT_NOK_WITH_MSG(commit->Commit(CommitMessagesOfRound(1)),
                        "did not hand back a data table schema");
    ASSERT_TRUE(catalog->CommitCalls().empty());
}

TEST_F(FileStoreCommitImplTest, TestTableIdWithNothingToSendItInIsRefused) {
    CommitContextBuilder context_builder(table_path_, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> commit_context,
                         context_builder.AddOption(Options::FILE_SYSTEM, "local")
                             .WithTableId("table-uuid")
                             .Finish());
    ASSERT_NOK_WITH_MSG(FileStoreCommit::Create(std::move(commit_context)),
                        "publishes the snapshot by writing it to the table directory");

    auto catalog = CreateCatalog();
    catalog->SetSupportsVersionManagement(false);
    CatalogCommitSpec spec;
    spec.catalog = catalog;
    spec.table_id = "table-uuid";
    ASSERT_OK(CreateCatalogCommit(spec));
}

TEST_F(FileStoreCommitImplTest, TestCatalogWithoutVersionManagementWritesTheSnapshot) {
    auto catalog = CreateCatalog();
    catalog->SetSupportsVersionManagement(false);
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreCommit> commit, CreateCatalogCommit(catalog));

    std::vector<std::shared_ptr<CommitMessage>> msgs = CommitMessagesOfRound(1);
    ASSERT_OK(commit->Commit(msgs));

    ASSERT_TRUE(catalog->CommitCalls().empty());
    ASSERT_EQ(catalog->LoadSnapshotCalls(), 0u);
    ASSERT_OK_AND_ASSIGN(
        bool exist, file_system_->Exists(PathUtil::JoinPath(table_path_, "snapshot/snapshot-1")));
    ASSERT_TRUE(exist);
}

TEST_F(FileStoreCommitImplTest, TestCatalogCommitRetriesWhenRefused) {
    for (int32_t max_retries : {0, 2}) {
        SCOPED_TRACE(max_retries);
        auto catalog = CreateCatalog(false);
        CatalogCommitSpec spec;
        spec.catalog = catalog;
        spec.table_id = "table-uuid-2";
        spec.options = {{Options::COMMIT_MAX_RETRIES, fmt::format("{}", max_retries)},
                        {Options::COMMIT_MIN_RETRY_WAIT, "1ms"}};
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreCommit> commit, CreateCatalogCommit(spec));

        Status failed = commit->Commit(CommitMessagesOfRound(1));
        ASSERT_NOK_WITH_MSG(failed, "commit conflicts");
        ASSERT_NOK_WITH_MSG(failed, table_path_);
        ASSERT_NOK_WITH_MSG(failed, "through catalog");
        ASSERT_NOK_WITH_MSG(failed, "object='tbl'");
        ASSERT_NOK_WITH_MSG(failed, fmt::format("{} retries", max_retries));

        ASSERT_EQ(catalog->CommitCalls().size(), static_cast<size_t>(max_retries + 1));
        std::set<std::string> attempted_uuids;
        for (const auto& call : catalog->CommitCalls()) {
            ASSERT_EQ(call.table_uuid, std::optional<std::string>("table-uuid-2"));
            ASSERT_EQ(call.base_snapshot_uuid, std::nullopt);
            ASSERT_EQ(call.snapshot.Id(), 1);
            ASSERT_TRUE(call.snapshot.Uuid().has_value());
            ASSERT_TRUE(attempted_uuids.insert(call.snapshot.Uuid().value()).second);
        }
        std::vector<BasicFileStatus> manifests;
        ASSERT_OK(file_system_->ListDir(PathUtil::JoinPath(table_path_, "manifest"), &manifests));
        ASSERT_TRUE(manifests.empty());
        ASSERT_OK_AND_ASSIGN(bool published, file_system_->Exists(PathUtil::JoinPath(
                                                 table_path_, "snapshot/snapshot-1")));
        ASSERT_FALSE(published);
    }
}

TEST_F(FileStoreCommitImplTest, TestCatalogCommitHoldsALockScopePerAttempt) {
    auto catalog = CreateCatalog(false);
    std::shared_ptr<CommitLockLog> log = InstallCommitLock(catalog.get());
    CatalogCommitSpec spec;
    spec.catalog = catalog;
    spec.table_id = "table-uuid-2";
    spec.options = {{Options::COMMIT_MAX_RETRIES, "1"}, {Options::COMMIT_MIN_RETRY_WAIT, "1ms"}};
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreCommit> commit, CreateCatalogCommit(spec));
    ASSERT_EQ(1u, log->identifiers.size());
    ASSERT_EQ(Identifier("db", "tbl"), log->identifiers[0]);
    ASSERT_EQ(std::optional<std::string>("table-uuid-2"), log->table_uuids[0]);
    ASSERT_EQ("commit_user_1", log->commit_users[0]);
    ASSERT_TRUE(log->events.empty());

    ASSERT_NOK_WITH_MSG(commit->Commit(CommitMessagesOfRound(1)), "commit conflicts");
    ASSERT_EQ(
        (std::vector<std::string>{"acquire", "check", "release", "acquire", "check", "release"}),
        log->Names());
    for (size_t attempt = 0; attempt < 2; ++attempt) {
        SCOPED_TRACE(attempt);
        const CommitLockLog::Event& acquire = log->events[attempt * 3];
        const CommitLockLog::Event& check = log->events[attempt * 3 + 1];
        const CommitLockLog::Event& release = log->events[attempt * 3 + 2];
        ASSERT_GT(check.loads, acquire.loads);
        ASSERT_EQ(attempt, acquire.commits);
        ASSERT_EQ(attempt, check.commits);
        ASSERT_EQ(attempt + 1, release.commits);
    }
}

TEST_F(FileStoreCommitImplTest, TestCatalogCommitRetriesOnceTheLockScopeIsLost) {
    auto failing_catalog = CreateCatalog();
    std::shared_ptr<CommitLockLog> failing_log = InstallCommitLock(failing_catalog.get());
    failing_log->failed_checks = 100;
    CatalogCommitSpec spec;
    spec.catalog = failing_catalog;
    spec.options = {{Options::COMMIT_MAX_RETRIES, "1"}, {Options::COMMIT_MIN_RETRY_WAIT, "1ms"}};
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreCommit> commit, CreateCatalogCommit(spec));
    std::vector<std::shared_ptr<CommitMessage>> msgs = CommitMessagesOfRound(1);
    auto* first = dynamic_cast<CommitMessageImpl*>(msgs[0].get());
    ASSERT_NE(nullptr, first);
    msgs.push_back(std::make_shared<CommitMessageImpl>(
        first->Partition(), first->Bucket(), first->TotalBuckets(),
        DataIncrement({}, {}, {CreateAppendDataFileMeta("changelog-file-1", 10)}),
        CompactIncrement({}, {}, {})));
    Status lost = commit->Commit(msgs);
    ASSERT_TRUE(lost.IsInvalid()) << lost.ToString();
    ASSERT_NOK_WITH_MSG(lost, "1 retries");
    ASSERT_NOK_WITH_MSG(lost, "the commit lock was lost before publishing");
    ASSERT_NOK_WITH_MSG(lost, "the commit lease has expired");
    ASSERT_EQ(std::string::npos, lost.ToString().find("commit conflicts")) << lost.ToString();
    ASSERT_EQ(
        (std::vector<std::string>{"acquire", "check", "release", "acquire", "check", "release"}),
        failing_log->Names());
    ASSERT_TRUE(failing_catalog->CommitCalls().empty());
    std::vector<BasicFileStatus> manifests;
    ASSERT_OK(file_system_->ListDir(PathUtil::JoinPath(table_path_, "manifest"), &manifests));
    ASSERT_TRUE(manifests.empty());

    auto catalog = CreateCatalog();
    std::shared_ptr<CommitLockLog> log = InstallCommitLock(catalog.get());
    log->failed_checks = 1;
    spec.catalog = catalog;
    spec.options = {{Options::COMMIT_MIN_RETRY_WAIT, "1ms"}};
    ASSERT_OK_AND_ASSIGN(commit, CreateCatalogCommit(spec));
    ASSERT_OK(commit->Commit(CommitMessagesOfRound(1)));
    ASSERT_EQ(
        (std::vector<std::string>{"acquire", "check", "release", "acquire", "check", "release"}),
        log->Names());
    ASSERT_EQ(1u, catalog->CommitCalls().size());
}

TEST_F(FileStoreCommitImplTest, TestCatalogCommitRetriesAFailedLockAcquisition) {
    auto catalog = CreateCatalog();
    std::shared_ptr<CommitLockLog> log = InstallCommitLock(catalog.get());
    log->failed_acquires = 1;
    CatalogCommitSpec spec;
    spec.catalog = catalog;
    spec.options = {{Options::COMMIT_MIN_RETRY_WAIT, "1ms"}};
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreCommit> commit, CreateCatalogCommit(spec));
    ASSERT_OK(commit->Commit(CommitMessagesOfRound(1)));
    ASSERT_EQ((std::vector<std::string>{"acquire", "acquire", "check", "release"}), log->Names());
    ASSERT_EQ(log->events[0].loads, log->events[1].loads);
    ASSERT_EQ(1u, catalog->CommitCalls().size());

    auto failing_catalog = CreateCatalog();
    std::shared_ptr<CommitLockLog> failing_log = InstallCommitLock(failing_catalog.get());
    failing_log->failed_acquires = 100;
    spec.catalog = failing_catalog;
    spec.options = {{Options::COMMIT_MAX_RETRIES, "2"}, {Options::COMMIT_MIN_RETRY_WAIT, "1ms"}};
    ASSERT_OK_AND_ASSIGN(commit, CreateCatalogCommit(spec));
    Status failed = commit->Commit(CommitMessagesOfRound(1));
    ASSERT_TRUE(failed.IsIOError()) << failed.ToString();
    ASSERT_NOK_WITH_MSG(failed, "could not acquire commit lock");
    ASSERT_NOK_WITH_MSG(failed, "lock service unavailable");
    ASSERT_NOK_WITH_MSG(failed, "2 retries");
    ASSERT_EQ(std::vector<std::string>(3, "acquire"), failing_log->Names());
    ASSERT_TRUE(failing_catalog->CommitCalls().empty());
}

TEST_F(FileStoreCommitImplTest, TestCommitWithoutAUsableLockIsNotCreated) {
    auto catalog = CreateCatalog();
    catalog->SetCommitLockFactory([](const Identifier&, const std::optional<std::string>&,
                                     const std::string&) -> Result<std::unique_ptr<CommitLock>> {
        return Status::Invalid("no commit lease for this table");
    });
    ASSERT_NOK_WITH_MSG(CreateCatalogCommit(catalog), "no commit lease for this table");
    ASSERT_TRUE(catalog->CommitCalls().empty());

    CommitContextBuilder builder(table_path_, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> context,
                         builder.AddOption(Options::FILE_SYSTEM, "local")
                             .AddOption(Options::REST_COMMIT_ACQUIRE_LOCK, "true")
                             .UseRESTCatalogCommit(true)
                             .WithTableId("table-uuid")
                             .Finish());
    ASSERT_NOK_WITH_MSG(FileStoreCommit::Create(std::move(context)), "cannot hold a commit lease");
}

TEST_F(FileStoreCommitImplTest, TestUnknownCatalogOutcomeKeepsTheManifests) {
    auto catalog = CreateCatalog(Status::IOError("catalog unreachable"));
    CatalogCommitSpec spec;
    spec.catalog = catalog;
    spec.table_id = "table-uuid";
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreCommit> commit, CreateCatalogCommit(spec));

    std::vector<std::shared_ptr<CommitMessage>> msgs = CommitMessagesOfRound(1);
    Status failed = commit->Commit(msgs);
    ASSERT_NOK_WITH_MSG(failed, "catalog unreachable");
    ASSERT_NOK_WITH_MSG(failed, table_path_);
    ASSERT_NOK_WITH_MSG(failed, "through catalog");
    ASSERT_NOK_WITH_MSG(failed, "object='tbl'");
    ASSERT_NOK_WITH_MSG(failed, "snapshot uuid none");

    ASSERT_EQ(catalog->CommitCalls().size(), 1u);

    ASSERT_OK_AND_ASSIGN(std::string request_str, commit->GetLastCommitTableRequest());
    ASSERT_OK_AND_ASSIGN(CommitTableRequest request,
                         CommitTableRequest::FromJsonString(request_str));
    const Snapshot& attempted = request.GetSnapshot();
    for (const std::string& manifest_list :
         {attempted.BaseManifestList(), attempted.DeltaManifestList()}) {
        ASSERT_OK_AND_ASSIGN(bool exist, file_system_->Exists(PathUtil::JoinPath(
                                             table_path_, "manifest/" + manifest_list)));
        ASSERT_TRUE(exist) << manifest_list;
    }
    auto commit_impl = dynamic_cast<FileStoreCommitImpl*>(commit.get());
    ASSERT_TRUE(commit_impl);
    ASSERT_OK_AND_ASSIGN(std::vector<ManifestEntry> entries,
                         commit_impl->ReadAddManifestEntries(attempted));
    ASSERT_GT(entries.size(), 0u);
}

TEST_F(FileStoreCommitImplTest, TestCatalogCommitRebasesOnTheWinnerOfEachRace) {
    std::vector<std::shared_ptr<CommitMessage>> msgs = CommitMessagesOfRound(1);

    auto catalog = CreateCatalog(false);
    int32_t competitor_round = 0;
    catalog->SetOnCommit([&]() {
        ++competitor_round;
        CommitAsCompetitor(competitor_round + 1, competitor_round);
    });

    CatalogCommitSpec spec;
    spec.catalog = catalog;
    spec.table_id = "table-uuid-3";
    spec.options = {{Options::COMMIT_MAX_RETRIES, "1"}, {Options::COMMIT_MIN_RETRY_WAIT, "1ms"}};
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreCommit> commit, CreateCatalogCommit(spec));
    ASSERT_NOK_WITH_MSG(commit->Commit(msgs), "commit conflicts");

    ASSERT_EQ(catalog->CommitCalls().size(), 2u);
    const std::vector<MockVersionManagedCatalog::CommitCall>& calls = catalog->CommitCalls();
    ASSERT_EQ(calls[0].base_snapshot_uuid, std::nullopt);
    ASSERT_EQ(calls[0].snapshot.Id(), 1);
    for (size_t i = 1; i < calls.size(); ++i) {
        ASSERT_EQ(calls[i].snapshot.Id(), calls[i - 1].snapshot.Id() + 1);
        ASSERT_OK_AND_ASSIGN(
            Snapshot base,
            Snapshot::FromPath(
                file_system_,
                PathUtil::JoinPath(table_path_, "snapshot/snapshot-" +
                                                    std::to_string(calls[i].snapshot.Id() - 1))));
        ASSERT_EQ(calls[i].base_snapshot_uuid, base.Uuid());
        ASSERT_NE(calls[i].snapshot.BaseManifestList(), calls[i - 1].snapshot.BaseManifestList());
    }
}

TEST_F(FileStoreCommitImplTest, TestCatalogCommitSucceedsAfterLosingOneRace) {
    std::vector<std::shared_ptr<CommitMessage>> msgs = CommitMessagesOfRound(1);
    std::set<std::string> own_files = NewFileNames(msgs);

    auto catalog = CreateCatalog(false);
    const std::set<std::string> competitor_files = NewFileNames(CommitMessagesOfRound(2));
    bool competitor_ran = false;
    catalog->SetOnCommit([&]() {
        if (competitor_ran) {
            return;
        }
        competitor_ran = true;
        CommitAsCompetitor(2, 1);
        catalog->SetTableSchema(TableSchemaWithId(7));
        catalog->SetAnswer(true);
    });

    CatalogCommitSpec spec;
    spec.catalog = catalog;
    spec.options = {{Options::COMMIT_MAX_RETRIES, "3"}, {Options::COMMIT_MIN_RETRY_WAIT, "1ms"}};
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreCommit> commit, CreateCatalogCommit(spec));
    ASSERT_OK(commit->Commit(msgs));

    ASSERT_EQ(catalog->CommitCalls().size(), 2u);
    ASSERT_EQ(catalog->CommitCalls()[0].snapshot.Id(), 1);
    ASSERT_EQ(catalog->CommitCalls()[0].base_snapshot_uuid, std::nullopt);
    ASSERT_EQ(catalog->CommitCalls()[0].snapshot.SchemaId(), 0);
    ASSERT_OK_AND_ASSIGN(
        Snapshot competitor_snapshot,
        Snapshot::FromPath(file_system_, PathUtil::JoinPath(table_path_, "snapshot/snapshot-1")));
    ASSERT_EQ(catalog->CommitCalls()[1].snapshot.Id(), 2);
    ASSERT_EQ(catalog->CommitCalls()[1].base_snapshot_uuid, competitor_snapshot.Uuid());
    ASSERT_EQ(catalog->CommitCalls()[1].snapshot.SchemaId(), 7);
    ASSERT_NE(catalog->CommitCalls()[1].snapshot.Uuid(), catalog->CommitCalls()[0].snapshot.Uuid());

    for (const std::string& manifest_list :
         {catalog->CommitCalls()[0].snapshot.BaseManifestList(),
          catalog->CommitCalls()[0].snapshot.DeltaManifestList()}) {
        ASSERT_OK_AND_ASSIGN(bool exist, file_system_->Exists(PathUtil::JoinPath(
                                             table_path_, "manifest/" + manifest_list)));
        ASSERT_FALSE(exist) << manifest_list;
    }

    auto commit_impl = dynamic_cast<FileStoreCommitImpl*>(commit.get());
    ASSERT_TRUE(commit_impl);
    ASSERT_OK_AND_ASSIGN(std::vector<ManifestEntry> candidate_entries,
                         commit_impl->ReadAddManifestEntries(catalog->CommitCalls()[1].snapshot));
    std::set<std::string> candidate_files = CollectFileNames(candidate_entries);
    ASSERT_FALSE(own_files.empty());
    ASSERT_FALSE(competitor_files.empty());
    std::set<std::string> expected_files = own_files;
    expected_files.insert(competitor_files.begin(), competitor_files.end());
    ASSERT_EQ(candidate_files, expected_files);
    ASSERT_EQ(candidate_entries.size(), expected_files.size());

    ASSERT_OK_AND_ASSIGN(
        bool exist, file_system_->Exists(PathUtil::JoinPath(table_path_, "snapshot/snapshot-2")));
    ASSERT_FALSE(exist);
}

TEST_F(FileStoreCommitImplTest, TestCatalogCommitReadsItsBaseFromTheCatalog) {
    auto catalog = CreateCatalog();
    catalog->CheckBaseSnapshotUuid();

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreCommit> commit, CreateCatalogCommit(catalog));

    std::set<std::string> first_round_files;
    for (int32_t round = 1; round <= 2; ++round) {
        std::vector<std::shared_ptr<CommitMessage>> msgs = CommitMessagesOfRound(round);
        if (round == 1) {
            first_round_files = NewFileNames(msgs);
        }
        ASSERT_OK(commit->Commit(msgs, round));
    }

    ASSERT_EQ(catalog->CommitCalls().size(), 2u);
    ASSERT_EQ(catalog->AcceptedSnapshots().size(), 2u);
    ASSERT_GT(catalog->LoadSnapshotCalls(), 0u);
    for (const Identifier& asked : catalog->LoadSnapshotIdentifiers()) {
        ASSERT_EQ(asked, Identifier("db", "tbl"));
    }
    ASSERT_EQ(catalog->CommitCalls()[0].base_snapshot_uuid, std::nullopt);
    ASSERT_EQ(catalog->CommitCalls()[0].snapshot.Id(), 1);
    ASSERT_EQ(catalog->CommitCalls()[1].base_snapshot_uuid, catalog->AcceptedSnapshots()[0].Uuid());
    ASSERT_EQ(catalog->CommitCalls()[1].snapshot.Id(), 2);
    ASSERT_OK_AND_ASSIGN(
        bool exist, file_system_->Exists(PathUtil::JoinPath(table_path_, "snapshot/snapshot-1")));
    ASSERT_FALSE(exist);

    auto commit_impl = dynamic_cast<FileStoreCommitImpl*>(commit.get());
    ASSERT_TRUE(commit_impl);
    ASSERT_OK_AND_ASSIGN(std::vector<ManifestEntry> entries,
                         commit_impl->ReadAddManifestEntries(catalog->CommitCalls()[1].snapshot));
    std::set<std::string> files = CollectFileNames(entries);
    ASSERT_FALSE(first_round_files.empty());
    for (const std::string& first_file : first_round_files) {
        ASSERT_GT(files.count(first_file), 0u) << first_file;
    }
}

TEST_F(FileStoreCommitImplTest, TestFilterAndCommitDedupesAgainstTheCatalogsSnapshot) {
    auto catalog = CreateCatalog();
    catalog->CheckBaseSnapshotUuid();
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreCommit> commit, CreateCatalogCommit(catalog));

    ASSERT_OK(PrepareFirstCommitMessageFiles());
    std::map<int64_t, std::vector<std::shared_ptr<CommitMessage>>> inputs;
    inputs[7] = CommitMessagesOfRound(1);

    ASSERT_OK_AND_ASSIGN(int32_t committed, commit->FilterAndCommit(inputs, 5));
    ASSERT_EQ(1, committed);
    ASSERT_EQ(catalog->AcceptedSnapshots().size(), 1u);
    ASSERT_OK_AND_ASSIGN(
        bool exist, file_system_->Exists(PathUtil::JoinPath(table_path_, "snapshot/snapshot-1")));
    ASSERT_FALSE(exist);

    ASSERT_OK_AND_ASSIGN(int32_t again, commit->FilterAndCommit(inputs, 10));
    ASSERT_EQ(0, again);
    ASSERT_EQ(catalog->AcceptedSnapshots().size(), 1u);
}

TEST_F(FileStoreCommitImplTest, TestRecoveryAfterAnAnswerLostOnTheWayBack) {
    auto catalog = CreateCatalog();
    catalog->CheckBaseSnapshotUuid();
    catalog->SetLostAnswer(Status::IOError("service unavailable"));
    ASSERT_OK(PrepareFirstCommitMessageFiles());
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreCommit> commit, CreateCatalogCommit(catalog));

    std::map<int64_t, std::vector<std::shared_ptr<CommitMessage>>> inputs;
    inputs[7] = CommitMessagesOfRound(1);
    ASSERT_NOK_WITH_MSG(commit->FilterAndCommit(inputs, 5), "service unavailable");
    ASSERT_EQ(catalog->AcceptedSnapshots().size(), 1u);

    const Snapshot& taken = catalog->AcceptedSnapshots().front();
    auto commit_impl = dynamic_cast<FileStoreCommitImpl*>(commit.get());
    ASSERT_TRUE(commit_impl);
    ASSERT_OK_AND_ASSIGN(std::vector<ManifestEntry> entries,
                         commit_impl->ReadAddManifestEntries(taken));
    ASSERT_GT(entries.size(), 0u);

    catalog->SetLostAnswer(Status::OK());
    ASSERT_OK_AND_ASSIGN(int32_t again, commit->FilterAndCommit(inputs, 10));
    ASSERT_EQ(0, again);
    ASSERT_EQ(catalog->AcceptedSnapshots().size(), 1u);
}

TEST_F(FileStoreCommitImplTest, TestFilterAndCommitDedupesBehindAnotherWriter) {
    TwoWriterRecovery recovery;
    ASSERT_NO_FATAL_FAILURE(SetUpTwoWriterRecovery(true, &recovery));

    ASSERT_OK_AND_ASSIGN(int32_t again,
                         recovery.first_commit->FilterAndCommit(recovery.inputs, 10));
    ASSERT_EQ(0, again);
    ASSERT_EQ(recovery.catalog->AcceptedSnapshots().size(), 2u);
}

TEST_F(FileStoreCommitImplTest, TestFilterAndCommitRefusesWhenTheHistoryIsNotPublished) {
    TwoWriterRecovery recovery;
    ASSERT_NO_FATAL_FAILURE(SetUpTwoWriterRecovery(false, &recovery));

    ASSERT_NOK_WITH_MSG(recovery.first_commit->FilterAndCommit(recovery.inputs, 10),
                        "cannot tell which snapshot of table");
    ASSERT_EQ(recovery.catalog->AcceptedSnapshots().size(), 2u);
}

TEST_F(FileStoreCommitImplTest, TestFilterAndCommitRefusesWhenOnlyPartOfTheHistoryIsPublished) {
    TwoWriterRecovery recovery;
    ASSERT_NO_FATAL_FAILURE(SetUpTwoWriterRecovery(true, &recovery));

    ASSERT_OK(file_system_->Delete(PathUtil::JoinPath(table_path_, "snapshot/snapshot-1"), false));
    ASSERT_OK_AND_ASSIGN(bool second_exist, file_system_->Exists(PathUtil::JoinPath(
                                                table_path_, "snapshot/snapshot-2")));
    ASSERT_TRUE(second_exist);

    ASSERT_NOK_WITH_MSG(recovery.first_commit->FilterAndCommit(recovery.inputs, 10),
                        "cannot tell which snapshot of table");
    ASSERT_EQ(recovery.catalog->AcceptedSnapshots().size(), 2u);
}

TEST_F(FileStoreCommitImplTest, TestFilterAndCommitStopsAtTheEarliestRetainedSnapshot) {
    auto catalog = CreateCatalog();
    catalog->CheckBaseSnapshotUuid();
    PublishAcceptedSnapshots(catalog);
    ASSERT_OK(PrepareFirstCommitMessageFiles());

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreCommit> commit, CreateCatalogCommit(catalog));
    std::map<int64_t, std::vector<std::shared_ptr<CommitMessage>>> first_inputs;
    first_inputs[7] = CommitMessagesOfRound(1);
    ASSERT_OK_AND_ASSIGN(int32_t first_committed, commit->FilterAndCommit(first_inputs, 5));
    ASSERT_EQ(1, first_committed);
    ASSERT_OK(commit->Commit(CommitMessagesOfRound(2), 8));

    CatalogCommitSpec other_spec;
    other_spec.catalog = catalog;
    other_spec.commit_user = "commit_user_2";
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreCommit> other_commit,
                         CreateCatalogCommit(other_spec));
    ASSERT_OK(other_commit->Commit(CommitMessagesOfRound(3), 1));
    ASSERT_EQ(catalog->AcceptedSnapshots().size(), 3u);

    SnapshotManager manager(file_system_, table_path_);
    ASSERT_OK(file_system_->Delete(manager.SnapshotPath(1), false));
    ASSERT_OK(manager.CommitEarliestHint(2));

    std::map<int64_t, std::vector<std::shared_ptr<CommitMessage>>> again_inputs;
    again_inputs[8] = CommitMessagesOfRound(2);
    ASSERT_OK_AND_ASSIGN(int32_t again, commit->FilterAndCommit(again_inputs, 10));
    ASSERT_EQ(0, again);
    ASSERT_EQ(catalog->AcceptedSnapshots().size(), 3u);
}

TEST_F(FileStoreCommitImplTest, TestCommitReadsThroughTheCatalogsFileSystem) {
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<FileSystem> fs,
                         FileSystemFactory::Get("gmock_fs", table_path_, {}));
    auto* mock_fs = dynamic_cast<GmockFileSystem*>(fs.get());
    ASSERT_NE(nullptr, mock_fs);
    int32_t exists_calls = 0;
    EXPECT_CALL(*mock_fs, Exists(testing::_))
        .WillRepeatedly(testing::Invoke([&](const std::string& path) {
            ++exists_calls;
            return mock_fs->LocalFileSystem::Exists(path);
        }));

    auto catalog = CreateCatalog();
    catalog->SetFileSystem(fs);
    CommitContextBuilder context_builder(table_path_, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> commit_context,
                         context_builder.WithCatalog(catalog, Identifier("db", "tbl")).Finish());
    ASSERT_OK_AND_ASSIGN(auto commit, FileStoreCommit::Create(std::move(commit_context)));

    ASSERT_OK(commit->Commit(CommitMessagesOfRound(1)));
    ASSERT_EQ(catalog->CommitCalls().size(), 1u);
    ASSERT_GT(CountFiles(PathUtil::JoinPath(table_path_, "manifest")), 0u);
    ASSERT_GT(exists_calls, 0);
}

TEST_F(FileStoreCommitImplTest, TestAGivenFileSystemWinsOverTheCatalogs) {
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<FileSystem> catalog_fs,
                         FileSystemFactory::Get("gmock_fs", table_path_, {}));
    auto* mock_catalog_fs = dynamic_cast<GmockFileSystem*>(catalog_fs.get());
    ASSERT_NE(nullptr, mock_catalog_fs);
    int32_t catalog_fs_calls = 0;
    EXPECT_CALL(*mock_catalog_fs, Exists(testing::_))
        .WillRepeatedly(testing::Invoke([&](const std::string& path) {
            ++catalog_fs_calls;
            return mock_catalog_fs->LocalFileSystem::Exists(path);
        }));

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<FileSystem> given_fs,
                         FileSystemFactory::Get("gmock_fs", table_path_, {}));
    auto* mock_given_fs = dynamic_cast<GmockFileSystem*>(given_fs.get());
    ASSERT_NE(nullptr, mock_given_fs);
    int32_t given_fs_calls = 0;
    EXPECT_CALL(*mock_given_fs, Exists(testing::_))
        .WillRepeatedly(testing::Invoke([&](const std::string& path) {
            ++given_fs_calls;
            return mock_given_fs->LocalFileSystem::Exists(path);
        }));

    auto catalog = CreateCatalog();
    catalog->SetFileSystem(catalog_fs);
    CommitContextBuilder context_builder(table_path_, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> commit_context,
                         context_builder.WithCatalog(catalog, Identifier("db", "tbl"))
                             .WithFileSystem(given_fs)
                             .Finish());
    ASSERT_OK_AND_ASSIGN(auto commit, FileStoreCommit::Create(std::move(commit_context)));

    ASSERT_OK(commit->Commit(CommitMessagesOfRound(1)));
    ASSERT_EQ(catalog->CommitCalls().size(), 1u);
    ASSERT_GT(given_fs_calls, 0);
    ASSERT_EQ(0, catalog_fs_calls);
}

TEST_F(FileStoreCommitImplTest, TestRealtimeCommitIsIdempotentThroughTheCatalog) {
    ASSERT_OK(PrepareFirstCommitMessageFiles());
    auto catalog = CreateCatalog();
    catalog->CheckBaseSnapshotUuid();

    CatalogCommitSpec spec;
    spec.catalog = catalog;
    spec.commit_user = "realtime_commit_user";
    spec.options = {{Options::REALTIME_ENABLED, "true"}, {Options::BUCKET, "2"}};
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreCommit> commit, CreateCatalogCommit(spec));
    auto commit_impl = std::dynamic_pointer_cast<FileStoreCommitImpl>(
        std::shared_ptr<FileStoreCommit>(std::move(commit)));
    ASSERT_NE(nullptr, commit_impl);

    std::vector<RealtimeCommitProgress> progress;
    ASSERT_NO_FATAL_FAILURE(
        BuildRealtimeProgress(commit_impl.get(), CommitMessagesOfRound(1), &progress));

    ASSERT_OK_AND_ASSIGN(int64_t snapshot_id,
                         commit_impl->CommitWithProgress(progress, 1, std::nullopt));
    ASSERT_EQ(1, snapshot_id);
    ASSERT_EQ(catalog->AcceptedSnapshots().size(), 1u);

    ASSERT_OK_AND_ASSIGN(int64_t again, commit_impl->CommitWithProgress(progress, 1, std::nullopt));
    ASSERT_EQ(1, again);
    ASSERT_EQ(catalog->AcceptedSnapshots().size(), 1u);
}

TEST_F(FileStoreCommitImplTest, TestCommitRestoresAlreadyCommittedRealtimeSnapshot) {
    ASSERT_OK(PrepareFirstCommitMessageFiles());
    auto catalog = CreateCatalog();
    catalog->CheckBaseSnapshotUuid();
    CatalogCommitSpec spec;
    spec.catalog = catalog;
    spec.commit_user = "realtime_commit_user";
    spec.options = {{Options::REALTIME_ENABLED, "true"}, {Options::BUCKET, "2"}};
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreCommit> commit, CreateCatalogCommit(spec));
    auto* commit_impl = dynamic_cast<FileStoreCommitImpl*>(commit.get());
    ASSERT_TRUE(commit_impl);
    const auto messages = CommitMessagesOfRound(1);
    std::vector<RealtimeCommitProgress> progress;
    ASSERT_NO_FATAL_FAILURE(BuildRealtimeProgress(commit_impl, messages, &progress));
    ASSERT_OK_AND_ASSIGN(int64_t snapshot_id,
                         commit_impl->CommitWithProgress(progress, 1, std::nullopt));
    ASSERT_EQ(snapshot_id, 1);

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreCommit> restored, CreateCatalogCommit(spec));
    auto* restored_impl = dynamic_cast<FileStoreCommitImpl*>(restored.get());
    ASSERT_TRUE(restored_impl);
    std::map<RealtimePartitionBucket, OffsetRange> ranges;
    for (const auto& entry : progress) {
        ranges.emplace(entry.partition_bucket, entry.offset_range);
    }
    auto committable = restored_impl->CreateManifestCommittable(1, messages, std::nullopt, {});
    ASSERT_OK(restored_impl->Commit(committable, /*check_append_files=*/false,
                                    /*retry_on_conflict=*/true, ranges));
    ASSERT_EQ(catalog->AcceptedSnapshots().size(), 1u);
    ASSERT_EQ(catalog->CommitCalls().size(), 1u);
    ASSERT_OK_AND_ASSIGN(uint64_t generated, restored_impl->GetCommitMetrics()->GetCounter(
                                                 CommitMetrics::LAST_GENERATED_SNAPSHOTS));
    ASSERT_EQ(generated, 0);
    ASSERT_OK_AND_ASSIGN(uint64_t restored_id, restored_impl->GetCommitMetrics()->GetCounter(
                                                   CommitMetrics::LAST_COMMITTED_SNAPSHOT_ID));
    ASSERT_EQ(restored_id, snapshot_id);
}

TEST_F(FileStoreCommitImplTest, TestRealtimeCommitReportsAnUnpublishedHistory) {
    ASSERT_OK(PrepareFirstCommitMessageFiles());
    auto catalog = CreateCatalog();
    catalog->SetHeldSnapshot(BuildTestSnapshot(7, "snapshot-uuid-7"));

    CatalogCommitSpec spec;
    spec.catalog = catalog;
    spec.commit_user = "realtime_commit_user";
    spec.options = {{Options::REALTIME_ENABLED, "true"}, {Options::BUCKET, "2"}};
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreCommit> commit, CreateCatalogCommit(spec));
    auto commit_impl = std::dynamic_pointer_cast<FileStoreCommitImpl>(
        std::shared_ptr<FileStoreCommit>(std::move(commit)));
    ASSERT_NE(nullptr, commit_impl);

    std::vector<RealtimeCommitProgress> progress;
    ASSERT_NO_FATAL_FAILURE(
        BuildRealtimeProgress(commit_impl.get(), CommitMessagesOfRound(1), &progress));

    ASSERT_NOK_WITH_MSG(commit_impl->CommitWithProgress(progress, 1, std::nullopt),
                        "is not under the table directory");
    ASSERT_TRUE(catalog->CommitCalls().empty());
}

TEST_F(FileStoreCommitImplTest, TestRowIdSchemaPreCheckOnlyNeedsWhatTheCheckReads) {
    auto dir = UniqueTestDirectory::Create();
    ASSERT_TRUE(dir);
    std::shared_ptr<MockVersionManagedCatalog> catalog = CreateCatalogServingSchemaId(7);
    CatalogCommitSpec spec;
    spec.catalog = catalog;
    spec.root_path = dir->Str();
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreCommit> commit, CreateCatalogCommit(spec));
    auto commit_impl = dynamic_cast<FileStoreCommitImpl*>(commit.get());
    ASSERT_TRUE(commit_impl);

    std::shared_ptr<DataFileMeta> without_row_id = CreateAppendDataFileMeta("no-row-id", 10);
    ASSERT_FALSE(without_row_id->first_row_id.has_value());
    ASSERT_OK(commit_impl->CheckRowIdSchemasArePublished({without_row_id, nullptr}));

    std::shared_ptr<DataFileMeta> with_row_id = CreateAppendDataFileMeta("row-id", 10);
    with_row_id->AssignFirstRowId(0);
    ASSERT_NOK_WITH_MSG(commit_impl->CheckRowIdSchemasArePublished({with_row_id}),
                        "schema 1 is not there");
}

TEST_F(FileStoreCommitImplTest, TestRowIdSchemaPreCheckPassesOnAPublishedSchema) {
    std::shared_ptr<MockVersionManagedCatalog> catalog = CreateCatalogServingSchemaId(7);
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreCommit> commit, CreateCatalogCommit(catalog));
    auto commit_impl = dynamic_cast<FileStoreCommitImpl*>(commit.get());
    ASSERT_TRUE(commit_impl);

    std::shared_ptr<DataFileMeta> with_row_id = CreateAppendDataFileMeta("row-id", 10);
    with_row_id->AssignFirstRowId(0);
    with_row_id->schema_id = 0;
    ASSERT_OK(commit_impl->CheckRowIdSchemasArePublished({with_row_id}));

    std::shared_ptr<DataFileMeta> other_schema =
        CreateAppendDataFileMeta("row-id-other-schema", 10);
    other_schema->AssignFirstRowId(10);
    ASSERT_NOK_WITH_MSG(commit_impl->CheckRowIdSchemasArePublished({with_row_id, other_schema}),
                        "schema 1 is not there");
}

TEST_F(FileStoreCommitImplTest, TestCommitRefusesARowIdCheckMissingItsSchema) {
    auto dir = UniqueTestDirectory::Create();
    ASSERT_TRUE(dir);
    std::shared_ptr<MockVersionManagedCatalog> catalog = CreateCatalogServingSchemaId(7);
    catalog->CheckBaseSnapshotUuid();
    CatalogCommitSpec spec;
    spec.catalog = catalog;
    spec.root_path = dir->Str();
    spec.options = {{Options::DATA_EVOLUTION_ENABLED, "true"},
                    {Options::ROW_TRACKING_ENABLED, "true"}};
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreCommit> first_commit, CreateCatalogCommit(spec));
    ASSERT_OK(first_commit->Commit({CreateRowIdCommitMessage("base-data", std::nullopt)}, 1));
    ASSERT_EQ(catalog->AcceptedSnapshots().size(), 1u);

    spec.append_commit_check_conflict = true;
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreCommit> second_commit, CreateCatalogCommit(spec));
    ASSERT_OK_AND_ASSIGN(auto message,
                         CreateRowIdCommitMessage("row-id-data", 0, 1)->WithCheckFromSnapshot(1));
    ASSERT_NOK_WITH_MSG(second_commit->Commit({message}, 2), "schema 1 is not there");
    ASSERT_EQ(catalog->AcceptedSnapshots().size(), 1u);
}

TEST_F(FileStoreCommitImplTest, TestMessageBaselineValidation) {
    auto catalog = CreateCatalog();
    catalog->CheckBaseSnapshotUuid();
    CatalogCommitSpec spec;
    spec.catalog = catalog;
    spec.options = {{Options::DATA_EVOLUTION_ENABLED, "true"},
                    {Options::ROW_TRACKING_ENABLED, "true"}};
    ASSERT_OK_AND_ASSIGN(auto commit, CreateCatalogCommit(spec));
    ASSERT_OK(commit->Commit({CreateRowIdCommitMessage("base-first", std::nullopt),
                              CreateRowIdCommitMessage("base-second", std::nullopt)},
                             1));
    ASSERT_EQ(catalog->AcceptedSnapshots().size(), 1u);
    ASSERT_EQ(catalog->AcceptedSnapshots().back().NextRowId(), 20);

    auto first = CreateRowIdCommitMessage("first", 0);
    auto second = CreateRowIdCommitMessage("second", 10);
    ASSERT_OK_AND_ASSIGN(auto negative, first->WithCheckFromSnapshot(-1));
    ASSERT_NOK_WITH_MSG(commit->Commit({negative}, 2), "Invalid row-id check snapshot: -1");
    ASSERT_OK_AND_ASSIGN(auto tagged, first->WithCheckFromSnapshot(1));
    ASSERT_OK_AND_ASSIGN(auto different, second->WithCheckFromSnapshot(2));
    ASSERT_NOK_WITH_MSG(commit->Commit({tagged, different}, 2), "different row-id check snapshots");
    ASSERT_NOK_WITH_MSG(commit->Commit({tagged, second}, 2), "missing its check-from snapshot");
    ASSERT_NOK_WITH_MSG(commit->Commit({second, tagged}, 2), "missing its check-from snapshot");

    ASSERT_OK_AND_ASSIGN(auto same, second->WithCheckFromSnapshot(1));
    auto append = CreateRowIdCommitMessage("append", std::nullopt);
    ASSERT_OK(commit->Commit({tagged, same, append}, 2));
    ASSERT_EQ(catalog->AcceptedSnapshots().size(), 2u);
    ASSERT_EQ(catalog->AcceptedSnapshots().back().NextRowId(), 30);
}

TEST_F(FileStoreCommitImplTest, TestMessageBaselineClearedAfterCommit) {
    auto catalog = CreateCatalogServingSchemaId(7);
    catalog->CheckBaseSnapshotUuid();
    CatalogCommitSpec spec;
    spec.catalog = catalog;
    spec.options = {{Options::DATA_EVOLUTION_ENABLED, "true"},
                    {Options::ROW_TRACKING_ENABLED, "true"}};
    ASSERT_OK_AND_ASSIGN(auto commit, CreateCatalogCommit(spec));
    auto* impl = dynamic_cast<FileStoreCommitImpl*>(commit.get());
    ASSERT_TRUE(impl);
    ASSERT_OK(commit->Commit({CreateRowIdCommitMessage("base", std::nullopt)}, 1));
    ASSERT_OK_AND_ASSIGN(auto update,
                         CreateRowIdCommitMessage("update", 0)->WithCheckFromSnapshot(1));
    ASSERT_OK(commit->Commit({update}, 2));
    ASSERT_FALSE(impl->conflict_detection_.HasRowIdCheckFromSnapshot());
    ASSERT_OK(commit->Commit({CreateRowIdCommitMessage("after-success", std::nullopt)}, 3));

    // Fail after the baseline has been installed, while loading the missing snapshot.
    ASSERT_OK_AND_ASSIGN(auto invalid,
                         CreateRowIdCommitMessage("invalid", 0)->WithCheckFromSnapshot(99));
    ASSERT_NOK_WITH_MSG(commit->Commit({invalid}, 4), "snapshot-99");
    ASSERT_FALSE(impl->conflict_detection_.HasRowIdCheckFromSnapshot());
    ASSERT_OK(commit->Commit({CreateRowIdCommitMessage("after-failure", std::nullopt)}, 5));
    ASSERT_EQ(catalog->AcceptedSnapshots().size(), 4u);
}

TEST_F(FileStoreCommitImplTest, TestRowIdChecksUseCatalogLatestAndPublishedHistory) {
    std::shared_ptr<MockVersionManagedCatalog> catalog = CreateCatalogServingSchemaId(7);
    catalog->CheckBaseSnapshotUuid();
    CatalogCommitSpec spec;
    spec.catalog = catalog;
    spec.options = {{Options::DATA_EVOLUTION_ENABLED, "true"},
                    {Options::ROW_TRACKING_ENABLED, "true"}};
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreCommit> first_commit, CreateCatalogCommit(spec));
    ASSERT_OK(first_commit->Commit({CreateRowIdCommitMessage("base-data", std::nullopt)}, 1));
    ASSERT_EQ(catalog->AcceptedSnapshots().size(), 1u);
    ASSERT_EQ(catalog->AcceptedSnapshots().front().NextRowId(), std::optional<int64_t>(10));
    SnapshotManager manager(file_system_, table_path_);
    ASSERT_OK_AND_ASSIGN(bool published, manager.SnapshotExists(1));
    ASSERT_FALSE(published);

    spec.append_commit_check_conflict = true;
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreCommit> second_commit, CreateCatalogCommit(spec));
    ASSERT_OK_AND_ASSIGN(auto first_update,
                         CreateRowIdCommitMessage("first-update", 0)->WithCheckFromSnapshot(1));
    ASSERT_OK(second_commit->Commit({first_update}, 2));
    ASSERT_EQ(catalog->AcceptedSnapshots().size(), 2u);
    ASSERT_EQ(catalog->AcceptedSnapshots().back().SchemaId(), 7);

    spec.commit_user = "concurrent-writer";
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreCommit> concurrent_commit,
                         CreateCatalogCommit(spec));
    ASSERT_OK_AND_ASSIGN(
        auto concurrent_message,
        CreateRowIdCommitMessage("concurrent-update", 0)->WithCheckFromSnapshot(1));
    ASSERT_NOK_WITH_MSG(concurrent_commit->Commit({concurrent_message}, 3), "snapshot-1");
    ASSERT_OK_AND_ASSIGN(std::string first_snapshot_json,
                         catalog->AcceptedSnapshots().front().ToJsonString());
    ASSERT_OK(file_system_->AtomicStore(manager.SnapshotPath(1), first_snapshot_json));
    ASSERT_OK_AND_ASSIGN(published, manager.SnapshotExists(2));
    ASSERT_FALSE(published);

    ASSERT_NOK_WITH_MSG(concurrent_commit->Commit({concurrent_message}, 3),
                        "updating the same file");
    ASSERT_EQ(catalog->AcceptedSnapshots().size(), 2u);
}

TEST_F(FileStoreCommitImplTest, TestRowIdConflictChecksSnapshotBoundsAndHistory) {
    CatalogCommitSpec spec;
    spec.catalog = CreateCatalog();
    spec.options = {{Options::DATA_EVOLUTION_ENABLED, "true"},
                    {Options::ROW_TRACKING_ENABLED, "true"}};
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreCommit> commit, CreateCatalogCommit(spec));
    auto* impl = dynamic_cast<FileStoreCommitImpl*>(commit.get());
    ASSERT_TRUE(impl);
    auto& detection = impl->conflict_detection_;
    const BinaryRow partition = CreateIntRow(10);
    auto make_entry = [&](const std::string& name, const FileKind& kind,
                          std::optional<int64_t> row_id, const std::string& column) {
        auto file = CreateAppendDataFileMeta(name, 10);
        file->schema_id = 0;
        file->first_row_id = row_id;
        file->write_cols = std::vector<std::string>{column};
        return ManifestEntry(kind, partition, /*bucket=*/0, /*total_buckets=*/2, file);
    };
    const ManifestEntry update = make_entry("update", FileKind::Add(), 0, "f2");
    ASSERT_OK_AND_ASSIGN(auto checker, RowIdColumnConflictChecker::FromDataFiles(
                                           impl->schema_manager_, {update.File()}));
    std::vector<ManifestEntry> history = {
        make_entry("deleted", FileKind::Delete(), 0, "f2"),
        make_entry("untracked", FileKind::Add(), std::nullopt, "f2"),
        make_entry("new-rows", FileKind::Add(), 100, "f2"),
        make_entry("other-column", FileKind::Add(), 0, "f3")};
    for (int64_t id : {-1, 1, 2}) {
        ASSERT_OK_AND_ASSIGN(
            Snapshot snapshot,
            MakeHistorySnapshot(
                id, id == 2 ? Snapshot::CommitKind::Compact() : Snapshot::CommitKind::Append(),
                id == 1 ? history : std::vector<ManifestEntry>{}, impl));
        ASSERT_OK_AND_ASSIGN(std::string json, snapshot.ToJsonString());
        ASSERT_OK(file_system_->AtomicStore(impl->snapshot_manager_->SnapshotPath(id), json));
    }
    for (bool conflicts : {false, true}) {
        SCOPED_TRACE(conflicts);
        ASSERT_OK_AND_ASSIGN(
            Snapshot latest,
            MakeHistorySnapshot(3, Snapshot::CommitKind::Append(),
                                {make_entry("latest", FileKind::Add(), 0, conflicts ? "f2" : "f3")},
                                impl));
        for (int64_t from_snapshot : {-1, 1}) {
            SCOPED_TRACE(from_snapshot);
            auto baseline_guard = detection.UseMessageBaseline(from_snapshot);
            Status status = detection.CheckForRowIdFromSnapshot(latest, {update}, {}, checker);
            // Snapshot 1 deleted the same rows and column as the pending update.
            if (from_snapshot < 1 || conflicts) {
                ASSERT_NOK_WITH_MSG(status, "updating the same file");
            } else {
                ASSERT_OK(status);
            }
        }
        {
            auto baseline_guard = detection.UseMessageBaseline(3);
            ASSERT_OK(detection.CheckForRowIdFromSnapshot(latest, {update}, {}, checker));
        }
        {
            auto baseline_guard = detection.UseMessageBaseline(4);
            ASSERT_NOK_WITH_MSG(detection.CheckForRowIdFromSnapshot(latest, {update}, {}, checker),
                                "snapshot-4");
        }
        auto baseline_guard = detection.UseMessageBaseline(1);
        ASSERT_OK(detection.CheckForRowIdFromSnapshot(latest, {}, {}, checker));
        ASSERT_OK(detection.CheckForRowIdFromSnapshot(latest, {update}, {}, std::nullopt));
    }
}

TEST_F(FileStoreCommitImplTest, TestCentroidSourceChanges) {
    CatalogCommitSpec spec;
    spec.catalog = CreateCatalog();
    spec.options = {{Options::DATA_EVOLUTION_ENABLED, "true"},
                    {Options::ROW_TRACKING_ENABLED, "true"}};
    ASSERT_OK_AND_ASSIGN(auto commit, CreateCatalogCommit(spec));
    auto* impl = dynamic_cast<FileStoreCommitImpl*>(commit.get());
    ASSERT_TRUE(impl);
    auto& detection = impl->conflict_detection_;
    const BinaryRow partition = CreateIntRow(10);
    ASSERT_OK_AND_ASSIGN(auto source, DataEvolutionIndexSourceMeta::Create(1, 0));
    ASSERT_OK_AND_ASSIGN(auto source_bytes, source.Serialize(GetDefaultPool()));
    auto index = [&](const FileKind& kind, const char role, int64_t end) {
        // Java v1 descriptor: magic, version, role, nlist/centroid, offset, size.
        std::string descriptor("PAIMCENT\x01", 9);
        descriptor.push_back(role);
        descriptor.resize(30, '\0');
        descriptor[13] = 1;
        descriptor[29] = role == 'S' ? 10 : 0;
        auto meta = GlobalIndexMeta(10, end, /*index_field_id=*/2, std::nullopt,
                                    std::make_shared<Bytes>(descriptor, GetDefaultPool().get()),
                                    source_bytes);
        return IndexManifestEntry(
            kind, partition, 0,
            std::make_shared<IndexFileMeta>("lumina", "index", 100, 10, std::nullopt, std::nullopt,
                                            meta));
    };
    auto change = [&](const FileKind& kind, const BinaryRow& part, int64_t first,
                      const std::string& column) {
        auto file = CreateAppendDataFileMeta("changed", 10);
        file->first_row_id = first;
        file->schema_id = 0;
        file->write_cols = std::vector<std::string>{column};
        return ManifestEntry(kind, part, 0, 2, file);
    };
    auto router = index(FileKind::Add(), 'R', 29);
    const auto matching = change(FileKind::Add(), partition, 29, "f2");
    for (const auto& kind : {FileKind::Add(), FileKind::Delete()}) {
        ASSERT_OK_AND_ASSIGN(auto snapshot,
                             MakeHistorySnapshot(2, Snapshot::CommitKind::Compact(),
                                                 {change(kind, partition, 29, "f2")}, impl));
        ASSERT_NOK_WITH_MSG(detection.CheckCentroidSourceChanges(snapshot, {router}),
                            "source rows changed in snapshot 2");
        ASSERT_OK(
            detection.CheckCentroidSourceChanges(snapshot, {index(FileKind::Add(), 'S', 29)}));
    }
    ASSERT_OK_AND_ASSIGN(auto unrelated,
                         MakeHistorySnapshot(2, Snapshot::CommitKind::Append(),
                                             {change(FileKind::Add(), CreateIntRow(11), 29, "f2"),
                                              change(FileKind::Add(), partition, 30, "f2"),
                                              change(FileKind::Add(), partition, 29, "f3")},
                                             impl));
    ASSERT_OK(detection.CheckCentroidSourceChanges(unrelated, {router}));

    // The extension was planned after snapshot 2. An unrelated replacement must still check it.
    ASSERT_OK_AND_ASSIGN(auto before_plan,
                         MakeHistorySnapshot(2, Snapshot::CommitKind::Append(), {matching}, impl));
    ASSERT_OK_AND_ASSIGN(auto json, before_plan.ToJsonString());
    ASSERT_OK(file_system_->AtomicStore(impl->snapshot_manager_->SnapshotPath(2), json));
    auto guard = detection.UseMessageBaseline(2);
    auto old_router = index(FileKind::Delete(), 'R', 19);
    ASSERT_OK_AND_ASSIGN(auto clean,
                         MakeHistorySnapshot(3, Snapshot::CommitKind::Append(), {}, impl));
    ASSERT_OK(detection.CheckCentroidSourceChanges(clean, {router, old_router}));
    ASSERT_NOK_WITH_MSG(detection.CheckCentroidSourceChanges(clean, {router}),
                        "source rows changed in snapshot 2");
    ASSERT_OK_AND_ASSIGN(auto after_plan,
                         MakeHistorySnapshot(3, Snapshot::CommitKind::Append(), {matching}, impl));
    ASSERT_NOK_WITH_MSG(detection.CheckCentroidSourceChanges(after_plan, {router, old_router}),
                        "source rows changed in snapshot 3");
}

TEST_F(FileStoreCommitImplTest, TestCatalogSnapshotLoaderFailurePropagates) {
    auto catalog = CreateCatalog();
    catalog->SetLoadSnapshotStatus(
        Status::IOError("catalog unreachable while loading the snapshot"));
    CatalogCommitSpec spec;
    spec.catalog = catalog;
    spec.table_id = "table-uuid";
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreCommit> commit, CreateCatalogCommit(spec));

    std::vector<std::shared_ptr<CommitMessage>> msgs = CommitMessagesOfRound(1);
    ASSERT_NOK_WITH_MSG(commit->Commit(msgs), "catalog unreachable while loading the snapshot");
    ASSERT_TRUE(catalog->CommitCalls().empty());
}

TEST_F(FileStoreCommitImplTest, TestSnapshotSequenceMaxPropertyMergedOnCommit) {
    CommitContextBuilder context_builder(table_path_, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> commit_context,
                         context_builder.AddOption(Options::MANIFEST_TARGET_FILE_SIZE, "8mb")
                             .AddOption(Options::FILE_SYSTEM, "local")
                             .AddOption(Options::WRITE_SEQUENCE_NUMBER_INIT_MODE, "snapshot")
                             .Finish());

    ASSERT_OK_AND_ASSIGN(auto commit, FileStoreCommit::Create(std::move(commit_context)));
    auto commit_impl = std::dynamic_pointer_cast<FileStoreCommitImpl>(
        std::shared_ptr<FileStoreCommit>(std::move(commit)));

    std::vector<std::shared_ptr<CommitMessage>> msgs1 =
        GetCommitMessages(paimon::test::GetDataDir() +
                              "/orc/append_09.db/append_09/commit_messages/commit_messages-01",
                          /*version=*/3);
    ASSERT_GT(msgs1.size(), 0);
    ASSERT_OK(commit_impl->Commit(msgs1, 1));

    ASSERT_OK_AND_ASSIGN(Snapshot snapshot1, commit_impl->snapshot_manager_->LoadSnapshot(1));
    ASSERT_TRUE(snapshot1.Properties());
    auto iter1 = snapshot1.Properties().value().find("sequence.generation.max-sequence-number");
    ASSERT_TRUE(iter1 != snapshot1.Properties().value().end());
    int64_t max_seq_1 = std::stoll(iter1->second);

    std::vector<std::shared_ptr<CommitMessage>> msgs2 =
        GetCommitMessages(paimon::test::GetDataDir() +
                              "/orc/append_09.db/append_09/commit_messages/commit_messages-02",
                          /*version=*/3);
    ASSERT_GT(msgs2.size(), 0);
    ASSERT_OK(commit_impl->Commit(msgs2, 2));

    ASSERT_OK_AND_ASSIGN(Snapshot snapshot2, commit_impl->snapshot_manager_->LoadSnapshot(2));
    ASSERT_TRUE(snapshot2.Properties());
    auto iter2 = snapshot2.Properties().value().find("sequence.generation.max-sequence-number");
    ASSERT_TRUE(iter2 != snapshot2.Properties().value().end());
    int64_t max_seq_2 = std::stoll(iter2->second);

    ASSERT_GE(max_seq_2, max_seq_1);
}

TEST_F(FileStoreCommitImplTest, TestCommitWithConflictSnapshotAndRetryTenTimes) {
    std::string test_data_path = paimon::test::GetDataDir() + "/orc/append_09.db/append_09/";
    auto dir = UniqueTestDirectory::Create();
    std::string table_path = dir->Str();
    ASSERT_TRUE(TestUtil::CopyDirectory(test_data_path, table_path));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<FileSystem> fs,
                         FileSystemFactory::Get("gmock_fs", table_path, {}));
    CommitContextBuilder context_builder(table_path, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> commit_context,
                         context_builder.AddOption(Options::MANIFEST_TARGET_FILE_SIZE, "8mb")
                             .AddOption(Options::COMMIT_MAX_RETRIES, "10")
                             .AddOption(Options::COMMIT_MIN_RETRY_WAIT, "1ms")
                             .AddOption(Options::COMMIT_MAX_RETRY_WAIT, "1ms")
                             .WithFileSystem(fs)
                             .Finish());

    ASSERT_OK_AND_ASSIGN(auto commit, FileStoreCommit::Create(std::move(commit_context)));
    std::string latest_hint = PathUtil::JoinPath(table_path, "snapshot/LATEST");

    auto* mock_fs = dynamic_cast<GmockFileSystem*>(fs.get());
    EXPECT_CALL(*mock_fs, ReadFile(testing::StrEq(latest_hint), testing::_))
        .WillRepeatedly(testing::Invoke([](const std::string& path, std::string* content) {
            *content = "-1";
            return Status::OK();
        }));
    EXPECT_CALL(*mock_fs, ListDir(testing::_, testing::_)).Times(testing::AnyNumber());
    EXPECT_CALL(*mock_fs,
                ListDir(testing::StrEq(PathUtil::JoinPath(table_path, "snapshot")), testing::_))
        .WillRepeatedly(testing::Invoke(
            [](const std::string& directory, std::vector<BasicFileStatus>* file_status_list) {
                return Status::OK();
            }));

    std::vector<std::shared_ptr<CommitMessage>> msgs =
        GetCommitMessages(paimon::test::GetDataDir() +
                              "/orc/append_09.db/append_09/commit_messages/commit_messages-01",
                          /*version=*/3);
    ASSERT_GT(msgs.size(), 0);
    ASSERT_NOK(commit->Commit(msgs));
}

TEST_F(FileStoreCommitImplTest, TestCommitWithConflictSnapshotAndRetryOnce) {
    std::string test_data_path = paimon::test::GetDataDir() + "/parquet/append_09.db/append_09/";
    auto dir = UniqueTestDirectory::Create();
    std::string table_path = dir->Str();
    ASSERT_TRUE(TestUtil::CopyDirectory(test_data_path, table_path));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<FileSystem> fs,
                         FileSystemFactory::Get("gmock_fs", table_path, {}));
    CommitContextBuilder context_builder(table_path, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> commit_context,
                         context_builder.AddOption(Options::MANIFEST_TARGET_FILE_SIZE, "8mb")
                             .AddOption(Options::COMMIT_MIN_RETRY_WAIT, "1ms")
                             .AddOption(Options::COMMIT_MAX_RETRY_WAIT, "1ms")
                             .WithFileSystem(fs)
                             .Finish());

    ASSERT_OK_AND_ASSIGN(auto commit, FileStoreCommit::Create(std::move(commit_context)));
    std::string latest_hint = PathUtil::JoinPath(table_path, "snapshot/LATEST");
    auto* mock_fs = dynamic_cast<GmockFileSystem*>(fs.get());
    EXPECT_CALL(*mock_fs, ReadFile(testing::_, testing::_))
        .Times(testing::AnyNumber())
        .WillRepeatedly(testing::Invoke([&](const std::string& path, std::string* content) {
            return mock_fs->FileSystem::ReadFile(path, content);
        }));
    EXPECT_CALL(*mock_fs, ReadFile(testing::StrEq(latest_hint), testing::_))
        .WillRepeatedly(testing::Invoke([](const std::string& path, std::string* content) {
            *content = "-1";
            return Status::OK();
        }));

    EXPECT_CALL(*mock_fs, ListDir(testing::_, testing::_)).Times(testing::AnyNumber());
    EXPECT_CALL(*mock_fs,
                ListDir(testing::StrEq(PathUtil::JoinPath(table_path, "snapshot")), testing::_))
        .WillOnce(testing::Invoke(
            [](const std::string& directory, std::vector<BasicFileStatus>* file_status_list) {
                return Status::OK();
            }))
        .WillRepeatedly(testing::Invoke(
            [&](const std::string& directory, std::vector<BasicFileStatus>* file_status_list) {
                return mock_fs->LocalFileSystem::ListDir(directory, file_status_list);
            }));

    std::vector<std::shared_ptr<CommitMessage>> msgs =
        GetCommitMessages(paimon::test::GetDataDir() +
                              "/parquet/append_09.db/append_09/commit_messages/commit_messages-01",
                          /*version=*/3);
    ASSERT_GT(msgs.size(), 0);
    ASSERT_OK(commit->Commit(msgs));
    std::shared_ptr<Metrics> metrics = commit->GetCommitMetrics();
    ASSERT_TRUE(metrics);
    ASSERT_OK_AND_ASSIGN(uint64_t counter,
                         metrics->GetCounter(CommitMetrics::LAST_COMMIT_ATTEMPTS));
    ASSERT_EQ(2u, counter);
    ASSERT_OK_AND_ASSIGN(
        bool exist, file_system_->Exists(PathUtil::JoinPath(table_path, "snapshot/snapshot-6")));
    ASSERT_TRUE(exist);
}

TEST_F(FileStoreCommitImplTest, TestRealtimeCommitRebasesAfterSnapshotConflict) {
    const std::vector<std::string> data_files = {
        "/f1=10/bucket-0/data-51a45441-6037-4af3-b67b-5cefd75dc6f2-0.orc",
        "/f1=10/bucket-1/data-6828284c-e707-49b5-af6b-69be79af120c-0.orc",
        "/f1=20/bucket-0/data-8dc7f04c-3c98-48b2-9d56-834d746c4a40-0.orc",
        "/f1=10/bucket-1/data-fd1d2255-43f2-4534-b4cc-08b29e662940-0.orc",
        "/f1=20/bucket-0/data-7b3f4cc7-116b-4d2f-9c62-5dadc1f11bcb-0.orc"};
    ASSERT_OK(PrepareFakeFiles(data_files));

    std::vector<std::shared_ptr<CommitMessage>> realtime_messages =
        GetCommitMessages(paimon::test::GetDataDir() +
                              "/orc/append_09.db/append_09/commit_messages/commit_messages-01",
                          /*version=*/3);
    std::vector<std::shared_ptr<CommitMessage>> concurrent_messages =
        GetCommitMessages(paimon::test::GetDataDir() +
                              "/orc/append_09.db/append_09/commit_messages/commit_messages-02",
                          /*version=*/3);
    ASSERT_EQ(3, realtime_messages.size());
    ASSERT_EQ(2, concurrent_messages.size());

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<FileSystem> fs,
                         FileSystemFactory::Get("gmock_fs", table_path_, {}));
    CommitContextBuilder realtime_builder(table_path_, "realtime_commit_user");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> realtime_context,
                         realtime_builder.AddOption(Options::REALTIME_ENABLED, "true")
                             .AddOption(Options::BUCKET, "2")
                             .AddOption(Options::COMMIT_MAX_RETRIES, "1")
                             .AddOption(Options::COMMIT_MIN_RETRY_WAIT, "1ms")
                             .AddOption(Options::COMMIT_MAX_RETRY_WAIT, "1ms")
                             .WithFileSystem(fs)
                             .Finish());
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreCommit> realtime_commit,
                         FileStoreCommit::Create(std::move(realtime_context)));
    auto realtime_commit_impl = std::dynamic_pointer_cast<FileStoreCommitImpl>(
        std::shared_ptr<FileStoreCommit>(std::move(realtime_commit)));

    std::vector<RealtimeCommitProgress> realtime_progress;
    for (const std::shared_ptr<CommitMessage>& message : realtime_messages) {
        std::shared_ptr<CommitMessageImpl> message_impl =
            std::dynamic_pointer_cast<CommitMessageImpl>(message);
        ASSERT_NE(nullptr, message_impl);
        std::map<std::string, std::string> partition;
        ASSERT_OK_AND_ASSIGN(partition,
                             realtime_commit_impl->PartitionToMap(message_impl->Partition()));
        realtime_progress.push_back(RealtimeCommitProgress{
            message, RealtimePartitionBucket(std::move(partition), message_impl->Bucket()),
            OffsetRange(/*begin=*/0, /*end=*/1)});
    }

    CommitContextBuilder concurrent_builder(table_path_, "concurrent_commit_user");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> concurrent_context,
                         concurrent_builder.WithFileSystem(file_system_).Finish());
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreCommit> concurrent_commit,
                         FileStoreCommit::Create(std::move(concurrent_context)));

    auto* mock_fs = dynamic_cast<GmockFileSystem*>(fs.get());
    ASSERT_NE(nullptr, mock_fs);
    EXPECT_CALL(*mock_fs, Exists(testing::_))
        .Times(testing::AnyNumber())
        .WillRepeatedly(testing::Invoke(
            [mock_fs](const std::string& path) { return mock_fs->LocalFileSystem::Exists(path); }));
    const std::string first_snapshot_path = PathUtil::JoinPath(table_path_, "snapshot/snapshot-1");
    EXPECT_CALL(*mock_fs, Exists(testing::StrEq(first_snapshot_path)))
        .WillOnce(testing::Invoke([&](const std::string&) -> Result<bool> {
            PAIMON_RETURN_NOT_OK(concurrent_commit->Commit(
                concurrent_messages, /*commit_identifier=*/10, /*watermark=*/std::nullopt));
            return true;
        }))
        .RetiresOnSaturation();

    ASSERT_OK_AND_ASSIGN(int64_t snapshot_id, realtime_commit_impl->CommitWithProgress(
                                                  realtime_progress, /*commit_identifier=*/1,
                                                  /*watermark=*/std::nullopt));
    ASSERT_EQ(2, snapshot_id);
    ASSERT_OK_AND_ASSIGN(Snapshot snapshot,
                         realtime_commit_impl->snapshot_manager_->LoadSnapshot(snapshot_id));
    ASSERT_OK_AND_ASSIGN(std::vector<ManifestEntry> entries,
                         realtime_commit_impl->ReadAddManifestEntries(snapshot));
    ASSERT_EQ(5, entries.size());
    ASSERT_OK_AND_ASSIGN(RealtimeOffsetMap offsets, RealtimeCommitProperties::ReadOffsets(
                                                        std::optional<Snapshot>(snapshot), fs));
    ASSERT_EQ(3, offsets.size());
    for (const RealtimeCommitProgress& progress : realtime_progress) {
        ASSERT_EQ(1, offsets.at(progress.partition_bucket));
    }
    ASSERT_OK_AND_ASSIGN(uint64_t attempts, realtime_commit_impl->GetCommitMetrics()->GetCounter(
                                                CommitMetrics::LAST_COMMIT_ATTEMPTS));
    ASSERT_EQ(2, attempts);
}

TEST_F(FileStoreCommitImplTest, TestCommitWithAtomicWriteSnapshotTimeoutAndActuallySucceed) {
    std::string test_data_path = paimon::test::GetDataDir() + "/parquet/append_09.db/append_09/";
    auto dir = UniqueTestDirectory::Create();
    std::string table_path = dir->Str();
    ASSERT_TRUE(TestUtil::CopyDirectory(test_data_path, table_path));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<FileSystem> fs,
                         FileSystemFactory::Get("gmock_fs", table_path, {}));
    CommitContextBuilder context_builder(table_path, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> commit_context,
                         context_builder.AddOption(Options::MANIFEST_TARGET_FILE_SIZE, "8mb")
                             .WithFileSystem(fs)
                             .Finish());

    ASSERT_OK_AND_ASSIGN(auto commit, FileStoreCommit::Create(std::move(commit_context)));
    std::string new_snapshot_6 = PathUtil::JoinPath(table_path, "snapshot/snapshot-6");
    auto* mock_fs = dynamic_cast<GmockFileSystem*>(fs.get());
    EXPECT_CALL(*mock_fs, AtomicStore(testing::StrEq(new_snapshot_6), testing::_))
        .WillOnce(testing::Invoke([&](const std::string& path, const std::string& content) {
            // to mock atomic store timeout actually succeed
            auto s = mock_fs->FileSystem::AtomicStore(path, content);
            assert(s.ok());
            return Status::IOError("atomic write snapshot failed");
        }));

    std::vector<std::shared_ptr<CommitMessage>> msgs =
        GetCommitMessages(paimon::test::GetDataDir() +
                              "/parquet/append_09.db/append_09/commit_messages/commit_messages-01",
                          /*version=*/3);
    ASSERT_GT(msgs.size(), 0);
    ASSERT_OK(commit->Commit(msgs, /*commit_identifier=*/1));
    ASSERT_OK_AND_ASSIGN(
        bool exist, file_system_->Exists(PathUtil::JoinPath(table_path, "snapshot/snapshot-6")));
    ASSERT_TRUE(exist);

    CommitContextBuilder context_builder_2(table_path, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> commit_context_2,
                         context_builder_2.AddOption(Options::MANIFEST_TARGET_FILE_SIZE, "8mb")
                             .WithFileSystem(fs)
                             .Finish());

    ASSERT_OK_AND_ASSIGN(auto commit_2, FileStoreCommit::Create(std::move(commit_context_2)));
    ASSERT_OK_AND_ASSIGN(int32_t num_committed, commit_2->FilterAndCommit({{1, msgs}}));
    ASSERT_EQ(0, num_committed);
    std::string new_snapshot_7 = PathUtil::JoinPath(table_path, "snapshot/snapshot-7");
    EXPECT_CALL(*mock_fs, AtomicStore(testing::StrEq(new_snapshot_7), testing::_))
        .WillOnce(testing::Invoke([&](const std::string& path, const std::string& content) {
            return mock_fs->FileSystem::AtomicStore(path, content);
        }));
    std::vector<std::shared_ptr<CommitMessage>> msgs_2 =
        GetCommitMessages(paimon::test::GetDataDir() +
                              "/parquet/append_09.db/append_09/commit_messages/commit_messages-02",
                          /*version=*/3);
    ASSERT_OK(commit_2->Commit(msgs_2, /*commit_identifier=*/2));
    ASSERT_OK_AND_ASSIGN(exist, file_system_->Exists(new_snapshot_7));
    ASSERT_TRUE(exist);
}

TEST_F(FileStoreCommitImplTest, TestCommitWithSameMsgs) {
    CommitContextBuilder context_builder(table_path_, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> commit_context,
                         context_builder.AddOption(Options::MANIFEST_TARGET_FILE_SIZE, "5kb")
                             .AddOption(Options::MANIFEST_MERGE_MIN_COUNT, "2")
                             .AddOption(Options::FILE_SYSTEM, "local")
                             .Finish());

    ASSERT_OK_AND_ASSIGN(auto commit, FileStoreCommit::Create(std::move(commit_context)));

    {
        std::vector<std::shared_ptr<CommitMessage>> msgs =
            GetCommitMessages(paimon::test::GetDataDir() +
                                  "/orc/append_09.db/append_09/commit_messages/"
                                  "commit_messages-01",
                              /*version=*/3);
        ASSERT_GT(msgs.size(), 0);
        ASSERT_OK(commit->Commit(msgs));
        std::shared_ptr<Metrics> metrics = commit->GetCommitMetrics();
        ASSERT_TRUE(metrics);
        ASSERT_OK_AND_ASSIGN(uint64_t counter,
                             metrics->GetCounter(CommitMetrics::LAST_COMMIT_ATTEMPTS));
        ASSERT_EQ(1u, counter);
        ASSERT_OK_AND_ASSIGN(bool exist, file_system_->Exists(PathUtil::JoinPath(
                                             table_path_, "snapshot/snapshot-1")));
        ASSERT_TRUE(exist);
    }
    {
        std::vector<std::shared_ptr<CommitMessage>> msgs =
            GetCommitMessages(paimon::test::GetDataDir() +
                                  "/orc/append_09.db/append_09/commit_messages/"
                                  "commit_messages-01",
                              /*version=*/3);
        ASSERT_GT(msgs.size(), 0);
        ASSERT_OK(commit->Commit(msgs));
        std::shared_ptr<Metrics> metrics = commit->GetCommitMetrics();
        ASSERT_TRUE(metrics);
        ASSERT_OK_AND_ASSIGN(uint64_t counter,
                             metrics->GetCounter(CommitMetrics::LAST_COMMIT_ATTEMPTS));
        ASSERT_EQ(1u, counter);
        ASSERT_OK_AND_ASSIGN(bool exist, file_system_->Exists(PathUtil::JoinPath(
                                             table_path_, "snapshot/snapshot-2")));
        ASSERT_TRUE(exist);
    }
    {
        std::vector<std::shared_ptr<CommitMessage>> msgs =
            GetCommitMessages(paimon::test::GetDataDir() +
                                  "/orc/append_09.db/append_09/commit_messages/"
                                  "commit_messages-01",
                              /*version=*/3);
        ASSERT_GT(msgs.size(), 0);
        ASSERT_NOK(commit->Commit(msgs));
        std::shared_ptr<Metrics> metrics = commit->GetCommitMetrics();
        ASSERT_TRUE(metrics);
        ASSERT_OK_AND_ASSIGN(uint64_t counter,
                             metrics->GetCounter(CommitMetrics::LAST_COMMIT_ATTEMPTS));
        ASSERT_EQ(0u, counter);
        ASSERT_OK_AND_ASSIGN(bool exist, file_system_->Exists(PathUtil::JoinPath(
                                             table_path_, "snapshot/snapshot-3")));
        ASSERT_FALSE(exist);
    }
}

TEST_F(FileStoreCommitImplTest, TestCommitMultipleTimes) {
    CommitContextBuilder context_builder(table_path_, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> commit_context,
                         context_builder.AddOption(Options::MANIFEST_TARGET_FILE_SIZE, "8mb")
                             .AddOption(Options::FILE_SYSTEM, "local")
                             .Finish());

    ASSERT_OK_AND_ASSIGN(auto commit, FileStoreCommit::Create(std::move(commit_context)));
    auto commit_impl = dynamic_cast<FileStoreCommitImpl*>(commit.get());
    {
        std::vector<std::shared_ptr<CommitMessage>> msgs =
            GetCommitMessages(paimon::test::GetDataDir() +
                                  "/orc/append_09.db/append_09/commit_messages/"
                                  "commit_messages-01",
                              /*version=*/3);
        ASSERT_GT(msgs.size(), 0);
        ASSERT_OK(commit->Commit(msgs, /*commit_identifier=*/0, /*watermark=*/10));
        std::shared_ptr<Metrics> metrics = commit->GetCommitMetrics();
        ASSERT_TRUE(metrics);
        ASSERT_OK_AND_ASSIGN(uint64_t counter,
                             metrics->GetCounter(CommitMetrics::LAST_COMMIT_ATTEMPTS));
        ASSERT_EQ(1u, counter);
        ASSERT_OK_AND_ASSIGN(bool exist, file_system_->Exists(PathUtil::JoinPath(
                                             table_path_, "snapshot/snapshot-1")));
        ASSERT_TRUE(exist);
        ASSERT_OK_AND_ASSIGN(auto snapshot1, commit_impl->snapshot_manager_->LatestSnapshot());
        ASSERT_TRUE(snapshot1.value().Watermark());
        ASSERT_EQ(10, snapshot1.value().Watermark().value());
    }
    {
        std::vector<std::shared_ptr<CommitMessage>> msgs =
            GetCommitMessages(paimon::test::GetDataDir() +
                                  "/orc/append_09.db/append_09/commit_messages/"
                                  "commit_messages-02",
                              /*version=*/3);
        ASSERT_GT(msgs.size(), 0);
        ASSERT_OK(commit->Commit(msgs, /*commit_identifier=*/1));
        std::shared_ptr<Metrics> metrics = commit->GetCommitMetrics();
        ASSERT_TRUE(metrics);
        ASSERT_OK_AND_ASSIGN(uint64_t counter,
                             metrics->GetCounter(CommitMetrics::LAST_COMMIT_ATTEMPTS));
        ASSERT_EQ(1u, counter);
        ASSERT_OK_AND_ASSIGN(bool exist, file_system_->Exists(PathUtil::JoinPath(
                                             table_path_, "snapshot/snapshot-2")));
        ASSERT_TRUE(exist);
        ASSERT_OK_AND_ASSIGN(auto snapshot2, commit_impl->snapshot_manager_->LatestSnapshot());
        ASSERT_TRUE(snapshot2.value().Watermark());
        ASSERT_EQ(10, snapshot2.value().Watermark().value());
    }
    {
        std::vector<std::shared_ptr<CommitMessage>> msgs =
            GetCommitMessages(paimon::test::GetDataDir() +
                                  "/orc/append_09.db/append_09/commit_messages/"
                                  "commit_messages-03",
                              /*version=*/3);
        ASSERT_GT(msgs.size(), 0);
        ASSERT_OK(commit->Commit(msgs, /*commit_identifier=*/2, /*watermark=*/9));
        std::shared_ptr<Metrics> metrics = commit->GetCommitMetrics();
        ASSERT_TRUE(metrics);
        ASSERT_OK_AND_ASSIGN(uint64_t counter,
                             metrics->GetCounter(CommitMetrics::LAST_COMMIT_ATTEMPTS));
        ASSERT_EQ(1u, counter);
        ASSERT_OK_AND_ASSIGN(bool exist, file_system_->Exists(PathUtil::JoinPath(
                                             table_path_, "snapshot/snapshot-3")));
        ASSERT_TRUE(exist);
        ASSERT_OK_AND_ASSIGN(auto snapshot3, commit_impl->snapshot_manager_->LatestSnapshot());
        ASSERT_TRUE(snapshot3.value().Watermark());
        ASSERT_EQ(10, snapshot3.value().Watermark().value());
    }
}

TEST_F(FileStoreCommitImplTest, TestRollbackToAsLatest) {
    CommitContextBuilder context_builder(table_path_, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> commit_context,
                         context_builder.AddOption(Options::MANIFEST_TARGET_FILE_SIZE, "8mb")
                             .AddOption(Options::FILE_SYSTEM, "local")
                             .Finish());
    ASSERT_OK_AND_ASSIGN(auto commit, FileStoreCommit::Create(std::move(commit_context)));
    auto commit_impl = dynamic_cast<FileStoreCommitImpl*>(commit.get());
    ASSERT_TRUE(commit_impl);

    // Append three times so the latest snapshot (3) is a superset of snapshot 1.
    const std::string base_path = paimon::test::GetDataDir() +
                                  "/orc/append_09.db/append_09/commit_messages/commit_messages-0";
    for (int32_t i = 1; i <= 3; ++i) {
        std::vector<std::shared_ptr<CommitMessage>> msgs =
            GetCommitMessages(base_path + std::to_string(i), /*version=*/3);
        ASSERT_GT(msgs.size(), 0);
        ASSERT_OK(commit->Commit(msgs, /*commit_identifier=*/i));
    }

    ASSERT_OK_AND_ASSIGN(Snapshot snapshot1, commit_impl->snapshot_manager_->LoadSnapshot(1));
    ASSERT_OK_AND_ASSIGN(Snapshot snapshot3, commit_impl->snapshot_manager_->LoadSnapshot(3));
    ASSERT_OK_AND_ASSIGN(std::vector<ManifestEntry> snapshot1_entries,
                         commit_impl->ReadAddManifestEntries(snapshot1));
    ASSERT_OK_AND_ASSIGN(std::vector<ManifestEntry> snapshot3_entries,
                         commit_impl->ReadAddManifestEntries(snapshot3));

    // Roll back to snapshot 1: the delta only removes files (DELETE branch).
    ASSERT_OK_AND_ASSIGN(bool rolled_back, commit->RollbackToAsLatest(/*target_snapshot_id=*/1));
    ASSERT_TRUE(rolled_back);
    ASSERT_OK_AND_ASSIGN(bool snapshot4_exist, file_system_->Exists(PathUtil::JoinPath(
                                                   table_path_, "snapshot/snapshot-4")));
    ASSERT_TRUE(snapshot4_exist);
    ASSERT_OK_AND_ASSIGN(Snapshot snapshot4, commit_impl->snapshot_manager_->LoadSnapshot(4));
    ASSERT_EQ(snapshot4.Id(), 4);
    ASSERT_TRUE(snapshot4.GetCommitKind() == Snapshot::CommitKind::Overwrite());
    ASSERT_EQ(snapshot4.SchemaId(), snapshot1.SchemaId());
    ASSERT_EQ(snapshot4.TotalRecordCount(), snapshot1.TotalRecordCount());
    ASSERT_EQ(snapshot4.NextRowId(), std::max(snapshot3.NextRowId(), snapshot1.NextRowId()));
    ASSERT_EQ(snapshot4.IndexManifest(), snapshot1.IndexManifest());
    ASSERT_OK_AND_ASSIGN(std::vector<ManifestEntry> snapshot4_entries,
                         commit_impl->ReadAddManifestEntries(snapshot4));
    ASSERT_EQ(CollectFileNames(snapshot4_entries), CollectFileNames(snapshot1_entries));

    // Roll back forward to snapshot 3: the delta only adds files (ADD branch).
    ASSERT_OK_AND_ASSIGN(bool rolled_forward, commit->RollbackToAsLatest(/*target_snapshot_id=*/3));
    ASSERT_TRUE(rolled_forward);
    ASSERT_OK_AND_ASSIGN(Snapshot snapshot5, commit_impl->snapshot_manager_->LoadSnapshot(5));
    ASSERT_EQ(snapshot5.Id(), 5);
    ASSERT_TRUE(snapshot5.GetCommitKind() == Snapshot::CommitKind::Overwrite());
    ASSERT_EQ(snapshot5.TotalRecordCount(), snapshot3.TotalRecordCount());
    ASSERT_EQ(snapshot5.IndexManifest(), snapshot3.IndexManifest());
    ASSERT_OK_AND_ASSIGN(std::vector<ManifestEntry> snapshot5_entries,
                         commit_impl->ReadAddManifestEntries(snapshot5));
    ASSERT_EQ(CollectFileNames(snapshot5_entries), CollectFileNames(snapshot3_entries));
}

TEST_F(FileStoreCommitImplTest, TestRollbackToAsLatestThroughCatalog) {
    CommitContextBuilder base_builder(table_path_, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> base_context,
                         base_builder.AddOption(Options::FILE_SYSTEM, "local").Finish());
    ASSERT_OK_AND_ASSIGN(auto base_commit, FileStoreCommit::Create(std::move(base_context)));
    for (int32_t round = 1; round <= 2; ++round) {
        ASSERT_OK(base_commit->Commit(CommitMessagesOfRound(round), round));
    }

    const std::string latest_path = PathUtil::JoinPath(table_path_, "snapshot/snapshot-2");
    ASSERT_OK_AND_ASSIGN(Snapshot latest, Snapshot::FromPath(file_system_, latest_path));
    ASSERT_TRUE(latest.Uuid().has_value());

    auto catalog = CreateCatalog();
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreCommit> commit, CreateCatalogCommit(catalog));

    ASSERT_OK_AND_ASSIGN(bool rolled_back, commit->RollbackToAsLatest(1));
    ASSERT_TRUE(rolled_back);

    ASSERT_EQ(catalog->CommitCalls().size(), 1u);
    ASSERT_EQ(catalog->CommitCalls().front().base_snapshot_uuid, latest.Uuid());
    ASSERT_EQ(catalog->CommitCalls().front().snapshot.Id(), 3);
    ASSERT_OK_AND_ASSIGN(
        bool exist, file_system_->Exists(PathUtil::JoinPath(table_path_, "snapshot/snapshot-3")));
    ASSERT_FALSE(exist);
}

TEST_F(FileStoreCommitImplTest, TestRollbackToAsLatestHoldsALockScope) {
    CommitContextBuilder base_builder(table_path_, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> base_context,
                         base_builder.AddOption(Options::FILE_SYSTEM, "local").Finish());
    ASSERT_OK_AND_ASSIGN(auto base_commit, FileStoreCommit::Create(std::move(base_context)));
    for (int32_t round = 1; round <= 2; ++round) {
        ASSERT_OK(base_commit->Commit(CommitMessagesOfRound(round), round));
    }

    auto catalog = CreateCatalog();
    std::shared_ptr<CommitLockLog> log = InstallCommitLock(catalog.get());
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreCommit> commit, CreateCatalogCommit(catalog));
    ASSERT_OK_AND_ASSIGN(bool rolled_back, commit->RollbackToAsLatest(1));
    ASSERT_TRUE(rolled_back);
    ASSERT_EQ((std::vector<std::string>{"acquire", "check", "release"}), log->Names());
    ASSERT_GT(log->events[1].loads, log->events[0].loads);
    ASSERT_EQ(0u, log->events[1].commits);
    ASSERT_EQ(1u, log->events[2].commits);

    const std::string manifest_dir = PathUtil::JoinPath(table_path_, "manifest");
    const size_t manifest_count = CountFiles(manifest_dir);
    log->failed_checks = 1;
    Status lost = commit->RollbackToAsLatest(1).status();
    ASSERT_NOK_WITH_MSG(lost, "the commit lock was lost before publishing");
    ASSERT_NOK_WITH_MSG(lost, "the commit lease has expired");
    ASSERT_EQ(manifest_count, CountFiles(manifest_dir));
    log->failed_acquires = 1;
    ASSERT_NOK_WITH_MSG(commit->RollbackToAsLatest(1), "lock service unavailable");
    ASSERT_EQ(manifest_count, CountFiles(manifest_dir));
    ASSERT_EQ(1u, catalog->CommitCalls().size());
}

TEST_F(FileStoreCommitImplTest, TestRollbackToAsLatestNeedsTheTargetUnderTheTablePath) {
    CommitContextBuilder base_builder(table_path_, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> base_context,
                         base_builder.AddOption(Options::FILE_SYSTEM, "local").Finish());
    ASSERT_OK_AND_ASSIGN(auto base_commit, FileStoreCommit::Create(std::move(base_context)));
    for (int32_t round = 1; round <= 2; ++round) {
        ASSERT_OK(base_commit->Commit(CommitMessagesOfRound(round), round));
    }

    ASSERT_OK(file_system_->Delete(PathUtil::JoinPath(table_path_, "snapshot/snapshot-1"), false));

    auto catalog = CreateCatalog();
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreCommit> commit, CreateCatalogCommit(catalog));
    ASSERT_NOK(commit->RollbackToAsLatest(1));
    ASSERT_TRUE(catalog->CommitCalls().empty());
}

TEST_F(FileStoreCommitImplTest, TestRollbackToAsLatestNoLatestSnapshotReturnsError) {
    CommitContextBuilder context_builder(table_path_, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> commit_context,
                         context_builder.AddOption(Options::MANIFEST_TARGET_FILE_SIZE, "8mb")
                             .AddOption(Options::FILE_SYSTEM, "local")
                             .Finish());
    ASSERT_OK_AND_ASSIGN(auto commit, FileStoreCommit::Create(std::move(commit_context)));
    ASSERT_NOK_WITH_MSG(commit->RollbackToAsLatest(/*target_snapshot_id=*/1),
                        "Latest snapshot is null, can not roll back.");
}

TEST_F(FileStoreCommitImplTest, TestRollbackToAsLatestTargetNotExistReturnsError) {
    CommitContextBuilder context_builder(table_path_, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> commit_context,
                         context_builder.AddOption(Options::MANIFEST_TARGET_FILE_SIZE, "8mb")
                             .AddOption(Options::FILE_SYSTEM, "local")
                             .Finish());
    ASSERT_OK_AND_ASSIGN(auto commit, FileStoreCommit::Create(std::move(commit_context)));
    std::vector<std::shared_ptr<CommitMessage>> msgs =
        GetCommitMessages(paimon::test::GetDataDir() +
                              "/orc/append_09.db/append_09/commit_messages/commit_messages-01",
                          /*version=*/3);
    ASSERT_GT(msgs.size(), 0);
    ASSERT_OK(commit->Commit(msgs, /*commit_identifier=*/1));
    ASSERT_FALSE(commit->RollbackToAsLatest(/*target_snapshot_id=*/999).ok());
}

TEST_F(FileStoreCommitImplTest, TestRollbackToAsLatestDeletionVectorOnlyChange) {
    // Mirror Java testRollbackToAsLatestDeletionVectorChangeIsInvisibleToStreaming: when the target
    // and the latest snapshot share identical data files and differ only in the index (deletion
    // vector) manifest, the rollback produces an empty data delta and the new snapshot inherits the
    // target's index manifest.
    std::map<std::string, std::string> table_options = {{Options::FILE_FORMAT, "orc"},
                                                        {Options::FILE_SYSTEM, "local"},
                                                        {Options::BUCKET, "2"},
                                                        {Options::BUCKET_KEY, "f2"}};
    ASSERT_OK_AND_ASSIGN(auto catalog, Catalog::Create(test_root_, table_options));
    arrow::Schema typed_schema(fields_);
    ::ArrowSchema schema;
    ASSERT_TRUE(arrow::ExportSchema(typed_schema, &schema).ok());
    ASSERT_OK(catalog->CreateTable(Identifier("foo", "dv_bar"), &schema,
                                   /*partition_keys=*/{"f1"},
                                   /*primary_keys=*/{}, table_options,
                                   /*ignore_if_exists=*/false));
    std::string dv_table_path = PathUtil::JoinPath(test_root_, "foo.db/dv_bar");

    CommitContextBuilder context_builder(dv_table_path, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> commit_context,
                         context_builder.AddOption(Options::MANIFEST_TARGET_FILE_SIZE, "8mb")
                             .AddOption(Options::FILE_SYSTEM, "local")
                             .AddOption(Options::SNAPSHOT_NUM_RETAINED_MIN, "1")
                             .AddOption(Options::SNAPSHOT_NUM_RETAINED_MAX, "1")
                             .Finish());
    ASSERT_OK_AND_ASSIGN(auto commit, FileStoreCommit::Create(std::move(commit_context)));
    auto commit_impl = dynamic_cast<FileStoreCommitImpl*>(commit.get());
    ASSERT_TRUE(commit_impl);

    BinaryRow partition = BinaryRowGenerator::GenerateRow({10}, GetDefaultPool().get());

    // snapshot 1 (target): a single data file, no deletion vectors.
    std::vector<std::shared_ptr<DataFileMeta>> new_files;
    new_files.push_back(CreateAppendDataFileMeta("data-file-1", /*row_count=*/10));
    DataIncrement data_increment(std::move(new_files), {}, {});
    std::shared_ptr<CommitMessage> data_msg = std::make_shared<CommitMessageImpl>(
        partition, /*bucket=*/0, /*total_buckets=*/2, data_increment, CompactIncrement({}, {}, {}));
    ASSERT_OK(commit->Commit({data_msg}, /*commit_identifier=*/1));
    ASSERT_OK_AND_ASSIGN(Snapshot target_snapshot, commit_impl->snapshot_manager_->LoadSnapshot(1));

    // snapshot 2 (latest): a deletion-vector-only change on the same data file. The data file is
    // unchanged, only the index manifest gains a deletion vector.
    LinkedHashMap<std::string, DeletionVectorMeta> dv_ranges;
    dv_ranges.insert_or_assign("data-file-1",
                               DeletionVectorMeta(/*data_file_name=*/"data-file-1", /*offset=*/0,
                                                  /*length=*/10, /*cardinality=*/1));
    std::vector<std::shared_ptr<IndexFileMeta>> new_index_files;
    new_index_files.push_back(std::make_shared<IndexFileMeta>(
        DeletionVectorsIndexFile::DELETION_VECTORS_INDEX, "dv-index-1", /*file_size=*/100,
        /*row_count=*/1, /*dv_ranges=*/dv_ranges, /*external_path=*/std::nullopt));
    DataIncrement dv_increment({}, {}, {}, std::move(new_index_files), {});
    std::shared_ptr<CommitMessage> dv_msg = std::make_shared<CommitMessageImpl>(
        partition, /*bucket=*/0, /*total_buckets=*/2, dv_increment, CompactIncrement({}, {}, {}));
    ASSERT_OK(commit->Commit({dv_msg}, /*commit_identifier=*/2));
    ASSERT_OK_AND_ASSIGN(Snapshot latest_snapshot, commit_impl->snapshot_manager_->LoadSnapshot(2));
    ASSERT_TRUE(latest_snapshot.IndexManifest().has_value());

    // Roll back to snapshot 1: the data files are identical, so the delta carries no data change
    // and the new snapshot inherits the target's (empty) index manifest, dropping the deletion
    // vector.
    ASSERT_OK_AND_ASSIGN(bool rolled_back, commit->RollbackToAsLatest(/*target_snapshot_id=*/1));
    ASSERT_TRUE(rolled_back);
    ASSERT_OK_AND_ASSIGN(Snapshot rolled_back_snapshot,
                         commit_impl->snapshot_manager_->LoadSnapshot(3));
    ASSERT_EQ(rolled_back_snapshot.Id(), 3);
    ASSERT_TRUE(rolled_back_snapshot.GetCommitKind() == Snapshot::CommitKind::Overwrite());
    // Empty data delta: no records are added or removed by the rollback.
    ASSERT_EQ(rolled_back_snapshot.DeltaRecordCount(), 0);
    // The new snapshot points back to the target's index manifest.
    ASSERT_EQ(rolled_back_snapshot.IndexManifest(), target_snapshot.IndexManifest());
    // The surviving data files are unchanged relative to the target.
    ASSERT_OK_AND_ASSIGN(std::vector<ManifestEntry> target_entries,
                         commit_impl->ReadAddManifestEntries(target_snapshot));
    ASSERT_OK_AND_ASSIGN(std::vector<ManifestEntry> rolled_back_entries,
                         commit_impl->ReadAddManifestEntries(rolled_back_snapshot));
    ASSERT_EQ(CollectFileNames(rolled_back_entries), CollectFileNames(target_entries));
    // Index-manifest expiration is supported. Expire only after the rollback has used its target.
    ASSERT_OK_AND_ASSIGN(int32_t expired, commit->Expire());
    ASSERT_EQ(expired, 2);
    ASSERT_OK_AND_ASSIGN(std::vector<ManifestEntry> retained_entries,
                         commit_impl->ReadAddManifestEntries(rolled_back_snapshot));
    ASSERT_EQ(CollectFileNames(retained_entries), CollectFileNames(rolled_back_entries));
}

TEST_F(FileStoreCommitImplTest, TestRollbackToAsLatestConcurrentConflictReturnsFalse) {
    // When a concurrent writer wins the race for the next snapshot id, the atomic snapshot commit
    // reports failure (returns false); RollbackToAsLatest surfaces that without error and without
    // advancing the committed snapshot id. The temporary base/delta manifest lists written before
    // the failed commit are intentionally left behind, matching Java (no cleanup on this path).
    //
    // The conflict is a TOCTOU race: snapshot-2 does not exist when LatestSnapshot() resolves the
    // current latest (so it stays snapshot-1), but exists by the time RenamingSnapshotCommit checks
    // before writing. A stateful Exists() mock reproduces exactly that ordering.
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<FileSystem> fs,
                         FileSystemFactory::Get("gmock_fs", table_path_, {}));
    CommitContextBuilder context_builder(table_path_, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> commit_context,
                         context_builder.AddOption(Options::MANIFEST_TARGET_FILE_SIZE, "8mb")
                             .WithFileSystem(fs)
                             .Finish());
    ASSERT_OK_AND_ASSIGN(auto commit, FileStoreCommit::Create(std::move(commit_context)));
    auto commit_impl = dynamic_cast<FileStoreCommitImpl*>(commit.get());
    ASSERT_TRUE(commit_impl);

    std::vector<std::shared_ptr<CommitMessage>> msgs =
        GetCommitMessages(paimon::test::GetDataDir() +
                              "/orc/append_09.db/append_09/commit_messages/commit_messages-01",
                          /*version=*/3);
    ASSERT_GT(msgs.size(), 0);
    ASSERT_OK(commit->Commit(msgs, /*commit_identifier=*/1));
    ASSERT_EQ(commit_impl->last_committed_snapshot_id_, 1);

    // snapshot-2 is invisible the first time it is probed (LatestSnapshot keeps snapshot-1 as the
    // latest) and visible afterwards (RenamingSnapshotCommit sees the conflicting file).
    const std::string next_snapshot = PathUtil::JoinPath(table_path_, "snapshot/snapshot-2");
    auto* mock_fs = dynamic_cast<GmockFileSystem*>(fs.get());
    ASSERT_TRUE(mock_fs);
    EXPECT_CALL(*mock_fs, Exists(testing::_))
        .Times(testing::AnyNumber())
        .WillRepeatedly(testing::Invoke(
            [mock_fs](const std::string& path) { return mock_fs->LocalFileSystem::Exists(path); }));
    EXPECT_CALL(*mock_fs, Exists(testing::StrEq(next_snapshot)))
        .WillOnce(testing::Return(Result<bool>(false)))
        .WillRepeatedly(testing::Return(Result<bool>(true)));

    const std::string manifest_dir = PathUtil::JoinPath(table_path_, "manifest");
    const size_t manifest_count_before = CountFiles(manifest_dir);

    ASSERT_OK_AND_ASSIGN(bool rolled_back, commit->RollbackToAsLatest(/*target_snapshot_id=*/1));
    ASSERT_FALSE(rolled_back);
    // The committed snapshot id must not advance on the failed rollback.
    ASSERT_EQ(commit_impl->last_committed_snapshot_id_, 1);
    // The temporary base/delta manifest lists are leaked (not cleaned up) on the failure path.
    ASSERT_GT(CountFiles(manifest_dir), manifest_count_before);
}

TEST_F(FileStoreCommitImplTest, TestCommitAndOverwriteWithNoPartitionKey) {
    CommitContextBuilder context_builder(table_path_, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> commit_context,
                         context_builder.AddOption(Options::MANIFEST_TARGET_FILE_SIZE, "8mb")
                             .AddOption(Options::FILE_SYSTEM, "local")
                             .Finish());
    ASSERT_OK_AND_ASSIGN(auto commit, FileStoreCommit::Create(std::move(commit_context)));
    {
        std::vector<std::shared_ptr<CommitMessage>> msgs =
            GetCommitMessages(paimon::test::GetDataDir() +
                                  "/orc/append_09.db/append_09/commit_messages/"
                                  "commit_messages-01",
                              /*version=*/3);
        ASSERT_GT(msgs.size(), 0);
        ASSERT_OK(commit->Commit(msgs, 1));
        std::shared_ptr<Metrics> metrics = commit->GetCommitMetrics();
        ASSERT_TRUE(metrics);
        ASSERT_OK_AND_ASSIGN(uint64_t counter,
                             metrics->GetCounter(CommitMetrics::LAST_COMMIT_ATTEMPTS));
        ASSERT_EQ(1u, counter);
        ASSERT_OK_AND_ASSIGN(bool exist, file_system_->Exists(PathUtil::JoinPath(
                                             table_path_, "snapshot/snapshot-1")));
        ASSERT_TRUE(exist);
    }
    {
        std::vector<std::shared_ptr<CommitMessage>> msgs =
            GetCommitMessages(paimon::test::GetDataDir() +
                                  "/orc/append_09.db/append_09/commit_messages/"
                                  "commit_messages-02",
                              /*version=*/3);
        ASSERT_GT(msgs.size(), 0);
        auto commit_impl = std::dynamic_pointer_cast<FileStoreCommitImpl>(
            std::shared_ptr<FileStoreCommit>(std::move(commit)));
        ASSERT_OK(commit_impl->Overwrite({}, msgs, 2));
        std::shared_ptr<Metrics> metrics = commit_impl->GetCommitMetrics();
        ASSERT_TRUE(metrics);
        ASSERT_OK_AND_ASSIGN(uint64_t counter,
                             metrics->GetCounter(CommitMetrics::LAST_COMMIT_ATTEMPTS));
        ASSERT_EQ(1u, counter);
        ASSERT_OK_AND_ASSIGN(bool exist, file_system_->Exists(PathUtil::JoinPath(
                                             table_path_, "snapshot/snapshot-2")));
        ASSERT_TRUE(exist);
    }
}

TEST_F(FileStoreCommitImplTest, TestCommitSuccessAfterIOException) {
    CommitContextBuilder context_builder(table_path_, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> commit_context,
                         context_builder.AddOption(Options::MANIFEST_TARGET_FILE_SIZE, "8mb")
                             .AddOption(Options::FILE_SYSTEM, "local")
                             .Finish());
    ASSERT_OK_AND_ASSIGN(auto commit, FileStoreCommit::Create(std::move(commit_context)));

    std::vector<std::shared_ptr<CommitMessage>> msgs =
        GetCommitMessages(paimon::test::GetDataDir() +
                              "/orc/append_09.db/append_09/commit_messages/"
                              "commit_messages-01",
                          /*version=*/3);
    ASSERT_GT(msgs.size(), 0);
    ASSERT_OK(commit->Commit(msgs));
    std::shared_ptr<Metrics> metrics = commit->GetCommitMetrics();
    ASSERT_TRUE(metrics);
    ASSERT_OK_AND_ASSIGN(uint64_t counter,
                         metrics->GetCounter(CommitMetrics::LAST_COMMIT_ATTEMPTS));
    ASSERT_EQ(1u, counter);
    ASSERT_OK_AND_ASSIGN(
        bool exist, file_system_->Exists(PathUtil::JoinPath(table_path_, "snapshot/snapshot-1")));
    ASSERT_TRUE(exist);

    bool scanned_all_io_hook = false;
    auto io_hook = IOHook::GetInstance();
    for (size_t i = 0; i < 300; i++) {
        ScopeGuard guard([&io_hook]() { io_hook->Clear(); });
        io_hook->Reset(i, IOHook::Mode::RETURN_ERROR);
        auto status = commit->Commit(msgs);
        io_hook->Clear();
        ASSERT_OK_AND_ASSIGN(bool exist2, file_system_->Exists(PathUtil::JoinPath(
                                              table_path_, "snapshot/snapshot-2")));
        // termination conditions:
        // 1. hit IOHook in commit hint, at this point, the snapshot is already committed
        // 2. snapshot file exists, which means atomic store succeeded even if a later IO failed
        if (HitIOHookInCommitHint(status) || exist2) {
            scanned_all_io_hook = true;
            ASSERT_TRUE(exist2);
            break;
        }
        // For some IO-hook positions, retries may be exhausted and return a generic non-IOHook
        // status while the snapshot is still not committed. Keep scanning next positions.
        if (!HitIOHook(status)) {
            continue;
        }
        ASSERT_FALSE(exist2);
        std::vector<int64_t> actual_snapshots;
        ASSERT_OK(
            FileUtils::ListVersionedFiles(file_system_, PathUtil::JoinPath(table_path_, "snapshot"),
                                          SnapshotManager::SNAPSHOT_PREFIX, &actual_snapshots));
        std::vector<int64_t> expected_snapshots = {1};
        ASSERT_EQ(actual_snapshots, expected_snapshots);
    }
    ASSERT_TRUE(scanned_all_io_hook);
}

TEST_F(FileStoreCommitImplTest, TestCleanUpTmpManifests) {
    CommitContextBuilder context_builder(table_path_, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> commit_context,
                         context_builder.AddOption(Options::MANIFEST_TARGET_FILE_SIZE, "8mb")
                             .AddOption(Options::FILE_SYSTEM, "local")
                             .Finish());

    ASSERT_OK_AND_ASSIGN(auto commit, FileStoreCommit::Create(std::move(commit_context)));

    {
        std::vector<std::shared_ptr<CommitMessage>> msgs =
            GetCommitMessages(paimon::test::GetDataDir() +
                                  "/orc/append_09.db/append_09/commit_messages/"
                                  "commit_messages-01",
                              /*version=*/3);
        ASSERT_GT(msgs.size(), 0);
        ASSERT_OK(commit->Commit(msgs));
        std::shared_ptr<Metrics> metrics = commit->GetCommitMetrics();
        ASSERT_TRUE(metrics);
        ASSERT_OK_AND_ASSIGN(uint64_t counter,
                             metrics->GetCounter(CommitMetrics::LAST_COMMIT_ATTEMPTS));
        ASSERT_EQ(1u, counter);
        ASSERT_OK_AND_ASSIGN(bool exist, file_system_->Exists(PathUtil::JoinPath(
                                             table_path_, "snapshot/snapshot-1")));
        ASSERT_TRUE(exist);
    }
    {
        std::vector<std::shared_ptr<CommitMessage>> msgs =
            GetCommitMessages(paimon::test::GetDataDir() +
                                  "/orc/append_09.db/append_09/commit_messages/"
                                  "commit_messages-02",
                              /*version=*/3);
        ASSERT_GT(msgs.size(), 0);
        ASSERT_OK(commit->Commit(msgs));
        std::shared_ptr<Metrics> metrics = commit->GetCommitMetrics();
        ASSERT_TRUE(metrics);
        ASSERT_OK_AND_ASSIGN(uint64_t counter,
                             metrics->GetCounter(CommitMetrics::LAST_COMMIT_ATTEMPTS));
        ASSERT_EQ(1u, counter);
        ASSERT_OK_AND_ASSIGN(bool exist, file_system_->Exists(PathUtil::JoinPath(
                                             table_path_, "snapshot/snapshot-2")));
        ASSERT_TRUE(exist);
    }
    {
        // commit index
        std::vector<std::shared_ptr<IndexFileMeta>> new_index_files;
        new_index_files.push_back(std::make_shared<IndexFileMeta>(
            "bitmap", "bitmap-global-index-567ff117-68a0-436d-a270-dc8f6e403d06.index", 100, 5,
            /*dv_ranges=*/std::nullopt,
            /*external_path=*/std::nullopt, std::nullopt));
        DataIncrement data_increment({}, {}, {}, std::move(new_index_files), {});
        std::shared_ptr<CommitMessage> msgs = std::make_shared<CommitMessageImpl>(
            BinaryRowGenerator::GenerateRow({10}, GetDefaultPool().get()), /*bucket=*/0,
            /*total_bucket=*/2, data_increment, CompactIncrement({}, {}, {}));
        ASSERT_OK(commit->Commit({msgs}));
        std::shared_ptr<Metrics> metrics = commit->GetCommitMetrics();
        ASSERT_TRUE(metrics);
        ASSERT_OK_AND_ASSIGN(uint64_t counter,
                             metrics->GetCounter(CommitMetrics::LAST_COMMIT_ATTEMPTS));
        ASSERT_EQ(1u, counter);
        ASSERT_OK_AND_ASSIGN(bool exist, file_system_->Exists(PathUtil::JoinPath(
                                             table_path_, "snapshot/snapshot-3")));
        ASSERT_TRUE(exist);
    }
    auto commit_impl = dynamic_cast<FileStoreCommitImpl*>(commit.get());
    ASSERT_OK_AND_ASSIGN(std::optional<Snapshot> snapshot,
                         commit_impl->snapshot_manager_->LatestSnapshot());

    std::vector<ManifestFileMeta> previous_manifests;
    ASSERT_OK(
        commit_impl->manifest_list_->ReadDataManifests(snapshot.value(), &previous_manifests));
    auto index_manifest = snapshot.value().IndexManifest();

    bool exist = false;
    ASSERT_OK_AND_ASSIGN(exist,
                         file_system_->Exists(PathUtil::JoinPath(
                             table_path_, "manifest/" + snapshot.value().BaseManifestList())));
    ASSERT_TRUE(exist);
    ASSERT_OK_AND_ASSIGN(exist,
                         file_system_->Exists(PathUtil::JoinPath(
                             table_path_, "manifest/" + snapshot.value().DeltaManifestList())));
    ASSERT_TRUE(exist);
    ASSERT_OK_AND_ASSIGN(exist, file_system_->Exists(PathUtil::JoinPath(
                                    table_path_, "manifest/" + index_manifest.value())));
    ASSERT_TRUE(exist);

    commit_impl->CleanUpTmpManifests(
        snapshot.value().BaseManifestList(), snapshot.value().DeltaManifestList(),
        /*changelog_list_name=*/std::string(), previous_manifests, previous_manifests,
        /*old_index_manifest=*/std::nullopt, /*new_index_manifest=*/index_manifest);
    for (const auto& manifest : previous_manifests) {
        ASSERT_OK_AND_ASSIGN(exist, file_system_->Exists(PathUtil::JoinPath(
                                        table_path_, "manifest/" + manifest.FileName())));
        ASSERT_TRUE(exist);
    }
    ASSERT_OK_AND_ASSIGN(exist,
                         file_system_->Exists(PathUtil::JoinPath(
                             table_path_, "manifest/" + snapshot.value().BaseManifestList())));
    ASSERT_FALSE(exist);
    ASSERT_OK_AND_ASSIGN(exist,
                         file_system_->Exists(PathUtil::JoinPath(
                             table_path_, "manifest/" + snapshot.value().DeltaManifestList())));
    ASSERT_FALSE(exist);
    ASSERT_OK_AND_ASSIGN(exist, file_system_->Exists(PathUtil::JoinPath(
                                    table_path_, "manifest/" + index_manifest.value())));
    ASSERT_FALSE(exist);
    commit_impl->CleanUpTmpManifests(
        snapshot.value().BaseManifestList(), snapshot.value().DeltaManifestList(),
        /*changelog_list_name=*/std::string(), /*old_metas=*/{},
        /*new_metas=*/previous_manifests, /*old_index_manifest=*/std::nullopt,
        /*new_index_manifest=*/std::nullopt);
    for (const auto& manifest : previous_manifests) {
        ASSERT_OK_AND_ASSIGN(exist, file_system_->Exists(PathUtil::JoinPath(
                                        table_path_, "manifest/" + manifest.FileName())));
        ASSERT_FALSE(exist);
    }
}

TEST_F(FileStoreCommitImplTest, TestCommitWithIgnoreEmptyCommit) {
    CommitContextBuilder context_builder(table_path_, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> commit_context,
                         context_builder.AddOption(Options::MANIFEST_TARGET_FILE_SIZE, "8mb")
                             .AddOption(Options::FILE_SYSTEM, "local")
                             .IgnoreEmptyCommit(true)
                             .Finish());

    ASSERT_OK_AND_ASSIGN(auto commit, FileStoreCommit::Create(std::move(commit_context)));
    std::vector<std::shared_ptr<CommitMessage>> msgs;
    ASSERT_OK(commit->Commit(msgs));
    std::shared_ptr<Metrics> metrics = commit->GetCommitMetrics();
    ASSERT_TRUE(metrics);
    ASSERT_OK_AND_ASSIGN(uint64_t counter,
                         metrics->GetCounter(CommitMetrics::LAST_COMMIT_ATTEMPTS));
    ASSERT_EQ(0u, counter);
}

TEST_F(FileStoreCommitImplTest, TestTryOverwrite) {
    CommitContextBuilder context_builder(table_path_, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> commit_context,
                         context_builder.AddOption(Options::MANIFEST_TARGET_FILE_SIZE, "8mb")
                             .AddOption(Options::FILE_SYSTEM, "local")
                             .IgnoreEmptyCommit(true)
                             .Finish());

    ASSERT_OK_AND_ASSIGN(auto commit, FileStoreCommit::Create(std::move(commit_context)));
    std::vector<std::shared_ptr<CommitMessage>> msgs =
        GetCommitMessages(paimon::test::GetDataDir() +
                              "/orc/append_09.db/append_09/commit_messages/"
                              "commit_messages-01",
                          /*version=*/3);
    ASSERT_OK(commit->Commit(msgs, /*commit_identifier=*/0));
    std::shared_ptr<Metrics> metrics = commit->GetCommitMetrics();
    ASSERT_TRUE(metrics);
    ASSERT_OK_AND_ASSIGN(uint64_t counter,
                         metrics->GetCounter(CommitMetrics::LAST_COMMIT_ATTEMPTS));
    ASSERT_EQ(1u, counter);
    auto commit_impl = dynamic_cast<FileStoreCommitImpl*>(commit.get());
    ASSERT_TRUE(commit_impl);
    std::vector<ManifestEntry> changes;
    changes.push_back(CreateManifestEntry("new_file_1", FileKind::Add()));
    std::vector<std::map<std::string, std::string>> partitions = {{{"f1", "10"}}, {{"f1", "20"}}};
    ASSERT_OK(commit_impl->TryOverwrite(partitions, changes, /*index_entries=*/{},
                                        /*commit_identifier=*/1, std::nullopt,
                                        /*properties=*/{}));
}

TEST_F(FileStoreCommitImplTest, TestTryOverwriteFromNothing) {
    CommitContextBuilder context_builder(table_path_, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> commit_context,
                         context_builder.AddOption(Options::MANIFEST_TARGET_FILE_SIZE, "8mb")
                             .AddOption(Options::FILE_SYSTEM, "local")
                             .IgnoreEmptyCommit(true)
                             .Finish());

    ASSERT_OK_AND_ASSIGN(auto commit, FileStoreCommit::Create(std::move(commit_context)));
    auto commit_impl = dynamic_cast<FileStoreCommitImpl*>(commit.get());
    ASSERT_TRUE(commit_impl);
    std::vector<ManifestEntry> changes;
    changes.push_back(CreateManifestEntry("new_file_1", FileKind::Add()));
    std::vector<std::map<std::string, std::string>> partitions = {{{"f1", "10"}}, {{"f1", "20"}}};
    ASSERT_OK(commit_impl->TryOverwrite(partitions, changes, /*index_entries=*/{},
                                        /*commit_identifier=*/0, std::nullopt,
                                        /*properties=*/{}));
    ASSERT_OK_AND_ASSIGN(auto snapshot1, commit_impl->snapshot_manager_->LatestSnapshot());
    ASSERT_OK_AND_ASSIGN(auto entries1, commit_impl->GetAllFiles(snapshot1.value(), {}));
    ASSERT_EQ(1u, entries1.size());
    ASSERT_EQ("new_file_1", entries1[0].FileName());
    ASSERT_EQ(FileKind::Add(), entries1[0].Kind());
    std::vector<ManifestEntry> changes2;
    changes2.push_back(CreateManifestEntry("new_file_2", FileKind::Add()));
    ASSERT_OK(commit_impl->TryOverwrite(partitions, changes2, /*index_entries=*/{},
                                        /*commit_identifier=*/1, std::nullopt,
                                        /*properties=*/{}));
    ASSERT_OK_AND_ASSIGN(auto snapshot2, commit_impl->snapshot_manager_->LatestSnapshot());
    ASSERT_OK_AND_ASSIGN(auto entries2, commit_impl->GetAllFiles(snapshot2.value(), {}));
    ASSERT_EQ(1u, entries2.size());
    ASSERT_EQ("new_file_2", entries2[0].FileName());
    ASSERT_EQ(FileKind::Add(), entries2[0].Kind());
}

TEST_F(FileStoreCommitImplTest, TestTryOverwriteWithProperties) {
    CommitContextBuilder context_builder(table_path_, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> commit_context,
                         context_builder.AddOption(Options::MANIFEST_TARGET_FILE_SIZE, "8mb")
                             .AddOption(Options::FILE_SYSTEM, "local")
                             .IgnoreEmptyCommit(true)
                             .Finish());

    ASSERT_OK_AND_ASSIGN(auto commit, FileStoreCommit::Create(std::move(commit_context)));
    auto commit_impl = dynamic_cast<FileStoreCommitImpl*>(commit.get());
    ASSERT_TRUE(commit_impl);

    std::vector<ManifestEntry> changes;
    changes.push_back(CreateManifestEntry("new_file_with_properties", FileKind::Add()));
    std::vector<std::map<std::string, std::string>> partitions = {{{"f1", "10"}}};
    std::map<std::string, std::string> properties = {{"overwrite-prop", "v1"}};
    ASSERT_OK(commit_impl->TryOverwrite(partitions, changes, /*index_entries=*/{},
                                        /*commit_identifier=*/0, std::nullopt, properties));

    ASSERT_OK_AND_ASSIGN(auto snapshot, commit_impl->snapshot_manager_->LatestSnapshot());
    ASSERT_TRUE(snapshot.has_value());
    ASSERT_TRUE(snapshot->Properties().has_value());
    auto iter = snapshot->Properties()->find("overwrite-prop");
    ASSERT_TRUE(iter != snapshot->Properties()->end());
    ASSERT_EQ("v1", iter->second);
}

TEST_F(FileStoreCommitImplTest, TestTryOverwriteThenCommit) {
    CommitContextBuilder context_builder(table_path_, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> commit_context,
                         context_builder.AddOption(Options::MANIFEST_TARGET_FILE_SIZE, "8mb")
                             .AddOption(Options::FILE_SYSTEM, "local")
                             .IgnoreEmptyCommit(true)
                             .Finish());

    ASSERT_OK_AND_ASSIGN(auto commit, FileStoreCommit::Create(std::move(commit_context)));
    auto commit_impl = dynamic_cast<FileStoreCommitImpl*>(commit.get());
    ASSERT_TRUE(commit_impl);
    std::vector<ManifestEntry> changes;
    changes.push_back(CreateManifestEntry("new_file_1", FileKind::Add()));
    std::vector<std::map<std::string, std::string>> partitions = {{{"f1", "10"}}, {{"f1", "20"}}};
    ASSERT_OK(commit_impl->TryOverwrite(partitions, changes, /*index_entries=*/{},
                                        /*commit_identifier=*/0, std::nullopt,
                                        /*properties=*/{}));
    std::vector<std::shared_ptr<CommitMessage>> msgs =
        GetCommitMessages(paimon::test::GetDataDir() +
                              "/orc/append_09.db/append_09/commit_messages/"
                              "commit_messages-01",
                          /*version=*/3);
    ASSERT_OK(commit->Commit(msgs, /*commit_identifier=*/1));
    std::shared_ptr<Metrics> metrics = commit->GetCommitMetrics();
    ASSERT_TRUE(metrics);

    ASSERT_OK_AND_ASSIGN(auto snapshot1, commit_impl->snapshot_manager_->LatestSnapshot());
    ASSERT_OK_AND_ASSIGN(auto entries1, commit_impl->GetAllFiles(snapshot1.value(), {}));
    ASSERT_EQ(4u, entries1.size());
    std::set<std::string> file_names = CollectFileNames(entries1);
    ASSERT_TRUE(IsStringInSet(file_names, "new_file_1"));
    ASSERT_TRUE(IsStringInSet(file_names, "data-51a45441-6037-4af3-b67b-5cefd75dc6f2-0.orc"));
    ASSERT_TRUE(IsStringInSet(file_names, "data-6828284c-e707-49b5-af6b-69be79af120c-0.orc"));
    ASSERT_TRUE(IsStringInSet(file_names, "data-8dc7f04c-3c98-48b2-9d56-834d746c4a40-0.orc"));

    ASSERT_OK_AND_ASSIGN(uint64_t counter,
                         metrics->GetCounter(CommitMetrics::LAST_COMMIT_ATTEMPTS));
    ASSERT_EQ(1u, counter);

    std::vector<ManifestEntry> changes2;
    changes2.push_back(CreateManifestEntry("new_file_2", FileKind::Add()));
    ASSERT_OK(commit_impl->TryOverwrite(partitions, changes2, /*index_entries=*/{},
                                        /*commit_identifier=*/2, std::nullopt,
                                        /*properties=*/{}));
    ASSERT_OK_AND_ASSIGN(auto snapshot2, commit_impl->snapshot_manager_->LatestSnapshot());
    ASSERT_OK_AND_ASSIGN(auto entries2, commit_impl->GetAllFiles(snapshot2.value(), {}));
    ASSERT_EQ(1u, entries2.size());
    ASSERT_EQ("new_file_2", entries2[0].FileName());
    ASSERT_EQ(FileKind::Add(), entries2[0].Kind());
}

class FileStoreRollbackExpireTest
    : public FileStoreCommitImplTest,
      public ::testing::WithParamInterface<std::tuple<bool, int32_t>> {};

TEST_P(FileStoreRollbackExpireTest, TestRetainedRollbackKeepsRestoredFiles) {
    const auto [use_catalog, commits_after_rollback] = GetParam();
    auto catalog = CreateCatalog();
    if (use_catalog) {
        catalog->CheckBaseSnapshotUuid();
        PublishAcceptedSnapshots(catalog);
    } else {
        catalog->SetSupportsVersionManagement(false);
    }
    CatalogCommitSpec spec;
    spec.catalog = catalog;
    spec.options = {{Options::SNAPSHOT_NUM_RETAINED_MIN, "2"},
                    {Options::SNAPSHOT_NUM_RETAINED_MAX, "2"}};
    ASSERT_OK_AND_ASSIGN(auto commit, CreateCatalogCommit(spec));
    ASSERT_OK(PrepareFirstCommitMessageFiles());
    ASSERT_OK(commit->Commit(CommitMessagesOfRound(1), 0));
    ASSERT_OK(commit->DropPartition({{{"f1", "10"}}}, 1));
    ASSERT_OK(commit->DropPartition({{{"f1", "20"}}}, 2));
    ASSERT_OK_AND_ASSIGN(bool rolled_back, commit->RollbackToAsLatest(1));
    ASSERT_TRUE(rolled_back);
    for (int32_t i = 0; i < commits_after_rollback; ++i) {
        ASSERT_OK(commit->Commit(CommitMessagesOfRound(i + 2), i + 3));
    }

    SnapshotManager manager(file_system_, table_path_);
    ASSERT_OK(manager.CommitEarliestHint(1));
    ASSERT_OK(manager.CommitLatestHint(4 + commits_after_rollback));
    ASSERT_OK_AND_ASSIGN(int32_t expired_count, commit->Expire());
    ASSERT_EQ(expired_count, 2 + commits_after_rollback);
    const std::string restored_data_path =
        table_path_ + "/f1=10/bucket-0/data-51a45441-6037-4af3-b67b-5cefd75dc6f2-0.orc";
    ASSERT_OK_AND_ASSIGN(bool exists, file_system_->Exists(restored_data_path));
    ASSERT_TRUE(exists);

    // Once no retained snapshot references the restored file, it can be deleted normally.
    ASSERT_OK(commit->DropPartition({{{"f1", "10"}}}, 10));
    ASSERT_OK(commit->DropPartition({{{"f1", "20"}}}, 11));
    ASSERT_OK(manager.CommitLatestHint(6 + commits_after_rollback));
    ASSERT_OK_AND_ASSIGN(expired_count, commit->Expire());
    ASSERT_EQ(expired_count, 2);
    ASSERT_OK_AND_ASSIGN(exists, file_system_->Exists(restored_data_path));
    ASSERT_FALSE(exists);
}

INSTANTIATE_TEST_SUITE_P(RollbackPosition, FileStoreRollbackExpireTest,
                         ::testing::Combine(::testing::Bool(), ::testing::Values(0, 1, 2)),
                         [](const ::testing::TestParamInfo<std::tuple<bool, int32_t>>& info) {
                             return fmt::format("{}_{}",
                                                std::get<0>(info.param) ? "Catalog" : "FileSystem",
                                                std::get<1>(info.param));
                         });

TEST_F(FileStoreCommitImplTest, TestCatalogExpireWaitsForRollbackPublication) {
    auto catalog = CreateCatalog();
    catalog->CheckBaseSnapshotUuid();
    PublishAcceptedSnapshots(catalog);
    CatalogCommitSpec spec;
    spec.catalog = catalog;
    spec.options = {{Options::SNAPSHOT_NUM_RETAINED_MIN, "2"},
                    {Options::SNAPSHOT_NUM_RETAINED_MAX, "2"}};
    ASSERT_OK_AND_ASSIGN(auto commit, CreateCatalogCommit(spec));
    ASSERT_OK(PrepareFirstCommitMessageFiles());
    ASSERT_OK(commit->Commit(CommitMessagesOfRound(1), 0));
    ASSERT_OK(commit->DropPartition({{{"f1", "10"}}}, 1));
    ASSERT_OK(commit->DropPartition({{{"f1", "20"}}}, 2));

    SnapshotManager manager(file_system_, table_path_);
    ASSERT_OK(manager.CommitEarliestHint(1));
    ASSERT_OK(manager.CommitLatestHint(3));
    catalog->SetOnCommit({});
    ASSERT_OK_AND_ASSIGN(bool rolled_back, commit->RollbackToAsLatest(1));
    ASSERT_TRUE(rolled_back);
    ASSERT_EQ(catalog->AcceptedSnapshots().size(), 4u);
    ASSERT_OK_AND_ASSIGN(bool exists, manager.SnapshotExists(4));
    ASSERT_FALSE(exists);
    const std::string restored_data_path =
        table_path_ + "/f1=10/bucket-0/data-51a45441-6037-4af3-b67b-5cefd75dc6f2-0.orc";
    ASSERT_OK_AND_ASSIGN(int32_t expired_count, commit->Expire());
    ASSERT_EQ(expired_count, 0);
    ASSERT_OK_AND_ASSIGN(exists, manager.SnapshotExists(1));
    ASSERT_TRUE(exists);
    ASSERT_OK_AND_ASSIGN(exists, file_system_->Exists(restored_data_path));
    ASSERT_TRUE(exists);

    for (const Status& status : {Status::IOError("catalog unavailable"),
                                 Status::NotImplemented("snapshot loading unsupported")}) {
        SCOPED_TRACE(status.ToString());
        catalog->SetLoadSnapshotStatus(status);
        ASSERT_NOK(commit->Expire());
        ASSERT_OK_AND_ASSIGN(exists, file_system_->Exists(restored_data_path));
        ASSERT_TRUE(exists);
        ASSERT_OK_AND_ASSIGN(exists, manager.SnapshotExists(1));
        ASSERT_TRUE(exists);
    }
    catalog->SetLoadSnapshotStatus(Status::OK());

    // Matching IDs alone do not prove that the catalog snapshot has been published.
    ASSERT_OK_AND_ASSIGN(std::string different_snapshot_json,
                         BuildTestSnapshot(4, "other-uuid").ToJsonString());
    ASSERT_OK(file_system_->AtomicStore(manager.SnapshotPath(4), different_snapshot_json));
    ASSERT_OK(manager.CommitLatestHint(4));
    ASSERT_OK_AND_ASSIGN(expired_count, commit->Expire());
    ASSERT_EQ(expired_count, 0);
    ASSERT_OK_AND_ASSIGN(exists, file_system_->Exists(restored_data_path));
    ASSERT_TRUE(exists);
    std::string earliest_hint;
    ASSERT_OK(file_system_->ReadFile(table_path_ + "/snapshot/EARLIEST", &earliest_hint));
    ASSERT_EQ(earliest_hint, "1");

    ASSERT_OK_AND_ASSIGN(std::string snapshot_json,
                         catalog->AcceptedSnapshots().back().ToJsonString());
    ASSERT_OK(file_system_->Delete(manager.SnapshotPath(4), false));
    ASSERT_OK(file_system_->AtomicStore(manager.SnapshotPath(4), snapshot_json));
    ASSERT_OK_AND_ASSIGN(expired_count, commit->Expire());
    ASSERT_EQ(expired_count, 2);
    ASSERT_OK_AND_ASSIGN(exists, file_system_->Exists(restored_data_path));
    ASSERT_TRUE(exists);
    ASSERT_OK(file_system_->ReadFile(table_path_ + "/snapshot/EARLIEST", &earliest_hint));
    ASSERT_EQ(earliest_hint, "3");
}

TEST_F(FileStoreCommitImplTest, TestCatalogExpireUsesPublishedSnapshots) {
    auto catalog = CreateCatalog();
    catalog->CheckBaseSnapshotUuid();
    PublishAcceptedSnapshots(catalog);
    CatalogCommitSpec spec;
    spec.catalog = catalog;
    spec.options = {{Options::SNAPSHOT_NUM_RETAINED_MIN, "2"},
                    {Options::SNAPSHOT_NUM_RETAINED_MAX, "2"}};
    ASSERT_OK_AND_ASSIGN(auto commit, CreateCatalogCommit(spec));
    ASSERT_OK(PrepareFirstCommitMessageFiles());
    ASSERT_OK(commit->Commit(CommitMessagesOfRound(1), 0));
    ASSERT_OK(commit->DropPartition({{{"f1", "10"}}}, 1));
    catalog->SetOnCommit({});
    ASSERT_OK(commit->DropPartition({{{"f1", "20"}}}, 2));
    ASSERT_EQ(catalog->AcceptedSnapshots().size(), 3u);

    SnapshotManager manager(file_system_, table_path_);
    ASSERT_OK(manager.CommitEarliestHint(1));
    ASSERT_OK(manager.CommitLatestHint(2));
    const std::string expired_data_path =
        table_path_ + "/f1=10/bucket-0/data-51a45441-6037-4af3-b67b-5cefd75dc6f2-0.orc";
    const std::string retained_data_path =
        table_path_ + "/f1=20/bucket-0/data-8dc7f04c-3c98-48b2-9d56-834d746c4a40-0.orc";
    catalog->SetLoadSnapshotStatus(Status::IOError("catalog unavailable"));
    ASSERT_OK_AND_ASSIGN(int32_t expired_count, commit->Expire());
    ASSERT_EQ(expired_count, 0);
    for (int64_t snapshot_id : {1, 2}) {
        ASSERT_OK_AND_ASSIGN(bool exists, manager.SnapshotExists(snapshot_id));
        ASSERT_TRUE(exists);
    }
    ASSERT_OK_AND_ASSIGN(bool exists, manager.SnapshotExists(3));
    ASSERT_FALSE(exists);
    ASSERT_OK_AND_ASSIGN(exists, file_system_->Exists(expired_data_path));
    ASSERT_TRUE(exists);
    ASSERT_OK_AND_ASSIGN(exists, file_system_->Exists(retained_data_path));
    ASSERT_TRUE(exists);
    std::string earliest_hint;
    ASSERT_OK(file_system_->ReadFile(table_path_ + "/snapshot/EARLIEST", &earliest_hint));
    ASSERT_EQ(earliest_hint, "1");
    ASSERT_OK_AND_ASSIGN(std::optional<int64_t> latest_id, manager.LatestSnapshotId());
    ASSERT_EQ(latest_id, std::optional<int64_t>(2));

    ASSERT_OK_AND_ASSIGN(std::string snapshot_json,
                         catalog->AcceptedSnapshots().back().ToJsonString());
    ASSERT_OK(file_system_->AtomicStore(manager.SnapshotPath(3), snapshot_json));
    ASSERT_OK(manager.CommitLatestHint(3));
    ASSERT_NOK_WITH_MSG(commit->Expire(), "catalog unavailable");
    ASSERT_OK_AND_ASSIGN(exists, manager.SnapshotExists(1));
    ASSERT_TRUE(exists);
    ASSERT_OK_AND_ASSIGN(exists, file_system_->Exists(expired_data_path));
    ASSERT_TRUE(exists);
    ASSERT_OK(file_system_->ReadFile(table_path_ + "/snapshot/EARLIEST", &earliest_hint));
    ASSERT_EQ(earliest_hint, "1");

    catalog->SetLoadSnapshotStatus(Status::OK());
    ASSERT_OK_AND_ASSIGN(expired_count, commit->Expire());
    ASSERT_EQ(expired_count, 1);
    ASSERT_OK_AND_ASSIGN(exists, manager.SnapshotExists(1));
    ASSERT_FALSE(exists);
    for (int64_t snapshot_id : {2, 3}) {
        ASSERT_OK_AND_ASSIGN(exists, manager.SnapshotExists(snapshot_id));
        ASSERT_TRUE(exists);
    }
    ASSERT_OK_AND_ASSIGN(exists, file_system_->Exists(expired_data_path));
    ASSERT_FALSE(exists);
    ASSERT_OK_AND_ASSIGN(exists, file_system_->Exists(retained_data_path));
    ASSERT_TRUE(exists);
    ASSERT_OK(file_system_->ReadFile(table_path_ + "/snapshot/EARLIEST", &earliest_hint));
    ASSERT_EQ(earliest_hint, "2");
    ASSERT_EQ(catalog->AcceptedSnapshots().size(), 3u);
    ASSERT_OK_AND_ASSIGN(expired_count, commit->Expire());
    ASSERT_EQ(expired_count, 0);
}

TEST_F(FileStoreCommitImplTest, TestCatalogExpireValidatesRetainedMetadataBeforeDeletingFiles) {
    auto catalog = CreateCatalog();
    catalog->CheckBaseSnapshotUuid();
    PublishAcceptedSnapshots(catalog);
    CatalogCommitSpec spec;
    spec.catalog = catalog;
    spec.options = {{Options::SNAPSHOT_NUM_RETAINED_MIN, "2"},
                    {Options::SNAPSHOT_NUM_RETAINED_MAX, "2"}};
    ASSERT_OK_AND_ASSIGN(auto commit, CreateCatalogCommit(spec));
    ASSERT_OK(PrepareFirstCommitMessageFiles());
    ASSERT_OK(commit->Commit(CommitMessagesOfRound(1), 0));
    ASSERT_OK(commit->DropPartition({{{"f1", "10"}}}, 1));
    ASSERT_OK(commit->DropPartition({{{"f1", "20"}}}, 2));
    ASSERT_OK(commit->Commit(CommitMessagesOfRound(2), 3));
    ASSERT_EQ(catalog->AcceptedSnapshots().size(), 4u);

    SnapshotManager manager(file_system_, table_path_);
    ASSERT_OK(manager.CommitEarliestHint(1));
    ASSERT_OK(manager.CommitLatestHint(4));
    ASSERT_OK_AND_ASSIGN(Snapshot retained_snapshot, manager.LoadSnapshot(3));
    const std::string expired_data_path =
        table_path_ + "/f1=10/bucket-0/data-51a45441-6037-4af3-b67b-5cefd75dc6f2-0.orc";
    auto* commit_impl = dynamic_cast<FileStoreCommitImpl*>(commit.get());
    ASSERT_NE(commit_impl, nullptr);
    std::vector<ManifestFileMeta> retained_manifests;
    ASSERT_OK(
        commit_impl->manifest_list_->ReadDeltaManifests(retained_snapshot, &retained_manifests));
    ASSERT_FALSE(retained_manifests.empty());
    const std::vector<std::string> retained_metadata_paths = {
        manager.SnapshotPath(3),
        PathUtil::JoinPath(table_path_, "manifest/" + retained_snapshot.DeltaManifestList()),
        PathUtil::JoinPath(table_path_, "manifest/" + retained_manifests.front().FileName())};
    for (const std::string& path : retained_metadata_paths) {
        SCOPED_TRACE(path);
        std::string content;
        ASSERT_OK(file_system_->ReadFile(path, &content));
        ASSERT_OK(file_system_->Delete(path));
        if (path == manager.SnapshotPath(3)) {
            ASSERT_OK_AND_ASSIGN(int32_t expired_count, commit->Expire());
            ASSERT_EQ(expired_count, 0);
        } else {
            ASSERT_NOK(commit->Expire());
        }
        ASSERT_OK_AND_ASSIGN(bool exists, file_system_->Exists(expired_data_path));
        ASSERT_TRUE(exists);
        for (int64_t snapshot_id : {1, 2}) {
            ASSERT_OK_AND_ASSIGN(exists, manager.SnapshotExists(snapshot_id));
            ASSERT_TRUE(exists);
        }
        std::string earliest_hint;
        ASSERT_OK(file_system_->ReadFile(table_path_ + "/snapshot/EARLIEST", &earliest_hint));
        ASSERT_EQ(earliest_hint, "1");
        ASSERT_OK(file_system_->AtomicStore(path, content));
    }
    ASSERT_OK_AND_ASSIGN(int32_t expired_count, commit->Expire());
    ASSERT_EQ(expired_count, 2);
    ASSERT_OK_AND_ASSIGN(bool exists, file_system_->Exists(expired_data_path));
    ASSERT_FALSE(exists);
    ASSERT_OK_AND_ASSIGN(std::optional<int64_t> earliest_id, manager.EarliestSnapshotId());
    ASSERT_EQ(earliest_id, std::optional<int64_t>(3));
}

TEST_F(FileStoreCommitImplTest, TestCatalogExpireWithoutPublishedSnapshots) {
    auto catalog = CreateCatalog();
    catalog->CheckBaseSnapshotUuid();
    ASSERT_OK_AND_ASSIGN(auto commit, CreateCatalogCommit(catalog));
    ASSERT_OK(PrepareFirstCommitMessageFiles());
    ASSERT_OK(commit->Commit(CommitMessagesOfRound(1), 0));
    ASSERT_EQ(catalog->AcceptedSnapshots().size(), 1u);
    catalog->SetLoadSnapshotStatus(Status::IOError("catalog unavailable"));
    ASSERT_OK_AND_ASSIGN(int32_t expired_count, commit->Expire());
    ASSERT_EQ(expired_count, 0);
    ASSERT_OK_AND_ASSIGN(bool exists, file_system_->Exists(table_path_ + "/snapshot"));
    ASSERT_FALSE(exists);
    ASSERT_OK_AND_ASSIGN(
        exists,
        file_system_->Exists(table_path_ +
                             "/f1=10/bucket-0/data-51a45441-6037-4af3-b67b-5cefd75dc6f2-0.orc"));
    ASSERT_TRUE(exists);
    ASSERT_EQ(catalog->AcceptedSnapshots().size(), 1u);
}

TEST_F(FileStoreCommitImplTest, TestDropPartitionAndExpireSnapshot) {
    CommitContextBuilder context_builder(table_path_, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> commit_context,
                         context_builder.AddOption(Options::MANIFEST_TARGET_FILE_SIZE, "8mb")
                             .AddOption(Options::FILE_SYSTEM, "local")
                             .AddOption(Options::SNAPSHOT_NUM_RETAINED_MIN, "1")
                             .AddOption(Options::SNAPSHOT_NUM_RETAINED_MAX, "1")
                             .AddOption(Options::SNAPSHOT_EXPIRE_LIMIT, "30")
                             .AddOption(Options::SNAPSHOT_TIME_RETAINED, "1ms")
                             .IgnoreEmptyCommit(true)
                             .Finish());

    ASSERT_OK_AND_ASSIGN(auto commit, FileStoreCommit::Create(std::move(commit_context)));
    std::vector<std::shared_ptr<CommitMessage>> msgs =
        GetCommitMessages(paimon::test::GetDataDir() +
                              "/orc/append_09.db/append_09/commit_messages/"
                              "commit_messages-01",
                          /*version=*/3);
    ASSERT_OK(commit->Commit(msgs, /*commit_identifier=*/0));
    std::shared_ptr<Metrics> metrics = commit->GetCommitMetrics();
    ASSERT_TRUE(metrics);
    ASSERT_OK_AND_ASSIGN(uint64_t counter,
                         metrics->GetCounter(CommitMetrics::LAST_COMMIT_ATTEMPTS));
    ASSERT_EQ(1u, counter);
    ASSERT_OK(commit->DropPartition({{{"f1", "10"}}}, /*commit_identifier=*/1));
    ASSERT_OK_AND_ASSIGN(int32_t expire_snapshot_cnt, commit->Expire());
    ASSERT_EQ(expire_snapshot_cnt, 1);
    ASSERT_OK_AND_ASSIGN(bool exist, file_system_->Exists(table_path_ + "/snapshot/snapshot-2"));
    ASSERT_TRUE(exist);
    ASSERT_OK_AND_ASSIGN(exist, file_system_->Exists(table_path_ + "/snapshot/snapshot-1"));
    ASSERT_FALSE(exist);
    ASSERT_OK_AND_ASSIGN(exist, file_system_->Exists(table_path_ + "/snapshot/EARLIEST"));
    ASSERT_TRUE(exist);
    auto commit_impl = dynamic_cast<FileStoreCommitImpl*>(commit.get());
    ASSERT_TRUE(commit_impl);
    ASSERT_OK_AND_ASSIGN(std::optional<int64_t> earliest_snapshot_id,
                         commit_impl->snapshot_manager_->EarliestSnapshotId());
    ASSERT_TRUE(earliest_snapshot_id);
    ASSERT_EQ(earliest_snapshot_id.value(), 2);
    ASSERT_OK_AND_ASSIGN(Snapshot snapshot, commit_impl->snapshot_manager_->LoadSnapshot(2));
    std::vector<ManifestFileMeta> manifests;
    ASSERT_OK(commit_impl->manifest_list_->ReadDeltaManifests(snapshot, &manifests));
    ASSERT_EQ(1, manifests.size());
    ASSERT_EQ(0, manifests[0].NumAddedFiles());
    ASSERT_EQ(2, manifests[0].NumDeletedFiles());
}

TEST_F(FileStoreCommitImplTest, TestExpireOnBranchIsNotSupported) {
    SchemaManager branch_schema_manager(file_system_, table_path_, "dev");
    ASSERT_OK(branch_schema_manager.CreateTable(arrow::schema(fields_), /*partition_keys=*/{"f1"},
                                                /*primary_keys=*/{}, /*options=*/{}));

    ASSERT_NO_FATAL_FAILURE(CheckExpireIsRefusedWithoutDeleting(
        "dev",
        "on branch 'dev' is not supported, because the branches of a table share its data "
        "files"));
}

TEST_F(FileStoreCommitImplTest, TestExpireOnMainOfTableWithBranchesIsNotSupported) {
    for (const char* branch : {"dev", "test"}) {
        SchemaManager branch_schema_manager(file_system_, table_path_, branch);
        ASSERT_OK(branch_schema_manager.CreateTable(arrow::schema(fields_),
                                                    /*partition_keys=*/{"f1"},
                                                    /*primary_keys=*/{}, /*options=*/{}));
    }

    ASSERT_NO_FATAL_FAILURE(CheckExpireIsRefusedWithoutDeleting(
        BranchManager::DEFAULT_MAIN_BRANCH,
        "is not supported, because the table has branches other than main (dev, test), which "
        "share its data files"));
}

TEST_F(FileStoreCommitImplTest, TestDropMultiPartitionAndExpireSnapshot) {
    CommitContextBuilder context_builder(table_path_, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> commit_context,
                         context_builder.AddOption(Options::MANIFEST_TARGET_FILE_SIZE, "8mb")
                             .AddOption(Options::FILE_SYSTEM, "local")
                             .AddOption(Options::SNAPSHOT_NUM_RETAINED_MIN, "1")
                             .AddOption(Options::SNAPSHOT_NUM_RETAINED_MAX, "1")
                             .AddOption(Options::SNAPSHOT_EXPIRE_LIMIT, "30")
                             .AddOption(Options::SNAPSHOT_TIME_RETAINED, "1ms")
                             .IgnoreEmptyCommit(true)
                             .Finish());

    ASSERT_OK_AND_ASSIGN(auto commit, FileStoreCommit::Create(std::move(commit_context)));
    std::vector<std::shared_ptr<CommitMessage>> msgs =
        GetCommitMessages(paimon::test::GetDataDir() +
                              "/orc/append_09.db/append_09/commit_messages/"
                              "commit_messages-01",
                          /*version=*/3);
    ASSERT_OK(commit->Commit(msgs, /*commit_identifier=*/0));
    std::shared_ptr<Metrics> metrics = commit->GetCommitMetrics();
    ASSERT_TRUE(metrics);
    ASSERT_OK_AND_ASSIGN(uint64_t counter,
                         metrics->GetCounter(CommitMetrics::LAST_COMMIT_ATTEMPTS));
    ASSERT_EQ(1u, counter);
    ASSERT_OK(commit->DropPartition({{{"f1", "10"}}, {{"f1", "20"}}}, /*commit_identifier=*/1));
    ASSERT_OK_AND_ASSIGN(int32_t expire_snapshot_cnt, commit->Expire());
    ASSERT_EQ(expire_snapshot_cnt, 1);
    ASSERT_OK_AND_ASSIGN(bool exist, file_system_->Exists(table_path_ + "/snapshot/snapshot-2"));
    ASSERT_TRUE(exist);
    ASSERT_OK_AND_ASSIGN(exist, file_system_->Exists(table_path_ + "/snapshot/snapshot-1"));
    ASSERT_FALSE(exist);
    ASSERT_OK_AND_ASSIGN(exist, file_system_->Exists(table_path_ + "/snapshot/EARLIEST"));
    ASSERT_TRUE(exist);
    auto commit_impl = dynamic_cast<FileStoreCommitImpl*>(commit.get());
    ASSERT_TRUE(commit_impl);
    ASSERT_OK_AND_ASSIGN(std::optional<int64_t> earliest_snapshot_id,
                         commit_impl->snapshot_manager_->EarliestSnapshotId());
    ASSERT_TRUE(earliest_snapshot_id);
    ASSERT_EQ(earliest_snapshot_id.value(), 2);
    ASSERT_OK_AND_ASSIGN(Snapshot snapshot, commit_impl->snapshot_manager_->LoadSnapshot(2));
    std::vector<ManifestFileMeta> manifests;
    ASSERT_OK(commit_impl->manifest_list_->ReadDeltaManifests(snapshot, &manifests));
    ASSERT_EQ(1, manifests.size());
    ASSERT_EQ(0, manifests[0].NumAddedFiles());
    ASSERT_EQ(3, manifests[0].NumDeletedFiles());
}

TEST_F(FileStoreCommitImplTest, TestTruncateTable) {
    CommitContextBuilder context_builder(table_path_, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> commit_context,
                         context_builder.AddOption(Options::MANIFEST_TARGET_FILE_SIZE, "8mb")
                             .AddOption(Options::FILE_SYSTEM, "local")
                             .IgnoreEmptyCommit(true)
                             .Finish());

    ASSERT_OK_AND_ASSIGN(auto commit, FileStoreCommit::Create(std::move(commit_context)));
    std::vector<std::shared_ptr<CommitMessage>> msgs =
        GetCommitMessages(paimon::test::GetDataDir() +
                              "/orc/append_09.db/append_09/commit_messages/"
                              "commit_messages-01",
                          /*version=*/3);
    ASSERT_OK(commit->Commit(msgs, /*commit_identifier=*/0));

    // Truncate overwrites all partitions with no new files, deleting every existing file.
    ASSERT_OK(commit->TruncateTable(/*commit_identifier=*/1));

    ASSERT_OK_AND_ASSIGN(bool exist, file_system_->Exists(table_path_ + "/snapshot/snapshot-2"));
    ASSERT_TRUE(exist);
    auto commit_impl = dynamic_cast<FileStoreCommitImpl*>(commit.get());
    ASSERT_TRUE(commit_impl);
    ASSERT_OK_AND_ASSIGN(Snapshot snapshot, commit_impl->snapshot_manager_->LoadSnapshot(2));
    ASSERT_EQ(Snapshot::CommitKind::Overwrite(), snapshot.GetCommitKind());
    std::vector<ManifestFileMeta> manifests;
    ASSERT_OK(commit_impl->manifest_list_->ReadDeltaManifests(snapshot, &manifests));
    ASSERT_EQ(1, manifests.size());
    ASSERT_EQ(0, manifests[0].NumAddedFiles());
    // The append_09 fixture contains 3 data files spread across partitions f1=10 and f1=20.
    ASSERT_EQ(3, manifests[0].NumDeletedFiles());
}

TEST_F(FileStoreCommitImplTest, TestAbortDeletesDataAndIndexFiles) {
    CommitContextBuilder context_builder(table_path_, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> commit_context,
                         context_builder.AddOption(Options::FILE_SYSTEM, "local").Finish());
    ASSERT_OK_AND_ASSIGN(auto commit, FileStoreCommit::Create(std::move(commit_context)));
    auto commit_impl = std::dynamic_pointer_cast<FileStoreCommitImpl>(
        std::shared_ptr<FileStoreCommit>(std::move(commit)));

    const BinaryRow partition = CreateIntRow(10);
    const int32_t bucket = 0;
    auto new_data_file = CreateAppendDataFileMeta("abort-new-data", 1);
    auto compact_data_file = CreateAppendDataFileMeta("abort-compact-data", 1);
    new_data_file->extra_files = {"abort-new-data.index"};
    compact_data_file->extra_files = {"abort-compact-data.index"};
    auto new_index_file = CreateIndexFileMeta("abort-new-index");
    auto compact_index_file = CreateIndexFileMeta("abort-compact-index");

    DataIncrement data_increment(/*new_files=*/{new_data_file}, /*deleted_files=*/{},
                                 /*changelog_files=*/{}, /*new_index_files=*/{new_index_file},
                                 /*deleted_index_files=*/{});
    CompactIncrement compact_increment(/*compact_before=*/{}, /*compact_after=*/{compact_data_file},
                                       /*changelog_files=*/{},
                                       /*new_index_files=*/{compact_index_file},
                                       /*deleted_index_files=*/{});
    std::shared_ptr<CommitMessage> message = std::make_shared<CommitMessageImpl>(
        partition, bucket, /*total_buckets=*/2, data_increment, compact_increment);

    // Materialize the referenced files so we can observe them being cleaned up.
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<DataFilePathFactory> data_pf,
                         commit_impl->path_factory_->CreateDataFilePathFactory(partition, bucket));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<IndexPathFactory> index_pf,
                         commit_impl->path_factory_->CreateIndexFileFactory(partition, bucket));
    std::vector<std::string> paths = {data_pf->ToPath(new_data_file),
                                      data_pf->ToPath(new_data_file->extra_files[0].value()),
                                      data_pf->ToPath(compact_data_file),
                                      data_pf->ToPath(compact_data_file->extra_files[0].value()),
                                      index_pf->ToPath(new_index_file),
                                      index_pf->ToPath(compact_index_file)};
    for (const auto& path : paths) {
        ASSERT_OK(file_system_->WriteFile(path, /*content=*/"", /*overwrite=*/false));
        ASSERT_OK_AND_ASSIGN(bool exist, file_system_->Exists(path));
        ASSERT_TRUE(exist);
    }

    ASSERT_OK(commit_impl->Abort({message}));

    for (const auto& path : paths) {
        ASSERT_OK_AND_ASSIGN(bool exist, file_system_->Exists(path));
        ASSERT_FALSE(exist);
    }
}

TEST_F(FileStoreCommitImplTest, AbortPreservesReusedPathsAndDeletesNewCompactionInputs) {
    CommitContextBuilder builder(table_path_, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> context,
                         builder.AddOption(Options::FILE_SYSTEM, "local").Finish());
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreCommit> commit,
                         FileStoreCommit::Create(std::move(context)));
    auto* commit_impl = dynamic_cast<FileStoreCommitImpl*>(commit.get());
    ASSERT_TRUE(commit_impl);
    const BinaryRow partition = CreateIntRow(10);
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<DataFilePathFactory> paths,
                         commit_impl->path_factory_->CreateDataFilePathFactory(partition, 0));
    for (bool external : {false, true}) {
        auto before = CreateAppendDataFileMeta("abort-reused-data", 1);
        before->extra_files = {"old.index", "shared.aux"};
        if (external) {
            before->external_path = PathUtil::JoinPath(table_path_, "external/abort-reused-data");
        }
        ASSERT_OK_AND_ASSIGN(auto upgraded, before->Upgrade(before->level + 1));
        auto after = upgraded->CopyWithExtraFiles({"new.index", "shared.aux"});
        auto appended = CreateAppendDataFileMeta("abort-new-input", 1);
        appended->extra_files = {"abort-new-input.index"};
        auto append_log = CreateAppendDataFileMeta("abort-append-log", 1);
        auto compact_log = CreateAppendDataFileMeta("abort-compact-log", 1);
        DataIncrement data_increment({appended}, {}, {append_log});
        CompactIncrement compact_increment({before, appended}, {after}, {compact_log});
        auto message =
            std::make_shared<CommitMessageImpl>(partition, 0, 2, data_increment, compact_increment);
        const std::vector<std::string> retained = {paths->ToPath(before),
                                                   paths->ToAlignedPath("old.index", before),
                                                   paths->ToAlignedPath("shared.aux", before)};
        const std::vector<std::string> removed = {
            paths->ToAlignedPath("new.index", after), paths->ToPath(appended),
            paths->ToAlignedPath("abort-new-input.index", appended), paths->ToPath(append_log),
            paths->ToPath(compact_log)};
        for (const auto& group : {retained, removed}) {
            for (const auto& path : group) {
                ASSERT_OK(file_system_->Mkdirs(PathUtil::GetParentDirPath(path)));
                ASSERT_OK(file_system_->WriteFile(path, "", /*overwrite=*/false));
            }
        }
        ASSERT_OK(commit_impl->Abort({message}));
        for (const auto& path : retained) {
            ASSERT_OK_AND_ASSIGN(bool exists, file_system_->Exists(path));
            ASSERT_TRUE(exists) << path;
        }
        for (const auto& path : removed) {
            ASSERT_OK_AND_ASSIGN(bool exists, file_system_->Exists(path));
            ASSERT_FALSE(exists) << path;
        }
    }
}

TEST_F(FileStoreCommitImplTest, AbortIgnoresMissingFilesAndFailsForNonImplMessage) {
    CommitContextBuilder context_builder(table_path_, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> commit_context,
                         context_builder.AddOption(Options::FILE_SYSTEM, "local").Finish());
    ASSERT_OK_AND_ASSIGN(auto commit, FileStoreCommit::Create(std::move(commit_context)));
    auto commit_impl = std::dynamic_pointer_cast<FileStoreCommitImpl>(
        std::shared_ptr<FileStoreCommit>(std::move(commit)));

    // Deleting files that were never written is a best-effort no-op, not an error.
    DataIncrement data_increment(/*new_files=*/{CreateAppendDataFileMeta("abort-missing", 1)},
                                 /*deleted_files=*/{}, /*changelog_files=*/{});
    std::shared_ptr<CommitMessage> message =
        std::make_shared<CommitMessageImpl>(CreateIntRow(10), /*bucket=*/0, /*total_buckets=*/2,
                                            data_increment, CompactIncrement({}, {}, {}));
    ASSERT_OK(commit_impl->Abort({message}));

    // A commit message that is not a CommitMessageImpl is rejected.
    ASSERT_NOK_WITH_MSG(commit_impl->Abort({std::make_shared<CommitMessage>()}),
                        "fail to cast commit message to impl");
}

TEST_F(FileStoreCommitImplTest, AbortIgnoresDeleteFailures) {
    // A delete that fails with an IO error (e.g. permission denied) must be swallowed by
    // best-effort cleanup, mirroring Java deleteQuietly: Abort still returns OK and does not
    // propagate the failure.
    CommitContextBuilder context_builder(table_path_, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> commit_context,
                         context_builder.AddOption(Options::FILE_SYSTEM, "local").Finish());
    ASSERT_OK_AND_ASSIGN(auto commit, FileStoreCommit::Create(std::move(commit_context)));
    auto commit_impl = dynamic_cast<FileStoreCommitImpl*>(commit.get());
    ASSERT_TRUE(commit_impl);

    const BinaryRow partition = CreateIntRow(10);
    const int32_t bucket = 0;
    auto new_data_file = CreateAppendDataFileMeta("abort-io-fail-data", 1);
    DataIncrement data_increment(/*new_files=*/{new_data_file}, /*deleted_files=*/{},
                                 /*changelog_files=*/{});
    std::shared_ptr<CommitMessage> message = std::make_shared<CommitMessageImpl>(
        partition, bucket, /*total_buckets=*/2, data_increment, CompactIncrement({}, {}, {}));

    // Materialize the file so we can observe that a failed delete leaves it untouched.
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<DataFilePathFactory> data_pf,
                         commit_impl->path_factory_->CreateDataFilePathFactory(partition, bucket));
    const std::string data_path = data_pf->ToPath(new_data_file);
    ASSERT_OK(file_system_->WriteFile(data_path, /*content=*/"", /*overwrite=*/false));

    // Fault-inject an IO error on the delete. Abort performs no local file IO before its delete
    // loop, so position 0 lands on the delete itself. The error must be swallowed. Clearing on
    // scope exit keeps the process-global hook from leaking into other tests.
    auto io_hook = IOHook::GetInstance();
    ScopeGuard guard([&io_hook]() { io_hook->Clear(); });
    io_hook->Reset(/*pos=*/0, IOHook::Mode::RETURN_ERROR);
    ASSERT_OK(commit_impl->Abort({message}));
    io_hook->Clear();

    // Because the delete failed, the file remains on disk.
    ASSERT_OK_AND_ASSIGN(bool exist, file_system_->Exists(data_path));
    ASSERT_TRUE(exist);
}

TEST_F(FileStoreCommitImplTest, TestTruncateEmptyTable) {
    // Truncating a table that has never been committed succeeds and produces an OVERWRITE snapshot
    // with no added and no deleted files: there is nothing to overwrite, but the overwrite is still
    // materialized.
    CommitContextBuilder context_builder(table_path_, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> commit_context,
                         context_builder.AddOption(Options::MANIFEST_TARGET_FILE_SIZE, "8mb")
                             .AddOption(Options::FILE_SYSTEM, "local")
                             .IgnoreEmptyCommit(true)
                             .Finish());
    ASSERT_OK_AND_ASSIGN(auto commit, FileStoreCommit::Create(std::move(commit_context)));

    ASSERT_OK(commit->TruncateTable(/*commit_identifier=*/1));

    ASSERT_OK_AND_ASSIGN(bool exist, file_system_->Exists(table_path_ + "/snapshot/snapshot-1"));
    ASSERT_TRUE(exist);
    auto commit_impl = dynamic_cast<FileStoreCommitImpl*>(commit.get());
    ASSERT_TRUE(commit_impl);
    ASSERT_OK_AND_ASSIGN(Snapshot snapshot, commit_impl->snapshot_manager_->LoadSnapshot(1));
    ASSERT_EQ(Snapshot::CommitKind::Overwrite(), snapshot.GetCommitKind());
    std::vector<ManifestFileMeta> manifests;
    ASSERT_OK(commit_impl->manifest_list_->ReadDeltaManifests(snapshot, &manifests));
    for (const auto& manifest : manifests) {
        ASSERT_EQ(0, manifest.NumAddedFiles());
        ASSERT_EQ(0, manifest.NumDeletedFiles());
    }
}

TEST_F(FileStoreCommitImplTest, TestCreateManifestCommittable) {
    CommitContextBuilder context_builder(table_path_, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> commit_context,
                         context_builder.AddOption(Options::MANIFEST_TARGET_FILE_SIZE, "8mb")
                             .AddOption(Options::FILE_SYSTEM, "local")
                             .IgnoreEmptyCommit(true)
                             .Finish());

    ASSERT_OK_AND_ASSIGN(auto commit, FileStoreCommit::Create(std::move(commit_context)));
    auto commit_impl = std::dynamic_pointer_cast<FileStoreCommitImpl>(
        std::shared_ptr<FileStoreCommit>(std::move(commit)));
    std::vector<std::shared_ptr<CommitMessage>> msgs;
    const std::map<std::string, std::string> properties;
    auto committable = commit_impl->CreateManifestCommittable(1, msgs, 30, properties);
    ASSERT_TRUE(committable);
    EXPECT_EQ(1, committable->Identifier());
    EXPECT_EQ(30, committable->Watermark().value());
    ASSERT_TRUE(IsEqualMsgs(msgs, committable->FileCommittables()));
}

TEST_F(FileStoreCommitImplTest, TestCollectChanges) {
    CommitContextBuilder context_builder(table_path_, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> commit_context,
                         context_builder.AddOption(Options::MANIFEST_TARGET_FILE_SIZE, "8mb")
                             .AddOption(Options::FILE_SYSTEM, "local")
                             .AddOption(Options::BUCKET, "10")
                             .Finish());

    ASSERT_OK_AND_ASSIGN(auto commit, FileStoreCommit::Create(std::move(commit_context)));
    std::vector<std::shared_ptr<CommitMessage>> msgs =
        GetCommitMessages(paimon::test::GetDataDir() +
                              "/orc/append_09.db/append_09/commit_messages/"
                              "commit_messages-01",
                          /*version=*/3);
    auto commit_impl = std::dynamic_pointer_cast<FileStoreCommitImpl>(
        std::shared_ptr<FileStoreCommit>(std::move(commit)));
    ASSERT_OK_AND_ASSIGN(ManifestEntryChanges changes, commit_impl->CollectChanges(msgs));
    ASSERT_EQ(changes.append_table_files.size(), 3u);
    ASSERT_EQ(changes.append_changelog.size(), 0u);
    ASSERT_EQ(changes.compact_table_files.size(), 0u);
    ASSERT_EQ(changes.compact_changelog.size(), 0u);
    ASSERT_EQ(changes.append_index_files.size(), 0u);
    ASSERT_EQ(changes.compact_index_files.size(), 0u);
    ASSERT_EQ(changes.append_table_files[0].Kind(), FileKind::Add());
    ASSERT_EQ(changes.append_table_files[0].Bucket(), 0);
    ASSERT_EQ(changes.append_table_files[0].TotalBuckets(), 10);
    ASSERT_EQ(changes.append_table_files[0].Level(), 0);
    ASSERT_EQ(changes.append_table_files[0].FileName(),
              "data-51a45441-6037-4af3-b67b-5cefd75dc6f2-0.orc");
    ASSERT_EQ(changes.append_table_files[1].Kind(), FileKind::Add());
    ASSERT_EQ(changes.append_table_files[1].Bucket(), 1);
    ASSERT_EQ(changes.append_table_files[1].TotalBuckets(), 10);
    ASSERT_EQ(changes.append_table_files[1].Level(), 0);
    ASSERT_EQ(changes.append_table_files[1].FileName(),
              "data-6828284c-e707-49b5-af6b-69be79af120c-0.orc");
    ASSERT_EQ(changes.append_table_files[2].Kind(), FileKind::Add());
    ASSERT_EQ(changes.append_table_files[2].Bucket(), 0);
    ASSERT_EQ(changes.append_table_files[2].TotalBuckets(), 10);
    ASSERT_EQ(changes.append_table_files[2].Level(), 0);
    ASSERT_EQ(changes.append_table_files[2].FileName(),
              "data-8dc7f04c-3c98-48b2-9d56-834d746c4a40-0.orc");
}

TEST_F(FileStoreCommitImplTest, TestFilterCommitted) {
    CommitContextBuilder context_builder(table_path_, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> commit_context,
                         context_builder.AddOption(Options::MANIFEST_TARGET_FILE_SIZE, "8mb")
                             .AddOption(Options::FILE_SYSTEM, "local")
                             .Finish());

    ASSERT_OK_AND_ASSIGN(auto commit, FileStoreCommit::Create(std::move(commit_context)));
    auto commit_impl = std::dynamic_pointer_cast<FileStoreCommitImpl>(
        std::shared_ptr<FileStoreCommit>(std::move(commit)));

    std::vector<std::shared_ptr<CommitMessage>> msgs =
        GetCommitMessages(paimon::test::GetDataDir() +
                              "/orc/append_09.db/append_09/commit_messages/"
                              "commit_messages-01",
                          /*version=*/3);
    const std::map<std::string, std::string> properties;
    auto committable = commit_impl->CreateManifestCommittable(1, msgs, std::nullopt, properties);
    std::vector<std::shared_ptr<ManifestCommittable>> committables = {committable};

    // Test with no previous snapshots
    ASSERT_OK_AND_ASSIGN(auto filtered_committables, commit_impl->FilterCommitted(committables));
    ASSERT_EQ(filtered_committables.size(), committables.size());

    // Test with a previous snapshot
    ASSERT_OK(commit_impl->Commit(committable, /*check_append_files=*/false,
                                  /*retry_on_conflict=*/true, /*realtime_ranges=*/{}));
    ASSERT_OK_AND_ASSIGN(filtered_committables, commit_impl->FilterCommitted(committables));
    ASSERT_EQ(filtered_committables.size(), 0);
}

TEST_F(FileStoreCommitImplTest, TestFilterCommittedWithMultipleCommittables) {
    CommitContextBuilder context_builder(table_path_, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> commit_context,
                         context_builder.AddOption(Options::MANIFEST_TARGET_FILE_SIZE, "8mb")
                             .AddOption(Options::FILE_SYSTEM, "local")
                             .Finish());

    ASSERT_OK_AND_ASSIGN(auto commit, FileStoreCommit::Create(std::move(commit_context)));
    auto commit_impl = std::dynamic_pointer_cast<FileStoreCommitImpl>(
        std::shared_ptr<FileStoreCommit>(std::move(commit)));

    std::vector<std::shared_ptr<CommitMessage>> msgs1 =
        GetCommitMessages(paimon::test::GetDataDir() +
                              "/orc/append_09.db/append_09/commit_messages/"
                              "commit_messages-01",
                          /*version=*/3);
    const std::map<std::string, std::string> properties;
    auto committable1 = commit_impl->CreateManifestCommittable(1, msgs1, std::nullopt, properties);

    std::vector<std::shared_ptr<CommitMessage>> msgs2 =
        GetCommitMessages(paimon::test::GetDataDir() +
                              "/orc/append_09.db/append_09/commit_messages/"
                              "commit_messages-02",
                          /*version=*/3);
    auto committable2 = commit_impl->CreateManifestCommittable(2, msgs2, std::nullopt, properties);

    std::vector<std::shared_ptr<ManifestCommittable>> committables = {committable1, committable2};

    // Test with no previous snapshots
    ASSERT_OK_AND_ASSIGN(auto filtered_committables, commit_impl->FilterCommitted(committables));
    ASSERT_EQ(filtered_committables.size(), committables.size());

    // Test with a previous snapshot
    ASSERT_OK(commit_impl->Commit(committable1, /*check_append_files=*/false,
                                  /*retry_on_conflict=*/true, /*realtime_ranges=*/{}));
    ASSERT_OK_AND_ASSIGN(filtered_committables, commit_impl->FilterCommitted(committables));
    ASSERT_EQ(filtered_committables.size(), 1);
    ASSERT_EQ(filtered_committables[0]->Identifier(), committable2->Identifier());
}

TEST_F(FileStoreCommitImplTest, TestFilterCommittedRejectsDuplicateIdentifiers) {
    CommitContextBuilder context_builder(table_path_, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> commit_context,
                         context_builder.AddOption(Options::MANIFEST_TARGET_FILE_SIZE, "8mb")
                             .AddOption(Options::FILE_SYSTEM, "local")
                             .Finish());

    ASSERT_OK_AND_ASSIGN(auto commit, FileStoreCommit::Create(std::move(commit_context)));
    auto commit_impl = std::dynamic_pointer_cast<FileStoreCommitImpl>(
        std::shared_ptr<FileStoreCommit>(std::move(commit)));

    std::vector<std::shared_ptr<CommitMessage>> msgs1 =
        GetCommitMessages(paimon::test::GetDataDir() +
                              "/orc/append_09.db/append_09/commit_messages/"
                              "commit_messages-01",
                          /*version=*/3);
    std::vector<std::shared_ptr<CommitMessage>> msgs2 =
        GetCommitMessages(paimon::test::GetDataDir() +
                              "/orc/append_09.db/append_09/commit_messages/"
                              "commit_messages-02",
                          /*version=*/3);

    const std::map<std::string, std::string> properties;
    auto committable1 = commit_impl->CreateManifestCommittable(1, msgs1, std::nullopt, properties);
    auto committable2 = commit_impl->CreateManifestCommittable(1, msgs2, std::nullopt, properties);

    std::vector<std::shared_ptr<ManifestCommittable>> committables = {committable1, committable2};
    ASSERT_NOK_WITH_MSG(commit_impl->FilterCommitted(committables),
                        "Committables must be sorted according to identifiers before filtering");
}

TEST_F(FileStoreCommitImplTest, FilterAndCommit) {
    CommitContextBuilder context_builder(table_path_, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> commit_context,
                         context_builder.AddOption(Options::MANIFEST_TARGET_FILE_SIZE, "8mb")
                             .AddOption(Options::FILE_SYSTEM, "local")
                             .Finish());

    ASSERT_OK_AND_ASSIGN(auto commit, FileStoreCommit::Create(std::move(commit_context)));
    auto commit_impl = std::dynamic_pointer_cast<FileStoreCommitImpl>(
        std::shared_ptr<FileStoreCommit>(std::move(commit)));
    std::vector<std::string> data_files = {
        "/f1=10/bucket-0/data-51a45441-6037-4af3-b67b-5cefd75dc6f2-0.orc",
        "/f1=10/bucket-1/data-6828284c-e707-49b5-af6b-69be79af120c-0.orc",
        "/f1=20/bucket-0/data-8dc7f04c-3c98-48b2-9d56-834d746c4a40-0.orc",
        "/f1=10/bucket-1/data-fd1d2255-43f2-4534-b4cc-08b29e662940-0.orc",
        "/f1=20/bucket-0/data-7b3f4cc7-116b-4d2f-9c62-5dadc1f11bcb-0.orc"};
    ASSERT_OK(PrepareFakeFiles(data_files));
    std::vector<std::shared_ptr<CommitMessage>> msgs1 =
        GetCommitMessages(paimon::test::GetDataDir() +
                              "/orc/append_09.db/append_09/commit_messages/"
                              "commit_messages-01",
                          /*version=*/3);

    std::map<int64_t, std::vector<std::shared_ptr<CommitMessage>>> inputs1;
    inputs1[1] = msgs1;
    ASSERT_OK_AND_ASSIGN(int32_t actual_committed, commit_impl->FilterAndCommit(inputs1, 5));
    ASSERT_EQ(1u, actual_committed);

    ASSERT_OK_AND_ASSIGN(actual_committed, commit_impl->FilterAndCommit(inputs1, 10));
    ASSERT_EQ(0u, actual_committed);
    ASSERT_OK_AND_ASSIGN(auto snapshot1, commit_impl->snapshot_manager_->LatestSnapshot());
    ASSERT_EQ(5, snapshot1.value().Watermark().value());

    std::vector<std::shared_ptr<CommitMessage>> msgs2 =
        GetCommitMessages(paimon::test::GetDataDir() +
                              "/orc/append_09.db/append_09/commit_messages/"
                              "commit_messages-02",
                          /*version=*/3);

    std::map<int64_t, std::vector<std::shared_ptr<CommitMessage>>> inputs2;
    inputs2[2] = msgs2;
    ASSERT_OK_AND_ASSIGN(actual_committed, commit_impl->FilterAndCommit(inputs2, 20));
    ASSERT_EQ(1u, actual_committed);
    ASSERT_OK_AND_ASSIGN(auto snapshot2, commit_impl->snapshot_manager_->LatestSnapshot());
    ASSERT_EQ(20, snapshot2.value().Watermark().value());
}

TEST_F(FileStoreCommitImplTest, FilterAndCommitWithNotExistFile) {
    CommitContextBuilder context_builder(table_path_, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> commit_context,
                         context_builder.AddOption(Options::MANIFEST_TARGET_FILE_SIZE, "8mb")
                             .AddOption(Options::FILE_SYSTEM, "local")
                             .Finish());

    ASSERT_OK_AND_ASSIGN(auto commit, FileStoreCommit::Create(std::move(commit_context)));
    auto commit_impl = std::dynamic_pointer_cast<FileStoreCommitImpl>(
        std::shared_ptr<FileStoreCommit>(std::move(commit)));

    std::vector<std::shared_ptr<CommitMessage>> msgs1 =
        GetCommitMessages(paimon::test::GetDataDir() +
                              "/orc/append_09.db/append_09/commit_messages/"
                              "commit_messages-01",
                          /*version=*/3);

    std::map<int64_t, std::vector<std::shared_ptr<CommitMessage>>> inputs1;
    inputs1[1] = msgs1;
    ASSERT_NOK(commit_impl->FilterAndCommit(inputs1));
}

TEST_F(FileStoreCommitImplTest, FilterAndCommitWithCompactedChangelogFakePath) {
    CommitContextBuilder context_builder(table_path_, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> commit_context,
                         context_builder.AddOption(Options::MANIFEST_TARGET_FILE_SIZE, "8mb")
                             .AddOption(Options::FILE_SYSTEM, "local")
                             .Finish());

    ASSERT_OK_AND_ASSIGN(auto commit, FileStoreCommit::Create(std::move(commit_context)));
    auto commit_impl = std::dynamic_pointer_cast<FileStoreCommitImpl>(
        std::shared_ptr<FileStoreCommit>(std::move(commit)));

    const BinaryRow partition = CreateIntRow(10);
    const std::string base_name = "compacted-changelog-8e049c65-5ce4-4ce7-b1b0-78ce694ab351";
    const std::string fake_name = base_name + "$0-39253-39253-35699.cc-parquet";
    const std::string real_name = base_name + "$0-39253.cc-parquet";

    ASSERT_OK(PrepareFakeFiles({"/f1=10/bucket-0/" + real_name}));

    auto fake_changelog_file = CreateAppendDataFileMeta(fake_name, /*row_count=*/1);
    DataIncrement data_increment(
        /*new_files=*/{}, /*deleted_files=*/{},
        /*changelog_files=*/{fake_changelog_file}, /*new_index_files=*/{},
        /*deleted_index_files=*/{});
    CompactIncrement compact_increment(/*compact_before=*/{}, /*compact_after=*/{},
                                       /*changelog_files=*/{});
    std::shared_ptr<CommitMessage> message = std::make_shared<CommitMessageImpl>(
        partition, /*bucket=*/1, /*total_buckets=*/2, data_increment, compact_increment);

    std::map<int64_t, std::vector<std::shared_ptr<CommitMessage>>> inputs;
    inputs[1] = {message};
    ASSERT_OK_AND_ASSIGN(int32_t actual_committed, commit_impl->FilterAndCommit(inputs));
    ASSERT_EQ(1u, actual_committed);
}

TEST_F(FileStoreCommitImplTest, FilterAndCommitSkipCompactBeforeFileCheck) {
    CommitContextBuilder context_builder(table_path_, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> commit_context,
                         context_builder.AddOption(Options::MANIFEST_TARGET_FILE_SIZE, "8mb")
                             .AddOption(Options::FILE_SYSTEM, "local")
                             .Finish());

    ASSERT_OK_AND_ASSIGN(auto commit, FileStoreCommit::Create(std::move(commit_context)));
    auto commit_impl = std::dynamic_pointer_cast<FileStoreCommitImpl>(
        std::shared_ptr<FileStoreCommit>(std::move(commit)));

    const BinaryRow partition = CreateIntRow(10);
    const std::string compact_before_name = "missing-compact-before.orc";
    const std::string compact_after_name = "existing-compact-after.orc";
    ASSERT_OK(PrepareFakeFiles({"/f1=10/bucket-0/" + compact_after_name}));

    auto compact_before_file = CreateAppendDataFileMeta(compact_before_name, /*row_count=*/1);
    auto compact_after_file = CreateAppendDataFileMeta(compact_after_name, /*row_count=*/1);
    DataIncrement data_increment(
        /*new_files=*/{}, /*deleted_files=*/{}, /*changelog_files=*/{}, /*new_index_files=*/{},
        /*deleted_index_files=*/{});
    CompactIncrement compact_increment(/*compact_before=*/{compact_before_file},
                                       /*compact_after=*/{compact_after_file},
                                       /*changelog_files=*/{});
    std::shared_ptr<CommitMessage> message = std::make_shared<CommitMessageImpl>(
        partition, /*bucket=*/0, /*total_buckets=*/2, data_increment, compact_increment);

    std::map<int64_t, std::vector<std::shared_ptr<CommitMessage>>> inputs;
    inputs[1] = {message};
    ASSERT_OK_AND_ASSIGN(int32_t actual_committed, commit_impl->FilterAndCommit(inputs));
    ASSERT_EQ(1u, actual_committed);
}

TEST_F(FileStoreCommitImplTest, TestOverwriteNonSpecifyPartition) {
    CommitContextBuilder context_builder(table_path_, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> commit_context,
                         context_builder.AddOption(Options::MANIFEST_TARGET_FILE_SIZE, "8mb")
                             .AddOption(Options::FILE_SYSTEM, "local")
                             .Finish());

    ASSERT_OK_AND_ASSIGN(auto commit, FileStoreCommit::Create(std::move(commit_context)));
    auto commit_impl = std::dynamic_pointer_cast<FileStoreCommitImpl>(
        std::shared_ptr<FileStoreCommit>(std::move(commit)));

    std::vector<std::shared_ptr<CommitMessage>> msgs1 =
        GetCommitMessages(paimon::test::GetDataDir() +
                              "/orc/append_09.db/append_09/commit_messages/"
                              "commit_messages-01",
                          /*version=*/3);

    ASSERT_OK(commit_impl->Commit(msgs1, 1));
    ASSERT_OK_AND_ASSIGN(auto snapshot1, commit_impl->snapshot_manager_->LatestSnapshot());
    ASSERT_OK_AND_ASSIGN(auto entries1, commit_impl->GetAllFiles(snapshot1.value(), {}));
    ASSERT_EQ(3u, entries1.size());
    std::set<std::string> file_names = CollectFileNames(entries1);
    ASSERT_TRUE(IsStringInSet(file_names, "data-51a45441-6037-4af3-b67b-5cefd75dc6f2-0.orc"));
    ASSERT_TRUE(IsStringInSet(file_names, "data-6828284c-e707-49b5-af6b-69be79af120c-0.orc"));
    ASSERT_TRUE(IsStringInSet(file_names, "data-8dc7f04c-3c98-48b2-9d56-834d746c4a40-0.orc"));

    std::vector<std::shared_ptr<CommitMessage>> msgs2 =
        GetCommitMessages(paimon::test::GetDataDir() +
                              "/orc/append_09.db/append_09/commit_messages/"
                              "commit_messages-02",
                          /*version=*/3);
    ASSERT_OK(commit_impl->Overwrite({}, msgs2, 2));
    ASSERT_OK_AND_ASSIGN(auto snapshot2, commit_impl->snapshot_manager_->LatestSnapshot());
    ASSERT_OK_AND_ASSIGN(auto entries2, commit_impl->GetAllFiles(snapshot2.value(), {}));
    file_names = CollectFileNames(entries2);
    ASSERT_TRUE(IsStringInSet(file_names, "data-fd1d2255-43f2-4534-b4cc-08b29e662940-0.orc"));
    ASSERT_TRUE(IsStringInSet(file_names, "data-7b3f4cc7-116b-4d2f-9c62-5dadc1f11bcb-0.orc"));
}

TEST_F(FileStoreCommitImplTest, TestCommitWithIndexFiles) {
    CommitContextBuilder context_builder(table_path_, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> commit_context,
                         context_builder.AddOption(Options::MANIFEST_TARGET_FILE_SIZE, "8mb")
                             .AddOption(Options::FILE_SYSTEM, "local")
                             .Finish());

    ASSERT_OK_AND_ASSIGN(auto commit, FileStoreCommit::Create(std::move(commit_context)));
    auto commit_impl = std::dynamic_pointer_cast<FileStoreCommitImpl>(
        std::shared_ptr<FileStoreCommit>(std::move(commit)));
    const BinaryRow partition = CreateIntRow(10);

    std::vector<std::shared_ptr<IndexFileMeta>> new_index_files;
    new_index_files.push_back(CreateIndexFileMeta("bitmap-index-commit-1"));
    DataIncrement data_increment({}, {}, {}, std::move(new_index_files), {});
    std::shared_ptr<CommitMessage> msg = std::make_shared<CommitMessageImpl>(
        partition, /*bucket=*/0, /*total_buckets=*/2, data_increment, CompactIncrement({}, {}, {}));

    ASSERT_OK(commit_impl->Commit({msg}, 1));
    ASSERT_OK_AND_ASSIGN(Snapshot snapshot, commit_impl->snapshot_manager_->LoadSnapshot(1));
    ASSERT_EQ(Snapshot::CommitKind::Append(), snapshot.GetCommitKind());
    ASSERT_TRUE(snapshot.IndexManifest());

    std::vector<IndexManifestEntry> index_entries;
    ASSERT_OK(commit_impl->index_manifest_file_->Read(snapshot.IndexManifest().value(),
                                                      /*filter=*/nullptr,
                                                      /*file_size=*/std::nullopt, &index_entries));
    ASSERT_EQ(1u, index_entries.size());
    ASSERT_EQ("bitmap-index-commit-1", index_entries[0].index_file->FileName());
}

TEST_F(FileStoreCommitImplTest, TestCommitWithGlobalIndexFilesChecksConflicts) {
    CommitContextBuilder context_builder(table_path_, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> commit_context,
                         context_builder.AddOption(Options::MANIFEST_TARGET_FILE_SIZE, "8mb")
                             .AddOption(Options::FILE_SYSTEM, "local")
                             .AddOption(Options::ROW_TRACKING_ENABLED, "true")
                             .AddOption(Options::DATA_EVOLUTION_ENABLED, "true")
                             .Finish());

    ASSERT_OK_AND_ASSIGN(auto commit, FileStoreCommit::Create(std::move(commit_context)));
    auto commit_impl = std::dynamic_pointer_cast<FileStoreCommitImpl>(
        std::shared_ptr<FileStoreCommit>(std::move(commit)));
    const BinaryRow partition = CreateIntRow(10);

    DataIncrement data_increment_1({CreateAppendDataFileMeta("data-with-row-id", 10)}, {}, {});
    std::shared_ptr<CommitMessage> msg_1 =
        std::make_shared<CommitMessageImpl>(partition, /*bucket=*/0, /*total_buckets=*/2,
                                            data_increment_1, CompactIncrement({}, {}, {}));
    ASSERT_OK(commit_impl->Commit({msg_1}, 1));

    std::vector<std::shared_ptr<IndexFileMeta>> global_index_files;
    global_index_files.push_back(CreateGlobalIndexFileMeta("global-index-out-of-range",
                                                           /*row_range_start=*/0,
                                                           /*row_range_end=*/10));
    DataIncrement data_increment_2({}, {}, {}, std::move(global_index_files), {});
    std::shared_ptr<CommitMessage> msg_2 =
        std::make_shared<CommitMessageImpl>(partition, /*bucket=*/0, /*total_buckets=*/2,
                                            data_increment_2, CompactIncrement({}, {}, {}));

    ASSERT_NOK_WITH_MSG(commit_impl->Commit({msg_2}, 2), "Global index row ID existence conflict");
}

TEST_F(FileStoreCommitImplTest, TestCommitWithCompactIndexFiles) {
    CommitContextBuilder context_builder(table_path_, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> commit_context,
                         context_builder.AddOption(Options::MANIFEST_TARGET_FILE_SIZE, "8mb")
                             .AddOption(Options::FILE_SYSTEM, "local")
                             .IgnoreEmptyCommit(true)
                             .Finish());

    ASSERT_OK_AND_ASSIGN(auto commit, FileStoreCommit::Create(std::move(commit_context)));
    auto commit_impl = std::dynamic_pointer_cast<FileStoreCommitImpl>(
        std::shared_ptr<FileStoreCommit>(std::move(commit)));
    const BinaryRow partition = CreateIntRow(10);

    std::vector<std::shared_ptr<IndexFileMeta>> compact_index_files;
    compact_index_files.push_back(CreateIndexFileMeta("bitmap-index-commit-compact-1"));
    DataIncrement data_increment({}, {}, {});
    CompactIncrement compact_increment({}, {}, {}, std::move(compact_index_files), {});
    std::shared_ptr<CommitMessage> msg = std::make_shared<CommitMessageImpl>(
        partition, /*bucket=*/0, /*total_buckets=*/2, data_increment, compact_increment);

    ASSERT_OK(commit_impl->Commit({msg}, 1));
    ASSERT_OK_AND_ASSIGN(Snapshot snapshot, commit_impl->snapshot_manager_->LoadSnapshot(1));
    ASSERT_EQ(Snapshot::CommitKind::Compact(), snapshot.GetCommitKind());
    ASSERT_TRUE(snapshot.IndexManifest());

    std::vector<IndexManifestEntry> index_entries;
    ASSERT_OK(commit_impl->index_manifest_file_->Read(snapshot.IndexManifest().value(),
                                                      /*filter=*/nullptr,
                                                      /*file_size=*/std::nullopt, &index_entries));
    ASSERT_EQ(1u, index_entries.size());
    ASSERT_EQ("bitmap-index-commit-compact-1", index_entries[0].index_file->FileName());
}

TEST_F(FileStoreCommitImplTest, TestCommitWithDeletedIndexFiles) {
    CommitContextBuilder context_builder(table_path_, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> commit_context,
                         context_builder.AddOption(Options::MANIFEST_TARGET_FILE_SIZE, "8mb")
                             .AddOption(Options::FILE_SYSTEM, "local")
                             .Finish());

    ASSERT_OK_AND_ASSIGN(auto commit, FileStoreCommit::Create(std::move(commit_context)));
    auto commit_impl = std::dynamic_pointer_cast<FileStoreCommitImpl>(
        std::shared_ptr<FileStoreCommit>(std::move(commit)));
    const BinaryRow partition = CreateIntRow(10);

    std::vector<std::shared_ptr<IndexFileMeta>> new_index_files;
    new_index_files.push_back(CreateIndexFileMeta("bitmap-index-delete-1"));
    DataIncrement data_increment_1({}, {}, {}, std::move(new_index_files), {});
    std::shared_ptr<CommitMessage> msg_1 =
        std::make_shared<CommitMessageImpl>(partition, /*bucket=*/0, /*total_buckets=*/2,
                                            data_increment_1, CompactIncrement({}, {}, {}));
    ASSERT_OK(commit_impl->Commit({msg_1}, 1));

    std::vector<std::shared_ptr<IndexFileMeta>> deleted_index_files;
    deleted_index_files.push_back(CreateIndexFileMeta("bitmap-index-delete-1"));
    DataIncrement data_increment_2({}, {}, {}, {}, std::move(deleted_index_files));
    std::shared_ptr<CommitMessage> msg_2 =
        std::make_shared<CommitMessageImpl>(partition, /*bucket=*/0, /*total_buckets=*/2,
                                            data_increment_2, CompactIncrement({}, {}, {}));
    ASSERT_OK(commit_impl->Commit({msg_2}, 2));

    ASSERT_OK_AND_ASSIGN(Snapshot snapshot, commit_impl->snapshot_manager_->LoadSnapshot(2));
    ASSERT_TRUE(snapshot.IndexManifest());

    std::vector<IndexManifestEntry> index_entries;
    ASSERT_OK(commit_impl->index_manifest_file_->Read(snapshot.IndexManifest().value(),
                                                      /*filter=*/nullptr,
                                                      /*file_size=*/std::nullopt, &index_entries));
    ASSERT_TRUE(index_entries.empty());
}

TEST_F(FileStoreCommitImplTest, TestCommitWithCompactDeletedIndexFiles) {
    CommitContextBuilder context_builder(table_path_, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> commit_context,
                         context_builder.AddOption(Options::MANIFEST_TARGET_FILE_SIZE, "8mb")
                             .AddOption(Options::FILE_SYSTEM, "local")
                             .IgnoreEmptyCommit(true)
                             .Finish());

    ASSERT_OK_AND_ASSIGN(auto commit, FileStoreCommit::Create(std::move(commit_context)));
    auto commit_impl = std::dynamic_pointer_cast<FileStoreCommitImpl>(
        std::shared_ptr<FileStoreCommit>(std::move(commit)));
    const BinaryRow partition = CreateIntRow(10);

    std::vector<std::shared_ptr<IndexFileMeta>> new_index_files;
    new_index_files.push_back(CreateIndexFileMeta("bitmap-index-compact-delete-1"));
    DataIncrement data_increment_1({}, {}, {}, std::move(new_index_files), {});
    std::shared_ptr<CommitMessage> msg_1 =
        std::make_shared<CommitMessageImpl>(partition, /*bucket=*/0, /*total_buckets=*/2,
                                            data_increment_1, CompactIncrement({}, {}, {}));
    ASSERT_OK(commit_impl->Commit({msg_1}, 1));

    std::vector<std::shared_ptr<IndexFileMeta>> deleted_index_files;
    deleted_index_files.push_back(CreateIndexFileMeta("bitmap-index-compact-delete-1"));
    DataIncrement data_increment_2({}, {}, {});
    CompactIncrement compact_increment({}, {}, {}, {}, std::move(deleted_index_files));
    std::shared_ptr<CommitMessage> msg_2 = std::make_shared<CommitMessageImpl>(
        partition, /*bucket=*/0, /*total_buckets=*/2, data_increment_2, compact_increment);
    ASSERT_OK(commit_impl->Commit({msg_2}, 2));

    ASSERT_OK_AND_ASSIGN(Snapshot snapshot, commit_impl->snapshot_manager_->LoadSnapshot(2));
    ASSERT_EQ(Snapshot::CommitKind::Compact(), snapshot.GetCommitKind());
    ASSERT_TRUE(snapshot.IndexManifest());

    std::vector<IndexManifestEntry> index_entries;
    ASSERT_OK(commit_impl->index_manifest_file_->Read(snapshot.IndexManifest().value(),
                                                      /*filter=*/nullptr,
                                                      /*file_size=*/std::nullopt, &index_entries));
    ASSERT_TRUE(index_entries.empty());
}

TEST_F(FileStoreCommitImplTest, TestOverwriteWithCompactIndexFiles) {
    CommitContextBuilder context_builder(table_path_, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> commit_context,
                         context_builder.AddOption(Options::MANIFEST_TARGET_FILE_SIZE, "8mb")
                             .AddOption(Options::FILE_SYSTEM, "local")
                             .Finish());

    ASSERT_OK_AND_ASSIGN(auto commit, FileStoreCommit::Create(std::move(commit_context)));
    auto commit_impl = std::dynamic_pointer_cast<FileStoreCommitImpl>(
        std::shared_ptr<FileStoreCommit>(std::move(commit)));
    const BinaryRow partition = CreateIntRow(10);

    std::vector<std::shared_ptr<IndexFileMeta>> compact_index_files;
    compact_index_files.push_back(CreateIndexFileMeta("bitmap-index-compact-1"));
    DataIncrement data_increment({}, {}, {});
    CompactIncrement compact_increment({}, {}, {}, std::move(compact_index_files), {});
    std::shared_ptr<CommitMessage> msg = std::make_shared<CommitMessageImpl>(
        partition, /*bucket=*/0, /*total_buckets=*/2, data_increment, compact_increment);

    ASSERT_OK(commit_impl->Overwrite({}, {msg}, 1));

    ASSERT_OK_AND_ASSIGN(Snapshot compact_snapshot,
                         commit_impl->snapshot_manager_->LoadSnapshot(1));
    ASSERT_EQ(Snapshot::CommitKind::Compact(), compact_snapshot.GetCommitKind());
    ASSERT_TRUE(compact_snapshot.IndexManifest());

    std::vector<IndexManifestEntry> index_entries;
    ASSERT_OK(commit_impl->index_manifest_file_->Read(compact_snapshot.IndexManifest().value(),
                                                      /*filter=*/nullptr,
                                                      /*file_size=*/std::nullopt, &index_entries));
    ASSERT_EQ(1u, index_entries.size());
    ASSERT_EQ("bitmap-index-compact-1", index_entries[0].index_file->FileName());
}

TEST_F(FileStoreCommitImplTest, TestFilterAndOverwrite) {
    CommitContextBuilder context_builder(table_path_, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> commit_context,
                         context_builder.AddOption(Options::MANIFEST_TARGET_FILE_SIZE, "8mb")
                             .AddOption(Options::FILE_SYSTEM, "local")
                             .Finish());

    ASSERT_OK_AND_ASSIGN(auto commit, FileStoreCommit::Create(std::move(commit_context)));
    auto commit_impl = std::dynamic_pointer_cast<FileStoreCommitImpl>(
        std::shared_ptr<FileStoreCommit>(std::move(commit)));
    std::vector<std::string> data_files = {
        "/f1=10/bucket-0/data-51a45441-6037-4af3-b67b-5cefd75dc6f2-0.orc",
        "/f1=10/bucket-1/data-6828284c-e707-49b5-af6b-69be79af120c-0.orc",
        "/f1=20/bucket-0/data-8dc7f04c-3c98-48b2-9d56-834d746c4a40-0.orc",
        "/f1=10/bucket-1/data-fd1d2255-43f2-4534-b4cc-08b29e662940-0.orc",
        "/f1=20/bucket-0/data-7b3f4cc7-116b-4d2f-9c62-5dadc1f11bcb-0.orc"};
    ASSERT_OK(PrepareFakeFiles(data_files));

    std::vector<std::shared_ptr<CommitMessage>> msgs1 =
        GetCommitMessages(paimon::test::GetDataDir() +
                              "/orc/append_09.db/append_09/commit_messages/commit_messages-01",
                          /*version=*/3);

    ASSERT_OK_AND_ASSIGN(int32_t actual_commit, commit_impl->FilterAndOverwrite({}, msgs1, 1, 10));
    ASSERT_EQ(1, actual_commit);
    ASSERT_OK_AND_ASSIGN(actual_commit, commit_impl->FilterAndOverwrite({}, msgs1, 1, 5));
    ASSERT_EQ(0, actual_commit);

    ASSERT_OK_AND_ASSIGN(auto snapshot1, commit_impl->snapshot_manager_->LatestSnapshot());
    ASSERT_TRUE(snapshot1);
    ASSERT_TRUE(snapshot1.value().Watermark());
    ASSERT_EQ(10, snapshot1.value().Watermark().value());
    ASSERT_OK_AND_ASSIGN(auto entries1, commit_impl->GetAllFiles(snapshot1.value(), {}));
    ASSERT_EQ(3u, entries1.size());
    std::set<std::string> file_names = CollectFileNames(entries1);
    ASSERT_TRUE(IsStringInSet(file_names, "data-51a45441-6037-4af3-b67b-5cefd75dc6f2-0.orc"));
    ASSERT_TRUE(IsStringInSet(file_names, "data-6828284c-e707-49b5-af6b-69be79af120c-0.orc"));
    ASSERT_TRUE(IsStringInSet(file_names, "data-8dc7f04c-3c98-48b2-9d56-834d746c4a40-0.orc"));

    std::vector<std::shared_ptr<CommitMessage>> msgs2 =
        GetCommitMessages(paimon::test::GetDataDir() +
                              "/orc/append_09.db/append_09/commit_messages/commit_messages-02",
                          /*version=*/3);
    ASSERT_OK_AND_ASSIGN(actual_commit, commit_impl->FilterAndOverwrite({}, msgs2, 2, 20));
    ASSERT_EQ(1, actual_commit);
    ASSERT_OK_AND_ASSIGN(auto snapshot2, commit_impl->snapshot_manager_->LatestSnapshot());
    ASSERT_TRUE(snapshot2);
    ASSERT_TRUE(snapshot2.value().Watermark());
    ASSERT_EQ(20, snapshot2.value().Watermark().value());
    ASSERT_OK_AND_ASSIGN(auto entries2, commit_impl->GetAllFiles(snapshot2.value(), {}));
    file_names = CollectFileNames(entries2);
    ASSERT_TRUE(IsStringInSet(file_names, "data-fd1d2255-43f2-4534-b4cc-08b29e662940-0.orc"));
    ASSERT_TRUE(IsStringInSet(file_names, "data-7b3f4cc7-116b-4d2f-9c62-5dadc1f11bcb-0.orc"));
}

TEST_F(FileStoreCommitImplTest, TestFilterAndOverwriteWithCompactIndexFiles) {
    CommitContextBuilder context_builder(table_path_, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> commit_context,
                         context_builder.AddOption(Options::MANIFEST_TARGET_FILE_SIZE, "8mb")
                             .AddOption(Options::FILE_SYSTEM, "local")
                             .Finish());

    ASSERT_OK_AND_ASSIGN(auto commit, FileStoreCommit::Create(std::move(commit_context)));
    auto commit_impl = std::dynamic_pointer_cast<FileStoreCommitImpl>(
        std::shared_ptr<FileStoreCommit>(std::move(commit)));
    const BinaryRow partition = CreateIntRow(10);

    std::vector<std::shared_ptr<IndexFileMeta>> compact_index_files;
    compact_index_files.push_back(CreateIndexFileMeta("bitmap-index-filter-compact-1"));
    DataIncrement data_increment({}, {}, {});
    CompactIncrement compact_increment({}, {}, {}, std::move(compact_index_files), {});
    std::shared_ptr<CommitMessage> msg = std::make_shared<CommitMessageImpl>(
        partition, /*bucket=*/0, /*total_buckets=*/2, data_increment, compact_increment);

    ASSERT_OK_AND_ASSIGN(int32_t actual_commit, commit_impl->FilterAndOverwrite({}, {msg}, 1, 10));
    ASSERT_EQ(1, actual_commit);
    ASSERT_OK_AND_ASSIGN(actual_commit, commit_impl->FilterAndOverwrite({}, {msg}, 1, 5));
    ASSERT_EQ(0, actual_commit);

    ASSERT_OK_AND_ASSIGN(Snapshot compact_snapshot,
                         commit_impl->snapshot_manager_->LoadSnapshot(1));
    ASSERT_EQ(Snapshot::CommitKind::Compact(), compact_snapshot.GetCommitKind());
    ASSERT_TRUE(compact_snapshot.Watermark());
    ASSERT_EQ(10, compact_snapshot.Watermark().value());
    ASSERT_TRUE(compact_snapshot.IndexManifest());

    std::vector<IndexManifestEntry> index_entries;
    ASSERT_OK(commit_impl->index_manifest_file_->Read(compact_snapshot.IndexManifest().value(),
                                                      /*filter=*/nullptr,
                                                      /*file_size=*/std::nullopt, &index_entries));
    ASSERT_EQ(1u, index_entries.size());
    ASSERT_EQ("bitmap-index-filter-compact-1", index_entries[0].index_file->FileName());
}

TEST_F(FileStoreCommitImplTest, TestOverwriteWithSpecifyPartition) {
    CommitContextBuilder context_builder(table_path_, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> commit_context,
                         context_builder.AddOption(Options::MANIFEST_TARGET_FILE_SIZE, "8mb")
                             .AddOption(Options::FILE_SYSTEM, "local")
                             .Finish());

    ASSERT_OK_AND_ASSIGN(auto commit, FileStoreCommit::Create(std::move(commit_context)));
    auto commit_impl = std::dynamic_pointer_cast<FileStoreCommitImpl>(
        std::shared_ptr<FileStoreCommit>(std::move(commit)));

    std::vector<std::shared_ptr<CommitMessage>> msgs1 =
        GetCommitMessages(paimon::test::GetDataDir() +
                              "/orc/append_09.db/append_09/commit_messages/commit_messages-01",
                          /*version=*/3);

    ASSERT_OK(commit_impl->Commit(msgs1, 1));

    std::vector<std::shared_ptr<CommitMessage>> msgs2 =
        GetCommitMessages(paimon::test::GetDataDir() +
                              "/orc/append_09.db/append_09/commit_messages/commit_messages-02",
                          /*version=*/3);

    std::map<std::string, std::string> partitions;
    partitions["f1"] = "10";
    ASSERT_OK(commit_impl->Overwrite(partitions, msgs2, 2));
    ASSERT_OK_AND_ASSIGN(auto snapshot1, commit_impl->snapshot_manager_->LatestSnapshot());
    ASSERT_OK_AND_ASSIGN(auto entries1, commit_impl->GetAllFiles(snapshot1.value(), {}));
    ASSERT_EQ(2u, entries1.size());
    std::set<std::string> file_names = CollectFileNames(entries1);
    ASSERT_TRUE(IsStringInSet(file_names, "data-fd1d2255-43f2-4534-b4cc-08b29e662940-0.orc"));
    ASSERT_TRUE(IsStringInSet(file_names, "data-7b3f4cc7-116b-4d2f-9c62-5dadc1f11bcb-0.orc"));
}

TEST_F(FileStoreCommitImplTest, TestOverwriteWithSameFile) {
    CommitContextBuilder context_builder(table_path_, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> commit_context,
                         context_builder.AddOption(Options::MANIFEST_TARGET_FILE_SIZE, "8mb")
                             .AddOption(Options::FILE_SYSTEM, "local")
                             .Finish());

    ASSERT_OK_AND_ASSIGN(auto commit, FileStoreCommit::Create(std::move(commit_context)));
    auto commit_impl = std::dynamic_pointer_cast<FileStoreCommitImpl>(
        std::shared_ptr<FileStoreCommit>(std::move(commit)));

    std::vector<std::shared_ptr<CommitMessage>> msgs1 =
        GetCommitMessages(paimon::test::GetDataDir() +
                              "/orc/append_09.db/append_09/commit_messages/commit_messages-01",
                          /*version=*/3);

    ASSERT_OK(commit_impl->Commit(msgs1, 1));
    ASSERT_OK_AND_ASSIGN(auto snapshot1, commit_impl->snapshot_manager_->LatestSnapshot());
    ASSERT_OK_AND_ASSIGN(auto entries1, commit_impl->GetAllFiles(snapshot1.value(), {}));
    ASSERT_EQ(3u, entries1.size());
    std::set<std::string> file_names = CollectFileNames(entries1);
    ASSERT_TRUE(IsStringInSet(file_names, "data-51a45441-6037-4af3-b67b-5cefd75dc6f2-0.orc"));
    ASSERT_TRUE(IsStringInSet(file_names, "data-6828284c-e707-49b5-af6b-69be79af120c-0.orc"));
    ASSERT_TRUE(IsStringInSet(file_names, "data-8dc7f04c-3c98-48b2-9d56-834d746c4a40-0.orc"));

    // Java parity: overwrite provider adds DELETE(old) + ADD(newChanges) without dedup,
    // so same-file overwrite fails on duplicate add.
    ASSERT_NOK_WITH_MSG(commit_impl->Overwrite({}, msgs1, 2), "Trying to add file");
}

TEST_F(FileStoreCommitImplTest, TestAppendDiscardDuplicateFiles) {
    CommitContextBuilder context_builder(table_path_, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> commit_context,
                         context_builder.AddOption(Options::MANIFEST_TARGET_FILE_SIZE, "8mb")
                             .AddOption(Options::FILE_SYSTEM, "local")
                             .AddOption(Options::COMMIT_DISCARD_DUPLICATE_FILES, "true")
                             .Finish());

    ASSERT_OK_AND_ASSIGN(auto commit, FileStoreCommit::Create(std::move(commit_context)));
    auto commit_impl = std::dynamic_pointer_cast<FileStoreCommitImpl>(
        std::shared_ptr<FileStoreCommit>(std::move(commit)));

    std::vector<std::shared_ptr<CommitMessage>> msgs =
        GetCommitMessages(paimon::test::GetDataDir() +
                              "/orc/append_09.db/append_09/commit_messages/commit_messages-01",
                          /*version=*/3);

    ASSERT_OK(commit_impl->Commit(msgs, 1));
    ASSERT_OK_AND_ASSIGN(auto snapshot1, commit_impl->snapshot_manager_->LatestSnapshot());
    ASSERT_OK_AND_ASSIGN(auto entries1, commit_impl->GetAllFiles(snapshot1.value(), {}));
    std::set<std::string> file_names_before = CollectFileNames(entries1);
    ASSERT_FALSE(file_names_before.empty());

    // Committing exactly the same append files should be accepted and filtered out when
    // commit.discard-duplicate-files=true.
    ASSERT_OK(commit_impl->Commit(msgs, 2));
    ASSERT_OK_AND_ASSIGN(auto snapshot2, commit_impl->snapshot_manager_->LatestSnapshot());
    ASSERT_OK_AND_ASSIGN(auto entries2, commit_impl->GetAllFiles(snapshot2.value(), {}));
    std::set<std::string> file_names_after = CollectFileNames(entries2);
    ASSERT_EQ(file_names_before, file_names_after);
}

TEST_F(FileStoreCommitImplTest, TestCommitWithIOException) {
    CommitContextBuilder context_builder(table_path_, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> commit_context,
                         context_builder.AddOption(Options::MANIFEST_TARGET_FILE_SIZE, "8mb")
                             .AddOption(Options::FILE_SYSTEM, "local")
                             .Finish());
    ASSERT_OK_AND_ASSIGN(auto commit, FileStoreCommit::Create(std::move(commit_context)));

    std::vector<std::shared_ptr<CommitMessage>> msgs =
        GetCommitMessages(paimon::test::GetDataDir() +
                              "/orc/append_09.db/append_09/commit_messages/"
                              "commit_messages-01",
                          /*version=*/3);
    ASSERT_GT(msgs.size(), 0);
    // commit first snapshot
    ASSERT_OK(commit->Commit(msgs));
    std::shared_ptr<Metrics> metrics = commit->GetCommitMetrics();
    ASSERT_TRUE(metrics);
    ASSERT_OK_AND_ASSIGN(uint64_t counter,
                         metrics->GetCounter(CommitMetrics::LAST_COMMIT_ATTEMPTS));
    ASSERT_EQ(1u, counter);
    ASSERT_OK_AND_ASSIGN(
        bool exist, file_system_->Exists(PathUtil::JoinPath(table_path_, "snapshot/snapshot-1")));
    ASSERT_TRUE(exist);

    bool commit_run_complete = false;
    auto io_hook = IOHook::GetInstance();
    for (size_t i = 0; i < 500; i++) {
        auto tmp_dir = UniqueTestDirectory::Create();
        ASSERT_TRUE(TestUtil::CopyDirectory(table_path_, tmp_dir->Str()));
        std::string tmp_table_path = tmp_dir->Str();
        ScopeGuard guard([&io_hook]() { io_hook->Clear(); });
        io_hook->Reset(i, IOHook::Mode::RETURN_ERROR);
        CommitContextBuilder context_builder2(tmp_table_path, "commit_user_1");
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> commit_context2,
                             context_builder2.AddOption(Options::MANIFEST_TARGET_FILE_SIZE, "8mb")
                                 .AddOption(Options::FILE_SYSTEM, "local")
                                 .Finish());
        auto commit2 = FileStoreCommit::Create(std::move(commit_context2));
        CHECK_HOOK_STATUS(commit2.status(), i);
        CHECK_HOOK_STATUS(commit2.value()->Commit(msgs), i);
        commit_run_complete = true;
        io_hook->Clear();
        ASSERT_OK_AND_ASSIGN(bool exist2, file_system_->Exists(PathUtil::JoinPath(
                                              tmp_table_path, "snapshot/snapshot-2")));
        ASSERT_TRUE(exist2);
        break;
    }
    ASSERT_TRUE(commit_run_complete);
}

TEST_F(FileStoreCommitImplTest, TestObjectStoreAllowedWithRESTCatalogCommit) {
    // Verify: the object store check in FileStoreCommit::Create is skipped when
    // UseRESTCatalogCommit is true. We can't use an actual oss:// path in unit
    // tests (LocalFileSystem rejects the scheme), but we verify the condition
    // by confirming that the "enable-object-store-commit-in-inte-test" flag is
    // not needed when UseRESTCatalogCommit is enabled. End-to-end oss:// testing
    // is covered by duckdb-paimon integration tests.
    ASSERT_OK_AND_ASSIGN(bool is_oss, FileSystem::IsObjectStore("oss://bucket/path"));
    ASSERT_TRUE(is_oss);

    // REST commit with local path should work without the object store flag
    CommitContextBuilder builder(table_path_, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(auto ctx, builder.UseRESTCatalogCommit(true).Finish());
    ASSERT_OK_AND_ASSIGN(auto commit, FileStoreCommit::Create(std::move(ctx)));

    std::vector<std::shared_ptr<CommitMessage>> msgs = CommitMessagesOfRound(1);
    ASSERT_OK(commit->Commit(msgs));
    ASSERT_OK_AND_ASSIGN(auto json, commit->GetLastCommitTableRequest());
    ASSERT_FALSE(json.empty());

    auto catalog = CreateCatalog();
    CommitContextBuilder catalog_builder(table_path_, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(auto catalog_ctx,
                         catalog_builder.WithCatalog(catalog, Identifier("db", "tbl")).Finish());
    ASSERT_OK_AND_ASSIGN(auto catalog_commit, FileStoreCommit::Create(std::move(catalog_ctx)));
    ASSERT_OK(catalog_commit->Commit(msgs));
    ASSERT_EQ(catalog->CommitCalls().size(), 1u);

    const std::string object_store_path = "oss://bucket/db.db/tbl";
    ASSERT_OK_AND_ASSIGN(bool path_is_object_store, FileSystem::IsObjectStore(object_store_path));
    ASSERT_TRUE(path_is_object_store);
    auto object_store_catalog = CreateCatalog();
    object_store_catalog->SetFileSystem(file_system_);
    CommitContextBuilder object_store_builder(object_store_path, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(
        auto object_store_ctx,
        object_store_builder.WithCatalog(object_store_catalog, Identifier("db", "tbl")).Finish());
    ASSERT_OK(FileStoreCommit::Create(std::move(object_store_ctx)));

    CommitContextBuilder plain_builder(object_store_path, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(auto plain_ctx, plain_builder.WithFileSystem(file_system_).Finish());
    ASSERT_NOK_WITH_MSG(FileStoreCommit::Create(std::move(plain_ctx)),
                        "invalid scheme oss for local file system");

    auto external_catalog = CreateCatalog();
    external_catalog->SetFileSystem(file_system_);
    external_catalog->SetManagesTableSnapshots(false);
    CommitContextBuilder ext_object_store_builder(object_store_path, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<CommitContext> ext_object_store_ctx,
        ext_object_store_builder.WithCatalog(external_catalog, Identifier("db", "tbl")).Finish());
    Status ext_object_store_status =
        FileStoreCommit::Create(std::move(ext_object_store_ctx)).status();
    ASSERT_TRUE(ext_object_store_status.IsNotImplemented()) << ext_object_store_status.ToString();
    ASSERT_NOK_WITH_MSG(ext_object_store_status,
                        "commit operation does not support object store file system for now");
}

TEST_F(FileStoreCommitImplTest, TestExternalVersionManagedCatalogCommit) {
    std::vector<std::shared_ptr<CommitMessage>> msgs = CommitMessagesOfRound(1);

    auto external_catalog = CreateCatalog();
    external_catalog->SetFileSystem(file_system_);
    external_catalog->SetManagesTableSnapshots(false);

    CommitContextBuilder ext_local_builder(table_path_, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<CommitContext> ext_local_ctx,
        ext_local_builder.WithCatalog(external_catalog, Identifier("db", "tbl")).Finish());
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreCommit> ext_local_commit,
                         FileStoreCommit::Create(std::move(ext_local_ctx)));
    ASSERT_OK(ext_local_commit->Commit(msgs, /*commit_identifier=*/2));
    ASSERT_TRUE(external_catalog->LoadSnapshotIdentifiers().empty());
    ASSERT_TRUE(external_catalog->CommitCalls().empty());
    SnapshotManager local_snapshot_manager(file_system_, table_path_);
    ASSERT_OK_AND_ASSIGN(std::optional<Snapshot> latest_local,
                         local_snapshot_manager.LatestSnapshot());
    ASSERT_TRUE(latest_local.has_value());
    ASSERT_EQ(1, latest_local.value().Id());

    auto ext_commit_impl = dynamic_cast<FileStoreCommitImpl*>(ext_local_commit.get());
    ASSERT_NE(nullptr, ext_commit_impl);
    ManifestEntry delete_unpublished = CreateManifestEntry("deleted-schema-1", FileKind::Delete());
    ASSERT_OK(ext_commit_impl->CheckReferencedSchemasArePublished({delete_unpublished}, {}));
    ManifestEntry add_unpublished = CreateManifestEntry("added-schema-1", FileKind::Add());
    ASSERT_NOK_WITH_MSG(ext_commit_impl->CheckReferencedSchemasArePublished({add_unpublished}, {}),
                        "schema 1");
    ASSERT_NOK_WITH_MSG(ext_commit_impl->CheckReferencedSchemasArePublished({}, {add_unpublished}),
                        "schema 1");

    external_catalog->CheckTableUuid();
    CommitContextBuilder ext_stale_uuid_builder(table_path_, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<CommitContext> ext_stale_uuid_ctx,
        ext_stale_uuid_builder.WithCatalog(external_catalog, Identifier("db", "tbl"))
            .WithTableId("stale-uuid")
            .Finish());
    Status ext_stale_uuid_status = FileStoreCommit::Create(std::move(ext_stale_uuid_ctx)).status();
    ASSERT_TRUE(ext_stale_uuid_status.IsInvalid()) << ext_stale_uuid_status.ToString();
    ASSERT_NOK_WITH_MSG(ext_stale_uuid_status, "stale-uuid");
    ASSERT_NOK_WITH_MSG(ext_stale_uuid_status, "db.tbl");

    external_catalog->SetManagesTableSnapshots(Status::IOError("catalog unreachable"));
    CommitContextBuilder ext_error_builder(table_path_, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<CommitContext> ext_error_ctx,
        ext_error_builder.WithCatalog(external_catalog, Identifier("db", "tbl")).Finish());
    Status ext_error_status = FileStoreCommit::Create(std::move(ext_error_ctx)).status();
    ASSERT_TRUE(ext_error_status.IsIOError()) << ext_error_status.ToString();
    ASSERT_NOK_WITH_MSG(ext_error_status, "catalog unreachable");
}

TEST_F(FileStoreCommitImplTest, TestFixedBucketPKTableCommitAllowed) {
    auto pk_dir = UniqueTestDirectory::Create();
    ASSERT_TRUE(pk_dir);
    std::string pk_root = pk_dir->Str();
    ASSERT_OK_AND_ASSIGN(auto catalog, Catalog::Create(pk_root, {}));
    ASSERT_OK(catalog->CreateDatabase("db", {}, false));

    arrow::Schema pk_schema(
        {arrow::field("pk", arrow::int32()), arrow::field("val", arrow::utf8())});
    ::ArrowSchema arrow_schema;
    ASSERT_TRUE(arrow::ExportSchema(pk_schema, &arrow_schema).ok());
    std::map<std::string, std::string> table_options = {{Options::BUCKET, "4"}};
    ASSERT_OK(catalog->CreateTable(Identifier("db", "pk_tbl"), &arrow_schema,
                                   /*partition_keys=*/{}, /*primary_keys=*/{"pk"}, table_options,
                                   /*ignore_if_exists=*/false));

    std::string pk_table_path = PathUtil::JoinPath(pk_root, "db.db/pk_tbl");

    CommitContextBuilder builder(pk_table_path, "test_user");
    builder.AddOption(Options::FILE_SYSTEM, "local").UseRESTCatalogCommit(true);
    ASSERT_OK_AND_ASSIGN(auto commit_context, builder.Finish());
    ASSERT_OK_AND_ASSIGN(auto committer, FileStoreCommit::Create(std::move(commit_context)));
    ASSERT_TRUE(committer != nullptr);
}

TEST_F(FileStoreCommitImplTest, ValidateCommitOptionsRejectsUnsupportedOptions) {
    const std::vector<std::string> unsupported_keys = {"commit.strict-mode.last-safe-snapshot",
                                                       "sequence.snapshot-ordering",
                                                       Options::PK_CLUSTERING_OVERRIDE};
    for (const auto& key : unsupported_keys) {
        ASSERT_OK_AND_ASSIGN(CoreOptions options, CoreOptions::FromMap({{key, "true"}}));
        ASSERT_NOK_WITH_MSG(FileStoreCommitImpl::ValidateCommitOptions(options),
                            "not supported by C++ commit path");
    }

    // Supported options should validate successfully.
    ASSERT_OK_AND_ASSIGN(CoreOptions ok_options,
                         CoreOptions::FromMap({{Options::FILE_SYSTEM, "local"}}));
    ASSERT_OK(FileStoreCommitImpl::ValidateCommitOptions(ok_options));
}

TEST_F(FileStoreCommitImplTest, ValidateCommitOptionsAllowsManifestDeleteFileDropStats) {
    for (const std::string value : {"false", "true"}) {
        ASSERT_OK_AND_ASSIGN(
            CoreOptions options,
            CoreOptions::FromMap({{Options::MANIFEST_DELETE_FILE_DROP_STATS, value}}));
        ASSERT_OK(FileStoreCommitImpl::ValidateCommitOptions(options));
    }
}

TEST_F(FileStoreCommitImplTest, TestGetAllFilesKeepsValueStats) {
    CommitContextBuilder context_builder(table_path_, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> commit_context,
                         context_builder.AddOption(Options::MANIFEST_TARGET_FILE_SIZE, "8mb")
                             .AddOption(Options::MANIFEST_DELETE_FILE_DROP_STATS, "true")
                             .AddOption(Options::FILE_SYSTEM, "local")
                             .Finish());
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreCommit> commit,
                         FileStoreCommit::Create(std::move(commit_context)));
    auto commit_impl = dynamic_cast<FileStoreCommitImpl*>(commit.get());
    ASSERT_TRUE(commit_impl);

    std::vector<std::shared_ptr<CommitMessage>> messages =
        GetCommitMessages(paimon::test::GetDataDir() +
                              "/orc/append_09.db/append_09/commit_messages/commit_messages-01",
                          /*version=*/3);
    ASSERT_OK(commit_impl->Commit(messages, /*commit_identifier=*/1));

    ASSERT_OK_AND_ASSIGN(std::optional<Snapshot> latest,
                         commit_impl->snapshot_manager_->LatestSnapshot());
    ASSERT_TRUE(latest.has_value());
    ASSERT_OK_AND_ASSIGN(std::vector<ManifestEntry> entries,
                         commit_impl->GetAllFiles(latest.value(), /*partitions=*/{}));
    ASSERT_FALSE(entries.empty());
    for (const ManifestEntry& entry : entries) {
        ASSERT_FALSE(entry.File()->value_stats == SimpleStats::EmptyStats());
    }
}

TEST_F(FileStoreCommitImplTest, TestOverwriteDropsDeleteFileStats) {
    CommitContextBuilder context_builder(table_path_, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> commit_context,
                         context_builder.AddOption(Options::MANIFEST_TARGET_FILE_SIZE, "8mb")
                             .AddOption(Options::MANIFEST_DELETE_FILE_DROP_STATS, "true")
                             .AddOption(Options::FILE_SYSTEM, "local")
                             .Finish());
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreCommit> commit,
                         FileStoreCommit::Create(std::move(commit_context)));
    auto commit_impl = dynamic_cast<FileStoreCommitImpl*>(commit.get());
    ASSERT_TRUE(commit_impl);

    std::vector<std::shared_ptr<CommitMessage>> first_commit =
        GetCommitMessages(paimon::test::GetDataDir() +
                              "/orc/append_09.db/append_09/commit_messages/commit_messages-01",
                          /*version=*/3);
    ASSERT_OK(commit_impl->Commit(first_commit, /*commit_identifier=*/1));

    std::vector<std::shared_ptr<CommitMessage>> overwrite_commit =
        GetCommitMessages(paimon::test::GetDataDir() +
                              "/orc/append_09.db/append_09/commit_messages/commit_messages-02",
                          /*version=*/3);
    ASSERT_OK(commit_impl->Overwrite({}, overwrite_commit, /*commit_identifier=*/2));

    ASSERT_OK_AND_ASSIGN(std::optional<Snapshot> latest,
                         commit_impl->snapshot_manager_->LatestSnapshot());
    ASSERT_TRUE(latest.has_value());
    std::vector<ManifestFileMeta> delta_manifests;
    ASSERT_OK(commit_impl->manifest_list_->ReadDeltaManifests(latest.value(), &delta_manifests));
    std::vector<ManifestEntry> delta_entries;
    for (const ManifestFileMeta& manifest : delta_manifests) {
        ASSERT_OK(commit_impl->manifest_file_->Read(manifest.FileName(), /*filter=*/nullptr,
                                                    /*file_size=*/std::nullopt, &delta_entries));
    }

    int32_t add_count = 0;
    int32_t delete_count = 0;
    for (const ManifestEntry& entry : delta_entries) {
        if (entry.Kind() == FileKind::Delete()) {
            ++delete_count;
            ASSERT_EQ(SimpleStats::EmptyStats(), entry.File()->value_stats);
            ASSERT_TRUE(entry.File()->value_stats_cols.has_value());
            ASSERT_TRUE(entry.File()->value_stats_cols->empty());
        } else if (entry.Kind() == FileKind::Add()) {
            ++add_count;
            ASSERT_FALSE(entry.File()->value_stats == SimpleStats::EmptyStats());
        }
    }
    ASSERT_GT(delete_count, 0);
    ASSERT_GT(add_count, 0);

    std::vector<BinaryRow> changed_partitions;
    changed_partitions.reserve(delta_entries.size());
    for (const ManifestEntry& entry : delta_entries) {
        changed_partitions.push_back(entry.Partition());
    }
    ASSERT_OK_AND_ASSIGN(
        std::vector<ManifestEntry> incremental_entries,
        commit_impl->commit_scanner_->ReadIncrementalEntries(latest.value(), changed_partitions));

    add_count = 0;
    delete_count = 0;
    for (const ManifestEntry& entry : incremental_entries) {
        if (entry.Kind() == FileKind::Delete()) {
            ++delete_count;
            ASSERT_EQ(SimpleStats::EmptyStats(), entry.File()->value_stats);
        } else if (entry.Kind() == FileKind::Add()) {
            ++add_count;
            ASSERT_FALSE(entry.File()->value_stats == SimpleStats::EmptyStats());
        }
    }
    ASSERT_GT(delete_count, 0);
    ASSERT_GT(add_count, 0);
}

TEST_F(FileStoreCommitImplTest, DropPartitionWithEmptyPartitionsFails) {
    CommitContextBuilder context_builder(table_path_, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> commit_context,
                         context_builder.AddOption(Options::FILE_SYSTEM, "local").Finish());
    ASSERT_OK_AND_ASSIGN(auto commit, FileStoreCommit::Create(std::move(commit_context)));
    ASSERT_NOK_WITH_MSG(commit->DropPartition({}, /*commit_identifier=*/1),
                        "partitions list cannot be empty");
}

TEST_F(FileStoreCommitImplTest, FilterAndCommitMultipleIdentifiersAndEmptyInput) {
    CommitContextBuilder context_builder(table_path_, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> commit_context,
                         context_builder.AddOption(Options::MANIFEST_TARGET_FILE_SIZE, "8mb")
                             .AddOption(Options::FILE_SYSTEM, "local")
                             .Finish());
    ASSERT_OK_AND_ASSIGN(auto commit, FileStoreCommit::Create(std::move(commit_context)));
    auto commit_impl = std::dynamic_pointer_cast<FileStoreCommitImpl>(
        std::shared_ptr<FileStoreCommit>(std::move(commit)));

    // Empty input map takes the FilterCommitted fast-exit path (nothing to commit).
    ASSERT_OK_AND_ASSIGN(int32_t committed_empty, commit_impl->FilterAndCommit({}, 1));
    ASSERT_EQ(0, committed_empty);

    std::vector<std::string> data_files = {
        "/f1=10/bucket-0/data-51a45441-6037-4af3-b67b-5cefd75dc6f2-0.orc",
        "/f1=10/bucket-1/data-6828284c-e707-49b5-af6b-69be79af120c-0.orc",
        "/f1=20/bucket-0/data-8dc7f04c-3c98-48b2-9d56-834d746c4a40-0.orc",
        "/f1=10/bucket-1/data-fd1d2255-43f2-4534-b4cc-08b29e662940-0.orc",
        "/f1=20/bucket-0/data-7b3f4cc7-116b-4d2f-9c62-5dadc1f11bcb-0.orc"};
    ASSERT_OK(PrepareFakeFiles(data_files));

    std::vector<std::shared_ptr<CommitMessage>> msgs1 =
        GetCommitMessages(paimon::test::GetDataDir() +
                              "/orc/append_09.db/append_09/commit_messages/commit_messages-01",
                          /*version=*/3);
    std::vector<std::shared_ptr<CommitMessage>> msgs2 =
        GetCommitMessages(paimon::test::GetDataDir() +
                              "/orc/append_09.db/append_09/commit_messages/commit_messages-02",
                          /*version=*/3);

    // Two identifiers in a single call exercises the sort-by-identifier comparator.
    std::map<int64_t, std::vector<std::shared_ptr<CommitMessage>>> inputs;
    inputs[2] = msgs2;
    inputs[1] = msgs1;
    ASSERT_OK_AND_ASSIGN(int32_t committed, commit_impl->FilterAndCommit(inputs, 5));
    ASSERT_EQ(2, committed);
}

TEST_F(FileStoreCommitImplTest, CheckFilesExistenceFailsForNonImplCommitMessage) {
    CommitContextBuilder context_builder(table_path_, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> commit_context,
                         context_builder.AddOption(Options::FILE_SYSTEM, "local").Finish());
    ASSERT_OK_AND_ASSIGN(auto commit, FileStoreCommit::Create(std::move(commit_context)));
    auto commit_impl = std::dynamic_pointer_cast<FileStoreCommitImpl>(
        std::shared_ptr<FileStoreCommit>(std::move(commit)));

    auto committable = std::make_shared<ManifestCommittable>(/*identifier=*/1);
    committable->AddFileCommittable(std::make_shared<CommitMessage>());
    ASSERT_NOK_WITH_MSG(commit_impl->CheckFilesExistence({committable}),
                        "fail to cast commit message to impl");
}

TEST_F(FileStoreCommitImplTest, CheckFilesExistenceCollectsIndexFilePaths) {
    CommitContextBuilder context_builder(table_path_, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> commit_context,
                         context_builder.AddOption(Options::FILE_SYSTEM, "local").Finish());
    ASSERT_OK_AND_ASSIGN(auto commit, FileStoreCommit::Create(std::move(commit_context)));
    auto commit_impl = std::dynamic_pointer_cast<FileStoreCommitImpl>(
        std::shared_ptr<FileStoreCommit>(std::move(commit)));
    const BinaryRow partition = CreateIntRow(10);

    // New index files from both the data increment and the compact increment must be
    // collected for the existence check.
    DataIncrement data_increment(/*new_files=*/{}, /*deleted_files=*/{}, /*changelog_files=*/{},
                                 /*new_index_files=*/{CreateIndexFileMeta("new-index-missing")},
                                 /*deleted_index_files=*/{});
    CompactIncrement compact_increment(
        /*compact_before=*/{}, /*compact_after=*/{}, /*changelog_files=*/{},
        /*new_index_files=*/{CreateIndexFileMeta("compact-index-missing")},
        /*deleted_index_files=*/{});
    std::shared_ptr<CommitMessage> message = std::make_shared<CommitMessageImpl>(
        partition, /*bucket=*/0, /*total_buckets=*/2, data_increment, compact_increment);

    auto committable = std::make_shared<ManifestCommittable>(/*identifier=*/1);
    committable->AddFileCommittable(message);
    // The referenced index files were never written, so the existence check reports them missing.
    ASSERT_NOK_WITH_MSG(commit_impl->CheckFilesExistence({committable}), "have been deleted");
}

TEST_F(FileStoreCommitImplTest, OverwriteStaticPartitionValidatesFileOwnership) {
    CommitContextBuilder context_builder(table_path_, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> commit_context,
                         context_builder.AddOption(Options::MANIFEST_TARGET_FILE_SIZE, "8mb")
                             .AddOption(Options::FILE_SYSTEM, "local")
                             .AddOption(Options::DYNAMIC_PARTITION_OVERWRITE, "false")
                             .Finish());
    ASSERT_OK_AND_ASSIGN(auto commit, FileStoreCommit::Create(std::move(commit_context)));
    auto commit_impl = std::dynamic_pointer_cast<FileStoreCommitImpl>(
        std::shared_ptr<FileStoreCommit>(std::move(commit)));

    // Files whose partition matches the overwrite target are accepted.
    DataIncrement matching_increment({CreateAppendDataFileMeta("static-f1-10", 1)}, {}, {});
    std::shared_ptr<CommitMessage> matching_msg =
        std::make_shared<CommitMessageImpl>(CreateIntRow(10), /*bucket=*/0, /*total_buckets=*/2,
                                            matching_increment, CompactIncrement({}, {}, {}));
    ASSERT_OK(commit_impl->Overwrite({{"f1", "10"}}, {matching_msg}, /*commit_identifier=*/1));

    // Files belonging to a different partition than the overwrite target are rejected.
    DataIncrement mismatching_increment({CreateAppendDataFileMeta("static-f1-20", 1)}, {}, {});
    std::shared_ptr<CommitMessage> mismatching_msg =
        std::make_shared<CommitMessageImpl>(CreateIntRow(20), /*bucket=*/0, /*total_buckets=*/2,
                                            mismatching_increment, CompactIncrement({}, {}, {}));
    ASSERT_NOK_WITH_MSG(
        commit_impl->Overwrite({{"f1", "10"}}, {mismatching_msg}, /*commit_identifier=*/2),
        "does not belong to this partition");
}

TEST_F(FileStoreCommitImplTest, OverwriteWithChangelogFilesLogsWarning) {
    CommitContextBuilder context_builder(table_path_, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> commit_context,
                         context_builder.AddOption(Options::MANIFEST_TARGET_FILE_SIZE, "8mb")
                             .AddOption(Options::FILE_SYSTEM, "local")
                             .Finish());
    ASSERT_OK_AND_ASSIGN(auto commit, FileStoreCommit::Create(std::move(commit_context)));
    auto commit_impl = std::dynamic_pointer_cast<FileStoreCommitImpl>(
        std::shared_ptr<FileStoreCommit>(std::move(commit)));
    const BinaryRow partition = CreateIntRow(10);

    // Overwrite ignores changelog files but emits a warning listing them.
    DataIncrement data_increment(
        /*new_files=*/{CreateAppendDataFileMeta("overwrite-with-changelog", 1)},
        /*deleted_files=*/{},
        /*changelog_files=*/{CreateAppendDataFileMeta("ignored-append-changelog", 1)},
        /*new_index_files=*/{}, /*deleted_index_files=*/{});
    CompactIncrement compact_increment(
        /*compact_before=*/{}, /*compact_after=*/{},
        /*changelog_files=*/{CreateAppendDataFileMeta("ignored-compact-changelog", 1)});
    std::shared_ptr<CommitMessage> message = std::make_shared<CommitMessageImpl>(
        partition, /*bucket=*/0, /*total_buckets=*/2, data_increment, compact_increment);

    ASSERT_OK(commit_impl->Overwrite({}, {message}, /*commit_identifier=*/1));
    ASSERT_OK_AND_ASSIGN(std::optional<Snapshot> snapshot,
                         commit_impl->snapshot_manager_->LatestSnapshot());
    ASSERT_TRUE(snapshot.has_value());
}

TEST_F(FileStoreCommitImplTest, OverwriteUpgradesNonOverlappingPrimaryKeyFiles) {
    auto pk_dir = UniqueTestDirectory::Create();
    ASSERT_TRUE(pk_dir);
    std::string pk_root = pk_dir->Str();
    ASSERT_OK_AND_ASSIGN(auto catalog, Catalog::Create(pk_root, {}));
    ASSERT_OK(catalog->CreateDatabase("db", {}, false));

    arrow::Schema pk_schema(
        {arrow::field("pk", arrow::int32()), arrow::field("val", arrow::utf8())});
    ::ArrowSchema arrow_schema;
    ASSERT_TRUE(arrow::ExportSchema(pk_schema, &arrow_schema).ok());
    std::map<std::string, std::string> table_options = {{Options::BUCKET, "4"}};
    ASSERT_OK(catalog->CreateTable(Identifier("db", "pk_tbl"), &arrow_schema,
                                   /*partition_keys=*/{}, /*primary_keys=*/{"pk"}, table_options,
                                   /*ignore_if_exists=*/false));
    std::string pk_table_path = PathUtil::JoinPath(pk_root, "db.db/pk_tbl");

    CommitContextBuilder builder(pk_table_path, "test_user");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> commit_context,
                         builder.AddOption(Options::FILE_SYSTEM, "local")
                             .AddOption(Options::OVERWRITE_UPGRADE, "true")
                             .Finish());
    ASSERT_OK_AND_ASSIGN(auto commit, FileStoreCommit::Create(std::move(commit_context)));
    auto commit_impl = std::dynamic_pointer_cast<FileStoreCommitImpl>(
        std::shared_ptr<FileStoreCommit>(std::move(commit)));

    const BinaryRow partition = BinaryRow::EmptyRow();
    // Bucket 0: non-overlapping key ranges -> files are upgraded to a higher level.
    DataIncrement bucket0_increment(
        {CreateLeveledDataFileMeta("pk-b0-lo", CreateIntRow(0), CreateIntRow(10), /*level=*/0),
         CreateLeveledDataFileMeta("pk-b0-hi", CreateIntRow(20), CreateIntRow(30), /*level=*/0)},
        {}, {});
    std::shared_ptr<CommitMessage> bucket0_msg =
        std::make_shared<CommitMessageImpl>(partition, /*bucket=*/0, /*total_buckets=*/4,
                                            bucket0_increment, CompactIncrement({}, {}, {}));
    // Bucket 1: overlapping key ranges -> files are kept at their original level.
    DataIncrement bucket1_increment(
        {CreateLeveledDataFileMeta("pk-b1-a", CreateIntRow(0), CreateIntRow(20), /*level=*/0),
         CreateLeveledDataFileMeta("pk-b1-b", CreateIntRow(10), CreateIntRow(30), /*level=*/0)},
        {}, {});
    std::shared_ptr<CommitMessage> bucket1_msg =
        std::make_shared<CommitMessageImpl>(partition, /*bucket=*/1, /*total_buckets=*/4,
                                            bucket1_increment, CompactIncrement({}, {}, {}));

    ASSERT_OK(commit_impl->Overwrite({}, {bucket0_msg, bucket1_msg}, /*commit_identifier=*/1));

    ASSERT_OK_AND_ASSIGN(std::optional<Snapshot> snapshot,
                         commit_impl->snapshot_manager_->LatestSnapshot());
    ASSERT_TRUE(snapshot.has_value());
    ASSERT_OK_AND_ASSIGN(std::vector<ManifestEntry> entries,
                         commit_impl->GetAllFiles(snapshot.value(), {}));
    ASSERT_EQ(4u, entries.size());

    int32_t max_level = 0;
    int32_t level0_count = 0;
    for (const auto& entry : entries) {
        max_level = std::max(max_level, entry.Level());
        if (entry.Level() == 0) {
            level0_count++;
        }
    }
    // Bucket 0 files were upgraded above level 0, bucket 1 files stayed at level 0.
    ASSERT_GT(max_level, 0);
    ASSERT_EQ(2, level0_count);
}

TEST_F(FileStoreCommitImplTest, CommitWithAppendCommitCheckConflict) {
    CommitContextBuilder context_builder(table_path_, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> commit_context,
                         context_builder.AddOption(Options::MANIFEST_TARGET_FILE_SIZE, "8mb")
                             .AddOption(Options::FILE_SYSTEM, "local")
                             .AppendCommitCheckConflict(true)
                             .Finish());
    ASSERT_OK_AND_ASSIGN(auto commit, FileStoreCommit::Create(std::move(commit_context)));

    std::vector<std::shared_ptr<CommitMessage>> msgs =
        GetCommitMessages(paimon::test::GetDataDir() +
                              "/orc/append_09.db/append_09/commit_messages/commit_messages-01",
                          /*version=*/3);
    ASSERT_GT(msgs.size(), 0);
    ASSERT_OK(commit->Commit(msgs, /*commit_identifier=*/1));
    ASSERT_OK_AND_ASSIGN(
        bool exist, file_system_->Exists(PathUtil::JoinPath(table_path_, "snapshot/snapshot-1")));
    ASSERT_TRUE(exist);
}

TEST_F(FileStoreCommitImplTest, SnapshotSequenceMaxFallsBackToManifestScan) {
    // First snapshot is committed in the default (scan) mode, so it does NOT carry the
    // max-sequence-number property.
    {
        CommitContextBuilder context_builder(table_path_, "commit_user_1");
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> commit_context,
                             context_builder.AddOption(Options::MANIFEST_TARGET_FILE_SIZE, "8mb")
                                 .AddOption(Options::FILE_SYSTEM, "local")
                                 .Finish());
        ASSERT_OK_AND_ASSIGN(auto commit, FileStoreCommit::Create(std::move(commit_context)));
        std::vector<std::shared_ptr<CommitMessage>> msgs1 =
            GetCommitMessages(paimon::test::GetDataDir() +
                                  "/orc/append_09.db/append_09/commit_messages/commit_messages-01",
                              /*version=*/3);
        ASSERT_OK(commit->Commit(msgs1, /*commit_identifier=*/1));
    }

    // Second commit uses snapshot-init mode; since the previous snapshot lacks the property,
    // the max sequence number is recomputed by scanning the base manifests.
    CommitContextBuilder context_builder(table_path_, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> commit_context,
                         context_builder.AddOption(Options::MANIFEST_TARGET_FILE_SIZE, "8mb")
                             .AddOption(Options::FILE_SYSTEM, "local")
                             .AddOption(Options::WRITE_SEQUENCE_NUMBER_INIT_MODE, "snapshot")
                             .Finish());
    ASSERT_OK_AND_ASSIGN(auto commit, FileStoreCommit::Create(std::move(commit_context)));
    auto commit_impl = std::dynamic_pointer_cast<FileStoreCommitImpl>(
        std::shared_ptr<FileStoreCommit>(std::move(commit)));

    ASSERT_OK_AND_ASSIGN(Snapshot snapshot1, commit_impl->snapshot_manager_->LoadSnapshot(1));
    if (snapshot1.Properties()) {
        ASSERT_EQ(snapshot1.Properties().value().end(),
                  snapshot1.Properties().value().find("sequence.generation.max-sequence-number"));
    }

    std::vector<std::shared_ptr<CommitMessage>> msgs2 =
        GetCommitMessages(paimon::test::GetDataDir() +
                              "/orc/append_09.db/append_09/commit_messages/commit_messages-02",
                          /*version=*/3);
    ASSERT_OK(commit_impl->Commit(msgs2, /*commit_identifier=*/2));

    ASSERT_OK_AND_ASSIGN(Snapshot snapshot2, commit_impl->snapshot_manager_->LoadSnapshot(2));
    ASSERT_TRUE(snapshot2.Properties());
    auto iter = snapshot2.Properties().value().find("sequence.generation.max-sequence-number");
    ASSERT_TRUE(iter != snapshot2.Properties().value().end());
}

TEST_F(FileStoreCommitImplTest, FilterAndOverwriteWithSpecifiedPartition) {
    CommitContextBuilder context_builder(table_path_, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> commit_context,
                         context_builder.AddOption(Options::MANIFEST_TARGET_FILE_SIZE, "8mb")
                             .AddOption(Options::FILE_SYSTEM, "local")
                             .Finish());
    ASSERT_OK_AND_ASSIGN(auto commit, FileStoreCommit::Create(std::move(commit_context)));
    auto commit_impl = std::dynamic_pointer_cast<FileStoreCommitImpl>(
        std::shared_ptr<FileStoreCommit>(std::move(commit)));

    std::vector<std::shared_ptr<CommitMessage>> msgs =
        GetCommitMessages(paimon::test::GetDataDir() +
                              "/orc/append_09.db/append_09/commit_messages/commit_messages-01",
                          /*version=*/3);
    // A non-empty partition spec is forwarded to the overwrite so the partition list is populated.
    std::map<std::string, std::string> partition_spec = {{"f1", "10"}};
    ASSERT_OK_AND_ASSIGN(int32_t actual_commit, commit_impl->FilterAndOverwrite(
                                                    partition_spec, msgs, /*commit_identifier=*/1,
                                                    /*watermark=*/10));
    ASSERT_EQ(1, actual_commit);

    ASSERT_OK_AND_ASSIGN(auto snapshot, commit_impl->snapshot_manager_->LatestSnapshot());
    ASSERT_TRUE(snapshot);
    ASSERT_EQ(Snapshot::CommitKind::Overwrite(), snapshot.value().GetCommitKind());
}

TEST_F(FileStoreCommitImplTest, TryUpgradeReturnsInputWhenOverwriteUpgradeDisabled) {
    CommitContextBuilder context_builder(table_path_, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> commit_context,
                         context_builder.AddOption(Options::FILE_SYSTEM, "local")
                             .AddOption(Options::OVERWRITE_UPGRADE, "false")
                             .Finish());
    ASSERT_OK_AND_ASSIGN(auto commit, FileStoreCommit::Create(std::move(commit_context)));
    auto commit_impl = std::dynamic_pointer_cast<FileStoreCommitImpl>(
        std::shared_ptr<FileStoreCommit>(std::move(commit)));

    std::vector<ManifestEntry> entries = {
        CreateManifestEntry("upgrade-disabled-1", FileKind::Add())};
    // overwrite-upgrade disabled: TryUpgrade returns the input unchanged.
    ASSERT_OK_AND_ASSIGN(std::vector<ManifestEntry> result, commit_impl->TryUpgrade(entries));
    ASSERT_EQ(entries.size(), result.size());
}

TEST_F(FileStoreCommitImplTest, TryUpgradeReturnsInputWhenEntryLevelAboveZero) {
    auto pk_dir = UniqueTestDirectory::Create();
    ASSERT_TRUE(pk_dir);
    std::string pk_root = pk_dir->Str();
    ASSERT_OK_AND_ASSIGN(auto catalog, Catalog::Create(pk_root, {}));
    ASSERT_OK(catalog->CreateDatabase("db", {}, false));

    arrow::Schema pk_schema(
        {arrow::field("pk", arrow::int32()), arrow::field("val", arrow::utf8())});
    ::ArrowSchema arrow_schema;
    ASSERT_TRUE(arrow::ExportSchema(pk_schema, &arrow_schema).ok());
    std::map<std::string, std::string> table_options = {{Options::BUCKET, "4"}};
    ASSERT_OK(catalog->CreateTable(Identifier("db", "pk_tbl"), &arrow_schema,
                                   /*partition_keys=*/{}, /*primary_keys=*/{"pk"}, table_options,
                                   /*ignore_if_exists=*/false));
    std::string pk_table_path = PathUtil::JoinPath(pk_root, "db.db/pk_tbl");

    CommitContextBuilder builder(pk_table_path, "test_user");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> commit_context,
                         builder.AddOption(Options::FILE_SYSTEM, "local")
                             .AddOption(Options::OVERWRITE_UPGRADE, "true")
                             .Finish());
    ASSERT_OK_AND_ASSIGN(auto commit, FileStoreCommit::Create(std::move(commit_context)));
    auto commit_impl = std::dynamic_pointer_cast<FileStoreCommitImpl>(
        std::shared_ptr<FileStoreCommit>(std::move(commit)));

    // A PK-table entry already at a level above 0 bypasses the upgrade and returns the input.
    std::vector<ManifestEntry> entries = {
        CreateManifestEntry("already-upgraded", BinaryRow::EmptyRow(), FileKind::Add(),
                            DataFileMeta::EmptyMinKey(), DataFileMeta::EmptyMaxKey(), /*level=*/2,
                            /*bucket=*/0)};
    ASSERT_OK_AND_ASSIGN(std::vector<ManifestEntry> result, commit_impl->TryUpgrade(entries));
    ASSERT_EQ(entries.size(), result.size());
    ASSERT_EQ(2, result[0].Level());
}

TEST_F(FileStoreCommitImplTest, CheckSameBucketFromSnapshotReturnsOkForEmptyDelta) {
    CommitContextBuilder context_builder(table_path_, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> commit_context,
                         context_builder.AddOption(Options::MANIFEST_TARGET_FILE_SIZE, "8mb")
                             .AddOption(Options::FILE_SYSTEM, "local")
                             .Finish());
    ASSERT_OK_AND_ASSIGN(auto commit, FileStoreCommit::Create(std::move(commit_context)));
    auto commit_impl = std::dynamic_pointer_cast<FileStoreCommitImpl>(
        std::shared_ptr<FileStoreCommit>(std::move(commit)));

    std::vector<std::shared_ptr<CommitMessage>> msgs =
        GetCommitMessages(paimon::test::GetDataDir() +
                              "/orc/append_09.db/append_09/commit_messages/commit_messages-01",
                          /*version=*/3);
    ASSERT_OK(commit_impl->Commit(msgs, /*commit_identifier=*/1));

    ASSERT_OK_AND_ASSIGN(std::optional<Snapshot> snapshot,
                         commit_impl->snapshot_manager_->LatestSnapshot());
    ASSERT_TRUE(snapshot);
    // No delta entries -> no buckets to verify -> returns OK without scanning the snapshot.
    ASSERT_OK(commit_impl->CheckSameBucketFromSnapshot(/*delta_entries=*/{}, snapshot));
}

TEST_F(FileStoreCommitImplTest, MaxSequenceNumberReturnsNulloptForEmptyManifests) {
    CommitContextBuilder context_builder(table_path_, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> commit_context,
                         context_builder.AddOption(Options::FILE_SYSTEM, "local").Finish());
    ASSERT_OK_AND_ASSIGN(auto commit, FileStoreCommit::Create(std::move(commit_context)));
    auto commit_impl = std::dynamic_pointer_cast<FileStoreCommitImpl>(
        std::shared_ptr<FileStoreCommit>(std::move(commit)));

    // No manifests to scan -> no sequence number found -> returns nullopt.
    ASSERT_OK_AND_ASSIGN(std::optional<int64_t> max_seq, commit_impl->MaxSequenceNumber({}));
    ASSERT_FALSE(max_seq.has_value());
}

TEST_F(FileStoreCommitImplTest, WithCheckFromSnapshotCopiesMessage) {
    auto original = CreateRowIdCommitMessage("row-id-data", 0);
    ASSERT_OK_AND_ASSIGN(auto tagged, original->WithCheckFromSnapshot(5));
    ASSERT_EQ(std::static_pointer_cast<CommitMessageImpl>(original)->CheckFromSnapshot(),
              std::nullopt);
    ASSERT_EQ(std::static_pointer_cast<CommitMessageImpl>(tagged)->CheckFromSnapshot(), 5);
}

TEST_F(FileStoreCommitImplTest, DynamicBucketCommitOverwritePairingAndDiscardDuplicateFiles) {
    ASSERT_OK_AND_ASSIGN(auto catalog, Catalog::Create(test_root_, {}));
    arrow::FieldVector pk_fields = {arrow::field("id", arrow::int32(), /*nullable=*/false),
                                    arrow::field("v", arrow::utf8())};
    arrow::Schema pk_schema(pk_fields);
    ::ArrowSchema c_schema;
    ASSERT_TRUE(arrow::ExportSchema(pk_schema, &c_schema).ok());
    ASSERT_OK(catalog->CreateTable(
        Identifier("foo", "dyn_pk"), &c_schema,
        /*partition_keys=*/{}, /*primary_keys=*/{"id"},
        {{Options::BUCKET, "-1"}, {Options::COMMIT_DISCARD_DUPLICATE_FILES, "true"}},
        /*ignore_if_exists=*/false));
    const std::string dyn_table_path = PathUtil::JoinPath(test_root_, "foo.db/dyn_pk");

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> commit_ctx,
                         CommitContextBuilder(dyn_table_path, "commit_user_1")
                             .AddOption(Options::FILE_SYSTEM, "local")
                             .AddOption(Options::COMMIT_DISCARD_DUPLICATE_FILES, "true")
                             .Finish());
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreCommit> commit,
                         FileStoreCommit::Create(std::move(commit_ctx)));
    auto commit_impl = std::dynamic_pointer_cast<FileStoreCommitImpl>(
        std::shared_ptr<FileStoreCommit>(std::move(commit)));
    ASSERT_NE(commit_impl, nullptr);

    auto make_msg = [this](const std::string& data_name, int32_t key_id, int64_t seq,
                           const std::string& hash_name, int64_t hash_count,
                           CommitMessageImpl::DynamicBucketWriteMode mode) {
        auto data_file = CreateAppendDataFileMeta(data_name, /*row_count=*/1);
        data_file->min_key = CreateIntRow(key_id);
        data_file->max_key = CreateIntRow(key_id);
        data_file->schema_id = 0;
        data_file->level = 0;
        data_file->min_sequence_number = seq;
        data_file->max_sequence_number = seq;
        std::vector<std::shared_ptr<IndexFileMeta>> hash_files;
        if (!hash_name.empty()) {
            hash_files.push_back(std::make_shared<IndexFileMeta>(
                HashIndexFile::HASH_INDEX, hash_name, hash_count * 4, hash_count,
                /*dv_ranges=*/std::nullopt, /*external_path=*/std::nullopt));
        }
        auto msg = std::make_shared<CommitMessageImpl>(
            BinaryRow::EmptyRow(), /*bucket=*/0, /*total_buckets=*/std::nullopt,
            DataIncrement({data_file}, {}, {}, std::move(hash_files), {}),
            CompactIncrement({}, {}, {}));
        msg->SetDynamicBucketWriteMode(mode);
        return msg;
    };

    using Mode = CommitMessageImpl::DynamicBucketWriteMode;
    auto msg_append_1 = make_msg("data-1.parquet", 1, 0, "index-h1", 1, Mode::kAppend);
    auto msg_overwrite = make_msg("data-ov.parquet", 1, 0, "index-ov", 1, Mode::kOverwrite);

    ASSERT_NOK_WITH_MSG(commit_impl->Commit({msg_overwrite}, /*commit_identifier=*/1),
                        "WithIgnorePreviousFiles(true)");
    ASSERT_NOK_WITH_MSG(
        commit_impl->Overwrite(/*partition=*/{}, {msg_append_1}, /*commit_identifier=*/1),
        "ignore_previous_files=false");
    ASSERT_NOK_WITH_MSG(commit_impl->Commit({msg_append_1, msg_overwrite}, /*commit_identifier=*/1),
                        "Cannot mix");

    ASSERT_OK(commit_impl->Commit({msg_append_1}, /*commit_identifier=*/1));
    ASSERT_OK(commit_impl->Commit({msg_append_1}, /*commit_identifier=*/2));

    auto msg_append_2 = make_msg("data-2.parquet", 2, 1, "index-h2", 2, Mode::kAppend);
    ASSERT_OK(commit_impl->Commit({msg_append_2}, /*commit_identifier=*/3));
    ASSERT_OK(commit_impl->Commit({msg_append_1}, /*commit_identifier=*/4));

    auto msg_append_3 = make_msg("data-3.parquet", 3, 2, "index-h3", 3, Mode::kAppend);
    ASSERT_OK(commit_impl->Commit({msg_append_3, msg_append_1}, /*commit_identifier=*/5));

    auto msg_update_only = make_msg("data-upd.parquet", 1, 3, "", 0, Mode::kAppend);
    ASSERT_OK(commit_impl->Commit({msg_append_1, msg_update_only}, /*commit_identifier=*/6));

    ASSERT_OK_AND_ASSIGN(std::optional<Snapshot> latest,
                         commit_impl->snapshot_manager_->LatestSnapshot());
    ASSERT_TRUE(latest.has_value());
    ASSERT_TRUE(latest->IndexManifest().has_value());
    std::vector<IndexManifestEntry> entries;
    ASSERT_OK(commit_impl->index_manifest_file_->Read(latest->IndexManifest().value(),
                                                      /*filter=*/nullptr,
                                                      /*file_size=*/std::nullopt, &entries));
    ASSERT_EQ(entries.size(), 1u);
    EXPECT_EQ(entries[0].index_file->FileName(), "index-h3");
    EXPECT_EQ(entries[0].index_file->RowCount(), 3);

    ASSERT_OK_AND_ASSIGN(std::string serialized,
                         CommitMessage::Serialize(msg_append_3, GetDefaultPool()));
    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<CommitMessage> deserialized,
        CommitMessage::Deserialize(CommitMessage::CurrentVersion(), serialized.data(),
                                   serialized.size(), GetDefaultPool()));
    auto deserialized_impl = std::dynamic_pointer_cast<CommitMessageImpl>(deserialized);
    ASSERT_NE(deserialized_impl, nullptr);
    EXPECT_EQ(deserialized_impl->GetDynamicBucketWriteMode(), Mode::kUnknown);

    auto msg_no_hash = make_msg("data-no-hash.parquet", 1, 0, "", 0, Mode::kUnknown);
    ASSERT_NOK_WITH_MSG(
        commit_impl->Overwrite(/*partition=*/{}, {msg_no_hash}, /*commit_identifier=*/7),
        "requires a complete HASH index file for every written bucket");

    ASSERT_NOK_WITH_MSG(
        commit_impl->Overwrite(/*partition=*/{}, {deserialized}, /*commit_identifier=*/7),
        "exceeding the 1 written rows");

    auto msg_shrinking = make_msg("data-4.parquet", 4, 4, "index-h4", 2, Mode::kUnknown);
    ASSERT_NOK_WITH_MSG(commit_impl->Commit({msg_shrinking}, /*commit_identifier=*/7),
                        "would shrink or drop existing HASH index entries");

    auto msg_ckpt_a = make_msg("data-5a.parquet", 5, 5, "index-h5a", 4, Mode::kAppend);
    auto msg_ckpt_b = make_msg("data-5b.parquet", 6, 6, "index-h5b", 5, Mode::kAppend);
    ASSERT_NOK_WITH_MSG(commit_impl->Commit({msg_ckpt_b, msg_ckpt_a}, /*commit_identifier=*/8),
                        "Multiple pending HASH index files");
    auto msg_ov_a = make_msg("data-ov-a.parquet", 1, 0, "index-ova", 1, Mode::kOverwrite);
    auto msg_ov_b = make_msg("data-ov-b.parquet", 2, 1, "index-ovb", 2, Mode::kOverwrite);
    ASSERT_NOK_WITH_MSG(
        commit_impl->Overwrite(/*partition=*/{}, {msg_ov_a, msg_ov_b}, /*commit_identifier=*/8),
        "Multiple pending HASH index files");
}

}  // namespace paimon::test
