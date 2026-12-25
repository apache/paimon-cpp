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
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include <cstdint>
#include <filesystem>
#include <limits>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "arrow/api.h"
#include "arrow/c/abi.h"
#include "arrow/c/bridge.h"
#include "arrow/ipc/json_simple.h"
#include "fmt/format.h"
#include "gtest/gtest.h"
#include "paimon/catalog/catalog.h"
#include "paimon/commit_context.h"
#include "paimon/common/data/binary_row.h"
#include "paimon/common/data/binary_row_writer.h"
#include "paimon/common/utils/checked_cast.h"
#include "paimon/common/utils/path_util.h"
#include "paimon/core/core_options.h"
#include "paimon/core/index/hash_index_file.h"
#include "paimon/core/index/index_file_handler.h"
#include "paimon/core/manifest/index_manifest_entry.h"
#include "paimon/core/manifest/index_manifest_file.h"
#include "paimon/core/schema/schema_manager.h"
#include "paimon/core/schema/table_schema.h"
#include "paimon/core/table/bucket_mode.h"
#include "paimon/core/utils/file_store_path_factory.h"
#include "paimon/core/utils/index_file_path_factories.h"
#include "paimon/core/utils/snapshot_manager.h"
#include "paimon/core/utils/tag_manager.h"
#include "paimon/defs.h"
#include "paimon/file_store_commit.h"
#include "paimon/file_store_write.h"
#include "paimon/fs/local/local_file_system.h"
#include "paimon/memory/memory_pool.h"
#include "paimon/orphan_files_cleaner.h"
#include "paimon/predicate/predicate_builder.h"
#include "paimon/read_context.h"
#include "paimon/record_batch.h"
#include "paimon/scan_context.h"
#include "paimon/table/source/data_split.h"
#include "paimon/table/source/plan.h"
#include "paimon/table/source/startup_mode.h"
#include "paimon/table/source/table_read.h"
#include "paimon/table/source/table_scan.h"
#include "paimon/testing/utils/read_result_collector.h"
#include "paimon/testing/utils/testharness.h"
#include "paimon/write_context.h"

namespace paimon::test {
namespace {

class FaultInjectingFileSystem : public LocalFileSystem {
 public:
    void FailCreateContaining(std::string pattern) {
        fail_create_pattern_ = std::move(pattern);
    }

    void FailAtomicStoreContaining(std::string pattern) {
        fail_atomic_store_pattern_ = std::move(pattern);
    }

    void ClearFaults() {
        fail_create_pattern_.clear();
        fail_atomic_store_pattern_.clear();
    }

    Result<std::unique_ptr<OutputStream>> Create(const std::string& path,
                                                 bool overwrite) const override {
        if (!fail_create_pattern_.empty() && path.find(fail_create_pattern_) != std::string::npos) {
            return Status::IOError("injected Create failure for " + path);
        }
        return LocalFileSystem::Create(path, overwrite);
    }

    Status AtomicStore(const std::string& path, const std::string& content) override {
        if (!fail_atomic_store_pattern_.empty() &&
            path.find(fail_atomic_store_pattern_) != std::string::npos) {
            return Status::IOError("injected AtomicStore failure for " + path);
        }
        return LocalFileSystem::AtomicStore(path, content);
    }

 private:
    std::string fail_create_pattern_;
    std::string fail_atomic_store_pattern_;
};

class DynamicBucketInteTest : public ::testing::Test {
 protected:
    void SetUp() override {
        dir_ = UniqueTestDirectory::Create("local");
        ASSERT_NE(dir_, nullptr);
        temp_dir_ = UniqueTestDirectory::Create("local");
        ASSERT_NE(temp_dir_, nullptr);
        pool_ = GetDefaultPool();
        fs_ = std::make_shared<LocalFileSystem>();
    }

    std::string CreateTable(const std::string& name, const std::shared_ptr<arrow::Schema>& schema,
                            const std::vector<std::string>& partition_keys,
                            const std::vector<std::string>& primary_keys,
                            const std::map<std::string, std::string>& extra_options = {}) {
        std::map<std::string, std::string> options = {
            {Options::FILE_FORMAT, "parquet"},
            {Options::FILE_SYSTEM, "local"},
            {Options::BUCKET, "-1"},
        };
        for (const auto& [k, v] : extra_options) {
            options[k] = v;
        }
        ::ArrowSchema c_schema;
        EXPECT_TRUE(arrow::ExportSchema(*schema, &c_schema).ok());
        EXPECT_OK_AND_ASSIGN(std::unique_ptr<Catalog> catalog,
                             Catalog::Create(dir_->Str(), /*options=*/{}));
        EXPECT_OK(catalog->CreateDatabase("db", /*options=*/{}, /*ignore_if_exists=*/true));
        EXPECT_OK(catalog->CreateTable(Identifier("db", name), &c_schema, partition_keys,
                                       primary_keys, options, /*ignore_if_exists=*/false));
        return PathUtil::JoinPath(dir_->Str(), "db.db/" + name);
    }

    Result<std::unique_ptr<FileStoreWrite>> CreateWriter(
        const std::string& table_path, const std::string& commit_user, bool streaming = true,
        bool ignore_previous_files = false, const std::map<std::string, std::string>& options = {},
        const std::shared_ptr<FileSystem>& custom_fs = nullptr) const {
        WriteContextBuilder builder(table_path, commit_user);
        builder.WithStreamingMode(streaming)
            .WithIgnorePreviousFiles(ignore_previous_files)
            .WithTempDirectory(temp_dir_->Str())
            .SetOptions(options);
        if (custom_fs != nullptr) {
            builder.WithFileSystem(custom_fs);
        } else {
            builder.AddOption(Options::FILE_SYSTEM, "local");
        }
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<WriteContext> ctx, builder.Finish());
        return FileStoreWrite::Create(std::move(ctx));
    }

    Result<std::unique_ptr<FileStoreCommit>> CreateCommit(
        const std::string& table_path, const std::string& commit_user,
        const std::map<std::string, std::string>& options = {},
        const std::shared_ptr<FileSystem>& custom_fs = nullptr) const {
        CommitContextBuilder builder(table_path, commit_user);
        builder.SetOptions(options);
        if (custom_fs != nullptr) {
            builder.WithFileSystem(custom_fs);
        } else {
            builder.AddOption(Options::FILE_SYSTEM, "local");
        }
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<CommitContext> ctx, builder.Finish());
        return FileStoreCommit::Create(std::move(ctx));
    }

    Result<std::unique_ptr<RecordBatch>> MakeBatch(
        const std::shared_ptr<arrow::DataType>& struct_type, const std::string& json,
        const std::map<std::string, std::string>& partition = {},
        std::optional<int32_t> bucket = std::nullopt,
        const std::vector<RecordBatch::RowKind>& row_kinds = {}) const {
        std::shared_ptr<arrow::Array> arr =
            arrow::ipc::internal::json::ArrayFromJSON(struct_type, json).ValueOrDie();
        ::ArrowArray c_array;
        PAIMON_RETURN_NOT_OK_FROM_ARROW(arrow::ExportArray(*arr, &c_array));
        RecordBatchBuilder builder(&c_array);
        builder.SetPartition(partition);
        if (bucket.has_value()) {
            builder.SetBucket(bucket.value());
        }
        if (!row_kinds.empty()) {
            builder.SetRowKinds(row_kinds);
        }
        return builder.Finish();
    }

    Result<std::shared_ptr<arrow::ChunkedArray>> BatchReadAll(
        const std::string& table_path, const arrow::FieldVector& fields_with_row_kind,
        const std::map<std::string, std::string>& scan_options = {},
        const std::shared_ptr<Predicate>& predicate = nullptr,
        std::set<int32_t>* observed_buckets = nullptr,
        std::map<int32_t, std::shared_ptr<arrow::ChunkedArray>>* per_bucket_rows = nullptr) const {
        ScanContextBuilder scan_builder(table_path);
        scan_builder.SetOptions(scan_options).AddOption(Options::FILE_SYSTEM, "local");
        if (predicate != nullptr) {
            scan_builder.SetPredicate(predicate);
        }
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<ScanContext> scan_ctx, scan_builder.Finish());
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<TableScan> scan,
                               TableScan::Create(std::move(scan_ctx)));
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<Plan> plan, scan->CreatePlan());

        ReadContextBuilder read_builder(table_path);
        read_builder.AddOption(Options::FILE_SYSTEM, "local");
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<ReadContext> read_ctx, read_builder.Finish());
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<TableRead> read,
                               TableRead::Create(std::move(read_ctx)));

        if (observed_buckets != nullptr || per_bucket_rows != nullptr) {
            std::map<int32_t, std::vector<std::shared_ptr<Split>>> bucket_splits;
            for (const std::shared_ptr<Split>& split : plan->Splits()) {
                auto data_split = std::dynamic_pointer_cast<DataSplit>(split);
                if (data_split == nullptr) {
                    return Status::Invalid("Cannot cast split to DataSplit.");
                }
                if (observed_buckets != nullptr) {
                    observed_buckets->insert(data_split->Bucket());
                }
                if (per_bucket_rows != nullptr) {
                    bucket_splits[data_split->Bucket()].push_back(split);
                }
            }
            if (per_bucket_rows != nullptr) {
                for (const auto& [bucket, splits] : bucket_splits) {
                    PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<BatchReader> reader,
                                           read->CreateReader(splits));
                    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::ChunkedArray> rows,
                                           ReadResultCollector::CollectResult(std::move(reader)));
                    if (rows != nullptr) {
                        (*per_bucket_rows)[bucket] = rows;
                    }
                }
            }
        }

        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<BatchReader> reader,
                               read->CreateReader(plan->Splits()));
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::ChunkedArray> result,
                               ReadResultCollector::CollectResult(std::move(reader)));
        if (result == nullptr) {
            auto empty = arrow::ipc::internal::json::ArrayFromJSON(
                             arrow::struct_(fields_with_row_kind), "[]")
                             .ValueOrDie();
            return std::make_shared<arrow::ChunkedArray>(empty);
        }
        return ReadResultCollector::SortArray(result, arrow::schema(fields_with_row_kind));
    }

    Result<std::set<std::string>> ListIndexFiles(const std::string& table_path) const {
        std::set<std::string> names;
        const std::string index_dir = PathUtil::JoinPath(table_path, "index");
        PAIMON_ASSIGN_OR_RAISE(bool exists, fs_->Exists(index_dir));
        if (!exists) {
            return names;
        }
        std::vector<BasicFileStatus> statuses;
        PAIMON_RETURN_NOT_OK(fs_->ListDir(index_dir, &statuses));
        for (const BasicFileStatus& status : statuses) {
            if (!status.IsDir()) {
                names.insert(PathUtil::GetName(status.GetPath()));
            }
        }
        return names;
    }

    Result<std::map<int32_t, std::set<int32_t>>> ReadHashIndexByBucket(
        const std::string& table_path, const Snapshot& snapshot) const {
        SchemaManager schema_manager(fs_, table_path);
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<TableSchema> schema,
                               schema_manager.ReadSchema(/*schema_id=*/0));
        PAIMON_ASSIGN_OR_RAISE(CoreOptions core_options, CoreOptions::FromMap(schema->Options()));
        auto arrow_schema = schema->LogicalArrowSchema();
        PAIMON_ASSIGN_OR_RAISE(
            std::shared_ptr<FileStorePathFactory> path_factory,
            FileStorePathFactory::Create(
                table_path, arrow_schema, schema->PartitionKeys(),
                core_options.GetPartitionDefaultName(), core_options.GetFileFormat()->Identifier(),
                core_options.DataFilePrefix(), core_options.LegacyPartitionNameEnabled(),
                /*external_paths=*/{}, /*global_index_external_paths=*/{},
                core_options.IndexFileInDataFileDir(), /*external_path_weights=*/{}, pool_));
        PAIMON_ASSIGN_OR_RAISE(
            std::unique_ptr<IndexManifestFile> index_manifest_file,
            IndexManifestFile::Create(fs_, core_options.GetManifestFormat(),
                                      core_options.GetManifestCompression(), path_factory,
                                      BucketMode::HASH_DYNAMIC, pool_, core_options));
        IndexFileHandler handler(fs_, std::move(index_manifest_file),
                                 std::make_shared<IndexFilePathFactories>(path_factory),
                                 core_options.DeletionVectorsBitmap64(), pool_);
        PAIMON_ASSIGN_OR_RAISE(
            std::vector<IndexManifestEntry> entries,
            handler.Scan(snapshot, [](const IndexManifestEntry& entry) -> Result<bool> {
                return entry.index_file->IndexType() == HashIndexFile::HASH_INDEX;
            }));
        std::map<int32_t, std::set<int32_t>> result;
        for (const IndexManifestEntry& entry : entries) {
            PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<HashIndexFile> hash_file,
                                   handler.HashIndex(entry.partition, entry.bucket));
            PAIMON_ASSIGN_OR_RAISE(std::vector<int32_t> hashes, hash_file->Read(entry.index_file));
            result[entry.bucket].insert(hashes.begin(), hashes.end());
        }
        return result;
    }

    Result<std::map<int32_t, std::set<int32_t>>> ReadHashIndexByBucket(
        const std::string& table_path, int64_t snapshot_id) const {
        SnapshotManager snapshot_manager(fs_, table_path);
        PAIMON_ASSIGN_OR_RAISE(Snapshot snapshot, snapshot_manager.LoadSnapshot(snapshot_id));
        return ReadHashIndexByBucket(table_path, snapshot);
    }

    arrow::FieldVector WithRowKind(const arrow::FieldVector& fields) const {
        arrow::FieldVector result;
        result.reserve(fields.size() + 1);
        result.push_back(arrow::field("_VALUE_KIND", arrow::int8()));
        for (const auto& f : fields) {
            result.push_back(arrow::field(f->name(), f->type()));
        }
        return result;
    }

    void ExpectRowsEqual(const std::shared_ptr<arrow::ChunkedArray>& actual,
                         const arrow::FieldVector& fields_with_row_kind,
                         const std::string& expected_json) const {
        auto expected = std::make_shared<arrow::ChunkedArray>(
            arrow::ipc::internal::json::ArrayFromJSON(arrow::struct_(fields_with_row_kind),
                                                      expected_json)
                .ValueOrDie());
        ASSERT_TRUE(expected->Equals(actual)) << "Expected:\n"
                                              << expected->ToString() << "\nActual:\n"
                                              << actual->ToString();
    }

    std::unique_ptr<UniqueTestDirectory> dir_;
    std::unique_ptr<UniqueTestDirectory> temp_dir_;
    std::shared_ptr<MemoryPool> pool_;
    std::shared_ptr<FileSystem> fs_;
};

}  // namespace

TEST_F(DynamicBucketInteTest, UnpartitionedBucketGrowthUpsertDeleteAndRestart) {
    arrow::FieldVector fields = {arrow::field("id", arrow::int32(), /*nullable=*/false),
                                 arrow::field("v", arrow::utf8())};
    auto schema = arrow::schema(fields);
    auto struct_type = arrow::struct_(fields);
    auto read_fields = WithRowKind(fields);

    const std::string table_path =
        CreateTable("unpart_growth", schema, /*partition_keys=*/{}, /*primary_keys=*/{"id"},
                    {{Options::DYNAMIC_BUCKET_TARGET_ROW_NUM, "3"}});

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreWrite> writer,
                         CreateWriter(table_path, "user-1"));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreCommit> commit,
                         CreateCommit(table_path, "user-1"));

    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<RecordBatch> b1,
        MakeBatch(struct_type, R"([[1,"a0"],[1,"a"],[2,"b"],[3,"c"],[4,"d"],[5,"e"],[6,"f"]])"));
    ASSERT_OK(writer->Write(std::move(b1)));
    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<CommitMessage>> msgs1,
                         writer->PrepareCommit(/*wait_compaction=*/true, /*commit_identifier=*/0));
    ASSERT_EQ(msgs1.size(), 2u);
    ASSERT_OK(commit->Commit(msgs1, /*commit_identifier=*/0));

    ASSERT_OK_AND_ASSIGN(std::set<std::string> index_files_before_c1, ListIndexFiles(table_path));
    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<RecordBatch> b2,
        MakeBatch(struct_type, R"([[1,"a2"],[4,"d2"],[2,"b"],[5,"e"],[7,"g"],[8,"h"]])", {},
                  std::nullopt,
                  {RecordBatch::RowKind::UPDATE_AFTER, RecordBatch::RowKind::UPDATE_AFTER,
                   RecordBatch::RowKind::DELETE, RecordBatch::RowKind::DELETE,
                   RecordBatch::RowKind::INSERT, RecordBatch::RowKind::INSERT}));
    ASSERT_OK(writer->Write(std::move(b2)));
    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<CommitMessage>> msgs2,
                         writer->PrepareCommit(/*wait_compaction=*/true, /*commit_identifier=*/1));
    ASSERT_OK_AND_ASSIGN(std::set<std::string> index_files_after_c1, ListIndexFiles(table_path));
    EXPECT_EQ(index_files_after_c1.size(), index_files_before_c1.size() + 1);
    ASSERT_OK(commit->Commit(msgs2, /*commit_identifier=*/1));
    ASSERT_OK_AND_ASSIGN(auto hash_after_c1, ReadHashIndexByBucket(table_path, /*snapshot_id=*/2));
    EXPECT_EQ(hash_after_c1[0].size(), 3u);
    EXPECT_EQ(hash_after_c1[1].size(), 3u);
    EXPECT_EQ(hash_after_c1[2].size(), 2u);
    ASSERT_OK(writer->Close());

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreWrite> restarted_writer,
                         CreateWriter(table_path, "user-1"));
    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<RecordBatch> b3,
        MakeBatch(struct_type, R"([[2,"b-reborn"],[7,"g2"],[3,"c"],[9,"i"],[10,"j"]])", {},
                  std::nullopt,
                  {RecordBatch::RowKind::INSERT, RecordBatch::RowKind::UPDATE_AFTER,
                   RecordBatch::RowKind::DELETE, RecordBatch::RowKind::INSERT,
                   RecordBatch::RowKind::INSERT}));
    ASSERT_OK(restarted_writer->Write(std::move(b3)));
    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<CommitMessage>> msgs3,
                         restarted_writer->PrepareCommit(/*wait_compaction=*/true,
                                                         /*commit_identifier=*/2));
    ASSERT_OK(commit->Commit(msgs3, /*commit_identifier=*/2));
    ASSERT_OK(restarted_writer->Close());

    std::set<int32_t> buckets;
    std::map<int32_t, std::shared_ptr<arrow::ChunkedArray>> per_bucket;
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::ChunkedArray> all_rows,
                         BatchReadAll(table_path, read_fields, {}, nullptr, &buckets, &per_bucket));
    EXPECT_EQ(buckets, (std::set<int32_t>{0, 1, 2, 3}));
    ExpectRowsEqual(
        all_rows, read_fields,
        R"([[0,1,"a2"],[0,2,"b-reborn"],[0,4,"d2"],[0,6,"f"],[0,7,"g2"],[0,8,"h"],[0,9,"i"],[0,10,"j"]])");

    std::set<int32_t> seen_ids;
    std::set<int32_t> bucket0_ids;
    for (const auto& [bucket, chunked] : per_bucket) {
        for (const auto& chunk : chunked->chunks()) {
            auto struct_arr = checked_pointer_cast<arrow::StructArray>(chunk);
            auto id_arr = checked_pointer_cast<arrow::Int32Array>(struct_arr->GetFieldByName("id"));
            for (int64_t i = 0; i < id_arr->length(); ++i) {
                int32_t id = id_arr->Value(i);
                EXPECT_TRUE(seen_ids.insert(id).second)
                    << "Duplicate live key " << id << " in bucket " << bucket;
                if (bucket == 0) {
                    bucket0_ids.insert(id);
                }
            }
        }
    }
    EXPECT_EQ(bucket0_ids, (std::set<int32_t>{1, 2}));
    EXPECT_EQ(seen_ids, (std::set<int32_t>{1, 2, 4, 6, 7, 8, 9, 10}));
}

TEST_F(DynamicBucketInteTest, PartitionedTableAndMaxBuckets) {
    arrow::FieldVector fields = {arrow::field("pt", arrow::int32(), /*nullable=*/false),
                                 arrow::field("k", arrow::utf8(), /*nullable=*/false),
                                 arrow::field("id", arrow::int32(), /*nullable=*/false),
                                 arrow::field("v", arrow::utf8())};
    auto schema = arrow::schema(fields);
    auto struct_type = arrow::struct_(fields);
    auto read_fields = WithRowKind(fields);

    const std::string table_path =
        CreateTable("part_max_buckets", schema, /*partition_keys=*/{"pt"},
                    /*primary_keys=*/{"pt", "k", "id"},
                    {{Options::DYNAMIC_BUCKET_TARGET_ROW_NUM, "2"},
                     {Options::DYNAMIC_BUCKET_MAX_BUCKETS, "2"}});

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreWrite> writer,
                         CreateWriter(table_path, "user-1"));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreCommit> commit,
                         CreateCommit(table_path, "user-1"));

    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<RecordBatch> p10,
        MakeBatch(
            struct_type,
            R"([[10,"k1",1,"a"],[10,"k2",2,"b"],[10,"k3",3,"c"],[10,"k4",4,"d"],[10,"k5",5,"e"],[10,"k6",6,"f"]])",
            {{"pt", "10"}}));
    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<RecordBatch> p20,
        MakeBatch(
            struct_type,
            R"([[20,"k1",1,"x"],[20,"k2",2,"y"],[20,"k3",3,"z"],[20,"k4",4,"w"],[20,"k5",5,"q"]])",
            {{"pt", "20"}}));
    ASSERT_OK(writer->Write(std::move(p10)));
    ASSERT_OK(writer->Write(std::move(p20)));
    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<CommitMessage>> msgs1,
                         writer->PrepareCommit(/*wait_compaction=*/true, /*commit_identifier=*/0));
    ASSERT_OK(commit->Commit(msgs1, /*commit_identifier=*/0));
    ASSERT_OK(writer->Close());

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreWrite> writer2,
                         CreateWriter(table_path, "user-1"));
    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<RecordBatch> p10_upd,
        MakeBatch(struct_type, R"([[10,"k5",5,"e2"],[10,"k6",6,"f"]])", {{"pt", "10"}},
                  std::nullopt,
                  {RecordBatch::RowKind::UPDATE_AFTER, RecordBatch::RowKind::DELETE}));
    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<RecordBatch> p20_upd,
        MakeBatch(struct_type, R"([[20,"k1",1,"x2"],[20,"k5",5,"q"]])", {{"pt", "20"}},
                  std::nullopt,
                  {RecordBatch::RowKind::UPDATE_AFTER, RecordBatch::RowKind::DELETE}));
    ASSERT_OK(writer2->Write(std::move(p10_upd)));
    ASSERT_OK(writer2->Write(std::move(p20_upd)));
    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<CommitMessage>> msgs2,
                         writer2->PrepareCommit(/*wait_compaction=*/true, /*commit_identifier=*/1));
    ASSERT_OK(commit->Commit(msgs2, /*commit_identifier=*/1));
    ASSERT_OK(writer2->Close());

    std::set<int32_t> buckets;
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::ChunkedArray> all_rows,
                         BatchReadAll(table_path, read_fields, {}, nullptr, &buckets));
    EXPECT_EQ(buckets, (std::set<int32_t>{0, 1}));
    ExpectRowsEqual(
        all_rows, read_fields,
        R"([[0,10,"k1",1,"a"],[0,10,"k2",2,"b"],[0,10,"k3",3,"c"],[0,10,"k4",4,"d"],[0,10,"k5",5,"e2"],
            [0,20,"k1",1,"x2"],[0,20,"k2",2,"y"],[0,20,"k3",3,"z"],[0,20,"k4",4,"w"]])");

    auto pt_filter = PredicateBuilder::Equal(/*field_index=*/0, "pt", FieldType::INT, Literal(10));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::ChunkedArray> p10_rows,
                         BatchReadAll(table_path, read_fields, {}, pt_filter));
    ExpectRowsEqual(
        p10_rows, read_fields,
        R"([[0,10,"k1",1,"a"],[0,10,"k2",2,"b"],[0,10,"k3",3,"c"],[0,10,"k4",4,"d"],[0,10,"k5",5,"e2"]])");
}

TEST_F(DynamicBucketInteTest, HashCollisionPreservesDistinctKeys) {
    const int64_t k1 = 1;
    const int64_t k2 = 260552378535641090LL;
    ASSERT_NE(k1, k2);
    BinaryRow row(1);
    BinaryRowWriter row_writer(&row, /*initial_size=*/32, pool_.get());
    row_writer.Reset();
    row_writer.WriteLong(0, k1);
    row_writer.Complete();
    const int32_t h1 = row.HashCode();
    row_writer.Reset();
    row_writer.WriteLong(0, k2);
    row_writer.Complete();
    const int32_t h2 = row.HashCode();
    ASSERT_EQ(h1, h2);

    arrow::FieldVector fields = {arrow::field("id", arrow::int64(), /*nullable=*/false),
                                 arrow::field("v", arrow::utf8())};
    auto schema = arrow::schema(fields);
    auto struct_type = arrow::struct_(fields);
    auto read_fields = WithRowKind(fields);

    const std::string table_path =
        CreateTable("hash_collision", schema, /*partition_keys=*/{}, /*primary_keys=*/{"id"},
                    {{Options::DYNAMIC_BUCKET_TARGET_ROW_NUM, "1"}});

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreWrite> writer,
                         CreateWriter(table_path, "user-1"));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreCommit> commit,
                         CreateCommit(table_path, "user-1"));

    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<RecordBatch> b1,
        MakeBatch(struct_type, fmt::format(R"([[{},"first"],[{},"second"]])", k1, k2)));
    ASSERT_OK(writer->Write(std::move(b1)));
    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<CommitMessage>> msgs1,
                         writer->PrepareCommit(/*wait_compaction=*/true, /*commit_identifier=*/0));
    ASSERT_EQ(msgs1.size(), 1u);
    ASSERT_OK(commit->Commit(msgs1, /*commit_identifier=*/0));
    ASSERT_OK_AND_ASSIGN(auto collision_hash, ReadHashIndexByBucket(table_path, /*snapshot_id=*/1));
    ASSERT_EQ(collision_hash.size(), 1u);
    EXPECT_EQ(collision_hash[0].size(), 1u);
    ASSERT_OK(writer->Close());

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreWrite> writer2,
                         CreateWriter(table_path, "user-1"));
    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<RecordBatch> b2,
        MakeBatch(struct_type, fmt::format(R"([[{},"first-updated"],[{},"second"]])", k1, k2), {},
                  std::nullopt,
                  {RecordBatch::RowKind::UPDATE_AFTER, RecordBatch::RowKind::DELETE}));
    ASSERT_OK(writer2->Write(std::move(b2)));
    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<CommitMessage>> msgs2,
                         writer2->PrepareCommit(/*wait_compaction=*/true, /*commit_identifier=*/1));
    ASSERT_OK(commit->Commit(msgs2, /*commit_identifier=*/1));
    ASSERT_OK(writer2->Close());

    std::set<int32_t> buckets;
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::ChunkedArray> all_rows,
                         BatchReadAll(table_path, read_fields, {}, nullptr, &buckets));
    EXPECT_EQ(buckets, (std::set<int32_t>{0}));
    ExpectRowsEqual(all_rows, read_fields, fmt::format(R"([[0,{},"first-updated"]])", k1));
}

TEST_F(DynamicBucketInteTest, CommitAbortAndRetryPreserveRouting) {
    arrow::FieldVector fields = {arrow::field("id", arrow::int32(), /*nullable=*/false),
                                 arrow::field("v", arrow::utf8())};
    auto schema = arrow::schema(fields);
    auto struct_type = arrow::struct_(fields);
    auto read_fields = WithRowKind(fields);

    const std::string table_path =
        CreateTable("abort_retry", schema, /*partition_keys=*/{}, /*primary_keys=*/{"id"},
                    {{Options::DYNAMIC_BUCKET_TARGET_ROW_NUM, "3"}});

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreWrite> writer1,
                         CreateWriter(table_path, "user-1"));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreCommit> commit,
                         CreateCommit(table_path, "user-1"));

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RecordBatch> b1,
                         MakeBatch(struct_type, R"([[1,"a"],[2,"b"],[3,"c"]])"));
    ASSERT_OK(writer1->Write(std::move(b1)));
    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<CommitMessage>> msgs1,
                         writer1->PrepareCommit(/*wait_compaction=*/true, /*commit_identifier=*/0));
    ASSERT_OK(commit->Commit(msgs1, /*commit_identifier=*/0));

    ASSERT_OK_AND_ASSIGN(std::set<std::string> index_before_abort, ListIndexFiles(table_path));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RecordBatch> b2,
                         MakeBatch(struct_type, R"([[1,"aborted"],[4,"d"],[5,"e"],[6,"f"]])"));
    ASSERT_OK(writer1->Write(std::move(b2)));
    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<CommitMessage>> aborted_msgs,
                         writer1->PrepareCommit(/*wait_compaction=*/true, /*commit_identifier=*/1));
    ASSERT_OK_AND_ASSIGN(std::set<std::string> index_after_prepare, ListIndexFiles(table_path));
    std::vector<std::string> aborted_index_names;
    for (const std::string& name : index_after_prepare) {
        if (index_before_abort.count(name) == 0) {
            aborted_index_names.push_back(name);
        }
    }
    ASSERT_FALSE(aborted_index_names.empty());
    ASSERT_OK(commit->Abort(aborted_msgs));

    for (const std::string& idx_name : aborted_index_names) {
        ASSERT_OK_AND_ASSIGN(bool exists,
                             fs_->Exists(PathUtil::JoinPath(table_path, "index/" + idx_name)));
        EXPECT_FALSE(exists);
    }

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RecordBatch> b_reuse,
                         MakeBatch(struct_type, R"([[4,"reuse"]])"));
    ASSERT_OK(writer1->Write(std::move(b_reuse)));
    ASSERT_NOK_WITH_MSG(writer1->PrepareCommit(/*wait_compaction=*/true, /*commit_identifier=*/2),
                        "Previously prepared dynamic-bucket HASH index file");
    ASSERT_NOK_WITH_MSG(writer1->PrepareCommit(/*wait_compaction=*/true, /*commit_identifier=*/2),
                        "dynamic-bucket writer cannot be reused");
    ASSERT_OK(writer1->Close());

    auto fault_fs = std::make_shared<FaultInjectingFileSystem>();
    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<FileStoreCommit> fault_commit,
        CreateCommit(table_path, "user-1", {{Options::COMMIT_DISCARD_DUPLICATE_FILES, "true"}},
                     fault_fs));

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreWrite> writer2,
                         CreateWriter(table_path, "user-1"));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RecordBatch> b3,
                         MakeBatch(struct_type, R"([[1,"a-live"],[4,"d-live"],[5,"e-live"]])"));
    ASSERT_OK(writer2->Write(std::move(b3)));
    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<CommitMessage>> msgs3,
                         writer2->PrepareCommit(/*wait_compaction=*/true, /*commit_identifier=*/2));
    fault_fs->FailAtomicStoreContaining("snapshot-");
    ASSERT_FALSE(fault_commit->Commit(msgs3, /*commit_identifier=*/2).ok());
    fault_fs->ClearFaults();

    ASSERT_OK_AND_ASSIGN(int32_t retried_count, fault_commit->FilterAndCommit({{2, msgs3}}));
    EXPECT_EQ(retried_count, 1);

    ASSERT_OK_AND_ASSIGN(int32_t committed_count, fault_commit->FilterAndCommit({{2, msgs3}}));
    EXPECT_EQ(committed_count, 0);

    ASSERT_OK(fault_commit->Commit(msgs3, /*commit_identifier=*/3));

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RecordBatch> b4,
                         MakeBatch(struct_type, R"([[6,"f-new"]])"));
    ASSERT_OK(writer2->Write(std::move(b4)));
    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<CommitMessage>> msgs4,
                         writer2->PrepareCommit(/*wait_compaction=*/true, /*commit_identifier=*/4));
    std::vector<std::shared_ptr<CommitMessage>> mixed_new_then_old = msgs4;
    mixed_new_then_old.insert(mixed_new_then_old.end(), msgs3.begin(), msgs3.end());
    ASSERT_OK(fault_commit->Commit(mixed_new_then_old, /*commit_identifier=*/4));

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RecordBatch> b5,
                         MakeBatch(struct_type, R"([[4,"d-upd"]])", {}, std::nullopt,
                                   {RecordBatch::RowKind::UPDATE_AFTER}));
    ASSERT_OK(writer2->Write(std::move(b5)));
    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<CommitMessage>> msgs5,
                         writer2->PrepareCommit(/*wait_compaction=*/true, /*commit_identifier=*/5));
    std::vector<std::shared_ptr<CommitMessage>> mixed_old_then_upd = msgs3;
    mixed_old_then_upd.insert(mixed_old_then_upd.end(), msgs5.begin(), msgs5.end());
    ASSERT_OK(fault_commit->Commit(mixed_old_then_upd, /*commit_identifier=*/5));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RecordBatch> b6a, MakeBatch(struct_type, R"([[7,"g"]])"));
    ASSERT_OK(writer2->Write(std::move(b6a)));
    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<CommitMessage>> ckpt1,
                         writer2->PrepareCommit(/*wait_compaction=*/true, /*commit_identifier=*/6));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RecordBatch> b6b, MakeBatch(struct_type, R"([[8,"h"]])"));
    ASSERT_OK(writer2->Write(std::move(b6b)));
    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<CommitMessage>> ckpt2,
                         writer2->PrepareCommit(/*wait_compaction=*/true, /*commit_identifier=*/7));
    std::vector<std::shared_ptr<CommitMessage>> merged_out_of_order = ckpt2;
    merged_out_of_order.insert(merged_out_of_order.end(), ckpt1.begin(), ckpt1.end());
    ASSERT_NOK_WITH_MSG(fault_commit->Commit(merged_out_of_order, /*commit_identifier=*/7),
                        "Multiple pending HASH index files");
    ASSERT_OK_AND_ASSIGN(int32_t ordered_count,
                         fault_commit->FilterAndCommit({{6, ckpt1}, {7, ckpt2}}));
    EXPECT_EQ(ordered_count, 2);
    ASSERT_OK(writer2->Close());

    std::set<int32_t> buckets;
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::ChunkedArray> all_rows,
                         BatchReadAll(table_path, read_fields, {}, nullptr, &buckets));
    EXPECT_EQ(buckets, (std::set<int32_t>{0, 1, 2}));
    ExpectRowsEqual(
        all_rows, read_fields,
        R"([[0,1,"a-live"],[0,2,"b"],[0,3,"c"],[0,4,"d-upd"],[0,5,"e-live"],[0,6,"f-new"],[0,7,"g"],[0,8,"h"]])");
    ASSERT_OK_AND_ASSIGN(auto latest_snap_opt, SnapshotManager(fs_, table_path).LatestSnapshot());
    ASSERT_TRUE(latest_snap_opt.has_value());
    ASSERT_OK_AND_ASSIGN(auto hash_after_mixed,
                         ReadHashIndexByBucket(table_path, latest_snap_opt->Id()));
    EXPECT_EQ(hash_after_mixed[0].size(), 3u);
    EXPECT_EQ(hash_after_mixed[1].size(), 3u);
    EXPECT_EQ(hash_after_mixed[2].size(), 2u);
}

TEST_F(DynamicBucketInteTest, WriteCompactAndPrepareCommitFailuresPoisonWriter) {
    arrow::FieldVector fields = {arrow::field("id", arrow::int32(), /*nullable=*/false),
                                 arrow::field("v", arrow::utf8())};
    auto schema = arrow::schema(fields);
    auto struct_type = arrow::struct_(fields);
    auto read_fields = WithRowKind(fields);

    auto verify_poisoned_and_recover = [&](const std::string& table_path,
                                           FileStoreWrite* failed_writer,
                                           std::optional<int32_t> explicit_bucket) {
        ASSERT_NOK_WITH_MSG(
            failed_writer->PrepareCommit(/*wait_compaction=*/true, /*commit_identifier=*/0),
            "dynamic-bucket writer cannot be reused");
        ASSERT_NOK_WITH_MSG(
            failed_writer->Compact(/*partition=*/{}, /*bucket=*/0, /*full_compaction=*/true),
            "dynamic-bucket writer cannot be reused");
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<RecordBatch> b_after_fail,
                             MakeBatch(struct_type, R"([[3,"c"]])", {}, explicit_bucket));
        ASSERT_NOK_WITH_MSG(failed_writer->Write(std::move(b_after_fail)),
                            "dynamic-bucket writer cannot be reused");
        ASSERT_OK(failed_writer->Close());

        ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreWrite> recovered,
                             CreateWriter(table_path, "user-1"));
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreCommit> commit,
                             CreateCommit(table_path, "user-1"));
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<RecordBatch> b_replay,
                             MakeBatch(struct_type, R"([[1,"a"],[2,"b"]])", {}, explicit_bucket));
        ASSERT_OK(recovered->Write(std::move(b_replay)));
        ASSERT_OK_AND_ASSIGN(
            std::vector<std::shared_ptr<CommitMessage>> msgs,
            recovered->PrepareCommit(/*wait_compaction=*/true, /*commit_identifier=*/0));
        ASSERT_OK(commit->Commit(msgs, /*commit_identifier=*/0));
        ASSERT_OK(recovered->Close());

        ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::ChunkedArray> all_rows,
                             BatchReadAll(table_path, read_fields));
        ExpectRowsEqual(all_rows, read_fields, R"([[0,1,"a"],[0,2,"b"]])");
    };

    {
        const std::string table_path = CreateTable("fail_hash_prepare", schema, {}, {"id"},
                                                   {{Options::DYNAMIC_BUCKET_TARGET_ROW_NUM, "3"}});
        auto fault_fs = std::make_shared<FaultInjectingFileSystem>();
        ASSERT_OK_AND_ASSIGN(auto writer,
                             CreateWriter(table_path, "user-1", true, false, {}, fault_fs));
        ASSERT_OK_AND_ASSIGN(auto b1, MakeBatch(struct_type, R"([[1,"a"],[2,"b"]])"));
        ASSERT_OK(writer->Write(std::move(b1)));
        fault_fs->FailCreateContaining("/index/index-");
        ASSERT_FALSE(writer->PrepareCommit(/*wait_compaction=*/true, /*commit_identifier=*/0).ok());
        fault_fs->ClearFaults();
        verify_poisoned_and_recover(table_path, writer.get(), std::nullopt);
    }

    {
        const std::string table_path = CreateTable("fail_data_prepare", schema, {}, {"id"},
                                                   {{Options::DYNAMIC_BUCKET_TARGET_ROW_NUM, "3"}});
        auto fault_fs = std::make_shared<FaultInjectingFileSystem>();
        ASSERT_OK_AND_ASSIGN(auto writer,
                             CreateWriter(table_path, "user-1", true, false, {}, fault_fs));
        ASSERT_OK_AND_ASSIGN(auto b1, MakeBatch(struct_type, R"([[1,"a"],[2,"b"]])"));
        ASSERT_OK(writer->Write(std::move(b1)));
        fault_fs->FailCreateContaining(".parquet");
        ASSERT_FALSE(writer->PrepareCommit(/*wait_compaction=*/true, /*commit_identifier=*/0).ok());
        fault_fs->ClearFaults();
        verify_poisoned_and_recover(table_path, writer.get(), std::nullopt);
    }

    {
        const std::string table_path = CreateTable("fail_explicit_write_flush", schema, {}, {"id"},
                                                   {{Options::DYNAMIC_BUCKET_TARGET_ROW_NUM, "3"},
                                                    {Options::WRITE_BUFFER_SIZE, "1"},
                                                    {Options::WRITE_BUFFER_SPILLABLE, "false"}});
        auto fault_fs = std::make_shared<FaultInjectingFileSystem>();
        ASSERT_OK_AND_ASSIGN(auto writer,
                             CreateWriter(table_path, "user-1", true, false, {}, fault_fs));
        fault_fs->FailCreateContaining(".parquet");
        ASSERT_OK_AND_ASSIGN(auto batch,
                             MakeBatch(struct_type, R"([[1,"a"],[2,"b"]])", {}, /*bucket=*/0));
        ASSERT_FALSE(writer->Write(std::move(batch)).ok());
        fault_fs->ClearFaults();
        verify_poisoned_and_recover(table_path, writer.get(), /*explicit_bucket=*/0);
    }

    {
        const std::string table_path = CreateTable("fail_auto_write_flush", schema, {}, {"id"},
                                                   {{Options::DYNAMIC_BUCKET_TARGET_ROW_NUM, "3"},
                                                    {Options::WRITE_BUFFER_SIZE, "1"},
                                                    {Options::WRITE_BUFFER_SPILLABLE, "false"}});
        auto fault_fs = std::make_shared<FaultInjectingFileSystem>();
        ASSERT_OK_AND_ASSIGN(auto writer,
                             CreateWriter(table_path, "user-1", true, false, {}, fault_fs));
        fault_fs->FailCreateContaining(".parquet");
        ASSERT_OK_AND_ASSIGN(auto batch, MakeBatch(struct_type, R"([[1,"a"],[2,"b"]])"));
        Status st = writer->Write(std::move(batch));
        ASSERT_FALSE(st.ok());
        const std::string msg = st.ToString();
        const std::string needle = "close and recreate FileStoreWrite";
        size_t first_pos = msg.find(needle);
        ASSERT_NE(first_pos, std::string::npos);
        EXPECT_EQ(msg.find(needle, first_pos + needle.size()), std::string::npos);
        fault_fs->ClearFaults();
        verify_poisoned_and_recover(table_path, writer.get(), std::nullopt);
    }

    {
        const std::string table_path = CreateTable("fail_compact_flush", schema, {}, {"id"},
                                                   {{Options::DYNAMIC_BUCKET_TARGET_ROW_NUM, "3"}});
        auto fault_fs = std::make_shared<FaultInjectingFileSystem>();
        ASSERT_OK_AND_ASSIGN(auto writer,
                             CreateWriter(table_path, "user-1", true, false, {}, fault_fs));
        ASSERT_OK_AND_ASSIGN(auto b1, MakeBatch(struct_type, R"([[1,"a"],[2,"b"]])"));
        ASSERT_OK(writer->Write(std::move(b1)));
        fault_fs->FailCreateContaining(".parquet");
        ASSERT_FALSE(
            writer->Compact(/*partition=*/{}, /*bucket=*/0, /*full_compaction=*/true).ok());
        fault_fs->ClearFaults();
        verify_poisoned_and_recover(table_path, writer.get(), std::nullopt);
    }
}

TEST_F(DynamicBucketInteTest, CompactionDeletionVectorsAndSnapshotExpiration) {
    arrow::FieldVector fields = {arrow::field("id", arrow::int32(), /*nullable=*/false),
                                 arrow::field("v", arrow::utf8())};
    auto schema = arrow::schema(fields);
    auto struct_type = arrow::struct_(fields);
    auto read_fields = WithRowKind(fields);

    const std::string table_path =
        CreateTable("dv_compact_expire", schema, /*partition_keys=*/{}, /*primary_keys=*/{"id"},
                    {{Options::DYNAMIC_BUCKET_TARGET_ROW_NUM, "3"},
                     {Options::DELETION_VECTORS_ENABLED, "true"},
                     {Options::COMMIT_FORCE_COMPACT, "true"}});

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreWrite> writer,
                         CreateWriter(table_path, "user-1"));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreCommit> commit,
                         CreateCommit(table_path, "user-1"));

    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<RecordBatch> b1,
        MakeBatch(struct_type, R"([[1,"a0"],[1,"a"],[2,"b"],[3,"c"],[4,"d"],[5,"e"],[6,"f"]])"));
    ASSERT_OK(writer->Write(std::move(b1)));
    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<CommitMessage>> msgs1,
                         writer->PrepareCommit(/*wait_compaction=*/true, /*commit_identifier=*/0));
    ASSERT_OK(commit->Commit(msgs1, /*commit_identifier=*/0));

    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<RecordBatch> b2,
        MakeBatch(struct_type, R"([[1,"a2"],[4,"d2"],[2,"b"],[5,"e"]])", {}, std::nullopt,
                  {RecordBatch::RowKind::UPDATE_AFTER, RecordBatch::RowKind::UPDATE_AFTER,
                   RecordBatch::RowKind::DELETE, RecordBatch::RowKind::DELETE}));
    ASSERT_OK(writer->Write(std::move(b2)));
    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<CommitMessage>> msgs2,
                         writer->PrepareCommit(/*wait_compaction=*/true, /*commit_identifier=*/1));
    ASSERT_OK(commit->Commit(msgs2, /*commit_identifier=*/1));

    ASSERT_OK(writer->Compact(/*partition=*/{}, /*bucket=*/0, /*full_compaction=*/true));
    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<CommitMessage>> compact_msgs,
                         writer->PrepareCommit(/*wait_compaction=*/true, /*commit_identifier=*/2));
    ASSERT_OK(commit->Commit(compact_msgs, /*commit_identifier=*/2));

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RecordBatch> b3,
                         MakeBatch(struct_type, R"([[7,"g"],[8,"h"]])"));
    ASSERT_OK(writer->Write(std::move(b3)));
    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<CommitMessage>> msgs3,
                         writer->PrepareCommit(/*wait_compaction=*/true, /*commit_identifier=*/3));
    ASSERT_OK(commit->Commit(msgs3, /*commit_identifier=*/3));
    ASSERT_OK(writer->Close());

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreCommit> expire_commit,
                         CreateCommit(table_path, "user-1",
                                      {{Options::SNAPSHOT_NUM_RETAINED_MIN, "1"},
                                       {Options::SNAPSHOT_NUM_RETAINED_MAX, "1"},
                                       {Options::SNAPSHOT_TIME_RETAINED, "0ms"}}));
    ASSERT_OK_AND_ASSIGN(int32_t expired, expire_commit->Expire());
    EXPECT_GT(expired, 0);

    CleanContextBuilder clean_builder(table_path);
    clean_builder.AddOption(Options::FILE_SYSTEM, "local")
        .WithOlderThanMs(std::numeric_limits<int64_t>::max());
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CleanContext> clean_ctx, clean_builder.Finish());
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<OrphanFilesCleaner> cleaner,
                         OrphanFilesCleaner::Create(std::move(clean_ctx)));
    ASSERT_OK(cleaner->Clean());

    SnapshotManager snap_mgr(fs_, table_path);
    ASSERT_OK_AND_ASSIGN(std::optional<int64_t> pre_tag_snap_id, snap_mgr.LatestSnapshotId());
    ASSERT_TRUE(pre_tag_snap_id.has_value());
    std::string snap_json;
    ASSERT_OK(fs_->ReadFile(snap_mgr.SnapshotPath(*pre_tag_snap_id), &snap_json));
    ASSERT_OK(fs_->WriteFile(TagManager(fs_, table_path).TagPath("v1"), snap_json,
                             /*overwrite=*/true));

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreWrite> writer2,
                         CreateWriter(table_path, "user-1"));
    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<RecordBatch> b4,
        MakeBatch(struct_type, R"([[1,"a3"],[7,"g2"],[9,"i"]])", {}, std::nullopt,
                  {RecordBatch::RowKind::UPDATE_AFTER, RecordBatch::RowKind::UPDATE_AFTER,
                   RecordBatch::RowKind::INSERT}));
    ASSERT_OK(writer2->Write(std::move(b4)));
    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<CommitMessage>> msgs4,
                         writer2->PrepareCommit(/*wait_compaction=*/true, /*commit_identifier=*/4));
    ASSERT_OK(commit->Commit(msgs4, /*commit_identifier=*/4));
    ASSERT_OK(writer2->Close());

    ASSERT_OK_AND_ASSIGN(int32_t expired2, expire_commit->Expire());
    EXPECT_GT(expired2, 0);
    ASSERT_OK_AND_ASSIGN(std::optional<Tag> tag_v1, TagManager(fs_, table_path).Get("v1"));
    ASSERT_TRUE(tag_v1.has_value());
    ASSERT_TRUE(tag_v1->IndexManifest().has_value());
    ASSERT_OK_AND_ASSIGN(auto tag_hashes, ReadHashIndexByBucket(table_path, *tag_v1));
    EXPECT_EQ(tag_hashes.size(), 3u);
    EXPECT_EQ(tag_hashes[2].size(), 2u);
    ASSERT_OK_AND_ASSIGN(std::optional<int64_t> latest_snap_id, snap_mgr.LatestSnapshotId());
    ASSERT_TRUE(latest_snap_id.has_value());
    ASSERT_OK_AND_ASSIGN(auto latest_hashes, ReadHashIndexByBucket(table_path, *latest_snap_id));
    EXPECT_EQ(latest_hashes[2].size(), 3u);

    std::set<int32_t> buckets;
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::ChunkedArray> all_rows,
                         BatchReadAll(table_path, read_fields, {}, nullptr, &buckets));
    EXPECT_EQ(buckets, (std::set<int32_t>{0, 1, 2}));
    ExpectRowsEqual(
        all_rows, read_fields,
        R"([[0,1,"a3"],[0,3,"c"],[0,4,"d2"],[0,6,"f"],[0,7,"g2"],[0,8,"h"],[0,9,"i"]])");
}

TEST_F(DynamicBucketInteTest, MergeEnginesPartialUpdateFirstRowAggregation) {
    {
        arrow::FieldVector fields = {arrow::field("id", arrow::int32(), /*nullable=*/false),
                                     arrow::field("a", arrow::utf8()),
                                     arrow::field("b", arrow::int32())};
        auto schema = arrow::schema(fields);
        auto struct_type = arrow::struct_(fields);
        auto read_fields = WithRowKind(fields);
        const std::string table_path = CreateTable("pu_dynamic", schema, {}, {"id"},
                                                   {{Options::DYNAMIC_BUCKET_TARGET_ROW_NUM, "2"},
                                                    {Options::MERGE_ENGINE, "partial-update"}});

        ASSERT_OK_AND_ASSIGN(auto writer, CreateWriter(table_path, "u"));
        ASSERT_OK_AND_ASSIGN(auto commit, CreateCommit(table_path, "u"));
        ASSERT_OK_AND_ASSIGN(auto b1,
                             MakeBatch(struct_type, R"([[1,"x",null],[2,"y",null],[3,"z",10]])"));
        ASSERT_OK(writer->Write(std::move(b1)));
        ASSERT_OK_AND_ASSIGN(auto m1, writer->PrepareCommit(true, 0));
        ASSERT_OK(commit->Commit(m1, 0));
        ASSERT_OK(writer->Close());

        ASSERT_OK_AND_ASSIGN(auto writer2, CreateWriter(table_path, "u"));
        ASSERT_OK_AND_ASSIGN(auto b2, MakeBatch(struct_type, R"([[1,null,100],[3,"z2",null]])"));
        ASSERT_OK(writer2->Write(std::move(b2)));
        ASSERT_OK_AND_ASSIGN(auto m2, writer2->PrepareCommit(true, 1));
        ASSERT_OK(commit->Commit(m2, 1));
        ASSERT_OK(writer2->Close());

        ASSERT_OK_AND_ASSIGN(auto rows, BatchReadAll(table_path, read_fields));
        ExpectRowsEqual(rows, read_fields, R"([[0,1,"x",100],[0,2,"y",null],[0,3,"z2",10]])");
    }

    {
        arrow::FieldVector fields = {arrow::field("id", arrow::int32(), /*nullable=*/false),
                                     arrow::field("v", arrow::utf8())};
        auto schema = arrow::schema(fields);
        auto struct_type = arrow::struct_(fields);
        auto read_fields = WithRowKind(fields);
        const std::string table_path = CreateTable("fr_dynamic", schema, {}, {"id"},
                                                   {{Options::DYNAMIC_BUCKET_TARGET_ROW_NUM, "2"},
                                                    {Options::MERGE_ENGINE, "first-row"},
                                                    {Options::COMMIT_FORCE_COMPACT, "true"}});

        ASSERT_OK_AND_ASSIGN(auto writer, CreateWriter(table_path, "u"));
        ASSERT_OK_AND_ASSIGN(auto commit, CreateCommit(table_path, "u"));
        ASSERT_OK_AND_ASSIGN(auto b1,
                             MakeBatch(struct_type, R"([[1,"first1"],[2,"first2"],[3,"first3"]])"));
        ASSERT_OK(writer->Write(std::move(b1)));
        ASSERT_OK_AND_ASSIGN(auto m1, writer->PrepareCommit(true, 0));
        ASSERT_OK(commit->Commit(m1, 0));
        ASSERT_OK(writer->Close());

        ASSERT_OK_AND_ASSIGN(auto writer2, CreateWriter(table_path, "u"));
        ASSERT_OK_AND_ASSIGN(auto b2,
                             MakeBatch(struct_type, R"([[1,"later1"],[3,"later3"],[4,"first4"]])"));
        ASSERT_OK(writer2->Write(std::move(b2)));
        ASSERT_OK_AND_ASSIGN(auto m2, writer2->PrepareCommit(true, 1));
        ASSERT_OK(commit->Commit(m2, 1));
        ASSERT_OK(writer2->Close());

        ASSERT_OK_AND_ASSIGN(auto rows, BatchReadAll(table_path, read_fields));
        ExpectRowsEqual(rows, read_fields,
                        R"([[0,1,"first1"],[0,2,"first2"],[0,3,"first3"],[0,4,"first4"]])");
    }

    {
        arrow::FieldVector fields = {arrow::field("id", arrow::int32(), /*nullable=*/false),
                                     arrow::field("cnt", arrow::int32())};
        auto schema = arrow::schema(fields);
        auto struct_type = arrow::struct_(fields);
        auto read_fields = WithRowKind(fields);
        const std::string table_path = CreateTable("agg_dynamic", schema, {}, {"id"},
                                                   {{Options::DYNAMIC_BUCKET_TARGET_ROW_NUM, "2"},
                                                    {Options::MERGE_ENGINE, "aggregation"},
                                                    {"fields.cnt.aggregate-function", "sum"}});

        ASSERT_OK_AND_ASSIGN(auto writer, CreateWriter(table_path, "u"));
        ASSERT_OK_AND_ASSIGN(auto commit, CreateCommit(table_path, "u"));
        ASSERT_OK_AND_ASSIGN(auto b1, MakeBatch(struct_type, R"([[1,10],[2,20],[3,30]])"));
        ASSERT_OK(writer->Write(std::move(b1)));
        ASSERT_OK_AND_ASSIGN(auto m1, writer->PrepareCommit(true, 0));
        ASSERT_OK(commit->Commit(m1, 0));
        ASSERT_OK(writer->Close());

        ASSERT_OK_AND_ASSIGN(auto writer2, CreateWriter(table_path, "u"));
        ASSERT_OK_AND_ASSIGN(auto b2, MakeBatch(struct_type, R"([[1,5],[3,7]])"));
        ASSERT_OK(writer2->Write(std::move(b2)));
        ASSERT_OK_AND_ASSIGN(auto m2, writer2->PrepareCommit(true, 1));
        ASSERT_OK(commit->Commit(m2, 1));
        ASSERT_OK(writer2->Close());

        ASSERT_OK_AND_ASSIGN(auto rows, BatchReadAll(table_path, read_fields));
        ExpectRowsEqual(rows, read_fields, R"([[0,1,15],[0,2,20],[0,3,37]])");
    }
}

TEST_F(DynamicBucketInteTest, OverwriteAndPairingValidation) {
    arrow::FieldVector fields = {arrow::field("id", arrow::int32(), /*nullable=*/false),
                                 arrow::field("v", arrow::utf8())};
    auto schema = arrow::schema(fields);
    auto struct_type = arrow::struct_(fields);
    auto read_fields = WithRowKind(fields);

    const std::string table_path = CreateTable("overwrite_explicit", schema, {}, {"id"},
                                               {{Options::DYNAMIC_BUCKET_TARGET_ROW_NUM, "2"}});

    ASSERT_OK_AND_ASSIGN(auto writer1, CreateWriter(table_path, "u"));
    ASSERT_OK_AND_ASSIGN(auto commit, CreateCommit(table_path, "u"));
    ASSERT_OK_AND_ASSIGN(auto b1, MakeBatch(struct_type, R"([[1,"a"],[2,"b"],[3,"c"],[4,"d"]])"));
    ASSERT_OK(writer1->Write(std::move(b1)));
    ASSERT_OK_AND_ASSIGN(auto m1, writer1->PrepareCommit(true, 0));
    ASSERT_OK(commit->Commit(m1, 0));
    ASSERT_OK(writer1->Close());

    ASSERT_OK_AND_ASSIGN(auto overwrite_writer, CreateWriter(table_path, "u", /*streaming=*/false,
                                                             /*ignore_previous_files=*/true));
    ASSERT_OK_AND_ASSIGN(auto b_ov, MakeBatch(struct_type, R"([[10,"x"],[20,"y"]])"));
    ASSERT_OK(overwrite_writer->Write(std::move(b_ov)));
    ASSERT_OK_AND_ASSIGN(auto m_ov, overwrite_writer->PrepareCommit());
    ASSERT_OK(commit->Overwrite(/*partition=*/{}, m_ov, /*commit_identifier=*/1));
    ASSERT_OK(overwrite_writer->Close());

    std::set<int32_t> buckets;
    ASSERT_OK_AND_ASSIGN(auto ov_rows,
                         BatchReadAll(table_path, read_fields, {}, nullptr, &buckets));
    EXPECT_EQ(buckets, (std::set<int32_t>{0}));
    ExpectRowsEqual(ov_rows, read_fields, R"([[0,10,"x"],[0,20,"y"]])");

    ASSERT_OK_AND_ASSIGN(auto hash_map, ReadHashIndexByBucket(table_path, /*snapshot_id=*/2));
    EXPECT_EQ(hash_map.size(), 1u);
    EXPECT_EQ(hash_map.count(0), 1u);
    EXPECT_EQ(hash_map[0].size(), 2u);

    ASSERT_OK_AND_ASSIGN(auto bad_ov_writer, CreateWriter(table_path, "u", /*streaming=*/false,
                                                          /*ignore_previous_files=*/false));
    ASSERT_OK_AND_ASSIGN(auto b_bad_ov, MakeBatch(struct_type, R"([[10,"x2"]])"));
    ASSERT_OK(bad_ov_writer->Write(std::move(b_bad_ov)));
    ASSERT_OK_AND_ASSIGN(auto m_bad_ov, bad_ov_writer->PrepareCommit());
    ASSERT_NOK_WITH_MSG(commit->Overwrite(/*partition=*/{}, m_bad_ov, /*commit_identifier=*/90),
                        "ignore_previous_files=false");
    ASSERT_OK(commit->Abort(m_bad_ov));
    ASSERT_OK(bad_ov_writer->Close());

    auto round_trip_messages = [this](const std::vector<std::shared_ptr<CommitMessage>>& msgs)
        -> Result<std::vector<std::shared_ptr<CommitMessage>>> {
        PAIMON_ASSIGN_OR_RAISE(std::string wire_bytes, CommitMessage::SerializeList(msgs, pool_));
        return CommitMessage::DeserializeList(CommitMessage::CurrentVersion(), wire_bytes.data(),
                                              wire_bytes.size(), pool_);
    };

    ASSERT_OK_AND_ASSIGN(auto bad_ov_new_key_writer,
                         CreateWriter(table_path, "u", /*streaming=*/false,
                                      /*ignore_previous_files=*/false,
                                      {{Options::DYNAMIC_BUCKET_TARGET_ROW_NUM, "3"}}));
    ASSERT_OK_AND_ASSIGN(auto b_bad_ov_new_key, MakeBatch(struct_type, R"([[300,"new-key"]])"));
    ASSERT_OK(bad_ov_new_key_writer->Write(std::move(b_bad_ov_new_key)));
    ASSERT_OK_AND_ASSIGN(auto m_bad_ov_new_key, bad_ov_new_key_writer->PrepareCommit());
    ASSERT_NOK_WITH_MSG(
        commit->Overwrite(/*partition=*/{}, m_bad_ov_new_key, /*commit_identifier=*/90),
        "ignore_previous_files=false");
    ASSERT_OK_AND_ASSIGN(auto m_bad_ov_new_key_wire, round_trip_messages(m_bad_ov_new_key));
    ASSERT_NOK_WITH_MSG(
        commit->Overwrite(/*partition=*/{}, m_bad_ov_new_key_wire, /*commit_identifier=*/90),
        "exceeding the 1 written rows");
    ASSERT_OK(commit->Abort(m_bad_ov_new_key));
    ASSERT_OK(bad_ov_new_key_writer->Close());

    ASSERT_NOK_WITH_MSG(CreateWriter(table_path, "u", /*streaming=*/true,
                                     /*ignore_previous_files=*/true),
                        "do not support ignore_previous_files in streaming mode");

    ASSERT_OK_AND_ASSIGN(auto bad_commit_dup,
                         CreateWriter(table_path, "u", /*streaming=*/false,
                                      /*ignore_previous_files=*/true,
                                      {{Options::DYNAMIC_BUCKET_TARGET_ROW_NUM, "10"}}));
    ASSERT_OK_AND_ASSIGN(auto b_dup,
                         MakeBatch(struct_type, R"([[91,"a"],[91,"a2"],[92,"b"],[93,"c"]])"));
    ASSERT_OK(bad_commit_dup->Write(std::move(b_dup)));
    ASSERT_OK_AND_ASSIGN(auto m_dup, bad_commit_dup->PrepareCommit());
    ASSERT_NOK_WITH_MSG(commit->Commit(m_dup, /*commit_identifier=*/91),
                        "WithIgnorePreviousFiles(true)");
    ASSERT_OK_AND_ASSIGN(auto m_dup_wire, round_trip_messages(m_dup));
    ASSERT_NOK_WITH_MSG(commit->Commit(m_dup_wire, /*commit_identifier=*/91),
                        "missing previously committed HASH index entries");
    ASSERT_OK(commit->Abort(m_dup));
    ASSERT_OK(bad_commit_dup->Close());

    ASSERT_OK_AND_ASSIGN(auto grow_writer, CreateWriter(table_path, "u"));
    ASSERT_OK_AND_ASSIGN(auto b_grow, MakeBatch(struct_type, R"([[25,"g"]])"));
    ASSERT_OK(grow_writer->Write(std::move(b_grow)));
    ASSERT_OK_AND_ASSIGN(auto m_grow, grow_writer->PrepareCommit(true, 10));
    ASSERT_OK_AND_ASSIGN(auto m_grow_wire, round_trip_messages(m_grow));
    ASSERT_OK(commit->Commit(m_grow_wire, 10));
    ASSERT_OK(grow_writer->Close());

    ASSERT_OK_AND_ASSIGN(auto bad_commit_retuned,
                         CreateWriter(table_path, "u", /*streaming=*/false,
                                      /*ignore_previous_files=*/true,
                                      {{Options::DYNAMIC_BUCKET_TARGET_ROW_NUM, "10"}}));
    ASSERT_OK_AND_ASSIGN(auto b_retuned, MakeBatch(struct_type, R"([[10,"x"],[20,"y"],[25,"g"]])"));
    ASSERT_OK(bad_commit_retuned->Write(std::move(b_retuned)));
    ASSERT_OK_AND_ASSIGN(auto m_retuned, bad_commit_retuned->PrepareCommit());
    ASSERT_NOK_WITH_MSG(commit->Commit(m_retuned, /*commit_identifier=*/92),
                        "WithIgnorePreviousFiles(true)");
    ASSERT_OK_AND_ASSIGN(auto m_retuned_wire, round_trip_messages(m_retuned));
    ASSERT_NOK_WITH_MSG(commit->Commit(m_retuned_wire, /*commit_identifier=*/92),
                        "reassigned an existing key hash from bucket");
    ASSERT_OK(commit->Abort(m_retuned));
    ASSERT_OK(bad_commit_retuned->Close());

    ASSERT_OK_AND_ASSIGN(auto ov_wire_writer, CreateWriter(table_path, "u", /*streaming=*/false,
                                                           /*ignore_previous_files=*/true));
    ASSERT_OK_AND_ASSIGN(auto b_ov_wire, MakeBatch(struct_type, R"([[10,"x"],[20,"y"]])"));
    ASSERT_OK(ov_wire_writer->Write(std::move(b_ov_wire)));
    ASSERT_OK_AND_ASSIGN(auto m_ov_wire_raw, ov_wire_writer->PrepareCommit());
    ASSERT_OK_AND_ASSIGN(auto m_ov_wire, round_trip_messages(m_ov_wire_raw));
    ASSERT_OK(commit->Overwrite(/*partition=*/{}, m_ov_wire, /*commit_identifier=*/11));
    ASSERT_OK(ov_wire_writer->Close());

    {
        arrow::FieldVector mp_fields = {arrow::field("pt", arrow::int32(), /*nullable=*/false),
                                        arrow::field("id", arrow::int32(), /*nullable=*/false),
                                        arrow::field("v", arrow::utf8())};
        auto mp_struct = arrow::struct_(mp_fields);
        const std::string mp_path = CreateTable(
            "mixed_local_wire", arrow::schema(mp_fields), /*partition_keys=*/{"pt"},
            /*primary_keys=*/{"pt", "id"}, {{Options::DYNAMIC_BUCKET_TARGET_ROW_NUM, "2"}});
        ASSERT_OK_AND_ASSIGN(auto mp_commit, CreateCommit(mp_path, "u"));
        ASSERT_OK_AND_ASSIGN(auto init_w, CreateWriter(mp_path, "u"));
        ASSERT_OK_AND_ASSIGN(
            auto p10_init,
            MakeBatch(mp_struct, R"([[10,1,"a"],[10,2,"b"],[10,3,"c"]])", {{"pt", "10"}}));
        ASSERT_OK_AND_ASSIGN(auto p20_init,
                             MakeBatch(mp_struct, R"([[20,1,"x"]])", {{"pt", "20"}}));
        ASSERT_OK(init_w->Write(std::move(p10_init)));
        ASSERT_OK(init_w->Write(std::move(p20_init)));
        ASSERT_OK_AND_ASSIGN(auto init_msgs, init_w->PrepareCommit(true, 0));
        ASSERT_OK(mp_commit->Commit(init_msgs, 0));
        ASSERT_OK(init_w->Close());

        ASSERT_OK_AND_ASSIGN(auto bad_p10_w,
                             CreateWriter(mp_path, "u", /*streaming=*/false,
                                          /*ignore_previous_files=*/true,
                                          {{Options::DYNAMIC_BUCKET_TARGET_ROW_NUM, "10"}}));
        ASSERT_OK_AND_ASSIGN(
            auto bad_p10_b,
            MakeBatch(mp_struct, R"([[10,1,"a"],[10,2,"b"],[10,3,"c"]])", {{"pt", "10"}}));
        ASSERT_OK(bad_p10_w->Write(std::move(bad_p10_b)));
        ASSERT_OK_AND_ASSIGN(auto bad_p10_raw, bad_p10_w->PrepareCommit());
        ASSERT_OK_AND_ASSIGN(auto bad_p10_wire, round_trip_messages(bad_p10_raw));

        ASSERT_OK_AND_ASSIGN(auto ok_p20_w, CreateWriter(mp_path, "u"));
        ASSERT_OK_AND_ASSIGN(auto ok_p20_b,
                             MakeBatch(mp_struct, R"([[20,2,"y"]])", {{"pt", "20"}}));
        ASSERT_OK(ok_p20_w->Write(std::move(ok_p20_b)));
        ASSERT_OK_AND_ASSIGN(auto ok_p20_local, ok_p20_w->PrepareCommit(true, 1));

        std::vector<std::shared_ptr<CommitMessage>> mixed_append = bad_p10_wire;
        mixed_append.insert(mixed_append.end(), ok_p20_local.begin(), ok_p20_local.end());
        ASSERT_NOK_WITH_MSG(mp_commit->Commit(mixed_append, /*commit_identifier=*/1),
                            "reassigned an existing key hash");
        ASSERT_OK(mp_commit->Abort(bad_p10_raw));
        ASSERT_OK(mp_commit->Abort(ok_p20_local));
        ASSERT_OK(bad_p10_w->Close());
        ASSERT_OK(ok_p20_w->Close());

        ASSERT_OK_AND_ASSIGN(auto bad_ov_p10_w,
                             CreateWriter(mp_path, "u", /*streaming=*/false,
                                          /*ignore_previous_files=*/false,
                                          {{Options::DYNAMIC_BUCKET_TARGET_ROW_NUM, "10"}}));
        ASSERT_OK_AND_ASSIGN(auto bad_ov_p10_b,
                             MakeBatch(mp_struct, R"([[10,99,"z"]])", {{"pt", "10"}}));
        ASSERT_OK(bad_ov_p10_w->Write(std::move(bad_ov_p10_b)));
        ASSERT_OK_AND_ASSIGN(auto bad_ov_p10_raw, bad_ov_p10_w->PrepareCommit());
        ASSERT_OK_AND_ASSIGN(auto bad_ov_p10_wire, round_trip_messages(bad_ov_p10_raw));

        ASSERT_OK_AND_ASSIGN(auto ok_ov_p20_w, CreateWriter(mp_path, "u", /*streaming=*/false,
                                                            /*ignore_previous_files=*/true));
        ASSERT_OK_AND_ASSIGN(auto ok_ov_p20_b,
                             MakeBatch(mp_struct, R"([[20,88,"w"]])", {{"pt", "20"}}));
        ASSERT_OK(ok_ov_p20_w->Write(std::move(ok_ov_p20_b)));
        ASSERT_OK_AND_ASSIGN(auto ok_ov_p20_local, ok_ov_p20_w->PrepareCommit());

        std::vector<std::shared_ptr<CommitMessage>> mixed_ov = bad_ov_p10_wire;
        mixed_ov.insert(mixed_ov.end(), ok_ov_p20_local.begin(), ok_ov_p20_local.end());
        ASSERT_NOK_WITH_MSG(
            mp_commit->Overwrite(/*partition=*/{}, mixed_ov, /*commit_identifier=*/2),
            "exceeding the 1 written rows");
        ASSERT_OK(mp_commit->Abort(bad_ov_p10_raw));
        ASSERT_OK(mp_commit->Abort(ok_ov_p20_local));
        ASSERT_OK(bad_ov_p10_w->Close());
        ASSERT_OK(ok_ov_p20_w->Close());
    }
}

TEST_F(DynamicBucketInteTest, ExplicitBucketRoutingAndUnsupportedValidation) {
    arrow::FieldVector fields = {arrow::field("id", arrow::int32(), /*nullable=*/false),
                                 arrow::field("v", arrow::utf8())};
    auto schema = arrow::schema(fields);
    auto struct_type = arrow::struct_(fields);
    auto read_fields = WithRowKind(fields);

    const std::string table_path = CreateTable("explicit_routing", schema, {}, {"id"},
                                               {{Options::DYNAMIC_BUCKET_TARGET_ROW_NUM, "2"}});
    ASSERT_OK_AND_ASSIGN(auto commit, CreateCommit(table_path, "u"));

    ASSERT_OK_AND_ASSIGN(auto seed_writer, CreateWriter(table_path, "u"));
    ASSERT_OK_AND_ASSIGN(auto b_seed, MakeBatch(struct_type, R"([[10,"x"],[20,"y"]])"));
    ASSERT_OK(seed_writer->Write(std::move(b_seed)));
    ASSERT_OK_AND_ASSIGN(auto m_seed, seed_writer->PrepareCommit(true, 0));
    ASSERT_OK(commit->Commit(m_seed, 0));
    ASSERT_OK(seed_writer->Close());

    ASSERT_OK_AND_ASSIGN(auto explicit_writer, CreateWriter(table_path, "u"));
    ASSERT_NOK_WITH_MSG(
        explicit_writer->Compact(/*partition=*/{}, /*bucket=*/-1, /*full_compaction=*/true),
        "Dynamic bucket id must be between 0 and 32767");
    ASSERT_NOK_WITH_MSG(
        explicit_writer->Compact(/*partition=*/{}, /*bucket=*/32768, /*full_compaction=*/true),
        "Dynamic bucket id must be between 0 and 32767");
    ASSERT_OK_AND_ASSIGN(auto empty_msgs_after_bad_compact,
                         explicit_writer->PrepareCommit(true, 1));
    EXPECT_TRUE(empty_msgs_after_bad_compact.empty());

    ASSERT_OK_AND_ASSIGN(auto b_exp_empty, MakeBatch(struct_type, "[]", {}, /*bucket=*/1));
    ASSERT_OK(explicit_writer->Write(std::move(b_exp_empty)));
    ASSERT_OK_AND_ASSIGN(auto b_exp_bad_neg, MakeBatch(struct_type, R"([[30,"z"]])", {}, -1));
    ASSERT_NOK_WITH_MSG(explicit_writer->Write(std::move(b_exp_bad_neg)),
                        "Dynamic bucket id must be between 0 and 32767");
    ASSERT_OK_AND_ASSIGN(auto b_exp_bad_high, MakeBatch(struct_type, R"([[30,"z"]])", {}, 32768));
    ASSERT_NOK_WITH_MSG(explicit_writer->Write(std::move(b_exp_bad_high)),
                        "Dynamic bucket id must be between 0 and 32767");
    ASSERT_OK_AND_ASSIGN(auto b_exp, MakeBatch(struct_type, R"([[30,"z"]])", {}, /*bucket=*/1));
    ASSERT_OK(explicit_writer->Write(std::move(b_exp)));
    ASSERT_OK_AND_ASSIGN(auto b_mixed, MakeBatch(struct_type, R"([[40,"w"]])"));
    ASSERT_NOK_WITH_MSG(explicit_writer->Write(std::move(b_mixed)), "Cannot mix omitted-bucket");
    ASSERT_OK_AND_ASSIGN(auto m_exp, explicit_writer->PrepareCommit(true, 2));
    ASSERT_OK(commit->Commit(m_exp, 2));
    ASSERT_OK(explicit_writer->Close());

    ASSERT_OK_AND_ASSIGN(auto explicit_writer2, CreateWriter(table_path, "u"));
    ASSERT_OK_AND_ASSIGN(std::set<std::string> index_before_dup_exp, ListIndexFiles(table_path));
    ASSERT_OK_AND_ASSIGN(auto b_exp_dup,
                         MakeBatch(struct_type, R"([[30,"z2"]])", {}, /*bucket=*/1));
    ASSERT_OK(explicit_writer2->Write(std::move(b_exp_dup)));
    ASSERT_OK_AND_ASSIGN(auto m_exp_dup, explicit_writer2->PrepareCommit(true, 3));
    ASSERT_OK_AND_ASSIGN(std::set<std::string> index_after_dup_exp, ListIndexFiles(table_path));
    EXPECT_EQ(index_after_dup_exp, index_before_dup_exp);
    ASSERT_OK(commit->Commit(m_exp_dup, 3));
    ASSERT_OK(explicit_writer2->Close());

    ASSERT_OK_AND_ASSIGN(auto auto_writer, CreateWriter(table_path, "u", /*streaming=*/false));
    ASSERT_OK_AND_ASSIGN(auto b_auto_empty, MakeBatch(struct_type, "[]"));
    ASSERT_OK(auto_writer->Write(std::move(b_auto_empty)));
    ASSERT_OK_AND_ASSIGN(auto b_auto, MakeBatch(struct_type, R"([[40,"w"]])"));
    ASSERT_OK(auto_writer->Write(std::move(b_auto)));
    ASSERT_OK_AND_ASSIGN(auto b_mix_back,
                         MakeBatch(struct_type, R"([[50,"q"]])", {}, /*bucket=*/0));
    ASSERT_NOK_WITH_MSG(auto_writer->Write(std::move(b_mix_back)), "Cannot mix omitted-bucket");
    ASSERT_OK_AND_ASSIGN(auto m_auto, auto_writer->PrepareCommit());
    ASSERT_OK(commit->Commit(m_auto, 4));
    ASSERT_OK(auto_writer->Close());

    ASSERT_OK_AND_ASSIGN(auto explicit_writer_a, CreateWriter(table_path, "u"));
    ASSERT_OK_AND_ASSIGN(auto explicit_writer_b, CreateWriter(table_path, "u"));
    ASSERT_OK_AND_ASSIGN(auto b_exp_a, MakeBatch(struct_type, R"([[50,"m"]])", {}, /*bucket=*/0));
    ASSERT_OK_AND_ASSIGN(auto b_exp_b, MakeBatch(struct_type, R"([[60,"n"]])", {}, /*bucket=*/1));
    ASSERT_OK(explicit_writer_a->Write(std::move(b_exp_a)));
    ASSERT_OK(explicit_writer_b->Write(std::move(b_exp_b)));
    ASSERT_OK_AND_ASSIGN(auto m_exp_a, explicit_writer_a->PrepareCommit(true, 5));
    ASSERT_OK_AND_ASSIGN(auto m_exp_b, explicit_writer_b->PrepareCommit(true, 5));
    std::vector<std::shared_ptr<CommitMessage>> combined_msgs;
    combined_msgs.insert(combined_msgs.end(), m_exp_a.begin(), m_exp_a.end());
    combined_msgs.insert(combined_msgs.end(), m_exp_b.begin(), m_exp_b.end());
    ASSERT_OK(commit->Commit(combined_msgs, 5));
    ASSERT_OK(explicit_writer_a->Close());
    ASSERT_OK(explicit_writer_b->Close());

    std::set<int32_t> buckets;
    ASSERT_OK_AND_ASSIGN(auto after_exp,
                         BatchReadAll(table_path, read_fields, {}, nullptr, &buckets));
    EXPECT_EQ(buckets, (std::set<int32_t>{0, 1}));
    ExpectRowsEqual(after_exp, read_fields,
                    R"([[0,10,"x"],[0,20,"y"],[0,30,"z2"],[0,40,"w"],[0,50,"m"],[0,60,"n"]])");

    {
        arrow::FieldVector p_fields = {arrow::field("pt", arrow::int32(), /*nullable=*/false),
                                       arrow::field("id", arrow::int32(), /*nullable=*/false),
                                       arrow::field("v", arrow::utf8())};
        auto p_struct = arrow::struct_(p_fields);
        const std::string p_path = CreateTable("failed_first_write_mode", arrow::schema(p_fields),
                                               /*partition_keys=*/{"pt"},
                                               /*primary_keys=*/{"pt", "id"});
        ASSERT_OK_AND_ASSIGN(auto p_writer, CreateWriter(p_path, "u"));
        ASSERT_OK_AND_ASSIGN(auto bad_part_batch, MakeBatch(p_struct, R"([[10,1,"a"]])", {}));
        ASSERT_FALSE(p_writer->Write(std::move(bad_part_batch)).ok());
        ASSERT_OK_AND_ASSIGN(auto valid_explicit_batch,
                             MakeBatch(p_struct, R"([[10,1,"a"]])", {{"pt", "10"}}, /*bucket=*/0));
        ASSERT_OK(p_writer->Write(std::move(valid_explicit_batch)));
        ASSERT_OK(p_writer->Close());
    }

    arrow::FieldVector cp_fields = {arrow::field("pt", arrow::int32(), /*nullable=*/false),
                                    arrow::field("id", arrow::int32(), /*nullable=*/false),
                                    arrow::field("v", arrow::utf8())};
    const std::string cp_table_path =
        CreateTable("cross_part", arrow::schema(cp_fields), /*partition_keys=*/{"pt"},
                    /*primary_keys=*/{"id"});
    ASSERT_NOK_WITH_MSG(CreateWriter(cp_table_path, "u"), "KEY_DYNAMIC");
    ScanContextBuilder cp_scan_builder(cp_table_path);
    cp_scan_builder.WithStreamingMode(true).AddOption(Options::FILE_SYSTEM, "local");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<ScanContext> cp_scan_ctx, cp_scan_builder.Finish());
    ASSERT_NOK_WITH_MSG(
        TableScan::Create(std::move(cp_scan_ctx)),
        "do not support cross-partition pk table bucket=-1 in streaming scan process");

    ASSERT_NOK_WITH_MSG(
        CreateWriter(table_path, "u", true, false, {{Options::REALTIME_ENABLED, "true"}}),
        "fixed positive bucket");

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<Catalog> catalog,
                         Catalog::Create(dir_->Str(), {{Options::FILE_SYSTEM, "local"}}));
    ::ArrowSchema c_schema;
    ASSERT_TRUE(arrow::ExportSchema(*schema, &c_schema).ok());
    ASSERT_NOK_WITH_MSG(
        catalog->CreateTable(Identifier("db", "btree_dynamic"), &c_schema, /*partition_keys=*/{},
                             /*primary_keys=*/{"id"},
                             {{Options::BUCKET, "-1"},
                              {Options::DELETION_VECTORS_ENABLED, "true"},
                              {Options::PK_BTREE_INDEX_COLUMNS, "v"}},
                             /*ignore_if_exists=*/false),
        "Primary-key BTree indexes require fixed or postpone bucket mode");
}

TEST_F(DynamicBucketInteTest, StreamingReadsDiscoverNewBuckets) {
    arrow::FieldVector fields = {arrow::field("id", arrow::int32(), /*nullable=*/false),
                                 arrow::field("v", arrow::utf8())};
    auto schema = arrow::schema(fields);
    auto struct_type = arrow::struct_(fields);
    auto read_fields = WithRowKind(fields);

    {
        const std::string table_path = CreateTable("stream_delta", schema, {}, {"id"},
                                                   {{Options::DYNAMIC_BUCKET_TARGET_ROW_NUM, "2"}});
        ASSERT_OK_AND_ASSIGN(auto writer, CreateWriter(table_path, "u"));
        ASSERT_OK_AND_ASSIGN(auto commit, CreateCommit(table_path, "u"));

        ASSERT_OK_AND_ASSIGN(auto b1, MakeBatch(struct_type, R"([[1,"a"],[2,"b"]])"));
        ASSERT_OK(writer->Write(std::move(b1)));
        ASSERT_OK_AND_ASSIGN(auto m1, writer->PrepareCommit(true, 0));
        ASSERT_OK(commit->Commit(m1, 0));

        ScanContextBuilder scan_builder(table_path);
        scan_builder.WithStreamingMode(true)
            .AddOption(Options::FILE_SYSTEM, "local")
            .AddOption(Options::SCAN_MODE, StartupMode::LatestFull().ToString());
        ASSERT_OK_AND_ASSIGN(auto scan_ctx, scan_builder.Finish());
        ASSERT_OK_AND_ASSIGN(auto stream_scan, TableScan::Create(std::move(scan_ctx)));
        ASSERT_OK_AND_ASSIGN(auto plan1, stream_scan->CreatePlan());
        ASSERT_EQ(plan1->SnapshotId(), 1);
        ASSERT_EQ(plan1->Splits().size(), 1u);

        ASSERT_OK_AND_ASSIGN(auto b2, MakeBatch(struct_type, R"([[3,"c"],[4,"d"],[5,"e"]])"));
        ASSERT_OK(writer->Write(std::move(b2)));
        ASSERT_OK_AND_ASSIGN(auto m2, writer->PrepareCommit(true, 1));
        ASSERT_OK(commit->Commit(m2, 1));
        ASSERT_OK(writer->Close());

        ASSERT_OK_AND_ASSIGN(auto plan2, stream_scan->CreatePlan());
        ASSERT_EQ(plan2->SnapshotId(), 2);
        std::set<int32_t> discovered_buckets;
        for (const auto& split : plan2->Splits()) {
            auto ds = std::dynamic_pointer_cast<DataSplit>(split);
            ASSERT_NE(ds, nullptr);
            discovered_buckets.insert(ds->Bucket());
        }
        EXPECT_EQ(discovered_buckets, (std::set<int32_t>{1, 2}));

        ReadContextBuilder read_builder(table_path);
        read_builder.AddOption(Options::FILE_SYSTEM, "local");
        ASSERT_OK_AND_ASSIGN(auto read_ctx, read_builder.Finish());
        ASSERT_OK_AND_ASSIGN(auto read, TableRead::Create(std::move(read_ctx)));
        ASSERT_OK_AND_ASSIGN(auto r2, read->CreateReader(plan2->Splits()));
        ASSERT_OK_AND_ASSIGN(auto arr2, ReadResultCollector::CollectResult(std::move(r2)));
        ASSERT_OK_AND_ASSIGN(arr2,
                             ReadResultCollector::SortArray(arr2, arrow::schema(read_fields)));
        ExpectRowsEqual(arr2, read_fields, R"([[0,3,"c"],[0,4,"d"],[0,5,"e"]])");
    }

    {
        const std::string table_path = CreateTable("stream_lookup_dv", schema, {}, {"id"},
                                                   {{Options::DYNAMIC_BUCKET_TARGET_ROW_NUM, "2"},
                                                    {Options::DELETION_VECTORS_ENABLED, "true"},
                                                    {Options::CHANGELOG_PRODUCER, "lookup"},
                                                    {Options::COMMIT_FORCE_COMPACT, "true"}});
        ASSERT_OK_AND_ASSIGN(auto writer, CreateWriter(table_path, "u"));
        ASSERT_OK_AND_ASSIGN(auto commit, CreateCommit(table_path, "u"));

        ASSERT_OK_AND_ASSIGN(auto b1, MakeBatch(struct_type, R"([[1,"a"],[2,"b"]])"));
        ASSERT_OK(writer->Write(std::move(b1)));
        ASSERT_OK_AND_ASSIGN(auto m1, writer->PrepareCommit(true, 0));
        ASSERT_OK(commit->Commit(m1, 0));

        ScanContextBuilder scan_builder(table_path);
        scan_builder.WithStreamingMode(true)
            .AddOption(Options::FILE_SYSTEM, "local")
            .AddOption(Options::SCAN_MODE, StartupMode::LatestFull().ToString());
        ASSERT_OK_AND_ASSIGN(auto scan_ctx, scan_builder.Finish());
        ASSERT_OK_AND_ASSIGN(auto stream_scan, TableScan::Create(std::move(scan_ctx)));
        ASSERT_OK_AND_ASSIGN(auto init_plan, stream_scan->CreatePlan());
        ASSERT_FALSE(init_plan->Splits().empty());

        ASSERT_OK_AND_ASSIGN(
            auto b2, MakeBatch(struct_type, R"([[1,"a2"],[3,"c"],[4,"d"]])", {}, std::nullopt,
                               {RecordBatch::RowKind::UPDATE_AFTER, RecordBatch::RowKind::INSERT,
                                RecordBatch::RowKind::INSERT}));
        ASSERT_OK(writer->Write(std::move(b2)));
        ASSERT_OK_AND_ASSIGN(auto m2, writer->PrepareCommit(true, 1));
        ASSERT_OK(commit->Commit(m2, 1));
        ASSERT_OK(writer->Close());

        ASSERT_OK_AND_ASSIGN(auto followup_plan, stream_scan->CreatePlan());
        std::set<int32_t> discovered_buckets;
        for (const auto& split : followup_plan->Splits()) {
            auto ds = std::dynamic_pointer_cast<DataSplit>(split);
            ASSERT_NE(ds, nullptr);
            discovered_buckets.insert(ds->Bucket());
        }
        EXPECT_EQ(discovered_buckets, (std::set<int32_t>{0, 1}));

        ReadContextBuilder read_builder(table_path);
        read_builder.AddOption(Options::FILE_SYSTEM, "local");
        ASSERT_OK_AND_ASSIGN(auto read_ctx, read_builder.Finish());
        ASSERT_OK_AND_ASSIGN(auto read, TableRead::Create(std::move(read_ctx)));
        ASSERT_OK_AND_ASSIGN(auto reader, read->CreateReader(followup_plan->Splits()));
        ASSERT_OK_AND_ASSIGN(auto changes, ReadResultCollector::CollectResult(std::move(reader)));
        ASSERT_OK_AND_ASSIGN(changes,
                             ReadResultCollector::SortArray(changes, arrow::schema(read_fields)));
        ExpectRowsEqual(changes, read_fields, R"([[0,3,"c"],[0,4,"d"],[1,1,"a"],[2,1,"a2"]])");
    }
}

TEST_F(DynamicBucketInteTest, JavaWrittenTableContinuationCompatibility) {
    arrow::FieldVector fields = {arrow::field("id", arrow::int32(), /*nullable=*/false),
                                 arrow::field("v", arrow::utf8())};
    auto struct_type = arrow::struct_(fields);
    auto read_fields = WithRowKind(fields);

    for (const std::string& fixture_name :
         std::vector<std::string>{"pk_dynamic_bucket_mor", "pk_dynamic_bucket_dv"}) {
        SCOPED_TRACE(fixture_name);
        const std::string src_path = GetDataDir() + fmt::format("parquet/{0}.db/{0}", fixture_name);
        const std::string dst_path = PathUtil::JoinPath(dir_->Str(), fixture_name);
        std::filesystem::copy(src_path, dst_path, std::filesystem::copy_options::recursive);

        const bool with_dv = (fixture_name == "pk_dynamic_bucket_dv");
        std::map<std::string, std::string> write_opts;
        if (with_dv) {
            write_opts[Options::COMMIT_FORCE_COMPACT] = "true";
        }
        ASSERT_OK_AND_ASSIGN(auto writer,
                             CreateWriter(dst_path, "cpp-user", /*streaming=*/true,
                                          /*ignore_previous_files=*/false, write_opts));
        ASSERT_OK_AND_ASSIGN(auto commit, CreateCommit(dst_path, "cpp-user"));

        ASSERT_OK_AND_ASSIGN(
            auto batch,
            MakeBatch(struct_type,
                      R"([[1,"cpp-updated-1"],[4,"updated-4"],[7,"g"],[8,"h"],[9,"i"]])", {},
                      std::nullopt,
                      {RecordBatch::RowKind::UPDATE_AFTER, RecordBatch::RowKind::DELETE,
                       RecordBatch::RowKind::INSERT, RecordBatch::RowKind::INSERT,
                       RecordBatch::RowKind::INSERT}));
        ASSERT_OK(writer->Write(std::move(batch)));
        ASSERT_OK_AND_ASSIGN(auto msgs, writer->PrepareCommit(true, 100));
        ASSERT_OK(commit->Commit(msgs, 100));
        ASSERT_OK(writer->Close());

        std::set<int32_t> buckets;
        std::map<int32_t, std::shared_ptr<arrow::ChunkedArray>> per_bucket;
        ASSERT_OK_AND_ASSIGN(
            auto all_rows, BatchReadAll(dst_path, read_fields, {}, nullptr, &buckets, &per_bucket));
        EXPECT_EQ(buckets, (std::set<int32_t>{0, 1, 2}));
        ExpectRowsEqual(
            all_rows, read_fields,
            R"([[0,1,"cpp-updated-1"],[0,3,"c"],[0,6,"f"],[0,7,"g"],[0,8,"h"],[0,9,"i"]])");

        auto extract_ids = [](const std::shared_ptr<arrow::ChunkedArray>& arr) {
            std::set<int32_t> ids;
            for (const auto& chunk : arr->chunks()) {
                auto s = checked_pointer_cast<arrow::StructArray>(chunk);
                auto id = checked_pointer_cast<arrow::Int32Array>(s->GetFieldByName("id"));
                for (int64_t i = 0; i < id->length(); ++i) {
                    ids.insert(id->Value(i));
                }
            }
            return ids;
        };
        EXPECT_EQ(extract_ids(per_bucket[0]), (std::set<int32_t>{1, 3}));
        EXPECT_EQ(extract_ids(per_bucket[1]), (std::set<int32_t>{6}));
        EXPECT_EQ(extract_ids(per_bucket[2]), (std::set<int32_t>{7, 8, 9}));
    }
}

TEST_F(DynamicBucketInteTest, SequenceNumberInitModes) {
    arrow::FieldVector fields = {arrow::field("id", arrow::int32(), /*nullable=*/false),
                                 arrow::field("v", arrow::utf8())};
    auto schema = arrow::schema(fields);
    auto struct_type = arrow::struct_(fields);
    auto read_fields = WithRowKind(fields);

    for (const std::string& mode : std::vector<std::string>{"scan", "snapshot"}) {
        SCOPED_TRACE(mode);
        const std::string table_path =
            CreateTable("seq_init_" + mode, schema, {}, {"id"},
                        {{Options::DYNAMIC_BUCKET_TARGET_ROW_NUM, "2"},
                         {Options::WRITE_SEQUENCE_NUMBER_INIT_MODE, mode}});
        ASSERT_OK_AND_ASSIGN(auto commit, CreateCommit(table_path, "u"));

        ASSERT_OK_AND_ASSIGN(auto w1, CreateWriter(table_path, "u"));
        ASSERT_OK_AND_ASSIGN(auto b1, MakeBatch(struct_type, R"([[1,"a"],[2,"b"],[3,"c"]])"));
        ASSERT_OK(w1->Write(std::move(b1)));
        ASSERT_OK_AND_ASSIGN(auto m1, w1->PrepareCommit(true, 0));
        ASSERT_OK(commit->Commit(m1, 0));
        ASSERT_OK(w1->Close());

        ASSERT_OK_AND_ASSIGN(auto w2, CreateWriter(table_path, "u"));
        ASSERT_OK_AND_ASSIGN(
            auto b2, MakeBatch(struct_type, R"([[1,"a2"],[3,"c2"],[4,"d"]])", {}, std::nullopt,
                               {RecordBatch::RowKind::UPDATE_AFTER,
                                RecordBatch::RowKind::UPDATE_AFTER, RecordBatch::RowKind::INSERT}));
        ASSERT_OK(w2->Write(std::move(b2)));
        ASSERT_OK_AND_ASSIGN(auto m2, w2->PrepareCommit(true, 1));
        ASSERT_OK(commit->Commit(m2, 1));
        ASSERT_OK(w2->Close());

        std::set<int32_t> buckets;
        ASSERT_OK_AND_ASSIGN(auto all_rows,
                             BatchReadAll(table_path, read_fields, {}, nullptr, &buckets));
        EXPECT_EQ(buckets, (std::set<int32_t>{0, 1}));
        ExpectRowsEqual(all_rows, read_fields, R"([[0,1,"a2"],[0,2,"b"],[0,3,"c2"],[0,4,"d"]])");
    }
}

}  // namespace paimon::test
