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
#include <tuple>
#include <unordered_map>
#include <utility>
#include <vector>

#include "arrow/api.h"
#include "arrow/c/abi.h"
#include "arrow/c/bridge.h"
#include "arrow/compute/api.h"
#include "arrow/ipc/json_simple.h"
#include "fmt/format.h"
#include "gtest/gtest.h"
#include "paimon/bucket/bucket_assigner.h"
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
#include "paimon/snapshot/snapshot_file_scan.h"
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
    void FailAtomicStoreContaining(std::string pattern) {
        fail_atomic_store_pattern_ = std::move(pattern);
    }

    void FailCreateContaining(std::string pattern) {
        fail_create_pattern_ = std::move(pattern);
    }

    void ClearFaults() {
        fail_atomic_store_pattern_.clear();
        fail_create_pattern_.clear();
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
    std::string fail_atomic_store_pattern_;
    std::string fail_create_pattern_;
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

    Result<std::unique_ptr<WriteContext>> BuildWriteContext(
        const std::string& table_path, const std::string& commit_user, bool streaming,
        bool ignore_previous_files, const std::map<std::string, std::string>& options,
        const std::shared_ptr<FileSystem>& custom_fs) const {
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
        return builder.Finish();
    }

    Result<std::unique_ptr<FileStoreWrite>> CreateWriter(
        const std::string& table_path, const std::string& commit_user, bool streaming = true,
        bool ignore_previous_files = false, const std::map<std::string, std::string>& options = {},
        const std::shared_ptr<FileSystem>& custom_fs = nullptr) const {
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<WriteContext> ctx,
                               BuildWriteContext(table_path, commit_user, streaming,
                                                 ignore_previous_files, options, custom_fs));
        return FileStoreWrite::Create(std::move(ctx));
    }

    Result<std::unique_ptr<BucketAssigner>> CreateAssigner(
        const std::string& table_path, const std::string& commit_user, bool streaming = true,
        bool simple_assigner = false, const std::map<std::string, std::string>& options = {},
        const std::shared_ptr<FileSystem>& custom_fs = nullptr, int32_t num_channels = 1,
        int32_t num_assigners = 1, int32_t assign_id = 0) const {
        PAIMON_ASSIGN_OR_RAISE(
            std::unique_ptr<WriteContext> ctx,
            BuildWriteContext(table_path, commit_user, streaming,
                              /*ignore_previous_files=*/false, options, custom_fs));
        if (simple_assigner) {
            return BucketAssigner::CreateSimpleHashBucketAssigner(std::move(ctx), num_assigners,
                                                                  assign_id);
        }
        return BucketAssigner::CreateHashBucketAssigner(std::move(ctx), num_channels, num_assigners,
                                                        assign_id);
    }

    Status WriteSubBatch(FileStoreWrite* writer, const std::shared_ptr<arrow::Array>& arr,
                         const std::vector<int32_t>& row_indices,
                         const std::map<std::string, std::string>& partition, int32_t bucket,
                         const std::vector<RecordBatch::RowKind>& row_kinds = {}) const {
        arrow::Int32Builder idx_builder;
        PAIMON_RETURN_NOT_OK_FROM_ARROW(idx_builder.AppendValues(row_indices));
        std::shared_ptr<arrow::Array> indices;
        PAIMON_RETURN_NOT_OK_FROM_ARROW(idx_builder.Finish(&indices));
        PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(
            arrow::Datum taken, arrow::compute::Take(arrow::Datum(arr), arrow::Datum(indices),
                                                     arrow::compute::TakeOptions::NoBoundsCheck()));
        std::shared_ptr<arrow::Array> sub_array = taken.make_array();
        ::ArrowArray sub_c_array;
        PAIMON_RETURN_NOT_OK_FROM_ARROW(arrow::ExportArray(*sub_array, &sub_c_array));
        RecordBatchBuilder builder(&sub_c_array);
        builder.SetPartition(partition).SetBucket(bucket);
        if (!row_kinds.empty()) {
            std::vector<RecordBatch::RowKind> sub_kinds;
            sub_kinds.reserve(row_indices.size());
            for (int32_t idx : row_indices) {
                sub_kinds.push_back(row_kinds[idx]);
            }
            builder.SetRowKinds(sub_kinds);
        }
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<RecordBatch> sub_batch, builder.Finish());
        return writer->Write(std::move(sub_batch));
    }

    Status AssignAndWrite(BucketAssigner* assigner, FileStoreWrite* writer,
                          const std::shared_ptr<arrow::DataType>& struct_type,
                          const std::string& json,
                          const std::map<std::string, std::string>& partition = {},
                          const std::vector<RecordBatch::RowKind>& row_kinds = {}) const {
        std::shared_ptr<arrow::Array> arr =
            arrow::ipc::internal::json::ArrayFromJSON(struct_type, json).ValueOrDie();
        ::ArrowArray c_array;
        ::ArrowSchema c_schema;
        PAIMON_RETURN_NOT_OK_FROM_ARROW(arrow::ExportArray(*arr, &c_array, &c_schema));
        std::vector<int32_t> bucket_ids(static_cast<size_t>(arr->length()), -1);
        PAIMON_RETURN_NOT_OK(assigner->Assign(partition, &c_array, &c_schema, bucket_ids.data()));

        std::map<int32_t, std::vector<int32_t>> bucket_to_rows;
        for (int32_t i = 0; i < static_cast<int32_t>(bucket_ids.size()); ++i) {
            bucket_to_rows[bucket_ids[i]].push_back(i);
        }
        for (const auto& [bucket, row_indices] : bucket_to_rows) {
            PAIMON_RETURN_NOT_OK(
                WriteSubBatch(writer, arr, row_indices, partition, bucket, row_kinds));
        }
        return Status::OK();
    }

    BinaryRow IntPartRow(int32_t pt) const {
        BinaryRow row(1);
        BinaryRowWriter writer(&row, /*initial_size=*/32, pool_.get());
        writer.WriteInt(0, pt);
        writer.Complete();
        return row;
    }

    std::set<int32_t> ExtractIntIds(const std::shared_ptr<arrow::ChunkedArray>& arr) const {
        std::set<int32_t> ids;
        for (const auto& chunk : arr->chunks()) {
            auto s = checked_pointer_cast<arrow::StructArray>(chunk);
            auto id = checked_pointer_cast<arrow::Int32Array>(s->GetFieldByName("id"));
            for (int64_t i = 0; i < id->length(); ++i) {
                ids.insert(id->Value(i));
            }
        }
        return ids;
    }

    Result<std::unique_ptr<TableScan>> CreateStreamingScan(const std::string& table_path) const {
        ScanContextBuilder scan_builder(table_path);
        scan_builder.WithStreamingMode(true)
            .AddOption(Options::FILE_SYSTEM, "local")
            .AddOption(Options::SCAN_MODE, StartupMode::LatestFull().ToString());
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<ScanContext> scan_ctx, scan_builder.Finish());
        return TableScan::Create(std::move(scan_ctx));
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

    Result<std::unique_ptr<IndexFileHandler>> CreateIndexFileHandler(
        const std::string& table_path) const {
        SchemaManager schema_manager(fs_, table_path);
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<TableSchema> table_schema,
                               schema_manager.ReadSchema(/*schema_id=*/0));
        PAIMON_ASSIGN_OR_RAISE(CoreOptions core_options,
                               CoreOptions::FromMap(table_schema->Options()));
        auto arrow_schema = table_schema->LogicalArrowSchema();
        PAIMON_ASSIGN_OR_RAISE(
            std::shared_ptr<FileStorePathFactory> path_factory,
            FileStorePathFactory::Create(
                table_path, arrow_schema, table_schema->PartitionKeys(),
                core_options.GetPartitionDefaultName(), core_options.GetFileFormat()->Identifier(),
                core_options.DataFilePrefix(), core_options.LegacyPartitionNameEnabled(),
                /*external_paths=*/{}, /*global_index_external_paths=*/{},
                core_options.IndexFileInDataFileDir(), /*external_path_weights=*/{}, pool_));
        PAIMON_ASSIGN_OR_RAISE(
            std::unique_ptr<IndexManifestFile> index_manifest_file,
            IndexManifestFile::Create(fs_, core_options.GetManifestFormat(),
                                      core_options.GetManifestCompression(), path_factory,
                                      BucketMode::HASH_DYNAMIC, pool_, core_options));
        return std::make_unique<IndexFileHandler>(
            fs_, std::move(index_manifest_file),
            std::make_shared<IndexFilePathFactories>(path_factory),
            core_options.DeletionVectorsBitmap64(), pool_);
    }

    using HashesByBucket = std::unordered_map<std::pair<BinaryRow, int32_t>, std::set<int32_t>>;

    Result<HashesByBucket> ReadHashIndexByBucket(const std::string& table_path,
                                                 const Snapshot& snapshot) const {
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<IndexFileHandler> handler,
                               CreateIndexFileHandler(table_path));
        PAIMON_ASSIGN_OR_RAISE(
            std::vector<IndexManifestEntry> entries,
            handler->Scan(snapshot, [](const IndexManifestEntry& entry) -> Result<bool> {
                return entry.index_file->IndexType() == HashIndexFile::HASH_INDEX;
            }));
        HashesByBucket result;
        for (const IndexManifestEntry& entry : entries) {
            PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<HashIndexFile> hash_file,
                                   handler->HashIndex(entry.partition, entry.bucket));
            PAIMON_ASSIGN_OR_RAISE(std::vector<int32_t> hashes, hash_file->Read(entry.index_file));
            result[{entry.partition, entry.bucket}].insert(hashes.begin(), hashes.end());
        }
        return result;
    }

    Result<HashesByBucket> ReadHashIndexByBucket(const std::string& table_path,
                                                 int64_t snapshot_id) const {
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

    Result<std::vector<std::shared_ptr<CommitMessage>>> RoundTripMessages(
        const std::vector<std::shared_ptr<CommitMessage>>& msgs) const {
        PAIMON_ASSIGN_OR_RAISE(std::string wire_bytes, CommitMessage::SerializeList(msgs, pool_));
        return CommitMessage::DeserializeList(CommitMessage::CurrentVersion(), wire_bytes.data(),
                                              wire_bytes.size(), pool_);
    }

    Result<std::vector<std::shared_ptr<CommitMessage>>> PrepareMessages(
        const std::string& table_path, const std::string& commit_user,
        const std::shared_ptr<arrow::DataType>& struct_type, const std::string& json,
        int64_t commit_id, const std::map<std::string, std::string>& partition = {},
        const std::vector<RecordBatch::RowKind>& row_kinds = {}, bool streaming = true,
        bool ignore_previous_files = false, bool simple_assigner = false,
        const std::map<std::string, std::string>& options = {}) const {
        PAIMON_ASSIGN_OR_RAISE(
            std::unique_ptr<BucketAssigner> assigner,
            CreateAssigner(table_path, commit_user, streaming, simple_assigner, options));
        PAIMON_ASSIGN_OR_RAISE(
            std::unique_ptr<FileStoreWrite> writer,
            CreateWriter(table_path, commit_user, streaming, ignore_previous_files, options));
        PAIMON_RETURN_NOT_OK(
            AssignAndWrite(assigner.get(), writer.get(), struct_type, json, partition, row_kinds));
        PAIMON_ASSIGN_OR_RAISE(
            std::vector<std::shared_ptr<CommitMessage>> msgs,
            streaming ? writer->PrepareCommit(true, commit_id) : writer->PrepareCommit());
        PAIMON_RETURN_NOT_OK(assigner->PrepareCommit(commit_id));
        PAIMON_RETURN_NOT_OK(writer->Close());
        return msgs;
    }

    Status WriteAndCommit(FileStoreCommit* commit, const std::string& table_path,
                          const std::string& commit_user,
                          const std::shared_ptr<arrow::DataType>& struct_type,
                          const std::string& json, int64_t commit_id,
                          const std::map<std::string, std::string>& partition = {},
                          const std::vector<RecordBatch::RowKind>& row_kinds = {},
                          const std::map<std::string, std::string>& options = {}) const {
        PAIMON_ASSIGN_OR_RAISE(
            std::vector<std::shared_ptr<CommitMessage>> msgs,
            PrepareMessages(table_path, commit_user, struct_type, json, commit_id, partition,
                            row_kinds, /*streaming=*/true, /*ignore_previous_files=*/false,
                            /*simple_assigner=*/false, options));
        return commit->Commit(msgs, commit_id);
    }

    void ExpectNoDuplicatePartitionKeys(
        const std::map<int32_t, std::shared_ptr<arrow::ChunkedArray>>& per_bucket,
        size_t expected_count) const {
        std::set<std::pair<int32_t, int32_t>> seen_keys;
        for (const auto& [bucket, chunked] : per_bucket) {
            for (const auto& chunk : chunked->chunks()) {
                auto s = checked_pointer_cast<arrow::StructArray>(chunk);
                auto pt = checked_pointer_cast<arrow::Int32Array>(s->GetFieldByName("pt"));
                auto id = checked_pointer_cast<arrow::Int32Array>(s->GetFieldByName("id"));
                for (int64_t i = 0; i < pt->length(); ++i) {
                    EXPECT_TRUE(seen_keys.insert({pt->Value(i), id->Value(i)}).second)
                        << "Duplicate key (" << pt->Value(i) << "," << id->Value(i)
                        << ") in bucket " << bucket;
                }
            }
        }
        EXPECT_EQ(seen_keys.size(), expected_count);
    }

    Result<std::shared_ptr<arrow::ChunkedArray>> ReadPlanSplits(
        const std::string& table_path, const std::shared_ptr<Plan>& plan,
        const arrow::FieldVector& read_fields, std::set<int32_t>* discovered_buckets) const {
        for (const auto& split : plan->Splits()) {
            auto ds = std::dynamic_pointer_cast<DataSplit>(split);
            if (ds == nullptr) {
                return Status::Invalid("Cannot cast split to DataSplit.");
            }
            if (discovered_buckets != nullptr) {
                discovered_buckets->insert(ds->Bucket());
            }
        }
        ReadContextBuilder read_builder(table_path);
        read_builder.AddOption(Options::FILE_SYSTEM, "local");
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<ReadContext> read_ctx, read_builder.Finish());
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<TableRead> read,
                               TableRead::Create(std::move(read_ctx)));
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<BatchReader> reader,
                               read->CreateReader(plan->Splits()));
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::ChunkedArray> arr,
                               ReadResultCollector::CollectResult(std::move(reader)));
        return ReadResultCollector::SortArray(arr, arrow::schema(read_fields));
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

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<BucketAssigner> assigner,
                         CreateAssigner(table_path, "user-1"));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreWrite> writer,
                         CreateWriter(table_path, "user-1"));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreCommit> commit,
                         CreateCommit(table_path, "user-1"));

    ASSERT_OK(AssignAndWrite(assigner.get(), writer.get(), struct_type,
                             R"([[1,"a0"],[1,"a"],[2,"b"],[3,"c"],[4,"d"],[5,"e"],[6,"f"]])"));
    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<CommitMessage>> msgs1,
                         writer->PrepareCommit(/*wait_compaction=*/true, /*commit_identifier=*/0));
    ASSERT_OK(assigner->PrepareCommit(/*commit_identifier=*/0));
    ASSERT_EQ(msgs1.size(), 2u);
    ASSERT_OK(commit->Commit(msgs1, /*commit_identifier=*/0));

    ASSERT_OK_AND_ASSIGN(std::set<std::string> index_files_before_c1, ListIndexFiles(table_path));
    ASSERT_OK(
        AssignAndWrite(assigner.get(), writer.get(), struct_type,
                       R"([[1,"a"],[1,"a2"],[4,"d2"],[2,"b"],[5,"e"],[7,"g"],[8,"h"]])", {},
                       {RecordBatch::RowKind::UPDATE_BEFORE, RecordBatch::RowKind::UPDATE_AFTER,
                        RecordBatch::RowKind::UPDATE_AFTER, RecordBatch::RowKind::DELETE,
                        RecordBatch::RowKind::DELETE, RecordBatch::RowKind::INSERT,
                        RecordBatch::RowKind::INSERT}));
    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<CommitMessage>> msgs2,
                         writer->PrepareCommit(/*wait_compaction=*/true, /*commit_identifier=*/1));
    ASSERT_OK(assigner->PrepareCommit(/*commit_identifier=*/1));
    ASSERT_OK_AND_ASSIGN(std::set<std::string> index_files_after_c1, ListIndexFiles(table_path));
    EXPECT_EQ(index_files_after_c1.size(), index_files_before_c1.size() + 1);
    ASSERT_OK(commit->Commit(msgs2, /*commit_identifier=*/1));
    ASSERT_OK_AND_ASSIGN(auto hash_after_c1, ReadHashIndexByBucket(table_path, /*snapshot_id=*/2));
    EXPECT_EQ(hash_after_c1.at({BinaryRow::EmptyRow(), 0}).size(), 3u);
    EXPECT_EQ(hash_after_c1.at({BinaryRow::EmptyRow(), 1}).size(), 3u);
    EXPECT_EQ(hash_after_c1.at({BinaryRow::EmptyRow(), 2}).size(), 2u);
    ASSERT_OK(writer->Close());

    ASSERT_OK(WriteAndCommit(commit.get(), table_path, "user-1", struct_type,
                             R"([[2,"b-reborn"],[7,"g2"],[3,"c"],[9,"i"],[10,"j"]])",
                             /*commit_id=*/2, {},
                             {RecordBatch::RowKind::INSERT, RecordBatch::RowKind::UPDATE_AFTER,
                              RecordBatch::RowKind::DELETE, RecordBatch::RowKind::INSERT,
                              RecordBatch::RowKind::INSERT}));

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
        for (int32_t id : ExtractIntIds(chunked)) {
            EXPECT_TRUE(seen_ids.insert(id).second)
                << "Duplicate live key " << id << " in bucket " << bucket;
            if (bucket == 0) {
                bucket0_ids.insert(id);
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

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<BucketAssigner> assigner,
                         CreateAssigner(table_path, "user-1"));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreWrite> writer,
                         CreateWriter(table_path, "user-1"));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreCommit> commit,
                         CreateCommit(table_path, "user-1"));

    ASSERT_OK(AssignAndWrite(
        assigner.get(), writer.get(), struct_type,
        R"([[10,"k1",1,"a"],[10,"k2",2,"b"],[10,"k3",3,"c"],[10,"k4",4,"d"],[10,"k5",5,"e"],[10,"k6",6,"f"]])",
        {{"pt", "10"}}));
    ASSERT_OK(AssignAndWrite(
        assigner.get(), writer.get(), struct_type,
        R"([[20,"k1",1,"x"],[20,"k2",2,"y"],[20,"k3",3,"z"],[20,"k4",4,"w"],[20,"k5",5,"q"]])",
        {{"pt", "20"}}));
    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<CommitMessage>> msgs1,
                         writer->PrepareCommit(/*wait_compaction=*/true, /*commit_identifier=*/0));
    ASSERT_OK(assigner->PrepareCommit(/*commit_identifier=*/0));
    ASSERT_OK(commit->Commit(msgs1, /*commit_identifier=*/0));
    ASSERT_OK(writer->Close());

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<BucketAssigner> assigner2,
                         CreateAssigner(table_path, "user-1"));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreWrite> writer2,
                         CreateWriter(table_path, "user-1"));
    ASSERT_OK(AssignAndWrite(assigner2.get(), writer2.get(), struct_type,
                             R"([[10,"k5",5,"e2"],[10,"k6",6,"f"]])", {{"pt", "10"}},
                             {RecordBatch::RowKind::UPDATE_AFTER, RecordBatch::RowKind::DELETE}));
    ASSERT_OK(AssignAndWrite(assigner2.get(), writer2.get(), struct_type,
                             R"([[20,"k1",1,"x2"],[20,"k5",5,"q"]])", {{"pt", "20"}},
                             {RecordBatch::RowKind::UPDATE_AFTER, RecordBatch::RowKind::DELETE}));
    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<CommitMessage>> msgs2,
                         writer2->PrepareCommit(/*wait_compaction=*/true, /*commit_identifier=*/1));
    ASSERT_OK(assigner2->PrepareCommit(/*commit_identifier=*/1));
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

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreCommit> commit,
                         CreateCommit(table_path, "user-1"));
    ASSERT_OK_AND_ASSIGN(
        auto msgs1,
        PrepareMessages(table_path, "user-1", struct_type,
                        fmt::format(R"([[{},"first"],[{},"second"]])", k1, k2), /*commit_id=*/0));
    ASSERT_EQ(msgs1.size(), 1u);
    ASSERT_OK(commit->Commit(msgs1, /*commit_identifier=*/0));
    ASSERT_OK_AND_ASSIGN(auto collision_hash, ReadHashIndexByBucket(table_path, /*snapshot_id=*/1));
    ASSERT_EQ(collision_hash.size(), 1u);
    EXPECT_EQ(collision_hash.at({BinaryRow::EmptyRow(), 0}).size(), 1u);

    ASSERT_OK(WriteAndCommit(commit.get(), table_path, "user-1", struct_type,
                             fmt::format(R"([[{},"first-updated"],[{},"second"]])", k1, k2),
                             /*commit_id=*/1, {},
                             {RecordBatch::RowKind::UPDATE_AFTER, RecordBatch::RowKind::DELETE}));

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

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<BucketAssigner> assigner1,
                         CreateAssigner(table_path, "user-1"));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreWrite> writer1,
                         CreateWriter(table_path, "user-1"));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreCommit> commit,
                         CreateCommit(table_path, "user-1"));

    ASSERT_OK(AssignAndWrite(assigner1.get(), writer1.get(), struct_type,
                             R"([[1,"a"],[2,"b"],[3,"c"]])"));
    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<CommitMessage>> msgs1,
                         writer1->PrepareCommit(/*wait_compaction=*/true, /*commit_identifier=*/0));
    ASSERT_OK(assigner1->PrepareCommit(/*commit_identifier=*/0));
    ASSERT_OK(commit->Commit(msgs1, /*commit_identifier=*/0));

    ASSERT_OK_AND_ASSIGN(std::set<std::string> index_before_abort, ListIndexFiles(table_path));
    ASSERT_OK(AssignAndWrite(assigner1.get(), writer1.get(), struct_type,
                             R"([[1,"aborted"],[4,"d"],[5,"e"],[6,"f"]])"));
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
    ASSERT_OK(writer1->Close());

    auto fault_fs = std::make_shared<FaultInjectingFileSystem>();
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreCommit> fault_commit,
                         CreateCommit(table_path, "user-1", {}, fault_fs));

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<BucketAssigner> assigner2,
                         CreateAssigner(table_path, "user-1"));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreWrite> writer2,
                         CreateWriter(table_path, "user-1"));
    ASSERT_OK(AssignAndWrite(assigner2.get(), writer2.get(), struct_type,
                             R"([[1,"a-live"],[4,"d-live"],[5,"e-live"]])"));
    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<CommitMessage>> msgs3,
                         writer2->PrepareCommit(/*wait_compaction=*/true, /*commit_identifier=*/2));
    fault_fs->FailAtomicStoreContaining("snapshot-");
    ASSERT_FALSE(fault_commit->Commit(msgs3, /*commit_identifier=*/2).ok());
    fault_fs->ClearFaults();

    ASSERT_OK_AND_ASSIGN(int32_t retried_count, fault_commit->FilterAndCommit({{2, msgs3}}));
    EXPECT_EQ(retried_count, 1);

    ASSERT_OK_AND_ASSIGN(int32_t committed_count, fault_commit->FilterAndCommit({{2, msgs3}}));
    EXPECT_EQ(committed_count, 0);

    ASSERT_OK(AssignAndWrite(assigner2.get(), writer2.get(), struct_type, R"([[6,"f-new"]])"));
    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<CommitMessage>> msgs4,
                         writer2->PrepareCommit(/*wait_compaction=*/true, /*commit_identifier=*/3));
    ASSERT_OK(AssignAndWrite(assigner2.get(), writer2.get(), struct_type, R"([[4,"d-upd"]])", {},
                             {RecordBatch::RowKind::UPDATE_AFTER}));
    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<CommitMessage>> msgs5,
                         writer2->PrepareCommit(/*wait_compaction=*/true, /*commit_identifier=*/4));
    ASSERT_OK_AND_ASSIGN(auto restored_msgs4, RoundTripMessages(msgs4));
    ASSERT_OK_AND_ASSIGN(auto restored_msgs5, RoundTripMessages(msgs5));
    ASSERT_OK_AND_ASSIGN(int32_t ordered_count,
                         fault_commit->FilterAndCommit({{3, restored_msgs4}, {4, restored_msgs5}}));
    EXPECT_EQ(ordered_count, 2);
    ASSERT_OK(writer2->Close());

    std::set<int32_t> buckets;
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::ChunkedArray> all_rows,
                         BatchReadAll(table_path, read_fields, {}, nullptr, &buckets));
    EXPECT_EQ(buckets, (std::set<int32_t>{0, 1}));
    ExpectRowsEqual(
        all_rows, read_fields,
        R"([[0,1,"a-live"],[0,2,"b"],[0,3,"c"],[0,4,"d-upd"],[0,5,"e-live"],[0,6,"f-new"]])");
    ASSERT_OK_AND_ASSIGN(auto latest_snap_opt, SnapshotManager(fs_, table_path).LatestSnapshot());
    ASSERT_TRUE(latest_snap_opt.has_value());
    ASSERT_OK_AND_ASSIGN(auto hash_after_retry,
                         ReadHashIndexByBucket(table_path, latest_snap_opt->Id()));
    EXPECT_EQ(hash_after_retry.at({BinaryRow::EmptyRow(), 0}).size(), 3u);
    EXPECT_EQ(hash_after_retry.at({BinaryRow::EmptyRow(), 1}).size(), 3u);

    const std::string batch_retry_path =
        CreateTable("batch_unique_user_retry", schema, {}, {"id"},
                    {{Options::DYNAMIC_BUCKET_TARGET_ROW_NUM, "2"}});
    ASSERT_OK_AND_ASSIGN(
        auto batch1_msgs,
        PrepareMessages(batch_retry_path, "batch-user-1", struct_type, R"([[1,"b1"]])",
                        /*commit_id=*/0, {}, {}, /*streaming=*/false));
    ASSERT_OK_AND_ASSIGN(auto batch1_commit, CreateCommit(batch_retry_path, "batch-user-1"));
    ASSERT_OK(batch1_commit->Commit(batch1_msgs));

    ASSERT_OK_AND_ASSIGN(
        auto batch2_msgs,
        PrepareMessages(batch_retry_path, "batch-user-2", struct_type, R"([[2,"b2"]])",
                        /*commit_id=*/0, {}, {}, /*streaming=*/false));

    ASSERT_OK_AND_ASSIGN(auto batch2_commit,
                         CreateCommit(batch_retry_path, "batch-user-2", {}, fault_fs));
    fault_fs->FailAtomicStoreContaining("snapshot-2");
    ASSERT_FALSE(batch2_commit->Commit(batch2_msgs).ok());
    fault_fs->ClearFaults();

    ASSERT_OK_AND_ASSIGN(
        int32_t batch2_retried,
        batch2_commit->FilterAndCommit({{BATCH_WRITE_COMMIT_IDENTIFIER, batch2_msgs}}));
    EXPECT_EQ(batch2_retried, 1);
    ASSERT_OK_AND_ASSIGN(int32_t batch2_dup, batch2_commit->FilterAndCommit(
                                                 {{BATCH_WRITE_COMMIT_IDENTIFIER, batch2_msgs}}));
    EXPECT_EQ(batch2_dup, 0);
    ASSERT_OK_AND_ASSIGN(auto batch_retry_rows, BatchReadAll(batch_retry_path, read_fields));
    ExpectRowsEqual(batch_retry_rows, read_fields, R"([[0,1,"b1"],[0,2,"b2"]])");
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

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<BucketAssigner> assigner,
                         CreateAssigner(table_path, "user-1"));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreWrite> writer,
                         CreateWriter(table_path, "user-1"));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreCommit> commit,
                         CreateCommit(table_path, "user-1"));

    ASSERT_OK(AssignAndWrite(assigner.get(), writer.get(), struct_type,
                             R"([[1,"a0"],[1,"a"],[2,"b"],[3,"c"],[4,"d"],[5,"e"],[6,"f"]])"));
    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<CommitMessage>> msgs1,
                         writer->PrepareCommit(/*wait_compaction=*/true, /*commit_identifier=*/0));
    ASSERT_OK(commit->Commit(msgs1, /*commit_identifier=*/0));

    ASSERT_OK(AssignAndWrite(
        assigner.get(), writer.get(), struct_type, R"([[1,"a2"],[4,"d2"],[2,"b"],[5,"e"]])", {},
        {RecordBatch::RowKind::UPDATE_AFTER, RecordBatch::RowKind::UPDATE_AFTER,
         RecordBatch::RowKind::DELETE, RecordBatch::RowKind::DELETE}));
    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<CommitMessage>> msgs2,
                         writer->PrepareCommit(/*wait_compaction=*/true, /*commit_identifier=*/1));
    ASSERT_OK(commit->Commit(msgs2, /*commit_identifier=*/1));

    ASSERT_OK(writer->Compact(/*partition=*/{}, /*bucket=*/0, /*full_compaction=*/true));
    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<CommitMessage>> compact_msgs,
                         writer->PrepareCommit(/*wait_compaction=*/true, /*commit_identifier=*/2));
    ASSERT_OK(commit->Commit(compact_msgs, /*commit_identifier=*/2));

    ASSERT_OK(AssignAndWrite(assigner.get(), writer.get(), struct_type, R"([[7,"g"],[8,"h"]])"));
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

    ASSERT_OK(WriteAndCommit(commit.get(), table_path, "user-1", struct_type,
                             R"([[1,"a3"],[7,"g2"],[9,"i"]])", /*commit_id=*/4, {},
                             {RecordBatch::RowKind::UPDATE_AFTER,
                              RecordBatch::RowKind::UPDATE_AFTER, RecordBatch::RowKind::INSERT}));

    ASSERT_OK_AND_ASSIGN(int32_t expired2, expire_commit->Expire());
    EXPECT_GT(expired2, 0);
    ASSERT_OK_AND_ASSIGN(std::optional<Tag> tag_v1, TagManager(fs_, table_path).Get("v1"));
    ASSERT_TRUE(tag_v1.has_value());
    ASSERT_TRUE(tag_v1->IndexManifest().has_value());
    ASSERT_OK_AND_ASSIGN(auto tag_hashes, ReadHashIndexByBucket(table_path, *tag_v1));
    EXPECT_EQ(tag_hashes.size(), 3u);
    EXPECT_EQ(tag_hashes.at({BinaryRow::EmptyRow(), 2}).size(), 2u);
    ASSERT_OK_AND_ASSIGN(std::optional<int64_t> latest_snap_id, snap_mgr.LatestSnapshotId());
    ASSERT_TRUE(latest_snap_id.has_value());
    ASSERT_OK_AND_ASSIGN(auto latest_hashes, ReadHashIndexByBucket(table_path, *latest_snap_id));
    EXPECT_EQ(latest_hashes.at({BinaryRow::EmptyRow(), 2}).size(), 3u);

    std::set<int32_t> buckets;
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::ChunkedArray> all_rows,
                         BatchReadAll(table_path, read_fields, {}, nullptr, &buckets));
    EXPECT_EQ(buckets, (std::set<int32_t>{0, 1, 2}));
    ExpectRowsEqual(
        all_rows, read_fields,
        R"([[0,1,"a3"],[0,3,"c"],[0,4,"d2"],[0,6,"f"],[0,7,"g2"],[0,8,"h"],[0,9,"i"]])");

    arrow::FieldVector part_fields = {arrow::field("pt", arrow::int32(), /*nullable=*/false),
                                      arrow::field("id", arrow::int32(), /*nullable=*/false),
                                      arrow::field("v", arrow::utf8())};
    auto part_struct = arrow::struct_(part_fields);
    auto part_read_fields = WithRowKind(part_fields);
    const std::string part_dv_path =
        CreateTable("part_dv_scoped", arrow::schema(part_fields), /*partition_keys=*/{"pt"},
                    /*primary_keys=*/{"pt", "id"},
                    {{Options::DYNAMIC_BUCKET_TARGET_ROW_NUM, "2"},
                     {Options::DELETION_VECTORS_ENABLED, "true"},
                     {Options::COMMIT_FORCE_COMPACT, "true"}});
    ASSERT_OK_AND_ASSIGN(auto part_commit, CreateCommit(part_dv_path, "part-dv-user"));
    ASSERT_OK(WriteAndCommit(part_commit.get(), part_dv_path, "part-dv-user", part_struct,
                             R"([[10,1,"a"],[10,2,"b"],[10,3,"c"],[10,4,"d"]])", /*commit_id=*/0,
                             {{"pt", "10"}}));
    ASSERT_OK(WriteAndCommit(part_commit.get(), part_dv_path, "part-dv-user", part_struct,
                             R"([[20,1,"x"],[20,2,"y"],[20,3,"z"]])", /*commit_id=*/1,
                             {{"pt", "20"}}));
    SnapshotManager part_snap_mgr(fs_, part_dv_path);
    ASSERT_OK_AND_ASSIGN(std::optional<int64_t> snap_after_inserts,
                         part_snap_mgr.LatestSnapshotId());
    ASSERT_TRUE(snap_after_inserts.has_value());

    ASSERT_OK(WriteAndCommit(part_commit.get(), part_dv_path, "part-dv-user", part_struct,
                             R"([[10,1,"a2"],[10,4,"d"],[10,5,"e"]])", /*commit_id=*/2,
                             {{"pt", "10"}},
                             {RecordBatch::RowKind::UPDATE_AFTER, RecordBatch::RowKind::DELETE,
                              RecordBatch::RowKind::INSERT}));
    ASSERT_OK(WriteAndCommit(part_commit.get(), part_dv_path, "part-dv-user", part_struct,
                             R"([[20,2,"y2"],[20,3,"z"]])", /*commit_id=*/3, {{"pt", "20"}},
                             {RecordBatch::RowKind::UPDATE_AFTER, RecordBatch::RowKind::DELETE}));

    ASSERT_OK_AND_ASSIGN(std::optional<Snapshot> part_latest, part_snap_mgr.LatestSnapshot());
    ASSERT_TRUE(part_latest.has_value());
    ASSERT_OK_AND_ASSIGN(auto part_dv_hashes, ReadHashIndexByBucket(part_dv_path, *part_latest));
    EXPECT_EQ(part_dv_hashes.size(), 5u);

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<IndexFileHandler> part_handler,
                         CreateIndexFileHandler(part_dv_path));
    ASSERT_OK_AND_ASSIGN(
        std::vector<IndexManifestEntry> part_dv_entries,
        part_handler->Scan(*part_latest, [](const IndexManifestEntry& entry) -> Result<bool> {
            return entry.index_file->IndexType() ==
                   DeletionVectorsIndexFile::DELETION_VECTORS_INDEX;
        }));
    EXPECT_GE(part_dv_entries.size(), 2u);

    std::map<int32_t, std::shared_ptr<arrow::ChunkedArray>> part_per_bucket;
    ASSERT_OK_AND_ASSIGN(auto part_latest_rows, BatchReadAll(part_dv_path, part_read_fields, {},
                                                             nullptr, nullptr, &part_per_bucket));
    ExpectRowsEqual(
        part_latest_rows, part_read_fields,
        R"([[0,10,1,"a2"],[0,10,2,"b"],[0,10,3,"c"],[0,10,5,"e"],[0,20,1,"x"],[0,20,2,"y2"]])");
    ExpectNoDuplicatePartitionKeys(part_per_bucket, /*expected_count=*/6u);

    auto pt10_pred = PredicateBuilder::Equal(/*field_index=*/0, "pt", FieldType::INT, Literal(10));
    ASSERT_OK_AND_ASSIGN(auto pt10_latest_rows,
                         BatchReadAll(part_dv_path, part_read_fields, {}, pt10_pred));
    ExpectRowsEqual(pt10_latest_rows, part_read_fields,
                    R"([[0,10,1,"a2"],[0,10,2,"b"],[0,10,3,"c"],[0,10,5,"e"]])");

    ASSERT_OK_AND_ASSIGN(
        auto historical_rows,
        BatchReadAll(part_dv_path, part_read_fields,
                     {{Options::SCAN_SNAPSHOT_ID, std::to_string(*snap_after_inserts)}}));
    ExpectRowsEqual(historical_rows, part_read_fields,
                    R"([[0,10,1,"a"],[0,10,2,"b"],[0,10,3,"c"],[0,10,4,"d"],
                        [0,20,1,"x"],[0,20,2,"y"],[0,20,3,"z"]])");
}

TEST_F(DynamicBucketInteTest, MergeEnginesPartialUpdateFirstRowAggregation) {
    {
        arrow::FieldVector fields = {arrow::field("id", arrow::int32(), /*nullable=*/false),
                                     arrow::field("a", arrow::utf8()),
                                     arrow::field("b", arrow::int32())};
        auto struct_type = arrow::struct_(fields);
        auto read_fields = WithRowKind(fields);
        const std::string table_path = CreateTable("pu_dynamic", arrow::schema(fields), {}, {"id"},
                                                   {{Options::DYNAMIC_BUCKET_TARGET_ROW_NUM, "2"},
                                                    {Options::MERGE_ENGINE, "partial-update"}});
        ASSERT_OK_AND_ASSIGN(auto commit, CreateCommit(table_path, "u"));
        ASSERT_OK(WriteAndCommit(commit.get(), table_path, "u", struct_type,
                                 R"([[1,"x",null],[2,"y",null],[3,"z",10]])", 0));
        ASSERT_OK(WriteAndCommit(commit.get(), table_path, "u", struct_type,
                                 R"([[1,null,100],[3,"z2",null]])", 1));
        ASSERT_OK_AND_ASSIGN(auto rows, BatchReadAll(table_path, read_fields));
        ExpectRowsEqual(rows, read_fields, R"([[0,1,"x",100],[0,2,"y",null],[0,3,"z2",10]])");
    }

    {
        arrow::FieldVector fields = {arrow::field("id", arrow::int32(), /*nullable=*/false),
                                     arrow::field("v", arrow::utf8())};
        auto struct_type = arrow::struct_(fields);
        auto read_fields = WithRowKind(fields);
        const std::string table_path = CreateTable("fr_dynamic", arrow::schema(fields), {}, {"id"},
                                                   {{Options::DYNAMIC_BUCKET_TARGET_ROW_NUM, "2"},
                                                    {Options::MERGE_ENGINE, "first-row"},
                                                    {Options::COMMIT_FORCE_COMPACT, "true"}});
        ASSERT_OK_AND_ASSIGN(auto commit, CreateCommit(table_path, "u"));
        ASSERT_OK(WriteAndCommit(commit.get(), table_path, "u", struct_type,
                                 R"([[1,"first1"],[2,"first2"],[3,"first3"]])", 0));
        ASSERT_OK(WriteAndCommit(commit.get(), table_path, "u", struct_type,
                                 R"([[1,"later1"],[3,"later3"],[4,"first4"]])", 1));
        ASSERT_OK_AND_ASSIGN(auto rows, BatchReadAll(table_path, read_fields));
        ExpectRowsEqual(rows, read_fields,
                        R"([[0,1,"first1"],[0,2,"first2"],[0,3,"first3"],[0,4,"first4"]])");
    }

    {
        arrow::FieldVector fields = {arrow::field("id", arrow::int32(), /*nullable=*/false),
                                     arrow::field("cnt", arrow::int32())};
        auto struct_type = arrow::struct_(fields);
        auto read_fields = WithRowKind(fields);
        const std::string table_path = CreateTable("agg_dynamic", arrow::schema(fields), {}, {"id"},
                                                   {{Options::DYNAMIC_BUCKET_TARGET_ROW_NUM, "2"},
                                                    {Options::MERGE_ENGINE, "aggregation"},
                                                    {"fields.cnt.aggregate-function", "sum"}});
        ASSERT_OK_AND_ASSIGN(auto commit, CreateCommit(table_path, "u"));
        ASSERT_OK(WriteAndCommit(commit.get(), table_path, "u", struct_type,
                                 R"([[1,10],[2,20],[3,30]])", 0));
        ASSERT_OK(
            WriteAndCommit(commit.get(), table_path, "u", struct_type, R"([[1,5],[3,7]])", 1));
        ASSERT_OK_AND_ASSIGN(auto rows, BatchReadAll(table_path, read_fields));
        ExpectRowsEqual(rows, read_fields, R"([[0,1,15],[0,2,20],[0,3,37]])");
    }
}

TEST_F(DynamicBucketInteTest, BatchOverwriteAndRestart) {
    arrow::FieldVector fields = {arrow::field("id", arrow::int32(), /*nullable=*/false),
                                 arrow::field("v", arrow::utf8())};
    auto schema = arrow::schema(fields);
    auto struct_type = arrow::struct_(fields);
    auto read_fields = WithRowKind(fields);

    const std::string table_path = CreateTable("overwrite_explicit", schema, {}, {"id"},
                                               {{Options::DYNAMIC_BUCKET_TARGET_ROW_NUM, "2"}});
    auto fault_fs = std::make_shared<FaultInjectingFileSystem>();
    ASSERT_OK_AND_ASSIGN(auto commit, CreateCommit(table_path, "u", {}, fault_fs));
    ASSERT_OK(WriteAndCommit(commit.get(), table_path, "u", struct_type,
                             R"([[1,"a"],[2,"b"],[3,"c"],[4,"d"]])", 0));

    auto assign_one = [&](BucketAssigner* assigner, int32_t id) -> Result<int32_t> {
        auto arr = arrow::ipc::internal::json::ArrayFromJSON(struct_type,
                                                             fmt::format(R"([[{},"check"]])", id))
                       .ValueOrDie();
        ::ArrowArray c_arr;
        ::ArrowSchema c_schema;
        PAIMON_RETURN_NOT_OK_FROM_ARROW(arrow::ExportArray(*arr, &c_arr, &c_schema));
        int32_t bucket = -1;
        PAIMON_RETURN_NOT_OK(assigner->Assign(&c_arr, &c_schema, &bucket));
        return bucket;
    };
    ASSERT_OK_AND_ASSIGN(auto hash_ctx,
                         BuildWriteContext(table_path, "u", false, true, {}, nullptr));
    ASSERT_OK_AND_ASSIGN(auto hash_assigner,
                         BucketAssigner::CreateHashBucketAssigner(std::move(hash_ctx), 1, 1, 0));
    ASSERT_OK_AND_ASSIGN(auto simple_ctx,
                         BuildWriteContext(table_path, "u", false, false, {}, nullptr));
    ASSERT_OK_AND_ASSIGN(auto simple_assigner, BucketAssigner::CreateSimpleHashBucketAssigner(
                                                   std::move(simple_ctx), 1, 0));
    ASSERT_OK_AND_ASSIGN(int32_t restored_bucket_for_3, assign_one(hash_assigner.get(), 3));
    ASSERT_OK_AND_ASSIGN(int32_t fresh_bucket_for_3, assign_one(simple_assigner.get(), 3));
    EXPECT_EQ(restored_bucket_for_3, 1);
    EXPECT_EQ(fresh_bucket_for_3, 0);

    ASSERT_OK_AND_ASSIGN(
        auto m_ov, PrepareMessages(table_path, "u", struct_type, R"([[10,"x"],[20,"y"]])", 1, {},
                                   {}, /*streaming=*/false, /*ignore_previous_files=*/true,
                                   /*simple_assigner=*/true));
    ASSERT_OK(commit->Overwrite(/*partition=*/{}, m_ov, /*commit_identifier=*/1));

    std::set<int32_t> buckets;
    ASSERT_OK_AND_ASSIGN(auto ov_rows,
                         BatchReadAll(table_path, read_fields, {}, nullptr, &buckets));
    EXPECT_EQ(buckets, (std::set<int32_t>{0}));
    ExpectRowsEqual(ov_rows, read_fields, R"([[0,10,"x"],[0,20,"y"]])");

    ASSERT_OK_AND_ASSIGN(auto hash_map, ReadHashIndexByBucket(table_path, /*snapshot_id=*/2));
    EXPECT_EQ(hash_map.size(), 1u);
    EXPECT_EQ(hash_map.count({BinaryRow::EmptyRow(), 0}), 1u);
    EXPECT_EQ(hash_map.at({BinaryRow::EmptyRow(), 0}).size(), 2u);

    ASSERT_NOK_WITH_MSG(CreateWriter(table_path, "u", /*streaming=*/true,
                                     /*ignore_previous_files=*/true),
                        "do not support ignore_previous_files in streaming mode");

    ASSERT_OK_AND_ASSIGN(auto m_grow,
                         PrepareMessages(table_path, "u", struct_type, R"([[25,"g"]])", 2));
    ASSERT_OK_AND_ASSIGN(auto m_grow_wire, RoundTripMessages(m_grow));
    ASSERT_OK(commit->Commit(m_grow_wire, 2));

    ASSERT_OK_AND_ASSIGN(auto overwrite_messages_raw,
                         PrepareMessages(table_path, "u", struct_type, R"([[10,"x2"],[20,"y2"]])",
                                         3, {}, {}, /*streaming=*/false,
                                         /*ignore_previous_files=*/true, /*simple_assigner=*/true));
    ASSERT_OK_AND_ASSIGN(auto round_tripped_overwrite_messages,
                         RoundTripMessages(overwrite_messages_raw));
    fault_fs->FailAtomicStoreContaining("snapshot-4");
    Status overwrite_fail_status = commit->Overwrite(
        /*partition=*/{}, round_tripped_overwrite_messages, /*commit_identifier=*/3);
    ASSERT_FALSE(overwrite_fail_status.ok());
    fault_fs->ClearFaults();

    ASSERT_OK_AND_ASSIGN(int32_t retried, commit->FilterAndOverwrite(
                                              /*partition=*/{}, round_tripped_overwrite_messages,
                                              /*commit_identifier=*/3));
    EXPECT_EQ(retried, 1);
    ASSERT_OK_AND_ASSIGN(
        int32_t duplicate_retry,
        commit->FilterAndOverwrite(/*partition=*/{}, round_tripped_overwrite_messages,
                                   /*commit_identifier=*/3));
    EXPECT_EQ(duplicate_retry, 0);

    ASSERT_OK_AND_ASSIGN(auto retried_rows, BatchReadAll(table_path, read_fields));
    ExpectRowsEqual(retried_rows, read_fields, R"([[0,10,"x2"],[0,20,"y2"]])");

    ASSERT_OK(WriteAndCommit(commit.get(), table_path, "u", struct_type, R"([[1,"a-new"]])", 4));
    std::map<int32_t, std::shared_ptr<arrow::ChunkedArray>> per_bucket;
    ASSERT_OK_AND_ASSIGN(auto final_rows,
                         BatchReadAll(table_path, read_fields, {}, nullptr, nullptr, &per_bucket));
    ExpectRowsEqual(final_rows, read_fields, R"([[0,1,"a-new"],[0,10,"x2"],[0,20,"y2"]])");
    std::set<int32_t> seen_ids;
    for (const auto& [_, chunked] : per_bucket) {
        for (int32_t id : ExtractIntIds(chunked)) {
            EXPECT_TRUE(seen_ids.insert(id).second);
        }
    }
    EXPECT_EQ(seen_ids, (std::set<int32_t>{1, 10, 20}));

    arrow::FieldVector part_fields = {arrow::field("pt", arrow::int32(), /*nullable=*/false),
                                      arrow::field("id", arrow::int32(), /*nullable=*/false),
                                      arrow::field("v", arrow::utf8())};
    auto part_struct_type = arrow::struct_(part_fields);
    auto part_read_fields = WithRowKind(part_fields);
    const std::string part_ov_path =
        CreateTable("part_overwrite", arrow::schema(part_fields), /*partition_keys=*/{"pt"},
                    /*primary_keys=*/{"pt", "id"}, {{Options::DYNAMIC_BUCKET_TARGET_ROW_NUM, "2"}});
    ASSERT_OK_AND_ASSIGN(auto part_commit, CreateCommit(part_ov_path, "u"));
    ASSERT_OK(WriteAndCommit(part_commit.get(), part_ov_path, "u", part_struct_type,
                             R"([[10,1,"a"],[10,2,"b"],[10,3,"c"],[10,4,"d"]])", 0,
                             {{"pt", "10"}}));
    ASSERT_OK(WriteAndCommit(part_commit.get(), part_ov_path, "u", part_struct_type,
                             R"([[20,1,"x"],[20,2,"y"],[20,3,"z"]])", 1, {{"pt", "20"}}));

    ASSERT_OK_AND_ASSIGN(
        auto part_ov_msgs,
        PrepareMessages(part_ov_path, "u", part_struct_type, R"([[10,100,"ov1"],[10,200,"ov2"]])",
                        2, {{"pt", "10"}}, {}, /*streaming=*/false, /*ignore_previous_files=*/true,
                        /*simple_assigner=*/true));
    ASSERT_OK(part_commit->Overwrite({{"pt", "10"}}, part_ov_msgs, /*commit_identifier=*/2));

    BinaryRow pt10 = IntPartRow(10);
    BinaryRow pt20 = IntPartRow(20);
    ASSERT_OK_AND_ASSIGN(auto part_hashes, ReadHashIndexByBucket(part_ov_path, /*snapshot_id=*/3));
    EXPECT_EQ(part_hashes.size(), 3u);
    EXPECT_EQ(part_hashes.at({pt10, 0}).size(), 2u);
    EXPECT_EQ(part_hashes.count({pt10, 1}), 0u);
    EXPECT_EQ(part_hashes.at({pt20, 0}).size(), 2u);
    EXPECT_EQ(part_hashes.at({pt20, 1}).size(), 1u);

    ASSERT_OK(WriteAndCommit(part_commit.get(), part_ov_path, "u", part_struct_type,
                             R"([[10,100,"ov1-upd"],[10,300,"ov3"]])", 3, {{"pt", "10"}},
                             {RecordBatch::RowKind::UPDATE_AFTER, RecordBatch::RowKind::INSERT}));
    ASSERT_OK(WriteAndCommit(part_commit.get(), part_ov_path, "u", part_struct_type,
                             R"([[20,3,"z2"],[20,4,"w"]])", 4, {{"pt", "20"}},
                             {RecordBatch::RowKind::UPDATE_AFTER, RecordBatch::RowKind::INSERT}));

    std::map<int32_t, std::shared_ptr<arrow::ChunkedArray>> part_per_bucket;
    ASSERT_OK_AND_ASSIGN(auto part_final_rows, BatchReadAll(part_ov_path, part_read_fields, {},
                                                            nullptr, nullptr, &part_per_bucket));
    ExpectRowsEqual(part_final_rows, part_read_fields,
                    R"([[0,10,100,"ov1-upd"],[0,10,200,"ov2"],[0,10,300,"ov3"],
            [0,20,1,"x"],[0,20,2,"y"],[0,20,3,"z2"],[0,20,4,"w"]])");
    ExpectNoDuplicatePartitionKeys(part_per_bucket, /*expected_count=*/7u);

    const std::string part_dv_ov_path =
        CreateTable("part_dv_overwrite", arrow::schema(part_fields), /*partition_keys=*/{"pt"},
                    /*primary_keys=*/{"pt", "id"},
                    {{Options::DYNAMIC_BUCKET_TARGET_ROW_NUM, "2"},
                     {Options::DELETION_VECTORS_ENABLED, "true"},
                     {Options::COMMIT_FORCE_COMPACT, "true"}});
    ASSERT_OK_AND_ASSIGN(auto dv_ov_commit, CreateCommit(part_dv_ov_path, "u"));
    ASSERT_OK(WriteAndCommit(dv_ov_commit.get(), part_dv_ov_path, "u", part_struct_type,
                             R"([[10,1,"a"],[10,2,"b"],[10,3,"c"]])", 0, {{"pt", "10"}}));
    ASSERT_OK(WriteAndCommit(dv_ov_commit.get(), part_dv_ov_path, "u", part_struct_type,
                             R"([[10,1,"a2"]])", 1, {{"pt", "10"}},
                             {RecordBatch::RowKind::UPDATE_AFTER}));
    ASSERT_OK(WriteAndCommit(dv_ov_commit.get(), part_dv_ov_path, "u", part_struct_type,
                             R"([[20,1,"x"],[20,2,"y"]])", 2, {{"pt", "20"}}));
    ASSERT_OK(WriteAndCommit(dv_ov_commit.get(), part_dv_ov_path, "u", part_struct_type,
                             R"([[20,1,"x2"]])", 3, {{"pt", "20"}},
                             {RecordBatch::RowKind::UPDATE_AFTER}));
    ASSERT_OK_AND_ASSIGN(
        auto dv_ov_msgs,
        PrepareMessages(part_dv_ov_path, "u", part_struct_type, R"([[10,99,"fresh"]])", 4,
                        {{"pt", "10"}}, {}, /*streaming=*/false, /*ignore_previous_files=*/true,
                        /*simple_assigner=*/true));
    ASSERT_OK(dv_ov_commit->Overwrite({{"pt", "10"}}, dv_ov_msgs, /*commit_identifier=*/4));
    ASSERT_OK_AND_ASSIGN(auto dv_ov_rows, BatchReadAll(part_dv_ov_path, part_read_fields));
    ExpectRowsEqual(dv_ov_rows, part_read_fields,
                    R"([[0,10,99,"fresh"],[0,20,1,"x2"],[0,20,2,"y"]])");
    SnapshotManager dv_ov_snap_mgr(fs_, part_dv_ov_path);
    ASSERT_OK_AND_ASSIGN(std::optional<Snapshot> dv_ov_latest, dv_ov_snap_mgr.LatestSnapshot());
    ASSERT_TRUE(dv_ov_latest.has_value());
    ASSERT_OK_AND_ASSIGN(auto dv_ov_hashes, ReadHashIndexByBucket(part_dv_ov_path, *dv_ov_latest));
    EXPECT_EQ(dv_ov_hashes.at({pt10, 0}).size(), 1u);
    EXPECT_EQ(dv_ov_hashes.count({pt10, 1}), 0u);
    EXPECT_EQ(dv_ov_hashes.at({pt20, 0}).size(), 2u);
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
    ASSERT_OK(
        WriteAndCommit(commit.get(), table_path, "u", struct_type, R"([[10,"x"],[20,"y"]])", 0));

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

    ASSERT_OK_AND_ASSIGN(auto b_omitted, MakeBatch(struct_type, R"([[30,"z"]])"));
    ASSERT_NOK_WITH_MSG(explicit_writer->Write(std::move(b_omitted)),
                        "Dynamic-bucket primary-key mode requires an explicit bucket");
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
    ASSERT_OK_AND_ASSIGN(auto m_exp, explicit_writer->PrepareCommit(true, 2));
    ASSERT_OK(commit->Commit(m_exp, 2));
    ASSERT_OK(explicit_writer->Close());

    ASSERT_OK_AND_ASSIGN(auto explicit_writer2, CreateWriter(table_path, "u"));
    ASSERT_OK_AND_ASSIGN(std::set<std::string> index_before_dup_exp, ListIndexFiles(table_path));
    ASSERT_OK_AND_ASSIGN(auto repeated_key_batch,
                         MakeBatch(struct_type, R"([[30,"z2"]])", {}, /*bucket=*/1));
    ASSERT_OK(explicit_writer2->Write(std::move(repeated_key_batch)));
    ASSERT_OK_AND_ASSIGN(auto m_exp_dup, explicit_writer2->PrepareCommit(true, 3));
    ASSERT_OK_AND_ASSIGN(std::set<std::string> index_after_dup_exp, ListIndexFiles(table_path));
    EXPECT_EQ(index_after_dup_exp, index_before_dup_exp);
    ASSERT_OK(commit->Commit(m_exp_dup, 3));
    ASSERT_OK(explicit_writer2->Close());

    ASSERT_OK_AND_ASSIGN(auto explicit_writer_a, CreateWriter(table_path, "u"));
    ASSERT_OK_AND_ASSIGN(auto explicit_writer_b, CreateWriter(table_path, "u"));
    ASSERT_OK_AND_ASSIGN(auto b_exp_a, MakeBatch(struct_type, R"([[50,"m"]])", {}, /*bucket=*/0));
    ASSERT_OK_AND_ASSIGN(auto b_exp_b, MakeBatch(struct_type, R"([[60,"n"]])", {}, /*bucket=*/1));
    ASSERT_OK(explicit_writer_a->Write(std::move(b_exp_a)));
    ASSERT_OK(explicit_writer_b->Write(std::move(b_exp_b)));
    ASSERT_OK_AND_ASSIGN(auto m_exp_a, explicit_writer_a->PrepareCommit(true, 4));
    ASSERT_OK_AND_ASSIGN(auto m_exp_b, explicit_writer_b->PrepareCommit(true, 4));
    std::vector<std::shared_ptr<CommitMessage>> combined_msgs;
    combined_msgs.insert(combined_msgs.end(), m_exp_a.begin(), m_exp_a.end());
    combined_msgs.insert(combined_msgs.end(), m_exp_b.begin(), m_exp_b.end());
    ASSERT_OK(commit->Commit(combined_msgs, 4));
    ASSERT_OK(explicit_writer_a->Close());
    ASSERT_OK(explicit_writer_b->Close());

    std::set<int32_t> buckets;
    ASSERT_OK_AND_ASSIGN(auto after_exp,
                         BatchReadAll(table_path, read_fields, {}, nullptr, &buckets));
    EXPECT_EQ(buckets, (std::set<int32_t>{0, 1}));
    ExpectRowsEqual(after_exp, read_fields,
                    R"([[0,10,"x"],[0,20,"y"],[0,30,"z2"],[0,50,"m"],[0,60,"n"]])");

    {
        arrow::FieldVector p_fields = {arrow::field("pt", arrow::int32(), /*nullable=*/false),
                                       arrow::field("id", arrow::int32(), /*nullable=*/false),
                                       arrow::field("v", arrow::utf8())};
        auto p_struct = arrow::struct_(p_fields);
        const std::string p_path = CreateTable("missing_partition_then_valid",
                                               arrow::schema(p_fields), /*partition_keys=*/{"pt"},
                                               /*primary_keys=*/{"pt", "id"});
        ASSERT_OK_AND_ASSIGN(auto p_writer, CreateWriter(p_path, "u"));
        ASSERT_OK_AND_ASSIGN(auto bad_part_batch,
                             MakeBatch(p_struct, R"([[10,1,"a"]])", {}, /*bucket=*/0));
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

    for (const auto& [tbl_name, pks, bucket_val, batch_bucket] :
         std::vector<std::tuple<std::string, std::vector<std::string>, std::string,
                                std::optional<int32_t>>>{
             {"fixed_pk_ignores_dynamic_opts", {"id"}, "2", 0},
             {"unaware_append_ignores_dynamic_opts", {}, "-1", std::nullopt}}) {
        const std::string other_path = CreateTable(tbl_name, schema, {}, pks,
                                                   {{Options::BUCKET, bucket_val},
                                                    {Options::FILE_FORMAT, "parquet"},
                                                    {Options::DYNAMIC_BUCKET_MAX_BUCKETS, "0"},
                                                    {Options::DYNAMIC_BUCKET_TARGET_ROW_NUM, "0"}});
        ASSERT_OK_AND_ASSIGN(auto other_writer, CreateWriter(other_path, "u"));
        ASSERT_OK_AND_ASSIGN(auto other_batch,
                             MakeBatch(struct_type, R"([[1,"first"]])", {}, batch_bucket));
        ASSERT_OK(other_writer->Write(std::move(other_batch)));
        ASSERT_OK_AND_ASSIGN(auto other_msgs, other_writer->PrepareCommit(true, 1));
        ASSERT_OK(other_writer->Close());
        ASSERT_OK_AND_ASSIGN(auto other_commit, CreateCommit(other_path, "u"));
        ASSERT_OK(other_commit->Commit(other_msgs));

        ASSERT_OK_AND_ASSIGN(auto other_rows, BatchReadAll(other_path, read_fields));
        ExpectRowsEqual(other_rows, read_fields, R"([[0,1,"first"]])");

        ASSERT_OK_AND_ASSIGN(
            std::set<std::string> listed_files,
            SnapshotFileScan::ListFiles(other_path, /*branch=*/"", /*snapshot_id=*/std::nullopt,
                                        /*scan_filter=*/nullptr, {{Options::FILE_SYSTEM, "local"}},
                                        /*file_system=*/nullptr, /*executor=*/nullptr,
                                        /*memory_pool=*/nullptr));
        EXPECT_FALSE(listed_files.empty());

        CleanContextBuilder clean_builder(other_path);
        clean_builder.AddOption(Options::FILE_SYSTEM, "local");
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<CleanContext> clean_ctx, clean_builder.Finish());
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<OrphanFilesCleaner> cleaner,
                             OrphanFilesCleaner::Create(std::move(clean_ctx)));
        ASSERT_TRUE(cleaner);
    }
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
        ASSERT_OK_AND_ASSIGN(auto assigner, CreateAssigner(table_path, "u"));
        ASSERT_OK_AND_ASSIGN(auto writer, CreateWriter(table_path, "u"));
        ASSERT_OK_AND_ASSIGN(auto commit, CreateCommit(table_path, "u"));

        ASSERT_OK(
            AssignAndWrite(assigner.get(), writer.get(), struct_type, R"([[1,"a"],[2,"b"]])"));
        ASSERT_OK_AND_ASSIGN(auto m1, writer->PrepareCommit(true, 0));
        ASSERT_OK(commit->Commit(m1, 0));

        ASSERT_OK_AND_ASSIGN(auto stream_scan, CreateStreamingScan(table_path));
        ASSERT_OK_AND_ASSIGN(auto plan1, stream_scan->CreatePlan());
        ASSERT_EQ(plan1->SnapshotId(), 1);
        ASSERT_EQ(plan1->Splits().size(), 1u);

        ASSERT_OK(AssignAndWrite(assigner.get(), writer.get(), struct_type,
                                 R"([[3,"c"],[4,"d"],[5,"e"]])"));
        ASSERT_OK_AND_ASSIGN(auto m2, writer->PrepareCommit(true, 1));
        ASSERT_OK(commit->Commit(m2, 1));
        ASSERT_OK(writer->Close());

        ASSERT_OK_AND_ASSIGN(auto plan2, stream_scan->CreatePlan());
        ASSERT_EQ(plan2->SnapshotId(), 2);
        std::set<int32_t> discovered_buckets;
        ASSERT_OK_AND_ASSIGN(auto arr2,
                             ReadPlanSplits(table_path, plan2, read_fields, &discovered_buckets));
        EXPECT_EQ(discovered_buckets, (std::set<int32_t>{1, 2}));
        ExpectRowsEqual(arr2, read_fields, R"([[0,3,"c"],[0,4,"d"],[0,5,"e"]])");
    }

    {
        const std::string table_path = CreateTable("stream_lookup_dv", schema, {}, {"id"},
                                                   {{Options::DYNAMIC_BUCKET_TARGET_ROW_NUM, "2"},
                                                    {Options::DELETION_VECTORS_ENABLED, "true"},
                                                    {Options::CHANGELOG_PRODUCER, "lookup"},
                                                    {Options::COMMIT_FORCE_COMPACT, "true"}});
        ASSERT_OK_AND_ASSIGN(auto assigner, CreateAssigner(table_path, "u"));
        ASSERT_OK_AND_ASSIGN(auto writer, CreateWriter(table_path, "u"));
        ASSERT_OK_AND_ASSIGN(auto commit, CreateCommit(table_path, "u"));

        ASSERT_OK(
            AssignAndWrite(assigner.get(), writer.get(), struct_type, R"([[1,"a"],[2,"b"]])"));
        ASSERT_OK_AND_ASSIGN(auto m1, writer->PrepareCommit(true, 0));
        ASSERT_OK(commit->Commit(m1, 0));

        ASSERT_OK_AND_ASSIGN(auto stream_scan, CreateStreamingScan(table_path));
        ASSERT_OK_AND_ASSIGN(auto init_plan, stream_scan->CreatePlan());
        ASSERT_FALSE(init_plan->Splits().empty());

        ASSERT_OK(AssignAndWrite(assigner.get(), writer.get(), struct_type,
                                 R"([[1,"a2"],[3,"c"],[4,"d"]])", {},
                                 {RecordBatch::RowKind::UPDATE_AFTER, RecordBatch::RowKind::INSERT,
                                  RecordBatch::RowKind::INSERT}));
        ASSERT_OK_AND_ASSIGN(auto m2, writer->PrepareCommit(true, 1));
        ASSERT_OK(commit->Commit(m2, 1));
        ASSERT_OK(writer->Close());

        ASSERT_OK_AND_ASSIGN(auto followup_plan, stream_scan->CreatePlan());
        std::set<int32_t> discovered_buckets;
        ASSERT_OK_AND_ASSIGN(auto changes, ReadPlanSplits(table_path, followup_plan, read_fields,
                                                          &discovered_buckets));
        EXPECT_EQ(discovered_buckets, (std::set<int32_t>{0, 1}));
        ExpectRowsEqual(changes, read_fields, R"([[0,3,"c"],[0,4,"d"],[1,1,"a"],[2,1,"a2"]])");
    }

    {
        arrow::FieldVector part_fields = {arrow::field("pt", arrow::int32(), /*nullable=*/false),
                                          arrow::field("id", arrow::int32(), /*nullable=*/false),
                                          arrow::field("v", arrow::utf8())};
        auto part_struct = arrow::struct_(part_fields);
        auto part_read_fields = WithRowKind(part_fields);
        const std::string table_path =
            CreateTable("stream_partitioned_buckets", arrow::schema(part_fields),
                        /*partition_keys=*/{"pt"}, /*primary_keys=*/{"pt", "id"},
                        {{Options::DYNAMIC_BUCKET_TARGET_ROW_NUM, "2"}});
        ASSERT_OK_AND_ASSIGN(auto assigner, CreateAssigner(table_path, "u"));
        ASSERT_OK_AND_ASSIGN(auto writer, CreateWriter(table_path, "u"));
        ASSERT_OK_AND_ASSIGN(auto commit, CreateCommit(table_path, "u"));

        ASSERT_OK(AssignAndWrite(assigner.get(), writer.get(), part_struct,
                                 R"([[10,1,"a"],[10,2,"b"]])", {{"pt", "10"}}));
        ASSERT_OK_AND_ASSIGN(auto m1, writer->PrepareCommit(true, 0));
        ASSERT_OK(commit->Commit(m1, 0));

        ASSERT_OK_AND_ASSIGN(auto stream_scan, CreateStreamingScan(table_path));
        ASSERT_OK_AND_ASSIGN(auto plan1, stream_scan->CreatePlan());
        ASSERT_EQ(plan1->Splits().size(), 1u);

        ASSERT_OK(AssignAndWrite(assigner.get(), writer.get(), part_struct,
                                 R"([[10,3,"c"],[10,4,"d"]])", {{"pt", "10"}}));
        ASSERT_OK(AssignAndWrite(assigner.get(), writer.get(), part_struct,
                                 R"([[20,1,"x"],[20,2,"y"],[20,3,"z"]])", {{"pt", "20"}}));
        ASSERT_OK_AND_ASSIGN(auto m2, writer->PrepareCommit(true, 1));
        ASSERT_OK(commit->Commit(m2, 1));
        ASSERT_OK(writer->Close());

        ASSERT_OK_AND_ASSIGN(auto plan2, stream_scan->CreatePlan());
        std::set<int32_t> discovered_buckets;
        ASSERT_OK_AND_ASSIGN(
            auto arr2, ReadPlanSplits(table_path, plan2, part_read_fields, &discovered_buckets));
        EXPECT_EQ(discovered_buckets, (std::set<int32_t>{0, 1}));
        ExpectRowsEqual(arr2, part_read_fields,
                        R"([[0,10,3,"c"],[0,10,4,"d"],[0,20,1,"x"],[0,20,2,"y"],[0,20,3,"z"]])");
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

        std::map<std::string, std::string> write_opts;
        if (fixture_name == "pk_dynamic_bucket_dv") {
            write_opts[Options::COMMIT_FORCE_COMPACT] = "true";
        }
        ASSERT_OK_AND_ASSIGN(auto commit, CreateCommit(dst_path, "cpp-user"));
        ASSERT_OK(WriteAndCommit(commit.get(), dst_path, "cpp-user", struct_type,
                                 R"([[1,"cpp-updated-1"],[4,"updated-4"],[7,"g"],[8,"h"],[9,"i"]])",
                                 100, {},
                                 {RecordBatch::RowKind::UPDATE_AFTER, RecordBatch::RowKind::DELETE,
                                  RecordBatch::RowKind::INSERT, RecordBatch::RowKind::INSERT,
                                  RecordBatch::RowKind::INSERT},
                                 write_opts));

        std::set<int32_t> buckets;
        std::map<int32_t, std::shared_ptr<arrow::ChunkedArray>> per_bucket;
        ASSERT_OK_AND_ASSIGN(
            auto all_rows, BatchReadAll(dst_path, read_fields, {}, nullptr, &buckets, &per_bucket));
        EXPECT_EQ(buckets, (std::set<int32_t>{0, 1, 2}));
        ExpectRowsEqual(
            all_rows, read_fields,
            R"([[0,1,"cpp-updated-1"],[0,3,"c"],[0,6,"f"],[0,7,"g"],[0,8,"h"],[0,9,"i"]])");

        EXPECT_EQ(ExtractIntIds(per_bucket[0]), (std::set<int32_t>{1, 3}));
        EXPECT_EQ(ExtractIntIds(per_bucket[1]), (std::set<int32_t>{6}));
        EXPECT_EQ(ExtractIntIds(per_bucket[2]), (std::set<int32_t>{7, 8, 9}));
    }

    auto schema = arrow::schema(fields);
    auto verify_cpp_written_table = [&](const std::string& name,
                                        const std::map<std::string, std::string>& table_opts,
                                        const std::map<std::string, std::string>& commit1_opts,
                                        bool expect_dv_index) {
        SCOPED_TRACE(name);
        std::map<std::string, std::string> opts = {{Options::DYNAMIC_BUCKET_TARGET_ROW_NUM, "3"}};
        opts.insert(table_opts.begin(), table_opts.end());
        const std::string table_path = CreateTable(name, schema, {}, {"id"}, opts);
        ASSERT_OK_AND_ASSIGN(auto commit, CreateCommit(table_path, "cpp-compat-user"));
        ASSERT_OK(WriteAndCommit(commit.get(), table_path, "cpp-compat-user", struct_type,
                                 R"([[1,"a"],[2,"b"],[3,"c"],[4,"d"],[5,"e"]])", 1, {}, {},
                                 commit1_opts));
        ASSERT_OK(WriteAndCommit(commit.get(), table_path, "cpp-compat-user", struct_type,
                                 R"([[1,"a2"],[2,"b"],[6,"f"],[7,"g"]])", 2, {},
                                 {RecordBatch::RowKind::UPDATE_AFTER, RecordBatch::RowKind::DELETE,
                                  RecordBatch::RowKind::INSERT, RecordBatch::RowKind::INSERT}));

        SnapshotManager snapshot_manager(fs_, table_path);
        ASSERT_OK_AND_ASSIGN(std::optional<Snapshot> latest, snapshot_manager.LatestSnapshot());
        ASSERT_TRUE(latest.has_value());
        ASSERT_TRUE(latest->IndexManifest().has_value());

        ASSERT_OK_AND_ASSIGN(auto hash_index_by_bucket, ReadHashIndexByBucket(table_path, *latest));
        ASSERT_EQ(hash_index_by_bucket.size(), 3u);

        if (expect_dv_index) {
            ASSERT_OK_AND_ASSIGN(std::unique_ptr<IndexFileHandler> handler,
                                 CreateIndexFileHandler(table_path));
            ASSERT_OK_AND_ASSIGN(
                std::vector<IndexManifestEntry> dv_entries,
                handler->Scan(*latest, [](const IndexManifestEntry& entry) -> Result<bool> {
                    return entry.index_file->IndexType() ==
                           DeletionVectorsIndexFile::DELETION_VECTORS_INDEX;
                }));
            EXPECT_GE(dv_entries.size(), 1u);
        }

        auto key_struct_type = arrow::struct_({arrow::field("id", arrow::int32(),
                                                            /*nullable=*/false)});
        auto keys_arr = arrow::ipc::internal::json::ArrayFromJSON(
                            key_struct_type, R"([[1],[2],[3],[4],[5],[6],[7]])")
                            .ValueOrDie();
        ArrowArray c_keys;
        ArrowSchema c_key_schema;
        ASSERT_TRUE(arrow::ExportArray(*keys_arr, &c_keys).ok());
        ASSERT_TRUE(arrow::ExportType(*key_struct_type, &c_key_schema).ok());
        std::vector<int32_t> expected_hashes(7);
        ASSERT_OK(BucketAssigner::ComputeKeyHashes(&c_keys, &c_key_schema, pool_,
                                                   expected_hashes.data()));
        EXPECT_EQ(hash_index_by_bucket.at({BinaryRow::EmptyRow(), 0}),
                  (std::set<int32_t>{expected_hashes[0], expected_hashes[1], expected_hashes[2]}));
        EXPECT_EQ(hash_index_by_bucket.at({BinaryRow::EmptyRow(), 1}),
                  (std::set<int32_t>{expected_hashes[3], expected_hashes[4], expected_hashes[5]}));
        EXPECT_EQ(hash_index_by_bucket.at({BinaryRow::EmptyRow(), 2}),
                  (std::set<int32_t>{expected_hashes[6]}));

        std::set<int32_t> buckets;
        ASSERT_OK_AND_ASSIGN(auto rows,
                             BatchReadAll(table_path, read_fields, {}, nullptr, &buckets));
        EXPECT_EQ(buckets, (std::set<int32_t>{0, 1, 2}));
        ExpectRowsEqual(rows, read_fields,
                        R"([[0,1,"a2"],[0,3,"c"],[0,4,"d"],[0,5,"e"],[0,6,"f"],[0,7,"g"]])");
    };
    verify_cpp_written_table("cpp_written_mor_compat", {}, {}, /*expect_dv_index=*/false);
    verify_cpp_written_table("cpp_written_dv_compat", {{Options::DELETION_VECTORS_ENABLED, "true"}},
                             {{Options::COMMIT_FORCE_COMPACT, "true"}}, /*expect_dv_index=*/true);
}

TEST_F(DynamicBucketInteTest, DistributedMultiAssignerAndWriterPipeline) {
    arrow::FieldVector fields = {arrow::field("pt", arrow::int32(), /*nullable=*/false),
                                 arrow::field("id", arrow::int32(), /*nullable=*/false),
                                 arrow::field("v", arrow::utf8())};
    auto schema = arrow::schema(fields);
    auto struct_type = arrow::struct_(fields);
    auto part_type = arrow::struct_({arrow::field("pt", arrow::int32(), /*nullable=*/false)});
    auto key_type = arrow::struct_({arrow::field("id", arrow::int32(), /*nullable=*/false)});
    auto read_fields = WithRowKind(fields);

    const std::string table_path =
        CreateTable("distributed_pipeline", schema, /*partition_keys=*/{"pt"},
                    /*primary_keys=*/{"pt", "id"}, {{Options::DYNAMIC_BUCKET_TARGET_ROW_NUM, "2"}});
    ASSERT_OK_AND_ASSIGN(auto commit, CreateCommit(table_path, "u"));

    std::map<std::pair<int32_t, int32_t>, int32_t> expected_key_buckets;
    auto run_round = [&](const std::string& json, const std::vector<RecordBatch::RowKind>& kinds,
                         int64_t commit_id, int32_t num_channels, int32_t num_assigners) {
        std::vector<std::unique_ptr<BucketAssigner>> assigners;
        assigners.reserve(num_channels);
        for (int32_t ch = 0; ch < num_channels; ++ch) {
            ASSERT_OK_AND_ASSIGN(auto assigner,
                                 CreateAssigner(table_path, "u", true, false, {}, nullptr,
                                                num_channels, num_assigners, ch));
            assigners.push_back(std::move(assigner));
        }
        ASSERT_OK_AND_ASSIGN(auto writer0, CreateWriter(table_path, "u"));
        ASSERT_OK_AND_ASSIGN(auto writer1, CreateWriter(table_path, "u"));

        auto full_arr = checked_pointer_cast<arrow::StructArray>(
            arrow::ipc::internal::json::ArrayFromJSON(struct_type, json).ValueOrDie());
        auto pt_arr = checked_pointer_cast<arrow::Int32Array>(full_arr->GetFieldByName("pt"));
        auto id_arr = checked_pointer_cast<arrow::Int32Array>(full_arr->GetFieldByName("id"));

        auto part_struct = arrow::StructArray::Make({pt_arr}, part_type->fields()).ValueOrDie();
        auto key_struct = arrow::StructArray::Make({id_arr}, key_type->fields()).ValueOrDie();
        ::ArrowArray c_part_arr;
        ::ArrowSchema c_part_schema;
        ::ArrowArray c_key_arr;
        ::ArrowSchema c_key_schema;
        ASSERT_TRUE(arrow::ExportArray(*part_struct, &c_part_arr, &c_part_schema).ok());
        ASSERT_TRUE(arrow::ExportArray(*key_struct, &c_key_arr, &c_key_schema).ok());
        std::vector<int32_t> part_hashes(static_cast<size_t>(full_arr->length()), 0);
        std::vector<int32_t> key_hashes(static_cast<size_t>(full_arr->length()), 0);
        ASSERT_OK(BucketAssigner::ComputeKeyHashes(&c_part_arr, &c_part_schema, pool_,
                                                   part_hashes.data()));
        ASSERT_OK(
            BucketAssigner::ComputeKeyHashes(&c_key_arr, &c_key_schema, pool_, key_hashes.data()));

        std::map<std::pair<int32_t, int32_t>, std::vector<int32_t>> grouped_rows;
        for (int32_t i = 0; i < static_cast<int32_t>(full_arr->length()); ++i) {
            int32_t channel = BucketAssigner::ComputeAssigner(part_hashes[i], key_hashes[i],
                                                              num_channels, num_assigners);
            ASSERT_OK_AND_ASSIGN(int32_t bucket,
                                 assigners[channel]->Assign(
                                     {{"pt", std::to_string(pt_arr->Value(i))}}, key_hashes[i]));
            const std::pair<int32_t, int32_t> key_pair{pt_arr->Value(i), id_arr->Value(i)};
            auto existing = expected_key_buckets.find(key_pair);
            if (existing != expected_key_buckets.end()) {
                EXPECT_EQ(bucket, existing->second);
            } else {
                ASSERT_TRUE(BucketAssigner::IsMyBucket(bucket, num_assigners, channel));
                expected_key_buckets.emplace(key_pair, bucket);
            }
            grouped_rows[{pt_arr->Value(i), bucket}].push_back(i);
        }

        for (const auto& [part_bucket, row_indices] : grouped_rows) {
            FileStoreWrite* target_writer =
                (part_bucket.second % 2 == 0) ? writer0.get() : writer1.get();
            ASSERT_OK(WriteSubBatch(target_writer, full_arr, row_indices,
                                    {{"pt", std::to_string(part_bucket.first)}}, part_bucket.second,
                                    kinds));
        }

        ASSERT_OK_AND_ASSIGN(auto msgs0, writer0->PrepareCommit(true, commit_id));
        ASSERT_OK_AND_ASSIGN(auto msgs1, writer1->PrepareCommit(true, commit_id));
        for (const auto& assigner : assigners) {
            ASSERT_OK(assigner->PrepareCommit(commit_id));
        }
        std::vector<std::shared_ptr<CommitMessage>> all_msgs = msgs0;
        all_msgs.insert(all_msgs.end(), msgs1.begin(), msgs1.end());
        ASSERT_OK(commit->Commit(all_msgs, commit_id));
        ASSERT_OK(writer0->Close());
        ASSERT_OK(writer1->Close());
    };

    run_round(
        R"([[10,1,"a"],[10,2,"b"],[10,3,"c"],[10,4,"d"],[10,5,"e"],[10,6,"f"],
            [20,1,"x"],[20,2,"y"],[20,3,"z"],[20,4,"w"]])",
        {}, /*commit_id=*/0, /*num_channels=*/2, /*num_assigners=*/2);
    run_round(R"([[10,1,"a2"],[10,6,"f"],[10,7,"g"],[20,2,"y2"],[20,4,"w"],[20,5,"q"]])",
              {RecordBatch::RowKind::UPDATE_AFTER, RecordBatch::RowKind::DELETE,
               RecordBatch::RowKind::INSERT, RecordBatch::RowKind::UPDATE_AFTER,
               RecordBatch::RowKind::DELETE, RecordBatch::RowKind::INSERT},
              /*commit_id=*/1, /*num_channels=*/2, /*num_assigners=*/2);
    run_round(R"([[10,1,"a3"],[10,8,"h"],[20,2,"y3"],[20,6,"r"]])",
              {RecordBatch::RowKind::UPDATE_AFTER, RecordBatch::RowKind::INSERT,
               RecordBatch::RowKind::UPDATE_AFTER, RecordBatch::RowKind::INSERT},
              /*commit_id=*/2, /*num_channels=*/4, /*num_assigners=*/2);
    run_round(R"([[10,2,"b2"],[10,9,"i"],[20,3,"z2"],[20,7,"s"]])",
              {RecordBatch::RowKind::UPDATE_AFTER, RecordBatch::RowKind::INSERT,
               RecordBatch::RowKind::UPDATE_AFTER, RecordBatch::RowKind::INSERT},
              /*commit_id=*/3, /*num_channels=*/5, /*num_assigners=*/3);

    std::set<int32_t> buckets;
    std::map<int32_t, std::shared_ptr<arrow::ChunkedArray>> per_bucket;
    ASSERT_OK_AND_ASSIGN(auto all_rows,
                         BatchReadAll(table_path, read_fields, {}, nullptr, &buckets, &per_bucket));
    EXPECT_GE(buckets.size(), 2u);
    ExpectRowsEqual(
        all_rows, read_fields,
        R"([[0,10,1,"a3"],[0,10,2,"b2"],[0,10,3,"c"],[0,10,4,"d"],[0,10,5,"e"],[0,10,7,"g"],
            [0,10,8,"h"],[0,10,9,"i"],[0,20,1,"x"],[0,20,2,"y3"],[0,20,3,"z2"],[0,20,5,"q"],
            [0,20,6,"r"],[0,20,7,"s"]])");

    ExpectNoDuplicatePartitionKeys(per_bucket, /*expected_count=*/14u);

    ASSERT_OK_AND_ASSIGN(auto multi_part_assigner, CreateAssigner(table_path, "u"));
    auto verify_arr =
        arrow::ipc::internal::json::ArrayFromJSON(struct_type, R"([[10,1,"a3"],[20,2,"y3"]])")
            .ValueOrDie();
    ::ArrowArray c_verify_arr;
    ::ArrowSchema c_verify_schema;
    ASSERT_TRUE(arrow::ExportArray(*verify_arr, &c_verify_arr, &c_verify_schema).ok());
    std::vector<int32_t> multi_part_buckets(2, -1);
    ASSERT_OK(
        multi_part_assigner->Assign(&c_verify_arr, &c_verify_schema, multi_part_buckets.data()));
    EXPECT_EQ(multi_part_buckets[0], expected_key_buckets.at({10, 1}));
    EXPECT_EQ(multi_part_buckets[1], expected_key_buckets.at({20, 2}));
}

TEST_F(DynamicBucketInteTest, HashIndexPrepareFailureRequiresRecreateAndReplay) {
    arrow::FieldVector fields = {arrow::field("id", arrow::int32(), /*nullable=*/false),
                                 arrow::field("v", arrow::utf8())};
    auto schema = arrow::schema(fields);
    auto struct_type = arrow::struct_(fields);
    auto read_fields = WithRowKind(fields);

    const std::string table_path = CreateTable("prepare_hash_fail", schema, {}, {"id"},
                                               {{Options::DYNAMIC_BUCKET_TARGET_ROW_NUM, "4"}});
    auto fault_fs = std::make_shared<FaultInjectingFileSystem>();
    ASSERT_OK_AND_ASSIGN(auto commit, CreateCommit(table_path, "u", {}, fault_fs));

    ASSERT_OK(WriteAndCommit(commit.get(), table_path, "u", struct_type, R"([[1,"a"]])", 0));

    ASSERT_OK_AND_ASSIGN(auto assigner, CreateAssigner(table_path, "u", /*streaming=*/true,
                                                       /*simple_assigner=*/false, {}, fault_fs));
    ASSERT_OK_AND_ASSIGN(auto writer, CreateWriter(table_path, "u", /*streaming=*/true,
                                                   /*ignore_previous_files=*/false, {}, fault_fs));
    ASSERT_OK(AssignAndWrite(assigner.get(), writer.get(), struct_type, R"([[2,"b"]])"));

    fault_fs->FailCreateContaining("/index/index-");
    auto prepare_res = writer->PrepareCommit(/*wait_compaction=*/true, /*commit_identifier=*/1);
    ASSERT_FALSE(prepare_res.ok());
    EXPECT_TRUE(prepare_res.status().IsIOError());
    const std::string err = prepare_res.status().ToString();
    EXPECT_NE(err.find("bucket 0"), std::string::npos);
    EXPECT_NE(err.find("commit_identifier 1"), std::string::npos);
    EXPECT_NE(err.find("close and recreate FileStoreWrite and BucketAssigner"), std::string::npos);
    EXPECT_NE(err.find("injected Create failure"), std::string::npos);
    fault_fs->ClearFaults();
    ASSERT_OK(writer->Close());

    ASSERT_OK_AND_ASSIGN(auto fresh_assigner, CreateAssigner(table_path, "u", /*streaming=*/true,
                                                             /*simple_assigner=*/false));
    ASSERT_OK_AND_ASSIGN(auto fresh_writer, CreateWriter(table_path, "u", /*streaming=*/true,
                                                         /*ignore_previous_files=*/false));
    ASSERT_OK(
        AssignAndWrite(fresh_assigner.get(), fresh_writer.get(), struct_type, R"([[2,"b"]])"));
    ASSERT_OK_AND_ASSIGN(auto replay_msgs, fresh_writer->PrepareCommit(true, 1));
    ASSERT_OK(fresh_assigner->PrepareCommit(1));
    ASSERT_OK(commit->Commit(replay_msgs, 1));
    ASSERT_OK(fresh_writer->Close());

    ASSERT_OK_AND_ASSIGN(auto rows, BatchReadAll(table_path, read_fields));
    ExpectRowsEqual(rows, read_fields, R"([[0,1,"a"],[0,2,"b"]])");
    ASSERT_OK_AND_ASSIGN(auto hash_map, ReadHashIndexByBucket(table_path, /*snapshot_id=*/2));
    ASSERT_EQ(hash_map.count({BinaryRow::EmptyRow(), 0}), 1u);
    EXPECT_EQ(hash_map.at({BinaryRow::EmptyRow(), 0}).size(), 2u);

    ASSERT_OK(WriteAndCommit(commit.get(), table_path, "u", struct_type, R"([[2,"b2"]])", 2, {},
                             {RecordBatch::RowKind::UPDATE_AFTER}));
    ASSERT_OK_AND_ASSIGN(auto updated_rows, BatchReadAll(table_path, read_fields));
    ExpectRowsEqual(updated_rows, read_fields, R"([[0,1,"a"],[0,2,"b2"]])");

    ASSERT_OK_AND_ASSIGN(std::set<std::string> committed_index_files, ListIndexFiles(table_path));
    ASSERT_FALSE(committed_index_files.empty());
    for (const std::string& file_name : committed_index_files) {
        ASSERT_OK(fs_->Delete(PathUtil::JoinPath(table_path, "index/" + file_name)));
    }
    ASSERT_OK_AND_ASSIGN(auto corrupt_restore_writer, CreateWriter(table_path, "u"));
    ASSERT_OK_AND_ASSIGN(auto restore_batch,
                         MakeBatch(struct_type, R"([[3,"c"]])", {}, /*bucket=*/0));
    Status restore_status = corrupt_restore_writer->Write(std::move(restore_batch));
    ASSERT_FALSE(restore_status.ok());
    const std::string restore_err = restore_status.ToString();
    EXPECT_NE(restore_err.find("Failed to restore dynamic-bucket HASH index"), std::string::npos);
    EXPECT_NE(restore_err.find("branch 'main'"), std::string::npos);
    EXPECT_NE(restore_err.find("bucket 0"), std::string::npos);
    EXPECT_NE(restore_err.find("prepare_hash_fail"), std::string::npos);
    ASSERT_OK(corrupt_restore_writer->Close());
}

}  // namespace paimon::test
