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

#include "paimon/core/operation/append_only_file_store_write.h"

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <map>
#include <memory>
#include <set>
#include <string>
#include <vector>

#include "arrow/array/array_base.h"
#include "arrow/array/builder_binary.h"
#include "arrow/array/concatenate.h"
#include "arrow/c/abi.h"
#include "arrow/c/bridge.h"
#include "arrow/c/helpers.h"
#include "arrow/ipc/json_simple.h"
#include "arrow/status.h"
#include "arrow/type.h"
#include "fmt/format.h"
#include "gtest/gtest.h"
#include "paimon/append/append_file_compaction.h"
#include "paimon/catalog/catalog.h"
#include "paimon/catalog/identifier.h"
#include "paimon/commit_context.h"
#include "paimon/common/data/binary_row.h"
#include "paimon/common/data/binary_row_writer.h"
#include "paimon/common/data/blob_utils.h"
#include "paimon/common/data/blob_view_struct.h"
#include "paimon/common/data/shredding/map_shared_shredding_utils.h"
#include "paimon/common/data/shredding/map_shredding_defs.h"
#include "paimon/common/factories/io_hook.h"
#include "paimon/common/utils/checked_cast.h"
#include "paimon/common/utils/path_util.h"
#include "paimon/common/utils/string_utils.h"
#include "paimon/core/append/append_only_writer.h"
#include "paimon/core/append/append_write_buffer.h"
#include "paimon/core/disk/io_manager.h"
#include "paimon/core/io/data_file_meta.h"
#include "paimon/core/operation/restore_files.h"
#include "paimon/core/realtime/realtime_schema_layout.h"
#include "paimon/core/snapshot.h"
#include "paimon/core/table/sink/commit_message_impl.h"
#include "paimon/core/table/source/data_split_impl.h"
#include "paimon/core/utils/snapshot_manager.h"
#include "paimon/file_store_commit.h"
#include "paimon/file_store_write.h"
#include "paimon/format/file_format.h"
#include "paimon/format/file_format_factory.h"
#include "paimon/format/reader_builder.h"
#include "paimon/fs/local/local_file_system.h"
#include "paimon/memory/memory_pool.h"
#include "paimon/reader/file_batch_reader.h"
#include "paimon/realtime/realtime_context.h"
#include "paimon/record_batch.h"
#include "paimon/status.h"
#include "paimon/table/source/startup_mode.h"
#include "paimon/testing/utils/read_result_collector.h"
#include "paimon/testing/utils/test_helper.h"
#include "paimon/testing/utils/testharness.h"
#include "paimon/write_context.h"

namespace paimon::test {

class AppendOnlyFileStoreWriteTest : public testing::Test {
 public:
    void SetUp() override {
        fields_ = {arrow::field("f0", arrow::boolean()),
                   arrow::field("f1", arrow::int8()),
                   arrow::field("f2", arrow::int8()),
                   arrow::field("f3", arrow::int16()),
                   arrow::field("f4", arrow::int16()),
                   arrow::field("f5", arrow::int32()),
                   arrow::field("f6", arrow::int32()),
                   arrow::field("f7", arrow::int64()),
                   arrow::field("f8", arrow::int64()),
                   arrow::field("f9", arrow::float32()),
                   arrow::field("f10", arrow::float64()),
                   arrow::field("f11", arrow::utf8()),
                   arrow::field("f12", arrow::binary()),
                   arrow::field("non-partition-field", arrow::int32())};
        commit_user_ = "test_commit_user";
    }

    void CreateTable(const std::string& warehouse, const std::shared_ptr<arrow::Schema>& schema,
                     const std::map<std::string, std::string>& options,
                     const std::vector<std::string>& partition_keys = {}) const {
        ::ArrowSchema c_schema;
        ASSERT_TRUE(arrow::ExportSchema(*schema, &c_schema).ok());
        ASSERT_OK_AND_ASSIGN(auto catalog, Catalog::Create(warehouse, options));
        ASSERT_OK(catalog->CreateDatabase("foo", {}, /*ignore_if_exists=*/false));
        ASSERT_OK(catalog->CreateTable(Identifier("foo", "bar"), &c_schema, partition_keys,
                                       /*primary_keys=*/{}, options,
                                       /*ignore_if_exists=*/false));
    }

    std::unique_ptr<RecordBatch> MakeBatch(const std::shared_ptr<arrow::Schema>& schema,
                                           const std::string& json) const {
        auto struct_type = arrow::struct_(schema->fields());
        auto array = arrow::ipc::internal::json::ArrayFromJSON(struct_type, json).ValueOrDie();
        ::ArrowArray arrow_array;
        EXPECT_TRUE(arrow::ExportArray(*array, &arrow_array).ok());
        RecordBatchBuilder batch_builder(&arrow_array);
        return batch_builder.SetBucket(0).Finish().value();
    }

    std::vector<std::shared_ptr<CommitMessage>> WriteAndPrepare(
        const std::string& table_path, const std::shared_ptr<arrow::Schema>& schema,
        const std::map<std::string, std::string>& options, const std::string& json,
        int64_t commit_identifier, int32_t bucket = 0) const {
        WriteContextBuilder builder(table_path, commit_user_);
        builder.SetOptions(options);
        EXPECT_OK_AND_ASSIGN(std::unique_ptr<WriteContext> write_context, builder.Finish());
        EXPECT_OK_AND_ASSIGN(auto file_store_write,
                             FileStoreWrite::Create(std::move(write_context)));
        auto batch = MakeBatch(schema, json);
        batch->SetBucket(bucket);
        EXPECT_OK(file_store_write->Write(std::move(batch)));
        EXPECT_OK_AND_ASSIGN(auto commit_msgs, file_store_write->PrepareCommit(
                                                   /*wait_compaction=*/false, commit_identifier));
        EXPECT_OK(file_store_write->Close());
        return commit_msgs;
    }

    std::vector<std::shared_ptr<CommitMessage>> WriteAndPrepareWithWriteSchema(
        const std::string& table_path, const std::shared_ptr<arrow::Schema>& schema,
        const std::map<std::string, std::string>& options,
        const std::vector<std::string>& write_schema, const std::string& json,
        int64_t commit_identifier) const {
        WriteContextBuilder builder(table_path, commit_user_);
        builder.SetOptions(options).WithWriteSchema(write_schema);
        EXPECT_OK_AND_ASSIGN(std::unique_ptr<WriteContext> write_context, builder.Finish());
        EXPECT_OK_AND_ASSIGN(auto file_store_write,
                             FileStoreWrite::Create(std::move(write_context)));
        EXPECT_OK(file_store_write->Write(MakeBatch(schema, json)));
        EXPECT_OK_AND_ASSIGN(auto commit_msgs, file_store_write->PrepareCommit(
                                                   /*wait_compaction=*/false, commit_identifier));
        EXPECT_OK(file_store_write->Close());
        return commit_msgs;
    }

    void Commit(const std::string& table_path, const std::map<std::string, std::string>& options,
                const std::vector<std::shared_ptr<CommitMessage>>& commit_msgs) const {
        CommitContextBuilder builder(table_path, commit_user_);
        builder.SetOptions(options);
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> commit_context, builder.Finish());
        ASSERT_OK_AND_ASSIGN(auto file_store_commit,
                             FileStoreCommit::Create(std::move(commit_context)));
        ASSERT_OK(file_store_commit->Commit(commit_msgs));
    }

    std::shared_ptr<DataFileMeta> OnlyNewFile(
        const std::vector<std::shared_ptr<CommitMessage>>& commit_msgs) const {
        EXPECT_EQ(1, commit_msgs.size());
        auto msg = std::dynamic_pointer_cast<CommitMessageImpl>(commit_msgs[0]);
        EXPECT_NE(nullptr, msg);
        EXPECT_EQ(1, msg->GetNewFilesIncrement().NewFiles().size());
        return msg->GetNewFilesIncrement().NewFiles()[0];
    }

    std::shared_ptr<arrow::Schema> ReadDataFileSchema(
        const std::string& table_path, const std::shared_ptr<DataFileMeta>& file,
        const std::map<std::string, std::string>& options) const {
        std::string file_path =
            PathUtil::JoinPath(PathUtil::JoinPath(table_path, "bucket-0"), file->file_name);
        auto fs = std::make_shared<LocalFileSystem>();
        EXPECT_OK_AND_ASSIGN(std::shared_ptr<InputStream> input_stream, fs->Open(file_path));
        EXPECT_OK_AND_ASSIGN(auto format_str, file->FileFormat());
        EXPECT_OK_AND_ASSIGN(auto file_format, FileFormatFactory::Get(format_str, options));
        EXPECT_OK_AND_ASSIGN(auto reader_builder, file_format->CreateReaderBuilder(10));
        EXPECT_OK_AND_ASSIGN(auto reader, reader_builder->Build(input_stream));
        EXPECT_OK_AND_ASSIGN(auto c_file_schema, reader->GetFileSchema());
        return arrow::ImportSchema(c_file_schema.get()).ValueOrDie();
    }

    std::shared_ptr<arrow::StructArray> ReadDataFileArray(
        const std::string& table_path, const std::shared_ptr<DataFileMeta>& file,
        const std::map<std::string, std::string>& options) const {
        std::string file_path =
            PathUtil::JoinPath(PathUtil::JoinPath(table_path, "bucket-0"), file->file_name);
        auto fs = std::make_shared<LocalFileSystem>();
        EXPECT_OK_AND_ASSIGN(std::shared_ptr<InputStream> input_stream, fs->Open(file_path));
        EXPECT_OK_AND_ASSIGN(auto format_str, file->FileFormat());
        EXPECT_OK_AND_ASSIGN(auto file_format, FileFormatFactory::Get(format_str, options));
        EXPECT_OK_AND_ASSIGN(auto reader_builder, file_format->CreateReaderBuilder(10));
        EXPECT_OK_AND_ASSIGN(auto reader, reader_builder->Build(input_stream));
        EXPECT_OK_AND_ASSIGN(auto c_file_schema, reader->GetFileSchema());
        EXPECT_OK(reader->SetReadSchema(c_file_schema.get(), /*predicate=*/nullptr,
                                        /*selection_bitmap=*/std::nullopt));
        EXPECT_OK_AND_ASSIGN(std::shared_ptr<arrow::ChunkedArray> result,
                             ReadResultCollector::CollectResult(std::move(reader)));
        EXPECT_NE(nullptr, result);
        if (!result) {
            return nullptr;
        }
        std::shared_ptr<arrow::Array> array =
            arrow::Concatenate(result->chunks(), arrow::default_memory_pool()).ValueOrDie();
        return checked_pointer_cast<arrow::StructArray>(array);
    }

    MapSharedShreddingFieldMeta ShreddingMeta(const std::shared_ptr<arrow::Schema>& file_schema,
                                              int32_t field_index) const {
        auto metadata = file_schema->field(field_index)->metadata();
        EXPECT_NE(nullptr, metadata);
        return MapSharedShreddingUtils::DeserializeMetadata(metadata->Copy()).value();
    }

 private:
    arrow::FieldVector fields_;
    std::string commit_user_;
};

TEST_F(AppendOnlyFileStoreWriteTest, TestWriteWithInvalidBatch) {
    {
        arrow::Schema typed_schema(fields_);
        ::ArrowSchema schema;
        ASSERT_TRUE(arrow::ExportSchema(typed_schema, &schema).ok());
        auto dir = UniqueTestDirectory::Create();
        ASSERT_TRUE(dir);

        ASSERT_OK_AND_ASSIGN(auto catalog, Catalog::Create(dir->Str(), {}));
        ASSERT_OK(catalog->CreateDatabase("foo", {}, /*ignore_if_exists=*/false));
        ASSERT_OK(catalog->CreateTable(Identifier("foo", "bar"), &schema, /*partition_keys=*/{},
                                       /*primary_keys=*/{}, /*options=*/{},
                                       /*ignore_if_exists=*/false));

        WriteContextBuilder builder(PathUtil::JoinPath(dir->Str(), "foo.db/bar"), commit_user_);
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<WriteContext> write_context, builder.Finish());
        ASSERT_OK_AND_ASSIGN(auto file_store_write,
                             FileStoreWrite::Create(std::move(write_context)));
        ASSERT_NOK_WITH_MSG(file_store_write->PrepareCommitWithProgress(/*commit_identifier=*/0),
                            "PrepareCommitWithProgress is only supported by a real-time writer");
        ASSERT_NOK_WITH_MSG(file_store_write->Write(nullptr), "batch is null pointer");
    }
    {
        arrow::Schema typed_schema(fields_);
        ::ArrowSchema schema;
        ASSERT_TRUE(arrow::ExportSchema(typed_schema, &schema).ok());
        auto dir = UniqueTestDirectory::Create();
        ASSERT_TRUE(dir);
        ASSERT_OK_AND_ASSIGN(auto catalog, Catalog::Create(dir->Str(), {}));
        ASSERT_OK(catalog->CreateDatabase("foo", {}, /*ignore_if_exists=*/false));
        ASSERT_OK(catalog->CreateTable(Identifier("foo", "bar"), &schema, /*partition_keys=*/{},
                                       /*primary_keys=*/{}, /*options=*/{},
                                       /*ignore_if_exists=*/false));

        WriteContextBuilder context_builder(PathUtil::JoinPath(dir->Str(), "foo.db/bar"),
                                            commit_user_);
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<WriteContext> write_context, context_builder.Finish());
        ASSERT_OK_AND_ASSIGN(auto file_store_write,
                             FileStoreWrite::Create(std::move(write_context)));
        auto array = std::make_shared<arrow::Array>();
        arrow::StringBuilder builder;
        for (size_t j = 0; j < 100; j++) {
            ASSERT_TRUE(builder.Append(std::to_string(j)).ok());
        }
        ASSERT_TRUE(builder.Finish(&array).ok());
        ::ArrowArray arrow_array;
        ASSERT_TRUE(arrow::ExportArray(*array, &arrow_array).ok());
        RecordBatchBuilder batch_builder(&arrow_array);
        ASSERT_OK_AND_ASSIGN(
            std::unique_ptr<RecordBatch> batch,
            batch_builder.SetBucket(1).SetPartition({{"f0", "true"}, {"f3", "1"}}).Finish());
        ASSERT_NOK_WITH_MSG(file_store_write->Write(std::move(batch)),
                            "batch bucket is 1 while options bucket is -1");
        ArrowArrayRelease(&arrow_array);
    }
}

TEST_F(AppendOnlyFileStoreWriteTest, TestAppendFileCompactionValidationAndLatestSnapshot) {
    auto dir = UniqueTestDirectory::Create();
    ASSERT_TRUE(dir);
    auto schema =
        arrow::schema({arrow::field("id", arrow::int32()), arrow::field("name", arrow::utf8())});
    std::map<std::string, std::string> options = {{Options::BUCKET, "2"},
                                                  {Options::BUCKET_KEY, "id"},
                                                  {Options::FILE_FORMAT, "parquet"},
                                                  {Options::COMPACTION_MIN_FILE_NUM, "100"}};
    CreateTable(dir->Str(), schema, options);
    const std::string path = PathUtil::JoinPath(dir->Str(), "foo.db/bar");
    auto first = WriteAndPrepare(path, schema, options, R"([[1, "a"], [2, "b"]])", 0);
    Commit(path, options, first);
    auto second = WriteAndPrepare(path, schema, options, R"([[3, "c"]])", 1, /*bucket=*/1);
    Commit(path, options, second);
    const std::string first_name = OnlyNewFile(first)->file_name;
    const std::string second_name = OnlyNewFile(second)->file_name;
    auto compact = [&](const std::map<std::string, std::string>& partition, int32_t bucket,
                       const std::set<std::string>& file_names,
                       const std::map<std::string, std::string>& opts) {
        return AppendFileCompaction::Execute(path, "", partition, bucket, file_names, opts, nullptr,
                                             nullptr, nullptr);
    };
    ASSERT_NOK_WITH_MSG(compact({}, 0, {first_name}, options), "bucket-append-ordered=false");
    options[Options::BUCKET_APPEND_ORDERED] = "false";
    auto write_only_options = options;
    write_only_options[Options::WRITE_ONLY] = "true";
    ASSERT_NOK_WITH_MSG(compact({}, 0, {first_name}, write_only_options), "write-only=false");
    auto realtime_options = options;
    realtime_options[Options::REALTIME_ENABLED] = "true";
    ASSERT_NOK_WITH_MSG(compact({}, 0, {first_name}, realtime_options), "real-time mode");
    auto unaware_options = options;
    unaware_options[Options::BUCKET] = "-1";
    ASSERT_NOK_WITH_MSG(compact({}, 0, {first_name}, unaware_options), "fixed-bucket append");
    for (int32_t invalid_bucket : {-1, 2}) {
        ASSERT_NOK_WITH_MSG(compact({}, invalid_bucket, {first_name}, options), "out of range");
    }
    ASSERT_NOK_WITH_MSG(compact({{"unknown", "value"}}, 0, {first_name}, options),
                        "partition keys");
    ASSERT_NOK_WITH_MSG(compact({}, 0, {}, options), "at least one");
    ASSERT_NOK(compact({}, 0, {"../" + first_name}, options));
    ASSERT_NOK_WITH_MSG(compact({}, 0, {"missing.parquet"}, options), "not active");
    ASSERT_NOK_WITH_MSG(compact({}, 1, {first_name}, options), "not active");
    ASSERT_NOK_WITH_MSG(compact({}, 0, {second_name}, options), "not active");

    ASSERT_OK_AND_ASSIGN(auto messages, compact({}, 0, {first_name}, options));
    ASSERT_EQ(1, messages.size());
    auto impl = std::dynamic_pointer_cast<CommitMessageImpl>(messages[0]);
    ASSERT_TRUE(impl);
    ASSERT_TRUE(impl->GetNewFilesIncrement().IsEmpty());
    ASSERT_EQ(1, impl->GetCompactIncrement().CompactBefore().size());
    ASSERT_EQ(first_name, impl->GetCompactIncrement().CompactBefore()[0]->file_name);
    ASSERT_EQ(1, impl->GetCompactIncrement().CompactAfter().size());
    ASSERT_EQ(2, impl->GetCompactIncrement().CompactAfter()[0]->row_count);
    // The internal writer has closed, but the returned files must remain readable.
    ASSERT_EQ(
        2,
        ReadDataFileArray(path, impl->GetCompactIncrement().CompactAfter()[0], options)->length());
    CommitContextBuilder commit_builder(path, "compactor");
    ASSERT_OK_AND_ASSIGN(auto commit_context, commit_builder.SetOptions(options).Finish());
    ASSERT_OK_AND_ASSIGN(auto commit, FileStoreCommit::Create(std::move(commit_context)));
    ASSERT_OK(commit->Abort(messages));
    auto fs = std::make_shared<LocalFileSystem>();
    ASSERT_OK_AND_ASSIGN(
        bool exists,
        fs->Exists(PathUtil::JoinPath(
            path, "bucket-0/" + impl->GetCompactIncrement().CompactAfter()[0]->file_name)));
    ASSERT_FALSE(exists);

    // Each call restores the latest snapshot instead of retaining the previous writer's state.
    auto third = WriteAndPrepare(path, schema, options, R"([[4, "d"]])", 2);
    Commit(path, options, third);
    const std::string third_name = OnlyNewFile(third)->file_name;
    ASSERT_OK_AND_ASSIGN(auto latest_messages, compact({}, 0, {first_name, third_name}, options));
    ASSERT_EQ(1, latest_messages.size());
    auto latest_impl = std::dynamic_pointer_cast<CommitMessageImpl>(latest_messages[0]);
    ASSERT_TRUE(latest_impl);
    const auto& compact_increment = latest_impl->GetCompactIncrement();
    ASSERT_EQ(2, compact_increment.CompactBefore().size());
    ASSERT_EQ(std::min(first_name, third_name), compact_increment.CompactBefore()[0]->file_name);
    ASSERT_EQ(std::max(first_name, third_name), compact_increment.CompactBefore()[1]->file_name);
    ASSERT_EQ(1, compact_increment.CompactAfter().size());
    ASSERT_EQ(3, compact_increment.CompactAfter()[0]->row_count);
    ASSERT_OK(commit->Commit(latest_messages));
}

TEST_F(AppendOnlyFileStoreWriteTest, TestUnorderedWriterRestore) {
    struct TestCase {
        bool ordered;
        bool write_only;
        bool ignore_previous;
        int64_t expected_seq;
    };
    const std::vector<TestCase> test_cases = {
        {/*ordered=*/false, /*write_only=*/false, /*ignore_previous=*/false, /*expected_seq=*/2},
        {/*ordered=*/false, /*write_only=*/false, /*ignore_previous=*/true, /*expected_seq=*/2},
        {/*ordered=*/false, /*write_only=*/true, /*ignore_previous=*/false, /*expected_seq=*/0},
        {/*ordered=*/false, /*write_only=*/true, /*ignore_previous=*/true, /*expected_seq=*/0},
        {/*ordered=*/true, /*write_only=*/false, /*ignore_previous=*/false, /*expected_seq=*/2},
        {/*ordered=*/true, /*write_only=*/false, /*ignore_previous=*/true, /*expected_seq=*/0},
        {/*ordered=*/true, /*write_only=*/true, /*ignore_previous=*/false, /*expected_seq=*/2},
        {/*ordered=*/true, /*write_only=*/true, /*ignore_previous=*/true, /*expected_seq=*/0},
    };
    auto schema = arrow::schema({arrow::field("id", arrow::int32())});
    for (const auto& test_case : test_cases) {
        SCOPED_TRACE(::testing::Message()
                     << "ordered=" << test_case.ordered << ", write_only=" << test_case.write_only
                     << ", ignore_previous=" << test_case.ignore_previous
                     << ", expected_seq=" << test_case.expected_seq);
        auto dir = UniqueTestDirectory::Create();
        ASSERT_TRUE(dir);
        std::map<std::string, std::string> options = {
            {Options::BUCKET, "1"},
            {Options::BUCKET_KEY, "id"},
            {Options::FILE_FORMAT, "parquet"},
            {Options::BUCKET_APPEND_ORDERED, test_case.ordered ? "true" : "false"},
            {Options::WRITE_ONLY, test_case.write_only ? "true" : "false"}};
        CreateTable(dir->Str(), schema, options);
        const std::string path = PathUtil::JoinPath(dir->Str(), "foo.db/bar");
        Commit(path, options, WriteAndPrepare(path, schema, options, "[[1], [2]]", 0));
        WriteContextBuilder builder(path, commit_user_);
        ASSERT_OK_AND_ASSIGN(auto context, builder.SetOptions(options)
                                               .WithIgnorePreviousFiles(test_case.ignore_previous)
                                               .Finish());
        ASSERT_OK_AND_ASSIGN(auto writer, FileStoreWrite::Create(std::move(context)));
        ASSERT_OK(writer->Write(MakeBatch(schema, "[[3]]")));
        ASSERT_OK_AND_ASSIGN(auto messages, writer->PrepareCommit());
        ASSERT_EQ(test_case.expected_seq, OnlyNewFile(messages)->min_sequence_number);
        ASSERT_OK(writer->Close());
    }
}

TEST_F(AppendOnlyFileStoreWriteTest, TestRealtimeWriteTracksExternalOffsetRange) {
    std::map<std::string, std::string> options = {
        {"file.format", "parquet"},
        {"write-only", "true"},
        {"bucket", "1"},
        {"bucket-key", "id"},
        {Options::REALTIME_ENABLED, "true"},
    };
    auto logical_schema =
        arrow::schema({arrow::field("id", arrow::int32()), arrow::field("name", arrow::utf8())});
    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<RealtimeSchemaLayout> schema_layout,
        RealtimeSchemaLayout::Create(RealtimeStoreMode::APPEND_ONLY, logical_schema));
    const std::shared_ptr<arrow::Schema>& realtime_schema = schema_layout->InputSchema();
    auto dir = UniqueTestDirectory::Create();
    ASSERT_TRUE(dir);
    CreateTable(dir->Str(), logical_schema, options);
    std::string table_path = PathUtil::JoinPath(dir->Str(), "foo.db/bar");

    {
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<RealtimeContext> batch_realtime_context,
                             RealtimeContext::Create());
        WriteContextBuilder batch_builder(table_path, commit_user_);
        batch_builder.SetOptions(options).WithRealtimeContext(batch_realtime_context);
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<WriteContext> batch_context, batch_builder.Finish());
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreWrite> batch_writer,
                             FileStoreWrite::Create(std::move(batch_context)));
        ASSERT_NOK_WITH_MSG(batch_writer->PrepareCommitWithProgress(/*commit_identifier=*/0),
                            "PrepareCommitWithProgress requires streaming mode");
        ASSERT_OK(batch_writer->Close());
    }

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<RealtimeContext> realtime_context,
                         RealtimeContext::Create());
    WriteContextBuilder builder(table_path, commit_user_);
    builder.SetOptions(options).WithStreamingMode(true).WithRealtimeContext(realtime_context);
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<WriteContext> write_context, builder.Finish());
    ASSERT_OK_AND_ASSIGN(auto file_store_write, FileStoreWrite::Create(std::move(write_context)));

    ASSERT_OK(file_store_write->Write(MakeBatch(realtime_schema, R"([
        [10, 1, "a"],
        [20, 2, "b"]
    ])")));
    std::shared_ptr<Metrics> building_metrics = file_store_write->GetMetrics();
    ASSERT_OK_AND_ASSIGN(double building_rows,
                         building_metrics->GetGauge(RealtimeMetrics::kBuildingRowCount));
    ASSERT_OK_AND_ASSIGN(double sealed_rows,
                         building_metrics->GetGauge(RealtimeMetrics::kSealedRowCount));
    ASSERT_OK_AND_ASSIGN(double total_rows,
                         building_metrics->GetGauge(RealtimeMetrics::kTotalRowCount));
    ASSERT_EQ(2, building_rows);
    ASSERT_EQ(0, sealed_rows);
    ASSERT_EQ(2, total_rows);
    ASSERT_NOK_WITH_MSG(
        file_store_write->PrepareCommit(/*wait_compaction=*/false, /*commit_identifier=*/0),
        "real-time writer must use PrepareCommitWithProgress");
    ASSERT_OK_AND_ASSIGN(auto first_prepared,
                         file_store_write->PrepareCommitWithProgress(/*commit_identifier=*/0));
    std::shared_ptr<Metrics> sealed_metrics = file_store_write->GetMetrics();
    ASSERT_OK_AND_ASSIGN(building_rows,
                         sealed_metrics->GetGauge(RealtimeMetrics::kBuildingRowCount));
    ASSERT_OK_AND_ASSIGN(sealed_rows, sealed_metrics->GetGauge(RealtimeMetrics::kSealedRowCount));
    ASSERT_OK_AND_ASSIGN(total_rows, sealed_metrics->GetGauge(RealtimeMetrics::kTotalRowCount));
    ASSERT_EQ(0, building_rows);
    ASSERT_EQ(2, sealed_rows);
    ASSERT_EQ(2, total_rows);
    ASSERT_EQ(1, first_prepared.size());
    ASSERT_TRUE(first_prepared[0].partition_bucket.partition.empty());
    ASSERT_EQ(0, first_prepared[0].partition_bucket.bucket);
    ASSERT_EQ(OffsetRange(10, 21), first_prepared[0].offset_range);
    std::shared_ptr<DataFileMeta> first_file = OnlyNewFile({first_prepared[0].commit_message});
    ASSERT_FALSE(first_file->write_cols.has_value());
    std::shared_ptr<arrow::Schema> first_schema =
        ReadDataFileSchema(table_path, first_file, options);
    ASSERT_EQ(2, first_schema->num_fields());
    ASSERT_EQ("id", first_schema->field(0)->name());
    std::shared_ptr<arrow::StructArray> first_array =
        ReadDataFileArray(table_path, first_file, options);
    ASSERT_NE(nullptr, first_array);
    std::shared_ptr<arrow::Array> expected_first_array =
        arrow::ipc::internal::json::ArrayFromJSON(first_array->type(), R"([
            [1, "a"],
            [2, "b"]
        ])")
            .ValueOrDie();
    ASSERT_TRUE(first_array->Equals(*expected_first_array)) << first_array->ToString();

    ASSERT_OK(file_store_write->Write(MakeBatch(realtime_schema, R"([
        [30, 3, "c"]
    ])")));
    ASSERT_OK_AND_ASSIGN(auto second_prepared,
                         file_store_write->PrepareCommitWithProgress(/*commit_identifier=*/1));
    ASSERT_EQ(1, second_prepared.size());
    ASSERT_TRUE(second_prepared[0].partition_bucket.partition.empty());
    ASSERT_EQ(0, second_prepared[0].partition_bucket.bucket);
    ASSERT_EQ(OffsetRange(30, 31), second_prepared[0].offset_range);
    std::shared_ptr<DataFileMeta> second_file = OnlyNewFile({second_prepared[0].commit_message});
    std::shared_ptr<arrow::StructArray> second_array =
        ReadDataFileArray(table_path, second_file, options);
    ASSERT_NE(nullptr, second_array);
    std::shared_ptr<arrow::Array> expected_second_array =
        arrow::ipc::internal::json::ArrayFromJSON(second_array->type(), R"([
            [3, "c"]
        ])")
            .ValueOrDie();
    ASSERT_TRUE(second_array->Equals(*expected_second_array)) << second_array->ToString();
    ASSERT_OK(file_store_write->Close());
}

TEST_F(AppendOnlyFileStoreWriteTest, TestGetMaxSequenceNumberFromMultiPartition) {
    WriteContextBuilder builder(
        paimon::test::GetDataDir() +
            "/orc/multi_partition_append_table.db/multi_partition_append_table/",
        commit_user_);
    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<WriteContext> write_context,
        builder.AddOption("file.format", "orc").AddOption("manifest.format", "orc").Finish());
    ASSERT_OK_AND_ASSIGN(auto file_store_write, FileStoreWrite::Create(std::move(write_context)));
    auto write = dynamic_cast<AppendOnlyFileStoreWrite*>(file_store_write.get());
    auto pool = GetDefaultPool();
    {
        BinaryRow partition(2);
        BinaryRowWriter writer(&partition, 20, pool.get());
        writer.WriteInt(0, 20);
        writer.WriteInt(1, 1);
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<RestoreFiles> restore_files,
                             write->ScanExistingFileMetas(partition,
                                                          /*bucket=*/0));
        ASSERT_EQ(-1, restore_files->TotalBuckets().value());
        ASSERT_EQ(0, DataFileMeta::GetMaxSequenceNumber(restore_files->DataFiles()));
    }
    {
        BinaryRow partition(2);
        BinaryRowWriter writer(&partition, 20, pool.get());
        writer.WriteInt(0, 10);
        writer.WriteInt(1, 0);
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<RestoreFiles> restore_files,
                             write->ScanExistingFileMetas(partition,
                                                          /*bucket=*/0));
        ASSERT_EQ(-1, restore_files->TotalBuckets().value());
        ASSERT_EQ(2, DataFileMeta::GetMaxSequenceNumber(restore_files->DataFiles()));
    }
    {
        BinaryRow partition(2);
        BinaryRowWriter writer(&partition, 20, pool.get());
        writer.WriteInt(0, 10);
        writer.WriteInt(1, 0);
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<RestoreFiles> restore_files,
                             write->ScanExistingFileMetas(partition,
                                                          /*bucket=*/1));
        ASSERT_EQ(std::nullopt, restore_files->TotalBuckets());
        ASSERT_EQ(-1, DataFileMeta::GetMaxSequenceNumber(restore_files->DataFiles()));
    }
}

TEST_F(AppendOnlyFileStoreWriteTest, TestSharedShreddingMapAdaptsAcrossRollingFiles) {
    std::map<std::string, std::string> options = {
        {"file.format", "parquet"},
        {"target-file-row-num", "1"},
        {"fields.tags.map.storage-layout", "shared-shredding"},
        {"fields.tags.map.shared-shredding.max-columns", "10"},
        {"fields.tags.map.shared-shredding.column-placement-policy", "plain"},
        {"write-only", "true"},
        {"bucket", "1"},
        {"bucket-key", "id"},
    };
    auto logical_schema = arrow::schema({
        arrow::field("id", arrow::int32()),
        arrow::field("tags", arrow::map(arrow::utf8(), arrow::int64())),
    });

    auto dir = UniqueTestDirectory::Create();
    ASSERT_TRUE(dir);
    CreateTable(dir->Str(), logical_schema, options);

    std::string table_path = PathUtil::JoinPath(dir->Str(), "foo.db/bar");

    WriteContextBuilder builder(table_path, commit_user_);
    builder.SetOptions(options);
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<WriteContext> write_context, builder.Finish());
    ASSERT_OK_AND_ASSIGN(auto file_store_write, FileStoreWrite::Create(std::move(write_context)));
    ASSERT_OK(file_store_write->Write(MakeBatch(logical_schema, R"([
        [1, [["a", 1], ["b", 2]]]
    ])")));
    ASSERT_OK(file_store_write->Write(MakeBatch(logical_schema, R"([
        [2, [["c", 3], ["d", 4], ["e", 5]]]
    ])")));
    ASSERT_OK_AND_ASSIGN(auto commit_msgs, file_store_write->PrepareCommit(
                                               /*wait_compaction=*/false, /*commit_identifier=*/0));
    ASSERT_OK(file_store_write->Close());

    ASSERT_EQ(1, commit_msgs.size());
    auto commit_msg = std::dynamic_pointer_cast<CommitMessageImpl>(commit_msgs[0]);
    ASSERT_NE(nullptr, commit_msg);
    const auto& files = commit_msg->GetNewFilesIncrement().NewFiles();
    ASSERT_EQ(2, files.size());

    auto first_file_schema = ReadDataFileSchema(table_path, files[0], options);
    auto first_meta = ShreddingMeta(first_file_schema, /*field_index=*/1);
    ASSERT_OK_AND_ASSIGN(
        auto expected_first_schema,
        MapSharedShreddingUtils::LogicalToPhysicalSchema(logical_schema, {{"tags", 10}}));
    ASSERT_TRUE(first_file_schema->Equals(*expected_first_schema, /*check_metadata=*/false));
    ASSERT_EQ(10, first_meta.num_columns);
    ASSERT_EQ(2, first_meta.max_row_width);

    auto second_file_schema = ReadDataFileSchema(table_path, files[1], options);
    auto second_meta = ShreddingMeta(second_file_schema, /*field_index=*/1);
    ASSERT_OK_AND_ASSIGN(
        auto expected_second_schema,
        MapSharedShreddingUtils::LogicalToPhysicalSchema(logical_schema, {{"tags", 2}}));
    ASSERT_TRUE(second_file_schema->Equals(*expected_second_schema, /*check_metadata=*/false));
    ASSERT_EQ(2, second_meta.num_columns);
    ASSERT_EQ(3, second_meta.max_row_width);
}

TEST_F(AppendOnlyFileStoreWriteTest, TestSharedShreddingNewWriterIgnoresExistingAvroFile) {
    auto logical_schema = arrow::schema({
        arrow::field("id", arrow::int32()),
        arrow::field("tags", arrow::map(arrow::utf8(), arrow::int64())),
    });

    std::map<std::string, std::string> avro_options = {
        {"file.format", "avro"},
        {"write-only", "true"},
        {"bucket", "1"},
        {"bucket-key", "id"},
    };
    std::map<std::string, std::string> shredding_options = avro_options;
    shredding_options["file.format"] = "parquet";
    shredding_options["fields.tags.map.storage-layout"] = "shared-shredding";
    shredding_options["fields.tags.map.shared-shredding.max-columns"] = "10";
    shredding_options["fields.tags.map.shared-shredding.column-placement-policy"] = "plain";

    auto dir = UniqueTestDirectory::Create();
    ASSERT_TRUE(dir);
    CreateTable(dir->Str(), logical_schema, avro_options);
    std::string table_path = PathUtil::JoinPath(dir->Str(), "foo.db/bar");

    auto avro_commit_msgs = WriteAndPrepare(table_path, logical_schema, avro_options, R"([
        [1, [["a", 1], ["b", 2]]]
    ])",
                                            /*commit_identifier=*/0);
    Commit(table_path, avro_options, avro_commit_msgs);

    auto second_commit_msgs = WriteAndPrepare(table_path, logical_schema, shredding_options, R"([
        [2, [["c", 3], ["d", 4], ["e", 5]]]
    ])",
                                              /*commit_identifier=*/1);
    auto second_file_schema =
        ReadDataFileSchema(table_path, OnlyNewFile(second_commit_msgs), shredding_options);
    auto second_meta = ShreddingMeta(second_file_schema, /*field_index=*/1);

    ASSERT_OK_AND_ASSIGN(auto expected_schema, MapSharedShreddingUtils::LogicalToPhysicalSchema(
                                                   logical_schema, {{"tags", 10}}));
    ASSERT_TRUE(second_file_schema->Equals(*expected_schema, /*check_metadata=*/false));
    ASSERT_EQ(10, second_meta.num_columns);
    ASSERT_EQ(3, second_meta.max_row_width);
}

TEST_F(AppendOnlyFileStoreWriteTest, TestSharedShreddingMultipleMapColumnsAdaptAcrossRollingFiles) {
    std::map<std::string, std::string> options = {
        {"file.format", "parquet"},
        {"target-file-row-num", "1"},
        {"fields.tags.map.storage-layout", "shared-shredding"},
        {"fields.tags.map.shared-shredding.max-columns", "10"},
        {"fields.tags.map.shared-shredding.column-placement-policy", "plain"},
        {"fields.attrs.map.storage-layout", "shared-shredding"},
        {"fields.attrs.map.shared-shredding.max-columns", "10"},
        {"fields.attrs.map.shared-shredding.column-placement-policy", "plain"},
        {"write-only", "true"},
        {"bucket", "1"},
        {"bucket-key", "id"},
    };
    auto logical_schema = arrow::schema({
        arrow::field("id", arrow::int32()),
        arrow::field("tags", arrow::map(arrow::utf8(), arrow::int64())),
        arrow::field("attrs", arrow::map(arrow::utf8(), arrow::int64())),
    });

    auto dir = UniqueTestDirectory::Create();
    ASSERT_TRUE(dir);
    CreateTable(dir->Str(), logical_schema, options);
    std::string table_path = PathUtil::JoinPath(dir->Str(), "foo.db/bar");

    WriteContextBuilder builder(table_path, commit_user_);
    builder.SetOptions(options);
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<WriteContext> write_context, builder.Finish());
    ASSERT_OK_AND_ASSIGN(auto file_store_write, FileStoreWrite::Create(std::move(write_context)));
    ASSERT_OK(file_store_write->Write(MakeBatch(logical_schema, R"([
        [1, [["a", 1], ["b", 2]], [["c", 3], ["d", 4], ["e", 5], ["f", 6]]]
    ])")));
    ASSERT_OK(file_store_write->Write(MakeBatch(logical_schema, R"([
        [2, [["g", 7], ["h", 8], ["i", 9]], [["j", 10], ["k", 11], ["l", 12], ["m", 13], ["n", 14]]]
    ])")));
    ASSERT_OK_AND_ASSIGN(auto commit_msgs, file_store_write->PrepareCommit(
                                               /*wait_compaction=*/false, /*commit_identifier=*/0));
    ASSERT_OK(file_store_write->Close());

    ASSERT_EQ(1, commit_msgs.size());
    auto commit_msg = std::dynamic_pointer_cast<CommitMessageImpl>(commit_msgs[0]);
    ASSERT_NE(nullptr, commit_msg);
    const auto& files = commit_msg->GetNewFilesIncrement().NewFiles();
    ASSERT_EQ(2, files.size());

    auto first_file_schema = ReadDataFileSchema(table_path, files[0], options);
    auto first_tags_meta = ShreddingMeta(first_file_schema, /*field_index=*/1);
    auto first_attrs_meta = ShreddingMeta(first_file_schema, /*field_index=*/2);
    ASSERT_OK_AND_ASSIGN(auto expected_first_schema,
                         MapSharedShreddingUtils::LogicalToPhysicalSchema(
                             logical_schema, {{"tags", 10}, {"attrs", 10}}));
    ASSERT_TRUE(first_file_schema->Equals(*expected_first_schema, /*check_metadata=*/false));
    ASSERT_EQ(10, first_tags_meta.num_columns);
    ASSERT_EQ(2, first_tags_meta.max_row_width);
    ASSERT_EQ(10, first_attrs_meta.num_columns);
    ASSERT_EQ(4, first_attrs_meta.max_row_width);

    auto second_file_schema = ReadDataFileSchema(table_path, files[1], options);
    auto second_tags_meta = ShreddingMeta(second_file_schema, /*field_index=*/1);
    auto second_attrs_meta = ShreddingMeta(second_file_schema, /*field_index=*/2);
    ASSERT_OK_AND_ASSIGN(auto expected_second_schema,
                         MapSharedShreddingUtils::LogicalToPhysicalSchema(
                             logical_schema, {{"tags", 2}, {"attrs", 4}}));
    ASSERT_TRUE(second_file_schema->Equals(*expected_second_schema, /*check_metadata=*/false));
    ASSERT_EQ(2, second_tags_meta.num_columns);
    ASSERT_EQ(3, second_tags_meta.max_row_width);
    ASSERT_EQ(4, second_attrs_meta.num_columns);
    ASSERT_EQ(5, second_attrs_meta.max_row_width);
}

TEST_F(AppendOnlyFileStoreWriteTest, TestSharedShreddingNewWriterUsesMaxForEveryMap) {
    std::map<std::string, std::string> options = {
        {"file.format", "parquet"},
        {"fields.tags.map.storage-layout", "shared-shredding"},
        {"fields.tags.map.shared-shredding.max-columns", "10"},
        {"fields.tags.map.shared-shredding.column-placement-policy", "plain"},
        {"fields.attrs.map.storage-layout", "shared-shredding"},
        {"fields.attrs.map.shared-shredding.max-columns", "10"},
        {"fields.attrs.map.shared-shredding.column-placement-policy", "plain"},
        {"write-only", "true"},
        {"bucket", "1"},
        {"bucket-key", "id"},
    };
    auto logical_schema = arrow::schema({
        arrow::field("id", arrow::int32()),
        arrow::field("tags", arrow::map(arrow::utf8(), arrow::int64())),
        arrow::field("attrs", arrow::map(arrow::utf8(), arrow::int64())),
    });
    auto tags_schema = arrow::schema({
        logical_schema->field(0),
        logical_schema->field(1),
    });

    auto dir = UniqueTestDirectory::Create();
    ASSERT_TRUE(dir);
    CreateTable(dir->Str(), logical_schema, options);
    std::string table_path = PathUtil::JoinPath(dir->Str(), "foo.db/bar");

    auto tags_commit_msgs =
        WriteAndPrepareWithWriteSchema(table_path, tags_schema, options, {"id", "tags"}, R"([
            [1, [["a", 1], ["b", 2]]]
        ])",
                                       /*commit_identifier=*/0);
    Commit(table_path, options, tags_commit_msgs);

    auto full_commit_msgs = WriteAndPrepare(table_path, logical_schema, options, R"([
        [2, [["c", 3], ["d", 4], ["e", 5]], [["f", 6], ["g", 7], ["h", 8], ["i", 9]]]
    ])",
                                            /*commit_identifier=*/1);
    auto full_file_schema = ReadDataFileSchema(table_path, OnlyNewFile(full_commit_msgs), options);
    auto tags_meta = ShreddingMeta(full_file_schema, /*field_index=*/1);
    auto attrs_meta = ShreddingMeta(full_file_schema, /*field_index=*/2);

    ASSERT_OK_AND_ASSIGN(auto expected_schema, MapSharedShreddingUtils::LogicalToPhysicalSchema(
                                                   logical_schema, {{"tags", 10}, {"attrs", 10}}));
    ASSERT_TRUE(full_file_schema->Equals(*expected_schema, /*check_metadata=*/false));
    ASSERT_EQ(10, tags_meta.num_columns);
    ASSERT_EQ(3, tags_meta.max_row_width);
    ASSERT_EQ(10, attrs_meta.num_columns);
    ASSERT_EQ(4, attrs_meta.max_row_width);
}

TEST_F(AppendOnlyFileStoreWriteTest, TestSharedShreddingFieldDictCompressionFileRoundTrip) {
    std::vector<std::string> file_formats = {"parquet"};
#ifdef PAIMON_ENABLE_ORC
    file_formats.emplace_back("orc");
#endif
    for (const std::string& file_format : file_formats) {
        for (const std::string compression : {"none", "zstd"}) {
            SCOPED_TRACE("format=" + file_format + ", compression=" + compression);
            std::map<std::string, std::string> options = {
                {Options::FILE_FORMAT, file_format},
                {Options::FILE_COMPRESSION, compression},
                {"fields.tags.map.storage-layout", "shared-shredding"},
                {"fields.tags.map.shared-shredding.max-columns", "4"},
                {"write-only", "true"},
                {"bucket", "1"},
                {"bucket-key", "id"},
            };
            auto logical_schema = arrow::schema({
                arrow::field("id", arrow::int32()),
                arrow::field("tags", arrow::map(arrow::utf8(), arrow::int64())),
            });

            auto dir = UniqueTestDirectory::Create();
            ASSERT_TRUE(dir);
            CreateTable(dir->Str(), logical_schema, options);
            std::string table_path = PathUtil::JoinPath(dir->Str(), "foo.db/bar");
            auto commit_msgs = WriteAndPrepare(table_path, logical_schema, options, R"([
                [1, [["a", 1], ["b", 2]]],
                [2, [["c", 3]]]
            ])",
                                               /*commit_identifier=*/0);

            auto file_schema = ReadDataFileSchema(table_path, OnlyNewFile(commit_msgs), options);
            auto tags_metadata = file_schema->GetFieldByName("tags")->metadata();
            ASSERT_NE(tags_metadata, nullptr);
            int32_t compression_index =
                tags_metadata->FindKey(MapSharedShreddingDefine::kFieldDictCompression);
            ASSERT_GE(compression_index, 0);
            ASSERT_EQ(compression, tags_metadata->value(compression_index));

            ASSERT_OK_AND_ASSIGN(
                MapSharedShreddingFieldMeta field_meta,
                MapSharedShreddingUtils::DeserializeMetadata(tags_metadata->Copy()));
            ASSERT_EQ(3, field_meta.name_to_id.size());
            ASSERT_TRUE(field_meta.name_to_id.count("a"));
            ASSERT_TRUE(field_meta.name_to_id.count("b"));
            ASSERT_TRUE(field_meta.name_to_id.count("c"));
        }
    }
}

TEST_F(AppendOnlyFileStoreWriteTest, TestSharedShreddingPartialWriteSkipsMissingMapColumn) {
    std::map<std::string, std::string> options = {
        {"file.format", "parquet"},
        {"fields.tags.map.storage-layout", "shared-shredding"},
        {"fields.tags.map.shared-shredding.max-columns", "10"},
        {"fields.tags.map.shared-shredding.column-placement-policy", "plain"},
        {"write-only", "true"},
        {"bucket", "1"},
        {"bucket-key", "id"},
    };
    auto logical_schema = arrow::schema({
        arrow::field("id", arrow::int32()),
        arrow::field("tags", arrow::map(arrow::utf8(), arrow::int64())),
    });
    auto id_only_schema = arrow::schema({
        logical_schema->field(0),
    });

    auto dir = UniqueTestDirectory::Create();
    ASSERT_TRUE(dir);
    CreateTable(dir->Str(), logical_schema, options);
    std::string table_path = PathUtil::JoinPath(dir->Str(), "foo.db/bar");

    auto first_commit_msgs = WriteAndPrepare(table_path, logical_schema, options, R"([
        [1, [["a", 1], ["b", 2]]]
    ])",
                                             /*commit_identifier=*/0);
    Commit(table_path, options, first_commit_msgs);

    auto id_only_commit_msgs =
        WriteAndPrepareWithWriteSchema(table_path, id_only_schema, options, {"id"}, R"([
            [2]
        ])",
                                       /*commit_identifier=*/1);
    auto id_only_file_schema =
        ReadDataFileSchema(table_path, OnlyNewFile(id_only_commit_msgs), options);

    ASSERT_TRUE(id_only_file_schema->Equals(*id_only_schema, /*check_metadata=*/false));
    for (const auto& field : id_only_file_schema->fields()) {
        auto metadata = field->metadata() ? field->metadata()->Copy() : nullptr;
        ASSERT_FALSE(MapSharedShreddingUtils::HasShreddingMetadata(metadata));
    }
}

namespace {

std::vector<std::shared_ptr<AppendOnlyWriter>> AppendWriters(AppendOnlyFileStoreWrite* write) {
    std::vector<std::shared_ptr<AppendOnlyWriter>> writers;
    for (const auto& [_, bucket_writers] : write->writers_) {
        for (const auto& [__, container] : bucket_writers) {
            writers.push_back(std::dynamic_pointer_cast<AppendOnlyWriter>(container.writer));
        }
    }
    return writers;
}

size_t CountSpillFiles(AppendOnlyFileStoreWrite* write) {
    EXPECT_OK_AND_ASSIGN(std::string spill_dir, write->io_manager_->GetSpillDir());
    std::vector<BasicFileStatus> spill_files;
    EXPECT_OK(write->options_.GetFileSystem()->ListDir(spill_dir, &spill_files));
    return spill_files.size();
}

/// Returns the files in the bucket directories of an unpartitioned table, sorted.
std::vector<std::string> ListBucketFiles(const std::string& table_path) {
    auto fs = std::make_shared<LocalFileSystem>();
    std::vector<BasicFileStatus> entries;
    EXPECT_OK(fs->ListDir(table_path, &entries));
    std::vector<std::string> files;
    for (const BasicFileStatus& entry : entries) {
        std::string dir_name = PathUtil::GetName(entry.GetPath());
        if (!entry.IsDir() || !StringUtils::StartsWith(dir_name, "bucket-")) {
            continue;
        }
        std::vector<BasicFileStatus> bucket_files;
        EXPECT_OK(fs->ListDir(entry.GetPath(), &bucket_files));
        for (const BasicFileStatus& file : bucket_files) {
            if (!file.IsDir()) {
                files.push_back(PathUtil::JoinPath(dir_name, PathUtil::GetName(file.GetPath())));
            }
        }
    }
    std::sort(files.begin(), files.end());
    return files;
}

}  // namespace

TEST_F(AppendOnlyFileStoreWriteTest, TestForceBufferSpillWhenWritersReachThreshold) {
    auto schema = arrow::schema({arrow::field("id", arrow::int32()),
                                 arrow::field("tags", arrow::map(arrow::utf8(), arrow::int64()))});
    struct TestCase {
        std::string file_format;
        bool shared_shredding;
        bool non_spillable_buffer;
    };
    for (const auto& test_case : std::vector<TestCase>{{"orc", false, false},
                                                       {"parquet", true, false},
                                                       {"orc", true, false},
                                                       {"orc", false, true}}) {
        SCOPED_TRACE(::testing::Message()
                     << "file_format=" << test_case.file_format
                     << ", shared_shredding=" << test_case.shared_shredding
                     << ", non_spillable_buffer=" << test_case.non_spillable_buffer);
        std::map<std::string, std::string> options = {{Options::FILE_FORMAT, test_case.file_format},
                                                      {Options::WRITE_ONLY, "true"},
                                                      {Options::BUCKET, "2"},
                                                      {Options::BUCKET_KEY, "id"},
                                                      {Options::WRITE_MAX_WRITERS_TO_SPILL, "1"},
                                                      {Options::WRITE_BUFFER_SIZE, "1b"}};
        if (test_case.non_spillable_buffer) {
            options[Options::WRITE_BUFFER_FOR_APPEND] = "true";
            options[Options::WRITE_BUFFER_SPILLABLE] = "false";
        }
        if (test_case.shared_shredding) {
            options["fields.tags.map.storage-layout"] = "shared-shredding";
            options["fields.tags.map.shared-shredding.max-columns"] = "10";
            options["fields.tags.map.shared-shredding.column-placement-policy"] = "plain";
        }
        auto dir = UniqueTestDirectory::Create();
        ASSERT_TRUE(dir);
        auto tmp_dir = UniqueTestDirectory::Create();
        ASSERT_TRUE(tmp_dir);
        CreateTable(dir->Str(), schema, options);
        const std::string table_path = PathUtil::JoinPath(dir->Str(), "foo.db/bar");

        WriteContextBuilder builder(table_path, commit_user_);
        ASSERT_OK_AND_ASSIGN(
            std::unique_ptr<WriteContext> write_context,
            builder.SetOptions(options).WithTempDirectory(tmp_dir->Str()).Finish());
        ASSERT_OK_AND_ASSIGN(auto file_store_write,
                             FileStoreWrite::Create(std::move(write_context)));
        auto* write = dynamic_cast<AppendOnlyFileStoreWrite*>(file_store_write.get());
        ASSERT_NE(nullptr, write);

        auto write_to_bucket = [&](const std::string& json, int32_t bucket) {
            auto batch = MakeBatch(schema, json);
            batch->SetBucket(bucket);
            return file_store_write->Write(std::move(batch));
        };

        // Below the threshold, rows go to a data file, directly or through a buffer that cannot
        // spill.
        ASSERT_OK(write_to_bucket(R"([[1, [["a", 10]]], [2, [["b", 20]]]])", /*bucket=*/0));
        ASSERT_FALSE(write->force_buffer_spill_);
        for (const auto& writer : AppendWriters(write)) {
            ASSERT_NE(nullptr, writer);
            if (test_case.non_spillable_buffer) {
                ASSERT_NE(nullptr, writer->GetWriteBuffer());
                ASSERT_FALSE(writer->GetWriteBuffer()->IsSpillable());
            } else {
                ASSERT_EQ(nullptr, writer->GetWriteBuffer());
            }
        }

        // Opening a second writer switches existing and new writers to spillable buffers, even
        // with write-buffer-spillable = false; the tiny write buffer then spills. The rows bucket
        // 0 wrote to a data file are read back into its buffer and spilled; a buffer that could
        // not spill has already flushed them to a data file instead.
        ASSERT_OK(write_to_bucket(R"([[3, [["c", 30]]]])", /*bucket=*/1));
        ASSERT_TRUE(write->force_buffer_spill_);
        std::vector<std::shared_ptr<AppendOnlyWriter>> writers = AppendWriters(write);
        ASSERT_EQ(2, writers.size());
        for (const auto& writer : writers) {
            ASSERT_NE(nullptr, writer);
            ASSERT_NE(nullptr, writer->GetWriteBuffer());
            ASSERT_TRUE(writer->GetWriteBuffer()->IsSpillable());
        }
        const int64_t spilled_before_switch = test_case.non_spillable_buffer ? 0 : 1;
        ASSERT_EQ(spilled_before_switch + 1, CountSpillFiles(write));

        ASSERT_OK(write_to_bucket(R"([[4, [["d", 40]]], [5, [["e", 50]]]])", /*bucket=*/0));
        ASSERT_EQ(spilled_before_switch + 2, CountSpillFiles(write));

        ASSERT_OK_AND_ASSIGN(auto commit_msgs,
                             file_store_write->PrepareCommit(
                                 /*wait_compaction=*/false, /*commit_identifier=*/0));
        ASSERT_EQ(0, CountSpillFiles(write));
        // Data files read back into a buffer are deleted, so only committed files remain.
        ASSERT_EQ(test_case.non_spillable_buffer ? 3 : 2, ListBucketFiles(table_path).size());
        ASSERT_EQ(2, commit_msgs.size());
        for (const auto& commit_msg : commit_msgs) {
            auto msg = std::dynamic_pointer_cast<CommitMessageImpl>(commit_msg);
            ASSERT_NE(nullptr, msg);
            const auto& files = msg->GetNewFilesIncrement().NewFiles();
            if (msg->Bucket() == 1) {
                ASSERT_EQ(1, files.size());
                ASSERT_EQ(1, files[0]->row_count);
                continue;
            }
            ASSERT_EQ(0, msg->Bucket());
            // Rows written before the switch are replayed with the later rows into one data
            // file, unless a buffer that could not spill flushed them to their own data file
            // first. Either way the bucket keeps its write order.
            ASSERT_EQ(test_case.non_spillable_buffer ? 2 : 1, files.size());
            std::vector<int32_t> ids;
            for (const auto& file : files) {
                if (test_case.shared_shredding) {
                    std::shared_ptr<arrow::Schema> file_schema =
                        ReadDataFileSchema(table_path, file, options);
                    ASSERT_EQ(1, ShreddingMeta(file_schema, /*field_index=*/1).max_row_width);
                }
                std::shared_ptr<arrow::StructArray> array =
                    ReadDataFileArray(table_path, file, options);
                ASSERT_NE(nullptr, array);
                auto id_array = checked_pointer_cast<arrow::Int32Array>(array->field(0));
                for (int64_t i = 0; i < id_array->length(); ++i) {
                    ids.push_back(id_array->Value(i));
                }
            }
            ASSERT_EQ(std::vector<int32_t>({1, 2, 4, 5}), ids);
        }
        ASSERT_OK(file_store_write->Close());
        ASSERT_EQ(0, CountSpillFiles(write));

        // Every committed row is read back exactly once.
        Commit(table_path, options, commit_msgs);
        ASSERT_OK_AND_ASSIGN(auto helper,
                             TestHelper::Create(table_path, options, /*is_streaming_mode=*/false));
        ASSERT_OK_AND_ASSIGN(auto splits, helper->NewScan(StartupMode::LatestFull(),
                                                          /*snapshot_id=*/std::nullopt,
                                                          /*is_streaming=*/false));
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::ChunkedArray> result,
                             helper->ReadResult(splits));
        std::vector<int32_t> ids;
        for (const auto& chunk : result->chunks()) {
            // The first column is the row kind.
            auto row_array = checked_pointer_cast<arrow::StructArray>(chunk);
            auto id_array = checked_pointer_cast<arrow::Int32Array>(row_array->field(1));
            auto tags_array = checked_pointer_cast<arrow::MapArray>(row_array->field(2));
            auto keys = checked_pointer_cast<arrow::StringArray>(tags_array->keys());
            auto items = checked_pointer_cast<arrow::Int64Array>(tags_array->items());
            for (int64_t i = 0; i < id_array->length(); ++i) {
                int32_t id = id_array->Value(i);
                ids.push_back(id);
                // Row i holds the single tag {"a" + (id - 1): id * 10}.
                ASSERT_EQ(1, tags_array->value_length(i));
                int64_t offset = tags_array->value_offset(i);
                ASSERT_EQ(std::string(1, static_cast<char>('a' + id - 1)), keys->GetString(offset));
                ASSERT_EQ(id * 10, items->Value(offset));
            }
        }
        std::sort(ids.begin(), ids.end());
        ASSERT_EQ(std::vector<int32_t>({1, 2, 3, 4, 5}), ids);
        ASSERT_OK(helper->write_->Close());
    }
}

TEST_F(AppendOnlyFileStoreWriteTest, TestWriteBufferSizeIsSharedAcrossBuckets) {
    struct TestCase {
        int32_t spill_thread_number;
        bool switch_to_buffer;
    };
    // Spill files are written and read back with and without spill threads. Rows that switched
    // writers read back into their buffers share the limit as well.
    for (const auto& test_case : std::vector<TestCase>{{0, false}, {2, false}, {0, true}}) {
        SCOPED_TRACE(::testing::Message() << "spill_thread_number=" << test_case.spill_thread_number
                                          << ", switch_to_buffer=" << test_case.switch_to_buffer);
        auto schema =
            arrow::schema({arrow::field("id", arrow::int32()), arrow::field("v", arrow::int64())});
        // A 1000-row batch buffers about 12 KB, so one bucket stays below the shared 20 KB limit
        // while two buckets together exceed it.
        std::map<std::string, std::string> options = {
            {Options::FILE_FORMAT, "orc"},
            {Options::WRITE_ONLY, "true"},
            {Options::BUCKET, "2"},
            {Options::BUCKET_KEY, "id"},
            {Options::WRITE_BUFFER_FOR_APPEND, test_case.switch_to_buffer ? "false" : "true"},
            {Options::WRITE_BUFFER_SIZE, "20kb"}};
        auto dir = UniqueTestDirectory::Create();
        ASSERT_TRUE(dir);
        auto tmp_dir = UniqueTestDirectory::Create();
        ASSERT_TRUE(tmp_dir);
        CreateTable(dir->Str(), schema, options);
        const std::string table_path = PathUtil::JoinPath(dir->Str(), "foo.db/bar");

        WriteContextBuilder builder(table_path, commit_user_);
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<WriteContext> write_context,
                             builder.SetOptions(options)
                                 .WithTempDirectory(tmp_dir->Str())
                                 .SetWriteBufferSpillThreadNumber(test_case.spill_thread_number)
                                 .Finish());
        ASSERT_OK_AND_ASSIGN(auto file_store_write,
                             FileStoreWrite::Create(std::move(write_context)));
        auto* write = dynamic_cast<AppendOnlyFileStoreWrite*>(file_store_write.get());
        ASSERT_NE(nullptr, write);
        ASSERT_EQ(test_case.spill_thread_number > 0, write->enable_multi_thread_spill_);
        auto write_to_bucket = [&](int32_t bucket) {
            std::string json = "[";
            for (int32_t i = 0; i < 1000; ++i) {
                json += (i == 0 ? "[" : ", [") + std::to_string(i) + ", 10]";
            }
            json += "]";
            auto batch = MakeBatch(schema, json);
            batch->SetBucket(bucket);
            return file_store_write->Write(std::move(batch));
        };

        ASSERT_OK(write_to_bucket(/*bucket=*/0));
        ASSERT_EQ(0, CountSpillFiles(write));
        ASSERT_OK(write_to_bucket(/*bucket=*/1));
        if (test_case.switch_to_buffer) {
            // Both buckets wrote data files. The switch reads them back one bucket after the
            // other, and spills before the rows read back by both stay in memory together.
            ASSERT_EQ(0, CountSpillFiles(write));
            ASSERT_OK(write->ForceBufferSpill(write->GetActiveWriterCountLocked()));
            uint64_t memory_usage = 0;
            for (const auto& writer : AppendWriters(write)) {
                ASSERT_NE(nullptr, writer);
                memory_usage += writer->GetMemoryUsage();
            }
            ASSERT_LT(memory_usage, static_cast<uint64_t>(write->options_.GetWriteBufferSize()));
        }
        ASSERT_EQ(1, CountSpillFiles(write));

        ASSERT_OK_AND_ASSIGN(auto commit_msgs,
                             file_store_write->PrepareCommit(
                                 /*wait_compaction=*/false, /*commit_identifier=*/0));
        int64_t row_count = 0;
        for (const auto& commit_msg : commit_msgs) {
            auto msg = std::dynamic_pointer_cast<CommitMessageImpl>(commit_msg);
            ASSERT_NE(nullptr, msg);
            for (const auto& file : msg->GetNewFilesIncrement().NewFiles()) {
                row_count += file->row_count;
            }
        }
        ASSERT_EQ(2000, row_count);
        ASSERT_EQ(2, ListBucketFiles(table_path).size());
        ASSERT_EQ(0, CountSpillFiles(write));
        ASSERT_OK(file_store_write->Close());
    }
}

TEST_F(AppendOnlyFileStoreWriteTest, TestForceBufferSpillAtDefaultThreshold) {
    auto schema =
        arrow::schema({arrow::field("id", arrow::int32()), arrow::field("v", arrow::int64())});
    enum class TempDir { kAvailable, kMissing, kUnavailable };
    for (bool write_buffer_for_append : {false, true}) {
        for (TempDir temp_dir : {TempDir::kAvailable, TempDir::kMissing, TempDir::kUnavailable}) {
            SCOPED_TRACE(::testing::Message()
                         << "write_buffer_for_append=" << write_buffer_for_append
                         << ", temp_dir=" << static_cast<int>(temp_dir));
            std::map<std::string, std::string> options = {
                {Options::FILE_FORMAT, "orc"},
                {Options::WRITE_ONLY, "true"},
                {Options::BUCKET, "12"},
                {Options::BUCKET_KEY, "id"},
                {Options::WRITE_BUFFER_FOR_APPEND, write_buffer_for_append ? "true" : "false"}};
            const bool with_temp_dir = temp_dir == TempDir::kAvailable;
            auto dir = UniqueTestDirectory::Create();
            ASSERT_TRUE(dir);
            auto tmp_dir = UniqueTestDirectory::Create();
            ASSERT_TRUE(tmp_dir);
            CreateTable(dir->Str(), schema, options);
            const std::string table_path = PathUtil::JoinPath(dir->Str(), "foo.db/bar");

            WriteContextBuilder builder(table_path, commit_user_);
            builder.SetOptions(options);
            if (temp_dir == TempDir::kAvailable) {
                builder.WithTempDirectory(tmp_dir->Str());
            } else if (temp_dir == TempDir::kUnavailable) {
                // A regular file where the spill directory should be created.
                const std::string blocker = PathUtil::JoinPath(tmp_dir->Str(), "blocker");
                ASSERT_OK_AND_ASSIGN(auto output,
                                     tmp_dir->GetFileSystem()->Create(blocker, /*overwrite=*/true));
                ASSERT_OK(output->Close());
                builder.WithTempDirectory(PathUtil::JoinPath(blocker, "tmp"));
            }
            ASSERT_OK_AND_ASSIGN(std::unique_ptr<WriteContext> write_context, builder.Finish());
            ASSERT_OK_AND_ASSIGN(auto file_store_write,
                                 FileStoreWrite::Create(std::move(write_context)));
            auto* write = dynamic_cast<AppendOnlyFileStoreWrite*>(file_store_write.get());
            ASSERT_NE(nullptr, write);
            for (int32_t bucket = 0; bucket < 12; ++bucket) {
                SCOPED_TRACE(::testing::Message() << "bucket=" << bucket);
                auto batch = MakeBatch(schema, "[[" + std::to_string(bucket) + ", 10]]");
                batch->SetBucket(bucket);
                ASSERT_OK(file_store_write->Write(std::move(batch)));
                ASSERT_EQ(bucket + 1, write->GetActiveWriterCountLocked());
                // With the default write-max-writers-to-spill of 10, creating the 11th writer
                // switches, unless there is no temporary directory to spill to. The spill
                // directory is first created by the first spillable writer or by the switch;
                // if that fails, the writers write data files instead.
                ASSERT_EQ(with_temp_dir && bucket >= 10, write->force_buffer_spill_);
                ASSERT_EQ(
                    temp_dir == TempDir::kUnavailable && (write_buffer_for_append || bucket >= 10),
                    write->spill_directory_unavailable_);
            }
            std::vector<std::shared_ptr<AppendOnlyWriter>> writers = AppendWriters(write);
            ASSERT_EQ(12, writers.size());
            for (const auto& writer : writers) {
                ASSERT_NE(nullptr, writer);
                if (with_temp_dir || write_buffer_for_append) {
                    ASSERT_NE(nullptr, writer->GetWriteBuffer());
                    ASSERT_EQ(with_temp_dir, writer->GetWriteBuffer()->IsSpillable());
                } else {
                    ASSERT_EQ(nullptr, writer->GetWriteBuffer());
                }
            }
            ASSERT_OK_AND_ASSIGN(auto commit_msgs,
                                 file_store_write->PrepareCommit(
                                     /*wait_compaction=*/false, /*commit_identifier=*/0));
            ASSERT_EQ(12, commit_msgs.size());
            ASSERT_EQ(12, ListBucketFiles(table_path).size());
            ASSERT_OK(file_store_write->Close());
            ASSERT_EQ(0, write->GetActiveWriterCountLocked());
        }
    }
}

TEST_F(AppendOnlyFileStoreWriteTest, TestForceBufferSpillWithBlobFields) {
    auto schema =
        arrow::schema({arrow::field("pt", arrow::utf8()), arrow::field("id", arrow::int32()),
                       BlobUtils::ToArrowField("blob", /*nullable=*/true)});
    for (bool inline_blob : {true, false}) {
        SCOPED_TRACE(::testing::Message() << "inline_blob=" << inline_blob);
        std::map<std::string, std::string> options = {{Options::FILE_FORMAT, "orc"},
                                                      {Options::BUCKET, "-1"},
                                                      {Options::ROW_TRACKING_ENABLED, "true"},
                                                      {Options::DATA_EVOLUTION_ENABLED, "true"},
                                                      {Options::WRITE_MAX_WRITERS_TO_SPILL, "1"},
                                                      {Options::WRITE_BUFFER_SIZE, "1b"}};
        if (inline_blob) {
            options[Options::BLOB_VIEW_FIELD] = "blob";
        } else {
            options[Options::WRITE_BUFFER_FOR_APPEND] = "true";
        }
        auto dir = UniqueTestDirectory::Create();
        ASSERT_TRUE(dir);
        auto tmp_dir = UniqueTestDirectory::Create();
        ASSERT_TRUE(tmp_dir);
        CreateTable(dir->Str(), schema, options, /*partition_keys=*/{"pt"});
        const std::string table_path = PathUtil::JoinPath(dir->Str(), "foo.db/bar");

        WriteContextBuilder builder(table_path, commit_user_);
        ASSERT_OK_AND_ASSIGN(
            std::unique_ptr<WriteContext> write_context,
            builder.SetOptions(options).WithTempDirectory(tmp_dir->Str()).Finish());
        ASSERT_OK_AND_ASSIGN(auto file_store_write,
                             FileStoreWrite::Create(std::move(write_context)));
        auto* write = dynamic_cast<AppendOnlyFileStoreWrite*>(file_store_write.get());
        ASSERT_NE(nullptr, write);

        auto pool = GetDefaultPool();
        auto write_to_partition = [&](const std::string& partition, int32_t id) -> Status {
            arrow::StringBuilder pt_builder;
            PAIMON_RETURN_NOT_OK_FROM_ARROW(pt_builder.Append(partition));
            arrow::Int32Builder id_builder;
            PAIMON_RETURN_NOT_OK_FROM_ARROW(id_builder.Append(id));
            arrow::LargeBinaryBuilder blob_builder;
            if (inline_blob) {
                BlobViewStruct view(Identifier("db", "tbl"), /*field_id=*/1, /*row_id=*/id);
                PAIMON_ASSIGN_OR_RAISE(PAIMON_UNIQUE_PTR<Bytes> view_bytes, view.Serialize(pool));
                PAIMON_RETURN_NOT_OK_FROM_ARROW(
                    blob_builder.Append(view_bytes->data(), view_bytes->size()));
            } else {
                PAIMON_RETURN_NOT_OK_FROM_ARROW(blob_builder.Append("blob-" + std::to_string(id)));
            }
            std::vector<std::shared_ptr<arrow::Array>> children(3);
            PAIMON_RETURN_NOT_OK_FROM_ARROW(pt_builder.Finish(&children[0]));
            PAIMON_RETURN_NOT_OK_FROM_ARROW(id_builder.Finish(&children[1]));
            PAIMON_RETURN_NOT_OK_FROM_ARROW(blob_builder.Finish(&children[2]));
            PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(std::shared_ptr<arrow::StructArray> array,
                                              arrow::StructArray::Make(children, schema->fields()));
            ::ArrowArray c_array;
            PAIMON_RETURN_NOT_OK_FROM_ARROW(arrow::ExportArray(*array, &c_array));
            RecordBatchBuilder batch_builder(&c_array);
            PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<RecordBatch> batch,
                                   batch_builder.SetPartition({{"pt", partition}}).Finish());
            return file_store_write->Write(std::move(batch));
        };

        ASSERT_OK(write_to_partition("a", 1));
        ASSERT_OK(write_to_partition("b", 2));
        // Inline BLOB fields are buffered like other fields, while BLOBs written to dedicated
        // .blob files bypass the write buffer, even with write-buffer-for-append.
        ASSERT_EQ(inline_blob, write->force_buffer_spill_);
        std::vector<std::shared_ptr<AppendOnlyWriter>> writers = AppendWriters(write);
        ASSERT_EQ(2, writers.size());
        for (const auto& writer : writers) {
            ASSERT_NE(nullptr, writer);
            if (inline_blob) {
                ASSERT_NE(nullptr, writer->GetWriteBuffer());
                ASSERT_TRUE(writer->GetWriteBuffer()->IsSpillable());
            } else {
                ASSERT_EQ(nullptr, writer->GetWriteBuffer());
                ASSERT_EQ(0, writer->GetMemoryUsage());
            }
        }
        // The rows partition "a" wrote to a data file are read back into its buffer and spilled,
        // and the tiny write buffer of partition "b" spills its rows.
        ASSERT_EQ(inline_blob ? 2 : 0, CountSpillFiles(write));

        ASSERT_OK_AND_ASSIGN(auto commit_msgs,
                             file_store_write->PrepareCommit(
                                 /*wait_compaction=*/false, /*commit_identifier=*/0));
        ASSERT_EQ(0, CountSpillFiles(write));
        ASSERT_EQ(2, commit_msgs.size());
        ASSERT_OK(file_store_write->Close());
    }
}

TEST_F(AppendOnlyFileStoreWriteTest, TestForceBufferSpillSkipsRealtimeWrite) {
    std::map<std::string, std::string> options = {{Options::FILE_FORMAT, "parquet"},
                                                  {Options::WRITE_ONLY, "true"},
                                                  {Options::BUCKET, "1"},
                                                  {Options::BUCKET_KEY, "id"},
                                                  {Options::REALTIME_ENABLED, "true"},
                                                  {Options::WRITE_BUFFER_FOR_APPEND, "true"},
                                                  {Options::WRITE_MAX_WRITERS_TO_SPILL, "0"}};
    auto logical_schema =
        arrow::schema({arrow::field("id", arrow::int32()), arrow::field("name", arrow::utf8())});
    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<RealtimeSchemaLayout> schema_layout,
        RealtimeSchemaLayout::Create(RealtimeStoreMode::APPEND_ONLY, logical_schema));
    auto dir = UniqueTestDirectory::Create();
    ASSERT_TRUE(dir);
    auto tmp_dir = UniqueTestDirectory::Create();
    ASSERT_TRUE(tmp_dir);
    CreateTable(dir->Str(), logical_schema, options);
    const std::string table_path = PathUtil::JoinPath(dir->Str(), "foo.db/bar");

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<RealtimeContext> realtime_context,
                         RealtimeContext::Create());
    WriteContextBuilder builder(table_path, commit_user_);
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<WriteContext> write_context,
                         builder.SetOptions(options)
                             .WithStreamingMode(true)
                             .WithRealtimeContext(realtime_context)
                             .WithTempDirectory(tmp_dir->Str())
                             .Finish());
    ASSERT_OK_AND_ASSIGN(auto file_store_write, FileStoreWrite::Create(std::move(write_context)));
    auto* write = dynamic_cast<AppendOnlyFileStoreWrite*>(file_store_write.get());
    ASSERT_NE(nullptr, write);

    // The first writer already reaches write-max-writers-to-spill = 0, but real-time writes never
    // switch to spillable write buffers.
    ASSERT_OK(file_store_write->Write(
        MakeBatch(schema_layout->InputSchema(), R"([[10, 1, "a"], [20, 2, "b"]])")));
    ASSERT_FALSE(write->force_buffer_spill_);
    ASSERT_OK_AND_ASSIGN(auto prepared,
                         file_store_write->PrepareCommitWithProgress(/*commit_identifier=*/0));
    ASSERT_EQ(1, prepared.size());
    ASSERT_EQ(2, OnlyNewFile({prepared[0].commit_message})->row_count);
    ASSERT_OK(file_store_write->Close());
}

TEST_F(AppendOnlyFileStoreWriteTest, TestForceBufferSpillWithFailedSwitch) {
    auto schema =
        arrow::schema({arrow::field("id", arrow::int32()), arrow::field("v", arrow::int64())});
    std::map<std::string, std::string> options = {{Options::FILE_FORMAT, "orc"},
                                                  {Options::WRITE_ONLY, "true"},
                                                  {Options::BUCKET, "2"},
                                                  {Options::BUCKET_KEY, "id"},
                                                  {Options::WRITE_MAX_WRITERS_TO_SPILL, "1"}};
    auto io_hook = IOHook::GetInstance();
    bool switch_failed = false;
    bool run_complete = false;
    for (int64_t pos = 0; pos < 200 && !run_complete; ++pos) {
        SCOPED_TRACE(::testing::Message() << "io error position=" << pos);
        auto dir = UniqueTestDirectory::Create();
        ASSERT_TRUE(dir);
        auto tmp_dir = UniqueTestDirectory::Create();
        ASSERT_TRUE(tmp_dir);
        CreateTable(dir->Str(), schema, options);
        const std::string table_path = PathUtil::JoinPath(dir->Str(), "foo.db/bar");

        WriteContextBuilder builder(table_path, commit_user_);
        ASSERT_OK_AND_ASSIGN(
            std::unique_ptr<WriteContext> write_context,
            builder.SetOptions(options).WithTempDirectory(tmp_dir->Str()).Finish());
        ASSERT_OK_AND_ASSIGN(auto file_store_write,
                             FileStoreWrite::Create(std::move(write_context)));
        auto* write = dynamic_cast<AppendOnlyFileStoreWrite*>(file_store_write.get());
        ASSERT_NE(nullptr, write);
        auto write_to_bucket = [&](const std::string& json, int32_t bucket) {
            auto batch = MakeBatch(schema, json);
            batch->SetBucket(bucket);
            return file_store_write->Write(std::move(batch));
        };
        ASSERT_OK(write_to_bucket("[[1, 10], [2, 20]]", /*bucket=*/0));
        // Create the spill directory first: failing to create it only skips the switch.
        ASSERT_OK(write->io_manager_->GetSpillDir());

        // Opening the second writer switches the first one, which closes its data file and reads
        // it back.
        io_hook->Reset(pos, IOHook::Mode::RETURN_ERROR);
        Status status = write_to_bucket("[[3, 30]]", /*bucket=*/1);
        io_hook->Clear();
        if (status.ok()) {
            run_complete = true;
        } else {
            ASSERT_NOK_WITH_MSG(status, "io hook triggered io error");
            Status retry = write_to_bucket("[[3, 30]]", /*bucket=*/1);
            if (!retry.ok()) {
                // Bucket 0 lost the rows of its discarded or deleted data file, so the write keeps
                // failing instead of committing without them.
                ASSERT_NOK_WITH_MSG(retry, "Failed to switch the writer of partition");
                ASSERT_FALSE(write->force_buffer_spill_);
                ASSERT_NOK_WITH_MSG(file_store_write->PrepareCommit(/*wait_compaction=*/false,
                                                                    /*commit_identifier=*/0),
                                    "Append-only writer failed after accepting rows");
                ASSERT_OK(file_store_write->Close());
                switch_failed = true;
                continue;
            }
        }
        ASSERT_TRUE(write->force_buffer_spill_);
        std::vector<std::shared_ptr<AppendOnlyWriter>> writers = AppendWriters(write);
        ASSERT_EQ(2, writers.size());
        for (const auto& writer : writers) {
            ASSERT_NE(nullptr, writer);
            ASSERT_NE(nullptr, writer->GetWriteBuffer());
            ASSERT_TRUE(writer->GetWriteBuffer()->IsSpillable());
        }

        ASSERT_OK_AND_ASSIGN(auto commit_msgs,
                             file_store_write->PrepareCommit(
                                 /*wait_compaction=*/false, /*commit_identifier=*/0));
        // Both buckets commit every row exactly once.
        auto fs = std::make_shared<LocalFileSystem>();
        std::map<int32_t, int64_t> bucket_rows;
        for (const auto& commit_msg : commit_msgs) {
            auto msg = std::dynamic_pointer_cast<CommitMessageImpl>(commit_msg);
            ASSERT_NE(nullptr, msg);
            for (const auto& file : msg->GetNewFilesIncrement().NewFiles()) {
                std::string file_path = PathUtil::JoinPath(
                    PathUtil::JoinPath(table_path, "bucket-" + std::to_string(msg->Bucket())),
                    file->file_name);
                ASSERT_OK_AND_ASSIGN(bool exists, fs->Exists(file_path));
                ASSERT_TRUE(exists) << file_path;
                bucket_rows[msg->Bucket()] += file->row_count;
            }
        }
        ASSERT_EQ((std::map<int32_t, int64_t>{{0, 2}, {1, 1}}), bucket_rows);
        ASSERT_OK(file_store_write->Close());
    }
    ASSERT_TRUE(switch_failed);
    ASSERT_TRUE(run_complete);
}

TEST_F(AppendOnlyFileStoreWriteTest, TestRepeatedCompaction) {
    for (bool prepare_commit_between_compactions : {false, true}) {
        SCOPED_TRACE(::testing::Message() << "prepare_commit_between_compactions="
                                          << prepare_commit_between_compactions);
        auto dir = UniqueTestDirectory::Create();
        ASSERT_TRUE(dir);
        auto schema = arrow::schema(
            {arrow::field("id", arrow::int32()), arrow::field("name", arrow::utf8())});
        std::map<std::string, std::string> options = {
            {Options::BUCKET, "1"},
            {Options::BUCKET_KEY, "id"},
            {Options::FILE_FORMAT, "parquet"},
            {Options::COMPACTION_MIN_FILE_NUM, "3"},
            {Options::TARGET_FILE_SIZE, "1mb"},
            {"file-index.bloom-filter.columns", "id"},
            {Options::FILE_INDEX_IN_MANIFEST_THRESHOLD, "0b"}};
        CreateTable(dir->Str(), schema, options);
        const std::string path = PathUtil::JoinPath(dir->Str(), "foo.db/bar");

        auto write_only_options = options;
        write_only_options[Options::WRITE_ONLY] = "true";
        std::vector<std::shared_ptr<DataFileMeta>> committed_inputs;
        for (int32_t i = 0; i < 3; ++i) {
            std::string json = fmt::format(R"([[{}, "r{}"]])", i + 1, i + 1);
            auto msgs = WriteAndPrepare(path, schema, write_only_options, json, i);
            committed_inputs.push_back(OnlyNewFile(msgs));
            Commit(path, write_only_options, msgs);
        }

        WriteContextBuilder builder(path, commit_user_);
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<WriteContext> write_context,
                             builder.SetOptions(options).WithStreamingMode(true).Finish());
        ASSERT_OK_AND_ASSIGN(auto file_store_write,
                             FileStoreWrite::Create(std::move(write_context)));

        ASSERT_OK(file_store_write->Compact({}, /*bucket=*/0, /*full_compaction=*/false));
        std::vector<std::shared_ptr<CommitMessage>> first_msgs;
        std::shared_ptr<DataFileMeta> intermediate;
        if (prepare_commit_between_compactions) {
            ASSERT_OK_AND_ASSIGN(
                first_msgs,
                file_store_write->PrepareCommit(/*wait_compaction=*/true, /*commit_identifier=*/3));
            ASSERT_EQ(first_msgs.size(), 1);
            auto first_impl = std::dynamic_pointer_cast<CommitMessageImpl>(first_msgs[0]);
            ASSERT_NE(first_impl, nullptr);
            ASSERT_EQ(first_impl->GetCompactIncrement().CompactBefore().size(), 3);
            ASSERT_EQ(first_impl->GetCompactIncrement().CompactAfter().size(), 1);
            intermediate = first_impl->GetCompactIncrement().CompactAfter()[0];
            ASSERT_EQ(intermediate->extra_files.size(), 1);
        }

        ASSERT_OK(file_store_write->Write(MakeBatch(schema, R"([[4, "r4"]])")));
        ASSERT_OK(file_store_write->Compact({}, /*bucket=*/0, /*full_compaction=*/false));
        ASSERT_OK(file_store_write->Write(MakeBatch(schema, R"([[5, "r5"]])")));
        ASSERT_OK(file_store_write->Compact({}, /*bucket=*/0, /*full_compaction=*/false));

        ASSERT_OK_AND_ASSIGN(auto last_msgs,
                             file_store_write->PrepareCommit(
                                 /*wait_compaction=*/true,
                                 /*commit_identifier=*/prepare_commit_between_compactions ? 4 : 3));
        ASSERT_OK(file_store_write->Close());

        ASSERT_EQ(last_msgs.size(), 1);
        auto last_impl = std::dynamic_pointer_cast<CommitMessageImpl>(last_msgs[0]);
        ASSERT_NE(last_impl, nullptr);
        const auto& new_files = last_impl->GetNewFilesIncrement().NewFiles();
        const auto& compact_before = last_impl->GetCompactIncrement().CompactBefore();
        const auto& compact_after = last_impl->GetCompactIncrement().CompactAfter();
        ASSERT_EQ(new_files.size(), 2);
        ASSERT_EQ(compact_after.size(), 1);
        ASSERT_EQ(compact_after[0]->row_count, 5);
        ASSERT_EQ(compact_after[0]->extra_files.size(), 1);

        std::set<std::string> expected_before;
        if (prepare_commit_between_compactions) {
            expected_before.insert(intermediate->file_name);
        } else {
            for (const auto& file : committed_inputs) {
                expected_before.insert(file->file_name);
            }
        }
        for (const auto& file : new_files) {
            expected_before.insert(file->file_name);
        }
        std::set<std::string> actual_before;
        for (const auto& file : compact_before) {
            actual_before.insert(file->file_name);
        }
        ASSERT_EQ(compact_before.size(), expected_before.size());
        ASSERT_EQ(actual_before, expected_before);
        ASSERT_EQ(actual_before.count(compact_after[0]->file_name), 0);

        std::vector<std::string> expected_bucket_files;
        auto add_expected_files = [&](const std::shared_ptr<DataFileMeta>& file) {
            expected_bucket_files.push_back(PathUtil::JoinPath("bucket-0", file->file_name));
            for (const auto& extra_file : file->extra_files) {
                ASSERT_TRUE(extra_file.has_value());
                expected_bucket_files.push_back(PathUtil::JoinPath("bucket-0", *extra_file));
            }
        };
        for (const auto& file : committed_inputs) {
            add_expected_files(file);
        }
        if (prepare_commit_between_compactions) {
            add_expected_files(intermediate);
        }
        for (const auto& file : new_files) {
            add_expected_files(file);
        }
        add_expected_files(compact_after[0]);
        std::sort(expected_bucket_files.begin(), expected_bucket_files.end());
        ASSERT_EQ(ListBucketFiles(path), expected_bucket_files);

        if (prepare_commit_between_compactions) {
            Commit(path, options, first_msgs);
        }
        Commit(path, options, last_msgs);

        ASSERT_OK_AND_ASSIGN(auto helper,
                             TestHelper::Create(path, options, /*is_streaming_mode=*/false));
        ASSERT_OK_AND_ASSIGN(auto splits, helper->NewScan(StartupMode::LatestFull(),
                                                          /*snapshot_id=*/std::nullopt,
                                                          /*is_streaming=*/false));
        ASSERT_EQ(splits.size(), 1);
        auto data_split = std::dynamic_pointer_cast<DataSplitImpl>(splits[0]);
        ASSERT_NE(data_split, nullptr);
        ASSERT_EQ(data_split->DataFiles().size(), 1);
        ASSERT_EQ(data_split->DataFiles()[0]->file_name, compact_after[0]->file_name);
        if (prepare_commit_between_compactions) {
            ASSERT_NE(data_split->DataFiles()[0]->file_name, intermediate->file_name);
        }

        ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::ChunkedArray> result,
                             helper->ReadResult(splits));
        std::vector<std::pair<int32_t, std::string>> rows;
        for (const auto& chunk : result->chunks()) {
            auto row_array = checked_pointer_cast<arrow::StructArray>(chunk);
            auto id_array = checked_pointer_cast<arrow::Int32Array>(row_array->field(1));
            auto name_array = checked_pointer_cast<arrow::StringArray>(row_array->field(2));
            for (int64_t i = 0; i < id_array->length(); ++i) {
                rows.emplace_back(id_array->Value(i), name_array->GetString(i));
            }
        }
        std::sort(rows.begin(), rows.end());
        ASSERT_EQ(rows, (std::vector<std::pair<int32_t, std::string>>{
                            {1, "r1"}, {2, "r2"}, {3, "r3"}, {4, "r4"}, {5, "r5"}}));
        ASSERT_OK(helper->write_->Close());
    }
}

}  // namespace paimon::test
