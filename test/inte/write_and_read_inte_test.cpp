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

#include <algorithm>
#include <cstdint>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>
#include <vector>

#include "arrow/api.h"
#include "arrow/c/bridge.h"
#include "arrow/ipc/json_simple.h"
#include "arrow/type.h"
#include "arrow/util/key_value_metadata.h"
#include "fmt/format.h"
#include "gtest/gtest.h"
#include "paimon/bucket/bucket_id_calculator.h"
#include "paimon/commit_context.h"
#include "paimon/common/data/shredding/map_shared_shredding_utils.h"
#include "paimon/common/reader/reader_utils.h"
#include "paimon/common/types/data_type.h"
#include "paimon/common/types/geospatial_type.h"
#include "paimon/common/utils/checked_cast.h"
#include "paimon/common/utils/date_time_utils.h"
#include "paimon/common/utils/path_util.h"
#include "paimon/common/utils/string_utils.h"
#include "paimon/core/io/data_file_meta.h"
#include "paimon/core/manifest/file_source.h"
#include "paimon/core/schema/schema_manager.h"
#include "paimon/core/snapshot.h"
#include "paimon/core/table/source/data_split_impl.h"
#include "paimon/data/shredding/map_shared_shredding_schema_utils.h"
#include "paimon/defs.h"
#include "paimon/file_store_commit.h"
#include "paimon/file_store_write.h"
#include "paimon/format/file_format_factory.h"
#include "paimon/fs/file_system.h"
#include "paimon/memory/memory_pool.h"
#include "paimon/predicate/literal.h"
#include "paimon/predicate/predicate_builder.h"
#include "paimon/predicate/vector_search.h"
#include "paimon/read_context.h"
#include "paimon/reader/batch_reader.h"
#include "paimon/record_batch.h"
#include "paimon/result.h"
#include "paimon/scan_context.h"
#include "paimon/status.h"
#include "paimon/table/source/startup_mode.h"
#include "paimon/table/source/table_read.h"
#include "paimon/table/source/table_scan.h"
#include "paimon/testing/utils/counting_cache_test_utils.h"
#include "paimon/testing/utils/read_result_collector.h"
#include "paimon/testing/utils/test_helper.h"
#include "paimon/testing/utils/testharness.h"
#include "paimon/testing/utils/timezone_guard.h"
#include "paimon/write_context.h"
#include "rapidjson/document.h"
#include "rapidjson/stringbuffer.h"
#include "rapidjson/writer.h"

namespace paimon::test {
namespace {

constexpr std::string_view kPoint12Wkb(
    "\x01\x01\x00\x00\x00\x00\x00\x00\x00\x00\x00\xf0\x3f\x00\x00\x00\x00\x00\x00\x00\x40", 21);
constexpr std::string_view kPoint34Wkb(
    "\x01\x01\x00\x00\x00\x00\x00\x00\x00\x00\x00\x08\x40\x00\x00\x00\x00\x00\x00\x10\x40", 21);

}  // namespace

// This is a sdk end-to-end test demo that supports write, commit, scan, and read operations.
class WriteAndReadInteTest
    : public ::testing::Test,
      public ::testing::WithParamInterface<std::pair<std::string, std::string>> {
    void SetUp() override {
        auto [file_format, file_system] = GetParam();
        dir_ = UniqueTestDirectory::Create(file_system);
        test_dir_ = dir_->Str();
    }
    void TearDown() override {
        dir_.reset();
    }

    std::map<std::string, std::string> AddOptionsForJindo(
        const std::map<std::string, std::string>& options) const {
        std::map<std::string, std::string> jindo_options = GetJindoTestOptions();
        auto new_options = options;
        new_options.insert(jindo_options.begin(), jindo_options.end());
        return new_options;
    }

    std::string LookupTempDirectory() const {
        return PathUtil::JoinPath(test_dir_, "tmp");
    }

    Result<std::unique_ptr<TestHelper>> CreateLookupTestHelper(
        const std::shared_ptr<arrow::Schema>& schema,
        const std::map<std::string, std::string>& options) const {
        return TestHelper::Create(test_dir_, schema, /*partition_keys=*/{},
                                  /*primary_keys=*/{"pk"}, options,
                                  /*is_streaming_mode=*/true, /*ignore_if_exists=*/false,
                                  LookupTempDirectory());
    }

    Result<std::unique_ptr<TestHelper>> CreateLookupTestHelper(
        const std::string& table_path, const std::map<std::string, std::string>& options) const {
        return TestHelper::Create(table_path, options, /*is_streaming_mode=*/true,
                                  LookupTempDirectory());
    }

    Status WriteNextSchema(const std::vector<DataField>& fields, int32_t highest_field_id,
                           const std::map<std::string, std::string>& options) const {
        return TestHelper::WriteNextSchema(dir_->GetFileSystem(),
                                           PathUtil::JoinPath(test_dir_, "foo.db/bar"), fields,
                                           highest_field_id, options);
    }

    Status WriteNextSchemaWithRawFieldTypes(const std::string& fields_json,
                                            int32_t highest_field_id) const {
        auto file_system = dir_->GetFileSystem();
        std::string table_path = PathUtil::JoinPath(test_dir_, "foo.db/bar");
        SchemaManager schema_manager(file_system, table_path);
        PAIMON_ASSIGN_OR_RAISE(auto latest_schema_opt, schema_manager.Latest());
        if (!latest_schema_opt) {
            return Status::Invalid("table schema does not exist");
        }
        auto next_schema = std::make_shared<TableSchema>(*latest_schema_opt.value());
        next_schema->id_ = latest_schema_opt.value()->Id() + 1;
        next_schema->highest_field_id_ = highest_field_id;
        PAIMON_ASSIGN_OR_RAISE(std::string schema_content, next_schema->ToJsonString());

        rapidjson::Document schema_doc;
        schema_doc.Parse(schema_content.c_str());
        rapidjson::Document fields_doc;
        fields_doc.Parse(fields_json.c_str());
        if (schema_doc.HasParseError() || fields_doc.HasParseError() ||
            !schema_doc.HasMember("fields")) {
            return Status::Invalid("failed to assemble schema json with raw field types");
        }
        schema_doc["fields"].CopyFrom(fields_doc, schema_doc.GetAllocator());
        rapidjson::StringBuffer buffer;
        rapidjson::Writer<rapidjson::StringBuffer> writer(buffer);
        schema_doc.Accept(writer);

        std::string schema_path = PathUtil::JoinPath(schema_manager.SchemaDirectory(),
                                                     "schema-" + std::to_string(next_schema->Id()));
        return file_system->AtomicStore(schema_path, std::string(buffer.GetString()));
    }

    Status CompactAndCommit(const std::string& table_path,
                            const std::map<std::string, std::string>& options,
                            int64_t commit_identifier) const {
        return CompactBucketsAndCommit(table_path, options, /*partition=*/{}, /*buckets=*/{0},
                                       /*full_compaction=*/true, commit_identifier);
    }

    Status CompactBucketsAndCommit(const std::string& table_path,
                                   const std::map<std::string, std::string>& options,
                                   const std::map<std::string, std::string>& partition,
                                   const std::set<int32_t>& buckets, bool full_compaction,
                                   int64_t commit_identifier) const {
        WriteContextBuilder write_context_builder(table_path, "commit_user");
        write_context_builder.WithTempDirectory(LookupTempDirectory());
        PAIMON_ASSIGN_OR_RAISE(
            std::unique_ptr<WriteContext> write_context,
            write_context_builder.SetOptions(options).WithStreamingMode(true).Finish());
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<FileStoreWrite> file_store_write,
                               FileStoreWrite::Create(std::move(write_context)));
        for (int32_t bucket : buckets) {
            PAIMON_RETURN_NOT_OK(file_store_write->Compact(partition, bucket, full_compaction));
        }
        PAIMON_ASSIGN_OR_RAISE(
            std::vector<std::shared_ptr<CommitMessage>> compact_messages,
            file_store_write->PrepareCommit(/*wait_compaction=*/true, commit_identifier));
        PAIMON_RETURN_NOT_OK(file_store_write->Close());
        if (compact_messages.empty()) {
            return Status::Invalid("expected compaction commit messages");
        }
        CommitContextBuilder commit_context_builder(table_path, "commit_user");
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<CommitContext> commit_context,
                               commit_context_builder.SetOptions(options).Finish());
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<FileStoreCommit> file_store_commit,
                               FileStoreCommit::Create(std::move(commit_context)));
        return file_store_commit->Commit(compact_messages, commit_identifier);
    }

    Result<bool> ReadAndCheckProjectedResult(const std::map<std::string, std::string>& options,
                                             const std::vector<std::string>& read_fields,
                                             const std::shared_ptr<arrow::DataType>& expected_type,
                                             const std::string& expected_data) const {
        std::string table_path = PathUtil::JoinPath(test_dir_, "foo.db/bar");
        PAIMON_ASSIGN_OR_RAISE(auto plan, InnerScan(options));

        ReadContextBuilder read_context_builder(table_path);
        read_context_builder.SetOptions(options).SetReadFieldNames(read_fields);
        PAIMON_ASSIGN_OR_RAISE(auto read_context, read_context_builder.Finish());
        PAIMON_ASSIGN_OR_RAISE(auto table_read, TableRead::Create(std::move(read_context)));
        PAIMON_ASSIGN_OR_RAISE(auto batch_reader, table_read->CreateReader(plan->Splits()));
        PAIMON_ASSIGN_OR_RAISE(auto actual,
                               ReadResultCollector::CollectResult(std::move(batch_reader)));
        PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(
            auto expected, arrow::ipc::internal::json::ArrayFromJSON(expected_type, expected_data));
        return std::make_shared<arrow::ChunkedArray>(expected)->Equals(actual);
    }

    /// Read with a custom Arrow read schema (supports nested column pruning and
    /// paimon.map.selected-keys metadata for shared-shredding partial key recall).
    Result<bool> ReadAndCheckWithReadSchema(const std::map<std::string, std::string>& options,
                                            const std::shared_ptr<arrow::Schema>& read_schema,
                                            const std::shared_ptr<arrow::DataType>& expected_type,
                                            const std::string& expected_data) const {
        std::string table_path = PathUtil::JoinPath(test_dir_, "foo.db/bar");
        PAIMON_ASSIGN_OR_RAISE(auto plan, InnerScan(options));

        auto c_schema = std::make_unique<ArrowSchema>();
        PAIMON_RETURN_NOT_OK_FROM_ARROW(arrow::ExportSchema(*read_schema, c_schema.get()));
        ReadContextBuilder read_context_builder(table_path);
        read_context_builder.SetOptions(options).SetReadSchema(std::move(c_schema));
        PAIMON_ASSIGN_OR_RAISE(auto read_context, read_context_builder.Finish());
        PAIMON_ASSIGN_OR_RAISE(auto table_read, TableRead::Create(std::move(read_context)));
        PAIMON_ASSIGN_OR_RAISE(auto batch_reader, table_read->CreateReader(plan->Splits()));
        PAIMON_ASSIGN_OR_RAISE(auto actual,
                               ReadResultCollector::CollectResult(std::move(batch_reader)));
        PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(
            auto expected, arrow::ipc::internal::json::ArrayFromJSON(expected_type, expected_data));
        return std::make_shared<arrow::ChunkedArray>(expected)->Equals(actual);
    }

    Result<std::shared_ptr<arrow::Field>> BuildMapSharedShreddingAccessField(
        const std::shared_ptr<arrow::Field>& map_field,
        const std::vector<std::string>& selected_keys) const {
        auto c_map_field = std::make_unique<ArrowSchema>();
        PAIMON_RETURN_NOT_OK_FROM_ARROW(arrow::ExportField(*map_field, c_map_field.get()));
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<MapSharedShreddingAccessBuilder> access_builder,
                               MapSharedShreddingAccessBuilder::Create(c_map_field.get()));
        for (const auto& selected_key : selected_keys) {
            PAIMON_RETURN_NOT_OK(access_builder->AddKey(selected_key));
        }
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<ArrowSchema> c_access_field,
                               access_builder->Build());
        PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(std::shared_ptr<arrow::Field> access_field,
                                          arrow::ImportField(c_access_field.get()));
        return access_field;
    }

    Result<std::shared_ptr<Plan>> InnerScan(
        const std::map<std::string, std::string>& options) const {
        std::string table_path = PathUtil::JoinPath(test_dir_, "foo.db/bar");
        ScanContextBuilder scan_context_builder(table_path);
        scan_context_builder.SetOptions(options).AddOption(Options::SCAN_MODE,
                                                           StartupMode::LatestFull().ToString());
        PAIMON_ASSIGN_OR_RAISE(auto scan_context, scan_context_builder.Finish());
        PAIMON_ASSIGN_OR_RAISE(auto table_scan, TableScan::Create(std::move(scan_context)));
        return table_scan->CreatePlan();
    }

    Result<std::vector<std::pair<std::string, std::shared_ptr<DataFileMeta>>>> CurrentDataFiles(
        const std::map<std::string, std::string>& options) const {
        PAIMON_ASSIGN_OR_RAISE(auto plan, InnerScan(options));
        std::vector<std::pair<std::string, std::shared_ptr<DataFileMeta>>> files;
        for (const auto& split : plan->Splits()) {
            auto data_split = std::dynamic_pointer_cast<DataSplitImpl>(split);
            if (!data_split) {
                return Status::Invalid("split cannot be cast to DataSplitImpl");
            }
            for (const auto& data_file : data_split->DataFiles()) {
                files.emplace_back(data_split->BucketPath(), data_file);
            }
        }
        std::sort(files.begin(), files.end(), [](const auto& left, const auto& right) {
            return left.second->min_sequence_number < right.second->min_sequence_number;
        });
        return files;
    }

    Result<std::shared_ptr<arrow::Schema>> ReadDataFileSchema(
        const std::string& bucket_path, const std::shared_ptr<DataFileMeta>& file,
        const std::map<std::string, std::string>& options) const {
        std::string file_path = PathUtil::JoinPath(bucket_path, file->file_name);
        PAIMON_ASSIGN_OR_RAISE(auto unique_input_stream, dir_->GetFileSystem()->Open(file_path));
        std::shared_ptr<InputStream> input_stream(std::move(unique_input_stream));
        PAIMON_ASSIGN_OR_RAISE(std::string format_str, file->FileFormat());
        PAIMON_ASSIGN_OR_RAISE(auto file_format, FileFormatFactory::Get(format_str, options));
        PAIMON_ASSIGN_OR_RAISE(auto reader_builder, file_format->CreateReaderBuilder(10));
        PAIMON_ASSIGN_OR_RAISE(auto reader, reader_builder->Build(input_stream));
        PAIMON_ASSIGN_OR_RAISE(auto c_file_schema, reader->GetFileSchema());
        PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(auto file_schema,
                                          arrow::ImportSchema(c_file_schema.get()));
        return file_schema;
    }

    Result<MapSharedShreddingFieldMeta> ReadShreddingMeta(
        const std::pair<std::string, std::shared_ptr<DataFileMeta>>& file,
        const std::string& field_name, const std::map<std::string, std::string>& options) const {
        PAIMON_ASSIGN_OR_RAISE(auto file_schema,
                               ReadDataFileSchema(file.first, file.second, options));
        std::shared_ptr<arrow::Field> field = file_schema->GetFieldByName(field_name);
        if (!field) {
            return Status::Invalid(
                fmt::format("field {} not found in data file schema", field_name));
        }
        std::shared_ptr<const arrow::KeyValueMetadata> metadata = field->metadata();
        if (!metadata) {
            return Status::Invalid(
                fmt::format("field {} has no shared-shredding metadata", field_name));
        }
        std::shared_ptr<arrow::KeyValueMetadata> metadata_copy = metadata->Copy();
        if (!MapSharedShreddingUtils::HasShreddingMetadata(metadata_copy)) {
            return Status::Invalid(
                fmt::format("field {} has no shared-shredding metadata", field_name));
        }
        return MapSharedShreddingUtils::DeserializeMetadata(metadata_copy);
    }

 private:
    std::string test_dir_;
    std::unique_ptr<UniqueTestDirectory> dir_;
};

TEST_P(WriteAndReadInteTest, TestAppendSimple) {
    arrow::FieldVector fields = {arrow::field("f0", arrow::utf8()),
                                 arrow::field("f1", arrow::int32())};
    auto schema = arrow::schema(fields);
    auto [file_format, file_system] = GetParam();
    // file format is upper case
    std::map<std::string, std::string> options = {
        {Options::FILE_FORMAT, StringUtils::ToUpperCase(file_format)},
        {Options::TARGET_FILE_SIZE, "1024"},
        {Options::BUCKET, "-1"},
        {Options::FILE_SYSTEM, StringUtils::ToUpperCase(file_system)},
    };
    if (file_system == "jindo") {
        options = AddOptionsForJindo(options);
    }
    ASSERT_OK_AND_ASSIGN(
        auto helper, TestHelper::Create(test_dir_, schema, /*partition_keys=*/{},
                                        /*primary_keys=*/{}, options, /*is_streaming_mode=*/false));
    int64_t commit_identifier = 0;
    std::string data = R"([
            ["banana", 2],
            ["dog", 1],
            ["lucy", 14],
            ["mouse", 100]
    ])";
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RecordBatch> batch,
                         TestHelper::MakeRecordBatch(arrow::struct_(fields), data,
                                                     /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK_AND_ASSIGN(auto commit_msgs,
                         helper->WriteAndCommit(std::move(batch), commit_identifier++,
                                                /*expected_commit_messages=*/std::nullopt));
    arrow::FieldVector fields_with_row_kind = fields;
    fields_with_row_kind.insert(fields_with_row_kind.begin(),
                                arrow::field("_VALUE_KIND", arrow::int8()));
    auto data_type = arrow::struct_(fields_with_row_kind);
    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<Split>> data_splits,
                         helper->NewScan(StartupMode::LatestFull(), /*snapshot_id=*/std::nullopt));
    std::string expected_data = R"([
            [0, "banana", 2],
            [0, "dog", 1],
            [0, "lucy", 14],
            [0, "mouse", 100]
    ])";
    ASSERT_OK_AND_ASSIGN(bool success,
                         helper->ReadAndCheckResult(data_type, data_splits, expected_data));
    ASSERT_TRUE(success);
}

TEST_P(WriteAndReadInteTest, TestReadRangePartitionTable) {
    // `event` precedes `dt` in the schema but follows it in the partition.
    arrow::FieldVector fields = {arrow::field("event", arrow::utf8()),
                                 arrow::field("dt", arrow::utf8()),
                                 arrow::field("v", arrow::int32())};
    auto schema = arrow::schema(fields);
    auto [file_format, file_system] = GetParam();
    std::map<std::string, std::string> options = {
        {Options::FILE_FORMAT, file_format},
        {Options::BUCKET, "-1"},
        {Options::FILE_SYSTEM, file_system},
        {"paimon.dynamic.range.partition.conf.0", R"({"cols":[{"event":"~"}],)"},
        {"paimon.dynamic.range.partition.conf.1", R"("rules":[[["a","b"]],[["c"]]]})"}};
    if (file_system == "jindo") {
        options = AddOptionsForJindo(options);
    }
    ASSERT_OK_AND_ASSIGN(auto helper,
                         TestHelper::Create(test_dir_, schema, /*partition_keys=*/{"dt", "event"},
                                            /*primary_keys=*/{}, options,
                                            /*is_streaming_mode=*/false));
    // A range partition writer encodes the label only in the partition, not in the file.
    std::vector<std::pair<std::string, std::string>> label_and_data = {
        {"~b", R"([["a", "d1", 1], ["b", "d1", 2]])"},
        {"~c", R"([["c", "d1", 3]])"},
        {"~", R"([["aa", "d1", 4], ["x", "d1", 5]])"}};
    std::vector<std::unique_ptr<RecordBatch>> batches;
    for (const auto& [label, data] : label_and_data) {
        ASSERT_OK_AND_ASSIGN(
            std::unique_ptr<RecordBatch> batch,
            TestHelper::MakeRecordBatch(arrow::struct_(fields), data,
                                        /*partition_map=*/{{"dt", "d1"}, {"event", label}},
                                        /*bucket=*/0, {}));
        batches.push_back(std::move(batch));
    }
    ASSERT_OK(helper->WriteAndCommit(std::move(batches), /*commit_identifier=*/0,
                                     /*expected_commit_messages=*/std::nullopt));

    auto equal = [](int32_t field_idx, const std::string& name, const std::string& value) {
        return PredicateBuilder::Equal(field_idx, name, FieldType::STRING,
                                       Literal(FieldType::STRING, value.data(), value.size()));
    };
    auto check = [&](const std::shared_ptr<Predicate>& predicate, bool rule_based_pruning,
                     size_t expected_split_count, const std::string& expected_data) {
        SCOPED_TRACE(expected_data);
        auto read_options = options;
        read_options["range-partition.rule-based-pruning.enabled"] =
            rule_based_pruning ? "true" : "false";
        std::string table_path = PathUtil::JoinPath(test_dir_, "foo.db/bar");
        ScanContextBuilder scan_context_builder(table_path);
        scan_context_builder.SetOptions(read_options).SetPredicate(predicate);
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<ScanContext> scan_context,
                             scan_context_builder.Finish());
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<TableScan> table_scan,
                             TableScan::Create(std::move(scan_context)));
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<Plan> plan, table_scan->CreatePlan());
        ASSERT_EQ(plan->Splits().size(), expected_split_count);

        ReadContextBuilder read_context_builder(table_path);
        read_context_builder.SetOptions(read_options)
            .SetPredicate(predicate)
            .EnablePredicateFilter(true);
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<ReadContext> read_context,
                             read_context_builder.Finish());
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<TableRead> table_read,
                             TableRead::Create(std::move(read_context)));
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<BatchReader> batch_reader,
                             table_read->CreateReader(plan->Splits()));
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::ChunkedArray> actual,
                             ReadResultCollector::CollectResult(std::move(batch_reader)));
        arrow::FieldVector result_fields = fields;
        result_fields.insert(result_fields.begin(), arrow::field("_VALUE_KIND", arrow::int8()));
        auto expected =
            arrow::ipc::internal::json::ArrayFromJSON(arrow::struct_(result_fields), expected_data)
                .ValueOrDie();
        ASSERT_TRUE(std::make_shared<arrow::ChunkedArray>(expected)->Equals(actual))
            << actual->ToString();
    };
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> predicate,
                         PredicateBuilder::And({equal(0, "event", "x"), equal(1, "dt", "d1")}));
    check(predicate, /*rule_based_pruning=*/true, /*expected_split_count=*/1,
          R"([[0, "x", "d1", 5]])");
    // "b" is within the file statistics of the partitions "~b" and "~", but only "~b" can hold it.
    check(equal(0, "event", "b"), /*rule_based_pruning=*/true, /*expected_split_count=*/1,
          R"([[0, "b", "d1", 2]])");
    // Avro files have no statistics to skip the partition "~c".
    check(equal(0, "event", "b"), /*rule_based_pruning=*/false,
          /*expected_split_count=*/file_format == "avro" ? 3 : 2, R"([[0, "b", "d1", 2]])");
}

TEST_P(WriteAndReadInteTest, TestOrcDictionaryStringExceedsOffsetLimit) {
    auto [file_format, file_system] = GetParam();
    if (file_format != "orc" || file_system != "local") {
        GTEST_SKIP() << "Requires ORC on the local file system";
    }
    constexpr int32_t kRowCount = 2048;
    constexpr int32_t kSmallBatchSize = 8;
    const std::string value(1024 * 1024, 'x');
    arrow::FieldVector fields = {arrow::field("value", arrow::utf8())};
    std::map<std::string, std::string> options = {
        {Options::FILE_FORMAT, file_format},
        {Options::FILE_SYSTEM, file_system},
        {Options::BUCKET, "-1"},
        {Options::TARGET_FILE_SIZE, "4 gb"},
        {"orc.dictionary-key-size-threshold", "1"},
        {"orc.read.enable-lazy-decoding", "false"},
    };
    ASSERT_OK_AND_ASSIGN(auto helper,
                         TestHelper::Create(test_dir_, arrow::schema(fields), /*partition_keys=*/{},
                                            /*primary_keys=*/{}, options,
                                            /*is_streaming_mode=*/false));

    // Reuse a small Arrow batch: the ORC dictionary stores just one 1 MiB value,
    // but decoding all 2048 rows in one read batch would require 2 GiB of string data.
    arrow::StringBuilder builder;
    for (int32_t i = 0; i < kSmallBatchSize; ++i) {
        ASSERT_TRUE(builder.Append(value).ok());
    }
    std::shared_ptr<arrow::Array> values;
    ASSERT_TRUE(builder.Finish(&values).ok());
    auto array_result = arrow::StructArray::Make({values}, fields);
    ASSERT_TRUE(array_result.ok()) << array_result.status().ToString();
    auto array = array_result.ValueOrDie();
    std::vector<std::unique_ptr<RecordBatch>> batches;
    for (int32_t i = 0; i < kRowCount; i += kSmallBatchSize) {
        ArrowArray c_array;
        ASSERT_TRUE(arrow::ExportArray(*array, &c_array).ok());
        RecordBatchBuilder batch_builder(&c_array);
        ASSERT_OK_AND_ASSIGN(auto batch, batch_builder.SetBucket(0).Finish());
        batches.push_back(std::move(batch));
    }
    ASSERT_OK(helper->WriteAndCommit(std::move(batches), /*commit_identifier=*/0,
                                     /*expected_commit_messages=*/std::nullopt));
    ASSERT_OK_AND_ASSIGN(auto splits,
                         helper->NewScan(StartupMode::LatestFull(), /*snapshot_id=*/std::nullopt));
    ASSERT_EQ(splits.size(), 1);

    auto create_reader = [&](int32_t batch_size) -> Result<std::unique_ptr<BatchReader>> {
        ReadContextBuilder read_context_builder(helper->TablePath());
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<ReadContext> read_context,
                               read_context_builder.SetOptions(options)
                                   .AddOption(Options::READ_BATCH_SIZE, std::to_string(batch_size))
                                   .SetReadFieldNames({"value"})
                                   .Finish());
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<TableRead> table_read,
                               TableRead::Create(std::move(read_context)));
        return table_read->CreateReader(splits);
    };
    ASSERT_OK_AND_ASSIGN(auto reader, create_reader(kRowCount));
    ASSERT_NOK_WITH_MSG(reader->NextBatch(), "total length is out-of-bounds");
    reader.reset();

    // The same committed table remains readable with batches below the offset limit.
    ASSERT_OK_AND_ASSIGN(reader, create_reader(kSmallBatchSize));
    int64_t rows_read = 0;
    while (true) {
        ASSERT_OK_AND_ASSIGN(auto batch, reader->NextBatch());
        if (BatchReader::IsEofBatch(batch)) {
            break;
        }
        auto import_result = arrow::ImportArray(batch.first.get(), batch.second.get());
        ASSERT_TRUE(import_result.ok()) << import_result.status().ToString();
        auto result = import_result.ValueOrDie();
        ASSERT_TRUE(result->ValidateFull().ok());
        auto struct_array = checked_pointer_cast<arrow::StructArray>(result);
        auto strings =
            checked_pointer_cast<arrow::StringArray>(struct_array->GetFieldByName("value"));
        ASSERT_EQ(strings->length(), kSmallBatchSize);
        ASSERT_EQ(strings->null_count(), 0);
        for (int64_t i = 0; i < strings->length(); ++i) {
            ASSERT_EQ(strings->GetView(i), value);
        }
        rows_read += strings->length();
    }
    ASSERT_EQ(rows_read, kRowCount);
}

TEST_P(WriteAndReadInteTest, TestGeospatialProjectionRenameAndNullPredicates) {
    auto [file_format, file_system] = GetParam();
    if (file_format != "parquet") {
        GTEST_SKIP();
    }
    ASSERT_OK_AND_ASSIGN(auto geom, GeospatialType::GeometryField("shape", "EPSG:3857"));
    ASSERT_OK_AND_ASSIGN(auto geog, GeospatialType::GeographyField("pos", "EPSG:4326", "karney"));
    ASSERT_OK_AND_ASSIGN(auto a_field, GeospatialType::GeometryField("a", "EPSG:3857"));
    ASSERT_OK_AND_ASSIGN(auto b_field, GeospatialType::GeometryField("b", "EPSG:3857"));
    auto nested = arrow::field("nested", arrow::struct_({a_field, b_field}));
    auto fields = arrow::FieldVector{arrow::field("id", arrow::int32()), geom, geog, nested};
    std::map<std::string, std::string> options = {{Options::FILE_FORMAT, file_format},
                                                  {Options::FILE_SYSTEM, file_system},
                                                  {Options::BUCKET, "-1"}};
    if (file_system == "jindo") {
        options = AddOptionsForJindo(options);
    }
    ASSERT_OK_AND_ASSIGN(
        auto helper, TestHelper::Create(test_dir_, arrow::schema(fields), {}, {}, options, false));

    arrow::Int32Builder id_builder;
    arrow::BinaryBuilder shape_builder;
    arrow::BinaryBuilder pos_builder;
    arrow::BinaryBuilder a_builder;
    arrow::BinaryBuilder b_builder;
    ASSERT_TRUE(id_builder.AppendValues({0, 1}).ok());
    ASSERT_TRUE(shape_builder.Append(kPoint12Wkb).ok());
    ASSERT_TRUE(shape_builder.AppendNull().ok());
    ASSERT_TRUE(pos_builder.Append(kPoint34Wkb).ok());
    ASSERT_TRUE(pos_builder.Append(kPoint12Wkb).ok());
    ASSERT_TRUE(a_builder.Append(kPoint12Wkb).ok());
    ASSERT_TRUE(a_builder.AppendNull().ok());
    ASSERT_TRUE(b_builder.Append(kPoint34Wkb).ok());
    ASSERT_TRUE(b_builder.AppendNull().ok());
    std::shared_ptr<arrow::Array> id_arr, shape_arr, pos_arr, a_arr, b_arr;
    ASSERT_TRUE(id_builder.Finish(&id_arr).ok());
    ASSERT_TRUE(shape_builder.Finish(&shape_arr).ok());
    ASSERT_TRUE(pos_builder.Finish(&pos_arr).ok());
    ASSERT_TRUE(a_builder.Finish(&a_arr).ok());
    ASSERT_TRUE(b_builder.Finish(&b_arr).ok());
    auto nested_arr = arrow::StructArray::Make({a_arr, b_arr}, {a_field, b_field}).ValueOrDie();
    auto struct_arr =
        arrow::StructArray::Make({id_arr, shape_arr, pos_arr, nested_arr}, fields).ValueOrDie();
    ::ArrowArray c_array;
    ASSERT_TRUE(arrow::ExportArray(*struct_arr, &c_array).ok());
    RecordBatchBuilder batch_builder(&c_array);
    ASSERT_OK_AND_ASSIGN(auto batch, batch_builder.SetBucket(0).Finish());
    ASSERT_OK(helper->WriteAndCommit(std::move(batch), 0, std::nullopt));
    ASSERT_OK_AND_ASSIGN(auto splits,
                         helper->NewScan(StartupMode::LatestFull(), std::nullopt, false));
    const auto path = PathUtil::JoinPath(test_dir_, "foo.db/bar");

    for (bool is_null : {false, true}) {
        auto predicate = is_null ? PredicateBuilder::IsNull(1, "shape", FieldType::GEOMETRY)
                                 : PredicateBuilder::IsNotNull(1, "shape", FieldType::GEOMETRY);
        ReadContextBuilder builder(path);
        builder.SetOptions(options)
            .SetReadFieldNames({"nested", "shape", "pos", "id"})
            .SetPredicate(predicate)
            .EnablePredicateFilter(true);
        ASSERT_OK_AND_ASSIGN(auto context, builder.Finish());
        ASSERT_OK_AND_ASSIGN(auto read, TableRead::Create(std::move(context)));
        ASSERT_OK_AND_ASSIGN(auto reader, read->CreateReader(splits));
        ASSERT_OK_AND_ASSIGN(auto result,
                             ReadResultCollector::CollectResult(std::move(reader), true));
        ASSERT_EQ(result->length(), 1);
        ASSERT_EQ(result->num_chunks(), 1);
        auto row = checked_pointer_cast<arrow::StructArray>(result->chunk(0));
        ASSERT_EQ(row->num_fields(), 5);
        ASSERT_TRUE(GeospatialType::HasSameGeospatialMetadata(*row->type()->field(1), *nested));
        ASSERT_TRUE(GeospatialType::HasSameGeospatialMetadata(*row->type()->field(2), *geom));
        ASSERT_TRUE(GeospatialType::HasSameGeospatialMetadata(*row->type()->field(3), *geog));
        ASSERT_EQ(checked_pointer_cast<arrow::Int32Array>(row->field(4))->Value(0),
                  is_null ? 1 : 0);
        auto nested_out = checked_pointer_cast<arrow::StructArray>(row->field(1));
        ASSERT_EQ(row->field(2)->IsNull(0), is_null);
        ASSERT_EQ(nested_out->field(0)->IsNull(0), is_null);
        ASSERT_EQ(nested_out->field(1)->IsNull(0), is_null);
        if (!is_null) {
            ASSERT_EQ(checked_pointer_cast<arrow::BinaryArray>(row->field(2))->GetView(0),
                      kPoint12Wkb);
            ASSERT_EQ(checked_pointer_cast<arrow::BinaryArray>(nested_out->field(0))->GetView(0),
                      kPoint12Wkb);
            ASSERT_EQ(checked_pointer_cast<arrow::BinaryArray>(nested_out->field(1))->GetView(0),
                      kPoint34Wkb);
        }
        ASSERT_EQ(checked_pointer_cast<arrow::BinaryArray>(row->field(3))->GetView(0),
                  is_null ? kPoint12Wkb : kPoint34Wkb);

        ReadContextBuilder non_projected_builder(path);
        non_projected_builder.SetOptions(options)
            .SetReadFieldNames({"id"})
            .SetPredicate(predicate)
            .EnablePredicateFilter(true);
        ASSERT_OK_AND_ASSIGN(auto np_context, non_projected_builder.Finish());
        ASSERT_OK_AND_ASSIGN(auto np_read, TableRead::Create(std::move(np_context)));
        ASSERT_OK_AND_ASSIGN(auto np_reader, np_read->CreateReader(splits));
        ASSERT_OK_AND_ASSIGN(auto np_result,
                             ReadResultCollector::CollectResult(std::move(np_reader), true));
        ASSERT_EQ(np_result->length(), 1);
        auto np_row = checked_pointer_cast<arrow::StructArray>(np_result->chunk(0));
        ASSERT_EQ(np_row->num_fields(), 2);
        ASSERT_EQ(checked_pointer_cast<arrow::Int32Array>(np_row->field(1))->Value(0),
                  is_null ? 1 : 0);
    }

    auto reordered_nested = arrow::field("nested", arrow::struct_({b_field, a_field}));
    auto nested_read_schema = arrow::schema({arrow::field("id", arrow::int32()), reordered_nested});
    auto c_nested_schema = std::make_unique<ArrowSchema>();
    ASSERT_TRUE(arrow::ExportSchema(*nested_read_schema, c_nested_schema.get()).ok());
    ReadContextBuilder nested_read_builder(path);
    nested_read_builder.SetOptions(options).SetReadSchema(std::move(c_nested_schema));
    ASSERT_OK_AND_ASSIGN(auto nested_ctx, nested_read_builder.Finish());
    ASSERT_OK_AND_ASSIGN(auto nested_read, TableRead::Create(std::move(nested_ctx)));
    ASSERT_OK_AND_ASSIGN(auto nested_reader, nested_read->CreateReader(splits));
    ASSERT_OK_AND_ASSIGN(auto nested_result,
                         ReadResultCollector::CollectResult(std::move(nested_reader), true));
    ASSERT_EQ(nested_result->length(), 2);
    auto nested_chunk = checked_pointer_cast<arrow::StructArray>(
        arrow::Concatenate(nested_result->chunks()).ValueOrDie());
    auto out_nested =
        checked_pointer_cast<arrow::StructArray>(nested_chunk->GetFieldByName("nested"));
    ASSERT_EQ(out_nested->num_fields(), 2);
    ASSERT_EQ(out_nested->type()->field(0)->name(), "b");
    ASSERT_EQ(out_nested->type()->field(1)->name(), "a");
    ASSERT_TRUE(GeospatialType::HasSameGeospatialMetadata(*out_nested->type()->field(0), *b_field));
    ASSERT_TRUE(GeospatialType::HasSameGeospatialMetadata(*out_nested->type()->field(1), *a_field));
    auto out_b = checked_pointer_cast<arrow::BinaryArray>(out_nested->field(0));
    auto out_a = checked_pointer_cast<arrow::BinaryArray>(out_nested->field(1));
    ASSERT_EQ(out_b->GetView(0), kPoint34Wkb);
    ASSERT_EQ(out_a->GetView(0), kPoint12Wkb);
    ASSERT_TRUE(out_b->IsNull(1));
    ASSERT_TRUE(out_a->IsNull(1));

    SchemaManager schema_manager(dir_->GetFileSystem(), path);
    ASSERT_OK_AND_ASSIGN(auto latest_schema, schema_manager.Latest());
    ASSERT_TRUE(latest_schema.has_value());
    std::vector<DataField> renamed_fields = latest_schema.value()->Fields();
    auto geom_v1 = geom->WithName("renamed_shape");
    auto geog_v1 = geog->WithName("renamed_pos");
    renamed_fields[1] = DataField(renamed_fields[1].Id(),
                                  renamed_fields[1].ArrowField()->WithName("renamed_shape"));
    renamed_fields[2] =
        DataField(renamed_fields[2].Id(), renamed_fields[2].ArrowField()->WithName("renamed_pos"));
    ASSERT_OK(WriteNextSchema(renamed_fields, latest_schema.value()->HighestFieldId(), options));
    helper.reset();
    ASSERT_OK_AND_ASSIGN(helper, TestHelper::Create(path, options, false));
    ASSERT_OK_AND_ASSIGN(auto renamed_splits,
                         helper->NewScan(StartupMode::LatestFull(), std::nullopt, false));
    ReadContextBuilder rename_read_builder(path);
    rename_read_builder.SetOptions(options).SetReadFieldNames(
        {"id", "renamed_shape", "renamed_pos"});
    ASSERT_OK_AND_ASSIGN(auto rename_ctx, rename_read_builder.Finish());
    ASSERT_OK_AND_ASSIGN(auto rename_read, TableRead::Create(std::move(rename_ctx)));
    ASSERT_OK_AND_ASSIGN(auto rename_reader, rename_read->CreateReader(renamed_splits));
    ASSERT_OK_AND_ASSIGN(auto rename_result,
                         ReadResultCollector::CollectResult(std::move(rename_reader), true));
    ASSERT_EQ(rename_result->length(), 2);
    auto rename_chunk = checked_pointer_cast<arrow::StructArray>(
        arrow::Concatenate(rename_result->chunks()).ValueOrDie());
    auto out_geom_field = rename_chunk->struct_type()->GetFieldByName("renamed_shape");
    auto out_geog_field = rename_chunk->struct_type()->GetFieldByName("renamed_pos");
    ASSERT_TRUE(out_geom_field);
    ASSERT_TRUE(out_geog_field);
    ASSERT_TRUE(GeospatialType::HasSameGeospatialMetadata(*out_geom_field, *geom_v1));
    ASSERT_TRUE(GeospatialType::HasSameGeospatialMetadata(*out_geog_field, *geog_v1));
    auto out_geom =
        checked_pointer_cast<arrow::BinaryArray>(rename_chunk->GetFieldByName("renamed_shape"));
    auto out_geog =
        checked_pointer_cast<arrow::BinaryArray>(rename_chunk->GetFieldByName("renamed_pos"));
    ASSERT_EQ(out_geom->GetView(0), kPoint12Wkb);
    ASSERT_TRUE(out_geom->IsNull(1));
    ASSERT_EQ(out_geog->GetView(0), kPoint34Wkb);
    ASSERT_EQ(out_geog->GetView(1), kPoint12Wkb);

    options[Options::FILE_FORMAT_PER_LEVEL] = "0:parquet,1:orc";
    ReadContextBuilder builder(path);
    builder.SetOptions(options);
    ASSERT_OK_AND_ASSIGN(auto context, builder.Finish());
    ASSERT_NOK_WITH_MSG(TableRead::Create(std::move(context)), "GEOMETRY/GEOGRAPHY");
}

TEST_P(WriteAndReadInteTest, TestGeospatialPrimaryKeyTableAndSystemTables) {
    auto [file_format, file_system] = GetParam();
    if (file_format != "parquet") {
        GTEST_SKIP();
    }

    ASSERT_OK_AND_ASSIGN(auto geog,
                         GeospatialType::GeographyField("position", "EPSG:4326", "karney"));
    auto fields = arrow::FieldVector{arrow::field("pk", arrow::int32(), false), geog};
    std::map<std::string, std::string> options = {{Options::FILE_FORMAT, file_format},
                                                  {Options::FILE_SYSTEM, file_system},
                                                  {Options::BUCKET, "1"}};
    if (file_system == "jindo") {
        options = AddOptionsForJindo(options);
    }
    ASSERT_OK_AND_ASSIGN(auto helper, TestHelper::Create(test_dir_, arrow::schema(fields), {},
                                                         {"pk"}, options, true));

    auto make_batch = [&](const std::vector<int32_t>& pks,
                          const std::vector<std::optional<std::string_view>>& values,
                          const std::vector<RecordBatch::RowKind>& row_kinds)
        -> Result<std::unique_ptr<RecordBatch>> {
        arrow::Int32Builder pk_builder;
        arrow::BinaryBuilder geog_builder;
        for (size_t i = 0; i < pks.size(); ++i) {
            PAIMON_RETURN_NOT_OK_FROM_ARROW(pk_builder.Append(pks[i]));
            if (values[i]) {
                PAIMON_RETURN_NOT_OK_FROM_ARROW(geog_builder.Append(*values[i]));
            } else {
                PAIMON_RETURN_NOT_OK_FROM_ARROW(geog_builder.AppendNull());
            }
        }
        std::shared_ptr<arrow::Array> pk_array;
        std::shared_ptr<arrow::Array> geog_array;
        PAIMON_RETURN_NOT_OK_FROM_ARROW(pk_builder.Finish(&pk_array));
        PAIMON_RETURN_NOT_OK_FROM_ARROW(geog_builder.Finish(&geog_array));
        PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(std::shared_ptr<arrow::StructArray> struct_array,
                                          arrow::StructArray::Make({pk_array, geog_array}, fields));
        ::ArrowArray c_array;
        PAIMON_RETURN_NOT_OK_FROM_ARROW(arrow::ExportArray(*struct_array, &c_array));
        RecordBatchBuilder batch_builder(&c_array);
        return batch_builder.SetBucket(0).SetRowKinds(row_kinds).Finish();
    };

    ASSERT_OK_AND_ASSIGN(auto batch0,
                         make_batch({1, 2, 3}, {kPoint12Wkb, kPoint34Wkb, std::nullopt}, {}));
    ASSERT_OK(helper->WriteAndCommit(std::move(batch0), 0, std::nullopt));

    ASSERT_OK_AND_ASSIGN(auto batch1,
                         make_batch({1, 2}, {kPoint34Wkb, kPoint34Wkb},
                                    {RecordBatch::RowKind::INSERT, RecordBatch::RowKind::DELETE}));
    ASSERT_OK(helper->WriteAndCommit(std::move(batch1), 1, std::nullopt));

    const auto path = PathUtil::JoinPath(test_dir_, "foo.db/bar");
    ASSERT_OK_AND_ASSIGN(auto splits,
                         helper->NewScan(StartupMode::LatestFull(), std::nullopt, false));
    ReadContextBuilder read_builder(path);
    read_builder.SetOptions(options);
    ASSERT_OK_AND_ASSIGN(auto read_ctx, read_builder.Finish());
    ASSERT_OK_AND_ASSIGN(auto table_read, TableRead::Create(std::move(read_ctx)));
    ASSERT_OK_AND_ASSIGN(auto reader, table_read->CreateReader(splits));
    ASSERT_OK_AND_ASSIGN(auto result, ReadResultCollector::CollectResult(std::move(reader), true));
    ASSERT_EQ(result->length(), 2);
    auto combined =
        checked_pointer_cast<arrow::StructArray>(arrow::Concatenate(result->chunks()).ValueOrDie());
    auto pos_field = combined->struct_type()->GetFieldByName("position");
    ASSERT_TRUE(pos_field);
    ASSERT_TRUE(GeospatialType::HasSameGeospatialMetadata(*pos_field, *geog));
    auto pk_col = checked_pointer_cast<arrow::Int32Array>(combined->GetFieldByName("pk"));
    auto pos_col = checked_pointer_cast<arrow::BinaryArray>(combined->GetFieldByName("position"));
    ASSERT_EQ(pk_col->Value(0), 1);
    ASSERT_FALSE(pos_col->IsNull(0));
    ASSERT_EQ(pos_col->GetView(0), kPoint34Wkb);
    ASSERT_EQ(pk_col->Value(1), 3);
    ASSERT_TRUE(pos_col->IsNull(1));

    for (const std::string suffix : {"$audit_log", "$binlog"}) {
        SCOPED_TRACE(suffix);
        std::string sys_path = path + suffix;
        ScanContextBuilder sys_scan_builder(sys_path);
        sys_scan_builder.SetOptions(options);
        ASSERT_OK_AND_ASSIGN(auto sys_scan_ctx, sys_scan_builder.Finish());
        ASSERT_OK_AND_ASSIGN(auto sys_scan, TableScan::Create(std::move(sys_scan_ctx)));
        ASSERT_OK_AND_ASSIGN(auto sys_plan, sys_scan->CreatePlan());

        ReadContextBuilder sys_read_builder(sys_path);
        sys_read_builder.SetOptions(options);
        ASSERT_OK_AND_ASSIGN(auto sys_read_ctx, sys_read_builder.Finish());
        ASSERT_OK_AND_ASSIGN(auto sys_read, TableRead::Create(std::move(sys_read_ctx)));
        ASSERT_OK_AND_ASSIGN(auto sys_reader, sys_read->CreateReader(sys_plan->Splits()));
        ASSERT_OK_AND_ASSIGN(auto sys_result,
                             ReadResultCollector::CollectResult(std::move(sys_reader), true));
        ASSERT_EQ(sys_result->length(), 3);
        auto sys_chunk = checked_pointer_cast<arrow::StructArray>(
            arrow::Concatenate(sys_result->chunks()).ValueOrDie());
        auto sys_rowkind =
            checked_pointer_cast<arrow::StringArray>(sys_chunk->GetFieldByName("rowkind"));
        ASSERT_EQ(sys_rowkind->GetView(0), "+I");
        ASSERT_EQ(sys_rowkind->GetView(1), "-D");
        ASSERT_EQ(sys_rowkind->GetView(2), "+I");
        auto sys_pos_field = sys_chunk->struct_type()->GetFieldByName("position");
        ASSERT_TRUE(sys_pos_field);
        if (suffix == "$audit_log") {
            ASSERT_TRUE(GeospatialType::HasSameGeospatialMetadata(*sys_pos_field, *geog));
            auto sys_pos =
                checked_pointer_cast<arrow::BinaryArray>(sys_chunk->GetFieldByName("position"));
            ASSERT_EQ(sys_pos->GetView(0), kPoint34Wkb);
            ASSERT_EQ(sys_pos->GetView(1), kPoint34Wkb);
            ASSERT_TRUE(sys_pos->IsNull(2));
        } else {
            ASSERT_EQ(sys_pos_field->type()->id(), arrow::Type::LIST);
            auto list_type = checked_pointer_cast<arrow::ListType>(sys_pos_field->type());
            ASSERT_TRUE(
                GeospatialType::HasSameGeospatialMetadata(*list_type->value_field(), *geog));
            auto list_col =
                checked_pointer_cast<arrow::ListArray>(sys_chunk->GetFieldByName("position"));
            auto values = checked_pointer_cast<arrow::BinaryArray>(list_col->values());
            ASSERT_EQ(list_col->value_length(0), 1);
            ASSERT_EQ(values->GetView(list_col->value_offset(0)), kPoint34Wkb);
            ASSERT_EQ(list_col->value_length(1), 1);
            ASSERT_EQ(values->GetView(list_col->value_offset(1)), kPoint34Wkb);
            ASSERT_EQ(list_col->value_length(2), 1);
            ASSERT_TRUE(values->IsNull(list_col->value_offset(2)));
        }
    }
}

TEST_P(WriteAndReadInteTest, TestGeospatialMapSharedShreddingSelectedKeys) {
    auto [file_format, file_system] = GetParam();
    if (file_format != "parquet") {
        GTEST_SKIP();
    }

    ASSERT_OK_AND_ASSIGN(auto geog_value,
                         GeospatialType::GeographyField("value", "EPSG:4326", "karney"));
    auto map_type =
        std::make_shared<arrow::MapType>(arrow::field("key", arrow::utf8(), false), geog_value);
    auto map_field = arrow::field("locations", map_type);
    arrow::FieldVector fields = {arrow::field("id", arrow::int32()), map_field};
    std::map<std::string, std::string> options = {
        {Options::FILE_FORMAT, file_format},
        {Options::FILE_SYSTEM, file_system},
        {Options::BUCKET, "-1"},
        {"fields.locations.map.storage-layout", "shared-shredding"},
        {"fields.locations.map.shared-shredding.max-columns", "1"},
    };
    if (file_system == "jindo") {
        options = AddOptionsForJindo(options);
    }
    ASSERT_OK_AND_ASSIGN(
        auto helper, TestHelper::Create(test_dir_, arrow::schema(fields), {}, {}, options, false));

    arrow::Int32Builder id_builder;
    ASSERT_TRUE(id_builder.AppendValues({1, 2, 3}).ok());
    std::shared_ptr<arrow::Array> id_array;
    ASSERT_TRUE(id_builder.Finish(&id_array).ok());

    arrow::StringBuilder key_builder;
    arrow::BinaryBuilder val_builder;
    arrow::Int32Builder offsets_builder;
    ASSERT_TRUE(offsets_builder.Append(0).ok());
    ASSERT_TRUE(key_builder.Append("home").ok());
    ASSERT_TRUE(val_builder.Append(kPoint12Wkb).ok());
    ASSERT_TRUE(key_builder.Append("work").ok());
    ASSERT_TRUE(val_builder.Append(kPoint34Wkb).ok());
    ASSERT_TRUE(offsets_builder.Append(2).ok());
    ASSERT_TRUE(key_builder.Append("home").ok());
    ASSERT_TRUE(val_builder.Append(kPoint34Wkb).ok());
    ASSERT_TRUE(offsets_builder.Append(3).ok());
    ASSERT_TRUE(offsets_builder.Append(3).ok());

    std::shared_ptr<arrow::Array> keys_array;
    std::shared_ptr<arrow::Array> vals_array;
    std::shared_ptr<arrow::Array> offsets_array;
    ASSERT_TRUE(key_builder.Finish(&keys_array).ok());
    ASSERT_TRUE(val_builder.Finish(&vals_array).ok());
    ASSERT_TRUE(offsets_builder.Finish(&offsets_array).ok());
    arrow::BooleanBuilder validity_builder;
    ASSERT_TRUE(validity_builder.AppendValues(std::vector<uint8_t>{1, 1, 0}).ok());
    std::shared_ptr<arrow::Array> validity_array;
    ASSERT_TRUE(validity_builder.Finish(&validity_array).ok());
    auto map_array = std::make_shared<arrow::MapArray>(
        map_type, 3, offsets_array->data()->buffers[1], keys_array, vals_array,
        validity_array->data()->buffers[1], 1);
    auto struct_array = arrow::StructArray::Make({id_array, map_array}, fields).ValueOrDie();
    ::ArrowArray c_array;
    ASSERT_TRUE(arrow::ExportArray(*struct_array, &c_array).ok());
    RecordBatchBuilder batch_builder(&c_array);
    ASSERT_OK_AND_ASSIGN(auto batch, batch_builder.SetBucket(0).Finish());
    ASSERT_OK(helper->WriteAndCommit(std::move(batch), 0, std::nullopt));

    const auto path = PathUtil::JoinPath(test_dir_, "foo.db/bar");
    ASSERT_OK_AND_ASSIGN(auto splits,
                         helper->NewScan(StartupMode::LatestFull(), std::nullopt, false));

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::Field> access_field,
                         BuildMapSharedShreddingAccessField(map_field, {"work", "home"}));
    auto read_schema = arrow::schema({arrow::field("id", arrow::int32()), access_field});
    auto c_read_schema = std::make_unique<ArrowSchema>();
    ASSERT_TRUE(arrow::ExportSchema(*read_schema, c_read_schema.get()).ok());
    ReadContextBuilder access_read_builder(path);
    access_read_builder.SetOptions(options).SetReadSchema(std::move(c_read_schema));
    ASSERT_OK_AND_ASSIGN(auto access_ctx, access_read_builder.Finish());
    ASSERT_OK_AND_ASSIGN(auto access_read, TableRead::Create(std::move(access_ctx)));
    ASSERT_OK_AND_ASSIGN(auto access_reader, access_read->CreateReader(splits));
    ASSERT_OK_AND_ASSIGN(auto access_result,
                         ReadResultCollector::CollectResult(std::move(access_reader), true));
    auto access_chunk = checked_pointer_cast<arrow::StructArray>(
        arrow::Concatenate(access_result->chunks()).ValueOrDie());
    auto loc_struct =
        checked_pointer_cast<arrow::StructArray>(access_chunk->GetFieldByName("locations"));
    ASSERT_EQ(loc_struct->num_fields(), 2);
    ASSERT_EQ(loc_struct->type()->field(0)->name(), "work");
    ASSERT_EQ(loc_struct->type()->field(1)->name(), "home");
    ASSERT_TRUE(
        GeospatialType::HasSameGeospatialMetadata(*loc_struct->type()->field(0), *geog_value));
    ASSERT_TRUE(
        GeospatialType::HasSameGeospatialMetadata(*loc_struct->type()->field(1), *geog_value));
    auto work_col = checked_pointer_cast<arrow::BinaryArray>(loc_struct->field(0));
    auto home_col = checked_pointer_cast<arrow::BinaryArray>(loc_struct->field(1));
    ASSERT_EQ(work_col->GetView(0), kPoint34Wkb);
    ASSERT_EQ(home_col->GetView(0), kPoint12Wkb);
    ASSERT_TRUE(work_col->IsNull(1));
    ASSERT_EQ(home_col->GetView(1), kPoint34Wkb);
    ASSERT_TRUE(loc_struct->IsNull(2));

    auto selected_meta = arrow::KeyValueMetadata::Make({DataField::MAP_SELECTED_KEYS}, {"work"});
    auto selected_map_schema =
        arrow::schema({arrow::field("id", arrow::int32()), map_field->WithMetadata(selected_meta)});
    auto c_selected_schema = std::make_unique<ArrowSchema>();
    ASSERT_TRUE(arrow::ExportSchema(*selected_map_schema, c_selected_schema.get()).ok());
    ReadContextBuilder map_read_builder(path);
    map_read_builder.SetOptions(options).SetReadSchema(std::move(c_selected_schema));
    ASSERT_OK_AND_ASSIGN(auto map_ctx, map_read_builder.Finish());
    ASSERT_OK_AND_ASSIGN(auto map_read, TableRead::Create(std::move(map_ctx)));
    ASSERT_OK_AND_ASSIGN(auto map_reader, map_read->CreateReader(splits));
    ASSERT_OK_AND_ASSIGN(auto map_result,
                         ReadResultCollector::CollectResult(std::move(map_reader), true));
    auto map_chunk = checked_pointer_cast<arrow::StructArray>(
        arrow::Concatenate(map_result->chunks()).ValueOrDie());
    auto out_map_field = map_chunk->struct_type()->GetFieldByName("locations");
    ASSERT_TRUE(out_map_field);
    ASSERT_EQ(out_map_field->type()->id(), arrow::Type::MAP);
    auto out_map_type = checked_pointer_cast<arrow::MapType>(out_map_field->type());
    ASSERT_TRUE(
        GeospatialType::HasSameGeospatialMetadata(*out_map_type->item_field(), *geog_value));
    auto out_map = checked_pointer_cast<arrow::MapArray>(map_chunk->GetFieldByName("locations"));
    ASSERT_EQ(out_map->value_length(0), 1);
    auto out_keys = checked_pointer_cast<arrow::StringArray>(out_map->keys());
    auto out_vals = checked_pointer_cast<arrow::BinaryArray>(out_map->items());
    ASSERT_EQ(out_keys->GetView(out_map->value_offset(0)), "work");
    ASSERT_EQ(out_vals->GetView(out_map->value_offset(0)), kPoint34Wkb);
    ASSERT_EQ(out_map->value_length(1), 0);
    ASSERT_TRUE(out_map->IsNull(2));
}

TEST_P(WriteAndReadInteTest, TestGeospatialReadJavaTable) {
    auto [file_format, file_system] = GetParam();
    if (file_format != "parquet" || file_system != "local") {
        GTEST_SKIP();
    }

    const std::string table_path =
        GetDataDir() + "/parquet/append_geospatial_java.db/append_geospatial_java";
    std::map<std::string, std::string> options = {{Options::FILE_SYSTEM, "local"}};

    ScanContextBuilder scan_builder(table_path);
    scan_builder.SetOptions(options);
    ASSERT_OK_AND_ASSIGN(auto scan_ctx, scan_builder.Finish());
    ASSERT_OK_AND_ASSIGN(auto table_scan, TableScan::Create(std::move(scan_ctx)));
    ASSERT_OK_AND_ASSIGN(auto plan, table_scan->CreatePlan());
    ASSERT_FALSE(plan->Splits().empty());

    ReadContextBuilder read_builder(table_path);
    read_builder.SetOptions(options);
    ASSERT_OK_AND_ASSIGN(auto read_ctx, read_builder.Finish());
    ASSERT_OK_AND_ASSIGN(auto table_read, TableRead::Create(std::move(read_ctx)));
    ASSERT_OK_AND_ASSIGN(auto reader, table_read->CreateReader(plan->Splits()));
    ASSERT_OK_AND_ASSIGN(auto result, ReadResultCollector::CollectResult(std::move(reader), true));
    ASSERT_EQ(result->length(), 3);

    ASSERT_OK_AND_ASSIGN(auto expected_geom, GeospatialType::GeometryField("geom", "EPSG:3857"));
    ASSERT_OK_AND_ASSIGN(auto expected_geog,
                         GeospatialType::GeographyField("geog", "OGC:CRS84", "karney"));
    ASSERT_OK_AND_ASSIGN(auto expected_elem, GeospatialType::GeometryField("item", "OGC:CRS84"));
    ASSERT_OK_AND_ASSIGN(auto expected_a, GeospatialType::GeometryField("a", "EPSG:4326"));
    ASSERT_OK_AND_ASSIGN(auto expected_b,
                         GeospatialType::GeographyField("b", "EPSG:4326", "vincenty"));

    auto chunk =
        checked_pointer_cast<arrow::StructArray>(arrow::Concatenate(result->chunks()).ValueOrDie());
    ASSERT_TRUE(GeospatialType::HasSameGeospatialMetadata(
        *chunk->struct_type()->GetFieldByName("geom"), *expected_geom));
    ASSERT_TRUE(GeospatialType::HasSameGeospatialMetadata(
        *chunk->struct_type()->GetFieldByName("geog"), *expected_geog));
    auto list_field = chunk->struct_type()->GetFieldByName("geometries");
    ASSERT_TRUE(list_field);
    ASSERT_EQ(list_field->type()->id(), arrow::Type::LIST);
    ASSERT_TRUE(GeospatialType::HasSameGeospatialMetadata(
        *checked_pointer_cast<arrow::ListType>(list_field->type())->value_field(), *expected_elem));
    auto nested_field = chunk->struct_type()->GetFieldByName("nested");
    ASSERT_TRUE(nested_field);
    auto nested_struct_type = checked_pointer_cast<arrow::StructType>(nested_field->type());
    ASSERT_TRUE(GeospatialType::HasSameGeospatialMetadata(*nested_struct_type->GetFieldByName("a"),
                                                          *expected_a));
    ASSERT_TRUE(GeospatialType::HasSameGeospatialMetadata(*nested_struct_type->GetFieldByName("b"),
                                                          *expected_b));

    auto id_col = checked_pointer_cast<arrow::Int32Array>(chunk->GetFieldByName("id"));
    auto geom_col = checked_pointer_cast<arrow::BinaryArray>(chunk->GetFieldByName("geom"));
    auto geog_col = checked_pointer_cast<arrow::BinaryArray>(chunk->GetFieldByName("geog"));
    auto list_col = checked_pointer_cast<arrow::ListArray>(chunk->GetFieldByName("geometries"));
    auto list_vals = checked_pointer_cast<arrow::BinaryArray>(list_col->values());
    auto nested_col = checked_pointer_cast<arrow::StructArray>(chunk->GetFieldByName("nested"));
    auto nested_a = checked_pointer_cast<arrow::BinaryArray>(nested_col->GetFieldByName("a"));
    auto nested_b = checked_pointer_cast<arrow::BinaryArray>(nested_col->GetFieldByName("b"));

    ASSERT_EQ(id_col->Value(0), 1);
    ASSERT_EQ(geom_col->GetView(0), kPoint12Wkb);
    ASSERT_EQ(geog_col->GetView(0), kPoint34Wkb);
    ASSERT_EQ(list_col->value_length(0), 3);
    int64_t off0 = list_col->value_offset(0);
    ASSERT_EQ(list_vals->GetView(off0), kPoint12Wkb);
    ASSERT_TRUE(list_vals->IsNull(off0 + 1));
    ASSERT_EQ(list_vals->GetView(off0 + 2), kPoint34Wkb);
    ASSERT_FALSE(nested_col->IsNull(0));
    ASSERT_EQ(nested_a->GetView(0), kPoint12Wkb);
    ASSERT_EQ(nested_b->GetView(0), kPoint34Wkb);

    ASSERT_EQ(id_col->Value(1), 2);
    ASSERT_TRUE(geom_col->IsNull(1));
    ASSERT_EQ(geog_col->GetView(1), kPoint12Wkb);
    ASSERT_FALSE(list_col->IsNull(1));
    ASSERT_EQ(list_col->value_length(1), 0);
    ASSERT_FALSE(nested_col->IsNull(1));
    ASSERT_TRUE(nested_a->IsNull(1));
    ASSERT_EQ(nested_b->GetView(1), kPoint12Wkb);

    ASSERT_EQ(id_col->Value(2), 3);
    ASSERT_EQ(geom_col->GetView(2), kPoint34Wkb);
    ASSERT_TRUE(geog_col->IsNull(2));
    ASSERT_TRUE(list_col->IsNull(2));
    ASSERT_TRUE(nested_col->IsNull(2));

    for (bool is_null : {true, false}) {
        auto predicate = is_null ? PredicateBuilder::IsNull(1, "geom", FieldType::GEOMETRY)
                                 : PredicateBuilder::IsNotNull(1, "geom", FieldType::GEOMETRY);
        ReadContextBuilder pred_read_builder(table_path);
        pred_read_builder.SetOptions(options)
            .SetReadFieldNames({"id", "geom"})
            .SetPredicate(predicate)
            .EnablePredicateFilter(true);
        ASSERT_OK_AND_ASSIGN(auto pred_ctx, pred_read_builder.Finish());
        ASSERT_OK_AND_ASSIGN(auto pred_read, TableRead::Create(std::move(pred_ctx)));
        ASSERT_OK_AND_ASSIGN(auto pred_reader, pred_read->CreateReader(plan->Splits()));
        ASSERT_OK_AND_ASSIGN(auto pred_result,
                             ReadResultCollector::CollectResult(std::move(pred_reader), true));
        auto pred_chunk = checked_pointer_cast<arrow::StructArray>(
            arrow::Concatenate(pred_result->chunks()).ValueOrDie());
        auto pred_id = checked_pointer_cast<arrow::Int32Array>(pred_chunk->GetFieldByName("id"));
        auto pred_geom =
            checked_pointer_cast<arrow::BinaryArray>(pred_chunk->GetFieldByName("geom"));
        if (is_null) {
            ASSERT_EQ(pred_result->length(), 1);
            ASSERT_EQ(pred_id->Value(0), 2);
            ASSERT_TRUE(pred_geom->IsNull(0));
        } else {
            ASSERT_EQ(pred_result->length(), 2);
            ASSERT_EQ(pred_id->Value(0), 1);
            ASSERT_EQ(pred_geom->GetView(0), kPoint12Wkb);
            ASSERT_EQ(pred_id->Value(1), 3);
            ASSERT_EQ(pred_geom->GetView(1), kPoint34Wkb);
        }
    }
}

TEST_P(WriteAndReadInteTest, TestAppendReadWithNestedPredicateAcrossBatches) {
    auto [file_format, file_system] = GetParam();
    arrow::FieldVector fields = {
        arrow::field("id", arrow::int32()), arrow::field("key", arrow::int64()),
        arrow::field("value", arrow::utf8()), arrow::field("payload", arrow::binary())};
    std::map<std::string, std::string> options = {
        {Options::FILE_FORMAT, file_format},
        {Options::FILE_SYSTEM, file_system},
        {Options::BUCKET, "-1"},
        {Options::TARGET_FILE_SIZE, "1048576"},
    };
    if (file_system == "jindo") {
        options = AddOptionsForJindo(options);
    }
    ASSERT_OK_AND_ASSIGN(auto helper,
                         TestHelper::Create(test_dir_, arrow::schema(fields), /*partition_keys=*/{},
                                            /*primary_keys=*/{}, options,
                                            /*is_streaming_mode=*/false));
    // For the read batch size of 4 configured below, consecutive groups of four
    // input rows have 0, 2, 4, 0, 2, and 4 matches for the AND predicate.
    // Input rows at positions 4 and 6 are identical and must both survive.
    const std::string data_json = R"([
        [0, 0, "a", "zero"], [1, null, "b", null],
        [2, 0, null, "two"], [3, 0, "c", "three"],
        [4, 1, "b", "keep"], [5, 0, "a", "drop"],
        [4, 1, "b", "keep"], [7, 1, null, "null"],
        [8, 1, "a", "eight"], [9, 1, "b", null],
        [10, 1, "a", "ten"], [11, 1, "b", "eleven"],
        [12, 0, "a", "twelve"], [13, 0, "b", "thirteen"],
        [14, null, "a", "fourteen"], [15, 1, "c", "fifteen"],
        [16, 1, "b", "sixteen"], [17, 0, "b", "seventeen"],
        [18, 1, "a", "eighteen"], [19, 1, null, "nineteen"],
        [20, 1, "a", "twenty"], [21, 1, "a", "twenty-one"],
        [22, 1, "b", "twenty-two"], [23, 1, "b", "twenty-three"]
    ])";
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RecordBatch> batch,
                         TestHelper::MakeRecordBatch(arrow::struct_(fields), data_json,
                                                     /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK(helper->WriteAndCommit(std::move(batch), /*commit_identifier=*/0,
                                     /*expected_commit_messages=*/std::nullopt));
    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<Split>> splits,
                         helper->NewScan(StartupMode::LatestFull(), /*snapshot_id=*/std::nullopt,
                                         /*is_streaming=*/false));
    ASSERT_FALSE(splits.empty());

    // Predicate indices refer to the projected read schema: payload, value, id, key.
    auto key = PredicateBuilder::Equal(3, "key", FieldType::BIGINT, Literal(int64_t{1}));
    auto a =
        PredicateBuilder::Equal(1, "value", FieldType::STRING, Literal(FieldType::STRING, "a", 1));
    auto b =
        PredicateBuilder::Equal(1, "value", FieldType::STRING, Literal(FieldType::STRING, "b", 1));
    ASSERT_OK_AND_ASSIGN(auto alternatives, PredicateBuilder::Or({a, b}));
    ASSERT_OK_AND_ASSIGN(auto conjunction, PredicateBuilder::And({key, alternatives}));
    ASSERT_OK_AND_ASSIGN(auto both, PredicateBuilder::And({key, a}));
    ASSERT_OK_AND_ASSIGN(auto disjunction, PredicateBuilder::Or({both, b}));
    const std::vector<std::pair<std::shared_ptr<Predicate>, std::vector<int64_t>>> cases = {
        {conjunction, {4, 6, 8, 9, 10, 11, 16, 18, 20, 21, 22, 23}},
        {disjunction, {1, 4, 6, 8, 9, 10, 11, 13, 16, 17, 18, 20, 21, 22, 23}},
    };

    // Build the oracle from written rows and explicit expected positions, independently
    // of predicate evaluation. Reordering both predicate columns also tests name binding.
    auto input = checked_pointer_cast<arrow::StructArray>(
        arrow::ipc::internal::json::ArrayFromJSON(arrow::struct_(fields), data_json).ValueOrDie());
    auto row_kinds = arrow::MakeArrayFromScalar(arrow::Int8Scalar(0), input->length()).ValueOrDie();
    auto projected =
        arrow::StructArray::Make(
            {row_kinds, input->field(3), input->field(2), input->field(0), input->field(1)},
            std::vector<std::string>{"_VALUE_KIND", "payload", "value", "id", "key"})
            .ValueOrDie();
    const auto unfiltered = std::make_shared<arrow::ChunkedArray>(projected);
    const std::string table_path = PathUtil::JoinPath(test_dir_, "foo.db/bar");
    for (const auto& [predicate, expected_positions] : cases) {
        SCOPED_TRACE(predicate->ToString());
        arrow::ArrayVector expected_rows;
        for (int64_t position : expected_positions) {
            expected_rows.push_back(projected->Slice(position, 1));
        }
        const auto filtered = std::make_shared<arrow::ChunkedArray>(expected_rows);
        for (int32_t batch_size : {1, 4, 7}) {
            SCOPED_TRACE(batch_size);
            for (bool enable_filter : {false, true}) {
                SCOPED_TRACE(enable_filter);
                ReadContextBuilder builder(table_path);
                builder.SetOptions(options)
                    .SetReadFieldNames({"payload", "value", "id", "key"})
                    .SetPredicate(predicate)
                    .EnablePredicateFilter(enable_filter)
                    .EnablePrefetch(false)
                    .EnableLateMaterializing(false)
                    .AddOption(Options::READ_BATCH_SIZE, std::to_string(batch_size));
                ASSERT_OK_AND_ASSIGN(auto context, builder.Finish());
                ASSERT_OK_AND_ASSIGN(auto table_read, TableRead::Create(std::move(context)));
                ASSERT_OK_AND_ASSIGN(auto reader, table_read->CreateReader(splits));
                ASSERT_OK_AND_ASSIGN(auto actual, ReadResultCollector::CollectResult(reader.get()));
                ASSERT_TRUE(actual);
                // The same predicate without precise filtering must retain all input rows,
                // proving that format pushdown did not remove the empty or partial batches.
                const auto& expected = enable_filter ? filtered : unfiltered;
                ASSERT_TRUE(expected->Equals(actual)) << actual->ToString();
                ASSERT_OK_AND_ASSIGN(auto eof, reader->NextBatch());
                ASSERT_TRUE(BatchReader::IsEofBatch(eof));
                reader->Close();
            }
        }
    }
}

TEST_P(WriteAndReadInteTest, TestAppendVector) {
    auto [file_format, file_system] = GetParam();
    if (file_format != "parquet" && file_format != "lance") {
        return;
    }

    auto vector_type =
        arrow::fixed_size_list(arrow::field("item", arrow::float32(), /*nullable=*/false), 3);
    arrow::FieldVector fields = {arrow::field("id", arrow::int32()),
                                 arrow::field("embedding", vector_type)};
    std::map<std::string, std::string> options = {
        {Options::FILE_FORMAT, file_format},
        {Options::TARGET_FILE_SIZE, "1024"},
        {Options::BUCKET, "-1"},
        {Options::FILE_SYSTEM, file_system},
    };
    if (file_system == "jindo") {
        options = AddOptionsForJindo(options);
    }
    ASSERT_OK_AND_ASSIGN(auto helper,
                         TestHelper::Create(test_dir_, arrow::schema(fields), /*partition_keys=*/{},
                                            /*primary_keys=*/{}, options,
                                            /*is_streaming_mode=*/false));
    const std::string data_json = R"([
        [1, [1.0, 2.0, 3.0]],
        [2, null],
        [3, [4.0, 5.0, 6.0]]
    ])";
    auto data =
        arrow::ipc::internal::json::ArrayFromJSON(arrow::struct_(fields), data_json).ValueOrDie();
    auto c_array = std::make_unique<ArrowArray>();
    ASSERT_TRUE(arrow::ExportArray(*data, c_array.get()).ok());
    RecordBatchBuilder batch_builder(c_array.get());
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RecordBatch> batch, batch_builder.SetBucket(0).Finish());
    ASSERT_OK_AND_ASSIGN(auto commit_messages,
                         helper->WriteAndCommit(std::move(batch), /*commit_identifier=*/0,
                                                /*expected_commit_messages=*/std::nullopt));
    (void)commit_messages;

    arrow::FieldVector result_fields = fields;
    result_fields.insert(result_fields.begin(), arrow::field("_VALUE_KIND", arrow::int8()));
    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<Split>> data_splits,
                         helper->NewScan(StartupMode::LatestFull(), /*snapshot_id=*/std::nullopt));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::ChunkedArray> actual,
                         helper->ReadResult(data_splits));
    const std::string expected_json = R"([
        [0, 1, [1.0, 2.0, 3.0]],
        [0, 2, null],
        [0, 3, [4.0, 5.0, 6.0]]
    ])";
    auto expected =
        arrow::ipc::internal::json::ArrayFromJSON(arrow::struct_(result_fields), expected_json)
            .ValueOrDie();
    ASSERT_TRUE(std::make_shared<arrow::ChunkedArray>(expected)->Equals(actual));
}

TEST_P(WriteAndReadInteTest, TestAppendNestedVector) {
    auto [file_format, file_system] = GetParam();
    if (file_format != "parquet") {
        return;
    }

    auto vector_type =
        arrow::fixed_size_list(arrow::field("item", arrow::float32(), /*nullable=*/false), 2);
    arrow::FieldVector fields = {
        arrow::field("id", arrow::int32()),
        arrow::field("payload", arrow::struct_({arrow::field("embedding", vector_type)})),
        arrow::field("history", arrow::list(vector_type)),
        arrow::field("by_name", arrow::map(arrow::utf8(), vector_type)),
    };
    std::map<std::string, std::string> options = {
        {Options::FILE_FORMAT, file_format},
        {Options::TARGET_FILE_SIZE, "1024"},
        {Options::BUCKET, "-1"},
        {Options::FILE_SYSTEM, file_system},
    };
    if (file_system == "jindo") {
        options = AddOptionsForJindo(options);
    }
    ASSERT_OK_AND_ASSIGN(auto helper,
                         TestHelper::Create(test_dir_, arrow::schema(fields), /*partition_keys=*/{},
                                            /*primary_keys=*/{}, options,
                                            /*is_streaming_mode=*/false));
    const std::string data_json = R"([
        [1, [[1.0, 2.0]], [[3.0, 4.0], null], [["a", [5.0, 6.0]], ["b", null]]],
        [2, [null], null, []],
        [3, null, [], [["c", [7.0, 8.0]]]]
    ])";
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RecordBatch> batch,
                         TestHelper::MakeRecordBatch(arrow::struct_(fields), data_json,
                                                     /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK(helper->WriteAndCommit(std::move(batch), /*commit_identifier=*/0,
                                     /*expected_commit_messages=*/std::nullopt));

    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<Split>> data_splits,
                         helper->NewScan(StartupMode::LatestFull(), /*snapshot_id=*/std::nullopt));
    arrow::FieldVector result_fields = fields;
    result_fields.insert(result_fields.begin(), arrow::field("_VALUE_KIND", arrow::int8()));
    const std::string expected_json = R"([
        [0, 1, [[1.0, 2.0]], [[3.0, 4.0], null], [["a", [5.0, 6.0]], ["b", null]]],
        [0, 2, [null], null, []],
        [0, 3, null, [], [["c", [7.0, 8.0]]]]
    ])";
    ASSERT_OK_AND_ASSIGN(bool success, helper->ReadAndCheckResult(arrow::struct_(result_fields),
                                                                  data_splits, expected_json));
    ASSERT_TRUE(success);
}

// Pushing a predicate down on a non-vector column must not disturb the VECTOR column, whose
// read schema differs from the type stored in the data file.
TEST_P(WriteAndReadInteTest, TestAppendVectorWithPredicate) {
    auto [file_format, file_system] = GetParam();
    if (file_format != "parquet") {
        return;
    }

    auto vector_type =
        arrow::fixed_size_list(arrow::field("item", arrow::float32(), /*nullable=*/false), 3);
    arrow::FieldVector fields = {arrow::field("id", arrow::int32()),
                                 arrow::field("embedding", vector_type)};
    std::map<std::string, std::string> options = {
        {Options::FILE_FORMAT, file_format},
        {Options::TARGET_FILE_SIZE, "1048576"},
        {Options::BUCKET, "-1"},
        {Options::FILE_SYSTEM, file_system},
        // One row per row group, so the predicate prunes row groups instead of rows.
        {"parquet.write.max-row-group-length", "1"},
    };
    if (file_system == "jindo") {
        options = AddOptionsForJindo(options);
    }
    ASSERT_OK_AND_ASSIGN(auto helper,
                         TestHelper::Create(test_dir_, arrow::schema(fields), /*partition_keys=*/{},
                                            /*primary_keys=*/{}, options,
                                            /*is_streaming_mode=*/false));
    std::string table_path = PathUtil::JoinPath(test_dir_, "foo.db/bar");
    const std::string data_json = R"([
        [1, [1.0, 2.0, 3.0]],
        [2, null],
        [3, [4.0, 5.0, 6.0]],
        [4, [7.0, 8.0, 9.0]]
    ])";
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RecordBatch> batch,
                         TestHelper::MakeRecordBatch(arrow::struct_(fields), data_json,
                                                     /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK(helper->WriteAndCommit(std::move(batch), /*commit_identifier=*/0,
                                     /*expected_commit_messages=*/std::nullopt));

    auto predicate = PredicateBuilder::GreaterThan(/*field_index=*/0, /*field_name=*/"id",
                                                   FieldType::INT, Literal(2));
    ScanContextBuilder scan_context_builder(table_path);
    scan_context_builder.SetOptions(options)
        .AddOption(Options::SCAN_MODE, StartupMode::LatestFull().ToString())
        .SetPredicate(predicate);
    ASSERT_OK_AND_ASSIGN(auto scan_context, scan_context_builder.Finish());
    ASSERT_OK_AND_ASSIGN(auto table_scan, TableScan::Create(std::move(scan_context)));
    ASSERT_OK_AND_ASSIGN(auto result_plan, table_scan->CreatePlan());
    ASSERT_FALSE(result_plan->Splits().empty());

    ReadContextBuilder read_context_builder(table_path);
    read_context_builder.SetOptions(options).SetPredicate(predicate);
    ASSERT_OK_AND_ASSIGN(auto read_context, read_context_builder.Finish());
    ASSERT_OK_AND_ASSIGN(auto table_read, TableRead::Create(std::move(read_context)));
    ASSERT_OK_AND_ASSIGN(auto batch_reader, table_read->CreateReader(result_plan->Splits()));
    ASSERT_OK_AND_ASSIGN(auto actual, ReadResultCollector::CollectResult(std::move(batch_reader)));

    arrow::FieldVector fields_with_row_kind = fields;
    fields_with_row_kind.insert(fields_with_row_kind.begin(),
                                arrow::field("_VALUE_KIND", arrow::int8()));
    auto expected = std::make_shared<arrow::ChunkedArray>(
        arrow::ipc::internal::json::ArrayFromJSON(arrow::struct_(fields_with_row_kind), R"([
        [0, 3, [4.0, 5.0, 6.0]],
        [0, 4, [7.0, 8.0, 9.0]]
    ])")
            .ValueOrDie());
    ASSERT_TRUE(expected->Equals(actual)) << actual->ToString();
}

// TODO(jinli.zjw): move to a single file for a file index inte test
TEST_P(WriteAndReadInteTest, TestAppendWithExternalBitmapAndRangeBitmapIndexes) {
    arrow::FieldVector fields = {arrow::field("name", arrow::utf8()),
                                 arrow::field("score", arrow::int32())};
    auto [file_format, file_system] = GetParam();
    std::map<std::string, std::string> options = {
        {Options::FILE_FORMAT, file_format},
        {Options::TARGET_FILE_SIZE, "1MB"},
        {Options::BUCKET, "-1"},
        {Options::FILE_SYSTEM, file_system},
        {"file-index.bitmap.columns", "name"},
        {"file-index.range-bitmap.columns", "score"},
        {"file-index.range-bitmap.score.chunk-size", "1KB"},
        {Options::FILE_INDEX_IN_MANIFEST_THRESHOLD, "1B"},
    };
    if (file_system == "jindo") {
        options = AddOptionsForJindo(options);
    }

    auto schema = arrow::schema(fields);
    ASSERT_OK_AND_ASSIGN(auto helper, TestHelper::Create(test_dir_, schema, /*partition_keys=*/{},
                                                         /*primary_keys=*/{}, options,
                                                         /*is_streaming_mode=*/false));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RecordBatch> batch,
                         TestHelper::MakeRecordBatch(arrow::struct_(fields), R"([
            ["Alice", 10],
            ["Bob", 20],
            ["Alice", 30],
            ["Lucy", 40]
        ])",
                                                     /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK(helper->WriteAndCommit(std::move(batch), /*commit_identifier=*/0,
                                     /*expected_commit_messages=*/std::nullopt));

    ASSERT_OK_AND_ASSIGN(auto data_files, CurrentDataFiles(options));
    ASSERT_EQ(1, data_files.size());
    const auto& [bucket_path, data_file] = data_files[0];
    ASSERT_FALSE(data_file->embedded_index);
    ASSERT_EQ(1, data_file->extra_files.size());
    ASSERT_TRUE(data_file->extra_files[0]);
    ASSERT_EQ(data_file->file_name + ".index", data_file->extra_files[0].value());
    std::string index_path = PathUtil::JoinPath(bucket_path, data_file->extra_files[0].value());
    ASSERT_OK_AND_ASSIGN(bool index_exists, dir_->GetFileSystem()->Exists(index_path));
    ASSERT_TRUE(index_exists);

    std::string indexed_name = "Alice";
    auto name_predicate = PredicateBuilder::Equal(
        /*field_index=*/0, /*field_name=*/"name", FieldType::STRING,
        Literal(FieldType::STRING, indexed_name.data(), indexed_name.size()));
    auto score_predicate = PredicateBuilder::GreaterThan(
        /*field_index=*/1, /*field_name=*/"score", FieldType::INT, Literal(20));
    ASSERT_OK_AND_ASSIGN(auto predicate, PredicateBuilder::And({name_predicate, score_predicate}));

    std::string table_path = PathUtil::JoinPath(test_dir_, "foo.db/bar");
    ScanContextBuilder scan_context_builder(table_path);
    scan_context_builder.SetOptions(options)
        .AddOption(Options::SCAN_MODE, StartupMode::LatestFull().ToString())
        .SetPredicate(predicate);
    ASSERT_OK_AND_ASSIGN(auto scan_context, scan_context_builder.Finish());
    ASSERT_OK_AND_ASSIGN(auto table_scan, TableScan::Create(std::move(scan_context)));
    ASSERT_OK_AND_ASSIGN(auto plan, table_scan->CreatePlan());
    ASSERT_EQ(1, plan->Splits().size());

    // Keep precise post-read filtering disabled. The exact result therefore verifies that the
    // bitmap and range-bitmap indexes produced by the write path are consumed by the read path.
    ReadContextBuilder read_context_builder(table_path);
    read_context_builder.SetOptions(options).SetPredicate(predicate);
    ASSERT_OK_AND_ASSIGN(auto read_context, read_context_builder.Finish());
    ASSERT_OK_AND_ASSIGN(auto table_read, TableRead::Create(std::move(read_context)));
    ASSERT_OK_AND_ASSIGN(auto batch_reader, table_read->CreateReader(plan->Splits()));
    ASSERT_OK_AND_ASSIGN(auto actual, ReadResultCollector::CollectResult(std::move(batch_reader)));

    arrow::FieldVector fields_with_row_kind = fields;
    fields_with_row_kind.insert(fields_with_row_kind.begin(),
                                arrow::field("_VALUE_KIND", arrow::int8()));
    auto expected_result = arrow::ipc::internal::json::ArrayFromJSON(
        arrow::struct_(fields_with_row_kind), R"([[0, "Alice", 30]])");
    ASSERT_TRUE(expected_result.ok()) << expected_result.status().ToString();
    auto expected = std::make_shared<arrow::ChunkedArray>(expected_result.ValueOrDie());
    ASSERT_TRUE(expected->Equals(actual)) << actual->ToString();
}

#ifdef PAIMON_ENABLE_LUMINA
TEST_P(WriteAndReadInteTest, TestLuminaSearchAfterRenameAcrossSchemaVersions) {
    auto [file_format, file_system] = GetParam();
    arrow::FieldVector fields = {arrow::field("id", arrow::int32()),
                                 arrow::field("embedding", arrow::list(arrow::float32()))};
    std::map<std::string, std::string> options = {
        {Options::FILE_FORMAT, file_format},
        {Options::FILE_SYSTEM, file_system},
        {Options::BUCKET, "-1"},
        {Options::TARGET_FILE_SIZE, "1MB"},
        {Options::FILE_INDEX_IN_MANIFEST_THRESHOLD, "1B"},
        {"file-index.lumina.columns", "embedding"},
        {"file-index.lumina.embedding.index.dimension", "2"},
        {"file-index.lumina.embedding.index.type", "bruteforce"},
        {"file-index.lumina.embedding.distance.metric", "l2"},
        {"file-index.lumina.embedding.encoding.type", "rawf32"},
        {Options::READ_BATCH_SIZE, "1"}};
    if (file_system == "jindo") {
        options = AddOptionsForJindo(options);
    }
    const std::string root = test_dir_;
    const std::string path = PathUtil::JoinPath(root, "foo.db/bar");
    ASSERT_OK_AND_ASSIGN(auto helper,
                         TestHelper::Create(root, arrow::schema(fields), {}, {}, options, false));
    ASSERT_OK_AND_ASSIGN(auto batch, TestHelper::MakeRecordBatch(arrow::struct_(fields),
                                                                 R"([
            [10, [2.0, 0.0]],
            [11, null],
            [12, [0.0, 0.0]],
            [13, [3.0, 0.0]],
            [14, [1.0, 0.0]]
        ])",
                                                                 {}, 0, {}));
    ASSERT_OK(helper->WriteAndCommit(std::move(batch), 0, std::nullopt));
    SchemaManager schemas(dir_->GetFileSystem(), path);
    ASSERT_OK_AND_ASSIGN(auto original_schema, schemas.ReadSchema(0));
    std::map<std::string, std::string> current_options;
    const std::string prefix = "file-index.lumina.embedding.";
    for (const auto& [key, value] : options) {
        if (StringUtils::StartsWith(key, prefix)) {
            current_options["file-index.lumina.vec." + key.substr(prefix.size())] = value;
        } else {
            current_options[key] = value;
        }
    }
    current_options["file-index.lumina.columns"] = "vec";
    // Reorder the table fields as well as renaming the indexed, unprojected field.
    const auto& vector_field = original_schema->Fields()[1];
    std::vector<DataField> current_fields = {
        DataField(vector_field.Id(), vector_field.ArrowField()->WithName("vec")),
        original_schema->Fields()[0]};
    ASSERT_OK(TestHelper::WriteNextSchema(dir_->GetFileSystem(), path, current_fields,
                                          original_schema->HighestFieldId(), current_options));
    helper.reset();
    ASSERT_OK_AND_ASSIGN(helper, TestHelper::Create(path, current_options, false));
    auto current_type = arrow::struct_(
        {arrow::field("vec", arrow::list(arrow::float32())), arrow::field("id", arrow::int32())});
    ASSERT_OK_AND_ASSIGN(batch, TestHelper::MakeRecordBatch(current_type, R"([
            [[1.0, 0.0], 20],
            [[4.0, 0.0], 21]
        ])",
                                                            {}, 0, {}));
    ASSERT_OK(helper->WriteAndCommit(std::move(batch), 1, std::nullopt));
    ASSERT_OK_AND_ASSIGN(auto splits,
                         helper->NewScan(StartupMode::LatestFull(), std::nullopt, false));
    bool saw_old_schema = false;
    bool saw_new_schema = false;
    for (const auto& split : splits) {
        auto data_split = std::dynamic_pointer_cast<DataSplitImpl>(split);
        ASSERT_TRUE(data_split);
        for (const auto& file : data_split->DataFiles()) {
            if (file->schema_id == 0) {
                saw_old_schema = true;
            } else if (file->schema_id == 1) {
                saw_new_schema = true;
            }
            ASSERT_FALSE(file->embedded_index);
        }
    }
    ASSERT_TRUE(saw_old_schema);
    ASSERT_TRUE(saw_new_schema);
    auto search = std::make_shared<VectorSearch>("vec", 3, std::vector<float>{0.0f, 0.0f}, nullptr,
                                                 nullptr, VectorSearch::DistanceType::EUCLIDEAN,
                                                 std::map<std::string, std::string>{});
    ReadContextBuilder builder(path);
    builder.SetOptions(current_options)
        .SetReadFieldNames({"id", "_vec_INDEX_SCORE"})
        .SetVectorSearch(search)
        .EnablePreciseFileIndexEvaluate(true);
    ASSERT_OK_AND_ASSIGN(auto context, builder.Finish());
    ASSERT_OK_AND_ASSIGN(auto read, TableRead::Create(std::move(context)));
    ASSERT_OK_AND_ASSIGN(auto reader, read->CreateReader(splits));
    ASSERT_OK_AND_ASSIGN(auto actual, ReadResultCollector::CollectResult(std::move(reader)));
    auto expected_type = arrow::struct_({arrow::field("_VALUE_KIND", arrow::int8()),
                                         arrow::field("id", arrow::int32()),
                                         arrow::field("_vec_INDEX_SCORE", arrow::float32())});
    ASSERT_TRUE(actual);
    ASSERT_TRUE(actual->type()->Equals(expected_type));
    auto expected = std::make_shared<arrow::ChunkedArray>(
        arrow::ipc::internal::json::ArrayFromJSON(expected_type, R"([
        [0, 12, 0.0],
        [0, 14, 1.0],
        [0, 20, 1.0]
    ])")
            .ValueOrDie());
    ASSERT_OK_AND_ASSIGN(actual, ReadResultCollector::SortArray(
                                     actual, arrow::schema({arrow::field("id", arrow::int32())})));
    ASSERT_TRUE(expected->Equals(actual)) << actual->ToString();
    ASSERT_EQ("vec", search->field_name);
    ASSERT_EQ("vec", current_options.at("file-index.lumina.columns"));
}

TEST_P(WriteAndReadInteTest, TestLuminaVectorIndexAfterCompaction) {
    auto [file_format, file_system] = GetParam();
    arrow::FieldVector fields = {arrow::field("id", arrow::int32()),
                                 arrow::field("embedding", arrow::list(arrow::float32()))};
    std::map<std::string, std::string> options = {
        {Options::FILE_FORMAT, file_format},
        {Options::FILE_SYSTEM, file_system},
        {Options::BUCKET, "1"},
        {Options::BUCKET_KEY, "id"},
        {Options::TARGET_FILE_SIZE, "1MB"},
        {Options::COMPACTION_MIN_FILE_NUM, "10"},
        {Options::FILE_INDEX_IN_MANIFEST_THRESHOLD, "1B"},
        {"file-index.lumina.columns", "embedding"},
        {"file-index.lumina.embedding.index.dimension", "2"},
        {"file-index.lumina.embedding.index.type", "bruteforce"},
        {"file-index.lumina.embedding.distance.metric", "l2"},
        {"file-index.lumina.embedding.encoding.type", "rawf32"},
        {Options::READ_BATCH_SIZE, "1"}};
    if (file_system == "jindo") {
        options = AddOptionsForJindo(options);
    }
    const std::string path = PathUtil::JoinPath(test_dir_, "foo.db/bar");
    ASSERT_OK_AND_ASSIGN(
        auto helper, TestHelper::Create(test_dir_, arrow::schema(fields), {}, {}, options, true));
    ASSERT_OK_AND_ASSIGN(auto first_batch, TestHelper::MakeRecordBatch(arrow::struct_(fields),
                                                                       R"([
        [10, [2.0, 0.0]],
        [11, null],
        [12, [0.0, 0.0]],
        [13, [3.0, 0.0]]
    ])",
                                                                       {}, 0, {}));
    ASSERT_OK(helper->WriteAndCommit(std::move(first_batch), 0, std::nullopt));
    ASSERT_OK_AND_ASSIGN(auto second_batch, TestHelper::MakeRecordBatch(arrow::struct_(fields),
                                                                        R"([
        [20, [1.0, 0.0]],
        [21, null],
        [22, [4.0, 0.0]],
        [23, [0.5, 0.0]]
    ])",
                                                                        {}, 0, {}));
    ASSERT_OK(helper->WriteAndCommit(std::move(second_batch), 1, std::nullopt));
    // Full compaction normally requires at least three append files.
    ASSERT_OK_AND_ASSIGN(auto third_batch, TestHelper::MakeRecordBatch(arrow::struct_(fields),
                                                                       R"([
        [30, [0.75, 0.0]],
        [31, null]
    ])",
                                                                       {}, 0, {}));
    ASSERT_OK(helper->WriteAndCommit(std::move(third_batch), 2, std::nullopt));
    ASSERT_OK_AND_ASSIGN(auto original_files, CurrentDataFiles(options));
    ASSERT_EQ(3, original_files.size());
    for (const auto& [bucket_path, file] : original_files) {
        ASSERT_FALSE(file->embedded_index);
        ASSERT_EQ(1, file->extra_files.size());
        ASSERT_TRUE(file->extra_files[0]);
        ASSERT_OK_AND_ASSIGN(bool index_exists, dir_->GetFileSystem()->Exists(PathUtil::JoinPath(
                                                    bucket_path, file->extra_files[0].value())));
        ASSERT_TRUE(index_exists);
    }
    auto expected_type = arrow::struct_({arrow::field("_VALUE_KIND", arrow::int8()),
                                         arrow::field("id", arrow::int32()),
                                         arrow::field("_embedding_INDEX_SCORE", arrow::float32())});
    auto read_search = [&](int32_t limit) -> Result<std::shared_ptr<arrow::ChunkedArray>> {
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<Plan> plan, InnerScan(options));
        auto search = std::make_shared<VectorSearch>(
            "embedding", limit, std::vector<float>{0.0f, 0.0f}, nullptr, nullptr,
            VectorSearch::DistanceType::EUCLIDEAN, std::map<std::string, std::string>{});
        ReadContextBuilder builder(path);
        builder.SetOptions(options)
            .SetReadFieldNames({"id", "_embedding_INDEX_SCORE"})
            .SetVectorSearch(search)
            .EnablePreciseFileIndexEvaluate(true);
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<ReadContext> context, builder.Finish());
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<TableRead> read,
                               TableRead::Create(std::move(context)));
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<BatchReader> reader,
                               read->CreateReader(plan->Splits()));
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::ChunkedArray> actual,
                               ReadResultCollector::CollectResult(std::move(reader)));
        return ReadResultCollector::SortArray(actual,
                                              arrow::schema({arrow::field("id", arrow::int32())}));
    };
    auto expected_all_result = arrow::ipc::internal::json::ArrayFromJSON(expected_type, R"([
        [0, 10, 4.0],
        [0, 12, 0.0],
        [0, 13, 9.0],
        [0, 20, 1.0],
        [0, 22, 16.0],
        [0, 23, 0.25],
        [0, 30, 0.5625]
    ])");
    ASSERT_TRUE(expected_all_result.ok()) << expected_all_result.status().ToString();
    auto expected_all = std::make_shared<arrow::ChunkedArray>(expected_all_result.ValueOrDie());
    ASSERT_OK_AND_ASSIGN(auto before_compaction, read_search(10));
    ASSERT_TRUE(expected_all->Equals(before_compaction)) << before_compaction->ToString();

    helper.reset();
    ASSERT_OK(CompactAndCommit(path, options, /*commit_identifier=*/3));
    ASSERT_OK_AND_ASSIGN(auto compacted_files, CurrentDataFiles(options));
    ASSERT_EQ(1, compacted_files.size());
    const auto& [bucket_path, compacted_file] = compacted_files[0];
    ASSERT_EQ(10, compacted_file->row_count);
    ASSERT_TRUE(compacted_file->file_source);
    ASSERT_EQ(FileSource::Compact(), compacted_file->file_source.value());
    for (const auto& original_file : original_files) {
        ASSERT_NE(original_file.second->file_name, compacted_file->file_name);
    }
    ASSERT_FALSE(compacted_file->embedded_index);
    ASSERT_EQ(1, compacted_file->extra_files.size());
    ASSERT_TRUE(compacted_file->extra_files[0]);
    ASSERT_EQ(compacted_file->file_name + ".index", compacted_file->extra_files[0].value());
    ASSERT_OK_AND_ASSIGN(bool index_exists,
                         dir_->GetFileSystem()->Exists(PathUtil::JoinPath(
                             bucket_path, compacted_file->extra_files[0].value())));
    ASSERT_TRUE(index_exists);

    ASSERT_OK_AND_ASSIGN(auto after_compaction, read_search(10));
    ASSERT_TRUE(expected_all->Equals(after_compaction)) << after_compaction->ToString();
    auto expected_topk_result = arrow::ipc::internal::json::ArrayFromJSON(expected_type, R"([
        [0, 12, 0.0],
        [0, 23, 0.25],
        [0, 30, 0.5625]
    ])");
    ASSERT_TRUE(expected_topk_result.ok()) << expected_topk_result.status().ToString();
    auto expected_topk = std::make_shared<arrow::ChunkedArray>(expected_topk_result.ValueOrDie());
    ASSERT_OK_AND_ASSIGN(auto topk, read_search(3));
    ASSERT_TRUE(expected_topk->Equals(topk)) << topk->ToString();
}

TEST_P(WriteAndReadInteTest, TestAppendWithLuminaVectorIndex) {
    auto [file_format, file_system] = GetParam();
    arrow::FieldVector fields = {arrow::field("id", arrow::int32()),
                                 arrow::field("embedding", arrow::list(arrow::float32()))};
    for (bool embedded : {false, true}) {
        SCOPED_TRACE(embedded ? "embedded index" : "external index");
        std::map<std::string, std::string> options = {
            {Options::FILE_FORMAT, file_format},
            {Options::FILE_SYSTEM, file_system},
            {Options::BUCKET, "-1"},
            {Options::TARGET_FILE_SIZE, "1MB"},
            {Options::FILE_INDEX_IN_MANIFEST_THRESHOLD, embedded ? "1MB" : "1B"},
            {"file-index.lumina.columns", "embedding"},
            {"file-index.lumina.embedding.index.dimension", "2"},
            {"file-index.lumina.embedding.index.type", "bruteforce"},
            {"file-index.lumina.embedding.distance.metric", "l2"},
            {"file-index.lumina.embedding.encoding.type", "rawf32"},
            {Options::READ_BATCH_SIZE, "1"},
        };
        if (file_system == "jindo") {
            options = AddOptionsForJindo(options);
        }
        std::string root = PathUtil::JoinPath(test_dir_, embedded ? "embedded" : "external");
        ASSERT_OK_AND_ASSIGN(
            std::unique_ptr<TestHelper> helper,
            TestHelper::Create(root, arrow::schema(fields), /*partition_keys=*/{},
                               /*primary_keys=*/{}, options, /*is_streaming_mode=*/false));
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<RecordBatch> batch,
                             TestHelper::MakeRecordBatch(arrow::struct_(fields), R"([
                [10, [2.0, 0.0]],
                [11, null],
                [12, [0.0, 0.0]],
                [13, [3.0, 0.0]],
                [14, [1.0, 0.0]]
            ])",
                                                         /*partition_map=*/{}, /*bucket=*/0, {}));
        ASSERT_OK(helper->WriteAndCommit(std::move(batch), /*commit_identifier=*/0,
                                         /*expected_commit_messages=*/std::nullopt));
        ASSERT_OK_AND_ASSIGN(
            std::vector<std::shared_ptr<Split>> splits,
            helper->NewScan(StartupMode::LatestFull(), /*snapshot_id=*/std::nullopt,
                            /*is_streaming=*/false));
        ASSERT_EQ(1, splits.size());
        auto split = std::dynamic_pointer_cast<DataSplitImpl>(splits[0]);
        ASSERT_TRUE(split);
        ASSERT_EQ(1, split->DataFiles().size());
        const auto& file = split->DataFiles()[0];
        EXPECT_EQ(embedded, file->embedded_index != nullptr);
        if (embedded) {
            EXPECT_TRUE(file->extra_files.empty());
        } else {
            ASSERT_EQ(1, file->extra_files.size());
            ASSERT_TRUE(file->extra_files[0]);
            EXPECT_EQ(file->file_name + ".index", file->extra_files[0].value());
        }

        auto search = std::make_shared<VectorSearch>(
            "embedding", /*limit=*/3, std::vector<float>{0.0f, 0.0f}, /*pre_filter=*/nullptr,
            /*predicate=*/nullptr, VectorSearch::DistanceType::EUCLIDEAN,
            std::map<std::string, std::string>{});
        ReadContextBuilder builder(PathUtil::JoinPath(root, "foo.db/bar"));
        builder.SetReadFieldNames({"id", "_embedding_INDEX_SCORE"})
            .SetVectorSearch(search)
            .EnablePreciseFileIndexEvaluate(true);
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<ReadContext> context, builder.Finish());
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<TableRead> read,
                             TableRead::Create(std::move(context)));
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<BatchReader> reader, read->CreateReader(splits));
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::ChunkedArray> actual,
                             ReadResultCollector::CollectResult(std::move(reader)));
        auto expected_type = arrow::struct_(
            {arrow::field("_VALUE_KIND", arrow::int8()), arrow::field("id", arrow::int32()),
             arrow::field("_embedding_INDEX_SCORE", arrow::float32())});
        auto expected = arrow::ipc::internal::json::ArrayFromJSON(expected_type,
                                                                  R"([[0, 12, 0.0],
                                                                     [0, 14, 1.0],
                                                                     [0, 10, 4.0]])")
                            .ValueOrDie();
        ASSERT_TRUE(actual);
        ASSERT_TRUE(actual->Equals(arrow::ChunkedArray(expected))) << actual->ToString();
    }
}
#endif

TEST_P(WriteAndReadInteTest, TestPKSimple) {
    arrow::FieldVector fields = {
        arrow::field("pk", arrow::utf8()),
        arrow::field("f1", arrow::int32()),
        arrow::field("f2", arrow::float64()),
    };
    auto schema = arrow::schema(fields);
    auto [file_format, file_system] = GetParam();
    std::map<std::string, std::string> options = {
        {Options::FILE_FORMAT, file_format},
        {Options::TARGET_FILE_SIZE, "1024"},
        {Options::BUCKET, "1"},
        {Options::FILE_SYSTEM, file_system},
        {"orc.read.enable-lazy-decoding", "true"},
        {"orc.dictionary-key-size-threshold", "1"},
    };
    if (file_system == "jindo") {
        options = AddOptionsForJindo(options);
    }
    ASSERT_OK_AND_ASSIGN(auto helper, TestHelper::Create(test_dir_, schema, /*partition_keys=*/{},
                                                         /*primary_keys=*/{"pk"}, options,
                                                         /*is_streaming_mode=*/true));
    int64_t commit_identifier = 0;
    std::string data_1 = R"([
            ["lucy", 14, 5.2],
            ["dog", 1, 4.1],
            ["banana", 2, 3.0],
            ["mouse", 100, 10.3]
    ])";
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RecordBatch> batch_1,
                         TestHelper::MakeRecordBatch(arrow::struct_(fields), data_1,
                                                     /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK_AND_ASSIGN(auto commit_msgs,
                         helper->WriteAndCommit(std::move(batch_1), commit_identifier++,
                                                /*expected_commit_messages=*/std::nullopt));
    std::string data_2 = R"([
            ["apple", 20, 23.0],
            ["mouse", 200, 20.3],
            ["dog", 21, 24.1]
    ])";
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RecordBatch> batch_2,
                         TestHelper::MakeRecordBatch(arrow::struct_(fields), data_2,
                                                     /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK_AND_ASSIGN(commit_msgs,
                         helper->WriteAndCommit(std::move(batch_2), commit_identifier++,
                                                /*expected_commit_messages=*/std::nullopt));
    arrow::FieldVector fields_with_row_kind = fields;
    fields_with_row_kind.insert(fields_with_row_kind.begin(),
                                arrow::field("_VALUE_KIND", arrow::int8()));
    auto data_type = arrow::struct_(fields_with_row_kind);
    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<Split>> data_splits,
                         helper->NewScan(StartupMode::LatestFull(), /*snapshot_id=*/std::nullopt));
    std::string data = R"([
            [0, "apple", 20, 23.0],
            [0, "banana", 2, 3.0],
            [0, "dog", 21, 24.1],
            [0, "lucy", 14, 5.2],
            [0, "mouse", 200, 20.3]
    ])";
    ASSERT_OK_AND_ASSIGN(bool success, helper->ReadAndCheckResult(data_type, data_splits, data));
    ASSERT_TRUE(success);
}

TEST_P(WriteAndReadInteTest, TestPKProductAggMergesAndSurvivesCompaction) {
    arrow::FieldVector fields = {arrow::field("pk", arrow::utf8()),
                                 arrow::field("qty", arrow::int32()),
                                 arrow::field("rate", arrow::decimal128(10, 2))};
    auto [file_format, file_system] = GetParam();
    std::map<std::string, std::string> options = {
        {Options::FILE_FORMAT, file_format},
        {Options::TARGET_FILE_SIZE, "1024"},
        {Options::BUCKET, "1"},
        {Options::FILE_SYSTEM, file_system},
        {Options::MERGE_ENGINE, "aggregation"},
        {"fields.qty.aggregate-function", "product"},
        {"fields.rate.aggregate-function", "product"},
    };
    if (file_system == "jindo") {
        options = AddOptionsForJindo(options);
    }
    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<TestHelper> helper,
        TestHelper::Create(test_dir_, arrow::schema(fields), /*partition_keys=*/{},
                           /*primary_keys=*/{"pk"}, options, /*is_streaming_mode=*/true));

    // Every decimal product below is exact at scale 2, so the result does not depend on the order
    // the files happen to be merged in.
    const char* batches[] = {R"([["a", 2, "1.50"], ["b", 2, "2.00"]])",
                             R"([["a", 3, "2.00"], ["b", 1, "0.50"]])",
                             R"([["a", 5, "1.00"], ["b", 4, "1.00"]])"};
    for (int64_t i = 0; i < 3; i++) {
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<RecordBatch> batch,
                             TestHelper::MakeRecordBatch(arrow::struct_(fields), batches[i],
                                                         /*partition_map=*/{}, /*bucket=*/0, {}));
        ASSERT_OK(helper->WriteAndCommit(std::move(batch), /*commit_identifier=*/i,
                                         /*expected_commit_messages=*/std::nullopt));
    }

    arrow::FieldVector result_fields = fields;
    result_fields.insert(result_fields.begin(), arrow::field("_VALUE_KIND", arrow::int8()));
    // a: 2 * 3 * 5 = 30 and 1.50 * 2.00 * 1.00 = 3.00
    // b: 2 * 1 * 4 = 8 and 2.00 * 0.50 * 1.00 = 1.00
    const char* expected = R"([[0, "a", 30, "3.00"], [0, "b", 8, "1.00"]])";

    // merge on read across the three level-0 files
    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<Split>> data_splits,
                         helper->NewScan(StartupMode::LatestFull(), /*snapshot_id=*/std::nullopt));
    ASSERT_OK_AND_ASSIGN(bool success, helper->ReadAndCheckResult(arrow::struct_(result_fields),
                                                                  data_splits, expected));
    ASSERT_TRUE(success);

    // the same aggregation performed by a full compaction
    std::string table_path = PathUtil::JoinPath(test_dir_, "foo.db/bar");
    ASSERT_OK(CompactAndCommit(table_path, options, /*commit_identifier=*/3));
    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<Split>> compacted_splits,
                         helper->NewScan(StartupMode::LatestFull(), /*snapshot_id=*/std::nullopt));
    ASSERT_OK_AND_ASSIGN(
        bool compacted_success,
        helper->ReadAndCheckResult(arrow::struct_(result_fields), compacted_splits, expected));
    ASSERT_TRUE(compacted_success);
}

TEST_P(WriteAndReadInteTest, TestPKListAggPreservesResultsAcrossKeys) {
    arrow::FieldVector fields = {arrow::field("pk", arrow::utf8()),
                                 arrow::field("value", arrow::utf8())};
    auto [file_format, file_system] = GetParam();
    std::map<std::string, std::string> options = {
        {Options::FILE_FORMAT, file_format},
        {Options::TARGET_FILE_SIZE, "1024"},
        {Options::BUCKET, "1"},
        {Options::FILE_SYSTEM, file_system},
        {Options::MERGE_ENGINE, "aggregation"},
        {"fields.value.aggregate-function", "listagg"},
    };
    if (file_system == "jindo") {
        options = AddOptionsForJindo(options);
    }
    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<TestHelper> helper,
        TestHelper::Create(test_dir_, arrow::schema(fields), /*partition_keys=*/{},
                           /*primary_keys=*/{"pk"}, options, /*is_streaming_mode=*/true));

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RecordBatch> first_batch,
                         TestHelper::MakeRecordBatch(arrow::struct_(fields),
                                                     R"([["first", "alpha"], ["second", "one"]])",
                                                     /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK(helper->WriteAndCommit(std::move(first_batch), /*commit_identifier=*/0,
                                     /*expected_commit_messages=*/std::nullopt));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RecordBatch> second_batch,
                         TestHelper::MakeRecordBatch(arrow::struct_(fields),
                                                     R"([["first", "beta"], ["second", "two"]])",
                                                     /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK(helper->WriteAndCommit(std::move(second_batch), /*commit_identifier=*/1,
                                     /*expected_commit_messages=*/std::nullopt));

    arrow::FieldVector result_fields = fields;
    result_fields.insert(result_fields.begin(), arrow::field("_VALUE_KIND", arrow::int8()));
    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<Split>> data_splits,
                         helper->NewScan(StartupMode::LatestFull(), /*snapshot_id=*/std::nullopt));
    ASSERT_OK_AND_ASSIGN(bool success,
                         helper->ReadAndCheckResult(arrow::struct_(result_fields), data_splits,
                                                    R"([[0, "first", "alpha,beta"],
                                       [0, "second", "one,two"]])"));
    ASSERT_TRUE(success);
}

TEST_P(WriteAndReadInteTest, TestPKVector) {
    auto [file_format, file_system] = GetParam();
    if (file_format != "parquet" && file_format != "lance") {
        return;
    }

    auto vector_type =
        arrow::fixed_size_list(arrow::field("item", arrow::float32(), /*nullable=*/false), 3);
    arrow::FieldVector fields = {
        arrow::field("pk", arrow::int64()),
        arrow::field("embedding", vector_type),
    };
    std::map<std::string, std::string> options = {
        {Options::FILE_FORMAT, file_format},
        {Options::TARGET_FILE_SIZE, "1024"},
        {Options::BUCKET, "1"},
        {Options::FILE_SYSTEM, file_system},
    };
    if (file_system == "jindo") {
        options = AddOptionsForJindo(options);
    }
    ASSERT_OK_AND_ASSIGN(
        auto helper,
        TestHelper::Create(test_dir_, arrow::schema(fields), /*partition_keys=*/{},
                           /*primary_keys=*/{"pk"}, options, /*is_streaming_mode=*/true));

    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<RecordBatch> initial_batch,
        TestHelper::MakeRecordBatch(arrow::struct_(fields), R"([[1, [1.0, 2.0, 3.0]], [2, null]])",
                                    /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK(helper->WriteAndCommit(std::move(initial_batch), /*commit_identifier=*/0,
                                     /*expected_commit_messages=*/std::nullopt));

    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<RecordBatch> update_batch,
        TestHelper::MakeRecordBatch(arrow::struct_(fields),
                                    R"([[1, [4.0, 5.0, 6.0]], [3, [7.0, 8.0, 9.0]]])",
                                    /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK(helper->WriteAndCommit(std::move(update_batch), /*commit_identifier=*/1,
                                     /*expected_commit_messages=*/std::nullopt));

    std::string table_path = PathUtil::JoinPath(test_dir_, "foo.db/bar");
    ASSERT_OK(CompactAndCommit(table_path, options, /*commit_identifier=*/2));

    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<Split>> data_splits,
                         helper->NewScan(StartupMode::LatestFull(), /*snapshot_id=*/std::nullopt));
    arrow::FieldVector result_fields = fields;
    result_fields.insert(result_fields.begin(), arrow::field("_VALUE_KIND", arrow::int8()));
    ASSERT_OK_AND_ASSIGN(
        bool success, helper->ReadAndCheckResult(
                          arrow::struct_(result_fields), data_splits,
                          R"([[0, 1, [4.0, 5.0, 6.0]], [0, 2, null], [0, 3, [7.0, 8.0, 9.0]]])"));
    ASSERT_TRUE(success);
}

TEST_P(WriteAndReadInteTest, TestPKNestedVector) {
    auto [file_format, file_system] = GetParam();
    if (file_format != "parquet") {
        return;
    }

    auto vector_type =
        arrow::fixed_size_list(arrow::field("item", arrow::float32(), /*nullable=*/false), 3);
    arrow::FieldVector fields = {
        arrow::field("pk", arrow::int64()),
        arrow::field("payload", arrow::struct_({arrow::field("embedding", vector_type),
                                                arrow::field("tag", arrow::utf8())})),
    };
    std::map<std::string, std::string> options = {
        {Options::FILE_FORMAT, file_format},
        {Options::TARGET_FILE_SIZE, "1024"},
        {Options::BUCKET, "1"},
        {Options::FILE_SYSTEM, file_system},
    };
    if (file_system == "jindo") {
        options = AddOptionsForJindo(options);
    }
    ASSERT_OK_AND_ASSIGN(
        auto helper,
        TestHelper::Create(test_dir_, arrow::schema(fields), /*partition_keys=*/{},
                           /*primary_keys=*/{"pk"}, options, /*is_streaming_mode=*/true));

    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<RecordBatch> initial_batch,
        TestHelper::MakeRecordBatch(
            arrow::struct_(fields),
            R"([[1, [[1.0, 2.0, 3.0], "initial"]], [2, [null, "null-vector"]], [3, null]])",
            /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK(helper->WriteAndCommit(std::move(initial_batch), /*commit_identifier=*/0,
                                     /*expected_commit_messages=*/std::nullopt));

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RecordBatch> update_batch,
                         TestHelper::MakeRecordBatch(
                             arrow::struct_(fields),
                             R"([[1, [[4.0, 5.0, 6.0], "updated"]], [2, [[7.0, 8.0, 9.0], null]]])",
                             /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK(helper->WriteAndCommit(std::move(update_batch), /*commit_identifier=*/1,
                                     /*expected_commit_messages=*/std::nullopt));

    std::string table_path = PathUtil::JoinPath(test_dir_, "foo.db/bar");
    ASSERT_OK(CompactAndCommit(table_path, options, /*commit_identifier=*/2));

    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<Split>> data_splits,
                         helper->NewScan(StartupMode::LatestFull(), /*snapshot_id=*/std::nullopt));
    arrow::FieldVector result_fields = fields;
    result_fields.insert(result_fields.begin(), arrow::field("_VALUE_KIND", arrow::int8()));
    ASSERT_OK_AND_ASSIGN(bool success,
                         helper->ReadAndCheckResult(arrow::struct_(result_fields), data_splits, R"([
                             [0, 1, [[4.0, 5.0, 6.0], "updated"]],
                             [0, 2, [[7.0, 8.0, 9.0], null]],
                             [0, 3, null]
                         ])"));
    ASSERT_TRUE(success);
}

TEST_P(WriteAndReadInteTest, TestPKVectorWithListagg) {
    auto [file_format, file_system] = GetParam();
    if (file_format != "parquet" && file_format != "lance") {
        return;
    }

    auto vector_type =
        arrow::fixed_size_list(arrow::field("item", arrow::float32(), /*nullable=*/false), 3);
    arrow::FieldVector fields = {
        arrow::field("pk", arrow::int64()),
        arrow::field("embedding", vector_type),
        arrow::field("tags", arrow::utf8()),
    };
    std::map<std::string, std::string> options = {
        {Options::FILE_FORMAT, file_format},
        {Options::TARGET_FILE_SIZE, "1024"},
        {Options::BUCKET, "1"},
        {Options::FILE_SYSTEM, file_system},
        {Options::MERGE_ENGINE, "aggregation"},
        {"fields.embedding.aggregate-function", "last_non_null_value"},
        {"fields.tags.aggregate-function", "listagg"},
    };
    if (file_system == "jindo") {
        options = AddOptionsForJindo(options);
    }
    ASSERT_OK_AND_ASSIGN(
        auto helper,
        TestHelper::Create(test_dir_, arrow::schema(fields), /*partition_keys=*/{},
                           /*primary_keys=*/{"pk"}, options, /*is_streaming_mode=*/true));

    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<RecordBatch> initial_batch,
        TestHelper::MakeRecordBatch(arrow::struct_(fields),
                                    R"([[1, [1.0, 2.0, 3.0], "alpha"], [2, null, "one"]])",
                                    /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK(helper->WriteAndCommit(std::move(initial_batch), /*commit_identifier=*/0,
                                     /*expected_commit_messages=*/std::nullopt));

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RecordBatch> update_batch,
                         TestHelper::MakeRecordBatch(
                             arrow::struct_(fields),
                             R"([[1, [4.0, 5.0, 6.0], "beta"], [2, [7.0, 8.0, 9.0], "two"]])",
                             /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK(helper->WriteAndCommit(std::move(update_batch), /*commit_identifier=*/1,
                                     /*expected_commit_messages=*/std::nullopt));

    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<RecordBatch> null_vector_batch,
        TestHelper::MakeRecordBatch(arrow::struct_(fields), R"([[1, null, "gamma"]])",
                                    /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK(helper->WriteAndCommit(std::move(null_vector_batch), /*commit_identifier=*/2,
                                     /*expected_commit_messages=*/std::nullopt));

    std::string table_path = PathUtil::JoinPath(test_dir_, "foo.db/bar");
    ASSERT_OK(CompactAndCommit(table_path, options, /*commit_identifier=*/3));

    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<Split>> data_splits,
                         helper->NewScan(StartupMode::LatestFull(), /*snapshot_id=*/std::nullopt));
    arrow::FieldVector result_fields = fields;
    result_fields.insert(result_fields.begin(), arrow::field("_VALUE_KIND", arrow::int8()));
    ASSERT_OK_AND_ASSIGN(bool success,
                         helper->ReadAndCheckResult(arrow::struct_(result_fields), data_splits, R"([
                             [0, 1, [4.0, 5.0, 6.0], "alpha,beta,gamma"],
                             [0, 2, [7.0, 8.0, 9.0], "one,two"]
                         ])"));
    ASSERT_TRUE(success);
}

TEST_P(WriteAndReadInteTest, TestInputChangelogStreamRead) {
    arrow::FieldVector fields = {
        arrow::field("pk", arrow::utf8()),
        arrow::field("value", arrow::int32()),
    };
    auto [file_format, file_system] = GetParam();
    std::map<std::string, std::string> options = {
        {Options::FILE_FORMAT, file_format},
        {Options::TARGET_FILE_SIZE, "1024"},
        {Options::BUCKET, "1"},
        {Options::FILE_SYSTEM, file_system},
        {Options::CHANGELOG_PRODUCER, "input"},
    };
    if (file_system == "jindo") {
        options = AddOptionsForJindo(options);
    }
    ASSERT_OK_AND_ASSIGN(
        auto helper,
        TestHelper::Create(test_dir_, arrow::schema(fields), /*partition_keys=*/{},
                           /*primary_keys=*/{"pk"}, options, /*is_streaming_mode=*/true));

    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<Split>> initial_splits,
                         helper->NewScan(StartupMode::Latest(), /*snapshot_id=*/std::nullopt));
    ASSERT_TRUE(initial_splits.empty());

    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<RecordBatch> batch,
        TestHelper::MakeRecordBatch(
            arrow::struct_(fields), R"([["Alice", 10], ["Bob", 20], ["Alice", 11], ["Bob", 21]])",
            /*partition_map=*/{}, /*bucket=*/0,
            {RecordBatch::RowKind::INSERT, RecordBatch::RowKind::UPDATE_BEFORE,
             RecordBatch::RowKind::UPDATE_AFTER, RecordBatch::RowKind::DELETE}));
    ASSERT_OK(helper->WriteAndCommit(std::move(batch), /*commit_identifier=*/0,
                                     /*expected_commit_messages=*/std::nullopt));

    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<Split>> changelog_splits, helper->Scan());
    ASSERT_TRUE(changelog_splits.empty());
    ASSERT_OK_AND_ASSIGN(changelog_splits, helper->Scan());
    ASSERT_FALSE(changelog_splits.empty());
    auto expected_type = arrow::struct_({
        arrow::field("_VALUE_KIND", arrow::int8()),
        fields[0],
        fields[1],
    });
    ASSERT_OK_AND_ASSIGN(bool success,
                         helper->ReadAndCheckResult(expected_type, changelog_splits,
                                                    R"([[0, "Alice", 10], [2, "Alice", 11],
                                       [1, "Bob", 20], [3, "Bob", 21]])"));
    ASSERT_TRUE(success);
}

TEST_P(WriteAndReadInteTest, TestFullCompactionChangelogStreamRead) {
    auto [file_format, file_system] = GetParam();
    arrow::FieldVector fields = {arrow::field("pk", arrow::utf8()),
                                 arrow::field("value", arrow::int32())};
    std::map<std::string, std::string> options = {{Options::FILE_FORMAT, file_format},
                                                  {Options::TARGET_FILE_SIZE, "1024"},
                                                  {Options::BUCKET, "1"},
                                                  {Options::FILE_SYSTEM, file_system},
                                                  {Options::CHANGELOG_PRODUCER, "full-compaction"}};
    if (file_system == "jindo") {
        options = AddOptionsForJindo(options);
    }
    ASSERT_OK_AND_ASSIGN(
        auto helper,
        TestHelper::Create(test_dir_, arrow::schema(fields), /*partition_keys=*/{},
                           /*primary_keys=*/{"pk"}, options, /*is_streaming_mode=*/true));

    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<Split>> initial_splits,
                         helper->NewScan(StartupMode::Latest(), /*snapshot_id=*/std::nullopt));
    ASSERT_TRUE(initial_splits.empty());

    ASSERT_OK_AND_ASSIGN(
        auto initial_batch,
        TestHelper::MakeRecordBatch(arrow::struct_(fields), R"([["Alice", 10], ["Bob", 20]])",
                                    /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK(helper->WriteAndCommit(std::move(initial_batch), /*commit_identifier=*/0,
                                     /*expected_commit_messages=*/std::nullopt));
    std::string table_path = PathUtil::JoinPath(test_dir_, "foo.db/bar");
    ASSERT_OK(CompactAndCommit(table_path, options, /*commit_identifier=*/1));

    auto expected_type =
        arrow::struct_({arrow::field("_VALUE_KIND", arrow::int8()), fields[0], fields[1]});
    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<Split>> changelog_splits, helper->Scan());
    ASSERT_TRUE(changelog_splits.empty());
    ASSERT_OK_AND_ASSIGN(changelog_splits, helper->Scan());
    ASSERT_FALSE(changelog_splits.empty());
    ASSERT_OK_AND_ASSIGN(bool initial_success,
                         helper->ReadAndCheckResult(expected_type, changelog_splits,
                                                    R"([[0, "Alice", 10], [0, "Bob", 20]])"));
    ASSERT_TRUE(initial_success);

    ASSERT_OK_AND_ASSIGN(
        auto change_batch,
        TestHelper::MakeRecordBatch(arrow::struct_(fields),
                                    R"([["Alice", 11], ["Bob", 0], ["Carol", 30]])",
                                    /*partition_map=*/{}, /*bucket=*/0,
                                    {RecordBatch::RowKind::INSERT, RecordBatch::RowKind::DELETE,
                                     RecordBatch::RowKind::INSERT}));
    ASSERT_OK(helper->WriteAndCommit(std::move(change_batch), /*commit_identifier=*/2,
                                     /*expected_commit_messages=*/std::nullopt));
    ASSERT_OK_AND_ASSIGN(changelog_splits, helper->Scan());
    ASSERT_TRUE(changelog_splits.empty());
    ASSERT_OK(CompactAndCommit(table_path, options, /*commit_identifier=*/3));

    ASSERT_OK_AND_ASSIGN(changelog_splits, helper->Scan());
    ASSERT_FALSE(changelog_splits.empty());
    ASSERT_OK_AND_ASSIGN(bool update_success,
                         helper->ReadAndCheckResult(expected_type, changelog_splits,
                                                    R"([[1, "Alice", 10], [2, "Alice", 11],
                                       [3, "Bob", 20], [0, "Carol", 30]])"));
    ASSERT_TRUE(update_success);
}

TEST_P(WriteAndReadInteTest, TestFullCompactionChangelogInitialScanOnlyReadsMaxLevel) {
    auto [file_format, file_system] = GetParam();
    arrow::FieldVector fields = {arrow::field("pk", arrow::utf8()),
                                 arrow::field("value", arrow::int32())};
    std::map<std::string, std::string> options = {{Options::FILE_FORMAT, file_format},
                                                  {Options::TARGET_FILE_SIZE, "1024"},
                                                  {Options::BUCKET, "1"},
                                                  {Options::FILE_SYSTEM, file_system},
                                                  {Options::CHANGELOG_PRODUCER, "full-compaction"}};
    if (file_system == "jindo") {
        options = AddOptionsForJindo(options);
    }
    ASSERT_OK_AND_ASSIGN(
        auto helper,
        TestHelper::Create(test_dir_, arrow::schema(fields), /*partition_keys=*/{},
                           /*primary_keys=*/{"pk"}, options, /*is_streaming_mode=*/true));

    ASSERT_OK_AND_ASSIGN(auto initial_batch,
                         TestHelper::MakeRecordBatch(arrow::struct_(fields), R"([["Alice", 10]])",
                                                     /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK(helper->WriteAndCommit(std::move(initial_batch), /*commit_identifier=*/0,
                                     /*expected_commit_messages=*/std::nullopt));
    std::string table_path = PathUtil::JoinPath(test_dir_, "foo.db/bar");
    ASSERT_OK(CompactAndCommit(table_path, options, /*commit_identifier=*/1));

    ASSERT_OK_AND_ASSIGN(
        auto pending_batch,
        TestHelper::MakeRecordBatch(arrow::struct_(fields), R"([["Alice", 20], ["Bob", 30]])",
                                    /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK(helper->WriteAndCommit(std::move(pending_batch), /*commit_identifier=*/2,
                                     /*expected_commit_messages=*/std::nullopt));

    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<Split>> initial_full_splits,
                         helper->NewScan(StartupMode::LatestFull(), /*snapshot_id=*/std::nullopt));
    ASSERT_FALSE(initial_full_splits.empty());
    ASSERT_OK_AND_ASSIGN(CoreOptions core_options, CoreOptions::FromMap(options));
    int32_t max_level = core_options.GetNumLevels() - 1;
    for (const auto& split : initial_full_splits) {
        auto data_split = std::dynamic_pointer_cast<DataSplitImpl>(split);
        ASSERT_TRUE(data_split);
        for (const auto& file : data_split->DataFiles()) {
            ASSERT_EQ(max_level, file->level);
        }
    }

    auto expected_type =
        arrow::struct_({arrow::field("_VALUE_KIND", arrow::int8()), fields[0], fields[1]});
    ASSERT_OK_AND_ASSIGN(
        bool success,
        helper->ReadAndCheckResult(expected_type, initial_full_splits, R"([[0, "Alice", 10]])"));
    ASSERT_TRUE(success);
}

TEST_P(WriteAndReadInteTest, TestFullCompactionChangelogRowDeduplicate) {
    auto [file_format, file_system] = GetParam();
    arrow::FieldVector fields = {arrow::field("pk", arrow::utf8()),
                                 arrow::field("value", arrow::int32())};
    std::map<std::string, std::string> options = {
        {Options::FILE_FORMAT, file_format},
        {Options::TARGET_FILE_SIZE, "1024"},
        {Options::BUCKET, "1"},
        {Options::FILE_SYSTEM, file_system},
        {Options::CHANGELOG_PRODUCER, "full-compaction"},
        {Options::CHANGELOG_PRODUCER_ROW_DEDUPLICATE, "true"}};
    if (file_system == "jindo") {
        options = AddOptionsForJindo(options);
    }
    ASSERT_OK_AND_ASSIGN(
        auto helper,
        TestHelper::Create(test_dir_, arrow::schema(fields), /*partition_keys=*/{},
                           /*primary_keys=*/{"pk"}, options, /*is_streaming_mode=*/true));

    ASSERT_OK_AND_ASSIGN(auto initial_batch,
                         TestHelper::MakeRecordBatch(arrow::struct_(fields), R"([["Alice", 10]])",
                                                     /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK(helper->WriteAndCommit(std::move(initial_batch), /*commit_identifier=*/0,
                                     /*expected_commit_messages=*/std::nullopt));
    std::string table_path = PathUtil::JoinPath(test_dir_, "foo.db/bar");
    ASSERT_OK(CompactAndCommit(table_path, options, /*commit_identifier=*/1));

    ASSERT_OK_AND_ASSIGN(auto initial_splits,
                         helper->NewScan(StartupMode::Latest(), /*snapshot_id=*/std::nullopt));
    ASSERT_TRUE(initial_splits.empty());
    ASSERT_OK_AND_ASSIGN(auto unchanged_batch,
                         TestHelper::MakeRecordBatch(arrow::struct_(fields), R"([["Alice", 10]])",
                                                     /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK(helper->WriteAndCommit(std::move(unchanged_batch), /*commit_identifier=*/2,
                                     /*expected_commit_messages=*/std::nullopt));
    ASSERT_OK(CompactAndCommit(table_path, options, /*commit_identifier=*/3));
    ASSERT_OK_AND_ASSIGN(auto empty_splits, helper->Scan());
    ASSERT_TRUE(empty_splits.empty());

    ASSERT_OK_AND_ASSIGN(auto changed_batch,
                         TestHelper::MakeRecordBatch(arrow::struct_(fields), R"([["Alice", 20]])",
                                                     /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK(helper->WriteAndCommit(std::move(changed_batch), /*commit_identifier=*/4,
                                     /*expected_commit_messages=*/std::nullopt));
    ASSERT_OK(CompactAndCommit(table_path, options, /*commit_identifier=*/5));
    ASSERT_OK_AND_ASSIGN(auto changelog_splits, helper->Scan());
    ASSERT_FALSE(changelog_splits.empty());
    auto expected_type =
        arrow::struct_({arrow::field("_VALUE_KIND", arrow::int8()), fields[0], fields[1]});
    ASSERT_OK_AND_ASSIGN(bool success, helper->ReadAndCheckResult(expected_type, changelog_splits,
                                                                  R"([[1, "Alice", 10],
                                                       [2, "Alice", 20]])"));
    ASSERT_TRUE(success);
}

TEST_P(WriteAndReadInteTest, TestFullCompactionChangelogWithSharedShredding) {
    auto [file_format, file_system] = GetParam();
    if (file_format == "avro" || file_format == "mosaic" || file_format == "lance") {
        return;
    }

    auto map_type = arrow::map(arrow::utf8(), arrow::int64());
    arrow::FieldVector fields = {arrow::field("pk", arrow::int32()),
                                 arrow::field("tags", map_type)};
    std::map<std::string, std::string> options = {
        {Options::FILE_FORMAT, file_format},
        {Options::TARGET_FILE_SIZE, "1024"},
        {Options::BUCKET, "1"},
        {Options::FILE_SYSTEM, file_system},
        {Options::CHANGELOG_PRODUCER, "full-compaction"},
        {"fields.tags.map.storage-layout", "shared-shredding"},
        {"fields.tags.map.shared-shredding.max-columns", "1"}};
    if (file_system == "jindo") {
        options = AddOptionsForJindo(options);
    }
    ASSERT_OK_AND_ASSIGN(
        auto helper,
        TestHelper::Create(test_dir_, arrow::schema(fields), /*partition_keys=*/{},
                           /*primary_keys=*/{"pk"}, options, /*is_streaming_mode=*/true));

    ASSERT_OK_AND_ASSIGN(
        auto initial_batch,
        TestHelper::MakeRecordBatch(arrow::struct_(fields),
                                    R"([[1, [["a", 10], ["z", 11]]], [2, [["b", 20]]]])",
                                    /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK(helper->WriteAndCommit(std::move(initial_batch), /*commit_identifier=*/0,
                                     /*expected_commit_messages=*/std::nullopt));
    std::string table_path = PathUtil::JoinPath(test_dir_, "foo.db/bar");
    ASSERT_OK(CompactAndCommit(table_path, options, /*commit_identifier=*/1));

    ASSERT_OK_AND_ASSIGN(auto initial_splits,
                         helper->NewScan(StartupMode::Latest(), /*snapshot_id=*/std::nullopt));
    ASSERT_TRUE(initial_splits.empty());
    ASSERT_OK_AND_ASSIGN(
        auto change_batch,
        TestHelper::MakeRecordBatch(
            arrow::struct_(fields),
            R"([[1, [["a", 100], ["z", 101]]], [2, [["b", 20]]], [3, [["c", 30]]]])",
            /*partition_map=*/{}, /*bucket=*/0,
            {RecordBatch::RowKind::INSERT, RecordBatch::RowKind::DELETE,
             RecordBatch::RowKind::INSERT}));
    ASSERT_OK(helper->WriteAndCommit(std::move(change_batch), /*commit_identifier=*/2,
                                     /*expected_commit_messages=*/std::nullopt));
    ASSERT_OK(CompactAndCommit(table_path, options, /*commit_identifier=*/3));

    ASSERT_OK_AND_ASSIGN(auto changelog_splits, helper->Scan());
    ASSERT_FALSE(changelog_splits.empty());
    for (const auto& split : changelog_splits) {
        auto data_split = std::dynamic_pointer_cast<DataSplitImpl>(split);
        ASSERT_TRUE(data_split);
        for (const auto& file : data_split->DataFiles()) {
            ASSERT_OK_AND_ASSIGN(
                MapSharedShreddingFieldMeta meta,
                ReadShreddingMeta(std::make_pair(data_split->BucketPath(), file), "tags", options));
            ASSERT_EQ(1, meta.num_columns);
        }
    }

    auto expected_type =
        arrow::struct_({arrow::field("_VALUE_KIND", arrow::int8()), fields[0], fields[1]});
    ASSERT_OK_AND_ASSIGN(bool success,
                         helper->ReadAndCheckResult(expected_type, changelog_splits,
                                                    R"([[1, 1, [["a", 10], ["z", 11]]],
                                      [2, 1, [["a", 100], ["z", 101]]],
                                      [3, 2, [["b", 20]]],
                                      [0, 3, [["c", 30]]]])"));
    ASSERT_TRUE(success);
}

TEST_P(WriteAndReadInteTest, TestLookupChangelogStreamRead) {
    auto [file_format, file_system] = GetParam();
    arrow::FieldVector fields = {
        arrow::field("pk", arrow::utf8()),
        arrow::field("value", arrow::int32()),
    };
    std::map<std::string, std::string> options = {
        {Options::FILE_FORMAT, file_format},
        {Options::TARGET_FILE_SIZE, "1024"},
        {Options::BUCKET, "1"},
        {Options::FILE_SYSTEM, file_system},
        {Options::CHANGELOG_PRODUCER, "lookup"},
    };
    ASSERT_OK_AND_ASSIGN(auto helper, CreateLookupTestHelper(arrow::schema(fields), options));

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RecordBatch> initial_batch,
                         TestHelper::MakeRecordBatch(arrow::struct_(fields), R"([["Alice", 10]])",
                                                     /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK(helper->WriteAndCommit(std::move(initial_batch), /*commit_identifier=*/0,
                                     /*expected_commit_messages=*/std::nullopt));

    std::string table_path = PathUtil::JoinPath(test_dir_, "foo.db/bar");
    // Move the initial value to a high level so the next compaction must look it up.
    ASSERT_OK(CompactAndCommit(table_path, options, /*commit_identifier=*/1));
    helper.reset();
    ASSERT_OK_AND_ASSIGN(helper, CreateLookupTestHelper(table_path, options));

    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<Split>> initial_splits,
                         helper->NewScan(StartupMode::Latest(), /*snapshot_id=*/std::nullopt));
    ASSERT_TRUE(initial_splits.empty());

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RecordBatch> update_batch,
                         TestHelper::MakeRecordBatch(arrow::struct_(fields), R"([["Alice", 20]])",
                                                     /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK(helper->WriteAndCommit(std::move(update_batch), /*commit_identifier=*/2,
                                     /*expected_commit_messages=*/std::nullopt));
    ASSERT_OK(CompactAndCommit(table_path, options, /*commit_identifier=*/3));

    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<Split>> changelog_splits, helper->Scan());
    ASSERT_FALSE(changelog_splits.empty());
    auto expected_type = arrow::struct_({
        arrow::field("_VALUE_KIND", arrow::int8()),
        fields[0],
        fields[1],
    });
    ASSERT_OK_AND_ASSIGN(bool success,
                         helper->ReadAndCheckResult(expected_type, changelog_splits,
                                                    R"([[1, "Alice", 10], [2, "Alice", 20]])"));
    ASSERT_TRUE(success);
}

TEST_P(WriteAndReadInteTest, TestLookupChangelogInitialFullScanExcludesLevelZero) {
    auto [file_format, file_system] = GetParam();
    arrow::FieldVector fields = {
        arrow::field("pk", arrow::utf8()),
        arrow::field("value", arrow::int32()),
    };
    std::map<std::string, std::string> options = {
        {Options::FILE_FORMAT, file_format},
        {Options::TARGET_FILE_SIZE, "1024"},
        {Options::BUCKET, "1"},
        {Options::FILE_SYSTEM, file_system},
        {Options::CHANGELOG_PRODUCER, "lookup"},
    };
    ASSERT_OK_AND_ASSIGN(auto helper, CreateLookupTestHelper(arrow::schema(fields), options));

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RecordBatch> initial_batch,
                         TestHelper::MakeRecordBatch(arrow::struct_(fields), R"([["Alice", 10]])",
                                                     /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK(helper->WriteAndCommit(std::move(initial_batch), /*commit_identifier=*/0,
                                     /*expected_commit_messages=*/std::nullopt));

    std::string table_path = PathUtil::JoinPath(test_dir_, "foo.db/bar");
    ASSERT_OK(CompactAndCommit(table_path, options, /*commit_identifier=*/1));

    helper.reset();
    ASSERT_OK_AND_ASSIGN(helper, CreateLookupTestHelper(table_path, options));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RecordBatch> update_batch,
                         TestHelper::MakeRecordBatch(arrow::struct_(fields), R"([["Alice", 20]])",
                                                     /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK(helper->WriteAndCommit(std::move(update_batch), /*commit_identifier=*/2,
                                     /*expected_commit_messages=*/std::nullopt));

    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<Split>> initial_full_splits,
                         helper->NewScan(StartupMode::LatestFull(), /*snapshot_id=*/std::nullopt));
    ASSERT_FALSE(initial_full_splits.empty());
    for (const auto& split : initial_full_splits) {
        auto data_split = std::dynamic_pointer_cast<DataSplitImpl>(split);
        ASSERT_TRUE(data_split);
        for (const auto& file : data_split->DataFiles()) {
            ASSERT_GT(file->level, 0);
        }
    }

    auto expected_type = arrow::struct_({
        arrow::field("_VALUE_KIND", arrow::int8()),
        fields[0],
        fields[1],
    });
    ASSERT_OK_AND_ASSIGN(
        bool success,
        helper->ReadAndCheckResult(expected_type, initial_full_splits, R"([[0, "Alice", 10]])"));
    ASSERT_TRUE(success);

    ASSERT_OK(CompactAndCommit(table_path, options, /*commit_identifier=*/3));

    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<Split>> changelog_splits, helper->Scan());
    ASSERT_FALSE(changelog_splits.empty());
    ASSERT_OK_AND_ASSIGN(bool changelog_success,
                         helper->ReadAndCheckResult(expected_type, changelog_splits,
                                                    R"([[1, "Alice", 10], [2, "Alice", 20]])"));
    ASSERT_TRUE(changelog_success);
}

TEST_P(WriteAndReadInteTest, TestLookupChangelogInsertUpdateDelete) {
    auto [file_format, file_system] = GetParam();
    arrow::FieldVector fields = {arrow::field("pk", arrow::utf8()),
                                 arrow::field("value", arrow::int32())};
    std::map<std::string, std::string> options = {{Options::FILE_FORMAT, file_format},
                                                  {Options::TARGET_FILE_SIZE, "1024"},
                                                  {Options::BUCKET, "1"},
                                                  {Options::FILE_SYSTEM, file_system},
                                                  {Options::CHANGELOG_PRODUCER, "lookup"}};
    if (file_system == "jindo") {
        options = AddOptionsForJindo(options);
    }
    ASSERT_OK_AND_ASSIGN(auto helper, CreateLookupTestHelper(arrow::schema(fields), options));
    ASSERT_OK_AND_ASSIGN(
        auto initial_batch,
        TestHelper::MakeRecordBatch(arrow::struct_(fields), R"([["Alice", 10], ["Bob", 20]])",
                                    /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK(helper->WriteAndCommit(std::move(initial_batch), /*commit_identifier=*/0,
                                     /*expected_commit_messages=*/std::nullopt));
    std::string table_path = PathUtil::JoinPath(test_dir_, "foo.db/bar");
    ASSERT_OK(CompactAndCommit(table_path, options, /*commit_identifier=*/1));

    helper.reset();
    ASSERT_OK_AND_ASSIGN(helper, CreateLookupTestHelper(table_path, options));
    ASSERT_OK_AND_ASSIGN(auto initial_splits,
                         helper->NewScan(StartupMode::Latest(), /*snapshot_id=*/std::nullopt));
    ASSERT_TRUE(initial_splits.empty());
    ASSERT_OK_AND_ASSIGN(
        auto change_batch,
        TestHelper::MakeRecordBatch(arrow::struct_(fields),
                                    R"([["Alice", 11], ["Bob", 0], ["Carol", 30], ["Dave", 0]])",
                                    /*partition_map=*/{}, /*bucket=*/0,
                                    {RecordBatch::RowKind::INSERT, RecordBatch::RowKind::DELETE,
                                     RecordBatch::RowKind::INSERT, RecordBatch::RowKind::DELETE}));
    ASSERT_OK(helper->WriteAndCommit(std::move(change_batch), /*commit_identifier=*/2,
                                     /*expected_commit_messages=*/std::nullopt));
    ASSERT_OK(CompactAndCommit(table_path, options, /*commit_identifier=*/3));

    ASSERT_OK_AND_ASSIGN(auto changelog_splits, helper->Scan());
    ASSERT_FALSE(changelog_splits.empty());
    auto expected_type =
        arrow::struct_({arrow::field("_VALUE_KIND", arrow::int8()), fields[0], fields[1]});
    ASSERT_OK_AND_ASSIGN(bool success,
                         helper->ReadAndCheckResult(expected_type, changelog_splits,
                                                    R"([[1, "Alice", 10], [2, "Alice", 11],
                                       [3, "Bob", 20], [0, "Carol", 30]])"));
    ASSERT_TRUE(success);
}

TEST_P(WriteAndReadInteTest, TestLookupChangelogWithFirstRow) {
    auto [file_format, file_system] = GetParam();
    arrow::FieldVector fields = {arrow::field("pk", arrow::utf8()),
                                 arrow::field("value", arrow::int32())};
    std::map<std::string, std::string> options = {{Options::FILE_FORMAT, file_format},
                                                  {Options::TARGET_FILE_SIZE, "1024"},
                                                  {Options::BUCKET, "1"},
                                                  {Options::FILE_SYSTEM, file_system},
                                                  {Options::CHANGELOG_PRODUCER, "lookup"},
                                                  {Options::MERGE_ENGINE, "first-row"}};
    if (file_system == "jindo") {
        options = AddOptionsForJindo(options);
    }
    ASSERT_OK_AND_ASSIGN(auto helper, CreateLookupTestHelper(arrow::schema(fields), options));
    ASSERT_OK_AND_ASSIGN(auto initial_batch,
                         TestHelper::MakeRecordBatch(arrow::struct_(fields), R"([["Alice", 10]])",
                                                     /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK(helper->WriteAndCommit(std::move(initial_batch), /*commit_identifier=*/0,
                                     /*expected_commit_messages=*/std::nullopt));
    std::string table_path = PathUtil::JoinPath(test_dir_, "foo.db/bar");
    ASSERT_OK(CompactAndCommit(table_path, options, /*commit_identifier=*/1));

    helper.reset();
    ASSERT_OK_AND_ASSIGN(helper, CreateLookupTestHelper(table_path, options));
    ASSERT_OK_AND_ASSIGN(auto initial_splits,
                         helper->NewScan(StartupMode::Latest(), /*snapshot_id=*/std::nullopt));
    ASSERT_TRUE(initial_splits.empty());
    ASSERT_OK_AND_ASSIGN(
        auto change_batch,
        TestHelper::MakeRecordBatch(arrow::struct_(fields), R"([["Alice", 20], ["Bob", 30]])",
                                    /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK(helper->WriteAndCommit(std::move(change_batch), /*commit_identifier=*/2,
                                     /*expected_commit_messages=*/std::nullopt));
    ASSERT_OK(CompactAndCommit(table_path, options, /*commit_identifier=*/3));

    ASSERT_OK_AND_ASSIGN(auto changelog_splits, helper->Scan());
    ASSERT_FALSE(changelog_splits.empty());
    auto expected_type =
        arrow::struct_({arrow::field("_VALUE_KIND", arrow::int8()), fields[0], fields[1]});
    ASSERT_OK_AND_ASSIGN(bool success, helper->ReadAndCheckResult(expected_type, changelog_splits,
                                                                  R"([[0, "Bob", 30]])"));
    ASSERT_TRUE(success);
}

TEST_P(WriteAndReadInteTest, TestLookupChangelogWithDeletionVector) {
    auto [file_format, file_system] = GetParam();
    arrow::FieldVector fields = {arrow::field("pk", arrow::utf8()),
                                 arrow::field("value", arrow::int32())};
    std::map<std::string, std::string> options = {{Options::FILE_FORMAT, file_format},
                                                  {Options::TARGET_FILE_SIZE, "1024"},
                                                  {Options::BUCKET, "1"},
                                                  {Options::FILE_SYSTEM, file_system},
                                                  {Options::CHANGELOG_PRODUCER, "lookup"},
                                                  {Options::DELETION_VECTORS_ENABLED, "true"}};
    if (file_system == "jindo") {
        options = AddOptionsForJindo(options);
    }
    ASSERT_OK_AND_ASSIGN(auto helper, CreateLookupTestHelper(arrow::schema(fields), options));
    ASSERT_OK_AND_ASSIGN(auto initial_batch,
                         TestHelper::MakeRecordBatch(arrow::struct_(fields), R"([["Alice", 10]])",
                                                     /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK(helper->WriteAndCommit(std::move(initial_batch), /*commit_identifier=*/0,
                                     /*expected_commit_messages=*/std::nullopt));
    std::string table_path = PathUtil::JoinPath(test_dir_, "foo.db/bar");
    ASSERT_OK(CompactAndCommit(table_path, options, /*commit_identifier=*/1));

    helper.reset();
    ASSERT_OK_AND_ASSIGN(helper, CreateLookupTestHelper(table_path, options));
    ASSERT_OK_AND_ASSIGN(auto initial_splits,
                         helper->NewScan(StartupMode::Latest(), /*snapshot_id=*/std::nullopt));
    ASSERT_TRUE(initial_splits.empty());
    ASSERT_OK_AND_ASSIGN(auto update_batch,
                         TestHelper::MakeRecordBatch(arrow::struct_(fields), R"([["Alice", 20]])",
                                                     /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK(helper->WriteAndCommit(std::move(update_batch), /*commit_identifier=*/2,
                                     /*expected_commit_messages=*/std::nullopt));
    ASSERT_OK(CompactAndCommit(table_path, options, /*commit_identifier=*/3));

    ASSERT_OK_AND_ASSIGN(auto changelog_splits, helper->Scan());
    ASSERT_FALSE(changelog_splits.empty());
    auto expected_type =
        arrow::struct_({arrow::field("_VALUE_KIND", arrow::int8()), fields[0], fields[1]});
    ASSERT_OK_AND_ASSIGN(bool changelog_success,
                         helper->ReadAndCheckResult(expected_type, changelog_splits,
                                                    R"([[1, "Alice", 10], [2, "Alice", 20]])"));
    ASSERT_TRUE(changelog_success);

    ASSERT_OK_AND_ASSIGN(auto batch_splits,
                         helper->NewScan(StartupMode::LatestFull(), /*snapshot_id=*/std::nullopt,
                                         /*is_streaming=*/false));
    ASSERT_OK_AND_ASSIGN(bool batch_success, helper->ReadAndCheckResult(expected_type, batch_splits,
                                                                        R"([[0, "Alice", 20]])"));
    ASSERT_TRUE(batch_success);
}

TEST_P(WriteAndReadInteTest, TestLookupChangelogRowDeduplicate) {
    auto [file_format, file_system] = GetParam();
    arrow::FieldVector fields = {arrow::field("pk", arrow::utf8()),
                                 arrow::field("value", arrow::int32())};
    std::map<std::string, std::string> options = {
        {Options::FILE_FORMAT, file_format},
        {Options::TARGET_FILE_SIZE, "1024"},
        {Options::BUCKET, "1"},
        {Options::FILE_SYSTEM, file_system},
        {Options::CHANGELOG_PRODUCER, "lookup"},
        {Options::CHANGELOG_PRODUCER_ROW_DEDUPLICATE, "true"}};
    if (file_system == "jindo") {
        options = AddOptionsForJindo(options);
    }
    ASSERT_OK_AND_ASSIGN(auto helper, CreateLookupTestHelper(arrow::schema(fields), options));
    ASSERT_OK_AND_ASSIGN(auto initial_batch,
                         TestHelper::MakeRecordBatch(arrow::struct_(fields), R"([["Alice", 10]])",
                                                     /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK(helper->WriteAndCommit(std::move(initial_batch), /*commit_identifier=*/0,
                                     /*expected_commit_messages=*/std::nullopt));
    std::string table_path = PathUtil::JoinPath(test_dir_, "foo.db/bar");
    ASSERT_OK(CompactAndCommit(table_path, options, /*commit_identifier=*/1));

    helper.reset();
    ASSERT_OK_AND_ASSIGN(helper, CreateLookupTestHelper(table_path, options));
    ASSERT_OK_AND_ASSIGN(auto initial_splits,
                         helper->NewScan(StartupMode::Latest(), /*snapshot_id=*/std::nullopt));
    ASSERT_TRUE(initial_splits.empty());
    ASSERT_OK_AND_ASSIGN(auto write_helper, CreateLookupTestHelper(table_path, options));
    ASSERT_OK_AND_ASSIGN(auto unchanged_batch,
                         TestHelper::MakeRecordBatch(arrow::struct_(fields), R"([["Alice", 10]])",
                                                     /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK(write_helper->WriteAndCommit(std::move(unchanged_batch), /*commit_identifier=*/2,
                                           /*expected_commit_messages=*/std::nullopt));
    ASSERT_OK(CompactAndCommit(table_path, options, /*commit_identifier=*/3));
    ASSERT_OK_AND_ASSIGN(auto empty_splits, helper->Scan());
    ASSERT_TRUE(empty_splits.empty());

    write_helper.reset();
    ASSERT_OK_AND_ASSIGN(write_helper, CreateLookupTestHelper(table_path, options));
    ASSERT_OK_AND_ASSIGN(auto changed_batch,
                         TestHelper::MakeRecordBatch(arrow::struct_(fields), R"([["Alice", 20]])",
                                                     /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK(write_helper->WriteAndCommit(std::move(changed_batch), /*commit_identifier=*/4,
                                           /*expected_commit_messages=*/std::nullopt));
    ASSERT_OK(CompactAndCommit(table_path, options, /*commit_identifier=*/5));
    ASSERT_OK_AND_ASSIGN(auto changelog_splits, helper->Scan());
    ASSERT_FALSE(changelog_splits.empty());
    auto expected_type =
        arrow::struct_({arrow::field("_VALUE_KIND", arrow::int8()), fields[0], fields[1]});
    ASSERT_OK_AND_ASSIGN(bool success,
                         helper->ReadAndCheckResult(expected_type, changelog_splits,
                                                    R"([[1, "Alice", 10], [2, "Alice", 20]])"));
    ASSERT_TRUE(success);
}

TEST_P(WriteAndReadInteTest, TestLookupChangelogRowDeduplicateIgnoreFields) {
    auto [file_format, file_system] = GetParam();
    arrow::FieldVector fields = {arrow::field("pk", arrow::utf8()),
                                 arrow::field("value", arrow::int32()),
                                 arrow::field("ignored", arrow::int32())};
    std::map<std::string, std::string> options = {
        {Options::FILE_FORMAT, file_format},
        {Options::TARGET_FILE_SIZE, "1024"},
        {Options::BUCKET, "1"},
        {Options::FILE_SYSTEM, file_system},
        {Options::CHANGELOG_PRODUCER, "lookup"},
        {Options::CHANGELOG_PRODUCER_ROW_DEDUPLICATE, "true"},
        {Options::CHANGELOG_PRODUCER_ROW_DEDUPLICATE_IGNORE_FIELDS, "ignored"}};
    if (file_system == "jindo") {
        options = AddOptionsForJindo(options);
    }
    ASSERT_OK_AND_ASSIGN(auto helper, CreateLookupTestHelper(arrow::schema(fields), options));
    ASSERT_OK_AND_ASSIGN(auto initial_batch, TestHelper::MakeRecordBatch(
                                                 arrow::struct_(fields), R"([["Alice", 10, 100]])",
                                                 /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK(helper->WriteAndCommit(std::move(initial_batch), /*commit_identifier=*/0,
                                     /*expected_commit_messages=*/std::nullopt));
    std::string table_path = PathUtil::JoinPath(test_dir_, "foo.db/bar");
    ASSERT_OK(CompactAndCommit(table_path, options, /*commit_identifier=*/1));

    helper.reset();
    ASSERT_OK_AND_ASSIGN(helper, CreateLookupTestHelper(table_path, options));
    ASSERT_OK_AND_ASSIGN(auto initial_splits,
                         helper->NewScan(StartupMode::Latest(), /*snapshot_id=*/std::nullopt));
    ASSERT_TRUE(initial_splits.empty());
    ASSERT_OK_AND_ASSIGN(auto write_helper, CreateLookupTestHelper(table_path, options));
    ASSERT_OK_AND_ASSIGN(
        auto ignored_change_batch,
        TestHelper::MakeRecordBatch(arrow::struct_(fields), R"([["Alice", 10, 200]])",
                                    /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK(write_helper->WriteAndCommit(std::move(ignored_change_batch),
                                           /*commit_identifier=*/2,
                                           /*expected_commit_messages=*/std::nullopt));
    ASSERT_OK(CompactAndCommit(table_path, options, /*commit_identifier=*/3));
    ASSERT_OK_AND_ASSIGN(auto empty_splits, helper->Scan());
    ASSERT_TRUE(empty_splits.empty());

    write_helper.reset();
    ASSERT_OK_AND_ASSIGN(write_helper, CreateLookupTestHelper(table_path, options));
    ASSERT_OK_AND_ASSIGN(
        auto real_change_batch,
        TestHelper::MakeRecordBatch(arrow::struct_(fields), R"([["Alice", 20, 300]])",
                                    /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK(write_helper->WriteAndCommit(std::move(real_change_batch), /*commit_identifier=*/4,
                                           /*expected_commit_messages=*/std::nullopt));
    ASSERT_OK(CompactAndCommit(table_path, options, /*commit_identifier=*/5));
    ASSERT_OK_AND_ASSIGN(auto changelog_splits, helper->Scan());
    ASSERT_FALSE(changelog_splits.empty());
    auto expected_type = arrow::struct_(
        {arrow::field("_VALUE_KIND", arrow::int8()), fields[0], fields[1], fields[2]});
    ASSERT_OK_AND_ASSIGN(bool success, helper->ReadAndCheckResult(
                                           expected_type, changelog_splits,
                                           R"([[1, "Alice", 10, 200], [2, "Alice", 20, 300]])"));
    ASSERT_TRUE(success);
}

TEST_P(WriteAndReadInteTest, TestChangelogWithSchemaEvolution) {
    auto [file_format, file_system] = GetParam();
    arrow::FieldVector fields_v0 = {arrow::field("pk", arrow::utf8()),
                                    arrow::field("value", arrow::int32())};
    std::map<std::string, std::string> options = {{Options::FILE_FORMAT, file_format},
                                                  {Options::TARGET_FILE_SIZE, "1024"},
                                                  {Options::BUCKET, "1"},
                                                  {Options::FILE_SYSTEM, file_system},
                                                  {Options::CHANGELOG_PRODUCER, "lookup"}};
    if (file_system == "jindo") {
        options = AddOptionsForJindo(options);
    }
    ASSERT_OK_AND_ASSIGN(auto write_helper,
                         CreateLookupTestHelper(arrow::schema(fields_v0), options));
    ASSERT_OK_AND_ASSIGN(auto initial_batch, TestHelper::MakeRecordBatch(
                                                 arrow::struct_(fields_v0), R"([["Alice", 10]])",
                                                 /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK(write_helper->WriteAndCommit(std::move(initial_batch), /*commit_identifier=*/0,
                                           /*expected_commit_messages=*/std::nullopt));
    std::string table_path = PathUtil::JoinPath(test_dir_, "foo.db/bar");
    ASSERT_OK(CompactAndCommit(table_path, options, /*commit_identifier=*/1));

    ASSERT_OK_AND_ASSIGN(auto scan_helper, CreateLookupTestHelper(table_path, options));
    ASSERT_OK_AND_ASSIGN(auto initial_splits,
                         scan_helper->NewScan(StartupMode::Latest(), /*snapshot_id=*/std::nullopt));
    ASSERT_TRUE(initial_splits.empty());

    write_helper.reset();
    ASSERT_OK_AND_ASSIGN(write_helper, CreateLookupTestHelper(table_path, options));
    ASSERT_OK_AND_ASSIGN(
        auto batch_v0, TestHelper::MakeRecordBatch(arrow::struct_(fields_v0), R"([["Alice", 11]])",
                                                   /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK(write_helper->WriteAndCommit(std::move(batch_v0), /*commit_identifier=*/2,
                                           /*expected_commit_messages=*/std::nullopt));
    ASSERT_OK(CompactAndCommit(table_path, options, /*commit_identifier=*/3));

    arrow::FieldVector fields_v1 = {arrow::field("pk", arrow::utf8()),
                                    arrow::field("value", arrow::int32()),
                                    arrow::field("extra", arrow::utf8())};
    ASSERT_OK(WriteNextSchema(
        {DataField(0, fields_v1[0]), DataField(1, fields_v1[1]), DataField(2, fields_v1[2])},
        /*highest_field_id=*/2, options));
    write_helper.reset();
    ASSERT_OK_AND_ASSIGN(write_helper, CreateLookupTestHelper(table_path, options));
    ASSERT_OK_AND_ASSIGN(auto batch_v1, TestHelper::MakeRecordBatch(
                                            arrow::struct_(fields_v1), R"([["Alice", 12, "v1"]])",
                                            /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK(write_helper->WriteAndCommit(std::move(batch_v1), /*commit_identifier=*/4,
                                           /*expected_commit_messages=*/std::nullopt));
    ASSERT_OK(CompactAndCommit(table_path, options, /*commit_identifier=*/5));

    arrow::FieldVector fields_v2 = {arrow::field("pk", arrow::utf8()),
                                    arrow::field("value", arrow::int32()),
                                    arrow::field("renamed_extra", arrow::utf8())};
    ASSERT_OK(WriteNextSchema(
        {DataField(0, fields_v2[0]), DataField(1, fields_v2[1]), DataField(2, fields_v2[2])},
        /*highest_field_id=*/2, options));
    write_helper.reset();
    ASSERT_OK_AND_ASSIGN(write_helper, CreateLookupTestHelper(table_path, options));
    ASSERT_OK_AND_ASSIGN(auto batch_v2, TestHelper::MakeRecordBatch(
                                            arrow::struct_(fields_v2), R"([["Alice", 13, "v2"]])",
                                            /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK(write_helper->WriteAndCommit(std::move(batch_v2), /*commit_identifier=*/6,
                                           /*expected_commit_messages=*/std::nullopt));
    ASSERT_OK(CompactAndCommit(table_path, options, /*commit_identifier=*/7));

    arrow::FieldVector fields_v3 = {arrow::field("pk", arrow::utf8()),
                                    arrow::field("value", arrow::int64()),
                                    arrow::field("renamed_extra", arrow::utf8())};
    ASSERT_OK(WriteNextSchema(
        {DataField(0, fields_v3[0]), DataField(1, fields_v3[1]), DataField(2, fields_v3[2])},
        /*highest_field_id=*/2, options));
    write_helper.reset();
    ASSERT_OK_AND_ASSIGN(write_helper, CreateLookupTestHelper(table_path, options));
    ASSERT_OK_AND_ASSIGN(auto batch_v3, TestHelper::MakeRecordBatch(
                                            arrow::struct_(fields_v3), R"([["Alice", 14, "v3"]])",
                                            /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK(write_helper->WriteAndCommit(std::move(batch_v3), /*commit_identifier=*/8,
                                           /*expected_commit_messages=*/std::nullopt));
    ASSERT_OK(CompactAndCommit(table_path, options, /*commit_identifier=*/9));

    auto expected_type = arrow::struct_(
        {arrow::field("_VALUE_KIND", arrow::int8()), fields_v3[0], fields_v3[1], fields_v3[2]});
    std::vector<std::string> expected_data = {
        R"([[1, "Alice", 10, null], [2, "Alice", 11, null]])",
        R"([[1, "Alice", 11, null], [2, "Alice", 12, "v1"]])",
        R"([[1, "Alice", 12, "v1"], [2, "Alice", 13, "v2"]])",
        R"([[1, "Alice", 13, "v2"], [2, "Alice", 14, "v3"]])"};
    for (int64_t schema_id = 0; schema_id < static_cast<int64_t>(expected_data.size());
         schema_id++) {
        ASSERT_OK_AND_ASSIGN(auto changelog_splits, scan_helper->Scan());
        ASSERT_FALSE(changelog_splits.empty());
        for (const auto& split : changelog_splits) {
            auto data_split = std::dynamic_pointer_cast<DataSplitImpl>(split);
            ASSERT_TRUE(data_split);
            for (const auto& file : data_split->DataFiles()) {
                ASSERT_EQ(file->schema_id, schema_id);
            }
        }
        ASSERT_OK_AND_ASSIGN(bool success, scan_helper->ReadAndCheckResult(
                                               expected_type, changelog_splits,
                                               expected_data[static_cast<size_t>(schema_id)]));
        ASSERT_TRUE(success);
    }
}

TEST_P(WriteAndReadInteTest, TestLookupChangelogWithExternalPath) {
    auto [file_format, file_system] = GetParam();
    if (file_system == "jindo") {
        return;
    }
    std::unique_ptr<UniqueTestDirectory> external_dir = UniqueTestDirectory::Create(file_system);
    ASSERT_TRUE(external_dir);
    arrow::FieldVector fields = {arrow::field("pk", arrow::utf8()),
                                 arrow::field("value", arrow::int32())};
    std::map<std::string, std::string> options = {
        {Options::FILE_FORMAT, file_format},
        {Options::TARGET_FILE_SIZE, "1024"},
        {Options::BUCKET, "1"},
        {Options::FILE_SYSTEM, file_system},
        {Options::CHANGELOG_PRODUCER, "lookup"},
        {Options::DATA_FILE_EXTERNAL_PATHS, "FILE://" + external_dir->Str()},
        {Options::DATA_FILE_EXTERNAL_PATHS_STRATEGY, "round-robin"}};
    ASSERT_OK_AND_ASSIGN(auto helper, CreateLookupTestHelper(arrow::schema(fields), options));
    ASSERT_OK_AND_ASSIGN(auto initial_batch,
                         TestHelper::MakeRecordBatch(arrow::struct_(fields), R"([["Alice", 10]])",
                                                     /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK(helper->WriteAndCommit(std::move(initial_batch), /*commit_identifier=*/0,
                                     /*expected_commit_messages=*/std::nullopt));
    std::string table_path = PathUtil::JoinPath(test_dir_, "foo.db/bar");
    ASSERT_OK(CompactAndCommit(table_path, options, /*commit_identifier=*/1));

    helper.reset();
    ASSERT_OK_AND_ASSIGN(helper, CreateLookupTestHelper(table_path, options));
    ASSERT_OK_AND_ASSIGN(auto initial_splits,
                         helper->NewScan(StartupMode::Latest(), /*snapshot_id=*/std::nullopt));
    ASSERT_TRUE(initial_splits.empty());
    ASSERT_OK_AND_ASSIGN(auto update_batch,
                         TestHelper::MakeRecordBatch(arrow::struct_(fields), R"([["Alice", 20]])",
                                                     /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK(helper->WriteAndCommit(std::move(update_batch), /*commit_identifier=*/2,
                                     /*expected_commit_messages=*/std::nullopt));
    ASSERT_OK(CompactAndCommit(table_path, options, /*commit_identifier=*/3));

    ASSERT_OK_AND_ASSIGN(auto changelog_splits, helper->Scan());
    ASSERT_FALSE(changelog_splits.empty());
    bool found_external_changelog = false;
    for (const auto& split : changelog_splits) {
        auto data_split = std::dynamic_pointer_cast<DataSplitImpl>(split);
        ASSERT_TRUE(data_split);
        for (const auto& file : data_split->DataFiles()) {
            ASSERT_TRUE(file->external_path.has_value());
            ASSERT_TRUE(StringUtils::StartsWith(PathUtil::GetName(file->file_name), "changelog-"));
            ASSERT_OK_AND_ASSIGN(
                bool exists, external_dir->GetFileSystem()->Exists(file->external_path.value()));
            ASSERT_TRUE(exists);
            found_external_changelog = true;
        }
    }
    ASSERT_TRUE(found_external_changelog);

    auto expected_type =
        arrow::struct_({arrow::field("_VALUE_KIND", arrow::int8()), fields[0], fields[1]});
    ASSERT_OK_AND_ASSIGN(bool success,
                         helper->ReadAndCheckResult(expected_type, changelog_splits,
                                                    R"([[1, "Alice", 10], [2, "Alice", 20]])"));
    ASSERT_TRUE(success);
}

TEST_P(WriteAndReadInteTest, TestNestedType) {
    arrow::FieldVector fields = {
        arrow::field("f1", arrow::map(arrow::int8(), arrow::int16())),
        arrow::field("f2", arrow::list(arrow::float32())),
        arrow::field("f3", arrow::struct_({arrow::field("f0", arrow::boolean()),
                                           arrow::field("f1", arrow::int64())})),
        arrow::field("f4", arrow::timestamp(arrow::TimeUnit::NANO)),
        arrow::field("f5", arrow::date32()),
        arrow::field("f6", arrow::decimal128(2, 2))};
    auto schema = arrow::schema(fields);
    auto [file_format, file_system] = GetParam();
    if (file_format == "mosaic" || file_format == "lance") {
        return;
    }
    std::map<std::string, std::string> options = {
        {Options::FILE_FORMAT, file_format},
        {Options::TARGET_FILE_SIZE, "1024"},
        {Options::BUCKET, "-1"},
        {Options::FILE_SYSTEM, file_system},
    };
    if (file_system == "jindo") {
        options = AddOptionsForJindo(options);
    }
    ASSERT_OK_AND_ASSIGN(
        auto helper, TestHelper::Create(test_dir_, schema, /*partition_keys=*/{},
                                        /*primary_keys=*/{}, options, /*is_streaming_mode=*/false));
    int64_t commit_identifier = 0;
    std::string data = R"([
        [[[0, 0]], [0.1, 0.2], [true, 2], "1970-01-01 00:02:03.123123", 2456, "0.22"],
        [[[0, 1]], [0.1, 0.3], [true, 1], "1970-01-01 00:02:03.999999", 24, "0.28"],
        [[[10, 10]], [1.1, 1.2], [false, 12], "1970-01-01 00:02:03.123123", 2456, "0.22"],
        [[[127, 32767], [-128, -32768]], [1.1, 1.2], [false, 2222], "1970-01-01 00:02:03.123123", 245, "0.12"],
        [[[1, 64], [2, 32]], [2.2, 3.2], [true, 2], "1970-01-01 00:00:00.0", 24, "0.78"],
        [[[11, 64], [12, 32]], [2.2, 3.2], [true, 2], "1970-01-01 00:00:00.123123", 24, "0.78"]
    ])";
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RecordBatch> batch,
                         TestHelper::MakeRecordBatch(arrow::struct_(fields), data,
                                                     /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK_AND_ASSIGN(auto commit_msgs,
                         helper->WriteAndCommit(std::move(batch), commit_identifier++,
                                                /*expected_commit_messages=*/std::nullopt));

    arrow::FieldVector fields_with_row_kind = fields;
    fields_with_row_kind.insert(fields_with_row_kind.begin(),
                                arrow::field("_VALUE_KIND", arrow::int8()));
    auto data_type = arrow::struct_(fields_with_row_kind);
    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<Split>> data_splits,
                         helper->NewScan(StartupMode::LatestFull(), /*snapshot_id=*/std::nullopt));

    std::string expected_data = R"([
        [0, [[0, 0]], [0.1, 0.2], [true, 2], "1970-01-01 00:02:03.123123", 2456, "0.22"],
        [0, [[0, 1]], [0.1, 0.3], [true, 1], "1970-01-01 00:02:03.999999", 24, "0.28"],
        [0, [[10, 10]], [1.1, 1.2], [false, 12], "1970-01-01 00:02:03.123123", 2456, "0.22"],
        [0, [[127, 32767], [-128, -32768]], [1.1, 1.2], [false, 2222], "1970-01-01 00:02:03.123123", 245, "0.12"],
        [0, [[1, 64], [2, 32]], [2.2, 3.2], [true, 2], "1970-01-01 00:00:00.0", 24, "0.78"],
        [0, [[11, 64], [12, 32]], [2.2, 3.2], [true, 2], "1970-01-01 00:00:00.123123", 24, "0.78"]
    ])";
    ASSERT_OK_AND_ASSIGN(bool success,
                         helper->ReadAndCheckResult(data_type, data_splits, expected_data));
    ASSERT_TRUE(success);
}

TEST_P(WriteAndReadInteTest, TestSchemaEvolutionAddFieldInsideListAndMap) {
    auto [file_format, file_system] = GetParam();
    if (file_format == "avro" || file_format == "mosaic" || file_format == "lance") {
        return;
    }
    auto list_struct =
        arrow::struct_({arrow::field("a", arrow::int32()), arrow::field("b", arrow::utf8())});
    auto map_value = arrow::struct_({arrow::field("m1", arrow::int32())});
    arrow::FieldVector fields = {
        arrow::field("id", arrow::int32()),
        arrow::field("items", arrow::list(arrow::field("item", list_struct))),
        arrow::field("props", arrow::map(arrow::utf8(), map_value)),
    };
    std::map<std::string, std::string> options = {
        {Options::FILE_FORMAT, file_format},
        {Options::TARGET_FILE_SIZE, "1024"},
        {Options::BUCKET, "-1"},
        {Options::FILE_SYSTEM, file_system},
        // Exercise ORC lazy decoding, which returns nested strings as dictionaries.
        {"orc.read.enable-lazy-decoding", "true"},
    };
    if (file_system == "jindo") {
        options = AddOptionsForJindo(options);
    }
    ASSERT_OK_AND_ASSIGN(auto helper, TestHelper::Create(test_dir_, arrow::schema(fields),
                                                         /*partition_keys=*/{}, /*primary_keys=*/{},
                                                         options, /*is_streaming_mode=*/false));
    ASSERT_OK_AND_ASSIGN(auto batch, TestHelper::MakeRecordBatch(arrow::struct_(fields),
                                                                 R"([
                [1, [[10, "x"], [20, "y"]], [["k1", [100]]]],
                [2, [[30, "z"]], [["k2", [200]]]]
            ])",
                                                                 /*partition_map=*/{},
                                                                 /*bucket=*/0, {}));
    ASSERT_OK(helper->WriteAndCommit(std::move(batch), /*commit_identifier=*/0,
                                     /*expected_commit_messages=*/std::nullopt));

    std::string table_path = PathUtil::JoinPath(test_dir_, "foo.db/bar");
    SchemaManager schema_manager(dir_->GetFileSystem(), table_path);
    ASSERT_OK_AND_ASSIGN(auto schema_v0, schema_manager.ReadSchema(0));
    std::vector<DataField> fields_v0 = schema_v0->Fields();
    int32_t next_id = schema_v0->HighestFieldId();

    auto items_field = fields_v0[1].ArrowField();
    auto items_list = checked_pointer_cast<arrow::ListType>(items_field->type());
    auto items_struct = checked_pointer_cast<arrow::StructType>(items_list->value_type());
    auto c_field = DataField::ConvertDataFieldToArrowField(
        DataField(++next_id, arrow::field("c", arrow::int32())));
    auto new_items_type = arrow::list(items_list->value_field()->WithType(
        arrow::struct_({items_struct->field(0), items_struct->field(1), c_field})));

    auto props_field = fields_v0[2].ArrowField();
    auto props_map = checked_pointer_cast<arrow::MapType>(props_field->type());
    auto props_value = checked_pointer_cast<arrow::StructType>(props_map->item_type());
    auto m2_field = DataField::ConvertDataFieldToArrowField(
        DataField(++next_id, arrow::field("m2", arrow::int32())));
    auto new_props_type = arrow::map(
        props_map->key_type(),
        props_map->item_field()->WithType(arrow::struct_({props_value->field(0), m2_field})));

    std::vector<DataField> fields_v1 = fields_v0;
    fields_v1[1] = DataField(fields_v0[1].Id(), items_field->WithType(new_items_type));
    fields_v1[2] = DataField(fields_v0[2].Id(), props_field->WithType(new_props_type));
    ASSERT_OK(WriteNextSchema(fields_v1, next_id, options));

    auto expected_type = arrow::struct_({
        arrow::field("_VALUE_KIND", arrow::int8()),
        arrow::field("id", arrow::int32()),
        arrow::field("items", arrow::list(arrow::field(
                                  "item", arrow::struct_({arrow::field("a", arrow::int32()),
                                                          arrow::field("b", arrow::utf8()),
                                                          arrow::field("c", arrow::int32())})))),
        arrow::field("props", arrow::map(arrow::utf8(),
                                         arrow::struct_({arrow::field("m1", arrow::int32()),
                                                         arrow::field("m2", arrow::int32())}))),
    });
    ASSERT_OK_AND_ASSIGN(auto splits,
                         helper->NewScan(StartupMode::LatestFull(), /*snapshot_id=*/std::nullopt));
    ASSERT_OK_AND_ASSIGN(bool success, helper->ReadAndCheckResult(expected_type, splits,
                                                                  R"([
                [0, 1, [[10, "x", null], [20, "y", null]], [["k1", [100, null]]]],
                [0, 2, [[30, "z", null]], [["k2", [200, null]]]]
            ])"));
    ASSERT_TRUE(success);
}

TEST_P(WriteAndReadInteTest, TestAppendExternalPath) {
    arrow::FieldVector fields = {
        arrow::field("f0", arrow::utf8()), arrow::field("f1", arrow::int32()),
        arrow::field("f2", arrow::int32()), arrow::field("f3", arrow::float64())};
    auto schema = arrow::schema(fields);
    auto [file_format, file_system] = GetParam();
    // create external path dir
    auto external_dir1 = UniqueTestDirectory::Create(file_system);
    ASSERT_TRUE(external_dir1);
    std::string external_test_dir1 = external_dir1->Str();
    auto external_dir2 = UniqueTestDirectory::Create(file_system);
    ASSERT_TRUE(external_dir2);
    std::string external_test_dir2 = external_dir2->Str();

    std::map<std::string, std::string> options = {
        {Options::FILE_FORMAT, file_format},
        {Options::TARGET_FILE_SIZE, "1024"},
        {Options::FILE_SYSTEM, file_system},
        {Options::DATA_FILE_PREFIX, "test-data-"},
        {Options::DATA_FILE_EXTERNAL_PATHS_STRATEGY, "round-robin"}};
    if (file_system == "jindo") {
        options = AddOptionsForJindo(options);
        options[Options::DATA_FILE_EXTERNAL_PATHS] = external_test_dir1 + "," + external_test_dir2;
    } else {
        options[Options::DATA_FILE_EXTERNAL_PATHS] =
            "FILE://" + external_test_dir1 + ",FILE://" + external_test_dir2;
    }
    // create table
    ASSERT_OK_AND_ASSIGN(
        auto helper, TestHelper::Create(test_dir_, schema, /*partition_keys=*/{"f1"},
                                        /*primary_keys=*/{}, options, /*is_streaming_mode=*/true));

    int64_t commit_identifier = 0;
    // write snapshot1
    std::string data1 = R"([
        ["Alice", 10, 0, 11.1],
        ["Bob", 10, 1, 12.1],
        ["Cathy", 10, 0, 13.1],
        ["Emily", 10, 0, 14.1]
    ])";
    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<RecordBatch> batch1,
        TestHelper::MakeRecordBatch(arrow::struct_(fields), data1,
                                    /*partition_map=*/{{"f1", "10"}}, /*bucket=*/0, {}));
    ASSERT_OK_AND_ASSIGN(auto commit_msgs1,
                         helper->WriteAndCommit(std::move(batch1), commit_identifier++,
                                                /*expected_commit_messages=*/std::nullopt));
    // write snapshot2
    std::string data2 = R"([
        ["Alex", 10, 1, 21.1],
        ["Lucy", 10, 0, 22.1],
        ["Tom", 10, 1, 23.1],
        ["John", 10, 1, 24.1]
    ])";
    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<RecordBatch> batch2,
        TestHelper::MakeRecordBatch(arrow::struct_(fields), data2,
                                    /*partition_map=*/{{"f1", "10"}}, /*bucket=*/0, {}));
    ASSERT_OK_AND_ASSIGN(auto commit_msgs2,
                         helper->WriteAndCommit(std::move(batch2), commit_identifier++,
                                                /*expected_commit_messages=*/std::nullopt));

    // check external paths have data file & prefix with "test-data-"
    {
        auto get_file_list_in_external_path = [&](const UniqueTestDirectory* external_dir) {
            auto fs = external_dir->GetFileSystem();
            auto bucket_dir = external_dir->Str() + "/f1=10/bucket-0/";
            std::vector<BasicFileStatus> all_file_status;
            ASSERT_OK(fs->ListDir(bucket_dir, &all_file_status));
            ASSERT_FALSE(all_file_status.empty());
            for (const auto& file_status : all_file_status) {
                ASSERT_TRUE(PathUtil::GetName(file_status.GetPath()).find("test-data-") !=
                            std::string::npos);
            }
        };
        get_file_list_in_external_path(external_dir1.get());
        get_file_list_in_external_path(external_dir2.get());
    }

    // read
    arrow::FieldVector fields_with_row_kind = fields;
    fields_with_row_kind.insert(fields_with_row_kind.begin(),
                                arrow::field("_VALUE_KIND", arrow::int8()));
    auto data_type = arrow::struct_(fields_with_row_kind);
    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<Split>> data_splits,
                         helper->NewScan(StartupMode::LatestFull(), /*snapshot_id=*/std::nullopt));
    std::string expected_data = R"([
        [0, "Alice", 10, 0, 11.1],
        [0, "Bob", 10, 1, 12.1],
        [0, "Cathy", 10, 0, 13.1],
        [0, "Emily", 10, 0, 14.1],
        [0, "Alex", 10, 1, 21.1],
        [0, "Lucy", 10, 0, 22.1],
        [0, "Tom", 10, 1, 23.1],
        [0, "John", 10, 1, 24.1]
    ])";
    ASSERT_OK_AND_ASSIGN(bool success,
                         helper->ReadAndCheckResult(data_type, data_splits, expected_data));
    ASSERT_TRUE(success);
}

TEST_P(WriteAndReadInteTest, TestAppendExternalPathAndNoneExternalPathStrategy) {
    arrow::FieldVector fields = {
        arrow::field("f0", arrow::utf8()), arrow::field("f1", arrow::int32()),
        arrow::field("f2", arrow::int32()), arrow::field("f3", arrow::float64())};
    auto schema = arrow::schema(fields);
    auto [file_format, file_system] = GetParam();
    // create external path dir
    auto external_dir = UniqueTestDirectory::Create(file_system);
    ASSERT_TRUE(external_dir);
    std::string external_test_dir = external_dir->Str();

    // external path will not take effective as DATA_FILE_EXTERNAL_PATHS_STRATEGY default is None
    std::map<std::string, std::string> options = {{Options::FILE_FORMAT, file_format},
                                                  {Options::TARGET_FILE_SIZE, "1024"},
                                                  {Options::FILE_SYSTEM, file_system},
                                                  {Options::DATA_FILE_PREFIX, "test-data-"}};
    if (file_system == "jindo") {
        options = AddOptionsForJindo(options);
        options[Options::DATA_FILE_EXTERNAL_PATHS] = external_test_dir;
    } else {
        options[Options::DATA_FILE_EXTERNAL_PATHS] = "FILE://" + external_test_dir;
    }
    // create table
    ASSERT_OK_AND_ASSIGN(
        auto helper, TestHelper::Create(test_dir_, schema, /*partition_keys=*/{"f1"},
                                        /*primary_keys=*/{}, options, /*is_streaming_mode=*/true));

    int64_t commit_identifier = 0;
    // write snapshot1
    std::string data1 = R"([
        ["Alice", 10, 0, 11.1],
        ["Bob", 10, 1, 12.1],
        ["Cathy", 10, 0, 13.1],
        ["Emily", 10, 0, 14.1]
    ])";
    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<RecordBatch> batch1,
        TestHelper::MakeRecordBatch(arrow::struct_(fields), data1,
                                    /*partition_map=*/{{"f1", "10"}}, /*bucket=*/0, {}));
    ASSERT_OK_AND_ASSIGN(auto commit_msgs1,
                         helper->WriteAndCommit(std::move(batch1), commit_identifier++,
                                                /*expected_commit_messages=*/std::nullopt));
    // write snapshot2
    std::string data2 = R"([
        ["Alex", 10, 1, 21.1],
        ["Lucy", 10, 0, 22.1],
        ["Tom", 10, 1, 23.1],
        ["John", 10, 1, 24.1]
    ])";
    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<RecordBatch> batch2,
        TestHelper::MakeRecordBatch(arrow::struct_(fields), data2,
                                    /*partition_map=*/{{"f1", "10"}}, /*bucket=*/0, {}));
    ASSERT_OK_AND_ASSIGN(auto commit_msgs2,
                         helper->WriteAndCommit(std::move(batch2), commit_identifier++,
                                                /*expected_commit_messages=*/std::nullopt));

    // check external path does not have any data file
    {
        auto fs = external_dir->GetFileSystem();
        std::vector<BasicFileStatus> file_status_list;
        ASSERT_OK(fs->ListDir(external_test_dir, &file_status_list));
        ASSERT_TRUE(file_status_list.empty());
    }
    // read
    arrow::FieldVector fields_with_row_kind = fields;
    fields_with_row_kind.insert(fields_with_row_kind.begin(),
                                arrow::field("_VALUE_KIND", arrow::int8()));
    auto data_type = arrow::struct_(fields_with_row_kind);
    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<Split>> data_splits,
                         helper->NewScan(StartupMode::LatestFull(), /*snapshot_id=*/std::nullopt));
    std::string expected_data = R"([
        [0, "Alice", 10, 0, 11.1],
        [0, "Bob", 10, 1, 12.1],
        [0, "Cathy", 10, 0, 13.1],
        [0, "Emily", 10, 0, 14.1],
        [0, "Alex", 10, 1, 21.1],
        [0, "Lucy", 10, 0, 22.1],
        [0, "Tom", 10, 1, 23.1],
        [0, "John", 10, 1, 24.1]
    ])";
    ASSERT_OK_AND_ASSIGN(bool success,
                         helper->ReadAndCheckResult(data_type, data_splits, expected_data));
    ASSERT_TRUE(success);
}

TEST_P(WriteAndReadInteTest, TestAppendTimestampType) {
    auto timezone = DateTimeUtils::GetLocalTimezoneName();
    arrow::FieldVector fields = {
        arrow::field("ts_sec", arrow::timestamp(arrow::TimeUnit::SECOND)),
        arrow::field("ts_milli", arrow::timestamp(arrow::TimeUnit::MILLI)),
        arrow::field("ts_micro", arrow::timestamp(arrow::TimeUnit::MICRO)),
        arrow::field("ts_nano", arrow::timestamp(arrow::TimeUnit::NANO)),
        arrow::field("ts_tz_sec", arrow::timestamp(arrow::TimeUnit::SECOND, timezone)),
        arrow::field("ts_tz_milli", arrow::timestamp(arrow::TimeUnit::MILLI, timezone)),
        arrow::field("ts_tz_micro", arrow::timestamp(arrow::TimeUnit::MICRO, timezone)),
        arrow::field("ts_tz_nano", arrow::timestamp(arrow::TimeUnit::NANO, timezone)),
    };
    auto schema = arrow::schema(fields);
    auto [file_format, file_system] = GetParam();
    if (file_format == "mosaic") {
        return;
    }
    std::map<std::string, std::string> options = {{Options::FILE_FORMAT, file_format},
                                                  {Options::TARGET_FILE_SIZE, "1024"},
                                                  {Options::BUCKET, "-1"},
                                                  {Options::FILE_SYSTEM, file_system},
                                                  {"orc.timestamp-ltz.legacy.type", "false"}};
    if (file_system == "jindo") {
        options = AddOptionsForJindo(options);
    }
    ASSERT_OK_AND_ASSIGN(
        auto helper, TestHelper::Create(test_dir_, schema, /*partition_keys=*/{},
                                        /*primary_keys=*/{}, options, /*is_streaming_mode=*/false));
    int64_t commit_identifier = 0;
    std::string data = R"([
["1970-01-01 00:00:01", "1970-01-01 00:00:00.001", "1970-01-01 00:00:00.000001", "1970-01-01 00:00:00.000000001", "1970-01-01 00:00:02", "1970-01-01 00:00:00.002", "1970-01-01 00:00:00.000002", "1970-01-01 00:00:00.000000002"],
["1970-01-01 00:00:03", "1970-01-01 00:00:00.003", null, "1970-01-01 00:00:00.000000003", "1970-01-01 00:00:04", "1970-01-01 00:00:00.004", "1970-01-01 00:00:00.000004", "1970-01-01 00:00:00.000000004"],
["1970-01-01 00:00:05", "1970-01-01 00:00:00.005", null, null, "1970-01-01 00:00:06", null, "1970-01-01 00:00:00.000006", null]
    ])";
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RecordBatch> batch,
                         TestHelper::MakeRecordBatch(arrow::struct_(fields), data,
                                                     /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK_AND_ASSIGN(auto commit_msgs,
                         helper->WriteAndCommit(std::move(batch), commit_identifier++,
                                                /*expected_commit_messages=*/std::nullopt));
    arrow::FieldVector fields_with_row_kind = fields;
    fields_with_row_kind.insert(fields_with_row_kind.begin(),
                                arrow::field("_VALUE_KIND", arrow::int8()));
    auto data_type = arrow::struct_(fields_with_row_kind);
    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<Split>> data_splits,
                         helper->NewScan(StartupMode::LatestFull(), /*snapshot_id=*/std::nullopt));
    std::string expected_data = R"([
[0, "1970-01-01 00:00:01", "1970-01-01 00:00:00.001", "1970-01-01 00:00:00.000001", "1970-01-01 00:00:00.000000001", "1970-01-01 00:00:02", "1970-01-01 00:00:00.002", "1970-01-01 00:00:00.000002", "1970-01-01 00:00:00.000000002"],
[0, "1970-01-01 00:00:03", "1970-01-01 00:00:00.003", null, "1970-01-01 00:00:00.000000003", "1970-01-01 00:00:04", "1970-01-01 00:00:00.004", "1970-01-01 00:00:00.000004", "1970-01-01 00:00:00.000000004"],
[0, "1970-01-01 00:00:05", "1970-01-01 00:00:00.005", null, null, "1970-01-01 00:00:06", null, "1970-01-01 00:00:00.000006", null]
    ])";
    ASSERT_OK_AND_ASSIGN(bool success,
                         helper->ReadAndCheckResult(data_type, data_splits, expected_data));
    ASSERT_TRUE(success);
}

TEST_P(WriteAndReadInteTest, TestPkTimestampType) {
    auto timezone = DateTimeUtils::GetLocalTimezoneName();
    arrow::FieldVector fields = {
        arrow::field("ts_sec", arrow::timestamp(arrow::TimeUnit::SECOND)),
        arrow::field("ts_milli", arrow::timestamp(arrow::TimeUnit::MILLI)),
        arrow::field("ts_micro", arrow::timestamp(arrow::TimeUnit::MICRO)),
        arrow::field("ts_nano", arrow::timestamp(arrow::TimeUnit::NANO)),
        arrow::field("ts_tz_sec", arrow::timestamp(arrow::TimeUnit::SECOND, timezone)),
        arrow::field("ts_tz_milli", arrow::timestamp(arrow::TimeUnit::MILLI, timezone)),
        arrow::field("ts_tz_micro", arrow::timestamp(arrow::TimeUnit::MICRO, timezone)),
        arrow::field("ts_tz_nano", arrow::timestamp(arrow::TimeUnit::NANO, timezone)),
        arrow::field("value", arrow::int32()),
    };
    auto schema = arrow::schema(fields);
    auto [file_format, file_system] = GetParam();
    if (file_format == "mosaic") {
        return;
    }
    std::map<std::string, std::string> options = {{Options::FILE_FORMAT, file_format},
                                                  {Options::TARGET_FILE_SIZE, "1024"},
                                                  {Options::BUCKET, "1"},
                                                  {Options::FILE_SYSTEM, file_system},
                                                  {"orc.timestamp-ltz.legacy.type", "false"}};
    if (file_system == "jindo") {
        options = AddOptionsForJindo(options);
    }
    ASSERT_OK_AND_ASSIGN(
        auto helper, TestHelper::Create(test_dir_, schema, /*partition_keys=*/{},
                                        /*primary_keys=*/
                                        {"ts_sec", "ts_milli", "ts_micro", "ts_nano", "ts_tz_sec",
                                         "ts_tz_milli", "ts_tz_micro", "ts_tz_nano"},
                                        options, /*is_streaming_mode=*/false));
    int64_t commit_identifier = 0;
    std::string data = R"([
["1970-01-01 00:00:01", "1970-01-01 00:00:00.001", "1969-01-01 00:00:00.000001", "1970-01-01 00:00:00.000000001", "1970-01-01 00:00:02", "1970-01-01 00:00:00.002", "1970-01-01 00:00:00.000002", "1970-01-01 00:00:00.000000002", 2],
["1970-01-01 00:00:01", "1969-01-01 00:00:00.003", "1970-01-01 00:00:00.000001", "1970-01-01 00:00:00.000000003", "1970-01-01 00:00:04", "1970-01-01 00:00:00.004", "1970-01-01 00:00:00.000004", "1970-01-01 00:00:00.000000004", 0],
["1970-01-01 00:00:01", "1969-01-01 00:00:00.003", "1970-01-01 00:00:00.000001", "1970-01-01 00:00:00.000000003", "1970-01-01 00:00:04", "1970-01-01 00:00:00.004", "1970-01-01 00:00:00.000004", "1970-01-01 00:00:00.000000005", 1]
    ])";
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RecordBatch> batch,
                         TestHelper::MakeRecordBatch(arrow::struct_(fields), data,
                                                     /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK_AND_ASSIGN(auto commit_msgs,
                         helper->WriteAndCommit(std::move(batch), commit_identifier++,
                                                /*expected_commit_messages=*/std::nullopt));
    arrow::FieldVector fields_with_row_kind = fields;
    fields_with_row_kind.insert(fields_with_row_kind.begin(),
                                arrow::field("_VALUE_KIND", arrow::int8()));
    auto data_type = arrow::struct_(fields_with_row_kind);
    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<Split>> data_splits,
                         helper->NewScan(StartupMode::LatestFull(), /*snapshot_id=*/std::nullopt));
    std::string expected_data = R"([
[0, "1970-01-01 00:00:01", "1969-01-01 00:00:00.003", "1970-01-01 00:00:00.000001", "1970-01-01 00:00:00.000000003", "1970-01-01 00:00:04", "1970-01-01 00:00:00.004", "1970-01-01 00:00:00.000004", "1970-01-01 00:00:00.000000004", 0],
[0, "1970-01-01 00:00:01", "1969-01-01 00:00:00.003", "1970-01-01 00:00:00.000001", "1970-01-01 00:00:00.000000003", "1970-01-01 00:00:04", "1970-01-01 00:00:00.004", "1970-01-01 00:00:00.000004", "1970-01-01 00:00:00.000000005", 1],
[0, "1970-01-01 00:00:01", "1970-01-01 00:00:00.001", "1969-01-01 00:00:00.000001", "1970-01-01 00:00:00.000000001", "1970-01-01 00:00:02", "1970-01-01 00:00:00.002", "1970-01-01 00:00:00.000002", "1970-01-01 00:00:00.000000002", 2]
    ])";
    ASSERT_OK_AND_ASSIGN(bool success,
                         helper->ReadAndCheckResult(data_type, data_splits, expected_data));
    ASSERT_TRUE(success);
}

/// End-to-end coverage for second-precision timestamps nested inside list/struct/map.
/// Parquet has no second-precision timestamp, so the writer stores those leaves as milli and
/// the reader has to convert milli back to second for every nested leaf.
TEST_P(WriteAndReadInteTest, TestAppendNestedTimestampSecondPrecision) {
    auto [file_format, file_system] = GetParam();
    if (file_format == "mosaic" || file_format == "lance") {
        return;
    }
    TimezoneGuard timezone_guard("Asia/Shanghai");
    auto timezone = DateTimeUtils::GetLocalTimezoneName();
    auto event_type = arrow::struct_({
        arrow::field("name", arrow::utf8()),
        arrow::field("ts_sec", arrow::timestamp(arrow::TimeUnit::SECOND)),
        arrow::field("ts_ltz_sec", arrow::timestamp(arrow::TimeUnit::SECOND, timezone)),
    });
    arrow::FieldVector fields = {
        arrow::field("events", arrow::list(arrow::field("element", event_type))),
        arrow::field("marks", arrow::map(arrow::utf8(), arrow::timestamp(arrow::TimeUnit::SECOND))),
    };
    std::map<std::string, std::string> options = {{Options::FILE_FORMAT, file_format},
                                                  {Options::TARGET_FILE_SIZE, "1024"},
                                                  {Options::BUCKET, "-1"},
                                                  {Options::FILE_SYSTEM, file_system},
                                                  {"orc.timestamp-ltz.legacy.type", "false"}};
    if (file_system == "jindo") {
        options = AddOptionsForJindo(options);
    }
    ASSERT_OK_AND_ASSIGN(auto helper, TestHelper::Create(test_dir_, arrow::schema(fields),
                                                         /*partition_keys=*/{}, /*primary_keys=*/{},
                                                         options, /*is_streaming_mode=*/false));
    std::string data = R"([
        [[["e-1", "1970-01-01 00:00:01", "1970-01-01 00:00:02"]],
         [["begin", "1970-01-01 00:00:03"]]],
        [[["e-2", "1970-01-01 00:00:04", null], ["e-3", null, "1970-01-01 00:00:05"]], []],
        [[null], null]
    ])";
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RecordBatch> batch,
                         TestHelper::MakeRecordBatch(arrow::struct_(fields), data,
                                                     /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK(helper->WriteAndCommit(std::move(batch), /*commit_identifier=*/0,
                                     /*expected_commit_messages=*/std::nullopt));

    arrow::FieldVector fields_with_row_kind = fields;
    fields_with_row_kind.insert(fields_with_row_kind.begin(),
                                arrow::field("_VALUE_KIND", arrow::int8()));
    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<Split>> data_splits,
                         helper->NewScan(StartupMode::LatestFull(), /*snapshot_id=*/std::nullopt));
    std::string expected_data = R"([
        [0, [["e-1", "1970-01-01 00:00:01", "1970-01-01 00:00:02"]],
         [["begin", "1970-01-01 00:00:03"]]],
        [0, [["e-2", "1970-01-01 00:00:04", null], ["e-3", null, "1970-01-01 00:00:05"]], []],
        [0, [null], null]
    ])";
    ASSERT_OK_AND_ASSIGN(
        bool success, helper->ReadAndCheckResult(arrow::struct_(fields_with_row_kind), data_splits,
                                                 expected_data));
    ASSERT_TRUE(success);
}

/// End-to-end coverage for TIMESTAMP_LTZ(6) nested inside list/struct/map. The Parquet reader
/// reports LTZ leaves as UTC while the read schema carries the local timezone, so read schema and
/// file schema differ only in the timezone of those leaves; the micro precision stays unchanged.
TEST_P(WriteAndReadInteTest, TestAppendNestedTimestampLtzMicroTimezoneOnly) {
    auto [file_format, file_system] = GetParam();
    if (file_format == "mosaic" || file_format == "lance") {
        return;
    }
    // Pin a non-UTC timezone so the read schema really differs from what the file reports.
    TimezoneGuard timezone_guard("Asia/Shanghai");
    auto timezone = DateTimeUtils::GetLocalTimezoneName();
    auto event_type = arrow::struct_({
        arrow::field("name", arrow::utf8()),
        arrow::field("ts_ltz_micro", arrow::timestamp(arrow::TimeUnit::MICRO, timezone)),
    });
    arrow::FieldVector fields = {
        arrow::field("events", arrow::list(arrow::field("element", event_type))),
        arrow::field("marks",
                     arrow::map(arrow::utf8(), arrow::timestamp(arrow::TimeUnit::MICRO, timezone))),
    };
    std::map<std::string, std::string> options = {{Options::FILE_FORMAT, file_format},
                                                  {Options::TARGET_FILE_SIZE, "1024"},
                                                  {Options::BUCKET, "-1"},
                                                  {Options::FILE_SYSTEM, file_system},
                                                  {"orc.timestamp-ltz.legacy.type", "false"}};
    if (file_system == "jindo") {
        options = AddOptionsForJindo(options);
    }
    ASSERT_OK_AND_ASSIGN(auto helper, TestHelper::Create(test_dir_, arrow::schema(fields),
                                                         /*partition_keys=*/{}, /*primary_keys=*/{},
                                                         options, /*is_streaming_mode=*/false));
    std::string data = R"([
        [[["e-1", "2026-07-16 12:00:00.000001"]], [["begin", "2026-07-16 12:00:00.000002"]]],
        [[["e-2", null], ["e-3", "2026-07-16 12:00:00.000003"]], []],
        [[null], null]
    ])";
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RecordBatch> batch,
                         TestHelper::MakeRecordBatch(arrow::struct_(fields), data,
                                                     /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK(helper->WriteAndCommit(std::move(batch), /*commit_identifier=*/0,
                                     /*expected_commit_messages=*/std::nullopt));

    arrow::FieldVector fields_with_row_kind = fields;
    fields_with_row_kind.insert(fields_with_row_kind.begin(),
                                arrow::field("_VALUE_KIND", arrow::int8()));
    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<Split>> data_splits,
                         helper->NewScan(StartupMode::LatestFull(), /*snapshot_id=*/std::nullopt));
    std::string expected_data = R"([
        [0, [["e-1", "2026-07-16 12:00:00.000001"]], [["begin", "2026-07-16 12:00:00.000002"]]],
        [0, [["e-2", null], ["e-3", "2026-07-16 12:00:00.000003"]], []],
        [0, [null], null]
    ])";
    ASSERT_OK_AND_ASSIGN(
        bool success, helper->ReadAndCheckResult(arrow::struct_(fields_with_row_kind), data_splits,
                                                 expected_data));
    ASSERT_TRUE(success);
}

TEST_P(WriteAndReadInteTest, TestPKWithSequenceFieldInPKField) {
    arrow::FieldVector fields = {
        arrow::field("p1", arrow::utf8()),
        arrow::field("p2", arrow::int32()),
        arrow::field("f1", arrow::int32()),
        arrow::field("f2", arrow::float64()),
    };
    auto schema = arrow::schema(fields);
    auto [file_format, file_system] = GetParam();
    std::map<std::string, std::string> options = {
        {Options::FILE_FORMAT, file_format},
        {Options::TARGET_FILE_SIZE, "1024"},
        {Options::BUCKET, "1"},
        {Options::FILE_SYSTEM, file_system},
        {Options::SEQUENCE_FIELD, "p2"},
        {"orc.read.enable-lazy-decoding", "true"},
        {"orc.dictionary-key-size-threshold", "1"},
    };
    if (file_system == "jindo") {
        options = AddOptionsForJindo(options);
    }
    ASSERT_OK_AND_ASSIGN(auto helper, TestHelper::Create(test_dir_, schema, /*partition_keys=*/{},
                                                         /*primary_keys=*/{"p1", "p2"}, options,
                                                         /*is_streaming_mode=*/true));
    int64_t commit_identifier = 0;
    std::string data_1 = R"([
            ["banana", 2, 12, 13.0],
            ["lucy", 0, 14, 5.2],
            ["dog", 1, 1, 4.1],
            ["banana", 2, 2, 3.0],
            ["mouse", 3, 100, 10.3]
    ])";
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RecordBatch> batch_1,
                         TestHelper::MakeRecordBatch(arrow::struct_(fields), data_1,
                                                     /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK_AND_ASSIGN(auto commit_msgs,
                         helper->WriteAndCommit(std::move(batch_1), commit_identifier++,
                                                /*expected_commit_messages=*/std::nullopt));
    std::string data_2 = R"([
            ["apple", 0, 20, 23.0],
            ["banana", 1, 200, 20.3],
            ["dog", 1, 21, 24.1],
            ["mouse", 3, 200, 20.3]
    ])";
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RecordBatch> batch_2,
                         TestHelper::MakeRecordBatch(arrow::struct_(fields), data_2,
                                                     /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK_AND_ASSIGN(commit_msgs,
                         helper->WriteAndCommit(std::move(batch_2), commit_identifier++,
                                                /*expected_commit_messages=*/std::nullopt));
    arrow::FieldVector fields_with_row_kind = fields;
    fields_with_row_kind.insert(fields_with_row_kind.begin(),
                                arrow::field("_VALUE_KIND", arrow::int8()));
    auto data_type = arrow::struct_(fields_with_row_kind);
    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<Split>> data_splits,
                         helper->NewScan(StartupMode::LatestFull(), /*snapshot_id=*/std::nullopt));
    std::string data = R"([
            [0, "apple", 0, 20, 23.0],
            [0, "banana", 1, 200, 20.3],
            [0, "banana", 2, 2, 3.0],
            [0, "dog", 1, 21, 24.1],
            [0, "lucy", 0, 14, 5.2],
            [0, "mouse", 3, 200, 20.3]
    ])";
    ASSERT_OK_AND_ASSIGN(bool success, helper->ReadAndCheckResult(data_type, data_splits, data));
    ASSERT_TRUE(success);
}

TEST_P(WriteAndReadInteTest, TestPKWithSequenceFieldPartialInPKField) {
    arrow::FieldVector fields = {
        arrow::field("p1", arrow::utf8()),
        arrow::field("p2", arrow::int32()),
        arrow::field("f1", arrow::int32()),
        arrow::field("f2", arrow::float64()),
    };
    auto schema = arrow::schema(fields);
    auto [file_format, file_system] = GetParam();
    std::map<std::string, std::string> options = {
        {Options::FILE_FORMAT, file_format},
        {Options::TARGET_FILE_SIZE, "1024"},
        {Options::BUCKET, "1"},
        {Options::FILE_SYSTEM, file_system},
        {Options::SEQUENCE_FIELD, "p2,f1"},
        {"orc.read.enable-lazy-decoding", "true"},
        {"orc.dictionary-key-size-threshold", "1"},
    };
    if (file_system == "jindo") {
        options = AddOptionsForJindo(options);
    }
    ASSERT_OK_AND_ASSIGN(auto helper, TestHelper::Create(test_dir_, schema, /*partition_keys=*/{},
                                                         /*primary_keys=*/{"p1", "p2"}, options,
                                                         /*is_streaming_mode=*/true));
    int64_t commit_identifier = 0;
    std::string data_1 = R"([
            ["banana", 2, 12, 13.0],
            ["lucy", 0, 14, 5.2],
            ["dog", 1, 1, 4.1],
            ["banana", 2, 2, 3.0],
            ["mouse", 3, 100, 10.3]
    ])";
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RecordBatch> batch_1,
                         TestHelper::MakeRecordBatch(arrow::struct_(fields), data_1,
                                                     /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK_AND_ASSIGN(auto commit_msgs,
                         helper->WriteAndCommit(std::move(batch_1), commit_identifier++,
                                                /*expected_commit_messages=*/std::nullopt));
    std::string data_2 = R"([
            ["apple", 0, 20, 23.0],
            ["banana", 1, 200, 20.3],
            ["dog", 1, 21, 24.1],
            ["mouse", 3, 10, 20.3]
    ])";
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RecordBatch> batch_2,
                         TestHelper::MakeRecordBatch(arrow::struct_(fields), data_2,
                                                     /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK_AND_ASSIGN(commit_msgs,
                         helper->WriteAndCommit(std::move(batch_2), commit_identifier++,
                                                /*expected_commit_messages=*/std::nullopt));
    arrow::FieldVector fields_with_row_kind = fields;
    fields_with_row_kind.insert(fields_with_row_kind.begin(),
                                arrow::field("_VALUE_KIND", arrow::int8()));
    auto data_type = arrow::struct_(fields_with_row_kind);
    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<Split>> data_splits,
                         helper->NewScan(StartupMode::LatestFull(), /*snapshot_id=*/std::nullopt));
    std::string data = R"([
            [0, "apple", 0, 20, 23.0],
            [0, "banana", 1, 200, 20.3],
            [0, "banana", 2, 12, 13.0],
            [0, "dog", 1, 21, 24.1],
            [0, "lucy", 0, 14, 5.2],
            [0, "mouse", 3, 100, 10.3]
    ])";
    ASSERT_OK_AND_ASSIGN(bool success, helper->ReadAndCheckResult(data_type, data_splits, data));
    ASSERT_TRUE(success);
}

TEST_P(WriteAndReadInteTest, TestWriteSamePartitionTwiceWithAllBasicTypesForAppend) {
    arrow::FieldVector fields = {
        arrow::field("f_bool", arrow::boolean()), arrow::field("f_int8", arrow::int8()),
        arrow::field("f_int16", arrow::int16()),  arrow::field("f_int32", arrow::int32()),
        arrow::field("f_int64", arrow::int64()),  arrow::field("f_string", arrow::utf8()),
        arrow::field("f_date", arrow::date32()),  arrow::field("f_value", arrow::int32())};
    auto schema = arrow::schema(fields);
    auto [file_format, file_system] = GetParam();
    std::map<std::string, std::string> options = {
        {Options::FILE_FORMAT, file_format},
        {Options::TARGET_FILE_SIZE, "1024"},
        {Options::BUCKET, "1"},
        {Options::BUCKET_KEY, "f_value"},
        {Options::FILE_SYSTEM, file_system},
        {Options::PARTITION_GENERATE_LEGACY_NAME, "false"},
        {Options::PARTITION_DEFAULT_NAME, "null"}};
    if (file_system == "jindo") {
        options = AddOptionsForJindo(options);
    }
    ASSERT_OK_AND_ASSIGN(
        auto helper, TestHelper::Create(test_dir_, schema,
                                        /*partition_keys=*/
                                        {"f_bool", "f_int8", "f_int16", "f_int32", "f_int64",
                                         "f_string", "f_date"},
                                        /*primary_keys=*/{}, options, /*is_streaming_mode=*/true));
    int64_t commit_identifier = 0;

    {
        std::map<std::string, std::string> partition_map = {
            {"f_bool", "true"},      {"f_int8", "1"},       {"f_int16", "100"},
            {"f_int32", "10000"},    {"f_int64", "100000"}, {"f_string", "hello"},
            {"f_date", "1970-01-02"}};

        // First write to the same partition
        std::string data1 = R"([
            [true, 1, 100, 10000, 100000, "hello", 1, 10],
            [true, 1, 100, 10000, 100000, "hello", 1, 20]
    ])";
        ASSERT_OK_AND_ASSIGN(
            std::unique_ptr<RecordBatch> batch1,
            TestHelper::MakeRecordBatch(arrow::struct_(fields), data1, partition_map,
                                        /*bucket=*/0, {}));
        ASSERT_OK_AND_ASSIGN(auto commit_msgs,
                             helper->WriteAndCommit(std::move(batch1), commit_identifier++,
                                                    /*expected_commit_messages=*/std::nullopt));

        // Second write to the same partition
        std::string data2 = R"([
            [true, 1, 100, 10000, 100000, "hello", 1, 30],
            [true, 1, 100, 10000, 100000, "hello", 1, 40]
    ])";
        ASSERT_OK_AND_ASSIGN(
            std::unique_ptr<RecordBatch> batch2,
            TestHelper::MakeRecordBatch(arrow::struct_(fields), data2, partition_map,
                                        /*bucket=*/0, {}));
        ASSERT_OK_AND_ASSIGN(commit_msgs,
                             helper->WriteAndCommit(std::move(batch2), commit_identifier++,
                                                    /*expected_commit_messages=*/std::nullopt));
    }
    {
        // write all null for partition fields
        std::map<std::string, std::string> partition_map = {
            {"f_bool", "null"},  {"f_int8", "null"},   {"f_int16", "null"}, {"f_int32", "null"},
            {"f_int64", "null"}, {"f_string", "null"}, {"f_date", "null"}};

        // First write to the same partition
        std::string data1 = R"([
            [null, null, null, null, null, null, null, 50]
    ])";
        ASSERT_OK_AND_ASSIGN(
            std::unique_ptr<RecordBatch> batch1,
            TestHelper::MakeRecordBatch(arrow::struct_(fields), data1, partition_map,
                                        /*bucket=*/0, {}));
        ASSERT_OK_AND_ASSIGN(auto commit_msgs,
                             helper->WriteAndCommit(std::move(batch1), commit_identifier++,
                                                    /*expected_commit_messages=*/std::nullopt));

        // Second write to the same partition
        std::string data2 = R"([
            [null, null, null, null, null, null, null, 60]
    ])";
        ASSERT_OK_AND_ASSIGN(
            std::unique_ptr<RecordBatch> batch2,
            TestHelper::MakeRecordBatch(arrow::struct_(fields), data2, partition_map,
                                        /*bucket=*/0, {}));
        ASSERT_OK_AND_ASSIGN(commit_msgs,
                             helper->WriteAndCommit(std::move(batch2), commit_identifier++,
                                                    /*expected_commit_messages=*/std::nullopt));
    }
    // Read and verify
    arrow::FieldVector fields_with_row_kind = fields;
    fields_with_row_kind.insert(fields_with_row_kind.begin(),
                                arrow::field("_VALUE_KIND", arrow::int8()));
    auto data_type = arrow::struct_(fields_with_row_kind);
    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<Split>> data_splits,
                         helper->NewScan(StartupMode::LatestFull(), /*snapshot_id=*/std::nullopt));
    std::string expected_data = R"([
            [0, true, 1, 100, 10000, 100000, "hello", 1, 10],
            [0, true, 1, 100, 10000, 100000, "hello", 1, 20],
            [0, true, 1, 100, 10000, 100000, "hello", 1, 30],
            [0, true, 1, 100, 10000, 100000, "hello", 1, 40],
            [0, null, null, null, null, null, null, null, 50],
            [0, null, null, null, null, null, null, null, 60]
    ])";
    ASSERT_OK_AND_ASSIGN(bool success,
                         helper->ReadAndCheckResult(data_type, data_splits, expected_data));
    ASSERT_TRUE(success);
}

TEST_P(WriteAndReadInteTest, TestWriteSamePartitionTwiceWithAllBasicTypesForPk) {
    arrow::FieldVector fields = {
        arrow::field("f_bool", arrow::boolean()), arrow::field("f_int8", arrow::int8()),
        arrow::field("f_int16", arrow::int16()),  arrow::field("f_int32", arrow::int32()),
        arrow::field("f_int64", arrow::int64()),  arrow::field("f_string", arrow::utf8()),
        arrow::field("f_date", arrow::date32()),  arrow::field("f_value", arrow::int32()),
        arrow::field("pk", arrow::utf8())};
    auto schema = arrow::schema(fields);
    auto [file_format, file_system] = GetParam();
    std::map<std::string, std::string> options = {{Options::FILE_FORMAT, file_format},
                                                  {Options::TARGET_FILE_SIZE, "1024"},
                                                  {Options::BUCKET, "1"},
                                                  {Options::FILE_SYSTEM, file_system},
                                                  {Options::PARTITION_GENERATE_LEGACY_NAME, "true"},
                                                  {Options::PARTITION_DEFAULT_NAME, "null"}};
    if (file_system == "jindo") {
        options = AddOptionsForJindo(options);
    }
    ASSERT_OK_AND_ASSIGN(
        auto helper,
        TestHelper::Create(
            test_dir_, schema,
            /*partition_keys=*/
            {"f_bool", "f_int8", "f_int16", "f_int32", "f_int64", "f_string", "f_date"},
            /*primary_keys=*/
            {"pk", "f_bool", "f_int8", "f_int16", "f_int32", "f_int64", "f_string", "f_date"},
            options, /*is_streaming_mode=*/true));
    int64_t commit_identifier = 0;

    {
        std::map<std::string, std::string> partition_map = {
            {"f_bool", "true"},      {"f_int8", "1"},       {"f_int16", "100"},
            {"f_int32", "10000"},    {"f_int64", "100000"}, {"f_string", "hello"},
            {"f_date", "1970-01-02"}};

        // First write to the same partition
        std::string data1 = R"([
            [true, 1, 100, 10000, 100000,"hello", 1, 10, "pk1"],
            [true, 1, 100, 10000, 100000,"hello", 1, 20, "pk2"]
    ])";
        ASSERT_OK_AND_ASSIGN(
            std::unique_ptr<RecordBatch> batch1,
            TestHelper::MakeRecordBatch(arrow::struct_(fields), data1, partition_map,
                                        /*bucket=*/0, {}));
        ASSERT_OK_AND_ASSIGN(auto commit_msgs,
                             helper->WriteAndCommit(std::move(batch1), commit_identifier++,
                                                    /*expected_commit_messages=*/std::nullopt));

        // Second write to the same partition
        std::string data2 = R"([
            [true, 1, 100, 10000, 100000,"hello", 1, 30, "pk1"],
            [true, 1, 100, 10000, 100000,"hello", 1, 40, "pk3"]
    ])";
        ASSERT_OK_AND_ASSIGN(
            std::unique_ptr<RecordBatch> batch2,
            TestHelper::MakeRecordBatch(arrow::struct_(fields), data2, partition_map,
                                        /*bucket=*/0, {}));
        ASSERT_OK_AND_ASSIGN(commit_msgs,
                             helper->WriteAndCommit(std::move(batch2), commit_identifier++,
                                                    /*expected_commit_messages=*/std::nullopt));
    }
    // Read and verify
    arrow::FieldVector fields_with_row_kind = fields;
    fields_with_row_kind.insert(fields_with_row_kind.begin(),
                                arrow::field("_VALUE_KIND", arrow::int8()));
    auto data_type = arrow::struct_(fields_with_row_kind);
    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<Split>> data_splits,
                         helper->NewScan(StartupMode::LatestFull(), /*snapshot_id=*/std::nullopt));
    std::string expected_data = R"([
            [0, true, 1, 100, 10000, 100000, "hello", 1, 30, "pk1"],
            [0, true, 1, 100, 10000, 100000, "hello", 1, 20, "pk2"],
            [0, true, 1, 100, 10000, 100000, "hello", 1, 40, "pk3"]
    ])";
    ASSERT_OK_AND_ASSIGN(bool success,
                         helper->ReadAndCheckResult(data_type, data_splits, expected_data));
    ASSERT_TRUE(success);
}

TEST_P(WriteAndReadInteTest, TestCharVarcharBinaryVarbinaryTypes) {
    auto [file_format, file_system] = GetParam();
    if (file_format == "avro") {
        return;
    }
    arrow::FieldVector fields = {
        arrow::field("c", arrow::utf8()),
        arrow::field("vc", arrow::utf8()),
        arrow::field("b", arrow::binary()),
        arrow::field("vb", arrow::binary()),
    };
    std::map<std::string, std::string> options = {
        {Options::FILE_FORMAT, file_format},
        {Options::TARGET_FILE_SIZE, "1024"},
        {Options::BUCKET, "-1"},
        {Options::FILE_SYSTEM, file_system},
    };
    if (file_system == "jindo") {
        options = AddOptionsForJindo(options);
    }
    ASSERT_OK_AND_ASSIGN(
        auto helper, TestHelper::Create(test_dir_, arrow::schema(fields), /*partition_keys=*/{},
                                        /*primary_keys=*/{}, options, /*is_streaming_mode=*/false));

    ASSERT_OK(WriteNextSchemaWithRawFieldTypes(R"json([
        { "id" : 0, "name" : "c", "type" : "CHAR(10)" },
        { "id" : 1, "name" : "vc", "type" : "VARCHAR(20)" },
        { "id" : 2, "name" : "b", "type" : "BINARY(10)" },
        { "id" : 3, "name" : "vb", "type" : "VARBINARY(20)" }
    ])json",
                                               /*highest_field_id=*/3));
    helper.reset();
    ASSERT_OK_AND_ASSIGN(helper,
                         TestHelper::Create(PathUtil::JoinPath(test_dir_, "foo.db/bar"), options,
                                            /*is_streaming_mode=*/false));

    std::string data = R"([
        ["alice", "hello world", "abc", "xyz123"],
        [null, null, null, null]
    ])";
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RecordBatch> batch,
                         TestHelper::MakeRecordBatch(arrow::struct_(fields), data,
                                                     /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK(helper->WriteAndCommit(std::move(batch), /*commit_identifier=*/0,
                                     /*expected_commit_messages=*/std::nullopt));

    arrow::FieldVector fields_with_row_kind = fields;
    fields_with_row_kind.insert(fields_with_row_kind.begin(),
                                arrow::field("_VALUE_KIND", arrow::int8()));
    auto data_type = arrow::struct_(fields_with_row_kind);
    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<Split>> data_splits,
                         helper->NewScan(StartupMode::LatestFull(), /*snapshot_id=*/std::nullopt));
    std::string expected_data = R"([
        [0, "alice", "hello world", "abc", "xyz123"],
        [0, null, null, null, null]
    ])";
    ASSERT_OK_AND_ASSIGN(bool success,
                         helper->ReadAndCheckResult(data_type, data_splits, expected_data));
    ASSERT_TRUE(success);
}

std::vector<std::pair<std::string, std::string>> GetTestValuesForWriteAndReadInteTest() {
    std::vector<std::pair<std::string, std::string>> values = {{"parquet", "local"}};
#ifdef PAIMON_ENABLE_MOSAIC
    values.emplace_back("mosaic", "local");
#endif
#ifdef PAIMON_ENABLE_LANCE
    values.emplace_back("lance", "local");
#endif
#if defined(PAIMON_ENABLE_NETWORK_TESTS) && defined(PAIMON_ENABLE_JINDO)
    values.emplace_back("parquet", "jindo");
#endif
#ifdef PAIMON_ENABLE_ORC
    values.emplace_back("orc", "local");
#endif
#ifdef PAIMON_ENABLE_AVRO
    values.emplace_back("avro", "local");
#endif
    return values;
}

/// End-to-end test for parquet page-level filtering with a PK table.
/// Writes data with page index enabled and small page size so multiple pages are created,
/// then reads with a PK equality predicate and verifies only matching rows are returned.
TEST_P(WriteAndReadInteTest, TestPKWithParquetPageIndexFilter) {
    auto [file_format, file_system] = GetParam();
    if (file_format != "parquet" || file_system != "local") {
        return;
    }

    auto test_dir = UniqueTestDirectory::Create("local");
    arrow::FieldVector fields = {
        arrow::field("f0", arrow::utf8()), arrow::field("f1", arrow::utf8()),
        arrow::field("f2", arrow::int32()), arrow::field("f3", arrow::float64())};
    auto schema = arrow::schema(fields);
    std::map<std::string, std::string> options = {
        {Options::FILE_FORMAT, "parquet"},
        {Options::TARGET_FILE_SIZE, "1048576"},
        {Options::BUCKET, "1"},
        {Options::FILE_SYSTEM, "local"},
        // Force exactly one row per parquet page. Parquet's writer checks the page
        // byte threshold only after every `write_batch_size` values, so the default
        // batch=1024 packs all rows into a single page regardless of page.size.
        // write.batch-size=1 + page.size=1 + no dictionary together guarantee that
        // every value triggers a page flush, giving ColumnIndexFilter pages whose
        // min == max == that row's value. With predicate f0="Alice", exactly one
        // page survives page pruning, so the reader emits exactly one row -- and
        // that result is attributable purely to page filtering (no row-level
        // filter is enabled below).
        {Options::WRITE_BATCH_SIZE, "1"},
        {"parquet.page.size", "1"},
        {"parquet.enable.dictionary", "false"},
        {"parquet.write.enable-page-index", "true"},
    };
    ASSERT_OK_AND_ASSIGN(auto helper,
                         TestHelper::Create(test_dir->Str(), schema, /*partition_keys=*/{"f1"},
                                            /*primary_keys=*/{"f0", "f1"}, options,
                                            /*is_streaming_mode=*/true));
    std::string table_path = test_dir->Str() + "/foo.db/bar";
    int64_t commit_identifier = 0;

    // Write data: 12 rows across 2 partitions
    std::string data_p1 = R"([
        ["Alice", "p1", 10, 1.1],
        ["Bob", "p1", 20, 2.2],
        ["Cathy", "p1", 30, 3.3],
        ["David", "p1", 40, 4.4],
        ["Emily", "p1", 50, 5.5],
        ["Frank", "p1", 60, 6.6]
    ])";
    std::string data_p2 = R"([
        ["Grace", "p2", 70, 7.7],
        ["Helen", "p2", 80, 8.8],
        ["Ivan", "p2", 90, 9.9],
        ["Jack", "p2", 100, 10.1],
        ["Kate", "p2", 110, 11.2],
        ["Lucy", "p2", 120, 12.3]
    ])";
    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<RecordBatch> batch_p1,
        TestHelper::MakeRecordBatch(arrow::struct_(fields), data_p1,
                                    /*partition_map=*/{{"f1", "p1"}}, /*bucket=*/0, {}));
    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<RecordBatch> batch_p2,
        TestHelper::MakeRecordBatch(arrow::struct_(fields), data_p2,
                                    /*partition_map=*/{{"f1", "p2"}}, /*bucket=*/0, {}));
    ASSERT_OK_AND_ASSIGN(auto commit_msgs_1,
                         helper->WriteAndCommit(std::move(batch_p1), commit_identifier++,
                                                /*expected_commit_messages=*/std::nullopt));
    ASSERT_OK_AND_ASSIGN(auto commit_msgs_2,
                         helper->WriteAndCommit(std::move(batch_p2), commit_identifier++,
                                                /*expected_commit_messages=*/std::nullopt));

    // Scan with PK predicate: f0 = "Alice"
    std::string literal_str = "Alice";
    auto predicate = PredicateBuilder::Equal(
        /*field_index=*/0, /*field_name=*/"f0", FieldType::STRING,
        Literal(FieldType::STRING, literal_str.data(), literal_str.size()));

    ScanContextBuilder scan_context_builder(table_path);
    scan_context_builder.AddOption(Options::SCAN_MODE, StartupMode::LatestFull().ToString())
        .SetPredicate(predicate);
    ASSERT_OK_AND_ASSIGN(auto scan_context, scan_context_builder.Finish());
    ASSERT_OK_AND_ASSIGN(auto table_scan, TableScan::Create(std::move(scan_context)));
    ASSERT_OK_AND_ASSIGN(auto result_plan, table_scan->CreatePlan());
    ASSERT_EQ(result_plan->SnapshotId().value(), 2);
    ASSERT_FALSE(result_plan->Splits().empty());

    // Read with predicate but WITHOUT EnablePredicateFilter -- so any narrowing
    // of the result is attributable to split/file/RG/page pruning, not to a
    // post-read row-level filter. This is what makes the exact assertion below
    // meaningful as a check that page-index filtering is wired and working.
    ReadContextBuilder read_context_builder(table_path);
    read_context_builder.SetPredicate(predicate);
    ASSERT_OK_AND_ASSIGN(auto read_context, read_context_builder.Finish());
    ASSERT_OK_AND_ASSIGN(auto table_read, TableRead::Create(std::move(read_context)));
    ASSERT_OK_AND_ASSIGN(auto batch_reader, table_read->CreateReader(result_plan->Splits()));
    ASSERT_OK_AND_ASSIGN(auto read_result,
                         ReadResultCollector::CollectResult(std::move(batch_reader)));

    // Expected: p2 file is pruned by file-level min/max key stats (f0 range
    // [Grace, Lucy] doesn't overlap "Alice"). Inside p1's file, write.batch-size=1
    // + page.size=1 produces one row per page, so page-index filter keeps only
    // the page whose min == max == "Alice" -- one row.
    arrow::FieldVector fields_with_row_kind = fields;
    fields_with_row_kind.insert(fields_with_row_kind.begin(),
                                arrow::field("_VALUE_KIND", arrow::int8()));
    auto expected_data_type = arrow::struct_(fields_with_row_kind);
    auto expected = std::make_shared<arrow::ChunkedArray>(
        arrow::ipc::internal::json::ArrayFromJSON(expected_data_type, R"([
[0, "Alice", "p1", 10, 1.1]
])")
            .ValueOrDie());
    ASSERT_TRUE(expected->Equals(read_result)) << read_result->ToString();
}

/// End-to-end test for parquet page-level filtering on an append-only table.
/// Append-only tables read parquet files directly without PK merge, so the result
/// reflects exactly what survives row-group and page-index pruning.
TEST_P(WriteAndReadInteTest, TestAppendWithParquetPageIndexFilter) {
    auto [file_format, file_system] = GetParam();
    if (file_format != "parquet" || file_system != "local") {
        return;
    }

    auto test_dir = UniqueTestDirectory::Create("local");
    arrow::FieldVector fields = {
        arrow::field("f0", arrow::utf8()), arrow::field("f1", arrow::utf8()),
        arrow::field("f2", arrow::int32()), arrow::field("f3", arrow::float64())};
    auto schema = arrow::schema(fields);
    std::map<std::string, std::string> options = {
        {Options::FILE_FORMAT, "parquet"},
        {Options::TARGET_FILE_SIZE, "1048576"},
        {Options::BUCKET, "-1"},
        {Options::FILE_SYSTEM, "local"},
        // Force exactly one row per parquet page (see the PK variant for why these
        // three options together are required). With one row per page,
        // ColumnIndexFilter keeps only the page whose min == max == "Alice", and
        // without row-level filter the reader output is precisely that one row.
        {Options::WRITE_BATCH_SIZE, "1"},
        {"parquet.page.size", "1"},
        {"parquet.enable.dictionary", "false"},
        {"parquet.write.enable-page-index", "true"},
    };
    ASSERT_OK_AND_ASSIGN(auto helper,
                         TestHelper::Create(test_dir->Str(), schema, /*partition_keys=*/{"f1"},
                                            /*primary_keys=*/{}, options,
                                            /*is_streaming_mode=*/true));
    std::string table_path = test_dir->Str() + "/foo.db/bar";
    int64_t commit_identifier = 0;

    // Write data: 12 rows across 2 partitions.
    std::string data_p1 = R"([
        ["Alice", "p1", 10, 1.1],
        ["Bob", "p1", 20, 2.2],
        ["Cathy", "p1", 30, 3.3],
        ["David", "p1", 40, 4.4],
        ["Emily", "p1", 50, 5.5],
        ["Frank", "p1", 60, 6.6]
    ])";
    std::string data_p2 = R"([
        ["Grace", "p2", 70, 7.7],
        ["Helen", "p2", 80, 8.8],
        ["Ivan", "p2", 90, 9.9],
        ["Jack", "p2", 100, 10.1],
        ["Kate", "p2", 110, 11.2],
        ["Lucy", "p2", 120, 12.3]
    ])";
    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<RecordBatch> batch_p1,
        TestHelper::MakeRecordBatch(arrow::struct_(fields), data_p1,
                                    /*partition_map=*/{{"f1", "p1"}}, /*bucket=*/0, {}));
    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<RecordBatch> batch_p2,
        TestHelper::MakeRecordBatch(arrow::struct_(fields), data_p2,
                                    /*partition_map=*/{{"f1", "p2"}}, /*bucket=*/0, {}));
    ASSERT_OK_AND_ASSIGN(auto commit_msgs_1,
                         helper->WriteAndCommit(std::move(batch_p1), commit_identifier++,
                                                /*expected_commit_messages=*/std::nullopt));
    ASSERT_OK_AND_ASSIGN(auto commit_msgs_2,
                         helper->WriteAndCommit(std::move(batch_p2), commit_identifier++,
                                                /*expected_commit_messages=*/std::nullopt));

    // Predicate: f0 = "Alice"
    std::string literal_str = "Alice";
    auto predicate = PredicateBuilder::Equal(
        /*field_index=*/0, /*field_name=*/"f0", FieldType::STRING,
        Literal(FieldType::STRING, literal_str.data(), literal_str.size()));

    ScanContextBuilder scan_context_builder(table_path);
    scan_context_builder.AddOption(Options::SCAN_MODE, StartupMode::LatestFull().ToString())
        .SetPredicate(predicate);
    ASSERT_OK_AND_ASSIGN(auto scan_context, scan_context_builder.Finish());
    ASSERT_OK_AND_ASSIGN(auto table_scan, TableScan::Create(std::move(scan_context)));
    ASSERT_OK_AND_ASSIGN(auto result_plan, table_scan->CreatePlan());
    ASSERT_EQ(result_plan->SnapshotId().value(), 2);
    ASSERT_FALSE(result_plan->Splits().empty());

    // Read with predicate but WITHOUT EnablePredicateFilter, so the narrowing
    // observed below is attributable to page-index filtering rather than a
    // post-read row-level filter.
    ReadContextBuilder read_context_builder(table_path);
    read_context_builder.SetPredicate(predicate);
    ASSERT_OK_AND_ASSIGN(auto read_context, read_context_builder.Finish());
    ASSERT_OK_AND_ASSIGN(auto table_read, TableRead::Create(std::move(read_context)));
    ASSERT_OK_AND_ASSIGN(auto batch_reader, table_read->CreateReader(result_plan->Splits()));
    ASSERT_OK_AND_ASSIGN(auto read_result,
                         ReadResultCollector::CollectResult(std::move(batch_reader)));

    // Partition p2's row groups don't overlap "Alice" (min/max f0 in [Grace, Lucy]),
    // so the whole file is skipped. Within p1, page-index pruning narrows down to the
    // page containing "Alice". With no PK merge, the result is exactly that one row.
    arrow::FieldVector fields_with_row_kind = fields;
    fields_with_row_kind.insert(fields_with_row_kind.begin(),
                                arrow::field("_VALUE_KIND", arrow::int8()));
    auto expected_data_type = arrow::struct_(fields_with_row_kind);
    auto expected = std::make_shared<arrow::ChunkedArray>(
        arrow::ipc::internal::json::ArrayFromJSON(expected_data_type, R"([
[0, "Alice", "p1", 10, 1.1]
])")
            .ValueOrDie());
    ASSERT_TRUE(expected->Equals(read_result)) << read_result->ToString();
}

/// Reproduces the prefetch + parquet page-index filter failure: the predicate keeps only the last
/// page of RG1, RG2 and RG3, so the prefetch reader ends up seeking to a row in the middle of a row
/// group, which FileReaderWrapper::SeekToRow rejects.
TEST_P(WriteAndReadInteTest, TestAppendWithParquetPageIndexFilterAndPrefetch) {
    auto [file_format, file_system] = GetParam();
    if (file_format != "parquet" || file_system != "local") {
        return;
    }

    auto test_dir = UniqueTestDirectory::Create("local");
    arrow::FieldVector fields = {arrow::field("f0", arrow::int32()),
                                 arrow::field("f1", arrow::utf8())};
    auto schema = arrow::schema(fields);
    std::map<std::string, std::string> options = {
        {Options::FILE_FORMAT, "parquet"},
        {Options::TARGET_FILE_SIZE, "1048576"},
        {Options::BUCKET, "-1"},
        {Options::FILE_SYSTEM, "local"},
        // One row per page (see TestAppendWithParquetPageIndexFilter for why these three
        // options are needed together) and 4 rows per row group, so the 16 rows below end up
        // in 4 row groups of 4 single-row pages.
        {Options::WRITE_BATCH_SIZE, "1"},
        {"parquet.page.size", "1"},
        {"parquet.enable.dictionary", "false"},
        {"parquet.write.enable-page-index", "true"},
        {"parquet.write.max-row-group-length", "4"},
        {"parquet.read.enable-page-index-filter", "true"},
    };
    ASSERT_OK_AND_ASSIGN(
        auto helper, TestHelper::Create(test_dir->Str(), schema, /*partition_keys=*/{},
                                        /*primary_keys=*/{}, options, /*is_streaming_mode=*/true));
    std::string table_path = test_dir->Str() + "/foo.db/bar";

    std::string data = R"([
        [0, "v0"],   [1, "v1"],   [2, "v2"],   [3, "v3"],
        [4, "v4"],   [5, "v5"],   [6, "v6"],   [7, "v7"],
        [8, "v8"],   [9, "v9"],   [10, "v10"], [11, "v11"],
        [12, "v12"], [13, "v13"], [14, "v14"], [15, "v15"]
    ])";
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RecordBatch> batch,
                         TestHelper::MakeRecordBatch(arrow::struct_(fields), data,
                                                     /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK(helper->WriteAndCommit(std::move(batch), /*commit_identifier=*/0,
                                     /*expected_commit_messages=*/std::nullopt));

    // Keep only the last row of RG1, RG2 and RG3, so each row group is partially matched and its
    // first selected row is 3 rows behind the row group start.
    auto predicate = PredicateBuilder::In(/*field_index=*/0, /*field_name=*/"f0", FieldType::INT,
                                          {Literal(7), Literal(11), Literal(15)});
    ASSERT_TRUE(predicate);

    ScanContextBuilder scan_context_builder(table_path);
    scan_context_builder.SetOptions(options)
        .AddOption(Options::SCAN_MODE, StartupMode::LatestFull().ToString())
        .SetPredicate(predicate);
    ASSERT_OK_AND_ASSIGN(auto scan_context, scan_context_builder.Finish());
    ASSERT_OK_AND_ASSIGN(auto table_scan, TableScan::Create(std::move(scan_context)));
    ASSERT_OK_AND_ASSIGN(auto result_plan, table_scan->CreatePlan());
    ASSERT_FALSE(result_plan->Splits().empty());

    // The row group aligned read ranges still cover RG0 although the predicate pruned that row
    // group, and 2 sub readers take the ranges round robin. The reader0 owning RG0's range
    // therefore finds no data for it and skips ahead into the next row group it owns, whose first
    // selected row sits in the middle of that row group. Row level filtering stays off: the
    // expected rows below are exactly what page-index filtering selects.
    ReadContextBuilder read_context_builder(table_path);
    read_context_builder.SetOptions(options)
        .SetPredicate(predicate)
        .EnablePrefetch(true)
        .SetPrefetchMaxParallelNum(2)
        .SetPrefetchBatchCount(3)
        .AddOption("test.enable-adaptive-prefetch-strategy", "false");
    ASSERT_OK_AND_ASSIGN(auto read_context, read_context_builder.Finish());
    ASSERT_OK_AND_ASSIGN(auto table_read, TableRead::Create(std::move(read_context)));
    ASSERT_OK_AND_ASSIGN(auto batch_reader, table_read->CreateReader(result_plan->Splits()));
    ASSERT_OK_AND_ASSIGN(auto read_result,
                         ReadResultCollector::CollectResult(std::move(batch_reader)));

    arrow::FieldVector fields_with_row_kind = fields;
    fields_with_row_kind.insert(fields_with_row_kind.begin(),
                                arrow::field("_VALUE_KIND", arrow::int8()));
    auto expected_data_type = arrow::struct_(fields_with_row_kind);
    auto expected = std::make_shared<arrow::ChunkedArray>(
        arrow::ipc::internal::json::ArrayFromJSON(expected_data_type, R"([
[0, 7, "v7"], [0, 11, "v11"], [0, 15, "v15"]
])")
            .ValueOrDie());
    ASSERT_TRUE(expected->Equals(read_result)) << read_result->ToString();
}

TEST_P(WriteAndReadInteTest, TestAppendWithParquetMetadataCache) {
    auto [file_format, file_system] = GetParam();
    if (file_format != "parquet" || file_system != "local") {
        return;
    }

    auto test_dir = UniqueTestDirectory::Create("local");
    arrow::FieldVector fields = {arrow::field("f0", arrow::utf8()),
                                 arrow::field("f1", arrow::int32())};
    auto schema = arrow::schema(fields);
    std::map<std::string, std::string> options = {
        {Options::FILE_FORMAT, "parquet"},
        {Options::TARGET_FILE_SIZE, "1048576"},
        {Options::BUCKET, "-1"},
        {Options::FILE_SYSTEM, "local"},
    };
    ASSERT_OK_AND_ASSIGN(
        auto helper, TestHelper::Create(test_dir->Str(), schema, /*partition_keys=*/{},
                                        /*primary_keys=*/{}, options, /*is_streaming_mode=*/true));
    std::string table_path = test_dir->Str() + "/foo.db/bar";

    std::string data = R"([
        ["banana", 2],
        ["dog", 1],
        ["lucy", 14],
        ["mouse", 100]
    ])";
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RecordBatch> batch,
                         TestHelper::MakeRecordBatch(arrow::struct_(fields), data,
                                                     /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK_AND_ASSIGN(auto commit_msgs,
                         helper->WriteAndCommit(std::move(batch), /*commit_identifier=*/0,
                                                /*expected_commit_messages=*/std::nullopt));

    arrow::FieldVector fields_with_row_kind = fields;
    fields_with_row_kind.insert(fields_with_row_kind.begin(),
                                arrow::field("_VALUE_KIND", arrow::int8()));
    auto expected_data_type = arrow::struct_(fields_with_row_kind);
    auto expected = std::make_shared<arrow::ChunkedArray>(
        arrow::ipc::internal::json::ArrayFromJSON(expected_data_type, R"([
            [0, "banana", 2],
            [0, "dog", 1],
            [0, "lucy", 14],
            [0, "mouse", 100]
        ])")
            .ValueOrDie());

    auto cache =
        std::make_shared<CountingRoutingCache>(CacheKind::DATA_FILE_FOOTER, 128 * 1024 * 1024);
    auto read_once = [&]() -> Result<bool> {
        ScanContextBuilder scan_context_builder(table_path);
        scan_context_builder.AddOption(Options::SCAN_MODE, StartupMode::LatestFull().ToString());
        PAIMON_ASSIGN_OR_RAISE(auto scan_context, scan_context_builder.Finish());
        PAIMON_ASSIGN_OR_RAISE(auto table_scan, TableScan::Create(std::move(scan_context)));
        PAIMON_ASSIGN_OR_RAISE(auto result_plan, table_scan->CreatePlan());
        if (result_plan->SnapshotId() != std::optional<int64_t>(1)) {
            return Status::Invalid("unexpected snapshot id");
        }
        if (result_plan->Splits().empty()) {
            return Status::Invalid("no splits found");
        }

        ReadContextBuilder read_context_builder(table_path);
        read_context_builder.WithCache(cache);
        PAIMON_ASSIGN_OR_RAISE(auto read_context, read_context_builder.Finish());
        PAIMON_ASSIGN_OR_RAISE(auto table_read, TableRead::Create(std::move(read_context)));
        PAIMON_ASSIGN_OR_RAISE(auto batch_reader, table_read->CreateReader(result_plan->Splits()));
        PAIMON_ASSIGN_OR_RAISE(auto read_result,
                               ReadResultCollector::CollectResult(std::move(batch_reader)));
        if (!read_result) {
            return Status::Invalid("read result is null");
        }
        return expected->Equals(read_result);
    };

    ASSERT_OK_AND_ASSIGN(bool first_success, read_once());
    ASSERT_TRUE(first_success);
    ASSERT_EQ(1, cache->GetCount());
    ASSERT_EQ(1, cache->SupplierCallCount());
    ASSERT_EQ(1, cache->Size());
    ASSERT_EQ(CacheKind::DATA_FILE_FOOTER, cache->LastKind());

    ASSERT_OK_AND_ASSIGN(bool second_success, read_once());
    ASSERT_TRUE(second_success);
    ASSERT_EQ(2, cache->GetCount());
    ASSERT_EQ(1, cache->SupplierCallCount());
    ASSERT_EQ(1, cache->Size());
    ASSERT_EQ(CacheKind::DATA_FILE_FOOTER, cache->LastKind());
}

TEST_P(WriteAndReadInteTest, TestAppendSharedShreddingMap) {
    auto [file_format, file_system] = GetParam();
    if (file_format == "avro" || file_format == "mosaic" || file_format == "lance") {
        return;
    }

    arrow::FieldVector fields = {
        arrow::field("id", arrow::int32()),
        arrow::field("tags", arrow::map(arrow::utf8(), arrow::int64())),
    };
    auto schema = arrow::schema(fields);
    std::map<std::string, std::string> options = {
        {Options::FILE_FORMAT, file_format},
        {Options::TARGET_FILE_SIZE, "1024"},
        {Options::BUCKET, "-1"},
        {Options::FILE_SYSTEM, file_system},
        {"fields.tags.map.storage-layout", "shared-shredding"},
        {"fields.tags.map.shared-shredding.max-columns", "2"},
    };
    if (file_system == "jindo") {
        options = AddOptionsForJindo(options);
    }
    ASSERT_OK_AND_ASSIGN(
        auto helper, TestHelper::Create(test_dir_, schema, /*partition_keys=*/{},
                                        /*primary_keys=*/{}, options, /*is_streaming_mode=*/false));

    std::string data = R"([
        [1, [["a", 10], ["b", 20]]],
        [2, [["c", 30], ["a", 40], ["b", 50]]],
        [3, null],
        [4, [["d", 60], ["a", null], ["c", 70]]]
    ])";
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RecordBatch> batch,
                         TestHelper::MakeRecordBatch(arrow::struct_(fields), data,
                                                     /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK_AND_ASSIGN(auto commit_msgs,
                         helper->WriteAndCommit(std::move(batch), /*commit_identifier=*/0,
                                                /*expected_commit_messages=*/std::nullopt));

    arrow::FieldVector fields_with_row_kind = fields;
    fields_with_row_kind.insert(fields_with_row_kind.begin(),
                                arrow::field("_VALUE_KIND", arrow::int8()));
    auto data_type = arrow::struct_(fields_with_row_kind);
    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<Split>> data_splits,
                         helper->NewScan(StartupMode::LatestFull(), /*snapshot_id=*/std::nullopt));
    std::string expected_data = R"([
        [0, 1, [["a", 10], ["b", 20]]],
        [0, 2, [["a", 40], ["b", 50], ["c", 30]]],
        [0, 3, null],
        [0, 4, [["a", null], ["c", 70], ["d", 60]]]
    ])";
    ASSERT_OK_AND_ASSIGN(bool success,
                         helper->ReadAndCheckResult(data_type, data_splits, expected_data));
    ASSERT_TRUE(success);
}

TEST_P(WriteAndReadInteTest, TestMapSharedShreddingColumnPlacementPolicies) {
    auto [file_format, file_system] = GetParam();
    if (file_format == "avro" || file_format == "mosaic" || file_format == "lance") {
        return;
    }

    auto map_type = arrow::map(arrow::utf8(), arrow::int64());
    arrow::FieldVector fields = {
        arrow::field("id", arrow::int32()),
        arrow::field("plain_metrics", map_type),
        arrow::field("sequential_metrics", map_type),
        arrow::field("lru_metrics", map_type),
    };
    std::map<std::string, std::string> options = {
        {Options::FILE_FORMAT, file_format},
        {Options::TARGET_FILE_SIZE, "1024"},
        {Options::BUCKET, "-1"},
        {Options::FILE_SYSTEM, file_system},
        {"fields.plain_metrics.map.storage-layout", "shared-shredding"},
        {"fields.plain_metrics.map.shared-shredding.max-columns", "3"},
        {"fields.plain_metrics.map.shared-shredding.column-placement-policy", "plain"},
        {"fields.sequential_metrics.map.storage-layout", "shared-shredding"},
        {"fields.sequential_metrics.map.shared-shredding.max-columns", "3"},
        {"fields.sequential_metrics.map.shared-shredding.column-placement-policy", "sequential"},
        {"fields.lru_metrics.map.storage-layout", "shared-shredding"},
        {"fields.lru_metrics.map.shared-shredding.max-columns", "3"},
        {"fields.lru_metrics.map.shared-shredding.column-placement-policy", "lru"},
    };
    if (file_system == "jindo") {
        options = AddOptionsForJindo(options);
    }
    ASSERT_OK_AND_ASSIGN(
        auto helper, TestHelper::Create(test_dir_, arrow::schema(fields), /*partition_keys=*/{},
                                        /*primary_keys=*/{}, options, /*is_streaming_mode=*/false));

    ASSERT_OK_AND_ASSIGN(auto batch,
                         TestHelper::MakeRecordBatch(arrow::struct_(fields),
                                                     R"([
                [1, [["a", 10], ["b", 20], ["c", 30]], [["a", 10], ["c", 30], ["d", 60]], [["a", 10], ["b", 20], ["c", 30]]],
                [2, [["a", 40], ["b", 50]], [["a", 40], ["c", 50]], [["a", 40], ["b", 50]]],
                [3, [["d", 60]], [["b", 60]], [["d", 60]]],
                [4, [["a", 70], ["b", 80], ["c", 90], ["d", 100]], [["a", 70], ["b", 80], ["c", 90], ["d", 100]], [["a", 70], ["b", 80], ["c", 90], ["d", 100]]]
            ])",
                                                     /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK(helper->WriteAndCommit(std::move(batch), /*commit_identifier=*/0,
                                     /*expected_commit_messages=*/std::nullopt));

    ASSERT_OK_AND_ASSIGN(auto files, CurrentDataFiles(options));
    ASSERT_EQ(1, files.size());
    auto check_meta = [&](const std::string& field_name,
                          const std::string& overflow_name) -> Status {
        PAIMON_ASSIGN_OR_RAISE(MapSharedShreddingFieldMeta meta,
                               ReadShreddingMeta(files[0], field_name, options));
        if (meta.name_to_id.size() != 4 || meta.num_columns != 3 || meta.max_row_width != 4 ||
            meta.overflow_field_set.size() != 1) {
            return Status::Invalid("unexpected shared-shredding metadata for ", field_name);
        }
        auto overflow_id = meta.name_to_id.find(overflow_name);
        if (overflow_id == meta.name_to_id.end() ||
            meta.overflow_field_set.count(overflow_id->second) != 1) {
            return Status::Invalid("unexpected overflow field for ", field_name);
        }
        return Status::OK();
    };
    ASSERT_OK(check_meta("plain_metrics", "d"));
    ASSERT_OK(check_meta("sequential_metrics", "b"));
    ASSERT_OK(check_meta("lru_metrics", "c"));

    arrow::FieldVector expected_fields = fields;
    expected_fields.insert(expected_fields.begin(), arrow::field("_VALUE_KIND", arrow::int8()));
    ASSERT_OK_AND_ASSIGN(auto splits,
                         helper->NewScan(StartupMode::LatestFull(), /*snapshot_id=*/std::nullopt));
    ASSERT_OK_AND_ASSIGN(bool success,
                         helper->ReadAndCheckResult(arrow::struct_(expected_fields), splits,
                                                    R"([
                [0, 1, [["a", 10], ["b", 20], ["c", 30]], [["a", 10], ["c", 30], ["d", 60]], [["a", 10], ["b", 20], ["c", 30]]],
                [0, 2, [["a", 40], ["b", 50]], [["a", 40], ["c", 50]], [["a", 40], ["b", 50]]],
                [0, 3, [["d", 60]], [["b", 60]], [["d", 60]]],
                [0, 4, [["a", 70], ["b", 80], ["c", 90], ["d", 100]], [["a", 70], ["b", 80], ["c", 90], ["d", 100]], [["a", 70], ["b", 80], ["c", 90], ["d", 100]]]
            ])"));
    ASSERT_TRUE(success);
}

TEST_P(WriteAndReadInteTest, TestAppendMapSharedShreddingWithPartitionAndBucket) {
    auto [file_format, file_system] = GetParam();
    if (file_format == "avro" || file_format == "mosaic" || file_format == "lance") {
        return;
    }

    arrow::FieldVector fields = {
        arrow::field("id", arrow::int32()),
        arrow::field("dt", arrow::utf8()),
        arrow::field("tags", arrow::map(arrow::utf8(), arrow::int64())),
    };
    auto schema = arrow::schema(fields);
    std::map<std::string, std::string> options = {
        {Options::FILE_FORMAT, file_format},
        {Options::TARGET_FILE_SIZE, "1024"},
        {Options::BUCKET, "2"},
        {Options::BUCKET_KEY, "id"},
        {Options::FILE_SYSTEM, file_system},
        {"fields.tags.map.storage-layout", "shared-shredding"},
        {"fields.tags.map.shared-shredding.max-columns", "5"},
    };
    if (file_system == "jindo") {
        options = AddOptionsForJindo(options);
    }
    ASSERT_OK_AND_ASSIGN(auto helper,
                         TestHelper::Create(test_dir_, schema, /*partition_keys=*/{"dt"},
                                            /*primary_keys=*/{}, options,
                                            /*is_streaming_mode=*/false));

    ASSERT_OK_AND_ASSIGN(
        auto p1_bucket0_first,
        TestHelper::MakeRecordBatch(arrow::struct_(fields), R"([[1, "p1", [["a", 1]]]])",
                                    /*partition_map=*/{{"dt", "p1"}},
                                    /*bucket=*/0, {}));
    ASSERT_OK(helper->WriteAndCommit(std::move(p1_bucket0_first), /*commit_identifier=*/0,
                                     /*expected_commit_messages=*/std::nullopt));

    helper.reset();
    ASSERT_OK_AND_ASSIGN(helper,
                         TestHelper::Create(PathUtil::JoinPath(test_dir_, "foo.db/bar"), options,
                                            /*is_streaming_mode=*/false));
    ASSERT_OK_AND_ASSIGN(
        auto p1_bucket0_second,
        TestHelper::MakeRecordBatch(arrow::struct_(fields), R"([[2, "p1", [["b", 2]]]])",
                                    /*partition_map=*/{{"dt", "p1"}},
                                    /*bucket=*/0, {}));
    ASSERT_OK(helper->WriteAndCommit(std::move(p1_bucket0_second), /*commit_identifier=*/1,
                                     /*expected_commit_messages=*/std::nullopt));

    helper.reset();
    ASSERT_OK_AND_ASSIGN(helper,
                         TestHelper::Create(PathUtil::JoinPath(test_dir_, "foo.db/bar"), options,
                                            /*is_streaming_mode=*/false));
    ASSERT_OK_AND_ASSIGN(
        auto p2_bucket1_first,
        TestHelper::MakeRecordBatch(arrow::struct_(fields),
                                    R"([[3, "p2", [["x", 10], ["y", 20], ["z", 30], ["w", 40]]]])",
                                    /*partition_map=*/{{"dt", "p2"}}, /*bucket=*/1, {}));
    ASSERT_OK(helper->WriteAndCommit(std::move(p2_bucket1_first), /*commit_identifier=*/2,
                                     /*expected_commit_messages=*/std::nullopt));

    arrow::FieldVector fields_with_row_kind = fields;
    fields_with_row_kind.insert(fields_with_row_kind.begin(),
                                arrow::field("_VALUE_KIND", arrow::int8()));
    auto data_type = arrow::struct_(fields_with_row_kind);
    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<Split>> data_splits,
                         helper->NewScan(StartupMode::LatestFull(), /*snapshot_id=*/std::nullopt));
    ASSERT_GE(data_splits.size(), 2);
    std::string expected_data = R"([
        [0, 1, "p1", [["a", 1]]],
        [0, 2, "p1", [["b", 2]]],
        [0, 3, "p2", [["w", 40], ["x", 10], ["y", 20], ["z", 30]]]
    ])";
    ASSERT_OK_AND_ASSIGN(bool success,
                         helper->ReadAndCheckResult(data_type, data_splits, expected_data));
    ASSERT_TRUE(success);

    ASSERT_OK_AND_ASSIGN(auto files, CurrentDataFiles(options));
    ASSERT_EQ(3, files.size());
    std::vector<std::pair<std::string, std::shared_ptr<DataFileMeta>>> p1_bucket0_files;
    std::vector<std::pair<std::string, std::shared_ptr<DataFileMeta>>> p2_bucket1_files;
    for (const auto& file : files) {
        if (file.first.find("dt=p1/bucket-0") != std::string::npos) {
            p1_bucket0_files.push_back(file);
        } else if (file.first.find("dt=p2/bucket-1") != std::string::npos) {
            p2_bucket1_files.push_back(file);
        }
    }
    ASSERT_EQ(2, p1_bucket0_files.size());
    ASSERT_EQ(1, p2_bucket1_files.size());

    ASSERT_OK_AND_ASSIGN(auto p1_first_meta,
                         ReadShreddingMeta(p1_bucket0_files[0], "tags", options));
    ASSERT_EQ(5, p1_first_meta.num_columns);
    ASSERT_EQ(1, p1_first_meta.max_row_width);

    ASSERT_OK_AND_ASSIGN(auto p1_second_meta,
                         ReadShreddingMeta(p1_bucket0_files[1], "tags", options));
    ASSERT_EQ(5, p1_second_meta.num_columns);
    ASSERT_EQ(1, p1_second_meta.max_row_width);

    ASSERT_OK_AND_ASSIGN(auto p2_first_meta,
                         ReadShreddingMeta(p2_bucket1_files[0], "tags", options));
    ASSERT_EQ(5, p2_first_meta.num_columns);
    ASSERT_EQ(4, p2_first_meta.max_row_width);
}

TEST_P(WriteAndReadInteTest, TestAppendMapSharedShreddingWithPredicate) {
    auto [file_format, file_system] = GetParam();
    if (file_format == "avro" || file_format == "mosaic" || file_format == "lance") {
        return;
    }

    arrow::FieldVector fields = {
        arrow::field("id", arrow::int32()),
        arrow::field("tags", arrow::map(arrow::utf8(), arrow::int64())),
    };
    auto schema = arrow::schema(fields);
    std::map<std::string, std::string> options = {
        {Options::FILE_FORMAT, file_format},
        {Options::TARGET_FILE_SIZE, "1048576"},
        {Options::BUCKET, "-1"},
        {Options::FILE_SYSTEM, file_system},
        {Options::WRITE_BATCH_SIZE, "1"},
        {"parquet.page.size", "1"},
        {"parquet.enable.dictionary", "false"},
        {"parquet.write.enable-page-index", "true"},
        {"parquet.write.max-row-group-length", "1"},
        {"parquet.read.enable-page-index-filter", "true"},
        {"orc.stripe.size", "1"},
        {"orc.row.index.stride", "1"},
        {"fields.tags.map.storage-layout", "shared-shredding"},
        {"fields.tags.map.shared-shredding.max-columns", "1"},
    };
    if (file_system == "jindo") {
        options = AddOptionsForJindo(options);
    }
    ASSERT_OK_AND_ASSIGN(
        auto helper, TestHelper::Create(test_dir_, schema, /*partition_keys=*/{},
                                        /*primary_keys=*/{}, options, /*is_streaming_mode=*/false));
    (void)helper;

    std::string table_path = PathUtil::JoinPath(test_dir_, "foo.db/bar");
    WriteContextBuilder write_context_builder(table_path, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<WriteContext> write_context,
                         write_context_builder.SetOptions(options).Finish());
    ASSERT_OK_AND_ASSIGN(auto file_store_write, FileStoreWrite::Create(std::move(write_context)));

    auto write_one_row = [&](const std::string& data) -> Status {
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<RecordBatch> batch,
                               TestHelper::MakeRecordBatch(arrow::struct_(fields), data,
                                                           /*partition_map=*/{}, /*bucket=*/0, {}));
        return file_store_write->Write(std::move(batch));
    };

    ASSERT_OK(write_one_row(R"([[1, [["a", 10], ["b", 20]]]])"));
    ASSERT_OK(write_one_row(R"([[12, [["c", 31], ["d", 41]]]])"));
    ASSERT_OK(write_one_row(R"([[21, [["e", 50], ["f", 60]]]])"));
    ASSERT_OK_AND_ASSIGN(auto commit_msgs,
                         file_store_write->PrepareCommit(/*wait_compaction=*/false,
                                                         /*commit_identifier=*/0));
    ASSERT_OK(file_store_write->Close());

    CommitContextBuilder commit_context_builder(table_path, "commit_user_1");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> commit_context,
                         commit_context_builder.SetOptions(options).Finish());
    ASSERT_OK_AND_ASSIGN(auto commit, FileStoreCommit::Create(std::move(commit_context)));
    ASSERT_OK(commit->Commit(commit_msgs, /*commit_identifier=*/0));

    auto predicate = PredicateBuilder::GreaterThan(/*field_index=*/0, /*field_name=*/"id",
                                                   FieldType::INT, Literal(10));
    ScanContextBuilder scan_context_builder(table_path);
    scan_context_builder.SetOptions(options)
        .AddOption(Options::SCAN_MODE, StartupMode::LatestFull().ToString())
        .SetPredicate(predicate);
    ASSERT_OK_AND_ASSIGN(auto scan_context, scan_context_builder.Finish());
    ASSERT_OK_AND_ASSIGN(auto table_scan, TableScan::Create(std::move(scan_context)));
    ASSERT_OK_AND_ASSIGN(auto result_plan, table_scan->CreatePlan());
    ASSERT_FALSE(result_plan->Splits().empty());

    ReadContextBuilder read_context_builder(table_path);
    read_context_builder.SetOptions(options).SetPredicate(predicate);
    ASSERT_OK_AND_ASSIGN(auto read_context, read_context_builder.Finish());
    ASSERT_OK_AND_ASSIGN(auto table_read, TableRead::Create(std::move(read_context)));
    ASSERT_OK_AND_ASSIGN(auto batch_reader, table_read->CreateReader(result_plan->Splits()));
    ASSERT_OK_AND_ASSIGN(auto actual, ReadResultCollector::CollectResult(std::move(batch_reader)));

    arrow::FieldVector fields_with_row_kind = fields;
    fields_with_row_kind.insert(fields_with_row_kind.begin(),
                                arrow::field("_VALUE_KIND", arrow::int8()));
    auto expected_type = arrow::struct_(fields_with_row_kind);
    auto expected = std::make_shared<arrow::ChunkedArray>(
        arrow::ipc::internal::json::ArrayFromJSON(expected_type, R"([
        [0, 12, [["c", 31], ["d", 41]]],
        [0, 21, [["e", 50], ["f", 60]]]
    ])")
            .ValueOrDie());
    ASSERT_TRUE(expected->Equals(actual)) << actual->ToString();
}

TEST_P(WriteAndReadInteTest, TestMapSharedShreddingNewWriterStartsWithMaxColumnCount) {
    auto [file_format, file_system] = GetParam();
    if (file_format == "avro" || file_format == "mosaic" || file_format == "lance") {
        return;
    }

    auto map_type = arrow::map(arrow::utf8(), arrow::int64());
    arrow::FieldVector fields = {
        arrow::field("id", arrow::int32()),
        arrow::field("metrics", map_type),
    };
    std::map<std::string, std::string> options = {
        {Options::FILE_FORMAT, file_format},
        {Options::TARGET_FILE_SIZE, "1024"},
        {Options::BUCKET, "1"},
        {Options::BUCKET_KEY, "id"},
        {Options::FILE_SYSTEM, file_system},
        {Options::WRITE_ONLY, "true"},
        {"fields.metrics.map.storage-layout", "shared-shredding"},
        {"fields.metrics.map.shared-shredding.max-columns", "8"},
    };
    if (file_system == "jindo") {
        options = AddOptionsForJindo(options);
    }
    ASSERT_OK_AND_ASSIGN(
        auto helper, TestHelper::Create(test_dir_, arrow::schema(fields), /*partition_keys=*/{},
                                        /*primary_keys=*/{}, options, /*is_streaming_mode=*/false));

    ASSERT_OK_AND_ASSIGN(
        auto batch_v0, TestHelper::MakeRecordBatch(arrow::struct_(fields), R"([[1, [["a", 11]]]])",
                                                   /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK(helper->WriteAndCommit(std::move(batch_v0), /*commit_identifier=*/0,
                                     /*expected_commit_messages=*/std::nullopt));

    helper.reset();
    ASSERT_OK_AND_ASSIGN(helper,
                         TestHelper::Create(PathUtil::JoinPath(test_dir_, "foo.db/bar"), options,
                                            /*is_streaming_mode=*/false));
    ASSERT_OK_AND_ASSIGN(
        auto batch_v1, TestHelper::MakeRecordBatch(arrow::struct_(fields), R"([[2, [["b", 22]]]])",
                                                   /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK(helper->WriteAndCommit(std::move(batch_v1), /*commit_identifier=*/1,
                                     /*expected_commit_messages=*/std::nullopt));

    ASSERT_OK_AND_ASSIGN(auto files, CurrentDataFiles(options));
    ASSERT_EQ(2, files.size());
    ASSERT_OK_AND_ASSIGN(auto first_meta, ReadShreddingMeta(files[0], "metrics", options));
    ASSERT_EQ(8, first_meta.num_columns);
    ASSERT_EQ(1, first_meta.max_row_width);
    ASSERT_OK_AND_ASSIGN(auto second_meta, ReadShreddingMeta(files[1], "metrics", options));
    ASSERT_EQ(8, second_meta.num_columns);
    ASSERT_EQ(1, second_meta.max_row_width);

    auto expected_type = arrow::struct_({
        arrow::field("_VALUE_KIND", arrow::int8()),
        arrow::field("id", arrow::int32()),
        arrow::field("metrics", map_type),
    });
    ASSERT_OK_AND_ASSIGN(auto splits,
                         helper->NewScan(StartupMode::LatestFull(), /*snapshot_id=*/std::nullopt));
    ASSERT_OK_AND_ASSIGN(bool success, helper->ReadAndCheckResult(expected_type, splits,
                                                                  R"([
        [0, 1, [["a", 11]]],
        [0, 2, [["b", 22]]]
    ])"));
    ASSERT_TRUE(success);
}

TEST_P(WriteAndReadInteTest, TestMapSharedShreddingAdaptsAcrossRollingFiles) {
    auto [file_format, file_system] = GetParam();
    if (file_format == "avro" || file_format == "mosaic" || file_format == "lance") {
        return;
    }

    auto map_type = arrow::map(arrow::utf8(), arrow::int64());
    arrow::FieldVector fields = {
        arrow::field("id", arrow::int32()),
        arrow::field("metrics", map_type),
    };
    std::map<std::string, std::string> options = {
        {Options::FILE_FORMAT, file_format},
        {Options::TARGET_FILE_SIZE, "1048576"},
        {Options::TARGET_FILE_ROW_NUM, "2"},
        {Options::BUCKET, "1"},
        {Options::BUCKET_KEY, "id"},
        {Options::FILE_SYSTEM, file_system},
        {Options::WRITE_ONLY, "true"},
        {"fields.metrics.map.storage-layout", "shared-shredding"},
        {"fields.metrics.map.shared-shredding.max-columns", "8"},
    };
    if (file_system == "jindo") {
        options = AddOptionsForJindo(options);
    }
    ASSERT_OK_AND_ASSIGN(
        auto helper, TestHelper::Create(test_dir_, arrow::schema(fields), /*partition_keys=*/{},
                                        /*primary_keys=*/{}, options, /*is_streaming_mode=*/false));

    std::vector<std::unique_ptr<RecordBatch>> batches;
    ASSERT_OK_AND_ASSIGN(
        auto first_batch,
        TestHelper::MakeRecordBatch(
            arrow::struct_(fields),
            R"([[1, [["a", 11], ["b", 12]]], [2, [["c", 21], ["d", 22], ["e", 23]]]])",
            /*partition_map=*/{}, /*bucket=*/0, {}));
    batches.push_back(std::move(first_batch));
    ASSERT_OK_AND_ASSIGN(
        auto second_batch,
        TestHelper::MakeRecordBatch(arrow::struct_(fields),
                                    R"([[3, [["f", 31]]], [4, [["g", 41], ["h", 42]]]])",
                                    /*partition_map=*/{}, /*bucket=*/0, {}));
    batches.push_back(std::move(second_batch));
    ASSERT_OK(helper->WriteAndCommit(std::move(batches), /*commit_identifier=*/0,
                                     /*expected_commit_messages=*/std::nullopt));

    ASSERT_OK_AND_ASSIGN(auto files, CurrentDataFiles(options));
    ASSERT_EQ(2, files.size());
    ASSERT_OK_AND_ASSIGN(auto first_meta, ReadShreddingMeta(files[0], "metrics", options));
    ASSERT_EQ(8, first_meta.num_columns);
    ASSERT_EQ(3, first_meta.max_row_width);
    ASSERT_OK_AND_ASSIGN(auto second_meta, ReadShreddingMeta(files[1], "metrics", options));
    ASSERT_EQ(3, second_meta.num_columns);
    ASSERT_EQ(2, second_meta.max_row_width);

    auto expected_type = arrow::struct_({
        arrow::field("_VALUE_KIND", arrow::int8()),
        arrow::field("id", arrow::int32()),
        arrow::field("metrics", map_type),
    });
    ASSERT_OK_AND_ASSIGN(auto splits,
                         helper->NewScan(StartupMode::LatestFull(), /*snapshot_id=*/std::nullopt));
    ASSERT_OK_AND_ASSIGN(bool success, helper->ReadAndCheckResult(expected_type, splits,
                                                                  R"([
        [0, 1, [["a", 11], ["b", 12]]],
        [0, 2, [["c", 21], ["d", 22], ["e", 23]]],
        [0, 3, [["f", 31]]],
        [0, 4, [["g", 41], ["h", 42]]]
    ])"));
    ASSERT_TRUE(success);
}

TEST_P(WriteAndReadInteTest, TestMapSharedShreddingSwitchMapLayoutAndUseMaxColumnsWithoutMetadata) {
    auto [file_format, file_system] = GetParam();
    if (file_format == "avro" || file_format == "mosaic" || file_format == "lance") {
        return;
    }

    auto map_type = arrow::map(arrow::utf8(), arrow::int64());
    arrow::FieldVector fields = {
        arrow::field("id", arrow::int32()),
        arrow::field("metrics", map_type),
        arrow::field("labels", map_type),
    };
    std::map<std::string, std::string> options_v0 = {
        {Options::FILE_FORMAT, file_format},
        {Options::TARGET_FILE_SIZE, "1024"},
        {Options::BUCKET, "1"},
        {Options::BUCKET_KEY, "id"},
        {Options::FILE_SYSTEM, file_system},
        {Options::WRITE_ONLY, "true"},
        {"fields.labels.map.storage-layout", "shared-shredding"},
        {"fields.labels.map.shared-shredding.max-columns", "4"},
    };
    if (file_system == "jindo") {
        options_v0 = AddOptionsForJindo(options_v0);
    }
    ASSERT_OK_AND_ASSIGN(auto helper,
                         TestHelper::Create(test_dir_, arrow::schema(fields), /*partition_keys=*/{},
                                            /*primary_keys=*/{}, options_v0,
                                            /*is_streaming_mode=*/false));

    ASSERT_OK_AND_ASSIGN(auto batch_v0,
                         TestHelper::MakeRecordBatch(arrow::struct_(fields),
                                                     R"([
        [1, [["a", 11], ["b", 12]], [["x", 21]]]
    ])",
                                                     /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK(helper->WriteAndCommit(std::move(batch_v0), /*commit_identifier=*/0,
                                     /*expected_commit_messages=*/std::nullopt));

    std::map<std::string, std::string> options_v1 = options_v0;
    options_v1["fields.metrics.map.storage-layout"] = "shared-shredding";
    options_v1["fields.metrics.map.shared-shredding.max-columns"] = "3";
    options_v1["fields.labels.map.storage-layout"] = "default";
    options_v1.erase("fields.labels.map.shared-shredding.max-columns");
    ASSERT_OK(
        WriteNextSchema({DataField(0, fields[0]), DataField(1, fields[1]), DataField(2, fields[2])},
                        /*highest_field_id=*/2, options_v1));

    helper.reset();
    ASSERT_OK_AND_ASSIGN(helper, TestHelper::Create(PathUtil::JoinPath(test_dir_, "foo.db/bar"),
                                                    options_v1, /*is_streaming_mode=*/false));
    ASSERT_OK_AND_ASSIGN(auto batch_v1,
                         TestHelper::MakeRecordBatch(arrow::struct_(fields),
                                                     R"([
        [2, [["c", 31]], [["y", 41], ["z", 42]]]
    ])",
                                                     /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK(helper->WriteAndCommit(std::move(batch_v1), /*commit_identifier=*/1,
                                     /*expected_commit_messages=*/std::nullopt));

    ASSERT_OK_AND_ASSIGN(auto files, CurrentDataFiles(options_v1));
    ASSERT_EQ(2, files.size());
    ASSERT_OK_AND_ASSIGN(auto metrics_meta, ReadShreddingMeta(files[1], "metrics", options_v1));
    ASSERT_EQ(3, metrics_meta.num_columns);
    ASSERT_EQ(1, metrics_meta.max_row_width);

    auto expected_type = arrow::struct_({
        arrow::field("_VALUE_KIND", arrow::int8()),
        arrow::field("id", arrow::int32()),
        arrow::field("metrics", map_type),
        arrow::field("labels", map_type),
    });
    ASSERT_OK_AND_ASSIGN(auto splits,
                         helper->NewScan(StartupMode::LatestFull(), /*snapshot_id=*/std::nullopt));
    ASSERT_OK_AND_ASSIGN(bool success, helper->ReadAndCheckResult(expected_type, splits,
                                                                  R"([
        [0, 1, [["a", 11], ["b", 12]], [["x", 21]]],
        [0, 2, [["c", 31]], [["y", 41], ["z", 42]]]
    ])"));
    ASSERT_TRUE(success);
}

TEST_P(WriteAndReadInteTest, TestMapSharedShreddingReadAfterRenameColumn) {
    auto [file_format, file_system] = GetParam();
    if (file_format == "avro" || file_format == "mosaic" || file_format == "lance") {
        return;
    }

    auto map_type = arrow::map(arrow::utf8(), arrow::int64());
    arrow::FieldVector fields_v0 = {
        arrow::field("id", arrow::int32()),
        arrow::field("metrics", map_type),
    };
    std::map<std::string, std::string> options_v0 = {
        {Options::FILE_FORMAT, file_format},
        {Options::TARGET_FILE_SIZE, "1024"},
        {Options::BUCKET, "-1"},
        {Options::FILE_SYSTEM, file_system},
        {"fields.metrics.map.storage-layout", "shared-shredding"},
        {"fields.metrics.map.shared-shredding.max-columns", "2"},
    };
    if (file_system == "jindo") {
        options_v0 = AddOptionsForJindo(options_v0);
    }
    ASSERT_OK_AND_ASSIGN(auto helper,
                         TestHelper::Create(test_dir_, arrow::schema(fields_v0),
                                            /*partition_keys=*/{}, /*primary_keys=*/{}, options_v0,
                                            /*is_streaming_mode=*/false));

    ASSERT_OK_AND_ASSIGN(auto batch_v0,
                         TestHelper::MakeRecordBatch(arrow::struct_(fields_v0),
                                                     R"([
        [1, [["a", 11], ["b", 12]]],
        [2, [["c", 21]]]
    ])",
                                                     /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK(helper->WriteAndCommit(std::move(batch_v0), /*commit_identifier=*/0,
                                     /*expected_commit_messages=*/std::nullopt));

    arrow::FieldVector fields_v1 = {
        arrow::field("id", arrow::int32()),
        arrow::field("renamed_metrics", map_type),
    };
    std::map<std::string, std::string> options_v1 = options_v0;
    options_v1.erase("fields.metrics.map.storage-layout");
    options_v1.erase("fields.metrics.map.shared-shredding.max-columns");
    options_v1["fields.renamed_metrics.map.storage-layout"] = "shared-shredding";
    options_v1["fields.renamed_metrics.map.shared-shredding.max-columns"] = "2";
    ASSERT_OK(WriteNextSchema({DataField(0, fields_v1[0]), DataField(1, fields_v1[1])},
                              /*highest_field_id=*/1, options_v1));

    helper.reset();
    ASSERT_OK_AND_ASSIGN(helper, TestHelper::Create(PathUtil::JoinPath(test_dir_, "foo.db/bar"),
                                                    options_v1, /*is_streaming_mode=*/false));

    auto expected_type = arrow::struct_({
        arrow::field("_VALUE_KIND", arrow::int8()),
        arrow::field("id", arrow::int32()),
        arrow::field("renamed_metrics", map_type),
    });
    ASSERT_OK_AND_ASSIGN(auto splits,
                         helper->NewScan(StartupMode::LatestFull(), /*snapshot_id=*/std::nullopt));
    ASSERT_OK_AND_ASSIGN(bool success, helper->ReadAndCheckResult(expected_type, splits,
                                                                  R"([
        [0, 1, [["a", 11], ["b", 12]]],
        [0, 2, [["c", 21]]]
    ])"));
    ASSERT_TRUE(success);

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::Field> access_field,
                         BuildMapSharedShreddingAccessField(fields_v1[1], {"b", "a"}));
    auto read_schema = arrow::schema({arrow::field("id", arrow::int32()), access_field});
    expected_type = arrow::struct_({
        arrow::field("_VALUE_KIND", arrow::int8()),
        arrow::field("id", arrow::int32()),
        access_field,
    });
    ASSERT_OK_AND_ASSIGN(success, ReadAndCheckWithReadSchema(options_v1, read_schema, expected_type,
                                                             R"([
        [0, 1, [12, 11]],
        [0, 2, [null, null]]
    ])"));
    ASSERT_TRUE(success);
}

TEST_P(WriteAndReadInteTest, TestSharedShreddingWithSchemaEvolution) {
    auto [file_format, file_system] = GetParam();
    if (file_format == "avro" || file_format == "mosaic" || file_format == "lance") {
        return;
    }

    auto map_type = arrow::map(arrow::utf8(), arrow::int64());
    arrow::FieldVector fields_v0 = {
        arrow::field("f0", map_type),
        arrow::field("f1", map_type),
        arrow::field("k1", arrow::utf8()),
    };
    std::map<std::string, std::string> options_v0 = {
        {Options::FILE_FORMAT, file_format},
        {Options::TARGET_FILE_SIZE, "1024"},
        {Options::BUCKET, "-1"},
        {Options::FILE_SYSTEM, file_system},
        {"fields.f0.map.storage-layout", "shared-shredding"},
        {"fields.f0.map.shared-shredding.max-columns", "1"},
        {"fields.f1.map.storage-layout", "shared-shredding"},
        {"fields.f1.map.shared-shredding.max-columns", "1"},
    };
    if (file_system == "jindo") {
        options_v0 = AddOptionsForJindo(options_v0);
    }
    ASSERT_OK_AND_ASSIGN(auto helper,
                         TestHelper::Create(test_dir_, arrow::schema(fields_v0),
                                            /*partition_keys=*/{}, /*primary_keys=*/{}, options_v0,
                                            /*is_streaming_mode=*/false));

    ASSERT_OK_AND_ASSIGN(auto batch_v0,
                         TestHelper::MakeRecordBatch(arrow::struct_(fields_v0),
                                                     R"([
                [[["a", 10], ["z", 11]], [["b", 20]], "old-1"],
                [[["a", 12]], [["b", 21], ["y", 22]], "old-2"]
            ])",
                                                     /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK(helper->WriteAndCommit(std::move(batch_v0), /*commit_identifier=*/0,
                                     /*expected_commit_messages=*/std::nullopt));

    arrow::FieldVector fields_v1 = {
        arrow::field("f0", map_type),
        arrow::field("f1", map_type),
        arrow::field("k2", arrow::utf8()),
        arrow::field("f2", map_type),
    };
    std::map<std::string, std::string> options_v1 = options_v0;
    options_v1["fields.f2.map.storage-layout"] = "shared-shredding";
    options_v1["fields.f2.map.shared-shredding.max-columns"] = "1";
    std::vector<DataField> data_fields_v1 = {
        DataField(0, fields_v1[0]),
        DataField(1, fields_v1[1]),
        DataField(2, fields_v1[2]),
        DataField(3, fields_v1[3]),
    };
    ASSERT_OK(WriteNextSchema(data_fields_v1, /*highest_field_id=*/3, options_v1));

    helper.reset();
    ASSERT_OK_AND_ASSIGN(helper,
                         TestHelper::Create(PathUtil::JoinPath(test_dir_, "foo.db/bar"), options_v1,
                                            /*is_streaming_mode=*/false));
    ASSERT_OK_AND_ASSIGN(auto batch_v1,
                         TestHelper::MakeRecordBatch(arrow::struct_(fields_v1),
                                                     R"([
                [[["a", 30], ["z", 31]], [["b", 40]], "new-1", [["c", 50], ["x", 51]]],
                [[["a", 32]], [["b", 41]], "new-2", [["c", 52]]]
            ])",
                                                     /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK(helper->WriteAndCommit(std::move(batch_v1), /*commit_identifier=*/1,
                                     /*expected_commit_messages=*/std::nullopt));

    auto expected_type = arrow::struct_({
        arrow::field("_VALUE_KIND", arrow::int8()),
        arrow::field("f0", map_type),
        arrow::field("f2", map_type),
        arrow::field("k2", arrow::utf8()),
    });
    ASSERT_OK_AND_ASSIGN(bool success,
                         ReadAndCheckProjectedResult(options_v1, {"f0", "f2", "k2"}, expected_type,
                                                     R"([
                [0, [["a", 10], ["z", 11]], null, "old-1"],
                [0, [["a", 12]], null, "old-2"],
                [0, [["a", 30], ["z", 31]], [["c", 50], ["x", 51]], "new-1"],
                [0, [["a", 32]], [["c", 52]], "new-2"]
            ])"));
    ASSERT_TRUE(success);

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::Field> f0_access_field,
                         BuildMapSharedShreddingAccessField(fields_v1[0], {"z", "a"}));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::Field> f2_access_field,
                         BuildMapSharedShreddingAccessField(fields_v1[3], {"x", "c"}));
    auto read_schema =
        arrow::schema({f0_access_field, f2_access_field, arrow::field("k2", arrow::utf8())});
    expected_type = arrow::struct_({
        arrow::field("_VALUE_KIND", arrow::int8()),
        f0_access_field,
        f2_access_field,
        arrow::field("k2", arrow::utf8()),
    });
    ASSERT_OK_AND_ASSIGN(success, ReadAndCheckWithReadSchema(options_v1, read_schema, expected_type,
                                                             R"([
                [0, [11, 10], null, "old-1"],
                [0, [null, 12], null, "old-2"],
                [0, [31, 30], [51, 50], "new-1"],
                [0, [null, 32], [null, 52], "new-2"]
            ])"));
    ASSERT_TRUE(success);
}

// Verify storage-layout evolution: default->shared-shredding.
TEST_P(WriteAndReadInteTest, TestMapStorageLayoutDefaultToSharedShredding) {
    auto [file_format, file_system] = GetParam();
    if (file_format == "avro" || file_format == "mosaic" || file_format == "lance") {
        return;
    }

    arrow::FieldVector fields = {
        arrow::field("id", arrow::int32()),
        arrow::field("tags", arrow::map(arrow::utf8(), arrow::int64())),
    };
    std::map<std::string, std::string> options_v0 = {
        {Options::FILE_FORMAT, file_format},
        {Options::TARGET_FILE_SIZE, "1024"},
        {Options::BUCKET, "-1"},
        {Options::FILE_SYSTEM, file_system},
        {"fields.tags.map.storage-layout", "default"},
    };
    if (file_system == "jindo") {
        options_v0 = AddOptionsForJindo(options_v0);
    }
    ASSERT_OK_AND_ASSIGN(auto helper,
                         TestHelper::Create(test_dir_, arrow::schema(fields),
                                            /*partition_keys=*/{}, /*primary_keys=*/{}, options_v0,
                                            /*is_streaming_mode=*/false));
    ASSERT_OK_AND_ASSIGN(auto batch_v0,
                         TestHelper::MakeRecordBatch(arrow::struct_(fields),
                                                     R"([[1, [["a", 10], ["z", 11]]], [2, null]])",
                                                     /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK(helper->WriteAndCommit(std::move(batch_v0), /*commit_identifier=*/0,
                                     /*expected_commit_messages=*/std::nullopt));

    std::map<std::string, std::string> options_v1 = options_v0;
    options_v1["fields.tags.map.storage-layout"] = "shared-shredding";
    options_v1["fields.tags.map.shared-shredding.max-columns"] = "1";
    ASSERT_OK(WriteNextSchema({DataField(0, fields[0]), DataField(1, fields[1])},
                              /*highest_field_id=*/1, options_v1));
    helper.reset();
    ASSERT_OK_AND_ASSIGN(helper,
                         TestHelper::Create(PathUtil::JoinPath(test_dir_, "foo.db/bar"), options_v1,
                                            /*is_streaming_mode=*/false));
    ASSERT_OK_AND_ASSIGN(auto batch_v1, TestHelper::MakeRecordBatch(
                                            arrow::struct_(fields),
                                            R"([[3, [["a", 30], ["z", 31]]], [4, [["a", 40]]]])",
                                            /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK(helper->WriteAndCommit(std::move(batch_v1), /*commit_identifier=*/1,
                                     /*expected_commit_messages=*/std::nullopt));

    arrow::FieldVector expected_fields = fields;
    expected_fields.insert(expected_fields.begin(), arrow::field("_VALUE_KIND", arrow::int8()));
    ASSERT_OK_AND_ASSIGN(auto splits,
                         helper->NewScan(StartupMode::LatestFull(), /*snapshot_id=*/std::nullopt));
    ASSERT_OK_AND_ASSIGN(bool success,
                         helper->ReadAndCheckResult(arrow::struct_(expected_fields), splits,
                                                    R"([
                [0, 1, [["a", 10], ["z", 11]]],
                [0, 2, null],
                [0, 3, [["a", 30], ["z", 31]]],
                [0, 4, [["a", 40]]]
            ])"));
    ASSERT_TRUE(success);

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::Field> access_field,
                         BuildMapSharedShreddingAccessField(fields[1], {"z", "a"}));
    auto read_schema = arrow::schema({arrow::field("id", arrow::int32()), access_field});
    auto expected_type = arrow::struct_({
        arrow::field("_VALUE_KIND", arrow::int8()),
        arrow::field("id", arrow::int32()),
        access_field,
    });
    ASSERT_OK_AND_ASSIGN(success, ReadAndCheckWithReadSchema(options_v1, read_schema, expected_type,
                                                             R"([
                [0, 1, [11, 10]],
                [0, 2, null],
                [0, 3, [31, 30]],
                [0, 4, [null, 40]]
            ])"));
    ASSERT_TRUE(success);
}

// Verify storage-layout evolution: shared-shredding->default.
TEST_P(WriteAndReadInteTest, TestMapStorageLayoutSharedShreddingToDefault) {
    auto [file_format, file_system] = GetParam();
    if (file_format == "avro" || file_format == "mosaic" || file_format == "lance") {
        return;
    }

    arrow::FieldVector fields = {
        arrow::field("id", arrow::int32()),
        arrow::field("tags", arrow::map(arrow::utf8(), arrow::int64())),
    };
    std::map<std::string, std::string> options_v0 = {
        {Options::FILE_FORMAT, file_format},
        {Options::TARGET_FILE_SIZE, "1024"},
        {Options::BUCKET, "-1"},
        {Options::FILE_SYSTEM, file_system},
        {"fields.tags.map.storage-layout", "shared-shredding"},
        {"fields.tags.map.shared-shredding.max-columns", "1"},
    };
    if (file_system == "jindo") {
        options_v0 = AddOptionsForJindo(options_v0);
    }
    ASSERT_OK_AND_ASSIGN(auto helper,
                         TestHelper::Create(test_dir_, arrow::schema(fields),
                                            /*partition_keys=*/{}, /*primary_keys=*/{}, options_v0,
                                            /*is_streaming_mode=*/false));
    ASSERT_OK_AND_ASSIGN(auto batch_v0, TestHelper::MakeRecordBatch(
                                            arrow::struct_(fields),
                                            R"([[1, [["a", 10], ["z", 11]]], [2, [["a", 20]]]])",
                                            /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK(helper->WriteAndCommit(std::move(batch_v0), /*commit_identifier=*/0,
                                     /*expected_commit_messages=*/std::nullopt));

    std::map<std::string, std::string> options_v1 = options_v0;
    options_v1["fields.tags.map.storage-layout"] = "default";
    options_v1.erase("fields.tags.map.shared-shredding.max-columns");
    ASSERT_OK(WriteNextSchema({DataField(0, fields[0]), DataField(1, fields[1])},
                              /*highest_field_id=*/1, options_v1));
    helper.reset();
    ASSERT_OK_AND_ASSIGN(helper,
                         TestHelper::Create(PathUtil::JoinPath(test_dir_, "foo.db/bar"), options_v1,
                                            /*is_streaming_mode=*/false));
    ASSERT_OK_AND_ASSIGN(auto batch_v1,
                         TestHelper::MakeRecordBatch(arrow::struct_(fields),
                                                     R"([[3, [["a", 30], ["z", 31]]], [4, null]])",
                                                     /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK(helper->WriteAndCommit(std::move(batch_v1), /*commit_identifier=*/1,
                                     /*expected_commit_messages=*/std::nullopt));

    arrow::FieldVector expected_fields = fields;
    expected_fields.insert(expected_fields.begin(), arrow::field("_VALUE_KIND", arrow::int8()));
    ASSERT_OK_AND_ASSIGN(auto splits,
                         helper->NewScan(StartupMode::LatestFull(), /*snapshot_id=*/std::nullopt));
    ASSERT_OK_AND_ASSIGN(bool success,
                         helper->ReadAndCheckResult(arrow::struct_(expected_fields), splits,
                                                    R"([
                [0, 1, [["a", 10], ["z", 11]]],
                [0, 2, [["a", 20]]],
                [0, 3, [["a", 30], ["z", 31]]],
                [0, 4, null]
            ])"));
    ASSERT_TRUE(success);
}

TEST_P(WriteAndReadInteTest, TestAppendMapStorageLayoutSharedShreddingToDefaultCompaction) {
    auto [file_format, file_system] = GetParam();
    if (file_format == "avro" || file_format == "mosaic" || file_format == "lance") {
        return;
    }

    arrow::FieldVector fields = {
        arrow::field("id", arrow::int32()),
        arrow::field("tags", arrow::map(arrow::utf8(), arrow::int64())),
    };
    std::map<std::string, std::string> options_v0 = {
        {Options::FILE_FORMAT, file_format},
        {Options::TARGET_FILE_SIZE, "1024"},
        {Options::BUCKET, "1"},
        {Options::BUCKET_KEY, "id"},
        {Options::FILE_SYSTEM, file_system},
        {"fields.tags.map.storage-layout", "shared-shredding"},
        {"fields.tags.map.shared-shredding.max-columns", "1"},
    };
    if (file_system == "jindo") {
        options_v0 = AddOptionsForJindo(options_v0);
    }
    ASSERT_OK_AND_ASSIGN(auto helper,
                         TestHelper::Create(test_dir_, arrow::schema(fields),
                                            /*partition_keys=*/{}, /*primary_keys=*/{}, options_v0,
                                            /*is_streaming_mode=*/true));
    std::string table_path = PathUtil::JoinPath(test_dir_, "foo.db/bar");
    int64_t commit_identifier = 0;

    ASSERT_OK_AND_ASSIGN(auto batch_v0_file1,
                         TestHelper::MakeRecordBatch(arrow::struct_(fields),
                                                     R"([
                [1, [["a", 10], ["b", 11]]],
                [2, [["c", 20]]]
            ])",
                                                     /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK(helper->WriteAndCommit(std::move(batch_v0_file1), commit_identifier++,
                                     /*expected_commit_messages=*/std::nullopt));

    ASSERT_OK_AND_ASSIGN(auto batch_v0_file2,
                         TestHelper::MakeRecordBatch(arrow::struct_(fields),
                                                     R"([
                [3, [["d", 30], ["e", 31]]]
            ])",
                                                     /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK(helper->WriteAndCommit(std::move(batch_v0_file2), commit_identifier++,
                                     /*expected_commit_messages=*/std::nullopt));

    std::map<std::string, std::string> options_v1 = options_v0;
    options_v1["fields.tags.map.storage-layout"] = "default";
    options_v1.erase("fields.tags.map.shared-shredding.max-columns");
    ASSERT_OK(WriteNextSchema({DataField(0, fields[0]), DataField(1, fields[1])},
                              /*highest_field_id=*/1, options_v1));

    helper.reset();
    ASSERT_OK_AND_ASSIGN(helper, TestHelper::Create(table_path, options_v1,
                                                    /*is_streaming_mode=*/true));
    ASSERT_OK_AND_ASSIGN(auto batch_v1_file3,
                         TestHelper::MakeRecordBatch(arrow::struct_(fields),
                                                     R"([
                [4, [["a", 40], ["f", 41]]],
                [5, null]
            ])",
                                                     /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK(helper->WriteAndCommit(std::move(batch_v1_file3), commit_identifier++,
                                     /*expected_commit_messages=*/std::nullopt));

    ASSERT_OK(CompactAndCommit(table_path, options_v1, commit_identifier));

    arrow::FieldVector expected_fields = fields;
    expected_fields.insert(expected_fields.begin(), arrow::field("_VALUE_KIND", arrow::int8()));
    ASSERT_OK_AND_ASSIGN(auto splits,
                         helper->NewScan(StartupMode::LatestFull(), /*snapshot_id=*/std::nullopt));
    ASSERT_EQ(1, splits.size());
    ASSERT_OK_AND_ASSIGN(bool success,
                         helper->ReadAndCheckResult(arrow::struct_(expected_fields), splits,
                                                    R"([
                [0, 1, [["a", 10], ["b", 11]]],
                [0, 2, [["c", 20]]],
                [0, 3, [["d", 30], ["e", 31]]],
                [0, 4, [["a", 40], ["f", 41]]],
                [0, 5, null]
            ])"));
    ASSERT_TRUE(success);
}

// Nested map values through both selected physical columns and overflow.
TEST_P(WriteAndReadInteTest, TestSharedShreddingWithStructValue) {
    auto [file_format, file_system] = GetParam();
    if (file_format == "avro" || file_format == "mosaic" || file_format == "lance") {
        return;
    }

    auto value_type = arrow::struct_({
        arrow::field("name", arrow::utf8()),
        arrow::field("score", arrow::int32()),
    });
    arrow::FieldVector fields = {
        arrow::field("id", arrow::int32()),
        arrow::field("tags", arrow::map(arrow::utf8(), value_type)),
    };
    std::map<std::string, std::string> options = {
        {Options::FILE_FORMAT, file_format},
        {Options::TARGET_FILE_SIZE, "1024"},
        {Options::BUCKET, "-1"},
        {Options::FILE_SYSTEM, file_system},
        {"fields.tags.map.storage-layout", "shared-shredding"},
        {"fields.tags.map.shared-shredding.max-columns", "1"},
    };
    if (file_system == "jindo") {
        options = AddOptionsForJindo(options);
    }
    ASSERT_OK_AND_ASSIGN(auto helper,
                         TestHelper::Create(test_dir_, arrow::schema(fields),
                                            /*partition_keys=*/{}, /*primary_keys=*/{}, options,
                                            /*is_streaming_mode=*/false));
    ASSERT_OK_AND_ASSIGN(auto batch,
                         TestHelper::MakeRecordBatch(arrow::struct_(fields),
                                                     R"([
                [1, [["a", ["alice", 10]], ["z", ["zoe", 11]]]],
                [2, [["a", ["amy", null]]]],
                [3, null]
            ])",
                                                     /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK(helper->WriteAndCommit(std::move(batch), /*commit_identifier=*/0,
                                     /*expected_commit_messages=*/std::nullopt));

    arrow::FieldVector expected_fields = fields;
    expected_fields.insert(expected_fields.begin(), arrow::field("_VALUE_KIND", arrow::int8()));
    ASSERT_OK_AND_ASSIGN(auto splits,
                         helper->NewScan(StartupMode::LatestFull(), /*snapshot_id=*/std::nullopt));
    ASSERT_OK_AND_ASSIGN(bool success,
                         helper->ReadAndCheckResult(arrow::struct_(expected_fields), splits,
                                                    R"([
                [0, 1, [["a", ["alice", 10]], ["z", ["zoe", 11]]]],
                [0, 2, [["a", ["amy", null]]]],
                [0, 3, null]
            ])"));
    ASSERT_TRUE(success);

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::Field> access_field,
                         BuildMapSharedShreddingAccessField(fields[1], {"a", "z"}));
    auto read_schema = arrow::schema({arrow::field("id", arrow::int32()), access_field});
    auto expected_type = arrow::struct_({
        arrow::field("_VALUE_KIND", arrow::int8()),
        arrow::field("id", arrow::int32()),
        access_field,
    });
    ASSERT_OK_AND_ASSIGN(success, ReadAndCheckWithReadSchema(options, read_schema, expected_type,
                                                             R"([
                [0, 1, [["alice", 10], ["zoe", 11]]],
                [0, 2, [["amy", null], null]],
                [0, 3, null]
            ])"));
    ASSERT_TRUE(success);
}

TEST_P(WriteAndReadInteTest, TestMapSharedShreddingWithComplexValue) {
    auto [file_format, file_system] = GetParam();
    if (file_format == "avro" || file_format == "mosaic" || file_format == "lance") {
        return;
    }

    auto value_type = arrow::struct_({
        arrow::field("name", arrow::utf8()),
        arrow::field("scores", arrow::list(arrow::int32())),
        arrow::field("attrs", arrow::map(arrow::utf8(), arrow::int64())),
    });
    auto map_type = arrow::map(arrow::utf8(), value_type);
    arrow::FieldVector fields = {
        arrow::field("id", arrow::int32()),
        arrow::field("tags", map_type),
    };
    std::map<std::string, std::string> options = {
        {Options::FILE_FORMAT, file_format},
        {Options::TARGET_FILE_SIZE, "1024"},
        {Options::BUCKET, "-1"},
        {Options::FILE_SYSTEM, file_system},
        {"fields.tags.map.storage-layout", "shared-shredding"},
        {"fields.tags.map.shared-shredding.max-columns", "1"},
    };
    if (file_system == "jindo") {
        options = AddOptionsForJindo(options);
    }
    ASSERT_OK_AND_ASSIGN(auto helper,
                         TestHelper::Create(test_dir_, arrow::schema(fields),
                                            /*partition_keys=*/{}, /*primary_keys=*/{}, options,
                                            /*is_streaming_mode=*/false));
    ASSERT_OK_AND_ASSIGN(auto batch,
                         TestHelper::MakeRecordBatch(arrow::struct_(fields),
                                                     R"([
                [1, [
                    ["a", ["alpha", [1, 2], [["ia", 10], ["ib", 20]]]],
                    ["z", ["zeta", [9], [["iz", 90]]]]
                ]],
                [2, [
                    ["a", ["amy", null, [["ia", 30]]]],
                    ["b", ["beta", [], []]]
                ]],
                [3, null]
            ])",
                                                     /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK(helper->WriteAndCommit(std::move(batch), /*commit_identifier=*/0,
                                     /*expected_commit_messages=*/std::nullopt));

    arrow::FieldVector expected_fields = fields;
    expected_fields.insert(expected_fields.begin(), arrow::field("_VALUE_KIND", arrow::int8()));
    ASSERT_OK_AND_ASSIGN(auto splits,
                         helper->NewScan(StartupMode::LatestFull(), /*snapshot_id=*/std::nullopt));
    ASSERT_OK_AND_ASSIGN(bool full_success,
                         helper->ReadAndCheckResult(arrow::struct_(expected_fields), splits,
                                                    R"([
                [0, 1, [
                    ["a", ["alpha", [1, 2], [["ia", 10], ["ib", 20]]]],
                    ["z", ["zeta", [9], [["iz", 90]]]]
                ]],
                [0, 2, [
                    ["a", ["amy", null, [["ia", 30]]]],
                    ["b", ["beta", [], []]]
                ]],
                [0, 3, null]
            ])"));
    ASSERT_TRUE(full_success);

    auto selected_keys_meta =
        arrow::KeyValueMetadata::Make({DataField::MAP_SELECTED_KEYS}, {"z,a"});
    auto read_schema = arrow::schema({
        arrow::field("id", arrow::int32()),
        arrow::field("tags", map_type)->WithMetadata(selected_keys_meta),
    });
    auto expected_type = arrow::struct_({
        arrow::field("_VALUE_KIND", arrow::int8()),
        arrow::field("id", arrow::int32()),
        arrow::field("tags", map_type),
    });
    ASSERT_OK_AND_ASSIGN(bool selected_success,
                         ReadAndCheckWithReadSchema(options, read_schema, expected_type,
                                                    R"([
                [0, 1, [
                    ["z", ["zeta", [9], [["iz", 90]]]],
                    ["a", ["alpha", [1, 2], [["ia", 10], ["ib", 20]]]]
                ]],
                [0, 2, [
                    ["a", ["amy", null, [["ia", 30]]]]
                ]],
                [0, 3, null]
            ])"));
    ASSERT_TRUE(selected_success);

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::Field> access_field,
                         BuildMapSharedShreddingAccessField(fields[1], {"z", "a"}));
    read_schema = arrow::schema({arrow::field("id", arrow::int32()), access_field});
    expected_type = arrow::struct_({
        arrow::field("_VALUE_KIND", arrow::int8()),
        arrow::field("id", arrow::int32()),
        access_field,
    });
    ASSERT_OK_AND_ASSIGN(bool access_success,
                         ReadAndCheckWithReadSchema(options, read_schema, expected_type,
                                                    R"([
                [0, 1, [
                    ["zeta", [9], [["iz", 90]]],
                    ["alpha", [1, 2], [["ia", 10], ["ib", 20]]]
                ]],
                [0, 2, [null, ["amy", null, [["ia", 30]]]]],
                [0, 3, null]
            ])"));
    ASSERT_TRUE(access_success);
}

TEST_P(WriteAndReadInteTest, TestMapSharedShreddingWithAllSupportedComplexValueTypes) {
    auto [file_format, file_system] = GetParam();
    if (file_format == "avro" || file_format == "mosaic" || file_format == "lance") {
        return;
    }

    TimezoneGuard timezone_guard("Asia/Shanghai");
    // Nested TIMESTAMP_LTZ needs a timezone projection inside MAP. The Parquet reader currently
    // rejects that projection, so only ORC exercises LTZ here; Parquet still covers both timestamp
    // precisions as timezone-free timestamps.
    std::string timezone =
        file_format == "orc" ? DateTimeUtils::GetLocalTimezoneName() : std::string();
    auto value_type = arrow::struct_({
        arrow::field("bool", arrow::boolean()),
        arrow::field("tiny", arrow::int8()),
        arrow::field("small", arrow::int16()),
        arrow::field("i", arrow::int32()),
        arrow::field("big", arrow::int64()),
        arrow::field("f", arrow::float32()),
        arrow::field("d", arrow::float64()),
        arrow::field("s", arrow::utf8()),
        arrow::field("bin", arrow::binary()),
        arrow::field("compact_decimal", arrow::decimal128(10, 2)),
        arrow::field("large_decimal", arrow::decimal128(23, 5)),
        arrow::field("date", arrow::date32()),
        arrow::field("ts3", arrow::timestamp(arrow::TimeUnit::MILLI)),
        arrow::field("ts9", arrow::timestamp(arrow::TimeUnit::NANO)),
        arrow::field("ts_ltz3", arrow::timestamp(arrow::TimeUnit::MILLI, timezone)),
        arrow::field("ts_ltz6", arrow::timestamp(arrow::TimeUnit::MICRO, timezone)),
        arrow::field("ints", arrow::list(arrow::int32())),
        arrow::field("attrs", arrow::map(arrow::utf8(), arrow::int64())),
        arrow::field("nested", arrow::struct_({
                                   arrow::field("name", arrow::utf8()),
                                   arrow::field("score", arrow::int32()),
                               })),
    });
    auto map_type = arrow::map(arrow::utf8(), value_type);
    arrow::FieldVector fields = {
        arrow::field("id", arrow::int32()),
        arrow::field("metrics", map_type),
    };
    std::map<std::string, std::string> options = {
        {Options::FILE_FORMAT, file_format},
        {Options::TARGET_FILE_SIZE, "1024"},
        {Options::BUCKET, "-1"},
        {Options::FILE_SYSTEM, file_system},
        {Options::WRITE_ONLY, "true"},
        {"orc.timestamp-ltz.legacy.type", "false"},
        {"fields.metrics.map.storage-layout", "shared-shredding"},
        {"fields.metrics.map.shared-shredding.max-columns", "2"},
    };
    if (file_system == "jindo") {
        options = AddOptionsForJindo(options);
    }
    ASSERT_OK_AND_ASSIGN(
        auto helper, TestHelper::Create(test_dir_, arrow::schema(fields), /*partition_keys=*/{},
                                        /*primary_keys=*/{}, options, /*is_streaming_mode=*/false));

    ASSERT_OK_AND_ASSIGN(auto batch,
                         TestHelper::MakeRecordBatch(arrow::struct_(fields),
                                                     R"([
                [1, [
                    ["fixed-a", [
                        true, 1, 2, 3, 4, 5.5, 6.25, "str", "bin",
                        "12345678.90", "123456789012345678.12345", 19500,
                        "2023-11-14 22:13:20.123", "2023-11-14 22:13:20.123456789",
                        "2023-11-14 22:13:20.123", "2023-11-14 22:13:20.123456",
                        [7, null, 8], [["m1", 10], ["m2", null]], ["nested", 99]
                    ]],
                    ["fixed-b", [
                        null, null, null, null, null, null, null, null, null,
                        null, null, null, null, null, null, null, null, null, null
                    ]],
                    ["overflow", [
                        false, 9, 10, 11, 12, 13.5, 14.25, "overflow", "raw",
                        "-1.23", "-123456789012345678.12345", 19600,
                        "2027-01-15 08:00:00.321", "2027-01-15 08:00:00.321987654",
                        "2027-01-15 08:00:00.321", "2027-01-15 08:00:00.321987",
                        [42], [["om", 100]], ["overflow-nested", -7]
                    ]]
                ]],
                [2, null],
                [3, []]
            ])",
                                                     /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK(helper->WriteAndCommit(std::move(batch), /*commit_identifier=*/0,
                                     /*expected_commit_messages=*/std::nullopt));

    ASSERT_OK_AND_ASSIGN(auto files, CurrentDataFiles(options));
    ASSERT_EQ(1, files.size());
    ASSERT_OK_AND_ASSIGN(auto meta, ReadShreddingMeta(files[0], "metrics", options));
    ASSERT_EQ(2, meta.num_columns);
    ASSERT_EQ(3, meta.max_row_width);

    arrow::FieldVector expected_fields = fields;
    expected_fields.insert(expected_fields.begin(), arrow::field("_VALUE_KIND", arrow::int8()));
    ASSERT_OK_AND_ASSIGN(auto splits,
                         helper->NewScan(StartupMode::LatestFull(), /*snapshot_id=*/std::nullopt));
    ASSERT_OK_AND_ASSIGN(bool success,
                         helper->ReadAndCheckResult(arrow::struct_(expected_fields), splits,
                                                    R"([
                [0, 1, [
                    ["fixed-a", [
                        true, 1, 2, 3, 4, 5.5, 6.25, "str", "bin",
                        "12345678.90", "123456789012345678.12345", 19500,
                        "2023-11-14 22:13:20.123", "2023-11-14 22:13:20.123456789",
                        "2023-11-14 22:13:20.123", "2023-11-14 22:13:20.123456",
                        [7, null, 8], [["m1", 10], ["m2", null]], ["nested", 99]
                    ]],
                    ["fixed-b", [
                        null, null, null, null, null, null, null, null, null,
                        null, null, null, null, null, null, null, null, null, null
                    ]],
                    ["overflow", [
                        false, 9, 10, 11, 12, 13.5, 14.25, "overflow", "raw",
                        "-1.23", "-123456789012345678.12345", 19600,
                        "2027-01-15 08:00:00.321", "2027-01-15 08:00:00.321987654",
                        "2027-01-15 08:00:00.321", "2027-01-15 08:00:00.321987",
                        [42], [["om", 100]], ["overflow-nested", -7]
                    ]]
                ]],
                [0, 2, null],
                [0, 3, []]
            ])"));
    ASSERT_TRUE(success);

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::Field> access_field,
                         BuildMapSharedShreddingAccessField(fields[1], {"fixed-a"}));
    auto read_schema = arrow::schema({arrow::field("id", arrow::int32()), access_field});
    auto expected_type = arrow::struct_({
        arrow::field("_VALUE_KIND", arrow::int8()),
        arrow::field("id", arrow::int32()),
        access_field,
    });
    ASSERT_OK_AND_ASSIGN(success, ReadAndCheckWithReadSchema(options, read_schema, expected_type,
                                                             R"([
                [0, 1, [[
                    true, 1, 2, 3, 4, 5.5, 6.25, "str", "bin",
                    "12345678.90", "123456789012345678.12345", 19500,
                    "2023-11-14 22:13:20.123", "2023-11-14 22:13:20.123456789",
                    "2023-11-14 22:13:20.123", "2023-11-14 22:13:20.123456",
                    [7, null, 8], [["m1", 10], ["m2", null]], ["nested", 99]
                ]]],
                [0, 2, null],
                [0, 3, [null]]
            ])"));
    ASSERT_TRUE(success);
}

TEST_P(WriteAndReadInteTest, TestMapSharedShreddingStructValueSchemaEvolutionReadFails) {
    auto [file_format, file_system] = GetParam();
    if (file_format == "avro" || file_format == "mosaic" || file_format == "lance") {
        return;
    }

    auto tag_value_type = arrow::struct_({
        arrow::field("v", arrow::int64()),
        arrow::field("label", arrow::utf8()),
    });
    auto profile_type = arrow::struct_({
        arrow::field("name", arrow::utf8()),
        arrow::field("score", arrow::int64()),
    });
    arrow::FieldVector fields = {
        arrow::field("id", arrow::int32()),
        arrow::field("tags", arrow::map(arrow::utf8(), tag_value_type)),
        arrow::field("profile", profile_type),
    };
    std::map<std::string, std::string> options = {
        {Options::FILE_FORMAT, file_format},
        {Options::TARGET_FILE_SIZE, "1024"},
        {Options::BUCKET, "-1"},
        {Options::FILE_SYSTEM, file_system},
        {"fields.tags.map.storage-layout", "shared-shredding"},
        {"fields.tags.map.shared-shredding.max-columns", "1"},
    };
    if (file_system == "jindo") {
        options = AddOptionsForJindo(options);
    }
    ASSERT_OK_AND_ASSIGN(auto helper,
                         TestHelper::Create(test_dir_, arrow::schema(fields),
                                            /*partition_keys=*/{}, /*primary_keys=*/{}, options,
                                            /*is_streaming_mode=*/false));
    ASSERT_OK_AND_ASSIGN(auto batch,
                         TestHelper::MakeRecordBatch(arrow::struct_(fields),
                                                     R"([
                [1, [["a", [10, "one"]], ["z", [11, "overflow"]]], ["alice", 100]],
                [2, [["a", [20, "two"]]], ["bob", 200]]
            ])",
                                                     /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK(helper->WriteAndCommit(std::move(batch), /*commit_identifier=*/0,
                                     /*expected_commit_messages=*/std::nullopt));

    arrow::FieldVector expected_fields = fields;
    expected_fields.insert(expected_fields.begin(), arrow::field("_VALUE_KIND", arrow::int8()));
    ASSERT_OK_AND_ASSIGN(auto splits,
                         helper->NewScan(StartupMode::LatestFull(), /*snapshot_id=*/std::nullopt));
    ASSERT_OK_AND_ASSIGN(bool success,
                         helper->ReadAndCheckResult(arrow::struct_(expected_fields), splits,
                                                    R"([
                [0, 1, [["a", [10, "one"]], ["z", [11, "overflow"]]], ["alice", 100]],
                [0, 2, [["a", [20, "two"]]], ["bob", 200]]
            ])"));
    ASSERT_TRUE(success);

    std::string table_path = PathUtil::JoinPath(test_dir_, "foo.db/bar");
    SchemaManager schema_manager(dir_->GetFileSystem(), table_path);
    ASSERT_OK_AND_ASSIGN(auto schema_v0, schema_manager.ReadSchema(0));
    std::vector<DataField> fields_v0 = schema_v0->Fields();

    auto read_fields = [&](const std::vector<std::string>& field_names) -> Status {
        PAIMON_ASSIGN_OR_RAISE(auto plan, InnerScan(options));
        ReadContextBuilder read_context_builder(table_path);
        read_context_builder.SetOptions(options).SetReadFieldNames(field_names);
        PAIMON_ASSIGN_OR_RAISE(auto read_context, read_context_builder.Finish());
        PAIMON_ASSIGN_OR_RAISE(auto table_read, TableRead::Create(std::move(read_context)));
        PAIMON_ASSIGN_OR_RAISE(auto batch_reader, table_read->CreateReader(plan->Splits()));
        PAIMON_ASSIGN_OR_RAISE(auto actual,
                               ReadResultCollector::CollectResult(std::move(batch_reader)));
        (void)actual;
        return Status::OK();
    };

    auto tag_field = fields_v0[1].ArrowField();
    auto tag_map = checked_pointer_cast<arrow::MapType>(tag_field->type());
    auto tag_value_struct = checked_pointer_cast<arrow::StructType>(tag_map->item_type());

    // Simulate alter table changing the shared-shredding MAP value struct field type.
    auto changed_tag_value_type =
        arrow::map(tag_map->key_type(), tag_map->item_field()->WithType(arrow::struct_({
                                            tag_value_struct->field(0)->WithType(arrow::utf8()),
                                            tag_value_struct->field(1),
                                        })));
    std::vector<DataField> fields_with_changed_tag_value = fields_v0;
    fields_with_changed_tag_value[1] =
        DataField(fields_v0[1].Id(), tag_field->WithType(changed_tag_value_type));
    ASSERT_OK(WriteNextSchema(fields_with_changed_tag_value, schema_v0->HighestFieldId(), options));
    ASSERT_NOK_WITH_MSG(
        read_fields({"tags"}),
        "PruneDataType nested item type mismatch inside map: read string vs data int64");

    auto profile_field = fields_v0[2].ArrowField();
    auto profile_struct = checked_pointer_cast<arrow::StructType>(profile_field->type());

    // Simulate alter table renaming a nested field inside a STRUCT column.
    std::vector<DataField> fields_with_renamed_profile_child = fields_v0;
    auto renamed_profile_type = arrow::struct_({
        profile_struct->field(0)->WithName("renamed_name"),
        profile_struct->field(1),
    });
    fields_with_renamed_profile_child[2] =
        DataField(fields_v0[2].Id(), profile_field->WithType(renamed_profile_type));
    ASSERT_OK(
        WriteNextSchema(fields_with_renamed_profile_child, schema_v0->HighestFieldId(), options));
    ASSERT_NOK_WITH_MSG(read_fields({"profile"}),
                        "name mismatch: read 'renamed_name' vs data 'name'");

    // Simulate alter table changing a nested field type inside a STRUCT column.
    std::vector<DataField> fields_with_changed_profile_child_type = fields_v0;
    auto changed_profile_type = arrow::struct_({
        profile_struct->field(0),
        profile_struct->field(1)->WithType(arrow::utf8()),
    });
    fields_with_changed_profile_child_type[2] =
        DataField(fields_v0[2].Id(), profile_field->WithType(changed_profile_type));
    ASSERT_OK(WriteNextSchema(fields_with_changed_profile_child_type, schema_v0->HighestFieldId(),
                              options));
    ASSERT_NOK_WITH_MSG(read_fields({"profile"}),
                        "PruneDataType nested field type mismatch for 'score': read string vs "
                        "data int64");
}

// Keep ORC lazy dictionary decoding enabled across a default -> shared-shredding schema change.
// The test inspects every user-visible batch directly, because ReadResultCollector would otherwise
// decode dictionary arrays and hide a type mismatch between old and new files.
TEST_P(WriteAndReadInteTest, TestOrcDictionaryLazyDecodingWithSharedShredding) {
    auto [file_format, file_system] = GetParam();
    if (file_format != "orc") {
        return;
    }

    arrow::FieldVector fields = {
        arrow::field("id", arrow::int32()),
        arrow::field("tags", arrow::map(arrow::utf8(), arrow::utf8())),
    };
    std::map<std::string, std::string> options = {
        {Options::FILE_FORMAT, file_format},
        {Options::TARGET_FILE_SIZE, "1024"},
        {Options::BUCKET, "-1"},
        {Options::FILE_SYSTEM, file_system},
        {"fields.tags.map.storage-layout", "default"},
        {"orc.read.enable-lazy-decoding", "true"},
        {"orc.dictionary-key-size-threshold", "1"},
    };
    if (file_system == "jindo") {
        options = AddOptionsForJindo(options);
    }
    ASSERT_OK_AND_ASSIGN(auto helper,
                         TestHelper::Create(test_dir_, arrow::schema(fields),
                                            /*partition_keys=*/{}, /*primary_keys=*/{}, options,
                                            /*is_streaming_mode=*/false));
    ASSERT_OK_AND_ASSIGN(auto batch_v0,
                         TestHelper::MakeRecordBatch(arrow::struct_(fields),
                                                     R"([
                [1, [["a", "red"], ["z", "blue"]]],
                [2, [["a", "red"], ["z", "green"]]]
            ])",
                                                     /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK(helper->WriteAndCommit(std::move(batch_v0), /*commit_identifier=*/0,
                                     /*expected_commit_messages=*/std::nullopt));

    std::map<std::string, std::string> options_v1 = options;
    options_v1["fields.tags.map.storage-layout"] = "shared-shredding";
    options_v1["fields.tags.map.shared-shredding.max-columns"] = "1";
    ASSERT_OK(WriteNextSchema({DataField(0, fields[0]), DataField(1, fields[1])},
                              /*highest_field_id=*/1, options_v1));

    helper.reset();
    std::string table_path = PathUtil::JoinPath(test_dir_, "foo.db/bar");
    ASSERT_OK_AND_ASSIGN(helper, TestHelper::Create(table_path, options_v1,
                                                    /*is_streaming_mode=*/false));
    ASSERT_OK_AND_ASSIGN(auto batch_v1,
                         TestHelper::MakeRecordBatch(arrow::struct_(fields),
                                                     R"([
                [3, [["a", "red"], ["z", "yellow"]]],
                [4, [["a", "red"]]]
            ])",
                                                     /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK(helper->WriteAndCommit(std::move(batch_v1), /*commit_identifier=*/1,
                                     /*expected_commit_messages=*/std::nullopt));

    arrow::FieldVector expected_fields = fields;
    expected_fields.insert(expected_fields.begin(), arrow::field("_VALUE_KIND", arrow::int8()));
    ASSERT_OK_AND_ASSIGN(auto splits,
                         helper->NewScan(StartupMode::LatestFull(), /*snapshot_id=*/std::nullopt));
    ASSERT_OK_AND_ASSIGN(bool success,
                         helper->ReadAndCheckResult(arrow::struct_(expected_fields), splits,
                                                    R"([
                [0, 1, [["a", "red"], ["z", "blue"]]],
                [0, 2, [["a", "red"], ["z", "green"]]],
                [0, 3, [["a", "red"], ["z", "yellow"]]],
                [0, 4, [["a", "red"]]]
            ])"));
    ASSERT_TRUE(success);

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::Field> access_field,
                         BuildMapSharedShreddingAccessField(fields[1], {"z", "a"}));
    auto read_schema = arrow::schema({arrow::field("id", arrow::int32()), access_field});
    auto expected_type = arrow::struct_({
        arrow::field("_VALUE_KIND", arrow::int8()),
        arrow::field("id", arrow::int32()),
        access_field,
    });
    ASSERT_OK_AND_ASSIGN(success, ReadAndCheckWithReadSchema(options_v1, read_schema, expected_type,
                                                             R"([
                [0, 1, ["blue", "red"]],
                [0, 2, ["green", "red"]],
                [0, 3, ["yellow", "red"]],
                [0, 4, [null, "red"]]
            ])"));
    ASSERT_TRUE(success);
}

// Verify shared-shredding in the PK read path.
TEST_P(WriteAndReadInteTest, TestPkSharedShreddingMap) {
    auto [file_format, file_system] = GetParam();
    if (file_format == "avro" || file_format == "mosaic" || file_format == "lance") {
        return;
    }

    arrow::FieldVector fields = {
        arrow::field("pk", arrow::int32()),
        arrow::field("tags", arrow::map(arrow::utf8(), arrow::int64())),
    };
    std::map<std::string, std::string> options = {
        {Options::FILE_FORMAT, file_format},
        {Options::TARGET_FILE_SIZE, "1024"},
        {Options::BUCKET, "1"},
        {Options::FILE_SYSTEM, file_system},
        {"fields.tags.map.storage-layout", "shared-shredding"},
        {"fields.tags.map.shared-shredding.max-columns", "1"},
    };
    if (file_system == "jindo") {
        options = AddOptionsForJindo(options);
    }
    ASSERT_OK_AND_ASSIGN(auto helper,
                         TestHelper::Create(test_dir_, arrow::schema(fields),
                                            /*partition_keys=*/{}, /*primary_keys=*/{"pk"}, options,
                                            /*is_streaming_mode=*/true));

    ASSERT_OK_AND_ASSIGN(auto batch_0, TestHelper::MakeRecordBatch(
                                           arrow::struct_(fields),
                                           R"([[1, [["a", 10], ["z", 11]]], [2, [["b", 20]]]])",
                                           /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK(helper->WriteAndCommit(std::move(batch_0), /*commit_identifier=*/0,
                                     /*expected_commit_messages=*/std::nullopt));
    ASSERT_OK_AND_ASSIGN(auto batch_1, TestHelper::MakeRecordBatch(
                                           arrow::struct_(fields),
                                           R"([[1, [["a", 100], ["z", 101]]], [3, [["c", 30]]]])",
                                           /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK(helper->WriteAndCommit(std::move(batch_1), /*commit_identifier=*/1,
                                     /*expected_commit_messages=*/std::nullopt));

    arrow::FieldVector expected_fields = fields;
    expected_fields.insert(expected_fields.begin(), arrow::field("_VALUE_KIND", arrow::int8()));
    ASSERT_OK_AND_ASSIGN(auto splits,
                         helper->NewScan(StartupMode::LatestFull(), /*snapshot_id=*/std::nullopt));
    ASSERT_OK_AND_ASSIGN(bool success,
                         helper->ReadAndCheckResult(arrow::struct_(expected_fields), splits,
                                                    R"([
                [0, 1, [["a", 100], ["z", 101]]],
                [0, 2, [["b", 20]]],
                [0, 3, [["c", 30]]]
            ])"));
    ASSERT_TRUE(success);

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::Field> access_field,
                         BuildMapSharedShreddingAccessField(fields[1], {"a", "z"}));
    auto read_schema = arrow::schema({arrow::field("pk", arrow::int32()), access_field});
    auto expected_type = arrow::struct_({
        arrow::field("_VALUE_KIND", arrow::int8()),
        arrow::field("pk", arrow::int32()),
        access_field,
    });
    ASSERT_OK_AND_ASSIGN(success, ReadAndCheckWithReadSchema(options, read_schema, expected_type,
                                                             R"([
                [0, 1, [100, 101]],
                [0, 2, [null, null]],
                [0, 3, [null, null]]
            ])"));
    ASSERT_TRUE(success);
}

TEST_P(WriteAndReadInteTest, TestSharedShreddingPartialKeyRecallWithOverflow) {
    auto [file_format, file_system] = GetParam();
    if (file_format == "avro" || file_format == "mosaic" || file_format == "lance") {
        return;
    }

    auto map_type = arrow::map(arrow::utf8(), arrow::int64());
    arrow::FieldVector fields = {
        arrow::field("id", arrow::int32()),
        arrow::field("tags", map_type),
    };
    std::map<std::string, std::string> options = {
        {Options::FILE_FORMAT, file_format},
        {Options::TARGET_FILE_SIZE, "1024"},
        {Options::BUCKET, "-1"},
        {Options::FILE_SYSTEM, file_system},
        {"fields.tags.map.storage-layout", "shared-shredding"},
        {"fields.tags.map.shared-shredding.max-columns", "2"},
    };
    if (file_system == "jindo") {
        options = AddOptionsForJindo(options);
    }
    ASSERT_OK_AND_ASSIGN(auto helper,
                         TestHelper::Create(test_dir_, arrow::schema(fields),
                                            /*partition_keys=*/{}, /*primary_keys=*/{}, options,
                                            /*is_streaming_mode=*/false));

    // max-columns=2, so keys are allocated in insertion order:
    // Row 1: {a:1, b:2, c:3, d:4} -> physical cols: a, b; overflow: c, d
    // Row 2: {a:10, b:20}          -> physical cols: a, b; no overflow
    // Row 3: null
    ASSERT_OK_AND_ASSIGN(auto batch,
                         TestHelper::MakeRecordBatch(arrow::struct_(fields),
                                                     R"([
                [1, [["a", 1], ["b", 2], ["c", 3], ["d", 4]]],
                [2, [["a", 10], ["b", 20]]],
                [3, null]
            ])",
                                                     /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK(helper->WriteAndCommit(std::move(batch), /*commit_identifier=*/0,
                                     /*expected_commit_messages=*/std::nullopt));

    // Sub-case 1: read only key "a" (in physical column)
    {
        auto selected_keys_meta =
            arrow::KeyValueMetadata::Make({"paimon.map.selected-keys"}, {"a"});
        auto read_schema = arrow::schema({
            arrow::field("id", arrow::int32()),
            arrow::field("tags", map_type)->WithMetadata(selected_keys_meta),
        });
        auto expected_type = arrow::struct_({
            arrow::field("_VALUE_KIND", arrow::int8()),
            arrow::field("id", arrow::int32()),
            arrow::field("tags", map_type),
        });
        ASSERT_OK_AND_ASSIGN(bool success,
                             ReadAndCheckWithReadSchema(options, read_schema, expected_type,
                                                        R"([
                    [0, 1, [["a", 1]]],
                    [0, 2, [["a", 10]]],
                    [0, 3, null]
                ])"));
        ASSERT_TRUE(success);
    }

    // Sub-case 2: read only key "c" (in overflow)
    {
        auto selected_keys_meta =
            arrow::KeyValueMetadata::Make({"paimon.map.selected-keys"}, {"c"});
        auto read_schema = arrow::schema({
            arrow::field("id", arrow::int32()),
            arrow::field("tags", map_type)->WithMetadata(selected_keys_meta),
        });
        auto expected_type = arrow::struct_({
            arrow::field("_VALUE_KIND", arrow::int8()),
            arrow::field("id", arrow::int32()),
            arrow::field("tags", map_type),
        });
        ASSERT_OK_AND_ASSIGN(bool success,
                             ReadAndCheckWithReadSchema(options, read_schema, expected_type,
                                                        R"([
                    [0, 1, [["c", 3]]],
                    [0, 2, []],
                    [0, 3, null]
                ])"));
        ASSERT_TRUE(success);
    }

    // Sub-case 3: read keys "c" and "a" (cross physical + overflow), order follows user request
    {
        auto selected_keys_meta =
            arrow::KeyValueMetadata::Make({"paimon.map.selected-keys"}, {"c,a"});
        auto read_schema = arrow::schema({
            arrow::field("id", arrow::int32()),
            arrow::field("tags", map_type)->WithMetadata(selected_keys_meta),
        });
        auto expected_type = arrow::struct_({
            arrow::field("_VALUE_KIND", arrow::int8()),
            arrow::field("id", arrow::int32()),
            arrow::field("tags", map_type),
        });
        ASSERT_OK_AND_ASSIGN(bool success,
                             ReadAndCheckWithReadSchema(options, read_schema, expected_type,
                                                        R"([
                    [0, 1, [["c", 3], ["a", 1]]],
                    [0, 2, [["a", 10]]],
                    [0, 3, null]
                ])"));
        ASSERT_TRUE(success);
    }

    // Sub-case 4: selected keys are exposed as STRUCT children instead of a filtered MAP.
    {
        ASSERT_OK_AND_ASSIGN(
            std::shared_ptr<arrow::Field> access_field,
            BuildMapSharedShreddingAccessField(arrow::field("tags", map_type), {"c", "a"}));

        auto read_schema = arrow::schema({arrow::field("id", arrow::int32()), access_field});
        auto expected_type = arrow::struct_({
            arrow::field("_VALUE_KIND", arrow::int8()),
            arrow::field("id", arrow::int32()),
            access_field,
        });
        ASSERT_OK_AND_ASSIGN(bool success,
                             ReadAndCheckWithReadSchema(options, read_schema, expected_type,
                                                        R"([
                    [0, 1, [3, 1]],
                    [0, 2, [null, 10]],
                    [0, 3, null]
                ])"));
        ASSERT_TRUE(success);
    }
}

TEST_P(WriteAndReadInteTest, TestSharedShreddingPartialKeyRecallWithNullOrMissingKey) {
    auto [file_format, file_system] = GetParam();
    if (file_format == "avro" || file_format == "mosaic" || file_format == "lance") {
        return;
    }

    auto map_type = arrow::map(arrow::utf8(), arrow::int64());
    arrow::FieldVector fields = {
        arrow::field("id", arrow::int32()),
        arrow::field("tags", map_type),
    };
    std::map<std::string, std::string> options = {
        {Options::FILE_FORMAT, file_format},
        {Options::TARGET_FILE_SIZE, "1024"},
        {Options::BUCKET, "-1"},
        {Options::FILE_SYSTEM, file_system},
        {"fields.tags.map.storage-layout", "shared-shredding"},
        {"fields.tags.map.shared-shredding.max-columns", "3"},
    };
    if (file_system == "jindo") {
        options = AddOptionsForJindo(options);
    }
    ASSERT_OK_AND_ASSIGN(auto helper,
                         TestHelper::Create(test_dir_, arrow::schema(fields),
                                            /*partition_keys=*/{}, /*primary_keys=*/{}, options,
                                            /*is_streaming_mode=*/false));

    // Row 1: tags=null
    // Row 2: tags={b:2} (no key "a")
    // Row 3: tags={a:30, b:40}
    ASSERT_OK_AND_ASSIGN(auto batch,
                         TestHelper::MakeRecordBatch(arrow::struct_(fields),
                                                     R"([
                [1, null],
                [2, [["b", 2]]],
                [3, [["a", 30], ["b", 40]]]
            ])",
                                                     /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK(helper->WriteAndCommit(std::move(batch), /*commit_identifier=*/0,
                                     /*expected_commit_messages=*/std::nullopt));

    // Sub-case 1: row with null tags, request key "a" -> tags should be null
    // Sub-case 2: row without key "a", request key "a" -> key "a" maps to null value
    // Sub-case 3: row with key "a", request key "a" -> normal value
    {
        auto selected_keys_meta =
            arrow::KeyValueMetadata::Make({"paimon.map.selected-keys"}, {"a"});
        auto read_schema = arrow::schema({
            arrow::field("id", arrow::int32()),
            arrow::field("tags", map_type)->WithMetadata(selected_keys_meta),
        });
        auto expected_type = arrow::struct_({
            arrow::field("_VALUE_KIND", arrow::int8()),
            arrow::field("id", arrow::int32()),
            arrow::field("tags", map_type),
        });
        ASSERT_OK_AND_ASSIGN(bool success,
                             ReadAndCheckWithReadSchema(options, read_schema, expected_type,
                                                        R"([
                    [0, 1, null],
                    [0, 2, []],
                    [0, 3, [["a", 30]]]
                ])"));
        ASSERT_TRUE(success);
    }

    // Sub-case 4: request a key that was never written ("nonexistent") -> all rows have null value
    {
        auto selected_keys_meta =
            arrow::KeyValueMetadata::Make({"paimon.map.selected-keys"}, {"nonexistent"});
        auto read_schema = arrow::schema({
            arrow::field("id", arrow::int32()),
            arrow::field("tags", map_type)->WithMetadata(selected_keys_meta),
        });
        auto expected_type = arrow::struct_({
            arrow::field("_VALUE_KIND", arrow::int8()),
            arrow::field("id", arrow::int32()),
            arrow::field("tags", map_type),
        });
        ASSERT_OK_AND_ASSIGN(bool success,
                             ReadAndCheckWithReadSchema(options, read_schema, expected_type,
                                                        R"([
                    [0, 1, null],
                    [0, 2, []],
                    [0, 3, []]
                ])"));
        ASSERT_TRUE(success);
    }

    // Sub-case 5: expose an existing and a never-written key as STRUCT children.
    {
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::Field> access_field,
                             BuildMapSharedShreddingAccessField(fields[1], {"a", "nonexistent"}));
        auto read_schema = arrow::schema({arrow::field("id", arrow::int32()), access_field});
        auto expected_type = arrow::struct_({
            arrow::field("_VALUE_KIND", arrow::int8()),
            arrow::field("id", arrow::int32()),
            access_field,
        });
        ASSERT_OK_AND_ASSIGN(bool success,
                             ReadAndCheckWithReadSchema(options, read_schema, expected_type,
                                                        R"([
                    [0, 1, null],
                    [0, 2, [null, null]],
                    [0, 3, [30, null]]
                ])"));
        ASSERT_TRUE(success);
    }
}

TEST_P(WriteAndReadInteTest, TestSharedShreddingPartialKeyRecallMultipleColumns) {
    auto [file_format, file_system] = GetParam();
    if (file_format == "avro" || file_format == "mosaic" || file_format == "lance") {
        return;
    }

    auto map_type = arrow::map(arrow::utf8(), arrow::int64());
    arrow::FieldVector fields = {
        arrow::field("id", arrow::int32()),
        arrow::field("tags", map_type),
        arrow::field("metrics", map_type),
    };
    std::map<std::string, std::string> options = {
        {Options::FILE_FORMAT, file_format},
        {Options::TARGET_FILE_SIZE, "1024"},
        {Options::BUCKET, "-1"},
        {Options::FILE_SYSTEM, file_system},
        {"fields.tags.map.storage-layout", "shared-shredding"},
        {"fields.tags.map.shared-shredding.max-columns", "3"},
        {"fields.metrics.map.storage-layout", "shared-shredding"},
        {"fields.metrics.map.shared-shredding.max-columns", "3"},
    };
    if (file_system == "jindo") {
        options = AddOptionsForJindo(options);
    }
    ASSERT_OK_AND_ASSIGN(auto helper,
                         TestHelper::Create(test_dir_, arrow::schema(fields),
                                            /*partition_keys=*/{}, /*primary_keys=*/{}, options,
                                            /*is_streaming_mode=*/false));

    ASSERT_OK_AND_ASSIGN(auto batch,
                         TestHelper::MakeRecordBatch(arrow::struct_(fields),
                                                     R"([
                [1, [["a", 1], ["b", 2]], [["x", 100], ["y", 200]]],
                [2, [["a", 10], ["c", 30]], [["x", 1000], ["z", 3000]]]
            ])",
                                                     /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK(helper->WriteAndCommit(std::move(batch), /*commit_identifier=*/0,
                                     /*expected_commit_messages=*/std::nullopt));

    // Sub-case 1: partial key recall on both columns independently
    {
        auto tags_meta = arrow::KeyValueMetadata::Make({"paimon.map.selected-keys"}, {"a"});
        auto metrics_meta = arrow::KeyValueMetadata::Make({"paimon.map.selected-keys"}, {"x"});
        auto read_schema = arrow::schema({
            arrow::field("id", arrow::int32()),
            arrow::field("tags", map_type)->WithMetadata(tags_meta),
            arrow::field("metrics", map_type)->WithMetadata(metrics_meta),
        });
        auto expected_type = arrow::struct_({
            arrow::field("_VALUE_KIND", arrow::int8()),
            arrow::field("id", arrow::int32()),
            arrow::field("tags", map_type),
            arrow::field("metrics", map_type),
        });
        ASSERT_OK_AND_ASSIGN(bool success,
                             ReadAndCheckWithReadSchema(options, read_schema, expected_type,
                                                        R"([
                    [0, 1, [["a", 1]], [["x", 100]]],
                    [0, 2, [["a", 10]], [["x", 1000]]]
                ])"));
        ASSERT_TRUE(success);
    }

    // Sub-case 2: partial key recall on tags + full recall on metrics
    {
        auto tags_meta = arrow::KeyValueMetadata::Make({"paimon.map.selected-keys"}, {"a,b"});
        auto read_schema = arrow::schema({
            arrow::field("id", arrow::int32()),
            arrow::field("tags", map_type)->WithMetadata(tags_meta),
            arrow::field("metrics", map_type),
        });
        auto expected_type = arrow::struct_({
            arrow::field("_VALUE_KIND", arrow::int8()),
            arrow::field("id", arrow::int32()),
            arrow::field("tags", map_type),
            arrow::field("metrics", map_type),
        });
        ASSERT_OK_AND_ASSIGN(bool success,
                             ReadAndCheckWithReadSchema(options, read_schema, expected_type,
                                                        R"([
                    [0, 1, [["a", 1], ["b", 2]], [["x", 100], ["y", 200]]],
                    [0, 2, [["a", 10]], [["x", 1000], ["z", 3000]]]
                ])"));
        ASSERT_TRUE(success);
    }

    // Sub-case 3: expose selected keys from multiple MAP columns as independent STRUCTs.
    {
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::Field> tags_access_field,
                             BuildMapSharedShreddingAccessField(fields[1], {"a", "b"}));
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::Field> metrics_access_field,
                             BuildMapSharedShreddingAccessField(fields[2], {"x"}));
        auto read_schema = arrow::schema(
            {arrow::field("id", arrow::int32()), tags_access_field, metrics_access_field});
        auto expected_type = arrow::struct_({
            arrow::field("_VALUE_KIND", arrow::int8()),
            arrow::field("id", arrow::int32()),
            tags_access_field,
            metrics_access_field,
        });
        ASSERT_OK_AND_ASSIGN(bool success,
                             ReadAndCheckWithReadSchema(options, read_schema, expected_type,
                                                        R"([
                    [0, 1, [1, 2], [100]],
                    [0, 2, [10, null], [1000]]
                ])"));
        ASSERT_TRUE(success);
    }
}

TEST_P(WriteAndReadInteTest, TestMapStorageLayoutDefaultToSharedShreddingPartialKeyRecall) {
    auto [file_format, file_system] = GetParam();
    if (file_format == "avro" || file_format == "mosaic" || file_format == "lance") {
        return;
    }

    auto map_type = arrow::map(arrow::utf8(), arrow::int64());
    arrow::FieldVector fields = {
        arrow::field("id", arrow::int32()),
        arrow::field("tags", map_type),
    };
    std::map<std::string, std::string> options_v0 = {
        {Options::FILE_FORMAT, file_format},
        {Options::TARGET_FILE_SIZE, "1024"},
        {Options::BUCKET, "-1"},
        {Options::FILE_SYSTEM, file_system},
        {"fields.tags.map.storage-layout", "default"},
    };
    if (file_system == "jindo") {
        options_v0 = AddOptionsForJindo(options_v0);
    }
    ASSERT_OK_AND_ASSIGN(auto helper,
                         TestHelper::Create(test_dir_, arrow::schema(fields),
                                            /*partition_keys=*/{}, /*primary_keys=*/{}, options_v0,
                                            /*is_streaming_mode=*/false));
    ASSERT_OK_AND_ASSIGN(auto batch_v0,
                         TestHelper::MakeRecordBatch(arrow::struct_(fields),
                                                     R"([
                [1, [["a", 10], ["b", 20]]],
                [2, null]
            ])",
                                                     /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK(helper->WriteAndCommit(std::move(batch_v0), /*commit_identifier=*/0,
                                     /*expected_commit_messages=*/std::nullopt));

    std::map<std::string, std::string> options_v1 = options_v0;
    options_v1["fields.tags.map.storage-layout"] = "shared-shredding";
    options_v1["fields.tags.map.shared-shredding.max-columns"] = "1";
    ASSERT_OK(WriteNextSchema({DataField(0, fields[0]), DataField(1, fields[1])},
                              /*highest_field_id=*/1, options_v1));
    helper.reset();
    ASSERT_OK_AND_ASSIGN(helper,
                         TestHelper::Create(PathUtil::JoinPath(test_dir_, "foo.db/bar"), options_v1,
                                            /*is_streaming_mode=*/false));
    ASSERT_OK_AND_ASSIGN(auto batch_v1,
                         TestHelper::MakeRecordBatch(arrow::struct_(fields),
                                                     R"([
                [3, [["a", 30], ["z", 31]]],
                [4, [["z", 41]]]
            ])",
                                                     /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK(helper->WriteAndCommit(std::move(batch_v1), /*commit_identifier=*/1,
                                     /*expected_commit_messages=*/std::nullopt));

    auto selected_keys_meta = arrow::KeyValueMetadata::Make({DataField::MAP_SELECTED_KEYS}, {"a"});
    auto read_schema = arrow::schema({
        arrow::field("id", arrow::int32()),
        arrow::field("tags", map_type)->WithMetadata(selected_keys_meta),
    });
    auto expected_type = arrow::struct_({
        arrow::field("_VALUE_KIND", arrow::int8()),
        arrow::field("id", arrow::int32()),
        arrow::field("tags", map_type),
    });
    ASSERT_OK_AND_ASSIGN(bool success,
                         ReadAndCheckWithReadSchema(options_v1, read_schema, expected_type,
                                                    R"([
                [0, 1, [["a", 10]]],
                [0, 2, null],
                [0, 3, [["a", 30]]],
                [0, 4, []]
            ])"));
    ASSERT_TRUE(success);

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::Field> access_field,
                         BuildMapSharedShreddingAccessField(arrow::field("tags", map_type), {"a"}));
    read_schema = arrow::schema({arrow::field("id", arrow::int32()), access_field});
    expected_type = arrow::struct_({
        arrow::field("_VALUE_KIND", arrow::int8()),
        arrow::field("id", arrow::int32()),
        access_field,
    });
    ASSERT_OK_AND_ASSIGN(success, ReadAndCheckWithReadSchema(options_v1, read_schema, expected_type,
                                                             R"([
                [0, 1, [10]],
                [0, 2, null],
                [0, 3, [30]],
                [0, 4, [null]]
            ])"));
    ASSERT_TRUE(success);
}

TEST_P(WriteAndReadInteTest, TestMapStorageLayoutSharedShreddingToDefaultPartialKeyRecall) {
    auto [file_format, file_system] = GetParam();
    if (file_format == "avro" || file_format == "mosaic" || file_format == "lance") {
        return;
    }

    auto map_type = arrow::map(arrow::utf8(), arrow::int64());
    arrow::FieldVector fields = {
        arrow::field("id", arrow::int32()),
        arrow::field("tags", map_type),
    };
    std::map<std::string, std::string> options_v0 = {
        {Options::FILE_FORMAT, file_format},
        {Options::TARGET_FILE_SIZE, "1024"},
        {Options::BUCKET, "-1"},
        {Options::FILE_SYSTEM, file_system},
        {"fields.tags.map.storage-layout", "shared-shredding"},
        {"fields.tags.map.shared-shredding.max-columns", "1"},
    };
    if (file_system == "jindo") {
        options_v0 = AddOptionsForJindo(options_v0);
    }
    ASSERT_OK_AND_ASSIGN(auto helper,
                         TestHelper::Create(test_dir_, arrow::schema(fields),
                                            /*partition_keys=*/{}, /*primary_keys=*/{}, options_v0,
                                            /*is_streaming_mode=*/false));
    ASSERT_OK_AND_ASSIGN(auto batch_v0,
                         TestHelper::MakeRecordBatch(arrow::struct_(fields),
                                                     R"([
                [1, [["a", 10], ["z", 11]]],
                [2, [["z", 21]]]
            ])",
                                                     /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK(helper->WriteAndCommit(std::move(batch_v0), /*commit_identifier=*/0,
                                     /*expected_commit_messages=*/std::nullopt));

    std::map<std::string, std::string> options_v1 = options_v0;
    options_v1["fields.tags.map.storage-layout"] = "default";
    options_v1.erase("fields.tags.map.shared-shredding.max-columns");
    ASSERT_OK(WriteNextSchema({DataField(0, fields[0]), DataField(1, fields[1])},
                              /*highest_field_id=*/1, options_v1));
    helper.reset();
    ASSERT_OK_AND_ASSIGN(helper,
                         TestHelper::Create(PathUtil::JoinPath(test_dir_, "foo.db/bar"), options_v1,
                                            /*is_streaming_mode=*/false));
    ASSERT_OK_AND_ASSIGN(auto batch_v1,
                         TestHelper::MakeRecordBatch(arrow::struct_(fields),
                                                     R"([
                [3, [["a", 30], ["z", 31]]],
                [4, null]
            ])",
                                                     /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK(helper->WriteAndCommit(std::move(batch_v1), /*commit_identifier=*/1,
                                     /*expected_commit_messages=*/std::nullopt));

    auto selected_keys_meta = arrow::KeyValueMetadata::Make({DataField::MAP_SELECTED_KEYS}, {"a"});
    auto read_schema = arrow::schema({
        arrow::field("id", arrow::int32()),
        arrow::field("tags", map_type)->WithMetadata(selected_keys_meta),
    });
    auto expected_type = arrow::struct_({
        arrow::field("_VALUE_KIND", arrow::int8()),
        arrow::field("id", arrow::int32()),
        arrow::field("tags", map_type),
    });
    ASSERT_OK_AND_ASSIGN(bool success,
                         ReadAndCheckWithReadSchema(options_v1, read_schema, expected_type,
                                                    R"([
                [0, 1, [["a", 10]]],
                [0, 2, []],
                [0, 3, [["a", 30]]],
                [0, 4, null]
            ])"));
    ASSERT_TRUE(success);

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::Field> access_field,
                         BuildMapSharedShreddingAccessField(fields[1], {"a"}));
    read_schema = arrow::schema({arrow::field("id", arrow::int32()), access_field});
    expected_type = arrow::struct_({
        arrow::field("_VALUE_KIND", arrow::int8()),
        arrow::field("id", arrow::int32()),
        access_field,
    });
    ASSERT_NOK_WITH_MSG(ReadAndCheckWithReadSchema(options_v1, read_schema, expected_type,
                                                   R"([
                [0, 1, [10]],
                [0, 2, [null]],
                [0, 3, [30]],
                [0, 4, null]
            ])"),
                        "Selected-key MAP pushdown only supports top-level shared-shredding MAP "
                        "field: tags");
}

TEST_P(WriteAndReadInteTest, TestSharedShreddingDuplicateSelectedKeys) {
    auto [file_format, file_system] = GetParam();
    if (file_format == "avro" || file_format == "mosaic" || file_format == "lance") {
        return;
    }

    auto map_type = arrow::map(arrow::utf8(), arrow::int64());
    arrow::FieldVector fields = {
        arrow::field("id", arrow::int32()),
        arrow::field("tags", map_type),
    };
    std::map<std::string, std::string> options = {
        {Options::FILE_FORMAT, file_format},
        {Options::TARGET_FILE_SIZE, "1024"},
        {Options::BUCKET, "-1"},
        {Options::FILE_SYSTEM, file_system},
        {"fields.tags.map.storage-layout", "shared-shredding"},
        {"fields.tags.map.shared-shredding.max-columns", "1"},
    };
    if (file_system == "jindo") {
        options = AddOptionsForJindo(options);
    }
    ASSERT_OK_AND_ASSIGN(auto helper,
                         TestHelper::Create(test_dir_, arrow::schema(fields),
                                            /*partition_keys=*/{}, /*primary_keys=*/{}, options,
                                            /*is_streaming_mode=*/false));
    ASSERT_OK_AND_ASSIGN(auto batch, TestHelper::MakeRecordBatch(
                                         arrow::struct_(fields), R"([[1, [["a", 10], ["b", 20]]]])",
                                         /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK(helper->WriteAndCommit(std::move(batch), /*commit_identifier=*/0,
                                     /*expected_commit_messages=*/std::nullopt));

    auto selected_keys_meta =
        arrow::KeyValueMetadata::Make({DataField::MAP_SELECTED_KEYS}, {"a,a"});
    auto read_schema = arrow::schema({
        arrow::field("id", arrow::int32()),
        arrow::field("tags", map_type)->WithMetadata(selected_keys_meta),
    });
    auto expected_type = arrow::struct_({
        arrow::field("_VALUE_KIND", arrow::int8()),
        arrow::field("id", arrow::int32()),
        arrow::field("tags", map_type),
    });
    ASSERT_NOK_WITH_MSG(ReadAndCheckWithReadSchema(options, read_schema, expected_type, "[]"),
                        "Duplicate selected key 'a'");
}

TEST_P(WriteAndReadInteTest, TestSharedShreddingAllNullMapColumn) {
    auto [file_format, file_system] = GetParam();
    if (file_format == "avro" || file_format == "mosaic" || file_format == "lance") {
        return;
    }

    auto map_type = arrow::map(arrow::utf8(), arrow::int64());
    arrow::FieldVector fields = {
        arrow::field("id", arrow::int32()),
        arrow::field("tags", map_type),
    };
    std::map<std::string, std::string> options = {
        {Options::FILE_FORMAT, file_format},
        {Options::TARGET_FILE_SIZE, "1024"},
        {Options::BUCKET, "-1"},
        {Options::FILE_SYSTEM, file_system},
        {"fields.tags.map.storage-layout", "shared-shredding"},
        {"fields.tags.map.shared-shredding.max-columns", "1"},
    };
    if (file_system == "jindo") {
        options = AddOptionsForJindo(options);
    }
    ASSERT_OK_AND_ASSIGN(auto helper,
                         TestHelper::Create(test_dir_, arrow::schema(fields),
                                            /*partition_keys=*/{}, /*primary_keys=*/{}, options,
                                            /*is_streaming_mode=*/false));
    ASSERT_OK_AND_ASSIGN(auto batch,
                         TestHelper::MakeRecordBatch(arrow::struct_(fields),
                                                     R"([
                [1, null],
                [2, null],
                [3, null]
            ])",
                                                     /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK(helper->WriteAndCommit(std::move(batch), /*commit_identifier=*/0,
                                     /*expected_commit_messages=*/std::nullopt));

    arrow::FieldVector expected_fields = fields;
    expected_fields.insert(expected_fields.begin(), arrow::field("_VALUE_KIND", arrow::int8()));
    ASSERT_OK_AND_ASSIGN(auto splits,
                         helper->NewScan(StartupMode::LatestFull(), /*snapshot_id=*/std::nullopt));
    ASSERT_OK_AND_ASSIGN(bool success,
                         helper->ReadAndCheckResult(arrow::struct_(expected_fields), splits,
                                                    R"([
                [0, 1, null],
                [0, 2, null],
                [0, 3, null]
            ])"));
    ASSERT_TRUE(success);

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::Field> access_field,
                         BuildMapSharedShreddingAccessField(fields[1], {"a"}));
    auto read_schema = arrow::schema({arrow::field("id", arrow::int32()), access_field});
    auto expected_type = arrow::struct_({
        arrow::field("_VALUE_KIND", arrow::int8()),
        arrow::field("id", arrow::int32()),
        access_field,
    });
    ASSERT_OK_AND_ASSIGN(success, ReadAndCheckWithReadSchema(options, read_schema, expected_type,
                                                             R"([
                [0, 1, null],
                [0, 2, null],
                [0, 3, null]
            ])"));
    ASSERT_TRUE(success);
}

#ifdef PAIMON_ENABLE_VORTEX
TEST(VortexVectorWriteInteTest, TestAppendVectorReadWrite) {
    auto dir = UniqueTestDirectory::Create("local");
    ASSERT_NE(dir, nullptr);
    auto vector_type =
        arrow::fixed_size_list(arrow::field("item", arrow::float32(), /*nullable=*/false), 3);
    arrow::FieldVector fields = {
        arrow::field("id", arrow::int32()), arrow::field("embedding", vector_type),
        arrow::field("payload", arrow::struct_({arrow::field("embedding", vector_type)}))};
    std::map<std::string, std::string> options = {
        {Options::FILE_FORMAT, "vortex"}, {Options::BUCKET, "-1"}, {Options::FILE_SYSTEM, "local"}};
    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<TestHelper> helper,
        TestHelper::Create(dir->Str(), arrow::schema(fields), /*partition_keys=*/{},
                           /*primary_keys=*/{}, options, /*is_streaming_mode=*/false));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RecordBatch> batch,
                         TestHelper::MakeRecordBatch(arrow::struct_(fields), R"([
            [1, [1, 2, 3], [[4, 5, 6]]],
            [2, null, [null]],
            [3, [7, 8, 9], null]
        ])",
                                                     /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<CommitMessage>> commit_messages,
                         helper->WriteAndCommit(std::move(batch), /*commit_identifier=*/0,
                                                /*expected_commit_messages=*/std::nullopt));
    ASSERT_FALSE(commit_messages.empty());

    arrow::FieldVector result_fields = fields;
    result_fields.insert(result_fields.begin(), arrow::field("_VALUE_KIND", arrow::int8()));
    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<Split>> splits,
                         helper->NewScan(StartupMode::LatestFull(), /*snapshot_id=*/std::nullopt));
    ASSERT_OK_AND_ASSIGN(bool success,
                         helper->ReadAndCheckResult(arrow::struct_(result_fields), splits, R"([
            [0, 1, [1, 2, 3], [[4, 5, 6]]],
            [0, 2, null, [null]],
            [0, 3, [7, 8, 9], null]
        ])"));
    ASSERT_TRUE(success);
}

TEST(VortexVectorWriteInteTest, TestPrimaryKeyVectorUpdate) {
    auto dir = UniqueTestDirectory::Create("local");
    ASSERT_NE(dir, nullptr);
    auto vector_type =
        arrow::fixed_size_list(arrow::field("item", arrow::float32(), /*nullable=*/false), 3);
    arrow::FieldVector fields = {arrow::field("pk", arrow::utf8()),
                                 arrow::field("embedding", vector_type)};
    std::map<std::string, std::string> options = {
        {Options::FILE_FORMAT, "vortex"}, {Options::BUCKET, "1"}, {Options::FILE_SYSTEM, "local"}};
    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<TestHelper> helper,
        TestHelper::Create(dir->Str(), arrow::schema(fields), /*partition_keys=*/{},
                           /*primary_keys=*/{"pk"}, options, /*is_streaming_mode=*/true));
    const std::vector<std::string> batches = {R"([["a", [1, 2, 3]], ["b", [4, 5, 6]]])",
                                              R"([["a", [7, 8, 9]], ["b", null]])"};
    int64_t commit_identifier = 0;
    for (const std::string& data_json : batches) {
        ASSERT_OK_AND_ASSIGN(
            std::unique_ptr<RecordBatch> batch,
            TestHelper::MakeRecordBatch(arrow::struct_(fields), data_json, /*partition_map=*/{},
                                        /*bucket=*/0, {}));
        ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<CommitMessage>> commit_messages,
                             helper->WriteAndCommit(std::move(batch), commit_identifier++,
                                                    /*expected_commit_messages=*/std::nullopt));
        ASSERT_FALSE(commit_messages.empty());
    }

    arrow::FieldVector result_fields = fields;
    result_fields.insert(result_fields.begin(), arrow::field("_VALUE_KIND", arrow::int8()));
    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<Split>> splits,
                         helper->NewScan(StartupMode::LatestFull(), /*snapshot_id=*/std::nullopt));
    ASSERT_OK_AND_ASSIGN(bool success,
                         helper->ReadAndCheckResult(arrow::struct_(result_fields), splits,
                                                    R"([[0, "a", [7, 8, 9]], [0, "b", null]])"));
    ASSERT_TRUE(success);
}

// Regression: primary-key finalization requires one stats entry per write-schema field
// (KeyValueDataFileWriter), which the Vortex extractor satisfies with unknown entries.
TEST(VortexPrimaryKeyWriteInteTest, TestPKWriteFinalize) {
    auto dir = UniqueTestDirectory::Create("local");
    ASSERT_NE(dir, nullptr);
    arrow::FieldVector fields = {arrow::field("pk", arrow::utf8()),
                                 arrow::field("f1", arrow::int32())};
    auto schema = arrow::schema(fields);
    std::map<std::string, std::string> options = {
        {Options::FILE_FORMAT, "vortex"}, {Options::BUCKET, "1"}, {Options::FILE_SYSTEM, "local"}};
    ASSERT_OK_AND_ASSIGN(auto helper, TestHelper::Create(dir->Str(), schema, /*partition_keys=*/{},
                                                         /*primary_keys=*/{"pk"}, options,
                                                         /*is_streaming_mode=*/true));
    int64_t commit_identifier = 0;
    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<RecordBatch> batch,
        TestHelper::MakeRecordBatch(arrow::struct_(fields), R"([["a", 1],["b", 2]])",
                                    /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK_AND_ASSIGN(auto commit_msgs,
                         helper->WriteAndCommit(std::move(batch), commit_identifier++,
                                                /*expected_commit_messages=*/std::nullopt));
    arrow::FieldVector fields_with_row_kind = fields;
    fields_with_row_kind.insert(fields_with_row_kind.begin(),
                                arrow::field("_VALUE_KIND", arrow::int8()));
    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<Split>> splits,
                         helper->NewScan(StartupMode::LatestFull(), /*snapshot_id=*/std::nullopt));
    ASSERT_OK_AND_ASSIGN(bool success,
                         helper->ReadAndCheckResult(arrow::struct_(fields_with_row_kind), splits,
                                                    R"([[0, "a", 1],[0, "b", 2]])"));
    ASSERT_TRUE(success);
}
#endif

#ifdef PAIMON_ENABLE_LANCE
class LanceTimestampLtzInteTest
    : public ::testing::Test,
      public ::testing::WithParamInterface<std::tuple<std::string, bool>> {};

TEST_P(LanceTimestampLtzInteTest, TestWriteAndReadInPinnedTimezone) {
    TimezoneGuard timezone_guard(std::get<0>(GetParam()));
    const std::string timezone = DateTimeUtils::GetLocalTimezoneName();
    const bool with_primary_key = std::get<1>(GetParam());
    auto dir = UniqueTestDirectory::Create("local");
    ASSERT_NE(dir, nullptr);

    auto ltz = [&timezone](arrow::TimeUnit::type unit) { return arrow::timestamp(unit, timezone); };
    arrow::FieldVector fields = {
        arrow::field("id", arrow::int32()),
        arrow::field("ltz_0", ltz(arrow::TimeUnit::SECOND)),
        arrow::field("ltz_9", ltz(arrow::TimeUnit::NANO)),
        arrow::field("ltz_array", arrow::list(ltz(arrow::TimeUnit::MICRO))),
        arrow::field(
            "ltz_row",
            arrow::struct_({arrow::field("ltz_3", ltz(arrow::TimeUnit::MILLI)),
                            arrow::field("ntz", arrow::timestamp(arrow::TimeUnit::MICRO))})),
        arrow::field("ntz_to_ltz", arrow::timestamp(arrow::TimeUnit::MICRO)),
        arrow::field("ltz_to_ntz", ltz(arrow::TimeUnit::MICRO)),
    };
    std::map<std::string, std::string> options = {{Options::FILE_FORMAT, "lance"},
                                                  {Options::BUCKET, with_primary_key ? "1" : "-1"},
                                                  {Options::FILE_SYSTEM, "local"}};
    std::vector<std::string> primary_keys;
    if (with_primary_key) {
        primary_keys.push_back("id");
    }
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<TestHelper> helper,
                         TestHelper::Create(dir->Str(), arrow::schema(fields),
                                            /*partition_keys=*/{}, primary_keys, options,
                                            /*is_streaming_mode=*/false));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RecordBatch> batch_v0,
                         TestHelper::MakeRecordBatch(arrow::struct_(fields), R"([
            [1, "1969-12-31 23:59:59", "1969-12-31 23:59:59.999999999",
             ["2024-10-04 12:34:56.123456", null],
             ["1970-01-01 00:00:00.001", "1970-01-01 00:00:00.000001"],
             "1969-12-31 23:59:59.999999", "1970-01-01 00:00:00.000001"],
            [2, null, null, null, [null, null], null, null],
            [3, "2024-10-04 12:34:56", "2024-10-04 12:34:56.123456789", [],
             ["2024-10-04 12:34:56.123", null], "2024-10-04 12:34:56.123456",
             "2024-10-04 12:34:56.123456"]
        ])",
                                                     /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK(helper->WriteAndCommit(std::move(batch_v0), /*commit_identifier=*/0,
                                     /*expected_commit_messages=*/std::nullopt));

    const std::string table_path = PathUtil::JoinPath(dir->Str(), "foo.db/bar");
    SchemaManager schema_manager(dir->GetFileSystem(), table_path);
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<TableSchema> schema_v0, schema_manager.ReadSchema(0));
    const int32_t added_field_id = schema_v0->HighestFieldId() + 1;
    std::shared_ptr<arrow::Field> added_field =
        arrow::field("ltz_added", ltz(arrow::TimeUnit::MICRO));
    arrow::FieldVector fields_v1 = fields;
    fields_v1[5] = fields[5]->WithType(ltz(arrow::TimeUnit::MICRO));
    fields_v1[6] = fields[6]->WithType(arrow::timestamp(arrow::TimeUnit::MICRO));
    fields_v1.push_back(added_field);
    std::vector<DataField> data_fields_v1 = schema_v0->Fields();
    data_fields_v1[5] = DataField(data_fields_v1[5].Id(), fields_v1[5]);
    data_fields_v1[6] = DataField(data_fields_v1[6].Id(), fields_v1[6]);
    data_fields_v1.emplace_back(added_field_id, added_field);
    ASSERT_OK(TestHelper::WriteNextSchema(dir->GetFileSystem(), table_path, data_fields_v1,
                                          added_field_id, options));
    helper.reset();
    ASSERT_OK_AND_ASSIGN(helper,
                         TestHelper::Create(table_path, options, /*is_streaming_mode=*/false));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RecordBatch> batch_v1,
                         TestHelper::MakeRecordBatch(arrow::struct_(fields_v1), R"([
            [4, "1970-01-01 00:00:00", null, [null], [null, "1969-12-31 23:59:59.999999"],
             "1969-12-31 23:59:59.999999", "1970-01-01 00:00:00.000001",
             "2024-10-04 12:34:56.123456"]
        ])",
                                                     /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK(helper->WriteAndCommit(std::move(batch_v1), /*commit_identifier=*/1,
                                     /*expected_commit_messages=*/std::nullopt));

    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<Split>> splits,
                         helper->NewScan(StartupMode::LatestFull(), /*snapshot_id=*/std::nullopt));
    ReadContextBuilder read_context_builder(table_path);
    read_context_builder.SetOptions(options).SetReadFieldNames(
        {"ltz_row", "ltz_added", "ltz_9", "id", "ltz_array", "ltz_0", "ltz_to_ntz", "ntz_to_ltz"});
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<ReadContext> read_context, read_context_builder.Finish());
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<TableRead> table_read,
                         TableRead::Create(std::move(read_context)));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<BatchReader> batch_reader,
                         table_read->CreateReader(splits));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::ChunkedArray> actual,
                         ReadResultCollector::CollectResult(std::move(batch_reader)));
    const std::map<std::string, std::vector<std::string>> converted_values = {
        {"UTC",
         {"1970-01-01 00:00:00.000001", "1969-12-31 23:59:59.999999", "2024-10-04 12:34:56.123456",
          "2024-10-04 12:34:56.123456"}},
        {"Asia/Shanghai",
         {"1970-01-01 08:00:00.000001", "1969-12-31 15:59:59.999999", "2024-10-04 20:34:56.123456",
          "2024-10-04 04:34:56.123456"}},
        {"Pacific/Honolulu",
         {"1969-12-31 14:00:00.000001", "1970-01-01 09:59:59.999999", "2024-10-04 02:34:56.123456",
          "2024-10-04 22:34:56.123456"}},
    };
    const std::vector<std::string>& converted = converted_values.at(std::get<0>(GetParam()));
    auto expected_type = arrow::struct_({arrow::field("_VALUE_KIND", arrow::int8()), fields_v1[4],
                                         fields_v1[7], fields_v1[2], fields_v1[0], fields_v1[3],
                                         fields_v1[1], fields_v1[6], fields_v1[5]});
    auto expected = std::make_shared<arrow::ChunkedArray>(
        arrow::ipc::internal::json::ArrayFromJSON(
            expected_type, fmt::format(R"([
            [0, ["1970-01-01 00:00:00.001", "1970-01-01 00:00:00.000001"], null,
             "1969-12-31 23:59:59.999999999", 1, ["2024-10-04 12:34:56.123456", null],
             "1969-12-31 23:59:59", "{}", "{}"],
            [0, [null, null], null, null, 2, null, null, null, null],
            [0, ["2024-10-04 12:34:56.123", null], null, "2024-10-04 12:34:56.123456789", 3, [],
             "2024-10-04 12:34:56", "{}", "{}"],
            [0, [null, "1969-12-31 23:59:59.999999"], "2024-10-04 12:34:56.123456", null, 4,
             [null], "1970-01-01 00:00:00", "1970-01-01 00:00:00.000001",
             "1969-12-31 23:59:59.999999"]
        ])",
                                       converted[0], converted[1], converted[2], converted[3]))
            .ValueOrDie());
    ASSERT_TRUE(expected->Equals(actual))
        << "actual: " << actual->ToString() << "\nexpected: " << expected->ToString();
}

INSTANTIATE_TEST_SUITE_P(TimezoneAndPrimaryKey, LanceTimestampLtzInteTest,
                         ::testing::Combine(::testing::Values(std::string("UTC"),
                                                              std::string("Asia/Shanghai"),
                                                              std::string("Pacific/Honolulu")),
                                            ::testing::Bool()));
#endif

class TimeWriteAndReadInteTest : public WriteAndReadInteTest {};

std::vector<std::pair<std::string, std::string>> GetTestValuesForTimeWriteAndReadInteTest() {
    std::vector<std::pair<std::string, std::string>> values =
        GetTestValuesForWriteAndReadInteTest();
#ifdef PAIMON_ENABLE_VORTEX
    values.emplace_back("vortex", "local");
#endif
    return values;
}

arrow::FieldVector ReadFieldsWithRowKind(const arrow::FieldVector& fields) {
    arrow::FieldVector result = {arrow::field("_VALUE_KIND", arrow::int8())};
    for (const auto& field : fields) {
        result.push_back(field->WithNullable(true));
    }
    return result;
}

TEST_P(TimeWriteAndReadInteTest, TestPKTableWithTimeColumns) {
    auto [file_format, file_system] = GetParam();
    auto time_field = [](const std::string& name, const std::string& precision, bool nullable) {
        return arrow::field(name, arrow::time32(arrow::TimeUnit::MILLI), nullable,
                            arrow::key_value_metadata({DataType::kTimePrecision}, {precision}));
    };
    arrow::FieldVector fields = {
        time_field("part", "3", /*nullable=*/false),
        time_field("pk", "0", /*nullable=*/false),
        time_field("v_time", file_format == "avro" ? "3" : "9", /*nullable=*/true),
        arrow::field("v", arrow::int32()),
    };
    constexpr int32_t kNumBuckets = 4;
    const bool has_key_stats = file_format == "parquet" || file_format == "orc";
    std::map<std::string, std::string> options = {
        {Options::FILE_FORMAT, file_format},
        {Options::BUCKET, std::to_string(kNumBuckets)},
        {Options::FILE_SYSTEM, file_system},
    };
    if (file_system == "jindo") {
        options = AddOptionsForJindo(options);
    }
    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<TestHelper> helper,
        TestHelper::Create(test_dir_, arrow::schema(fields), /*partition_keys=*/{"part"},
                           /*primary_keys=*/{"part", "pk"}, options,
                           /*is_streaming_mode=*/true, /*ignore_if_exists=*/false,
                           LookupTempDirectory()));
    const std::string table_path = PathUtil::JoinPath(test_dir_, "foo.db/bar");

    const std::vector<int32_t> keys = {0, 1000, 3600000, 7200000, 45296000, 86399000};
    std::shared_ptr<arrow::Array> key_array =
        arrow::ipc::internal::json::ArrayFromJSON(arrow::struct_({fields[1]}),
                                                  fmt::format("[[{}]]", fmt::join(keys, "],[")))
            .ValueOrDie();
    ::ArrowArray c_keys;
    ::ArrowSchema c_key_schema;
    ASSERT_TRUE(arrow::ExportArray(*key_array, &c_keys, &c_key_schema).ok());
    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<BucketIdCalculator> calculator,
        BucketIdCalculator::Create(/*is_pk_table=*/true, kNumBuckets, GetDefaultPool()));
    std::vector<int32_t> bucket_ids(keys.size());
    ASSERT_OK(calculator->CalculateBucketIds(&c_keys, &c_key_schema, bucket_ids.data()));
    std::map<int32_t, int32_t> bucket_of_key;
    std::set<int32_t> buckets;
    for (size_t i = 0; i < keys.size(); ++i) {
        bucket_of_key[keys[i]] = bucket_ids[i];
        buckets.insert(bucket_ids[i]);
    }
    ASSERT_GT(buckets.size(), 1);

    const std::map<std::string, std::string> partition = {{"part", "12:34:56.123"}};
    int64_t commit_identifier = 0;
    struct Row {
        int32_t pk;
        std::string v_time;
        int32_t v;
        RecordBatch::RowKind kind;
    };
    auto write_and_commit = [&](const std::vector<Row>& rows) -> Status {
        std::map<int32_t, std::pair<std::vector<std::string>, std::vector<RecordBatch::RowKind>>>
            rows_of_bucket;
        for (const Row& row : rows) {
            auto& [values, kinds] = rows_of_bucket[bucket_of_key.at(row.pk)];
            values.push_back(fmt::format("[45296123, {}, {}, {}]", row.pk, row.v_time, row.v));
            kinds.push_back(row.kind);
        }
        std::vector<std::unique_ptr<RecordBatch>> batches;
        for (const auto& [bucket, values_and_kinds] : rows_of_bucket) {
            PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<RecordBatch> batch,
                                   TestHelper::MakeRecordBatch(
                                       arrow::struct_(fields),
                                       fmt::format("[{}]", fmt::join(values_and_kinds.first, ",")),
                                       partition, bucket, values_and_kinds.second));
            batches.push_back(std::move(batch));
        }
        return helper
            ->WriteAndCommit(std::move(batches), commit_identifier++,
                             /*expected_commit_messages=*/std::nullopt)
            .status();
    };

    auto create_plan =
        [&](const std::shared_ptr<Predicate>& predicate) -> Result<std::shared_ptr<Plan>> {
        ScanContextBuilder scan_context_builder(table_path);
        scan_context_builder.SetOptions(options).AddOption(Options::SCAN_MODE,
                                                           StartupMode::LatestFull().ToString());
        if (predicate) {
            scan_context_builder.SetPredicate(predicate);
        }
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<ScanContext> scan_context,
                               scan_context_builder.Finish());
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<TableScan> table_scan,
                               TableScan::Create(std::move(scan_context)));
        return table_scan->CreatePlan();
    };
    auto planned_buckets = [](const Plan& plan) -> Result<std::set<int32_t>> {
        std::set<int32_t> result;
        for (const auto& split : plan.Splits()) {
            auto data_split = std::dynamic_pointer_cast<DataSplitImpl>(split);
            if (!data_split) {
                return Status::Invalid("split cannot be cast to DataSplitImpl");
            }
            result.insert(data_split->Bucket());
        }
        return result;
    };
    arrow::FieldVector fields_with_row_kind = ReadFieldsWithRowKind(fields);
    const std::shared_ptr<arrow::Schema> result_schema = arrow::schema(fields_with_row_kind);
    auto read = [&](const Plan& plan, const std::shared_ptr<Predicate>& predicate)
        -> Result<std::shared_ptr<arrow::ChunkedArray>> {
        ReadContextBuilder read_context_builder(table_path);
        read_context_builder.SetOptions(options);
        if (predicate) {
            read_context_builder.SetPredicate(predicate).EnablePredicateFilter(true);
        }
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<ReadContext> read_context,
                               read_context_builder.Finish());
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<TableRead> table_read,
                               TableRead::Create(std::move(read_context)));
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<BatchReader> batch_reader,
                               table_read->CreateReader(plan.Splits()));
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::ChunkedArray> actual,
                               ReadResultCollector::CollectResult(std::move(batch_reader)));
        return ReadResultCollector::SortArray(actual, result_schema);
    };
    std::set<int32_t> live_buckets;
    for (const auto& [key, bucket] : bucket_of_key) {
        if (key != 1000) {
            live_buckets.insert(bucket);
        }
    }
    auto check_rows = [&](const std::shared_ptr<Predicate>& predicate,
                          const std::string& expected_rows, std::set<int32_t>* filtered_buckets) {
        auto expected = std::make_shared<arrow::ChunkedArray>(
            arrow::ipc::internal::json::ArrayFromJSON(arrow::struct_(fields_with_row_kind),
                                                      expected_rows)
                .ValueOrDie());
        for (bool enable_scan_predicate : {false, true}) {
            if (enable_scan_predicate && !predicate) {
                break;
            }
            SCOPED_TRACE(enable_scan_predicate ? "with scan predicate" : "without scan predicate");
            ASSERT_OK_AND_ASSIGN(std::shared_ptr<Plan> plan,
                                 create_plan(enable_scan_predicate ? predicate : nullptr));
            ASSERT_OK_AND_ASSIGN(std::set<int32_t> scanned_buckets, planned_buckets(*plan));
            ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::ChunkedArray> actual,
                                 read(*plan, predicate));
            ASSERT_TRUE(expected->Equals(actual))
                << "actual: " << actual->ToString() << "\nexpected: " << expected->ToString();
            if (enable_scan_predicate) {
                *filtered_buckets = std::move(scanned_buckets);
            } else {
                ASSERT_TRUE(std::includes(scanned_buckets.begin(), scanned_buckets.end(),
                                          live_buckets.begin(), live_buckets.end()));
            }
        }
    };
    auto pk_equal = [](int32_t pk) {
        return PredicateBuilder::Equal(/*field_index=*/1, /*field_name=*/"pk", FieldType::TIME,
                                       Literal(FieldType::TIME, pk));
    };
    auto check_table = [&](const std::string& all_rows, const std::string& point_rows,
                           const std::string& in_rows) {
        std::set<int32_t> filtered_buckets;
        {
            SCOPED_TRACE("all rows");
            check_rows(/*predicate=*/nullptr, all_rows, /*filtered_buckets=*/nullptr);
        }
        {
            SCOPED_TRACE("pk = 12:34:56");
            check_rows(pk_equal(45296000), point_rows, &filtered_buckets);
            ASSERT_EQ(std::set<int32_t>({bucket_of_key.at(45296000)}), filtered_buckets);
        }
        {
            SCOPED_TRACE("pk IN (02:00:00, 23:59:59)");
            check_rows(PredicateBuilder::In(
                           /*field_index=*/1, /*field_name=*/"pk", FieldType::TIME,
                           {Literal(FieldType::TIME, 7200000), Literal(FieldType::TIME, 86399000)}),
                       in_rows, &filtered_buckets);
            ASSERT_EQ(1, filtered_buckets.count(bucket_of_key.at(7200000)));
            ASSERT_EQ(1, filtered_buckets.count(bucket_of_key.at(86399000)));
        }
        if (has_key_stats) {
            SCOPED_TRACE("pk > 23:59:59");
            ASSERT_OK_AND_ASSIGN(std::shared_ptr<Plan> plan,
                                 create_plan(PredicateBuilder::GreaterThan(
                                     /*field_index=*/1, /*field_name=*/"pk", FieldType::TIME,
                                     Literal(FieldType::TIME, 86399000))));
            ASSERT_TRUE(plan->Splits().empty());
        }
    };

    const RecordBatch::RowKind insert_kind = RecordBatch::RowKind::INSERT;
    const RecordBatch::RowKind update_kind = RecordBatch::RowKind::UPDATE_AFTER;
    const RecordBatch::RowKind delete_kind = RecordBatch::RowKind::DELETE;
    ASSERT_OK(write_and_commit({{0, "0", 1, insert_kind},
                                {1000, "null", 6, insert_kind},
                                {3600000, "123", 2, insert_kind},
                                {7200000, "null", 4, insert_kind},
                                {45296000, "45296123", 5, insert_kind},
                                {86399000, "86399999", 3, insert_kind}}));
    ASSERT_OK(write_and_commit({{3600000, "45296123", 20, update_kind},
                                {7200000, "null", 40, update_kind},
                                {1000, "null", 6, delete_kind}}));
    const std::string point_rows = R"([[0, 45296123, 45296000, 45296123, 5]])";
    const std::string in_rows = R"([
        [0, 45296123, 7200000, null, 40],
        [0, 45296123, 86399000, 86399999, 3]
    ])";
    const std::string upserted_rows = R"([
        [0, 45296123, 0, 0, 1],
        [0, 45296123, 3600000, 45296123, 20],
        [0, 45296123, 7200000, null, 40],
        [0, 45296123, 45296000, 45296123, 5],
        [0, 45296123, 86399000, 86399999, 3]
    ])";
    {
        SCOPED_TRACE("after upsert and delete");
        check_table(upserted_rows, point_rows, in_rows);
    }

    helper.reset();
    ASSERT_OK(CompactBucketsAndCommit(table_path, options, partition, buckets,
                                      /*full_compaction=*/true, commit_identifier++));
    ASSERT_OK_AND_ASSIGN(helper,
                         TestHelper::Create(table_path, options,
                                            /*is_streaming_mode=*/true, LookupTempDirectory()));
    ASSERT_OK_AND_ASSIGN(std::optional<Snapshot> compacted_snapshot, helper->LatestSnapshot());
    ASSERT_TRUE(compacted_snapshot);
    ASSERT_EQ(Snapshot::CommitKind::Compact(), compacted_snapshot->GetCommitKind());
    ASSERT_OK_AND_ASSIGN(CoreOptions core_options, CoreOptions::FromMap(options));
    ASSERT_OK_AND_ASSIGN(auto compacted_files, CurrentDataFiles(options));
    ASSERT_FALSE(compacted_files.empty());
    for (const auto& [bucket_path, file] : compacted_files) {
        ASSERT_EQ(core_options.GetNumLevels() - 1, file->level) << file->file_name;
    }
    {
        SCOPED_TRACE("after full compaction");
        check_table(upserted_rows, point_rows, in_rows);
    }

    ASSERT_OK(write_and_commit({{0, "0", 100, update_kind}}));
    ASSERT_OK(write_and_commit({{0, "null", 101, update_kind}}));
    const std::string final_rows = R"([
        [0, 45296123, 0, null, 101],
        [0, 45296123, 3600000, 45296123, 20],
        [0, 45296123, 7200000, null, 40],
        [0, 45296123, 45296000, 45296123, 5],
        [0, 45296123, 86399000, 86399999, 3]
    ])";
    {
        SCOPED_TRACE("after updates over the compacted files");
        check_table(final_rows, point_rows, in_rows);
        SCOPED_TRACE("pk = 00:00:00");
        std::set<int32_t> filtered_buckets;
        check_rows(pk_equal(0), R"([[0, 45296123, 0, null, 101]])", &filtered_buckets);
        ASSERT_EQ(std::set<int32_t>({bucket_of_key.at(0)}), filtered_buckets);
    }
}

TEST_P(TimeWriteAndReadInteTest, TestAppendTableWithTimePartitionAndValuePredicates) {
    auto [file_format, file_system] = GetParam();
    arrow::FieldVector fields = {
        arrow::field("part", arrow::time32(arrow::TimeUnit::MILLI), /*nullable=*/false,
                     arrow::key_value_metadata({DataType::kTimePrecision}, {"3"})),
        arrow::field("v_time", arrow::time32(arrow::TimeUnit::MILLI)),
        arrow::field("v", arrow::int32()),
    };
    std::map<std::string, std::string> options = {
        {Options::FILE_FORMAT, file_format},
        {Options::BUCKET, "-1"},
        {Options::FILE_SYSTEM, file_system},
    };
    if (file_system == "jindo") {
        options = AddOptionsForJindo(options);
    }
    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<TestHelper> helper,
        TestHelper::Create(test_dir_, arrow::schema(fields), /*partition_keys=*/{"part"},
                           /*primary_keys=*/{}, options, /*is_streaming_mode=*/false));
    const std::string table_path = PathUtil::JoinPath(test_dir_, "foo.db/bar");

    constexpr int32_t kEarlyPart = 3723000;
    constexpr int32_t kLatePart = 45296123;
    std::vector<std::unique_ptr<RecordBatch>> batches;
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RecordBatch> early_batch,
                         TestHelper::MakeRecordBatch(arrow::struct_(fields), R"([
        [3723000, 0, 1],
        [3723000, null, 2],
        [3723000, 45296123, 3]
    ])",
                                                     {{"part", "01:02:03.0"}}, /*bucket=*/0, {}));
    batches.push_back(std::move(early_batch));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RecordBatch> late_batch,
                         TestHelper::MakeRecordBatch(arrow::struct_(fields), R"([
        [45296123, null, 4],
        [45296123, 3723000, 5],
        [45296123, 86399999, 6]
    ])",
                                                     {{"part", "12:34:56.123"}}, /*bucket=*/0, {}));
    batches.push_back(std::move(late_batch));
    ASSERT_OK(helper->WriteAndCommit(std::move(batches), /*commit_identifier=*/0,
                                     /*expected_commit_messages=*/std::nullopt));

    arrow::FieldVector fields_with_row_kind = ReadFieldsWithRowKind(fields);
    const std::shared_ptr<arrow::Schema> result_schema = arrow::schema(fields_with_row_kind);
    auto check_rows = [&](const std::shared_ptr<Predicate>& predicate,
                          const std::string& expected_rows,
                          const std::set<int32_t>& expected_partitions) {
        auto expected = std::make_shared<arrow::ChunkedArray>(
            arrow::ipc::internal::json::ArrayFromJSON(arrow::struct_(fields_with_row_kind),
                                                      expected_rows)
                .ValueOrDie());
        for (bool enable_scan_predicate : {false, true}) {
            SCOPED_TRACE(enable_scan_predicate ? "with scan predicate" : "without scan predicate");
            ScanContextBuilder scan_context_builder(table_path);
            scan_context_builder.SetOptions(options).AddOption(
                Options::SCAN_MODE, StartupMode::LatestFull().ToString());
            if (enable_scan_predicate) {
                scan_context_builder.SetPredicate(predicate);
            }
            ASSERT_OK_AND_ASSIGN(std::unique_ptr<ScanContext> scan_context,
                                 scan_context_builder.Finish());
            ASSERT_OK_AND_ASSIGN(std::unique_ptr<TableScan> table_scan,
                                 TableScan::Create(std::move(scan_context)));
            ASSERT_OK_AND_ASSIGN(std::shared_ptr<Plan> plan, table_scan->CreatePlan());
            std::set<int32_t> planned_partitions;
            for (const auto& split : plan->Splits()) {
                auto data_split = std::dynamic_pointer_cast<DataSplitImpl>(split);
                ASSERT_TRUE(data_split);
                planned_partitions.insert(data_split->Partition().GetInt(0));
            }
            ASSERT_EQ(enable_scan_predicate ? expected_partitions
                                            : std::set<int32_t>({kEarlyPart, kLatePart}),
                      planned_partitions);

            ReadContextBuilder read_context_builder(table_path);
            read_context_builder.SetOptions(options).SetPredicate(predicate).EnablePredicateFilter(
                true);
            ASSERT_OK_AND_ASSIGN(std::unique_ptr<ReadContext> read_context,
                                 read_context_builder.Finish());
            ASSERT_OK_AND_ASSIGN(std::unique_ptr<TableRead> table_read,
                                 TableRead::Create(std::move(read_context)));
            ASSERT_OK_AND_ASSIGN(std::unique_ptr<BatchReader> batch_reader,
                                 table_read->CreateReader(plan->Splits()));
            ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::ChunkedArray> actual,
                                 ReadResultCollector::CollectResult(std::move(batch_reader)));
            ASSERT_OK_AND_ASSIGN(actual, ReadResultCollector::SortArray(actual, result_schema));
            ASSERT_TRUE(expected->Equals(actual))
                << "actual: " << actual->ToString() << "\nexpected: " << expected->ToString();
        }
    };
    auto time_literal = [](int32_t millis) { return Literal(FieldType::TIME, millis); };
    auto part_equal = [&](int32_t millis) {
        return PredicateBuilder::Equal(/*field_index=*/0, /*field_name=*/"part", FieldType::TIME,
                                       time_literal(millis));
    };
    auto v_time_is_null =
        PredicateBuilder::IsNull(/*field_index=*/1, /*field_name=*/"v_time", FieldType::TIME);
    auto v_time_is_not_null = PredicateBuilder::IsNotNull(/*field_index=*/1,
                                                          /*field_name=*/"v_time", FieldType::TIME);
    {
        SCOPED_TRACE("part = 01:02:03 AND v_time IS NULL");
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> predicate,
                             PredicateBuilder::And({part_equal(kEarlyPart), v_time_is_null}));
        check_rows(predicate, R"([[0, 3723000, null, 2]])", {kEarlyPart});
    }
    {
        SCOPED_TRACE("part > 01:02:03 AND v_time IS NULL");
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> predicate,
                             PredicateBuilder::And({PredicateBuilder::GreaterThan(
                                                        /*field_index=*/0, /*field_name=*/"part",
                                                        FieldType::TIME, time_literal(kEarlyPart)),
                                                    v_time_is_null}));
        check_rows(predicate, R"([[0, 45296123, null, 4]])", {kLatePart});
    }
    {
        SCOPED_TRACE("part = 12:34:56.123 AND v_time >= 12:00:00");
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> predicate,
                             PredicateBuilder::And({part_equal(kLatePart),
                                                    PredicateBuilder::GreaterOrEqual(
                                                        /*field_index=*/1, /*field_name=*/"v_time",
                                                        FieldType::TIME, time_literal(43200000))}));
        check_rows(predicate, R"([[0, 45296123, 86399999, 6]])", {kLatePart});
    }
    {
        SCOPED_TRACE("v_time IS NOT NULL AND v_time < 12:00:00");
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> predicate,
                             PredicateBuilder::And({v_time_is_not_null,
                                                    PredicateBuilder::LessThan(
                                                        /*field_index=*/1, /*field_name=*/"v_time",
                                                        FieldType::TIME, time_literal(43200000))}));
        check_rows(predicate, R"([
            [0, 3723000, 0, 1],
            [0, 45296123, 3723000, 5]
        ])",
                   {kEarlyPart, kLatePart});
    }
    {
        SCOPED_TRACE("part = 01:02:03 OR v_time IS NULL");
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> predicate,
                             PredicateBuilder::Or({part_equal(kEarlyPart), v_time_is_null}));
        check_rows(predicate, R"([
            [0, 3723000, 0, 1],
            [0, 3723000, 45296123, 3],
            [0, 3723000, null, 2],
            [0, 45296123, null, 4]
        ])",
                   {kEarlyPart, kLatePart});
    }
}

TEST_P(TimeWriteAndReadInteTest, TestAppendTableWithTimeSchemaEvolution) {
    auto [file_format, file_system] = GetParam();
    auto time_field = [](const std::string& name) {
        return arrow::field(name, arrow::time32(arrow::TimeUnit::MILLI), /*nullable=*/true,
                            arrow::key_value_metadata({DataType::kTimePrecision}, {"3"}));
    };
    arrow::FieldVector fields_v0 = {
        arrow::field("string_to_time", arrow::utf8()),
        time_field("time_to_string"),
        arrow::field("timestamp_to_time", arrow::timestamp(arrow::TimeUnit::MILLI)),
        time_field("time_to_timestamp"),
    };
    std::map<std::string, std::string> options = {
        {Options::FILE_FORMAT, file_format},
        {Options::BUCKET, "-1"},
        {Options::FILE_SYSTEM, file_system},
    };
    if (file_system == "jindo") {
        options = AddOptionsForJindo(options);
    }
    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<TestHelper> helper,
        TestHelper::Create(test_dir_, arrow::schema(fields_v0), /*partition_keys=*/{},
                           /*primary_keys=*/{}, options, /*is_streaming_mode=*/false));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RecordBatch> batch,
                         TestHelper::MakeRecordBatch(arrow::struct_(fields_v0), R"([
        ["12:34:56.123", 3723000, 1686227696123, 45296123],
        [null, null, null, null]
    ])",
                                                     /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK(helper->WriteAndCommit(std::move(batch), /*commit_identifier=*/0,
                                     /*expected_commit_messages=*/std::nullopt));

    arrow::FieldVector fields_v1 = {
        time_field("string_to_time"),
        arrow::field("time_to_string", arrow::utf8()),
        time_field("timestamp_to_time"),
        arrow::field("time_to_timestamp", arrow::timestamp(arrow::TimeUnit::MILLI)),
    };
    ASSERT_OK(WriteNextSchema({DataField(0, fields_v1[0]), DataField(1, fields_v1[1]),
                               DataField(2, fields_v1[2]), DataField(3, fields_v1[3])},
                              /*highest_field_id=*/3, options));

    arrow::FieldVector fields_with_row_kind = fields_v1;
    fields_with_row_kind.insert(fields_with_row_kind.begin(),
                                arrow::field("_VALUE_KIND", arrow::int8()));
    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<Split>> splits,
                         helper->NewScan(StartupMode::LatestFull(), /*snapshot_id=*/std::nullopt));
    ASSERT_OK_AND_ASSIGN(bool success,
                         helper->ReadAndCheckResult(arrow::struct_(fields_with_row_kind), splits,
                                                    R"([
        [0, 45296123, "01:02:03.0", 45296123, 45296123],
        [0, null, null, null, null]
    ])"));
    ASSERT_TRUE(success);
}

TEST_P(WriteAndReadInteTest, TestPKTableWithTimeKeyAndDeletionVectors) {
    auto [file_format, file_system] = GetParam();
    arrow::FieldVector fields = {
        arrow::field("pk", arrow::time32(arrow::TimeUnit::MILLI), /*nullable=*/false,
                     arrow::key_value_metadata({DataType::kTimePrecision}, {"3"})),
        arrow::field("v", arrow::int32()),
    };
    std::map<std::string, std::string> options = {
        {Options::FILE_FORMAT, file_format},
        {Options::BUCKET, "1"},
        {Options::FILE_SYSTEM, file_system},
        {Options::DELETION_VECTORS_ENABLED, "true"},
    };
    if (file_system == "jindo") {
        options = AddOptionsForJindo(options);
    }
    const std::string table_path = PathUtil::JoinPath(test_dir_, "foo.db/bar");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<TestHelper> helper,
                         CreateLookupTestHelper(arrow::schema(fields), options));

    constexpr int32_t kNumRows = 10000;
    auto value_of = [](int32_t i) {
        return static_cast<int32_t>(static_cast<uint32_t>(i) * 2654435761U & 0x7fffffffU);
    };
    std::vector<std::string> rows;
    rows.reserve(kNumRows);
    for (int32_t i = 0; i < kNumRows; ++i) {
        rows.push_back(fmt::format("[{}, {}]", i * 1000, value_of(i)));
    }
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RecordBatch> insert_batch,
                         TestHelper::MakeRecordBatch(arrow::struct_(fields),
                                                     fmt::format("[{}]", fmt::join(rows, ",")),
                                                     /*partition_map=*/{}, /*bucket=*/0, {}));
    ASSERT_OK(helper->WriteAndCommit(std::move(insert_batch), /*commit_identifier=*/0,
                                     /*expected_commit_messages=*/std::nullopt));
    helper.reset();
    ASSERT_OK(CompactBucketsAndCommit(table_path, options, /*partition=*/{}, /*buckets=*/{0},
                                      /*full_compaction=*/true, /*commit_identifier=*/1));
    ASSERT_OK_AND_ASSIGN(CoreOptions core_options, CoreOptions::FromMap(options));
    ASSERT_OK_AND_ASSIGN(auto compacted_files, CurrentDataFiles(options));
    ASSERT_EQ(1, compacted_files.size());
    ASSERT_EQ(core_options.GetNumLevels() - 1, compacted_files[0].second->level);

    ASSERT_OK_AND_ASSIGN(helper, CreateLookupTestHelper(table_path, options));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RecordBatch> update_batch,
                         TestHelper::MakeRecordBatch(
                             arrow::struct_(fields), R"([[5000000, -1], [1000, null]])",
                             /*partition_map=*/{}, /*bucket=*/0,
                             {RecordBatch::RowKind::UPDATE_AFTER, RecordBatch::RowKind::DELETE}));
    ASSERT_OK(helper->WriteAndCommit(std::move(update_batch), /*commit_identifier=*/2,
                                     /*expected_commit_messages=*/std::nullopt));
    helper.reset();
    ASSERT_OK(CompactBucketsAndCommit(table_path, options, /*partition=*/{}, /*buckets=*/{0},
                                      /*full_compaction=*/false, /*commit_identifier=*/3));

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Plan> plan, InnerScan(options));
    bool has_deletion_vector = false;
    for (const auto& split : plan->Splits()) {
        auto data_split = std::dynamic_pointer_cast<DataSplitImpl>(split);
        ASSERT_TRUE(data_split);
        for (const std::optional<DeletionFile>& deletion_file : data_split->DeletionFiles()) {
            has_deletion_vector = has_deletion_vector || deletion_file.has_value();
        }
    }
    ASSERT_TRUE(has_deletion_vector);

    rows.clear();
    for (int32_t i = 0; i < kNumRows; ++i) {
        if (i == 1) {
            continue;
        }
        rows.push_back(fmt::format("[0, {}, {}]", i * 1000, i == 5000 ? -1 : value_of(i)));
    }
    arrow::FieldVector fields_with_row_kind = ReadFieldsWithRowKind(fields);
    auto expected = std::make_shared<arrow::ChunkedArray>(
        arrow::ipc::internal::json::ArrayFromJSON(arrow::struct_(fields_with_row_kind),
                                                  fmt::format("[{}]", fmt::join(rows, ",")))
            .ValueOrDie());
    ASSERT_OK_AND_ASSIGN(helper, CreateLookupTestHelper(table_path, options));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::ChunkedArray> actual,
                         helper->ReadResult(plan->Splits()));
    ASSERT_OK_AND_ASSIGN(
        actual, ReadResultCollector::SortArray(actual, arrow::schema(fields_with_row_kind)));
    ASSERT_TRUE(expected->Equals(actual));
}

INSTANTIATE_TEST_SUITE_P(FileFormatAndFileSystem, WriteAndReadInteTest,
                         ::testing::ValuesIn(GetTestValuesForWriteAndReadInteTest()));

INSTANTIATE_TEST_SUITE_P(FileFormatAndFileSystem, TimeWriteAndReadInteTest,
                         ::testing::ValuesIn(GetTestValuesForTimeWriteAndReadInteTest()));

}  // namespace paimon::test
