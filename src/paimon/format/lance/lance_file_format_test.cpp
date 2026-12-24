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
 * distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

#include <cstdint>
#include <map>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "arrow/api.h"
#include "arrow/c/bridge.h"
#include "arrow/ipc/json_simple.h"
#include "gtest/gtest.h"
#include "paimon/common/types/data_field.h"
#include "paimon/common/types/data_type.h"
#include "paimon/common/types/geospatial_type.h"
#include "paimon/common/utils/arrow/mem_utils.h"
#include "paimon/common/utils/arrow/status_utils.h"
#include "paimon/common/utils/checked_cast.h"
#include "paimon/common/utils/path_util.h"
#include "paimon/format/column_stats.h"
#include "paimon/format/file_format.h"
#include "paimon/format/file_format_factory.h"
#include "paimon/format/format_stats_extractor.h"
#include "paimon/format/format_writer.h"
#include "paimon/format/lance/lance_utils.h"
#include "paimon/format/writer_builder.h"
#include "paimon/fs/file_system.h"
#include "paimon/fs/local/local_file_system.h"
#include "paimon/testing/utils/read_result_collector.h"
#include "paimon/testing/utils/testharness.h"
#include "paimon/utils/roaring_bitmap32.h"

namespace paimon::lance::test {

class LanceFileFormatTest : public ::testing::Test {
 public:
    void SetUp() override {
        ASSERT_OK_AND_ASSIGN(format_, FileFormatFactory::Get("lance", {{"file.format", "lance"}}));
        file_system_ = std::make_shared<LocalFileSystem>();
        directory_ = paimon::test::UniqueTestDirectory::Create();
        ASSERT_NE(directory_, nullptr);
        pool_ = GetDefaultPool();
        arrow_pool_ = GetArrowPool(pool_);
    }

    Status WriteFile(const std::string& path, const std::shared_ptr<arrow::Schema>& schema,
                     const std::shared_ptr<arrow::Array>& array, int32_t batch_size) const {
        ::ArrowSchema ffi_schema = {};
        PAIMON_RETURN_NOT_OK_FROM_ARROW(arrow::ExportSchema(*schema, &ffi_schema));
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<WriterBuilder> writer_builder,
                               format_->CreateWriterBuilder(&ffi_schema, batch_size));
        writer_builder->WithMemoryPool(pool_);
        auto* direct_writer_builder = dynamic_cast<DirectWriterBuilder*>(writer_builder.get());
        if (direct_writer_builder == nullptr) {
            return Status::Invalid("Lance writer builder is not path based");
        }
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<FormatWriter> writer,
                               direct_writer_builder->BuildFromPath(path));
        for (int64_t offset = 0; offset < array->length(); offset += batch_size) {
            std::shared_ptr<arrow::Array> slice = array->Slice(offset, batch_size);
            ::ArrowArray ffi_array = {};
            PAIMON_RETURN_NOT_OK_FROM_ARROW(arrow::ExportArray(*slice, &ffi_array));
            PAIMON_RETURN_NOT_OK(writer->AddBatch(&ffi_array));
        }
        return writer->Finish();
    }

    Result<std::unique_ptr<FileBatchReader>> OpenReader(const std::string& path,
                                                        int32_t batch_size) const {
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<ReaderBuilder> builder,
                               format_->CreateReaderBuilder(batch_size));
        builder->WithMemoryPool(pool_);
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<InputStream> input, file_system_->Open(path));
        return builder->Build(input);
    }

 protected:
    std::shared_ptr<FileFormat> format_;
    std::shared_ptr<LocalFileSystem> file_system_;
    std::unique_ptr<paimon::test::UniqueTestDirectory> directory_;
    std::shared_ptr<MemoryPool> pool_;
    std::shared_ptr<arrow::MemoryPool> arrow_pool_;
};

TEST(LanceUtilsTest, ConvertsObjectStoreOptions) {
    auto to_map = [](const LanceStorageOptions& values) {
        return std::map<std::string, std::string>(values.begin(), values.end());
    };
    auto s3_options = to_map(GetLanceStorageOptions({{"s3.region", "us-west-2"},
                                                     {"s3.endpoint", "http://s3.example.com"},
                                                     {"s3.access-key", "key"},
                                                     {"s3.secret-key", "secret"},
                                                     {"s3.session.token", "token"},
                                                     {"s3.path-style-access", "true"},
                                                     {"lance.storage.region", "override"}},
                                                    "s3://bucket/data.lance"));
    ASSERT_EQ(s3_options.at("region"), "override");
    ASSERT_EQ(s3_options.at("endpoint"), "http://s3.example.com");
    ASSERT_EQ(s3_options.at("access_key_id"), "key");
    ASSERT_EQ(s3_options.at("secret_access_key"), "secret");
    ASSERT_EQ(s3_options.at("session_token"), "token");
    ASSERT_EQ(s3_options.at("virtual_hosted_style_request"), "false");
    ASSERT_EQ(s3_options.at("allow_http"), "true");

    auto python_s3_options =
        to_map(GetLanceStorageOptions({{"fs.s3.region", "us-west-1"},
                                       {"fs.s3.endpoint", "s3.python.example.com"},
                                       {"fs.s3.accessKeyId", "python-key"},
                                       {"fs.s3.accessKeySecret", "python-secret"},
                                       {"fs.s3.securityToken", "python-token"},
                                       {"fs.s3.path.style.access", "false"}},
                                      "s3://bucket/data.lance"));
    ASSERT_EQ(python_s3_options.at("region"), "us-west-1");
    ASSERT_EQ(python_s3_options.at("endpoint"), "https://s3.python.example.com");
    ASSERT_EQ(python_s3_options.at("access_key_id"), "python-key");
    ASSERT_EQ(python_s3_options.at("secret_access_key"), "python-secret");
    ASSERT_EQ(python_s3_options.at("session_token"), "python-token");
    ASSERT_EQ(python_s3_options.at("virtual_hosted_style_request"), "true");

    auto java_s3_options = to_map(GetLanceStorageOptions({{"s3a.region", "eu-west-1"},
                                                          {"s3a.access.key", "java-key"},
                                                          {"s3a.secret.key", "java-secret"},
                                                          {"s3a.session.token", "java-token"},
                                                          {"s3.access-key", "canonical-key"}},
                                                         "s3://bucket/data.lance"));
    ASSERT_EQ(java_s3_options.at("region"), "eu-west-1");
    ASSERT_EQ(java_s3_options.at("access_key_id"), "canonical-key");
    ASSERT_EQ(java_s3_options.at("secret_access_key"), "java-secret");
    ASSERT_EQ(java_s3_options.at("session_token"), "java-token");

    auto oss_options =
        to_map(GetLanceStorageOptions({{"fs.oss.endpoint", "global.example.com"},
                                       {"fs.oss.accessKeyId", "global-key"},
                                       {"fs.oss.accessKeySecret", "global-secret"},
                                       {"fs.oss.bucket.bucket.endpoint", "bucket.example.com"},
                                       {"fs.oss.bucket.bucket.accessKeyId", "bucket-key"},
                                       {"fs.oss.bucket.bucket.accessKeySecret", "bucket-secret"},
                                       {"fs.oss.bucket.bucket.securityToken", "bucket-token"}},
                                      "oss://bucket/data.lance"));
    ASSERT_EQ(oss_options.at("oss_endpoint"), "https://bucket.example.com");
    ASSERT_EQ(oss_options.at("oss_access_key_id"), "bucket-key");
    ASSERT_EQ(oss_options.at("oss_secret_access_key"), "bucket-secret");
    ASSERT_EQ(oss_options.at("oss_session_token"), "bucket-token");
    ASSERT_EQ(oss_options.at("access_key_id"), "bucket-key");
    ASSERT_EQ(oss_options.at("secret_access_key"), "bucket-secret");
    ASSERT_EQ(oss_options.at("session_token"), "bucket-token");
    ASSERT_EQ(oss_options.count("endpoint"), 0);
    ASSERT_EQ(oss_options.count("virtual_hosted_style_request"), 0);
    for (const char* endpoint : {"http://oss.example.com", "https://oss.example.com"}) {
        auto mapped = to_map(
            GetLanceStorageOptions({{"fs.oss.endpoint", endpoint}}, "oss://bucket/data.lance"));
        ASSERT_EQ(mapped.at("oss_endpoint"), endpoint);
    }
    auto overridden =
        to_map(GetLanceStorageOptions({{"fs.oss.endpoint", "global.example.com"},
                                       {"fs.oss.bucket.bucket.endpoint", "bucket.example.com"},
                                       {"lance.storage.oss_endpoint", "custom.example.com"}},
                                      "oss://bucket/data.lance"));
    ASSERT_EQ(overridden.at("oss_endpoint"), "custom.example.com");
}

TEST_F(LanceFileFormatTest, WriteThenReadSupportedTypes) {
    auto time_field = [](const std::string& name, int32_t precision) {
        return arrow::field(
            name, arrow::time32(arrow::TimeUnit::MILLI), /*nullable=*/true,
            arrow::key_value_metadata({DataType::kTimePrecision}, {std::to_string(precision)}));
    };
    auto ltz_fields = [](const std::string& zone) {
        return arrow::FieldVector{
            arrow::field("ltz_0_col", arrow::timestamp(arrow::TimeUnit::SECOND, zone)),
            arrow::field("ltz_3_col", arrow::timestamp(arrow::TimeUnit::MILLI, zone)),
            arrow::field("ltz_6_col", arrow::timestamp(arrow::TimeUnit::MICRO, zone)),
            arrow::field("ltz_9_col", arrow::timestamp(arrow::TimeUnit::NANO, zone)),
            arrow::field("ltz_array_col",
                         arrow::list(arrow::timestamp(arrow::TimeUnit::MICRO, zone))),
            arrow::field("ltz_row_col",
                         arrow::struct_({arrow::field(
                             "value", arrow::timestamp(arrow::TimeUnit::MILLI, zone))})),
        };
    };
    arrow::FieldVector fields = {
        arrow::field("bool_col", arrow::boolean()),
        arrow::field("i8_col", arrow::int8()),
        arrow::field("i16_col", arrow::int16()),
        arrow::field("i32_col", arrow::int32()),
        arrow::field("i64_col", arrow::int64()),
        arrow::field("float_col", arrow::float32()),
        arrow::field("double_col", arrow::float64()),
        arrow::field("string_col", arrow::utf8()),
        arrow::field("binary_col", arrow::binary()),
        arrow::field("date_col", arrow::date32()),
        time_field("time_col", 3),
        arrow::field("timestamp_col", arrow::timestamp(arrow::TimeUnit::MICRO)),
        arrow::field("decimal_col", arrow::decimal128(12, 2)),
        arrow::field("array_col", arrow::list(arrow::float32())),
        arrow::field("row_col", arrow::struct_({arrow::field("value", arrow::int32())})),
        arrow::field(
            "vector_col",
            arrow::fixed_size_list(arrow::field("item", arrow::float32(), /*nullable=*/false), 2)),
        arrow::field("time_array_col", arrow::list(time_field("item", 0))),
        arrow::field("time_row_col", arrow::struct_({time_field("value", 6)})),
        arrow::field("time_row_array_col",
                     arrow::struct_({arrow::field("values", arrow::list(time_field("item", 9)))})),
    };
    arrow::FieldVector local_ltz_fields = ltz_fields("GMT-10:00");
    fields.insert(fields.end(), local_ltz_fields.begin(), local_ltz_fields.end());
    std::shared_ptr<arrow::Schema> schema = arrow::schema(fields);
    std::shared_ptr<arrow::Array> expected =
        arrow::ipc::internal::json::ArrayFromJSON(arrow::struct_(fields), R"([
          [true,-1,-2,-3,-4,1.5,2.5,"one","abc",1,0,
           "1970-01-01 00:00:00.000001","12.34",[1.0,2.0],[7],[3.0,4.0],
           [0,null,45296000],[45296123],[[3723123,null]],
           1700000000,1700000000123,1700000000123456,1700000000123456789,
           [1700000000123456,null,-1],[1700000000123]],
          [false,1,2,3,4,3.5,4.5,"two","xyz",2,86399999,
           "2030-12-31 23:59:59.999999","-12.34",[],[8],[5.0,6.0],
           [],[86399999],[[]],-1,-1,-1,-1,[],[-1]],
          [null,null,null,null,null,null,null,null,null,null,null,null,null,null,[null],null,
           null,[null],[null],null,null,null,null,null,[null]]
        ])")
            .ValueOrDie();
    std::string path = PathUtil::JoinPath(directory_->Str(), "supported-types.lance");
    ASSERT_OK(WriteFile(path, schema, expected, /*batch_size=*/2));

    for (int32_t batch_size : {1, 2, 4}) {
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileBatchReader> reader, OpenReader(path, batch_size));
        ::ArrowSchema ffi_schema = {};
        ASSERT_TRUE(arrow::ExportSchema(*schema, &ffi_schema).ok());
        ASSERT_OK(reader->SetReadSchema(&ffi_schema, /*predicate=*/nullptr,
                                        /*selection_bitmap=*/std::nullopt));
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::ChunkedArray> actual,
                             paimon::test::ReadResultCollector::CollectResult(std::move(reader)));
        ASSERT_TRUE(actual->Equals(arrow::ChunkedArray(expected))) << actual->ToString() << "\nvs\n"
                                                                   << expected->ToString();
    }

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileBatchReader> reader, OpenReader(path, 2));
    ::ArrowSchema ffi_schema = {};
    ASSERT_TRUE(arrow::ExportSchema(*schema, &ffi_schema).ok());
    ASSERT_OK(reader->SetReadSchema(&ffi_schema, /*predicate=*/nullptr,
                                    /*selection_bitmap=*/std::nullopt));
    ASSERT_OK_AND_ASSIGN(BatchReader::ReadBatch batch, reader->NextBatch());
    arrow::Result<std::shared_ptr<arrow::Array>> batch_result =
        arrow::ImportArray(batch.first.get(), batch.second.get());
    ASSERT_TRUE(batch_result.ok()) << batch_result.status().ToString();
    std::shared_ptr<arrow::Array> batch_array = std::move(batch_result).MoveValueUnsafe();
    ASSERT_TRUE(batch_array->type()->Equals(arrow::struct_(fields), /*check_metadata=*/true))
        << batch_array->type()->ToString(/*show_metadata=*/true);

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<::ArrowSchema> c_file_schema, reader->GetFileSchema());
    arrow::Result<std::shared_ptr<arrow::Schema>> file_schema =
        arrow::ImportSchema(c_file_schema.get());
    ASSERT_TRUE(file_schema.ok()) << file_schema.status().ToString();
    for (const std::shared_ptr<arrow::Field>& utc_field : ltz_fields("UTC")) {
        std::shared_ptr<arrow::Field> file_field =
            file_schema.ValueUnsafe()->GetFieldByName(utc_field->name());
        ASSERT_NE(file_field, nullptr) << utc_field->name();
        ASSERT_TRUE(file_field->type()->Equals(utc_field->type())) << file_field->ToString();
    }
}

TEST_F(LanceFileFormatTest, RejectsNullTopLevelRows) {
    arrow::FieldVector fields = {arrow::field("id", arrow::int32())};
    std::shared_ptr<arrow::Array> data =
        arrow::ipc::internal::json::ArrayFromJSON(arrow::struct_(fields), R"([[1],null])")
            .ValueOrDie();
    ASSERT_NOK_WITH_MSG(WriteFile(PathUtil::JoinPath(directory_->Str(), "null-row.lance"),
                                  arrow::schema(fields), data, /*batch_size=*/2),
                        "Lance 0.39 v2.0 does not preserve null ROW values");
}

TEST_F(LanceFileFormatTest, NullableRowValues) {
    auto row_type = arrow::struct_({arrow::field("value", arrow::int32())});
    for (const auto& [type, json] :
         std::vector<std::pair<std::shared_ptr<arrow::DataType>, std::string>>{
             {row_type, R"([[null], [[7]], [[null]]])"},
             {arrow::list(row_type), R"([[[null]], [[[7]]], [null]])"},
             {arrow::struct_({arrow::field("inner", row_type)}),
              R"([[[null]], [[[7]]], [[[null]]]])"},
             {arrow::list(arrow::list(row_type)), R"([[[[null]]], [[[[7]]]], [[null, []]]])"}}) {
        arrow::FieldVector fields = {arrow::field("row", type)};
        auto schema = arrow::schema(fields);
        auto data =
            arrow::ipc::internal::json::ArrayFromJSON(arrow::struct_(fields), json).ValueOrDie();
        std::string path = PathUtil::JoinPath(directory_->Str(), type->name() + ".lance");
        ASSERT_NOK_WITH_MSG(WriteFile(path, schema, data, /*batch_size=*/3),
                            "does not preserve null ROW values");
        auto slice = data->Slice(1, 2);
        ASSERT_OK(WriteFile(path, schema, slice, /*batch_size=*/2));
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileBatchReader> reader, OpenReader(path, 2));
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::ChunkedArray> actual,
                             paimon::test::ReadResultCollector::CollectResult(std::move(reader)));
        ASSERT_TRUE(actual->Equals(arrow::ChunkedArray(slice)));
    }
}

TEST_F(LanceFileFormatTest, NullListMasksNullRowElements) {
    auto type = arrow::list(arrow::struct_({arrow::field("value", arrow::int32())}));
    auto list = arrow::ipc::internal::json::ArrayFromJSON(type, R"([[null], [[7]]])").ValueOrDie();
    auto list_data = list->data()->Copy();
    list_data->buffers[0] = arrow::Buffer::FromString(std::string(1, '\x02'));
    list_data->null_count = 1;
    arrow::FieldVector fields = {arrow::field("rows", type)};
    auto data = arrow::StructArray::Make({arrow::MakeArray(list_data)}, fields).ValueOrDie();
    auto expected =
        arrow::ipc::internal::json::ArrayFromJSON(arrow::struct_(fields), R"([[null], [[[7]]]])")
            .ValueOrDie();
    std::string path = PathUtil::JoinPath(directory_->Str(), "masked-null-row.lance");
    ASSERT_OK(WriteFile(path, arrow::schema(fields), data, /*batch_size=*/2));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileBatchReader> reader, OpenReader(path, 2));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::ChunkedArray> actual,
                         paimon::test::ReadResultCollector::CollectResult(std::move(reader)));
    ASSERT_TRUE(actual->Equals(arrow::ChunkedArray(expected)));
}

TEST_F(LanceFileFormatTest, ProjectionSelectionAndFileRowIds) {
    arrow::FieldVector fields = {arrow::field("id", arrow::int32()),
                                 arrow::field("name", arrow::utf8())};
    std::shared_ptr<arrow::Schema> schema = arrow::schema(fields);
    std::shared_ptr<arrow::Array> data =
        arrow::ipc::internal::json::ArrayFromJSON(
            arrow::struct_(fields), R"([[0,"zero"],[1,"one"],[2,"two"],[3,"three"],[4,"four"]])")
            .ValueOrDie();
    std::string path = PathUtil::JoinPath(directory_->Str(), "selection.lance");
    ASSERT_OK(WriteFile(path, schema, data, /*batch_size=*/2));

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileBatchReader> reader, OpenReader(path, 2));
    std::shared_ptr<arrow::Field> read_field =
        arrow::field("name", arrow::utf8(), /*nullable=*/false,
                     arrow::key_value_metadata({DataField::FIELD_ID}, {"1"}));
    std::shared_ptr<arrow::Schema> projected_schema = arrow::schema({read_field});
    ::ArrowSchema ffi_schema = {};
    ASSERT_TRUE(arrow::ExportSchema(*projected_schema, &ffi_schema).ok());
    ASSERT_OK(reader->SetReadSchema(&ffi_schema, /*predicate=*/nullptr,
                                    RoaringBitmap32::From({1, 2, 4})));

    ASSERT_OK_AND_ASSIGN(BatchReader::ReadBatch first_batch, reader->NextBatch());
    // Import directly: ReadResultCollector normalizes away field metadata and
    // nullability, which are part of the contract checked here.
    arrow::Result<std::shared_ptr<arrow::Array>> first_result =
        arrow::ImportArray(first_batch.first.get(), first_batch.second.get());
    ASSERT_TRUE(first_result.ok()) << first_result.status().ToString();
    std::shared_ptr<arrow::Array> first = std::move(first_result).MoveValueUnsafe();
    auto first_type = checked_pointer_cast<arrow::StructType>(first->type());
    ASSERT_TRUE(first_type->field(0)->Equals(*read_field, /*check_metadata=*/true));
    ASSERT_TRUE(first->Equals(arrow::ipc::internal::json::ArrayFromJSON(
                                  arrow::struct_({read_field}), R"([["one"],["two"]])")
                                  .ValueOrDie()));
    ASSERT_EQ(reader->GetPreviousBatchFileRowId(0).value(), 1);
    ASSERT_EQ(reader->GetPreviousBatchFileRowId(1).value(), 2);

    ASSERT_OK_AND_ASSIGN(BatchReader::ReadBatch second_batch, reader->NextBatch());
    arrow::Result<std::shared_ptr<arrow::Array>> second_result =
        arrow::ImportArray(second_batch.first.get(), second_batch.second.get());
    ASSERT_TRUE(second_result.ok()) << second_result.status().ToString();
    std::shared_ptr<arrow::Array> second = std::move(second_result).MoveValueUnsafe();
    ASSERT_TRUE(second->Equals(
        arrow::ipc::internal::json::ArrayFromJSON(arrow::struct_({read_field}), R"([["four"]])")
            .ValueOrDie()));
    ASSERT_EQ(reader->GetPreviousBatchFileRowId(0).value(), 4);
}

TEST_F(LanceFileFormatTest, EmptyProjectionAndEmptySelection) {
    arrow::FieldVector fields = {arrow::field("id", arrow::int32())};
    std::shared_ptr<arrow::Schema> schema = arrow::schema(fields);
    std::shared_ptr<arrow::Array> data =
        arrow::ipc::internal::json::ArrayFromJSON(arrow::struct_(fields), R"([[1],[2],[3]])")
            .ValueOrDie();
    std::string path = PathUtil::JoinPath(directory_->Str(), "empty-projection.lance");
    ASSERT_OK(WriteFile(path, schema, data, /*batch_size=*/2));

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileBatchReader> reader, OpenReader(path, 2));
    ::ArrowSchema ffi_schema = {};
    ASSERT_TRUE(arrow::ExportSchema(*arrow::schema({}), &ffi_schema).ok());
    ASSERT_OK(reader->SetReadSchema(&ffi_schema, /*predicate=*/nullptr,
                                    /*selection_bitmap=*/std::nullopt));
    ASSERT_OK_AND_ASSIGN(BatchReader::ReadBatch batch, reader->NextBatch());
    std::shared_ptr<arrow::RecordBatch> record_batch =
        arrow::ImportRecordBatch(batch.first.get(), batch.second.get()).ValueOrDie();
    ASSERT_EQ(record_batch->num_columns(), 0);
    ASSERT_EQ(record_batch->num_rows(), 2);

    ffi_schema = {};
    ASSERT_TRUE(arrow::ExportSchema(*schema, &ffi_schema).ok());
    ASSERT_OK(reader->SetReadSchema(&ffi_schema, /*predicate=*/nullptr, RoaringBitmap32::From({})));
    ASSERT_OK_AND_ASSIGN(batch, reader->NextBatch());
    ASSERT_TRUE(BatchReader::IsEofBatch(batch));
}

TEST_F(LanceFileFormatTest, ExtractStatistics) {
    arrow::FieldVector fields = {arrow::field("id", arrow::int32()),
                                 arrow::field("name", arrow::utf8()),
                                 arrow::field("time", arrow::time32(arrow::TimeUnit::MILLI))};
    std::shared_ptr<arrow::Schema> schema = arrow::schema(fields);
    std::shared_ptr<arrow::Array> data =
        arrow::ipc::internal::json::ArrayFromJSON(arrow::struct_(fields),
                                                  R"([[1,"a",3723123],[2,null,null]])")
            .ValueOrDie();
    std::string path = PathUtil::JoinPath(directory_->Str(), "stats.lance");
    ASSERT_OK(WriteFile(path, schema, data, /*batch_size=*/2));

    ::ArrowSchema ffi_schema = {};
    ASSERT_TRUE(arrow::ExportSchema(*schema, &ffi_schema).ok());
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FormatStatsExtractor> extractor,
                         format_->CreateStatsExtractor(&ffi_schema));
    ASSERT_OK_AND_ASSIGN(auto result, extractor->ExtractWithFileInfo(file_system_, path, pool_));
    ASSERT_EQ(result.second.GetRowCount(), 2);
    ASSERT_EQ(result.first.size(), 3);
    ASSERT_EQ(result.first[0]->ToString(), "min null, max null, null count null");
    ASSERT_EQ(result.first[1]->ToString(), "min null, max null, null count null");
    ASSERT_EQ(result.first[2]->ToString(), "min null, max null, null count null");
}

TEST_F(LanceFileFormatTest, RejectsIncompatibleReadTypes) {
    arrow::FieldVector fields = {arrow::field("ts", arrow::timestamp(arrow::TimeUnit::MICRO)),
                                 arrow::field("decimal", arrow::decimal128(10, 2))};
    auto data = arrow::ipc::internal::json::ArrayFromJSON(
                    arrow::struct_(fields), R"([["1970-01-01 00:00:01.000000", "12.34"]])")
                    .ValueOrDie();
    std::string path = PathUtil::JoinPath(directory_->Str(), "incompatible-types.lance");
    ASSERT_OK(WriteFile(path, arrow::schema(fields), data, /*batch_size=*/1));
    for (const auto& field : {arrow::field("ts", arrow::timestamp(arrow::TimeUnit::MILLI)),
                              arrow::field("decimal", arrow::decimal128(10, 3))}) {
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileBatchReader> reader, OpenReader(path, 1));
        ::ArrowSchema ffi_schema = {};
        ASSERT_TRUE(arrow::ExportSchema(*arrow::schema({field}), &ffi_schema).ok());
        ASSERT_OK(reader->SetReadSchema(&ffi_schema, /*predicate=*/nullptr,
                                        /*selection_bitmap=*/std::nullopt));
        ASSERT_NOK_WITH_MSG(reader->NextBatch(), "unsupported leaf type change");
    }
}

TEST_F(LanceFileFormatTest, RejectsInvalidReaderSettings) {
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<ReaderBuilder> builder,
                         format_->CreateReaderBuilder(/*batch_size=*/0));
    builder->WithMemoryPool(nullptr);
    ASSERT_NOK_WITH_MSG(builder->Build(nullptr), "memory pool is nullptr");
}

TEST_F(LanceFileFormatTest, RejectsGeospatialSchema) {
    ASSERT_OK_AND_ASSIGN(auto geom, GeospatialType::GeometryField("g"));
    auto schema = arrow::schema({geom});
    ::ArrowSchema c_schema = {};
    ASSERT_TRUE(arrow::ExportSchema(*schema, &c_schema).ok());
    ASSERT_NOK_WITH_MSG(format_->CreateWriterBuilder(&c_schema, 1024),
                        "GEOMETRY/GEOGRAPHY only supports parquet");
    ASSERT_TRUE(arrow::ExportSchema(*schema, &c_schema).ok());
    ASSERT_NOK_WITH_MSG(format_->CreateStatsExtractor(&c_schema),
                        "GEOMETRY/GEOGRAPHY only supports parquet");
}

}  // namespace paimon::lance::test
