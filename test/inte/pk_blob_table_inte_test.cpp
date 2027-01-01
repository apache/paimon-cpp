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
#include <string>
#include <string_view>
#include <utility>

#include "arrow/api.h"
#include "arrow/ipc/json_simple.h"
#include "fmt/format.h"
#include "gtest/gtest.h"
#include "paimon/common/data/blob_utils.h"
#include "paimon/common/data/blob_view_struct.h"
#include "paimon/common/utils/checked_cast.h"
#include "paimon/common/utils/path_util.h"
#include "paimon/core/table/source/data_split_impl.h"
#include "paimon/data/blob.h"
#include "paimon/data/blob_descriptor.h"
#include "paimon/defs.h"
#include "paimon/file_store_write.h"
#include "paimon/fs/file_system.h"
#include "paimon/memory/bytes.h"
#include "paimon/memory/memory_pool.h"
#include "paimon/read_context.h"
#include "paimon/reader/batch_reader.h"
#include "paimon/result.h"
#include "paimon/scan_context.h"
#include "paimon/table/source/plan.h"
#include "paimon/table/source/table_read.h"
#include "paimon/table/source/table_scan.h"
#include "paimon/testing/utils/read_result_collector.h"
#include "paimon/testing/utils/testharness.h"
#include "paimon/write_context.h"

namespace paimon::test {

class PkBlobTableInteTest : public ::testing::TestWithParam<bool> {
 protected:
    bool WithDv() const {
        return GetParam();
    }

    void SetUp() override {
        dir_ = UniqueTestDirectory::Create("local");
        ASSERT_TRUE(dir_);
        db_path_ = PathUtil::JoinPath(dir_->Str(), "parquet/pk_blob.db");
        ASSERT_TRUE(TestUtil::CopyDirectory(PathUtil::JoinPath(GetDataDir(), "parquet/pk_blob.db"),
                                            db_path_));
        table_path_ = PathUtil::JoinPath(db_path_, WithDv() ? "pk_blob_dv" : "pk_blob_mor");

        ASSERT_OK_AND_ASSIGN(auto scan_context, ScanContextBuilder(table_path_).Finish());
        ASSERT_OK_AND_ASSIGN(auto table_scan, TableScan::Create(std::move(scan_context)));
        ASSERT_OK_AND_ASSIGN(auto plan, table_scan->CreatePlan());
        ASSERT_EQ(1u, plan->Splits().size());
        split_ = std::dynamic_pointer_cast<DataSplitImpl>(plan->Splits().front());
        ASSERT_TRUE(split_);
        ASSERT_EQ(WithDv(), split_->RawConvertible());
        const auto& deletions = split_->DeletionFiles();
        ASSERT_EQ(WithDv(), std::any_of(deletions.begin(), deletions.end(),
                                        [](const auto& file) { return file.has_value(); }));
    }

    Result<std::shared_ptr<arrow::ChunkedArray>> ReadTable(
        const std::map<std::string, std::string>& options) const {
        ReadContextBuilder builder(table_path_);
        builder.SetOptions(options);
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<ReadContext> context, builder.Finish());
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<TableRead> read,
                               TableRead::Create(std::move(context)));
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<BatchReader> reader, read->CreateReader(split_));
        return ReadResultCollector::CollectResult(std::move(reader));
    }

    void CheckBlobPayload(const arrow::LargeBinaryArray& blobs, int64_t index,
                          const std::string& expected, bool managed = true) const {
        ASSERT_FALSE(blobs.IsNull(index));
        std::string_view bytes = blobs.GetView(index);
        ASSERT_OK_AND_ASSIGN(auto descriptor,
                             BlobDescriptor::Deserialize(bytes.data(), bytes.size()));
        const auto& uri = descriptor->Uri();
        ASSERT_TRUE(uri.ends_with(managed ? ".managed.blob" : ".blob")) << uri;
        ASSERT_EQ(expected.size(), descriptor->Length());

        // Java descriptors contain the original warehouse path. Read the corresponding bytes
        // from the checked-in fixture, even when the test has hidden the upstream table.
        const auto pos = uri.find("/parquet/pk_blob.db/");
        ASSERT_NE(std::string::npos, pos) << uri;
        auto path = PathUtil::JoinPath(GetDataDir(), uri.substr(pos + 1));
        ASSERT_OK_AND_ASSIGN(auto blob,
                             Blob::FromPath(path, descriptor->Offset(), descriptor->Length()));
        ASSERT_OK_AND_ASSIGN(auto data, blob->ToData(dir_->GetFileSystem(), GetDefaultPool()));
        ASSERT_EQ(expected, std::string_view(data->data(), data->size()));
    }

    void CheckArrayBlobColumn(const arrow::ListArray& lists,
                              const arrow::StringArray& expected_names) const {
        const auto& elements = checked_cast<const arrow::LargeBinaryArray&>(*lists.values());
        for (int64_t i = 0; i < 2; ++i) {
            ASSERT_FALSE(lists.IsNull(i));
            ASSERT_EQ(3, lists.value_length(i));
            const auto start = lists.value_offset(i);
            CheckBlobPayload(elements, start, "list-" + expected_names.GetString(i));
            ASSERT_TRUE(elements.IsNull(start + 1));
            CheckBlobPayload(elements, start + 2, "");
        }
        ASSERT_FALSE(lists.IsNull(2));
        ASSERT_EQ(0, lists.value_length(2));
        ASSERT_TRUE(lists.IsNull(3));
    }

    void CheckMapBlobColumn(const arrow::MapArray& maps) const {
        ASSERT_EQ(arrow::Type::STRING, maps.keys()->type_id());
        const auto& keys = checked_cast<const arrow::StringArray&>(*maps.keys());
        const auto& items = checked_cast<const arrow::LargeBinaryArray&>(*maps.items());
        for (int64_t i = 0; i < 2; ++i) {
            ASSERT_FALSE(maps.IsNull(i));
            ASSERT_EQ(2, maps.value_length(i));
            const auto offset = maps.value_offset(i);
            ASSERT_EQ("key", keys.GetView(offset));
            CheckBlobPayload(items, offset, i == 0 ? "map-new" : "map-keep");
            ASSERT_EQ("nil", keys.GetView(offset + 1));
            ASSERT_TRUE(items.IsNull(offset + 1));
        }
        ASSERT_FALSE(maps.IsNull(2));
        ASSERT_EQ(0, maps.value_length(2));
        ASSERT_TRUE(maps.IsNull(3));
    }

    void CheckResult(const std::shared_ptr<arrow::ChunkedArray>& result, bool resolve_view) const {
        ASSERT_TRUE(result);
        ASSERT_EQ(4, result->length());
        auto status = result->ValidateFull();
        ASSERT_TRUE(status.ok()) << status;
        for (const auto& chunk : result->chunks()) {
            ASSERT_EQ(arrow::Type::STRUCT, chunk->type_id());
            const auto& type = checked_cast<const arrow::StructType&>(*chunk->type());
            ASSERT_TRUE(BlobUtils::IsBlobField(type.GetFieldByName("b0")));
            ASSERT_TRUE(BlobUtils::IsBlobField(type.GetFieldByName("b1")));
            ASSERT_TRUE(BlobUtils::IsBlobField(type.GetFieldByName("b2")));
            ASSERT_TRUE(BlobUtils::IsArrayBlobField(type.GetFieldByName("b3")));
            ASSERT_TRUE(BlobUtils::IsMapBlobField(type.GetFieldByName("b4")));
        }

        // DV files can return the surviving keys in a different order from the MOR merge.
        ASSERT_OK_AND_ASSIGN(auto sorted,
                             ReadResultCollector::SortArray(
                                 result, arrow::schema({arrow::field("id", arrow::int32())})));
        const auto& rows = checked_cast<const arrow::StructArray&>(*sorted->chunk(0));
        auto expected_ids =
            arrow::ipc::internal::json::ArrayFromJSON(arrow::int32(), "[1, 3, 4, 5]").ValueOrDie();
        ASSERT_TRUE(expected_ids->Equals(rows.GetFieldByName("id"))) << rows.ToString();

        // The partial update for id 1 retains the old name, external descriptor and array.
        auto expected_names = arrow::ipc::internal::json::ArrayFromJSON(
                                  arrow::utf8(), WithDv() ? R"(["new", "keep", "empty", "null"])"
                                                          : R"(["old", "keep", "empty", "null"])")
                                  .ValueOrDie();
        ASSERT_TRUE(expected_names->Equals(rows.GetFieldByName("name"))) << rows.ToString();
        const auto& names = checked_cast<const arrow::StringArray&>(*expected_names);
        const auto& images =
            checked_cast<const arrow::LargeBinaryArray&>(*rows.GetFieldByName("b0"));
        const auto& refs = checked_cast<const arrow::LargeBinaryArray&>(*rows.GetFieldByName("b1"));
        const auto& views =
            checked_cast<const arrow::LargeBinaryArray&>(*rows.GetFieldByName("b2"));
        CheckBlobPayload(images, 0, "image-new");
        CheckBlobPayload(images, 1, "image-keep");
        for (int64_t i = 0; i < 2; ++i) {
            ASSERT_FALSE(refs.IsNull(i));
            const auto bytes = refs.GetView(i);
            ASSERT_OK_AND_ASSIGN(auto ref, BlobDescriptor::Deserialize(bytes.data(), bytes.size()));
            ASSERT_EQ("file:/external/" + names.GetString(i), ref->Uri());
            ASSERT_EQ(7, ref->Offset());
            ASSERT_EQ(5, ref->Length());

            // The rows with ids 1 and 3 reference upstream row ids 0 and 1 respectively.
            if (resolve_view) {
                CheckBlobPayload(views, i, fmt::format("source-{}", i), /*managed=*/false);
            } else {
                ASSERT_FALSE(views.IsNull(i));
                const auto view_bytes = views.GetView(i);
                ASSERT_OK_AND_ASSIGN(
                    auto view, BlobViewStruct::Deserialize(view_bytes.data(), view_bytes.size()));
                ASSERT_EQ(BlobViewStruct(Identifier("pk_blob", "upstream_blob"), 1, i), *view);
            }
        }
        for (int64_t i : {2, 3}) {
            ASSERT_TRUE(images.IsNull(i));
            ASSERT_TRUE(refs.IsNull(i));
            ASSERT_TRUE(views.IsNull(i));
        }

        CheckArrayBlobColumn(checked_cast<const arrow::ListArray&>(*rows.GetFieldByName("b3")),
                             names);
        CheckMapBlobColumn(checked_cast<const arrow::MapArray&>(*rows.GetFieldByName("b4")));
    }

    std::unique_ptr<UniqueTestDirectory> dir_;
    std::string db_path_;
    std::string table_path_;
    std::shared_ptr<DataSplitImpl> split_;
};

TEST_P(PkBlobTableInteTest, TestReadBlobTableFromJava) {
    // Only obsolete rows reference a missing upstream table. Neither read path should resolve them.
    for (bool blob_as_descriptor : {false, true}) {
        for (bool resolve_view : {true, false}) {
            std::map<std::string, std::string> options = {{Options::READ_BATCH_SIZE, "2"}};
            if (blob_as_descriptor) {
                options[Options::BLOB_AS_DESCRIPTOR] = "true";
            }
            if (!resolve_view) {
                options[Options::BLOB_VIEW_RESOLVE_ENABLED] = "false";
            }
            ASSERT_OK_AND_ASSIGN(auto result, ReadTable(options));
            CheckResult(result, resolve_view);
        }
    }

    if (!WithDv()) {
        // Merge both versions of id 1. The map replaces "key", while collect keeps the old list.
        std::map<std::string, std::string> options = {
            {Options::PARTIAL_UPDATE_REMOVE_RECORD_ON_DELETE, "false"},
            {Options::PARTIAL_UPDATE_REMOVE_RECORD_ON_SEQUENCE_GROUP, "id"},
            {"fields.id.sequence-group", "b3,b4"},
            {"fields.b3.aggregate-function", "collect"},
            {"fields.b3.distinct", "true"},
            {"fields.b4.aggregate-function", "merge_map"},
            {"fields.b4.ignore-retract", "true"},
            {Options::BLOB_VIEW_RESOLVE_ENABLED, "false"}};
        ASSERT_OK_AND_ASSIGN(auto result, ReadTable(options));
        CheckResult(result, /*resolve_view=*/false);
    }
}

TEST_P(PkBlobTableInteTest, TestRejectManagedBlobWriteAndCompaction) {
    for (const auto* write_only : {"true", "false"}) {
        WriteContextBuilder builder(table_path_, "commit_user");
        builder.AddOption(Options::WRITE_ONLY, write_only);
        ASSERT_OK_AND_ASSIGN(auto context, builder.Finish());
        ASSERT_NOK_WITH_MSG(FileStoreWrite::Create(std::move(context)), "managed BLOB field 'b0'");
    }
}

TEST_P(PkBlobTableInteTest, TestBlobViewPrescanPerSplit) {
    ReadContextBuilder builder(table_path_);
    // The prescan also sees non-view BLOB columns when predicate filtering is enabled.
    builder.EnablePredicateFilter(true).AddOption(Options::READ_BATCH_SIZE, "1");
    ASSERT_OK_AND_ASSIGN(auto context, builder.Finish());
    ASSERT_OK_AND_ASSIGN(auto read, TableRead::Create(std::move(context)));
    ASSERT_OK_AND_ASSIGN(auto reader, read->CreateReader({split_, split_}));

    // Hide the upstream table after the first batch. The rest of this split must use the cache.
    arrow::ArrayVector batches;
    for (int i = 0; i < 4; ++i) {
        ASSERT_OK_AND_ASSIGN(auto batch, reader->NextBatch());
        ASSERT_OK_AND_ASSIGN(auto array, ReadResultCollector::GetArray(std::move(batch)));
        ASSERT_TRUE(array);
        ASSERT_EQ(1, array->length());
        batches.push_back(std::move(array));
        if (i == 0) {
            ASSERT_OK(dir_->GetFileSystem()->Rename(PathUtil::JoinPath(db_path_, "upstream_blob"),
                                                    PathUtil::JoinPath(db_path_, "hidden")));
        }
    }
    auto result = arrow::ChunkedArray::Make(batches);
    ASSERT_TRUE(result.ok()) << result.status();
    CheckResult(*result, /*resolve_view=*/true);

    // Opening the second split must trigger a fresh lookup.
    auto next = reader->NextBatch();
    ASSERT_FALSE(next.ok());
    ASSERT_TRUE(next.status().IsNotExist()) << next.status();
    reader->Close();

    // Raw views remain readable without access to the upstream table.
    ASSERT_OK_AND_ASSIGN(auto raw, ReadTable({{Options::BLOB_VIEW_RESOLVE_ENABLED, "false"}}));
    CheckResult(raw, /*resolve_view=*/false);
}

INSTANTIATE_TEST_SUITE_P(PrimaryKey, PkBlobTableInteTest, ::testing::Bool(),
                         [](const ::testing::TestParamInfo<bool>& info) {
                             return info.param ? "WithDeletionVectors" : "MergeOnRead";
                         });

}  // namespace paimon::test
