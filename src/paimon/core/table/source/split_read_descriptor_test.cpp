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

#include "paimon/table/source/split_read_descriptor.h"

#include <filesystem>
#include <map>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "arrow/c/abi.h"
#include "arrow/c/bridge.h"
#include "arrow/type.h"
#include "arrow/util/key_value_metadata.h"
#include "gtest/gtest.h"
#include "paimon/catalog/table.h"
#include "paimon/core/io/data_file_meta.h"
#include "paimon/core/manifest/manifest_entry.h"
#include "paimon/core/snapshot.h"
#include "paimon/core/table/source/data_split_impl.h"
#include "paimon/core/table/source/split_read_descriptor_internal.h"
#include "paimon/core/table/table_factory.h"
#include "paimon/defs.h"
#include "paimon/fs/local/local_file_system.h"
#include "paimon/scan_context.h"
#include "paimon/table/source/data_split.h"
#include "paimon/table/source/table_read.h"
#include "paimon/table/source/table_scan.h"
#include "paimon/testing/utils/testharness.h"
#include "paimon/utils/special_field_ids.h"

namespace paimon::test {
namespace {

using Route = SplitReadDescriptor::Route;

class SplitReadDescriptorTest : public ::testing::Test {
 protected:
    void SetUp() override {
        const auto dir = std::filesystem::path(GetDataDir()) / "parquet" /
                         "append_with_multiple_ts_precision_and_timezone.db" /
                         "append_with_multiple_ts_precision_and_timezone";
        root_ = std::filesystem::absolute(dir).lexically_normal().string();
        ASSERT_OK(fs_->ReadFile(root_ + "/schema/schema-0", &schema_));
    }

    Result<std::shared_ptr<Plan>> Scan(bool limited) const {
        ScanContextBuilder builder(root_);
        builder.SetTableSchema(schema_).SetOptions(options_).WithFileSystem(fs_);
        if (limited) {
            builder.SetLimit(1);
        }
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<ScanContext> context, builder.Finish());
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<TableScan> scan,
                               TableScan::CreateForExternalRead(std::move(context)));
        return scan->CreatePlan();
    }

    std::string schema_;
    std::string root_;
    std::shared_ptr<LocalFileSystem> fs_ = std::make_shared<LocalFileSystem>();
    std::map<std::string, std::string> options_ = {{Options::SCAN_MODE, "from-snapshot-full"},
                                                   {Options::SCAN_SNAPSHOT_ID, "1"},
                                                   {Options::SOURCE_SPLIT_TARGET_SIZE, "2 mb"}};
};

TEST_F(SplitReadDescriptorTest, ManagedAppend) {
    ASSERT_OK_AND_ASSIGN(auto plan, Scan(/*limited=*/false));
    ASSERT_EQ(1u, plan->Splits().size());
    ReadContextBuilder builder(root_);
    builder.SetTableSchema(schema_).SetOptions(options_).WithFileSystem(fs_).SetReadFieldIds(
        {1, 0});
    ASSERT_OK_AND_ASSIGN(auto read, builder.Finish());
    ASSERT_OK_AND_ASSIGN(auto descriptor, SplitReadDescriptor::Describe(*plan, 0, *read));
    ASSERT_EQ(Route::RAW, descriptor->GetRoute());
    auto split = std::dynamic_pointer_cast<DataSplit>(plan->Splits().front());
    ASSERT_TRUE(split);
    auto files = split->GetFileList();
    ASSERT_EQ(1u, files.size());
    ASSERT_EQ(files.size(), descriptor->Files().size());
    const auto& file = descriptor->Files().front();
    ASSERT_EQ(files.front().file_path, file.path);
    ASSERT_EQ(files.front().file_size, file.file_size);
    ASSERT_EQ(0, file.offset);
    ASSERT_EQ(file.file_size, file.length);
    ASSERT_EQ(3, file.row_count);
    ASSERT_EQ("parquet", file.format);
    ASSERT_TRUE(SplitReadDescriptor::Describe(*plan, 1, *read).status().IsIndexError());

    split.reset();
    plan.reset();
    read.reset();
    ASSERT_TRUE(descriptor->WriterSchema(file.schema_id));
    ASSERT_EQ(0, descriptor->WriterSchema(file.schema_id)->Id());
    ASSERT_FALSE(descriptor->WriterSchema(1));
}

TEST_F(SplitReadDescriptorTest, WriterIdsAreNotOrdinals) {
    // Model a preloaded schema with a gap in its field IDs. This is a metadata-only check.
    const auto id = schema_.find("\"id\" : 1");
    const auto highest = schema_.find("\"highestFieldId\" : 7");
    ASSERT_NE(std::string::npos, id);
    ASSERT_NE(std::string::npos, highest);
    schema_.replace(id, 8, "\"id\" : 9");
    schema_.replace(highest, 20, "\"highestFieldId\" : 9");
    ASSERT_OK_AND_ASSIGN(auto plan, Scan(/*limited=*/false));
    ReadContextBuilder reader(root_);
    reader.SetTableSchema(schema_).SetOptions(options_).WithFileSystem(fs_).SetReadFieldIds({9, 0});
    ASSERT_OK_AND_ASSIGN(auto read, reader.Finish());
    ASSERT_OK_AND_ASSIGN(auto descriptor, SplitReadDescriptor::Describe(*plan, 0, *read));
    ASSERT_EQ(Route::RAW, descriptor->GetRoute());
    ASSERT_TRUE(descriptor->WriterSchema(0));
    ASSERT_OK_AND_ASSIGN(auto exported, descriptor->WriterSchema(0)->GetArrowSchema());
    auto imported = arrow::ImportSchema(exported.get());
    ASSERT_TRUE(imported.ok()) << imported.status().ToString();
    const auto& fields = imported.ValueOrDie();
    ASSERT_GE(fields->num_fields(), 2);
    for (int i : {1, 0}) {
        const auto& field = fields->field(i);
        ASSERT_TRUE(field->metadata());
        auto id = field->metadata()->Get("paimon.id");
        ASSERT_TRUE(id.ok());
        ASSERT_EQ(i == 0 ? "0" : "9", id.ValueOrDie());
        ASSERT_EQ(i == 0 ? "ts_sec" : "ts_milli", field->name());
    }
}

TEST_F(SplitReadDescriptorTest, OrdinaryScanDoesNotOptIn) {
    ScanContextBuilder builder(root_);
    builder.SetTableSchema(schema_).SetOptions(options_).WithFileSystem(fs_);
    ASSERT_OK_AND_ASSIGN(auto context, builder.Finish());
    ASSERT_OK_AND_ASSIGN(auto scan, TableScan::Create(std::move(context)));
    ASSERT_OK_AND_ASSIGN(auto plan, scan->CreatePlan());
    ASSERT_EQ(1u, plan->Splits().size());
    ReadContextBuilder reader(root_);
    reader.SetTableSchema(schema_).SetOptions(options_).WithFileSystem(fs_);
    ASSERT_OK_AND_ASSIGN(auto read, reader.Finish());
    ASSERT_OK_AND_ASSIGN(auto descriptor, SplitReadDescriptor::Describe(*plan, 0, *read));
    ASSERT_EQ(Route::SDK_PLAN, descriptor->GetRoute());
    ASSERT_TRUE(descriptor->Files().empty());
}

TEST_F(SplitReadDescriptorTest, UnsupportedReadsAndInvalidRequests) {
    ASSERT_OK_AND_ASSIGN(auto plan, Scan(/*limited=*/false));
    ASSERT_OK_AND_ASSIGN(auto limited, Scan(/*limited=*/true));
    auto reader = [&](const std::string& path) {
        ReadContextBuilder builder(path);
        builder.SetTableSchema(schema_).SetOptions(options_).WithFileSystem(fs_);
        return builder;
    };
    ASSERT_OK_AND_ASSIGN(auto read, reader(root_).Finish());
    ASSERT_OK_AND_ASSIGN(auto scoped, SplitReadDescriptor::Describe(*limited, 0, *read));
    ASSERT_EQ(Route::SDK_PLAN, scoped->GetRoute());
    ASSERT_TRUE(scoped->Files().empty());
    ASSERT_OK_AND_ASSIGN(auto by_name, reader(root_).SetReadFieldNames({"ts_sec"}).Finish());
    ASSERT_OK_AND_ASSIGN(auto local, SplitReadDescriptor::Describe(*plan, 0, *by_name));
    ASSERT_EQ(Route::SDK_SPLIT, local->GetRoute());
    ASSERT_TRUE(local->Files().empty());
    ASSERT_FALSE(local->WriterSchema(0));
    ASSERT_OK_AND_ASSIGN(
        auto different_fs,
        reader(root_).WithFileSystem(std::make_shared<LocalFileSystem>()).Finish());
    ASSERT_OK_AND_ASSIGN(auto other, SplitReadDescriptor::Describe(*plan, 0, *different_fs));
    ASSERT_EQ(Route::SDK_PLAN, other->GetRoute());
    ASSERT_TRUE(other->Files().empty());
    ASSERT_OK_AND_ASSIGN(auto unknown, reader(root_).SetReadFieldIds({91}).Finish());
    ASSERT_TRUE(SplitReadDescriptor::Describe(*plan, 0, *unknown).status().IsInvalid());
    ASSERT_OK_AND_ASSIGN(auto mismatch, reader(root_ + "/other").Finish());
    ASSERT_TRUE(SplitReadDescriptor::Describe(*plan, 0, *mismatch).status().IsInvalid());
    ASSERT_OK_AND_ASSIGN(auto reopened, SplitReadDescriptor::Describe(*plan, 0, *read));
    ASSERT_EQ(Route::RAW, reopened->GetRoute());
}

TEST_F(SplitReadDescriptorTest, LoadedTableKeepsItsOwnStorageAndSchema) {
    ScanContextBuilder registered(root_);
    registered.SetOptions(options_).SetTableSchema(schema_).WithFileSystem(fs_);
    ASSERT_OK_AND_ASSIGN(auto original, registered.Finish());
    ASSERT_OK_AND_ASSIGN(auto table, TableFactory::Create(original.get()));

    // Table::NewScan uses the table identity. Matching declarations on both
    // request builders do not establish that the scan used either declaration.
    auto check = [&](const std::shared_ptr<FileSystem>& requested_fs, const std::string& json) {
        ScanContextBuilder scan_builder(root_);
        ReadContextBuilder read_builder(root_);
        scan_builder.SetOptions(options_).SetTableSchema(json);
        read_builder.SetOptions(options_).SetTableSchema(json);
        if (requested_fs) {
            scan_builder.WithFileSystem(requested_fs);
            read_builder.WithFileSystem(requested_fs);
        }
        ASSERT_OK_AND_ASSIGN(auto context, scan_builder.Finish());
        ASSERT_OK_AND_ASSIGN(auto scan, table->NewScan(std::move(context)));
        ASSERT_OK_AND_ASSIGN(auto plan, scan->CreatePlan());
        ASSERT_FALSE(plan->Splits().empty());
        ASSERT_OK_AND_ASSIGN(auto read, read_builder.Finish());
        ASSERT_OK_AND_ASSIGN(auto descriptor, SplitReadDescriptor::Describe(*plan, 0, *read));
        EXPECT_EQ(Route::SDK_PLAN, descriptor->GetRoute());
        EXPECT_TRUE(descriptor->Files().empty());
    };
    check(std::make_shared<LocalFileSystem>(), schema_);
    check(nullptr, schema_);
    auto renamed = schema_;
    const auto pos = renamed.find("ts_sec");
    ASSERT_NE(std::string::npos, pos);
    renamed.replace(pos, 6, "other_name");
    check(fs_, renamed);
}

TEST_F(SplitReadDescriptorTest, UnsupportedPhysicalFields) {
    const auto original = schema_;
    auto check = [&](const std::string& token, const std::string& replacement) {
        schema_ = original;
        const auto position = schema_.find(token);
        ASSERT_NE(std::string::npos, position);
        schema_.replace(position, token.size(), replacement);
        ASSERT_OK_AND_ASSIGN(auto plan, Scan(/*limited=*/false));
        ReadContextBuilder reader(root_);
        reader.SetTableSchema(schema_).SetOptions(options_).WithFileSystem(fs_);
        ASSERT_OK_AND_ASSIGN(auto read, reader.Finish());
        ASSERT_OK_AND_ASSIGN(auto descriptor, SplitReadDescriptor::Describe(*plan, 0, *read));
        EXPECT_EQ(Route::SDK_PLAN, descriptor->GetRoute());
        EXPECT_TRUE(descriptor->Files().empty());
    };
    check("ts_sec", R"(ts_sec\u0000suffix)");
    check("\"TIMESTAMP(0)\"", R"({"type":"ROW","fields":[]})");
}

TEST_F(SplitReadDescriptorTest, IncompatibleFileRequiresReader) {
    ASSERT_OK_AND_ASSIGN(auto plan, Scan(/*limited=*/false));
    ASSERT_EQ(1u, plan->Splits().size());
    auto split = std::dynamic_pointer_cast<DataSplitImpl>(plan->Splits().front());
    ASSERT_TRUE(split && split->DataFiles().size() == 1u);
    const auto& file = split->DataFiles().front();
    ReadContextBuilder reader(root_);
    reader.SetTableSchema(schema_).SetOptions(options_).WithFileSystem(fs_);
    ASSERT_OK_AND_ASSIGN(auto read, reader.Finish());
    auto check = [&](Route expected) {
        ASSERT_OK_AND_ASSIGN(auto descriptor, SplitReadDescriptor::Describe(*plan, 0, *read));
        EXPECT_EQ(expected, descriptor->GetRoute());
        EXPECT_EQ(expected == Route::RAW, !descriptor->Files().empty());
        EXPECT_EQ(expected == Route::RAW, descriptor->WriterSchema(0) != nullptr);
    };
    file->schema_id = 1;
    check(Route::SDK_SPLIT);
    file->schema_id = 0;
    file->delete_row_count.reset();
    check(Route::SDK_SPLIT);
    file->delete_row_count = 1;
    check(Route::SDK_SPLIT);
    file->delete_row_count = 0;
    check(Route::RAW);
}

TEST_F(SplitReadDescriptorTest, BranchMismatch) {
    ASSERT_OK_AND_ASSIGN(auto plan, Scan(/*limited=*/false));
    ReadContextBuilder builder(root_);
    builder.SetOptions(options_).WithFileSystem(fs_).SetTableSchema(schema_).WithBranch("other");
    ASSERT_OK_AND_ASSIGN(auto read, builder.Finish());
    ASSERT_OK_AND_ASSIGN(auto descriptor, SplitReadDescriptor::Describe(*plan, 0, *read));
    EXPECT_EQ(Route::SDK_PLAN, descriptor->GetRoute());
    EXPECT_TRUE(descriptor->Files().empty());
}

TEST_F(SplitReadDescriptorTest, ImpossibleSnapshotDelta) {
    auto dir = UniqueTestDirectory::Create("local");
    ASSERT_TRUE(dir);
    ASSERT_TRUE(TestUtil::CopyDirectory(root_, dir->Str()));
    root_ = std::filesystem::absolute(dir->Str()).lexically_normal().string();
    const std::string snapshot = root_ + "/snapshot/snapshot-1";
    std::string bytes;
    ASSERT_OK(fs_->ReadFile(snapshot, &bytes));
    const std::string expected = "\"deltaRecordCount\" : 3";
    auto idx = bytes.find(expected);
    ASSERT_NE(std::string::npos, idx);
    bytes[idx + expected.size() - 1] = '4';
    ASSERT_OK(fs_->WriteFile(snapshot, bytes, /*overwrite=*/true));
    auto plan = Scan(/*limited=*/false);
    if (plan.ok()) {
        ASSERT_FALSE(plan.value()->Splits().empty());
        ReadContextBuilder builder(root_);
        builder.SetOptions(options_).WithFileSystem(fs_).SetTableSchema(schema_);
        ASSERT_OK_AND_ASSIGN(auto read, builder.Finish());
        auto d = SplitReadDescriptor::Describe(*plan.value(), 0, *read);
        ASSERT_TRUE(d.status().IsInvalid());
    } else {
        ASSERT_TRUE(plan.status().IsInvalid());
    }
}

TEST_F(SplitReadDescriptorTest, OriginalSchemaAndSystemFields) {
    ASSERT_OK_AND_ASSIGN(auto plan, Scan(/*limited=*/false));
    ReadContextBuilder builder(root_);
    builder.SetOptions(options_).WithFileSystem(fs_).SetTableSchema(schema_).SetReadFieldIds(
        {0, SpecialFieldIds::VALUE_KIND});
    ASSERT_OK_AND_ASSIGN(auto special, builder.Finish());
    auto system = SplitReadDescriptor::Describe(*plan, 0, *special);
    ASSERT_TRUE(system.ok());
    EXPECT_EQ(Route::SDK_SPLIT, system.value()->GetRoute());
    builder.SetOptions(options_).WithFileSystem(fs_).SetTableSchema(schema_ + " ");
    ASSERT_OK_AND_ASSIGN(auto equivalent, builder.Finish());
    ASSERT_OK_AND_ASSIGN(auto changed, SplitReadDescriptor::Describe(*plan, 0, *equivalent));
    EXPECT_EQ(Route::SDK_PLAN, changed->GetRoute());
    auto pos = schema_.find("\"version\" : 3");
    ASSERT_NE(std::string::npos, pos);
    schema_.replace(pos, 13, "\"version\" : 99");
    ASSERT_OK_AND_ASSIGN(auto newer, Scan(/*limited=*/false));
    builder.SetOptions(options_).WithFileSystem(fs_).SetTableSchema(schema_);
    ASSERT_OK_AND_ASSIGN(auto unknown, builder.Finish());
    ASSERT_OK_AND_ASSIGN(auto unsupported, SplitReadDescriptor::Describe(*newer, 0, *unknown));
    EXPECT_EQ(Route::SDK_PLAN, unsupported->GetRoute());
}

TEST_F(SplitReadDescriptorTest, DuplicateProjectionUsesReaderErrorSemantics) {
    ASSERT_OK_AND_ASSIGN(auto plan, Scan(/*limited=*/false));
    ReadContextBuilder builder(root_);
    builder.SetOptions(options_).WithFileSystem(fs_).SetTableSchema(schema_).SetReadFieldIds(
        {1, 1});
    ASSERT_OK_AND_ASSIGN(auto read, builder.Finish());
    auto descriptor = SplitReadDescriptor::Describe(*plan, 0, *read);
    auto reader = TableRead::Create(std::move(read));
    ASSERT_TRUE(reader.status().IsInvalid()) << reader.status().ToString();
    EXPECT_TRUE(descriptor.status().IsInvalid());
}

TEST_F(SplitReadDescriptorTest, ExternalFilesDoNotShareManagedIdentity) {
    ASSERT_OK_AND_ASSIGN(auto plan, Scan(/*limited=*/false));
    auto bound = std::dynamic_pointer_cast<PhysicalReadPlanImpl>(plan);
    ASSERT_TRUE(bound);
    ASSERT_EQ(1u, plan->Splits().size());
    auto split = std::dynamic_pointer_cast<DataSplitImpl>(plan->Splits().front());
    ASSERT_TRUE(split && split->DataFiles().size() == 1u);
    std::string bytes;
    ASSERT_OK(fs_->ReadFile(root_ + "/snapshot/snapshot-1", &bytes));
    ASSERT_OK_AND_ASSIGN(auto snapshot, Snapshot::FromJsonString(bytes));
    auto a = split->DataFiles()[0]->CopyWithoutStats();
    auto b = split->DataFiles()[0]->CopyWithoutStats();
    a->row_count = 1;
    b->row_count = 2;
    auto validate = [&](int32_t bucket, int32_t total, int32_t configured) {
        const std::vector<ManifestEntry> entries{
            {FileKind::Add(), BinaryRow::EmptyRow(), bucket, total, a},
            {FileKind::Add(), BinaryRow::EmptyRow(), bucket, total, b}};
        return bound->binding->Validate(snapshot, entries, configured);
    };
    EXPECT_TRUE(validate(0, -1, -1).IsInvalid());
    a->external_path = "/a/" + a->file_name;
    b->external_path = "/b/" + b->file_name;
    EXPECT_TRUE(validate(0, -1, -1).IsNotImplemented());
    a->external_path.reset();
    b->external_path.reset();
    b->file_name = "another.parquet";
    ASSERT_OK(validate(0, -1, -1));
    EXPECT_TRUE(validate(1, -1, -1).IsNotImplemented());
    EXPECT_TRUE(validate(0, -2, -1).IsNotImplemented());
    EXPECT_TRUE(validate(2, 2, 2).IsInvalid());
    a->delete_row_count = 2;
    EXPECT_TRUE(validate(0, -1, -1).IsInvalid());
}
}  // namespace
}  // namespace paimon::test
