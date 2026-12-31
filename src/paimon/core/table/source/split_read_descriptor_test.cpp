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

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <future>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "arrow/c/abi.h"
#include "arrow/c/bridge.h"
#include "arrow/type.h"
#include "arrow/util/key_value_metadata.h"
#include "gtest/gtest.h"
#include "paimon/common/data/blob_utils.h"
#include "paimon/common/data/variant/variant_type_utils.h"
#include "paimon/common/table/special_fields.h"
#include "paimon/common/types/data_field.h"
#include "paimon/common/utils/arrow/status_utils.h"
#include "paimon/common/utils/path_util.h"
#include "paimon/common/utils/scope_guard.h"
#include "paimon/core/deletionvectors/bitmap64_deletion_vector.h"
#include "paimon/core/deletionvectors/bitmap_deletion_vector.h"
#include "paimon/core/deletionvectors/deletion_file_writer.h"
#include "paimon/core/global_index/indexed_split_impl.h"
#include "paimon/core/index/index_file_meta.h"
#include "paimon/core/io/data_file_meta.h"
#include "paimon/core/schema/schema_manager.h"
#include "paimon/core/schema/table_schema.h"
#include "paimon/core/table/bucket_mode.h"
#include "paimon/core/table/source/data_split_impl.h"
#include "paimon/core/table/source/deletion_file.h"
#include "paimon/defs.h"
#include "paimon/fs/local/local_file_system.h"
#include "paimon/memory/memory_pool.h"
#include "paimon/predicate/full_text_search.h"
#include "paimon/predicate/leaf_predicate.h"
#include "paimon/predicate/predicate_builder.h"
#include "paimon/predicate/vector_search.h"
#include "paimon/realtime/realtime_context.h"
#include "paimon/scan_context.h"
#include "paimon/table/source/plan.h"
#include "paimon/table/source/table_read.h"
#include "paimon/table/source/table_scan.h"
#include "paimon/testing/mock/mock_index_path_factory.h"
#include "paimon/testing/utils/binary_row_generator.h"
#include "paimon/testing/utils/blocking_file_system.h"
#include "paimon/testing/utils/counting_reader_file_system.h"
#include "paimon/testing/utils/testharness.h"

namespace paimon::test {
namespace {
using ReadType = SplitReadDescriptor::ReadType;
using Source = FieldReadInfo::Source;
using Selection = RowSelection::Type;

class TestFileReaderCapabilities : public FileReaderCapabilities {
 public:
    bool SupportsMerge(const MergeSpec& spec) const override {
        return accepted_engine == spec.GetMergeEngine() &&
               (!spec.UseLookupMerge() || supports_lookup_merge);
    }

    bool SupportsFile(const FileReadDescriptor& file) const override {
        return file.FileMeta().file_name != rejected_file;
    }

    std::optional<MergeEngine> accepted_engine;
    bool supports_lookup_merge = false;
    std::string rejected_file;
};

Result<std::shared_ptr<arrow::Schema>> ImportSchema(Result<std::unique_ptr<::ArrowSchema>> result) {
    PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<::ArrowSchema> schema, std::move(result));
    PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(std::shared_ptr<arrow::Schema> imported,
                                      arrow::ImportSchema(schema.get()));
    return imported;
}

void CheckMapping(const FileReadDescriptor& file, const std::vector<FieldReadInfo>& expected) {
    const auto& mapping = file.FieldMapping();
    ASSERT_EQ(expected.size(), mapping.size());
    for (size_t i = 0; i < expected.size(); ++i) {
        SCOPED_TRACE(i);
        ASSERT_EQ(expected[i].source, mapping[i].source);
        ASSERT_EQ(expected[i].source_index, mapping[i].source_index);
    }
}

void CheckSelection(const FileReadDescriptor& file, Selection type,
                    const std::vector<int64_t>& positions) {
    ASSERT_OK_AND_ASSIGN(RowSelection selection, file.ReadRowSelection());
    ASSERT_EQ(type, selection.type);
    if (type == Selection::ALL || type == Selection::NONE) {
        ASSERT_FALSE(selection.bitmap.has_value());
        ASSERT_TRUE(positions.empty());
        return;
    }
    ASSERT_TRUE(selection.bitmap.has_value());
    ASSERT_EQ(static_cast<int64_t>(positions.size()), selection.bitmap->Cardinality());
    for (int64_t position : positions) {
        ASSERT_TRUE(selection.bitmap->Contains(position)) << position;
    }
}

void CheckFallback(Result<SplitReadDescriptor> result) {
    ASSERT_OK_AND_ASSIGN(SplitReadDescriptor descriptor, std::move(result));
    ASSERT_EQ(ReadType::TABLE_READ, descriptor.GetReadType());
    ASSERT_TRUE(descriptor.Files().empty());
    ASSERT_TRUE(descriptor.Partition().empty());
    ASSERT_EQ(nullptr, descriptor.GetMergeReadInfo());
    ASSERT_TRUE(descriptor.GetReadSchema().status().IsNotImplemented());
}

class SplitReadDescriptorTest : public ::testing::Test {
 protected:
    // Scan without predicates so the tests can observe file-level pruning independently.
    void LoadTable(const std::string& name, std::optional<int64_t> schema_id = std::nullopt) {
        LoadTableAtPath(GetDataDir() + "/parquet/" + name + ".db/" + name, schema_id);
    }

    void LoadTableAtPath(const std::string& path, std::optional<int64_t> schema_id) {
        path_ = path;
        ScanContextBuilder builder(path_);
        schema_json_.reset();
        if (schema_id) {
            SchemaManager schemas(std::make_shared<LocalFileSystem>(), path_);
            ASSERT_OK_AND_ASSIGN(auto schema, schemas.ReadSchema(*schema_id));
            ASSERT_OK_AND_ASSIGN(schema_json_, schema->GetJsonSchema());
            builder.SetTableSchema(*schema_json_);
        }
        ASSERT_OK_AND_ASSIGN(auto context, builder.Finish());
        ASSERT_OK_AND_ASSIGN(auto scan, TableScan::Create(std::move(context)));
        ASSERT_OK_AND_ASSIGN(auto plan, scan->CreatePlan());
        splits_.clear();
        for (const auto& split : plan->Splits()) {
            auto data_split = std::dynamic_pointer_cast<DataSplitImpl>(split);
            ASSERT_TRUE(data_split);
            ASSERT_FALSE(data_split->DataFiles().empty());
            splits_.push_back(data_split);
        }
        ASSERT_FALSE(splits_.empty());
    }

    Result<std::unique_ptr<SplitReadDescriptorBuilder>> CreateBuilder(
        ReadContextBuilder* builder) const {
        if (schema_json_) {
            builder->SetTableSchema(*schema_json_);
        }
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<ReadContext> context, builder->Finish());
        return SplitReadDescriptorBuilder::Create(std::move(context));
    }

    Result<SplitReadDescriptor> Describe(const std::shared_ptr<Split>& split,
                                         ReadContextBuilder* builder) const {
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<SplitReadDescriptorBuilder> descriptor_builder,
                               CreateBuilder(builder));
        return descriptor_builder->Build(split, capabilities_);
    }

    Result<SplitReadDescriptor> Describe(const std::shared_ptr<Split>& split) const {
        ReadContextBuilder builder(path_);
        return Describe(split, &builder);
    }

    DataSplitImpl::Builder SplitWithFiles(std::vector<std::shared_ptr<DataFileMeta>> files) const {
        const auto& split = splits_.front();
        return DataSplitImpl::Builder(split->Partition(), split->Bucket(), split->BucketPath(),
                                      std::move(files));
    }

    void LoadBitmapDvTable(size_t* masked_file_index) {
        ASSERT_NO_FATAL_FAILURE(LoadTable("pk_with_bitmap_dv"));
        ASSERT_EQ(1u, splits_.size());
        const auto& split = *splits_.front();
        const auto& deletions = split.DeletionFiles();
        ASSERT_EQ(split.DataFiles().size(), deletions.size());
        auto it = std::find_if(deletions.begin(), deletions.end(),
                               [](const auto& deletion) { return deletion.has_value(); });
        ASSERT_NE(deletions.end(), it);
        *masked_file_index = it - deletions.begin();
        ASSERT_EQ(8, split.DataFiles()[*masked_file_index]->row_count);
    }

    std::string path_;
    std::optional<std::string> schema_json_;
    std::vector<std::shared_ptr<DataSplitImpl>> splits_;
    TestFileReaderCapabilities capabilities_;
};

TEST_F(SplitReadDescriptorTest, AppendProjection) {
    ASSERT_NO_FATAL_FAILURE(LoadTable("append_with_bitmap"));
    ReadContextBuilder builder(path_);
    builder.SetReadFieldNames({"f3", "f1"});
    ASSERT_OK_AND_ASSIGN(auto descriptor, Describe(splits_.front(), &builder));
    ASSERT_EQ(ReadType::RAW_FILE, descriptor.GetReadType());
    ASSERT_EQ(nullptr, descriptor.GetMergeReadInfo());
    ASSERT_TRUE(descriptor.Partition().empty());
    ASSERT_OK_AND_ASSIGN(auto read_schema, ImportSchema(descriptor.GetReadSchema()));
    ASSERT_EQ(std::vector<std::string>({"f3", "f1"}), read_schema->field_names());
    ASSERT_OK_AND_ASSIGN(auto second_schema, ImportSchema(descriptor.GetReadSchema()));
    ASSERT_TRUE(read_schema->Equals(*second_schema, /*check_metadata=*/true));

    const auto& split = *splits_.front();
    ASSERT_EQ(split.DataFiles().size(), descriptor.Files().size());
    for (size_t i = 0; i < descriptor.Files().size(); ++i) {
        const auto& file = descriptor.Files()[i];
        const auto& meta = *split.DataFiles()[i];
        ASSERT_EQ("parquet", file.FileFormat());
        ASSERT_EQ(PathUtil::JoinPath(split.BucketPath(), meta.file_name),
                  file.FileMeta().file_path);
        ASSERT_EQ(meta.file_size, file.FileMeta().file_size);
        ASSERT_EQ(meta.row_count, file.FileMeta().row_count);
        ASSERT_EQ(meta.schema_id, file.FileMeta().schema_id);
        ASSERT_OK_AND_ASSIGN(auto schema, ImportSchema(file.GetFileReadSchema()));
        ASSERT_EQ(std::vector<std::string>({"f1", "f3"}), schema->field_names());
        CheckMapping(file, {{Source::FILE, 1}, {Source::FILE, 0}});
        ASSERT_EQ(nullptr, file.GetPushDownPredicate());
        CheckSelection(file, Selection::ALL, {});
    }
}

TEST_F(SplitReadDescriptorTest, EmptySplitAndExternalPath) {
    ASSERT_NO_FATAL_FAILURE(LoadTable("append_with_bitmap"));
    ASSERT_OK_AND_ASSIGN(auto empty, SplitWithFiles({}).Build());
    ASSERT_OK_AND_ASSIGN(auto descriptor, Describe(empty));
    ASSERT_EQ(ReadType::RAW_FILE, descriptor.GetReadType());
    ASSERT_TRUE(descriptor.Files().empty());

    auto file = std::make_shared<DataFileMeta>(*splits_.front()->DataFiles().front());
    file->external_path = PathUtil::JoinPath(path_, "external/" + file->file_name);
    ASSERT_OK_AND_ASSIGN(auto split, SplitWithFiles({file}).Build());
    ASSERT_OK_AND_ASSIGN(auto external, Describe(split));
    ASSERT_EQ(ReadType::RAW_FILE, external.GetReadType());
    ASSERT_EQ(1u, external.Files().size());
    ASSERT_EQ(*file->external_path, external.Files()[0].FileMeta().file_path);
}

TEST_F(SplitReadDescriptorTest, NullPartition) {
    ASSERT_NO_FATAL_FAILURE(LoadTable("append_with_empty_partition"));
    bool found_null = false;
    for (const auto& split : splits_) {
        ReadContextBuilder builder(path_);
        builder.SetReadFieldNames({"f0", "f2"});
        ASSERT_OK_AND_ASSIGN(auto descriptor, Describe(split, &builder));
        ASSERT_EQ(ReadType::RAW_FILE, descriptor.GetReadType());
        ASSERT_EQ(1u, descriptor.Partition().size());
        const auto& partition = descriptor.Partition()[0];
        ASSERT_EQ(0, partition.field_id);
        ASSERT_EQ(FieldType::STRING, partition.value.GetType());
        ASSERT_EQ(split->Partition().IsNullAt(0), partition.value.IsNull());
        found_null |= partition.value.IsNull();
        for (const auto& file : descriptor.Files()) {
            CheckMapping(file, {{Source::PARTITION, 0}, {Source::FILE, 0}});
            ASSERT_OK_AND_ASSIGN(auto schema, ImportSchema(file.GetFileReadSchema()));
            ASSERT_EQ(std::vector<std::string>({"f2"}), schema->field_names());
        }
    }
    ASSERT_TRUE(found_null);
}

TEST_F(SplitReadDescriptorTest, PartitionOnlyProjection) {
    ASSERT_NO_FATAL_FAILURE(LoadTable("append_table_with_alter_table"));
    for (const auto& split : splits_) {
        ReadContextBuilder builder(path_);
        builder.SetReadFieldNames({"key1", "key0"});
        ASSERT_OK_AND_ASSIGN(auto descriptor, Describe(split, &builder));
        ASSERT_EQ(ReadType::RAW_FILE, descriptor.GetReadType());
        ASSERT_OK_AND_ASSIGN(auto read_schema, ImportSchema(descriptor.GetReadSchema()));
        ASSERT_EQ(std::vector<std::string>({"key1", "key0"}), read_schema->field_names());
        ASSERT_EQ(2u, descriptor.Partition().size());
        for (int32_t i = 0; i < 2; ++i) {
            ASSERT_EQ(Literal(split->Partition().GetInt(i)), descriptor.Partition()[i].value);
        }
        ASSERT_EQ(split->DataFiles().size(), descriptor.Files().size());
        for (const auto& file : descriptor.Files()) {
            ASSERT_OK_AND_ASSIGN(auto file_schema, ImportSchema(file.GetFileReadSchema()));
            ASSERT_EQ(0, file_schema->num_fields());
            CheckMapping(file, {{Source::PARTITION, 1}, {Source::PARTITION, 0}});
            CheckSelection(file, Selection::ALL, {});
        }
    }
}

TEST_F(SplitReadDescriptorTest, MapRenamedReorderedAndMissingFieldsById) {
    ASSERT_NO_FATAL_FAILURE(LoadTable("append_table_with_alter_table"));
    bool saw_old = false;
    bool saw_new = false;
    for (const auto& split : splits_) {
        ReadContextBuilder builder(path_);
        builder.SetReadFieldNames({"e", "a", "key1", "c", "k", "key0"});
        ASSERT_OK_AND_ASSIGN(auto descriptor, Describe(split, &builder));
        ASSERT_EQ(ReadType::RAW_FILE, descriptor.GetReadType());
        ASSERT_EQ(2u, descriptor.Partition().size());
        for (int32_t i = 0; i < 2; ++i) {
            ASSERT_EQ(i, descriptor.Partition()[i].field_id);
            ASSERT_EQ(Literal(split->Partition().GetInt(i)), descriptor.Partition()[i].value);
        }
        for (const auto& file : descriptor.Files()) {
            ASSERT_OK_AND_ASSIGN(auto schema, ImportSchema(file.GetFileReadSchema()));
            if (file.FileMeta().schema_id == 0) {
                // The old 'a' was dropped. The current 'a' is the old 'd' (id 5).
                saw_old = true;
                ASSERT_EQ(std::vector<std::string>({"b", "d", "k"}), schema->field_names());
                CheckMapping(file, {{Source::NULL_VALUE, -1},
                                    {Source::FILE, 1},
                                    {Source::PARTITION, 1},
                                    {Source::FILE, 0},
                                    {Source::FILE, 2},
                                    {Source::PARTITION, 0}});
            } else {
                saw_new = true;
                ASSERT_EQ(std::vector<std::string>({"k", "c", "a", "e"}), schema->field_names());
                CheckMapping(file, {{Source::FILE, 3},
                                    {Source::FILE, 2},
                                    {Source::PARTITION, 1},
                                    {Source::FILE, 1},
                                    {Source::FILE, 0},
                                    {Source::PARTITION, 0}});
            }
        }
    }
    ASSERT_TRUE(saw_old);
    ASSERT_TRUE(saw_new);
}

TEST_F(SplitReadDescriptorTest, RenamedPredicateAndMissingColumn) {
    ASSERT_NO_FATAL_FAILURE(LoadTable("append_with_bitmap_alter_table"));
    auto predicate =
        PredicateBuilder::Equal(1, "f4", FieldType::STRING, Literal(FieldType::STRING, "Alice", 5));
    bool saw_old = false;
    bool saw_new = false;
    for (const auto& split : splits_) {
        ReadContextBuilder builder(path_);
        builder.SetReadFieldNames({"f3", "f4"}).EnablePredicateFilter(true).SetPredicate(predicate);
        ASSERT_OK_AND_ASSIGN(auto descriptor, Describe(split, &builder));
        ASSERT_EQ(ReadType::RAW_FILE, descriptor.GetReadType());
        // Both projections use the same predicate and bitmap, even when f4 was named f0.
        ReadContextBuilder unprojected(path_);
        unprojected.SetReadFieldNames({"f3"}).SetPredicate(predicate);
        ASSERT_OK_AND_ASSIGN(auto pruned, Describe(split, &unprojected));
        ASSERT_EQ(ReadType::RAW_FILE, pruned.GetReadType());
        ASSERT_EQ(descriptor.Files().size(), pruned.Files().size());
        for (size_t i = 0; i < descriptor.Files().size(); ++i) {
            const auto& file = descriptor.Files()[i];
            const auto& projected_file = pruned.Files()[i];
            ASSERT_EQ(file.FileMeta().file_name, projected_file.FileMeta().file_name);
            ASSERT_OK_AND_ASSIGN(auto projected, ImportSchema(projected_file.GetFileReadSchema()));
            ASSERT_EQ(std::vector<std::string>({"f3"}), projected->field_names());
            const auto* leaf = dynamic_cast<const LeafPredicate*>(file.GetPushDownPredicate());
            ASSERT_NE(nullptr, leaf);
            ASSERT_NE(nullptr, projected_file.GetPushDownPredicate());
            ASSERT_EQ(*leaf, *projected_file.GetPushDownPredicate());
            ASSERT_OK_AND_ASSIGN(auto schema, ImportSchema(projected_file.GetFileSchema()));
            ASSERT_EQ(schema->GetFieldIndex(leaf->FieldName()), leaf->FieldIndex());
            if (file.FileMeta().schema_id == 0) {
                saw_old = true;
                ASSERT_EQ("f0", leaf->FieldName());
                ASSERT_EQ(0, leaf->FieldIndex());
                CheckSelection(file, Selection::INCLUDE, {0, 7});
                CheckSelection(projected_file, Selection::INCLUDE, {0, 7});
            } else {
                saw_new = true;
                ASSERT_EQ("f4", leaf->FieldName());
                ASSERT_EQ(1, leaf->FieldIndex());
                CheckSelection(file, Selection::INCLUDE, {0});
                CheckSelection(projected_file, Selection::INCLUDE, {0});
            }
        }

        ReadContextBuilder missing(path_);
        missing.SetReadFieldNames({"f5"}).SetPredicate(
            PredicateBuilder::IsNull(3, "f5", FieldType::INT));
        ASSERT_OK_AND_ASSIGN(auto projected, Describe(split, &missing));
        ASSERT_EQ(ReadType::RAW_FILE, projected.GetReadType());
        for (const auto& file : projected.Files()) {
            if (file.FileMeta().schema_id == 0) {
                CheckMapping(file, {{Source::NULL_VALUE, -1}});
                ASSERT_EQ(nullptr, file.GetPushDownPredicate());
                CheckSelection(file, Selection::ALL, {});
            }
        }
    }
    ASSERT_TRUE(saw_old);
    ASSERT_TRUE(saw_new);
}

TEST_F(SplitReadDescriptorTest, CastRequiresTableReadOnlyWhenProjected) {
    ASSERT_NO_FATAL_FAILURE(LoadTable("append_with_bitmap_alter_table"));
    bool checked_cast = false;
    for (const auto& split : splits_) {
        for (const auto& file : split->DataFiles()) {
            if (file->schema_id == 0) {
                // f1 changed from INT to BIGINT.
                ReadContextBuilder builder(path_);
                builder.SetReadFieldNames({"f1"});
                CheckFallback(Describe(split, &builder));
                checked_cast = true;
                break;
            }
        }
    }
    ASSERT_TRUE(checked_cast);
}

TEST_F(SplitReadDescriptorTest, PrimaryKeyRawWithoutDeletionVector) {
    ASSERT_NO_FATAL_FAILURE(LoadTable("pk_table_scan_and_read_first_row"));
    ReadContextBuilder builder(path_);
    builder.SetReadFieldNames({"f3"});
    ASSERT_OK_AND_ASSIGN(auto descriptor_builder, CreateBuilder(&builder));
    for (const auto& split : splits_) {
        ASSERT_TRUE(split->RawConvertible());
        ASSERT_TRUE(split->DeletionFiles().empty());
        ASSERT_OK_AND_ASSIGN(auto descriptor,
                             descriptor_builder->Build(split, FileReaderCapabilities{}));
        ASSERT_EQ(ReadType::RAW_FILE, descriptor.GetReadType());
        ASSERT_EQ(nullptr, descriptor.GetMergeReadInfo());
        ASSERT_EQ(split->DataFiles().size(), descriptor.Files().size());
        for (const auto& file : descriptor.Files()) {
            ASSERT_OK_AND_ASSIGN(auto schema, ImportSchema(file.GetFileReadSchema()));
            ASSERT_EQ(std::vector<std::string>({"f3"}), schema->field_names());
            CheckMapping(file, {{Source::FILE, 0}});
            CheckSelection(file, Selection::ALL, {});
        }
    }
}

TEST_F(SplitReadDescriptorTest, MergeSchemaAndCapabilities) {
    // All files in snapshot 3 were written before the primary key columns were renamed.
    ASSERT_NO_FATAL_FAILURE(LoadTable("pk_table_with_mor", /*schema_id=*/0));
    auto it = std::find_if(splits_.begin(), splits_.end(),
                           [](const auto& split) { return !split->RawConvertible(); });
    ASSERT_NE(splits_.end(), it);
    const auto& split = *it;
    capabilities_.accepted_engine = MergeEngine::DEDUPLICATE;
    ReadContextBuilder builder(path_);
    builder.SetReadFieldNames({"v0", "k1", "s1", "p1"})
        .AddOption(Options::SEQUENCE_FIELD_SORT_ORDER, "descending");
    ASSERT_OK_AND_ASSIGN(auto descriptor_builder, CreateBuilder(&builder));
    CheckFallback(descriptor_builder->Build(split, FileReaderCapabilities{}));
    ASSERT_OK_AND_ASSIGN(auto descriptor, descriptor_builder->Build(split, capabilities_));
    ASSERT_EQ(ReadType::MERGE_FILE, descriptor.GetReadType());
    const auto* merge = descriptor.GetMergeReadInfo();
    ASSERT_NE(nullptr, merge);
    const auto& spec = merge->merge_spec;
    ASSERT_EQ(MergeEngine::DEDUPLICATE, spec.GetMergeEngine());
    ASSERT_FALSE(spec.IgnoreDelete());
    ASSERT_FALSE(spec.UseLookupMerge());
    ASSERT_FALSE(spec.HasDeletionVector());
    ASSERT_EQ(SortOrder::DESCENDING, spec.GetSequenceFieldSortOrder());
    ASSERT_OK_AND_ASSIGN(auto keys, ImportSchema(spec.GetPrimaryKeySchema()));
    ASSERT_EQ(std::vector<std::string>({"k0", "k1"}), keys->field_names());
    ASSERT_OK_AND_ASSIGN(auto sequences, ImportSchema(spec.GetSequenceFieldSchema()));
    ASSERT_EQ(std::vector<std::string>({"s0", "s1"}), sequences->field_names());

    ASSERT_OK_AND_ASSIGN(auto schema, ImportSchema(descriptor.GetReadSchema()));
    ASSERT_EQ(std::vector<std::string>(
                  {"v0", "k1", "s1", "p1", "k0", "s0", "_SEQUENCE_NUMBER", "_VALUE_KIND"}),
              schema->field_names());
    ASSERT_OK_AND_ASSIGN(auto fields, DataField::ConvertArrowSchemaToDataFields(schema));
    ASSERT_EQ(SpecialFields::SequenceNumber(), fields[6]);
    ASSERT_EQ(SpecialFields::ValueKind(), fields[7]);
    for (const auto& file : descriptor.Files()) {
        ASSERT_OK_AND_ASSIGN(auto physical, ImportSchema(file.GetFileReadSchema()));
        ASSERT_EQ(std::vector<std::string>(
                      {"_SEQUENCE_NUMBER", "_VALUE_KIND", "k0", "k1", "s0", "s1", "v0"}),
                  physical->field_names());
        CheckMapping(file, {{Source::FILE, 6},
                            {Source::FILE, 3},
                            {Source::FILE, 5},
                            {Source::PARTITION, 1},
                            {Source::FILE, 2},
                            {Source::FILE, 4},
                            {Source::FILE, 0},
                            {Source::FILE, 1}});
    }
}

TEST_F(SplitReadDescriptorTest, ForceLookupWithoutDeletionVector) {
    ASSERT_NO_FATAL_FAILURE(LoadTable("pk_table_with_mor", /*schema_id=*/0));
    std::vector<std::shared_ptr<DataFileMeta>> files;
    for (int32_t level : {0, 1, 2}) {
        auto file = std::make_shared<DataFileMeta>(*splits_.front()->DataFiles().front());
        file->file_name = "level-" + std::to_string(level) + ".parquet";
        file->level = level;
        files.push_back(std::move(file));
    }
    ASSERT_OK_AND_ASSIGN(auto split,
                         SplitWithFiles(std::move(files)).RawConvertible(false).Build());
    ReadContextBuilder builder(path_);
    builder.AddOption(Options::FORCE_LOOKUP, "true");
    ASSERT_OK_AND_ASSIGN(auto descriptor_builder, CreateBuilder(&builder));
    capabilities_.accepted_engine = MergeEngine::DEDUPLICATE;
    CheckFallback(descriptor_builder->Build(split, capabilities_));

    capabilities_.supports_lookup_merge = true;
    ASSERT_OK_AND_ASSIGN(auto descriptor, descriptor_builder->Build(split, capabilities_));
    ASSERT_EQ(ReadType::MERGE_FILE, descriptor.GetReadType());
    ASSERT_NE(nullptr, descriptor.GetMergeReadInfo());
    const auto& spec = descriptor.GetMergeReadInfo()->merge_spec;
    ASSERT_TRUE(spec.UseLookupMerge());
    ASSERT_FALSE(spec.HasDeletionVector());
    ASSERT_EQ(3u, descriptor.Files().size());
    for (int32_t level : {0, 1, 2}) {
        ASSERT_EQ(level, descriptor.Files()[level].FileMeta().level);
    }
}

TEST_F(SplitReadDescriptorTest, PartialUpdateSequenceGroup) {
    ASSERT_NO_FATAL_FAILURE(LoadTable("pk_table_partial_update"));
    capabilities_.accepted_engine = MergeEngine::PARTIAL_UPDATE;
    ReadContextBuilder builder(path_);
    builder.SetReadFieldNames({"v2", "_VALUE_KIND"}).AddOption("fields.v0.sequence-group", "v2");
    ASSERT_OK_AND_ASSIGN(auto descriptor, Describe(splits_.front(), &builder));
    ASSERT_EQ(ReadType::MERGE_FILE, descriptor.GetReadType());
    const auto* merge = descriptor.GetMergeReadInfo();
    ASSERT_NE(nullptr, merge);
    ASSERT_EQ(MergeEngine::PARTIAL_UPDATE, merge->merge_spec.GetMergeEngine());
    ASSERT_TRUE(merge->merge_spec.IgnoreDelete());
    ASSERT_OK_AND_ASSIGN(auto sequence, ImportSchema(merge->merge_spec.GetSequenceFieldSchema()));
    ASSERT_EQ(0, sequence->num_fields());
    ASSERT_OK_AND_ASSIGN(auto schema, ImportSchema(descriptor.GetReadSchema()));
    ASSERT_EQ(std::vector<std::string>({"v2", "_VALUE_KIND", "k0", "k1", "v0", "_SEQUENCE_NUMBER"}),
              schema->field_names());
}

TEST_F(SplitReadDescriptorTest, MergeEngineOptIn) {
    ASSERT_NO_FATAL_FAILURE(LoadTable("pk_table_partial_update"));
    for (auto engine : {MergeEngine::FIRST_ROW, MergeEngine::AGGREGATE}) {
        const std::string name = engine == MergeEngine::FIRST_ROW ? "first-row" : "aggregation";
        SCOPED_TRACE(name);
        ReadContextBuilder rejected(path_);
        rejected.AddOption(Options::MERGE_ENGINE, name);
        capabilities_.accepted_engine = MergeEngine::DEDUPLICATE;
        CheckFallback(Describe(splits_.front(), &rejected));
        capabilities_.accepted_engine = engine;
        ReadContextBuilder accepted(path_);
        accepted.AddOption(Options::MERGE_ENGINE, name);
        ASSERT_OK_AND_ASSIGN(auto descriptor, Describe(splits_.front(), &accepted));
        ASSERT_EQ(ReadType::MERGE_FILE, descriptor.GetReadType());
        ASSERT_NE(nullptr, descriptor.GetMergeReadInfo());
        ASSERT_EQ(engine, descriptor.GetMergeReadInfo()->merge_spec.GetMergeEngine());
        ASSERT_FALSE(descriptor.GetMergeReadInfo()->merge_spec.UseLookupMerge());
    }
}

TEST_F(SplitReadDescriptorTest, SectionsAndPredicatePushDown) {
    ASSERT_NO_FATAL_FAILURE(LoadTable("pk_table_with_mor", /*schema_id=*/0));
    capabilities_.accepted_engine = MergeEngine::DEDUPLICATE;
    auto pool = GetDefaultPool();
    auto make_file = [&](const std::string& name, int32_t low, int32_t high) {
        auto file = std::make_shared<DataFileMeta>(*splits_.front()->DataFiles().front());
        file->file_name = name;
        file->min_key = BinaryRowGenerator::GenerateRow({low, 0}, pool.get());
        file->max_key = BinaryRowGenerator::GenerateRow({high, 0}, pool.get());
        return file;
    };
    auto a = make_file("a.parquet", 1, 3);
    auto b = make_file("b.parquet", 2, 8);
    auto c = make_file("c.parquet", 6, 9);
    auto d = make_file("d.parquet", 20, 30);
    auto key = PredicateBuilder::GreaterThan(0, "k0", FieldType::INT, Literal(2));
    auto value = PredicateBuilder::GreaterThan(6, "v0", FieldType::DOUBLE, Literal(100.0));
    ASSERT_OK_AND_ASSIGN(auto predicate, PredicateBuilder::And({key, value}));

    // Both sections share a schema. Populate the projection cache in both orders.
    for (bool single_run_first : {false, true}) {
        SCOPED_TRACE(single_run_first);
        std::vector<std::shared_ptr<DataFileMeta>> files = {c, d, a, b};
        if (single_run_first) {
            std::swap(files[0], files[1]);
        }
        ASSERT_OK_AND_ASSIGN(auto split,
                             SplitWithFiles(std::move(files)).RawConvertible(false).Build());
        ReadContextBuilder builder(path_);
        builder.SetReadFieldNames({"v0"}).SetPredicate(predicate);
        ASSERT_OK_AND_ASSIGN(auto descriptor, Describe(split, &builder));
        const auto* merge = descriptor.GetMergeReadInfo();
        ASSERT_NE(nullptr, merge);
        ASSERT_EQ(2u, merge->sections.size());
        ASSERT_EQ(4u, descriptor.Files().size());
        ASSERT_EQ(2u, merge->sections[0].sorted_runs.size());
        ASSERT_EQ(1u, merge->sections[1].sorted_runs.size());
        // Expected runs for files = {c, d, a, b} when single_run_first is false:
        // Section 0
        //   SortedRun [a, c] -> file_indices = {2, 0}
        //   SortedRun [b]    -> file_indices = {3}
        // Section 1
        //   SortedRun [d]    -> file_indices = {1}
        // When single_run_first is true, only the indices of c and d swap.
        const size_t d_index = single_run_first ? 0 : 1;
        const size_t c_index = single_run_first ? 1 : 0;
        std::vector<std::vector<size_t>> runs;
        for (const auto& run : merge->sections[0].sorted_runs) {
            runs.push_back(run.file_indices);
        }
        std::sort(runs.begin(), runs.end());
        ASSERT_EQ(std::vector<std::vector<size_t>>({{2, c_index}, {3}}), runs);
        ASSERT_EQ(std::vector<size_t>({d_index}), merge->sections[1].sorted_runs[0].file_indices);

        for (size_t i = 0; i < descriptor.Files().size(); ++i) {
            const auto& file = descriptor.Files()[i];
            ASSERT_EQ(split->DataFiles()[i]->file_name, file.FileMeta().file_name);
            ASSERT_OK_AND_ASSIGN(auto schema, ImportSchema(file.GetFileSchema()));
            auto expected = PredicateBuilder::GreaterThan(schema->GetFieldIndex("k0"), "k0",
                                                          FieldType::INT, Literal(2));
            if (i == d_index) {
                auto value_filter = PredicateBuilder::GreaterThan(
                    schema->GetFieldIndex("v0"), "v0", FieldType::DOUBLE, Literal(100.0));
                ASSERT_OK_AND_ASSIGN(expected, PredicateBuilder::And({expected, value_filter}));
            }
            ASSERT_NE(nullptr, file.GetPushDownPredicate());
            ASSERT_EQ(*expected, *file.GetPushDownPredicate());
        }
        ReadContextBuilder value_only(path_);
        value_only.SetPredicate(value);
        ASSERT_OK_AND_ASSIGN(auto filtered, Describe(split, &value_only));
        ASSERT_EQ(4u, filtered.Files().size());
        for (size_t i = 0; i < filtered.Files().size(); ++i) {
            ASSERT_EQ(i == d_index, filtered.Files()[i].GetPushDownPredicate() != nullptr);
        }
    }
}

TEST_F(SplitReadDescriptorTest, EmbeddedAndExternalBitmap) {
    for (const std::string table : {"append_with_bitmap", "append_with_bitmap_no_embedding"}) {
        SCOPED_TRACE(table);
        ASSERT_NO_FATAL_FAILURE(LoadTable(table));
        const auto& split = splits_.front();
        ASSERT_EQ(1u, split->DataFiles().size());
        ASSERT_EQ(table == "append_with_bitmap", split->DataFiles()[0]->embedded_index != nullptr);
        for (bool filter : {false, true}) {
            for (bool enabled : {false, true}) {
                auto fs = std::make_shared<CountingReaderFileSystem>(".index");
                ReadContextBuilder builder(path_);
                builder.WithFileSystem(fs)
                    .SetReadFieldNames({"f3"})
                    .SetPredicate(PredicateBuilder::Equal(77, "f2", FieldType::INT, Literal(1)))
                    .EnablePredicateFilter(filter)
                    .AddOption(Options::FILE_INDEX_READ_ENABLED, enabled ? "true" : "false");
                ASSERT_OK_AND_ASSIGN(auto descriptor, Describe(split, &builder));
                ASSERT_EQ(0u, fs->counts->opens.load());
                ASSERT_EQ(ReadType::RAW_FILE, descriptor.GetReadType());
                ASSERT_EQ(1u, descriptor.Files().size());
                const auto& file = descriptor.Files()[0];
                ASSERT_OK_AND_ASSIGN(auto schema, ImportSchema(file.GetFileSchema()));
                ASSERT_EQ(std::vector<std::string>({"f0", "f1", "f2", "f3"}),
                          schema->field_names());
                ASSERT_NE(nullptr, file.GetPushDownPredicate());
                ASSERT_EQ(*PredicateBuilder::Equal(2, "f2", FieldType::INT, Literal(1)),
                          *file.GetPushDownPredicate());
                ASSERT_OK_AND_ASSIGN(auto logical, ImportSchema(descriptor.GetReadSchema()));
                ASSERT_OK_AND_ASSIGN(auto physical, ImportSchema(file.GetFileReadSchema()));
                if (filter) {
                    ASSERT_EQ(std::vector<std::string>({"f3", "f2"}), logical->field_names());
                    ASSERT_EQ(std::vector<std::string>({"f2", "f3"}), physical->field_names());
                    CheckMapping(file, {{Source::FILE, 1}, {Source::FILE, 0}});
                } else {
                    ASSERT_EQ(std::vector<std::string>({"f3"}), logical->field_names());
                    ASSERT_EQ(std::vector<std::string>({"f3"}), physical->field_names());
                    CheckMapping(file, {{Source::FILE, 0}});
                }
                // The index can select rows on f2 even when the external reader only reads f3.
                if (enabled) {
                    CheckSelection(file, Selection::INCLUDE, {0, 1, 4, 5});
                } else {
                    CheckSelection(file, Selection::ALL, {});
                }
                ASSERT_EQ(enabled && table == "append_with_bitmap_no_embedding",
                          fs->counts->opens.load() > 0);
            }
        }
    }
}

TEST_F(SplitReadDescriptorTest, PartiallyProjectedPredicate) {
    ASSERT_NO_FATAL_FAILURE(LoadTable("append_with_bitmap"));
    auto f1 = PredicateBuilder::Equal(1, "f1", FieldType::INT, Literal(20));
    auto f2 = PredicateBuilder::Equal(2, "f2", FieldType::INT, Literal(1));
    for (bool use_or : {false, true}) {
        SCOPED_TRACE(use_or);
        ASSERT_OK_AND_ASSIGN(auto predicate, use_or ? PredicateBuilder::Or({f1, f2})
                                                    : PredicateBuilder::And({f1, f2}));
        ReadContextBuilder builder(path_);
        builder.SetReadFieldNames({"f3", "f2"}).SetPredicate(predicate);
        ASSERT_OK_AND_ASSIGN(auto descriptor, Describe(splits_.front(), &builder));
        ASSERT_EQ(ReadType::RAW_FILE, descriptor.GetReadType());
        ASSERT_EQ(1u, descriptor.Files().size());
        const auto& file = descriptor.Files().front();
        ASSERT_OK_AND_ASSIGN(auto logical, ImportSchema(descriptor.GetReadSchema()));
        ASSERT_EQ(std::vector<std::string>({"f3", "f2"}), logical->field_names());
        ASSERT_OK_AND_ASSIGN(auto physical, ImportSchema(file.GetFileReadSchema()));
        ASSERT_EQ(std::vector<std::string>({"f2", "f3"}), physical->field_names());
        CheckMapping(file, {{Source::FILE, 1}, {Source::FILE, 0}});
        // Both columns exist in the file, so the format can prune with the entire AND or OR.
        ASSERT_NE(nullptr, file.GetPushDownPredicate());
        ASSERT_EQ(*predicate, *file.GetPushDownPredicate());
        if (use_or) {
            CheckSelection(file, Selection::INCLUDE, {0, 1, 4, 5, 6, 7});
        } else {
            CheckSelection(file, Selection::INCLUDE, {4});
        }
    }
}

TEST_F(SplitReadDescriptorTest, SameSchemaFilesUseTheirOwnIndex) {
    ASSERT_NO_FATAL_FAILURE(LoadTable("append_with_bitmap"));
    const auto& indexed = splits_.front()->DataFiles().front();
    ASSERT_TRUE(indexed->embedded_index);
    auto unindexed = std::make_shared<DataFileMeta>(*indexed);
    unindexed->file_name = "unindexed.parquet";
    unindexed->embedded_index.reset();
    unindexed->extra_files.clear();
    ASSERT_OK_AND_ASSIGN(auto split, SplitWithFiles({indexed, unindexed}).Build());
    ReadContextBuilder builder(path_);
    builder.SetPredicate(PredicateBuilder::Equal(2, "f2", FieldType::INT, Literal(1)));
    ASSERT_OK_AND_ASSIGN(auto descriptor, Describe(split, &builder));
    ASSERT_EQ(2u, descriptor.Files().size());
    CheckSelection(descriptor.Files()[0], Selection::INCLUDE, {0, 1, 4, 5});
    CheckSelection(descriptor.Files()[1], Selection::ALL, {});
}

TEST_F(SplitReadDescriptorTest, BitmapAndDeletionVector) {
    size_t masked_index = 0;
    ASSERT_NO_FATAL_FAILURE(LoadBitmapDvTable(&masked_index));
    const auto& split = splits_.front();
    // The bitmap for Alice contains positions 0 and 7. The DV removes Alice at 0 and Lucy at 4.
    ASSERT_OK_AND_ASSIGN(auto raw, Describe(split));
    ASSERT_EQ(ReadType::RAW_FILE, raw.GetReadType());
    ASSERT_EQ(split->DataFiles().size(), raw.Files().size());
    for (size_t i = 0; i < raw.Files().size(); ++i) {
        if (i == masked_index) {
            CheckSelection(raw.Files()[i], Selection::EXCLUDE, {0, 4});
        } else {
            CheckSelection(raw.Files()[i], Selection::ALL, {});
        }
    }

    ReadContextBuilder lucy(path_);
    lucy.SetPredicate(
        PredicateBuilder::Equal(1, "f0", FieldType::STRING, Literal(FieldType::STRING, "Lucy", 4)));
    ASSERT_OK_AND_ASSIGN(auto deleted, Describe(split, &lucy));
    ASSERT_EQ(split->DataFiles().size(), deleted.Files().size());
    CheckSelection(deleted.Files()[masked_index], Selection::NONE, {});
}

TEST_F(SplitReadDescriptorTest, SequenceNumberAloneSkipsFileIndex) {
    size_t masked_index = 0;
    ASSERT_NO_FATAL_FAILURE(LoadBitmapDvTable(&masked_index));
    auto fs = std::make_shared<CountingReaderFileSystem>(".parquet.index");
    ReadContextBuilder builder(path_);
    builder.WithFileSystem(fs)
        .AddOption(Options::KEY_VALUE_SEQUENCE_NUMBER_ENABLED, "true")
        .SetReadFieldNames({"f3"})
        .SetPredicate(PredicateBuilder::IsNotNull(5, "_SEQUENCE_NUMBER", FieldType::BIGINT));
    ASSERT_OK_AND_ASSIGN(auto descriptor, Describe(splits_.front(), &builder));
    ASSERT_EQ(ReadType::RAW_FILE, descriptor.GetReadType());
    ASSERT_LT(masked_index, descriptor.Files().size());
    const auto& file = descriptor.Files()[masked_index];
    ASSERT_NE(nullptr, file.GetPushDownPredicate());
    ASSERT_EQ(*PredicateBuilder::IsNotNull(0, "_SEQUENCE_NUMBER", FieldType::BIGINT),
              *file.GetPushDownPredicate());
    CheckSelection(file, Selection::EXCLUDE, {0, 4});
    ASSERT_EQ(0u, fs->counts->opens.load());
}

TEST_F(SplitReadDescriptorTest, UnprojectedSequenceNumberAndIndexedColumn) {
    size_t masked_index = 0;
    ASSERT_NO_FATAL_FAILURE(LoadBitmapDvTable(&masked_index));
    for (bool use_or : {false, true}) {
        SCOPED_TRACE(use_or);
        auto make_predicate = [use_or](int32_t sequence_idx, int32_t name_idx) {
            auto sequence = PredicateBuilder::GreaterThan(sequence_idx, "_SEQUENCE_NUMBER",
                                                          FieldType::BIGINT, Literal(int64_t{1}));
            auto alice = PredicateBuilder::Equal(name_idx, "f0", FieldType::STRING,
                                                 Literal(FieldType::STRING, "Alice", 5));
            return use_or ? PredicateBuilder::Or({sequence, alice})
                          : PredicateBuilder::And({sequence, alice});
        };
        ASSERT_OK_AND_ASSIGN(auto predicate, make_predicate(5, 1));
        auto fs = std::make_shared<CountingReaderFileSystem>(".parquet.index");
        ReadContextBuilder builder(path_);
        builder.WithFileSystem(fs)
            .AddOption(Options::KEY_VALUE_SEQUENCE_NUMBER_ENABLED, "true")
            .SetReadFieldNames({"f3"})
            .SetPredicate(predicate);
        ASSERT_OK_AND_ASSIGN(auto descriptor, Describe(splits_.front(), &builder));
        ASSERT_EQ(ReadType::RAW_FILE, descriptor.GetReadType());
        ASSERT_LT(masked_index, descriptor.Files().size());
        const auto& file = descriptor.Files()[masked_index];
        ASSERT_OK_AND_ASSIGN(auto projected, ImportSchema(file.GetFileReadSchema()));
        ASSERT_EQ(std::vector<std::string>({"f3"}), projected->field_names());
        ASSERT_OK_AND_ASSIGN(auto schema, ImportSchema(file.GetFileSchema()));
        ASSERT_EQ(0, schema->GetFieldIndex("_SEQUENCE_NUMBER"));
        ASSERT_EQ(3, schema->GetFieldIndex("f0"));
        ASSERT_OK_AND_ASSIGN(auto expected, make_predicate(0, 3));
        ASSERT_NE(nullptr, file.GetPushDownPredicate());
        ASSERT_EQ(*expected, *file.GetPushDownPredicate());
        // The file index has no sequence column. Only AND can use the f0 bitmap before the DV.
        if (use_or) {
            CheckSelection(file, Selection::EXCLUDE, {0, 4});
            ASSERT_EQ(0u, fs->counts->opens.load());
        } else {
            CheckSelection(file, Selection::INCLUDE, {7});
            ASSERT_GT(fs->counts->opens.load(), 0u);
        }
    }
}

TEST_F(SplitReadDescriptorTest, LazySelectionAfterReleasingBuilderAndSplit) {
    size_t masked_index = 0;
    ASSERT_NO_FATAL_FAILURE(LoadBitmapDvTable(&masked_index));
    auto fs = std::make_shared<CountingReaderFileSystem>(
        splits_.front()->DeletionFiles()[masked_index]->path);
    ReadContextBuilder alice(path_);
    alice.WithFileSystem(fs).SetPredicate(PredicateBuilder::Equal(
        1, "f0", FieldType::STRING, Literal(FieldType::STRING, "Alice", 5)));
    ASSERT_OK_AND_ASSIGN(auto builder, CreateBuilder(&alice));
    ASSERT_OK_AND_ASSIGN(auto descriptor, builder->Build(splits_.front(), capabilities_));
    ASSERT_EQ(0u, fs->counts->opens.load());
    ASSERT_LT(masked_index, descriptor.Files().size());
    builder.reset();
    splits_.clear();
    auto moved = std::move(descriptor);
    CheckSelection(moved.Files()[masked_index], Selection::INCLUDE, {7});
    ASSERT_GT(fs->counts->opens.load(), 0u);
}

TEST_F(SplitReadDescriptorTest, MergeWithDeletionVector) {
    size_t masked_index = 0;
    ASSERT_NO_FATAL_FAILURE(LoadBitmapDvTable(&masked_index));
    const auto& raw = *splits_.front();
    // Legacy raw-convertible files can lack the embedded delete count.
    auto file = std::make_shared<DataFileMeta>(*raw.DataFiles()[masked_index]);
    file->delete_row_count = std::nullopt;
    ASSERT_OK_AND_ASSIGN(auto split, SplitWithFiles({file})
                                         .RawConvertible(true)
                                         .WithDataDeletionFiles({raw.DeletionFiles()[masked_index]})
                                         .Build());
    capabilities_.accepted_engine = MergeEngine::DEDUPLICATE;
    CheckFallback(Describe(split));
    capabilities_.supports_lookup_merge = true;
    ASSERT_OK_AND_ASSIGN(auto descriptor, Describe(split));
    ASSERT_EQ(ReadType::MERGE_FILE, descriptor.GetReadType());
    ASSERT_NE(nullptr, descriptor.GetMergeReadInfo());
    ASSERT_TRUE(descriptor.GetMergeReadInfo()->merge_spec.UseLookupMerge());
    ASSERT_TRUE(descriptor.GetMergeReadInfo()->merge_spec.HasDeletionVector());
    ASSERT_EQ(1u, descriptor.Files().size());
    CheckSelection(descriptor.Files()[0], Selection::EXCLUDE, {0, 4});
}

TEST_F(SplitReadDescriptorTest, ReuseBuilderAcrossRawMergeAndFallback) {
    size_t masked_index = 0;
    ASSERT_NO_FATAL_FAILURE(LoadBitmapDvTable(&masked_index));
    const auto& raw = splits_.front();
    auto file = std::make_shared<DataFileMeta>(*raw->DataFiles()[masked_index]);
    file->delete_row_count.reset();
    ASSERT_OK_AND_ASSIGN(auto merge,
                         SplitWithFiles({file})
                             .RawConvertible(true)
                             .WithDataDeletionFiles({raw->DeletionFiles()[masked_index]})
                             .Build());
    ReadContextBuilder builder(path_);
    builder.SetReadFieldNames({"f0"}).SetPredicate(
        PredicateBuilder::GreaterThan(0, "key", FieldType::INT, Literal(2)));
    ASSERT_OK_AND_ASSIGN(auto descriptor_builder, CreateBuilder(&builder));
    capabilities_.accepted_engine = MergeEngine::DEDUPLICATE;
    capabilities_.supports_lookup_merge = true;
    // The merge needs the key in its projection. Both paths can push down the same predicate.
    for (int i = 0; i < 2; ++i) {
        ASSERT_OK_AND_ASSIGN(auto direct, descriptor_builder->Build(raw, capabilities_));
        ASSERT_EQ(ReadType::RAW_FILE, direct.GetReadType());
        ASSERT_LT(masked_index, direct.Files().size());
        ASSERT_OK_AND_ASSIGN(auto raw_schema,
                             ImportSchema(direct.Files()[masked_index].GetFileReadSchema()));
        ASSERT_EQ(std::vector<std::string>({"f0"}), raw_schema->field_names());
        CheckMapping(direct.Files()[masked_index], {{Source::FILE, 0}});
        const auto* key_filter = direct.Files()[masked_index].GetPushDownPredicate();
        ASSERT_NE(nullptr, key_filter);
        ASSERT_EQ(*PredicateBuilder::GreaterThan(2, "key", FieldType::INT, Literal(2)),
                  *key_filter);

        CheckFallback(descriptor_builder->Build(merge, FileReaderCapabilities{}));
        ASSERT_OK_AND_ASSIGN(auto merged, descriptor_builder->Build(merge, capabilities_));
        ASSERT_EQ(ReadType::MERGE_FILE, merged.GetReadType());
        ASSERT_EQ(1u, merged.Files().size());
        ASSERT_OK_AND_ASSIGN(auto merge_schema,
                             ImportSchema(merged.Files()[0].GetFileReadSchema()));
        ASSERT_EQ(std::vector<std::string>({"_SEQUENCE_NUMBER", "_VALUE_KIND", "key", "f0"}),
                  merge_schema->field_names());
        CheckMapping(merged.Files()[0],
                     {{Source::FILE, 3}, {Source::FILE, 2}, {Source::FILE, 0}, {Source::FILE, 1}});
        ASSERT_NE(nullptr, merged.Files()[0].GetPushDownPredicate());
        ASSERT_EQ(*key_filter, *merged.Files()[0].GetPushDownPredicate());
    }
}

TEST_F(SplitReadDescriptorTest, ConcurrentBuildDuringSchemaRead) {
    ASSERT_NO_FATAL_FAILURE(LoadTable("append_with_bitmap_alter_table"));
    std::map<int64_t, std::shared_ptr<DataFileMeta>> files;
    for (const auto& split : splits_) {
        for (const auto& file : split->DataFiles()) {
            files.emplace(file->schema_id, file);
        }
    }
    ASSERT_TRUE(files.count(0));
    ASSERT_TRUE(files.count(1));
    ASSERT_OK_AND_ASSIGN(auto historical, SplitWithFiles({files.at(0)}).Build());
    ASSERT_OK_AND_ASSIGN(auto current, SplitWithFiles({files.at(1)}).Build());
    auto fs = std::make_shared<BlockingFileSystem>(std::make_shared<LocalFileSystem>());
    ReadContextBuilder builder(path_);
    builder.WithFileSystem(fs).SetReadFieldNames({"f5"});
    ASSERT_OK_AND_ASSIGN(auto descriptor_builder, CreateBuilder(&builder));
    const auto& shared_builder = *descriptor_builder;

    // A blocked schema read must not prevent another projection from being built.
    auto gate = fs->BlockNext(BlockingFileSystem::Operation::OPEN, "");
    auto blocked = std::async(std::launch::async,
                              [&] { return shared_builder.Build(historical, capabilities_); });
    std::future<Result<SplitReadDescriptor>> concurrent;
    ScopeGuard release([&] { gate->Release(); });
    ASSERT_TRUE(gate->WaitForArrival());
    concurrent = std::async(std::launch::async,
                            [&] { return shared_builder.Build(current, capabilities_); });
    ASSERT_EQ(std::future_status::ready, concurrent.wait_for(std::chrono::seconds(5)));
    gate->Release();
    release.Release();

    ASSERT_OK_AND_ASSIGN(auto old_descriptor, blocked.get());
    ASSERT_OK_AND_ASSIGN(auto new_descriptor, concurrent.get());
    ASSERT_EQ(1u, old_descriptor.Files().size());
    ASSERT_EQ(1u, new_descriptor.Files().size());
    CheckMapping(old_descriptor.Files()[0], {{Source::NULL_VALUE, -1}});
    CheckMapping(new_descriptor.Files()[0], {{Source::FILE, 0}});
}

TEST_F(SplitReadDescriptorTest, ConcurrentBuildWithDifferentCapabilities) {
    ASSERT_NO_FATAL_FAILURE(LoadTable("pk_table_partial_update"));
    const auto& split = splits_.front();
    ASSERT_EQ(2u, split->DataFiles().size());
    ReadContextBuilder builder(path_);
    ASSERT_OK_AND_ASSIGN(auto descriptor_builder, CreateBuilder(&builder));
    capabilities_.accepted_engine = MergeEngine::PARTIAL_UPDATE;
    auto rejected = capabilities_;
    rejected.rejected_file = split->DataFiles()[1]->file_name;

    std::vector<std::future<Result<SplitReadDescriptor>>> builds;
    std::promise<void> start;
    auto ready = start.get_future().share();
    for (int i = 0; i < 8; ++i) {
        builds.push_back(std::async(std::launch::async, [&, ready, i] {
            ready.wait();
            return descriptor_builder->Build(split, i % 2 == 0 ? capabilities_ : rejected);
        }));
    }
    start.set_value();
    for (size_t i = 0; i < builds.size(); ++i) {
        if (i % 2 != 0) {
            CheckFallback(builds[i].get());
            continue;
        }
        ASSERT_OK_AND_ASSIGN(auto descriptor, builds[i].get());
        ASSERT_EQ(ReadType::MERGE_FILE, descriptor.GetReadType());
        ASSERT_EQ(2u, descriptor.Files().size());
    }
}

TEST_F(SplitReadDescriptorTest, SharedDeletionVectorFile) {
    ASSERT_NO_FATAL_FAILURE(LoadTable("append_with_bitmap"));
    auto dir = UniqueTestDirectory::Create();
    ASSERT_TRUE(dir);
    auto paths = std::make_shared<MockIndexPathFactory>(dir->Str());
    auto pool = GetDefaultPool();
    ASSERT_OK_AND_ASSIGN(auto writer,
                         DeletionFileWriter::Create(paths, dir->GetFileSystem(), pool));
    const auto& first = splits_.front()->DataFiles().front();
    ASSERT_EQ(8, first->row_count);
    auto second = std::make_shared<DataFileMeta>(*first);
    second->file_name = "second.parquet";
    auto all_deleted = std::make_shared<DataFileMeta>(*first);
    all_deleted->file_name = "all-deleted.parquet";
    auto dv32 = std::make_shared<BitmapDeletionVector>(RoaringBitmap32{});
    ASSERT_OK(dv32->Delete(1));
    ASSERT_OK(writer->Write(first->file_name, dv32));
    auto dv64 = std::make_shared<Bitmap64DeletionVector>();
    ASSERT_OK(dv64->Delete(5));
    ASSERT_OK(writer->Write(second->file_name, dv64));
    for (int64_t i = 0; i < all_deleted->row_count; ++i) {
        ASSERT_OK(dv64->Delete(i));
    }
    ASSERT_OK(writer->Write(all_deleted->file_name, dv64));
    ASSERT_OK(writer->Close());
    ASSERT_OK_AND_ASSIGN(auto meta, writer->GetResult());
    const auto& ranges = meta->DvRanges();
    ASSERT_TRUE(ranges);
    std::vector<std::optional<DeletionFile>> deletions;
    for (const auto& file : {first, second, all_deleted}) {
        auto it = ranges->find(file->file_name);
        ASSERT_NE(ranges->end(), it);
        const auto& range = it->second;
        deletions.emplace_back(DeletionFile(paths->NewPathFromName(meta->FileName()),
                                            range.GetOffset(), range.GetLength(),
                                            range.GetCardinality()));
    }
    ASSERT_OK_AND_ASSIGN(
        auto split,
        SplitWithFiles({first, second, all_deleted}).WithDataDeletionFiles(deletions).Build());
    ASSERT_OK_AND_ASSIGN(auto descriptor, Describe(split));
    ASSERT_EQ(3u, descriptor.Files().size());
    CheckSelection(descriptor.Files()[0], Selection::EXCLUDE, {1});
    CheckSelection(descriptor.Files()[1], Selection::EXCLUDE, {5});
    CheckSelection(descriptor.Files()[2], Selection::NONE, {});

    ReadContextBuilder builder(path_);
    builder.SetPredicate(PredicateBuilder::Equal(2, "f2", FieldType::INT, Literal(1)));
    ASSERT_OK_AND_ASSIGN(auto filtered, Describe(split, &builder));
    ASSERT_EQ(3u, filtered.Files().size());
    CheckSelection(filtered.Files()[0], Selection::INCLUDE, {0, 4, 5});
    CheckSelection(filtered.Files()[1], Selection::INCLUDE, {0, 1, 4});
    CheckSelection(filtered.Files()[2], Selection::NONE, {});
}

TEST_F(SplitReadDescriptorTest, InvalidDeletionVectorOnReadRowSelection) {
    ASSERT_NO_FATAL_FAILURE(LoadTable("append_with_bitmap"));
    const auto& source = splits_.front()->DataFiles().front();
    ASSERT_GE(source->row_count, 2);
    auto dir = UniqueTestDirectory::Create();
    ASSERT_TRUE(dir);
    auto fs = dir->GetFileSystem();
    auto paths = std::make_shared<MockIndexPathFactory>(dir->Str());
    for (const auto& dv : std::vector<std::shared_ptr<DeletionVector>>{
             std::make_shared<BitmapDeletionVector>(RoaringBitmap32{}),
             std::make_shared<Bitmap64DeletionVector>()}) {
        ASSERT_OK(dv->Delete(1));
        ASSERT_OK_AND_ASSIGN(auto writer, DeletionFileWriter::Create(paths, fs, GetDefaultPool()));
        ASSERT_OK(writer->Write(source->file_name, dv));
        ASSERT_OK(writer->Close());
        ASSERT_OK_AND_ASSIGN(auto meta, writer->GetResult());
        const auto& ranges = meta->DvRanges();
        ASSERT_TRUE(ranges);
        auto it = ranges->find(source->file_name);
        ASSERT_NE(ranges->end(), it);
        const auto& range = it->second;
        const auto path = paths->NewPathFromName(meta->FileName());
        auto check_invalid = [&](int64_t row_count, int64_t cardinality, const std::string& error) {
            auto file = std::make_shared<DataFileMeta>(*source);
            file->row_count = row_count;
            DeletionFile deletion(path, range.GetOffset(), range.GetLength(), cardinality);
            ASSERT_OK_AND_ASSIGN(auto split,
                                 SplitWithFiles({file}).WithDataDeletionFiles({deletion}).Build());
            ASSERT_OK_AND_ASSIGN(auto descriptor, Describe(split));
            ASSERT_EQ(1u, descriptor.Files().size());
            ASSERT_NOK_WITH_MSG(descriptor.Files()[0].ReadRowSelection(), error);
        };
        check_invalid(source->row_count, /*cardinality=*/2, "Deletion vector cardinality mismatch");
        check_invalid(/*row_count=*/1, /*cardinality=*/1, "Invalid deletion vector positions");

        // The single record ends with its CRC32. Leave the bitmap itself intact.
        std::string content;
        ASSERT_OK(fs->ReadFile(path, &content));
        ASSERT_FALSE(content.empty());
        content.back() ^= 1;
        ASSERT_OK(fs->WriteFile(path, content, /*overwrite=*/true));
        check_invalid(source->row_count, /*cardinality=*/1, "Deletion vector CRC32 mismatch");
    }
}

TEST_F(SplitReadDescriptorTest, BloomFilterPrunesWholeFiles) {
    ASSERT_NO_FATAL_FAILURE(LoadTable("append_with_bloomfilter"));
    for (double price : {13.1, 13.2}) {
        ReadContextBuilder builder(path_);
        builder.SetPredicate(PredicateBuilder::Equal(3, "f3", FieldType::DOUBLE, Literal(price)));
        ASSERT_OK_AND_ASSIGN(auto descriptor, Describe(splits_.front(), &builder));
        ASSERT_EQ(1u, descriptor.Files().size());
        CheckSelection(descriptor.Files()[0], price == 13.1 ? Selection::ALL : Selection::NONE, {});
    }
}

TEST_F(SplitReadDescriptorTest, PlanningDoesNotOpenDataFiles) {
    ASSERT_NO_FATAL_FAILURE(LoadTable("append_with_bitmap_no_embedding"));
    auto fs = std::make_shared<CountingReaderFileSystem>(".parquet");
    ReadContextBuilder builder(path_);
    builder.WithFileSystem(fs).SetPredicate(
        PredicateBuilder::Equal(1, "f1", FieldType::INT, Literal(-1)));
    ASSERT_OK_AND_ASSIGN(auto descriptor, Describe(splits_.front(), &builder));
    ASSERT_EQ(1u, descriptor.Files().size());
    CheckSelection(descriptor.Files()[0], Selection::NONE, {});
    ASSERT_EQ(0u, fs->counts->opens.load());
}

TEST_F(SplitReadDescriptorTest, RejectingSecondFileDiscardsEntireSplit) {
    ASSERT_NO_FATAL_FAILURE(LoadTable("pk_table_partial_update"));
    const auto& split = splits_.front();
    ASSERT_EQ(2u, split->DataFiles().size());
    capabilities_.accepted_engine = MergeEngine::PARTIAL_UPDATE;
    ASSERT_OK_AND_ASSIGN(auto accepted, Describe(split));
    ASSERT_EQ(2u, accepted.Files().size());
    capabilities_.rejected_file = split->DataFiles()[1]->file_name;
    CheckFallback(Describe(split));
}

TEST_F(SplitReadDescriptorTest, EmptyFileSelectsNoRowsWithoutIndexes) {
    ASSERT_NO_FATAL_FAILURE(LoadTable("append_with_bitmap"));
    auto file = std::make_shared<DataFileMeta>(*splits_.front()->DataFiles().front());
    file->row_count = 0;
    file->embedded_index.reset();
    ASSERT_OK_AND_ASSIGN(auto split, SplitWithFiles({file}).Build());
    ASSERT_OK_AND_ASSIGN(auto descriptor, Describe(split));
    ASSERT_EQ(1u, descriptor.Files().size());
    CheckSelection(descriptor.Files()[0], Selection::NONE, {});
}

TEST_F(SplitReadDescriptorTest, InvalidBuilderInputs) {
    ASSERT_NOK_WITH_MSG(SplitReadDescriptorBuilder::Create(nullptr),
                        "Read context must not be null");
    ASSERT_NO_FATAL_FAILURE(LoadTable("append_with_bitmap"));
    ReadContextBuilder builder(path_);
    ASSERT_OK_AND_ASSIGN(auto descriptor_builder, CreateBuilder(&builder));
    ASSERT_NOK_WITH_MSG(descriptor_builder->Build(nullptr, capabilities_),
                        "Split must not be null");
}

TEST_F(SplitReadDescriptorTest, InvalidDataFiles) {
    ASSERT_NO_FATAL_FAILURE(LoadTable("append_with_bitmap"));
    const auto& file = splits_.front()->DataFiles().front();
    auto duplicate = std::make_shared<DataFileMeta>(*file);
    auto negative_rows = std::make_shared<DataFileMeta>(*file);
    negative_rows->row_count = -1;
    auto negative_size = std::make_shared<DataFileMeta>(*file);
    negative_size->file_size = -1;
    for (const auto& files : std::vector<std::vector<std::shared_ptr<DataFileMeta>>>{
             {nullptr}, {file, duplicate}, {negative_rows}, {negative_size}}) {
        ASSERT_OK_AND_ASSIGN(auto split, SplitWithFiles(files).Build());
        ASSERT_NOK_WITH_MSG(Describe(split), "Invalid or duplicate data file");
    }
}

TEST_F(SplitReadDescriptorTest, InvalidDeletionFiles) {
    ASSERT_NO_FATAL_FAILURE(LoadTable("append_with_bitmap"));
    const auto& file = splits_.front()->DataFiles().front();
    ASSERT_OK_AND_ASSIGN(
        auto mismatched,
        SplitWithFiles({file}).WithDataDeletionFiles({std::nullopt, std::nullopt}).Build());
    ASSERT_NOK_WITH_MSG(Describe(mismatched), "Deletion file list does not match data file list");
    for (const auto& deletion :
         {DeletionFile("", 0, 1, 1), DeletionFile("dv", -1, 1, 1), DeletionFile("dv", 0, 0, 1),
          DeletionFile("dv", 0, -1, 1), DeletionFile("dv", 0, 1, -1),
          DeletionFile("dv", 0, 1, file->row_count + 1)}) {
        SCOPED_TRACE(deletion.ToString());
        ASSERT_OK_AND_ASSIGN(auto split,
                             SplitWithFiles({file}).WithDataDeletionFiles({deletion}).Build());
        ASSERT_NOK_WITH_MSG(Describe(split), "Invalid deletion file metadata");
    }
}

TEST_F(SplitReadDescriptorTest, PostponeBucketRequiresTableRead) {
    ASSERT_NO_FATAL_FAILURE(LoadTable("pk_table_partial_update"));
    const auto& source = *splits_.front();
    capabilities_.accepted_engine = MergeEngine::PARTIAL_UPDATE;
    DataSplitImpl::Builder builder(source.Partition(), BucketModeDefine::POSTPONE_BUCKET,
                                   PathUtil::JoinPath(path_, "bucket-postpone"),
                                   {source.DataFiles().front()});
    ASSERT_OK_AND_ASSIGN(auto split, builder.RawConvertible(false).Build());
    CheckFallback(Describe(split));
}

TEST_F(SplitReadDescriptorTest, InvalidRealtimeOptionsMatchTableRead) {
    ASSERT_NO_FATAL_FAILURE(LoadTable("append_with_bitmap"));
    auto make_context = [&]() {
        ReadContextBuilder builder(path_);
        builder.AddOption(Options::REALTIME_ENABLED, "false")
            .AddOption(Options::REALTIME_SPILL_ENABLED, "true");
        return builder.Finish();
    };
    ASSERT_OK_AND_ASSIGN(auto table_context, make_context());
    ASSERT_OK_AND_ASSIGN(auto descriptor_context, make_context());
    ASSERT_NOK_WITH_MSG(TableRead::Create(std::move(table_context)), "realtime.spill-enabled");
    ASSERT_NOK_WITH_MSG(SplitReadDescriptorBuilder::Create(std::move(descriptor_context)),
                        "realtime.spill-enabled");
}

TEST_F(SplitReadDescriptorTest, UnsupportedSplitKinds) {
    ASSERT_NO_FATAL_FAILURE(LoadTable("append_with_bitmap"));
    const auto& split = splits_.front();
    const auto& file = split->DataFiles().front();
    ASSERT_OK_AND_ASSIGN(auto streaming, SplitWithFiles({file}).IsStreaming(true).Build());
    CheckFallback(Describe(streaming));
    ASSERT_OK_AND_ASSIGN(auto before, SplitWithFiles({file}).WithBeforeFiles({file}).Build());
    CheckFallback(Describe(before));
    CheckFallback(Describe(std::make_shared<IndexedSplitImpl>(split, std::vector<Range>{{0, 2}})));

    auto tracked = std::make_shared<DataFileMeta>(*file);
    tracked->first_row_id = 0;
    ASSERT_OK_AND_ASSIGN(auto row_tracking, SplitWithFiles({tracked}).Build());
    CheckFallback(Describe(row_tracking));
    auto partial = std::make_shared<DataFileMeta>(*file);
    partial->write_cols = std::vector<std::string>{"f1"};
    ASSERT_OK_AND_ASSIGN(auto evolution, SplitWithFiles({partial}).Build());
    CheckFallback(Describe(evolution));
}

TEST_F(SplitReadDescriptorTest, UnsupportedReadOptions) {
    ASSERT_NO_FATAL_FAILURE(LoadTable("append_with_bitmap"));
    const auto& split = splits_.front();
    for (const auto& [key, value] :
         std::map<std::string, std::string>{{Options::DATA_EVOLUTION_ENABLED, "true"},
                                            {Options::SCAN_FALLBACK_BRANCH, "dev"},
                                            {Options::QUERY_AUTH_ENABLED, "true"}}) {
        SCOPED_TRACE(key);
        ReadContextBuilder builder(path_);
        builder.AddOption(key, value);
        CheckFallback(Describe(split, &builder));
    }
    ReadContextBuilder precise(path_);
    precise.EnablePreciseFileIndexEvaluate(true);
    CheckFallback(Describe(split, &precise));
    ReadContextBuilder late(path_);
    late.EnableLateMaterializing(true);
    CheckFallback(Describe(split, &late));
    ASSERT_OK_AND_ASSIGN(auto realtime, RealtimeContext::Create());
    ReadContextBuilder live(path_);
    live.WithRealtimeContext(realtime);
    CheckFallback(Describe(split, &live));
    ReadContextBuilder vector_search(path_);
    vector_search.EnablePreciseFileIndexEvaluate(true).SetVectorSearch(
        std::make_shared<VectorSearch>("f0", 2, std::vector<float>{1.0f}, nullptr, nullptr,
                                       VectorSearch::DistanceType::EUCLIDEAN,
                                       std::map<std::string, std::string>{}));
    CheckFallback(Describe(split, &vector_search));
    ReadContextBuilder full_text(path_);
    full_text.EnablePreciseFileIndexEvaluate(true).SetFullTextSearch(
        std::make_shared<FullTextSearch>("f0", "Alice", 1));
    CheckFallback(Describe(split, &full_text));
}

TEST_F(SplitReadDescriptorTest, WholeNestedFieldsAndPartialProjection) {
    ASSERT_NO_FATAL_FAILURE(LoadTable("append_complex_build_in_fieldid"));
    const auto& split = splits_.front();
    ReadContextBuilder complete(path_);
    complete.SetReadFieldNames({"f3", "f1", "f2"});
    ASSERT_OK_AND_ASSIGN(auto descriptor, Describe(split, &complete));
    ASSERT_EQ(ReadType::RAW_FILE, descriptor.GetReadType());
    ASSERT_EQ(1u, descriptor.Files().size());
    const auto& file = descriptor.Files()[0];
    ASSERT_OK_AND_ASSIGN(auto schema, ImportSchema(file.GetFileReadSchema()));
    ASSERT_EQ(3, schema->num_fields());
    ASSERT_EQ(arrow::Type::MAP, schema->field(0)->type()->id());
    ASSERT_EQ(arrow::Type::LIST, schema->field(1)->type()->id());
    ASSERT_EQ(arrow::Type::STRUCT, schema->field(2)->type()->id());
    CheckMapping(file, {{Source::FILE, 2}, {Source::FILE, 0}, {Source::FILE, 1}});

    auto partial =
        arrow::schema({arrow::field("f3", arrow::struct_({arrow::field("f0", arrow::boolean())}))});
    auto exported = std::make_unique<::ArrowSchema>();
    ASSERT_TRUE(arrow::ExportSchema(*partial, exported.get()).ok());
    ReadContextBuilder projected(path_);
    projected.SetReadSchema(std::move(exported));
    CheckFallback(Describe(split, &projected));
}

TEST_F(SplitReadDescriptorTest, VectorFallbackDependsOnProjection) {
    ASSERT_NO_FATAL_FAILURE(LoadTableAtPath(
        GetDataDir() + "/parquet/append_types_compatibility.db/java_vector_types", std::nullopt));
    const auto& split = splits_.front();
    ReadContextBuilder vector_projection(path_);
    vector_projection.SetReadFieldNames({"id", "f_vector_float"});
    CheckFallback(Describe(split, &vector_projection));

    ReadContextBuilder id_only(path_);
    id_only.SetReadFieldNames({"id"});
    ASSERT_OK_AND_ASSIGN(auto descriptor, Describe(split, &id_only));
    ASSERT_EQ(ReadType::RAW_FILE, descriptor.GetReadType());
    ASSERT_OK_AND_ASSIGN(auto schema, ImportSchema(descriptor.GetReadSchema()));
    ASSERT_EQ(std::vector<std::string>({"id"}), schema->field_names());
}

TEST_F(SplitReadDescriptorTest, UnsupportedFieldLayouts) {
    ASSERT_NO_FATAL_FAILURE(LoadTable("append_with_bitmap"));
    const auto& split = splits_.front();
    // Supply the special types as the bound schema. No data file is decoded during planning.
    for (const auto& field :
         {BlobUtils::ToArrowField("f0"), VariantTypeUtils::ToArrowField("f0")}) {
        ASSERT_OK_AND_ASSIGN(auto schema,
                             TableSchema::Create(0, arrow::schema({field}), {}, {}, {}));
        ASSERT_OK_AND_ASSIGN(schema_json_, schema->GetJsonSchema());
        CheckFallback(Describe(split));
    }
    auto map_field = arrow::field("f0", arrow::map(arrow::utf8(), arrow::int32()));
    ASSERT_OK_AND_ASSIGN(auto schema,
                         TableSchema::Create(0, arrow::schema({map_field}), {}, {}, {}));
    ASSERT_OK_AND_ASSIGN(schema_json_, schema->GetJsonSchema());
    ReadContextBuilder shredded(path_);
    shredded.AddOption("fields.f0.map.storage-layout", "shared-shredding");
    CheckFallback(Describe(split, &shredded));

    auto keys = arrow::KeyValueMetadata::Make({DataField::MAP_SELECTED_KEYS}, {"k1,k2"});
    auto selected = arrow::schema({map_field->WithMetadata(keys)});
    auto exported = std::make_unique<::ArrowSchema>();
    ASSERT_TRUE(arrow::ExportSchema(*selected, exported.get()).ok());
    ReadContextBuilder projected(path_);
    projected.SetReadSchema(std::move(exported));
    CheckFallback(Describe(split, &projected));
}

}  // namespace
}  // namespace paimon::test
