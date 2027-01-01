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

#include "paimon/core/table/source/schema_normalize_batch_reader.h"

#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "arrow/api.h"
#include "arrow/c/abi.h"
#include "arrow/c/bridge.h"
#include "arrow/c/helpers.h"
#include "arrow/ipc/json_simple.h"
#include "gtest/gtest.h"
#include "paimon/catalog/catalog.h"
#include "paimon/catalog/identifier.h"
#include "paimon/common/data/binary_row.h"
#include "paimon/common/data/blob_utils.h"
#include "paimon/common/data/variant/variant_type_utils.h"
#include "paimon/common/reader/reader_utils.h"
#include "paimon/common/table/special_fields.h"
#include "paimon/common/types/data_field.h"
#include "paimon/common/types/data_type.h"
#include "paimon/common/types/geospatial_type.h"
#include "paimon/common/utils/arrow/arrow_utils.h"
#include "paimon/common/utils/checked_cast.h"
#include "paimon/common/utils/path_util.h"
#include "paimon/common/utils/scope_guard.h"
#include "paimon/core/io/data_file_meta.h"
#include "paimon/core/stats/simple_stats.h"
#include "paimon/core/table/source/data_split_impl.h"
#include "paimon/defs.h"
#include "paimon/format/file_format.h"
#include "paimon/format/file_format_factory.h"
#include "paimon/format/format_writer.h"
#include "paimon/format/writer_builder.h"
#include "paimon/fs/file_system.h"
#include "paimon/read_context.h"
#include "paimon/table/source/table_read.h"
#include "paimon/testing/mock/mock_file_batch_reader.h"
#include "paimon/testing/utils/testharness.h"

namespace paimon::test {
namespace {

std::shared_ptr<arrow::Array> JsonArray(const std::shared_ptr<arrow::DataType>& type,
                                        const std::string& json) {
    return arrow::ipc::internal::json::ArrayFromJSON(type, json).ValueOrDie();
}

std::shared_ptr<arrow::StructArray> MakeStruct(const arrow::ArrayVector& arrays,
                                               const arrow::FieldVector& fields) {
    return arrow::StructArray::Make(arrays, fields).ValueOrDie();
}

std::unique_ptr<MockFileBatchReader> MakeMock(const std::shared_ptr<arrow::StructArray>& array) {
    auto mock = std::make_unique<MockFileBatchReader>(
        array, array->type(), static_cast<int32_t>(std::max<int64_t>(1, array->length())));
    mock->EnableRandomizeBatchSize(false);
    return mock;
}

std::shared_ptr<arrow::Schema> ImportSchemaFromC(ArrowSchema* c_schema) {
    auto imported = arrow::ImportSchema(c_schema);
    EXPECT_TRUE(imported.ok()) << imported.status().ToString();
    return imported.ValueOrDie();
}

bool HasMetadataKeyRecursive(const arrow::Field& field, const std::string& key) {
    if (field.metadata() && field.metadata()->Contains(key)) {
        return true;
    }
    for (int32_t i = 0; i < field.type()->num_fields(); ++i) {
        if (HasMetadataKeyRecursive(*field.type()->field(i), key)) {
            return true;
        }
    }
    return false;
}

Status WriteParquetFile(const std::shared_ptr<FileSystem>& fs, const std::string& file_path,
                        const std::shared_ptr<arrow::Schema>& write_schema,
                        const std::shared_ptr<arrow::StructArray>& batch, int64_t* out_file_size) {
    PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<FileFormat> parquet_format,
                           FileFormatFactory::Get("parquet", {}));
    ArrowSchema c_schema;
    ArrowSchemaMarkReleased(&c_schema);
    ScopeGuard schema_guard([&c_schema]() { ArrowSchemaRelease(&c_schema); });
    PAIMON_RETURN_NOT_OK_FROM_ARROW(arrow::ExportSchema(*write_schema, &c_schema));
    PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<WriterBuilder> writer_builder,
                           parquet_format->CreateWriterBuilder(&c_schema, /*batch_size=*/1024));
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<OutputStream> out,
                           fs->Create(file_path, /*overwrite=*/true));
    PAIMON_ASSIGN_OR_RAISE(
        std::unique_ptr<FormatWriter> writer,
        writer_builder->WithMemoryPool(GetDefaultPool())->Build(out, /*compression=*/"zstd"));
    ArrowArray c_array;
    ArrowArrayMarkReleased(&c_array);
    ScopeGuard array_guard([&c_array]() { ArrowArrayRelease(&c_array); });
    PAIMON_RETURN_NOT_OK_FROM_ARROW(arrow::ExportArray(*batch, &c_array));
    PAIMON_RETURN_NOT_OK(writer->AddBatch(&c_array));
    PAIMON_RETURN_NOT_OK(writer->Finish());
    PAIMON_RETURN_NOT_OK(out->Flush());
    PAIMON_RETURN_NOT_OK(out->Close());
    PAIMON_ASSIGN_OR_RAISE(FileStatus file_status, fs->GetFileStatus(file_path));
    *out_file_size = file_status.GetLen();
    return Status::OK();
}

}  // namespace

TEST(SchemaNormalizeBatchReaderTest, StripsPhysicalMetadataAndRetargetsOnce) {
    auto id_meta =
        arrow::key_value_metadata({DataField::FIELD_ID, DataField::DESCRIPTION}, {"0", "user id"});
    auto ts_meta =
        arrow::key_value_metadata({DataField::FIELD_ID, DataType::kTimePrecision}, {"1", "3"});
    auto target =
        arrow::schema({arrow::field("id", arrow::int32(), true, id_meta),
                       arrow::field("ts", arrow::time32(arrow::TimeUnit::MILLI), true, ts_meta)});
    auto dyn_score = SpecialFields::IndexScoreFieldName("ts");
    auto src = MakeStruct({JsonArray(arrow::int32(), "[1, 2]"),
                           JsonArray(arrow::time32(arrow::TimeUnit::MILLI), "[10, 20]"),
                           JsonArray(arrow::float32(), "[0.5, 0.9]")},
                          {arrow::field("id", arrow::int32(), true,
                                        arrow::key_value_metadata(
                                            {"PARQUET:field_id", DataField::FIELD_ID}, {"0", "0"})),
                           arrow::field("ts", arrow::time32(arrow::TimeUnit::MILLI), true,
                                        arrow::key_value_metadata({"PARQUET:field_id"}, {"1"})),
                           arrow::field(dyn_score, arrow::float32(), false,
                                        arrow::key_value_metadata({"PARQUET:field_id"}, {"99"}))});

    auto reader = SchemaNormalizeBatchReader::ApplyIfNeeded(MakeMock(src), target);
    // Retargeting replaces the existing wrapper cleanly without double-wrapping.
    auto alt_target =
        arrow::schema({arrow::field("id", arrow::int32(), true),
                       arrow::field("ts", arrow::time32(arrow::TimeUnit::MILLI), true)});
    auto retargeted = SchemaNormalizeBatchReader::ApplyIfNeeded(std::move(reader), alt_target);
    auto reapplied = SchemaNormalizeBatchReader::ApplyIfNeeded(std::move(retargeted), target);
    ASSERT_OK_AND_ASSIGN(BatchReader::ReadBatch out, reapplied->NextBatch());
    ScopeGuard g([&]() { ReaderUtils::ReleaseReadBatch(std::move(out)); });
    auto schema = ImportSchemaFromC(out.second.get());
    EXPECT_EQ(out.second->flags, 0);
    EXPECT_TRUE(schema->field(0)->Equals(*target->field(0), /*check_metadata=*/true));
    EXPECT_TRUE(schema->field(1)->Equals(*target->field(1), /*check_metadata=*/true));
    EXPECT_TRUE(schema->field(2)->nullable());
    EXPECT_FALSE(HasMetadataKeyRecursive(*schema->field(2), "PARQUET:field_id"));
    reapplied->Close();
}

TEST(SchemaNormalizeBatchReaderTest, PreservesDictionariesAndZeroCopyPointers) {
    auto pq_dict = arrow::dictionary(arrow::int32(), arrow::utf8(), /*ordered=*/true);
    auto orc_dict = arrow::dictionary(arrow::int64(), arrow::large_utf8());
    auto map_type = arrow::map(orc_dict, arrow::int32());
    auto target = arrow::schema({
        arrow::field("d_pq", arrow::utf8(), true,
                     arrow::key_value_metadata({DataField::FIELD_ID}, {"0"})),
        arrow::field("m_orc", arrow::map(arrow::utf8(), arrow::int32()), true,
                     arrow::key_value_metadata({DataField::FIELD_ID}, {"1"})),
    });
    auto d_arr = arrow::DictionaryArray::FromArrays(pq_dict, JsonArray(arrow::int32(), "[0, 1]"),
                                                    JsonArray(arrow::utf8(), R"(["a", "b"])"))
                     .ValueOrDie();
    auto k_arr =
        arrow::DictionaryArray::FromArrays(orc_dict, JsonArray(arrow::int64(), "[0, 1]"),
                                           JsonArray(arrow::large_utf8(), R"(["k1","k2"])"))
            .ValueOrDie();
    auto entries = arrow::StructArray::Make({k_arr, JsonArray(arrow::int32(), "[1, 2]")},
                                            {arrow::field("key", orc_dict, false),
                                             arrow::field("value", arrow::int32(), true)})
                       .ValueOrDie();
    auto m_arr = std::make_shared<arrow::MapArray>(
        map_type, 2, JsonArray(arrow::int32(), "[0, 1, 2]")->data()->buffers[1], entries);
    auto batch = MakeStruct({d_arr, m_arr},
                            {arrow::field("d_pq", pq_dict, true,
                                          arrow::key_value_metadata({"PARQUET:field_id"}, {"0"})),
                             arrow::field("m_orc", map_type, true)});

    class PointerCaptureReader final : public BatchReader {
     public:
        explicit PointerCaptureReader(std::shared_ptr<arrow::StructArray> arr)
            : arr_(std::move(arr)) {}
        Result<ReadBatch> NextBatch() override {
            if (done_) return MakeEofBatch();
            done_ = true;
            auto ca = std::make_unique<ArrowArray>();
            auto cs = std::make_unique<ArrowSchema>();
            EXPECT_TRUE(arrow::ExportArray(*arr_, ca.get(), cs.get()).ok());
            d_dict_ = ca->children[0]->dictionary;
            d_buf_ = ca->children[0]->buffers[1];
            m_key_dict_ = ca->children[1]->children[0]->children[0]->dictionary;
            return std::make_pair(std::move(ca), std::move(cs));
        }
        std::shared_ptr<Metrics> GetReaderMetrics() const override {
            return nullptr;
        }
        void Close() override {}
        const ArrowArray* d_dict_ = nullptr;
        const void* d_buf_ = nullptr;
        const ArrowArray* m_key_dict_ = nullptr;

     private:
        std::shared_ptr<arrow::StructArray> arr_;
        bool done_ = false;
    };

    auto raw = std::make_unique<PointerCaptureReader>(batch);
    auto* raw_ptr = raw.get();
    auto reader = SchemaNormalizeBatchReader::ApplyIfNeeded(std::move(raw), target);
    ASSERT_OK_AND_ASSIGN(BatchReader::ReadBatch out, reader->NextBatch());
    ScopeGuard g([&]() { ReaderUtils::ReleaseReadBatch(std::move(out)); });
    EXPECT_EQ(out.first->children[0]->dictionary, raw_ptr->d_dict_);
    EXPECT_EQ(out.first->children[0]->buffers[1], raw_ptr->d_buf_);
    EXPECT_EQ(out.first->children[1]->children[0]->children[0]->dictionary, raw_ptr->m_key_dict_);
    auto schema = ImportSchemaFromC(out.second.get());
    EXPECT_TRUE(schema->field(0)->type()->Equals(*pq_dict));
    EXPECT_TRUE(checked_pointer_cast<arrow::DictionaryType>(schema->field(0)->type())->ordered());
    EXPECT_TRUE(checked_pointer_cast<arrow::MapType>(schema->field(1)->type())
                    ->key_type()
                    ->Equals(*orc_dict));
    EXPECT_FALSE(HasMetadataKeyRecursive(*schema->field(0), "PARQUET:field_id"));
    reader->Close();
}

TEST(SchemaNormalizeBatchReaderTest, PreservesBlobGeoVariantAndSystemFields) {
    auto blob_field = BlobUtils::ToArrowField("b", /*nullable=*/true);
    ASSERT_OK_AND_ASSIGN(auto geo_field,
                         GeospatialType::GeometryField("g", "OGC:CRS84", /*nullable=*/true));
    auto variant_field = VariantTypeUtils::ToArrowField("v", /*nullable=*/true);
    auto target = arrow::schema({blob_field, geo_field, variant_field});
    auto src = MakeStruct(
        {JsonArray(arrow::large_binary(), R"(["x"])"), JsonArray(arrow::binary(), R"(["wkb"])"),
         arrow::StructArray::Make(
             {JsonArray(arrow::binary(), R"(["a"])"), JsonArray(arrow::binary(), R"(["m"])")},
             VariantTypeUtils::UnshreddedStructType()->fields())
             .ValueOrDie(),
         JsonArray(arrow::int8(), "[0]"), JsonArray(arrow::int64(), "[7]")},
        {arrow::field("b", arrow::large_binary(), true,
                      arrow::key_value_metadata({"PARQUET:field_id"}, {"0"})),
         arrow::field("g", arrow::binary(), true,
                      arrow::key_value_metadata({"PARQUET:field_id"}, {"1"})),
         arrow::field("v", VariantTypeUtils::UnshreddedStructType(), true),
         arrow::field(SpecialFields::ValueKind().Name(), arrow::int8(), false),
         arrow::field(SpecialFields::RowId().Name(), arrow::int64(), false)});
    auto reader = SchemaNormalizeBatchReader::ApplyIfNeeded(MakeMock(src), target);
    ASSERT_OK_AND_ASSIGN(BatchReader::ReadBatchWithBitmap out, reader->NextBatchWithBitmap());
    ScopeGuard g([&]() { ReaderUtils::ReleaseReadBatch(std::move(out.first)); });
    auto schema = ImportSchemaFromC(out.first.second.get());
    EXPECT_EQ(schema->field(0)->type()->id(), arrow::Type::LARGE_BINARY);
    EXPECT_TRUE(schema->field(0)->metadata()->Equals(*blob_field->metadata()));
    EXPECT_TRUE(schema->field(1)->Equals(*geo_field, /*check_metadata=*/true));
    EXPECT_TRUE(schema->field(2)->Equals(*variant_field, /*check_metadata=*/true));
    EXPECT_EQ(schema->field(3)->metadata()->Get(DataField::FIELD_ID).ValueOr(""),
              std::to_string(SpecialFields::ValueKind().Id()));
    EXPECT_TRUE(schema->field(3)->nullable());
    EXPECT_EQ(schema->field(4)->metadata()->Get(DataField::FIELD_ID).ValueOr(""),
              std::to_string(SpecialFields::RowId().Id()));
    reader->Close();
}

TEST(SchemaNormalizeBatchReaderTest, NormalizesNestedTypesAndForcesNonNullMapKey) {
    auto entries_bad = arrow::field("entries",
                                    arrow::struct_({arrow::field("key", arrow::utf8(), true),
                                                    arrow::field("value", arrow::int32(), true)}),
                                    /*nullable=*/true);
    auto target = arrow::schema({
        arrow::field("s", arrow::struct_({arrow::field("a", arrow::int32(), true)}), true),
        arrow::field("l", arrow::list(arrow::field("item", arrow::int32(), true)), true),
        arrow::field("ll", arrow::large_list(arrow::field("item", arrow::int32(), true)), true),
        arrow::field("fsl", arrow::fixed_size_list(arrow::field("item", arrow::int32(), true), 2),
                     true),
        arrow::field("m", std::make_shared<arrow::MapType>(entries_bad, /*keys_sorted=*/true),
                     true),
    });
    auto src = MakeStruct(
        {JsonArray(arrow::struct_({arrow::field("a", arrow::int32(), true)}), "[[1]]"),
         JsonArray(arrow::list(arrow::field("element", arrow::int32(), true)), "[[1]]"),
         JsonArray(arrow::large_list(arrow::field("element", arrow::int32(), true)), "[[2]]"),
         JsonArray(arrow::fixed_size_list(arrow::field("element", arrow::int32(), true), 2),
                   "[[3, 4]]"),
         std::make_shared<arrow::MapArray>(
             arrow::map(arrow::utf8(), arrow::int32(), /*keys_sorted=*/true), 1,
             JsonArray(arrow::int32(), "[0, 1]")->data()->buffers[1],
             arrow::StructArray::Make(
                 {JsonArray(arrow::utf8(), R"(["k"])"), JsonArray(arrow::int32(), "[9]")},
                 {arrow::field("key", arrow::utf8(), false),
                  arrow::field("value", arrow::int32(), true)})
                 .ValueOrDie())},
        {arrow::field("s", arrow::struct_({arrow::field("a", arrow::int32(), true)}), true),
         arrow::field("l", arrow::list(arrow::field("element", arrow::int32(), true)), true),
         arrow::field("ll", arrow::large_list(arrow::field("element", arrow::int32(), true)), true),
         arrow::field(
             "fsl", arrow::fixed_size_list(arrow::field("element", arrow::int32(), true), 2), true),
         arrow::field("m", arrow::map(arrow::utf8(), arrow::int32(), /*keys_sorted=*/true), true)});
    auto reader = SchemaNormalizeBatchReader::ApplyIfNeeded(MakeMock(src), target);
    ASSERT_OK_AND_ASSIGN(BatchReader::ReadBatch out, reader->NextBatch());
    ScopeGuard g([&]() { ReaderUtils::ReleaseReadBatch(std::move(out)); });
    auto schema = ImportSchemaFromC(out.second.get());
    EXPECT_EQ(schema->field(1)->type()->field(0)->name(), "item");
    EXPECT_EQ(schema->field(2)->type()->field(0)->name(), "item");
    EXPECT_EQ(schema->field(3)->type()->field(0)->name(), "item");
    auto mt = checked_pointer_cast<arrow::MapType>(schema->field(4)->type());
    EXPECT_TRUE(mt->keys_sorted());
    EXPECT_FALSE(mt->value_field()->nullable());
    EXPECT_FALSE(mt->key_field()->nullable());
    reader->Close();
}

TEST(SchemaNormalizeBatchReaderTest, TightenedNonNullValidatesViaCheckNullabilityMatch) {
    auto target = arrow::schema({
        arrow::field("s", arrow::struct_({arrow::field("c", arrow::int32(), false)}), true),
    });
    auto child_with_null = JsonArray(arrow::int32(), "[1, null]");
    auto hidden = std::make_shared<arrow::StructArray>(
        arrow::struct_({arrow::field("c", arrow::int32(), true)}), 2,
        arrow::ArrayVector{child_with_null},
        JsonArray(arrow::boolean(), "[true, false]")->data()->buffers[1], 1);
    auto visible = std::make_shared<arrow::StructArray>(
        arrow::struct_({arrow::field("c", arrow::int32(), true)}), 2,
        arrow::ArrayVector{child_with_null});
    {
        auto reader = SchemaNormalizeBatchReader::ApplyIfNeeded(
            MakeMock(MakeStruct({hidden}, {arrow::field("s", hidden->type(), true)})), target);
        ASSERT_OK_AND_ASSIGN(BatchReader::ReadBatch out, reader->NextBatch());
        ScopeGuard g([&]() { ReaderUtils::ReleaseReadBatch(std::move(out)); });
        EXPECT_FALSE(ImportSchemaFromC(out.second.get())->field(0)->type()->field(0)->nullable());
        reader->Close();
    }
    {
        auto reader = SchemaNormalizeBatchReader::ApplyIfNeeded(
            MakeMock(MakeStruct({visible}, {arrow::field("s", visible->type(), true)})), target);
        auto res = reader->NextBatch();
        ASSERT_FALSE(res.ok());
        ASSERT_EQ(res.status().code(), StatusCode::Invalid);
        // Terminal error contract.
        auto res2 = reader->NextBatch();
        ASSERT_FALSE(res2.ok());
        ASSERT_EQ(res2.status().code(), StatusCode::Invalid);
    }
    // CheckNullabilityMatch recurses into LARGE_LIST and validates MAP entries/keys.
    {
        auto ll_target = arrow::schema({arrow::field(
            "ll", arrow::large_list(arrow::field("item", arrow::int32(), false)), true)});
        auto ll_bad =
            MakeStruct({JsonArray(arrow::large_list(arrow::field("element", arrow::int32(), true)),
                                  "[[1, null]]")},
                       {arrow::field("ll",
                                     arrow::large_list(arrow::field(
                                         "element", arrow::int32(), true,
                                         arrow::key_value_metadata({"PARQUET:field_id"}, {"7"}))),
                                     true)});
        auto reader_bad = SchemaNormalizeBatchReader::ApplyIfNeeded(MakeMock(ll_bad), ll_target);
        auto res = reader_bad->NextBatch();
        ASSERT_FALSE(res.ok());
        ASSERT_EQ(res.status().code(), StatusCode::Invalid);

        auto ll_ok =
            MakeStruct({JsonArray(arrow::large_list(arrow::field("element", arrow::int32(), true)),
                                  "[[1, 2]]")},
                       {arrow::field("ll",
                                     arrow::large_list(arrow::field(
                                         "element", arrow::int32(), true,
                                         arrow::key_value_metadata({"PARQUET:field_id"}, {"7"}))),
                                     true)});
        auto reader_ok = SchemaNormalizeBatchReader::ApplyIfNeeded(MakeMock(ll_ok), ll_target);
        ASSERT_OK_AND_ASSIGN(BatchReader::ReadBatch out, reader_ok->NextBatch());
        ScopeGuard g([&]() { ReaderUtils::ReleaseReadBatch(std::move(out)); });
        auto elem = ImportSchemaFromC(out.second.get())->field(0)->type()->field(0);
        EXPECT_EQ(elem->name(), "item");
        EXPECT_FALSE(elem->nullable());
        EXPECT_FALSE(HasMetadataKeyRecursive(*elem, "PARQUET:field_id"));
        reader_ok->Close();
    }
    // LARGE_LIST<MAP<...>> validates non-nullable entries and keys.
    {
        auto map_type = arrow::map(arrow::utf8(), arrow::int32());
        auto ll_map_target = arrow::schema({arrow::field("lm", arrow::large_list(map_type), true)});
        auto keys = JsonArray(arrow::utf8(), R"(["k"])");
        auto vals = JsonArray(arrow::int32(), "[1]");
        auto entries_nullable_field =
            arrow::field("entries",
                         arrow::struct_({arrow::field("key", arrow::utf8(), true),
                                         arrow::field("value", arrow::int32(), true)}),
                         /*nullable=*/true);
        auto map_nullable_type =
            std::make_shared<arrow::MapType>(entries_nullable_field, /*keys_sorted=*/false);
        auto offsets = JsonArray(arrow::int32(), "[0, 1]");
        auto ll_offsets = JsonArray(arrow::int64(), "[0, 1]");

        auto entries_ok = arrow::ArrayData::Make(entries_nullable_field->type(), 1, {nullptr},
                                                 {keys->data(), vals->data()}, /*null_count=*/0);
        auto map_ok =
            arrow::ArrayData::Make(map_nullable_type, 1, {nullptr, offsets->data()->buffers[1]},
                                   {entries_ok}, /*null_count=*/0);
        auto ll_ok = arrow::ArrayData::Make(arrow::large_list(map_nullable_type), 1,
                                            {nullptr, ll_offsets->data()->buffers[1]}, {map_ok},
                                            /*null_count=*/0);
        auto src_ok = MakeStruct({arrow::MakeArray(ll_ok)},
                                 {arrow::field("lm", arrow::large_list(map_nullable_type), true)});
        auto reader_ok = SchemaNormalizeBatchReader::ApplyIfNeeded(MakeMock(src_ok), ll_map_target);
        ASSERT_OK_AND_ASSIGN(BatchReader::ReadBatch out, reader_ok->NextBatch());
        ScopeGuard g([&]() { ReaderUtils::ReleaseReadBatch(std::move(out)); });
        auto out_mt = checked_pointer_cast<arrow::MapType>(
            ImportSchemaFromC(out.second.get())->field(0)->type()->field(0)->type());
        EXPECT_FALSE(out_mt->value_field()->nullable());
        EXPECT_FALSE(out_mt->key_field()->nullable());
        reader_ok->Close();

        // Mutate an exported C ArrowArray so entries/key has a physical null without aborting in
        // arrow::MapArray::SetData() during test construction.
        class RawBatchReader final : public BatchReader {
         public:
            RawBatchReader(std::shared_ptr<arrow::StructArray> arr,
                           std::shared_ptr<arrow::Buffer> null_bitmap, bool null_key)
                : arr_(std::move(arr)), null_bitmap_(std::move(null_bitmap)), null_key_(null_key) {}
            Result<ReadBatch> NextBatch() override {
                if (done_) return MakeEofBatch();
                done_ = true;
                auto ca = std::make_unique<ArrowArray>();
                auto cs = std::make_unique<ArrowSchema>();
                EXPECT_TRUE(arrow::ExportArray(*arr_, ca.get(), cs.get()).ok());
                ArrowArray* entries_c = ca->children[0]->children[0]->children[0];
                ArrowArray* target_c = null_key_ ? entries_c->children[0] : entries_c;
                target_c->null_count = 1;
                target_c->buffers[0] = null_bitmap_->data();
                return std::make_pair(std::move(ca), std::move(cs));
            }
            std::shared_ptr<Metrics> GetReaderMetrics() const override {
                return nullptr;
            }
            void Close() override {}

         private:
            std::shared_ptr<arrow::StructArray> arr_;
            std::shared_ptr<arrow::Buffer> null_bitmap_;
            bool null_key_;
            bool done_ = false;
        };

        auto null_bitmap = JsonArray(arrow::boolean(), "[false]")->data()->buffers[1];
        for (bool null_key : {false, true}) {
            auto reader_bad = SchemaNormalizeBatchReader::ApplyIfNeeded(
                std::make_unique<RawBatchReader>(src_ok, null_bitmap, null_key), ll_map_target);
            auto res = reader_bad->NextBatch();
            ASSERT_FALSE(res.ok());
            ASSERT_EQ(res.status().code(), StatusCode::Invalid);
        }
    }
}

TEST(SchemaNormalizeBatchReaderTest, NextBatchWithBitmapFiltersNullabilityCheck) {
    auto target = arrow::schema({arrow::field("v", arrow::int32(), false)});
    auto src = MakeStruct({JsonArray(arrow::int32(), "[10, null, 30]")},
                          {arrow::field("v", arrow::int32(), true)});

    class BitmapReader final : public BatchReader {
     public:
        BitmapReader(std::shared_ptr<arrow::StructArray> arr, RoaringBitmap32 bitmap)
            : arr_(std::move(arr)), bitmap_(std::move(bitmap)) {}
        Result<ReadBatch> NextBatch() override {
            return MakeEofBatch();
        }
        Result<ReadBatchWithBitmap> NextBatchWithBitmap() override {
            if (done_) return MakeEofBatchWithBitmap();
            done_ = true;
            auto ca = std::make_unique<ArrowArray>();
            auto cs = std::make_unique<ArrowSchema>();
            EXPECT_TRUE(arrow::ExportArray(*arr_, ca.get(), cs.get()).ok());
            return std::make_pair(std::make_pair(std::move(ca), std::move(cs)), bitmap_);
        }
        std::shared_ptr<Metrics> GetReaderMetrics() const override {
            return nullptr;
        }
        void Close() override {}

     private:
        std::shared_ptr<arrow::StructArray> arr_;
        RoaringBitmap32 bitmap_;
        bool done_ = false;
    };

    {
        auto reader = SchemaNormalizeBatchReader::ApplyIfNeeded(
            std::make_unique<BitmapReader>(src, RoaringBitmap32::From({0, 2})), target);
        ASSERT_OK_AND_ASSIGN(BatchReader::ReadBatchWithBitmap out, reader->NextBatchWithBitmap());
        ScopeGuard g([&]() { ReaderUtils::ReleaseReadBatch(std::move(out.first)); });
        EXPECT_EQ(out.second, RoaringBitmap32::From({0, 2}));
        EXPECT_FALSE(ImportSchemaFromC(out.first.second.get())->field(0)->nullable());
        reader->Close();
    }
    {
        auto reader = SchemaNormalizeBatchReader::ApplyIfNeeded(
            std::make_unique<BitmapReader>(src, RoaringBitmap32{}), target);
        ASSERT_OK_AND_ASSIGN(BatchReader::ReadBatchWithBitmap out, reader->NextBatchWithBitmap());
        ScopeGuard g([&]() { ReaderUtils::ReleaseReadBatch(std::move(out.first)); });
        EXPECT_TRUE(out.second.IsEmpty());
        EXPECT_FALSE(ImportSchemaFromC(out.first.second.get())->field(0)->nullable());
        reader->Close();
    }
    {
        auto reader = SchemaNormalizeBatchReader::ApplyIfNeeded(
            std::make_unique<BitmapReader>(src, RoaringBitmap32::From({0, 1})), target);
        auto res = reader->NextBatchWithBitmap();
        ASSERT_FALSE(res.ok());
        ASSERT_EQ(res.status().code(), StatusCode::Invalid);
    }
}

TEST(SchemaNormalizeBatchReaderTest, StripsNestedPhysicalMetadataOnTargetTypeMismatch) {
    auto target = arrow::schema({
        arrow::field("s", arrow::utf8(), true),
        arrow::field("l", arrow::large_list(arrow::field("item", arrow::int32(), true)), true),
    });
    auto src = MakeStruct(
        {JsonArray(arrow::struct_({arrow::field("a", arrow::int32(), true)}), "[[1]]"),
         JsonArray(arrow::list(arrow::field("element", arrow::int32(), true)), "[[2]]")},
        {arrow::field("s",
                      arrow::struct_(
                          {arrow::field("a", arrow::int32(), true,
                                        arrow::key_value_metadata({"PARQUET:field_id"}, {"10"}))}),
                      true),
         arrow::field(
             "l",
             arrow::list(arrow::field("element", arrow::int32(), true,
                                      arrow::key_value_metadata({"PARQUET:field_id"}, {"11"}))),
             true)});
    auto reader = SchemaNormalizeBatchReader::ApplyIfNeeded(MakeMock(src), target);
    ASSERT_OK_AND_ASSIGN(BatchReader::ReadBatch out, reader->NextBatch());
    ScopeGuard g([&]() { ReaderUtils::ReleaseReadBatch(std::move(out)); });
    auto schema = ImportSchemaFromC(out.second.get());
    EXPECT_FALSE(HasMetadataKeyRecursive(*schema->field(0), "PARQUET:field_id"));
    EXPECT_FALSE(HasMetadataKeyRecursive(*schema->field(1), "PARQUET:field_id"));
    reader->Close();
}

TEST(SchemaNormalizeBatchReaderTest, ClosesOnceAndLatchesUpstreamAndNormalizeErrors) {
    class CountingErrorReader final : public BatchReader {
     public:
        CountingErrorReader(std::optional<Status> err, std::shared_ptr<arrow::StructArray> batch)
            : err_(std::move(err)), batch_(std::move(batch)) {}
        Result<ReadBatch> NextBatch() override {
            if (err_) return *err_;
            auto ca = std::make_unique<ArrowArray>();
            auto cs = std::make_unique<ArrowSchema>();
            EXPECT_TRUE(arrow::ExportArray(*batch_, ca.get(), cs.get()).ok());
            return std::make_pair(std::move(ca), std::move(cs));
        }
        Result<ReadBatchWithBitmap> NextBatchWithBitmap() override {
            if (err_) return *err_;
            return BatchReader::NextBatchWithBitmap();
        }
        std::shared_ptr<Metrics> GetReaderMetrics() const override {
            return nullptr;
        }
        void Close() override {
            ++close_count_;
        }
        int close_count_ = 0;

     private:
        std::optional<Status> err_;
        std::shared_ptr<arrow::StructArray> batch_;
    };

    auto target = arrow::schema({arrow::field("v", arrow::int32(), false)});
    // Upstream NextBatch failure.
    {
        auto raw = std::make_unique<CountingErrorReader>(Status::IOError("boom"), nullptr);
        auto* raw_ptr = raw.get();
        auto reader = SchemaNormalizeBatchReader::ApplyIfNeeded(std::move(raw), target);
        auto r1 = reader->NextBatch();
        auto r2 = reader->NextBatch();
        reader->Close();
        EXPECT_EQ(r1.status().code(), StatusCode::IOError);
        EXPECT_EQ(r2.status().ToString(), r1.status().ToString());
        EXPECT_EQ(raw_ptr->close_count_, 1);
    }
    // Upstream NextBatchWithBitmap failure.
    {
        auto raw = std::make_unique<CountingErrorReader>(Status::IOError("boom_bm"), nullptr);
        auto* raw_ptr = raw.get();
        auto reader = SchemaNormalizeBatchReader::ApplyIfNeeded(std::move(raw), target);
        auto r1 = reader->NextBatchWithBitmap();
        auto r2 = reader->NextBatchWithBitmap();
        reader->Close();
        EXPECT_EQ(r1.status().code(), StatusCode::IOError);
        EXPECT_EQ(r2.status().ToString(), r1.status().ToString());
        EXPECT_EQ(raw_ptr->close_count_, 1);
    }
    // Normalize failure.
    {
        auto bad_batch = MakeStruct({JsonArray(arrow::int32(), "[null]")},
                                    {arrow::field("v", arrow::int32(), true)});
        auto raw = std::make_unique<CountingErrorReader>(std::nullopt, bad_batch);
        auto* raw_ptr = raw.get();
        auto reader = SchemaNormalizeBatchReader::ApplyIfNeeded(std::move(raw), target);
        auto r1 = reader->NextBatch();
        auto r2 = reader->NextBatch();
        reader->Close();
        EXPECT_EQ(r1.status().code(), StatusCode::Invalid);
        EXPECT_EQ(r2.status().ToString(), r1.status().ToString());
        EXPECT_EQ(raw_ptr->close_count_, 1);
    }
}

TEST(SchemaNormalizeBatchReaderTest, MovedChildSchemaRemainsValidAfterRootRelease) {
    ASSERT_OK_AND_ASSIGN(auto geo_field, GeospatialType::GeometryField("geom", "OGC:CRS84", true));
    auto target = arrow::schema({geo_field});
    auto src = MakeStruct({JsonArray(arrow::binary(), R"(["wkb"])")},
                          {arrow::field("geom", arrow::binary(), true,
                                        arrow::key_value_metadata({"PARQUET:field_id"}, {"0"}))});
    auto reader = SchemaNormalizeBatchReader::ApplyIfNeeded(MakeMock(src), target);
    ASSERT_OK_AND_ASSIGN(BatchReader::ReadBatch out, reader->NextBatch());
    ArrowSchema moved_child;
    ArrowSchemaMove(out.second->children[0], &moved_child);
    ScopeGuard moved_guard([&]() { ArrowSchemaRelease(&moved_child); });
    ReaderUtils::ReleaseReadBatch(std::move(out));
    reader.reset();
    auto imported = arrow::ImportField(&moved_child);
    ASSERT_TRUE(imported.ok()) << imported.status().ToString();
    EXPECT_TRUE(imported.ValueOrDie()->Equals(*geo_field, /*check_metadata=*/true));
}

TEST(SchemaNormalizeBatchReaderTest, EndToEndMixedParquetFieldIdThroughTableRead) {
    auto dir = UniqueTestDirectory::Create();
    ASSERT_TRUE(dir);
    auto fs = dir->GetFileSystem();
    auto base_schema = arrow::schema(
        {arrow::field("id", arrow::int32(), true), arrow::field("name", arrow::utf8(), true)});
    auto schema_with_ids =
        arrow::schema({arrow::field("id", arrow::int32(), true,
                                    arrow::key_value_metadata({DataField::FIELD_ID}, {"0"})),
                       arrow::field("name", arrow::utf8(), true,
                                    arrow::key_value_metadata({DataField::FIELD_ID}, {"1"}))});
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<Catalog> catalog,
                         Catalog::Create(dir->Str(), {{Options::FILE_FORMAT, "parquet"}}));
    ASSERT_OK(catalog->CreateDatabase("db", {}, false));
    ArrowSchema c_table_schema;
    ArrowSchemaMarkReleased(&c_table_schema);
    ScopeGuard table_guard([&c_table_schema]() { ArrowSchemaRelease(&c_table_schema); });
    ASSERT_TRUE(arrow::ExportSchema(*base_schema, &c_table_schema).ok());
    ASSERT_OK(catalog->CreateTable(Identifier("db", "tbl"), &c_table_schema, {}, {},
                                   {{Options::FILE_FORMAT, "parquet"}}, false));
    const std::string table_path = PathUtil::JoinPath(dir->Str(), "db.db/tbl");
    const std::string bucket_path = PathUtil::JoinPath(table_path, "bucket-0");
    ASSERT_OK(fs->Mkdirs(bucket_path));
    int64_t size1 = 0, size2 = 0;
    ASSERT_OK(WriteParquetFile(
        fs, PathUtil::JoinPath(bucket_path, "data-with-id.parquet"), schema_with_ids,
        MakeStruct({JsonArray(arrow::int32(), "[1, 2]"), JsonArray(arrow::utf8(), R"(["a", "b"])")},
                   schema_with_ids->fields()),
        &size1));
    ASSERT_OK(WriteParquetFile(
        fs, PathUtil::JoinPath(bucket_path, "data-no-id.parquet"), base_schema,
        MakeStruct({JsonArray(arrow::int32(), "[3, 4]"), JsonArray(arrow::utf8(), R"(["c", "d"])")},
                   base_schema->fields()),
        &size2));
    ASSERT_OK_AND_ASSIGN(
        auto m1, DataFileMeta::ForAppend("data-with-id.parquet", size1, 2,
                                         SimpleStats::EmptyStats(), 0, 1, 0, {}, {}, {}, {}, {}));
    ASSERT_OK_AND_ASSIGN(
        auto m2, DataFileMeta::ForAppend("data-no-id.parquet", size2, 2, SimpleStats::EmptyStats(),
                                         2, 3, 0, {}, {}, {}, {}, {}));
    ASSERT_OK_AND_ASSIGN(auto split,
                         DataSplitImpl::Builder(BinaryRow::EmptyRow(), 0, bucket_path, {m1, m2})
                             .WithSnapshot(1)
                             .RawConvertible(true)
                             .Build());
    ASSERT_OK_AND_ASSIGN(auto ctx,
                         ReadContextBuilder(table_path).AddOption("read.batch-size", "2").Finish());
    ASSERT_OK_AND_ASSIGN(auto table_read, TableRead::Create(std::move(ctx)));
    ASSERT_OK_AND_ASSIGN(auto reader, table_read->CreateReader(split));
    std::vector<std::shared_ptr<arrow::Schema>> schemas;
    int64_t rows = 0;
    for (;;) {
        ASSERT_OK_AND_ASSIGN(BatchReader::ReadBatch batch, reader->NextBatch());
        if (BatchReader::IsEofBatch(batch)) break;
        auto imported = arrow::ImportArray(batch.first.get(), batch.second.get());
        ASSERT_TRUE(imported.ok()) << imported.status().ToString();
        auto arr = checked_pointer_cast<arrow::StructArray>(imported.ValueOrDie());
        ASSERT_TRUE(arr->ValidateFull().ok());
        rows += arr->length();
        schemas.push_back(std::make_shared<arrow::Schema>(arr->struct_type()->fields()));
    }
    reader->Close();
    ASSERT_EQ(rows, 4);
    ASSERT_GE(schemas.size(), 2u);
    for (const auto& s : schemas) {
        ASSERT_TRUE(schemas[0]->Equals(*s, /*check_metadata=*/true));
        for (const auto& f : s->fields()) {
            ASSERT_FALSE(HasMetadataKeyRecursive(*f, "PARQUET:field_id"));
            ASSERT_FALSE(HasMetadataKeyRecursive(*f, ArrowUtils::kArrowSchemaMetadataKey));
        }
    }
    ASSERT_EQ(schemas[0]->field(0)->name(), SpecialFields::ValueKind().Name());
    ASSERT_EQ(schemas[0]->field(1)->metadata()->Get(DataField::FIELD_ID).ValueOr(""), "0");
    ASSERT_EQ(schemas[0]->field(2)->metadata()->Get(DataField::FIELD_ID).ValueOr(""), "1");
}

}  // namespace paimon::test
