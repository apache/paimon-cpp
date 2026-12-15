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

#include <algorithm>
#include <cstdint>
#include <map>
#include <memory>
#include <set>
#include <string>
#include <utility>
#include <vector>

#include "arrow/c/bridge.h"
#include "arrow/c/helpers.h"
#include "arrow/ipc/json_simple.h"
#include "gtest/gtest.h"
#include "paimon/common/global_index/bitmap/bitmap_global_index_format.h"
#include "paimon/common/global_index/bitmap/bitmap_global_index_writer.h"
#include "paimon/common/global_index/key_serializer.h"
#include "paimon/common/global_index/multivalue/multi_value_bitmap_index_reader.h"
#include "paimon/common/global_index/multivalue/multi_value_global_indexer.h"
#include "paimon/common/global_index/multivalue/multi_value_index_file_meta.h"
#include "paimon/common/global_index/sorted_index_file_meta.h"
#include "paimon/common/predicate/predicate_filter.h"
#include "paimon/common/predicate/predicate_validator.h"
#include "paimon/common/types/data_field.h"
#include "paimon/common/utils/scope_guard.h"
#include "paimon/core/global_index/global_index_file_manager.h"
#include "paimon/data/decimal.h"
#include "paimon/data/timestamp.h"
#include "paimon/global_index/global_indexer_factory.h"
#include "paimon/predicate/predicate_builder.h"
#include "paimon/testing/mock/mock_index_path_factory.h"
#include "paimon/testing/utils/testharness.h"

namespace paimon::test {
namespace {

Literal StringLiteral(const std::string& value) {
    return Literal(FieldType::STRING, value.data(), value.size());
}

Literal BinaryLiteral(const std::string& value) {
    return Literal(FieldType::BINARY, value.data(), value.size());
}

std::set<int64_t> CollectRowIds(const std::shared_ptr<GlobalIndexResult>& result) {
    EXPECT_TRUE(result != nullptr);
    std::set<int64_t> ids;
    EXPECT_OK_AND_ASSIGN(std::unique_ptr<GlobalIndexResult::Iterator> iter,
                         result->CreateIterator());
    while (iter->HasNext()) {
        ids.insert(iter->Next());
    }
    return ids;
}

}  // namespace

class MultiValueGlobalIndexTest : public ::testing::Test {
 protected:
    void SetUp() override {
        pool_ = GetDefaultPool();
        test_dir_ = UniqueTestDirectory::Create("local");
        ASSERT_TRUE(test_dir_);
        file_manager_ = std::make_shared<GlobalIndexFileManager>(
            test_dir_->GetFileSystem(), std::make_shared<MockIndexPathFactory>(test_dir_->Str()),
            /*checkpoint_path_factory=*/nullptr);
        ASSERT_OK_AND_ASSIGN(compression_factory_,
                             BlockCompressionFactory::Create(BlockCompressionType::NONE));
    }

    Result<GlobalIndexIOMeta> WriteRowArrayMultiValueFile(
        const std::vector<int32_t>& child_field_ids,
        const std::vector<std::pair<std::shared_ptr<Bytes>, std::vector<int64_t>>>& entries,
        int64_t total_row_count) {
        std::map<std::string, RoaringBitmap64> sorted_entries;
        RoaringBitmap64 non_null_rows;
        for (const auto& [key_bytes, row_ids] : entries) {
            std::string key(key_bytes->data(), key_bytes->size());
            auto& bitmap = sorted_entries[key];
            for (int64_t row_id : row_ids) {
                bitmap.Add(row_id);
                non_null_rows.Add(row_id);
            }
        }

        PAIMON_ASSIGN_OR_RAISE(std::string file_name, file_manager_->NewPath("multivalue"));
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<OutputStream> out_unique,
                               file_manager_->NewOutputStream(file_name));
        std::shared_ptr<OutputStream> out(std::move(out_unique));
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<BitmapGlobalIndexFormat::StreamingWriter> writer,
                               BitmapGlobalIndexFormat::StreamingWriter::Create(
                                   out, /*dictionary_block_size=*/64, compression_factory_, pool_));

        std::shared_ptr<Bytes> first_key;
        std::shared_ptr<Bytes> last_key;
        for (const auto& [key_str, bitmap] : sorted_entries) {
            std::shared_ptr<Bytes> key_bytes = Bytes::AllocateBytes(key_str, pool_.get());
            if (!first_key) {
                first_key = key_bytes;
            }
            last_key = key_bytes;
            PAIMON_RETURN_NOT_OK(
                writer->Write(BitmapGlobalIndexFormat::SerializedKey(key_bytes), bitmap));
        }

        RoaringBitmap64 null_rows;
        for (int64_t r = 0; r < total_row_count; ++r) {
            if (!non_null_rows.Contains(r)) {
                null_rows.Add(r);
            }
        }
        PAIMON_RETURN_NOT_OK(writer->Finish(null_rows, non_null_rows));
        PAIMON_ASSIGN_OR_RAISE(int64_t file_size, file_manager_->GetFileSize(file_name));

        SortedIndexFileMeta sorted_meta(first_key, last_key, !null_rows.IsEmpty());
        std::shared_ptr<Bytes> bounds = sorted_meta.Serialize(pool_.get());
        MultiValueIndexFileMeta mv_meta(child_field_ids, bounds);
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<Bytes> wrapped_meta, mv_meta.Serialize(pool_.get()));
        return GlobalIndexIOMeta(file_name, file_size, total_row_count, wrapped_meta);
    }

    Result<GlobalIndexIOMeta> WriteScalarMultiValueFile(const std::string& json,
                                                        const std::vector<int64_t>& row_ids) {
        std::shared_ptr<arrow::Field> field = arrow::field("tag", arrow::utf8());
        std::shared_ptr<arrow::StructType> struct_type =
            std::static_pointer_cast<arrow::StructType>(arrow::struct_({field}));
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<BitmapGlobalIndexWriter> writer,
                               BitmapGlobalIndexWriter::Create(
                                   field->name(), struct_type, file_manager_,
                                   /*dictionary_block_size=*/32, compression_factory_, pool_));
        std::shared_ptr<arrow::Array> array =
            arrow::ipc::internal::json::ArrayFromJSON(struct_type, json).ValueOrDie();
        ArrowArray c_array;
        EXPECT_TRUE(arrow::ExportArray(*array, &c_array).ok());
        PAIMON_RETURN_NOT_OK(writer->AddBatch(&c_array, std::vector<int64_t>(row_ids)));
        PAIMON_ASSIGN_OR_RAISE(std::vector<GlobalIndexIOMeta> metas, writer->Finish());
        EXPECT_EQ(metas.size(), 1u);
        return metas[0];
    }

    std::shared_ptr<MemoryPool> pool_;
    std::unique_ptr<UniqueTestDirectory> test_dir_;
    std::shared_ptr<GlobalIndexFileManager> file_manager_;
    std::shared_ptr<BlockCompressionFactory> compression_factory_;
};

TEST_F(MultiValueGlobalIndexTest, TestMultiValueIndexFileMetaRoundTripAndValidation) {
    std::shared_ptr<Bytes> bounds = Bytes::AllocateBytes("bounds-payload", pool_.get());
    MultiValueIndexFileMeta meta({10, 20, 30}, bounds);
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Bytes> encoded, meta.Serialize(pool_.get()));

    // Verify big-endian version=1 and count=3 layout.
    ASSERT_EQ(static_cast<uint8_t>(encoded->data()[3]), 1u);
    ASSERT_EQ(static_cast<uint8_t>(encoded->data()[7]), 3u);

    ASSERT_OK_AND_ASSIGN(MultiValueIndexFileMeta decoded,
                         MultiValueIndexFileMeta::Deserialize(encoded, pool_.get()));
    ASSERT_EQ(decoded.IndexedChildFieldIds(), (std::vector<int32_t>{10, 20, 30}));
    ASSERT_EQ(std::string(decoded.Bounds()->data(), decoded.Bounds()->size()), "bounds-payload");

    ASSERT_OK_AND_ASSIGN(bool has_20, MultiValueIndexFileMeta::ContainsChild(encoded, 20));
    ASSERT_TRUE(has_20);
    ASSERT_OK_AND_ASSIGN(bool has_99, MultiValueIndexFileMeta::ContainsChild(encoded, 99));
    ASSERT_FALSE(has_99);

    // Truncated / bad version / invalid count.
    ASSERT_NOK_WITH_MSG(MultiValueIndexFileMeta::Deserialize(nullptr, pool_.get()), "Truncated");
    std::shared_ptr<Bytes> short_buf = Bytes::AllocateBytes("1234", pool_.get());
    ASSERT_NOK_WITH_MSG(MultiValueIndexFileMeta::ContainsChild(short_buf, 10), "Truncated");

    std::shared_ptr<Bytes> bad_ver = Bytes::AllocateBytes(encoded->size(), pool_.get());
    std::memcpy(bad_ver->data(), encoded->data(), encoded->size());
    bad_ver->data()[3] = 2;
    ASSERT_NOK_WITH_MSG(MultiValueIndexFileMeta::Deserialize(bad_ver, pool_.get()),
                        "Unsupported multivalue metadata version");

    std::shared_ptr<Bytes> no_bounds = Bytes::AllocateBytes(12, pool_.get());
    std::memset(no_bounds->data(), 0, 12);
    no_bounds->data()[3] = 1;  // version = 1
    no_bounds->data()[7] = 1;  // count = 1, 0 bytes left for bounds
    ASSERT_NOK_WITH_MSG(MultiValueIndexFileMeta::Deserialize(no_bounds, pool_.get()),
                        "Invalid multivalue field count");
}

TEST_F(MultiValueGlobalIndexTest, TestFactoryRegistrationAndScalarArrayQueries) {
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<GlobalIndexer> indexer,
                         GlobalIndexerFactory::Get("multivalue", /*options=*/{}));
    ASSERT_NE(indexer, nullptr);

    // Write side is intentionally NotImplemented.
    ASSERT_TRUE(indexer->CreateWriter("tags", nullptr, nullptr, pool_).status().IsNotImplemented());

    ASSERT_OK_AND_ASSIGN(
        GlobalIndexIOMeta file_meta,
        WriteScalarMultiValueFile(R"([["alpha"], ["alpha"], ["beta"], ["beta"], ["gamma"]])",
                                  {0, 1, 0, 2, 2}));

    DataField tags_field(0, arrow::field("tags", arrow::list(arrow::utf8())));
    auto schema = DataField::ConvertDataFieldsToArrowSchema({tags_field});
    ArrowSchema c_schema;
    ASSERT_TRUE(arrow::ExportSchema(*schema, &c_schema).ok());
    ScopeGuard guard([&]() { ArrowSchemaRelease(&c_schema); });

    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<GlobalIndexReader> reader,
        indexer->CreateReader(&c_schema, file_manager_, {file_meta}, /*total_row_count=*/4,
                              /*row_ranges=*/std::nullopt, pool_));
    ASSERT_EQ(reader->GetIndexType(), "multivalue");

    // Scalar predicates must return unsupported (nullptr).
    ASSERT_OK_AND_ASSIGN(auto eq_res, reader->VisitEqual(StringLiteral("alpha")));
    ASSERT_EQ(eq_res, nullptr);
    ASSERT_OK_AND_ASSIGN(auto is_null_res, reader->VisitIsNull());
    ASSERT_EQ(is_null_res, nullptr);

    // ArrayContains
    ASSERT_OK_AND_ASSIGN(auto contains_alpha, reader->VisitArrayContains(StringLiteral("alpha")));
    ASSERT_EQ(CollectRowIds(contains_alpha), (std::set<int64_t>{0, 1}));
    ASSERT_OK_AND_ASSIGN(auto contains_null,
                         reader->VisitArrayContains(Literal(FieldType::STRING)));
    ASSERT_TRUE(CollectRowIds(contains_null).empty());

    // ArraysOverlap
    ASSERT_OK_AND_ASSIGN(auto overlap_res, reader->VisitArraysOverlap({Literal(FieldType::STRING),
                                                                       StringLiteral("alpha"),
                                                                       StringLiteral("gamma")}));
    ASSERT_EQ(CollectRowIds(overlap_res), (std::set<int64_t>{0, 1, 2}));
    ASSERT_OK_AND_ASSIGN(auto overlap_empty, reader->VisitArraysOverlap({}));
    ASSERT_TRUE(CollectRowIds(overlap_empty).empty());

    // ArrayContainsAll
    ASSERT_OK_AND_ASSIGN(auto contains_all, reader->VisitArrayContainsAll({StringLiteral("beta"),
                                                                           StringLiteral("gamma"),
                                                                           StringLiteral("beta")}));
    ASSERT_EQ(CollectRowIds(contains_all), (std::set<int64_t>{2}));
    ASSERT_OK_AND_ASSIGN(
        auto contains_all_null,
        reader->VisitArrayContainsAll({StringLiteral("alpha"), Literal(FieldType::STRING)}));
    ASSERT_TRUE(CollectRowIds(contains_all_null).empty());
    ASSERT_OK_AND_ASSIGN(auto contains_all_empty, reader->VisitArrayContainsAll({}));
    ASSERT_EQ(contains_all_empty, nullptr);
}

TEST_F(MultiValueGlobalIndexTest, TestArrayOfRowQueriesAllTypesAndGuards) {
    DataField tag_id_field(11, arrow::field("tag_id", arrow::int64()));
    DataField tag_key_field(12, arrow::field("tag_key", arrow::utf8()));
    DataField stamp_ns_field(13, arrow::field("stamp_ns", arrow::timestamp(arrow::TimeUnit::NANO)));
    DataField stamp_ms_field(14,
                             arrow::field("stamp_ms", arrow::timestamp(arrow::TimeUnit::MILLI)));
    DataField amount_field(15, arrow::field("amount", arrow::decimal128(10, 2)));
    DataField raw_field(16, arrow::field("raw", arrow::binary()));
    DataField unindexed_field(17, arrow::field("unindexed", arrow::utf8()));

    auto struct_type = DataField::ConvertDataFieldsToArrowStructType(
        {tag_id_field, tag_key_field, stamp_ns_field, stamp_ms_field, amount_field, raw_field,
         unindexed_field});
    DataField tags_field(0, arrow::field("tags", arrow::list(struct_type)));

    ASSERT_OK_AND_ASSIGN(auto i64_ser,
                         MultiValueBitmapIndexReader::CreateChildSerializer(arrow::int64(), pool_));
    ASSERT_OK_AND_ASSIGN(auto str_ser,
                         MultiValueBitmapIndexReader::CreateChildSerializer(arrow::utf8(), pool_));
    ASSERT_OK_AND_ASSIGN(auto ts9_ser, MultiValueBitmapIndexReader::CreateChildSerializer(
                                           arrow::timestamp(arrow::TimeUnit::NANO), pool_));
    ASSERT_OK_AND_ASSIGN(auto ts3_ser, MultiValueBitmapIndexReader::CreateChildSerializer(
                                           arrow::timestamp(arrow::TimeUnit::MILLI), pool_));
    ASSERT_OK_AND_ASSIGN(auto dec_ser, MultiValueBitmapIndexReader::CreateChildSerializer(
                                           arrow::decimal128(10, 2), pool_));
    ASSERT_OK_AND_ASSIGN(
        auto bin_ser, MultiValueBitmapIndexReader::CreateChildSerializer(arrow::binary(), pool_));

    auto k = [&](int32_t fid, const KeySerializer& serializer, const Literal& lit) {
        EXPECT_OK_AND_ASSIGN(
            std::shared_ptr<Bytes> bytes,
            MultiValueBitmapIndexReader::EncodeFieldKey(fid, serializer, lit, pool_.get()));
        return bytes;
    };

    std::string bin_low("\x01\x7f", 2);
    std::string bin_high("\x01\x80", 2);
    std::vector<std::pair<std::shared_ptr<Bytes>, std::vector<int64_t>>> entries = {
        {k(11, *i64_ser, Literal(static_cast<int64_t>(10))), {0, 2}},
        {k(11, *i64_ser, Literal(static_cast<int64_t>(20))), {0, 1}},
        {k(12, *str_ser, StringLiteral("room")), {0, 1}},
        {k(12, *str_ser, StringLiteral("scene")), {0}},
        {k(13, *ts9_ser, Literal(Timestamp(0, 100))), {0}},
        {k(13, *ts9_ser, Literal(Timestamp(0, 200))), {1}},
        {k(14, *ts3_ser, Literal(Timestamp::FromEpochMillis(1000))), {0}},
        {k(15, *dec_ser, Literal(Decimal::FromUnscaledLong(1250, 10, 2))), {2}},
        {k(16, *bin_ser, BinaryLiteral(bin_low)), {0}},
        {k(16, *bin_ser, BinaryLiteral(bin_high)), {1}},
    };

    ASSERT_OK_AND_ASSIGN(
        GlobalIndexIOMeta file_meta,
        WriteRowArrayMultiValueFile({11, 12, 13, 14, 15, 16}, entries, /*total_row_count=*/4));

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<GlobalIndexer> indexer,
                         GlobalIndexerFactory::Get("multivalue", /*options=*/{}));
    auto schema = DataField::ConvertDataFieldsToArrowSchema({tags_field});
    ArrowSchema c_schema;
    ASSERT_TRUE(arrow::ExportSchema(*schema, &c_schema).ok());
    ScopeGuard guard([&]() { ArrowSchemaRelease(&c_schema); });

    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<GlobalIndexReader> reader,
        indexer->CreateReader(&c_schema, file_manager_, {file_meta}, /*total_row_count=*/4,
                              /*row_ranges=*/std::nullopt, pool_));

    // Direct scalar-array visits on ARRAY<ROW> must return nullptr.
    ASSERT_OK_AND_ASSIGN(auto direct_res, reader->VisitArrayContains(StringLiteral("room")));
    ASSERT_EQ(direct_res, nullptr);

    // BIGINT ARRAY_CONTAINS / ARRAYS_OVERLAP / ARRAY_CONTAINS_ALL
    ASSERT_OK_AND_ASSIGN(auto res, reader->VisitArrayField(11, Function::Type::ARRAY_CONTAINS,
                                                           {Literal(static_cast<int64_t>(10))}));
    ASSERT_EQ(CollectRowIds(res), (std::set<int64_t>{0, 2}));

    ASSERT_OK_AND_ASSIGN(res, reader->VisitArrayField(11, Function::Type::ARRAYS_OVERLAP,
                                                      {Literal(static_cast<int64_t>(10)),
                                                       Literal(static_cast<int64_t>(20))}));
    ASSERT_EQ(CollectRowIds(res), (std::set<int64_t>{0, 1, 2}));

    ASSERT_OK_AND_ASSIGN(res, reader->VisitArrayField(11, Function::Type::ARRAY_CONTAINS_ALL,
                                                      {Literal(static_cast<int64_t>(10)),
                                                       Literal(static_cast<int64_t>(20))}));
    ASSERT_EQ(CollectRowIds(res), (std::set<int64_t>{0}));

    // TIMESTAMP(9) preserves nanoseconds
    ASSERT_OK_AND_ASSIGN(res, reader->VisitArrayField(13, Function::Type::ARRAY_CONTAINS,
                                                      {Literal(Timestamp(0, 100))}));
    ASSERT_EQ(CollectRowIds(res), (std::set<int64_t>{0}));
    ASSERT_OK_AND_ASSIGN(res, reader->VisitArrayField(13, Function::Type::ARRAY_CONTAINS,
                                                      {Literal(Timestamp(0, 200))}));
    ASSERT_EQ(CollectRowIds(res), (std::set<int64_t>{1}));

    // TIMESTAMP(3) must decline a literal with sub-millisecond nanos instead of truncating.
    ASSERT_OK_AND_ASSIGN(res, reader->VisitArrayField(14, Function::Type::ARRAY_CONTAINS,
                                                      {Literal(Timestamp(1000, 123))}));
    ASSERT_EQ(res, nullptr);

    // DECIMAL rescaling (12.5 with scale 1 -> 12.50 with scale 2) succeeds; 12.505 declines.
    ASSERT_OK_AND_ASSIGN(res,
                         reader->VisitArrayField(15, Function::Type::ARRAY_CONTAINS,
                                                 {Literal(Decimal::FromUnscaledLong(125, 10, 1))}));
    ASSERT_EQ(CollectRowIds(res), (std::set<int64_t>{2}));
    ASSERT_OK_AND_ASSIGN(
        res, reader->VisitArrayField(15, Function::Type::ARRAY_CONTAINS,
                                     {Literal(Decimal::FromUnscaledLong(12505, 10, 3))}));
    ASSERT_EQ(res, nullptr);

    // BINARY unsigned byte order
    ASSERT_OK_AND_ASSIGN(res, reader->VisitArrayField(16, Function::Type::ARRAY_CONTAINS,
                                                      {BinaryLiteral(bin_high)}));
    ASSERT_EQ(CollectRowIds(res), (std::set<int64_t>{1}));

    // Unindexed / unknown child fields decline cleanly.
    ASSERT_OK_AND_ASSIGN(
        res, reader->VisitArrayField(17, Function::Type::ARRAY_CONTAINS, {StringLiteral("x")}));
    ASSERT_EQ(res, nullptr);
    ASSERT_OK_AND_ASSIGN(
        res, reader->VisitArrayField(999, Function::Type::ARRAY_CONTAINS, {StringLiteral("x")}));
    ASSERT_EQ(res, nullptr);
}

TEST_F(MultiValueGlobalIndexTest, TestMultiFileIndexedChildIntersection) {
    DataField f1(1, arrow::field("k1", arrow::int32()));
    DataField f2(2, arrow::field("k2", arrow::int32()));
    auto struct_type = DataField::ConvertDataFieldsToArrowStructType({f1, f2});
    ASSERT_OK_AND_ASSIGN(auto i32_ser,
                         MultiValueBitmapIndexReader::CreateChildSerializer(arrow::int32(), pool_));

    ASSERT_OK_AND_ASSIGN(auto k1_v1, MultiValueBitmapIndexReader::EncodeFieldKey(
                                         1, *i32_ser, Literal(1), pool_.get()));
    ASSERT_OK_AND_ASSIGN(auto k2_v2, MultiValueBitmapIndexReader::EncodeFieldKey(
                                         2, *i32_ser, Literal(2), pool_.get()));

    // File 1 indexes {1, 2}; File 2 indexes {2} only -> intersection is {2}.
    ASSERT_OK_AND_ASSIGN(GlobalIndexIOMeta file1,
                         WriteRowArrayMultiValueFile({1, 2}, {{k1_v1, {0}}, {k2_v2, {0}}}, 2));
    ASSERT_OK_AND_ASSIGN(GlobalIndexIOMeta file2,
                         WriteRowArrayMultiValueFile({2}, {{k2_v2, {1}}}, 2));

    ASSERT_OK_AND_ASSIGN(auto reader, MultiValueBitmapIndexReader::Create(
                                          file_manager_, {file1, file2}, struct_type,
                                          /*fallback_scan_max_size=*/0, /*total_row_count=*/2,
                                          pool_, /*executor=*/nullptr));
    ASSERT_EQ(reader->IndexedChildren(), (std::set<int32_t>{2}));

    ASSERT_OK_AND_ASSIGN(auto res_k1,
                         reader->VisitArrayField(1, Function::Type::ARRAY_CONTAINS, {Literal(1)}));
    ASSERT_EQ(res_k1, nullptr);
    ASSERT_OK_AND_ASSIGN(auto res_k2,
                         reader->VisitArrayField(2, Function::Type::ARRAY_CONTAINS, {Literal(2)}));
    ASSERT_EQ(CollectRowIds(res_k2), (std::set<int64_t>{0, 1}));
}

TEST_F(MultiValueGlobalIndexTest, TestArrayPredicateValidationAndRowEvaluation) {
    auto child_struct = arrow::struct_(
        {arrow::field("tag_id", arrow::int64()), arrow::field("tag_key", arrow::utf8())});
    auto schema = arrow::schema({arrow::field("id", arrow::int32()),
                                 arrow::field("tags", arrow::list(child_struct)),
                                 arrow::field("labels", arrow::list(arrow::utf8()))});

    auto p_child_contains = PredicateBuilder::ArrayFieldContains(
        1, "tags", "tag_id", FieldType::BIGINT, Literal(static_cast<int64_t>(20)));
    auto p_child_overlap =
        PredicateBuilder::ArrayFieldOverlap(1, "tags", "tag_key", FieldType::STRING,
                                            {StringLiteral("scene"), StringLiteral("missing")});
    auto p_child_all = PredicateBuilder::ArrayFieldContainsAll(
        1, "tags", "tag_id", FieldType::BIGINT,
        {Literal(static_cast<int64_t>(10)), Literal(static_cast<int64_t>(20))});
    auto p_scalar_contains =
        PredicateBuilder::ArrayContains(2, "labels", FieldType::STRING, StringLiteral("hot"));

    ASSERT_OK(PredicateValidator::ValidatePredicateWithSchema(*schema, p_child_contains));
    ASSERT_OK(PredicateValidator::ValidatePredicateWithSchema(*schema, p_child_overlap));
    ASSERT_OK(PredicateValidator::ValidatePredicateWithSchema(*schema, p_child_all));
    ASSERT_OK(PredicateValidator::ValidatePredicateWithSchema(*schema, p_scalar_contains));

    // Invalid child field name or wrong type must fail validation.
    auto p_bad_child = PredicateBuilder::ArrayFieldContains(1, "tags", "nope", FieldType::BIGINT,
                                                            Literal(static_cast<int64_t>(1)));
    ASSERT_NOK_WITH_MSG(PredicateValidator::ValidatePredicateWithSchema(*schema, p_bad_child),
                        "does not exist");
    auto p_non_list = PredicateBuilder::ArrayContains(0, "id", FieldType::INT, Literal(1));
    ASSERT_NOK_WITH_MSG(PredicateValidator::ValidatePredicateWithSchema(*schema, p_non_list),
                        "requires LIST type");

    auto batch = arrow::ipc::internal::json::ArrayFromJSON(arrow::struct_(schema->fields()), R"([
        [0, [[10, "room"], [20, "scene"]], ["hot", "new"]],
        [1, [[20, "room"]], ["cold"]],
        [2, null, null],
        [3, [null, [null, "scene"]], []],
        [4, [], ["hot"]]
    ])")
                     .ValueOrDie();

    auto eval = [&](const std::shared_ptr<Predicate>& pred) -> std::vector<char> {
        auto filter = std::dynamic_pointer_cast<PredicateFilter>(pred);
        EXPECT_TRUE(filter != nullptr);
        EXPECT_OK_AND_ASSIGN(std::vector<char> out,
                             filter->Test(*batch, arrow::default_memory_pool()));
        return out;
    };

    ASSERT_EQ(eval(p_child_contains), (std::vector<char>{1, 1, 0, 0, 0}));
    ASSERT_EQ(eval(p_child_overlap), (std::vector<char>{1, 0, 0, 1, 0}));
    ASSERT_EQ(eval(p_child_all), (std::vector<char>{1, 0, 0, 0, 0}));
    ASSERT_EQ(eval(p_scalar_contains), (std::vector<char>{1, 0, 0, 0, 1}));
}

TEST_F(MultiValueGlobalIndexTest, TestEmptyKeyShardInRowAndScalarArray) {
    // Mirrors Java MultiValueBitmapIndexWriter.finish(sourceRowCount) when a shard only contains
    // NULL arrays, empty arrays [], or [NULL] elements: SortedIndexFileMeta(null, null, false).
    auto write_empty_file = [&]() -> Result<std::pair<std::string, int64_t>> {
        PAIMON_ASSIGN_OR_RAISE(std::string file_name, file_manager_->NewPath("multivalue"));
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<OutputStream> out_unique,
                               file_manager_->NewOutputStream(file_name));
        std::shared_ptr<OutputStream> out(std::move(out_unique));
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<BitmapGlobalIndexFormat::StreamingWriter> writer,
                               BitmapGlobalIndexFormat::StreamingWriter::Create(
                                   out, /*dictionary_block_size=*/64, compression_factory_, pool_));
        PAIMON_RETURN_NOT_OK(writer->Finish(RoaringBitmap64(), RoaringBitmap64()));
        PAIMON_ASSIGN_OR_RAISE(int64_t file_size, file_manager_->GetFileSize(file_name));
        return std::make_pair(file_name, file_size);
    };

    {
        auto tag_id_field = DataField(3, arrow::field("tag_id", arrow::int64()));
        auto tag_key_field = DataField(4, arrow::field("tag_key", arrow::utf8()));
        auto struct_type = arrow::struct_({DataField::ConvertDataFieldToArrowField(tag_id_field),
                                           DataField::ConvertDataFieldToArrowField(tag_key_field)});
        auto tags_field = DataField(2, arrow::field("tags", arrow::list(struct_type)));

        ASSERT_OK_AND_ASSIGN(auto file_info, write_empty_file());
        SortedIndexFileMeta empty_bounds(/*first_key=*/nullptr, /*last_key=*/nullptr,
                                         /*has_nulls=*/false);
        MultiValueIndexFileMeta mv_meta({3, 4}, empty_bounds.Serialize(pool_.get()));
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<Bytes> wrapped_meta, mv_meta.Serialize(pool_.get()));
        GlobalIndexIOMeta empty_shard(file_info.first, file_info.second, /*row_count=*/2,
                                      wrapped_meta);

        ASSERT_OK_AND_ASSIGN(auto indexer, GlobalIndexerFactory::Get("multivalue", {}));
        ASSERT_NE(indexer, nullptr);

        auto arrow_schema = arrow::schema({DataField::ConvertDataFieldToArrowField(tags_field)});
        ArrowSchema c_schema;
        ASSERT_TRUE(arrow::ExportSchema(*arrow_schema, &c_schema).ok());
        ScopeGuard guard([&]() { ArrowSchemaRelease(&c_schema); });

        ASSERT_OK_AND_ASSIGN(
            std::shared_ptr<GlobalIndexReader> reader,
            indexer->CreateReader(&c_schema, file_manager_, {empty_shard}, /*total_row_count=*/2,
                                  /*row_ranges=*/std::nullopt, pool_));

        // Indexed child field -> empty match set (not error, not unsupported).
        ASSERT_OK_AND_ASSIGN(auto res_id,
                             reader->VisitArrayField(3, Function::Type::ARRAY_CONTAINS,
                                                     {Literal(static_cast<int64_t>(10))}));
        ASSERT_NE(res_id, nullptr);
        ASSERT_EQ(CollectRowIds(res_id), std::set<int64_t>{});

        // Unindexed child field -> nullptr (unsupported).
        ASSERT_OK_AND_ASSIGN(auto res_unindexed,
                             reader->VisitArrayField(99, Function::Type::ARRAY_CONTAINS,
                                                     {Literal(static_cast<int64_t>(10))}));
        ASSERT_EQ(res_unindexed, nullptr);
    }

    {
        auto labels_field = DataField(0, arrow::field("labels", arrow::list(arrow::utf8())));
        ASSERT_OK_AND_ASSIGN(auto file_info, write_empty_file());
        SortedIndexFileMeta empty_bounds(/*first_key=*/nullptr, /*last_key=*/nullptr,
                                         /*has_nulls=*/false);
        GlobalIndexIOMeta empty_scalar_shard(file_info.first, file_info.second, /*row_count=*/2,
                                             empty_bounds.Serialize(pool_.get()));

        ASSERT_OK_AND_ASSIGN(auto indexer, GlobalIndexerFactory::Get("multivalue", {}));
        auto arrow_schema = arrow::schema({DataField::ConvertDataFieldToArrowField(labels_field)});
        ArrowSchema c_schema;
        ASSERT_TRUE(arrow::ExportSchema(*arrow_schema, &c_schema).ok());
        ScopeGuard guard([&]() { ArrowSchemaRelease(&c_schema); });

        ASSERT_OK_AND_ASSIGN(
            std::shared_ptr<GlobalIndexReader> reader,
            indexer->CreateReader(&c_schema, file_manager_, {empty_scalar_shard},
                                  /*total_row_count=*/2, /*row_ranges=*/std::nullopt, pool_));

        ASSERT_OK_AND_ASSIGN(auto res_contains, reader->VisitArrayContains(StringLiteral("hot")));
        ASSERT_EQ(CollectRowIds(res_contains), std::set<int64_t>{});
        ASSERT_OK_AND_ASSIGN(auto res_overlap, reader->VisitArraysOverlap(
                                                   {StringLiteral("hot"), StringLiteral("a")}));
        ASSERT_EQ(CollectRowIds(res_overlap), std::set<int64_t>{});
        ASSERT_OK_AND_ASSIGN(auto res_all, reader->VisitArrayContainsAll({StringLiteral("hot")}));
        ASSERT_EQ(CollectRowIds(res_all), std::set<int64_t>{});
    }
}

}  // namespace paimon::test
