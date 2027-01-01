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

#include "paimon/core/utils/nested_projection_utils.h"

#include "arrow/array/array_dict.h"
#include "arrow/array/array_nested.h"
#include "arrow/array/builder_binary.h"
#include "arrow/array/builder_dict.h"
#include "arrow/array/builder_nested.h"
#include "arrow/array/builder_primitive.h"
#include "arrow/ipc/json_simple.h"
#include "arrow/memory_pool.h"
#include "arrow/type.h"
#include "gtest/gtest.h"
#include "paimon/common/data/blob_utils.h"
#include "paimon/common/data/variant/variant_access_utils.h"
#include "paimon/common/data/variant/variant_type_utils.h"
#include "paimon/common/types/data_field.h"
#include "paimon/common/types/geospatial_type.h"
#include "paimon/common/utils/checked_cast.h"
#include "paimon/testing/utils/testharness.h"

namespace paimon::test {

// Helper: create an arrow::Field with paimon.id metadata
static std::shared_ptr<arrow::Field> MakeField(const std::string& name,
                                               const std::shared_ptr<arrow::DataType>& type,
                                               int32_t paimon_id) {
    DataField data_field(paimon_id, arrow::field(name, type));
    return DataField::ConvertDataFieldToArrowField(data_field);
}

// Helper: a variant-access projection, i.e. a struct whose children carry `__VARIANT_METADATA`
// descriptions.
static std::shared_ptr<arrow::DataType> MakeVariantAccessType() {
    auto child = arrow::field(
        "0", arrow::int64(), /*nullable=*/true,
        arrow::KeyValueMetadata::Make(
            {DataField::DESCRIPTION},
            {VariantAccessUtils::BuildVariantMetadata("$.x", /*fail_on_error=*/false, "UTC")}));
    return arrow::struct_({child});
}

// ============== GetPaimonFieldId ==============

TEST(NestedProjectionUtilsTest, GetPaimonFieldIdPresent) {
    auto field = MakeField("col", arrow::int32(), 42);
    ASSERT_OK_AND_ASSIGN(int32_t field_id, NestedProjectionUtils::GetPaimonFieldId(field));
    ASSERT_EQ(field_id, 42);
}

TEST(NestedProjectionUtilsTest, GetPaimonFieldIdMissing) {
    auto expect_invalid = [](const std::shared_ptr<arrow::Field>& f,
                             const std::string& expected_msg) {
        Result<int32_t> result = NestedProjectionUtils::GetPaimonFieldId(f);
        ASSERT_TRUE(result.status().IsInvalid()) << result.status().ToString();
        ASSERT_EQ(result.status().message(), expected_msg);
    };

    auto field = arrow::field("col", arrow::int32());
    expect_invalid(field, "GetPaimonFieldId failed, do not exist metadata in field col");

    auto empty_meta = arrow::field("col", arrow::int32(), /*nullable=*/true,
                                   std::make_shared<arrow::KeyValueMetadata>());
    expect_invalid(empty_meta, "GetPaimonFieldId failed, do not exist metadata in field col");

    auto missing_key = arrow::field("col", arrow::int32(), /*nullable=*/true,
                                    arrow::KeyValueMetadata::Make({"other"}, {"1"}));
    expect_invalid(missing_key,
                   "GetPaimonFieldId failed, cannot find field_id in metadata in field col");

    auto invalid_id = arrow::field(
        "col", arrow::int32(), /*nullable=*/true,
        arrow::KeyValueMetadata::Make({std::string(DataField::FIELD_ID)}, {"not_int"}));
    expect_invalid(invalid_id,
                   "GetPaimonFieldId failed, cannot find convert field_id not_int to int32");

    auto overflow_id = arrow::field(
        "col", arrow::int32(), /*nullable=*/true,
        arrow::KeyValueMetadata::Make({std::string(DataField::FIELD_ID)}, {"2147483648"}));
    expect_invalid(overflow_id,
                   "GetPaimonFieldId failed, cannot find convert field_id 2147483648 to int32");

    auto dup_invalid_first =
        arrow::field("col", arrow::int32(), /*nullable=*/true,
                     arrow::KeyValueMetadata::Make(
                         {std::string(DataField::FIELD_ID), std::string(DataField::FIELD_ID)},
                         {"not_int", "9"}));
    expect_invalid(dup_invalid_first,
                   "GetPaimonFieldId failed, cannot find convert field_id not_int to int32");

    auto dup_id = arrow::field(
        "col", arrow::int32(), /*nullable=*/true,
        arrow::KeyValueMetadata::Make(
            {std::string(DataField::FIELD_ID), std::string(DataField::FIELD_ID)}, {"7", "9"}));
    ASSERT_OK_AND_ASSIGN(int32_t field_id, NestedProjectionUtils::GetPaimonFieldId(dup_id));
    ASSERT_EQ(field_id, 7);
}

// ============== FindFieldByPaimonId ==============

TEST(NestedProjectionUtilsTest, FindFieldByPaimonIdFound) {
    auto struct_type =
        arrow::struct_({MakeField("x", arrow::int32(), 1), MakeField("y", arrow::utf8(), 2)});
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::Field> found,
                         NestedProjectionUtils::FindFieldByPaimonId(struct_type, 2));
    ASSERT_NE(found, nullptr);
    ASSERT_EQ(found->name(), "y");
}

TEST(NestedProjectionUtilsTest, FindFieldByPaimonIdNotFound) {
    auto struct_type = arrow::struct_({MakeField("x", arrow::int32(), 1)});
    ASSERT_NOK_WITH_MSG(NestedProjectionUtils::FindFieldByPaimonId(struct_type, 99),
                        "cannot find field 99");
}

// ============== PruneDataType ==============

TEST(NestedProjectionUtilsTest, PruneDataTypeIdenticalTypes) {
    auto type = arrow::int32();
    ASSERT_OK_AND_ASSIGN(std::optional<std::shared_ptr<arrow::DataType>> result,
                         NestedProjectionUtils::PruneDataType(type, type));
    ASSERT_TRUE(result.has_value());
    ASSERT_TRUE(result.value()->Equals(type));

    // MAP entries' key/value fields omit paimon field-id metadata and must still compare equal.
    auto map_type = arrow::map(arrow::utf8(), arrow::int32());
    ASSERT_OK_AND_ASSIGN(std::optional<std::shared_ptr<arrow::DataType>> map_result,
                         NestedProjectionUtils::PruneDataType(map_type, map_type));
    ASSERT_TRUE(map_result.has_value());
    ASSERT_TRUE(map_result.value()->Equals(map_type));
}

TEST(NestedProjectionUtilsTest, PruneDataTypeAtomicType) {
    // Different atomic types: return data_type
    auto read_type = arrow::int64();
    auto data_type = arrow::int32();
    ASSERT_OK_AND_ASSIGN(auto result, NestedProjectionUtils::PruneDataType(read_type, data_type));
    ASSERT_TRUE(result.has_value());
    ASSERT_TRUE(result.value()->Equals(data_type));
}

TEST(NestedProjectionUtilsTest, PruneDataTypeVector) {
    auto data_type = arrow::fixed_size_list(arrow::float32(), 3);
    auto read_type =
        arrow::fixed_size_list(arrow::field("element", arrow::float32(), /*nullable=*/false), 3);
    ASSERT_OK_AND_ASSIGN(auto result, NestedProjectionUtils::PruneDataType(read_type, data_type));
    ASSERT_TRUE(result.has_value());
    ASSERT_TRUE(result.value()->Equals(data_type));
}

TEST(NestedProjectionUtilsTest, PruneDataTypeRejectsIncompatibleVectorEvolution) {
    auto vector_type = arrow::fixed_size_list(arrow::float32(), 3);
    std::vector<std::shared_ptr<arrow::DataType>> incompatible_types = {
        arrow::fixed_size_list(arrow::float32(), 5),
        arrow::fixed_size_list(arrow::float64(), 3),
        arrow::list(arrow::float32()),
        arrow::int32(),
    };
    for (const auto& incompatible_type : incompatible_types) {
        SCOPED_TRACE(incompatible_type->ToString());
        ASSERT_NOK_WITH_MSG(NestedProjectionUtils::PruneDataType(incompatible_type, vector_type),
                            "VECTOR type mismatch during schema evolution");
        ASSERT_NOK_WITH_MSG(NestedProjectionUtils::PruneDataType(vector_type, incompatible_type),
                            "VECTOR type mismatch during schema evolution");
    }
}

TEST(NestedProjectionUtilsTest, PruneDataTypeRejectsNestedVectorEvolution) {
    auto data_vector = arrow::fixed_size_list(arrow::float32(), 3);
    for (const auto& read_vector : {arrow::fixed_size_list(arrow::float32(), 5),
                                    arrow::fixed_size_list(arrow::float64(), 3)}) {
        SCOPED_TRACE(read_vector->ToString());
        ASSERT_NOK_WITH_MSG(NestedProjectionUtils::PruneDataType(
                                arrow::struct_({MakeField("embedding", read_vector, 1)}),
                                arrow::struct_({MakeField("embedding", data_vector, 1)})),
                            "VECTOR type mismatch during schema evolution");
        ASSERT_NOK_WITH_MSG(NestedProjectionUtils::PruneDataType(arrow::list(read_vector),
                                                                 arrow::list(data_vector)),
                            "VECTOR type mismatch during schema evolution");
        ASSERT_NOK_WITH_MSG(
            NestedProjectionUtils::PruneDataType(arrow::map(arrow::utf8(), read_vector),
                                                 arrow::map(arrow::utf8(), data_vector)),
            "VECTOR type mismatch during schema evolution");
        auto read_struct = arrow::struct_({MakeField("embedding", read_vector, 1)});
        auto data_struct = arrow::struct_({MakeField("embedding", data_vector, 1)});
        ASSERT_NOK_WITH_MSG(NestedProjectionUtils::PruneDataType(arrow::list(read_struct),
                                                                 arrow::list(data_struct)),
                            "VECTOR type mismatch during schema evolution");
        ASSERT_NOK_WITH_MSG(
            NestedProjectionUtils::PruneDataType(arrow::map(arrow::utf8(), read_struct),
                                                 arrow::map(arrow::utf8(), data_struct)),
            "VECTOR type mismatch during schema evolution");
    }
}

TEST(NestedProjectionUtilsTest, PruneDataTypeStructPruneSubset) {
    // data: STRUCT<x:INT(id=1), y:STRING(id=2), z:DOUBLE(id=3)>
    // read: STRUCT<x:INT(id=1)>
    // expected: STRUCT<x:INT(id=1)>
    auto data_type =
        arrow::struct_({MakeField("x", arrow::int32(), 1), MakeField("y", arrow::utf8(), 2),
                        MakeField("z", arrow::float64(), 3)});
    auto read_type = arrow::struct_({MakeField("x", arrow::int32(), 1)});

    ASSERT_OK_AND_ASSIGN(auto result, NestedProjectionUtils::PruneDataType(read_type, data_type));
    ASSERT_TRUE(result.has_value());
    ASSERT_EQ(result.value()->num_fields(), 1);
    ASSERT_EQ(result.value()->field(0)->name(), "x");
}

TEST(NestedProjectionUtilsTest, PruneDataTypeStructAllFieldsPruned) {
    // data: STRUCT<x:INT(id=1)>
    // read: STRUCT<y:INT(id=99)>  — no match
    // expected: fail-fast (struct-internal schema evolution unsupported)
    auto data_type = arrow::struct_({MakeField("x", arrow::int32(), 1)});
    auto read_type = arrow::struct_({MakeField("y", arrow::int32(), 99)});

    ASSERT_NOK_WITH_MSG(NestedProjectionUtils::PruneDataType(read_type, data_type),
                        "cannot find field 99 in struct type");
}

TEST(NestedProjectionUtilsTest, PruneDataTypeNestedStruct) {
    // data: STRUCT<inner:STRUCT<a:INT(id=10), b:STRING(id=11)>(id=1)>
    // read: STRUCT<inner:STRUCT<a:INT(id=10)>(id=1)>
    // expected: STRUCT<inner:STRUCT<a:INT(id=10)>(id=1)>
    auto inner_data =
        arrow::struct_({MakeField("a", arrow::int32(), 10), MakeField("b", arrow::utf8(), 11)});
    auto data_type = arrow::struct_({MakeField("inner", inner_data, 1)});

    auto inner_read = arrow::struct_({MakeField("a", arrow::int32(), 10)});
    auto read_type = arrow::struct_({MakeField("inner", inner_read, 1)});

    ASSERT_OK_AND_ASSIGN(auto result, NestedProjectionUtils::PruneDataType(read_type, data_type));
    ASSERT_TRUE(result.has_value());
    ASSERT_EQ(result.value()->num_fields(), 1);
    auto pruned_inner = result.value()->field(0)->type();
    ASSERT_EQ(pruned_inner->num_fields(), 1);
    ASSERT_EQ(pruned_inner->field(0)->name(), "a");
}

TEST(NestedProjectionUtilsTest, PruneDataTypeListWithStructElement) {
    // data: LIST<STRUCT<a:INT(id=10), b:STRING(id=11)>>
    // read: LIST<STRUCT<a:INT(id=10)>>
    auto inner_data =
        arrow::struct_({MakeField("a", arrow::int32(), 10), MakeField("b", arrow::utf8(), 11)});
    auto data_type = arrow::list(arrow::field("item", inner_data));

    auto inner_read = arrow::struct_({MakeField("a", arrow::int32(), 10)});
    auto read_type = arrow::list(arrow::field("item", inner_read));

    ASSERT_NOK_WITH_MSG(NestedProjectionUtils::PruneDataType(read_type, data_type),
                        "partial projection inside list");
}

TEST(NestedProjectionUtilsTest, PruneDataTypeMapWithStructValue) {
    // data: MAP<STRING, STRUCT<a:INT(id=10), b:STRING(id=11)>>
    // read: MAP<STRING, STRUCT<a:INT(id=10)>>
    auto inner_data =
        arrow::struct_({MakeField("a", arrow::int32(), 10), MakeField("b", arrow::utf8(), 11)});
    auto data_type = arrow::map(arrow::utf8(), inner_data);

    auto inner_read = arrow::struct_({MakeField("a", arrow::int32(), 10)});
    auto read_type = arrow::map(arrow::utf8(), inner_read);

    ASSERT_NOK_WITH_MSG(NestedProjectionUtils::PruneDataType(read_type, data_type),
                        "partial projection inside map");
}

TEST(NestedProjectionUtilsTest, PruneInlineBlobValues) {
    auto blob = BlobUtils::ToArrowField("item", /*nullable=*/true);
    auto inline_blob = blob->WithType(arrow::binary());
    auto file_list = arrow::list(inline_blob);
    auto file_map = arrow::map(arrow::utf8(), inline_blob);
    ASSERT_OK_AND_ASSIGN(auto list,
                         NestedProjectionUtils::PruneDataType(arrow::list(blob), file_list));
    ASSERT_TRUE(list.has_value());
    ASSERT_TRUE((*list)->Equals(file_list, /*check_metadata=*/true));

    auto read_map = arrow::map(arrow::utf8(), blob);
    ASSERT_OK_AND_ASSIGN(auto map, NestedProjectionUtils::PruneDataType(read_map, file_map));
    ASSERT_TRUE(map.has_value());
    ASSERT_TRUE((*map)->Equals(file_map, /*check_metadata=*/true));

    auto unmarked = blob->RemoveMetadata();
    ASSERT_NOK_WITH_MSG(NestedProjectionUtils::PruneDataType(arrow::list(unmarked), file_list),
                        "nested item type mismatch inside list");
    ASSERT_NOK_WITH_MSG(
        NestedProjectionUtils::PruneDataType(arrow::map(arrow::utf8(), unmarked), file_map),
        "nested item type mismatch inside map");

    // Keep checking map keys even when the item is a valid inline BLOB.
    ASSERT_NOK_WITH_MSG(
        NestedProjectionUtils::PruneDataType(arrow::map(arrow::int32(), blob), file_map),
        "nested item type mismatch inside map");
}

TEST(NestedProjectionUtilsTest, PruneRejectsOrdinaryBytesAsNestedBlob) {
    auto blob = BlobUtils::ToArrowField("item", /*nullable=*/true);
    ASSERT_NOK_WITH_MSG(
        NestedProjectionUtils::PruneDataType(arrow::list(blob), arrow::list(arrow::binary())),
        "nested item type mismatch inside list");
    ASSERT_NOK_WITH_MSG(
        NestedProjectionUtils::PruneDataType(arrow::map(arrow::utf8(), blob),
                                             arrow::map(arrow::utf8(), arrow::binary())),
        "nested item type mismatch inside map");
}

TEST(NestedProjectionUtilsTest, PruneDataTypeListWithVariantAccessElement) {
    // data: LIST<VARIANT>, read: LIST<variant-access projection>
    // Not a projection of the list itself, so it must pass through to the variant read plans.
    auto data_type = arrow::list(arrow::field("element", VariantTypeUtils::UnshreddedStructType()));
    auto read_type = arrow::list(arrow::field("element", MakeVariantAccessType()));

    ASSERT_OK_AND_ASSIGN(std::optional<std::shared_ptr<arrow::DataType>> pruned,
                         NestedProjectionUtils::PruneDataType(read_type, data_type));
    ASSERT_TRUE(pruned.has_value());
    ASSERT_TRUE(pruned.value()->Equals(*read_type)) << pruned.value()->ToString();
}

TEST(NestedProjectionUtilsTest, PruneDataTypeMapWithVariantAccessValue) {
    auto data_type = arrow::map(arrow::utf8(), VariantTypeUtils::UnshreddedStructType());
    auto read_type = arrow::map(arrow::utf8(), MakeVariantAccessType());

    ASSERT_OK_AND_ASSIGN(std::optional<std::shared_ptr<arrow::DataType>> pruned,
                         NestedProjectionUtils::PruneDataType(read_type, data_type));
    ASSERT_TRUE(pruned.has_value());
    ASSERT_TRUE(pruned.value()->Equals(*read_type)) << pruned.value()->ToString();
}

TEST(NestedProjectionUtilsTest, PruneDataTypeListWithVariantAccessInsideStruct) {
    // The variant sits one struct level below the list, next to a plain sibling that is kept.
    auto data_inner = arrow::struct_({MakeField("v", VariantTypeUtils::UnshreddedStructType(), 10),
                                      MakeField("t", arrow::utf8(), 11)});
    auto read_inner = arrow::struct_(
        {MakeField("v", MakeVariantAccessType(), 10), MakeField("t", arrow::utf8(), 11)});
    auto data_type = arrow::list(arrow::field("element", data_inner));
    auto read_type = arrow::list(arrow::field("element", read_inner));

    ASSERT_OK_AND_ASSIGN(std::optional<std::shared_ptr<arrow::DataType>> pruned,
                         NestedProjectionUtils::PruneDataType(read_type, data_type));
    ASSERT_TRUE(pruned.has_value());
    ASSERT_TRUE(pruned.value()->Equals(*read_type)) << pruned.value()->ToString();
}

TEST(NestedProjectionUtilsTest, PruneDataTypeListDroppingSiblingOfVariantStillFails) {
    // Dropping the plain sibling is a real partial projection inside the list and must keep
    // failing fast, variant access or not.
    auto data_inner = arrow::struct_({MakeField("v", VariantTypeUtils::UnshreddedStructType(), 10),
                                      MakeField("t", arrow::utf8(), 11)});
    auto read_inner = arrow::struct_({MakeField("v", MakeVariantAccessType(), 10)});
    auto data_type = arrow::list(arrow::field("element", data_inner));
    auto read_type = arrow::list(arrow::field("element", read_inner));

    ASSERT_NOK_WITH_MSG(NestedProjectionUtils::PruneDataType(read_type, data_type),
                        "partial projection inside list");
}

TEST(NestedProjectionUtilsTest, PruneDataTypeListStructSchemaEvolutionAddedField) {
    // Added field (id=12) inside the list's struct: return the file struct.
    auto data_inner =
        arrow::struct_({MakeField("a", arrow::int32(), 10), MakeField("b", arrow::utf8(), 11)});
    auto read_inner =
        arrow::struct_({MakeField("a", arrow::int32(), 10), MakeField("b", arrow::utf8(), 11),
                        MakeField("c", arrow::int32(), 12)});
    auto data_type = arrow::list(arrow::field("item", data_inner));
    auto read_type = arrow::list(arrow::field("item", read_inner));

    ASSERT_OK_AND_ASSIGN(auto result, NestedProjectionUtils::PruneDataType(read_type, data_type));
    ASSERT_TRUE(result.has_value());
    ASSERT_TRUE(result.value()->Equals(*data_type)) << result.value()->ToString();
}

TEST(NestedProjectionUtilsTest, PruneDataTypeMapStructSchemaEvolutionAddedField) {
    // Added field inside a MAP value.
    auto data_inner =
        arrow::struct_({MakeField("a", arrow::int32(), 10), MakeField("b", arrow::utf8(), 11)});
    auto read_inner =
        arrow::struct_({MakeField("a", arrow::int32(), 10), MakeField("b", arrow::utf8(), 11),
                        MakeField("c", arrow::int32(), 12)});
    auto data_type = arrow::map(arrow::utf8(), data_inner);
    auto read_type = arrow::map(arrow::utf8(), read_inner);

    ASSERT_OK_AND_ASSIGN(auto result, NestedProjectionUtils::PruneDataType(read_type, data_type));
    ASSERT_TRUE(result.has_value());
    ASSERT_TRUE(result.value()->Equals(*data_type)) << result.value()->ToString();
}

TEST(NestedProjectionUtilsTest, PruneDataTypeNestedListMapWithAddedFieldAndVariantAccess) {
    auto wrap_in_containers = [](const std::shared_ptr<arrow::DataType>& value_type) {
        return arrow::list(
            arrow::list(arrow::map(arrow::utf8(), value_type, /*keys_sorted=*/true)));
    };
    auto data_value =
        arrow::struct_({MakeField("a", arrow::int32(), 10),
                        MakeField("v", VariantTypeUtils::UnshreddedStructType(), 11)});
    auto read_value = arrow::struct_({MakeField("a", arrow::int32(), 10),
                                      MakeField("v", MakeVariantAccessType(), 11),
                                      MakeField("added", arrow::utf8(), 12)});
    // Only fields present in the file are retained, with the variant projection applied.
    auto expected_value = arrow::struct_(
        {MakeField("a", arrow::int32(), 10), MakeField("v", MakeVariantAccessType(), 11)});
    auto data_type = wrap_in_containers(data_value);
    auto read_type = wrap_in_containers(read_value);
    auto expected_type = wrap_in_containers(expected_value);

    ASSERT_OK_AND_ASSIGN(std::optional<std::shared_ptr<arrow::DataType>> pruned,
                         NestedProjectionUtils::PruneDataType(read_type, data_type));
    ASSERT_TRUE(pruned.has_value());
    ASSERT_TRUE(pruned.value()->Equals(*expected_type, /*check_metadata=*/true))
        << pruned.value()->ToString();
}

TEST(NestedProjectionUtilsTest, PruneDataTypeListStructDropAndAddStillFails) {
    // Dropping a file field (b) is a real partial projection -- keep failing.
    auto data_inner =
        arrow::struct_({MakeField("a", arrow::int32(), 10), MakeField("b", arrow::utf8(), 11)});
    auto read_inner =
        arrow::struct_({MakeField("a", arrow::int32(), 10), MakeField("c", arrow::int32(), 12)});
    auto data_type = arrow::list(arrow::field("item", data_inner));
    auto read_type = arrow::list(arrow::field("item", read_inner));

    ASSERT_NOK_WITH_MSG(NestedProjectionUtils::PruneDataType(read_type, data_type),
                        "partial projection inside list");
}

TEST(NestedProjectionUtilsTest, AlignArrayToReadTypeNullFillsAddedListStructField) {
    auto* pool = arrow::default_memory_pool();
    // file array: list<struct<a:int(10), b:string(11)>> = [ [{1,"x"},{2,"y"}], [{3,"z"}] ]
    arrow::Int32Builder ab(pool);
    ASSERT_TRUE(ab.AppendValues({1, 2, 3}).ok());
    std::shared_ptr<arrow::Array> a;
    ASSERT_TRUE(ab.Finish(&a).ok());
    arrow::StringBuilder bb(pool);
    ASSERT_TRUE(bb.AppendValues({"x", "y", "z"}).ok());
    std::shared_ptr<arrow::Array> b;
    ASSERT_TRUE(bb.Finish(&b).ok());
    auto data_struct_type =
        arrow::struct_({MakeField("a", arrow::int32(), 10), MakeField("b", arrow::utf8(), 11)});
    std::shared_ptr<arrow::Array> struct_arr =
        arrow::StructArray::Make({a, b}, data_struct_type->fields()).ValueOrDie();
    arrow::Int32Builder offb(pool);
    ASSERT_TRUE(offb.AppendValues({0, 2, 3}).ok());
    std::shared_ptr<arrow::Array> offsets;
    ASSERT_TRUE(offb.Finish(&offsets).ok());
    std::shared_ptr<arrow::Array> list_arr =
        arrow::ListArray::FromArrays(*offsets, *struct_arr, pool).ValueOrDie();

    // read type adds c:int(12) inside the struct.
    auto read_struct =
        arrow::struct_({MakeField("a", arrow::int32(), 10), MakeField("b", arrow::utf8(), 11),
                        MakeField("c", arrow::int32(), 12)});
    auto read_type = arrow::list(arrow::field("item", read_struct));

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::Array> aligned,
                         NestedProjectionUtils::AlignArrayToReadType(list_arr, read_type, pool));
    ASSERT_TRUE(aligned->type()->Equals(*read_type)) << aligned->type()->ToString();
    auto out_struct = checked_pointer_cast<arrow::StructArray>(
        checked_pointer_cast<arrow::ListArray>(aligned)->values());
    auto c_col = out_struct->GetFieldByName("c");
    ASSERT_NE(c_col, nullptr);
    ASSERT_EQ(c_col->null_count(), c_col->length());  // added field is all null
    auto a_col = checked_pointer_cast<arrow::Int32Array>(out_struct->GetFieldByName("a"));
    ASSERT_EQ(a_col->Value(0), 1);
    ASSERT_EQ(a_col->Value(2), 3);
}

TEST(NestedProjectionUtilsTest, AlignArrayToReadTypeDecodesDictionaryLeafAndNullFills) {
    // ORC lazy decoding returns dictionary<int64, large_string>; decode/cast to string.
    auto* pool = arrow::default_memory_pool();
    auto dict_type = arrow::dictionary(arrow::int64(), arrow::large_utf8());
    auto a_dict =
        arrow::ipc::internal::json::ArrayFromJSON(dict_type, R"(["x", "y", "x"])").ValueOrDie();
    auto data_struct = arrow::struct_({MakeField("a", dict_type, 10)});
    auto struct_arr = arrow::StructArray::Make({a_dict}, data_struct->fields()).ValueOrDie();

    auto read_type =
        arrow::struct_({MakeField("a", arrow::utf8(), 10), MakeField("b", arrow::int32(), 11)});
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::Array> aligned,
                         NestedProjectionUtils::AlignArrayToReadType(struct_arr, read_type, pool));
    ASSERT_TRUE(aligned->type()->Equals(*read_type)) << aligned->type()->ToString();
    auto out = checked_pointer_cast<arrow::StructArray>(aligned);
    ASSERT_EQ(checked_pointer_cast<arrow::StringArray>(out->GetFieldByName("a"))->GetString(0),
              "x");
    auto b = out->GetFieldByName("b");
    ASSERT_EQ(b->null_count(), b->length());
}

TEST(NestedProjectionUtilsTest, AlignArrayToReadTypeAppliesReadNullability) {
    auto* pool = arrow::default_memory_pool();
    arrow::Int32Builder ab(pool);
    ASSERT_TRUE(ab.AppendValues({1, 2}).ok());
    std::shared_ptr<arrow::Array> a_arr;
    ASSERT_TRUE(ab.Finish(&a_arr).ok());
    auto data_field = DataField::ConvertDataFieldToArrowField(
        DataField(10, arrow::field("a", arrow::int32(), /*nullable=*/false)));
    auto struct_arr = arrow::StructArray::Make({a_arr}, {data_field}).ValueOrDie();
    auto read_type = arrow::struct_({MakeField("a", arrow::int32(), 10)});

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::Array> aligned,
                         NestedProjectionUtils::AlignArrayToReadType(struct_arr, read_type, pool));
    ASSERT_TRUE(aligned->type()->field(0)->nullable());
}

TEST(NestedProjectionUtilsTest, AlignFixedSizeListAppliesReadType) {
    auto* pool = arrow::default_memory_pool();
    for (bool nullable : {false, true}) {
        auto data_type =
            arrow::fixed_size_list(arrow::field("item", arrow::float32(), !nullable), 2);
        auto read_type = arrow::fixed_size_list(
            arrow::field("element", arrow::float32(), nullable,
                         arrow::key_value_metadata({"description"}, {"vector element"})),
            2);
        const std::string json = R"([[1, 2], null, [3, 4], [5, 6]])";
        auto array = arrow::ipc::internal::json::ArrayFromJSON(data_type, json).ValueOrDie();
        auto expected = arrow::ipc::internal::json::ArrayFromJSON(read_type, json).ValueOrDie();
        for (const auto& input : {array, array->Slice(1, 2), array->Slice(2, 0)}) {
            ASSERT_OK_AND_ASSIGN(
                auto aligned, NestedProjectionUtils::AlignArrayToReadType(input, read_type, pool));
            ASSERT_TRUE(aligned->type()->Equals(read_type, /*check_metadata=*/true));
            ASSERT_TRUE(aligned->Equals(expected->Slice(input->offset(), input->length())));
            ASSERT_TRUE(aligned->ValidateFull().ok());
            ASSERT_EQ(aligned->offset(), input->offset());
            ASSERT_EQ(aligned->data()->buffers, input->data()->buffers);
            ASSERT_EQ(aligned->data()->child_data[0], input->data()->child_data[0]);
        }
    }
}

TEST(NestedProjectionUtilsTest, AlignArrayToReadTypeAppliesNestedMetadata) {
    auto* pool = arrow::default_memory_pool();
    auto value = arrow::struct_({arrow::field("value", arrow::int32())});
    auto read_value = arrow::struct_({MakeField("value", arrow::int32(), 1)});
    auto data_type = arrow::struct_({arrow::field("vector", arrow::fixed_size_list(value, 2))});
    auto read_type =
        arrow::struct_({MakeField("vector", arrow::fixed_size_list(read_value, 2), 0)});
    const std::string json = R"([[[[1], [2]]], [null], [[[3], [4]]]])";
    auto array = arrow::ipc::internal::json::ArrayFromJSON(data_type, json).ValueOrDie()->Slice(1);
    auto expected =
        arrow::ipc::internal::json::ArrayFromJSON(read_type, json).ValueOrDie()->Slice(1);
    ASSERT_OK_AND_ASSIGN(auto aligned,
                         NestedProjectionUtils::AlignArrayToReadType(array, read_type, pool));
    ASSERT_TRUE(aligned->type()->Equals(read_type, /*check_metadata=*/true));
    ASSERT_TRUE(aligned->Equals(expected));
    ASSERT_TRUE(aligned->ValidateFull().ok());
    ASSERT_OK_AND_ASSIGN(auto unchanged,
                         NestedProjectionUtils::AlignArrayToReadType(aligned, read_type, pool));
    ASSERT_EQ(unchanged, aligned);
}

TEST(NestedProjectionUtilsTest, AlignFixedSizeListRejectsIncompatibleTypes) {
    auto array = arrow::ipc::internal::json::ArrayFromJSON(
                     arrow::fixed_size_list(arrow::float32(), 2), "[[1, 2]]")
                     .ValueOrDie();
    auto* pool = arrow::default_memory_pool();
    ASSERT_NOK_WITH_MSG(NestedProjectionUtils::AlignArrayToReadType(
                            array, arrow::fixed_size_list(arrow::float32(), 3), pool),
                        "cannot change fixed-size list size");
    ASSERT_NOK_WITH_MSG(NestedProjectionUtils::AlignArrayToReadType(
                            array, arrow::fixed_size_list(arrow::float64(), 2), pool),
                        "unsupported leaf type change");
    ASSERT_NOK_WITH_MSG(
        NestedProjectionUtils::AlignArrayToReadType(array, arrow::list(arrow::float32()), pool),
        "cannot reconcile");
    auto list = arrow::ipc::internal::json::ArrayFromJSON(arrow::list(arrow::float32()), "[[1, 2]]")
                    .ValueOrDie();
    ASSERT_NOK_WITH_MSG(NestedProjectionUtils::AlignArrayToReadType(list, array->type(), pool),
                        "cannot reconcile");
}

TEST(NestedProjectionUtilsTest, AlignArrayToReadTypeFieldIdChangeNullFillsNotLeak) {
    // a(id=10) replaced by a(id=11), same name/type: new field must read null, not leak.
    auto* pool = arrow::default_memory_pool();
    arrow::Int32Builder ab(pool);
    ASSERT_TRUE(ab.AppendValues({42}).ok());
    std::shared_ptr<arrow::Array> a_arr;
    ASSERT_TRUE(ab.Finish(&a_arr).ok());
    auto data_struct = arrow::struct_({MakeField("a", arrow::int32(), 10)});
    auto struct_arr = arrow::StructArray::Make({a_arr}, data_struct->fields()).ValueOrDie();
    auto read_type = arrow::struct_({MakeField("a", arrow::int32(), 11)});

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::Array> aligned,
                         NestedProjectionUtils::AlignArrayToReadType(struct_arr, read_type, pool));
    auto a_out = checked_pointer_cast<arrow::StructArray>(aligned)->GetFieldByName("a");
    ASSERT_NE(a_out, nullptr);
    ASSERT_EQ(a_out->null_count(), a_out->length());
}

TEST(NestedProjectionUtilsTest, OptionalFieldIdComparisonMalformedAndMismatch) {
    auto* pool = arrow::default_memory_pool();
    arrow::Int32Builder ab(pool);
    ASSERT_TRUE(ab.AppendValues({42}).ok());
    std::shared_ptr<arrow::Array> a_arr;
    ASSERT_TRUE(ab.Finish(&a_arr).ok());

    auto make_field_with_raw_ids = [](const std::string& name,
                                      const std::shared_ptr<arrow::DataType>& type,
                                      const std::vector<std::string>& ids) {
        std::vector<std::string> keys(ids.size(), std::string(DataField::FIELD_ID));
        return arrow::field(name, type, /*nullable=*/true,
                            arrow::KeyValueMetadata::Make(keys, ids));
    };

    struct OptionalIdCase {
        std::string label;
        std::vector<std::string> read_ids;
        std::vector<std::string> data_ids;
        bool expect_match;
    };
    const std::vector<OptionalIdCase> cases = {
        {"read_10_vs_data_non_int", {"10"}, {"not_int"}, true},
        {"read_non_int_vs_data_10", {"not_int"}, {"10"}, true},
        {"read_10_vs_data_overflow", {"10"}, {"2147483648"}, true},
        {"read_10_vs_data_dup_invalid_first", {"10"}, {"not_int", "11"}, true},
        {"read_neg1_vs_data_10", {"-1"}, {"10"}, false},
        {"read_10_vs_data_11", {"10"}, {"11"}, false},
    };

    for (const auto& tc : cases) {
        SCOPED_TRACE(tc.label);
        auto read_field = make_field_with_raw_ids("a", arrow::int32(), tc.read_ids);
        auto data_field = make_field_with_raw_ids("a", arrow::int32(), tc.data_ids);
        auto read_struct = arrow::struct_({read_field});
        auto data_struct = arrow::struct_({data_field});

        // 1. AlignArrayToReadType: malformed/missing ID falls back to name; differing valid IDs
        // null-fill.
        arrow::Result<std::shared_ptr<arrow::StructArray>> struct_arr_res =
            arrow::StructArray::Make({a_arr}, data_struct->fields());
        ASSERT_TRUE(struct_arr_res.ok()) << struct_arr_res.status().ToString();
        ASSERT_OK_AND_ASSIGN(
            std::shared_ptr<arrow::Array> aligned,
            NestedProjectionUtils::AlignArrayToReadType(*struct_arr_res, read_struct, pool));
        auto a_out = checked_pointer_cast<arrow::StructArray>(aligned)->GetFieldByName("a");
        ASSERT_NE(a_out, nullptr);
        if (tc.expect_match) {
            ASSERT_EQ(a_out->null_count(), 0);
            ASSERT_EQ(checked_pointer_cast<arrow::Int32Array>(a_out)->Value(0), 42);
        } else {
            ASSERT_EQ(a_out->null_count(), a_out->length());
        }

        // 2. EqualWithFieldIds (via PruneDataType on STRUCT): matching cases short-circuit and
        // return data_struct; differing valid IDs fall through to strict ID lookup and fail.
        if (tc.expect_match) {
            ASSERT_OK_AND_ASSIGN(std::optional<std::shared_ptr<arrow::DataType>> pruned,
                                 NestedProjectionUtils::PruneDataType(read_struct, data_struct));
            ASSERT_TRUE(pruned.has_value());
            ASSERT_TRUE(pruned.value()->Equals(*data_struct, /*check_metadata=*/true));
        } else {
            ASSERT_NOK_WITH_MSG(NestedProjectionUtils::PruneDataType(read_struct, data_struct),
                                "cannot find field");
        }

        // 3. IsVariantAccessSubstitution (via PruneDataType on LIST<STRUCT<v: VARIANT, a: INT>>).
        auto data_inner = arrow::struct_(
            {MakeField("v", VariantTypeUtils::UnshreddedStructType(), 20), data_field});
        auto read_inner = arrow::struct_({MakeField("v", MakeVariantAccessType(), 20), read_field});
        auto data_list = arrow::list(arrow::field("element", data_inner));
        auto read_list = arrow::list(arrow::field("element", read_inner));
        if (tc.expect_match) {
            ASSERT_OK_AND_ASSIGN(std::optional<std::shared_ptr<arrow::DataType>> pruned_list,
                                 NestedProjectionUtils::PruneDataType(read_list, data_list));
            ASSERT_TRUE(pruned_list.has_value());
            ASSERT_TRUE(pruned_list.value()->Equals(*read_list, /*check_metadata=*/true));
        } else {
            ASSERT_NOK_WITH_MSG(NestedProjectionUtils::PruneDataType(read_list, data_list),
                                "partial projection inside list");
        }
    }
}

TEST(NestedProjectionUtilsTest, AlignArrayToReadTypeRejectsLeafTypeChange) {
    auto* pool = arrow::default_memory_pool();
    arrow::Int32Builder ab(pool);
    ASSERT_TRUE(ab.AppendValues({1}).ok());
    std::shared_ptr<arrow::Array> a_arr;
    ASSERT_TRUE(ab.Finish(&a_arr).ok());
    auto data_struct = arrow::struct_({MakeField("a", arrow::int32(), 10)});
    auto struct_arr = arrow::StructArray::Make({a_arr}, data_struct->fields()).ValueOrDie();
    auto read_type = arrow::struct_({MakeField("a", arrow::int64(), 10)});

    ASSERT_NOK_WITH_MSG(NestedProjectionUtils::AlignArrayToReadType(struct_arr, read_type, pool),
                        "AlignArrayToReadType unsupported leaf type change");
}

TEST(NestedProjectionUtilsTest, AlignArrayToReadTypeKeepsNestedLargeBinaryBlob) {
    auto* pool = arrow::default_memory_pool();
    arrow::LargeBinaryBuilder blobb(pool);
    ASSERT_TRUE(blobb.AppendValues({"a", "b"}).ok());
    std::shared_ptr<arrow::Array> blob;
    ASSERT_TRUE(blobb.Finish(&blob).ok());
    auto data_struct = arrow::struct_({MakeField("blob", arrow::large_binary(), 10)});
    auto struct_arr = arrow::StructArray::Make({blob}, data_struct->fields()).ValueOrDie();
    auto read_type = arrow::struct_(
        {MakeField("blob", arrow::large_binary(), 10), MakeField("c", arrow::int32(), 11)});

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::Array> aligned,
                         NestedProjectionUtils::AlignArrayToReadType(struct_arr, read_type, pool));
    auto blob_out = checked_pointer_cast<arrow::StructArray>(aligned)->GetFieldByName("blob");
    ASSERT_EQ(blob_out->type_id(), arrow::Type::LARGE_BINARY);
    ASSERT_TRUE(blob_out->Equals(*blob));
}

TEST(NestedProjectionUtilsTest, AlignTimestampTimezonesRelabelsZonedLeavesOfSameUnit) {
    auto make_type = [](const std::string& zone, arrow::TimeUnit::type other_unit) {
        return arrow::struct_({
            arrow::field("ltz", arrow::timestamp(arrow::TimeUnit::MICRO, zone)),
            arrow::field("row", arrow::struct_({arrow::field(
                                    "ltz", arrow::timestamp(arrow::TimeUnit::MILLI, zone))})),
            arrow::field("list", arrow::list(arrow::timestamp(arrow::TimeUnit::MICRO, zone))),
            arrow::field("fixed_list",
                         arrow::fixed_size_list(arrow::timestamp(arrow::TimeUnit::MICRO, zone), 2)),
            arrow::field("map", arrow::map(arrow::timestamp(arrow::TimeUnit::MILLI, zone),
                                           arrow::timestamp(arrow::TimeUnit::MICRO, zone))),
            arrow::field("other_unit", arrow::timestamp(other_unit, zone)),
            arrow::field("ntz", arrow::timestamp(arrow::TimeUnit::MICRO)),
        });
    };
    const std::string json = R"([[1, [2], [3, null], [16, null], [[11, 12], [13, null]], 4, 5],
                                 [null, [null], null, null, null, null, null],
                                 [6, [7], [8], [17, 18], [[14, 15]], 9, 10]])";
    std::shared_ptr<arrow::DataType> data_type = make_type("UTC", arrow::TimeUnit::MICRO);
    std::shared_ptr<arrow::Array> array =
        arrow::ipc::internal::json::ArrayFromJSON(data_type, json).ValueOrDie();
    ASSERT_EQ(NestedProjectionUtils::AlignTimestampTimezones(array, array->type()).get(),
              array.get());

    std::shared_ptr<arrow::DataType> read_type = make_type("Asia/Shanghai", arrow::TimeUnit::MILLI);
    std::shared_ptr<arrow::Array> aligned =
        NestedProjectionUtils::AlignTimestampTimezones(array, read_type);
    auto expected_type = arrow::struct_({
        arrow::field("ltz", arrow::timestamp(arrow::TimeUnit::MICRO, "Asia/Shanghai")),
        arrow::field("row",
                     arrow::struct_({arrow::field(
                         "ltz", arrow::timestamp(arrow::TimeUnit::MILLI, "Asia/Shanghai"))})),
        arrow::field("list",
                     arrow::list(arrow::timestamp(arrow::TimeUnit::MICRO, "Asia/Shanghai"))),
        arrow::field(
            "fixed_list",
            arrow::fixed_size_list(arrow::timestamp(arrow::TimeUnit::MICRO, "Asia/Shanghai"), 2)),
        arrow::field("map", arrow::map(arrow::timestamp(arrow::TimeUnit::MILLI, "Asia/Shanghai"),
                                       arrow::timestamp(arrow::TimeUnit::MICRO, "Asia/Shanghai"))),
        arrow::field("other_unit", arrow::timestamp(arrow::TimeUnit::MICRO, "UTC")),
        arrow::field("ntz", arrow::timestamp(arrow::TimeUnit::MICRO)),
    });
    std::shared_ptr<arrow::Array> expected =
        arrow::ipc::internal::json::ArrayFromJSON(expected_type, json).ValueOrDie();
    ASSERT_TRUE(aligned->type()->Equals(expected_type)) << aligned->type()->ToString();
    ASSERT_TRUE(aligned->Equals(*expected));
    ASSERT_TRUE(array->type()->Equals(data_type)) << array->type()->ToString();

    std::shared_ptr<arrow::Array> aligned_slice =
        NestedProjectionUtils::AlignTimestampTimezones(array->Slice(1), read_type);
    ASSERT_TRUE(aligned_slice->Equals(*expected->Slice(1)));

    std::shared_ptr<arrow::Array> zoned =
        arrow::ipc::internal::json::ArrayFromJSON(arrow::timestamp(arrow::TimeUnit::MICRO, "UTC"),
                                                  "[1, null]")
            .ValueOrDie();
    ASSERT_EQ(NestedProjectionUtils::AlignTimestampTimezones(
                  zoned, arrow::timestamp(arrow::TimeUnit::MICRO))
                  .get(),
              zoned.get());
    std::shared_ptr<arrow::Array> unzoned =
        arrow::ipc::internal::json::ArrayFromJSON(arrow::timestamp(arrow::TimeUnit::MICRO),
                                                  "[1, null]")
            .ValueOrDie();
    ASSERT_EQ(NestedProjectionUtils::AlignTimestampTimezones(
                  unzoned, arrow::timestamp(arrow::TimeUnit::MICRO, "UTC"))
                  .get(),
              unzoned.get());
}

TEST(NestedProjectionUtilsTest, AlignTimestampTimezonesMatchesStructChildrenByName) {
    auto utc = arrow::timestamp(arrow::TimeUnit::MICRO, "UTC");
    auto shanghai = arrow::timestamp(arrow::TimeUnit::MICRO, "Asia/Shanghai");
    const std::string json = "[[1, 2], [null, null]]";
    std::shared_ptr<arrow::Array> array =
        arrow::ipc::internal::json::ArrayFromJSON(
            arrow::struct_({arrow::field("unread", utc), arrow::field("read", utc)}), json)
            .ValueOrDie();
    std::shared_ptr<arrow::Array> aligned = NestedProjectionUtils::AlignTimestampTimezones(
        array, arrow::struct_({arrow::field("read", shanghai)}));
    auto expected_type =
        arrow::struct_({arrow::field("unread", utc), arrow::field("read", shanghai)});
    std::shared_ptr<arrow::Array> expected =
        arrow::ipc::internal::json::ArrayFromJSON(expected_type, json).ValueOrDie();
    ASSERT_TRUE(aligned->type()->Equals(expected_type)) << aligned->type()->ToString();
    ASSERT_TRUE(aligned->Equals(*expected));
}

TEST(NestedProjectionUtilsTest, HasNestedSubfieldProjectionNoProjection) {
    auto file_schema = arrow::schema({
        MakeField("f0", arrow::int32(), 1),
        MakeField("f1", arrow::struct_({MakeField("a", arrow::int32(), 2)}), 3),
    });
    auto read_schema = arrow::schema({
        MakeField("f0", arrow::int32(), 1),
        MakeField("f1", arrow::struct_({MakeField("a", arrow::int32(), 2)}), 3),
    });
    ASSERT_OK_AND_ASSIGN(
        auto has_nested_projection,
        NestedProjectionUtils::HasNestedSubfieldProjection(file_schema, read_schema));
    ASSERT_FALSE(has_nested_projection);
}

TEST(NestedProjectionUtilsTest, HasNestedSubfieldProjectionWithProjection) {
    auto file_schema = arrow::schema({
        MakeField("f0", arrow::int32(), 1),
        MakeField(
            "f1",
            arrow::struct_({MakeField("a", arrow::int32(), 2), MakeField("b", arrow::utf8(), 4)}),
            3),
    });
    auto read_schema = arrow::schema({
        MakeField("f0", arrow::int32(), 1),
        MakeField("f1", arrow::struct_({MakeField("a", arrow::int32(), 2)}), 3),
    });
    ASSERT_OK_AND_ASSIGN(
        auto has_nested_projection,
        NestedProjectionUtils::HasNestedSubfieldProjection(file_schema, read_schema));
    ASSERT_TRUE(has_nested_projection);
}

TEST(NestedProjectionUtilsTest, HasNestedSubfieldProjectionVariantAccessReturnsFalse) {
    auto file_schema = arrow::schema({MakeField("v", VariantTypeUtils::UnshreddedStructType(), 1)});
    auto read_schema = arrow::schema({MakeField("v", MakeVariantAccessType(), 1)});

    ASSERT_OK_AND_ASSIGN(
        bool has_nested_projection,
        NestedProjectionUtils::HasNestedSubfieldProjection(file_schema, read_schema));
    ASSERT_FALSE(has_nested_projection);
}

TEST(NestedProjectionUtilsTest, HasNestedSubfieldProjectionNestedStruct) {
    auto file_child =
        arrow::struct_({MakeField("a", arrow::int32(), 3), MakeField("b", arrow::utf8(), 4)});
    auto read_child = arrow::struct_({MakeField("a", arrow::int32(), 3)});
    // The outer struct keeps all its fields; only the child struct is projected.
    auto file_schema =
        arrow::schema({MakeField("f0", arrow::struct_({MakeField("child", file_child, 2)}), 1)});
    auto read_schema =
        arrow::schema({MakeField("f0", arrow::struct_({MakeField("child", read_child, 2)}), 1)});

    ASSERT_OK_AND_ASSIGN(
        bool has_nested_projection,
        NestedProjectionUtils::HasNestedSubfieldProjection(file_schema, read_schema));
    ASSERT_TRUE(has_nested_projection);
}

TEST(NestedProjectionUtilsTest, HasNestedSubfieldProjectionMapKey) {
    auto file_key =
        arrow::struct_({MakeField("a", arrow::int32(), 2), MakeField("b", arrow::utf8(), 3)});
    auto read_key = arrow::struct_({MakeField("a", arrow::int32(), 2)});
    auto file_schema = arrow::schema({MakeField("f0", arrow::map(file_key, arrow::int64()), 1)});
    auto read_schema = arrow::schema({MakeField("f0", arrow::map(read_key, arrow::int64()), 1)});

    ASSERT_OK_AND_ASSIGN(
        bool has_nested_projection,
        NestedProjectionUtils::HasNestedSubfieldProjection(file_schema, read_schema));
    ASSERT_TRUE(has_nested_projection);
}

TEST(NestedProjectionUtilsTest, HasNestedSubfieldProjectionTypeMismatchReturnsInvalid) {
    auto file_schema = arrow::schema({
        MakeField("f0", arrow::struct_({MakeField("a", arrow::int32(), 2)}), 1),
    });
    auto read_schema = arrow::schema({
        MakeField("f0", arrow::list(arrow::field("item", arrow::int32())), 1),
    });

    ASSERT_NOK_WITH_MSG(
        NestedProjectionUtils::HasNestedSubfieldProjection(file_schema, read_schema),
        "requires same nested type kind");
}

TEST(NestedProjectionUtilsTest, HasNestedSubfieldProjectionAtomicTypeMismatchReturnsFalse) {
    auto file_schema = arrow::schema({
        MakeField("f0", arrow::map(arrow::utf8(), arrow::int32()), 1),
    });
    auto read_schema = arrow::schema({
        MakeField("f0", arrow::map(arrow::utf8(), arrow::int16()), 1),
    });

    ASSERT_OK_AND_ASSIGN(
        auto has_nested_projection,
        NestedProjectionUtils::HasNestedSubfieldProjection(file_schema, read_schema));
    ASSERT_FALSE(has_nested_projection);
}

TEST(NestedProjectionUtilsTest, HasNestedSubfieldProjectionMissingStructChildReturnsInvalid) {
    auto file_schema = arrow::schema({
        MakeField(
            "f0",
            arrow::struct_({MakeField("a", arrow::int32(), 2), MakeField("b", arrow::utf8(), 3)}),
            1),
    });
    auto read_schema = arrow::schema({
        MakeField(
            "f0",
            arrow::struct_({MakeField("a", arrow::int32(), 2), MakeField("c", arrow::utf8(), 4)}),
            1),
    });

    ASSERT_NOK_WITH_MSG(
        NestedProjectionUtils::HasNestedSubfieldProjection(file_schema, read_schema),
        "requested struct child");
}

TEST(NestedProjectionUtilsTest, HasNestedSubfieldProjectionMissingTopLevelFieldReturnsInvalid) {
    auto file_schema = arrow::schema({
        MakeField("f0", arrow::int32(), 1),
    });
    auto read_schema = arrow::schema({
        MakeField("f0", arrow::int32(), 1),
        MakeField("f1", arrow::struct_({MakeField("a", arrow::int32(), 2)}), 3),
    });

    ASSERT_NOK_WITH_MSG(
        NestedProjectionUtils::HasNestedSubfieldProjection(file_schema, read_schema),
        "missing in file schema");
}

// ============== GetMapSelectedKeys ==============
TEST(NestedProjectionUtilsTest, GetMapSelectedKeysPresent) {
    auto metadata =
        arrow::KeyValueMetadata::Make({DataField::MAP_SELECTED_KEYS}, {"key1,key2,key3"});
    auto field =
        arrow::field("m", arrow::map(arrow::utf8(), arrow::int32()), /*nullable=*/true, metadata);
    ASSERT_OK_AND_ASSIGN(auto keys, NestedProjectionUtils::GetMapSelectedKeys(field));
    ASSERT_EQ(keys.size(), 3);
    ASSERT_EQ(keys[0], "key1");
    ASSERT_EQ(keys[1], "key2");
    ASSERT_EQ(keys[2], "key3");
}

TEST(NestedProjectionUtilsTest, GetMapSelectedKeysAbsent) {
    auto field = arrow::field("m", arrow::map(arrow::utf8(), arrow::int32()));
    ASSERT_OK_AND_ASSIGN(std::vector<std::string> keys,
                         NestedProjectionUtils::GetMapSelectedKeys(field));
    ASSERT_TRUE(keys.empty());

    auto other_meta_field =
        arrow::field("m", arrow::map(arrow::utf8(), arrow::int32()), /*nullable=*/true,
                     arrow::KeyValueMetadata::Make({std::string(DataField::FIELD_ID)}, {"1"}));
    ASSERT_OK_AND_ASSIGN(std::vector<std::string> other_keys,
                         NestedProjectionUtils::GetMapSelectedKeys(other_meta_field));
    ASSERT_TRUE(other_keys.empty());

    auto dup_meta = arrow::KeyValueMetadata::Make(
        {DataField::MAP_SELECTED_KEYS, DataField::MAP_SELECTED_KEYS}, {"k1,k2", "k3"});
    auto dup_field = arrow::field("m", arrow::map(arrow::utf8(), arrow::int32()),
                                  /*nullable=*/true, dup_meta);
    ASSERT_OK_AND_ASSIGN(std::vector<std::string> dup_keys,
                         NestedProjectionUtils::GetMapSelectedKeys(dup_field));
    ASSERT_EQ(dup_keys, (std::vector<std::string>{"k1", "k2"}));
}

TEST(NestedProjectionUtilsTest, GetMapSelectedKeysEmptyString) {
    auto metadata = arrow::KeyValueMetadata::Make({DataField::MAP_SELECTED_KEYS}, {""});
    auto field =
        arrow::field("m", arrow::map(arrow::utf8(), arrow::int32()), /*nullable=*/true, metadata);
    ASSERT_OK_AND_ASSIGN(auto keys, NestedProjectionUtils::GetMapSelectedKeys(field));
    ASSERT_EQ(keys.size(), 1);
    ASSERT_EQ(keys[0], "");
}

TEST(NestedProjectionUtilsTest, GetMapSelectedKeysContainsEmptyToken) {
    auto metadata = arrow::KeyValueMetadata::Make({DataField::MAP_SELECTED_KEYS}, {"a, ,b"});
    auto field =
        arrow::field("m", arrow::map(arrow::utf8(), arrow::int32()), /*nullable=*/true, metadata);
    ASSERT_OK_AND_ASSIGN(auto keys, NestedProjectionUtils::GetMapSelectedKeys(field));
    ASSERT_EQ(keys.size(), 3);
    ASSERT_EQ(keys[0], "a");
    ASSERT_EQ(keys[1], " ");
    ASSERT_EQ(keys[2], "b");
}

TEST(NestedProjectionUtilsTest, GetMapSelectedKeysWhitespaceOnly) {
    auto metadata = arrow::KeyValueMetadata::Make({DataField::MAP_SELECTED_KEYS}, {"   "});
    auto field =
        arrow::field("m", arrow::map(arrow::utf8(), arrow::int32()), /*nullable=*/true, metadata);
    ASSERT_OK_AND_ASSIGN(auto keys, NestedProjectionUtils::GetMapSelectedKeys(field));
    ASSERT_EQ(keys.size(), 1);
    ASSERT_EQ(keys[0], "   ");
}

TEST(NestedProjectionUtilsTest, GetMapSelectedKeysDuplicateKey) {
    auto metadata = arrow::KeyValueMetadata::Make({DataField::MAP_SELECTED_KEYS}, {"a,b,a"});
    auto field =
        arrow::field("m", arrow::map(arrow::utf8(), arrow::int32()), /*nullable=*/true, metadata);
    ASSERT_NOK_WITH_MSG(NestedProjectionUtils::GetMapSelectedKeys(field),
                        "Duplicate selected key 'a'");
}

TEST(NestedProjectionUtilsTest, GetMapSelectedKeysRejectsMapBlob) {
    auto metadata = arrow::KeyValueMetadata::Make({DataField::MAP_SELECTED_KEYS}, {"a"});
    auto map_type = arrow::map(arrow::utf8(), BlobUtils::ToArrowField("value"));
    auto field = arrow::field("m", map_type, /*nullable=*/true, metadata);
    ASSERT_NOK_WITH_MSG(NestedProjectionUtils::GetMapSelectedKeys(field),
                        "paimon.map.selected-keys is not supported for MAP<..., BLOB>");
    ASSERT_NOK_WITH_MSG(NestedProjectionUtils::HasMapSelectedKeysRecursively(field),
                        "paimon.map.selected-keys is not supported for MAP<..., BLOB>");
}

// ============== MapSharedShreddingAccessField ==============

TEST(NestedProjectionUtilsTest, IsMapSharedShreddingAccessField) {
    auto metadata = arrow::KeyValueMetadata::Make({DataField::MAP_SELECTED_KEYS}, {"a,b"});
    auto access_type =
        arrow::struct_({arrow::field("a", arrow::int64()), arrow::field("b", arrow::int64())});

    ASSERT_TRUE(NestedProjectionUtils::IsMapSharedShreddingAccessField(
        arrow::field("tags", access_type, /*nullable=*/true, metadata)));
    ASSERT_FALSE(
        NestedProjectionUtils::IsMapSharedShreddingAccessField(arrow::field("tags", access_type)));
    ASSERT_FALSE(NestedProjectionUtils::IsMapSharedShreddingAccessField(arrow::field(
        "tags", arrow::map(arrow::utf8(), arrow::int64()), /*nullable=*/true, metadata)));
}

TEST(NestedProjectionUtilsTest, BuildMapSharedShreddingAccessDataType) {
    auto read_type = arrow::struct_({
        arrow::field("a", arrow::int64(), /*nullable=*/true),
        arrow::field("b", arrow::int64(), /*nullable=*/true),
    });
    auto read_metadata = arrow::KeyValueMetadata::Make({DataField::MAP_SELECTED_KEYS}, {"a,b"});
    auto read_field = arrow::field("tags", read_type, /*nullable=*/true, std::move(read_metadata));
    auto data_value_type = arrow::int32();
    auto data_type = arrow::map(arrow::utf8(), data_value_type);

    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<arrow::DataType> result,
        NestedProjectionUtils::BuildMapSharedShreddingAccessDataType(read_field, data_type));
    auto result_struct = checked_pointer_cast<arrow::StructType>(result);
    ASSERT_EQ(result_struct->num_fields(), 2);
    ASSERT_EQ(result_struct->field(0)->name(), "a");
    ASSERT_EQ(result_struct->field(1)->name(), "b");
    ASSERT_TRUE(result_struct->field(0)->type()->Equals(data_value_type));
    ASSERT_TRUE(result_struct->field(1)->type()->Equals(data_value_type));
    ASSERT_TRUE(result_struct->field(0)->nullable());
    ASSERT_TRUE(result_struct->field(1)->nullable());
}

TEST(NestedProjectionUtilsTest, BuildMapSharedShreddingAccessDataTypeInvalidInput) {
    auto access_metadata = arrow::KeyValueMetadata::Make({DataField::MAP_SELECTED_KEYS}, {"a,b"});
    auto access_field = arrow::field("tags", arrow::struct_({arrow::field("a", arrow::int64())}),
                                     /*nullable=*/true, access_metadata);

    ASSERT_NOK_WITH_MSG(
        NestedProjectionUtils::BuildMapSharedShreddingAccessDataType(
            arrow::field("tags", arrow::struct_({arrow::field("a", arrow::int64())})),
            arrow::map(arrow::utf8(), arrow::int64())),
        "is not a selected-key MAP projection");
    ASSERT_NOK_WITH_MSG(
        NestedProjectionUtils::BuildMapSharedShreddingAccessDataType(access_field, arrow::int64()),
        "requires MAP data type");
    ASSERT_NOK_WITH_MSG(NestedProjectionUtils::BuildMapSharedShreddingAccessDataType(
                            access_field, arrow::map(arrow::utf8(), arrow::int64())),
                        "metadata size 2 does not match STRUCT field count 1");

    ASSERT_OK_AND_ASSIGN(auto geom4326, GeospatialType::GeometryField("a", "EPSG:4326"));
    ASSERT_OK_AND_ASSIGN(auto geom3857, GeospatialType::GeometryField("b", "EPSG:3857"));
    auto mismatched_values =
        arrow::field("tags", arrow::struct_({geom4326, geom3857}), true, access_metadata);
    ASSERT_NOK_WITH_MSG(NestedProjectionUtils::BuildMapSharedShreddingAccessDataType(
                            mismatched_values, arrow::map(arrow::utf8(), geom4326)),
                        "same value type");
    auto single_key_meta = arrow::KeyValueMetadata::Make({DataField::MAP_SELECTED_KEYS}, {"a"});
    auto single_key_field = arrow::field("tags", arrow::struct_({geom4326}), true, single_key_meta);
    ASSERT_NOK_WITH_MSG(NestedProjectionUtils::BuildMapSharedShreddingAccessDataType(
                            single_key_field, arrow::map(arrow::utf8(), geom3857)),
                        "Incompatible geospatial type change");
}

// ============== FilterMapArrayBySelectedKeys ==============

class NestedProjectionUtilsMapArrayTest : public ::testing::Test {
 protected:
    // Helper to build a MapArray<string, int32> from vectors of key-value pairs.
    static std::shared_ptr<arrow::Array> BuildStringInt32MapArray(
        const std::vector<std::vector<std::pair<std::string, int32_t>>>& maps,
        const std::vector<bool>& null_mask = {}) {
        arrow::MapBuilder map_builder(arrow::default_memory_pool(),
                                      std::make_shared<arrow::StringBuilder>(),
                                      std::make_shared<arrow::Int32Builder>());
        auto* key_builder = checked_cast<arrow::StringBuilder*>(map_builder.key_builder());
        auto* value_builder = checked_cast<arrow::Int32Builder*>(map_builder.item_builder());
        for (size_t i = 0; i < maps.size(); ++i) {
            if (!null_mask.empty() && !null_mask[i]) {
                EXPECT_TRUE(map_builder.AppendNull().ok());
                continue;
            }
            EXPECT_TRUE(map_builder.Append().ok());
            for (const auto& [k, v] : maps[i]) {
                EXPECT_TRUE(key_builder->Append(k).ok());
                EXPECT_TRUE(value_builder->Append(v).ok());
            }
        }
        std::shared_ptr<arrow::Array> result;
        EXPECT_TRUE(map_builder.Finish(&result).ok());
        return result;
    }
};

TEST_F(NestedProjectionUtilsMapArrayTest, FilterNestedMapPreservesDictionarySibling) {
    auto* pool = arrow::default_memory_pool();
    auto dict_type = arrow::dictionary(arrow::int64(), arrow::large_utf8());
    auto names =
        arrow::ipc::internal::json::ArrayFromJSON(dict_type, R"(["x", "y", "x"])").ValueOrDie();
    auto attrs = BuildStringInt32MapArray({{{"a", 1}}, {}, {{"a", 2}, {"b", 3}}},
                                          /*null_mask=*/{true, false, true});
    auto name_field = MakeField("name", arrow::utf8(), 1);
    auto attrs_field = arrow::field("attrs", attrs->type());
    auto input =
        arrow::StructArray::Make({names, attrs}, {name_field->WithType(dict_type), attrs_field},
                                 attrs->null_bitmap(), attrs->null_count())
            .ValueOrDie();

    auto read_field = arrow::field("g", arrow::struct_({name_field, attrs_field}));
    ASSERT_OK_AND_ASSIGN(
        auto unchanged,
        NestedProjectionUtils::FilterMapArrayBySelectedKeysRecursively(input, read_field, pool));
    ASSERT_EQ(unchanged.get(), input.get());

    auto selected_attrs = attrs_field->WithMetadata(
        arrow::KeyValueMetadata::Make({DataField::MAP_SELECTED_KEYS}, {"b"}));
    auto projected = arrow::field("g", arrow::struct_({name_field, selected_attrs}));
    ASSERT_OK_AND_ASSIGN(auto filtered,
                         NestedProjectionUtils::FilterMapArrayBySelectedKeysRecursively(
                             input->Slice(1), projected, pool));
    ASSERT_TRUE(filtered->ValidateFull().ok());
    auto result = checked_pointer_cast<arrow::StructArray>(filtered);
    ASSERT_EQ(result->length(), 2);
    ASSERT_TRUE(result->IsNull(0));
    ASSERT_TRUE(result->IsValid(1));
    ASSERT_TRUE(result->type()->field(0)->Equals(name_field->WithType(dict_type),
                                                 /*check_metadata=*/true));
    ASSERT_TRUE(result->field(0)->Equals(names->Slice(1)));
    auto expected_attrs = BuildStringInt32MapArray({{}, {{"b", 3}}}, /*null_mask=*/{false, true});
    ASSERT_TRUE(result->field(1)->Equals(expected_attrs));
}

TEST_F(NestedProjectionUtilsMapArrayTest, FilterMapArrayBySelectedKeysBasic) {
    // Map with 3 entries each, select only "a" and "c"
    auto map_array = BuildStringInt32MapArray({
        {{"a", 1}, {"b", 2}, {"c", 3}},
        {{"a", 10}, {"d", 40}},
    });

    std::vector<std::string> selected = {"a", "c"};
    ASSERT_OK_AND_ASSIGN(auto filtered, NestedProjectionUtils::FilterMapArrayBySelectedKeys(
                                            map_array, selected, arrow::default_memory_pool()));

    auto expected = BuildStringInt32MapArray({
        {{"a", 1}, {"c", 3}},
        {{"a", 10}},
    });
    ASSERT_TRUE(filtered->Equals(expected));
}

TEST_F(NestedProjectionUtilsMapArrayTest, FilterMapArrayBySelectedKeysEmptySelectedKeys) {
    auto map_array = BuildStringInt32MapArray({{{"a", 1}}});
    std::vector<std::string> empty_keys;
    ASSERT_OK_AND_ASSIGN(auto filtered, NestedProjectionUtils::FilterMapArrayBySelectedKeys(
                                            map_array, empty_keys, arrow::default_memory_pool()));
    // Should return original array unchanged
    ASSERT_EQ(filtered.get(), map_array.get());
}

TEST_F(NestedProjectionUtilsMapArrayTest, FilterMapArrayBySelectedKeysAllKept) {
    auto map_array = BuildStringInt32MapArray({{{"a", 1}, {"b", 2}}});
    std::vector<std::string> selected = {"a", "b"};
    ASSERT_OK_AND_ASSIGN(auto filtered, NestedProjectionUtils::FilterMapArrayBySelectedKeys(
                                            map_array, selected, arrow::default_memory_pool()));
    ASSERT_TRUE(filtered->Equals(map_array));
}

TEST_F(NestedProjectionUtilsMapArrayTest, FilterMapArrayBySelectedKeysNoneKept) {
    auto map_array = BuildStringInt32MapArray({{{"a", 1}, {"b", 2}}});
    std::vector<std::string> selected = {"x", "y"};
    ASSERT_OK_AND_ASSIGN(auto filtered, NestedProjectionUtils::FilterMapArrayBySelectedKeys(
                                            map_array, selected, arrow::default_memory_pool()));
    auto expected = BuildStringInt32MapArray({{}});
    ASSERT_TRUE(filtered->Equals(expected));
}

TEST_F(NestedProjectionUtilsMapArrayTest, FilterMapArrayBySelectedKeysEmptyStringKeySelected) {
    auto map_array = BuildStringInt32MapArray({{{"a", 1}, {"", 9}, {"b", 2}}});
    std::vector<std::string> selected = {""};
    ASSERT_OK_AND_ASSIGN(auto filtered, NestedProjectionUtils::FilterMapArrayBySelectedKeys(
                                            map_array, selected, arrow::default_memory_pool()));
    auto expected = BuildStringInt32MapArray({{{"", 9}}});
    ASSERT_TRUE(filtered->Equals(expected));
}

TEST_F(NestedProjectionUtilsMapArrayTest, FilterMapArrayBySelectedKeysWithNull) {
    // maps[0] = {"a":1}, maps[1] = null, maps[2] = {"b":2,"c":3}
    auto map_array =
        BuildStringInt32MapArray({{{"a", 1}}, {}, {{"b", 2}, {"c", 3}}}, {true, false, true});

    std::vector<std::string> selected = {"a", "c"};
    ASSERT_OK_AND_ASSIGN(auto filtered, NestedProjectionUtils::FilterMapArrayBySelectedKeys(
                                            map_array, selected, arrow::default_memory_pool()));
    auto expected = BuildStringInt32MapArray({{{"a", 1}}, {}, {{"c", 3}}}, {true, false, true});
    ASSERT_TRUE(filtered->Equals(expected));
}

TEST_F(NestedProjectionUtilsMapArrayTest, FilterMapArrayBySelectedKeysEmptyArray) {
    auto map_array = BuildStringInt32MapArray({});
    std::vector<std::string> selected = {"a"};
    ASSERT_OK_AND_ASSIGN(auto filtered, NestedProjectionUtils::FilterMapArrayBySelectedKeys(
                                            map_array, selected, arrow::default_memory_pool()));
    auto expected = BuildStringInt32MapArray({});
    ASSERT_TRUE(filtered->Equals(expected));
}

TEST_F(NestedProjectionUtilsMapArrayTest, FilterMapArrayBySelectedKeysSelectedOrderWins) {
    auto map_array = BuildStringInt32MapArray({{{"a", 1}, {"b", 2}, {"c", 3}}});
    std::vector<std::string> selected = {"c", "a"};

    ASSERT_OK_AND_ASSIGN(auto filtered, NestedProjectionUtils::FilterMapArrayBySelectedKeys(
                                            map_array, selected, arrow::default_memory_pool()));
    auto expected = BuildStringInt32MapArray({{{"c", 3}, {"a", 1}}});
    ASSERT_TRUE(filtered->Equals(expected));
}

TEST_F(NestedProjectionUtilsMapArrayTest, FilterMapArrayBySelectedKeysDuplicateSelectedKeys) {
    auto map_array = BuildStringInt32MapArray({{{"a", 1}, {"b", 2}}});
    std::vector<std::string> selected = {"a", "a"};

    ASSERT_NOK_WITH_MSG(NestedProjectionUtils::FilterMapArrayBySelectedKeys(
                            map_array, selected, arrow::default_memory_pool()),
                        "Duplicate selected key 'a'");
}

TEST_F(NestedProjectionUtilsMapArrayTest, FilterMapArrayBySelectedKeysDictionaryStringKey) {
    auto map_array = BuildStringInt32MapArray({
        {{"a", 1}, {"b", 2}, {"c", 3}},
        {{"c", 30}, {"a", 10}},
    });
    auto map = checked_pointer_cast<arrow::MapArray>(map_array);
    auto string_keys = checked_pointer_cast<arrow::StringArray>(map->keys());

    arrow::StringDictionaryBuilder dict_builder(arrow::default_memory_pool());
    for (int64_t i = 0; i < string_keys->length(); ++i) {
        ASSERT_TRUE(dict_builder.Append(string_keys->GetView(i)).ok());
    }
    auto dict_keys_result = dict_builder.Finish();
    ASSERT_TRUE(dict_keys_result.ok());
    auto dict_keys = dict_keys_result.ValueUnsafe();

    auto dict_map_type = arrow::map(dict_keys->type(), map->items()->type());
    auto dict_map_array = std::make_shared<arrow::MapArray>(
        dict_map_type, map->length(), map->value_offsets(), dict_keys, map->items(),
        map->null_bitmap(), map->null_count(), map->offset());

    std::vector<std::string> selected = {"c", "a"};
    ASSERT_OK_AND_ASSIGN(auto filtered,
                         NestedProjectionUtils::FilterMapArrayBySelectedKeys(
                             dict_map_array, selected, arrow::default_memory_pool()));

    auto expected = BuildStringInt32MapArray({
        {{"c", 3}, {"a", 1}},
        {{"c", 30}, {"a", 10}},
    });
    ASSERT_TRUE(filtered->Equals(expected));
}

TEST_F(NestedProjectionUtilsMapArrayTest, FilterMapArrayBySelectedKeysDictionaryLargeStringKey) {
    auto map_array = BuildStringInt32MapArray({{{"a", 1}, {"b", 2}}});
    auto map = checked_pointer_cast<arrow::MapArray>(map_array);

    arrow::LargeStringBuilder dict_value_builder(arrow::default_memory_pool());
    ASSERT_TRUE(dict_value_builder.Append("a").ok());
    ASSERT_TRUE(dict_value_builder.Append("b").ok());
    std::shared_ptr<arrow::Array> dict_values;
    ASSERT_TRUE(dict_value_builder.Finish(&dict_values).ok());

    arrow::Int64Builder index_builder(arrow::default_memory_pool());
    ASSERT_TRUE(index_builder.Append(0).ok());
    ASSERT_TRUE(index_builder.Append(1).ok());
    std::shared_ptr<arrow::Array> indices;
    ASSERT_TRUE(index_builder.Finish(&indices).ok());

    auto dict_type = arrow::dictionary(arrow::int64(), arrow::large_utf8());
    auto large_string_dict_keys_result =
        arrow::DictionaryArray::FromArrays(dict_type, indices, dict_values);
    ASSERT_TRUE(large_string_dict_keys_result.ok());
    auto large_string_dict_keys = large_string_dict_keys_result.ValueUnsafe();

    auto dict_map_type = arrow::map(large_string_dict_keys->type(), map->items()->type());
    auto dict_map_array = std::make_shared<arrow::MapArray>(
        dict_map_type, map->length(), map->value_offsets(), large_string_dict_keys, map->items(),
        map->null_bitmap(), map->null_count(), map->offset());

    ASSERT_OK_AND_ASSIGN(auto filtered, NestedProjectionUtils::FilterMapArrayBySelectedKeys(
                                            dict_map_array, {"a"}, arrow::default_memory_pool()));
    auto expected = BuildStringInt32MapArray({{{"a", 1}}});
    ASSERT_TRUE(filtered->Equals(expected));
}

}  // namespace paimon::test
