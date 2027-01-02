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

#include "paimon/core/bucket/binary_row_key_hasher.h"

#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "arrow/api.h"
#include "arrow/ipc/json_simple.h"
#include "gtest/gtest.h"
#include "paimon/common/data/binary_row.h"
#include "paimon/common/data/binary_row_writer.h"
#include "paimon/common/utils/checked_cast.h"
#include "paimon/data/decimal.h"
#include "paimon/data/timestamp.h"
#include "paimon/memory/memory_pool.h"
#include "paimon/testing/utils/testharness.h"

namespace paimon::test {

TEST(BinaryRowKeyHasherTest, AllSupportedPrimitiveTypesAndCompositeKeys) {
    auto pool = GetDefaultPool();
    auto fields = arrow::FieldVector{
        arrow::field("f_bool", arrow::boolean()),
        arrow::field("f_i8", arrow::int8()),
        arrow::field("f_i16", arrow::int16()),
        arrow::field("f_i32", arrow::int32()),
        arrow::field("f_i64", arrow::int64()),
        arrow::field("f_f32", arrow::float32()),
        arrow::field("f_f64", arrow::float64()),
        arrow::field("f_date", arrow::date32()),
        arrow::field("f_time", arrow::time32(arrow::TimeUnit::MILLI)),
        arrow::field("f_str", arrow::utf8()),
        arrow::field("f_bin", arrow::binary()),
        arrow::field("f_ts_ms", arrow::timestamp(arrow::TimeUnit::MILLI)),
        arrow::field("f_ts_sec", arrow::timestamp(arrow::TimeUnit::SECOND)),
        arrow::field("f_ts_us", arrow::timestamp(arrow::TimeUnit::MICRO, "UTC")),
        arrow::field("f_ts_ns", arrow::timestamp(arrow::TimeUnit::NANO)),
        arrow::field("f_dec_small", arrow::decimal128(10, 2)),
        arrow::field("f_dec_large", arrow::decimal128(25, 4)),
    };
    auto struct_type = arrow::struct_(fields);
    auto struct_array = checked_pointer_cast<arrow::StructArray>(
        arrow::ipc::internal::json::ArrayFromJSON(struct_type,
                                                  R"([
                [true, 1, 2, 3, 4, 1.5, 2.25, 19000, 12345, "hello", "ab", 1700000000123, 1700000000, 1700000000123456, 1700000000123456789, "-123.45", "-12345678901234567890.1234"],
                [null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null]
            ])")
            .ValueOrDie());

    std::vector<std::string> key_names;
    key_names.reserve(fields.size());
    for (const auto& f : fields) {
        key_names.push_back(f->name());
    }

    ASSERT_OK_AND_ASSIGN(std::vector<int32_t> hashes,
                         BinaryRowKeyHasher::ComputeHashes(struct_array, key_names, pool.get()));
    ASSERT_EQ(hashes.size(), 2u);

    std::vector<int32_t> ptr_hashes(2, 0);
    ASSERT_OK(BinaryRowKeyHasher::ComputeHashes(struct_array, pool.get(), ptr_hashes.data()));
    ASSERT_EQ(ptr_hashes, hashes);

    auto empty_fields_array = checked_pointer_cast<arrow::StructArray>(
        arrow::ipc::internal::json::ArrayFromJSON(arrow::struct_({}), "[{},{}]").ValueOrDie());
    std::vector<int32_t> empty_field_hashes(2, 0);
    ASSERT_OK(BinaryRowKeyHasher::ComputeHashes(empty_fields_array, pool.get(),
                                                empty_field_hashes.data()));
    EXPECT_EQ(empty_field_hashes, (std::vector<int32_t>{BinaryRow::EmptyRow().HashCode(),
                                                        BinaryRow::EmptyRow().HashCode()}));

    auto sliced = checked_pointer_cast<arrow::StructArray>(struct_array->Slice(1, 1));
    ASSERT_OK_AND_ASSIGN(std::vector<int32_t> sliced_hashes,
                         BinaryRowKeyHasher::ComputeHashes(sliced, key_names, pool.get()));
    ASSERT_EQ(sliced_hashes, (std::vector<int32_t>{hashes[1]}));

    BinaryRow row(static_cast<int32_t>(fields.size()));
    BinaryRowWriter writer(&row, /*initial_size=*/1024, pool.get());

    writer.Reset();
    writer.WriteBoolean(0, true);
    writer.WriteByte(1, 1);
    writer.WriteShort(2, 2);
    writer.WriteInt(3, 3);
    writer.WriteLong(4, 4);
    writer.WriteFloat(5, 1.5f);
    writer.WriteDouble(6, 2.25);
    writer.WriteInt(7, 19000);
    writer.WriteInt(8, 12345);
    writer.WriteStringView(9, std::string_view("hello"));
    writer.WriteStringView(10, std::string_view("ab"));
    writer.WriteTimestamp(11, Timestamp(1700000000123LL, 0), /*precision=*/3);
    writer.WriteTimestamp(12, Timestamp(1700000000000LL, 0), /*precision=*/0);
    writer.WriteTimestamp(13, Timestamp(1700000000123LL, 456000), /*precision=*/6);
    writer.WriteTimestamp(14, Timestamp(1700000000123LL, 456789), /*precision=*/9);
    writer.WriteDecimal(15, Decimal(10, 2, -12345), /*precision=*/10);
    arrow::Decimal128 large_dec =
        arrow::Decimal128::FromString("-123456789012345678901234").ValueOrDie();
    writer.WriteDecimal(
        16,
        Decimal(25, 4,
                static_cast<Decimal::int128_t>(
                    (static_cast<Decimal::uint128_t>(static_cast<uint64_t>(large_dec.high_bits()))
                     << 64) |
                    large_dec.low_bits())),
        /*precision=*/25);
    writer.Complete();
    ASSERT_EQ(hashes[0], row.HashCode());
    ASSERT_EQ(hashes[0], 956022234);

    writer.Reset();
    for (int32_t i = 0; i < 13; ++i) {
        writer.SetNullAt(i);
    }
    writer.WriteTimestamp(13, std::nullopt, /*precision=*/6);
    writer.WriteTimestamp(14, std::nullopt, /*precision=*/9);
    writer.SetNullAt(15);
    writer.WriteDecimal(16, std::nullopt, /*precision=*/25);
    writer.Complete();
    ASSERT_EQ(hashes[1], row.HashCode());
    ASSERT_EQ(hashes[1], -1916672893);

    const std::vector<std::pair<std::string, int32_t>> java_single_field_hashes = {
        {"f_str", 243722546},       {"f_bin", -425866811},      {"f_ts_ms", -1285420957},
        {"f_ts_sec", -234226969},   {"f_ts_us", 1196670069},    {"f_ts_ns", -71831406},
        {"f_dec_small", 280263423}, {"f_dec_large", 2013574592}};
    for (const auto& [field_name, expected_java_hash] : java_single_field_hashes) {
        ASSERT_OK_AND_ASSIGN(
            std::vector<int32_t> field_hashes,
            BinaryRowKeyHasher::ComputeHashes(struct_array, {field_name}, pool.get()));
        ASSERT_EQ(field_hashes.size(), 2u);
        EXPECT_EQ(field_hashes[0], expected_java_hash) << field_name;
    }
}

TEST(BinaryRowKeyHasherTest, EmptyBatchAndValidationErrors) {
    auto pool = GetDefaultPool();
    auto struct_type =
        arrow::struct_({arrow::field("id", arrow::int32()),
                        arrow::field("t_sec", arrow::time32(arrow::TimeUnit::SECOND)),
                        arrow::field("arr", arrow::list(arrow::int32()))});
    auto empty_array = checked_pointer_cast<arrow::StructArray>(
        arrow::ipc::internal::json::ArrayFromJSON(struct_type, "[]").ValueOrDie());

    ASSERT_OK_AND_ASSIGN(std::vector<int32_t> empty_hashes,
                         BinaryRowKeyHasher::ComputeHashes(empty_array, {"id"}, pool.get()));
    ASSERT_TRUE(empty_hashes.empty());

    ASSERT_NOK_WITH_MSG(BinaryRowKeyHasher::ComputeHashes(nullptr, {"id"}, pool.get()),
                        "StructArray must not be null");
    ASSERT_NOK_WITH_MSG(BinaryRowKeyHasher::ComputeHashes(empty_array, {"id"}, nullptr),
                        "MemoryPool must not be null");
    ASSERT_NOK_WITH_MSG(BinaryRowKeyHasher::ComputeHashes(empty_array, {}, pool.get()),
                        "must not be empty");
    ASSERT_NOK_WITH_MSG(BinaryRowKeyHasher::ComputeHashes(empty_array, {"missing"}, pool.get()),
                        "Cannot find primary key field 'missing'");
    ASSERT_NOK_WITH_MSG(BinaryRowKeyHasher::ComputeHashes(empty_array, {"t_sec"}, pool.get()),
                        "Only millisecond TIME is supported as a bucket key");
    ASSERT_NOK_WITH_MSG(BinaryRowKeyHasher::ComputeHashes(empty_array, {"arr"}, pool.get()),
                        "not support in write bucket row");

    auto valid_key_type = arrow::struct_({arrow::field("id", arrow::int32())});
    auto empty_valid_array = checked_pointer_cast<arrow::StructArray>(
        arrow::ipc::internal::json::ArrayFromJSON(valid_key_type, "[]").ValueOrDie());
    ASSERT_OK(BinaryRowKeyHasher::ComputeHashes(empty_valid_array, pool.get(), nullptr));
    ASSERT_NOK_WITH_MSG(BinaryRowKeyHasher::ComputeHashes(empty_array, pool.get(), nullptr),
                        "Only millisecond TIME is supported as a bucket key");
    int32_t out_hash = 0;
    ASSERT_NOK_WITH_MSG(BinaryRowKeyHasher::ComputeHashes(nullptr, pool.get(), &out_hash),
                        "StructArray must not be null");
    ASSERT_NOK_WITH_MSG(BinaryRowKeyHasher::ComputeHashes(empty_valid_array, nullptr, &out_hash),
                        "MemoryPool must not be null");
    auto non_empty = checked_pointer_cast<arrow::StructArray>(
        arrow::ipc::internal::json::ArrayFromJSON(valid_key_type, "[[1]]").ValueOrDie());
    ASSERT_NOK_WITH_MSG(BinaryRowKeyHasher::ComputeHashes(non_empty, pool.get(), nullptr),
                        "hashes must not be null");
}

}  // namespace paimon::test
