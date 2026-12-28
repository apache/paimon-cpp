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
#include "paimon/core/deletionvectors/deletion_vector.h"

#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <optional>
#include <set>
#include <vector>

#include "gtest/gtest.h"
#include "paimon/common/io/byte_array_output_stream.h"
#include "paimon/common/io/data_output_stream.h"
#include "paimon/core/deletionvectors/bitmap64_deletion_vector.h"
#include "paimon/core/deletionvectors/bitmap_deletion_vector.h"
#include "paimon/core/io/data_file_meta.h"
#include "paimon/core/table/source/deletion_file.h"
#include "paimon/io/byte_array_input_stream.h"
#include "paimon/io/data_input_stream.h"
#include "paimon/testing/utils/testharness.h"

namespace paimon::test {

namespace {

void AppendInt32BigEndian(std::vector<uint8_t>* bytes, int32_t value) {
    bytes->push_back(static_cast<uint8_t>((value >> 24) & 0xFF));
    bytes->push_back(static_cast<uint8_t>((value >> 16) & 0xFF));
    bytes->push_back(static_cast<uint8_t>((value >> 8) & 0xFF));
    bytes->push_back(static_cast<uint8_t>(value & 0xFF));
}

std::shared_ptr<DataFileMeta> CreateDataFileMeta(const std::string& file_name) {
    return std::make_shared<DataFileMeta>(
        file_name, /*file_size=*/100, /*row_count=*/10, DataFileMeta::EmptyMinKey(),
        DataFileMeta::EmptyMaxKey(), SimpleStats::EmptyStats(), SimpleStats::EmptyStats(),
        /*min_sequence_number=*/0, /*max_sequence_number=*/0, /*schema_id=*/0,
        DataFileMeta::DUMMY_LEVEL, std::vector<std::optional<std::string>>{}, Timestamp(0, 0),
        std::nullopt, nullptr, FileSource::Append(), std::nullopt, std::nullopt, std::nullopt,
        std::nullopt, /*column_max_sequence_numbers=*/std::nullopt);
}

}  // namespace

TEST(DeletionVectorTest, TestSimple) {
    std::set<int32_t> to_deleted;
    for (int32_t i = 0; i < 10000; i++) {
        to_deleted.insert(paimon::test::RandomNumber(0, 100000000l));
    }
    std::set<int32_t> not_deleted;
    for (int32_t i = 0; i < 10000; i++) {
        if (to_deleted.find(i) == to_deleted.end()) {
            not_deleted.insert(i);
        }
    }
    RoaringBitmap32 roaring;
    auto deletion_vector = std::make_unique<BitmapDeletionVector>(roaring);
    ASSERT_TRUE(deletion_vector->IsEmpty());
    for (auto i : to_deleted) {
        if (i % 2 == 0) {
            ASSERT_OK(deletion_vector->Delete(i));
        } else {
            ASSERT_TRUE(deletion_vector->CheckedDelete(i).value());
            ASSERT_FALSE(deletion_vector->CheckedDelete(i).value());
        }
    }
    auto pool = GetDefaultPool();
    auto output = std::make_shared<ByteArrayOutputStream>(
        std::make_unique<MemorySegmentOutputStream>(1024, pool));
    DataOutputStream out(output);
    ASSERT_OK_AND_ASSIGN(int32_t length, deletion_vector->SerializeTo(pool, &out));
    ASSERT_OK_AND_ASSIGN(auto bytes, output->Finish(pool.get()));
    auto input = std::make_shared<ByteArrayInputStream>(bytes->data(), bytes->size());
    DataInputStream in(input);
    ASSERT_OK_AND_ASSIGN(auto de_deletion_vector, DeletionVector::Read(&in, length, pool.get()));
    ASSERT_EQ(input->GetPos().value(), bytes->size());

    ASSERT_FALSE(deletion_vector->IsEmpty());
    ASSERT_FALSE(de_deletion_vector->IsEmpty());

    for (auto i : to_deleted) {
        ASSERT_TRUE(deletion_vector->IsDeleted(i).value());
        ASSERT_TRUE(de_deletion_vector->IsDeleted(i).value());
    }
    for (auto i : not_deleted) {
        ASSERT_FALSE(deletion_vector->IsDeleted(i).value());
        ASSERT_FALSE(de_deletion_vector->IsDeleted(i).value());
    }
}
TEST(DeletionVectorTest, TestCompatibleWithJava) {
    // generated from java, with magic_num and bitmap, deleted row is {1, 2, 4}
    std::vector<uint8_t> data = {94, 67, 242, 208, 58, 48, 0, 0, 1, 0, 0, 0, 0,
                                 0,  2,  0,   16,  0,  0,  0, 1, 0, 2, 0, 4, 0};
    auto pool = GetDefaultPool();
    auto serialize_bytes = std::make_shared<Bytes>(data.size(), pool.get());
    memcpy(serialize_bytes->data(), data.data(), data.size());

    // Wrap the Java payload in a record with its length and CRC.
    std::vector<uint8_t> record;
    AppendInt32BigEndian(&record, data.size());
    record.insert(record.end(), data.begin(), data.end());
    AppendInt32BigEndian(&record, 0x5235C7CF);
    auto input = std::make_shared<ByteArrayInputStream>(
        reinterpret_cast<const char*>(record.data()), record.size());
    DataInputStream in(input);
    ASSERT_OK_AND_ASSIGN(auto deletion_vector, DeletionVector::Read(&in, data.size(), pool.get()));
    ASSERT_EQ(input->GetPos().value(), record.size());
    std::vector<bool> expected = {false, true, true, false, true, false};
    std::vector<bool> result;
    for (size_t i = 0; i < expected.size(); i++) {
        result.emplace_back(deletion_vector->IsDeleted(i).value());
    }
    ASSERT_EQ(expected, result);

    // test serialize
    ASSERT_OK_AND_ASSIGN(auto serialized_dv, deletion_vector->SerializeToBytes(pool));
    ASSERT_EQ(*serialized_dv, *serialize_bytes);

    // Change position 4 to 5 without changing the length or cardinality.
    record[record.size() - sizeof(int32_t) - sizeof(uint16_t)] = 5;
    ASSERT_OK(in.Seek(0));
    ASSERT_NOK_WITH_MSG(DeletionVector::Read(&in, data.size(), pool.get()), "CRC32 mismatch");
}

TEST(DeletionVectorTest, ReadFromDataInputStreamLengthMismatch) {
    std::vector<uint8_t> data;
    AppendInt32BigEndian(&data, /*value=*/8);
    AppendInt32BigEndian(&data, BitmapDeletionVector::MAGIC_NUMBER);

    auto input_stream = std::make_shared<ByteArrayInputStream>(
        reinterpret_cast<const char*>(data.data()), data.size());
    DataInputStream in(input_stream);
    auto pool = GetDefaultPool();
    ASSERT_NOK_WITH_MSG(DeletionVector::Read(&in, /*length=*/9, pool.get()), "Size not match");
}

TEST(DeletionVectorTest, ReadFromDataInputStreamInvalidBitmapLength) {
    std::vector<uint8_t> data;
    AppendInt32BigEndian(&data, /*value=*/3);
    AppendInt32BigEndian(&data, BitmapDeletionVector::MAGIC_NUMBER);

    auto input_stream = std::make_shared<ByteArrayInputStream>(
        reinterpret_cast<const char*>(data.data()), data.size());
    DataInputStream in(input_stream);
    auto pool = GetDefaultPool();

    ASSERT_NOK_WITH_MSG(DeletionVector::Read(&in, std::nullopt, pool.get()),
                        "Invalid bitmap length");
}

TEST(DeletionVectorTest, ReadFromDataInputStreamBitmap64) {
    auto pool = GetDefaultPool();
    Bitmap64DeletionVector dv;
    std::vector<int64_t> positions = {1, (1LL << 32) + 7, (2LL << 32) + 3};
    for (const auto& position : positions) {
        ASSERT_OK(dv.Delete(position));
    }
    auto output = std::make_shared<ByteArrayOutputStream>(
        std::make_unique<MemorySegmentOutputStream>(1024, pool));
    DataOutputStream out(output);
    ASSERT_OK_AND_ASSIGN(int32_t length, dv.SerializeTo(pool, &out));
    ASSERT_OK_AND_ASSIGN(auto bytes, output->Finish(pool.get()));
    ASSERT_EQ(length, bytes->size());

    auto input = std::make_shared<ByteArrayInputStream>(bytes->data(), bytes->size());
    DataInputStream in(input);
    ASSERT_OK_AND_ASSIGN(auto decoded, DeletionVector::Read(&in, length, pool.get()));
    ASSERT_TRUE(dynamic_cast<Bitmap64DeletionVector*>(decoded.get()));
    ASSERT_EQ(decoded->GetCardinality().value(), positions.size());
    for (const auto& position : positions) {
        ASSERT_TRUE(decoded->IsDeleted(position).value());
    }
    ASSERT_FALSE(decoded->IsDeleted((1LL << 32) + 8).value());
    ASSERT_EQ(input->GetPos().value(), bytes->size());

    bytes->data()[bytes->size() - 1] ^= 1;
    ASSERT_OK(in.Seek(0));
    ASSERT_NOK_WITH_MSG(DeletionVector::Read(&in, length, pool.get()), "CRC32 mismatch");
}

TEST(DeletionVectorTest, ReadFromDataInputStreamInvalidMagicNumber) {
    std::vector<uint8_t> data;
    AppendInt32BigEndian(&data, /*value=*/8);
    AppendInt32BigEndian(&data, /*value=*/123456789);

    auto input_stream = std::make_shared<ByteArrayInputStream>(
        reinterpret_cast<const char*>(data.data()), data.size());
    DataInputStream in(input_stream);
    auto pool = GetDefaultPool();

    ASSERT_NOK_WITH_MSG(DeletionVector::Read(&in, std::nullopt, pool.get()),
                        "Invalid magic number");
}

TEST(DeletionVectorTest, CreateDeletionFileMap) {
    std::vector<std::shared_ptr<DataFileMeta>> data_files = {CreateDataFileMeta("file-0.orc"),
                                                             CreateDataFileMeta("file-1.orc"),
                                                             CreateDataFileMeta("file-2.orc")};

    auto empty_map = DeletionVector::CreateDeletionFileMap(data_files, {});
    ASSERT_TRUE(empty_map.empty());

    DeletionFile deletion_file_0("dv-0", /*offset=*/10, /*length=*/20, /*cardinality=*/3);
    DeletionFile deletion_file_2("dv-2", /*offset=*/30, /*length=*/40, std::nullopt);
    std::vector<std::optional<DeletionFile>> deletion_files = {deletion_file_0, std::nullopt,
                                                               deletion_file_2};

    auto deletion_file_map = DeletionVector::CreateDeletionFileMap(data_files, deletion_files);
    ASSERT_EQ(deletion_file_map.size(), 2);
    ASSERT_EQ(deletion_file_map.at("file-0.orc"), deletion_file_0);
    ASSERT_EQ(deletion_file_map.count("file-1.orc"), 0);
    ASSERT_EQ(deletion_file_map.at("file-2.orc"), deletion_file_2);

    DeletionFile deletion_file_0_new("dv-0-new", /*offset=*/50, /*length=*/60,
                                     /*cardinality=*/7);
    std::vector<std::shared_ptr<DataFileMeta>> duplicate_data_files = {
        CreateDataFileMeta("file-0.orc"), CreateDataFileMeta("file-0.orc")};
    std::vector<std::optional<DeletionFile>> duplicate_deletion_files = {deletion_file_0,
                                                                         deletion_file_0_new};

    auto duplicate_deletion_file_map =
        DeletionVector::CreateDeletionFileMap(duplicate_data_files, duplicate_deletion_files);
    ASSERT_EQ(duplicate_deletion_file_map.size(), 1);
    ASSERT_EQ(duplicate_deletion_file_map.at("file-0.orc"), deletion_file_0_new);
}

}  // namespace paimon::test
