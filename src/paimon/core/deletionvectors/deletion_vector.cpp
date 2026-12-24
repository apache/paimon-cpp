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

#include <cassert>
#include <cstddef>
#include <limits>
#include <string>

#include "arrow/util/crc32.h"
#include "fmt/format.h"
#include "paimon/common/utils/math.h"
#include "paimon/core/deletionvectors/bitmap64_deletion_vector.h"
#include "paimon/core/deletionvectors/bitmap_deletion_vector.h"
#include "paimon/core/deletionvectors/bucketed_dv_maintainer.h"
#include "paimon/core/table/source/deletion_file.h"
#include "paimon/fs/file_system.h"
#include "paimon/io/data_input_stream.h"
#include "paimon/memory/memory_pool.h"

namespace paimon {

DeletionVector::Factory DeletionVector::CreateFactory(
    const std::shared_ptr<FileSystem>& file_system,
    const std::unordered_map<std::string, DeletionFile>& deletion_file_map,
    const std::shared_ptr<MemoryPool>& pool) {
    return [file_system, deletion_file_map,
            pool](const std::string& file_name) -> Result<std::shared_ptr<DeletionVector>> {
        auto iter = deletion_file_map.find(file_name);
        if (iter != deletion_file_map.end()) {
            PAIMON_ASSIGN_OR_RAISE(
                std::shared_ptr<DeletionVector> dv,
                DeletionVector::Read(file_system.get(), iter->second, pool.get()));
            return dv;
        }
        return std::shared_ptr<DeletionVector>();
    };
}

DeletionVector::Factory DeletionVector::CreateFactory(
    const std::shared_ptr<BucketedDvMaintainer>& dv_maintainer) {
    return
        [dv_maintainer](const std::string& file_name) -> Result<std::shared_ptr<DeletionVector>> {
            if (dv_maintainer) {
                return dv_maintainer->DeletionVectorOf(file_name).value_or(
                    std::shared_ptr<DeletionVector>());
            }
            return std::shared_ptr<DeletionVector>();
        };
}

std::unordered_map<std::string, DeletionFile> DeletionVector::CreateDeletionFileMap(
    const std::vector<std::shared_ptr<DataFileMeta>>& data_files,
    const std::vector<std::optional<DeletionFile>>& deletion_files) {
    std::unordered_map<std::string, DeletionFile> deletion_file_map;
    if (deletion_files.empty()) {
        return deletion_file_map;
    }
    assert(deletion_files.size() == data_files.size());
    for (size_t i = 0; i < deletion_files.size(); i++) {
        if (deletion_files[i] != std::nullopt) {
            deletion_file_map.insert_or_assign(data_files[i]->file_name, deletion_files[i].value());
        }
    }
    return deletion_file_map;
}

Result<PAIMON_UNIQUE_PTR<DeletionVector>> DeletionVector::Read(const FileSystem* file_system,
                                                               const DeletionFile& deletion_file,
                                                               MemoryPool* pool) {
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<InputStream> input,
                           file_system->Open(deletion_file.path));
    DataInputStream file_input_stream(input);
    PAIMON_RETURN_NOT_OK(file_input_stream.Seek(deletion_file.offset));
    return Read(&file_input_stream, deletion_file.length, pool);
}

Result<PAIMON_UNIQUE_PTR<DeletionVector>> DeletionVector::Read(DataInputStream* input_stream,
                                                               std::optional<int64_t> length,
                                                               MemoryPool* pool) {
    PAIMON_ASSIGN_OR_RAISE(int32_t bitmap_length, input_stream->ReadValue<int32_t>());
    PAIMON_ASSIGN_OR_RAISE(int32_t magic_number, input_stream->ReadValue<int32_t>());

    const bool is_bitmap64 = EndianSwapValue(magic_number) == Bitmap64DeletionVector::MAGIC_NUMBER;
    if (!is_bitmap64 && magic_number != BitmapDeletionVector::MAGIC_NUMBER) {
        return Status::Invalid(fmt::format(
            "Invalid magic number: {}, v1 dv magic number: {}, v2 magic number: {}", magic_number,
            BitmapDeletionVector::MAGIC_NUMBER, Bitmap64DeletionVector::MAGIC_NUMBER));
    }
    // Only DV64 includes the length prefix and CRC in the metadata length.
    const int32_t overhead = is_bitmap64 ? Bitmap64DeletionVector::LENGTH_SIZE_BYTES +
                                               Bitmap64DeletionVector::CRC_SIZE_BYTES
                                         : 0;
    constexpr int32_t magic_size = sizeof(magic_number);
    if (bitmap_length < magic_size ||
        bitmap_length > std::numeric_limits<int32_t>::max() - overhead) {
        return Status::Invalid(fmt::format("Invalid bitmap length: {}", bitmap_length));
    }
    const int32_t record_length = bitmap_length + overhead;
    if (length && record_length != *length) {
        return Status::Invalid(fmt::format("Size not match, actual size: {}, expected size: {}",
                                           record_length, *length));
    }
    auto bytes = Bytes::AllocateBytes(bitmap_length - magic_size, pool);
    PAIMON_RETURN_NOT_OK(input_stream->ReadBytes(bytes.get()));
    PAIMON_ASSIGN_OR_RAISE(int32_t stored_crc, input_stream->ReadValue<int32_t>());
    // Both writers checksum the original magic bytes followed by the serialized bitmap.
    const int32_t encoded_magic = ToBigEndian(magic_number);
    uint32_t crc = arrow::internal::crc32(0, &encoded_magic, magic_size);
    if (bytes->size() > 0) {
        crc = arrow::internal::crc32(crc, bytes->data(), bytes->size());
    }
    if (crc != static_cast<uint32_t>(stored_crc)) {
        return Status::Invalid("Deletion vector CRC32 mismatch");
    }
    if (is_bitmap64) {
        return Bitmap64DeletionVector::DeserializeWithoutMagicNumber(bytes->data(), bytes->size(),
                                                                     pool);
    }
    return BitmapDeletionVector::DeserializeWithoutMagicNumber(bytes->data(), bytes->size(), pool);
}

PAIMON_UNIQUE_PTR<DeletionVector> DeletionVector::FromPrimitiveArray(
    const std::vector<char>& is_deleted, MemoryPool* pool) {
    RoaringBitmap32 roaring;
    for (size_t i = 0; i < is_deleted.size(); i++) {
        if (is_deleted[i] == static_cast<char>(1)) {
            roaring.Add(i);
        }
    }
    return pool->AllocateUnique<BitmapDeletionVector>(roaring);
}

}  // namespace paimon
