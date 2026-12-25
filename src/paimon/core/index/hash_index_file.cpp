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

#include "paimon/core/index/hash_index_file.h"

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "fmt/format.h"
#include "paimon/common/utils/path_util.h"
#include "paimon/common/utils/scope_guard.h"
#include "paimon/status.h"

namespace paimon {
namespace {

constexpr size_t kChunkInts = 16384;

}  // namespace

Status HashIndexFile::Read(const std::shared_ptr<IndexFileMeta>& file,
                           const std::function<Status(int32_t)>& consumer) const {
    if (file == nullptr) {
        return Status::Invalid("Cannot read hash index from null IndexFileMeta.");
    }
    if (file->FileSize() < 0 || file->RowCount() < 0) {
        return Status::Invalid(
            fmt::format("Corrupted hash index metadata '{}': file_size {} and row_count {} must be "
                        "non-negative.",
                        file->FileName(), file->FileSize(), file->RowCount()));
    }
    const int64_t expected_bytes_for_rows =
        file->RowCount() * static_cast<int64_t>(sizeof(int32_t));
    if (file->FileSize() != expected_bytes_for_rows) {
        return Status::Invalid(
            fmt::format("Corrupted hash index metadata '{}': file_size {} does not match "
                        "row_count {} * 4.",
                        file->FileName(), file->FileSize(), file->RowCount()));
    }

    const std::string file_path = path_factory_->ToPath(file);
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<InputStream> input_stream, fs_->Open(file_path));
    ScopeGuard close_guard([&]() {
        if (input_stream != nullptr) {
            [[maybe_unused]] Status close_status = input_stream->Close();
        }
    });

    PAIMON_ASSIGN_OR_RAISE(uint64_t file_length, input_stream->Length());
    if (file_length % sizeof(int32_t) != 0) {
        return Status::Invalid(
            fmt::format("Corrupted hash index file '{}': byte length {} is not a multiple of 4.",
                        file_path, file_length));
    }
    if (static_cast<int64_t>(file_length) != file->FileSize()) {
        return Status::Invalid(
            fmt::format("Corrupted hash index file '{}': actual byte length {} does not match "
                        "expected file_size {}.",
                        file_path, file_length, file->FileSize()));
    }
    const auto total_count = static_cast<int64_t>(file_length / sizeof(int32_t));
    if (total_count != file->RowCount()) {
        return Status::Invalid(
            fmt::format("Corrupted hash index file '{}': actual hash count {} does not match "
                        "expected row_count {}.",
                        file_path, total_count, file->RowCount()));
    }

    std::vector<uint8_t> buffer(std::min(static_cast<size_t>(total_count), kChunkInts) *
                                sizeof(int32_t));
    auto remaining_bytes = static_cast<size_t>(file_length);
    while (remaining_bytes > 0) {
        const size_t to_read = std::min(remaining_bytes, buffer.size());
        size_t offset = 0;
        while (offset < to_read) {
            PAIMON_ASSIGN_OR_RAISE(
                int32_t read_bytes,
                input_stream->Read(reinterpret_cast<char*>(buffer.data() + offset),
                                   static_cast<uint32_t>(to_read - offset)));
            if (read_bytes <= 0) {
                return Status::IOError(
                    fmt::format("Unexpected EOF while reading hash index file '{}'.", file_path));
            }
            offset += static_cast<size_t>(read_bytes);
        }
        for (size_t i = 0; i < to_read; i += sizeof(int32_t)) {
            uint32_t value = (static_cast<uint32_t>(buffer[i]) << 24) |
                             (static_cast<uint32_t>(buffer[i + 1]) << 16) |
                             (static_cast<uint32_t>(buffer[i + 2]) << 8) |
                             static_cast<uint32_t>(buffer[i + 3]);
            PAIMON_RETURN_NOT_OK(consumer(static_cast<int32_t>(value)));
        }
        remaining_bytes -= to_read;
    }

    close_guard.Release();
    return input_stream->Close();
}

Result<std::vector<int32_t>> HashIndexFile::Read(const std::shared_ptr<IndexFileMeta>& file) const {
    std::vector<int32_t> hashes;
    if (file != nullptr && file->RowCount() > 0) {
        hashes.reserve(static_cast<size_t>(file->RowCount()));
    }
    PAIMON_RETURN_NOT_OK(Read(file, [&hashes](int32_t hash) -> Status {
        hashes.push_back(hash);
        return Status::OK();
    }));
    return hashes;
}

Result<std::shared_ptr<IndexFileMeta>> HashIndexFile::Write(
    const std::vector<int32_t>& hashes) const {
    const std::string path = path_factory_->NewPath();
    Result<std::unique_ptr<OutputStream>> out_res = fs_->Create(path, /*overwrite=*/true);
    if (!out_res.ok()) {
        PAIMON_LOG_WARN(logger_, "Failed to create hash index file %s: %s", path.c_str(),
                        out_res.status().ToString().c_str());
        return out_res.status();
    }
    std::unique_ptr<OutputStream> out = std::move(out_res).value();
    bool committed = false;
    ScopeGuard cleanup_guard([&]() {
        if (!committed) {
            if (out != nullptr) {
                Status close_status = out->Close();
                if (!close_status.ok()) {
                    PAIMON_LOG_WARN(logger_, "Failed to close incomplete hash index file %s: %s",
                                    path.c_str(), close_status.ToString().c_str());
                }
            }
            Status delete_status = fs_->Delete(path, /*recursive=*/false);
            if (!delete_status.ok()) {
                PAIMON_LOG_WARN(logger_, "Failed to delete incomplete hash index file %s: %s",
                                path.c_str(), delete_status.ToString().c_str());
            }
        }
    });

    std::vector<uint8_t> buffer(std::min(hashes.size(), kChunkInts) * sizeof(int32_t));
    size_t written_ints = 0;
    while (written_ints < hashes.size()) {
        const size_t chunk_ints = std::min(hashes.size() - written_ints, kChunkInts);
        const size_t chunk_bytes = chunk_ints * sizeof(int32_t);
        for (size_t i = 0; i < chunk_ints; ++i) {
            const auto value = static_cast<uint32_t>(hashes[written_ints + i]);
            const size_t base = i * sizeof(int32_t);
            buffer[base] = static_cast<uint8_t>((value >> 24) & 0xFFU);
            buffer[base + 1] = static_cast<uint8_t>((value >> 16) & 0xFFU);
            buffer[base + 2] = static_cast<uint8_t>((value >> 8) & 0xFFU);
            buffer[base + 3] = static_cast<uint8_t>(value & 0xFFU);
        }
        size_t offset = 0;
        while (offset < chunk_bytes) {
            Result<int64_t> written_res =
                out->Write(reinterpret_cast<const char*>(buffer.data() + offset),
                           static_cast<uint32_t>(chunk_bytes - offset));
            if (!written_res.ok()) {
                PAIMON_LOG_WARN(logger_, "Failed to write hash index file %s: %s", path.c_str(),
                                written_res.status().ToString().c_str());
                return written_res.status();
            }
            int64_t written = written_res.value();
            if (written <= 0) {
                Status io_err =
                    Status::IOError(fmt::format("Failed to write hash index file '{}'.", path));
                PAIMON_LOG_WARN(logger_, "%s", io_err.ToString().c_str());
                return io_err;
            }
            offset += static_cast<size_t>(written);
        }
        written_ints += chunk_ints;
    }

    Status flush_status = out->Flush();
    if (!flush_status.ok()) {
        PAIMON_LOG_WARN(logger_, "Failed to flush hash index file %s: %s", path.c_str(),
                        flush_status.ToString().c_str());
        return flush_status;
    }
    Status close_status = out->Close();
    if (!close_status.ok()) {
        PAIMON_LOG_WARN(logger_, "Failed to close hash index file %s: %s", path.c_str(),
                        close_status.ToString().c_str());
        return close_status;
    }
    committed = true;

    std::optional<std::string> external_path;
    if (IsExternalPath()) {
        PAIMON_ASSIGN_OR_RAISE(paimon::Path parsed_path, PathUtil::ToPath(path));
        external_path = parsed_path.ToString();
    }
    const auto file_size = static_cast<int64_t>(hashes.size() * sizeof(int32_t));
    return std::make_shared<IndexFileMeta>(HASH_INDEX, PathUtil::GetName(path), file_size,
                                           static_cast<int64_t>(hashes.size()),
                                           /*dv_ranges=*/std::nullopt, external_path,
                                           /*global_index_meta=*/std::nullopt);
}

}  // namespace paimon
