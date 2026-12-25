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
#include "paimon/common/utils/math.h"
#include "paimon/common/utils/path_util.h"
#include "paimon/common/utils/scope_guard.h"
#include "paimon/status.h"

namespace paimon {
namespace {

constexpr size_t kChunkInts = 16384;

}  // namespace

Status HashIndexFile::ValidateMeta(const std::shared_ptr<IndexFileMeta>& file) {
    if (file == nullptr) {
        return Status::Invalid("Cannot read hash index from null IndexFileMeta.");
    }
    if (file->FileSize() < 0 || file->RowCount() < 0) {
        return Status::Invalid(
            fmt::format("Corrupted hash index metadata '{}': file_size {} and row_count {} must be "
                        "non-negative.",
                        file->FileName(), file->FileSize(), file->RowCount()));
    }
    constexpr auto kIntBytes = static_cast<int64_t>(sizeof(int32_t));
    if (file->FileSize() % kIntBytes != 0 || file->FileSize() / kIntBytes != file->RowCount()) {
        return Status::Invalid(
            fmt::format("Corrupted hash index metadata '{}': file_size {} does not match "
                        "row_count {} * 4.",
                        file->FileName(), file->FileSize(), file->RowCount()));
    }
    return Status::OK();
}

Status HashIndexFile::Read(const std::shared_ptr<IndexFileMeta>& file,
                           const std::function<Status(int32_t)>& consumer) const {
    if (!consumer) {
        return Status::Invalid("Hash index consumer must not be empty.");
    }
    PAIMON_RETURN_NOT_OK(ValidateMeta(file));

    const std::string file_path = path_factory_->ToPath(file);
    PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<InputStream> input_stream, fs_->Open(file_path));
    ScopeGuard close_guard([&]() {
        if (input_stream != nullptr) {
            [[maybe_unused]] Status close_status = input_stream->Close();
        }
    });

    PAIMON_ASSIGN_OR_RAISE(int64_t file_length, input_stream->Length());
    if (file_length < 0 || file_length % static_cast<int64_t>(sizeof(int32_t)) != 0) {
        return Status::Invalid(
            fmt::format("Corrupted hash index file '{}': byte length {} is not a multiple of 4.",
                        file_path, file_length));
    }
    if (file_length != file->FileSize()) {
        return Status::Invalid(
            fmt::format("Corrupted hash index file '{}': actual byte length {} does not match "
                        "expected file_size {}.",
                        file_path, file_length, file->FileSize()));
    }
    const int64_t total_count = file->RowCount();

    std::vector<int32_t> buffer(std::min(static_cast<size_t>(total_count), kChunkInts));
    auto remaining_ints = static_cast<size_t>(total_count);
    while (remaining_ints > 0) {
        const size_t to_read_ints = std::min(remaining_ints, buffer.size());
        const size_t to_read_bytes = to_read_ints * sizeof(int32_t);
        PAIMON_ASSIGN_OR_RAISE(int64_t read_bytes,
                               input_stream->Read(reinterpret_cast<char*>(buffer.data()),
                                                  static_cast<int64_t>(to_read_bytes)));
        if (read_bytes != static_cast<int64_t>(to_read_bytes)) {
            return Status::IOError(
                fmt::format("Unexpected EOF while reading hash index file '{}': expected {} bytes "
                            "but got {}.",
                            file_path, to_read_bytes, read_bytes));
        }
        for (size_t i = 0; i < to_read_ints; ++i) {
            PAIMON_RETURN_NOT_OK(consumer(FromBigEndian(buffer[i])));
        }
        remaining_ints -= to_read_ints;
    }

    close_guard.Release();
    return input_stream->Close();
}

Result<std::vector<int32_t>> HashIndexFile::Read(const std::shared_ptr<IndexFileMeta>& file) const {
    PAIMON_RETURN_NOT_OK(ValidateMeta(file));
    std::vector<int32_t> hashes;
    if (file->RowCount() > 0) {
        hashes.reserve(std::min<size_t>(static_cast<size_t>(file->RowCount()), kMaxInitialReserve));
    }
    PAIMON_RETURN_NOT_OK(Read(file, [&hashes](int32_t hash) -> Status {
        hashes.push_back(hash);
        return Status::OK();
    }));
    return hashes;
}

Result<std::shared_ptr<IndexFileMeta>> HashIndexFile::WriteChunks(
    const std::function<size_t(int32_t*, size_t)>& fill_chunk) const {
    const std::string path = path_factory_->NewPath();
    Result<std::unique_ptr<OutputStream>> out_res = fs_->Create(path, /*overwrite=*/false);
    if (!out_res.ok()) {
        PAIMON_LOG_WARN(logger_, "Failed to create hash index file %s: %s", path.c_str(),
                        out_res.status().ToString().c_str());
        return out_res.status();
    }
    std::unique_ptr<OutputStream> out = std::move(out_res).value();
    bool close_attempted = false;
    bool committed = false;
    ScopeGuard cleanup_guard([&]() {
        if (!committed) {
            if (!close_attempted && out != nullptr) {
                close_attempted = true;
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

    std::vector<int32_t> buffer(kChunkInts);
    size_t total_ints = 0;
    while (true) {
        const size_t chunk_ints = fill_chunk(buffer.data(), buffer.size());
        if (chunk_ints == 0) {
            break;
        }
        for (size_t i = 0; i < chunk_ints; ++i) {
            buffer[i] = ToBigEndian(buffer[i]);
        }
        const size_t chunk_bytes = chunk_ints * sizeof(int32_t);
        Result<int64_t> written_res = out->Write(reinterpret_cast<const char*>(buffer.data()),
                                                 static_cast<int64_t>(chunk_bytes));
        if (!written_res.ok()) {
            PAIMON_LOG_WARN(logger_, "Failed to write hash index file %s: %s", path.c_str(),
                            written_res.status().ToString().c_str());
            return written_res.status();
        }
        if (written_res.value() != static_cast<int64_t>(chunk_bytes)) {
            Status io_err = Status::IOError(
                fmt::format("Failed to write hash index file '{}': expected {} bytes but wrote {}.",
                            path, chunk_bytes, written_res.value()));
            PAIMON_LOG_WARN(logger_, "%s", io_err.ToString().c_str());
            return io_err;
        }
        total_ints += chunk_ints;
    }

    Status flush_status = out->Flush();
    if (!flush_status.ok()) {
        PAIMON_LOG_WARN(logger_, "Failed to flush hash index file %s: %s", path.c_str(),
                        flush_status.ToString().c_str());
        return flush_status;
    }
    close_attempted = true;
    Status close_status = out->Close();
    if (!close_status.ok()) {
        PAIMON_LOG_WARN(logger_, "Failed to close hash index file %s: %s", path.c_str(),
                        close_status.ToString().c_str());
        return close_status;
    }

    std::optional<std::string> external_path;
    if (IsExternalPath()) {
        PAIMON_ASSIGN_OR_RAISE(paimon::Path parsed_path, PathUtil::ToPath(path));
        external_path = parsed_path.ToString();
    }
    committed = true;
    const auto file_size = static_cast<int64_t>(total_ints * sizeof(int32_t));
    return std::make_shared<IndexFileMeta>(HASH_INDEX, PathUtil::GetName(path), file_size,
                                           static_cast<int64_t>(total_ints),
                                           /*dv_ranges=*/std::nullopt, external_path,
                                           /*global_index_meta=*/std::nullopt);
}

}  // namespace paimon
