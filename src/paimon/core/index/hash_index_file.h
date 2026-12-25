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

#pragma once

#include <cstdint>
#include <functional>
#include <memory>
#include <vector>

#include "paimon/core/index/index_file.h"
#include "paimon/core/index/index_file_meta.h"
#include "paimon/core/index/index_path_factory.h"
#include "paimon/fs/file_system.h"
#include "paimon/logging.h"
#include "paimon/result.h"
#include "paimon/status.h"

namespace paimon {

/// Hash index file storing big-endian 32-bit key hash codes, compatible with Java `HashIndexFile`.
class HashIndexFile : public IndexFile {
 public:
    static inline const char HASH_INDEX[] = "HASH";
    // Upper bound for upfront container pre-allocation from untrusted metadata before verifying
    // on-disk file length; larger valid hash files still grow safely during streaming reads.
    static constexpr size_t kMaxInitialReserve = 1U << 20;

    static Status ValidateMeta(const std::shared_ptr<IndexFileMeta>& file);

    HashIndexFile(const std::shared_ptr<FileSystem>& fs,
                  const std::shared_ptr<IndexPathFactory>& path_factory)
        : IndexFile(fs, path_factory), logger_(Logger::GetLogger("HashIndexFile")) {}

    /// Streams each 32-bit key hash directly from chunked I/O without materializing all hashes.
    Status Read(const std::shared_ptr<IndexFileMeta>& file,
                const std::function<Status(int32_t)>& consumer) const;

    Result<std::vector<int32_t>> Read(const std::shared_ptr<IndexFileMeta>& file) const;

    template <typename InputIt>
    Result<std::shared_ptr<IndexFileMeta>> Write(InputIt begin, InputIt end) const {
        return WriteChunks([&begin, end](int32_t* out, size_t capacity) -> size_t {
            size_t count = 0;
            while (count < capacity && begin != end) {
                out[count++] = *begin++;
            }
            return count;
        });
    }

    Result<std::shared_ptr<IndexFileMeta>> Write(const std::vector<int32_t>& hashes) const {
        return Write(hashes.begin(), hashes.end());
    }

 private:
    Result<std::shared_ptr<IndexFileMeta>> WriteChunks(
        const std::function<size_t(int32_t*, size_t)>& fill_chunk) const;

    std::unique_ptr<Logger> logger_;
};

}  // namespace paimon
