/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#pragma once

#include <memory>
#include <optional>
#include <string>
#include <utility>

#include "paimon/cache/cache.h"
#include "paimon/format/reader_builder.h"
#include "paimon/fs/file_system.h"

namespace paimon {

/// A reader builder that supports file-level caching.
class PAIMON_EXPORT CachedReaderBuilder : public ReaderBuilder {
 public:
    /// Set the reader cache. Pass nullptr to disable caching.
    CachedReaderBuilder* WithCache(const std::shared_ptr<Cache>& cache) {
        cache_ = cache;
        return this;
    }

    /// Return the cache key for an input URI without opening the file.
    /// @Note Some file systems, such as S3, may omit the bucket name from the URI returned by
    /// InputStream::GetUri(). Files with the same path in different buckets can then produce
    /// the same cache key.
    virtual Result<std::shared_ptr<CacheKey>> GetReaderCacheKey(const std::string& uri) const = 0;

    /// Populate immutable metadata for a file, without creating a batch reader.
    /// The cache does not retain the input stream.
    /// @Note Use a dedicated input stream and do not reuse it after PreloadCache() returns.
    /// PreloadCache() may change the stream's state or close it.
    virtual Result<std::shared_ptr<CacheValue>> PreloadCache(
        const std::shared_ptr<InputStream>& input) const = 0;

 protected:
    /// Build() reads directly when this returns std::nullopt because caching is disabled
    /// or the URI is unavailable. Explicit PreloadCache() calls must report URI errors.
    std::optional<std::string> GetCacheUriIfAvailable(const InputStream& input) const {
        if (!cache_) {
            return std::nullopt;
        }
        auto uri = input.GetUri();
        if (!uri.ok() || uri.value().empty()) {
            return std::nullopt;
        }
        return std::move(uri).value();
    }

    std::shared_ptr<Cache> cache_;
};

}  // namespace paimon
