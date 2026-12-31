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

#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <utility>

#include "paimon/cache/cache.h"
#include "paimon/format/reader_builder.h"
#include "paimon/fs/file_system.h"

namespace paimon {

/// A reader builder that supports file-level caching.
class PAIMON_EXPORT CachedReaderBuilder : public virtual ReaderBuilder {
 public:
    /// Set the reader cache. Pass nullptr to disable caching.
    CachedReaderBuilder* WithCache(const std::shared_ptr<Cache>& cache) {
        cache_ = cache;
        return this;
    }

    using InputStreamSupplier =
        std::function<Result<std::shared_ptr<InputStream>>(const std::string& uri)>;

    /// Preload all available fixed metadata for an immutable file.
    /// @param uri The same file identifier returned by InputStream::GetUri() during Build().
    /// @param input_supplier Opens a dedicated stream for uri at most once, only on a cache miss.
    /// @return The first error or OK. Entries may be evicted independently.
    /// @Note Some file systems may omit the bucket from the URI. Use separate caches for
    /// different buckets if files with the same path would have identical URIs.
    virtual Status PreloadCache(const std::string& uri,
                                const InputStreamSupplier& input_supplier) const = 0;

 protected:
    Status ValidatePreload(const std::string& uri,
                           const InputStreamSupplier& input_supplier) const {
        if (!cache_ || uri.empty() || !input_supplier) {
            return Status::Invalid(
                "PreloadCache requires a cache, non-empty URI and input supplier");
        }
        return Status::OK();
    }

    /// Build reads directly when caching is disabled or the URI is unavailable.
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
